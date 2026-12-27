//! What every runner gets: stores, sinks, sources, the table registry, settings.

use crate::control::ControlStore;
use crate::hooks::{Hooks, TableConfigWatch};
use crate::source::OracleEngineSource;
use crate::stream::{CdcHandle, load_checkpoint};
use crate::switch::SwitchSettings;
use async_trait::async_trait;
use dse_coord_local::{Clock, Local};
use dse_core::meta_columns::MetaColumnNames;
use dse_core::traits::{
    ConcurrencyLimiter, ConfigStore, LeaseStore, Notifier, SecretProvider, StateStore,
};
use dse_core::{Error, Result};
use dse_engine::{
    EngineSource, LogSink, PauseController, RawApplier, RawWriter, ReaderConcurrency,
    ReaderRuntime, ShutdownSignal, SwapTarget, TableSchema, WriteGate, worker_no,
};
use dse_reconcile::{
    DorisLogSide, DorisTimeLogSide, KeySide, OracleCdcSide, OracleTimeCdcSide, ReconcileBinding,
    TimeKeySide, TimeReconcileBinding,
};
use dse_sink_doris::Doris;
use dse_sink_doris::apply::{Bindings, DorisRawApplier};
use dse_sink_doris::ddl::TableDdl;
use dse_sink_doris::log_sink::DorisLogSink;
use dse_sink_doris::raw_writer::DorisRawWriter;
use dse_sink_doris::rename::rename_meta_columns;
use dse_sink_doris::swap::{Always, DorisSwapTarget, TxnDecision, TxnResolver};
use dse_source_oracle::CdcColumnNames;
use std::collections::HashMap;
use std::sync::{Arc, RwLock};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

fn poisoned() -> Error {
    Error::Backend("pipeline registry poisoned".into())
}

/// Wall clock (time since the Unix epoch). The engine stamps batch ids, log ids and
/// `extracted_at` from its clock, so production must not use a process-relative clock.
#[derive(Debug, Default, Clone, Copy)]
pub struct WallClock;

impl Clock for WallClock {
    fn now(&self) -> Duration {
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default()
    }
}

/// Doris-side operations outside the engine traits.
#[async_trait]
pub trait SinkAdmin: Send + Sync {
    async fn plan_backup_rotation(
        &self,
        _table: &str,
    ) -> Result<dse_sink_doris::swap::BackupRotation> {
        Ok(Default::default())
    }
    async fn execute_backup_rotation(
        &self,
        _plan: &dse_sink_doris::swap::BackupRotation,
    ) -> Result<Vec<dse_sink_doris::swap::BackupDrop>> {
        Ok(Vec::new())
    }
    /// Plan the drops of expired backups only (automatic expiry), at most `max_drops`.
    async fn plan_backup_expiry(
        &self,
        _table: &str,
        _max_drops: usize,
    ) -> Result<dse_sink_doris::swap::BackupRotation> {
        Ok(Default::default())
    }
    /// The comment of the live raw table (kept across a RestoreBackup).
    async fn live_comment(&self, _table: &str) -> Result<String> {
        Ok(String::new())
    }
    /// Reconcile a planned backup drop that has no receipt. Sinks without backups keep it.
    async fn reconcile_backup_drop(
        &self,
        _record: &dse_sink_doris::swap::BackupDrop,
    ) -> Result<dse_sink_doris::swap::ReconcileOutcome> {
        Ok(dse_sink_doris::swap::ReconcileOutcome::Kept)
    }

    /// Make the sink use `ddl`'s binding (names and location) for its table.
    fn bind(&self, ddl: &TableDdl) -> Result<()>;
    /// Evict any cached binding and per-table gate state for `table` on stream handoff.
    /// Returns `Ok(false)` (leaving bindings and gates intact) if any in-process task still
    /// holds or waits on a gate for `table`.
    async fn unbind(&self, _table: &str) -> Result<bool> {
        Ok(true)
    }
    /// Rename the metadata columns of `ddl`'s table to `next`; returns the new DDL and a
    /// one-line summary. The caller holds the table's exclusive write gate.
    async fn rename_meta_columns(
        &self,
        ddl: &TableDdl,
        next: &MetaColumnNames,
    ) -> Result<(TableDdl, String)>;
}

/// The four engine sink traits plus [`SinkAdmin`].
#[derive(Clone)]
pub struct Sinks {
    pub log: Arc<dyn LogSink>,
    pub applier: Arc<dyn RawApplier>,
    pub writer: Arc<dyn RawWriter>,
    pub swap: Arc<dyn SwapTarget>,
    pub admin: Arc<dyn SinkAdmin>,
}

/// [`SinkAdmin`] for a real Doris cluster.
pub struct DorisAdmin {
    swap: Arc<DorisSwapTarget>,
    pub doris: Doris,
    pub bindings: Bindings,
}

#[async_trait]
impl SinkAdmin for DorisAdmin {
    async fn plan_backup_rotation(
        &self,
        table: &str,
    ) -> Result<dse_sink_doris::swap::BackupRotation> {
        self.swap.plan_backup_rotation(table).await
    }
    async fn execute_backup_rotation(
        &self,
        plan: &dse_sink_doris::swap::BackupRotation,
    ) -> Result<Vec<dse_sink_doris::swap::BackupDrop>> {
        self.swap.execute_backup_rotation(plan).await
    }
    async fn reconcile_backup_drop(
        &self,
        record: &dse_sink_doris::swap::BackupDrop,
    ) -> Result<dse_sink_doris::swap::ReconcileOutcome> {
        self.swap.reconcile_backup_drop(record).await
    }
    async fn plan_backup_expiry(
        &self,
        table: &str,
        max_drops: usize,
    ) -> Result<dse_sink_doris::swap::BackupRotation> {
        self.swap.plan_backup_expiry(table, max_drops).await
    }
    async fn live_comment(&self, table: &str) -> Result<String> {
        self.swap.live_comment(table).await
    }

    fn bind(&self, ddl: &TableDdl) -> Result<()> {
        self.swap.register_layout(ddl)?;
        self.bindings.insert(ddl.binding.clone())
    }

    async fn unbind(&self, table: &str) -> Result<bool> {
        let Ok(binding) = self.bindings.get(table) else {
            return Ok(true);
        };
        let shadow = binding.shadow_table();
        let evicted = self
            .doris
            .evict_table_gates(&[
                (&binding.log_db, &binding.log_table),
                (&binding.raw_db, &binding.raw_table),
                (&binding.raw_db, &shadow),
            ])
            .await;
        if !evicted {
            return Ok(false);
        }
        let _ = self.bindings.remove(table)?;
        Ok(true)
    }

    async fn rename_meta_columns(
        &self,
        ddl: &TableDdl,
        next: &MetaColumnNames,
    ) -> Result<(TableDdl, String)> {
        let report = rename_meta_columns(&self.doris, ddl, next).await?;
        let applied = report.steps.iter().filter(|s| s.applied).count();
        let summary = format!(
            "{applied} of {} column renames applied ({} already done), {} comments restored, \
             {} log columns added",
            report.steps.len(),
            report.steps.len() - applied,
            report.comments_fixed.len(),
            report.added.len()
        );
        Ok((report.ddl, summary))
    }
}

impl Sinks {
    /// Doris implementations sharing one [`Bindings`] registry. Precommitted transactions found
    /// before a swap are resolved by `resolver` (default: abort, the batch is re-sent because
    /// its checkpoint never advanced).
    pub fn doris(
        doris: Doris,
        worker_id: &str,
        backup_retention: Duration,
        resolver: Option<Arc<dyn TxnResolver>>,
    ) -> Result<(Self, Bindings)> {
        let bindings = Bindings::default();
        let resolver = resolver.unwrap_or_else(|| Arc::new(Always(TxnDecision::Abort)));
        let swap = Arc::new(DorisSwapTarget::new(
            doris.clone(),
            bindings.clone(),
            resolver,
            backup_retention,
        ));
        let sinks = Self {
            log: Arc::new(DorisLogSink::new(doris.clone(), bindings.clone())),
            applier: Arc::new(DorisRawApplier::new(
                doris.clone(),
                bindings.clone(),
                worker_id,
                worker_no(worker_id),
            )?),
            writer: Arc::new(DorisRawWriter::new(doris.clone(), bindings.clone())),
            swap: swap.clone(),
            admin: Arc::new(DorisAdmin {
                swap,
                doris,
                bindings: bindings.clone(),
            }),
        };
        Ok((sinks, bindings))
    }
}

/// How a table is kept in sync.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SyncMode {
    /// CDC table + trigger, streamed through `log`.
    Cdc,
    /// Batch incremental on a watermark column, written straight to `raw`.
    Incremental { watermark_column: String },
}

/// One synced table as the runners see it.
#[derive(Debug, Clone)]
pub struct TableEntry {
    /// Current DDL; its binding carries the current schema (metadata names included).
    pub ddl: TableDdl,
    /// Source currently feeding the table (changes on SwitchSource).
    pub source: String,
    pub mode: SyncMode,
    /// Oracle owner and CDC table per source name (Reconcile).
    pub cdc_tables: HashMap<String, (String, String, CdcColumnNames)>,
    /// Revision of the table's `MetaColumnNames`, if tracked.
    pub meta_version: Option<u64>,
    /// First serial of the current epoch on the current source (set by SwitchSource); Reconcile
    /// starts there by default.
    pub epoch_start_serial: Option<u64>,
    /// Optional per-table CDC flush `max_wait` override in milliseconds (200..=60000).
    pub max_wait_ms: Option<u64>,
    /// Per-table overrides of the worker defaults (rewind window, flush size, poll interval,
    /// chunking, batch-incremental overlap).
    pub tuning: dse_core::TableTuning,
    /// Suspect-hole threshold of the table's current source (`None`: the worker default).
    pub hole_suspect_after: Option<Duration>,
    /// CDC capture mode and time-capture knobs.
    pub cdc_capture: dse_core::CdcCaptureSpec,
    /// Operator acknowledgement (identity-level, approval-gated) of the DST fall-back risk:
    /// time capture on a TZ-naive created-at column, or BatchIncr on a TZ-naive watermark
    /// with an overlap below one hour, in a DST zone
    /// ([`crate::runners::check_incr_dst_overlap`]).
    pub accept_dst_fallback_risk: bool,
    /// Operator acknowledgement (identity-level, approval-gated) that a BatchIncr table on a
    /// NUMBER watermark runs without `tuning.incr_overlap_units`
    /// ([`crate::runners::numeric_incr_overlap`]).
    pub accept_late_commit_risk: bool,
    /// Whether the source has a leading index on the watermark column, from the bootstrap
    /// (`None`: unknown, treated as indexed). Picks the BatchIncr round shape
    /// (`dse_engine::RoundShape`); a new index is seen at the next bootstrap.
    pub watermark_indexed: Option<bool>,
}

impl TableEntry {
    /// DataInit rewind of this table: its setting, else the worker's.
    pub fn rewind_window(&self, s: &PipelineSettings) -> Duration {
        self.tuning.rewind_window().unwrap_or(s.rewind_window)
    }

    /// Suspect-hole threshold of this table: its source's setting, else the worker's.
    pub fn hole_suspect_after(&self, s: &PipelineSettings) -> Duration {
        self.hole_suspect_after.unwrap_or(s.hole_suspect_after)
    }

    /// Batch-incremental overlap of this table: its setting, else the worker's.
    pub fn incr_overlap(&self, s: &PipelineSettings) -> Duration {
        self.tuning.incr_overlap().unwrap_or(s.incr_overlap)
    }

    /// Batch-incremental safety buffer of this table: its setting, else the worker's.
    pub fn incr_safety_buffer(&self, s: &PipelineSettings) -> Duration {
        self.tuning
            .incr_safety_buffer()
            .unwrap_or(s.incr_safety_buffer)
    }

    pub fn schema(&self) -> Arc<TableSchema> {
        Arc::clone(&self.ddl.binding.schema)
    }

    /// This entry with other metadata column names (same columns, tables and options).
    pub fn with_meta_names(mut self, names: &MetaColumnNames) -> Self {
        if self.ddl.binding.schema.meta != *names {
            let mut schema = (*self.ddl.binding.schema).clone();
            schema.meta = names.clone();
            self.ddl.binding.schema = Arc::new(schema);
        }
        self
    }
}

/// Reconcile needs one key reader per side.
#[async_trait]
pub trait ReconcileSides: Send + Sync {
    /// Oracle CDC side and Doris log side of `entry` (log rows of `epoch` only).
    async fn sides(
        &self,
        entry: &TableEntry,
        epoch: u32,
    ) -> Result<(Box<dyn KeySide>, Box<dyn KeySide>)>;

    /// [`Self::sides`] with the Doris log restricted to rows dated within `log_dates`
    /// (`__cdc_date` partition pruning). Implementations without pruning ignore the date.
    async fn sides_from(
        &self,
        entry: &TableEntry,
        epoch: u32,
        log_dates: dse_reconcile::LogDates,
    ) -> Result<(Box<dyn KeySide>, Box<dyn KeySide>)> {
        let _ = log_dates;
        self.sides(entry, epoch).await
    }

    /// Only the Doris log side, restricted to `log_dates` (the unpruned re-check of keys a
    /// date-pruned run reported missing).
    async fn log_side(
        &self,
        entry: &TableEntry,
        epoch: u32,
        log_dates: dse_reconcile::LogDates,
    ) -> Result<Box<dyn KeySide>> {
        Ok(self.sides_from(entry, epoch, log_dates).await?.1)
    }

    /// Time-capture sides of `entry`: per-minute counts and ROWIDs of the Oracle queue table
    /// and of the Doris log (rows of `epoch` only).
    async fn time_sides(
        &self,
        entry: &TableEntry,
        epoch: u32,
    ) -> Result<(Box<dyn TimeKeySide>, Box<dyn TimeKeySide>)> {
        let _ = epoch;
        Err(Error::InvalidInput(format!(
            "time-capture reconcile of {} is not configured on this worker",
            entry.ddl.binding.raw_table
        )))
    }
}

/// The time-mode reconcile binding of `entry` on `source` (log rows of `epoch` only).
pub fn time_reconcile_binding(
    source: &OracleEngineSource,
    entry: &TableEntry,
    epoch: u32,
) -> Result<TimeReconcileBinding> {
    let table = entry.ddl.binding.schema.table.as_str();
    let registered = source.table(table)?;
    let cdc = registered.schema.cdc_table()?;
    if !cdc.is_time_mode() {
        return Err(Error::InvalidInput(format!(
            "{table} is not a time-capture CDC table on {}",
            entry.source
        )));
    }
    let b = &entry.ddl.binding;
    Ok(TimeReconcileBinding {
        oracle_owner: cdc.owner.clone(),
        oracle_cdc_table: cdc.table.clone(),
        oracle_created_at_col: cdc.columns.created_at.clone(),
        oracle_created_at_type: cdc.created_at_type.clone(),
        source_timezone: registered.schema.timezone.to_string(),
        doris_db: b.log_db.clone(),
        doris_log_table: b.log_table.clone(),
        meta_names: b.schema.meta.clone(),
        doris_rowid_column: b
            .schema
            .meta
            .name(dse_core::meta_columns::MetaColumn::CdcRowid)
            .to_string(),
        log_epoch: Some(i64::from(epoch)),
    })
}

/// [`ReconcileSides`] over the registered Oracle sources and a Doris cluster.
pub struct OracleDorisSides {
    pub sources: HashMap<String, OracleEngineSource>,
    pub doris: Doris,
}

#[async_trait]
impl ReconcileSides for OracleDorisSides {
    async fn sides(
        &self,
        entry: &TableEntry,
        epoch: u32,
    ) -> Result<(Box<dyn KeySide>, Box<dyn KeySide>)> {
        self.sides_from(entry, epoch, dse_reconcile::LogDates::default())
            .await
    }

    async fn sides_from(
        &self,
        entry: &TableEntry,
        epoch: u32,
        log_dates: dse_reconcile::LogDates,
    ) -> Result<(Box<dyn KeySide>, Box<dyn KeySide>)> {
        let source = self
            .sources
            .get(&entry.source)
            .ok_or_else(|| Error::InvalidInput(format!("unknown source {}", entry.source)))?;
        let (owner, cdc, cols) = entry.cdc_tables.get(&entry.source).ok_or_else(|| {
            Error::InvalidInput(format!(
                "{} has no CDC table on {}",
                entry.ddl.binding.raw_table, entry.source
            ))
        })?;
        let b = &entry.ddl.binding;
        let binding = ReconcileBinding {
            oracle_owner: owner.clone(),
            oracle_cdc_table: cdc.clone(),
            cdc_columns: cols.clone(),
            doris_db: b.log_db.clone(),
            doris_log_table: b.log_table.clone(),
            meta_names: b.schema.meta.clone(),
            log_epoch: Some(i64::from(epoch)),
        };
        let oracle = OracleCdcSide::connect(source.client().connector(), &binding).await?;
        let log = DorisLogSide::new_from(self.doris.sql.clone(), &binding, log_dates)?;
        Ok((Box::new(oracle), Box::new(log)))
    }

    async fn log_side(
        &self,
        entry: &TableEntry,
        epoch: u32,
        log_dates: dse_reconcile::LogDates,
    ) -> Result<Box<dyn KeySide>> {
        let b = &entry.ddl.binding;
        let (owner, cdc, cols) = entry.cdc_tables.get(&entry.source).ok_or_else(|| {
            Error::InvalidInput(format!(
                "{} has no CDC table on {}",
                b.raw_table, entry.source
            ))
        })?;
        let binding = ReconcileBinding {
            oracle_owner: owner.clone(),
            oracle_cdc_table: cdc.clone(),
            cdc_columns: cols.clone(),
            doris_db: b.log_db.clone(),
            doris_log_table: b.log_table.clone(),
            meta_names: b.schema.meta.clone(),
            log_epoch: Some(i64::from(epoch)),
        };
        Ok(Box::new(DorisLogSide::new_from(
            self.doris.sql.clone(),
            &binding,
            log_dates,
        )?))
    }

    async fn time_sides(
        &self,
        entry: &TableEntry,
        epoch: u32,
    ) -> Result<(Box<dyn TimeKeySide>, Box<dyn TimeKeySide>)> {
        let source = self
            .sources
            .get(&entry.source)
            .ok_or_else(|| Error::InvalidInput(format!("unknown source {}", entry.source)))?;
        let binding = time_reconcile_binding(source, entry, epoch)?;
        let oracle = OracleTimeCdcSide::connect(source.client().connector(), &binding).await?;
        let log = DorisTimeLogSide::new(self.doris.sql.clone(), &binding)?;
        Ok((Box::new(oracle), Box::new(log)))
    }
}

/// Tunables shared by the runners.
#[derive(Debug, Clone)]
pub struct PipelineSettings {
    pub lease_ttl: Duration,
    pub checkpoint_interval: Duration,
    /// Sleep between idle CDC polls (overridden by `CdcStreamParams::poll_interval_ms`).
    pub poll_interval: Duration,
    /// Longest a CDC poll buffers rows before writing them.
    pub max_wait: Duration,
    /// Distinct serials read per CDC poll (`None`: everything up to `MAX(SERIAL_ID)`).
    pub max_poll_serials: Option<u64>,
    pub batch_rows: u64,
    pub aimd_floor_retries: u64,
    pub aimd_floor_backoff: Duration,
    pub oom_recovery: crate::control::OomRecovery,
    pub hole_suspect_after: Duration,
    pub drain_timeout: Duration,
    pub backup_retention: Duration,
    pub rewind_window: Duration,
    pub target_splits: usize,
    pub incr_overlap: Duration,
    pub incr_safety_buffer: Duration,
    pub reconcile_bucket_size: u64,
    pub oracle_readers: usize,
    pub doris_writers: usize,
    /// SwitchSource rewind and longest transaction per source group.
    pub switch: SwitchSettings,
    /// Backlog (`MAX(SERIAL_ID) - hw`) above which the stream splits it into serial ranges
    /// read in parallel (`u64::MAX` disables splitting).
    pub parallel_split_threshold: u64,
    pub parallel_split_size: u64,
    /// Readers draining one table's backlog splits.
    pub backlog_readers: usize,
    /// How often the stream owner reads the table's control record.
    pub control_poll: Duration,
    /// How often a running stream compares its capture configuration with the stored one
    /// (the worker's watch reads the global config version at most once per interval and
    /// re-reads table configurations only when it changed; see [`TableConfigWatch`]).
    pub config_watch_interval: Duration,
    /// How long a runner waits for the stream owner to run a queued operation.
    pub op_timeout: Duration,
    /// How long DataInit waits for the stream to reach the snapshot.
    pub catchup_timeout: Duration,
    /// Snapshot guided self-scheduling cuts (design 7.2): stepped reads, and idle readers take
    /// the unread tail of running pieces. Off: one statement per split, big splits first.
    pub snapshot_gss: bool,
    /// How often a stream owner drops its table's expired DataInit/Full backups (GO-03);
    /// zero turns the automatic expiry off.
    pub backup_expiry_interval: Duration,
}

impl Default for PipelineSettings {
    fn default() -> Self {
        Self {
            lease_ttl: Duration::from_secs(30),
            checkpoint_interval: Duration::from_secs(5),
            poll_interval: Duration::from_millis(500),
            max_wait: dse_core::batching::DEFAULT_CDC_MAX_WAIT,
            max_poll_serials: Some(20_000),
            batch_rows: 10_000,
            aimd_floor_retries: dse_core::batching::DEFAULT_OOM_FLOOR_RETRIES,
            aimd_floor_backoff: dse_core::batching::DEFAULT_OOM_FLOOR_BACKOFF,
            oom_recovery: Default::default(),
            hole_suspect_after: Duration::from_secs(3600),
            drain_timeout: Duration::from_secs(60),
            backup_retention: Duration::from_secs(72 * 3600),
            rewind_window: Duration::from_secs(30 * 60),
            target_splits: 8,
            incr_overlap: Duration::from_secs(300),
            incr_safety_buffer: Duration::from_secs(5),
            reconcile_bucket_size: 100_000,
            oracle_readers: 4,
            doris_writers: 4,
            switch: SwitchSettings::default(),
            parallel_split_threshold: 200_000,
            parallel_split_size: 20_000,
            backlog_readers: 2,
            control_poll: Duration::from_millis(200),
            config_watch_interval: Duration::from_secs(30),
            op_timeout: Duration::from_secs(600),
            catchup_timeout: Duration::from_secs(3600),
            snapshot_gss: true,
            backup_expiry_interval: Duration::from_secs(600),
        }
    }
}

/// Everything a runner needs. Cheap to clone (all handles are shared).
#[derive(Clone)]
pub struct PipelineContext {
    pub worker_id: String,
    pub leases: Arc<dyn LeaseStore>,
    pub state: Arc<dyn StateStore>,
    pub limiter: Arc<dyn ConcurrencyLimiter>,
    pub notifier: Arc<dyn Notifier>,
    pub clock: Arc<dyn Clock>,
    pub secrets: Arc<dyn SecretProvider>,
    pub write_gate: WriteGate,
    pub pause: PauseController,
    pub shutdown: ShutdownSignal,
    pub sinks: Sinks,
    pub reconcile: Option<Arc<dyn ReconcileSides>>,
    pub hooks: Hooks,
    /// Lets a running stream notice a capture-mode change (see [`TableConfigWatch`]).
    pub config_watch: Option<Arc<dyn TableConfigWatch>>,
    pub settings: PipelineSettings,
    /// Per-table control records (must be the cluster-wide `ConfigStore` in production; see
    /// [`Self::with_config_store`]).
    pub control: ControlStore,
    sources: Arc<RwLock<HashMap<String, Arc<dyn EngineSource>>>>,
    tables: Arc<RwLock<HashMap<String, TableEntry>>>,
    streams: Arc<RwLock<HashMap<String, std::sync::Weak<CdcHandle>>>>,
    /// Grouped change probes of the idle streams of this context.
    pub(crate) probes: crate::probe::ProbeCoordinator,
    /// Per table: when this context last ran the automatic backup expiry (engine ms).
    expiry_checked: Arc<std::sync::Mutex<HashMap<String, i64>>>,
    /// Per table: effective Doris log group-commit sync mode currently loaded into the sink.
    log_group_commit_sync: Arc<RwLock<HashMap<String, bool>>>,
}

/// Coordination backends of a [`PipelineContext`].
#[derive(Clone)]
pub struct Stores {
    pub leases: Arc<dyn LeaseStore>,
    pub state: Arc<dyn StateStore>,
    pub limiter: Arc<dyn ConcurrencyLimiter>,
}

impl Stores {
    /// Single-process stores (tests, local runs).
    pub fn local(clock: Arc<dyn Clock>) -> Self {
        let l = Arc::new(Local::new(clock));
        Self {
            leases: Arc::clone(&l) as _,
            state: Arc::clone(&l) as _,
            limiter: l as _,
        }
    }
}

impl PipelineContext {
    pub fn new(
        worker_id: impl Into<String>,
        stores: Stores,
        notifier: Arc<dyn Notifier>,
        clock: Arc<dyn Clock>,
        secrets: Arc<dyn SecretProvider>,
        sinks: Sinks,
        settings: PipelineSettings,
    ) -> Self {
        let write_gate = WriteGate::new(
            Arc::clone(&stores.limiter),
            Arc::clone(&stores.leases),
            Arc::clone(&notifier),
            Arc::clone(&clock),
            settings.doris_writers.max(1),
            settings.lease_ttl,
        );
        let control = ControlStore::new(Arc::new(Local::new(Arc::clone(&clock))));
        Self {
            worker_id: worker_id.into(),
            leases: stores.leases,
            state: stores.state,
            limiter: stores.limiter,
            notifier,
            clock,
            secrets,
            write_gate,
            pause: PauseController::new(),
            shutdown: ShutdownSignal::new(),
            sinks,
            reconcile: None,
            config_watch: None,
            hooks: Hooks::default(),
            settings,
            control,
            sources: Arc::default(),
            tables: Arc::default(),
            streams: Arc::default(),
            probes: crate::probe::ProbeCoordinator::default(),
            expiry_checked: Arc::default(),
            log_group_commit_sync: Arc::default(),
        }
    }

    pub fn with_reconcile(mut self, sides: Arc<dyn ReconcileSides>) -> Self {
        self.reconcile = Some(sides);
        self
    }

    pub fn with_config_watch(mut self, watch: Arc<dyn TableConfigWatch>) -> Self {
        self.config_watch = Some(watch);
        self
    }

    pub fn with_hooks(mut self, hooks: Hooks) -> Self {
        self.hooks = hooks;
        self
    }

    /// Keep the per-table control records in `config`. Every worker of a cluster must use the
    /// same store (the default is private to this context: single-process use only).
    pub fn with_config_store(mut self, config: Arc<dyn ConfigStore>) -> Self {
        self.control = ControlStore::new(config);
        self
    }

    /// The registered entry of `table` brought up to date with the shared state: the source
    /// and epoch start from the checkpoint and control record, the metadata names and their
    /// revision from the control record. Every runner starts from this, so a restart or another
    /// pod continues where the last owner stopped.
    pub async fn refresh_table(&self, table: &str) -> Result<TableEntry> {
        let mut e = self.table(table)?;
        let ctl = self.control.load(table).await?;
        if let Some(cp) = self.state.load(table).await? {
            let cp = dse_engine::TableCheckpointState::from_json(&cp.state)?;
            if !cp.source_name.is_empty() && self.source(&cp.source_name).is_ok() {
                e.source = cp.source_name.clone();
            }
            e.epoch_start_serial = ctl.epochs.get(&cp.epoch).map(|s| s.start_serial);
        }
        if let Some(names) = &ctl.meta_names {
            e = e.with_meta_names(names);
        }
        if ctl.meta_version.is_some() {
            e.meta_version = ctl.meta_version;
        }
        self.put_table(e.clone())?;
        Ok(e)
    }

    /// The saved checkpoint of `table` (or a fresh one for its registered source).
    pub async fn checkpoint(&self, table: &str) -> Result<dse_engine::TableCheckpointState> {
        let source = self.table(table)?.source;
        load_checkpoint(self, table, &source).await
    }

    pub fn add_source(&self, source: Arc<dyn EngineSource>) -> Result<()> {
        self.sources
            .write()
            .map_err(|_| poisoned())?
            .insert(source.source_name().to_string(), source);
        Ok(())
    }

    pub fn source(&self, name: &str) -> Result<Arc<dyn EngineSource>> {
        self.sources
            .read()
            .map_err(|_| poisoned())?
            .get(name)
            .cloned()
            .ok_or_else(|| Error::InvalidInput(format!("unknown source {name}")))
    }

    /// Register (or replace) a table and bind it in the sink.
    pub fn put_table(&self, entry: TableEntry) -> Result<()> {
        self.sinks.admin.bind(&entry.ddl)?;
        self.tables
            .write()
            .map_err(|_| poisoned())?
            .insert(entry.ddl.binding.schema.table.clone(), entry);
        Ok(())
    }

    pub fn table(&self, table: &str) -> Result<TableEntry> {
        self.tables
            .read()
            .map_err(|_| poisoned())?
            .get(table)
            .cloned()
            .ok_or_else(|| Error::InvalidInput(format!("unknown table {table}")))
    }

    /// Evict `table` from the local table registry and its sink bindings/gates (used when a
    /// stream is drained or handed off so idle workers do not retain per-table metadata).
    /// Returns `Ok(false)` (leaving all entries intact) if a stream or sink gate for `table`
    /// is still active in this process.
    pub async fn remove_table(&self, table: &str) -> Result<bool> {
        if self.stream(table).is_some_and(|h| !h.is_stopped()) {
            return Ok(false);
        }
        if !self.sinks.admin.unbind(table).await? {
            return Ok(false);
        }
        let removed = self
            .tables
            .write()
            .map_err(|_| poisoned())?
            .remove(table)
            .is_some();
        if let Ok(mut g) = self.log_group_commit_sync.write() {
            g.remove(table);
        }
        Ok(removed)
    }

    /// Record the effective Doris log group-commit sync mode loaded for `table`.
    pub fn set_log_group_commit_sync(&self, table: &str, sync: bool) {
        if let Ok(mut g) = self.log_group_commit_sync.write() {
            g.insert(table.to_string(), sync);
        }
    }

    /// Effective Doris log group-commit sync mode last loaded for `table` (`false` if unset).
    pub fn log_group_commit_sync(&self, table: &str) -> bool {
        self.log_group_commit_sync
            .read()
            .ok()
            .and_then(|g| g.get(table).copied())
            .unwrap_or(false)
    }

    pub(crate) fn update_table(&self, table: &str, f: impl FnOnce(&mut TableEntry)) -> Result<()> {
        let mut entry = self.table(table)?;
        f(&mut entry);
        self.put_table(entry)
    }

    /// The CDC stream of `table` running in this process, if any.
    pub fn stream(&self, table: &str) -> Option<Arc<CdcHandle>> {
        self.streams.read().ok()?.get(table)?.upgrade()
    }

    pub(crate) fn put_stream(&self, handle: Arc<CdcHandle>) -> Result<()> {
        let mut g = self.streams.write().map_err(|_| poisoned())?;
        if g.get(handle.table())
            .and_then(std::sync::Weak::upgrade)
            .is_some_and(|h| !h.is_stopped())
        {
            return Err(Error::Busy);
        }
        // A cancelled runner must drop its renewal task, even without shutdown.
        g.insert(handle.table().to_string(), Arc::downgrade(&handle));
        Ok(())
    }

    pub(crate) fn remove_stream(&self, table: &str) {
        if let Ok(mut g) = self.streams.write() {
            g.remove(table);
        }
    }

    /// A reader over a private work queue: splits a runner plans are executed by that runner
    /// only (the queue is shared across job kinds otherwise).
    pub(crate) fn private_reader(&self, source: &str) -> (Arc<Local>, ReaderRuntime) {
        let queue = Arc::new(Local::new(Arc::clone(&self.clock)));
        let reader = ReaderRuntime::new(
            self.worker_id.clone(),
            Arc::clone(&queue) as _,
            Arc::clone(&self.limiter),
            ReaderConcurrency::for_endpoints(
                source,
                self.settings.oracle_readers,
                "doris",
                self.settings.doris_writers,
                self.settings.lease_ttl,
            ),
            self.settings.lease_ttl,
            self.shutdown.clone(),
        );
        (queue, reader)
    }

    /// Whether the automatic backup expiry of `table` is due (and if so, marks it run): at
    /// most once per `backup_expiry_interval` per table in this context, the first one an
    /// interval after the table was first seen. Never with a zero interval.
    pub(crate) fn backup_expiry_due(&self, table: &str) -> bool {
        let interval =
            i64::try_from(self.settings.backup_expiry_interval.as_millis()).unwrap_or(i64::MAX);
        if interval <= 0 {
            return false;
        }
        let now = i64::try_from(self.clock.now().as_millis()).unwrap_or(i64::MAX);
        let Ok(mut g) = self.expiry_checked.lock() else {
            return false;
        };
        let last = *g.entry(table.to_string()).or_insert(now);
        if now.saturating_sub(last) < interval {
            return false;
        }
        g.insert(table.to_string(), now);
        true
    }

    pub(crate) fn now_ms(&self) -> u64 {
        u64::try_from(self.clock.now().as_millis()).unwrap_or(u64::MAX)
    }
}
