//! What every runner gets: stores, sinks, sources, the table registry, settings.

use crate::hooks::Hooks;
use crate::source::OracleEngineSource;
use crate::stream::CdcHandle;
use async_trait::async_trait;
use dse_coord_local::{Clock, Local};
use dse_core::meta_columns::MetaColumnNames;
use dse_core::traits::{ConcurrencyLimiter, LeaseStore, Notifier, SecretProvider, StateStore};
use dse_core::{Error, Result};
use dse_engine::{
    EngineSource, LogSink, PauseController, RawApplier, RawWriter, ReaderConcurrency,
    ReaderRuntime, ShutdownSignal, SwapTarget, TableSchema, WriteGate, worker_no,
};
use dse_reconcile::{DorisLogSide, KeySide, OracleCdcSide, ReconcileBinding};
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
    /// Make the sink use `ddl`'s binding (names and location) for its table.
    fn bind(&self, ddl: &TableDdl) -> Result<()>;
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
    pub doris: Doris,
    pub bindings: Bindings,
}

#[async_trait]
impl SinkAdmin for DorisAdmin {
    fn bind(&self, ddl: &TableDdl) -> Result<()> {
        self.bindings.insert(ddl.binding.clone())
    }

    async fn rename_meta_columns(
        &self,
        ddl: &TableDdl,
        next: &MetaColumnNames,
    ) -> Result<(TableDdl, String)> {
        let report = rename_meta_columns(&self.doris, ddl, next).await?;
        let applied = report.steps.iter().filter(|s| s.applied).count();
        let summary = format!(
            "{applied} of {} column renames applied ({} already done), {} comments restored",
            report.steps.len(),
            report.steps.len() - applied,
            report.comments_fixed.len()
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
        let sinks = Self {
            log: Arc::new(DorisLogSink::new(doris.clone(), bindings.clone())),
            applier: Arc::new(DorisRawApplier::new(
                doris.clone(),
                bindings.clone(),
                worker_id,
                worker_no(worker_id),
            )?),
            writer: Arc::new(DorisRawWriter::new(doris.clone(), bindings.clone())),
            swap: Arc::new(DorisSwapTarget::new(
                doris.clone(),
                bindings.clone(),
                resolver,
                backup_retention,
            )),
            admin: Arc::new(DorisAdmin {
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
}

impl TableEntry {
    pub fn schema(&self) -> Arc<TableSchema> {
        Arc::clone(&self.ddl.binding.schema)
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
        let log = DorisLogSide::new(self.doris.sql.clone(), &binding)?;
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
}

impl Default for PipelineSettings {
    fn default() -> Self {
        Self {
            lease_ttl: Duration::from_secs(30),
            checkpoint_interval: Duration::from_secs(5),
            poll_interval: Duration::from_millis(500),
            max_wait: Duration::from_millis(500),
            max_poll_serials: Some(20_000),
            batch_rows: 10_000,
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
    pub settings: PipelineSettings,
    sources: Arc<RwLock<HashMap<String, Arc<dyn EngineSource>>>>,
    tables: Arc<RwLock<HashMap<String, TableEntry>>>,
    streams: Arc<RwLock<HashMap<String, Arc<CdcHandle>>>>,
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
            hooks: Hooks::default(),
            settings,
            sources: Arc::default(),
            tables: Arc::default(),
            streams: Arc::default(),
        }
    }

    pub fn with_reconcile(mut self, sides: Arc<dyn ReconcileSides>) -> Self {
        self.reconcile = Some(sides);
        self
    }

    pub fn with_hooks(mut self, hooks: Hooks) -> Self {
        self.hooks = hooks;
        self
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

    pub(crate) fn update_table(&self, table: &str, f: impl FnOnce(&mut TableEntry)) -> Result<()> {
        let mut entry = self.table(table)?;
        f(&mut entry);
        self.put_table(entry)
    }

    /// The CDC stream of `table` running in this process, if any.
    pub fn stream(&self, table: &str) -> Option<Arc<CdcHandle>> {
        self.streams.read().ok()?.get(table).cloned()
    }

    pub(crate) fn put_stream(&self, handle: Arc<CdcHandle>) -> Result<()> {
        let mut g = self.streams.write().map_err(|_| poisoned())?;
        if g.get(handle.table()).is_some_and(|h| !h.is_stopped()) {
            return Err(Error::Busy);
        }
        g.insert(handle.table().to_string(), handle);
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

    pub(crate) fn now_ms(&self) -> u64 {
        u64::try_from(self.clock.now().as_millis()).unwrap_or(u64::MAX)
    }
}
