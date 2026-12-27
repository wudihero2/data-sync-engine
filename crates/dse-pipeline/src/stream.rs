//! The CDC stream of one table, run by the worker holding the table's enumerator lease.
//!
//! A [`CdcHandle`] is the **stream owner**: between two CDC steps it reads the table's control
//! record ([`crate::control`]) and
//!
//! - mirrors the configured pause flag into the job,
//! - runs queued operations (SwitchSource, rewind, re-read serials, rename) that need the
//!   stream stopped or restarted ([`crate::ops`]),
//!
//! so runners in other processes never touch its memory. It also persists the job's
//! **coverage point** ([`CdcStreamJob::saved_coverage_ms`]) in each checkpoint, which SwitchSource anchors its rewind on from any process.
//!
//! When the backlog is large the job splits it into serial ranges; they go to a queue private
//! to this stream (no other job kind can lease them) and `backlog_readers` readers read them in
//! parallel, then hand them to the job to log one at a time.

use crate::context::{PipelineContext, PipelineSettings, TableEntry};
use crate::control::{OpState, PendingOomPause, TableControl};
use crate::probe::MAX_IDLE_INTERVAL;
use dse_coord_local::Local;
use dse_core::alert::EngineAlert;
use dse_core::traits::{Checkpoint, LeaseStore, WorkQueue};
use dse_core::{Error, RecordBatch, Result, Split};
use dse_engine::{
    CdcStepOutcome, CdcStreamConfig, CdcStreamJob, DualApplyState, EngineSource, EnumeratorLease,
    ReaderConcurrency, ReaderRuntime, ReaderStepOutcome, TableCheckpointState, TableSchema,
    TimeProbe, TimeRowidPage, worker_no,
};
use dse_jobs::CdcStreamParams;
use std::collections::{BTreeMap, HashMap};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::sync::{Mutex as AsyncMutex, MutexGuard};

/// Counters of a stream's run.
#[derive(Debug, Clone, Default, PartialEq, Eq, serde::Serialize)]
pub struct StreamStats {
    pub steps: u64,
    pub rows_logged: u64,
    pub batches_written: u64,
    pub errors: u64,
    /// Backlog splits logged, per reader.
    pub backlog_splits: BTreeMap<String, u64>,
    /// Control operations run by this owner.
    pub ops_run: u64,
}

/// Engine configuration of a CDC stream.
pub fn cdc_config(
    ctx: &PipelineContext,
    schema: Arc<TableSchema>,
    params: &CdcStreamParams,
    job_id: u64,
) -> CdcStreamConfig {
    let entry = ctx.table(&schema.table).ok();
    let mut cfg = cdc_config_for_entry(ctx, schema, params, job_id, entry.as_ref());
    // Validated when the table config is stored; an invalid one fails at stream start.
    if let Some(tc) = entry.and_then(|e| e.cdc_capture.time_config().ok()) {
        cfg.time_capture = tc;
    }
    cfg
}

/// Engine configuration of a CDC stream with the per-table settings of `entry` (flush size,
/// `max_wait`, suspect-hole threshold of its source) over the worker defaults.
pub fn cdc_config_for_entry(
    ctx: &PipelineContext,
    schema: Arc<TableSchema>,
    params: &CdcStreamParams,
    job_id: u64,
    entry: Option<&TableEntry>,
) -> CdcStreamConfig {
    let s = &ctx.settings;
    let tuning = entry.map(|e| &e.tuning);
    let rows = tuning
        .and_then(|t| t.max_rows)
        .or(params.batch_size)
        .unwrap_or(s.batch_rows)
        .max(1);
    let mut cfg = CdcStreamConfig::default_for(schema, ctx.worker_id.clone());
    cfg.worker_no = worker_no(&ctx.worker_id);
    cfg.job_id = job_id;
    cfg.lease_ttl = s.lease_ttl;
    cfg.checkpoint_interval = tuning
        .and_then(|t| t.checkpoint_interval())
        .unwrap_or(s.checkpoint_interval);
    cfg.hole_suspect_after = entry.map_or(s.hole_suspect_after, |e| e.hole_suspect_after(s));
    cfg.parallel_split_threshold = s.parallel_split_threshold;
    cfg.parallel_split_size = s.parallel_split_size.max(1);
    cfg.max_poll_serials = s.max_poll_serials;
    cfg.trigger.max_rows = rows;
    if let Some(bytes) = tuning.and_then(|t| t.max_bytes) {
        cfg.trigger.max_bytes = bytes;
    }
    cfg.trigger.max_wait = entry
        .and_then(|e| e.max_wait_ms)
        .map(Duration::from_millis)
        .unwrap_or(s.max_wait);
    cfg.aimd_initial = rows;
    cfg.aimd_ceiling = rows.saturating_mul(5).max(rows);
    cfg.aimd_floor_retries = s.aimd_floor_retries;
    cfg.aimd_floor_backoff = s.aimd_floor_backoff;
    cfg
}

/// Split data read ahead by a backlog reader, served to the job's `ingest_parallel_split`.
type Prefetched = Arc<Mutex<HashMap<u64, Vec<RecordBatch>>>>;

/// The job's source: serves prefetched backlog splits, delegates everything else.
struct PrefetchSource {
    inner: Arc<dyn EngineSource>,
    cache: Prefetched,
}

#[async_trait::async_trait]
impl EngineSource for PrefetchSource {
    fn source_name(&self) -> &str {
        self.inner.source_name()
    }
    fn open_reader(&self) -> Box<dyn dse_core::traits::Source> {
        self.inner.open_reader()
    }
    async fn read_split_all(&self, split: &Split) -> Result<Vec<RecordBatch>> {
        if split.id != 0
            && let Some(b) = self.cache.lock().ok().and_then(|mut c| c.remove(&split.id))
        {
            return Ok(b);
        }
        self.inner.read_split_all(split).await
    }
    async fn max_serial_id(&self, table: &str) -> Result<Option<u64>> {
        self.inner.max_serial_id(table).await
    }
    async fn binary_search_serial_by_time(&self, table: &str, t: i64) -> Result<Option<u64>> {
        self.inner.binary_search_serial_by_time(table, t).await
    }
    async fn max_watermark(&self, table: &str) -> Result<Option<i64>> {
        self.inner.max_watermark(table).await
    }
    async fn plan_snapshot_splits(&self, job: u64, table: &str, n: usize) -> Result<Vec<Split>> {
        self.inner.plan_snapshot_splits(job, table, n).await
    }
    async fn split_cuts(&self, table: &str) -> Result<dse_engine::SplitCuts> {
        self.inner.split_cuts(table).await
    }
    fn gates_oracle_slots(&self) -> bool {
        self.inner.gates_oracle_slots()
    }
    async fn reconcile_cdc_distinct_count(&self, table: &str, a: u64, b: u64) -> Result<u64> {
        self.inner.reconcile_cdc_distinct_count(table, a, b).await
    }
    fn current_time_ms(&self) -> i64 {
        self.inner.current_time_ms()
    }
    fn supports_grouped_probe(&self) -> bool {
        self.inner.supports_grouped_probe()
    }
    async fn probe_changes(
        &self,
        tables: &[dse_engine::ProbeRequest],
    ) -> Result<BTreeMap<String, dse_engine::ProbeMax>> {
        self.inner.probe_changes(tables).await
    }
    async fn time_probe(&self, table: &str) -> Result<TimeProbe> {
        self.inner.time_probe(table).await
    }
    async fn read_time_range(&self, table: &str, lo: i64, hi: i64) -> Result<Vec<RecordBatch>> {
        self.inner.read_time_range(table, lo, hi).await
    }
    async fn estimate_time_range(&self, table: &str, lo: i64, hi: i64, cap: u64) -> Result<u64> {
        self.inner.estimate_time_range(table, lo, hi, cap).await
    }
    async fn time_bucket_counts(
        &self,
        table: &str,
        lo: i64,
        hi: i64,
    ) -> Result<BTreeMap<i64, u64>> {
        self.inner.time_bucket_counts(table, lo, hi).await
    }
    async fn time_rowids(
        &self,
        table: &str,
        lo: i64,
        hi: i64,
        limit: usize,
    ) -> Result<TimeRowidPage> {
        self.inner.time_rowids(table, lo, hi, limit).await
    }
    async fn read_time_rowids(&self, table: &str, rowids: &[String]) -> Result<Vec<RecordBatch>> {
        self.inner.read_time_rowids(table, rowids).await
    }
}

/// The running job and what belongs to it.
struct Running {
    job: CdcStreamJob,
    source: Arc<dyn EngineSource>,
    queue: Arc<Local>,
    cache: Prefetched,
    oom_pause_pending: Option<PendingOomPause>,
    oom_reset_pending: bool,
    /// The capture configuration the job was started with.
    cdc_capture: dse_core::CdcCaptureSpec,
    /// Flush limits the job was started with (`TableTuning::max_rows`, `max_bytes`).
    flush: (Option<u64>, Option<u64>),
    /// Suspect-hole threshold the job was started with.
    hole_suspect_after: Option<Duration>,
    /// Effective Doris log group-commit sync mode the job was started with.
    log_group_commit_sync: bool,
}

/// One table's CDC stream (see the module docs).
pub struct CdcHandle {
    ctx: PipelineContext,
    table: String,
    job_id: u64,
    params: CdcStreamParams,
    job: Arc<AsyncMutex<Option<Running>>>,
    stopped: AtomicBool,
    steps: AtomicU64,
    rows: AtomicU64,
    batches: AtomicU64,
    errors: AtomicU64,
    ops_run: AtomicU64,
    backlog: Arc<Mutex<BTreeMap<String, u64>>>,
    /// Wakes an idle stream sleeping on the grouped probe (probe hit or stop).
    wake: Arc<tokio::sync::Notify>,
    /// Engine clock (ms) of the last capture-configuration check (`i64::MIN`: never).
    config_checked_ms: std::sync::atomic::AtomicI64,
    config_restarts: AtomicU64,
    /// Restarts at a safe point to apply a source column type change.
    source_change_restarts: AtomicU64,
    /// `DSE-016` was raised for the current re-initialization marker.
    reinit_alerted: AtomicBool,
    /// Poll interval and idle-backoff ceiling in ms; follow the table's tuning while running.
    poll_ms: AtomicU64,
    poll_max_ms: AtomicU64,
    /// Periodic checkpoint interval in ms; follows the table's tuning while running.
    checkpoint_interval_ms: AtomicU64,
}

/// Effective periodic checkpoint interval of a stream: the table's tuning, else the worker
/// setting (`DSE_PIPELINE_CHECKPOINT_INTERVAL_SECS`, default 5 s).
pub(crate) fn resolve_checkpoint_interval(
    settings: &PipelineSettings,
    tuning: &dse_core::TableTuning,
) -> Duration {
    tuning
        .checkpoint_interval()
        .unwrap_or(settings.checkpoint_interval)
}

/// Poll interval and idle-backoff ceiling of a stream, in ms: the table's tuning, else the job
/// parameter, else the worker setting (the ceiling: else [`IDLE_MAX_BACKOFF`]); never below
/// [`MIN_POLL_INTERVAL`], and the ceiling never below the interval.
pub(crate) fn resolve_poll_ms(
    settings: &PipelineSettings,
    params: &CdcStreamParams,
    tuning: &dse_core::TableTuning,
) -> (u64, u64) {
    let floor = u64::try_from(MIN_POLL_INTERVAL.as_millis()).unwrap_or(200);
    let base = tuning
        .poll_interval_ms
        .or(params.poll_interval_ms)
        .unwrap_or_else(|| u64::try_from(settings.poll_interval.as_millis()).unwrap_or(u64::MAX))
        .max(floor);
    let ceiling = tuning
        .poll_max_ms
        .unwrap_or_else(|| u64::try_from(IDLE_MAX_BACKOFF.as_millis()).unwrap_or(5000))
        .max(base);
    (base, ceiling)
}

/// The alert of a failed CDC step: Doris `-235` (too many versions) is a write overload
/// (DSE-005, the stream backs off for compaction); anything else is a retried step failure
/// (DSE-012).
pub(crate) fn step_error_alert(table: &str, too_many_versions: bool) -> (EngineAlert, String) {
    if too_many_versions {
        (
            EngineAlert::DorisOverload,
            format!("CDC write overload (Doris -235 too many versions): {table}"),
        )
    } else {
        (EngineAlert::StepFailed, format!("CDC error: {table}"))
    }
}

/// Step-error alerts of one failure streak: each kind (DSE-005 for `-235`, DSE-012 for any
/// other error) is raised once until a step succeeds, so one kind never hides the other.
#[derive(Debug, Default)]
pub(crate) struct StepAlerts(Vec<EngineAlert>);

impl StepAlerts {
    /// `true` the first time `kind` fails in this streak.
    pub(crate) fn first(&mut self, kind: EngineAlert) -> bool {
        if self.0.contains(&kind) {
            return false;
        }
        self.0.push(kind);
        true
    }

    pub(crate) fn reset(&mut self) {
        self.0.clear();
    }
}

fn ms(d: Duration) -> i64 {
    i64::try_from(d.as_millis()).unwrap_or(i64::MAX)
}

impl CdcHandle {
    /// Start the stream of `table` (taking its enumerator lease) and register it in `ctx`.
    /// `Busy` when another worker owns the stream.
    pub async fn start(
        ctx: &PipelineContext,
        table: &str,
        params: CdcStreamParams,
        job_id: u64,
    ) -> Result<Arc<Self>> {
        let entry = ctx.refresh_table(table).await?;
        if let Some(src) = &params.source
            && src != &entry.source
        {
            return Err(Error::InvalidInput(format!(
                "{table} is fed by {}, not {src}; use SwitchSource",
                entry.source
            )));
        }
        let poll = resolve_poll_ms(&ctx.settings, &params, &entry.tuning);
        let cp_interval_ms =
            u64::try_from(resolve_checkpoint_interval(&ctx.settings, &entry.tuning).as_millis())
                .unwrap_or(u64::MAX);
        let handle = Arc::new(Self {
            ctx: ctx.clone(),
            table: table.to_string(),
            job_id,
            params,
            job: Arc::new(AsyncMutex::new(None)),
            stopped: AtomicBool::new(false),
            steps: AtomicU64::new(0),
            rows: AtomicU64::new(0),
            batches: AtomicU64::new(0),
            errors: AtomicU64::new(0),
            ops_run: AtomicU64::new(0),
            backlog: Arc::default(),
            wake: Arc::default(),
            config_checked_ms: std::sync::atomic::AtomicI64::new(i64::MIN),
            config_restarts: AtomicU64::new(0),
            source_change_restarts: AtomicU64::new(0),
            reinit_alerted: AtomicBool::new(false),
            poll_ms: AtomicU64::new(poll.0),
            poll_max_ms: AtomicU64::new(poll.1),
            checkpoint_interval_ms: AtomicU64::new(cp_interval_ms),
        });
        let running = handle.start_job(&entry).await?;
        *handle.job.lock().await = Some(running);
        ctx.put_stream(Arc::clone(&handle))?;
        Ok(handle)
    }

    pub fn table(&self) -> &str {
        &self.table
    }

    pub fn is_stopped(&self) -> bool {
        self.stopped.load(Ordering::SeqCst)
    }

    /// Ask [`Self::run`] to return after its current step.
    pub fn stop(&self) {
        self.stopped.store(true, Ordering::SeqCst);
        self.wake.notify_one();
    }

    pub fn stats(&self) -> StreamStats {
        StreamStats {
            steps: self.steps.load(Ordering::Relaxed),
            rows_logged: self.rows.load(Ordering::Relaxed),
            batches_written: self.batches.load(Ordering::Relaxed),
            errors: self.errors.load(Ordering::Relaxed),
            backlog_splits: self.backlog.lock().map(|g| g.clone()).unwrap_or_default(),
            ops_run: self.ops_run.load(Ordering::Relaxed),
        }
    }

    /// The configured poll interval, never below [`MIN_POLL_INTERVAL`].
    pub(crate) fn poll_interval(&self) -> Duration {
        Duration::from_millis(self.poll_ms.load(Ordering::Relaxed)).max(MIN_POLL_INTERVAL)
    }

    /// The poll interval and the idle-backoff ceiling the stream sleeps by now (they follow the
    /// table's tuning while the stream runs).
    pub fn poll_settings(&self) -> (Duration, Duration) {
        (self.poll_interval(), self.idle_ceiling())
    }

    /// The idle-backoff ceiling of a quiet stream (never below the poll interval).
    pub(crate) fn idle_ceiling(&self) -> Duration {
        Duration::from_millis(self.poll_max_ms.load(Ordering::Relaxed)).max(self.poll_interval())
    }

    /// The effective periodic checkpoint interval of the running stream (follows
    /// `TableTuning::checkpoint_interval_secs` live without a restart).
    pub fn checkpoint_interval(&self) -> Duration {
        Duration::from_millis(self.checkpoint_interval_ms.load(Ordering::Relaxed))
    }

    /// Start a job from the saved checkpoint with `entry` (the refreshed registry entry).
    async fn start_job(&self, entry: &TableEntry) -> Result<Running> {
        let ctx = &self.ctx;
        let inner = ctx.source(&entry.source)?;
        let cache: Prefetched = Arc::default();
        let source: Arc<dyn EngineSource> = Arc::new(PrefetchSource {
            inner: Arc::clone(&inner),
            cache: Arc::clone(&cache),
        });
        // Backlog splits go to a queue of this job only (split ids restart at 1 per job).
        let queue = Arc::new(Local::new(Arc::clone(&ctx.clock)));
        let mut cfg =
            cdc_config_for_entry(ctx, entry.schema(), &self.params, self.job_id, Some(entry));
        cfg.time_capture = entry.cdc_capture.time_config()?;
        cfg.notify_oom_pause = false;
        let mut job = CdcStreamJob::start(
            cfg,
            Arc::clone(&ctx.leases),
            source,
            Arc::clone(&ctx.sinks.log),
            Arc::clone(&ctx.sinks.applier),
            Arc::clone(&ctx.state),
            Arc::clone(&queue) as Arc<dyn WorkQueue>,
            ctx.write_gate.clone(),
            Arc::clone(&ctx.notifier),
            ctx.pause.clone(),
            ctx.shutdown.clone(),
            Arc::clone(&ctx.clock),
            Arc::new(Mutex::new(DualApplyState::default())),
        )
        .await?
        .ok_or(Error::Busy)?;
        job.start_background_renewal();
        // The first step on a newly acquired lease must see the persisted pause even if
        // this context cached a poll before taking ownership.
        ctx.control.invalidate_poll(&self.table).await;
        Ok(Running {
            job,
            source: inner,
            queue,
            cache,
            oom_pause_pending: None,
            oom_reset_pending: false,
            cdc_capture: entry.cdc_capture.clone(),
            flush: (entry.tuning.max_rows, entry.tuning.max_bytes),
            hole_suspect_after: entry.hole_suspect_after,
            log_group_commit_sync: ctx.log_group_commit_sync(&self.table),
        })
    }

    /// How often this stream stopped at a safe point to apply a source column type change.
    pub fn source_change_restarts(&self) -> u64 {
        self.source_change_restarts.load(Ordering::Relaxed)
    }

    /// Stop the job (its checkpoint is saved by the stop), let the watch apply the prepared
    /// source change while nothing of the table reads, then restart from the checkpoint. A
    /// failed apply keeps the old schema; the stream restarts either way. Without a job
    /// (standby, lease lost) it only applies; the next step takes the lease as usual.
    async fn restart_for_source_change(
        &self,
        watch: &dyn crate::hooks::TableConfigWatch,
        changes: &[String],
    ) -> Result<()> {
        let mut g = self.job.lock().await;
        let had_job = match g.take() {
            Some(r) => {
                self.stop_job(r).await?;
                true
            }
            None => false,
        };
        match watch.apply_source_change(&self.ctx, &self.table).await {
            Ok(true) => tracing::info!(
                table = %self.table,
                changes = ?changes,
                "source column type change applied at a stream safe point"
            ),
            Ok(false) => {}
            Err(e) => tracing::warn!(
                table = %self.table,
                error = %e,
                "source column type change not applied; the old schema stays"
            ),
        }
        if !had_job {
            return Ok(());
        }
        self.source_change_restarts.fetch_add(1, Ordering::Relaxed);
        let entry = self.ctx.refresh_table(&self.table).await?;
        match self.start_job(&entry).await {
            Ok(r) => *g = Some(r),
            Err(Error::Busy) => {}
            Err(e) => return Err(e),
        }
        Ok(())
    }

    /// How often this stream restarted itself for a capture-configuration change.
    pub fn config_restarts(&self) -> u64 {
        self.config_restarts.load(Ordering::Relaxed)
    }

    /// Every `config_watch_interval`: when the stored capture configuration differs from the
    /// running job's, re-bootstrap the table (preflight included) and restart the job from its
    /// checkpoint. The job is stopped between steps, so its checkpoint (with coverage) is
    /// saved first; a serial-to-time change then rebaselines in the new job, a knob change just
    /// takes effect. A failed reload leaves the running job as it is (retried next interval).
    async fn watch_config(&self) -> Result<()> {
        let Some(watch) = self.ctx.config_watch.clone() else {
            return Ok(());
        };
        let now = ms(self.ctx.clock.now());
        let last = self.config_checked_ms.load(Ordering::Relaxed);
        if last != i64::MIN
            && now.saturating_sub(last) < ms(self.ctx.settings.config_watch_interval)
        {
            return Ok(());
        }
        self.config_checked_ms.store(now, Ordering::Relaxed);
        // Before the no-job return: a standby stream (another worker owns the lease) or one
        // that lost its lease has no job, which is a safe point; it applies the change itself
        // so it never holds up the table's jobs (review rv-cursor4 M1).
        match watch.pending_source_change(&self.table).await {
            Ok(Some(changes)) => return self.restart_for_source_change(&*watch, &changes).await,
            Ok(None) => {}
            Err(e) => {
                tracing::warn!(table = %self.table, error = %e, "source change check failed");
            }
        }
        let running = match self.job.lock().await.as_ref() {
            Some(r) => (
                r.cdc_capture.clone(),
                r.flush,
                r.hole_suspect_after,
                r.log_group_commit_sync,
            ),
            None => return Ok(()),
        };
        let configured = match watch.config(&self.table).await {
            Ok(Some(c)) => c,
            Ok(None) => return Ok(()),
            Err(e) => {
                tracing::warn!(table = %self.table, error = %e, "reading the table configuration failed");
                return Ok(());
            }
        };
        // The poll interval and its ceiling apply to the next sleep, without a restart.
        let (base, ceiling) = resolve_poll_ms(&self.ctx.settings, &self.params, &configured.tuning);
        let base_changed = self.poll_ms.swap(base, Ordering::Relaxed) != base;
        let ceiling_changed = self.poll_max_ms.swap(ceiling, Ordering::Relaxed) != ceiling;
        if base_changed || ceiling_changed {
            tracing::info!(table = %self.table, poll_ms = base, poll_max_ms = ceiling, "poll interval changed");
        }
        // The checkpoint interval applies live to the running job and idle coverage save, without a restart.
        let cp_interval = resolve_checkpoint_interval(&self.ctx.settings, &configured.tuning);
        let cp_ms = u64::try_from(cp_interval.as_millis()).unwrap_or(u64::MAX);
        if self.checkpoint_interval_ms.swap(cp_ms, Ordering::Relaxed) != cp_ms {
            if let Some(r) = self.job.lock().await.as_mut() {
                r.job.set_checkpoint_interval(cp_interval);
            }
            tracing::info!(
                table = %self.table,
                checkpoint_interval_ms = cp_ms,
                "checkpoint interval changed"
            );
        }
        let capture_changed = configured.cdc_capture != running.0;
        let flush_changed = (configured.tuning.max_rows, configured.tuning.max_bytes) != running.1;
        let suspect_changed = configured.hole_suspect_after != running.2;
        let group_commit_changed = configured.log_group_commit_sync != running.3;
        if !(capture_changed || flush_changed || suspect_changed || group_commit_changed) {
            return Ok(());
        }
        if let Err(e) = watch.reload(&self.ctx, &self.table).await {
            tracing::warn!(
                table = %self.table,
                error = %e,
                "table configuration changed but the reload failed; the stream keeps running \
                 with the old configuration"
            );
            return Ok(());
        }
        let entry = self.ctx.refresh_table(&self.table).await?;
        if entry.cdc_capture != configured.cdc_capture {
            tracing::warn!(table = %self.table, "reload did not pick up the new capture configuration");
            return Ok(());
        }
        let mut g = self.job.lock().await;
        if let Some(r) = g.take() {
            self.stop_job(r).await?;
        }
        tracing::info!(
            table = %self.table,
            from = ?running.0.mode,
            to = ?configured.cdc_capture.mode,
            group_commit_sync = configured.log_group_commit_sync,
            "capture configuration changed: restarting the stream from its checkpoint"
        );
        self.config_restarts.fetch_add(1, Ordering::Relaxed);
        match self.start_job(&entry).await {
            Ok(r) => *g = Some(r),
            // Another worker took the lease meanwhile: it runs the stream now.
            Err(Error::Busy) => {}
            Err(e) => return Err(e),
        }
        Ok(())
    }

    /// Every `backup_expiry_interval` (first one an interval after the stream started): drop
    /// the table's expired DataInit/Full backups (GO-03), skipped while another maintenance job
    /// holds the table. A failure is logged and retried next interval; it never stops the
    /// stream.
    async fn expire_backups(&self) {
        if !self.ctx.backup_expiry_due(&self.table) {
            return;
        }
        if let Err(e) = crate::restore::expire_backups_now(&self.ctx, &self.table).await {
            tracing::warn!(table = %self.table, error = %e, "automatic backup expiry failed; retrying next interval");
        }
    }

    /// The job, for inspection between steps (`None` while it is restarting or owned
    /// elsewhere). Do not hold the guard across other runners' work.
    pub async fn lock(&self) -> JobGuard<'_> {
        JobGuard(self.job.lock().await)
    }

    /// Serve the control record (throttled), then run one CDC step and keep the coverage
    /// point. Returns `Idle` while the job is down (another worker owns the lease).
    pub async fn step(&self) -> Result<CdcStepOutcome> {
        self.watch_config().await?;
        self.expire_backups().await;
        {
            let mut guard = self.job.lock().await;
            if guard.is_none() {
                if self.is_stopped() {
                    return Ok(CdcStepOutcome::Shutdown);
                }
                // Take the stream back after an operation or when the old owner died.
                match self
                    .start_job(&self.ctx.refresh_table(&self.table).await?)
                    .await
                {
                    Ok(r) => *guard = Some(r),
                    Err(Error::Busy) => return Ok(CdcStepOutcome::Idle),
                    Err(e) => return Err(e),
                }
            }
            let r = guard.as_mut().ok_or(Error::Busy)?;
            if r.job.is_lease_lost() {
                return Err(Error::StaleToken);
            }
            if r.oom_pause_pending.is_some() {
                self.persist_oom_pause(r).await?;
                return Ok(CdcStepOutcome::Paused);
            }
            self.persist_oom_reset(r).await?;
        }
        let snapshot = self
            .ctx
            .control
            .poll(&self.table, self.ctx.settings.control_poll)
            .await?;
        if let Err(e) = self.serve_control(&snapshot.control).await {
            tracing::warn!(table = %self.table, error = %e, "serving the control record failed");
        }
        let mut g = self.job.lock().await;
        let Some(r) = g.as_mut() else {
            return Ok(CdcStepOutcome::Idle);
        };
        let mut paused = snapshot.paused;
        let now_ms = u64::try_from(self.ctx.clock.now().as_millis()).unwrap_or(u64::MAX);
        if paused == Some(true)
            && snapshot
                .oom_pause
                .and_then(|state| state.resume_at_ms)
                .is_some_and(|at| now_ms >= at)
        {
            r.job.renew_lease().await?;
            if self
                .ctx
                .control
                .resume_after_oom(&self.table, now_ms)
                .await?
            {
                r.job.probe_at_aimd_floor();
            }
            self.ctx.control.invalidate_poll(&self.table).await;
            paused = self
                .ctx
                .control
                .poll(&self.table, self.ctx.settings.control_poll)
                .await?
                .paused;
        }
        // An approved identity change voided the checkpoint: never read from it (GC-02).
        let reinit_block = snapshot
            .reinit
            .as_ref()
            .filter(|m| m.blocks_stream())
            .cloned();
        self.alert_reinit(reinit_block.as_ref()).await;
        if reinit_block.is_some() {
            paused = Some(true);
        }
        dse_engine::ops_metrics::set_oom_paused(
            &self.table,
            paused == Some(true) && snapshot.oom_pause.is_some(),
        );
        if let Some(paused) = paused
            && paused != self.ctx.pause.is_paused(&self.table)
        {
            if paused {
                self.ctx.pause.pause(&self.table);
            } else {
                self.ctx.pause.resume(&self.table);
            }
        }
        let out = r.job.step_once(false).await;
        let logged = r.job.take_log_write_success();
        self.steps.fetch_add(1, Ordering::Relaxed);
        if !matches!(out, Ok(CdcStepOutcome::PausedOnOom)) && logged && snapshot.oom_pause.is_some()
        {
            r.oom_reset_pending = true;
            self.persist_oom_reset(r).await?;
        }
        match &out {
            Ok(CdcStepOutcome::PausedOnOom) => {
                r.oom_pause_pending = Some(PendingOomPause::new(logged));
                self.persist_oom_pause(r).await?;
            }
            Ok(CdcStepOutcome::Processed {
                rows_logged,
                batches_written,
                ..
            }) => {
                self.rows.fetch_add(*rows_logged, Ordering::Relaxed);
                self.batches.fetch_add(*batches_written, Ordering::Relaxed);
            }
            Ok(CdcStepOutcome::Idle) => {
                // A quiet table saves no checkpoints: move the persisted coverage forward
                // with an explicit save every `checkpoint_interval`.
                let persisted = r.job.saved_coverage_ms();
                let interval = ms(self.checkpoint_interval());
                let stale = r.job.coverage_ms().is_some_and(|c| {
                    persisted.is_none_or(|p| c.saturating_sub(p) >= interval.max(1))
                });
                if stale {
                    let _ = r.job.save_checkpoint_now().await;
                }
            }
            Ok(CdcStepOutcome::EnqueuedBacklogSplits(n)) => {
                let n = *n;
                drop(g);
                let backlog = self.drain_backlog(n).await;
                if let Some(r) = self.job.lock().await.as_mut()
                    && r.job.take_log_write_success()
                    && snapshot.oom_pause.is_some()
                {
                    r.oom_reset_pending = true;
                    self.persist_oom_reset(r).await?;
                }
                backlog?;
                return out;
            }
            Err(_) => {
                self.errors.fetch_add(1, Ordering::Relaxed);
            }
            _ => {}
        }
        out
    }

    async fn persist_oom_pause(&self, running: &mut Running) -> Result<()> {
        running.job.renew_lease().await?;
        if let Some(pending) = &mut running.oom_pause_pending {
            let now_ms = u64::try_from(self.ctx.clock.now().as_millis()).unwrap_or(u64::MAX);
            let state = self
                .ctx
                .control
                .pause_after_oom(&self.table, pending, self.ctx.settings.oom_recovery, now_ms)
                .await?;
            running.oom_pause_pending = None;
            if let Some(state) = state {
                let _ = self.ctx.notifier.notify_oom_pause(&self.table, state).await;
            }
        }
        Ok(())
    }

    async fn persist_oom_reset(&self, running: &mut Running) -> Result<()> {
        if running.oom_reset_pending {
            running.job.renew_lease().await?;
            self.ctx.control.reset_oom_count(&self.table).await?;
            running.oom_reset_pending = false;
        }
        Ok(())
    }

    /// Stop the job, saving coverage atomically with its checkpoint.
    async fn stop_job(&self, r: Running) -> Result<()> {
        let mut job = r.job;
        let _ = job.save_checkpoint_now().await;
        job.graceful_shutdown().await
    }

    /// Raise `DSE-016` once when the stream becomes blocked by a re-initialization marker.
    async fn alert_reinit(&self, block: Option<&dse_core::identity::ReinitRequired>) {
        match block {
            Some(m) => {
                if !self.reinit_alerted.swap(true, Ordering::Relaxed) {
                    let text = m.describe(&self.table);
                    tracing::warn!(table = %self.table, "{text}");
                    let _ = self
                        .ctx
                        .notifier
                        .alert(
                            EngineAlert::ReinitRequired,
                            &self.table,
                            &format!("re-initialization required: {}", self.table),
                            &text,
                        )
                        .await;
                }
            }
            None => self.reinit_alerted.store(false, Ordering::Relaxed),
        }
    }

    /// Run the next queued operation.
    async fn serve_control(&self, ctl: &TableControl) -> Result<()> {
        let stale_before = ms(self.ctx.clock.now()) - ms(self.ctx.settings.lease_ttl * 2);
        let Some(op) = ctl.next_runnable(stale_before).cloned() else {
            return Ok(());
        };
        if !crate::ops::claim(&self.ctx, &self.table, &op.id, stale_before).await? {
            return Ok(());
        }
        self.ops_run.fetch_add(1, Ordering::Relaxed);
        self.run_op_as_owner(&op.id, &op.request).await
    }

    /// Stop the job (checkpoint and coverage saved), run `req` under the enumerator lease and
    /// start the job again from the result.
    async fn run_op_as_owner(&self, id: &str, req: &crate::control::OpRequest) -> Result<()> {
        let mut g = self.job.lock().await;
        if let Some(r) = g.take() {
            self.stop_job(r).await?;
        }
        let mut lease = acquire_lease(&self.ctx, &self.table).await?;
        lease.start_background_renewal(self.ctx.settings.lease_ttl / 3);
        let res = crate::ops::execute(&self.ctx, &self.table, id, req, &lease).await;
        let recorded = async {
            lease.renew_now().await?;
            crate::ops::finish(&self.ctx, &self.table, id, res).await
        }
        .await;
        let _ = lease.release().await;
        match self
            .start_job(&self.ctx.refresh_table(&self.table).await?)
            .await
        {
            Ok(r) => *g = Some(r),
            // Someone else took the lease in between: they run the stream now.
            Err(Error::Busy) => {}
            Err(e) => {
                tracing::warn!(table = %self.table, error = %e, "restarting the stream failed");
            }
        }
        recorded
    }

    /// Read the job's backlog splits with `backlog_readers` readers in parallel; each split is
    /// read ahead without the job and then logged by the job.
    async fn drain_backlog(&self, enqueued: usize) -> Result<()> {
        let (queue, source, cache) = {
            let g = self.job.lock().await;
            let r = g.as_ref().ok_or(Error::Busy)?;
            (
                Arc::clone(&r.queue),
                Arc::clone(&r.source),
                Arc::clone(&r.cache),
            )
        };
        let ctx = &self.ctx;
        let n = ctx.settings.backlog_readers.max(1);
        let failures: Arc<Mutex<HashMap<u64, u32>>> = Arc::default();
        let mut set = tokio::task::JoinSet::new();
        for i in 0..n {
            let reader_id = format!("{}-backlog-{i}", ctx.worker_id);
            let reader = ReaderRuntime::new(
                reader_id.clone(),
                Arc::clone(&queue) as Arc<dyn WorkQueue>,
                Arc::clone(&ctx.limiter),
                ReaderConcurrency::for_endpoints(
                    source.source_name(),
                    ctx.settings.oracle_readers,
                    "doris",
                    ctx.settings.doris_writers,
                    ctx.settings.lease_ttl,
                ),
                ctx.settings.lease_ttl,
                ctx.shutdown.clone(),
            );
            let (source, cache, job, backlog, failures) = (
                Arc::clone(&source),
                Arc::clone(&cache),
                Arc::clone(&self.job),
                Arc::clone(&self.backlog),
                Arc::clone(&failures),
            );
            let rows = Arc::new(AtomicU64::new(0));
            let rows_out = Arc::clone(&rows);
            let mut wait = spin_backoff(&reader_id);
            set.spawn(dse_source_oracle::inherit(async move {
                let mut idle = 0;
                loop {
                    let (source, cache, job, rows) = (
                        Arc::clone(&source),
                        Arc::clone(&cache),
                        Arc::clone(&job),
                        Arc::clone(&rows),
                    );
                    let out = reader
                        .poll_once(
                            move |split| async move {
                                let data = source.read_split_all(&split).await?;
                                cache.lock().map_err(|_| poisoned())?.insert(split.id, data);
                                let mut g = job.lock().await;
                                let r = g.as_mut().ok_or(Error::Busy)?;
                                let n = r.job.ingest_parallel_split(&split).await?;
                                rows.fetch_add(n, Ordering::Relaxed);
                                Ok(n)
                            },
                            false,
                        )
                        .await?;
                    match out {
                        ReaderStepOutcome::Completed { .. } => {
                            idle = 0;
                            wait.reset();
                            if let Ok(mut b) = backlog.lock() {
                                *b.entry(reader_id.clone()).or_default() += 1;
                            }
                        }
                        ReaderStepOutcome::Failed {
                            split_id,
                            retryable,
                        } => {
                            let n = {
                                let mut f = failures.lock().map_err(|_| poisoned())?;
                                let n = f.entry(split_id).or_default();
                                *n += 1;
                                *n
                            };
                            tracing::warn!(
                                split_id,
                                retryable,
                                attempts = n,
                                "backlog split failed"
                            );
                            if n >= 3 {
                                // Leave it: the range becomes holes or the next backlog round.
                                return Err(Error::Backend(format!(
                                    "backlog split {split_id} failed {n} times"
                                )));
                            }
                            // Do not re-read the source at once.
                            tokio::time::sleep(wait.next()).await;
                        }
                        ReaderStepOutcome::ConcurrencySaturated => {
                            // Each poll takes and releases limiter slots (coordination store).
                            tokio::time::sleep(wait.next()).await;
                        }
                        ReaderStepOutcome::Idle => {
                            // Splits leased by the other readers may still come back on failure.
                            // At most three idle polls per reader per drain, so a short wait.
                            idle += 1;
                            if idle > 2 {
                                return Ok(rows_out.load(Ordering::Relaxed));
                            }
                            tokio::time::sleep(Duration::from_millis(10)).await;
                        }
                        ReaderStepOutcome::Shutdown => return Ok(0),
                    }
                }
            }));
        }
        let mut rows = 0;
        let mut first_err = None;
        while let Some(r) = set.join_next().await {
            match r {
                Ok(Ok(n)) => rows += n,
                Ok(Err(e)) => {
                    first_err.get_or_insert(e);
                }
                Err(e) => {
                    first_err.get_or_insert(Error::Backend(format!("backlog reader: {e}")));
                }
            }
        }
        self.rows.fetch_add(rows, Ordering::Relaxed);
        tracing::debug!(table = %self.table, enqueued, rows, "backlog drained");
        match first_err {
            Some(e) => Err(e),
            None => Ok(()),
        }
    }

    /// Step until [`Self::stop`], context shutdown or lease loss. Transient errors are reported
    /// through the notifier and retried with jittered exponential backoff (polled rows are kept
    /// by the job). Doris BE `-235` (too many versions) uses a higher backoff floor (`2 s -> 60 s`)
    /// so cumulative compaction can catch up without shrinking AIMD batch size.
    pub async fn run(&self, ctx: &PipelineContext) -> Result<StreamStats> {
        let mut poll = self.poll_interval();
        let mut ceiling = self.idle_ceiling();
        let mut backoff = RetryBackoff::new(&self.table, poll);
        let mut idle_backoff = idle_backoff(&self.table, poll, ceiling);
        let mut alerted = StepAlerts::default();
        while !self.is_stopped() && !ctx.shutdown.is_shutdown() {
            let step = self.step().await;
            // `step` runs the configuration watch: a changed poll interval or ceiling takes
            // effect for the sleep below.
            if (self.poll_interval(), self.idle_ceiling()) != (poll, ceiling) {
                poll = self.poll_interval();
                ceiling = self.idle_ceiling();
                backoff = RetryBackoff::new(&self.table, poll);
                idle_backoff = self::idle_backoff(&self.table, poll, ceiling);
            }
            match step {
                Ok(CdcStepOutcome::Processed { .. } | CdcStepOutcome::EnqueuedBacklogSplits(_)) => {
                    backoff.reset();
                    idle_backoff.reset();
                    alerted.reset();
                }
                Ok(CdcStepOutcome::Shutdown) => break,
                Ok(outcome) => {
                    backoff.reset();
                    alerted.reset();
                    if !matches!(outcome, CdcStepOutcome::Idle) {
                        idle_backoff.reset();
                    }
                    let delay = if matches!(outcome, CdcStepOutcome::RetryingOnOom) {
                        self.job
                            .lock()
                            .await
                            .as_ref()
                            .and_then(|r| r.job.oom_retry_delay())
                            .map_or(poll, |remaining| poll.min(remaining))
                    } else if matches!(outcome, CdcStepOutcome::Idle) {
                        // A quiet table backs off to `IDLE_MAX_BACKOFF`; buffered rows
                        // still flush when due.
                        let at_ceiling = idle_backoff.at_ceiling();
                        let idle = idle_backoff.next();
                        // At the ceiling a source with a grouped probe takes over: the stream
                        // sleeps until the probe sees a change (or `MAX_IDLE_INTERVAL`).
                        if at_ceiling && self.idle_until_probe(ctx, poll).await {
                            continue;
                        }
                        self.job
                            .lock()
                            .await
                            .as_ref()
                            .and_then(|r| r.job.pending_flush_delay())
                            .map_or(idle, |remaining| idle.min(remaining))
                    } else {
                        poll
                    };
                    tokio::time::sleep(delay).await;
                }
                Err(Error::StaleToken) => {
                    // A fenced WriteGate permit does not fence the enumerator.
                    // Keep the pending apply in that case. A genuinely lost
                    // owner discards its state once, then stands by.
                    let lost = {
                        let mut guard = self.job.lock().await;
                        if guard.as_ref().is_some_and(|r| r.job.is_lease_lost()) {
                            *guard = None;
                            true
                        } else {
                            false
                        }
                    };
                    if lost {
                        tracing::warn!(table = %self.table, "stream lease lost");
                        dse_engine::ops_metrics::record_stream_lease_lost();
                        let _ = ctx
                            .notifier
                            .alert(
                                EngineAlert::LeaseLost,
                                &self.table,
                                &format!("CDC stream lease lost: {}", self.table),
                                &format!(
                                    "Worker {} lost the enumerator lease of '{}' (fenced or \
                                     renewal failed); the stream stopped here and another \
                                     worker takes the table over.",
                                    ctx.worker_id, self.table
                                ),
                            )
                            .await;
                    }
                    let delay = backoff.next_non_oom().max(ctx.settings.lease_ttl / 10);
                    tokio::time::sleep(delay).await;
                }
                Err(e) => {
                    let too_many_versions = is_too_many_versions(&e);
                    tracing::warn!(
                        table = %self.table,
                        too_many_versions,
                        error = %e,
                        "CDC step failed"
                    );
                    let (kind, subject) = step_error_alert(&self.table, too_many_versions);
                    if alerted.first(kind) {
                        let _ = ctx
                            .notifier
                            .alert(kind, &self.table, &subject, &e.to_string())
                            .await;
                    }
                    let delay = backoff.next_for(&e);
                    tokio::time::sleep(delay).await;
                }
            }
        }
        Ok(self.stats())
    }

    /// Sleep until the source's grouped probe sees a change for this table, the safety-net
    /// interval passes or something scheduled is due (hole re-read, flush, sweep), whichever
    /// is first. Returns `false` without waiting when the source has no grouped probe or the
    /// job must keep polling on its own.
    async fn idle_until_probe(&self, ctx: &PipelineContext, poll: Duration) -> bool {
        let (source, position, due) = {
            let guard = self.job.lock().await;
            let Some(r) = guard.as_ref() else {
                return false;
            };
            if !r.source.supports_grouped_probe() {
                return false;
            }
            let Some(position) = r.job.probe_position() else {
                return false;
            };
            (Arc::clone(&r.source), position, r.job.idle_wake_delay())
        };
        // Never sleep past the capture-configuration check (`watch_config` runs at the next
        // step), so a `cdc-capture` change is still applied within about its interval.
        let cap = MAX_IDLE_INTERVAL.min(ctx.settings.config_watch_interval.max(poll));
        let limit = due.unwrap_or(cap).clamp(poll, cap);
        let _registration =
            ctx.probes
                .register(&source, &self.table, position, Arc::clone(&self.wake));
        let deadline = tokio::time::Instant::now() + limit;
        loop {
            let left = deadline.saturating_duration_since(tokio::time::Instant::now());
            if left.is_zero() || self.is_stopped() || ctx.shutdown.is_shutdown() {
                break;
            }
            // Short slices keep stop and shutdown prompt (the shutdown signal is polled).
            tokio::select! {
                () = self.wake.notified() => break,
                () = tokio::time::sleep(left.min(Duration::from_secs(1))) => {}
            }
        }
        true
    }

    /// Stop, save the checkpoint and coverage, release the lease and unregister.
    pub async fn shutdown(&self, ctx: &PipelineContext) -> Result<()> {
        self.stop();
        let running = self.job.lock().await.take();
        ctx.remove_stream(&self.table);
        match running {
            Some(r) => self.stop_job(r).await,
            None => Ok(()),
        }
    }

    /// Simulate a crash: forget the job without saving or releasing anything (tests).
    pub async fn abandon(&self) {
        self.stop();
        // Dropping cancels renewal without releasing the remote lease.
        drop(self.job.lock().await.take());
        self.ctx.remove_stream(&self.table);
    }
}

/// The locked job of a [`CdcHandle`].
pub struct JobGuard<'a>(MutexGuard<'a, Option<Running>>);

impl JobGuard<'_> {
    pub fn as_ref(&self) -> Option<&CdcStreamJob> {
        self.0.as_ref().map(|r| &r.job)
    }
    pub fn as_mut(&mut self) -> Option<&mut CdcStreamJob> {
        self.0.as_mut().map(|r| &mut r.job)
    }
    /// Take the job out (the handle restarts one on its next step).
    pub fn take(&mut self) -> Option<CdcStreamJob> {
        self.0.take().map(|r| r.job)
    }
}

fn poisoned() -> Error {
    Error::Backend("stream state poisoned".into())
}

/// Serialize table rebuilds, destructive purges and stream reconfiguration across workers.
///
/// Waits (at most [`EXPIRY_YIELD_WAIT`]) only while the holder is an automatic backup expiry
/// pass, which is short; any other holder is `Busy` at once.
pub async fn acquire_table_maintenance(
    leases: Arc<dyn LeaseStore>,
    table: &str,
    owner: &str,
    ttl: Duration,
) -> Result<EnumeratorLease> {
    let deadline = tokio::time::Instant::now() + EXPIRY_YIELD_WAIT;
    loop {
        match try_table_maintenance(Arc::clone(&leases), table, owner, ttl).await {
            Err(Error::Busy)
                if tokio::time::Instant::now() < deadline
                    && expiry_running(leases.as_ref(), table, owner).await? =>
            {
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
            r => return r,
        }
    }
}

/// How long a maintenance job waits for an automatic backup expiry pass to finish.
pub const EXPIRY_YIELD_WAIT: Duration = Duration::from_secs(10);

fn maintenance_key(table: &str) -> String {
    format!("table:{table}:maintenance")
}

/// Lease an automatic expiry pass holds (before and around the maintenance lease).
pub(crate) fn expiry_key(table: &str) -> String {
    format!("table:{table}:expiry")
}

/// One attempt at the maintenance lease (`Busy` when held).
pub(crate) async fn try_table_maintenance(
    leases: Arc<dyn LeaseStore>,
    table: &str,
    owner: &str,
    ttl: Duration,
) -> Result<EnumeratorLease> {
    let mut lease = EnumeratorLease::acquire_key(leases, &maintenance_key(table), owner, ttl)
        .await?
        .ok_or(Error::Busy)?;
    lease.start_background_renewal(ttl / 3);
    Ok(lease)
}

/// Whether an automatic expiry pass of `table` holds its expiry lease (probed by a short
/// acquire; a pass starting during the probe skips its round).
async fn expiry_running(leases: &dyn LeaseStore, table: &str, owner: &str) -> Result<bool> {
    let probe = format!("{owner}:expiry-probe");
    match leases
        .acquire(&expiry_key(table), &probe, Duration::from_secs(5))
        .await?
    {
        Some(l) => {
            leases.release(&l).await?;
            Ok(false)
        }
        None => Ok(true),
    }
}

/// Acquire the table's enumerator lease, retrying briefly (an owner hands it over).
pub(crate) async fn acquire_lease(ctx: &PipelineContext, table: &str) -> Result<EnumeratorLease> {
    // Time-bounded rather than a fixed number of tries: with a slow coordination store a few
    // dozen attempts can be gone before a peer's short hold of the lease ends.
    let deadline = tokio::time::Instant::now() + ctx.settings.lease_ttl.max(Duration::from_secs(1));
    while tokio::time::Instant::now() < deadline {
        if let Some(l) = EnumeratorLease::acquire(
            Arc::clone(&ctx.leases),
            table,
            &ctx.worker_id,
            ctx.settings.lease_ttl,
        )
        .await?
        {
            return Ok(l);
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    Err(Error::Busy)
}

/// Load, edit and save a table's checkpoint under `lease` (its enumerator lease).
pub async fn edit_checkpoint_with(
    ctx: &PipelineContext,
    table: &str,
    source_name: &str,
    lease: &EnumeratorLease,
    edit: impl FnOnce(&mut TableCheckpointState) -> Result<()>,
) -> Result<TableCheckpointState> {
    let mut state = load_checkpoint(ctx, table, source_name).await?;
    edit(&mut state)?;
    // Validate holes before saving (the next job start would fail otherwise).
    state.restore_tracker()?;
    ctx.state
        .save_batch(&[Checkpoint {
            table: table.to_string(),
            token: lease.fencing_token(),
            state: state.to_json()?,
        }])
        .await?;
    Ok(state)
}

/// Load, edit and save a table's checkpoint, taking its enumerator lease (no stream may hold
/// it: `Busy` otherwise).
pub async fn edit_checkpoint(
    ctx: &PipelineContext,
    table: &str,
    source_name: &str,
    edit: impl FnOnce(&mut TableCheckpointState) -> Result<()>,
) -> Result<TableCheckpointState> {
    let lease = EnumeratorLease::acquire(
        Arc::clone(&ctx.leases),
        table,
        &ctx.worker_id,
        ctx.settings.lease_ttl,
    )
    .await?
    .ok_or(Error::Busy)?;
    let res = edit_checkpoint_with(ctx, table, source_name, &lease, edit).await;
    let _ = lease.release().await;
    res
}

/// The saved checkpoint of `table`, or a fresh one for `source_name`.
pub async fn load_checkpoint(
    ctx: &PipelineContext,
    table: &str,
    source_name: &str,
) -> Result<TableCheckpointState> {
    Ok(match ctx.state.load(table).await? {
        Some(cp) => TableCheckpointState::from_json(&cp.state)?,
        None => TableCheckpointState {
            source_name: source_name.to_string(),
            ..TableCheckpointState::default()
        },
    })
}

/// Is an operation finished? (used by tests and waiting runners).
pub fn op_finished(state: OpState) -> bool {
    matches!(state, OpState::Done | OpState::Failed)
}

/// Floor for a stream's poll interval (`poll_interval`, `poll_interval_ms`): every step
/// queries the source at least once.
pub(crate) const MIN_POLL_INTERVAL: Duration = Duration::from_millis(200);
/// A stream that keeps finding nothing doubles its sleep from the poll interval up to this
/// (or the poll interval, if larger), with +/-25% jitter; any processed step resets it.
pub(crate) const IDLE_MAX_BACKOFF: Duration = Duration::from_secs(5);
/// Backlog readers wait `50 ms -> 500 ms` (doubling, +/-25% jitter) after a failed split or
/// when the concurrency slots are full.
const SPIN_MIN_BACKOFF: Duration = Duration::from_millis(50);
const SPIN_MAX_BACKOFF: Duration = Duration::from_millis(500);
const NON_OOM_MIN_BACKOFF: Duration = Duration::from_millis(500);
const NON_OOM_MAX_BACKOFF: Duration = Duration::from_secs(30);
const TOO_MANY_VERSIONS_MIN_BACKOFF: Duration = Duration::from_secs(2);
const TOO_MANY_VERSIONS_MAX_BACKOFF: Duration = Duration::from_secs(60);

/// Detect Doris BE `-235` / too-many-tablet-versions errors (including tagged errors from
/// `dse-sink-doris::log_sink::map_load_error`).
pub(crate) fn is_too_many_versions(e: &Error) -> bool {
    let Error::Backend(text) = e else {
        return false;
    };
    let lower = text.to_ascii_lowercase();
    lower.contains("too_many_versions")
        || lower.contains("too many versions")
        || lower.contains("too many tablet versions")
        || lower.contains("errcode = -235")
        || lower.contains("code=-235")
        || lower.contains("[-235]")
        || lower.contains("[e-235]")
        || lower.contains(" -235 ")
        || lower.contains("(-235)")
}

/// Exponential backoff with deterministic per-table +/-25% jitter (`[0.75x, 1.25x]`) and separate
/// floors/caps for general non-OOM errors (`500 ms -> 30 s`) vs Doris `-235` compaction pressure
/// (`2 s -> 60 s`).
pub(crate) struct RetryBackoff {
    table_seed: u64,
    non_oom_base: Duration,
    non_oom_cur: Duration,
    tmv_cur: Duration,
    attempt: u64,
}

/// FNV-1a 64-bit hash of a name so sibling tables (or readers) jitter independently.
fn jitter_seed(name: &str) -> u64 {
    let mut seed: u64 = 0xcbf2_9ce4_8422_2325;
    for b in name.as_bytes() {
        seed ^= u64::from(*b);
        seed = seed.wrapping_mul(0x0100_0000_01b3);
    }
    seed
}

/// `base` scaled by a deterministic factor in `[0.75, 1.25]` from `(seed, attempt)`, capped.
fn jittered(seed: u64, attempt: u64, base: Duration, cap: Duration) -> Duration {
    // SplitMix64 mixing of (seed, attempt) -> permille in [750, 1250].
    let mut z = seed.wrapping_add(attempt.wrapping_mul(0x9e37_79b9_7f4a_7c15));
    z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
    z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
    z ^= z >> 31;
    let permille = 750 + (z % 501); // 0.75x ..= 1.25x
    let ms = base.as_millis() as u64;
    let jittered = ms.saturating_mul(permille) / 1000;
    Duration::from_millis(jittered.max(1)).min(cap)
}

/// Doubling backoff from `min` to `max` with +/-25% jitter (the result never exceeds `max`).
pub(crate) struct DoublingBackoff {
    seed: u64,
    min: Duration,
    max: Duration,
    cur: Duration,
    attempt: u64,
}

impl DoublingBackoff {
    fn with(name: &str, min: Duration, max: Duration) -> Self {
        let max = max.max(min);
        Self {
            seed: jitter_seed(name),
            min,
            max,
            cur: min,
            attempt: 0,
        }
    }

    pub(crate) fn reset(&mut self) {
        self.cur = self.min;
    }

    /// True once the next sleep is the ceiling (before jitter).
    pub(crate) fn at_ceiling(&self) -> bool {
        self.cur >= self.max
    }

    pub(crate) fn next(&mut self) -> Duration {
        let base = self.cur;
        self.cur = (base * 2).min(self.max);
        self.attempt = self.attempt.wrapping_add(1);
        jittered(self.seed, self.attempt, base, self.max)
    }
}

/// Idle backoff of a stream: `poll -> max(poll, IDLE_MAX_BACKOFF)`.
pub(crate) fn idle_backoff(table: &str, poll: Duration, ceiling: Duration) -> DoublingBackoff {
    DoublingBackoff::with(table, poll, ceiling)
}

/// Backlog reader wait: `SPIN_MIN_BACKOFF -> SPIN_MAX_BACKOFF`.
pub(crate) fn spin_backoff(reader: &str) -> DoublingBackoff {
    DoublingBackoff::with(reader, SPIN_MIN_BACKOFF, SPIN_MAX_BACKOFF)
}

impl RetryBackoff {
    pub(crate) fn new(table: &str, poll: Duration) -> Self {
        let seed = jitter_seed(table);
        let non_oom_base = poll.max(NON_OOM_MIN_BACKOFF);
        Self {
            table_seed: seed,
            non_oom_base,
            non_oom_cur: non_oom_base,
            tmv_cur: TOO_MANY_VERSIONS_MIN_BACKOFF,
            attempt: 0,
        }
    }

    pub(crate) fn reset(&mut self) {
        self.non_oom_cur = self.non_oom_base;
        self.tmv_cur = TOO_MANY_VERSIONS_MIN_BACKOFF;
        self.attempt = 0;
    }

    fn jitter(&mut self, base: Duration, cap: Duration) -> Duration {
        self.attempt = self.attempt.saturating_add(1);
        jittered(self.table_seed, self.attempt, base, cap)
    }

    pub(crate) fn next_non_oom(&mut self) -> Duration {
        let base = self.non_oom_cur;
        self.non_oom_cur = (base * 2).min(NON_OOM_MAX_BACKOFF);
        self.jitter(base, NON_OOM_MAX_BACKOFF)
    }

    pub(crate) fn next_too_many_versions(&mut self) -> Duration {
        let base = self.tmv_cur;
        self.tmv_cur = (base * 2).min(TOO_MANY_VERSIONS_MAX_BACKOFF);
        self.jitter(base, TOO_MANY_VERSIONS_MAX_BACKOFF)
    }

    pub(crate) fn next_for(&mut self, e: &Error) -> Duration {
        if is_too_many_versions(e) {
            self.next_too_many_versions()
        } else {
            self.next_non_oom()
        }
    }
}

#[cfg(test)]
mod backoff_tests {
    use super::*;

    #[tokio::test(start_paused = true)]
    async fn too_many_versions_backs_off_with_jitter_and_drops_load_rate() {
        let err =
            Error::Backend("TOO_MANY_VERSIONS: [E-235] too many versions for tablet 42".into());
        assert!(is_too_many_versions(&err));

        let mut b_a = RetryBackoff::new("table_a", Duration::from_millis(200));
        let mut b_b = RetryBackoff::new("table_b", Duration::from_millis(200));
        // Distinct tables receive different jittered delays (no thundering herd).
        let d_a1 = b_a.next_for(&err);
        let d_b1 = b_b.next_for(&err);
        assert!(d_a1 >= Duration::from_millis(1500) && d_a1 <= Duration::from_millis(2500));
        assert!(d_b1 >= Duration::from_millis(1500) && d_b1 <= Duration::from_millis(2500));
        assert_ne!(d_a1, d_b1, "jitter should spread sibling tables");

        // Over 60 virtual seconds of continuous -235 errors, attempts stay <= 6 (vs ~300 at 200 ms).
        let mut b = RetryBackoff::new("lot_hist", Duration::from_millis(200));
        let start = tokio::time::Instant::now();
        let mut attempts = 0usize;
        while start.elapsed() < Duration::from_secs(60) {
            attempts += 1;
            let delay = b.next_for(&err);
            assert!(delay <= TOO_MANY_VERSIONS_MAX_BACKOFF);
            tokio::time::sleep(delay).await;
        }
        assert!(
            attempts <= 6,
            "expected <= 6 attempts in 60 s under -235 backoff, got {attempts}"
        );
        b.reset();
        let after_reset = b.next_for(&err);
        assert!(after_reset <= Duration::from_millis(2500));
    }

    /// A backlog reader facing full concurrency slots (each poll takes and releases limiter
    /// slots in the coordination store) waits 50 ms -> 500 ms with jitter: <= 30 polls in
    /// 10 s instead of 500 at the old fixed 20 ms.
    #[tokio::test(start_paused = true)]
    async fn backlog_reader_waits_back_off_with_jitter() {
        let mut a = spin_backoff("w1-backlog-0");
        let mut b = spin_backoff("w1-backlog-1");
        let (da, db) = (a.next(), b.next());
        assert!(da >= Duration::from_millis(37) && da <= Duration::from_millis(63));
        assert_ne!(da, db, "sibling readers should not wait in lockstep");
        let start = tokio::time::Instant::now();
        let mut polls = 0;
        while start.elapsed() < Duration::from_secs(10) {
            polls += 1;
            let d = a.next();
            assert!(d <= SPIN_MAX_BACKOFF);
            tokio::time::sleep(d).await;
        }
        assert!(polls <= 30, "{polls} saturated polls in 10 s");
        a.reset();
        assert!(a.next() <= Duration::from_millis(63));
    }

    #[test]
    fn idle_backoff_doubles_to_five_seconds_and_resets() {
        let mut b = idle_backoff("t", Duration::from_millis(500), IDLE_MAX_BACKOFF);
        let delays: Vec<Duration> = (0..8).map(|_| b.next()).collect();
        assert!(delays[0] <= Duration::from_millis(625));
        assert!(delays.iter().all(|d| *d <= IDLE_MAX_BACKOFF));
        assert!(delays[7] >= Duration::from_millis(3750));
        b.reset();
        assert!(b.next() <= Duration::from_millis(625));
        // A poll interval above the cap is kept as is.
        let mut slow = idle_backoff("t", Duration::from_secs(8), IDLE_MAX_BACKOFF);
        assert!(slow.next() >= Duration::from_secs(6));
    }

    #[tokio::test(start_paused = true)]
    async fn non_oom_doris_outage_backs_off_bounded_over_60s() {
        let err = Error::Backend("FE unavailable: connection refused".into());
        assert!(!is_too_many_versions(&err));

        let mut b = RetryBackoff::new("mfg__lot_hist", Duration::from_millis(100));
        let start = tokio::time::Instant::now();
        let mut attempts = 0usize;
        let mut max_delay = Duration::ZERO;
        while start.elapsed() < Duration::from_secs(60) {
            attempts += 1;
            let delay = b.next_for(&err);
            assert!(delay <= NON_OOM_MAX_BACKOFF);
            max_delay = max_delay.max(delay);
            tokio::time::sleep(delay).await;
        }
        // 500ms -> 1s -> 2s -> 4s -> 8s -> 16s -> 30s -> ~7-9 attempts over 60 s (vs 600 at 100ms).
        assert!(
            attempts <= 9,
            "expected <= 9 attempts in 60 s FE outage, got {attempts}"
        );
        assert!(
            max_delay >= Duration::from_secs(12),
            "backoff should escalate toward 30 s cap, max seen {max_delay:?}"
        );
    }
}

#[cfg(test)]
mod step_alert_tests {
    use super::*;

    /// Review rv-alerts 6: a `-235` (DSE-005) must not hide a later different error (DSE-012)
    /// in the same failure streak, and the reverse; each is raised once per streak.
    #[test]
    fn each_step_error_kind_alerts_once_per_streak() {
        let mut a = StepAlerts::default();
        let (k235, s235) = step_error_alert("t", true);
        let (kerr, serr) = step_error_alert("t", false);
        assert_eq!(
            (k235, kerr),
            (EngineAlert::DorisOverload, EngineAlert::StepFailed)
        );
        assert!(s235.contains("-235") && serr == "CDC error: t");
        assert!(a.first(k235));
        assert!(a.first(kerr), "DSE-012 after DSE-005 in one streak");
        assert!(!a.first(k235));
        assert!(!a.first(kerr));
        a.reset();
        assert!(a.first(kerr));
    }
}
