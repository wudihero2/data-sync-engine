//! The CDC stream of one table, run by the worker holding the table's enumerator lease.
//!
//! A [`CdcHandle`] is the **stream owner**: between two CDC steps it reads the table's control
//! record ([`crate::control`]) and
//!
//! - mirrors the configured pause flag and the DataInit dual-apply directive into the job,
//! - runs queued operations (SwitchSource, rewind, re-read serials, rename) that need the
//!   stream stopped or restarted ([`crate::ops`]),
//!
//! so runners in other processes never touch its memory. It also persists the job's
//! **coverage point** ([`CdcStreamJob::saved_coverage_ms`]) in each checkpoint, which SwitchSource anchors its rewind on from any process.
//!
//! When the backlog is large the job splits it into serial ranges; they go to a queue private
//! to this stream (no other job kind can lease them) and `backlog_readers` readers read them in
//! parallel, then hand them to the job to log one at a time.

use crate::context::{PipelineContext, TableEntry};
use crate::control::{OpState, PendingOomPause, TableControl};
use dse_coord_local::Local;
use dse_core::traits::{Checkpoint, WorkQueue};
use dse_core::{Error, RecordBatch, Result, Split};
use dse_engine::{
    CdcStepOutcome, CdcStreamConfig, CdcStreamJob, DualApplyState, EngineSource, EnumeratorLease,
    ReaderConcurrency, ReaderRuntime, ReaderStepOutcome, TableCheckpointState, TableSchema,
    worker_no,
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
    let s = &ctx.settings;
    let rows = params.batch_size.unwrap_or(s.batch_rows).max(1);
    let mut cfg = CdcStreamConfig::default_for(schema, ctx.worker_id.clone());
    cfg.worker_no = worker_no(&ctx.worker_id);
    cfg.job_id = job_id;
    cfg.lease_ttl = s.lease_ttl;
    cfg.checkpoint_interval = s.checkpoint_interval;
    cfg.hole_suspect_after = s.hole_suspect_after;
    cfg.parallel_split_threshold = s.parallel_split_threshold;
    cfg.parallel_split_size = s.parallel_split_size.max(1);
    cfg.max_poll_serials = s.max_poll_serials;
    cfg.trigger.max_rows = rows;
    cfg.trigger.max_wait = s.max_wait;
    cfg.aimd_initial = rows;
    cfg.aimd_ceiling = rows.saturating_mul(5).max(rows);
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
    async fn reconcile_cdc_distinct_count(&self, table: &str, a: u64, b: u64) -> Result<u64> {
        self.inner.reconcile_cdc_distinct_count(table, a, b).await
    }
    fn current_time_ms(&self) -> i64 {
        self.inner.current_time_ms()
    }
}

/// The running job and what belongs to it.
struct Running {
    job: CdcStreamJob,
    source: Arc<dyn EngineSource>,
    queue: Arc<Local>,
    cache: Prefetched,
    oom_pause_pending: Option<PendingOomPause>,
}

/// One table's CDC stream (see the module docs).
pub struct CdcHandle {
    ctx: PipelineContext,
    table: String,
    job_id: u64,
    params: CdcStreamParams,
    job: Arc<AsyncMutex<Option<Running>>>,
    dual_apply: Arc<Mutex<DualApplyState>>,
    epoch: Mutex<u32>,
    stopped: AtomicBool,
    steps: AtomicU64,
    rows: AtomicU64,
    batches: AtomicU64,
    errors: AtomicU64,
    ops_run: AtomicU64,
    backlog: Arc<Mutex<BTreeMap<String, u64>>>,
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
        let handle = Arc::new(Self {
            ctx: ctx.clone(),
            table: table.to_string(),
            job_id,
            params,
            job: Arc::new(AsyncMutex::new(None)),
            dual_apply: Arc::new(Mutex::new(DualApplyState::default())),
            epoch: Mutex::new(0),
            stopped: AtomicBool::new(false),
            steps: AtomicU64::new(0),
            rows: AtomicU64::new(0),
            batches: AtomicU64::new(0),
            errors: AtomicU64::new(0),
            ops_run: AtomicU64::new(0),
            backlog: Arc::default(),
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

    pub(crate) fn poll_interval(&self) -> Duration {
        self.params
            .poll_interval_ms
            .map_or(self.ctx.settings.poll_interval, Duration::from_millis)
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
        let mut job = CdcStreamJob::start(
            cdc_config(ctx, entry.schema(), &self.params, self.job_id),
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
            Arc::clone(&self.dual_apply),
        )
        .await?
        .ok_or(Error::Busy)?;
        job.start_background_renewal();
        // The first step on a newly acquired lease must see the persisted pause even if
        // this context cached a poll before taking ownership.
        ctx.control.invalidate_poll(&self.table).await;
        if let Ok(mut d) = self.dual_apply.lock() {
            *d = DualApplyState::default();
        }
        *self.epoch.lock().map_err(|_| poisoned())? = job.epoch();
        Ok(Running {
            job,
            source: inner,
            queue,
            cache,
            oom_pause_pending: None,
        })
    }

    /// The job, for inspection between steps (`None` while it is restarting or owned
    /// elsewhere). Do not hold the guard across other runners' work.
    pub async fn lock(&self) -> JobGuard<'_> {
        JobGuard(self.job.lock().await)
    }

    /// Serve the control record (throttled), then run one CDC step and keep the coverage
    /// point. Returns `Idle` while the job is down (another worker owns the lease).
    pub async fn step(&self) -> Result<CdcStepOutcome> {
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
        if let Some(paused) = snapshot.paused
            && paused != self.ctx.pause.is_paused(&self.table)
        {
            if paused {
                self.ctx.pause.pause(&self.table);
            } else {
                self.ctx.pause.resume(&self.table);
            }
        }
        let out = r.job.step_once(false).await;
        self.steps.fetch_add(1, Ordering::Relaxed);
        match &out {
            Ok(CdcStepOutcome::PausedOnOom) => {
                r.oom_pause_pending = Some(PendingOomPause::default());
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
                let interval = ms(self.ctx.settings.checkpoint_interval);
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
                self.drain_backlog(n).await?;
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
            self.ctx
                .control
                .pause_after_oom(&self.table, pending)
                .await?;
            running.oom_pause_pending = None;
        }
        Ok(())
    }

    /// Stop the job, saving coverage atomically with its checkpoint.
    async fn stop_job(&self, r: Running) -> Result<()> {
        let mut job = r.job;
        let _ = job.save_checkpoint_now().await;
        job.graceful_shutdown().await
    }

    /// Mirror the dual-apply directive and run the next queued operation.
    async fn serve_control(&self, ctl: &TableControl) -> Result<()> {
        let epoch = *self.epoch.lock().map_err(|_| poisoned())?;
        if let Ok(mut d) = self.dual_apply.lock() {
            *d = match ctl.dual_apply {
                Some(x) if x.epoch == epoch => DualApplyState {
                    active: true,
                    epoch: x.epoch,
                    min_serial_exclusive: x.min_serial_exclusive,
                },
                _ => DualApplyState::default(),
            };
        }
        let stale_before = ms(self.ctx.clock.now()) - ms(self.ctx.settings.lease_ttl * 2);
        let Some(op) = ctl.next_runnable(stale_before).cloned() else {
            return Ok(());
        };
        if !crate::ops::claim(&self.ctx, &self.table, &op.id, stale_before).await? {
            return Ok(());
        }
        self.ops_run.fetch_add(1, Ordering::Relaxed);
        let res = self.run_op_as_owner(&op.id, &op.request).await;
        crate::ops::finish(&self.ctx, &self.table, &op.id, res).await
    }

    /// Stop the job (checkpoint and coverage saved), run `req` under the enumerator lease and
    /// start the job again from the result.
    async fn run_op_as_owner(
        &self,
        id: &str,
        req: &crate::control::OpRequest,
    ) -> Result<serde_json::Value> {
        let mut g = self.job.lock().await;
        if let Some(r) = g.take() {
            self.stop_job(r).await?;
        }
        let lease = acquire_lease(&self.ctx, &self.table).await?;
        let res = crate::ops::execute(&self.ctx, &self.table, id, req, &lease).await;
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
        res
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
            set.spawn(async move {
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
                        }
                        ReaderStepOutcome::ConcurrencySaturated => {
                            tokio::time::sleep(Duration::from_millis(20)).await;
                        }
                        ReaderStepOutcome::Idle => {
                            // Splits leased by the other readers may still come back on failure.
                            idle += 1;
                            if idle > 2 {
                                return Ok(rows_out.load(Ordering::Relaxed));
                            }
                            tokio::time::sleep(Duration::from_millis(10)).await;
                        }
                        ReaderStepOutcome::Shutdown => return Ok(0),
                    }
                }
            });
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
    /// through the notifier and retried with backoff (polled rows are kept by the job).
    pub async fn run(&self, ctx: &PipelineContext) -> Result<StreamStats> {
        let poll = self.poll_interval();
        let mut backoff = poll;
        let mut alerted = false;
        while !self.is_stopped() && !ctx.shutdown.is_shutdown() {
            match self.step().await {
                Ok(CdcStepOutcome::Processed { .. } | CdcStepOutcome::EnqueuedBacklogSplits(_)) => {
                    backoff = poll;
                    alerted = false;
                }
                Ok(CdcStepOutcome::Shutdown) => break,
                Ok(outcome) => {
                    backoff = poll;
                    alerted = false;
                    let delay = if matches!(outcome, CdcStepOutcome::Idle) {
                        self.job
                            .lock()
                            .await
                            .as_ref()
                            .and_then(|r| r.job.pending_flush_delay())
                            .map_or(poll, |remaining| poll.min(remaining))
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
                    }
                    tokio::time::sleep(backoff.max(ctx.settings.lease_ttl / 10)).await;
                    backoff = (backoff * 2).min(Duration::from_secs(30));
                }
                Err(e) => {
                    tracing::warn!(table = %self.table, error = %e, "CDC step failed");
                    if !alerted {
                        alerted = true;
                        let _ = ctx
                            .notifier
                            .notify(&format!("CDC error: {}", self.table), &e.to_string())
                            .await;
                    }
                    tokio::time::sleep(backoff).await;
                    backoff = (backoff * 2).min(Duration::from_secs(30));
                }
            }
        }
        Ok(self.stats())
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
