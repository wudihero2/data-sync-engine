//! A running CDC stream for one table.
//!
//! The [`CdcHandle`] owns the table's `CdcStreamJob` behind an async mutex so the other runners
//! working on a streaming table (DataInit, SwitchSource, Replay, Reconcile, RenameMetaColumns)
//! can interleave with it in the same process: they lock the job between two CDC steps.
//! Holding the lock also means no CDC log load is in flight (log loads do not take the write
//! gate).

use crate::context::{PipelineContext, TableEntry};
use dse_core::traits::Checkpoint;
use dse_core::{Error, Result};
use dse_engine::{
    CdcStepOutcome, CdcStreamConfig, CdcStreamJob, DualApplyState, EnumeratorLease,
    TableCheckpointState, TableSchema, worker_no,
};
use dse_jobs::CdcStreamParams;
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
}

/// One table's CDC stream (see the module docs).
pub struct CdcHandle {
    table: String,
    job_id: u64,
    params: CdcStreamParams,
    job: AsyncMutex<Option<CdcStreamJob>>,
    dual_apply: Arc<Mutex<DualApplyState>>,
    stopped: AtomicBool,
    steps: AtomicU64,
    rows: AtomicU64,
    batches: AtomicU64,
    errors: AtomicU64,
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
    // Backlog splits would go to the shared WorkQueue where other job kinds lease them; the
    // stream reads its backlog itself, `max_poll_serials` serials per poll.
    cfg.parallel_split_threshold = u64::MAX;
    cfg.max_poll_serials = s.max_poll_serials;
    cfg.trigger.max_rows = rows;
    cfg.trigger.max_wait = s.max_wait;
    cfg.aimd_initial = rows;
    cfg.aimd_ceiling = rows.saturating_mul(5).max(rows);
    cfg
}

impl CdcHandle {
    /// Start the stream of `table` and register it in `ctx`.
    pub async fn start(
        ctx: &PipelineContext,
        table: &str,
        params: CdcStreamParams,
        job_id: u64,
    ) -> Result<Arc<Self>> {
        let entry = ctx.table(table)?;
        if let Some(src) = &params.source
            && src != &entry.source
        {
            return Err(Error::InvalidInput(format!(
                "{table} is fed by {}, not {src}; use SwitchSource",
                entry.source
            )));
        }
        let dual_apply = Arc::new(Mutex::new(DualApplyState::default()));
        let handle = Arc::new(Self {
            table: table.to_string(),
            job_id,
            params,
            job: AsyncMutex::new(None),
            dual_apply,
            stopped: AtomicBool::new(false),
            steps: AtomicU64::new(0),
            rows: AtomicU64::new(0),
            batches: AtomicU64::new(0),
            errors: AtomicU64::new(0),
        });
        let job = handle.start_job(ctx, &entry).await?;
        *handle.job.lock().await = Some(job);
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
        }
    }

    pub(crate) fn poll_interval(&self, ctx: &PipelineContext) -> Duration {
        self.params
            .poll_interval_ms
            .map_or(ctx.settings.poll_interval, Duration::from_millis)
    }

    pub(crate) fn config(
        &self,
        ctx: &PipelineContext,
        schema: Arc<TableSchema>,
    ) -> CdcStreamConfig {
        cdc_config(ctx, schema, &self.params, self.job_id)
    }

    pub(crate) fn dual_apply(&self) -> Arc<Mutex<DualApplyState>> {
        Arc::clone(&self.dual_apply)
    }

    pub(crate) async fn start_job(
        &self,
        ctx: &PipelineContext,
        entry: &TableEntry,
    ) -> Result<CdcStreamJob> {
        let source = ctx.source(&entry.source)?;
        CdcStreamJob::start(
            cdc_config(ctx, entry.schema(), &self.params, self.job_id),
            Arc::clone(&ctx.leases),
            source,
            Arc::clone(&ctx.sinks.log),
            Arc::clone(&ctx.sinks.applier),
            Arc::clone(&ctx.state),
            // Never used: backlog splitting is disabled (see `cdc_config`).
            Arc::new(dse_coord_local::Local::new(Arc::clone(&ctx.clock))),
            ctx.write_gate.clone(),
            Arc::clone(&ctx.notifier),
            ctx.pause.clone(),
            ctx.shutdown.clone(),
            Arc::clone(&ctx.clock),
            Arc::clone(&self.dual_apply),
        )
        .await?
        .ok_or(Error::Busy)
    }

    /// Lock the job (between two steps). `None` while a runner has taken it out.
    pub async fn lock(&self) -> MutexGuard<'_, Option<CdcStreamJob>> {
        self.job.lock().await
    }

    /// One CDC step.
    pub async fn step(&self) -> Result<CdcStepOutcome> {
        let mut g = self.job.lock().await;
        let Some(job) = g.as_mut() else {
            return Ok(CdcStepOutcome::Idle);
        };
        let out = job.step_once(false).await;
        self.steps.fetch_add(1, Ordering::Relaxed);
        match &out {
            Ok(CdcStepOutcome::Processed {
                rows_logged,
                batches_written,
                ..
            }) => {
                self.rows.fetch_add(*rows_logged, Ordering::Relaxed);
                self.batches.fetch_add(*batches_written, Ordering::Relaxed);
            }
            Err(_) => {
                self.errors.fetch_add(1, Ordering::Relaxed);
            }
            _ => {}
        }
        out
    }

    /// Step until [`Self::stop`], context shutdown or lease loss. Transient errors are reported
    /// through the notifier and retried with backoff (polled rows are kept by the job).
    pub async fn run(&self, ctx: &PipelineContext) -> Result<StreamStats> {
        let poll = self.poll_interval(ctx);
        let mut backoff = poll;
        let mut alerted = false;
        while !self.is_stopped() && !ctx.shutdown.is_shutdown() {
            match self.step().await {
                Ok(CdcStepOutcome::Processed { .. }) => {
                    backoff = poll;
                    alerted = false;
                }
                Ok(CdcStepOutcome::Shutdown) => break,
                Ok(_) => {
                    backoff = poll;
                    alerted = false;
                    tokio::time::sleep(poll).await;
                }
                Err(Error::StaleToken) => {
                    self.stop();
                    ctx.remove_stream(&self.table);
                    return Err(Error::StaleToken);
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

    /// Stop, save the checkpoint, release the lease and unregister.
    pub async fn shutdown(&self, ctx: &PipelineContext) -> Result<()> {
        self.stop();
        let job = self.job.lock().await.take();
        ctx.remove_stream(&self.table);
        match job {
            Some(j) => j.graceful_shutdown().await,
            None => Ok(()),
        }
    }

    /// Shut the job in `guard` down (checkpoint saved), apply `edit` to the saved checkpoint,
    /// and start a fresh job from it with the table's current registry entry.
    pub(crate) async fn restart(
        &self,
        ctx: &PipelineContext,
        guard: &mut Option<CdcStreamJob>,
        edit: impl FnOnce(&mut TableCheckpointState) -> Result<()>,
    ) -> Result<()> {
        let source = ctx.table(&self.table)?.source;
        if let Some(job) = guard.take() {
            job.graceful_shutdown().await?;
        }
        edit_checkpoint(ctx, &self.table, &source, edit).await?;
        let entry = ctx.table(&self.table)?;
        *guard = Some(self.start_job(ctx, &entry).await?);
        Ok(())
    }
}

/// Load, edit and save a table's checkpoint under its enumerator lease (no stream may hold
/// the lease: shut it down first).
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
    let res = async {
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
    .await;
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
