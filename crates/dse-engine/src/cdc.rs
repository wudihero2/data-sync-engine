//! `CdcStream` job runtime (`docs/design.md` sections 2, 4, 5 & `docs/architecture.md` section 3).
//!
//! Loop:
//! 1. Verify / renew sticky Enumerator lease (stop immediately on `Error::StaleToken`).
//! 2. Respect per-table pause (keep lease, freeze checkpoint).
//! 3. Poll source with `hw` + holes via `dse_core::cdc_holes::Tracker` and `EngineSource`
//!    (emitting `SplitPayload::Serial` splits to `WorkQueue` for parallel readers when backlog is large).
//! 4. Batch with `dse_core::cdc_holes::batch_ends` (never splitting one `SERIAL_ID`) and
//!    `dse_core::batching::{TriggerPolicy, Aimd}` (AIMD halving on `MEM_LIMIT_EXCEEDED`, recovery on success).
//! 5. Compute `__seq` via `dse_core::seq::encode(epoch, serial_id, op.seq_sub_order())`.
//! 6. Write to `LogSink` -> apply `log -> raw` via `RawApplier` under shared `WriteGate`
//!    (plus dual-apply to `Shadow` during DataInit) -> update in-memory checkpoint -> periodic `StateStore` snapshot.

use crate::checkpoint::{
    SWITCH_HOLE_AUDIT_KEEP, SwitchHoleAudit, SwitchHoleRange, TableCheckpointState,
};
use crate::ops_metrics::{self, StaleTokenSite, TableMetricsScope};
use crate::payload::{CdcColumnsView, LogMeta, TableSchema, gather};
use crate::runtime::{EnumeratorLease, PauseController, ShutdownSignal};
use crate::traits::{
    ApplyRequest, CdcOp, EngineSource, LogBatch, LogSink, RawApplier, RawTarget, is_oom_error,
};
use crate::write_gate::{WriteGate, WriteGuard};
use arrow::array::ArrayRef;
use dse_coord_local::Clock;
use dse_core::batching::{
    Aimd, DEFAULT_OOM_FLOOR_BACKOFF, DEFAULT_OOM_FLOOR_RETRIES, OomAction, OomPauseState,
    TriggerPolicy,
};
use dse_core::cdc_holes::{Hole, QueryPlan, Tracker, batch_ends, plan_spans};
use dse_core::seq;
use dse_core::snowflake::SharedSnowflake;
use dse_core::time_capture::{TimeCaptureConfig, TimeCaptureState};
use dse_core::traits::{Checkpoint, LeaseStore, Notifier, StateStore, WorkQueue};
use dse_core::{Error, RecordBatch, Result, Split, SplitPayload};
use std::collections::{BTreeMap, BTreeSet};
use std::sync::{Arc, Mutex};
use std::time::Duration;

mod apply_cap;
mod idle_wake;
pub use apply_cap::{
    APPLY_CAP_GROW_AFTER, DEFAULT_APPLY_MAX_BATCHES, DEFAULT_APPLY_MAX_ROWS,
    MAX_APPLY_CHUNKS_PER_STEP, MAX_APPLY_KEY_BUCKETS, MAX_PERSISTED_APPLY_ENTRIES,
    apply_range_capped, buckets_for,
};
pub mod time_mode;

/// Shared dual-apply directive toggled by [`crate::jobs::DataInitCdcSession`] during DataInit (design 8.1).
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct DualApplyState {
    pub active: bool,
    pub epoch: u32,
    pub min_serial_exclusive: u64,
}

/// Configuration for a single table's `CdcStream` job.
#[derive(Debug, Clone)]
pub struct CdcStreamConfig {
    pub table: String,
    /// Source columns, unique key, CDC column names and metadata column names of `table`.
    pub schema: Arc<TableSchema>,
    pub worker_id: String,
    pub worker_no: u16,
    pub job_id: u64,
    pub lease_ttl: Duration,
    pub checkpoint_interval: Duration,
    pub hole_suspect_after: Duration,
    pub hole_in_limit: usize,
    pub hole_range_limit: usize,
    /// When `max_serial - hw > parallel_split_threshold`, emit serial-range splits to `WorkQueue`.
    pub parallel_split_threshold: u64,
    pub parallel_split_size: u64,
    /// Optional per-poll cap on serial IDs read from the tail (mirrors Oracle `FETCH FIRST N ROWS`).
    pub max_poll_serials: Option<u64>,
    pub trigger: TriggerPolicy,
    pub aimd_initial: u64,
    pub aimd_floor: u64,
    pub aimd_ceiling: u64,
    pub aimd_successes_to_grow: u64,
    pub aimd_floor_retries: u64,
    pub aimd_floor_backoff: Duration,
    /// The distributed stream emits the alert after saving the pause and its recovery state.
    pub notify_oom_pause: bool,
    /// Raise DSE-003 once when the stream falls this far behind (serial: clock minus the
    /// coverage point; time capture: `dse_cdc_time_lag_seconds`). It re-arms after the lag
    /// drops below half of it. `None` disables the alert.
    pub lag_alert_after: Option<Duration>,
    /// Time-capture knobs, used when `schema.capture_mode` is `Time` (the schema decides the
    /// mode; serial tables ignore this).
    pub time_capture: TimeCaptureConfig,
    /// Most log batches one `log -> raw` apply covers (halved on `MEM_LIMIT_EXCEEDED`).
    pub apply_max_batches: u64,
    /// Most logged rows one `log -> raw` apply covers (halved on `MEM_LIMIT_EXCEEDED`).
    pub apply_max_rows: u64,
    /// Engine memory reading; above the high-water mark the AIMD batch size halves before the
    /// next log write (`None`: no limit known, nothing happens).
    pub memory_probe: Option<Arc<dyn crate::memory::MemoryProbe>>,
}

impl CdcStreamConfig {
    pub fn default_for(schema: Arc<TableSchema>, worker_id: impl Into<String>) -> Self {
        Self {
            table: schema.table.clone(),
            schema,
            worker_id: worker_id.into(),
            worker_no: 1,
            job_id: 1,
            lease_ttl: Duration::from_secs(15),
            checkpoint_interval: Duration::from_secs(5),
            hole_suspect_after: Duration::from_secs(3600),
            hole_in_limit: 500,
            hole_range_limit: 8,
            parallel_split_threshold: 50_000,
            parallel_split_size: 10_000,
            max_poll_serials: None,
            trigger: TriggerPolicy {
                max_rows: 10_000,
                max_bytes: 64 * 1024 * 1024,
                max_wait: dse_core::batching::DEFAULT_CDC_MAX_WAIT,
            },
            aimd_initial: 10_000,
            aimd_floor: 1,
            aimd_ceiling: 50_000,
            aimd_successes_to_grow: 3,
            aimd_floor_retries: DEFAULT_OOM_FLOOR_RETRIES,
            aimd_floor_backoff: DEFAULT_OOM_FLOOR_BACKOFF,
            notify_oom_pause: true,
            lag_alert_after: Some(DEFAULT_LAG_ALERT_AFTER),
            time_capture: TimeCaptureConfig::default(),
            apply_max_batches: DEFAULT_APPLY_MAX_BATCHES,
            apply_max_rows: DEFAULT_APPLY_MAX_ROWS,
            memory_probe: crate::memory::system_memory_probe(),
        }
    }
}

/// Default DSE-003 threshold (matches the Prometheus rule `DseTableLagHigh`).
pub const DEFAULT_LAG_ALERT_AFTER: Duration = Duration::from_secs(600);
/// Suspect-hole and lag alerts are evaluated at most this often (engine clock).
const STREAM_ALERT_CHECK_INTERVAL: Duration = Duration::from_secs(30);
/// Hole spans already alerted (DSE-002) that are remembered; older ones are forgotten first.
const MAX_ALERTED_HOLES: usize = 1024;
/// Hole spans listed in one DSE-002 message.
const ALERT_HOLES_LISTED: usize = 5;

/// One polled CDC row: its CDC columns plus where its source columns live.
#[derive(Debug, Clone, Copy)]
struct PendingRow {
    serial: u64,
    op: CdcOp,
    created_us: i64,
    batch: usize,
    row: usize,
}

/// Polled CDC rows not yet written to `log`, with the source columns of the batches they
/// came from (kept as Arrow columns; rows are gathered with `interleave` when flushed).
#[derive(Debug, Clone, Default)]
struct PendingRows {
    batches: Vec<Vec<ArrayRef>>,
    rows: Vec<PendingRow>,
    /// Arrow memory held by `batches` (`get_array_memory_size`), the real buffer size the
    /// byte trigger compares against `TriggerPolicy::max_bytes`.
    bytes: u64,
}

impl PendingRows {
    fn is_empty(&self) -> bool {
        self.rows.is_empty()
    }

    fn len(&self) -> usize {
        self.rows.len()
    }

    /// Add the rows of `batch` that `keep(serial, op)` accepts.
    fn absorb(
        &mut self,
        schema: &TableSchema,
        batch: &RecordBatch,
        mut keep: impl FnMut(u64, CdcOp) -> bool,
    ) -> Result<()> {
        let view = CdcColumnsView::new(schema, batch)?;
        let b = self.batches.len();
        let mut any = false;
        for i in 0..batch.num_rows() {
            let (serial, op) = (view.serial(i)?, view.op(i)?);
            if keep(serial, op) {
                any = true;
                self.rows.push(PendingRow {
                    serial,
                    op,
                    created_us: view.created_us(i),
                    batch: b,
                    row: i,
                });
            }
        }
        if any {
            let cols = schema.source_columns(batch)?;
            self.bytes = self.bytes.saturating_add(
                cols.iter()
                    .map(|c| c.get_array_memory_size() as u64)
                    .sum::<u64>(),
            );
            self.batches.push(cols);
        }
        Ok(())
    }

    fn append(&mut self, other: PendingRows) {
        let off = self.batches.len();
        self.bytes = self.bytes.saturating_add(other.bytes);
        self.batches.extend(other.batches);
        self.rows.extend(other.rows.into_iter().map(|mut r| {
            r.batch += off;
            r
        }));
    }

    fn sort(&mut self) {
        self.rows.sort_by_key(|r| (r.serial, r.op.seq_sub_order()));
    }

    /// Arrow memory held for the buffered rows.
    fn bytes(&self) -> u64 {
        self.bytes
    }
}

/// Outcome of one `CdcStreamJob::step_once` tick.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CdcStepOutcome {
    Shutdown,
    Paused,
    PausedOnOom,
    RetryingOnOom,
    Idle,
    /// Emitted parallel serial-range splits into `WorkQueue` for readers.
    EnqueuedBacklogSplits(usize),
    /// Processed rows through log -> raw (and optional shadow dual-apply).
    Processed {
        rows_logged: u64,
        batches_written: u64,
        applied_to_raw: bool,
        checkpoint_saved: bool,
    },
}

/// Sticky `CdcStream` enumerator owning one table's lease, hole tracker, AIMD, and checkpoint.
pub struct CdcStreamJob {
    cfg: CdcStreamConfig,
    lease: EnumeratorLease,
    source: Arc<dyn EngineSource>,
    log_sink: Arc<dyn LogSink>,
    raw_applier: Arc<dyn RawApplier>,
    state_store: Arc<dyn StateStore>,
    work_queue: Arc<dyn WorkQueue>,
    write_gate: WriteGate,
    notifier: Arc<dyn Notifier>,
    pause: PauseController,
    shutdown: ShutdownSignal,
    clock: Arc<dyn Clock>,
    dual_apply: Arc<Mutex<DualApplyState>>,

    tracker: Tracker,
    aimd: Aimd,
    aimd_retry_at: Option<Duration>,
    log_write_succeeded: bool,
    snowflake: SharedSnowflake,
    epoch: u32,
    last_batch_id: u64,
    applied_batch_id: u64,
    /// Logged-but-unapplied batches and the apply cap.
    apply_backlog: apply_cap::ApplyBacklog,
    time_log_journal: crate::checkpoint::TimeLogJournal,
    last_checkpoint_at: Duration,
    last_flush_at: Duration,
    checkpoint_dirty: bool,
    next_split_id: u64,
    attempt_counter: u64,
    pending_buffer: PendingRows,
    /// Start of the last step that polled the tail; every serial from `hw + 1` up to the
    /// rows buffered since was read at or after it (holes the flush creates count as read).
    last_poll_at: Option<Duration>,
    rewind_apply_barrier: Option<u64>,
    /// The high watermark has reached `rewind_apply_barrier`; the barrier stays set until the
    /// one uncapped apply of the rewind window has committed.
    rewind_barrier_reached: bool,
    /// Start (clock ms) of the last step after which every change committed before it on the
    /// source was in `log` (see [`Self::coverage_ms`]).
    coverage_ms: Option<i64>,
    /// `coverage_ms` as of the last checkpoint save.
    saved_coverage_ms: Option<i64>,
    /// Range a SwitchSource left open below the new source's start serial (Q56).
    switch_hole: Option<SwitchHoleRange>,
    switch_hole_audit: Vec<SwitchHoleAudit>,
    /// Why the last final read of the switch hole failed (cleared when it succeeds).
    switch_hole_error: Option<String>,
    /// Time-capture runtime; `Some` exactly when the table is in time mode.
    time: Option<Box<time_mode::TimeRun>>,
    /// Engine clock of the last DSE-015 (`__seq` tie) alert; at most one per hour.
    time_tie_alerted_at: Option<Duration>,
    /// Engine clock when this job started (lag base before the first coverage point).
    started_at: Duration,
    /// Engine clock of the last suspect-hole / lag evaluation.
    alerts_checked_at: Option<Duration>,
    /// Hole spans already reported as suspect (DSE-002), oldest first.
    alerted_holes: Vec<(u64, u64)>,
    /// DSE-003 was raised and the lag has not dropped below half the threshold since.
    lag_alerted: bool,
    /// Like `coverage_ms`, but ignoring suspect holes (re-read only every 15 minutes): the
    /// DSE-003 lag base. In memory only.
    tail_coverage_ms: Option<i64>,
    /// Drops this table's switch-hole metrics when the stream is dropped.
    _metrics_scope: TableMetricsScope,
}

impl CdcStreamJob {
    #[allow(clippy::too_many_arguments)]
    pub async fn start(
        cfg: CdcStreamConfig,
        leases: Arc<dyn LeaseStore>,
        source: Arc<dyn EngineSource>,
        log_sink: Arc<dyn LogSink>,
        raw_applier: Arc<dyn RawApplier>,
        state_store: Arc<dyn StateStore>,
        work_queue: Arc<dyn WorkQueue>,
        write_gate: WriteGate,
        notifier: Arc<dyn Notifier>,
        pause: PauseController,
        shutdown: ShutdownSignal,
        clock: Arc<dyn Clock>,
        dual_apply: Arc<Mutex<DualApplyState>>,
    ) -> Result<Option<Self>> {
        let Some(lease) =
            EnumeratorLease::acquire(leases, &cfg.table, &cfg.worker_id, cfg.lease_ttl).await?
        else {
            return Ok(None);
        };

        let saved = match state_store.load(&cfg.table).await? {
            Some(cp) => TableCheckpointState::from_json(&cp.state)?,
            None => TableCheckpointState {
                source_name: source.source_name().to_string(),
                ..TableCheckpointState::default()
            },
        };

        let tracker = saved.restore_tracker()?;
        let (time, epoch, time_dirty) = time_mode::TimeRun::restore(&cfg, &saved)?;
        let aimd = Aimd::new(
            cfg.aimd_initial,
            cfg.aimd_floor,
            cfg.aimd_ceiling,
            cfg.aimd_successes_to_grow,
        )?
        .with_floor_retry_policy(cfg.aimd_floor_retries, cfg.aimd_floor_backoff);
        let snowflake = dse_core::snowflake::shared(cfg.worker_no)?;
        let now = clock.now();
        let scope = TableMetricsScope(cfg.table.clone());
        if let Some(range) = saved.switch_hole {
            let now_ms = i64::try_from(now.as_millis()).unwrap_or(i64::MAX);
            report_switch_hole_age(&cfg.table, range, now_ms);
        }

        Ok(Some(Self {
            cfg,
            lease,
            source,
            log_sink,
            raw_applier,
            state_store,
            work_queue,
            write_gate,
            notifier,
            pause,
            shutdown,
            clock,
            dual_apply,
            tracker,
            aimd,
            aimd_retry_at: None,
            log_write_succeeded: false,
            snowflake,
            epoch,
            last_batch_id: saved.last_batch_id,
            applied_batch_id: saved.applied_batch_id,
            apply_backlog: apply_cap::ApplyBacklog::restored(
                saved.applied_batch_id,
                saved.last_batch_id,
                &saved.apply_backlog,
            ),
            time_log_journal: if time.is_some() && epoch == saved.epoch {
                saved.time_log_journal
            } else {
                Default::default()
            },
            last_checkpoint_at: now,
            last_flush_at: now,
            checkpoint_dirty: time_dirty,
            next_split_id: 1,
            attempt_counter: 0,
            pending_buffer: PendingRows::default(),
            last_poll_at: None,
            rewind_apply_barrier: saved.rewind_apply_barrier,
            rewind_barrier_reached: false,
            coverage_ms: saved.coverage_ms,
            saved_coverage_ms: saved.coverage_ms,
            switch_hole: saved.switch_hole,
            switch_hole_audit: saved.switch_hole_audit,
            switch_hole_error: None,
            time,
            time_tie_alerted_at: None,
            started_at: now,
            alerts_checked_at: None,
            alerted_holes: Vec::new(),
            lag_alerted: false,
            tail_coverage_ms: None,
            _metrics_scope: scope,
        }))
    }

    /// Defer `apply_log_to_raw` until `hw >= target_serial` (used by `SwitchSource` light
    /// so the 30-minute rewind is applied in one deduplicated pass without transient regression).
    pub fn set_rewind_apply_barrier(&mut self, target_serial: u64) {
        self.rewind_apply_barrier = Some(target_serial);
        self.rewind_barrier_reached = false;
        self.checkpoint_dirty = true;
    }

    /// Return the currently active `SwitchSource` rewind apply barrier, if any.
    pub fn rewind_apply_barrier(&self) -> Option<u64> {
        self.rewind_apply_barrier
    }

    /// Whether a `SwitchSource` rewind is still being re-read (barrier set, high watermark not
    /// there yet). Once reached the barrier stays set until the one uncapped apply of the
    /// window commits (it may wait for the write gate), but the re-read itself is complete.
    pub fn rewind_in_progress(&self) -> bool {
        self.rewind_apply_barrier.is_some() && !self.rewind_barrier_reached
    }

    pub fn table(&self) -> &str {
        &self.cfg.table
    }

    /// Update the periodic checkpoint persistence interval on a running stream without a restart.
    pub fn set_checkpoint_interval(&mut self, interval: Duration) {
        self.cfg.checkpoint_interval = interval;
    }

    /// Current periodic checkpoint persistence interval of this stream.
    pub fn checkpoint_interval(&self) -> Duration {
        self.cfg.checkpoint_interval
    }

    /// The SwitchSource hole range still waiting to be closed (Q56), if any.
    pub fn switch_hole(&self) -> Option<SwitchHoleRange> {
        self.switch_hole
    }

    /// Audit records of closed switch holes (newest last).
    pub fn switch_hole_audit(&self) -> &[SwitchHoleAudit] {
        &self.switch_hole_audit
    }

    /// Why the last final read of the switch hole failed, if it did (the hole stays open and
    /// the read is retried on the next step).
    pub fn switch_hole_error(&self) -> Option<&str> {
        self.switch_hole_error.as_deref()
    }

    /// Name of the source this job reads.
    pub fn source_name(&self) -> &str {
        self.source.source_name()
    }

    /// The **coverage point**: the start (clock epoch ms) of the last step after which every
    /// change committed on the source before it was in `log` (the step read every hole and
    /// reached the source's `MAX(SERIAL_ID)` taken after it started, and left nothing
    /// buffered). `None` until such a step. SwitchSource anchors its rewind on it.
    pub fn coverage_ms(&self) -> Option<i64> {
        self.coverage_ms
    }

    /// [`Self::coverage_ms`] as of the last checkpoint save: never claims more than the
    /// saved checkpoint, so it is safe to persist next to it.
    pub fn saved_coverage_ms(&self) -> Option<i64> {
        self.saved_coverage_ms
    }

    /// Buffered rows can become due before the next source poll.
    pub fn pending_flush_delay(&self) -> Option<Duration> {
        if self.pending_buffer.is_empty() {
            return None;
        }
        let interval = self
            .cfg
            .trigger
            .max_wait
            .max(self.log_sink.flush_interval_hint());
        Some(interval.saturating_sub(self.clock.now().saturating_sub(self.last_flush_at)))
    }

    /// Old holes are re-read less often (`hole_reread_interval`), so the point is the older
    /// of `step_start` and the oldest hole read: a hole skipped by this step still counts
    /// only from when it was last read.
    fn mark_covered(&mut self, step_start: Duration, max_serial: Option<u64>) {
        if !self.pending_buffer.is_empty()
            || self.tracker.high_watermark() < max_serial.unwrap_or(0)
        {
            return;
        }
        let to_ms = |d: Duration| i64::try_from(d.as_millis()).unwrap_or(i64::MAX);
        if let Some(fresh) = self
            .tracker
            .fresh_holes_read_since(self.clock.now(), self.cfg.hole_suspect_after)
        {
            let ms = to_ms(step_start.min(fresh));
            self.tail_coverage_ms = Some(self.tail_coverage_ms.map_or(ms, |c| c.max(ms)));
        }
        let Some(holes_read) = self.tracker.holes_read_since() else {
            return;
        };
        let ms = to_ms(step_start.min(holes_read));
        self.coverage_ms = Some(self.coverage_ms.map_or(ms, |c| c.max(ms)));
    }

    pub fn schema(&self) -> &Arc<TableSchema> {
        &self.cfg.schema
    }

    pub fn fencing_token(&self) -> u64 {
        self.lease.fencing_token()
    }

    pub fn is_lease_lost(&self) -> bool {
        self.lease.is_lost()
    }

    pub fn epoch(&self) -> u32 {
        self.epoch
    }

    pub fn high_watermark(&self) -> u64 {
        self.tracker.high_watermark()
    }

    pub fn low_watermark(&self) -> u64 {
        self.tracker.low_watermark()
    }

    pub fn last_batch_id(&self) -> u64 {
        self.last_batch_id
    }

    pub fn applied_batch_id(&self) -> u64 {
        self.applied_batch_id
    }

    pub fn apply_max_rows(&self) -> u64 {
        self.cfg.apply_max_rows
    }

    pub fn aimd_batch_size(&self) -> u64 {
        self.aimd.size()
    }

    pub fn probe_at_aimd_floor(&mut self) {
        self.aimd.probe_at_floor();
    }

    pub fn take_log_write_success(&mut self) -> bool {
        std::mem::take(&mut self.log_write_succeeded)
    }

    pub fn oom_retry_delay(&self) -> Option<Duration> {
        self.aimd_retry_at
            .map(|at| at.saturating_sub(self.clock.now()))
    }

    pub fn open_holes(&self) -> Vec<(u64, u64)> {
        self.tracker
            .holes()
            .iter()
            .map(|(&s, h)| (s, h.end))
            .collect()
    }

    pub fn suspect_holes(&self) -> Vec<(u64, u64)> {
        self.tracker
            .suspect(self.clock.now(), self.cfg.hole_suspect_after)
    }

    pub fn dual_apply_handle(&self) -> Arc<Mutex<DualApplyState>> {
        Arc::clone(&self.dual_apply)
    }

    /// Live streams can spend longer than the TTL waiting for a sink. The
    /// renewal task owns only a lease clone and never needs the job lock.
    pub fn start_background_renewal(&mut self) {
        self.lease
            .start_background_renewal((self.cfg.lease_ttl / 3).max(Duration::from_millis(1)));
    }

    pub(crate) fn check_owner(&self) -> Result<()> {
        if self.lease.is_lost() {
            Err(Error::StaleToken)
        } else {
            Ok(())
        }
    }

    /// Renew lease immediately; marks lease lost and returns `Error::StaleToken` if expired/stolen.
    pub async fn renew_lease(&self) -> Result<()> {
        self.lease.renew_now().await
    }

    /// Force-flush the in-memory checkpoint to `StateStore` (subject to fencing token validation).
    pub async fn save_checkpoint_now(&mut self) -> Result<()> {
        let time_capture = self.time.as_ref().and_then(|t| t.state.clone());
        self.save_checkpoint_with_time(time_capture).await
    }

    async fn save_checkpoint_with_time(
        &mut self,
        time_capture: Option<TimeCaptureState>,
    ) -> Result<()> {
        let _timer = crate::timing::Timer::start(crate::timing::Stage::CheckpointWrite);
        if self.lease.is_lost() {
            ops_metrics::record_stale_token(StaleTokenSite::CheckpointSave);
            return Err(Error::StaleToken);
        }
        let mut state = TableCheckpointState {
            source_name: self.source.source_name().to_string(),
            epoch: self.epoch,
            hw: self.tracker.high_watermark(),
            holes: Vec::new(),
            last_batch_id: self.last_batch_id,
            applied_batch_id: self.applied_batch_id,
            apply_backlog: self.apply_backlog.persisted(self.applied_batch_id),
            time_log_journal: self.time_log_journal.clone(),
            coverage_ms: self.coverage_ms,
            incr_watermark_ms: None,
            rewind_apply_barrier: self.rewind_apply_barrier,
            switch_hole: self.switch_hole,
            switch_hole_audit: self.switch_hole_audit.clone(),
            settle_window_secs: time_capture
                .as_ref()
                .map(|_| self.cfg.time_capture.settle_window.as_secs()),
            hw_ts_micros_min: time_capture.as_ref().map(|st| {
                crate::native_time::native_bound_to_utc(
                    self.cfg.schema.created_at_tz,
                    st.hw_ts_micros,
                )
            }),
            time_capture,
        };
        state.capture_tracker(&self.tracker);
        let cp = Checkpoint {
            table: self.cfg.table.clone(),
            token: self.lease.fencing_token(),
            state: state.to_json()?,
        };
        match self.state_store.save_batch(&[cp]).await {
            Ok(()) => {
                self.last_checkpoint_at = self.clock.now();
                self.checkpoint_dirty = false;
                self.saved_coverage_ms = self.coverage_ms;
                Ok(())
            }
            Err(Error::StaleToken) => {
                self.lease.mark_lost();
                ops_metrics::record_stale_token(StaleTokenSite::CheckpointSave);
                Err(Error::StaleToken)
            }
            Err(e) => Err(e),
        }
    }

    /// Gracefully shut down: save checkpoint if valid and release enumerator lease.
    pub async fn graceful_shutdown(mut self) -> Result<()> {
        if !self.lease.is_lost() && self.checkpoint_dirty {
            let _ = self.save_checkpoint_now().await;
        }
        self.lease.release().await
    }

    /// Execute one deterministic poll -> batch -> log -> apply -> checkpoint cycle.
    ///
    /// Set `skip_checkpoint_save = true` in tests/simulations to simulate a pod crash right
    /// after writing Doris and before persisting the checkpoint (Scenario C).
    pub async fn step_once(&mut self, skip_checkpoint_save: bool) -> Result<CdcStepOutcome> {
        let out = self.step_inner(skip_checkpoint_save).await;
        ops_metrics::set_aimd_batch_size(&self.cfg.table, self.aimd.size());
        match &out {
            Ok(CdcStepOutcome::PausedOnOom) => ops_metrics::set_oom_paused(&self.cfg.table, true),
            Ok(CdcStepOutcome::Processed { .. }) => {
                ops_metrics::set_oom_paused(&self.cfg.table, false);
                self.check_stream_alerts().await;
            }
            Ok(CdcStepOutcome::Idle | CdcStepOutcome::EnqueuedBacklogSplits(_)) => {
                self.check_stream_alerts().await;
            }
            _ => {}
        }
        out
    }

    /// DSE-002 once per hole that turned suspect and DSE-003 once per lag excursion, evaluated
    /// at most every [`STREAM_ALERT_CHECK_INTERVAL`] (in-memory state only, no I/O but the
    /// alert itself).
    async fn check_stream_alerts(&mut self) {
        let now = self.clock.now();
        if self
            .alerts_checked_at
            .is_some_and(|at| now >= at && now - at < STREAM_ALERT_CHECK_INTERVAL)
        {
            return;
        }
        self.alerts_checked_at = Some(now);
        let overlaps = |a: (u64, u64), b: (u64, u64)| a.0 <= b.1 && b.0 <= a.1;

        // Holes: forget alerted spans that closed, report suspect spans not reported yet.
        let open = self.tracker.holes();
        self.alerted_holes
            .retain(|&a| open.iter().any(|(&s, h)| overlaps(a, (s, h.end))));
        let fresh: Vec<(u64, u64)> = self
            .tracker
            .suspect(now, self.cfg.hole_suspect_after)
            .into_iter()
            .filter(|&h| !self.alerted_holes.iter().any(|&a| overlaps(a, h)))
            .collect();
        if !fresh.is_empty() {
            self.alerted_holes.extend(fresh.iter().copied());
            let excess = self.alerted_holes.len().saturating_sub(MAX_ALERTED_HOLES);
            self.alerted_holes.drain(..excess);
            let listed: Vec<String> = fresh
                .iter()
                .take(ALERT_HOLES_LISTED)
                .map(|(a, b)| format!("{a}..={b}"))
                .collect();
            let _ = self
                .notifier
                .alert(
                    dse_core::alert::EngineAlert::SuspectHole,
                    &self.cfg.table,
                    &format!(
                        "CDC suspect hole: {} ({}..={})",
                        self.cfg.table, fresh[0].0, fresh[0].1
                    ),
                    &format!(
                        "Table '{}' on {}: {} serial hole(s) stayed open longer than {:?} \
                         (first: {}). Check for long-running or rolled-back transactions \
                         (runbook 4.4). Each hole is reported once.",
                        self.cfg.table,
                        self.source.source_name(),
                        fresh.len(),
                        self.cfg.hole_suspect_after,
                        listed.join(", ")
                    ),
                )
                .await;
        }

        // Lag.
        let Some(threshold) = self.cfg.lag_alert_after else {
            return;
        };
        let lag = if self.time.is_some() {
            ops_metrics::time_capture_state(&self.cfg.table)
                .map(|(secs, _, _)| Duration::from_secs_f64(secs.max(0.0)))
        } else {
            let base = self.tail_coverage_ms.map_or(self.started_at, |c| {
                Duration::from_millis(u64::try_from(c).unwrap_or(0))
            });
            Some(now.saturating_sub(base))
        };
        let Some(lag) = lag else {
            return;
        };
        if lag <= threshold / 2 {
            self.lag_alerted = false;
        } else if lag > threshold && !self.lag_alerted {
            self.lag_alerted = true;
            let _ = self
                .notifier
                .alert(
                    dse_core::alert::EngineAlert::LagOverThreshold,
                    &self.cfg.table,
                    // One subject per excursion (engine clock of the alert), so the worker's
                    // 5-minute dedup never hides a new excursion; the hysteresis above bounds
                    // it to one alert per excursion.
                    &format!(
                        "CDC lag over threshold: {} (at {} s)",
                        self.cfg.table,
                        now.as_secs()
                    ),
                    &format!(
                        "Table '{}' on {}: the stream is {} s behind (threshold {} s). This \
                         alert repeats only after the lag drops below half the threshold.",
                        self.cfg.table,
                        self.source.source_name(),
                        lag.as_secs(),
                        threshold.as_secs()
                    ),
                )
                .await;
        }
    }

    /// One AIMD reaction to a Doris OOM, counted in `dse_aimd_backoff_total{table}`.
    fn aimd_oom(&mut self) -> OomAction {
        ops_metrics::record_aimd_backoff(&self.cfg.table);
        self.aimd.oom()
    }

    async fn step_inner(&mut self, skip_checkpoint_save: bool) -> Result<CdcStepOutcome> {
        if self.shutdown.is_shutdown() {
            return Ok(CdcStepOutcome::Shutdown);
        }

        // Verify lease before doing any work (fencing against zombie enumerators)
        self.lease.renew_now().await?;

        // Per-table pause: keep lease alive, freeze checkpoint and do not poll
        if self.pause.is_paused(&self.cfg.table) {
            return Ok(CdcStepOutcome::Paused);
        }

        let now = self.clock.now();
        if self.aimd_retry_at.is_some_and(|at| now < at) {
            return Ok(CdcStepOutcome::RetryingOnOom);
        }
        let retrying = self.aimd_retry_at.take().is_some();

        // Time-capture tables take their own path (docs/cdc-time-capture.md); everything
        // below is the serial path, unchanged.
        if self.time.is_some() {
            return self.step_time(now, retrying, skip_checkpoint_save).await;
        }

        // 0. Q56: close the SwitchSource hole once `max_transaction_duration` has passed.
        if !retrying && self.close_switch_hole_if_due(now).await?.is_some() && !skip_checkpoint_save
        {
            self.save_checkpoint_now().await?;
        }

        // 1. Check for large backlog -> split into parallel serial ranges via WorkQueue
        let max_serial = if retrying {
            None
        } else {
            self.source.max_serial_id(&self.cfg.table).await?
        };
        if let Some(max_id) = max_serial {
            let hw = self.tracker.high_watermark();
            if max_id > hw && (max_id - hw) > self.cfg.parallel_split_threshold {
                let mut enqueued = 0usize;
                let mut cur = hw + 1;
                while cur <= max_id {
                    let end_excl = (cur.saturating_add(self.cfg.parallel_split_size))
                        .min(max_id.saturating_add(1));
                    let split = Split {
                        id: self.next_split_id,
                        job_id: self.cfg.job_id,
                        table: self.cfg.table.clone(),
                        partition: None,
                        payload: SplitPayload::Serial {
                            lower: Some(cur),
                            upper: Some(end_excl),
                        },
                        estimated_rows: Some(end_excl - cur),
                    };
                    self.next_split_id += 1;
                    self.work_queue.enqueue(split).await?;
                    enqueued += 1;
                    cur = end_excl;
                }
                return Ok(CdcStepOutcome::EnqueuedBacklogSplits(enqueued));
            }
        }

        // 2. Poll open holes + new tail from source
        if !retrying {
            let (polled_rows, read_spans) = self.poll_holes_and_tail(max_serial, now).await?;
            self.tracker.mark_read(&read_spans, now);
            self.last_poll_at = Some(now);
            self.pending_buffer.append(polled_rows);
        }

        // If we have unapplied batches from an earlier step (e.g. WriteGate was busy), retry apply!
        if self.pending_buffer.is_empty() && self.applied_batch_id == self.last_batch_id {
            self.mark_covered(now, max_serial);
            if !skip_checkpoint_save
                && self.checkpoint_dirty
                && now.saturating_sub(self.last_checkpoint_at) >= self.cfg.checkpoint_interval
            {
                self.save_checkpoint_now().await?;
            }
            return Ok(CdcStepOutcome::Idle);
        }

        // 3. Check TriggerPolicy (rows / bytes / max_wait)
        let buf_rows = self.pending_buffer.len() as u64;
        let buf_bytes = self.pending_buffer.bytes();
        let elapsed = now.saturating_sub(self.last_flush_at);
        let mut trigger = self.cfg.trigger.clone();
        trigger.max_wait = trigger.max_wait.max(self.log_sink.flush_interval_hint());
        let ready = retrying
            || self.pending_buffer.is_empty()
            || trigger.ready(buf_rows, buf_bytes, elapsed)
            || buf_rows >= self.aimd.size();
        if !ready {
            return Ok(CdcStepOutcome::Idle);
        }

        self.shrink_on_memory_pressure();

        // Sort by (serial_id, op_sub_order) so B always precedes U and batch_ends stays exact
        let mut to_flush = std::mem::take(&mut self.pending_buffer);
        to_flush.sort();

        let mut rows_logged = 0u64;
        let mut batches_written = 0u64;
        let mut offset = 0usize;

        while offset < to_flush.len() {
            let slice = &to_flush.rows[offset..];
            let serial_ids: Vec<u64> = slice.iter().map(|r| r.serial).collect();
            let target = usize::try_from(self.aimd.size())
                .unwrap_or(usize::MAX)
                .max(1);
            let ends = batch_ends(&serial_ids, target)?;
            let chunk_len = ends[0];
            let chunk = &slice[..chunk_len];

            let now_ms = u64::try_from(now.as_millis()).unwrap_or(u64::MAX);
            // Snowflake ID from this worker's own number, strictly > last_batch_id: a pod crash
            // before checkpoint never reuses a __batch_id already present in `log` (the
            // predecessor's unsaved batches carry its worker number, never ours).
            let next_batch_id = self.snowflake.next_above(now_ms, self.last_batch_id)?;
            self.attempt_counter += 1;
            let label = format!(
                "{}_{}_{}",
                self.cfg.table, next_batch_id, self.attempt_counter
            );

            let log_batch =
                self.build_log_batch(&to_flush.batches, chunk, next_batch_id, label, None, now_ms)?;

            self.check_owner()?;
            let result = self.log_sink.write_log(&log_batch).await;
            self.check_owner()?;
            match result {
                Ok(receipt) => {
                    self.aimd.success();
                    self.log_write_succeeded = true;
                    self.note_logged(next_batch_id, receipt.rows_written);
                    rows_logged += receipt.rows_written;
                    batches_written += 1;

                    // Observe committed serial IDs ONLY after durable write to log!
                    let observed_ids: Vec<u64> = chunk.iter().map(|r| r.serial).collect();
                    match self.last_poll_at {
                        Some(at) => self.tracker.observe_read(&observed_ids, now, at),
                        None => self.tracker.observe(&observed_ids, now),
                    }
                    self.checkpoint_dirty = true;
                    offset += chunk_len;
                }
                Err(err) if is_oom_error(&err) => {
                    match self.aimd_oom() {
                        OomAction::Retry => {
                            // Re-slice from same `offset` with halved AIMD batch size!
                            continue;
                        }
                        OomAction::RetryAfter(delay) => {
                            to_flush.rows.drain(..offset);
                            self.pending_buffer = to_flush;
                            self.aimd_retry_at = Some(self.clock.now().saturating_add(delay));
                            return Ok(CdcStepOutcome::RetryingOnOom);
                        }
                        OomAction::PauseTable => {
                            // Preserve unprocessed rows in pending_buffer, pause table, alert!
                            to_flush.rows.drain(..offset);
                            self.pending_buffer = to_flush;
                            self.pause.pause(&self.cfg.table);
                            if self.cfg.notify_oom_pause {
                                let _ = self
                                    .notifier
                                    .notify_oom_pause(
                                        &self.cfg.table,
                                        OomPauseState {
                                            count: 1,
                                            resume_at_ms: None,
                                        },
                                    )
                                    .await;
                            }
                            return Ok(CdcStepOutcome::PausedOnOom);
                        }
                    }
                }
                Err(err) => {
                    // Put remaining rows back so nothing is lost on transient failure
                    to_flush.rows.drain(..offset);
                    self.pending_buffer = to_flush;
                    return Err(err);
                }
            }
        }

        // The interval is start-to-start. Queueing, commit and visibility
        // already throttle this table and count toward the next flush.
        self.last_flush_at = now;
        if !retrying {
            self.mark_covered(now, max_serial);
        }

        // 4. Apply log -> raw (and dual-apply to shadow if DataInit active) under shared WriteGate.
        //    If a SwitchSource rewind barrier is active, wait until `hw >= barrier` so the full
        //    rewind window is collapsed per-key in one `apply_log_to_raw` call (zero regression).
        let barrier_reached = self
            .rewind_apply_barrier
            .is_some_and(|target| self.tracker.high_watermark() >= target);
        let applied_to_raw = self.apply_after_barrier(barrier_reached).await?;

        // 5. Periodic StateStore checkpoint snapshot
        let mut checkpoint_saved = false;
        if !skip_checkpoint_save
            && self.checkpoint_dirty
            && (now.saturating_sub(self.last_checkpoint_at) >= self.cfg.checkpoint_interval
                || self.cfg.checkpoint_interval.is_zero())
        {
            self.save_checkpoint_now().await?;
            checkpoint_saved = true;
        }

        Ok(CdcStepOutcome::Processed {
            rows_logged,
            batches_written,
            applied_to_raw,
            checkpoint_saved,
        })
    }

    /// Q56: once `max_transaction_duration` has passed since the SwitchSource completed, read
    /// the still-open part of the switch hole one final time from the source, write what it
    /// returns to `log` (the normal apply path then applies it), and close the hole. Every
    /// transaction that could hold a serial in the range has committed (the final read sees
    /// it) or rolled back (there is nothing to read), so closing loses nothing.
    ///
    /// Runs under the shared write permit, so it never overlaps a shadow swap. If the read or
    /// the log write fails, the hole stays open and the next step retries. Returns the audit
    /// record when the hole was closed.
    async fn close_switch_hole_if_due(&mut self, now: Duration) -> Result<Option<SwitchHoleAudit>> {
        let Some(range) = self.switch_hole else {
            return Ok(None);
        };
        let now_ms = i64::try_from(now.as_millis()).unwrap_or(i64::MAX);
        report_switch_hole_age(&self.cfg.table, range, now_ms);
        if !range.is_due(now_ms) {
            return Ok(None);
        }
        let Some(permit) = self
            .write_gate
            .try_acquire_shared(&self.cfg.table, &self.cfg.worker_id)
            .await?
        else {
            // Gate closed for a shadow swap: try again on the next tick.
            return Ok(None);
        };
        let res = self.final_switch_hole_pass(range, now).await;
        let _ = permit.release().await;
        let (open_spans, rows_read) = match res {
            Ok(r) => r,
            Err(Error::StaleToken) => return Err(Error::StaleToken),
            Err(e) => {
                tracing::warn!(
                    table = %self.cfg.table,
                    error = %e,
                    "final read of the SwitchSource hole failed; keeping it open"
                );
                self.switch_hole_error = Some(e.to_string());
                ops_metrics::record_switch_hole_close_failure(&self.cfg.table);
                return Ok(None);
            }
        };
        self.close_tracker_range(range.start, range.end)?;
        let audit = SwitchHoleAudit {
            table: self.cfg.table.clone(),
            source_name: self.source.source_name().to_string(),
            epoch: self.epoch,
            start: range.start,
            end: range.end,
            rows_read,
            open_spans,
            switched_at_ms: range.switched_at_ms,
            closed_at_ms: now_ms,
        };
        self.switch_hole = None;
        self.switch_hole_error = None;
        ops_metrics::clear_switch_hole(&self.cfg.table);
        self.switch_hole_audit.push(audit.clone());
        let excess = self
            .switch_hole_audit
            .len()
            .saturating_sub(SWITCH_HOLE_AUDIT_KEEP);
        self.switch_hole_audit.drain(..excess);
        self.checkpoint_dirty = true;
        tracing::info!(
            table = %audit.table,
            start = audit.start,
            end = audit.end,
            rows_read = audit.rows_read,
            switched_at_ms = audit.switched_at_ms,
            closed_at_ms = audit.closed_at_ms,
            "closed SwitchSource hole"
        );
        let _ = self
            .notifier
            .alert(
                dse_core::alert::EngineAlert::SwitchSourceDone,
                &audit.table,
                &format!("SwitchSource hole closed: {}", audit.table),
                &format!(
                    "Table '{}' on {} (epoch {}): closed serials {}..={} (open spans {:?}) \
                     after a final read of {} rows; switched at {} ms, closed at {} ms.",
                    audit.table,
                    audit.source_name,
                    audit.epoch,
                    audit.start,
                    audit.end,
                    audit.open_spans,
                    audit.rows_read,
                    audit.switched_at_ms,
                    audit.closed_at_ms
                ),
            )
            .await;
        Ok(Some(audit))
    }

    /// Read the open holes inside `start..=end` and write the rows to `log` (observing them).
    /// Returns the open spans before the read and the number of rows written.
    async fn final_switch_hole_pass(
        &mut self,
        range: SwitchHoleRange,
        now: Duration,
    ) -> Result<(Vec<(u64, u64)>, u64)> {
        let open_spans = self.open_spans_in(range.start, range.end);
        let schema = Arc::clone(&self.cfg.schema);
        let mut rows = PendingRows::default();
        let mut seen: BTreeSet<(u64, u32)> = BTreeSet::new();
        for &(lo, hi) in &open_spans {
            let split = Split {
                id: 0,
                job_id: self.cfg.job_id,
                table: self.cfg.table.clone(),
                partition: None,
                payload: SplitPayload::Serial {
                    lower: Some(lo),
                    upper: Some(hi.saturating_add(1)),
                },
                estimated_rows: None,
            };
            for b in self.source.read_split_all(&split).await? {
                rows.absorb(&schema, &b, |serial, op| {
                    serial >= lo && serial <= hi && seen.insert((serial, op.seq_sub_order()))
                })?;
            }
        }
        if rows.is_empty() {
            return Ok((open_spans, 0));
        }
        rows.sort();
        let now_ms = u64::try_from(now.as_millis()).unwrap_or(u64::MAX);
        let batch_id = self.snowflake.next_above(now_ms, self.last_batch_id)?;
        self.attempt_counter += 1;
        let label = format!(
            "{}_switchhole_{}_{}",
            self.cfg.table, batch_id, self.attempt_counter
        );
        let log_batch =
            self.build_log_batch(&rows.batches, &rows.rows, batch_id, label, None, now_ms)?;
        self.check_owner()?;
        let receipt = self.log_sink.write_log(&log_batch).await?;
        self.check_owner()?;
        self.log_write_succeeded = true;
        self.note_logged(batch_id, receipt.rows_written);
        let ids: Vec<u64> = rows.rows.iter().map(|r| r.serial).collect();
        self.tracker.observe(&ids, now);
        self.checkpoint_dirty = true;
        Ok((open_spans, receipt.rows_written))
    }

    /// Open hole spans clipped to `start..=end`.
    fn open_spans_in(&self, start: u64, end: u64) -> Vec<(u64, u64)> {
        self.tracker
            .holes()
            .iter()
            .filter(|&(&s, h)| s <= end && h.end >= start)
            .map(|(&s, h)| (s.max(start), h.end.min(end)))
            .collect()
    }

    /// Remove `start..=end` from the open holes (parts of a hole outside it stay open).
    fn close_tracker_range(&mut self, start: u64, end: u64) -> Result<()> {
        let mut holes = BTreeMap::new();
        for (&s, h) in self.tracker.holes() {
            if h.end < start || s > end {
                holes.insert(s, h.clone());
                continue;
            }
            if s < start {
                holes.insert(
                    s,
                    Hole {
                        first_seen: h.first_seen,
                        end: start - 1,
                    },
                );
            }
            if h.end > end {
                holes.insert(
                    end + 1,
                    Hole {
                        first_seen: h.first_seen,
                        end: h.end,
                    },
                );
            }
        }
        self.tracker = Tracker::from_parts(self.tracker.high_watermark(), holes)?;
        Ok(())
    }

    /// Apply what is pending unless a rewind barrier holds it. `barrier_reached`: a barrier is
    /// set and the high watermark has reached it; that first apply covers the whole rewind
    /// window in one statement, and the barrier is cleared only once it has committed.
    async fn apply_after_barrier(&mut self, barrier_reached: bool) -> Result<bool> {
        self.rewind_barrier_reached = barrier_reached;
        if self.rewind_apply_barrier.is_some() && !barrier_reached {
            return Ok(false);
        }
        let (applied, window_done) = if self.applied_batch_id < self.last_batch_id {
            self.apply_pending_batches(barrier_reached).await?
        } else {
            (false, false)
        };
        // The barrier clears once the rewind window's sweep has committed, even if batches
        // logged since are still unapplied: those are new changes and take the normal capped
        // path (review rv-dload #3).
        if barrier_reached && (window_done || self.applied_batch_id == self.last_batch_id) {
            self.rewind_apply_barrier = None;
            self.rewind_barrier_reached = false;
            self.checkpoint_dirty = true;
        }
        Ok(applied)
    }

    /// Remember a batch that is now in `log`.
    fn note_logged(&mut self, batch_id: u64, rows: u64) {
        self.last_batch_id = batch_id;
        self.apply_backlog.logged(batch_id, rows);
    }

    /// GA-L3: halve the AIMD batch size while the engine is above its memory high-water mark.
    fn shrink_on_memory_pressure(&mut self) {
        if let Some(probe) = &self.cfg.memory_probe
            && probe.over_high_water()
        {
            let before = self.aimd.size();
            self.aimd.shrink();
            tracing::warn!(
                table = %self.cfg.table,
                used = probe.used_fraction().unwrap_or_default(),
                before,
                after = self.aimd.size(),
                "engine memory above high-water mark; halving the log batch size"
            );
        }
    }

    /// Current AIMD log batch size (rows).
    pub fn batch_size(&self) -> u64 {
        self.aimd.size()
    }

    /// Apply logged batches to raw in bounded chunks until caught up (see [`apply_cap`]).
    /// `whole`: the rewind window after a barrier, applied up to `last_batch_id` as one key
    /// bucket sweep (every statement covers the whole window for a share of the keys).
    /// Returns `(applied anything, the whole-window sweep committed)`.
    async fn apply_pending_batches(&mut self, whole: bool) -> Result<(bool, bool)> {
        let mut applied_any = false;
        for _ in 0..MAX_APPLY_CHUNKS_PER_STEP {
            if self.applied_batch_id >= self.last_batch_id {
                break;
            }
            let timer = crate::timing::Timer::start(crate::timing::Stage::DorisGateWait);
            let Some(permit) = self
                .write_gate
                .try_acquire_shared(&self.cfg.table, &self.cfg.worker_id)
                .await?
            else {
                // Gate is closed for a shadow swap; retry on the next tick after swap opens the gate.
                return Ok((applied_any, false));
            };
            drop(timer);
            if self.lease.is_lost() {
                let _ = permit.release().await;
                return Err(Error::StaleToken);
            }
            let from_batch = self.applied_batch_id + 1;
            let row_cap = self.apply_backlog.row_cap(self.cfg.apply_max_rows);
            // An unfinished key bucket sweep continues; otherwise pick the next range.
            let sweep = if let Some(sw) = self.apply_backlog.sweep() {
                sw
            } else if whole {
                self.apply_backlog
                    .start_sweep(self.applied_batch_id, self.last_batch_id, row_cap)
            } else {
                let (to, single, _rows) = self.apply_backlog.next_chunk(
                    self.applied_batch_id,
                    self.last_batch_id,
                    self.cfg.apply_max_batches,
                    self.cfg.apply_max_rows,
                );
                if single {
                    // One entry (a merged checkpoint entry or one huge batch) cannot be split
                    // by batch id: above the row cap it is split by key.
                    self.apply_backlog
                        .start_sweep(self.applied_batch_id, to, row_cap)
                } else {
                    apply_cap::Sweep::plain(to)
                }
            };
            let to_batch = sweep.to;
            let key_bucket = (sweep.buckets > 1).then_some((sweep.next, sweep.buckets));
            let live_req = ApplyRequest {
                table: self.cfg.table.clone(),
                target: RawTarget::Live,
                batch_id_from: from_batch,
                batch_id_to: to_batch,
                epoch_filter: None,
                min_serial_exclusive: None,
                job_id: self.cfg.job_id,
                key_bucket,
            };
            let dual = self.dual_apply.lock().map(|g| *g).unwrap_or_default();
            let shadow_req = dual.active.then(|| ApplyRequest {
                table: self.cfg.table.clone(),
                target: RawTarget::Shadow,
                batch_id_from: from_batch,
                batch_id_to: to_batch,
                epoch_filter: Some(dual.epoch),
                min_serial_exclusive: Some(dual.min_serial_exclusive),
                job_id: self.cfg.job_id,
                key_bucket,
            });
            let res = apply_guarded(
                self.raw_applier.as_ref(),
                permit.guard(),
                &live_req,
                shadow_req.as_ref(),
            )
            .await;

            let _ = permit.release().await;

            match res {
                Ok(()) => {
                    applied_any = true;
                    if self.apply_backlog.bucket_done(sweep) {
                        self.applied_batch_id = to_batch;
                        self.apply_backlog.applied(to_batch);
                        self.checkpoint_dirty = true;
                        if whole {
                            return Ok((true, true));
                        }
                    }
                }
                Err(e) if is_oom_error(&e) && self.apply_backlog.shrink(sweep) => {
                    // Smaller range (or more key buckets) on the next step; the stream's poll
                    // interval spaces retries.
                    tracing::warn!(
                        table = %self.cfg.table,
                        from_batch,
                        to_batch,
                        buckets = sweep.buckets,
                        level = self.apply_backlog.level(),
                        "apply hit Doris memory limit; halving the apply range"
                    );
                    return Ok((applied_any, false));
                }
                Err(e) => return Err(e),
            }
        }
        Ok((applied_any, false))
    }

    /// Execute one parallel backlog split pulled by a [`crate::runtime::ReaderRuntime`] worker,
    /// writing it to `LogSink` (at-least-once) and updating the enumerator's batch/tracker state.
    pub async fn ingest_parallel_split(&mut self, split: &Split) -> Result<u64> {
        let batches = self.source.read_split_all(split).await?;
        let mut rows = PendingRows::default();
        for b in &batches {
            rows.absorb(&self.cfg.schema, b, |_, _| true)?;
        }
        if rows.is_empty() {
            return Ok(0);
        }
        rows.sort();
        let now = self.clock.now();
        let now_ms = u64::try_from(now.as_millis()).unwrap_or(u64::MAX);
        let next_batch_id = self.snowflake.next_above(now_ms, self.last_batch_id)?;
        self.attempt_counter += 1;
        let ids: Vec<u64> = rows.rows.iter().map(|r| r.serial).collect();
        let label = format!(
            "{}_split_{}_{}",
            self.cfg.table, split.id, self.attempt_counter
        );
        let log_batch = self.build_log_batch(
            &rows.batches,
            &rows.rows,
            next_batch_id,
            label,
            Some(split.id),
            now_ms,
        )?;
        self.check_owner()?;
        let receipt = self.log_sink.write_log(&log_batch).await?;
        self.check_owner()?;
        self.log_write_succeeded = true;
        self.note_logged(next_batch_id, receipt.rows_written);
        self.tracker.observe(&ids, now);
        self.checkpoint_dirty = true;
        Ok(receipt.rows_written)
    }

    /// Stamp the engine metadata on `rows` (sorted, one or more whole serials) and build the
    /// log batch; source columns are gathered from `batches`.
    fn build_log_batch(
        &mut self,
        batches: &[Vec<ArrayRef>],
        rows: &[PendingRow],
        batch_id: u64,
        label: String,
        split_id: Option<u64>,
        now_ms: u64,
    ) -> Result<LogBatch> {
        let indices: Vec<(usize, usize)> = rows.iter().map(|r| (r.batch, r.row)).collect();
        let source = gather(batches, &indices)?;
        let mut seqs = Vec::with_capacity(rows.len());
        let mut log_ids = Vec::with_capacity(rows.len());
        for r in rows {
            seqs.push(seq::encode(self.epoch, r.serial, r.op.seq_sub_order())?);
            log_ids.push(self.snowflake.next(now_ms)?);
        }
        let serial_ids: Vec<u64> = rows.iter().map(|r| r.serial).collect();
        let ops: Vec<CdcOp> = rows.iter().map(|r| r.op).collect();
        let created_us: Vec<i64> = rows.iter().map(|r| r.created_us).collect();
        let data = self.cfg.schema.build_log_batch(
            source,
            &LogMeta {
                serial_ids: &serial_ids,
                ops: &ops,
                created_us: &created_us,
                seqs: &seqs,
                log_ids: &log_ids,
                src: self.source.source_name(),
                epoch: self.epoch,
                batch_id,
                split_id,
                job_id: self.cfg.job_id,
                worker: &self.cfg.worker_id,
                label: &label,
                extracted_at_us: i64::try_from(now_ms)
                    .unwrap_or(i64::MAX / 1000)
                    .saturating_mul(1000),
                cdc_rowids: None,
            },
        )?;
        Ok(LogBatch {
            table: self.cfg.table.clone(),
            schema: Arc::clone(&self.cfg.schema),
            batch_id,
            label,
            bytes_len: data.get_array_memory_size() as u64,
            data,
        })
    }

    /// Read the holes due under `hole_reread_interval` and the tail. Returns the rows and
    /// the hole spans read (the caller marks them read at `now`).
    async fn poll_holes_and_tail(
        &self,
        max_serial: Option<u64>,
        now: Duration,
    ) -> Result<(PendingRows, Vec<(u64, u64)>)> {
        let schema = Arc::clone(&self.cfg.schema);
        let mut out = PendingRows::default();
        // A deferred flush leaves the durable watermark unchanged. A later
        // poll can read buffered rows again, including both halves of B/U.
        let mut seen_pairs: BTreeSet<(u64, u32)> = self
            .pending_buffer
            .rows
            .iter()
            .map(|r| (r.serial, r.op.seq_sub_order()))
            .collect();

        // 1. Re-read the due holes (young holes every step, old ones less often; none is
        //    ever skipped for good) with a bounded IN / BETWEEN plan.
        let due = self.tracker.due_spans(now, self.cfg.hole_suspect_after);
        if !due.is_empty() {
            match plan_spans(&due, self.cfg.hole_in_limit, self.cfg.hole_range_limit)? {
                QueryPlan::In(ids) if !ids.is_empty() => {
                    let split = Split {
                        id: 0,
                        job_id: self.cfg.job_id,
                        table: self.cfg.table.clone(),
                        partition: None,
                        payload: SplitPayload::Holes(ids),
                        estimated_rows: None,
                    };
                    for b in self.source.read_split_all(&split).await? {
                        out.absorb(&schema, &b, |serial, op| {
                            seen_pairs.insert((serial, op.seq_sub_order()))
                        })?;
                    }
                }
                QueryPlan::Between(ranges) => {
                    for (lo, hi) in ranges {
                        let split = Split {
                            id: 0,
                            job_id: self.cfg.job_id,
                            table: self.cfg.table.clone(),
                            partition: None,
                            payload: SplitPayload::Serial {
                                lower: Some(lo),
                                upper: Some(hi.saturating_add(1)),
                            },
                            estimated_rows: None,
                        };
                        for b in self.source.read_split_all(&split).await? {
                            out.absorb(&schema, &b, |serial, op| {
                                // Only keep rows that actually fill a currently-open hole!
                                let is_open_hole = self
                                    .tracker
                                    .holes()
                                    .range(..=serial)
                                    .next_back()
                                    .is_some_and(|(_, h)| serial <= h.end);
                                is_open_hole && seen_pairs.insert((serial, op.seq_sub_order()))
                            })?;
                        }
                    }
                }
                _ => {}
            }
        }

        // 2. Poll tail: SERIAL_ID > hw. With `max_poll_serials = N` the source reads only
        //    `hw+1 ..= hw+N` (it never transfers more serials than are kept). If that window
        //    holds no committed row (a sequence jump), read up to `max_id` once and keep the
        //    first N distinct serials, so the tail never stalls. A B/U pair on one serial is
        //    never split.
        let hw = self.tracker.high_watermark();
        if let Some(max_id) = max_serial
            && max_id > hw
        {
            let limit = self.cfg.max_poll_serials.filter(|&n| n > 0);
            let capped_upper = limit.map(|n| hw.saturating_add(n).min(max_id));
            let mut tail = PendingRows::default();
            let mut source_rows = 0usize;
            if let Some(upper) = capped_upper {
                for b in self.read_serial_range(hw + 1, upper).await? {
                    source_rows += b.num_rows();
                    tail.absorb(&schema, &b, |serial, op| {
                        serial <= upper && seen_pairs.insert((serial, op.seq_sub_order()))
                    })?;
                }
            }
            if capped_upper.is_none_or(|upper| source_rows == 0 && upper < max_id) {
                for b in self.read_serial_range(hw + 1, max_id).await? {
                    tail.absorb(&schema, &b, |serial, op| {
                        seen_pairs.insert((serial, op.seq_sub_order()))
                    })?;
                }
            }
            if let Some(limit) = limit {
                tail.sort();
                let mut distinct_seen = 0u64;
                let mut prev_serial: Option<u64> = None;
                let mut cut = tail.len();
                for (idx, r) in tail.rows.iter().enumerate() {
                    if prev_serial != Some(r.serial) {
                        distinct_seen += 1;
                        if distinct_seen > limit {
                            cut = idx;
                            break;
                        }
                        prev_serial = Some(r.serial);
                    }
                }
                tail.rows.truncate(cut);
            }
            out.append(tail);
        }

        Ok((out, due))
    }

    /// Read serials `lo ..= hi` from the source.
    async fn read_serial_range(&self, lo: u64, hi: u64) -> Result<Vec<RecordBatch>> {
        let split = Split {
            id: 0,
            job_id: self.cfg.job_id,
            table: self.cfg.table.clone(),
            partition: None,
            payload: SplitPayload::Serial {
                lower: Some(lo),
                upper: Some(hi.saturating_add(1)),
            },
            estimated_rows: Some(hi.saturating_sub(lo).saturating_add(1)),
        };
        self.source.read_split_all(&split).await
    }
}

/// Publish the age of `table`'s still-open switch hole (`dse_switch_hole_open_seconds`).
fn report_switch_hole_age(table: &str, range: SwitchHoleRange, now_ms: i64) {
    let age_ms = now_ms.saturating_sub(range.switched_at_ms);
    ops_metrics::set_switch_hole_open(table, age_ms as f64 / 1000.0);
}

/// Run the live apply and then the shadow apply (if any) under a shared write permit, checking
/// `guard` before each statement: once the permit's renewal has failed, a swapper may already
/// hold the gate, so no further statement is sent and [`Error::StaleToken`] is returned.
async fn apply_guarded(
    applier: &dyn RawApplier,
    guard: &WriteGuard,
    live: &ApplyRequest,
    shadow: Option<&ApplyRequest>,
) -> Result<()> {
    let refuse = || {
        ops_metrics::record_stale_token(StaleTokenSite::CdcApply);
        Err(Error::StaleToken)
    };
    if guard.is_lost() {
        return refuse();
    }
    applier.apply_log_to_raw(live).await?;
    if let Some(req) = shadow {
        if guard.is_lost() {
            return refuse();
        }
        applier.apply_log_to_raw(req).await?;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::runtime::MemoryNotifier;
    use crate::traits::ApplyReceipt;
    use async_trait::async_trait;
    use dse_coord_local::Local;
    use dse_core::traits::{ConcurrencyLimiter, Lease};

    /// Limiter whose renewals always fail (the slot was lost, e.g. it expired in PG).
    struct RenewFails(Arc<Local>);

    #[async_trait]
    impl ConcurrencyLimiter for RenewFails {
        async fn acquire(
            &self,
            scope: &str,
            owner: &str,
            limit: usize,
            ttl: Duration,
        ) -> Result<Option<Lease>> {
            ConcurrencyLimiter::acquire(self.0.as_ref(), scope, owner, limit, ttl).await
        }
        async fn renew(&self, _lease: &Lease, _ttl: Duration) -> Result<()> {
            Err(Error::StaleToken)
        }
        async fn release(&self, lease: &Lease) -> Result<()> {
            ConcurrencyLimiter::release(self.0.as_ref(), lease).await
        }
    }

    /// Records applied targets; the live apply takes `live_delay`.
    #[derive(Default)]
    struct RecordingApplier {
        calls: Mutex<Vec<RawTarget>>,
        live_delay: Duration,
    }

    #[async_trait]
    impl RawApplier for RecordingApplier {
        async fn apply_log_to_raw(&self, req: &ApplyRequest) -> Result<ApplyReceipt> {
            self.calls.lock().unwrap().push(req.target);
            if req.target == RawTarget::Live && !self.live_delay.is_zero() {
                tokio::time::sleep(self.live_delay).await;
            }
            Ok(ApplyReceipt::default())
        }
    }

    fn gate(renew_fails: bool) -> WriteGate {
        // These tests advance Tokio time, so host scheduling must not expire the fake lease.
        let clock = Arc::new(crate::ManualClock::new(0));
        let local = Arc::new(Local::new(clock.clone()));
        let limiter: Arc<dyn ConcurrencyLimiter> = if renew_fails {
            Arc::new(RenewFails(Arc::clone(&local)))
        } else {
            Arc::clone(&local) as _
        };
        WriteGate::new(
            limiter,
            local,
            Arc::new(MemoryNotifier::new()),
            clock,
            2,
            Duration::from_millis(30),
        )
    }

    fn req(target: RawTarget) -> ApplyRequest {
        ApplyRequest {
            table: "t".into(),
            target,
            batch_id_from: 1,
            batch_id_to: 2,
            epoch_filter: None,
            min_serial_exclusive: None,
            job_id: 1,
            key_bucket: None,
        }
    }

    #[tokio::test(start_paused = true)]
    async fn lost_guard_skips_the_live_apply() {
        let lost_before = ops_metrics::write_guard_lost_total();
        let refused_before = ops_metrics::stale_token_total(StaleTokenSite::CdcApply);
        let permit = gate(true).acquire_shared("t", "w").await.unwrap();
        // The first renewal (after ttl / 3) fails and marks the guard lost.
        tokio::time::sleep(Duration::from_millis(30)).await;
        assert!(permit.is_lost());
        let applier = RecordingApplier::default();
        let res = apply_guarded(
            &applier,
            permit.guard(),
            &req(RawTarget::Live),
            Some(&req(RawTarget::Shadow)),
        )
        .await;
        assert!(matches!(res, Err(Error::StaleToken)), "{res:?}");
        assert!(applier.calls.lock().unwrap().is_empty());
        // The renewal failure and the refused apply are counted (process-wide counters).
        assert!(ops_metrics::write_guard_lost_total() > lost_before);
        assert!(ops_metrics::stale_token_total(StaleTokenSite::CdcApply) > refused_before);
        permit.release().await.unwrap();
    }

    #[tokio::test(start_paused = true)]
    async fn guard_lost_during_the_live_apply_skips_the_shadow_apply() {
        let permit = gate(true).acquire_shared("t", "w").await.unwrap();
        assert!(!permit.is_lost());
        let applier = RecordingApplier {
            live_delay: Duration::from_secs(1),
            ..RecordingApplier::default()
        };
        let res = apply_guarded(
            &applier,
            permit.guard(),
            &req(RawTarget::Live),
            Some(&req(RawTarget::Shadow)),
        )
        .await;
        assert!(matches!(res, Err(Error::StaleToken)), "{res:?}");
        assert_eq!(*applier.calls.lock().unwrap(), vec![RawTarget::Live]);
        permit.release().await.unwrap();
    }

    #[tokio::test(start_paused = true)]
    async fn healthy_guard_applies_live_then_shadow() {
        let permit = gate(false).acquire_shared("t", "w").await.unwrap();
        let applier = RecordingApplier {
            live_delay: Duration::from_secs(1),
            ..RecordingApplier::default()
        };
        apply_guarded(
            &applier,
            permit.guard(),
            &req(RawTarget::Live),
            Some(&req(RawTarget::Shadow)),
        )
        .await
        .unwrap();
        assert_eq!(
            *applier.calls.lock().unwrap(),
            vec![RawTarget::Live, RawTarget::Shadow]
        );
        permit.release().await.unwrap();
    }
}
