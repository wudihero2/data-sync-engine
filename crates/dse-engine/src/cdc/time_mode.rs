//! Time-capture path of [`CdcStreamJob`] (`docs/cdc-time-capture.md`): queue tables without a
//! sequence, read by `CDC_CREATED_AT` windows and settled by per-minute counts.
//!
//! Each step:
//! 1. **Probe** (one statement): Oracle's clock and `MAX(CDC_CREATED_AT)`.
//! 2. **Fast path**: plan the next range `(hw, min(now - safety_lag, hw + max_span)]`. If the
//!    probe shows no row above the range start the range is taken as empty without reading.
//!    Otherwise a capped index-only estimate splits it ([`tc::split_range`],
//!    `parallel_split_size` rows per split) and each split is read. Rows are buffered with
//!    their range.
//! 3. **Flush** under the usual trigger (rows / bytes / `max_wait`, AIMD on OOM). Only when
//!    every buffered row is durably in `log` are the buffered ranges applied to the state
//!    ([`tc::on_fast_read`]), so `hw_ts` and the ledger never claim a row that is not in `log`.
//! 4. **Sweep** every `sweep_interval` when nothing is buffered: bucket counts, then
//!    [`tc::on_sweep`]. A bucket with more rows in Oracle is backfilled: Oracle ROWID list minus
//!    the log's `cdc_rowid`s, fetched by ROWID in 16/64/256 bind shapes, written to `log`, then
//!    [`tc::on_backfill`]. Fewer rows in Oracle (rows deleted inside the window) pauses the
//!    table with alert DSE-013; an operator re-baselines with
//!    [`CdcStreamJob::rebaseline_time_capture`].
//! 5. **Apply** `log -> raw` under the shared write gate and save the checkpoint (the state is
//!    part of [`TableCheckpointState`]).
//!
//! `__seq` is [`tc::time_seq`]`(epoch, CDC_CREATED_AT, CDC_SCN, sub-order)`; `serial_id` is 0
//! and `cdc_rowid` carries the queue row's ROWID.
//!
//! **Starting in time mode.** A fresh table (no checkpoint) starts at `db_now - settle_window`.
//! A table whose checkpoint holds serial progress is switched with a *rebaseline*: the epoch is
//! raised by one (time rows then win over every serial row in `raw`) and the capture starts at
//! the serial stream's saved coverage point minus `settle_window`, so every change committed
//! after the serial stream's last complete read is captured again (duplicates in `log` are
//! harmless). A table without a coverage point is refused. Switching back to serial is refused.
use super::*;
use crate::checkpoint::TimeLogIntent;
use crate::payload::TimeCdcView;
use crate::traits::TimeProbe;
use dse_core::time_capture::{self as tc, MAX_SPLITS};

/// Most mismatched buckets backfilled per sweep; the rest wait for the next sweep.
pub const MAX_BACKFILL_BUCKETS_PER_SWEEP: usize = 16;
/// Most ROWIDs listed per bucket from Oracle or the log in one backfill.
pub const BACKFILL_ROWID_LIMIT: usize = crate::traits::DEFAULT_ROWID_RANGE_LIMIT;
/// ROWIDs per fetch call (the largest bind shape).
pub const BACKFILL_FETCH_CHUNK: usize = 256;

/// Keep exact IDs for ambiguous writes, even when they are initially invisible.
/// Refuse new writes if visibility cannot be resolved within this bounded journal.
const MAX_TIME_LOG_INTENTS: usize = 64;

/// One buffered time-mode row: its CDC values plus where its source columns live.
#[derive(Debug, Clone)]
struct TimeRow {
    op: CdcOp,
    /// UTC instant (`__seq`, log `created_at`).
    created_us: i64,
    /// Native coordinate (ranges, buckets; see [`crate::native_time`]).
    native_us: i64,
    scn: Option<u64>,
    rowid: String,
    batch: usize,
    row: usize,
}

#[derive(Debug, Default)]
struct TimeRows {
    batches: Vec<Vec<ArrayRef>>,
    rows: Vec<TimeRow>,
    bytes: u64,
}

impl TimeRows {
    fn is_empty(&self) -> bool {
        self.rows.is_empty()
    }

    fn len(&self) -> usize {
        self.rows.len()
    }

    fn clear(&mut self) {
        *self = Self::default();
    }

    fn append(&mut self, mut range: Self) {
        let base = self.batches.len();
        for row in &mut range.rows {
            row.batch += base;
        }
        self.rows.append(&mut range.rows);
        self.batches.append(&mut range.batches);
        self.bytes = self.bytes.saturating_add(range.bytes);
    }

    /// Add every row of `batch`; each `CDC_CREATED_AT`, in native micros, must satisfy
    /// `in_range`.
    fn absorb(
        &mut self,
        schema: &TableSchema,
        batch: &RecordBatch,
        in_range: impl Fn(i64) -> bool,
    ) -> Result<()> {
        if batch.num_rows() == 0 {
            return Ok(());
        }
        let view = TimeCdcView::new(schema, batch)?;
        let b = self.batches.len();
        let mut decoded = Vec::with_capacity(batch.num_rows());
        for i in 0..batch.num_rows() {
            let created_us = view.created_us(i);
            let native_us = schema.native_created_us(created_us);
            if !in_range(native_us) {
                return Err(Error::Backend(format!(
                    "{}: time CDC row created at {native_us} us (native) is outside the \
                     requested range",
                    schema.table
                )));
            }
            decoded.push(TimeRow {
                op: view.op(i)?,
                created_us,
                native_us,
                scn: view.scn(i)?,
                rowid: view.rowid(i)?.to_string(),
                batch: b,
                row: i,
            });
        }
        let cols = schema.source_columns(batch)?;
        self.bytes = self.bytes.saturating_add(
            cols.iter()
                .map(|c| c.get_array_memory_size() as u64)
                .sum::<u64>(),
        );
        self.batches.push(cols);
        self.rows.append(&mut decoded);
        Ok(())
    }
}

/// How a write of buffered rows ended (errors other than OOM are returned as `Err`).
enum WriteEnd {
    Done { rows: u64, batches: u64 },
    RetryLater,
    Paused,
}

/// Time-capture runtime of one stream.
pub(super) struct TimeRun {
    cfg: tc::TimeCaptureConfig,
    /// `None` only for a fresh table before its first probe.
    pub(super) state: Option<TimeCaptureState>,
    pending: TimeRows,
    /// Fast ranges read but not yet applied to `state` (their rows are in `pending` or
    /// already in `log`), oldest first, with their per-bucket row counts.
    ranges: Vec<((i64, i64), BTreeMap<i64, u64>)>,
    last_probe: Option<TimeProbe>,
    /// Buckets whose ROWID list (Oracle or log) was over [`BACKFILL_ROWID_LIMIT`], with the
    /// Oracle count of that sweep. Listing them again cannot settle them, so a bucket is
    /// listed again only when its count changes (review TC-3; the reconcile is their safety
    /// net). In memory only: a restart lists each such bucket once more.
    over_limit: BTreeMap<i64, u64>,
}

impl TimeRun {
    /// The time runtime for `cfg` from the saved checkpoint, the epoch to use and whether the
    /// checkpoint must be saved (a serial-to-time rebaseline).
    pub(super) fn restore(
        cfg: &CdcStreamConfig,
        saved: &TableCheckpointState,
    ) -> Result<(Option<Box<Self>>, u32, bool)> {
        if !cfg.schema.is_time_mode() {
            if saved.time_capture.is_some() {
                return Err(Error::InvalidInput(format!(
                    "table {} was captured in time mode; switching it back to serial mode is \
                     not supported (rebuild the table with DataInit in serial mode)",
                    cfg.table
                )));
            }
            return Ok((None, saved.epoch, false));
        }
        let tcfg = cfg.time_capture.clone();
        tcfg.validate()?;
        let scn_layout = cfg.schema.scn_seq_layout();
        let (mut state, epoch, mut dirty) = match &saved.time_capture {
            Some(st) => {
                st.validate(&tcfg)?;
                if st.scn_ordered.is_some_and(|was| was != scn_layout) {
                    // The SCN `__seq` layout and the created-at one of one epoch do not
                    // compare (docs/cdc-time-capture.md section 2).
                    return Err(Error::InvalidInput(format!(
                        "table {} was captured {} CDC_SCN; changing scn_column on a running \
                         time-capture table is not supported (its __seq layout would change \
                         within the epoch). Rebuild the table: drop its checkpoint and log, \
                         then DataInit",
                        cfg.table,
                        if scn_layout { "without" } else { "with" }
                    )));
                }
                let mut st = st.clone();
                // Written before `start_micros` existed: derive a safe start once and save it,
                // so the reconcile watermark can start without a rebaseline.
                let derive = st.start_micros.is_none();
                if derive {
                    let start = st.effective_start_micros(&tcfg);
                    tracing::info!(
                        table = %cfg.table,
                        start_micros = start,
                        "time-capture checkpoint has no start; derived hw_ts - settle_window"
                    );
                    st.start_micros = Some(start);
                }
                (Some(st), saved.epoch, derive)
            }
            None if saved.hw > 0 || !saved.holes.is_empty() || saved.last_batch_id > 0 => {
                let coverage = saved.coverage_ms.ok_or_else(|| {
                    Error::InvalidInput(format!(
                        "table {} has serial CDC progress but no coverage point; let the \
                         serial stream catch up once before switching it to time mode",
                        cfg.table
                    ))
                })?;
                // The serial coverage point is a UTC instant; `hw_ts` is native.
                let hw = cfg
                    .schema
                    .native_created_us(coverage.saturating_mul(1000))
                    .saturating_sub(tcfg.settle_micros());
                let epoch = saved.epoch.checked_add(1).ok_or(Error::Overflow)?;
                tracing::info!(
                    table = %cfg.table,
                    epoch,
                    hw_ts_micros = hw,
                    coverage_ms = coverage,
                    "switching CDC from serial to time mode (rebaseline)"
                );
                (Some(TimeCaptureState::new(hw)), epoch, true)
            }
            None => (None, saved.epoch, false),
        };
        if let Some(st) = state.as_mut()
            && st.scn_ordered != Some(scn_layout)
        {
            st.scn_ordered = Some(scn_layout);
            dirty = true;
        }
        if scn_layout && epoch >= 1 << dse_core::seq::SCN_LAYOUT_EPOCH_BITS {
            return Err(Error::InvalidInput(format!(
                "table {}: epoch {epoch} does not fit the 20-bit epoch of the SCN __seq layout",
                cfg.table
            )));
        }
        Ok((
            Some(Box::new(Self {
                cfg: tcfg,
                state,
                pending: TimeRows::default(),
                ranges: Vec::new(),
                last_probe: None,
                over_limit: BTreeMap::new(),
            })),
            epoch,
            dirty,
        ))
    }
}

/// A database clock moving back by more than this between two probes is logged.
const CLOCK_STEP_WARN_MICROS: i64 = 1_000_000;

fn ms_of(d: Duration) -> i64 {
    i64::try_from(d.as_millis()).unwrap_or(i64::MAX)
}

impl CdcStreamJob {
    /// The time-capture state (`None` for serial tables and before the first probe).
    pub fn time_capture_state(&self) -> Option<&TimeCaptureState> {
        self.time.as_ref().and_then(|t| t.state.as_ref())
    }

    /// One time-mode step (see the module docs).
    pub(super) async fn step_time(
        &mut self,
        now: Duration,
        retrying: bool,
        skip_checkpoint_save: bool,
    ) -> Result<CdcStepOutcome> {
        let mut run = self.time.take().expect("time mode");
        let res = self.step_time_inner(&mut run, now, retrying).await;
        self.report_time_metrics(&run);
        self.time = Some(run);
        let mut outcome = res?;
        if !skip_checkpoint_save
            && self.checkpoint_dirty
            && (now.saturating_sub(self.last_checkpoint_at) >= self.cfg.checkpoint_interval
                || self.cfg.checkpoint_interval.is_zero())
        {
            self.save_checkpoint_now().await?;
            if let CdcStepOutcome::Processed {
                checkpoint_saved, ..
            } = &mut outcome
            {
                *checkpoint_saved = true;
            }
        }
        Ok(outcome)
    }

    async fn step_time_inner(
        &mut self,
        run: &mut TimeRun,
        now: Duration,
        retrying: bool,
    ) -> Result<CdcStepOutcome> {
        let recovered = if self.rewind_apply_barrier.is_none() {
            let Some(applied) = self.recover_time_log().await? else {
                return Ok(CdcStepOutcome::Idle);
            };
            applied
        } else {
            false
        };
        if run.state.as_ref().is_some_and(|s| s.is_paused()) {
            return Ok(CdcStepOutcome::Paused);
        }
        let now_ms = ms_of(now);
        if !retrying {
            let probe = self.source.time_probe(&self.cfg.table).await?;
            if let Some(prev) = run.last_probe
                && prev.db_now_micros > probe.db_now_micros + CLOCK_STEP_WARN_MICROS
            {
                // The sweep recovers rows stamped below `hw_ts`, but without `CDC_SCN` two
                // changes of one key straddling the step can be ordered wrongly.
                tracing::warn!(
                    table = %self.cfg.table,
                    step_back_ms = (prev.db_now_micros - probe.db_now_micros) / 1000,
                    scn_ordered = self.cfg.schema.cdc.scn.is_some(),
                    "database clock stepped back (time capture; an NTP step, or the DST fall-back of a TZ-naive created-at)"
                );
            }
            run.last_probe = Some(probe);
            let tz_naive = self.cfg.schema.created_at_tz.is_some();
            if let Some(st) = run.state.as_mut()
                && tc::check_clock_step(st, probe.db_now_micros, &run.cfg, tz_naive)
            {
                // Nothing buffered is applied: the ranges read so far stay unapplied and are
                // read again after the re-baseline.
                run.pending.clear();
                run.ranges.clear();
                self.checkpoint_dirty = true;
                let reason = st.paused_reason.clone().expect("just paused");
                self.alert_clock_step(&reason).await;
                return Ok(CdcStepOutcome::Paused);
            }
            if run.state.is_none() {
                let hw = probe.db_now_micros.saturating_sub(run.cfg.settle_micros());
                let mut st = TimeCaptureState::new(hw);
                st.scn_ordered = Some(self.cfg.schema.scn_seq_layout());
                run.state = Some(st);
                self.checkpoint_dirty = true;
            }
            self.time_read(run, probe).await?;
        }

        let mut rows_logged = 0u64;
        let mut batches_written = 0u64;
        if !run.pending.is_empty() {
            let mut trigger = self.cfg.trigger.clone();
            trigger.max_wait = trigger.max_wait.max(self.log_sink.flush_interval_hint());
            let n = run.pending.len() as u64;
            let ready = retrying
                || trigger.ready(n, run.pending.bytes, now.saturating_sub(self.last_flush_at))
                || n >= self.aimd.size();
            if !ready {
                return Ok(CdcStepOutcome::Idle);
            }
            match self
                .write_time_rows(
                    &mut run.pending,
                    run.state.as_ref().expect("initialized"),
                    "fast",
                    now,
                )
                .await?
            {
                WriteEnd::Done { rows, batches } => {
                    rows_logged += rows;
                    batches_written += batches;
                    self.last_flush_at = now;
                }
                WriteEnd::RetryLater => return Ok(CdcStepOutcome::RetryingOnOom),
                WriteEnd::Paused => return Ok(CdcStepOutcome::PausedOnOom),
            }
        }

        // Every buffered row is in `log`: the ranges can now move `hw_ts`.
        let state = run.state.as_mut().expect("initialized above");
        for (range, counts) in run.ranges.drain(..) {
            tc::on_fast_read(state, &run.cfg, range, &counts)?;
            self.checkpoint_dirty = true;
        }

        // A repair queued by the reconcile (settled rows missing from `log`).
        if !retrying && state.repair.is_some() {
            match self.time_repair(run, now).await? {
                WriteEnd::Done { rows, batches } => {
                    rows_logged += rows;
                    batches_written += batches;
                }
                WriteEnd::RetryLater => return Ok(CdcStepOutcome::RetryingOnOom),
                WriteEnd::Paused => return Ok(CdcStepOutcome::PausedOnOom),
            }
        }
        let state = run.state.as_mut().expect("initialized above");

        if !retrying
            && let Some(probe) = run.last_probe
            && tc::sweep_due(state, now_ms, &run.cfg)
        {
            let (r, b) = self.time_sweep(run, probe.db_now_micros, now).await?;
            rows_logged += r;
            batches_written += b;
        }

        // After a SwitchSource the new epoch re-reads one settle window; its barrier (native
        // micros) holds applies until `hw_ts` reaches the switch point, so the window lands in
        // raw without a transient regression to an older value.
        let hw_now = run.state.as_ref().map_or(i64::MIN, |s| s.hw_ts_micros);
        let barrier_reached = self
            .rewind_apply_barrier
            .is_some_and(|target| hw_now >= i64::try_from(target).unwrap_or(i64::MAX));
        let applied_to_raw = self.apply_after_barrier(barrier_reached).await? | recovered;
        if batches_written == 0 && !applied_to_raw {
            // Still a full `max_span` behind (an empty span was read, more follow): this is
            // catch-up, not a quiet table. `Idle` would make the stream loop back off
            // (200 ms doubling to 5 s, then the grouped probe), one span per sleep. The burst
            // is bounded: at most `gap / max_span` steps of one probe plus one capped estimate.
            if !retrying && run.pending.is_empty() && run.catching_up() {
                return Ok(CdcStepOutcome::Processed {
                    rows_logged: 0,
                    batches_written: 0,
                    applied_to_raw: false,
                    checkpoint_saved: false,
                });
            }
            return Ok(CdcStepOutcome::Idle);
        }
        Ok(CdcStepOutcome::Processed {
            rows_logged,
            batches_written,
            applied_to_raw,
            checkpoint_saved: false,
        })
    }

    /// Plan the next fast range after the buffered ones and read it into `run.pending`.
    async fn time_read(&mut self, run: &mut TimeRun, probe: TimeProbe) -> Result<()> {
        let state = run.state.as_ref().expect("initialized");
        let from = run.ranges.last().map_or(state.hw_ts_micros, |(r, _)| r.1);
        let Some((lo, mut hi)) =
            tc::next_fast_range(&TimeCaptureState::new(from), probe.db_now_micros, &run.cfg)
        else {
            return Ok(());
        };
        let mut counts = BTreeMap::new();
        if probe.max_created_micros.is_none_or(|m| m <= lo) {
            // No row above `lo` existed when the probe ran, so everything up to the safety
            // lag is empty: take it in one range without reading (a fresh table or a quiet
            // one catches up in one step). A row committed since the probe with
            // `CDC_CREATED_AT <= hi` is found by the sweep, like any late commit.
            hi = hi.max(
                probe
                    .db_now_micros
                    .saturating_sub(i64::try_from(run.cfg.safety_lag.as_micros()).unwrap_or(0)),
            );
        } else {
            let per = self.cfg.parallel_split_size.max(1);
            let cap = per.saturating_mul(MAX_SPLITS as u64);
            let table = self.cfg.table.clone();
            let est = self.source.estimate_time_range(&table, lo, hi, cap).await?;
            if est > 0 {
                let schema = Arc::clone(&self.cfg.schema);
                let mut range = TimeRows::default();
                for (a, b) in tc::split_range(lo, hi, est, per) {
                    for batch in self.source.read_time_range(&table, a, b).await? {
                        range.absorb(&schema, &batch, |c| c > a && c <= b)?;
                    }
                }
                for r in &range.rows {
                    *counts
                        .entry(tc::bucket_of(r.native_us, &run.cfg))
                        .or_insert(0u64) += 1;
                }
                run.pending.append(range);
            }
        }
        run.ranges.push(((lo, hi), counts));
        Ok(())
    }

    /// Settle scan (see the module docs). Returns rows and batches written by backfills.
    async fn time_sweep(
        &mut self,
        run: &mut TimeRun,
        db_now: i64,
        now: Duration,
    ) -> Result<(u64, u64)> {
        let now_ms = ms_of(now);
        let state = run.state.as_mut().expect("initialized");
        let Some(window) = tc::sweep_window(state, db_now, &run.cfg) else {
            state.last_sweep_ms = Some(now_ms);
            self.checkpoint_dirty = true;
            return Ok((0, 0));
        };
        let counts = self
            .source
            .time_bucket_counts(&self.cfg.table, window.lo_exclusive, window.hi_inclusive)
            .await?;
        let out = tc::on_sweep(state, &run.cfg, &window, now_ms, &counts)?;
        self.checkpoint_dirty = true;
        if let Some(reason) = state.paused_reason.clone() {
            self.alert_rows_deleted(&reason, &out.deleted_buckets).await;
            return Ok((0, 0));
        }
        let (mut rows, mut batches) = (0, 0);
        let first = window.first_bucket();
        run.over_limit.retain(|&b, _| b >= first);
        let todo: Vec<(i64, u64)> = out
            .mismatched_buckets
            .iter()
            .filter(|&&(b, oracle, _)| run.over_limit.get(&b) != Some(&oracle))
            .map(|&(b, oracle, _)| (b, oracle))
            .take(MAX_BACKFILL_BUCKETS_PER_SWEEP)
            .collect();
        for (bucket, oracle) in todo {
            match self.time_backfill(run, bucket, oracle, now).await? {
                Some((r, b)) => {
                    rows += r;
                    batches += b;
                }
                None => break,
            }
        }
        Ok((rows, batches))
    }

    /// Fetch the queue rows of `bucket` that are missing from `log` and write them. `None`
    /// when a write has to wait (OOM backoff or pause); the bucket is retried by the next
    /// sweep.
    async fn time_backfill(
        &mut self,
        run: &mut TimeRun,
        bucket: i64,
        oracle_count: u64,
        now: Duration,
    ) -> Result<Option<(u64, u64)>> {
        let table = self.cfg.table.clone();
        let (lo, hi) = (bucket - 1, bucket + run.cfg.bucket_micros() - 1);
        let page = self
            .source
            .time_rowids(&table, lo, hi, BACKFILL_ROWID_LIMIT)
            .await?;
        if page.truncated {
            tracing::warn!(
                table = %table,
                bucket,
                limit = BACKFILL_ROWID_LIMIT,
                "time-capture bucket holds more ROWIDs than the backfill limit; left unsettled \
                 (listed again when its count changes)"
            );
            run.over_limit.insert(bucket, oracle_count);
            return Ok(Some((0, 0)));
        }
        // `log.created_at` holds the reader's UTC instants; map the native bucket bounds onto
        // them (monotonic, see `native_time`).
        let tz = self.cfg.schema.created_at_tz;
        let (ulo, uhi) = (
            crate::native_time::native_bound_to_utc(tz, lo),
            crate::native_time::native_bound_to_utc(tz, hi),
        );
        let logged = match self
            .log_sink
            .log_rowids_in_range(&table, self.epoch, ulo, uhi, BACKFILL_ROWID_LIMIT)
            .await
        {
            Ok(v) => v,
            Err(e) if crate::traits::is_rowid_range_truncated(&e) => {
                tracing::warn!(table = %table, bucket, "log ROWID list over the backfill limit");
                run.over_limit.insert(bucket, oracle_count);
                return Ok(Some((0, 0)));
            }
            Err(e) => return Err(e),
        };
        let missing = tc::missing_rowids(&page.rowids, &logged);
        let schema = Arc::clone(&self.cfg.schema);
        let mut rows = TimeRows::default();
        for chunk in missing.chunks(BACKFILL_FETCH_CHUNK) {
            for batch in self.source.read_time_rowids(&table, chunk).await? {
                rows.absorb(&schema, &batch, |c| c > lo && c <= hi)?;
            }
        }
        let fetched = rows.len() as u64;
        let mut written = (0, 0);
        if fetched > 0 {
            match self
                .write_time_rows(
                    &mut rows,
                    run.state.as_ref().expect("initialized"),
                    "backfill",
                    now,
                )
                .await?
            {
                WriteEnd::Done { rows, batches } => written = (rows, batches),
                WriteEnd::RetryLater | WriteEnd::Paused => return Ok(None),
            }
        }
        run.over_limit.remove(&bucket);
        let state = run.state.as_mut().expect("initialized");
        tc::on_backfill(state, &run.cfg, bucket, logged.len() as u64, fetched)?;
        self.checkpoint_dirty = true;
        tracing::info!(
            table = %table,
            bucket,
            fetched,
            "time-capture backfill wrote late-committed rows"
        );
        Ok(Some(written))
    }

    /// Fetch the queued repair ROWIDs (chunks of [`BACKFILL_FETCH_CHUNK`], fixed 16/64/256
    /// bind shapes) and write them to `log` like any other rows (write gate, fencing, AIMD);
    /// the apply that follows moves them to `raw`. The repair is cleared, with its counts in
    /// `last_repair`, only once every row is in `log`; until the checkpoint is saved a crash
    /// repeats it, which only duplicates `log` rows (harmless: `cdc_rowid` is counted
    /// distinct, `raw` keeps the highest `__seq`).
    async fn time_repair(&mut self, run: &mut TimeRun, now: Duration) -> Result<WriteEnd> {
        let table = self.cfg.table.clone();
        let repair = run
            .state
            .as_ref()
            .and_then(|s| s.repair.clone())
            .expect("checked by the caller");
        let schema = Arc::clone(&self.cfg.schema);
        let mut rows = TimeRows::default();
        for chunk in repair.rowids.chunks(BACKFILL_FETCH_CHUNK) {
            for batch in self.source.read_time_rowids(&table, chunk).await? {
                rows.absorb(&schema, &batch, |_| true)?;
            }
        }
        let fetched = rows.len() as u64;
        let (mut written, mut batches) = (0, 0);
        if fetched > 0 {
            match self
                .write_time_rows(
                    &mut rows,
                    run.state.as_ref().expect("initialized"),
                    "repair",
                    now,
                )
                .await?
            {
                WriteEnd::Done { rows, batches: b } => {
                    written = rows;
                    batches = b;
                }
                other => return Ok(other),
            }
        }
        let state = run.state.as_mut().expect("initialized");
        state.repair = None;
        state.last_repair = Some(tc::TimeRepairDone {
            id: repair.id,
            requested: repair.rowids.len() as u64,
            fetched,
            written,
        });
        self.checkpoint_dirty = true;
        tracing::info!(
            table = %table,
            repair_id = repair.id,
            requested = repair.rowids.len(),
            fetched,
            written,
            "time-mode reconcile repair wrote missing rows to the log"
        );
        Ok(WriteEnd::Done {
            rows: written,
            batches,
        })
    }

    /// Write `rows` to `log` in AIMD-sized batches. Written rows are removed from `rows`; on an
    /// OOM backoff, pause or error the rest stay for the next attempt.
    async fn write_time_rows(
        &mut self,
        rows: &mut TimeRows,
        state: &TimeCaptureState,
        kind: &str,
        now: Duration,
    ) -> Result<WriteEnd> {
        self.order_time_rows(rows, now).await?;
        self.shrink_on_memory_pressure();
        let now_ms = u64::try_from(now.as_millis()).unwrap_or(u64::MAX);
        let (mut written, mut batches, mut offset) = (0u64, 0u64, 0usize);
        while offset < rows.rows.len() {
            let target = usize::try_from(self.aimd.size())
                .unwrap_or(usize::MAX)
                .max(1);
            let end = offset.saturating_add(target).min(rows.rows.len());
            if self.time_log_journal.pending.len() >= MAX_TIME_LOG_INTENTS {
                rows.rows.drain(..offset);
                return Err(Error::Backend(format!(
                    "{}: time CDC log journal is full of unresolved writes",
                    self.cfg.table
                )));
            }
            let batch_id = self.snowflake.next_above(
                now_ms,
                self.last_batch_id
                    .max(self.time_log_journal.allocated_through),
            )?;
            self.attempt_counter += 1;
            let label = format!(
                "{}_{kind}_{}_{}",
                self.cfg.table, batch_id, self.attempt_counter
            );
            let log_batch = self.build_time_log_batch(
                &rows.batches,
                &rows.rows[offset..end],
                batch_id,
                label,
                now_ms,
            )?;
            self.time_log_journal.allocated_through = batch_id;
            self.time_log_journal.pending.insert(
                batch_id,
                TimeLogIntent {
                    expected_rows: log_batch.num_rows() as u64,
                    applied_rows: 0,
                },
            );
            // Keep capture position at the last complete range. Even if the write loses its
            // acknowledgement, the next owner knows the exact batch it may apply.
            if let Err(e) = self.save_checkpoint_with_time(Some(state.clone())).await {
                self.time_log_journal.pending.remove(&batch_id);
                rows.rows.drain(..offset);
                return Err(e);
            }
            self.check_owner()?;
            let result = self.log_sink.write_log(&log_batch).await;
            self.check_owner()?;
            match result {
                Ok(receipt) => {
                    self.time_log_journal.pending.remove(&batch_id);
                    self.aimd.success();
                    self.log_write_succeeded = true;
                    self.note_logged(batch_id, receipt.rows_written);
                    self.checkpoint_dirty = true;
                    written += receipt.rows_written;
                    batches += 1;
                    offset = end;
                }
                Err(err) if is_oom_error(&err) => match self.aimd_oom() {
                    OomAction::Retry => continue,
                    OomAction::RetryAfter(delay) => {
                        rows.rows.drain(..offset);
                        self.aimd_retry_at = Some(self.clock.now().saturating_add(delay));
                        return Ok(WriteEnd::RetryLater);
                    }
                    OomAction::PauseTable => {
                        rows.rows.drain(..offset);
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
                        return Ok(WriteEnd::Paused);
                    }
                },
                Err(err) => {
                    rows.rows.drain(..offset);
                    return Err(err);
                }
            }
        }
        rows.clear();
        Ok(WriteEnd::Done {
            rows: written,
            batches,
        })
    }

    /// Recover only IDs allocated by this stream. An ambiguous write can publish in
    /// pieces, so remember how much was visible at the last apply and check again
    /// until the complete batch has appeared.
    async fn recover_time_log(&mut self) -> Result<Option<bool>> {
        let mut applied = false;
        for (batch_id, intent) in self.time_log_journal.pending.clone() {
            let req = ApplyRequest {
                table: self.cfg.table.clone(),
                target: RawTarget::Live,
                batch_id_from: batch_id,
                batch_id_to: batch_id,
                epoch_filter: Some(self.epoch),
                min_serial_exclusive: None,
                job_id: self.cfg.job_id,
                key_bucket: None,
            };
            let visible = match self.raw_applier.count_log_rows(&req).await? {
                Some(rows) => rows,
                None => {
                    self.log_sink
                        .log_range_stats(&req.table, batch_id - 1, batch_id, self.epoch)
                        .await?
                        .rows
                }
            };
            if visible <= intent.applied_rows {
                continue;
            }
            let Some(permit) = self
                .write_gate
                .try_acquire_shared(&self.cfg.table, &self.cfg.worker_id)
                .await?
            else {
                return Ok(None);
            };
            let res = apply_cap::apply_range_capped(
                self.raw_applier.as_ref(),
                &req,
                self.cfg.apply_max_rows,
                || std::future::ready(self.check_owner().and_then(|()| permit.guard().check())),
            )
            .await;
            let _ = permit.release().await;
            res?;
            if visible >= intent.expected_rows {
                self.time_log_journal.pending.remove(&batch_id);
                if self.applied_batch_id == self.last_batch_id && batch_id > self.last_batch_id {
                    // There is no acknowledged backlog to skip. Other ambiguous IDs
                    // remain independently tracked, even below this frontier.
                    self.last_batch_id = batch_id;
                    self.applied_batch_id = batch_id;
                }
            } else {
                self.time_log_journal.pending.insert(
                    batch_id,
                    TimeLogIntent {
                        applied_rows: visible,
                        ..intent
                    },
                );
            }
            self.checkpoint_dirty = true;
            applied = true;
        }
        Ok(Some(applied))
    }

    /// Sort `rows` by `(__seq, ROWID)` before they get their batch and log ids (review TC-2 c).
    /// The apply breaks a `__seq` tie by batch and log id, which then follow the ROWID instead
    /// of Oracle's read order (the reads have no `ORDER BY`), so a tie resolves the same way on
    /// every read. Rows of one key sharing a `__seq` (different ROWIDs) are counted in
    /// `dse_cdc_time_seq_ties_total` and alerted as DSE-015 (at most once per hour).
    async fn order_time_rows(&mut self, rows: &mut TimeRows, now: Duration) -> Result<()> {
        let mut keyed = Vec::with_capacity(rows.rows.len());
        for r in &rows.rows {
            let seq = tc::time_seq(self.epoch, r.created_us, r.scn, r.op.seq_sub_order())?;
            keyed.push((seq, r));
        }
        keyed.sort_by(|a, b| a.0.cmp(&b.0).then_with(|| a.1.rowid.cmp(&b.1.rowid)));
        let key_idx = self.cfg.schema.key_indices();
        let key_of = |r: &TimeRow| -> Result<Vec<crate::row::Datum>> {
            key_idx
                .iter()
                .map(|&k| crate::row::datum_at(rows.batches[r.batch][k].as_ref(), r.row))
                .collect()
        };
        let mut ties = 0u64;
        let mut example = None;
        let mut i = 0;
        while i < keyed.len() {
            let mut j = i + 1;
            while j < keyed.len() && keyed[j].0 == keyed[i].0 {
                j += 1;
            }
            if j - i > 1 {
                // One `__seq`, several rows: compare their keys (rare, so computed only here).
                let mut seen: Vec<(Vec<crate::row::Datum>, &str)> = Vec::new();
                for (_, r) in &keyed[i..j] {
                    let k = key_of(r)?;
                    if seen.iter().any(|(sk, rid)| *sk == k && *rid != r.rowid) {
                        ties += 1;
                        example.get_or_insert_with(|| (keyed[i].0, r.rowid.clone()));
                    }
                    seen.push((k, r.rowid.as_str()));
                }
            }
            i = j;
        }
        rows.rows = keyed.into_iter().map(|(_, r)| r.clone()).collect();
        if ties > 0 {
            ops_metrics::record_time_seq_ties(&self.cfg.table, ties);
            let (seq, rowid) = example.expect("set with ties");
            tracing::warn!(
                table = %self.cfg.table,
                ties,
                seq = %seq,
                rowid = %rowid,
                "time-capture rows of one key share a __seq; tie broken by ROWID"
            );
            let due = self
                .time_tie_alerted_at
                .is_none_or(|at| now < at || now - at >= Duration::from_secs(3600));
            if due {
                self.time_tie_alerted_at = Some(now);
                let _ = self
                    .notifier
                    .alert(
                        dse_core::alert::EngineAlert::TimeCaptureSeqTie,
                        &self.cfg.table,
                        &format!("time capture __seq tie: {}", self.cfg.table),
                        &format!(
                            "Table '{}' on {}: {ties} log row(s) of one key share their __seq \
                             with another row of the same batch (first: __seq {seq}, ROWID \
                             {rowid}), so their order is unknown. The tie was broken by the \
                             queue ROWID (deterministic, not necessarily the transaction \
                             order). Use a TIMESTAMP(6) created-at column or add CDC_SCN. \
                             Further ties are counted in dse_cdc_time_seq_ties_total; this \
                             alert repeats at most hourly.",
                            self.cfg.table,
                            self.source.source_name(),
                        ),
                    )
                    .await;
            }
        }
        Ok(())
    }

    fn build_time_log_batch(
        &mut self,
        batches: &[Vec<ArrayRef>],
        rows: &[TimeRow],
        batch_id: u64,
        label: String,
        now_ms: u64,
    ) -> Result<LogBatch> {
        let indices: Vec<(usize, usize)> = rows.iter().map(|r| (r.batch, r.row)).collect();
        let source = gather(batches, &indices)?;
        let mut seqs = Vec::with_capacity(rows.len());
        let mut log_ids = Vec::with_capacity(rows.len());
        for r in rows {
            seqs.push(tc::time_seq(
                self.epoch,
                r.created_us,
                r.scn,
                r.op.seq_sub_order(),
            )?);
            log_ids.push(self.snowflake.next(now_ms)?);
        }
        let serial_ids = vec![0u64; rows.len()];
        let ops: Vec<CdcOp> = rows.iter().map(|r| r.op).collect();
        let created_us: Vec<i64> = rows.iter().map(|r| r.created_us).collect();
        let rowids: Vec<Option<String>> = rows.iter().map(|r| Some(r.rowid.clone())).collect();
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
                split_id: None,
                job_id: self.cfg.job_id,
                worker: &self.cfg.worker_id,
                label: &label,
                extracted_at_us: i64::try_from(now_ms)
                    .unwrap_or(i64::MAX / 1000)
                    .saturating_mul(1000),
                cdc_rowids: Some(&rowids),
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

    async fn alert_rows_deleted(&self, reason: &tc::PauseReason, deleted: &[(i64, u64, u64)]) {
        let &tc::PauseReason::RowsDeleted {
            bucket,
            oracle,
            ledger,
        } = reason
        else {
            return self.alert_clock_step(reason).await;
        };
        tracing::error!(
            table = %self.cfg.table,
            bucket,
            oracle,
            ledger,
            "time capture paused: queue rows were deleted inside the settle window"
        );
        let _ = self
            .notifier
            .alert(
                dse_core::alert::EngineAlert::TimeCaptureRowsDeleted,
                &self.cfg.table,
                &format!("time capture rows deleted: {}", self.cfg.table),
                &format!(
                    "Table '{}' on {}: the CDC queue table has fewer rows than were shipped in \
                     {} bucket(s) inside the settle window (first: bucket starting at {} us, \
                     Oracle {} rows, shipped {}). Rows were deleted or moved (MOVE/SHRINK \
                     changes ROWIDs). Time capture is paused and will not settle these buckets; \
                     investigate, then re-baseline the table.",
                    self.cfg.table,
                    self.source.source_name(),
                    deleted.len().max(1),
                    bucket,
                    oracle,
                    ledger
                ),
            )
            .await;
    }

    /// DSE-014 (review TC-4): the database clock is far below `hw_ts`.
    async fn alert_clock_step(&self, reason: &tc::PauseReason) {
        let &tc::PauseReason::ClockSteppedBack {
            hw_ts_micros,
            db_now_micros,
        } = reason
        else {
            return;
        };
        tracing::error!(
            table = %self.cfg.table,
            hw_ts_micros,
            db_now_micros,
            "time capture paused: the database clock is far below hw_ts"
        );
        let _ = self
            .notifier
            .alert(
                dse_core::alert::EngineAlert::TimeCaptureClockStep,
                &self.cfg.table,
                &format!("time capture clock stepped back: {}", self.cfg.table),
                &format!(
                    "Table '{}' on {}: the database clock ({} us, native) is {} s below the \
                     capture high watermark hw_ts ({} us). The clock was probably stepped \
                     forward and corrected, so hw_ts ran ahead: rows stamped now would fall \
                     below the settle sweep and only the daily reconcile would find them. \
                     Time capture is paused; check the database clock, then re-baseline the \
                     table (capture restarts one settle window before the clock seen here).",
                    self.cfg.table,
                    self.source.source_name(),
                    db_now_micros,
                    (hw_ts_micros - db_now_micros) / 1_000_000,
                    hw_ts_micros
                ),
            )
            .await;
    }

    fn report_time_metrics(&self, run: &TimeRun) {
        let Some(state) = &run.state else {
            return;
        };
        let lag = run
            .last_probe
            .and_then(|p| p.max_created_micros)
            .map_or(0.0, |m| {
                m.saturating_sub(state.hw_ts_micros).max(0) as f64 / 1e6
            });
        ops_metrics::set_time_capture(
            &self.cfg.table,
            lag,
            state.ledger.len() as u64,
            state.is_paused(),
        );
    }

    /// Operator action after a DSE-013 pause (or after a `MOVE` / `SHRINK` of the queue table):
    /// take Oracle's current bucket counts inside the settle window as the ledger, clear the
    /// pause and save the checkpoint. Rows already in `log` stay there. Returns `false` for a
    /// serial table.
    pub async fn rebaseline_time_capture(&mut self) -> Result<bool> {
        let Some(mut run) = self.time.take() else {
            return Ok(false);
        };
        let res = async {
            let probe = self.source.time_probe(&self.cfg.table).await?;
            if let Some(prev) = run.last_probe
                && prev.db_now_micros > probe.db_now_micros + CLOCK_STEP_WARN_MICROS
            {
                // The sweep recovers rows stamped below `hw_ts`, but without `CDC_SCN` two
                // changes of one key straddling the step can be ordered wrongly.
                tracing::warn!(
                    table = %self.cfg.table,
                    step_back_ms = (prev.db_now_micros - probe.db_now_micros) / 1000,
                    scn_ordered = self.cfg.schema.cdc.scn.is_some(),
                    "database clock stepped back (time capture; an NTP step, or the DST fall-back of a TZ-naive created-at)"
                );
            }
            run.last_probe = Some(probe);
            let Some(state) = run.state.as_mut() else {
                return Ok(());
            };
            if tc::reset_after_clock_step(state, &run.cfg) {
                // A fresh capture from one settle window before the clock seen at the pause:
                // the empty ledger makes the sweeps compare and backfill that window by ROWID.
                tracing::info!(
                    table = %self.cfg.table,
                    hw_ts_micros = state.hw_ts_micros,
                    "time capture re-baselined after a clock step"
                );
                run.pending.clear();
                run.ranges.clear();
                return Ok(());
            }
            match tc::sweep_window(state, probe.db_now_micros, &run.cfg) {
                Some(w) => {
                    let counts = self
                        .source
                        .time_bucket_counts(&self.cfg.table, w.lo_exclusive, w.hi_inclusive)
                        .await?;
                    tc::rebaseline(state, &run.cfg, &w, &counts)?;
                }
                None => state.paused_reason = None,
            }
            Ok::<(), Error>(())
        }
        .await;
        self.report_time_metrics(&run);
        self.time = Some(run);
        res?;
        self.checkpoint_dirty = true;
        self.save_checkpoint_now().await?;
        Ok(true)
    }
}

impl TimeRun {
    /// The grouped-probe position, `None` while the stream must keep stepping on its own.
    pub(super) fn probe_position(&self) -> Option<crate::traits::ProbePosition> {
        let state = self.state.as_ref()?;
        if state.is_paused() || !self.pending.is_empty() || !self.ranges.is_empty() {
            return None;
        }
        Some(crate::traits::ProbePosition::Time {
            hw_ts_micros: state.hw_ts_micros,
        })
    }

    /// Whether a full `max_span` is still unread behind the last probe's clock (minus the
    /// safety lag): the next step reads a capped span, so the stream must not sleep.
    fn catching_up(&self) -> bool {
        let (Some(state), Some(probe)) = (self.state.as_ref(), self.last_probe) else {
            return false;
        };
        let span = i64::try_from(self.cfg.max_span.as_micros()).unwrap_or(i64::MAX);
        tc::next_fast_range(state, probe.db_now_micros, &self.cfg)
            .is_some_and(|(lo, hi)| hi.saturating_sub(lo) >= span)
    }

    /// Time until the next sweep is due (`ZERO` when due), `None` before the first probe.
    pub(super) fn sweep_due_in(&self, now_ms: i64) -> Option<Duration> {
        let state = self.state.as_ref()?;
        if tc::sweep_due(state, now_ms, &self.cfg) {
            return Some(Duration::ZERO);
        }
        let last = state.last_sweep_ms?;
        let interval = ms_of(self.cfg.sweep_interval);
        let remaining = last.saturating_add(interval).saturating_sub(now_ms);
        Some(Duration::from_millis(u64::try_from(remaining).unwrap_or(0)))
    }
}
