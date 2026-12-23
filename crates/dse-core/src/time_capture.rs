//! CDC time capture without a sequence (`docs/cdc-time-capture.md`): pure planning and
//! bookkeeping, no I/O.
//!
//! A queue row is identified by its `ROWID` and ordered by `CDC_CREATED_AT` (or `CDC_SCN`).
//! Each table keeps a [`TimeCaptureState`] in its checkpoint:
//!
//! * `hw_ts_micros`: the fast path has read every row committed at read time with
//!   `CDC_CREATED_AT <= hw`.
//! * `ledger`: per time bucket inside the settle window, the number of distinct rows shipped
//!   to the log. A periodic index-only `COUNT(*)` per bucket (the sweep) is compared with it:
//!   more in Oracle means a late commit (fetch the missing ROWIDs), fewer means rows were
//!   deleted inside the window (pause and alert, never settle).
//!
//! Buckets are `[start, start + bucket)` with `start` a multiple of the bucket size in the
//! column's **native coordinate space** (UTC microseconds for `TIMESTAMP WITH [LOCAL] TIME ZONE`,
//! or native source-local wall-clock microseconds for TZ-naive `TIMESTAMP` / `DATE`, matching
//! `dse-source-oracle` and `dse-reconcile::time_mode`). Every time range here is
//! `(lo_exclusive, hi_inclusive]` in those same microseconds.
//!
//! The functions expect a config that passed [`TimeCaptureConfig::validate`].
//!
//! ## Differences from the design text, and why
//!
//! * The sweep upper bound is the end of the last *complete* bucket at or below `hw`, not
//!   `hw` itself. The bucket that contains `hw` still receives fast-path rows; comparing it
//!   would race with concurrent fast reads. It is swept once `hw` moves past its end.
//! * [`on_backfill`] sets the bucket to the number of distinct ROWIDs now in the log
//!   (`doris_distinct_before + rows_added`) instead of adding to the old value. If the engine
//!   crashed after writing a backfill but before the checkpoint, the restored ledger is low,
//!   the diff then finds nothing missing, and an additive update would never catch up.
//!
//! ## Bound
//!
//! Every ledger key lies in `(hw - settle_window, hw]` and is aligned, so the ledger never
//! holds more than `settle_window / bucket` entries ([`TimeCaptureConfig::max_ledger_entries`]).
//!
//! ## Tolerated commit lateness
//!
//! A row is guaranteed to be picked up when it commits no later than
//! [`TimeCaptureConfig::max_commit_lateness`] after its `CDC_CREATED_AT` (minus any engine
//! outage and backwards clock step). Later rows are left to the daily reconcile.
use crate::{Error, Result, seq};
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet};
use std::time::Duration;

/// How a CDC table is captured. `Serial` (the default, so old configs keep working) reads by
/// `SERIAL_ID` with the hole tracker in [`crate::cdc_holes`]; `Time` uses this module.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Default, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum CdcCaptureMode {
    #[default]
    Serial,
    Time,
}

/// Upper bound on `settle_window / bucket`, checked by [`TimeCaptureConfig::validate`].
pub const MAX_LEDGER_ENTRIES: usize = 100_000;
/// Most parallel splits [`split_range`] returns for one fast range.
pub const MAX_SPLITS: usize = 64;
/// Fixed `ROWID IN (...)` list sizes for backfill reads. Same shapes as
/// `dse_source_oracle::sql::IN_BIND_BUCKETS`; that crate's `padded_batches` needs `Copy`
/// values and lives above dse-core, so [`rowid_bind_chunks`] is the `Clone` version for
/// ROWID strings. Note: `padded_batches` could later delegate here.
pub const ROWID_BIND_BUCKETS: &[usize] = &[16, 64, 256];
const DAY_MICROS: i64 = 86_400_000_000;
/// The Oracle reader groups the sweep counts by `TRUNC(..., 'MI')`, so the bucket is fixed.
pub const TIME_CAPTURE_BUCKET: Duration = Duration::from_secs(60);

/// Per-table capture settings as stored in the table config (ConfigStore, API, worker YAML).
/// Absent knobs take the [`TimeCaptureConfig`] defaults; the knobs are ignored in serial mode.
/// The bucket is not configurable ([`TIME_CAPTURE_BUCKET`]).
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct CdcCaptureSpec {
    #[serde(default)]
    pub mode: CdcCaptureMode,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub settle_window_secs: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub sweep_interval_secs: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub safety_lag_ms: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_span_secs: Option<u64>,
    /// Optional queue-table SCN column (e.g. `CDC_SCN`); when set, rows are ordered by SCN
    /// instead of the created-at time (robust to RAC clock skew and clock steps).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub scn_column: Option<String>,
}

impl CdcCaptureSpec {
    /// Time mode with the default knobs.
    pub fn time() -> Self {
        Self {
            mode: CdcCaptureMode::Time,
            ..Self::default()
        }
    }

    pub fn is_default(&self) -> bool {
        self == &Self::default()
    }

    /// The validated time-capture config these settings describe.
    pub fn time_config(&self) -> Result<TimeCaptureConfig> {
        let d = TimeCaptureConfig::default();
        let cfg = TimeCaptureConfig {
            bucket: TIME_CAPTURE_BUCKET,
            settle_window: self
                .settle_window_secs
                .map_or(d.settle_window, Duration::from_secs),
            safety_lag: self
                .safety_lag_ms
                .map_or(d.safety_lag, Duration::from_millis),
            max_span: self.max_span_secs.map_or(d.max_span, Duration::from_secs),
            sweep_interval: self
                .sweep_interval_secs
                .map_or(d.sweep_interval, Duration::from_secs),
        };
        cfg.validate()?;
        Ok(cfg)
    }

    /// Validate the knobs (only meaningful in time mode, but always checked so a later switch
    /// to time mode cannot start with a bad config).
    pub fn validate(&self) -> Result<()> {
        if let Some(scn) = &self.scn_column {
            let ok = !scn.is_empty()
                && scn.len() <= 128
                && scn
                    .chars()
                    .all(|c| c.is_ascii_alphanumeric() || c == '_' || c == '$' || c == '#');
            if !ok {
                return Err(Error::InvalidInput(format!(
                    "cdc capture scn_column {scn:?} is not a plain Oracle identifier"
                )));
            }
            if self.mode != CdcCaptureMode::Time {
                return Err(Error::InvalidInput(
                    "cdc capture scn_column needs mode \"time\"".into(),
                ));
            }
        }
        self.time_config().map(|_| ())
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct TimeCaptureConfig {
    /// Ledger bucket width. Must divide a day and the settle window.
    pub bucket: Duration,
    /// How long a bucket is kept and swept (longest transaction plus margin).
    pub settle_window: Duration,
    /// The fast path stops this far behind Oracle's clock.
    pub safety_lag: Duration,
    /// Widest single fast range.
    pub max_span: Duration,
    /// Time between sweeps.
    pub sweep_interval: Duration,
}

impl Default for TimeCaptureConfig {
    fn default() -> Self {
        Self {
            bucket: Duration::from_secs(60),
            settle_window: Duration::from_secs(2 * 3600),
            safety_lag: Duration::from_secs(2),
            max_span: Duration::from_secs(5 * 60),
            sweep_interval: Duration::from_secs(60),
        }
    }
}

fn whole_micros(d: Duration, name: &str) -> Result<i64> {
    if !d.subsec_nanos().is_multiple_of(1000) {
        return Err(Error::InvalidInput(format!(
            "{name} must be a whole number of microseconds"
        )));
    }
    i64::try_from(d.as_micros())
        .ok()
        .filter(|&v| v < DAY_MICROS * 366 * 100)
        .ok_or_else(|| Error::InvalidInput(format!("{name} is too large")))
}

fn micros(d: Duration) -> i64 {
    i64::try_from(d.as_micros()).unwrap_or(i64::MAX)
}

impl TimeCaptureConfig {
    pub fn validate(&self) -> Result<()> {
        let bad = |m: &str| Err(Error::InvalidInput(format!("time capture: {m}")));
        let bucket = whole_micros(self.bucket, "bucket")?;
        let settle = whole_micros(self.settle_window, "settle_window")?;
        let safety = whole_micros(self.safety_lag, "safety_lag")?;
        let span = whole_micros(self.max_span, "max_span")?;
        let sweep = whole_micros(self.sweep_interval, "sweep_interval")?;
        if bucket <= 0 || DAY_MICROS % bucket != 0 {
            return bad("bucket must be positive and divide a day evenly");
        }
        if settle < bucket || settle % bucket != 0 {
            return bad("settle_window must be a positive multiple of bucket");
        }
        if (settle / bucket) as usize > MAX_LEDGER_ENTRIES {
            return bad("settle_window / bucket exceeds MAX_LEDGER_ENTRIES");
        }
        if span <= 0 || span > settle {
            return bad("max_span must be positive and at most settle_window");
        }
        if sweep <= 0 {
            return bad("sweep_interval must be positive");
        }
        if safety >= settle {
            return bad("safety_lag must be shorter than settle_window");
        }
        if settle - bucket - sweep - safety <= 0 {
            return bad(
                "settle_window must exceed bucket + sweep_interval + safety_lag, \
                 or no bucket is swept after a late commit",
            );
        }
        Ok(())
    }
    pub fn bucket_micros(&self) -> i64 {
        micros(self.bucket)
    }
    pub fn settle_micros(&self) -> i64 {
        micros(self.settle_window)
    }
    /// Most entries the ledger can hold: `settle_window / bucket`.
    pub fn max_ledger_entries(&self) -> usize {
        (self.settle_micros() / self.bucket_micros()) as usize
    }
    /// The latest commit (after `CDC_CREATED_AT`) still guaranteed to be swept, assuming
    /// sweeps run on time: a row at the end of a bucket leaves the window `settle - bucket`
    /// later, and the sweep after its commit may come `sweep_interval` later; the commit
    /// must also be visible past the safety lag.
    pub fn max_commit_lateness(&self) -> Duration {
        self.settle_window
            .saturating_sub(self.bucket)
            .saturating_sub(self.sweep_interval)
            .saturating_sub(self.safety_lag)
    }
}

/// Start of the bucket holding `ts` (floor, also for negative values).
pub fn bucket_of(ts_micros: i64, cfg: &TimeCaptureConfig) -> i64 {
    let b = cfg.bucket_micros();
    ts_micros.div_euclid(b) * b
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum PauseReason {
    /// Oracle counted fewer rows than were shipped: queue rows were deleted (or moved, which
    /// changes ROWIDs) inside the settle window. Needs an operator and [`rebaseline`].
    RowsDeleted {
        bucket: i64,
        oracle: u64,
        ledger: u64,
    },
    /// The database clock is far below `hw_ts` (review TC-4: a forward clock step that was
    /// corrected, so `hw_ts` raced ahead): rows stamped now are below the sweep window and only
    /// the reconcile would find them. Alert DSE-014; [`rebaseline`] restarts the capture at
    /// `db_now_micros - settle_window` (both native micros, as detected).
    ClockSteppedBack {
        hw_ts_micros: i64,
        db_now_micros: i64,
    },
}

impl PauseReason {
    /// The alert code of this pause.
    pub fn code(&self) -> &'static str {
        match self {
            Self::RowsDeleted { .. } => "DSE-013",
            Self::ClockSteppedBack { .. } => "DSE-014",
        }
    }

    /// The serde `kind` of this pause (`rows_deleted`, `clock_stepped_back`).
    pub fn kind(&self) -> &'static str {
        match self {
            Self::RowsDeleted { .. } => "rows_deleted",
            Self::ClockSteppedBack { .. } => "clock_stepped_back",
        }
    }
}

/// Alert code of an unrecognised (newer or corrupt) stored pause reason.
pub const UNKNOWN_PAUSE_CODE: &str = "unknown";

/// Code and kind of a stored `paused_reason` JSON value, for displays (DQ position, console,
/// CLI): `None` when not paused (absent or `null`). A reason this build cannot parse keeps its
/// `kind` string when it has one, with code [`UNKNOWN_PAUSE_CODE`], so it is never shown as
/// another code.
pub fn pause_code_and_kind(value: &serde_json::Value) -> Option<(String, String)> {
    if value.is_null() {
        return None;
    }
    if let Ok(r) = serde_json::from_value::<PauseReason>(value.clone()) {
        return Some((r.code().to_string(), r.kind().to_string()));
    }
    let kind = value
        .get("kind")
        .and_then(serde_json::Value::as_str)
        .unwrap_or("unparsed");
    Some((UNKNOWN_PAUSE_CODE.to_string(), kind.to_string()))
}

/// `CODE(kind)`, e.g. `DSE-014(clock_stepped_back)`; see [`pause_code_and_kind`].
pub fn pause_label(value: &serde_json::Value) -> Option<String> {
    pause_code_and_kind(value).map(|(c, k)| format!("{c}({k})"))
}

/// One hour, the largest backward step of a TZ-naive created-at column at the DST fall-back.
pub const DST_FALLBACK_MICROS: i64 = 3_600_000_000;

/// How far the database clock may be below `hw_ts` before capture pauses
/// ([`check_clock_step`]): half the settle window, plus the fall-back hour for TZ-naive
/// columns (`tz_naive`), whose wall clock legitimately repeats an hour every autumn.
pub fn clock_step_allowance(cfg: &TimeCaptureConfig, tz_naive: bool) -> i64 {
    cfg.settle_micros() / 2 + if tz_naive { DST_FALLBACK_MICROS } else { 0 }
}

/// Pause with [`PauseReason::ClockSteppedBack`] when `db_now` is more than
/// [`clock_step_allowance`] below `hw_ts`. Returns `true` when it paused now.
pub fn check_clock_step(
    state: &mut TimeCaptureState,
    db_now_micros: i64,
    cfg: &TimeCaptureConfig,
    tz_naive: bool,
) -> bool {
    if state.is_paused() {
        return false;
    }
    let floor = state
        .hw_ts_micros
        .saturating_sub(clock_step_allowance(cfg, tz_naive));
    if db_now_micros >= floor {
        return false;
    }
    state.paused_reason = Some(PauseReason::ClockSteppedBack {
        hw_ts_micros: state.hw_ts_micros,
        db_now_micros,
    });
    true
}

/// After a [`PauseReason::ClockSteppedBack`] pause: restart the capture one settle window
/// before the clock seen at detection (rows read twice are harmless in `log`), keeping where
/// the epoch began, its `__seq` layout and any queued repair. Returns `false` (and changes nothing) for any other
/// state.
pub fn reset_after_clock_step(state: &mut TimeCaptureState, cfg: &TimeCaptureConfig) -> bool {
    let Some(PauseReason::ClockSteppedBack { db_now_micros, .. }) = state.paused_reason else {
        return false;
    };
    let mut next = TimeCaptureState::new(db_now_micros.saturating_sub(cfg.settle_micros()));
    next.start_micros = match (state.start_micros, next.start_micros) {
        (Some(a), Some(b)) => Some(a.min(b)),
        (a, b) => a.or(b),
    };
    next.scn_ordered = state.scn_ordered;
    // Same epoch: a queued reconcile repair (settled rows missing from the log) still holds.
    next.repair = state.repair.take();
    next.last_repair = state.last_repair;
    *state = next;
    true
}

/// Per-table checkpointed state. See the module docs for the invariants.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TimeCaptureState {
    pub hw_ts_micros: i64,
    /// bucket start (native column micros: UTC for zoned columns, source-local for TZ-naive)
    /// -> distinct rows shipped to the log.
    pub ledger: BTreeMap<i64, u64>,
    /// Engine clock (ms) of the last applied sweep.
    pub last_sweep_ms: Option<i64>,
    /// While set, neither the fast path nor sweeps run and nothing is pruned.
    pub paused_reason: Option<PauseReason>,
    /// Where capture of this epoch began (native micros): the stream read every row created
    /// after it. Reconciliation starts here (`None` in checkpoints written before it existed:
    /// reconcile then never creates a watermark, so the time-mode purge stays refused).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub start_micros: Option<i64>,
    /// Whether this capture writes the SCN `__seq` layout ([`seq::encode_scn_time`]). Set by
    /// the engine; a restore whose config disagrees is refused, because the two layouts of one
    /// epoch do not compare (`None` in checkpoints written before it existed).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub scn_ordered: Option<bool>,
    /// Settled queue rows a reconcile found missing from the log, to be fetched by ROWID and
    /// written by the stream (at most [`MAX_TIME_REPAIR_ROWS`]).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub repair: Option<TimeRepair>,
    /// The last repair the stream finished (for the audit).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_repair: Option<TimeRepairDone>,
}

/// Most ROWIDs one time-mode reconcile repair re-fetches; above it the reconcile alerts and
/// recommends DataInit instead.
pub const MAX_TIME_REPAIR_ROWS: usize = 10_000;

/// A queued repair of settled rows missing from the log.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TimeRepair {
    pub id: u64,
    pub rowids: Vec<String>,
}

/// Result of a finished [`TimeRepair`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct TimeRepairDone {
    pub id: u64,
    /// ROWIDs asked for.
    pub requested: u64,
    /// Rows found in the queue (a ROWID gone since the reconcile is skipped).
    pub fetched: u64,
    /// Rows written to the log.
    pub written: u64,
}

impl TimeCaptureState {
    /// A fresh table whose rows up to `hw_ts_micros` are covered by the initial load.
    pub fn new(hw_ts_micros: i64) -> Self {
        Self {
            hw_ts_micros,
            ledger: BTreeMap::new(),
            last_sweep_ms: None,
            paused_reason: None,
            start_micros: Some(hw_ts_micros),
            scn_ordered: None,
            repair: None,
            last_repair: None,
        }
    }

    /// Where capture of this epoch began. A checkpoint written before `start_micros` existed
    /// gets `hw_ts - settle_window`: never later than any ledger bucket (each lies in
    /// `(hw - settle, hw]`), and every row created after it was read by the fast path or is
    /// still tracked by the sweep. Rows older than it are simply never reconciled.
    pub fn effective_start_micros(&self, cfg: &TimeCaptureConfig) -> i64 {
        let derived = self.hw_ts_micros.saturating_sub(cfg.settle_micros());
        let oldest = self
            .ledger
            .keys()
            .next()
            .map_or(derived, |&b| b.saturating_sub(1));
        self.start_micros.unwrap_or(derived.min(oldest))
    }

    /// Check a state restored from a checkpoint against the invariants for `cfg`.
    pub fn validate(&self, cfg: &TimeCaptureConfig) -> Result<()> {
        let b = cfg.bucket_micros();
        let floor = self.hw_ts_micros.saturating_sub(cfg.settle_micros());
        for &k in self.ledger.keys() {
            if k.rem_euclid(b) != 0 || k <= floor || k > self.hw_ts_micros {
                return Err(Error::InvalidInput(format!(
                    "ledger bucket {k} is unaligned or outside (hw - settle_window, hw] for hw={}",
                    self.hw_ts_micros
                )));
            }
        }
        if self.ledger.len() > cfg.max_ledger_entries() {
            return Err(Error::InvalidInput("ledger exceeds its bound".into()));
        }
        if self
            .repair
            .as_ref()
            .is_some_and(|r| r.rowids.len() > MAX_TIME_REPAIR_ROWS)
        {
            return Err(Error::InvalidInput("repair list exceeds its bound".into()));
        }
        Ok(())
    }

    pub fn is_paused(&self) -> bool {
        self.paused_reason.is_some()
    }

    /// Drop buckets at or below `reference - settle_window` (settled by age; the daily
    /// reconcile is the safety net). Returns the dropped bucket starts. No-op while paused.
    fn prune(&mut self, reference: i64, cfg: &TimeCaptureConfig) -> Vec<i64> {
        if self.is_paused() {
            return Vec::new();
        }
        let floor = reference.saturating_sub(cfg.settle_micros());
        let keep = self.ledger.split_off(&floor.saturating_add(1));
        let old = std::mem::replace(&mut self.ledger, keep);
        old.into_keys().collect()
    }
}

/// The next fast-path range `(hw, min(db_now - safety_lag, hw + max_span)]`, or `None` when
/// it would be empty or the table is paused.
pub fn next_fast_range(
    state: &TimeCaptureState,
    db_now_micros: i64,
    cfg: &TimeCaptureConfig,
) -> Option<(i64, i64)> {
    if state.is_paused() {
        return None;
    }
    let lo = state.hw_ts_micros;
    let hi = db_now_micros
        .saturating_sub(micros(cfg.safety_lag))
        .min(lo.saturating_add(micros(cfg.max_span)));
    (hi > lo).then_some((lo, hi))
}

/// Split `(lo, hi]` into contiguous, non-empty, equal-width time ranges so that each holds
/// about `max_rows_per_split` of `estimated_rows`. At most [`MAX_SPLITS`] ranges, and never
/// narrower than one microsecond. An empty range gives no splits.
pub fn split_range(
    lo: i64,
    hi: i64,
    estimated_rows: u64,
    max_rows_per_split: u64,
) -> Vec<(i64, i64)> {
    if hi <= lo {
        return Vec::new();
    }
    let width = (i128::from(hi) - i128::from(lo)) as u128;
    let n = estimated_rows
        .div_ceil(max_rows_per_split.max(1))
        .clamp(1, MAX_SPLITS as u64) as u128;
    let n = n.min(width);
    let at = |i: u128| (i128::from(lo) + (width * i / n) as i128) as i64;
    (0..n).map(|i| (at(i), at(i + 1))).collect()
}

/// A sweep should run: not paused, and never swept or `sweep_interval` passed. An engine
/// clock that went backwards also makes it due, so a clock step cannot stall sweeps.
pub fn sweep_due(state: &TimeCaptureState, now_ms: i64, cfg: &TimeCaptureConfig) -> bool {
    if state.is_paused() {
        return false;
    }
    let interval = i64::try_from(cfg.sweep_interval.as_millis()).unwrap_or(i64::MAX);
    match state.last_sweep_ms {
        None => true,
        Some(last) => now_ms < last || now_ms - last >= interval,
    }
}

/// The range a sweep counts, in whole buckets: `(lo_exclusive, hi_inclusive]`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct SweepWindow {
    /// One microsecond before the first bucket start, so `> lo_exclusive` covers it fully.
    pub lo_exclusive: i64,
    /// The last microsecond of the last complete bucket at or below `hw`.
    pub hi_inclusive: i64,
    /// Oracle time used to plan it (pruning reference).
    pub db_now_micros: i64,
}

impl SweepWindow {
    pub fn first_bucket(&self) -> i64 {
        self.lo_exclusive + 1
    }
    /// Start of the last bucket in the window.
    pub fn last_bucket(&self, cfg: &TimeCaptureConfig) -> i64 {
        self.hi_inclusive + 1 - cfg.bucket_micros()
    }
}

fn reference(state: &TimeCaptureState, db_now: i64) -> i64 {
    db_now.max(state.hw_ts_micros)
}

/// Whole buckets `b` with `max(db_now, hw) - settle_window < b` and `b + bucket - 1 <= hw`.
/// `None` when no complete bucket is inside the settle window.
pub fn sweep_window(
    state: &TimeCaptureState,
    db_now_micros: i64,
    cfg: &TimeCaptureConfig,
) -> Option<SweepWindow> {
    let b = cfg.bucket_micros();
    let floor = reference(state, db_now_micros).saturating_sub(cfg.settle_micros());
    let first = bucket_of(floor, cfg) + b;
    let hi = bucket_of(state.hw_ts_micros.saturating_add(1), cfg) - 1;
    (hi >= first).then_some(SweepWindow {
        lo_exclusive: first - 1,
        hi_inclusive: hi,
        db_now_micros,
    })
}

fn check_bucket(bucket: i64, cfg: &TimeCaptureConfig) -> Result<()> {
    if bucket.rem_euclid(cfg.bucket_micros()) != 0 {
        return Err(Error::InvalidInput(format!(
            "bucket start {bucket} is not aligned"
        )));
    }
    Ok(())
}

/// Apply a completed fast read of `range` (as returned by [`next_fast_range`]) whose rows were
/// durably written to the log: count them per bucket and advance `hw` to `range.1`.
/// Fails without changing anything if `range` does not start at `hw` (applied twice, or
/// planned from another state), the table is paused, or a bucket lies outside `range`.
pub fn on_fast_read(
    state: &mut TimeCaptureState,
    cfg: &TimeCaptureConfig,
    range: (i64, i64),
    rows_by_bucket: &BTreeMap<i64, u64>,
) -> Result<()> {
    let (lo, hi) = range;
    if state.is_paused() {
        return Err(Error::InvalidInput("time capture is paused".into()));
    }
    if lo != state.hw_ts_micros || hi <= lo {
        return Err(Error::InvalidInput(format!(
            "fast range ({lo}, {hi}] does not continue hw={}",
            state.hw_ts_micros
        )));
    }
    let (first, last) = (bucket_of(lo + 1, cfg), bucket_of(hi, cfg));
    for &k in rows_by_bucket.keys() {
        check_bucket(k, cfg)?;
        if k < first || k > last {
            return Err(Error::InvalidInput(format!(
                "bucket {k} is outside fast range ({lo}, {hi}]"
            )));
        }
    }
    let floor = hi.saturating_sub(cfg.settle_micros());
    let mut next = state.ledger.clone();
    for (&k, &n) in rows_by_bucket {
        if k > floor && n > 0 {
            let slot = next.entry(k).or_insert(0);
            *slot = slot.checked_add(n).ok_or(Error::Overflow)?;
        }
    }
    state.ledger = next;
    state.hw_ts_micros = hi;
    state.prune(hi, cfg);
    Ok(())
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct SweepOutcome {
    /// `(bucket, oracle, ledger)` with `oracle > ledger`: late commits to backfill.
    pub mismatched_buckets: Vec<(i64, u64, u64)>,
    /// `(bucket, oracle, ledger)` with `oracle < ledger`: rows deleted inside the window.
    /// Any entry pauses the table; these buckets are never reported as settled.
    pub deleted_buckets: Vec<(i64, u64, u64)>,
    /// Buckets whose counts matched in this sweep.
    pub settled: Vec<i64>,
    /// Buckets dropped from the ledger because they left the settle window.
    pub aged_out: Vec<i64>,
}

/// Compare the per-bucket `COUNT(*)` that Oracle returned for `window` with the ledger.
/// Buckets missing from `oracle_counts` count as zero. Fails without changing anything if a
/// bucket is unaligned or outside the window, or `hw` is below the window.
pub fn on_sweep(
    state: &mut TimeCaptureState,
    cfg: &TimeCaptureConfig,
    window: &SweepWindow,
    now_ms: i64,
    oracle_counts: &BTreeMap<i64, u64>,
) -> Result<SweepOutcome> {
    let (first, last) = (window.first_bucket(), window.last_bucket(cfg));
    check_window(state, cfg, window, oracle_counts)?;
    let mut out = SweepOutcome::default();
    let buckets: BTreeSet<i64> = state
        .ledger
        .range(first..=last)
        .map(|(&k, _)| k)
        .chain(oracle_counts.keys().copied())
        .collect();
    for b in buckets {
        let oracle = oracle_counts.get(&b).copied().unwrap_or(0);
        let ledger = state.ledger.get(&b).copied().unwrap_or(0);
        match oracle.cmp(&ledger) {
            std::cmp::Ordering::Greater => out.mismatched_buckets.push((b, oracle, ledger)),
            std::cmp::Ordering::Less => out.deleted_buckets.push((b, oracle, ledger)),
            std::cmp::Ordering::Equal => out.settled.push(b),
        }
    }
    state.last_sweep_ms = Some(now_ms);
    if let (None, Some(&(bucket, oracle, ledger))) =
        (&state.paused_reason, out.deleted_buckets.first())
    {
        state.paused_reason = Some(PauseReason::RowsDeleted {
            bucket,
            oracle,
            ledger,
        });
    }
    out.aged_out = state.prune(reference(state, window.db_now_micros), cfg);
    Ok(out)
}

fn check_window(
    state: &TimeCaptureState,
    cfg: &TimeCaptureConfig,
    window: &SweepWindow,
    counts: &BTreeMap<i64, u64>,
) -> Result<()> {
    let (first, last) = (window.first_bucket(), window.last_bucket(cfg));
    if state.hw_ts_micros < window.hi_inclusive || last < first {
        return Err(Error::InvalidInput(
            "sweep window is not below hw or is empty".into(),
        ));
    }
    for &k in counts.keys() {
        check_bucket(k, cfg)?;
        if k < first || k > last {
            return Err(Error::InvalidInput(format!(
                "bucket {k} is outside the sweep window"
            )));
        }
    }
    Ok(())
}

/// After a sweep mismatch the engine read the bucket's ROWIDs from Oracle and from the log,
/// and wrote the `rows_added` missing rows to the log. The bucket now holds
/// `doris_distinct_before + rows_added` distinct ROWIDs in the log; record that.
/// Returns `false` (and changes nothing) when the bucket already left the settle window.
/// Fails for an unaligned bucket or one that is not complete below `hw`.
pub fn on_backfill(
    state: &mut TimeCaptureState,
    cfg: &TimeCaptureConfig,
    bucket: i64,
    doris_distinct_before: u64,
    rows_added: u64,
) -> Result<bool> {
    check_bucket(bucket, cfg)?;
    if bucket + cfg.bucket_micros() - 1 > state.hw_ts_micros {
        return Err(Error::InvalidInput(format!(
            "bucket {bucket} is not complete below hw={}",
            state.hw_ts_micros
        )));
    }
    if bucket <= state.hw_ts_micros.saturating_sub(cfg.settle_micros()) {
        return Ok(false);
    }
    let n = doris_distinct_before
        .checked_add(rows_added)
        .ok_or(Error::Overflow)?;
    if n == 0 {
        state.ledger.remove(&bucket);
    } else {
        state.ledger.insert(bucket, n);
    }
    Ok(true)
}

/// Operator action after a [`PauseReason::RowsDeleted`] alert has been investigated (or after
/// a `MOVE`/`SHRINK` changed ROWIDs): take Oracle's current counts for `window` as the
/// ledger and resume. Rows that were deleted from the queue stay in the log.
pub fn rebaseline(
    state: &mut TimeCaptureState,
    cfg: &TimeCaptureConfig,
    window: &SweepWindow,
    oracle_counts: &BTreeMap<i64, u64>,
) -> Result<()> {
    check_window(state, cfg, window, oracle_counts)?;
    let (first, last) = (window.first_bucket(), window.last_bucket(cfg));
    let floor = state.hw_ts_micros.saturating_sub(cfg.settle_micros());
    state.ledger.retain(|&k, _| !(first..=last).contains(&k));
    for (&k, &n) in oracle_counts {
        if k > floor && n > 0 {
            state.ledger.insert(k, n);
        }
    }
    state.paused_reason = None;
    state.prune(reference(state, window.db_now_micros), cfg);
    Ok(())
}

/// The `__seq` order value of a time-mode queue row: `CDC_SCN` when the table has that column,
/// otherwise `CDC_CREATED_AT` in UTC microseconds (pre-epoch values are rejected, as in
/// [`seq::map_timestamp`]). A table must use one or the other for all of its rows.
pub fn order_value(created_at_micros: i64, scn: Option<u64>) -> Result<u64> {
    match scn {
        Some(scn) => Ok(scn),
        None => u64::try_from(created_at_micros).map_err(|_| Error::Overflow),
    }
}

/// `__seq` for a time-mode row (docs/cdc-time-capture.md section 2). `sub_order` is the op's
/// sub-order, which the engine takes from `CdcOp::seq_sub_order` (dse-engine): `B` = 0,
/// `U` = 1, `I` and `D` = 0.
///
/// * Without `CDC_SCN`: the shared [`seq::encode`]
///   (`epoch × 2^96 + created_at UTC micros × 2^32 + sub`), unchanged.
/// * With `CDC_SCN`: [`seq::encode_scn_time`], the tuple `(epoch, SCN, created_at micros, sub)`.
///   Statements of one transaction often share an SCN; the micros then order them, and the
///   `B` and `U` of one statement share both, so the sub-order puts `U` last.
///
/// A trigger writes `B` before `U` so `ts_B <= ts_U`; on a tie the `U` wins through its
/// sub-order. `B` always soft-deletes the old key at `seq_B`; when the key did not change, `U`
/// overrides it. Tables without `B` rows never change their key, so they need no soft delete.
pub fn time_seq(
    epoch: u32,
    created_at_micros: i64,
    scn: Option<u64>,
    sub_order: u32,
) -> Result<i128> {
    match scn {
        Some(scn) => seq::encode_scn_time(epoch, scn, created_at_micros, sub_order),
        None => seq::encode(epoch, order_value(created_at_micros, None)?, sub_order),
    }
}

/// ROWIDs Oracle has that the log lacks, sorted and deduplicated.
pub fn missing_rowids<T: Ord + Clone>(oracle_rowids: &[T], doris_rowids: &[T]) -> Vec<T> {
    let have: BTreeSet<&T> = doris_rowids.iter().collect();
    let missing: BTreeSet<&T> = oracle_rowids.iter().filter(|r| !have.contains(r)).collect();
    missing.into_iter().cloned().collect()
}

/// Chunk values for `ROWID IN (...)` with one of the fixed [`ROWID_BIND_BUCKETS`] sizes,
/// padding each chunk with its last value (neutral in an IN list).
pub fn rowid_bind_chunks<T: Clone>(values: &[T]) -> Vec<Vec<T>> {
    let max = *ROWID_BIND_BUCKETS.last().expect("nonempty bucket sizes");
    values
        .chunks(max)
        .map(|chunk| {
            let size = *ROWID_BIND_BUCKETS
                .iter()
                .find(|&&n| n >= chunk.len())
                .expect("fitting bucket");
            let mut binds = chunk.to_vec();
            binds.resize(size, chunk[chunk.len() - 1].clone());
            binds
        })
        .collect()
}

#[cfg(test)]
mod tests;
