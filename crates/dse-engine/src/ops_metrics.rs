//! Process-wide operational counters and gauges rendered next to the stage histograms by
//! [`crate::timing::render_prometheus`] (the worker appends that output to its `/metrics`).
//!
//! - `dse_write_guard_lost_total`: write-gate permits whose renewal failed (the guard turned lost).
//! - `dse_stale_token_total{site}`: writes refused because the writer lost its fencing:
//!   `guarded_write` (a guarded raw write refused before its load, or a two-phase Stream Load
//!   aborted before commit, via [`crate::write_gate::WriteGuard::check`]), `cdc_apply` (a CDC
//!   `log -> raw` apply not sent), `checkpoint_save` (a checkpoint save fenced).
//! - `dse_switch_hole_open_seconds{table}`: age of a still-open SwitchSource hole (Q56),
//!   reported by the stream that owns the table and removed when the hole closes.
//! - `dse_switch_hole_close_failures_total{table}`: failed final reads of a switch hole.
//! - `dse_cdc_time_lag_seconds{table}` / `dse_cdc_time_unsettled_buckets{table}` /
//!   `dse_cdc_time_paused{table}`: time-capture streams only: `MAX(CDC_CREATED_AT) - hw_ts` in
//!   seconds (0 when caught up), the ledger buckets still inside the settle window, and `1`
//!   while the table is paused (rows deleted inside the window, DSE-013, or the database clock
//!   far below `hw_ts`, DSE-014).
//! - `dse_cdc_time_seq_ties_total{table}`: time-capture log rows of one key that shared a
//!   `__seq` with another row of the same batch (review TC-2; the tie is broken by ROWID, see
//!   DSE-015).
//! - `dse_shadow_count_shortfall_rows{table}`: rows the last Full/DataInit snapshot wrote beyond
//!   what its shadow held at the pre-swap count check (unique-key merges, see
//!   `snapshot_dup_slack`); non-zero must be confirmed by a Reconcile or DQ run.
//! - `dse_cdc_time_dst_ambiguous_total{table}`: naive local created-at values read in the DST
//!   fall-back hour (ambiguous wall-clock time; the earlier instant is used and the sweep
//!   re-checks the bucket, GA-O11).
//! - `dse_reconcile_recheck_capped_total{table}`: date-pruned Reconcile runs whose unpruned
//!   re-check of keys reported missing hit its statement cap; the unchecked keys were not
//!   queued and the watermark stays before them.
//! - `dse_reconcile_watermark_guard_trips_total{table}`: Reconcile watermark saves refused
//!   because the watermark would have passed a missing, unresolved or unchecked serial.
//! - `dse_dq_status{table,check}`: latest DQ result this process produced for the pair
//!   (`0` pass, `1` lag, `2` diff, `3` error, `4` inconclusive). Labels are bounded to the tables
//!   and checks whose DQ jobs ran in this process.
//! - `dse_aimd_backoff_total{table}`: AIMD backoffs after a Doris `MEM_LIMIT_EXCEEDED` (each
//!   halving, floor retry or floor pause counts once), and `dse_oom_paused{table}`: `1` while
//!   the table is paused after an OOM at the AIMD floor (DSE-005). The current AIMD batch size
//!   ([`aimd_batch_sizes`]) is rendered by the worker as `dse_batch_size_current{table}`.
//! - [`stream_lease_lost_total`]: CDC streams of this process that lost their table lease;
//!   the worker adds it to `dse_worker_lease_lost_total`.
//! - `dse_key_reconcile_keys_checked_total{table}` / `dse_key_reconcile_candidates_total{table}` /
//!   `dse_key_reconcile_deleted_total{table}` / `dse_key_reconcile_guard_trips_total{table}`:
//!   key reconcile runs of `batch_incr` tables in this process (keys shown equal, live raw keys
//!   Oracle no longer had, rows soft-deleted after the fresh confirmation, and mass-delete guard
//!   trips, DSE-017). Labels are bounded to the tables whose key reconcile ran here.
//! - `dse_leader{mode}` / `dse_leader_term{mode}`: whether this process holds the coordination
//!   leadership (`1`/`0`) and the highest leader term it observed, set by the coordination
//!   backend (`dse-coord-k8s` sets `mode="k8s"` after every election step). Absent until set.
//!
//! - `dse_gss_subdivisions_total` / `dse_gss_steps_total` / `dse_gss_pieces_in_flight`: snapshot
//!   guided self-scheduling ([`crate::gss`]): cuts that gave an idle reader the tail of a
//!   running piece, snapshot statements (steps) handed out, and pieces being read now.
//!
//! Counters are relaxed atomics. Per-table state sits behind a mutex touched once per stream
//! step only while a switch hole is open, and only for tables whose stream runs in this process:
//! a stream removes its table when it is dropped, which bounds the label set.

use std::collections::BTreeMap;
use std::sync::Mutex;
use std::sync::atomic::{AtomicI64, AtomicU64, Ordering};

/// Where a write was refused with `StaleToken`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum StaleTokenSite {
    GuardedWrite,
    CdcApply,
    CheckpointSave,
}

const SITES: [(StaleTokenSite, &str); 3] = [
    (StaleTokenSite::GuardedWrite, "guarded_write"),
    (StaleTokenSite::CdcApply, "cdc_apply"),
    (StaleTokenSite::CheckpointSave, "checkpoint_save"),
];

static WRITE_GUARD_LOST: AtomicU64 = AtomicU64::new(0);
static GSS_SUBDIVISIONS: AtomicU64 = AtomicU64::new(0);
static GSS_STEPS: AtomicU64 = AtomicU64::new(0);
static GSS_PIECES_IN_FLIGHT: AtomicI64 = AtomicI64::new(0);
static STALE_TOKEN: [AtomicU64; 3] = [const { AtomicU64::new(0) }; 3];

#[derive(Debug, Default, Clone, Copy)]
struct SwitchHoleState {
    open_seconds: Option<f64>,
    close_failures: u64,
}

static SWITCH_HOLES: Mutex<BTreeMap<String, SwitchHoleState>> = Mutex::new(BTreeMap::new());
/// `table -> (lag seconds, unsettled buckets, paused)` of time-capture streams in this process.
static TIME_CAPTURE: Mutex<BTreeMap<String, (f64, u64, bool)>> = Mutex::new(BTreeMap::new());
/// `table -> ambiguous (DST fall-back) local created-at values read` of time-capture streams.
/// `table -> rows the shadow held fewer than the snapshot wrote` at the last pre-swap check.
static SHADOW_SHORTFALL: Mutex<BTreeMap<String, u64>> = Mutex::new(BTreeMap::new());
static RECONCILE_RECHECK_CAPPED: Mutex<BTreeMap<String, u64>> = Mutex::new(BTreeMap::new());
static RECONCILE_GUARD_TRIPS: Mutex<BTreeMap<String, u64>> = Mutex::new(BTreeMap::new());
static TIME_DST_AMBIGUOUS: Mutex<BTreeMap<String, u64>> = Mutex::new(BTreeMap::new());
static TIME_SEQ_TIES: Mutex<BTreeMap<String, u64>> = Mutex::new(BTreeMap::new());
/// `table -> AIMD state` of the CDC streams running in this process.
static AIMD: Mutex<BTreeMap<String, AimdMetrics>> = Mutex::new(BTreeMap::new());
static STREAM_LEASE_LOST: AtomicU64 = AtomicU64::new(0);

#[derive(Debug, Default, Clone, Copy)]
struct AimdMetrics {
    batch_size: Option<u64>,
    backoffs: u64,
    oom_paused: bool,
}

fn with_aimd<R>(f: impl FnOnce(&mut BTreeMap<String, AimdMetrics>) -> R) -> R {
    let mut g = AIMD.lock().unwrap_or_else(|e| e.into_inner());
    f(&mut g)
}

/// The current AIMD batch size of `table`'s stream.
pub fn set_aimd_batch_size(table: &str, size: u64) {
    with_aimd(|m| {
        let e = m.entry(table.to_string()).or_default();
        if e.batch_size != Some(size) {
            e.batch_size = Some(size);
        }
    });
}

/// `table`'s stream backed off after a Doris OOM.
pub fn record_aimd_backoff(table: &str) {
    with_aimd(|m| m.entry(table.to_string()).or_default().backoffs += 1);
}

/// Whether `table` is paused after an OOM at the AIMD floor.
pub fn set_oom_paused(table: &str, paused: bool) {
    with_aimd(|m| m.entry(table.to_string()).or_default().oom_paused = paused);
}

/// `(batch size, backoffs, oom paused)` of `table`, if its stream reported any.
pub fn aimd_state(table: &str) -> Option<(Option<u64>, u64, bool)> {
    with_aimd(|m| {
        m.get(table)
            .map(|a| (a.batch_size, a.backoffs, a.oom_paused))
    })
}

/// Current AIMD batch size per table (streams of this process).
pub fn aimd_batch_sizes() -> Vec<(String, u64)> {
    with_aimd(|m| {
        m.iter()
            .filter_map(|(t, a)| a.batch_size.map(|b| (t.clone(), b)))
            .collect()
    })
}

/// A CDC stream of this process lost its table lease.
pub fn record_stream_lease_lost() {
    STREAM_LEASE_LOST.fetch_add(1, Ordering::Relaxed);
}

pub fn stream_lease_lost_total() -> u64 {
    STREAM_LEASE_LOST.load(Ordering::Relaxed)
}

static DQ_STATUS: Mutex<BTreeMap<(String, String), u8>> = Mutex::new(BTreeMap::new());
/// `table -> [keys checked, candidates, deleted, guard trips]` of key reconcile runs.
static KEY_RECONCILE: Mutex<BTreeMap<String, [u64; 4]>> = Mutex::new(BTreeMap::new());
/// `(mode, node id) -> (is_leader, observed term, snapshot loading)`; one node per worker in production, several
/// in tests that run many nodes in one process.
static LEADER: Mutex<BTreeMap<(String, String), LeaderStatus>> = Mutex::new(BTreeMap::new());

struct LeaderStatus {
    is_leader: bool,
    term: u64,
    snapshot_loading: bool,
}

/// Record whether coordination node `node` (mode `mode`, e.g. `k8s`) is leader and the highest
/// term it has observed.
pub fn set_leader(mode: &str, node: &str, is_leader: bool, term: u64) {
    set_leader_with_snapshot_loading(mode, node, is_leader, term, false);
}

pub fn set_leader_with_snapshot_loading(
    mode: &str,
    node: &str,
    is_leader: bool,
    term: u64,
    snapshot_loading: bool,
) {
    LEADER.lock().unwrap_or_else(|e| e.into_inner()).insert(
        (mode.to_string(), node.to_string()),
        LeaderStatus {
            is_leader,
            term,
            snapshot_loading,
        },
    );
}

/// Forget a node that shut down (it no longer reports leadership).
pub fn clear_leader(mode: &str, node: &str) {
    LEADER
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .remove(&(mode.to_string(), node.to_string()));
}

/// Per mode: `(any node in this process is leader, highest observed term)`.
pub fn leader_by_mode() -> BTreeMap<String, (bool, u64)> {
    let mut out: BTreeMap<String, (bool, u64)> = BTreeMap::new();
    for ((mode, _), status) in LEADER.lock().unwrap_or_else(|e| e.into_inner()).iter() {
        let e = out.entry(mode.clone()).or_default();
        e.0 |= status.is_leader;
        e.1 = e.1.max(status.term);
    }
    out
}

fn snapshot_loading_by_mode() -> BTreeMap<String, bool> {
    let mut out: BTreeMap<String, bool> = BTreeMap::new();
    for ((mode, _), status) in LEADER.lock().unwrap_or_else(|e| e.into_inner()).iter() {
        *out.entry(mode.clone()).or_default() |= status.is_leader && status.snapshot_loading;
    }
    out
}

/// Record the latest DQ result code (`DqStatus::metric_code`) for `(table, check)`.
pub fn set_dq_status(table: &str, check: &str, code: u8) {
    DQ_STATUS
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .insert((table.to_string(), check.to_string()), code);
}

/// The latest DQ result code recorded for `(table, check)`, if any.
pub fn dq_status(table: &str, check: &str) -> Option<u8> {
    DQ_STATUS
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .get(&(table.to_string(), check.to_string()))
        .copied()
}

/// Count one key reconcile run of `table`.
pub fn record_key_reconcile(
    table: &str,
    keys_checked: u64,
    candidates: u64,
    deleted: u64,
    guard_tripped: bool,
) {
    let mut m = KEY_RECONCILE.lock().unwrap_or_else(|e| e.into_inner());
    let e = m.entry(table.to_string()).or_default();
    e[0] = e[0].saturating_add(keys_checked);
    e[1] = e[1].saturating_add(candidates);
    e[2] = e[2].saturating_add(deleted);
    e[3] = e[3].saturating_add(u64::from(guard_tripped));
}

/// `[keys checked, candidates, deleted, guard trips]` counted for `table`.
pub fn key_reconcile_totals(table: &str) -> [u64; 4] {
    KEY_RECONCILE
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .get(table)
        .copied()
        .unwrap_or_default()
}

/// A write-gate permit's renewal failed and its guard is now lost.
pub fn record_write_guard_lost() {
    WRITE_GUARD_LOST.fetch_add(1, Ordering::Relaxed);
}

/// GSS cut a running snapshot piece for an idle reader.
pub fn record_gss_subdivision() {
    GSS_SUBDIVISIONS.fetch_add(1, Ordering::Relaxed);
}

/// GSS handed out one snapshot statement (step).
pub fn record_gss_step() {
    GSS_STEPS.fetch_add(1, Ordering::Relaxed);
}

/// Pieces being read changed by `delta`.
pub fn add_gss_pieces_in_flight(delta: i64) {
    GSS_PIECES_IN_FLIGHT.fetch_add(delta, Ordering::Relaxed);
}

pub fn gss_subdivisions_total() -> u64 {
    GSS_SUBDIVISIONS.load(Ordering::Relaxed)
}

pub fn gss_steps_total() -> u64 {
    GSS_STEPS.load(Ordering::Relaxed)
}

pub fn gss_pieces_in_flight() -> i64 {
    GSS_PIECES_IN_FLIGHT.load(Ordering::Relaxed)
}

/// A write was refused with `StaleToken` at `site`.
pub fn record_stale_token(site: StaleTokenSite) {
    STALE_TOKEN[site as usize].fetch_add(1, Ordering::Relaxed);
}

pub fn write_guard_lost_total() -> u64 {
    WRITE_GUARD_LOST.load(Ordering::Relaxed)
}

pub fn stale_token_total(site: StaleTokenSite) -> u64 {
    STALE_TOKEN[site as usize].load(Ordering::Relaxed)
}

fn with_holes<R>(f: impl FnOnce(&mut BTreeMap<String, SwitchHoleState>) -> R) -> R {
    let mut g = SWITCH_HOLES.lock().unwrap_or_else(|e| e.into_inner());
    f(&mut g)
}

/// The switch hole of `table` is still open, `open_seconds` after the switch completed.
pub fn set_switch_hole_open(table: &str, open_seconds: f64) {
    with_holes(|m| {
        m.entry(table.to_string()).or_default().open_seconds = Some(open_seconds.max(0.0));
    });
}

/// The switch hole of `table` was closed (its open gauge disappears).
pub fn clear_switch_hole(table: &str) {
    with_holes(|m| {
        if let Some(s) = m.get_mut(table) {
            s.open_seconds = None;
            if s.close_failures == 0 {
                m.remove(table);
            }
        }
    });
}

/// The final read of `table`'s switch hole failed (the hole stays open).
pub fn record_switch_hole_close_failure(table: &str) {
    with_holes(|m| m.entry(table.to_string()).or_default().close_failures += 1);
}

/// Time-capture lag of `table`: seconds behind `MAX(CDC_CREATED_AT)`, ledger buckets not yet
/// settled, and whether settlement is paused.
pub fn set_time_capture(table: &str, lag_seconds: f64, unsettled_buckets: u64, paused: bool) {
    TIME_CAPTURE
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .insert(
            table.to_string(),
            (lag_seconds.max(0.0), unsettled_buckets, paused),
        );
}

/// `(lag seconds, unsettled buckets, paused)` reported for `table`, if any.
pub fn time_capture_state(table: &str) -> Option<(f64, u64, bool)> {
    TIME_CAPTURE
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .get(table)
        .copied()
}

/// Count `n` time-capture `__seq` ties of `table` (same key, same `__seq`, one batch).
pub fn record_time_seq_ties(table: &str, n: u64) {
    *TIME_SEQ_TIES
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .entry(table.to_string())
        .or_insert(0) += n;
}

/// `__seq` ties counted for `table`.
pub fn time_seq_ties_total(table: &str) -> u64 {
    TIME_SEQ_TIES
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .get(table)
        .copied()
        .unwrap_or(0)
}

/// Count `n` naive local created-at values of `table` that fell in the DST fall-back hour
/// (ambiguous wall-clock time; the earlier instant was chosen, GA-O11).
pub fn record_time_dst_ambiguous(table: &str, n: u64) {
    *TIME_DST_AMBIGUOUS
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .entry(table.to_string())
        .or_insert(0) += n;
}

/// Count one date-pruned Reconcile run of `table` whose unpruned re-check hit its cap.
pub fn record_reconcile_recheck_capped(table: &str) {
    *RECONCILE_RECHECK_CAPPED
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .entry(table.to_string())
        .or_insert(0) += 1;
}

/// Count a refused Reconcile watermark save of `table` (watermark above an unverified serial).
pub fn record_reconcile_watermark_guard_trip(table: &str) {
    *RECONCILE_GUARD_TRIPS
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .entry(table.to_string())
        .or_insert(0) += 1;
}

/// Refused watermark saves counted for `table`.
pub fn reconcile_watermark_guard_trips_total(table: &str) -> u64 {
    RECONCILE_GUARD_TRIPS
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .get(table)
        .copied()
        .unwrap_or(0)
}

/// Capped re-checks counted for `table`.
pub fn reconcile_recheck_capped_total(table: &str) -> u64 {
    RECONCILE_RECHECK_CAPPED
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .get(table)
        .copied()
        .unwrap_or(0)
}

/// Ambiguous local times counted for `table`.
pub fn time_dst_ambiguous_total(table: &str) -> u64 {
    TIME_DST_AMBIGUOUS
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .get(table)
        .copied()
        .unwrap_or(0)
}

/// Record the shortfall (rows written minus rows the shadow holds, 0 if none) seen by the last
/// pre-swap count check of `table`. A non-zero value must be confirmed by a Reconcile or DQ run.
pub fn record_shadow_shortfall(table: &str, rows: u64) {
    SHADOW_SHORTFALL
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .insert(table.to_string(), rows);
}

/// The shortfall recorded for `table`, if a check ran in this process.
pub fn shadow_shortfall(table: &str) -> Option<u64> {
    SHADOW_SHORTFALL
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .get(table)
        .copied()
}

/// Forget `table` (its stream stopped running in this process).
pub fn forget_table(table: &str) {
    SHADOW_SHORTFALL
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .remove(table);
    TIME_DST_AMBIGUOUS
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .remove(table);
    RECONCILE_RECHECK_CAPPED
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .remove(table);
    RECONCILE_GUARD_TRIPS
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .remove(table);
    TIME_SEQ_TIES
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .remove(table);
    with_holes(|m| {
        m.remove(table);
    });
    TIME_CAPTURE
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .remove(table);
    with_aimd(|m| {
        m.remove(table);
    });
}

/// `(open_seconds, close_failures)` reported for `table`, if any.
pub fn switch_hole_state(table: &str) -> Option<(Option<f64>, u64)> {
    with_holes(|m| m.get(table).map(|s| (s.open_seconds, s.close_failures)))
}

/// Removes the table's switch-hole series when the owning stream is dropped.
#[derive(Debug)]
pub(crate) struct TableMetricsScope(pub(crate) String);

impl Drop for TableMetricsScope {
    fn drop(&mut self) {
        forget_table(&self.0);
    }
}

fn escape_label(s: &str) -> String {
    s.replace('\\', "\\\\")
        .replace('"', "\\\"")
        .replace('\n', "\\n")
}

/// Prometheus text for the counters and gauges above.
pub fn render_prometheus() -> String {
    let mut out = String::new();
    out.push_str("# HELP dse_write_guard_lost_total Write-gate permits whose renewal failed.\n");
    out.push_str("# TYPE dse_write_guard_lost_total counter\n");
    out.push_str(&format!(
        "dse_write_guard_lost_total {}\n",
        write_guard_lost_total()
    ));
    out.push_str(
        "# HELP dse_stale_token_total Writes refused because the writer lost its fencing.\n",
    );
    out.push_str("# TYPE dse_stale_token_total counter\n");
    for (site, name) in SITES {
        out.push_str(&format!(
            "dse_stale_token_total{{site=\"{name}\"}} {}\n",
            stale_token_total(site)
        ));
    }
    out.push_str(
        "# HELP dse_gss_subdivisions_total Snapshot pieces cut so an idle reader could take their unread tail.\n",
    );
    out.push_str("# TYPE dse_gss_subdivisions_total counter\n");
    out.push_str(&format!(
        "dse_gss_subdivisions_total {}\n",
        gss_subdivisions_total()
    ));
    out.push_str("# HELP dse_gss_steps_total Snapshot statements (GSS steps) handed to readers.\n");
    out.push_str("# TYPE dse_gss_steps_total counter\n");
    out.push_str(&format!("dse_gss_steps_total {}\n", gss_steps_total()));
    out.push_str("# HELP dse_gss_pieces_in_flight Snapshot pieces being read now.\n");
    out.push_str("# TYPE dse_gss_pieces_in_flight gauge\n");
    out.push_str(&format!(
        "dse_gss_pieces_in_flight {}\n",
        gss_pieces_in_flight().max(0)
    ));
    let holes: Vec<(String, SwitchHoleState)> =
        with_holes(|m| m.iter().map(|(k, v)| (k.clone(), *v)).collect());
    out.push_str("# HELP dse_switch_hole_open_seconds Age of a still-open SwitchSource hole.\n");
    out.push_str("# TYPE dse_switch_hole_open_seconds gauge\n");
    for (table, s) in &holes {
        if let Some(age) = s.open_seconds {
            out.push_str(&format!(
                "dse_switch_hole_open_seconds{{table=\"{}\"}} {age:.3}\n",
                escape_label(table)
            ));
        }
    }
    out.push_str(
        "# HELP dse_switch_hole_close_failures_total Failed final reads of a SwitchSource hole.\n",
    );
    out.push_str("# TYPE dse_switch_hole_close_failures_total counter\n");
    for (table, s) in &holes {
        if s.close_failures > 0 {
            out.push_str(&format!(
                "dse_switch_hole_close_failures_total{{table=\"{}\"}} {}\n",
                escape_label(table),
                s.close_failures
            ));
        }
    }
    let time: Vec<(String, (f64, u64, bool))> = TIME_CAPTURE
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .iter()
        .map(|(k, v)| (k.clone(), *v))
        .collect();
    if !time.is_empty() {
        // Literal HELP/TYPE lines: scripts/tests/test_monitoring_metrics.py checks alert
        // rules and dashboards against the `# TYPE` lines in the source.
        out.push_str(
            "# HELP dse_cdc_time_lag_seconds Time-capture lag behind MAX(CDC_CREATED_AT) in seconds.\n",
        );
        out.push_str("# TYPE dse_cdc_time_lag_seconds gauge\n");
        for (table, (lag, _, _)) in &time {
            out.push_str(&format!(
                "dse_cdc_time_lag_seconds{{table=\"{}\"}} {lag:.3}\n",
                escape_label(table)
            ));
        }
        out.push_str(
            "# HELP dse_cdc_time_unsettled_buckets Time-capture ledger buckets still inside the settle window.\n",
        );
        out.push_str("# TYPE dse_cdc_time_unsettled_buckets gauge\n");
        for (table, (_, buckets, _)) in &time {
            out.push_str(&format!(
                "dse_cdc_time_unsettled_buckets{{table=\"{}\"}} {buckets}\n",
                escape_label(table)
            ));
        }
        out.push_str(
            "# HELP dse_cdc_time_paused Time-capture settlement paused after rows were deleted inside the window (1/0).\n",
        );
        out.push_str("# TYPE dse_cdc_time_paused gauge\n");
        for (table, (_, _, paused)) in &time {
            out.push_str(&format!(
                "dse_cdc_time_paused{{table=\"{}\"}} {}\n",
                escape_label(table),
                u8::from(*paused)
            ));
        }
    }
    let ties: Vec<(String, u64)> = TIME_SEQ_TIES
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .iter()
        .map(|(k, v)| (k.clone(), *v))
        .collect();
    if !ties.is_empty() {
        out.push_str(
            "# HELP dse_cdc_time_seq_ties_total Time-capture log rows of one key sharing a __seq within a batch (broken by ROWID).\n",
        );
        out.push_str("# TYPE dse_cdc_time_seq_ties_total counter\n");
        for (table, n) in &ties {
            out.push_str(&format!(
                "dse_cdc_time_seq_ties_total{{table=\"{}\"}} {n}\n",
                escape_label(table)
            ));
        }
    }
    let aimd: Vec<(String, AimdMetrics)> =
        with_aimd(|m| m.iter().map(|(k, v)| (k.clone(), *v)).collect());
    if !aimd.is_empty() {
        out.push_str(
            "# HELP dse_aimd_backoff_total AIMD backoffs after a Doris MEM_LIMIT_EXCEEDED per table.\n",
        );
        out.push_str("# TYPE dse_aimd_backoff_total counter\n");
        for (table, a) in &aimd {
            out.push_str(&format!(
                "dse_aimd_backoff_total{{table=\"{}\"}} {}\n",
                escape_label(table),
                a.backoffs
            ));
        }
        out.push_str(
            "# HELP dse_oom_paused Table paused after an OOM at the AIMD floor (1/0, DSE-005).\n",
        );
        out.push_str("# TYPE dse_oom_paused gauge\n");
        for (table, a) in &aimd {
            out.push_str(&format!(
                "dse_oom_paused{{table=\"{}\"}} {}\n",
                escape_label(table),
                u8::from(a.oom_paused)
            ));
        }
    }
    let shortfall: Vec<(String, u64)> = SHADOW_SHORTFALL
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .iter()
        .map(|(k, v)| (k.clone(), *v))
        .collect();
    if !shortfall.is_empty() {
        out.push_str(
            "# HELP dse_shadow_count_shortfall_rows Rows a Full/DataInit snapshot wrote beyond what the shadow held at the last pre-swap check (non-zero: confirm with Reconcile or DQ).\n",
        );
        out.push_str("# TYPE dse_shadow_count_shortfall_rows gauge\n");
        for (table, n) in &shortfall {
            out.push_str(&format!(
                "dse_shadow_count_shortfall_rows{{table=\"{}\"}} {n}\n",
                escape_label(table)
            ));
        }
    }
    let ambiguous: Vec<(String, u64)> = TIME_DST_AMBIGUOUS
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .iter()
        .map(|(k, v)| (k.clone(), *v))
        .collect();
    if !ambiguous.is_empty() {
        out.push_str(
            "# HELP dse_cdc_time_dst_ambiguous_total Time-capture created-at values in the DST fall-back hour (earlier instant chosen).\n",
        );
        out.push_str("# TYPE dse_cdc_time_dst_ambiguous_total counter\n");
        for (table, n) in &ambiguous {
            out.push_str(&format!(
                "dse_cdc_time_dst_ambiguous_total{{table=\"{}\"}} {n}\n",
                escape_label(table)
            ));
        }
    }
    let capped: Vec<(String, u64)> = RECONCILE_RECHECK_CAPPED
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .iter()
        .map(|(k, v)| (k.clone(), *v))
        .collect();
    if !capped.is_empty() {
        out.push_str(
            "# HELP dse_reconcile_recheck_capped_total Date-pruned reconcile runs whose unpruned re-check of missing keys hit its statement cap.\n",
        );
        out.push_str("# TYPE dse_reconcile_recheck_capped_total counter\n");
        for (table, n) in &capped {
            out.push_str(&format!(
                "dse_reconcile_recheck_capped_total{{table=\"{}\"}} {n}\n",
                escape_label(table)
            ));
        }
    }
    let trips: Vec<(String, u64)> = RECONCILE_GUARD_TRIPS
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .iter()
        .map(|(k, v)| (k.clone(), *v))
        .collect();
    if !trips.is_empty() {
        out.push_str(
            "# HELP dse_reconcile_watermark_guard_trips_total Reconcile watermark saves refused because they would pass an unverified serial.\n",
        );
        out.push_str("# TYPE dse_reconcile_watermark_guard_trips_total counter\n");
        for (table, n) in &trips {
            out.push_str(&format!(
                "dse_reconcile_watermark_guard_trips_total{{table=\"{}\"}} {n}\n",
                escape_label(table)
            ));
        }
    }
    let dq: Vec<((String, String), u8)> = DQ_STATUS
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .iter()
        .map(|(k, v)| (k.clone(), *v))
        .collect();
    out.push_str(
        "# HELP dse_dq_status Latest DQ result (0 pass, 1 lag, 2 diff, 3 error, 4 inconclusive).\n",
    );
    out.push_str("# TYPE dse_dq_status gauge\n");
    for ((table, check), code) in &dq {
        out.push_str(&format!(
            "dse_dq_status{{table=\"{}\",check=\"{}\"}} {code}\n",
            escape_label(table),
            escape_label(check)
        ));
    }
    let kr: Vec<(String, [u64; 4])> = KEY_RECONCILE
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .iter()
        .map(|(k, v)| (k.clone(), *v))
        .collect();
    if !kr.is_empty() {
        out.push_str("# HELP dse_key_reconcile_keys_checked_total Keys a key reconcile showed equal in Oracle and raw.\n");
        out.push_str("# TYPE dse_key_reconcile_keys_checked_total counter\n");
        out.push_str("# HELP dse_key_reconcile_candidates_total Live raw keys a key reconcile did not find in Oracle.\n");
        out.push_str("# TYPE dse_key_reconcile_candidates_total counter\n");
        out.push_str("# HELP dse_key_reconcile_deleted_total Raw rows a key reconcile soft-deleted after the fresh Oracle confirmation.\n");
        out.push_str("# TYPE dse_key_reconcile_deleted_total counter\n");
        out.push_str("# HELP dse_key_reconcile_guard_trips_total Key reconcile runs stopped by the mass-delete guard (DSE-017).\n");
        out.push_str("# TYPE dse_key_reconcile_guard_trips_total counter\n");
        for (table, v) in &kr {
            let t = escape_label(table);
            for (name, value) in [
                ("dse_key_reconcile_keys_checked_total", v[0]),
                ("dse_key_reconcile_candidates_total", v[1]),
                ("dse_key_reconcile_deleted_total", v[2]),
                ("dse_key_reconcile_guard_trips_total", v[3]),
            ] {
                out.push_str(&format!("{name}{{table=\"{t}\"}} {value}\n"));
            }
        }
    }
    let leader = leader_by_mode();
    if !leader.is_empty() {
        out.push_str(
            "# HELP dse_leader Whether this process holds the coordination leadership (1/0).\n",
        );
        out.push_str("# TYPE dse_leader gauge\n");
        for (mode, (is_leader, _)) in &leader {
            out.push_str(&format!(
                "dse_leader{{mode=\"{}\"}} {}\n",
                escape_label(mode),
                u8::from(*is_leader)
            ));
        }
        out.push_str(
            "# HELP dse_leader_term Highest coordination leader term this process observed.\n",
        );
        out.push_str("# TYPE dse_leader_term gauge\n");
        for (mode, (_, term)) in &leader {
            out.push_str(&format!(
                "dse_leader_term{{mode=\"{}\"}} {term}\n",
                escape_label(mode)
            ));
        }
        out.push_str("# HELP dse_leader_snapshot_loading Whether the leader is blocked loading its durable snapshot (1/0).\n");
        out.push_str("# TYPE dse_leader_snapshot_loading gauge\n");
        for (mode, loading) in snapshot_loading_by_mode() {
            out.push_str(&format!(
                "dse_leader_snapshot_loading{{mode=\"{}\"}} {}\n",
                escape_label(&mode),
                u8::from(loading),
            ));
        }
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    fn line_value(text: &str, prefix: &str) -> Option<f64> {
        text.lines()
            .find_map(|l| l.strip_prefix(prefix))
            .and_then(|v| v.trim().parse().ok())
    }

    #[test]
    fn gss_metrics_are_typed_and_count() {
        // Counters are process-global and other tests may bump them: compare deltas.
        let (sub, steps) = (gss_subdivisions_total(), gss_steps_total());
        record_gss_subdivision();
        record_gss_step();
        record_gss_step();
        assert!(gss_subdivisions_total() > sub);
        assert!(gss_steps_total() >= steps + 2);
        let text = render_prometheus();
        assert!(text.contains("# TYPE dse_gss_subdivisions_total counter\n"));
        assert!(text.contains("# TYPE dse_gss_steps_total counter\n"));
        assert!(text.contains("# TYPE dse_gss_pieces_in_flight gauge\n"));
        assert!(line_value(&text, "dse_gss_subdivisions_total ").unwrap() >= 1.0);
        assert!(line_value(&text, "dse_gss_pieces_in_flight ").unwrap() >= 0.0);
    }

    #[test]
    fn time_capture_gauges_are_typed_and_per_table() {
        set_time_capture("tc_metric_test", 12.5, 3, true);
        let text = render_prometheus();
        for name in [
            "dse_cdc_time_lag_seconds",
            "dse_cdc_time_unsettled_buckets",
            "dse_cdc_time_paused",
        ] {
            assert!(text.contains(&format!("# TYPE {name} gauge\n")), "{name}");
        }
        let t = "{table=\"tc_metric_test\"} ";
        assert_eq!(
            line_value(&text, &format!("dse_cdc_time_lag_seconds{t}")),
            Some(12.5)
        );
        assert_eq!(
            line_value(&text, &format!("dse_cdc_time_unsettled_buckets{t}")),
            Some(3.0)
        );
        assert_eq!(
            line_value(&text, &format!("dse_cdc_time_paused{t}")),
            Some(1.0)
        );
    }

    #[test]
    fn reconcile_recheck_capped_counter_is_typed_and_per_table() {
        record_reconcile_recheck_capped("rc_cap_metric_test");
        record_reconcile_recheck_capped("rc_cap_metric_test");
        let text = render_prometheus();
        assert!(text.contains("# TYPE dse_reconcile_recheck_capped_total counter\n"));
        assert!(
            text.contains("dse_reconcile_recheck_capped_total{table=\"rc_cap_metric_test\"} 2")
        );
        forget_table("rc_cap_metric_test");
        assert_eq!(reconcile_recheck_capped_total("rc_cap_metric_test"), 0);
    }

    #[test]
    fn reconcile_watermark_guard_counter_is_typed_and_per_table() {
        record_reconcile_watermark_guard_trip("rc_guard_metric_test");
        let text = render_prometheus();
        assert!(text.contains("# TYPE dse_reconcile_watermark_guard_trips_total counter\n"));
        assert!(text.contains(
            "dse_reconcile_watermark_guard_trips_total{table=\"rc_guard_metric_test\"} 1"
        ));
        forget_table("rc_guard_metric_test");
        assert_eq!(
            reconcile_watermark_guard_trips_total("rc_guard_metric_test"),
            0
        );
    }

    #[test]
    fn time_dst_ambiguous_counter_is_typed_and_per_table() {
        record_time_dst_ambiguous("tc_dst_metric_test", 2);
        record_time_dst_ambiguous("tc_dst_metric_test", 3);
        let text = render_prometheus();
        assert!(text.contains("# TYPE dse_cdc_time_dst_ambiguous_total counter\n"));
        assert_eq!(
            line_value(
                &text,
                "dse_cdc_time_dst_ambiguous_total{table=\"tc_dst_metric_test\"} "
            ),
            Some(5.0)
        );
        forget_table("tc_dst_metric_test");
        assert_eq!(time_dst_ambiguous_total("tc_dst_metric_test"), 0);
    }

    #[test]
    fn time_seq_ties_counter_is_typed_and_per_table() {
        record_time_seq_ties("tc_tie_metric_test", 2);
        record_time_seq_ties("tc_tie_metric_test", 1);
        let text = render_prometheus();
        assert!(text.contains("# TYPE dse_cdc_time_seq_ties_total counter\n"));
        assert_eq!(
            line_value(
                &text,
                "dse_cdc_time_seq_ties_total{table=\"tc_tie_metric_test\"} "
            ),
            Some(3.0)
        );
        forget_table("tc_tie_metric_test");
        assert_eq!(time_seq_ties_total("tc_tie_metric_test"), 0);
    }

    #[test]
    fn snapshot_loading_is_only_reported_by_an_active_leader() {
        let mode = "snapshot_test";
        let metric = "dse_leader_snapshot_loading{mode=\"snapshot_test\"} ";
        set_leader_with_snapshot_loading(mode, "worker", true, 1, true);
        assert_eq!(line_value(&render_prometheus(), metric), Some(1.0));
        set_leader_with_snapshot_loading(mode, "worker", true, 1, false);
        assert_eq!(line_value(&render_prometheus(), metric), Some(0.0));
        set_leader_with_snapshot_loading(mode, "worker", false, 1, true);
        assert_eq!(line_value(&render_prometheus(), metric), Some(0.0));
        clear_leader(mode, "worker");
        assert_eq!(line_value(&render_prometheus(), metric), None);
    }

    #[test]
    fn leader_gauge_is_any_node_and_max_term_per_mode() {
        let text = render_prometheus();
        assert!(
            !text.contains("dse_leader{mode=\"ops_test\"}"),
            "absent until set"
        );
        set_leader("ops_test", "pod-a", false, 3);
        set_leader("ops_test", "pod-b", true, 4);
        let text = render_prometheus();
        assert!(text.contains("# TYPE dse_leader gauge"));
        assert_eq!(
            line_value(&text, "dse_leader{mode=\"ops_test\"} "),
            Some(1.0)
        );
        assert_eq!(
            line_value(&text, "dse_leader_term{mode=\"ops_test\"} "),
            Some(4.0)
        );
        set_leader("ops_test", "pod-b", false, 5);
        let text = render_prometheus();
        assert_eq!(
            line_value(&text, "dse_leader{mode=\"ops_test\"} "),
            Some(0.0)
        );
        assert_eq!(
            line_value(&text, "dse_leader_term{mode=\"ops_test\"} "),
            Some(5.0)
        );
        clear_leader("ops_test", "pod-a");
        clear_leader("ops_test", "pod-b");
        assert!(!render_prometheus().contains("dse_leader{mode=\"ops_test\"}"));
    }

    #[test]
    fn dq_status_is_the_latest_code_per_table_and_check() {
        set_dq_status("ops_dq_t", "cdc_vs_log", 2);
        set_dq_status("ops_dq_t", "cdc_vs_log", 4);
        set_dq_status("ops_dq_t", "row_count", 0);
        assert_eq!(dq_status("ops_dq_t", "cdc_vs_log"), Some(4));
        let text = render_prometheus();
        assert!(text.contains("# TYPE dse_dq_status gauge"));
        assert_eq!(
            line_value(
                &text,
                "dse_dq_status{table=\"ops_dq_t\",check=\"cdc_vs_log\"} "
            ),
            Some(4.0)
        );
        assert_eq!(
            line_value(
                &text,
                "dse_dq_status{table=\"ops_dq_t\",check=\"row_count\"} "
            ),
            Some(0.0)
        );
    }

    #[test]
    fn counters_increase_and_render() {
        let lost = write_guard_lost_total();
        let apply = stale_token_total(StaleTokenSite::CdcApply);
        record_write_guard_lost();
        record_stale_token(StaleTokenSite::CdcApply);
        record_stale_token(StaleTokenSite::CdcApply);
        // Other tests may bump the process-wide counters concurrently: compare with >=.
        assert!(write_guard_lost_total() > lost);
        assert!(stale_token_total(StaleTokenSite::CdcApply) >= apply + 2);
        let text = render_prometheus();
        assert!(text.contains("# TYPE dse_write_guard_lost_total counter"));
        assert!(text.contains("# TYPE dse_stale_token_total counter"));
        for (_, name) in SITES {
            assert!(
                line_value(&text, &format!("dse_stale_token_total{{site=\"{name}\"}} ")).is_some(),
                "{name} missing"
            );
        }
        assert!(line_value(&text, "dse_write_guard_lost_total ").unwrap() >= (lost + 1) as f64);
    }

    #[test]
    fn switch_hole_gauge_appears_while_open_and_disappears_when_closed() {
        let t = "ops_metrics_test_\"tbl\"";
        let open = "dse_switch_hole_open_seconds{table=\"ops_metrics_test_\\\"tbl\\\"\"} ";
        let fails = "dse_switch_hole_close_failures_total{table=\"ops_metrics_test_\\\"tbl\\\"\"} ";
        assert!(line_value(&render_prometheus(), open).is_none());
        set_switch_hole_open(t, 12.5);
        assert_eq!(line_value(&render_prometheus(), open), Some(12.5));
        assert!(line_value(&render_prometheus(), fails).is_none());
        record_switch_hole_close_failure(t);
        record_switch_hole_close_failure(t);
        set_switch_hole_open(t, 20.0);
        let text = render_prometheus();
        assert_eq!(line_value(&text, open), Some(20.0));
        assert_eq!(line_value(&text, fails), Some(2.0));
        clear_switch_hole(t);
        let text = render_prometheus();
        assert!(line_value(&text, open).is_none());
        assert_eq!(line_value(&text, fails), Some(2.0));
        {
            let _scope = TableMetricsScope(t.to_string());
        }
        assert_eq!(switch_hole_state(t), None);
        assert!(line_value(&render_prometheus(), fails).is_none());
    }

    #[test]
    fn aimd_series_are_typed_per_table_and_forgotten_with_the_stream() {
        let t = "ops_aimd_test";
        set_aimd_batch_size(t, 500);
        record_aimd_backoff(t);
        record_aimd_backoff(t);
        set_oom_paused(t, true);
        let text = render_prometheus();
        assert!(text.contains("# TYPE dse_aimd_backoff_total counter\n"));
        assert!(text.contains("# TYPE dse_oom_paused gauge\n"));
        assert_eq!(
            line_value(&text, "dse_aimd_backoff_total{table=\"ops_aimd_test\"} "),
            Some(2.0)
        );
        assert_eq!(
            line_value(&text, "dse_oom_paused{table=\"ops_aimd_test\"} "),
            Some(1.0)
        );
        assert!(aimd_batch_sizes().contains(&(t.to_string(), 500)));
        set_oom_paused(t, false);
        assert_eq!(aimd_state(t), Some((Some(500), 2, false)));
        {
            let _scope = TableMetricsScope(t.to_string());
        }
        assert_eq!(aimd_state(t), None);
        assert!(!render_prometheus().contains("ops_aimd_test"));
        let lost = stream_lease_lost_total();
        record_stream_lease_lost();
        assert!(stream_lease_lost_total() > lost);
    }

    #[test]
    fn closing_a_hole_without_failures_removes_the_table() {
        let t = "ops_metrics_test_clean";
        set_switch_hole_open(t, -3.0);
        assert_eq!(switch_hole_state(t), Some((Some(0.0), 0)));
        clear_switch_hole(t);
        assert_eq!(switch_hole_state(t), None);
    }

    #[test]
    fn key_reconcile_counters_render() {
        record_key_reconcile("ops_kr_t", 100, 3, 2, false);
        record_key_reconcile("ops_kr_t", 50, 900, 0, true);
        assert_eq!(key_reconcile_totals("ops_kr_t"), [150, 903, 2, 1]);
        let text = render_prometheus();
        assert!(text.contains("# TYPE dse_key_reconcile_guard_trips_total counter"));
        assert!(text.contains("dse_key_reconcile_deleted_total{table=\"ops_kr_t\"} 2\n"));
        assert!(text.contains("dse_key_reconcile_guard_trips_total{table=\"ops_kr_t\"} 1\n"));
    }
}
