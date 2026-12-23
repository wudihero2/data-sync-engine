use super::*;
use std::collections::{BTreeMap, BTreeSet, HashMap};

const S: i64 = 1_000_000;

fn cfg() -> TimeCaptureConfig {
    TimeCaptureConfig {
        bucket: Duration::from_secs(10),
        settle_window: Duration::from_secs(600),
        safety_lag: Duration::from_secs(2),
        max_span: Duration::from_secs(30),
        sweep_interval: Duration::from_secs(15),
    }
}

fn counts(v: &[(i64, u64)]) -> BTreeMap<i64, u64> {
    v.iter().copied().collect()
}

#[test]
fn default_config_is_valid_and_bounded() {
    let c = TimeCaptureConfig::default();
    c.validate().unwrap();
    assert_eq!(c.max_ledger_entries(), 120);
    assert_eq!(
        c.max_commit_lateness(),
        Duration::from_secs(7200 - 60 - 60 - 2)
    );
    cfg().validate().unwrap();
    // serde default fills missing fields
    let parsed: TimeCaptureConfig = serde_json::from_str("{}").unwrap();
    assert_eq!(parsed, c);
}

#[test]
fn config_validation_rejects_bad_shapes() {
    let bad = |f: fn(&mut TimeCaptureConfig)| {
        let mut c = cfg();
        f(&mut c);
        assert!(c.validate().is_err(), "{c:?}");
    };
    bad(|c| c.bucket = Duration::ZERO);
    bad(|c| c.bucket = Duration::from_secs(7)); // does not divide a day
    bad(|c| c.bucket = Duration::from_nanos(1500)); // not whole micros
    bad(|c| c.settle_window = Duration::from_secs(605)); // not a multiple
    bad(|c| c.settle_window = Duration::from_secs(5)); // shorter than bucket
    bad(|c| c.max_span = Duration::ZERO);
    bad(|c| c.max_span = Duration::from_secs(601));
    bad(|c| c.sweep_interval = Duration::ZERO);
    bad(|c| c.safety_lag = Duration::from_secs(600));
    bad(|c| c.sweep_interval = Duration::from_secs(590)); // nothing left to settle
    bad(|c| {
        c.bucket = Duration::from_micros(1);
        c.settle_window = Duration::from_secs(1);
    }); // 1e6 entries > MAX_LEDGER_ENTRIES
}

#[test]
fn capture_mode_defaults_to_serial_and_round_trips() {
    assert_eq!(CdcCaptureMode::default(), CdcCaptureMode::Serial);
    assert_eq!(
        serde_json::to_string(&CdcCaptureMode::Time).unwrap(),
        "\"time\""
    );
    let m: CdcCaptureMode = serde_json::from_str("\"serial\"").unwrap();
    assert_eq!(m, CdcCaptureMode::Serial);
    #[derive(Deserialize)]
    struct Binding {
        #[serde(default)]
        mode: CdcCaptureMode,
    }
    let b: Binding = serde_json::from_str("{}").unwrap();
    assert_eq!(b.mode, CdcCaptureMode::Serial);
}

#[test]
fn bucket_of_floors_negative_values() {
    let c = cfg();
    assert_eq!(bucket_of(0, &c), 0);
    assert_eq!(bucket_of(10 * S - 1, &c), 0);
    assert_eq!(bucket_of(10 * S, &c), 10 * S);
    assert_eq!(bucket_of(-1, &c), -10 * S);
}

#[test]
fn fast_range_respects_safety_lag_and_max_span() {
    let c = cfg();
    let st = TimeCaptureState::new(100 * S);
    assert_eq!(next_fast_range(&st, 101 * S, &c), None); // inside safety lag
    assert_eq!(next_fast_range(&st, 102 * S, &c), None);
    assert_eq!(next_fast_range(&st, 110 * S, &c), Some((100 * S, 108 * S)));
    assert_eq!(next_fast_range(&st, 1000 * S, &c), Some((100 * S, 130 * S)));
    assert_eq!(next_fast_range(&st, 50 * S, &c), None); // clock behind hw
    let mut paused = st.clone();
    paused.paused_reason = Some(PauseReason::RowsDeleted {
        bucket: 0,
        oracle: 0,
        ledger: 1,
    });
    assert_eq!(next_fast_range(&paused, 1000 * S, &c), None);
}

#[test]
fn split_range_covers_exactly_and_is_bounded() {
    assert!(split_range(5, 5, 100, 10).is_empty());
    assert_eq!(split_range(0, 100, 0, 10), vec![(0, 100)]);
    assert_eq!(
        split_range(0, 100, 30, 10),
        vec![(0, 33), (33, 66), (66, 100)]
    );
    assert_eq!(split_range(0, 3, 1000, 1), vec![(0, 1), (1, 2), (2, 3)]);
    assert_eq!(split_range(0, 10_000, u64::MAX, 0).len(), MAX_SPLITS);
    for (lo, hi, est, max) in [(-7, 1001, 99, 7), (i64::MIN, i64::MAX, 500, 3)] {
        let s = split_range(lo, hi, est, max);
        assert!(s.len() <= MAX_SPLITS);
        assert_eq!(s.first().unwrap().0, lo);
        assert_eq!(s.last().unwrap().1, hi);
        assert!(s.windows(2).all(|w| w[0].1 == w[1].0));
        assert!(s.iter().all(|&(a, b)| a < b));
    }
}

#[test]
fn sweep_due_follows_interval_and_clock_steps() {
    let c = cfg();
    let mut st = TimeCaptureState::new(0);
    assert!(sweep_due(&st, 0, &c));
    st.last_sweep_ms = Some(100_000);
    assert!(!sweep_due(&st, 114_999, &c));
    assert!(sweep_due(&st, 115_000, &c));
    assert!(sweep_due(&st, 50_000, &c)); // engine clock went back
    st.paused_reason = Some(PauseReason::RowsDeleted {
        bucket: 0,
        oracle: 0,
        ledger: 1,
    });
    assert!(!sweep_due(&st, 1_000_000, &c));
}

#[test]
fn sweep_window_covers_complete_buckets_inside_settle_window() {
    let c = cfg();
    let mut st = TimeCaptureState::new(1000 * S + 5 * S); // inside bucket 1000 s
    let w = sweep_window(&st, 1010 * S, &c).unwrap();
    assert_eq!(w.first_bucket(), 420 * S); // smallest aligned > 1010 - 600
    assert_eq!(w.hi_inclusive, 1000 * S - 1); // bucket 1000 s is incomplete
    assert_eq!(w.last_bucket(&c), 990 * S);
    st.hw_ts_micros = 1010 * S - 1; // end of bucket 1000 s
    assert_eq!(
        sweep_window(&st, 1010 * S, &c).unwrap().hi_inclusive,
        1010 * S - 1
    );
    // clock behind hw: the window is still anchored at hw
    let w2 = sweep_window(&st, 500 * S, &c).unwrap();
    assert_eq!(w2.first_bucket(), 410 * S);
    // before the first complete bucket below hw only older (empty) buckets qualify
    let w3 = sweep_window(&TimeCaptureState::new(5 * S), 6 * S, &c).unwrap();
    assert_eq!((w3.first_bucket(), w3.hi_inclusive), (-590 * S, -1));
    // hw far behind now: nothing inside the window
    assert!(sweep_window(&TimeCaptureState::new(5 * S), 10_000 * S, &c).is_none());
}

#[test]
fn fast_read_advances_hw_counts_and_rejects_replays() {
    let c = cfg();
    let mut st = TimeCaptureState::new(100 * S);
    let r = next_fast_range(&st, 200 * S, &c).unwrap();
    assert_eq!(r, (100 * S, 130 * S));
    on_fast_read(
        &mut st,
        &c,
        r,
        &counts(&[(100 * S, 3), (120 * S, 2), (110 * S, 0)]),
    )
    .unwrap();
    assert_eq!(st.hw_ts_micros, 130 * S);
    assert_eq!(st.ledger, counts(&[(100 * S, 3), (120 * S, 2)]));
    // replaying the same result is refused and changes nothing
    let before = st.clone();
    assert!(on_fast_read(&mut st, &c, r, &counts(&[(100 * S, 3)])).is_err());
    assert_eq!(st, before);
    // bucket outside the range, unaligned bucket, empty range
    let r2 = (130 * S, 160 * S);
    assert!(on_fast_read(&mut st, &c, r2, &counts(&[(120 * S, 1)])).is_err());
    assert!(on_fast_read(&mut st, &c, r2, &counts(&[(131 * S, 1)])).is_err());
    assert!(on_fast_read(&mut st, &c, (130 * S, 130 * S), &BTreeMap::new()).is_err());
    assert_eq!(st, before);
    // the bucket holding lo + 1 and an adding to an existing bucket
    on_fast_read(&mut st, &c, r2, &counts(&[(130 * S, 1)])).unwrap();
    on_fast_read(&mut st, &c, (160 * S, 165 * S), &counts(&[(160 * S, 1)])).unwrap();
    on_fast_read(&mut st, &c, (165 * S, 170 * S), &counts(&[(160 * S, 4)])).unwrap();
    assert_eq!(st.ledger[&(160 * S)], 5);
    st.validate(&c).unwrap();
}

#[test]
fn fast_read_prunes_old_buckets_and_stays_bounded() {
    let c = cfg();
    let mut st = TimeCaptureState::new(0);
    let mut now = 0;
    for _ in 0..1000 {
        now += 7 * S;
        while let Some(r) = next_fast_range(&st, now, &c) {
            let b = bucket_of(r.1, &c);
            on_fast_read(&mut st, &c, r, &counts(&[(b, 1)])).unwrap();
            assert!(st.ledger.len() <= c.max_ledger_entries());
            st.validate(&c).unwrap();
        }
    }
    assert_eq!(st.ledger.len(), c.max_ledger_entries());
}

#[test]
fn sweep_classifies_buckets_and_pauses_on_deletion() {
    let c = cfg();
    let mut st = TimeCaptureState::new(0);
    on_fast_read(
        &mut st,
        &c,
        (0, 30 * S),
        &counts(&[(0, 5), (10 * S, 5), (20 * S, 5)]),
    )
    .unwrap();
    let w = sweep_window(&st, 40 * S, &c).unwrap();
    assert_eq!(w.hi_inclusive, 30 * S - 1);
    // late commit in bucket 0, all good in 10, nothing new in 20
    let out = on_sweep(
        &mut st,
        &c,
        &w,
        1,
        &counts(&[(0, 6), (10 * S, 5), (20 * S, 5)]),
    )
    .unwrap();
    assert_eq!(out.mismatched_buckets, vec![(0, 6, 5)]);
    assert!(out.deleted_buckets.is_empty());
    assert_eq!(out.settled, vec![10 * S, 20 * S]);
    assert!(!st.is_paused());
    assert_eq!(st.last_sweep_ms, Some(1));
    // backfill: log had 5 distinct, 1 added
    assert!(on_backfill(&mut st, &c, 0, 5, 1).unwrap());
    assert_eq!(st.ledger[&0], 6);
    // a deleted row (bucket 10 missing from Oracle entirely) pauses and never settles
    let out = on_sweep(&mut st, &c, &w, 2, &counts(&[(0, 6), (20 * S, 5)])).unwrap();
    assert_eq!(out.deleted_buckets, vec![(10 * S, 0, 5)]);
    assert!(!out.settled.contains(&(10 * S)));
    assert_eq!(
        st.paused_reason,
        Some(PauseReason::RowsDeleted {
            bucket: 10 * S,
            oracle: 0,
            ledger: 5
        })
    );
    assert!(!sweep_due(&st, 1_000_000, &c));
    assert_eq!(next_fast_range(&st, 1_000_000 * S, &c), None);
    // frozen: no pruning even when the window has long passed
    let frozen = st.clone();
    let late = sweep_window(&st, 10_000 * S, &c);
    assert!(late.is_none());
    assert_eq!(st, frozen);
    // the operator re-baselines and capture resumes
    rebaseline(&mut st, &c, &w, &counts(&[(0, 6), (20 * S, 5)])).unwrap();
    assert!(!st.is_paused());
    assert_eq!(st.ledger, counts(&[(0, 6), (20 * S, 5)]));
}

#[test]
fn sweep_rejects_bad_inputs_without_changes() {
    let c = cfg();
    let mut st = TimeCaptureState::new(0);
    on_fast_read(&mut st, &c, (0, 30 * S), &counts(&[(0, 1)])).unwrap();
    let w = sweep_window(&st, 40 * S, &c).unwrap();
    let before = st.clone();
    assert!(on_sweep(&mut st, &c, &w, 1, &counts(&[(5 * S, 1)])).is_err());
    assert!(on_sweep(&mut st, &c, &w, 1, &counts(&[(30 * S, 1)])).is_err());
    assert!(on_backfill(&mut st, &c, 30 * S, 0, 1).is_err()); // incomplete bucket
    assert!(on_backfill(&mut st, &c, 3, 0, 1).is_err()); // unaligned
    assert_eq!(st, before);
}

#[test]
fn sweep_ages_out_buckets_and_ignores_stale_backfills() {
    let c = cfg();
    let mut st = TimeCaptureState::new(0);
    on_fast_read(&mut st, &c, (0, 30 * S), &counts(&[(0, 1), (20 * S, 1)])).unwrap();
    let w = sweep_window(&st, 615 * S, &c).unwrap();
    assert_eq!(w.first_bucket(), 20 * S);
    let out = on_sweep(&mut st, &c, &w, 1, &counts(&[(20 * S, 1)])).unwrap();
    assert_eq!(out.aged_out, vec![0]);
    assert_eq!(out.settled, vec![20 * S]);
    let mut st2 = TimeCaptureState::new(700 * S);
    assert!(!on_backfill(&mut st2, &c, 0, 0, 1).unwrap());
    assert!(st2.ledger.is_empty());
}

#[test]
fn state_round_trips_through_json_and_validates() {
    let c = cfg();
    let mut st = TimeCaptureState::new(0);
    on_fast_read(&mut st, &c, (0, 30 * S), &counts(&[(0, 1), (20 * S, 7)])).unwrap();
    st.paused_reason = Some(PauseReason::RowsDeleted {
        bucket: 0,
        oracle: 0,
        ledger: 1,
    });
    let json = serde_json::to_string(&st).unwrap();
    let back: TimeCaptureState = serde_json::from_str(&json).unwrap();
    assert_eq!(back, st);
    back.validate(&c).unwrap();
    let mut bad = st.clone();
    bad.ledger.insert(5, 1);
    assert!(bad.validate(&c).is_err());
    let mut bad = st;
    bad.ledger.insert(40 * S, 1); // above hw
    assert!(bad.validate(&c).is_err());
}

#[test]
fn order_value_and_seq_composition() {
    assert_eq!(order_value(1_234, None).unwrap(), 1_234);
    assert_eq!(order_value(1_234, Some(99)).unwrap(), 99);
    assert!(order_value(-1, None).is_err());
    let b = time_seq(3, 500, None, 0).unwrap();
    let u = time_seq(3, 500, None, 1).unwrap();
    assert!(u > b, "U beats B at the same timestamp");
    assert!(time_seq(3, 501, None, 0).unwrap() > u);
    assert!(time_seq(4, 0, None, 0).unwrap() > time_seq(3, i64::MAX, None, 1).unwrap());
    assert_eq!(seq::decode(u).unwrap(), (3, 500, 1));
}

/// Review TC-2 (b): statements of one transaction share an SCN; `(SCN, created_at, sub)`
/// orders them. A -> B -> A in one transaction: B1(A) U1(B) at t1, B2(B) U2(A) at t2 > t1.
#[test]
fn scn_seq_orders_statements_of_one_transaction() {
    let scn = Some(7_000_000_000);
    let (t1, t2) = (1_766_000_000_000_001, 1_766_000_000_000_045);
    let b1 = time_seq(2, t1, scn, 0).unwrap();
    let u1 = time_seq(2, t1, scn, 1).unwrap();
    let b2 = time_seq(2, t2, scn, 0).unwrap();
    let u2 = time_seq(2, t2, scn, 1).unwrap();
    assert!(b1 < u1 && u1 < b2 && b2 < u2);
    // key B: its tombstone B2 beats its insert U1; key A: U2 beats B1
    assert!(b2 > u1 && u2 > b1);
    // a later SCN wins whatever the clock says (RAC skew), and the epoch dominates
    assert!(time_seq(2, 0, Some(7_000_000_001), 0).unwrap() > u2);
    assert!(time_seq(3, 0, Some(1), 0).unwrap() > time_seq(2, t2, Some((1 << 48) - 1), 1).unwrap());
    assert_eq!(seq::decode_scn_time(u2).unwrap(), (2, 7_000_000_000, t2, 1));
    // SCN beyond 2^48 is refused, never truncated
    assert!(time_seq(2, t1, Some(1 << 48), 0).is_err());
    // without SCN the encoding is unchanged
    assert_eq!(
        time_seq(2, t1, None, 1).unwrap(),
        seq::encode(2, t1 as u64, 1).unwrap()
    );
}

#[test]
fn missing_rowids_sorted_and_deduped() {
    let o = ["c", "a", "b", "a", "d"].map(String::from);
    let d = ["b", "x"].map(String::from);
    assert_eq!(
        missing_rowids(&o, &d),
        ["a", "c", "d"].map(String::from).to_vec()
    );
    assert!(missing_rowids::<u32>(&[], &[1]).is_empty());
}

#[test]
fn rowid_chunks_use_fixed_shapes() {
    assert!(rowid_bind_chunks::<String>(&[]).is_empty());
    for n in [1usize, 15, 16, 17, 64, 65, 256, 257, 1000] {
        let v: Vec<String> = (0..n).map(|i| format!("AAA{i:05}")).collect();
        let chunks = rowid_bind_chunks(&v);
        assert!(chunks.iter().all(|c| ROWID_BIND_BUCKETS.contains(&c.len())));
        let distinct: BTreeSet<&String> = chunks.iter().flatten().collect();
        assert_eq!(distinct.len(), n);
        assert_eq!(chunks.len(), n.div_ceil(256));
    }
}

// ---------------------------------------------------------------------------------------
// Simulation: random workload against a fake queue table, fake log and fake raw.
// ---------------------------------------------------------------------------------------

struct Rng(u64);
impl Rng {
    fn next(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9E37_79B9_7F4A_7C15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        z ^ (z >> 31)
    }
    fn range(&mut self, lo: i64, hi: i64) -> i64 {
        lo + (self.next() % (hi - lo + 1) as u64) as i64
    }
    fn chance(&mut self, p: f64) -> bool {
        (self.next() % 1_000_000) as f64 / 1_000_000.0 < p
    }
}

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
enum Op {
    I,
    U,
    B,
    D,
}
/// Mirrors `CdcOp::seq_sub_order` in dse-engine: `U` = 1, others 0.
fn sub_order(op: Op) -> u32 {
    u32::from(op == Op::U)
}

#[derive(Clone, Debug)]
struct QRow {
    rowid: u64,
    ts: i64,
    scn: u64,
    op: Op,
    key: u32,
    val: u64,
}

struct Txn {
    id: u64,
    rows: Vec<QRow>,
    keys: BTreeSet<u32>,
    commit_at: i64,
}

#[derive(Clone, Copy)]
struct SimOpts {
    with_b: bool,
    use_scn: bool,
    sweeps: bool,
}

const KEYS: u32 = 120;
const MAX_ROWS_PER_SPLIT: u64 = 40;
const MAX_BACK_TOTAL: i64 = 40 * S;
const MAX_OUTAGE: i64 = 60 * S;
const MAX_STEP: i64 = 3 * S;

struct Source {
    opts: SimOpts,
    /// committed queue rows by (CDC_CREATED_AT, ROWID)
    queue: BTreeMap<(i64, u64), QRow>,
    business: BTreeMap<u32, u64>,
    locks: HashMap<u32, u64>,
    last_ts: HashMap<u32, i64>,
    open: Vec<Txn>,
    next_rowid: u64,
    next_txn: u64,
    scn: u64,
    late_commits: usize,
}

impl Source {
    fn free(&self, key: u32, txn: u64, ts: i64) -> bool {
        self.locks.get(&key).is_none_or(|&t| t == txn)
            // Without SCN, a clock stepped back could order a later change before an
            // earlier one (documented limitation); the workload avoids that case.
            && (self.opts.use_scn || self.last_ts.get(&key).is_none_or(|&t| t < ts))
    }
    fn pick(&self, rng: &mut Rng, txn: u64, ts: i64, exists: bool) -> Option<u32> {
        (0..8)
            .map(|_| rng.range(0, i64::from(KEYS) - 1) as u32)
            .find(|&k| self.business.contains_key(&k) == exists && self.free(k, txn, ts))
    }
    fn push(&mut self, t: &mut Txn, ts: i64, scn: u64, op: Op, key: u32, val: u64) {
        self.next_rowid += 1;
        t.rows.push(QRow {
            rowid: self.next_rowid,
            ts,
            scn,
            op,
            key,
            val,
        });
        t.keys.insert(key);
        self.locks.insert(key, t.id);
        self.last_ts.insert(key, ts);
    }
    fn start_txn(&mut self, rng: &mut Rng, true_now: i64, db_now: i64, max_late: i64) {
        self.next_txn += 1;
        let mut t = Txn {
            id: self.next_txn,
            rows: vec![],
            keys: BTreeSet::new(),
            commit_at: 0,
        };
        let mut ts = db_now;
        for _ in 0..rng.range(1, 4) {
            ts += rng.range(1, 50);
            self.scn += 1;
            let scn = self.scn;
            let val = rng.next();
            let r = rng.range(0, 99);
            if r < 30 {
                if let Some(k) = self.pick(rng, t.id, ts, false) {
                    self.push(&mut t, ts, scn, Op::I, k, val);
                    self.business.insert(k, val);
                }
            } else if r < 85 {
                let Some(k) = self.pick(rng, t.id, ts, true) else {
                    continue;
                };
                let old = self.business[&k];
                if self.opts.with_b {
                    let new_key = if rng.chance(0.3) {
                        self.pick(rng, t.id, ts, false).unwrap_or(k)
                    } else {
                        k
                    };
                    // the trigger writes B then U; both may share the timestamp and SCN
                    self.push(&mut t, ts, scn, Op::B, k, old);
                    let ts_u = ts + rng.range(0, 1);
                    self.push(&mut t, ts_u, scn, Op::U, new_key, val);
                    ts = ts_u;
                    self.business.remove(&k);
                    self.business.insert(new_key, val);
                } else {
                    self.push(&mut t, ts, scn, Op::U, k, val);
                    self.business.insert(k, val);
                }
            } else if let Some(k) = self.pick(rng, t.id, ts, true) {
                let old = self.business[&k];
                self.push(&mut t, ts, scn, Op::D, k, old);
                self.business.remove(&k);
            }
        }
        if t.rows.is_empty() {
            return;
        }
        t.commit_at = if rng.chance(0.06) {
            self.late_commits += 1;
            true_now + rng.range(S, max_late)
        } else {
            true_now + rng.range(0, 2 * S)
        };
        self.open.push(t);
    }
    fn commit_due(&mut self, true_now: i64) {
        let (due, open): (Vec<Txn>, Vec<Txn>) = std::mem::take(&mut self.open)
            .into_iter()
            .partition(|t| t.commit_at <= true_now);
        self.open = open;
        for t in due {
            for k in &t.keys {
                self.locks.remove(k);
            }
            for r in t.rows {
                self.queue.insert((r.ts, r.rowid), r);
            }
        }
    }
    fn rows_in(&self, lo: i64, hi: i64) -> impl Iterator<Item = &QRow> {
        self.queue
            .range((lo + 1, 0)..=(hi, u64::MAX))
            .map(|(_, r)| r)
    }
}

struct Engine {
    cfg: TimeCaptureConfig,
    state: TimeCaptureState,
    checkpoint: String,
    /// the log: at-least-once, duplicates allowed
    log: Vec<QRow>,
    log_rowids: BTreeMap<i64, BTreeSet<u64>>,
    crashes: usize,
    backfilled: u64,
    max_ledger: usize,
    max_checkpoint_bytes: usize,
}

impl Engine {
    fn new(cfg: TimeCaptureConfig, hw: i64) -> Self {
        let state = TimeCaptureState::new(hw);
        let checkpoint = serde_json::to_string(&state).unwrap();
        Self {
            cfg,
            state,
            checkpoint,
            log: vec![],
            log_rowids: BTreeMap::new(),
            crashes: 0,
            backfilled: 0,
            max_ledger: 0,
            max_checkpoint_bytes: 0,
        }
    }
    fn ship(&mut self, rows: &[QRow]) {
        for r in rows {
            self.log.push(r.clone());
            self.log_rowids
                .entry(bucket_of(r.ts, &self.cfg))
                .or_default()
                .insert(r.rowid);
        }
    }
    fn check_bound(&mut self) {
        self.state.validate(&self.cfg).unwrap();
        assert!(self.state.ledger.len() <= self.cfg.max_ledger_entries());
        self.max_ledger = self.max_ledger.max(self.state.ledger.len());
    }
    /// Crash: lose memory and restore from the last checkpoint.
    fn crash(&mut self) {
        self.crashes += 1;
        self.state = serde_json::from_str(&self.checkpoint).unwrap();
        self.state.validate(&self.cfg).unwrap();
    }
    fn maybe_checkpoint(&mut self, rng: &mut Rng) {
        if rng.chance(0.7) {
            self.checkpoint = serde_json::to_string(&self.state).unwrap();
            self.max_checkpoint_bytes = self.max_checkpoint_bytes.max(self.checkpoint.len());
        }
    }
    fn step(&mut self, src: &Source, rng: &mut Rng, db_now: i64, now_ms: i64, sweeps: bool) {
        let cfg = self.cfg.clone();
        let mut rounds = 0;
        while let Some((lo, hi)) = next_fast_range(&self.state, db_now, &cfg) {
            rounds += 1;
            assert!(rounds < 100, "fast path does not converge");
            assert!(hi - lo <= micros(cfg.max_span));
            let est = src.rows_in(lo, hi).count() as u64;
            let splits = split_range(lo, hi, est, MAX_ROWS_PER_SPLIT);
            assert!(splits.len() <= MAX_SPLITS);
            let mut by_bucket = BTreeMap::new();
            let mut crashed = false;
            for &(a, b) in &splits {
                let rows: Vec<QRow> = src.rows_in(a, b).cloned().collect();
                self.ship(&rows); // each split is its own log transaction
                for r in &rows {
                    *by_bucket.entry(bucket_of(r.ts, &cfg)).or_insert(0) += 1;
                }
                if rng.chance(0.01) {
                    crashed = true;
                    break;
                }
            }
            if crashed {
                self.crash();
                continue;
            }
            on_fast_read(&mut self.state, &cfg, (lo, hi), &by_bucket).unwrap();
            self.check_bound();
            self.maybe_checkpoint(rng);
        }
        if !sweeps || !sweep_due(&self.state, now_ms, &cfg) {
            return;
        }
        let Some(w) = sweep_window(&self.state, db_now, &cfg) else {
            return;
        };
        let mut oracle = BTreeMap::new();
        for r in src.rows_in(w.lo_exclusive, w.hi_inclusive) {
            *oracle.entry(bucket_of(r.ts, &cfg)).or_insert(0u64) += 1;
        }
        let out = on_sweep(&mut self.state, &cfg, &w, now_ms, &oracle).unwrap();
        assert!(out.deleted_buckets.is_empty(), "{out:?}");
        for &(b, _, _) in &out.mismatched_buckets {
            let end = b + cfg.bucket_micros() - 1;
            let o: Vec<u64> = src.rows_in(b - 1, end).map(|r| r.rowid).collect();
            let d: Vec<u64> = self
                .log_rowids
                .get(&b)
                .map(|s| s.iter().copied().collect())
                .unwrap_or_default();
            let missing = missing_rowids(&o, &d);
            let mut fetched = vec![];
            for chunk in rowid_bind_chunks(&missing) {
                assert!(ROWID_BIND_BUCKETS.contains(&chunk.len()));
                let want: BTreeSet<u64> = chunk.into_iter().collect();
                fetched.extend(
                    src.rows_in(b - 1, end)
                        .filter(|r| want.contains(&r.rowid))
                        .cloned(),
                );
            }
            assert_eq!(fetched.len(), missing.len());
            self.ship(&fetched);
            self.backfilled += fetched.len() as u64;
            if rng.chance(0.05) {
                self.crash();
                return;
            }
            on_backfill(
                &mut self.state,
                &cfg,
                b,
                d.len() as u64,
                fetched.len() as u64,
            )
            .unwrap();
        }
        self.check_bound();
        self.maybe_checkpoint(rng);
    }
}

#[derive(Debug)]
struct SimReport {
    lost: Vec<u64>,
    raw_matches: bool,
    late_commits: usize,
    backfilled: u64,
    crashes: usize,
    max_ledger: usize,
    max_checkpoint_bytes: usize,
    queue_rows: usize,
}

fn simulate(seed: u64, opts: SimOpts) -> SimReport {
    let cfg = cfg();
    cfg.validate().unwrap();
    let margin = cfg.bucket_micros()
        + micros(cfg.sweep_interval)
        + micros(cfg.safety_lag)
        + MAX_OUTAGE
        + MAX_STEP
        + MAX_BACK_TOTAL
        + 5 * S;
    let max_late = cfg.settle_micros() - margin;
    let mut rng = Rng(seed);
    let start = 1_800_000_000 * S; // 2027-01-15
    let mut true_now = start;
    let mut offset = 0i64; // db clock = true clock + offset (NTP steps only go back here)
    let mut src = Source {
        opts,
        queue: BTreeMap::new(),
        business: BTreeMap::new(),
        locks: HashMap::new(),
        last_ts: HashMap::new(),
        open: vec![],
        next_rowid: 0,
        next_txn: 0,
        scn: 1000,
        late_commits: 0,
    };
    let mut eng = Engine::new(cfg.clone(), start);
    let workload_end = start + 900 * S;
    let mut outage_until = 0;
    let mut quiet_until = 0;
    let mut burst_until = 0;
    loop {
        true_now += rng.range(S / 5, MAX_STEP);
        let db_now = true_now + offset;
        let writing = true_now < workload_end;
        if writing {
            if true_now >= quiet_until && true_now >= burst_until {
                if rng.chance(0.01) {
                    quiet_until = true_now + rng.range(60 * S, 240 * S); // empty period
                } else if rng.chance(0.01) {
                    burst_until = true_now + rng.range(20 * S, 50 * S);
                }
            }
            let n = if true_now < quiet_until {
                0
            } else if true_now < burst_until {
                rng.range(10, 30)
            } else {
                rng.range(0, 3)
            };
            for _ in 0..n {
                src.start_txn(&mut rng, true_now, db_now, max_late);
            }
            let room = MAX_BACK_TOTAL + offset; // total backwards steps stay bounded
            if room >= S && rng.chance(0.004) {
                offset -= rng.range(S, room);
            }
        }
        src.commit_due(true_now);
        if rng.chance(0.003) {
            outage_until = true_now + rng.range(10 * S, MAX_OUTAGE); // engine down: burst > max_span
        }
        if true_now >= outage_until {
            eng.step(
                &src,
                &mut rng,
                true_now + offset,
                true_now / 1000,
                opts.sweeps,
            );
        }
        let drained = !writing && src.open.is_empty();
        if drained && true_now > workload_end + max_late + margin {
            break;
        }
    }
    let shipped: BTreeSet<u64> = eng.log.iter().map(|r| r.rowid).collect();
    let lost: Vec<u64> = src
        .queue
        .values()
        .map(|r| r.rowid)
        .filter(|id| !shipped.contains(id))
        .collect();
    // apply the log to a fake raw keyed by business key, in a shuffled order, using __seq
    let mut log = eng.log.clone();
    for i in (1..log.len()).rev() {
        log.swap(i, (rng.next() % (i as u64 + 1)) as usize);
    }
    let mut raw: BTreeMap<u32, (i128, bool, u64)> = BTreeMap::new();
    for r in &log {
        let s = time_seq(1, r.ts, opts.use_scn.then_some(r.scn), sub_order(r.op)).unwrap();
        let deleted = matches!(r.op, Op::B | Op::D);
        let e = raw.entry(r.key).or_insert((i128::MIN, true, 0));
        if s >= e.0 {
            *e = (s, deleted, r.val);
        }
    }
    let live: BTreeMap<u32, u64> = raw
        .into_iter()
        .filter(|(_, (_, d, _))| !d)
        .map(|(k, (_, _, v))| (k, v))
        .collect();
    SimReport {
        raw_matches: live == src.business,
        lost,
        late_commits: src.late_commits,
        backfilled: eng.backfilled,
        crashes: eng.crashes,
        max_ledger: eng.max_ledger,
        max_checkpoint_bytes: eng.max_checkpoint_bytes,
        queue_rows: src.queue.len(),
    }
}

#[test]
fn simulation_never_loses_a_row() {
    let c = cfg();
    let mut totals = (0usize, 0u64, 0usize, 0usize);
    for seed in 1..=2u64 {
        for (with_b, use_scn) in [(true, false), (false, false), (true, true), (false, true)] {
            let opts = SimOpts {
                with_b,
                use_scn,
                sweeps: true,
            };
            let r = simulate(
                seed * 7919 + u64::from(with_b) * 2 + u64::from(use_scn),
                opts,
            );
            assert!(
                r.lost.is_empty(),
                "seed {seed} b={with_b} scn={use_scn}: {r:?}"
            );
            assert!(r.raw_matches, "seed {seed} b={with_b} scn={use_scn}: {r:?}");
            assert!(r.max_ledger <= c.max_ledger_entries());
            // 60 buckets × (key ≤ 20 + value ≤ 20 + punctuation) + fixed fields
            assert!(r.max_checkpoint_bytes <= 60 * 45 + 200, "{r:?}");
            totals.0 += r.late_commits;
            totals.1 += r.backfilled;
            totals.2 += r.crashes;
            totals.3 += r.queue_rows;
        }
    }
    // the workload really exercised late commits, backfills and crashes
    eprintln!("late commits, backfilled, crashes, queue rows: {totals:?}");
    assert!(totals.0 > 25 && totals.1 > 25 && totals.2 > 5, "{totals:?}");
    assert!(totals.3 > 5_000, "{totals:?}");
}

#[test]
fn simulation_without_sweeps_loses_late_rows() {
    // Negative control: the fast path alone misses late commits, so the sweep is what
    // makes the simulation pass.
    let r = simulate(
        42,
        SimOpts {
            with_b: true,
            use_scn: false,
            sweeps: false,
        },
    );
    assert!(r.late_commits > 0);
    assert!(!r.lost.is_empty(), "{r:?}");
}

#[test]
fn deletion_inside_the_window_pauses_and_never_settles() {
    let c = cfg();
    let mut rng = Rng(9);
    let mut queue: BTreeMap<(i64, u64), u64> = BTreeMap::new();
    let mut st = TimeCaptureState::new(0);
    let mut deleted = false;
    let mut paused_at = None;
    for step in 1..=400i64 {
        let now = step * S;
        for _ in 0..rng.range(0, 3) {
            let id = rng.next();
            queue.insert((now - rng.range(0, S), id), id);
        }
        if step == 100 {
            // purge violation: delete an already shipped row inside the window
            let key = *queue.range((40 * S, 0)..).next().unwrap().0;
            queue.remove(&key);
            deleted = true;
        }
        if let Some(r) = next_fast_range(&st, now, &c) {
            let mut by = BTreeMap::new();
            for (&(ts, _), _) in queue.range((r.0 + 1, 0)..=(r.1, u64::MAX)) {
                *by.entry(bucket_of(ts, &c)).or_insert(0) += 1;
            }
            on_fast_read(&mut st, &c, r, &by).unwrap();
        }
        if sweep_due(&st, now / 1000, &c)
            && let Some(w) = sweep_window(&st, now, &c)
        {
            let mut by = BTreeMap::new();
            for (&(ts, _), _) in queue.range((w.lo_exclusive + 1, 0)..=(w.hi_inclusive, u64::MAX)) {
                *by.entry(bucket_of(ts, &c)).or_insert(0) += 1;
            }
            let out = on_sweep(&mut st, &c, &w, now / 1000, &by).unwrap();
            assert!(out.mismatched_buckets.is_empty());
            if deleted {
                assert_eq!(out.deleted_buckets.len(), 1);
                assert!(!out.settled.contains(&out.deleted_buckets[0].0));
                paused_at = Some(step);
            } else {
                assert!(out.deleted_buckets.is_empty());
            }
        }
        if paused_at.is_some() {
            assert!(st.is_paused());
        }
    }
    assert!(paused_at.unwrap() < 120);
    let reason = st.paused_reason.clone().unwrap();
    let PauseReason::RowsDeleted {
        bucket,
        oracle,
        ledger,
    } = reason
    else {
        panic!("{reason:?}")
    };
    assert!((40 * S..100 * S).contains(&bucket));
    assert_eq!(oracle + 1, ledger);
    assert!(
        st.ledger.contains_key(&bucket),
        "a paused bucket is never pruned"
    );
}

#[test]
fn capture_spec_defaults_and_validation() {
    let s = CdcCaptureSpec::default();
    assert!(s.is_default());
    assert_eq!(s.mode, CdcCaptureMode::Serial);
    assert_eq!(serde_json::to_string(&s).unwrap(), r#"{"mode":"serial"}"#);
    let back: CdcCaptureSpec = serde_json::from_str("{}").unwrap();
    assert_eq!(back, s);
    let t = CdcCaptureSpec::time();
    let c = t.time_config().unwrap();
    assert_eq!(c.bucket, TIME_CAPTURE_BUCKET);
    assert_eq!(c.settle_window, Duration::from_secs(7200));
    let custom: CdcCaptureSpec = serde_json::from_str(
        r#"{"mode":"time","settle_window_secs":600,"sweep_interval_secs":30,"safety_lag_ms":500,"max_span_secs":60}"#,
    )
    .unwrap();
    let c = custom.time_config().unwrap();
    assert_eq!(c.settle_window, Duration::from_secs(600));
    let scn: CdcCaptureSpec =
        serde_json::from_str(r#"{"mode":"time","scn_column":"CDC_SCN"}"#).unwrap();
    scn.validate().unwrap();
    assert_eq!(c.safety_lag, Duration::from_millis(500));
    for bad in [
        r#"{"settle_window_secs":90}"#, // not a multiple of the 60 s bucket
        r#"{"settle_window_secs":60}"#, // nothing left after bucket + sweep + safety
        r#"{"max_span_secs":0}"#,
        r#"{"sweep_interval_secs":0}"#,
        r#"{"max_span_secs":7201}"#,
        r#"{"scn_column":"CDC_SCN"}"#, // SCN ordering is a time-mode setting
        r#"{"mode":"time","scn_column":"CDC SCN"}"#,
        r#"{"mode":"time","scn_column":""}"#,
    ] {
        let s: CdcCaptureSpec = serde_json::from_str(bad).unwrap();
        assert!(s.validate().is_err(), "{bad}");
    }
}

#[test]
fn dst_fall_back_native_local_sweep_converges_without_false_pause() {
    // Simulate America/Los_Angeles 2026-11-01 autumn fall-back in native source-local micros:
    //   00:55..01:59 (1st occurrence, PDT) -> clock steps back to 01:00 (2nd occurrence, PST)
    //   -> 02:00..02:10 (PST).
    // With native local bucket keys, fast path pauses advancing hw while db_now <= hw,
    // sweep_window keeps the repeated 01:00..01:59 buckets inside the 2h settle_window,
    // and 2nd-occurrence rows are detected as oracle > ledger and backfilled cleanly.
    let cfg = TimeCaptureConfig::default(); // 1 min bucket, 2 h settle, 2 s safety, 5 min max_span
    let base = 1_793_491_200_000_000i64; // 2026-11-01 00:00:00 naive-as-micros
    let min = |m: i64| base + m * 60 * S;

    let mut st = TimeCaptureState::new(min(50));
    let mut oracle_rows: BTreeMap<i64, Vec<&'static str>> = BTreeMap::new();

    // 1st occurrence (PDT): rows at 00:55, 01:15, 01:45
    oracle_rows.entry(min(55)).or_default().push("RID_0055");
    oracle_rows.entry(min(75)).or_default().push("RID_0115_PDT");
    oracle_rows
        .entry(min(105))
        .or_default()
        .push("RID_0145_PDT");

    // Advance fast path up to 01:59 (local)
    let now = min(120); // 02:00:00 right before fall-back
    while let Some(r) = next_fast_range(&st, now, &cfg) {
        let mut by = BTreeMap::new();
        for (&bkt, rids) in &oracle_rows {
            if bkt > r.0 && bkt <= r.1 {
                by.insert(bkt, rids.len() as u64);
            }
        }
        on_fast_read(&mut st, &cfg, r, &by).unwrap();
    }
    assert_eq!(st.hw_ts_micros, now - 2 * S);
    assert_eq!(st.ledger.get(&min(75)), Some(&1));
    assert_eq!(st.ledger.get(&min(105)), Some(&1));

    // Fall-back! Local clock steps back 1 hour to 01:00 -> 01:46 (2nd occurrence, PST).
    // Two new rows arrive in local buckets 01:15 and 01:45.
    oracle_rows.entry(min(75)).or_default().push("RID_0115_PST");
    oracle_rows
        .entry(min(105))
        .or_default()
        .push("RID_0145_PST");

    let db_now_pst = min(106); // 01:46 PST (< hw = 01:59:58)
    assert_eq!(
        next_fast_range(&st, db_now_pst, &cfg),
        None,
        "fast range must not invert when local clock steps back at DST fall-back"
    );

    // Sweep still covers (hw - 2h, last complete bucket <= hw], catching both 2nd-occurrence rows!
    let w = sweep_window(&st, db_now_pst, &cfg).unwrap();
    let oracle_counts: BTreeMap<i64, u64> = oracle_rows
        .iter()
        .filter(|(b, _)| **b > w.lo_exclusive && **b <= w.hi_inclusive)
        .map(|(b, r)| (*b, r.len() as u64))
        .collect();
    let out = on_sweep(&mut st, &cfg, &w, 100_000, &oracle_counts).unwrap();
    assert!(out.deleted_buckets.is_empty(), "must never false-pause");
    assert_eq!(
        out.mismatched_buckets,
        vec![(min(75), 2, 1), (min(105), 2, 1)]
    );

    // Backfill converges both buckets to 2 distinct ROWIDs (1 already in Doris + 1 added).
    on_backfill(&mut st, &cfg, min(75), 1, 1).unwrap();
    on_backfill(&mut st, &cfg, min(105), 1, 1).unwrap();
    assert!(!st.is_paused());
    assert_eq!(st.ledger.get(&min(75)), Some(&2));
    assert_eq!(st.ledger.get(&min(105)), Some(&2));

    // Clock reaches 02:06 PST -> fast path resumes cleanly and picks up 02:05 row.
    oracle_rows
        .entry(min(125))
        .or_default()
        .push("RID_0205_PST");
    let now_after = min(126);
    while let Some(r) = next_fast_range(&st, now_after, &cfg) {
        let mut by = BTreeMap::new();
        for (&bkt, rids) in &oracle_rows {
            if bkt > r.0 && bkt <= r.1 {
                by.insert(bkt, rids.len() as u64);
            }
        }
        on_fast_read(&mut st, &cfg, r, &by).unwrap();
    }
    assert_eq!(st.ledger.get(&min(125)), Some(&1));
    st.validate(&cfg).unwrap();
}

#[test]
fn dst_spring_forward_gap_advances_cleanly() {
    // America/Los_Angeles 2026-03-08 spring-forward: 01:59:59 -> 03:00:00 (02:00..02:59 empty).
    let cfg = TimeCaptureConfig::default();
    let base = 1_772_928_000_000_000i64; // 2026-03-08 00:00:00 naive-as-micros
    let min = |m: i64| base + m * 60 * S;

    let mut st = TimeCaptureState::new(min(110)); // 01:50
    let oracle_rows: BTreeMap<i64, u64> = BTreeMap::from([(min(115), 1), (min(185), 1)]); // 01:55, 03:05
    let db_now = min(186); // 03:06
    let mut seen = 0u64;
    while let Some(r) = next_fast_range(&st, db_now, &cfg) {
        let mut by = BTreeMap::new();
        for (&bkt, &cnt) in &oracle_rows {
            if bkt > r.0 && bkt <= r.1 {
                by.insert(bkt, cnt);
                seen += cnt;
            }
        }
        on_fast_read(&mut st, &cfg, r, &by).unwrap();
    }
    assert_eq!(seen, 2);
    assert_eq!(st.ledger.get(&min(115)), Some(&1));
    assert_eq!(st.ledger.get(&min(185)), Some(&1));
    st.validate(&cfg).unwrap();
}

#[test]
fn pause_label_names_the_actual_code_and_kind() {
    use serde_json::json;
    let deleted = serde_json::to_value(PauseReason::RowsDeleted {
        bucket: 0,
        oracle: 1,
        ledger: 2,
    })
    .unwrap();
    let stepped = serde_json::to_value(PauseReason::ClockSteppedBack {
        hw_ts_micros: 10,
        db_now_micros: 1,
    })
    .unwrap();
    assert_eq!(
        pause_label(&deleted).as_deref(),
        Some("DSE-013(rows_deleted)")
    );
    assert_eq!(
        pause_label(&stepped).as_deref(),
        Some("DSE-014(clock_stepped_back)")
    );
    assert_eq!(pause_label(&serde_json::Value::Null), None);
    // A reason from a newer build is never shown as DSE-013.
    assert_eq!(
        pause_label(&json!({"kind": "future_thing", "x": 1})).as_deref(),
        Some("unknown(future_thing)")
    );
    assert_eq!(
        pause_label(&json!("garbage")).as_deref(),
        Some("unknown(unparsed)")
    );
}

#[test]
fn old_checkpoints_get_a_safe_start_on_load() {
    let c = cfg();
    // A checkpoint written before `start_micros` existed, with ledger buckets.
    let json = r#"{"hw_ts_micros":10000000000,"ledger":{"9500000000":3,"9990000000":1}}"#;
    let st: TimeCaptureState = serde_json::from_str(json).unwrap();
    assert_eq!(st.start_micros, None);
    st.validate(&c).unwrap();
    let start = st.effective_start_micros(&c);
    // hw - settle_window: earlier than (and so covering) every ledger bucket.
    assert_eq!(start, 10_000 * S - 600 * S);
    assert!(st.ledger.keys().all(|&b| start < b));
    // A recorded start always wins.
    let mut fresh = TimeCaptureState::new(42 * S);
    assert_eq!(fresh.effective_start_micros(&c), 42 * S);
    fresh.hw_ts_micros = 5_000 * S;
    assert_eq!(fresh.effective_start_micros(&c), 42 * S);
    // The repair list is bounded.
    fresh.repair = Some(TimeRepair {
        id: 1,
        rowids: vec!["R".into(); MAX_TIME_REPAIR_ROWS + 1],
    });
    assert!(fresh.validate(&c).is_err());
}

#[test]
fn clock_step_reset_restarts_one_settle_window_back_and_keeps_epoch_facts() {
    let c = cfg();
    let mut st = TimeCaptureState::new(10_000 * S);
    st.scn_ordered = Some(true);
    st.repair = Some(TimeRepair {
        id: 7,
        rowids: vec!["R1".into()],
    });
    st.ledger.insert(9_990 * S, 3);
    // Not paused by a clock step: nothing changes.
    assert!(!reset_after_clock_step(&mut st, &c));
    assert!(check_clock_step(&mut st, 1_000 * S, &c, false));
    assert_eq!(st.paused_reason.as_ref().unwrap().code(), "DSE-014");
    assert!(reset_after_clock_step(&mut st, &c));
    assert!(!st.is_paused());
    assert_eq!(st.hw_ts_micros, 1_000 * S - 600 * S);
    assert!(st.ledger.is_empty());
    assert_eq!(st.start_micros, Some(400 * S));
    assert_eq!(st.scn_ordered, Some(true));
    assert_eq!(st.repair.as_ref().map(|r| r.id), Some(7));
}
