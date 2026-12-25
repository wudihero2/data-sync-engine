//! Tier 0: key reconcile with delete repair on in-memory sides (docs/testing.md).
//!
//! Repair correctness (only rows deleted in Oracle are soft-deleted, with `seq + 1`), the race
//! with `batch_incr` writing a newer version, the fresh re-confirmation, the mass-delete guard,
//! rolling coverage, and the per-run statement and row bounds on both backends.

use async_trait::async_trait;
use dse_coord_local::{Local, SystemClock};
use dse_core::Result;
use dse_core::meta_columns::MetaColumnNames;
use dse_dq::keyrecon::fake::{FakeRaw, FakeSource};
use dse_dq::keyrecon::{
    DeleteStamp, FANOUT, Key, KeyRange, KeyReconCursor, KeyReconLimits, KeyReconSpec,
    KeySourceSide, KeyVal, LEAF_KEYS, MAX_DORIS_STATEMENTS_PER_RUN, MAX_ORACLE_ROWS_PER_RUN,
    MAX_ORACLE_STATEMENTS_PER_RUN, RangeFp, run_key_reconcile,
};
use dse_dq::{DqColumn, DqColumnType, NormOptions};
use dse_engine::{MemoryNotifier, WriteGate};
use std::collections::{BTreeSet, HashSet};
use std::sync::{Arc, Mutex};
use std::time::Duration;

const TABLE: &str = "orders";

fn spec(cols: &[(&str, DqColumnType)]) -> KeyReconSpec {
    KeyReconSpec::new(
        TABLE,
        ("APP", "ORDERS"),
        ("raw_db", "orders"),
        cols.iter()
            .map(|(n, t)| DqColumn::new(*n, t.clone(), false))
            .collect(),
        NormOptions::default(),
        MetaColumnNames::default(),
    )
    .unwrap()
}

fn int_spec() -> KeyReconSpec {
    spec(&[("ID", DqColumnType::Integer)])
}

fn k(i: i64) -> Key {
    vec![KeyVal::Int(i)]
}

/// `seq` of an incremental row written at `t` (any increasing function works here).
fn seq_at(t: i64) -> i128 {
    (1i128 << 96) | (i128::from(t) << 32)
}

fn gate() -> WriteGate {
    let clock = Arc::new(SystemClock::default());
    let local = Arc::new(Local::new(clock.clone()));
    WriteGate::new(
        local.clone(),
        local,
        Arc::new(MemoryNotifier::new()),
        clock,
        4,
        Duration::from_secs(30),
    )
}

fn stamp() -> DeleteStamp {
    DeleteStamp {
        deleted_at_us: 1_766_000_000_000_000,
        job_id: 7,
        worker: "w1".into(),
        worker_no: 1,
    }
}

fn limits(slices: u32) -> KeyReconLimits {
    KeyReconLimits {
        slices,
        ..Default::default()
    }
}

/// Oracle and raw hold keys `0..n`; raw rows carry `seq_at(i)`.
fn world(spec: &KeyReconSpec, n: i64) -> (FakeSource, FakeRaw) {
    let src = FakeSource::new(spec, (0..n).map(k));
    let raw = FakeRaw::new(spec, (0..n).map(|i| (k(i), seq_at(i))));
    (src, raw)
}

#[tokio::test]
async fn repairs_exactly_the_rows_deleted_in_oracle() {
    let s = int_spec();
    let (src, raw) = world(&s, 5_000);
    let deleted: Vec<i64> = (0..37).map(|i| i * 131 + 7).collect();
    for d in &deleted {
        src.delete(&k(*d));
    }
    let g = gate();
    let (rep, cur) = run_key_reconcile(
        &s,
        &src,
        &raw,
        &g,
        &stamp(),
        &limits(1),
        &KeyReconCursor::default(),
    )
    .await
    .unwrap();
    assert_eq!(rep.candidates, 37, "{}", rep.summary());
    assert_eq!(rep.deleted, 37);
    assert_eq!(rep.reappeared + rep.skipped_changed, 0);
    assert!(rep.unresolved.is_empty(), "{:?}", rep.unresolved);
    assert!(rep.guard.is_none());
    assert_eq!(rep.keys_checked, 5_000 - 37);
    assert!(rep.cycle_complete);
    assert_eq!(cur.next_slice, 1);
    for d in &deleted {
        let row = raw.row(&k(*d)).unwrap();
        assert!(row.deleted, "{d} must be soft-deleted");
        assert_eq!(row.seq, seq_at(*d) + 1, "seq strictly above the stored row");
        assert_eq!(row.mode, "key_repair");
        assert_eq!(row.deleted_at_us, Some(stamp().deleted_at_us));
        assert_eq!(row.value, "v", "source values are copied");
    }
    // Untouched rows are unchanged.
    for i in (0..5_000).filter(|i| !deleted.contains(i)) {
        let row = raw.row(&k(i)).unwrap();
        assert!(!row.deleted && row.seq == seq_at(i) && row.mode == "batch_incr");
    }
    // The next run finds nothing and writes nothing.
    let writes_before = raw.counters().rows_returned;
    let (again, _) = run_key_reconcile(&s, &src, &raw, &g, &stamp(), &limits(1), &cur)
        .await
        .unwrap();
    assert!(again.is_clean(), "{}", again.summary());
    assert_eq!(again.deleted, 0);
    assert!(raw.counters().rows_returned >= writes_before);
}

#[tokio::test]
async fn a_newer_version_written_by_batch_incr_always_wins() {
    let s = int_spec();
    let (src, raw) = world(&s, 1_000);
    for d in [10, 20, 30] {
        src.delete(&k(d));
    }
    // Key 20 is re-inserted in Oracle and written by batch_incr (newer seq) after the diff read
    // raw but before the soft delete: the stored seq no longer matches, nothing is deleted.
    // (The re-confirmation would also catch it; this hook leaves Oracle unchanged to prove the
    // seq precondition alone protects the row.)
    raw.set_before_delete(Box::new(|rows| {
        dse_dq::keyrecon::fake::upsert(rows, vec![KeyVal::Int(20)], seq_at(5_000), "new");
    }));
    let g = gate();
    let (rep, _) = run_key_reconcile(
        &s,
        &src,
        &raw,
        &g,
        &stamp(),
        &limits(1),
        &KeyReconCursor::default(),
    )
    .await
    .unwrap();
    assert_eq!(rep.candidates, 3);
    assert_eq!(rep.deleted, 2, "{}", rep.summary());
    assert_eq!(rep.skipped_changed, 1);
    let r20 = raw.row(&k(20)).unwrap();
    assert!(!r20.deleted && r20.seq == seq_at(5_000) && r20.value == "new");

    // Key 30 was deleted with seq_at(30) + 1. A batch_incr write of a later version (re-insert
    // after the repair) replaces the delete; a late in-flight write of the old version does not.
    raw.incr_upsert(k(10), seq_at(10), "stale in-flight read");
    assert!(raw.row(&k(10)).unwrap().deleted, "old seq loses to seq + 1");
    raw.incr_upsert(k(30), seq_at(9_000), "re-inserted");
    let r30 = raw.row(&k(30)).unwrap();
    assert!(
        !r30.deleted && r30.value == "re-inserted",
        "higher seq wins"
    );
}

/// Oracle side that re-inserts keys right before the confirmation lookup.
struct ReinsertBeforeConfirm {
    inner: FakeSource,
    reinsert: Mutex<Vec<Key>>,
}

#[async_trait]
impl KeySourceSide for ReinsertBeforeConfirm {
    async fn fingerprints(&self, range: &KeyRange, bounds: &[KeyVal]) -> Result<Vec<RangeFp>> {
        self.inner.fingerprints(range, bounds).await
    }
    async fn keys(&self, range: &KeyRange, limit: usize) -> Result<Vec<Key>> {
        self.inner.keys(range, limit).await
    }
    async fn existing(&self, keys: &[Key]) -> Result<HashSet<Key>> {
        for key in self.reinsert.lock().unwrap().drain(..) {
            self.inner.insert(key);
        }
        self.inner.existing(keys).await
    }
}

#[tokio::test]
async fn never_deletes_without_the_fresh_oracle_confirmation() {
    let s = int_spec();
    let (src, raw) = world(&s, 800);
    for d in [100, 200, 300, 400] {
        src.delete(&k(d));
    }
    let side = ReinsertBeforeConfirm {
        inner: src.clone(),
        reinsert: Mutex::new(vec![k(200), k(400)]),
    };
    let g = gate();
    let (rep, _) = run_key_reconcile(
        &s,
        &side,
        &raw,
        &g,
        &stamp(),
        &limits(1),
        &KeyReconCursor::default(),
    )
    .await
    .unwrap();
    assert_eq!(rep.candidates, 4);
    assert_eq!(rep.reappeared, 2);
    assert_eq!(rep.deleted, 2);
    assert!(raw.row(&k(100)).unwrap().deleted && raw.row(&k(300)).unwrap().deleted);
    assert!(!raw.row(&k(200)).unwrap().deleted && !raw.row(&k(400)).unwrap().deleted);
}

#[tokio::test]
async fn mass_delete_guard_stops_the_repair_and_holds_the_cursor() {
    let s = int_spec();
    let (src, raw) = world(&s, 2_000);
    // 30 % deleted (e.g. a wrong source or a truncated table): far above 5 %.
    for d in (0..2_000).filter(|i| i % 10 < 3) {
        src.delete(&k(d));
    }
    let g = gate();
    let before = raw.live_keys();
    let (rep, cur) = run_key_reconcile(
        &s,
        &src,
        &raw,
        &g,
        &stamp(),
        &limits(1),
        &KeyReconCursor::default(),
    )
    .await
    .unwrap();
    let trip = rep.guard.clone().expect("guard must trip");
    assert!(trip.reason.contains("%"), "{}", trip.reason);
    assert_eq!(rep.deleted, 0);
    assert_eq!(raw.live_keys(), before, "nothing written");
    assert_eq!(cur.next_slice, 0, "the slice is checked again next run");
    assert!(rep.summary().contains("guard"), "{}", rep.summary());

    // Absolute cap, below the fraction: 20 deletes of 2,000 with mass_delete_max = 10.
    let (src, raw) = world(&s, 2_000);
    for d in 0..20 {
        src.delete(&k(d * 97));
    }
    let l = KeyReconLimits {
        mass_delete_max: 10,
        ..limits(1)
    };
    let (rep, _) = run_key_reconcile(&s, &src, &raw, &g, &stamp(), &l, &KeyReconCursor::default())
        .await
        .unwrap();
    assert!(rep.guard.is_some(), "{}", rep.summary());
    assert_eq!(rep.deleted, 0);
    assert_eq!(raw.live_keys().len(), 2_000);
}

#[tokio::test]
async fn dry_run_and_missing_rows_report_only() {
    let s = int_spec();
    let src = FakeSource::new(&s, (0..1_000).map(k));
    // raw lacks 5 keys and has 3 keys Oracle deleted.
    let raw = FakeRaw::new(
        &s,
        (0..1_003)
            .filter(|i| ![11, 22, 33, 44, 55].contains(i))
            .map(|i| (k(i), seq_at(i))),
    );
    let g = gate();
    let l = KeyReconLimits {
        dry_run: true,
        ..limits(1)
    };
    let (rep, _) = run_key_reconcile(&s, &src, &raw, &g, &stamp(), &l, &KeyReconCursor::default())
        .await
        .unwrap();
    assert_eq!(rep.candidates, 3);
    assert_eq!(rep.deleted, 0);
    assert_eq!(rep.missing_in_raw, 5);
    let sample: BTreeSet<Key> = rep.missing_sample.iter().cloned().collect();
    assert_eq!(sample, [11, 22, 33, 44, 55].map(k).into_iter().collect());
    assert!(!rep.repull_ranges.is_empty());
    assert!(
        rep.repull_ranges
            .iter()
            .all(|m| m.oracle_keys <= LEAF_KEYS as u64)
    );
    assert_eq!(raw.live_keys().len(), 995 + 3, "dry run writes nothing");
}

#[tokio::test]
async fn rolling_coverage_visits_every_slice_once_per_cycle() {
    let s = int_spec();
    let (src, raw) = world(&s, 4_000);
    let deleted = [5, 1_500, 2_600, 3_999];
    for d in deleted {
        src.delete(&k(d));
    }
    let g = gate();
    let mut cur = KeyReconCursor::default();
    let mut ranges = Vec::new();
    let mut total_deleted = 0;
    for run in 0..4 {
        let (rep, next) = run_key_reconcile(&s, &src, &raw, &g, &stamp(), &limits(4), &cur)
            .await
            .unwrap();
        assert_eq!(rep.slices, 4);
        assert_eq!(rep.slice, run);
        assert_eq!(rep.cycle, 1);
        assert_eq!(rep.cycle_complete, run == 3);
        // About a quarter of the keys per run, never the whole table.
        assert!(rep.slice_keys <= 1_100, "{}", rep.slice_keys);
        total_deleted += rep.deleted;
        ranges.push(rep.slice_range.clone());
        cur = next;
    }
    assert_eq!(total_deleted, 4);
    // The slices tile the key space.
    for v in 0..4_000 {
        assert_eq!(
            ranges
                .iter()
                .filter(|r| r.contains(&KeyVal::Int(v)))
                .count(),
            1
        );
    }
    // The fifth run starts cycle 2 with fresh boundaries.
    let (rep, _) = run_key_reconcile(&s, &src, &raw, &g, &stamp(), &limits(4), &cur)
        .await
        .unwrap();
    assert_eq!((rep.cycle, rep.slice), (2, 0));
}

#[tokio::test]
async fn statements_and_rows_are_bounded_and_levels_shrink_the_range() {
    let s = int_spec();
    let n = 60_000i64;
    let (src, raw) = world(&s, n);
    // 40 deletes spread over the key space: many differing ranges on every level.
    for d in (0..40).map(|i| i * 1_499 + 17) {
        src.delete(&k(d));
    }
    let g = gate();
    let (rep, _) = run_key_reconcile(
        &s,
        &src,
        &raw,
        &g,
        &stamp(),
        &limits(1),
        &KeyReconCursor::default(),
    )
    .await
    .unwrap();
    let oc = src.counters();
    let dc = raw.counters();
    eprintln!(
        "key reconcile {n} keys: {}; oracle {} statements {} rows {} scanned; doris {} statements {} scanned",
        rep.summary(),
        oc.statements,
        oc.rows_returned,
        oc.rows_scanned,
        dc.statements,
        dc.rows_scanned
    );
    assert!(oc.statements as usize <= MAX_ORACLE_STATEMENTS_PER_RUN);
    assert!(oc.rows_returned as usize <= MAX_ORACLE_ROWS_PER_RUN);
    assert!(dc.statements as usize <= MAX_DORIS_STATEMENTS_PER_RUN);
    assert_eq!(rep.oracle_statements, oc.statements, "report counts match");
    // Up to MAX_RANGES_PER_LEVEL differing ranges are split per level; the rest is reported.
    assert!(rep.deleted > 0 && rep.deleted <= 40, "{}", rep.summary());
    assert!(
        !rep.unresolved.is_empty(),
        "more differing ranges than the per-level budget must be reported"
    );
    // Level 0 reads the slice once; every deeper statement reads at most about 1/FANOUT of
    // its parent, so the Oracle index range scanned shrinks level by level.
    let scans = &oc.fingerprint_scans;
    assert_eq!(scans[0], n as u64 - 40);
    let level1_max = n as u64 / FANOUT as u64 + FANOUT as u64;
    assert!(
        scans[1..].iter().all(|s| *s <= level1_max),
        "deeper fingerprints must scan sub-ranges only: {scans:?}"
    );
    let total_scanned: u64 = scans.iter().sum();
    assert!(
        total_scanned < 2 * n as u64,
        "drill-down rereads at most about one slice per level: {total_scanned}"
    );
    // Doris boundaries + fingerprints: two statements per range, each over that range only.
    assert!(dc.rows_scanned < 6 * n as u64, "{}", dc.rows_scanned);
    // A second run repairs what the first left unresolved (bounded work per run).
    let mut cur = KeyReconCursor::default();
    let mut runs = 0;
    loop {
        let (r, next) = run_key_reconcile(&s, &src, &raw, &g, &stamp(), &limits(1), &cur)
            .await
            .unwrap();
        cur = next;
        runs += 1;
        if r.is_clean() || runs > 10 {
            break;
        }
    }
    assert!(runs <= 10);
    assert_eq!(raw.live_keys().len() as i64, n - 40);
}

#[tokio::test]
async fn composite_keys_and_unsplittable_leading_values_are_reported() {
    let s = spec(&[
        ("LOT", DqColumnType::String { fixed_char: false }),
        ("STEP", DqColumnType::Integer),
    ]);
    // Lot "A" holds 3,000 steps (more than LEAF_KEYS under one leading value); "B".."E" few.
    let mut keys: Vec<Key> = (0..3_000)
        .map(|i| vec![KeyVal::Str("A".into()), KeyVal::Int(i)])
        .collect();
    for lot in ["B", "C", "D", "E"] {
        keys.extend((0..50).map(|i| vec![KeyVal::Str(lot.into()), KeyVal::Int(i)]));
    }
    let src = FakeSource::new(&s, keys.clone());
    let raw = FakeRaw::new(&s, keys.iter().cloned().map(|k| (k, seq_at(1))));
    src.delete(&vec![KeyVal::Str("A".into()), KeyVal::Int(5)]);
    src.delete(&vec![KeyVal::Str("C".into()), KeyVal::Int(7)]);
    let g = gate();
    let (rep, _) = run_key_reconcile(
        &s,
        &src,
        &raw,
        &g,
        &stamp(),
        &limits(1),
        &KeyReconCursor::default(),
    )
    .await
    .unwrap();
    assert_eq!(rep.deleted, 1, "{}", rep.summary());
    assert!(
        raw.row(&vec![KeyVal::Str("C".into()), KeyVal::Int(7)])
            .unwrap()
            .deleted
    );
    assert!(
        !raw.row(&vec![KeyVal::Str("A".into()), KeyVal::Int(5)])
            .unwrap()
            .deleted,
        "lot A cannot be split by its leading value: reported, not guessed"
    );
    assert!(
        rep.unresolved
            .iter()
            .any(|u| u.reason.contains("one leading key value")),
        "{:?}",
        rep.unresolved
    );
}

#[tokio::test]
async fn writes_take_a_shared_write_gate_permit() {
    let s = int_spec();
    let (src, raw) = world(&s, 500);
    src.delete(&k(42));
    let g = gate();
    // A swapper holds the gate exclusively: the repair must not write around it.
    let swap = g
        .acquire_exclusive(
            TABLE,
            "swapper",
            Duration::from_secs(1),
            Duration::from_millis(10),
        )
        .await
        .unwrap();
    let err = run_key_reconcile(
        &s,
        &src,
        &raw,
        &g,
        &stamp(),
        &limits(1),
        &KeyReconCursor::default(),
    )
    .await
    .unwrap_err();
    assert!(matches!(err, dse_core::Error::Busy), "{err}");
    assert!(!raw.row(&k(42)).unwrap().deleted);
    swap.release().await.unwrap();
    let (rep, _) = run_key_reconcile(
        &s,
        &src,
        &raw,
        &g,
        &stamp(),
        &limits(1),
        &KeyReconCursor::default(),
    )
    .await
    .unwrap();
    assert_eq!(rep.deleted, 1);
}

/// Review rv-delrep #1: a wrong source whose per-range counts match raw (disjoint keys) makes
/// every range differ, the drill-down budget truncates the slice, and the few fetched leaves
/// are all "candidates" but far below the slice-wide guard. The run must stop (DSE-017),
/// delete nothing and hold the cursor.
#[tokio::test]
async fn a_wrong_source_that_exhausts_the_drill_down_budget_trips_the_guard() {
    let s = int_spec();
    // The review's 600,000-key slice at a tenth of the size: a 20 % fraction keeps the
    // slice-wide guard (12,000, capped at 10,000) above the 3,750 keys the 16 leaves fetch.
    let n = 60_000i64;
    let lim = KeyReconLimits {
        mass_delete_fraction: 0.2,
        ..limits(1)
    };
    // Raw holds the even keys, the "source" the odd ones: equal counts per range, no match.
    let src = FakeSource::new(&s, (0..n).map(|i| k(2 * i + 1)));
    let raw = FakeRaw::new(&s, (0..n).map(|i| (k(2 * i), seq_at(i))));
    let g = gate();
    let start = KeyReconCursor::default();
    let (rep, cur) = run_key_reconcile(&s, &src, &raw, &g, &stamp(), &lim, &start)
        .await
        .unwrap();
    assert!(
        !rep.unresolved.is_empty(),
        "the budget truncates: {}",
        rep.summary()
    );
    assert!(
        rep.guard.is_some(),
        "wrong source must trip DSE-017: {}",
        rep.summary()
    );
    assert_eq!(rep.deleted, 0, "{}", rep.summary());
    assert_eq!(raw.live_keys().len() as i64, n, "nothing soft-deleted");
    assert_eq!(cur.next_slice, 0, "the cursor holds the slice");
}

/// The same budget truncation with genuine scattered deletes still repairs what it confirmed:
/// the leaves it fetched show a low delete rate, so the extrapolation stays under the guard.
#[tokio::test]
async fn scattered_deletes_in_a_truncated_slice_are_still_repaired() {
    let s = int_spec();
    let n = 60_000i64;
    let (src, raw) = world(&s, n);
    // One delete in each of 64 places spread over the slice.
    let deleted: Vec<i64> = (0..64).map(|i| i * 933 + 11).collect();
    for d in &deleted {
        src.delete(&k(*d));
    }
    let g = gate();
    let (rep, _) = run_key_reconcile(
        &s,
        &src,
        &raw,
        &g,
        &stamp(),
        &limits(1),
        &KeyReconCursor::default(),
    )
    .await
    .unwrap();
    assert!(rep.guard.is_none(), "{}", rep.summary());
    assert!(rep.deleted > 0, "{}", rep.summary());
    assert!(
        !rep.unresolved.is_empty(),
        "the rest waits: {}",
        rep.summary()
    );
    for key in raw
        .live_keys()
        .symmetric_difference(&src.keys.lock().unwrap())
    {
        assert!(deleted.contains(&match key[0] {
            KeyVal::Int(i) => i,
            _ => unreachable!(),
        }));
    }
}

/// Review rv-delrep #3: a one-off preview (`dry_run` job parameter) must not move the
/// persisted cursor, or the next real run skips the previewed slice for a whole cycle. A
/// permanent `report_only` schedule still walks the slices.
#[tokio::test]
async fn a_one_off_preview_holds_the_cursor_and_the_next_run_repairs_that_slice() {
    let s = int_spec();
    let (src, raw) = world(&s, 7_000);
    // Find slice 0 of a 7-slice cycle, then delete a row inside it.
    let g = gate();
    let preview = KeyReconLimits {
        dry_run: true,
        preview: true,
        ..limits(7)
    };
    let start = KeyReconCursor::default();
    src.delete(&k(3));
    let (rep, held) = run_key_reconcile(&s, &src, &raw, &g, &stamp(), &preview, &start)
        .await
        .unwrap();
    assert_eq!(
        (rep.slice, rep.candidates, rep.deleted),
        (0, 1, 0),
        "{}",
        rep.summary()
    );
    assert_eq!(held, start, "a preview returns the cursor it was given");
    let (rep, next) = run_key_reconcile(&s, &src, &raw, &g, &stamp(), &limits(7), &held)
        .await
        .unwrap();
    assert_eq!(
        (rep.slice, rep.deleted),
        (0, 1),
        "the real run repairs slice 0"
    );
    assert_eq!(next.next_slice, 1);
    // report_only (dry_run without preview) advances.
    let report_only = KeyReconLimits {
        dry_run: true,
        ..limits(7)
    };
    let (_, after) = run_key_reconcile(&s, &src, &raw, &g, &stamp(), &report_only, &next)
        .await
        .unwrap();
    assert_eq!(after.next_slice, 2);
}
