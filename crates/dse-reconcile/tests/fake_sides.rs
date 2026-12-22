//! Engine tests against in-memory sides.

use dse_reconcile::testing::MemSide;
use dse_reconcile::{
    Key, RangeCount, ReconcileLimits, ReconcileReport, ReconcileRequest, SerialRange, reconcile,
};
use proptest::prelude::*;
use std::collections::BTreeSet;

fn k(serial: u64, op: char) -> Key {
    Key { serial, op }
}

/// One I per serial, B + U on every third serial (they share the serial).
fn oracle_keys(range: std::ops::Range<u64>) -> Vec<Key> {
    let mut v = Vec::new();
    for s in range {
        if s % 3 == 0 {
            v.push(k(s, 'B'));
            v.push(k(s, 'U'));
        } else {
            v.push(k(s, 'I'));
        }
    }
    v
}

fn run(o: &MemSide, l: &MemSide, req: &ReconcileRequest) -> ReconcileReport {
    tokio::runtime::Builder::new_current_thread()
        .build()
        .unwrap()
        .block_on(reconcile(o, l, req))
        .unwrap()
}

fn expand(side: &MemSide, ranges: &[RangeCount]) -> BTreeSet<Key> {
    ranges
        .iter()
        .flat_map(|r| side.keys_in(r.range).copied().collect::<Vec<_>>())
        .collect()
}

#[test]
fn identical_sides_with_duplicates_match_in_two_queries() {
    let keys = oracle_keys(1..5000);
    let o = MemSide::new(keys.clone());
    let l = MemSide::new(keys.iter().chain(keys.iter().step_by(7)).copied());
    let req = ReconcileRequest::new(SerialRange::new(1, 5000), 1000, 4999);
    let r = run(&o, &l, &req);
    assert!(r.is_clean() && r.extra_keys.is_empty() && r.extra_ranges.is_empty());
    assert_eq!((r.buckets, r.matched_buckets), (5, 5));
    assert_eq!(r.matched, vec![SerialRange::new(1, 5000)]);
    assert_eq!(r.reconciled_through, 5000);
    assert_eq!(r.queries(), 2);
    assert!(r.repull.is_empty());
}

#[test]
fn classifies_missing_pending_extra_and_purged() {
    let all = oracle_keys(1..20_000);
    let o = MemSide::new(all.clone());
    let dropped: BTreeSet<Key> = [
        k(5, 'I'),      // below the purge bound: ignored
        k(1_200, 'U'),  // missing: only the U of a B+U pair
        k(7_777, 'I'),  // missing, in a matched-count bucket after an extra
        k(15_001, 'I'), // inside the open hole: pending
        k(19_998, 'U'), // above the high watermark: pending
    ]
    .into_iter()
    .collect();
    let mut log: Vec<Key> = all
        .iter()
        .filter(|x| !dropped.contains(x))
        // the log is missing the whole bucket [3000, 4000)
        .filter(|x| !(3_000..4_000).contains(&x.serial))
        .copied()
        .collect();
    log.push(k(7_778, 'D')); // extra (wrong op), same bucket as a missing key: counts equal
    log.push(k(50, 'X')); // extra below the purge bound: ignored
    log.extend(all.iter().take(500).copied()); // duplicates
    let l = MemSide::new(log);

    let mut req = ReconcileRequest::new(SerialRange::new(1, 20_000), 1_000, 19_990);
    req.open_holes = vec![(15_000, 15_010)];
    req.purge_bound = Some(1_000);
    let r = run(&o, &l, &req);
    println!("{}", r.summary());

    assert_eq!(r.skipped_purged, Some(SerialRange::new(1, 1_000)));
    assert_eq!(r.compared, SerialRange::new(1_000, 20_000));
    assert_eq!(r.missing_keys, vec![k(1_200, 'U'), k(7_777, 'I')]);
    assert_eq!(r.missing_ranges.len(), 1);
    assert_eq!(r.missing_ranges[0].range, SerialRange::new(3_000, 4_000));
    assert_eq!(r.missing_ranges[0].log_keys, 0);
    assert_eq!(r.missing_ranges[0].oracle_keys, 1_000 + 334);
    assert_eq!(r.pending_keys, vec![k(15_001, 'I'), k(19_998, 'U')]);
    assert_eq!(r.extra_keys, vec![k(7_778, 'D')]);
    assert!(r.extra_ranges.is_empty() && r.unresolved.is_empty());
    assert_eq!(
        r.repull,
        vec![
            SerialRange::new(1_200, 1_201),
            SerialRange::new(3_000, 4_000),
            SerialRange::new(7_777, 7_778),
        ]
    );
    assert_eq!(r.reconciled_through, 1_200);
    assert_eq!((r.buckets, r.matched_buckets), (19, 14));
    assert!(!r.budget_exhausted);
}

#[test]
fn whole_ranges_settle_without_key_queries() {
    let o = MemSide::new(oracle_keys(1..10_000));
    // log has nothing from 5000 on, and an extra block Oracle never had
    let mut log: Vec<Key> = oracle_keys(1..5_000);
    log.extend((20_000..20_050).map(|s| k(s, 'I')));
    let l = MemSide::new(log);
    let req = ReconcileRequest::new(SerialRange::new(0, 21_000), 1_000, 20_999);
    let r = run(&o, &l, &req);
    assert_eq!(r.queries(), 2, "one digest pair settles everything");
    assert_eq!(
        r.missing_ranges
            .iter()
            .map(|m| m.range.start)
            .collect::<Vec<_>>(),
        vec![5_000, 6_000, 7_000, 8_000, 9_000]
    );
    assert_eq!(r.repull, vec![SerialRange::new(5_000, 10_000)]);
    assert_eq!(r.extra_ranges.len(), 1);
    assert_eq!(r.extra_ranges[0].log_keys, 50);
    assert_eq!(r.reconciled_through, 5_000);
}

#[test]
fn budget_cap_reports_unresolved_ranges() {
    let all = oracle_keys(1..100_000);
    let o = MemSide::new(all.clone());
    let l = MemSide::new(all.iter().filter(|x| x.serial % 9_973 != 0).copied());
    let mut req = ReconcileRequest::new(SerialRange::new(1, 100_000), 10_000, 99_999);
    req.limits.max_queries = 4;
    req.limits.max_probes_per_query = 3;
    let r = run(&o, &l, &req);
    assert!(r.budget_exhausted);
    assert_eq!(r.queries(), 4);
    assert!(!r.unresolved.is_empty());
    // the first narrowing batch ran, the rest is unresolved; nothing missing is lost
    let truth: BTreeSet<u64> = (1..100_000).filter(|s| s % 9_973 == 0).collect();
    for s in &truth {
        assert!(r.repull.iter().any(|x| x.contains(*s)), "{s} not re-pulled");
    }
    assert!(r.reconciled_through <= *truth.first().unwrap());
    assert_eq!(o.queries() + l.queries(), 4);
}

#[test]
fn range_entirely_purged_or_empty() {
    let o = MemSide::new(oracle_keys(1..100));
    let l = MemSide::new(Vec::new());
    let mut req = ReconcileRequest::new(SerialRange::new(1, 100), 10, 99);
    req.purge_bound = Some(500);
    let r = run(&o, &l, &req);
    assert!(r.compared.is_empty() && r.is_clean());
    assert_eq!(r.reconciled_through, 100);
    assert_eq!(r.queries(), 0);
}

#[test]
fn report_serializes() {
    let o = MemSide::new(oracle_keys(1..10));
    let l = MemSide::new(oracle_keys(1..5));
    let r = run(
        &o,
        &l,
        &ReconcileRequest::new(SerialRange::new(1, 10), 4, 9),
    );
    let json = serde_json::to_string(&r).unwrap();
    let back: ReconcileReport = serde_json::from_str(&json).unwrap();
    assert_eq!(back, r);
}

#[derive(Debug, Clone)]
struct Case {
    span: u64,
    oracle: Vec<Key>,
    log: Vec<Key>,
    hw: u64,
    holes: Vec<(u64, u64)>,
    purge: Option<u64>,
    bucket: u64,
    fanout: u64,
    leaf: u64,
}

fn case() -> impl Strategy<Value = Case> {
    (50u64..3_000).prop_flat_map(|span| {
        (
            proptest::collection::vec((1..span, 0usize..4), 0..400),
            proptest::collection::vec(any::<prop::sample::Index>(), 0..60), // gaps
            proptest::collection::vec(any::<prop::sample::Index>(), 0..60), // duplicates
            proptest::collection::vec((1..span, 0usize..4), 0..20),         // extras
            proptest::collection::vec((1..span, 0u64..40), 0..4),           // holes
            0..span + 10,
            prop::option::of(0..span / 2),
            1u64..400,
            2u64..20,
            1u64..64,
            any::<bool>(),
        )
            .prop_map(
                move |(o, gaps, dups, extras, holes, hw, purge, bucket, fanout, leaf, big_gap)| {
                    let ops = ['I', 'B', 'U', 'D'];
                    let oracle: BTreeSet<Key> = o.iter().map(|(s, i)| k(*s, ops[*i])).collect();
                    let ov: Vec<Key> = oracle.iter().copied().collect();
                    let mut gone: BTreeSet<Key> = gaps
                        .iter()
                        .filter(|_| !ov.is_empty())
                        .map(|i| *i.get(&ov))
                        .collect();
                    if big_gap {
                        gone.extend(ov.iter().filter(|x| x.serial < span / 3).copied());
                    }
                    let mut log: Vec<Key> =
                        ov.iter().filter(|x| !gone.contains(x)).copied().collect();
                    let kept = log.clone();
                    if !kept.is_empty() {
                        log.extend(dups.iter().map(|i| *i.get(&kept)));
                    }
                    log.extend(
                        extras
                            .iter()
                            .map(|(s, i)| k(*s, ops[*i]))
                            .filter(|x| !oracle.contains(x)),
                    );
                    Case {
                        span,
                        oracle: ov,
                        log,
                        hw,
                        holes: holes.iter().map(|(s, l)| (*s, s + l)).collect(),
                        purge,
                        bucket,
                        fanout,
                        leaf,
                    }
                },
            )
    })
}

fn request(c: &Case, max_queries: u32) -> ReconcileRequest {
    let mut req = ReconcileRequest::new(SerialRange::new(1, c.span), c.bucket, c.hw);
    req.open_holes = c.holes.clone();
    req.purge_bound = c.purge;
    req.limits = ReconcileLimits {
        max_queries,
        fanout: c.fanout,
        leaf_width: c.leaf,
        max_probes_per_query: 7,
        max_leaf_width_per_query: 200,
    };
    req
}

fn pending(c: &Case, s: u64) -> bool {
    s > c.hw || c.holes.iter().any(|(a, b)| *a <= s && s <= *b)
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(1000))]

    /// With enough budget, every gap and every extra is found exactly and nothing else is reported.
    #[test]
    fn gaps_and_extras_found_exactly(c in case()) {
        let o = MemSide::new(c.oracle.clone());
        let l = MemSide::new(c.log.clone());
        let r = run(&o, &l, &request(&c, 100_000));
        let from = c.purge.unwrap_or(1).max(1);
        let ov: BTreeSet<Key> = c.oracle.iter().filter(|x| x.serial >= from).copied().collect();
        let lv: BTreeSet<Key> = c.log.iter().filter(|x| x.serial >= from).copied().collect();
        let gaps: BTreeSet<Key> = ov.difference(&lv).copied().collect();
        let want_missing: BTreeSet<Key> = gaps.iter().filter(|x| !pending(&c, x.serial)).copied().collect();
        let want_pending: BTreeSet<Key> = gaps.iter().filter(|x| pending(&c, x.serial)).copied().collect();
        let want_extra: BTreeSet<Key> = lv.difference(&ov).copied().collect();

        let mut missing: BTreeSet<Key> = r.missing_keys.iter().copied().collect();
        missing.extend(expand(&o, &r.missing_ranges));
        let mut pend: BTreeSet<Key> = r.pending_keys.iter().copied().collect();
        pend.extend(expand(&o, &r.pending_ranges));
        let mut extra: BTreeSet<Key> = r.extra_keys.iter().copied().collect();
        extra.extend(expand(&l, &r.extra_ranges));

        prop_assert!(r.unresolved.is_empty() && !r.budget_exhausted);
        prop_assert_eq!(&missing, &want_missing);
        prop_assert_eq!(&pend, &want_pending);
        prop_assert_eq!(&extra, &want_extra);
        // whole-range reports really are one-sided
        for m in r.missing_ranges.iter().chain(&r.pending_ranges) {
            prop_assert_eq!(l.keys_in(m.range).count(), 0);
        }
        for m in &r.extra_ranges {
            prop_assert_eq!(o.keys_in(m.range).count(), 0);
        }
        // re-pull covers exactly the missing serials (ranges only where the log has nothing)
        for x in &want_missing {
            prop_assert!(r.repull.iter().any(|g| g.contains(x.serial)));
        }
        for g in &r.repull {
            prop_assert!((g.start..g.end).all(|s| !pending(&c, s)), "pending serial in re-pull {:?}", g);
        }
        // reconciled point: never past a gap, a hole or hw + 1 (a whole missing range
        // holds it at the range start), never before the compared start
        let first_gap = gaps.iter().map(|x| x.serial).min().unwrap_or(u64::MAX);
        let first_hole = c.holes.iter().map(|h| h.0).min().unwrap_or(u64::MAX);
        let first_range = r.missing_ranges.first().map_or(u64::MAX, |m| m.range.start);
        let limit = [c.span, first_gap, first_hole, c.hw + 1, first_range].into_iter().min().unwrap();
        prop_assert_eq!(r.reconciled_through, limit.max(r.compared.start));
    }

    /// With a tight budget, whatever is reported is still true and nothing missing is lost.
    #[test]
    fn tight_budget_stays_sound(c in case(), q in 2u32..8) {
        let o = MemSide::new(c.oracle.clone());
        let l = MemSide::new(c.log.clone());
        let r = run(&o, &l, &request(&c, q));
        prop_assert!(r.queries() <= q);
        let from = r.compared.start;
        let ov: BTreeSet<Key> = c.oracle.iter().filter(|x| x.serial >= from).copied().collect();
        let lv: BTreeSet<Key> = c.log.iter().filter(|x| x.serial >= from).copied().collect();
        for x in &r.missing_keys {
            prop_assert!(ov.contains(x) && !lv.contains(x) && !pending(&c, x.serial));
        }
        for x in &r.extra_keys {
            prop_assert!(lv.contains(x) && !ov.contains(x));
        }
        for x in ov.difference(&lv).filter(|x| !pending(&c, x.serial)) {
            prop_assert!(r.repull.iter().any(|g| g.contains(x.serial)), "{:?} lost", x);
            prop_assert!(r.reconciled_through <= x.serial);
        }
    }
}

/// Fast guard test (WP-10): 64 differing buckets + 1M missing serials with `max_keys = Some(500)`.
/// Verifies:
/// - Actual Oracle SQL calls <= `max_queries / 2` even when `max_probes_per_query = 64`.
/// - `doris_digest_queries` produces <= 16 `UNION ALL` branches per query.
/// - `keys_limited` materializes <= 500 keys (never 1M) and flags `truncated == true`.
/// - Truncated report is never `is_clean()` and says `truncated/inconclusive`.
#[tokio::test]
async fn reconcile_respects_actual_sql_budget_and_max_keys() {
    use dse_core::Result;
    use dse_core::meta_columns::MetaColumnNames;
    use dse_reconcile::sql::{DORIS_DIGEST_MAX_PROBES, KeyTable, ORACLE_DIGEST_MAX_PROBES};
    use dse_reconcile::{BucketDigest, KeySide, Probe, ReconcileBinding, key_checksum};
    use dse_source_oracle::CdcColumnNames;
    use std::sync::atomic::{AtomicU32, AtomicUsize, Ordering};

    /// Synthetic O(1)-memory side with 1,000,000 keys `[1, 1_000_001)` (Oracle) or empty/partial (Log),
    /// counting actual underlying SQL statements (8 probes/digest, 16 ranges/key query).
    struct CountingRangeSide {
        /// Serials present: `present(s)` is true if `s` is in `[1, total_end)` and not missing.
        total_end: u64,
        /// If true, every serial in `[1, total_end)` is present; if false, only serials where `s % 10 != 0`
        /// in `[1, 640_001)` are present and `[640_001, total_end)` is completely missing.
        is_oracle: bool,
        sql_calls: AtomicU32,
        max_keys_materialized: AtomicUsize,
    }

    impl CountingRangeSide {
        fn present(&self, s: u64) -> bool {
            if s < 1 || s >= self.total_end {
                return false;
            }
            if self.is_oracle {
                true
            } else {
                // First 64 buckets of width 10_000: each bucket differs (one missing serial at bucket start).
                // Remaining [640_001, 1_640_001): 1,000,000 missing serials.
                s < 640_001 && !(s - 1).is_multiple_of(10_000)
            }
        }
    }

    #[async_trait::async_trait]
    impl KeySide for CountingRangeSide {
        async fn digests(&self, probes: &[Probe]) -> Result<Vec<BucketDigest>> {
            let stmts = u32::try_from(probes.len().div_ceil(ORACLE_DIGEST_MAX_PROBES)).unwrap();
            self.sql_calls.fetch_add(stmts, Ordering::Relaxed);
            let mut out = Vec::new();
            for (i, p) in probes.iter().enumerate() {
                for b in 0..p.buckets() {
                    let r = p.bucket_range(b);
                    let lo = r.start.max(1);
                    let hi = r.end.min(self.total_end);
                    if lo >= hi {
                        continue;
                    }
                    let count = if self.is_oracle {
                        hi - lo
                    } else {
                        let log_hi = hi.min(640_001);
                        if lo >= log_hi {
                            0
                        } else {
                            let mut c = log_hi - lo;
                            // Subtract serials where (s - 1) % 10_000 == 0 in [lo, log_hi).
                            let first_miss = ((lo - 1).div_ceil(10_000)) * 10_000 + 1;
                            if first_miss < log_hi {
                                c -= (log_hi - 1 - first_miss) / 10_000 + 1;
                            }
                            c
                        }
                    };
                    if count > 0 {
                        // Deterministic checksum distinguishing differing buckets.
                        let checksum = count.wrapping_mul(key_checksum(Key {
                            serial: lo,
                            op: 'I',
                        }));
                        out.push(BucketDigest {
                            probe: i,
                            bucket: b,
                            count,
                            checksum,
                        });
                    }
                }
            }
            Ok(out)
        }

        async fn keys(&self, ranges: &[SerialRange]) -> Result<Vec<Key>> {
            let (ks, _) = self.keys_limited(ranges, None).await?;
            Ok(ks)
        }

        async fn keys_limited(
            &self,
            ranges: &[SerialRange],
            max_keys: Option<usize>,
        ) -> Result<(Vec<Key>, bool)> {
            let stmts = u32::try_from(ranges.len().div_ceil(16)).unwrap();
            self.sql_calls.fetch_add(stmts, Ordering::Relaxed);
            let mut out = Vec::new();
            let mut truncated = false;
            'outer: for r in ranges {
                let lo = r.start.max(1);
                let hi = r.end.min(self.total_end);
                for s in lo..hi {
                    if self.present(s) {
                        if let Some(limit) = max_keys
                            && out.len() >= limit
                        {
                            truncated = true;
                            break 'outer;
                        }
                        out.push(Key { serial: s, op: 'I' });
                    }
                }
            }
            self.max_keys_materialized
                .fetch_max(out.len(), Ordering::Relaxed);
            Ok((out, truncated))
        }
    }

    let total_end = 1_640_001u64;
    let oracle = CountingRangeSide {
        total_end,
        is_oracle: true,
        sql_calls: AtomicU32::new(0),
        max_keys_materialized: AtomicUsize::new(0),
    };
    let log = CountingRangeSide {
        total_end,
        is_oracle: false,
        sql_calls: AtomicU32::new(0),
        max_keys_materialized: AtomicUsize::new(0),
    };

    // Even if caller sets max_probes_per_query = 64, actual Oracle SQL calls must stay <= max_queries / 2.
    let mut req = ReconcileRequest::new(SerialRange::new(1, total_end), 10_000, total_end - 1);
    req.limits.max_queries = 10;
    req.limits.max_probes_per_query = 64;

    let mut rep = reconcile(&oracle, &log, &req).await.unwrap();
    let oracle_sql_during_reconcile = oracle.sql_calls.load(Ordering::Relaxed);
    assert!(
        oracle_sql_during_reconcile <= req.limits.max_queries / 2,
        "actual Oracle SQL calls {oracle_sql_during_reconcile} exceeded max_queries/2 = {}",
        req.limits.max_queries / 2
    );
    assert_eq!(rep.oracle_queries, oracle_sql_during_reconcile);
    assert!(rep.budget_exhausted);
    assert!(!rep.is_clean());

    // Bounded key fetch over 1M+ missing serials with max_keys = Some(500).
    let whole: Vec<SerialRange> = rep
        .missing_ranges
        .iter()
        .chain(&rep.unresolved)
        .map(|r| r.range)
        .collect();
    assert!(!whole.is_empty());
    let (keys, truncated) = oracle.keys_limited(&whole, Some(500)).await.unwrap();
    assert!(truncated);
    assert_eq!(keys.len(), 500);
    assert!(oracle.max_keys_materialized.load(Ordering::Relaxed) <= 500);

    rep.keys_truncated = truncated;
    assert!(!rep.is_clean());
    assert!(
        rep.summary().contains("truncated/inconclusive"),
        "summary must report truncated/inconclusive: {}",
        rep.summary()
    );

    // Doris digest SQL must batch 64 probes to <= 16 UNION ALL branches per query.
    let binding = ReconcileBinding {
        oracle_owner: "MFG".into(),
        oracle_cdc_table: "LOT_CDC".into(),
        cdc_columns: CdcColumnNames::default(),
        doris_db: "dse".into(),
        doris_log_table: "lot_log".into(),
        meta_names: MetaColumnNames::default(),
        log_epoch: Some(1),
    };
    let doris_table = KeyTable::doris(&binding).unwrap();
    let probes_64: Vec<Probe> = (0..64)
        .map(|i| Probe {
            range: SerialRange::new(i * 10_000 + 1, (i + 1) * 10_000 + 1),
            width: 1_000,
        })
        .collect();
    let doris_queries = doris_table.doris_digest_queries(&probes_64);
    assert_eq!(
        doris_queries.len(),
        64usize.div_ceil(DORIS_DIGEST_MAX_PROBES)
    );
    for sql in &doris_queries {
        let branches = sql.matches(" UNION ALL ").count() + 1;
        assert!(
            branches <= 16,
            "doris_digest_queries had {branches} UNION ALL branches (limit <= 16)"
        );
    }
}
