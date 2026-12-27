//! Lag classification rules (design section 13.1):
//!
//! Records the CDC position at check time and classifies differences that lie inside the
//! not-yet-applied (or not-yet-ingested) CDC range as [`DqStatus::Lag`] rather than
//! [`DqStatus::Diff`].

use crate::types::{CdcBucketCount, CdcPosition, DqStatus, RowDiff};
use dse_reconcile::{TimeBucketCount, TimeBucketMismatch, TimeRange};
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet, HashSet};

/// Classify a `source_vs_raw_count` result given the CDC position and the upper bound on
/// unapplied row-count delta (`pending_row_delta_bound`, e.g. count of unapplied CDC events
/// with `SERIAL_ID > applied_hw` or in `open_holes`).
///
/// For time-capture tables (no `SERIAL_ID`), lag is determined by `pos.time_lag_seconds` and
/// `pos.unsettled_buckets` (when not paused due to `DSE-013`).
pub fn classify_count(
    oracle_count: u64,
    raw_count: u64,
    pos: &CdcPosition,
    pending_row_delta_bound: u64,
) -> DqStatus {
    if oracle_count == raw_count {
        return DqStatus::Pass;
    }
    let abs_delta = oracle_count.abs_diff(raw_count);
    if pos.is_time_capture() {
        if pos.has_unapplied_range()
            && (pending_row_delta_bound == 0 || abs_delta <= pending_row_delta_bound)
        {
            return DqStatus::Lag;
        }
        return DqStatus::Diff;
    }
    if pos.has_unapplied_range()
        && pending_row_delta_bound > 0
        && abs_delta <= pending_row_delta_bound
    {
        DqStatus::Lag
    } else if pos.open_holes_truncated {
        // Some open holes were omitted from the DQ query; cannot confirm this is a real diff.
        DqStatus::Inconclusive
    } else {
        DqStatus::Diff
    }
}

/// Partition key-level diffs into those explained by pending unapplied CDC events vs true diffs.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct FingerprintLagBreakdown {
    pub lag_explained_keys: usize,
    pub unexplained_diff_keys: usize,
    pub lag_keys: Vec<RowDiff>,
    pub unexplained_diffs: Vec<RowDiff>,
}

/// Classify `source_vs_raw_fingerprint` drill-down diffs against the set of canonical UKs
/// touched in the Oracle CDC table inside the not-yet-applied range (`SERIAL_ID > applied_hw`
/// or `SERIAL_ID IN (open_holes)`).
///
/// - Zero diffs (and zero undrilled mismatches) and no mismatched segment -> `Pass`
/// - Zero diffs but `mismatched_segments > 0` (fingerprints disagree, no row differs) ->
///   `Inconclusive`
/// - Every diff key is present in `pending_cdc_keys` (and drill-down was not truncated) -> `Lag`
/// - Otherwise -> `Diff`
pub fn classify_fingerprint_diffs(
    mismatched_segments: usize,
    diffs: &[RowDiff],
    truncated: bool,
    pos: &CdcPosition,
    pending_cdc_keys: &HashSet<Vec<String>>,
) -> (DqStatus, FingerprintLagBreakdown) {
    if diffs.is_empty() && !truncated {
        let status = if mismatched_segments > 0 {
            DqStatus::Inconclusive
        } else {
            DqStatus::Pass
        };
        return (
            status,
            FingerprintLagBreakdown {
                lag_explained_keys: 0,
                unexplained_diff_keys: 0,
                lag_keys: Vec::new(),
                unexplained_diffs: Vec::new(),
            },
        );
    }

    let mut lag_keys = Vec::new();
    let mut unexplained_diffs = Vec::new();

    // Time-capture tables do not have SERIAL_ID-based pending key sets; when time lag or
    // unsettled buckets are active and no explicit pending_cdc_keys were supplied, classify
    // non-truncated diffs as Lag rather than false Diff.
    let time_mode_lag_without_key_set =
        pos.is_time_capture() && pos.has_unapplied_range() && pending_cdc_keys.is_empty();

    for diff in diffs {
        if time_mode_lag_without_key_set
            || (pos.has_unapplied_range() && pending_cdc_keys.contains(&diff.key))
        {
            lag_keys.push(diff.clone());
        } else {
            unexplained_diffs.push(diff.clone());
        }
    }

    let status = if unexplained_diffs.is_empty() && !truncated {
        DqStatus::Lag
    } else if pos.open_holes_truncated {
        // Omitted open holes could explain these diffs; never report a confirmed Diff.
        DqStatus::Inconclusive
    } else {
        DqStatus::Diff
    };

    let breakdown = FingerprintLagBreakdown {
        lag_explained_keys: lag_keys.len(),
        unexplained_diff_keys: unexplained_diffs.len(),
        lag_keys,
        unexplained_diffs,
    };
    (status, breakdown)
}

/// The serial window `cdc_vs_log` compares: the explicit one, else the CDC table's bounds.
/// `None` when neither exists (empty CDC table and no window): nothing can be compared, which
/// the check reports as [`DqStatus::Inconclusive`], never `Pass`.
pub fn resolve_cdc_window(
    explicit: Option<(i64, i64)>,
    cdc_bounds: (Option<i64>, Option<i64>),
) -> Option<(i64, i64)> {
    match (explicit, cdc_bounds) {
        (Some(w), _) => Some(w),
        (None, (Some(a), Some(b))) => Some((a, b)),
        _ => None,
    }
}

/// One mismatched `(bucket_id, op_type)` entry in `cdc_vs_log`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct BucketMismatch {
    pub bucket_id: i64,
    pub op_type: String,
    pub oracle_distinct: u64,
    pub doris_distinct: u64,
    pub classified_as_lag: bool,
    /// The counts cover only serials above `log_hw_serial` (the part of a bucket the log has not
    /// ingested yet); `false` for the part at or below the HW.
    #[serde(default)]
    pub above_log_hw: bool,
}

/// Summary of a `cdc_vs_log` comparison.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CdcVsLogSummary {
    pub bucket_size: i64,
    pub total_buckets_compared: usize,
    pub oracle_total_distinct: u64,
    pub doris_total_distinct: u64,
    pub lag_mismatches: Vec<BucketMismatch>,
    pub diff_mismatches: Vec<BucketMismatch>,
}

/// Bucketed counts of one serial range from both sides.
#[derive(Debug, Clone, Copy)]
pub struct CdcBucketWindow<'a> {
    pub oracle: &'a [CdcBucketCount],
    pub doris: &'a [CdcBucketCount],
}

/// An inclusive `[from, to]` serial range.
pub type SerialRange = (i64, i64);

/// Where to split a `[from, to]` serial window at the log HW: `(settled, above_hw)` ranges, each
/// `None` when empty. Serials at or below `log_hw_serial` are settled (a mismatch there is a
/// real diff unless an open hole explains it); serials above it are not ingested yet.
pub fn split_cdc_window_at_log_hw(
    window: SerialRange,
    log_hw_serial: Option<i64>,
) -> (Option<SerialRange>, Option<SerialRange>) {
    let (from, to) = window;
    if from > to {
        return (None, None);
    }
    match log_hw_serial {
        None => (Some(window), None),
        Some(hw) if hw >= to => (Some(window), None),
        Some(hw) if hw < from => (None, Some(window)),
        Some(hw) => (Some((from, hw)), Some((hw + 1, to))),
    }
}

/// Compare Oracle CDC vs Doris log `COUNT(DISTINCT SERIAL_ID || OP_TYPE)` per bucket & op_type
/// over one window whose counts may mix serials on both sides of `log_hw_serial`.
///
/// Only a bucket lying entirely above the HW can be explained as not-yet-ingested: a bucket
/// that crosses the HW could hide a missing event below it behind the un-ingested tail, so it
/// counts as a diff unless an open hole falls inside it. Callers that know the HW should query
/// the two sides separately and use [`classify_cdc_vs_log_split`].
pub fn classify_cdc_vs_log(
    oracle_buckets: &[CdcBucketCount],
    doris_buckets: &[CdcBucketCount],
    bucket_size: i64,
    pos: &CdcPosition,
) -> (DqStatus, CdcVsLogSummary) {
    classify_cdc_vs_log_split(
        CdcBucketWindow {
            oracle: oracle_buckets,
            doris: doris_buckets,
        },
        CdcBucketWindow {
            oracle: &[],
            doris: &[],
        },
        bucket_size,
        pos,
    )
}

/// Compare `cdc_vs_log` counts queried separately for the settled range (serials at or below
/// `log_hw_serial`) and the not-yet-ingested range above it (see
/// [`split_cdc_window_at_log_hw`]).
///
/// - Above the HW, Oracle having at least as many events as the log is `Lag`.
/// - At or below the HW, a mismatch is `Lag` only when an open hole falls inside the bucket
///   (or the whole bucket lies above the HW, for callers that did not split); otherwise `Diff`.
pub fn classify_cdc_vs_log_split(
    settled: CdcBucketWindow<'_>,
    above_hw: CdcBucketWindow<'_>,
    bucket_size: i64,
    pos: &CdcPosition,
) -> (DqStatus, CdcVsLogSummary) {
    let bsize = bucket_size.max(1);
    let mut summary = CdcVsLogSummary {
        bucket_size: bsize,
        total_buckets_compared: 0,
        oracle_total_distinct: 0,
        doris_total_distinct: 0,
        lag_mismatches: Vec::new(),
        diff_mismatches: Vec::new(),
    };
    compare_buckets(settled, false, bsize, pos, &mut summary);
    compare_buckets(above_hw, true, bsize, pos, &mut summary);

    let status = if summary.diff_mismatches.is_empty() && summary.lag_mismatches.is_empty() {
        DqStatus::Pass
    } else if summary.diff_mismatches.is_empty() {
        DqStatus::Lag
    } else if pos.open_holes_truncated {
        // Omitted open holes could fall inside the mismatched buckets; never confirm Diff.
        DqStatus::Inconclusive
    } else {
        DqStatus::Diff
    };
    (status, summary)
}

fn compare_buckets(
    window: CdcBucketWindow<'_>,
    above_hw: bool,
    bsize: i64,
    pos: &CdcPosition,
    summary: &mut CdcVsLogSummary,
) {
    let mut ora_map: BTreeMap<(i64, String), u64> = BTreeMap::new();
    let mut dor_map: BTreeMap<(i64, String), u64> = BTreeMap::new();
    for b in window.oracle {
        *ora_map.entry((b.bucket_id, b.op_type.clone())).or_insert(0) += b.distinct_count;
        summary.oracle_total_distinct += b.distinct_count;
    }
    for b in window.doris {
        *dor_map.entry((b.bucket_id, b.op_type.clone())).or_insert(0) += b.distinct_count;
        summary.doris_total_distinct += b.distinct_count;
    }

    let mut all_keys: BTreeMap<(i64, String), ()> = BTreeMap::new();
    for k in ora_map.keys().chain(dor_map.keys()) {
        all_keys.insert(k.clone(), ());
    }
    summary.total_buckets_compared += all_keys.len();

    for (bucket_id, op_type) in all_keys.keys() {
        let key = (*bucket_id, op_type.clone());
        let o = ora_map.get(&key).copied().unwrap_or(0);
        let d = dor_map.get(&key).copied().unwrap_or(0);
        if o == d {
            continue;
        }
        let bucket_start = bucket_id.saturating_mul(bsize);
        let bucket_end = bucket_start.saturating_add(bsize - 1);

        // Explained by lag when the counts are all above the HW (Oracle ahead of the log), or
        // an active open hole falls within `[bucket_start, bucket_end]`.
        let uningested =
            o >= d && (above_hw || pos.log_hw_serial.is_some_and(|hw| bucket_start > hw));
        let has_open_hole_in_bucket = pos
            .open_holes
            .iter()
            .any(|&h| h >= bucket_start && h <= bucket_end);

        let is_lag = uningested || has_open_hole_in_bucket;
        let mismatch = BucketMismatch {
            bucket_id: *bucket_id,
            op_type: op_type.clone(),
            oracle_distinct: o,
            doris_distinct: d,
            classified_as_lag: is_lag,
            above_log_hw: above_hw,
        };
        if is_lag {
            summary.lag_mismatches.push(mismatch);
        } else {
            summary.diff_mismatches.push(mismatch);
        }
    }
}

/// Resolve the half-open time window `(lo_micros, hi_micros]` (native coordinates) for time-mode
/// `cdc_vs_log`, enforcing the `max_buckets` budget.
///
/// Returns `None` when neither an explicit window nor non-empty Oracle bounds exist (reported as
/// [`DqStatus::Inconclusive`], never `Pass`). When the window spans more than `max_buckets`
/// buckets, clamps it to the most recent `max_buckets` buckets and returns `truncated = true`.
pub fn resolve_time_cdc_window(
    explicit: Option<(i64, i64)>,
    oracle_bounds: (Option<i64>, Option<i64>),
    bucket_secs: u64,
    max_buckets: usize,
) -> Option<(TimeRange, bool)> {
    let (lo, hi) = match (explicit, oracle_bounds) {
        (Some((a, b)), _) if b > a => (a, b),
        (None, (Some(min_us), Some(max_us))) if max_us >= min_us => {
            (min_us.saturating_sub(1), max_us)
        }
        _ => return None,
    };
    let bucket_us = i64::try_from(bucket_secs.max(1))
        .unwrap_or(60)
        .saturating_mul(1_000_000);
    let first_bucket = lo.saturating_add(1).div_euclid(bucket_us) * bucket_us;
    let last_bucket = hi.div_euclid(bucket_us) * bucket_us;
    let span_buckets = ((last_bucket.saturating_sub(first_bucket)) / bucket_us).saturating_add(1);
    if max_buckets > 0 && span_buckets > i64::try_from(max_buckets).unwrap_or(i64::MAX) {
        let keep_span = i64::try_from(max_buckets - 1)
            .unwrap_or(i64::MAX)
            .saturating_mul(bucket_us);
        let clamped_lo = last_bucket
            .saturating_sub(keep_span)
            .saturating_sub(1)
            .max(lo);
        Some((TimeRange::new(clamped_lo, hi), true))
    } else {
        Some((TimeRange::new(lo, hi), false))
    }
}

/// Summary of a time-mode `cdc_vs_log` comparison (Oracle queue `COUNT(*)` vs Doris log
/// `COUNT(DISTINCT cdc_rowid)` per minute bucket in native coordinates).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TimeCdcVsLogSummary {
    pub bucket_secs: u64,
    pub settled_buckets_compared: usize,
    pub matched_settled_buckets: usize,
    pub oracle_settled_rows: u64,
    pub doris_settled_rows: u64,
    /// Unsettled buckets inside the settle window or active ledger (reported as pending, never
    /// as failures).
    pub pending_buckets: Vec<TimeBucketMismatch>,
    /// Settled buckets whose Oracle and Doris counts disagreed.
    pub diff_buckets: Vec<TimeBucketMismatch>,
    /// True when the comparison hit the bucket budget or the unsettled-bucket list was truncated.
    /// Truncated comparisons never report [`DqStatus::Pass`].
    pub truncated: bool,
}

/// Compare per-bucket Oracle queue `COUNT(*)` vs Doris log `COUNT(DISTINCT cdc_rowid)` for a
/// time-capture table.
///
/// Only settled buckets count toward pass/diff; unsettled buckets are reported as pending, not
/// failures. Truncated runs (window clamped by `max_buckets`, bucket count exceeding
/// `max_buckets`, or `pos.unsettled_buckets_truncated`) never report `Pass`.
pub fn classify_time_cdc_vs_log(
    oracle_buckets: &[TimeBucketCount],
    doris_buckets: &[TimeBucketCount],
    bucket_secs: u64,
    pos: &CdcPosition,
    window_truncated: bool,
    max_buckets: usize,
) -> (DqStatus, TimeCdcVsLogSummary) {
    let mut ora_map: BTreeMap<i64, u64> = BTreeMap::new();
    for b in oracle_buckets {
        *ora_map.entry(b.bucket_key_micros).or_insert(0) += b.count;
    }
    let mut dor_map: BTreeMap<i64, u64> = BTreeMap::new();
    for b in doris_buckets {
        *dor_map.entry(b.bucket_key_micros).or_insert(0) += b.count;
    }

    let all_keys: BTreeSet<i64> = ora_map.keys().chain(dor_map.keys()).copied().collect();
    let buckets_over_cap = max_buckets > 0 && all_keys.len() > max_buckets;
    let truncated = window_truncated || buckets_over_cap;
    let limit = if max_buckets > 0 {
        max_buckets
    } else {
        usize::MAX
    };

    let mut summary = TimeCdcVsLogSummary {
        bucket_secs,
        settled_buckets_compared: 0,
        matched_settled_buckets: 0,
        oracle_settled_rows: 0,
        doris_settled_rows: 0,
        pending_buckets: Vec::new(),
        diff_buckets: Vec::new(),
        truncated: truncated || pos.unsettled_buckets_truncated,
    };

    for bkt in all_keys.into_iter().take(limit) {
        let o = ora_map.get(&bkt).copied().unwrap_or(0);
        let d = dor_map.get(&bkt).copied().unwrap_or(0);
        if pos.is_bucket_unsettled(bkt, bucket_secs) {
            summary.pending_buckets.push(TimeBucketMismatch {
                bucket_key_micros: bkt,
                oracle_count: o,
                doris_count: d,
            });
            continue;
        }
        summary.settled_buckets_compared += 1;
        summary.oracle_settled_rows += o;
        summary.doris_settled_rows += d;
        if o == d {
            summary.matched_settled_buckets += 1;
        } else {
            summary.diff_buckets.push(TimeBucketMismatch {
                bucket_key_micros: bkt,
                oracle_count: o,
                doris_count: d,
            });
        }
    }

    let status = if !summary.diff_buckets.is_empty() {
        if pos.unsettled_buckets_truncated {
            DqStatus::Inconclusive
        } else {
            DqStatus::Diff
        }
    } else if summary.truncated
        || (summary.settled_buckets_compared == 0 && summary.pending_buckets.is_empty())
    {
        DqStatus::Inconclusive
    } else if summary
        .pending_buckets
        .iter()
        .any(|p| p.oracle_count != p.doris_count)
    {
        DqStatus::Lag
    } else {
        DqStatus::Pass
    };

    (status, summary)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::types::DiffKind;

    #[test]
    fn count_lag_classification_distinguishes_lag_and_true_diff() {
        let pos_lag = CdcPosition {
            oracle_max_serial: Some(105),
            log_hw_serial: Some(100),
            applied_hw_serial: Some(100),
            open_holes: vec![],
            open_holes_truncated: false,
            ..CdcPosition::default()
        };
        assert_eq!(classify_count(1000, 1000, &pos_lag, 5), DqStatus::Pass);
        // Delta = 3 <= 5 pending events -> Lag
        assert_eq!(classify_count(1003, 1000, &pos_lag, 5), DqStatus::Lag);
        // Delta = 10 > 5 pending events -> Diff
        assert_eq!(classify_count(1010, 1000, &pos_lag, 5), DqStatus::Diff);

        // Fully caught up -> any delta is Diff
        let pos_caught_up = CdcPosition {
            oracle_max_serial: Some(100),
            log_hw_serial: Some(100),
            applied_hw_serial: Some(100),
            open_holes: vec![],
            open_holes_truncated: false,
            ..CdcPosition::default()
        };
        assert_eq!(
            classify_count(1001, 1000, &pos_caught_up, 0),
            DqStatus::Diff
        );
    }

    #[test]
    fn time_capture_lag_classification_uses_time_lag_and_unsettled_buckets() {
        let base_ts = 1_766_448_000_000_000i64;
        let lagging = CdcPosition {
            capture_mode: dse_core::time_capture::CdcCaptureMode::Time,
            hw_ts_micros: Some(base_ts),
            hw_ts_micros_min: Some(base_ts),
            time_lag_seconds: Some(15),
            unsettled_buckets: 2,
            time_capture_paused: false,
            ..CdcPosition::default()
        };
        assert!(lagging.is_time_capture());
        assert!(lagging.has_unapplied_range());
        assert_eq!(classify_count(100, 100, &lagging, 0), DqStatus::Pass);
        assert_eq!(classify_count(105, 100, &lagging, 0), DqStatus::Lag);
        assert!(lagging.to_position_string().contains("hw_ts="));
        assert!(lagging.to_position_string().contains("time_lag=15s"));
        assert!(lagging.to_position_string().contains("unsettled=2"));

        // Fingerprint diffs during time lag classify as Lag when no serial pending key set exists.
        let d1 = RowDiff {
            kind: DiffKind::MissingInRaw,
            key: vec!["K1".into()],
            columns: vec![],
        };
        let (st, br) = classify_fingerprint_diffs(
            1,
            std::slice::from_ref(&d1),
            false,
            &lagging,
            &HashSet::new(),
        );
        assert_eq!(st, DqStatus::Lag);
        assert_eq!(br.lag_explained_keys, 1);
        assert_eq!(br.unexplained_diff_keys, 0);

        // Zero time lag and zero unsettled buckets -> any delta is a real Diff.
        let caught_up = CdcPosition {
            time_lag_seconds: Some(0),
            unsettled_buckets: 0,
            ..lagging.clone()
        };
        assert!(!caught_up.has_unapplied_range());
        assert_eq!(classify_count(105, 100, &caught_up, 0), DqStatus::Diff);
        let (st, _) = classify_fingerprint_diffs(
            1,
            std::slice::from_ref(&d1),
            false,
            &caught_up,
            &HashSet::new(),
        );
        assert_eq!(st, DqStatus::Diff);

        // A paused stream is NOT transient lag -> Diff, and the position records the actual
        // pause code and kind (DSE-013 rows deleted, DSE-014 clock step, or unknown).
        let paused = CdcPosition {
            time_capture_paused: true,
            time_capture_pause: Some("DSE-013(rows_deleted)".into()),
            ..lagging.clone()
        };
        assert!(!paused.has_unapplied_range());
        assert_eq!(classify_count(105, 100, &paused, 0), DqStatus::Diff);
        assert!(
            paused
                .to_position_string()
                .contains("paused=DSE-013(rows_deleted)")
        );
        let stepped = CdcPosition {
            time_capture_paused: true,
            time_capture_pause: Some("DSE-014(clock_stepped_back)".into()),
            ..lagging.clone()
        };
        assert!(!stepped.has_unapplied_range());
        let s = stepped.to_position_string();
        assert!(s.contains("paused=DSE-014(clock_stepped_back)"), "{s}");
        assert!(!s.contains("DSE-013"), "{s}");
        let unlabeled = CdcPosition {
            time_capture_paused: true,
            ..lagging
        };
        let s = unlabeled.to_position_string();
        assert!(
            s.contains("paused=unknown") && !s.contains("DSE-013"),
            "{s}"
        );
    }

    #[test]
    fn time_cdc_vs_log_counts_only_settled_buckets_and_handles_truncation() {
        let m0 = 1_766_448_000_000_000i64; // minute 0 (settled)
        let m1 = m0 + 60_000_000; // minute 1 (settled)
        let m2 = m0 + 120_000_000; // minute 2 (unsettled: in settle window)
        let hw = m2 + 30_000_000;
        let pos = CdcPosition {
            capture_mode: dse_core::time_capture::CdcCaptureMode::Time,
            hw_ts_micros: Some(hw),
            hw_ts_micros_min: Some(hw),
            settle_window_secs: Some(120), // floor = hw - 120s = m0 + 30s -> m0 settled, m1 & m2 > floor? Wait:
            // let's place hw at m2 + 30s and settle_window = 60s -> floor = m1 + 30s -> m0, m1 settled; m2 unsettled!
            unsettled_bucket_keys: vec![m2],
            unsettled_buckets: 1,
            ..CdcPosition::default()
        };
        let pos = CdcPosition {
            settle_window_secs: Some(60),
            ..pos
        };
        assert!(!pos.is_bucket_unsettled(m0, 60));
        assert!(!pos.is_bucket_unsettled(m1, 60));
        assert!(pos.is_bucket_unsettled(m2, 60));

        // 1. Settled buckets match, unsettled bucket m2 differs -> Lag (not Diff), pending reported.
        let ora = vec![
            TimeBucketCount {
                bucket_key_micros: m0,
                count: 10,
                rowid_digest: 0,
            },
            TimeBucketCount {
                bucket_key_micros: m1,
                count: 20,
                rowid_digest: 0,
            },
            TimeBucketCount {
                bucket_key_micros: m2,
                count: 5,
                rowid_digest: 0,
            },
        ];
        let dor_lag = vec![
            TimeBucketCount {
                bucket_key_micros: m0,
                count: 10,
                rowid_digest: 0,
            },
            TimeBucketCount {
                bucket_key_micros: m1,
                count: 20,
                rowid_digest: 0,
            },
            TimeBucketCount {
                bucket_key_micros: m2,
                count: 2,
                rowid_digest: 0,
            },
        ];
        let (st, sum) = classify_time_cdc_vs_log(&ora, &dor_lag, 60, &pos, false, 100);
        assert_eq!(st, DqStatus::Lag);
        assert_eq!(sum.settled_buckets_compared, 2);
        assert_eq!(sum.matched_settled_buckets, 2);
        assert!(sum.diff_buckets.is_empty());
        assert_eq!(sum.pending_buckets.len(), 1);
        assert_eq!(sum.pending_buckets[0].bucket_key_micros, m2);

        // 2. Settled and unsettled all match -> Pass.
        let (st, sum) = classify_time_cdc_vs_log(&ora, &ora, 60, &pos, false, 100);
        assert_eq!(st, DqStatus::Pass);
        assert_eq!(sum.matched_settled_buckets, 2);
        assert_eq!(sum.pending_buckets.len(), 1);

        // 3. Settled bucket m0 differs -> Diff.
        let dor_diff = vec![
            TimeBucketCount {
                bucket_key_micros: m0,
                count: 9,
                rowid_digest: 0,
            },
            TimeBucketCount {
                bucket_key_micros: m1,
                count: 20,
                rowid_digest: 0,
            },
            TimeBucketCount {
                bucket_key_micros: m2,
                count: 5,
                rowid_digest: 0,
            },
        ];
        let (st, sum) = classify_time_cdc_vs_log(&ora, &dor_diff, 60, &pos, false, 100);
        assert_eq!(st, DqStatus::Diff);
        assert_eq!(sum.diff_buckets.len(), 1);
        assert_eq!(sum.diff_buckets[0].bucket_key_micros, m0);

        // 4. Truncated window or max_buckets cap -> Inconclusive, NEVER Pass.
        let (st, sum) = classify_time_cdc_vs_log(&ora, &ora, 60, &pos, true, 100);
        assert_eq!(st, DqStatus::Inconclusive);
        assert!(sum.truncated);
        let (st, sum) = classify_time_cdc_vs_log(&ora, &ora, 60, &pos, false, 2);
        assert_eq!(st, DqStatus::Inconclusive);
        assert!(sum.truncated);

        // 5. Truncated unsettled_bucket_keys -> diff is Inconclusive, never confirmed Diff.
        let pos_trunc = CdcPosition {
            unsettled_buckets_truncated: true,
            ..pos
        };
        let (st, _) = classify_time_cdc_vs_log(&ora, &dor_diff, 60, &pos_trunc, false, 100);
        assert_eq!(st, DqStatus::Inconclusive);

        // 6. Window budget resolution clamps large ranges and sets truncated=true.
        assert_eq!(resolve_time_cdc_window(None, (None, None), 60, 10), None);
        let (range, trunc) =
            resolve_time_cdc_window(None, (Some(m0), Some(m0 + 10 * 60_000_000)), 60, 5).unwrap();
        assert!(trunc);
        assert_eq!(range.hi_micros, m0 + 10 * 60_000_000);
        assert_eq!(range.lo_micros, m0 + 6 * 60_000_000 - 1);
    }

    /// Segment fingerprints disagree but the drill-down found no row diff (for example the SQL
    /// hash and the Rust canonicalization disagree): nothing was shown equal, so not Pass.
    #[test]
    fn mismatched_segments_without_row_diffs_are_not_pass() {
        let seg = crate::diff::compare_segments(
            &[crate::types::SegmentFingerprint {
                segment_id: 0,
                row_count: 1,
                hash_sum: 1,
            }],
            &[crate::types::SegmentFingerprint {
                segment_id: 0,
                row_count: 1,
                hash_sum: 2,
            }],
            1,
        );
        assert_eq!(seg.mismatched_segments, vec![0]);
        let (status, _) = classify_fingerprint_diffs(
            seg.mismatched_segments.len(),
            &[],
            false,
            &CdcPosition::default(),
            &HashSet::new(),
        );
        assert_eq!(status, DqStatus::Inconclusive);
        let (status, _) =
            classify_fingerprint_diffs(0, &[], false, &CdcPosition::default(), &HashSet::new());
        assert_eq!(status, DqStatus::Pass);
    }

    #[test]
    fn empty_cdc_window_without_explicit_window_is_not_comparable() {
        assert_eq!(resolve_cdc_window(None, (None, None)), None);
        assert_eq!(resolve_cdc_window(None, (Some(3), Some(9))), Some((3, 9)));
        assert_eq!(resolve_cdc_window(Some((1, 2)), (None, None)), Some((1, 2)));
    }

    #[test]
    fn fingerprint_lag_classification_uses_pending_cdc_keys() {
        let pos = CdcPosition {
            oracle_max_serial: Some(50),
            log_hw_serial: Some(40),
            applied_hw_serial: Some(40),
            open_holes: vec![],
            open_holes_truncated: false,
            ..CdcPosition::default()
        };
        let d1 = RowDiff {
            kind: DiffKind::MissingInRaw,
            key: vec!["VLOT99".into()],
            columns: vec![],
        };
        let d2 = RowDiff {
            kind: DiffKind::ValueDiff,
            key: vec!["VLOT01".into()],
            columns: vec![],
        };

        let mut pending = HashSet::new();
        pending.insert(vec!["VLOT99".to_string()]);

        // Only pending key differs -> Lag
        let (st, br) =
            classify_fingerprint_diffs(1, std::slice::from_ref(&d1), false, &pos, &pending);
        assert_eq!(st, DqStatus::Lag);
        assert_eq!(br.lag_explained_keys, 1);
        assert_eq!(br.unexplained_diff_keys, 0);

        // Mix of pending key + non-pending key -> Diff
        let (st, br) = classify_fingerprint_diffs(1, &[d1, d2], false, &pos, &pending);
        assert_eq!(st, DqStatus::Diff);
        assert_eq!(br.lag_explained_keys, 1);
        assert_eq!(br.unexplained_diff_keys, 1);
    }

    #[test]
    fn cdc_vs_log_lag_classification_handles_tail_lag_holes_and_real_diff() {
        let pos = CdcPosition {
            oracle_max_serial: Some(250),
            log_hw_serial: Some(199),
            applied_hw_serial: Some(199),
            open_holes: vec![120],
            open_holes_truncated: false,
            ..CdcPosition::default()
        };
        // Bucket size = 100 -> buckets 0:[0..99], 1:[100..199], 2:[200..299] (wholly above the HW)
        let ora = vec![
            CdcBucketCount {
                bucket_id: 0,
                op_type: "I".into(),
                distinct_count: 100,
            },
            CdcBucketCount {
                bucket_id: 1,
                op_type: "I".into(),
                distinct_count: 100,
            }, // hole 120 in bucket 1
            CdcBucketCount {
                bucket_id: 2,
                op_type: "I".into(),
                distinct_count: 50,
            }, // > log_hw=199
        ];
        let dor_lag = vec![
            CdcBucketCount {
                bucket_id: 0,
                op_type: "I".into(),
                distinct_count: 100,
            },
            CdcBucketCount {
                bucket_id: 1,
                op_type: "I".into(),
                distinct_count: 99,
            },
            CdcBucketCount {
                bucket_id: 2,
                op_type: "I".into(),
                distinct_count: 1,
            },
        ];
        let (st, sum) = classify_cdc_vs_log(&ora, &dor_lag, 100, &pos);
        assert_eq!(st, DqStatus::Lag);
        assert_eq!(sum.lag_mismatches.len(), 2);
        assert!(sum.diff_mismatches.is_empty());

        // Mismatch in settled bucket 0 (<= 99, no open hole) -> Diff!
        let dor_diff = vec![
            CdcBucketCount {
                bucket_id: 0,
                op_type: "I".into(),
                distinct_count: 95,
            },
            CdcBucketCount {
                bucket_id: 1,
                op_type: "I".into(),
                distinct_count: 99,
            },
            CdcBucketCount {
                bucket_id: 2,
                op_type: "I".into(),
                distinct_count: 1,
            },
        ];
        let (st, sum) = classify_cdc_vs_log(&ora, &dor_diff, 100, &pos);
        assert_eq!(st, DqStatus::Diff);
        assert_eq!(sum.diff_mismatches.len(), 1);
        assert_eq!(sum.diff_mismatches[0].bucket_id, 0);
    }

    fn bucket(bucket_id: i64, distinct_count: u64) -> CdcBucketCount {
        CdcBucketCount {
            bucket_id,
            op_type: "I".into(),
            distinct_count,
        }
    }

    /// Bucket 1 is [100..199] and the log HW is 150. Serial 120 (below the HW, no open hole) is
    /// missing from the log, and 160..199 are not ingested yet. Merged per bucket, Oracle still
    /// has more than Doris, which used to read as Lag and hid the missing event.
    #[test]
    fn a_bucket_crossing_the_log_hw_does_not_mask_a_missing_event_below_it() {
        let pos = CdcPosition {
            oracle_max_serial: Some(199),
            log_hw_serial: Some(150),
            applied_hw_serial: Some(150),
            open_holes: vec![],
            open_holes_truncated: false,
            ..CdcPosition::default()
        };
        // 100..=199 in Oracle; 100..=150 minus 120 in the log.
        let (st, sum) = classify_cdc_vs_log(&[bucket(1, 100)], &[bucket(1, 50)], 100, &pos);
        assert_eq!(st, DqStatus::Diff, "{sum:?}");

        // Queried per side of the HW: the settled part shows the missing event as a Diff, the
        // tail is Lag.
        assert_eq!(
            split_cdc_window_at_log_hw((100, 199), pos.log_hw_serial),
            (Some((100, 150)), Some((151, 199)))
        );
        fn w<'a>(oracle: &'a [CdcBucketCount], doris: &'a [CdcBucketCount]) -> CdcBucketWindow<'a> {
            CdcBucketWindow { oracle, doris }
        }
        let (st, sum) = classify_cdc_vs_log_split(
            w(&[bucket(1, 51)], &[bucket(1, 50)]),
            w(&[bucket(1, 49)], &[]),
            100,
            &pos,
        );
        assert_eq!(st, DqStatus::Diff);
        assert_eq!(sum.diff_mismatches.len(), 1);
        assert!(!sum.diff_mismatches[0].above_log_hw);
        assert_eq!(sum.lag_mismatches.len(), 1);
        assert!(sum.lag_mismatches[0].above_log_hw);

        // Nothing missing below the HW: only the tail lags.
        let (st, _) = classify_cdc_vs_log_split(
            w(&[bucket(1, 51)], &[bucket(1, 51)]),
            w(&[bucket(1, 49)], &[]),
            100,
            &pos,
        );
        assert_eq!(st, DqStatus::Lag);

        assert_eq!(
            split_cdc_window_at_log_hw((1, 9), None),
            (Some((1, 9)), None)
        );
        assert_eq!(
            split_cdc_window_at_log_hw((1, 9), Some(9)),
            (Some((1, 9)), None)
        );
        assert_eq!(
            split_cdc_window_at_log_hw((5, 9), Some(4)),
            (None, Some((5, 9)))
        );
    }
}
