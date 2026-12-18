//! Lag classification rules (design section 13.1):
//!
//! Records the CDC position at check time and classifies differences that lie inside the
//! not-yet-applied (or not-yet-ingested) CDC range as [`DqStatus::Lag`] rather than
//! [`DqStatus::Diff`].

use crate::types::{CdcBucketCount, CdcPosition, DqStatus, RowDiff};
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, HashSet};

/// Classify a `source_vs_raw_count` result given the CDC position and the upper bound on
/// unapplied row-count delta (`pending_row_delta_bound`, e.g. count of unapplied CDC events
/// with `SERIAL_ID > applied_hw` or in `open_holes`).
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
    if pos.has_unapplied_range()
        && pending_row_delta_bound > 0
        && abs_delta <= pending_row_delta_bound
    {
        DqStatus::Lag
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

    for diff in diffs {
        if pos.has_unapplied_range() && pending_cdc_keys.contains(&diff.key) {
            lag_keys.push(diff.clone());
        } else {
            unexplained_diffs.push(diff.clone());
        }
    }

    let status = if unexplained_diffs.is_empty() && !truncated {
        DqStatus::Lag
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

/// Compare Oracle CDC vs Doris log `COUNT(DISTINCT SERIAL_ID || OP_TYPE)` per bucket & op_type,
/// classifying mismatches inside the not-yet-ingested range (`> log_hw_serial`) or containing
/// an open hole as `Lag` rather than `Diff`.
pub fn classify_cdc_vs_log(
    oracle_buckets: &[CdcBucketCount],
    doris_buckets: &[CdcBucketCount],
    bucket_size: i64,
    pos: &CdcPosition,
) -> (DqStatus, CdcVsLogSummary) {
    let bsize = bucket_size.max(1);
    let mut ora_map: BTreeMap<(i64, String), u64> = BTreeMap::new();
    let mut dor_map: BTreeMap<(i64, String), u64> = BTreeMap::new();
    let mut oracle_total_distinct = 0u64;
    let mut doris_total_distinct = 0u64;

    for b in oracle_buckets {
        *ora_map.entry((b.bucket_id, b.op_type.clone())).or_insert(0) += b.distinct_count;
        oracle_total_distinct += b.distinct_count;
    }
    for b in doris_buckets {
        *dor_map.entry((b.bucket_id, b.op_type.clone())).or_insert(0) += b.distinct_count;
        doris_total_distinct += b.distinct_count;
    }

    let mut all_keys: BTreeMap<(i64, String), ()> = BTreeMap::new();
    for k in ora_map.keys().chain(dor_map.keys()) {
        all_keys.insert(k.clone(), ());
    }

    let mut lag_mismatches = Vec::new();
    let mut diff_mismatches = Vec::new();

    for (bucket_id, op_type) in all_keys.keys() {
        let o = ora_map
            .get(&(*bucket_id, op_type.clone()))
            .copied()
            .unwrap_or(0);
        let d = dor_map
            .get(&(*bucket_id, op_type.clone()))
            .copied()
            .unwrap_or(0);
        if o == d {
            continue;
        }
        let bucket_start = bucket_id.saturating_mul(bsize);
        let bucket_end = bucket_start.saturating_add(bsize - 1);

        // A bucket mismatch is explained by lag if:
        // 1. The bucket extends beyond `log_hw_serial` (and Oracle has more events than Doris), OR
        // 2. Any active open hole falls within `[bucket_start, bucket_end]`.
        let overlaps_uningested = pos
            .log_hw_serial
            .is_some_and(|hw| bucket_end > hw && o >= d);
        let has_open_hole_in_bucket = pos
            .open_holes
            .iter()
            .any(|&h| h >= bucket_start && h <= bucket_end);

        let is_lag = overlaps_uningested || has_open_hole_in_bucket;
        let mismatch = BucketMismatch {
            bucket_id: *bucket_id,
            op_type: op_type.clone(),
            oracle_distinct: o,
            doris_distinct: d,
            classified_as_lag: is_lag,
        };
        if is_lag {
            lag_mismatches.push(mismatch);
        } else {
            diff_mismatches.push(mismatch);
        }
    }

    let status = if diff_mismatches.is_empty() && lag_mismatches.is_empty() {
        DqStatus::Pass
    } else if diff_mismatches.is_empty() {
        DqStatus::Lag
    } else {
        DqStatus::Diff
    };

    let summary = CdcVsLogSummary {
        bucket_size: bsize,
        total_buckets_compared: all_keys.len(),
        oracle_total_distinct,
        doris_total_distinct,
        lag_mismatches,
        diff_mismatches,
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
        };
        assert_eq!(
            classify_count(1001, 1000, &pos_caught_up, 0),
            DqStatus::Diff
        );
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
            log_hw_serial: Some(200),
            applied_hw_serial: Some(200),
            open_holes: vec![120],
        };
        // Bucket size = 100 -> buckets 0:[0..99], 1:[100..199], 2:[200..299]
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
            }, // > log_hw=200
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
}
