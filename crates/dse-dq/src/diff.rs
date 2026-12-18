//! Pure, deterministic segment comparison and key-level drill-down logic.

use crate::types::{ColumnDiff, DiffKind, RowDiff, SegmentFingerprint};
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet};

/// Output of comparing per-segment fingerprints between Oracle and Doris raw.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SegmentCompareSummary {
    pub total_segments: usize,
    pub mismatched_segments: Vec<usize>,
    pub oracle_total_rows: u64,
    pub doris_total_rows: u64,
}

/// Compare Oracle and Doris per-segment `(row_count, hash_sum)` fingerprints.
/// Returns all segment IDs where count or hash sum differ (sorted).
pub fn compare_segments(
    oracle: &[SegmentFingerprint],
    doris: &[SegmentFingerprint],
    total_segments: usize,
) -> SegmentCompareSummary {
    let mut ora_map: BTreeMap<usize, SegmentFingerprint> = BTreeMap::new();
    let mut dor_map: BTreeMap<usize, SegmentFingerprint> = BTreeMap::new();
    let mut oracle_total_rows = 0u64;
    let mut doris_total_rows = 0u64;

    for fp in oracle {
        ora_map.insert(fp.segment_id, *fp);
        oracle_total_rows += fp.row_count;
    }
    for fp in doris {
        dor_map.insert(fp.segment_id, *fp);
        doris_total_rows += fp.row_count;
    }

    let mut all_ids: BTreeSet<usize> = (0..total_segments).collect();
    all_ids.extend(ora_map.keys().copied());
    all_ids.extend(dor_map.keys().copied());

    let mut mismatched_segments = Vec::new();
    for seg_id in all_ids {
        let o = ora_map.get(&seg_id).copied().unwrap_or(SegmentFingerprint {
            segment_id: seg_id,
            row_count: 0,
            hash_sum: 0,
        });
        let d = dor_map.get(&seg_id).copied().unwrap_or(SegmentFingerprint {
            segment_id: seg_id,
            row_count: 0,
            hash_sum: 0,
        });
        if o.row_count != d.row_count || o.hash_sum != d.hash_sum {
            mismatched_segments.push(seg_id);
        }
    }

    SegmentCompareSummary {
        total_segments,
        mismatched_segments,
        oracle_total_rows,
        doris_total_rows,
    }
}

/// Canonicalized row ready for drill-down comparison:
/// `uk` has canonical UK column tokens; `values` has canonical non-UK column tokens in column order.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CanonicalRow {
    pub uk: Vec<String>,
    pub values: Vec<String>,
}

/// Result of drilling down into one or more mismatched segments, capped at `max_diff_keys`.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct DrillDownResult {
    pub diffs: Vec<RowDiff>,
    pub missing_in_raw: usize,
    pub extra_in_raw: usize,
    pub value_diffs: usize,
    pub total_diff_keys: usize,
    pub truncated: bool,
}

/// Compare canonicalized rows fetched from Oracle and Doris raw for mismatched segments,
/// returning missing, extra, and value-diff keys up to `max_diff_keys`.
pub fn drill_down_rows(
    oracle_rows: &[CanonicalRow],
    doris_rows: &[CanonicalRow],
    value_column_names: &[String],
    max_diff_keys: usize,
) -> DrillDownResult {
    // Keep every row per key: canonical keys can repeat (a nullable UK, or values that
    // canonicalize alike), and collapsing them would hide a row-count mismatch.
    let mut ora_map: BTreeMap<&[String], Vec<&[String]>> = BTreeMap::new();
    for r in oracle_rows {
        ora_map.entry(&r.uk).or_default().push(&r.values);
    }
    let mut dor_map: BTreeMap<&[String], Vec<&[String]>> = BTreeMap::new();
    for r in doris_rows {
        dor_map.entry(&r.uk).or_default().push(&r.values);
    }

    let mut all_keys: BTreeSet<&[String]> = BTreeSet::new();
    all_keys.extend(ora_map.keys().copied());
    all_keys.extend(dor_map.keys().copied());

    let mut result = DrillDownResult::default();
    for key in all_keys {
        let mut ov = ora_map.get(key).cloned().unwrap_or_default();
        let mut dv = dor_map.get(key).cloned().unwrap_or_default();
        let (kind, columns) = if ov.len() > dv.len() {
            (DiffKind::MissingInRaw, Vec::new())
        } else if ov.len() < dv.len() {
            (DiffKind::ExtraInRaw, Vec::new())
        } else {
            ov.sort_unstable();
            dv.sort_unstable();
            let Some((o, d)) = ov.iter().zip(dv.iter()).find(|(o, d)| o != d) else {
                continue;
            };
            let col_diffs: Vec<ColumnDiff> = o
                .iter()
                .zip(d.iter())
                .enumerate()
                .filter(|(_, (o_val, d_val))| o_val != d_val)
                .map(|(idx, (o_val, d_val))| ColumnDiff {
                    column: value_column_names
                        .get(idx)
                        .cloned()
                        .unwrap_or_else(|| format!("col_{idx}")),
                    oracle: o_val.clone(),
                    doris: d_val.clone(),
                })
                .collect();
            (DiffKind::ValueDiff, col_diffs)
        };
        match kind {
            DiffKind::MissingInRaw => result.missing_in_raw += 1,
            DiffKind::ExtraInRaw => result.extra_in_raw += 1,
            DiffKind::ValueDiff => result.value_diffs += 1,
        }
        result.total_diff_keys += 1;
        if result.diffs.len() < max_diff_keys {
            result.diffs.push(RowDiff {
                kind,
                key: key.to_vec(),
                columns,
            });
        } else {
            result.truncated = true;
        }
    }
    result
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn compare_segments_detects_count_and_hash_mismatches() {
        let ora = vec![
            SegmentFingerprint {
                segment_id: 0,
                row_count: 10,
                hash_sum: 111,
            },
            SegmentFingerprint {
                segment_id: 1,
                row_count: 5,
                hash_sum: 222,
            },
            SegmentFingerprint {
                segment_id: 2,
                row_count: 3,
                hash_sum: 333,
            },
        ];
        let dor = vec![
            SegmentFingerprint {
                segment_id: 0,
                row_count: 10,
                hash_sum: 111,
            },
            SegmentFingerprint {
                segment_id: 1,
                row_count: 5,
                hash_sum: 999,
            }, // value diff
            SegmentFingerprint {
                segment_id: 2,
                row_count: 2,
                hash_sum: 333,
            }, // missing row
        ];
        let summary = compare_segments(&ora, &dor, 4);
        assert_eq!(summary.mismatched_segments, vec![1, 2]);
        assert_eq!(summary.oracle_total_rows, 18);
        assert_eq!(summary.doris_total_rows, 17);
    }

    #[test]
    fn duplicate_keys_are_not_collapsed_into_a_false_pass() {
        // Two Oracle rows share a canonical key (e.g. a nullable UK with NULLs); Doris raw holds
        // one. The segment fingerprints disagree on row_count, so drill-down must not report
        // "no diff keys" (which classifies as Pass).
        let cols = vec!["QTY".to_string()];
        let row = |v: &str| CanonicalRow {
            uk: vec!["N".into()],
            values: vec![v.into()],
        };
        let ora = vec![row("V1"), row("V1")];
        let dor = vec![row("V1")];
        let seg = compare_segments(
            &[SegmentFingerprint {
                segment_id: 0,
                row_count: 2,
                hash_sum: 20,
            }],
            &[SegmentFingerprint {
                segment_id: 0,
                row_count: 1,
                hash_sum: 10,
            }],
            1,
        );
        assert_eq!(seg.mismatched_segments, vec![0]);
        let drill = drill_down_rows(&ora, &dor, &cols, 100);
        assert_eq!(drill.missing_in_raw, 1, "{drill:?}");
        assert_eq!(drill.total_diff_keys, 1);
        assert_eq!(drill.diffs[0].kind, DiffKind::MissingInRaw);

        // The reverse (an extra duplicate in raw) and differing duplicates are diffs too.
        let drill = drill_down_rows(&dor, &ora, &cols, 100);
        assert_eq!(drill.extra_in_raw, 1, "{drill:?}");
        let drill = drill_down_rows(&[row("V1"), row("V2")], &[row("V2"), row("V1")], &cols, 100);
        assert_eq!(
            drill.total_diff_keys, 0,
            "same multiset of rows is not a diff"
        );
        let drill = drill_down_rows(&[row("V1"), row("V2")], &[row("V1"), row("V3")], &cols, 100);
        assert_eq!(drill.total_diff_keys, 1, "{drill:?}");
    }

    #[test]
    fn drill_down_identifies_missing_extra_and_value_diff_and_respects_cap() {
        let cols = vec!["QTY".to_string(), "STATUS".to_string()];
        let ora = vec![
            CanonicalRow {
                uk: vec!["V1".into()],
                values: vec!["V10.00".into(), "VOK".into()],
            },
            CanonicalRow {
                uk: vec!["V2".into()],
                values: vec!["V20.00".into(), "VOK".into()],
            }, // changed
            CanonicalRow {
                uk: vec!["V3".into()],
                values: vec!["V30.00".into(), "VOK".into()],
            }, // missing in raw
        ];
        let dor = vec![
            CanonicalRow {
                uk: vec!["V1".into()],
                values: vec!["V10.00".into(), "VOK".into()],
            },
            CanonicalRow {
                uk: vec!["V2".into()],
                values: vec!["V25.00".into(), "VOK".into()],
            },
            CanonicalRow {
                uk: vec!["V4".into()],
                values: vec!["V40.00".into(), "VOK".into()],
            }, // extra in raw
        ];

        let full = drill_down_rows(&ora, &dor, &cols, 100);
        assert!(!full.truncated);
        assert_eq!(full.missing_in_raw, 1);
        assert_eq!(full.extra_in_raw, 1);
        assert_eq!(full.value_diffs, 1);
        assert_eq!(full.total_diff_keys, 3);
        assert_eq!(full.diffs[0].kind, DiffKind::ValueDiff);
        assert_eq!(full.diffs[0].key, vec!["V2"]);
        assert_eq!(full.diffs[0].columns.len(), 1);
        assert_eq!(full.diffs[0].columns[0].column, "QTY");
        assert_eq!(full.diffs[1].kind, DiffKind::MissingInRaw);
        assert_eq!(full.diffs[1].key, vec!["V3"]);
        assert_eq!(full.diffs[2].kind, DiffKind::ExtraInRaw);
        assert_eq!(full.diffs[2].key, vec!["V4"]);

        // Cap at 2 keys -> truncates
        let capped = drill_down_rows(&ora, &dor, &cols, 2);
        assert!(capped.truncated);
        assert_eq!(capped.diffs.len(), 2);
        assert_eq!(capped.total_diff_keys, 3);
    }
}
