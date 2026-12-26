//! Reconcile job core (docs/design.md 2.3): compare the Oracle CDC table with the
//! Doris log by `SERIAL_ID` bucket and find exactly which `(serial_id, op)` keys
//! are missing from the log.
//!
//! - Both sides are read as sets of distinct `(serial_id, op)` keys. The log is
//!   at-least-once and may hold duplicates, so every count is `COUNT(DISTINCT)`.
//! - Per bucket the sides return the distinct key count and a cheap checksum
//!   ([`key_checksum`] summed over the bucket). Buckets that differ are split again
//!   (`fanout` sub-buckets per bucket) until they are at most `leaf_width` serials
//!   wide, then the keys of both sides are fetched and diffed. A bucket where one
//!   side is empty is reported as a whole range without fetching keys.
//! - Each side call is one query; several buckets are batched into one query.
//!   `max_queries` caps a run; whatever is left is reported as unresolved and
//!   should be re-pulled whole.
//! - Keys above the applied high watermark or inside an open hole are pending
//!   (the CDC reader has not had them yet), not missing. Nothing below the purge
//!   bound is compared, so purged rows never show up as missing or extra.
//! - Rows in the log that Oracle does not have are reported, never deleted.
//!
//! The module never names a physical engine metadata column; the Doris side asks
//! [`dse_core::meta_columns::MetaColumnNames`] for them.

pub mod doris;
pub mod engine;
pub mod oracle_side;
pub mod sql;
pub mod testing;
pub mod time_mode;

pub use doris::DorisLogSide;
pub use engine::reconcile;
pub use oracle_side::OracleCdcSide;
pub use time_mode::{
    DorisTimeLogSide, FakeTimeSide, OracleTimeCdcSide, TimeBucketCount, TimeBucketMismatch,
    TimeKeySide, TimeRange, TimeReconcileBinding, TimeReconcileLimits, TimeReconcileReport,
    TimeReconcileRequest, TimeRepairBucket, reconcile_time,
};

use async_trait::async_trait;
use dse_core::cdc_holes::Tracker;
use dse_core::meta_columns::MetaColumnNames;
use dse_core::{Error, Result};
use dse_source_oracle::CdcColumnNames;
use serde::{Deserialize, Serialize};

/// Half-open serial range `[start, end)`.
#[derive(
    Debug, Clone, Copy, Default, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize,
)]
pub struct SerialRange {
    pub start: u64,
    pub end: u64,
}

impl SerialRange {
    pub fn new(start: u64, end: u64) -> Self {
        Self { start, end }
    }
    pub fn len(&self) -> u64 {
        self.end.saturating_sub(self.start)
    }
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }
    pub fn contains(&self, serial: u64) -> bool {
        self.start <= serial && serial < self.end
    }
}

/// Inclusive `cdc_date` bounds of the Doris log rows a reconcile reads (partition pruning).
/// Both come from the data position (the `CREATED_AT` of the range ends), never the clock.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct LogDates {
    pub from: Option<chrono::NaiveDate>,
    pub to: Option<chrono::NaiveDate>,
}

/// One CDC event key: the serial id and the op (`I`, `B`, `U`, `D`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct Key {
    pub serial: u64,
    pub op: char,
}

/// Distinct key count and checksum of one sub-bucket of a [`Probe`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct BucketDigest {
    /// Index of the probe in the request slice.
    pub probe: usize,
    /// Sub-bucket `(serial - probe.range.start) / probe.width`.
    pub bucket: u64,
    pub count: u64,
    pub checksum: u64,
}

/// Split `range` into sub-buckets `width` serials wide and digest each.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Probe {
    pub range: SerialRange,
    pub width: u64,
}

impl Probe {
    pub fn buckets(&self) -> u64 {
        self.range.len().div_ceil(self.width)
    }
    pub fn bucket_range(&self, bucket: u64) -> SerialRange {
        let start = self.range.start + bucket * self.width;
        SerialRange::new(start, (start + self.width).min(self.range.end))
    }
}

/// Checksum modulus (2^31 - 1) and multipliers; the SQL on both sides uses the same.
pub const CHECKSUM_MOD: u64 = 2_147_483_647;
pub const CHECKSUM_SERIAL_MUL: u64 = 506_952_114;
pub const CHECKSUM_HIGH_MUL: u64 = 104_729;
pub const CHECKSUM_OP_MUL: u64 = 40_503;

/// Per-key checksum term: `x = ((serial mod P) * A + ((serial / P) mod P) * C + ascii(op) * B) mod P`, then
/// `x^5 mod P`. A bucket's checksum is the sum over its distinct keys (fits in 63 bits
/// for < 2^32 keys). The fifth power (a bijection mod P, as 5 does not divide P - 1)
/// keeps the sum from being linear in the serials: with a linear term, a missing pair
/// and an extra pair with the same serial sum and ops would cancel out.
pub fn key_checksum(key: Key) -> u64 {
    let op = u64::from(key.op as u32 & 0xff);
    let x = ((key.serial % CHECKSUM_MOD) * CHECKSUM_SERIAL_MUL
        + ((key.serial / CHECKSUM_MOD) % CHECKSUM_MOD) * CHECKSUM_HIGH_MUL
        + op * CHECKSUM_OP_MUL)
        % CHECKSUM_MOD;
    let x2 = x * x % CHECKSUM_MOD;
    let x4 = x2 * x2 % CHECKSUM_MOD;
    x4 * x % CHECKSUM_MOD
}

/// One side of the comparison (Oracle CDC table or Doris log).
#[async_trait]
pub trait KeySide: Send + Sync {
    /// Distinct-key digest per non-empty sub-bucket of every probe.
    async fn digests(&self, probes: &[Probe]) -> Result<Vec<BucketDigest>>;
    /// Distinct keys inside the given ranges.
    async fn keys(&self, ranges: &[SerialRange]) -> Result<Vec<Key>>;
    /// Distinct keys inside the given ranges, capped at `max_keys` if `Some`.
    /// Returns `(keys, truncated)` where `truncated` is `true` when more keys exist
    /// beyond `max_keys`.
    async fn keys_limited(
        &self,
        ranges: &[SerialRange],
        max_keys: Option<usize>,
    ) -> Result<(Vec<Key>, bool)> {
        let mut keys = self.keys(ranges).await?;
        if let Some(limit) = max_keys {
            keys.sort();
            keys.dedup();
            if keys.len() > limit {
                keys.truncate(limit);
                return Ok((keys, true));
            }
        }
        Ok((keys, false))
    }
    /// Maximum probes executed in a single underlying SQL digest statement.
    fn max_probes_per_sql(&self) -> usize {
        crate::sql::ORACLE_DIGEST_MAX_PROBES
    }
    /// Maximum ranges executed in a single underlying SQL key statement.
    fn max_ranges_per_sql(&self) -> usize {
        crate::sql::ORACLE_KEY_MAX_RANGES
    }
}

/// Where the rows live: the Oracle CDC table and the Doris log table of one source table.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ReconcileBinding {
    pub oracle_owner: String,
    pub oracle_cdc_table: String,
    /// Oracle CDC column names (serial id and op are used).
    pub cdc_columns: CdcColumnNames,
    pub doris_db: String,
    pub doris_log_table: String,
    /// Physical names of the log's metadata columns.
    pub meta_names: MetaColumnNames,
    /// Compare only log rows of this epoch (SwitchSource), if set.
    pub log_epoch: Option<i64>,
}

/// Query budget and narrowing shape.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct ReconcileLimits {
    /// Total queries per run, both sides counted (at least 2).
    pub max_queries: u32,
    /// Sub-buckets per differing bucket when narrowing (at least 2).
    pub fanout: u64,
    /// A differing bucket at most this many serials wide has its keys fetched.
    pub leaf_width: u64,
    /// Buckets per digest query (`UNION ALL` branches).
    pub max_probes_per_query: usize,
    /// Total serial width of the ranges in one key query.
    pub max_leaf_width_per_query: u64,
}

impl Default for ReconcileLimits {
    fn default() -> Self {
        Self {
            max_queries: 24,
            fanout: 16,
            leaf_width: 1024,
            max_probes_per_query: crate::sql::ORACLE_DIGEST_MAX_PROBES,
            max_leaf_width_per_query: 32_768,
        }
    }
}

/// One run's input. The range normally runs from the last fully reconciled point
/// to the applied high watermark + 1.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ReconcileRequest {
    pub range: SerialRange,
    pub bucket_size: u64,
    /// Highest serial the CDC reader has written to the log.
    pub applied_high_watermark: u64,
    /// Open holes as inclusive `(start, end)` serial spans.
    pub open_holes: Vec<(u64, u64)>,
    /// Exclusive Oracle purge bound: rows below it may have been purged. `None`: nothing purged.
    pub purge_bound: Option<u64>,
    pub limits: ReconcileLimits,
}

impl ReconcileRequest {
    pub fn new(range: SerialRange, bucket_size: u64, applied_high_watermark: u64) -> Self {
        Self {
            range,
            bucket_size,
            applied_high_watermark,
            open_holes: Vec::new(),
            purge_bound: None,
            limits: ReconcileLimits::default(),
        }
    }

    /// Take the applied high watermark and open holes from the reader's tracker.
    pub fn from_tracker(range: SerialRange, bucket_size: u64, tracker: &Tracker) -> Self {
        let mut req = Self::new(range, bucket_size, tracker.high_watermark());
        req.open_holes = tracker
            .holes()
            .iter()
            .map(|(start, h)| (*start, h.end))
            .collect();
        req
    }

    pub fn validate(&self) -> Result<()> {
        let bad = |m: &str| Err(Error::InvalidInput(format!("reconcile: {m}")));
        if self.range.start > self.range.end {
            return bad("range start is after its end");
        }
        if self.bucket_size == 0 {
            return bad("bucket_size must be positive");
        }
        let l = &self.limits;
        if l.max_queries < 2 {
            return bad("max_queries must be at least 2");
        }
        if l.fanout < 2 {
            return bad("fanout must be at least 2");
        }
        if l.leaf_width == 0 || l.max_probes_per_query == 0 || l.max_leaf_width_per_query == 0 {
            return bad("leaf_width and per-query limits must be positive");
        }
        if self.open_holes.iter().any(|(s, e)| s > e) {
            return bad("open hole with start after end");
        }
        Ok(())
    }
}

/// A range compared as a whole, with each side's distinct key count.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct RangeCount {
    pub range: SerialRange,
    pub oracle_keys: u64,
    pub log_keys: u64,
}

/// Result of one run.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct ReconcileReport {
    pub requested: SerialRange,
    /// The part actually compared: `requested` with everything below the purge bound cut off.
    pub compared: SerialRange,
    /// `[requested.start, compared.start)` when the purge bound cut some of it off.
    pub skipped_purged: Option<SerialRange>,
    pub bucket_size: u64,
    /// Top-level buckets in `compared`, and how many matched.
    pub buckets: u64,
    pub matched_buckets: u64,
    /// Matched top-level buckets, merged into ranges.
    pub matched: Vec<SerialRange>,
    /// Keys in Oracle and not in the log (below the high watermark, outside holes).
    pub missing_keys: Vec<Key>,
    /// Ranges where the log has nothing and Oracle has `oracle_keys` keys, all missing.
    pub missing_ranges: Vec<RangeCount>,
    /// Keys not in the log yet that the CDC reader has not had (above the high watermark or in a hole).
    pub pending_keys: Vec<Key>,
    pub pending_ranges: Vec<RangeCount>,
    /// Keys in the log and not in Oracle. Reported only; nothing is deleted.
    pub extra_keys: Vec<Key>,
    /// Ranges where Oracle has nothing and the log has `log_keys` keys.
    pub extra_ranges: Vec<RangeCount>,
    /// Differing ranges left when the query budget ran out; re-pull them whole.
    pub unresolved: Vec<RangeCount>,
    /// What to re-pull from Oracle: missing keys and ranges plus unresolved ranges, merged.
    pub repull: Vec<SerialRange>,
    /// Exclusive: every serial below this is reconciled (matched, or below the purge bound).
    /// Never past the lowest open hole, the high watermark + 1 or anything missing,
    /// pending or unresolved. Extra rows do not hold it back.
    pub reconciled_through: u64,
    pub oracle_queries: u32,
    pub log_queries: u32,
    pub budget_exhausted: bool,
    /// True when key materialization was capped by `max_keys` (report is truncated/inconclusive).
    #[serde(default)]
    pub keys_truncated: bool,
}

impl ReconcileReport {
    /// Recompute `reconciled_through` after missing keys or ranges were removed from the report
    /// (found in the log by a second, unpruned read): the same blockers as the engine, i.e.
    /// the lowest open hole or `hw + 1`, anything missing, pending or unresolved, and the end
    /// of the compared range.
    pub fn recompute_reconciled_through(&mut self, open_holes: &[(u64, u64)], hw: u64) {
        let first = |v: &[RangeCount]| v.iter().map(|r| r.range.start).min().unwrap_or(u64::MAX);
        let lowest_pending = open_holes
            .iter()
            .map(|h| h.0)
            .chain([hw.saturating_add(1)])
            .min()
            .unwrap_or(u64::MAX);
        let low = [
            self.compared.end,
            lowest_pending,
            self.missing_keys.first().map_or(u64::MAX, |k| k.serial),
            self.pending_keys.first().map_or(u64::MAX, |k| k.serial),
            first(&self.missing_ranges),
            first(&self.pending_ranges),
            first(&self.unresolved),
        ]
        .into_iter()
        .min()
        .unwrap_or(self.compared.end);
        self.reconciled_through = low.max(self.compared.start);
        self.repull = merge_ranges(
            self.missing_keys
                .iter()
                .map(|k| SerialRange::new(k.serial, k.serial + 1))
                .chain(self.missing_ranges.iter().map(|r| r.range))
                .chain(self.unresolved.iter().map(|r| r.range))
                .collect(),
        );
    }

    /// Drop the part of the missing and unresolved ranges below `serial`: a second read of
    /// the log verified every Oracle key there. `budget_exhausted` is cleared once no
    /// unresolved range is left.
    pub fn trim_verified_below(&mut self, serial: u64) {
        for v in [&mut self.missing_ranges, &mut self.unresolved] {
            v.retain(|r| r.range.end > serial);
            for r in v.iter_mut() {
                if r.range.start < serial {
                    r.range = SerialRange::new(serial, r.range.end);
                }
            }
        }
        if self.unresolved.is_empty() {
            self.budget_exhausted = false;
        }
    }

    pub fn queries(&self) -> u32 {
        self.oracle_queries + self.log_queries
    }

    /// Nothing missing, pending, unresolved, budget-exhausted, or truncated.
    pub fn is_clean(&self) -> bool {
        self.missing_keys.is_empty()
            && self.missing_ranges.is_empty()
            && self.pending_keys.is_empty()
            && self.pending_ranges.is_empty()
            && self.unresolved.is_empty()
            && !self.budget_exhausted
            && !self.keys_truncated
    }

    /// One line for logs and the console.
    pub fn summary(&self) -> String {
        let sum = |v: &[RangeCount], f: fn(&RangeCount) -> u64| v.iter().map(f).sum::<u64>();
        let mut notes = Vec::new();
        if self.budget_exhausted {
            notes.push("query budget exhausted");
        }
        if self.keys_truncated {
            notes.push("truncated/inconclusive: max_keys reached");
        }
        let suffix = if notes.is_empty() {
            String::new()
        } else {
            format!(" ({})", notes.join("; "))
        };
        format!(
            "reconcile [{}, {}): {}/{} buckets matched; missing {} keys + {} in {} ranges; \
             pending {} keys + {} in {} ranges; extra {} keys + {} in {} ranges; \
             {} unresolved ranges; reconciled through {}; {} queries{suffix}",
            self.compared.start,
            self.compared.end,
            self.matched_buckets,
            self.buckets,
            self.missing_keys.len(),
            sum(&self.missing_ranges, |r| r.oracle_keys),
            self.missing_ranges.len(),
            self.pending_keys.len(),
            sum(&self.pending_ranges, |r| r.oracle_keys),
            self.pending_ranges.len(),
            self.extra_keys.len(),
            sum(&self.extra_ranges, |r| r.log_keys),
            self.extra_ranges.len(),
            self.unresolved.len(),
            self.reconciled_through,
            self.queries(),
        )
    }
}

/// Sort and merge overlapping or touching ranges.
pub fn merge_ranges(mut ranges: Vec<SerialRange>) -> Vec<SerialRange> {
    ranges.retain(|r| !r.is_empty());
    ranges.sort();
    let mut out: Vec<SerialRange> = Vec::with_capacity(ranges.len());
    for r in ranges {
        match out.last_mut() {
            Some(last) if r.start <= last.end => last.end = last.end.max(r.end),
            _ => out.push(r),
        }
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn merge_and_probe_shapes() {
        let m = merge_ranges(vec![
            SerialRange::new(5, 7),
            SerialRange::new(1, 3),
            SerialRange::new(3, 4),
            SerialRange::new(6, 9),
            SerialRange::new(10, 10),
        ]);
        assert_eq!(m, vec![SerialRange::new(1, 4), SerialRange::new(5, 9)]);
        let p = Probe {
            range: SerialRange::new(10, 35),
            width: 10,
        };
        assert_eq!(p.buckets(), 3);
        assert_eq!(p.bucket_range(2), SerialRange::new(30, 35));
    }

    #[test]
    fn checksum_stays_small() {
        let k = Key {
            serial: u64::MAX / 2,
            op: 'U',
        };
        assert!(key_checksum(k) < CHECKSUM_MOD);
        assert_ne!(
            key_checksum(Key { serial: 7, op: 'B' }),
            key_checksum(Key { serial: 7, op: 'U' })
        );
        // found by the property test with a linear checksum: 1169 + 1362 = 1156 + 1375
        let sum = |v: [(u64, char); 2]| {
            v.iter()
                .map(|(serial, op)| {
                    key_checksum(Key {
                        serial: *serial,
                        op: *op,
                    })
                })
                .sum::<u64>()
        };
        assert_ne!(
            sum([(1169, 'D'), (1362, 'I')]),
            sum([(1156, 'I'), (1375, 'D')])
        );
    }

    #[test]
    fn validation() {
        let mut r = ReconcileRequest::new(SerialRange::new(1, 10), 0, 9);
        assert!(r.validate().is_err());
        r.bucket_size = 4;
        r.validate().unwrap();
        r.limits.max_queries = 1;
        assert!(r.validate().is_err());
    }
}

#[cfg(test)]
mod high_serial_regression {
    use super::*;
    #[test]
    fn checksum_distinguishes_modulus_separated_serials() {
        assert_ne!(
            key_checksum(Key { serial: 7, op: 'I' }),
            key_checksum(Key {
                serial: 7 + CHECKSUM_MOD,
                op: 'I'
            })
        );
    }
}

#[cfg(test)]
mod trim_tests {
    use super::*;

    #[test]
    fn trimming_verified_ranges_clears_an_exhausted_budget_only_when_nothing_is_left() {
        let rc = |a, b| RangeCount {
            range: SerialRange::new(a, b),
            oracle_keys: 1,
            log_keys: 0,
        };
        let mut rep = ReconcileReport {
            unresolved: vec![rc(10, 20), rc(30, 40)],
            budget_exhausted: true,
            ..Default::default()
        };
        rep.trim_verified_below(15);
        assert_eq!(rep.unresolved[0].range, SerialRange::new(15, 20));
        assert!(rep.budget_exhausted);
        rep.trim_verified_below(41);
        assert!(rep.unresolved.is_empty() && !rep.budget_exhausted);
    }
}
