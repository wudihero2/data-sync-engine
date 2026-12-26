//! Key reconcile with delete repair for `batch_incr` tables (docs/design.md section 6,
//! docs/runbook.md "Key reconcile").
//!
//! `batch_incr` reads changed rows by watermark and never sees an Oracle `DELETE`, so a row
//! deleted at the source stays live in `raw`. This module finds those keys and soft-deletes
//! them, without reading the Oracle table: only the primary-key index.
//!
//! **One run.**
//! 1. *Rolling slice.* A coverage cycle splits the live key space of `raw` into `slices` parts
//!    once (one Doris statement, boundaries persisted in [`KeyReconCursor`]). Each run covers
//!    the next slice, so a billion-row PK index is not scanned every night.
//! 2. *Key-only fingerprints.* A range `[lo, hi)` on the leading key column is cut into
//!    [`FANOUT`] sub-ranges at boundaries taken from Doris (one `NTILE` statement per range,
//!    sampled above [`EXACT_BOUNDARY_MAX_ROWS`]). Each side then returns `COUNT(*)` and
//!    `SUM(md5_64(canonical key))` per sub-range in one statement: Oracle as an index range
//!    scan of the PK index (no table access), Doris over live rows (`is_deleted = 0`). The
//!    canonical key text is the DQ text of `normalize.rs`, so equal keys hash equally.
//! 3. *Hierarchical drill-down.* A differing sub-range is split again, level by level, until
//!    it holds at most [`LEAF_KEYS`] keys on both sides (or cannot be split: one leading value),
//!    then the keys of both sides are fetched and diffed. Every level is capped
//!    ([`MAX_RANGES_PER_LEVEL`], [`MAX_DEPTH`], [`MAX_LEAVES`]); what is left is reported as
//!    unresolved and never repaired.
//! 4. *Repair.* Keys live in `raw` and absent from Oracle are looked up in Oracle again right
//!    before writing (PK lookup, bind buckets 16/64/256). Only keys still absent are written,
//!    as soft deletes (`is_deleted = 1`, `deleted_at`) with `seq = stored seq + 1`, through the
//!    table write gate. The write copies the stored row and only matches rows whose `seq` is
//!    still the one read, so a newer version written by `batch_incr` meanwhile is never
//!    deleted, and one written afterwards wins by its higher `seq`.
//! 5. *Mass-delete guard.* More candidates than [`KeyReconLimits::mass_delete_max`], or more
//!    than [`KeyReconLimits::mass_delete_fraction`] of the slice's keys (and more than
//!    [`GUARD_MIN_CANDIDATES`]), stops the repair, alerts `DSE-017` and recommends a Full.
//!
//! Keys Oracle has and `raw` lacks are reported (count and a sample); re-pulling them is a
//! separate opt-in ([`KeyReconLimits::repair_missing`]) handled by the caller from
//! [`KeyReconReport::repull_ranges`]. Hard deletes are never offered.

pub mod doris;
pub mod engine;
pub mod fake;
pub mod oracle;
pub mod sql;

pub use doris::DorisKeySide;
pub use engine::run_key_reconcile;
pub use oracle::OracleKeySide;

use crate::normalize::{DqColumn, DqColumnType, NormOptions, md5_u64_prefix, row_payload};
use crate::types::TableDqSpec;
use async_trait::async_trait;
use dse_core::meta_columns::MetaColumnNames;
use dse_core::{Error, Result};
use dse_engine::write_gate::WriteGuard;
use dse_source_oracle::types::OracleColumnType;
use serde::{Deserialize, Serialize};
use std::collections::HashSet;

/// Sub-ranges per range statement (one Oracle and one Doris fingerprint statement each).
pub const FANOUT: usize = 16;
/// A range is diffed key by key once both sides hold at most this many keys.
pub const LEAF_KEYS: usize = 2_048;
/// Drill-down levels per run (16^6 sub-ranges of 2,048 keys cover 3.4e10 keys).
pub const MAX_DEPTH: usize = 6;
/// Differing ranges split further per level; the rest are reported unresolved.
pub const MAX_RANGES_PER_LEVEL: usize = 8;
/// Leaf ranges whose keys are fetched per run.
pub const MAX_LEAVES: usize = 16;
/// Upper bound of [`KeyReconLimits::mass_delete_max`] (and of soft deletes per run).
pub const MAX_REPAIR_PER_RUN: usize = 10_000;
/// The fraction guard only trips above this many candidates (small tables delete a few rows).
pub const GUARD_MIN_CANDIDATES: u64 = 100;
/// Keys Oracle has and `raw` lacks listed in the report (the count is always exact per leaf).
pub const MISSING_SAMPLE: usize = 100;
/// Keys per soft-delete statement (an `OR` chain of `(key = .. AND seq = ..)`).
pub const SOFT_DELETE_BATCH: usize = 64;
/// Below this many live rows a range's Doris boundaries are exact (`NTILE` over all keys);
/// above it they come from a hash sample of about this many keys.
pub const EXACT_BOUNDARY_MAX_ROWS: u64 = 200_000;
/// Most slices per coverage cycle (`slices` is clamped to `1..=MAX_SLICES`).
pub const MAX_SLICES: u32 = 366;

/// Oracle statements of one run, at most: fingerprints, leaf key fetches, re-confirmation.
pub const MAX_ORACLE_STATEMENTS_PER_RUN: usize =
    MAX_DEPTH * MAX_RANGES_PER_LEVEL + MAX_LEAVES + MAX_REPAIR_PER_RUN.div_ceil(256);
/// Oracle rows of one run, at most: fingerprint groups, leaf keys (+1 each to see the cap),
/// confirmation rows.
pub const MAX_ORACLE_ROWS_PER_RUN: usize =
    MAX_DEPTH * MAX_RANGES_PER_LEVEL * FANOUT + MAX_LEAVES * (LEAF_KEYS + 1) + MAX_REPAIR_PER_RUN;
/// Doris statements of one run, at most: live count, cycle boundaries (2 with the exact
/// retry), the raw column list, per range boundaries (2 with the retry) and fingerprints,
/// leaf key fetches, soft-delete statements.
pub const MAX_DORIS_STATEMENTS_PER_RUN: usize = 4
    + 3 * MAX_DEPTH * MAX_RANGES_PER_LEVEL
    + MAX_LEAVES
    + MAX_REPAIR_PER_RUN.div_ceil(SOFT_DELETE_BATCH);

/// Type class of a key column. Only exact types whose canonical text maps back to one value
/// (needed to bind the PK lookup and to bound ranges) are supported.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum KeyKind {
    /// `NUMBER(p, 0)` and integral `NUMBER` values (bound as `i64`).
    Int,
    /// `VARCHAR2` / `NVARCHAR2` (byte order on both sides: Oracle `NLS_COMP = BINARY`).
    Str,
}

impl KeyKind {
    pub fn of(col: &DqColumn) -> Result<Self> {
        match col.col_type {
            DqColumnType::Integer | DqColumnType::Decimal { .. } => Ok(Self::Int),
            DqColumnType::String { fixed_char: false }
            | DqColumnType::NationalString { fixed_char: false } => Ok(Self::Str),
            ref other => Err(Error::InvalidInput(format!(
                "key reconcile supports integer and VARCHAR2 key columns; {} is {other:?}",
                col.name
            ))),
        }
    }
}

/// One key column value.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum KeyVal {
    Int(i64),
    Str(String),
}

impl KeyVal {
    /// Parse a canonical DQ token (`V<text>`; `N` is NULL and yields `None`).
    pub fn from_canonical(kind: KeyKind, token: &str) -> Result<Option<Self>> {
        if token == "N" {
            return Ok(None);
        }
        let text = token
            .strip_prefix('V')
            .ok_or_else(|| Error::Backend(format!("not a canonical DQ token: '{token}'")))?;
        Self::from_text(kind, text).map(Some)
    }

    /// Parse a plain value as both databases print it (`123`, `123.0000000000`, `abc`).
    pub fn from_text(kind: KeyKind, text: &str) -> Result<Self> {
        match kind {
            KeyKind::Str => Ok(Self::Str(text.to_string())),
            KeyKind::Int => {
                let t = text.trim();
                let int_part = match t.split_once('.') {
                    Some((i, frac)) if frac.bytes().all(|b| b == b'0') => i,
                    Some(_) => {
                        return Err(Error::InvalidInput(format!(
                            "key value {t} is not integral (key reconcile needs integer keys)"
                        )));
                    }
                    None => t,
                };
                int_part
                    .parse::<i64>()
                    .map(Self::Int)
                    .map_err(|e| Error::InvalidInput(format!("key value {t}: {e}")))
            }
        }
    }

    pub fn kind(&self) -> KeyKind {
        match self {
            Self::Int(_) => KeyKind::Int,
            Self::Str(_) => KeyKind::Str,
        }
    }
}

/// A key: one value per key column, in key order.
pub type Key = Vec<KeyVal>;

/// Half-open range `[lo, hi)` on the leading key column; `None` is unbounded.
#[derive(Debug, Clone, Default, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct KeyRange {
    pub lo: Option<KeyVal>,
    pub hi: Option<KeyVal>,
}

impl KeyRange {
    pub const ALL: KeyRange = KeyRange { lo: None, hi: None };

    pub fn new(lo: Option<KeyVal>, hi: Option<KeyVal>) -> Self {
        Self { lo, hi }
    }

    pub fn contains(&self, v: &KeyVal) -> bool {
        self.lo.as_ref().is_none_or(|lo| v >= lo) && self.hi.as_ref().is_none_or(|hi| v < hi)
    }

    /// The `FANOUT` sub-ranges cut at `bounds` (sorted, inside the range; may repeat).
    /// Repeated bounds yield empty sub-ranges, which both sides report as empty.
    pub fn split(&self, bounds: &[KeyVal]) -> Vec<KeyRange> {
        let mut out = Vec::with_capacity(bounds.len() + 1);
        let mut lo = self.lo.clone();
        for b in bounds {
            out.push(KeyRange::new(lo.clone(), Some(b.clone())));
            lo = Some(b.clone());
        }
        out.push(KeyRange::new(lo, self.hi.clone()));
        out
    }

    fn fmt_bound(v: &Option<KeyVal>, open: &str) -> String {
        match v {
            None => open.to_string(),
            Some(KeyVal::Int(i)) => i.to_string(),
            Some(KeyVal::Str(s)) => format!("'{s}'"),
        }
    }
}

impl std::fmt::Display for KeyRange {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "[{}, {})",
            Self::fmt_bound(&self.lo, "-inf"),
            Self::fmt_bound(&self.hi, "+inf")
        )
    }
}

/// `COUNT(*)` and the exact sum of 64-bit key hashes of one sub-range.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct RangeFp {
    pub count: u64,
    pub hash_sum: u128,
}

/// Where the keys live: the Oracle table (its PK index) and the Doris raw table.
#[derive(Debug, Clone)]
pub struct KeyReconSpec {
    pub table_name: String,
    pub oracle_owner: String,
    pub oracle_table: String,
    pub doris_raw_db: String,
    pub doris_raw_table: String,
    /// Key columns in key order; the first one bounds the ranges.
    pub key_columns: Vec<DqColumn>,
    pub kinds: Vec<KeyKind>,
    pub norm_opts: NormOptions,
    pub meta_columns: MetaColumnNames,
    /// Oracle types of `key_columns` (same order), set by [`Self::with_oracle_key_types`]. The
    /// Oracle side binds a string key by it (`NVARCHAR2` for an `NVARCHAR2` column, review C1)
    /// and refuses to bind a string key while it is unset.
    pub oracle_key_types: Option<Vec<OracleColumnType>>,
}

impl KeyReconSpec {
    pub fn new(
        table_name: impl Into<String>,
        oracle: (&str, &str),
        doris: (&str, &str),
        key_columns: Vec<DqColumn>,
        norm_opts: NormOptions,
        meta_columns: MetaColumnNames,
    ) -> Result<Self> {
        if key_columns.is_empty() {
            return Err(Error::InvalidInput(
                "key reconcile needs at least one key column".into(),
            ));
        }
        let kinds = key_columns
            .iter()
            .map(KeyKind::of)
            .collect::<Result<Vec<_>>>()?;
        Ok(Self {
            table_name: table_name.into(),
            oracle_owner: oracle.0.into(),
            oracle_table: oracle.1.into(),
            doris_raw_db: doris.0.into(),
            doris_raw_table: doris.1.into(),
            key_columns,
            kinds,
            norm_opts,
            meta_columns,
            oracle_key_types: None,
        })
    }

    /// Attach the Oracle types of the key columns (looked up by name, case-insensitive); errs
    /// when a key column has none.
    pub fn with_oracle_key_types(
        mut self,
        key_types: &[(String, OracleColumnType)],
    ) -> Result<Self> {
        let types = self
            .key_columns
            .iter()
            .map(|c| {
                key_types
                    .iter()
                    .find(|(n, _)| n.eq_ignore_ascii_case(&c.name))
                    .map(|(_, t)| t.clone())
                    .ok_or_else(|| {
                        Error::InvalidInput(format!(
                            "key reconcile: no Oracle type for key column {}",
                            c.name
                        ))
                    })
            })
            .collect::<Result<Vec<_>>>()?;
        for (column, ty) in self.key_columns.iter_mut().zip(&types) {
            if matches!(ty, OracleColumnType::NVarchar2 { .. })
                && column.col_type == (DqColumnType::String { fixed_char: false })
            {
                column.col_type = DqColumnType::NationalString { fixed_char: false };
            }
        }
        self.oracle_key_types = Some(types);
        Ok(self)
    }

    /// The key part of a DQ table spec, with the key columns' Oracle types.
    pub fn from_dq_spec(
        spec: &TableDqSpec,
        oracle_key_types: &[(String, OracleColumnType)],
    ) -> Result<Self> {
        Self::new(
            spec.table_name.clone(),
            (&spec.oracle_owner, &spec.oracle_table),
            (&spec.doris_raw_db, &spec.doris_raw_table),
            spec.uk_columns.clone(),
            spec.norm_opts.clone(),
            spec.meta_columns.clone(),
        )?
        .with_oracle_key_types(oracle_key_types)
    }

    pub fn leading_kind(&self) -> KeyKind {
        self.kinds[0]
    }

    /// Parse one row of canonical key tokens; `None` when a token is NULL (never repaired).
    pub fn parse_key(&self, tokens: &[String]) -> Result<Option<Key>> {
        if tokens.len() != self.kinds.len() {
            return Err(Error::Backend(format!(
                "expected {} key fields, got {}",
                self.kinds.len(),
                tokens.len()
            )));
        }
        let mut key = Vec::with_capacity(tokens.len());
        for (kind, t) in self.kinds.iter().zip(tokens) {
            match KeyVal::from_canonical(*kind, t)? {
                Some(v) => key.push(v),
                None => return Ok(None),
            }
        }
        Ok(Some(key))
    }
}

/// Canonical DQ token of a key value as `normalize.rs` / `sqlgen.rs` produce it for this column.
pub fn canonical_token(col: &DqColumn, v: &KeyVal) -> String {
    match (v, &col.col_type) {
        (KeyVal::Int(i), DqColumnType::Decimal { scale, .. }) if *scale > 0 => {
            format!("V{i}.{}", "0".repeat(*scale as usize))
        }
        (KeyVal::Int(i), _) => format!("V{i}"),
        (KeyVal::Str(s), _) => format!("V{s}"),
    }
}

/// The 64-bit hash both SQL sides compute for a key (`md5_64` of the canonical key payload).
pub fn key_hash(spec: &KeyReconSpec, key: &Key) -> u64 {
    let tokens: Vec<String> = spec
        .key_columns
        .iter()
        .zip(key)
        .map(|(c, v)| canonical_token(c, v))
        .collect();
    md5_u64_prefix(&row_payload(&tokens))
}

/// The Oracle side: the source table's PK index.
#[async_trait]
pub trait KeySourceSide: Send + Sync {
    /// Fingerprints of `range` cut at `bounds` (`bounds.len() + 1` entries), one statement.
    async fn fingerprints(&self, range: &KeyRange, bounds: &[KeyVal]) -> Result<Vec<RangeFp>>;
    /// Up to `limit + 1` keys of `range` (more than `limit` means the range is too big).
    async fn keys(&self, range: &KeyRange, limit: usize) -> Result<Vec<Key>>;
    /// The given keys that exist now (PK lookup in bind buckets of 16 / 64 / 256).
    async fn existing(&self, keys: &[Key]) -> Result<HashSet<Key>>;
}

/// A live `raw` key and the `seq` of its stored row.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct RawKey {
    pub key: Key,
    pub seq: i128,
}

/// What a soft-delete statement stamps on the rows it writes.
#[derive(Debug, Clone)]
pub struct DeleteStamp {
    pub deleted_at_us: i64,
    pub job_id: u64,
    pub worker: String,
    pub worker_no: u16,
}

/// Boundary values of [`KeyRawSide::boundaries`] and the statements it took.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct Cuts {
    pub values: Vec<KeyVal>,
    pub statements: u64,
}

/// The Doris side: live rows of `raw`.
#[async_trait]
pub trait KeyRawSide: Send + Sync {
    /// Live rows of the whole table.
    async fn live_count(&self) -> Result<u64>;
    /// About `parts - 1` leading-key values cutting `range` into parts of equal live row
    /// counts (sorted, distinct). `est_rows` (the range's live rows, if known) selects exact
    /// or sampled boundaries; one statement, two when a sample comes back with under two rows
    /// (the range is far smaller than estimated) and is redone exactly.
    async fn boundaries(
        &self,
        range: &KeyRange,
        parts: usize,
        est_rows: Option<u64>,
    ) -> Result<Cuts>;
    /// Fingerprints of `range` cut at `bounds` (`bounds.len() + 1` entries), one statement.
    async fn fingerprints(&self, range: &KeyRange, bounds: &[KeyVal]) -> Result<Vec<RangeFp>>;
    /// Up to `limit + 1` live keys of `range` with their stored `seq`.
    async fn keys(&self, range: &KeyRange, limit: usize) -> Result<Vec<RawKey>>;
    /// Soft-delete these rows (at most [`SOFT_DELETE_BATCH`]): copy each stored row whose
    /// key and `seq` still match, with `is_deleted = 1`, `deleted_at`, `seq + 1`. Checks
    /// `guard` right before sending. Returns the rows the statement matched.
    async fn soft_delete(
        &self,
        rows: &[RawKey],
        stamp: &DeleteStamp,
        guard: &WriteGuard,
    ) -> Result<u64>;
}

/// Run settings (per table; see `KeyReconcileSpec` in the table config).
#[derive(Debug, Clone, Copy, PartialEq, Serialize, Deserialize)]
pub struct KeyReconLimits {
    /// Slices per coverage cycle (1 = the whole key space every run).
    pub slices: u32,
    /// Guard: more candidates than this fraction of the slice's live keys stops the repair.
    pub mass_delete_fraction: f64,
    /// Guard: more candidates than this stops the repair (at most [`MAX_REPAIR_PER_RUN`]).
    pub mass_delete_max: u64,
    /// Report only: never write.
    pub dry_run: bool,
    /// One-off preview (the job's `dry_run` parameter): report only and hand back the cursor
    /// unchanged, so the next real run still covers this slice. A permanent `report_only`
    /// schedule sets only `dry_run` and walks the slices.
    #[serde(default)]
    pub preview: bool,
    /// Re-pull keys Oracle has and `raw` lacks (handled by the caller).
    pub repair_missing: bool,
}

impl Default for KeyReconLimits {
    fn default() -> Self {
        Self {
            slices: 7,
            mass_delete_fraction: 0.05,
            mass_delete_max: 10_000,
            dry_run: false,
            preview: false,
            repair_missing: false,
        }
    }
}

impl KeyReconLimits {
    pub fn validate(&self) -> Result<()> {
        if self.slices == 0 || self.slices > MAX_SLICES {
            return Err(Error::InvalidInput(format!(
                "key reconcile slices must be 1..={MAX_SLICES}"
            )));
        }
        if !(self.mass_delete_fraction > 0.0 && self.mass_delete_fraction <= 1.0) {
            return Err(Error::InvalidInput(
                "key reconcile mass_delete_fraction must be in (0, 1]".into(),
            ));
        }
        if self.mass_delete_max == 0 || self.mass_delete_max > MAX_REPAIR_PER_RUN as u64 {
            return Err(Error::InvalidInput(format!(
                "key reconcile mass_delete_max must be 1..={MAX_REPAIR_PER_RUN}"
            )));
        }
        Ok(())
    }
}

/// Persisted rolling-coverage position of one table.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct KeyReconCursor {
    /// Increments when a cycle starts (fresh boundaries).
    pub cycle: u64,
    /// Slices of the current cycle (`boundaries.len() + 1`, deduplicated boundaries may make
    /// it smaller than the configured count).
    pub slices: u32,
    /// Slice boundaries of the current cycle on the leading key column.
    pub boundaries: Vec<KeyVal>,
    /// Next slice to cover (`slices` means the cycle is complete).
    pub next_slice: u32,
    /// Kinds the boundaries were taken for (a key change restarts the cycle).
    pub kinds: Vec<KeyKind>,
    /// Slices configured when the cycle started (a change restarts the cycle).
    #[serde(default)]
    pub configured_slices: u32,
    /// Live `raw` rows when the cycle started (sizes the first level of each slice).
    #[serde(default)]
    pub live_rows: u64,
}

impl KeyReconCursor {
    /// Whether the next run must start a new cycle.
    pub fn needs_new_cycle(&self, spec: &KeyReconSpec, configured_slices: u32) -> bool {
        self.slices == 0
            || self.next_slice >= self.slices
            || self.kinds != spec.kinds
            || self.configured_slices != configured_slices
            || self
                .boundaries
                .iter()
                .any(|b| b.kind() != spec.leading_kind())
    }

    /// Range of slice `i` of the current cycle.
    pub fn slice_range(&self, i: u32) -> KeyRange {
        let i = i as usize;
        let lo = if i == 0 {
            None
        } else {
            self.boundaries.get(i - 1).cloned()
        };
        let hi = self.boundaries.get(i).cloned();
        KeyRange::new(lo, hi)
    }
}

/// A differing range left unresolved (budget, an unsplittable leading value, a truncated fetch).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct UnresolvedRange {
    pub range: KeyRange,
    pub oracle_keys: u64,
    pub raw_keys: u64,
    pub reason: String,
}

/// A range holding keys Oracle has and `raw` lacks, with Oracle's key count there.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct MissingRange {
    pub range: KeyRange,
    pub oracle_keys: u64,
    pub missing: u64,
}

/// Why the mass-delete guard stopped the repair.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct GuardTrip {
    /// Candidates (or, before keys were fetched, `Σ max(raw - oracle, 0)` of differing ranges).
    pub candidates: u64,
    pub slice_keys: u64,
    pub reason: String,
}

/// Result of one run.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct KeyReconReport {
    pub table: String,
    pub cycle: u64,
    pub slice: u32,
    pub slices: u32,
    pub slice_range: KeyRange,
    /// The run covered the last slice of its cycle.
    pub cycle_complete: bool,
    /// Live `raw` keys of the slice (from its fingerprints).
    pub slice_keys: u64,
    /// Keys shown equal (matched ranges plus diffed leaves).
    pub keys_checked: u64,
    pub ranges_matched: u64,
    pub ranges_differing: u64,
    pub depth_reached: usize,
    /// Keys live in `raw` and absent in Oracle at the diff.
    pub candidates: u64,
    /// Candidates written as soft deletes.
    pub deleted: u64,
    /// Candidates found in Oracle again at the re-confirmation (inserted meanwhile).
    pub reappeared: u64,
    /// Confirmed candidates whose stored row changed before the write (newer `seq`).
    pub skipped_changed: u64,
    /// Keys Oracle has and `raw` lacks (exact for diffed leaves and empty-raw ranges).
    pub missing_in_raw: u64,
    pub missing_sample: Vec<Key>,
    /// Ranges holding keys Oracle has and `raw` lacks (each at most [`LEAF_KEYS`] Oracle keys
    /// when diffed; whole sub-ranges when `raw` had none there).
    pub repull_ranges: Vec<MissingRange>,
    /// Rows the caller re-pulled for [`Self::repull_ranges`] (`repair_missing`).
    pub repulled_rows: u64,
    pub unresolved: Vec<UnresolvedRange>,
    pub guard: Option<GuardTrip>,
    pub dry_run: bool,
    pub oracle_statements: u64,
    pub oracle_rows: u64,
    pub doris_statements: u64,
}

impl KeyReconReport {
    /// Nothing differs, nothing is left unresolved, the guard did not trip.
    pub fn is_clean(&self) -> bool {
        self.ranges_differing == 0 && self.unresolved.is_empty() && self.guard.is_none()
    }

    pub fn summary(&self) -> String {
        format!(
            "key reconcile {} slice {}/{} {}: {} keys checked, {} candidates, {} deleted, \
             {} reappeared, {} changed, {} missing in raw, {} unresolved{}{}",
            self.table,
            self.slice + 1,
            self.slices,
            self.slice_range,
            self.keys_checked,
            self.candidates,
            self.deleted,
            self.reappeared,
            self.skipped_changed,
            self.missing_in_raw,
            self.unresolved.len(),
            if self.guard.is_some() {
                "; mass-delete guard tripped (no repair; run a Full)"
            } else {
                ""
            },
            if self.dry_run { "; dry run" } else { "" },
        )
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn int(i: i64) -> KeyVal {
        KeyVal::Int(i)
    }

    #[test]
    fn canonical_tokens_parse_back_to_the_same_key() {
        assert_eq!(
            KeyVal::from_canonical(KeyKind::Int, "V123").unwrap(),
            Some(int(123))
        );
        assert_eq!(
            KeyVal::from_canonical(KeyKind::Int, "V-7.0000000000").unwrap(),
            Some(int(-7))
        );
        assert!(KeyVal::from_canonical(KeyKind::Int, "V1.5").is_err());
        assert!(KeyVal::from_canonical(KeyKind::Int, "123").is_err());
        assert_eq!(KeyVal::from_canonical(KeyKind::Int, "N").unwrap(), None);
        assert_eq!(
            KeyVal::from_canonical(KeyKind::Str, "V a b ").unwrap(),
            Some(KeyVal::Str(" a b ".into()))
        );
        // Both databases print a Doris DECIMAL(38, 10) bound as 123.0000000000.
        assert_eq!(
            KeyVal::from_text(KeyKind::Int, "123.0000000000").unwrap(),
            int(123)
        );
    }

    #[test]
    fn key_hash_uses_the_dq_canonical_text() {
        let spec = KeyReconSpec::new(
            "t",
            ("O", "T"),
            ("db", "t"),
            vec![
                DqColumn::new("ID", DqColumnType::Integer, false),
                DqColumn::new(
                    "N",
                    DqColumnType::Decimal {
                        precision: 38,
                        scale: 10,
                    },
                    false,
                ),
                DqColumn::new("S", DqColumnType::String { fixed_char: false }, false),
            ],
            NormOptions::default(),
            MetaColumnNames::default(),
        )
        .unwrap();
        let key = vec![int(5), int(2), KeyVal::Str("x".into())];
        let expected = md5_u64_prefix(&row_payload(&[
            "V5".to_string(),
            "V2.0000000000".to_string(),
            "Vx".to_string(),
        ]));
        assert_eq!(key_hash(&spec, &key), expected);
        // Round trip through the canonical tokens the SQL returns.
        let tokens = vec!["V5".into(), "V2.0000000000".into(), "Vx".into()];
        assert_eq!(spec.parse_key(&tokens).unwrap(), Some(key));
        assert_eq!(
            spec.parse_key(&["V5".into(), "N".into(), "Vx".into()])
                .unwrap(),
            None
        );
    }

    #[test]
    fn unsupported_key_types_are_refused() {
        let err = KeyReconSpec::new(
            "t",
            ("O", "T"),
            ("db", "t"),
            vec![DqColumn::new(
                "D",
                DqColumnType::DateTimeUtc { frac: 0 },
                false,
            )],
            NormOptions::default(),
            MetaColumnNames::default(),
        )
        .unwrap_err();
        assert!(err.to_string().contains("integer and VARCHAR2"), "{err}");
    }

    #[test]
    fn split_covers_the_range_without_gaps() {
        let r = KeyRange::new(Some(int(0)), Some(int(100)));
        let parts = r.split(&[int(10), int(10), int(50)]);
        assert_eq!(parts.len(), 4);
        assert_eq!(parts[0], KeyRange::new(Some(int(0)), Some(int(10))));
        assert_eq!(parts[1], KeyRange::new(Some(int(10)), Some(int(10))));
        assert_eq!(parts[3], KeyRange::new(Some(int(50)), Some(int(100))));
        for v in 0..100 {
            let n = parts.iter().filter(|p| p.contains(&int(v))).count();
            assert_eq!(n, 1, "{v} must fall into exactly one sub-range");
        }
        assert_eq!(KeyRange::ALL.split(&[]), vec![KeyRange::ALL]);
    }

    #[test]
    fn cursor_slices_and_restarts() {
        let spec = KeyReconSpec::new(
            "t",
            ("O", "T"),
            ("db", "t"),
            vec![DqColumn::new("ID", DqColumnType::Integer, false)],
            NormOptions::default(),
            MetaColumnNames::default(),
        )
        .unwrap();
        let c = KeyReconCursor {
            cycle: 1,
            slices: 3,
            boundaries: vec![int(10), int(20)],
            next_slice: 1,
            kinds: vec![KeyKind::Int],
            configured_slices: 3,
            live_rows: 30,
        };
        assert!(!c.needs_new_cycle(&spec, 3));
        assert!(c.needs_new_cycle(&spec, 7), "slices changed");
        assert_eq!(c.slice_range(0), KeyRange::new(None, Some(int(10))));
        assert_eq!(
            c.slice_range(1),
            KeyRange::new(Some(int(10)), Some(int(20)))
        );
        assert_eq!(c.slice_range(2), KeyRange::new(Some(int(20)), None));
        let done = KeyReconCursor {
            next_slice: 3,
            ..c.clone()
        };
        assert!(done.needs_new_cycle(&spec, 3));
        let other_kind = KeyReconCursor {
            kinds: vec![KeyKind::Str],
            ..c
        };
        assert!(other_kind.needs_new_cycle(&spec, 3));
    }

    #[test]
    fn limits_are_validated_and_bounds_are_consistent() {
        KeyReconLimits::default().validate().unwrap();
        for bad in [
            KeyReconLimits {
                slices: 0,
                ..Default::default()
            },
            KeyReconLimits {
                mass_delete_fraction: 0.0,
                ..Default::default()
            },
            KeyReconLimits {
                mass_delete_max: MAX_REPAIR_PER_RUN as u64 + 1,
                ..Default::default()
            },
        ] {
            assert!(bad.validate().is_err(), "{bad:?}");
        }
        assert_eq!(MAX_ORACLE_STATEMENTS_PER_RUN, 48 + 16 + 40);
        const { assert!(SOFT_DELETE_BATCH <= 256) };
    }
}
