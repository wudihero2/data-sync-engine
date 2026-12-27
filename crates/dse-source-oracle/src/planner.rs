//! Oracle chunk planner (design 7.2 / 7.3 & Stage 0 Spike 6).
//!
//! Supports four split-boundary methods (`sample_block`, `extents`, `histogram`, `index_ffs`),
//! ROWID vs. index axis selection (IOT/view/user override -> index), per-partition planning,
//! oversplitting (4-8x reader count for `sample_block` to absorb block-cluster skew), and
//! `dse_core::chunking::from_samples` for guaranteed gapless half-open ranges (+ NULL chunk).

use crate::config::quote_ident;
use crate::dict::DictResolver;
use crate::metadata::{
    ColumnMeta, ExtentRow, IndexMeta, TableMeta, fetch_extents, fetch_histogram_endpoints,
};
use crate::sql::{BindValue, build_index_ffs_ntile_sql, build_sample_block_ntile_sql};
use crate::types::{OracleColumnType, OracleRowId};
use dse_core::chunking::{Chunk, from_ordered_samples, from_samples};
use dse_core::{Error, Result, Split, SplitPayload};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};

pub const DEFAULT_SAMPLE_TARGET_ROWS: u64 = 200_000;
pub const DEFAULT_OVERSPLIT_FACTOR: usize = 6;
pub const MIN_OVERSPLIT_FACTOR: usize = 4;
pub const MAX_OVERSPLIT_FACTOR: usize = 8;
/// Maximum `num_rows` for which `IndexFfs` is allowed on normal heap tables.
pub const MAX_INDEX_FFS_HEAP_ROWS: u64 = 5_000_000;
/// Maximum `num_rows` allowed for un-sampled full-table `NTILE` fallback (e.g., IOT/view when `SAMPLE BLOCK` fails).
pub const MAX_UNSAMPLED_NTILE_ROWS: u64 = 1_000_000;
/// Target rows per snapshot split when auto-scaling split count to avoid long cursors / `ORA-01555`.
pub const DEFAULT_MAX_ROWS_PER_SPLIT: u64 = 2_000_000;
pub const MIN_AUTO_SNAPSHOT_SPLITS: usize = 8;
pub const MAX_AUTO_SNAPSHOT_SPLITS: usize = 512;
/// Automatic axis rule (design 7.2): a single-column PK/UK index counts as "data stored in
/// index order" when `CLUSTERING_FACTOR <= AUTO_INDEX_CF_MAX_BLOCKS_RATIO_X100 / 100 * BLOCKS`
/// (200 = 2.0 x BLOCKS). Larger values mean rows are scattered relative to key order.
pub const AUTO_INDEX_CF_MAX_BLOCKS_RATIO_X100: u64 = 200;
/// Table statistics older than this are treated as stale and the axis stays ROWID.
pub const AUTO_AXIS_MAX_STATS_AGE_DAYS: i64 = 30;

/// Boundary-calculation strategy (design 7.3).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
pub enum ChunkMethod {
    #[default]
    SampleBlock,
    Extents,
    Histogram,
    IndexFfs,
}

impl From<dse_core::ChunkMethodSetting> for ChunkMethod {
    fn from(m: dse_core::ChunkMethodSetting) -> Self {
        match m {
            dse_core::ChunkMethodSetting::SampleBlock => Self::SampleBlock,
            dse_core::ChunkMethodSetting::Extents => Self::Extents,
            dse_core::ChunkMethodSetting::Histogram => Self::Histogram,
            dse_core::ChunkMethodSetting::IndexFfs => Self::IndexFfs,
        }
    }
}

/// Selected chunking axis for a table (design 7.2).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ChunkAxis {
    RowId,
    Index {
        column: String,
        oracle_type: OracleColumnType,
        index_name: Option<String>,
    },
}

/// Parameters controlling chunk planning for one table.
#[derive(Debug, Clone)]
pub struct PlanRequest {
    pub job_id: u64,
    pub table_label: String,
    pub reader_count: usize,
    /// Oversplit multiplier for `SampleBlock` (clamped to 4..=8 per Stage 0 Spike 6).
    pub oversplit_factor: usize,
    /// Target rows to sample under `SampleBlock` (default 200,000).
    pub sample_target_rows: u64,
    pub method: ChunkMethod,
    /// Optional user override forcing index chunking on a specific column.
    pub force_index_column: Option<String>,
    pub seed: u32,
    /// Exact range count for pipeline snapshots; other callers retain oversplitting.
    pub target_chunks: Option<usize>,
    pub timeout: Option<std::time::Duration>,
}

impl PlanRequest {
    pub fn new(job_id: u64, table_label: impl Into<String>, reader_count: usize) -> Self {
        Self {
            job_id,
            table_label: table_label.into(),
            reader_count: reader_count.max(1),
            oversplit_factor: DEFAULT_OVERSPLIT_FACTOR,
            sample_target_rows: DEFAULT_SAMPLE_TARGET_ROWS,
            method: ChunkMethod::SampleBlock,
            force_index_column: None,
            seed: 7,
            target_chunks: None,
            timeout: None,
        }
    }
}

/// Chosen axis plus a short machine-readable reason (logged and shown in plan output).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AxisDecision {
    pub axis: ChunkAxis,
    pub reason: &'static str,
}

/// Automatic ROWID-vs-index decision for a plain heap table (design 7.2). Pure: `now` is injected.
/// Index is chosen only when every condition holds, otherwise ROWID (the safe default):
/// not partitioned; `num_rows`, `blocks` and `last_analyzed` present, `blocks > 0`, stats not
/// older than [`AUTO_AXIS_MAX_STATS_AGE_DAYS`]; a unique (PK/UK) single-column index whose
/// leading column is NUMBER/DATE/TIMESTAMP and whose `CLUSTERING_FACTOR` is present and
/// `<= 2 x BLOCKS`. Partitioned tables stay ROWID: global stats say nothing about each
/// partition's physical order and local indexes report no table-level CF.
pub fn auto_heap_axis(meta: &TableMeta, now: chrono::DateTime<chrono::Utc>) -> AxisDecision {
    let rowid = |reason| AxisDecision {
        axis: ChunkAxis::RowId,
        reason,
    };
    if meta.partitioned {
        return rowid("rowid: partitioned table");
    }
    let (Some(rows), Some(blocks), Some(analyzed)) = (
        meta.stats.num_rows,
        meta.stats.blocks,
        meta.stats.last_analyzed,
    ) else {
        return rowid("rowid: missing table statistics");
    };
    if rows == 0 || blocks == 0 {
        return rowid("rowid: empty table statistics");
    }
    if now.signed_duration_since(analyzed) > chrono::Duration::days(AUTO_AXIS_MAX_STATS_AGE_DAYS) {
        return rowid("rowid: stale table statistics");
    }
    let mut saw_unique_single = false;
    let mut best: Option<((u8, u64), &ColumnMeta, &IndexMeta)> = None;
    for idx in &meta.indexes {
        if !(idx.unique || idx.is_primary_key) || idx.columns.len() != 1 {
            continue;
        }
        let Some(col) = meta.column(&idx.columns[0]) else {
            continue;
        };
        if !col.oracle_type.is_preferred_index_chunk_type() {
            continue;
        }
        saw_unique_single = true;
        let Some(cf) = idx.clustering_factor else {
            continue;
        };
        if cf.saturating_mul(100) > blocks.saturating_mul(AUTO_INDEX_CF_MAX_BLOCKS_RATIO_X100) {
            continue;
        }
        // PK before UK, then lowest CF, then name for determinism.
        let rank = (u8::from(!idx.is_primary_key), cf);
        if best.is_none_or(|(r, _, bi)| (rank, idx.name.as_str()) < (r, bi.name.as_str())) {
            best = Some((rank, col, idx));
        }
    }
    match best {
        Some((_, col, idx)) => AxisDecision {
            axis: ChunkAxis::Index {
                column: col.name.clone(),
                oracle_type: col.oracle_type.clone(),
                index_name: Some(idx.name.clone()),
            },
            reason: "index: single-column unique key stored in index order (CF <= 2 x BLOCKS)",
        },
        None if saw_unique_single => rowid("rowid: unique key CF missing or > 2 x BLOCKS"),
        None => rowid("rowid: no single-column NUMBER/DATE/TIMESTAMP PK/UK index"),
    }
}

/// Choose ROWID vs. Index chunking according to design 7.2:
/// - Explicit `force_index_column` -> Index on that column
/// - IOT or view -> Index (choosing best PK/UK/indexed column)
/// - Normal heap table -> ROWID (unless method is `Histogram` or `IndexFfs`, which require an index column)
pub fn select_chunk_axis(
    meta: &TableMeta,
    method: ChunkMethod,
    force_index_column: Option<&str>,
) -> Result<ChunkAxis> {
    select_chunk_axis_at(meta, method, force_index_column, chrono::Utc::now()).map(|d| d.axis)
}

/// Same as [`select_chunk_axis`] with an injected clock; also returns the reason.
pub fn select_chunk_axis_at(
    meta: &TableMeta,
    method: ChunkMethod,
    force_index_column: Option<&str>,
    now: chrono::DateTime<chrono::Utc>,
) -> Result<AxisDecision> {
    let decide = |axis, reason| Ok(AxisDecision { axis, reason });
    if let Some(col_name) = force_index_column {
        let col = meta.column(col_name).ok_or_else(|| {
            Error::InvalidInput(format!(
                "forced index column '{col_name}' not found on {}.{}",
                meta.owner, meta.table_name
            ))
        })?;
        if !BindValue::binds_index_bounds(&col.oracle_type) {
            return Err(Error::InvalidInput(format!(
                "forced index column '{col_name}' of {}.{} is {:?}, whose split bounds cannot be \
                 bound; use ROWID splits (chunk_method extents or sample_block without \
                 chunk_column)",
                meta.owner, meta.table_name, col.oracle_type
            )));
        }
        let idx_name = find_index_leading_with(meta, &col.name).map(|i| i.name.clone());
        return decide(
            ChunkAxis::Index {
                column: col.name.clone(),
                oracle_type: col.oracle_type.clone(),
                index_name: idx_name,
            },
            "index: forced by user override",
        );
    }

    let must_use_index = meta.is_iot
        || meta.is_view
        || matches!(method, ChunkMethod::Histogram | ChunkMethod::IndexFfs);
    if !must_use_index {
        // Extents is ROWID-only and exact (no table read), so it keeps ROWID. The CF rule
        // applies to the SampleBlock plan only.
        if method == ChunkMethod::Extents {
            return decide(ChunkAxis::RowId, "rowid: extents available");
        }
        return Ok(auto_heap_axis(meta, now));
    }

    if let Some((col, idx)) = choose_best_index_column(meta) {
        return decide(
            ChunkAxis::Index {
                column: col.name.clone(),
                oracle_type: col.oracle_type.clone(),
                index_name: Some(idx.name.clone()),
            },
            "index: required by IOT/view/method",
        );
    }

    // Views have no indexes in *_INDEXES; fall back to PK/UK or first numeric/date column.
    if let Some(uk) = meta.preferred_unique_key()
        && let Some(first) = uk.first()
        && let Some(col) = meta.column(first)
        && BindValue::binds_index_bounds(&col.oracle_type)
    {
        return decide(
            ChunkAxis::Index {
                column: col.name.clone(),
                oracle_type: col.oracle_type.clone(),
                index_name: None,
            },
            "index: required by IOT/view/method (no index metadata)",
        );
    }

    if let Some(col) = meta
        .columns
        .iter()
        .find(|c| c.oracle_type.is_preferred_index_chunk_type())
        .or_else(|| {
            meta.columns
                .iter()
                .find(|c| BindValue::binds_index_bounds(&c.oracle_type))
        })
    {
        return decide(
            ChunkAxis::Index {
                column: col.name.clone(),
                oracle_type: col.oracle_type.clone(),
                index_name: None,
            },
            "index: required by IOT/view/method (no index metadata)",
        );
    }

    // A heap table whose only index columns cannot take a bound (`RAW`, unsupported): ROWID.
    if !meta.is_iot && !meta.is_view {
        return decide(
            ChunkAxis::RowId,
            "rowid: no index column whose split bounds can be bound",
        );
    }
    Err(Error::InvalidInput(format!(
        "cannot determine index chunk column for {}.{}",
        meta.owner, meta.table_name
    )))
}

fn find_index_leading_with<'a>(meta: &'a TableMeta, col_upper: &str) -> Option<&'a IndexMeta> {
    meta.indexes
        .iter()
        .filter(|idx| idx.columns.first().map(String::as_str) == Some(col_upper))
        .min_by_key(|idx| {
            (
                !idx.is_primary_key,
                !idx.unique,
                idx.clustering_factor.unwrap_or(u64::MAX),
            )
        })
}

/// Rank candidate indexes by design 7.2 criteria:
/// 1. Leading column matches PK / UK
/// 2. Leading column is numeric or date/timestamp
/// 3. `CLUSTERING_FACTOR` closest to table `BLOCKS` (lower ratio = better physical locality)
pub fn choose_best_index_column(meta: &TableMeta) -> Option<(&ColumnMeta, &IndexMeta)> {
    let table_blocks = meta.stats.blocks.unwrap_or(1).max(1);
    let pk_first = meta.primary_key.first().map(String::as_str);
    let uk_firsts: Vec<&str> = meta
        .unique_keys
        .iter()
        .filter_map(|uk| uk.first().map(String::as_str))
        .collect();

    let mut best: Option<((u8, u8, u64), &ColumnMeta, &IndexMeta)> = None;
    for idx in &meta.indexes {
        let Some(lead_name) = idx.columns.first() else {
            continue;
        };
        let Some(col) = meta.column(lead_name) else {
            continue;
        };
        // Index splits bind their bounds by the column type: never a type that cannot be bound
        // (`RAW`, unsupported; rv-cursor3 L1).
        if !BindValue::binds_index_bounds(&col.oracle_type) {
            continue;
        }

        let key_tier = if idx.is_primary_key || pk_first == Some(lead_name.as_str()) {
            0
        } else if idx.unique || uk_firsts.contains(&lead_name.as_str()) {
            1
        } else {
            2
        };
        let type_tier = u8::from(!col.oracle_type.is_preferred_index_chunk_type());
        // Ratio scaled by 1000: clustering_factor close to table_blocks scores near 1000
        let cf_ratio = idx
            .clustering_factor
            .map(|cf| cf.saturating_mul(1000) / table_blocks)
            .unwrap_or(u64::MAX);
        let score = (key_tier, type_tier, cf_ratio);

        if best.as_ref().is_none_or(|(b_score, _, _)| score < *b_score) {
            best = Some((score, col, idx));
        }
    }

    best.map(|(_, col, idx)| (col, idx))
}

/// Compute `SAMPLE BLOCK (p)` percentage to target `target_rows` from `num_rows`.
pub fn compute_sample_block_pct(num_rows: Option<u64>, target_rows: u64) -> f64 {
    match num_rows {
        Some(n) if n > 0 => ((target_rows as f64) / (n as f64) * 100.0).clamp(0.001, 99.99),
        _ => 10.0,
    }
}

/// Scale requested snapshot splits by `num_rows / max_rows_per_split` so snapshot
/// cursors stay short enough to avoid `ORA-01555`, clamped to `8..=512` when scaled up.
pub fn effective_snapshot_splits(
    requested_splits: usize,
    num_rows: Option<u64>,
    max_rows_per_split: u64,
) -> usize {
    let max_rows = max_rows_per_split.max(1);
    let base = requested_splits.max(1);
    let Some(rows) = num_rows.filter(|&n| n > 0) else {
        return base.clamp(1, MAX_AUTO_SNAPSHOT_SPLITS);
    };
    let by_rows = usize::try_from(rows.div_ceil(max_rows)).unwrap_or(MAX_AUTO_SNAPSHOT_SPLITS);
    if by_rows > base {
        by_rows.clamp(MIN_AUTO_SNAPSHOT_SPLITS, MAX_AUTO_SNAPSHOT_SPLITS)
    } else {
        base.clamp(1, MAX_AUTO_SNAPSHOT_SPLITS)
    }
}

/// Whether an un-sampled full-table `NTILE` fallback is safe for a planning unit.
/// Requires an affirmative row estimate `<= MAX_UNSAMPLED_NTILE_ROWS` (1,000,000);
/// unknown/absent statistics (`None`, e.g. views or unanalyzed tables) are refused
/// to avoid multi-GB TEMP sorts.
pub fn allow_unsampled_ntile_fallback(est_rows: Option<u64>) -> bool {
    est_rows.is_some_and(|n| n <= MAX_UNSAMPLED_NTILE_ROWS)
}

/// Proportionally allocate `total_chunks` across `partitions` by `num_rows`.
///
/// Every partition gets at least 1 chunk (a 1-chunk partition emits a single
/// full-partition split without running `SAMPLE BLOCK`). Any remaining budget
/// (`total_chunks - partitions.len()`) is distributed proportionally to
/// `part.num_rows` using largest-remainder allocation.
pub fn allocate_partition_chunks(
    partitions: &[crate::metadata::PartitionMeta],
    total_chunks: usize,
) -> Vec<usize> {
    let p = partitions.len();
    if p == 0 {
        return Vec::new();
    }
    let mut alloc = vec![1usize; p];
    let extra = total_chunks.saturating_sub(p);
    if extra == 0 {
        return alloc;
    }

    let weights: Vec<u128> = partitions
        .iter()
        .map(|part| u128::from(part.num_rows.unwrap_or(0)))
        .collect();
    let total_weight: u128 = weights.iter().sum();

    if total_weight == 0 {
        let base = extra / p;
        let rem = extra % p;
        for (i, slot) in alloc.iter_mut().enumerate() {
            *slot += base + usize::from(i < rem);
        }
        return alloc;
    }

    let mut assigned = 0usize;
    let mut remainders: Vec<(u128, usize)> = Vec::with_capacity(p);
    for (i, &w) in weights.iter().enumerate() {
        let num = w.saturating_mul(extra as u128);
        let q = (num / total_weight) as usize;
        let r = num % total_weight;
        alloc[i] += q;
        assigned += q;
        remainders.push((r, i));
    }
    remainders.sort_by(|a, b| b.0.cmp(&a.0).then_with(|| a.1.cmp(&b.1)));
    for &(_, i) in remainders.iter().take(extra.saturating_sub(assigned)) {
        alloc[i] += 1;
    }
    alloc
}

/// Build the ordered list of snapshot `PlanRequest`s (primary + fallbacks) for `meta`.
///
/// - Normal heap tables: `Extents` -> `SampleBlock` (and `IndexFfs` only when
///   `num_rows <= MAX_INDEX_FFS_HEAP_ROWS` and an index exists).
/// - IOTs and views: `SampleBlock` (which refuses un-sampled `NTILE` when
///   `num_rows > MAX_UNSAMPLED_NTILE_ROWS`) -> `Histogram` (dictionary-only) ->
///   `IndexFfs` only when `num_rows <= MAX_INDEX_FFS_HEAP_ROWS` and indexed.
/// - Every request scales `target_chunks` via [`effective_snapshot_splits`] and
///   carries `timeout`.
pub fn build_snapshot_plan_requests(
    meta: &TableMeta,
    job_id: u64,
    table_label: impl Into<String>,
    requested_splits: usize,
    timeout: std::time::Duration,
) -> Vec<PlanRequest> {
    let label = table_label.into();
    let est_rows = meta.stats.num_rows.or_else(|| {
        let sum: u64 = meta.partitions.iter().filter_map(|p| p.num_rows).sum();
        (sum > 0).then_some(sum)
    });
    let scaled = effective_snapshot_splits(requested_splits, est_rows, DEFAULT_MAX_ROWS_PER_SPLIT);
    let small_enough_for_ffs = est_rows.is_some_and(|n| n <= MAX_INDEX_FFS_HEAP_ROWS);
    let has_index = choose_best_index_column(meta).is_some();

    let make = |method: ChunkMethod| {
        let mut req = PlanRequest::new(job_id, label.clone(), scaled);
        req.method = method;
        req.target_chunks = Some(scaled);
        req.timeout = Some(timeout);
        req
    };

    let mut out = Vec::with_capacity(3);
    if !meta.is_iot && !meta.is_view {
        out.push(make(ChunkMethod::Extents));
        out.push(make(ChunkMethod::SampleBlock));
        if small_enough_for_ffs && has_index {
            out.push(make(ChunkMethod::IndexFfs));
        }
    } else {
        out.push(make(ChunkMethod::SampleBlock));
        out.push(make(ChunkMethod::Histogram));
        if small_enough_for_ffs && has_index {
            out.push(make(ChunkMethod::IndexFfs));
        }
    }
    out
}

/// Apply a table's `chunk_method` / `chunk_column` (`TableTuning`) to the default snapshot
/// requests of [`build_snapshot_plan_requests`]:
///
/// - `method`: a request with that method goes first; the default order follows as fallback
///   (an explicit method that fails, e.g. `index_ffs` without an index, does not stall the job).
/// - `column`: every request forces index chunking on that column ([`select_chunk_axis`]);
///   `Extents` requests (ROWID-only) are dropped. Without `method` the first request is a
///   `SampleBlock` on the column.
///
/// Neither set: `reqs` unchanged.
pub fn apply_chunk_override(
    reqs: Vec<PlanRequest>,
    method: Option<ChunkMethod>,
    column: Option<&str>,
) -> Vec<PlanRequest> {
    if method.is_none() && column.is_none() {
        return reqs;
    }
    let Some(template) = reqs.first().cloned() else {
        return reqs;
    };
    let mut out: Vec<PlanRequest> = Vec::with_capacity(reqs.len() + 1);
    let first_method = method.unwrap_or(ChunkMethod::SampleBlock);
    let mut head = template;
    head.method = first_method;
    out.push(head);
    for r in reqs {
        if r.method != first_method {
            out.push(r);
        }
    }
    if let Some(col) = column {
        out.retain(|r| r.method != ChunkMethod::Extents);
        for r in &mut out {
            r.force_index_column = Some(col.to_string());
        }
    }
    out
}

/// Compute target number of chunks per planning unit.
///
/// For `SampleBlock`, applies 4-8x oversplitting relative to `reader_count` (Stage 0 Spike 6
/// measured CV=0.94 on `SAMPLE BLOCK`, so oversplitting + GSS absorbs block-cluster skew).
pub fn target_chunk_count(
    method: ChunkMethod,
    reader_count: usize,
    oversplit_factor: usize,
) -> usize {
    let readers = reader_count.max(1);
    match method {
        ChunkMethod::SampleBlock => {
            let factor = oversplit_factor.clamp(MIN_OVERSPLIT_FACTOR, MAX_OVERSPLIT_FACTOR);
            readers.saturating_mul(factor).max(2)
        }
        ChunkMethod::Extents | ChunkMethod::Histogram | ChunkMethod::IndexFfs => {
            readers.saturating_mul(2).max(2)
        }
    }
}

/// Group ordered extent rows into `target_chunks` roughly equal-block ROWID splits,
/// returning the internal boundary ROWIDs (sorted in Oracle Base64 ROWID order).
pub fn group_extents_to_boundaries(
    extents: &[ExtentRow],
    target_chunks: usize,
) -> Vec<OracleRowId> {
    if extents.len() <= 1 || target_chunks <= 1 {
        return Vec::new();
    }
    let total_blocks: u64 = extents.iter().map(|e| e.blocks).sum();
    let target_per_chunk = (total_blocks / (target_chunks as u64)).max(1);

    let mut boundaries = Vec::new();
    let mut acc: u64 = 0;
    for (idx, ext) in extents.iter().enumerate() {
        acc = acc.saturating_add(ext.blocks);
        if idx + 1 < extents.len() && acc >= target_per_chunk {
            boundaries.push(extents[idx + 1].start_rowid.clone());
            acc = 0;
        }
    }
    boundaries.sort();
    boundaries.dedup();
    boundaries
}

/// Convert sorted ROWID boundaries into gapless half-open `Split`s via `dse_core::chunking`.
pub fn build_rowid_splits(
    job_id: u64,
    table_label: &str,
    partition: Option<String>,
    boundaries: &[OracleRowId],
    estimated_total_rows: Option<u64>,
    next_split_id: &mut u64,
) -> Result<Vec<Split>> {
    let chunks = from_samples(boundaries, false)?;
    let est_each = estimated_total_rows.map(|total| (total / (chunks.len() as u64).max(1)).max(1));
    let mut splits = Vec::with_capacity(chunks.len());
    for chunk in chunks {
        let Chunk::Range { lower, upper } = chunk else {
            continue;
        };
        let id = *next_split_id;
        *next_split_id += 1;
        splits.push(Split {
            id,
            job_id,
            table: table_label.to_string(),
            partition: partition.clone(),
            payload: SplitPayload::RowId {
                lower: lower.map(|r| r.0),
                upper: upper.map(|r| r.0),
            },
            estimated_rows: est_each,
        });
    }
    Ok(splits)
}

/// Ordered JSON key wrapper for passing index boundaries to `dse_core::chunking::from_samples`.
#[derive(Debug, Clone, PartialEq)]
pub enum OrderedKey {
    Int(i64),
    String(String),
}

impl Eq for OrderedKey {}

impl Ord for OrderedKey {
    fn cmp(&self, other: &Self) -> std::cmp::Ordering {
        match (self, other) {
            (Self::Int(a), Self::Int(b)) => a.cmp(b),
            (Self::String(a), Self::String(b)) => a.cmp(b),
            (Self::Int(_), Self::String(_)) => std::cmp::Ordering::Less,
            (Self::String(_), Self::Int(_)) => std::cmp::Ordering::Greater,
        }
    }
}

impl PartialOrd for OrderedKey {
    fn partial_cmp(&self, other: &Self) -> Option<std::cmp::Ordering> {
        Some(self.cmp(other))
    }
}

impl OrderedKey {
    pub fn into_json(self) -> Value {
        match self {
            Self::Int(v) => json!(v),
            Self::String(s) => Value::String(s),
        }
    }
}

/// Drop the first bucket minimum (so the first split stays unbounded below) and
/// deduplicate consecutive equal cuts while preserving Oracle's native column
/// comparison order (NEVER re-sorting strings in Rust UTF-8 byte order, which
/// disagrees with Oracle `AL16UTF16` and legacy character sets).
pub fn normalize_native_index_boundaries(mut keys: Vec<OrderedKey>) -> Vec<OrderedKey> {
    if keys.len() > 1 {
        keys.remove(0);
    } else {
        keys.clear();
    }
    keys.dedup();
    keys
}

/// Convert index boundaries (already in Oracle's native comparison order) into
/// half-open `Split`s PLUS a `SplitPayload::Null` chunk.
pub fn build_index_splits(
    job_id: u64,
    table_label: &str,
    partition: Option<String>,
    column: &str,
    boundaries: &[OrderedKey],
    estimated_total_rows: Option<u64>,
    next_split_id: &mut u64,
) -> Result<Vec<Split>> {
    let chunks = from_ordered_samples(boundaries, true);
    let range_count = chunks
        .iter()
        .filter(|c| matches!(c, Chunk::Range { .. }))
        .count()
        .max(1) as u64;
    let est_each = estimated_total_rows.map(|total| (total / range_count).max(1));

    let mut splits = Vec::with_capacity(chunks.len());
    for chunk in chunks {
        let id = *next_split_id;
        *next_split_id += 1;
        let (payload, est) = match chunk {
            Chunk::Range { lower, upper } => (
                SplitPayload::Index {
                    column: column.to_string(),
                    lower: lower.map(OrderedKey::into_json),
                    upper: upper.map(OrderedKey::into_json),
                },
                est_each,
            ),
            Chunk::Null => (
                SplitPayload::Null {
                    column: column.to_string(),
                },
                None,
            ),
        };
        splits.push(Split {
            id,
            job_id,
            table: table_label.to_string(),
            partition: partition.clone(),
            payload,
            estimated_rows: est,
        });
    }
    Ok(splits)
}

/// Plan splits for a table against a live Oracle connection.
///
/// Partitioned tables are planned per partition with chunks allocated
/// proportionally to partition row counts (never `oversplit * P`); unpartitioned
/// tables are planned as a single unit.
pub fn plan_chunks(
    conn: &crate::OracleConn<'_>,
    resolver: &DictResolver,
    meta: &TableMeta,
    req: &PlanRequest,
) -> Result<Vec<Split>> {
    let decision = select_chunk_axis_at(
        meta,
        req.method,
        req.force_index_column.as_deref(),
        chrono::Utc::now(),
    )?;
    tracing::info!(
        table = %req.table_label,
        axis = ?decision.axis,
        reason = decision.reason,
        "chunk axis selected"
    );
    let axis = decision.axis;
    let total_chunks = req
        .target_chunks
        .unwrap_or_else(|| target_chunk_count(req.method, req.reader_count, req.oversplit_factor))
        .max(1);
    let mut next_id: u64 = 1;

    // Partitioned tables: allocate total_chunks proportionally across partitions (design 7.2)
    if meta.partitioned && !meta.partitions.is_empty() {
        let per_part = allocate_partition_chunks(&meta.partitions, total_chunks);
        let mut all_splits = Vec::new();
        for (part, part_chunks) in meta.partitions.iter().zip(per_part) {
            let part_splits = plan_single_unit(
                conn,
                resolver,
                meta,
                req,
                &axis,
                Some(part.name.as_str()),
                part.num_rows,
                part_chunks,
                &mut next_id,
            )?;
            all_splits.extend(part_splits);
        }
        return Ok(all_splits);
    }

    plan_single_unit(
        conn,
        resolver,
        meta,
        req,
        &axis,
        None,
        meta.stats.num_rows,
        total_chunks,
        &mut next_id,
    )
}

#[allow(clippy::too_many_arguments)]
fn plan_single_unit(
    conn: &crate::OracleConn<'_>,
    resolver: &DictResolver,
    meta: &TableMeta,
    req: &PlanRequest,
    axis: &ChunkAxis,
    partition: Option<&str>,
    est_rows: Option<u64>,
    unit_target_chunks: usize,
    next_split_id: &mut u64,
) -> Result<Vec<Split>> {
    let target_chunks = unit_target_chunks.max(1);
    let part_owned = partition.map(str::to_string);

    // A single chunk needs no sampling/extents/NTILE query at all.
    if target_chunks <= 1 {
        return match axis {
            ChunkAxis::RowId => build_rowid_splits(
                req.job_id,
                &req.table_label,
                part_owned,
                &[],
                est_rows,
                next_split_id,
            ),
            ChunkAxis::Index { column, .. } => {
                let mut splits = build_index_splits(
                    req.job_id,
                    &req.table_label,
                    part_owned,
                    column,
                    &[],
                    est_rows,
                    next_split_id,
                )?;
                if req.target_chunks.is_some() && meta.column(column).is_some_and(|c| !c.nullable) {
                    splits.retain(|s| !matches!(s.payload, SplitPayload::Null { .. }));
                }
                Ok(splits)
            }
        };
    }

    match (axis, req.method) {
        (ChunkAxis::RowId, ChunkMethod::Extents) => {
            let extents = fetch_extents(conn, resolver, &meta.owner, &meta.table_name, partition)?;
            let boundaries = group_extents_to_boundaries(&extents, target_chunks);
            build_rowid_splits(
                req.job_id,
                &req.table_label,
                part_owned,
                &boundaries,
                est_rows,
                next_split_id,
            )
        }
        (ChunkAxis::RowId, ChunkMethod::SampleBlock) => {
            let pct = compute_sample_block_pct(est_rows, req.sample_target_rows);
            let sql = build_sample_block_ntile_sql(
                &meta.owner,
                &meta.table_name,
                partition,
                "ROWID",
                pct,
                req.seed,
                target_chunks,
            )?;
            let mut raw_boundaries = Vec::new();
            let rows = conn
                .query(&sql, &[&target_chunks])
                .map_err(|e| Error::Backend(format!("SAMPLE BLOCK ROWID query failed: {e}")))?;
            for r in rows {
                let r = r.map_err(|e| Error::Backend(e.to_string()))?;
                let rid: Option<String> = r.get(0).map_err(|e| Error::Backend(e.to_string()))?;
                if let Some(s) = rid {
                    raw_boundaries.push(OracleRowId(s));
                }
            }
            // Drop first bucket minimum so first chunk stays unbounded below (`lower = None`)
            let mut internal = if raw_boundaries.len() > 1 {
                raw_boundaries.split_off(1)
            } else {
                Vec::new()
            };
            internal.sort();
            internal.dedup();
            build_rowid_splits(
                req.job_id,
                &req.table_label,
                part_owned,
                &internal,
                est_rows,
                next_split_id,
            )
        }
        (ChunkAxis::RowId, ChunkMethod::Histogram | ChunkMethod::IndexFfs) => Err(
            Error::InvalidInput("histogram and index_ffs methods require index chunking".into()),
        ),
        (
            ChunkAxis::Index {
                column,
                oracle_type,
                index_name,
            },
            method,
        ) => {
            let keys = match method {
                ChunkMethod::Extents => {
                    return Err(Error::InvalidInput(
                        "extents method applies only to ROWID chunking".into(),
                    ));
                }
                ChunkMethod::Histogram => {
                    let endpoints = fetch_histogram_endpoints(
                        conn,
                        resolver,
                        &meta.owner,
                        &meta.table_name,
                        column,
                    )?;
                    histogram_to_ordered_keys(&endpoints, oracle_type)
                }
                ChunkMethod::IndexFfs => {
                    let idx_name = index_name.as_deref().ok_or_else(|| {
                        Error::InvalidInput(format!(
                            "index_ffs requires an existing index leading with '{column}'"
                        ))
                    })?;
                    let sql = build_index_ffs_ntile_sql(
                        &meta.owner,
                        &meta.table_name,
                        partition,
                        idx_name,
                        column,
                        target_chunks,
                    )?;
                    fetch_index_boundaries(conn, &sql, target_chunks, oracle_type)?
                }
                ChunkMethod::SampleBlock => {
                    let pct = compute_sample_block_pct(est_rows, req.sample_target_rows);
                    let quoted_col = quote_ident(column)?;
                    // Views & IOTs do not support SAMPLE BLOCK reliably; fall back to NTILE directly on small/IOT tables if SAMPLE BLOCK fails.
                    let sql = build_sample_block_ntile_sql(
                        &meta.owner,
                        &meta.table_name,
                        partition,
                        &quoted_col,
                        pct,
                        req.seed,
                        target_chunks,
                    )?;
                    match fetch_index_boundaries(conn, &sql, target_chunks, oracle_type) {
                        Ok(k) => k,
                        Err(sample_err) => {
                            if !allow_unsampled_ntile_fallback(est_rows) {
                                return Err(Error::InvalidInput(format!(
                                    "refusing un-sampled full-table NTILE fallback on {}.{} \
                                     (estimated rows {:?}, max {}): {sample_err}",
                                    meta.owner, meta.table_name, est_rows, MAX_UNSAMPLED_NTILE_ROWS
                                )));
                            }
                            let from_ref = crate::sql::format_table_ref(
                                &meta.owner,
                                &meta.table_name,
                                partition,
                            )?;
                            let fallback_sql = format!(
                                "SELECT MIN(k) FROM (\
                                   SELECT {quoted_col} AS k, \
                                          NTILE(:1) OVER (ORDER BY {quoted_col}) AS nt \
                                   FROM {from_ref} WHERE {quoted_col} IS NOT NULL\
                                 ) GROUP BY nt ORDER BY nt"
                            );
                            fetch_index_boundaries(conn, &fallback_sql, target_chunks, oracle_type)?
                        }
                    }
                }
            };

            let keys = normalize_native_index_boundaries(keys);
            let mut splits = build_index_splits(
                req.job_id,
                &req.table_label,
                part_owned,
                column,
                &keys,
                est_rows,
                next_split_id,
            )?;
            if req.target_chunks.is_some() && meta.column(column).is_some_and(|c| !c.nullable) {
                splits.retain(|s| !matches!(s.payload, SplitPayload::Null { .. }));
            }
            Ok(splits)
        }
    }
}

fn fetch_index_boundaries(
    conn: &crate::OracleConn<'_>,
    sql: &str,
    target_chunks: usize,
    oracle_type: &OracleColumnType,
) -> Result<Vec<OrderedKey>> {
    let rows = conn
        .query(sql, &[&target_chunks])
        .map_err(|e| Error::Backend(format!("index boundary query failed: {e}")))?;
    let mut keys = Vec::new();
    for r in rows {
        let r = r.map_err(|e| Error::Backend(e.to_string()))?;
        match oracle_type {
            OracleColumnType::Number {
                precision: Some(p),
                scale: Some(0),
            } if *p <= 18 => {
                if let Some(v) = r
                    .get::<_, Option<i64>>(0)
                    .map_err(|e| Error::Backend(e.to_string()))?
                {
                    keys.push(OrderedKey::Int(v));
                }
            }
            OracleColumnType::Date
            | OracleColumnType::Timestamp { .. }
            | OracleColumnType::TimestampTz { .. }
            | OracleColumnType::TimestampLtz { .. } => {
                if let Some(ts) = r
                    .get::<_, Option<oracle::sql_type::Timestamp>>(0)
                    .map_err(|e| Error::Backend(e.to_string()))?
                {
                    let formatted = format!(
                        "{:04}-{:02}-{:02}T{:02}:{:02}:{:02}.{:06}",
                        ts.year(),
                        ts.month(),
                        ts.day(),
                        ts.hour(),
                        ts.minute(),
                        ts.second(),
                        ts.nanosecond() / 1000
                    );
                    keys.push(OrderedKey::String(formatted));
                }
            }
            _ => {
                if let Some(s) = r
                    .get::<_, Option<String>>(0)
                    .map_err(|e| Error::Backend(e.to_string()))?
                {
                    keys.push(OrderedKey::String(s));
                }
            }
        }
    }
    Ok(keys)
}

fn histogram_to_ordered_keys(
    endpoints: &[crate::metadata::HistogramEndpoint],
    oracle_type: &OracleColumnType,
) -> Vec<OrderedKey> {
    let mut keys = Vec::new();
    for ep in endpoints {
        match oracle_type {
            OracleColumnType::Number {
                precision: Some(p),
                scale: Some(0),
            } if *p <= 18 => {
                keys.push(OrderedKey::Int(ep.endpoint_value.round() as i64));
            }
            _ => {
                if let Some(actual) = &ep.endpoint_actual_value {
                    keys.push(OrderedKey::String(actual.clone()));
                }
            }
        }
    }
    keys
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::metadata::{PartitionMeta, TableStats};

    fn sample_table_meta(is_iot: bool, is_view: bool) -> TableMeta {
        TableMeta {
            owner: "MFG".into(),
            table_name: "LOT_HIST".into(),
            is_view,
            is_iot,
            partitioned: false,
            columns: vec![
                ColumnMeta {
                    name: "LOT_ID".into(),
                    oracle_type: OracleColumnType::Varchar2 { byte_len: 64 },
                    nullable: false,
                    column_id: 1,
                },
                ColumnMeta {
                    name: "SEQ_NO".into(),
                    oracle_type: OracleColumnType::Number {
                        precision: Some(10),
                        scale: Some(0),
                    },
                    nullable: false,
                    column_id: 2,
                },
                ColumnMeta {
                    name: "UPDATED_AT".into(),
                    oracle_type: OracleColumnType::Timestamp { scale: 6 },
                    nullable: true,
                    column_id: 3,
                },
            ],
            primary_key: vec!["SEQ_NO".into()],
            unique_keys: vec![vec!["LOT_ID".into(), "SEQ_NO".into()]],
            indexes: vec![
                IndexMeta {
                    name: "IDX_LOT_ID".into(),
                    unique: true,
                    is_primary_key: false,
                    columns: vec!["LOT_ID".into(), "SEQ_NO".into()],
                    clustering_factor: Some(5000),
                    distinct_keys: Some(10000),
                    leaf_blocks: Some(100),
                },
                IndexMeta {
                    name: "PK_SEQ".into(),
                    unique: true,
                    is_primary_key: true,
                    columns: vec!["SEQ_NO".into()],
                    clustering_factor: Some(1200),
                    distinct_keys: Some(10000),
                    leaf_blocks: Some(80),
                },
            ],
            partitions: vec![PartitionMeta {
                name: "P1".into(),
                position: 1,
                num_rows: Some(1000),
                blocks: Some(10),
            }],
            stats: TableStats {
                num_rows: Some(10_000_000),
                blocks: Some(1000),
                avg_row_len: Some(64),
                last_analyzed: None,
            },
        }
    }

    /// rv-cursor3 L1: a column whose split bounds cannot be bound (`RAW`, unsupported) is never
    /// chosen for index splits: a heap table with only a `RAW` primary key plans ROWID splits
    /// (no index method is requested, and an index method falls back to the ROWID axis), a
    /// forced `RAW` column and a `RAW`-keyed IOT fail at plan time.
    #[test]
    fn raw_key_columns_are_never_index_split_columns() {
        let mut heap = sample_table_meta(false, false);
        heap.columns = vec![
            ColumnMeta {
                name: "ID".into(),
                oracle_type: OracleColumnType::Raw { byte_len: 16 },
                nullable: false,
                column_id: 1,
            },
            ColumnMeta {
                name: "DOC".into(),
                oracle_type: OracleColumnType::Unsupported("XMLTYPE".into()),
                nullable: true,
                column_id: 2,
            },
        ];
        heap.primary_key = vec!["ID".into()];
        heap.unique_keys = Vec::new();
        heap.partitioned = false;
        heap.partitions = Vec::new();
        heap.indexes = vec![IndexMeta {
            name: "PK_ID".into(),
            unique: true,
            is_primary_key: true,
            columns: vec!["ID".into()],
            clustering_factor: Some(900),
            distinct_keys: Some(10_000),
            leaf_blocks: Some(50),
        }];
        assert!(choose_best_index_column(&heap).is_none());
        let reqs =
            build_snapshot_plan_requests(&heap, 1, "t", 8, std::time::Duration::from_secs(60));
        assert!(
            reqs.iter()
                .all(|r| !matches!(r.method, ChunkMethod::IndexFfs | ChunkMethod::Histogram)),
            "{:?}",
            reqs.iter().map(|r| r.method).collect::<Vec<_>>()
        );
        for method in [
            ChunkMethod::Extents,
            ChunkMethod::SampleBlock,
            ChunkMethod::IndexFfs,
            ChunkMethod::Histogram,
        ] {
            assert_eq!(
                select_chunk_axis(&heap, method, None).unwrap(),
                ChunkAxis::RowId,
                "{method:?}"
            );
        }
        let err = select_chunk_axis(&heap, ChunkMethod::SampleBlock, Some("ID"))
            .unwrap_err()
            .to_string();
        assert!(err.contains("ID") && err.contains("Raw"), "{err}");
        let mut iot = heap.clone();
        iot.is_iot = true;
        assert!(select_chunk_axis(&iot, ChunkMethod::IndexFfs, None).is_err());
    }

    #[test]
    fn heap_uses_rowid_while_iot_and_view_use_index() {
        let heap = sample_table_meta(false, false);
        assert_eq!(
            select_chunk_axis(&heap, ChunkMethod::SampleBlock, None).unwrap(),
            ChunkAxis::RowId
        );

        let iot = sample_table_meta(true, false);
        match select_chunk_axis(&iot, ChunkMethod::SampleBlock, None).unwrap() {
            ChunkAxis::Index {
                column, index_name, ..
            } => {
                assert_eq!(column, "SEQ_NO");
                assert_eq!(index_name.as_deref(), Some("PK_SEQ"));
            }
            ChunkAxis::RowId => panic!("IOT must use index chunking"),
        }

        let view = sample_table_meta(false, true);
        assert!(matches!(
            select_chunk_axis(&view, ChunkMethod::SampleBlock, None).unwrap(),
            ChunkAxis::Index { .. }
        ));

        // User override forces index chunking on heap table
        match select_chunk_axis(&heap, ChunkMethod::SampleBlock, Some("updated_at")).unwrap() {
            ChunkAxis::Index { column, .. } => assert_eq!(column, "UPDATED_AT"),
            ChunkAxis::RowId => panic!("forced column must use index chunking"),
        }
    }

    fn now() -> chrono::DateTime<chrono::Utc> {
        chrono::DateTime::parse_from_rfc3339("2026-12-24T00:00:00Z")
            .unwrap()
            .with_timezone(&chrono::Utc)
    }

    /// Heap table with fresh stats and a PK on SEQ_NO whose CF equals `cf`.
    fn auto_meta(cf: Option<u64>) -> TableMeta {
        let mut m = sample_table_meta(false, false);
        m.stats.last_analyzed = Some(now() - chrono::Duration::days(1));
        m.indexes.retain(|i| i.name == "PK_SEQ");
        m.indexes[0].clustering_factor = cf;
        m
    }

    fn reason(m: &TableMeta) -> &'static str {
        auto_heap_axis(m, now()).reason
    }

    #[test]
    fn auto_axis_decision_table() {
        // Ordered data: CF 1200 <= 2 x 1000 blocks -> index on the PK.
        let m = auto_meta(Some(1200));
        let d = auto_heap_axis(&m, now());
        assert!(
            matches!(&d.axis, ChunkAxis::Index { column, index_name, .. }
            if column == "SEQ_NO" && index_name.as_deref() == Some("PK_SEQ"))
        );
        assert!(d.reason.starts_with("index:"));
        // Boundary: exactly 2 x BLOCKS is still index, one more is ROWID.
        assert!(matches!(
            auto_heap_axis(&auto_meta(Some(2000)), now()).axis,
            ChunkAxis::Index { .. }
        ));
        assert_eq!(
            auto_heap_axis(&auto_meta(Some(2001)), now()).axis,
            ChunkAxis::RowId
        );
        // Shuffled data (CF ~ rows) and missing CF -> ROWID.
        assert_eq!(
            auto_heap_axis(&auto_meta(Some(9_000_000)), now()).axis,
            ChunkAxis::RowId
        );
        assert!(reason(&auto_meta(None)).contains("CF missing"));
        // Missing / stale / empty stats -> ROWID.
        let mut m = auto_meta(Some(1000));
        m.stats.last_analyzed = None;
        assert!(reason(&m).contains("missing table statistics"));
        let mut m = auto_meta(Some(1000));
        m.stats.blocks = None;
        assert!(reason(&m).contains("missing table statistics"));
        let mut m = auto_meta(Some(1000));
        m.stats.num_rows = None;
        assert!(reason(&m).contains("missing table statistics"));
        let mut m = auto_meta(Some(1000));
        m.stats.blocks = Some(0);
        assert!(reason(&m).contains("empty"));
        let mut m = auto_meta(Some(1000));
        m.stats.last_analyzed =
            Some(now() - chrono::Duration::days(AUTO_AXIS_MAX_STATS_AGE_DAYS + 1));
        assert!(reason(&m).contains("stale"));
        let mut m = auto_meta(Some(1000));
        m.stats.last_analyzed = Some(now() - chrono::Duration::days(AUTO_AXIS_MAX_STATS_AGE_DAYS));
        assert!(matches!(
            auto_heap_axis(&m, now()).axis,
            ChunkAxis::Index { .. }
        ));
        // Partitioned -> ROWID.
        let mut m = auto_meta(Some(1000));
        m.partitioned = true;
        assert!(reason(&m).contains("partitioned"));
        // Composite unique index, non-unique index, string leading column -> ROWID.
        let mut m = auto_meta(Some(1000));
        m.indexes[0].columns = vec!["SEQ_NO".into(), "LOT_ID".into()];
        assert!(reason(&m).contains("no single-column"));
        let mut m = auto_meta(Some(1000));
        m.indexes[0].unique = false;
        m.indexes[0].is_primary_key = false;
        assert!(reason(&m).contains("no single-column"));
        let mut m = auto_meta(Some(1000));
        m.indexes[0].columns = vec!["LOT_ID".into()];
        assert!(reason(&m).contains("no single-column"));
        // A UK is accepted; the PK wins over a UK when both qualify.
        let mut m = auto_meta(Some(1000));
        m.indexes[0].is_primary_key = false;
        assert!(matches!(
            auto_heap_axis(&m, now()).axis,
            ChunkAxis::Index { .. }
        ));
        let mut m = auto_meta(Some(1500));
        m.indexes.push(IndexMeta {
            name: "UK_TS".into(),
            unique: true,
            is_primary_key: false,
            columns: vec!["UPDATED_AT".into()],
            clustering_factor: Some(900),
            distinct_keys: None,
            leaf_blocks: None,
        });
        assert!(matches!(&auto_heap_axis(&m, now()).axis,
            ChunkAxis::Index { index_name, .. } if index_name.as_deref() == Some("PK_SEQ")));
    }

    #[test]
    fn extents_keeps_rowid_for_ordered_heap_and_snapshot_requests_never_mismatch() {
        let m = auto_meta(Some(1000));
        let d = select_chunk_axis_at(&m, ChunkMethod::Extents, None, now()).unwrap();
        assert_eq!(d.axis, ChunkAxis::RowId);
        assert_eq!(d.reason, "rowid: extents available");
        let d = select_chunk_axis_at(&m, ChunkMethod::SampleBlock, None, now()).unwrap();
        assert!(matches!(d.axis, ChunkAxis::Index { .. }));
        // Every request built for an ordered heap table resolves to an axis its method accepts:
        // Extents is never paired with the index axis (plan_single_unit would reject it).
        let reqs = build_snapshot_plan_requests(&m, 1, "t", 8, std::time::Duration::from_secs(5));
        assert_eq!(reqs[0].method, ChunkMethod::Extents);
        for r in &reqs {
            let d = select_chunk_axis_at(&m, r.method, None, now()).unwrap();
            if r.method == ChunkMethod::Extents {
                assert_eq!(d.axis, ChunkAxis::RowId);
            }
        }
    }

    #[test]
    fn select_axis_precedence_override_iot_and_auto() {
        let mut m = auto_meta(Some(1000));
        // Auto picks index for ordered heap...
        let d = select_chunk_axis_at(&m, ChunkMethod::SampleBlock, None, now()).unwrap();
        assert!(matches!(d.axis, ChunkAxis::Index { .. }));
        // ...forced override reports its own reason and column.
        let d =
            select_chunk_axis_at(&m, ChunkMethod::SampleBlock, Some("updated_at"), now()).unwrap();
        assert!(matches!(&d.axis, ChunkAxis::Index { column, .. } if column == "UPDATED_AT"));
        assert!(d.reason.contains("override"));
        // IOT stays index regardless of stats.
        m.is_iot = true;
        m.stats = TableStats::default();
        let d = select_chunk_axis_at(&m, ChunkMethod::SampleBlock, None, now()).unwrap();
        assert!(matches!(d.axis, ChunkAxis::Index { .. }));
        // Fake planner: an ordered heap with fresh stats is planned on the index axis,
        // a shuffled one on ROWID, via the same entry point plan_chunks uses.
        let ordered = auto_meta(Some(1100));
        let shuffled = auto_meta(Some(8_000_000));
        let a = select_chunk_axis_at(&ordered, ChunkMethod::SampleBlock, None, now()).unwrap();
        let b = select_chunk_axis_at(&shuffled, ChunkMethod::SampleBlock, None, now()).unwrap();
        assert!(matches!(a.axis, ChunkAxis::Index { .. }));
        assert_eq!(b.axis, ChunkAxis::RowId);
    }

    #[test]
    fn sample_block_oversplits_4_to_8x_reader_count() {
        assert_eq!(target_chunk_count(ChunkMethod::SampleBlock, 4, 2), 16); // clamped to 4x
        assert_eq!(target_chunk_count(ChunkMethod::SampleBlock, 4, 6), 24);
        assert_eq!(target_chunk_count(ChunkMethod::SampleBlock, 4, 20), 32); // clamped to 8x
    }

    #[test]
    fn extents_grouping_and_rowid_splits_are_gapless() {
        let extents = vec![
            ExtentRow {
                start_rowid: OracleRowId("AAAS1aAAEAAAAADAAA".into()),
                data_object_id: 1,
                relative_fno: 4,
                block_id: 10,
                blocks: 50,
            },
            ExtentRow {
                start_rowid: OracleRowId("AAAS1aAAEAAAAAEAAA".into()),
                data_object_id: 1,
                relative_fno: 4,
                block_id: 60,
                blocks: 50,
            },
            ExtentRow {
                start_rowid: OracleRowId("AAAS1aAAEAAAAAFAAA".into()),
                data_object_id: 1,
                relative_fno: 4,
                block_id: 110,
                blocks: 50,
            },
        ];
        let bounds = group_extents_to_boundaries(&extents, 3);
        assert_eq!(bounds.len(), 2);

        let mut next_id = 1;
        let splits =
            build_rowid_splits(99, "mfg__t", None, &bounds, Some(300), &mut next_id).unwrap();
        assert_eq!(splits.len(), 3);
        assert_eq!(
            splits[0].payload,
            SplitPayload::RowId {
                lower: None,
                upper: Some("AAAS1aAAEAAAAAEAAA".into()),
            }
        );
        assert_eq!(
            splits[2].payload,
            SplitPayload::RowId {
                lower: Some("AAAS1aAAEAAAAAFAAA".into()),
                upper: None,
            }
        );
    }

    #[test]
    fn index_splits_always_include_null_chunk() {
        let mut next_id = 1;
        let splits = build_index_splits(
            1,
            "mfg__iot",
            None,
            "RECIPE_ID",
            &[OrderedKey::Int(100), OrderedKey::Int(200)],
            Some(300),
            &mut next_id,
        )
        .unwrap();
        assert_eq!(splits.len(), 4); // (-inf, 100), [100, 200), [200, +inf), NULL
        assert_eq!(
            splits.last().unwrap().payload,
            SplitPayload::Null {
                column: "RECIPE_ID".into()
            }
        );
    }

    #[test]
    fn chunk_override_puts_the_table_method_first_and_forces_the_column() {
        let timeout = std::time::Duration::from_secs(120);
        let meta = sample_table_meta(false, false);
        let base = build_snapshot_plan_requests(&meta, 1, "t", 8, timeout);
        let methods = |r: &[PlanRequest]| r.iter().map(|r| r.method).collect::<Vec<_>>();

        // Nothing set: the default order, untouched.
        let same = apply_chunk_override(base.clone(), None, None);
        assert_eq!(methods(&same), methods(&base));

        // Method only: it goes first, the others follow once as fallback.
        let m = apply_chunk_override(base.clone(), Some(ChunkMethod::IndexFfs), None);
        assert_eq!(m[0].method, ChunkMethod::IndexFfs);
        assert_eq!(m[0].target_chunks, base[0].target_chunks);
        assert_eq!(m[0].timeout, Some(timeout));
        assert!(m.iter().all(|r| r.force_index_column.is_none()));
        let mut seen = methods(&m);
        seen.sort_by_key(|x| format!("{x:?}"));
        seen.dedup();
        assert_eq!(seen.len(), m.len(), "no method planned twice");

        // Column only: SampleBlock on that column; ROWID-only Extents is dropped.
        let c = apply_chunk_override(base.clone(), None, Some("LOT_ID"));
        assert_eq!(c[0].method, ChunkMethod::SampleBlock);
        assert!(c.iter().all(|r| r.method != ChunkMethod::Extents));
        assert!(
            c.iter()
                .all(|r| r.force_index_column.as_deref() == Some("LOT_ID"))
        );

        // Both: the method with the column.
        let both = apply_chunk_override(base, Some(ChunkMethod::Histogram), Some("LOT_ID"));
        assert_eq!(both[0].method, ChunkMethod::Histogram);
        assert_eq!(both[0].force_index_column.as_deref(), Some("LOT_ID"));
    }

    #[test]
    fn planner_avoids_index_ffs_on_large_heap_and_bounds_partition_splits() {
        let timeout = std::time::Duration::from_secs(120);

        // 1. Large unpartitioned heap (500M rows): Extents -> SampleBlock, no IndexFfs,
        //    scaled to 250 splits so estimated_rows <= 2M, sample_target_rows = 200k.
        let mut large_heap = sample_table_meta(false, false);
        large_heap.stats.num_rows = Some(500_000_000);
        let reqs = build_snapshot_plan_requests(&large_heap, 1, "mfg__big", 8, timeout);
        assert_eq!(
            reqs.iter().map(|r| r.method).collect::<Vec<_>>(),
            vec![ChunkMethod::Extents, ChunkMethod::SampleBlock]
        );
        for r in &reqs {
            assert_eq!(r.timeout, Some(timeout));
            assert_eq!(r.target_chunks, Some(250));
            assert_eq!(r.sample_target_rows, 200_000);
            let est_per_split = 500_000_000u64 / (r.target_chunks.unwrap() as u64);
            assert!(est_per_split <= DEFAULT_MAX_ROWS_PER_SPLIT);
        }

        // 2. Large partitioned heap (500M rows across 365 daily partitions):
        //    Extents/SampleBlock chosen (never IndexFfs), proportional allocation yields
        //    365 splits (1 per partition, NOT 48 * 365 = 17,520), each <= 2M rows.
        let mut part_heap = large_heap.clone();
        part_heap.partitioned = true;
        let per_day = 500_000_000u64 / 365;
        part_heap.partitions = (1..=365)
            .map(|i| PartitionMeta {
                name: format!("P_{i:03}"),
                position: i,
                num_rows: Some(per_day),
                blocks: Some(10_000),
            })
            .collect();
        let part_reqs = build_snapshot_plan_requests(&part_heap, 2, "mfg__part_big", 8, timeout);
        assert_eq!(
            part_reqs.iter().map(|r| r.method).collect::<Vec<_>>(),
            vec![ChunkMethod::Extents, ChunkMethod::SampleBlock]
        );
        let alloc =
            allocate_partition_chunks(&part_heap.partitions, part_reqs[1].target_chunks.unwrap());
        let total_splits: usize = alloc.iter().sum();
        assert_eq!(total_splits, 365);
        assert!(total_splits <= MAX_AUTO_SNAPSHOT_SPLITS);
        for (part, &chunks) in part_heap.partitions.iter().zip(&alloc) {
            let est = part.num_rows.unwrap() / (chunks as u64);
            assert!(est <= DEFAULT_MAX_ROWS_PER_SPLIT);
        }

        // Skewed partitions (12 partitions, 1 hot partition with 400M rows, 11 tiny):
        // proportional allocation concentrates extra splits on the hot partition.
        let mut skewed_parts = vec![PartitionMeta {
            name: "P_HOT".into(),
            position: 1,
            num_rows: Some(400_000_000),
            blocks: Some(1_000_000),
        }];
        for i in 2..=12 {
            skewed_parts.push(PartitionMeta {
                name: format!("P_{i}"),
                position: i,
                num_rows: Some(1_000),
                blocks: Some(10),
            });
        }
        let skewed_alloc = allocate_partition_chunks(&skewed_parts, 212);
        assert_eq!(skewed_alloc.iter().sum::<usize>(), 212);
        assert!(skewed_alloc[0] >= 200);
        assert!(skewed_alloc[1..].iter().all(|&c| c == 1));

        // 3. Large IOT (500M rows): SampleBlock -> Histogram, no IndexFfs, and
        //    un-sampled full-table NTILE fallback is refused.
        let mut large_iot = sample_table_meta(true, false);
        large_iot.stats.num_rows = Some(500_000_000);
        let iot_reqs = build_snapshot_plan_requests(&large_iot, 3, "mfg__iot_big", 8, timeout);
        assert_eq!(
            iot_reqs.iter().map(|r| r.method).collect::<Vec<_>>(),
            vec![ChunkMethod::SampleBlock, ChunkMethod::Histogram]
        );
        assert!(iot_reqs.iter().all(|r| r.timeout == Some(timeout)));
        assert!(!allow_unsampled_ntile_fallback(large_iot.stats.num_rows));
        assert!(allow_unsampled_ntile_fallback(Some(1_000_000)));
        assert!(!allow_unsampled_ntile_fallback(Some(1_000_001)));

        // 4. Small heap (2M rows): Extents -> SampleBlock -> IndexFfs fallback allowed.
        let mut small_heap = sample_table_meta(false, false);
        small_heap.stats.num_rows = Some(2_000_000);
        let small_reqs = build_snapshot_plan_requests(&small_heap, 4, "mfg__small", 4, timeout);
        assert_eq!(
            small_reqs.iter().map(|r| r.method).collect::<Vec<_>>(),
            vec![
                ChunkMethod::Extents,
                ChunkMethod::SampleBlock,
                ChunkMethod::IndexFfs
            ]
        );
        assert_eq!(small_reqs[0].target_chunks, Some(4));

        // 5. Extreme table (2B rows) clamps auto-scaled splits to MAX_AUTO_SNAPSHOT_SPLITS (512).
        assert_eq!(
            effective_snapshot_splits(8, Some(2_000_000_000), DEFAULT_MAX_ROWS_PER_SPLIT),
            MAX_AUTO_SNAPSHOT_SPLITS
        );
        assert_eq!(
            effective_snapshot_splits(4, Some(10_000_000), DEFAULT_MAX_ROWS_PER_SPLIT),
            MIN_AUTO_SNAPSHOT_SPLITS
        );
    }

    #[test]
    fn unknown_row_count_refuses_unsampled_ntile_fallback() {
        // Audit #1 H4: unknown/absent statistics (`None`, e.g. views or unanalyzed tables)
        // must never be treated as safe for an unrestricted full-table NTILE sort.
        assert!(!allow_unsampled_ntile_fallback(None));
        assert!(allow_unsampled_ntile_fallback(Some(0)));
        assert!(allow_unsampled_ntile_fallback(Some(
            MAX_UNSAMPLED_NTILE_ROWS
        )));
        assert!(!allow_unsampled_ntile_fallback(Some(
            MAX_UNSAMPLED_NTILE_ROWS + 1
        )));
    }

    #[test]
    fn index_splits_preserve_oracle_al16utf16_string_cut_order() {
        // Audit #1 H2: In Oracle AL16UTF16 binary order, U+20BB7 ("𠮷", UTF-16 D842 DFB7)
        // precedes U+FF01 ("！", UTF-16 FF01), whereas in Rust UTF-8 order "𠮷" > "！".
        assert!(
            "𠮷" > "！",
            "sanity check: UTF-8 order inverts AL16UTF16 order"
        );

        // Simulated Oracle NTILE output (bucket 1 min + internal cuts in AL16UTF16 order),
        // including consecutive duplicate cuts.
        let raw_oracle_cuts = vec![
            OrderedKey::String("A".into()),
            OrderedKey::String("𠮷".into()),
            OrderedKey::String("𠮷".into()),
            OrderedKey::String("！".into()),
        ];
        let internal = normalize_native_index_boundaries(raw_oracle_cuts);
        assert_eq!(
            internal,
            vec![
                OrderedKey::String("𠮷".into()),
                OrderedKey::String("！".into()),
            ]
        );

        let mut next_id = 1;
        let splits = build_index_splits(
            7,
            "mfg__nchar_iot",
            None,
            "N_KEY",
            &internal,
            Some(300),
            &mut next_id,
        )
        .unwrap();

        assert_eq!(splits.len(), 4);
        assert_eq!(
            splits[0].payload,
            SplitPayload::Index {
                column: "N_KEY".into(),
                lower: None,
                upper: Some(json!("𠮷")),
            }
        );
        assert_eq!(
            splits[1].payload,
            SplitPayload::Index {
                column: "N_KEY".into(),
                lower: Some(json!("𠮷")),
                upper: Some(json!("！")),
            }
        );
        assert_eq!(
            splits[2].payload,
            SplitPayload::Index {
                column: "N_KEY".into(),
                lower: Some(json!("！")),
                upper: None,
            }
        );
        assert_eq!(
            splits[3].payload,
            SplitPayload::Null {
                column: "N_KEY".into(),
            }
        );
    }

    #[test]
    fn nullable_index_split_with_zero_cuts_excludes_nulls_from_range_scan() {
        use crate::schema::ReadColumn;
        use crate::sql::build_snapshot_query;
        use arrow::datatypes::DataType;

        // Audit #1 M2: When sampling yields 0 interior cuts (e.g., single-split partition,
        // all-NULL column, or 1 distinct non-NULL value) on a nullable index axis,
        // `build_index_splits` emits an unbounded `Index` split plus a `Null` split.
        let mut next_id = 1;
        let splits = build_index_splits(
            9,
            "mfg__nullable_idx",
            Some("P_2026_01".into()),
            "OPT_ID",
            &[],
            Some(500),
            &mut next_id,
        )
        .unwrap();
        assert_eq!(splits.len(), 2);
        assert_eq!(
            splits[0].payload,
            SplitPayload::Index {
                column: "OPT_ID".into(),
                lower: None,
                upper: None,
            }
        );
        assert_eq!(
            splits[1].payload,
            SplitPayload::Null {
                column: "OPT_ID".into(),
            }
        );

        let cols = vec![ReadColumn {
            name: "OPT_ID".into(),
            oracle_type: OracleColumnType::Number {
                precision: Some(12),
                scale: Some(0),
            },
            arrow_type: DataType::Int64,
        }];
        let (range_sql, range_binds) = build_snapshot_query(
            "MFG",
            "NULLABLE_IDX",
            &cols,
            splits[0].partition.as_deref(),
            &splits[0].payload,
        )
        .unwrap();
        let (null_sql, null_binds) = build_snapshot_query(
            "MFG",
            "NULLABLE_IDX",
            &cols,
            splits[1].partition.as_deref(),
            &splits[1].payload,
        )
        .unwrap();

        assert_eq!(
            range_sql,
            "SELECT \"OPT_ID\" FROM \"MFG\".\"NULLABLE_IDX\" PARTITION (\"P_2026_01\") WHERE \"OPT_ID\" IS NOT NULL"
        );
        assert!(range_binds.is_empty());
        assert_eq!(
            null_sql,
            "SELECT \"OPT_ID\" FROM \"MFG\".\"NULLABLE_IDX\" PARTITION (\"P_2026_01\") WHERE \"OPT_ID\" IS NULL"
        );
        assert!(null_binds.is_empty());
        assert!(crate::sql_guard::literal_issues(&range_sql).is_empty());
        assert!(crate::sql_guard::literal_issues(&null_sql).is_empty());
    }
}
