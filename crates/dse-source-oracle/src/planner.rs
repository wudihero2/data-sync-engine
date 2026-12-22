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
use crate::sql::{build_index_ffs_ntile_sql, build_sample_block_ntile_sql};
use crate::types::{OracleColumnType, OracleRowId};
use dse_core::chunking::{Chunk, from_samples};
use dse_core::{Error, Result, Split, SplitPayload};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};

pub const DEFAULT_SAMPLE_TARGET_ROWS: u64 = 5_000_000;
pub const DEFAULT_OVERSPLIT_FACTOR: usize = 6;
pub const MIN_OVERSPLIT_FACTOR: usize = 4;
pub const MAX_OVERSPLIT_FACTOR: usize = 8;

/// Boundary-calculation strategy (design 7.3).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
pub enum ChunkMethod {
    #[default]
    SampleBlock,
    Extents,
    Histogram,
    IndexFfs,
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
    /// Target rows to sample under `SampleBlock` (default 5,000,000 per design 7.3).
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

/// Choose ROWID vs. Index chunking according to design 7.2:
/// - Explicit `force_index_column` -> Index on that column
/// - IOT or view -> Index (choosing best PK/UK/indexed column)
/// - Normal heap table -> ROWID (unless method is `Histogram` or `IndexFfs`, which require an index column)
pub fn select_chunk_axis(
    meta: &TableMeta,
    method: ChunkMethod,
    force_index_column: Option<&str>,
) -> Result<ChunkAxis> {
    if let Some(col_name) = force_index_column {
        let col = meta.column(col_name).ok_or_else(|| {
            Error::InvalidInput(format!(
                "forced index column '{col_name}' not found on {}.{}",
                meta.owner, meta.table_name
            ))
        })?;
        let idx_name = find_index_leading_with(meta, &col.name).map(|i| i.name.clone());
        return Ok(ChunkAxis::Index {
            column: col.name.clone(),
            oracle_type: col.oracle_type.clone(),
            index_name: idx_name,
        });
    }

    let must_use_index = meta.is_iot
        || meta.is_view
        || matches!(method, ChunkMethod::Histogram | ChunkMethod::IndexFfs);
    if !must_use_index {
        return Ok(ChunkAxis::RowId);
    }

    if let Some((col, idx)) = choose_best_index_column(meta) {
        return Ok(ChunkAxis::Index {
            column: col.name.clone(),
            oracle_type: col.oracle_type.clone(),
            index_name: Some(idx.name.clone()),
        });
    }

    // Views have no indexes in *_INDEXES; fall back to PK/UK or first numeric/date column.
    if let Some(uk) = meta.preferred_unique_key()
        && let Some(first) = uk.first()
        && let Some(col) = meta.column(first)
    {
        return Ok(ChunkAxis::Index {
            column: col.name.clone(),
            oracle_type: col.oracle_type.clone(),
            index_name: None,
        });
    }

    if let Some(col) = meta
        .columns
        .iter()
        .find(|c| c.oracle_type.is_preferred_index_chunk_type())
        .or_else(|| meta.columns.first())
    {
        return Ok(ChunkAxis::Index {
            column: col.name.clone(),
            oracle_type: col.oracle_type.clone(),
            index_name: None,
        });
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

/// Convert sorted index boundaries into half-open `Split`s PLUS a `SplitPayload::Null` chunk.
pub fn build_index_splits(
    job_id: u64,
    table_label: &str,
    partition: Option<String>,
    column: &str,
    boundaries: &[OrderedKey],
    estimated_total_rows: Option<u64>,
    next_split_id: &mut u64,
) -> Result<Vec<Split>> {
    let chunks = from_samples(boundaries, true)?;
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
/// Partitioned tables are planned per partition (design 7.2); unpartitioned tables
/// are planned as a single unit.
pub fn plan_chunks(
    conn: &oracle::Connection,
    resolver: &DictResolver,
    meta: &TableMeta,
    req: &PlanRequest,
) -> Result<Vec<Split>> {
    let axis = select_chunk_axis(meta, req.method, req.force_index_column.as_deref())?;
    let mut next_id: u64 = 1;

    // Partitioned tables: plan each partition independently (design 7.2)
    if req.target_chunks.is_none() && meta.partitioned && !meta.partitions.is_empty() {
        let mut all_splits = Vec::new();
        for part in &meta.partitions {
            let part_splits = plan_single_unit(
                conn,
                resolver,
                meta,
                req,
                &axis,
                Some(part.name.as_str()),
                part.num_rows,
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
        &mut next_id,
    )
}

#[allow(clippy::too_many_arguments)]
fn plan_single_unit(
    conn: &oracle::Connection,
    resolver: &DictResolver,
    meta: &TableMeta,
    req: &PlanRequest,
    axis: &ChunkAxis,
    partition: Option<&str>,
    est_rows: Option<u64>,
    next_split_id: &mut u64,
) -> Result<Vec<Split>> {
    let target_chunks = req
        .target_chunks
        .unwrap_or_else(|| target_chunk_count(req.method, req.reader_count, req.oversplit_factor))
        .max(1);
    let part_owned = partition.map(str::to_string);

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
            let mut keys = match method {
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
                        Err(_) => {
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

            if keys.len() > 1 {
                keys.remove(0);
            } else {
                keys.clear();
            }
            keys.sort();
            keys.dedup();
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
    conn: &oracle::Connection,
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
}
