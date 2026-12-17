//! Cross-database SQL generation for Oracle and Apache Doris DQ checks.
//!
//! Generates matching canonical value expressions, 64-bit MD5 row hashes, UK-space
//! segmentation predicates built via [`dse_core::chunking::from_samples`], drill-down
//! row-fetch queries, `source_vs_raw_count`, `cdc_vs_log`, and pending-CDC-key queries.

use crate::normalize::{DqColumn, DqColumnType, NormOptions, StringTrimRule};
use crate::types::TableDqSpec;
use dse_core::chunking::{Chunk, from_samples};
use dse_core::meta_columns::{MetaColumn, MetaColumnNames};
use dse_core::{Error, Result};
use dse_source_oracle::config::quote_ident as quote_oracle_ident;

/// Validate and backtick-quote a Doris SQL identifier.
pub fn quote_doris_ident(ident: &str) -> Result<String> {
    if ident.is_empty() || ident.len() > 128 {
        return Err(Error::InvalidInput(format!(
            "invalid Doris identifier length: '{ident}'"
        )));
    }
    if ident.contains('\0') || ident.contains('`') {
        return Err(Error::InvalidInput(format!(
            "invalid Doris identifier: '{ident}'"
        )));
    }
    Ok(format!("`{ident}`"))
}

pub fn oracle_fqn(owner: &str, table: &str) -> Result<String> {
    Ok(format!(
        "{}.{}",
        quote_oracle_ident(owner)?,
        quote_oracle_ident(table)?
    ))
}

pub fn doris_fqn(db: &str, table: &str) -> Result<String> {
    Ok(format!(
        "{}.{}",
        quote_doris_ident(db)?,
        quote_doris_ident(table)?
    ))
}

fn oracle_sql_lit(s: &str) -> String {
    format!("'{}'", s.replace('\'', "''"))
}

fn decimal_oracle_fmt(precision: u8, scale: u8) -> String {
    let p = precision.max(1) as usize;
    let s = scale as usize;
    let int_digits = p.saturating_sub(s).max(1);
    let mut fmt = format!("FM{}0", "9".repeat(int_digits - 1));
    if s > 0 {
        fmt.push('.');
        fmt.push_str(&"0".repeat(s));
    }
    fmt
}

/// Oracle SQL expression yielding the canonical `"N"` or `"V<canon>"` string for one column.
pub fn oracle_col_field_sql(col: &DqColumn, opts: &NormOptions) -> Result<String> {
    let q = quote_oracle_ident(&col.name)?;
    let expr = match &col.col_type {
        DqColumnType::Integer => {
            format!("CASE WHEN {q} IS NULL THEN 'N' ELSE 'V' || TO_CHAR({q}, 'TM9') END")
        }
        DqColumnType::Decimal { precision, scale } => {
            if *scale == 0 {
                format!("CASE WHEN {q} IS NULL THEN 'N' ELSE 'V' || TO_CHAR({q}, 'TM9') END")
            } else {
                let fmt = decimal_oracle_fmt(*precision, *scale);
                format!(
                    "CASE WHEN {q} IS NULL THEN 'N' WHEN {q} = 0 THEN 'V' || TO_CHAR(0, '{fmt}') ELSE 'V' || TO_CHAR({q}, '{fmt}') END"
                )
            }
        }
        DqColumnType::Float => {
            let k = opts.float_scale;
            let fmt = decimal_oracle_fmt(38, k);
            format!(
                "CASE WHEN {q} IS NULL THEN 'N' WHEN {q} = 0 THEN 'V' || TO_CHAR(0, '{fmt}') ELSE 'V' || TO_CHAR(ROUND({q}, {k}), '{fmt}') END"
            )
        }
        DqColumnType::String { fixed_char } => {
            let inner = if *fixed_char {
                match opts.varchar_trim {
                    StringTrimRule::TrimBoth => format!("TRIM(BOTH ' ' FROM {q})"),
                    StringTrimRule::None | StringTrimRule::RightTrim => format!("RTRIM({q}, ' ')"),
                }
            } else {
                match opts.varchar_trim {
                    StringTrimRule::None => q.clone(),
                    StringTrimRule::RightTrim => format!("RTRIM({q}, ' ')"),
                    StringTrimRule::TrimBoth => format!("TRIM(BOTH ' ' FROM {q})"),
                }
            };
            format!("CASE WHEN {inner} IS NULL THEN 'N' ELSE 'V' || {inner} END")
        }
        DqColumnType::DateTimeUtc { frac } => {
            let is_utc = matches!(opts.source_timezone.trim(), "UTC" | "Etc/UTC");
            let utc_expr = if is_utc {
                if *frac == 0 {
                    q.clone()
                } else {
                    format!("CAST({q} AS TIMESTAMP(6))")
                }
            } else {
                let tz_lit = oracle_sql_lit(opts.source_timezone.trim());
                format!("SYS_EXTRACT_UTC(FROM_TZ(CAST({q} AS TIMESTAMP(6)), {tz_lit}))")
            };
            let fmt = if *frac == 0 {
                "YYYY-MM-DD HH24:MI:SS"
            } else {
                "YYYY-MM-DD HH24:MI:SS.FF6"
            };
            format!("CASE WHEN {q} IS NULL THEN 'N' ELSE 'V' || TO_CHAR({utc_expr}, '{fmt}') END")
        }
        DqColumnType::Bool => {
            format!("CASE WHEN {q} IS NULL THEN 'N' WHEN {q} = 0 THEN 'V0' ELSE 'V1' END")
        }
    };
    Ok(expr)
}

/// Doris SQL expression yielding the exact same canonical `"N"` or `"V<canon>"` string for one column.
pub fn doris_col_field_sql(col: &DqColumn, opts: &NormOptions) -> Result<String> {
    let q = quote_doris_ident(&col.name)?;
    let expr = match &col.col_type {
        DqColumnType::Integer => {
            format!("CASE WHEN {q} IS NULL THEN 'N' ELSE CONCAT('V', CAST({q} AS STRING)) END")
        }
        DqColumnType::Decimal { precision, scale } => {
            if *scale == 0 {
                format!(
                    "CASE WHEN {q} IS NULL THEN 'N' ELSE CONCAT('V', CAST(CAST({q} AS DECIMAL({precision}, 0)) AS STRING)) END"
                )
            } else {
                let zero_str = format!("0.{}", "0".repeat(*scale as usize));
                format!(
                    "CASE WHEN {q} IS NULL THEN 'N' WHEN {q} = 0 THEN 'V{zero_str}' ELSE CONCAT('V', CAST(CAST({q} AS DECIMAL({precision}, {scale})) AS STRING)) END"
                )
            }
        }
        DqColumnType::Float => {
            let k = opts.float_scale;
            let zero_str = if k == 0 {
                "0".to_string()
            } else {
                format!("0.{}", "0".repeat(k as usize))
            };
            format!(
                "CASE WHEN {q} IS NULL THEN 'N' WHEN {q} = 0 THEN 'V{zero_str}' ELSE CONCAT('V', CAST(CAST(ROUND({q}, {k}) AS DECIMAL(38, {k})) AS STRING)) END"
            )
        }
        DqColumnType::String { fixed_char } => {
            let inner = if *fixed_char {
                match opts.varchar_trim {
                    StringTrimRule::TrimBoth => format!("TRIM({q})"),
                    StringTrimRule::None | StringTrimRule::RightTrim => format!("RTRIM({q})"),
                }
            } else {
                match opts.varchar_trim {
                    StringTrimRule::None => q.clone(),
                    StringTrimRule::RightTrim => format!("RTRIM({q})"),
                    StringTrimRule::TrimBoth => format!("TRIM({q})"),
                }
            };
            if opts.empty_string_is_null {
                format!(
                    "CASE WHEN {inner} IS NULL OR {inner} = '' THEN 'N' ELSE CONCAT('V', {inner}) END"
                )
            } else {
                format!("CASE WHEN {inner} IS NULL THEN 'N' ELSE CONCAT('V', {inner}) END")
            }
        }
        DqColumnType::DateTimeUtc { frac } => {
            if *frac == 0 {
                format!(
                    "CASE WHEN {q} IS NULL THEN 'N' ELSE CONCAT('V', DATE_FORMAT({q}, '%Y-%m-%d %H:%i:%s')) END"
                )
            } else {
                format!(
                    "CASE WHEN {q} IS NULL THEN 'N' ELSE CONCAT('V', DATE_FORMAT({q}, '%Y-%m-%d %H:%i:%s'), '.', LPAD(CAST(MICROSECOND({q}) AS STRING), 6, '0')) END"
                )
            }
        }
        DqColumnType::Bool => {
            format!(
                "CASE WHEN {q} IS NULL THEN 'N' ELSE CONCAT('V', CAST(CAST({q} AS TINYINT) AS STRING)) END"
            )
        }
    };
    Ok(expr)
}

/// Oracle SQL row-payload expression joining canonical column tokens with `CHR(31)`.
pub fn oracle_payload_sql(cols: &[DqColumn], opts: &NormOptions) -> Result<String> {
    if cols.is_empty() {
        return Err(Error::InvalidInput(
            "at least one column is required for row payload".into(),
        ));
    }
    let parts: Result<Vec<String>> = cols.iter().map(|c| oracle_col_field_sql(c, opts)).collect();
    Ok(parts?.join(" || CHR(31) || "))
}

/// Doris SQL row-payload expression joining canonical column tokens with `CHAR(31)`.
pub fn doris_payload_sql(cols: &[DqColumn], opts: &NormOptions) -> Result<String> {
    if cols.is_empty() {
        return Err(Error::InvalidInput(
            "at least one column is required for row payload".into(),
        ));
    }
    let parts: Result<Vec<String>> = cols.iter().map(|c| doris_col_field_sql(c, opts)).collect();
    let p = parts?;
    if p.len() == 1 {
        Ok(p[0].clone())
    } else {
        Ok(format!("CONCAT({})", p.join(", CHAR(31), ")))
    }
}

/// Oracle SQL 64-bit MD5 prefix as exact `NUMBER`.
pub fn oracle_md5_u64_sql(payload_expr: &str) -> String {
    format!(
        "TO_NUMBER(SUBSTR(RAWTOHEX(STANDARD_HASH({payload_expr}, 'MD5')), 1, 16), 'XXXXXXXXXXXXXXXX')"
    )
}

/// Doris SQL 64-bit MD5 prefix as exact `LARGEINT`.
pub fn doris_md5_u64_sql(payload_expr: &str) -> String {
    format!("CAST(CONV(SUBSTR(MD5({payload_expr}), 1, 16), 16, 10) AS LARGEINT)")
}

/// Oracle SQL 32-bit MD5 prefix as exact `NUMBER` (for hash-bucket UK segmentation).
pub fn oracle_md5_u32_sql(payload_expr: &str) -> String {
    format!("TO_NUMBER(SUBSTR(RAWTOHEX(STANDARD_HASH({payload_expr}, 'MD5')), 1, 8), 'XXXXXXXX')")
}

/// Doris SQL 32-bit MD5 prefix as exact `BIGINT` (for hash-bucket UK segmentation).
pub fn doris_md5_u32_sql(payload_expr: &str) -> String {
    format!("CAST(CONV(SUBSTR(MD5({payload_expr}), 1, 8), 16, 10) AS BIGINT)")
}

/// UK segmentation plan backed by [`dse_core::chunking::Chunk`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SegmentPlan {
    /// Single integer UK column split into half-open ranges via `dse_core::chunking::from_samples`
    /// (boundaries can come from `dse-source-oracle`'s `sample_block` / `index_ffs` NTILE planner).
    NumericRange {
        column: String,
        chunks: Vec<Chunk<i64>>,
    },
    /// Composite or non-integer UK split across 32-bit MD5 hash space via `dse_core::chunking::from_samples`.
    HashBuckets { chunks: Vec<Chunk<u64>> },
}

impl SegmentPlan {
    /// Build a numeric-range segmentation from sorted sample boundaries using `dse_core::chunking::from_samples`.
    pub fn numeric_from_samples(column: impl Into<String>, sorted_bounds: &[i64]) -> Result<Self> {
        let chunks = from_samples(sorted_bounds, false)?;
        Ok(Self::NumericRange {
            column: column.into(),
            chunks,
        })
    }

    /// Build uniform hash-space segments over `[0, 2^32)` using `dse_core::chunking::from_samples`.
    pub fn hash_buckets(num_segments: usize) -> Result<Self> {
        let n = num_segments.max(1);
        let span: u64 = 1u64 << 32;
        let bounds: Vec<u64> = (1..n).map(|i| (span * (i as u64)) / (n as u64)).collect();
        let chunks = from_samples(&bounds, false)?;
        Ok(Self::HashBuckets { chunks })
    }

    pub fn num_segments(&self) -> usize {
        match self {
            Self::NumericRange { chunks, .. } => chunks.len(),
            Self::HashBuckets { chunks } => chunks.len(),
        }
    }

    /// SQL `CASE` expression mapping any row to its `0..num_segments()` segment index.
    pub fn oracle_segment_id_sql(&self, spec: &TableDqSpec) -> Result<String> {
        match self {
            Self::NumericRange { column, chunks } => {
                let q = quote_oracle_ident(column)?;
                Ok(case_expr_i64(&q, chunks))
            }
            Self::HashBuckets { chunks } => {
                let uk_payload = oracle_payload_sql(&spec.uk_columns, &spec.norm_opts)?;
                let key_hash = oracle_md5_u32_sql(&uk_payload);
                Ok(case_expr_u64(&key_hash, chunks))
            }
        }
    }

    pub fn doris_segment_id_sql(&self, spec: &TableDqSpec) -> Result<String> {
        match self {
            Self::NumericRange { column, chunks } => {
                let q = quote_doris_ident(column)?;
                Ok(case_expr_i64(&q, chunks))
            }
            Self::HashBuckets { chunks } => {
                let uk_payload = doris_payload_sql(&spec.uk_columns, &spec.norm_opts)?;
                let key_hash = doris_md5_u32_sql(&uk_payload);
                Ok(case_expr_u64(&key_hash, chunks))
            }
        }
    }

    /// SQL `WHERE` predicate selecting ONLY rows belonging to `segment_id` (for drill-down).
    pub fn oracle_segment_where_sql(
        &self,
        spec: &TableDqSpec,
        segment_id: usize,
    ) -> Result<String> {
        match self {
            Self::NumericRange { column, chunks } => {
                let chunk = chunks.get(segment_id).ok_or_else(|| {
                    Error::InvalidInput(format!("invalid segment_id {segment_id}"))
                })?;
                let q = quote_oracle_ident(column)?;
                Ok(chunk_where_i64(&q, chunk))
            }
            Self::HashBuckets { chunks } => {
                let chunk = chunks.get(segment_id).ok_or_else(|| {
                    Error::InvalidInput(format!("invalid segment_id {segment_id}"))
                })?;
                let uk_payload = oracle_payload_sql(&spec.uk_columns, &spec.norm_opts)?;
                let key_hash = oracle_md5_u32_sql(&uk_payload);
                Ok(chunk_where_u64(&key_hash, chunk))
            }
        }
    }

    pub fn doris_segment_where_sql(&self, spec: &TableDqSpec, segment_id: usize) -> Result<String> {
        match self {
            Self::NumericRange { column, chunks } => {
                let chunk = chunks.get(segment_id).ok_or_else(|| {
                    Error::InvalidInput(format!("invalid segment_id {segment_id}"))
                })?;
                let q = quote_doris_ident(column)?;
                Ok(chunk_where_i64(&q, chunk))
            }
            Self::HashBuckets { chunks } => {
                let chunk = chunks.get(segment_id).ok_or_else(|| {
                    Error::InvalidInput(format!("invalid segment_id {segment_id}"))
                })?;
                let uk_payload = doris_payload_sql(&spec.uk_columns, &spec.norm_opts)?;
                let key_hash = doris_md5_u32_sql(&uk_payload);
                Ok(chunk_where_u64(&key_hash, chunk))
            }
        }
    }
}

fn case_expr_i64(expr: &str, chunks: &[Chunk<i64>]) -> String {
    if chunks.len() <= 1 {
        return "0".to_string();
    }
    let mut s = String::from("CASE");
    for (idx, chunk) in chunks.iter().enumerate() {
        if let Chunk::Range { upper: Some(u), .. } = chunk {
            s.push_str(&format!(" WHEN {expr} < {u} THEN {idx}"));
        }
    }
    s.push_str(&format!(" ELSE {} END", chunks.len() - 1));
    s
}

fn case_expr_u64(expr: &str, chunks: &[Chunk<u64>]) -> String {
    if chunks.len() <= 1 {
        return "0".to_string();
    }
    let mut s = String::from("CASE");
    for (idx, chunk) in chunks.iter().enumerate() {
        if let Chunk::Range { upper: Some(u), .. } = chunk {
            s.push_str(&format!(" WHEN {expr} < {u} THEN {idx}"));
        }
    }
    s.push_str(&format!(" ELSE {} END", chunks.len() - 1));
    s
}

fn chunk_where_i64(expr: &str, chunk: &Chunk<i64>) -> String {
    match chunk {
        Chunk::Range {
            lower: None,
            upper: None,
        } => "1 = 1".to_string(),
        Chunk::Range {
            lower: None,
            upper: Some(u),
        } => format!("{expr} < {u}"),
        Chunk::Range {
            lower: Some(l),
            upper: None,
        } => format!("{expr} >= {l}"),
        Chunk::Range {
            lower: Some(l),
            upper: Some(u),
        } => format!("{expr} >= {l} AND {expr} < {u}"),
        Chunk::Null => format!("{expr} IS NULL"),
    }
}

fn chunk_where_u64(expr: &str, chunk: &Chunk<u64>) -> String {
    match chunk {
        Chunk::Range {
            lower: None,
            upper: None,
        } => "1 = 1".to_string(),
        Chunk::Range {
            lower: None,
            upper: Some(u),
        } => format!("{expr} < {u}"),
        Chunk::Range {
            lower: Some(l),
            upper: None,
        } => format!("{expr} >= {l}"),
        Chunk::Range {
            lower: Some(l),
            upper: Some(u),
        } => format!("{expr} >= {l} AND {expr} < {u}"),
        Chunk::Null => format!("{expr} IS NULL"),
    }
}

/// Oracle `source_vs_raw_count` query.
pub fn oracle_count_sql(spec: &TableDqSpec) -> Result<String> {
    let fqn = oracle_fqn(&spec.oracle_owner, &spec.oracle_table)?;
    Ok(format!("SELECT COUNT(*) FROM {fqn}"))
}

/// Doris `source_vs_raw_count` query (live rows only: `is_deleted = 0`).
pub fn doris_raw_count_sql(spec: &TableDqSpec) -> Result<String> {
    let fqn = doris_fqn(&spec.doris_raw_db, &spec.doris_raw_table)?;
    let is_del = quote_doris_ident(spec.meta_columns.name(MetaColumn::IsDeleted))?;
    Ok(format!("SELECT COUNT(*) FROM {fqn} WHERE {is_del} = 0"))
}

/// Doris `MAX(serial_id)` query using [`MetaColumnNames`].
pub fn doris_max_serial_sql(db: &str, table: &str, meta: &MetaColumnNames) -> Result<String> {
    let fqn = doris_fqn(db, table)?;
    let sid = quote_doris_ident(meta.name(MetaColumn::SerialId))?;
    Ok(format!("SELECT MAX({sid}) FROM {fqn}"))
}

/// Oracle per-segment `(seg_id, row_count, hash_sum_text)` fingerprint query.
pub fn oracle_segment_fingerprints_sql(spec: &TableDqSpec, plan: &SegmentPlan) -> Result<String> {
    let fqn = oracle_fqn(&spec.oracle_owner, &spec.oracle_table)?;
    let all_cols = spec.all_columns();
    let payload = oracle_payload_sql(&all_cols, &spec.norm_opts)?;
    let row_hash = oracle_md5_u64_sql(&payload);
    let seg_expr = plan.oracle_segment_id_sql(spec)?;
    Ok(format!(
        "SELECT seg_id, COUNT(*) AS row_cnt, \
         TO_CHAR(NVL(SUM(row_hash), 0), 'FM99999999999999999999999999999999999990') AS hash_sum \
         FROM (SELECT ({seg_expr}) AS seg_id, ({row_hash}) AS row_hash FROM {fqn}) t \
         GROUP BY seg_id ORDER BY seg_id"
    ))
}

/// Doris per-segment `(seg_id, row_count, hash_sum_text)` fingerprint query (`is_deleted = 0`).
pub fn doris_segment_fingerprints_sql(spec: &TableDqSpec, plan: &SegmentPlan) -> Result<String> {
    let fqn = doris_fqn(&spec.doris_raw_db, &spec.doris_raw_table)?;
    let all_cols = spec.all_columns();
    let payload = doris_payload_sql(&all_cols, &spec.norm_opts)?;
    let row_hash = doris_md5_u64_sql(&payload);
    let seg_expr = plan.doris_segment_id_sql(spec)?;
    let is_del = quote_doris_ident(spec.meta_columns.name(MetaColumn::IsDeleted))?;
    Ok(format!(
        "SELECT seg_id, COUNT(*) AS row_cnt, CAST(COALESCE(SUM(row_hash), 0) AS STRING) AS hash_sum \
         FROM (SELECT ({seg_expr}) AS seg_id, ({row_hash}) AS row_hash FROM {fqn} WHERE {is_del} = 0) t \
         GROUP BY seg_id ORDER BY seg_id"
    ))
}

/// Oracle segment drill-down query selecting canonical field strings for every column in `all_columns()`.
pub fn oracle_fetch_segment_sql(
    spec: &TableDqSpec,
    plan: &SegmentPlan,
    segment_id: usize,
) -> Result<String> {
    let fqn = oracle_fqn(&spec.oracle_owner, &spec.oracle_table)?;
    let all_cols = spec.all_columns();
    let select_list: Result<Vec<String>> = all_cols
        .iter()
        .map(|c| oracle_col_field_sql(c, &spec.norm_opts))
        .collect();
    let where_pred = plan.oracle_segment_where_sql(spec, segment_id)?;
    Ok(format!(
        "SELECT {} FROM {fqn} WHERE {where_pred}",
        select_list?.join(", ")
    ))
}

/// Doris segment drill-down query selecting canonical field strings (`is_deleted = 0`).
pub fn doris_fetch_segment_sql(
    spec: &TableDqSpec,
    plan: &SegmentPlan,
    segment_id: usize,
) -> Result<String> {
    let fqn = doris_fqn(&spec.doris_raw_db, &spec.doris_raw_table)?;
    let all_cols = spec.all_columns();
    let select_list: Result<Vec<String>> = all_cols
        .iter()
        .map(|c| doris_col_field_sql(c, &spec.norm_opts))
        .collect();
    let where_pred = plan.doris_segment_where_sql(spec, segment_id)?;
    let is_del = quote_doris_ident(spec.meta_columns.name(MetaColumn::IsDeleted))?;
    Ok(format!(
        "SELECT {} FROM {fqn} WHERE {is_del} = 0 AND ({where_pred})",
        select_list?.join(", ")
    ))
}

/// Oracle `cdc_vs_log` bucketed `COUNT(DISTINCT SERIAL_ID || '|' || OP_TYPE)` query.
pub fn oracle_cdc_buckets_sql(
    owner: &str,
    cdc_table: &str,
    bucket_size: i64,
    from_serial: i64,
    to_serial: i64,
) -> Result<String> {
    let fqn = oracle_fqn(owner, cdc_table)?;
    let bsize = bucket_size.max(1);
    Ok(format!(
        "SELECT FLOOR(\"SERIAL_ID\" / {bsize}) AS bucket_id, \
         \"OP_TYPE\" AS op_type, \
         COUNT(DISTINCT TO_CHAR(\"SERIAL_ID\") || '|' || \"OP_TYPE\") AS distinct_cnt \
         FROM {fqn} \
         WHERE \"SERIAL_ID\" BETWEEN {from_serial} AND {to_serial} \
         GROUP BY FLOOR(\"SERIAL_ID\" / {bsize}), \"OP_TYPE\" \
         ORDER BY bucket_id, op_type"
    ))
}

/// Doris `cdc_vs_log` bucketed `COUNT(DISTINCT CONCAT(serial_id, '|', op))` query.
/// Uses `COUNT(DISTINCT ...)` because the `log` layer is at-least-once and allows duplicates.
pub fn doris_log_buckets_sql(
    log_db: &str,
    log_table: &str,
    bucket_size: i64,
    from_serial: i64,
    to_serial: i64,
    meta: &MetaColumnNames,
) -> Result<String> {
    let fqn = doris_fqn(log_db, log_table)?;
    let bsize = bucket_size.max(1);
    let sid = quote_doris_ident(meta.name(MetaColumn::SerialId))?;
    let op = quote_doris_ident(meta.name(MetaColumn::Op))?;
    Ok(format!(
        "SELECT CAST(FLOOR({sid} / {bsize}) AS BIGINT) AS bucket_id, \
         {op} AS op_type, \
         COUNT(DISTINCT CONCAT(CAST({sid} AS STRING), '|', {op})) AS distinct_cnt \
         FROM {fqn} \
         WHERE {sid} BETWEEN {from_serial} AND {to_serial} \
         GROUP BY CAST(FLOOR({sid} / {bsize}) AS BIGINT), {op} \
         ORDER BY bucket_id, op_type"
    ))
}

/// Query Oracle CDC table for distinct canonical UK tuples touched in the unapplied range
/// (`SERIAL_ID > applied_hw` or `SERIAL_ID IN (open_holes)`), used for lag classification.
pub fn oracle_pending_cdc_keys_sql(
    spec: &TableDqSpec,
    applied_hw: Option<i64>,
    open_holes: &[i64],
) -> Result<Option<String>> {
    let Some(cdc_table) = spec.oracle_cdc_table.as_deref() else {
        return Ok(None);
    };
    let mut preds = Vec::new();
    if let Some(hw) = applied_hw {
        preds.push(format!("\"SERIAL_ID\" > {hw}"));
    }
    if !open_holes.is_empty() {
        let list = open_holes
            .iter()
            .map(i64::to_string)
            .collect::<Vec<_>>()
            .join(", ");
        preds.push(format!("\"SERIAL_ID\" IN ({list})"));
    }
    if preds.is_empty() {
        return Ok(None);
    }
    let fqn = oracle_fqn(&spec.oracle_owner, cdc_table)?;
    let select_uk: Result<Vec<String>> = spec
        .uk_columns
        .iter()
        .map(|c| oracle_col_field_sql(c, &spec.norm_opts))
        .collect();
    Ok(Some(format!(
        "SELECT DISTINCT {} FROM {fqn} WHERE {}",
        select_uk?.join(", "),
        preds.join(" OR ")
    )))
}

/// Query Oracle CDC table for the number of unapplied events (`SERIAL_ID > applied_hw` or in `open_holes`),
/// used as an upper bound on row-count delta for `source_vs_raw_count` lag classification.
pub fn oracle_pending_cdc_count_sql(
    owner: &str,
    cdc_table: &str,
    applied_hw: Option<i64>,
    open_holes: &[i64],
) -> Result<Option<String>> {
    let mut preds = Vec::new();
    if let Some(hw) = applied_hw {
        preds.push(format!("\"SERIAL_ID\" > {hw}"));
    }
    if !open_holes.is_empty() {
        let list = open_holes
            .iter()
            .map(i64::to_string)
            .collect::<Vec<_>>()
            .join(", ");
        preds.push(format!("\"SERIAL_ID\" IN ({list})"));
    }
    if preds.is_empty() {
        return Ok(None);
    }
    let fqn = oracle_fqn(owner, cdc_table)?;
    Ok(Some(format!(
        "SELECT COUNT(*) FROM {fqn} WHERE {}",
        preds.join(" OR ")
    )))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn sample_spec() -> TableDqSpec {
        TableDqSpec {
            sync_table_id: Some(1),
            table_name: "mfg__lot_hist".into(),
            oracle_owner: "MFGA".into(),
            oracle_table: "LOT_HIST".into(),
            oracle_cdc_table: Some("LOT_HIST_CDC".into()),
            doris_raw_db: "raw".into(),
            doris_raw_table: "mfg__lot_hist".into(),
            doris_log_db: Some("log".into()),
            doris_log_table: Some("mfg__lot_hist".into()),
            uk_columns: vec![
                DqColumn::new("LOT_ID", DqColumnType::String { fixed_char: false }, false),
                DqColumn::new("SEQ_NO", DqColumnType::Integer, false),
            ],
            value_columns: vec![
                DqColumn::new(
                    "QTY",
                    DqColumnType::Decimal {
                        precision: 18,
                        scale: 4,
                    },
                    true,
                ),
                DqColumn::new("UPDATED_AT", DqColumnType::DateTimeUtc { frac: 6 }, true),
            ],
            segment_count: 4,
            max_diff_keys: 100,
            cdc_bucket_size: 10_000,
            cdc_window: None,
            norm_opts: NormOptions {
                source_timezone: "Asia/Taipei".into(),
                ..NormOptions::default()
            },
            meta_columns: MetaColumnNames::defaults(),
        }
    }

    #[test]
    fn generates_matching_oracle_and_doris_segment_fingerprint_sql() {
        let spec = sample_spec();
        let plan = SegmentPlan::hash_buckets(4).unwrap();
        assert_eq!(plan.num_segments(), 4);

        let ora = oracle_segment_fingerprints_sql(&spec, &plan).unwrap();
        assert!(ora.contains("STANDARD_HASH("));
        assert!(ora.contains("SYS_EXTRACT_UTC(FROM_TZ("));
        assert!(ora.contains("FM99999999999990.0000"));
        assert!(ora.contains("GROUP BY seg_id"));

        let dor = doris_segment_fingerprints_sql(&spec, &plan).unwrap();
        assert!(dor.contains("MD5("));
        assert!(dor.contains("WHERE `__is_deleted` = 0"));
        assert!(dor.contains("DECIMAL(18, 4)"));
        assert!(dor.contains("MICROSECOND("));
    }

    #[test]
    fn numeric_range_plan_uses_dse_core_half_open_chunks() {
        let plan = SegmentPlan::numeric_from_samples("ID", &[100, 200, 300]).unwrap();
        assert_eq!(plan.num_segments(), 4);
        let spec = sample_spec();
        assert_eq!(
            plan.oracle_segment_where_sql(&spec, 0).unwrap(),
            "\"ID\" < 100"
        );
        assert_eq!(
            plan.oracle_segment_where_sql(&spec, 1).unwrap(),
            "\"ID\" >= 100 AND \"ID\" < 200"
        );
        assert_eq!(
            plan.doris_segment_where_sql(&spec, 3).unwrap(),
            "`ID` >= 300"
        );
    }

    #[test]
    fn cdc_vs_log_sql_uses_count_distinct_per_bucket_and_op_type() {
        let ora = oracle_cdc_buckets_sql("MFGA", "LOT_HIST_CDC", 10_000, 1, 50_000).unwrap();
        assert!(ora.contains("COUNT(DISTINCT TO_CHAR(\"SERIAL_ID\") || '|' || \"OP_TYPE\")"));
        assert!(ora.contains("FLOOR(\"SERIAL_ID\" / 10000)"));

        let dor = doris_log_buckets_sql(
            "log",
            "mfg__lot_hist",
            10_000,
            1,
            50_000,
            &MetaColumnNames::defaults(),
        )
        .unwrap();
        assert!(dor.contains("COUNT(DISTINCT CONCAT(CAST(`__serial_id` AS STRING), '|', `__op`))"));
        assert!(dor.contains("FLOOR(`__serial_id` / 10000)"));
    }

    #[test]
    fn doris_queries_use_non_default_meta_column_names() {
        let custom = MetaColumnNames::with_overrides([
            (MetaColumn::IsDeleted, "dse_deleted"),
            (MetaColumn::SerialId, "dse_sid"),
            (MetaColumn::Op, "dse_op"),
        ])
        .unwrap();
        let mut spec = sample_spec();
        spec.meta_columns = custom.clone();
        let plan = SegmentPlan::hash_buckets(4).unwrap();

        let cnt = doris_raw_count_sql(&spec).unwrap();
        assert!(cnt.contains("WHERE `dse_deleted` = 0"));
        assert!(!cnt.contains("__is_deleted"));

        let fp = doris_segment_fingerprints_sql(&spec, &plan).unwrap();
        assert!(fp.contains("WHERE `dse_deleted` = 0"));
        assert!(!fp.contains("__is_deleted"));

        let fetch = doris_fetch_segment_sql(&spec, &plan, 0).unwrap();
        assert!(fetch.contains("WHERE `dse_deleted` = 0 AND"));
        assert!(!fetch.contains("__is_deleted"));

        let max_s = doris_max_serial_sql("raw", "mfg__lot_hist", &custom).unwrap();
        assert_eq!(max_s, "SELECT MAX(`dse_sid`) FROM `raw`.`mfg__lot_hist`");
        assert!(!max_s.contains("__serial_id"));

        let log = doris_log_buckets_sql("log", "mfg__lot_hist", 5_000, 1, 10_000, &custom).unwrap();
        assert!(log.contains("FLOOR(`dse_sid` / 5000)"));
        assert!(log.contains("`dse_op` AS op_type"));
        assert!(log.contains("COUNT(DISTINCT CONCAT(CAST(`dse_sid` AS STRING), '|', `dse_op`))"));
        assert!(!log.contains("__serial_id"));
        assert!(!log.contains("__op"));
    }
}
