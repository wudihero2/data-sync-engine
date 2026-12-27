//! Cross-database SQL generation for Oracle and Apache Doris DQ checks.
//!
//! Generates matching canonical value expressions, 64-bit MD5 row hashes, UK-space
//! segmentation predicates built via [`dse_core::chunking::from_samples`], drill-down
//! row-fetch queries, `source_vs_raw_count`, `cdc_vs_log`, and pending-CDC-key queries.

use crate::normalize::{DqColumn, DqColumnType, NormOptions, StringTrimRule};
use crate::types::TableDqSpec;
use dse_core::chunking::{Chunk, from_samples};
use dse_core::meta_columns::{MetaColumn, MetaColumnNames};
use dse_core::sql_literal::string_literal;
use dse_core::{Error, Result};
use dse_source_oracle::config::quote_ident as quote_oracle_ident;
use dse_source_oracle::sql::{IN_BIND_BUCKETS, SqlQuery, padded_batches, placeholders};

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
    oracle_col_field(col, opts, None)
}

fn oracle_col_field(col: &DqColumn, opts: &NormOptions, lob: Option<OracleHash>) -> Result<String> {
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
        DqColumnType::String { fixed_char } | DqColumnType::NationalString { fixed_char } => {
            let national = matches!(col.col_type, DqColumnType::NationalString { .. });
            let prefix = if national { "N" } else { "" };
            let pad = format!("{prefix}' '");
            let inner = match opts.varchar_trim {
                StringTrimRule::TrimBoth => format!("TRIM(BOTH {pad} FROM {q})"),
                StringTrimRule::RightTrim => format!("RTRIM({q}, {pad})"),
                StringTrimRule::None if *fixed_char => format!("RTRIM({q}, {pad})"),
                StringTrimRule::None => q.clone(),
            };
            if lob == Some(OracleHash::Utf8Wide) {
                return Ok(format!(
                    "CASE WHEN {inner} IS NULL THEN TO_CLOB('N') ELSE TO_CLOB('V') || TO_CLOB({inner}) END"
                ));
            }
            if lob == Some(OracleHash::LegacyWide) {
                return Ok(format!(
                    "CASE WHEN {inner} IS NULL THEN TO_NCLOB(N'N') ELSE TO_NCLOB(N'V') || TO_NCLOB({inner}) END"
                ));
            }
            format!("CASE WHEN {inner} IS NULL THEN {prefix}'N' ELSE {prefix}'V' || {inner} END")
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
        DqColumnType::ZonedDateTimeUtc { frac, local_tz } => {
            // Match `dse_source_oracle::sql::select_item`: extract UTC directly on Oracle
            // instead of stripping the stored offset with `CAST(col AS TIMESTAMP)` + `FROM_TZ`.
            // `TIMESTAMP WITH LOCAL TIME ZONE` is cast to `TIMESTAMP(p) WITH TIME ZONE` first
            // because `SYS_EXTRACT_UTC` only accepts `TIMESTAMP WITH TIME ZONE`.
            let utc_expr = if *local_tz {
                format!("SYS_EXTRACT_UTC(CAST({q} AS TIMESTAMP(6) WITH TIME ZONE))")
            } else {
                format!("SYS_EXTRACT_UTC({q})")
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
    Ok(match lob {
        Some(OracleHash::Utf8Wide) => format!("TO_CLOB({expr})"),
        Some(OracleHash::LegacyWide) => format!("TO_NCLOB({expr})"),
        _ => expr,
    })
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
                let zero_lit = string_literal(&format!("V{zero_str}"));
                format!(
                    "CASE WHEN {q} IS NULL THEN 'N' WHEN {q} = 0 THEN {zero_lit} ELSE CONCAT('V', CAST(CAST({q} AS DECIMAL({precision}, {scale})) AS STRING)) END"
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
            let zero_lit = string_literal(&format!("V{zero_str}"));
            format!(
                "CASE WHEN {q} IS NULL THEN 'N' WHEN {q} = 0 THEN {zero_lit} ELSE CONCAT('V', CAST(CAST(ROUND({q}, {k}) AS DECIMAL(38, {k})) AS STRING)) END"
            )
        }
        DqColumnType::String { fixed_char } | DqColumnType::NationalString { fixed_char } => {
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
        DqColumnType::DateTimeUtc { frac } | DqColumnType::ZonedDateTimeUtc { frac, .. } => {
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

#[derive(Clone, Copy, PartialEq, Eq)]
pub enum OracleHash {
    Utf8,
    Legacy,
    Utf8Wide,
    LegacyWide,
}

impl OracleHash {
    pub(crate) fn prefix(self) -> &'static str {
        match self {
            Self::Utf8 | Self::Legacy | Self::Utf8Wide => "",
            Self::LegacyWide => ORACLE_UTF8_MD5,
        }
    }
}

/// Oracle SQL payload in a single character set, with a LOB on the overflow path.
pub fn oracle_payload_sql(
    cols: &[DqColumn],
    opts: &NormOptions,
    mode: OracleHash,
) -> Result<String> {
    if cols.is_empty() {
        return Err(Error::InvalidInput(
            "at least one column is required for row payload".into(),
        ));
    }
    let national = mode == OracleHash::Legacy
        && cols
            .iter()
            .any(|c| matches!(c.col_type, DqColumnType::NationalString { .. }));
    let parts = cols
        .iter()
        .map(|c| {
            let mut field = oracle_col_field(c, opts, Some(mode))?;
            let national_column = matches!(c.col_type, DqColumnType::NationalString { .. });
            if national_column || matches!(c.col_type, DqColumnType::String { .. }) {
                let national_field = mode == OracleHash::LegacyWide
                    || (national_column && mode != OracleHash::Utf8Wide);
                field = if national_field {
                    format!("REPLACE({field}, NCHR(31), NCHR(31) || NCHR(31))")
                } else {
                    format!("REPLACE({field}, CHR(31), CHR(31) || CHR(31))")
                };
            }
            Ok(match mode {
                OracleHash::Utf8 if national_column => format!("TO_CHAR({field})"),
                OracleHash::Legacy if national && !national_column => format!("TO_NCHAR({field})"),
                _ => field,
            })
        })
        .collect::<Result<Vec<_>>>()?;
    let separator = match mode {
        OracleHash::Legacy if national => " || NCHR(31) || ",
        OracleHash::LegacyWide => " || TO_NCLOB(NCHR(31)) || ",
        _ => " || CHR(31) || ",
    };
    Ok(parts.join(separator))
}

/// Doris SQL row-payload expression joining canonical column tokens with `CHAR(31)`.
pub fn doris_payload_sql(cols: &[DqColumn], opts: &NormOptions) -> Result<String> {
    if cols.is_empty() {
        return Err(Error::InvalidInput(
            "at least one column is required for row payload".into(),
        ));
    }
    let parts: Result<Vec<String>> = cols
        .iter()
        .map(|c| {
            let field = doris_col_field_sql(c, opts)?;
            if matches!(
                c.col_type,
                DqColumnType::String { .. } | DqColumnType::NationalString { .. }
            ) {
                Ok(format!(
                    "REPLACE({field}, CHAR(31), CONCAT(CHAR(31), CHAR(31)))"
                ))
            } else {
                Ok(field)
            }
        })
        .collect();
    let p = parts?;
    if p.len() == 1 {
        Ok(p[0].clone())
    } else {
        Ok(format!("CONCAT({})", p.join(", CHAR(31), ")))
    }
}

// SQL RAW is limited to 2000 bytes under MAX_STRING_SIZE=STANDARD. Bind the
// PL/SQL RAW to STANDARD_HASH inside the function so only the 16-byte digest
// crosses back into the outer SQL. Over-limit payloads raise a conversion error.
pub(crate) const ORACLE_UTF8_MD5: &str = "WITH FUNCTION dse_utf8_md5(p NCLOB) RETURN RAW IS
    PRAGMA UDF;
    utf8 RAW(32767);
    digest RAW(16);
BEGIN
    utf8 := UTL_I18N.STRING_TO_RAW(p, 'AL32UTF8');
    SELECT STANDARD_HASH(utf8, 'MD5') INTO digest FROM dual;
    RETURN digest;
END;
";

pub(crate) fn oracle_digest_sql(
    cols: &[DqColumn],
    opts: &NormOptions,
    mode: OracleHash,
) -> Result<String> {
    let payload = oracle_payload_sql(cols, opts, mode)?;
    let text = cols.iter().any(|c| {
        matches!(
            c.col_type,
            DqColumnType::String { .. } | DqColumnType::NationalString { .. }
        )
    });
    Ok(match mode {
        OracleHash::Legacy if text => {
            format!("STANDARD_HASH(UTL_I18N.STRING_TO_RAW({payload}, 'AL32UTF8'), 'MD5')")
        }
        OracleHash::Utf8 | OracleHash::Legacy => format!("STANDARD_HASH({payload}, 'MD5')"),
        // STANDARD_HASH rejects LOBs. SQL/JSON can return the unescaped scalar
        // past the normal SQL VARCHAR2 ceiling. ERROR ON ERROR rejects overflow.
        OracleHash::Utf8Wide => format!(
            "STANDARD_HASH(JSON_VALUE(JSON_ARRAY({payload} RETURNING CLOB), '$[0]' \
             RETURNING VARCHAR2(32767) ERROR ON ERROR), 'MD5')"
        ),
        OracleHash::LegacyWide => format!("dse_utf8_md5({payload})"),
    })
}

/// Oracle SQL 64-bit MD5 prefix as exact `NUMBER`.
pub fn oracle_md5_u64_sql(digest: &str) -> String {
    format!("TO_NUMBER(SUBSTR(RAWTOHEX({digest}), 1, 16), 'XXXXXXXXXXXXXXXX')")
}

/// Doris SQL 64-bit MD5 prefix as exact `LARGEINT`.
pub fn doris_md5_u64_sql(payload_expr: &str) -> String {
    format!("CAST(CONV(SUBSTR(MD5({payload_expr}), 1, 16), 16, 10) AS LARGEINT)")
}

/// Oracle SQL 32-bit MD5 prefix as exact `NUMBER` (for hash-bucket UK segmentation).
pub fn oracle_md5_u32_sql(digest: &str) -> String {
    format!("TO_NUMBER(SUBSTR(RAWTOHEX({digest}), 1, 8), 'XXXXXXXX')")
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

    fn oracle_segment_key(&self, spec: &TableDqSpec, mode: OracleHash) -> Result<String> {
        match self {
            Self::NumericRange { column, .. } => quote_oracle_ident(column),
            Self::HashBuckets { .. } => Ok(oracle_md5_u32_sql(&oracle_digest_sql(
                &spec.uk_columns,
                &spec.norm_opts,
                mode,
            )?)),
        }
    }

    fn oracle_upper_bounds(&self) -> Result<Vec<i64>> {
        fn bounds<T: Copy + TryInto<i64>>(chunks: &[Chunk<T>]) -> Result<Vec<i64>> {
            chunks
                .iter()
                .filter_map(|chunk| match chunk {
                    Chunk::Range { upper: Some(v), .. } => {
                        Some((*v).try_into().map_err(|_| Error::Overflow))
                    }
                    _ => None,
                })
                .collect()
        }
        match self {
            Self::NumericRange { chunks, .. } => bounds(chunks),
            Self::HashBuckets { chunks } => bounds(chunks),
        }
    }

    /// Doris segmentation key expression (the quoted UK column, or the 32-bit UK MD5 prefix).
    fn doris_segment_key(&self, spec: &TableDqSpec) -> Result<String> {
        match self {
            Self::NumericRange { column, .. } => quote_doris_ident(column),
            Self::HashBuckets { .. } => Ok(doris_md5_u32_sql(&doris_payload_sql(
                &spec.uk_columns,
                &spec.norm_opts,
            )?)),
        }
    }

    /// `CASE` expression mapping the already-computed alias `seg_key` to a segment ID, so the
    /// (possibly MD5-based) key is evaluated once per row instead of once per `WHEN`.
    fn doris_segment_id_from_key_sql(&self) -> String {
        match self {
            Self::NumericRange { chunks, .. } => case_expr_i64("seg_key", chunks),
            Self::HashBuckets { chunks } => case_expr_u64("seg_key", chunks),
        }
    }

    /// SQL `WHERE` predicate selecting ONLY rows belonging to `segment_id` (for drill-down).
    pub fn oracle_segment_where_sql(
        &self,
        spec: &TableDqSpec,
        segment_id: usize,
        mode: OracleHash,
    ) -> Result<SqlQuery<i64>> {
        fn bound_chunk<T: Copy + TryInto<i64>>(
            expr: &str,
            chunk: &Chunk<T>,
            include_null_in_open_upper: bool,
        ) -> Result<SqlQuery<i64>> {
            let mut binds = Vec::new();
            let mut predicates = Vec::new();
            match chunk {
                Chunk::Null => predicates.push(format!("{expr} IS NULL")),
                Chunk::Range {
                    lower: Some(lo),
                    upper: None,
                } if include_null_in_open_upper => {
                    // Numeric fingerprint `CASE WHEN seg_key < :u THEN ... ELSE last END`
                    // routes NULL keys into the final segment; include NULL in drill-down
                    // so fingerprints and drill-down agree (Audit #1 M3).
                    binds.push((*lo).try_into().map_err(|_| Error::Overflow)?);
                    predicates.push(format!("({expr} >= :1 OR {expr} IS NULL)"));
                }
                Chunk::Range { lower, upper } => {
                    for (value, op) in [(lower, ">="), (upper, "<")] {
                        if let Some(v) = value {
                            binds.push((*v).try_into().map_err(|_| Error::Overflow)?);
                            predicates.push(format!("{expr} {op} :{}", binds.len()));
                        }
                    }
                }
            }
            if predicates.is_empty() {
                predicates.push("1 = 1".into());
            }
            Ok((predicates.join(" AND "), binds))
        }
        let expr = self.oracle_segment_key(spec, mode)?;
        let invalid = || Error::InvalidInput(format!("invalid segment_id {segment_id}"));
        match self {
            Self::NumericRange { chunks, .. } => {
                let has_null_chunk = chunks.iter().any(|c| matches!(c, Chunk::Null));
                bound_chunk(
                    &expr,
                    chunks.get(segment_id).ok_or_else(invalid)?,
                    !has_null_chunk,
                )
            }
            Self::HashBuckets { chunks } => {
                bound_chunk(&expr, chunks.get(segment_id).ok_or_else(invalid)?, false)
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
                let has_null_chunk = chunks.iter().any(|c| matches!(c, Chunk::Null));
                Ok(chunk_where_i64(&q, chunk, !has_null_chunk))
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

fn chunk_where_i64(expr: &str, chunk: &Chunk<i64>, include_null_in_open_upper: bool) -> String {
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
        } if include_null_in_open_upper => format!("({expr} >= {l} OR {expr} IS NULL)"),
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

pub(crate) const MAX_ORACLE_SEGMENTS: usize = 256;
/// Doris fingerprint `CASE` has one `WHEN` per segment; bound it like the Oracle side.
pub(crate) const MAX_DORIS_SEGMENTS: usize = 256;
/// Row cap per side for one segment drill-down. The query fetches `DRILL_DOWN_ROW_LIMIT + 1`
/// rows so hitting the cap is detectable (and reported as truncated, never as a pass).
pub const DRILL_DOWN_ROW_LIMIT: usize = 10_000;
/// Mismatched segments drilled down per run; the rest are reported as omitted.
pub const MAX_DRILL_DOWN_SEGMENTS: usize = 2;

/// Oracle per-segment `(seg_id, row_count, hash_sum_text)` fingerprint query.
pub fn oracle_segment_fingerprints_sql(
    spec: &TableDqSpec,
    plan: &SegmentPlan,
    mode: OracleHash,
) -> Result<SqlQuery<i64>> {
    let fqn = oracle_fqn(&spec.oracle_owner, &spec.oracle_table)?;
    let row_hash = oracle_md5_u64_sql(&oracle_digest_sql(
        &spec.all_columns(),
        &spec.norm_opts,
        mode,
    )?);
    let key = plan.oracle_segment_key(spec, mode)?;
    let hash_function = mode.prefix();
    let upper = plan.oracle_upper_bounds()?;
    if plan.num_segments() > MAX_ORACLE_SEGMENTS {
        return Err(Error::InvalidInput(format!(
            "Oracle DQ supports up to {MAX_ORACLE_SEGMENTS} segments"
        )));
    }
    let mut binds = padded_batches(&upper, IN_BIND_BUCKETS)
        .next()
        .unwrap_or_default();
    let seg_expr = if binds.is_empty() {
        "CAST(0 AS NUMBER)".to_owned()
    } else {
        // Oracle binds positional placeholders in order of appearance, so the
        // binds interleave as (upper_i, segment_i) pairs matching
        // `WHEN seg_key < :2i+1 THEN :2i+2`, then the ELSE segment. The text is
        // fixed per bucket size and holds no literals.
        let uppers = std::mem::take(&mut binds);
        let n = uppers.len();
        let conditions = (0..n)
            .map(|i| format!(" WHEN seg_key < :{} THEN :{}", 2 * i + 1, 2 * i + 2))
            .collect::<String>();
        for (i, upper) in uppers.into_iter().enumerate() {
            binds.push(upper);
            binds.push(i as i64);
        }
        binds.push(plan.num_segments().saturating_sub(1) as i64);
        let conditions = format!("{conditions} ELSE :{} END", binds.len());
        format!("CASE{conditions}")
    };
    Ok((
        format!(
            "{hash_function}SELECT seg_id, COUNT(*) AS row_cnt, \
         TO_CHAR(NVL(SUM(row_hash), 0), 'FM99999999999999999999999999999999999990') AS hash_sum \
         FROM (SELECT ({seg_expr}) AS seg_id, row_hash FROM (SELECT {key} AS seg_key, ({row_hash}) AS row_hash FROM {fqn})) \
         GROUP BY seg_id ORDER BY seg_id"
        ),
        binds,
    ))
}

/// Doris per-segment `(seg_id, row_count, hash_sum_text)` fingerprint query (`is_deleted = 0`).
pub fn doris_segment_fingerprints_sql(spec: &TableDqSpec, plan: &SegmentPlan) -> Result<String> {
    let fqn = doris_fqn(&spec.doris_raw_db, &spec.doris_raw_table)?;
    let all_cols = spec.all_columns();
    let payload = doris_payload_sql(&all_cols, &spec.norm_opts)?;
    let row_hash = doris_md5_u64_sql(&payload);
    if plan.num_segments() > MAX_DORIS_SEGMENTS {
        return Err(Error::InvalidInput(format!(
            "Doris DQ supports up to {MAX_DORIS_SEGMENTS} segments"
        )));
    }
    let key = plan.doris_segment_key(spec)?;
    let seg_expr = plan.doris_segment_id_from_key_sql();
    let is_del = quote_doris_ident(spec.meta_columns.name(MetaColumn::IsDeleted))?;
    // `seg_key` is computed once per row in the inner query; the `CASE` only compares it.
    Ok(format!(
        "SELECT seg_id, COUNT(*) AS row_cnt, CAST(COALESCE(SUM(row_hash), 0) AS STRING) AS hash_sum \
         FROM (SELECT ({seg_expr}) AS seg_id, row_hash \
               FROM (SELECT {key} AS seg_key, ({row_hash}) AS row_hash FROM {fqn} WHERE {is_del} = 0) k) t \
         GROUP BY seg_id ORDER BY seg_id"
    ))
}

/// Oracle segment drill-down query selecting canonical field strings for every column in `all_columns()`.
pub fn oracle_fetch_segment_sql(
    spec: &TableDqSpec,
    plan: &SegmentPlan,
    segment_id: usize,
    mode: OracleHash,
) -> Result<SqlQuery<i64>> {
    let fqn = oracle_fqn(&spec.oracle_owner, &spec.oracle_table)?;
    let all_cols = spec.all_columns();
    let select_list: Result<Vec<String>> = all_cols
        .iter()
        .map(|c| oracle_col_field_sql(c, &spec.norm_opts))
        .collect();
    let (where_pred, mut binds) = plan.oracle_segment_where_sql(spec, segment_id, mode)?;
    binds.push(DRILL_DOWN_ROW_LIMIT as i64 + 1);
    let hash_function = match plan {
        SegmentPlan::NumericRange { .. } => "",
        SegmentPlan::HashBuckets { .. } => mode.prefix(),
    };
    Ok((
        format!(
            "{hash_function}SELECT {} FROM {fqn} WHERE {where_pred} FETCH FIRST :{} ROWS ONLY",
            select_list?.join(", "),
            binds.len()
        ),
        binds,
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
        "SELECT {} FROM {fqn} WHERE {is_del} = 0 AND ({where_pred}) LIMIT {}",
        select_list?.join(", "),
        DRILL_DOWN_ROW_LIMIT + 1
    ))
}

/// Oracle `cdc_vs_log` count of distinct serials per bucket and operation.
pub fn oracle_cdc_buckets_sql(
    owner: &str,
    cdc_table: &str,
    bucket_size: i64,
    from_serial: i64,
    to_serial: i64,
) -> Result<SqlQuery<i64>> {
    let fqn = oracle_fqn(owner, cdc_table)?;
    Ok((
        format!(
            "SELECT bucket_id, op_type, COUNT(DISTINCT serial_id) AS distinct_cnt \
         FROM (SELECT FLOOR(\"SERIAL_ID\" / :1) AS bucket_id, \"OP_TYPE\" AS op_type, \"SERIAL_ID\" AS serial_id \
               FROM {fqn} WHERE \"SERIAL_ID\" BETWEEN :2 AND :3) \
         GROUP BY bucket_id, op_type ORDER BY bucket_id, op_type"
        ),
        vec![bucket_size.max(1), from_serial, to_serial],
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

/// The tail and each set of hole IDs are disjoint. This lets callers sum
/// counts across bounded statements and union the sets of canonical keys.
fn pending_cdc_queries(
    select: &str,
    fqn: &str,
    applied_hw: Option<i64>,
    open_holes: &[i64],
) -> Vec<SqlQuery<i64>> {
    let mut ids: Vec<_> = open_holes
        .iter()
        .copied()
        .filter(|id| applied_hw.is_none_or(|hw| *id <= hw))
        .collect();
    ids.sort_unstable();
    ids.dedup();
    let tail = applied_hw.map(|hw| {
        (
            format!("SELECT {select} FROM {fqn} WHERE \"SERIAL_ID\" > :1"),
            vec![hw],
        )
    });
    tail.into_iter()
        .chain(padded_batches(&ids, IN_BIND_BUCKETS).map(|binds| {
            (
                format!(
                    "SELECT {select} FROM {fqn} WHERE \"SERIAL_ID\" IN ({})",
                    placeholders(binds.len())
                ),
                binds,
            )
        }))
        .collect()
}

/// One existence probe per candidate and pending serial batch. Candidate binds
/// follow the serial binds, in UK column order. Each probe returns at most one row.
pub(crate) fn oracle_pending_cdc_key_probe_sql(
    spec: &TableDqSpec,
    applied_hw: Option<i64>,
    open_holes: &[i64],
) -> Result<Vec<SqlQuery<i64>>> {
    let Some(cdc_table) = spec.oracle_cdc_table.as_deref() else {
        return Ok(Vec::new());
    };
    if spec.uk_columns.is_empty() {
        return Err(Error::InvalidInput(
            "pending CDC probe requires a unique key".into(),
        ));
    }
    let fields = spec
        .uk_columns
        .iter()
        .map(|c| oracle_col_field_sql(c, &spec.norm_opts))
        .collect::<Result<Vec<_>>>()?;
    Ok(pending_cdc_queries(
        "1",
        &oracle_fqn(&spec.oracle_owner, cdc_table)?,
        applied_hw,
        open_holes,
    )
    .into_iter()
    .map(|(sql, binds)| {
        let predicates = fields
            .iter()
            .enumerate()
            .map(|(i, field)| format!("({field}) = :{}", binds.len() + i + 1))
            .collect::<Vec<_>>()
            .join(" AND ");
        (format!("{sql} AND {predicates} AND ROWNUM = 1"), binds)
    })
    .collect())
}

pub fn oracle_pending_cdc_count_sql(
    owner: &str,
    cdc_table: &str,
    applied_hw: Option<i64>,
    open_holes: &[i64],
) -> Result<Vec<SqlQuery<i64>>> {
    Ok(pending_cdc_queries(
        "COUNT(*)",
        &oracle_fqn(owner, cdc_table)?,
        applied_hw,
        open_holes,
    ))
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
            capture_mode: dse_core::time_capture::CdcCaptureMode::Serial,
            time_cdc: None,
        }
    }

    #[test]
    fn oracle_national_fields_and_mixed_payload_use_matching_character_sets() {
        let opts = NormOptions::default();
        let variable = DqColumn::new(
            "NK",
            DqColumnType::NationalString { fixed_char: false },
            true,
        );
        let fixed = DqColumn::new(
            "NC",
            DqColumnType::NationalString { fixed_char: true },
            true,
        );
        assert_eq!(
            oracle_col_field_sql(&variable, &opts).unwrap(),
            r#"CASE WHEN "NK" IS NULL THEN N'N' ELSE N'V' || "NK" END"#
        );
        assert_eq!(
            oracle_col_field_sql(&fixed, &opts).unwrap(),
            r#"CASE WHEN RTRIM("NC", N' ') IS NULL THEN N'N' ELSE N'V' || RTRIM("NC", N' ') END"#
        );

        let payload = oracle_payload_sql(
            &[
                DqColumn::new("VC", DqColumnType::String { fixed_char: false }, true),
                variable,
                fixed,
                DqColumn::new("NUM", DqColumnType::Integer, true),
                DqColumn::new("DAY", DqColumnType::DateTimeUtc { frac: 0 }, true),
            ],
            &opts,
            OracleHash::LegacyWide,
        )
        .unwrap();
        assert_eq!(payload.matches(" || TO_NCLOB(NCHR(31)) || ").count(), 4);
        for part in [
            r#"TO_NCLOB(N'V') || TO_NCLOB("VC")"#,
            r#"TO_NCLOB(N'V') || TO_NCLOB("NK")"#,
            r#"TO_NCLOB(RTRIM("NC", N' '))"#,
            r#"TO_NCLOB(CASE WHEN "NUM" IS NULL"#,
            r#"TO_NCLOB(CASE WHEN "DAY" IS NULL"#,
        ] {
            assert!(payload.contains(part), "{payload}");
        }
    }

    #[test]
    fn embedded_field_separators_do_not_alias_row_hashes() {
        use crate::normalize::{md5_u64_prefix, row_payload};
        let cols = ["FIRST_COL", "SECOND_COL"]
            .map(|name| DqColumn::new(name, DqColumnType::String { fixed_char: false }, false));
        let opts = NormOptions::default();
        let left = ["Va\x1fVb", "Vc"].map(str::to_owned);
        let right = ["Va", "Vb\x1fVc"].map(str::to_owned);
        assert_eq!(left.join("\x1f"), right.join("\x1f"));
        assert_eq!(row_payload(&left), "Va\x1f\x1fVb\x1fVc");
        assert_eq!(row_payload(&right), "Va\x1fVb\x1f\x1fVc");
        assert_ne!(
            md5_u64_prefix(&row_payload(&left)),
            md5_u64_prefix(&row_payload(&right))
        );

        for mode in [
            OracleHash::Utf8,
            OracleHash::Legacy,
            OracleHash::Utf8Wide,
            OracleHash::LegacyWide,
        ] {
            let sql = oracle_digest_sql(&cols, &opts, mode).unwrap();
            let chr = if mode == OracleHash::LegacyWide {
                "NCHR"
            } else {
                "CHR"
            };
            assert_eq!(
                sql.matches(&format!(", {chr}(31), {chr}(31) || {chr}(31))"))
                    .count(),
                2
            );
            assert_eq!(sql.matches("REPLACE(").count(), 2);
            if mode == OracleHash::Utf8 {
                assert!(sql.starts_with("STANDARD_HASH("));
            }
        }
        let doris = doris_payload_sql(&cols, &opts).unwrap();
        assert_eq!(
            doris
                .matches(", CHAR(31), CONCAT(CHAR(31), CHAR(31)))")
                .count(),
            2
        );
    }

    #[test]
    fn oracle_fingerprint_hash_tiers() {
        let mut spec = sample_spec();
        let plan = SegmentPlan::hash_buckets(4).unwrap();
        let sql = |spec: &TableDqSpec, mode| {
            oracle_segment_fingerprints_sql(spec, &plan, mode)
                .unwrap()
                .0
        };
        let plain = sql(&spec, OracleHash::Utf8);
        assert!(plain.contains("STANDARD_HASH("));
        assert!(!plain.contains("WITH FUNCTION") && !plain.contains("UTL_I18N"));
        spec.uk_columns[0].col_type = DqColumnType::NationalString { fixed_char: false };
        for (mode, expected, forbidden) in [
            (OracleHash::Utf8, "TO_CHAR(REPLACE(CASE", "WITH FUNCTION"),
            (
                OracleHash::Utf8Wide,
                "RETURNING VARCHAR2(32767) ERROR ON ERROR",
                "WITH FUNCTION",
            ),
            (
                OracleHash::Legacy,
                "UTL_I18N.STRING_TO_RAW(",
                "WITH FUNCTION",
            ),
            (
                OracleHash::LegacyWide,
                "WITH FUNCTION dse_utf8_md5",
                "JSON_VALUE(",
            ),
        ] {
            let fingerprint = sql(&spec, mode);
            let (fetch, _) = oracle_fetch_segment_sql(&spec, &plan, 0, mode).unwrap();
            for statement in [fingerprint, fetch] {
                assert!(
                    statement.contains(expected) && !statement.contains(forbidden),
                    "{statement}"
                );
                assert!(
                    dse_source_oracle::sql_guard::literal_issues(&statement).is_empty(),
                    "{statement}"
                );
            }
        }
        spec.uk_columns[0].col_type = DqColumnType::Decimal {
            precision: 38,
            scale: 10,
        };
        spec.value_columns
            .retain(|c| !matches!(c.col_type, DqColumnType::String { .. }));
        let numeric = sql(&spec, OracleHash::Legacy);
        assert!(numeric.contains("STANDARD_HASH("));
        assert!(!numeric.contains("WITH FUNCTION") && !numeric.contains("UTL_I18N"));
    }

    #[test]
    fn oracle_pending_cdc_key_queries_require_bounded_candidate_binds() {
        let mut spec = sample_spec();
        spec.uk_columns[0].col_type = DqColumnType::NationalString { fixed_char: false };
        let queries = oracle_pending_cdc_key_probe_sql(&spec, Some(42), &[]).unwrap();
        assert_eq!(queries.len(), 1);
        let (sql, binds) = &queries[0];
        assert!(sql.contains(r#""SERIAL_ID" > :1 AND (CASE WHEN "LOT_ID" IS NULL THEN N'N' ELSE N'V' || "LOT_ID" END) = :2"#));
        assert!(sql.ends_with("AND ROWNUM = 1"));
        assert_eq!(binds, &[42]);
        for (sql, binds) in oracle_pending_cdc_key_probe_sql(&spec, None, &[1, 2]).unwrap() {
            assert_eq!(binds.len(), 16);
            assert!(sql.contains("END) = :17"));
            assert!(sql.ends_with("AND ROWNUM = 1"));
        }
        assert!(dse_source_oracle::sql_guard::literal_issues(sql).is_empty());
    }

    /// The Oracle text passes the literal guard that `OracleConn` runs in
    /// live debug builds (docs/oracle-sql-audit.md, "Enforcement").
    #[test]
    fn oracle_dq_sql_passes_the_runtime_literal_guard() {
        use dse_source_oracle::sql_guard::literal_issues;
        let spec = sample_spec();
        let check = |sql: &str| assert!(literal_issues(sql).is_empty(), "{sql}");
        let plans = [
            SegmentPlan::hash_buckets(4).unwrap(),
            SegmentPlan::hash_buckets(200).unwrap(),
            SegmentPlan::numeric_from_samples("SEQ_NO", &[10, 20, 30]).unwrap(),
        ];
        for plan in &plans {
            check(
                &oracle_segment_fingerprints_sql(&spec, plan, OracleHash::Utf8)
                    .unwrap()
                    .0,
            );
            for seg in 0..plan.num_segments().min(5) {
                check(
                    &oracle_fetch_segment_sql(&spec, plan, seg, OracleHash::Utf8)
                        .unwrap()
                        .0,
                );
            }
        }
        check(&oracle_count_sql(&spec).unwrap());
        check(
            &oracle_cdc_buckets_sql("MFGA", "LOT_HIST_CDC", 1000, 1, 99)
                .unwrap()
                .0,
        );
        for holes in [vec![], vec![3, 5], (1..300).collect::<Vec<_>>()] {
            for (q, _) in oracle_pending_cdc_key_probe_sql(&spec, Some(500), &holes).unwrap() {
                check(&q);
            }
            for (q, _) in
                oracle_pending_cdc_count_sql("MFGA", "LOT_HIST_CDC", None, &holes).unwrap()
            {
                check(&q);
            }
        }
    }

    #[test]
    fn generates_matching_oracle_and_doris_segment_fingerprint_sql() {
        let spec = sample_spec();
        let plan = SegmentPlan::hash_buckets(4).unwrap();
        assert_eq!(plan.num_segments(), 4);

        let (ora, binds) = oracle_segment_fingerprints_sql(&spec, &plan, OracleHash::Utf8).unwrap();
        // Three upper bounds pad to 16 (upper, segment) pairs, then the ELSE.
        assert_eq!(binds.len(), 33);
        assert_eq!(&[binds[1], binds[3], binds[5]], &[0, 1, 2]);
        assert_eq!(binds[32], 3);
        assert!(ora.contains(" WHEN seg_key < :1 THEN :2 WHEN seg_key < :3 THEN :4"));
        assert!(ora.contains(" ELSE :33 END"));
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
            plan.oracle_segment_where_sql(&spec, 0, OracleHash::Utf8)
                .unwrap(),
            ("\"ID\" < :1".to_owned(), vec![100])
        );
        assert_eq!(
            plan.oracle_segment_where_sql(&spec, 1, OracleHash::Utf8)
                .unwrap(),
            ("\"ID\" >= :1 AND \"ID\" < :2".to_owned(), vec![100, 200])
        );
        assert_eq!(
            plan.doris_segment_where_sql(&spec, 3).unwrap(),
            "(`ID` >= 300 OR `ID` IS NULL)"
        );
    }

    #[test]
    fn numeric_final_segment_drill_down_includes_null_on_oracle_and_doris() {
        let plan = SegmentPlan::numeric_from_samples("ID", &[100, 200, 300]).unwrap();
        let spec = sample_spec();

        // Non-final segments exclude NULLs (matching CASE WHEN seg_key < u).
        assert_eq!(
            plan.oracle_segment_where_sql(&spec, 0, OracleHash::Utf8)
                .unwrap(),
            ("\"ID\" < :1".to_owned(), vec![100])
        );
        assert_eq!(
            plan.doris_segment_where_sql(&spec, 0).unwrap(),
            "`ID` < 100"
        );
        assert_eq!(
            plan.oracle_segment_where_sql(&spec, 1, OracleHash::Utf8)
                .unwrap(),
            ("\"ID\" >= :1 AND \"ID\" < :2".to_owned(), vec![100, 200])
        );
        assert_eq!(
            plan.doris_segment_where_sql(&spec, 1).unwrap(),
            "`ID` >= 100 AND `ID` < 200"
        );

        // Final segment matches fingerprint ELSE branch and includes NULL on both Oracle and Doris.
        assert_eq!(
            plan.oracle_segment_where_sql(&spec, 3, OracleHash::Utf8)
                .unwrap(),
            ("(\"ID\" >= :1 OR \"ID\" IS NULL)".to_owned(), vec![300])
        );
        assert_eq!(
            plan.doris_segment_where_sql(&spec, 3).unwrap(),
            "(`ID` >= 300 OR `ID` IS NULL)"
        );

        let (ora_fetch, ora_binds) =
            oracle_fetch_segment_sql(&spec, &plan, 3, OracleHash::Utf8).unwrap();
        assert!(ora_fetch.contains("WHERE (\"ID\" >= :1 OR \"ID\" IS NULL) FETCH FIRST :2"));
        assert_eq!(ora_binds, vec![300, DRILL_DOWN_ROW_LIMIT as i64 + 1]);
        assert!(dse_source_oracle::sql_guard::literal_issues(&ora_fetch).is_empty());

        let dor_fetch = doris_fetch_segment_sql(&spec, &plan, 3).unwrap();
        assert!(dor_fetch.contains("WHERE `__is_deleted` = 0 AND ((`ID` >= 300 OR `ID` IS NULL))"));

        // Single-segment numeric plan uses 1 = 1 (already includes NULLs).
        let single = SegmentPlan::numeric_from_samples("ID", &[]).unwrap();
        assert_eq!(
            single
                .oracle_segment_where_sql(&spec, 0, OracleHash::Utf8)
                .unwrap(),
            ("1 = 1".to_owned(), vec![])
        );
        assert_eq!(single.doris_segment_where_sql(&spec, 0).unwrap(), "1 = 1");
    }

    #[test]
    fn zoned_timestamp_sql_uses_sys_extract_utc_without_from_tz() {
        let tstz = DqColumn::new(
            "CREATED_TSTZ",
            DqColumnType::ZonedDateTimeUtc {
                frac: 6,
                local_tz: false,
            },
            true,
        );
        let tsltz = DqColumn::new(
            "CREATED_TSLTZ",
            DqColumnType::ZonedDateTimeUtc {
                frac: 6,
                local_tz: true,
            },
            true,
        );
        let tstz0 = DqColumn::new(
            "CREATED_TSTZ0",
            DqColumnType::ZonedDateTimeUtc {
                frac: 0,
                local_tz: false,
            },
            true,
        );
        let naive_ts = DqColumn::new("CREATED_TS", DqColumnType::DateTimeUtc { frac: 6 }, true);
        let naive_date = DqColumn::new("CREATED_DATE", DqColumnType::DateTimeUtc { frac: 0 }, true);

        for tz in ["UTC", "Asia/Taipei"] {
            let opts = NormOptions {
                source_timezone: tz.into(),
                ..NormOptions::default()
            };

            let ora_tstz = oracle_col_field_sql(&tstz, &opts).unwrap();
            assert_eq!(
                ora_tstz,
                "CASE WHEN \"CREATED_TSTZ\" IS NULL THEN 'N' ELSE 'V' || TO_CHAR(SYS_EXTRACT_UTC(\"CREATED_TSTZ\"), 'YYYY-MM-DD HH24:MI:SS.FF6') END"
            );
            assert!(!ora_tstz.contains("FROM_TZ"), "{ora_tstz}");
            assert!(dse_source_oracle::sql_guard::literal_issues(&ora_tstz).is_empty());

            let ora_tsltz = oracle_col_field_sql(&tsltz, &opts).unwrap();
            assert_eq!(
                ora_tsltz,
                "CASE WHEN \"CREATED_TSLTZ\" IS NULL THEN 'N' ELSE 'V' || TO_CHAR(SYS_EXTRACT_UTC(CAST(\"CREATED_TSLTZ\" AS TIMESTAMP(6) WITH TIME ZONE)), 'YYYY-MM-DD HH24:MI:SS.FF6') END"
            );
            assert!(!ora_tsltz.contains("FROM_TZ"), "{ora_tsltz}");
            assert!(dse_source_oracle::sql_guard::literal_issues(&ora_tsltz).is_empty());

            let ora_tstz0 = oracle_col_field_sql(&tstz0, &opts).unwrap();
            assert_eq!(
                ora_tstz0,
                "CASE WHEN \"CREATED_TSTZ0\" IS NULL THEN 'N' ELSE 'V' || TO_CHAR(SYS_EXTRACT_UTC(\"CREATED_TSTZ0\"), 'YYYY-MM-DD HH24:MI:SS') END"
            );

            // Doris stores both zoned and naive timestamps as UTC DATETIME.
            assert_eq!(
                doris_col_field_sql(&tstz, &opts).unwrap(),
                doris_col_field_sql(&naive_ts, &opts)
                    .unwrap()
                    .replace("`CREATED_TS`", "`CREATED_TSTZ`")
            );
            assert_eq!(
                doris_col_field_sql(&tsltz, &opts).unwrap(),
                doris_col_field_sql(&naive_ts, &opts)
                    .unwrap()
                    .replace("`CREATED_TS`", "`CREATED_TSLTZ`")
            );
        }

        // Naive DATE and TIMESTAMP still apply FROM_TZ(..., source_timezone) for non-UTC sources.
        let taipei = NormOptions {
            source_timezone: "Asia/Taipei".into(),
            ..NormOptions::default()
        };
        let ora_naive_ts = oracle_col_field_sql(&naive_ts, &taipei).unwrap();
        assert!(
            ora_naive_ts.contains(
                "SYS_EXTRACT_UTC(FROM_TZ(CAST(\"CREATED_TS\" AS TIMESTAMP(6)), 'Asia/Taipei'))"
            ),
            "{ora_naive_ts}"
        );
        let ora_naive_date = oracle_col_field_sql(&naive_date, &taipei).unwrap();
        assert!(
            ora_naive_date.contains(
                "SYS_EXTRACT_UTC(FROM_TZ(CAST(\"CREATED_DATE\" AS TIMESTAMP(6)), 'Asia/Taipei'))"
            ),
            "{ora_naive_date}"
        );
    }

    #[test]
    fn cdc_vs_log_sql_uses_count_distinct_per_bucket_and_op_type() {
        let (ora, binds) =
            oracle_cdc_buckets_sql("MFGA", "LOT_HIST_CDC", 10_000, 1, 50_000).unwrap();
        assert!(ora.contains("COUNT(DISTINCT serial_id)"));
        assert!(ora.contains("FLOOR(\"SERIAL_ID\" / :1)"));
        assert_eq!(binds, vec![10_000, 1, 50_000]);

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
    fn pending_cdc_queries_bucket_binds_and_keep_tail_disjoint() {
        let mut shapes = std::collections::BTreeSet::new();
        for len in 1..=1200 {
            let ids = (1000..1000 + len)
                .chain([1000, 1001, 5000])
                .collect::<Vec<_>>();
            let (tail, holes) = oracle_pending_cdc_count_sql("MFG", "T", Some(3000), &ids)
                .unwrap()
                .split_first()
                .map(|(t, h)| (t.clone(), h.to_vec()))
                .unwrap();
            assert_eq!(tail.1, vec![3000]);
            for (sql, binds) in holes {
                assert_eq!(sql.matches(':').count(), binds.len());
                assert!(binds.len() <= 256);
                assert!(binds.iter().all(|&n| n <= 3000));
                assert!(!sql.contains("1000"));
                shapes.insert(sql);
            }
        }
        assert_eq!(shapes.len(), 3);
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

    #[test]
    fn doris_fingerprint_sql_computes_uk_md5_once() {
        let mut spec = sample_spec();
        spec.uk_columns = vec![
            DqColumn::new("A", DqColumnType::Integer, false),
            DqColumn::new("B", DqColumnType::Integer, false),
        ];
        let plan = SegmentPlan::hash_buckets(MAX_DORIS_SEGMENTS).unwrap();
        let sql = doris_segment_fingerprints_sql(&spec, &plan).unwrap();
        assert_eq!(
            sql.matches("MD5(").count(),
            2,
            "1 UK key + 1 row hash: {sql}"
        );
        let too_many = SegmentPlan::hash_buckets(MAX_DORIS_SEGMENTS + 1).unwrap();
        assert!(doris_segment_fingerprints_sql(&spec, &too_many).is_err());
    }

    #[test]
    fn drill_down_sql_has_row_cap_and_single_shape() {
        let spec = sample_spec();
        let limit = DRILL_DOWN_ROW_LIMIT + 1;
        let mut ora_shapes = std::collections::HashSet::new();
        for plan in [
            SegmentPlan::hash_buckets(8).unwrap(),
            SegmentPlan::numeric_from_samples("LOT_ID", &[10, 20, 30]).unwrap(),
        ] {
            for seg in 0..plan.num_segments() {
                let (sql, binds) =
                    oracle_fetch_segment_sql(&spec, &plan, seg, OracleHash::Utf8).unwrap();
                assert!(sql.contains("FETCH FIRST :"), "{sql}");
                assert_eq!(*binds.last().unwrap(), limit as i64);
                ora_shapes.insert((
                    plan_kind(&plan),
                    seg == 0,
                    seg + 1 == plan.num_segments(),
                    sql,
                ));
                let d = doris_fetch_segment_sql(&spec, &plan, seg).unwrap();
                assert!(d.ends_with(&format!("LIMIT {limit}")), "{d}");
            }
        }
        // Shapes depend only on plan kind and first/middle/last position, never on bound values.
        assert!(ora_shapes.len() <= 6, "{}", ora_shapes.len());
    }

    fn plan_kind(p: &SegmentPlan) -> u8 {
        matches!(p, SegmentPlan::HashBuckets { .. }) as u8
    }
}
