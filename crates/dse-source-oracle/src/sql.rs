//! Pure SQL generation for Oracle snapshot, CDC, incremental, binary-search,
//! and change-probe queries (unit-testable without an Oracle instance).

use crate::config::{quote_ident, validate_ident};
use crate::schema::{CDC_ROWID_ALIAS, CdcColumnNames, ReadColumn};
use crate::types::OracleColumnType;
use chrono::NaiveDateTime;
use dse_core::cdc_holes::QueryPlan;
use dse_core::{Error, Result, SplitPayload};
use serde_json::Value;

/// Maximum number of elements allowed in a single Oracle `IN (...)` list (`ORA-01795`).
pub const ORACLE_MAX_IN_LIST: usize = 1000;

pub type SqlQuery<T> = (String, Vec<T>);
pub const IN_BIND_BUCKETS: &[usize] = &[16, 64, 256];
pub const RANGE_BIND_BUCKETS: &[usize] = &[1, 4, 16];

/// Repeating the final member is neutral in IN and OR predicates. Keep each
/// chunk within the largest shape even when the caller supplies many values.
pub fn padded_batches<'a, T: Copy>(
    values: &'a [T],
    buckets: &'static [usize],
) -> impl Iterator<Item = Vec<T>> + 'a {
    values
        .chunks(*buckets.last().expect("nonempty bucket sizes"))
        .map(|chunk| {
            let size = *buckets
                .iter()
                .find(|&&n| n >= chunk.len())
                .expect("fitting bucket");
            let mut binds = chunk.to_vec();
            binds.resize(size, chunk[chunk.len() - 1]);
            binds
        })
}

pub fn placeholders(count: usize) -> String {
    (1..=count)
        .map(|i| format!(":{i}"))
        .collect::<Vec<_>>()
        .join(", ")
}

/// Same fixed-bucket padding as [`padded_batches`], for `Clone` types such as `String`.
pub fn padded_batches_cloned<'a, T: Clone>(
    values: &'a [T],
    buckets: &'static [usize],
) -> impl Iterator<Item = Vec<T>> + 'a {
    values
        .chunks(*buckets.last().expect("nonempty bucket sizes"))
        .map(|chunk| {
            let size = *buckets
                .iter()
                .find(|&&n| n >= chunk.len())
                .expect("fitting bucket");
            let mut binds = chunk.to_vec();
            binds.resize(size, chunk[chunk.len() - 1].clone());
            binds
        })
}

/// Typed SQL bind parameter. Build string binds with [`BindValue::text_for`] (by the column's
/// type) or [`BindValue::rowid`]; see `binds.rs` for their fixed Oracle types.
#[derive(Debug, Clone, PartialEq)]
pub enum BindValue {
    /// A `VARCHAR2` / `CHAR` column value (`VARCHAR2(4000 CHAR)`).
    String(String),
    /// An `NVARCHAR2` / `NCHAR` column value (`NVARCHAR2(4000 CHAR)`).
    NString(String),
    /// A ROWID string for `CHARTOROWID` (`VARCHAR2(64 CHAR)`).
    Rowid(String),
    Int(i64),
    Uint(u64),
    Float(f64),
    Timestamp(NaiveDateTime),
}

impl BindValue {
    /// An index split bound of a column of type `ty`, bound by that type; errs (naming
    /// `table`.`column` and the type) instead of guessing:
    /// * `VARCHAR2` / `CHAR` / `NVARCHAR2` / `NCHAR`: a string of the column's kind
    ///   ([`BindValue::text_for`]), never parsed as a timestamp or number;
    /// * `NUMBER` / `FLOAT` / `BINARY_*`: a JSON number by its type, or decimal text
    ///   ([`BindValue::number_text`]);
    /// * `DATE` / `TIMESTAMP*`: an ISO-8601 timestamp;
    /// * `RAW` and unsupported types: refused.
    pub fn index_bound(
        v: &Value,
        ty: &OracleColumnType,
        table: &str,
        column: &str,
    ) -> Result<Self> {
        let refuse = || {
            Error::InvalidInput(format!(
                "index split bound {v} of {table}.{column} cannot be bound for Oracle column \
                 type {ty:?}"
            ))
        };
        match ty {
            OracleColumnType::Varchar2 { .. }
            | OracleColumnType::NVarchar2 { .. }
            | OracleColumnType::Char { .. }
            | OracleColumnType::NChar { .. } => {
                let text = match v {
                    Value::String(s) => s.clone(),
                    Value::Number(n) => n.to_string(),
                    _ => return Err(refuse()),
                };
                Self::text_for(ty, text, table, column)
            }
            OracleColumnType::Number { .. }
            | OracleColumnType::Float { .. }
            | OracleColumnType::BinaryFloat
            | OracleColumnType::BinaryDouble => match v {
                Value::Number(_) => Self::from_json(v),
                Value::String(s) => Self::number_text(ty, s.clone(), table, column),
                _ => Err(refuse()),
            },
            OracleColumnType::Date
            | OracleColumnType::Timestamp { .. }
            | OracleColumnType::TimestampTz { .. }
            | OracleColumnType::TimestampLtz { .. } => match v {
                Value::String(s) => parse_naive_timestamp(s)
                    .map(Self::Timestamp)
                    .ok_or_else(refuse),
                _ => Err(refuse()),
            },
            OracleColumnType::Raw { .. } | OracleColumnType::Unsupported(_) => Err(refuse()),
        }
    }

    /// True when [`Self::index_bound`] can bind bounds of a column of type `ty` (every type but
    /// `RAW` and unsupported ones). The planner never chooses an index split column without it.
    pub fn binds_index_bounds(ty: &OracleColumnType) -> bool {
        !matches!(
            ty,
            OracleColumnType::Raw { .. } | OracleColumnType::Unsupported(_)
        )
    }

    /// A JSON number by its type, or an ISO-8601 timestamp string. Any other string is refused
    /// (string bounds need the column type: [`Self::index_bound`]).
    pub fn from_json(v: &Value) -> Result<Self> {
        match v {
            Value::String(s) => parse_naive_timestamp(s)
                .map(Self::Timestamp)
                .ok_or_else(|| {
                    Error::InvalidInput(format!(
                        "string bound '{s}' is not a timestamp; string bounds are bound by \
                         their column type"
                    ))
                }),
            Value::Number(n) => {
                if let Some(i) = n.as_i64() {
                    Ok(Self::Int(i))
                } else if let Some(u) = n.as_u64() {
                    Ok(Self::Uint(u))
                } else if let Some(f) = n.as_f64() {
                    Ok(Self::Float(f))
                } else {
                    Err(Error::InvalidInput(format!("unsupported JSON number: {n}")))
                }
            }
            other => Err(Error::InvalidInput(format!(
                "unsupported bind value for Oracle range predicate: {other}"
            ))),
        }
    }
}

/// `YYYY-MM-DDTHH:MI:SS[.f]` or `YYYY-MM-DD HH:MI:SS[.f]` (the boundary query's format).
fn parse_naive_timestamp(s: &str) -> Option<NaiveDateTime> {
    NaiveDateTime::parse_from_str(s, "%Y-%m-%dT%H:%M:%S%.f")
        .or_else(|_| NaiveDateTime::parse_from_str(s, "%Y-%m-%d %H:%M:%S%.f"))
        .ok()
}

/// Format `"OWNER"."TABLE"` with optional `PARTITION ("PART")`.
pub fn format_table_ref(owner: &str, table: &str, partition: Option<&str>) -> Result<String> {
    let base = format!("{}.{}", quote_ident(owner)?, quote_ident(table)?);
    match partition {
        Some(part) => Ok(format!("{base} PARTITION ({})", quote_ident(part)?)),
        None => Ok(base),
    }
}

/// Format a comma-separated list of quoted column names.
pub fn format_column_list(columns: &[String]) -> Result<String> {
    if columns.is_empty() {
        return Err(Error::InvalidInput("column list must not be empty".into()));
    }
    let quoted: Vec<String> = columns
        .iter()
        .map(|c| quote_ident(c))
        .collect::<Result<_>>()?;
    Ok(quoted.join(", "))
}

/// One SELECT item for a column.
///
/// `TIMESTAMP WITH [LOCAL] TIME ZONE` values are converted to UTC on the server
/// (`SYS_EXTRACT_UTC`) and arrive as plain UTC `TIMESTAMP`s:
/// - ODPI-C returns LTZ as a session wall clock with a zero offset, which is
///   wrong by the session offset and ambiguous in a DST overlap;
/// - region-named TSTZ values (`America/Los_Angeles`) fail with ORA-01805 when
///   the Instant Client and database time zone files differ.
pub fn select_item(col: &ReadColumn) -> Result<String> {
    let q = quote_ident(&col.name)?;
    Ok(match col.oracle_type {
        OracleColumnType::TimestampTz { .. } => format!("SYS_EXTRACT_UTC({q}) AS {q}"),
        OracleColumnType::TimestampLtz { scale } => format!(
            "SYS_EXTRACT_UTC(CAST({q} AS TIMESTAMP({}) WITH TIME ZONE)) AS {q}",
            scale.min(9)
        ),
        _ => q,
    })
}

/// Comma-separated SELECT list for a read plan.
pub fn format_select_list(columns: &[ReadColumn]) -> Result<String> {
    if columns.is_empty() {
        return Err(Error::InvalidInput("column list must not be empty".into()));
    }
    let items: Vec<String> = columns.iter().map(select_item).collect::<Result<_>>()?;
    Ok(items.join(", "))
}

/// `OWNER.TABLE` for error messages (never SQL).
fn table_label(owner: &str, table: &str) -> String {
    [owner, table].join(".")
}

/// Build a snapshot query for a `SplitPayload::RowId`, `Index`, or `Null`.
///
/// Half-open bounds (`>= lower AND < upper`), omitting unbounded ends (`None`).
pub fn build_snapshot_query(
    owner: &str,
    table: &str,
    columns: &[ReadColumn],
    partition: Option<&str>,
    payload: &SplitPayload,
) -> Result<(String, Vec<BindValue>)> {
    let select_cols = format_select_list(columns)?;
    let from_ref = format_table_ref(owner, table, partition)?;
    let mut binds = Vec::new();
    let mut preds = Vec::new();

    match payload {
        SplitPayload::RowId { lower, upper } => {
            if let Some(lo) = lower {
                binds.push(BindValue::rowid(lo.clone())?);
                preds.push(format!("ROWID >= CHARTOROWID(:{})", binds.len()));
            }
            if let Some(hi) = upper {
                binds.push(BindValue::rowid(hi.clone())?);
                preds.push(format!("ROWID < CHARTOROWID(:{})", binds.len()));
            }
        }
        SplitPayload::Index {
            column,
            lower,
            upper,
        } => {
            let col = quote_ident(column)?;
            // The bound's bind type comes from the split column's type (review C2).
            let what = table_label(owner, table);
            let ty = &columns
                .iter()
                .find(|c| c.name.eq_ignore_ascii_case(column))
                .ok_or_else(|| {
                    Error::InvalidInput(format!(
                        "index split column {column} of {what} is not a read column"
                    ))
                })?
                .oracle_type;
            if let Some(lo) = lower {
                binds.push(BindValue::index_bound(lo, ty, &what, column)?);
                preds.push(format!("{col} >= :{}", binds.len()));
            }
            if let Some(hi) = upper {
                binds.push(BindValue::index_bound(hi, ty, &what, column)?);
                preds.push(format!("{col} < :{}", binds.len()));
            }
            if lower.is_none() && upper.is_none() {
                // Unbounded index splits are paired with a separate `SplitPayload::Null`
                // chunk when the axis is nullable (Audit #1 M2); exclude NULLs here so
                // NULL rows are never read twice.
                preds.push(format!("{col} IS NOT NULL"));
            }
        }
        SplitPayload::Null { column } => {
            let col = quote_ident(column)?;
            preds.push(format!("{col} IS NULL"));
        }
        other => {
            return Err(Error::InvalidInput(format!(
                "unsupported split payload for snapshot query: {other:?}"
            )));
        }
    }

    let sql = if preds.is_empty() {
        format!("SELECT {select_cols} FROM {from_ref}")
    } else {
        format!(
            "SELECT {select_cols} FROM {from_ref} WHERE {}",
            preds.join(" AND ")
        )
    };
    Ok((sql, binds))
}

/// Quoted `(serial, op)` Oracle CDC column names.
fn cdc_idents(cdc: &CdcColumnNames) -> Result<(String, String)> {
    Ok((quote_ident(&cdc.serial_id)?, quote_ident(&cdc.op_type)?))
}

/// Build `SELECT ... FROM owner.cdc_table WHERE SERIAL_ID > :1 ORDER BY SERIAL_ID, OP_TYPE FETCH FIRST :2 ROWS ONLY`.
pub fn build_cdc_tail_query(
    owner: &str,
    cdc_table: &str,
    columns: &[ReadColumn],
    cdc: &CdcColumnNames,
) -> Result<String> {
    let select_cols = format_select_list(columns)?;
    let from_ref = format_table_ref(owner, cdc_table, None)?;
    let (serial, op) = cdc_idents(cdc)?;
    Ok(format!(
        "SELECT {select_cols} FROM {from_ref} \
         WHERE {serial} > :1 \
         ORDER BY {serial}, {op} \
         FETCH FIRST :2 ROWS ONLY"
    ))
}

/// Build a bounded `SERIAL_ID` range query for `SplitPayload::Serial`.
pub fn build_cdc_serial_range_query(
    owner: &str,
    cdc_table: &str,
    columns: &[ReadColumn],
    cdc: &CdcColumnNames,
    lower: Option<u64>,
    upper: Option<u64>,
) -> Result<(String, Vec<BindValue>)> {
    let select_cols = format_select_list(columns)?;
    let from_ref = format_table_ref(owner, cdc_table, None)?;
    let (serial, op) = cdc_idents(cdc)?;
    let mut binds = Vec::new();
    let mut preds = Vec::new();
    if let Some(lo) = lower {
        binds.push(BindValue::Uint(lo));
        preds.push(format!("{serial} >= :{}", binds.len()));
    }
    if let Some(hi) = upper {
        binds.push(BindValue::Uint(hi));
        preds.push(format!("{serial} < :{}", binds.len()));
    }
    let where_clause = if preds.is_empty() {
        String::new()
    } else {
        format!(" WHERE {}", preds.join(" AND "))
    };
    Ok((
        format!("SELECT {select_cols} FROM {from_ref}{where_clause} ORDER BY {serial}, {op}"),
        binds,
    ))
}

/// Build a query fetching every row belonging to a single `SERIAL_ID` (used to
/// ensure a `B`/`U` pair is never split across a `FETCH FIRST` row limit).
pub fn build_cdc_exact_serial_query(
    owner: &str,
    cdc_table: &str,
    columns: &[ReadColumn],
    cdc: &CdcColumnNames,
) -> Result<String> {
    let select_cols = format_select_list(columns)?;
    let from_ref = format_table_ref(owner, cdc_table, None)?;
    let (serial, op) = cdc_idents(cdc)?;
    Ok(format!(
        "SELECT {select_cols} FROM {from_ref} \
         WHERE {serial} = :1 \
         ORDER BY {serial}, {op}"
    ))
}

/// Build one or more hole re-poll queries from `dse_core::cdc_holes::QueryPlan`.
///
/// Uses fixed bind buckets and bounds the length of each IN or OR predicate. Tracker ranges are disjoint.
pub fn build_cdc_holes_queries(
    owner: &str,
    cdc_table: &str,
    columns: &[ReadColumn],
    cdc: &CdcColumnNames,
    plan: &QueryPlan,
) -> Result<Vec<(String, Vec<u64>)>> {
    let select_cols = format_select_list(columns)?;
    let from_ref = format_table_ref(owner, cdc_table, None)?;
    let (serial, op) = cdc_idents(cdc)?;
    let mut out = Vec::new();

    match plan {
        QueryPlan::In(ids) => {
            if ids.is_empty() {
                return Ok(out);
            }
            for binds in padded_batches(ids, IN_BIND_BUCKETS) {
                let sql = format!(
                    "SELECT {select_cols} FROM {from_ref} WHERE {serial} IN ({}) ORDER BY {serial}, {op}",
                    placeholders(binds.len())
                );
                out.push((sql, binds));
            }
        }
        QueryPlan::Between(ranges) => {
            for batch in padded_batches(ranges, RANGE_BIND_BUCKETS) {
                let preds = (0..batch.len())
                    .map(|i| format!("({serial} BETWEEN :{} AND :{})", 2 * i + 1, 2 * i + 2))
                    .collect::<Vec<_>>()
                    .join(" OR ");
                let sql = format!(
                    "SELECT {select_cols} FROM {from_ref} WHERE {preds} ORDER BY {serial}, {op}"
                );
                out.push((
                    sql,
                    batch.into_iter().flat_map(|(lo, hi)| [lo, hi]).collect(),
                ));
            }
        }
    }

    Ok(out)
}

/// Build a batch-incremental watermark query (`col > :1 AND col <= :2`).
///
/// Omits `ORDER BY` to avoid Oracle TEMP sorts; Doris MOW merges rows by the sequence meta column
/// and `BatchIncrJob` only advances the watermark after every split in the window
/// has been written.
///
/// The predicate follows the watermark type like [`time_cdc_range_predicate`]: UTC for
/// `TIMESTAMP WITH [LOCAL] TIME ZONE` (binds from [`crate::tz::incremental_time_binds`]),
/// source wall clock for `DATE` / `TIMESTAMP`.
pub fn build_incremental_query(
    owner: &str,
    table: &str,
    columns: &[ReadColumn],
    watermark_col: &str,
    watermark_type: &OracleColumnType,
) -> Result<String> {
    let select_cols = format_select_list(columns)?;
    let from_ref = format_table_ref(owner, table, None)?;
    let pred = time_cdc_range_predicate(watermark_col, watermark_type)?;
    Ok(format!("SELECT {select_cols} FROM {from_ref} WHERE {pred}"))
}

/// Incremental read on an exact-NUMBER watermark: `wm > :1 / :2 AND wm <= :3 / :4`.
///
/// Bounds are bound as integer positions (the value times `10^scale`) with the divisor
/// `10^scale`: Oracle `NUMBER` division by a power of ten is exact, the expression is on the
/// bind side only (the watermark index still drives a range scan), and one text serves every
/// scale.
pub fn build_incremental_number_query(
    owner: &str,
    table: &str,
    columns: &[ReadColumn],
    watermark_col: &str,
) -> Result<String> {
    let select_cols = format_select_list(columns)?;
    let from_ref = format_table_ref(owner, table, None)?;
    let wm = quote_ident(watermark_col)?;
    Ok(format!(
        "SELECT {select_cols} FROM {from_ref} \
         WHERE {wm} > :1 / :2 AND {wm} <= :3 / :4"
    ))
}

/// `MAX` of an exact-NUMBER watermark as an integer position: `SELECT MAX(wm) * :1 FROM t`
/// (`:1` = `10^scale`).
pub fn build_number_watermark_max_query(
    owner: &str,
    table: &str,
    watermark_col: &str,
) -> Result<String> {
    let from_ref = format_table_ref(owner, table, None)?;
    let wm = quote_ident(watermark_col)?;
    Ok(format!("SELECT MAX({wm}) * :1 FROM {from_ref}"))
}

/// Build `SAMPLE BLOCK (p)` + `NTILE(n)` query for computing split boundaries (design 7.3).
pub fn build_sample_block_ntile_sql(
    owner: &str,
    table: &str,
    partition: Option<&str>,
    key_expr: &str,
    sample_pct: f64,
    seed: u32,
    num_chunks: usize,
) -> Result<String> {
    if num_chunks < 2 {
        return Err(Error::InvalidInput("num_chunks must be >= 2".into()));
    }
    let from_ref = format_table_ref(owner, table, partition)?;
    // Oracle SAMPLE requires a literal percentage. Round up to a fixed shape so
    // normal statistics changes reuse SQL and never reduce the requested sample.
    let pct = [
        0.001, 0.002, 0.005, 0.01, 0.02, 0.05, 0.1, 0.2, 0.5, 1.0, 2.0, 5.0, 10.0, 20.0, 50.0,
        99.99,
    ]
    .into_iter()
    .find(|&p| p >= sample_pct)
    .unwrap_or(99.99);
    let select_min = if key_expr == "ROWID" {
        "ROWIDTOCHAR(MIN(k))"
    } else {
        "MIN(k)"
    };
    let where_not_null = if key_expr == "ROWID" {
        ""
    } else {
        " WHERE k_not_null_placeholder"
    };
    let inner_where = if where_not_null.is_empty() {
        String::new()
    } else {
        format!(" WHERE {key_expr} IS NOT NULL")
    };
    Ok(format!(
        "SELECT {select_min} FROM (\
           SELECT {key_expr} AS k, NTILE(:1) OVER (ORDER BY {key_expr}) AS nt \
           FROM {from_ref} SAMPLE BLOCK ({pct:.4}) SEED ({seed}){inner_where}\
         ) GROUP BY nt ORDER BY nt"
    ))
}

/// Build `/*+ INDEX_FFS */` + `NTILE(n)` query for index fast full scan chunking (design 7.3).
pub fn build_index_ffs_ntile_sql(
    owner: &str,
    table: &str,
    partition: Option<&str>,
    index_name: &str,
    column_name: &str,
    num_chunks: usize,
) -> Result<String> {
    if num_chunks == 0 {
        return Err(Error::InvalidInput("num_chunks must be >= 1".into()));
    }
    let from_ref = format_table_ref(owner, table, partition)?;
    let idx = validate_ident(index_name)?;
    let col = quote_ident(column_name)?;
    Ok(format!(
        "SELECT MIN(k) FROM (\
           SELECT /*+ INDEX_FFS(t {idx}) */ {col} AS k, \
                  NTILE(:1) OVER (ORDER BY {col}) AS nt \
           FROM {from_ref} t \
           WHERE {col} IS NOT NULL\
         ) GROUP BY nt ORDER BY nt"
    ))
}

/// `SELECT MIN(serial), MAX(serial)` for the serial-id binary search (index-only).
pub fn build_serial_minmax_query(
    owner: &str,
    cdc_table: &str,
    cdc: &CdcColumnNames,
) -> Result<String> {
    let from_ref = format_table_ref(owner, cdc_table, None)?;
    let serial = quote_ident(&cdc.serial_id)?;
    Ok(format!(
        "SELECT MIN({serial}), MAX({serial}) FROM {from_ref}"
    ))
}

/// First `(serial, created_at)` with `serial >= :1` (one index range probe).
pub fn build_serial_probe_query(
    owner: &str,
    cdc_table: &str,
    cdc: &CdcColumnNames,
    created_at_type: &OracleColumnType,
) -> Result<String> {
    let from_ref = format_table_ref(owner, cdc_table, None)?;
    let serial = quote_ident(&cdc.serial_id)?;
    let created = select_item(&ReadColumn {
        name: cdc.created_at.clone(),
        oracle_type: created_at_type.clone(),
        arrow_type: arrow::datatypes::DataType::Null,
    })?;
    Ok(format!(
        "SELECT {serial}, {created} FROM {from_ref} \
         WHERE {serial} >= :1 ORDER BY {serial} FETCH FIRST 1 ROWS ONLY"
    ))
}

/// Target CDC table descriptor for change-probe queries (design 2.6).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ChangeProbeTarget {
    /// Logical identifier returned as the first column (e.g. `mfg__mfg_lot_hist`).
    pub tag: String,
    pub owner: String,
    pub cdc_table: String,
    /// Oracle serial column of the CDC table (default `SERIAL_ID`).
    pub serial_column: String,
}

impl ChangeProbeTarget {
    pub fn new(
        tag: impl Into<String>,
        owner: impl Into<String>,
        cdc_table: impl Into<String>,
    ) -> Self {
        Self {
            tag: tag.into(),
            owner: owner.into(),
            cdc_table: cdc_table.into(),
            serial_column: CdcColumnNames::default().serial_id,
        }
    }
}

/// Build bounded grouped change probes. Only table and column identifiers are interpolated.
pub fn build_change_probe_queries(
    targets: &[ChangeProbeTarget],
    group_size: usize,
) -> Result<Vec<SqlQuery<String>>> {
    if group_size == 0 {
        return Err(Error::InvalidInput(
            "change probe group_size must be positive".into(),
        ));
    }
    targets
        .chunks(group_size.min(32))
        .map(|group| {
            let mut branches = Vec::with_capacity(group.len());
            let mut tags = Vec::with_capacity(group.len());
            for t in group {
                if t.tag.is_empty() || t.tag.len() > 4000 || t.tag.contains('\0') {
                    return Err(Error::InvalidInput("invalid change-probe tag".into()));
                }
                let table_ref = format_table_ref(&t.owner, &t.cdc_table, None)?;
                let serial = quote_ident(&t.serial_column)?;
                tags.push(t.tag.clone());
                branches.push(format!(
                    "SELECT :{} AS tbl_tag, MAX({serial}) AS max_serial FROM {table_ref}",
                    tags.len()
                ));
            }
            Ok((branches.join(" UNION ALL "), tags))
        })
        .collect()
}

/// Supported bucket width in seconds for time-capture settlement counts.
///
/// Restricted to 60 s (`TRUNC(..., 'MI')`) so bucket truncation is exact and
/// guaranteed index-only for `DATE`, `TIMESTAMP`, and `TIMESTAMP WITH [LOCAL] TIME ZONE`.
pub const TIME_CDC_BUCKET_SECS: u64 = 60;

/// Format the SELECT list for time-mode CDC reads, mapping [`CDC_ROWID_ALIAS`]
/// to `ROWIDTOCHAR(ROWID) AS "CDC_ROWID"` and all other columns via [`select_item`].
pub fn format_time_cdc_select_list(columns: &[ReadColumn]) -> Result<String> {
    if columns.is_empty() {
        return Err(Error::InvalidInput("column list must not be empty".into()));
    }
    let items: Vec<String> = columns
        .iter()
        .map(|col| {
            if col.name.eq_ignore_ascii_case(CDC_ROWID_ALIAS) {
                Ok(format!("ROWIDTOCHAR(ROWID) AS \"{CDC_ROWID_ALIAS}\""))
            } else {
                select_item(col)
            }
        })
        .collect::<Result<_>>()?;
    Ok(items.join(", "))
}

/// Bound for a `TIMESTAMP WITH LOCAL TIME ZONE` column from a plain UTC bind `:{bind}`:
/// `CAST(FROM_TZ(:n, 'UTC') AS TIMESTAMP WITH LOCAL TIME ZONE)`.
///
/// Why this is exact and does not depend on the session or database time zone:
/// - Oracle stores an LTZ value as an absolute instant normalised to `DBTIMEZONE`, and compares
///   two LTZ values by that normalised value; the session time zone only affects display and
///   conversion to or from zoneless types.
/// - `FROM_TZ(:n, 'UTC')` is an absolute instant (a fixed `+00:00` offset, no DST), and the
///   `CAST` to LTZ keeps the instant (it normalises to `DBTIMEZONE`, it does not go through the
///   session's wall clock), so a DST gap or overlap in the session zone cannot shift it.
/// - Both sides are then the same type, so Oracle compares the column as stored and can
///   range-scan its index. The previous form, `"COL" > FROM_TZ(:n, 'UTC')`, compared the column
///   as `TIMESTAMP WITH TIME ZONE`, which converts every column value first and rules out an
///   index range scan (a full scan of the index or table on every read).
///
/// The binds are microsecond UTC instants, so the default LTZ precision (6) of the `CAST`
/// does not round them. Live tests (`time_capture_it`) check that both forms select exactly
/// the same rows across DST changes in non-UTC session time zones.
fn ltz_utc_bound(bind: usize) -> String {
    format!("CAST(FROM_TZ(:{bind}, 'UTC') AS TIMESTAMP WITH LOCAL TIME ZONE)")
}

/// Indexed predicate expression and bind wrapper for a time-mode `created_at` column.
///
/// - `TIMESTAMP WITH TIME ZONE`: Oracle indexes the hidden `SYS_EXTRACT_UTC(col)`
///   virtual column, so predicates use `SYS_EXTRACT_UTC("COL") > :1` with plain UTC binds.
/// - `TIMESTAMP WITH LOCAL TIME ZONE`: Oracle indexes `"COL"` directly, so predicates
///   use `"COL" > CAST(FROM_TZ(:1, 'UTC') AS TIMESTAMP WITH LOCAL TIME ZONE)` with plain UTC
///   binds. See [`ltz_utc_bound`] for why this compares absolute instants.
/// - `TIMESTAMP` / `DATE`: predicates use `"COL" > :1` with source-TZ naive binds.
fn time_cdc_range_predicate(
    created_col: &str,
    created_at_type: &OracleColumnType,
) -> Result<String> {
    let q = quote_ident(created_col)?;
    match created_at_type {
        OracleColumnType::TimestampTz { .. } => Ok(format!(
            "SYS_EXTRACT_UTC({q}) > :1 AND SYS_EXTRACT_UTC({q}) <= :2"
        )),
        OracleColumnType::TimestampLtz { .. } => Ok(format!(
            "{q} > {} AND {q} <= {}",
            ltz_utc_bound(1),
            ltz_utc_bound(2)
        )),
        OracleColumnType::Timestamp { .. } | OracleColumnType::Date => {
            Ok(format!("{q} > :1 AND {q} <= :2"))
        }
        other => Err(Error::InvalidInput(format!(
            "time-mode created_at column {created_col} must be DATE or TIMESTAMP, found {other:?}"
        ))),
    }
}

/// Optimizer hint pinning the time-mode range statements to an index range scan on the
/// `created_at` index (table alias `q`), so a cursor first parsed with a wide window, or with
/// missing / stale / empty statistics, cannot flip to a full or fast full scan for every later
/// sweep (measured in `docs/bench/oracle-load-baseline.md`, "Settle query plan flip").
///
/// - `TIMESTAMP` / `DATE` / `TIMESTAMP WITH LOCAL TIME ZONE`: `/*+ INDEX_RS_ASC(q ("COL")) */`,
///   the column-list form, so the index name does not matter (any index leading on
///   `created_at`).
/// - `TIMESTAMP WITH TIME ZONE`: `/*+ INDEX_RS_ASC(q) */`. The index key is Oracle's hidden
///   `SYS_EXTRACT_UTC(col)` virtual column, which a column-list hint cannot name (Oracle
///   ignores it), so the generic form asks for a range scan of any usable index; the predicate
///   only matches the `created_at` index.
/// - `TIMESTAMP WITH LOCAL TIME ZONE`: the column-list form too; the index is on the column
///   itself, and the bounds are LTZ values ([`ltz_utc_bound`]), so it can be range-scanned.
///
/// The hint is constant per column type and table, so each statement keeps one text.
fn time_cdc_index_hint(created_col: &str, created_at_type: &OracleColumnType) -> Result<String> {
    let q = quote_ident(created_col)?;
    match created_at_type {
        OracleColumnType::Timestamp { .. }
        | OracleColumnType::Date
        | OracleColumnType::TimestampLtz { .. } => Ok(format!("/*+ INDEX_RS_ASC(q ({q})) */ ")),
        OracleColumnType::TimestampTz { .. } => Ok("/*+ INDEX_RS_ASC(q) */ ".to_string()),
        other => Err(Error::InvalidInput(format!(
            "time-mode created_at column {created_col} must be DATE or TIMESTAMP, found {other:?}"
        ))),
    }
}

/// Index-only 60 s bucket expression for `created_at`.
///
/// - `TIMESTAMP WITH [LOCAL] TIME ZONE`: `TRUNC(SYS_EXTRACT_UTC("COL"), 'MI')`
/// - `TIMESTAMP` / `DATE`: `TRUNC("COL", 'MI')`
fn time_cdc_bucket_expr(
    created_col: &str,
    created_at_type: &OracleColumnType,
    bucket_secs: u64,
) -> Result<String> {
    if bucket_secs != TIME_CDC_BUCKET_SECS {
        return Err(Error::InvalidInput(format!(
            "time-mode bucket_secs must be {TIME_CDC_BUCKET_SECS} (got {bucket_secs})"
        )));
    }
    let q = quote_ident(created_col)?;
    match created_at_type {
        OracleColumnType::TimestampTz { .. } | OracleColumnType::TimestampLtz { .. } => {
            Ok(format!("TRUNC(SYS_EXTRACT_UTC({q}), 'MI')"))
        }
        OracleColumnType::Timestamp { .. } | OracleColumnType::Date => {
            Ok(format!("TRUNC({q}, 'MI')"))
        }
        other => Err(Error::InvalidInput(format!(
            "time-mode created_at column {created_col} must be DATE or TIMESTAMP, found {other:?}"
        ))),
    }
}

/// Index-only `MAX(...)` expression for time-mode change probes and purge partition stats.
pub(crate) fn time_cdc_max_expr(
    created_col: &str,
    created_at_type: &OracleColumnType,
) -> Result<String> {
    let q = quote_ident(created_col)?;
    match created_at_type {
        OracleColumnType::TimestampTz { .. } => Ok(format!("MAX(SYS_EXTRACT_UTC({q}))")),
        OracleColumnType::TimestampLtz { scale } => Ok(format!(
            "SYS_EXTRACT_UTC(CAST(MAX({q}) AS TIMESTAMP({}) WITH TIME ZONE))",
            (*scale).min(9)
        )),
        OracleColumnType::Timestamp { .. } | OracleColumnType::Date => Ok(format!("MAX({q})")),
        other => Err(Error::InvalidInput(format!(
            "time-mode created_at column {created_col} must be DATE or TIMESTAMP, found {other:?}"
        ))),
    }
}

/// Indexed `< :bind` predicate for time-mode purge (`SYS_EXTRACT_UTC` for `TIMESTAMP WITH TIME ZONE`,
/// [`ltz_utc_bound`] for `TIMESTAMP WITH LOCAL TIME ZONE`, direct column otherwise).
pub(crate) fn time_cdc_created_lt_predicate(
    created_col: &str,
    created_at_type: &OracleColumnType,
    bind: usize,
) -> Result<String> {
    let q = quote_ident(created_col)?;
    match created_at_type {
        OracleColumnType::TimestampTz { .. } => Ok(format!("SYS_EXTRACT_UTC({q}) < :{bind}")),
        OracleColumnType::TimestampLtz { .. } => Ok(format!("{q} < {}", ltz_utc_bound(bind))),
        OracleColumnType::Timestamp { .. } | OracleColumnType::Date => Ok(format!("{q} < :{bind}")),
        other => Err(Error::InvalidInput(format!(
            "time-mode created_at column {created_col} must be DATE or TIMESTAMP, found {other:?}"
        ))),
    }
}

/// The database's current SCN, for the preflight of the time-capture SCN sequence layout (SCN
/// below `2^48`, `dse_core::seq::SCN_LAYOUT_MAX_SCN`). `TIMESTAMP_TO_SCN` needs no grant (the
/// reader has no `DBMS_FLASHBACK`); its few-second granularity does not matter for that bound.
/// One row, no binds.
pub fn build_current_scn_query() -> String {
    "SELECT TIMESTAMP_TO_SCN(SYSTIMESTAMP) FROM DUAL".to_string()
}

/// Build the fast-path time-mode CDC range read query:
/// `SELECT ROWIDTOCHAR(ROWID) AS "CDC_ROWID", ... FROM owner.cdc WHERE created > :1 AND created <= :2`
/// (no `ORDER BY`; 2 binds: `:1` = lo, `:2` = hi).
pub fn build_time_cdc_range_query(
    owner: &str,
    cdc_table: &str,
    columns: &[ReadColumn],
    created_col: &str,
    created_at_type: &OracleColumnType,
) -> Result<String> {
    let select_cols = format_time_cdc_select_list(columns)?;
    let from_ref = format_table_ref(owner, cdc_table, None)?;
    let pred = time_cdc_range_predicate(created_col, created_at_type)?;
    let hint = time_cdc_index_hint(created_col, created_at_type)?;
    Ok(format!(
        "SELECT {hint}{select_cols} FROM {from_ref} q WHERE {pred}"
    ))
}

/// Build the index-only bucket-count settlement query over `(:1, :2]` (2 binds).
pub fn build_time_cdc_bucket_count_query(
    owner: &str,
    cdc_table: &str,
    created_col: &str,
    created_at_type: &OracleColumnType,
    bucket_secs: u64,
) -> Result<String> {
    time_cdc_bucket_query(
        owner,
        cdc_table,
        created_col,
        created_at_type,
        bucket_secs,
        false,
    )
}

/// Index-only minute digest of the physical ROWIDs returned by the exact lookup.
pub fn build_time_cdc_bucket_digest_query(
    owner: &str,
    cdc_table: &str,
    created_col: &str,
    created_at_type: &OracleColumnType,
    bucket_secs: u64,
) -> Result<String> {
    time_cdc_bucket_query(
        owner,
        cdc_table,
        created_col,
        created_at_type,
        bucket_secs,
        true,
    )
}

fn time_cdc_bucket_query(
    owner: &str,
    cdc_table: &str,
    created_col: &str,
    created_at_type: &OracleColumnType,
    bucket_secs: u64,
    digest: bool,
) -> Result<String> {
    // Sum 60-bit MD5 prefixes modulo 2^60. Both intermediate sums are exact.
    let digest_sql = if digest {
        ", MOD(SUM(TO_NUMBER(SUBSTR(RAWTOHEX(STANDARD_HASH(ROWIDTOCHAR(ROWID), 'MD5')), 1, 15), 'XXXXXXXXXXXXXXX')), :3) AS row_digest"
    } else {
        ""
    };
    let from_ref = format_table_ref(owner, cdc_table, None)?;
    let pred = time_cdc_range_predicate(created_col, created_at_type)?;
    let bucket = time_cdc_bucket_expr(created_col, created_at_type, bucket_secs)?;
    let hint = time_cdc_index_hint(created_col, created_at_type)?;
    Ok(format!(
        "SELECT {hint}{bucket} AS bucket_ts, COUNT(*) AS row_cnt{digest_sql} \
         FROM {from_ref} q \
         WHERE {pred} \
         GROUP BY {bucket}"
    ))
}

/// Build the index-only ROWID list query over `(:1, :2]` capped by `ROWNUM <= :3` (3 binds).
///
/// Callers pass `limit + 1` as `:3` to detect truncation without a second query.
pub fn build_time_cdc_rowid_list_query(
    owner: &str,
    cdc_table: &str,
    created_col: &str,
    created_at_type: &OracleColumnType,
) -> Result<String> {
    let from_ref = format_table_ref(owner, cdc_table, None)?;
    let pred = time_cdc_range_predicate(created_col, created_at_type)?;
    let hint = time_cdc_index_hint(created_col, created_at_type)?;
    Ok(format!(
        "SELECT {hint}ROWIDTOCHAR(ROWID) \
         FROM {from_ref} q \
         WHERE {pred} AND ROWNUM <= :3"
    ))
}

/// Build bounded backfill queries fetching rows by `ROWID IN (CHARTOROWID(:1), ...)`
/// padded to [`IN_BIND_BUCKETS`] (16 / 64 / 256).
pub fn build_time_cdc_fetch_by_rowid_queries(
    owner: &str,
    cdc_table: &str,
    columns: &[ReadColumn],
    rowids: &[String],
) -> Result<Vec<SqlQuery<String>>> {
    if rowids.is_empty() {
        return Ok(Vec::new());
    }
    for rid in rowids {
        if rid.is_empty() || rid.len() > 64 || rid.contains('\0') {
            return Err(Error::InvalidInput(format!(
                "invalid Oracle ROWID: '{rid}'"
            )));
        }
    }
    let select_cols = format_time_cdc_select_list(columns)?;
    let from_ref = format_table_ref(owner, cdc_table, None)?;
    let mut out = Vec::new();
    for binds in padded_batches_cloned(rowids, IN_BIND_BUCKETS) {
        let in_list = (1..=binds.len())
            .map(|i| format!("CHARTOROWID(:{i})"))
            .collect::<Vec<_>>()
            .join(", ");
        let sql = format!("SELECT {select_cols} FROM {from_ref} WHERE ROWID IN ({in_list})");
        out.push((sql, binds));
    }
    Ok(out)
}

/// Build a capped index-only row count estimate over `(:1, :2]` for range splitting
/// (`ROWNUM <= :3`; 3 binds).
pub fn build_time_cdc_range_estimate_query(
    owner: &str,
    cdc_table: &str,
    created_col: &str,
    created_at_type: &OracleColumnType,
) -> Result<String> {
    let from_ref = format_table_ref(owner, cdc_table, None)?;
    let pred = time_cdc_range_predicate(created_col, created_at_type)?;
    let hint = time_cdc_index_hint(created_col, created_at_type)?;
    Ok(format!(
        "SELECT {hint}COUNT(*) FROM {from_ref} q WHERE {pred} AND ROWNUM <= :3"
    ))
}

/// Build the per-table time-mode poll probe: Oracle's clock and the index-only
/// `MAX(created_at)` in one statement, no binds:
/// `SELECT SYS_EXTRACT_UTC(SYSTIMESTAMP), <max expr> FROM owner.cdc`.
/// The first column is UTC; the second is read like the change probe's (UTC for zoned types,
/// source-time-zone naive for `TIMESTAMP` / `DATE`).
pub fn build_time_cdc_probe_query(
    owner: &str,
    cdc_table: &str,
    created_col: &str,
    created_at_type: &OracleColumnType,
) -> Result<String> {
    let from_ref = format_table_ref(owner, cdc_table, None)?;
    let max_expr = time_cdc_max_expr(created_col, created_at_type)?;
    // The clock in the column's native coordinates (like `time_cdc_max_expr`): UTC for zoned
    // columns, the server's wall clock for TZ-naive TIMESTAMP / DATE (what a trigger's
    // `v_ts TIMESTAMP := SYSTIMESTAMP` stores).
    let now_expr = if created_at_type.has_explicit_tz() {
        "SYS_EXTRACT_UTC(SYSTIMESTAMP)"
    } else {
        "CAST(SYSTIMESTAMP AS TIMESTAMP)"
    };
    Ok(format!(
        "SELECT {now_expr} AS db_now, {max_expr} AS max_created_at FROM {from_ref}"
    ))
}

/// Target CDC table descriptor for time-mode `MAX(created_at)` change-probe queries.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TimeChangeProbeTarget {
    pub tag: String,
    pub owner: String,
    pub cdc_table: String,
    pub created_at_column: String,
    pub created_at_type: OracleColumnType,
}

impl TimeChangeProbeTarget {
    pub fn new(
        tag: impl Into<String>,
        owner: impl Into<String>,
        cdc_table: impl Into<String>,
        created_at_column: impl Into<String>,
        created_at_type: OracleColumnType,
    ) -> Self {
        Self {
            tag: tag.into(),
            owner: owner.into(),
            cdc_table: cdc_table.into(),
            created_at_column: created_at_column.into(),
            created_at_type,
        }
    }
}

/// Build bounded grouped `UNION ALL` change-probe queries for time-mode CDC tables.
///
/// Each branch uses an index-only `MAX` expression (`MAX(SYS_EXTRACT_UTC(col))` for
/// `TIMESTAMP WITH TIME ZONE`) and binds the tag as `:i`.
pub fn build_time_cdc_change_probe_queries(
    targets: &[TimeChangeProbeTarget],
    group_size: usize,
) -> Result<Vec<SqlQuery<String>>> {
    if group_size == 0 {
        return Err(Error::InvalidInput(
            "change probe group_size must be positive".into(),
        ));
    }
    targets
        .chunks(group_size.min(32))
        .map(|group| {
            let mut branches = Vec::with_capacity(group.len());
            let mut tags = Vec::with_capacity(group.len());
            for t in group {
                if t.tag.is_empty() || t.tag.len() > 4000 || t.tag.contains('\0') {
                    return Err(Error::InvalidInput("invalid change-probe tag".into()));
                }
                let table_ref = format_table_ref(&t.owner, &t.cdc_table, None)?;
                let max_expr = time_cdc_max_expr(&t.created_at_column, &t.created_at_type)?;
                tags.push(t.tag.clone());
                branches.push(format!(
                    "SELECT :{} AS tbl_tag, {max_expr} AS max_created_at FROM {table_ref}",
                    tags.len()
                ));
            }
            Ok((branches.join(" UNION ALL "), tags))
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow::datatypes::DataType;
    use serde_json::json;

    fn rc(names: &[&str]) -> Vec<ReadColumn> {
        names
            .iter()
            .map(|n| ReadColumn {
                name: (*n).into(),
                oracle_type: OracleColumnType::Varchar2 { byte_len: 10 },
                arrow_type: DataType::Utf8,
            })
            .collect()
    }

    #[test]
    fn zoned_timestamps_are_extracted_as_utc_on_the_server() {
        let mut cols = rc(&["ID"]);
        cols.push(ReadColumn {
            name: "seen_at".into(),
            oracle_type: OracleColumnType::TimestampLtz { scale: 3 },
            arrow_type: DataType::Timestamp(
                arrow::datatypes::TimeUnit::Microsecond,
                Some("UTC".into()),
            ),
        });
        assert_eq!(
            format_select_list(&cols).unwrap(),
            "\"ID\", SYS_EXTRACT_UTC(CAST(\"SEEN_AT\" AS TIMESTAMP(3) WITH TIME ZONE)) AS \"SEEN_AT\""
        );
        cols[1].oracle_type = OracleColumnType::TimestampTz { scale: 6 };
        assert_eq!(
            select_item(&cols[1]).unwrap(),
            "SYS_EXTRACT_UTC(\"SEEN_AT\") AS \"SEEN_AT\""
        );
        assert!(format_select_list(&[]).is_err());
        assert!(format_select_list(&rc(&["X\" FROM DUAL --"])).is_err());
    }

    #[test]
    fn snapshot_queries_handle_open_ended_and_null_splits() {
        let cols = rc(&["LOT_ID", "SEQ_NO"]);

        let (sql, binds) = build_snapshot_query(
            "mfg",
            "lot_hist",
            &cols,
            None,
            &SplitPayload::RowId {
                lower: None,
                upper: Some("AAAS1aAAEAAAAADAAA".into()),
            },
        )
        .unwrap();
        assert_eq!(
            sql,
            "SELECT \"LOT_ID\", \"SEQ_NO\" FROM \"MFG\".\"LOT_HIST\" WHERE ROWID < CHARTOROWID(:1)"
        );
        assert_eq!(binds.len(), 1);

        let mut txn_cols = cols.clone();
        txn_cols.push(ReadColumn {
            name: "TXN_ID".into(),
            oracle_type: OracleColumnType::Number {
                precision: Some(12),
                scale: Some(0),
            },
            arrow_type: DataType::Int64,
        });
        let (sql2, binds2) = build_snapshot_query(
            "mfg",
            "prod_txn",
            &txn_cols,
            Some("p_2026_01"),
            &SplitPayload::Index {
                column: "TXN_ID".into(),
                lower: Some(json!(100)),
                upper: Some(json!(200)),
            },
        )
        .unwrap();
        assert_eq!(
            sql2,
            "SELECT \"LOT_ID\", \"SEQ_NO\", \"TXN_ID\" FROM \"MFG\".\"PROD_TXN\" PARTITION (\"P_2026_01\") WHERE \"TXN_ID\" >= :1 AND \"TXN_ID\" < :2"
        );
        assert_eq!(binds2, vec![BindValue::Int(100), BindValue::Int(200)]);

        let (sql3, binds3) = build_snapshot_query(
            "mfg",
            "lot_hist",
            &cols,
            None,
            &SplitPayload::Null {
                column: "QTY".into(),
            },
        )
        .unwrap();
        assert_eq!(
            sql3,
            "SELECT \"LOT_ID\", \"SEQ_NO\" FROM \"MFG\".\"LOT_HIST\" WHERE \"QTY\" IS NULL"
        );
        assert!(binds3.is_empty());
    }

    #[test]
    fn cdc_holes_queries_chunk_large_in_lists_and_build_between() {
        let cols = rc(&["SERIAL_ID", "OP_TYPE"]);
        let big_ids: Vec<u64> = (1..=1005).collect();
        let cdc = CdcColumnNames::default();
        let in_qs =
            build_cdc_holes_queries("mfg", "lot_hist_cdc", &cols, &cdc, &QueryPlan::In(big_ids))
                .unwrap();
        assert_eq!(in_qs.len(), 4);
        assert!(in_qs.iter().all(|q| q.1.len() == 256));
        assert_eq!(in_qs.last().unwrap().1.last(), Some(&1005));
        assert!(in_qs[0].0.contains("\"SERIAL_ID\" IN (:1, :2"));

        let btw_qs = build_cdc_holes_queries(
            "mfg",
            "lot_hist_cdc",
            &cols,
            &cdc,
            &QueryPlan::Between(vec![(10, 20), (50, 100)]),
        )
        .unwrap();
        assert_eq!(btw_qs.len(), 1);
        assert!(
            btw_qs[0]
                .0
                .contains("(\"SERIAL_ID\" BETWEEN :1 AND :2) OR (\"SERIAL_ID\" BETWEEN :3 AND :4)")
        );
        assert_eq!(btw_qs[0].1, vec![10, 20, 50, 100, 50, 100, 50, 100]);
    }

    #[test]
    fn holes_and_planning_have_bounded_query_shapes() {
        let mut in_sql = std::collections::BTreeSet::new();
        let mut range_sql = std::collections::BTreeSet::new();
        let mut planning_sql = std::collections::BTreeSet::new();
        let columns = rc(&["SERIAL_ID", "OP_TYPE"]);
        let cdc = CdcColumnNames::default();
        for len in 1..=2049 {
            let ids = (20_000..20_000 + len).collect::<Vec<_>>();
            for (sql, binds) in
                build_cdc_holes_queries("mfg", "cdc", &columns, &cdc, &QueryPlan::In(ids.clone()))
                    .unwrap()
            {
                assert!(binds.len() <= ORACLE_MAX_IN_LIST);
                assert_eq!(sql.matches(':').count(), binds.len());
                assert!(!sql.contains("20000"));
                in_sql.insert(sql);
            }
            for (sql, binds) in build_cdc_holes_queries(
                "mfg",
                "cdc",
                &columns,
                &cdc,
                &QueryPlan::Between(ids.into_iter().map(|id| (id * 3, id * 3 + 1)).collect()),
            )
            .unwrap()
            {
                assert!(binds.len() <= 32);
                assert_eq!(sql.matches(':').count(), binds.len());
                range_sql.insert(sql);
            }
            planning_sql.insert(
                build_sample_block_ntile_sql(
                    "mfg",
                    "t",
                    None,
                    "ROWID",
                    len as f64 / 21.0,
                    7,
                    len as usize + 1,
                )
                .unwrap(),
            );
        }
        assert_eq!(in_sql.len(), 3);
        assert_eq!(range_sql.len(), 3);
        assert!(planning_sql.len() <= 16);
    }

    #[test]
    fn change_probe_groups_union_all_queries() {
        let mut t3 = ChangeProbeTarget::new("t3", "mfg", "prod_txn_cdc");
        t3.serial_column = "chg_no".into();
        let targets = vec![
            ChangeProbeTarget::new("t1", "mfg", "lot_hist_cdc"),
            ChangeProbeTarget::new("t2", "mfg", "work_order_cdc"),
            t3,
        ];
        let qs = build_change_probe_queries(&targets, 2).unwrap();
        assert_eq!(qs.len(), 2);
        assert!(qs[0].0.contains("UNION ALL"));
        assert!(!qs[1].0.contains("UNION ALL"));
        assert_eq!(
            qs[1].0,
            "SELECT :1 AS tbl_tag, MAX(\"CHG_NO\") AS max_serial FROM \"MFG\".\"PROD_TXN_CDC\""
        );
        let mut bad = ChangeProbeTarget::new("x'; DROP", "mfg", "t");
        let quoted = build_change_probe_queries(std::slice::from_ref(&bad), 1).unwrap();
        assert!(!quoted[0].0.contains(&bad.tag));
        assert_eq!(quoted[0].1, vec![bad.tag.clone()]);
        bad.tag = "ok".into();
        bad.serial_column = "A\"B".into();
        assert!(build_change_probe_queries(&[bad], 1).is_err());
        assert!(build_change_probe_queries(&[], 0).is_err());
    }

    fn custom_cdc() -> CdcColumnNames {
        CdcColumnNames {
            serial_id: "chg_no".into(),
            op_type: "chg_op".into(),
            created_at: "chg_at".into(),
        }
    }

    #[test]
    fn cdc_queries_order_by_serial_then_op() {
        let cols = rc(&["LOT_ID", "SERIAL_ID", "OP_TYPE"]);
        let cdc = CdcColumnNames::default();
        assert_eq!(
            build_cdc_tail_query("mfg", "lot_hist_cdc", &cols, &cdc).unwrap(),
            "SELECT \"LOT_ID\", \"SERIAL_ID\", \"OP_TYPE\" FROM \"MFG\".\"LOT_HIST_CDC\" \
             WHERE \"SERIAL_ID\" > :1 ORDER BY \"SERIAL_ID\", \"OP_TYPE\" FETCH FIRST :2 ROWS ONLY"
        );
        assert_eq!(
            build_cdc_exact_serial_query("mfg", "lot_hist_cdc", &cols, &cdc).unwrap(),
            "SELECT \"LOT_ID\", \"SERIAL_ID\", \"OP_TYPE\" FROM \"MFG\".\"LOT_HIST_CDC\" \
             WHERE \"SERIAL_ID\" = :1 ORDER BY \"SERIAL_ID\", \"OP_TYPE\""
        );
        let (sql, binds) =
            build_cdc_serial_range_query("mfg", "c", &cols, &cdc, Some(10), Some(20)).unwrap();
        assert_eq!(
            sql,
            "SELECT \"LOT_ID\", \"SERIAL_ID\", \"OP_TYPE\" FROM \"MFG\".\"C\" \
             WHERE \"SERIAL_ID\" >= :1 AND \"SERIAL_ID\" < :2 ORDER BY \"SERIAL_ID\", \"OP_TYPE\""
        );
        assert_eq!(binds, vec![BindValue::Uint(10), BindValue::Uint(20)]);
        let (open, none) =
            build_cdc_serial_range_query("mfg", "c", &cols, &cdc, None, None).unwrap();
        assert!(!open.contains("WHERE"));
        assert!(none.is_empty());
        let (upper_only, b) =
            build_cdc_serial_range_query("mfg", "c", &cols, &cdc, None, Some(5)).unwrap();
        assert!(upper_only.contains("WHERE \"SERIAL_ID\" < :1 ORDER"));
        assert_eq!(b, vec![BindValue::Uint(5)]);
    }

    #[test]
    fn cdc_queries_use_configured_oracle_cdc_columns() {
        let cols = rc(&["LOT_ID", "CHG_NO"]);
        let cdc = custom_cdc();
        let tail = build_cdc_tail_query("mfg", "lot_hist_cdc", &cols, &cdc).unwrap();
        assert!(tail.contains("WHERE \"CHG_NO\" > :1 ORDER BY \"CHG_NO\", \"CHG_OP\""));
        assert!(!tail.contains("SERIAL_ID"));
        let holes =
            build_cdc_holes_queries("mfg", "x", &cols, &cdc, &QueryPlan::In(vec![1, 2])).unwrap();
        assert!(holes[0].0.contains("\"CHG_NO\" IN (:1, :2,"));
        assert_eq!(
            build_serial_minmax_query("mfg", "x", &cdc).unwrap(),
            "SELECT MIN(\"CHG_NO\"), MAX(\"CHG_NO\") FROM \"MFG\".\"X\""
        );
        assert_eq!(
            build_serial_probe_query("mfg", "x", &cdc, &OracleColumnType::Timestamp { scale: 6 })
                .unwrap(),
            "SELECT \"CHG_NO\", \"CHG_AT\" FROM \"MFG\".\"X\" \
             WHERE \"CHG_NO\" >= :1 ORDER BY \"CHG_NO\" FETCH FIRST 1 ROWS ONLY"
        );
        let bad = CdcColumnNames {
            serial_id: "x; drop".into(),
            ..CdcColumnNames::default()
        };
        assert!(build_cdc_tail_query("mfg", "t", &cols, &bad).is_err());
        assert!(
            build_cdc_holes_queries("mfg", "t", &cols, &cdc, &QueryPlan::In(vec![]))
                .unwrap()
                .is_empty()
        );
    }

    #[test]
    fn incremental_query_and_identifier_safety() {
        let cols = rc(&["ID", "LAST_UPDATE_TIME"]);
        assert_eq!(
            build_incremental_query(
                "mfg",
                "eqp_param",
                &cols,
                "last_update_time",
                &OracleColumnType::Date
            )
            .unwrap(),
            "SELECT \"ID\", \"LAST_UPDATE_TIME\" FROM \"MFG\".\"EQP_PARAM\" \
             WHERE \"LAST_UPDATE_TIME\" > :1 AND \"LAST_UPDATE_TIME\" <= :2"
        );
        assert!(
            build_incremental_query("mfg", "t", &cols, "a b", &OracleColumnType::Date).is_err()
        );
        assert!(build_incremental_query("mfg", "t", &[], "a", &OracleColumnType::Date).is_err());
        assert!(
            build_snapshot_query(
                "mfg",
                "t",
                &cols,
                None,
                &SplitPayload::Serial {
                    lower: None,
                    upper: None
                }
            )
            .is_err()
        );
        assert!(format_column_list(&["OK".into(), "BAD\"".into()]).is_err());
        assert!(format_table_ref("mfg", "t", Some("p 1")).is_err());
    }

    #[test]
    fn incremental_sql_omits_order_by() {
        let cols = rc(&["ID", "LAST_UPDATE_TIME"]);
        let sql = build_incremental_query(
            "mfg",
            "eqp_param",
            &cols,
            "last_update_time",
            &OracleColumnType::Date,
        )
        .unwrap();
        assert!(
            !sql.to_ascii_uppercase().contains("ORDER BY"),
            "incremental query must not sort in Oracle TEMP: {sql}"
        );
        assert!(sql.contains(":1") && sql.contains(":2"));
    }

    #[test]
    fn index_split_binds_dates_strings_and_numbers() {
        let mut cols = rc(&["A"]);
        cols.push(ReadColumn {
            name: "UPDATED_AT".into(),
            oracle_type: OracleColumnType::Date,
            arrow_type: DataType::Utf8,
        });
        let (sql, binds) = build_snapshot_query(
            "mfg",
            "t",
            &cols,
            None,
            &SplitPayload::Index {
                column: "UPDATED_AT".into(),
                lower: Some(json!("2026-03-08T02:30:00")),
                upper: Some(json!("2026-03-09 00:00:00")),
            },
        )
        .unwrap();
        assert_eq!(
            sql,
            "SELECT \"A\", \"UPDATED_AT\" FROM \"MFG\".\"T\" WHERE \"UPDATED_AT\" >= :1 AND \"UPDATED_AT\" < :2"
        );
        assert!(matches!(binds[0], BindValue::Timestamp(_)));
        assert!(matches!(binds[1], BindValue::Timestamp(_)));
        assert_eq!(
            BindValue::from_json(&json!(1.5)).unwrap(),
            BindValue::Float(1.5)
        );
        assert_eq!(
            BindValue::from_json(&json!(u64::MAX)).unwrap(),
            BindValue::Uint(u64::MAX)
        );
        assert!(BindValue::from_json(&json!(null)).is_err());
        assert!(
            BindValue::from_json(&json!("LOT-9")).is_err(),
            "a string that is not a timestamp needs its column type"
        );
        assert!(BindValue::from_json(&json!([1])).is_err());
    }

    /// Review C2: an index split on an `NVARCHAR2` / `NCHAR` column binds its bounds as
    /// `NVARCHAR2` (lossless on a non-Unicode database charset); `VARCHAR2` / `CHAR` bounds stay
    /// `VARCHAR2` and are never parsed as timestamps; ROWID bounds are ROWID binds.
    #[test]
    fn index_split_bounds_bind_by_the_split_column_type() {
        let col = |name: &str, oracle_type| ReadColumn {
            name: name.into(),
            oracle_type,
            arrow_type: DataType::Utf8,
        };
        let cols = vec![
            col("NV", OracleColumnType::NVarchar2 { char_len: 20 }),
            col("NC", OracleColumnType::NChar { char_len: 4 }),
            col("V", OracleColumnType::Varchar2 { byte_len: 20 }),
            col("C", OracleColumnType::Char { byte_len: 4 }),
        ];
        let bounds = |column: &str| {
            build_snapshot_query(
                "mfg",
                "t",
                &cols,
                None,
                &SplitPayload::Index {
                    column: column.into(),
                    lower: Some(json!("中α")),
                    upper: Some(json!("2026-03-08T02:30:00")),
                },
            )
            .map(|(_, b)| b)
        };
        for c in ["NV", "nc"] {
            assert_eq!(
                bounds(c).unwrap(),
                vec![
                    BindValue::NString("中α".into()),
                    BindValue::NString("2026-03-08T02:30:00".into())
                ],
                "{c}"
            );
        }
        for c in ["V", "C"] {
            assert_eq!(
                bounds(c).unwrap(),
                vec![
                    BindValue::String("中α".into()),
                    BindValue::String("2026-03-08T02:30:00".into())
                ],
                "{c}"
            );
        }
        let err = bounds("MISSING").unwrap_err().to_string();
        assert!(err.contains("MISSING"), "{err}");
        let (_, rid) = build_snapshot_query(
            "mfg",
            "t",
            &cols,
            None,
            &SplitPayload::RowId {
                lower: Some("AAAS1aAAEAAAAADAAA".into()),
                upper: None,
            },
        )
        .unwrap();
        assert_eq!(rid, vec![BindValue::Rowid("AAAS1aAAEAAAAADAAA".into())]);
    }

    /// Review rv-cursor2 M1: index split bounds of types without a matching bind are refused
    /// with the table, column and type; numeric text stays exact (`VARCHAR2` text, converted
    /// on the bind side); a date bound must be a timestamp.
    #[test]
    fn index_split_bounds_refuse_types_without_a_bind() {
        let num = OracleColumnType::Number {
            precision: None,
            scale: None,
        };
        assert_eq!(
            BindValue::index_bound(&json!("12345678901234567890.5"), &num, "MFG.T", "K").unwrap(),
            BindValue::String("12345678901234567890.5".into())
        );
        assert_eq!(
            BindValue::index_bound(&json!(42), &num, "MFG.T", "K").unwrap(),
            BindValue::Int(42)
        );
        for (v, ty) in [
            (json!("x"), OracleColumnType::Raw { byte_len: 16 }),
            (json!("x"), OracleColumnType::Unsupported("XMLTYPE".into())),
            (json!("LOT-9"), OracleColumnType::Date),
            (json!(5), OracleColumnType::Timestamp { scale: 6 }),
            (json!("abc"), num.clone()),
            (json!([1]), OracleColumnType::Varchar2 { byte_len: 4 }),
        ] {
            let err = BindValue::index_bound(&v, &ty, "MFG.T", "K")
                .unwrap_err()
                .to_string();
            assert!(
                err.contains("MFG.T.K") || err.contains("MFG.T") && err.contains("K"),
                "{err}"
            );
            assert!(err.contains(&format!("{ty:?}")), "{err}");
        }
    }

    /// rv-cursor3 L1: `binds_index_bounds` agrees with `index_bound` for every type.
    #[test]
    fn binds_index_bounds_matches_index_bound() {
        let cases = [
            (OracleColumnType::Varchar2 { byte_len: 4 }, json!("a")),
            (OracleColumnType::NVarchar2 { char_len: 4 }, json!("a")),
            (OracleColumnType::Char { byte_len: 4 }, json!("a")),
            (OracleColumnType::NChar { char_len: 4 }, json!("a")),
            (
                OracleColumnType::Number {
                    precision: Some(10),
                    scale: Some(0),
                },
                json!(1),
            ),
            (
                OracleColumnType::Float {
                    binary_precision: None,
                },
                json!(1.5),
            ),
            (OracleColumnType::BinaryFloat, json!(1.5)),
            (OracleColumnType::BinaryDouble, json!(1.5)),
            (OracleColumnType::Date, json!("2026-01-01T00:00:00")),
            (
                OracleColumnType::Timestamp { scale: 6 },
                json!("2026-01-01T00:00:00"),
            ),
            (
                OracleColumnType::TimestampTz { scale: 6 },
                json!("2026-01-01T00:00:00"),
            ),
            (
                OracleColumnType::TimestampLtz { scale: 6 },
                json!("2026-01-01T00:00:00"),
            ),
            (OracleColumnType::Raw { byte_len: 16 }, json!("0A0B")),
            (OracleColumnType::Unsupported("XMLTYPE".into()), json!("x")),
        ];
        for (ty, v) in cases {
            assert_eq!(
                BindValue::index_bound(&v, &ty, "T", "C").is_ok(),
                BindValue::binds_index_bounds(&ty),
                "{ty:?}"
            );
        }
    }

    #[test]
    fn sample_block_and_index_ffs_sql_format() {
        let sb =
            build_sample_block_ntile_sql("mfg", "lot_hist", None, "ROWID", 5.0, 7, 32).unwrap();
        assert!(sb.contains("SAMPLE BLOCK (5.0000) SEED (7)"));
        assert!(sb.contains("ROWIDTOCHAR(MIN(k))"));

        let ffs =
            build_index_ffs_ntile_sql("mfg", "work_order", None, "PK_WORK_ORDER", "ORDER_ID", 16)
                .unwrap();
        assert!(ffs.contains("/*+ INDEX_FFS(t PK_WORK_ORDER) */"));
        assert!(ffs.contains("NTILE(:1)"));
        assert_eq!(
            ffs,
            build_index_ffs_ntile_sql("mfg", "work_order", None, "PK_WORK_ORDER", "ORDER_ID", 1700)
                .unwrap()
        );
    }

    fn time_cdc_cols(created_ty: OracleColumnType, with_scn: bool) -> Vec<ReadColumn> {
        let mut cols = vec![
            ReadColumn {
                name: CDC_ROWID_ALIAS.into(),
                oracle_type: OracleColumnType::Varchar2 { byte_len: 32 },
                arrow_type: DataType::Utf8,
            },
            ReadColumn {
                name: "OP_TYPE".into(),
                oracle_type: OracleColumnType::Char { byte_len: 1 },
                arrow_type: DataType::Utf8,
            },
            ReadColumn {
                name: "CDC_CREATED_AT".into(),
                oracle_type: created_ty,
                arrow_type: DataType::Timestamp(
                    arrow::datatypes::TimeUnit::Microsecond,
                    Some("UTC".into()),
                ),
            },
        ];
        if with_scn {
            cols.push(ReadColumn {
                name: "CDC_SCN".into(),
                oracle_type: OracleColumnType::Number {
                    precision: Some(19),
                    scale: Some(0),
                },
                arrow_type: DataType::Int64,
            });
        }
        cols.extend(rc(&["ORDER_ID", "STATUS"]));
        cols
    }

    #[test]
    fn time_cdc_range_and_bucket_queries_exact_text_and_binds() {
        let ts = OracleColumnType::Timestamp { scale: 6 };
        let tstz = OracleColumnType::TimestampTz { scale: 6 };
        let tsltz = OracleColumnType::TimestampLtz { scale: 6 };

        // 2a. Fast range read (no ORDER BY, 2 binds)
        let q_ts = build_time_cdc_range_query(
            "mfg",
            "wo_cdc",
            &time_cdc_cols(ts.clone(), false),
            "CDC_CREATED_AT",
            &ts,
        )
        .unwrap();
        assert_eq!(
            q_ts,
            "SELECT /*+ INDEX_RS_ASC(q (\"CDC_CREATED_AT\")) */ ROWIDTOCHAR(ROWID) AS \"CDC_ROWID\", \"OP_TYPE\", \"CDC_CREATED_AT\", \"ORDER_ID\", \"STATUS\" \
             FROM \"MFG\".\"WO_CDC\" q \
             WHERE \"CDC_CREATED_AT\" > :1 AND \"CDC_CREATED_AT\" <= :2"
        );
        assert!(!q_ts.contains("ORDER BY"));

        let q_tstz = build_time_cdc_range_query(
            "mfg",
            "wo_cdc",
            &time_cdc_cols(tstz.clone(), true),
            "CDC_CREATED_AT",
            &tstz,
        )
        .unwrap();
        assert_eq!(
            q_tstz,
            "SELECT /*+ INDEX_RS_ASC(q) */ ROWIDTOCHAR(ROWID) AS \"CDC_ROWID\", \"OP_TYPE\", SYS_EXTRACT_UTC(\"CDC_CREATED_AT\") AS \"CDC_CREATED_AT\", \"CDC_SCN\", \"ORDER_ID\", \"STATUS\" \
             FROM \"MFG\".\"WO_CDC\" q \
             WHERE SYS_EXTRACT_UTC(\"CDC_CREATED_AT\") > :1 AND SYS_EXTRACT_UTC(\"CDC_CREATED_AT\") <= :2"
        );

        let q_tsltz = build_time_cdc_range_query(
            "mfg",
            "wo_cdc",
            &time_cdc_cols(tsltz.clone(), false),
            "CDC_CREATED_AT",
            &tsltz,
        )
        .unwrap();
        assert_eq!(
            q_tsltz,
            "SELECT /*+ INDEX_RS_ASC(q (\"CDC_CREATED_AT\")) */ ROWIDTOCHAR(ROWID) AS \"CDC_ROWID\", \"OP_TYPE\", SYS_EXTRACT_UTC(CAST(\"CDC_CREATED_AT\" AS TIMESTAMP(6) WITH TIME ZONE)) AS \"CDC_CREATED_AT\", \"ORDER_ID\", \"STATUS\" \
             FROM \"MFG\".\"WO_CDC\" q \
             WHERE \"CDC_CREATED_AT\" > CAST(FROM_TZ(:1, 'UTC') AS TIMESTAMP WITH LOCAL TIME ZONE) \
             AND \"CDC_CREATED_AT\" <= CAST(FROM_TZ(:2, 'UTC') AS TIMESTAMP WITH LOCAL TIME ZONE)"
        );

        // 2b. Bucket count (60s only, 2 binds)
        assert_eq!(
            build_time_cdc_bucket_count_query("mfg", "wo_cdc", "CDC_CREATED_AT", &ts, 60).unwrap(),
            "SELECT /*+ INDEX_RS_ASC(q (\"CDC_CREATED_AT\")) */ TRUNC(\"CDC_CREATED_AT\", 'MI') AS bucket_ts, COUNT(*) AS row_cnt \
             FROM \"MFG\".\"WO_CDC\" q \
             WHERE \"CDC_CREATED_AT\" > :1 AND \"CDC_CREATED_AT\" <= :2 \
             GROUP BY TRUNC(\"CDC_CREATED_AT\", 'MI')"
        );
        assert_eq!(
            build_time_cdc_bucket_count_query("mfg", "wo_cdc", "CDC_CREATED_AT", &tstz, 60)
                .unwrap(),
            "SELECT /*+ INDEX_RS_ASC(q) */ TRUNC(SYS_EXTRACT_UTC(\"CDC_CREATED_AT\"), 'MI') AS bucket_ts, COUNT(*) AS row_cnt \
             FROM \"MFG\".\"WO_CDC\" q \
             WHERE SYS_EXTRACT_UTC(\"CDC_CREATED_AT\") > :1 AND SYS_EXTRACT_UTC(\"CDC_CREATED_AT\") <= :2 \
             GROUP BY TRUNC(SYS_EXTRACT_UTC(\"CDC_CREATED_AT\"), 'MI')"
        );
        assert!(
            build_time_cdc_bucket_count_query("mfg", "wo_cdc", "CDC_CREATED_AT", &ts, 300).is_err()
        );
    }

    #[test]
    fn current_scn_query_is_one_fixed_statement_without_grants_or_binds() {
        let q = build_current_scn_query();
        assert_eq!(q, "SELECT TIMESTAMP_TO_SCN(SYSTIMESTAMP) FROM DUAL");
        assert!(!q.contains(':') && !q.contains("DBMS_FLASHBACK"));
    }

    #[test]
    fn time_cdc_probe_query_reads_clock_and_max_in_one_statement() {
        let q = build_time_cdc_probe_query(
            "MFG",
            "LOT_CDC",
            "CDC_CREATED_AT",
            &OracleColumnType::Timestamp { scale: 6 },
        )
        .unwrap();
        assert_eq!(
            q,
            "SELECT CAST(SYSTIMESTAMP AS TIMESTAMP) AS db_now, MAX(\"CDC_CREATED_AT\") AS max_created_at FROM \"MFG\".\"LOT_CDC\""
        );
        assert!(!q.contains(':'), "no binds");
        let tz = build_time_cdc_probe_query(
            "MFG",
            "LOT_CDC",
            "CDC_CREATED_AT",
            &OracleColumnType::TimestampTz { scale: 6 },
        )
        .unwrap();
        assert!(tz.contains("MAX(SYS_EXTRACT_UTC(\"CDC_CREATED_AT\"))"));
        assert!(tz.starts_with("SELECT SYS_EXTRACT_UTC(SYSTIMESTAMP) AS db_now"));
    }

    #[test]
    fn time_cdc_rowid_list_fetch_estimate_and_change_probe_shapes() {
        let ts = OracleColumnType::Timestamp { scale: 6 };
        let tstz = OracleColumnType::TimestampTz { scale: 6 };
        let tsltz = OracleColumnType::TimestampLtz { scale: 6 };

        // 2c. ROWID list (3 binds)
        assert_eq!(
            build_time_cdc_rowid_list_query("mfg", "wo_cdc", "CDC_CREATED_AT", &tstz).unwrap(),
            "SELECT /*+ INDEX_RS_ASC(q) */ ROWIDTOCHAR(ROWID) \
             FROM \"MFG\".\"WO_CDC\" q \
             WHERE SYS_EXTRACT_UTC(\"CDC_CREATED_AT\") > :1 AND SYS_EXTRACT_UTC(\"CDC_CREATED_AT\") <= :2 AND ROWNUM <= :3"
        );

        // 2d. Fetch by ROWID with 16/64/256 padding
        let cols = time_cdc_cols(ts.clone(), false);
        let rids: Vec<String> = (1..=3).map(|i| format!("AAARid000000000{i:03}")).collect();
        let queries = build_time_cdc_fetch_by_rowid_queries("mfg", "wo_cdc", &cols, &rids).unwrap();
        assert_eq!(queries.len(), 1);
        assert_eq!(queries[0].1.len(), 16);
        assert_eq!(queries[0].1[15], rids[2]);
        assert!(
            queries[0]
                .0
                .contains("WHERE ROWID IN (CHARTOROWID(:1), CHARTOROWID(:2),")
        );
        assert!(queries[0].0.ends_with("CHARTOROWID(:16))"));

        let many: Vec<String> = (1..=260).map(|i| format!("AAARid000000{i:06}")).collect();
        let multi = build_time_cdc_fetch_by_rowid_queries("mfg", "wo_cdc", &cols, &many).unwrap();
        assert_eq!(multi.len(), 2);
        assert_eq!(multi[0].1.len(), 256);
        assert_eq!(multi[1].1.len(), 16);

        // 2e. Range estimate (3 binds) & change probe (index-only MAX)
        assert_eq!(
            build_time_cdc_range_estimate_query("mfg", "wo_cdc", "CDC_CREATED_AT", &ts).unwrap(),
            "SELECT /*+ INDEX_RS_ASC(q (\"CDC_CREATED_AT\")) */ COUNT(*) FROM \"MFG\".\"WO_CDC\" q WHERE \"CDC_CREATED_AT\" > :1 AND \"CDC_CREATED_AT\" <= :2 AND ROWNUM <= :3"
        );

        let targets = vec![
            TimeChangeProbeTarget::new("t1", "mfg", "q_ts", "CDC_CREATED_AT", ts),
            TimeChangeProbeTarget::new("t2", "mfg", "q_tstz", "CDC_CREATED_AT", tstz),
            TimeChangeProbeTarget::new("t3", "mfg", "q_tsltz", "CDC_CREATED_AT", tsltz),
        ];
        let probes = build_time_cdc_change_probe_queries(&targets, 32).unwrap();
        assert_eq!(probes.len(), 1);
        assert_eq!(probes[0].1, vec!["t1", "t2", "t3"]);
        assert_eq!(
            probes[0].0,
            "SELECT :1 AS tbl_tag, MAX(\"CDC_CREATED_AT\") AS max_created_at FROM \"MFG\".\"Q_TS\" \
             UNION ALL \
             SELECT :2 AS tbl_tag, MAX(SYS_EXTRACT_UTC(\"CDC_CREATED_AT\")) AS max_created_at FROM \"MFG\".\"Q_TSTZ\" \
             UNION ALL \
             SELECT :3 AS tbl_tag, SYS_EXTRACT_UTC(CAST(MAX(\"CDC_CREATED_AT\") AS TIMESTAMP(6) WITH TIME ZONE)) AS max_created_at FROM \"MFG\".\"Q_TSLTZ\""
        );
    }

    /// The four time-mode range statements (settle bucket counts, ROWID list, fast range read,
    /// range estimate) carry the `created_at` index range-scan hint, so a cursor first parsed
    /// with a whole-table window or bad statistics cannot flip to a full scan for every later
    /// sweep. `TIMESTAMP` / `DATE` use the column-list form (index name does not matter);
    /// `TIMESTAMP WITH TIME ZONE` uses the generic form (the index key is a hidden
    /// `SYS_EXTRACT_UTC` virtual column a column list cannot name); `TIMESTAMP WITH LOCAL TIME
    /// ZONE` uses the column-list form, with LTZ bounds (`ltz_utc_bound`) so it can range-scan.
    #[test]
    fn time_cdc_range_statements_carry_created_at_index_hint() {
        let col_list = "SELECT /*+ INDEX_RS_ASC(q (\"CDC_CREATED_AT\")) */ ";
        let generic = "SELECT /*+ INDEX_RS_ASC(q) */ ";
        let cases = [
            (OracleColumnType::Timestamp { scale: 6 }, Some(col_list)),
            (OracleColumnType::Date, Some(col_list)),
            (OracleColumnType::TimestampTz { scale: 6 }, Some(generic)),
            (OracleColumnType::TimestampLtz { scale: 6 }, Some(col_list)),
        ];
        for (ty, want) in cases {
            let tz = matches!(ty, OracleColumnType::TimestampTz { .. });
            let cols = time_cdc_cols(ty.clone(), tz);
            let texts = [
                build_time_cdc_bucket_count_query("mfg", "wo_cdc", "CDC_CREATED_AT", &ty, 60)
                    .unwrap(),
                build_time_cdc_rowid_list_query("mfg", "wo_cdc", "CDC_CREATED_AT", &ty).unwrap(),
                build_time_cdc_range_query("mfg", "wo_cdc", &cols, "CDC_CREATED_AT", &ty).unwrap(),
                build_time_cdc_range_estimate_query("mfg", "wo_cdc", "CDC_CREATED_AT", &ty)
                    .unwrap(),
            ];
            let ltz = matches!(ty, OracleColumnType::TimestampLtz { .. });
            for sql in &texts {
                // LTZ bounds are LTZ values (index range scan possible), never a bare FROM_TZ.
                assert_eq!(
                    sql.contains("AS TIMESTAMP WITH LOCAL TIME ZONE)"),
                    ltz,
                    "{ty:?}: {sql}"
                );
                match want {
                    Some(hint) => {
                        assert!(sql.starts_with(hint), "{ty:?}: hint missing in {sql}");
                        assert_eq!(sql.matches("/*+").count(), 1, "{sql}");
                    }
                    None => assert!(!sql.contains("/*+"), "{ty:?}: no hint expected in {sql}"),
                }
                // The hint names alias `q`, so the table reference must carry it.
                assert!(sql.contains(" FROM \"MFG\".\"WO_CDC\" q "), "{sql}");
                // Fixed text: binds only, nothing from the window leaks into the statement.
                assert!(sql.contains(":1") && sql.contains(":2"), "{sql}");
            }
            // Same inputs, same text (one SQL_ID per shape).
            assert_eq!(
                texts[0],
                build_time_cdc_bucket_count_query("mfg", "wo_cdc", "CDC_CREATED_AT", &ty, 60)
                    .unwrap()
            );
        }
        // The hint survives a different created_at column name (column list follows the column).
        let other = build_time_cdc_rowid_list_query(
            "mfg",
            "wo_cdc",
            "CREATED_TS",
            &OracleColumnType::Timestamp { scale: 3 },
        )
        .unwrap();
        assert!(
            other.starts_with("SELECT /*+ INDEX_RS_ASC(q (\"CREATED_TS\")) */ "),
            "{other}"
        );
    }
}
