//! Pure SQL generation for Oracle snapshot, CDC, incremental, binary-search,
//! and change-probe queries (unit-testable without an Oracle instance).

use crate::config::{quote_ident, validate_ident};
use chrono::NaiveDateTime;
use dse_core::cdc_holes::QueryPlan;
use dse_core::{Error, Result, SplitPayload};
use serde_json::Value;

/// Maximum number of elements allowed in a single Oracle `IN (...)` list (`ORA-01795`).
pub const ORACLE_MAX_IN_LIST: usize = 1000;

/// Typed SQL bind parameter.
#[derive(Debug, Clone, PartialEq)]
pub enum BindValue {
    String(String),
    Int(i64),
    Uint(u64),
    Float(f64),
    Timestamp(NaiveDateTime),
}

impl BindValue {
    pub fn from_json(v: &Value) -> Result<Self> {
        match v {
            Value::String(s) => {
                // Attempt ISO-8601 naive timestamp parse for Date/Timestamp index keys
                if let Ok(ndt) = NaiveDateTime::parse_from_str(s, "%Y-%m-%dT%H:%M:%S%.f") {
                    return Ok(Self::Timestamp(ndt));
                }
                if let Ok(ndt) = NaiveDateTime::parse_from_str(s, "%Y-%m-%d %H:%M:%S%.f") {
                    return Ok(Self::Timestamp(ndt));
                }
                Ok(Self::String(s.clone()))
            }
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

/// Build a snapshot query for a `SplitPayload::RowId`, `Index`, or `Null`.
///
/// Half-open bounds (`>= lower AND < upper`), omitting unbounded ends (`None`).
pub fn build_snapshot_query(
    owner: &str,
    table: &str,
    columns: &[String],
    partition: Option<&str>,
    payload: &SplitPayload,
) -> Result<(String, Vec<BindValue>)> {
    let select_cols = format_column_list(columns)?;
    let from_ref = format_table_ref(owner, table, partition)?;
    let mut binds = Vec::new();
    let mut preds = Vec::new();

    match payload {
        SplitPayload::RowId { lower, upper } => {
            if let Some(lo) = lower {
                binds.push(BindValue::String(lo.clone()));
                preds.push(format!("ROWID >= CHARTOROWID(:{})", binds.len()));
            }
            if let Some(hi) = upper {
                binds.push(BindValue::String(hi.clone()));
                preds.push(format!("ROWID < CHARTOROWID(:{})", binds.len()));
            }
        }
        SplitPayload::Index {
            column,
            lower,
            upper,
        } => {
            let col = quote_ident(column)?;
            if let Some(lo) = lower {
                binds.push(BindValue::from_json(lo)?);
                preds.push(format!("{col} >= :{}", binds.len()));
            }
            if let Some(hi) = upper {
                binds.push(BindValue::from_json(hi)?);
                preds.push(format!("{col} < :{}", binds.len()));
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

/// Build `SELECT ... FROM owner.cdc_table WHERE SERIAL_ID > :1 ORDER BY SERIAL_ID FETCH FIRST :2 ROWS ONLY`.
pub fn build_cdc_tail_query(owner: &str, cdc_table: &str, columns: &[String]) -> Result<String> {
    let select_cols = format_column_list(columns)?;
    let from_ref = format_table_ref(owner, cdc_table, None)?;
    Ok(format!(
        "SELECT {select_cols} FROM {from_ref} \
         WHERE \"SERIAL_ID\" > :1 \
         ORDER BY \"SERIAL_ID\", \"OP_TYPE\" \
         FETCH FIRST :2 ROWS ONLY"
    ))
}

/// Build a bounded `SERIAL_ID` range query for `SplitPayload::Serial`.
pub fn build_cdc_serial_range_query(
    owner: &str,
    cdc_table: &str,
    columns: &[String],
    lower: Option<u64>,
    upper: Option<u64>,
) -> Result<(String, Vec<BindValue>)> {
    let select_cols = format_column_list(columns)?;
    let from_ref = format_table_ref(owner, cdc_table, None)?;
    let mut binds = Vec::new();
    let mut preds = Vec::new();
    if let Some(lo) = lower {
        binds.push(BindValue::Uint(lo));
        preds.push(format!("\"SERIAL_ID\" >= :{}", binds.len()));
    }
    if let Some(hi) = upper {
        binds.push(BindValue::Uint(hi));
        preds.push(format!("\"SERIAL_ID\" < :{}", binds.len()));
    }
    let where_clause = if preds.is_empty() {
        String::new()
    } else {
        format!(" WHERE {}", preds.join(" AND "))
    };
    Ok((
        format!(
            "SELECT {select_cols} FROM {from_ref}{where_clause} ORDER BY \"SERIAL_ID\", \"OP_TYPE\""
        ),
        binds,
    ))
}

/// Build a query fetching every row belonging to a single `SERIAL_ID` (used to
/// ensure a `B`/`U` pair is never split across a `FETCH FIRST` row limit).
pub fn build_cdc_exact_serial_query(
    owner: &str,
    cdc_table: &str,
    columns: &[String],
) -> Result<String> {
    let select_cols = format_column_list(columns)?;
    let from_ref = format_table_ref(owner, cdc_table, None)?;
    Ok(format!(
        "SELECT {select_cols} FROM {from_ref} \
         WHERE \"SERIAL_ID\" = :1 \
         ORDER BY \"SERIAL_ID\", \"OP_TYPE\""
    ))
}

/// Build one or more hole re-poll queries from `dse_core::cdc_holes::QueryPlan`.
///
/// Automatically chunks `IN` lists to at most `ORACLE_MAX_IN_LIST` (1000) bind variables.
pub fn build_cdc_holes_queries(
    owner: &str,
    cdc_table: &str,
    columns: &[String],
    plan: &QueryPlan,
) -> Result<Vec<(String, Vec<u64>)>> {
    let select_cols = format_column_list(columns)?;
    let from_ref = format_table_ref(owner, cdc_table, None)?;
    let mut out = Vec::new();

    match plan {
        QueryPlan::In(ids) => {
            if ids.is_empty() {
                return Ok(out);
            }
            for chunk in ids.chunks(ORACLE_MAX_IN_LIST) {
                let placeholders: Vec<String> =
                    (1..=chunk.len()).map(|i| format!(":{i}")).collect();
                let sql = format!(
                    "SELECT {select_cols} FROM {from_ref} \
                     WHERE \"SERIAL_ID\" IN ({}) \
                     ORDER BY \"SERIAL_ID\", \"OP_TYPE\"",
                    placeholders.join(", ")
                );
                out.push((sql, chunk.to_vec()));
            }
        }
        QueryPlan::Between(ranges) => {
            if ranges.is_empty() {
                return Ok(out);
            }
            let mut preds = Vec::with_capacity(ranges.len());
            let mut binds = Vec::with_capacity(ranges.len() * 2);
            for &(lo, hi) in ranges {
                binds.push(lo);
                let p_lo = binds.len();
                binds.push(hi);
                let p_hi = binds.len();
                preds.push(format!("(\"SERIAL_ID\" BETWEEN :{p_lo} AND :{p_hi})"));
            }
            let sql = format!(
                "SELECT {select_cols} FROM {from_ref} \
                 WHERE {} \
                 ORDER BY \"SERIAL_ID\", \"OP_TYPE\"",
                preds.join(" OR ")
            );
            out.push((sql, binds));
        }
    }

    Ok(out)
}

/// Build a batch-incremental watermark query (`col > :1 AND col <= :2`).
pub fn build_incremental_query(
    owner: &str,
    table: &str,
    columns: &[String],
    watermark_col: &str,
) -> Result<String> {
    let select_cols = format_column_list(columns)?;
    let from_ref = format_table_ref(owner, table, None)?;
    let wm = quote_ident(watermark_col)?;
    Ok(format!(
        "SELECT {select_cols} FROM {from_ref} \
         WHERE {wm} > :1 AND {wm} <= :2 \
         ORDER BY {wm}"
    ))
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
    let pct = sample_pct.clamp(0.001, 99.99);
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
           SELECT {key_expr} AS k, NTILE({num_chunks}) OVER (ORDER BY {key_expr}) AS nt \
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
    if num_chunks < 2 {
        return Err(Error::InvalidInput("num_chunks must be >= 2".into()));
    }
    let from_ref = format_table_ref(owner, table, partition)?;
    let idx = validate_ident(index_name)?;
    let col = quote_ident(column_name)?;
    Ok(format!(
        "SELECT MIN(k) FROM (\
           SELECT /*+ INDEX_FFS(t {idx}) */ {col} AS k, \
                  NTILE({num_chunks}) OVER (ORDER BY {col}) AS nt \
           FROM {from_ref} t \
           WHERE {col} IS NOT NULL\
         ) GROUP BY nt ORDER BY nt"
    ))
}

/// Target CDC table descriptor for change-probe queries (design 2.6).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ChangeProbeTarget {
    /// Logical identifier returned as the first column (e.g. `mfg__mfg_lot_hist`).
    pub tag: String,
    pub owner: String,
    pub cdc_table: String,
}

/// Build grouped `UNION ALL` change-probe queries (`SELECT '<tag>', MAX(SERIAL_ID) FROM ...`).
pub fn build_change_probe_queries(
    targets: &[ChangeProbeTarget],
    group_size: usize,
) -> Result<Vec<String>> {
    if group_size == 0 {
        return Err(Error::InvalidInput(
            "change probe group_size must be positive".into(),
        ));
    }
    let mut queries = Vec::new();
    for group in targets.chunks(group_size) {
        let mut branches = Vec::with_capacity(group.len());
        for t in group {
            if t.tag.is_empty() || t.tag.contains('\'') || t.tag.contains('\0') {
                return Err(Error::InvalidInput(format!(
                    "invalid change-probe tag: '{}'",
                    t.tag
                )));
            }
            let table_ref = format_table_ref(&t.owner, &t.cdc_table, None)?;
            branches.push(format!(
                "SELECT '{}' AS tbl_tag, MAX(\"SERIAL_ID\") AS max_serial FROM {table_ref}",
                t.tag
            ));
        }
        queries.push(branches.join(" UNION ALL "));
    }
    Ok(queries)
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn snapshot_queries_handle_open_ended_and_null_splits() {
        let cols = vec!["LOT_ID".into(), "SEQ_NO".into()];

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

        let (sql2, binds2) = build_snapshot_query(
            "mfg",
            "prod_txn",
            &cols,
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
            "SELECT \"LOT_ID\", \"SEQ_NO\" FROM \"MFG\".\"PROD_TXN\" PARTITION (\"P_2026_01\") WHERE \"TXN_ID\" >= :1 AND \"TXN_ID\" < :2"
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
        let cols = vec!["SERIAL_ID".into(), "OP_TYPE".into()];
        let big_ids: Vec<u64> = (1..=1005).collect();
        let in_qs =
            build_cdc_holes_queries("mfg", "lot_hist_cdc", &cols, &QueryPlan::In(big_ids)).unwrap();
        assert_eq!(in_qs.len(), 2);
        assert_eq!(in_qs[0].1.len(), 1000);
        assert_eq!(in_qs[1].1.len(), 5);
        assert!(in_qs[0].0.contains("\"SERIAL_ID\" IN (:1, :2"));

        let btw_qs = build_cdc_holes_queries(
            "mfg",
            "lot_hist_cdc",
            &cols,
            &QueryPlan::Between(vec![(10, 20), (50, 100)]),
        )
        .unwrap();
        assert_eq!(btw_qs.len(), 1);
        assert!(
            btw_qs[0]
                .0
                .contains("(\"SERIAL_ID\" BETWEEN :1 AND :2) OR (\"SERIAL_ID\" BETWEEN :3 AND :4)")
        );
        assert_eq!(btw_qs[0].1, vec![10, 20, 50, 100]);
    }

    #[test]
    fn change_probe_groups_union_all_queries() {
        let targets = vec![
            ChangeProbeTarget {
                tag: "t1".into(),
                owner: "mfg".into(),
                cdc_table: "lot_hist_cdc".into(),
            },
            ChangeProbeTarget {
                tag: "t2".into(),
                owner: "mfg".into(),
                cdc_table: "work_order_cdc".into(),
            },
            ChangeProbeTarget {
                tag: "t3".into(),
                owner: "mfg".into(),
                cdc_table: "prod_txn_cdc".into(),
            },
        ];
        let qs = build_change_probe_queries(&targets, 2).unwrap();
        assert_eq!(qs.len(), 2);
        assert!(qs[0].contains("UNION ALL"));
        assert!(!qs[1].contains("UNION ALL"));
        assert!(qs[1].contains("\"MFG\".\"PROD_TXN_CDC\""));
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
        assert!(ffs.contains("NTILE(16)"));
    }
}
