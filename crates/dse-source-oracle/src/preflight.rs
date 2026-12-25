//! Lightweight, fixed-shape Oracle table preflight for self-service table sync requests.
//!
//! Queries only `ALL_TABLES`, `ALL_CONSTRAINTS` / `ALL_CONS_COLUMNS`, and `ALL_IND_COLUMNS`
//! using fixed-shape bind-only SQL with bounded result sets (`PREFLIGHT_ROW_LIMIT`).

use crate::binds::IdentBind;
use crate::config::validate_ident;
use crate::tz::oracle_timestamp_to_utc;
use chrono::{DateTime, Utc};
use chrono_tz::Tz;
use dse_core::{Error, Result};
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;

/// Maximum rows returned by any preflight dictionary query.
pub const PREFLIGHT_ROW_LIMIT: i64 = 200;

/// Fixed-shape bind-only query checking table existence, approximate `NUM_ROWS`, and `LAST_ANALYZED`.
pub const PREFLIGHT_TABLE_SQL: &str =
    "SELECT num_rows, last_analyzed FROM ALL_TABLES WHERE owner = :1 AND table_name = :2";

/// Fixed-shape bind-only query listing enabled primary and unique key constraints (bounded).
pub const PREFLIGHT_CONSTRAINTS_SQL: &str = "SELECT constraint_name, constraint_type, column_name \
     FROM ( \
       SELECT c.constraint_name, c.constraint_type, cc.column_name \
       FROM ALL_CONSTRAINTS c \
       JOIN ALL_CONS_COLUMNS cc \
         ON cc.owner = c.owner AND cc.constraint_name = c.constraint_name \
       WHERE c.owner = :1 AND c.table_name = :2 \
         AND c.constraint_type IN ('P', 'U') \
         AND c.status = 'ENABLED' \
       ORDER BY c.constraint_type, c.constraint_name, cc.position \
     ) WHERE ROWNUM <= :3";

/// Fixed-shape bind-only query listing leading index columns (`column_position = 1`, bounded).
pub const PREFLIGHT_LEADING_INDEXES_SQL: &str = "SELECT index_name, column_name \
     FROM ( \
       SELECT index_name, column_name \
       FROM ALL_IND_COLUMNS \
       WHERE table_owner = :1 AND table_name = :2 \
         AND column_position = 1 \
       ORDER BY index_name \
     ) WHERE ROWNUM <= :3";

/// Leading column of an index on the target Oracle table.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct LeadingIndexColumn {
    pub index_name: String,
    pub column_name: String,
    pub likely_watermark: bool,
}

/// Result of an operator-triggered preflight check against Oracle dictionary views.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TablePreflightReport {
    pub owner: String,
    pub table_name: String,
    pub exists: bool,
    pub num_rows: Option<u64>,
    pub last_analyzed: Option<DateTime<Utc>>,
    pub primary_key: Vec<String>,
    pub unique_keys: Vec<Vec<String>>,
    pub leading_indexes: Vec<LeadingIndexColumn>,
    pub watermark_index_candidates: Vec<LeadingIndexColumn>,
    pub has_usable_watermark_index: bool,
    pub checked_at: DateTime<Utc>,
}

/// Heuristic identifying whether a leading indexed column is a likely watermark / incremental
/// cursor column (e.g. `UPDATED_AT`, `MODIFIED_TIME`, `LAST_UPDATE_DATE`, `SEQ_NO`, `VERSION`).
pub fn is_likely_watermark_column(column_name: &str) -> bool {
    let upper = column_name.trim().to_ascii_uppercase();
    if upper.is_empty() {
        return false;
    }
    const EXACT: &[&str] = &[
        "ID", "SEQ", "SEQ_NO", "SCN", "UPDATED", "MODIFIED", "CREATED", "VERSION", "TS",
    ];
    if EXACT.contains(&upper.as_str()) {
        return true;
    }
    const SUFFIXES: &[&str] = &[
        "_AT",
        "_DT",
        "_TM",
        "_TIME",
        "_DATE",
        "_TS",
        "_TIMESTAMP",
        "_SEQ",
        "_SEQ_NO",
        "_SCN",
        "_VERSION",
        "_VER",
    ];
    if SUFFIXES.iter().any(|s| upper.ends_with(s)) {
        return true;
    }
    const SUBSTRINGS: &[&str] = &[
        "UPDATE",
        "MODIF",
        "CREAT",
        "CHANGED",
        "WATERMARK",
        "TIMESTAMP",
        "TXN_TIME",
        "EVENT_TIME",
    ];
    SUBSTRINGS.iter().any(|s| upper.contains(s))
}

/// Execute the fixed-shape, bind-only Oracle preflight queries for `owner.table_name`.
pub fn run_table_preflight(
    conn: &crate::OracleConn<'_>,
    owner: &str,
    table_name: &str,
    source_tz: Tz,
) -> Result<TablePreflightReport> {
    let owner = validate_ident(owner)?;
    let table_name = validate_ident(table_name)?;
    let checked_at = Utc::now();

    let (exists, num_rows, last_analyzed) = match conn.query_row(
        PREFLIGHT_TABLE_SQL,
        &[&IdentBind(&owner), &IdentBind(&table_name)],
    ) {
        Ok(row) => {
            let raw_rows: Option<i64> = row
                .get(0)
                .map_err(|e| Error::Backend(format!("read num_rows: {e}")))?;
            let raw_analyzed: Option<oracle::sql_type::Timestamp> = row
                .get(1)
                .map_err(|e| Error::Backend(format!("read last_analyzed: {e}")))?;
            let num_rows = raw_rows.and_then(|v| u64::try_from(v).ok());
            let last_analyzed = raw_analyzed
                .and_then(|ts| oracle_timestamp_to_utc(&ts, false, source_tz).ok())
                .map(|(dt, _)| dt);
            (true, num_rows, last_analyzed)
        }
        Err(e) if e.kind() == oracle::ErrorKind::NoDataFound => (false, None, None),
        Err(e) => {
            return Err(Error::Backend(format!("preflight ALL_TABLES failed: {e}")));
        }
    };

    if !exists {
        return Ok(TablePreflightReport {
            owner,
            table_name,
            exists: false,
            num_rows: None,
            last_analyzed: None,
            primary_key: Vec::new(),
            unique_keys: Vec::new(),
            leading_indexes: Vec::new(),
            watermark_index_candidates: Vec::new(),
            has_usable_watermark_index: false,
            checked_at,
        });
    }

    let constraint_rows = conn
        .query(
            PREFLIGHT_CONSTRAINTS_SQL,
            &[
                &IdentBind(&owner),
                &IdentBind(&table_name),
                &PREFLIGHT_ROW_LIMIT,
            ],
        )
        .map_err(|e| Error::Backend(format!("preflight ALL_CONSTRAINTS failed: {e}")))?;

    let mut primary_key = Vec::new();
    let mut uk_map: BTreeMap<String, Vec<String>> = BTreeMap::new();
    for row in constraint_rows {
        let row = row.map_err(|e| Error::Backend(e.to_string()))?;
        let cname: String = row.get(0).map_err(|e| Error::Backend(e.to_string()))?;
        let ctype: String = row.get(1).map_err(|e| Error::Backend(e.to_string()))?;
        let col_name: String = row.get(2).map_err(|e| Error::Backend(e.to_string()))?;
        let col_upper = col_name.to_ascii_uppercase();
        if ctype == "P" {
            primary_key.push(col_upper);
        } else if ctype == "U" {
            uk_map.entry(cname).or_default().push(col_upper);
        }
    }
    let unique_keys: Vec<Vec<String>> = uk_map.into_values().collect();

    let idx_rows = conn
        .query(
            PREFLIGHT_LEADING_INDEXES_SQL,
            &[
                &IdentBind(&owner),
                &IdentBind(&table_name),
                &PREFLIGHT_ROW_LIMIT,
            ],
        )
        .map_err(|e| Error::Backend(format!("preflight ALL_IND_COLUMNS failed: {e}")))?;

    let mut leading_indexes = Vec::new();
    for row in idx_rows {
        let row = row.map_err(|e| Error::Backend(e.to_string()))?;
        let index_name: String = row.get(0).map_err(|e| Error::Backend(e.to_string()))?;
        let column_name: String = row.get(1).map_err(|e| Error::Backend(e.to_string()))?;
        let column_upper = column_name.to_ascii_uppercase();
        let likely_watermark = is_likely_watermark_column(&column_upper);
        leading_indexes.push(LeadingIndexColumn {
            index_name: index_name.to_ascii_uppercase(),
            column_name: column_upper,
            likely_watermark,
        });
    }

    let watermark_index_candidates: Vec<LeadingIndexColumn> = leading_indexes
        .iter()
        .filter(|i| i.likely_watermark)
        .cloned()
        .collect();
    let has_usable_watermark_index = !watermark_index_candidates.is_empty();

    Ok(TablePreflightReport {
        owner,
        table_name,
        exists: true,
        num_rows,
        last_analyzed,
        primary_key,
        unique_keys,
        leading_indexes,
        watermark_index_candidates,
        has_usable_watermark_index,
        checked_at,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn watermark_column_heuristic_matches_common_columns() {
        assert!(is_likely_watermark_column("UPDATED_AT"));
        assert!(is_likely_watermark_column("last_modify_dt"));
        assert!(is_likely_watermark_column("CREATE_TIME"));
        assert!(is_likely_watermark_column("TXN_SCN"));
        assert!(is_likely_watermark_column("SEQ_NO"));
        assert!(is_likely_watermark_column("VERSION"));
        assert!(!is_likely_watermark_column("LOT_CODE"));
        assert!(!is_likely_watermark_column("STATUS"));
        assert!(!is_likely_watermark_column(""));
    }

    #[test]
    fn preflight_sql_is_fixed_shape_bind_only_and_bounded() {
        assert!(PREFLIGHT_TABLE_SQL.contains(":1"));
        assert!(PREFLIGHT_TABLE_SQL.contains(":2"));
        assert!(PREFLIGHT_CONSTRAINTS_SQL.contains("ROWNUM <= :3"));
        assert!(PREFLIGHT_LEADING_INDEXES_SQL.contains("ROWNUM <= :3"));
        const { assert!(PREFLIGHT_ROW_LIMIT > 0 && PREFLIGHT_ROW_LIMIT <= 500) };
    }
}
