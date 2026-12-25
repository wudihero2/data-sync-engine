//! Oracle table, column, index, partition, statistics, and extent metadata introspection.

use crate::binds::IdentBind;
use crate::config::validate_ident;
use crate::dict::{DictLevel, DictResolver, DictView};
use crate::types::{OracleColumnType, OracleRowId};
use crate::tz::oracle_timestamp_to_utc;
use arrow::datatypes::{Field, Schema, SchemaRef};
use chrono::{DateTime, Utc};
use chrono_tz::Tz;
use dse_core::{Error, Result};
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use std::sync::Arc;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ColumnMeta {
    pub name: String,
    pub oracle_type: OracleColumnType,
    pub nullable: bool,
    pub column_id: u32,
}

impl ColumnMeta {
    pub fn to_arrow_field(&self) -> Result<Field> {
        Ok(Field::new(
            &self.name,
            self.oracle_type.to_arrow_type()?,
            self.nullable,
        ))
    }

    pub fn doris_ddl_type(&self) -> Result<String> {
        self.oracle_type.to_doris_ddl_type()
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct IndexMeta {
    pub name: String,
    pub unique: bool,
    pub is_primary_key: bool,
    pub columns: Vec<String>,
    pub clustering_factor: Option<u64>,
    pub distinct_keys: Option<u64>,
    pub leaf_blocks: Option<u64>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PartitionMeta {
    pub name: String,
    pub position: u32,
    pub num_rows: Option<u64>,
    pub blocks: Option<u64>,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct TableStats {
    pub num_rows: Option<u64>,
    pub blocks: Option<u64>,
    pub avg_row_len: Option<u64>,
    pub last_analyzed: Option<DateTime<Utc>>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TableMeta {
    pub owner: String,
    pub table_name: String,
    pub is_view: bool,
    pub is_iot: bool,
    pub partitioned: bool,
    pub columns: Vec<ColumnMeta>,
    pub primary_key: Vec<String>,
    pub unique_keys: Vec<Vec<String>>,
    pub indexes: Vec<IndexMeta>,
    pub partitions: Vec<PartitionMeta>,
    pub stats: TableStats,
}

impl TableMeta {
    /// Build the Arrow `SchemaRef` corresponding to all columns of this table.
    pub fn arrow_schema(&self) -> Result<SchemaRef> {
        let fields: Vec<Field> = self
            .columns
            .iter()
            .map(ColumnMeta::to_arrow_field)
            .collect::<Result<_>>()?;
        Ok(Arc::new(Schema::new(fields)))
    }

    /// Look up a column by case-insensitive name.
    pub fn column(&self, name: &str) -> Option<&ColumnMeta> {
        let upper = name.to_ascii_uppercase();
        self.columns.iter().find(|c| c.name == upper)
    }

    /// Effective unique key columns: primary key if present, else the first unique constraint.
    pub fn preferred_unique_key(&self) -> Option<&[String]> {
        if !self.primary_key.is_empty() {
            Some(&self.primary_key)
        } else {
            self.unique_keys.first().map(Vec::as_slice)
        }
    }
}

/// Extent row returned from `DBA_EXTENTS` / `USER_EXTENTS` for `extents` chunk planning.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ExtentRow {
    pub start_rowid: OracleRowId,
    pub data_object_id: i64,
    pub relative_fno: i64,
    pub block_id: i64,
    pub blocks: u64,
}

/// Histogram endpoint from `*_TAB_HISTOGRAMS` for `histogram` chunk planning.
#[derive(Debug, Clone, PartialEq)]
pub struct HistogramEndpoint {
    pub endpoint_number: i64,
    pub endpoint_value: f64,
    pub endpoint_actual_value: Option<String>,
}

fn opt_i64_to_u64(v: Option<i64>) -> Option<u64> {
    v.and_then(|x| u64::try_from(x).ok())
}

/// Introspect complete metadata for an Oracle table or view using `DictResolver`
/// (`DBA_` -> `ALL_` -> `USER_`).
pub fn fetch_table_metadata(
    conn: &crate::OracleConn<'_>,
    resolver: &DictResolver,
    owner: &str,
    table_name: &str,
    source_tz: Tz,
) -> Result<TableMeta> {
    let owner = validate_ident(owner)?;
    let table_name = validate_ident(table_name)?;

    // 1. Table-level stats, IOT detection, partitioning
    let tab_lvl = resolver.resolve(conn, DictView::Tables)?;
    let tab_view = DictView::Tables.qualified_name(tab_lvl);
    let (mut is_view, mut is_iot, mut partitioned, mut stats) =
        (false, false, false, TableStats::default());

    let found_table = if tab_lvl.has_owner_column() {
        let sql = format!(
            "SELECT num_rows, blocks, avg_row_len, last_analyzed, partitioned, iot_type \
             FROM {tab_view} WHERE owner = :1 AND table_name = :2"
        );
        match conn.query_row(&sql, &[&IdentBind(&owner), &IdentBind(&table_name)]) {
            Ok(row) => {
                populate_table_row(&row, source_tz, &mut is_iot, &mut partitioned, &mut stats)?;
                true
            }
            Err(e) if e.kind() == oracle::ErrorKind::NoDataFound => false,
            Err(e) => return Err(Error::Backend(format!("query {tab_view} failed: {e}"))),
        }
    } else {
        let sql = format!(
            "SELECT num_rows, blocks, avg_row_len, last_analyzed, partitioned, iot_type \
             FROM {tab_view} WHERE table_name = :1"
        );
        match conn.query_row(&sql, &[&IdentBind(&table_name)]) {
            Ok(row) => {
                populate_table_row(&row, source_tz, &mut is_iot, &mut partitioned, &mut stats)?;
                true
            }
            Err(e) if e.kind() == oracle::ErrorKind::NoDataFound => false,
            Err(e) => return Err(Error::Backend(format!("query {tab_view} failed: {e}"))),
        }
    };

    if !found_table {
        // Check if it is a view
        let view_lvl = resolver.resolve(conn, DictView::Views)?;
        let view_dict = DictView::Views.qualified_name(view_lvl);
        let exists_view = if view_lvl.has_owner_column() {
            let sql = format!("SELECT 1 FROM {view_dict} WHERE owner = :1 AND view_name = :2");
            conn.query_row(&sql, &[&IdentBind(&owner), &IdentBind(&table_name)])
                .is_ok()
        } else {
            let sql = format!("SELECT 1 FROM {view_dict} WHERE view_name = :1");
            conn.query_row(&sql, &[&IdentBind(&table_name)]).is_ok()
        };
        if exists_view {
            is_view = true;
        } else {
            return Err(Error::NotFound);
        }
    }

    // 2. Columns
    let columns = fetch_columns(conn, resolver, &owner, &table_name)?;
    if columns.is_empty() {
        return Err(Error::NotFound);
    }

    // 3. Constraints (PK / UK)
    let (primary_key, unique_keys, pk_index_name) = if is_view {
        (Vec::new(), Vec::new(), None)
    } else {
        fetch_constraints(conn, resolver, &owner, &table_name)?
    };

    // 4. Indexes with CLUSTERING_FACTOR
    let indexes = if is_view {
        Vec::new()
    } else {
        fetch_indexes(
            conn,
            resolver,
            &owner,
            &table_name,
            pk_index_name.as_deref(),
        )?
    };

    // 5. Partitions
    let partitions = if partitioned && !is_view {
        fetch_partitions(conn, resolver, &owner, &table_name)?
    } else {
        Vec::new()
    };

    Ok(TableMeta {
        owner,
        table_name,
        is_view,
        is_iot,
        partitioned,
        columns,
        primary_key,
        unique_keys,
        indexes,
        partitions,
        stats,
    })
}

fn populate_table_row(
    row: &oracle::Row,
    source_tz: Tz,
    is_iot: &mut bool,
    partitioned: &mut bool,
    stats: &mut TableStats,
) -> Result<()> {
    let num_rows: Option<i64> = row
        .get(0)
        .map_err(|e| Error::Backend(format!("read num_rows: {e}")))?;
    let blocks: Option<i64> = row
        .get(1)
        .map_err(|e| Error::Backend(format!("read blocks: {e}")))?;
    let avg_row_len: Option<i64> = row
        .get(2)
        .map_err(|e| Error::Backend(format!("read avg_row_len: {e}")))?;
    let last_analyzed_ts: Option<oracle::sql_type::Timestamp> = row
        .get(3)
        .map_err(|e| Error::Backend(format!("read last_analyzed: {e}")))?;
    let part_flag: Option<String> = row
        .get(4)
        .map_err(|e| Error::Backend(format!("read partitioned: {e}")))?;
    let iot_type: Option<String> = row
        .get(5)
        .map_err(|e| Error::Backend(format!("read iot_type: {e}")))?;

    let last_analyzed = match last_analyzed_ts {
        Some(ts) => Some(oracle_timestamp_to_utc(&ts, false, source_tz)?.0),
        None => None,
    };
    *partitioned = part_flag.as_deref() == Some("YES");
    *is_iot = iot_type.as_deref().is_some_and(|t| t.starts_with("IOT"));
    *stats = TableStats {
        num_rows: opt_i64_to_u64(num_rows),
        blocks: opt_i64_to_u64(blocks),
        avg_row_len: opt_i64_to_u64(avg_row_len),
        last_analyzed,
    };
    Ok(())
}

fn fetch_columns(
    conn: &crate::OracleConn<'_>,
    resolver: &DictResolver,
    owner: &str,
    table_name: &str,
) -> Result<Vec<ColumnMeta>> {
    let lvl = resolver.resolve(conn, DictView::TabColumns)?;
    let view = DictView::TabColumns.qualified_name(lvl);
    let mut cols = Vec::new();
    let rows = if lvl.has_owner_column() {
        let sql = format!(
            "SELECT column_name, data_type, data_length, data_precision, data_scale, \
                    char_length, nullable, column_id \
             FROM {view} WHERE owner = :1 AND table_name = :2 ORDER BY column_id"
        );
        conn.query(&sql, &[&IdentBind(owner), &IdentBind(table_name)])
    } else {
        let sql = format!(
            "SELECT column_name, data_type, data_length, data_precision, data_scale, \
                    char_length, nullable, column_id \
             FROM {view} WHERE table_name = :1 ORDER BY column_id"
        );
        conn.query(&sql, &[&IdentBind(table_name)])
    }
    .map_err(|e| Error::Backend(format!("query {view} failed: {e}")))?;

    for r in rows {
        let r = r.map_err(|e| Error::Backend(format!("fetch {view} row: {e}")))?;
        let name: String = r.get(0).map_err(|e| Error::Backend(e.to_string()))?;
        let data_type: String = r.get(1).map_err(|e| Error::Backend(e.to_string()))?;
        let data_length: Option<i64> = r.get(2).map_err(|e| Error::Backend(e.to_string()))?;
        let data_precision: Option<i32> = r.get(3).map_err(|e| Error::Backend(e.to_string()))?;
        let data_scale: Option<i32> = r.get(4).map_err(|e| Error::Backend(e.to_string()))?;
        let char_length: Option<i64> = r.get(5).map_err(|e| Error::Backend(e.to_string()))?;
        let nullable_flag: String = r.get(6).map_err(|e| Error::Backend(e.to_string()))?;
        let column_id: i64 = r.get(7).map_err(|e| Error::Backend(e.to_string()))?;

        cols.push(ColumnMeta {
            name: name.to_ascii_uppercase(),
            oracle_type: OracleColumnType::from_dictionary(
                &data_type,
                data_length.and_then(|v| u32::try_from(v).ok()),
                data_precision,
                data_scale,
                char_length.and_then(|v| u32::try_from(v).ok()),
            ),
            nullable: nullable_flag != "N",
            column_id: u32::try_from(column_id).unwrap_or(0),
        });
    }
    Ok(cols)
}

type ConstraintsInfo = (Vec<String>, Vec<Vec<String>>, Option<String>);

fn fetch_constraints(
    conn: &crate::OracleConn<'_>,
    resolver: &DictResolver,
    owner: &str,
    table_name: &str,
) -> Result<ConstraintsInfo> {
    let c_lvl = resolver.resolve(conn, DictView::Constraints)?;
    let cc_lvl = resolver.resolve(conn, DictView::ConsColumns)?;
    let c_view = DictView::Constraints.qualified_name(c_lvl);
    let cc_view = DictView::ConsColumns.qualified_name(cc_lvl);

    let rows = if c_lvl.has_owner_column() && cc_lvl.has_owner_column() {
        let sql = format!(
            "SELECT c.constraint_name, c.constraint_type, c.index_name, cc.column_name \
             FROM {c_view} c \
             JOIN {cc_view} cc \
               ON cc.owner = c.owner AND cc.constraint_name = c.constraint_name \
             WHERE c.owner = :1 AND c.table_name = :2 \
               AND c.constraint_type IN ('P', 'U') AND c.status = 'ENABLED' \
             ORDER BY c.constraint_type, c.constraint_name, cc.position"
        );
        conn.query(&sql, &[&IdentBind(owner), &IdentBind(table_name)])
    } else {
        let sql = format!(
            "SELECT c.constraint_name, c.constraint_type, c.index_name, cc.column_name \
             FROM {c_view} c \
             JOIN {cc_view} cc ON cc.constraint_name = c.constraint_name \
             WHERE c.table_name = :1 \
               AND c.constraint_type IN ('P', 'U') AND c.status = 'ENABLED' \
             ORDER BY c.constraint_type, c.constraint_name, cc.position"
        );
        conn.query(&sql, &[&IdentBind(table_name)])
    }
    .map_err(|e| Error::Backend(format!("query constraints failed: {e}")))?;

    let mut primary_key = Vec::new();
    let mut pk_index_name = None;
    let mut uk_map: BTreeMap<String, Vec<String>> = BTreeMap::new();

    for r in rows {
        let r = r.map_err(|e| Error::Backend(e.to_string()))?;
        let cname: String = r.get(0).map_err(|e| Error::Backend(e.to_string()))?;
        let ctype: String = r.get(1).map_err(|e| Error::Backend(e.to_string()))?;
        let idx_name: Option<String> = r.get(2).map_err(|e| Error::Backend(e.to_string()))?;
        let col_name: String = r.get(3).map_err(|e| Error::Backend(e.to_string()))?;
        if ctype == "P" {
            primary_key.push(col_name.to_ascii_uppercase());
            if pk_index_name.is_none() {
                pk_index_name = idx_name.map(|s| s.to_ascii_uppercase());
            }
        } else if ctype == "U" {
            uk_map
                .entry(cname)
                .or_default()
                .push(col_name.to_ascii_uppercase());
        }
    }

    let unique_keys: Vec<Vec<String>> = uk_map.into_values().collect();
    Ok((primary_key, unique_keys, pk_index_name))
}

/// Usable, visible indexes of a table. `UNUSABLE` and `INVISIBLE` indexes are left out because
/// the optimizer (and any index hint) cannot use them, so planning and the time-mode
/// `created_at` index check must not count them.
fn fetch_indexes(
    conn: &crate::OracleConn<'_>,
    resolver: &DictResolver,
    owner: &str,
    table_name: &str,
    pk_index_name: Option<&str>,
) -> Result<Vec<IndexMeta>> {
    let i_lvl = resolver.resolve(conn, DictView::Indexes)?;
    let ic_lvl = resolver.resolve(conn, DictView::IndColumns)?;
    let i_view = DictView::Indexes.qualified_name(i_lvl);
    let ic_view = DictView::IndColumns.qualified_name(ic_lvl);

    let rows = if i_lvl.has_owner_column() && ic_lvl.has_owner_column() {
        let sql = format!(
            "SELECT i.index_name, i.uniqueness, i.clustering_factor, i.distinct_keys, \
                    i.leaf_blocks, ic.column_name \
             FROM {i_view} i \
             JOIN {ic_view} ic \
               ON ic.index_owner = i.owner AND ic.index_name = i.index_name \
             WHERE i.table_owner = :1 AND i.table_name = :2 \
               AND i.status <> 'UNUSABLE' AND i.visibility = 'VISIBLE' \
             ORDER BY i.index_name, ic.column_position"
        );
        conn.query(&sql, &[&IdentBind(owner), &IdentBind(table_name)])
    } else {
        let sql = format!(
            "SELECT i.index_name, i.uniqueness, i.clustering_factor, i.distinct_keys, \
                    i.leaf_blocks, ic.column_name \
             FROM {i_view} i \
             JOIN {ic_view} ic ON ic.index_name = i.index_name \
             WHERE i.table_name = :1 AND i.status <> 'UNUSABLE' \
               AND i.visibility = 'VISIBLE' \
             ORDER BY i.index_name, ic.column_position"
        );
        conn.query(&sql, &[&IdentBind(table_name)])
    }
    .map_err(|e| Error::Backend(format!("query indexes failed: {e}")))?;

    let mut idx_map: BTreeMap<String, IndexMeta> = BTreeMap::new();
    for r in rows {
        let r = r.map_err(|e| Error::Backend(e.to_string()))?;
        let name: String = r.get(0).map_err(|e| Error::Backend(e.to_string()))?;
        let upper_name = name.to_ascii_uppercase();
        let uniqueness: String = r.get(1).map_err(|e| Error::Backend(e.to_string()))?;
        let cf: Option<i64> = r.get(2).map_err(|e| Error::Backend(e.to_string()))?;
        let dk: Option<i64> = r.get(3).map_err(|e| Error::Backend(e.to_string()))?;
        let lb: Option<i64> = r.get(4).map_err(|e| Error::Backend(e.to_string()))?;
        let col: String = r.get(5).map_err(|e| Error::Backend(e.to_string()))?;

        let entry = idx_map
            .entry(upper_name.clone())
            .or_insert_with(|| IndexMeta {
                is_primary_key: pk_index_name == Some(upper_name.as_str()),
                name: upper_name,
                unique: uniqueness == "UNIQUE",
                columns: Vec::new(),
                clustering_factor: opt_i64_to_u64(cf),
                distinct_keys: opt_i64_to_u64(dk),
                leaf_blocks: opt_i64_to_u64(lb),
            });
        entry.columns.push(col.to_ascii_uppercase());
    }

    // Oracle indexes on TIMESTAMP WITH TIME ZONE columns appear in *_IND_COLUMNS
    // as hidden virtual columns (`SYS_NC...$`) backed by `SYS_EXTRACT_UTC("COL")`
    // in *_IND_EXPRESSIONS. Resolve those back to the underlying column name so
    // schema discovery can verify the created-at index uniformly.
    let has_sys_nc = idx_map
        .values()
        .any(|idx| idx.columns.iter().any(|c| c.starts_with("SYS_NC")));
    if has_sys_nc && let Ok(ie_lvl) = resolver.resolve(conn, DictView::IndExpressions) {
        let ie_view = DictView::IndExpressions.qualified_name(ie_lvl);
        let expr_rows = if ie_lvl.has_owner_column() {
            let sql = format!(
                "SELECT index_name, column_position, column_expression \
                 FROM {ie_view} \
                 WHERE table_owner = :1 AND table_name = :2"
            );
            conn.query(&sql, &[&IdentBind(owner), &IdentBind(table_name)])
        } else {
            let sql = format!(
                "SELECT index_name, column_position, column_expression \
                 FROM {ie_view} \
                 WHERE table_name = :1"
            );
            conn.query(&sql, &[&IdentBind(table_name)])
        };
        if let Ok(expr_rows) = expr_rows {
            for r in expr_rows.flatten() {
                let Ok(idx_name) = r.get::<usize, String>(0) else {
                    continue;
                };
                let Ok(pos) = r.get::<usize, usize>(1) else {
                    continue;
                };
                let Ok(Some(expr)) = r.get::<usize, Option<String>>(2) else {
                    continue;
                };
                if let Some(col_name) = extract_indexed_column_from_expr(&expr)
                    && let Some(idx) = idx_map.get_mut(&idx_name.to_ascii_uppercase())
                    && pos >= 1
                    && pos <= idx.columns.len()
                    && idx.columns[pos - 1].starts_with("SYS_NC")
                {
                    idx.columns[pos - 1] = col_name;
                }
            }
        }
    }

    Ok(idx_map.into_values().collect())
}

/// Extract the underlying Oracle column name from a `*_IND_EXPRESSIONS` entry
/// such as `SYS_EXTRACT_UTC("CDC_CREATED_AT")` or `"CDC_CREATED_AT"`.
pub(crate) fn extract_indexed_column_from_expr(expr: &str) -> Option<String> {
    let trimmed = expr.trim();
    let inner = if let Some(rest) = trimmed
        .strip_prefix("SYS_EXTRACT_UTC(")
        .or_else(|| trimmed.strip_prefix("sys_extract_utc("))
    {
        rest.strip_suffix(')')?.trim()
    } else {
        trimmed
    };
    let unquoted = inner.strip_prefix('"')?.strip_suffix('"')?;
    if unquoted.is_empty() || unquoted.contains('"') {
        return None;
    }
    Some(unquoted.to_ascii_uppercase())
}

fn fetch_partitions(
    conn: &crate::OracleConn<'_>,
    resolver: &DictResolver,
    owner: &str,
    table_name: &str,
) -> Result<Vec<PartitionMeta>> {
    let lvl = resolver.resolve(conn, DictView::TabPartitions)?;
    let view = DictView::TabPartitions.qualified_name(lvl);

    let rows = if lvl.has_owner_column() {
        let sql = format!(
            "SELECT partition_name, partition_position, num_rows, blocks \
             FROM {view} WHERE table_owner = :1 AND table_name = :2 \
             ORDER BY partition_position"
        );
        conn.query(&sql, &[&IdentBind(owner), &IdentBind(table_name)])
    } else {
        let sql = format!(
            "SELECT partition_name, partition_position, num_rows, blocks \
             FROM {view} WHERE table_name = :1 ORDER BY partition_position"
        );
        conn.query(&sql, &[&IdentBind(table_name)])
    }
    .map_err(|e| Error::Backend(format!("query {view} failed: {e}")))?;

    let mut parts = Vec::new();
    for r in rows {
        let r = r.map_err(|e| Error::Backend(e.to_string()))?;
        let name: String = r.get(0).map_err(|e| Error::Backend(e.to_string()))?;
        let pos: i64 = r.get(1).map_err(|e| Error::Backend(e.to_string()))?;
        let num_rows: Option<i64> = r.get(2).map_err(|e| Error::Backend(e.to_string()))?;
        let blocks: Option<i64> = r.get(3).map_err(|e| Error::Backend(e.to_string()))?;
        parts.push(PartitionMeta {
            name: name.to_ascii_uppercase(),
            position: u32::try_from(pos).unwrap_or(0),
            num_rows: opt_i64_to_u64(num_rows),
            blocks: opt_i64_to_u64(blocks),
        });
    }
    Ok(parts)
}

/// Rows per round trip for the narrow (5-column) extent query.
const EXTENT_FETCH_ROWS: u32 = 2000;

fn query_wide(
    conn: &crate::OracleConn<'_>,
    sql: &str,
    params: &[&dyn oracle::sql_type::ToSql],
) -> oracle::Result<oracle::ResultSet<'static, oracle::Row>> {
    let rows = crate::session::effective_fetch_array_size(
        EXTENT_FETCH_ROWS,
        [
            OracleColumnType::Varchar2 { byte_len: 18 },
            OracleColumnType::Number {
                precision: None,
                scale: None,
            },
            OracleColumnType::Number {
                precision: None,
                scale: None,
            },
            OracleColumnType::Number {
                precision: None,
                scale: None,
            },
            OracleColumnType::Number {
                precision: None,
                scale: None,
            },
        ]
        .iter(),
    );
    conn.statement(sql)
        .fetch_array_size(rows)
        .build()?
        .into_result_set(params)
}

/// Fetch ordered extent rows from `DBA_EXTENTS` (or `USER_EXTENTS` for self-owned tables).
pub fn fetch_extents(
    conn: &crate::OracleConn<'_>,
    resolver: &DictResolver,
    owner: &str,
    table_name: &str,
    partition: Option<&str>,
) -> Result<Vec<ExtentRow>> {
    let owner = validate_ident(owner)?;
    let table_name = validate_ident(table_name)?;
    let ext_lvl = resolver.resolve(conn, DictView::Extents)?;
    let obj_lvl = resolver.resolve(conn, DictView::Objects)?;

    let ext_view = DictView::Extents.qualified_name(ext_lvl);
    let obj_view = DictView::Objects.qualified_name(obj_lvl);

    let mut extents = Vec::new();
    let rows = match (ext_lvl, partition) {
        (DictLevel::Dba, Some(part)) => {
            let part = validate_ident(part)?;
            let sql = format!(
                "SELECT ROWIDTOCHAR(DBMS_ROWID.ROWID_CREATE(1, o.data_object_id, e.relative_fno, e.block_id, 0)), \
                        o.data_object_id, e.relative_fno, e.block_id, e.blocks \
                 FROM {ext_view} e \
                 JOIN {obj_view} o \
                   ON o.owner = e.owner AND o.object_name = e.segment_name \
                  AND o.subobject_name = e.partition_name \
                  AND o.object_type IN ('TABLE PARTITION', 'TABLE SUBPARTITION') \
                 WHERE e.owner = :1 AND e.segment_name = :2 AND e.partition_name = :3 \
                 ORDER BY o.data_object_id, e.relative_fno, e.block_id"
            );
            query_wide(conn, &sql, &[&IdentBind(&owner), &IdentBind(&table_name), &IdentBind(&part)])
        }
        (DictLevel::Dba, None) => {
            let sql = format!(
                "SELECT ROWIDTOCHAR(DBMS_ROWID.ROWID_CREATE(1, o.data_object_id, e.relative_fno, e.block_id, 0)), \
                        o.data_object_id, e.relative_fno, e.block_id, e.blocks \
                 FROM {ext_view} e \
                 JOIN {obj_view} o \
                   ON o.owner = e.owner AND o.object_name = e.segment_name \
                  AND NVL(o.subobject_name, '~') = NVL(e.partition_name, '~') \
                  AND o.object_type IN ('TABLE', 'TABLE PARTITION', 'TABLE SUBPARTITION') \
                 WHERE e.owner = :1 AND e.segment_name = :2 \
                   AND e.segment_type IN ('TABLE', 'TABLE PARTITION', 'TABLE SUBPARTITION') \
                 ORDER BY o.data_object_id, e.relative_fno, e.block_id"
            );
            query_wide(conn, &sql, &[&IdentBind(&owner), &IdentBind(&table_name)])
        }
        (DictLevel::User, Some(part)) => {
            let part = validate_ident(part)?;
            let sql = format!(
                "SELECT ROWIDTOCHAR(DBMS_ROWID.ROWID_CREATE(1, o.data_object_id, e.relative_fno, e.block_id, 0)), \
                        o.data_object_id, e.relative_fno, e.block_id, e.blocks \
                 FROM {ext_view} e \
                 JOIN USER_OBJECTS o \
                   ON o.object_name = e.segment_name AND o.subobject_name = e.partition_name \
                 WHERE e.segment_name = :1 AND e.partition_name = :2 \
                 ORDER BY o.data_object_id, e.relative_fno, e.block_id"
            );
            query_wide(conn, &sql, &[&IdentBind(&table_name), &IdentBind(&part)])
        }
        (DictLevel::User, None) => {
            let sql = format!(
                "SELECT ROWIDTOCHAR(DBMS_ROWID.ROWID_CREATE(1, o.data_object_id, e.relative_fno, e.block_id, 0)), \
                        o.data_object_id, e.relative_fno, e.block_id, e.blocks \
                 FROM {ext_view} e \
                 JOIN USER_OBJECTS o \
                   ON o.object_name = e.segment_name \
                  AND NVL(o.subobject_name, '~') = NVL(e.partition_name, '~') \
                 WHERE e.segment_name = :1 \
                 ORDER BY o.data_object_id, e.relative_fno, e.block_id"
            );
            query_wide(conn, &sql, &[&IdentBind(&table_name)])
        }
        (DictLevel::All, _) => {
            return Err(Error::InvalidInput(
                "ALL_EXTENTS does not exist in Oracle".into(),
            ));
        }
    }
    .map_err(|e| Error::Backend(format!("query {ext_view} failed: {e}")))?;

    for r in rows {
        let r = r.map_err(|e| Error::Backend(e.to_string()))?;
        let rid: String = r.get(0).map_err(|e| Error::Backend(e.to_string()))?;
        let data_object_id: i64 = r.get(1).map_err(|e| Error::Backend(e.to_string()))?;
        let relative_fno: i64 = r.get(2).map_err(|e| Error::Backend(e.to_string()))?;
        let block_id: i64 = r.get(3).map_err(|e| Error::Backend(e.to_string()))?;
        let blocks: i64 = r.get(4).map_err(|e| Error::Backend(e.to_string()))?;
        extents.push(ExtentRow {
            start_rowid: OracleRowId(rid),
            data_object_id,
            relative_fno,
            block_id,
            blocks: u64::try_from(blocks).unwrap_or(1),
        });
    }
    Ok(extents)
}

/// Fetch histogram endpoints for a column from `DBA_TAB_HISTOGRAMS` / `ALL_TAB_HISTOGRAMS` / `USER_TAB_HISTOGRAMS`.
pub fn fetch_histogram_endpoints(
    conn: &crate::OracleConn<'_>,
    resolver: &DictResolver,
    owner: &str,
    table_name: &str,
    column_name: &str,
) -> Result<Vec<HistogramEndpoint>> {
    let owner = validate_ident(owner)?;
    let table_name = validate_ident(table_name)?;
    let column_name = validate_ident(column_name)?;
    let lvl = resolver.resolve(conn, DictView::TabHistograms)?;
    let view = DictView::TabHistograms.qualified_name(lvl);

    let rows = if lvl.has_owner_column() {
        let sql = format!(
            "SELECT endpoint_number, endpoint_value, endpoint_actual_value \
             FROM {view} \
             WHERE owner = :1 AND table_name = :2 AND column_name = :3 \
             ORDER BY endpoint_number"
        );
        conn.query(
            &sql,
            &[
                &IdentBind(&owner),
                &IdentBind(&table_name),
                &IdentBind(&column_name),
            ],
        )
    } else {
        let sql = format!(
            "SELECT endpoint_number, endpoint_value, endpoint_actual_value \
             FROM {view} \
             WHERE table_name = :1 AND column_name = :2 \
             ORDER BY endpoint_number"
        );
        conn.query(&sql, &[&IdentBind(&table_name), &IdentBind(&column_name)])
    }
    .map_err(|e| Error::Backend(format!("query {view} failed: {e}")))?;

    let mut out = Vec::new();
    for r in rows {
        let r = r.map_err(|e| Error::Backend(e.to_string()))?;
        let num: i64 = r.get(0).map_err(|e| Error::Backend(e.to_string()))?;
        let val: f64 = r.get(1).map_err(|e| Error::Backend(e.to_string()))?;
        let actual: Option<String> = r.get(2).map_err(|e| Error::Backend(e.to_string()))?;
        out.push(HistogramEndpoint {
            endpoint_number: num,
            endpoint_value: val,
            endpoint_actual_value: actual,
        });
    }
    Ok(out)
}

#[cfg(test)]
mod tests {
    use super::extract_indexed_column_from_expr;

    #[test]
    fn extracts_column_name_from_sys_extract_utc_index_expression() {
        assert_eq!(
            extract_indexed_column_from_expr(r#"SYS_EXTRACT_UTC("CDC_CREATED_AT")"#).as_deref(),
            Some("CDC_CREATED_AT")
        );
        assert_eq!(
            extract_indexed_column_from_expr(r#"  sys_extract_utc( "ts_col" ) "#).as_deref(),
            Some("TS_COL")
        );
        assert_eq!(
            extract_indexed_column_from_expr(r#""PLAIN_COL""#).as_deref(),
            Some("PLAIN_COL")
        );
        assert_eq!(
            extract_indexed_column_from_expr(r#"TRUNC("COL",'MI')"#),
            None
        );
        assert_eq!(
            extract_indexed_column_from_expr(r#"SYS_EXTRACT_UTC("")"#),
            None
        );
    }
}
