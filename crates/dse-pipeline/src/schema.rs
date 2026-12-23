//! `SourceSchema` (Oracle) -> engine `TableSchema` and Doris `TableDdl`.

use dse_core::Result;
use dse_core::meta_columns::MetaColumnNames;
use dse_engine::{CdcColumns, ColumnDef, TableSchema};
use dse_sink_doris::apply::TableBinding;
use dse_sink_doris::ddl::{DdlOptions, TableDdl};
use dse_source_oracle::SourceSchema;
use std::sync::Arc;

/// Engine description of `source` under the engine table name `table`.
///
/// Columns keep the Oracle order, names and Arrow types; the unique key and CDC column names
/// come from the source; `meta` names the metadata columns and `watermark` (BatchIncr) must be
/// a source column.
pub fn engine_schema(
    source: &SourceSchema,
    table: &str,
    meta: MetaColumnNames,
    watermark: Option<&str>,
) -> Result<TableSchema> {
    let cdc = source
        .cdc
        .as_ref()
        .map(|c| CdcColumns {
            serial_id: c.columns.serial_id.clone(),
            op: c.columns.op_type.clone(),
            created_at: c.columns.created_at.clone(),
            scn: c.scn_column.clone(),
        })
        .unwrap_or_default();
    let capture_mode = source.cdc.as_ref().map(|c| c.mode).unwrap_or_default();
    // The time-capture reader works in native created-at coordinates: the source time zone's
    // wall clock for a TZ-naive column, UTC otherwise.
    let created_at_tz = source
        .cdc
        .as_ref()
        .filter(|c| !c.created_at_type.has_explicit_tz())
        .map(|_| source.timezone);
    let schema = TableSchema::new(
        table,
        source
            .columns
            .iter()
            .map(|c| ColumnDef::new(&c.name, c.arrow_type.clone(), c.nullable)),
        source.unique_key.iter().cloned(),
        cdc,
        meta,
    )?
    .with_capture_mode(capture_mode)
    .with_created_at_tz(created_at_tz);
    match watermark {
        Some(w) => {
            let name = source
                .column(w)
                .map(|c| c.name.clone())
                .unwrap_or_else(|| w.to_string());
            schema.with_watermark(name)
        }
        None => Ok(schema),
    }
}

/// Where a table lives in Doris.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DorisLocation {
    pub log_db: String,
    pub log_table: String,
    pub raw_db: String,
    pub raw_table: String,
    pub raw_v_db: String,
}

impl DorisLocation {
    /// `log_db.{table}_log`, `raw_db.{table}` and `raw_v_db.{table}`.
    pub fn new(table: &str, log_db: &str, raw_db: &str, raw_v_db: &str) -> Self {
        Self {
            log_db: log_db.into(),
            log_table: format!("{table}_log"),
            raw_db: raw_db.into(),
            raw_table: table.into(),
            raw_v_db: raw_v_db.into(),
        }
    }

    pub fn binding(&self, schema: Arc<TableSchema>) -> TableBinding {
        TableBinding {
            schema,
            log_db: self.log_db.clone(),
            log_table: self.log_table.clone(),
            raw_db: self.raw_db.clone(),
            raw_table: self.raw_table.clone(),
        }
    }
}

/// DDL for `schema` at `loc`, with the Doris column types dse-source-oracle derived.
pub fn table_ddl(
    source: &SourceSchema,
    schema: Arc<TableSchema>,
    loc: &DorisLocation,
    options: DdlOptions,
) -> TableDdl {
    let mut ddl = TableDdl::new(loc.binding(schema), &loc.raw_v_db).with_options(options);
    for c in &source.columns {
        ddl = ddl.with_source_type(&c.name, &c.doris_type);
    }
    ddl
}
