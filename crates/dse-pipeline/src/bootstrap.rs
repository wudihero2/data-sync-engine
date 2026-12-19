//! Table bootstrap: read the Oracle schema, ensure Doris `log`, `raw` and `raw_v`, report drift.

use crate::context::{PipelineContext, SyncMode, TableEntry};
use crate::schema::{DorisLocation, engine_schema, table_ddl};
use crate::source::OracleEngineSource;
use dse_core::Result;
use dse_core::meta_columns::MetaColumnNames;
use dse_engine::TableSchema;
use dse_sink_doris::Doris;
use dse_sink_doris::ddl::{DdlOptions, DdlReport, TableDdl};
use dse_source_oracle::{CdcColumnNames, SourceSchema, SourceSchemaOptions};
use std::collections::HashMap;
use std::sync::Arc;

/// A table binding: where the rows come from and how they are synced.
#[derive(Debug, Clone)]
pub struct TableSpec {
    /// Engine table name (state, leases, `Split::table`).
    pub table: String,
    /// Oracle owner and table.
    pub owner: String,
    pub source_table: String,
    /// CDC table (in `owner`) and its column names; required for [`SyncMode::Cdc`].
    pub cdc_table: Option<(String, CdcColumnNames)>,
    pub mode: SyncMode,
    pub meta: MetaColumnNames,
    pub meta_version: Option<u64>,
    pub schema_options: SourceSchemaOptions,
    pub doris: DorisLocation,
    pub ddl_options: DdlOptions,
}

/// What [`bootstrap_table`] found and did.
#[derive(Debug, Clone)]
pub struct BootstrapReport {
    pub source_schema: SourceSchema,
    pub schema: Arc<TableSchema>,
    pub ddl: TableDdl,
    /// Objects created or found, and any layout drift (`report.is_clean()`).
    pub report: DdlReport,
}

/// Read `spec`'s `SourceSchema` from `source`, register the table on the source, and ensure the
/// Doris tables with ddl.rs. Existing tables are compared, never altered: drift is reported.
pub async fn bootstrap_table(
    source: &OracleEngineSource,
    doris: &Doris,
    spec: &TableSpec,
) -> Result<BootstrapReport> {
    let cdc = match (&spec.mode, &spec.cdc_table) {
        (SyncMode::Cdc, None) => {
            return Err(dse_core::Error::InvalidInput(format!(
                "{}: CDC mode needs a CDC table",
                spec.table
            )));
        }
        (_, Some((t, cols))) => Some((t.as_str(), cols.clone())),
        (_, None) => None,
    };
    let source_schema = source
        .client()
        .source_schema(&spec.owner, &spec.source_table, cdc, &spec.schema_options)
        .await?;
    source_schema.validate_meta_names(&spec.meta)?;
    let watermark = match &spec.mode {
        SyncMode::Incremental { watermark_column } => Some(watermark_column.as_str()),
        SyncMode::Cdc => None,
    };
    let schema = Arc::new(engine_schema(
        &source_schema,
        &spec.table,
        spec.meta.clone(),
        watermark,
    )?);
    source.register(
        &spec.table,
        source_schema.clone(),
        schema.watermark_column.clone(),
    );
    let ddl = table_ddl(
        &source_schema,
        Arc::clone(&schema),
        &spec.doris,
        spec.ddl_options.clone(),
    );
    let report = ddl.ensure(doris).await?;
    Ok(BootstrapReport {
        source_schema,
        schema,
        ddl,
        report,
    })
}

impl BootstrapReport {
    /// The registry entry for `ctx.put_table`.
    pub fn entry(&self, spec: &TableSpec, source_name: &str) -> TableEntry {
        let mut cdc_tables = HashMap::new();
        if let Some(c) = &self.source_schema.cdc {
            cdc_tables.insert(
                source_name.to_string(),
                (c.owner.clone(), c.table.clone(), c.columns.clone()),
            );
        }
        TableEntry {
            ddl: self.ddl.clone(),
            source: source_name.to_string(),
            mode: spec.mode.clone(),
            cdc_tables,
            meta_version: spec.meta_version,
            epoch_start_serial: None,
        }
    }
}

/// Bootstrap `spec` on `source` and register it in `ctx`. Each mirror `(source, owner)` (the
/// same table on another source, e.g. MFGB for MFGA) is checked for the same layout and
/// registered too, so SwitchSource and Reconcile can use it later.
pub async fn bootstrap_into(
    ctx: &PipelineContext,
    source: &OracleEngineSource,
    mirrors: &[(&OracleEngineSource, &str)],
    doris: &Doris,
    spec: &TableSpec,
) -> Result<BootstrapReport> {
    let rep = bootstrap_table(source, doris, spec).await?;
    let mut entry = rep.entry(spec, dse_engine::EngineSource::source_name(source));
    for (m, owner) in mirrors {
        let cdc = spec
            .cdc_table
            .as_ref()
            .map(|(t, c)| (t.as_str(), c.clone()));
        let ms = m
            .client()
            .source_schema(owner, &spec.source_table, cdc, &spec.schema_options)
            .await
            .map_err(|error| {
                mirror_schema_error(
                    error,
                    &spec.table,
                    owner,
                    &spec.source_table,
                    dse_engine::EngineSource::source_name(*m),
                )
            })?;
        let mirror_schema = engine_schema(&ms, &spec.table, spec.meta.clone(), None)?;
        if mirror_schema.columns != rep.schema.columns
            || mirror_schema.unique_key != rep.schema.unique_key
        {
            return Err(dse_core::Error::InvalidInput(format!(
                "{}: {} has a different layout than {}",
                spec.table,
                dse_engine::EngineSource::source_name(*m),
                dse_engine::EngineSource::source_name(source)
            )));
        }
        m.register(&spec.table, ms.clone(), rep.schema.watermark_column.clone());
        if let Some(c) = &ms.cdc {
            entry.cdc_tables.insert(
                dse_engine::EngineSource::source_name(*m).to_string(),
                (c.owner.clone(), c.table.clone(), c.columns.clone()),
            );
        }
    }
    ctx.put_table(entry)?;
    Ok(rep)
}

/// Add the mirror identity to a missing or invisible Oracle table error.
pub fn mirror_schema_error(
    error: dse_core::Error,
    table: &str,
    owner: &str,
    source_table: &str,
    mirror: &str,
) -> dse_core::Error {
    match error {
        dse_core::Error::NotFound => dse_core::Error::InvalidInput(format!(
            "table '{table}': {owner}.{source_table} not found or not visible in mirror source '{mirror}' of source_group (every table of a group must exist in each mirror)"
        )),
        other => other,
    }
}

#[cfg(test)]
mod mirror_error_tests {
    #[test]
    fn missing_mirror_names_the_logical_and_physical_table() {
        let error =
            super::mirror_schema_error(dse_core::Error::NotFound, "X", "OWNER", "T", "MFGB");
        assert!(matches!(&error, dse_core::Error::InvalidInput(_)));
        let message = error.to_string();
        for part in ["'X'", "OWNER.T", "'MFGB'", "each mirror"] {
            assert!(message.contains(part));
        }
        assert!(matches!(
            super::mirror_schema_error(dse_core::Error::Busy, "X", "O", "T", "M"),
            dse_core::Error::Busy
        ));
    }
}
