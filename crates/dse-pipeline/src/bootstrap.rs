//! Table bootstrap: read the Oracle schema, ensure Doris `log`, `raw` and `raw_v`, report drift.

use crate::context::{PipelineContext, SyncMode, TableEntry};
use crate::schema::{DorisLocation, engine_schema, table_ddl};
use crate::source::OracleEngineSource;
use dse_core::Result;
use dse_core::meta_columns::MetaColumnNames;
use dse_core::{CdcCaptureMode, CdcCaptureSpec};
use dse_engine::TableSchema;
use dse_sink_doris::Doris;
use dse_sink_doris::ddl::{DdlOptions, DdlReport, TableDdl};
use dse_source_oracle::{
    CdcColumnNames, CdcTimeColumnNames, SourceSchema, SourceSchemaOptions, TableMeta,
};
use std::collections::HashMap;
use std::sync::Arc;
use tracing::warn;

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
    /// Optional per-table CDC flush `max_wait` override in milliseconds (200..=60000).
    pub max_wait_ms: Option<u64>,
    /// How the CDC queue table is captured (serial `SERIAL_ID` or time capture) and the
    /// time-capture knobs.
    pub cdc_capture: CdcCaptureSpec,
}

impl TableSpec {
    pub fn is_time_capture(&self) -> bool {
        self.cdc_capture.mode == CdcCaptureMode::Time
    }

    /// `cdc_table` as a time-capture queue description (op, created-at, optional SCN).
    fn time_names(&self, cols: &CdcColumnNames) -> CdcTimeColumnNames {
        CdcTimeColumnNames {
            op_type: cols.op_type.clone(),
            created_at: cols.created_at.clone(),
            scn: self.cdc_capture.scn_column.clone(),
        }
    }
}

/// What [`bootstrap_table`] found and did.
#[derive(Debug, Clone)]
pub struct BootstrapReport {
    pub source_schema: SourceSchema,
    pub schema: Arc<TableSchema>,
    pub ddl: TableDdl,
    /// Objects created or found, and any layout drift (`report.is_clean()`).
    pub report: DdlReport,
    /// Advisory warnings for missing leading Oracle indexes on `SERIAL_ID` or `watermark_column`.
    pub index_warnings: Vec<String>,
}

/// Returns `true` when `meta.indexes` contains an index whose leading (first) column matches
/// `column` case-insensitively.
pub fn has_leading_index(meta: &TableMeta, column: &str) -> bool {
    let target = column.trim();
    if target.is_empty() {
        return false;
    }
    meta.indexes.iter().any(|idx| {
        idx.columns
            .first()
            .is_some_and(|c| c.eq_ignore_ascii_case(target))
    })
}

/// Check `TableMeta.indexes` for a leading index on `SERIAL_ID` (CDC) or `watermark_column`
/// (incremental) so polling does not degrade into full Oracle table scans.
pub fn check_leading_indexes(
    src_meta: &TableMeta,
    cdc_meta: Option<&TableMeta>,
    spec: &TableSpec,
) -> Vec<String> {
    let mut warnings = Vec::new();
    match &spec.mode {
        // Time capture refuses a queue table without a created-at index (`with_time_cdc_table`).
        SyncMode::Cdc if spec.is_time_capture() => {}
        SyncMode::Cdc => {
            if let (Some(cdc_m), Some((_, cols))) = (cdc_meta, &spec.cdc_table)
                && !has_leading_index(cdc_m, &cols.serial_id)
            {
                warnings.push(format!(
                    "table '{}': Oracle CDC table {}.{} has no leading index on '{}' (CDC polling may full-scan)",
                    spec.table, cdc_m.owner, cdc_m.table_name, cols.serial_id
                ));
            }
        }
        SyncMode::Incremental { watermark_column } => {
            let wm = watermark_column.trim();
            if !wm.is_empty() && !has_leading_index(src_meta, wm) {
                warnings.push(format!(
                    "table '{}': Oracle source table {}.{} has no leading index on watermark column '{}' (incremental polling may full-scan)",
                    spec.table, src_meta.owner, src_meta.table_name, wm
                ));
            }
        }
    }
    warnings
}

/// Read `spec`'s `SourceSchema` from `source`, check leading indexes on `SERIAL_ID` /
/// `watermark_column`, register the table on the source, and ensure the Doris tables with ddl.rs.
/// Existing tables are compared, never altered: drift is reported.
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
    let tz = source.client().connector().timezone();
    let src_meta = source
        .client()
        .table_metadata_fresh(&spec.owner, &spec.source_table)
        .await?;
    let mut source_schema = SourceSchema::from_table_meta(&src_meta, tz, &spec.schema_options)?;
    let cdc_meta = if let Some((cdc_table, cols)) = cdc {
        let cm = source
            .client()
            .table_metadata_fresh(&spec.owner, cdc_table)
            .await?;
        source_schema = if spec.is_time_capture() {
            let names = spec.time_names(&cols);
            source_schema.with_time_cdc_table(&cm, names)?
        } else {
            source_schema.with_cdc_table(&cm, cols)?
        };
        Some(cm)
    } else {
        None
    };
    let index_warnings = check_leading_indexes(&src_meta, cdc_meta.as_ref(), spec);
    for msg in &index_warnings {
        warn!(table = %spec.table, "{msg}");
    }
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
    if spec.is_time_capture() {
        // Time capture writes `cdc_rowid`; a log created before that column existed must get
        // it through the gated add-missing operation first (checked, never altered here).
        ddl.require_optional_log_columns(doris).await?;
    }
    Ok(BootstrapReport {
        source_schema,
        schema,
        ddl,
        report,
        index_warnings,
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
            max_wait_ms: spec.max_wait_ms,
            cdc_capture: spec.cdc_capture.clone(),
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
        let ms = match &spec.cdc_table {
            Some((t, c)) if spec.is_time_capture() => {
                m.client()
                    .source_schema_time_cdc(
                        owner,
                        &spec.source_table,
                        t,
                        spec.time_names(c),
                        &spec.schema_options,
                    )
                    .await
            }
            cdc => {
                let cdc = cdc.as_ref().map(|(t, c)| (t.as_str(), c.clone()));
                m.client()
                    .source_schema(owner, &spec.source_table, cdc, &spec.schema_options)
                    .await
            }
        }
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

    #[test]
    fn check_leading_indexes_warns_when_serial_or_watermark_unindexed() {
        use super::*;
        use dse_source_oracle::metadata::{IndexMeta, TableStats};

        let make_meta = |table: &str, indexes: Vec<IndexMeta>| TableMeta {
            owner: "MFG".into(),
            table_name: table.into(),
            is_view: false,
            is_iot: false,
            partitioned: false,
            columns: Vec::new(),
            primary_key: Vec::new(),
            unique_keys: Vec::new(),
            indexes,
            partitions: Vec::new(),
            stats: TableStats::default(),
        };
        let idx = |cols: &[&str]| IndexMeta {
            name: "IDX".into(),
            unique: false,
            is_primary_key: false,
            columns: cols.iter().map(|s| (*s).to_string()).collect(),
            clustering_factor: None,
            distinct_keys: None,
            leaf_blocks: None,
        };
        let base_spec = |mode: SyncMode| TableSpec {
            table: "lot_hist".into(),
            owner: "MFG".into(),
            source_table: "LOT_HIST".into(),
            cdc_table: Some(("LOT_HIST_CDC".into(), CdcColumnNames::default())),
            mode,
            meta: MetaColumnNames::defaults(),
            meta_version: Some(1),
            schema_options: SourceSchemaOptions::default(),
            doris: DorisLocation {
                log_db: "log".into(),
                log_table: "lot_hist".into(),
                raw_db: "raw".into(),
                raw_table: "lot_hist".into(),
                raw_v_db: "raw_v".into(),
            },
            ddl_options: DdlOptions::default(),
            max_wait_ms: None,
            cdc_capture: CdcCaptureSpec::default(),
        };

        // CDC without leading SERIAL_ID index -> warns (even if SERIAL_ID is 2nd column).
        let src = make_meta("LOT_HIST", vec![]);
        let cdc_non_leading = make_meta("LOT_HIST_CDC", vec![idx(&["OP_TYPE", "SERIAL_ID"])]);
        let w = check_leading_indexes(&src, Some(&cdc_non_leading), &base_spec(SyncMode::Cdc));
        assert_eq!(w.len(), 1);
        assert!(w[0].contains("SERIAL_ID"), "{}", w[0]);

        // CDC with leading SERIAL_ID index -> clean.
        let cdc_leading = make_meta("LOT_HIST_CDC", vec![idx(&["SERIAL_ID", "OP_TYPE"])]);
        assert!(
            check_leading_indexes(&src, Some(&cdc_leading), &base_spec(SyncMode::Cdc)).is_empty()
        );

        // Incremental without leading watermark index -> warns; with leading -> clean.
        let incr_spec = base_spec(SyncMode::Incremental {
            watermark_column: "UPDATED_AT".into(),
        });
        let w = check_leading_indexes(&src, None, &incr_spec);
        assert_eq!(w.len(), 1);
        assert!(w[0].contains("UPDATED_AT"), "{}", w[0]);

        let src_indexed = make_meta("LOT_HIST", vec![idx(&["UPDATED_AT"])]);
        assert!(check_leading_indexes(&src_indexed, None, &incr_spec).is_empty());
    }
}
