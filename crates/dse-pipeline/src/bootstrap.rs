//! Table bootstrap: read the Oracle schema, ensure Doris `log`, `raw` and `raw_v`, report drift.

use crate::context::{PipelineContext, SyncMode, TableEntry};
use crate::schema::{DorisLocation, engine_schema, table_ddl};
use crate::source::OracleEngineSource;
use dse_core::Result;
use dse_core::meta_columns::MetaColumnNames;
use dse_core::{CdcCaptureMode, CdcCaptureSpec};
use dse_engine::TableSchema;
use dse_sink_doris::Doris;
use dse_sink_doris::ddl::{DdlOptions, DdlReport, ObjectState, TableDdl, UNIQUE_KEY_DIFF};
use dse_source_oracle::{
    CdcColumnNames, CdcTimeColumnNames, SourceSchema, SourceSchemaOptions, TableMeta,
    TimeCaptureDstCheck, TimeCaptureOrderCheck,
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
    /// Per-table tuning overrides (`SyncTableConfig::tuning`).
    pub tuning: dse_core::TableTuning,
    /// Suspect-hole threshold of the table's source (`SourceConfig::hole_suspect_after_secs`).
    pub hole_suspect_after: Option<std::time::Duration>,
    /// How the CDC queue table is captured (serial `SERIAL_ID` or time capture) and the
    /// time-capture knobs.
    pub cdc_capture: CdcCaptureSpec,
    /// Operator acknowledgement of the autumn DST fall-back ordering risk (time capture on a
    /// TZ-naive created-at column in a DST zone without `CDC_SCN`); otherwise such a table is
    /// refused (`SourceSchema::validate_time_capture_dst_safety`).
    pub accept_dst_fallback_risk: bool,
    /// Operator acknowledgement that a time-capture table without `CDC_SCN` has a created-at
    /// column coarser than microseconds (`DATE`, `TIMESTAMP(p < 6)`), so changes of one key in
    /// the same unit tie (review TC-2); otherwise it is refused
    /// (`SourceSchema::validate_time_capture_order_precision`). Identity-level: needs approval.
    pub accept_tied_order_risk: bool,
    /// Operator acknowledgement that a BatchIncr table on a NUMBER watermark runs without
    /// `tuning.incr_overlap_units` (late commits of lower values are missed; design 6).
    /// Identity-level: needs approval.
    pub accept_late_commit_risk: bool,
    /// Raw partitioning (`SyncTableConfig::layout.raw_partition`); `None`: unpartitioned.
    pub raw_partition: Option<dse_core::RawPartition>,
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
    /// Incremental tables: whether the source has a leading index on the watermark column
    /// (read once here from the dictionary; picks the BatchIncr round shape). `None` for CDC.
    pub watermark_indexed: Option<bool>,
}

/// Smallest settle window for a TZ-naive time-capture column in a DST time zone. After the
/// autumn fall-back the wall clock repeats an hour below `hw_ts`; only the sweep finds those
/// rows, and it reaches back `settle_window` from `hw_ts`, so the window must span the
/// repeated hour plus a margin for late commits.
pub const MIN_SETTLE_WINDOW_DST_SECS: u64 = 75 * 60;

/// Refuse a time-capture config whose settle window cannot cover the repeated fall-back hour
/// of a TZ-naive `created_at` in a DST-observing time zone (also with `CDC_SCN`: SCN orders
/// rows, but the reads are by created-at).
pub fn check_dst_settle_window(
    table: &str,
    created_at_has_tz: bool,
    timezone: chrono_tz::Tz,
    settle_window: std::time::Duration,
    reference_year: i32,
) -> Result<()> {
    if created_at_has_tz
        || settle_window.as_secs() >= MIN_SETTLE_WINDOW_DST_SECS
        || !dse_source_oracle::timezone_observes_dst(timezone, reference_year)
    {
        return Ok(());
    }
    Err(dse_core::Error::InvalidInput(format!(
        "table {table}: time capture on a TZ-naive created-at column in DST time zone \
         '{timezone}' needs settle_window_secs >= {MIN_SETTLE_WINDOW_DST_SECS} (got {}) so the \
         sweep covers the repeated autumn fall-back hour",
        settle_window.as_secs()
    )))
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

/// The SCN `__seq` layout holds SCNs below `2^48` ([`dse_core::seq::SCN_LAYOUT_MAX_SCN`]):
/// refuse a database already past it (the stream would fail on its first row), and warn when it
/// is past half of it.
pub fn check_scn_layout(table: &str, current_scn: u64) -> dse_core::Result<()> {
    let max = dse_core::seq::SCN_LAYOUT_MAX_SCN;
    if current_scn >= max {
        return Err(dse_core::Error::InvalidInput(format!(
            "{table}: the database SCN {current_scn} is not below 2^48 ({max}), the largest \
             SCN the time-capture __seq layout with CDC_SCN holds; capture this table without \
             scn_column"
        )));
    }
    if current_scn >= max / 2 {
        warn!(
            table,
            current_scn, "the database SCN is past half of the 2^48 time-capture SCN limit"
        );
    }
    Ok(())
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
            let s = source_schema.with_time_cdc_table(&cm, names)?;
            check_dst_settle_window(
                &spec.table,
                s.cdc_table()?.created_at_type.has_explicit_tz(),
                s.timezone,
                spec.cdc_capture.time_config()?.settle_window,
                chrono::Datelike::year(&chrono::Utc::now()),
            )?;
            match s.validate_time_capture_order_precision(spec.accept_tied_order_risk)? {
                TimeCaptureOrderCheck::Safe => {}
                TimeCaptureOrderCheck::AcceptedWithRisk { created_at_type } => warn!(
                    table = %spec.table,
                    created_at_type = ?created_at_type,
                    "time capture without CDC_SCN on a created-at column coarser than \
                     microseconds: changes of one key in the same unit tie (risk accepted; \
                     ties are broken by ROWID and alerted as DSE-015)"
                ),
            }
            if spec.cdc_capture.scn_column.is_some() {
                check_scn_layout(&spec.table, source.client().current_scn().await?)?;
            }
            match s.validate_time_capture_dst_safety(spec.accept_dst_fallback_risk)? {
                TimeCaptureDstCheck::Safe => {}
                TimeCaptureDstCheck::AcceptedWithRisk { timezone, .. } => warn!(
                    table = %spec.table,
                    timezone = %timezone,
                    "time capture on a TZ-naive created-at column in a DST time zone without \
                     CDC_SCN: the autumn fall-back hour may be ordered wrongly (risk accepted)"
                ),
            }
            s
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
    let watermark_indexed = watermark.map(|w| has_leading_index(&src_meta, w));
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
    source.set_chunk_override(&spec.table, &spec.tuning);
    let ddl = table_ddl(
        &source_schema,
        Arc::clone(&schema),
        &spec.doris,
        spec.ddl_options.clone(),
    )
    .with_raw_partition(spec.raw_partition.clone());
    let report = ddl.ensure(doris).await?;
    check_identity_layout(spec, &report, &source_schema)?;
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
        watermark_indexed,
    })
}

/// Refuse an existing raw table whose layout contradicts the configured identity (GC-01,
/// GO-07): a different `UNIQUE KEY` than `uk_cols`, or a different type on a column with a
/// `number_overrides` entry. Such a table is never altered in place, and neither DataInit nor a
/// Full can fix it (their shadow table is `CREATE TABLE ... LIKE` the live one), so the raw
/// table has to be rebuilt (docs/runbook.md, "Changing uk_cols or number_overrides").
pub fn check_identity_layout(
    spec: &TableSpec,
    report: &DdlReport,
    source_schema: &SourceSchema,
) -> Result<()> {
    if report.raw != ObjectState::Existing {
        return Ok(());
    }
    let raw = format!("{}.{}", spec.doris.raw_db, spec.doris.raw_table);
    let overridden: Vec<&str> = source_schema
        .columns
        .iter()
        .filter(|c| c.overridden)
        .map(|c| c.name.as_str())
        .collect();
    let mut problems = Vec::new();
    for d in report.diffs.iter().filter(|d| d.object == raw) {
        if d.what == UNIQUE_KEY_DIFF {
            problems.push(format!(
                "UNIQUE KEY is ({}) but uk_cols resolve to ({})",
                d.actual, d.expected
            ));
        } else if d.what == "type"
            && let Some(col) = d.column.as_deref()
            && overridden.iter().any(|o| o.eq_ignore_ascii_case(col))
        {
            problems.push(format!(
                "column {col} is {} but number_overrides maps it to {}",
                d.actual, d.expected
            ));
        }
    }
    if problems.is_empty() {
        return Ok(());
    }
    Err(dse_core::Error::InvalidInput(format!(
        "{}: existing raw table {raw} does not match the configured identity: {}. An existing \
         raw table is never altered and DataInit keeps its layout (the shadow is created LIKE \
         it): rebuild the raw table first (rename or drop {raw}, let bootstrap create it with \
         the new layout), then run DataInit (docs/runbook.md, 'Changing uk_cols or \
         number_overrides')",
        spec.table,
        problems.join("; ")
    )))
}

/// The result of one time-capture preflight check in a dry run.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PreflightOutcome {
    Ok,
    Fail(String),
    /// The check cannot run because something it depends on failed.
    NotApplicable(String),
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PreflightItem {
    pub id: &'static str,
    pub outcome: PreflightOutcome,
}

fn outcome(r: Result<()>) -> PreflightOutcome {
    match r {
        Ok(()) => PreflightOutcome::Ok,
        Err(e) => PreflightOutcome::Fail(e.to_string()),
    }
}

/// The checks `bootstrap_table` makes for a time-capture spec, each run on its own so a dry run
/// reports every result (the real preflight stops at the first failure). Reads only: it
/// registers nothing and alters nothing. `Err` means the metadata could not be read at all.
///
/// Ids: `created_at_index`, `queue_layout`, `dst_guard`, `cdc_rowid`.
pub async fn time_preflight_checks(
    source: &OracleEngineSource,
    doris: &Doris,
    spec: &TableSpec,
) -> Result<Vec<PreflightItem>> {
    let Some((cdc_table, cols)) = &spec.cdc_table else {
        return Err(dse_core::Error::InvalidInput(format!(
            "{}: time capture needs a CDC table",
            spec.table
        )));
    };
    let tz = source.client().connector().timezone();
    let src_meta = source
        .client()
        .table_metadata_fresh(&spec.owner, &spec.source_table)
        .await?;
    let base = SourceSchema::from_table_meta(&src_meta, tz, &spec.schema_options)?;
    let cm = source
        .client()
        .table_metadata_fresh(&spec.owner, cdc_table)
        .await?;
    let (index, layout) = base.time_cdc_dry_run(&cm, spec.time_names(cols));
    let mut out = vec![PreflightItem {
        id: "created_at_index",
        outcome: outcome(index),
    }];
    let schema = match layout {
        Ok(s) => {
            out.push(PreflightItem {
                id: "queue_layout",
                outcome: PreflightOutcome::Ok,
            });
            Some(s)
        }
        Err(e) => {
            out.push(PreflightItem {
                id: "queue_layout",
                outcome: PreflightOutcome::Fail(e.to_string()),
            });
            None
        }
    };
    let blocked = || PreflightOutcome::NotApplicable("needs a valid queue table layout".into());
    let Some(s) = schema else {
        out.push(PreflightItem {
            id: "dst_guard",
            outcome: blocked(),
        });
        out.push(PreflightItem {
            id: "cdc_rowid",
            outcome: blocked(),
        });
        return Ok(out);
    };
    let dst = (|| -> Result<()> {
        check_dst_settle_window(
            &spec.table,
            s.cdc_table()?.created_at_type.has_explicit_tz(),
            s.timezone,
            spec.cdc_capture.time_config()?.settle_window,
            chrono::Datelike::year(&chrono::Utc::now()),
        )?;
        s.validate_time_capture_dst_safety(spec.accept_dst_fallback_risk)
            .map(|_| ())
    })();
    out.push(PreflightItem {
        id: "dst_guard",
        outcome: outcome(dst),
    });
    let rowid = async {
        s.validate_meta_names(&spec.meta)?;
        let schema = Arc::new(engine_schema(&s, &spec.table, spec.meta.clone(), None)?);
        let ddl = table_ddl(&s, schema, &spec.doris, spec.ddl_options.clone());
        ddl.require_optional_log_columns(doris).await
    }
    .await;
    out.push(PreflightItem {
        id: "cdc_rowid",
        outcome: outcome(rowid),
    });
    Ok(out)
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
            tuning: spec.tuning.clone(),
            hole_suspect_after: spec.hole_suspect_after,
            cdc_capture: spec.cdc_capture.clone(),
            accept_dst_fallback_risk: spec.accept_dst_fallback_risk,
            accept_late_commit_risk: spec.accept_late_commit_risk,
            watermark_indexed: self.watermark_indexed,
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
        m.set_chunk_override(&spec.table, &spec.tuning);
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

/// Registered source columns whose Oracle type in `meta` differs (or that `meta` no longer
/// has), as `COLUMN: old -> new`. A warm worker keeps the `SourceSchema` read at bootstrap, and
/// binds split bounds by it: after an in-place `VARCHAR2` <-> `NVARCHAR2` DDL the stale type
/// would bind the wrong string type (review rv-cursor2 L2). The loader re-bootstraps the table
/// when this is non-empty.
pub fn source_column_type_changes(schema: &SourceSchema, meta: &TableMeta) -> Vec<String> {
    schema
        .columns
        .iter()
        .filter_map(|c| match meta.column(&c.name) {
            Some(m) if m.oracle_type == c.oracle_type => None,
            Some(m) => Some(format!(
                "{}: {:?} -> {:?}",
                c.name, c.oracle_type, m.oracle_type
            )),
            None => Some(format!("{}: {:?} -> (gone)", c.name, c.oracle_type)),
        })
        .collect()
}

#[cfg(test)]
mod column_type_change_tests {
    use super::*;
    use dse_source_oracle::metadata::{ColumnMeta, TableStats};
    use dse_source_oracle::types::OracleColumnType;

    fn meta(cols: &[(&str, OracleColumnType)]) -> TableMeta {
        TableMeta {
            owner: "MFG".into(),
            table_name: "LOT".into(),
            is_view: false,
            is_iot: false,
            partitioned: false,
            columns: cols
                .iter()
                .enumerate()
                .map(|(i, (n, t))| ColumnMeta {
                    name: (*n).into(),
                    oracle_type: t.clone(),
                    nullable: false,
                    column_id: i as u32 + 1,
                })
                .collect(),
            primary_key: vec!["K".into()],
            unique_keys: Vec::new(),
            indexes: Vec::new(),
            partitions: Vec::new(),
            stats: TableStats::default(),
        }
    }

    /// Review rv-cursor2 L2: an in-place `VARCHAR2` -> `NVARCHAR2` change of a registered
    /// column (or a dropped column) is detected, so the warm worker re-bootstraps instead of
    /// binding the old type; an unchanged table is not.
    #[test]
    fn varchar2_to_nvarchar2_ddl_is_a_column_type_change() {
        let before = meta(&[
            ("K", OracleColumnType::Varchar2 { byte_len: 20 }),
            (
                "V",
                OracleColumnType::Number {
                    precision: Some(6),
                    scale: Some(0),
                },
            ),
        ]);
        let schema =
            SourceSchema::from_table_meta(&before, chrono_tz::UTC, &SourceSchemaOptions::default())
                .unwrap();
        assert!(source_column_type_changes(&schema, &before).is_empty());
        let after = meta(&[
            ("K", OracleColumnType::NVarchar2 { char_len: 20 }),
            (
                "V",
                OracleColumnType::Number {
                    precision: Some(6),
                    scale: Some(0),
                },
            ),
        ]);
        let changes = source_column_type_changes(&schema, &after);
        assert_eq!(changes.len(), 1, "{changes:?}");
        assert!(changes[0].starts_with("K: Varchar2") && changes[0].contains("NVarchar2"));
        let dropped = meta(&[("K", OracleColumnType::Varchar2 { byte_len: 20 })]);
        assert_eq!(
            source_column_type_changes(&schema, &dropped),
            vec!["V: Number { precision: Some(6), scale: Some(0) } -> (gone)".to_string()]
        );
    }
}

#[cfg(test)]
mod dst_settle_tests {
    use super::*;
    use std::time::Duration;

    /// Review TC-2 (b): the SCN layout holds SCNs below 2^48.
    #[test]
    fn scn_layout_refuses_an_scn_at_or_above_2_pow_48() {
        check_scn_layout("T", 0).unwrap();
        check_scn_layout("T", 12_345_678_901).unwrap();
        check_scn_layout("T", (1 << 48) - 1).unwrap();
        let e = check_scn_layout("T", 1 << 48).unwrap_err();
        assert!(e.to_string().contains("2^48"), "{e}");
        assert!(check_scn_layout("T", u64::MAX).is_err());
    }

    #[test]
    fn dst_naive_columns_need_a_settle_window_over_the_repeated_hour() {
        let la = chrono_tz::America::Los_Angeles;
        let short = Duration::from_secs(900);
        let long = Duration::from_secs(MIN_SETTLE_WINDOW_DST_SECS);
        let err = check_dst_settle_window("T", false, la, short, 2026).unwrap_err();
        assert!(
            err.to_string().contains("settle_window_secs >= 4500"),
            "{err}"
        );
        check_dst_settle_window("T", false, la, long, 2026).unwrap();
        check_dst_settle_window("T", true, la, short, 2026).unwrap();
        check_dst_settle_window("T", false, chrono_tz::Asia::Taipei, short, 2026).unwrap();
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
            hole_suspect_after: None,
            tuning: Default::default(),
            cdc_capture: CdcCaptureSpec::default(),
            accept_dst_fallback_risk: false,
            accept_tied_order_risk: false,
            accept_late_commit_risk: false,
            raw_partition: None,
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

#[cfg(test)]
mod identity_layout_tests {
    use super::*;
    use dse_sink_doris::ddl::LayoutDiff;
    use dse_source_oracle::NumberMapping;
    use dse_source_oracle::metadata::{ColumnMeta, TableStats};
    use dse_source_oracle::types::OracleColumnType;

    fn spec() -> TableSpec {
        TableSpec {
            table: "lot_hist".into(),
            owner: "MFG".into(),
            source_table: "LOT_HIST".into(),
            cdc_table: None,
            mode: SyncMode::Cdc,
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
            tuning: Default::default(),
            hole_suspect_after: None,
            cdc_capture: CdcCaptureSpec::default(),
            accept_dst_fallback_risk: false,
            accept_tied_order_risk: false,
            accept_late_commit_risk: false,
            raw_partition: None,
        }
    }

    fn source(overridden: bool) -> SourceSchema {
        let col = |name: &str, id| ColumnMeta {
            name: name.into(),
            column_id: id,
            oracle_type: OracleColumnType::Number {
                precision: None,
                scale: None,
            },
            nullable: false,
        };
        let meta = TableMeta {
            owner: "MFG".into(),
            table_name: "LOT_HIST".into(),
            is_view: false,
            is_iot: false,
            partitioned: false,
            columns: vec![col("ID", 1), col("QTY", 2)],
            primary_key: vec!["ID".into()],
            unique_keys: Vec::new(),
            indexes: Vec::new(),
            partitions: Vec::new(),
            stats: TableStats::default(),
        };
        let mut opts = SourceSchemaOptions::default();
        if overridden {
            opts.number_overrides.insert(
                "qty".into(),
                NumberMapping::Decimal {
                    precision: 38,
                    scale: 18,
                },
            );
        }
        SourceSchema::from_table_meta(&meta, chrono_tz::UTC, &opts).unwrap()
    }

    fn report(raw: ObjectState, diffs: Vec<LayoutDiff>) -> DdlReport {
        DdlReport {
            log: ObjectState::Existing,
            raw,
            raw_v: ObjectState::Existing,
            diffs,
        }
    }

    fn diff(object: &str, column: Option<&str>, what: &str) -> LayoutDiff {
        LayoutDiff {
            object: object.into(),
            column: column.map(str::to_string),
            what: what.into(),
            expected: "E".into(),
            actual: "A".into(),
        }
    }

    /// GC-01: an existing raw table keyed differently from `uk_cols` is refused with a pointer
    /// to the rebuild procedure; a new raw table or other drift is not.
    #[test]
    fn existing_raw_with_another_key_is_refused() {
        let key = diff("raw.lot_hist", None, UNIQUE_KEY_DIFF);
        let e = check_identity_layout(
            &spec(),
            &report(ObjectState::Existing, vec![key.clone()]),
            &source(false),
        )
        .unwrap_err()
        .to_string();
        assert!(e.contains("UNIQUE KEY") && e.contains("DataInit"), "{e}");
        assert!(e.contains("runbook"), "{e}");
        check_identity_layout(
            &spec(),
            &report(ObjectState::Created, vec![key]),
            &source(false),
        )
        .unwrap();
        // Ordinary drift stays a report only.
        check_identity_layout(
            &spec(),
            &report(
                ObjectState::Existing,
                vec![
                    diff("raw.lot_hist", Some("QTY"), "type"),
                    diff("log.lot_hist", None, UNIQUE_KEY_DIFF),
                ],
            ),
            &source(false),
        )
        .unwrap();
    }

    /// GO-07: a type difference on an overridden column is refused (the override would not
    /// take effect on the existing raw table).
    #[test]
    fn existing_raw_without_the_override_type_is_refused() {
        let e = check_identity_layout(
            &spec(),
            &report(
                ObjectState::Existing,
                vec![diff("raw.lot_hist", Some("QTY"), "type")],
            ),
            &source(true),
        )
        .unwrap_err()
        .to_string();
        assert!(e.contains("QTY") && e.contains("number_overrides"), "{e}");
    }
}
