//! Table bootstrap integration wiring [`dse_pipeline::bootstrap_table`] into `dse-server`'s
//! table creation flow and persisting layout drift status for display on `/tables` and
//! `/api/v1/tables`.

use crate::models::{SourceConfig, SyncTableConfig};
use async_trait::async_trait;
use chrono::{DateTime, Utc};
use dse_core::traits::SecretProvider;
use dse_core::{Error, Result};
use dse_pipeline::schema::DorisLocation;
use dse_pipeline::{BootstrapReport, OracleEngineSource, SyncMode, TableSpec, bootstrap_table};
use dse_sink_doris::Doris;
use dse_sink_doris::ddl::{DdlOptions, LayoutDiff, ObjectState};
use dse_source_oracle::{
    CdcColumnNames, OracleClient, OracleConfig, OracleConnector, SourceSchemaOptions,
};
use serde::{Deserialize, Serialize};
use std::sync::Arc;

/// Persisted bootstrap & layout drift report stored in `ConfigStore` per table.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TableBootstrapStatus {
    pub bootstrapped_at: DateTime<Utc>,
    pub log_state: String,
    pub raw_state: String,
    pub raw_v_state: String,
    pub clean: bool,
    #[serde(default)]
    pub drift_items: Vec<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,
}

impl TableBootstrapStatus {
    /// Convert a [`dse_pipeline::BootstrapReport`] into a serializable console status record.
    pub fn from_report(report: &BootstrapReport, now: DateTime<Utc>) -> Self {
        let ddl = &report.report;
        let drift_items = ddl.diffs.iter().map(format_layout_diff).collect::<Vec<_>>();
        Self {
            bootstrapped_at: now,
            log_state: object_state_str(ddl.log).to_string(),
            raw_state: object_state_str(ddl.raw).to_string(),
            raw_v_state: object_state_str(ddl.raw_v).to_string(),
            clean: ddl.is_clean(),
            drift_items,
            error: None,
        }
    }

    /// Build a failed bootstrap status so the table page surfaces the error cleanly.
    pub fn from_error(err: impl Into<String>, now: DateTime<Utc>) -> Self {
        Self {
            bootstrapped_at: now,
            log_state: "error".into(),
            raw_state: "error".into(),
            raw_v_state: "error".into(),
            clean: false,
            drift_items: Vec::new(),
            error: Some(err.into()),
        }
    }
}

const fn object_state_str(state: ObjectState) -> &'static str {
    match state {
        ObjectState::Created => "created",
        ObjectState::Existing => "existing",
    }
}

fn format_layout_diff(d: &LayoutDiff) -> String {
    match &d.column {
        Some(col) => format!(
            "{}.{}: {} (expected={}, actual={})",
            d.object, col, d.what, d.expected, d.actual
        ),
        None => format!(
            "{}: {} (expected={}, actual={})",
            d.object, d.what, d.expected, d.actual
        ),
    }
}

fn split_owner_table(raw: &str, default_owner: Option<&str>) -> Result<(String, String)> {
    let trimmed = raw.trim();
    if let Some((owner, tbl)) = trimmed.split_once('.') {
        let o = owner.trim();
        let t = tbl.trim();
        if o.is_empty() || t.is_empty() {
            return Err(Error::InvalidInput(format!(
                "invalid Oracle table reference '{raw}' (expected OWNER.TABLE)"
            )));
        }
        return Ok((o.to_string(), t.to_string()));
    }
    if let Some(o) = default_owner
        && !trimmed.is_empty()
    {
        return Ok((o.to_string(), trimmed.to_string()));
    }
    Err(Error::InvalidInput(format!(
        "Oracle table '{raw}' must include schema owner (OWNER.TABLE)"
    )))
}

/// Pluggable hook executed when a sync table is created in `dse-server`.
#[async_trait]
pub trait TableBootstrapper: Send + Sync {
    async fn bootstrap(
        &self,
        table: &SyncTableConfig,
        source: Option<&SourceConfig>,
    ) -> Result<TableBootstrapStatus>;
}

/// Production [`TableBootstrapper`] calling [`dse_pipeline::bootstrap_table`] against live
/// Oracle and Doris to ensure `log`, `raw`, `raw_v` and collect any schema/layout drift.
#[derive(Clone)]
pub struct PipelineTableBootstrapper {
    doris: Doris,
    secrets: Arc<dyn SecretProvider>,
    log_db: String,
    raw_db: String,
    raw_v_db: String,
    ddl_options: DdlOptions,
}

impl PipelineTableBootstrapper {
    pub fn new(doris: Doris, secrets: Arc<dyn SecretProvider>) -> Self {
        Self {
            doris,
            secrets,
            log_db: "log".into(),
            raw_db: "raw".into(),
            raw_v_db: "raw_v".into(),
            ddl_options: DdlOptions::default(),
        }
    }

    pub fn with_databases(
        mut self,
        log_db: impl Into<String>,
        raw_db: impl Into<String>,
        raw_v_db: impl Into<String>,
    ) -> Self {
        self.log_db = log_db.into();
        self.raw_db = raw_db.into();
        self.raw_v_db = raw_v_db.into();
        self
    }

    pub fn with_ddl_options(mut self, opts: DdlOptions) -> Self {
        self.ddl_options = opts;
        self
    }
}

#[async_trait]
impl TableBootstrapper for PipelineTableBootstrapper {
    async fn bootstrap(
        &self,
        table: &SyncTableConfig,
        source: Option<&SourceConfig>,
    ) -> Result<TableBootstrapStatus> {
        let src = source.ok_or_else(|| {
            Error::InvalidInput(format!(
                "bound source '{}' not found for table '{}'",
                table.source, table.name
            ))
        })?;
        if !src.kind.eq_ignore_ascii_case("oracle") {
            return Err(Error::InvalidInput(format!(
                "source '{}' has kind '{}'; table bootstrap expects an oracle source",
                src.name, src.kind
            )));
        }

        let (owner, source_table) = split_owner_table(&table.src_table, None)?;
        let cdc_table = match &table.cdc_table {
            Some(raw) if !raw.trim().is_empty() => {
                let (_cdc_owner, cdc_tbl) = split_owner_table(raw, Some(&owner))?;
                Some((cdc_tbl, CdcColumnNames::default()))
            }
            _ => None,
        };
        let mode = match table.mode.as_str() {
            "cdc" => SyncMode::Cdc,
            "batch_incr" => SyncMode::Incremental {
                watermark_column: table.seq_column.clone().ok_or_else(|| {
                    Error::InvalidInput(format!(
                        "batch_incr table '{}' requires seq_column",
                        table.name
                    ))
                })?,
            },
            "batch_full" => SyncMode::Incremental {
                watermark_column: table.seq_column.clone().unwrap_or_default(),
            },
            other => {
                return Err(Error::InvalidInput(format!(
                    "unsupported sync mode '{other}' for bootstrap"
                )));
            }
        };

        let ora_cfg = OracleConfig::new(
            &src.name,
            &src.dsn,
            &src.username,
            &src.secret_ref,
            &src.timezone,
        );
        let connector = OracleConnector::new(ora_cfg, Arc::clone(&self.secrets))?;
        let ora_source = OracleEngineSource::new(OracleClient::new(connector));

        let spec = TableSpec {
            table: table.name.clone(),
            owner,
            source_table,
            cdc_table,
            mode,
            meta: table.meta_columns.clone(),
            meta_version: Some(table.meta_columns_version),
            schema_options: SourceSchemaOptions::default(),
            doris: DorisLocation {
                log_db: self.log_db.clone(),
                log_table: table.name.clone(),
                raw_db: self.raw_db.clone(),
                raw_table: table.name.clone(),
                raw_v_db: self.raw_v_db.clone(),
            },
            ddl_options: self.ddl_options.clone(),
        };

        let report = bootstrap_table(&ora_source, &self.doris, &spec).await?;
        Ok(TableBootstrapStatus::from_report(&report, Utc::now()))
    }
}
