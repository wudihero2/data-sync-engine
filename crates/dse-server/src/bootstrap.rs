//! Table bootstrap integration wiring [`dse_pipeline::bootstrap_table`] into `dse-server`'s
//! table creation flow and persisting layout drift status for display on `/tables` and
//! `/api/v1/tables`.

use crate::models::{SourceConfig, SyncTableConfig};
use async_trait::async_trait;
use chrono::{DateTime, Utc};
use dse_core::traits::{ConcurrencyLimiter, SecretProvider};
use dse_core::{Error, Result};
use dse_pipeline::schema::DorisLocation;
use dse_pipeline::{
    BootstrapReport, OracleEngineSource, SyncMode, TableSpec, bootstrap_table,
    time_preflight_checks,
};
pub use dse_pipeline::{PreflightItem, PreflightOutcome};
use dse_sink_doris::Doris;
use dse_sink_doris::ddl::{BucketPolicy, DdlOptions, LayoutDiff, ObjectState};
use dse_source_oracle::{CdcColumnNames, OracleClient, OracleConfig, OracleConnector};
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::Mutex;

/// Maximum Oracle connections pooled per source by `dse-server`'s [`PipelineTableBootstrapper`].
pub const SERVER_BOOTSTRAP_POOL_MAX_CONNS: usize = 2;

/// Cluster-wide `ConcurrencyLimiter` scope for Doris DDL operations (including table bootstrap).
const DORIS_DDL_SCOPE: &str = "doris:ddl";
const DEFAULT_DORIS_DDL_LIMIT: usize = 4;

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
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub warnings: Vec<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,
    /// Unique key columns whose Doris type is DATE/DATETIME (candidates for `raw_partition`),
    /// populated by bootstrap so console forms can offer a dropdown.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub date_uk_cols: Vec<String>,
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
            warnings: report.index_warnings.clone(),
            error: None,
            date_uk_cols: report.ddl.date_unique_key_columns(),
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
            warnings: Vec::new(),
            error: Some(err.into()),
            date_uk_cols: Vec::new(),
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

/// The bootstrap spec of a configured table: the one place a [`SyncTableConfig`] becomes a
/// [`TableSpec`] (server bootstrap and the worker loader both use it), so `uk_cols` and
/// `number_overrides` reach the Oracle description everywhere (GC-01, GO-07).
pub fn table_spec_for_config(
    table: &SyncTableConfig,
    doris: DorisLocation,
    ddl_options: DdlOptions,
    hole_suspect_after: Option<std::time::Duration>,
) -> Result<TableSpec> {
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
                "unsupported sync mode '{other}' for table '{}'",
                table.name
            )));
        }
    };
    Ok(TableSpec {
        table: table.name.clone(),
        owner,
        source_table,
        cdc_table,
        mode,
        meta: table.meta_columns.clone(),
        meta_version: Some(table.meta_columns_version),
        schema_options: table.schema_options(),
        doris,
        ddl_options,
        max_wait_ms: table.max_wait_ms,
        tuning: table.tuning.clone(),
        hole_suspect_after,
        cdc_capture: table.cdc_capture.clone(),
        accept_dst_fallback_risk: table.accept_dst_fallback_risk,
        accept_tied_order_risk: table.accept_tied_order_risk,
        accept_late_commit_risk: table.accept_late_commit_risk,
        raw_partition: table.layout.raw_partition.clone(),
    })
}

/// Pluggable hook executed when a sync table is created in `dse-server`.
#[async_trait]
pub trait TableBootstrapper: Send + Sync {
    async fn bootstrap(
        &self,
        table: &SyncTableConfig,
        source: Option<&SourceConfig>,
    ) -> Result<TableBootstrapStatus>;

    /// Every time-capture preflight check on its own, for the `migrate-plan` dry run (reads
    /// only; `table` carries the target capture settings). The default has only the
    /// fail-fast bootstrap: it reports success as all-ok, and a failure as an `Err` the caller
    /// attributes to a single check.
    async fn time_preflight(
        &self,
        table: &SyncTableConfig,
        source: Option<&SourceConfig>,
    ) -> Result<Vec<PreflightItem>> {
        self.bootstrap(table, source).await?;
        Ok(
            ["created_at_index", "queue_layout", "dst_guard", "cdc_rowid"]
                .into_iter()
                .map(|id| PreflightItem {
                    id,
                    outcome: PreflightOutcome::Ok,
                })
                .collect(),
        )
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
struct CachedSourceKey {
    name: String,
    dsn: String,
    username: String,
    secret_ref: String,
    timezone: String,
}

#[derive(Clone)]
struct DdlLimiter {
    limiter: Arc<dyn ConcurrencyLimiter>,
    owner: String,
    ttl: Duration,
    limit: usize,
}

/// Production [`TableBootstrapper`] calling [`dse_pipeline::bootstrap_table`] against live
/// Oracle and Doris to ensure `log`, `raw`, `raw_v` and collect any schema/layout drift.
///
/// Reuses one bounded Oracle connection pool ([`SERVER_BOOTSTRAP_POOL_MAX_CONNS`] = 2) per
/// source instead of opening an unpooled session on every table creation.
#[derive(Clone)]
pub struct PipelineTableBootstrapper {
    doris: Doris,
    secrets: Arc<dyn SecretProvider>,
    log_db: String,
    raw_db: String,
    raw_v_db: String,
    ddl_options: DdlOptions,
    bucket_policy: Option<(BucketPolicy, Option<u16>)>,
    sources: Arc<Mutex<HashMap<String, (CachedSourceKey, OracleEngineSource)>>>,
    ddl_limiter: Option<DdlLimiter>,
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
            bucket_policy: None,
            sources: Arc::new(Mutex::new(HashMap::new())),
            ddl_limiter: None,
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

    /// Per-table bucket policy (default plus overrides); takes precedence over `with_ddl_options`.
    pub fn with_bucket_policy(
        mut self,
        policy: BucketPolicy,
        replication_num: Option<u16>,
    ) -> Self {
        self.bucket_policy = Some((policy, replication_num));
        self
    }

    /// Gate server-side table bootstrap DDL with the cluster-wide `doris:ddl` limiter.
    pub fn with_concurrency_limiter(
        mut self,
        limiter: Arc<dyn ConcurrencyLimiter>,
        owner: impl Into<String>,
        ttl: Duration,
    ) -> Self {
        self.ddl_limiter = Some(DdlLimiter {
            limiter,
            owner: owner.into(),
            ttl,
            limit: DEFAULT_DORIS_DDL_LIMIT,
        });
        self
    }

    async fn oracle_source_for(&self, src: &SourceConfig) -> Result<OracleEngineSource> {
        let key = CachedSourceKey {
            name: src.name.clone(),
            dsn: src.dsn.clone(),
            username: src.username.clone(),
            secret_ref: src.secret_ref.clone(),
            timezone: src.timezone.clone(),
        };
        let mut guard = self.sources.lock().await;
        if let Some((cached_key, cached_src)) = guard.get(&src.name)
            && *cached_key == key
        {
            return Ok(cached_src.clone());
        }
        let ora_cfg = OracleConfig::new(
            &src.name,
            &src.dsn,
            &src.username,
            &src.secret_ref,
            &src.timezone,
        );
        let connector = OracleConnector::new(ora_cfg, Arc::clone(&self.secrets))?
            .with_pool(SERVER_BOOTSTRAP_POOL_MAX_CONNS)?;
        let ora_source = OracleEngineSource::new(OracleClient::new(connector));
        guard.insert(src.name.clone(), (key, ora_source.clone()));
        Ok(ora_source)
    }

    /// Number of currently cached per-source pools (diagnostics / tests).
    pub async fn cached_source_count(&self) -> usize {
        self.sources.lock().await.len()
    }
}

impl PipelineTableBootstrapper {
    /// The Oracle source and the bootstrap spec of `table`.
    async fn spec_for(
        &self,
        table: &SyncTableConfig,
        source: Option<&SourceConfig>,
    ) -> Result<(OracleEngineSource, TableSpec)> {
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

        let ora_source = self.oracle_source_for(src).await?;
        let spec = table_spec_for_config(
            table,
            DorisLocation {
                log_db: self.log_db.clone(),
                log_table: table.name.clone(),
                raw_db: self.raw_db.clone(),
                raw_table: table.name.clone(),
                raw_v_db: self.raw_v_db.clone(),
            },
            match &self.bucket_policy {
                Some((p, r)) => p.options_for(&table.name, *r),
                None => self.ddl_options.clone(),
            },
            src.hole_suspect_after_secs
                .map(std::time::Duration::from_secs),
        )?;
        Ok((ora_source, spec))
    }
}

#[async_trait]
impl TableBootstrapper for PipelineTableBootstrapper {
    async fn bootstrap(
        &self,
        table: &SyncTableConfig,
        source: Option<&SourceConfig>,
    ) -> Result<TableBootstrapStatus> {
        let (ora_source, spec) = self.spec_for(table, source).await?;
        let ddl_lease = if let Some(ref lim) = self.ddl_limiter {
            let mut backoff_ms = 50u64;
            let lease = loop {
                if let Some(l) = lim
                    .limiter
                    .acquire(DORIS_DDL_SCOPE, &lim.owner, lim.limit, lim.ttl)
                    .await?
                {
                    break l;
                }
                tokio::time::sleep(Duration::from_millis(backoff_ms)).await;
                backoff_ms = (backoff_ms * 2).min(500);
            };
            Some((Arc::clone(&lim.limiter), lease))
        } else {
            None
        };
        let res = bootstrap_table(&ora_source, &self.doris, &spec).await;
        if let Some((limiter, lease)) = ddl_lease {
            let _ = limiter.release(&lease).await;
        }
        let report = res?;
        Ok(TableBootstrapStatus::from_report(&report, Utc::now()))
    }

    async fn time_preflight(
        &self,
        table: &SyncTableConfig,
        source: Option<&SourceConfig>,
    ) -> Result<Vec<PreflightItem>> {
        let (ora_source, spec) = self.spec_for(table, source).await?;
        time_preflight_checks(&ora_source, &self.doris, &spec).await
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use dse_ops::EnvSecretProvider;

    #[tokio::test]
    async fn server_bootstrapper_caches_bounded_oracle_pool_per_source() {
        let doris = Doris::with_connection_limit(
            "127.0.0.1",
            9030,
            "root",
            "",
            Duration::from_secs(1),
            Duration::from_secs(1),
            4,
        )
        .unwrap();
        let boot = PipelineTableBootstrapper::new(doris, Arc::new(EnvSecretProvider::new()));
        let src: SourceConfig = serde_json::from_value(serde_json::json!({
            "name": "ora_mfga", "kind": "oracle", "source_group": "mfg",
            "dsn": "127.0.0.1:1521/FREEPDB1", "username": "DSE_READER",
            "secret_ref": "env:DSE_TEST_PW", "timezone": "UTC",
            "change_probe": false, "enabled": true, "default_owner": null,
        }))
        .unwrap();

        let _s1 = boot.oracle_source_for(&src).await.unwrap();
        let _s2 = boot.oracle_source_for(&src).await.unwrap();
        assert_eq!(boot.cached_source_count().await, 1);
        assert_eq!(SERVER_BOOTSTRAP_POOL_MAX_CONNS, 2);
    }
}
