//! Real [`JobExecutor`] implementation for Purge (`JobAction::Purge`) jobs covering:
//! - Doris `log` tables via `dse-purge-doris` (`drop_partition`, `truncate_partition`, or
//!   bounded `lightweight_delete`; `dynamic_partition_ttl` is forbidden on `log`)
//! - Doris `raw` tables via `dse-purge-doris` (defaults to off; requires explicit opt-in)
//! - Doris DataInit `backup` (`{table}__shadow`) retention cleanup via `dse-purge-doris`
//! - Oracle CDC tables via `dse-source-oracle::purge` (`OracleClient::purge_preview` +
//!   `OracleClient::purge_execute` with freshly reported `PurgeGuards`)
//!
//! After every Doris `log`/`raw` purge, records the purged bound in [`ConfigStore`] so Replay
//! and Reconcile refuse earlier starts. Emits `DSE-009` (`AlertKind::PurgeDone`) via `dse-ops`.

use crate::pipeline_executor::{
    ClusterSlotConfig, ClusterSlotGuard, DEFAULT_DORIS_JOB_CONCURRENCY, DORIS_DDL_SCOPE,
    DynamicPipelineLoader,
};
use crate::runtime::{JobExecutor, StubJobExecutor, WorkerAlertRouter};
use async_trait::async_trait;
use chrono::{DateTime, Duration as ChronoDuration, Utc};
use dse_core::meta_columns::MetaColumnNames;
use dse_core::traits::{ConcurrencyLimiter, ConfigStore, LeaseStore, StateStore};
use dse_core::{Error, Result, Split};
use dse_jobs::{JobAction, JobSpec, PurgeParams, PurgeTarget};
use dse_ops::{AlertContext, AlertKind, AlertLang};
use dse_pipeline::ControlStore;
use dse_pipeline::stream::acquire_table_maintenance;
use dse_purge_doris::{
    DorisPurgeClient, DorisPurgeLayer, DorisPurgeRequest, DorisPurgeRequestInput, LogApplyCoverage,
    PurgeCutoff, build_doris_purge_request, is_dynamic_partition_ttl,
};
use dse_server::ConfigRepo;
use dse_source_oracle::OracleClient;
use dse_source_oracle::purge::{
    DEFAULT_DELETE_BATCH_ROWS as ORACLE_DEFAULT_BATCH_ROWS, PurgeGuards,
    PurgeMethod as OracleMethod, PurgePlan as OraclePurgePlan, PurgeRequest as OraclePurgeRequest,
    TimePurgeBound, TimePurgePlan as OracleTimePurgePlan,
    TimePurgeRequest as OracleTimePurgeRequest,
};
use dse_source_oracle::schema::SourceSchema;
use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;
use tracing::info;

/// Physical Doris table binding for one logical sync table.
#[derive(Debug, Clone)]
pub struct DorisTableBinding {
    pub log_db: String,
    pub log_table: String,
    pub raw_db: String,
    pub raw_table: String,
    pub meta_columns: MetaColumnNames,
    /// Table-level explicit opt-in for raw purge (still defaults to `false`).
    pub allow_raw_purge: bool,
    /// Optional default time/serial column for raw lightweight delete.
    pub raw_delete_column: Option<String>,
}

impl DorisTableBinding {
    pub fn default_for(logical_table: &str) -> Self {
        Self {
            log_db: "log".into(),
            log_table: logical_table.to_string(),
            raw_db: "raw".into(),
            raw_table: logical_table.to_string(),
            meta_columns: MetaColumnNames::defaults(),
            allow_raw_purge: false,
            raw_delete_column: None,
        }
    }
}

/// Supplies fresh [`PurgeGuards`] for Oracle CDC table purge immediately before preview & execute.
#[async_trait]
pub trait OraclePurgeGuardsProvider: Send + Sync {
    async fn fresh_guards(&self, logical_table: &str) -> Result<PurgeGuards>;
}

/// Reads purge bounds reported in the checkpoint. Missing active-job coverage leaves
/// Oracle CDC purge disabled until the caller supplies an authoritative provider.
pub struct StateStoreOracleGuardsProvider {
    state_store: Arc<dyn StateStore>,
}

impl StateStoreOracleGuardsProvider {
    pub fn new(state_store: Arc<dyn StateStore>) -> Self {
        Self { state_store }
    }
}

#[async_trait]
impl OraclePurgeGuardsProvider for StateStoreOracleGuardsProvider {
    async fn fresh_guards(&self, logical_table: &str) -> Result<PurgeGuards> {
        let Some(cp) = self.state_store.load(logical_table).await? else {
            // Leave guards None so `PurgeGuards::safe_bound()` refuses with a clear explanation.
            return Ok(PurgeGuards::default());
        };
        let hw = cp.state.get("hw").and_then(serde_json::Value::as_u64);
        let holes = cp
            .state
            .get("holes")
            .and_then(serde_json::Value::as_array)
            .and_then(|arr| {
                arr.iter()
                    .map(|v| {
                        v.as_u64()
                            .or_else(|| v.get("id").and_then(serde_json::Value::as_u64))
                            .or_else(|| v.get("start").and_then(serde_json::Value::as_u64))
                    })
                    .collect::<Option<Vec<u64>>>()
            });
        let active_jobs = cp
            .state
            .get("active_job_low_watermarks")
            .and_then(serde_json::Value::as_array)
            .and_then(|arr| arr.iter().map(serde_json::Value::as_u64).collect());

        Ok(PurgeGuards {
            applied_high_watermark: hw,
            open_hole_starts: holes,
            active_job_low_watermarks: active_jobs,
        })
    }
}

/// Registered Oracle CDC purge target bound to a logical table or source key.
#[derive(Clone)]
pub struct OracleCdcPurgeTarget {
    pub source_name: String,
    pub client: Arc<OracleClient>,
    pub schema: SourceSchema,
    pub guards: Arc<dyn OraclePurgeGuardsProvider>,
}

/// Executes `JobAction::Purge` splits across Doris (`log`, `raw`, `backup`) and Oracle CDC,
/// delegating all non-Purge splits to `fallback`.
pub struct PurgeJobExecutor {
    doris: Option<DorisPurgeClient>,
    config_store: Arc<dyn ConfigStore>,
    config_repo: Option<ConfigRepo>,
    default_log_db: Option<String>,
    default_raw_db: Option<String>,
    alerts: WorkerAlertRouter,
    doris_targets: HashMap<String, DorisTableBinding>,
    oracle_targets: HashMap<String, OracleCdcPurgeTarget>,
    fallback: Arc<dyn JobExecutor>,
    alert_lang: AlertLang,
    /// Checkpoints (applied batch, high watermark, holes) used to clamp log purges.
    state_store: Option<Arc<dyn StateStore>>,
    maintenance: Option<MaintenanceLeases>,
    loader: Option<DynamicPipelineLoader>,
    cluster_slots: Option<(ClusterSlotConfig, usize)>,
}

struct MaintenanceLeases {
    store: Arc<dyn LeaseStore>,
    owner: String,
    ttl: Duration,
}

impl PurgeJobExecutor {
    pub fn new(
        doris: Option<DorisPurgeClient>,
        config_store: Arc<dyn ConfigStore>,
        alerts: WorkerAlertRouter,
    ) -> Self {
        Self {
            doris,
            config_store,
            config_repo: None,
            default_log_db: None,
            default_raw_db: None,
            alerts,
            doris_targets: HashMap::new(),
            oracle_targets: HashMap::new(),
            fallback: Arc::new(StubJobExecutor),
            alert_lang: AlertLang::ZhTw,
            state_store: None,
            maintenance: None,
            loader: None,
            cluster_slots: None,
        }
    }

    /// Share [`DynamicPipelineLoader`]'s per-source Oracle pool and `"oracle:{source}"` permits
    /// for Oracle CDC purge jobs.
    pub fn with_pipeline_loader(mut self, loader: DynamicPipelineLoader) -> Self {
        self.loader = Some(loader);
        self
    }

    /// Gate Doris purge / backup DDL jobs with the cluster-wide `doris:ddl` [`ConcurrencyLimiter`].
    pub fn with_concurrency_limiter(
        mut self,
        limiter: Arc<dyn ConcurrencyLimiter>,
        owner: impl Into<String>,
        ttl: Duration,
    ) -> Self {
        self.cluster_slots = Some((
            ClusterSlotConfig {
                limiter,
                owner: owner.into(),
                ttl,
            },
            DEFAULT_DORIS_JOB_CONCURRENCY,
        ));
        self
    }

    /// Override the `doris:ddl` concurrency cap (default [`DEFAULT_DORIS_JOB_CONCURRENCY`]).
    pub fn with_doris_ddl_concurrency(mut self, limit: usize) -> Self {
        if let Some((_, ref mut cap)) = self.cluster_slots {
            *cap = limit.max(1);
        }
        self
    }

    /// Checkpoint store the log apply coverage is read from. Without it (or without a
    /// checkpoint for the table) every log purge is refused.
    pub fn with_state_store(mut self, state_store: Arc<dyn StateStore>) -> Self {
        self.state_store = Some(state_store);
        self
    }

    pub fn with_maintenance_leases(
        mut self,
        store: Arc<dyn LeaseStore>,
        owner: String,
        ttl: Duration,
    ) -> Self {
        self.maintenance = Some(MaintenanceLeases { store, owner, ttl });
        self
    }

    /// Apply coverage of `logical_table`'s log from its checkpoint (`None` when unknown).
    async fn apply_coverage(&self, logical_table: &str) -> Result<Option<LogApplyCoverage>> {
        let Some(store) = &self.state_store else {
            return Ok(None);
        };
        let Some(cp) = store.load(logical_table).await? else {
            return Ok(None);
        };
        Ok(LogApplyCoverage::from_checkpoint_state(&cp.state))
    }

    pub fn with_config_repo(mut self, config_repo: ConfigRepo) -> Self {
        self.config_repo = Some(config_repo);
        self
    }

    pub fn with_default_dbs(
        mut self,
        log_db: impl Into<String>,
        raw_db: impl Into<String>,
    ) -> Self {
        self.default_log_db = Some(log_db.into());
        self.default_raw_db = Some(raw_db.into());
        self
    }

    pub fn with_doris_target(
        mut self,
        logical_table: impl Into<String>,
        binding: DorisTableBinding,
    ) -> Self {
        self.doris_targets.insert(logical_table.into(), binding);
        self
    }

    pub fn with_oracle_target(
        mut self,
        key: impl Into<String>,
        target: OracleCdcPurgeTarget,
    ) -> Self {
        self.oracle_targets.insert(key.into(), target);
        self
    }

    pub fn with_fallback(mut self, fallback: Arc<dyn JobExecutor>) -> Self {
        self.fallback = fallback;
        self
    }

    pub fn with_alert_lang(mut self, lang: AlertLang) -> Self {
        self.alert_lang = lang;
        self
    }

    async fn emit_purge_done(&self, table: &str, source: &str, detail: String) {
        let event = AlertKind::PurgeDone.render(
            self.alert_lang,
            &AlertContext {
                table: Some(table.to_string()),
                source: Some(source.to_string()),
                action: Some("Purge".into()),
                detail: Some(detail),
                ..Default::default()
            },
        );
        self.alerts.emit(&event).await;
    }

    async fn resolve_doris_binding(&self, logical_table: &str) -> DorisTableBinding {
        if let Some(b) = self.doris_targets.get(logical_table) {
            return b.clone();
        }
        let mut binding = DorisTableBinding::default_for(logical_table);
        if let Some(ref db) = self.default_log_db {
            binding.log_db = db.clone();
        }
        if let Some(ref db) = self.default_raw_db {
            binding.raw_db = db.clone();
        }
        if let Some(ref repo) = self.config_repo
            && let Ok(Some(tbl)) = repo.get_table(logical_table).await
        {
            binding.meta_columns = tbl.item.meta_columns;
        }
        let ctl_store = ControlStore::new(Arc::clone(&self.config_store));
        if let Ok(ctl) = ctl_store.load(logical_table).await
            && let Some(names) = ctl.meta_names
        {
            binding.meta_columns = names;
        }
        binding
    }

    async fn build_doris_request(
        &self,
        spec: &JobSpec,
        params: &PurgeParams,
        layer: DorisPurgeLayer,
        now_utc: DateTime<Utc>,
    ) -> Result<DorisPurgeRequest> {
        let binding = self.resolve_doris_binding(&spec.table).await;

        let (database, table) = match layer {
            DorisPurgeLayer::Log => (binding.log_db, binding.log_table),
            DorisPurgeLayer::Raw => (binding.raw_db, binding.raw_table),
        };
        let fixed = params
            .before_serial
            .map(PurgeCutoff::BeforeSerial)
            .or(params.before_time.map(PurgeCutoff::BeforeTime));
        // An approved purge executes exactly the cutoff fixed at approval (`from_approval`
        // resolves `retention_days`); only a scheduled run derives it, from its fire time.
        let cutoff = if spec.approval_id.is_some() {
            fixed
        } else {
            let base = spec.scheduled_fire_at.unwrap_or(now_utc);
            fixed.or_else(|| {
                params
                    .retention_days
                    .map(|d| PurgeCutoff::BeforeTime(base - ChronoDuration::days(i64::from(d))))
            })
        };
        if spec.approval_id.is_some()
            && cutoff.is_none()
            && !is_dynamic_partition_ttl(params.method.as_deref())
        {
            return Err(Error::InvalidInput(format!(
                "approved purge of '{}' has no fixed cutoff (before_time or before_serial); re-approve it so the cutoff is fixed at approval time",
                spec.table
            )));
        }

        // Same builder as the server's approval preview, so the two cannot diverge.
        build_doris_purge_request(DorisPurgeRequestInput {
            logical_table: spec.table.clone(),
            database,
            table,
            layer,
            method: params.method.clone(),
            cutoff,
            retention_days: params.retention_days,
            extra: params.extra.clone(),
            allow_raw_purge: params.allow_raw_purge || binding.allow_raw_purge,
            delete_column: params.column.clone().or_else(|| {
                (layer == DorisPurgeLayer::Raw)
                    .then_some(binding.raw_delete_column)
                    .flatten()
            }),
            batch_rows: params.batch_rows,
            max_batches: params.max_batches,
            meta_columns: binding.meta_columns,
            apply_coverage: match layer {
                DorisPurgeLayer::Log => self.apply_coverage(&spec.table).await?,
                DorisPurgeLayer::Raw => None,
            },
            approved_partitions: params.preview.as_ref().map(|p| p.partitions.clone()),
        })
    }

    /// The Doris purge client for `layer` of `table`. Raw partition bounds are read in the time
    /// zone of the table's configured source (raw tables may be partitioned by its local business
    /// date); log partitions stay UTC. Without a config repo or a configured table the client
    /// keeps UTC; a configured table whose source is missing is refused for raw.
    async fn doris_client_for(
        &self,
        table: &str,
        layer: DorisPurgeLayer,
    ) -> Result<DorisPurgeClient> {
        let doris = self.doris.clone().ok_or_else(|| {
            Error::InvalidInput("DorisPurgeClient is not configured on this worker".into())
        })?;
        if layer != DorisPurgeLayer::Raw {
            return Ok(doris);
        }
        let Some(ref repo) = self.config_repo else {
            return Ok(doris);
        };
        let Some(tbl) = repo.get_table(table).await? else {
            return Ok(doris);
        };
        let source = &tbl.item.source;
        let src = repo.get_source(source).await?.ok_or_else(|| {
            Error::InvalidInput(format!(
                "raw purge of '{table}': source '{source}' is not configured, so the partition \
                 time zone is unknown"
            ))
        })?;
        doris.with_raw_partition_time_zone_name(&src.item.timezone)
    }

    async fn run_doris_layer_purge(
        &self,
        spec: &JobSpec,
        params: &PurgeParams,
        layer: DorisPurgeLayer,
    ) -> Result<u64> {
        let doris = self.doris_client_for(&spec.table, layer).await?;
        let now = Utc::now();
        let req = self.build_doris_request(spec, params, layer, now).await?;
        let preview = doris.preview_at(&req, now).await?;
        info!(
            table = %spec.table,
            layer = layer.as_str(),
            preview = %preview.summary,
            "Doris purge preview computed"
        );
        let report = doris
            .execute_covered_and_record_guard(&preview, &req, &*self.config_store)
            .await?;
        self.emit_purge_done(
            &spec.table,
            &format!("doris:{}.{}", report.database, report.table),
            format!(
                "{} (replay_guard={})",
                report.summary, report.replay_guard_recorded
            ),
        )
        .await;
        Ok(report.rows_purged)
    }

    async fn run_backup_cleanup(&self, spec: &JobSpec, params: &PurgeParams) -> Result<u64> {
        let doris = self.doris.as_ref().ok_or_else(|| {
            Error::InvalidInput("DorisPurgeClient is not configured on this worker".into())
        })?;
        let binding = self.resolve_doris_binding(&spec.table).await;
        let database = &binding.raw_db;
        if params
            .extra
            .get("database")
            .is_some_and(|db| db.as_str() != Some(database))
        {
            return Err(Error::InvalidInput(
                "backup cleanup database differs from the table binding".into(),
            ));
        }
        let maintenance = self.maintenance.as_ref().ok_or_else(|| {
            Error::InvalidInput("backup cleanup requires table maintenance leases".into())
        })?;
        let now = Utc::now();
        let cutoff = params
            .before_time
            .map_or(now, |requested| requested.min(now));
        let plan = doris
            .preview_table_backup_cleanup(database, &binding.raw_table, cutoff)
            .await?;
        let report = doris
            .execute_leased_backup_cleanup(
                &plan,
                cutoff,
                maintenance.store.as_ref(),
                &maintenance.owner,
                maintenance.ttl,
                |base| (base == binding.raw_table).then_some(spec.table.as_str()),
            )
            .await?;
        self.emit_purge_done(
            &spec.table,
            &format!("doris:{database}"),
            format!(
                "backup retention cleanup: dropped {} table(s) [{}], skipped {}",
                report.dropped.len(),
                report.dropped.join(", "),
                report.skipped.len()
            ),
        )
        .await;
        Ok(report.dropped.len() as u64)
    }

    async fn run_oracle_cdc_purge(&self, spec: &JobSpec, params: &PurgeParams) -> Result<u64> {
        let target = self
            .oracle_targets
            .get(&spec.table)
            .or_else(|| {
                params
                    .source
                    .as_deref()
                    .and_then(|s| self.oracle_targets.get(s))
            })
            .ok_or(Error::NotFound)?;

        let oracle_slot = match &self.loader {
            Some(loader) => Some(loader.acquire_oracle_slot(&target.source_name).await?),
            None => None,
        };
        let shared_client = match &self.loader {
            Some(loader) => loader
                .get_or_load_source(&target.source_name)
                .await
                .ok()
                .map(|s| s.client().clone()),
            None => None,
        };
        let client: &OracleClient = shared_client.as_ref().unwrap_or(&target.client);

        if target.schema.cdc_table().is_ok_and(|c| c.is_time_mode()) {
            let bound = self.load_time_purge_bound(&spec.table).await?;
            let plan = if let Some(plan_val) = params.extra.get("oracle_time_plan") {
                serde_json::from_value::<OracleTimePurgePlan>(plan_val.clone()).map_err(|e| {
                    Error::InvalidInput(format!("invalid oracle_time_plan JSON: {e}"))
                })?
            } else {
                let method = parse_oracle_purge_method(params.method.as_deref())?;
                let retention = resolve_oracle_purge_retention(spec, params)?;
                let mut req = OracleTimePurgeRequest::new(method, retention, bound.clone());
                if let Some(batch) = params.batch_rows {
                    req.delete_batch_rows = u32::try_from(batch)
                        .unwrap_or(ORACLE_DEFAULT_BATCH_ROWS)
                        .max(1);
                }
                if let Some(max) = params.max_batches {
                    req.max_delete_batches = Some(max);
                }
                client.time_purge_preview(&target.schema, &req).await?
            };
            info!(
                table = %spec.table,
                source = %target.source_name,
                plan = %plan.summary(),
                "Oracle time-mode CDC purge preview computed"
            );
            let fresh_bound = self.load_time_purge_bound(&spec.table).await?;
            let report = client
                .time_purge_execute(&target.schema, &plan, &fresh_bound)
                .await;
            if let Some(slot) = oracle_slot {
                slot.release().await;
            }
            let report = report?;
            self.emit_purge_done(
                &spec.table,
                &target.source_name,
                format!(
                    "oracle_cdc time-purge cutoff_micros={} rows_deleted={} batches={} truncated={} dropped={} skipped={}",
                    report.effective_cutoff_micros,
                    report.rows_deleted,
                    report.batches,
                    report.truncated.len(),
                    report.dropped.len(),
                    report.skipped.len()
                ),
            )
            .await;
            return Ok(report.rows_deleted);
        }

        let guards = target.guards.fresh_guards(&spec.table).await?;
        let plan = if let Some(plan_val) = params.extra.get("oracle_plan") {
            serde_json::from_value::<OraclePurgePlan>(plan_val.clone())
                .map_err(|e| Error::InvalidInput(format!("invalid oracle_plan JSON: {e}")))?
        } else {
            let method = parse_oracle_purge_method(params.method.as_deref())?;
            let retention = resolve_oracle_purge_retention(spec, params)?;
            let mut req = OraclePurgeRequest::new(method, retention, guards.clone());
            if let Some(batch) = params.batch_rows {
                req.delete_batch_rows = u32::try_from(batch)
                    .unwrap_or(ORACLE_DEFAULT_BATCH_ROWS)
                    .max(1);
            }
            if let Some(max) = params.max_batches {
                req.max_delete_batches = Some(max);
            }
            client.purge_preview(&target.schema, &req).await?
        };

        info!(
            table = %spec.table,
            source = %target.source_name,
            plan = %plan.summary(),
            "Oracle CDC purge preview computed"
        );
        let fresh_guards = target.guards.fresh_guards(&spec.table).await?;
        let report = client
            .purge_execute(&target.schema, &plan, &fresh_guards)
            .await;
        if let Some(slot) = oracle_slot {
            slot.release().await;
        }
        let report = report?;

        self.emit_purge_done(
            &spec.table,
            &target.source_name,
            format!(
                "oracle_cdc purge bound={} rows_deleted={} batches={} truncated={} dropped={} skipped={}",
                report.bound,
                report.rows_deleted,
                report.batches,
                report.truncated.len(),
                report.dropped.len(),
                report.skipped.len()
            ),
        )
        .await;
        Ok(report.rows_deleted)
    }

    /// The time-mode purge bound of `logical_table`: always from the stream's checkpoint and
    /// the reconcile watermark (a job cannot supply its own: that would skip the reconcile).
    async fn load_time_purge_bound(&self, logical_table: &str) -> Result<TimePurgeBound> {
        let Some(store) = &self.state_store else {
            return Ok(TimePurgeBound::default());
        };
        let Some(cp) = store.load(logical_table).await? else {
            return Ok(TimePurgeBound::default());
        };
        let hw_ts_micros_min = cp
            .state
            .get("hw_ts_micros_min")
            .or_else(|| cp.state.get("hw_ts_micros"))
            // The CDC stream's checkpoint keeps it under `time_capture` (dse-engine).
            .or_else(|| {
                cp.state
                    .get("time_capture")
                    .and_then(|t| t.get("hw_ts_micros"))
            })
            .and_then(serde_json::Value::as_i64);
        let settle_window = cp
            .state
            .get("settle_window_secs")
            .and_then(serde_json::Value::as_u64)
            .map(Duration::from_secs);
        // Written by the time-mode reconcile (dse_pipeline::time_reconcile), per epoch: a
        // watermark of another epoch (before a SwitchSource or rebaseline) does not count.
        let epoch = cp.state.get("epoch").and_then(serde_json::Value::as_u64);
        let (_, wm) = dse_pipeline::time_reconcile::load_time_reconcile_watermark(
            &*self.config_store,
            logical_table,
        )
        .await?;
        let reconciled_through_micros = wm
            .filter(|w| epoch == Some(u64::from(w.epoch)))
            .map(|w| w.reconciled_through_utc_micros);
        Ok(TimePurgeBound {
            hw_ts_micros_min,
            settle_window,
            reconciled_through_micros,
        })
    }
}

fn parse_oracle_purge_method(raw: Option<&str>) -> Result<OracleMethod> {
    match raw.unwrap_or("auto").trim().to_ascii_lowercase().as_str() {
        "auto" => Ok(OracleMethod::Auto),
        "delete" | "lightweight_delete" => Ok(OracleMethod::Delete),
        "truncate_partition" | "truncate" => Ok(OracleMethod::TruncatePartition),
        "drop_partition" | "drop" => Ok(OracleMethod::DropPartition),
        other => Err(Error::InvalidInput(format!(
            "unsupported Oracle CDC purge method '{other}'"
        ))),
    }
}

fn resolve_oracle_purge_retention(spec: &JobSpec, params: &PurgeParams) -> Result<Duration> {
    if let Some(before) = params.before_time {
        let delta = Utc::now().signed_duration_since(before);
        Ok(delta.to_std().unwrap_or(Duration::ZERO))
    } else if spec.approval_id.is_some() {
        Err(Error::InvalidInput(format!(
            "approved oracle_cdc purge of '{}' has no fixed before_time; re-approve it so the cutoff is fixed at approval time",
            spec.table
        )))
    } else if let Some(days) = params.retention_days {
        Ok(Duration::from_secs(u64::from(days) * 86_400))
    } else if let Some(secs) = params
        .extra
        .get("retention_secs")
        .and_then(serde_json::Value::as_u64)
    {
        Ok(Duration::from_secs(secs))
    } else {
        Err(Error::InvalidInput(
            "oracle_cdc purge requires retention_days, before_time, or retention_secs".into(),
        ))
    }
}

#[async_trait]
impl JobExecutor for PurgeJobExecutor {
    async fn execute_split(&self, split: &Split) -> Result<u64> {
        if let Some(decoded) = JobSpec::from_split(split) {
            let spec = decoded?;
            if let JobAction::Purge(ref params) = spec.action {
                // Re-check the approval the job claims before touching anything.
                dse_jobs::verify_approved_job(&*self.config_store, &spec).await?;
                let ddl_slot = match (&params.target, &self.cluster_slots) {
                    (
                        PurgeTarget::Log | PurgeTarget::Raw | PurgeTarget::Backup,
                        Some((cfg, limit)),
                    ) => Some(ClusterSlotGuard::acquire(cfg, DORIS_DDL_SCOPE, *limit).await?),
                    _ => None,
                };
                let maintenance = match (&self.maintenance, &params.target) {
                    (Some(m), target) if *target != PurgeTarget::Backup => {
                        match acquire_table_maintenance(
                            Arc::clone(&m.store),
                            &spec.table,
                            &m.owner,
                            m.ttl,
                        )
                        .await
                        {
                            Ok(lease) => Some(lease),
                            Err(e) => {
                                if let Some(s) = ddl_slot {
                                    s.release().await;
                                }
                                return Err(e);
                            }
                        }
                    }
                    _ => None,
                };
                let result = match params.target {
                    PurgeTarget::Log => {
                        self.run_doris_layer_purge(&spec, params, DorisPurgeLayer::Log)
                            .await
                    }
                    PurgeTarget::Raw => {
                        self.run_doris_layer_purge(&spec, params, DorisPurgeLayer::Raw)
                            .await
                    }
                    PurgeTarget::Backup => self.run_backup_cleanup(&spec, params).await,
                    PurgeTarget::OracleCdc => self.run_oracle_cdc_purge(&spec, params).await,
                };
                if let Some(lease) = maintenance {
                    let _ = lease.release().await;
                }
                if let Some(s) = ddl_slot {
                    s.release().await;
                }
                return result;
            }
        }
        self.fallback.execute_split(split).await
    }

    async fn enumerate_tick(&self, table: &str, fencing_token: u64) -> Result<Option<u64>> {
        self.fallback.enumerate_tick(table, fencing_token).await
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use dse_coord_local::Local;
    use dse_ops::EnvSecretProvider;
    use dse_purge_doris::{DorisPurgeMethod, PartitionPurgeOp};

    #[tokio::test]
    async fn oracle_purge_refuses_unreported_active_job_watermarks() {
        let local = Arc::new(Local::default());
        local
            .save_batch(&[dse_core::traits::Checkpoint {
                table: "t".into(),
                token: 1,
                state: serde_json::json!({"hw": 42, "holes": []}),
            }])
            .await
            .unwrap();
        let provider = StateStoreOracleGuardsProvider::new(local);
        let guards = provider.fresh_guards("t").await.unwrap();
        assert_eq!(guards.applied_high_watermark, Some(42));
        assert_eq!(guards.open_hole_starts, Some(vec![]));
        assert!(
            guards
                .safe_bound()
                .unwrap_err()
                .to_string()
                .contains("active DataInit / Replay")
        );
    }

    fn executor(local: &Arc<Local>) -> PurgeJobExecutor {
        let repo = ConfigRepo::new(Arc::clone(local) as _);
        let alerts = WorkerAlertRouter::new(repo, vec![], Arc::new(EnvSecretProvider::new()));
        PurgeJobExecutor::new(None, Arc::clone(local) as _, alerts)
    }

    /// Raw partition bounds use the time zone of the table's configured source; log stays UTC,
    /// and a table outside the config repo keeps UTC.
    #[tokio::test]
    async fn raw_purge_client_uses_the_source_time_zone() {
        use dse_server::models::{SourceConfig, SyncTableConfig};
        let local = Arc::new(Local::default());
        let repo = ConfigRepo::new(Arc::clone(&local) as _);
        let src: SourceConfig = serde_json::from_value(serde_json::json!({
            "name": "ora_mfga", "kind": "oracle", "source_group": "mfg",
            "dsn": "127.0.0.1:11521/FREEPDB1", "username": "DSE_READER",
            "secret_ref": "oracle/mfga", "timezone": "America/Los_Angeles",
            "change_probe": false, "enabled": true, "default_owner": null,
        }))
        .unwrap();
        repo.put_source(src, None).await.unwrap();
        let tbl: SyncTableConfig = serde_json::from_value(serde_json::json!({
            "name": "t", "source": "ora_mfga", "mode": "batch_incr",
            "src_table": "MFGA.T", "cdc_table": null, "uk_cols": ["ID"],
            "seq_column": "LAST_UPDATE_TIME", "group_commit": "off",
            "two_phase_commit": false, "paused": false,
        }))
        .unwrap();
        repo.put_table(tbl, None).await.unwrap();

        let client = DorisPurgeClient::from_opts(dse_purge_doris::doris_pool_opts(
            "127.0.0.1",
            9,
            "u",
            None,
        ));
        let exec = executor(&local);
        let exec = PurgeJobExecutor {
            doris: Some(client),
            ..exec
        }
        .with_config_repo(repo);
        let raw = exec
            .doris_client_for("t", DorisPurgeLayer::Raw)
            .await
            .unwrap();
        assert_eq!(raw.raw_partition_time_zone_name(), "America/Los_Angeles");
        let log = exec
            .doris_client_for("t", DorisPurgeLayer::Log)
            .await
            .unwrap();
        assert_eq!(log.raw_partition_time_zone_name(), "UTC");
        let other = exec
            .doris_client_for("unknown", DorisPurgeLayer::Raw)
            .await
            .unwrap();
        assert_eq!(other.raw_partition_time_zone_name(), "UTC");
    }

    fn approved_purge(params: PurgeParams) -> JobSpec {
        JobSpec::new("t", JobAction::Purge(params)).with_approval_id(42)
    }

    /// A Purge split carrying an approval id that the server never recorded (forged, or
    /// tampered after approval) is refused before any purge work starts.
    #[tokio::test]
    async fn forged_approved_purge_is_refused_before_any_work() {
        let local = Arc::new(Local::default());
        let exec = executor(&local);
        let spec = approved_purge(PurgeParams {
            target: PurgeTarget::Backup,
            ..PurgeParams::default()
        });
        let err = exec
            .execute_split(&spec.into_split(1, 1).unwrap())
            .await
            .unwrap_err();
        assert!(err.to_string().contains("approval 42"), "{err}");
    }

    /// An approved purge whose cutoff was not fixed at approval (only `retention_days`) must not
    /// compute a cutoff from the execution time: that moves it forward past what was approved.
    #[tokio::test]
    async fn approved_purge_never_derives_its_cutoff_from_execution_time() {
        let local = Arc::new(Local::default());
        let exec = executor(&local);
        let spec = approved_purge(PurgeParams {
            target: PurgeTarget::Log,
            retention_days: Some(7),
            ..PurgeParams::default()
        });
        let JobAction::Purge(ref params) = spec.action else {
            unreachable!()
        };
        let err = exec
            .build_doris_request(&spec, params, DorisPurgeLayer::Log, Utc::now())
            .await
            .unwrap_err();
        assert!(err.to_string().contains("fixed cutoff"), "{err}");
    }

    /// The log request carries the checkpoint's apply coverage and the approved partitions; a
    /// table without a checkpoint has none (the purge library then refuses the log purge).
    #[tokio::test]
    async fn log_request_carries_apply_coverage_and_approved_partitions() {
        let local = Arc::new(Local::default());
        let exec = executor(&local).with_state_store(Arc::clone(&local) as _);
        let before: DateTime<Utc> = "2026-06-01T00:00:00Z".parse().unwrap();
        let spec = approved_purge(PurgeParams {
            target: PurgeTarget::Log,
            before_time: Some(before),
            preview: Some(dse_jobs::PurgePreviewSummary {
                partitions: vec!["p20260101".into()],
                ..Default::default()
            }),
            ..PurgeParams::default()
        });
        let JobAction::Purge(ref params) = spec.action else {
            unreachable!()
        };
        let req = exec
            .build_doris_request(&spec, params, DorisPurgeLayer::Log, Utc::now())
            .await
            .unwrap();
        assert_eq!(req.apply_coverage, None);
        assert_eq!(req.approved_partitions, Some(vec!["p20260101".to_string()]));
        assert_eq!(
            req.method,
            DorisPurgeMethod::DropOrTruncatePartition {
                op: PartitionPurgeOp::Drop,
                cutoff: PurgeCutoff::BeforeTime(before)
            }
        );

        local
            .save_batch(&[dse_core::traits::Checkpoint {
                table: "t".into(),
                token: 1,
                state: serde_json::json!({
                    "source_name": "mes", "epoch": 2, "hw": 900,
                    "holes": [{"start": 700, "end": 710, "first_seen_ms": 1}],
                    "last_batch_id": 12, "applied_batch_id": 11
                }),
            }])
            .await
            .unwrap();
        let req = exec
            .build_doris_request(&spec, params, DorisPurgeLayer::Log, Utc::now())
            .await
            .unwrap();
        assert_eq!(
            req.apply_coverage,
            Some(LogApplyCoverage {
                source: "mes".into(),
                epoch: 2,
                applied_batch_id: 11,
                hw: 900,
                lowest_open_hole: Some(700),
            })
        );
    }

    /// The time-mode Oracle purge stays refused until the time-mode reconcile has written its
    /// watermark for the checkpoint's epoch; then the cutoff is the earlier of the settled
    /// bound and the watermark (its UTC value).
    #[tokio::test]
    async fn time_purge_waits_for_the_reconcile_watermark_of_the_current_epoch() {
        use dse_core::traits::ConfigStore;
        use dse_pipeline::time_reconcile::{TimeReconcileWatermark, time_reconcile_watermark_key};
        let local = Arc::new(Local::default());
        let exec = executor(&local).with_state_store(Arc::clone(&local) as _);
        let hw = 10_000_000_000i64;
        local
            .save_batch(&[dse_core::traits::Checkpoint {
                table: "t".into(),
                token: 1,
                state: serde_json::json!({
                    "source_name": "mes", "epoch": 3, "hw": 0, "holes": [],
                    "last_batch_id": 5, "applied_batch_id": 5,
                    "time_capture": {"hw_ts_micros": hw, "ledger": {}, "last_sweep_ms": null,
                                     "paused_reason": null},
                    "settle_window_secs": 7200,
                    "hw_ts_micros_min": hw,
                }),
            }])
            .await
            .unwrap();
        let refused = exec.load_time_purge_bound("t").await.unwrap();
        assert!(refused.safe_cutoff_utc().is_err(), "no reconcile yet");

        let put = |epoch: u32, through: i64| {
            let local = Arc::clone(&local);
            async move {
                let key = time_reconcile_watermark_key("t");
                let version = local.get(&key).await.unwrap().map(|e| e.version);
                let wm = TimeReconcileWatermark {
                    epoch,
                    reconciled_through_micros: through + 1,
                    reconciled_through_utc_micros: through,
                };
                local
                    .put(&key, version, serde_json::to_value(wm).unwrap())
                    .await
                    .unwrap();
            }
        };
        put(2, hw).await;
        let other_epoch = exec.load_time_purge_bound("t").await.unwrap();
        assert!(
            other_epoch.safe_cutoff_utc().is_err(),
            "a watermark of the previous epoch does not count"
        );
        let settled = hw - 7_200_000_000;
        put(3, settled - 60_000_000).await;
        let bound = exec.load_time_purge_bound("t").await.unwrap();
        assert_eq!(
            bound.safe_cutoff_utc().unwrap().cutoff_micros,
            settled - 60_000_000,
            "the watermark (UTC) limits the cutoff"
        );
        put(3, hw).await;
        let bound = exec.load_time_purge_bound("t").await.unwrap();
        assert_eq!(bound.safe_cutoff_utc().unwrap().cutoff_micros, settled);
    }

    /// An approved `dynamic_partition_ttl` purge carries the approved partitions too, so the
    /// purge library refuses to expire a partition the approver did not see.
    #[tokio::test]
    async fn ttl_request_carries_approved_partitions() {
        let local = Arc::new(Local::default());
        let exec = executor(&local);
        let spec = approved_purge(PurgeParams {
            target: PurgeTarget::Raw,
            method: Some("dynamic_partition_ttl".into()),
            retention_days: Some(30),
            allow_raw_purge: true,
            preview: Some(dse_jobs::PurgePreviewSummary {
                partitions: vec!["p20260101".into()],
                ..Default::default()
            }),
            ..PurgeParams::default()
        });
        let JobAction::Purge(ref params) = spec.action else {
            unreachable!()
        };
        let req = exec
            .build_doris_request(&spec, params, DorisPurgeLayer::Raw, Utc::now())
            .await
            .unwrap();
        assert!(matches!(
            req.method,
            DorisPurgeMethod::DynamicPartitionTtl(_)
        ));
        assert_eq!(req.approved_partitions, Some(vec!["p20260101".to_string()]));
    }

    /// A scheduled run derives its cutoff from the fire time, not from when it happens to run.
    #[tokio::test]
    async fn scheduled_purge_cutoff_is_relative_to_its_fire_time() {
        let local = Arc::new(Local::default());
        let exec = executor(&local);
        let fire: DateTime<Utc> = "2026-06-10T00:00:00Z".parse().unwrap();
        let spec = JobSpec::new(
            "t",
            JobAction::Purge(PurgeParams {
                target: PurgeTarget::Log,
                retention_days: Some(7),
                ..PurgeParams::default()
            }),
        )
        .with_schedule("nightly", Some(fire));
        let JobAction::Purge(ref params) = spec.action else {
            unreachable!()
        };
        let req = exec
            .build_doris_request(&spec, params, DorisPurgeLayer::Log, Utc::now())
            .await
            .unwrap();
        assert_eq!(
            req.method,
            DorisPurgeMethod::DropOrTruncatePartition {
                op: PartitionPurgeOp::Drop,
                cutoff: PurgeCutoff::BeforeTime(fire - ChronoDuration::days(7))
            }
        );
    }
}
