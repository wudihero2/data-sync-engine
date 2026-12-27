//! Real [`JobExecutor`] implementation for DQ (`JobAction::Dq`) jobs backed by `dse-dq`,
//! persisting results via `DqResultSink`, exporting each result as `dse_dq_status{table,check}`
//! (through `dse_engine::ops_metrics`), and alerting via `dse-ops`: `DSE-001`
//! (`AlertKind::DqDiff`) when a check reports `DqStatus::Diff`, and `DSE-011`
//! (`AlertKind::DqInconclusive`) when it reports `DqStatus::Inconclusive` (nothing was shown equal,
//! so it is not a pass).
//!
//! All non-DQ job kinds delegate cleanly to a configurable fallback executor (defaulting to
//! [`StubJobExecutor`]) until the remaining engine pipelines are wired.

use crate::pipeline_executor::{
    ClusterSlotConfig, ClusterSlotGuard, DEFAULT_DORIS_JOB_CONCURRENCY, DORIS_DQ_SCOPE,
    DynamicPipelineLoader,
};
use crate::runtime::{JobExecutor, StubJobExecutor, WorkerAlertRouter};
use async_trait::async_trait;
use dse_core::traits::{ConcurrencyLimiter, SecretProvider, StateStore};
use dse_core::{Error, Result, Split};
use dse_dq::CheckKind;
use dse_dq::keyrecon::{
    DeleteStamp, DorisKeySide, KeyReconCursor, KeyReconLimits, KeyReconReport, KeyReconSpec,
    OracleKeySide, run_key_reconcile,
};
use dse_dq::{
    CdcPosition, CdcPositionProvider, DorisDqClient, DqColumn, DqColumnType, DqEngine, DqReport,
    DqResultSink, DqStatus, NormOptions, OracleDqClient, StringTrimRule, TableDqSpec,
};
use dse_engine::WriteGate;
use dse_jobs::{DqCheckKind, DqParams, JobAction, JobSpec, KeyReconcileParams};
use dse_ops::{AlertContext, AlertKind, AlertLang};
use dse_pipeline::ControlStore;
use dse_purge_doris::load_purge_guard;
use dse_server::ConfigRepo;
use dse_source_oracle::types::OracleColumnType;
use dse_source_oracle::{OracleClient, OracleConfig, OracleConnector};
use mysql_async::Pool as DorisPool;
use std::collections::HashSet;
use std::sync::Arc;
use std::time::Duration;
use tracing::{info, warn};

/// Maximum total expanded open-hole serial IDs returned by [`StateStorePositionProvider::position_for`]
/// across all hole spans, preventing unbounded memory and SQL `IN`-list growth.
pub const MAX_EXPANDED_OPEN_HOLES: usize = 10_000;

/// Executes `JobAction::Dq` splits via [`DqEngine`] and delegates all other splits to `fallback`.
pub struct DqJobExecutor {
    dq_engine: Arc<DqEngine>,
    alerts: WorkerAlertRouter,
    fallback: Arc<dyn JobExecutor>,
    alert_lang: AlertLang,
    cluster_slots: Option<(ClusterSlotConfig, usize)>,
}

impl DqJobExecutor {
    pub fn new(dq_engine: Arc<DqEngine>, alerts: WorkerAlertRouter) -> Self {
        Self {
            dq_engine,
            alerts,
            fallback: Arc::new(StubJobExecutor),
            alert_lang: AlertLang::ZhTw,
            cluster_slots: None,
        }
    }

    pub fn with_fallback(mut self, fallback: Arc<dyn JobExecutor>) -> Self {
        self.fallback = fallback;
        self
    }

    pub fn with_alert_lang(mut self, lang: AlertLang) -> Self {
        self.alert_lang = lang;
        self
    }

    /// Gate DQ job execution with the cluster-wide `doris:dq` [`ConcurrencyLimiter`] scope.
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

    /// Override the `doris:dq` concurrency cap (default [`DEFAULT_DORIS_JOB_CONCURRENCY`]).
    pub fn with_doris_dq_concurrency(mut self, limit: usize) -> Self {
        if let Some((_, ref mut cap)) = self.cluster_slots {
            *cap = limit.max(1);
        }
        self
    }

    async fn run_dq_job(&self, spec: &JobSpec, checks: &[DqCheckKind]) -> Result<Vec<DqReport>> {
        let effective_checks: Vec<DqCheckKind> = if checks.is_empty() {
            vec![DqCheckKind::SourceVsRawCount]
        } else {
            checks.to_vec()
        };

        run_checks(&spec.table, &effective_checks, |kind| {
            self.run_one_check(spec, kind)
        })
        .await
    }

    async fn run_one_check(&self, spec: &JobSpec, kind: DqCheckKind) -> Result<DqReport> {
        let report = match kind {
            DqCheckKind::SourceVsRawCount => {
                self.dq_engine.run_source_vs_raw_count(&spec.table).await?
            }
            DqCheckKind::SourceVsRawFingerprint => {
                self.dq_engine
                    .run_source_vs_raw_fingerprint(&spec.table)
                    .await?
            }
            DqCheckKind::CdcVsLog => self.dq_engine.run_cdc_vs_log(&spec.table).await?,
        };
        info!(
            table = %report.table,
            check = report.check_kind.as_str(),
            status = report.status.as_str(),
            result_id = ?report.id,
            "DQ check completed"
        );
        dse_engine::ops_metrics::set_dq_status(
            &report.table,
            report.check_kind.as_str(),
            report.status.metric_code(),
        );
        if let Some(event) = dq_alert(&report, self.alert_lang) {
            warn!(
                table = %report.table,
                check = report.check_kind.as_str(),
                status = report.status.as_str(),
                code = %event.code,
                summary = %report.summary,
                "DQ check needs attention; emitting alert"
            );
            self.alerts.emit(&event).await;
        }
        Ok(report)
    }
}

/// Run `checks` in order. Safe point for cooperative cancel: before each check (each check is
/// read-only and stores its own result).
async fn run_checks<F, Fut>(
    table: &str,
    checks: &[DqCheckKind],
    mut run: F,
) -> Result<Vec<DqReport>>
where
    F: FnMut(DqCheckKind) -> Fut,
    Fut: std::future::Future<Output = Result<DqReport>>,
{
    let mut reports = Vec::with_capacity(checks.len());
    for &kind in checks {
        dse_core::check_cancelled(&format!("DQ of {table} before {}", kind.as_str()))?;
        reports.push(run(kind).await?);
    }
    Ok(reports)
}

#[async_trait]
impl JobExecutor for DqJobExecutor {
    async fn execute_split(&self, split: &Split) -> Result<u64> {
        if let Some(decoded) = JobSpec::from_split(split) {
            let spec = decoded?;
            if let JobAction::Dq(ref params) = spec.action {
                let slot = match &self.cluster_slots {
                    Some((cfg, limit)) => {
                        Some(ClusterSlotGuard::acquire(cfg, DORIS_DQ_SCOPE, *limit).await?)
                    }
                    None => None,
                };
                let res = self.run_dq_job(&spec, &params.checks).await;
                if let Some(s) = slot {
                    s.release().await;
                }
                let reports = res?;
                return Ok(reports.len() as u64);
            }
        }
        self.fallback.execute_split(split).await
    }

    async fn enumerate_tick(&self, table: &str, fencing_token: u64) -> Result<Option<u64>> {
        self.fallback.enumerate_tick(table, fencing_token).await
    }
}

struct StateStorePositionProvider {
    state_store: Arc<dyn StateStore>,
}

#[async_trait]
impl CdcPositionProvider for StateStorePositionProvider {
    async fn position_for(&self, table: &str) -> Result<Option<CdcPosition>> {
        let Some(cp) = self.state_store.load(table).await? else {
            return Ok(None);
        };
        if let Some(tc) = cp
            .state
            .get("time_capture")
            .and_then(serde_json::Value::as_object)
        {
            let hw_ts_micros = tc.get("hw_ts_micros").and_then(serde_json::Value::as_i64);
            let hw_ts_micros_min = cp
                .state
                .get("hw_ts_micros_min")
                .and_then(serde_json::Value::as_i64)
                .or(hw_ts_micros);
            let ledger_map = tc.get("ledger").and_then(serde_json::Value::as_object);
            let unsettled_buckets = ledger_map.map_or(0, |m| m.len());
            let mut unsettled_bucket_keys = Vec::new();
            let mut unsettled_buckets_truncated = false;
            if let Some(map) = ledger_map {
                for k in map.keys() {
                    if let Ok(ts) = k.parse::<i64>() {
                        if unsettled_bucket_keys.len() >= MAX_EXPANDED_OPEN_HOLES {
                            unsettled_buckets_truncated = true;
                            break;
                        }
                        unsettled_bucket_keys.push(ts);
                    }
                }
            }
            let settle_window_secs = cp
                .state
                .get("settle_window_secs")
                .and_then(serde_json::Value::as_u64);
            let time_capture_pause = tc
                .get("paused_reason")
                .and_then(dse_core::time_capture::pause_label);
            let time_capture_paused = time_capture_pause.is_some();
            let time_lag_seconds = cp
                .state
                .get("lag_seconds")
                .and_then(serde_json::Value::as_u64)
                .or_else(|| {
                    let ts_us = hw_ts_micros_min?;
                    let now_us = chrono::Utc::now().timestamp_micros();
                    Some((now_us.saturating_sub(ts_us).max(0) as u64) / 1_000_000)
                });
            return Ok(Some(CdcPosition {
                capture_mode: dse_core::time_capture::CdcCaptureMode::Time,
                hw_ts_micros,
                hw_ts_micros_min,
                time_lag_seconds,
                unsettled_buckets,
                unsettled_bucket_keys,
                unsettled_buckets_truncated,
                settle_window_secs,
                time_capture_paused,
                time_capture_pause,
                ..CdcPosition::default()
            }));
        }
        let hw = cp.state.get("hw").and_then(serde_json::Value::as_u64);
        let mut holes = Vec::new();
        let mut truncated = false;
        let mut total_holes: u64 = 0;
        if let Some(arr) = cp.state.get("holes").and_then(serde_json::Value::as_array) {
            for v in arr {
                if let (Some(start), Some(end)) = (
                    v.get("start").and_then(serde_json::Value::as_u64),
                    v.get("end").and_then(serde_json::Value::as_u64),
                ) {
                    if end < start {
                        continue;
                    }
                    let span_len = end.saturating_sub(start).saturating_add(1);
                    total_holes = total_holes.saturating_add(span_len);
                    let remaining = MAX_EXPANDED_OPEN_HOLES.saturating_sub(holes.len());
                    if remaining == 0 {
                        truncated = true;
                        continue;
                    }
                    let take = span_len.min(remaining as u64);
                    if take < span_len {
                        truncated = true;
                    }
                    for offset in 0..take {
                        holes.push(start.saturating_add(offset) as i64);
                    }
                }
            }
        }
        if truncated {
            warn!(
                table = %table,
                expanded_holes = holes.len(),
                total_open_holes = total_holes,
                cap = MAX_EXPANDED_OPEN_HOLES,
                "DQ position open_holes exceeded expansion cap; marking position truncated so unexplained diffs report Inconclusive"
            );
        }
        Ok(Some(CdcPosition {
            oracle_max_serial: None,
            log_hw_serial: hw.map(|v| v as i64),
            applied_hw_serial: hw.map(|v| v as i64),
            open_holes: holes,
            open_holes_truncated: truncated,
            ..CdcPosition::default()
        }))
    }
}

fn time_cdc_spec_from_cdc(
    cdc: Option<&dse_source_oracle::CdcTable>,
    log_epoch: Option<i64>,
) -> Option<dse_dq::TimeCdcDqSpec> {
    let cdc = cdc?;
    if !cdc.is_time_mode() {
        return None;
    }
    Some(dse_dq::TimeCdcDqSpec {
        created_at_col: cdc.columns.created_at.clone(),
        created_at_type: cdc.created_at_type.clone(),
        time_window: None,
        log_epoch,
        max_buckets: dse_dq::DEFAULT_MAX_TIME_CDC_BUCKETS,
    })
}

fn oracle_type_to_dq(ty: &OracleColumnType) -> DqColumnType {
    match ty {
        OracleColumnType::Number { scale: Some(0), .. } => DqColumnType::Integer,
        OracleColumnType::Number {
            precision: Some(p),
            scale: Some(s),
        } if *s > 0 => DqColumnType::Decimal {
            precision: (*p).min(38),
            scale: *s as u8,
        },
        OracleColumnType::Number { .. } => DqColumnType::Decimal {
            precision: 38,
            scale: 10,
        },
        OracleColumnType::Float { .. }
        | OracleColumnType::BinaryFloat
        | OracleColumnType::BinaryDouble => DqColumnType::Float,
        OracleColumnType::Char { .. } => DqColumnType::String { fixed_char: true },
        OracleColumnType::NChar { .. } => DqColumnType::NationalString { fixed_char: true },
        OracleColumnType::NVarchar2 { .. } => DqColumnType::NationalString { fixed_char: false },
        OracleColumnType::Date => DqColumnType::DateTimeUtc { frac: 0 },
        OracleColumnType::Timestamp { scale } => DqColumnType::DateTimeUtc {
            frac: (*scale).min(6),
        },
        OracleColumnType::TimestampTz { scale } => DqColumnType::ZonedDateTimeUtc {
            frac: (*scale).min(6),
            local_tz: false,
        },
        OracleColumnType::TimestampLtz { scale } => DqColumnType::ZonedDateTimeUtc {
            frac: (*scale).min(6),
            local_tz: true,
        },
        OracleColumnType::Varchar2 { .. }
        | OracleColumnType::Raw { .. }
        | OracleColumnType::Unsupported(_) => DqColumnType::String { fixed_char: false },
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

/// Dynamic [`JobExecutor`] for `JobAction::Dq` that resolves table and source metadata on demand
/// from [`ConfigRepo`], introspects Oracle columns, executes [`DqEngine`], persists results via
/// [`DqResultSink`], and alerts `DSE-001` only when a check reports [`DqStatus::Diff`].
pub struct DynamicDqExecutor {
    config_repo: ConfigRepo,
    state_store: Arc<dyn StateStore>,
    doris_pool: DorisPool,
    secrets: Arc<dyn SecretProvider>,
    sink: Arc<dyn DqResultSink>,
    alerts: WorkerAlertRouter,
    log_db: String,
    raw_db: String,
    alert_lang: AlertLang,
    loader: Option<DynamicPipelineLoader>,
    cluster_slots: Option<(ClusterSlotConfig, usize)>,
    /// Table write gate and worker id for key reconcile repairs (`None`: repairs refused).
    write_gate: Option<(WriteGate, String)>,
}

impl DynamicDqExecutor {
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        config_repo: ConfigRepo,
        state_store: Arc<dyn StateStore>,
        doris_pool: DorisPool,
        secrets: Arc<dyn SecretProvider>,
        sink: Arc<dyn DqResultSink>,
        alerts: WorkerAlertRouter,
        log_db: impl Into<String>,
        raw_db: impl Into<String>,
    ) -> Self {
        Self {
            config_repo,
            state_store,
            doris_pool,
            secrets,
            sink,
            alerts,
            log_db: log_db.into(),
            raw_db: raw_db.into(),
            alert_lang: AlertLang::ZhTw,
            loader: None,
            cluster_slots: None,
            write_gate: None,
        }
    }

    /// The table write gate (shared with the pipeline runners) that key reconcile repairs go
    /// through, and this worker's id (the permit owner and the `worker` stamped on repairs).
    pub fn with_write_gate(mut self, gate: WriteGate, worker_id: impl Into<String>) -> Self {
        self.write_gate = Some((gate, worker_id.into()));
        self
    }

    /// Share [`DynamicPipelineLoader`]'s per-source `OracleClient` pool and Oracle concurrency
    /// permits instead of creating unpooled per-job Oracle connectors.
    pub fn with_pipeline_loader(mut self, loader: DynamicPipelineLoader) -> Self {
        self.loader = Some(loader);
        self
    }

    /// Gate dynamic DQ jobs with the cluster-wide `doris:dq` [`ConcurrencyLimiter`] scope.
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

    async fn build_engine_for(
        &self,
        table_name: &str,
        params: &DqParams,
    ) -> Result<(DqEngine, Option<crate::pipeline_executor::OracleSlotGuard>)> {
        let built = self.build_spec_for(table_name, params).await?;
        let doris_dq = DorisDqClient::new(self.doris_pool.clone());
        let positions = Arc::new(StateStorePositionProvider {
            state_store: Arc::clone(&self.state_store),
        });
        Ok((
            DqEngine::new(
                built.ora_dq,
                doris_dq,
                vec![built.spec],
                Arc::clone(&self.sink),
            )
            .with_position_provider(positions),
            built.oracle_slot,
        ))
    }

    /// The table's DQ spec, its Oracle clients and the Oracle slot held for the job.
    async fn build_spec_for(&self, table_name: &str, params: &DqParams) -> Result<BuiltSpec> {
        let tbl = self
            .config_repo
            .get_table(table_name)
            .await?
            .ok_or_else(|| Error::InvalidInput(format!("unknown table '{table_name}' for DQ")))?
            .item;
        let tbl_for_spec = tbl.clone();

        let cp = self.state_store.load(table_name).await?;
        let active_source_name = cp
            .as_ref()
            .and_then(|c| {
                c.state
                    .get("source_name")
                    .and_then(serde_json::Value::as_str)
            })
            .filter(|s| !s.is_empty())
            .map(str::to_string)
            .unwrap_or_else(|| tbl.source.clone());

        let src = self
            .config_repo
            .get_source(&active_source_name)
            .await?
            .ok_or_else(|| {
                Error::InvalidInput(format!("unknown source '{active_source_name}' for DQ"))
            })?
            .item;

        let (initial_owner, ora_table) = split_owner_table(&tbl.src_table, None)?;
        let owner = if active_source_name != tbl.source {
            src.default_owner.clone().unwrap_or(initial_owner)
        } else {
            initial_owner
        };
        let ora_cdc = match &tbl.cdc_table {
            Some(raw) if !raw.trim().is_empty() => Some(split_owner_table(raw, Some(&owner))?.1),
            _ => None,
        };

        let schema_options = tbl.schema_options();
        let ctl_store = ControlStore::new(self.config_repo.raw_store_arc());
        let ctl = ctl_store.load(table_name).await?;
        let meta_columns = ctl.meta_names.clone().unwrap_or(tbl.meta_columns);

        let (oracle_slot, client, (ora_dq, connector)) = if let Some(ref loader) = self.loader {
            let slot = loader.acquire_oracle_slot(&active_source_name).await?;
            let shared_source = loader.get_or_load_source(&active_source_name).await?;
            let shared_connector = Arc::new(shared_source.client().connector().clone());
            (
                Some(slot),
                shared_source.client().clone(),
                (
                    OracleDqClient::from_connector(Arc::clone(&shared_connector)),
                    shared_connector,
                ),
            )
        } else {
            let ora_cfg = OracleConfig::new(
                &src.name,
                &src.dsn,
                &src.username,
                &src.secret_ref,
                &src.timezone,
            );
            let connector = OracleConnector::new(ora_cfg, Arc::clone(&self.secrets))?;
            let shared_connector = Arc::new(connector.clone());
            (
                None,
                OracleClient::new(connector),
                (
                    OracleDqClient::from_connector(Arc::clone(&shared_connector)),
                    shared_connector,
                ),
            )
        };
        let schema = if tbl.cdc_capture.mode == dse_core::time_capture::CdcCaptureMode::Time
            && let Some(ref cdc_tbl) = ora_cdc
        {
            let names = dse_source_oracle::CdcTimeColumnNames {
                scn: tbl.cdc_capture.scn_column.clone(),
                ..dse_source_oracle::CdcTimeColumnNames::default()
            };
            match client
                .source_schema_time_cdc(&owner, &ora_table, cdc_tbl, names, &schema_options)
                .await
            {
                Ok(s) => s,
                Err(e) => {
                    warn!(
                        table = %table_name,
                        cdc_table = %cdc_tbl,
                        error = %e,
                        "could not discover time-capture CDC table metadata; leaving time_cdc unset so cdc_vs_log reports Inconclusive"
                    );
                    client
                        .source_schema(&owner, &ora_table, None, &schema_options)
                        .await?
                }
            }
        } else {
            client
                .source_schema(&owner, &ora_table, None, &schema_options)
                .await?
        };
        let time_cdc = time_cdc_spec_from_cdc(schema.cdc.as_ref(), None);

        let uk_set: HashSet<String> = tbl
            .uk_cols
            .iter()
            .map(|c| c.trim().to_ascii_uppercase())
            .collect();
        let mut uk_columns = Vec::new();
        let mut value_columns = Vec::new();
        let mut key_types = Vec::new();
        for col in &schema.columns {
            let dq_col = DqColumn::new(
                col.name.clone(),
                oracle_type_to_dq(&col.oracle_type),
                col.nullable,
            );
            if uk_set.contains(&col.name.to_ascii_uppercase()) {
                key_types.push((col.name.clone(), col.oracle_type.clone()));
                uk_columns.push(dq_col);
            } else {
                value_columns.push(dq_col);
            }
        }
        if uk_columns.is_empty() {
            return Err(Error::InvalidInput(format!(
                "no UK columns matched Oracle schema for DQ table '{table_name}'"
            )));
        }

        let min_floor =
            resolve_dq_serial_floor(self.config_repo.raw_store(), table_name, cp.as_ref(), &ctl)
                .await?;

        let mut spec = TableDqSpec {
            sync_table_id: None,
            table_name: tbl.name.clone(),
            oracle_owner: owner,
            oracle_table: ora_table,
            oracle_cdc_table: ora_cdc,
            doris_raw_db: self.raw_db.clone(),
            doris_raw_table: tbl.name.clone(),
            doris_log_db: Some(self.log_db.clone()),
            doris_log_table: Some(tbl.name.clone()),
            uk_columns,
            value_columns,
            segment_count: params.segments.map(|s| s as usize).unwrap_or(8).max(1),
            max_diff_keys: params.sample_limit.unwrap_or(100).max(1),
            cdc_bucket_size: 10_000,
            cdc_window: None,
            norm_opts: NormOptions {
                varchar_trim: StringTrimRule::None,
                empty_string_is_null: true,
                float_scale: 6,
                source_timezone: src.timezone,
            },
            meta_columns,
            capture_mode: tbl.cdc_capture.mode,
            time_cdc,
        };

        if spec.capture_mode == dse_core::time_capture::CdcCaptureMode::Serial
            && let Some(floor) = min_floor
            && floor > 1
            && let Ok((_, Some(max_ser))) = ora_dq.cdc_serial_bounds(&spec).await
        {
            spec.cdc_window = select_dq_cdc_window(Some(floor), Some(max_ser));
        }

        Ok(BuiltSpec {
            spec,
            ora_dq,
            connector,
            oracle_slot,
            tbl: tbl_for_spec,
            key_types,
        })
    }
}

/// Resolve the inclusive CDC serial floor for DQ in the checkpoint's current epoch, using the
/// epoch-scoped log purge bound rather than the cross-epoch maximum and propagating store errors.
async fn resolve_dq_serial_floor(
    config_store: &dyn dse_core::traits::ConfigStore,
    table_name: &str,
    checkpoint: Option<&dse_core::traits::Checkpoint>,
    ctl: &dse_pipeline::TableControl,
) -> Result<Option<u64>> {
    let current_epoch = checkpoint
        .and_then(|c| c.state.get("epoch").and_then(serde_json::Value::as_u64))
        .and_then(|e| u32::try_from(e).ok());
    let epoch_floor =
        current_epoch.and_then(|epoch| ctl.epochs.get(&epoch).map(|s| s.start_serial));
    let purge_floor = load_purge_guard(config_store, table_name)
        .await?
        .and_then(|g| g.log_serial_bound(current_epoch));
    Ok(match (epoch_floor, purge_floor) {
        (Some(a), Some(b)) => Some(a.max(b)),
        (Some(a), None) => Some(a),
        (None, Some(b)) => Some(b),
        (None, None) => None,
    })
}

/// Derive `TableDqSpec.cdc_window` from the resolved epoch-scoped serial floor and the observed
/// Oracle CDC max serial.
fn select_dq_cdc_window(min_floor: Option<u64>, max_serial: Option<i64>) -> Option<(i64, i64)> {
    let floor = min_floor.filter(|&f| f > 1)?;
    let max_ser = max_serial?;
    let floor_i64 = i64::try_from(floor).unwrap_or(i64::MAX);
    (max_ser >= floor_i64).then_some((floor_i64, max_ser))
}

/// `ConfigStore` key of a table's key reconcile cursor (a progress key: it does not bump the
/// global config version).
pub fn key_reconcile_cursor_key(table: &str) -> String {
    format!(
        "{}key-reconcile:{table}",
        dse_core::traits::PROGRESS_KEY_PREFIX
    )
}

/// Run limits from the table config and the job parameters.
pub fn key_reconcile_limits(
    cfg: &dse_server::KeyReconcileSpec,
    params: &KeyReconcileParams,
) -> Result<KeyReconLimits> {
    let d = KeyReconLimits::default();
    let limits = KeyReconLimits {
        slices: cfg.slices.unwrap_or(d.slices),
        mass_delete_fraction: cfg
            .mass_delete_per_mille
            .map_or(d.mass_delete_fraction, |p| f64::from(p) / 1000.0),
        mass_delete_max: cfg.mass_delete_max.unwrap_or(d.mass_delete_max),
        dry_run: cfg.report_only || params.dry_run,
        preview: params.dry_run,
        repair_missing: cfg.repair_missing,
    };
    limits.validate()?;
    Ok(limits)
}

/// Key reconcile binds key values and bounds ranges on them, so only `NUMBER` and
/// `VARCHAR2` / `NVARCHAR2` key columns qualify. `RAW` (and unsupported types) map to a DQ
/// string for full-row checks, where binding text against the column and Oracle's implicit
/// `RAWTOHEX` would not round-trip.
fn check_key_oracle_types(key_types: &[(String, OracleColumnType)]) -> Result<()> {
    for (name, ty) in key_types {
        match ty {
            OracleColumnType::Number { .. }
            | OracleColumnType::Varchar2 { .. }
            | OracleColumnType::NVarchar2 { .. } => {}
            other => {
                return Err(Error::InvalidInput(format!(
                    "key reconcile supports NUMBER and VARCHAR2/NVARCHAR2 key columns; {name} is {other:?}"
                )));
            }
        }
    }
    Ok(())
}

/// Key columns in the configured `uk_cols` order (the PK index column order).
fn key_columns_in_uk_order(uk_cols: &[String], cols: &[DqColumn]) -> Result<Vec<DqColumn>> {
    uk_cols
        .iter()
        .map(|name| {
            cols.iter()
                .find(|c| c.name.eq_ignore_ascii_case(name.trim()))
                .cloned()
                .ok_or_else(|| {
                    Error::InvalidInput(format!("key column {name} not found in the Oracle table"))
                })
        })
        .collect()
}

/// The cursor value to store after a run, or `None` when nothing may be written.
/// A one-off dry run (`preview`) writes nothing: even an unchanged cursor would
/// bump the stored version and make a concurrent real run fail its CAS (and on a
/// new table it would create an empty cursor).
pub fn key_reconcile_cursor_write(
    limits: &KeyReconLimits,
    next: &KeyReconCursor,
) -> Result<Option<serde_json::Value>> {
    if limits.preview {
        return Ok(None);
    }
    serde_json::to_value(next)
        .map(Some)
        .map_err(|e| Error::Backend(e.to_string()))
}

/// DQ status of a key reconcile run: repaired deletes alone are a pass.
pub fn key_reconcile_status(rep: &KeyReconReport) -> DqStatus {
    let needs_attention =
        rep.guard.is_some() || !rep.unresolved.is_empty() || rep.missing_in_raw > 0;
    // A dry run with candidates found deletes it did not repair.
    if needs_attention || (rep.dry_run && rep.candidates > 0) {
        DqStatus::Diff
    } else {
        DqStatus::Pass
    }
}

/// The alert of a key reconcile run, if any: `DSE-017` for a guard trip, `DSE-001` for
/// unresolved ranges or keys missing in raw.
pub fn key_reconcile_alert(
    rep: &KeyReconReport,
    limits: &KeyReconLimits,
    lang: AlertLang,
) -> Option<dse_ops::AlertEvent> {
    if let Some(g) = &rep.guard {
        // Routed like every engine alert (docs/runbook.md section 3).
        let (kind, _) = crate::pipeline_executor::route_engine_alert(
            dse_core::alert::EngineAlert::KeyReconcileMassDelete,
        );
        return Some(kind.render(
            lang,
            &AlertContext {
                table: Some(rep.table.clone()),
                action: Some("key_reconcile".into()),
                metric_value: Some(g.candidates.to_string()),
                threshold: Some(format!(
                    "max {} or {:.1}% of {} keys",
                    limits.mass_delete_max,
                    limits.mass_delete_fraction * 100.0,
                    g.slice_keys
                )),
                detail: Some(format!("{}; {}", g.reason, rep.summary())),
                ..Default::default()
            },
        ));
    }
    if key_reconcile_status(rep) == DqStatus::Diff {
        return Some(AlertKind::DqDiff.render(
            lang,
            &AlertContext {
                table: Some(rep.table.clone()),
                action: Some("key_reconcile".into()),
                detail: Some(rep.summary()),
                ..Default::default()
            },
        ));
    }
    None
}

impl DynamicDqExecutor {
    /// One key reconcile slice of a `batch_incr` table: compare, repair, persist, alert.
    async fn run_key_reconcile(
        &self,
        job: &JobSpec,
        params: &KeyReconcileParams,
        job_id: u64,
    ) -> Result<KeyReconReport> {
        let table = &job.table;
        let built = self.build_spec_for(table, &DqParams::default()).await?;
        let out = self.key_reconcile_with(job, params, job_id, &built).await;
        if let Some(s) = built.oracle_slot {
            s.release().await;
        }
        out
    }

    async fn key_reconcile_with(
        &self,
        job: &JobSpec,
        params: &KeyReconcileParams,
        job_id: u64,
        built: &BuiltSpec,
    ) -> Result<KeyReconReport> {
        let table = &job.table;
        let cfg = &built.tbl.key_reconcile;
        if !cfg.enabled {
            return Err(Error::InvalidInput(format!(
                "key_reconcile is not enabled for table '{table}' (set key_reconcile.enabled; identity-level, needs approval)"
            )));
        }
        if built.tbl.mode != "batch_incr" {
            return Err(Error::InvalidInput(format!(
                "key_reconcile runs on batch_incr tables only ('{table}' is {})",
                built.tbl.mode
            )));
        }
        let limits = key_reconcile_limits(cfg, params)?;
        let mut dq = built.spec.clone();
        check_key_oracle_types(&built.key_types)?;
        dq.uk_columns = key_columns_in_uk_order(&built.tbl.uk_cols, &built.spec.all_columns())?;
        let kspec = KeyReconSpec::from_dq_spec(&dq, &built.key_types)?;
        let Some((gate, worker)) = self.write_gate.as_ref() else {
            return Err(Error::InvalidInput(
                "key_reconcile needs the table write gate (worker without a pipeline context)"
                    .into(),
            ));
        };
        let store = self.config_repo.raw_store_arc();
        let cursor_key = key_reconcile_cursor_key(table);
        let stored = store.get(&cursor_key).await?;
        let cursor: KeyReconCursor = match &stored {
            Some(e) => serde_json::from_value(e.value.clone()).unwrap_or_default(),
            None => KeyReconCursor::default(),
        };
        let source = OracleKeySide::new(Arc::clone(&built.connector), &kspec);
        let raw = DorisKeySide::new(self.doris_pool.clone(), &kspec);
        let stamp = DeleteStamp {
            deleted_at_us: chrono::Utc::now().timestamp_micros(),
            job_id,
            worker: worker.clone(),
            worker_no: dse_engine::worker_no(worker),
        };
        let (rep, next) =
            run_key_reconcile(&kspec, &source, &raw, gate, &stamp, &limits, &cursor).await?;
        if let Some(value) = key_reconcile_cursor_write(&limits, &next)?
            && let Err(e) = store
                .put(&cursor_key, stored.as_ref().map(|e| e.version), value)
                .await
        {
            warn!(table = %table, error = %e, "key reconcile cursor not saved; the slice runs again");
        }
        let status = key_reconcile_status(&rep);
        dse_engine::ops_metrics::record_key_reconcile(
            table,
            rep.keys_checked,
            rep.candidates,
            rep.deleted,
            rep.guard.is_some(),
        );
        dse_engine::ops_metrics::set_dq_status(
            table,
            CheckKind::KeyReconcile.as_str(),
            status.metric_code(),
        );
        let report = DqReport {
            id: None,
            sync_table_id: None,
            table: table.clone(),
            check_kind: CheckKind::KeyReconcile,
            ran_at: chrono::Utc::now(),
            status,
            at_position: Some(format!(
                "cycle={} slice={}/{}",
                rep.cycle,
                rep.slice + 1,
                rep.slices
            )),
            summary: serde_json::to_value(&rep).map_err(|e| Error::Backend(e.to_string()))?,
            detail_ref: None,
        };
        if let Err(e) = self.sink.record(&report).await {
            warn!(table = %table, error = %e, "key reconcile result not persisted");
        }
        info!(table = %table, status = status.as_str(), summary = %rep.summary(), "key reconcile completed");
        if let Some(event) = key_reconcile_alert(&rep, &limits, self.alert_lang) {
            warn!(table = %table, code = %event.code, "key reconcile needs attention; emitting alert");
            self.alerts.emit(&event).await;
        }
        Ok(rep)
    }
}

/// What [`DynamicDqExecutor::build_spec_for`] resolves for one job.
struct BuiltSpec {
    spec: TableDqSpec,
    ora_dq: OracleDqClient,
    connector: Arc<dse_source_oracle::OracleConnector>,
    oracle_slot: Option<crate::pipeline_executor::OracleSlotGuard>,
    tbl: dse_server::SyncTableConfig,
    /// Oracle types of the table's UK columns (key reconcile accepts only some of them).
    key_types: Vec<(String, OracleColumnType)>,
}

#[async_trait]
impl JobExecutor for DynamicDqExecutor {
    async fn execute_split(&self, split: &Split) -> Result<u64> {
        let Some(decoded) = JobSpec::from_split(split) else {
            return Ok(0);
        };
        let spec = decoded?;
        if let JobAction::KeyReconcile(ref params) = spec.action {
            let dq_slot = match &self.cluster_slots {
                Some((cfg, limit)) => {
                    Some(ClusterSlotGuard::acquire(cfg, DORIS_DQ_SCOPE, *limit).await?)
                }
                None => None,
            };
            let res = self.run_key_reconcile(&spec, params, split.job_id).await;
            if let Some(s) = dq_slot {
                s.release().await;
            }
            return res.map(|r| r.deleted);
        }
        let JobAction::Dq(ref params) = spec.action else {
            return Ok(0);
        };
        let dq_slot = match &self.cluster_slots {
            Some((cfg, limit)) => {
                Some(ClusterSlotGuard::acquire(cfg, DORIS_DQ_SCOPE, *limit).await?)
            }
            None => None,
        };
        let built = self.build_engine_for(&spec.table, params).await;
        let (engine, oracle_slot) = match built {
            Ok(pair) => pair,
            Err(e) => {
                if let Some(s) = dq_slot {
                    s.release().await;
                }
                return Err(e);
            }
        };
        let runner = DqJobExecutor::new(Arc::new(engine), self.alerts.clone())
            .with_alert_lang(self.alert_lang);
        let res = runner.run_dq_job(&spec, &params.checks).await;
        if let Some(s) = oracle_slot {
            s.release().await;
        }
        if let Some(s) = dq_slot {
            s.release().await;
        }
        let reports = res?;
        Ok(reports.len() as u64)
    }
}

/// The alert a DQ report raises, if any: `DSE-001` for a diff, `DSE-011` for inconclusive.
fn dq_alert(report: &DqReport, lang: AlertLang) -> Option<dse_ops::AlertEvent> {
    let kind = match report.status {
        DqStatus::Diff => AlertKind::DqDiff,
        DqStatus::Inconclusive => AlertKind::DqInconclusive,
        _ => return None,
    };
    Some(kind.render(
        lang,
        &AlertContext {
            table: Some(report.table.clone()),
            action: Some(report.check_kind.as_str().to_string()),
            detail: Some(format!(
                "check={} status={} position={} summary={}",
                report.check_kind.as_str(),
                report.status.as_str(),
                report.at_position.as_deref().unwrap_or("-"),
                report.summary
            )),
            ..Default::default()
        },
    ))
}

#[cfg(test)]
mod tests {
    use super::*;
    use chrono::Utc;
    use serde_json::json;

    fn report(status: DqStatus) -> DqReport {
        DqReport {
            id: None,
            sync_table_id: None,
            table: "lot_hist".into(),
            check_kind: CheckKind::CdcVsLog,
            ran_at: Utc::now(),
            status,
            at_position: None,
            summary: json!({"reason": "the CDC table is empty"}),
            detail_ref: None,
        }
    }

    /// Cooperative cancel: DQ stops before the next check; finished checks keep their results.
    #[tokio::test]
    async fn dq_checks_stop_between_checks_on_cancel() {
        let token = dse_core::CancelToken::new();
        let ran = std::sync::Mutex::new(Vec::new());
        let checks = [
            DqCheckKind::SourceVsRawCount,
            DqCheckKind::SourceVsRawFingerprint,
            DqCheckKind::CdcVsLog,
        ];
        let err = token
            .clone()
            .scope(run_checks("lot_hist", &checks, |kind| {
                ran.lock().unwrap().push(kind);
                token.cancel("test cancel");
                async { Ok(report(DqStatus::Pass)) }
            }))
            .await
            .unwrap_err();
        assert!(matches!(err, Error::Cancelled(_)), "{err}");
        assert!(
            err.to_string().contains("before source_vs_raw_fingerprint"),
            "{err}"
        );
        assert_eq!(*ran.lock().unwrap(), vec![DqCheckKind::SourceVsRawCount]);

        let all = run_checks("lot_hist", &checks, |_| async {
            Ok(report(DqStatus::Pass))
        })
        .await
        .unwrap();
        assert_eq!(all.len(), 3);
    }

    /// Inconclusive means nothing was shown equal: it alerts (as its own kind), like a diff.
    #[test]
    fn diff_and_inconclusive_alert_pass_and_lag_do_not() {
        let diff = dq_alert(&report(DqStatus::Diff), AlertLang::En).unwrap();
        assert_eq!(diff.code, "DSE-001");
        let inconclusive = dq_alert(&report(DqStatus::Inconclusive), AlertLang::En)
            .expect("inconclusive must alert");
        assert_eq!(inconclusive.code, "DSE-011");
        assert!(
            inconclusive.message.contains("CDC table is empty"),
            "{}",
            inconclusive.message
        );
        assert!(dq_alert(&report(DqStatus::Pass), AlertLang::En).is_none());
        assert!(dq_alert(&report(DqStatus::Lag), AlertLang::En).is_none());
    }

    #[tokio::test]
    async fn position_provider_caps_expanded_holes() {
        use dse_coord_local::Local;
        let local = Arc::new(Local::default());
        // 25 spans × 1,000 serials each = 25,000 total open-hole serials across spans.
        let spans: Vec<_> = (0..25u64)
            .map(|i| {
                let start = i * 2_000 + 1;
                json!({"start": start, "end": start + 999, "first_seen_ms": 1})
            })
            .collect();
        local
            .save_batch(&[dse_core::traits::Checkpoint {
                table: "mfg__lot_hist".into(),
                token: 1,
                state: json!({"hw": 100_000, "holes": spans}),
            }])
            .await
            .unwrap();

        let provider = StateStorePositionProvider { state_store: local };
        let pos = provider
            .position_for("mfg__lot_hist")
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            pos.open_holes.len(),
            MAX_EXPANDED_OPEN_HOLES,
            "total expanded open_holes across all spans must be capped at {MAX_EXPANDED_OPEN_HOLES}"
        );
        assert!(
            pos.open_holes_truncated,
            "position must be marked open_holes_truncated when total holes exceed {MAX_EXPANDED_OPEN_HOLES}"
        );
        assert!(pos.to_position_string().contains("truncated"));
        assert_eq!(pos.open_holes[0], 1);

        // DQ lag classification must NEVER report a confirmed Diff when open_holes_truncated is
        // true (dropped holes could explain the difference); it reports Inconclusive instead.
        assert_eq!(
            dse_dq::lag::classify_count(1_050, 1_000, &pos, 0),
            DqStatus::Inconclusive
        );
        let diff = dse_dq::RowDiff {
            kind: dse_dq::DiffKind::MissingInRaw,
            key: vec!["LOT_IN_DROPPED_HOLE".into()],
            columns: vec![],
        };
        let (fp_status, _) =
            dse_dq::lag::classify_fingerprint_diffs(1, &[diff], false, &pos, &HashSet::new());
        assert_eq!(fp_status, DqStatus::Inconclusive);
        let (cdc_status, _) = dse_dq::lag::classify_cdc_vs_log(
            &[dse_dq::CdcBucketCount {
                bucket_id: 20,
                op_type: "I".into(),
                distinct_count: 50,
            }],
            &[dse_dq::CdcBucketCount {
                bucket_id: 20,
                op_type: "I".into(),
                distinct_count: 45,
            }],
            1_000,
            &pos,
        );
        assert_eq!(cdc_status, DqStatus::Inconclusive);
        // When counts actually match, Pass still holds.
        assert_eq!(
            dse_dq::lag::classify_count(1_000, 1_000, &pos, 0),
            DqStatus::Pass
        );
    }

    #[tokio::test]
    async fn state_store_position_provider_parses_time_capture_checkpoint() {
        let local = Arc::new(dse_coord_local::Local::default());
        let hw_us = chrono::Utc::now().timestamp_micros() - 45_000_000;
        local
            .save_batch(&[dse_core::traits::Checkpoint {
                table: "mfg__time_orders".into(),
                token: 2,
                state: json!({
                    "hw": 0,
                    "hw_ts_micros_min": hw_us,
                    "time_capture": {
                        "hw_ts_micros": hw_us,
                        "ledger": { "1766447940000000": 10, "1766448000000000": 5 },
                        "last_sweep_ms": 1766448050000i64,
                        "paused_reason": null
                    }
                }),
            }])
            .await
            .unwrap();

        let provider = StateStorePositionProvider { state_store: local };
        let pos = provider
            .position_for("mfg__time_orders")
            .await
            .unwrap()
            .unwrap();
        assert!(pos.is_time_capture());
        assert_eq!(pos.hw_ts_micros, Some(hw_us));
        assert_eq!(pos.unsettled_buckets, 2);
        assert!(!pos.time_capture_paused);
        assert_eq!(pos.time_capture_pause, None);
        assert!(pos.time_lag_seconds.unwrap() >= 40);
        assert_eq!(
            dse_dq::lag::classify_count(105, 100, &pos, 0),
            DqStatus::Lag
        );
    }

    #[test]
    fn time_cdc_spec_from_cdc_uses_discovered_column_and_returns_none_when_missing() {
        // Missing CdcTable metadata -> None (never guess TIMESTAMP(6) CDC_CREATED_AT).
        assert!(time_cdc_spec_from_cdc(None, None).is_none());

        // Serial-mode CdcTable -> None.
        let serial_cdc = dse_source_oracle::CdcTable {
            owner: "MFGA".into(),
            table: "ORDERS_CDC".into(),
            mode: dse_core::time_capture::CdcCaptureMode::Serial,
            columns: dse_source_oracle::CdcColumnNames::default(),
            scn_column: None,
            created_at_type: OracleColumnType::Timestamp { scale: 6 },
        };
        assert!(time_cdc_spec_from_cdc(Some(&serial_cdc), None).is_none());

        // Discovered time-mode CdcTable with custom column name and TSTZ -> populated accurately.
        let time_cdc = dse_source_oracle::CdcTable {
            owner: "MFGA".into(),
            table: "ORDERS_CDC".into(),
            mode: dse_core::time_capture::CdcCaptureMode::Time,
            columns: dse_source_oracle::CdcColumnNames {
                created_at: "EVENT_TS".into(),
                ..dse_source_oracle::CdcColumnNames::default()
            },
            scn_column: Some("CDC_SCN".into()),
            created_at_type: OracleColumnType::TimestampTz { scale: 6 },
        };
        let spec = time_cdc_spec_from_cdc(Some(&time_cdc), Some(2)).expect("time_cdc populated");
        assert_eq!(spec.created_at_col, "EVENT_TS");
        assert_eq!(
            spec.created_at_type,
            OracleColumnType::TimestampTz { scale: 6 }
        );
        assert_eq!(spec.log_epoch, Some(2));
    }

    #[test]
    fn key_reconcile_limits_status_and_alerts() {
        let cfg = dse_server::KeyReconcileSpec {
            enabled: true,
            slices: Some(3),
            mass_delete_per_mille: Some(20),
            mass_delete_max: Some(500),
            report_only: false,
            repair_missing: false,
        };
        let l = key_reconcile_limits(&cfg, &KeyReconcileParams::default()).unwrap();
        assert_eq!((l.slices, l.mass_delete_max), (3, 500));
        assert!((l.mass_delete_fraction - 0.02).abs() < 1e-9);
        assert!(!l.dry_run);
        let once = key_reconcile_limits(&cfg, &KeyReconcileParams { dry_run: true }).unwrap();
        assert!(
            once.dry_run && once.preview,
            "a one-off dry run holds the cursor"
        );
        let report_only = dse_server::KeyReconcileSpec {
            report_only: true,
            ..cfg.clone()
        };
        let sched = key_reconcile_limits(&report_only, &KeyReconcileParams::default()).unwrap();
        assert!(
            sched.dry_run && !sched.preview,
            "report_only walks the slices"
        );
        let next = KeyReconCursor::default();
        assert!(
            key_reconcile_cursor_write(&once, &next).unwrap().is_none(),
            "a one-off dry run writes no cursor"
        );
        assert!(key_reconcile_cursor_write(&sched, &next).unwrap().is_some());
        assert!(key_reconcile_cursor_write(&l, &next).unwrap().is_some());
        let mut rep = KeyReconReport {
            table: "orders".into(),
            candidates: 3,
            deleted: 3,
            ..Default::default()
        };
        assert_eq!(
            key_reconcile_status(&rep),
            DqStatus::Pass,
            "repaired deletes pass"
        );
        assert!(key_reconcile_alert(&rep, &l, AlertLang::En).is_none());
        rep.missing_in_raw = 1;
        assert_eq!(key_reconcile_status(&rep), DqStatus::Diff);
        assert_eq!(
            key_reconcile_alert(&rep, &l, AlertLang::En).unwrap().code,
            "DSE-001"
        );
        rep.guard = Some(dse_dq::keyrecon::GuardTrip {
            candidates: 900,
            slice_keys: 1_000,
            reason: "too many".into(),
        });
        let ev = key_reconcile_alert(&rep, &l, AlertLang::En).unwrap();
        assert_eq!(ev.code, "DSE-017");
        assert!(ev.message.contains("900"), "{}", ev.message);
        assert_eq!(
            key_reconcile_cursor_key("orders"),
            "schedule-progress:key-reconcile:orders"
        );
        let cols = vec![
            DqColumn::new("A", DqColumnType::Integer, false),
            DqColumn::new("B", DqColumnType::Integer, false),
        ];
        let ordered = key_columns_in_uk_order(&["b".into(), "A".into()], &cols).unwrap();
        assert_eq!(ordered[0].name, "B");
        assert!(key_columns_in_uk_order(&["C".into()], &cols).is_err());
    }

    /// Review rv-delrep #5: RAW and unsupported key columns are refused before any SQL.
    #[test]
    fn key_reconcile_refuses_raw_and_unsupported_key_columns() {
        let ok = [
            (
                "ID".to_string(),
                OracleColumnType::Number {
                    precision: Some(18),
                    scale: Some(0),
                },
            ),
            (
                "CODE".to_string(),
                OracleColumnType::Varchar2 { byte_len: 32 },
            ),
            (
                "NAME".to_string(),
                OracleColumnType::NVarchar2 { char_len: 32 },
            ),
        ];
        check_key_oracle_types(&ok).unwrap();
        for bad in [
            OracleColumnType::Raw { byte_len: 16 },
            OracleColumnType::Unsupported("UROWID".into()),
        ] {
            let err = check_key_oracle_types(&[("K".to_string(), bad.clone())])
                .expect_err(&format!("{bad:?} must be refused"))
                .to_string();
            assert!(err.contains("K"), "{err}");
        }
    }

    /// Audit #4 M5: after a source switch to a new epoch whose serials start at 1..20, DQ must
    /// select the new epoch's floor (0) instead of the old epoch's 1,000,000 purge bound, and
    /// genuine ConfigStore errors must propagate instead of being swallowed.
    #[tokio::test]
    async fn dq_serial_floor_is_epoch_scoped_and_propagates_store_errors() {
        use dse_coord_local::Local;
        use dse_core::traits::{Checkpoint, ConfigEntry, ConfigStore};
        use dse_pipeline::TableControl;
        use dse_pipeline::control::EpochStart;
        use dse_purge_doris::{DorisPurgeLayer, LayerPurgeBound, record_purge_bound_in_epoch};

        let local = Local::default();
        record_purge_bound_in_epoch(
            &local,
            "mfg__orders",
            DorisPurgeLayer::Log,
            LayerPurgeBound {
                purged_before_serial: Some(1_000_000),
                ..Default::default()
            },
            Some(1),
        )
        .await
        .unwrap();

        let mut ctl = TableControl::default();
        ctl.epochs.insert(
            1,
            EpochStart {
                source: "src_old".into(),
                start_serial: 0,
                op: None,
            },
        );
        ctl.epochs.insert(
            2,
            EpochStart {
                source: "src_new".into(),
                start_serial: 0,
                op: None,
            },
        );

        // New epoch (epoch 2) has serials 1..20: floor must be 0, NOT 1,000,000.
        let cp_new_epoch = Checkpoint {
            table: "mfg__orders".into(),
            token: 2,
            state: json!({"epoch": 2, "hw": 20}),
        };
        let floor_new = resolve_dq_serial_floor(&local, "mfg__orders", Some(&cp_new_epoch), &ctl)
            .await
            .unwrap();
        assert_eq!(floor_new, Some(0));
        assert_eq!(select_dq_cdc_window(floor_new, Some(20)), None);
        // Even later when epoch 2 passes 1,000,010, it must still NOT clamp to 1,000,000.
        assert_eq!(select_dq_cdc_window(floor_new, Some(1_000_010)), None);

        // Old epoch (epoch 1) still respects its own 1,000,000 purge floor.
        let cp_old_epoch = Checkpoint {
            table: "mfg__orders".into(),
            token: 1,
            state: json!({"epoch": 1, "hw": 1_000_050}),
        };
        let floor_old = resolve_dq_serial_floor(&local, "mfg__orders", Some(&cp_old_epoch), &ctl)
            .await
            .unwrap();
        assert_eq!(floor_old, Some(1_000_000));
        assert_eq!(
            select_dq_cdc_window(floor_old, Some(1_000_050)),
            Some((1_000_000, 1_000_050))
        );

        // Genuine ConfigStore errors must propagate rather than silently falling back to None.
        struct FailingConfigStore;
        #[async_trait]
        impl ConfigStore for FailingConfigStore {
            async fn get(&self, _key: &str) -> Result<Option<ConfigEntry>> {
                Err(Error::Backend("config store unavailable".into()))
            }
            async fn put(
                &self,
                _key: &str,
                _expected: Option<u64>,
                _value: serde_json::Value,
            ) -> Result<ConfigEntry> {
                Err(Error::Backend("config store unavailable".into()))
            }
            async fn config_version(&self) -> Result<u64> {
                Err(Error::Backend("config store unavailable".into()))
            }
        }

        let err = resolve_dq_serial_floor(
            &FailingConfigStore,
            "mfg__orders",
            Some(&cp_new_epoch),
            &ctl,
        )
        .await
        .unwrap_err();
        assert!(matches!(err, Error::Backend(_)), "{err:?}");
    }

    #[test]
    fn oracle_type_to_dq_preserves_zoned_timestamp_subtypes() {
        assert_eq!(
            oracle_type_to_dq(&OracleColumnType::Date),
            DqColumnType::DateTimeUtc { frac: 0 }
        );
        assert_eq!(
            oracle_type_to_dq(&OracleColumnType::Timestamp { scale: 6 }),
            DqColumnType::DateTimeUtc { frac: 6 }
        );
        assert_eq!(
            oracle_type_to_dq(&OracleColumnType::TimestampTz { scale: 6 }),
            DqColumnType::ZonedDateTimeUtc {
                frac: 6,
                local_tz: false,
            }
        );
        assert_eq!(
            oracle_type_to_dq(&OracleColumnType::TimestampLtz { scale: 9 }),
            DqColumnType::ZonedDateTimeUtc {
                frac: 6,
                local_tz: true,
            }
        );
    }
}
