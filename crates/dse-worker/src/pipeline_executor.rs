//! Wires [`dse_pipeline::run_job`] into `dse-worker`'s [`JobExecutor`] for every job kind
//! except `Dq` (handled by [`crate::DqJobExecutor`]) and `Purge` (handled by
//! [`crate::PurgeJobExecutor`]).
//!
//! Builds [`PipelineContext`] from [`WorkerStores`], secrets, and [`WorkerAlertRouter`], and
//! plugs in:
//! - [`DorisPurgeGuardCallback`] (`dse-purge-doris` Replay/Reconcile guard in `ConfigStore`)
//! - [`ConfigStoreMetaNamesStore`] (updates `SyncTableConfig.meta_columns` + revision history in
//!   `ConfigStore` and any attached [`MetaRevisionStore`]).

use crate::dq_executor::DqJobExecutor;
use crate::purge_executor::PurgeJobExecutor;
use crate::runtime::{JobExecutor, StubJobExecutor, WorkerAlertRouter};
use crate::stores::WorkerStores;
use async_trait::async_trait;
use chrono::Utc;
use dse_core::meta_columns::{MetaColumnNames, MetaColumnNamesRevision};
use dse_core::traits::{ConfigStore, Notifier, SecretProvider, Source, SourceCapabilities};
use dse_core::{Error, RecordBatch, Result, Split};
use dse_engine::EngineSource;
use dse_jobs::{JobAction, JobSpec};
use dse_ops::{AlertEvent, AlertKind, AlertSeverity};
use dse_pipeline::bootstrap::bootstrap_into;
use dse_pipeline::schema::DorisLocation;
use dse_pipeline::{
    Hooks, MetaNamesStore, OracleEngineSource, PipelineContext, PipelineSettings, PurgeGuard,
    PurgedBounds, ReconcileSides, Sinks, Stores, SyncMode, TableEntry, TableSpec, WallClock,
    run_job,
};
use dse_purge_doris::load_purge_guard;
use dse_reconcile::{DorisLogSide, KeySide, OracleCdcSide, ReconcileBinding};
use dse_server::{ConfigRepo, MetaRevisionStore};
use dse_sink_doris::Doris;
use dse_sink_doris::ddl::DdlOptions;
use dse_source_oracle::{
    CdcColumnNames, OracleClient, OracleConfig, OracleConnector, SourceSchemaOptions,
};
use serde_json::Value;
use std::collections::{BTreeMap, HashMap, HashSet};
use std::sync::Arc;
use tokio::sync::{Mutex, Semaphore};
use tracing::info;

const META_REVISIONS_KEY_PREFIX: &str = "meta_columns:revisions:";

/// Adapts [`WorkerAlertRouter`] (which routes structured `dse-ops` alerts) to the engine's
/// [`dse_core::traits::Notifier`] trait expected by [`PipelineContext`].
#[derive(Clone)]
pub struct WorkerNotifierBridge {
    alerts: WorkerAlertRouter,
}

impl WorkerNotifierBridge {
    pub fn new(alerts: WorkerAlertRouter) -> Self {
        Self { alerts }
    }
}

#[async_trait]
impl Notifier for WorkerNotifierBridge {
    async fn notify_oom_pause(
        &self,
        table: &str,
        pause: dse_core::batching::OomPauseState,
    ) -> Result<()> {
        let kind = AlertKind::AimdFloorPause;
        let (severity, recovery) = match pause.resume_at_ms {
            None => (
                AlertSeverity::Critical,
                "Manual resume required.".to_string(),
            ),
            Some(ms) => {
                let severity = match pause.count {
                    1 => AlertSeverity::Info,
                    2 => AlertSeverity::Warning,
                    _ => AlertSeverity::Critical,
                };
                let deadline = i64::try_from(ms)
                    .ok()
                    .and_then(chrono::DateTime::<Utc>::from_timestamp_millis)
                    .map_or_else(|| format!("Unix timestamp {ms} ms"), |at| at.to_rfc3339());
                (severity, format!("Automatic retry at {deadline}."))
            }
        };
        let now = Utc::now();
        let event = AlertEvent {
            code: kind.code().to_string(),
            kind: Some(kind),
            severity,
            subject: format!("CDC OOM pause {} for {table}", pause.count),
            message: format!(
                "Doris returned MEM_LIMIT_EXCEEDED after retrying at the AIMD floor. {recovery}"
            ),
            table: Some(table.to_owned()),
            metadata: BTreeMap::new(),
            occurred_at: now,
            dedup_key: format!(
                "pipeline:{}:{table}:{}:{}",
                kind.code(),
                pause.count,
                now.timestamp_millis()
            ),
        };
        self.alerts.emit(&event).await;
        Ok(())
    }

    async fn notify(&self, subject: &str, message: &str) -> Result<()> {
        let lower = subject.to_ascii_lowercase();
        let (kind, severity) = if lower.contains("datainit") && lower.contains("fail") {
            (AlertKind::DataInitFailure, AlertSeverity::Critical)
        } else if lower.contains("switch") {
            (AlertKind::SwitchSourceDone, AlertSeverity::Info)
        } else if lower.contains("drain") || lower.contains("write gate") {
            (AlertKind::WriteGateDrainTimeout, AlertSeverity::Critical)
        } else if lower.contains("hole") {
            (AlertKind::SuspectHole, AlertSeverity::Warning)
        } else if lower.contains("lease") {
            (AlertKind::LeaseLost, AlertSeverity::Warning)
        } else if lower.contains("aimd") || lower.contains("floor") {
            (AlertKind::AimdFloorPause, AlertSeverity::Warning)
        } else {
            (AlertKind::LagOverThreshold, AlertSeverity::Warning)
        };

        let event = AlertEvent {
            code: kind.code().to_string(),
            kind: Some(kind),
            severity,
            subject: subject.to_string(),
            message: message.to_string(),
            table: None,
            metadata: BTreeMap::new(),
            occurred_at: Utc::now(),
            dedup_key: format!("pipeline:{}:{subject}", kind.code()),
        };
        self.alerts.emit(&event).await;
        Ok(())
    }
}

/// [`dse_pipeline::PurgeGuard`] backed by `dse-purge-doris`'s per-table guard in [`ConfigStore`].
#[derive(Clone)]
pub struct DorisPurgeGuardCallback {
    config_store: Arc<dyn ConfigStore>,
}

impl DorisPurgeGuardCallback {
    pub fn new(config_store: Arc<dyn ConfigStore>) -> Self {
        Self { config_store }
    }
}

impl DorisPurgeGuardCallback {
    async fn scoped_bounds(&self, table: &str, epoch: Option<u32>) -> Result<PurgedBounds> {
        let Some(guard) = load_purge_guard(&*self.config_store, table).await? else {
            return Ok(PurgedBounds::default());
        };
        let log_time_ms = [guard.log.as_ref(), guard.raw.as_ref()]
            .into_iter()
            .flatten()
            .filter_map(|b| b.purged_before_time.map(|t| t.timestamp_millis()))
            .max();
        let cdc_serial = guard
            .log_serial_bound(epoch)
            .max(guard.raw.and_then(|b| b.purged_before_serial));
        Ok(PurgedBounds {
            log_batch_id: None,
            log_time_ms,
            cdc_serial,
        })
    }
}
#[async_trait]
impl PurgeGuard for DorisPurgeGuardCallback {
    async fn bounds_for_epoch(&self, table: &str, epoch: u32) -> Result<PurgedBounds> {
        self.scoped_bounds(table, Some(epoch)).await
    }
    async fn bounds(&self, table: &str) -> Result<PurgedBounds> {
        self.scoped_bounds(table, None).await
    }
}

/// [`dse_pipeline::MetaNamesStore`] backed by [`ConfigStore`] (updating the table binding via
/// [`ConfigRepo`] and appending an immutable revision record in `ConfigStore` plus any attached
/// [`MetaRevisionStore`]).
#[derive(Clone)]
pub struct ConfigStoreMetaNamesStore {
    config_store: Arc<dyn ConfigStore>,
    config_repo: ConfigRepo,
    meta_revisions: Option<Arc<dyn MetaRevisionStore>>,
    actor: String,
}

impl ConfigStoreMetaNamesStore {
    pub fn new(
        config_store: Arc<dyn ConfigStore>,
        meta_revisions: Option<Arc<dyn MetaRevisionStore>>,
        actor: impl Into<String>,
    ) -> Self {
        let config_repo = ConfigRepo::new(Arc::clone(&config_store));
        Self {
            config_store,
            config_repo,
            meta_revisions,
            actor: actor.into(),
        }
    }

    async fn append_config_store_revision(&self, rev: &MetaColumnNamesRevision) -> Result<()> {
        let key = format!("{META_REVISIONS_KEY_PREFIX}{}", rev.table);
        for _ in 0..8 {
            let cur = self.config_store.get(&key).await?;
            let (expected, mut list): (Option<u64>, Vec<MetaColumnNamesRevision>) = match cur {
                Some(entry) => (
                    Some(entry.version),
                    serde_json::from_value(entry.value).map_err(|e| {
                        Error::Backend(format!("corrupt meta revisions '{key}': {e}"))
                    })?,
                ),
                None => (None, Vec::new()),
            };
            if list.iter().any(|r| r.version == rev.version) {
                return Ok(());
            }
            list.push(rev.clone());
            let val = serde_json::to_value(&list)
                .map_err(|e| Error::Backend(format!("serialize meta revisions: {e}")))?;
            match self.config_store.put(&key, expected, val).await {
                Ok(_) => return Ok(()),
                Err(Error::Conflict) => continue,
                Err(e) => return Err(e),
            }
        }
        Err(Error::Conflict)
    }
}

#[async_trait]
impl MetaNamesStore for ConfigStoreMetaNamesStore {
    async fn save(&self, table: &str, version: Option<u64>, names: &MetaColumnNames) -> Result<()> {
        let mut effective_version = version.unwrap_or(1);

        // Update SyncTableConfig in ConfigStore if this table is registered there.
        let mut updated_table = false;
        for _ in 0..8 {
            let Some(cur) = self.config_repo.get_table(table).await? else {
                updated_table = true;
                break;
            };
            let mut updated = cur.item.clone();
            let next_ver =
                version.unwrap_or_else(|| updated.meta_columns_version.saturating_add(1));
            effective_version = next_ver;
            if updated.meta_columns_version >= next_ver {
                if updated.meta_columns_version != next_ver || updated.meta_columns != *names {
                    return Err(Error::Conflict);
                }
                updated_table = true;
                break;
            }
            updated.meta_columns = names.clone();
            updated.meta_columns_version = next_ver;
            match self.config_repo.put_table(updated, Some(cur.version)).await {
                Ok(_) => {
                    updated_table = true;
                    break;
                }
                Err(Error::Conflict) => continue,
                Err(e) => return Err(e),
            }
        }
        if !updated_table {
            return Err(Error::Conflict);
        }

        let rev = MetaColumnNamesRevision {
            table: table.to_string(),
            version: effective_version,
            names: names.clone(),
            changed_by: self.actor.clone(),
            changed_at_ms: Utc::now().timestamp_millis(),
            reason: Some("pipeline rename_meta_columns".into()),
        };

        self.append_config_store_revision(&rev).await?;
        if let Some(ref store) = self.meta_revisions {
            let _ = store.append(&rev).await;
        }
        Ok(())
    }
}

/// Build a [`PipelineContext`] from [`WorkerStores`], secrets, [`WorkerAlertRouter`], and sinks,
/// wired with the `dse-purge-doris` [`PurgeGuard`] and `ConfigStore` [`MetaNamesStore`] hooks.
pub fn build_pipeline_context(
    worker_id: impl Into<String>,
    stores: &WorkerStores,
    secrets: Arc<dyn SecretProvider>,
    alerts: WorkerAlertRouter,
    sinks: Sinks,
    settings: PipelineSettings,
    meta_revisions: Option<Arc<dyn MetaRevisionStore>>,
) -> PipelineContext {
    let worker_id = worker_id.into();
    let pipeline_stores = Stores {
        leases: Arc::clone(&stores.lease_store),
        state: Arc::clone(&stores.state_store),
        limiter: Arc::clone(&stores.concurrency_limiter),
    };
    let notifier: Arc<dyn Notifier> = Arc::new(WorkerNotifierBridge::new(alerts));
    let hooks = Hooks {
        purge: Arc::new(DorisPurgeGuardCallback::new(Arc::clone(
            &stores.config_store,
        ))),
        names: Arc::new(ConfigStoreMetaNamesStore::new(
            Arc::clone(&stores.config_store),
            meta_revisions,
            worker_id.clone(),
        )),
    };
    PipelineContext::new(
        worker_id,
        pipeline_stores,
        notifier,
        Arc::new(WallClock),
        secrets,
        sinks,
        settings,
    )
    .with_config_store(Arc::clone(&stores.config_store))
    .with_hooks(hooks)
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

/// [`Source`] wrapper that gates every `read()` call with a shared per-worker Oracle semaphore
/// so hundreds of concurrent streaming tables cannot exhaust Oracle `processes` / `sessions`.
struct BoundedSource {
    inner: Box<dyn Source>,
    permits: Arc<Semaphore>,
}

#[async_trait]
impl Source for BoundedSource {
    fn capabilities(&self) -> SourceCapabilities {
        self.inner.capabilities()
    }

    async fn read(&mut self, split: &Split) -> Result<Option<RecordBatch>> {
        let timer = dse_engine::timing::Timer::start(dse_engine::timing::Stage::OraclePermitWait);
        let _permit = self
            .permits
            .acquire()
            .await
            .map_err(|_| Error::Backend("oracle concurrency semaphore closed".into()))?;
        drop(timer);
        let _timer = dse_engine::timing::Timer::start(dse_engine::timing::Stage::OracleRead);
        self.inner.read(split).await
    }
}

/// [`EngineSource`] wrapper around [`OracleEngineSource`] enforcing a per-worker cap on
/// simultaneous Oracle operations (connections) across all tables sharing the worker.
#[derive(Clone)]
struct BoundedEngineSource {
    observed_max: Arc<std::sync::Mutex<HashMap<String, Option<u64>>>>,
    inner: OracleEngineSource,
    permits: Arc<Semaphore>,
}

impl BoundedEngineSource {
    fn new(inner: OracleEngineSource, permits: Arc<Semaphore>) -> Self {
        Self {
            inner,
            permits,
            observed_max: Arc::default(),
        }
    }
}

#[async_trait]
impl EngineSource for BoundedEngineSource {
    // The Oracle reader has an asynchronous producer that owns its connection until EOF.
    // Keep its permit across the entire split, including draining buffered batches, rather
    // than releasing it after each batch and queueing again merely to observe EOF.
    async fn read_split_all(&self, split: &Split) -> Result<Vec<RecordBatch>> {
        let timer = dse_engine::timing::Timer::start(dse_engine::timing::Stage::OraclePermitWait);
        let _permit = self
            .permits
            .acquire()
            .await
            .map_err(|_| Error::Backend("oracle concurrency semaphore closed".into()))?;
        drop(timer);
        let _timer = dse_engine::timing::Timer::start(dse_engine::timing::Stage::OracleRead);
        let batches = self.inner.read_split_all(split).await?;
        crate::metrics::record_oracle_split(batches.iter().map(|b| b.num_rows() as u64).sum());
        Ok(batches)
    }

    fn source_name(&self) -> &str {
        self.inner.source_name()
    }

    fn open_reader(&self) -> Box<dyn Source> {
        Box::new(BoundedSource {
            inner: self.inner.open_reader(),
            permits: Arc::clone(&self.permits),
        })
    }

    async fn max_serial_id(&self, table: &str) -> Result<Option<u64>> {
        let timer = dse_engine::timing::Timer::start(dse_engine::timing::Stage::OraclePermitWait);
        let _permit = self
            .permits
            .acquire()
            .await
            .map_err(|_| Error::Backend("oracle concurrency semaphore closed".into()))?;
        drop(timer);
        let _timer = dse_engine::timing::Timer::start(dse_engine::timing::Stage::OracleRead);
        let max = self.inner.max_serial_id(table).await?;
        let unchanged = self
            .observed_max
            .lock()
            .map(|mut seen| seen.insert(table.to_owned(), max) == Some(max))
            .unwrap_or(false);
        crate::metrics::record_oracle_max(unchanged);
        Ok(max)
    }

    async fn binary_search_serial_by_time(
        &self,
        table: &str,
        target_time_ms: i64,
    ) -> Result<Option<u64>> {
        let timer = dse_engine::timing::Timer::start(dse_engine::timing::Stage::OraclePermitWait);
        let _permit = self
            .permits
            .acquire()
            .await
            .map_err(|_| Error::Backend("oracle concurrency semaphore closed".into()))?;
        drop(timer);
        let _timer = dse_engine::timing::Timer::start(dse_engine::timing::Stage::OracleRead);
        self.inner
            .binary_search_serial_by_time(table, target_time_ms)
            .await
    }

    async fn max_watermark(&self, table: &str) -> Result<Option<i64>> {
        let timer = dse_engine::timing::Timer::start(dse_engine::timing::Stage::OraclePermitWait);
        let _permit = self
            .permits
            .acquire()
            .await
            .map_err(|_| Error::Backend("oracle concurrency semaphore closed".into()))?;
        drop(timer);
        let _timer = dse_engine::timing::Timer::start(dse_engine::timing::Stage::OracleRead);
        self.inner.max_watermark(table).await
    }

    async fn plan_snapshot_splits(
        &self,
        job_id: u64,
        table: &str,
        target_splits: usize,
    ) -> Result<Vec<Split>> {
        let timer = dse_engine::timing::Timer::start(dse_engine::timing::Stage::OraclePermitWait);
        let _permit = self
            .permits
            .acquire()
            .await
            .map_err(|_| Error::Backend("oracle concurrency semaphore closed".into()))?;
        drop(timer);
        let _timer = dse_engine::timing::Timer::start(dse_engine::timing::Stage::OracleRead);
        self.inner
            .plan_snapshot_splits(job_id, table, target_splits)
            .await
    }

    async fn reconcile_cdc_distinct_count(
        &self,
        table: &str,
        from_serial: u64,
        to_serial: u64,
    ) -> Result<u64> {
        let timer = dse_engine::timing::Timer::start(dse_engine::timing::Stage::OraclePermitWait);
        let _permit = self
            .permits
            .acquire()
            .await
            .map_err(|_| Error::Backend("oracle concurrency semaphore closed".into()))?;
        drop(timer);
        let _timer = dse_engine::timing::Timer::start(dse_engine::timing::Stage::OracleRead);
        self.inner
            .reconcile_cdc_distinct_count(table, from_serial, to_serial)
            .await
    }

    fn current_time_ms(&self) -> i64 {
        self.inner.current_time_ms()
    }
}

/// On-demand loader that resolves sources and sync tables from `ConfigStore`, builds their
/// [`OracleEngineSource`] and idempotently bootstraps/binds them into [`PipelineContext`].
#[derive(Clone)]
pub struct DynamicPipelineLoader {
    config_repo: ConfigRepo,
    doris: Doris,
    secrets: Arc<dyn SecretProvider>,
    log_db: String,
    raw_db: String,
    raw_v_db: String,
    ddl_options: DdlOptions,
    sources: Arc<Mutex<HashMap<String, OracleEngineSource>>>,
    oracle_permits: Arc<Semaphore>,
    oracle_pool_limit: usize,
}

impl DynamicPipelineLoader {
    pub fn new(
        config_repo: ConfigRepo,
        doris: Doris,
        secrets: Arc<dyn SecretProvider>,
        log_db: impl Into<String>,
        raw_db: impl Into<String>,
        raw_v_db: impl Into<String>,
        ddl_options: DdlOptions,
    ) -> Self {
        Self {
            config_repo,
            doris,
            secrets,
            log_db: log_db.into(),
            raw_db: raw_db.into(),
            raw_v_db: raw_v_db.into(),
            ddl_options,
            sources: Arc::new(Mutex::new(HashMap::new())),
            oracle_permits: Arc::new(Semaphore::new(32)),
            oracle_pool_limit: 32,
        }
    }

    /// Cap simultaneous Oracle operations across all dynamically loaded tables in this worker.
    pub fn with_oracle_concurrency(mut self, max_concurrent: usize) -> Self {
        self.oracle_permits = Arc::new(Semaphore::new(max_concurrent.max(1)));
        self.oracle_pool_limit = max_concurrent.max(1);
        self
    }

    pub async fn get_or_load_source(&self, source_name: &str) -> Result<OracleEngineSource> {
        {
            let guard = self.sources.lock().await;
            if let Some(existing) = guard.get(source_name) {
                return Ok(existing.clone());
            }
        }
        let src = self
            .config_repo
            .get_source(source_name)
            .await?
            .ok_or_else(|| Error::InvalidInput(format!("unknown source '{source_name}'")))?
            .item;
        let ora_cfg = OracleConfig::new(
            &src.name,
            &src.dsn,
            &src.username,
            &src.secret_ref,
            &src.timezone,
        );
        let connector = OracleConnector::new(ora_cfg, Arc::clone(&self.secrets))?
            .with_pool(self.oracle_pool_limit)?;
        let ora_source = OracleEngineSource::new(OracleClient::new(connector));
        let mut guard = self.sources.lock().await;
        let cached = guard.entry(src.name.clone()).or_insert(ora_source).clone();
        Ok(cached)
    }

    pub async fn ensure_source_loaded(
        &self,
        ctx: &PipelineContext,
        source_name: &str,
    ) -> Result<OracleEngineSource> {
        let cached = self.get_or_load_source(source_name).await?;
        if ctx.source(source_name).is_err() {
            ctx.add_source(Arc::new(BoundedEngineSource::new(
                cached.clone(),
                Arc::clone(&self.oracle_permits),
            )))?;
        }
        Ok(cached)
    }

    pub async fn ensure_table_loaded(&self, ctx: &PipelineContext, table_name: &str) -> Result<()> {
        let tbl = self
            .config_repo
            .get_table(table_name)
            .await?
            .ok_or_else(|| Error::InvalidInput(format!("unknown table '{table_name}'")))?
            .item;
        let primary_src = self
            .config_repo
            .get_source(&tbl.source)
            .await?
            .ok_or_else(|| Error::InvalidInput(format!("unknown source '{}'", tbl.source)))?
            .item;

        // Discover all enabled Oracle mirror sources in the same source_group (plus any active
        // checkpoint source), so SwitchSource, failover, and Reconcile have every mirror bound.
        let mut peer_sources: Vec<(String, Option<String>)> = Vec::new();
        if let Some(ref grp) = primary_src.source_group
            && let Ok(all_sources) = self.config_repo.list_sources().await
        {
            for s in all_sources {
                let s = s.item;
                if s.enabled
                    && s.kind == "oracle"
                    && s.name != primary_src.name
                    && s.source_group.as_deref() == Some(grp.as_str())
                {
                    peer_sources.push((s.name, s.default_owner));
                }
            }
        }
        if let Ok(Some(cp)) = ctx.state.load(table_name).await
            && let Some(active_src) = cp
                .state
                .get("source_name")
                .and_then(Value::as_str)
                .filter(|s| !s.is_empty() && *s != primary_src.name)
            && !peer_sources.iter().any(|(n, _)| n == active_src)
            && let Ok(Some(v)) = self.config_repo.get_source(active_src).await
        {
            peer_sources.push((v.item.name, v.item.default_owner));
        }

        let ora_source = self.ensure_source_loaded(ctx, &tbl.source).await?;
        let (owner, source_table) = split_owner_table(&tbl.src_table, None)?;
        let cdc_table = match &tbl.cdc_table {
            Some(raw) if !raw.trim().is_empty() => {
                let (_cdc_owner, cdc_tbl) = split_owner_table(raw, Some(&owner))?;
                Some((cdc_tbl, CdcColumnNames::default()))
            }
            _ => None,
        };

        let mut loaded_mirrors: Vec<(OracleEngineSource, String)> = Vec::new();
        for (peer_name, peer_default_owner) in peer_sources {
            let peer_ora = self.ensure_source_loaded(ctx, &peer_name).await?;
            let peer_owner = peer_default_owner.unwrap_or_else(|| owner.clone());
            loaded_mirrors.push((peer_ora, peer_owner));
        }

        if let Ok(mut existing) = ctx.table(table_name) {
            let mut changed = false;
            let cdc_arg = cdc_table.as_ref().map(|(t, c)| (t.as_str(), c.clone()));
            for (mirror_ora, mirror_owner) in &loaded_mirrors {
                let mname = dse_engine::EngineSource::source_name(mirror_ora).to_string();
                if mirror_ora.table(table_name).is_err()
                    || !existing.cdc_tables.contains_key(&mname)
                {
                    let _permit = self.oracle_permits.acquire().await.map_err(|_| {
                        Error::Backend("oracle concurrency semaphore closed".into())
                    })?;
                    let ms = mirror_ora
                        .client()
                        .source_schema(
                            mirror_owner,
                            &source_table,
                            cdc_arg.clone(),
                            &SourceSchemaOptions::default(),
                        )
                        .await
                        .map_err(|error| {
                            dse_pipeline::bootstrap::mirror_schema_error(
                                error,
                                table_name,
                                mirror_owner,
                                &source_table,
                                &mname,
                            )
                        })?;
                    mirror_ora.register(
                        table_name,
                        ms.clone(),
                        existing.schema().watermark_column.clone(),
                    );
                    if let Some(c) = &ms.cdc {
                        existing
                            .cdc_tables
                            .insert(mname, (c.owner.clone(), c.table.clone(), c.columns.clone()));
                    }
                    changed = true;
                }
            }
            if changed {
                ctx.put_table(existing)?;
            }
            return Ok(());
        }

        let mode = match tbl.mode.as_str() {
            "cdc" => SyncMode::Cdc,
            "batch_incr" => SyncMode::Incremental {
                watermark_column: tbl.seq_column.clone().ok_or_else(|| {
                    Error::InvalidInput(format!(
                        "batch_incr table '{}' requires seq_column",
                        tbl.name
                    ))
                })?,
            },
            "batch_full" => SyncMode::Incremental {
                watermark_column: tbl.seq_column.clone().unwrap_or_default(),
            },
            other => {
                return Err(Error::InvalidInput(format!(
                    "unsupported sync mode '{other}' for table '{}'",
                    tbl.name
                )));
            }
        };
        let spec = TableSpec {
            table: tbl.name.clone(),
            owner,
            source_table,
            cdc_table,
            mode,
            meta: tbl.meta_columns.clone(),
            meta_version: Some(tbl.meta_columns_version),
            schema_options: SourceSchemaOptions::default(),
            doris: DorisLocation {
                log_db: self.log_db.clone(),
                log_table: tbl.name.clone(),
                raw_db: self.raw_db.clone(),
                raw_table: tbl.name.clone(),
                raw_v_db: self.raw_v_db.clone(),
            },
            ddl_options: self.ddl_options.clone(),
        };
        let mirror_refs: Vec<(&OracleEngineSource, &str)> = loaded_mirrors
            .iter()
            .map(|(m, o)| (m, o.as_str()))
            .collect();
        let _permit = self
            .oracle_permits
            .acquire()
            .await
            .map_err(|_| Error::Backend("oracle concurrency semaphore closed".into()))?;
        let _report = bootstrap_into(ctx, &ora_source, &mirror_refs, &self.doris, &spec).await?;
        Ok(())
    }
}

/// [`dse_pipeline::ReconcileSides`] implementation backed by [`DynamicPipelineLoader`] so
/// `Reconcile` works for any dynamically registered table and source (including post-SwitchSource).
#[derive(Clone)]
pub struct DynamicReconcileSides {
    loader: DynamicPipelineLoader,
    doris: Doris,
}

impl DynamicReconcileSides {
    pub fn new(loader: DynamicPipelineLoader, doris: Doris) -> Self {
        Self { loader, doris }
    }
}

#[async_trait]
impl ReconcileSides for DynamicReconcileSides {
    async fn sides(
        &self,
        entry: &TableEntry,
        epoch: u32,
    ) -> Result<(Box<dyn KeySide>, Box<dyn KeySide>)> {
        let source = self.loader.get_or_load_source(&entry.source).await?;
        let (owner, cdc, cols) = entry.cdc_tables.get(&entry.source).ok_or_else(|| {
            Error::InvalidInput(format!(
                "{} has no CDC table on {}",
                entry.ddl.binding.raw_table, entry.source
            ))
        })?;
        let b = &entry.ddl.binding;
        let binding = ReconcileBinding {
            oracle_owner: owner.clone(),
            oracle_cdc_table: cdc.clone(),
            cdc_columns: cols.clone(),
            doris_db: b.log_db.clone(),
            doris_log_table: b.log_table.clone(),
            meta_names: b.schema.meta.clone(),
            log_epoch: Some(i64::from(epoch)),
        };
        let oracle = OracleCdcSide::connect(source.client().connector(), &binding).await?;
        let log = DorisLogSide::new(self.doris.sql.clone(), &binding)?;
        Ok((Box::new(oracle), Box::new(log)))
    }
}

/// Worker [`JobExecutor`] dispatching:
/// - `JobAction::Dq` -> configured DQ executor (or `fallback`)
/// - `JobAction::Purge` -> configured [`PurgeJobExecutor`] (or `fallback`)
/// - All other `JobAction` variants -> [`dse_pipeline::run_job`]
/// - Non-`JobSpec` splits -> `fallback`
pub struct PipelineJobExecutor {
    ctx: PipelineContext,
    loader: Option<DynamicPipelineLoader>,
    dq: Option<Arc<dyn JobExecutor>>,
    purge: Option<Arc<PurgeJobExecutor>>,
    fallback: Arc<dyn JobExecutor>,
    active_cdc_streams: Arc<Mutex<HashSet<String>>>,
}

impl PipelineJobExecutor {
    pub fn new(ctx: PipelineContext) -> Self {
        Self {
            ctx,
            loader: None,
            dq: None,
            purge: None,
            fallback: Arc::new(StubJobExecutor),
            active_cdc_streams: Arc::new(Mutex::new(HashSet::new())),
        }
    }

    pub fn with_dynamic_loader(mut self, loader: DynamicPipelineLoader) -> Self {
        self.loader = Some(loader);
        self
    }

    pub fn with_dq(mut self, dq: Arc<DqJobExecutor>) -> Self {
        self.dq = Some(dq as Arc<dyn JobExecutor>);
        self
    }

    pub fn with_dq_executor(mut self, dq: Arc<dyn JobExecutor>) -> Self {
        self.dq = Some(dq);
        self
    }

    pub fn with_purge(mut self, purge: Arc<PurgeJobExecutor>) -> Self {
        self.purge = Some(purge);
        self
    }

    pub fn with_fallback(mut self, fallback: Arc<dyn JobExecutor>) -> Self {
        self.fallback = fallback;
        self
    }

    pub fn context(&self) -> &PipelineContext {
        &self.ctx
    }
}

struct ActiveStreamGuard {
    set: Arc<Mutex<HashSet<String>>>,
    table: String,
}

impl Drop for ActiveStreamGuard {
    fn drop(&mut self) {
        let set = Arc::clone(&self.set);
        let table = self.table.clone();
        if let Ok(mut g) = set.try_lock() {
            g.remove(&table);
        } else {
            tokio::spawn(async move {
                set.lock().await.remove(&table);
            });
        }
    }
}

fn outcome_row_count(detail: &serde_json::Value) -> u64 {
    detail
        .get("rows_logged")
        .or_else(|| detail.get("rows_written"))
        .or_else(|| detail.get("live_rows"))
        .and_then(serde_json::Value::as_u64)
        .unwrap_or(0)
}

async fn verify_pipeline_approval(store: &dyn ConfigStore, spec: &JobSpec) -> Result<()> {
    if matches!(
        spec.action,
        JobAction::DataInit(_)
            | JobAction::SwitchSource(_)
            | JobAction::Replay(_)
            | JobAction::RenameMetaColumns(_)
    ) {
        dse_jobs::verify_approved_job(store, spec).await?;
    }
    Ok(())
}

#[async_trait]
impl JobExecutor for PipelineJobExecutor {
    async fn execute_split(&self, split: &Split) -> Result<u64> {
        if let Some(decoded) = JobSpec::from_split(split) {
            let spec = decoded?;
            verify_pipeline_approval(&**self.ctx.control.config(), &spec).await?;
            match &spec.action {
                JobAction::Dq(_) => {
                    if let Some(ref dq) = self.dq {
                        return dq.execute_split(split).await;
                    }
                    return self.fallback.execute_split(split).await;
                }
                JobAction::Purge(_) => {
                    if let Some(ref purge) = self.purge {
                        return purge.execute_split(split).await;
                    }
                    return self.fallback.execute_split(split).await;
                }
                JobAction::CdcStream(_) => {
                    {
                        let mut g = self.active_cdc_streams.lock().await;
                        if !g.insert(spec.table.clone()) {
                            info!(
                                job_id = split.job_id,
                                table = %spec.table,
                                "cdc_stream already active in this worker; acknowledging duplicate split"
                            );
                            return Ok(0);
                        }
                    }
                    let _guard = ActiveStreamGuard {
                        set: Arc::clone(&self.active_cdc_streams),
                        table: spec.table.clone(),
                    };
                    if let Some(ref loader) = self.loader {
                        loader.ensure_table_loaded(&self.ctx, &spec.table).await?;
                    }
                    let outcome = run_job(&self.ctx, &spec, split.job_id).await?;
                    info!(
                        job_id = split.job_id,
                        kind = outcome.kind,
                        table = %outcome.table,
                        summary = %outcome.summary,
                        "pipeline job completed"
                    );
                    return Ok(outcome_row_count(&outcome.detail));
                }
                JobAction::SwitchSource(params) => {
                    if let Some(ref loader) = self.loader {
                        loader.ensure_table_loaded(&self.ctx, &spec.table).await?;
                        if let Some(ref target) = params.target_source {
                            loader.ensure_source_loaded(&self.ctx, target).await?;
                        }
                    }
                    let outcome = run_job(&self.ctx, &spec, split.job_id).await?;
                    info!(
                        job_id = split.job_id,
                        kind = outcome.kind,
                        table = %outcome.table,
                        summary = %outcome.summary,
                        "pipeline job completed"
                    );
                    return Ok(outcome_row_count(&outcome.detail));
                }
                JobAction::RenameMetaColumns(_) => {
                    if let Some(ref loader) = self.loader {
                        loader.ensure_table_loaded(&self.ctx, &spec.table).await?;
                    }
                    let outcome = run_job(&self.ctx, &spec, split.job_id).await?;
                    info!(
                        job_id = split.job_id,
                        kind = outcome.kind,
                        table = %outcome.table,
                        summary = %outcome.summary,
                        "pipeline job completed"
                    );
                    return Ok(outcome_row_count(&outcome.detail));
                }
                _ => {
                    if let Some(ref loader) = self.loader {
                        loader.ensure_table_loaded(&self.ctx, &spec.table).await?;
                    }
                    let outcome = run_job(&self.ctx, &spec, split.job_id).await?;
                    info!(
                        job_id = split.job_id,
                        kind = outcome.kind,
                        table = %outcome.table,
                        summary = %outcome.summary,
                        "pipeline job completed"
                    );
                    return Ok(outcome_row_count(&outcome.detail));
                }
            }
        }
        self.fallback.execute_split(split).await
    }

    async fn enumerate_tick(&self, table: &str, fencing_token: u64) -> Result<Option<u64>> {
        self.fallback.enumerate_tick(table, fencing_token).await
    }

    fn manages_enumerator_leases(&self) -> bool {
        true
    }

    fn on_shutdown(&self) {
        self.ctx.shutdown.request_shutdown();
    }

    fn request_drain(&self, table: &str) -> bool {
        self.ctx.stream(table).is_some_and(|h| {
            h.stop();
            true
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use chrono::DateTime;
    use dse_coord_local::Local;
    use dse_core::meta_columns::MetaColumn;
    use dse_purge_doris::{DorisPurgeLayer, LayerPurgeBound, record_purge_bound};
    use dse_server::{LocalMetaRevisionStore, SyncTableConfig};

    #[tokio::test]
    async fn purge_guard_serials_are_epoch_scoped() {
        let local = Arc::new(Local::default());
        dse_purge_doris::record_purge_bound_in_epoch(
            &*local,
            "t",
            DorisPurgeLayer::Log,
            LayerPurgeBound {
                purged_before_serial: Some(900),
                ..Default::default()
            },
            Some(1),
        )
        .await
        .unwrap();
        let cb = DorisPurgeGuardCallback::new(local);
        assert_eq!(
            cb.bounds_for_epoch("t", 1).await.unwrap().cdc_serial,
            Some(900)
        );
        assert_eq!(cb.bounds_for_epoch("t", 2).await.unwrap().cdc_serial, None);
        assert_eq!(cb.bounds("t").await.unwrap().cdc_serial, Some(900));
    }

    #[tokio::test]
    async fn pipeline_operations_reject_unrecorded_approvals() {
        let local = Local::default();
        for action in [
            JobAction::DataInit(Default::default()),
            JobAction::SwitchSource(Default::default()),
            JobAction::Replay(Default::default()),
            JobAction::RenameMetaColumns(dse_jobs::RenameMetaColumnsParams {
                expected_version: 1,
                target: dse_jobs::MetaRenameTarget::Names(MetaColumnNames::default()),
            }),
        ] {
            let spec = JobSpec::new("lot_hist", action).with_approval_id(42);
            let error = verify_pipeline_approval(&local, &spec).await.unwrap_err();
            assert!(error.to_string().contains("no approval record"));
        }
    }

    #[tokio::test]
    async fn purge_guard_callback_reads_dse_purge_doris_bounds() {
        let local = Arc::new(Local::default());
        let cb = DorisPurgeGuardCallback::new(Arc::clone(&local) as _);

        assert_eq!(
            cb.bounds("lot_hist").await.unwrap(),
            PurgedBounds::default()
        );

        let t_log: DateTime<Utc> = "2026-06-01T00:00:00Z".parse().unwrap();
        let t_raw: DateTime<Utc> = "2026-06-15T00:00:00Z".parse().unwrap();
        record_purge_bound(
            &*local,
            "lot_hist",
            DorisPurgeLayer::Log,
            LayerPurgeBound {
                purged_before_time: Some(t_log),
                purged_before_serial: Some(400),
                last_method: Some("drop_partition".into()),
                drops_sequence_tombstones: true,
                updated_at: Some(t_log),
            },
        )
        .await
        .unwrap();
        record_purge_bound(
            &*local,
            "lot_hist",
            DorisPurgeLayer::Raw,
            LayerPurgeBound {
                purged_before_time: Some(t_raw),
                purged_before_serial: Some(250),
                last_method: Some("truncate_partition".into()),
                drops_sequence_tombstones: true,
                updated_at: Some(t_raw),
            },
        )
        .await
        .unwrap();

        let b = cb.bounds("lot_hist").await.unwrap();
        assert_eq!(b.log_time_ms, Some(t_raw.timestamp_millis()));
        assert_eq!(b.cdc_serial, Some(400));
    }

    #[tokio::test]
    async fn meta_names_store_updates_table_binding_and_appends_revisions() {
        let local = Arc::new(Local::default());
        let repo = ConfigRepo::new(Arc::clone(&local) as _);
        repo.put_table(
            SyncTableConfig {
                name: "lot_hist".into(),
                source: "ora_mfga".into(),
                mode: "cdc".into(),
                src_table: "MFG.LOT_HIST".into(),
                cdc_table: Some("MFG.LOT_HIST_CDC".into()),
                uk_cols: vec!["LOT_ID".into()],
                seq_column: None,
                group_commit: "off".into(),
                two_phase_commit: false,
                paused: false,
                source_columns: vec!["QTY".into()],
                meta_columns: MetaColumnNames::defaults(),
                meta_columns_version: 1,
            },
            None,
        )
        .await
        .unwrap();

        let rev_store = Arc::new(LocalMetaRevisionStore(Arc::clone(&local)));
        let names_store = ConfigStoreMetaNamesStore::new(
            Arc::clone(&local) as _,
            Some(Arc::clone(&rev_store) as _),
            "worker-1",
        );

        let next = MetaColumnNames::with_overrides([(MetaColumn::Seq, "dse_seq")]).unwrap();
        names_store.save("lot_hist", Some(2), &next).await.unwrap();

        let updated = repo.get_table("lot_hist").await.unwrap().unwrap().item;
        assert_eq!(updated.meta_columns_version, 2);
        assert_eq!(updated.meta_columns.name(MetaColumn::Seq), "dse_seq");

        let revs = rev_store.list("lot_hist").await.unwrap();
        assert_eq!(revs.len(), 1);
        assert_eq!(revs[0].version, 2);
        assert_eq!(revs[0].names.name(MetaColumn::Seq), "dse_seq");
    }
}
