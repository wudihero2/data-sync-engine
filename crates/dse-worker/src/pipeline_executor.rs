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
use dse_core::alert::EngineAlert;
use dse_core::meta_columns::{MetaColumnNames, MetaColumnNamesRevision};
use dse_core::traits::{
    ConcurrencyLimiter, ConfigStore, Lease, Notifier, SecretProvider, Source, SourceCapabilities,
};
use dse_core::{Error, RecordBatch, Result, Split};
use dse_engine::{EngineSource, TimeProbe, TimeRowidPage};
use dse_jobs::{JobAction, JobSpec};
use dse_ops::{AlertEvent, AlertKind, AlertSeverity};
use dse_pipeline::bootstrap::bootstrap_into;
use dse_pipeline::schema::DorisLocation;
use dse_pipeline::schema_swap::{
    ApplyOutcome, SafePointWait, SchemaSwapGate, SourceChangeProbe, check_source_change,
};
use dse_pipeline::{
    Hooks, MetaNamesStore, OracleEngineSource, PipelineContext, PipelineSettings, PurgeGuard,
    PurgedBounds, ReconcileSides, Sinks, Stores, TableEntry, WallClock, run_job,
};
use dse_purge_doris::load_purge_guard;
use dse_reconcile::{
    BucketDigest, DorisLogSide, DorisTimeLogSide, Key, KeySide, OracleCdcSide, OracleTimeCdcSide,
    Probe, ReconcileBinding, SerialRange, TimeBucketCount, TimeKeySide, TimeRange,
};
use dse_server::{ConfigRepo, MetaRevisionStore};
use dse_sink_doris::Doris;
use dse_sink_doris::ddl::BucketPolicy;
use dse_source_oracle::{
    CdcColumnNames, OracleClient, OracleConfig, OracleConnector, SourceSchema,
};
use serde_json::Value;
use std::collections::{BTreeMap, HashMap, HashSet};
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::{Mutex, OwnedSemaphorePermit, Semaphore};
use tracing::info;

const META_REVISIONS_KEY_PREFIX: &str = "meta_columns:revisions:";

/// Cluster-wide `ConcurrencyLimiter` scopes for Doris maintenance/verification jobs.
pub const DORIS_DQ_SCOPE: &str = "doris:dq";
pub const DORIS_RECONCILE_SCOPE: &str = "doris:reconcile";
pub const DORIS_DDL_SCOPE: &str = "doris:ddl";
/// Cluster-wide scope held for the whole of a `DataInit` or `SwitchSource` job (snapshot read
/// plus raw/shadow dual apply), so a burst of them cannot multiply that load.
pub const DORIS_DATAINIT_SCOPE: &str = "doris:datainit";
/// Default cluster-wide cap on concurrent `DataInit` + `SwitchSource` jobs.
pub const DEFAULT_DATAINIT_CONCURRENCY: usize = 2;
/// Default cluster-wide concurrency cap for DQ, Reconcile, and DDL/Purge/Bootstrap jobs.
pub const DEFAULT_DORIS_JOB_CONCURRENCY: usize = 4;

/// Configuration for acquiring a distributed [`ConcurrencyLimiter`] slot.
#[derive(Clone)]
pub struct ClusterSlotConfig {
    pub limiter: Arc<dyn ConcurrencyLimiter>,
    pub owner: String,
    pub ttl: Duration,
}

/// Largest stored slot count [`resolve_scope_limit`] probes for.
pub const MAX_PROBED_SCOPE_LIMIT: usize = 1024;

/// Stored slot count per `(limiter, scope)` when it differs from this worker's configured one.
fn scope_limit_overrides() -> &'static std::sync::Mutex<HashMap<(usize, String), usize>> {
    static M: std::sync::OnceLock<std::sync::Mutex<HashMap<(usize, String), usize>>> =
        std::sync::OnceLock::new();
    M.get_or_init(Default::default)
}

fn limiter_key(cfg: &ClusterSlotConfig, scope: &str) -> (usize, String) {
    (
        Arc::as_ptr(&cfg.limiter) as *const () as usize,
        scope.to_string(),
    )
}

type ProbeLocks = std::sync::Mutex<HashMap<(usize, String), Arc<Mutex<()>>>>;

/// One async lock per `(limiter, scope)`: only one task probes for the stored count at a time.
fn scope_probe_lock(cfg: &ClusterSlotConfig, scope: &str) -> Arc<Mutex<()>> {
    static M: std::sync::OnceLock<ProbeLocks> = std::sync::OnceLock::new();
    let mut m = M
        .get_or_init(Default::default)
        .lock()
        .unwrap_or_else(|e| e.into_inner());
    Arc::clone(m.entry(limiter_key(cfg, scope)).or_default())
}

/// The slot count to ask for: the stored one learned after a mismatch, else `configured`.
fn effective_scope_limit(cfg: &ClusterSlotConfig, scope: &str, configured: usize) -> usize {
    let effective = scope_limit_overrides()
        .lock()
        .ok()
        .and_then(|m| m.get(&limiter_key(cfg, scope)).copied())
        .unwrap_or(configured);
    crate::metrics::set_cluster_slot_limit(scope, configured, effective);
    effective
}

/// The limiter refused `tried` (this worker's `configured` count, or a stored count learned
/// earlier that has changed since) because the scope holds another slot count. Find the stored
/// count (every limiter answers `Conflict` for any other count), remember it, warn, and return
/// it with the slot the matching probe may already have granted. Costs at most
/// [`MAX_PROBED_SCOPE_LIMIT`] limiter calls once per worker and scope, nearest counts first;
/// concurrent callers share one walk ([`scope_probe_lock`]).
async fn resolve_scope_limit(
    cfg: &ClusterSlotConfig,
    scope: &str,
    configured: usize,
    tried: usize,
    ttl: Duration,
) -> Result<(usize, Option<Lease>)> {
    // Single flight: a burst of tasks meeting the same mismatch waits for the first probe
    // walk and reuses its answer instead of walking the candidates once each.
    let lock = scope_probe_lock(cfg, scope);
    let _probing = lock.lock().await;
    if let Some(known) = scope_limit_overrides()
        .lock()
        .ok()
        .and_then(|m| m.get(&limiter_key(cfg, scope)).copied())
        && known != tried
    {
        return Ok((known, None));
    }
    let mut candidates: Vec<usize> = (1..=MAX_PROBED_SCOPE_LIMIT)
        .filter(|&n| n != tried)
        .collect();
    candidates.sort_by_key(|&n| (n.abs_diff(tried), n));
    for n in candidates {
        match cfg.limiter.acquire(scope, &cfg.owner, n, ttl).await {
            Ok(granted) => {
                tracing::warn!(
                    scope,
                    configured,
                    stored = n,
                    "concurrency scope was registered with another slot count; using the stored \
                     count (set the same limit on every worker)"
                );
                if let Ok(mut m) = scope_limit_overrides().lock() {
                    m.insert(limiter_key(cfg, scope), n);
                }
                crate::metrics::set_cluster_slot_limit(scope, configured, n);
                return Ok((n, granted));
            }
            Err(Error::Conflict) => {}
            Err(e) => return Err(e),
        }
    }
    Err(Error::InvalidInput(format!(
        "concurrency scope {scope} holds a slot count above {MAX_PROBED_SCOPE_LIMIT}"
    )))
}

/// Held distributed [`ConcurrencyLimiter`] slot with background lease renewal and release-on-drop.
pub struct ClusterSlotGuard {
    limiter: Arc<dyn ConcurrencyLimiter>,
    lease: Option<Lease>,
    renew_task: Option<tokio::task::JoinHandle<()>>,
}

impl ClusterSlotGuard {
    /// Acquire one slot on `scope` (bounded by `limit`), waiting with exponential backoff + jitter
    /// when all slots are occupied. Renews the lease every `ttl / 3` until dropped or released.
    pub async fn acquire(cfg: &ClusterSlotConfig, scope: &str, limit: usize) -> Result<Self> {
        let limit = limit.max(1);
        let ttl = cfg.ttl.max(Duration::from_millis(200));
        let mut backoff_ms: u64 = 50;
        let mut attempt: u64 = 0;
        let configured = limit;
        let mut limit = effective_scope_limit(cfg, scope, configured);
        let lease = loop {
            match cfg.limiter.acquire(scope, &cfg.owner, limit, ttl).await {
                Ok(Some(lease)) => break lease,
                Ok(None) => {}
                // The scope was registered with another slot count (a rolling config change,
                // or one worker configured differently): use the stored count, never fail.
                Err(Error::Conflict) => {
                    match resolve_scope_limit(cfg, scope, configured, limit, ttl).await? {
                        (_, Some(lease)) => break lease,
                        (stored, None) => limit = stored,
                    }
                }
                Err(e) => return Err(e),
            }
            attempt = attempt.saturating_add(1);
            // Deterministic lightweight jitter in [0.75, 1.25] of backoff_ms.
            let jitter_num = 75 + ((attempt.wrapping_mul(37)) % 51);
            let wait_ms = (backoff_ms * jitter_num / 100).max(10);
            tokio::time::sleep(Duration::from_millis(wait_ms)).await;
            backoff_ms = (backoff_ms.saturating_mul(2)).min(500);
        };

        let renew_limiter = Arc::clone(&cfg.limiter);
        let renew_lease = lease.clone();
        let renew_every = (ttl / 3).max(Duration::from_millis(50));
        let renew_task = tokio::spawn(async move {
            loop {
                tokio::time::sleep(renew_every).await;
                if renew_limiter.renew(&renew_lease, ttl).await.is_err() {
                    break;
                }
            }
        });

        Ok(Self {
            limiter: Arc::clone(&cfg.limiter),
            lease: Some(lease),
            renew_task: Some(renew_task),
        })
    }

    /// Whether the background renewal is still running (it stops after a failed renew, when
    /// the slot may already belong to someone else).
    pub fn is_renewing(&self) -> bool {
        self.renew_task.as_ref().is_some_and(|t| !t.is_finished())
    }

    /// Deterministically release the slot and stop its renewal task.
    pub async fn release(mut self) {
        if let Some(task) = self.renew_task.take() {
            task.abort();
        }
        if let Some(lease) = self.lease.take() {
            let _ = self.limiter.release(&lease).await;
        }
    }
}

impl Drop for ClusterSlotGuard {
    fn drop(&mut self) {
        if let Some(task) = self.renew_task.take() {
            task.abort();
        }
        if let Some(lease) = self.lease.take() {
            let limiter = Arc::clone(&self.limiter);
            if let Ok(handle) = tokio::runtime::Handle::try_current() {
                handle.spawn(async move {
                    let _ = limiter.release(&lease).await;
                });
            }
        }
    }
}

/// Held local + optional distributed `"oracle:{source}"` concurrency slot.
pub struct OracleSlotGuard {
    _local: OwnedSemaphorePermit,
    _cluster: Option<ClusterSlotGuard>,
}

impl OracleSlotGuard {
    pub async fn release(mut self) {
        if let Some(c) = self._cluster.take() {
            c.release().await;
        }
        drop(self._local);
    }
}

/// Adapts [`WorkerAlertRouter`] (which routes structured `dse-ops` alerts) to the engine's
/// [`dse_core::traits::Notifier`] trait expected by [`PipelineContext`].
///
/// Engine and pipeline code raise [`Notifier::alert`] with an [`EngineAlert`]; the code and
/// severity come from [`route_engine_alert`] (the runbook section 3 table), never from the
/// subject text. Identical alerts (same code, table and subject) within
/// [`BRIDGE_DEDUP_WINDOW`] are sent once.
#[derive(Clone)]
pub struct WorkerNotifierBridge {
    alerts: WorkerAlertRouter,
    recent: Arc<std::sync::Mutex<HashMap<String, std::time::Instant>>>,
}

/// Window in which the bridge sends an identical alert once (a retried job or a stream
/// that keeps failing the same way).
pub const BRIDGE_DEDUP_WINDOW: Duration = Duration::from_secs(300);
/// Dedup keys remembered by the bridge; expired keys are dropped first, then the oldest.
const BRIDGE_DEDUP_KEYS: usize = 1024;

/// `dse-ops` kind and severity of an engine alert, as documented in `docs/runbook.md`
/// section 3.
pub fn route_engine_alert(kind: EngineAlert) -> (AlertKind, AlertSeverity) {
    match kind {
        EngineAlert::DataMismatch => (AlertKind::DqDiff, AlertSeverity::Critical),
        EngineAlert::SuspectHole => (AlertKind::SuspectHole, AlertSeverity::Warning),
        EngineAlert::LagOverThreshold => (AlertKind::LagOverThreshold, AlertSeverity::Warning),
        EngineAlert::WriteGateDrainTimeout => {
            (AlertKind::WriteGateDrainTimeout, AlertSeverity::Critical)
        }
        EngineAlert::DorisOverload => (AlertKind::AimdFloorPause, AlertSeverity::Warning),
        EngineAlert::LeaseLost => (AlertKind::LeaseLost, AlertSeverity::Warning),
        EngineAlert::DataInitFailure => (AlertKind::DataInitFailure, AlertSeverity::Critical),
        EngineAlert::SwitchSourceDone => (AlertKind::SwitchSourceDone, AlertSeverity::Info),
        EngineAlert::StepFailed => (AlertKind::WorkItemFailed, AlertSeverity::Warning),
        EngineAlert::TimeCaptureRowsDeleted => {
            (AlertKind::TimeCaptureRowsDeleted, AlertSeverity::Critical)
        }
        EngineAlert::TimeCaptureClockStep => {
            (AlertKind::TimeCaptureClockStep, AlertSeverity::Critical)
        }
        EngineAlert::TimeCaptureSeqTie => (AlertKind::TimeCaptureSeqTie, AlertSeverity::Warning),
        EngineAlert::ReinitRequired => (AlertKind::TableReinitRequired, AlertSeverity::Critical),
        EngineAlert::KeyReconcileMassDelete => {
            (AlertKind::KeyReconcileMassDelete, AlertSeverity::Critical)
        }
    }
}

/// Kind and severity of a free-text alert. Only a subject that starts with exactly
/// `[DSE-nnn] ` names its code: an engine kind routes as [`route_engine_alert`], any other
/// catalogue code (for example `DSE-009`..`DSE-011`) at its catalogue default severity.
/// Anything else is `DSE-012` at `warning`, never guessed from words.
pub fn route_text_subject(subject: &str) -> (AlertKind, AlertSeverity) {
    if let Some(k) = EngineAlert::from_subject_prefix(subject) {
        return route_engine_alert(k);
    }
    match dse_core::alert::subject_code_prefix(subject).and_then(AlertKind::from_code) {
        Some(kind) => (kind, kind.default_severity()),
        None => (AlertKind::WorkItemFailed, AlertSeverity::Warning),
    }
}

impl WorkerNotifierBridge {
    pub fn new(alerts: WorkerAlertRouter) -> Self {
        Self {
            alerts,
            recent: Arc::default(),
        }
    }

    /// `true` when `key` was not sent within [`BRIDGE_DEDUP_WINDOW`] (and records it).
    fn first_in_window(&self, key: &str) -> bool {
        let now = std::time::Instant::now();
        let mut recent = self.recent.lock().unwrap_or_else(|e| e.into_inner());
        if recent
            .get(key)
            .is_some_and(|at| now.duration_since(*at) < BRIDGE_DEDUP_WINDOW)
        {
            return false;
        }
        if recent.len() >= BRIDGE_DEDUP_KEYS {
            recent.retain(|_, at| now.duration_since(*at) < BRIDGE_DEDUP_WINDOW);
            if recent.len() >= BRIDGE_DEDUP_KEYS
                && let Some(oldest) = recent
                    .iter()
                    .min_by_key(|(_, at)| **at)
                    .map(|(k, _)| k.clone())
            {
                recent.remove(&oldest);
            }
        }
        recent.insert(key.to_owned(), now);
        true
    }

    async fn emit_routed(
        &self,
        kind: AlertKind,
        severity: AlertSeverity,
        table: Option<&str>,
        subject: &str,
        message: &str,
    ) {
        let dedup_key = format!(
            "pipeline:{}:{}:{subject}",
            kind.code(),
            table.unwrap_or("-")
        );
        if !self.first_in_window(&dedup_key) {
            return;
        }
        let event = AlertEvent {
            code: kind.code().to_string(),
            kind: Some(kind),
            severity,
            subject: subject.to_string(),
            message: message.to_string(),
            table: table.map(str::to_owned),
            metadata: BTreeMap::new(),
            occurred_at: Utc::now(),
            dedup_key,
        };
        self.alerts.emit(&event).await;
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

    async fn alert(
        &self,
        kind: EngineAlert,
        table: &str,
        subject: &str,
        message: &str,
    ) -> Result<()> {
        let (kind, severity) = route_engine_alert(kind);
        self.emit_routed(kind, severity, Some(table), subject, message)
            .await;
        Ok(())
    }

    /// Free text: only a subject that starts with exactly `[DSE-0xx] ` names its code;
    /// anything else is reported as DSE-012 (warning) rather than guessed from words.
    async fn notify(&self, subject: &str, message: &str) -> Result<()> {
        if dse_core::alert::subject_code_prefix(subject).is_none() {
            tracing::warn!(subject, "unstructured alert without a [DSE-0xx] prefix");
        }
        let (kind, severity) = route_text_subject(subject);
        self.emit_routed(kind, severity, None, subject, message)
            .await;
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

/// [`Source`] wrapper that gates streaming reads with a shared per-worker Oracle semaphore
/// (and optional cluster-wide `"oracle:{source}"` [`ConcurrencyLimiter`]) so hundreds of
/// concurrent streaming tables cannot exhaust Oracle `processes` / `sessions`.
///
/// The permit is owned by this reader from the first `read()` of a split until EOF (`Ok(None)`),
/// error, or `Drop` (never released between batches while the underlying Oracle cursor stays open).
/// Field order ensures `inner` drops (closing the Oracle session) before permits are released.
struct BoundedSource {
    source_name: String,
    inner: Box<dyn Source>,
    permits: Arc<Semaphore>,
    cluster: Option<(ClusterSlotConfig, String, usize)>,
    active_permit: Option<OwnedSemaphorePermit>,
    active_cluster: Option<ClusterSlotGuard>,
}

impl BoundedSource {
    fn new(
        source_name: String,
        inner: Box<dyn Source>,
        permits: Arc<Semaphore>,
        cluster: Option<(ClusterSlotConfig, String, usize)>,
    ) -> Self {
        Self {
            source_name,
            inner,
            permits,
            cluster,
            active_permit: None,
            active_cluster: None,
        }
    }
}

#[async_trait]
impl Source for BoundedSource {
    fn capabilities(&self) -> SourceCapabilities {
        self.inner.capabilities()
    }

    async fn read(&mut self, split: &Split) -> Result<Option<RecordBatch>> {
        if self.active_permit.is_none() {
            let timer =
                dse_engine::timing::Timer::start(dse_engine::timing::Stage::OraclePermitWait);
            let permit = Arc::clone(&self.permits)
                .acquire_owned()
                .await
                .map_err(|_| Error::Backend("oracle concurrency semaphore closed".into()))?;
            let cluster_guard = match &self.cluster {
                Some((cfg, scope, limit)) => {
                    Some(ClusterSlotGuard::acquire(cfg, scope, *limit).await?)
                }
                None => None,
            };
            drop(timer);
            self.active_permit = Some(permit);
            self.active_cluster = cluster_guard;
        }
        let _timer = dse_engine::timing::Timer::start(dse_engine::timing::Stage::OracleRead);
        let result = self.inner.read(split).await;
        match &result {
            Ok(_) => crate::metrics::record_source_up(&self.source_name, true),
            Err(Error::Backend(_)) => crate::metrics::record_source_up(&self.source_name, false),
            Err(_) => {}
        }
        match &result {
            Ok(Some(_)) => {
                // Keep the permit held while the streaming cursor remains open for subsequent batches.
            }
            Ok(None) | Err(_) => {
                if let Some(c) = self.active_cluster.take() {
                    c.release().await;
                }
                self.active_permit = None;
            }
        }
        result
    }
}

/// [`EngineSource`] wrapper around [`OracleEngineSource`] enforcing a per-worker (and optional
/// cluster-wide `"oracle:{source}"`) cap on simultaneous Oracle operations across all tables.
#[derive(Clone)]
struct BoundedEngineSource {
    observed_max: Arc<std::sync::Mutex<HashMap<String, Option<u64>>>>,
    inner: OracleEngineSource,
    permits: Arc<Semaphore>,
    cluster: Option<(ClusterSlotConfig, String, usize)>,
}

impl BoundedEngineSource {
    fn new(
        inner: OracleEngineSource,
        permits: Arc<Semaphore>,
        cluster: Option<(ClusterSlotConfig, String, usize)>,
    ) -> Self {
        Self {
            inner,
            permits,
            cluster,
            observed_max: Arc::default(),
        }
    }

    fn evict_observed_max(&self, table: &str) -> bool {
        self.observed_max
            .lock()
            .map(|mut g| g.remove(table).is_some())
            .unwrap_or(false)
    }

    async fn acquire_slot(&self) -> Result<OracleSlotGuard> {
        let timer = dse_engine::timing::Timer::start(dse_engine::timing::Stage::OraclePermitWait);
        let local = Arc::clone(&self.permits)
            .acquire_owned()
            .await
            .map_err(|_| Error::Backend("oracle concurrency semaphore closed".into()))?;
        let cluster = match &self.cluster {
            Some((cfg, scope, limit)) => Some(ClusterSlotGuard::acquire(cfg, scope, *limit).await?),
            None => None,
        };
        drop(timer);
        Ok(OracleSlotGuard {
            _local: local,
            _cluster: cluster,
        })
    }

    fn record_source_health<T>(&self, res: &Result<T>) {
        match res {
            Ok(_) => crate::metrics::record_source_up(self.inner.source_name(), true),
            Err(Error::Backend(_)) => {
                crate::metrics::record_source_up(self.inner.source_name(), false)
            }
            Err(_) => {}
        }
    }
}

#[async_trait]
impl EngineSource for BoundedEngineSource {
    // The Oracle reader has an asynchronous producer that owns its connection until EOF.
    // Keep its permit across the entire split, including draining buffered batches, rather
    // than releasing it after each batch and queueing again merely to observe EOF.
    async fn read_split_all(&self, split: &Split) -> Result<Vec<RecordBatch>> {
        let slot = self.acquire_slot().await?;
        let _timer = dse_engine::timing::Timer::start(dse_engine::timing::Stage::OracleRead);
        let batches = self.inner.read_split_all(split).await;
        slot.release().await;
        self.record_source_health(&batches);
        let batches = batches?;
        crate::metrics::record_oracle_split(batches.iter().map(|b| b.num_rows() as u64).sum());
        Ok(batches)
    }

    fn source_name(&self) -> &str {
        self.inner.source_name()
    }

    fn open_reader(&self) -> Box<dyn Source> {
        Box::new(BoundedSource::new(
            self.inner.source_name().to_owned(),
            self.inner.open_reader(),
            Arc::clone(&self.permits),
            self.cluster.clone(),
        ))
    }

    async fn max_serial_id(&self, table: &str) -> Result<Option<u64>> {
        let slot = self.acquire_slot().await?;
        let _timer = dse_engine::timing::Timer::start(dse_engine::timing::Stage::OracleRead);
        let res = self.inner.max_serial_id(table).await;
        slot.release().await;
        self.record_source_health(&res);
        let max = res?;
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
        let slot = self.acquire_slot().await?;
        let _timer = dse_engine::timing::Timer::start(dse_engine::timing::Stage::OracleRead);
        let res = self
            .inner
            .binary_search_serial_by_time(table, target_time_ms)
            .await;
        slot.release().await;
        self.record_source_health(&res);
        res
    }

    async fn created_at_ms_at_or_after_serial(
        &self,
        table: &str,
        serial: u64,
    ) -> Result<Option<i64>> {
        let slot = self.acquire_slot().await?;
        let _timer = dse_engine::timing::Timer::start(dse_engine::timing::Stage::OracleRead);
        let res = self
            .inner
            .created_at_ms_at_or_after_serial(table, serial)
            .await;
        slot.release().await;
        self.record_source_health(&res);
        res
    }

    async fn max_watermark(&self, table: &str) -> Result<Option<i64>> {
        let slot = self.acquire_slot().await?;
        let _timer = dse_engine::timing::Timer::start(dse_engine::timing::Stage::OracleRead);
        let res = self.inner.max_watermark(table).await;
        slot.release().await;
        self.record_source_health(&res);
        res
    }

    fn gates_oracle_slots(&self) -> bool {
        // Every read takes the local permit and, when configured, the renewed cluster
        // `oracle:{source}` slot itself; readers must not take a second one.
        true
    }

    async fn split_cuts(&self, table: &str) -> Result<dse_engine::SplitCuts> {
        // Usually answered from the metadata cache the plan just filled; a miss reads the
        // dictionary, so it takes a slot like every other Oracle call.
        let slot = self.acquire_slot().await?;
        let res = self.inner.split_cuts(table).await;
        slot.release().await;
        res
    }

    async fn plan_snapshot_splits(
        &self,
        job_id: u64,
        table: &str,
        target_splits: usize,
    ) -> Result<Vec<Split>> {
        let slot = self.acquire_slot().await?;
        let _timer = dse_engine::timing::Timer::start(dse_engine::timing::Stage::OracleRead);
        let res = self
            .inner
            .plan_snapshot_splits(job_id, table, target_splits)
            .await;
        slot.release().await;
        self.record_source_health(&res);
        res
    }

    async fn reconcile_cdc_distinct_count(
        &self,
        table: &str,
        from_serial: u64,
        to_serial: u64,
    ) -> Result<u64> {
        let slot = self.acquire_slot().await?;
        let _timer = dse_engine::timing::Timer::start(dse_engine::timing::Stage::OracleRead);
        let res = self
            .inner
            .reconcile_cdc_distinct_count(table, from_serial, to_serial)
            .await;
        slot.release().await;
        self.record_source_health(&res);
        res
    }

    fn current_time_ms(&self) -> i64 {
        self.inner.current_time_ms()
    }

    fn supports_grouped_probe(&self) -> bool {
        self.inner.supports_grouped_probe()
    }

    // One grouped statement per chunk takes one Oracle slot, like any other source statement.
    async fn probe_changes(
        &self,
        tables: &[dse_engine::ProbeRequest],
    ) -> Result<std::collections::BTreeMap<String, dse_engine::ProbeMax>> {
        let slot = self.acquire_slot().await?;
        let _timer = dse_engine::timing::Timer::start(dse_engine::timing::Stage::OracleRead);
        let res = self.inner.probe_changes(tables).await;
        slot.release().await;
        self.record_source_health(&res);
        res
    }

    // Time-capture statements take an Oracle slot like every other source statement.
    async fn time_probe(&self, table: &str) -> Result<TimeProbe> {
        let slot = self.acquire_slot().await?;
        let _timer = dse_engine::timing::Timer::start(dse_engine::timing::Stage::OracleRead);
        let res = self.inner.time_probe(table).await;
        slot.release().await;
        self.record_source_health(&res);
        res
    }

    async fn read_time_range(&self, table: &str, lo: i64, hi: i64) -> Result<Vec<RecordBatch>> {
        let slot = self.acquire_slot().await?;
        let _timer = dse_engine::timing::Timer::start(dse_engine::timing::Stage::OracleRead);
        let res = self.inner.read_time_range(table, lo, hi).await;
        slot.release().await;
        self.record_source_health(&res);
        let batches = res?;
        crate::metrics::record_oracle_split(batches.iter().map(|b| b.num_rows() as u64).sum());
        Ok(batches)
    }

    async fn estimate_time_range(&self, table: &str, lo: i64, hi: i64, cap: u64) -> Result<u64> {
        let slot = self.acquire_slot().await?;
        let _timer = dse_engine::timing::Timer::start(dse_engine::timing::Stage::OracleRead);
        let res = self.inner.estimate_time_range(table, lo, hi, cap).await;
        slot.release().await;
        self.record_source_health(&res);
        res
    }

    async fn time_bucket_counts(
        &self,
        table: &str,
        lo: i64,
        hi: i64,
    ) -> Result<BTreeMap<i64, u64>> {
        let slot = self.acquire_slot().await?;
        let _timer = dse_engine::timing::Timer::start(dse_engine::timing::Stage::OracleRead);
        let res = self.inner.time_bucket_counts(table, lo, hi).await;
        slot.release().await;
        self.record_source_health(&res);
        res
    }

    async fn time_rowids(
        &self,
        table: &str,
        lo: i64,
        hi: i64,
        limit: usize,
    ) -> Result<TimeRowidPage> {
        let slot = self.acquire_slot().await?;
        let _timer = dse_engine::timing::Timer::start(dse_engine::timing::Stage::OracleRead);
        let res = self.inner.time_rowids(table, lo, hi, limit).await;
        slot.release().await;
        self.record_source_health(&res);
        res
    }

    async fn read_time_rowids(&self, table: &str, rowids: &[String]) -> Result<Vec<RecordBatch>> {
        let slot = self.acquire_slot().await?;
        let _timer = dse_engine::timing::Timer::start(dse_engine::timing::Stage::OracleRead);
        let res = self.inner.read_time_rowids(table, rowids).await;
        slot.release().await;
        self.record_source_health(&res);
        let batches = res?;
        crate::metrics::record_oracle_split(batches.iter().map(|b| b.num_rows() as u64).sum());
        Ok(batches)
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
    bucket_policy: BucketPolicy,
    replication_num: Option<u16>,
    sources: Arc<Mutex<HashMap<String, OracleEngineSource>>>,
    bounded_sources: Arc<Mutex<HashMap<String, BoundedEngineSource>>>,
    oracle_permits: Arc<Semaphore>,
    oracle_pool_limit: usize,
    cluster_slots: Option<ClusterSlotConfig>,
    doris_job_limit: usize,
    datainit_limit: usize,
    /// Identity of each table as last bootstrapped here ([`identity_fingerprint`]): a reload
    /// whose configured identity differs takes the full bootstrap (GA-C3: an approved
    /// `cdc_table`, `src_table`, `mode` or `source` change is picked up without a restart).
    loaded_identity: Arc<std::sync::Mutex<HashMap<String, String>>>,
    /// Source column type changes (bind family) of loaded tables: prepared, refused, and
    /// applied only at a safe point of the table (`dse_pipeline::schema_swap`).
    swap_gate: SchemaSwapGate,
}

/// The identity fields of `tbl` that decide what bootstrap registers (source, mode, tables,
/// key, column mapping, raw partition). The capture mode has its own check in the fast path.
fn identity_fingerprint(tbl: &dse_server::SyncTableConfig) -> String {
    serde_json::json!({
        "source": tbl.source,
        "mode": tbl.mode,
        "src_table": tbl.src_table,
        "cdc_table": tbl.cdc_table,
        "uk_cols": tbl.uk_cols,
        "seq_column": tbl.seq_column,
        "number_overrides": tbl.number_overrides,
        // The DataInit shadow layout is registered at bootstrap (review rv-main #3).
        "raw_partition": tbl.layout.raw_partition,
    })
    .to_string()
}

impl DynamicPipelineLoader {
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        config_repo: ConfigRepo,
        doris: Doris,
        secrets: Arc<dyn SecretProvider>,
        log_db: impl Into<String>,
        raw_db: impl Into<String>,
        raw_v_db: impl Into<String>,
        bucket_policy: BucketPolicy,
        replication_num: Option<u16>,
    ) -> Self {
        Self {
            config_repo,
            doris,
            secrets,
            log_db: log_db.into(),
            raw_db: raw_db.into(),
            raw_v_db: raw_v_db.into(),
            bucket_policy,
            replication_num,
            sources: Arc::new(Mutex::new(HashMap::new())),
            bounded_sources: Arc::new(Mutex::new(HashMap::new())),
            oracle_permits: Arc::new(Semaphore::new(32)),
            oracle_pool_limit: 32,
            cluster_slots: None,
            doris_job_limit: DEFAULT_DORIS_JOB_CONCURRENCY,
            loaded_identity: Arc::default(),
            swap_gate: SchemaSwapGate::default(),
            datainit_limit: DEFAULT_DATAINIT_CONCURRENCY,
        }
    }

    /// Cap simultaneous Oracle operations across all dynamically loaded tables in this worker.
    pub fn with_oracle_concurrency(mut self, max_concurrent: usize) -> Self {
        self.oracle_permits = Arc::new(Semaphore::new(max_concurrent.max(1)));
        self.oracle_pool_limit = max_concurrent.max(1);
        self
    }

    /// Attach a cluster-wide [`ConcurrencyLimiter`] to gate `"oracle:{source}"`,
    /// `"doris:ddl"`, and `"doris:reconcile"` scopes across workers.
    pub fn with_concurrency_limiter(
        mut self,
        limiter: Arc<dyn ConcurrencyLimiter>,
        owner: impl Into<String>,
        ttl: Duration,
    ) -> Self {
        self.cluster_slots = Some(ClusterSlotConfig {
            limiter,
            owner: owner.into(),
            ttl,
        });
        self
    }

    /// Override the cluster-wide concurrency cap for `doris:ddl` / `doris:reconcile` (default 4).
    pub fn with_doris_job_concurrency(mut self, limit: usize) -> Self {
        self.doris_job_limit = limit.max(1);
        self
    }

    /// Override the cluster-wide cap on concurrent `DataInit` + `SwitchSource` jobs (default 2).
    pub fn with_datainit_concurrency(mut self, limit: usize) -> Self {
        self.datainit_limit = limit.max(1);
        self
    }

    /// Acquire a cluster-wide `"doris:datainit"` slot (if a limiter is configured). Waits with
    /// backoff while the cap is full; the work item stays leased and renewed, never failed.
    pub async fn acquire_datainit_slot(&self) -> Result<Option<ClusterSlotGuard>> {
        match &self.cluster_slots {
            Some(cfg) => Ok(Some(
                ClusterSlotGuard::acquire(cfg, DORIS_DATAINIT_SCOPE, self.datainit_limit).await?,
            )),
            None => Ok(None),
        }
    }

    /// Acquire both the local worker Oracle semaphore permit and (if configured) a distributed
    /// `"oracle:{source_name}"` [`ConcurrencyLimiter`] slot.
    pub async fn acquire_oracle_slot(&self, source_name: &str) -> Result<OracleSlotGuard> {
        let local = Arc::clone(&self.oracle_permits)
            .acquire_owned()
            .await
            .map_err(|_| Error::Backend("oracle concurrency semaphore closed".into()))?;
        let cluster = match &self.cluster_slots {
            Some(cfg) => Some(
                ClusterSlotGuard::acquire(
                    cfg,
                    &format!("oracle:{source_name}"),
                    self.oracle_pool_limit,
                )
                .await?,
            ),
            None => None,
        };
        Ok(OracleSlotGuard {
            _local: local,
            _cluster: cluster,
        })
    }

    /// Acquire a cluster-wide `"doris:ddl"` slot (if a limiter is configured).
    pub async fn acquire_doris_ddl_slot(&self) -> Result<Option<ClusterSlotGuard>> {
        match &self.cluster_slots {
            Some(cfg) => Ok(Some(
                ClusterSlotGuard::acquire(cfg, DORIS_DDL_SCOPE, self.doris_job_limit).await?,
            )),
            None => Ok(None),
        }
    }

    /// Acquire a cluster-wide `"doris:reconcile"` slot (if a limiter is configured).
    pub async fn acquire_doris_reconcile_slot(&self) -> Result<Option<ClusterSlotGuard>> {
        match &self.cluster_slots {
            Some(cfg) => Ok(Some(
                ClusterSlotGuard::acquire(cfg, DORIS_RECONCILE_SCOPE, self.doris_job_limit).await?,
            )),
            None => Ok(None),
        }
    }

    /// What each loaded source knows (dictionary level, `LAST_ANALYZED`), from memory only; the
    /// rate-bounded publishing is in [`crate::source_health::SourceHealthPublisher`].
    pub async fn source_health_snapshots(
        &self,
        worker_id: &str,
    ) -> Vec<(String, dse_core::SourceHealth)> {
        let guard = self.sources.lock().await;
        guard
            .iter()
            .map(|(n, s)| (n.clone(), s.client().health_snapshot(worker_id)))
            .collect()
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
        let ora_source = OracleEngineSource::new(OracleClient::new(connector))
            .with_grouped_probe(src.change_probe);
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
            let cluster = self.cluster_slots.as_ref().map(|cfg| {
                (
                    cfg.clone(),
                    format!("oracle:{source_name}"),
                    self.oracle_pool_limit,
                )
            });
            let bounded =
                BoundedEngineSource::new(cached.clone(), Arc::clone(&self.oracle_permits), cluster);
            self.bounded_sources
                .lock()
                .await
                .insert(source_name.to_string(), bounded.clone());
            ctx.add_source(Arc::new(bounded))?;
        }
        Ok(cached)
    }

    /// Evict per-table cached state from `PipelineContext.tables`, `Bindings`, `Doris.gates`,
    /// all cached `OracleEngineSource.tables`, and `BoundedEngineSource.observed_max` when a
    /// stream is drained or handed off. Returns `false` (leaving all caches intact) if an active
    /// stream, one-shot job, or sink gate guard is still held for `table_name` in this process.
    pub async fn evict_table(&self, ctx: &PipelineContext, table_name: &str) -> bool {
        if self.swap_gate.has_active_jobs(table_name) || !self.swap_gate.is_idle(table_name) {
            return false;
        }
        if !ctx.remove_table(table_name).await.unwrap_or(false) {
            return false;
        }
        self.doris.set_log_group_commit_sync(table_name, false);
        {
            let sources = self.sources.lock().await;
            for src in sources.values() {
                src.unregister(table_name);
            }
        }
        {
            let bounded = self.bounded_sources.lock().await;
            for src in bounded.values() {
                src.evict_observed_max(table_name);
            }
        }
        true
    }

    /// Ensure `table_name` and its active source are loaded into `ctx`.
    /// Mirror `source_group` sources are deferred until `SwitchSource` runs
    /// (`include_mirrors = true`), avoiding `M×` Oracle dictionary introspections on startup.
    pub async fn ensure_table_loaded(&self, ctx: &PipelineContext, table_name: &str) -> Result<()> {
        self.ensure_table_loaded_with_mirrors(ctx, table_name, false)
            .await
    }

    pub async fn ensure_table_loaded_with_mirrors(
        &self,
        ctx: &PipelineContext,
        table_name: &str,
        include_mirrors: bool,
    ) -> Result<()> {
        let tbl = self
            .config_repo
            .get_table(table_name)
            .await?
            .ok_or_else(|| Error::InvalidInput(format!("unknown table '{table_name}'")))?
            .item;
        // GA-L1: `group_commit = "sync"` loads this table's log with group commit sync_mode
        // (no label, no 2PC); `off` keeps the labelled two-phase load. The config refuses
        // sync + 2PC, and a stored pair like that still loads with 2PC here. Re-applied on
        // every (re)load, so a config change takes effect at the next log write.
        let group_commit_sync = tbl.group_commit == "sync" && !tbl.two_phase_commit;
        self.doris
            .set_log_group_commit_sync(&tbl.name, group_commit_sync);
        ctx.set_log_group_commit_sync(&tbl.name, group_commit_sync);
        let primary_src = self
            .config_repo
            .get_source(&tbl.source)
            .await?
            .ok_or_else(|| Error::InvalidInput(format!("unknown source '{}'", tbl.source)))?
            .item;

        // Only introspect active failover source from checkpoint during normal startup;
        // defer full `source_group` mirror discovery until `SwitchSource` runs.
        let mut peer_sources: Vec<(String, Option<String>)> = Vec::new();
        if include_mirrors
            && let Some(ref grp) = primary_src.source_group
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
        let hole_suspect_after = primary_src.hole_suspect_after_secs.map(Duration::from_secs);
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

        let schema_options = tbl.schema_options();
        let fingerprint = identity_fingerprint(&tbl);
        let same_identity = {
            let mut loaded = self
                .loaded_identity
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            match loaded.get(table_name) {
                Some(f) => *f == fingerprint,
                None => {
                    // Registered by someone else (tests, older code path): take it as is.
                    if ctx.table(table_name).is_ok() {
                        loaded.insert(table_name.to_string(), fingerprint.clone());
                    }
                    true
                }
            }
        };
        // The identity fingerprint holds configuration only; an in-place column type DDL at
        // the source (VARCHAR2 <-> NVARCHAR2) changes no configuration. A bind family change
        // of a registered column is prepared and applied at a safe point without a
        // re-bootstrap (review rv-cursor3 M1); jobs are refused while it waits.
        if same_identity && ora_source.table(table_name).is_ok() {
            self.source_change_gate(ctx, &ora_source, table_name, &owner, &source_table, &tbl)
                .await?;
        }
        // A capture-mode change re-reads the queue table description (time capture has no
        // SERIAL_ID and needs the created-at index), and an identity change (approved
        // UpdateTableIdentity) a different table, source or key: both take the full bootstrap.
        if same_identity
            && let Ok(mut existing) = ctx.table(table_name)
            && existing.cdc_capture == tbl.cdc_capture
        {
            let mut changed = false;
            if existing.max_wait_ms != tbl.max_wait_ms {
                existing.max_wait_ms = tbl.max_wait_ms;
                changed = true;
            }
            // An approved change of the acknowledgement applies to the next BatchIncr round.
            if existing.accept_dst_fallback_risk != tbl.accept_dst_fallback_risk {
                existing.accept_dst_fallback_risk = tbl.accept_dst_fallback_risk;
                changed = true;
            }
            if existing.accept_late_commit_risk != tbl.accept_late_commit_risk {
                existing.accept_late_commit_risk = tbl.accept_late_commit_risk;
                changed = true;
            }
            if existing.tuning != tbl.tuning {
                existing.tuning = tbl.tuning.clone();
                ora_source.set_chunk_override(table_name, &tbl.tuning);
                for (mirror_ora, _) in &loaded_mirrors {
                    mirror_ora.set_chunk_override(table_name, &tbl.tuning);
                }
                changed = true;
            }
            if existing.hole_suspect_after != hole_suspect_after {
                existing.hole_suspect_after = hole_suspect_after;
                changed = true;
            }
            let cdc_arg = cdc_table.as_ref().map(|(t, c)| (t.as_str(), c.clone()));
            for (mirror_ora, mirror_owner) in &loaded_mirrors {
                let mname = dse_engine::EngineSource::source_name(mirror_ora).to_string();
                if mirror_ora.table(table_name).is_err()
                    || !existing.cdc_tables.contains_key(&mname)
                {
                    let slot = self.acquire_oracle_slot(&mname).await?;
                    // A time-capture table needs the mirror's queue table described in time
                    // mode too (no SERIAL_ID; created-at type and optional SCN).
                    let ms = match &cdc_arg {
                        Some((t, c)) if tbl.cdc_capture.mode == dse_core::CdcCaptureMode::Time => {
                            mirror_ora
                                .client()
                                .source_schema_time_cdc(
                                    mirror_owner,
                                    &source_table,
                                    t,
                                    dse_source_oracle::CdcTimeColumnNames {
                                        op_type: c.op_type.clone(),
                                        created_at: c.created_at.clone(),
                                        scn: tbl.cdc_capture.scn_column.clone(),
                                    },
                                    &schema_options,
                                )
                                .await
                        }
                        _ => {
                            mirror_ora
                                .client()
                                .source_schema(
                                    mirror_owner,
                                    &source_table,
                                    cdc_arg.clone(),
                                    &schema_options,
                                )
                                .await
                        }
                    };
                    slot.release().await;
                    let ms = ms.map_err(|error| {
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

        let spec = dse_server::table_spec_for_config(
            &tbl,
            DorisLocation {
                log_db: self.log_db.clone(),
                log_table: tbl.name.clone(),
                raw_db: self.raw_db.clone(),
                raw_table: tbl.name.clone(),
                raw_v_db: self.raw_v_db.clone(),
            },
            self.bucket_policy
                .options_for(&tbl.name, self.replication_num),
            hole_suspect_after,
        )?;
        let mirror_refs: Vec<(&OracleEngineSource, &str)> = loaded_mirrors
            .iter()
            .map(|(m, o)| (m, o.as_str()))
            .collect();
        let oracle_slot = self.acquire_oracle_slot(&tbl.source).await?;
        let ddl_slot = self.acquire_doris_ddl_slot().await?;
        let res = bootstrap_into(ctx, &ora_source, &mirror_refs, &self.doris, &spec).await;
        if let Some(s) = ddl_slot {
            s.release().await;
        }
        oracle_slot.release().await;
        let _report = res?;
        self.loaded_identity
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .insert(table_name.to_string(), fingerprint);
        // A bootstrap registered fresh metadata: no change is pending any more.
        self.swap_gate.clear(table_name);
        Ok(())
    }

    /// The per-table safe-point gate of source column type changes (jobs and streams hold
    /// its busy guards while they run).
    pub fn swap_gate(&self) -> &SchemaSwapGate {
        &self.swap_gate
    }

    /// Detect, prepare and (at a safe point) apply a bind family change of `table`'s
    /// registered source columns ([`check_source_change`]). Detection reads the cached table
    /// metadata (at most one dictionary read per table per `TABLE_META_TTL`); preparation
    /// reads fresh metadata at most once per `SCHEMA_PREPARE_MIN_INTERVAL` (transient read
    /// errors retry with backoff). Errs, refusing the job, while a change is refused (needs a
    /// re-bootstrap) or does not reach a safe point within `SCHEMA_SAFE_POINT_JOB_WAIT`: the
    /// job would otherwise bind split bounds by the old type.
    async fn source_change_gate(
        &self,
        ctx: &PipelineContext,
        source: &OracleEngineSource,
        table: &str,
        owner: &str,
        source_table: &str,
        tbl: &dse_server::SyncTableConfig,
    ) -> Result<()> {
        let probe = WorkerSourceChangeProbe {
            ctx,
            source,
            table,
            owner,
            source_table,
            options: tbl.schema_options(),
        };
        check_source_change(&self.swap_gate, table, &probe, &SafePointWait::default()).await
    }

    /// Apply `table`'s prepared change from its stream, whose job is stopped.
    async fn apply_source_change_from_stream(&self, table: &str) -> Result<bool> {
        let tbl = self
            .config_repo
            .get_table(table)
            .await?
            .ok_or_else(|| Error::InvalidInput(format!("unknown table '{table}'")))?
            .item;
        let source = self
            .sources
            .lock()
            .await
            .get(&tbl.source)
            .cloned()
            .ok_or_else(|| Error::InvalidInput(format!("source '{}' not loaded", tbl.source)))?;
        let watermark = source.table(table)?.watermark;
        Ok(matches!(
            self.swap_gate.try_apply(table, true, |schema| {
                source.register(table, schema, watermark);
            }),
            ApplyOutcome::Applied(_)
        ))
    }
}

/// The worker side of [`check_source_change`] for one table.
struct WorkerSourceChangeProbe<'a> {
    ctx: &'a PipelineContext,
    source: &'a OracleEngineSource,
    table: &'a str,
    owner: &'a str,
    source_table: &'a str,
    options: dse_source_oracle::SourceSchemaOptions,
}

#[async_trait]
impl SourceChangeProbe for WorkerSourceChangeProbe<'_> {
    fn registered(&self) -> Option<SourceSchema> {
        self.source.table(self.table).ok().map(|r| r.schema)
    }

    async fn cached_meta(&self) -> Result<dse_source_oracle::TableMeta> {
        self.source
            .client()
            .table_metadata(self.owner, self.source_table)
            .await
    }

    async fn fresh_meta(&self) -> Result<dse_source_oracle::TableMeta> {
        self.source
            .client()
            .table_metadata_fresh(self.owner, self.source_table)
            .await
    }

    fn schema_of(&self, meta: &dse_source_oracle::TableMeta) -> Result<SourceSchema> {
        SourceSchema::from_table_meta(
            meta,
            self.source.client().connector().timezone(),
            &self.options,
        )
    }

    fn apply(&self, schema: SourceSchema) {
        if let Ok(r) = self.source.table(self.table) {
            self.source.register(self.table, schema, r.watermark);
        }
    }

    async fn alert(&self, subject: &str, body: &str) {
        tracing::warn!(table = %self.table, "{body}");
        let _ = self
            .ctx
            .notifier
            .alert(EngineAlert::StepFailed, self.table, subject, body)
            .await;
    }
}

/// [`KeySide`] wrapper that holds an [`OracleSlotGuard`] and optional `"doris:reconcile"`
/// [`ClusterSlotGuard`] for the lifetime of a reconcile run.
struct GuardedKeySide {
    inner: Box<dyn KeySide>,
    _oracle_slot: OracleSlotGuard,
    _reconcile_slot: Option<ClusterSlotGuard>,
}

#[async_trait]
impl KeySide for GuardedKeySide {
    async fn digests(&self, probes: &[Probe]) -> Result<Vec<BucketDigest>> {
        self.inner.digests(probes).await
    }

    async fn keys(&self, ranges: &[SerialRange]) -> Result<Vec<Key>> {
        self.inner.keys(ranges).await
    }

    async fn keys_limited(
        &self,
        ranges: &[SerialRange],
        max_keys: Option<usize>,
    ) -> Result<(Vec<Key>, bool)> {
        self.inner.keys_limited(ranges, max_keys).await
    }

    fn max_probes_per_sql(&self) -> usize {
        self.inner.max_probes_per_sql()
    }

    fn max_ranges_per_sql(&self) -> usize {
        self.inner.max_ranges_per_sql()
    }
}

/// Capture configurations of the tables a worker streams, shared by all its streams so the
/// config watch costs O(workers) coordination reads per interval, not O(tables).
///
/// - At most once per `interval` (per worker) the cache reads the global `config_version`
///   (one read; progress keys never bump it, see [`dse_core::traits::bumps_config_version`]).
/// - Only when the version changed, or a stream asked about a table the cache has not loaded
///   yet, it re-reads the watched tables with batched `get_many` calls of at most
///   [`CAPTURE_CACHE_BATCH`] keys (one transaction or one bucketed IN query each).
/// - Every other `cdc_capture` call is answered from memory.
pub struct CaptureConfigCache {
    store: Arc<dyn ConfigStore>,
    interval: Duration,
    state: Mutex<CaptureCacheState>,
}

/// Keys per `get_many` when the cache reloads (matches the largest Doris IN bucket).
pub const CAPTURE_CACHE_BATCH: usize = 256;

#[derive(Default)]
struct CaptureCacheState {
    checked_at: Option<tokio::time::Instant>,
    version: Option<u64>,
    /// Tables some stream asked about; `None`: not loaded yet (or deleted).
    captures: BTreeMap<String, Option<dse_pipeline::WatchedConfig>>,
    /// A table was added since the last load.
    dirty: bool,
}

impl CaptureConfigCache {
    pub fn new(store: Arc<dyn ConfigStore>, interval: Duration) -> Self {
        Self {
            store,
            interval,
            state: Mutex::new(CaptureCacheState::default()),
        }
    }

    /// The configured capture of `table`, at most `interval` stale (`None`: not known yet).
    pub async fn cdc_capture(&self, table: &str) -> Result<Option<dse_core::CdcCaptureSpec>> {
        Ok(self.config(table).await?.map(|c| c.cdc_capture))
    }

    /// The configuration of `table` a stream follows (capture, tuning, suspect-hole threshold
    /// of its source), at most `interval` stale (`None`: not known yet).
    pub async fn config(&self, table: &str) -> Result<Option<dse_pipeline::WatchedConfig>> {
        let mut st = self.state.lock().await;
        if !st.captures.contains_key(table) {
            st.captures.insert(table.to_string(), None);
            st.dirty = true;
        }
        let due = st.checked_at.is_none_or(|t| t.elapsed() >= self.interval);
        if due {
            let version = self.store.config_version().await?;
            st.checked_at = Some(tokio::time::Instant::now());
            if st.version != Some(version) || st.dirty {
                self.reload(&mut st).await?;
                st.version = Some(version);
                st.dirty = false;
            }
        }
        Ok(st.captures.get(table).cloned().flatten())
    }

    async fn reload(&self, st: &mut CaptureCacheState) -> Result<()> {
        let names: Vec<String> = st.captures.keys().cloned().collect();
        let mut tables: BTreeMap<String, Option<dse_server::SyncTableConfig>> = BTreeMap::new();
        for chunk in names.chunks(CAPTURE_CACHE_BATCH) {
            let keys: Vec<String> = chunk
                .iter()
                .map(|n| dse_pipeline::control::sync_table_config_key(n))
                .collect();
            let entries = self.store.get_many(&keys).await?;
            for (name, entry) in chunk.iter().zip(entries) {
                let table = match entry {
                    Some(e) => Some(
                        serde_json::from_value::<dse_server::SyncTableConfig>(e.value)
                            .map_err(|e| Error::Backend(e.to_string()))?,
                    ),
                    None => None,
                };
                tables.insert(name.clone(), table);
            }
        }
        // The suspect-hole threshold lives on the source: one more batched read for the
        // distinct sources of all watched tables (a handful, not one per table).
        let mut sources: Vec<String> = tables
            .values()
            .flatten()
            .map(|t| t.source.clone())
            .collect();
        sources.sort();
        sources.dedup();
        let mut suspect: BTreeMap<String, Option<Duration>> = BTreeMap::new();
        for chunk in sources.chunks(CAPTURE_CACHE_BATCH) {
            let keys: Vec<String> = chunk.iter().map(|n| format!("source:{n}")).collect();
            for (n, e) in chunk.iter().zip(self.store.get_many(&keys).await?) {
                let secs = match e {
                    Some(e) => {
                        serde_json::from_value::<dse_server::SourceConfig>(e.value)
                            .map_err(|e| Error::Backend(e.to_string()))?
                            .hole_suspect_after_secs
                    }
                    None => None,
                };
                suspect.insert(n.clone(), secs.map(Duration::from_secs));
            }
        }
        for (name, table) in tables {
            let watched = table.map(|t| dse_pipeline::WatchedConfig {
                hole_suspect_after: suspect.get(&t.source).copied().flatten(),
                cdc_capture: t.cdc_capture,
                tuning: t.tuning,
                log_group_commit_sync: t.group_commit == "sync" && !t.two_phase_commit,
            });
            st.captures.insert(name, watched);
        }
        Ok(())
    }
}

/// [`dse_pipeline::TableConfigWatch`] over the config repository: a running stream compares
/// its capture configuration with the stored table (through the worker-wide
/// [`CaptureConfigCache`]) and reloads it through the loader (full bootstrap, preflight
/// included) when it changed.
#[derive(Clone)]
pub struct LoaderConfigWatch {
    loader: DynamicPipelineLoader,
    cache: Arc<CaptureConfigCache>,
}

impl LoaderConfigWatch {
    pub fn new(loader: DynamicPipelineLoader, interval: Duration) -> Self {
        let cache = Arc::new(CaptureConfigCache::new(
            loader.config_repo.raw_store_arc(),
            interval,
        ));
        Self { loader, cache }
    }
}

#[async_trait]
impl dse_pipeline::TableConfigWatch for LoaderConfigWatch {
    async fn cdc_capture(&self, table: &str) -> Result<Option<dse_core::CdcCaptureSpec>> {
        self.cache.cdc_capture(table).await
    }

    async fn config(&self, table: &str) -> Result<Option<dse_pipeline::WatchedConfig>> {
        self.cache.config(table).await
    }

    async fn reload(&self, ctx: &PipelineContext, table: &str) -> Result<()> {
        self.loader.ensure_table_loaded(ctx, table).await
    }

    async fn pending_source_change(&self, table: &str) -> Result<Option<Vec<String>>> {
        Ok(self.loader.swap_gate.pending_for_stream(table))
    }

    async fn apply_source_change(&self, _ctx: &PipelineContext, table: &str) -> Result<bool> {
        self.loader.apply_source_change_from_stream(table).await
    }
}

/// A time-mode reconcile side holding its admission slots for its lifetime.
struct GuardedTimeKeySide {
    inner: Box<dyn TimeKeySide>,
    _oracle_slot: OracleSlotGuard,
    _reconcile_slot: Option<ClusterSlotGuard>,
}

#[async_trait]
impl TimeKeySide for GuardedTimeKeySide {
    async fn bucket_counts(
        &self,
        range: TimeRange,
        bucket_secs: u64,
    ) -> Result<Vec<TimeBucketCount>> {
        self.inner.bucket_counts(range, bucket_secs).await
    }

    async fn rowids_limited(
        &self,
        range: TimeRange,
        max_rowids: usize,
    ) -> Result<(Vec<String>, bool)> {
        self.inner.rowids_limited(range, max_rowids).await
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
        self.sides_from(entry, epoch, dse_reconcile::LogDates::default())
            .await
    }

    async fn sides_from(
        &self,
        entry: &TableEntry,
        epoch: u32,
        log_dates: dse_reconcile::LogDates,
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
        let reconcile_slot = self.loader.acquire_doris_reconcile_slot().await?;
        let oracle_slot = self.loader.acquire_oracle_slot(&entry.source).await?;
        let oracle = OracleCdcSide::connect(source.client().connector(), &binding).await?;
        let log = DorisLogSide::new_from(self.doris.sql.clone(), &binding, log_dates)?;
        Ok((
            Box::new(GuardedKeySide {
                inner: Box::new(oracle),
                _oracle_slot: oracle_slot,
                _reconcile_slot: reconcile_slot,
            }),
            Box::new(log),
        ))
    }

    /// The Doris log only: the run that asks for it already holds the Doris reconcile slot
    /// through the Oracle side it got from `sides_from`.
    async fn log_side(
        &self,
        entry: &TableEntry,
        epoch: u32,
        log_dates: dse_reconcile::LogDates,
    ) -> Result<Box<dyn KeySide>> {
        let b = &entry.ddl.binding;
        let (owner, cdc, cols) = entry.cdc_tables.get(&entry.source).ok_or_else(|| {
            Error::InvalidInput(format!(
                "{} has no CDC table on {}",
                b.raw_table, entry.source
            ))
        })?;
        let binding = ReconcileBinding {
            oracle_owner: owner.clone(),
            oracle_cdc_table: cdc.clone(),
            cdc_columns: cols.clone(),
            doris_db: b.log_db.clone(),
            doris_log_table: b.log_table.clone(),
            meta_names: b.schema.meta.clone(),
            log_epoch: Some(i64::from(epoch)),
        };
        Ok(Box::new(DorisLogSide::new_from(
            self.doris.sql.clone(),
            &binding,
            log_dates,
        )?))
    }

    async fn time_sides(
        &self,
        entry: &TableEntry,
        epoch: u32,
    ) -> Result<(Box<dyn TimeKeySide>, Box<dyn TimeKeySide>)> {
        let source = self.loader.get_or_load_source(&entry.source).await?;
        let binding = dse_pipeline::context::time_reconcile_binding(&source, entry, epoch)?;
        let reconcile_slot = self.loader.acquire_doris_reconcile_slot().await?;
        let oracle_slot = self.loader.acquire_oracle_slot(&entry.source).await?;
        let oracle = OracleTimeCdcSide::connect(source.client().connector(), &binding).await?;
        let log = DorisTimeLogSide::new(self.doris.sql.clone(), &binding)?;
        Ok((
            Box::new(GuardedTimeKeySide {
                inner: Box::new(oracle),
                _oracle_slot: oracle_slot,
                _reconcile_slot: reconcile_slot,
            }),
            Box::new(log),
        ))
    }
}

/// Worker [`JobExecutor`] dispatching:
/// - `JobAction::Dq` and `JobAction::KeyReconcile` -> configured DQ executor (or `fallback`)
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
            | JobAction::RestoreBackup(_)
            | JobAction::AdjustCheckpoint(_)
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
                JobAction::Dq(_) | JobAction::KeyReconcile(_) => {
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
                    let mut busy = None;
                    if let Some(ref loader) = self.loader {
                        loader.ensure_table_loaded(&self.ctx, &spec.table).await?;
                        // A source column type change waits while the stream runs; the stream
                        // applies it itself at a safe point (stop, apply, restart).
                        busy = Some(loader.swap_gate().stream(&spec.table));
                    }
                    let outcome = run_job(&self.ctx, &spec, split.job_id).await;
                    drop(busy);
                    if let Some(ref loader) = self.loader {
                        loader.evict_table(&self.ctx, &spec.table).await;
                    }
                    let outcome = outcome?;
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
                    let mut slot = None;
                    let mut busy = None;
                    if let Some(ref loader) = self.loader {
                        slot = loader.acquire_datainit_slot().await?;
                        loader
                            .ensure_table_loaded_with_mirrors(&self.ctx, &spec.table, true)
                            .await?;
                        busy = Some(loader.swap_gate().job(&spec.table));
                        if let Some(ref target) = params.target_source {
                            loader.ensure_source_loaded(&self.ctx, target).await?;
                        }
                    }
                    let outcome = run_job(&self.ctx, &spec, split.job_id).await;
                    drop(busy);
                    if let Some(s) = slot {
                        s.release().await;
                    }
                    let outcome = outcome?;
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
                    let mut busy = None;
                    let ddl_slot = if let Some(ref loader) = self.loader {
                        loader.ensure_table_loaded(&self.ctx, &spec.table).await?;
                        busy = Some(loader.swap_gate().job(&spec.table));
                        loader.acquire_doris_ddl_slot().await?
                    } else {
                        None
                    };
                    let outcome = run_job(&self.ctx, &spec, split.job_id).await;
                    drop(busy);
                    if let Some(s) = ddl_slot {
                        s.release().await;
                    }
                    let outcome = outcome?;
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
                    let mut slot = None;
                    let mut busy = None;
                    if let Some(ref loader) = self.loader {
                        if matches!(spec.action, JobAction::DataInit(_)) {
                            slot = loader.acquire_datainit_slot().await?;
                        }
                        loader.ensure_table_loaded(&self.ctx, &spec.table).await?;
                        busy = Some(loader.swap_gate().job(&spec.table));
                    }
                    let outcome = run_job(&self.ctx, &spec, split.job_id).await;
                    drop(busy);
                    if let Some(s) = slot {
                        s.release().await;
                    }
                    let outcome = outcome?;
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
    use dse_pipeline::SyncMode;
    use dse_purge_doris::{DorisPurgeLayer, LayerPurgeBound, record_purge_bound};
    use dse_server::{LocalMetaRevisionStore, SyncTableConfig};
    use dse_source_oracle::SourceSchemaOptions;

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
            JobAction::RestoreBackup(Default::default()),
            JobAction::AdjustCheckpoint(dse_jobs::AdjustCheckpointParams {
                high_watermark: Some(100),
                ..Default::default()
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

    /// Review rv-main #3: a warm worker reuses a loaded table only while its fingerprint is
    /// unchanged, and only bootstrap registers the DataInit shadow layout, so the raw partition
    /// must be part of the fingerprint (the log retention days are not: nothing loaded uses
    /// them).
    #[test]
    fn identity_fingerprint_covers_the_raw_partition() {
        use dse_core::{PartitionGranularity, RawPartition};
        let base = SyncTableConfig {
            name: "lot_hist".into(),
            source: "ora_mfga".into(),
            mode: "cdc".into(),
            src_table: "MFG.LOT_HIST".into(),
            cdc_table: Some("MFG.LOT_HIST_CDC".into()),
            uk_cols: vec!["LOT_ID".into(), "TX_TIME".into()],
            seq_column: None,
            group_commit: "off".into(),
            two_phase_commit: false,
            paused: false,
            source_columns: vec![],
            meta_columns: MetaColumnNames::defaults(),
            meta_columns_version: 1,
            max_wait_ms: None,
            tuning: Default::default(),
            cdc_capture: Default::default(),
            accept_dst_fallback_risk: false,
            accept_tied_order_risk: false,
            accept_late_commit_risk: false,
            layout: Default::default(),
            number_overrides: Default::default(),
            key_reconcile: Default::default(),
        };
        let mut day = base.clone();
        day.layout.raw_partition = Some(RawPartition::new("TX_TIME", PartitionGranularity::Day));
        let mut month = day.clone();
        month.layout.raw_partition =
            Some(RawPartition::new("TX_TIME", PartitionGranularity::Month));
        let fps = [&base, &day, &month].map(identity_fingerprint);
        assert_ne!(fps[0], fps[1]);
        assert_ne!(fps[1], fps[2]);
        let mut retention = base.clone();
        retention.layout.log_retention_days = Some(30);
        assert_eq!(identity_fingerprint(&retention), fps[0]);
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
                max_wait_ms: None,
                tuning: Default::default(),
                cdc_capture: Default::default(),
                accept_dst_fallback_risk: false,
                accept_tied_order_risk: false,
                accept_late_commit_risk: false,
                layout: Default::default(),
                number_overrides: Default::default(),
                key_reconcile: Default::default(),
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

    // -----------------------------------------------------------------------
    // WP-05 Fast Tier 0 Guard Tests (counting fakes + Tokio virtual time)
    // -----------------------------------------------------------------------

    struct CountingMultiBatchSource {
        remaining: usize,
        session_open: bool,
        active: Arc<std::sync::atomic::AtomicUsize>,
        peak: Arc<std::sync::atomic::AtomicUsize>,
    }

    impl CountingMultiBatchSource {
        fn new(
            batches: usize,
            active: Arc<std::sync::atomic::AtomicUsize>,
            peak: Arc<std::sync::atomic::AtomicUsize>,
        ) -> Self {
            Self {
                remaining: batches,
                session_open: false,
                active,
                peak,
            }
        }

        fn close_session(&mut self) {
            if self.session_open {
                self.session_open = false;
                self.active
                    .fetch_sub(1, std::sync::atomic::Ordering::SeqCst);
            }
        }
    }

    impl Drop for CountingMultiBatchSource {
        fn drop(&mut self) {
            self.close_session();
        }
    }

    #[async_trait]
    impl Source for CountingMultiBatchSource {
        fn capabilities(&self) -> SourceCapabilities {
            SourceCapabilities::default()
        }

        async fn read(&mut self, _split: &Split) -> Result<Option<RecordBatch>> {
            if !self.session_open {
                self.session_open = true;
                let cur = self
                    .active
                    .fetch_add(1, std::sync::atomic::Ordering::SeqCst)
                    + 1;
                self.peak
                    .fetch_max(cur, std::sync::atomic::Ordering::SeqCst);
            }
            if self.remaining == 0 {
                self.close_session();
                return Ok(None);
            }
            self.remaining -= 1;
            let meta = dse_source_oracle::TableMeta {
                owner: "MFG".into(),
                table_name: "T".into(),
                is_view: false,
                is_iot: false,
                partitioned: false,
                columns: Vec::new(),
                primary_key: Vec::new(),
                unique_keys: Vec::new(),
                indexes: Vec::new(),
                partitions: Vec::new(),
                stats: Default::default(),
            };
            let batch = RecordBatch::new_empty(meta.arrow_schema().unwrap());
            Ok(Some(batch))
        }
    }

    #[tokio::test(start_paused = true)]
    async fn unified_oracle_pool_and_bounded_source_cap_sessions() {
        use std::sync::atomic::{AtomicUsize, Ordering};

        const CAP: usize = 4;
        let local = Arc::new(Local::default());
        let permits = Arc::new(Semaphore::new(CAP));
        let cluster_cfg = ClusterSlotConfig {
            limiter: Arc::clone(&local) as _,
            owner: "worker-1".into(),
            ttl: Duration::from_secs(10),
        };
        let active = Arc::new(AtomicUsize::new(0));
        let peak = Arc::new(AtomicUsize::new(0));

        // 20 DataInit-like multi-batch splits that pause mid-stream between batch 1 and batch 2.
        // BoundedSource must retain its permit while the streaming cursor stays open!
        let mut join = tokio::task::JoinSet::new();
        for id in 0..20u64 {
            let permits = Arc::clone(&permits);
            let cluster = Some((cluster_cfg.clone(), "oracle:MFGA".to_string(), CAP));
            let active = Arc::clone(&active);
            let peak = Arc::clone(&peak);
            join.spawn(async move {
                let mut src = BoundedSource::new(
                    "MFGA".to_string(),
                    Box::new(CountingMultiBatchSource::new(3, active, peak)),
                    permits,
                    cluster,
                );
                let split = Split {
                    id,
                    job_id: id,
                    table: format!("mfg__t_{id:02}"),
                    partition: None,
                    payload: dse_core::SplitPayload::Serial {
                        lower: Some(1),
                        upper: Some(10),
                    },
                    estimated_rows: Some(3),
                };
                // Batch 1 opens the session; pause before reading remaining batches.
                assert!(src.read(&split).await.unwrap().is_some());
                tokio::time::sleep(Duration::from_millis(40)).await;
                while src.read(&split).await.unwrap().is_some() {
                    tokio::time::sleep(Duration::from_millis(10)).await;
                }
            });
        }

        // Simultaneously run 50 CDC + 4 DQ + 4 Reconcile Oracle operations sharing the same cap.
        let repo = ConfigRepo::new(Arc::clone(&local) as _);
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
        let loader = DynamicPipelineLoader::new(
            repo.clone(),
            doris,
            Arc::new(dse_ops::EnvSecretProvider::new()),
            "log",
            "raw",
            "raw_v",
            BucketPolicy::default(),
            None,
        )
        .with_oracle_concurrency(CAP)
        .with_concurrency_limiter(
            Arc::clone(&local) as _,
            "worker-1",
            Duration::from_secs(10),
        );
        // Point loader's local semaphore to the same shared semaphore so DataInit + CDC + DQ +
        // Reconcile contend on the exact same cap.
        let mut loader = loader;
        loader.oracle_permits = Arc::clone(&permits);

        for _ in 0..(50 + 4 + 4) {
            let loader = loader.clone();
            let active = Arc::clone(&active);
            let peak = Arc::clone(&peak);
            join.spawn(async move {
                let slot = loader.acquire_oracle_slot("MFGA").await.unwrap();
                let cur = active.fetch_add(1, Ordering::SeqCst) + 1;
                peak.fetch_max(cur, Ordering::SeqCst);
                tokio::time::sleep(Duration::from_millis(20)).await;
                active.fetch_sub(1, Ordering::SeqCst);
                slot.release().await;
            });
        }

        while let Some(res) = join.join_next().await {
            res.unwrap();
        }
        assert_eq!(active.load(Ordering::SeqCst), 0);
        assert!(
            peak.load(Ordering::SeqCst) <= CAP,
            "peak active Oracle sessions {} exceeded cap {CAP}",
            peak.load(Ordering::SeqCst)
        );
    }

    /// The snapshot carries the dictionary level a source resolved (memory only, no Oracle).
    #[tokio::test]
    async fn snapshots_source_health_from_memory() {
        use dse_source_oracle::{DictLevel, DictView};
        let local = Arc::new(Local::default());
        let repo = ConfigRepo::new(Arc::clone(&local) as _);
        let secrets: Arc<dyn SecretProvider> = Arc::new(dse_ops::EnvSecretProvider::new());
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
        let loader = DynamicPipelineLoader::new(
            repo,
            doris,
            Arc::clone(&secrets),
            "log",
            "raw",
            "raw_v",
            BucketPolicy::default(),
            None,
        );
        let mk = |name: &str| {
            OracleEngineSource::new(OracleClient::new(
                OracleConnector::new(
                    OracleConfig::new(name, "127.0.0.1:1521/X", "U", "env:P", "UTC"),
                    Arc::clone(&secrets),
                )
                .unwrap(),
            ))
        };
        let known = mk("MFGA");
        known
            .client()
            .dict_resolver()
            .insert_cached(DictView::Tables, DictLevel::All);
        loader.sources.lock().await.insert("MFGA".into(), known);
        loader
            .sources
            .lock()
            .await
            .insert("MFGB".into(), mk("MFGB"));

        let snaps = loader.source_health_snapshots("w1").await;
        let with_level: Vec<_> = snaps
            .iter()
            .filter(|(_, h)| h.dict_level.is_some())
            .collect();
        assert_eq!(
            with_level.len(),
            1,
            "only the source that read the dictionary has a level"
        );
        assert_eq!(with_level[0].0, "MFGA");
        assert_eq!(with_level[0].1.dict_level.as_deref(), Some("ALL"));
        assert_eq!(with_level[0].1.worker_id, "w1");
        let _ = local;
    }

    #[tokio::test]
    async fn stream_handoff_evicts_table_caches() {
        let local = Arc::new(Local::default());
        let repo = ConfigRepo::new(Arc::clone(&local) as _);
        let secrets: Arc<dyn SecretProvider> = Arc::new(dse_ops::EnvSecretProvider::new());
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
        let (sinks, bindings) =
            Sinks::doris(doris.clone(), "worker-1", Duration::from_secs(60), None).unwrap();
        let stores = WorkerStores::from_local(Arc::clone(&local));
        let alerts = WorkerAlertRouter::new(repo.clone(), vec![], Arc::clone(&secrets));
        let ctx = build_pipeline_context(
            "worker-1",
            &stores,
            Arc::clone(&secrets),
            alerts,
            sinks,
            PipelineSettings::default(),
            None,
        );
        let loader = DynamicPipelineLoader::new(
            repo.clone(),
            doris.clone(),
            Arc::clone(&secrets),
            "log",
            "raw",
            "raw_v",
            BucketPolicy::default(),
            None,
        );

        // Register a source and table across all 5 caches.
        let ora_cfg = OracleConfig::new("MFGA", "127.0.0.1:1521/FREEPDB1", "U", "env:P", "UTC");
        let ora_src = OracleEngineSource::new(OracleClient::new(
            OracleConnector::new(ora_cfg, Arc::clone(&secrets)).unwrap(),
        ));
        let bounded =
            BoundedEngineSource::new(ora_src.clone(), Arc::clone(&loader.oracle_permits), None);
        bounded
            .observed_max
            .lock()
            .unwrap()
            .insert("mfg__lot_hist".into(), Some(42));
        loader
            .sources
            .lock()
            .await
            .insert("MFGA".into(), ora_src.clone());
        loader
            .bounded_sources
            .lock()
            .await
            .insert("MFGA".into(), bounded.clone());

        let table_meta = dse_source_oracle::TableMeta {
            owner: "MFG".into(),
            table_name: "LOT_HIST".into(),
            is_view: false,
            is_iot: false,
            partitioned: false,
            columns: vec![dse_source_oracle::metadata::ColumnMeta {
                name: "ID".into(),
                column_id: 1,
                oracle_type: dse_source_oracle::types::OracleColumnType::Number {
                    precision: Some(18),
                    scale: Some(0),
                },
                nullable: false,
            }],
            primary_key: vec!["ID".into()],
            unique_keys: Vec::new(),
            indexes: Vec::new(),
            partitions: Vec::new(),
            stats: Default::default(),
        };
        let src_schema = dse_source_oracle::SourceSchema::from_table_meta(
            &table_meta,
            ora_src.client().connector().timezone(),
            &SourceSchemaOptions::default(),
        )
        .unwrap();
        let schema = Arc::new(
            dse_pipeline::schema::engine_schema(
                &src_schema,
                "mfg__lot_hist",
                MetaColumnNames::defaults(),
                None,
            )
            .unwrap(),
        );
        let ddl = dse_pipeline::schema::table_ddl(
            &src_schema,
            Arc::clone(&schema),
            &DorisLocation {
                log_db: "log".into(),
                log_table: "mfg__lot_hist".into(),
                raw_db: "raw".into(),
                raw_table: "mfg__lot_hist".into(),
                raw_v_db: "raw_v".into(),
            },
            dse_sink_doris::ddl::DdlOptions::default(),
        );
        ctx.put_table(TableEntry {
            ddl,
            source: "MFGA".into(),
            mode: SyncMode::Cdc,
            cdc_tables: HashMap::new(),
            meta_version: Some(1),
            epoch_start_serial: None,
            max_wait_ms: None,
            hole_suspect_after: None,
            tuning: Default::default(),
            cdc_capture: Default::default(),
            accept_dst_fallback_risk: false,
            accept_late_commit_risk: false,
            watermark_indexed: None,
        })
        .unwrap();
        ora_src.register("mfg__lot_hist", src_schema, None);
        // Populate Doris.gates for log and raw, keeping a swap drain guard held on `raw`.
        let _g1 = doris.drain_table("log", "mfg__lot_hist").await;
        drop(_g1);
        let held_raw_guard = doris.drain_table("raw", "mfg__lot_hist").await;
        assert_eq!(doris.cached_gate_count().await, 2);
        assert_eq!(bindings.len(), 1);

        // While a guard is held (e.g. swap drain), eviction must refuse and keep all caches
        // intact so no fresh duplicate gate can be created and break local exclusivity.
        assert!(
            !loader.evict_table(&ctx, "mfg__lot_hist").await,
            "evict_table must not evict while a gate guard is held"
        );
        assert_eq!(doris.cached_gate_count().await, 2);
        assert!(ctx.table("mfg__lot_hist").is_ok());
        assert!(bindings.get("mfg__lot_hist").is_ok());
        assert!(ora_src.table("mfg__lot_hist").is_ok());
        assert!(
            bounded
                .observed_max
                .lock()
                .unwrap()
                .contains_key("mfg__lot_hist")
        );
        // Local exclusivity: a second drain_table on the same table must still block behind
        // `held_raw_guard` (not acquire a brand-new gate!).
        assert!(
            tokio::time::timeout(
                Duration::from_millis(20),
                doris.drain_table("raw", "mfg__lot_hist"),
            )
            .await
            .is_err(),
            "second drain_table must block behind held_raw_guard"
        );

        // Once the guard is released, eviction cleanly removes all 5 caches.
        drop(held_raw_guard);
        assert!(loader.evict_table(&ctx, "mfg__lot_hist").await);
        assert!(ctx.table("mfg__lot_hist").is_err());
        assert!(bindings.get("mfg__lot_hist").is_err());
        assert_eq!(doris.cached_gate_count().await, 0);
        assert!(ora_src.table("mfg__lot_hist").is_err());
        assert!(
            !bounded
                .observed_max
                .lock()
                .unwrap()
                .contains_key("mfg__lot_hist")
        );
    }

    /// Audit #4 H7: when a CdcStream finishes and triggers `evict_table`, an active one-shot
    /// job holding a `SchemaSwapGate::job` guard must keep the table's context, sink binding,
    /// and Oracle registrations intact until the job guard drops.
    #[tokio::test]
    async fn evict_table_preserves_registrations_while_one_shot_job_guard_is_held() {
        let local = Arc::new(Local::default());
        let repo = ConfigRepo::new(Arc::clone(&local) as _);
        let secrets: Arc<dyn SecretProvider> = Arc::new(dse_ops::EnvSecretProvider::new());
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
        let (sinks, bindings) =
            Sinks::doris(doris.clone(), "worker-h7", Duration::from_secs(60), None).unwrap();
        let stores = WorkerStores::from_local(Arc::clone(&local));
        let alerts = WorkerAlertRouter::new(repo.clone(), vec![], Arc::clone(&secrets));
        let ctx = build_pipeline_context(
            "worker-h7",
            &stores,
            Arc::clone(&secrets),
            alerts,
            sinks,
            PipelineSettings::default(),
            None,
        );
        let loader = DynamicPipelineLoader::new(
            repo.clone(),
            doris.clone(),
            Arc::clone(&secrets),
            "log",
            "raw",
            "raw_v",
            BucketPolicy::default(),
            None,
        );

        let ora_cfg = OracleConfig::new("MFGA", "127.0.0.1:1521/FREEPDB1", "U", "env:P", "UTC");
        let ora_src = OracleEngineSource::new(OracleClient::new(
            OracleConnector::new(ora_cfg, Arc::clone(&secrets)).unwrap(),
        ));
        let bounded =
            BoundedEngineSource::new(ora_src.clone(), Arc::clone(&loader.oracle_permits), None);
        bounded
            .observed_max
            .lock()
            .unwrap()
            .insert("mfg__lot_hist".into(), Some(99));
        loader
            .sources
            .lock()
            .await
            .insert("MFGA".into(), ora_src.clone());
        loader
            .bounded_sources
            .lock()
            .await
            .insert("MFGA".into(), bounded.clone());

        let table_meta = dse_source_oracle::TableMeta {
            owner: "MFG".into(),
            table_name: "LOT_HIST".into(),
            is_view: false,
            is_iot: false,
            partitioned: false,
            columns: vec![dse_source_oracle::metadata::ColumnMeta {
                name: "ID".into(),
                column_id: 1,
                oracle_type: dse_source_oracle::types::OracleColumnType::Number {
                    precision: Some(18),
                    scale: Some(0),
                },
                nullable: false,
            }],
            primary_key: vec!["ID".into()],
            unique_keys: Vec::new(),
            indexes: Vec::new(),
            partitions: Vec::new(),
            stats: Default::default(),
        };
        let src_schema = dse_source_oracle::SourceSchema::from_table_meta(
            &table_meta,
            ora_src.client().connector().timezone(),
            &SourceSchemaOptions::default(),
        )
        .unwrap();
        let schema = Arc::new(
            dse_pipeline::schema::engine_schema(
                &src_schema,
                "mfg__lot_hist",
                MetaColumnNames::defaults(),
                None,
            )
            .unwrap(),
        );
        let ddl = dse_pipeline::schema::table_ddl(
            &src_schema,
            Arc::clone(&schema),
            &DorisLocation {
                log_db: "log".into(),
                log_table: "mfg__lot_hist".into(),
                raw_db: "raw".into(),
                raw_table: "mfg__lot_hist".into(),
                raw_v_db: "raw_v".into(),
            },
            dse_sink_doris::ddl::DdlOptions::default(),
        );
        bindings.insert(ddl.binding.clone()).unwrap();
        ctx.put_table(TableEntry {
            ddl,
            source: "MFGA".into(),
            mode: SyncMode::Cdc,
            cdc_tables: HashMap::new(),
            meta_version: Some(1),
            epoch_start_serial: None,
            max_wait_ms: None,
            hole_suspect_after: None,
            tuning: Default::default(),
            cdc_capture: Default::default(),
            accept_dst_fallback_risk: false,
            accept_late_commit_risk: false,
            watermark_indexed: None,
        })
        .unwrap();
        ora_src.register("mfg__lot_hist", src_schema, None);

        // Simulate a stream and a one-shot job (e.g. DataInit/Replay) overlapping on the table.
        let stream_guard = loader.swap_gate().stream("mfg__lot_hist");
        let job_guard = loader.swap_gate().job("mfg__lot_hist");

        // Stream exits and triggers eviction while the one-shot job still holds its guard.
        drop(stream_guard);
        assert!(loader.swap_gate().has_active_jobs("mfg__lot_hist"));
        assert!(!loader.swap_gate().is_idle("mfg__lot_hist"));
        assert!(
            !loader.evict_table(&ctx, "mfg__lot_hist").await,
            "evict_table must not evict while a one-shot job guard is held"
        );
        assert!(ctx.table("mfg__lot_hist").is_ok());
        assert!(bindings.get("mfg__lot_hist").is_ok());
        assert!(ora_src.table("mfg__lot_hist").is_ok());
        assert!(
            bounded
                .observed_max
                .lock()
                .unwrap()
                .contains_key("mfg__lot_hist")
        );

        // Once the one-shot job guard drops, eviction succeeds cleanly.
        drop(job_guard);
        assert!(!loader.swap_gate().has_active_jobs("mfg__lot_hist"));
        assert!(loader.swap_gate().is_idle("mfg__lot_hist"));
        assert!(loader.evict_table(&ctx, "mfg__lot_hist").await);
        assert!(ctx.table("mfg__lot_hist").is_err());
        assert!(bindings.get("mfg__lot_hist").is_err());
        assert!(ora_src.table("mfg__lot_hist").is_err());
        assert!(
            !bounded
                .observed_max
                .lock()
                .unwrap()
                .contains_key("mfg__lot_hist")
        );
    }

    #[tokio::test(start_paused = true)]
    async fn midnight_purge_and_dq_burst_respects_cluster_caps() {
        use std::sync::atomic::{AtomicUsize, Ordering};

        let local = Arc::new(Local::default());
        let cfg = ClusterSlotConfig {
            limiter: Arc::clone(&local) as _,
            owner: "worker-1".into(),
            ttl: Duration::from_secs(10),
        };
        let purge_active = Arc::new(AtomicUsize::new(0));
        let purge_peak = Arc::new(AtomicUsize::new(0));
        let dq_active = Arc::new(AtomicUsize::new(0));
        let dq_peak = Arc::new(AtomicUsize::new(0));

        // 200 simultaneous Purge (`doris:ddl`) + 200 simultaneous DQ (`doris:dq`) jobs.
        let mut join = tokio::task::JoinSet::new();
        for _ in 0..200 {
            let cfg = cfg.clone();
            let active = Arc::clone(&purge_active);
            let peak = Arc::clone(&purge_peak);
            join.spawn(async move {
                let slot =
                    ClusterSlotGuard::acquire(&cfg, DORIS_DDL_SCOPE, DEFAULT_DORIS_JOB_CONCURRENCY)
                        .await
                        .unwrap();
                let cur = active.fetch_add(1, Ordering::SeqCst) + 1;
                peak.fetch_max(cur, Ordering::SeqCst);
                tokio::time::sleep(Duration::from_millis(50)).await;
                active.fetch_sub(1, Ordering::SeqCst);
                slot.release().await;
            });
        }
        for _ in 0..200 {
            let cfg = cfg.clone();
            let active = Arc::clone(&dq_active);
            let peak = Arc::clone(&dq_peak);
            join.spawn(async move {
                let slot =
                    ClusterSlotGuard::acquire(&cfg, DORIS_DQ_SCOPE, DEFAULT_DORIS_JOB_CONCURRENCY)
                        .await
                        .unwrap();
                let cur = active.fetch_add(1, Ordering::SeqCst) + 1;
                peak.fetch_max(cur, Ordering::SeqCst);
                tokio::time::sleep(Duration::from_millis(50)).await;
                active.fetch_sub(1, Ordering::SeqCst);
                slot.release().await;
            });
        }

        while let Some(res) = join.join_next().await {
            res.unwrap();
        }
        assert_eq!(purge_active.load(Ordering::SeqCst), 0);
        assert_eq!(dq_active.load(Ordering::SeqCst), 0);
        assert!(
            purge_peak.load(Ordering::SeqCst) <= DEFAULT_DORIS_JOB_CONCURRENCY,
            "purge peak {} exceeded {DEFAULT_DORIS_JOB_CONCURRENCY}",
            purge_peak.load(Ordering::SeqCst)
        );
        assert!(
            dq_peak.load(Ordering::SeqCst) <= DEFAULT_DORIS_JOB_CONCURRENCY,
            "dq peak {} exceeded {DEFAULT_DORIS_JOB_CONCURRENCY}",
            dq_peak.load(Ordering::SeqCst)
        );
    }

    /// GL-02: 20 DataInit/SwitchSource jobs arriving at once on two workers run at most
    /// `DEFAULT_DATAINIT_CONCURRENCY` (2) at a time cluster-wide; the rest wait for a slot
    /// (their work items stay leased and renewed) and all of them finish, none fails.
    #[tokio::test(start_paused = true)]
    async fn datainit_burst_respects_cluster_cap() {
        use std::sync::atomic::{AtomicUsize, Ordering};

        let local = Arc::new(Local::default());
        let loader_on = |local: &Arc<Local>, owner: &str| {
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
            DynamicPipelineLoader::new(
                ConfigRepo::new(Arc::clone(local) as _),
                doris,
                Arc::new(dse_ops::EnvSecretProvider::new()),
                "log",
                "raw",
                "raw_v",
                BucketPolicy::default(),
                None,
            )
            .with_concurrency_limiter(
                Arc::clone(local) as _,
                owner,
                Duration::from_secs(10),
            )
        };
        let workers = [loader_on(&local, "worker-1"), loader_on(&local, "worker-2")];
        let active = Arc::new(AtomicUsize::new(0));
        let peak = Arc::new(AtomicUsize::new(0));
        let done = Arc::new(AtomicUsize::new(0));
        let mut join = tokio::task::JoinSet::new();
        for i in 0..20 {
            let loader = workers[i % 2].clone();
            let (active, peak, done) = (Arc::clone(&active), Arc::clone(&peak), Arc::clone(&done));
            join.spawn(async move {
                let slot = loader.acquire_datainit_slot().await.unwrap().unwrap();
                let cur = active.fetch_add(1, Ordering::SeqCst) + 1;
                peak.fetch_max(cur, Ordering::SeqCst);
                tokio::time::sleep(Duration::from_millis(200)).await;
                active.fetch_sub(1, Ordering::SeqCst);
                slot.release().await;
                done.fetch_add(1, Ordering::SeqCst);
            });
        }
        while let Some(res) = join.join_next().await {
            res.unwrap();
        }
        assert_eq!(done.load(Ordering::SeqCst), 20);
        assert_eq!(peak.load(Ordering::SeqCst), DEFAULT_DATAINIT_CONCURRENCY);

        // Configurable: a cap of 3 admits exactly 3 at once. (A fresh store: a live scope
        // rejects a different limit, since every worker must use the same value.)
        let wide = loader_on(&Arc::new(Local::default()), "worker-1").with_datainit_concurrency(3);
        let mut held = Vec::new();
        for _ in 0..3 {
            held.push(wide.acquire_datainit_slot().await.unwrap().unwrap());
        }
        let fourth = tokio::time::timeout(Duration::from_secs(1), wide.acquire_datainit_slot());
        assert!(
            fourth.await.is_err(),
            "a 4th DataInit must wait while 3 hold the scope"
        );
        for s in held {
            s.release().await;
        }
    }
}

/// G03: engine alerts route by kind to the code and severity of `docs/runbook.md` section 3.
#[cfg(test)]
mod alert_routing_tests {
    use super::*;
    use dse_coord_local::Local;
    use dse_ops::{DeliveryOutcome, EnvSecretProvider, RichNotifier};
    use std::path::Path;

    /// `code -> severity` of the runbook's section 3 table.
    fn runbook_severities() -> HashMap<String, String> {
        let path = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../docs/runbook.md");
        let text = std::fs::read_to_string(path).unwrap();
        let start = text.find("## 3. ").expect("runbook section 3");
        let end = text[start..].find("### 3.1").unwrap() + start;
        let mut out = HashMap::new();
        for line in text[start..end].lines() {
            let cells: Vec<&str> = line.split('|').map(str::trim).collect();
            if cells.len() > 3 && cells[1].starts_with("`DSE-") {
                out.insert(
                    cells[1].trim_matches('`').to_string(),
                    cells[2].trim_matches('`').to_string(),
                );
            }
        }
        for kind in AlertKind::ALL {
            assert!(
                out.contains_key(kind.code()),
                "runbook section 3 lacks {}",
                kind.code()
            );
        }
        out
    }

    /// The runbook default severity of every catalogue code equals the `dse-ops` default
    /// (`/notifications`, `GET /api/v1/alerts/catalogue`), and every engine kind routes to the
    /// runbook code and severity. The one documented exception: a CDC stream step error
    /// (`StepFailed`) is retried by the stream, so it is sent as `DSE-012` at `warning` while
    /// the `DSE-012` default (a terminal work item failure) is `critical`.
    #[test]
    fn every_engine_alert_routes_to_the_runbook_code_and_severity() {
        let runbook = runbook_severities();
        for kind in AlertKind::ALL {
            assert_eq!(
                runbook.get(kind.code()).map(String::as_str),
                Some(kind.default_severity().as_str()),
                "{}: runbook section 3 severity differs from the dse-ops catalogue",
                kind.code()
            );
        }
        for kind in EngineAlert::ALL {
            let (alert, severity) = route_engine_alert(kind);
            assert_eq!(alert.code(), kind.code(), "{kind:?}");
            let expected = if kind == EngineAlert::StepFailed {
                "warning"
            } else {
                runbook[kind.code()].as_str()
            };
            assert_eq!(severity.as_str(), expected, "{kind:?}");
        }
        let text = std::fs::read_to_string(
            Path::new(env!("CARGO_MANIFEST_DIR")).join("../../docs/runbook.md"),
        )
        .unwrap();
        let row = text
            .lines()
            .find(|l| l.starts_with("| `DSE-012` "))
            .unwrap();
        assert!(row.contains("`warning`") && row.contains("CDC"), "{row}");
    }

    /// Subject or kind -> code and severity, including the subjects G03 found misrouted.
    #[test]
    fn subject_and_kind_table() {
        let cases: [(Option<EngineAlert>, &str, &str, AlertSeverity); 14] = [
            (
                None,
                "[DSE-016] re-initialization required: t",
                "DSE-016",
                AlertSeverity::Critical,
            ),
            (
                Some(EngineAlert::ReinitRequired),
                "re-initialization required: t",
                "DSE-016",
                AlertSeverity::Critical,
            ),
            (
                None,
                "[DSE-009] purge done: t",
                "DSE-009",
                AlertSeverity::Info,
            ),
            (
                None,
                "[DSE-011] dq inconclusive: t",
                "DSE-011",
                AlertSeverity::Warning,
            ),
            (
                None,
                "[DSE-099] unknown code",
                "DSE-012",
                AlertSeverity::Warning,
            ),
            (
                None,
                "[DSE-014] time capture clock stepped back: t",
                "DSE-014",
                AlertSeverity::Critical,
            ),
            (
                None,
                "[DSE-015] time capture __seq tie: t",
                "DSE-015",
                AlertSeverity::Warning,
            ),
            (None, "CDC error: t", "DSE-012", AlertSeverity::Warning),
            (
                None,
                "DSE time-mode reconcile: t needs DataInit",
                "DSE-012",
                AlertSeverity::Warning,
            ),
            (
                None,
                "lease switch hole drain (no prefix)",
                "DSE-012",
                AlertSeverity::Warning,
            ),
            (
                Some(EngineAlert::DataMismatch),
                "DSE time-mode reconcile: t needs DataInit",
                "DSE-001",
                AlertSeverity::Critical,
            ),
            (
                Some(EngineAlert::DorisOverload),
                "CDC write overload (Doris -235 too many versions): t",
                "DSE-005",
                AlertSeverity::Warning,
            ),
            (
                Some(EngineAlert::StepFailed),
                "CDC error: t",
                "DSE-012",
                AlertSeverity::Warning,
            ),
            (
                Some(EngineAlert::TimeCaptureClockStep),
                "time capture clock stepped back: t",
                "DSE-014",
                AlertSeverity::Critical,
            ),
        ];
        for (kind, subject, code, severity) in cases {
            let routed = match kind {
                Some(k) => route_engine_alert(k),
                None => route_text_subject(subject),
            };
            assert_eq!((routed.0.code(), routed.1), (code, severity), "{subject}");
        }
    }

    /// Engine and pipeline code must raise structured alerts: no free-text `.notify(` calls.
    #[test]
    fn engine_and_pipeline_never_send_free_text_alerts() {
        let root = Path::new(env!("CARGO_MANIFEST_DIR")).join("..");
        let mut offenders = Vec::new();
        let mut stack = vec![root.join("dse-engine/src"), root.join("dse-pipeline/src")];
        while let Some(dir) = stack.pop() {
            for entry in std::fs::read_dir(&dir).unwrap() {
                let path = entry.unwrap().path();
                if path.is_dir() {
                    stack.push(path);
                } else if path.extension().is_some_and(|e| e == "rs") {
                    let text = std::fs::read_to_string(&path).unwrap();
                    let code = text.split("#[cfg(test)]").next().unwrap_or("");
                    for (i, line) in code.lines().enumerate() {
                        let call = line.trim_start();
                        if call.starts_with(".notify(") || line.contains("notifier.notify(") {
                            offenders.push(format!("{}:{}", path.display(), i + 1));
                        }
                    }
                }
            }
        }
        assert!(
            offenders.is_empty(),
            "free-text notify calls: {offenders:?}"
        );
    }

    #[derive(Clone, Default)]
    struct Recording(Arc<std::sync::Mutex<Vec<AlertEvent>>>);

    #[async_trait]
    impl RichNotifier for Recording {
        fn channel_name(&self) -> &str {
            "recording"
        }
        async fn send_alert(&self, event: &AlertEvent) -> Result<DeliveryOutcome> {
            self.0.lock().unwrap().push(event.clone());
            Ok(DeliveryOutcome::Sent { attempts: 1 })
        }
    }

    #[tokio::test]
    async fn bridge_sends_the_routed_event_once_per_window() {
        let rec = Recording::default();
        let router = WorkerAlertRouter::new(
            ConfigRepo::new(Arc::new(Local::default())),
            vec![],
            Arc::new(EnvSecretProvider::new()),
        )
        .with_extra_notifier(Arc::new(rec.clone()));
        let bridge = WorkerNotifierBridge::new(router);
        for _ in 0..3 {
            bridge
                .alert(
                    EngineAlert::DataInitFailure,
                    "t1",
                    "DataInit failed: t1",
                    "x",
                )
                .await
                .unwrap();
        }
        bridge
            .alert(
                EngineAlert::DataInitFailure,
                "t2",
                "DataInit failed: t2",
                "x",
            )
            .await
            .unwrap();
        bridge
            .notify("[DSE-014] time capture clock stepped back: t1", "y")
            .await
            .unwrap();
        let events = rec.0.lock().unwrap().clone();
        let got: Vec<(&str, AlertSeverity, Option<&str>)> = events
            .iter()
            .map(|e| (e.code.as_str(), e.severity, e.table.as_deref()))
            .collect();
        assert_eq!(
            got,
            vec![
                ("DSE-007", AlertSeverity::Critical, Some("t1")),
                ("DSE-007", AlertSeverity::Critical, Some("t2")),
                ("DSE-014", AlertSeverity::Critical, None),
            ]
        );
        // The dedup map stays bounded.
        for i in 0..(BRIDGE_DEDUP_KEYS + 10) {
            assert!(bridge.first_in_window(&format!("k{i}")));
        }
        assert!(bridge.recent.lock().unwrap().len() <= BRIDGE_DEDUP_KEYS);
    }
}

#[cfg(test)]
mod cluster_slot_limit_tests {
    use super::*;
    use dse_coord_local::Local;

    /// Counts every `acquire` call (probes included).
    struct CountingLimiter {
        inner: Arc<Local>,
        calls: std::sync::atomic::AtomicUsize,
    }

    #[async_trait::async_trait]
    impl ConcurrencyLimiter for CountingLimiter {
        async fn acquire(
            &self,
            scope: &str,
            owner: &str,
            limit: usize,
            ttl: Duration,
        ) -> Result<Option<Lease>> {
            self.calls.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            // A real store is a network round trip: let other tasks run in between.
            tokio::task::yield_now().await;
            self.inner.acquire(scope, owner, limit, ttl).await
        }
        async fn renew(&self, l: &Lease, ttl: Duration) -> Result<()> {
            self.inner.renew(l, ttl).await
        }
        async fn release(&self, l: &Lease) -> Result<()> {
            self.inner.release(l).await
        }
    }

    /// Review rv-dload #1: a burst of tasks that all meet the mismatch probes for the stored
    /// count once (single flight), not once per task.
    #[tokio::test]
    async fn concurrent_mismatch_probes_the_stored_count_once() {
        const SCOPE: &str = "test:slot-limit-burst";
        let local = Arc::new(Local::default());
        // Stored with 2 slots.
        let seed = local
            .acquire(SCOPE, "seed", 2, Duration::from_secs(30))
            .await
            .unwrap()
            .unwrap();
        local.release(&seed).await.unwrap();
        let counting = Arc::new(CountingLimiter {
            inner: Arc::clone(&local),
            calls: Default::default(),
        });
        let cfg = ClusterSlotConfig {
            limiter: Arc::clone(&counting) as _,
            owner: "w".into(),
            ttl: Duration::from_secs(30),
        };
        let mut tasks = Vec::new();
        for _ in 0..10 {
            let cfg = cfg.clone();
            tasks.push(tokio::spawn(async move {
                let g = ClusterSlotGuard::acquire(&cfg, SCOPE, 50).await.unwrap();
                g.release().await;
            }));
        }
        for t in tasks {
            tokio::time::timeout(Duration::from_secs(20), t)
                .await
                .unwrap()
                .unwrap();
        }
        let calls = counting.calls.load(std::sync::atomic::Ordering::SeqCst);
        // One probe walk from 50 down to 2 is ~96 calls; ten walks would be ~960.
        assert!(calls < 250, "{calls} limiter calls for one mismatch");
    }

    /// A worker whose configured slot count differs from the one stored for the scope adopts
    /// the stored count, logs it once and shows both on the `dse_cluster_slot_limit` gauge.
    #[tokio::test]
    async fn mismatched_scope_limit_adopts_the_stored_count_and_sets_the_gauge() {
        const SCOPE: &str = "test:slot-limit-mismatch";
        let local = Arc::new(Local::default());
        let cfg = |owner: &str| ClusterSlotConfig {
            limiter: Arc::clone(&local) as _,
            owner: owner.into(),
            ttl: Duration::from_secs(30),
        };
        let first = ClusterSlotGuard::acquire(&cfg("a"), SCOPE, 1)
            .await
            .unwrap();
        assert_eq!(crate::metrics::cluster_slot_limit(SCOPE), Some((1, 1)));
        // Configured 4, stored 1: waits for the one slot instead of failing.
        let b = cfg("b");
        let waiter = tokio::spawn(async move { ClusterSlotGuard::acquire(&b, SCOPE, 4).await });
        tokio::time::sleep(Duration::from_millis(150)).await;
        assert!(!waiter.is_finished(), "only the stored single slot exists");
        assert_eq!(crate::metrics::cluster_slot_limit(SCOPE), Some((4, 1)));
        first.release().await;
        let second = tokio::time::timeout(Duration::from_secs(5), waiter)
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        second.release().await;
        let text = crate::metrics::WorkerMetrics::new("w").render_prometheus();
        assert!(
            text.contains(&format!(
                "dse_cluster_slot_limit{{scope=\"{SCOPE}\",kind=\"effective\"}} 1"
            )),
            "{text}"
        );
    }
}
