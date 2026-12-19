//! Worker process runtime shell:
//! - [`JobExecutor`] trait object + [`StubJobExecutor`] (logs & acknowledges work until engine wiring)
//! - [`WorkerAlertRouter`] routing `DSE-006` (LeaseLost) and `DSE-004` (shutdown drain timeout)
//!   through `dse-ops` notifiers
//! - [`WorkerRunner`] coordinating `WorkerRegistry` heartbeats, sticky `dse_engine::EnumeratorLease`
//!   management, `dse_engine::ReaderRuntime` split execution, HTTP `/healthz`/`/readyz`/`/metrics`,
//!   and bounded-deadline graceful shutdown.

use crate::config::WorkerConfig;
use crate::http::{WorkerHttpHandle, start_http_server};
use crate::metrics::WorkerMetrics;
use crate::scheduler::{LeaderlessScheduler, SchedulerConfig};
use crate::stores::WorkerStores;
use async_trait::async_trait;
use chrono::Utc;
use dse_core::traits::{SecretProvider, WorkerInfo};
use dse_core::{Error, Result, Split};
use dse_engine::{EnumeratorLease, ShutdownSignal};
use dse_ops::{
    AlertContext, AlertEvent, AlertKind, AlertLang, AlertSeverity, DeliveryPolicy, FanOutNotifier,
    GuardedNotifier, RichNotifier, SmtpConfig, SmtpNotifier, SmtpTlsMode, WebhookConfig,
    WebhookNotifier,
};
use dse_server::{ConfigRepo, NotificationChannelConfig, NotificationDispatcher};
use std::collections::{BTreeMap, BTreeSet};
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::Mutex;
use tokio::task::JoinHandle;
use tracing::{error, info, warn};

/// Pluggable job execution contract invoked by the worker process shell.
///
/// The worker shell handles coordination, leases, heartbeats, concurrency slots, HTTP probes,
/// metrics, and graceful shutdown; concrete engine pipelines implement this trait.
#[async_trait]
pub trait JobExecutor: Send + Sync {
    /// Process a single [`Split`] leased from `WorkQueue`; returns rows processed.
    async fn execute_split(&self, split: &Split) -> Result<u64>;

    /// Run one Enumerator tick for `table` while holding sticky lease `fencing_token`.
    /// Returns an optional current AIMD batch size to publish on `/metrics`.
    async fn enumerate_tick(&self, table: &str, fencing_token: u64) -> Result<Option<u64>> {
        let _ = (table, fencing_token);
        Ok(None)
    }

    /// Return `true` when this executor acquires and manages per-table `EnumeratorLease`s itself
    /// (for example `PipelineJobExecutor` delegating `CdcStream` to `dse-pipeline`), so
    /// [`RunningWorker`] does not acquire competing dummy enumerator leases.
    fn manages_enumerator_leases(&self) -> bool {
        false
    }

    /// Invoked when [`RunningWorker::shutdown`] begins so long-running jobs (e.g. `CdcStream`)
    /// can observe shutdown and drain cleanly within `shutdown_deadline_secs`.
    fn on_shutdown(&self) {}
}

/// Default placeholder [`JobExecutor`] that logs received splits and enumerator ticks and
/// acknowledges them cleanly until full engine execution is wired.
#[derive(Debug, Default, Clone)]
pub struct StubJobExecutor;

#[async_trait]
impl JobExecutor for StubJobExecutor {
    async fn execute_split(&self, split: &Split) -> Result<u64> {
        info!(
            split_id = split.id,
            job_id = split.job_id,
            table = %split.table,
            "stub executor acknowledged split"
        );
        Ok(0)
    }

    async fn enumerate_tick(&self, table: &str, fencing_token: u64) -> Result<Option<u64>> {
        tracing::debug!(
            table = %table,
            fencing_token,
            "stub enumerator tick"
        );
        Ok(None)
    }
}

/// Routes worker lifecycle alerts (`DSE-006` lease lost, `DSE-004` shutdown drain timeout)
/// through `dse-ops` notifiers (configured in `ConfigStore`, static YAML channels, and any
/// directly attached `RichNotifier`).
#[derive(Clone)]
pub struct WorkerAlertRouter {
    dispatcher: NotificationDispatcher,
    static_channels: Vec<NotificationChannelConfig>,
    secrets: Arc<dyn SecretProvider>,
    extra_notifiers: Vec<Arc<dyn RichNotifier>>,
    lang: AlertLang,
}

impl WorkerAlertRouter {
    pub fn new(
        config_repo: ConfigRepo,
        static_channels: Vec<NotificationChannelConfig>,
        secrets: Arc<dyn SecretProvider>,
    ) -> Self {
        let dispatcher = NotificationDispatcher::new(config_repo, Arc::clone(&secrets));
        Self {
            dispatcher,
            static_channels,
            secrets,
            extra_notifiers: Vec::new(),
            lang: AlertLang::ZhTw,
        }
    }

    pub fn with_extra_notifier(mut self, notifier: Arc<dyn RichNotifier>) -> Self {
        self.extra_notifiers.push(notifier);
        self
    }

    pub async fn emit(&self, event: &AlertEvent) {
        let _ = self.dispatcher.dispatch_alert(event).await;

        let mut fanout = FanOutNotifier::default();
        for n in &self.extra_notifiers {
            fanout.push(Arc::clone(n));
        }
        for cfg in &self.static_channels {
            if !cfg.enabled {
                continue;
            }
            if let Ok(ch) = build_static_notifier(cfg, Arc::clone(&self.secrets)) {
                fanout.push(ch);
            }
        }
        if !fanout.is_empty() {
            let reports = fanout.fan_out(event).await;
            for rep in reports {
                if !rep.ok {
                    warn!(
                        channel = %rep.channel,
                        code = %event.code,
                        error = rep.error.as_deref().unwrap_or("unknown"),
                        "worker alert delivery failed"
                    );
                }
            }
        }
    }

    /// Emit `DSE-006` (`AlertKind::LeaseLost`) when a sticky Enumerator lease is lost or fenced.
    pub async fn notify_lease_lost(&self, worker_id: &str, table: &str, detail: &str) {
        let event = AlertKind::LeaseLost.render(
            self.lang,
            &AlertContext {
                table: Some(table.to_string()),
                actor: Some(worker_id.to_string()),
                detail: Some(detail.to_string()),
                ..Default::default()
            },
        );
        self.emit(&event).await;
    }

    /// Emit `DSE-004` (`AlertKind::WriteGateDrainTimeout`) when graceful shutdown exceeds deadline.
    pub async fn notify_shutdown_timeout(&self, worker_id: &str, deadline_secs: u64, detail: &str) {
        let event = AlertKind::WriteGateDrainTimeout.render(
            self.lang,
            &AlertContext {
                table: Some(format!("worker:{worker_id}")),
                actor: Some(worker_id.to_string()),
                action: Some("worker_shutdown".to_string()),
                threshold: Some(format!("{deadline_secs}s")),
                detail: Some(detail.to_string()),
                ..Default::default()
            },
        );
        self.emit(&event).await;
    }
}

fn build_static_notifier(
    cfg: &NotificationChannelConfig,
    secrets: Arc<dyn SecretProvider>,
) -> Result<Arc<dyn RichNotifier>> {
    let inner: Arc<dyn RichNotifier> = match cfg.kind.as_str() {
        "webhook" => {
            let url = cfg
                .webhook_url
                .as_deref()
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .ok_or_else(|| Error::InvalidInput("missing webhook_url".into()))?;
            Arc::new(WebhookNotifier::new(
                WebhookConfig {
                    name: cfg.name.clone(),
                    url: url.to_string(),
                    secret_ref: cfg.webhook_secret_ref.clone(),
                    timeout_ms: 10_000,
                    extra_headers: BTreeMap::new(),
                },
                secrets,
            )?)
        }
        "smtp" => {
            let host = cfg
                .smtp_host
                .as_deref()
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .ok_or_else(|| Error::InvalidInput("missing smtp_host".into()))?;
            let from = cfg
                .smtp_from
                .as_deref()
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .ok_or_else(|| Error::InvalidInput("missing smtp_from".into()))?;
            let tls = SmtpTlsMode::parse(&cfg.smtp_tls)?;
            Arc::new(SmtpNotifier::new(
                SmtpConfig {
                    name: cfg.name.clone(),
                    host: host.to_string(),
                    port: cfg.smtp_port.unwrap_or(587),
                    username: cfg.smtp_username.clone(),
                    password_secret_ref: cfg.smtp_password_secret_ref.clone(),
                    from: from.to_string(),
                    to: cfg.smtp_to.clone(),
                    tls,
                    timeout_ms: 15_000,
                },
                secrets,
            )?)
        }
        other => {
            return Err(Error::InvalidInput(format!(
                "unsupported static notification channel kind '{other}'"
            )));
        }
    };
    let min_severity = AlertSeverity::parse(&cfg.min_severity).unwrap_or(AlertSeverity::Info);
    Ok(Arc::new(GuardedNotifier::new(
        inner,
        DeliveryPolicy {
            min_severity,
            max_attempts: 3,
            initial_backoff: Duration::from_millis(100),
            max_backoff: Duration::from_secs(2),
            dedup_window: Duration::from_secs(cfg.dedup_window_secs),
            rate_limit_max: cfg.rate_limit_per_min as usize,
            rate_limit_window: Duration::from_secs(60),
        },
    )))
}

/// Running worker instance owning background heartbeat, Enumerator, Reader, and HTTP tasks.
pub struct RunningWorker {
    cfg: WorkerConfig,
    stores: Arc<WorkerStores>,
    executor: Arc<dyn JobExecutor>,
    metrics: Arc<WorkerMetrics>,
    alerts: WorkerAlertRouter,
    shutdown: ShutdownSignal,
    held_leases: Arc<Mutex<BTreeMap<String, EnumeratorLease>>>,
    http_handle: Option<WorkerHttpHandle>,
    heartbeat_task: Option<JoinHandle<()>>,
    scheduler_task: Option<JoinHandle<()>>,
    enumerator_task: Option<JoinHandle<()>>,
    reader_tasks: Vec<JoinHandle<()>>,
}

impl RunningWorker {
    /// Start a worker pod process shell with the given config, stores, executor, and alert router.
    pub async fn start(
        cfg: WorkerConfig,
        stores: WorkerStores,
        executor: Arc<dyn JobExecutor>,
        alerts: WorkerAlertRouter,
    ) -> Result<Self> {
        cfg.validate()?;
        let stores = Arc::new(stores);
        let metrics = Arc::new(WorkerMetrics::new(&cfg.worker_id));
        let shutdown = ShutdownSignal::new();

        // 1. Register in WorkerRegistry before advertising readiness
        let info = WorkerInfo {
            id: cfg.worker_id.clone(),
            host: cfg.host.clone(),
            version: env!("CARGO_PKG_VERSION").to_string(),
            capabilities: cfg.capabilities.clone(),
        };
        stores
            .worker_registry
            .register(&info, cfg.heartbeat_ttl())
            .await?;
        metrics.record_heartbeat();
        metrics.set_ready(true);

        // 2. Start HTTP server (/healthz, /readyz, /metrics)
        let http_handle = start_http_server(
            &cfg.health_bind,
            Arc::clone(&stores),
            Arc::clone(&metrics),
            shutdown.clone(),
        )
        .await?;

        let held_leases: Arc<Mutex<BTreeMap<String, EnumeratorLease>>> =
            Arc::new(Mutex::new(BTreeMap::new()));

        // 3. Background heartbeat task
        let hb_task = {
            let stores = Arc::clone(&stores);
            let metrics = Arc::clone(&metrics);
            let shutdown = shutdown.clone();
            let worker_info = info.clone();
            let interval = cfg.heartbeat_interval();
            let ttl = cfg.heartbeat_ttl();
            tokio::spawn(async move {
                let mut ticker = tokio::time::interval(interval);
                ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
                ticker.tick().await; // first immediate tick already satisfied by register()
                while !shutdown.is_shutdown() {
                    ticker.tick().await;
                    if shutdown.is_shutdown() {
                        break;
                    }
                    match stores.worker_registry.heartbeat(&worker_info.id, ttl).await {
                        Ok(()) => metrics.record_heartbeat(),
                        Err(Error::NotFound) => {
                            if stores
                                .worker_registry
                                .register(&worker_info, ttl)
                                .await
                                .is_ok()
                            {
                                metrics.record_heartbeat();
                            }
                        }
                        Err(e) => {
                            warn!(worker_id = %worker_info.id, error = %e, "worker heartbeat failed");
                        }
                    }
                }
            })
        };

        // 3b. Background leaderless scheduler loop (cron + IANA tz + TriggerDedup -> WorkQueue)
        let sched_task = {
            let scheduler = LeaderlessScheduler::new(
                ConfigRepo::new(Arc::clone(&stores.config_store)),
                Arc::clone(&stores.trigger_dedup),
                Arc::clone(&stores.work_queue),
                SchedulerConfig::default(),
            );
            let shutdown = shutdown.clone();
            let worker_id = cfg.worker_id.clone();
            let tick_interval = scheduler.config().tick_interval;
            tokio::spawn(async move {
                let mut ticker = tokio::time::interval(tick_interval);
                ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
                while !shutdown.is_shutdown() {
                    ticker.tick().await;
                    if shutdown.is_shutdown() {
                        break;
                    }
                    if let Err(e) = scheduler.evaluate_at(Utc::now()).await {
                        warn!(worker_id = %worker_id, error = %e, "scheduler evaluation failed");
                    }
                }
            })
        };

        // 4. Background Enumerator loop (acquires sticky leases, renews, detects loss -> DSE-006).
        // Skipped when the executor manages per-table EnumeratorLeases itself (e.g. PipelineJobExecutor).
        let enum_task = if executor.manages_enumerator_leases() {
            None
        } else {
            let stores = Arc::clone(&stores);
            let metrics = Arc::clone(&metrics);
            let alerts = alerts.clone();
            let shutdown = shutdown.clone();
            let held = Arc::clone(&held_leases);
            let executor = Arc::clone(&executor);
            let worker_id = cfg.worker_id.clone();
            let static_tables = cfg.tables.clone();
            let lease_ttl = cfg.lease_ttl();
            let renew_interval = cfg.lease_renew_interval();
            let poll_interval = cfg.poll_interval();
            let config_repo = ConfigRepo::new(Arc::clone(&stores.config_store));
            Some(tokio::spawn(async move {
                while !shutdown.is_shutdown() {
                    // Discover tables from ConfigStore + static config
                    let mut target_tables: BTreeSet<String> =
                        static_tables.iter().cloned().collect();
                    if let Ok(rows) = config_repo.list_tables().await {
                        for row in rows {
                            if !row.item.paused {
                                target_tables.insert(row.item.name);
                            }
                        }
                    }

                    // 4a. Check held leases for loss and run enumerator ticks
                    let mut lost_tables = Vec::new();
                    let mut active_tokens = Vec::new();
                    {
                        let mut guard = held.lock().await;
                        for (tbl, lease) in guard.iter() {
                            if lease.is_lost() {
                                lost_tables.push(tbl.clone());
                            } else {
                                active_tokens.push((tbl.clone(), lease.fencing_token()));
                            }
                        }
                        for tbl in &lost_tables {
                            guard.remove(tbl);
                            metrics.remove_aimd_batch_size(tbl);
                        }
                        metrics.set_leases_held(guard.len() as u64);
                    }
                    for tbl in lost_tables {
                        metrics.inc_lease_lost();
                        warn!(worker_id = %worker_id, table = %tbl, "enumerator lease lost");
                        alerts
                            .notify_lease_lost(
                                &worker_id,
                                &tbl,
                                "sticky enumerator lease renewal failed or fenced",
                            )
                            .await;
                    }

                    // 4b. Try acquiring leases for unowned target tables
                    for tbl in &target_tables {
                        if shutdown.is_shutdown() {
                            break;
                        }
                        let already_held = { held.lock().await.contains_key(tbl) };
                        if already_held {
                            continue;
                        }
                        match EnumeratorLease::acquire(
                            Arc::clone(&stores.lease_store),
                            tbl,
                            &worker_id,
                            lease_ttl,
                        )
                        .await
                        {
                            Ok(Some(mut lease)) => {
                                lease.start_background_renewal(renew_interval);
                                let token = lease.fencing_token();
                                let mut guard = held.lock().await;
                                guard.insert(tbl.clone(), lease);
                                metrics.set_leases_held(guard.len() as u64);
                                info!(
                                    worker_id = %worker_id,
                                    table = %tbl,
                                    fencing_token = token,
                                    "acquired sticky enumerator lease"
                                );
                                active_tokens.push((tbl.clone(), token));
                            }
                            Ok(None) => {}
                            Err(e) => {
                                warn!(worker_id = %worker_id, table = %tbl, error = %e, "enumerator lease acquire failed");
                            }
                        }
                    }

                    // 4c. Execute one enumerator tick per held table
                    for (tbl, token) in active_tokens {
                        if shutdown.is_shutdown() {
                            break;
                        }
                        metrics.inc_jobs_running();
                        let tick_res = executor.enumerate_tick(&tbl, token).await;
                        metrics.dec_jobs_running();

                        match tick_res {
                            Ok(Some(batch_size)) => {
                                metrics.set_aimd_batch_size(&tbl, batch_size);
                            }
                            Ok(None) => {
                                // Also reflect checkpoint `batch_size_now` if persisted in StateStore
                                if let Ok(Some(cp)) = stores.state_store.load(&tbl).await
                                    && let Some(bs) =
                                        cp.state.get("batch_size_now").and_then(|v| v.as_u64())
                                {
                                    metrics.set_aimd_batch_size(&tbl, bs);
                                }
                            }
                            Err(Error::StaleToken) => {
                                let removed = {
                                    let mut guard = held.lock().await;
                                    if let Some(l) = guard.remove(&tbl) {
                                        l.mark_lost();
                                        metrics.set_leases_held(guard.len() as u64);
                                        metrics.remove_aimd_batch_size(&tbl);
                                        true
                                    } else {
                                        false
                                    }
                                };
                                if removed {
                                    metrics.inc_lease_lost();
                                    alerts
                                        .notify_lease_lost(
                                            &worker_id,
                                            &tbl,
                                            "enumerator tick rejected with StaleToken",
                                        )
                                        .await;
                                }
                            }
                            Err(e) => {
                                warn!(worker_id = %worker_id, table = %tbl, error = %e, "enumerator tick failed");
                            }
                        }
                    }

                    if !shutdown.is_shutdown() {
                        tokio::time::sleep(poll_interval).await;
                    }
                }
            }))
        };

        // 5. Single WorkQueue dispatcher per worker fanning out up to `reader_concurrency`
        // concurrent split tasks via a semaphore + JoinSet. Polling once per worker (instead of
        // once per idle reader slot) cuts idle PG WorkQueue QPS by ~reader_concurrency-fold, while
        // bounded batch leasing (<= 8 splits/tick with a short inter-batch yield) spreads tables
        // evenly across workers during startup and after peer SIGKILL failover.
        let reader_count = cfg.reader_concurrency.max(1);
        let max_lease_batch = (reader_count / 12).clamp(1, 8);
        let reader_tasks = {
            let stores = Arc::clone(&stores);
            let metrics = Arc::clone(&metrics);
            let executor = Arc::clone(&executor);
            let shutdown = shutdown.clone();
            let poll_interval = cfg.poll_interval();
            let lease_ttl = cfg.lease_ttl();
            let renew_interval = cfg.lease_renew_interval();
            let ora_limit = cfg.oracle_concurrency_limit.max(1);
            let dor_limit = cfg.doris_concurrency_limit.max(1);
            let worker_id = cfg.worker_id.clone();
            let permits = Arc::new(tokio::sync::Semaphore::new(reader_count));
            let dispatcher = tokio::spawn(async move {
                let mut active: tokio::task::JoinSet<()> = tokio::task::JoinSet::new();

                // Small deterministic per-worker startup stagger so multiple workers do not poll
                // in lockstep and stampede the same batch of splits onto one pod.
                let stagger_ms = worker_id.bytes().fold(0u64, |acc, b| {
                    acc.wrapping_mul(31).wrapping_add(u64::from(b))
                }) % 75;
                if stagger_ms > 0 {
                    tokio::time::sleep(Duration::from_millis(stagger_ms)).await;
                }

                while !shutdown.is_shutdown() {
                    while active.try_join_next().is_some() {}

                    let first_permit = match tokio::time::timeout(
                        poll_interval,
                        Arc::clone(&permits).acquire_owned(),
                    )
                    .await
                    {
                        Ok(Ok(p)) => p,
                        Ok(Err(_)) => break,
                        Err(_) => continue,
                    };
                    if shutdown.is_shutdown() {
                        drop(first_permit);
                        break;
                    }

                    let mut batch_permits = Vec::with_capacity(max_lease_batch);
                    batch_permits.push(first_permit);
                    while batch_permits.len() < max_lease_batch {
                        match Arc::clone(&permits).try_acquire_owned() {
                            Ok(p) => batch_permits.push(p),
                            Err(_) => break,
                        }
                    }

                    let requested = batch_permits.len();
                    let leased = match stores
                        .work_queue
                        .lease(&worker_id, requested, lease_ttl)
                        .await
                    {
                        Ok(v) => v,
                        Err(e) => {
                            drop(batch_permits);
                            warn!(worker_id = %worker_id, error = %e, "work queue lease failed");
                            tokio::time::sleep(poll_interval).await;
                            continue;
                        }
                    };

                    if leased.is_empty() {
                        drop(batch_permits);
                        tokio::time::sleep(poll_interval).await;
                        continue;
                    }

                    let got = leased.len();
                    for (item, permit) in leased.into_iter().zip(batch_permits) {
                        let stores = Arc::clone(&stores);
                        let metrics = Arc::clone(&metrics);
                        let executor = Arc::clone(&executor);
                        let shutdown = shutdown.clone();
                        let worker_id = worker_id.clone();
                        active.spawn(async move {
                            let _permit = permit;
                            // Long-running CdcStream splits bound their own per-operation
                            // Oracle/Doris concurrency and run across hundreds of tables
                            // concurrently, so they do not pin global one-shot concurrency
                            // slots for their entire lifetime.
                            let is_cdc_stream = dse_jobs::JobSpec::from_split(&item.split)
                                .and_then(std::result::Result::ok)
                                .is_some_and(|spec| {
                                    matches!(spec.action, dse_jobs::JobAction::CdcStream(_))
                                });

                            let mut ora_slot = None;
                            let mut dor_slot = None;
                            if !is_cdc_stream {
                                let acquired = loop {
                                    if shutdown.is_shutdown() {
                                        break false;
                                    }
                                    let ora = match stores
                                        .concurrency_limiter
                                        .acquire("oracle:default", &worker_id, ora_limit, lease_ttl)
                                        .await
                                    {
                                        Ok(Some(l)) => l,
                                        Ok(None) => {
                                            let _ = stores
                                                .work_queue
                                                .renew(&item.lease, lease_ttl)
                                                .await;
                                            tokio::time::sleep(poll_interval).await;
                                            continue;
                                        }
                                        Err(e) => {
                                            warn!(worker_id = %worker_id, error = %e, "oracle slot acquire failed");
                                            tokio::time::sleep(poll_interval).await;
                                            continue;
                                        }
                                    };
                                    match stores
                                        .concurrency_limiter
                                        .acquire("doris:default", &worker_id, dor_limit, lease_ttl)
                                        .await
                                    {
                                        Ok(Some(l)) => {
                                            ora_slot = Some(ora);
                                            dor_slot = Some(l);
                                            break true;
                                        }
                                        Ok(None) => {
                                            let _ =
                                                stores.concurrency_limiter.release(&ora).await;
                                            let _ = stores
                                                .work_queue
                                                .renew(&item.lease, lease_ttl)
                                                .await;
                                            tokio::time::sleep(poll_interval).await;
                                        }
                                        Err(e) => {
                                            let _ =
                                                stores.concurrency_limiter.release(&ora).await;
                                            warn!(worker_id = %worker_id, error = %e, "doris slot acquire failed");
                                            tokio::time::sleep(poll_interval).await;
                                        }
                                    }
                                };
                                if !acquired {
                                    let _ = stores.work_queue.fail(&item.lease, true).await;
                                    return;
                                }
                            }

                            // Keep the split lease (and any held concurrency slots) alive while the split executes.
                            let renew_task = {
                                let wq = Arc::clone(&stores.work_queue);
                                let lim = Arc::clone(&stores.concurrency_limiter);
                                let split_lease = item.lease.clone();
                                let ora_l = ora_slot.clone();
                                let dor_l = dor_slot.clone();
                                let sd = shutdown.clone();
                                tokio::spawn(async move {
                                    let mut ticker = tokio::time::interval(renew_interval);
                                    ticker.set_missed_tick_behavior(
                                        tokio::time::MissedTickBehavior::Delay,
                                    );
                                    ticker.tick().await;
                                    while !sd.is_shutdown() {
                                        ticker.tick().await;
                                        if sd.is_shutdown() {
                                            break;
                                        }
                                        if let Some(ref l) = ora_l {
                                            let _ = lim.renew(l, lease_ttl).await;
                                        }
                                        if let Some(ref l) = dor_l {
                                            let _ = lim.renew(l, lease_ttl).await;
                                        }
                                        if wq.renew(&split_lease, lease_ttl).await.is_err() {
                                            break;
                                        }
                                    }
                                })
                            };

                            metrics.inc_jobs_running();
                            let res = executor.execute_split(&item.split).await;
                            let drained_on_shutdown = shutdown.is_shutdown();
                            metrics.dec_jobs_running();

                            renew_task.abort();
                            let _ = renew_task.await;
                            if let Some(ref l) = dor_slot {
                                let _ = stores.concurrency_limiter.release(l).await;
                            }
                            if let Some(ref l) = ora_slot {
                                let _ = stores.concurrency_limiter.release(l).await;
                            }

                            match res {
                                Ok(_) if is_cdc_stream && drained_on_shutdown => {
                                    if let Err(error) = stores.work_queue.fail(&item.lease, true).await {
                                        warn!(worker_id = %worker_id, split_id = item.split.id, %error, "failed to requeue drained split");
                                    }
                                }
                                Ok(_) => {
                                    let _ = stores.work_queue.complete(&item.lease).await;
                                    metrics.inc_splits_completed();
                                }
                                Err(e) => {
                                    let retryable = matches!(
                                        e,
                                        Error::Backend(_)
                                            | Error::Busy
                                            | Error::StaleToken
                                            | Error::Conflict
                                    );
                                    warn!(
                                        worker_id = %worker_id,
                                        split_id = item.split.id,
                                        table = %item.split.table,
                                        retryable,
                                        error = %e,
                                        "split execution failed"
                                    );
                                    let _ = stores.work_queue.fail(&item.lease, retryable).await;
                                    metrics.inc_splits_failed();
                                }
                            }
                        });
                    }

                    // Brief inter-batch yield lets sibling workers claim splits in parallel
                    // instead of one worker monopolizing an entire burst of tables.
                    if got == requested && !shutdown.is_shutdown() {
                        tokio::time::sleep(Duration::from_millis(50)).await;
                    }
                }

                // Wait for in-flight split tasks to drain cleanly (if shutdown deadline expires,
                // aborting this dispatcher drops `active` and cancels every remaining task).
                while active.join_next().await.is_some() {}
            });
            vec![dispatcher]
        };

        info!(
            worker_id = %cfg.worker_id,
            http_addr = %http_handle.bound_addr(),
            coord_mode = cfg.coordination.mode.as_str(),
            state_mode = cfg.state_store.mode.as_str(),
            reader_concurrency = reader_count,
            "dse-worker started"
        );

        Ok(Self {
            cfg,
            stores,
            executor,
            metrics,
            alerts,
            shutdown,
            held_leases,
            http_handle: Some(http_handle),
            heartbeat_task: Some(hb_task),
            scheduler_task: Some(sched_task),
            enumerator_task: enum_task,
            reader_tasks,
        })
    }

    pub fn worker_id(&self) -> &str {
        &self.cfg.worker_id
    }

    pub fn http_addr(&self) -> SocketAddr {
        self.http_handle
            .as_ref()
            .expect("http_handle present while running")
            .bound_addr()
    }

    pub fn metrics(&self) -> Arc<WorkerMetrics> {
        Arc::clone(&self.metrics)
    }

    pub fn stores(&self) -> Arc<WorkerStores> {
        Arc::clone(&self.stores)
    }

    pub fn shutdown_signal(&self) -> ShutdownSignal {
        self.shutdown.clone()
    }

    /// Snapshot names of tables whose sticky Enumerator lease is currently held by this worker.
    pub async fn held_lease_tables(&self) -> Vec<String> {
        self.held_leases.lock().await.keys().cloned().collect()
    }

    /// Gracefully shut down the worker:
    /// 1. Mark shutdown requested (`/readyz` -> 503, stop claiming new splits/leases).
    /// 2. Wait up to `shutdown_deadline` for in-flight Reader & Enumerator tasks to finish.
    ///    If the deadline expires, alert via `dse-ops` (`DSE-004`) and abort stuck tasks.
    /// 3. Release all held Enumerator leases immediately so peer pods can take over.
    /// 4. Deregister from `WorkerRegistry` and stop the HTTP server.
    ///
    /// Returns `Ok(true)` if graceful drain completed within the deadline, or `Ok(false)` if
    /// the shutdown deadline expired and forced abort occurred.
    pub async fn shutdown(mut self) -> Result<bool> {
        info!(
            worker_id = %self.cfg.worker_id,
            deadline_secs = self.cfg.shutdown_deadline_secs,
            "starting graceful worker shutdown"
        );
        self.metrics.set_ready(false);
        self.shutdown.request_shutdown();
        self.executor.on_shutdown();

        if let Some(hb) = self.heartbeat_task.take() {
            hb.abort();
            let _ = hb.await;
        }
        if let Some(sch) = self.scheduler_task.take() {
            sch.abort();
            let _ = sch.await;
        }

        let deadline = self.cfg.shutdown_deadline();
        let mut enum_task = self.enumerator_task.take();
        let mut reader_tasks = std::mem::take(&mut self.reader_tasks);

        let drained_cleanly = tokio::time::timeout(deadline, async {
            if let Some(t) = enum_task.as_mut() {
                let _ = t.await;
                enum_task = None;
            }
            for t in reader_tasks.iter_mut() {
                let _ = t.await;
            }
            reader_tasks.clear();
        })
        .await
        .is_ok();
        if !drained_cleanly {
            self.metrics.inc_shutdown_timeout();
            error!(
                worker_id = %self.cfg.worker_id,
                deadline_secs = self.cfg.shutdown_deadline_secs,
                "worker graceful shutdown exceeded deadline; aborting in-flight tasks"
            );
            self.alerts
                .notify_shutdown_timeout(
                    &self.cfg.worker_id,
                    self.cfg.shutdown_deadline_secs,
                    "in-flight tasks did not drain before shutdown_deadline_secs",
                )
                .await;
            if let Some(t) = enum_task.take() {
                t.abort();
                let _ = t.await;
            }
            for t in reader_tasks.drain(..) {
                t.abort();
                let _ = t.await;
            }
        }

        // Release every held Enumerator lease so peer workers can take over immediately
        let leases_to_release: Vec<(String, EnumeratorLease)> = {
            let mut guard = self.held_leases.lock().await;
            std::mem::take(&mut *guard).into_iter().collect()
        };
        for (tbl, lease) in leases_to_release {
            if let Err(e) = lease.release().await {
                warn!(worker_id = %self.cfg.worker_id, table = %tbl, error = %e, "failed to release enumerator lease on shutdown");
            }
            self.metrics.remove_aimd_batch_size(&tbl);
        }
        self.metrics.set_leases_held(0);

        // Deregister from WorkerRegistry
        if let Err(e) = self
            .stores
            .worker_registry
            .deregister(&self.cfg.worker_id)
            .await
        {
            warn!(worker_id = %self.cfg.worker_id, error = %e, "failed to deregister worker");
        }

        if let Some(http) = self.http_handle.take() {
            http.shutdown().await;
        }

        // Shut down K8sCoordNode if this worker owned the unique Arc<WorkerStores>
        if let Ok(mut owned_stores) = Arc::try_unwrap(self.stores)
            && let Some(k8s) = owned_stores.k8s_handle.take()
        {
            k8s.shutdown().await;
        }

        info!(
            worker_id = %self.cfg.worker_id,
            drained_cleanly,
            "dse-worker shutdown complete"
        );
        Ok(drained_cleanly)
    }
}
