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
use dse_source_oracle::{SessionLabel, with_session_label};
use std::collections::{BTreeMap, BTreeSet};
use std::net::SocketAddr;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::{Duration, Instant};
use tokio::sync::Mutex;
use tokio::task::JoinHandle;
use tracing::{error, info, warn};

/// Exponential backoff bounds for retryable non-CDC split failures (`BatchIncr`, `Full`,
/// `DataInit`, `DQ`, `Reconcile`, etc.). `WorkQueue` has no distinct `Failed` state (`fail(_,
/// false)` marks `done = true`), so retryable errors keep retrying with capped exponential
/// backoff rather than silently dropping the job.
pub const NON_CDC_INITIAL_BACKOFF: Duration = Duration::from_secs(1);
pub const NON_CDC_MAX_BACKOFF: Duration = Duration::from_secs(60);
const MAX_TRACKED_NON_CDC_FAILURES: usize = 10_000;

static ACTIVE_WORK_LEASE_RENEWAL_TASKS: AtomicUsize = AtomicUsize::new(0);

/// Number of active worker-level `work_queue` renewal loop tasks across running workers.
#[doc(hidden)]
pub fn active_work_lease_renewal_tasks() -> usize {
    ACTIVE_WORK_LEASE_RENEWAL_TASKS.load(Ordering::SeqCst)
}

fn mix64(mut x: u64) -> u64 {
    x ^= x >> 33;
    x = x.wrapping_mul(0xff51_afd7_ed55_8ccd);
    x ^= x >> 33;
    x = x.wrapping_mul(0xc4ce_b9fe_1a85_ec53);
    x ^ (x >> 33)
}

/// Exponential retry backoff with ±25% deterministic jitter for a failed non-CDC split.
fn non_cdc_retry_delay(split_id: u64, attempt: u32) -> Duration {
    let shift = attempt.saturating_sub(1).min(10);
    let base_ms = (NON_CDC_INITIAL_BACKOFF.as_millis() as u64)
        .saturating_mul(1u64 << shift)
        .min(NON_CDC_MAX_BACKOFF.as_millis() as u64);
    let h = mix64(split_id ^ (u64::from(attempt).wrapping_mul(0x9e37_79b9_7f4a_7c15)));
    // Jitter in [75%, 125%] of base_ms.
    let jitter_pct = 75 + (h % 51);
    Duration::from_millis((base_ms.saturating_mul(jitter_pct) / 100).max(1))
}

/// Steady-state rebalance interval: 15–30 s jittered under production `renew_interval >= 5 s`,
/// scaling proportionally for fast test configs (`renew_interval < 5 s`).
/// Interval of the cancel-request poll (`DSE_CANCEL_POLL_INTERVAL_MS`, default 5 s, min 100 ms).
fn cancel_poll_interval() -> Duration {
    std::env::var("DSE_CANCEL_POLL_INTERVAL_MS")
        .ok()
        .and_then(|v| v.parse::<u64>().ok())
        .map_or(dse_jobs::cancel::DEFAULT_CANCEL_POLL_INTERVAL, |ms| {
            Duration::from_millis(ms.max(100))
        })
}

fn rebalance_next_interval(worker_id: &str, renew_interval: Duration, seq: u64) -> Duration {
    let seed = worker_id
        .bytes()
        .fold(seq.wrapping_mul(0x9e37_79b9), |acc, b| {
            acc.wrapping_mul(31).wrapping_add(u64::from(b))
        });
    let h = mix64(seed);
    if renew_interval >= Duration::from_secs(5) {
        Duration::from_millis(15_000 + (h % 15_001))
    } else {
        let base_ms = renew_interval.as_millis().max(1) as u64;
        let jitter_ms = (base_ms / 4).max(1);
        Duration::from_millis(base_ms + (h % jitter_ms))
    }
}

struct ActiveWorkLease {
    split_id: u64,
    table: String,
    lease: dse_core::traits::Lease,
    ora_slot: Option<dse_core::traits::Lease>,
    dor_slot: Option<dse_core::traits::Lease>,
    next_due: tokio::time::Instant,
    expiry: tokio::sync::watch::Sender<tokio::time::Instant>,
}

type WorkLeaseKey = (u64, dse_core::FencingToken);
type ActiveWorkLeases = Arc<std::sync::Mutex<BTreeMap<WorkLeaseKey, ActiveWorkLease>>>;

async fn work_lease_lost(mut expiry: tokio::sync::watch::Receiver<tokio::time::Instant>) {
    loop {
        let deadline = *expiry.borrow_and_update();
        tokio::select! {
            biased;
            result = expiry.changed() => {
                if result.is_err() {
                    return;
                }
            }
            _ = tokio::time::sleep_until(deadline) => return,
        }
    }
}

struct WorkLeaseReg {
    leases: ActiveWorkLeases,
    notify: Arc<tokio::sync::Notify>,
    key: WorkLeaseKey,
    expiry: tokio::sync::watch::Receiver<tokio::time::Instant>,
}

impl WorkLeaseReg {
    fn is_current(&self) -> bool {
        self.expiry.has_changed().is_ok() && *self.expiry.borrow() > tokio::time::Instant::now()
    }

    fn clear_slots(&self) {
        if let Some(entry) = lock_std(&self.leases).get_mut(&self.key) {
            entry.ora_slot = None;
            entry.dor_slot = None;
        }
    }
}

impl Drop for WorkLeaseReg {
    fn drop(&mut self) {
        lock_std(&self.leases).remove(&self.key);
        self.notify.notify_one();
    }
}

struct WorkLeaseTaskGuard;
impl Drop for WorkLeaseTaskGuard {
    fn drop(&mut self) {
        ACTIVE_WORK_LEASE_RENEWAL_TASKS.fetch_sub(1, Ordering::SeqCst);
    }
}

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

    /// Ask the running `CdcStream` job for `table` to drain at its next safe point (between
    /// batches, never mid-2PC), exactly as it does on shutdown, so the worker can requeue it for
    /// rebalancing. Returns `false` when no such stream is running here (or draining a single
    /// table is unsupported), in which case nothing is handed off.
    fn request_drain(&self, table: &str) -> bool {
        let _ = table;
        false
    }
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

/// Cooperative `cdc_stream` rebalance settings, read from the environment at worker start
/// (`WorkerConfig` is owned by `config.rs`):
///
/// - `DSE_WORKER_REBALANCE` (default on): `0`/`false`/`off`/`no` disables rebalancing.
/// - `DSE_WORKER_REBALANCE_COOLDOWN_SECS` (default 30): a stream is not handed off again until
///   it has run this long on its current worker, and a worker that handed a table off rejects
///   re-leasing that table for this long, so tables do not bounce between workers.
///
/// The balance target is `max - min <= 1` (`floor(cdc_stream tables / live workers)`), with tables counted from the
/// work queue (`RuntimeInspector`, not-done items) and live workers from `WorkerRegistry`. A
/// worker running more than the floor while another live worker holds at least two fewer hands off at most one per lease renew interval
/// by asking the job to drain ([`JobExecutor::request_drain`]) and requeueing it through the
/// same path as a shutdown drain; idle workers then lease it normally.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RebalanceSettings {
    pub enabled: bool,
    pub cooldown: Duration,
}

impl Default for RebalanceSettings {
    fn default() -> Self {
        Self {
            enabled: true,
            cooldown: Duration::from_secs(30),
        }
    }
}

impl RebalanceSettings {
    /// Read `DSE_WORKER_REBALANCE` and `DSE_WORKER_REBALANCE_COOLDOWN_SECS`; invalid values
    /// fall back to the defaults with a warning.
    pub fn from_env() -> Self {
        let mut out = Self::default();
        if let Ok(v) = std::env::var("DSE_WORKER_REBALANCE") {
            match v.trim().to_ascii_lowercase().as_str() {
                "0" | "false" | "off" | "no" => out.enabled = false,
                "1" | "true" | "on" | "yes" | "" => {}
                other => warn!(value = other, "invalid DSE_WORKER_REBALANCE; keeping it on"),
            }
        }
        if let Ok(v) = std::env::var("DSE_WORKER_REBALANCE_COOLDOWN_SECS") {
            match v.trim().parse::<u64>() {
                Ok(secs) => out.cooldown = Duration::from_secs(secs),
                Err(_) => warn!(
                    value = %v,
                    "invalid DSE_WORKER_REBALANCE_COOLDOWN_SECS; keeping the default"
                ),
            }
        }
        out
    }
}

/// A `cdc_stream` item executing on this worker.
#[derive(Debug, Clone)]
struct RunningStream {
    token: dse_core::FencingToken,
    table: String,
    started: Instant,
    handing_off: bool,
    /// The work item lease could not be renewed (e.g. after a pause): another worker may own the
    /// item now, so this execution is never a handoff candidate.
    lease_lost: bool,
}

type RunningStreams = Arc<std::sync::Mutex<BTreeMap<u64, RunningStream>>>;
type RecentHandoffs = Arc<std::sync::Mutex<BTreeMap<String, Instant>>>;
/// Whether the latest rebalance tick lets this worker lease more `cdc_stream` items.
type AcceptHint = Arc<std::sync::atomic::AtomicBool>;

fn lock_std<T>(m: &std::sync::Mutex<T>) -> std::sync::MutexGuard<'_, T> {
    m.lock().unwrap_or_else(std::sync::PoisonError::into_inner)
}

/// `ceil(tables / live_workers)`.
fn fair_share(tables: usize, live_workers: usize) -> usize {
    tables.div_ceil(live_workers.max(1))
}

/// Workers still heartbeating: registry rows whose last heartbeat is within three heartbeat
/// intervals of the newest one (relative, so clock skew between hosts does not matter). A worker
/// that began shutting down stops heartbeating at once but stays listed until its TTL; counting
/// it would shrink the share and stall the takeover of its streams. `self_id` always counts.
fn live_worker_ids(
    records: &[dse_core::traits::WorkerRecord],
    self_id: &str,
    heartbeat_interval: Duration,
) -> BTreeSet<String> {
    let mut out = BTreeSet::from([self_id.to_string()]);
    let Some(newest) = records.iter().map(|r| r.heartbeat_at).max() else {
        return out;
    };
    let window = chrono::Duration::from_std(heartbeat_interval * 3)
        .unwrap_or_else(|_| chrono::Duration::seconds(30));
    out.extend(
        records
            .iter()
            .filter(|r| newest - r.heartbeat_at <= window)
            .map(|r| r.info.id.clone()),
    );
    out
}

/// Cluster-wide `cdc_stream` balance as seen from one worker, counted from work-queue leases
/// (not from local executions, which may include streams whose lease another worker took).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct Balance {
    tables: usize,
    live: usize,
    share: usize,
    /// Streams leased by this worker.
    own: usize,
    /// Fewest streams leased by any live worker (this one included).
    min_live: usize,
}

impl Balance {
    /// `items`: `(table, active lease owner)` of every not-done `cdc_stream` work item.
    fn compute(items: &[(String, Option<String>)], live: &BTreeSet<String>, self_id: &str) -> Self {
        let tables: BTreeSet<&str> = items.iter().map(|(t, _)| t.as_str()).collect();
        let mut per: BTreeMap<&str, usize> = live.iter().map(|w| (w.as_str(), 0)).collect();
        for (_, owner) in items {
            if let Some(n) = owner.as_deref().and_then(|o| per.get_mut(o)) {
                *n += 1;
            }
        }
        let share = fair_share(tables.len(), live.len());
        Self {
            tables: tables.len(),
            live: live.len(),
            share,
            own: per.get(self_id).copied().unwrap_or(0),
            min_live: per.values().copied().min().unwrap_or(0),
        }
    }

    /// Someone live holds at least two fewer streams than this worker, so moving one helps.
    fn someone_has_room(&self) -> bool {
        self.min_live + 2 <= self.own
    }

    /// `floor(tables / live)`: above this a worker only keeps a stream while nobody has room.
    fn floor(&self) -> usize {
        self.tables / self.live.max(1)
    }

    /// Lease more streams unless a handoff would immediately be due (so a receiver never hands
    /// the stream straight back). Never refuses when nobody else could take the stream, so
    /// items cannot be stranded.
    fn accepts_more(&self) -> bool {
        !self.should_hand_off()
    }

    /// Hand one stream off: above `floor(tables / live)` and another live worker holds at
    /// least two fewer. Each move strictly shrinks the spread, so the cluster converges to
    /// `max - min <= 1` without oscillation.
    fn should_hand_off(&self) -> bool {
        self.own > self.floor() && self.someone_has_room()
    }
}

/// Split id of the stream to hand off when [`Balance::should_hand_off`]: the most recently
/// started one past `cooldown` (least warm state) whose lease is still held, none while one is
/// draining.
fn pick_handoff(
    running: &BTreeMap<u64, RunningStream>,
    balance: &Balance,
    now: Instant,
    cooldown: Duration,
) -> Option<u64> {
    if !balance.should_hand_off() || running.values().any(|r| r.handing_off) {
        return None;
    }
    running
        .iter()
        .filter(|(_, r)| !r.lease_lost && now.saturating_duration_since(r.started) >= cooldown)
        .max_by_key(|(id, r)| (r.started, **id))
        .map(|(id, _)| *id)
}

/// One rebalance tick: compute the balance, publish whether to accept more streams, then ask at
/// most one stream to drain.
async fn rebalance_tick(
    stores: &WorkerStores,
    executor: &dyn JobExecutor,
    (running, recent, accept): (&RunningStreams, &RecentHandoffs, &AcceptHint),
    settings: RebalanceSettings,
    worker_id: &str,
    heartbeat_interval: Duration,
) -> Result<()> {
    use std::sync::atomic::Ordering;
    let Some(inspector) = stores.inspector.as_ref() else {
        return Ok(());
    };
    let live = live_worker_ids(
        &stores.worker_registry.list_workers().await?,
        worker_id,
        heartbeat_interval,
    );
    let items: Vec<(String, Option<String>)> = inspector
        .list_active_work_items(0)
        .await?
        .into_iter()
        .filter(|w| !w.state.is_terminal())
        .filter(|w| is_cdc_stream_split(&w.split))
        .map(|w| {
            let owner = (w.state == dse_core::traits::WorkItemState::Leased)
                .then_some(w.owner)
                .flatten();
            (w.split.table, owner)
        })
        .collect();
    let balance = Balance::compute(&items, &live, worker_id);
    accept.store(balance.accepts_more(), Ordering::Relaxed);
    let now = Instant::now();
    let picked = {
        let mut g = lock_std(running);
        let id = pick_handoff(&g, &balance, now, settings.cooldown);
        id.and_then(|id| {
            g.get_mut(&id).map(|r| {
                // Mark before signalling so the dispatcher requeues even if the job returns
                // before `request_drain` does.
                r.handing_off = true;
                (id, r.table.clone())
            })
        })
    };
    let Some((split_id, table)) = picked else {
        return Ok(());
    };
    if executor.request_drain(&table) {
        lock_std(recent).insert(table.clone(), now);
        info!(
            worker_id,
            table = %table,
            split_id,
            held = balance.own,
            min_live = balance.min_live,
            tables = balance.tables,
            live_workers = balance.live,
            share = balance.share,
            "rebalance: handing off cdc_stream at next safe point"
        );
    } else if let Some(r) = lock_std(running).get_mut(&split_id) {
        r.handing_off = false;
    }
    Ok(())
}

/// Interval of the k8s leader snapshot (`DSE_K8S_SNAPSHOT_INTERVAL_SECS`, default 5).
pub(crate) fn k8s_snapshot_interval() -> Duration {
    std::env::var("DSE_K8S_SNAPSHOT_INTERVAL_SECS")
        .ok()
        .and_then(|v| v.trim().parse::<u64>().ok())
        .filter(|v| *v > 0)
        .map_or(
            dse_coord_k8s::takeover::DEFAULT_SNAPSHOT_INTERVAL,
            Duration::from_secs,
        )
}

/// Leader takeover must restore one work item per CDC table with a non-paused stream schedule.
/// A paused stream still needs an owner to observe resume and re-read its source checkpoint.
pub struct CdcTableReconciler {
    repo: ConfigRepo,
}

impl CdcTableReconciler {
    pub fn new(repo: ConfigRepo) -> Self {
        Self { repo }
    }
}

#[async_trait]
impl dse_coord_k8s::QueueReconciler for CdcTableReconciler {
    fn slot(&self, split: &Split) -> Option<String> {
        is_cdc_stream_split(split).then(|| split.table.clone())
    }

    async fn desired(&self, term: u64) -> Result<Vec<(String, Split)>> {
        let enabled: BTreeSet<String> = self
            .repo
            .list_tables()
            .await?
            .into_iter()
            .map(|v| v.item)
            .filter(|t| t.mode.eq_ignore_ascii_case("cdc"))
            .map(|t| t.name)
            .collect();
        let mut out: BTreeMap<String, Split> = BTreeMap::new();
        let stamp = chrono::DateTime::from_timestamp(i64::try_from(term).unwrap_or(0), 0)
            .unwrap_or_default();
        for v in self.repo.list_schedules().await? {
            let sch = v.item;
            let kind = sch.job_kind.trim().to_ascii_lowercase();
            if sch.paused || !(kind == "cdc_stream" || kind == "cdc") {
                continue;
            }
            let table = sch.sync_table.clone().unwrap_or_else(|| sch.name.clone());
            if !enabled.contains(&table) || out.contains_key(&table) {
                continue;
            }
            let spec = sch.build_job_spec(&table, None)?;
            // Deterministic per (schedule, term): repeated reconcile passes collide.
            let id = dse_jobs::scheduled_job_id(&format!("{}#takeover", sch.name), stamp);
            out.insert(table, spec.into_split(id, id)?);
        }
        Ok(out.into_iter().collect())
    }
}

fn is_cdc_stream_split(split: &Split) -> bool {
    dse_jobs::JobSpec::from_split(split)
        .and_then(std::result::Result::ok)
        .is_some_and(|spec| matches!(spec.action, dse_jobs::JobAction::CdcStream(_)))
}

fn job_kind_for_split(split: &Split) -> &'static str {
    dse_jobs::JobSpec::from_split(split)
        .and_then(std::result::Result::ok)
        .map(|spec| spec.kind_name())
        .unwrap_or("split")
}

/// Register in `WorkerRegistry`, retrying transient errors. With k8s coordination a pod that
/// starts during a leader handover finds no leader to route the RPC to; exiting would only
/// trade the wait for a crash-loop restart. Gives up after three heartbeat TTLs.
async fn register_with_retry(
    stores: &WorkerStores,
    info: &WorkerInfo,
    cfg: &WorkerConfig,
) -> Result<()> {
    let deadline = Instant::now() + cfg.heartbeat_ttl() * 3;
    let pause = cfg.heartbeat_interval().max(Duration::from_millis(100));
    loop {
        match stores
            .worker_registry
            .register(info, cfg.heartbeat_ttl())
            .await
        {
            Ok(()) => return Ok(()),
            Err(e @ (Error::Backend(_) | Error::Busy | Error::StaleToken))
                if Instant::now() + pause < deadline =>
            {
                warn!(worker_id = %info.id, error = %e, "worker registration failed; retrying");
                tokio::time::sleep(pause).await;
            }
            Err(e) => return Err(e),
        }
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

    /// Emit `DSE-012` (`AlertKind::WorkItemFailed`) when a work item fails terminally.
    pub async fn notify_work_item_failed(
        &self,
        worker_id: &str,
        table: &str,
        split_id: u64,
        reason: &str,
    ) {
        let event = AlertKind::WorkItemFailed.render(
            self.lang,
            &AlertContext {
                table: Some(table.to_string()),
                actor: Some(worker_id.to_string()),
                action: Some(format!("split:{split_id}")),
                detail: Some(reason.to_string()),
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
        "webhook" | "teams" => {
            let url = cfg
                .webhook_url
                .as_deref()
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .ok_or_else(|| Error::InvalidInput("missing webhook_url".into()))?;
            let format = if cfg.kind == "teams" {
                dse_ops::WebhookPayloadFormat::Teams
            } else {
                dse_ops::WebhookPayloadFormat::Generic
            };
            Arc::new(
                WebhookNotifier::new(
                    WebhookConfig {
                        name: cfg.name.clone(),
                        url: url.to_string(),
                        secret_ref: cfg.webhook_secret_ref.clone(),
                        timeout_ms: 10_000,
                        extra_headers: BTreeMap::new(),
                    },
                    secrets,
                )?
                .with_payload_format(format),
            )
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
    shutdown_notify: Arc<tokio::sync::Notify>,
    held_leases: Arc<Mutex<BTreeMap<String, EnumeratorLease>>>,
    http_handle: Option<WorkerHttpHandle>,
    heartbeat_task: Option<JoinHandle<()>>,
    scheduler_task: Option<JoinHandle<()>>,
    enumerator_task: Option<JoinHandle<()>>,
    reader_tasks: Vec<JoinHandle<()>>,
    work_renewer_task: JoinHandle<()>,
    abort_active_work: Arc<tokio::sync::Notify>,
}

impl RunningWorker {
    /// Start a worker pod process shell with the given config, stores, executor, and alert router.
    pub async fn start(
        cfg: WorkerConfig,
        stores: WorkerStores,
        executor: Arc<dyn JobExecutor>,
        alerts: WorkerAlertRouter,
    ) -> Result<Self> {
        Self::start_with_rebalance(cfg, stores, executor, alerts, RebalanceSettings::from_env())
            .await
    }

    /// [`Self::start`] with explicit `cdc_stream` [`RebalanceSettings`] instead of the
    /// environment.
    pub async fn start_with_rebalance(
        cfg: WorkerConfig,
        stores: WorkerStores,
        executor: Arc<dyn JobExecutor>,
        alerts: WorkerAlertRouter,
        rebalance: RebalanceSettings,
    ) -> Result<Self> {
        cfg.validate()?;
        let stores = Arc::new(stores);
        let metrics = Arc::new(WorkerMetrics::new(&cfg.worker_id));
        let shutdown = ShutdownSignal::new();
        let shutdown_notify = Arc::new(tokio::sync::Notify::new());

        // 1. Register in WorkerRegistry before advertising readiness
        let info = WorkerInfo {
            id: cfg.worker_id.clone(),
            host: cfg.host.clone(),
            version: env!("CARGO_PKG_VERSION").to_string(),
            capabilities: cfg.capabilities.clone(),
        };
        register_with_retry(&stores, &info, &cfg).await?;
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
            let mut scheduler = LeaderlessScheduler::new(
                ConfigRepo::new(Arc::clone(&stores.config_store)),
                Arc::clone(&stores.trigger_dedup),
                Arc::clone(&stores.work_queue),
                SchedulerConfig::default(),
            );
            if let Some(inspector) = &stores.inspector {
                scheduler = scheduler.with_inspector(Arc::clone(inspector));
            }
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
                let mut discovered_version = None;
                let mut discovered = Vec::<String>::new();
                // Acquire attempts for unowned tables and checkpoint metric reads run at most
                // once per renew interval, not every poll: every worker used to try every
                // table held by a peer each poll, `T × (W - 1) / poll` lease calls per second.
                let mut next_round = tokio::time::Instant::now();
                while !shutdown.is_shutdown() {
                    let round = tokio::time::Instant::now() >= next_round;
                    if round {
                        next_round = tokio::time::Instant::now() + renew_interval;
                    }
                    // Keep the last good discovery on a transient read error.
                    if let Ok(version) = config_repo.config_version().await
                        && discovered_version != Some(version)
                        && let Ok(rows) = config_repo.list_tables().await
                    {
                        discovered = rows
                            .into_iter()
                            .filter(|r| !r.item.paused)
                            .map(|r| r.item.name)
                            .collect();
                        discovered_version = Some(version);
                    }
                    let mut target_tables: BTreeSet<String> =
                        static_tables.iter().cloned().collect();
                    target_tables.extend(discovered.iter().cloned());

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

                    // 4b. Try acquiring leases for unowned target tables. One lease listing per
                    // round skips tables a live peer holds, so the attempts track free tables,
                    // not `T × W`. Without an inspector (or on a read error) try them all.
                    let held_elsewhere: BTreeSet<String> = match (round, stores.inspector.as_ref())
                    {
                        (true, Some(inspector)) => inspector
                            .list_leases(0)
                            .await
                            .map(|leases| {
                                leases
                                    .into_iter()
                                    .filter(|l| l.active && l.owner != worker_id)
                                    // Every backend stores `LeaseStore` keys as `lease:{key}`.
                                    .map(|l| match l.key.strip_prefix("lease:") {
                                        Some(k) => k.to_string(),
                                        None => l.key,
                                    })
                                    .collect()
                            })
                            .unwrap_or_default(),
                        _ => BTreeSet::new(),
                    };
                    for tbl in target_tables.iter().filter(|t| {
                        round && !held_elsewhere.contains(&dse_engine::enumerator_lease_key(t))
                    }) {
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
                        let tick_res = with_session_label(
                            SessionLabel::new("enumerate", &worker_id),
                            executor.enumerate_tick(&tbl, token),
                        )
                        .await;
                        metrics.dec_jobs_running();

                        match tick_res {
                            Ok(Some(batch_size)) => {
                                metrics.set_aimd_batch_size(&tbl, batch_size);
                            }
                            Ok(None) if round => {
                                // Also reflect checkpoint `batch_size_now` if persisted in StateStore
                                if let Ok(Some(cp)) = stores.state_store.load(&tbl).await
                                    && let Some(bs) =
                                        cp.state.get("batch_size_now").and_then(|v| v.as_u64())
                                {
                                    metrics.set_aimd_batch_size(&tbl, bs);
                                }
                            }
                            Ok(None) => {}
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
        // concurrent split tasks via a semaphore + JoinSet, paired with ONE worker-level
        // batched work-lease renewal loop (instead of spawning a renewal task per active split).
        let reader_count = cfg.reader_concurrency.max(1);
        let max_lease_batch = (reader_count / 12).clamp(1, 8);
        let running_streams: RunningStreams = Arc::default();
        let recent_handoffs: RecentHandoffs = Arc::default();
        let accept_hint: AcceptHint = Arc::new(std::sync::atomic::AtomicBool::new(true));
        let active_work_leases: ActiveWorkLeases = Arc::default();
        let work_lease_notify = Arc::new(tokio::sync::Notify::new());
        let non_cdc_failures: Arc<std::sync::Mutex<BTreeMap<u64, u32>>> = Arc::default();
        // Set when a leased `cdc_stream` is handed straight back (cooling or full). The
        // dispatcher then waits one poll interval before leasing again; otherwise it re-leased
        // the same item in a tight loop (one lease + one fail per round trip, and in k8s/s3
        // mode one leader snapshot write per fail) until another worker took it.
        let bounced = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let abort_active_work = Arc::new(tokio::sync::Notify::new());
        let work_renewer_task = {
            let leases = Arc::clone(&active_work_leases);
            let notify = Arc::clone(&work_lease_notify);
            let streams = Arc::clone(&running_streams);
            let stores = Arc::clone(&stores);
            let executor = Arc::clone(&executor);
            let lease_ttl = cfg.lease_ttl();
            let renew_interval = cfg.lease_renew_interval();
            let worker_id = cfg.worker_id.clone();
            let metrics = Arc::clone(&metrics);
            let alerts = alerts.clone();
            tokio::spawn(async move {
                ACTIVE_WORK_LEASE_RENEWAL_TASKS.fetch_add(1, Ordering::SeqCst);
                let _task_guard = WorkLeaseTaskGuard;
                let per_call_timeout = (lease_ttl / 2).max(Duration::from_millis(500));
                loop {
                    let now = tokio::time::Instant::now();
                    let (due, earliest) = {
                        let guard = lock_std(&leases);
                        let mut due = Vec::new();
                        let mut earliest: Option<tokio::time::Instant> = None;
                        for entry in guard.values() {
                            if entry.next_due <= now {
                                due.push((
                                    entry.split_id,
                                    entry.table.clone(),
                                    entry.lease.clone(),
                                    entry.ora_slot.clone(),
                                    entry.dor_slot.clone(),
                                ));
                            } else {
                                earliest = Some(match earliest {
                                    Some(cur) => cur.min(entry.next_due),
                                    None => entry.next_due,
                                });
                            }
                        }
                        (due, earliest)
                    };

                    if !due.is_empty() {
                        let renewal_started = tokio::time::Instant::now();
                        let batch: Vec<dse_core::traits::Lease> =
                            due.iter().map(|d| d.2.clone()).collect();
                        let statements =
                            u32::try_from(batch.len().div_ceil(256).max(1)).unwrap_or(u32::MAX);
                        let mut outcomes: Vec<Option<Result<()>>> = match tokio::time::timeout(
                            per_call_timeout.saturating_mul(statements),
                            stores.work_queue.renew_many(&batch, lease_ttl),
                        )
                        .await
                        {
                            Ok(v) if v.len() == batch.len() => v.into_iter().map(Some).collect(),
                            Ok(_) => batch
                                .iter()
                                .map(|_| {
                                    Some(Err(Error::Backend("renew_many length mismatch".into())))
                                })
                                .collect(),
                            Err(_) => batch.iter().map(|_| None).collect(),
                        };
                        let slots: Vec<_> = due
                            .iter()
                            .filter(|(_, _, _, ora, dor)| ora.is_some() || dor.is_some())
                            .map(|(_, _, _, ora, dor)| (ora.clone(), dor.clone()))
                            .collect();
                        for ((split_id, split_table, lease, _, _), outcome) in
                            due.into_iter().zip(outcomes.drain(..))
                        {
                            let key = (split_id, lease.token);
                            match outcome {
                                Some(Ok(())) => {
                                    if let Some(entry) = lock_std(&leases).get_mut(&key) {
                                        entry.expiry.send_modify(|expiry| {
                                            if *expiry > tokio::time::Instant::now() {
                                                *expiry =
                                                    (*expiry).max(renewal_started + lease_ttl);
                                            }
                                        });
                                        entry.next_due =
                                            tokio::time::Instant::now() + renew_interval;
                                    }
                                }
                                // Fenced: someone else may own the item now.
                                Some(Err(
                                    e @ (Error::StaleToken
                                    | Error::NotFound
                                    | Error::InvalidInput(_)),
                                )) => {
                                    // Already unregistered: the item completed or was handed
                                    // off while this renewal was in flight, so the rejection is
                                    // expected and nothing was lost (no DSE-006, no count).
                                    if lock_std(&leases).remove(&key).is_none() {
                                        continue;
                                    }
                                    let was_stream = lock_std(&streams)
                                        .get_mut(&split_id)
                                        .filter(|r| r.token == lease.token)
                                        .map(|r| r.lease_lost = true)
                                        .is_some();
                                    warn!(
                                        worker_id = %worker_id,
                                        split_id,
                                        table = %split_table,
                                        error = %e,
                                        "work item lease fenced"
                                    );
                                    if was_stream {
                                        executor.request_drain(&split_table);
                                    }
                                    // DSE-006 on the production path (the sticky enumerator
                                    // loop above is skipped there). The alert is sent from its
                                    // own task so a slow channel never delays renewals; each
                                    // fenced item is removed above, so this fires once per item.
                                    metrics.inc_lease_lost();
                                    let alerts = alerts.clone();
                                    let worker_id = worker_id.clone();
                                    let detail =
                                        format!("work item {split_id} lease renewal rejected: {e}");
                                    tokio::spawn(async move {
                                        alerts
                                            .notify_lease_lost(&worker_id, &split_table, &detail)
                                            .await;
                                    });
                                }
                                // Transient (e.g. no leader during a k8s handover) or timeout:
                                // keep the item and retry next interval.
                                Some(Err(e)) => {
                                    warn!(
                                        worker_id = %worker_id,
                                        split_id,
                                        table = %split_table,
                                        error = %e,
                                        "work item lease renew failed; retrying"
                                    );
                                    if let Some(entry) = lock_std(&leases).get_mut(&key) {
                                        entry.next_due =
                                            tokio::time::Instant::now() + renew_interval;
                                    }
                                }
                                None => {
                                    warn!(
                                        worker_id = %worker_id,
                                        split_id,
                                        table = %split_table,
                                        "work item lease renew timed out; retrying"
                                    );
                                    if let Some(entry) = lock_std(&leases).get_mut(&key) {
                                        entry.next_due =
                                            tokio::time::Instant::now() + renew_interval;
                                    }
                                }
                            }
                        }
                        // Concurrency slots renew one by one (a handful per worker); the
                        // work leases, one per table, renew in set-based batches below.
                        for (ora_l, dor_l) in slots {
                            if let Some(l) = &ora_l {
                                let _ = tokio::time::timeout(
                                    per_call_timeout,
                                    stores.concurrency_limiter.renew(l, lease_ttl),
                                )
                                .await;
                            }
                            if let Some(l) = &dor_l {
                                let _ = tokio::time::timeout(
                                    per_call_timeout,
                                    stores.concurrency_limiter.renew(l, lease_ttl),
                                )
                                .await;
                            }
                        }
                        continue;
                    }

                    let wake_at = earliest.unwrap_or_else(|| now + renew_interval);
                    tokio::select! {
                        _ = tokio::time::sleep_until(wake_at) => {}
                        _ = notify.notified() => {}
                    }
                }
            })
        };
        // Cooperative cancel (`dse_jobs::cancel`): one batched read of the cancel records of
        // this worker's running jobs per interval, none while nothing runs.
        let cancel_watcher = dse_jobs::CancelWatcher::new(Arc::clone(&stores.config_store));
        let cancel_task = {
            let watcher = cancel_watcher.clone();
            let shutdown = shutdown.clone();
            let shutdown_notify = Arc::clone(&shutdown_notify);
            let interval = cancel_poll_interval();
            tokio::spawn(async move {
                while !shutdown.is_shutdown() {
                    tokio::select! {
                        _ = tokio::time::sleep(interval) => {}
                        _ = shutdown_notify.notified() => break,
                    }
                    if let Err(e) = watcher.poll_once().await {
                        warn!(error = %e, "cancel request poll failed; retrying next interval");
                    }
                }
            })
        };
        let reader_tasks = {
            let dispatch_bounced = Arc::clone(&bounced);
            let dispatch_cancel = cancel_watcher.clone();
            let dispatch_streams = Arc::clone(&running_streams);
            let dispatch_handoffs = Arc::clone(&recent_handoffs);
            let dispatch_accept = Arc::clone(&accept_hint);
            let dispatch_work_leases = Arc::clone(&active_work_leases);
            let dispatch_work_notify = Arc::clone(&work_lease_notify);
            let dispatch_failures = Arc::clone(&non_cdc_failures);
            let stores = Arc::clone(&stores);
            let metrics = Arc::clone(&metrics);
            let alerts = alerts.clone();
            let executor = Arc::clone(&executor);
            let shutdown = shutdown.clone();
            let poll_interval = cfg.poll_interval();
            let lease_ttl = cfg.lease_ttl();
            let renew_interval = cfg.lease_renew_interval();
            let ora_limit = cfg.oracle_concurrency_limit.max(1);
            let dor_limit = cfg.doris_concurrency_limit.max(1);
            let worker_id = cfg.worker_id.clone();
            let permits = Arc::new(tokio::sync::Semaphore::new(reader_count));
            let abort_active_work = Arc::clone(&abort_active_work);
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
                    if dispatch_bounced.swap(false, std::sync::atomic::Ordering::Relaxed) {
                        tokio::time::sleep(poll_interval).await;
                        continue;
                    }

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
                    let leased_at = tokio::time::Instant::now();
                    let leased = tokio::select! {
                        _ = abort_active_work.notified() => {
                            active.shutdown().await;
                            return;
                        }
                        result = stores.work_queue.lease(&worker_id, requested, lease_ttl) => result,
                    };
                    let leased = match leased {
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
                        let alerts = alerts.clone();
                        let executor = Arc::clone(&executor);
                        let shutdown = shutdown.clone();
                        let worker_id = worker_id.clone();
                        let running_streams = Arc::clone(&dispatch_streams);
                        let recent_handoffs = Arc::clone(&dispatch_handoffs);
                        let accept_hint = Arc::clone(&dispatch_accept);
                        let bounced = Arc::clone(&dispatch_bounced);
                        let active_work_leases = Arc::clone(&dispatch_work_leases);
                        let work_lease_notify = Arc::clone(&dispatch_work_notify);
                        let non_cdc_failures = Arc::clone(&dispatch_failures);
                        let cancel_watcher = dispatch_cancel.clone();
                        let key = (item.split.id, item.lease.token);
                        let (expiry, expiry_rx) =
                            tokio::sync::watch::channel(leased_at + lease_ttl);
                        lock_std(&active_work_leases).insert(
                            key,
                            ActiveWorkLease {
                                split_id: item.split.id,
                                table: item.split.table.clone(),
                                lease: item.lease.clone(),
                                ora_slot: None,
                                dor_slot: None,
                                next_due: leased_at + renew_interval,
                                expiry,
                            },
                        );
                        work_lease_notify.notify_one();
                        let lease_reg = WorkLeaseReg {
                            leases: active_work_leases,
                            notify: work_lease_notify,
                            key,
                            expiry: expiry_rx,
                        };
                        active.spawn(async move {
                            let _permit = permit;
                            // Long-running CdcStream splits bound their own per-operation
                            // Oracle/Doris concurrency and run across hundreds of tables
                            // concurrently, so they do not pin global one-shot concurrency
                            // slots for their entire lifetime.
                            let is_cdc_stream = is_cdc_stream_split(&item.split);

                            // A table this worker just handed off, or any stream while this
                            // worker is above `floor(tables / live)` and another live worker has room, goes
                            // back to the queue for another worker instead of piling up here.
                            if is_cdc_stream && rebalance.enabled {
                                let cooling = {
                                    let mut g = lock_std(&recent_handoffs);
                                    g.retain(|_, at| at.elapsed() < rebalance.cooldown);
                                    g.contains_key(&item.split.table)
                                };
                                let full =
                                    !accept_hint.load(std::sync::atomic::Ordering::Relaxed);
                                if cooling || full {
                                    let _ = stores.work_queue.fail(&item.lease, true).await;
                                    bounced.store(true, std::sync::atomic::Ordering::Relaxed);
                                    return;
                                }
                            }

                            // Every one-shot job runs in its cancel scope; job loops stop at
                            // safe points once the token is set (CDC streams are not cancelled).
                            // Registered before the slot wait: a job cancelled while queued
                            // (or while waiting for a slot) ends without slots or any work.
                            let cancel_reg = if is_cdc_stream {
                                None
                            } else {
                                Some(cancel_watcher.register(item.split.id).await)
                            };
                            let cancel_token = cancel_reg
                                .as_ref()
                                .map(dse_jobs::cancel::CancelRegistration::token)
                                .unwrap_or_default();
                            let stops_before_start =
                                dse_jobs::cancel::cancel_stops_before_start(&item.split);
                            let cancelled_before_start =
                                || stops_before_start && cancel_token.stops_job();

                            let mut ora_slot = None;
                            let mut dor_slot = None;
                            if !is_cdc_stream {
                                let acquired = loop {
                                    if shutdown.is_shutdown() || !lease_reg.is_current() {
                                        break false;
                                    }
                                    if cancelled_before_start() {
                                        break true;
                                    }
                                    let ora = tokio::select! {
                                        biased;
                                        _ = work_lease_lost(lease_reg.expiry.clone()) => break false,
                                        result = stores.concurrency_limiter.acquire(
                                            "oracle:default", &worker_id, ora_limit, lease_ttl
                                        ) => result,
                                    };
                                    let ora = match ora {
                                        Ok(Some(l)) => l,
                                        Ok(None) => {
                                            tokio::time::sleep(poll_interval).await;
                                            continue;
                                        }
                                        Err(e) => {
                                            warn!(worker_id = %worker_id, error = %e, "oracle slot acquire failed");
                                            tokio::time::sleep(poll_interval).await;
                                            continue;
                                        }
                                    };
                                    let doris = tokio::select! {
                                        biased;
                                        _ = work_lease_lost(lease_reg.expiry.clone()) => Err(Error::StaleToken),
                                        result = stores.concurrency_limiter.acquire(
                                            "doris:default", &worker_id, dor_limit, lease_ttl
                                        ) => result,
                                    };
                                    match doris {
                                        Ok(Some(l)) => {
                                            ora_slot = Some(ora);
                                            dor_slot = Some(l);
                                            break true;
                                        }
                                        Ok(None) => {
                                            let _ =
                                                stores.concurrency_limiter.release(&ora).await;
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
                                    if lease_reg.is_current() {
                                        let _ = stores.work_queue.fail(&item.lease, true).await;
                                    }
                                    return;
                                }
                            }

                            if let Some(entry) = lock_std(&lease_reg.leases).get_mut(&lease_reg.key) {
                                entry.ora_slot.clone_from(&ora_slot);
                                entry.dor_slot.clone_from(&dor_slot);
                            }
                            let verified = if is_cdc_stream || cancelled_before_start() {
                                lease_reg.is_current()
                            } else {
                                let renewal_started = tokio::time::Instant::now();
                                let renewed = tokio::select! {
                                    biased;
                                    _ = work_lease_lost(lease_reg.expiry.clone()) => false,
                                    result = stores.work_queue.renew(&item.lease, lease_ttl) => result.is_ok(),
                                };
                                if renewed && let Some(entry) = lock_std(&lease_reg.leases).get_mut(&lease_reg.key) {
                                    entry.expiry.send_modify(|expiry| {
                                        *expiry = (*expiry).max(renewal_started + lease_ttl);
                                    });
                                }
                                renewed && lease_reg.is_current() && !shutdown.is_shutdown()
                            };
                            if !verified {
                                for slot in [&dor_slot, &ora_slot].into_iter().flatten() {
                                    let _ = stores.concurrency_limiter.release(slot).await;
                                }
                                return;
                            }

                            if is_cdc_stream {
                                lock_std(&running_streams).insert(
                                    item.split.id,
                                    RunningStream {
                                        token: item.lease.token,
                                        table: item.split.table.clone(),
                                        started: Instant::now(),
                                        handing_off: false,
                                        lease_lost: false,
                                    },
                                );
                            }
                            let job_kind = job_kind_for_split(&item.split);
                            let job_started = Instant::now();
                            metrics.inc_jobs_running();
                            let res = if cancelled_before_start() {
                                Err(Error::Cancelled(format!(
                                    "{}; stopped before the job started",
                                    cancel_token.reason().unwrap_or_default()
                                )))
                            } else {
                                // Oracle sessions of this job report MODULE 'dse', ACTION
                                // '<job kind>' and CLIENT_IDENTIFIER '<worker id>'.
                                let label = SessionLabel::new(job_kind, &worker_id);
                                let run = with_session_label(
                                    label,
                                    cancel_token.clone().scope(executor.execute_split(&item.split)),
                                );
                                if is_cdc_stream {
                                    run.await
                                } else {
                                    tokio::select! {
                                        biased;
                                        _ = work_lease_lost(lease_reg.expiry.clone()) => Err(Error::StaleToken),
                                        result = run => result,
                                    }
                                }
                            };
                            let job_elapsed = job_started.elapsed();
                            // Any failure after a cancel request ends the job as cancelled: it
                            // must not be retried even if a layer wrapped the error. Not past the
                            // point of no return (a sealed token, a committed swap): that error
                            // keeps its own retryability so swap recovery finishes the job.
                            let res = match res {
                                Err(e)
                                    if cancel_token.stops_job()
                                        && !matches!(e, Error::Cancelled(_)) =>
                                {
                                    Err(Error::Cancelled(format!(
                                        "{}; ended with: {e}",
                                        cancel_token.reason().unwrap_or_default()
                                    )))
                                }
                                other => other,
                            };
                            // A sealed job that failed with a retryable error keeps its request:
                            // the retry runs swap recovery, and stops if no swap happened.
                            let retry_pending = cancel_token.is_sealed()
                                && matches!(
                                    res,
                                    Err(Error::Backend(_)
                                        | Error::Busy
                                        | Error::StaleToken
                                        | Error::Conflict)
                                );
                            if cancel_token.is_cancelled() && !retry_pending {
                                let outcome = res.as_ref().map(|n| *n).map_err(|e| {
                                    Error::Cancelled(e.to_string())
                                });
                                match cancel_watcher
                                    .finish(item.split.id, &cancel_token, &outcome, &worker_id)
                                    .await
                                {
                                    Ok(rec) => info!(
                                        worker_id = %worker_id,
                                        split_id = item.split.id,
                                        table = %item.split.table,
                                        state = rec.as_ref().map_or("unchanged", |r| r.state.as_str()),
                                        "cancel request resolved"
                                    ),
                                    Err(e) => warn!(
                                        worker_id = %worker_id,
                                        split_id = item.split.id,
                                        error = %e,
                                        "failed to record how a cancelled job ended"
                                    ),
                                }
                            }
                            drop(cancel_reg);
                            let drained_on_shutdown = shutdown.is_shutdown();
                            metrics.dec_jobs_running();
                            let handed_off = if is_cdc_stream {
                                let mut streams = lock_std(&running_streams);
                                if streams.get(&item.split.id).is_some_and(|stream| stream.token == item.lease.token) {
                                    streams.remove(&item.split.id).is_some_and(|stream| stream.handing_off)
                                } else {
                                    false
                                }
                            } else {
                                false
                            };

                            lease_reg.clear_slots();
                            if let Some(ref l) = dor_slot {
                                let _ = stores.concurrency_limiter.release(l).await;
                            }
                            if let Some(ref l) = ora_slot {
                                let _ = stores.concurrency_limiter.release(l).await;
                            }

                            match res {
                                Ok(_) if is_cdc_stream && (drained_on_shutdown || handed_off) => {
                                    if let Err(error) = stores.work_queue.fail(&item.lease, true).await {
                                        warn!(worker_id = %worker_id, split_id = item.split.id, %error, "failed to requeue drained split");
                                    }
                                }
                                Ok(_) => {
                                    if !is_cdc_stream {
                                        lock_std(&non_cdc_failures).remove(&item.split.id);
                                    }
                                    if let Err(error) = stores.work_queue.complete(&item.lease).await {
                                        warn!(worker_id = %worker_id, split_id = item.split.id, %error, "split completion could not be recorded");
                                        return;
                                    }
                                    metrics.inc_splits_completed();
                                    metrics.observe_job_duration(job_kind, job_elapsed);
                                    metrics.record_job_last_success(
                                        job_kind,
                                        &item.split.table,
                                        Utc::now().timestamp(),
                                    );
                                }
                                Err(e) => {
                                    metrics.observe_job_duration(job_kind, job_elapsed);
                                    let retryable = matches!(
                                        e,
                                        Error::Backend(_)
                                            | Error::Busy
                                            | Error::StaleToken
                                            | Error::Conflict
                                    );
                                    let mut backoff_delay = None;
                                    if !is_cdc_stream {
                                        if retryable {
                                            let attempts = {
                                                let mut map = lock_std(&non_cdc_failures);
                                                if map.len() >= MAX_TRACKED_NON_CDC_FAILURES
                                                    && !map.contains_key(&item.split.id)
                                                    && let Some(oldest) =
                                                        map.keys().next().copied()
                                                {
                                                    map.remove(&oldest);
                                                }
                                                let count = map.entry(item.split.id).or_insert(0);
                                                *count = count.saturating_add(1);
                                                *count
                                            };
                                            backoff_delay = Some(non_cdc_retry_delay(
                                                item.split.id,
                                                attempts,
                                            ));
                                        } else {
                                            lock_std(&non_cdc_failures).remove(&item.split.id);
                                        }
                                    }
                                    warn!(
                                        worker_id = %worker_id,
                                        split_id = item.split.id,
                                        table = %item.split.table,
                                        retryable,
                                        backoff = ?backoff_delay,
                                        error = %e,
                                        "split execution failed"
                                    );
                                    if let Some(delay) = backoff_delay {
                                        let deadline = tokio::time::Instant::now() + delay;
                                        while !shutdown.is_shutdown()
                                            && tokio::time::Instant::now() < deadline
                                        {
                                            let step = (deadline - tokio::time::Instant::now())
                                                .min(poll_interval.max(Duration::from_millis(50)));
                                            tokio::time::sleep(step).await;
                                        }
                                    }
                                    let reason = (!retryable).then(|| e.to_string());
                                    let _ = stores
                                        .work_queue
                                        .fail_with_reason(
                                            &item.lease,
                                            retryable,
                                            reason.as_deref(),
                                        )
                                        .await;
                                    metrics.inc_splits_failed();
                                    // An operator's cancel is not an incident: no alert.
                                    if let Some(ref detail) = reason
                                        && !matches!(e, Error::Cancelled(_))
                                    {
                                        metrics.inc_splits_failed_terminal();
                                        alerts
                                            .notify_work_item_failed(
                                                &worker_id,
                                                &item.split.table,
                                                item.split.id,
                                                detail,
                                            )
                                            .await;
                                    }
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

                // Drain in-flight splits, or abort and join them before stopping renewal.
                loop {
                    tokio::select! {
                        _ = abort_active_work.notified() => {
                            active.shutdown().await;
                            break;
                        }
                        joined = active.join_next() => {
                            if joined.is_none() {
                                break;
                            }
                        }
                    }
                }
            });
            vec![dispatcher, cancel_task]
        };
        let mut reader_tasks = reader_tasks;
        if rebalance.enabled {
            let stores = Arc::clone(&stores);
            let executor = Arc::clone(&executor);
            let shutdown = shutdown.clone();
            let shutdown_notify = Arc::clone(&shutdown_notify);
            let worker_id = cfg.worker_id.clone();
            let renew_interval = cfg.lease_renew_interval();
            let heartbeat_interval = cfg.heartbeat_interval();
            reader_tasks.push(tokio::spawn(async move {
                // First tick runs after one renew_interval so rebalance readiness is prompt;
                // subsequent ticks use a 15-30 s jittered interval in production.
                let mut seq = 0u64;
                let mut wait = renew_interval;
                while !shutdown.is_shutdown() {
                    tokio::select! {
                        _ = tokio::time::sleep(wait) => {}
                        _ = shutdown_notify.notified() => break,
                    }
                    if shutdown.is_shutdown() {
                        break;
                    }
                    if let Err(e) = rebalance_tick(
                        &stores,
                        executor.as_ref(),
                        (&running_streams, &recent_handoffs, &accept_hint),
                        rebalance,
                        &worker_id,
                        heartbeat_interval,
                    )
                    .await
                    {
                        warn!(worker_id = %worker_id, error = %e, "rebalance tick failed");
                    }
                    seq = seq.wrapping_add(1);
                    wait = rebalance_next_interval(&worker_id, renew_interval, seq);
                }
            }));
        }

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
            shutdown_notify,
            held_leases,
            http_handle: Some(http_handle),
            heartbeat_task: Some(hb_task),
            scheduler_task: Some(sched_task),
            enumerator_task: enum_task,
            reader_tasks,
            work_renewer_task,
            abort_active_work,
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
        self.shutdown_notify.notify_waiters();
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

        let mut dispatcher_pending = true;
        let drained_cleanly = tokio::time::timeout(deadline, async {
            if let Some(t) = enum_task.as_mut() {
                let _ = t.await;
                enum_task = None;
            }
            // Drop each handle once awaited: after a timeout the abort loop below must not
            // poll a finished JoinHandle again (that panics and skips the lease release).
            while let Some(t) = reader_tasks.first_mut() {
                let _ = t.await;
                reader_tasks.remove(0);
                dispatcher_pending = false;
            }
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
            self.abort_active_work.notify_one();
            if dispatcher_pending && !reader_tasks.is_empty() {
                let _ = reader_tasks.remove(0).await;
            }
            for t in reader_tasks.drain(..) {
                t.abort();
                let _ = t.await;
            }
        }

        self.work_renewer_task.abort();
        let _ = self.work_renewer_task.await;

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

#[cfg(test)]
mod rebalance_tests {
    use super::*;

    fn streams(ages_secs: &[u64], now: Instant) -> BTreeMap<u64, RunningStream> {
        ages_secs
            .iter()
            .enumerate()
            .map(|(i, age)| {
                (
                    i as u64,
                    RunningStream {
                        token: 1,
                        table: format!("t{i}"),
                        started: now - Duration::from_secs(*age),
                        handing_off: false,
                        lease_lost: false,
                    },
                )
            })
            .collect()
    }

    fn ids(v: &[&str]) -> BTreeSet<String> {
        v.iter().map(|s| (*s).to_string()).collect()
    }

    /// `owners[i]` leases table `t{i}` (`""` = pending).
    fn balance(owners: &[&str], live: &[&str], me: &str) -> Balance {
        let items: Vec<(String, Option<String>)> = owners
            .iter()
            .enumerate()
            .map(|(i, o)| (format!("t{i}"), (!o.is_empty()).then(|| (*o).to_string())))
            .collect();
        Balance::compute(&items, &ids(live), me)
    }

    #[test]
    fn fair_share_is_ceil_and_tolerates_empty_registry() {
        assert_eq!(fair_share(20, 5), 4);
        assert_eq!(fair_share(21, 5), 5);
        assert_eq!(fair_share(6, 0), 6);
    }

    #[test]
    fn hands_off_youngest_eligible_only_above_floor_with_room() {
        let now = Instant::now() + Duration::from_secs(1000);
        let cd = Duration::from_secs(30);
        // 6 tables, 2 workers: floor 3; 4 vs 2 is max-min == 2, so "a" hands one off,
        // but 3 vs 3 stays put.
        let b4 = balance(&["a", "a", "a", "a", "b", "b"], &["a", "b"], "a");
        assert_eq!(
            pick_handoff(&streams(&[100; 4], now), &b4, now, cd),
            Some(3)
        );
        let b33 = balance(&["a", "a", "a", "b", "b", "b"], &["a", "b"], "a");
        assert_eq!(pick_handoff(&streams(&[100; 3], now), &b33, now, cd), None);
        let b6 = balance(&["a"; 6], &["a", "b"], "a");
        // Stream 2 is the youngest past the cooldown; stream 4 is still cooling.
        let s = streams(&[100, 90, 40, 80, 5, 100], now);
        assert_eq!(pick_handoff(&s, &b6, now, cd), Some(2));
        // Nothing eligible while every stream is cooling down.
        assert_eq!(pick_handoff(&streams(&[1; 6], now), &b6, now, cd), None);
        // Executions whose work lease was lost are never candidates.
        let mut lost = streams(&[100; 6], now);
        for r in lost.values_mut() {
            r.lease_lost = true;
        }
        assert_eq!(pick_handoff(&lost, &b6, now, cd), None);
    }

    /// Chaos seed 4242 (S3): after a SIGSTOP every worker *executed* more than `share + 1`
    /// streams (lost-lease standbys included), every worker refused requeued items and four
    /// tables were stranded. Counting from work leases, someone always accepts.
    #[test]
    fn requeued_streams_are_never_stranded() {
        // 20 tables, 3 live workers (share 7): w1 8, w2 8, w3 0 by lease, 4 pending.
        let mut owners = vec!["w1"; 8];
        owners.extend(vec!["w2"; 8]);
        owners.extend(vec![""; 4]);
        let live = ["w1", "w2", "w3"];
        let w1 = balance(&owners, &live, "w1");
        let w3 = balance(&owners, &live, "w3");
        assert_eq!((w1.share, w1.own, w1.min_live), (7, 8, 0));
        assert!(!w1.accepts_more(), "w1 is above floor and w3 has room");
        assert!(w3.accepts_more());
        // Nobody has room: accept rather than strand.
        let full = balance(&["a", "a", "b", "b", "c", "c", ""], &["a", "b", "c"], "a");
        assert_eq!(full.share, 3);
        assert!(full.accepts_more());
        // Above the floor but nobody has room: no handoff.
        let even = balance(&["a", "a", "a", "b", "b", "b"], &["a", "b"], "a");
        assert!(!even.should_hand_off());
    }

    #[test]
    fn dead_owners_do_not_count() {
        // "gone" is not live: its leases are ignored and it is not the minimum.
        let b = balance(&["a", "a", "a", "gone", "gone"], &["a", "b"], "a");
        assert_eq!(
            (b.tables, b.live, b.share, b.own, b.min_live),
            (5, 2, 3, 3, 0)
        );
    }

    #[test]
    fn stale_heartbeats_do_not_count_as_live() {
        let t = Utc::now();
        let rec = |id: &str, ago: i64| dse_core::traits::WorkerRecord {
            info: WorkerInfo {
                id: id.into(),
                host: String::new(),
                version: String::new(),
                capabilities: vec![],
            },
            started_at: t,
            heartbeat_at: t - chrono::Duration::seconds(ago),
            expires_at: t,
        };
        let hb = Duration::from_secs(2);
        let recs = [rec("a", 0), rec("b", 5), rec("c", 7), rec("me", 9)];
        assert_eq!(live_worker_ids(&recs, "me", hb), ids(&["a", "b", "me"]));
        assert_eq!(
            live_worker_ids(&recs[..2], "me", hb),
            ids(&["a", "b", "me"])
        );
        assert_eq!(live_worker_ids(&[], "me", hb), ids(&["me"]));
    }

    #[test]
    fn one_handoff_at_a_time() {
        let now = Instant::now() + Duration::from_secs(1000);
        let mut s = streams(&[100; 6], now);
        s.get_mut(&0).unwrap().handing_off = true;
        let b = balance(&["a"; 6], &["a", "b"], "a");
        assert_eq!(pick_handoff(&s, &b, now, Duration::ZERO), None);
    }

    /// Per worker lease counts as a [`Balance`] seen from worker `me`.
    fn bal(counts: &[usize], pending: usize, me: usize) -> Balance {
        let live: Vec<String> = (0..counts.len()).map(|i| format!("w{i}")).collect();
        let mut owners: Vec<String> = Vec::new();
        for (i, n) in counts.iter().enumerate() {
            owners.extend(std::iter::repeat_n(live[i].clone(), *n));
        }
        owners.extend(std::iter::repeat_n(String::new(), pending));
        let o: Vec<&str> = owners.iter().map(String::as_str).collect();
        let l: Vec<&str> = live.iter().map(String::as_str).collect();
        balance(&o, &l, &live[me])
    }

    /// Round simulation: every worker hands off at most one stream per round, then one pending
    /// item goes to the first accepting worker in a rotating order. Returns the number of
    /// handoffs; panics if it does not settle.
    fn converge(mut counts: Vec<usize>, mut pending: usize) -> usize {
        let n = counts.len();
        let mut moves = 0;
        for round in 0..200 {
            let mut changed = false;
            for w in 0..n {
                if bal(&counts, pending, w).should_hand_off() {
                    counts[w] -= 1;
                    pending += 1;
                    moves += 1;
                    changed = true;
                }
            }
            for k in 0..n {
                let w = (k + round) % n;
                if pending > 0 && bal(&counts, pending, w).accepts_more() {
                    counts[w] += 1;
                    pending -= 1;
                    changed = true;
                }
            }
            if !changed {
                break;
            }
        }
        assert_eq!(pending, 0, "stranded items: {counts:?}");
        let (max, min) = (counts.iter().max().unwrap(), counts.iter().min().unwrap());
        assert!(max - min <= 1, "not converged: {counts:?}");
        moves
    }

    #[test]
    fn stable_distributions_do_not_hand_off() {
        for counts in [&[4, 4, 4, 4, 4][..], &[3, 3, 2, 2, 2], &[1, 0, 0], &[3, 3]] {
            for me in 0..counts.len() {
                assert!(!bal(counts, 0, me).should_hand_off(), "{counts:?} w{me}");
            }
        }
    }

    #[test]
    fn rebalance_converges_without_ping_pong() {
        let cases: [(&[usize], usize); 8] = [
            (&[2, 3, 2, 0, 3], 0),
            (&[3, 3, 3, 2, 0], 0),
            (&[10, 10, 0, 0, 0], 0),
            (&[20, 0, 0, 0, 0], 0),
            (&[7, 7, 6, 0, 0], 0),
            (&[5, 5, 0], 0),
            (&[3, 3, 3, 0, 0], 2),
            (&[1, 1, 0, 0, 0], 0),
        ];
        for (counts, pending) in cases {
            let total: usize = counts.iter().sum::<usize>() + pending;
            let moves = converge(counts.to_vec(), pending);
            // Bounded: a pending item may land on a non-minimum worker first, so some move twice.
            assert!(
                moves <= 2 * total,
                "{counts:?}: {moves} moves for {total} tables"
            );
        }
        assert_eq!(bal(&[2, 3, 2, 0, 3], 0, 1).floor(), 2);
        assert!(bal(&[2, 3, 2, 0, 3], 0, 1).should_hand_off());
        assert!(bal(&[3, 3, 3, 2, 0], 0, 0).should_hand_off());
        assert!(bal(&[3, 3, 3, 2, 0], 0, 3).accepts_more());
        assert!(!bal(&[4, 4, 4, 4, 0], 0, 0).accepts_more());
    }
}
