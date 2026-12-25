//! Tier 0 coordination-store load budgets for a simulated worker cluster (see "Backend load
//! budgets" in `docs/testing.md`).
//!
//! Real `RunningWorker`s (heartbeat, scheduler, work-queue dispatcher, per-item renewals and
//! rebalancing) share one in-memory `Local` store behind [`Counting`], which counts every trait
//! call. Each call is one PG transaction or SQLite `BEGIN IMMEDIATE` (see the statement table
//! in the docs), and in k8s/s3 mode one routed leader call. The cluster runs for simulated
//! minutes on Tokio virtual time (`start_paused`), so the whole file takes about a second.
use async_trait::async_trait;
use chrono::{DateTime, Utc};
use dse_coord_local::Local;
use dse_core::traits::*;
use dse_core::{Error, Result, Split};
use dse_ops::EnvSecretProvider;
use dse_server::ConfigRepo;
use dse_worker::{
    JobExecutor, RebalanceSettings, RunningWorker, WorkerAlertRouter, WorkerConfig, WorkerStores,
};
use serde_json::Value;
use std::collections::{BTreeMap, BTreeSet};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::time::Instant;

// ---------------------------------------------------------------------------
// Counting, fault-injecting coordination store
// ---------------------------------------------------------------------------

/// Wraps every coordination trait of [`Local`], counts calls by `Trait::method` and, while
/// `failing`, rejects them all with a retryable backend error (a PG or SQLite outage).
#[derive(Default)]
struct Counting {
    inner: Local,
    calls: Mutex<BTreeMap<&'static str, u64>>,
    failing: AtomicBool,
}

impl Counting {
    fn hit(&self, op: &'static str) -> Result<()> {
        *self
            .calls
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .entry(op)
            .or_default() += 1;
        if self.failing.load(Ordering::SeqCst) {
            return Err(Error::Backend("injected coordination outage".into()));
        }
        Ok(())
    }

    fn snapshot(&self) -> BTreeMap<&'static str, u64> {
        self.calls
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .clone()
    }

    fn total(&self) -> u64 {
        self.snapshot().values().sum()
    }
}

#[async_trait]
impl LeaseStore for Counting {
    async fn acquire(&self, key: &str, owner: &str, ttl: Duration) -> Result<Option<Lease>> {
        self.hit("LeaseStore::acquire")?;
        LeaseStore::acquire(&self.inner, key, owner, ttl).await
    }
    async fn renew(&self, lease: &Lease, ttl: Duration) -> Result<()> {
        self.hit("LeaseStore::renew")?;
        LeaseStore::renew(&self.inner, lease, ttl).await
    }
    async fn release(&self, lease: &Lease) -> Result<()> {
        self.hit("LeaseStore::release")?;
        LeaseStore::release(&self.inner, lease).await
    }
}

#[async_trait]
impl LeaderElection for Counting {
    async fn campaign(&self, owner: &str, ttl: Duration) -> Result<Option<Lease>> {
        self.hit("LeaderElection::campaign")?;
        self.inner.campaign(owner, ttl).await
    }
    async fn renew(&self, lease: &Lease, ttl: Duration) -> Result<()> {
        self.hit("LeaderElection::renew")?;
        LeaderElection::renew(&self.inner, lease, ttl).await
    }
    async fn resign(&self, lease: &Lease) -> Result<()> {
        self.hit("LeaderElection::resign")?;
        self.inner.resign(lease).await
    }
}

#[async_trait]
impl WorkQueue for Counting {
    async fn enqueue(&self, split: Split) -> Result<()> {
        self.hit("WorkQueue::enqueue")?;
        self.inner.enqueue(split).await
    }
    async fn lease(&self, worker: &str, n: usize, ttl: Duration) -> Result<Vec<LeasedSplit>> {
        self.hit("WorkQueue::lease")?;
        self.inner.lease(worker, n, ttl).await
    }
    async fn renew(&self, lease: &Lease, ttl: Duration) -> Result<()> {
        self.hit("WorkQueue::renew")?;
        WorkQueue::renew(&self.inner, lease, ttl).await
    }
    async fn complete(&self, lease: &Lease) -> Result<()> {
        self.hit("WorkQueue::complete")?;
        self.inner.complete(lease).await
    }
    async fn fail(&self, lease: &Lease, retryable: bool) -> Result<()> {
        self.hit("WorkQueue::fail")?;
        self.inner.fail(lease, retryable).await
    }
    async fn item_state(&self, split_id: u64) -> Result<Option<WorkItemState>> {
        self.hit("WorkQueue::item_state")?;
        self.inner.item_state(split_id).await
    }
    async fn cancel_pending(&self, split_id: u64, reason: &str) -> Result<bool> {
        self.hit("WorkQueue::cancel_pending")?;
        self.inner.cancel_pending(split_id, reason).await
    }
}

#[async_trait]
impl TriggerDedup for Counting {
    async fn claim(&self, schedule: &str, fire_at: DateTime<Utc>) -> Result<bool> {
        self.hit("TriggerDedup::claim")?;
        self.inner.claim(schedule, fire_at).await
    }
}

#[async_trait]
impl ConcurrencyLimiter for Counting {
    async fn acquire(
        &self,
        scope: &str,
        owner: &str,
        limit: usize,
        ttl: Duration,
    ) -> Result<Option<Lease>> {
        self.hit("ConcurrencyLimiter::acquire")?;
        ConcurrencyLimiter::acquire(&self.inner, scope, owner, limit, ttl).await
    }
    async fn renew(&self, lease: &Lease, ttl: Duration) -> Result<()> {
        self.hit("ConcurrencyLimiter::renew")?;
        ConcurrencyLimiter::renew(&self.inner, lease, ttl).await
    }
    async fn release(&self, lease: &Lease) -> Result<()> {
        self.hit("ConcurrencyLimiter::release")?;
        ConcurrencyLimiter::release(&self.inner, lease).await
    }
}

#[async_trait]
impl StateStore for Counting {
    async fn load(&self, table: &str) -> Result<Option<Checkpoint>> {
        self.hit("StateStore::load")?;
        self.inner.load(table).await
    }
    async fn save_batch(&self, updates: &[Checkpoint]) -> Result<()> {
        self.hit("StateStore::save_batch")?;
        self.inner.save_batch(updates).await
    }
}

#[async_trait]
impl ConfigStore for Counting {
    async fn get(&self, key: &str) -> Result<Option<ConfigEntry>> {
        self.hit("ConfigStore::get")?;
        self.inner.get(key).await
    }
    async fn get_many(&self, keys: &[String]) -> Result<Vec<Option<ConfigEntry>>> {
        self.hit("ConfigStore::get_many")?;
        self.inner.get_many(keys).await
    }
    async fn put(&self, key: &str, expected: Option<u64>, value: Value) -> Result<ConfigEntry> {
        self.hit("ConfigStore::put")?;
        self.inner.put(key, expected, value).await
    }
    async fn config_version(&self) -> Result<u64> {
        self.hit("ConfigStore::config_version")?;
        self.inner.config_version().await
    }
}

#[async_trait]
impl WorkerRegistry for Counting {
    async fn register(&self, info: &WorkerInfo, ttl: Duration) -> Result<()> {
        self.hit("WorkerRegistry::register")?;
        self.inner.register(info, ttl).await
    }
    async fn heartbeat(&self, worker_id: &str, ttl: Duration) -> Result<()> {
        self.hit("WorkerRegistry::heartbeat")?;
        self.inner.heartbeat(worker_id, ttl).await
    }
    async fn deregister(&self, worker_id: &str) -> Result<()> {
        self.hit("WorkerRegistry::deregister")?;
        self.inner.deregister(worker_id).await
    }
    async fn list_workers(&self) -> Result<Vec<WorkerRecord>> {
        self.hit("WorkerRegistry::list_workers")?;
        WorkerRegistry::list_workers(&self.inner).await
    }
}

#[async_trait]
impl RuntimeInspector for Counting {
    async fn list_work_items(&self, limit: usize) -> Result<Vec<WorkItemInfo>> {
        self.hit("RuntimeInspector::list_work_items")?;
        self.inner.list_work_items(limit).await
    }
    async fn list_leases(&self, limit: usize) -> Result<Vec<LeaseInfo>> {
        self.hit("RuntimeInspector::list_leases")?;
        self.inner.list_leases(limit).await
    }
    async fn current_leader(&self) -> Result<Option<LeaseInfo>> {
        self.hit("RuntimeInspector::current_leader")?;
        self.inner.current_leader().await
    }
    async fn list_workers(&self) -> Result<Vec<WorkerRecord>> {
        self.hit("RuntimeInspector::list_workers")?;
        RuntimeInspector::list_workers(&self.inner).await
    }
    async fn list_checkpoint_tables(&self) -> Result<Vec<String>> {
        self.hit("RuntimeInspector::list_checkpoint_tables")?;
        self.inner.list_checkpoint_tables().await
    }
}

fn stores(c: &Arc<Counting>) -> WorkerStores {
    let mut s = WorkerStores::from_local(Arc::new(Local::default()));
    s.config_store = c.clone() as _;
    s.lease_store = c.clone() as _;
    s.leader_election = c.clone() as _;
    s.work_queue = c.clone() as _;
    s.trigger_dedup = c.clone() as _;
    s.concurrency_limiter = c.clone() as _;
    s.worker_registry = c.clone() as _;
    s.state_store = c.clone() as _;
    s.inspector = Some(c.clone() as _);
    s
}

// ---------------------------------------------------------------------------
// Simulated CDC streams
// ---------------------------------------------------------------------------

/// Runs each `cdc_stream` until the runtime asks it to drain (rebalance) or shuts down. The
/// per-stream pipeline traffic (checkpoints, control polls) is budgeted separately; this
/// models the runtime around it, as `PipelineJobExecutor` does.
#[derive(Default)]
struct FakeCdc {
    drain: Mutex<BTreeSet<String>>,
    stop: AtomicBool,
    wake: tokio::sync::Notify,
}

#[async_trait]
impl JobExecutor for FakeCdc {
    async fn execute_split(&self, split: &Split) -> Result<u64> {
        loop {
            // Register before checking, so a drain between the check and the wait is not lost.
            let woken = self.wake.notified();
            if self.stop.load(Ordering::SeqCst)
                || self
                    .drain
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner)
                    .remove(&split.table)
            {
                return Ok(0);
            }
            woken.await;
        }
    }
    fn manages_enumerator_leases(&self) -> bool {
        true
    }
    fn request_drain(&self, table: &str) -> bool {
        self.drain
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .insert(table.to_string());
        self.wake.notify_waiters();
        true
    }
    fn on_shutdown(&self) {
        self.stop.store(true, Ordering::SeqCst);
        self.wake.notify_waiters();
    }
}

/// Production timings (heartbeat 5 s, lease TTL 15 s, renew 5 s, poll 200 ms).
fn worker_config(id: &str) -> WorkerConfig {
    WorkerConfig {
        worker_id: id.to_string(),
        health_bind: "127.0.0.1:0".into(),
        reader_concurrency: 128,
        shutdown_deadline_secs: 5,
        ..Default::default()
    }
}

const WORKERS: usize = 3;
const RUN: Duration = Duration::from_secs(60);
const HEARTBEAT: f64 = 5.0;
const RENEW: f64 = 5.0;
const POLL: f64 = 0.2;
const SCHED_TICK: f64 = 1.0;

/// Documented coordination budget in calls per second for `t` CDC tables and `w` workers:
/// per worker one heartbeat per 5 s, one idle work-queue poll per 200 ms, one scheduler
/// version probe per second and two rebalance reads per 5 s; per table one work-item renewal
/// per 5 s. Handoffs add a bounded number of `fail` + `lease` calls. Nothing is `T × W`.
fn budget(t: usize, w: usize) -> f64 {
    let per_worker = 1.0 / HEARTBEAT + 1.0 / POLL + 1.0 / SCHED_TICK + 2.0 / RENEW;
    w as f64 * per_worker * 1.1 + t as f64 / RENEW * 1.1 + 2.0
}

struct Run {
    calls: BTreeMap<&'static str, u64>,
    secs: f64,
    outage_rate: Option<f64>,
    healthy_rate: f64,
}

/// Enqueue `tables` streams, start worker 0, add the other workers after 5 s (so rebalance
/// hands streams off), and run for `run`. With `outage = (from, len)`, measure the healthy rate
/// over `[from - len, from)` and fail the store over `[from, from + len)`.
///
/// Rebalance runs with a zero cooldown: the runtime measures the cooldown with
/// `std::time::Instant`, which does not advance under virtual time. Each simulated second
/// costs about 1 ms of wall time per timer wake-up, so runs are kept to about a minute.
async fn simulate(tables: usize, run: Duration, outage: Option<(Duration, Duration)>) -> Run {
    let store = Arc::new(Counting::default());
    for t in 0..tables {
        let spec = dse_jobs::JobSpec::new(
            format!("t{t:04}"),
            dse_jobs::JobAction::CdcStream(Default::default()),
        );
        store
            .enqueue(spec.into_split(10_000 + t as u64, 1).unwrap())
            .await
            .unwrap();
    }
    let started = Instant::now();
    let mut workers = Vec::new();
    for w in 0..WORKERS {
        if w == 1 {
            tokio::time::sleep(Duration::from_secs(5)).await;
        }
        let alerts = WorkerAlertRouter::new(
            ConfigRepo::new(store.clone() as _),
            vec![],
            Arc::new(EnvSecretProvider::new()),
        );
        let worker = RunningWorker::start_with_rebalance(
            worker_config(&format!("worker-{w}")),
            stores(&store),
            Arc::new(FakeCdc::default()),
            alerts,
            RebalanceSettings {
                enabled: true,
                cooldown: Duration::ZERO,
            },
        )
        .await
        .unwrap();
        workers.push(worker);
    }
    let mut outage_rate = None;
    let mut healthy_rate = 0.0;
    if let Some((from, len)) = outage {
        tokio::time::sleep_until(started + from - len).await;
        let before = store.total();
        tokio::time::sleep(len).await;
        healthy_rate = (store.total() - before) as f64 / len.as_secs_f64();
        store.failing.store(true, Ordering::SeqCst);
        let before = store.total();
        tokio::time::sleep(len).await;
        outage_rate = Some((store.total() - before) as f64 / len.as_secs_f64());
        store.failing.store(false, Ordering::SeqCst);
    }
    tokio::time::sleep_until(started + run).await;
    let secs = started.elapsed().as_secs_f64();
    let calls = store.snapshot();
    // Every stream is still owned after the run (no item stranded by the outage or handoffs).
    let leased = store
        .inner
        .list_work_items(0)
        .await
        .unwrap()
        .into_iter()
        .filter(|w| w.state == WorkItemState::Leased)
        .count();
    assert_eq!(leased, tables, "every stream keeps an owner");
    for w in workers {
        w.shutdown().await.unwrap();
    }
    Run {
        calls,
        secs,
        outage_rate,
        healthy_rate,
    }
}

fn rate(run: &Run) -> f64 {
    run.calls.values().sum::<u64>() as f64 / run.secs
}

/// Steady state with handoffs: total coordination calls per second stay under
/// [`budget`], and doubling the tables adds at most the per-table renewal cost (linear).
#[tokio::test(start_paused = true)]
async fn cluster_coordination_rate_stays_within_budget_and_is_linear_in_tables() {
    let small = simulate(50, RUN, None).await;
    let large = simulate(100, RUN, None).await;
    for (t, run) in [(50, &small), (100, &large)] {
        let r = rate(run);
        let b = budget(t, WORKERS);
        eprintln!("{t} tables: {r:.1} calls/s (budget {b:.1}) {:?}", run.calls);
        assert!(
            r <= b,
            "{t} tables × {WORKERS} workers: {r:.1} calls/s over budget {b:.1}: {:#?}",
            run.calls
        );
        // Handoff traffic is bounded: a stream handed back (cooling or full) costs one
        // `fail` and the dispatcher then waits a poll interval instead of re-leasing it.
        let fails = run.calls.get("WorkQueue::fail").copied().unwrap_or(0) as f64;
        assert!(
            fails <= t as f64,
            "{t} tables: {fails} requeues in {:.0} s",
            run.secs
        );
    }
    let extra = rate(&large) - rate(&small);
    assert!(
        extra <= 50.0 / RENEW * 1.3,
        "50 more tables added {extra:.1} calls/s; expected about {:.1}",
        50.0 / RENEW
    );
    assert!(rate(&large) / rate(&small) <= 2.0, "superlinear growth");
}

/// A 15 s PG/SQLite outage: every loop keeps its fixed interval (heartbeat, poll, renew,
/// scheduler), so the attempted call rate during the outage must not exceed the healthy rate
/// before it (no retry storm), and every stream still has an owner afterwards.
#[tokio::test(start_paused = true)]
async fn coordination_outage_does_not_amplify_requests() {
    let len = Duration::from_secs(15);
    let run = simulate(50, RUN + len, Some((Duration::from_secs(45), len))).await;
    let outage = run.outage_rate.unwrap();
    eprintln!(
        "healthy {:.1} calls/s, outage {outage:.1} calls/s",
        run.healthy_rate
    );
    assert!(
        outage <= run.healthy_rate * 1.1 + 1.0,
        "outage {outage:.1} calls/s vs healthy {:.1} calls/s: {:#?}",
        run.healthy_rate,
        run.calls
    );
    assert!(outage <= budget(50, WORKERS));
}

/// A worker above its fair share (a live peer has room) must hand new streams back, but not in
/// a tight loop: after each bounce the dispatcher waits a poll interval. Budget: at most one
/// `fail` per two poll intervals for a stream nobody else picks up (before the fix it was one
/// per lease round trip, and in k8s/s3 mode each `fail` writes a full leader snapshot).
#[tokio::test(start_paused = true)]
async fn full_worker_hands_streams_back_at_most_once_per_two_polls() {
    let store = Arc::new(Counting::default());
    for t in 0..10u64 {
        let spec = dse_jobs::JobSpec::new(
            format!("t{t:04}"),
            dse_jobs::JobAction::CdcStream(Default::default()),
        );
        store
            .enqueue(spec.into_split(20_000 + t, 1).unwrap())
            .await
            .unwrap();
    }
    // A live peer with no runtime: it has room (0 streams) but never leases.
    let peer = WorkerInfo {
        id: "worker-peer".into(),
        host: "peer".into(),
        version: "test".into(),
        capabilities: vec![],
    };
    store
        .register(&peer, Duration::from_secs(3600))
        .await
        .unwrap();
    let alerts = WorkerAlertRouter::new(
        ConfigRepo::new(store.clone() as _),
        vec![],
        Arc::new(EnvSecretProvider::new()),
    );
    let worker = RunningWorker::start_with_rebalance(
        worker_config("worker-0"),
        stores(&store),
        Arc::new(FakeCdc::default()),
        alerts,
        // A long (real-time) cooldown disables handoffs; only the "full" check remains.
        RebalanceSettings {
            enabled: true,
            cooldown: Duration::from_secs(3600),
        },
    )
    .await
    .unwrap();
    // The first rebalance tick (one renew interval) marks the worker full: 10 > share 5.
    tokio::time::sleep(Duration::from_secs(6)).await;
    let spec = dse_jobs::JobSpec::new("late", dse_jobs::JobAction::CdcStream(Default::default()));
    store
        .enqueue(spec.into_split(29_999, 1).unwrap())
        .await
        .unwrap();
    let before = store.snapshot();
    let window = Duration::from_secs(20);
    tokio::time::sleep(window).await;
    let after = store.snapshot();
    let delta = |k: &str| after.get(k).copied().unwrap_or(0) - before.get(k).copied().unwrap_or(0);
    let fails = delta("WorkQueue::fail");
    let leases = delta("WorkQueue::lease");
    eprintln!("bounces {fails}, lease polls {leases} in {window:?}");
    assert!(fails >= 1, "the full worker must hand the stream back");
    let max_bounces = (window.as_secs_f64() / (2.0 * POLL)).ceil() as u64 + 2;
    assert!(
        fails <= max_bounces,
        "{fails} bounces in {window:?}, budget {max_bounces}"
    );
    assert!(
        leases as f64 <= window.as_secs_f64() / POLL + 2.0,
        "{leases} lease polls in {window:?}"
    );
    worker.shutdown().await.unwrap();
}

/// Executor that leaves enumerator leases to the runtime (`StubJobExecutor`-style), so the
/// runtime's per-table enumerator loop runs for every static table.
struct EnumeratorOnly;

#[async_trait]
impl JobExecutor for EnumeratorOnly {
    async fn execute_split(&self, _split: &Split) -> Result<u64> {
        Ok(0)
    }
}

/// Built-in enumerator loop with `T` static tables on `W` workers. Budget per worker per renew
/// interval: one lease listing, one checkpoint read per held table, and acquire attempts only
/// for tables no live peer holds; plus one background renewal per held lease. Before the fix
/// every worker tried to acquire every peer-held table on every 200 ms poll
/// (`5·T·(W - 1)` calls/s) and read every held checkpoint each poll (`5·T` calls/s).
#[tokio::test(start_paused = true)]
async fn enumerator_loop_lease_calls_track_tables_not_tables_times_workers() {
    let mut per_table = Vec::new();
    for tables in [50usize, 100] {
        let store = Arc::new(Counting::default());
        let names: Vec<String> = (0..tables).map(|t| format!("e{t:04}")).collect();
        let mut workers = Vec::new();
        for w in 0..WORKERS {
            let alerts = WorkerAlertRouter::new(
                ConfigRepo::new(store.clone() as _),
                vec![],
                Arc::new(EnvSecretProvider::new()),
            );
            let mut cfg = worker_config(&format!("enum-{w}"));
            cfg.tables = names.clone();
            workers.push(
                RunningWorker::start_with_rebalance(
                    cfg,
                    stores(&store),
                    Arc::new(EnumeratorOnly),
                    alerts,
                    RebalanceSettings {
                        enabled: false,
                        cooldown: Duration::ZERO,
                    },
                )
                .await
                .unwrap(),
            );
        }
        // Startup: each worker's first round may try every table once before any lease
        // exists, so at most `W × T` attempts. Measure the steady state after one renew
        // interval.
        tokio::time::sleep(Duration::from_secs_f64(RENEW + 1.0)).await;
        let warm = store.snapshot();
        let started = Instant::now();
        tokio::time::sleep(RUN).await;
        let secs = started.elapsed().as_secs_f64();
        let end = store.snapshot();
        for w in workers {
            w.shutdown().await.unwrap();
        }
        let get = |m: &BTreeMap<&'static str, u64>, k: &str| m.get(k).copied().unwrap_or(0) as f64;
        let delta = |k: &str| get(&end, k) - get(&warm, k);
        eprintln!("{tables} tables: {end:?}");
        assert!(
            get(&warm, "LeaseStore::acquire") <= (WORKERS * tables) as f64,
            "startup acquire attempts above W × T"
        );
        let acquires = delta("LeaseStore::acquire");
        let loads = delta("StateStore::load");
        let listings = delta("RuntimeInspector::list_leases");
        assert!(
            acquires <= tables as f64 / 10.0,
            "{tables} tables: {acquires} acquire attempts in {secs:.0} s of steady state; \
             peer-held tables must be skipped"
        );
        let rounds = secs / RENEW + 1.0;
        assert!(
            listings <= WORKERS as f64 * rounds,
            "{listings} lease listings"
        );
        assert!(
            loads <= tables as f64 * rounds,
            "{loads} checkpoint reads: at most one per held table per renew interval"
        );
        let enumerator = acquires + loads + listings + delta("LeaseStore::renew");
        let budget = (WORKERS as f64 + 2.0 * tables as f64) / RENEW * 1.2;
        assert!(
            enumerator / secs <= budget,
            "{tables} tables: enumerator {:.1} calls/s over budget {budget:.1}",
            enumerator / secs
        );
        per_table.push(enumerator / secs / tables as f64);
    }
    assert!(
        per_table[1] <= per_table[0] * 1.1,
        "per-table enumerator cost must not grow with tables: {per_table:?}"
    );
}

fn table_config_json(name: &str, capture: &dse_core::CdcCaptureSpec) -> Value {
    serde_json::json!({
        "name": name, "source": "src", "mode": "cdc", "src_table": name, "cdc_table": null,
        "uk_cols": ["ID"], "seq_column": null, "group_commit": "off",
        "two_phase_commit": false, "paused": false, "cdc_capture": capture,
    })
}

/// The capture-config watch of every running stream: 3000 tables on 3 workers, each stream
/// asking every interval, must cost one `config_version` read per worker per interval while
/// nothing changes, and a bounded number of batched reads per worker (not one per table) when
/// the version moves.
#[tokio::test(start_paused = true)]
async fn capture_config_watch_reads_are_per_worker_not_per_table() {
    const TABLES: usize = 3000;
    const WORKERS: usize = 3;
    let interval = Duration::from_secs(30);
    let store = Arc::new(Counting::default());
    let serial = dse_core::CdcCaptureSpec::default();
    for i in 0..TABLES {
        let name = format!("t{i:04}");
        store
            .inner
            .put(
                &dse_pipeline::control::sync_table_config_key(&name),
                None,
                table_config_json(&name, &serial),
            )
            .await
            .unwrap();
    }
    let caches: Vec<_> = (0..WORKERS)
        .map(|_| dse_worker::CaptureConfigCache::new(store.clone() as _, interval))
        .collect();
    let tables_of = |w: usize| (0..TABLES).filter(move |i| i % WORKERS == w);
    let config_reads = |s: &Counting| -> u64 {
        s.snapshot()
            .iter()
            .filter(|(k, _)| k.starts_with("ConfigStore::") && **k != "ConfigStore::put")
            .map(|(_, v)| *v)
            .sum()
    };
    let round = || async {
        for (w, cache) in caches.iter().enumerate() {
            for i in tables_of(w) {
                cache.cdc_capture(&format!("t{i:04}")).await.unwrap();
            }
        }
    };
    let batches_per_worker = (TABLES / WORKERS).div_ceil(dse_worker::CAPTURE_CACHE_BATCH) as u64;

    // Warm-up: the first stream on each worker loads its own table; the others register and
    // are loaded together, in batches, at the next interval (until then `None`: keep running).
    round().await;
    // version + own table + the source batch (suspect-hole threshold).
    assert_eq!(
        config_reads(&store),
        3 * WORKERS as u64,
        "{:?}",
        store.snapshot()
    );
    tokio::time::advance(interval).await;
    let before = config_reads(&store);
    round().await;
    assert_eq!(
        config_reads(&store) - before,
        WORKERS as u64 * (2 + batches_per_worker)
    );

    // Steady state: 10 intervals without a change cost one version read per worker each.
    for _ in 0..10 {
        tokio::time::advance(interval).await;
        let before = config_reads(&store);
        round().await;
        assert_eq!(config_reads(&store) - before, WORKERS as u64);
    }
    // Several streams asking within one interval add nothing.
    let before = config_reads(&store);
    round().await;
    assert_eq!(config_reads(&store), before);

    // A capture change bumps the version: each worker re-reads its tables in batches once,
    // and the changed table is visible after at most one interval.
    store
        .inner
        .put(
            &dse_pipeline::control::sync_table_config_key("t0000"),
            Some(1),
            table_config_json("t0000", &dse_core::CdcCaptureSpec::time()),
        )
        .await
        .unwrap();
    tokio::time::advance(interval).await;
    let before = config_reads(&store);
    round().await;
    assert_eq!(
        config_reads(&store) - before,
        WORKERS as u64 * (2 + batches_per_worker)
    );
    assert_eq!(
        caches[0].cdc_capture("t0000").await.unwrap(),
        Some(dse_core::CdcCaptureSpec::time())
    );
    assert!(batches_per_worker * (WORKERS as u64) < (TABLES as u64) / 100);
}

/// The watch carries the table's tuning and the suspect-hole threshold of its source (read
/// with the source batch, not per table).
#[tokio::test(start_paused = true)]
async fn config_watch_carries_tuning_and_the_sources_suspect_hole_threshold() {
    let store = Arc::new(Counting::default());
    let mut cfg = table_config_json("t1", &dse_core::CdcCaptureSpec::default());
    cfg["tuning"] = serde_json::json!({"poll_interval_ms": 1500, "max_rows": 777});
    store
        .inner
        .put(
            &dse_pipeline::control::sync_table_config_key("t1"),
            None,
            cfg,
        )
        .await
        .unwrap();
    store
        .inner
        .put(
            "source:src",
            None,
            serde_json::json!({
                "name": "src", "kind": "oracle", "source_group": null, "dsn": "h:1/s",
                "username": "u", "secret_ref": "env:P", "timezone": "UTC",
                "change_probe": false, "enabled": true, "hole_suspect_after_secs": 7200,
            }),
        )
        .await
        .unwrap();
    let cache = dse_worker::CaptureConfigCache::new(store.clone() as _, Duration::from_secs(30));
    let c = cache.config("t1").await.unwrap().unwrap();
    assert_eq!(c.tuning.poll_interval_ms, Some(1500));
    assert_eq!(c.tuning.max_rows, Some(777));
    assert_eq!(c.hole_suspect_after, Some(Duration::from_secs(7200)));
}
