//! Cooperative CDC rebalance on `dse-coord-local`: a worker holding every `cdc_stream` item
//! hands streams off at a safe point when a second worker joins, until both are within
//! `fair share + 1`, and no table is ever executed by two workers at once.

use async_trait::async_trait;
use dse_coord_local::Local;
use dse_core::traits::WorkQueue;
use dse_core::{Result, Split};
use dse_ops::EnvSecretProvider;
use dse_server::ConfigRepo;
use dse_worker::{
    JobExecutor, RebalanceSettings, RunningWorker, WorkerAlertRouter, WorkerConfig, WorkerStores,
};
use std::collections::{BTreeMap, BTreeSet};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

/// Table -> executing worker ids, shared by every worker's executor.
type Holders = Arc<Mutex<BTreeMap<String, Vec<String>>>>;

/// Fake long-running CDC stream: runs until shutdown or a per-table drain request, between
/// "batches" of 10 ms, and records who executes which table.
struct StreamExecutor {
    worker: String,
    holders: Holders,
    double_held: Arc<AtomicBool>,
    stops: Mutex<BTreeMap<String, Arc<AtomicBool>>>,
    shutdown: AtomicBool,
}

impl StreamExecutor {
    fn new(worker: &str, holders: Holders, double_held: Arc<AtomicBool>) -> Self {
        Self {
            worker: worker.to_string(),
            holders,
            double_held,
            stops: Mutex::new(BTreeMap::new()),
            shutdown: AtomicBool::new(false),
        }
    }
}

#[async_trait]
impl JobExecutor for StreamExecutor {
    async fn execute_split(&self, split: &Split) -> Result<u64> {
        let table = split.table.clone();
        let stop = Arc::new(AtomicBool::new(false));
        self.stops
            .lock()
            .unwrap()
            .insert(table.clone(), Arc::clone(&stop));
        {
            let mut h = self.holders.lock().unwrap();
            let held = h.entry(table.clone()).or_default();
            held.push(self.worker.clone());
            if held.len() > 1 {
                self.double_held.store(true, Ordering::SeqCst);
            }
        }
        while !stop.load(Ordering::SeqCst) && !self.shutdown.load(Ordering::SeqCst) {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        self.stops.lock().unwrap().remove(&table);
        let mut h = self.holders.lock().unwrap();
        if let Some(held) = h.get_mut(&table) {
            held.retain(|w| w != &self.worker);
        }
        Ok(0)
    }

    fn request_drain(&self, table: &str) -> bool {
        self.stops
            .lock()
            .unwrap()
            .get(table)
            .is_some_and(|s| !s.swap(true, Ordering::SeqCst))
    }

    fn on_shutdown(&self) {
        self.shutdown.store(true, Ordering::SeqCst);
    }
}

fn worker_config(id: &str) -> WorkerConfig {
    WorkerConfig {
        worker_id: id.to_string(),
        health_bind: "127.0.0.1:0".into(),
        heartbeat_interval_secs: 1,
        heartbeat_ttl_secs: 5,
        lease_ttl_secs: 5,
        lease_renew_interval_secs: 1,
        poll_interval_ms: 25,
        shutdown_deadline_secs: 5,
        reader_concurrency: 16,
        ..Default::default()
    }
}

async fn start(local: &Arc<Local>, id: &str, exec: Arc<StreamExecutor>) -> RunningWorker {
    let alerts = WorkerAlertRouter::new(
        ConfigRepo::new(local.clone()),
        vec![],
        Arc::new(EnvSecretProvider::new()),
    );
    RunningWorker::start_with_rebalance(
        worker_config(id),
        WorkerStores::from_local(local.clone()),
        exec,
        alerts,
        RebalanceSettings {
            enabled: true,
            cooldown: Duration::from_secs(1),
        },
    )
    .await
    .unwrap()
}

fn counts(holders: &Holders) -> BTreeMap<String, usize> {
    let mut out = BTreeMap::new();
    for held in holders.lock().unwrap().values() {
        for w in held {
            *out.entry(w.clone()).or_insert(0) += 1;
        }
    }
    out
}

#[tokio::test]
async fn joining_worker_receives_handed_off_cdc_streams() {
    const TABLES: u64 = 6;
    let local = Arc::new(Local::default());
    let holders: Holders = Arc::default();
    let double_held = Arc::new(AtomicBool::new(false));

    let exec_a = Arc::new(StreamExecutor::new(
        "rb-a",
        holders.clone(),
        double_held.clone(),
    ));
    let worker_a = start(&local, "rb-a", exec_a).await;
    for i in 0..TABLES {
        let spec = dse_jobs::JobSpec::new(
            format!("rb_t{i}"),
            dse_jobs::JobAction::CdcStream(Default::default()),
        );
        local
            .enqueue(spec.into_split(1000 + i, 1).unwrap())
            .await
            .unwrap();
    }
    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    while counts(&holders).get("rb-a").copied().unwrap_or(0) < TABLES as usize {
        assert!(
            tokio::time::Instant::now() < deadline,
            "worker A never held all streams: {:?}",
            counts(&holders)
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }

    let exec_b = Arc::new(StreamExecutor::new(
        "rb-b",
        holders.clone(),
        double_held.clone(),
    ));
    let joined = tokio::time::Instant::now();
    let worker_b = start(&local, "rb-b", exec_b).await;

    // share = ceil(6 / 2) = 3; A sheds while it holds more than share + 1 = 4.
    let deadline = joined + Duration::from_secs(15);
    let spread = loop {
        let c = counts(&holders);
        let a = c.get("rb-a").copied().unwrap_or(0);
        let b = c.get("rb-b").copied().unwrap_or(0);
        if b >= 1 && a <= 4 && a + b == TABLES as usize {
            break c;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "streams did not spread after B joined: {c:?}"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    };
    eprintln!("spread {spread:?} after {:?}", joined.elapsed());

    // Stable: the cooldown keeps tables from bouncing back while both workers stay up.
    tokio::time::sleep(Duration::from_secs(3)).await;
    let c = counts(&holders);
    assert_eq!(c.values().sum::<usize>(), TABLES as usize, "{c:?}");
    assert!(c.get("rb-a").copied().unwrap_or(0) <= 4, "{c:?}");
    assert!(c.get("rb-b").copied().unwrap_or(0) >= 1, "{c:?}");
    assert!(
        !double_held.load(Ordering::SeqCst),
        "a table was executed by two workers at once"
    );
    let tables: BTreeSet<_> = holders
        .lock()
        .unwrap()
        .iter()
        .filter(|(_, w)| !w.is_empty())
        .map(|(t, _)| t.clone())
        .collect();
    assert_eq!(tables.len(), TABLES as usize);

    assert!(worker_b.shutdown().await.unwrap());
    assert!(worker_a.shutdown().await.unwrap());
}

/// Registry whose first `failures` registrations fail like a k8s follower during a leader
/// handover ("no active leader available for coordination RPC").
struct FlakyRegistry {
    inner: Arc<Local>,
    failures: std::sync::atomic::AtomicU32,
}

#[async_trait]
impl dse_core::traits::WorkerRegistry for FlakyRegistry {
    async fn register(&self, info: &dse_core::traits::WorkerInfo, ttl: Duration) -> Result<()> {
        if self
            .failures
            .fetch_update(Ordering::SeqCst, Ordering::SeqCst, |n| n.checked_sub(1))
            .is_ok()
        {
            return Err(dse_core::Error::Backend(
                "no active leader available for coordination RPC".into(),
            ));
        }
        self.inner.register(info, ttl).await
    }
    async fn heartbeat(&self, worker_id: &str, ttl: Duration) -> Result<()> {
        self.inner.heartbeat(worker_id, ttl).await
    }
    async fn deregister(&self, worker_id: &str) -> Result<()> {
        self.inner.deregister(worker_id).await
    }
    async fn list_workers(&self) -> Result<Vec<dse_core::traits::WorkerRecord>> {
        self.inner.list_workers().await
    }
}

/// k8s e2e (2026-12-19): a worker pod started during a leader handover exited because its first
/// registration found no leader. Startup now retries transient registration errors.
#[tokio::test]
async fn worker_start_survives_a_leader_handover() {
    let local = Arc::new(Local::default());
    let mut stores = WorkerStores::from_local(local.clone());
    stores.worker_registry = Arc::new(FlakyRegistry {
        inner: local.clone(),
        failures: std::sync::atomic::AtomicU32::new(3),
    });
    let alerts = WorkerAlertRouter::new(
        ConfigRepo::new(local.clone()),
        vec![],
        Arc::new(EnvSecretProvider::new()),
    );
    let exec = Arc::new(StreamExecutor::new(
        "flaky",
        Holders::default(),
        Arc::new(AtomicBool::new(false)),
    ));
    let worker = RunningWorker::start(worker_config("flaky"), stores, exec, alerts)
        .await
        .expect("start retries registration until a leader answers");
    assert!(worker.shutdown().await.unwrap());
}
