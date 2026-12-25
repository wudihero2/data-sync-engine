//! Fast Tier 0 regression test for terminal work item failures in `RunningWorker`:
//! - Non-retryable split failure transitions item to `WorkItemState::Failed` with reason
//! - Emits `DSE-012` (`AlertKind::WorkItemFailed`) through `WorkerAlertRouter`
//! - Increments `dse_worker_work_items_failed_total` / `outcome="failed_terminal"` metric
//! - Never advances checkpoint/watermark on failure and never auto-re-leases the failed item
//! - Explicit `WorkQueue::rerun` schedules a new attempt that completes to `Done`

use async_trait::async_trait;
use dse_coord_local::Local;
use dse_core::traits::{Checkpoint, RuntimeInspector, StateStore, WorkItemState, WorkQueue};
use dse_core::{Error, Result, Split, SplitPayload};
use dse_ops::{AlertEvent, DeliveryOutcome, EnvSecretProvider, RichNotifier};
use dse_server::ConfigRepo;
use dse_worker::{
    JobExecutor, RebalanceSettings, RunningWorker, WorkerAlertRouter, WorkerConfig, WorkerStores,
};
use serde_json::json;
use std::sync::{
    Arc,
    atomic::{AtomicBool, AtomicUsize, Ordering},
};
use std::time::Duration;
use tokio::sync::Mutex;

#[derive(Clone, Default)]
struct RecordingNotifier {
    events: Arc<Mutex<Vec<AlertEvent>>>,
}

#[async_trait]
impl RichNotifier for RecordingNotifier {
    fn channel_name(&self) -> &str {
        "recording-test"
    }

    async fn send_alert(&self, event: &AlertEvent) -> Result<DeliveryOutcome> {
        self.events.lock().await.push(event.clone());
        Ok(DeliveryOutcome::Sent { attempts: 1 })
    }
}

struct FailThenSucceedExecutor {
    fail_terminally: AtomicBool,
    attempts: AtomicUsize,
}

#[async_trait]
impl JobExecutor for FailThenSucceedExecutor {
    async fn execute_split(&self, _split: &Split) -> Result<u64> {
        self.attempts.fetch_add(1, Ordering::SeqCst);
        if self.fail_terminally.load(Ordering::SeqCst) {
            Err(Error::InvalidInput("schema mismatch on column QTY".into()))
        } else {
            Ok(10)
        }
    }

    fn manages_enumerator_leases(&self) -> bool {
        true
    }
}

#[tokio::test(start_paused = true)]
async fn terminal_failure_marks_failed_emits_alert_and_metric_and_allows_rerun() {
    let local = Arc::new(Local::default());
    // Seed an initial checkpoint and verify terminal failure never advances it.
    let initial_cp = Checkpoint {
        table: "lot_hist".into(),
        token: 1,
        state: json!({"incr_watermark_ms": 1_000}),
    };
    local
        .save_batch(std::slice::from_ref(&initial_cp))
        .await
        .unwrap();

    let split = Split {
        id: 777,
        job_id: 42,
        table: "lot_hist".into(),
        partition: None,
        payload: SplitPayload::Serial {
            lower: Some(1),
            upper: Some(10),
        },
        estimated_rows: Some(10),
    };
    local.enqueue(split.clone()).await.unwrap();

    let notifier = RecordingNotifier::default();
    let alerts = WorkerAlertRouter::new(
        ConfigRepo::new(local.clone()),
        vec![],
        Arc::new(EnvSecretProvider::new()),
    )
    .with_extra_notifier(Arc::new(notifier.clone()));

    let exec = Arc::new(FailThenSucceedExecutor {
        fail_terminally: AtomicBool::new(true),
        attempts: AtomicUsize::new(0),
    });
    let cfg = WorkerConfig {
        worker_id: "w-fail-1".into(),
        health_bind: "127.0.0.1:0".into(),
        heartbeat_interval_secs: 5,
        heartbeat_ttl_secs: 30,
        lease_ttl_secs: 15,
        lease_renew_interval_secs: 5,
        poll_interval_ms: 50,
        shutdown_deadline_secs: 5,
        reader_concurrency: 4,
        ..Default::default()
    };
    let worker = RunningWorker::start_with_rebalance(
        cfg,
        WorkerStores::from_local(local.clone()),
        exec.clone(),
        alerts,
        RebalanceSettings {
            enabled: false,
            cooldown: Duration::from_secs(30),
        },
    )
    .await
    .unwrap();

    tokio::time::sleep(Duration::from_secs(5)).await;

    // 1. Item is Failed with reason, ran exactly once, and is NOT auto-re-leased.
    assert_eq!(exec.attempts.load(Ordering::SeqCst), 1);
    let items = local.list_work_items(0).await.unwrap();
    assert_eq!(items.len(), 1);
    assert_eq!(items[0].state, WorkItemState::Failed);
    assert!(
        items[0]
            .failure_reason
            .as_deref()
            .unwrap_or("")
            .contains("schema mismatch on column QTY")
    );
    assert!(local.list_active_work_items(0).await.unwrap().is_empty());
    // Deterministic id still dedups while Failed.
    assert!(matches!(local.enqueue(split).await, Err(Error::Conflict)));

    // 2. Checkpoint / watermark did not advance.
    assert_eq!(local.load("lot_hist").await.unwrap(), Some(initial_cp));

    // 3. Alert DSE-012 emitted and Prometheus metric incremented.
    let events = notifier.events.lock().await.clone();
    assert!(
        events.iter().any(|e| e.code == "DSE-012"),
        "expected DSE-012 WorkItemFailed alert, got {:?}",
        events.iter().map(|e| &e.code).collect::<Vec<_>>()
    );
    let prom = worker.metrics().render_prometheus();
    assert!(prom.contains("dse_worker_work_items_failed_total{worker=\"w-fail-1\"} 1"));
    assert!(
        prom.contains("dse_worker_splits_total{worker=\"w-fail-1\",outcome=\"failed_terminal\"} 1")
    );

    // 4. Explicit operator rerun schedules a new attempt which now succeeds -> Done.
    exec.fail_terminally.store(false, Ordering::SeqCst);
    local.rerun(777).await.unwrap();
    tokio::time::sleep(Duration::from_secs(2)).await;

    assert_eq!(exec.attempts.load(Ordering::SeqCst), 2);
    let after = local.list_work_items(0).await.unwrap();
    assert_eq!(after[0].state, WorkItemState::Done);
    assert!(after[0].failure_reason.is_none());

    worker.shutdown().await.unwrap();
}

/// Work queue that refuses renewals with `StaleToken` once fenced (another owner took over).
struct FencingQueue {
    inner: Arc<Local>,
    fenced: AtomicBool,
    /// Race mode: a fenced renewal first lets the split finish and waits until it is
    /// completed, as if completion landed while `renew_many` was in flight.
    finish_first: Option<Arc<LongRunningExecutor>>,
    completed: AtomicBool,
}

#[async_trait]
impl WorkQueue for FencingQueue {
    async fn enqueue(&self, split: Split) -> Result<()> {
        self.inner.enqueue(split).await
    }
    async fn lease(
        &self,
        worker: &str,
        n: usize,
        ttl: Duration,
    ) -> Result<Vec<dse_core::traits::LeasedSplit>> {
        self.inner.lease(worker, n, ttl).await
    }
    async fn renew(&self, lease: &dse_core::traits::Lease, ttl: Duration) -> Result<()> {
        if self.fenced.load(Ordering::SeqCst) {
            if let Some(exec) = &self.finish_first {
                exec.drained.notify_one();
                while !self.completed.load(Ordering::SeqCst) {
                    tokio::time::sleep(Duration::from_millis(10)).await;
                }
            }
            return Err(Error::StaleToken);
        }
        self.inner.renew(lease, ttl).await
    }
    async fn complete(&self, lease: &dse_core::traits::Lease) -> Result<()> {
        let out = self.inner.complete(lease).await;
        self.completed.store(true, Ordering::SeqCst);
        out
    }
    async fn fail(&self, lease: &dse_core::traits::Lease, retryable: bool) -> Result<()> {
        self.inner.fail(lease, retryable).await
    }
}

/// Long-running split (like a `CdcStream`) that ends when asked to drain.
struct LongRunningExecutor {
    started: AtomicBool,
    drained: tokio::sync::Notify,
}

#[async_trait]
impl JobExecutor for LongRunningExecutor {
    async fn execute_split(&self, _split: &Split) -> Result<u64> {
        self.started.store(true, Ordering::SeqCst);
        self.drained.notified().await;
        Ok(0)
    }

    fn manages_enumerator_leases(&self) -> bool {
        true
    }

    fn request_drain(&self, _table: &str) -> bool {
        self.drained.notify_one();
        true
    }
}

struct FenceRun {
    worker: RunningWorker,
    queue: Arc<FencingQueue>,
    exec: Arc<LongRunningExecutor>,
    notifier: RecordingNotifier,
}

async fn start_fence_run(finish_first: bool) -> FenceRun {
    let local = Arc::new(Local::default());
    local
        .enqueue(Split {
            id: 9,
            job_id: 9,
            table: "fenced_t".into(),
            partition: None,
            payload: SplitPayload::Serial {
                lower: Some(1),
                upper: Some(2),
            },
            estimated_rows: Some(1),
        })
        .await
        .unwrap();
    let exec = Arc::new(LongRunningExecutor {
        started: AtomicBool::new(false),
        drained: tokio::sync::Notify::new(),
    });
    let queue = Arc::new(FencingQueue {
        inner: local.clone(),
        fenced: AtomicBool::new(false),
        finish_first: finish_first.then(|| exec.clone()),
        completed: AtomicBool::new(false),
    });
    let mut stores = WorkerStores::from_local(local.clone());
    stores.work_queue = queue.clone();
    let notifier = RecordingNotifier::default();
    let alerts = WorkerAlertRouter::new(
        ConfigRepo::new(local.clone()),
        vec![],
        Arc::new(EnvSecretProvider::new()),
    )
    .with_extra_notifier(Arc::new(notifier.clone()));
    let cfg = WorkerConfig {
        worker_id: "w-fence".into(),
        health_bind: "127.0.0.1:0".into(),
        lease_ttl_secs: 15,
        lease_renew_interval_secs: 5,
        poll_interval_ms: 50,
        shutdown_deadline_secs: 5,
        reader_concurrency: 4,
        ..Default::default()
    };
    let worker = RunningWorker::start_with_rebalance(
        cfg,
        stores,
        exec.clone(),
        alerts,
        RebalanceSettings {
            enabled: false,
            cooldown: Duration::from_secs(30),
        },
    )
    .await
    .unwrap();
    tokio::time::sleep(Duration::from_secs(1)).await;
    assert!(exec.started.load(Ordering::SeqCst), "split is running");
    FenceRun {
        worker,
        queue,
        exec,
        notifier,
    }
}

const LEASE_LOST: &str = "dse_worker_lease_lost_total{worker=\"w-fence\"} ";

/// G04: on the production path (`manages_enumerator_leases`, no sticky enumerator loop) a
/// work lease renewal refused with `StaleToken` counts in `dse_worker_lease_lost_total` and
/// raises DSE-006 once.
#[tokio::test(start_paused = true)]
async fn fenced_work_lease_counts_lease_lost_and_alerts_dse_006() {
    let r = start_fence_run(false).await;
    assert!(
        r.worker
            .metrics()
            .render_prometheus()
            .contains(&format!("{LEASE_LOST}0\n"))
    );
    r.queue.fenced.store(true, Ordering::SeqCst);
    tokio::time::sleep(Duration::from_secs(12)).await;

    assert_eq!(r.worker.metrics().lease_lost_total(), 1);
    assert!(
        r.worker
            .metrics()
            .render_prometheus()
            .contains(&format!("{LEASE_LOST}1\n"))
    );
    let events = r.notifier.events.lock().await.clone();
    let dse006: Vec<_> = events.iter().filter(|e| e.code == "DSE-006").collect();
    assert_eq!(dse006.len(), 1, "{events:?}");
    assert_eq!(dse006[0].table.as_deref(), Some("fenced_t"));
    r.worker.shutdown().await.unwrap();
}

/// Review rv-alerts 3: the split completes (and unregisters its lease) while a renewal of it
/// is in flight; the renewal then fails with `StaleToken`. That is not a lost lease: no DSE-006
/// and no count.
#[tokio::test(start_paused = true)]
async fn renewal_racing_completion_is_not_a_lost_lease() {
    let r = start_fence_run(true).await;
    r.queue.fenced.store(true, Ordering::SeqCst);
    tokio::time::sleep(Duration::from_secs(12)).await;
    assert!(
        r.queue.completed.load(Ordering::SeqCst),
        "the split completed"
    );
    assert_eq!(r.worker.metrics().lease_lost_total(), 0);
    let events = r.notifier.events.lock().await.clone();
    assert!(events.iter().all(|e| e.code != "DSE-006"), "{events:?}");
    drop(r.exec);
    r.worker.shutdown().await.unwrap();
}
