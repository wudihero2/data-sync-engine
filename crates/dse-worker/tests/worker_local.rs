//! In-process multi-worker tests on `dse-coord-local`:
//! 1. Two workers sharing local coordination: HTTP `/healthz`, `/readyz`, `/metrics`,
//!    split execution, graceful shutdown lease handover with higher fencing token, and deregistration.
//! 2. `dse-ops` alert routing for `DSE-006` (LeaseLost) and `DSE-004` (shutdown drain timeout).

use async_trait::async_trait;
use dse_coord_local::Local;
use dse_core::traits::{Checkpoint, LeaseStore, StateStore, WorkQueue, WorkerRegistry};
use dse_core::{Error, Result, Split, SplitPayload};
use dse_ops::{AlertEvent, DeliveryOutcome, EnvSecretProvider, RichNotifier};
use dse_server::ConfigRepo;
use dse_worker::{
    JobExecutor, RunningWorker, StubJobExecutor, WorkerAlertRouter, WorkerConfig, WorkerStores,
};
use serde_json::json;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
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

struct CountingExecutor {
    splits_done: Arc<AtomicU64>,
    aimd_batch: Option<u64>,
}

#[async_trait]
impl JobExecutor for CountingExecutor {
    async fn execute_split(&self, _split: &Split) -> Result<u64> {
        self.splits_done.fetch_add(1, Ordering::SeqCst);
        Ok(42)
    }

    async fn enumerate_tick(&self, _table: &str, _fencing_token: u64) -> Result<Option<u64>> {
        Ok(self.aimd_batch)
    }
}

fn test_worker_config(id: &str, tables: Vec<String>) -> WorkerConfig {
    WorkerConfig {
        worker_id: id.to_string(),
        health_bind: "127.0.0.1:0".into(),
        heartbeat_interval_secs: 1,
        heartbeat_ttl_secs: 5,
        lease_ttl_secs: 5,
        lease_renew_interval_secs: 1,
        poll_interval_ms: 25,
        shutdown_deadline_secs: 5,
        tables,
        ..Default::default()
    }
}

async fn wait_until<F, Fut>(timeout: Duration, mut pred: F) -> bool
where
    F: FnMut() -> Fut,
    Fut: std::future::Future<Output = bool>,
{
    let deadline = tokio::time::Instant::now() + timeout;
    loop {
        if pred().await {
            return true;
        }
        if tokio::time::Instant::now() >= deadline {
            return false;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

struct ObservedWorkQueue {
    local: Arc<Local>,
    reject: bool,
    renewals: AtomicU64,
    renewal: tokio::sync::Notify,
}

#[async_trait]
impl WorkQueue for ObservedWorkQueue {
    async fn enqueue(&self, split: Split) -> Result<()> {
        self.local.enqueue(split).await
    }

    async fn lease(
        &self,
        worker: &str,
        n: usize,
        ttl: Duration,
    ) -> Result<Vec<dse_core::traits::LeasedSplit>> {
        self.local.lease(worker, n, ttl).await
    }

    async fn renew(&self, lease: &dse_core::traits::Lease, ttl: Duration) -> Result<()> {
        self.renewals.fetch_add(1, Ordering::SeqCst);
        self.renewal.notify_one();
        if self.reject {
            WorkQueue::fail(self.local.as_ref(), lease, false).await?;
            return Err(Error::StaleToken);
        }
        WorkQueue::renew(self.local.as_ref(), lease, ttl).await
    }

    async fn complete(&self, lease: &dse_core::traits::Lease) -> Result<()> {
        self.local.complete(lease).await
    }

    async fn fail(&self, lease: &dse_core::traits::Lease, retryable: bool) -> Result<()> {
        self.local.fail(lease, retryable).await
    }
}

struct SlowDrainExecutor {
    started: tokio::sync::Notify,
    complete: AtomicBool,
}

#[async_trait]
impl JobExecutor for SlowDrainExecutor {
    async fn execute_split(&self, _split: &Split) -> Result<u64> {
        self.started.notify_one();
        tokio::time::sleep(Duration::from_secs(4)).await;
        self.complete.store(true, Ordering::SeqCst);
        Ok(1)
    }
}

async fn start_lease_test_worker(
    executor: Arc<dyn JobExecutor>,
    queue: Arc<ObservedWorkQueue>,
) -> RunningWorker {
    let mut cfg = test_worker_config("lease-test", vec![]);
    cfg.lease_ttl_secs = 3;
    cfg.oracle_concurrency_limit = 1;
    let mut stores = WorkerStores::from_local(Arc::clone(&queue.local));
    let alerts = WorkerAlertRouter::new(
        ConfigRepo::new(stores.config_store.clone()),
        vec![],
        Arc::new(EnvSecretProvider::new()),
    );
    queue
        .enqueue(Split {
            id: 900,
            job_id: 0,
            table: "lease_test".into(),
            partition: None,
            payload: SplitPayload::Serial {
                lower: Some(1),
                upper: Some(1),
            },
            estimated_rows: Some(1),
        })
        .await
        .unwrap();
    stores.work_queue = queue;
    RunningWorker::start(cfg, stores, executor, alerts)
        .await
        .unwrap()
}

fn lease_test_queue(reject: bool) -> Arc<ObservedWorkQueue> {
    Arc::new(ObservedWorkQueue {
        local: Arc::new(Local::default()),
        reject,
        renewals: AtomicU64::new(0),
        renewal: tokio::sync::Notify::new(),
    })
}

#[tokio::test(start_paused = true)]
async fn rejected_work_lease_prevents_execution_after_slot_wait() {
    use dse_core::traits::ConcurrencyLimiter;
    let queue = lease_test_queue(true);
    let slot = ConcurrencyLimiter::acquire(
        queue.local.as_ref(),
        "oracle:default",
        "holder",
        1,
        Duration::from_secs(20),
    )
    .await
    .unwrap()
    .unwrap();
    let splits_done = Arc::new(AtomicU64::new(0));
    let worker = start_lease_test_worker(
        Arc::new(CountingExecutor {
            splits_done: Arc::clone(&splits_done),
            aimd_batch: None,
        }),
        Arc::clone(&queue),
    )
    .await;
    tokio::time::timeout(Duration::from_secs(2), queue.renewal.notified())
        .await
        .unwrap();
    ConcurrencyLimiter::release(queue.local.as_ref(), &slot)
        .await
        .unwrap();
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert!(worker.shutdown().await.unwrap());
    assert_eq!(splits_done.load(Ordering::SeqCst), 0);
}

#[tokio::test(start_paused = true)]
async fn shutdown_renews_a_draining_job_past_its_original_ttl() {
    let queue = lease_test_queue(false);
    let executor = Arc::new(SlowDrainExecutor {
        started: tokio::sync::Notify::new(),
        complete: AtomicBool::new(false),
    });
    let worker = start_lease_test_worker(executor.clone(), Arc::clone(&queue)).await;
    tokio::time::timeout(Duration::from_secs(2), executor.started.notified())
        .await
        .unwrap();
    let before = queue.renewals.load(Ordering::SeqCst);
    assert!(worker.shutdown().await.unwrap());
    assert!(executor.complete.load(Ordering::SeqCst));
    assert!(queue.renewals.load(Ordering::SeqCst) >= before + 3);
    assert_eq!(
        queue.local.item_state(900).await.unwrap(),
        Some(dse_core::traits::WorkItemState::Done)
    );
}

#[tokio::test]
async fn two_local_workers_hand_over_lease_on_graceful_shutdown_and_serve_http() {
    let local = Arc::new(Local::default());
    local
        .save_batch(&[Checkpoint {
            table: "lot_hist".into(),
            token: 1,
            state: json!({"hw": 500, "batch_size_now": 2500}),
        }])
        .await
        .unwrap();

    let splits_done = Arc::new(AtomicU64::new(0));
    let exec_a = Arc::new(CountingExecutor {
        splits_done: Arc::clone(&splits_done),
        aimd_batch: None, // reads batch_size_now from StateStore
    });
    let exec_b = Arc::new(CountingExecutor {
        splits_done: Arc::clone(&splits_done),
        aimd_batch: Some(3200),
    });

    let secrets = Arc::new(EnvSecretProvider::new());
    let alerts_a = WorkerAlertRouter::new(
        ConfigRepo::new(Arc::clone(&local) as _),
        vec![],
        Arc::clone(&secrets) as _,
    );
    let alerts_b =
        WorkerAlertRouter::new(ConfigRepo::new(Arc::clone(&local) as _), vec![], secrets);

    let w_a = RunningWorker::start(
        test_worker_config("worker-a", vec!["lot_hist".into()]),
        WorkerStores::from_local(Arc::clone(&local)),
        exec_a,
        alerts_a,
    )
    .await
    .unwrap();
    let w_b = RunningWorker::start(
        test_worker_config("worker-b", vec!["lot_hist".into()]),
        WorkerStores::from_local(Arc::clone(&local)),
        exec_b,
        alerts_b,
    )
    .await
    .unwrap();

    // 1. Both workers registered in WorkerRegistry
    let registered = local.list_workers().await.unwrap();
    assert_eq!(registered.len(), 2);

    // 2. Wait for one of the two workers to hold the sticky Enumerator lease for lot_hist
    let acquired = wait_until(Duration::from_secs(3), || async {
        w_a.held_lease_tables().await.len() + w_b.held_lease_tables().await.len() == 1
    })
    .await;
    assert!(acquired, "one worker must acquire enum:lot_hist lease");

    // 3. Enqueue a split and verify it gets executed and acknowledged
    local
        .enqueue(Split {
            id: 101,
            job_id: 1,
            table: "lot_hist".into(),
            partition: None,
            payload: SplitPayload::Serial {
                lower: Some(1),
                upper: Some(100),
            },
            estimated_rows: Some(100),
        })
        .await
        .unwrap();
    assert!(
        wait_until(Duration::from_secs(3), || async {
            splits_done.load(Ordering::SeqCst) == 1
        })
        .await,
        "split must be executed by one worker"
    );

    // 4. Verify HTTP /healthz, /readyz, and /metrics on the lease holder
    let (holder, standby) = if !w_a.held_lease_tables().await.is_empty() {
        (w_a, w_b)
    } else {
        (w_b, w_a)
    };
    let holder_id = holder.worker_id().to_string();
    let standby_id = standby.worker_id().to_string();

    // Wait briefly so at least one enumerator tick publishes AIMD batch size
    let _ = wait_until(Duration::from_secs(2), || async {
        holder
            .metrics()
            .render_prometheus()
            .contains("dse_batch_size_current{table=\"lot_hist\"}")
    })
    .await;

    let http = reqwest::Client::new();
    let base = format!("http://{}", holder.http_addr());
    assert_eq!(
        http.get(format!("{base}/healthz"))
            .send()
            .await
            .unwrap()
            .status(),
        reqwest::StatusCode::OK
    );
    assert_eq!(
        http.get(format!("{base}/readyz"))
            .send()
            .await
            .unwrap()
            .status(),
        reqwest::StatusCode::OK
    );
    let metrics_text = http
        .get(format!("{base}/metrics"))
        .send()
        .await
        .unwrap()
        .text()
        .await
        .unwrap();
    assert!(metrics_text.contains(&format!(
        "dse_worker_leases_held{{worker=\"{holder_id}\"}} 1"
    )));
    assert!(metrics_text.contains("dse_worker_jobs_running{"));
    assert!(metrics_text.contains("dse_worker_heartbeat_age_seconds{"));
    assert!(metrics_text.contains("dse_batch_size_current{table=\"lot_hist\"}"));

    // 5. Gracefully shut down the lease holder -> deregisters & standby acquires the lease
    assert!(holder.shutdown().await.unwrap());

    let handed_over = wait_until(Duration::from_secs(3), || async {
        standby.held_lease_tables().await == vec!["lot_hist".to_string()]
    })
    .await;
    assert!(
        handed_over,
        "standby worker '{standby_id}' must take over enum:lot_hist lease after '{holder_id}' shuts down"
    );

    let remaining_workers = local.list_workers().await.unwrap();
    assert_eq!(remaining_workers.len(), 1);
    assert_eq!(remaining_workers[0].info.id, standby_id);

    // Verify fencing token incremented (>= 2)
    let leases = dse_core::traits::RuntimeInspector::list_leases(local.as_ref(), 20)
        .await
        .unwrap();
    let enum_lease = leases
        .iter()
        .find(|l| l.key.ends_with("enum:lot_hist"))
        .unwrap();
    assert_eq!(enum_lease.owner, standby_id);
    assert!(enum_lease.token >= 2);

    assert!(standby.shutdown().await.unwrap());
    assert!(local.list_workers().await.unwrap().is_empty());
}

struct StaleTokenExecutor {
    triggered: AtomicBool,
}

#[async_trait]
impl JobExecutor for StaleTokenExecutor {
    async fn execute_split(&self, _split: &Split) -> Result<u64> {
        Ok(0)
    }

    async fn enumerate_tick(&self, _table: &str, _fencing_token: u64) -> Result<Option<u64>> {
        if !self.triggered.swap(true, Ordering::SeqCst) {
            return Err(Error::StaleToken);
        }
        Ok(None)
    }
}

struct HangingSplitExecutor {
    started: Arc<AtomicBool>,
}

#[async_trait]
impl JobExecutor for HangingSplitExecutor {
    async fn execute_split(&self, _split: &Split) -> Result<u64> {
        self.started.store(true, Ordering::SeqCst);
        tokio::time::sleep(Duration::from_secs(60)).await;
        Ok(0)
    }
}

#[tokio::test]
async fn lease_loss_and_shutdown_timeout_emit_catalogue_alerts_via_dse_ops() {
    // Part A: LeaseLost -> DSE-006
    let local_a = Arc::new(Local::default());
    let rec_a = RecordingNotifier::default();
    let alerts_a = WorkerAlertRouter::new(
        ConfigRepo::new(Arc::clone(&local_a) as _),
        vec![],
        Arc::new(EnvSecretProvider::new()),
    )
    .with_extra_notifier(Arc::new(rec_a.clone()));

    let worker_a = RunningWorker::start(
        test_worker_config("worker-loss", vec!["lot_hist".into()]),
        WorkerStores::from_local(Arc::clone(&local_a)),
        Arc::new(StaleTokenExecutor {
            triggered: AtomicBool::new(false),
        }),
        alerts_a,
    )
    .await
    .unwrap();

    let got_dse006 = wait_until(Duration::from_secs(3), || async {
        rec_a
            .events
            .lock()
            .await
            .iter()
            .any(|e| e.code == "DSE-006")
    })
    .await;
    assert!(got_dse006, "lease loss must emit DSE-006 via dse-ops");
    assert!(worker_a.shutdown().await.unwrap());

    // Part B: Shutdown deadline timeout -> DSE-004
    let local_b = Arc::new(Local::default());
    let rec_b = RecordingNotifier::default();
    let alerts_b = WorkerAlertRouter::new(
        ConfigRepo::new(Arc::clone(&local_b) as _),
        vec![],
        Arc::new(EnvSecretProvider::new()),
    )
    .with_extra_notifier(Arc::new(rec_b.clone()));

    let mut cfg_b = test_worker_config("worker-hang", vec![]);
    cfg_b.shutdown_deadline_secs = 1;
    let started = Arc::new(AtomicBool::new(false));
    let worker_b = RunningWorker::start(
        cfg_b,
        WorkerStores::from_local(Arc::clone(&local_b)),
        Arc::new(HangingSplitExecutor {
            started: Arc::clone(&started),
        }),
        alerts_b,
    )
    .await
    .unwrap();

    local_b
        .enqueue(Split {
            id: 202,
            job_id: 2,
            table: "lot_hist".into(),
            partition: None,
            payload: SplitPayload::Null {
                column: "ID".into(),
            },
            estimated_rows: None,
        })
        .await
        .unwrap();
    assert!(
        wait_until(Duration::from_secs(3), || async {
            started.load(Ordering::SeqCst)
        })
        .await
    );

    let drained = worker_b.shutdown().await.unwrap();
    assert!(!drained, "hanging split must trigger shutdown timeout");
    let events_b = rec_b.events.lock().await;
    assert!(
        events_b.iter().any(|e| e.code == "DSE-004"),
        "shutdown timeout must emit DSE-004 via dse-ops"
    );
    assert!(
        local_b.list_workers().await.unwrap().is_empty(),
        "worker must still deregister after shutdown timeout"
    );

    // Quick sanity check that StubJobExecutor compiles and executes splits cleanly
    let stub = StubJobExecutor;
    assert_eq!(
        stub.execute_split(&Split {
            id: 1,
            job_id: 1,
            table: "t".into(),
            partition: None,
            payload: SplitPayload::Null {
                column: "ID".into(),
            },
            estimated_rows: None,
        })
        .await
        .unwrap(),
        0
    );
    // Ensure LeaseStore import stays exercised cleanly
    let _ = local_b
        .acquire("check", "owner", Duration::from_secs(5))
        .await
        .unwrap();
}

#[derive(Default)]
struct DrainExecutor {
    started: AtomicBool,
    stop: AtomicBool,
}
#[async_trait]
impl JobExecutor for DrainExecutor {
    async fn execute_split(&self, _: &Split) -> Result<u64> {
        self.started.store(true, Ordering::SeqCst);
        while !self.stop.load(Ordering::SeqCst) {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        Ok(0)
    }
    fn on_shutdown(&self) {
        self.stop.store(true, Ordering::SeqCst);
    }
}

async fn shutdown_completion_case(cdc: bool) {
    let local = Arc::new(Local::default());
    let executor = Arc::new(DrainExecutor::default());
    let alerts = WorkerAlertRouter::new(
        ConfigRepo::new(local.clone()),
        vec![],
        Arc::new(EnvSecretProvider::new()),
    );
    let worker = RunningWorker::start(
        test_worker_config("draining", vec![]),
        WorkerStores::from_local(local.clone()),
        executor.clone(),
        alerts,
    )
    .await
    .unwrap();
    let action = if cdc {
        dse_jobs::JobAction::CdcStream(Default::default())
    } else {
        dse_jobs::JobAction::DataInit(Default::default())
    };
    let mut spec = dse_jobs::JobSpec::new("lot_hist", action);
    // The fake executor tests dispatch completion only, not approval verification.
    if !cdc {
        spec.approval_id = Some(1);
    }
    local
        .enqueue(spec.into_split(902, 1).unwrap())
        .await
        .unwrap();
    assert!(
        wait_until(Duration::from_secs(3), || async {
            executor.started.load(Ordering::SeqCst)
        })
        .await
    );
    assert!(worker.shutdown().await.unwrap());
    let leased = local
        .lease("survivor", 1, Duration::from_secs(30))
        .await
        .unwrap();
    assert_eq!(
        leased.len(),
        usize::from(cdc),
        "only CDC drains may requeue"
    );
    if cdc {
        assert_eq!(leased[0].split.id, 902);
    }
}

#[tokio::test]
async fn drained_cdc_is_immediately_leasable_after_shutdown() {
    shutdown_completion_case(true).await;
}

#[tokio::test]
async fn completed_datainit_during_shutdown_is_not_requeued() {
    shutdown_completion_case(false).await;
}

struct ResultByTableExecutor;

#[async_trait]
impl JobExecutor for ResultByTableExecutor {
    async fn execute_split(&self, split: &Split) -> Result<u64> {
        if split.table == "bad_table" {
            return Err(Error::InvalidInput("boom".into()));
        }
        Ok(1)
    }
}

#[tokio::test]
async fn job_duration_and_last_success_metrics_recorded_by_runtime() {
    let local = Arc::new(Local::default());
    let alerts = WorkerAlertRouter::new(
        ConfigRepo::new(local.clone()),
        vec![],
        Arc::new(EnvSecretProvider::new()),
    );
    let worker = RunningWorker::start(
        test_worker_config("metrics-w", vec![]),
        WorkerStores::from_local(local.clone()),
        Arc::new(ResultByTableExecutor),
        alerts,
    )
    .await
    .unwrap();

    let ok_spec =
        dse_jobs::JobSpec::new("orders", dse_jobs::JobAction::BatchIncr(Default::default()));
    let err_spec =
        dse_jobs::JobSpec::new("bad_table", dse_jobs::JobAction::Full(Default::default()));
    local
        .enqueue(ok_spec.into_split(1001, 10).unwrap())
        .await
        .unwrap();
    local
        .enqueue(err_spec.into_split(1002, 11).unwrap())
        .await
        .unwrap();

    let done = wait_until(Duration::from_secs(3), || async {
        let m = worker.metrics().render_prometheus();
        m.contains("dse_job_duration_seconds_count{kind=\"batch_incr\"} 1")
            && m.contains("dse_job_duration_seconds_count{kind=\"full\"} 1")
    })
    .await;
    assert!(done, "worker runtime must record job duration histograms");

    let text = worker.metrics().render_prometheus();
    assert!(text.contains("dse_job_last_success_timestamp{kind=\"batch_incr\",table=\"orders\"} "));
    assert!(
        !text.contains("dse_job_last_success_timestamp{kind=\"full\",table=\"bad_table\"}"),
        "failed jobs must not update last_success_timestamp"
    );
    assert!(worker.shutdown().await.unwrap());
}
