//! Fast Tier 0 regression guards for WP-09:
//! - Batched worker-level `work_queue` and `EnumeratorLease` renewal loops (`O(1)` tasks for 300 streams)
//! - Capped exponential retry backoff (`1s -> 60s` with ±25% jitter) for failing non-CDC splits
//!   without silently dropping retryable jobs as `Done`

use async_trait::async_trait;
use dse_coord_local::Local;
use dse_core::traits::{LeaseStore, RuntimeInspector, WorkItemState, WorkQueue};
use dse_core::{Error, Result, Split, SplitPayload};
use dse_engine::EnumeratorLease;
use dse_engine::runtime::active_enumerator_renewal_tasks;
use dse_ops::EnvSecretProvider;
use dse_server::ConfigRepo;
use dse_worker::{
    JobExecutor, RebalanceSettings, RunningWorker, WorkerAlertRouter, WorkerConfig, WorkerStores,
    runtime::active_work_lease_renewal_tasks,
};
use std::sync::{
    Arc, Mutex,
    atomic::{AtomicBool, AtomicUsize, Ordering},
};
use std::time::Duration;
use tokio::sync::Notify;

struct HoldingStreamExecutor {
    active: AtomicUsize,
    shutdown: AtomicBool,
    wake: Notify,
}

impl HoldingStreamExecutor {
    fn new() -> Self {
        Self {
            active: AtomicUsize::new(0),
            shutdown: AtomicBool::new(false),
            wake: Notify::new(),
        }
    }
}

#[async_trait]
impl JobExecutor for HoldingStreamExecutor {
    async fn execute_split(&self, _split: &Split) -> Result<u64> {
        self.active.fetch_add(1, Ordering::SeqCst);
        while !self.shutdown.load(Ordering::SeqCst) {
            self.wake.notified().await;
        }
        Ok(0)
    }

    fn manages_enumerator_leases(&self) -> bool {
        true
    }

    fn on_shutdown(&self) {
        self.shutdown.store(true, Ordering::SeqCst);
        self.wake.notify_waiters();
    }
}

#[tokio::test(start_paused = true)]
async fn batched_lease_renewals_bound_tasks_and_rpcs() {
    const STREAMS: usize = 300;
    let local = Arc::new(Local::default());

    // 1. 300 active EnumeratorLeases must share a single renewal hub task.
    let mut enum_leases = Vec::with_capacity(STREAMS);
    for i in 0..STREAMS {
        let mut lease = EnumeratorLease::acquire(
            local.clone() as Arc<dyn LeaseStore>,
            &format!("enum_t{i}"),
            "w1",
            Duration::from_secs(15),
        )
        .await
        .unwrap()
        .unwrap();
        lease.start_background_renewal(Duration::from_secs(5));
        enum_leases.push(lease);
    }

    // 2. 300 active cdc_stream work items on a RunningWorker must share a single work-lease
    //    renewal task.
    for i in 0..STREAMS {
        let spec = dse_jobs::JobSpec::new(
            format!("stream_t{i}"),
            dse_jobs::JobAction::CdcStream(Default::default()),
        );
        local
            .enqueue(spec.into_split(10_000 + i as u64, 1).unwrap())
            .await
            .unwrap();
    }

    let cfg = WorkerConfig {
        worker_id: "w-batch-1".into(),
        health_bind: "127.0.0.1:0".into(),
        heartbeat_interval_secs: 5,
        heartbeat_ttl_secs: 30,
        lease_ttl_secs: 15,
        lease_renew_interval_secs: 5,
        poll_interval_ms: 50,
        shutdown_deadline_secs: 5,
        reader_concurrency: STREAMS + 16,
        ..Default::default()
    };
    let exec = Arc::new(HoldingStreamExecutor::new());
    let alerts = WorkerAlertRouter::new(
        ConfigRepo::new(local.clone()),
        vec![],
        Arc::new(EnvSecretProvider::new()),
    );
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

    // Advance virtual time until all 300 streams are active, then run 15s of renewals.
    for _ in 0..200 {
        if exec.active.load(Ordering::SeqCst) >= STREAMS {
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert_eq!(exec.active.load(Ordering::SeqCst), STREAMS);

    tokio::time::sleep(Duration::from_secs(15)).await;

    let enum_tasks = active_enumerator_renewal_tasks();
    assert!(
        (1..=4).contains(&enum_tasks),
        "300 EnumeratorLeases must run on O(1) shared renewal hub tasks, got {enum_tasks}"
    );
    let work_tasks = active_work_lease_renewal_tasks();
    assert!(
        (1..=4).contains(&work_tasks),
        "300 active work_queue splits must run on O(1) worker-level renewal tasks, got {work_tasks}"
    );
    assert!(
        enum_leases.iter().all(|l| !l.is_lost()),
        "all 300 EnumeratorLeases must remain healthy across 15s of virtual time"
    );

    worker.shutdown().await.unwrap();
    for l in enum_leases {
        l.release().await.unwrap();
    }
}

struct FailingNonCdcExecutor {
    attempts: Mutex<Vec<tokio::time::Instant>>,
    should_fail: AtomicBool,
}

#[async_trait]
impl JobExecutor for FailingNonCdcExecutor {
    async fn execute_split(&self, _split: &Split) -> Result<u64> {
        self.attempts
            .lock()
            .unwrap()
            .push(tokio::time::Instant::now());
        if self.should_fail.load(Ordering::SeqCst) {
            Err(Error::Backend("simulated transient Oracle error".into()))
        } else {
            Ok(10)
        }
    }

    fn manages_enumerator_leases(&self) -> bool {
        true
    }
}

#[tokio::test(start_paused = true)]
async fn non_cdc_split_failure_backs_off_with_capped_exponential_delay_and_recovers() {
    let local = Arc::new(Local::default());
    let split = Split {
        id: 4242,
        job_id: 99,
        table: "batch_tbl".into(),
        partition: None,
        payload: SplitPayload::Serial {
            lower: Some(1),
            upper: Some(10),
        },
        estimated_rows: Some(10),
    };
    local.enqueue(split).await.unwrap();

    let exec = Arc::new(FailingNonCdcExecutor {
        attempts: Mutex::new(Vec::new()),
        should_fail: AtomicBool::new(true),
    });
    let cfg = WorkerConfig {
        worker_id: "w-retry-1".into(),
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
    let alerts = WorkerAlertRouter::new(
        ConfigRepo::new(local.clone()),
        vec![],
        Arc::new(EnvSecretProvider::new()),
    );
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

    // During a 180 s outage, capped exponential backoff (1s -> 60s with ±25% jitter) bounds
    // retries to <= 10 attempts (instead of thousands) without silently marking the job Done.
    tokio::time::sleep(Duration::from_secs(180)).await;

    let attempts = exec.attempts.lock().unwrap().clone();
    assert!(
        (6..=10).contains(&attempts.len()),
        "expected 6..=10 backed-off attempts over 180 s outage, got {}",
        attempts.len()
    );
    let items = local.list_work_items(0).await.unwrap();
    assert_ne!(
        items[0].state,
        WorkItemState::Done,
        "retryable non-CDC split must not be silently marked Done during an outage"
    );

    let gaps: Vec<Duration> = attempts
        .windows(2)
        .map(|w| w[1].saturating_duration_since(w[0]))
        .collect();
    assert!(
        gaps[0] >= Duration::from_millis(700),
        "first retry must back off (got {:?})",
        gaps[0]
    );
    assert!(
        gaps[gaps.len() - 1] >= Duration::from_secs(30),
        "backoff must grow toward the 60 s cap: gaps = {gaps:?}"
    );

    // Once the backend recovers, the split completes cleanly.
    exec.should_fail.store(false, Ordering::SeqCst);
    tokio::time::sleep(Duration::from_secs(90)).await;
    let items = local.list_work_items(0).await.unwrap();
    assert_eq!(
        items[0].state,
        WorkItemState::Done,
        "split must complete once transient backend error clears"
    );

    worker.shutdown().await.unwrap();
}
