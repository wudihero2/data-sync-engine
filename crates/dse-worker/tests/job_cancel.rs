//! Tier 0: cooperative cancel through the worker runtime (Local store, paused time).
//!
//! A cancel record (`dse_jobs::request_cancel`) for a running job sets its token at the next
//! poll; the job stops at its next safe point and the work item fails as cancelled, is not
//! retried, raises no alert, and the record becomes `applied`. A job cancelled while queued
//! stops before any work. A job that finishes before a safe point (a swap) completes and the
//! record becomes `moot`. An error wrapped by some layer after a cancel still ends the job as
//! cancelled (never retried). A transient error after the job's point of no return (its
//! swap, `CancelToken::seal`) is retried, not cancelled, so swap recovery finishes the job.

use async_trait::async_trait;
use dse_coord_local::Local;
use dse_core::traits::{RuntimeInspector, WorkItemState, WorkQueue};
use dse_core::{Error, Result, Split, SplitPayload};
use dse_jobs::cancel::load_cancel;
use dse_jobs::{CancelState, request_cancel};
use dse_ops::{AlertEvent, DeliveryOutcome, EnvSecretProvider, RichNotifier};
use dse_server::ConfigRepo;
use dse_worker::{
    JobExecutor, RebalanceSettings, RunningWorker, WorkerAlertRouter, WorkerConfig, WorkerStores,
};
use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use std::time::Duration;

#[derive(Clone, Default)]
struct RecordingNotifier {
    events: Arc<tokio::sync::Mutex<Vec<AlertEvent>>>,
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

/// How a test job behaves; each runs up to 100 "batches" of 1 s.
#[derive(Clone, Copy)]
enum Mode {
    /// Checks the cancel token between batches.
    SafePoints,
    /// Checks the token but wraps the error (as a lossy layer might).
    WrapsError,
    /// Never checks (a job inside its swap): finishes after 20 batches.
    NoSafePoint,
    /// Seals its token (the swap committed), then the first attempt fails with a transient
    /// error after 10 s; a retry succeeds at once (swap recovery).
    PostSwapTransient,
}

#[derive(Default)]
struct Exec {
    modes: Mutex<HashMap<u64, Mode>>,
    attempts: Mutex<HashMap<u64, u32>>,
    batches: Mutex<HashMap<u64, u32>>,
}

impl Exec {
    fn get(m: &Mutex<HashMap<u64, u32>>, id: u64) -> u32 {
        m.lock().unwrap().get(&id).copied().unwrap_or(0)
    }
}

#[async_trait]
impl JobExecutor for Exec {
    async fn execute_split(&self, split: &Split) -> Result<u64> {
        *self.attempts.lock().unwrap().entry(split.id).or_default() += 1;
        let mode = self.modes.lock().unwrap()[&split.id];
        if matches!(mode, Mode::PostSwapTransient) {
            dse_core::CancelToken::current().seal();
            if Self::get(&self.attempts, split.id) == 1 {
                tokio::time::sleep(Duration::from_secs(10)).await;
                return Err(Error::Backend(
                    "post-swap watermark update: backend busy".into(),
                ));
            }
            return Ok(1);
        }
        let limit: u32 = if matches!(mode, Mode::NoSafePoint) {
            20
        } else {
            100
        };
        for _ in 0..limit {
            match mode {
                Mode::SafePoints => dse_core::check_cancelled("between batches")?,
                Mode::WrapsError => dse_core::check_cancelled("between batches")
                    .map_err(|e| Error::Backend(format!("wrapped: {e}")))?,
                Mode::NoSafePoint | Mode::PostSwapTransient => {}
            }
            tokio::time::sleep(Duration::from_secs(1)).await;
            *self.batches.lock().unwrap().entry(split.id).or_default() += 1;
        }
        Ok(u64::from(limit))
    }

    fn manages_enumerator_leases(&self) -> bool {
        true
    }
}

fn split(id: u64) -> Split {
    Split {
        id,
        job_id: id,
        table: format!("t{id}"),
        partition: None,
        payload: SplitPayload::Serial {
            lower: Some(1),
            upper: Some(10),
        },
        estimated_rows: None,
    }
}

async fn state_of(local: &Local, id: u64) -> (WorkItemState, String) {
    let item = local
        .list_work_items(0)
        .await
        .unwrap()
        .into_iter()
        .find(|w| w.split.id == id)
        .unwrap();
    (item.state, item.failure_reason.unwrap_or_default())
}

async fn record_state(local: &Local, id: u64) -> CancelState {
    load_cancel(local, id).await.unwrap().unwrap().1.state
}

async fn start(
    local: &Arc<Local>,
    exec: Arc<Exec>,
    worker_id: &str,
) -> (RunningWorker, RecordingNotifier) {
    let notifier = RecordingNotifier::default();
    let alerts = WorkerAlertRouter::new(
        ConfigRepo::new(local.clone()),
        vec![],
        Arc::new(EnvSecretProvider::new()),
    )
    .with_extra_notifier(Arc::new(notifier.clone()));
    let cfg = WorkerConfig {
        worker_id: worker_id.into(),
        health_bind: "127.0.0.1:0".into(),
        heartbeat_interval_secs: 5,
        heartbeat_ttl_secs: 30,
        lease_ttl_secs: 15,
        lease_renew_interval_secs: 5,
        poll_interval_ms: 50,
        shutdown_deadline_secs: 5,
        reader_concurrency: 8,
        ..Default::default()
    };
    let worker = RunningWorker::start_with_rebalance(
        cfg,
        WorkerStores::from_local(local.clone()),
        exec,
        alerts,
        RebalanceSettings {
            enabled: false,
            cooldown: Duration::from_secs(30),
        },
    )
    .await
    .unwrap();

    (worker, notifier)
}

#[tokio::test(start_paused = true)]
async fn cancel_stops_running_and_queued_jobs_at_safe_points() {
    let local = Arc::new(Local::default());
    let now = chrono::Utc::now();
    let exec = Arc::new(Exec::default());
    {
        let mut m = exec.modes.lock().unwrap();
        m.insert(1, Mode::SafePoints);
        m.insert(2, Mode::SafePoints);
        m.insert(3, Mode::WrapsError);
        m.insert(4, Mode::NoSafePoint);
    }
    // Job 2 is cancelled while still queued.
    request_cancel(local.as_ref(), 2, "alice", "queued", now)
        .await
        .unwrap();
    for id in 1..=4 {
        local.enqueue(split(id)).await.unwrap();
    }

    let (worker, notifier) = start(&local, exec.clone(), "w-cancel-1").await;

    // Jobs 1, 3 and 4 run; cancel them (default poll interval 5 s).
    tokio::time::sleep(Duration::from_secs(3)).await;
    for id in [1, 3, 4] {
        request_cancel(local.as_ref(), id, "bob", "overlap", now)
            .await
            .unwrap();
    }
    tokio::time::sleep(Duration::from_secs(30)).await;

    // 1: stopped at a safe point within one poll interval, failed as cancelled, applied.
    let (st, reason) = state_of(&local, 1).await;
    assert_eq!(st, WorkItemState::Failed);
    assert!(reason.contains("cancelled by bob: overlap"), "{reason}");
    assert!(Exec::get(&exec.batches, 1) <= 10, "ran past the poll");
    assert_eq!(record_state(&local, 1).await, CancelState::Applied);

    // 2: cancelled while queued: the executor never ran (no reads, no slots, no DDL).
    let (st, reason) = state_of(&local, 2).await;
    assert_eq!(st, WorkItemState::Failed);
    assert!(reason.contains("cancelled by alice: queued"), "{reason}");
    assert_eq!(
        Exec::get(&exec.attempts, 2),
        0,
        "a queued cancel ran the job"
    );
    assert_eq!(record_state(&local, 2).await, CancelState::Applied);

    // 3: the wrapped error still ends it as cancelled (not retried).
    let (st, reason) = state_of(&local, 3).await;
    assert_eq!(st, WorkItemState::Failed);
    assert!(reason.starts_with("cancelled:"), "{reason}");
    assert_eq!(record_state(&local, 3).await, CancelState::Applied);

    // 4: no safe point before it finished: done, record moot.
    let (st, _) = state_of(&local, 4).await;
    assert_eq!(st, WorkItemState::Done);
    assert_eq!(Exec::get(&exec.batches, 4), 20);
    assert_eq!(record_state(&local, 4).await, CancelState::Moot);

    // Never retried, never alerted.
    for id in [1, 3, 4] {
        assert_eq!(Exec::get(&exec.attempts, id), 1, "job {id} retried");
    }
    assert!(notifier.events.lock().await.is_empty());

    // A rerun after an applied cancel runs normally (only `requested` records cancel).
    exec.modes.lock().unwrap().insert(1, Mode::NoSafePoint);
    local.rerun(1).await.unwrap();
    tokio::time::sleep(Duration::from_secs(30)).await;
    assert_eq!(state_of(&local, 1).await.0, WorkItemState::Done);

    worker.shutdown().await.unwrap();
}

/// Review rv-jobs #1: the swap committed (token sealed), an operator cancels, then a
/// post-swap step fails with a transient error. The job must be retried (swap recovery resets
/// the watermark), not ended as cancelled; the late cancel is moot.
#[tokio::test(start_paused = true)]
async fn post_swap_transient_error_after_cancel_is_retried_not_cancelled() {
    let local = Arc::new(Local::default());
    let exec = Arc::new(Exec::default());
    exec.modes
        .lock()
        .unwrap()
        .insert(5, Mode::PostSwapTransient);
    // A DataInit: the worker leaves its entry check to the job (swap recovery runs first).
    let mut spec = dse_jobs::JobSpec::new("t5", dse_jobs::JobAction::DataInit(Default::default()));
    spec.approval_id = Some(1);
    local.enqueue(spec.into_split(5, 5).unwrap()).await.unwrap();
    let (worker, notifier) = start(&local, exec.clone(), "w-cancel-2").await;

    tokio::time::sleep(Duration::from_secs(3)).await;
    request_cancel(local.as_ref(), 5, "bob", "too late", chrono::Utc::now())
        .await
        .unwrap();
    tokio::time::sleep(Duration::from_secs(120)).await;

    let (st, reason) = state_of(&local, 5).await;
    assert_eq!(st, WorkItemState::Done, "{reason}");
    assert_eq!(
        Exec::get(&exec.attempts, 5),
        2,
        "the retry ran swap recovery"
    );
    assert_eq!(record_state(&local, 5).await, CancelState::Moot);
    assert!(notifier.events.lock().await.is_empty());
    worker.shutdown().await.unwrap();
}
