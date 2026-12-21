//! Tier 0 Kubernetes API and S3-election load budgets (see "Backend load budgets" in
//! `docs/testing.md`). Uses the in-process fake Lease API server with request counters and
//! Tokio virtual time (`start_paused`); nothing sleeps in real time.
use chrono::Utc;
use dse_coord_k8s::mock_k8s::FakeK8sLeaseServer;
use dse_coord_k8s::{
    InspectorTableLister, K8sCoordConfig, K8sCoordNode, K8sLeaseConfig, LEADER_REFRESH_FLOOR,
    ManualClock, NodeHandle, WallClock, s3::S3Election,
};
use dse_coord_local::Local;
use dse_core::traits::{LeaderElection, SecretProvider, WorkQueue};
use dse_core::{Error, Split, SplitPayload};
use dse_state_s3::counting::{CountingLayer, ObjectOp};
use std::sync::Arc;
use std::time::Duration;
use tokio::time::Instant;

struct StaticSecret;

#[async_trait::async_trait]
impl SecretProvider for StaticSecret {
    async fn resolve(&self, _reference: &str) -> dse_core::Result<String> {
        Ok("load-budget-shared-rpc-secret-0123456789".into())
    }
}

async fn start_node(k8s: &FakeK8sLeaseServer, pod: &str, clock: &Arc<ManualClock>) -> NodeHandle {
    let cfg = K8sCoordConfig::for_local_test(pod, "dse-load-budget", "static");
    let client = k8s.client_for_pod(pod, &cfg.lease.namespace);
    let state = Arc::new(Local::new(clock.clone()));
    let lister = Arc::new(InspectorTableLister(Arc::clone(&state) as _));
    let (_node, handle) = K8sCoordNode::start_with_clock(
        cfg,
        client,
        state as _,
        lister as _,
        Arc::new(StaticSecret),
        clock.clone() as Arc<dyn WallClock>,
    )
    .await
    .unwrap();
    handle
}

fn split(id: u64) -> Split {
    Split {
        id,
        job_id: id,
        table: format!("t{id:04}"),
        partition: None,
        payload: SplitPayload::Holes(vec![id]),
        estimated_rows: Some(1),
    }
}

/// Steady-state election traffic per `retry_period` (2 s): the leader renews with GET + PUT,
/// each follower campaigns (GET, sees a live holder) and then inspects (a second GET). Budget
/// `2·W / retry_period` requests/s, independent of the number of tables `T` in the queue.
#[tokio::test(start_paused = true)]
async fn election_traffic_is_per_pod_and_independent_of_tables() {
    const PODS: usize = 3;
    const RUN: Duration = Duration::from_secs(120);
    let retry = K8sLeaseConfig::default().retry_period;
    let mut per_run = Vec::new();
    for tables in [50u64, 100] {
        let k8s = FakeK8sLeaseServer::new();
        let clock = Arc::new(ManualClock::new(Utc::now()));
        let mut handles = Vec::new();
        for p in 0..PODS {
            handles.push(start_node(&k8s, &format!("pod-{p}"), &clock).await);
        }
        // Elect pod-0 and fill its queue with one item per table.
        assert!(matches!(
            handles[0].node().step_election().await.unwrap(),
            dse_coord_k8s::ElectionStep::Leader { .. }
        ));
        for id in 1..=tables {
            handles[0].node().enqueue(split(id)).await.unwrap();
        }
        k8s.reset_request_counts();
        for h in &mut handles {
            h.start_election_loop();
        }
        let started = Instant::now();
        tokio::time::sleep(RUN).await;
        let secs = started.elapsed().as_secs_f64();
        let counts = k8s.request_counts();
        for h in handles {
            h.shutdown().await;
        }
        let rate = counts.served() as f64 / secs;
        let budget = 2.0 * PODS as f64 / retry.as_secs_f64() * 1.05;
        assert!(
            rate <= budget,
            "{tables} tables: {rate:.2} k8s req/s over budget {budget:.2} ({counts:?})"
        );
        per_run.push(counts.served());
    }
    let diff = per_run[0].abs_diff(per_run[1]);
    assert!(
        diff <= PODS as u64 * 2,
        "k8s API load must not depend on tables: {per_run:?}"
    );
}

/// Leader handover: no pod holds the Lease. Before the fix every routed coordination call
/// (work polls, renewals, heartbeats; ~T/5 + 5·W per second) did its own `GET Lease`. Now a
/// pod reads the record at most once per [`LEADER_REFRESH_FLOOR`], however many calls fail.
#[tokio::test(start_paused = true)]
async fn handover_leader_lookups_are_rate_limited_per_pod() {
    const CALLERS: u64 = 100;
    const WINDOW: Duration = Duration::from_secs(10);
    let k8s = FakeK8sLeaseServer::new();
    let clock = Arc::new(ManualClock::new(Utc::now()));
    let handle = start_node(&k8s, "pod-follower", &clock).await;
    k8s.reset_request_counts();
    let node = handle.node().clone();
    let started = Instant::now();
    // The floor runs on the node's wall clock (the lease clock); keep it in step with virtual time.
    let ticker = {
        let clock = clock.clone();
        tokio::spawn(async move {
            loop {
                tokio::time::sleep(Duration::from_millis(10)).await;
                clock.advance(Duration::from_millis(10));
            }
        })
    };
    let mut tasks = Vec::new();
    for c in 0..CALLERS {
        let node = node.clone();
        tasks.push(tokio::spawn(async move {
            // Spread the callers over the first second, like independent renew timers.
            tokio::time::sleep(Duration::from_millis(c * 10)).await;
            let mut calls = 0u64;
            while started.elapsed() < WINDOW {
                let r = node.lease("worker", 1, Duration::from_secs(15)).await;
                assert!(matches!(r, Err(Error::Backend(_))), "{r:?}");
                calls += 1;
                tokio::time::sleep(Duration::from_secs(1)).await;
            }
            calls
        }));
    }
    let mut calls = 0;
    for t in tasks {
        calls += t.await.unwrap();
    }
    ticker.abort();
    let secs = started.elapsed().as_secs_f64();
    let gets = k8s.request_counts().get;
    let budget = (secs / LEADER_REFRESH_FLOOR.as_secs_f64()).ceil() as u64 + 1;
    assert!(calls >= CALLERS * 9, "{calls} routed calls");
    assert!(
        gets <= budget,
        "{gets} GET Lease for {calls} routed calls in {secs:.1} s (budget {budget})"
    );
    handle.shutdown().await;
}

/// S3 election (MinIO or S3 without a Kubernetes API): request cost per election step.
/// `If-Match` mode reads `leader.json` with HEAD + GET + HEAD and the leader adds one PUT;
/// create-only (journal) mode reads with LIST + GET and the leader adds PUT + LIST, plus a
/// batch DELETE once the journal is 32 slots behind. Budget per pod per `retry_period`:
/// at most 3 reads and, for the leader, 2 more requests.
#[tokio::test(start_paused = true)]
async fn s3_election_requests_per_step_are_bounded() {
    let counts = CountingLayer::default();
    let op = opendal::Operator::new(opendal::services::Memory::default())
        .unwrap()
        .layer(counts.clone());
    let clock = Arc::new(ManualClock::new(Utc::now()));
    let cfg = K8sLeaseConfig {
        leader_addr: Some("127.0.0.1:1".into()),
        ..K8sLeaseConfig::default()
    };
    let leader = S3Election::new(op.clone(), cfg.clone(), clock.clone() as _)
        .await
        .unwrap();
    let follower = S3Election::new(op, cfg.clone(), clock.clone() as _)
        .await
        .unwrap();
    let lease = leader
        .campaign("pod-0", cfg.lease_duration)
        .await
        .unwrap()
        .unwrap();
    counts.reset();
    const STEPS: u64 = 60;
    for _ in 0..STEPS {
        tokio::time::sleep(cfg.retry_period).await;
        clock.advance(cfg.retry_period);
        leader.renew(&lease, cfg.lease_duration).await.unwrap();
        assert!(follower.inspect_leader().await.unwrap().is_some());
    }
    let total = counts.total();
    assert!(
        total <= STEPS * (3 + 5),
        "{total} S3 requests for {STEPS} leader + follower steps ({:?})",
        counts.snapshot()
    );
    // No per-step LIST in If-Match mode; journal mode LISTs are bounded by the per-step budget.
    if leader.uses_if_match() {
        assert_eq!(counts.get(ObjectOp::List), 0, "{:?}", counts.snapshot());
    }
}
