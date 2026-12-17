//! Cluster-free tests for `dse-coord-k8s`:
//! - `kube-rs` `LeaderElection` conformance (both `tower::service_fn` and real loopback TCP HTTP)
//! - 3-node in-process `dse-core` conformance suites (`LeaseStore`, `WorkQueue`, `TriggerDedup`,
//!   `ConcurrencyLimiter`, `WorkerRegistry`) + `RuntimeInspector` consistency across leader/followers
//! - Leader failover with `StateStore` checkpoint rebuild and fencing-token bump
//! - Network partition where the old leader keeps writing (self-fenced + hard `StateStore`/leader fenced)
//! - Lease expiry with concurrent takeover race (`resourceVersion` CAS) and stale-token rejection.

use chrono::Utc;
use dse_coord_k8s::mock_k8s::FakeK8sLeaseServer;
use dse_coord_k8s::{
    ElectionStep, InspectorTableLister, K8sCoordConfig, K8sCoordNode, K8sLeaseConfig,
    K8sLeaseElection, ManualClock, NodeHandle, TrackedTables, leader_fencing_token,
};
use dse_coord_local::Local;
use dse_core::traits::{
    Checkpoint, ConcurrencyLimiter, LeaderElection, LeaseStore, RuntimeInspector, StateStore,
    WorkItemState, WorkQueue, WorkerInfo, WorkerRegistry,
};
use dse_core::{Error, Split, SplitPayload, conformance};
use serde_json::json;
use std::sync::Arc;
use std::time::Duration;

struct ThreeNodeCluster {
    k8s: FakeK8sLeaseServer,
    clock: Arc<ManualClock>,
    state_store: Arc<Local>,
    nodes: Vec<K8sCoordNode>,
    handles: Vec<NodeHandle>,
}

impl ThreeNodeCluster {
    async fn start(lease_name: &str, lease_duration: Duration, renew_deadline: Duration) -> Self {
        let k8s = FakeK8sLeaseServer::new();
        let clock = Arc::new(ManualClock::new(Utc::now()));
        let state_store = Arc::new(Local::new(clock.clone()));
        let table_lister = Arc::new(InspectorTableLister(Arc::clone(&state_store) as _));

        let mut nodes = Vec::with_capacity(3);
        let mut handles = Vec::with_capacity(3);

        for i in 1..=3 {
            let pod_id = format!("pod-{i}");
            let mut cfg = K8sCoordConfig::for_local_test(&pod_id, lease_name);
            cfg.lease.lease_duration = lease_duration;
            cfg.lease.renew_deadline = renew_deadline;
            cfg.lease.retry_period = Duration::from_millis(50);

            let client = k8s.client_for_pod(&pod_id, &cfg.lease.namespace);
            let (node, handle) = K8sCoordNode::start_with_clock(
                cfg,
                client,
                Arc::clone(&state_store) as _,
                Arc::clone(&table_lister) as _,
                clock.clone(),
            )
            .await
            .unwrap();
            nodes.push(node);
            handles.push(handle);
        }

        // Elect pod-1 as initial leader and let pod-2 / pod-3 discover it as followers
        assert!(matches!(
            nodes[0].step_election().await.unwrap(),
            ElectionStep::Leader { .. }
        ));
        assert!(matches!(
            nodes[1].step_election().await.unwrap(),
            ElectionStep::Follower { ref leader_id, .. } if leader_id == "pod-1"
        ));
        assert!(matches!(
            nodes[2].step_election().await.unwrap(),
            ElectionStep::Follower { ref leader_id, .. } if leader_id == "pod-1"
        ));

        Self {
            k8s,
            clock,
            state_store,
            nodes,
            handles,
        }
    }

    async fn shutdown(self) {
        for h in self.handles {
            h.shutdown().await;
        }
    }
}

#[tokio::test]
async fn k8s_lease_election_passes_conformance_via_tower_service_and_real_loopback_http() {
    // 1. Via tower::service_fn client
    let clock = Arc::new(ManualClock::new(Utc::now()));
    let k8s = FakeK8sLeaseServer::new();
    let seq = std::sync::atomic::AtomicU64::new(0);
    conformance::leader(
        || {
            let id = seq.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            let client = k8s.client_for_pod(format!("test-pod-{id}"), "default");
            K8sLeaseElection::with_clock(
                client,
                K8sLeaseConfig {
                    lease_name: format!("dse-leader-svc-{id}"),
                    ..Default::default()
                },
                clock.clone(),
            )
            .unwrap()
        },
        |d| clock.advance(d),
    )
    .await;

    // 2. Via real loopback TCP HTTP + kube::Client::try_from(kube::Config::new(uri))
    let bound = k8s.bind_loopback().await;
    let uri: http::Uri = bound.uri().parse().unwrap();
    let http_client = kube::Client::try_from(kube::Config::new(uri)).unwrap();
    let clock_http = Arc::new(ManualClock::new(Utc::now()));
    let seq_http = std::sync::atomic::AtomicU64::new(0);
    conformance::leader(
        || {
            let id = seq_http.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            K8sLeaseElection::with_clock(
                http_client.clone(),
                K8sLeaseConfig {
                    lease_name: format!("dse-leader-tcp-{id}"),
                    ..Default::default()
                },
                clock_http.clone(),
            )
            .unwrap()
        },
        |d| clock_http.advance(d),
    )
    .await;
    bound.shutdown().await;

    // Verify fencing token monotonicity and holder_identity differentiation
    let t1_a = leader_fencing_token(1, "pod-a").unwrap();
    let t1_b = leader_fencing_token(1, "pod-b").unwrap();
    let t2_a = leader_fencing_token(2, "pod-a").unwrap();
    assert_ne!(t1_a, t1_b);
    assert!(t2_a > t1_a && t2_a > t1_b);
}

#[tokio::test]
async fn three_node_cluster_passes_all_dse_core_coordination_conformance_suites() {
    // Give the cluster leader a long lease_duration so sub-lease TTL advances (10s..20s)
    // inside conformance tests expire sub-leases without expiring the cluster leader itself.
    let long_lease = Duration::from_secs(600);
    let long_renew = Duration::from_secs(500);

    // 1. LeaseStore conformance executed from follower pod-2 (routed over HTTP to leader pod-1)
    {
        let cluster = ThreeNodeCluster::start("conf-lease", long_lease, long_renew).await;
        let follower = cluster.nodes[1].clone();
        let clock = cluster.clock.clone();
        conformance::lease_store(move || follower.clone(), move |d| clock.advance(d)).await;
        cluster.shutdown().await;
    }

    // 2. WorkQueue conformance executed from follower pod-3
    {
        let cluster = ThreeNodeCluster::start("conf-work", long_lease, long_renew).await;
        let follower = cluster.nodes[2].clone();
        let clock = cluster.clock.clone();
        conformance::work_queue(move || follower.clone(), move |d| clock.advance(d)).await;
        cluster.shutdown().await;
    }

    // 3. TriggerDedup conformance (50 concurrent tasks from follower pod-2)
    {
        let cluster = ThreeNodeCluster::start("conf-dedup", long_lease, long_renew).await;
        let follower = cluster.nodes[1].clone();
        conformance::trigger_dedup(move || follower.clone()).await;
        cluster.shutdown().await;
    }

    // 4. ConcurrencyLimiter conformance (100 concurrent tasks from follower pod-3)
    {
        let cluster = ThreeNodeCluster::start("conf-limit", long_lease, long_renew).await;
        let follower = cluster.nodes[2].clone();
        let clock = cluster.clock.clone();
        conformance::concurrency_limiter(move || follower.clone(), move |d| clock.advance(d)).await;
        cluster.shutdown().await;
    }

    // 5. WorkerRegistry conformance executed from follower pod-2
    {
        let cluster = ThreeNodeCluster::start("conf-workers", long_lease, long_renew).await;
        let follower = cluster.nodes[1].clone();
        let clock = cluster.clock.clone();
        conformance::worker_registry(move || follower.clone(), move |d| clock.advance(d)).await;
        cluster.shutdown().await;
    }
}

#[tokio::test]
async fn three_node_runtime_inspector_is_consistent_across_leader_and_followers() {
    let cluster = ThreeNodeCluster::start(
        "inspect-3node",
        Duration::from_secs(600),
        Duration::from_secs(500),
    )
    .await;
    let leader = &cluster.nodes[0];
    let follower_a = &cluster.nodes[1];
    let follower_b = &cluster.nodes[2];

    let s1 = Split {
        id: 101,
        job_id: 1,
        table: "lot_hist".into(),
        partition: None,
        payload: SplitPayload::Serial {
            lower: Some(1),
            upper: Some(100),
        },
        estimated_rows: Some(100),
    };
    let s2 = Split {
        id: 102,
        job_id: 1,
        table: "lot_hist".into(),
        partition: None,
        payload: SplitPayload::Serial {
            lower: Some(101),
            upper: Some(500),
        },
        estimated_rows: Some(400),
    };
    follower_a.enqueue(s1).await.unwrap();
    follower_b.enqueue(s2).await.unwrap();

    let leased = follower_a
        .lease("worker-2", 1, Duration::from_secs(30))
        .await
        .unwrap();
    assert_eq!(leased.len(), 1);
    assert_eq!(leased[0].split.id, 102);

    let enum_lease = LeaseStore::acquire(
        follower_b,
        "enum:lot_hist",
        "worker-3",
        Duration::from_secs(30),
    )
    .await
    .unwrap()
    .unwrap();
    assert!(enum_lease.token > leader.leader_token_offset().await.unwrap());

    let w_info = WorkerInfo {
        id: "worker-2".into(),
        host: "pod-2.dse.svc".into(),
        version: "0.1.0".into(),
        capabilities: vec!["cdc".into()],
    };
    follower_a
        .register(&w_info, Duration::from_secs(30))
        .await
        .unwrap();

    cluster
        .state_store
        .save_batch(&[
            Checkpoint {
                table: "tbl_b".into(),
                token: enum_lease.token,
                state: json!({"hw": 10}),
            },
            Checkpoint {
                table: "tbl_a".into(),
                token: enum_lease.token,
                state: json!({"hw": 20}),
            },
        ])
        .await
        .unwrap();

    // Leader and both followers see identical RuntimeInspector output
    for node in [leader, follower_a, follower_b] {
        let cur_leader = RuntimeInspector::current_leader(node)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(cur_leader.owner, "pod-1");
        assert!(cur_leader.active);

        let work = RuntimeInspector::list_work_items(node, 50).await.unwrap();
        assert_eq!(work.len(), 2);
        let w102 = work.iter().find(|w| w.split.id == 102).unwrap();
        assert_eq!(w102.state, WorkItemState::Leased);
        assert_eq!(w102.token, Some(leased[0].lease.token));

        let leases = RuntimeInspector::list_leases(node, 50).await.unwrap();
        assert!(
            leases
                .iter()
                .any(|l| l.key == enum_lease.key && l.token == enum_lease.token && l.active)
        );

        let workers = RuntimeInspector::list_workers(node).await.unwrap();
        assert_eq!(workers.len(), 1);
        assert_eq!(workers[0].info, w_info);

        let cp_tables = RuntimeInspector::list_checkpoint_tables(node)
            .await
            .unwrap();
        assert_eq!(cp_tables, vec!["tbl_a".to_string(), "tbl_b".to_string()]);
    }

    cluster.shutdown().await;
}

#[tokio::test]
async fn leader_failover_rebuilds_from_statestore_bumps_fencing_tokens_and_reroutes_followers() {
    let mut cluster = ThreeNodeCluster::start(
        "failover-3node",
        Duration::from_secs(15),
        Duration::from_secs(10),
    )
    .await;

    let pod1 = cluster.nodes[0].clone();
    let pod2 = cluster.nodes[1].clone();
    let pod3 = cluster.nodes[2].clone();

    // 1. Term 1 (pod-1 is leader): follower pod-3 acquires table lease & writes StateStore checkpoint
    let l1 = LeaseStore::acquire(&pod3, "enum:lot_hist", "worker-3", Duration::from_secs(30))
        .await
        .unwrap()
        .unwrap();
    let lim1 =
        ConcurrencyLimiter::acquire(&pod3, "oracle:mfga", "worker-3", 2, Duration::from_secs(30))
            .await
            .unwrap()
            .unwrap();
    cluster
        .state_store
        .save_batch(&[
            Checkpoint {
                table: "lot_hist".into(),
                token: l1.token,
                state: json!({"hw": 5000, "epoch": 1}),
            },
            Checkpoint {
                table: "orders".into(),
                token: l1.token,
                state: json!({"hw": 900, "epoch": 1}),
            },
        ])
        .await
        .unwrap();

    // 2. Failover: pod-1 gracefully resigns and shuts down
    let h1 = cluster.handles.remove(0);
    h1.shutdown().await;
    assert!(!pod1.is_leader().await);

    // 3. pod-2 takes over leadership -> rebuilds checkpoints from StateStore and bumps fencing tokens
    let step2 = pod2.step_election().await.unwrap();
    let (leader2_tok, offset2) = match step2 {
        ElectionStep::Leader {
            token,
            token_offset,
        } => (token, token_offset),
        other => panic!("expected pod-2 to become leader, got {other:?}"),
    };
    assert!(leader2_tok > l1.token);
    assert!(offset2 > l1.token);
    assert!(offset2 > lim1.token);

    let recovered = pod2.recovered_checkpoints().await.unwrap();
    assert_eq!(recovered.len(), 2);
    assert_eq!(recovered["lot_hist"].state["hw"], 5000);
    assert_eq!(recovered["orders"].state["hw"], 900);

    // 4. Follower pod-3 (which still cached pod-1's now-dead address!) automatically rediscovers
    //    pod-2 on its very next RPC!
    let l2 = LeaseStore::acquire(&pod3, "enum:lot_hist", "worker-3", Duration::from_secs(30))
        .await
        .unwrap()
        .unwrap();
    assert!(
        l2.token > l1.token && l2.token > offset2,
        "new leader must issue strictly higher fencing tokens"
    );

    // 5. Old tokens from term 1 are rejected with StaleToken by the new leader
    assert!(matches!(
        LeaseStore::renew(&pod3, &l1, Duration::from_secs(30)).await,
        Err(Error::StaleToken)
    ));
    assert!(matches!(
        LeaseStore::release(&pod3, &l1).await,
        Err(Error::StaleToken)
    ));
    assert!(matches!(
        ConcurrencyLimiter::release(&pod3, &lim1).await,
        Err(Error::StaleToken)
    ));

    // 6. New leader writes checkpoint with l2.token; old l1.token is fenced in StateStore too
    cluster
        .state_store
        .save_batch(&[Checkpoint {
            table: "lot_hist".into(),
            token: l2.token,
            state: json!({"hw": 5500, "epoch": 2}),
        }])
        .await
        .unwrap();
    assert!(matches!(
        cluster
            .state_store
            .save_batch(&[Checkpoint {
                table: "lot_hist".into(),
                token: l1.token,
                state: json!({"hw": 5001, "epoch": 1}),
            }])
            .await,
        Err(Error::StaleToken)
    ));

    cluster.shutdown().await;
}

#[tokio::test]
async fn network_partition_fences_old_leader_that_keeps_writing() {
    let cluster = ThreeNodeCluster::start(
        "partition-3node",
        Duration::from_secs(15),
        Duration::from_secs(10),
    )
    .await;

    let pod1 = &cluster.nodes[0];
    let pod2 = &cluster.nodes[1];
    let pod3 = &cluster.nodes[2];

    // 1. Term 1: pod-1 is leader, acquires table lease L1 and writes checkpoint hw=100
    let l1 = LeaseStore::acquire(pod1, "enum:lot_hist", "pod-1", Duration::from_secs(30))
        .await
        .unwrap()
        .unwrap();
    cluster
        .state_store
        .save_batch(&[Checkpoint {
            table: "lot_hist".into(),
            token: l1.token,
            state: json!({"hw": 100}),
        }])
        .await
        .unwrap();

    // 2. Partition pod-1 away from Kubernetes API server
    cluster.k8s.partition_pod("pod-1").await;

    // At t = 5s (< renew_deadline=10s): renew fails with Backend error, lease still active on K8s
    cluster.clock.advance(Duration::from_secs(5));
    assert!(matches!(pod1.step_election().await, Err(Error::Backend(_))));
    assert!(matches!(
        pod2.step_election().await.unwrap(),
        ElectionStep::Follower { ref leader_id, .. } if leader_id == "pod-1"
    ));

    // 3. At t = 11s (>= renew_deadline=10s, < lease_duration=15s):
    //    pod-1 MUST self-fence and step down before lease_duration expires!
    cluster.clock.advance(Duration::from_secs(6));
    assert!(!pod1.is_leader().await);
    // pod-1's internal HTTP server immediately rejects RPCs (returns 503 NotLeader)
    let client = reqwest::Client::new();
    let health: serde_json::Value = client
        .get(format!("{}/internal/v1/health", pod1.listen_addr()))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(health["is_leader"], false);

    // 4. At t = 16s (>= lease_duration=15s): K8s Lease expires and pod-2 wins term 2
    cluster.clock.advance(Duration::from_secs(5));
    let step2 = pod2.step_election().await.unwrap();
    assert!(matches!(step2, ElectionStep::Leader { .. }));
    let l2 = LeaseStore::acquire(pod3, "enum:lot_hist", "pod-2", Duration::from_secs(30))
        .await
        .unwrap()
        .unwrap();
    assert!(l2.token > l1.token);

    // pod-2 advances checkpoint to hw=200 under new fencing token l2.token
    cluster
        .state_store
        .save_batch(&[Checkpoint {
            table: "lot_hist".into(),
            token: l2.token,
            state: json!({"hw": 200}),
        }])
        .await
        .unwrap();

    // 5. Zombie old leader (pod-1) keeps trying to write with its old token l1.token -> FENCED!
    let stale_write = cluster
        .state_store
        .save_batch(&[Checkpoint {
            table: "lot_hist".into(),
            token: l1.token,
            state: json!({"hw": 150}),
        }])
        .await;
    assert!(matches!(stale_write, Err(Error::StaleToken)));
    assert_eq!(
        cluster
            .state_store
            .load("lot_hist")
            .await
            .unwrap()
            .unwrap()
            .state["hw"],
        200,
        "stale partitioned leader write must never overwrite new leader checkpoint"
    );

    // Stale lease operations routed through follower pod-3 to new leader pod-2 -> StaleToken!
    assert!(matches!(
        LeaseStore::renew(pod3, &l1, Duration::from_secs(30)).await,
        Err(Error::StaleToken)
    ));

    // 6. Heal partition: pod-1 rejoins as follower and transparently routes RPCs to pod-2
    cluster.k8s.heal_pod("pod-1").await;
    assert!(matches!(
        pod1.step_election().await.unwrap(),
        ElectionStep::Follower { ref leader_id, .. } if leader_id == "pod-2"
    ));
    let l_from_healed = LeaseStore::acquire(pod1, "enum:orders", "pod-1", Duration::from_secs(30))
        .await
        .unwrap()
        .unwrap();
    assert!(l_from_healed.token > l2.token);

    cluster.shutdown().await;
}

#[tokio::test]
async fn lease_expiry_concurrent_takeover_and_background_election_loop() {
    let k8s = FakeK8sLeaseServer::new();
    let clock = Arc::new(ManualClock::new(Utc::now()));
    let state_store = Arc::new(Local::new(clock.clone()));
    let tracked = Arc::new(TrackedTables::new(["lot_hist"]));

    // Seed a checkpoint with a high pre-existing token to verify token_offset >= max(cp.token, lease.token)
    let pre_existing_token = leader_fencing_token(1, "pod-1").unwrap() + 999;
    state_store
        .save_batch(&[Checkpoint {
            table: "lot_hist".into(),
            token: pre_existing_token,
            state: json!({"hw": 777}),
        }])
        .await
        .unwrap();

    let mut nodes = Vec::new();
    let mut handles = Vec::new();
    for i in 1..=3 {
        let pod_id = format!("pod-{i}");
        let mut cfg = K8sCoordConfig::for_local_test(&pod_id, "expiry-race-lease");
        cfg.lease.lease_duration = Duration::from_secs(15);
        cfg.lease.renew_deadline = Duration::from_secs(10);
        cfg.lease.retry_period = Duration::from_millis(20);
        let client = k8s.client_for_pod(&pod_id, "default");
        let (node, handle) = K8sCoordNode::start_with_clock(
            cfg,
            client,
            Arc::clone(&state_store) as _,
            Arc::clone(&tracked) as _,
            clock.clone(),
        )
        .await
        .unwrap();
        nodes.push(node);
        handles.push(handle);
    }

    // pod-1 becomes leader; its token_offset must be >= pre_existing_token!
    let (tok1, offset1) = match nodes[0].step_election().await.unwrap() {
        ElectionStep::Leader {
            token,
            token_offset,
        } => (token, token_offset),
        other => panic!("expected leader, got {other:?}"),
    };
    assert!(offset1 >= pre_existing_token);
    let lease_after_seed =
        LeaseStore::acquire(&nodes[0], "enum:lot_hist", "pod-1", Duration::from_secs(20))
            .await
            .unwrap()
            .unwrap();
    assert!(lease_after_seed.token > pre_existing_token);

    // Save raw K8s leader lease so we can verify renew/resign fail after expiry
    let raw_leader_lease = dse_core::traits::Lease {
        key: "leader".into(),
        owner: "pod-1".into(),
        token: tok1,
    };

    // Advance 14s (< 15s): neither pod-2 nor pod-3 can take over
    clock.advance(Duration::from_secs(14));
    assert!(matches!(
        nodes[1].step_election().await.unwrap(),
        ElectionStep::Follower { ref leader_id, .. } if leader_id == "pod-1"
    ));

    // Advance 2s (total 16s > 15s): lease expires!
    // pod-2 and pod-3 race concurrently -> resourceVersion CAS ensures EXACTLY ONE wins!
    clock.advance(Duration::from_secs(2));
    let (r2, r3) = tokio::join!(nodes[1].step_election(), nodes[2].step_election());
    let s2 = r2.unwrap();
    let s3 = r3.unwrap();
    let winners: Vec<_> = [&s2, &s3]
        .into_iter()
        .filter(|s| matches!(s, ElectionStep::Leader { .. }))
        .collect();
    assert_eq!(
        winners.len(),
        1,
        "CAS must elect exactly one new leader: s2={s2:?}, s3={s3:?}"
    );
    let new_tok = match winners[0] {
        ElectionStep::Leader { token, .. } => *token,
        _ => unreachable!(),
    };
    assert!(new_tok > tok1);

    // Old leader's renew and resign both return StaleToken
    assert!(matches!(
        nodes[0]
            .election()
            .renew(&raw_leader_lease, Duration::from_secs(15))
            .await,
        Err(Error::StaleToken)
    ));
    assert!(matches!(
        nodes[0].election().resign(&raw_leader_lease).await,
        Err(Error::StaleToken)
    ));

    // Start background election loop on the winner and verify it keeps renewing cleanly
    let winner_idx = if matches!(s2, ElectionStep::Leader { .. }) {
        1
    } else {
        2
    };
    handles[winner_idx].start_election_loop();
    tokio::time::sleep(Duration::from_millis(70)).await;
    assert!(nodes[winner_idx].is_leader().await);

    for h in handles {
        h.shutdown().await;
    }
}

#[tokio::test]
async fn abrupt_leader_crash_without_resign_recovers_after_lease_expiry() {
    let mut cluster = ThreeNodeCluster::start(
        "crash-3node",
        Duration::from_secs(15),
        Duration::from_secs(10),
    )
    .await;

    let pod2 = cluster.nodes[1].clone();
    let pod3 = cluster.nodes[2].clone();

    // Term 1: follower pod-3 acquires a lease and saves a checkpoint via pod-1
    let l1 = LeaseStore::acquire(&pod3, "enum:orders", "worker-3", Duration::from_secs(30))
        .await
        .unwrap()
        .unwrap();
    cluster
        .state_store
        .save_batch(&[Checkpoint {
            table: "orders".into(),
            token: l1.token,
            state: json!({"hw": 42}),
        }])
        .await
        .unwrap();

    // Leader pod-1 crashes abruptly WITHOUT resigning the K8s Lease
    let h1 = cluster.handles.remove(0);
    h1.crash_without_resign().await;

    // Before lease_duration expires, pod-2 cannot steal the lease and RPCs fail cleanly
    cluster.clock.advance(Duration::from_secs(5));
    assert!(matches!(
        pod2.step_election().await.unwrap(),
        ElectionStep::Follower { ref leader_id, .. } if leader_id == "pod-1"
    ));
    assert!(
        LeaseStore::acquire(&pod3, "enum:orders", "worker-3", Duration::from_secs(30))
            .await
            .is_err()
    );

    // After lease_duration expires, pod-2 takes over, rebuilds checkpoints, and bumps tokens
    cluster.clock.advance(Duration::from_secs(11));
    assert!(matches!(
        pod2.step_election().await.unwrap(),
        ElectionStep::Leader { .. }
    ));
    let recovered = pod2.recovered_checkpoints().await.unwrap();
    assert_eq!(recovered["orders"].state["hw"], 42);

    // Follower pod-3 automatically switches to pod-2 and receives a strictly higher fencing token
    let l2 = LeaseStore::acquire(&pod3, "enum:orders", "worker-3", Duration::from_secs(30))
        .await
        .unwrap()
        .unwrap();
    assert!(l2.token > l1.token);
    assert!(matches!(
        LeaseStore::renew(&pod3, &l1, Duration::from_secs(30)).await,
        Err(Error::StaleToken)
    ));

    cluster.shutdown().await;
}
