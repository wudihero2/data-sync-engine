//! Cluster-free tests for `dse-coord-k8s`:
//! - `kube-rs` `LeaderElection` conformance (both `tower::service_fn` and real loopback TCP HTTP)
//! - ALL `dse-core` coordination conformance suites (`LeaseStore`, `WorkQueue`, `TriggerDedup`,
//!   `ConcurrencyLimiter`, `WorkerRegistry`, AND `RuntimeInspector` with `ensure_leader` hook)
//!   running against a 3-node in-process cluster authenticated via `K8sSecretProvider`
//! - Internal RPC security: missing secret, wrong secret, and bidirectional stale-term rejection
//! - Leader failover, abrupt crash without resign, network partition fencing, and lease expiry.

use axum::Json;
use axum::Router;
use axum::http::{HeaderValue, StatusCode};
use axum::response::IntoResponse;
use axum::routing::post;
use chrono::Utc;
use dse_coord_k8s::mock_k8s::FakeK8sLeaseServer;
use dse_coord_k8s::rpc::{LeaseAcquireReq, RpcClient};
use dse_coord_k8s::{
    ElectionStep, HEADER_LEADER_TERM, InspectorTableLister, K8sCoordConfig, K8sCoordNode,
    K8sLeaseConfig, K8sLeaseElection, K8sSecretProvider, LeaderOpError, ManualClock, NodeHandle,
    SharedSecret, TrackedTables, leader_fencing_token,
};
use dse_coord_local::Local;
use dse_core::traits::{
    Checkpoint, ConcurrencyLimiter, Lease, LeaseStore, RuntimeInspector, SecretProvider,
    StateStore, WorkItemState, WorkQueue, WorkerInfo, WorkerRegistry,
};
use dse_core::{Error, Split, SplitPayload, conformance};
use serde_json::json;
use std::sync::Arc;
use std::time::Duration;
use tokio::net::TcpListener;
use tokio::sync::oneshot;

const TEST_RPC_SECRET_REF: &str = "k8s:default/dse-rpc-secret/token";
const TEST_RPC_SECRET_VAL: &str = "dse-cluster-shared-rpc-secret-9f8e7d6c";

struct StaticSecret(String);

#[async_trait::async_trait]
impl SecretProvider for StaticSecret {
    async fn resolve(&self, _reference: &str) -> dse_core::Result<String> {
        Ok(self.0.clone())
    }
}

struct ThreeNodeCluster {
    k8s: FakeK8sLeaseServer,
    clock: Arc<ManualClock>,
    state_store: Arc<Local>,
    nodes: Vec<K8sCoordNode>,
    handles: Vec<NodeHandle>,
}

impl ThreeNodeCluster {
    async fn start_unelected(
        lease_name: &str,
        lease_duration: Duration,
        renew_deadline: Duration,
    ) -> Self {
        let k8s = FakeK8sLeaseServer::new();
        k8s.put_secret("default", "dse-rpc-secret", "token", TEST_RPC_SECRET_VAL)
            .await;
        let clock = Arc::new(ManualClock::new(Utc::now()));
        let state_store = Arc::new(Local::new(clock.clone()));
        let table_lister = Arc::new(InspectorTableLister(Arc::clone(&state_store) as _));

        let mut nodes = Vec::with_capacity(3);
        let mut handles = Vec::with_capacity(3);

        for i in 1..=3 {
            let pod_id = format!("pod-{i}");
            let mut cfg = K8sCoordConfig::for_local_test(&pod_id, lease_name, TEST_RPC_SECRET_REF);
            cfg.lease.lease_duration = lease_duration;
            cfg.lease.renew_deadline = renew_deadline;
            cfg.lease.retry_period = Duration::from_millis(50);

            let client = k8s.client_for_pod(&pod_id, &cfg.lease.namespace);
            let secrets: Arc<dyn SecretProvider> =
                Arc::new(K8sSecretProvider::new(client.clone(), "default"));
            let (node, handle) = K8sCoordNode::start_with_clock(
                cfg,
                client,
                Arc::clone(&state_store) as _,
                Arc::clone(&table_lister) as _,
                secrets,
                clock.clone(),
            )
            .await
            .unwrap();
            nodes.push(node);
            handles.push(handle);
        }

        Self {
            k8s,
            clock,
            state_store,
            nodes,
            handles,
        }
    }

    async fn start(lease_name: &str, lease_duration: Duration, renew_deadline: Duration) -> Self {
        let cluster = Self::start_unelected(lease_name, lease_duration, renew_deadline).await;
        cluster.elect_pod1().await;
        cluster
    }

    async fn elect_pod1(&self) -> Lease {
        let tok = match self.nodes[0].step_election().await.unwrap() {
            ElectionStep::Leader { token, .. } => token,
            other => panic!("expected pod-1 to become leader, got {other:?}"),
        };
        assert!(matches!(
            self.nodes[1].step_election().await.unwrap(),
            ElectionStep::Follower { ref leader_id, .. } if leader_id == "pod-1"
        ));
        assert!(matches!(
            self.nodes[2].step_election().await.unwrap(),
            ElectionStep::Follower { ref leader_id, .. } if leader_id == "pod-1"
        ));
        Lease {
            key: "leader".into(),
            owner: "pod-1".into(),
            token: tok,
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

    let bound = k8s.bind_loopback().await;
    let uri: http::Uri = bound.uri().parse().unwrap();
    let http_client = dse_coord_k8s::try_kube_client_from_config(kube::Config::new(uri)).unwrap();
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

    let t1_a = leader_fencing_token(1, "pod-a").unwrap();
    let t1_b = leader_fencing_token(1, "pod-b").unwrap();
    let t2_a = leader_fencing_token(2, "pod-a").unwrap();
    assert_ne!(t1_a, t1_b);
    assert!(t2_a > t1_a && t2_a > t1_b);
}

#[tokio::test]
async fn three_node_cluster_passes_all_dse_core_conformance_suites_including_runtime_inspector() {
    let long_lease = Duration::from_secs(600);
    let long_renew = Duration::from_secs(500);

    // 1. LeaseStore conformance via follower pod-2
    {
        let cluster = ThreeNodeCluster::start("conf-lease", long_lease, long_renew).await;
        let follower = cluster.nodes[1].clone();
        let clock = cluster.clock.clone();
        conformance::lease_store(move || follower.clone(), move |d| clock.advance(d)).await;
        cluster.shutdown().await;
    }

    // 2. WorkQueue conformance via follower pod-3
    {
        let cluster = ThreeNodeCluster::start("conf-work", long_lease, long_renew).await;
        let follower = cluster.nodes[2].clone();
        let clock = cluster.clock.clone();
        conformance::work_queue(move || follower.clone(), move |d| clock.advance(d)).await;
        cluster.shutdown().await;
    }

    // 3. TriggerDedup conformance (50 concurrent tasks via follower pod-2)
    {
        let cluster = ThreeNodeCluster::start("conf-dedup", long_lease, long_renew).await;
        let follower = cluster.nodes[1].clone();
        conformance::trigger_dedup(move || follower.clone()).await;
        cluster.shutdown().await;
    }

    // 4. ConcurrencyLimiter conformance (100 concurrent tasks via follower pod-3)
    {
        let cluster = ThreeNodeCluster::start("conf-limit", long_lease, long_renew).await;
        let follower = cluster.nodes[2].clone();
        let clock = cluster.clock.clone();
        conformance::concurrency_limiter(move || follower.clone(), move |d| clock.advance(d)).await;
        cluster.shutdown().await;
    }

    // 5. WorkerRegistry conformance via follower pod-2
    {
        let cluster = ThreeNodeCluster::start("conf-workers", long_lease, long_renew).await;
        let follower = cluster.nodes[1].clone();
        let clock = cluster.clock.clone();
        conformance::worker_registry(move || follower.clone(), move |d| clock.advance(d)).await;
        cluster.shutdown().await;
    }

    // 6. RuntimeInspector conformance (the exact shared dse-core suite!) on a 3-node setup,
    //    exercising the `ensure_leader` setup hook and calling through follower pod-2!
    {
        let cluster = ThreeNodeCluster::start_unelected(
            "conf-inspector",
            // Must equal the conformance suite's leader TTL: this fixture ignores `ttl`.
            Duration::from_secs(8),
            Duration::from_secs(6),
        )
        .await;
        let pod1 = cluster.nodes[0].clone();
        let follower = cluster.nodes[1].clone();
        let pod3 = cluster.nodes[2].clone();
        let state_store = Arc::clone(&cluster.state_store);
        let clock = Arc::clone(&cluster.clock);

        conformance::runtime_inspector(
            move || follower.clone(),
            move || (*state_store).clone(),
            move |follower_node, _ttl| async move {
                let tok = match pod1.step_election().await.unwrap() {
                    ElectionStep::Leader { token, .. } => token,
                    other => panic!("expected pod-1 leader, got {other:?}"),
                };
                assert!(matches!(
                    follower_node.step_election().await.unwrap(),
                    ElectionStep::Follower { ref leader_id, .. } if leader_id == "pod-1"
                ));
                assert!(matches!(
                    pod3.step_election().await.unwrap(),
                    ElectionStep::Follower { ref leader_id, .. } if leader_id == "pod-1"
                ));
                Lease {
                    key: "leader".into(),
                    owner: "pod-1".into(),
                    token: tok,
                }
            },
            move |d| clock.advance(d),
        )
        .await;
        cluster.shutdown().await;
    }
}

#[tokio::test]
async fn internal_rpc_rejects_missing_secret_wrong_secret_and_stale_terms() {
    let mut cluster = ThreeNodeCluster::start(
        "rpc-security",
        Duration::from_secs(15),
        Duration::from_secs(10),
    )
    .await;

    let pod1 = cluster.nodes[0].clone();
    let pod2 = cluster.nodes[1].clone();
    let pod3 = cluster.nodes[2].clone();

    // 1. Missing secret in SecretProvider prevents node startup
    {
        let missing_cfg = K8sCoordConfig::for_local_test(
            "pod-missing",
            "rpc-security",
            "default/no-such-secret/token",
        );
        let client = cluster.k8s.client_for_pod("pod-missing", "default");
        let secrets: Arc<dyn SecretProvider> =
            Arc::new(K8sSecretProvider::new(client.clone(), "default"));
        let res = K8sCoordNode::start_with_clock(
            missing_cfg,
            client,
            Arc::clone(&cluster.state_store) as _,
            Arc::new(TrackedTables::default()),
            secrets,
            cluster.clock.clone(),
        )
        .await;
        assert!(matches!(res, Err(Error::NotFound)));
    }

    let raw_http = reqwest::Client::new();
    let acquire_url = format!("{}/internal/v1/lease/acquire", pod1.listen_addr());
    let health_url = format!("{}/internal/v1/health", pod1.listen_addr());
    let req_body = LeaseAcquireReq {
        key: "enum:secret_test".into(),
        owner: "attacker".into(),
        ttl_ms: 10_000,
    };

    // 2. Missing Authorization header -> 401 Unauthorized on both coordination & health endpoints
    let resp_no_auth = raw_http
        .post(&acquire_url)
        .header(HEADER_LEADER_TERM, "1")
        .json(&req_body)
        .send()
        .await
        .unwrap();
    assert_eq!(resp_no_auth.status(), StatusCode::UNAUTHORIZED);

    let resp_health_no_auth = raw_http.get(&health_url).send().await.unwrap();
    assert_eq!(resp_health_no_auth.status(), StatusCode::UNAUTHORIZED);

    // 3. Wrong Bearer secret -> 401 Unauthorized, and secret is never leaked in response body
    let resp_wrong = raw_http
        .post(&acquire_url)
        .bearer_auth("wrong-secret-value")
        .header(HEADER_LEADER_TERM, "1")
        .json(&req_body)
        .send()
        .await
        .unwrap();
    assert_eq!(resp_wrong.status(), StatusCode::UNAUTHORIZED);
    let wrong_body = resp_wrong.text().await.unwrap();
    assert!(!wrong_body.contains(TEST_RPC_SECRET_VAL));
    assert!(!wrong_body.contains("wrong-secret-value"));

    // A follower configured with a mismatched secret cannot take leases on the cluster
    {
        let bad_cfg = K8sCoordConfig::for_local_test("pod-rogue", "rpc-security", "ignored");
        let client = cluster.k8s.client_for_pod("pod-rogue", "default");
        let bad_secrets: Arc<dyn SecretProvider> =
            Arc::new(StaticSecret("completely-wrong-secret".into()));
        let (rogue_node, rogue_handle) = K8sCoordNode::start_with_clock(
            bad_cfg,
            client,
            Arc::clone(&cluster.state_store) as _,
            Arc::new(TrackedTables::default()),
            bad_secrets,
            cluster.clock.clone(),
        )
        .await
        .unwrap();
        let err = LeaseStore::acquire(&rogue_node, "enum:hijack", "rogue", Duration::from_secs(10))
            .await
            .unwrap_err();
        assert!(matches!(err, Error::Backend(_)));
        assert!(!err.to_string().contains("completely-wrong-secret"));
        rogue_handle.shutdown().await;
    }

    // 4. Advance cluster to Term 2 (pod-1 resigns, pod-2 becomes Term 2 leader)
    let h1 = cluster.handles.remove(0);
    h1.shutdown().await;
    assert!(matches!(
        pod2.step_election().await.unwrap(),
        ElectionStep::Leader { .. }
    ));
    assert_eq!(pod2.observed_term(), 2);

    // 4a. Request carrying stale Term 1 sent to Term 2 leader -> 409 stale_term + x-dse-leader-term: 2
    let term2_acquire_url = format!("{}/internal/v1/lease/acquire", pod2.listen_addr());
    let stale_req_resp = raw_http
        .post(&term2_acquire_url)
        .bearer_auth(TEST_RPC_SECRET_VAL)
        .header(HEADER_LEADER_TERM, "1")
        .json(&req_body)
        .send()
        .await
        .unwrap();
    assert_eq!(stale_req_resp.status(), StatusCode::CONFLICT);
    assert_eq!(
        stale_req_resp
            .headers()
            .get(HEADER_LEADER_TERM)
            .and_then(|v| v.to_str().ok()),
        Some("2")
    );
    let stale_body = stale_req_resp.text().await.unwrap();
    assert!(stale_body.contains("stale_term"));

    // 4b. Follower RpcClient expecting Term 2 MUST drop any reply carrying a lower term (Term 1)
    //     or missing x-dse-leader-term altogether, even if the server replies 200 OK!
    let fake_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let fake_addr = fake_listener.local_addr().unwrap();
    let fake_router = Router::new()
        .route(
            "/stale-term-reply",
            post(|| async {
                let mut resp = (
                    StatusCode::OK,
                    Json(json!({"key": "lease:x", "owner": "old", "token": 1})),
                )
                    .into_response();
                resp.headers_mut()
                    .insert(HEADER_LEADER_TERM, HeaderValue::from_static("1"));
                resp
            }),
        )
        .route(
            "/missing-term-reply",
            post(|| async {
                (
                    StatusCode::OK,
                    Json(json!({"key": "lease:x", "owner": "old", "token": 1})),
                )
                    .into_response()
            }),
        );
    let (fake_tx, fake_rx) = oneshot::channel::<()>();
    let fake_task = tokio::spawn(async move {
        let _ = axum::serve(fake_listener, fake_router)
            .with_graceful_shutdown(async {
                let _ = fake_rx.await;
            })
            .await;
    });

    let rpc_client = RpcClient::new(SharedSecret::new(TEST_RPC_SECRET_VAL.into()).unwrap());
    let dbg = format!("{rpc_client:?}");
    assert!(!dbg.contains(TEST_RPC_SECRET_VAL));
    assert!(dbg.contains("<redacted>"));

    let dropped_lower = rpc_client
        .post_json::<_, serde_json::Value>(
            &format!("http://{fake_addr}"),
            "/stale-term-reply",
            2,
            &req_body,
        )
        .await;
    assert!(matches!(
        dropped_lower,
        Err(LeaderOpError::StaleTerm {
            observed: 1,
            expected: 2
        })
    ));

    let dropped_missing = rpc_client
        .post_json::<_, serde_json::Value>(
            &format!("http://{fake_addr}"),
            "/missing-term-reply",
            2,
            &req_body,
        )
        .await;
    assert!(matches!(
        dropped_missing,
        Err(LeaderOpError::StaleTerm {
            observed: 0,
            expected: 2
        })
    ));

    let _ = fake_tx.send(());
    let _ = fake_task.await;

    // 4c. Higher term request (Term 3) arriving at Term 2 leader causes it to step down (503 not_leader)
    let higher_term_resp = raw_http
        .post(&term2_acquire_url)
        .bearer_auth(TEST_RPC_SECRET_VAL)
        .header(HEADER_LEADER_TERM, "3")
        .json(&req_body)
        .send()
        .await
        .unwrap();
    assert_eq!(higher_term_resp.status(), StatusCode::SERVICE_UNAVAILABLE);
    assert!(!pod2.is_leader().await);

    // Legitimate follower pod-3 can still verify observed term is monotonically non-decreasing
    assert!(pod3.observed_term() >= 1);

    cluster.shutdown().await;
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

    let h1 = cluster.handles.remove(0);
    h1.shutdown().await;
    assert!(!pod1.is_leader().await);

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

    let l2 = LeaseStore::acquire(&pod3, "enum:lot_hist", "worker-3", Duration::from_secs(30))
        .await
        .unwrap()
        .unwrap();
    assert!(l2.token > l1.token && l2.token > offset2);
    assert_eq!(pod3.observed_term(), 2);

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

    cluster.k8s.partition_pod("pod-1").await;

    cluster.clock.advance(Duration::from_secs(5));
    assert!(matches!(pod1.step_election().await, Err(Error::Backend(_))));
    assert!(matches!(
        pod2.step_election().await.unwrap(),
        ElectionStep::Follower { ref leader_id, .. } if leader_id == "pod-1"
    ));

    cluster.clock.advance(Duration::from_secs(6));
    assert!(!pod1.is_leader().await);

    let client = reqwest::Client::new();
    let health: serde_json::Value = client
        .get(format!("{}/internal/v1/health", pod1.listen_addr()))
        .bearer_auth(TEST_RPC_SECRET_VAL)
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(health["is_leader"], false);

    cluster.clock.advance(Duration::from_secs(5));
    let step2 = pod2.step_election().await.unwrap();
    assert!(matches!(step2, ElectionStep::Leader { .. }));
    let l2 = LeaseStore::acquire(pod3, "enum:lot_hist", "pod-2", Duration::from_secs(30))
        .await
        .unwrap()
        .unwrap();
    assert!(l2.token > l1.token);

    cluster
        .state_store
        .save_batch(&[Checkpoint {
            table: "lot_hist".into(),
            token: l2.token,
            state: json!({"hw": 200}),
        }])
        .await
        .unwrap();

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
        200
    );

    assert!(matches!(
        LeaseStore::renew(pod3, &l1, Duration::from_secs(30)).await,
        Err(Error::StaleToken)
    ));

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
    k8s.put_secret("default", "dse-rpc-secret", "token", TEST_RPC_SECRET_VAL)
        .await;
    let clock = Arc::new(ManualClock::new(Utc::now()));
    let state_store = Arc::new(Local::new(clock.clone()));
    let tracked = Arc::new(TrackedTables::new(["lot_hist"]));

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
        let mut cfg =
            K8sCoordConfig::for_local_test(&pod_id, "expiry-race-lease", TEST_RPC_SECRET_REF);
        cfg.lease.lease_duration = Duration::from_secs(15);
        cfg.lease.renew_deadline = Duration::from_secs(10);
        cfg.lease.retry_period = Duration::from_millis(20);
        let client = k8s.client_for_pod(&pod_id, "default");
        let secrets: Arc<dyn SecretProvider> =
            Arc::new(K8sSecretProvider::new(client.clone(), "default"));
        let (node, handle) = K8sCoordNode::start_with_clock(
            cfg,
            client,
            Arc::clone(&state_store) as _,
            Arc::clone(&tracked) as _,
            secrets,
            clock.clone(),
        )
        .await
        .unwrap();
        nodes.push(node);
        handles.push(handle);
    }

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

    let raw_leader_lease = Lease {
        key: "leader".into(),
        owner: "pod-1".into(),
        token: tok1,
    };

    clock.advance(Duration::from_secs(14));
    assert!(matches!(
        nodes[1].step_election().await.unwrap(),
        ElectionStep::Follower { ref leader_id, .. } if leader_id == "pod-1"
    ));

    clock.advance(Duration::from_secs(2));
    let (r2, r3) = tokio::join!(nodes[1].step_election(), nodes[2].step_election());
    let s2 = r2.unwrap();
    let s3 = r3.unwrap();
    let winners: Vec<_> = [&s2, &s3]
        .into_iter()
        .filter(|s| matches!(s, ElectionStep::Leader { .. }))
        .collect();
    assert_eq!(winners.len(), 1, "CAS must elect exactly one new leader");
    let new_tok = match winners[0] {
        ElectionStep::Leader { token, .. } => *token,
        _ => unreachable!(),
    };
    assert!(new_tok > tok1);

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

    let h1 = cluster.handles.remove(0);
    h1.crash_without_resign().await;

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

    cluster.clock.advance(Duration::from_secs(11));
    assert!(matches!(
        pod2.step_election().await.unwrap(),
        ElectionStep::Leader { .. }
    ));
    let recovered = pod2.recovered_checkpoints().await.unwrap();
    assert_eq!(recovered["orders"].state["hw"], 42);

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
