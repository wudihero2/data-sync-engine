//! Leader-routed `ConfigStore` writes in k8s coordination mode.
//!
//! The backend here mimics `DorisConfigStore`: a read-check-write CAS protected only by a
//! per-instance mutex over shared storage, so two instances (two pods) can both "win" the same
//! version. Routing every put through the leader makes the CAS hold across pods.

use async_trait::async_trait;
use chrono::Utc;
use dse_coord_k8s::mock_k8s::FakeK8sLeaseServer;
use dse_coord_k8s::rpc::{ConfigPutReq, RpcClient, WireConfigEntry};
use dse_coord_k8s::{
    ElectionStep, InspectorTableLister, K8sCoordConfig, K8sCoordNode, K8sSecretProvider,
    LeaderOpError, LeaderRoutedConfigStore, ManualClock, NodeHandle, SharedSecret,
};
use dse_coord_local::Local;
use dse_core::traits::{ConfigEntry, ConfigStore, SecretProvider};
use dse_core::{Error, Result};
use serde_json::{Value, json};
use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::Mutex;

const SECRET_REF: &str = "k8s:default/dse-rpc-secret/token";
const SECRET_VAL: &str = "dse-config-route-shared-secret-1a2b3c4d";

/// Shared table plus a per-instance lock: like one Doris table written by several processes,
/// each holding its own `DorisConfigStore` (whose mutex only covers its own process).
#[derive(Default)]
struct SharedTable {
    rows: std::sync::Mutex<BTreeMap<String, ConfigEntry>>,
    global: std::sync::Mutex<u64>,
}

struct RacyStore {
    table: Arc<SharedTable>,
    local_lock: Mutex<()>,
    commit_barrier: Option<Arc<(tokio::sync::Notify, tokio::sync::Notify)>>,
}

impl RacyStore {
    fn new(table: &Arc<SharedTable>) -> Arc<Self> {
        Arc::new(Self {
            table: Arc::clone(table),
            local_lock: Mutex::new(()),
            commit_barrier: None,
        })
    }
}

#[async_trait]
impl ConfigStore for RacyStore {
    async fn get(&self, key: &str) -> Result<Option<ConfigEntry>> {
        Ok(self.table.rows.lock().unwrap().get(key).cloned())
    }

    async fn put(&self, key: &str, expected: Option<u64>, value: Value) -> Result<ConfigEntry> {
        let _g = self.local_lock.lock().await;
        let current = self.get(key).await?;
        let next = match (expected, current) {
            (None, None) => 1,
            (Some(e), Some(c)) if c.version == e => e + 1,
            _ => return Err(Error::Conflict),
        };
        // The window between the read and the insert (two SQL statements in Doris).
        if let Some(barrier) = &self.commit_barrier {
            barrier.0.notify_one();
            barrier.1.notified().await;
        } else {
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        let entry = ConfigEntry {
            version: next,
            value,
        };
        self.table
            .rows
            .lock()
            .unwrap()
            .insert(key.to_string(), entry.clone());
        *self.table.global.lock().unwrap() += 1;
        Ok(entry)
    }

    async fn config_version(&self) -> Result<u64> {
        Ok(*self.table.global.lock().unwrap())
    }
}

struct Cluster {
    k8s: FakeK8sLeaseServer,
    clock: Arc<ManualClock>,
    nodes: Vec<K8sCoordNode>,
    handles: Vec<NodeHandle>,
}

impl Cluster {
    async fn start(lease_name: &str) -> Self {
        let k8s = FakeK8sLeaseServer::new();
        k8s.put_secret("default", "dse-rpc-secret", "token", SECRET_VAL)
            .await;
        let clock = Arc::new(ManualClock::new(Utc::now()));
        let state_store = Arc::new(Local::new(clock.clone()));
        let lister = Arc::new(InspectorTableLister(Arc::clone(&state_store) as _));
        let mut nodes = Vec::new();
        let mut handles = Vec::new();
        for i in 1..=2 {
            let pod_id = format!("pod-{i}");
            let mut cfg = K8sCoordConfig::for_local_test(&pod_id, lease_name, SECRET_REF);
            cfg.lease.lease_duration = Duration::from_secs(15);
            cfg.lease.renew_deadline = Duration::from_secs(10);
            cfg.lease.retry_period = Duration::from_millis(50);
            let client = k8s.client_for_pod(&pod_id, &cfg.lease.namespace);
            let secrets: Arc<dyn SecretProvider> =
                Arc::new(K8sSecretProvider::new(client.clone(), "default"));
            let (node, handle) = K8sCoordNode::start_with_clock(
                cfg,
                client,
                Arc::clone(&state_store) as _,
                Arc::clone(&lister) as _,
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
            nodes,
            handles,
        }
    }

    async fn elect_pod1(&self) {
        assert!(matches!(
            self.nodes[0].step_election().await.unwrap(),
            ElectionStep::Leader { .. }
        ));
        assert!(matches!(
            self.nodes[1].step_election().await.unwrap(),
            ElectionStep::Follower { .. }
        ));
    }

    async fn routed(&self, table: &Arc<SharedTable>) -> Vec<LeaderRoutedConfigStore> {
        let mut out = Vec::new();
        for n in &self.nodes {
            out.push(
                n.leader_routed_config_store(RacyStore::new(table) as _)
                    .await,
            );
        }
        out
    }

    async fn shutdown(self) {
        for h in self.handles {
            h.shutdown().await;
        }
    }
}

/// Two pods race a CAS at version N on the same key. With one backend instance per pod (the
/// old k8s wiring) both win; routed through the leader exactly one wins.
#[tokio::test]
async fn concurrent_cas_from_two_pods_has_exactly_one_winner_when_routed() {
    // Control: unrouted per-pod stores over one table both "win" version 2.
    let table = Arc::new(SharedTable::default());
    let (a, b) = (RacyStore::new(&table), RacyStore::new(&table));
    a.put("purge_guard:t", None, json!({"v": 0})).await.unwrap();
    let (ra, rb) = tokio::join!(
        a.put("purge_guard:t", Some(1), json!({"from": "a"})),
        b.put("purge_guard:t", Some(1), json!({"from": "b"}))
    );
    assert!(
        ra.is_ok() && rb.is_ok(),
        "control: the unrouted race lets both writers win"
    );

    let cluster = Cluster::start("config-route-race").await;
    cluster.elect_pod1().await;
    let table = Arc::new(SharedTable::default());
    let stores = cluster.routed(&table).await;
    stores[1]
        .put("purge_guard:t", None, json!({"v": 0}))
        .await
        .unwrap();
    for round in 1..=5u64 {
        let (r0, r1) = tokio::join!(
            stores[0].put(
                "purge_guard:t",
                Some(round),
                json!({"from": "pod-1", "round": round})
            ),
            stores[1].put(
                "purge_guard:t",
                Some(round),
                json!({"from": "pod-2", "round": round})
            )
        );
        let wins = [&r0, &r1].iter().filter(|r| r.is_ok()).count();
        assert_eq!(wins, 1, "round {round}: {r0:?} {r1:?}");
        let loser = if r0.is_ok() { r1 } else { r0 };
        assert!(matches!(loser, Err(Error::Conflict)), "{loser:?}");
        // Reads stay local and see the winner.
        let seen = stores[1].get("purge_guard:t").await.unwrap().unwrap();
        assert_eq!(seen.version, round + 1);
    }
    assert_eq!(stores[0].config_version().await.unwrap(), 6);
    cluster.shutdown().await;
}

/// A write carrying the deposed leader's term is rejected by the new leader, a pod that cannot
/// find the leader gets Busy, and nothing is applied in either case.
#[tokio::test]
async fn deposed_leader_writes_are_rejected_and_unknown_leader_is_busy() {
    let cluster = Cluster::start("config-route-depose").await;

    // No leader yet: Busy, nothing written.
    let table = Arc::new(SharedTable::default());
    let stores = cluster.routed(&table).await;
    let err = stores[1].put("k", None, json!(1)).await.unwrap_err();
    assert!(matches!(err, Error::Busy), "{err:?}");
    assert!(stores[1].get("k").await.unwrap().is_none());

    cluster.elect_pod1().await;
    stores[1].put("k", None, json!("v1")).await.unwrap();
    let old_term = cluster.nodes[1].observed_term();

    // Depose pod-1: it loses the API server, its lease runs out and pod-2 takes over.
    cluster.k8s.partition_pod("pod-1").await;
    cluster.clock.advance(Duration::from_secs(11));
    assert!(!cluster.nodes[0].is_leader().await);
    cluster.clock.advance(Duration::from_secs(5));
    assert!(matches!(
        cluster.nodes[1].step_election().await.unwrap(),
        ElectionStep::Leader { .. }
    ));
    let new_term = cluster.nodes[1].observed_term();
    assert!(new_term > old_term);

    // A put carrying the old term reaches the new leader and is refused.
    let rpc = RpcClient::new(SharedSecret::new(SECRET_VAL.to_string()).unwrap());
    let stale: std::result::Result<(WireConfigEntry, u64), LeaderOpError> = rpc
        .post_json(
            cluster.nodes[1].listen_addr(),
            "/internal/v1/config/put",
            old_term,
            &ConfigPutReq {
                key: "k".into(),
                expected: Some(1),
                value: json!("from deposed leader"),
            },
        )
        .await;
    assert!(
        matches!(stale, Err(LeaderOpError::StaleTerm { .. })),
        "{stale:?}"
    );

    // The deposed pod cannot reach the API server to find the leader: Busy.
    let err = stores[0].put("k", Some(1), json!("v2")).await.unwrap_err();
    assert!(matches!(err, Error::Busy), "{err:?}");
    assert_eq!(
        stores[1].get("k").await.unwrap().unwrap().value,
        json!("v1")
    );

    // Healed, it routes to the new leader and the CAS applies once.
    cluster.k8s.heal_pod("pod-1").await;
    assert!(matches!(
        cluster.nodes[0].step_election().await.unwrap(),
        ElectionStep::Follower { .. }
    ));
    let e = stores[0].put("k", Some(1), json!("v2")).await.unwrap();
    assert_eq!(e.version, 2);
    assert!(matches!(
        stores[1].put("k", Some(1), json!("again")).await,
        Err(Error::Conflict)
    ));
    cluster.shutdown().await;
}

#[tokio::test]
async fn resignation_waits_for_inflight_config_commit_before_successor_can_lead() {
    use std::future::{Future, poll_fn};
    use std::task::Poll;

    let cluster = Cluster::start("config-route-drain").await;
    cluster.elect_pod1().await;
    let old = cluster.nodes[0].clone();
    let successor = &cluster.nodes[1];
    let table = Arc::new(SharedTable::default());
    let barrier = Arc::new((tokio::sync::Notify::new(), tokio::sync::Notify::new()));
    let store = old
        .leader_routed_config_store(Arc::new(RacyStore {
            table: table.clone(),
            local_lock: Mutex::new(()),
            commit_barrier: Some(barrier.clone()),
        }))
        .await;
    let writer = tokio::spawn(async move { store.put("key", None, json!("old")).await });
    tokio::time::timeout(Duration::from_secs(2), barrier.0.notified())
        .await
        .unwrap();

    let mut resign = std::pin::pin!(old.resign_leadership());
    poll_fn(|cx| {
        assert!(resign.as_mut().poll(cx).is_pending());
        Poll::Ready(())
    })
    .await;
    assert!(matches!(
        successor.step_election().await.unwrap(),
        ElectionStep::Follower { .. }
    ));
    assert!(table.rows.lock().unwrap().is_empty());
    barrier.1.notify_one();
    writer.await.unwrap().unwrap();
    resign.await.unwrap();
    assert!(matches!(
        successor.step_election().await.unwrap(),
        ElectionStep::Leader { .. }
    ));
    assert_eq!(table.rows.lock().unwrap()["key"].value, json!("old"));
    cluster.shutdown().await;
}

#[tokio::test]
async fn old_term_cannot_commit_when_live_election_has_already_changed() {
    let cluster = Cluster::start("config-route-live-term").await;
    cluster.elect_pod1().await;
    let old = &cluster.nodes[0];
    let table = Arc::new(SharedTable::default());
    let _stores = cluster.routed(&table).await;
    let rec = old.election().inspect_leader().await.unwrap().unwrap();
    old.election()
        .resign(&dse_core::traits::Lease {
            key: "config-route-live-term".into(),
            owner: rec.holder_identity,
            token: rec.token,
        })
        .await
        .unwrap();
    assert!(matches!(
        cluster.nodes[1].step_election().await.unwrap(),
        ElectionStep::Leader { .. }
    ));
    let rpc = RpcClient::new(SharedSecret::new(SECRET_VAL.to_string()).unwrap());
    let result: std::result::Result<(WireConfigEntry, u64), LeaderOpError> = rpc
        .post_json(
            old.listen_addr(),
            "/internal/v1/config/put",
            rec.lease_transitions,
            &ConfigPutReq {
                key: "key".into(),
                expected: None,
                value: json!("old"),
            },
        )
        .await;
    assert!(
        matches!(result, Err(LeaderOpError::NotLeader)),
        "{result:?}"
    );
    assert!(table.rows.lock().unwrap().is_empty());
    cluster.shutdown().await;
}
