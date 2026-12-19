//! Server in k8s coordination mode: a client of the elected worker leader. Uses the in-process
//! fake Kubernetes Lease API; the "worker" leader keeps its work queue in memory.
use dse_coord_k8s::mock_k8s::FakeK8sLeaseServer;
use dse_coord_k8s::{ElectionStep, K8sCoordConfig, K8sCoordNode, K8sSecretProvider, TrackedTables};
use dse_coord_local::Local;
use dse_core::traits::{ConfigStore, RuntimeInspector, SecretProvider, WorkQueue};
use dse_core::{Split, SplitPayload};
use dse_server::store_select::{K8sClientConfig, start_leader_client};
use serde_json::json;
use std::sync::Arc;
use std::time::Duration;

const SECRET_REF: &str = "k8s:default/dse-rpc-secret/token";

fn split(id: u64) -> Split {
    Split {
        id,
        job_id: 1,
        table: "lot_hist".into(),
        partition: None,
        payload: SplitPayload::Serial {
            lower: Some(1),
            upper: Some(100),
        },
        estimated_rows: Some(100),
    }
}

#[tokio::test]
async fn the_server_routes_queue_config_and_views_to_the_leader_and_never_campaigns() {
    let k8s = FakeK8sLeaseServer::new();
    k8s.put_secret(
        "default",
        "dse-rpc-secret",
        "token",
        "server-k8s-mode-test-secret-0123",
    )
    .await;
    // Shared meta backend (in production: the Doris / S3 / PG metaStore both sides open).
    let shared = Arc::new(Local::default());

    let cfg = K8sCoordConfig::for_local_test("worker-0", "dse-leader", SECRET_REF);
    let client = k8s.client_for_pod("worker-0", "default");
    let secrets: Arc<dyn SecretProvider> =
        Arc::new(K8sSecretProvider::new(client.clone(), "default"));
    let (leader, _leader_handle) = K8sCoordNode::start(
        cfg,
        client,
        Arc::clone(&shared) as _,
        Arc::new(TrackedTables::new(Vec::<String>::new())),
        secrets,
    )
    .await
    .unwrap();
    let _leader_cfg = leader
        .leader_routed_config_store(Arc::clone(&shared) as _)
        .await;
    assert!(matches!(
        leader.step_election().await.unwrap(),
        ElectionStep::Leader { .. }
    ));

    let server_client = k8s.client_for_pod("server-dse-server-0", "default");
    let server_secrets: Arc<dyn SecretProvider> =
        Arc::new(K8sSecretProvider::new(server_client.clone(), "default"));
    let k = K8sClientConfig {
        pod_id: "server-dse-server-0".into(),
        namespace: "default".into(),
        lease_name: "dse-leader".into(),
        rpc_secret_ref: SECRET_REF.into(),
    };
    let (server, _server_handle) = start_leader_client(
        &k,
        Some(server_client),
        Arc::clone(&shared) as _,
        server_secrets,
    )
    .await
    .unwrap();
    let server_cfg = server
        .leader_routed_config_store(Arc::clone(&shared) as _)
        .await;

    // Run-now / approvals enqueue through the server; the leader's in-memory queue has it.
    server.enqueue(split(7)).await.unwrap();
    let leased = leader
        .lease("worker-0", 10, Duration::from_secs(30))
        .await
        .unwrap();
    assert_eq!(
        leased.iter().map(|l| l.split.id).collect::<Vec<_>>(),
        vec![7]
    );

    // Config writes are applied by the leader; the server reads them from the shared store.
    let e = server_cfg
        .put("table:x", None, json!({"a": 1}))
        .await
        .unwrap();
    assert_eq!(e.version, 1);
    assert_eq!(
        shared.get("table:x").await.unwrap().unwrap().value,
        json!({"a": 1})
    );
    assert!(matches!(
        server_cfg.put("table:x", None, json!(2)).await,
        Err(dse_core::Error::Conflict)
    ));

    // Console views come from the leader.
    let current = server.current_leader().await.unwrap().unwrap();
    assert_eq!(current.owner, "worker-0");
    assert!(!server.is_leader().await, "the server never becomes leader");

    // With the leader gone (lease released), server writes fail instead of applying locally.
    leader.resign_leadership().await.unwrap();
    let err = server_cfg.put("table:y", None, json!(1)).await.unwrap_err();
    assert!(
        matches!(err, dse_core::Error::Busy | dse_core::Error::Backend(_)),
        "{err}"
    );
    assert!(shared.get("table:y").await.unwrap().is_none());
}

// ---------------------------------------------------------------------------
// Console writes from several server replicas go through the leader.
// ---------------------------------------------------------------------------

use async_trait::async_trait;
use dse_coord_k8s::ConsoleBackends;
use dse_server::{
    ApprovalRequest, ApprovalStatus, ApprovalStore, AuditEntry, AuditStore, DangerousAction,
    InMemoryApiTokenStore, InMemorySessionStore, Role,
};

/// Rows shared by every instance, like one Doris table written by several processes.
#[derive(Default)]
struct SharedRows {
    audit: std::sync::Mutex<Vec<AuditEntry>>,
    approvals: std::sync::Mutex<Vec<ApprovalRequest>>,
}

/// A Doris-like single-writer store: `MAX(id) + 1` and read-check-write, with a lock that only
/// covers its own instance and a gap between the read and the write.
struct RacyConsole {
    rows: Arc<SharedRows>,
    local: tokio::sync::Mutex<()>,
}

impl RacyConsole {
    fn new(rows: &Arc<SharedRows>) -> Arc<Self> {
        Arc::new(Self {
            rows: Arc::clone(rows),
            local: tokio::sync::Mutex::new(()),
        })
    }
}

const GAP: Duration = Duration::from_millis(20);

#[async_trait]
impl AuditStore for RacyConsole {
    async fn append(&self, mut entry: AuditEntry) -> dse_core::Result<u64> {
        let _g = self.local.lock().await;
        let id = self
            .rows
            .audit
            .lock()
            .unwrap()
            .iter()
            .map(|e| e.id)
            .max()
            .unwrap_or(0)
            + 1;
        tokio::time::sleep(GAP).await;
        entry.id = id;
        self.rows.audit.lock().unwrap().push(entry);
        Ok(id)
    }
    async fn list(&self, _limit: usize) -> dse_core::Result<Vec<AuditEntry>> {
        Ok(self.rows.audit.lock().unwrap().clone())
    }
    async fn count(&self) -> dse_core::Result<u64> {
        Ok(self.rows.audit.lock().unwrap().len() as u64)
    }
}

#[async_trait]
impl ApprovalStore for RacyConsole {
    async fn list(&self) -> dse_core::Result<Vec<ApprovalRequest>> {
        Ok(self.rows.approvals.lock().unwrap().clone())
    }
    async fn get(&self, id: u64) -> dse_core::Result<Option<ApprovalRequest>> {
        Ok(self
            .rows
            .approvals
            .lock()
            .unwrap()
            .iter()
            .find(|r| r.id == id)
            .cloned())
    }
    async fn pending_count(&self) -> dse_core::Result<usize> {
        Ok(self
            .rows
            .approvals
            .lock()
            .unwrap()
            .iter()
            .filter(|r| r.status == ApprovalStatus::Pending)
            .count())
    }
    async fn insert(&self, mut req: ApprovalRequest) -> dse_core::Result<ApprovalRequest> {
        let _g = self.local.lock().await;
        req.id = self.rows.approvals.lock().unwrap().len() as u64 + 1;
        self.rows.approvals.lock().unwrap().push(req.clone());
        Ok(req)
    }
    async fn transition(
        &self,
        id: u64,
        expected: ApprovalStatus,
        updated: ApprovalRequest,
    ) -> dse_core::Result<ApprovalRequest> {
        let _g = self.local.lock().await;
        let cur = self.get(id).await?.ok_or(dse_core::Error::NotFound)?;
        if cur.status != expected {
            return Err(dse_core::Error::Conflict);
        }
        tokio::time::sleep(GAP).await;
        let mut rows = self.rows.approvals.lock().unwrap();
        let row = rows.iter_mut().find(|r| r.id == id).unwrap();
        *row = updated.clone();
        Ok(updated)
    }
}

fn backends(rows: &Arc<SharedRows>) -> ConsoleBackends {
    let racy = RacyConsole::new(rows);
    ConsoleBackends {
        audit: Arc::clone(&racy) as _,
        session: Arc::new(InMemorySessionStore::new()),
        api_token: Arc::new(InMemoryApiTokenStore::new()),
        approval: racy as _,
    }
}

fn audit(actor: &str) -> AuditEntry {
    AuditEntry {
        id: 0,
        timestamp: chrono::Utc::now(),
        actor: actor.into(),
        role: Role::Admin,
        action: "a".into(),
        target: "t".into(),
        before: None,
        after: None,
        result: "ok".into(),
        emergency: false,
        reason: None,
    }
}

fn pending() -> ApprovalRequest {
    ApprovalRequest {
        id: 0,
        action: DangerousAction::Replay,
        target_table: "S.T".into(),
        params: json!({}),
        reason: "r".into(),
        requested_by: "alice".into(),
        requested_at: chrono::Utc::now(),
        status: ApprovalStatus::Pending,
        decided_by: None,
        decided_at: None,
        decision_note: None,
        emergency: false,
        execution_stub: None,
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn two_server_replicas_write_console_stores_through_the_single_leader() {
    let k8s = FakeK8sLeaseServer::new();
    k8s.put_secret(
        "default",
        "dse-rpc-secret",
        "token",
        "server-k8s-mode-test-secret-0123",
    )
    .await;
    let rows = Arc::new(SharedRows::default());

    // The fake really is racy: two direct writers (two replicas without routing) collide.
    let (a, b) = (RacyConsole::new(&rows), RacyConsole::new(&rows));
    let (ia, ib) = tokio::join!(a.append(audit("a")), b.append(audit("b")));
    assert_eq!(
        ia.unwrap(),
        ib.unwrap(),
        "unrouted writers allocate the same id"
    );
    rows.audit.lock().unwrap().clear();

    let cfg = K8sCoordConfig::for_local_test("worker-0", "dse-leader", SECRET_REF);
    let client = k8s.client_for_pod("worker-0", "default");
    let secrets: Arc<dyn SecretProvider> =
        Arc::new(K8sSecretProvider::new(client.clone(), "default"));
    let (leader, _lh) = K8sCoordNode::start(
        cfg,
        client,
        Arc::new(Local::default()) as _,
        Arc::new(TrackedTables::new(Vec::<String>::new())),
        secrets,
    )
    .await
    .unwrap();
    let _ = leader.leader_routed_console_stores(backends(&rows)).await;
    assert!(matches!(
        leader.step_election().await.unwrap(),
        ElectionStep::Leader { .. }
    ));

    let mut servers = Vec::new();
    let mut handles = Vec::new();
    for i in 0..2 {
        let pod = format!("server-dse-server-{i}");
        let client = k8s.client_for_pod(&pod, "default");
        let secrets: Arc<dyn SecretProvider> =
            Arc::new(K8sSecretProvider::new(client.clone(), "default"));
        let k = K8sClientConfig {
            pod_id: pod,
            namespace: "default".into(),
            lease_name: "dse-leader".into(),
            rpc_secret_ref: SECRET_REF.into(),
        };
        let (node, h) =
            start_leader_client(&k, Some(client), Arc::new(Local::default()) as _, secrets)
                .await
                .unwrap();
        servers.push(node.leader_routed_console_stores(backends(&rows)).await);
        handles.push(h);
    }

    // Concurrent audit appends from both replicas: unique, dense ids.
    let mut tasks = tokio::task::JoinSet::new();
    for n in 0..20 {
        let s = servers[n % 2].audit.clone();
        tasks.spawn(async move { s.append(audit(&format!("r{n}"))).await.unwrap() });
    }
    let mut ids = std::collections::BTreeSet::new();
    while let Some(id) = tasks.join_next().await {
        assert!(ids.insert(id.unwrap()), "duplicate audit id");
    }
    assert_eq!(ids, (1..=20).collect());

    // Both replicas approve the same request at once: exactly one wins.
    let req = servers[0].approval.insert(pending()).await.unwrap();
    let mut tasks = tokio::task::JoinSet::new();
    for (n, s) in servers.iter().enumerate() {
        for k in 0..3 {
            let ap = s.approval.clone();
            let upd = ApprovalRequest {
                status: ApprovalStatus::ApprovedExecuted,
                decided_by: Some(format!("approver-{n}-{k}")),
                ..req.clone()
            };
            tasks.spawn(async move { ap.transition(upd.id, ApprovalStatus::Pending, upd).await });
        }
    }
    let (mut ok, mut conflict) = (0, 0);
    while let Some(r) = tasks.join_next().await {
        match r.unwrap() {
            Ok(_) => ok += 1,
            Err(dse_core::Error::Conflict) => conflict += 1,
            Err(e) => panic!("{e}"),
        }
    }
    assert_eq!((ok, conflict), (1, 5));
    // Reads stay local on each replica and see the leader's writes.
    assert_eq!(servers[1].approval.pending_count().await.unwrap(), 0);
    assert_eq!(servers[1].audit.count().await.unwrap(), 20);

    // No leader: replicas refuse console writes rather than writing directly.
    leader.resign_leadership().await.unwrap();
    assert!(matches!(
        servers[0].audit.append(audit("x")).await,
        Err(dse_core::Error::Busy)
    ));
    assert_eq!(rows.audit.lock().unwrap().len(), 20);
}
