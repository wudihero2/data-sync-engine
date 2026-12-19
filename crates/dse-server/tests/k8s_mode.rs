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
