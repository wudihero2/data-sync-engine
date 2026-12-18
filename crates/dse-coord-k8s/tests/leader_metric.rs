//! `dse_leader{mode="k8s"}` / `dse_leader_term{mode="k8s"}` follow the election (own test binary:
//! the gauge is process-wide and keyed by pod id).

use chrono::Utc;
use dse_coord_k8s::mock_k8s::FakeK8sLeaseServer;
use dse_coord_k8s::{
    ElectionStep, InspectorTableLister, K8sCoordConfig, K8sCoordNode, K8sSecretProvider,
    LEADER_METRIC_MODE, ManualClock,
};
use dse_coord_local::Local;
use dse_core::traits::SecretProvider;
use std::sync::Arc;

const SECRET_REF: &str = "k8s:default/dse-rpc-secret/token";

fn leader() -> Option<(bool, u64)> {
    dse_engine::ops_metrics::leader_by_mode()
        .get(LEADER_METRIC_MODE)
        .copied()
}

fn gauge(text: &str, name: &str) -> Option<u64> {
    text.lines()
        .find_map(|l| l.strip_prefix(&format!("{name}{{mode=\"k8s\"}} ")))
        .and_then(|v| v.trim().parse().ok())
}

#[tokio::test]
async fn leader_gauge_follows_election_failover_and_shutdown() {
    let k8s = FakeK8sLeaseServer::new();
    k8s.put_secret(
        "default",
        "dse-rpc-secret",
        "token",
        "metric-test-secret-0123456789",
    )
    .await;
    let clock = Arc::new(ManualClock::new(Utc::now()));
    let state_store = Arc::new(Local::new(clock.clone()));
    let lister = Arc::new(InspectorTableLister(Arc::clone(&state_store) as _));
    let mut nodes = Vec::new();
    let mut handles = Vec::new();
    for i in 1..=2 {
        let pod = format!("metric-pod-{i}");
        let cfg = K8sCoordConfig::for_local_test(&pod, "metric-lease", SECRET_REF);
        let client = k8s.client_for_pod(&pod, &cfg.lease.namespace);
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
    assert_eq!(leader(), None, "absent before any election step");

    // pod-1 wins, pod-2 follows: the process reports a leader at pod-1's term.
    assert!(matches!(
        nodes[0].step_election().await.unwrap(),
        ElectionStep::Leader { .. }
    ));
    assert!(matches!(
        nodes[1].step_election().await.unwrap(),
        ElectionStep::Follower { .. }
    ));
    let term1 = nodes[0].observed_term();
    assert_eq!(leader(), Some((true, term1)));
    let text = dse_engine::timing::render_prometheus();
    assert!(text.contains("# TYPE dse_leader gauge"));
    assert_eq!(gauge(&text, "dse_leader"), Some(1));
    assert_eq!(gauge(&text, "dse_leader_term"), Some(term1));

    // pod-1 shuts down (resigns): only the follower reports, and it is not leader yet.
    handles.remove(0).shutdown().await;
    let text = dse_engine::timing::render_prometheus();
    assert_eq!(gauge(&text, "dse_leader"), Some(0));

    // pod-2 takes over with a higher term.
    assert!(matches!(
        nodes[1].step_election().await.unwrap(),
        ElectionStep::Leader { .. }
    ));
    let (is_leader, term2) = leader().unwrap();
    assert!(is_leader);
    assert!(term2 > term1, "term {term2} after {term1}");

    handles.remove(0).shutdown().await;
    assert_eq!(leader(), None, "a shut-down node stops reporting");
}
