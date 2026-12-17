use dse_coord_local::{Clock, Local};
use dse_core::conformance;
use dse_core::traits::LeaderElection;
use std::{
    sync::{Arc, Mutex},
    time::Duration,
};
#[derive(Default)]
struct Manual(Mutex<Duration>);
impl Clock for Manual {
    fn now(&self) -> Duration {
        *self.0.lock().unwrap()
    }
}
impl Manual {
    fn advance(&self, d: Duration) {
        *self.0.lock().unwrap() += d;
    }
}
#[tokio::test]
async fn leases() {
    let c = Arc::new(Manual::default());
    conformance::lease_store(|| Local::new(c.clone()), |d| c.advance(d)).await;
}
#[tokio::test]
async fn leader() {
    let c = Arc::new(Manual::default());
    conformance::leader(|| Local::new(c.clone()), |d| c.advance(d)).await;
}
#[tokio::test]
async fn queue() {
    let c = Arc::new(Manual::default());
    conformance::work_queue(|| Local::new(c.clone()), |d| c.advance(d)).await;
}
#[tokio::test]
async fn dedup() {
    conformance::trigger_dedup(Local::default).await;
}
#[tokio::test]
async fn slots() {
    let c = Arc::new(Manual::default());
    conformance::concurrency_limiter(|| Local::new(c.clone()), |d| c.advance(d)).await;
}
#[tokio::test]
async fn state() {
    conformance::state_store(Local::default).await;
}
#[tokio::test(start_paused = true)]
async fn config() {
    conformance::config_store(Local::default).await;
}
#[tokio::test]
async fn workers() {
    let c = Arc::new(Manual::default());
    conformance::worker_registry(|| Local::new(c.clone()), |d| c.advance(d)).await;
}
#[tokio::test]
async fn inspector() {
    let c = Arc::new(Manual::default());
    let local = Local::new(c.clone());
    conformance::runtime_inspector(
        || local.clone(),
        || local.clone(),
        |coord, ttl| async move { coord.campaign("leader-1", ttl).await.unwrap().unwrap() },
        |d| c.advance(d),
    )
    .await;
}

#[tokio::test]
async fn meta_column_revisions_append_only() {
    use dse_core::meta_columns::{MetaColumn, MetaColumnNames, MetaColumnNamesRevision};
    let local = Local::default();
    let rev1 = MetaColumnNamesRevision {
        table: "lot_hist".into(),
        version: 1,
        names: MetaColumnNames::with_overrides([(MetaColumn::Seq, "dse_seq")]).unwrap(),
        changed_by: "admin1".into(),
        changed_at_ms: 1_700_000_000_000,
        reason: Some("create".into()),
    };
    local.append_meta_revision(&rev1).await.unwrap();
    assert!(matches!(
        local.append_meta_revision(&rev1).await,
        Err(dse_core::Error::Conflict)
    ));
    let rev2 = MetaColumnNamesRevision {
        table: "lot_hist".into(),
        version: 2,
        names: MetaColumnNames::with_overrides([
            (MetaColumn::Seq, "dse_seq"),
            (MetaColumn::IsDeleted, "is_del"),
        ])
        .unwrap(),
        changed_by: "appr1".into(),
        changed_at_ms: 1_700_000_050_000,
        reason: Some("rename".into()),
    };
    local.append_meta_revision(&rev2).await.unwrap();
    assert_eq!(
        local.list_meta_revisions("lot_hist").await.unwrap(),
        vec![rev1, rev2.clone()]
    );
    assert_eq!(
        local.latest_meta_revision("lot_hist").await.unwrap(),
        Some(rev2)
    );
}
