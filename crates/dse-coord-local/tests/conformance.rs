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
