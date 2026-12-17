#![cfg(feature = "it")]
mod support;
use dse_state_pg::PgStateStore;
#[tokio::test]
async fn common_and_strict() {
    let Some((admin, pool, schema)) = support::setup().await else {
        return;
    };
    let store = PgStateStore::new(pool.clone()).await.unwrap();
    let result = tokio::spawn(async move {
        dse_core::conformance::state_store(|| store.clone()).await;
    })
    .await;
    support::cleanup(admin, pool, schema).await;
    result.unwrap();
}
