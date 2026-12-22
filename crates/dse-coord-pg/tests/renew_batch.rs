#![cfg(feature = "it")]
//! Batched lease renewal: bounded statement count and per-lease fencing.
mod support;
use dse_coord_pg::{PgCoord, RENEW_BATCH};
use dse_core::{Error, traits::*};
use std::{
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering},
    },
    time::Duration,
};
use tracing_subscriber::{Layer, layer::SubscriberExt};

#[derive(Clone, Default)]
struct Statements(Arc<AtomicU64>);
impl<S: tracing::Subscriber> Layer<S> for Statements {
    fn on_event(&self, event: &tracing::Event<'_>, _: tracing_subscriber::layer::Context<'_, S>) {
        if event.metadata().target() == "sqlx::query" {
            self.0.fetch_add(1, Ordering::Relaxed);
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn renew_many_3000_leases_in_at_most_12_statements() {
    let statements = Statements::default();
    tracing::subscriber::set_global_default(
        tracing_subscriber::registry().with(statements.clone()),
    )
    .unwrap();
    let Some((admin, pool, schema)) = support::setup().await else {
        return;
    };
    let coord = PgCoord::new(pool.clone()).await.unwrap();
    let ttl = Duration::from_secs(60);
    sqlx::query(
        "INSERT INTO dse_lease(key,owner,token,expires) \
         SELECT 'work:'||g,'w',nextval('dse_fence'),now()+interval '60 second' \
         FROM generate_series(1,3000) g",
    )
    .execute(&pool)
    .await
    .unwrap();
    let mut leases: Vec<Lease> =
        sqlx::query_as::<_, (String, String, i64)>("SELECT key,owner,token FROM dse_lease")
            .fetch_all(&pool)
            .await
            .unwrap()
            .into_iter()
            .map(|(key, owner, token)| Lease {
                key,
                owner,
                token: token as u64,
            })
            .collect();
    // Forge three: wrong token, wrong owner, unknown key.
    leases[0].token += 7;
    leases[1].owner = "other".into();
    leases[2].key = "work:nope".into();
    let before = statements.0.load(Ordering::Relaxed);
    let out = coord.renew_many(&leases, ttl).await;
    let used = statements.0.load(Ordering::Relaxed) - before;
    assert_eq!(out.len(), 3000);
    assert_eq!(used, 3000_usize.div_ceil(RENEW_BATCH) as u64);
    assert!(used <= 12, "{used} statements");
    assert!(out[..3].iter().all(|r| matches!(r, Err(Error::StaleToken))));
    assert!(out[3..].iter().all(Result::is_ok));
    support::cleanup(admin, pool, schema).await;
}
