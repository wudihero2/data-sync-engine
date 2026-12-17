#![cfg(feature = "it")]
mod support;
use dse_coord_pg::PgCoord;
use dse_core::{Split, SplitPayload, conformance, traits::*};
use dse_state_pg::PgStateStore;
use std::time::Duration;
async fn suite(which: u8) {
    let Some((admin, pool, schema)) = support::setup().await else {
        return;
    };
    let s = PgCoord::new(pool.clone()).await.unwrap();
    let st = if which == 7 {
        Some(PgStateStore::new(pool.clone()).await.unwrap())
    } else {
        None
    };
    let result = tokio::spawn(async move {
        // Conformance uses a synchronous clock callback. These suites run on a
        // multithread runtime and wait real server time, never a simulated clock.
        // Add a modest buffer for container/VM clock skew under parallel load.
        let advance = |d: Duration| std::thread::sleep(d + Duration::from_millis(250));
        match which {
            0 => conformance::lease_store(|| s.clone(), advance).await,
            1 => conformance::leader(|| s.clone(), advance).await,
            2 => conformance::work_queue(|| s.clone(), advance).await,
            3 => conformance::trigger_dedup(|| s.clone()).await,
            4 => conformance::concurrency_limiter(|| s.clone(), advance).await,
            5 => conformance::config_store(|| s.clone()).await,
            6 => conformance::worker_registry(|| s.clone(), advance).await,
            _ => {
                let st = st.unwrap();
                conformance::runtime_inspector(
                    || s.clone(),
                    || st.clone(),
                    |coord, ttl| async move {
                        coord.campaign("leader-1", ttl).await.unwrap().unwrap()
                    },
                    advance,
                )
                .await;
            }
        }
    })
    .await;
    support::cleanup(admin, pool, schema).await;
    result.unwrap();
}
#[tokio::test(flavor = "multi_thread")]
async fn leases() {
    suite(0).await;
}
#[tokio::test(flavor = "multi_thread")]
async fn leader() {
    suite(1).await;
}
#[tokio::test(flavor = "multi_thread")]
async fn queue() {
    suite(2).await;
}
#[tokio::test(flavor = "multi_thread")]
async fn dedup() {
    suite(3).await;
}
#[tokio::test(flavor = "multi_thread")]
async fn slots() {
    suite(4).await;
}
#[tokio::test(flavor = "multi_thread")]
async fn config() {
    suite(5).await;
}
#[tokio::test(flavor = "multi_thread")]
async fn workers() {
    suite(6).await;
}
#[tokio::test(flavor = "multi_thread")]
async fn inspector() {
    suite(7).await;
}
#[tokio::test(flavor = "multi_thread")]
async fn contention() {
    let Some((admin, pool, schema)) = support::setup().await else {
        return;
    };
    let s = PgCoord::new(pool.clone()).await.unwrap();
    for id in 1..=20 {
        s.enqueue(Split {
            id,
            job_id: 1,
            table: "race".into(),
            partition: None,
            payload: SplitPayload::Holes(vec![id]),
            estimated_rows: Some(id),
        })
        .await
        .unwrap();
    }
    let test_pool = pool.clone();
    let result = tokio::spawn(async move {
        let mut tasks = tokio::task::JoinSet::new();
        let barrier = std::sync::Arc::new(tokio::sync::Barrier::new(20));
        for i in 0..20 {
            // A separate single-connection pool per contender forces independent
            // database sessions while retaining the isolated schema search_path.
            let options = (*test_pool.connect_options()).clone();
            let schema = schema.clone();
            let barrier = barrier.clone();
            tasks.spawn(async move {
                let p = sqlx::postgres::PgPoolOptions::new()
                    .max_connections(1)
                    .after_connect(move |c, _| {
                        let q = format!("SET search_path TO {schema}");
                        Box::pin(async move {
                            sqlx::query(&q).execute(c).await?;
                            Ok(())
                        })
                    })
                    .connect_with(options)
                    .await
                    .unwrap();
                let s = PgCoord::from_pool(p.clone());
                barrier.wait().await;
                let lease =
                    LeaseStore::acquire(&s, "race", &i.to_string(), Duration::from_secs(60))
                        .await
                        .unwrap();
                let work = s
                    .lease(&i.to_string(), 1, Duration::from_secs(60))
                    .await
                    .unwrap();
                p.close().await;
                (lease, work)
            });
        }
        let mut holders = 0;
        let mut ids = std::collections::BTreeSet::new();
        while let Some(r) = tasks.join_next().await {
            let (lease, work) = r.unwrap();
            holders += usize::from(lease.is_some());
            for w in work {
                assert!(ids.insert(w.split.id));
            }
        }
        assert_eq!(holders, 1);
        assert_eq!(ids.len(), 20);
    });
    let result = result.await;
    // Fetch schema from search_path because ownership moved into the test task.
    let schema: String = sqlx::query_scalar("SELECT current_schema()")
        .fetch_one(&pool)
        .await
        .unwrap();
    support::cleanup(admin, pool, schema).await;
    result.unwrap();
}
