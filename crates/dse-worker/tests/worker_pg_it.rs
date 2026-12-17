#![cfg(feature = "it")]
//! PostgreSQL integration test for `dse-worker` with two workers sharing a random PG schema.
//!
//! Requires `DSE_PG_URL` (panics if `DSE_IT_REQUIRED=1` and unset). Creates a random
//! `dse_it_wrk_*` schema and drops it unconditionally afterwards.

use dse_coord_pg::PgCoord;
use dse_core::traits::{RuntimeInspector, WorkQueue, WorkerRegistry};
use dse_core::{Split, SplitPayload};
use dse_ops::EnvSecretProvider;
use dse_server::ConfigRepo;
use dse_worker::{
    CoordMode, RunningWorker, StateStoreMode, StubJobExecutor, WorkerAlertRouter, WorkerConfig,
    WorkerStores,
};
use sqlx::PgPool;
use sqlx::postgres::PgPoolOptions;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

static SCHEMA_SEQ: AtomicU64 = AtomicU64::new(0);

fn require_pg_url() -> Option<String> {
    match std::env::var("DSE_PG_URL") {
        Ok(url) if !url.trim().is_empty() => Some(url),
        _ => {
            if std::env::var("DSE_IT_REQUIRED").as_deref() == Ok("1") {
                panic!("DSE_PG_URL must be set when DSE_IT_REQUIRED=1");
            }
            eprintln!("skipping dse-worker PG IT: DSE_PG_URL is unset");
            None
        }
    }
}

async fn setup_schema() -> Option<(PgPool, PgPool, String)> {
    let url = require_pg_url()?;
    let admin = PgPoolOptions::new()
        .max_connections(2)
        .connect(&url)
        .await
        .expect("connect PG admin pool");
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    let seq = SCHEMA_SEQ.fetch_add(1, Ordering::Relaxed);
    let schema = format!("dse_it_wrk_{}_{}_{}", std::process::id(), nanos, seq);
    sqlx::query(&format!("CREATE SCHEMA {schema}"))
        .execute(&admin)
        .await
        .expect("create random worker IT schema");

    let search_schema = schema.clone();
    let pool = PgPoolOptions::new()
        .max_connections(10)
        .after_connect(move |conn, _| {
            let sql = format!("SET search_path TO {search_schema}");
            Box::pin(async move {
                sqlx::query(&sql).execute(conn).await?;
                Ok(())
            })
        })
        .connect(&url)
        .await
        .expect("connect schema-scoped PG pool");
    Some((admin, pool, schema))
}

async fn cleanup_schema(admin: PgPool, pool: PgPool, schema: String) {
    pool.close().await;
    sqlx::query(&format!("DROP SCHEMA IF EXISTS {schema} CASCADE"))
        .execute(&admin)
        .await
        .expect("drop random worker IT schema");
    admin.close().await;
}

fn pg_worker_config(id: &str) -> WorkerConfig {
    let mut cfg = WorkerConfig {
        worker_id: id.to_string(),
        health_bind: "127.0.0.1:0".into(),
        heartbeat_interval_secs: 1,
        heartbeat_ttl_secs: 10,
        lease_ttl_secs: 10,
        lease_renew_interval_secs: 2,
        poll_interval_ms: 50,
        shutdown_deadline_secs: 5,
        tables: vec!["lot_hist".into()],
        ..Default::default()
    };
    cfg.coordination.mode = CoordMode::Pg;
    cfg.state_store.mode = StateStoreMode::Pg;
    cfg
}

async fn wait_until<F, Fut>(timeout: Duration, mut pred: F) -> bool
where
    F: FnMut() -> Fut,
    Fut: std::future::Future<Output = bool>,
{
    let deadline = tokio::time::Instant::now() + timeout;
    loop {
        if pred().await {
            return true;
        }
        if tokio::time::Instant::now() >= deadline {
            return false;
        }
        tokio::time::sleep(Duration::from_millis(30)).await;
    }
}

#[tokio::test]
async fn pg_two_workers_register_process_split_and_hand_over_lease_on_shutdown() {
    let Some((admin, pool, schema)) = setup_schema().await else {
        return;
    };

    let stores_1 = WorkerStores::from_pg_pool(pool.clone()).await.unwrap();
    let stores_2 = WorkerStores::from_pg_pool(pool.clone()).await.unwrap();
    let coord = PgCoord::new(pool.clone()).await.unwrap();
    let secrets = Arc::new(EnvSecretProvider::new());

    let alerts_1 = WorkerAlertRouter::new(
        ConfigRepo::new(Arc::clone(&stores_1.config_store)),
        vec![],
        Arc::clone(&secrets) as _,
    );
    let alerts_2 = WorkerAlertRouter::new(
        ConfigRepo::new(Arc::clone(&stores_2.config_store)),
        vec![],
        secrets,
    );

    let w1 = RunningWorker::start(
        pg_worker_config("pg-worker-1"),
        stores_1,
        Arc::new(StubJobExecutor),
        alerts_1,
    )
    .await
    .unwrap();
    let w2 = RunningWorker::start(
        pg_worker_config("pg-worker-2"),
        stores_2,
        Arc::new(StubJobExecutor),
        alerts_2,
    )
    .await
    .unwrap();

    // 1. Both registered in PG WorkerRegistry and /readyz returns 200 OK
    assert_eq!(WorkerRegistry::list_workers(&coord).await.unwrap().len(), 2);
    let http = reqwest::Client::new();
    for addr in [w1.http_addr(), w2.http_addr()] {
        assert_eq!(
            http.get(format!("http://{addr}/readyz"))
                .send()
                .await
                .unwrap()
                .status(),
            reqwest::StatusCode::OK
        );
    }

    // 2. Exactly one worker holds enum:lot_hist in PG LeaseStore
    let got_lease = wait_until(Duration::from_secs(5), || async {
        w1.held_lease_tables().await.len() + w2.held_lease_tables().await.len() == 1
    })
    .await;
    assert!(got_lease, "one PG worker must hold enum:lot_hist");

    // 3. Enqueue a split into PG WorkQueue and verify completion
    coord
        .enqueue(Split {
            id: 5001,
            job_id: 50,
            table: "lot_hist".into(),
            partition: None,
            payload: SplitPayload::Serial {
                lower: Some(1),
                upper: Some(10),
            },
            estimated_rows: Some(10),
        })
        .await
        .unwrap();
    let split_done = wait_until(Duration::from_secs(5), || async {
        coord
            .list_work_items(20)
            .await
            .unwrap()
            .iter()
            .any(|w| w.split.id == 5001 && w.state == dse_core::traits::WorkItemState::Done)
    })
    .await;
    assert!(split_done, "PG WorkQueue split 5001 must reach Done");

    // 4. Gracefully shut down the lease holder -> peer worker takes over in PG with token >= 2
    let (holder, peer) = if !w1.held_lease_tables().await.is_empty() {
        (w1, w2)
    } else {
        (w2, w1)
    };
    let peer_id = peer.worker_id().to_string();
    assert!(holder.shutdown().await.unwrap());

    let taken_over = wait_until(Duration::from_secs(5), || async {
        peer.held_lease_tables().await == vec!["lot_hist".to_string()]
    })
    .await;
    assert!(taken_over, "peer PG worker must take over enum:lot_hist");

    let pg_leases = coord.list_leases(20).await.unwrap();
    let enum_lease = pg_leases
        .iter()
        .find(|l| l.key.ends_with("enum:lot_hist"))
        .unwrap();
    assert_eq!(enum_lease.owner, peer_id);
    assert!(enum_lease.token >= 2);
    assert_eq!(WorkerRegistry::list_workers(&coord).await.unwrap().len(), 1);

    assert!(peer.shutdown().await.unwrap());
    assert!(
        WorkerRegistry::list_workers(&coord)
            .await
            .unwrap()
            .is_empty()
    );

    cleanup_schema(admin, pool, schema).await;
}
