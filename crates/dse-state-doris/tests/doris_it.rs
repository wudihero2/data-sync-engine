//! Integration tests for `DorisStateStore` and `DorisConfigStore` against Apache Doris 4.1.5
//! (gated behind `--features it`).
//!
//! Environment variables:
//!   - `DSE_DORIS_MYSQL_HOST` (required, e.g. `127.0.0.1`)
//!   - `DSE_DORIS_MYSQL_PORT` (optional, default `9030`)
//!   - `DSE_DORIS_USER`       (required, e.g. `root`)
//!   - `DSE_DORIS_PASSWORD`   (optional, default empty string)
//!   - `DSE_IT_REQUIRED=1`    (panic instead of skip when required env vars are missing)
//!
//! Each test creates an isolated database named `dse_it_state_<unique>` and drops it
//! unconditionally via `DROP DATABASE IF EXISTS ... FORCE` when done.

#![cfg(feature = "it")]

use dse_core::Error;
use dse_core::conformance;
use dse_core::traits::{Checkpoint, ConfigStore, StateStore};
use dse_state_doris::{DorisConfigStore, DorisMetaOptions, DorisStateStore, doris_pool_opts};
use mysql_async::Pool;
use mysql_async::prelude::Queryable;
use serde_json::json;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{SystemTime, UNIX_EPOCH};

static DB_COUNTER: AtomicU64 = AtomicU64::new(0);

struct DorisItEnv {
    host: String,
    port: u16,
    user: String,
    password: String,
}

fn load_env() -> Option<DorisItEnv> {
    let required = std::env::var("DSE_IT_REQUIRED").ok().as_deref() == Some("1");
    let get_req = |name: &str| -> Option<String> {
        match std::env::var(name).ok().filter(|v| !v.is_empty()) {
            Some(v) => Some(v),
            None if required => panic!("DSE_IT_REQUIRED=1 but missing required env var {name}"),
            None => None,
        }
    };

    let host = get_req("DSE_DORIS_MYSQL_HOST")?;
    let user = get_req("DSE_DORIS_USER")?;
    let port: u16 = std::env::var("DSE_DORIS_MYSQL_PORT")
        .ok()
        .filter(|v| !v.is_empty())
        .map(|s| s.parse().expect("valid DSE_DORIS_MYSQL_PORT"))
        .unwrap_or(9030);
    let password = std::env::var("DSE_DORIS_PASSWORD").unwrap_or_default();

    Some(DorisItEnv {
        host,
        port,
        user,
        password,
    })
}

fn make_pool(env: &DorisItEnv) -> Pool {
    Pool::new(doris_pool_opts(
        env.host.clone(),
        env.port,
        env.user.clone(),
        Some(env.password.clone()),
    ))
}

fn unique_db_name() -> String {
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    let seq = DB_COUNTER.fetch_add(1, Ordering::Relaxed);
    format!(
        "dse_it_state_{}_{}_{}",
        std::process::id(),
        nanos % 1_000_000_000,
        seq
    )
}

async fn create_temp_db(pool: &Pool, db: &str) {
    let mut conn = pool.get_conn().await.expect("connect to Doris FE");
    conn.query_drop(format!("CREATE DATABASE `{db}`"))
        .await
        .expect("create temporary dse_it_state_ database");
}

async fn drop_temp_db(pool: &Pool, db: &str) {
    if let Ok(mut conn) = pool.get_conn().await {
        let _ = conn
            .query_drop(format!("DROP DATABASE IF EXISTS `{db}` FORCE"))
            .await;
    }
}

#[tokio::test]
async fn state_store_common_conformance() {
    let Some(env) = load_env() else { return };
    let pool = make_pool(&env);
    let db = unique_db_name();
    create_temp_db(&pool, &db).await;

    let opts = DorisMetaOptions::default().with_database(&db);
    let store = DorisStateStore::new(pool.clone(), opts)
        .await
        .expect("init DorisStateStore");

    let run = tokio::spawn({
        let store = store.clone();
        async move {
            conformance::state_store(|| store.clone()).await;
        }
    })
    .await;

    drop_temp_db(&pool, &db).await;
    let _ = pool.disconnect().await;
    run.expect("state_store conformance suite panicked");
}

#[tokio::test]
async fn state_store_per_table_report_u64_max_and_json_escaping() {
    let Some(env) = load_env() else { return };
    let pool = make_pool(&env);
    let db = unique_db_name();
    create_temp_db(&pool, &db).await;

    let opts = DorisMetaOptions::default().with_database(&db);
    let store = DorisStateStore::new(pool.clone(), opts)
        .await
        .expect("init DorisStateStore");

    let run = tokio::spawn({
        let store = store.clone();
        async move {
            let good_max = Checkpoint {
                table: "mfg__lot_hist".into(),
                token: u64::MAX,
                state: json!({
                    "hw": 999,
                    "note": "quote ' and backslash \\ and 中文",
                    "holes": [{"id": 5, "first_seen": 10}]
                }),
            };
            let bad_empty = Checkpoint {
                table: String::new(),
                token: 1,
                state: json!(1),
            };
            let good_other = Checkpoint {
                table: "mes__work_order".into(),
                token: 42,
                state: json!({"hw": 10}),
            };

            let report = store
                .save_batch_report(&[good_max.clone(), bad_empty, good_other.clone()])
                .await;
            assert_eq!(report.len(), 3);
            assert!(report[0].result.is_ok());
            assert!(matches!(report[1].result, Err(Error::InvalidInput(_))));
            assert!(report[2].result.is_ok());

            // Stale write with u64::MAX - 1 must NOT overwrite u64::MAX
            let stale = Checkpoint {
                table: "mfg__lot_hist".into(),
                token: u64::MAX - 1,
                state: json!({"hw": 1}),
            };
            let r2 = store.save_batch_report(&[stale]).await;
            assert!(r2[0].result.is_ok());
            assert_eq!(store.load("mfg__lot_hist").await.unwrap(), Some(good_max));
            assert_eq!(
                store.load("mes__work_order").await.unwrap(),
                Some(good_other)
            );
            assert_eq!(store.load("nonexistent").await.unwrap(), None);
        }
    })
    .await;

    drop_temp_db(&pool, &db).await;
    let _ = pool.disconnect().await;
    run.expect("state_store_per_table_report panicked");
}

#[tokio::test]
async fn config_store_conformance() {
    let Some(env) = load_env() else { return };
    let pool = make_pool(&env);
    let db = unique_db_name();
    create_temp_db(&pool, &db).await;

    let opts = DorisMetaOptions::default().with_database(&db);
    let store = DorisConfigStore::new(pool.clone(), opts)
        .await
        .expect("init DorisConfigStore");

    let run = tokio::spawn({
        let store = store.clone();
        async move {
            conformance::config_store(|| store.clone()).await;
        }
    })
    .await;

    drop_temp_db(&pool, &db).await;
    let _ = pool.disconnect().await;
    run.expect("config_store conformance suite panicked");
}

#[tokio::test]
async fn config_store_single_leader_serializes_concurrent_puts() {
    let Some(env) = load_env() else { return };
    let pool = make_pool(&env);
    let db = unique_db_name();
    create_temp_db(&pool, &db).await;

    let opts = DorisMetaOptions::default().with_database(&db);
    let store = DorisConfigStore::new(pool.clone(), opts)
        .await
        .expect("init DorisConfigStore");

    let run = tokio::spawn({
        let store = store.clone();
        async move {
            let initial = store
                .put("source:MFGA", None, json!({"tz": "Asia/Taipei"}))
                .await
                .unwrap();
            assert_eq!(initial.version, 1);
            let ver_after_init = store.config_version().await.unwrap();
            assert_eq!(ver_after_init, 1);

            let mut tasks = tokio::task::JoinSet::new();
            for i in 0..8u64 {
                let s = store.clone();
                tasks.spawn(
                    async move { s.put("source:MFGA", Some(1), json!({"winner": i})).await },
                );
            }
            let mut successes = 0usize;
            let mut conflicts = 0usize;
            while let Some(res) = tasks.join_next().await {
                match res.unwrap() {
                    Ok(entry) => {
                        assert_eq!(entry.version, 2);
                        successes += 1;
                    }
                    Err(Error::Conflict) => conflicts += 1,
                    Err(other) => panic!("unexpected error: {other}"),
                }
            }
            assert_eq!(successes, 1);
            assert_eq!(conflicts, 7);
            assert_eq!(store.config_version().await.unwrap(), 2);
            let final_entry = store.get("source:MFGA").await.unwrap().unwrap();
            assert_eq!(final_entry.version, 2);
        }
    })
    .await;

    drop_temp_db(&pool, &db).await;
    let _ = pool.disconnect().await;
    run.expect("config_store_single_leader_serializes_concurrent_puts panicked");
}
