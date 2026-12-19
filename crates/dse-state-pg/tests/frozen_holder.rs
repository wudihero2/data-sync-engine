#![cfg(feature = "it")]
//! A checkpoint holder frozen in the middle of its save transaction (SIGSTOP, VM pause, GC) must
//! not block the next lease holder's checkpoint writes for longer than the store's idle
//! transaction timeout. Found by `dse-systest` `chaos_it`: a worker paused right after its upsert
//! kept the row lock, so the worker that took over the table blocked for 37 s and lost its lease.
use dse_core::traits::{Checkpoint, StateStore};
use dse_state_pg::{CHECKPOINT_TX_IDLE_TIMEOUT, PgStateStore};
use serde_json::json;
use sqlx::postgres::{PgConnectOptions, PgPoolOptions};
use std::time::{Duration, Instant};

#[tokio::test]
async fn frozen_holder_cannot_block_the_next_holder_beyond_the_idle_timeout() {
    let Ok(url) = std::env::var("DSE_PG_URL") else {
        assert_ne!(
            std::env::var("DSE_IT_REQUIRED").as_deref(),
            Ok("1"),
            "DSE_PG_URL is required"
        );
        eprintln!("Skipping PostgreSQL integration test: DSE_PG_URL is unset");
        return;
    };
    let admin = PgPoolOptions::new()
        .max_connections(1)
        .connect(&url)
        .await
        .expect("connect PostgreSQL");
    let schema = format!(
        "dse_it_frozen_{}_{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    );
    sqlx::query(&format!("CREATE SCHEMA {schema}"))
        .execute(&admin)
        .await
        .unwrap();
    let path = schema.clone();
    // Tagged with the schema name so the cleanup can end exactly this test's sessions.
    let opts: PgConnectOptions = url
        .parse::<PgConnectOptions>()
        .unwrap()
        .application_name(&schema);
    let pool = PgPoolOptions::new()
        .max_connections(4)
        .after_connect(move |conn, _| {
            let sql = format!("SET search_path TO {path}");
            Box::pin(async move {
                sqlx::query(&sql).execute(conn).await?;
                Ok(())
            })
        })
        .connect_with(opts)
        .await
        .unwrap();

    let _drop_schema = DropSchema {
        url: url.clone(),
        schema: schema.clone(),
    };
    admin.close().await;
    {
        {
            let old = PgStateStore::new(pool.clone()).await.unwrap();
            let new = PgStateStore::new(pool.clone()).await.unwrap();
            let cp = |token, hw| Checkpoint {
                table: "t".into(),
                token,
                state: json!({ "hw": hw }),
            };
            old.save_batch(&[cp(1, 1)]).await.unwrap();

            // The old holder starts its next save and freezes before committing.
            let mut frozen = old.begin_checkpoint_tx().await.unwrap();
            sqlx::query("UPDATE dse_checkpoint SET state = '{\"hw\":2}' WHERE table_name = 't'")
                .execute(&mut *frozen)
                .await
                .unwrap();

            // The next holder (higher token) must get through within the idle timeout.
            let started = Instant::now();
            let saved = tokio::time::timeout(
                CHECKPOINT_TX_IDLE_TIMEOUT + Duration::from_secs(10),
                new.save_batch(&[cp(2, 3)]),
            )
            .await;
            let waited = started.elapsed();
            assert!(
                matches!(saved, Ok(Ok(()))),
                "next holder blocked by a frozen holder: {saved:?} after {waited:?}"
            );
            assert_eq!(new.load("t").await.unwrap(), Some(cp(2, 3)));

            // When the frozen holder resumes, its transaction is gone.
            assert!(
                frozen.commit().await.is_err(),
                "frozen save must not commit"
            );
            assert_eq!(new.load("t").await.unwrap(), Some(cp(2, 3)));
        }
    }
    pool.close().await;
}

/// Drops the test schema when the test ends, also when it panics.
struct DropSchema {
    url: String,
    schema: String,
}

impl Drop for DropSchema {
    fn drop(&mut self) {
        let (url, schema) = (self.url.clone(), self.schema.clone());
        assert!(schema.starts_with("dse_it_"));
        let _ = std::thread::spawn(move || {
            let rt = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .expect("cleanup runtime");
            rt.block_on(async {
                if let Ok(admin) = PgPoolOptions::new().max_connections(1).connect(&url).await {
                    // A frozen transaction of this test would block the DROP.
                    let _ = sqlx::query(
                        "SELECT pg_terminate_backend(pid) FROM pg_stat_activity \
                         WHERE application_name = $1 AND pid <> pg_backend_pid()",
                    )
                    .bind(&schema)
                    .execute(&admin)
                    .await;
                    let _ = sqlx::query(&format!("DROP SCHEMA IF EXISTS {schema} CASCADE"))
                        .execute(&admin)
                        .await;
                    admin.close().await;
                }
            });
        })
        .join();
    }
}
