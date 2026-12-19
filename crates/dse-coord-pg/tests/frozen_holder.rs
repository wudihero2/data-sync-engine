#![cfg(feature = "it")]
//! A coordinator frozen inside one of its transactions (SIGSTOP, VM pause, GC) must not block
//! other workers' coordination for longer than the idle transaction timeout. Found by
//! `dse-systest` `chaos_it`: a worker paused inside a write-gate acquire kept the `dse_scope`
//! row locked (`FOR UPDATE`), so another worker's acquire on that table blocked for 40 s.
use dse_coord_pg::{COORD_TX_IDLE_TIMEOUT, PgCoord};
use dse_core::traits::ConcurrencyLimiter;
use sqlx::postgres::{PgConnectOptions, PgPoolOptions};
use std::time::{Duration, Instant};

#[tokio::test]
async fn frozen_coordinator_cannot_block_a_write_gate_acquire_beyond_the_idle_timeout() {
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
        "dse_it_frozen_coord_{}_{}",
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
        let frozen_coord = PgCoord::new(pool.clone()).await.unwrap();
        let other = PgCoord::new(pool.clone()).await.unwrap();
        let scope = "table:t:write";

        // A worker is inside a limiter acquire (scope row locked FOR UPDATE) and freezes.
        let mut frozen = frozen_coord.begin_tx().await.unwrap();
        sqlx::query("INSERT INTO dse_scope VALUES($1, 8) ON CONFLICT DO NOTHING")
            .bind(scope)
            .execute(&mut *frozen)
            .await
            .unwrap();
        sqlx::query("SELECT slots FROM dse_scope WHERE scope = $1 FOR UPDATE")
            .bind(scope)
            .execute(&mut *frozen)
            .await
            .unwrap();

        let started = Instant::now();
        let got = tokio::time::timeout(
            COORD_TX_IDLE_TIMEOUT + Duration::from_secs(10),
            other.acquire(scope, "w2", 8, Duration::from_secs(30)),
        )
        .await;
        let waited = started.elapsed();
        assert!(
            matches!(got, Ok(Ok(Some(_)))),
            "write-gate acquire blocked by a frozen coordinator: {got:?} after {waited:?}"
        );
        assert!(
            frozen.commit().await.is_err(),
            "frozen transaction must not commit"
        );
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
