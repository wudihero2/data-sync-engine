#![cfg(feature = "it")]
//! A server pod frozen inside a console store transaction (SIGSTOP, VM pause, GC) must not block
//! other pods for longer than the idle transaction timeout. The console migration holds a
//! schema-scoped advisory transaction lock, so a pod frozen in it would otherwise stall the
//! startup of every other pod until it resumes (same class of bug `chaos_it` found in
//! `dse-state-pg` and `dse-coord-pg`).
use dse_server::run_console_migrations;
use dse_server::stores::{PG_TX_IDLE_TIMEOUT, begin_pg_tx};
use sqlx::postgres::{PgConnectOptions, PgPoolOptions};
use std::time::{Duration, Instant};

#[tokio::test]
async fn frozen_pod_cannot_block_console_migrations_beyond_the_idle_timeout() {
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
        "dse_it_frozen_srv_{}_{}",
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
        // A pod is inside the console migration (advisory lock taken) and freezes.
        let mut frozen = begin_pg_tx(&pool).await.unwrap();
        sqlx::query("SELECT pg_advisory_xact_lock(hashtextextended(current_schema() || $1, 0))")
            .bind("dse-server-console-migration")
            .execute(&mut *frozen)
            .await
            .unwrap();

        let started = Instant::now();
        let migrated = tokio::time::timeout(
            PG_TX_IDLE_TIMEOUT + Duration::from_secs(10),
            run_console_migrations(&pool),
        )
        .await;
        let waited = started.elapsed();
        assert!(
            matches!(migrated, Ok(Ok(()))),
            "console migration blocked by a frozen pod: {migrated:?} after {waited:?}"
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
