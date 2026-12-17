use sqlx::{PgPool, postgres::PgPoolOptions};
use std::sync::atomic::{AtomicU64, Ordering};
static NEXT: AtomicU64 = AtomicU64::new(0);
pub async fn setup() -> Option<(PgPool, PgPool, String)> {
    let Ok(url) = std::env::var("DSE_PG_URL") else {
        if std::env::var("DSE_IT_REQUIRED").as_deref() == Ok("1") {
            panic!("DSE_PG_URL must be set when DSE_IT_REQUIRED=1");
        }
        assert!(
            std::env::var("DSE_IT_REQUIRED").as_deref() != Ok("1"),
            "DSE_PG_URL is required"
        );
        eprintln!("Skipping PostgreSQL integration test: DSE_PG_URL is unset");
        return None;
    };
    let admin = PgPoolOptions::new()
        .max_connections(2)
        .connect(&url)
        .await
        .expect("connect PostgreSQL");
    let schema = format!(
        "dse_test_{}_{}_{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos(),
        NEXT.fetch_add(1, Ordering::Relaxed)
    );
    sqlx::query(&format!("CREATE SCHEMA {schema}"))
        .execute(&admin)
        .await
        .unwrap();
    let path = schema.clone();
    let pool = PgPoolOptions::new()
        .max_connections(25)
        .after_connect(move |conn, _| {
            let sql = format!("SET search_path TO {path}");
            Box::pin(async move {
                sqlx::query(&sql).execute(conn).await?;
                Ok(())
            })
        })
        .connect(&url)
        .await
        .unwrap();
    Some((admin, pool, schema))
}
pub async fn cleanup(admin: PgPool, pool: PgPool, schema: String) {
    pool.close().await;
    sqlx::query(&format!("DROP SCHEMA {schema} CASCADE"))
        .execute(&admin)
        .await
        .unwrap();
    admin.close().await;
}
