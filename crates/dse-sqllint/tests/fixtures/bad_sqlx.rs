// Negative fixture (sqlx mode): every function must be flagged.
use sqlx::Executor;

async fn value_in_quotes(pool: &sqlx::PgPool, name: &str) {
    sqlx::query(&format!("SELECT 1 FROM t WHERE name = '{name}'"))
        .execute(pool)
        .await
        .unwrap();
}

async fn raw_identifier(pool: &sqlx::SqlitePool, table: &str) {
    sqlx::query_scalar::<_, i64>(&format!("SELECT COUNT(*) FROM {table}"))
        .fetch_one(pool)
        .await
        .unwrap();
}

async fn executor_with_value(pool: &sqlx::PgPool, v: String) {
    let sql = format!("DELETE FROM t WHERE v = {v}");
    pool.execute(sql.as_str()).await.unwrap();
}
