// Positive fixture (sqlx mode): binds and validated identifiers.
use sqlx::Executor;

fn validate_pg_schema(raw: &str) -> Result<String, ()> {
    Ok(raw.to_string())
}

async fn binds(pool: &sqlx::PgPool, name: &str, id: i64) {
    sqlx::query("SELECT 1 FROM t WHERE name = $1 AND id = $2")
        .bind(name)
        .bind(id)
        .execute(pool)
        .await
        .unwrap();
    sqlx::query_scalar::<_, i64>("SELECT COUNT(*) FROM t")
        .fetch_one(pool)
        .await
        .unwrap();
}

async fn schema_ident(pool: &sqlx::PgPool, raw: &str, limit: i64) {
    let schema = validate_pg_schema(raw).unwrap();
    sqlx::query(&format!("SET search_path TO \"{schema}\""))
        .execute(pool)
        .await
        .unwrap();
    pool.execute(format!("SELECT * FROM t LIMIT {limit}").as_str())
        .await
        .unwrap();
}
