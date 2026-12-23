// Negative fixture (Doris mode): every function must be flagged.
use mysql_async::prelude::Queryable;

/// Cap above MAX_LIST_ITEMS (registered in DORIS_LIST_CAPS for this file).
const BIG_CAP: usize = 1000;

async fn value_in_quotes(conn: &mut mysql_async::Conn, name: &str) {
    conn.query_drop(format!("DELETE FROM `t` WHERE `name` = '{name}'"))
        .await
        .unwrap();
}

async fn raw_identifier(conn: &mut mysql_async::Conn, table: &str) {
    conn.query_drop(format!("TRUNCATE TABLE {table}")).await.unwrap();
}

async fn hand_escaped(conn: &mut mysql_async::Conn, v: &str) {
    let e = v.replace('\'', "''");
    conn.query_drop(format!("INSERT INTO `t` VALUES ('{e}')"))
        .await
        .unwrap();
}

async fn string_value_unquoted(pool: &mysql_async::Pool, label: String) {
    let mut conn = pool.get_conn().await.unwrap();
    let rows: Vec<mysql_async::Row> = conn
        .query(format!("SELECT * FROM `t` WHERE `label` = {label}"))
        .await
        .unwrap();
    drop(rows);
}

async fn unbounded_in_list(conn: &mut mysql_async::Conn, ids: &[i64]) {
    let list = ids
        .iter()
        .map(|i: &i64| i.to_string())
        .collect::<Vec<_>>()
        .join(", ");
    conn.query_drop(format!("DELETE FROM `t` WHERE `id` IN ({list})"))
        .await
        .unwrap();
}

async fn unbounded_or_chain(conn: &mut mysql_async::Conn, ids: &[i64]) {
    let preds: Vec<String> = ids.iter().map(|i: &i64| format!("`id` = {i}")).collect();
    conn.query_drop(format!("DELETE FROM `t` WHERE {}", preds.join(" OR ")))
        .await
        .unwrap();
}

async fn cap_too_large(conn: &mut mysql_async::Conn, ids: &[i64]) {
    for chunk in ids.chunks(BIG_CAP) {
        let list = chunk
            .iter()
            .map(|i: &i64| i.to_string())
            .collect::<Vec<_>>()
            .join(", ");
        conn.query_drop(format!("DELETE FROM `t` WHERE `id` IN ({list})"))
            .await
            .unwrap();
    }
}
