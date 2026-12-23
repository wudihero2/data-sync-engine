// Positive fixture (Doris mode): patterns the lint must accept.
use chrono::NaiveDateTime;
use mysql_async::prelude::Queryable;

/// Registered in DORIS_LIST_CAPS for this file.
const IDS_PER_STATEMENT: usize = 256;
const TABLE: &str = "`dse_meta`.`t`";

fn quote_doris(s: &str) -> Result<String, ()> {
    Ok(format!("`{s}`"))
}

async fn typed_values(
    conn: &mut mysql_async::Conn,
    table: &str,
    name: &str,
    at: NaiveDateTime,
    id: i64,
    limit: usize,
) {
    let t = quote_doris(table).unwrap();
    conn.query_drop(format!(
        "DELETE FROM {t} WHERE `name` = {} AND `at` > {} AND `id` = {id} LIMIT {}",
        string_literal(name),
        datetime_literal(&at),
        limit + 1
    ))
    .await
    .unwrap();
    conn.query_drop(format!("SELECT COUNT(*) FROM {TABLE} WHERE `day` >= {}", date_literal(&at.date())))
        .await
        .unwrap();
}

async fn chunked_in_list(conn: &mut mysql_async::Conn, ids: &[i64]) {
    for chunk in ids.chunks(IDS_PER_STATEMENT) {
        let list = chunk
            .iter()
            .map(|i: &i64| i.to_string())
            .collect::<Vec<_>>()
            .join(", ");
        conn.query_drop(format!("DELETE FROM {TABLE} WHERE `id` IN ({list})"))
            .await
            .unwrap();
    }
}

async fn fixed_text(conn: &mut mysql_async::Conn) {
    conn.query_drop("SHOW PROC '/transactions'").await.unwrap();
    conn.query_drop(format!("SELECT * FROM {TABLE} WHERE `op` IN ('I', 'U')"))
        .await
        .unwrap();
}
