// Positive fixture: patterns the lint must accept in product code.
use std::fmt::Write;

const COUNT_SQL: &str = "SELECT COUNT(*) FROM DUAL WHERE 1 = :1";

fn literal_and_const(conn: &OracleConn<'_>) {
    conn.query_row_as::<i64>("SELECT SYSTIMESTAMP FROM DUAL", &[]).unwrap();
    conn.query_row_as::<i64>(COUNT_SQL, &[&1]).unwrap();
    conn.query_row_as::<String>(
        "SELECT TO_CHAR(SYSDATE, 'YYYY-MM-DD HH24:MI:SS') FROM DUAL WHERE ROWNUM <= :n",
        &[&5],
    )
    .unwrap();
}

fn identifiers_and_placeholders(conn: &OracleConn<'_>, owner: &str, table: &str, ids: &[i64]) {
    let fqn = format!("{}.{}", quote_ident(owner).unwrap(), quote_ident(table).unwrap());
    let col = quote_ident("ID").unwrap();
    let sql = format!(
        "SELECT {col} FROM {fqn} WHERE {col} IN ({}) AND ROWID > CHARTOROWID(:{})",
        placeholders(16),
        17
    );
    conn.query(&sql, &[]).unwrap();
    let _ = ids;
}

fn traced_locals(conn: &OracleConn<'_>, owner: &str, table: &str) {
    let from = format_table_ref(owner, table, None).unwrap();
    let mut sql = String::from("SELECT COUNT(*) FROM ");
    sql.push_str(&from);
    write!(sql, " WHERE {} > :1", quote_ident("QTY").unwrap()).unwrap();
    let cols: Vec<String> = ["A", "B"].iter().map(|c| quote_ident(c).unwrap()).collect();
    let list = cols.join(", ");
    let stmt = if owner.is_empty() {
        format!("SELECT {list} FROM {from}")
    } else {
        format!("SELECT {list} FROM {from} WHERE ROWNUM <= :1")
    };
    conn.query(&sql, &[]).unwrap();
    conn.statement(&stmt).build().unwrap();
}

fn builder_results(conn: &OracleConn<'_>, owner: &str, table: &str) {
    let queries = vec![(format_table_ref(owner, table, None).unwrap(), 1)];
    for (sql, _n) in &queries {
        conn.query(sql, &[]).unwrap();
    }
    queries.into_iter().for_each(|(sql, _)| {
        conn.query(&sql, &[]).unwrap();
    });
}

async fn async_driver_is_not_oracle(pool: &Pool, id: i64) {
    // Same method name, awaited: a Doris/PG driver, not the oracle crate.
    pool.query(&format!("SELECT {id}"), &[]).await.unwrap();
}
