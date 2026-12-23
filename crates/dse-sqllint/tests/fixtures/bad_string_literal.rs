// Negative fixture: string literals inside SQL text.
fn fixed_literal(conn: &oracle::Connection) {
    conn.query("SELECT \"ID\" FROM \"T\" WHERE \"CODE\" = 'ABC'", &[]).unwrap();
}

fn quoted_value(conn: &oracle::Connection, code: &str) {
    let sql = format!("SELECT \"ID\" FROM \"T\" WHERE \"CODE\" = '{code}'");
    conn.query(&sql, &[]).unwrap();
}
