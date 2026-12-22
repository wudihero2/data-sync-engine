// Negative fixture: runtime values formatted into Oracle SQL.
fn by_id(conn: &oracle::Connection, id: i64) {
    let sql = format!("SELECT \"NAME\" FROM \"T\" WHERE \"ID\" = {id}");
    conn.query(&sql, &[]).unwrap();
}

fn by_qty(conn: &oracle::Connection, min_qty: f64) {
    conn.query_row_as::<i64>(&format!("SELECT COUNT(*) FROM \"T\" WHERE \"QTY\" > {}", min_qty), &[])
        .unwrap();
}
