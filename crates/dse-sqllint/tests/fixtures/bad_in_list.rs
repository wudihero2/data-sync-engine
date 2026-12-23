// Negative fixture: an IN list built by joining literal values.
fn by_status(conn: &oracle::Connection, statuses: &[String]) {
    let in_list = statuses
        .iter()
        .map(|s| format!("'{s}'"))
        .collect::<Vec<_>>()
        .join(", ");
    let sql = format!("SELECT \"ID\" FROM \"T\" WHERE \"STATUS\" IN ({in_list})");
    conn.query(&sql, &[]).unwrap();
}

fn by_ids(conn: &oracle::Connection, ids: &[i64]) {
    let list = ids.iter().map(|i| i.to_string()).collect::<Vec<_>>().join(",");
    conn.query(&format!("SELECT * FROM \"T\" WHERE \"ID\" IN ({list})"), &[]).unwrap();
}
