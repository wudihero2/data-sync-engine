// Negative fixture: numeric literals in WHERE.
const LIMITED: &str = "SELECT \"ID\" FROM \"T\" WHERE \"QTY\" > 7";

fn numeric(conn: &oracle::Connection) {
    conn.execute("DELETE FROM \"T\" WHERE \"QTY\" = 42", &[]).unwrap();
    conn.query(LIMITED, &[]).unwrap();
}
