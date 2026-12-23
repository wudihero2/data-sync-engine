// Negative fixture: SQL whose origin the lint cannot prove.
struct Holder {
    sql: String,
}

fn unknown_builder(conn: &oracle::Connection) {
    let sql = make_sql_somewhere();
    conn.query(&sql, &[]).unwrap();
}

impl Holder {
    fn run(&self, conn: &oracle::Connection) {
        conn.query(&self.sql, &[]).unwrap();
    }
}

fn raw_connection(conn: &oracle::Connection) {
    // Fine SQL, but product code must go through OracleConn.
    conn.query("SELECT 1 FROM DUAL", &[]).unwrap();
}
