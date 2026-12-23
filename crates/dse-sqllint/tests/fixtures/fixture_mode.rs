// Fixture-mode file (tests/): fixed literal text and fixture DDL are fine;
// values formatted into queries or DML are not.
fn fixed_fixture_dml(conn: &oracle::Connection, schema: &str, reader: &str, pw: &str) {
    conn.execute("INSERT INTO T (ID, CODE) VALUES (1, 'ABC')", &[]).unwrap();
    conn.execute(&format!("CREATE USER {reader} IDENTIFIED BY \"{pw}\""), &[]).unwrap();
    conn.execute(&format!("GRANT SELECT ON {schema}.T TO {reader}"), &[]).unwrap();
    conn.execute(&format!("BEGIN DBMS_STATS.GATHER_TABLE_STATS(USER, '{schema}'); END;"), &[]).unwrap();
    let n: i64 = conn.query_row_as(&format!("SELECT COUNT(*) FROM {schema}.T"), &[]).unwrap();
    let _ = n;
    conn.execute(&format!("INSERT INTO {schema}.T_{reader} (ID) VALUES (:1)"), &[&1]).unwrap();
}

fn value_in_loop(conn: &oracle::Connection) {
    for i in 0..10 {
        conn.execute(&format!("INSERT INTO T (ID) VALUES ({i})"), &[]).unwrap();
    }
}

fn value_in_quotes(conn: &oracle::Connection, code: &str) {
    conn.query(&format!("SELECT * FROM T WHERE CODE = '{code}'"), &[]).unwrap();
}
