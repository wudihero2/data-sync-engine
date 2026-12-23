// Negative fixture: product code reaching the `oracle` crate's connection
// types without the OracleConn wrapper. Every SQL text here is fine; the
// structural [raw-oracle] rule must still flag each way of naming the types.
extern crate oracle as ora_crate;

use dse_source_oracle::OracleConn;
use oracle as ora;
use oracle::Connection as Db;
use oracle::{pool::Pool, sql_type::ToSql};
use oracle::*;
use std::sync::Arc;

type RawConn = oracle::Connection;

struct Side {
    conn: Arc<oracle::Connection>,
}

impl Side {
    fn arc_field(&self) {
        self.conn.query("SELECT 1 FROM DUAL", &[]).unwrap();
    }
}

fn via_type_alias(conn: &RawConn) {
    conn.query("SELECT 1 FROM DUAL", &[]).unwrap();
}

fn via_use_rename(conn: &Db) {
    conn.query("SELECT 1 FROM DUAL", &[]).unwrap();
}

fn via_crate_alias(stmt: &mut ora::Statement) {
    let _ = stmt;
}

fn via_extern_crate_alias() {
    let _ = ora_crate::Connector::new("u", "p", "dsn");
}

fn via_ufcs(conn: &Db) {
    oracle::Connection::query(conn, "SELECT 1 FROM DUAL", &[]).unwrap();
}

fn via_explicit_deref(conn: &OracleConn<'_>) {
    (**conn).query("SELECT 1 FROM DUAL", &[]).unwrap();
    conn.deref().execute("DELETE FROM t WHERE id = :1", &[&1]).unwrap();
}

fn pool_type(_p: &Pool) {}
