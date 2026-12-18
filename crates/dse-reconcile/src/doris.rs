//! Doris log side over the MySQL protocol.

use crate::sql::{KeyTable, parse_op};
use crate::{BucketDigest, Key, KeySide, Probe, ReconcileBinding, SerialRange};
use async_trait::async_trait;
use dse_core::{Error, Result};
use mysql_async::prelude::Queryable;
use mysql_async::{OptsBuilder, Pool, Row, Value};

fn doris_err(e: impl std::fmt::Display) -> Error {
    Error::Backend(format!("doris reconcile: {e}"))
}

/// Connection options for a Doris FE (`prefer_socket(false)`: the FE rejects `@@socket`).
pub fn doris_opts(host: &str, port: u16, user: &str, password: &str) -> OptsBuilder {
    let b = OptsBuilder::default()
        .ip_or_hostname(host.to_string())
        .tcp_port(port)
        .user(Some(user.to_string()))
        .prefer_socket(false);
    if password.is_empty() {
        b
    } else {
        b.pass(Some(password.to_string()))
    }
}

pub struct DorisLogSide {
    pool: Pool,
    table: KeyTable,
}

impl DorisLogSide {
    pub fn new(pool: Pool, binding: &ReconcileBinding) -> Result<Self> {
        Ok(Self {
            pool,
            table: KeyTable::doris(binding)?,
        })
    }

    async fn rows(&self, sql: String) -> Result<Vec<Row>> {
        let mut conn = self.pool.get_conn().await.map_err(doris_err)?;
        conn.query(sql).await.map_err(doris_err)
    }
}

/// Numbers come back as ints or text (LARGEINT, DECIMAL) depending on the type.
fn u64_at(row: &Row, i: usize) -> Result<u64> {
    match row.as_ref(i) {
        Some(Value::Int(v)) => u64::try_from(*v).map_err(doris_err),
        Some(Value::UInt(v)) => Ok(*v),
        Some(Value::Bytes(b)) => {
            let s = String::from_utf8_lossy(b);
            let s = s.trim();
            let s = s.split('.').next().unwrap_or(s);
            s.parse().map_err(|e| doris_err(format!("{e}: {s}")))
        }
        other => Err(doris_err(format!("column {i}: unexpected {other:?}"))),
    }
}

fn str_at(row: &Row, i: usize) -> Result<String> {
    match row.as_ref(i) {
        Some(Value::Bytes(b)) => Ok(String::from_utf8_lossy(b).into_owned()),
        other => Err(doris_err(format!("column {i}: unexpected {other:?}"))),
    }
}

#[async_trait]
impl KeySide for DorisLogSide {
    async fn digests(&self, probes: &[Probe]) -> Result<Vec<BucketDigest>> {
        self.rows(self.table.digest_sql(probes))
            .await?
            .iter()
            .map(|r| {
                Ok(BucketDigest {
                    probe: u64_at(r, 0)? as usize,
                    bucket: u64_at(r, 1)?,
                    count: u64_at(r, 2)?,
                    checksum: u64_at(r, 3)?,
                })
            })
            .collect()
    }

    async fn keys(&self, ranges: &[SerialRange]) -> Result<Vec<Key>> {
        self.rows(self.table.keys_sql(ranges))
            .await?
            .iter()
            .map(|r| {
                Ok(Key {
                    serial: u64_at(r, 0)?,
                    op: parse_op(&str_at(r, 1)?)?,
                })
            })
            .collect()
    }
}
