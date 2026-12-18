//! Oracle CDC table side. Holds one connection for the run; queries run on the
//! blocking pool.

use crate::sql::{KeyTable, parse_op};
use crate::{BucketDigest, Key, KeySide, Probe, ReconcileBinding, SerialRange};
use async_trait::async_trait;
use dse_core::{Error, Result};
use dse_source_oracle::OracleConnector;
use std::sync::Arc;

fn ora_err(e: impl std::fmt::Display) -> Error {
    Error::Backend(format!("oracle reconcile: {e}"))
}

pub struct OracleCdcSide {
    conn: Arc<oracle::Connection>,
    table: KeyTable,
}

impl OracleCdcSide {
    pub fn new(conn: oracle::Connection, binding: &ReconcileBinding) -> Result<Self> {
        Ok(Self {
            conn: Arc::new(conn),
            table: KeyTable::oracle(binding)?,
        })
    }

    pub async fn connect(connector: &OracleConnector, binding: &ReconcileBinding) -> Result<Self> {
        let table = KeyTable::oracle(binding)?;
        Ok(Self {
            conn: Arc::new(connector.connect().await?),
            table,
        })
    }

    async fn rows<T, F>(&self, sql: String, map: F) -> Result<Vec<T>>
    where
        T: Send + 'static,
        F: Fn(&oracle::Row) -> Result<T> + Send + 'static,
    {
        let conn = Arc::clone(&self.conn);
        tokio::task::spawn_blocking(move || {
            let rows = conn.query(&sql, &[]).map_err(ora_err)?;
            let mut out = Vec::new();
            for row in rows {
                out.push(map(&row.map_err(ora_err)?)?);
            }
            Ok(out)
        })
        .await
        .map_err(ora_err)?
    }
}

#[async_trait]
impl KeySide for OracleCdcSide {
    async fn digests(&self, probes: &[Probe]) -> Result<Vec<BucketDigest>> {
        self.rows(self.table.digest_sql(probes), |r| {
            let probe: u64 = r.get(0).map_err(ora_err)?;
            Ok(BucketDigest {
                probe: probe as usize,
                bucket: r.get(1).map_err(ora_err)?,
                count: r.get(2).map_err(ora_err)?,
                checksum: r.get(3).map_err(ora_err)?,
            })
        })
        .await
    }

    async fn keys(&self, ranges: &[SerialRange]) -> Result<Vec<Key>> {
        self.rows(self.table.keys_sql(ranges), |r| {
            let op: String = r.get(1).map_err(ora_err)?;
            Ok(Key {
                serial: r.get(0).map_err(ora_err)?,
                op: parse_op(&op)?,
            })
        })
        .await
    }
}
