//! Oracle CDC table side. Holds one connection for the run; queries run on the
//! blocking pool.

use crate::sql::{KeyTable, oracle_digest_queries, oracle_key_queries, parse_op};
use crate::{BucketDigest, Key, KeySide, Probe, ReconcileBinding, SerialRange};
use async_trait::async_trait;
use dse_core::{Error, Result};
use dse_source_oracle::OracleConnector;
use dse_source_oracle::sql::SqlQuery;
use oracle::sql_type::ToSql;
use std::collections::BTreeSet;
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

    async fn rows<T, F>(&self, queries: Vec<SqlQuery<u64>>, map: F) -> Result<Vec<T>>
    where
        T: Send + 'static,
        F: Fn(&oracle::Row) -> Result<T> + Send + 'static,
    {
        let conn = Arc::clone(&self.conn);
        tokio::task::spawn_blocking(move || {
            let mut out = Vec::new();
            for (sql, values) in queries {
                let binds: Vec<&dyn ToSql> = values.iter().map(|v| v as &dyn ToSql).collect();
                for row in conn.query(&sql, &binds).map_err(ora_err)? {
                    out.push(map(&row.map_err(ora_err)?)?);
                }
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
        self.rows(oracle_digest_queries(&self.table, probes), |r| {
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
        let keys = self
            .rows(oracle_key_queries(&self.table, ranges), |r| {
                let op: String = r.get(1).map_err(ora_err)?;
                Ok(Key {
                    serial: r.get(0).map_err(ora_err)?,
                    op: parse_op(&op)?,
                })
            })
            .await?;
        Ok(keys
            .into_iter()
            .collect::<BTreeSet<_>>()
            .into_iter()
            .collect())
    }
}
