//! Oracle CDC table side. Holds one connection for the run; queries run on the
//! blocking pool.

use crate::sql::{
    KeyTable, ORACLE_DIGEST_MAX_PROBES, ORACLE_KEY_MAX_RANGES, oracle_digest_queries,
    oracle_key_queries, oracle_key_queries_limited, parse_op,
};
use crate::{BucketDigest, Key, KeySide, Probe, ReconcileBinding, SerialRange, merge_ranges};
use async_trait::async_trait;
use dse_core::{Error, Result};
use dse_source_oracle::sql::SqlQuery;
use dse_source_oracle::{OracleConnector, OracleSession};
use oracle::sql_type::ToSql;
use std::collections::BTreeSet;
use std::sync::Arc;

/// Default ODPI-C fetch array size for reconcile digest/key queries (rows are narrow: 2–4 cols).
pub const DEFAULT_RECONCILE_FETCH_ARRAY_SIZE: u32 = 1_000;
/// Default ODPI-C prefetch rows for reconcile digest/key queries.
pub const DEFAULT_RECONCILE_PREFETCH_ROWS: u32 = 1_000;

fn ora_err(e: impl std::fmt::Display) -> Error {
    Error::Backend(format!("oracle reconcile: {e}"))
}

pub struct OracleCdcSide {
    conn: Arc<OracleSession>,
    table: KeyTable,
    fetch_array_size: u32,
    prefetch_rows: u32,
}

impl OracleCdcSide {
    pub fn new(conn: impl Into<OracleSession>, binding: &ReconcileBinding) -> Result<Self> {
        Ok(Self {
            conn: Arc::new(conn.into()),
            table: KeyTable::oracle(binding)?,
            fetch_array_size: DEFAULT_RECONCILE_FETCH_ARRAY_SIZE,
            prefetch_rows: DEFAULT_RECONCILE_PREFETCH_ROWS,
        })
    }

    pub async fn connect(connector: &OracleConnector, binding: &ReconcileBinding) -> Result<Self> {
        let table = KeyTable::oracle(binding)?;
        let cfg = connector.config();
        let fetch_array_size = cfg
            .fetch_array_size
            .clamp(1, DEFAULT_RECONCILE_FETCH_ARRAY_SIZE);
        let prefetch_rows = cfg.prefetch_rows.min(DEFAULT_RECONCILE_PREFETCH_ROWS);
        Ok(Self {
            conn: Arc::new(connector.connect().await?),
            table,
            fetch_array_size,
            prefetch_rows,
        })
    }

    async fn rows<T, F>(&self, queries: Vec<SqlQuery<u64>>, map: F) -> Result<Vec<T>>
    where
        T: Send + 'static,
        F: Fn(&oracle::Row) -> Result<T> + Send + 'static,
    {
        let conn = Arc::clone(&self.conn);
        let fetch_array_size = self.fetch_array_size;
        let prefetch_rows = self.prefetch_rows;
        tokio::task::spawn_blocking(move || {
            let mut out = Vec::new();
            for (sql, values) in queries {
                let binds: Vec<&dyn ToSql> = values.iter().map(|v| v as &dyn ToSql).collect();
                let mut stmt = conn
                    .conn()
                    .statement(&sql)
                    .fetch_array_size(fetch_array_size)
                    .prefetch_rows(prefetch_rows)
                    .build()
                    .map_err(ora_err)?;
                for row in stmt.query(&binds).map_err(ora_err)? {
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

    async fn keys_limited(
        &self,
        ranges: &[SerialRange],
        max_keys: Option<usize>,
    ) -> Result<(Vec<Key>, bool)> {
        let merged = merge_ranges(ranges.to_vec());
        if merged.is_empty() {
            return Ok((Vec::new(), false));
        }
        let Some(limit) = max_keys else {
            return Ok((self.keys(&merged).await?, false));
        };
        let fetch_cap = u64::try_from(limit.saturating_add(1)).unwrap_or(u64::MAX);
        let queries = oracle_key_queries_limited(&self.table, &merged, Some(fetch_cap));
        let conn = Arc::clone(&self.conn);
        let fetch_array_size = self
            .fetch_array_size
            .min(u32::try_from(fetch_cap).unwrap_or(u32::MAX).max(1));
        let prefetch_rows = self
            .prefetch_rows
            .min(u32::try_from(fetch_cap).unwrap_or(u32::MAX));
        tokio::task::spawn_blocking(move || {
            let mut seen = BTreeSet::new();
            let mut truncated = false;
            for (sql, values) in queries {
                let binds: Vec<&dyn ToSql> = values.iter().map(|v| v as &dyn ToSql).collect();
                let mut stmt = conn
                    .conn()
                    .statement(&sql)
                    .fetch_array_size(fetch_array_size)
                    .prefetch_rows(prefetch_rows)
                    .build()
                    .map_err(ora_err)?;
                for row in stmt.query(&binds).map_err(ora_err)? {
                    let r = row.map_err(ora_err)?;
                    let op: String = r.get(1).map_err(ora_err)?;
                    seen.insert(Key {
                        serial: r.get(0).map_err(ora_err)?,
                        op: parse_op(&op)?,
                    });
                    if seen.len() > limit {
                        truncated = true;
                        break;
                    }
                }
                if truncated {
                    break;
                }
            }
            let out: Vec<Key> = seen.into_iter().take(limit).collect();
            Ok((out, truncated))
        })
        .await
        .map_err(ora_err)?
    }

    fn max_probes_per_sql(&self) -> usize {
        ORACLE_DIGEST_MAX_PROBES
    }

    fn max_ranges_per_sql(&self) -> usize {
        ORACLE_KEY_MAX_RANGES
    }
}
