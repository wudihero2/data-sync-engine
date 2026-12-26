//! Oracle side of the key reconcile: the source table's PK index, read with binds only.

use super::sql::{oracle_key_fetch_sql, oracle_key_fingerprint_sql, oracle_key_lookup_sql};
use super::{Key, KeyRange, KeyReconSpec, KeySourceSide, KeyVal, RangeFp};
use crate::oracle_exec::{ora_err, run_oracle_hash};
use async_trait::async_trait;
use dse_core::{Error, Result};
use dse_source_oracle::OracleConnector;
use dse_source_oracle::sql::BindValue;
use oracle::sql_type::ToSql;
use std::collections::HashSet;
use std::sync::Arc;
use std::time::Duration;

/// Per-statement timeout: a range scan of one slice of the PK index.
const KEY_CALL_TIMEOUT: Duration = Duration::from_secs(300);
/// Rows per fetch round trip (a leaf fetch is up to `LEAF_KEYS + 1` = 2,049 rows).
const KEY_FETCH_ARRAY_SIZE: u32 = 500;

/// Typed binds of a statement. The SQL builders choose each string key's bind by its column's
/// Oracle type (`VARCHAR2(4000 CHAR)` / `NVARCHAR2(4000 CHAR)`, see
/// `dse_source_oracle::binds`), so one statement keeps one child cursor, a `VARCHAR2` key
/// column is not converted, and an `NVARCHAR2` key is not squeezed through the database
/// charset. `oracle` binds a plain `String` as `NVARCHAR2(len)`.
fn binds(values: &[BindValue]) -> Vec<&dyn ToSql> {
    values.iter().map(|v| v as &dyn ToSql).collect()
}

/// [`KeySourceSide`] on a real Oracle source.
#[derive(Clone)]
pub struct OracleKeySide {
    connector: Arc<OracleConnector>,
    spec: KeyReconSpec,
}

impl OracleKeySide {
    pub fn new(connector: Arc<OracleConnector>, spec: &KeyReconSpec) -> Self {
        Self {
            connector,
            spec: spec.clone(),
        }
    }

    async fn run<F, T>(&self, f: F) -> Result<T>
    where
        F: FnOnce(&dse_source_oracle::OracleConn<'_>) -> Result<T> + Send + 'static,
        T: Send + 'static,
    {
        // SELECT only: no rollback and session re-init when the session goes back to the pool.
        self.connector
            .checkout()
            .await?
            .read_only()
            .spawn(move |conn| {
                conn.set_call_timeout(Some(KEY_CALL_TIMEOUT))
                    .map_err(ora_err)?;
                let out = f(conn);
                let _ = conn.set_call_timeout(None);
                out
            })
            .await
            .map_err(|e| Error::Backend(format!("oracle key reconcile task failed: {e}")))?
    }

    /// Rows of canonical key tokens of one statement.
    async fn token_rows(&self, sql: String, values: Vec<BindValue>) -> Result<Vec<Vec<String>>> {
        let width = self.spec.key_columns.len();
        self.run(move |conn| {
            let mut stmt = conn
                .statement(&sql)
                .fetch_array_size(KEY_FETCH_ARRAY_SIZE)
                .prefetch_rows(KEY_FETCH_ARRAY_SIZE)
                .build()
                .map_err(ora_err)?;
            let rows = stmt.query(&binds(&values)).map_err(ora_err)?;
            let mut out = Vec::new();
            for row in rows {
                let row = row.map_err(ora_err)?;
                let tokens = (0..width)
                    .map(|i| row.get::<usize, String>(i).map_err(ora_err))
                    .collect::<Result<Vec<_>>>()?;
                out.push(tokens);
            }
            Ok(out)
        })
        .await
    }

    fn parse(&self, rows: Vec<Vec<String>>) -> Result<Vec<Key>> {
        let mut out = Vec::with_capacity(rows.len());
        for tokens in rows {
            if let Some(k) = self.spec.parse_key(&tokens)? {
                out.push(k);
            }
        }
        Ok(out)
    }
}

#[async_trait]
impl KeySourceSide for OracleKeySide {
    async fn fingerprints(&self, range: &KeyRange, bounds: &[KeyVal]) -> Result<Vec<RangeFp>> {
        run_oracle_hash(&self.connector, |mode| async move {
            let (sql, values) = oracle_key_fingerprint_sql(&self.spec, range, bounds, mode)?;
            let n = bounds.len() + 1;
            self.run(move |conn| {
                let mut out = vec![RangeFp::default(); n];
                let rows = conn.query(&sql, &binds(&values)).map_err(ora_err)?;
                for row in rows {
                    let row = row.map_err(ora_err)?;
                    let seg: i64 = row.get(0).map_err(ora_err)?;
                    let cnt: i64 = row.get(1).map_err(ora_err)?;
                    let sum: String = row.get(2).map_err(ora_err)?;
                    let slot = usize::try_from(seg)
                        .ok()
                        .and_then(|i| out.get_mut(i))
                        .ok_or_else(|| Error::Backend(format!("key fingerprint segment {seg}")))?;
                    slot.count = u64::try_from(cnt).map_err(|_| Error::Overflow)?;
                    slot.hash_sum = sum
                        .trim()
                        .parse()
                        .map_err(|e| Error::Backend(format!("oracle hash sum '{sum}': {e}")))?;
                }
                Ok(out)
            })
            .await
        })
        .await
    }

    async fn keys(&self, range: &KeyRange, limit: usize) -> Result<Vec<Key>> {
        let (sql, values) = oracle_key_fetch_sql(&self.spec, range, limit)?;
        let rows = self.token_rows(sql, values).await?;
        self.parse(rows)
    }

    async fn existing(&self, keys: &[Key]) -> Result<HashSet<Key>> {
        let mut out = HashSet::new();
        if keys.is_empty() {
            return Ok(out);
        }
        for (sql, values) in oracle_key_lookup_sql(&self.spec, keys)? {
            let rows = self.token_rows(sql, values).await?;
            out.extend(self.parse(rows)?);
        }
        Ok(out)
    }
}
