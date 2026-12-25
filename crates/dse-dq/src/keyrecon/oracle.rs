//! Oracle side of the key reconcile: the source table's PK index, read with binds only.

use super::sql::{oracle_key_fetch_sql, oracle_key_fingerprint_sql, oracle_key_lookup_sql};
use super::{Key, KeyRange, KeyReconSpec, KeySourceSide, KeyVal, RangeFp};
use crate::oracle_exec::ora_err;
use async_trait::async_trait;
use dse_core::{Error, Result};
use dse_source_oracle::OracleConnector;
use oracle::sql_type::ToSql;
use std::collections::HashSet;
use std::sync::Arc;
use std::time::Duration;

/// Per-statement timeout: a range scan of one slice of the PK index.
const KEY_CALL_TIMEOUT: Duration = Duration::from_secs(300);
/// Rows per fetch round trip (a leaf fetch is up to `LEAF_KEYS + 1` = 2,049 rows).
const KEY_FETCH_ARRAY_SIZE: u32 = 500;

/// Key values with fixed bind types: a string key as `VARCHAR2(4000)` (`TextBind`), so one
/// statement keeps one child cursor and a `VARCHAR2` key column is not converted (which would
/// rule out its index). `oracle` binds a plain `String` as `NVARCHAR2(len)`.
fn bind_values(values: &[KeyVal]) -> Vec<Box<dyn ToSql + '_>> {
    values
        .iter()
        .map(|v| -> Box<dyn ToSql + '_> {
            match v {
                KeyVal::Int(i) => Box::new(*i),
                KeyVal::Str(s) => Box::new(dse_source_oracle::TextBind(s)),
            }
        })
        .collect()
}

fn binds<'a>(values: &'a [Box<dyn ToSql + 'a>]) -> Vec<&'a dyn ToSql> {
    values.iter().map(|v| v.as_ref()).collect()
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
    async fn token_rows(&self, sql: String, values: Vec<KeyVal>) -> Result<Vec<Vec<String>>> {
        let width = self.spec.key_columns.len();
        self.run(move |conn| {
            let mut stmt = conn
                .statement(&sql)
                .fetch_array_size(KEY_FETCH_ARRAY_SIZE)
                .prefetch_rows(KEY_FETCH_ARRAY_SIZE)
                .build()
                .map_err(ora_err)?;
            let owned = bind_values(&values);
            let rows = stmt.query(&binds(&owned)).map_err(ora_err)?;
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
        let (sql, values) = oracle_key_fingerprint_sql(&self.spec, range, bounds)?;
        let n = bounds.len() + 1;
        self.run(move |conn| {
            let mut out = vec![RangeFp::default(); n];
            let owned = bind_values(&values);
            let rows = conn.query(&sql, &binds(&owned)).map_err(ora_err)?;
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
