//! Doris log side over the MySQL protocol.

use crate::sql::{DORIS_DIGEST_MAX_PROBES, DORIS_KEY_RANGES_PER_QUERY, KeyTable, parse_op};
use crate::{BucketDigest, Key, KeySide, Probe, ReconcileBinding, SerialRange};
use async_trait::async_trait;
use dse_core::{Error, Result};
use mysql_async::prelude::Queryable;
use mysql_async::{OptsBuilder, Pool, PoolConstraints, PoolOpts, Row, Value};

fn doris_err(e: impl std::fmt::Display) -> Error {
    Error::Backend(format!("doris reconcile: {e}"))
}

/// Maximum MySQL connections held by one worker's Reconcile Doris client pool.
/// Contributes `+4` per worker to the cluster cap formula:
/// `W * (L_sink + L_state + 4_dq + 4_reconcile + 4_purge) + S * (8_meta + 8_state + 4_purge)`.
pub const DEFAULT_RECONCILE_POOL_MAX_CONNS: usize = 4;

/// Connection options for a Doris FE (`prefer_socket(false)`: the FE rejects `@@socket`),
/// bounded to [`DEFAULT_RECONCILE_POOL_MAX_CONNS`].
pub fn doris_opts(host: &str, port: u16, user: &str, password: &str) -> OptsBuilder {
    let pool_opts = PoolOpts::default().with_constraints(
        PoolConstraints::new(0, DEFAULT_RECONCILE_POOL_MAX_CONNS).expect("valid pool bounds"),
    );
    let b = OptsBuilder::default()
        .pool_opts(pool_opts)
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
        Self::new_from(pool, binding, None)
    }

    /// Only log rows dated `date_from` or later are read (partition pruning).
    pub fn new_from(
        pool: Pool,
        binding: &ReconcileBinding,
        date_from: Option<chrono::NaiveDate>,
    ) -> Result<Self> {
        Ok(Self {
            pool,
            table: KeyTable::doris_from(binding, date_from)?,
        })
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
        let queries = self.table.doris_digest_queries(probes);
        if queries.is_empty() {
            return Ok(Vec::new());
        }
        let mut conn = self.pool.get_conn().await.map_err(doris_err)?;
        let mut out = Vec::new();
        for sql in queries {
            let rows: Vec<Row> = conn.query(sql).await.map_err(doris_err)?;
            for r in &rows {
                out.push(BucketDigest {
                    probe: u64_at(r, 0)? as usize,
                    bucket: u64_at(r, 1)?,
                    count: u64_at(r, 2)?,
                    checksum: u64_at(r, 3)?,
                });
            }
        }
        Ok(out)
    }

    async fn keys(&self, ranges: &[SerialRange]) -> Result<Vec<Key>> {
        let queries = self.table.doris_key_queries(ranges);
        if queries.is_empty() {
            return Ok(Vec::new());
        }
        let mut conn = self.pool.get_conn().await.map_err(doris_err)?;
        let mut keys = Vec::new();
        for sql in queries {
            let rows: Vec<Row> = conn.query(sql).await.map_err(doris_err)?;
            for row in rows {
                keys.push(Key {
                    serial: u64_at(&row, 0)?,
                    op: parse_op(&str_at(&row, 1)?)?,
                });
            }
        }
        Ok(keys)
    }

    fn max_probes_per_sql(&self) -> usize {
        DORIS_DIGEST_MAX_PROBES
    }

    fn max_ranges_per_sql(&self) -> usize {
        DORIS_KEY_RANGES_PER_QUERY
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn doris_opts_sets_bounded_pool_constraints() {
        let opts = mysql_async::Opts::from(doris_opts("127.0.0.1", 9030, "root", ""));
        assert_eq!(
            opts.pool_opts().constraints().max(),
            DEFAULT_RECONCILE_POOL_MAX_CONNS
        );
    }
}
