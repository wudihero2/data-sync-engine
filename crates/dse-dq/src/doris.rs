//! Direct Apache Doris MySQL-protocol query executor (`mysql_async`) for `dse-dq`.
//!
//! Sets `time_zone = '+00:00'` once per pooled connection (`OptsBuilder::setup`) so all `DATETIME`
//! values are formatted in UTC consistent with `docs/schema.md`.

use crate::diff::CanonicalRow;
use crate::sqlgen::{
    SegmentPlan, doris_fetch_segment_sql, doris_log_buckets_sql, doris_max_serial_sql,
    doris_raw_count_sql, doris_segment_fingerprints_sql,
};
use crate::types::{CdcBucketCount, SegmentFingerprint, TableDqSpec};
use dse_core::{Error, Result};
use dse_reconcile::{
    DorisTimeLogSide, TimeBucketCount, TimeKeySide, TimeRange, TimeReconcileBinding,
};
use mysql_async::prelude::Queryable;
use mysql_async::{Conn, OptsBuilder, Pool, PoolConstraints, PoolOpts, Row, Value as MySqlValue};

/// Maximum MySQL connections held by one worker's DQ Doris client pool.
/// Contributes `+4` per worker to the cluster cap formula:
/// `W * (L_sink + L_state + 4_dq + 4_reconcile + 4_purge) + S * (8_meta + 8_state + 4_purge)`.
pub const DEFAULT_DQ_POOL_MAX_CONNS: usize = 4;

/// Build `mysql_async::OptsBuilder` for Apache Doris FE MySQL protocol.
/// Sets `prefer_socket(false)` because Doris FE rejects `SELECT @@socket`, and bounds the pool
/// to [`DEFAULT_DQ_POOL_MAX_CONNS`].
pub fn doris_pool_opts(
    host: impl Into<String>,
    port: u16,
    user: impl Into<String>,
    password: Option<String>,
) -> OptsBuilder {
    let pool_opts = PoolOpts::default().with_constraints(
        PoolConstraints::new(0, DEFAULT_DQ_POOL_MAX_CONNS).expect("valid pool bounds"),
    );
    // `setup` (not `init`) because a pool reset re-runs only `setup`; every pooled connection
    // therefore stays on UTC without a per-query `SET`.
    let mut builder = OptsBuilder::default()
        .pool_opts(pool_opts)
        .setup(vec!["SET time_zone = '+00:00'"])
        .ip_or_hostname(host.into())
        .tcp_port(port)
        .user(Some(user.into()))
        .prefer_socket(false);
    if let Some(pw) = password.filter(|p| !p.is_empty()) {
        builder = builder.pass(Some(pw));
    }
    builder
}

fn backend_err(e: impl std::fmt::Display) -> Error {
    Error::Backend(e.to_string())
}

pub(crate) fn mysql_val_to_string(v: MySqlValue) -> String {
    match v {
        MySqlValue::NULL => "N".to_string(),
        MySqlValue::Bytes(b) => String::from_utf8_lossy(&b).into_owned(),
        MySqlValue::Int(i) => i.to_string(),
        MySqlValue::UInt(u) => u.to_string(),
        MySqlValue::Float(f) => f.to_string(),
        MySqlValue::Double(d) => d.to_string(),
        MySqlValue::Date(y, m, d, hh, mm, ss, us) => {
            if us > 0 {
                format!("{y:04}-{m:02}-{d:02} {hh:02}:{mm:02}:{ss:02}.{us:06}")
            } else {
                format!("{y:04}-{m:02}-{d:02} {hh:02}:{mm:02}:{ss:02}")
            }
        }
        MySqlValue::Time(neg, days, h, m, s, us) => {
            let sign = if neg { "-" } else { "" };
            let total_h = days * 24 + u32::from(h);
            format!("{sign}{total_h:02}:{m:02}:{s:02}.{us:06}")
        }
    }
}

/// Async Apache Doris query client for DQ checks.
#[derive(Clone)]
pub struct DorisDqClient {
    pool: Pool,
}

impl DorisDqClient {
    pub fn new(pool: Pool) -> Self {
        Self { pool }
    }

    pub fn from_opts(opts: OptsBuilder) -> Self {
        Self {
            pool: Pool::new(opts),
        }
    }

    async fn utc_conn(&self) -> Result<Conn> {
        // `time_zone` is set once per physical connection by `doris_pool_opts` (`setup`).
        self.pool.get_conn().await.map_err(backend_err)
    }

    /// Count live rows (`__is_deleted = 0`) in Doris raw.
    pub async fn raw_count(&self, spec: &TableDqSpec) -> Result<u64> {
        let sql = doris_raw_count_sql(spec)?;
        let mut conn = self.utc_conn().await?;
        let cnt: Option<u64> = conn.query_first(sql).await.map_err(backend_err)?;
        Ok(cnt.unwrap_or(0))
    }

    /// Query `MAX(serial_id)` from Doris raw using [`TableDqSpec::meta_columns`].
    pub async fn raw_max_serial(&self, spec: &TableDqSpec) -> Result<Option<i64>> {
        let sql = doris_max_serial_sql(
            &spec.doris_raw_db,
            &spec.doris_raw_table,
            &spec.meta_columns,
        )?;
        let mut conn = self.utc_conn().await?;
        let row: Option<(Option<i64>,)> = conn.query_first(sql).await.map_err(backend_err)?;
        Ok(row.and_then(|(v,)| v))
    }

    /// Query `MAX(serial_id)` from Doris log using [`TableDqSpec::meta_columns`].
    pub async fn log_max_serial(&self, spec: &TableDqSpec) -> Result<Option<i64>> {
        let (Some(db), Some(tbl)) = (
            spec.doris_log_db.as_deref(),
            spec.doris_log_table.as_deref(),
        ) else {
            return Ok(None);
        };
        let sql = doris_max_serial_sql(db, tbl, &spec.meta_columns)?;
        let mut conn = self.utc_conn().await?;
        let row: Option<(Option<i64>,)> = conn.query_first(sql).await.map_err(backend_err)?;
        Ok(row.and_then(|(v,)| v))
    }

    /// Compute per-segment `(row_count, hash_sum)` fingerprints in Doris raw (`__is_deleted = 0`).
    pub async fn segment_fingerprints(
        &self,
        spec: &TableDqSpec,
        plan: &SegmentPlan,
    ) -> Result<Vec<SegmentFingerprint>> {
        let sql = doris_segment_fingerprints_sql(spec, plan)?;
        let mut conn = self.utc_conn().await?;
        let rows: Vec<(i64, u64, String)> = conn.query(sql).await.map_err(backend_err)?;
        let mut out = Vec::with_capacity(rows.len());
        for (seg_id, row_count, hash_str) in rows {
            let segment_id = usize::try_from(seg_id)
                .map_err(|_| Error::Backend(format!("negative segment_id {seg_id}")))?;
            let hash_sum: u128 = hash_str
                .trim()
                .parse()
                .map_err(|e| Error::Backend(format!("invalid Doris hash_sum '{hash_str}': {e}")))?;
            out.push(SegmentFingerprint {
                segment_id,
                row_count,
                hash_sum,
            });
        }
        Ok(out)
    }

    /// Fetch canonicalized rows for one mismatched segment from Doris raw (`__is_deleted = 0`).
    pub async fn fetch_segment_rows(
        &self,
        spec: &TableDqSpec,
        plan: &SegmentPlan,
        segment_id: usize,
    ) -> Result<Vec<CanonicalRow>> {
        let sql = doris_fetch_segment_sql(spec, plan, segment_id)?;
        let uk_len = spec.uk_columns.len();
        let total_cols = uk_len + spec.value_columns.len();
        let mut conn = self.utc_conn().await?;
        let raw_rows: Vec<Row> = conn.query(sql).await.map_err(backend_err)?;
        let mut out = Vec::with_capacity(raw_rows.len());
        for row in raw_rows {
            let vals = row.unwrap();
            if vals.len() < total_cols {
                return Err(Error::Backend(format!(
                    "expected {total_cols} columns from Doris segment fetch, got {}",
                    vals.len()
                )));
            }
            let mut fields: Vec<String> = vals.into_iter().map(mysql_val_to_string).collect();
            let values = fields.split_off(uk_len);
            out.push(CanonicalRow { uk: fields, values });
        }
        Ok(out)
    }

    /// Compute bucketed `COUNT(DISTINCT CONCAT(__serial_id, '|', __op))` from Doris log.
    pub async fn log_cdc_buckets(
        &self,
        spec: &TableDqSpec,
        from_serial: i64,
        to_serial: i64,
    ) -> Result<Vec<CdcBucketCount>> {
        let (Some(db), Some(tbl)) = (
            spec.doris_log_db.as_deref(),
            spec.doris_log_table.as_deref(),
        ) else {
            return Err(Error::InvalidInput(format!(
                "doris_log_db/doris_log_table not configured for '{}'",
                spec.table_name
            )));
        };
        let sql = doris_log_buckets_sql(
            db,
            tbl,
            spec.cdc_bucket_size,
            from_serial,
            to_serial,
            &spec.meta_columns,
        )?;
        let mut conn = self.utc_conn().await?;
        let rows: Vec<(i64, String, u64)> = conn.query(sql).await.map_err(backend_err)?;
        Ok(rows
            .into_iter()
            .map(|(bucket_id, op_type, distinct_count)| CdcBucketCount {
                bucket_id,
                op_type: op_type.trim().to_string(),
                distinct_count,
            })
            .collect())
    }

    /// Compute per-minute `COUNT(DISTINCT cdc_rowid)` from the Doris log table in native
    /// coordinates, reusing [`dse_reconcile::DorisTimeLogSide`] and its `DorisTimeSqlSpec`.
    pub async fn log_time_cdc_buckets(
        &self,
        binding: &TimeReconcileBinding,
        range: TimeRange,
        bucket_secs: u64,
    ) -> Result<Vec<TimeBucketCount>> {
        let side = DorisTimeLogSide::new(self.pool.clone(), binding)?;
        side.bucket_counts(range, bucket_secs).await
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn doris_pool_opts_sets_bounded_pool_constraints() {
        let opts = mysql_async::Opts::from(doris_pool_opts("127.0.0.1", 9030, "root", None));
        assert_eq!(
            opts.pool_opts().constraints().max(),
            DEFAULT_DQ_POOL_MAX_CONNS
        );
        assert_eq!(opts.setup(), ["SET time_zone = '+00:00'"]);
    }
}
