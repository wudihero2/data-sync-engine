//! Oracle DQ query executor reusing [`dse_source_oracle`]'s connection configuration,
//! session initialization, and NTILE sampling SQL helpers.

use crate::diff::CanonicalRow;
use crate::normalize::DqColumnType;
use crate::sqlgen::{
    MAX_ORACLE_SEGMENTS, SegmentPlan, oracle_cdc_buckets_sql, oracle_count_sql,
    oracle_fetch_segment_sql, oracle_fqn, oracle_pending_cdc_count_sql,
    oracle_pending_cdc_keys_sql, oracle_segment_fingerprints_sql,
};
use crate::types::{CdcBucketCount, SegmentFingerprint, TableDqSpec};
use dse_core::traits::SecretProvider;
use dse_core::{Error, Result};
use dse_source_oracle::config::quote_ident as quote_oracle_ident;
use dse_source_oracle::sql::build_sample_block_ntile_sql;
use dse_source_oracle::{OracleConfig, OracleConnector};
use oracle::sql_type::ToSql;
use std::collections::HashSet;
use std::sync::Arc;

/// Per-call Oracle timeout for DQ queries (full-table fingerprints can be slow, not unbounded).
const DQ_CALL_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(300);
/// Rows per fetch round trip for DQ drill-down (rows are wide canonical strings).
const DQ_FETCH_ARRAY_SIZE: u32 = 500;

fn ora_err(e: impl std::fmt::Display) -> Error {
    Error::Backend(format!("oracle dq error: {e}"))
}

/// Async Oracle DQ query client backed by `dse_source_oracle::OracleConnector`
/// (executes ODPI-C calls on Tokio's blocking thread pool).
#[derive(Clone)]
pub struct OracleDqClient {
    connector: Arc<OracleConnector>,
}

impl OracleDqClient {
    pub fn new(config: OracleConfig, secrets: Arc<dyn SecretProvider>) -> Result<Self> {
        Ok(Self {
            connector: Arc::new(OracleConnector::new(config, secrets)?.with_pool(1)?),
        })
    }

    pub fn from_connector(connector: Arc<OracleConnector>) -> Self {
        Self { connector }
    }

    async fn run_blocking<F, T>(&self, f: F) -> Result<T>
    where
        F: FnOnce(&dse_source_oracle::OracleConn<'_>) -> Result<T> + Send + 'static,
        T: Send + 'static,
    {
        self.connector
            .checkout()
            .await?
            .spawn(move |conn| {
                // A stuck DQ query must not pin a pooled session forever.
                conn.set_call_timeout(Some(DQ_CALL_TIMEOUT))
                    .map_err(ora_err)?;
                let out = f(conn);
                let _ = conn.set_call_timeout(None);
                out
            })
            .await
            .map_err(|e| Error::Backend(format!("oracle dq blocking task failed: {e}")))?
    }

    /// Count rows in the Oracle source table (`COUNT(*)`).
    pub async fn source_count(&self, spec: &TableDqSpec) -> Result<u64> {
        let sql = oracle_count_sql(spec)?;
        self.run_blocking(move |conn| {
            let cnt: i64 = conn.query_row_as(&sql, &[]).map_err(ora_err)?;
            u64::try_from(cnt).map_err(|_| Error::Backend(format!("negative count {cnt}")))
        })
        .await
    }

    /// Query `MIN(SERIAL_ID)` and `MAX(SERIAL_ID)` from the Oracle CDC table.
    pub async fn cdc_serial_bounds(
        &self,
        spec: &TableDqSpec,
    ) -> Result<(Option<i64>, Option<i64>)> {
        let Some(cdc_table) = spec.oracle_cdc_table.as_deref() else {
            return Ok((None, None));
        };
        let fqn = oracle_fqn(&spec.oracle_owner, cdc_table)?;
        let sql = format!("SELECT MIN(\"SERIAL_ID\"), MAX(\"SERIAL_ID\") FROM {fqn}");
        self.run_blocking(move |conn| {
            let (min_id, max_id): (Option<i64>, Option<i64>) =
                conn.query_row_as(&sql, &[]).map_err(ora_err)?;
            Ok((min_id, max_id))
        })
        .await
    }

    /// Count unapplied CDC rows (`SERIAL_ID > applied_hw` or in `open_holes`) for count lag checks.
    pub async fn pending_cdc_event_count(
        &self,
        spec: &TableDqSpec,
        applied_hw: Option<i64>,
        open_holes: &[i64],
    ) -> Result<u64> {
        let Some(cdc_table) = spec.oracle_cdc_table.as_deref() else {
            return Ok(0);
        };
        let queries =
            oracle_pending_cdc_count_sql(&spec.oracle_owner, cdc_table, applied_hw, open_holes)?;
        if queries.is_empty() {
            return Ok(0);
        }
        self.run_blocking(move |conn| {
            queries.into_iter().try_fold(0u64, |total, (sql, values)| {
                let binds = bind_refs(&values);
                let cnt: u64 = conn.query_row_as(&sql, &binds).map_err(ora_err)?;
                total.checked_add(cnt).ok_or(Error::Overflow)
            })
        })
        .await
    }

    /// Fetch distinct canonical UK tuples touched in the unapplied CDC range for lag classification.
    pub async fn pending_cdc_keys(
        &self,
        spec: &TableDqSpec,
        applied_hw: Option<i64>,
        open_holes: &[i64],
    ) -> Result<HashSet<Vec<String>>> {
        let queries = oracle_pending_cdc_keys_sql(spec, applied_hw, open_holes)?;
        if queries.is_empty() {
            return Ok(HashSet::new());
        }
        let uk_len = spec.uk_columns.len();
        self.run_blocking(move |conn| {
            let mut keys = HashSet::new();
            for (sql, values) in queries {
                let rows = conn.query(&sql, &bind_refs(&values)).map_err(ora_err)?;
                for row_res in rows {
                    let row = row_res.map_err(ora_err)?;
                    let key = (0..uk_len)
                        .map(|idx| row.get(idx).map_err(ora_err))
                        .collect::<Result<_>>()?;
                    keys.insert(key);
                }
            }
            Ok(keys)
        })
        .await
    }

    /// Build a [`SegmentPlan`] over the UK space:
    /// - For a single integer UK column, samples boundary values via `dse_source_oracle`'s
    ///   `build_sample_block_ntile_sql` (falling back to exact NTILE on small tables) and feeds
    ///   them into `dse_core::chunking::from_samples` for gapless half-open numeric segments.
    /// - For composite or non-integer UKs, splits the 32-bit MD5 key hash space uniformly via
    ///   `dse_core::chunking::from_samples`.
    pub async fn plan_segments(&self, spec: &TableDqSpec) -> Result<SegmentPlan> {
        let num_segments = spec.segment_count.clamp(1, MAX_ORACLE_SEGMENTS);
        if num_segments == 1 {
            return SegmentPlan::hash_buckets(1);
        }

        if spec.uk_columns.len() == 1 && spec.uk_columns[0].col_type == DqColumnType::Integer {
            let col_name = spec.uk_columns[0].name.clone();
            let owner = spec.oracle_owner.clone();
            let table = spec.oracle_table.clone();

            // Reuse dse-source-oracle's SAMPLE BLOCK NTILE SQL for large tables, and fall back
            // to direct NTILE on small tables where SAMPLE BLOCK returns fewer than 2 rows.
            let sample_sql = build_sample_block_ntile_sql(
                &owner,
                &table,
                None,
                &quote_oracle_ident(&col_name)?,
                10.0,
                7,
                num_segments,
            )?;
            let exact_sql = format!(
                "SELECT MAX(v) FROM (\
                   SELECT {col} AS v, NTILE(:1) OVER (ORDER BY {col}) AS b \
                   FROM {fqn} WHERE {col} IS NOT NULL\
                 ) WHERE b < :2 GROUP BY b ORDER BY b",
                col = quote_oracle_ident(&col_name)?,
                fqn = oracle_fqn(&owner, &table)?,
            );

            let bounds = self
                .run_blocking(move |conn| {
                    let mut sampled: Vec<i64> = Vec::new();
                    if let Ok(rows) = conn.query(&sample_sql, &[&num_segments]) {
                        for r in rows.flatten() {
                            if let Ok(Some(v)) = r.get::<usize, Option<i64>>(0) {
                                sampled.push(v);
                            }
                        }
                    }
                    sampled.sort_unstable();
                    sampled.dedup();
                    if sampled.len() > 1 {
                        // The first bucket's minimum is not an internal split boundary.
                        sampled.remove(0);
                        return Ok(sampled);
                    }
                    let mut exact: Vec<i64> = Vec::new();
                    let rows = conn
                        .query(&exact_sql, &[&num_segments, &num_segments])
                        .map_err(ora_err)?;
                    for r in rows {
                        let row = r.map_err(ora_err)?;
                        if let Some(v) = row.get::<usize, Option<i64>>(0).map_err(ora_err)? {
                            exact.push(v);
                        }
                    }
                    exact.sort_unstable();
                    exact.dedup();
                    Ok(exact)
                })
                .await?;

            if !bounds.is_empty() {
                return SegmentPlan::numeric_from_samples(col_name, &bounds);
            }
        }

        SegmentPlan::hash_buckets(num_segments)
    }

    /// Compute per-segment `(row_count, hash_sum)` fingerprints in Oracle.
    pub async fn segment_fingerprints(
        &self,
        spec: &TableDqSpec,
        plan: &SegmentPlan,
    ) -> Result<Vec<SegmentFingerprint>> {
        let (sql, values) = oracle_segment_fingerprints_sql(spec, plan)?;
        self.run_blocking(move |conn| {
            let mut stmt = conn
                .statement(&sql)
                .fetch_array_size(DQ_FETCH_ARRAY_SIZE)
                .prefetch_rows(DQ_FETCH_ARRAY_SIZE)
                .build()
                .map_err(ora_err)?;
            let rows = stmt.query(&bind_refs(&values)).map_err(ora_err)?;
            let mut out = Vec::new();
            for row_res in rows {
                let row = row_res.map_err(ora_err)?;
                let seg_id: i64 = row.get(0).map_err(ora_err)?;
                let row_count: i64 = row.get(1).map_err(ora_err)?;
                let hash_str: String = row.get(2).map_err(ora_err)?;
                let segment_id = usize::try_from(seg_id)
                    .map_err(|_| Error::Backend(format!("negative segment_id {seg_id}")))?;
                let hash_sum: u128 = hash_str.trim().parse().map_err(|e| {
                    Error::Backend(format!("invalid Oracle hash_sum '{hash_str}': {e}"))
                })?;
                out.push(SegmentFingerprint {
                    segment_id,
                    row_count: row_count.max(0) as u64,
                    hash_sum,
                });
            }
            Ok(out)
        })
        .await
    }

    /// Fetch canonicalized rows for one mismatched segment from Oracle.
    pub async fn fetch_segment_rows(
        &self,
        spec: &TableDqSpec,
        plan: &SegmentPlan,
        segment_id: usize,
    ) -> Result<Vec<CanonicalRow>> {
        let (sql, values) = oracle_fetch_segment_sql(spec, plan, segment_id)?;
        let uk_len = spec.uk_columns.len();
        let total_cols = uk_len + spec.value_columns.len();
        self.run_blocking(move |conn| {
            let mut stmt = conn
                .statement(&sql)
                .fetch_array_size(DQ_FETCH_ARRAY_SIZE)
                .prefetch_rows(DQ_FETCH_ARRAY_SIZE)
                .build()
                .map_err(ora_err)?;
            let rows = stmt.query(&bind_refs(&values)).map_err(ora_err)?;
            let mut out = Vec::new();
            for row_res in rows {
                let row = row_res.map_err(ora_err)?;
                let mut fields = Vec::with_capacity(total_cols);
                for idx in 0..total_cols {
                    let v: Option<String> = row.get(idx).map_err(ora_err)?;
                    fields.push(v.unwrap_or_else(|| "N".to_string()));
                }
                let values = fields.split_off(uk_len);
                out.push(CanonicalRow { uk: fields, values });
            }
            Ok(out)
        })
        .await
    }

    /// Count distinct serials per bucket and operation from the Oracle CDC table.
    pub async fn cdc_buckets(
        &self,
        spec: &TableDqSpec,
        from_serial: i64,
        to_serial: i64,
    ) -> Result<Vec<CdcBucketCount>> {
        let Some(cdc_table) = spec.oracle_cdc_table.as_deref() else {
            return Err(Error::InvalidInput(format!(
                "oracle_cdc_table not configured for '{}'",
                spec.table_name
            )));
        };
        let (sql, values) = oracle_cdc_buckets_sql(
            &spec.oracle_owner,
            cdc_table,
            spec.cdc_bucket_size,
            from_serial,
            to_serial,
        )?;
        self.run_blocking(move |conn| {
            let mut stmt = conn
                .statement(&sql)
                .fetch_array_size(DQ_FETCH_ARRAY_SIZE)
                .prefetch_rows(DQ_FETCH_ARRAY_SIZE)
                .build()
                .map_err(ora_err)?;
            let rows = stmt.query(&bind_refs(&values)).map_err(ora_err)?;
            let mut out = Vec::new();
            for row_res in rows {
                let row = row_res.map_err(ora_err)?;
                let bucket_id: i64 = row.get(0).map_err(ora_err)?;
                let op_type: String = row.get(1).map_err(ora_err)?;
                let distinct_count: i64 = row.get(2).map_err(ora_err)?;
                out.push(CdcBucketCount {
                    bucket_id,
                    op_type: op_type.trim().to_string(),
                    distinct_count: distinct_count.max(0) as u64,
                });
            }
            Ok(out)
        })
        .await
    }
}

fn bind_refs(values: &[i64]) -> Vec<&dyn ToSql> {
    values.iter().map(|value| value as &dyn ToSql).collect()
}
