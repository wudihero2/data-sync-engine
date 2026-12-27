//! Oracle DQ query executor reusing [`dse_source_oracle`]'s connection configuration,
//! session initialization, and NTILE sampling SQL helpers.

use crate::diff::CanonicalRow;
use crate::normalize::DqColumnType;
use crate::sqlgen::{
    MAX_ORACLE_SEGMENTS, SegmentPlan, oracle_cdc_buckets_sql, oracle_count_sql,
    oracle_fetch_segment_sql, oracle_fqn, oracle_pending_cdc_count_sql,
    oracle_pending_cdc_key_probe_sql, oracle_segment_fingerprints_sql,
};
use crate::types::{CdcBucketCount, SegmentFingerprint, TableDqSpec};
use dse_core::traits::SecretProvider;
use dse_core::{Error, Result};
use dse_reconcile::{TimeBucketCount, TimeRange, TimeReconcileBinding};
use dse_source_oracle::binds::{NTextBind, TextBind};
use dse_source_oracle::config::quote_ident as quote_oracle_ident;
use dse_source_oracle::metadata::fetch_table_metadata;
use dse_source_oracle::planner::allow_unsampled_ntile_fallback;
use dse_source_oracle::sql::{build_sample_block_ntile_sql, build_time_cdc_bucket_count_query};
use dse_source_oracle::tz::oracle_timestamp_to_utc;
use dse_source_oracle::{DictResolver, OracleConfig, OracleConnector};
use oracle::sql_type::ToSql;
use std::collections::HashSet;
use std::sync::Arc;

/// Per-call Oracle timeout for DQ queries (full-table fingerprints can be slow, not unbounded).
const DQ_CALL_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(300);
/// Rows per fetch round trip for DQ drill-down (rows are wide canonical strings).
const DQ_FETCH_ARRAY_SIZE: u32 = 500;

pub(crate) fn ora_err(e: impl std::fmt::Display) -> Error {
    Error::Backend(format!("oracle dq error: {e}"))
}

pub(crate) async fn run_oracle_hash<T, F>(
    connector: &OracleConnector,
    mut execute_hash: impl FnMut(crate::sqlgen::OracleHash) -> F + Send,
) -> Result<T>
where
    F: Future<Output = Result<T>> + Send,
{
    use crate::sqlgen::OracleHash::*;
    let (normal, wide) = if connector.database_charset().await? == "AL32UTF8" {
        (Utf8, Utf8Wide)
    } else {
        (Legacy, LegacyWide)
    };
    match execute_hash(normal).await {
        Err(Error::Backend(text))
            if ["ORA-01489:", "ORA-01401:", "ORA-06502:", "ORA-22835:"]
                .iter()
                .any(|code| text.contains(code)) =>
        {
            execute_hash(wide).await
        }
        result => result,
    }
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
        candidates: Vec<Vec<String>>,
    ) -> Result<Option<HashSet<Vec<String>>>> {
        if candidates.is_empty() {
            return Ok(Some(HashSet::new()));
        }
        let queries = oracle_pending_cdc_key_probe_sql(spec, applied_hw, open_holes)?;
        if queries.is_empty() {
            return Ok(Some(HashSet::new()));
        }
        // A large hole set must not multiply even a bounded drill-down into
        // an arbitrarily large number of Oracle calls.
        const MAX_PENDING_KEY_PROBES: usize = 256;
        if candidates.len().saturating_mul(queries.len()) > MAX_PENDING_KEY_PROBES {
            return Ok(None);
        }
        let national: Vec<_> = spec
            .uk_columns
            .iter()
            .map(|column| matches!(column.col_type, DqColumnType::NationalString { .. }))
            .collect();
        let cancel = dse_core::CancelToken::current();
        self.run_blocking(move |conn| {
            let mut keys = HashSet::new();
            for key in candidates {
                if key.len() != national.len() {
                    return Err(Error::InvalidInput(
                        "pending CDC candidate has the wrong key width".into(),
                    ));
                }
                let ordinary_binds: Vec<_> = key.iter().map(|value| TextBind(value)).collect();
                let national_binds: Vec<_> = key.iter().map(|value| NTextBind(value)).collect();
                for (sql, serial_binds) in &queries {
                    cancel.check("DQ pending CDC key lookup")?;
                    let mut binds = bind_refs(serial_binds);
                    binds.extend(national.iter().enumerate().map(|(idx, is_national)| {
                        if *is_national {
                            &national_binds[idx] as &dyn ToSql
                        } else {
                            &ordinary_binds[idx] as &dyn ToSql
                        }
                    }));
                    let mut rows = conn.query(sql, &binds).map_err(ora_err)?;
                    if rows.next().transpose().map_err(ora_err)?.is_some() {
                        keys.insert(key);
                        break;
                    }
                }
            }
            Ok(Some(keys))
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
                    select_numeric_segment_bounds(
                        || {
                            let mut sampled: Vec<i64> = Vec::new();
                            let rows = conn.query(&sample_sql, &[&num_segments]).ok()?;
                            for r in rows.flatten() {
                                if let Ok(Some(v)) = r.get::<usize, Option<i64>>(0) {
                                    sampled.push(v);
                                }
                            }
                            Some(sampled)
                        },
                        || {
                            fetch_table_metadata(
                                conn,
                                &DictResolver::new(),
                                &owner,
                                &table,
                                chrono_tz::UTC,
                            )
                            .ok()
                            .and_then(|meta| {
                                (!meta.is_view).then_some(meta.stats.num_rows).flatten()
                            })
                        },
                        || {
                            let mut exact: Vec<i64> = Vec::new();
                            let rows = conn
                                .query(&exact_sql, &[&num_segments, &num_segments])
                                .map_err(ora_err)?;
                            for r in rows {
                                let row = r.map_err(ora_err)?;
                                if let Some(v) =
                                    row.get::<usize, Option<i64>>(0).map_err(ora_err)?
                                {
                                    exact.push(v);
                                }
                            }
                            Ok(exact)
                        },
                    )
                })
                .await?;

            return plan_numeric_segments_or_hash(col_name, &bounds, num_segments);
        }

        SegmentPlan::hash_buckets(num_segments)
    }

    /// Compute per-segment `(row_count, hash_sum)` fingerprints in Oracle.
    pub async fn segment_fingerprints(
        &self,
        spec: &TableDqSpec,
        plan: &SegmentPlan,
    ) -> Result<Vec<SegmentFingerprint>> {
        run_oracle_hash(&self.connector, |mode| async move {
            let (sql, values) = oracle_segment_fingerprints_sql(spec, plan, mode)?;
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
        run_oracle_hash(&self.connector, |mode| async move {
            let (sql, values) = oracle_fetch_segment_sql(spec, plan, segment_id, mode)?;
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

    /// Query `(MIN(created_at), MAX(created_at))` from the Oracle CDC queue table in the
    /// column's native coordinate space (UTC microseconds for zoned columns, source-local
    /// wall-clock microseconds for TZ-naive `TIMESTAMP`/`DATE`), matching `dse-reconcile`.
    pub async fn cdc_time_bounds(
        &self,
        binding: &TimeReconcileBinding,
    ) -> Result<(Option<i64>, Option<i64>)> {
        let fqn = oracle_fqn(&binding.oracle_owner, &binding.oracle_cdc_table)?;
        let col = quote_oracle_ident(&binding.oracle_created_at_col)?;
        let sql = if binding.oracle_created_at_type.has_explicit_tz() {
            format!("SELECT MIN(SYS_EXTRACT_UTC({col})), MAX(SYS_EXTRACT_UTC({col})) FROM {fqn}")
        } else {
            format!("SELECT MIN({col}), MAX({col}) FROM {fqn}")
        };
        self.run_blocking(move |conn| {
            let (min_ts, max_ts): (
                Option<oracle::sql_type::Timestamp>,
                Option<oracle::sql_type::Timestamp>,
            ) = conn.query_row_as(&sql, &[]).map_err(ora_err)?;
            let to_us = |opt: Option<oracle::sql_type::Timestamp>| -> Result<Option<i64>> {
                opt.map(|ts| {
                    oracle_timestamp_to_utc(&ts, false, chrono_tz::UTC)
                        .map(|(dt, _)| dt.timestamp_micros())
                })
                .transpose()
            };
            Ok((to_us(min_ts)?, to_us(max_ts)?))
        })
        .await
    }

    /// Count rows per minute bucket in native coordinates from the Oracle CDC queue table,
    /// reusing [`dse_source_oracle::sql::build_time_cdc_bucket_count_query`] (same SQL shape
    /// and bind variables as `dse_reconcile::OracleTimeCdcSide`).
    pub async fn time_cdc_bucket_counts(
        &self,
        binding: &TimeReconcileBinding,
        range: TimeRange,
        bucket_secs: u64,
    ) -> Result<Vec<TimeBucketCount>> {
        if range.is_empty() {
            return Ok(Vec::new());
        }
        let sql = build_time_cdc_bucket_count_query(
            &binding.oracle_owner,
            &binding.oracle_cdc_table,
            &binding.oracle_created_at_col,
            &binding.oracle_created_at_type,
            bucket_secs,
        )?;
        let lo = chrono::DateTime::<chrono::Utc>::from_timestamp_micros(range.lo_micros)
            .map(|dt| dt.naive_utc())
            .ok_or_else(|| {
                Error::InvalidInput(format!(
                    "timestamp micros out of range: {}",
                    range.lo_micros
                ))
            })?;
        let hi = chrono::DateTime::<chrono::Utc>::from_timestamp_micros(range.hi_micros)
            .map(|dt| dt.naive_utc())
            .ok_or_else(|| {
                Error::InvalidInput(format!(
                    "timestamp micros out of range: {}",
                    range.hi_micros
                ))
            })?;
        self.run_blocking(move |conn| {
            let mut stmt = conn
                .statement(&sql)
                .fetch_array_size(DQ_FETCH_ARRAY_SIZE)
                .prefetch_rows(DQ_FETCH_ARRAY_SIZE)
                .build()
                .map_err(ora_err)?;
            let rows = stmt.query(&[&lo, &hi]).map_err(ora_err)?;
            let mut out = Vec::new();
            for row_res in rows {
                let row = row_res.map_err(ora_err)?;
                let ts: oracle::sql_type::Timestamp = row.get(0).map_err(ora_err)?;
                let cnt: i64 = row.get(1).map_err(ora_err)?;
                let native = oracle_timestamp_to_utc(&ts, false, chrono_tz::UTC)?.0;
                out.push(TimeBucketCount {
                    bucket_key_micros: native.timestamp_micros(),
                    count: u64::try_from(cnt).map_err(|_| Error::Overflow)?,
                    rowid_digest: 0,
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

/// Resolve numeric UK segment cut points from `SAMPLE BLOCK` output, allowing an
/// un-sampled exact `NTILE` fallback only when `estimated_rows()` affirmatively proves
/// the table is within `MAX_UNSAMPLED_NTILE_ROWS`. When the row count is unknown (`None`,
/// e.g. views or unanalyzed tables) or exceeds the threshold, returns an empty `Vec` so
/// DQ stays on hash segmentation instead of running an unrestricted full-table sort.
pub(crate) fn select_numeric_segment_bounds<FSample, FEst, FExact>(
    sample_bounds: FSample,
    estimated_rows: FEst,
    exact_bounds: FExact,
) -> Result<Vec<i64>>
where
    FSample: FnOnce() -> Option<Vec<i64>>,
    FEst: FnOnce() -> Option<u64>,
    FExact: FnOnce() -> Result<Vec<i64>>,
{
    if let Some(mut sampled) = sample_bounds() {
        sampled.sort_unstable();
        sampled.dedup();
        if sampled.len() > 1 {
            // The first bucket's minimum is not an internal split boundary.
            sampled.remove(0);
            return Ok(sampled);
        }
    }
    if !allow_unsampled_ntile_fallback(estimated_rows()) {
        return Ok(Vec::new());
    }
    let mut exact = exact_bounds()?;
    exact.sort_unstable();
    exact.dedup();
    Ok(exact)
}

pub(crate) fn plan_numeric_segments_or_hash(
    col_name: String,
    bounds: &[i64],
    num_segments: usize,
) -> Result<SegmentPlan> {
    if !bounds.is_empty() {
        SegmentPlan::numeric_from_samples(col_name, bounds)
    } else {
        SegmentPlan::hash_buckets(num_segments)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use dse_source_oracle::planner::MAX_UNSAMPLED_NTILE_ROWS;
    use std::cell::Cell;

    #[test]
    fn dq_unknown_or_large_row_count_never_runs_exact_ntile_and_uses_hash_plan() {
        // Audit #1 H4: when SAMPLE BLOCK fails (or is sparse) and estimated_rows is None
        // (unknown) or above MAX_UNSAMPLED_NTILE_ROWS, DQ must NOT run exact NTILE and
        // must stay on hash segmentation.
        for est in [None, Some(MAX_UNSAMPLED_NTILE_ROWS + 1)] {
            let exact_called = Cell::new(false);
            let bounds = select_numeric_segment_bounds(
                || None,
                || est,
                || {
                    exact_called.set(true);
                    Ok(vec![10, 20, 30])
                },
            )
            .unwrap();
            assert!(
                !exact_called.get(),
                "exact NTILE must not run for estimated_rows={est:?}"
            );
            assert!(bounds.is_empty());

            let plan = plan_numeric_segments_or_hash("ID".into(), &bounds, 8).unwrap();
            assert!(
                matches!(plan, SegmentPlan::HashBuckets { .. }),
                "expected hash fallback for estimated_rows={est:?}, got {plan:?}"
            );
        }

        // Sparse sample with unknown row count also refuses exact NTILE.
        let exact_called = Cell::new(false);
        let bounds = select_numeric_segment_bounds(
            || Some(vec![42]),
            || None,
            || {
                exact_called.set(true);
                Ok(vec![42])
            },
        )
        .unwrap();
        assert!(!exact_called.get());
        assert!(bounds.is_empty());
    }

    #[test]
    fn dq_small_known_table_allows_exact_ntile_and_good_sample_skips_stats() {
        // Affirmatively small table may use exact NTILE when sample is sparse.
        let exact_called = Cell::new(false);
        let bounds = select_numeric_segment_bounds(
            || Some(vec![1]),
            || Some(500),
            || {
                exact_called.set(true);
                Ok(vec![10, 20])
            },
        )
        .unwrap();
        assert!(exact_called.get());
        assert_eq!(bounds, vec![10, 20]);
        let plan = plan_numeric_segments_or_hash("ID".into(), &bounds, 4).unwrap();
        assert!(matches!(plan, SegmentPlan::NumericRange { .. }));

        // Good sample skips both stats lookup and exact NTILE.
        let stats_called = Cell::new(false);
        let exact_called = Cell::new(false);
        let bounds = select_numeric_segment_bounds(
            || Some(vec![1, 100, 200]),
            || {
                stats_called.set(true);
                None
            },
            || {
                exact_called.set(true);
                Ok(vec![999])
            },
        )
        .unwrap();
        assert!(!stats_called.get());
        assert!(!exact_called.get());
        assert_eq!(bounds, vec![100, 200]);
    }
}
