//! Oracle readers producing Arrow `RecordBatch`es:
//! - Snapshot range reader (ROWID / Index / NULL)
//! - CDC reader (`SERIAL_ID > hw` + hole re-poll, never splitting a `SERIAL_ID` across batches)
//! - Batch incremental reader (`col > W - overlap AND col <= now - safety`)
//! - Binary search for first `SERIAL_ID` with `CDC_CREATED_AT >= target_utc`
//! - Grouped `UNION ALL` change-probe reader
//! - `dse_core::traits::Source` streaming implementation

use crate::arrow_conv::{RecordBatchBuilder, slice_record_batch};
use crate::binds::RowidBind;
use crate::config::{OracleConnector, validate_ident};
use crate::dict::DictResolver;
use crate::metadata::{TableMeta, fetch_table_metadata};
use crate::schema::{CdcColumnNames, CdcTimeColumnNames, SourceSchema, SourceSchemaOptions};
use crate::session::{
    MetaCache, TABLE_META_TTL, TableMetaCache, effective_fetch_array_size, is_stale_schema_error,
    table_meta_key,
};
use crate::sql::{
    BindValue, ChangeProbeTarget, TimeChangeProbeTarget, build_cdc_exact_serial_query,
    build_cdc_holes_queries, build_cdc_serial_range_query, build_cdc_tail_query,
    build_change_probe_queries, build_current_scn_query, build_incremental_number_query,
    build_incremental_query, build_serial_minmax_query, build_serial_probe_query,
    build_snapshot_query, build_time_cdc_bucket_count_query, build_time_cdc_change_probe_queries,
    build_time_cdc_fetch_by_rowid_queries, build_time_cdc_probe_query,
    build_time_cdc_range_estimate_query, build_time_cdc_range_query,
    build_time_cdc_rowid_list_query,
};
use crate::types::OracleColumnType;
use crate::tz::{DstAmbiguityWarning, incremental_time_binds, oracle_timestamp_to_utc};
use arrow::record_batch::RecordBatch;
use async_trait::async_trait;
use chrono::{DateTime, Duration as ChronoDuration, Utc};
use dse_core::cdc_holes::{QueryPlan, Tracker, batch_ends};
use dse_core::meta_columns::MetaColumn;
use dse_core::traits::{Source, SourceCapabilities};
use dse_core::{Error, Result, Split, SplitPayload};
use oracle::sql_type::{OracleType, ToSql};
use std::collections::{BTreeMap, HashSet};
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::mpsc;

/// One Arrow `RecordBatch` of CDC rows (schema [`SourceSchema::cdc_arrow_schema`])
/// paired with its serial ids and any DST warnings. A serial id is never split
/// across two `CdcBatch`es.
#[derive(Debug, Clone)]
pub struct CdcBatch {
    pub batch: RecordBatch,
    pub serial_ids: Vec<u64>,
    pub dst_warnings: Vec<DstAmbiguityWarning>,
}

/// One Arrow `RecordBatch` of time-mode CDC rows (schema [`SourceSchema::time_cdc_arrow_schema`])
/// paired with any DST ambiguity warnings.
#[derive(Debug, Clone)]
pub struct TimeCdcBatch {
    pub batch: RecordBatch,
    pub dst_warnings: Vec<DstAmbiguityWarning>,
}

/// Result of an index-only ROWID list query over `(lo_utc_micros, hi_utc_micros]`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TimeCdcRowIdPage {
    pub rowids: Vec<String>,
    /// True when Oracle held more than `limit` rows in the window.
    pub truncated: bool,
}

/// High-level Oracle client holding connector configuration and per-source dictionary cache.
#[derive(Clone)]
pub struct OracleClient {
    connector: OracleConnector,
    resolver: Arc<DictResolver>,
    meta_cache: Arc<TableMetaCache>,
}

impl OracleClient {
    pub fn new(connector: OracleConnector) -> Self {
        Self {
            connector,
            resolver: Arc::new(DictResolver::new()),
            meta_cache: Arc::new(MetaCache::new(TABLE_META_TTL)),
        }
    }

    /// Override the `TableMeta` cache TTL (tests, or `0` to disable caching).
    #[must_use]
    pub fn with_meta_ttl(mut self, ttl: Duration) -> Self {
        self.meta_cache = Arc::new(MetaCache::new(ttl));
        self
    }

    /// Drop the cached metadata of one table (call after DDL / schema drift).
    pub fn invalidate_table_metadata(&self, owner: &str, table: &str) {
        self.meta_cache.invalidate(&table_meta_key(owner, table));
    }

    /// If `r` failed with `ORA-00904`/`00942`/`01007` (the table changed under
    /// cached metadata), drop the cache entries of `tables` so the next planning
    /// call re-reads the dictionary. The error itself is returned unchanged.
    fn invalidate_on_schema_error<T>(
        &self,
        tables: &[(String, String)],
        r: Result<T>,
    ) -> Result<T> {
        if let Err(e) = &r
            && is_stale_schema_error(&e.to_string())
        {
            for (o, t) in tables {
                self.invalidate_table_metadata(o, t);
            }
        }
        r
    }

    /// Drop all cached table metadata.
    pub fn invalidate_all_table_metadata(&self) {
        self.meta_cache.invalidate_all();
    }

    pub fn connector(&self) -> &OracleConnector {
        &self.connector
    }

    /// Dictionary level and `LAST_ANALYZED` of the tables held in the caches. Reads memory only:
    /// no Oracle statement is issued.
    pub fn health_snapshot(&self, worker_id: &str) -> dse_core::SourceHealth {
        let level = |l: crate::DictLevel| l.prefix().trim_end_matches('_').to_string();
        dse_core::SourceHealth {
            published_at: chrono::Utc::now(),
            worker_id: worker_id.to_string(),
            dict_level: self.resolver.summary_level().map(level),
            dict_views: self
                .resolver
                .cached_levels()
                .into_iter()
                .map(|(v, l)| (format!("{v:?}"), level(l)))
                .collect(),
            tables: self
                .meta_cache
                .peek_all()
                .into_iter()
                .map(|m| dse_core::TableAnalyzed {
                    owner: m.owner,
                    table: m.table_name,
                    last_analyzed: m.stats.last_analyzed,
                    num_rows: m.stats.num_rows,
                })
                .collect(),
        }
        .bound()
    }

    pub fn dict_resolver(&self) -> &Arc<DictResolver> {
        &self.resolver
    }

    /// Introspect table metadata (columns, PK/UK, indexes, partitions, stats, IOT).
    /// Cached for 15 minutes per table and single-flight: concurrent callers
    /// share one dictionary fetch. For hot, non-schema-defining paths only
    /// (snapshot planning, bench). Schema-defining paths (`source_schema`,
    /// bootstrap) must use [`Self::table_metadata_fresh`].
    pub async fn table_metadata(&self, owner: &str, table: &str) -> Result<TableMeta> {
        self.cached_meta(owner, table, |o, t| {
            self.fetch_table_metadata_uncached(o, t)
        })
        .await
    }

    /// Bypass the cache, fetch from the dictionary and refresh the cache entry.
    pub async fn table_metadata_fresh(&self, owner: &str, table: &str) -> Result<TableMeta> {
        self.fresh_meta(owner, table, |o, t| {
            self.fetch_table_metadata_uncached(o, t)
        })
        .await
    }

    async fn cached_meta<F, Fut>(&self, owner: &str, table: &str, fetch: F) -> Result<TableMeta>
    where
        F: FnOnce(String, String) -> Fut,
        Fut: std::future::Future<Output = Result<TableMeta>>,
    {
        let key = table_meta_key(owner, table);
        let (o, t) = (owner.to_string(), table.to_string());
        self.meta_cache.get_or_fetch(&key, || fetch(o, t)).await
    }

    async fn fresh_meta<F, Fut>(&self, owner: &str, table: &str, fetch: F) -> Result<TableMeta>
    where
        F: FnOnce(String, String) -> Fut,
        Fut: std::future::Future<Output = Result<TableMeta>>,
    {
        let key = table_meta_key(owner, table);
        let (o, t) = (owner.to_string(), table.to_string());
        self.meta_cache.refresh(&key, || fetch(o, t)).await
    }

    async fn fetch_table_metadata_uncached(
        &self,
        owner: String,
        table: String,
    ) -> Result<TableMeta> {
        let conn = self.connector.checkout().await?.read_only();
        let resolver = self.resolver.clone();
        let tz = self.connector.timezone();
        conn.spawn(move |conn| fetch_table_metadata(conn, &resolver, &owner, &table, tz))
            .await
            .map_err(|e| Error::Backend(format!("metadata task join error: {e}")))?
    }

    /// Build the source description for `owner.table` (and its CDC table when
    /// `cdc_table` is given) with the client's source timezone. Always reads
    /// the dictionary (and refreshes the cache): it defines the Doris schema,
    /// so metadata up to 15 minutes old after a DDL is not acceptable.
    pub async fn source_schema(
        &self,
        owner: &str,
        table: &str,
        cdc_table: Option<(&str, CdcColumnNames)>,
        opts: &SourceSchemaOptions,
    ) -> Result<SourceSchema> {
        self.source_schema_with(owner, table, cdc_table, opts, |o, t| {
            self.fetch_table_metadata_uncached(o, t)
        })
        .await
    }

    /// Build the source description for `owner.table` with a time-mode CDC queue
    /// table (no `SERIAL_ID`, optional `CDC_SCN`, verified `created_at` index).
    pub async fn source_schema_time_cdc(
        &self,
        owner: &str,
        table: &str,
        cdc_table: &str,
        names: CdcTimeColumnNames,
        opts: &SourceSchemaOptions,
    ) -> Result<SourceSchema> {
        let meta = self
            .fresh_meta(owner, table, |o, t| {
                self.fetch_table_metadata_uncached(o, t)
            })
            .await?;
        let schema = SourceSchema::from_table_meta(&meta, self.connector.timezone(), opts)?;
        let cdc_meta = self
            .fresh_meta(owner, cdc_table, |o, t| {
                self.fetch_table_metadata_uncached(o, t)
            })
            .await?;
        schema.with_time_cdc_table(&cdc_meta, names)
    }

    async fn source_schema_with<F, Fut>(
        &self,
        owner: &str,
        table: &str,
        cdc_table: Option<(&str, CdcColumnNames)>,
        opts: &SourceSchemaOptions,
        fetch: F,
    ) -> Result<SourceSchema>
    where
        F: Fn(String, String) -> Fut,
        Fut: std::future::Future<Output = Result<TableMeta>>,
    {
        let meta = self.fresh_meta(owner, table, &fetch).await?;
        let schema = SourceSchema::from_table_meta(&meta, self.connector.timezone(), opts)?;
        match cdc_table {
            Some((cdc, names)) => {
                let cdc_meta = self.fresh_meta(owner, cdc, &fetch).await?;
                schema.with_cdc_table(&cdc_meta, names)
            }
            None => Ok(schema),
        }
    }

    /// Plan splits for a table using `crate::planner::plan_chunks`.
    pub async fn plan_chunks(
        &self,
        meta: &TableMeta,
        req: &crate::planner::PlanRequest,
    ) -> Result<Vec<Split>> {
        let conn = self.connector.checkout().await?.read_only();
        let resolver = self.resolver.clone();
        let meta = meta.clone();
        let req = req.clone();
        let tables = vec![(meta.owner.clone(), meta.table_name.clone())];
        let r = if let Some(timeout) = req.timeout {
            conn.run_timed(timeout, move |conn| {
                crate::planner::plan_chunks(conn, &resolver, &meta, &req)
            })
            .await
        } else {
            conn.spawn(move |conn| crate::planner::plan_chunks(conn, &resolver, &meta, &req))
                .await
                .map_err(|e| Error::Backend(format!("chunk planner task join error: {e}")))?
        };
        self.invalidate_on_schema_error(&tables, r)
    }

    /// Read all Arrow `RecordBatch`es for a snapshot split (`RowId`, `Index`, or
    /// `Null`). Batches use [`SourceSchema::arrow_schema`].
    pub async fn read_snapshot_split(
        &self,
        schema: &SourceSchema,
        split: &Split,
    ) -> Result<(Vec<RecordBatch>, Vec<DstAmbiguityWarning>)> {
        let mut batches = Vec::new();
        let warnings = self
            .snapshot_blocking(schema, split, move |b, done| {
                if let Some(b) = b {
                    batches.push(b);
                }
                Ok(done.then(|| std::mem::take(&mut batches)))
            })
            .await?;
        Ok((warnings.0.unwrap_or_default(), warnings.1))
    }

    /// Stream a snapshot split batch by batch into `on_batch` (runs on a
    /// blocking thread, so memory stays at one batch). Returns DST warnings.
    pub async fn read_snapshot_split_each<F>(
        &self,
        schema: &SourceSchema,
        split: &Split,
        mut on_batch: F,
    ) -> Result<Vec<DstAmbiguityWarning>>
    where
        F: FnMut(RecordBatch) -> Result<()> + Send + 'static,
    {
        let (_, w) = self
            .snapshot_blocking(schema, split, move |b, _| {
                if let Some(b) = b {
                    on_batch(b)?;
                }
                Ok(None::<()>)
            })
            .await?;
        Ok(w)
    }

    /// Shared snapshot driver. `sink(Some(batch), false)` per batch, then
    /// `sink(None, true)` once; its last `Some` return value is handed back.
    async fn snapshot_blocking<T, F>(
        &self,
        schema: &SourceSchema,
        split: &Split,
        mut sink: F,
    ) -> Result<(Option<T>, Vec<DstAmbiguityWarning>)>
    where
        T: Send + 'static,
        F: FnMut(Option<RecordBatch>, bool) -> Result<Option<T>> + Send + 'static,
    {
        let conn = self.connector.checkout().await?.read_only();
        let tables = schema_tables(schema);
        let schema = schema.clone();
        let split = split.clone();
        let cfg = self.connector.config().clone();

        let r = conn
            .spawn(move |conn| {
                let fetch_rows = effective_fetch_array_size(
                    cfg.fetch_array_size,
                    schema.columns.iter().map(|c| &c.oracle_type),
                );
                let (sql, binds) = build_snapshot_query(
                    &schema.owner,
                    &schema.table,
                    &schema.read_columns(),
                    split.partition.as_deref(),
                    &split.payload,
                )?;
                let mut stmt = conn
                    .statement(&sql)
                    .fetch_array_size(fetch_rows)
                    .prefetch_rows(cfg.prefetch_rows)
                    .build()
                    .map_err(|e| Error::Backend(format!("prepare snapshot query: {e}")))?;

                let bind_refs = bind_values_to_sql(&binds);
                let rows = stmt
                    .query(&bind_refs)
                    .map_err(|e| Error::Backend(format!("execute snapshot query: {e}")))?;

                let mut builder = RecordBatchBuilder::new(
                    schema.read_columns(),
                    schema.arrow_schema(),
                    schema.timezone,
                    cfg.batch_size,
                )?;
                let mut warnings = Vec::new();

                for r in rows {
                    let r = r.map_err(|e| Error::Backend(format!("fetch snapshot row: {e}")))?;
                    builder.append_row(&r)?;
                    if builder.len() >= cfg.batch_size {
                        let (b, w) = builder.finish()?;
                        warnings.extend(w);
                        sink(Some(b), false)?;
                    }
                }
                if !builder.is_empty() {
                    let (b, w) = builder.finish()?;
                    warnings.extend(w);
                    sink(Some(b), false)?;
                }
                let out = sink(None, true)?;
                Ok((out, warnings))
            })
            .await
            .map_err(|e| Error::Backend(format!("snapshot reader task join error: {e}")))?;
        self.invalidate_on_schema_error(&tables, r)
    }

    /// Read CDC rows with `SERIAL_ID > hw` up to `max_rows`, extending past `max_rows`
    /// if necessary so a single `SERIAL_ID` (shared by `B` and `U`) is NEVER split across
    /// batches or across polls.
    pub async fn read_cdc_after_hw(
        &self,
        source: &SourceSchema,
        hw: u64,
        max_rows: usize,
    ) -> Result<Vec<CdcBatch>> {
        if max_rows == 0 {
            return Err(Error::InvalidInput("max_rows must be positive".into()));
        }
        let plan = CdcPlan::new(source)?;
        let conn = self.connector.checkout().await?.read_only();
        let tables = schema_tables(source);
        let cfg = self.connector.config().clone();
        let tz = source.timezone;

        let r = conn
            .spawn(move |conn| {
                let CdcPlan {
                    owner,
                    table,
                    names,
                    read_cols,
                    schema,
                    serial_idx,
                } = plan;
                let fetch_rows = effective_fetch_array_size(
                    cfg.fetch_array_size,
                    read_cols.iter().map(|c| &c.oracle_type),
                );
                let sql = build_cdc_tail_query(&owner, &table, &read_cols, &names)?;

                let mut stmt = conn
                    .statement(&sql)
                    .fetch_array_size(fetch_rows)
                    .prefetch_rows(cfg.prefetch_rows)
                    .build()
                    .map_err(|e| Error::Backend(format!("prepare CDC tail query: {e}")))?;

                let hw_i64 = i64::try_from(hw).map_err(|_| Error::Overflow)?;
                let limit_i64 = i64::try_from(max_rows).map_err(|_| Error::Overflow)?;
                let rows = stmt
                    .query(&[&hw_i64, &limit_i64])
                    .map_err(|e| Error::Backend(format!("execute CDC tail query: {e}")))?;

                let mut raw_serials = Vec::new();
                let mut builder = RecordBatchBuilder::new(
                    read_cols.clone(),
                    schema.clone(),
                    tz,
                    max_rows.min(cfg.batch_size),
                )?;
                for r in rows {
                    let r = r.map_err(|e| Error::Backend(format!("fetch CDC row: {e}")))?;
                    let sid: i64 = r
                        .get(serial_idx)
                        .map_err(|e| Error::Backend(format!("read serial id: {e}")))?;
                    let sid_u64 = u64::try_from(sid).map_err(|_| Error::Overflow)?;
                    raw_serials.push(sid_u64);
                    builder.append_row(&r)?;
                }

                if raw_serials.is_empty() {
                    return Ok(Vec::new());
                }

                let (mut combined_batch, mut warnings) = builder.finish()?;

                // If we hit the exact row limit, the last SERIAL_ID group (e.g. B without U)
                // may have been cut in half by FETCH FIRST :2 ROWS ONLY. Fetch the complete
                // trailing SERIAL_ID group and replace any partial tail rows.
                if raw_serials.len() == max_rows
                    && let Some(&last_sid) = raw_serials.last()
                {
                    let prefix_len = raw_serials
                        .iter()
                        .rposition(|&id| id != last_sid)
                        .map_or(0, |idx| idx + 1);
                    let exact_sql =
                        build_cdc_exact_serial_query(&owner, &table, &read_cols, &names)?;
                    let last_sid_i64 = i64::try_from(last_sid).map_err(|_| Error::Overflow)?;
                    let tail_rows = conn.query(&exact_sql, &[&last_sid_i64]).map_err(|e| {
                        Error::Backend(format!("fetch boundary SERIAL_ID {last_sid}: {e}"))
                    })?;

                    let mut tail_builder =
                        RecordBatchBuilder::new(read_cols.clone(), schema.clone(), tz, 4)?;
                    let mut tail_sids = Vec::new();
                    for r in tail_rows {
                        let r = r.map_err(|e| Error::Backend(e.to_string()))?;
                        tail_sids.push(last_sid);
                        tail_builder.append_row(&r)?;
                    }

                    if tail_sids.len() > raw_serials.len() - prefix_len {
                        let (tail_batch, tail_warns) = tail_builder.finish()?;
                        warnings.extend(tail_warns);
                        let prefix_batch = combined_batch.slice(0, prefix_len);
                        combined_batch =
                            arrow::compute::concat_batches(&schema, &[prefix_batch, tail_batch])
                                .map_err(|e| {
                                    Error::Backend(format!("concat CDC tail batch: {e}"))
                                })?;
                        raw_serials.truncate(prefix_len);
                        raw_serials.extend(tail_sids);
                    }
                }

                slice_into_cdc_batches(combined_batch, &raw_serials, warnings, cfg.batch_size)
            })
            .await
            .map_err(|e| Error::Backend(format!("CDC tail reader task join error: {e}")))?;
        self.invalidate_on_schema_error(&tables, r)
    }

    /// Re-poll missing CDC `SERIAL_ID` holes using `dse_core::cdc_holes::Tracker::query_plan`.
    ///
    /// Automatically uses `IN (...)` when hole count <= `in_limit`, or `BETWEEN` spans
    /// (filtering out already-seen IDs) when holes exceed `in_limit`, never splitting a `SERIAL_ID`.
    pub async fn read_cdc_holes(
        &self,
        source: &SourceSchema,
        tracker: &Tracker,
        in_limit: usize,
        range_limit: usize,
    ) -> Result<Vec<CdcBatch>> {
        let plan = tracker.query_plan(in_limit, range_limit)?;
        let is_empty = match &plan {
            QueryPlan::In(ids) => ids.is_empty(),
            QueryPlan::Between(ranges) => ranges.is_empty(),
        };
        if is_empty {
            return Ok(Vec::new());
        }

        // Snapshot hole ranges for filtering BETWEEN results
        let hole_ranges: Vec<(u64, u64)> = tracker
            .holes()
            .iter()
            .map(|(&start, h)| (start, h.end))
            .collect();
        let cdc = CdcPlan::new(source)?;
        let conn = self.connector.checkout().await?.read_only();
        let tables = schema_tables(source);
        let cfg = self.connector.config().clone();
        let tz = source.timezone;

        let r = conn
            .spawn(move |conn| {
                let serial_idx = cdc.serial_idx;
                let fetch_rows = effective_fetch_array_size(
                    cfg.fetch_array_size,
                    cdc.read_cols.iter().map(|c| &c.oracle_type),
                );
                let queries = build_cdc_holes_queries(
                    &cdc.owner,
                    &cdc.table,
                    &cdc.read_cols,
                    &cdc.names,
                    &plan,
                )?;

                let mut builder =
                    RecordBatchBuilder::new(cdc.read_cols, cdc.schema, tz, cfg.batch_size)?;
                let mut serials = Vec::new();
                let filter_needed = matches!(plan, QueryPlan::Between(_));

                for (sql, bind_u64s) in queries {
                    let mut stmt = conn
                        .statement(&sql)
                        .fetch_array_size(fetch_rows)
                        .prefetch_rows(cfg.prefetch_rows)
                        .build()
                        .map_err(|e| Error::Backend(format!("prepare CDC holes query: {e}")))?;
                    let bind_i64s: Vec<i64> = bind_u64s
                        .iter()
                        .map(|&v| i64::try_from(v).map_err(|_| Error::Overflow))
                        .collect::<Result<_>>()?;
                    let refs: Vec<&dyn ToSql> = bind_i64s.iter().map(|v| v as &dyn ToSql).collect();
                    let rows = stmt
                        .query(&refs)
                        .map_err(|e| Error::Backend(format!("execute CDC holes query: {e}")))?;
                    for r in rows {
                        let r = r.map_err(|e| Error::Backend(e.to_string()))?;
                        let sid: i64 = r
                            .get(serial_idx)
                            .map_err(|e| Error::Backend(format!("read serial id: {e}")))?;
                        let sid_u64 = u64::try_from(sid).map_err(|_| Error::Overflow)?;
                        if filter_needed && !is_in_hole_ranges(sid_u64, &hole_ranges) {
                            continue;
                        }
                        serials.push(sid_u64);
                        builder.append_row(&r)?;
                    }
                }

                if serials.is_empty() {
                    return Ok(Vec::new());
                }
                let (batch, warnings) = builder.finish()?;
                slice_into_cdc_batches(batch, &serials, warnings, cfg.batch_size)
            })
            .await
            .map_err(|e| Error::Backend(format!("CDC holes reader task join error: {e}")))?;
        self.invalidate_on_schema_error(&tables, r)
    }

    /// Read a batch-incremental window: `col > watermark - overlap AND col <= now - safety_buffer`
    /// (design section 6).
    ///
    /// When `oracle_now_utc` is `None`, queries `SYSTIMESTAMP` from Oracle first.
    pub async fn read_incremental_window(
        &self,
        schema: &SourceSchema,
        watermark_col: &str,
        watermark_utc: DateTime<Utc>,
        overlap: Duration,
        safety_buffer: Duration,
        oracle_now_utc: Option<DateTime<Utc>>,
    ) -> Result<(Vec<RecordBatch>, DateTime<Utc>, Vec<DstAmbiguityWarning>)> {
        let overlap_c = ChronoDuration::from_std(overlap)
            .map_err(|_| Error::InvalidInput("overlap duration out of range".into()))?;
        let safety_c = ChronoDuration::from_std(safety_buffer)
            .map_err(|_| Error::InvalidInput("safety_buffer duration out of range".into()))?;

        let watermark_col = validate_ident(watermark_col)?;
        let wm = schema.column(&watermark_col).ok_or_else(|| {
            Error::InvalidInput(format!(
                "watermark column {watermark_col} not found on {}.{}",
                schema.owner, schema.table
            ))
        })?;
        if !matches!(
            wm.oracle_type,
            OracleColumnType::Date
                | OracleColumnType::Timestamp { .. }
                | OracleColumnType::TimestampTz { .. }
                | OracleColumnType::TimestampLtz { .. }
        ) {
            return Err(Error::InvalidInput(format!(
                "watermark column {watermark_col} must be DATE or TIMESTAMP, found {:?}",
                wm.oracle_type
            )));
        }
        let wm_type = wm.oracle_type.clone();
        let conn = self.connector.checkout().await?.read_only();
        let tables = schema_tables(schema);
        let schema = schema.clone();
        let cfg = self.connector.config().clone();
        let tz = schema.timezone;

        let r = conn
            .spawn(move |conn| {
                let fetch_rows = effective_fetch_array_size(
                    cfg.fetch_array_size,
                    schema.columns.iter().map(|c| &c.oracle_type),
                );
                let now_utc = match oracle_now_utc {
                    Some(t) => t,
                    None => {
                        let ts: oracle::sql_type::Timestamp = conn
                            .query_row_as("SELECT SYSTIMESTAMP FROM DUAL", &[])
                            .map_err(|e| Error::Backend(format!("query SYSTIMESTAMP: {e}")))?;
                        oracle_timestamp_to_utc(&ts, true, tz)?.0
                    }
                };

                let lo_utc = watermark_utc - overlap_c;
                let hi_utc = now_utc - safety_c;
                if hi_utc <= lo_utc {
                    return Ok((Vec::new(), hi_utc, Vec::new()));
                }

                let (lo_naive, hi_naive) = incremental_time_binds(&wm_type, lo_utc, hi_utc, tz);

                let sql = build_incremental_query(
                    &schema.owner,
                    &schema.table,
                    &schema.read_columns(),
                    &watermark_col,
                    &wm_type,
                )?;

                let mut stmt = conn
                    .statement(&sql)
                    .fetch_array_size(fetch_rows)
                    .prefetch_rows(cfg.prefetch_rows)
                    .build()
                    .map_err(|e| Error::Backend(format!("prepare incremental query: {e}")))?;
                let rows = stmt
                    .query(&[&lo_naive, &hi_naive])
                    .map_err(|e| Error::Backend(format!("execute incremental query: {e}")))?;

                let mut builder = RecordBatchBuilder::new(
                    schema.read_columns(),
                    schema.arrow_schema(),
                    tz,
                    cfg.batch_size,
                )?;
                let mut batches = Vec::new();
                let mut warnings = Vec::new();

                for r in rows {
                    let r = r.map_err(|e| Error::Backend(format!("fetch incremental row: {e}")))?;
                    builder.append_row(&r)?;
                    if builder.len() >= cfg.batch_size {
                        let (b, w) = builder.finish()?;
                        batches.push(b);
                        warnings.extend(w);
                    }
                }
                if !builder.is_empty() {
                    let (b, w) = builder.finish()?;
                    batches.push(b);
                    warnings.extend(w);
                }
                Ok((batches, hi_utc, warnings))
            })
            .await
            .map_err(|e| Error::Backend(format!("incremental reader task join error: {e}")))?;
        self.invalidate_on_schema_error(&tables, r)
    }

    /// Read a batch-incremental window on an exact-NUMBER watermark: `lower < wm <= upper`,
    /// both as integer positions (the value times `10^scale`, see
    /// [`number_watermark_scale`]).
    pub async fn read_incremental_number_window(
        &self,
        schema: &SourceSchema,
        watermark_col: &str,
        lower: i64,
        upper: i64,
    ) -> Result<Vec<RecordBatch>> {
        let out = Arc::new(std::sync::Mutex::new(Vec::new()));
        let sink = Arc::clone(&out);
        self.read_incremental_number_window_each(schema, watermark_col, lower, upper, move |b| {
            sink.lock().expect("batch sink").push(b);
            Ok(())
        })
        .await?;
        Ok(std::mem::take(&mut *out.lock().expect("batch sink")))
    }

    /// [`Self::read_incremental_number_window`], streaming: `on_batch` gets each batch of at
    /// most `batch_size` rows as it is fetched (nothing is collected).
    pub async fn read_incremental_number_window_each<F>(
        &self,
        schema: &SourceSchema,
        watermark_col: &str,
        lower: i64,
        upper: i64,
        on_batch: F,
    ) -> Result<()>
    where
        F: FnMut(RecordBatch) -> Result<()> + Send + 'static,
    {
        let watermark_col = validate_ident(watermark_col)?;
        let wm = schema.column(&watermark_col).ok_or_else(|| {
            Error::InvalidInput(format!(
                "watermark column {watermark_col} not found on {}.{}",
                schema.owner, schema.table
            ))
        })?;
        let divisor = 10i64
            .checked_pow(number_watermark_scale(&wm.arrow_type)?)
            .ok_or(Error::Overflow)?;
        if upper <= lower {
            return Ok(());
        }
        let sql = build_incremental_number_query(
            &schema.owner,
            &schema.table,
            &schema.read_columns(),
            &watermark_col,
        )?;
        self.incremental_rows_each(
            schema,
            sql,
            IncrBinds::Number(lower, divisor, upper),
            on_batch,
        )
        .await
    }

    /// Streaming read of a time watermark window `lower < wm <= upper` (UTC instants; bound in
    /// UTC for a zoned column, in the source zone for a TZ-naive one, see
    /// [`incremental_time_binds`]).
    pub async fn read_incremental_time_range_each<F>(
        &self,
        schema: &SourceSchema,
        watermark_col: &str,
        lower: DateTime<Utc>,
        upper: DateTime<Utc>,
        on_batch: F,
    ) -> Result<()>
    where
        F: FnMut(RecordBatch) -> Result<()> + Send + 'static,
    {
        let watermark_col = validate_ident(watermark_col)?;
        let wm_type = schema
            .column(&watermark_col)
            .ok_or_else(|| {
                Error::InvalidInput(format!(
                    "watermark column {watermark_col} not found on {}.{}",
                    schema.owner, schema.table
                ))
            })?
            .oracle_type
            .clone();
        if upper <= lower {
            return Ok(());
        }
        let sql = build_incremental_query(
            &schema.owner,
            &schema.table,
            &schema.read_columns(),
            &watermark_col,
            &wm_type,
        )?;
        let (lo, hi) = incremental_time_binds(&wm_type, lower, upper, schema.timezone);
        self.incremental_rows_each(schema, sql, IncrBinds::Time(lo, hi), on_batch)
            .await
    }

    /// Run one incremental statement and hand its rows to `on_batch` in batches of
    /// `batch_size` (bounded memory: one batch at a time).
    async fn incremental_rows_each<F>(
        &self,
        schema: &SourceSchema,
        sql: String,
        binds: IncrBinds,
        mut on_batch: F,
    ) -> Result<()>
    where
        F: FnMut(RecordBatch) -> Result<()> + Send + 'static,
    {
        let conn = self.connector.checkout().await?.read_only();
        let tables = schema_tables(schema);
        let schema = schema.clone();
        let cfg = self.connector.config().clone();
        let tz = schema.timezone;
        let r = conn
            .spawn(move |conn| {
                let fetch_rows = effective_fetch_array_size(
                    cfg.fetch_array_size,
                    schema.columns.iter().map(|c| &c.oracle_type),
                );
                let mut stmt = conn
                    .statement(&sql)
                    .fetch_array_size(fetch_rows)
                    .prefetch_rows(cfg.prefetch_rows)
                    .build()
                    .map_err(|e| Error::Backend(format!("prepare incremental query: {e}")))?;
                let rows = match &binds {
                    IncrBinds::Number(lo, div, hi) => stmt.query(&[lo, div, hi, div]),
                    IncrBinds::Time(lo, hi) => stmt.query(&[lo, hi]),
                }
                .map_err(|e| Error::Backend(format!("execute incremental query: {e}")))?;
                let mut builder = RecordBatchBuilder::new(
                    schema.read_columns(),
                    schema.arrow_schema(),
                    tz,
                    cfg.batch_size,
                )?;
                for r in rows {
                    let r = r.map_err(|e| Error::Backend(format!("fetch incremental row: {e}")))?;
                    builder.append_row(&r)?;
                    if builder.len() >= cfg.batch_size {
                        on_batch(builder.finish()?.0)?;
                    }
                }
                if !builder.is_empty() {
                    on_batch(builder.finish()?.0)?;
                }
                Ok(())
            })
            .await
            .map_err(|e| Error::Backend(format!("incremental reader task join error: {e}")))?;
        self.invalidate_on_schema_error(&tables, r)
    }

    /// Binary search on the `SERIAL_ID` index to find the smallest `SERIAL_ID`
    /// whose `CDC_CREATED_AT` (converted to UTC via source timezone) is `>= target_utc`
    /// (design section 9 SwitchSource).
    ///
    /// Uses ONLY `SERIAL_ID` index lookups (`MIN`/`MAX` + `WHERE SERIAL_ID >= :mid FETCH FIRST 1 ROWS ONLY`),
    /// tolerates arbitrary sequence holes, and never performs a full table scan.
    pub async fn binary_search_serial_at(
        &self,
        source: &SourceSchema,
        target_utc: DateTime<Utc>,
    ) -> Result<Option<u64>> {
        let cdc = source.cdc_table()?;
        let minmax_sql = build_serial_minmax_query(&cdc.owner, &cdc.table, &cdc.columns)?;
        let probe_sql =
            build_serial_probe_query(&cdc.owner, &cdc.table, &cdc.columns, &cdc.created_at_type)?;
        let has_tz = cdc.created_at_type.has_explicit_tz();
        let conn = self.connector.checkout().await?.read_only();
        let tz = source.timezone;

        conn.spawn(move |conn| {
            let (min_opt, max_opt): (Option<i64>, Option<i64>) = conn
                .query_row_as(&minmax_sql, &[])
                .map_err(|e| Error::Backend(format!("binary search MIN/MAX failed: {e}")))?;
            let (Some(min_id), Some(max_id)) = (min_opt, max_opt) else {
                return Ok(None);
            };

            let mut stmt = conn
                .statement(&probe_sql)
                .build()
                .map_err(|e| Error::Backend(format!("prepare binary search probe: {e}")))?;

            let mut lo = u64::try_from(min_id).map_err(|_| Error::Overflow)?;
            let mut hi = u64::try_from(max_id).map_err(|_| Error::Overflow)?;
            let mut candidate: Option<u64> = None;

            while lo <= hi {
                let mid = lo + (hi - lo) / 2;
                let mid_i64 = i64::try_from(mid).map_err(|_| Error::Overflow)?;
                let probe = stmt.query_row(&[&mid_i64]);
                match probe {
                    Ok(row) => {
                        let actual_i64: i64 =
                            row.get(0).map_err(|e| Error::Backend(e.to_string()))?;
                        let actual = u64::try_from(actual_i64).map_err(|_| Error::Overflow)?;
                        let ts: oracle::sql_type::Timestamp =
                            row.get(1).map_err(|e| Error::Backend(e.to_string()))?;
                        let (utc, _) = oracle_timestamp_to_utc(&ts, has_tz, tz)?;

                        if utc >= target_utc {
                            candidate = Some(actual);
                            if mid == 0 || mid == lo {
                                break;
                            }
                            hi = mid - 1;
                        } else {
                            if actual >= hi {
                                break;
                            }
                            lo = actual + 1;
                        }
                    }
                    Err(e) if e.kind() == oracle::ErrorKind::NoDataFound => {
                        if mid == 0 || mid == lo {
                            break;
                        }
                        hi = mid - 1;
                    }
                    Err(e) => {
                        return Err(Error::Backend(format!(
                            "binary search probe at {mid} failed: {e}"
                        )));
                    }
                }
            }

            Ok(candidate)
        })
        .await
        .map_err(|e| Error::Backend(format!("binary search task join error: {e}")))?
    }

    /// `CREATED_AT` (UTC) of the first CDC row with `SERIAL_ID >= serial`: one execution of the
    /// serial probe statement (`... WHERE SERIAL_ID >= :1 ORDER BY SERIAL_ID FETCH FIRST 1 ROWS
    /// ONLY`, the one the time binary search uses), a few index buffer gets.
    pub async fn created_at_at_or_after_serial(
        &self,
        source: &SourceSchema,
        serial: u64,
    ) -> Result<Option<DateTime<Utc>>> {
        let cdc = source.cdc_table()?;
        let probe_sql =
            build_serial_probe_query(&cdc.owner, &cdc.table, &cdc.columns, &cdc.created_at_type)?;
        let has_tz = cdc.created_at_type.has_explicit_tz();
        let tz = source.timezone;
        let bind = i64::try_from(serial).map_err(|_| Error::Overflow)?;
        let conn = self.connector.checkout().await?.read_only();
        conn.spawn(move |conn| match conn.query_row(&probe_sql, &[&bind]) {
            Ok(row) => {
                let ts: Option<oracle::sql_type::Timestamp> =
                    row.get(1).map_err(|e| Error::Backend(e.to_string()))?;
                probe_created_at(ts.as_ref(), has_tz, tz)
            }
            Err(e) if e.kind() == oracle::ErrorKind::NoDataFound => Ok(None),
            Err(e) => Err(Error::Backend(format!(
                "created_at probe at serial {serial} failed: {e}"
            ))),
        })
        .await
        .map_err(|e| Error::Backend(format!("created_at probe task join error: {e}")))?
    }

    /// Execute grouped `UNION ALL` change-probe queries returning `tag -> MAX(SERIAL_ID)`
    /// (design section 2.6).
    pub async fn change_probe(
        &self,
        targets: &[ChangeProbeTarget],
        group_size: usize,
    ) -> Result<BTreeMap<String, Option<u64>>> {
        let queries = build_change_probe_queries(targets, group_size)?;
        if queries.is_empty() {
            return Ok(BTreeMap::new());
        }
        let conn = self.connector.checkout().await?.read_only();

        conn.spawn(move |conn| {
            let mut out = BTreeMap::new();
            for (sql, tags) in queries {
                let tag_type = OracleType::Varchar2(4000);
                let typed: Vec<_> = tags.iter().map(|tag| (tag, &tag_type)).collect();
                let binds: Vec<&dyn ToSql> = typed.iter().map(|tag| tag as &dyn ToSql).collect();
                let rows = conn
                    .query(&sql, &binds)
                    .map_err(|e| Error::Backend(format!("change probe query failed: {e}")))?;
                for r in rows {
                    let r = r.map_err(|e| Error::Backend(e.to_string()))?;
                    let tag: String = r.get(0).map_err(|e| Error::Backend(e.to_string()))?;
                    let max_ser: Option<i64> =
                        r.get(1).map_err(|e| Error::Backend(e.to_string()))?;
                    let parsed = match max_ser {
                        Some(v) => Some(u64::try_from(v).map_err(|_| Error::Overflow)?),
                        None => None,
                    };
                    out.insert(tag, parsed);
                }
            }
            Ok(out)
        })
        .await
        .map_err(|e| Error::Backend(format!("change probe task join error: {e}")))?
    }

    /// Fast-path time-mode CDC range read over `(lo_micros, hi_micros]`.
    ///
    /// Window bounds are in the column's **native coordinate space** (UTC microseconds for
    /// `TIMESTAMP WITH [LOCAL] TIME ZONE`; source-local wall-clock microseconds for TZ-naive
    /// `TIMESTAMP` / `DATE`), matching [`dse_reconcile::time_mode`] so autumn DST fall-back
    /// windows never invert or double-read. Returned Arrow `CDC_CREATED_AT` values are converted
    /// to UTC microseconds per design section 1.3 (emitting `dst_warnings` on fall-back overlap).
    ///
    /// Returns Arrow batches matching [`SourceSchema::time_cdc_arrow_schema`]
    /// (`CDC_ROWID`, `OP_TYPE`, `CDC_CREATED_AT`, optional `CDC_SCN`, then business columns).
    pub async fn read_time_cdc_range(
        &self,
        source: &SourceSchema,
        lo_micros: i64,
        hi_micros: i64,
    ) -> Result<Vec<TimeCdcBatch>> {
        if hi_micros <= lo_micros {
            return Ok(Vec::new());
        }
        let plan = TimeCdcPlan::new(source)?;
        let lo_bind = native_micros_to_oracle_bind(lo_micros)?;
        let hi_bind = native_micros_to_oracle_bind(hi_micros)?;
        let conn = self.connector.checkout().await?.read_only();
        let tables = schema_tables(source);
        let cfg = self.connector.config().clone();
        let tz = source.timezone;

        let r = conn
            .spawn(move |conn| {
                let fetch_rows = effective_fetch_array_size(
                    cfg.fetch_array_size,
                    plan.read_cols.iter().map(|c| &c.oracle_type),
                );
                let sql = build_time_cdc_range_query(
                    &plan.owner,
                    &plan.table,
                    &plan.read_cols,
                    &plan.created_at_col,
                    &plan.created_at_type,
                )?;
                let mut stmt = conn
                    .statement(&sql)
                    .fetch_array_size(fetch_rows)
                    .prefetch_rows(cfg.prefetch_rows)
                    .build()
                    .map_err(|e| Error::Backend(format!("prepare time CDC range query: {e}")))?;
                let rows = stmt
                    .query(&[&lo_bind, &hi_bind])
                    .map_err(|e| Error::Backend(format!("execute time CDC range query: {e}")))?;

                let mut builder =
                    RecordBatchBuilder::new(plan.read_cols, plan.schema, tz, cfg.batch_size)?;
                let mut out = Vec::new();
                for r in rows {
                    let r = r.map_err(|e| Error::Backend(format!("fetch time CDC row: {e}")))?;
                    builder.append_row(&r)?;
                    if builder.len() >= cfg.batch_size {
                        let (batch, dst_warnings) = builder.finish()?;
                        out.push(TimeCdcBatch {
                            batch,
                            dst_warnings,
                        });
                    }
                }
                if !builder.is_empty() {
                    let (batch, dst_warnings) = builder.finish()?;
                    out.push(TimeCdcBatch {
                        batch,
                        dst_warnings,
                    });
                }
                Ok(out)
            })
            .await
            .map_err(|e| Error::Backend(format!("time CDC range task join error: {e}")))?;
        self.invalidate_on_schema_error(&tables, r)
    }

    /// Index-only bucket `COUNT(*)` settlement scan over `(lo_micros, hi_micros]`.
    ///
    /// Bounds and returned bucket keys are in the column's **native coordinate space**
    /// (UTC microseconds for `TIMESTAMP WITH [LOCAL] TIME ZONE`; source-local wall-clock
    /// microseconds for TZ-naive `TIMESTAMP` / `DATE`), sorted ascending.
    pub async fn read_time_cdc_bucket_counts(
        &self,
        source: &SourceSchema,
        lo_micros: i64,
        hi_micros: i64,
        bucket_secs: u64,
    ) -> Result<Vec<(i64, u64)>> {
        if hi_micros <= lo_micros {
            return Ok(Vec::new());
        }
        let plan = TimeCdcPlan::new(source)?;
        let sql = build_time_cdc_bucket_count_query(
            &plan.owner,
            &plan.table,
            &plan.created_at_col,
            &plan.created_at_type,
            bucket_secs,
        )?;
        let lo_bind = native_micros_to_oracle_bind(lo_micros)?;
        let hi_bind = native_micros_to_oracle_bind(hi_micros)?;
        let conn = self.connector.checkout().await?.read_only();
        let tables = schema_tables(source);

        let r = conn
            .spawn(move |conn| {
                let rows = conn
                    .query(&sql, &[&lo_bind, &hi_bind])
                    .map_err(|e| Error::Backend(format!("time CDC bucket count query: {e}")))?;
                let mut counts: BTreeMap<i64, u64> = BTreeMap::new();
                for r in rows {
                    let r = r.map_err(|e| Error::Backend(e.to_string()))?;
                    let ts: oracle::sql_type::Timestamp =
                        r.get(0).map_err(|e| Error::Backend(e.to_string()))?;
                    let cnt: i64 = r.get(1).map_err(|e| Error::Backend(e.to_string()))?;
                    // Native coordinate space: UTC for `SYS_EXTRACT_UTC(...)` (zoned columns),
                    // source-local wall clock for TZ-naive `TIMESTAMP`/`DATE`.
                    let (native, _) = oracle_timestamp_to_utc(&ts, false, chrono_tz::UTC)?;
                    let cnt_u64 = u64::try_from(cnt).map_err(|_| Error::Overflow)?;
                    *counts.entry(native.timestamp_micros()).or_insert(0) += cnt_u64;
                }
                Ok(counts.into_iter().collect())
            })
            .await
            .map_err(|e| Error::Backend(format!("time CDC bucket count task join error: {e}")))?;
        self.invalidate_on_schema_error(&tables, r)
    }

    /// Index-only `ROWIDTOCHAR(ROWID)` list over `(lo_micros, hi_micros]` (in native column
    /// coordinate space) capped at `limit` rows, with exact truncation detection.
    pub async fn read_time_cdc_rowids(
        &self,
        source: &SourceSchema,
        lo_micros: i64,
        hi_micros: i64,
        limit: usize,
    ) -> Result<TimeCdcRowIdPage> {
        if limit == 0 {
            return Err(Error::InvalidInput("limit must be positive".into()));
        }
        if hi_micros <= lo_micros {
            return Ok(TimeCdcRowIdPage {
                rowids: Vec::new(),
                truncated: false,
            });
        }
        let plan = TimeCdcPlan::new(source)?;
        let sql = build_time_cdc_rowid_list_query(
            &plan.owner,
            &plan.table,
            &plan.created_at_col,
            &plan.created_at_type,
        )?;
        let lo_bind = native_micros_to_oracle_bind(lo_micros)?;
        let hi_bind = native_micros_to_oracle_bind(hi_micros)?;
        let probe_cap = i64::try_from(limit.checked_add(1).ok_or(Error::Overflow)?)
            .map_err(|_| Error::Overflow)?;
        let conn = self.connector.checkout().await?.read_only();
        let tables = schema_tables(source);
        let cfg = self.connector.config().clone();

        let r = conn
            .spawn(move |conn| {
                let mut stmt = conn
                    .statement(&sql)
                    .fetch_array_size(cfg.fetch_array_size)
                    .prefetch_rows(cfg.prefetch_rows)
                    .build()
                    .map_err(|e| Error::Backend(format!("prepare time CDC rowid query: {e}")))?;
                let rows = stmt
                    .query(&[&lo_bind, &hi_bind, &probe_cap])
                    .map_err(|e| Error::Backend(format!("execute time CDC rowid query: {e}")))?;
                let mut rowids = Vec::with_capacity(limit.min(1024));
                let mut truncated = false;
                for r in rows {
                    let r = r.map_err(|e| Error::Backend(e.to_string()))?;
                    if rowids.len() == limit {
                        truncated = true;
                        break;
                    }
                    let rid: String = r.get(0).map_err(|e| Error::Backend(e.to_string()))?;
                    rowids.push(rid);
                }
                Ok(TimeCdcRowIdPage { rowids, truncated })
            })
            .await
            .map_err(|e| Error::Backend(format!("time CDC rowid task join error: {e}")))?;
        self.invalidate_on_schema_error(&tables, r)
    }

    /// Backfill specific time-mode CDC rows by `ROWID` using fixed 16/64/256
    /// `CHARTOROWID(:i)` bind shapes (`TABLE ACCESS BY USER ROWID`).
    pub async fn read_time_cdc_by_rowids(
        &self,
        source: &SourceSchema,
        rowids: &[String],
    ) -> Result<Vec<TimeCdcBatch>> {
        if rowids.is_empty() {
            return Ok(Vec::new());
        }
        let plan = TimeCdcPlan::new(source)?;
        let queries = build_time_cdc_fetch_by_rowid_queries(
            &plan.owner,
            &plan.table,
            &plan.read_cols,
            rowids,
        )?;
        let conn = self.connector.checkout().await?.read_only();
        let tables = schema_tables(source);
        let cfg = self.connector.config().clone();
        let tz = source.timezone;

        let r = conn
            .spawn(move |conn| {
                let fetch_rows = effective_fetch_array_size(
                    cfg.fetch_array_size,
                    plan.read_cols.iter().map(|c| &c.oracle_type),
                );
                let mut builder =
                    RecordBatchBuilder::new(plan.read_cols, plan.schema, tz, cfg.batch_size)?;
                let mut out = Vec::new();
                for (sql, rids) in queries {
                    let mut stmt = conn
                        .statement(&sql)
                        .fetch_array_size(fetch_rows)
                        .prefetch_rows(cfg.prefetch_rows)
                        .build()
                        .map_err(|e| {
                            Error::Backend(format!("prepare time CDC fetch-by-rowid query: {e}"))
                        })?;
                    // `VARCHAR2(64 CHAR)` whatever the ROWID length: one bind shape.
                    let typed = rids
                        .iter()
                        .map(|s| RowidBind::new(s))
                        .collect::<Result<Vec<_>>>()?;
                    let refs: Vec<&dyn ToSql> = typed.iter().map(|b| b as &dyn ToSql).collect();
                    let rows = stmt.query(&refs).map_err(|e| {
                        Error::Backend(format!("execute time CDC fetch-by-rowid query: {e}"))
                    })?;
                    for r in rows {
                        let r = r.map_err(|e| Error::Backend(e.to_string()))?;
                        builder.append_row(&r)?;
                        if builder.len() >= cfg.batch_size {
                            let (batch, dst_warnings) = builder.finish()?;
                            out.push(TimeCdcBatch {
                                batch,
                                dst_warnings,
                            });
                        }
                    }
                }
                if !builder.is_empty() {
                    let (batch, dst_warnings) = builder.finish()?;
                    out.push(TimeCdcBatch {
                        batch,
                        dst_warnings,
                    });
                }
                Ok(out)
            })
            .await
            .map_err(|e| Error::Backend(format!("time CDC fetch-by-rowid task join error: {e}")))?;
        self.invalidate_on_schema_error(&tables, r)
    }

    /// Capped index-only row count estimate over `(lo_micros, hi_micros]` (in native column
    /// coordinate space, for splitting oversized fast-path windows).
    pub async fn estimate_time_cdc_range_count(
        &self,
        source: &SourceSchema,
        lo_micros: i64,
        hi_micros: i64,
        cap: usize,
    ) -> Result<u64> {
        if cap == 0 {
            return Err(Error::InvalidInput("cap must be positive".into()));
        }
        if hi_micros <= lo_micros {
            return Ok(0);
        }
        let plan = TimeCdcPlan::new(source)?;
        let sql = build_time_cdc_range_estimate_query(
            &plan.owner,
            &plan.table,
            &plan.created_at_col,
            &plan.created_at_type,
        )?;
        let lo_bind = native_micros_to_oracle_bind(lo_micros)?;
        let hi_bind = native_micros_to_oracle_bind(hi_micros)?;
        let cap_i64 = i64::try_from(cap).map_err(|_| Error::Overflow)?;
        let conn = self.connector.checkout().await?.read_only();
        let tables = schema_tables(source);

        let r = conn
            .spawn(move |conn| {
                let cnt: i64 = conn
                    .query_row_as(&sql, &[&lo_bind, &hi_bind, &cap_i64])
                    .map_err(|e| Error::Backend(format!("time CDC range estimate query: {e}")))?;
                u64::try_from(cnt).map_err(|_| Error::Overflow)
            })
            .await
            .map_err(|e| Error::Backend(format!("time CDC range estimate task join error: {e}")))?;
        self.invalidate_on_schema_error(&tables, r)
    }

    /// Time-mode poll probe for one table: `(oracle_now, max_created_at)` in the column's
    /// **native coordinates** (UTC micros for zoned columns, source-local wall-clock micros for
    /// TZ-naive `TIMESTAMP` / `DATE`, like the range reads), from one statement without binds
    /// (the clock plus the index-only `MAX(created_at)`).
    /// The database's current SCN (one statement, no binds; see [`build_current_scn_query`]).
    pub async fn current_scn(&self) -> Result<u64> {
        let sql = build_current_scn_query();
        let conn = self.connector.checkout().await?.read_only();
        conn.spawn(move |conn| {
            conn.query_row_as::<u64>(&sql, &[])
                .map_err(|e| Error::Backend(format!("current SCN query: {e}")))
        })
        .await
        .map_err(|e| Error::Backend(format!("current SCN task join error: {e}")))?
    }

    pub async fn time_cdc_probe(&self, source: &SourceSchema) -> Result<(i64, Option<i64>)> {
        let plan = TimeCdcPlan::new(source)?;
        let sql = build_time_cdc_probe_query(
            &plan.owner,
            &plan.table,
            &plan.created_at_col,
            &plan.created_at_type,
        )?;
        let conn = self.connector.checkout().await?.read_only();
        let tables = schema_tables(source);
        let r = conn
            .spawn(move |conn| {
                let row = conn
                    .query_row(&sql, &[])
                    .map_err(|e| Error::Backend(format!("time CDC probe query: {e}")))?;
                let now: oracle::sql_type::Timestamp =
                    row.get(0).map_err(|e| Error::Backend(e.to_string()))?;
                let max: Option<oracle::sql_type::Timestamp> =
                    row.get(1).map_err(|e| Error::Backend(e.to_string()))?;
                // Both values are plain TIMESTAMPs in the column's native coordinates (see
                // `build_time_cdc_probe_query`); read them as-is, never through a zone.
                let native = |ts: &oracle::sql_type::Timestamp| -> Result<i64> {
                    Ok(oracle_timestamp_to_utc(ts, false, chrono_tz::UTC)?
                        .0
                        .timestamp_micros())
                };
                let max = max.as_ref().map(native).transpose()?;
                Ok((native(&now)?, max))
            })
            .await
            .map_err(|e| Error::Backend(format!("time CDC probe task join error: {e}")))?;
        self.invalidate_on_schema_error(&tables, r)
    }

    /// Execute grouped `UNION ALL` time-mode change-probe queries returning
    /// `tag -> Option<max_created_at_native_micros>` (UTC for zoned columns, source-local
    /// wall clock for TZ-naive `TIMESTAMP` / `DATE`).
    pub async fn time_change_probe(
        &self,
        targets: &[TimeChangeProbeTarget],
        group_size: usize,
    ) -> Result<BTreeMap<String, Option<i64>>> {
        let queries = build_time_cdc_change_probe_queries(targets, group_size)?;
        if queries.is_empty() {
            return Ok(BTreeMap::new());
        }
        let conn = self.connector.checkout().await?.read_only();

        conn.spawn(move |conn| {
            let mut out = BTreeMap::new();
            for (sql, tags) in queries {
                let tag_type = OracleType::Varchar2(4000);
                let typed: Vec<_> = tags.iter().map(|tag| (tag, &tag_type)).collect();
                let binds: Vec<&dyn ToSql> = typed.iter().map(|tag| tag as &dyn ToSql).collect();
                let rows = conn
                    .query(&sql, &binds)
                    .map_err(|e| Error::Backend(format!("time change probe query failed: {e}")))?;
                for r in rows {
                    let r = r.map_err(|e| Error::Backend(e.to_string()))?;
                    let tag: String = r.get(0).map_err(|e| Error::Backend(e.to_string()))?;
                    let max_ts: Option<oracle::sql_type::Timestamp> =
                        r.get(1).map_err(|e| Error::Backend(e.to_string()))?;
                    let parsed = match max_ts {
                        Some(ts) => {
                            let (native, _) = oracle_timestamp_to_utc(&ts, false, chrono_tz::UTC)?;
                            Some(native.timestamp_micros())
                        }
                        None => None,
                    };
                    out.insert(tag, parsed);
                }
            }
            Ok(out)
        })
        .await
        .map_err(|e| Error::Backend(format!("time change probe task join error: {e}")))?
    }
}

/// Streaming `dse_core::traits::Source` adapter for a single Oracle table (or CDC table).
///
/// Snapshot and watermark splits yield [`SourceSchema::arrow_schema`] batches;
/// `Serial` and `Holes` splits yield [`SourceSchema::cdc_arrow_schema`] batches.
pub struct OracleSource {
    client: OracleClient,
    meta: SourceSchema,
    watermark_column: Option<String>,
    active_split_id: Option<u64>,
    rx: Option<mpsc::Receiver<Result<RecordBatch>>>,
}

impl OracleSource {
    pub fn new(client: OracleClient, meta: SourceSchema) -> Self {
        Self {
            client,
            meta,
            watermark_column: None,
            active_split_id: None,
            rx: None,
        }
    }

    pub fn with_watermark_column(mut self, col: impl Into<String>) -> Self {
        self.watermark_column = Some(col.into());
        self
    }

    async fn start_stream(&mut self, split: &Split) -> Result<()> {
        let (tx, rx) = mpsc::channel::<Result<RecordBatch>>(4);
        let client = self.client.clone();
        let meta = self.meta.clone();
        let split_owned = split.clone();
        let wm_col = self.watermark_column.clone();

        tokio::spawn(async move {
            let res: Result<()> = async {
                match &split_owned.payload {
                    SplitPayload::RowId { .. }
                    | SplitPayload::Index { .. }
                    | SplitPayload::Null { .. } => {
                        let tx_rows = tx.clone();
                        client
                            .read_snapshot_split_each(&meta, &split_owned, move |b| {
                                tx_rows
                                    .blocking_send(Ok(b))
                                    .map_err(|_| Error::Backend("snapshot reader closed".into()))
                            })
                            .await?;
                    }
                    SplitPayload::Serial { lower, upper } => {
                        let batches = read_cdc_serial_range(&client, &meta, *lower, *upper).await?;
                        for cb in batches {
                            if tx.send(Ok(cb.batch)).await.is_err() {
                                break;
                            }
                        }
                    }
                    SplitPayload::Holes(ids) => {
                        let batches = read_explicit_holes(&client, &meta, ids).await?;
                        for cb in batches {
                            if tx.send(Ok(cb.batch)).await.is_err() {
                                break;
                            }
                        }
                    }
                    SplitPayload::Watermark { lower, upper } => {
                        let col = wm_col.as_deref().ok_or_else(|| {
                            Error::InvalidInput(
                                "watermark_column must be configured for Watermark split".into(),
                            )
                        })?;
                        // Integer bounds: an exact-NUMBER watermark (positions). Both reads
                        // stream batch by batch into the bounded channel.
                        let tx_rows = tx.clone();
                        let send = move |b| {
                            tx_rows
                                .blocking_send(Ok(b))
                                .map_err(|_| Error::Backend("incremental reader closed".into()))
                        };
                        if let (Some(lo), Some(hi)) = (
                            lower.as_ref().and_then(serde_json::Value::as_i64),
                            upper.as_ref().and_then(serde_json::Value::as_i64),
                        ) {
                            client
                                .read_incremental_number_window_each(&meta, col, lo, hi, send)
                                .await?;
                            return Ok(());
                        }
                        let lo = parse_json_utc(lower.as_ref())?;
                        let hi = parse_json_utc(upper.as_ref())?;
                        client
                            .read_incremental_time_range_each(&meta, col, lo, hi, send)
                            .await?;
                    }
                }
                Ok(())
            }
            .await;

            if let Err(e) = res {
                let _ = tx.send(Err(e)).await;
            }
        });

        self.active_split_id = Some(split.id);
        self.rx = Some(rx);
        Ok(())
    }
}

#[async_trait]
impl Source for OracleSource {
    fn capabilities(&self) -> SourceCapabilities {
        SourceCapabilities {
            chunking: true,
            cdc: true,
            incremental: true,
            retention: false,
            direct_csv: false,
        }
    }

    async fn read(&mut self, split: &Split) -> Result<Option<RecordBatch>> {
        if self.active_split_id != Some(split.id) || self.rx.is_none() {
            self.start_stream(split).await?;
        }
        let rx = self.rx.as_mut().expect("receiver initialized");
        match rx.recv().await {
            Some(Ok(batch)) => Ok(Some(batch)),
            Some(Err(e)) => {
                self.rx = None;
                self.active_split_id = None;
                Err(e)
            }
            None => {
                self.rx = None;
                self.active_split_id = None;
                Ok(None)
            }
        }
    }
}

/// Read a bounded serial range `[lower, upper)` of the CDC table.
pub async fn read_cdc_serial_range(
    client: &OracleClient,
    source: &SourceSchema,
    lower: Option<u64>,
    upper: Option<u64>,
) -> Result<Vec<CdcBatch>> {
    let cdc = CdcPlan::new(source)?;
    let conn = client.connector().checkout().await?.read_only();
    let cfg = client.connector().config().clone();
    let tz = source.timezone;

    conn.spawn(move |conn| {
        let serial_idx = cdc.serial_idx;
        let fetch_rows = effective_fetch_array_size(
            cfg.fetch_array_size,
            cdc.read_cols.iter().map(|c| &c.oracle_type),
        );
        let (sql, binds) = build_cdc_serial_range_query(
            &cdc.owner,
            &cdc.table,
            &cdc.read_cols,
            &cdc.names,
            lower,
            upper,
        )?;
        let mut stmt = conn
            .statement(&sql)
            .fetch_array_size(fetch_rows)
            .prefetch_rows(cfg.prefetch_rows)
            .build()
            .map_err(|e| Error::Backend(format!("prepare serial range query: {e}")))?;
        let refs = bind_values_to_sql(&binds);
        let rows = stmt
            .query(&refs)
            .map_err(|e| Error::Backend(format!("execute serial range query: {e}")))?;

        let mut builder = RecordBatchBuilder::new(cdc.read_cols, cdc.schema, tz, cfg.batch_size)?;
        let mut serials = Vec::new();
        for r in rows {
            let r = r.map_err(|e| Error::Backend(e.to_string()))?;
            let sid: i64 = r
                .get(serial_idx)
                .map_err(|e| Error::Backend(e.to_string()))?;
            serials.push(u64::try_from(sid).map_err(|_| Error::Overflow)?);
            builder.append_row(&r)?;
        }
        if serials.is_empty() {
            return Ok(Vec::new());
        }
        let (batch, warnings) = builder.finish()?;
        slice_into_cdc_batches(batch, &serials, warnings, cfg.batch_size)
    })
    .await
    .map_err(|e| Error::Backend(format!("serial range task join error: {e}")))?
}

async fn read_explicit_holes(
    client: &OracleClient,
    source: &SourceSchema,
    ids: &[u64],
) -> Result<Vec<CdcBatch>> {
    if ids.is_empty() {
        return Ok(Vec::new());
    }
    let unique_ids: Vec<u64> = {
        let set: HashSet<u64> = ids.iter().copied().collect();
        let mut v: Vec<u64> = set.into_iter().collect();
        v.sort_unstable();
        v
    };
    let plan = QueryPlan::In(unique_ids);
    let cdc = CdcPlan::new(source)?;
    let conn = client.connector().checkout().await?.read_only();
    let cfg = client.connector().config().clone();
    let tz = source.timezone;

    conn.spawn(move |conn| {
        let serial_idx = cdc.serial_idx;
        let fetch_rows = effective_fetch_array_size(
            cfg.fetch_array_size,
            cdc.read_cols.iter().map(|c| &c.oracle_type),
        );
        let queries =
            build_cdc_holes_queries(&cdc.owner, &cdc.table, &cdc.read_cols, &cdc.names, &plan)?;

        let mut builder = RecordBatchBuilder::new(cdc.read_cols, cdc.schema, tz, cfg.batch_size)?;
        let mut serials = Vec::new();
        for (sql, bind_u64s) in queries {
            let bind_i64s: Vec<i64> = bind_u64s
                .iter()
                .map(|&v| i64::try_from(v).map_err(|_| Error::Overflow))
                .collect::<Result<_>>()?;
            let refs: Vec<&dyn ToSql> = bind_i64s.iter().map(|v| v as &dyn ToSql).collect();
            let mut stmt = conn
                .statement(&sql)
                .fetch_array_size(fetch_rows)
                .prefetch_rows(cfg.prefetch_rows)
                .build()
                .map_err(|e| Error::Backend(format!("prepare explicit holes query: {e}")))?;
            let rows = stmt
                .query(&refs)
                .map_err(|e| Error::Backend(format!("execute explicit holes query: {e}")))?;
            for r in rows {
                let r = r.map_err(|e| Error::Backend(e.to_string()))?;
                let sid: i64 = r
                    .get(serial_idx)
                    .map_err(|e| Error::Backend(e.to_string()))?;
                serials.push(u64::try_from(sid).map_err(|_| Error::Overflow)?);
                builder.append_row(&r)?;
            }
        }
        if serials.is_empty() {
            return Ok(Vec::new());
        }
        let (batch, warnings) = builder.finish()?;
        slice_into_cdc_batches(batch, &serials, warnings, cfg.batch_size)
    })
    .await
    .map_err(|e| Error::Backend(format!("explicit holes task join error: {e}")))?
}

fn slice_into_cdc_batches(
    combined: RecordBatch,
    serials: &[u64],
    mut warnings: Vec<DstAmbiguityWarning>,
    target_rows: usize,
) -> Result<Vec<CdcBatch>> {
    let ends = batch_ends(serials, target_rows)?;
    let slices = slice_record_batch(&combined, &ends);
    let mut out = Vec::with_capacity(slices.len());
    let mut start = 0usize;
    for (idx, (batch, &end)) in slices.into_iter().zip(ends.iter()).enumerate() {
        let batch_warns = if idx == 0 {
            std::mem::take(&mut warnings)
        } else {
            Vec::new()
        };
        out.push(CdcBatch {
            batch,
            serial_ids: serials[start..end].to_vec(),
            dst_warnings: batch_warns,
        });
        start = end;
    }
    Ok(out)
}

/// Everything a CDC read needs, cloned out of the [`SourceSchema`] so it can
/// move onto a blocking thread.
struct CdcPlan {
    owner: String,
    table: String,
    names: CdcColumnNames,
    /// Source columns, then the three CDC columns (also the SELECT list).
    read_cols: Vec<crate::schema::ReadColumn>,
    schema: arrow::datatypes::SchemaRef,
    serial_idx: usize,
}

impl CdcPlan {
    fn new(source: &SourceSchema) -> Result<Self> {
        let cdc = source.cdc_table()?;
        let read_cols = source.cdc_read_columns()?;
        Ok(Self {
            owner: cdc.owner.clone(),
            table: cdc.table.clone(),
            names: cdc.columns.clone(),
            read_cols,
            schema: source.cdc_arrow_schema()?,
            serial_idx: source
                .cdc_field_index(MetaColumn::SerialId)
                .ok_or_else(|| Error::InvalidInput("CDC schema has no serial id".into()))?,
        })
    }
}

struct TimeCdcPlan {
    owner: String,
    table: String,
    created_at_col: String,
    created_at_type: OracleColumnType,
    read_cols: Vec<crate::schema::ReadColumn>,
    schema: arrow::datatypes::SchemaRef,
}

impl TimeCdcPlan {
    fn new(source: &SourceSchema) -> Result<Self> {
        let cdc = source.cdc_table()?;
        if !cdc.is_time_mode() {
            return Err(Error::InvalidInput(format!(
                "{}.{} CDC table is in serial mode, not time mode",
                source.owner, source.table
            )));
        }
        Ok(Self {
            owner: cdc.owner.clone(),
            table: cdc.table.clone(),
            created_at_col: cdc.columns.created_at.clone(),
            created_at_type: cdc.created_at_type.clone(),
            read_cols: source.time_cdc_read_columns()?,
            schema: source.time_cdc_arrow_schema()?,
        })
    }
}

fn native_micros_to_oracle_bind(native_micros: i64) -> Result<chrono::NaiveDateTime> {
    DateTime::<Utc>::from_timestamp_micros(native_micros)
        .map(|dt| dt.naive_utc())
        .ok_or_else(|| {
            Error::InvalidInput(format!(
                "native timestamp micros out of range: {native_micros}"
            ))
        })
}

/// Source (and CDC) table keys a read depends on.
fn schema_tables(s: &SourceSchema) -> Vec<(String, String)> {
    let mut v = vec![(s.owner.clone(), s.table.clone())];
    if let Ok(c) = s.cdc_table() {
        v.push((c.owner.clone(), c.table.clone()));
    }
    v
}

fn is_in_hole_ranges(id: u64, ranges: &[(u64, u64)]) -> bool {
    ranges
        .binary_search_by(|&(lo, hi)| {
            if id < lo {
                std::cmp::Ordering::Greater
            } else if id > hi {
                std::cmp::Ordering::Less
            } else {
                std::cmp::Ordering::Equal
            }
        })
        .is_ok()
}

/// Fixed bind types (strings as `VARCHAR2(4000)`, see [`crate::binds`]): one child cursor per
/// statement, and no implicit conversion of a `VARCHAR2` key column.
fn bind_values_to_sql(binds: &[BindValue]) -> Vec<&dyn ToSql> {
    binds.iter().map(|b| b as &dyn ToSql).collect()
}

/// Bind values of one incremental statement.
enum IncrBinds {
    /// `(lower position, 10^scale, upper position)` for `wm > :1 / :2 AND wm <= :3 / :4`.
    Number(i64, i64, i64),
    /// Source-zone wall clock bounds for `wm > :1 AND wm <= :2`.
    Time(chrono::NaiveDateTime, chrono::NaiveDateTime),
}

/// Decimal scale of an exact-NUMBER watermark column (`Int64`: 0, `Decimal128(p <= 18, s)`:
/// `s`); other types are refused (a `seq_column` NUMBER has at most 18 digits).
pub fn number_watermark_scale(dt: &arrow::datatypes::DataType) -> Result<u32> {
    use arrow::datatypes::DataType as D;
    match dt {
        D::Int8 | D::Int16 | D::Int32 | D::Int64 => Ok(0),
        D::Decimal128(p, s) if *p <= 18 && *s >= 0 => Ok(*s as u32),
        other => Err(Error::InvalidInput(format!(
            "watermark column type {other} is not an exact NUMBER of at most 18 digits"
        ))),
    }
}

fn parse_json_utc(val: Option<&serde_json::Value>) -> Result<DateTime<Utc>> {
    let s = val.and_then(|v| v.as_str()).ok_or_else(|| {
        Error::InvalidInput("Watermark split requires RFC3339 string bounds".into())
    })?;
    DateTime::parse_from_rfc3339(s)
        .map(|dt| dt.with_timezone(&Utc))
        .map_err(|e| Error::InvalidInput(format!("invalid RFC3339 watermark '{s}': {e}")))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn hole_range_binary_search_checks_boundaries() {
        let ranges = vec![(1, 5), (10, 10), (20, 25)];
        assert!(is_in_hole_ranges(1, &ranges));
        assert!(is_in_hole_ranges(5, &ranges));
        assert!(!is_in_hole_ranges(6, &ranges));
        assert!(is_in_hole_ranges(10, &ranges));
        assert!(!is_in_hole_ranges(19, &ranges));
        assert!(is_in_hole_ranges(22, &ranges));
        assert!(!is_in_hole_ranges(26, &ranges));
    }
}

/// `CREATED_AT` of a probed row as UTC; a NULL (a row the CDC reader could not ingest either)
/// is "no time known", never an error: the caller then reconciles without a date bound.
fn probe_created_at(
    ts: Option<&oracle::sql_type::Timestamp>,
    has_tz: bool,
    tz: chrono_tz::Tz,
) -> Result<Option<DateTime<Utc>>> {
    match ts {
        None => Ok(None),
        Some(ts) => Ok(Some(oracle_timestamp_to_utc(ts, has_tz, tz)?.0)),
    }
}

#[cfg(test)]
mod probe_created_at_tests {
    use super::*;

    #[test]
    fn a_null_created_at_gives_no_time_instead_of_an_error() {
        assert_eq!(probe_created_at(None, false, chrono_tz::UTC).unwrap(), None);
        let ts = oracle::sql_type::Timestamp::new(2026, 12, 20, 12, 0, 0, 0).unwrap();
        let t = probe_created_at(Some(&ts), false, chrono_tz::UTC)
            .unwrap()
            .unwrap();
        assert_eq!(t.to_rfc3339(), "2026-12-20T12:00:00+00:00");
    }
}

#[cfg(test)]
mod meta_cache_tests {
    use super::*;
    use crate::config::OracleConfig;
    use crate::metadata::{ColumnMeta, TableStats};
    use dse_core::traits::SecretProvider;
    use std::sync::atomic::{AtomicUsize, Ordering};

    struct NoSecrets;
    #[async_trait]
    impl SecretProvider for NoSecrets {
        async fn resolve(&self, _: &str) -> Result<String> {
            Ok("x".into())
        }
    }

    fn client() -> OracleClient {
        let cfg = OracleConfig::new("S", "127.0.0.1:1/X", "U", "ref", "UTC");
        OracleClient::new(OracleConnector::new(cfg, Arc::new(NoSecrets)).unwrap())
    }

    fn meta(owner: &str, table: &str, ncols: u32) -> TableMeta {
        let columns = (1..=ncols)
            .map(|i| ColumnMeta {
                name: if i == 1 { "ID".into() } else { format!("C{i}") },
                oracle_type: OracleColumnType::Varchar2 { byte_len: 10 },
                nullable: i != 1,
                column_id: i,
            })
            .collect();
        TableMeta {
            owner: owner.into(),
            table_name: table.into(),
            is_view: false,
            is_iot: false,
            partitioned: false,
            columns,
            primary_key: vec!["ID".into()],
            unique_keys: vec![],
            indexes: vec![],
            partitions: vec![],
            stats: TableStats::default(),
        }
    }

    #[tokio::test(start_paused = true)]
    async fn source_schema_always_fetches_while_planning_uses_cache() {
        let c = client();
        let fetches = Arc::new(AtomicUsize::new(0));
        let ncols = Arc::new(AtomicUsize::new(2));
        let fetch = {
            let (f, n) = (fetches.clone(), ncols.clone());
            move |o: String, t: String| {
                let (f, n) = (f.clone(), n.clone());
                async move {
                    f.fetch_add(1, Ordering::SeqCst);
                    Ok(meta(
                        &o,
                        &t,
                        u32::try_from(n.load(Ordering::SeqCst)).unwrap(),
                    ))
                }
            }
        };
        let opts = SourceSchemaOptions::default();
        // Planning path: 20 calls within TTL → 1 fetch.
        for _ in 0..20 {
            c.cached_meta("MFG", "T", &fetch).await.unwrap();
        }
        assert_eq!(fetches.load(Ordering::SeqCst), 1);
        // DDL adds a column; source_schema must see it immediately (TTL not elapsed).
        ncols.store(3, Ordering::SeqCst);
        let s = c
            .source_schema_with("MFG", "T", None, &opts, &fetch)
            .await
            .unwrap();
        assert_eq!(fetches.load(Ordering::SeqCst), 2);
        assert_eq!(s.columns.len(), 3);
        // Every source_schema call fetches again...
        c.source_schema_with("MFG", "T", None, &opts, &fetch)
            .await
            .unwrap();
        assert_eq!(fetches.load(Ordering::SeqCst), 3);
        // ...and refreshed the cache, so planning now sees the new column cheaply.
        let m = c.cached_meta("MFG", "T", &fetch).await.unwrap();
        assert_eq!(m.columns.len(), 3);
        assert_eq!(fetches.load(Ordering::SeqCst), 3);
    }

    #[tokio::test(start_paused = true)]
    async fn schema_errors_invalidate_cached_metadata() {
        let c = client();
        let fetches = Arc::new(AtomicUsize::new(0));
        let fetch = {
            let f = fetches.clone();
            move |o: String, t: String| {
                let f = f.clone();
                async move {
                    f.fetch_add(1, Ordering::SeqCst);
                    Ok(meta(&o, &t, 2))
                }
            }
        };
        let tables = vec![("MFG".to_string(), "T".to_string())];
        c.cached_meta("MFG", "T", &fetch).await.unwrap();
        // Ordinary errors keep the entry.
        let r: Result<()> = c.invalidate_on_schema_error(
            &tables,
            Err(Error::Backend("ORA-01555: snapshot too old".into())),
        );
        assert!(r.is_err());
        c.cached_meta("MFG", "T", &fetch).await.unwrap();
        assert_eq!(fetches.load(Ordering::SeqCst), 1);
        for code in ["ORA-00904", "ORA-00942", "ORA-01007"] {
            let r: Result<()> = c.invalidate_on_schema_error(
                &tables,
                Err(Error::Backend(format!("execute snapshot query: {code}: x"))),
            );
            assert!(r.is_err(), "error is returned unchanged");
            let before = fetches.load(Ordering::SeqCst);
            c.cached_meta("MFG", "T", &fetch).await.unwrap();
            assert_eq!(fetches.load(Ordering::SeqCst), before + 1, "{code}");
        }
    }

    #[test]
    fn native_micros_bind_never_inverts_across_dst_fallback_or_spring_gap() {
        use chrono::NaiveDate;
        // Native source-local wall-clock windows across America/Los_Angeles fall-back
        // (2026-11-01 01:00..02:00) and spring-forward (2026-03-08 02:00..03:00)
        // must always bind strictly monotonically (lo < hi => lo_bind < hi_bind).
        let windows = [
            // Fall-back boundary: 01:55 -> 02:00 and 00:55 -> 02:05
            (
                NaiveDate::from_ymd_opt(2026, 11, 1)
                    .unwrap()
                    .and_hms_opt(1, 55, 0)
                    .unwrap(),
                NaiveDate::from_ymd_opt(2026, 11, 1)
                    .unwrap()
                    .and_hms_opt(2, 0, 0)
                    .unwrap(),
            ),
            (
                NaiveDate::from_ymd_opt(2026, 11, 1)
                    .unwrap()
                    .and_hms_opt(0, 55, 0)
                    .unwrap(),
                NaiveDate::from_ymd_opt(2026, 11, 1)
                    .unwrap()
                    .and_hms_opt(2, 5, 0)
                    .unwrap(),
            ),
            // Spring-forward gap: 01:55 -> 03:05
            (
                NaiveDate::from_ymd_opt(2026, 3, 8)
                    .unwrap()
                    .and_hms_opt(1, 55, 0)
                    .unwrap(),
                NaiveDate::from_ymd_opt(2026, 3, 8)
                    .unwrap()
                    .and_hms_opt(3, 5, 0)
                    .unwrap(),
            ),
        ];
        for (lo_ndt, hi_ndt) in windows {
            let lo_m = lo_ndt.and_utc().timestamp_micros();
            let hi_m = hi_ndt.and_utc().timestamp_micros();
            let lo_bind = native_micros_to_oracle_bind(lo_m).unwrap();
            let hi_bind = native_micros_to_oracle_bind(hi_m).unwrap();
            assert_eq!(lo_bind, lo_ndt);
            assert_eq!(hi_bind, hi_ndt);
            assert!(lo_bind < hi_bind);
        }
    }

    #[test]
    fn seq_utc_micros_monotonicity_across_dst_and_control_tz() {
        use crate::tz::{oracle_naive_to_utc, parse_iana_tz};
        use chrono::NaiveDate;
        use dse_core::time_capture::time_seq;

        let la = parse_iana_tz("America/Los_Angeles").unwrap();
        let tpe = parse_iana_tz("Asia/Taipei").unwrap();

        // 1. TZ-naive TIMESTAMP(6) in America/Los_Angeles across autumn fall-back:
        //    01:59:50 PDT (08:59:50 UTC) followed 20 s later by 01:00:10 PST (stored as 01:00:10).
        //    Because TIMESTAMP(6) drops the offset, oracle_naive_to_utc picks the earlier instant
        //    (PDT) for BOTH, so UTC micros (and time_seq without CDC_SCN) DOES step backwards!
        let r1_local = NaiveDate::from_ymd_opt(2026, 11, 1)
            .unwrap()
            .and_hms_opt(1, 59, 50)
            .unwrap();
        let r2_local = NaiveDate::from_ymd_opt(2026, 11, 1)
            .unwrap()
            .and_hms_opt(1, 0, 10)
            .unwrap();
        let (r1_utc, w1) = oracle_naive_to_utc(r1_local, la).unwrap();
        let (r2_utc, w2) = oracle_naive_to_utc(r2_local, la).unwrap();
        assert!(w1.is_some() && w2.is_some());
        let seq1_no_scn = time_seq(1, r1_utc.timestamp_micros(), None, 0).unwrap();
        let seq2_no_scn = time_seq(1, r2_utc.timestamp_micros(), None, 0).unwrap();
        assert!(
            seq2_no_scn < seq1_no_scn,
            "without CDC_SCN or TSTZ, fall-back TIMESTAMP(6) time_seq steps backwards by ~1h"
        );
        // Adding monotonic CDC_SCN restores strict monotonicity across fall-back.
        let seq1_scn = time_seq(1, r1_utc.timestamp_micros(), Some(100), 0).unwrap();
        let seq2_scn = time_seq(1, r2_utc.timestamp_micros(), Some(101), 0).unwrap();
        assert!(seq2_scn > seq1_scn);

        // 2. TZ-naive TIMESTAMP(6) across spring-forward (01:59:50 PST -> 03:00:10 PDT):
        //    strictly monotonic in UTC micros (09:59:50 UTC < 10:00:10 UTC), no warnings.
        let sp1 = NaiveDate::from_ymd_opt(2026, 3, 8)
            .unwrap()
            .and_hms_opt(1, 59, 50)
            .unwrap();
        let sp2 = NaiveDate::from_ymd_opt(2026, 3, 8)
            .unwrap()
            .and_hms_opt(3, 0, 10)
            .unwrap();
        let (sp1_utc, sw1) = oracle_naive_to_utc(sp1, la).unwrap();
        let (sp2_utc, sw2) = oracle_naive_to_utc(sp2, la).unwrap();
        assert!(sw1.is_none() && sw2.is_none());
        assert!(
            time_seq(1, sp2_utc.timestamp_micros(), None, 0).unwrap()
                > time_seq(1, sp1_utc.timestamp_micros(), None, 0).unwrap()
        );

        // 3. Asia/Taipei (no DST): strictly monotonic, no warnings.
        let (t1_utc, tw1) = oracle_naive_to_utc(r2_local, tpe).unwrap();
        let (t2_utc, tw2) = oracle_naive_to_utc(r1_local, tpe).unwrap();
        assert!(tw1.is_none() && tw2.is_none());
        assert!(
            time_seq(1, t2_utc.timestamp_micros(), None, 0).unwrap()
                > time_seq(1, t1_utc.timestamp_micros(), None, 0).unwrap()
        );
    }
}
