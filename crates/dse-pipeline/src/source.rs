//! [`EngineSource`] on top of dse-source-oracle.
//!
//! One [`OracleEngineSource`] is one Oracle source (`MFGA`, `MFGB`, ...). Tables are registered
//! under their engine name with their [`SourceSchema`]; `Split::table` selects the table.
//!
//! Split handling (same semantics as `FakeOracle`):
//! - `Serial { lower, upper }` and `Holes(ids)`: CDC rows (`[lower, upper)` / exact serials),
//!   read by `OracleSource` from the CDC table, never splitting a serial.
//! - `RowId` / `Index` / `Null`: snapshot splits from `plan_snapshot_splits`.
//! - `Watermark { lower, upper }`: the engine sends epoch milliseconds (`wm > lower AND
//!   wm <= upper`, `lower = None` means from the beginning); they are turned into the RFC 3339
//!   bounds `OracleSource` reads.

use async_trait::async_trait;
use chrono::{DateTime, Utc};
use dse_core::time_capture::TIME_CAPTURE_BUCKET;
use dse_core::traits::{SecretProvider, Source, SourceCapabilities};
use dse_core::{Error, RecordBatch, Result, Split, SplitPayload};
use dse_engine::{EngineSource, MAX_PROBE_GROUP, ProbeMax, ProbeRequest, TimeProbe, TimeRowidPage};
use dse_source_oracle::config::quote_ident;
use dse_source_oracle::tz::oracle_timestamp_to_utc;
use dse_source_oracle::{
    ChangeProbeTarget, OracleClient, OracleConfig, OracleConnector, OracleSource, PlanRequest,
    SourceSchema, TimeCdcBatch, TimeChangeProbeTarget,
};
use serde_json::Value;
use std::collections::{BTreeMap, HashMap};
use std::sync::{Arc, RwLock};

/// One registered table of a source.
#[derive(Debug, Clone)]
pub struct SourceTable {
    pub schema: SourceSchema,
    /// Watermark column for BatchIncr, if the table is synced incrementally.
    pub watermark: Option<String>,
    /// The table's chunk method and column override for snapshot planning
    /// (`TableTuning::chunk_method`, `chunk_column`).
    pub chunk: ChunkOverride,
}

/// Per-table snapshot chunk override (`None` fields: the planner's default order).
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ChunkOverride {
    pub method: Option<dse_source_oracle::ChunkMethod>,
    pub column: Option<String>,
}

impl ChunkOverride {
    pub fn from_tuning(t: &dse_core::TableTuning) -> Self {
        Self {
            method: t.chunk_method.map(Into::into),
            column: t.chunk_column.clone(),
        }
    }
}

type Tables = Arc<RwLock<HashMap<String, SourceTable>>>;

fn err(e: impl std::fmt::Display) -> Error {
    Error::Backend(e.to_string())
}

/// An Oracle source seen by the engine.
#[derive(Clone)]
pub struct OracleEngineSource {
    name: String,
    client: OracleClient,
    tables: Tables,
    /// The source's `change_probe` flag: idle streams of this source share grouped probes.
    grouped_probe: Arc<std::sync::atomic::AtomicBool>,
}

impl OracleEngineSource {
    pub fn new(client: OracleClient) -> Self {
        Self {
            name: client.connector().config().source_name.clone(),
            client,
            tables: Arc::default(),
            grouped_probe: Arc::default(),
        }
    }

    /// Enable (the source's `change_probe` flag) the grouped change probe for idle streams.
    pub fn with_grouped_probe(self, on: bool) -> Self {
        self.grouped_probe
            .store(on, std::sync::atomic::Ordering::Relaxed);
        self
    }

    /// Build the client from a config whose password is resolved through `secrets`, backed by
    /// a bounded Oracle session pool of `pool_limit` connections so poll loops and parallel
    /// snapshot splits reuse sessions instead of opening a new physical connection per checkout.
    pub fn connect_with_pool(
        config: OracleConfig,
        secrets: Arc<dyn SecretProvider>,
        pool_limit: usize,
    ) -> Result<Self> {
        Ok(Self::new(OracleClient::new(
            OracleConnector::new(config, secrets)?.with_pool(pool_limit)?,
        )))
    }

    /// Convenience wrapper around [`Self::connect_with_pool`] with a small bounded pool (4
    /// sessions), suited for tests and single-stream callers with <= 2 concurrent snapshot
    /// splits. Callers running higher split parallelism should call [`Self::connect_with_pool`]
    /// sized to `max_splits + 2`.
    pub fn connect(config: OracleConfig, secrets: Arc<dyn SecretProvider>) -> Result<Self> {
        Self::connect_with_pool(config, secrets, 4)
    }

    pub fn client(&self) -> &OracleClient {
        &self.client
    }

    /// Register (or replace) `table` with its source description.
    pub fn register(&self, table: &str, schema: SourceSchema, watermark: Option<String>) {
        if let Ok(mut g) = self.tables.write() {
            let chunk = g.get(table).map(|t| t.chunk.clone()).unwrap_or_default();
            g.insert(
                table.to_string(),
                SourceTable {
                    schema,
                    watermark,
                    chunk,
                },
            );
        }
    }

    /// Set the snapshot chunk method and column of a registered `table` (from its tuning).
    pub fn set_chunk_override(&self, table: &str, tuning: &dse_core::TableTuning) {
        if let Ok(mut g) = self.tables.write()
            && let Some(t) = g.get_mut(table)
        {
            t.chunk = ChunkOverride::from_tuning(tuning);
        }
    }

    /// Remove `table` from this source's local table registry (used on stream drain/handoff).
    pub fn unregister(&self, table: &str) -> bool {
        self.tables
            .write()
            .map(|mut g| g.remove(table).is_some())
            .unwrap_or(false)
    }

    pub fn table(&self, table: &str) -> Result<SourceTable> {
        self.tables
            .read()
            .map_err(|_| err("source tables poisoned"))?
            .get(table)
            .cloned()
            .ok_or_else(|| {
                Error::InvalidInput(format!(
                    "table {table} is not registered on source {}",
                    self.name
                ))
            })
    }

    /// Run a read-only blocking query closure on a pooled connection.
    async fn with_conn<T: Send + 'static>(
        &self,
        f: impl FnOnce(&dse_source_oracle::OracleConn<'_>) -> Result<T> + Send + 'static,
    ) -> Result<T> {
        let conn = self.client.connector().checkout().await?.read_only();
        conn.spawn(f)
            .await
            .map_err(|e| err(format!("Oracle task join error: {e}")))?
    }

    /// `table`, which must be registered with a time-capture CDC table.
    fn time_table(&self, table: &str) -> Result<SourceTable> {
        let t = self.table(table)?;
        if !t.schema.cdc_table()?.is_time_mode() {
            return Err(Error::InvalidInput(format!(
                "table {table} is not a time-capture CDC table"
            )));
        }
        Ok(t)
    }

    fn cdc_target(&self, table: &str) -> Result<(String, String, String)> {
        let t = self.table(table)?;
        let cdc = t.schema.cdc_table()?;
        Ok((
            format!("{}.{}", quote_ident(&cdc.owner)?, quote_ident(&cdc.table)?),
            quote_ident(&cdc.columns.serial_id)?,
            quote_ident(&cdc.columns.op_type)?,
        ))
    }
}

fn ms_to_rfc3339(ms: i64) -> Result<Value> {
    let t = DateTime::<Utc>::from_timestamp_millis(ms).ok_or(Error::Overflow)?;
    Ok(Value::String(t.to_rfc3339()))
}

/// Turn the engine's millisecond watermark bounds into RFC 3339 strings; a numeric watermark
/// (`numeric`) keeps integer positions, with `None` bounds set to the 18-digit limits.
fn translate(split: &Split, numeric: bool) -> Result<Split> {
    let SplitPayload::Watermark { lower, upper } = &split.payload else {
        return Ok(split.clone());
    };
    if numeric {
        let bound = |v: &Option<Value>, default: i64| -> Result<Value> {
            match v {
                None | Some(Value::Null) => Ok(Value::from(default)),
                Some(Value::Number(n)) if n.as_i64().is_some() => Ok(Value::Number(n.clone())),
                Some(other) => Err(Error::InvalidInput(format!(
                    "numeric watermark bound must be an integer position, got {other}"
                ))),
            }
        };
        let mut out = split.clone();
        out.payload = SplitPayload::Watermark {
            lower: Some(bound(lower, -dse_engine::NUMBER_WATERMARK_LIMIT)?),
            upper: Some(bound(upper, dse_engine::NUMBER_WATERMARK_LIMIT)?),
        };
        return Ok(out);
    }
    let bound = |v: &Option<Value>, default: i64| -> Result<Value> {
        match v {
            None | Some(Value::Null) => ms_to_rfc3339(default),
            Some(Value::Number(n)) => ms_to_rfc3339(
                n.as_i64()
                    .ok_or_else(|| Error::InvalidInput(format!("bad watermark bound {n}")))?,
            ),
            Some(other) => Ok(other.clone()),
        }
    };
    let mut out = split.clone();
    out.payload = SplitPayload::Watermark {
        // Before any realistic watermark (1900-01-01).
        lower: Some(bound(lower, -2_208_988_800_000)?),
        upper: Some(bound(upper, Utc::now().timestamp_millis())?),
    };
    Ok(out)
}

/// `Source` reader dispatching on `Split::table`.
struct Reader {
    client: OracleClient,
    tables: Tables,
    /// The table being read, its reader, and whether its watermark is numeric.
    current: Option<(String, OracleSource, bool)>,
}

#[async_trait]
impl Source for Reader {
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
        if self
            .current
            .as_ref()
            .is_none_or(|(t, _, _)| t != &split.table)
        {
            let t = self
                .tables
                .read()
                .map_err(|_| err("source tables poisoned"))?
                .get(&split.table)
                .cloned()
                .ok_or_else(|| Error::InvalidInput(format!("unknown table {}", split.table)))?;
            let numeric = t
                .watermark
                .as_deref()
                .and_then(|w| t.schema.column(w))
                .and_then(|c| dse_engine::WatermarkKind::of(&c.arrow_type).ok())
                .is_some_and(dse_engine::WatermarkKind::is_number);
            let mut src = OracleSource::new(self.client.clone(), t.schema);
            if let Some(w) = t.watermark {
                src = src.with_watermark_column(w);
            }
            self.current = Some((split.table.clone(), src, numeric));
        }
        let (_, src, numeric) = self.current.as_mut().expect("reader initialized");
        let split = translate(split, *numeric)?;
        src.read(&split).await
    }
}

#[async_trait]
impl EngineSource for OracleEngineSource {
    fn source_name(&self) -> &str {
        &self.name
    }

    fn open_reader(&self) -> Box<dyn Source> {
        Box::new(Reader {
            client: self.client.clone(),
            tables: Arc::clone(&self.tables),
            current: None,
        })
    }

    async fn max_serial_id(&self, table: &str) -> Result<Option<u64>> {
        let (cdc, serial, _) = self.cdc_target(table)?;
        let sql = format!("SELECT MAX({serial}) FROM {cdc}");
        self.with_conn(move |c| {
            let v: Option<i64> = c.query_row_as(&sql, &[]).map_err(err)?;
            v.map(|v| u64::try_from(v).map_err(|_| Error::Overflow))
                .transpose()
        })
        .await
    }

    async fn binary_search_serial_by_time(
        &self,
        table: &str,
        target_time_ms: i64,
    ) -> Result<Option<u64>> {
        let t = self.table(table)?;
        let at = DateTime::<Utc>::from_timestamp_millis(target_time_ms).ok_or(Error::Overflow)?;
        self.client.binary_search_serial_at(&t.schema, at).await
    }

    async fn created_at_ms_at_or_after_serial(
        &self,
        table: &str,
        serial: u64,
    ) -> Result<Option<i64>> {
        let t = self.table(table)?;
        Ok(self
            .client
            .created_at_at_or_after_serial(&t.schema, serial)
            .await?
            .map(|t| t.timestamp_millis()))
    }

    async fn max_watermark(&self, table: &str) -> Result<Option<i64>> {
        let t = self.table(table)?;
        let col_name = t.watermark.clone().ok_or_else(|| {
            Error::InvalidInput(format!("{table} has no watermark column configured"))
        })?;
        let col = t
            .schema
            .column(&col_name)
            .ok_or_else(|| Error::InvalidInput(format!("{table}: no column {col_name}")))?
            .clone();
        if dse_engine::WatermarkKind::of(&col.arrow_type)?.is_number() {
            let scale = dse_source_oracle::reader::number_watermark_scale(&col.arrow_type)?;
            let factor = 10i64.checked_pow(scale).ok_or(Error::Overflow)?;
            let sql = dse_source_oracle::sql::build_number_watermark_max_query(
                &t.schema.owner,
                &t.schema.table,
                &col.name,
            )?;
            // `MAX(wm) * 10^scale` is an integer below 10^18 for a NUMBER(p <= 18, scale).
            return self
                .with_conn(move |c| {
                    let v: Option<i64> = c.query_row_as(&sql, &[&factor]).map_err(err)?;
                    Ok(v)
                })
                .await;
        }
        let has_tz = col.oracle_type.has_explicit_tz();
        let tz = t.schema.timezone;
        let sql = format!(
            "SELECT MAX({}) FROM {}.{}",
            quote_ident(&col.name)?,
            quote_ident(&t.schema.owner)?,
            quote_ident(&t.schema.table)?
        );
        self.with_conn(move |c| {
            let v: Option<oracle::sql_type::Timestamp> = c.query_row_as(&sql, &[]).map_err(err)?;
            v.map(|ts| {
                Ok(oracle_timestamp_to_utc(&ts, has_tz, tz)?
                    .0
                    .timestamp_millis())
            })
            .transpose()
        })
        .await
    }

    /// ROWID splits are always cuttable (bounds are extended ROWIDs of one data object, and
    /// GSS cuts at block starts). Integer index splits only on the leading primary-key column
    /// of an index-organized table, whose key range scan is cheap per step; a view, a secondary
    /// index or a user-chosen column could scan the whole table per step.
    async fn split_cuts(&self, table: &str) -> Result<dse_engine::SplitCuts> {
        let t = self.table(table)?;
        let meta = self
            .client
            .table_metadata(&t.schema.owner, &t.schema.table)
            .await?;
        Ok(match meta.primary_key.first() {
            Some(pk) if meta.is_iot => {
                dse_engine::SplitCuts::RowIdAndIntIndex { column: pk.clone() }
            }
            _ => dse_engine::SplitCuts::RowId,
        })
    }

    async fn plan_snapshot_splits(
        &self,
        job_id: u64,
        table: &str,
        target_splits: usize,
    ) -> Result<Vec<Split>> {
        let t = self.table(table)?;
        let meta = self
            .client
            .table_metadata(&t.schema.owner, &t.schema.table)
            .await?;
        let started = std::time::Instant::now();
        let seconds = std::env::var("DSE_PIPELINE_SNAPSHOT_PLAN_TIMEOUT_SECS")
            .unwrap_or_else(|_| "120".into())
            .parse::<u64>()
            .map_err(|_| Error::InvalidInput("invalid snapshot planning timeout".into()))?;
        if seconds == 0 {
            return Err(Error::InvalidInput(
                "snapshot planning timeout must be positive".into(),
            ));
        }
        let timeout = std::time::Duration::from_secs(seconds);
        let requests = dse_source_oracle::planner::build_snapshot_plan_requests(
            &meta,
            job_id,
            table,
            target_splits.max(1),
            timeout,
        );
        let requests = dse_source_oracle::planner::apply_chunk_override(
            requests,
            t.chunk.method,
            t.chunk.column.as_deref(),
        );
        let mut splits = run_plan_fallbacks(table, &meta, &requests, |req| {
            let client = self.client.clone();
            let meta = meta.clone();
            let req = req.clone();
            async move { client.plan_chunks(&meta, &req).await }
        })
        .await?;
        tracing::info!(
            table,
            planning_seconds = started.elapsed().as_secs_f64(),
            splits = splits.len(),
            "snapshot planning complete"
        );
        for s in &mut splits {
            s.table = table.to_string();
        }
        Ok(splits)
    }

    async fn reconcile_cdc_distinct_count(
        &self,
        table: &str,
        from_serial: u64,
        to_serial: u64,
    ) -> Result<u64> {
        let (cdc, serial, op) = self.cdc_target(table)?;
        let sql = format!(
            "SELECT COUNT(*) FROM (SELECT DISTINCT {serial}, {op} FROM {cdc} \
             WHERE {serial} BETWEEN :1 AND :2)"
        );
        let lo = i64::try_from(from_serial).map_err(|_| Error::Overflow)?;
        let hi = i64::try_from(to_serial).map_err(|_| Error::Overflow)?;
        self.with_conn(move |c| {
            let n: i64 = c.query_row_as(&sql, &[&lo, &hi]).map_err(err)?;
            u64::try_from(n).map_err(|_| Error::Overflow)
        })
        .await
    }

    fn current_time_ms(&self) -> i64 {
        Utc::now().timestamp_millis()
    }

    fn supports_grouped_probe(&self) -> bool {
        self.grouped_probe
            .load(std::sync::atomic::Ordering::Relaxed)
    }

    async fn probe_changes(&self, tables: &[ProbeRequest]) -> Result<BTreeMap<String, ProbeMax>> {
        let mut serial = Vec::new();
        let mut time = Vec::new();
        for req in tables {
            let t = self.table(&req.table)?;
            let cdc = t.schema.cdc_table()?;
            if req.time_mode != cdc.is_time_mode() {
                return Err(Error::InvalidInput(format!(
                    "table {} changed its capture mode; probe again",
                    req.table
                )));
            }
            if req.time_mode {
                time.push(TimeChangeProbeTarget::new(
                    req.table.clone(),
                    cdc.owner.clone(),
                    cdc.table.clone(),
                    cdc.columns.created_at.clone(),
                    cdc.created_at_type.clone(),
                ));
            } else {
                let mut target =
                    ChangeProbeTarget::new(req.table.clone(), cdc.owner.clone(), cdc.table.clone());
                target.serial_column = cdc.columns.serial_id.clone();
                serial.push(target);
            }
        }
        let mut out = BTreeMap::new();
        for (tag, max) in self.client.change_probe(&serial, MAX_PROBE_GROUP).await? {
            out.insert(tag, ProbeMax::Serial(max));
        }
        for (tag, max) in self
            .client
            .time_change_probe(&time, MAX_PROBE_GROUP)
            .await?
        {
            out.insert(tag, ProbeMax::Time(max));
        }
        Ok(out)
    }

    fn time_column(&self, table: &str) -> Result<Option<dse_engine::TimeColumn>> {
        Ok(crate::schema::source_time_column(
            &self.table(table)?.schema,
        ))
    }

    async fn time_probe(&self, table: &str) -> Result<TimeProbe> {
        let t = self.time_table(table)?;
        let (db_now_micros, max_created_micros) = self.client.time_cdc_probe(&t.schema).await?;
        Ok(TimeProbe {
            db_now_micros,
            max_created_micros,
        })
    }

    async fn read_time_range(&self, table: &str, lo: i64, hi: i64) -> Result<Vec<RecordBatch>> {
        let t = self.time_table(table)?;
        let batches = self.client.read_time_cdc_range(&t.schema, lo, hi).await?;
        Ok(time_batches(table, batches))
    }

    async fn estimate_time_range(&self, table: &str, lo: i64, hi: i64, cap: u64) -> Result<u64> {
        let t = self.time_table(table)?;
        let cap = usize::try_from(cap.max(1)).map_err(|_| Error::Overflow)?;
        self.client
            .estimate_time_cdc_range_count(&t.schema, lo, hi, cap)
            .await
    }

    async fn time_bucket_counts(
        &self,
        table: &str,
        lo: i64,
        hi: i64,
    ) -> Result<BTreeMap<i64, u64>> {
        let t = self.time_table(table)?;
        let rows = self
            .client
            .read_time_cdc_bucket_counts(&t.schema, lo, hi, TIME_CAPTURE_BUCKET.as_secs())
            .await?;
        Ok(rows.into_iter().collect())
    }

    async fn time_rowids(
        &self,
        table: &str,
        lo: i64,
        hi: i64,
        limit: usize,
    ) -> Result<TimeRowidPage> {
        let t = self.time_table(table)?;
        let page = self
            .client
            .read_time_cdc_rowids(&t.schema, lo, hi, limit)
            .await?;
        Ok(TimeRowidPage {
            rowids: page.rowids,
            truncated: page.truncated,
        })
    }

    async fn read_time_rowids(&self, table: &str, rowids: &[String]) -> Result<Vec<RecordBatch>> {
        let t = self.time_table(table)?;
        let batches = self
            .client
            .read_time_cdc_by_rowids(&t.schema, rowids)
            .await?;
        Ok(time_batches(table, batches))
    }
}

/// The record batches of time-mode reads; DST-ambiguous timestamps (naive `TIMESTAMP`
/// created-at columns in the fall-back hour) are logged, the sweep re-checks those buckets.
fn time_batches(table: &str, batches: Vec<TimeCdcBatch>) -> Vec<RecordBatch> {
    batches
        .into_iter()
        .map(|b| {
            if !b.dst_warnings.is_empty() {
                dse_engine::ops_metrics::record_time_dst_ambiguous(
                    table,
                    b.dst_warnings.len() as u64,
                );
                tracing::warn!(
                    table,
                    rows = b.dst_warnings.len(),
                    "time capture read DST-ambiguous created-at values"
                );
            }
            b.batch
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn split(payload: SplitPayload) -> Split {
        Split {
            id: 7,
            job_id: 1,
            table: "t".into(),
            partition: None,
            payload,
            estimated_rows: None,
        }
    }

    #[test]
    fn watermark_ms_become_rfc3339() {
        let s = translate(
            &split(SplitPayload::Watermark {
                lower: Some(json!(1_766_000_000_000_i64)),
                upper: Some(json!(1_766_000_060_000_i64)),
            }),
            false,
        )
        .unwrap();
        assert_eq!(
            s.payload,
            SplitPayload::Watermark {
                lower: Some(json!("2025-12-17T19:33:20+00:00")),
                upper: Some(json!("2025-12-17T19:34:20+00:00")),
            }
        );
        let open = translate(
            &split(SplitPayload::Watermark {
                lower: None,
                upper: Some(json!(0)),
            }),
            false,
        )
        .unwrap();
        assert_eq!(
            open.payload,
            SplitPayload::Watermark {
                lower: Some(json!("1900-01-01T00:00:00+00:00")),
                upper: Some(json!("1970-01-01T00:00:00+00:00")),
            }
        );
        let serial = split(SplitPayload::Serial {
            lower: Some(1),
            upper: None,
        });
        assert_eq!(translate(&serial, false).unwrap(), serial);
    }

    #[test]
    fn numeric_watermark_bounds_stay_integer_positions() {
        let s = translate(
            &split(SplitPayload::Watermark {
                lower: Some(json!(-1_250)),
                upper: Some(json!(98_765)),
            }),
            true,
        )
        .unwrap();
        assert_eq!(
            s.payload,
            SplitPayload::Watermark {
                lower: Some(json!(-1_250)),
                upper: Some(json!(98_765)),
            }
        );
        let open = translate(
            &split(SplitPayload::Watermark {
                lower: None,
                upper: Some(json!(7)),
            }),
            true,
        )
        .unwrap();
        assert_eq!(
            open.payload,
            SplitPayload::Watermark {
                lower: Some(json!(-dse_engine::NUMBER_WATERMARK_LIMIT)),
                upper: Some(json!(7)),
            }
        );
        // A time bound on a numeric table is refused, never guessed.
        assert!(
            translate(
                &split(SplitPayload::Watermark {
                    lower: Some(json!("2026-01-01T00:00:00Z")),
                    upper: None,
                }),
                true,
            )
            .is_err()
        );
    }
}

/// Run ordered snapshot plan requests (`Extents` -> `SampleBlock` -> optional `IndexFfs`,
/// or `SampleBlock` -> `Histogram` -> optional `IndexFfs` for IOTs/views), falling through
/// on error or when `Extents` returns a single split for a large table.
async fn run_plan_fallbacks<F, Fut>(
    table: &str,
    meta: &dse_source_oracle::TableMeta,
    requests: &[PlanRequest],
    mut run: F,
) -> Result<Vec<Split>>
where
    F: FnMut(&PlanRequest) -> Fut,
    Fut: std::future::Future<Output = Result<Vec<Split>>>,
{
    let mut last_err = None;
    for (idx, req) in requests.iter().enumerate() {
        let has_next = idx + 1 < requests.len();
        match run(req).await {
            Ok(splits) => {
                if has_next
                    && req.method == dse_source_oracle::ChunkMethod::Extents
                    && splits.len() <= 1
                    && meta
                        .stats
                        .num_rows
                        .is_some_and(|n| n > dse_source_oracle::planner::DEFAULT_MAX_ROWS_PER_SPLIT)
                {
                    tracing::warn!(
                        table,
                        "extents planning returned a single split on a large table; falling back"
                    );
                    continue;
                }
                return Ok(splits);
            }
            Err(error) => {
                if has_next {
                    tracing::warn!(
                        table,
                        method = ?req.method,
                        %error,
                        "snapshot planning method failed; trying fallback"
                    );
                }
                last_err = Some(error);
            }
        }
    }
    Err(last_err.unwrap_or_else(|| Error::InvalidInput("no snapshot plan methods".into())))
}

#[cfg(test)]
mod plan_fallback_tests {
    use super::*;
    use dse_source_oracle::{ChunkMethod, TableMeta, TableStats};

    fn split(id: u64) -> Split {
        Split {
            id,
            job_id: 1,
            table: "t".into(),
            partition: None,
            payload: SplitPayload::Serial {
                lower: None,
                upper: None,
            },
            estimated_rows: None,
        }
    }

    fn meta_with_rows(rows: u64) -> TableMeta {
        TableMeta {
            owner: "MFG".into(),
            table_name: "BIG".into(),
            is_view: false,
            is_iot: false,
            partitioned: false,
            columns: vec![],
            primary_key: vec![],
            unique_keys: vec![],
            indexes: vec![],
            partitions: vec![],
            stats: TableStats {
                num_rows: Some(rows),
                blocks: Some(1000),
                avg_row_len: Some(64),
                last_analyzed: None,
            },
        }
    }

    #[tokio::test]
    async fn fallback_runs_on_error_or_unsplit_extents_and_propagates_timeout() {
        let meta = meta_with_rows(500_000_000);
        let timeout = std::time::Duration::from_secs(90);
        let reqs =
            dse_source_oracle::planner::build_snapshot_plan_requests(&meta, 1, "t", 8, timeout);
        assert_eq!(reqs.len(), 2);
        assert_eq!(reqs[0].method, ChunkMethod::Extents);
        assert_eq!(reqs[1].method, ChunkMethod::SampleBlock);

        // Extents error -> falls back to SampleBlock with timeout intact.
        let mut seen = Vec::new();
        let got = run_plan_fallbacks("t", &meta, &reqs, |r| {
            seen.push((r.method, r.timeout));
            let method = r.method;
            async move {
                if method == ChunkMethod::Extents {
                    Err(Error::Backend("ORA-00942 DBA_EXTENTS".into()))
                } else {
                    Ok(vec![split(7), split(8)])
                }
            }
        })
        .await
        .unwrap();
        assert_eq!(got.iter().map(|s| s.id).collect::<Vec<_>>(), vec![7, 8]);
        assert_eq!(
            seen,
            vec![
                (ChunkMethod::Extents, Some(timeout)),
                (ChunkMethod::SampleBlock, Some(timeout))
            ]
        );

        // Extents returning only 1 split on a 500M-row table -> falls back to SampleBlock.
        let mut seen2 = Vec::new();
        let got2 = run_plan_fallbacks("t", &meta, &reqs, |r| {
            seen2.push(r.method);
            let method = r.method;
            async move {
                if method == ChunkMethod::Extents {
                    Ok(vec![split(1)])
                } else {
                    Ok(vec![split(2), split(3)])
                }
            }
        })
        .await
        .unwrap();
        assert_eq!(got2.iter().map(|s| s.id).collect::<Vec<_>>(), vec![2, 3]);
        assert_eq!(seen2, vec![ChunkMethod::Extents, ChunkMethod::SampleBlock]);

        // Extents returning multiple splits -> SampleBlock is not run.
        let got3 = run_plan_fallbacks("t", &meta, &reqs, |r| {
            let method = r.method;
            async move {
                if method == ChunkMethod::Extents {
                    Ok(vec![split(1), split(2)])
                } else {
                    panic!("fallback must not run when Extents succeeds with multiple splits")
                }
            }
        })
        .await
        .unwrap();
        assert_eq!(got3.len(), 2);
    }
}
