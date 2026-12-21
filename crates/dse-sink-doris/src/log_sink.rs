//! `LogSink` on Stream Load (docs/schema.md 2).
//!
//! Each `LogBatch` is encoded as JSON lines: metadata columns at the top level under their
//! physical names, source columns in the `json_payload` object under their source names, in
//! the payload contract that [`crate::apply`] reads back with `CAST`:
//!
//! * integers are JSON numbers; `LARGEINT` (`seq`) and decimals are JSON strings holding the
//!   exact decimal text (no float rounding);
//! * timestamps are UTC text `YYYY-MM-DD HH:MM:SS.ffffff`, dates `YYYY-MM-DD`;
//! * NULL is JSON `null`, never an empty string.
//!
//! Every batch is one two-phase Stream Load with a fresh label per attempt
//! (`{table}_{batch}_{uuid}`): the load is precommitted, then committed; if the commit fails
//! the transaction is aborted and the error returned, so the engine retries the batch (the
//! log is at-least-once and the apply deduplicates). Doris memory-limit failures are
//! reported with [`OOM_ERROR_TAG`] so the engine's AIMD halves the batch.
use crate::{
    Doris, Format, LoadMode,
    apply::{Bindings, TableBinding},
};
use arrow::{
    array::{Array, Float32Array, Float64Array},
    datatypes::{DataType, TimeUnit},
    record_batch::RecordBatch,
};
use async_trait::async_trait;
use chrono::DateTime;
use dse_core::{Error, Result, meta_columns::MetaColumn};
use dse_engine::{
    Datum, TableSchema,
    row::datum_at,
    traits::{LogBatch, LogSink, LogWriteReceipt, OOM_ERROR_TAG},
};
use mysql_async::prelude::Queryable;
use serde_json::{Map, Number, Value};
use std::sync::atomic::Ordering;
use std::time::{Duration, Instant};

fn err(e: impl std::fmt::Display) -> Error {
    Error::Backend(e.to_string())
}

/// Tag added to Doris BE `-235` / too-many-versions errors so the CDC stream backs off with
/// jitter (letting BE cumulative compaction catch up) without shrinking AIMD batch size.
pub const TOO_MANY_VERSIONS_TAG: &str = "TOO_MANY_VERSIONS";

/// Whether `e` is a Doris BE `-235` too-many-tablet-versions compaction pressure error.
pub fn is_too_many_versions_error(e: &Error) -> bool {
    let Error::Backend(text) = e else {
        return false;
    };
    let lower = text.to_ascii_lowercase();
    lower.contains("too_many_versions")
        || lower.contains("too many versions")
        || lower.contains("too many tablet versions")
        || lower.contains("errcode = -235")
        || lower.contains("code=-235")
        || lower.contains("[-235]")
        || lower.contains("[e-235]")
        || lower.contains(" -235 ")
        || lower.contains("(-235)")
}

/// Doris memory-limit and compaction-pressure failures, tagged so the engine's AIMD and stream
/// backoff handle them appropriately.
pub fn map_load_error(e: Error) -> Error {
    let Error::Backend(text) = &e else { return e };
    let lower = text.to_ascii_lowercase();
    let oom = [
        "mem_limit_exceeded",
        "memory limit exceeded",
        "exceed memory limit",
        "memory exceed",
        "memory check failed",
        "memory_limit_exceeded",
    ]
    .iter()
    .any(|p| lower.contains(p));
    if oom && !text.contains(OOM_ERROR_TAG) {
        return Error::Backend(format!("{OOM_ERROR_TAG}: {text}"));
    }
    if is_too_many_versions_error(&e) && !text.contains(TOO_MANY_VERSIONS_TAG) {
        return Error::Backend(format!("{TOO_MANY_VERSIONS_TAG}: {text}"));
    }
    e
}

/// Microseconds since the Unix epoch for a timestamp value of `unit`.
fn to_micros(v: i64, unit: &TimeUnit) -> i64 {
    match unit {
        TimeUnit::Second => v.saturating_mul(1_000_000),
        TimeUnit::Millisecond => v.saturating_mul(1_000),
        TimeUnit::Microsecond => v,
        TimeUnit::Nanosecond => v.div_euclid(1_000),
    }
}

/// UTC text `YYYY-MM-DD HH:MM:SS.ffffff`.
pub fn timestamp_text(micros: i64) -> Result<String> {
    Ok(DateTime::from_timestamp_micros(micros)
        .ok_or_else(|| Error::InvalidInput(format!("timestamp {micros} us out of range")))?
        .format("%Y-%m-%d %H:%M:%S%.6f")
        .to_string())
}

/// Exact decimal text of an unscaled value.
pub fn decimal_text(value: i128, scale: i8) -> String {
    if scale <= 0 {
        return (value * 10i128.pow(u32::from(scale.unsigned_abs()))).to_string();
    }
    let p = 10i128.pow(scale as u32);
    let sign = if value < 0 { "-" } else { "" };
    format!(
        "{sign}{}.{:0width$}",
        (value / p).unsigned_abs(),
        (value % p).unsigned_abs(),
        width = scale as usize
    )
}

/// One cell in the payload contract.
pub fn cell_json(array: &dyn Array, i: usize) -> Result<Value> {
    if array.is_null(i) {
        return Ok(Value::Null);
    }
    let float = |f: f64| {
        Number::from_f64(f)
            .map(Value::Number)
            .ok_or_else(|| Error::InvalidInput(format!("non-finite float {f} in payload")))
    };
    match array.data_type() {
        DataType::Float32 => {
            return float(f64::from(
                array
                    .as_any()
                    .downcast_ref::<Float32Array>()
                    .ok_or_else(|| err("float32"))?
                    .value(i),
            ));
        }
        DataType::Float64 => {
            return float(
                array
                    .as_any()
                    .downcast_ref::<Float64Array>()
                    .ok_or_else(|| err("float64"))?
                    .value(i),
            );
        }
        _ => {}
    }
    Ok(match datum_at(array, i)? {
        Datum::Null => Value::Null,
        Datum::Bool(b) => Value::Bool(b),
        Datum::Int(v) => Value::from(v),
        Datum::UInt(v) => Value::from(v),
        Datum::Str(s) => Value::String(s),
        Datum::Decimal { value, scale } => Value::String(decimal_text(value, scale)),
        Datum::Timestamp(v) => {
            let DataType::Timestamp(unit, _) = array.data_type() else {
                return Err(err("timestamp datum from a non-timestamp column"));
            };
            Value::String(timestamp_text(to_micros(v, unit))?)
        }
        Datum::Date(d) => {
            Value::String(timestamp_text(i64::from(d) * 86_400_000_000)?[..10].to_string())
        }
    })
}

/// JSON lines for a log batch: metadata on top, source values under `json_payload`.
pub fn encode_log(schema: &TableSchema, data: &RecordBatch) -> Result<Vec<u8>> {
    let expected = schema.log_arrow_schema();
    if data.schema().fields() != expected.fields() {
        return Err(Error::InvalidInput(format!(
            "log batch layout does not match table {}",
            schema.table
        )));
    }
    let n_source = schema.columns.len();
    let payload_name = schema.meta_name(MetaColumn::JsonPayload).to_string();
    let fields = data.schema();
    let mut out = Vec::with_capacity(data.num_rows() * 256);
    for i in 0..data.num_rows() {
        let mut payload = Map::new();
        let mut top = Map::new();
        for (j, (field, col)) in fields.fields().iter().zip(data.columns()).enumerate() {
            let v = cell_json(col.as_ref(), i)?;
            if j < n_source {
                payload.insert(field.name().clone(), v);
            } else {
                top.insert(field.name().clone(), v);
            }
        }
        top.insert(payload_name.clone(), Value::Object(payload));
        serde_json::to_writer(&mut out, &Value::Object(top)).map_err(err)?;
        out.push(b'\n');
    }
    Ok(out)
}

/// JSON lines with one top-level key per column (raw writes).
pub fn encode_flat(data: &RecordBatch) -> Result<Vec<u8>> {
    let fields = data.schema();
    let mut out = Vec::with_capacity(data.num_rows() * 256);
    for i in 0..data.num_rows() {
        let mut top = Map::new();
        for (field, col) in fields.fields().iter().zip(data.columns()) {
            top.insert(field.name().clone(), cell_json(col.as_ref(), i)?);
        }
        serde_json::to_writer(&mut out, &Value::Object(top)).map_err(err)?;
        out.push(b'\n');
    }
    Ok(out)
}

/// Stream Load into a table with two-phase commit; aborts the transaction if the commit fails.
pub(crate) async fn load_2pc(
    doris: &Doris,
    db: &str,
    table: &str,
    batch_id: u64,
    body: Vec<u8>,
) -> Result<()> {
    load_2pc_guarded(doris, db, table, batch_id, body, None).await
}

pub(crate) async fn load_2pc_guarded(
    doris: &Doris,
    db: &str,
    table: &str,
    batch_id: u64,
    body: Vec<u8>,
    guard: Option<&dse_engine::write_gate::WriteGuard>,
) -> Result<()> {
    let timer = dse_engine::timing::Timer::start(dse_engine::timing::Stage::DorisGateWait);
    // Keep a slot from before precommit through visibility or terminal error.
    let _slot = doris.transactions.acquire().await.map_err(err)?;
    drop(timer);
    if let Some(guard) = guard {
        guard.check()?;
    }
    let timer = dse_engine::timing::Timer::start(dse_engine::timing::Stage::StreamLoad);
    let res = doris
        .load(
            db,
            table,
            batch_id,
            Format::JsonLines,
            LoadMode::TwoPhase,
            body,
        )
        .await
        .map_err(map_load_error)?;
    drop(timer);
    let txn = res
        .transaction
        .ok_or_else(|| err(format!("two-phase load {} returned no TxnId", res.label)))?;
    if let Some(guard) = guard
        && let Err(e) = guard.check()
    {
        let _ = doris.finish_transaction(db, txn, false).await;
        return Err(e);
    }
    let timer = dse_engine::timing::Timer::start(dse_engine::timing::Stage::Commit2pc);
    if let Err(e) = doris.finish_transaction(db, txn, true).await {
        let _ = doris.finish_transaction(db, txn, false).await;
        return Err(map_load_error(e));
    }
    drop(timer);
    let started = Instant::now();
    let result = wait_visible(doris, db, txn).await;
    let sample = started.elapsed().as_millis().min(60_000) as usize;
    // Smooth over recent completions across all tables on this client.
    let _ = doris
        .visibility_ms
        .fetch_update(Ordering::Relaxed, Ordering::Relaxed, |old| {
            Some((7 * old + sample) / 8)
        });
    result
}

fn flush_hint(ms: usize) -> Duration {
    // Keep small batches at most one smoothed publish interval apart,
    // bounded even when another table times out on the same client.
    if ms <= 500 {
        Duration::ZERO
    } else {
        Duration::from_millis(ms.min(2_000) as u64)
    }
}

/// Initial delay floor before the first `SHOW TRANSACTION` poll (`100 ms`), scaled up to
/// `1 s` from the smoothed publish latency, then backed off exponentially up to `2 s`.
const WAIT_VISIBLE_MIN_INITIAL_MS: usize = 100;
const WAIT_VISIBLE_MAX_INITIAL_MS: usize = 1_000;
const WAIT_VISIBLE_MAX_BACKOFF: Duration = Duration::from_secs(2);
const WAIT_VISIBLE_DEADLINE: Duration = Duration::from_secs(60);

async fn wait_visible_with<F, Fut>(visibility_ms: usize, txn: u64, mut poll_status: F) -> Result<()>
where
    F: FnMut() -> Fut,
    Fut: std::future::Future<Output = Result<Option<String>>>,
{
    let deadline = tokio::time::Instant::now() + WAIT_VISIBLE_DEADLINE;
    let initial = Duration::from_millis(
        (visibility_ms / 2).clamp(WAIT_VISIBLE_MIN_INITIAL_MS, WAIT_VISIBLE_MAX_INITIAL_MS) as u64,
    );
    tokio::time::sleep(initial).await;
    let mut delay = initial.max(Duration::from_millis(WAIT_VISIBLE_MIN_INITIAL_MS as u64));
    loop {
        let status = poll_status().await?;
        match status.as_deref() {
            Some("VISIBLE") => return Ok(()),
            Some("ABORTED") => return Err(err(format!("transaction {txn} aborted"))),
            _ if tokio::time::Instant::now() >= deadline => {
                return Err(err(format!(
                    "transaction {txn} not visible after 60 s (status {status:?})"
                )));
            }
            _ => {
                tokio::time::sleep(delay).await;
                delay = (delay * 2).min(WAIT_VISIBLE_MAX_BACKOFF);
            }
        }
    }
}

/// A committed transaction is published asynchronously; the engine applies a batch right
/// after writing it, so wait until the rows are visible.
pub(crate) async fn wait_visible(doris: &Doris, db: &str, txn: u64) -> Result<()> {
    let _timer = dse_engine::timing::Timer::start(dse_engine::timing::Stage::WaitVisible);
    let sql = format!(
        "SHOW TRANSACTION FROM {} WHERE ID = {txn}",
        crate::sql::identifier(db)?
    );
    let vis_ms = doris.visibility_ms.load(Ordering::Relaxed);
    wait_visible_with(vis_ms, txn, || {
        let doris = doris.clone();
        let sql = sql.clone();
        async move {
            let mut conn = doris.sql.get_conn().await.map_err(err)?;
            let rows: Vec<mysql_async::Row> = conn.query(&sql).await.map_err(err)?;
            drop(conn); // Never hold a SQL connection during the retry sleep.
            Ok(rows
                .first()
                .and_then(|r| r.get_opt::<String, _>("TransactionStatus"))
                .and_then(|v| v.ok()))
        }
    })
    .await
}

/// [`LogSink`] on a real Doris cluster.
pub struct DorisLogSink {
    doris: Doris,
    bindings: Bindings,
}

impl DorisLogSink {
    pub fn new(doris: Doris, bindings: Bindings) -> Self {
        Self { doris, bindings }
    }

    async fn first_u64(&self, sql: String) -> Result<u64> {
        let mut conn = self.doris.sql.get_conn().await.map_err(err)?;
        let v: Option<Option<u64>> = conn.query_first(sql).await.map_err(err)?;
        Ok(v.flatten().unwrap_or(0))
    }
}

fn col(b: &TableBinding, c: MetaColumn) -> Result<String> {
    crate::sql::identifier(b.schema.meta_name(c))
}

pub fn max_batch_id_sql(b: &TableBinding) -> Result<String> {
    Ok(format!(
        "SELECT MAX({}) FROM {}",
        col(b, MetaColumn::BatchId)?,
        b.log()?
    ))
}

pub fn max_serial_sql(b: &TableBinding, epoch: u32) -> Result<String> {
    Ok(format!(
        "SELECT MAX({}) FROM {} WHERE {} = {epoch}",
        col(b, MetaColumn::SerialId)?,
        b.log()?,
        col(b, MetaColumn::Epoch)?
    ))
}

pub fn batch_ids_since_sql(b: &TableBinding, since_ms: i64) -> Result<String> {
    let ts = timestamp_text(since_ms.saturating_mul(1000))?;
    Ok(format!(
        "SELECT DISTINCT {bt} FROM {} WHERE {} >= '{}' AND {} >= '{ts}' ORDER BY {bt}",
        b.log()?,
        col(b, MetaColumn::CdcDate)?,
        &ts[..10],
        col(b, MetaColumn::CdcCreatedAt)?,
        bt = col(b, MetaColumn::BatchId)?,
    ))
}

#[async_trait]
impl LogSink for DorisLogSink {
    fn flush_interval_hint(&self) -> Duration {
        if self.doris.adaptive_flush {
            flush_hint(self.doris.visibility_ms.load(Ordering::Relaxed))
        } else {
            Duration::ZERO
        }
    }

    async fn write_log(&self, batch: &LogBatch) -> Result<LogWriteReceipt> {
        let b = self.bindings.get(&batch.table)?;
        if batch.num_rows() > 0 {
            let body = encode_log(&batch.schema, &batch.data)?;
            load_2pc(&self.doris, &b.log_db, &b.log_table, batch.batch_id, body).await?;
        }
        Ok(LogWriteReceipt {
            batch_id: batch.batch_id,
            rows_written: batch.num_rows() as u64,
        })
    }

    async fn max_batch_id(&self, table: &str) -> Result<u64> {
        self.first_u64(max_batch_id_sql(&self.bindings.get(table)?)?)
            .await
    }

    async fn max_serial_for_epoch(&self, table: &str, epoch: u32) -> Result<u64> {
        self.first_u64(max_serial_sql(&self.bindings.get(table)?, epoch)?)
            .await
    }

    async fn batch_ids_since(&self, table: &str, since_ms: i64) -> Result<Vec<u64>> {
        let sql = batch_ids_since_sql(&self.bindings.get(table)?, since_ms)?;
        let mut conn = self.doris.sql.get_conn().await.map_err(err)?;
        conn.query(sql).await.map_err(err)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow::array::{
        Date32Array, Decimal128Array, Int64Array, StringArray, TimestampMicrosecondArray,
        TimestampSecondArray,
    };
    use dse_engine::testkit::{lot_schema, lot_schema_with_meta, renamed_meta};
    use std::sync::Arc;

    #[tokio::test]
    async fn fixed_flush_ignores_visibility_without_changing_transaction_budget() {
        let client = Doris::with_connection_limit(
            "localhost",
            9030,
            "test",
            "",
            Duration::from_secs(1),
            Duration::from_secs(1),
            2,
        )
        .unwrap();
        client.visibility_ms.store(2_000, Ordering::Relaxed);
        let adaptive = DorisLogSink::new(client.clone(), Bindings::default());
        let fixed = DorisLogSink::new(client.with_adaptive_flush(false), Bindings::default());
        assert_eq!(adaptive.flush_interval_hint(), Duration::from_secs(2));
        assert_eq!(fixed.flush_interval_hint(), Duration::ZERO);
        let slots = adaptive.doris.transactions.try_acquire_many(2).unwrap();
        assert!(fixed.doris.transactions.try_acquire().is_err());
        assert!(fixed.doris.http_permits.try_acquire().is_ok());
        drop(slots);
        assert_eq!(fixed.doris.transactions.available_permits(), 2);
    }

    #[test]
    fn publish_backoff_has_a_dead_zone_and_a_ceiling() {
        assert_eq!(flush_hint(400), Duration::ZERO);
        assert_eq!(flush_hint(1500), Duration::from_millis(1500));
        assert_eq!(flush_hint(60_000), Duration::from_secs(2));
    }

    #[test]
    fn payload_contract_cells() {
        let dec = Decimal128Array::from(vec![Some(-1_005), Some(12_345_678), None])
            .with_precision_and_scale(18, 3)
            .unwrap();
        assert_eq!(cell_json(&dec, 0).unwrap(), Value::String("-1.005".into()));
        assert_eq!(
            cell_json(&dec, 1).unwrap(),
            Value::String("12345.678".into())
        );
        assert_eq!(cell_json(&dec, 2).unwrap(), Value::Null);
        let s = StringArray::from(vec![Some(""), None]);
        assert_eq!(cell_json(&s, 0).unwrap(), Value::String(String::new()));
        assert_eq!(cell_json(&s, 1).unwrap(), Value::Null);
        let ts = TimestampMicrosecondArray::from(vec![1_766_000_000_123_456]).with_timezone("UTC");
        assert_eq!(
            cell_json(&ts, 0).unwrap(),
            Value::String("2025-12-17 19:33:20.123456".into())
        );
        let tsec = TimestampSecondArray::from(vec![86_400]);
        assert_eq!(
            cell_json(&tsec, 0).unwrap(),
            Value::String("1970-01-02 00:00:00.000000".into())
        );
        assert_eq!(
            cell_json(&Date32Array::from(vec![1]), 0).unwrap(),
            Value::String("1970-01-02".into())
        );
        assert_eq!(
            cell_json(&Int64Array::from(vec![i64::MAX]), 0).unwrap(),
            Value::from(i64::MAX)
        );
        assert!(cell_json(&Float64Array::from(vec![f64::NAN]), 0).is_err());
        assert_eq!(decimal_text(5, -2), "500");
        assert_eq!(decimal_text(-5, 2), "-0.05");
    }

    #[test]
    fn oom_errors_carry_the_engine_tag() {
        let e = map_load_error(Error::Backend(
            "{\"Message\":\"[E-241]Memory limit exceeded: query 123\"}".into(),
        ));
        assert!(dse_engine::is_oom_error(&e), "{e}");
        let plain = map_load_error(Error::Backend("connection reset".into()));
        assert!(!dse_engine::is_oom_error(&plain));
        assert!(dse_engine::is_oom_error(&map_load_error(Error::Backend(
            "MEM_LIMIT_EXCEEDED".into()
        ))));
    }

    #[test]
    fn too_many_versions_235_errors_are_tagged_and_not_oom() {
        for raw in [
            r#"{"Status":"Fail","Message":"[E-235]failed to init rowset builder. too many versions for tablet 12345"}"#,
            "errCode = -235, detailMessage = too many tablet versions",
            "[-235] failed to load",
        ] {
            let mapped = map_load_error(Error::Backend(raw.into()));
            assert!(is_too_many_versions_error(&mapped), "{mapped}");
            assert!(
                mapped.to_string().contains(TOO_MANY_VERSIONS_TAG),
                "{mapped}"
            );
            assert!(!dse_engine::is_oom_error(&mapped), "{mapped}");
        }
        let plain = map_load_error(Error::Backend("connection refused".into()));
        assert!(!is_too_many_versions_error(&plain));
    }

    #[tokio::test(start_paused = true)]
    async fn wait_visible_poll_count_is_bounded_and_starts_later() {
        use std::sync::atomic::AtomicUsize;

        // Typical 200 ms publish latency with cold visibility_ms=0: initial sleep is 100 ms,
        // second poll after +100 ms hits 200 ms -> <= 2 polls total (was 4-5 with 20 ms start).
        let start = tokio::time::Instant::now();
        let polls = Arc::new(AtomicUsize::new(0));
        let polls_cb = Arc::clone(&polls);
        wait_visible_with(0, 1, || {
            let polls_cb = Arc::clone(&polls_cb);
            async move {
                polls_cb.fetch_add(1, Ordering::SeqCst);
                if start.elapsed() >= Duration::from_millis(200) {
                    Ok(Some("VISIBLE".into()))
                } else {
                    Ok(Some("COMMITTED".into()))
                }
            }
        })
        .await
        .unwrap();
        assert_eq!(polls.load(Ordering::SeqCst), 2);

        // Warm visibility_ms=400 -> initial sleep 200 ms -> 1 single poll!
        let start2 = tokio::time::Instant::now();
        let polls2 = Arc::new(AtomicUsize::new(0));
        let polls2_cb = Arc::clone(&polls2);
        wait_visible_with(400, 2, || {
            let polls2_cb = Arc::clone(&polls2_cb);
            async move {
                polls2_cb.fetch_add(1, Ordering::SeqCst);
                if start2.elapsed() >= Duration::from_millis(200) {
                    Ok(Some("VISIBLE".into()))
                } else {
                    Ok(Some("COMMITTED".into()))
                }
            }
        })
        .await
        .unwrap();
        assert_eq!(polls2.load(Ordering::SeqCst), 1);

        // Slow 10 s publish: exponential backoff capped at 2 s keeps total polls <= 8.
        let start3 = tokio::time::Instant::now();
        let polls3 = Arc::new(AtomicUsize::new(0));
        let polls3_cb = Arc::clone(&polls3);
        wait_visible_with(0, 3, || {
            let polls3_cb = Arc::clone(&polls3_cb);
            async move {
                polls3_cb.fetch_add(1, Ordering::SeqCst);
                if start3.elapsed() >= Duration::from_secs(10) {
                    Ok(Some("VISIBLE".into()))
                } else {
                    Ok(Some("COMMITTED".into()))
                }
            }
        })
        .await
        .unwrap();
        // Slow 10 s publish: 0.1, 0.2, 0.4, 0.8, 1.6, 3.2, 5.2, 7.2, 9.2, 11.2 s -> 10 polls
        // (vs ~25 polls with the previous 20 ms -> 500 ms schedule).
        let total = polls3.load(Ordering::SeqCst);
        assert!(
            total <= 10,
            "expected <= 10 SHOW TRANSACTION polls over 10 s with 2 s cap, got {total}"
        );
    }

    #[test]
    fn query_golden() {
        let b = TableBinding::new(lot_schema("lot"), "log", "raw");
        assert_eq!(
            max_batch_id_sql(&b).unwrap(),
            "SELECT MAX(`__batch_id`) FROM `log`.`lot`"
        );
        let r = TableBinding::new(lot_schema_with_meta("lot", renamed_meta()), "log", "raw");
        assert_eq!(
            max_serial_sql(&r, 3).unwrap(),
            "SELECT MAX(`chg_serial`) FROM `log`.`lot` WHERE `chg_epoch` = 3"
        );
        assert_eq!(
            batch_ids_since_sql(&r, 86_400_123).unwrap(),
            "SELECT DISTINCT `chg_batch` FROM `log`.`lot` WHERE `__cdc_date` >= '1970-01-02' \
             AND `chg_at` >= '1970-01-02 00:00:00.123000' ORDER BY `chg_batch`"
        );
    }

    #[test]
    fn log_encoding_splits_metadata_and_payload() {
        let schema = lot_schema_with_meta("lot", renamed_meta());
        let rows = vec![dse_engine::testkit::lot_row("A", 4, 1_766_000_000_000, 1)];
        let src = dse_engine::testkit::rows_to_batch(&schema, &rows).unwrap();
        let data = schema
            .build_log_batch(
                src.columns().to_vec(),
                &dse_engine::payload::LogMeta {
                    serial_ids: &[7],
                    ops: &[dse_engine::CdcOp::Insert],
                    created_us: &[1_766_000_000_000_000],
                    seqs: &[dse_core::seq::encode(1, 7, 1).unwrap()],
                    log_ids: &[9],
                    src: "MFGA",
                    epoch: 1,
                    batch_id: 5,
                    split_id: None,
                    job_id: 2,
                    worker: "w",
                    label: "l",
                    extracted_at_us: 0,
                },
            )
            .unwrap();
        let line: Value = serde_json::from_slice(&encode_log(&schema, &data).unwrap()).unwrap();
        assert_eq!(line["chg_serial"], Value::from(7));
        assert_eq!(line["chg_op"], Value::String("I".into()));
        assert_eq!(
            line["chg_seq"],
            Value::String(dse_core::seq::encode(1, 7, 1).unwrap().to_string())
        );
        assert_eq!(line["__split_id"], Value::Null);
        assert_eq!(line["__cdc_date"], Value::String("2025-12-17".into()));
        let p = &line["json_payload"];
        assert_eq!(p["LOT_ID"], Value::String("A".into()));
        assert_eq!(p["NOTE"], Value::Null, "value % 4 == 0 is NULL");
        assert_eq!(p["QTY"], Value::String("4.000".into()));
        assert!(line.get("LOT_ID").is_none());
        let wrong = Arc::new(TableSchema::clone(&lot_schema("lot")));
        assert!(encode_log(&wrong, &data).is_err());
    }
}
