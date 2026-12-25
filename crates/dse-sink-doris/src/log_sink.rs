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
    array::{
        Array, ArrayRef, BooleanArray, Date32Array, Decimal128Array, Float32Array, Float64Array,
        Int8Array, Int16Array, Int32Array, Int64Array, LargeStringArray, StringArray,
        TimestampMicrosecondArray, TimestampMillisecondArray, TimestampNanosecondArray,
        TimestampSecondArray, UInt8Array, UInt16Array, UInt32Array, UInt64Array,
    },
    datatypes::{DataType, FieldRef, TimeUnit},
    record_batch::RecordBatch,
};
use async_trait::async_trait;
use chrono::{DateTime, NaiveDateTime};
use dse_core::sql_literal::{date_literal, datetime_literal};
use dse_core::{Error, Result, meta_columns::MetaColumn};
use dse_engine::{
    TableSchema,
    traits::{
        LogBatch, LogRangeStats, LogSink, LogWriteReceipt, OOM_ERROR_TAG, check_rowid_range_limit,
        rowid_range_truncated,
    },
};
use mysql_async::prelude::Queryable;
use serde::{Serialize, Serializer, ser::SerializeMap};
use serde_json::{Number, Value};
use std::cell::Cell;
use std::sync::Arc;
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

/// UTC instant of epoch microseconds, for typed SQL literals.
fn utc_naive(micros: i64) -> Result<NaiveDateTime> {
    DateTime::from_timestamp_micros(micros)
        .map(|d| d.naive_utc())
        .ok_or_else(|| Error::InvalidInput(format!("timestamp {micros} us out of range")))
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

/// UTC date text `YYYY-MM-DD` for an Arrow `Date32` (days since Unix epoch).
fn date_text(days: i32) -> Result<String> {
    let micros = i64::from(days) * 86_400_000_000;
    Ok(DateTime::from_timestamp_micros(micros)
        .ok_or_else(|| Error::InvalidInput(format!("timestamp {micros} us out of range")))?
        .format("%Y-%m-%d")
        .to_string())
}

/// Borrowed/minimal cell representation for direct streaming JSON serialization.
enum CellRef<'a> {
    Null,
    Bool(bool),
    Int(i64),
    UInt(u64),
    Float(f64),
    Str(&'a str),
    OwnedStr(String),
}

impl Serialize for CellRef<'_> {
    fn serialize<S: Serializer>(&self, serializer: S) -> std::result::Result<S::Ok, S::Error> {
        match self {
            CellRef::Null => serializer.serialize_unit(),
            CellRef::Bool(b) => serializer.serialize_bool(*b),
            CellRef::Int(v) => serializer.serialize_i64(*v),
            CellRef::UInt(v) => serializer.serialize_u64(*v),
            CellRef::Float(v) => serializer.serialize_f64(*v),
            CellRef::Str(s) => serializer.serialize_str(s),
            CellRef::OwnedStr(s) => serializer.serialize_str(s),
        }
    }
}

macro_rules! downcast_arr {
    ($arr:expr, $ty:ty) => {
        $arr.as_any()
            .downcast_ref::<$ty>()
            .ok_or_else(|| err(stringify!($ty)))?
    };
}

/// Read cell `i` of `array` without allocating a `serde_json::Value` tree.
fn cell_ref(array: &dyn Array, i: usize) -> Result<CellRef<'_>> {
    if array.is_null(i) {
        return Ok(CellRef::Null);
    }
    match array.data_type() {
        DataType::Boolean => Ok(CellRef::Bool(downcast_arr!(array, BooleanArray).value(i))),
        DataType::Int8 => Ok(CellRef::Int(
            downcast_arr!(array, Int8Array).value(i).into(),
        )),
        DataType::Int16 => Ok(CellRef::Int(
            downcast_arr!(array, Int16Array).value(i).into(),
        )),
        DataType::Int32 => Ok(CellRef::Int(
            downcast_arr!(array, Int32Array).value(i).into(),
        )),
        DataType::Int64 => Ok(CellRef::Int(downcast_arr!(array, Int64Array).value(i))),
        DataType::UInt8 => Ok(CellRef::Int(
            downcast_arr!(array, UInt8Array).value(i).into(),
        )),
        DataType::UInt16 => Ok(CellRef::Int(
            downcast_arr!(array, UInt16Array).value(i).into(),
        )),
        DataType::UInt32 => Ok(CellRef::Int(
            downcast_arr!(array, UInt32Array).value(i).into(),
        )),
        DataType::UInt64 => Ok(CellRef::UInt(downcast_arr!(array, UInt64Array).value(i))),
        DataType::Float32 => {
            let f = f64::from(downcast_arr!(array, Float32Array).value(i));
            if !f.is_finite() {
                return Err(Error::InvalidInput(format!(
                    "non-finite float {f} in payload"
                )));
            }
            Ok(CellRef::Float(f))
        }
        DataType::Float64 => {
            let f = downcast_arr!(array, Float64Array).value(i);
            if !f.is_finite() {
                return Err(Error::InvalidInput(format!(
                    "non-finite float {f} in payload"
                )));
            }
            Ok(CellRef::Float(f))
        }
        DataType::Utf8 => Ok(CellRef::Str(downcast_arr!(array, StringArray).value(i))),
        DataType::LargeUtf8 => Ok(CellRef::Str(
            downcast_arr!(array, LargeStringArray).value(i),
        )),
        DataType::Decimal128(_, scale) => Ok(CellRef::OwnedStr(decimal_text(
            downcast_arr!(array, Decimal128Array).value(i),
            *scale,
        ))),
        DataType::Timestamp(unit, _) => {
            let v = match unit {
                TimeUnit::Second => downcast_arr!(array, TimestampSecondArray).value(i),
                TimeUnit::Millisecond => downcast_arr!(array, TimestampMillisecondArray).value(i),
                TimeUnit::Microsecond => downcast_arr!(array, TimestampMicrosecondArray).value(i),
                TimeUnit::Nanosecond => downcast_arr!(array, TimestampNanosecondArray).value(i),
            };
            Ok(CellRef::OwnedStr(timestamp_text(to_micros(v, unit))?))
        }
        DataType::Date32 => Ok(CellRef::OwnedStr(date_text(
            downcast_arr!(array, Date32Array).value(i),
        )?)),
        other => Err(Error::InvalidInput(format!(
            "unsupported Arrow type {other} in payload"
        ))),
    }
}

/// One cell in the payload contract.
pub fn cell_json(array: &dyn Array, i: usize) -> Result<Value> {
    Ok(match cell_ref(array, i)? {
        CellRef::Null => Value::Null,
        CellRef::Bool(b) => Value::Bool(b),
        CellRef::Int(v) => Value::from(v),
        CellRef::UInt(v) => Value::from(v),
        CellRef::Float(f) => Number::from_f64(f)
            .map(Value::Number)
            .ok_or_else(|| Error::InvalidInput(format!("non-finite float {f} in payload")))?,
        CellRef::Str(s) => Value::String(s.to_string()),
        CellRef::OwnedStr(s) => Value::String(s),
    })
}

/// Streaming serializer for the nested `json_payload` object of a log row.
struct PayloadRow<'a> {
    fields: &'a [FieldRef],
    cols: &'a [ArrayRef],
    row: usize,
    err: &'a Cell<Option<Error>>,
}

impl Serialize for PayloadRow<'_> {
    fn serialize<S: Serializer>(&self, serializer: S) -> std::result::Result<S::Ok, S::Error> {
        let mut map = serializer.serialize_map(Some(self.fields.len()))?;
        for (field, col) in self.fields.iter().zip(self.cols) {
            match cell_ref(col.as_ref(), self.row) {
                Ok(v) => map.serialize_entry(field.name().as_str(), &v)?,
                Err(e) => {
                    self.err.set(Some(e));
                    return Err(serde::ser::Error::custom("cell error"));
                }
            }
        }
        map.end()
    }
}

/// JSON lines for a log batch: metadata on top, source values under `json_payload`.
///
/// Streams directly through `serde_json::Serializer` with zero `serde_json::Map` or
/// `Value::Object` allocations.
pub fn encode_log(schema: &TableSchema, data: &RecordBatch) -> Result<Vec<u8>> {
    let expected = schema.log_arrow_schema();
    if data.schema().fields() != expected.fields() {
        return Err(Error::InvalidInput(format!(
            "log batch layout does not match table {}",
            schema.table
        )));
    }
    let n_source = schema.columns.len();
    let payload_name = schema.meta_name(MetaColumn::JsonPayload);
    let rowid_name = schema.meta_name(MetaColumn::CdcRowid);
    let arrow_schema = data.schema();
    let all_fields = arrow_schema.fields();
    let all_cols = data.columns();
    let src_fields = &all_fields[..n_source];
    let src_cols = &all_cols[..n_source];
    let meta_fields = &all_fields[n_source..];
    let meta_cols = &all_cols[n_source..];

    let mut out = Vec::with_capacity(data.num_rows() * 256);
    let cell_err = Cell::new(None);
    for i in 0..data.num_rows() {
        let mut ser = serde_json::Serializer::new(&mut out);
        let mut top = ser
            .serialize_map(Some(meta_fields.len() + 1))
            .map_err(err)?;
        for (field, col) in meta_fields.iter().zip(meta_cols) {
            let v = cell_ref(col.as_ref(), i)?;
            // A NULL cdc_rowid (serial mode) is left out, not sent as `null`: Doris fills NULL
            // for a missing key, so log tables created before the column existed still load.
            if matches!(v, CellRef::Null) && field.name() == rowid_name {
                continue;
            }
            top.serialize_entry(field.name().as_str(), &v)
                .map_err(err)?;
        }
        let payload = PayloadRow {
            fields: src_fields,
            cols: src_cols,
            row: i,
            err: &cell_err,
        };
        if let Err(ser_err) = top.serialize_entry(payload_name, &payload) {
            if let Some(e) = cell_err.take() {
                return Err(e);
            }
            return Err(err(ser_err));
        }
        top.end().map_err(err)?;
        out.push(b'\n');
    }
    Ok(out)
}

/// JSON lines with one top-level key per column (raw writes).
///
/// Streams directly through `serde_json::Serializer` with zero `serde_json::Map` or
/// `Value::Object` allocations.
pub fn encode_flat(data: &RecordBatch) -> Result<Vec<u8>> {
    let arrow_schema = data.schema();
    let fields = arrow_schema.fields();
    let cols = data.columns();
    let mut out = Vec::with_capacity(data.num_rows() * 256);
    for i in 0..data.num_rows() {
        let mut ser = serde_json::Serializer::new(&mut out);
        let mut top = ser.serialize_map(Some(fields.len())).map_err(err)?;
        for (field, col) in fields.iter().zip(cols) {
            let v = cell_ref(col.as_ref(), i)?;
            top.serialize_entry(field.name().as_str(), &v)
                .map_err(err)?;
        }
        top.end().map_err(err)?;
        out.push(b'\n');
    }
    Ok(out)
}

/// Batches larger than this row count are encoded on Tokio's blocking thread pool so
/// synchronous JSON serialization never stalls async lease renewals or heartbeats.
pub(crate) const ENCODE_OFFLOAD_ROWS: usize = 1_000;

pub(crate) async fn encode_log_async(
    schema: Arc<TableSchema>,
    data: RecordBatch,
) -> Result<Vec<u8>> {
    if data.num_rows() > ENCODE_OFFLOAD_ROWS {
        tokio::task::spawn_blocking(move || encode_log(&schema, &data))
            .await
            .map_err(err)?
    } else {
        encode_log(&schema, &data)
    }
}

pub(crate) async fn encode_flat_async(data: RecordBatch) -> Result<Vec<u8>> {
    if data.num_rows() > ENCODE_OFFLOAD_ROWS {
        tokio::task::spawn_blocking(move || encode_flat(&data))
            .await
            .map_err(err)?
    } else {
        encode_flat(&data)
    }
}

/// Conservative upper-bound estimate of the JSON-lines body size for byte-budget reservation
/// before encoding.
pub(crate) fn estimate_json_bytes(data: &RecordBatch) -> usize {
    let rows = data.num_rows();
    if rows == 0 {
        return 0;
    }
    let key_overhead: usize = data
        .schema()
        .fields()
        .iter()
        .map(|f| f.name().len() + 6)
        .sum();
    data.get_array_memory_size()
        .saturating_add(rows.saturating_mul(key_overhead.saturating_add(32)))
        .max(1)
}

/// Row ranges `(offset, len)` that split `data` into Stream Loads of at most `max_rows` rows
/// and about `max_bytes` estimated JSON bytes each (GA-L2). One range when it already fits.
pub(crate) fn load_chunks(
    data: &RecordBatch,
    max_rows: usize,
    max_bytes: usize,
) -> Vec<(usize, usize)> {
    let rows = data.num_rows();
    if rows == 0 {
        return Vec::new();
    }
    let per_row = estimate_json_bytes(data).div_ceil(rows).max(1);
    let step = max_rows.min(max_bytes / per_row).max(1);
    (0..rows)
        .step_by(step)
        .map(|offset| (offset, step.min(rows - offset)))
        .collect()
}

/// Stream Load `data` in [`load_chunks`] of at most [`crate::MAX_STREAM_LOAD_ROWS`] rows and
/// [`crate::MAX_STREAM_LOAD_BYTES`] bytes, each one encoded only after its permits are held.
/// A failure after some chunks committed returns the error; the caller retries the whole
/// batch, which is safe because log rows are deduplicated by the apply and raw rows by the
/// merge-on-write sequence column.
#[allow(clippy::too_many_arguments)]
pub(crate) async fn load_batch<F, Fut>(
    doris: &Doris,
    db: &str,
    table: &str,
    batch_id: u64,
    mode: LoadMode,
    guard: Option<&dse_engine::write_gate::WriteGuard>,
    data: &RecordBatch,
    encode: F,
) -> Result<()>
where
    F: Fn(RecordBatch) -> Fut,
    Fut: std::future::Future<Output = Result<Vec<u8>>>,
{
    let rows = data.num_rows();
    let total = estimate_json_bytes(data);
    for (offset, len) in load_chunks(
        data,
        crate::MAX_STREAM_LOAD_ROWS,
        crate::MAX_STREAM_LOAD_BYTES,
    ) {
        let chunk = data.slice(offset, len);
        // A slice reports its parent's buffers, so scale the parent's estimate instead.
        let est = (total / rows.max(1)).saturating_mul(len).max(1);
        load_encoded(doris, db, table, batch_id, est, mode, guard, || {
            encode(chunk)
        })
        .await?;
    }
    Ok(())
}

/// Acquire `doris.transactions` and the worker-wide `stream_load_bytes` budget **before**
/// encoding, then Stream Load into a table. [`LoadMode::TwoPhase`]: labelled load, precommit,
/// commit (aborted if the commit fails or `guard` is lost), wait until visible.
/// [`LoadMode::Sync`]: group commit `sync_mode`, no label and no 2PC; Doris answers once the
/// group transaction is committed and visible (a `Publish Timeout` answer waits for it).
#[allow(clippy::too_many_arguments)]
pub(crate) async fn load_encoded<F, Fut>(
    doris: &Doris,
    db: &str,
    table: &str,
    batch_id: u64,
    estimated_bytes: usize,
    mode: LoadMode,
    guard: Option<&dse_engine::write_gate::WriteGuard>,
    encode: F,
) -> Result<()>
where
    F: FnOnce() -> Fut,
    Fut: std::future::Future<Output = Result<Vec<u8>>>,
{
    if !matches!(mode, LoadMode::TwoPhase | LoadMode::Sync) {
        return Err(Error::InvalidInput(format!(
            "unsupported load mode {mode:?} for {db}.{table}"
        )));
    }
    if matches!(mode, LoadMode::Sync) && guard.is_some() {
        // A guarded write must be able to abort before commit, which needs 2PC.
        return Err(Error::InvalidInput(
            "group commit sync loads cannot be guarded".into(),
        ));
    }
    let timer = dse_engine::timing::Timer::start(dse_engine::timing::Stage::DorisGateWait);
    // Keep a slot from before encoding through visibility or terminal error so at most
    // `doris_concurrency_limit` JSON bodies exist in RAM concurrently.
    let _slot = doris.transactions.acquire().await.map_err(err)?;
    if let Some(guard) = guard {
        guard.check()?;
    }
    // Clamp a single oversized batch to the total budget so it runs solo instead of deadlocking.
    let budget_permits = estimated_bytes.clamp(1, doris.stream_load_byte_budget) as u32;
    let byte_permit = doris
        .stream_load_bytes
        .acquire_many(budget_permits)
        .await
        .map_err(err)?;
    drop(timer);

    let body = encode().await?;
    #[cfg(test)]
    let _track = doris
        .encode_tracker
        .as_ref()
        .map(|t| t.record_body(body.len()));

    let timer = dse_engine::timing::Timer::start(dse_engine::timing::Stage::StreamLoad);
    let res = doris
        .load(db, table, batch_id, Format::JsonLines, mode, body)
        .await
        .map_err(map_load_error)?;
    #[cfg(test)]
    drop(_track);
    drop(byte_permit);
    drop(timer);
    if matches!(mode, LoadMode::Sync) {
        if res.response["Status"].as_str() == Some("Success") {
            return Ok(());
        }
        // Committed but not published yet: wait like a two-phase load does.
        let txn = res.transaction.ok_or_else(|| {
            err(format!(
                "group commit load into {db}.{table} not visible and returned no TxnId: {}",
                res.response
            ))
        })?;
        return wait_visible(doris, db, txn).await;
    }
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
    /// `db.table.column` of log tables confirmed to have their `cdc_rowid` column (it never
    /// disappears except through a rename, which changes the physical name in the key).
    rowid_column_ok: std::sync::Mutex<std::collections::HashSet<String>>,
}

impl DorisLogSink {
    pub fn new(doris: Doris, bindings: Bindings) -> Self {
        Self {
            doris,
            bindings,
            rowid_column_ok: Default::default(),
        }
    }

    /// Whether the log table has its `cdc_rowid` column (log tables created before the column
    /// existed do not; DDL `ensure` reports that as a missing column).
    async fn has_rowid_column(&self, b: &TableBinding) -> Result<bool> {
        let name = b.schema.meta_name(MetaColumn::CdcRowid);
        let key = format!("{}.{}.{}", b.log_db, b.log_table, name.to_ascii_lowercase());
        if self.rowid_column_ok.lock().unwrap().contains(&key) {
            return Ok(true);
        }
        let found = crate::ddl::columns(&self.doris, &b.log_db, &b.log_table)
            .await?
            .iter()
            .any(|c| c.name.eq_ignore_ascii_case(name));
        if found {
            self.rowid_column_ok.lock().unwrap().insert(key);
        }
        Ok(found)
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
    let ts = utc_naive(since_ms.saturating_mul(1000))?;
    Ok(format!(
        "SELECT DISTINCT {bt} FROM {} WHERE {} >= {} AND {} >= {} ORDER BY {bt}",
        b.log()?,
        col(b, MetaColumn::CdcDate)?,
        date_literal(&ts.date()),
        col(b, MetaColumn::CdcCreatedAt)?,
        datetime_literal(&ts),
        bt = col(b, MetaColumn::BatchId)?,
    ))
}

/// [`LogSink::log_range_stats`]: one aggregate row over a `__batch_id` range. Fixed shape with
/// three bind parameters, in order: the epoch, the exclusive and the inclusive batch bound.
pub fn log_range_stats_sql(b: &TableBinding) -> Result<String> {
    let batch = col(b, MetaColumn::BatchId)?;
    Ok(format!(
        "SELECT COUNT(*), CAST(MIN({at}) AS STRING), MIN(CASE WHEN {ep} = ? THEN {serial} END) \
         FROM {} WHERE {batch} > ? AND {batch} <= ?",
        b.log()?,
        at = col(b, MetaColumn::CdcCreatedAt)?,
        ep = col(b, MetaColumn::Epoch)?,
        serial = col(b, MetaColumn::SerialId)?,
    ))
}

/// Parse a Doris `DATETIME` text (UTC) into epoch milliseconds.
pub fn doris_utc_ms(text: &str) -> Result<i64> {
    NaiveDateTime::parse_from_str(text.trim(), "%Y-%m-%d %H:%M:%S%.f")
        .map(|t| t.and_utc().timestamp_millis())
        .map_err(|e| Error::Backend(format!("unexpected DATETIME '{text}' in log: {e}")))
}

/// Distinct `cdc_rowid` values of log rows of `epoch` with `cdc_created_at` in `(lo, hi]`
/// (UTC micros).
///
/// Fixed shape, no user text: the identifiers are validated, every value is a typed literal
/// (timestamps and dates formatted from integers, `LIMIT` an integer). The `cdc_date`
/// predicates are what lets Doris prune the daily partitions; the `cdc_created_at` predicates
/// give the exact bounds inside them. It fetches `limit + 1` rows so the caller can tell a
/// full result from a truncated one.
pub fn log_rowids_in_range_sql(
    b: &TableBinding,
    epoch: u32,
    lo_exclusive_micros: i64,
    hi_inclusive_micros: i64,
    limit: usize,
) -> Result<String> {
    check_rowid_range_limit(limit)?;
    let lo = utc_naive(lo_exclusive_micros)?;
    let hi = utc_naive(hi_inclusive_micros)?;
    let rowid = col(b, MetaColumn::CdcRowid)?;
    Ok(format!(
        "SELECT DISTINCT {rowid} FROM {} WHERE {date} >= {} AND {date} <= {} \
         AND {at} > {} AND {at} <= {} AND {ep} = {epoch} AND {rowid} IS NOT NULL \
         ORDER BY {rowid} LIMIT {}",
        b.log()?,
        date_literal(&lo.date()),
        date_literal(&hi.date()),
        datetime_literal(&lo),
        datetime_literal(&hi),
        limit + 1,
        ep = col(b, MetaColumn::Epoch)?,
        date = col(b, MetaColumn::CdcDate)?,
        at = col(b, MetaColumn::CdcCreatedAt)?,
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
        let rows_written = batch.num_rows() as u64;
        if rows_written > 0 {
            // Doris ignores JSON keys that are not table columns, so rowids sent to a log table
            // without the column would be dropped silently. Refuse instead.
            let rowids = batch
                .schema
                .meta_column(&batch.data, MetaColumn::CdcRowid)?;
            if rowids.null_count() < rowids.len() && !self.has_rowid_column(&b).await? {
                return Err(Error::InvalidInput(format!(
                    "log table {} has no {} column; add it with the approved RenameMetaColumns \
                     job (target add_missing): `dse meta add-missing {} --reason ...`",
                    b.log()?,
                    b.schema.meta_name(MetaColumn::CdcRowid),
                    b.schema.table,
                )));
            }
        }
        let clean_first_attempt = self.doris.begin_batch_write(&batch.table, batch.batch_id);
        if rows_written > 0 {
            // `group_commit = "sync"` tables: no label and no 2PC. A failed attempt may still
            // have committed (group commit WAL); the engine re-sends its rows under a new
            // batch id, the duplicates carry the same `seq` and the apply keeps one, and the
            // failed batch id is marked ambiguous so its apply counts rows instead of trusting
            // `rows_written` (tests `sync_load_*`).
            let mode = if self.doris.log_group_commit_sync(&batch.table) {
                LoadMode::Sync
            } else {
                LoadMode::TwoPhase
            };
            let schema = Arc::clone(&batch.schema);
            if let Err(e) = load_batch(
                &self.doris,
                &b.log_db,
                &b.log_table,
                batch.batch_id,
                mode,
                None,
                &batch.data,
                move |chunk| encode_log_async(Arc::clone(&schema), chunk),
            )
            .await
            {
                self.doris
                    .mark_batch_ambiguous(&batch.table, batch.batch_id);
                return Err(e);
            }
        }
        self.doris.finish_batch_write(
            &batch.table,
            batch.batch_id,
            rows_written,
            clean_first_attempt,
        );
        Ok(LogWriteReceipt {
            batch_id: batch.batch_id,
            rows_written,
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

    async fn log_rowids_in_range(
        &self,
        table: &str,
        epoch: u32,
        lo_created_at_exclusive_micros: i64,
        hi_inclusive_micros: i64,
        limit: usize,
    ) -> Result<Vec<String>> {
        let b = self.bindings.get(table)?;
        let sql = log_rowids_in_range_sql(
            &b,
            epoch,
            lo_created_at_exclusive_micros,
            hi_inclusive_micros,
            limit,
        )?;
        if hi_inclusive_micros <= lo_created_at_exclusive_micros {
            return Ok(Vec::new());
        }
        if !self.has_rowid_column(&b).await? {
            // A legacy log table holds no rowids, so the range has none.
            tracing::warn!(
                table,
                "log table has no cdc_rowid column; reporting no rowids"
            );
            return Ok(Vec::new());
        }
        let mut conn = self.doris.sql.get_conn().await.map_err(err)?;
        let rows: Vec<String> = conn.query(sql).await.map_err(err)?;
        if rows.len() > limit {
            return Err(rowid_range_truncated(table, limit));
        }
        Ok(rows)
    }

    async fn log_range_stats(
        &self,
        table: &str,
        from_exclusive: u64,
        to_inclusive: u64,
        epoch: u32,
    ) -> Result<LogRangeStats> {
        let sql = log_range_stats_sql(&self.bindings.get(table)?)?;
        let mut conn = self.doris.sql.get_conn().await.map_err(err)?;
        let row: Option<(Option<u64>, Option<String>, Option<u64>)> = conn
            .exec_first(sql, (epoch, from_exclusive, to_inclusive))
            .await
            .map_err(err)?;
        let Some((rows, min_at, min_serial)) = row else {
            return Ok(LogRangeStats::default());
        };
        Ok(LogRangeStats {
            rows: rows.unwrap_or(0),
            min_created_ms: min_at.as_deref().map(doris_utc_ms).transpose()?,
            min_serial,
        })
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

    /// RestoreBackup's purge check: one aggregate row, every value a bind parameter.
    #[test]
    fn log_range_stats_is_one_bound_aggregate() {
        let r = TableBinding::new(lot_schema_with_meta("lot", renamed_meta()), "log", "raw");
        let sql = log_range_stats_sql(&r).unwrap();
        assert_eq!(
            sql,
            "SELECT COUNT(*), CAST(MIN(`chg_at`) AS STRING), MIN(CASE WHEN `chg_epoch` = ? THEN \
             `chg_serial` END) FROM `log`.`lot` WHERE `chg_batch` > ? AND `chg_batch` <= ?"
        );
        assert_eq!(sql.matches('?').count(), 3);
        assert!(!sql.contains("GROUP BY"), "one row, never one per group");
        assert_eq!(
            doris_utc_ms("1970-01-02 00:00:00.123000").unwrap(),
            86_400_123
        );
        assert_eq!(doris_utc_ms("1970-01-01 00:00:01").unwrap(), 1_000);
        assert!(doris_utc_ms("yesterday").is_err());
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
                    cdc_rowids: None,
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

    fn rowid_batch(schema: &Arc<TableSchema>, rowids: Option<&[Option<String>]>) -> RecordBatch {
        let rows = vec![
            dse_engine::testkit::lot_row("A", 4, 1_766_000_000_000, 1),
            dse_engine::testkit::lot_row("B", 5, 1_766_000_000_000, 1),
        ];
        let src = dse_engine::testkit::rows_to_batch(schema, &rows).unwrap();
        schema
            .build_log_batch(
                src.columns().to_vec(),
                &dse_engine::payload::LogMeta {
                    serial_ids: &[7, 8],
                    ops: &[dse_engine::CdcOp::Insert, dse_engine::CdcOp::Insert],
                    created_us: &[1_766_000_000_000_000, 1_766_000_001_000_000],
                    seqs: &[1, 2],
                    log_ids: &[9, 10],
                    src: "MFGA",
                    epoch: 1,
                    batch_id: 5,
                    split_id: None,
                    job_id: 2,
                    worker: "w",
                    label: "l",
                    extracted_at_us: 0,
                    cdc_rowids: rowids,
                },
            )
            .unwrap()
    }

    #[test]
    fn cdc_rowid_is_sent_only_when_present_and_under_its_physical_name() {
        let schema = lot_schema_with_meta("lot", renamed_meta());
        let lines = |data: &RecordBatch| -> Vec<Value> {
            encode_log(&schema, data)
                .unwrap()
                .split(|b| *b == b'\n')
                .filter(|l| !l.is_empty())
                .map(|l| serde_json::from_slice(l).unwrap())
                .collect()
        };
        // Serial mode: the key is absent, so a log table without the column still loads.
        let serial = lines(&rowid_batch(&schema, None));
        assert!(
            serial
                .iter()
                .all(|l| l.get("chg_rowid").is_none() && l.get("__cdc_rowid").is_none())
        );
        // Time mode: present rows carry the text, NULL rows omit the key.
        let ids = [Some("AAAXyzAAFAAAACxAAA".to_string()), None];
        let timed = lines(&rowid_batch(&schema, Some(&ids)));
        assert_eq!(
            timed[0]["chg_rowid"],
            Value::String("AAAXyzAAFAAAACxAAA".into())
        );
        assert!(timed[1].get("chg_rowid").is_none());
        assert!(timed[0].get("__cdc_rowid").is_none());
        // Length must match the rows.
        let one = [Some("X".to_string())];
        let src = dse_engine::testkit::rows_to_batch(
            &schema,
            &[dse_engine::testkit::lot_row("A", 4, 1, 1)],
        )
        .unwrap();
        assert!(
            schema
                .build_log_batch(
                    src.columns().to_vec(),
                    &dse_engine::payload::LogMeta {
                        serial_ids: &[7],
                        ops: &[dse_engine::CdcOp::Insert],
                        created_us: &[0],
                        seqs: &[1],
                        log_ids: &[9],
                        src: "S",
                        epoch: 1,
                        batch_id: 5,
                        split_id: None,
                        job_id: 2,
                        worker: "w",
                        label: "l",
                        extracted_at_us: 0,
                        cdc_rowids: Some(&[one[0].clone(), None]),
                    },
                )
                .is_err()
        );
    }

    #[test]
    fn rowid_range_sql_is_fixed_shape_bounded_and_prunes_partitions() {
        let b = TableBinding::new(lot_schema("lot"), "log", "raw");
        // (1970-01-01 23:59:59.5, 1970-01-02 00:00:00.123]: two daily partitions.
        let sql = log_rowids_in_range_sql(&b, 1, 86_399_500_000, 86_400_123_000, 100_000).unwrap();
        assert_eq!(
            sql,
            "SELECT DISTINCT `__cdc_rowid` FROM `log`.`lot` WHERE `__cdc_date` >= '1970-01-01' \
             AND `__cdc_date` <= '1970-01-02' AND `__cdc_created_at` > '1970-01-01 23:59:59.500000' \
             AND `__cdc_created_at` <= '1970-01-02 00:00:00.123000' AND `__epoch` = 1 \
             AND `__cdc_rowid` IS NOT NULL ORDER BY `__cdc_rowid` LIMIT 100001"
        );
        // Only the requested epoch counts (review TC-1: older generations' ROWIDs).
        let e7 = log_rowids_in_range_sql(&b, 7, 86_399_500_000, 86_400_123_000, 100_000).unwrap();
        assert!(e7.contains("AND `__epoch` = 7 AND"), "{e7}");
        // Renamed columns follow the table's names.
        let r = TableBinding::new(lot_schema_with_meta("lot", renamed_meta()), "log", "raw");
        let sql = log_rowids_in_range_sql(&r, 1, 0, 1_000_000, 5).unwrap();
        assert!(sql.starts_with("SELECT DISTINCT `chg_rowid` FROM"), "{sql}");
        assert!(
            sql.contains("`chg_at` > '1970-01-01 00:00:00.000000'"),
            "{sql}"
        );
        assert!(sql.ends_with("ORDER BY `chg_rowid` LIMIT 6"), "{sql}");
        assert!(sql.contains("`chg_epoch` = 1"), "{sql}");
        // The statement always carries a finite LIMIT; the limit itself is bounded.
        assert!(log_rowids_in_range_sql(&b, 1, 0, 1, 0).is_err());
        assert!(
            log_rowids_in_range_sql(&b, 1, 0, 1, dse_engine::MAX_ROWID_RANGE_LIMIT + 1).is_err()
        );
        let max = log_rowids_in_range_sql(&b, 1, 0, 1, dse_engine::MAX_ROWID_RANGE_LIMIT).unwrap();
        assert!(max.ends_with(&format!("LIMIT {}", dse_engine::MAX_ROWID_RANGE_LIMIT + 1)));
        // Same text for any values: no value text can alter the statement shape.
        let shape = |s: &str| {
            s.chars()
                .filter(|c| !c.is_ascii_digit())
                .collect::<String>()
        };
        let other = log_rowids_in_range_sql(&b, 1, 5_000_000_000, 9_000_000_000, 77).unwrap();
        assert_eq!(
            shape(&other),
            shape(&log_rowids_in_range_sql(&b, 1, 0, 1, 9).unwrap())
        );
    }

    #[tokio::test]
    async fn streaming_encode_matches_payload_contract_and_offloads_large_batches() {
        use arrow::{
            array::{
                BooleanArray, Float32Array, Int8Array, Int16Array, Int32Array, LargeStringArray,
                TimestampMillisecondArray, TimestampNanosecondArray, UInt8Array, UInt16Array,
                UInt32Array, UInt64Array,
            },
            datatypes::{Field, Schema},
        };

        let arrow_schema = Arc::new(Schema::new(vec![
            Field::new("b", DataType::Boolean, true),
            Field::new("i8", DataType::Int8, true),
            Field::new("i16", DataType::Int16, true),
            Field::new("i32", DataType::Int32, true),
            Field::new("i64", DataType::Int64, true),
            Field::new("u8", DataType::UInt8, true),
            Field::new("u16", DataType::UInt16, true),
            Field::new("u32", DataType::UInt32, true),
            Field::new("u64", DataType::UInt64, true),
            Field::new("f32", DataType::Float32, true),
            Field::new("f64", DataType::Float64, true),
            Field::new("s", DataType::Utf8, true),
            Field::new("ls", DataType::LargeUtf8, true),
            Field::new("dec", DataType::Decimal128(18, 3), true),
            Field::new("ts_s", DataType::Timestamp(TimeUnit::Second, None), true),
            Field::new(
                "ts_ms",
                DataType::Timestamp(TimeUnit::Millisecond, None),
                true,
            ),
            Field::new(
                "ts_us",
                DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into())),
                true,
            ),
            Field::new(
                "ts_ns",
                DataType::Timestamp(TimeUnit::Nanosecond, None),
                true,
            ),
            Field::new("dt", DataType::Date32, true),
        ]));
        let batch = RecordBatch::try_new(
            arrow_schema,
            vec![
                Arc::new(BooleanArray::from(vec![Some(true), None])),
                Arc::new(Int8Array::from(vec![Some(-7), None])),
                Arc::new(Int16Array::from(vec![Some(300), None])),
                Arc::new(Int32Array::from(vec![Some(-90_000), None])),
                Arc::new(Int64Array::from(vec![Some(i64::MAX), None])),
                Arc::new(UInt8Array::from(vec![Some(250), None])),
                Arc::new(UInt16Array::from(vec![Some(60_000), None])),
                Arc::new(UInt32Array::from(vec![Some(3_000_000_000), None])),
                Arc::new(UInt64Array::from(vec![Some(u64::MAX), None])),
                Arc::new(Float32Array::from(vec![Some(1.5), None])),
                Arc::new(Float64Array::from(vec![Some(-2.25), None])),
                Arc::new(StringArray::from(vec![Some("a\"b\\c\nd"), None])),
                Arc::new(LargeStringArray::from(vec![Some("large\ttext"), None])),
                Arc::new(
                    Decimal128Array::from(vec![Some(-1_005), None])
                        .with_precision_and_scale(18, 3)
                        .unwrap(),
                ),
                Arc::new(TimestampSecondArray::from(vec![Some(86_400), None])),
                Arc::new(TimestampMillisecondArray::from(vec![
                    Some(86_400_123),
                    None,
                ])),
                Arc::new(
                    TimestampMicrosecondArray::from(vec![Some(1_766_000_000_123_456), None])
                        .with_timezone("UTC"),
                ),
                Arc::new(TimestampNanosecondArray::from(vec![
                    Some(86_400_000_000_999),
                    None,
                ])),
                Arc::new(Date32Array::from(vec![Some(1), None])),
            ],
        )
        .unwrap();

        let encoded = encode_flat(&batch).unwrap();
        let lines: Vec<Value> = encoded
            .split(|b| *b == b'\n')
            .filter(|l| !l.is_empty())
            .map(|l| serde_json::from_slice(l).unwrap())
            .collect();
        assert_eq!(lines.len(), 2);
        // Every cell must match `cell_json` exactly.
        for (row_idx, obj) in lines.iter().enumerate() {
            for (field, col) in batch.schema().fields().iter().zip(batch.columns()) {
                assert_eq!(
                    &obj[field.name()],
                    &cell_json(col.as_ref(), row_idx).unwrap(),
                    "column {} row {row_idx}",
                    field.name()
                );
            }
        }

        // Large batch (> ENCODE_OFFLOAD_ROWS) offloads to `spawn_blocking` cleanly.
        let n = ENCODE_OFFLOAD_ROWS + 200;
        let schema = lot_schema("lot");
        let rows: Vec<_> = (0..n)
            .map(|i| {
                dse_engine::testkit::lot_row(
                    &format!("L{i}"),
                    i as i64,
                    1_766_000_000_000,
                    i as u64 + 1,
                )
            })
            .collect();
        let src = dse_engine::testkit::rows_to_batch(&schema, &rows).unwrap();
        let serials: Vec<u64> = (1..=n as u64).collect();
        let ops = vec![dse_engine::CdcOp::Insert; n];
        let created = vec![1_766_000_000_000_000i64; n];
        let seqs: Vec<i128> = serials
            .iter()
            .map(|&s| dse_core::seq::encode(1, s, 1).unwrap())
            .collect();
        let log_ids: Vec<u64> = (1..=n as u64).collect();
        let log_batch = schema
            .build_log_batch(
                src.columns().to_vec(),
                &dse_engine::payload::LogMeta {
                    serial_ids: &serials,
                    ops: &ops,
                    created_us: &created,
                    seqs: &seqs,
                    log_ids: &log_ids,
                    src: "MFGA",
                    epoch: 1,
                    batch_id: 1,
                    split_id: None,
                    job_id: 1,
                    worker: "w",
                    label: "l",
                    extracted_at_us: 0,
                    cdc_rowids: None,
                },
            )
            .unwrap();
        let out = encode_log_async(Arc::clone(&schema), log_batch)
            .await
            .unwrap();
        let count = out.split(|b| *b == b'\n').filter(|l| !l.is_empty()).count();
        assert_eq!(count, n);
    }

    #[tokio::test]
    async fn stream_load_encodes_only_after_acquiring_txn_permit() {
        use std::sync::atomic::AtomicUsize;
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        use tokio::sync::Barrier;

        let limit = 8usize;
        let total_calls = 200usize;
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let barrier = Arc::new(Barrier::new(limit));
        let wave_seen = Arc::new(AtomicUsize::new(0));
        let barrier_srv = Arc::clone(&barrier);
        let wave_srv = Arc::clone(&wave_seen);

        let server = tokio::spawn(async move {
            while let Ok((mut sock, _)) = listener.accept().await {
                let barrier_conn = Arc::clone(&barrier_srv);
                let wave_conn = Arc::clone(&wave_srv);
                tokio::spawn(async move {
                    let mut buf = vec![0u8; 8192];
                    loop {
                        let n = match sock.read(&mut buf).await {
                            Ok(0) | Err(_) => break,
                            Ok(n) => n,
                        };
                        // Drain remaining HTTP body if split across reads.
                        let header_end = buf[..n].windows(4).position(|w| w == b"\r\n\r\n");
                        if let Some(end) = header_end {
                            let headers = String::from_utf8_lossy(&buf[..end]);
                            let content_len: usize = headers
                                .lines()
                                .find_map(|l| {
                                    let (k, v) = l.split_once(':')?;
                                    k.eq_ignore_ascii_case("content-length")
                                        .then(|| v.trim().parse::<usize>().ok())
                                        .flatten()
                                })
                                .unwrap_or(0);
                            let mut have = n - (end + 4);
                            while have < content_len {
                                match sock.read(&mut buf).await {
                                    Ok(0) | Err(_) => return,
                                    Ok(m) => have += m,
                                }
                            }
                        }
                        // Hold the first `limit` concurrent requests together so all 192
                        // remaining tasks queue up on `doris.transactions` before any finishes.
                        if wave_conn.fetch_add(1, Ordering::SeqCst) < limit {
                            barrier_conn.wait().await;
                        }
                        let body = r#"{"Status":"Fail","Message":"test-barrier-stop"}"#;
                        let resp = format!(
                            "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\n\
                             Content-Length: {}\r\nConnection: keep-alive\r\n\r\n{body}",
                            body.len()
                        );
                        if sock.write_all(resp.as_bytes()).await.is_err() {
                            break;
                        }
                    }
                });
            }
        });

        let schema = lot_schema("lot");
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
                    cdc_rowids: None,
                },
            )
            .unwrap();
        let one_body_len = encode_log(&schema, &data).unwrap().len();
        let one_est = estimate_json_bytes(&data);
        let byte_budget = one_est * limit;

        let tracker = Arc::new(crate::EncodeTracker::default());
        let mut client = Doris::with_connection_limit(
            "127.0.0.1",
            9030,
            "root",
            "",
            Duration::from_secs(5),
            Duration::from_secs(5),
            limit,
        )
        .unwrap()
        .with_stream_load_byte_budget(byte_budget)
        .unwrap();
        client.encode_tracker = Some(Arc::clone(&tracker));
        *client.backends.write().await = vec![format!("http://{addr}")];

        let bindings = Bindings::default();
        bindings
            .insert(TableBinding::new(Arc::clone(&schema), "log", "raw"))
            .unwrap();
        let sink = Arc::new(DorisLogSink::new(client.clone(), bindings));

        let mut handles = Vec::with_capacity(total_calls);
        for batch_id in 1..=(total_calls as u64) {
            let sink = Arc::clone(&sink);
            let schema = Arc::clone(&schema);
            let data = data.clone();
            let bytes_len = data.get_array_memory_size() as u64;
            handles.push(tokio::spawn(async move {
                let _ = sink
                    .write_log(&LogBatch {
                        table: "lot".into(),
                        schema,
                        batch_id,
                        label: format!("lot_{batch_id}"),
                        bytes_len,
                        data,
                    })
                    .await;
            }));
        }
        for h in handles {
            h.await.unwrap();
        }
        server.abort();

        let peak_bodies = tracker.peak_bodies.load(Ordering::SeqCst);
        let peak_bytes = tracker.peak_bytes.load(Ordering::SeqCst);
        assert!(
            peak_bodies >= 1 && peak_bodies <= limit,
            "expected peak concurrent encoded bodies in 1..={limit}, got {peak_bodies}"
        );
        assert!(
            peak_bytes <= byte_budget && peak_bytes <= one_body_len * limit,
            "expected peak buffered bytes <= min({byte_budget}, {}), got {peak_bytes}",
            one_body_len * limit
        );
        assert_eq!(tracker.active_bodies.load(Ordering::SeqCst), 0);
        assert_eq!(tracker.active_bytes.load(Ordering::SeqCst), 0);
    }

    #[tokio::test]
    async fn stream_load_byte_budget_caps_concurrency_below_txn_limit_and_never_deadlocks() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let server = tokio::spawn(async move {
            while let Ok((mut sock, _)) = listener.accept().await {
                tokio::spawn(async move {
                    let mut buf = vec![0u8; 8192];
                    while let Ok(n) = sock.read(&mut buf).await {
                        if n == 0 {
                            break;
                        }
                        if let Some(end) = buf[..n].windows(4).position(|w| w == b"\r\n\r\n") {
                            let headers = String::from_utf8_lossy(&buf[..end]);
                            let content_len: usize = headers
                                .lines()
                                .find_map(|l| {
                                    let (k, v) = l.split_once(':')?;
                                    k.eq_ignore_ascii_case("content-length")
                                        .then(|| v.trim().parse::<usize>().ok())
                                        .flatten()
                                })
                                .unwrap_or(0);
                            let mut have = n - (end + 4);
                            while have < content_len {
                                match sock.read(&mut buf).await {
                                    Ok(0) | Err(_) => return,
                                    Ok(m) => have += m,
                                }
                            }
                        }
                        let body = r#"{"Status":"Fail","Message":"test-budget-stop"}"#;
                        let resp = format!(
                            "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\n\
                             Content-Length: {}\r\nConnection: keep-alive\r\n\r\n{body}",
                            body.len()
                        );
                        if sock.write_all(resp.as_bytes()).await.is_err() {
                            break;
                        }
                    }
                });
            }
        });

        let schema = lot_schema("lot");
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
                    cdc_rowids: None,
                },
            )
            .unwrap();
        let one_est = estimate_json_bytes(&data);

        // Budget smaller than a single batch must still make progress (clamped to budget -> 1 at a time).
        let tracker = Arc::new(crate::EncodeTracker::default());
        let mut client = Doris::with_connection_limit(
            "127.0.0.1",
            9030,
            "root",
            "",
            Duration::from_secs(5),
            Duration::from_secs(5),
            8,
        )
        .unwrap()
        .with_stream_load_byte_budget((one_est / 2).max(1))
        .unwrap();
        client.encode_tracker = Some(Arc::clone(&tracker));
        *client.backends.write().await = vec![format!("http://{addr}")];

        let bindings = Bindings::default();
        bindings
            .insert(TableBinding::new(Arc::clone(&schema), "log", "raw"))
            .unwrap();
        let sink = Arc::new(DorisLogSink::new(client, bindings));

        let mut handles = Vec::new();
        for batch_id in 1..=16u64 {
            let sink = Arc::clone(&sink);
            let schema = Arc::clone(&schema);
            let data = data.clone();
            let bytes_len = data.get_array_memory_size() as u64;
            handles.push(tokio::spawn(async move {
                let _ = sink
                    .write_log(&LogBatch {
                        table: "lot".into(),
                        schema,
                        batch_id,
                        label: format!("lot_{batch_id}"),
                        bytes_len,
                        data,
                    })
                    .await;
            }));
        }
        for h in handles {
            h.await.unwrap();
        }
        server.abort();
        assert_eq!(
            tracker.peak_bodies.load(Ordering::SeqCst),
            1,
            "oversized batch relative to budget must run serially without deadlocking"
        );
    }

    /// One-row log batch for the HTTP header tests.
    fn header_test_batch(schema: &Arc<TableSchema>) -> RecordBatch {
        let rows = vec![dse_engine::testkit::lot_row("A", 4, 1_766_000_000_000, 1)];
        let src = dse_engine::testkit::rows_to_batch(schema, &rows).unwrap();
        schema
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
                    cdc_rowids: None,
                },
            )
            .unwrap()
    }

    /// Fake Stream Load endpoint: records each request's header block (lowercased) and answers
    /// every request with `answer`.
    async fn header_recording_server(
        answer: &'static str,
    ) -> (
        String,
        Arc<std::sync::Mutex<Vec<String>>>,
        tokio::task::JoinHandle<()>,
    ) {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let seen = Arc::new(std::sync::Mutex::new(Vec::new()));
        let seen_srv = Arc::clone(&seen);
        let server = tokio::spawn(async move {
            while let Ok((mut sock, _)) = listener.accept().await {
                let seen = Arc::clone(&seen_srv);
                tokio::spawn(async move {
                    let mut buf = vec![0u8; 16384];
                    while let Ok(n) = sock.read(&mut buf).await {
                        if n == 0 {
                            break;
                        }
                        let Some(end) = buf[..n].windows(4).position(|w| w == b"\r\n\r\n") else {
                            break;
                        };
                        let headers = String::from_utf8_lossy(&buf[..end]).to_ascii_lowercase();
                        let content_len: usize = headers
                            .lines()
                            .find_map(|l| {
                                let (k, v) = l.split_once(':')?;
                                (k == "content-length")
                                    .then(|| v.trim().parse().ok())
                                    .flatten()
                            })
                            .unwrap_or(0);
                        let mut have = n - (end + 4);
                        while have < content_len {
                            match sock.read(&mut buf).await {
                                Ok(0) | Err(_) => return,
                                Ok(m) => have += m,
                            }
                        }
                        seen.lock().unwrap().push(headers);
                        let resp = format!(
                            "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\n\
                             Content-Length: {}\r\nConnection: keep-alive\r\n\r\n{answer}",
                            answer.len()
                        );
                        if sock.write_all(resp.as_bytes()).await.is_err() {
                            break;
                        }
                    }
                });
            }
        });
        (format!("http://{addr}"), seen, server)
    }

    async fn header_test_sink(endpoint: String) -> (Doris, DorisLogSink, Arc<TableSchema>) {
        let schema = lot_schema("lot");
        let client = Doris::with_connection_limit(
            "127.0.0.1",
            9030,
            "root",
            "",
            Duration::from_secs(5),
            Duration::from_secs(5),
            4,
        )
        .unwrap();
        *client.backends.write().await = vec![endpoint];
        let bindings = Bindings::default();
        bindings
            .insert(TableBinding::new(Arc::clone(&schema), "log", "raw"))
            .unwrap();
        let sink = DorisLogSink::new(client.clone(), bindings);
        (client, sink, schema)
    }

    fn header_test_log_batch(schema: &Arc<TableSchema>, batch_id: u64) -> LogBatch {
        let data = header_test_batch(schema);
        LogBatch {
            table: "lot".into(),
            schema: Arc::clone(schema),
            batch_id,
            label: format!("lot_{batch_id}"),
            bytes_len: data.get_array_memory_size() as u64,
            data,
        }
    }

    /// GA-L1: a `group_commit = "sync"` table loads its log with `group_commit: sync_mode`, no
    /// label and no `two_phase_commit`, in exactly one HTTP request (no 2PC commit call). The
    /// clean answer records the exact row count for the apply.
    #[tokio::test]
    async fn sync_load_sends_group_commit_sync_mode_without_label_or_2pc() {
        let (endpoint, seen, server) =
            header_recording_server(r#"{"Status":"Success","TxnId":11}"#).await;
        let (client, sink, schema) = header_test_sink(endpoint).await;
        client.set_log_group_commit_sync("lot", true);
        let receipt = sink
            .write_log(&header_test_log_batch(&schema, 41))
            .await
            .unwrap();
        server.abort();
        assert_eq!(receipt.rows_written, 1);
        let seen = seen.lock().unwrap().clone();
        assert_eq!(seen.len(), 1, "one Stream Load and nothing else: {seen:?}");
        let h = &seen[0];
        assert!(h.contains("/api/log/lot/_stream_load"), "{h}");
        assert!(h.contains("\ngroup_commit: sync_mode"), "{h}");
        assert!(!h.contains("\nlabel:"), "sync loads carry no label: {h}");
        assert!(
            !h.contains("two_phase_commit"),
            "sync loads are not 2PC: {h}"
        );
        assert_eq!(client.known_batch_rows("lot", 41), Some(1));
    }

    /// GA-L1: a failed sync load may still have committed (no label to dedup by), so the batch
    /// is marked ambiguous and its apply counts rows instead of trusting `rows_written`.
    #[tokio::test]
    async fn sync_load_failure_marks_the_batch_ambiguous() {
        let (endpoint, seen, server) =
            header_recording_server(r#"{"Status":"Fail","Message":"injected"}"#).await;
        let (client, sink, schema) = header_test_sink(endpoint).await;
        client.set_log_group_commit_sync("lot", true);
        assert!(
            sink.write_log(&header_test_log_batch(&schema, 42))
                .await
                .is_err()
        );
        server.abort();
        assert_eq!(seen.lock().unwrap().len(), 1, "no retry inside the sink");
        assert_eq!(client.known_batch_rows("lot", 42), None);
    }

    /// GA-L1: an `off` table (the default, and after `set_log_group_commit_sync(false)`) keeps
    /// the labelled two-phase load.
    #[tokio::test]
    async fn off_table_keeps_labelled_two_phase_load() {
        // Fail the load so the test stops before the 2PC commit / visibility calls.
        let (endpoint, seen, server) =
            header_recording_server(r#"{"Status":"Fail","Message":"stop"}"#).await;
        let (client, sink, schema) = header_test_sink(endpoint).await;
        client.set_log_group_commit_sync("lot", true);
        client.set_log_group_commit_sync("lot", false);
        assert!(!client.log_group_commit_sync("lot"));
        let _ = sink.write_log(&header_test_log_batch(&schema, 43)).await;
        server.abort();
        let seen = seen.lock().unwrap().clone();
        assert_eq!(seen.len(), 1, "{seen:?}");
        let h = &seen[0];
        assert!(h.contains("\ngroup_commit: off_mode"), "{h}");
        assert!(h.contains("\ntwo_phase_commit: true"), "{h}");
        assert!(h.contains("\nlabel: lot_43_"), "{h}");
    }

    /// GA-L2: raw and log Stream Loads are split at the row and byte bounds.
    #[test]
    fn load_chunks_respect_row_and_byte_bounds() {
        let schema = lot_schema("lot");
        let rows: Vec<_> = (0..10)
            .map(|i| dse_engine::testkit::lot_row(&format!("L{i}"), i, 1_766_000_000_000, 1))
            .collect();
        let data = dse_engine::testkit::rows_to_batch(&schema, &rows).unwrap();
        assert_eq!(load_chunks(&data, 100, usize::MAX), vec![(0, 10)]);
        assert_eq!(
            load_chunks(&data, 4, usize::MAX),
            vec![(0, 4), (4, 4), (8, 2)]
        );
        let per_row = estimate_json_bytes(&data).div_ceil(10);
        let chunks = load_chunks(&data, 100, per_row * 3);
        assert!(chunks.iter().all(|&(_, n)| n <= 3), "{chunks:?}");
        assert_eq!(chunks.iter().map(|c| c.1).sum::<usize>(), 10);
        // A bound smaller than one row still makes progress, one row per load.
        assert_eq!(load_chunks(&data, 100, 1).len(), 10);
        assert!(load_chunks(&data.slice(0, 0), 4, 4).is_empty());
        const { assert!(crate::MAX_STREAM_LOAD_BYTES < crate::DEFAULT_STREAM_LOAD_BYTE_BUDGET) };
    }
}
