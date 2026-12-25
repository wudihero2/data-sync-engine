//! Multi-column test table ("lot model") used by the scenario and simulation tests.
//!
//! Tests drive the fakes with a short `(uk, value)` vocabulary; this module maps it onto a
//! realistic schema so every path runs with composite keys and mixed types:
//!
//! | column | type | role |
//! |---|---|---|
//! | `LOT_ID` | `Utf8` | unique key part 1 (the test's `uk`) |
//! | `STEP_NO` | `Int32` | unique key part 2, derived from `uk` (a UK change changes both parts) |
//! | `QTY` | `Decimal128(18, 3)` | `value` |
//! | `NOTE` | `Utf8`, nullable | `NULL` when `value` is a multiple of 4 |
//! | `UPDATED_AT` | `Timestamp(us, UTC)` | watermark column, commit time |
//! | `ROW_VERSION` | `Int64` | monotonic source version (regression checks) |

use crate::fakes::{FakeDoris, FakeRawRow};
use crate::payload::{CdcColumns, ColumnDef, RawMeta, TableSchema};
use crate::row::{Datum, Row, RowKey};
use crate::traits::{RawTarget, RawWriteBatch};
use arrow::datatypes::{DataType, TimeUnit};
use dse_core::meta_columns::{MetaColumn, MetaColumnNames};
use dse_core::{RecordBatch, Result};
use std::collections::BTreeMap;
use std::sync::Arc;

pub const LOT_ID: &str = "LOT_ID";
pub const STEP_NO: &str = "STEP_NO";
pub const QTY: &str = "QTY";
pub const NOTE: &str = "NOTE";
pub const UPDATED_AT: &str = "UPDATED_AT";
pub const ROW_VERSION: &str = "ROW_VERSION";

fn columns() -> Vec<ColumnDef> {
    vec![
        ColumnDef::new(LOT_ID, DataType::Utf8, false),
        ColumnDef::new(STEP_NO, DataType::Int32, false),
        ColumnDef::new(QTY, DataType::Decimal128(18, 3), false),
        ColumnDef::new(NOTE, DataType::Utf8, true),
        ColumnDef::new(
            UPDATED_AT,
            DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into())),
            false,
        ),
        ColumnDef::new(ROW_VERSION, DataType::Int64, false),
    ]
}

/// Lot table schema with the given metadata column names.
pub fn lot_schema_with_meta(table: &str, meta: MetaColumnNames) -> Arc<TableSchema> {
    Arc::new(
        TableSchema::new(
            table,
            columns(),
            [LOT_ID, STEP_NO],
            CdcColumns::default(),
            meta,
        )
        .and_then(|s| s.with_watermark(UPDATED_AT))
        .expect("lot schema is valid"),
    )
}

/// Lot table schema with default metadata column names.
pub fn lot_schema(table: &str) -> Arc<TableSchema> {
    lot_schema_with_meta(table, MetaColumnNames::defaults())
}

/// Non-default physical names for the metadata columns the engine and sinks touch most.
pub fn renamed_meta() -> MetaColumnNames {
    MetaColumnNames::with_overrides([
        (MetaColumn::SerialId, "chg_serial"),
        (MetaColumn::Op, "chg_op"),
        (MetaColumn::CdcCreatedAt, "chg_at"),
        (MetaColumn::Seq, "chg_seq"),
        (MetaColumn::Epoch, "chg_epoch"),
        (MetaColumn::BatchId, "chg_batch"),
        (MetaColumn::Src, "chg_src"),
        (MetaColumn::IsDeleted, "chg_deleted"),
        (MetaColumn::LogId, "chg_log_id"),
        (MetaColumn::Label, "chg_label"),
        (MetaColumn::CdcRowid, "chg_rowid"),
    ])
    .expect("renamed metadata names are valid")
}

fn step_of(uk: &str) -> i64 {
    i64::from(uk.bytes().fold(0u32, |a, b| a.wrapping_add(u32::from(b))) % 7) + 1
}

/// Composite key of the test's `uk`.
pub fn lot_key(uk: &str) -> RowKey {
    vec![Datum::Str(uk.to_string()), Datum::Int(step_of(uk))]
}

/// Full source row for `(uk, value)` committed at `ts_ms` as `version`.
pub fn lot_row(uk: &str, value: i64, ts_ms: i64, version: u64) -> Row {
    vec![
        Datum::Str(uk.to_string()),
        Datum::Int(step_of(uk)),
        Datum::Decimal {
            value: i128::from(value) * 1000,
            scale: 3,
        },
        if value % 4 == 0 {
            Datum::Null
        } else {
            Datum::Str(format!("note {value}"))
        },
        Datum::Timestamp(ts_ms.saturating_mul(1000)),
        Datum::Int(i64::try_from(version).unwrap_or(i64::MAX)),
    ]
}

/// The `(uk, value, updated_at_ms, source_version)` view of a lot row.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LotView {
    pub uk: String,
    pub value: i64,
    pub updated_at_ms: i64,
    pub source_version: u64,
}

pub fn lot_view(row: &[Datum]) -> LotView {
    let uk = match row.first() {
        Some(Datum::Str(s)) => s.clone(),
        other => panic!("not a lot row: LOT_ID = {other:?}"),
    };
    let value = match row.get(2) {
        Some(Datum::Decimal { value, scale: 3 }) => (value / 1000) as i64,
        other => panic!("not a lot row: QTY = {other:?}"),
    };
    let updated_at_ms = match row.get(4) {
        Some(Datum::Timestamp(us)) => us.div_euclid(1000),
        _ => 0,
    };
    let source_version = match row.get(5) {
        Some(Datum::Int(v)) => *v as u64,
        _ => 0,
    };
    LotView {
        uk,
        value,
        updated_at_ms,
        source_version,
    }
}

/// A raw row seen through the lot model, with its MOW metadata.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LotRawRow {
    pub uk: String,
    pub value: i64,
    pub updated_at_ms: i64,
    pub source_version: u64,
    pub seq: i128,
    pub epoch: u32,
    pub src: String,
    pub is_deleted: bool,
    pub row: Row,
}

fn lot_raw(r: &FakeRawRow) -> LotRawRow {
    let v = lot_view(&r.row);
    LotRawRow {
        uk: v.uk,
        value: v.value,
        updated_at_ms: v.updated_at_ms,
        source_version: v.source_version,
        seq: r.seq,
        epoch: r.epoch,
        src: r.src.clone(),
        is_deleted: r.is_deleted,
        row: r.row.clone(),
    }
}

/// `raw_v` of a lot table keyed by `uk`.
pub fn lot_raw_v(doris: &FakeDoris, table: &str) -> BTreeMap<String, LotRawRow> {
    doris
        .raw_v(table)
        .values()
        .map(|r| {
            let l = lot_raw(r);
            (l.uk.clone(), l)
        })
        .collect()
}

/// All `raw` rows (soft-deleted included) of a lot table keyed by `uk`.
pub fn lot_raw_all(doris: &FakeDoris, table: &str) -> BTreeMap<String, LotRawRow> {
    doris
        .raw_all(table)
        .values()
        .map(|r| {
            let l = lot_raw(r);
            (l.uk.clone(), l)
        })
        .collect()
}

/// A direct raw write of lot rows `(uk, value, ts_ms, version)` with one `__seq` (test seeding).
pub fn lot_raw_batch(
    schema: &Arc<TableSchema>,
    target: RawTarget,
    label: &str,
    rows: &[(&str, i64, i64, u64)],
    seq: i128,
    epoch: u32,
    src: &str,
) -> Result<RawWriteBatch> {
    let data: Vec<Row> = rows
        .iter()
        .map(|(uk, v, ts, ver)| lot_row(uk, *v, *ts, *ver))
        .collect();
    let source = rows_to_batch(schema, &data)?;
    let n = data.len();
    let write_ids: Vec<u64> = (1..=n as u64).collect();
    let data = schema.build_raw_batch(
        &source,
        &RawMeta {
            seqs: &vec![seq; n],
            write_ids: &write_ids,
            src,
            epoch,
            mode: "replay",
            job_id: 0,
            split_id: None,
            worker: "test",
            extracted_at_us: 0,
        },
    )?;
    Ok(RawWriteBatch {
        table: schema.table.clone(),
        schema: Arc::clone(schema),
        target,
        label: label.to_string(),
        data,
    })
}

/// Source-column batch from rows in schema order.
pub fn rows_to_batch(schema: &TableSchema, rows: &[Row]) -> Result<RecordBatch> {
    let cols = schema
        .columns
        .iter()
        .enumerate()
        .map(|(i, c)| {
            let vals: Vec<Datum> = rows.iter().map(|r| r[i].clone()).collect();
            crate::row::datums_to_array(&c.data_type, &vals)
        })
        .collect::<Result<Vec<_>>>()?;
    RecordBatch::try_new(schema.source_arrow_schema(), cols)
        .map_err(|e| dse_core::Error::InvalidInput(e.to_string()))
}

/// A log batch of insert rows `(serial, created_us, cdc_rowid)` for `schema` (key `L{serial}`),
/// for tests of [`crate::LogSink::log_rowids_in_range`]. `label` and `batch_id` identify it.
pub fn lot_log_batch_with_rowids(
    schema: &Arc<TableSchema>,
    batch_id: u64,
    rows: &[(u64, i64, Option<&str>)],
) -> crate::traits::LogBatch {
    lot_log_batch_with_rowids_in_epoch(schema, 1, batch_id, rows)
}

/// [`lot_log_batch_with_rowids`] written in `epoch` (`__seq` and the log's epoch column), e.g.
/// the rows an older source generation left in the log before a SwitchSource.
pub fn lot_log_batch_with_rowids_in_epoch(
    schema: &Arc<TableSchema>,
    epoch: u32,
    batch_id: u64,
    rows: &[(u64, i64, Option<&str>)],
) -> crate::traits::LogBatch {
    let src_rows: Vec<Row> = rows
        .iter()
        .map(|(serial, created_us, _)| {
            lot_row(
                &format!("L{serial}"),
                *serial as i64,
                created_us / 1000,
                *serial,
            )
        })
        .collect();
    let source = rows_to_batch(schema, &src_rows).expect("rows match the schema");
    let serials: Vec<u64> = rows.iter().map(|r| r.0).collect();
    let created: Vec<i64> = rows.iter().map(|r| r.1).collect();
    let rowids: Vec<Option<String>> = rows.iter().map(|r| r.2.map(str::to_string)).collect();
    let ops = vec![crate::traits::CdcOp::Insert; rows.len()];
    let seqs: Vec<i128> = serials
        .iter()
        .map(|s| dse_core::seq::encode(epoch, *s, 0).expect("seq"))
        .collect();
    let log_ids: Vec<u64> = serials.iter().map(|s| batch_id * 1_000_000 + s).collect();
    let label = format!("log_{batch_id}");
    let data = schema
        .build_log_batch(
            source.columns().to_vec(),
            &crate::payload::LogMeta {
                serial_ids: &serials,
                ops: &ops,
                created_us: &created,
                seqs: &seqs,
                log_ids: &log_ids,
                src: "MFGA",
                epoch,
                batch_id,
                split_id: None,
                job_id: 1,
                worker: "test",
                label: &label,
                extracted_at_us: created.first().copied().unwrap_or(0),
                cdc_rowids: Some(&rowids),
            },
        )
        .expect("log batch");
    crate::traits::LogBatch {
        table: schema.table.clone(),
        schema: Arc::clone(schema),
        batch_id,
        label,
        data,
        bytes_len: 0,
    }
}

/// Snapshot fake for GSS tests ([`crate::gss`]): lot rows stored at Oracle ROWIDs.
///
/// `RowId` splits select rows by Oracle's ROWID order. Each statement (one `read` sequence of
/// a split, up to `None`) returns its rows in a scrambled order, like a ROWID range scan that
/// visits extents out of ROWID order, in batches of `batch_rows`, sleeping `row_cost` per row
/// (tokio time, so paused-clock tests measure makespan). `statements` counts statements.
pub struct RowIdSource {
    pub schema: Arc<TableSchema>,
    rows: Arc<Vec<(String, Row)>>,
    cuts: crate::gss::SplitCuts,
    row_cost: std::time::Duration,
    batch_rows: usize,
    pub statements: Arc<std::sync::atomic::AtomicUsize>,
    /// The range of every statement, in order.
    pub reads: Arc<std::sync::Mutex<Vec<dse_core::SplitPayload>>>,
    plan: Vec<dse_core::Split>,
    gate: Option<OracleGate>,
}

/// A source-side `oracle:{source}` slot, taken per statement (as the worker's bounded source).
#[derive(Clone)]
struct OracleGate {
    limiter: Arc<dyn dse_core::traits::ConcurrencyLimiter>,
    owner: String,
    limit: usize,
    ttl: std::time::Duration,
}

impl OracleGate {
    /// Waits (polling) until a slot is free, as the worker's bounded source does.
    async fn acquire(&self) -> Result<dse_core::traits::Lease> {
        loop {
            if let Some(l) = self
                .limiter
                .acquire("oracle:ROWID_FAKE", &self.owner, self.limit, self.ttl)
                .await?
            {
                return Ok(l);
            }
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
    }
}

impl RowIdSource {
    /// Every statement takes an `oracle:ROWID_FAKE` slot of `limiter` itself (released at its
    /// end) and [`crate::traits::EngineSource::gates_oracle_slots`] says so.
    pub fn with_oracle_gate(
        mut self,
        limiter: Arc<dyn dse_core::traits::ConcurrencyLimiter>,
        owner: &str,
        limit: usize,
        ttl: std::time::Duration,
    ) -> Self {
        self.gate = Some(OracleGate {
            limiter,
            owner: owner.into(),
            limit,
            ttl,
        });
        self
    }

    /// `plan_snapshot_splits` returns `splits` (for jobs that plan through the source).
    pub fn with_plan(mut self, splits: Vec<dse_core::Split>) -> Self {
        self.plan = splits;
        self
    }

    /// `rows`: `(rowid, uk)`; each row is `lot_row(uk, i, 0, 1)` for its position `i`.
    pub fn new(
        schema: Arc<TableSchema>,
        rows: &[(String, String)],
        cuts: crate::gss::SplitCuts,
        row_cost: std::time::Duration,
        batch_rows: usize,
    ) -> Self {
        Self {
            schema,
            rows: Arc::new(
                rows.iter()
                    .enumerate()
                    .map(|(i, (rid, uk))| (rid.clone(), lot_row(uk, i as i64, 0, 1)))
                    .collect(),
            ),
            cuts,
            row_cost,
            batch_rows: batch_rows.max(1),
            statements: Arc::default(),
            reads: Arc::default(),
            plan: Vec::new(),
            gate: None,
        }
    }

    pub fn statements(&self) -> usize {
        self.statements.load(std::sync::atomic::Ordering::Relaxed)
    }
}

struct RowIdReader {
    schema: Arc<TableSchema>,
    rows: Arc<Vec<(String, Row)>>,
    row_cost: std::time::Duration,
    batch_rows: usize,
    statements: Arc<std::sync::atomic::AtomicUsize>,
    reads: Arc<std::sync::Mutex<Vec<dse_core::SplitPayload>>>,
    queue: Option<std::collections::VecDeque<Row>>,
    gate: Option<OracleGate>,
    slot: Option<dse_core::traits::Lease>,
}

fn rowid_in(payload: &dse_core::SplitPayload, rid: &str) -> Result<bool> {
    use dse_core::rowid::cmp_rowid_text;
    use std::cmp::Ordering;
    let dse_core::SplitPayload::RowId { lower, upper } = payload else {
        return Err(dse_core::Error::InvalidInput(format!(
            "RowIdSource reads RowId splits only, not {payload:?}"
        )));
    };
    Ok(lower
        .as_deref()
        .is_none_or(|l| cmp_rowid_text(rid, l) != Ordering::Less)
        && upper
            .as_deref()
            .is_none_or(|h| cmp_rowid_text(rid, h) == Ordering::Less))
}

#[async_trait::async_trait]
impl dse_core::traits::Source for RowIdReader {
    fn capabilities(&self) -> dse_core::traits::SourceCapabilities {
        dse_core::traits::SourceCapabilities {
            chunking: true,
            ..Default::default()
        }
    }

    async fn read(&mut self, split: &dse_core::Split) -> Result<Option<RecordBatch>> {
        if self.queue.is_none() {
            if let Some(g) = &self.gate {
                self.slot = Some(g.acquire().await?);
            }
            let n = self
                .statements
                .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            if let Ok(mut r) = self.reads.lock() {
                r.push(split.payload.clone());
            }
            let mut hit = Vec::new();
            for (rid, row) in self.rows.iter() {
                if rowid_in(&split.payload, rid)? {
                    hit.push(row.clone());
                }
            }
            // Scramble deterministically: rows of one statement come in no particular order.
            let mut state = (n as u64).wrapping_mul(0x9E37_79B9_7F4A_7C15) | 1;
            for i in (1..hit.len()).rev() {
                state ^= state << 13;
                state ^= state >> 7;
                state ^= state << 17;
                hit.swap(i, (state % (i as u64 + 1)) as usize);
            }
            self.queue = Some(hit.into());
        }
        let q = self.queue.as_mut().expect("statement open");
        if q.is_empty() {
            self.queue = None;
            if let (Some(g), Some(l)) = (&self.gate, self.slot.take()) {
                g.limiter.release(&l).await?;
            }
            return Ok(None);
        }
        let take = q.len().min(self.batch_rows);
        let rows: Vec<Row> = q.drain(..take).collect();
        if !self.row_cost.is_zero() {
            tokio::time::sleep(self.row_cost * take as u32).await;
        }
        rows_to_batch(&self.schema, &rows).map(Some)
    }
}

#[async_trait::async_trait]
impl crate::traits::EngineSource for RowIdSource {
    fn source_name(&self) -> &str {
        "ROWID_FAKE"
    }
    fn open_reader(&self) -> Box<dyn dse_core::traits::Source> {
        Box::new(RowIdReader {
            schema: Arc::clone(&self.schema),
            rows: Arc::clone(&self.rows),
            row_cost: self.row_cost,
            batch_rows: self.batch_rows,
            statements: Arc::clone(&self.statements),
            reads: Arc::clone(&self.reads),
            queue: None,
            gate: self.gate.clone(),
            slot: None,
        })
    }
    fn gates_oracle_slots(&self) -> bool {
        self.gate.is_some()
    }
    async fn split_cuts(&self, _: &str) -> Result<crate::gss::SplitCuts> {
        Ok(self.cuts.clone())
    }
    async fn max_serial_id(&self, _: &str) -> Result<Option<u64>> {
        Ok(None)
    }
    async fn binary_search_serial_by_time(&self, _: &str, _: i64) -> Result<Option<u64>> {
        Ok(None)
    }
    async fn max_watermark(&self, _: &str) -> Result<Option<i64>> {
        Ok(None)
    }
    async fn plan_snapshot_splits(
        &self,
        _: u64,
        _: &str,
        _: usize,
    ) -> Result<Vec<dse_core::Split>> {
        if self.plan.is_empty() {
            return Err(dse_core::Error::InvalidInput(
                "RowIdSource takes its splits from the test".into(),
            ));
        }
        Ok(self.plan.clone())
    }
    async fn reconcile_cdc_distinct_count(&self, _: &str, _: u64, _: u64) -> Result<u64> {
        Ok(0)
    }
    fn current_time_ms(&self) -> i64 {
        0
    }
}
