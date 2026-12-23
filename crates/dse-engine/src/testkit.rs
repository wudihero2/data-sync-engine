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
