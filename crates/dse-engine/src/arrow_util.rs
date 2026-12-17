//! Arrow `RecordBatch` encoding/decoding helpers bridging [`dse_core::traits::Source`]
//! with `dse-engine` CDC, snapshot, and incremental row records.

use crate::traits::CdcOp;
use arrow::array::{Array, Int64Array, StringArray, UInt64Array};
use arrow::datatypes::{DataType, Field, Schema};
use dse_core::{Error, RecordBatch, Result};
use std::sync::Arc;

/// Decoded CDC row emitted by a CDC [`dse_core::traits::Source`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DecodedCdcRow {
    pub serial_id: u64,
    pub op: CdcOp,
    pub cdc_created_at_ms: i64,
    pub uk: String,
    pub value: i64,
    pub updated_at_ms: i64,
    pub source_version: u64,
}

/// Decoded source row emitted by a snapshot or incremental [`dse_core::traits::Source`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DecodedDataRow {
    pub uk: String,
    pub value: i64,
    pub updated_at_ms: i64,
    pub source_version: u64,
}

pub fn cdc_schema() -> Arc<Schema> {
    Arc::new(Schema::new(vec![
        Field::new("__serial_id", DataType::UInt64, false),
        Field::new("__op", DataType::Utf8, false),
        Field::new("__cdc_created_at_ms", DataType::Int64, false),
        Field::new("uk", DataType::Utf8, false),
        Field::new("value", DataType::Int64, false),
        Field::new("updated_at_ms", DataType::Int64, false),
        Field::new("source_version", DataType::UInt64, false),
    ]))
}

pub fn data_schema() -> Arc<Schema> {
    Arc::new(Schema::new(vec![
        Field::new("uk", DataType::Utf8, false),
        Field::new("value", DataType::Int64, false),
        Field::new("updated_at_ms", DataType::Int64, false),
        Field::new("source_version", DataType::UInt64, false),
    ]))
}

pub fn encode_cdc_batch(rows: &[DecodedCdcRow]) -> Result<RecordBatch> {
    let serials = UInt64Array::from_iter_values(rows.iter().map(|r| r.serial_id));
    let ops = StringArray::from_iter_values(rows.iter().map(|r| r.op.as_str()));
    let cdc_ts = Int64Array::from_iter_values(rows.iter().map(|r| r.cdc_created_at_ms));
    let uks = StringArray::from_iter_values(rows.iter().map(|r| r.uk.as_str()));
    let vals = Int64Array::from_iter_values(rows.iter().map(|r| r.value));
    let upd = Int64Array::from_iter_values(rows.iter().map(|r| r.updated_at_ms));
    let vers = UInt64Array::from_iter_values(rows.iter().map(|r| r.source_version));

    RecordBatch::try_new(
        cdc_schema(),
        vec![
            Arc::new(serials),
            Arc::new(ops),
            Arc::new(cdc_ts),
            Arc::new(uks),
            Arc::new(vals),
            Arc::new(upd),
            Arc::new(vers),
        ],
    )
    .map_err(|e| Error::Backend(format!("arrow encode cdc batch failed: {e}")))
}

pub fn decode_cdc_batch(batch: &RecordBatch) -> Result<Vec<DecodedCdcRow>> {
    let serials = col_u64(batch, "__serial_id")?;
    let ops = col_str(batch, "__op")?;
    let cdc_ts = col_i64(batch, "__cdc_created_at_ms")?;
    let uks = col_str(batch, "uk")?;
    let vals = col_i64(batch, "value")?;
    let upd = col_i64(batch, "updated_at_ms")?;
    let vers = col_u64(batch, "source_version")?;

    let mut out = Vec::with_capacity(batch.num_rows());
    for i in 0..batch.num_rows() {
        out.push(DecodedCdcRow {
            serial_id: serials.value(i),
            op: CdcOp::parse(ops.value(i))?,
            cdc_created_at_ms: cdc_ts.value(i),
            uk: uks.value(i).to_string(),
            value: vals.value(i),
            updated_at_ms: upd.value(i),
            source_version: vers.value(i),
        });
    }
    Ok(out)
}

pub fn encode_data_batch(rows: &[DecodedDataRow]) -> Result<RecordBatch> {
    let uks = StringArray::from_iter_values(rows.iter().map(|r| r.uk.as_str()));
    let vals = Int64Array::from_iter_values(rows.iter().map(|r| r.value));
    let upd = Int64Array::from_iter_values(rows.iter().map(|r| r.updated_at_ms));
    let vers = UInt64Array::from_iter_values(rows.iter().map(|r| r.source_version));

    RecordBatch::try_new(
        data_schema(),
        vec![
            Arc::new(uks),
            Arc::new(vals),
            Arc::new(upd),
            Arc::new(vers),
        ],
    )
    .map_err(|e| Error::Backend(format!("arrow encode data batch failed: {e}")))
}

pub fn decode_data_batch(batch: &RecordBatch) -> Result<Vec<DecodedDataRow>> {
    let uks = col_str(batch, "uk")?;
    let vals = col_i64(batch, "value")?;
    let upd = col_i64(batch, "updated_at_ms")?;
    let vers = col_u64(batch, "source_version")?;

    let mut out = Vec::with_capacity(batch.num_rows());
    for i in 0..batch.num_rows() {
        out.push(DecodedDataRow {
            uk: uks.value(i).to_string(),
            value: vals.value(i),
            updated_at_ms: upd.value(i),
            source_version: vers.value(i),
        });
    }
    Ok(out)
}

fn col_u64<'a>(batch: &'a RecordBatch, name: &str) -> Result<&'a UInt64Array> {
    batch
        .column_by_name(name)
        .and_then(|c| c.as_any().downcast_ref::<UInt64Array>())
        .ok_or_else(|| Error::InvalidInput(format!("missing UInt64 column '{name}'")))
}

fn col_i64<'a>(batch: &'a RecordBatch, name: &str) -> Result<&'a Int64Array> {
    batch
        .column_by_name(name)
        .and_then(|c| c.as_any().downcast_ref::<Int64Array>())
        .ok_or_else(|| Error::InvalidInput(format!("missing Int64 column '{name}'")))
}

fn col_str<'a>(batch: &'a RecordBatch, name: &str) -> Result<&'a StringArray> {
    batch
        .column_by_name(name)
        .and_then(|c| c.as_any().downcast_ref::<StringArray>())
        .ok_or_else(|| Error::InvalidInput(format!("missing Utf8 column '{name}'")))
}
