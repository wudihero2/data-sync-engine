//! Convert fetched Oracle rows into Arrow `RecordBatch`es with UTC timezone conversion.

use crate::schema::ReadColumn;
use crate::types::{OracleColumnType, parse_decimal128};
use crate::tz::{DstAmbiguityWarning, oracle_timestamp_to_utc};
use arrow::array::{
    ArrayRef, BinaryBuilder, Decimal128Builder, Float32Builder, Float64Builder, Int64Builder,
    StringBuilder, TimestampMicrosecondBuilder,
};
use arrow::datatypes::{DataType, SchemaRef};
use arrow::record_batch::RecordBatch;
use chrono_tz::Tz;
use dse_core::{Error, Result};
use std::sync::Arc;

/// Columnar builder accumulating Oracle rows into one Arrow `RecordBatch`.
pub struct RecordBatchBuilder {
    schema: SchemaRef,
    columns: Vec<ReadColumn>,
    builders: Vec<ColBuilder>,
    source_tz: Tz,
    row_count: usize,
    dst_warnings: Vec<DstAmbiguityWarning>,
}

enum ColBuilder {
    Int64(Int64Builder),
    Decimal128 {
        builder: Decimal128Builder,
        precision: u8,
        scale: i8,
    },
    Float32(Float32Builder),
    Float64(Float64Builder),
    Utf8(StringBuilder),
    Binary(BinaryBuilder),
    TimestampUtc(TimestampMicrosecondBuilder),
}

impl RecordBatchBuilder {
    /// `columns` must line up with the SELECT list and with `schema`'s fields.
    pub fn new(
        columns: Vec<ReadColumn>,
        schema: SchemaRef,
        source_tz: Tz,
        capacity: usize,
    ) -> Result<Self> {
        if columns.len() != schema.fields().len() {
            return Err(Error::InvalidInput(format!(
                "read plan has {} columns but schema has {} fields",
                columns.len(),
                schema.fields().len()
            )));
        }
        let mut builders = Vec::with_capacity(columns.len());
        for (col, field) in columns.iter().zip(schema.fields()) {
            if field.data_type() != &col.arrow_type {
                return Err(Error::InvalidInput(format!(
                    "column {} reads as {:?} but schema field {} is {:?}",
                    col.name,
                    col.arrow_type,
                    field.name(),
                    field.data_type()
                )));
            }
            let b = match col.arrow_type.clone() {
                DataType::Int64 => ColBuilder::Int64(Int64Builder::with_capacity(capacity)),
                DataType::Decimal128(p, s) => ColBuilder::Decimal128 {
                    builder: Decimal128Builder::with_capacity(capacity)
                        .with_precision_and_scale(p, s)
                        .map_err(|e| Error::Backend(format!("Arrow Decimal128 builder: {e}")))?,
                    precision: p,
                    scale: s,
                },
                DataType::Float32 => ColBuilder::Float32(Float32Builder::with_capacity(capacity)),
                DataType::Float64 => ColBuilder::Float64(Float64Builder::with_capacity(capacity)),
                DataType::Utf8 => {
                    ColBuilder::Utf8(StringBuilder::with_capacity(capacity, capacity * 16))
                }
                DataType::Binary => {
                    ColBuilder::Binary(BinaryBuilder::with_capacity(capacity, capacity * 16))
                }
                DataType::Timestamp(_, _) => ColBuilder::TimestampUtc(
                    TimestampMicrosecondBuilder::with_capacity(capacity).with_timezone("UTC"),
                ),
                other => {
                    return Err(Error::InvalidInput(format!(
                        "unsupported Arrow type {other:?} for column {}",
                        col.name
                    )));
                }
            };
            builders.push(b);
        }

        Ok(Self {
            schema,
            columns,
            builders,
            source_tz,
            row_count: 0,
            dst_warnings: Vec::new(),
        })
    }

    pub fn len(&self) -> usize {
        self.row_count
    }

    pub fn is_empty(&self) -> bool {
        self.row_count == 0
    }

    /// Append one `oracle::Row` matching the schema column order.
    pub fn append_row(&mut self, row: &oracle::Row) -> Result<()> {
        for (idx, (col, builder)) in self
            .columns
            .iter()
            .zip(self.builders.iter_mut())
            .enumerate()
        {
            match builder {
                ColBuilder::Int64(b) => {
                    let v: Option<i64> = row
                        .get(idx)
                        .map_err(|e| Error::Backend(format!("read {} (i64): {e}", col.name)))?;
                    b.append_option(v);
                }
                ColBuilder::Decimal128 {
                    builder,
                    precision,
                    scale,
                } => {
                    let s: Option<String> = row
                        .get(idx)
                        .map_err(|e| Error::Backend(format!("read {} (decimal): {e}", col.name)))?;
                    match s {
                        Some(text) => {
                            let parsed =
                                parse_decimal128(&text, *precision, *scale).map_err(|e| {
                                    Error::InvalidInput(format!(
                                        "column {} value {text} does not fit DECIMAL({precision},{scale}): {e}; \
                                         set a NUMBER override for this column",
                                        col.name
                                    ))
                                })?;
                            builder.append_value(parsed);
                        }
                        None => builder.append_null(),
                    }
                }
                ColBuilder::Float32(b) => {
                    let v: Option<f32> = row
                        .get(idx)
                        .map_err(|e| Error::Backend(format!("read {} (f32): {e}", col.name)))?;
                    b.append_option(v);
                }
                ColBuilder::Float64(b) => {
                    let v: Option<f64> = row
                        .get(idx)
                        .map_err(|e| Error::Backend(format!("read {} (f64): {e}", col.name)))?;
                    b.append_option(v);
                }
                ColBuilder::Utf8(b) => {
                    let v: Option<String> = row
                        .get(idx)
                        .map_err(|e| Error::Backend(format!("read {} (utf8): {e}", col.name)))?;
                    match v {
                        Some(mut s) => {
                            if matches!(col.oracle_type, OracleColumnType::Number { .. }) {
                                normalize_odpic_number(&mut s);
                            }
                            b.append_value(s);
                        }
                        None => b.append_null(),
                    }
                }
                ColBuilder::Binary(b) => {
                    let v: Option<Vec<u8>> = row
                        .get(idx)
                        .map_err(|e| Error::Backend(format!("read {} (binary): {e}", col.name)))?;
                    b.append_option(v.as_deref());
                }
                ColBuilder::TimestampUtc(b) => {
                    let ts: Option<oracle::sql_type::Timestamp> = row
                        .get(idx)
                        .map_err(|e| Error::Backend(format!("read {} (ts): {e}", col.name)))?;
                    match ts {
                        Some(t) => {
                            let (utc, warn) = oracle_timestamp_to_utc(
                                &t,
                                col.oracle_type.has_explicit_tz(),
                                self.source_tz,
                            )?;
                            if let Some(w) = warn {
                                self.dst_warnings.push(w);
                            }
                            b.append_value(utc.timestamp_micros());
                        }
                        None => b.append_null(),
                    }
                }
            }
        }
        self.row_count += 1;
        Ok(())
    }

    /// Finish the current batch, returning `(RecordBatch, dst_warnings)` and resetting the builder.
    pub fn finish(&mut self) -> Result<(RecordBatch, Vec<DstAmbiguityWarning>)> {
        let arrays: Vec<ArrayRef> = self
            .builders
            .iter_mut()
            .map(|b| match b {
                ColBuilder::Int64(x) => Arc::new(x.finish()) as ArrayRef,
                ColBuilder::Decimal128 { builder, .. } => Arc::new(builder.finish()) as ArrayRef,
                ColBuilder::Float32(x) => Arc::new(x.finish()) as ArrayRef,
                ColBuilder::Float64(x) => Arc::new(x.finish()) as ArrayRef,
                ColBuilder::Utf8(x) => Arc::new(x.finish()) as ArrayRef,
                ColBuilder::Binary(x) => Arc::new(x.finish()) as ArrayRef,
                ColBuilder::TimestampUtc(x) => Arc::new(x.finish()) as ArrayRef,
            })
            .collect();
        self.row_count = 0;
        let warnings = std::mem::take(&mut self.dst_warnings);
        let batch = RecordBatch::try_new(self.schema.clone(), arrays)
            .map_err(|e| Error::Backend(format!("Arrow RecordBatch build failed: {e}")))?;
        Ok((batch, warnings))
    }
}

/// Normalize ODPI-C's `.5` / `-.5` decimal formatting to `0.5` / `-0.5`.
fn normalize_odpic_number(s: &mut String) {
    if let Some(rest) = s.strip_prefix("-.") {
        *s = format!("-0.{rest}");
    } else if s.starts_with('.') {
        s.insert(0, '0');
    }
}

/// Slice a single `RecordBatch` into sub-batches according to exclusive end indices
/// returned by `dse_core::cdc_holes::batch_ends`.
pub fn slice_record_batch(batch: &RecordBatch, ends: &[usize]) -> Vec<RecordBatch> {
    let mut out = Vec::with_capacity(ends.len());
    let mut start = 0usize;
    for &end in ends {
        if end > start {
            out.push(batch.slice(start, end - start));
            start = end;
        }
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn normalizes_odpic_leading_dot_numbers() {
        let mut a = ".5".to_string();
        normalize_odpic_number(&mut a);
        assert_eq!(a, "0.5");

        let mut b = "-.25".to_string();
        normalize_odpic_number(&mut b);
        assert_eq!(b, "-0.25");

        let mut c = "12.34".to_string();
        normalize_odpic_number(&mut c);
        assert_eq!(c, "12.34");
    }
}
