//! Generic Arrow row payload: [`TableSchema`] and the `log` / `raw` batch layouts.
//!
//! # Batches the engine sees and produces
//!
//! | Batch | Columns |
//! |---|---|
//! | CDC read ([`crate::EngineSource`], CDC splits) | source columns + the Oracle CDC columns named by [`CdcColumns`] (serial id `Int64`, op `Utf8`, created-at `Timestamp(us, UTC)`) |
//! | snapshot / incremental read | source columns |
//! | [`crate::LogBatch`] | source columns + [`LOG_META`] metadata columns |
//! | [`crate::RawWriteBatch`] | source columns + [`RAW_META`] metadata columns |
//!
//! Source columns keep the schema's order, names and Arrow types. Metadata columns follow,
//! named through the table's [`MetaColumnNames`] (never a hard-coded physical name) and tagged
//! with field metadata `dse:meta = <logical key>` so a batch describes itself.
//!
//! Left out on purpose: `ingested_at` and `written_at` (Doris fills them with
//! `DEFAULT CURRENT_TIMESTAMP`) and the log's `json_payload` (the Doris sink packs the source
//! columns into the `VARIANT`; keeping them as typed Arrow columns lets every sink choose).

use crate::row::{Datum, Row, RowKey, datum_at};
use crate::traits::CdcOp;
use arrow::array::{
    Array, ArrayRef, Date32Array, Decimal128Array, Int8Array, Int32Array, Int64Array, StringArray,
    TimestampMicrosecondArray,
};
use arrow::compute::interleave;
use arrow::datatypes::{DataType, Field, Schema, SchemaRef, TimeUnit};
use dse_core::meta_columns::{MetaColumn, MetaColumnNames};
use dse_core::time_capture::CdcCaptureMode;
use dse_core::{Error, RecordBatch, Result};
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::sync::Arc;

/// Field metadata key carrying the logical metadata column (`MetaColumn::key`).
pub const FIELD_META_KEY: &str = "dse:meta";

/// Metadata columns of a [`crate::LogBatch`], in order.
pub const LOG_META: [MetaColumn; 15] = [
    MetaColumn::CdcDate,
    MetaColumn::SerialId,
    MetaColumn::Op,
    MetaColumn::CdcCreatedAt,
    MetaColumn::Src,
    MetaColumn::Epoch,
    MetaColumn::Seq,
    MetaColumn::BatchId,
    MetaColumn::SplitId,
    MetaColumn::JobId,
    MetaColumn::Worker,
    MetaColumn::Label,
    MetaColumn::LogId,
    MetaColumn::ExtractedAt,
    MetaColumn::CdcRowid,
];

/// Metadata columns of a [`crate::RawWriteBatch`], in order (docs/schema.md section 3).
pub const RAW_META: [MetaColumn; 16] = [
    MetaColumn::SerialId,
    MetaColumn::Op,
    MetaColumn::CdcCreatedAt,
    MetaColumn::Src,
    MetaColumn::Epoch,
    MetaColumn::LogId,
    MetaColumn::BatchId,
    MetaColumn::Seq,
    MetaColumn::Mode,
    MetaColumn::JobId,
    MetaColumn::SplitId,
    MetaColumn::Worker,
    MetaColumn::ExtractedAt,
    MetaColumn::IsDeleted,
    MetaColumn::DeletedAt,
    MetaColumn::WriteId,
];

/// Arrow type of `__seq` (Doris `LARGEINT`).
pub const SEQ_TYPE: DataType = DataType::Decimal128(38, 0);

fn utc_us() -> DataType {
    DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into()))
}

/// Arrow type and nullability of a metadata column in the log or raw layout.
pub fn meta_type(col: MetaColumn, raw: bool) -> (DataType, bool) {
    use MetaColumn::*;
    match col {
        CdcDate => (DataType::Date32, false),
        SerialId | LogId | BatchId => (DataType::Int64, raw),
        Op => (DataType::Utf8, raw),
        CdcCreatedAt => (utc_us(), raw),
        Src | Worker | Label | Mode => (DataType::Utf8, false),
        Epoch => (DataType::Int32, false),
        Seq => (SEQ_TYPE, false),
        SplitId => (DataType::Int64, true),
        JobId | WriteId => (DataType::Int64, false),
        ExtractedAt | IngestedAt | WrittenAt => (utc_us(), false),
        DeletedAt => (utc_us(), true),
        IsDeleted => (DataType::Int8, false),
        JsonPayload => (DataType::Utf8, false),
        // `ROWIDTOCHAR` text; NULL for serial-mode tables.
        CdcRowid => (DataType::Utf8, true),
    }
}

/// One source column.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ColumnDef {
    pub name: String,
    pub data_type: DataType,
    pub nullable: bool,
}

impl ColumnDef {
    pub fn new(name: impl Into<String>, data_type: DataType, nullable: bool) -> Self {
        Self {
            name: name.into(),
            data_type,
            nullable,
        }
    }
}

/// Oracle CDC table column names (`dse_source_oracle::CdcColumnNames`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CdcColumns {
    pub serial_id: String,
    pub op: String,
    pub created_at: String,
    /// Optional `CDC_SCN` column of a time-mode queue table (orders `__seq` when present).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub scn: Option<String>,
}

impl Default for CdcColumns {
    fn default() -> Self {
        Self {
            serial_id: "SERIAL_ID".into(),
            op: "OP_TYPE".into(),
            created_at: "CDC_CREATED_AT".into(),
            scn: None,
        }
    }
}

/// Name of the `ROWIDTOCHAR(ROWID)` column in time-mode CDC read batches (the Oracle reader's
/// `CDC_ROWID_ALIAS`).
pub const CDC_ROWID_COLUMN: &str = "CDC_ROWID";

/// What the engine needs to know about one synced table.
///
/// It mirrors `dse_source_oracle::SourceSchema` (columns with Arrow types, the unique key and
/// the CDC column names) and adds the table's [`MetaColumnNames`]. It is an engine-side struct
/// rather than a dependency on `dse-source-oracle` so the engine, its fakes and any other
/// source stay free of the `oracle` crate (ODPI-C, built from C) and the Oracle type mapping;
/// whoever owns both (the worker) converts with
/// `TableSchema::new(name, cols.map(|c| ColumnDef::new(c.name, c.arrow_type, c.nullable)), uk, cdc, meta)`.
/// Not serde: the binding is stored as config, and the Arrow types are derived from the source
/// at run time.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TableSchema {
    /// Logical table name used by the engine (`Split::table`, state, leases).
    pub table: String,
    pub columns: Vec<ColumnDef>,
    /// Unique key columns, in key order; the key is their composite.
    pub unique_key: Vec<String>,
    pub cdc: CdcColumns,
    pub meta: MetaColumnNames,
    /// Watermark column for `BatchIncr`: a timestamp or date (positions are UTC epoch
    /// milliseconds) or an exact number of at most 18 digits (positions are the value scaled
    /// to an integer, see [`WatermarkKind`]).
    pub watermark_column: Option<String>,
    /// Time zone of a TZ-naive (`DATE` / `TIMESTAMP`) watermark column: the source zone the
    /// wall clock is read in. `None` for an explicit-TZ column, a number, or an unknown source.
    /// Used by the DST overlap guard (`dse_pipeline::runners::check_incr_dst_overlap`).
    pub watermark_tz: Option<chrono_tz::Tz>,
    /// How the CDC queue table is captured (`Serial` unless set with
    /// [`Self::with_capture_mode`]).
    pub capture_mode: CdcCaptureMode,
    /// Time zone of a TZ-naive time-capture `CDC_CREATED_AT` column: the reader's native
    /// coordinates are this zone's wall clock (`None`: UTC, an explicit-TZ column). See
    /// [`crate::native_time`].
    pub created_at_tz: Option<chrono_tz::Tz>,
    /// Source type of the time-capture `CDC_CREATED_AT` column (e.g. `TIMESTAMP(6)`), when
    /// known; SwitchSource compares it across sources ([`TimeColumn`]).
    pub created_at_type: Option<String>,
}

/// How a `BatchIncr` watermark column orders rows and maps into `__seq`.
///
/// Positions (window bounds, the checkpoint's `incr_watermark_ms`, `max_watermark`) are `i64`:
/// UTC epoch milliseconds for [`WatermarkKind::Time`], the value times `10^scale` for
/// [`WatermarkKind::Number`] (exact: at most 18 digits, so `|position| < 10^18`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WatermarkKind {
    /// `DATE` / `TIMESTAMP*` (Arrow `Timestamp` or `Date32`).
    Time,
    /// Oracle `NUMBER(p, s)`, `p <= 18` (Arrow `Int64`, scale 0, or `Decimal128(p, s)`).
    Number { precision: u8, scale: u32 },
}

/// Largest-plus-one magnitude of a numeric watermark position (18 digits).
pub const NUMBER_WATERMARK_LIMIT: i64 = 1_000_000_000_000_000_000;

impl WatermarkKind {
    pub fn of(dt: &DataType) -> Result<Self> {
        match dt {
            DataType::Timestamp(..) | DataType::Date32 => Ok(Self::Time),
            DataType::Int8 | DataType::Int16 | DataType::Int32 | DataType::Int64 => {
                Ok(Self::Number {
                    precision: 18,
                    scale: 0,
                })
            }
            DataType::Decimal128(p, s) if *s < 0 => Err(Error::InvalidInput(format!(
                "NUMBER({p}, {s}) has a negative scale"
            ))),
            DataType::Decimal128(p, s) if *p <= 18 => Ok(Self::Number {
                precision: *p,
                scale: *s as u32,
            }),
            DataType::Decimal128(p, _) => Err(Error::InvalidInput(format!(
                "NUMBER of {p} digits: a sequence NUMBER must have at most 18 digits"
            ))),
            DataType::Utf8 | DataType::LargeUtf8 => {
                dse_core::seq::map_string("").map(|_| Self::Time)
            }
            other => Err(Error::InvalidInput(format!(
                "{other} is not a DATE, TIMESTAMP or exact NUMBER(p <= 18)"
            ))),
        }
    }

    pub fn is_number(self) -> bool {
        matches!(self, Self::Number { .. })
    }

    /// A position below every value of this kind (the open lower bound of a first round).
    pub fn floor(self) -> i64 {
        match self {
            // Before any realistic watermark (1900-01-01).
            Self::Time => -2_208_988_800_000,
            Self::Number { .. } => -NUMBER_WATERMARK_LIMIT,
        }
    }
}

/// The coordinates of a time-capture created-at column on one source: its zone (`None`: an
/// explicit-TZ column read in UTC) and its source type.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TimeColumn {
    pub tz: Option<chrono_tz::Tz>,
    pub type_name: Option<String>,
}

impl TimeColumn {
    /// Whether time-capture state (native micros) and anchors of `self` mean the same instants
    /// on `other`: both explicit-TZ (UTC coordinates), or the same zone and the same type.
    pub fn same_coordinates(&self, other: &TimeColumn) -> bool {
        (self.tz.is_none() && other.tz.is_none()) || self == other
    }

    fn describe(&self) -> String {
        let ty = self.type_name.as_deref().unwrap_or("unknown type");
        match self.tz {
            None => format!("{ty} (UTC)"),
            Some(tz) => format!("{ty} in {tz}"),
        }
    }
}

/// Refuse a SwitchSource of time-capture `table` between created-at columns with different
/// coordinates (zone or type), unless both are explicit-TZ.
pub fn check_switch_time_column(table: &str, old: &TimeColumn, new: &TimeColumn) -> Result<()> {
    if old.same_coordinates(new) {
        return Ok(());
    }
    Err(Error::InvalidInput(format!(
        "SwitchSource of time-capture table {table}: the created-at column is {} on the current \
         source but {} on the target; time-capture state is kept in the column's native time \
         zone, so both sources must use the same zone and type (or both TIMESTAMP WITH TIME \
         ZONE). Rebaseline the table on the target instead (DataInit after switching capture)",
        old.describe(),
        new.describe()
    )))
}

impl TableSchema {
    pub fn new(
        table: impl Into<String>,
        columns: impl IntoIterator<Item = ColumnDef>,
        unique_key: impl IntoIterator<Item = impl Into<String>>,
        cdc: CdcColumns,
        meta: MetaColumnNames,
    ) -> Result<Self> {
        let s = Self {
            table: table.into(),
            columns: columns.into_iter().collect(),
            unique_key: unique_key.into_iter().map(Into::into).collect(),
            cdc,
            meta,
            watermark_column: None,
            watermark_tz: None,
            capture_mode: CdcCaptureMode::Serial,
            created_at_tz: None,
            created_at_type: None,
        };
        s.validate()?;
        Ok(s)
    }

    pub fn with_capture_mode(mut self, mode: CdcCaptureMode) -> Self {
        self.capture_mode = mode;
        self
    }

    pub fn with_created_at_tz(mut self, tz: Option<chrono_tz::Tz>) -> Self {
        self.created_at_tz = tz;
        self
    }

    pub fn with_created_at_type(mut self, ty: Option<String>) -> Self {
        self.created_at_type = ty;
        self
    }

    /// The created-at coordinates of this schema's source.
    pub fn time_column(&self) -> TimeColumn {
        TimeColumn {
            tz: self.created_at_tz,
            type_name: self.created_at_type.clone(),
        }
    }

    /// Native micros (see [`crate::native_time`]) of the UTC instant `utc_us`.
    pub fn native_created_us(&self, utc_us: i64) -> i64 {
        crate::native_time::utc_to_native(self.created_at_tz, utc_us)
    }

    pub fn is_time_mode(&self) -> bool {
        self.capture_mode == CdcCaptureMode::Time
    }

    /// Whether `__seq` uses the SCN time-capture layout (time mode with `CDC_SCN`; see
    /// [`dse_core::seq::encode_scn_time`]).
    pub fn scn_seq_layout(&self) -> bool {
        self.is_time_mode() && self.cdc.scn.is_some()
    }

    /// `__seq` of snapshot rows of `epoch`: below every change of the epoch, above every
    /// value of lower epochs ([`dse_core::seq::epoch_floor`]).
    pub fn snapshot_seq(&self, epoch: u32) -> dse_core::Result<i128> {
        dse_core::seq::epoch_floor(epoch, self.scn_seq_layout())
    }

    pub fn with_watermark(mut self, column: impl Into<String>) -> Result<Self> {
        self.watermark_column = Some(column.into());
        self.validate()?;
        self.watermark_kind()?;
        Ok(self)
    }

    /// Mark the watermark column as TZ-naive wall clock in `tz` (see [`Self::watermark_tz`]).
    pub fn with_watermark_tz(mut self, tz: Option<chrono_tz::Tz>) -> Self {
        self.watermark_tz = tz;
        self
    }

    /// How the watermark (and `seq_column`) values order: time or an exact number
    /// (docs/open-questions.md, 2026-12-17 third discussion 3b). Refused: strings, floats,
    /// decimals of more than 18 digits or with a negative scale.
    pub fn watermark_kind(&self) -> Result<WatermarkKind> {
        let col = self
            .watermark_column
            .as_deref()
            .ok_or_else(|| Error::InvalidInput(format!("{}: no watermark column", self.table)))?;
        let i = self.column_index(col).ok_or_else(|| {
            Error::InvalidInput(format!(
                "{}: watermark column {col} is not a column",
                self.table
            ))
        })?;
        WatermarkKind::of(&self.columns[i].data_type).map_err(|e| {
            Error::InvalidInput(format!(
                "table {}: watermark / seq_column {col} cannot be used: {e}",
                self.table
            ))
        })
    }

    pub fn validate(&self) -> Result<()> {
        let bad = |m: String| Err(Error::InvalidInput(format!("table {}: {m}", self.table)));
        if self.columns.is_empty() {
            return bad("no columns".into());
        }
        if self.unique_key.is_empty() {
            return bad("no unique key".into());
        }
        let mut seen = std::collections::HashSet::new();
        for c in &self.columns {
            if !seen.insert(c.name.to_ascii_lowercase()) {
                return bad(format!("duplicate column {}", c.name));
            }
        }
        for k in &self.unique_key {
            match self.column_index(k) {
                None => return bad(format!("unique key column {k} is not a column")),
                Some(i) if self.columns[i].nullable => {
                    return bad(format!("unique key column {k} is nullable"));
                }
                Some(_) => {}
            }
        }
        if let Some(w) = &self.watermark_column
            && self.column_index(w).is_none()
        {
            return bad(format!("watermark column {w} is not a column"));
        }
        let names: Vec<&str> = self.columns.iter().map(|c| c.name.as_str()).collect();
        self.meta.validate(&names)
    }

    pub fn column_index(&self, name: &str) -> Option<usize> {
        self.columns.iter().position(|c| c.name == name)
    }

    /// Positions of the unique key columns in [`Self::columns`].
    pub fn key_indices(&self) -> Vec<usize> {
        self.unique_key
            .iter()
            .filter_map(|k| self.column_index(k))
            .collect()
    }

    pub fn meta_name(&self, col: MetaColumn) -> &str {
        self.meta.name(col)
    }

    fn source_fields(&self, force_nullable: bool) -> Vec<Field> {
        self.columns
            .iter()
            .map(|c| Field::new(&c.name, c.data_type.clone(), c.nullable || force_nullable))
            .collect()
    }

    fn meta_field(&self, col: MetaColumn, raw: bool) -> Field {
        let (dt, nullable) = meta_type(col, raw);
        Field::new(self.meta.name(col), dt, nullable).with_metadata(HashMap::from([(
            FIELD_META_KEY.to_string(),
            col.key().to_string(),
        )]))
    }

    /// Source columns only (snapshot and incremental reads).
    pub fn source_arrow_schema(&self) -> SchemaRef {
        Arc::new(Schema::new(self.source_fields(false)))
    }

    /// Source columns (nullable, as CDC images may be partial) plus the Oracle CDC columns.
    pub fn cdc_arrow_schema(&self) -> SchemaRef {
        let mut f = self.source_fields(true);
        f.push(Field::new(&self.cdc.serial_id, DataType::Int64, false));
        f.push(Field::new(&self.cdc.op, DataType::Utf8, false));
        f.push(Field::new(&self.cdc.created_at, utc_us(), false));
        Arc::new(Schema::new(f))
    }

    /// Source columns (nullable) plus the time-mode CDC columns: [`CDC_ROWID_COLUMN`], op,
    /// created-at and the optional SCN (`Int64`). Columns are looked up by name, so a reader
    /// may put them in any order.
    pub fn time_cdc_arrow_schema(&self) -> SchemaRef {
        let mut f = self.source_fields(true);
        f.push(Field::new(CDC_ROWID_COLUMN, DataType::Utf8, false));
        f.push(Field::new(&self.cdc.op, DataType::Utf8, false));
        f.push(Field::new(&self.cdc.created_at, utc_us(), false));
        if let Some(scn) = &self.cdc.scn {
            f.push(Field::new(scn, DataType::Int64, false));
        }
        Arc::new(Schema::new(f))
    }

    /// Layout of [`crate::LogBatch::data`].
    pub fn log_arrow_schema(&self) -> SchemaRef {
        let mut f = self.source_fields(true);
        f.extend(LOG_META.iter().map(|c| self.meta_field(*c, false)));
        Arc::new(Schema::new(f))
    }

    /// Layout of [`crate::RawWriteBatch::data`].
    pub fn raw_arrow_schema(&self) -> SchemaRef {
        let mut f = self.source_fields(false);
        f.extend(RAW_META.iter().map(|c| self.meta_field(*c, true)));
        Arc::new(Schema::new(f))
    }

    /// Source columns of `batch` in schema order, looked up by name.
    pub fn source_columns(&self, batch: &RecordBatch) -> Result<Vec<ArrayRef>> {
        self.columns
            .iter()
            .map(|c| {
                let a = batch.column_by_name(&c.name).ok_or_else(|| {
                    Error::InvalidInput(format!("{}: batch has no column {}", self.table, c.name))
                })?;
                if a.data_type() != &c.data_type {
                    return Err(Error::InvalidInput(format!(
                        "{}: column {} is {} in the batch, {} in the schema",
                        self.table,
                        c.name,
                        a.data_type(),
                        c.data_type
                    )));
                }
                Ok(Arc::clone(a))
            })
            .collect()
    }

    /// Metadata column `col` of a log or raw batch, by its physical name.
    pub fn meta_column<'a>(&self, batch: &'a RecordBatch, col: MetaColumn) -> Result<&'a ArrayRef> {
        batch.column_by_name(self.meta.name(col)).ok_or_else(|| {
            Error::InvalidInput(format!(
                "{}: batch has no {} column {}",
                self.table,
                col.key(),
                self.meta.name(col)
            ))
        })
    }

    /// Source row `i` of `batch` and its composite key.
    pub fn row_at(&self, batch: &RecordBatch, i: usize) -> Result<(RowKey, Row)> {
        let cols = self.source_columns(batch)?;
        let row: Row = cols
            .iter()
            .map(|a| datum_at(a.as_ref(), i))
            .collect::<Result<_>>()?;
        let key = self.key_indices().iter().map(|k| row[*k].clone()).collect();
        Ok((key, row))
    }
}

/// Typed access to the CDC columns of a CDC read batch.
pub struct CdcColumnsView<'a> {
    serial: &'a Int64Array,
    op: &'a StringArray,
    created: &'a TimestampMicrosecondArray,
}

impl<'a> CdcColumnsView<'a> {
    pub fn new(schema: &TableSchema, batch: &'a RecordBatch) -> Result<Self> {
        let col = |name: &str| {
            batch.column_by_name(name).ok_or_else(|| {
                Error::InvalidInput(format!("{}: CDC batch has no column {name}", schema.table))
            })
        };
        let wrong = |name: &str| {
            Error::InvalidInput(format!(
                "{}: CDC column {name} has the wrong type",
                schema.table
            ))
        };
        Ok(Self {
            serial: col(&schema.cdc.serial_id)?
                .as_any()
                .downcast_ref()
                .ok_or_else(|| wrong(&schema.cdc.serial_id))?,
            op: col(&schema.cdc.op)?
                .as_any()
                .downcast_ref()
                .ok_or_else(|| wrong(&schema.cdc.op))?,
            created: col(&schema.cdc.created_at)?
                .as_any()
                .downcast_ref()
                .ok_or_else(|| wrong(&schema.cdc.created_at))?,
        })
    }

    pub fn serial(&self, i: usize) -> Result<u64> {
        u64::try_from(self.serial.value(i)).map_err(|_| {
            Error::InvalidInput(format!("negative serial id {}", self.serial.value(i)))
        })
    }

    pub fn op(&self, i: usize) -> Result<CdcOp> {
        CdcOp::parse(self.op.value(i).trim())
    }

    pub fn created_us(&self, i: usize) -> i64 {
        self.created.value(i)
    }
}

/// Typed access to the CDC columns of a time-mode read batch.
pub struct TimeCdcView<'a> {
    rowid: &'a StringArray,
    op: &'a StringArray,
    created: &'a TimestampMicrosecondArray,
    scn: Option<&'a Int64Array>,
}

impl<'a> TimeCdcView<'a> {
    pub fn new(schema: &TableSchema, batch: &'a RecordBatch) -> Result<Self> {
        fn col<'b, T: 'static>(
            schema: &TableSchema,
            batch: &'b RecordBatch,
            name: &str,
        ) -> Result<&'b T> {
            batch
                .column_by_name(name)
                .ok_or_else(|| {
                    Error::InvalidInput(format!(
                        "{}: time CDC batch has no column {name}",
                        schema.table
                    ))
                })?
                .as_any()
                .downcast_ref::<T>()
                .ok_or_else(|| {
                    Error::InvalidInput(format!(
                        "{}: time CDC column {name} has the wrong type",
                        schema.table
                    ))
                })
        }
        Ok(Self {
            rowid: col(schema, batch, CDC_ROWID_COLUMN)?,
            op: col(schema, batch, &schema.cdc.op)?,
            created: col(schema, batch, &schema.cdc.created_at)?,
            scn: match &schema.cdc.scn {
                Some(s) => Some(col(schema, batch, s)?),
                None => None,
            },
        })
    }

    pub fn rowid(&self, i: usize) -> Result<&'a str> {
        if self.rowid.is_null(i) || self.rowid.value(i).is_empty() {
            return Err(Error::InvalidInput("time CDC row without a ROWID".into()));
        }
        Ok(self.rowid.value(i))
    }

    pub fn op(&self, i: usize) -> Result<CdcOp> {
        CdcOp::parse(self.op.value(i).trim())
    }

    pub fn created_us(&self, i: usize) -> i64 {
        self.created.value(i)
    }

    /// `CDC_SCN` when the table has it (a NULL SCN is an error: the order would be undefined).
    pub fn scn(&self, i: usize) -> Result<Option<u64>> {
        match self.scn {
            None => Ok(None),
            Some(a) if a.is_null(i) => Err(Error::InvalidInput(
                "time CDC row with a NULL CDC_SCN".into(),
            )),
            Some(a) => u64::try_from(a.value(i))
                .map(Some)
                .map_err(|_| Error::InvalidInput(format!("negative CDC_SCN {}", a.value(i)))),
        }
    }
}

/// Per-row values the engine stamps on a log batch (all slices have one entry per row).
pub struct LogMeta<'a> {
    pub serial_ids: &'a [u64],
    pub ops: &'a [CdcOp],
    pub created_us: &'a [i64],
    pub seqs: &'a [i128],
    pub log_ids: &'a [u64],
    pub src: &'a str,
    pub epoch: u32,
    pub batch_id: u64,
    pub split_id: Option<u64>,
    pub job_id: u64,
    pub worker: &'a str,
    pub label: &'a str,
    pub extracted_at_us: i64,
    /// `ROWIDTOCHAR(ROWID)` of each queue-table row (time-capture mode); `None` (serial mode)
    /// writes NULL for every row. When present it has one entry per row.
    pub cdc_rowids: Option<&'a [Option<String>]>,
}

/// Per-row values the engine stamps on a direct raw write.
pub struct RawMeta<'a> {
    pub seqs: &'a [i128],
    pub write_ids: &'a [u64],
    pub src: &'a str,
    pub epoch: u32,
    /// `cdc` / `batch_incr` / `batch_full` / `datainit` / `replay`.
    pub mode: &'a str,
    pub job_id: u64,
    pub split_id: Option<u64>,
    pub worker: &'a str,
    pub extracted_at_us: i64,
}

fn i64_of(v: u64) -> Result<i64> {
    i64::try_from(v).map_err(|_| Error::Overflow)
}

fn rep_str(v: &str, n: usize) -> ArrayRef {
    Arc::new(StringArray::from_iter_values(std::iter::repeat_n(v, n)))
}

fn rep_i64(v: i64, n: usize) -> ArrayRef {
    Arc::new(Int64Array::from(vec![v; n]))
}

fn rep_ts(v: i64, n: usize) -> ArrayRef {
    Arc::new(TimestampMicrosecondArray::from(vec![v; n]).with_timezone("UTC"))
}

fn seq_array(seqs: &[i128]) -> Result<ArrayRef> {
    Ok(Arc::new(
        Decimal128Array::from(seqs.to_vec())
            .with_precision_and_scale(38, 0)
            .map_err(|e| Error::InvalidInput(e.to_string()))?,
    ))
}

fn check_len(n: usize, lens: &[usize]) -> Result<()> {
    if lens.iter().all(|l| *l == n) {
        Ok(())
    } else {
        Err(Error::InvalidInput(format!(
            "metadata slices {lens:?} do not match {n} rows"
        )))
    }
}

impl TableSchema {
    /// Build a log batch from source columns (schema order) and the engine's metadata.
    pub fn build_log_batch(&self, source: Vec<ArrayRef>, m: &LogMeta<'_>) -> Result<RecordBatch> {
        let n = source.first().map_or(0, |a| a.len());
        check_len(
            n,
            &[
                m.serial_ids.len(),
                m.ops.len(),
                m.created_us.len(),
                m.seqs.len(),
                m.log_ids.len(),
            ],
        )?;
        if let Some(r) = m.cdc_rowids {
            check_len(n, &[r.len()])?;
        }
        let mut cols = source;
        for col in LOG_META {
            let a: ArrayRef = match col {
                MetaColumn::CdcDate => Arc::new(Date32Array::from_iter_values(
                    m.created_us
                        .iter()
                        .map(|us| us.div_euclid(86_400_000_000) as i32),
                )),
                MetaColumn::SerialId => Arc::new(Int64Array::from(
                    m.serial_ids
                        .iter()
                        .map(|s| i64_of(*s))
                        .collect::<Result<Vec<_>>>()?,
                )),
                MetaColumn::Op => Arc::new(StringArray::from_iter_values(
                    m.ops.iter().map(|o| o.as_str()),
                )),
                MetaColumn::CdcCreatedAt => Arc::new(
                    TimestampMicrosecondArray::from(m.created_us.to_vec()).with_timezone("UTC"),
                ),
                MetaColumn::Src => rep_str(m.src, n),
                MetaColumn::Epoch => {
                    Arc::new(Int32Array::from(vec![
                        i32::try_from(m.epoch)
                            .map_err(|_| Error::Overflow)?;
                        n
                    ]))
                }
                MetaColumn::Seq => seq_array(m.seqs)?,
                MetaColumn::BatchId => rep_i64(i64_of(m.batch_id)?, n),
                MetaColumn::SplitId => {
                    Arc::new(Int64Array::from(vec![
                        m.split_id.map(i64_of).transpose()?;
                        n
                    ]))
                }
                MetaColumn::JobId => rep_i64(i64_of(m.job_id)?, n),
                MetaColumn::Worker => rep_str(m.worker, n),
                MetaColumn::Label => rep_str(m.label, n),
                MetaColumn::LogId => Arc::new(Int64Array::from(
                    m.log_ids
                        .iter()
                        .map(|s| i64_of(*s))
                        .collect::<Result<Vec<_>>>()?,
                )),
                MetaColumn::ExtractedAt => rep_ts(m.extracted_at_us, n),
                MetaColumn::CdcRowid => match m.cdc_rowids {
                    Some(r) => Arc::new(StringArray::from_iter(r.iter().map(|v| v.as_deref()))),
                    None => Arc::new(StringArray::from(vec![None::<&str>; n])),
                },
                other => {
                    return Err(Error::InvalidInput(format!(
                        "{} is not a log column",
                        other.key()
                    )));
                }
            };
            cols.push(a);
        }
        RecordBatch::try_new(self.log_arrow_schema(), cols)
            .map_err(|e| Error::InvalidInput(format!("{}: log batch: {e}", self.table)))
    }

    /// Build a direct raw write batch from a source batch (snapshot or incremental rows;
    /// CDC metadata columns are NULL, rows are live).
    pub fn build_raw_batch(&self, source: &RecordBatch, m: &RawMeta<'_>) -> Result<RecordBatch> {
        let n = source.num_rows();
        check_len(n, &[m.seqs.len(), m.write_ids.len()])?;
        let mut cols = self.source_columns(source)?;
        for col in RAW_META {
            let a: ArrayRef = match col {
                MetaColumn::SerialId | MetaColumn::LogId | MetaColumn::BatchId => {
                    Arc::new(Int64Array::new_null(n))
                }
                MetaColumn::Op => Arc::new(StringArray::new_null(n)),
                MetaColumn::CdcCreatedAt | MetaColumn::DeletedAt => {
                    Arc::new(TimestampMicrosecondArray::new_null(n).with_timezone("UTC"))
                }
                MetaColumn::Src => rep_str(m.src, n),
                MetaColumn::Epoch => {
                    Arc::new(Int32Array::from(vec![
                        i32::try_from(m.epoch)
                            .map_err(|_| Error::Overflow)?;
                        n
                    ]))
                }
                MetaColumn::Seq => seq_array(m.seqs)?,
                MetaColumn::Mode => rep_str(m.mode, n),
                MetaColumn::JobId => rep_i64(i64_of(m.job_id)?, n),
                MetaColumn::SplitId => {
                    Arc::new(Int64Array::from(vec![
                        m.split_id.map(i64_of).transpose()?;
                        n
                    ]))
                }
                MetaColumn::Worker => rep_str(m.worker, n),
                MetaColumn::ExtractedAt => rep_ts(m.extracted_at_us, n),
                MetaColumn::IsDeleted => Arc::new(Int8Array::from(vec![0i8; n])),
                MetaColumn::WriteId => Arc::new(Int64Array::from(
                    m.write_ids
                        .iter()
                        .map(|s| i64_of(*s))
                        .collect::<Result<Vec<_>>>()?,
                )),
                other => {
                    return Err(Error::InvalidInput(format!(
                        "{} is not a direct raw column",
                        other.key()
                    )));
                }
            };
            cols.push(a);
        }
        RecordBatch::try_new(self.raw_arrow_schema(), cols)
            .map_err(|e| Error::InvalidInput(format!("{}: raw batch: {e}", self.table)))
    }
}

/// Rows gathered from several batches by `(batch, row)` index, column by column.
pub fn gather(columns: &[Vec<ArrayRef>], indices: &[(usize, usize)]) -> Result<Vec<ArrayRef>> {
    let ncols = columns.first().map_or(0, Vec::len);
    (0..ncols)
        .map(|c| {
            let parts: Vec<&dyn Array> = columns.iter().map(|b| b[c].as_ref()).collect();
            interleave(&parts, indices)
                .map_err(|e| Error::Backend(format!("arrow interleave: {e}")))
        })
        .collect()
}

/// Read a single `Datum` from a metadata column of a log or raw batch.
pub fn meta_datum(
    schema: &TableSchema,
    batch: &RecordBatch,
    col: MetaColumn,
    i: usize,
) -> Result<Datum> {
    datum_at(schema.meta_column(batch, col)?.as_ref(), i)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::testkit::{lot_schema_with_meta, renamed_meta};

    #[test]
    fn layouts_follow_meta_names_and_tag_roles() {
        let s = lot_schema_with_meta("t", renamed_meta());
        let log = s.log_arrow_schema();
        assert_eq!(log.fields().len(), s.columns.len() + LOG_META.len());
        let f = log.field_with_name("chg_serial").unwrap();
        assert_eq!(f.metadata().get(FIELD_META_KEY).unwrap(), "serial_id");
        assert!(
            log.field_with_name(MetaColumn::SerialId.default_name())
                .is_err()
        );
        let raw = s.raw_arrow_schema();
        assert_eq!(
            raw.field_with_name("chg_seq").unwrap().data_type(),
            &SEQ_TYPE
        );
        assert!(raw.field_with_name("chg_deleted").is_ok());
        assert_eq!(s.key_indices(), vec![0, 1]);
    }

    #[test]
    fn rejects_bad_schemas() {
        let cols = || {
            vec![
                ColumnDef::new("A", DataType::Utf8, true),
                ColumnDef::new("B", DataType::Int64, false),
            ]
        };
        let meta = MetaColumnNames::defaults;
        assert!(TableSchema::new("t", cols(), ["A"], CdcColumns::default(), meta()).is_err());
        assert!(TableSchema::new("t", cols(), ["C"], CdcColumns::default(), meta()).is_err());
        let clash = MetaColumnNames::with_overrides([(MetaColumn::Seq, "B")]).unwrap();
        assert!(TableSchema::new("t", cols(), ["B"], CdcColumns::default(), clash).is_err());
        let ok = TableSchema::new("t", cols(), ["B"], CdcColumns::default(), meta()).unwrap();
        assert!(ok.with_watermark("Z").is_err());
    }
}
