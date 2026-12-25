//! Source table description handed to the engine.
//!
//! [`SourceSchema`] is built from Oracle metadata ([`TableMeta`]) and holds the
//! ordered source columns (Oracle type, Arrow type, Doris type, nullability),
//! the unique key (PK or a chosen UK), the source IANA timezone and, for CDC
//! tables, the Oracle CDC columns (`SERIAL_ID`, `OP_TYPE`, `CDC_CREATED_AT` by
//! default).
//!
//! Readers return Arrow batches with [`SourceSchema::arrow_schema`] (snapshot,
//! incremental) or [`SourceSchema::cdc_arrow_schema`] (CDC). CDC batches carry
//! the serial id, op and created-at as separate typed fields named after the
//! Oracle CDC columns and tagged with the Arrow field metadata
//! [`FIELD_META_CDC_ROLE`] = [`MetaColumn::key`]. This crate never names an
//! engine metadata column: the engine maps the roles to physical names with
//! `MetaColumnNames` (see [`rename_cdc_fields`]).

use crate::metadata::{ColumnMeta, TableMeta};
use crate::types::{MAX_DECIMAL_PRECISION, OracleColumnType, doris_type_for};
use arrow::datatypes::{DataType, Field, Schema, SchemaRef, TimeUnit};
use arrow::record_batch::RecordBatch;
use chrono_tz::Tz;
use dse_core::meta_columns::{MetaColumn, MetaColumnNames};
use dse_core::{Error, Result};
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;

/// Arrow field metadata key carrying the logical role of a CDC field
/// (`serial_id`, `op`, `cdc_created_at`, `cdc_rowid`, `cdc_scn`).
pub const FIELD_META_CDC_ROLE: &str = "dse:cdc";
/// Arrow field metadata key carrying the Oracle type of a source field (debug aid).
pub const FIELD_META_ORACLE_TYPE: &str = "dse:oracle_type";
/// Logical CDC role tag for the Oracle `ROWIDTOCHAR(ROWID)` column in time mode.
pub const CDC_ROLE_ROWID: &str = "cdc_rowid";
/// Logical CDC role tag for the optional Oracle `CDC_SCN` column in time mode.
pub const CDC_ROLE_SCN: &str = "cdc_scn";
/// SQL alias and Arrow field name for `ROWIDTOCHAR(ROWID)` in time-mode CDC reads.
pub const CDC_ROWID_ALIAS: &str = "CDC_ROWID";

/// CDC capture mode for an Oracle CDC queue table: the one shared definition in dse-core
/// (`Serial` = `SERIAL_ID` + hole tracking, `Time` = `CDC_CREATED_AT` index + `ROWID` identity).
pub use dse_core::time_capture::CdcCaptureMode;

/// CDC roles in the order their fields are appended after the source columns.
pub const CDC_ROLES: [MetaColumn; 3] = [
    MetaColumn::SerialId,
    MetaColumn::Op,
    MetaColumn::CdcCreatedAt,
];

/// Per-column override for Oracle `NUMBER` / `FLOAT` columns.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum NumberMapping {
    /// `Int64` (Doris `BIGINT`). Values with a fraction or outside i64 fail the read.
    Int64,
    /// `Decimal128(precision, scale)`. Values that need more digits fail the read.
    Decimal { precision: u8, scale: i8 },
    /// `Float64` (Doris `DOUBLE`). Lossy above 15 significant digits.
    Float64,
}

impl NumberMapping {
    pub fn arrow_type(self) -> Result<DataType> {
        match self {
            Self::Int64 => Ok(DataType::Int64),
            Self::Float64 => Ok(DataType::Float64),
            Self::Decimal { precision, scale } => {
                if precision == 0 || precision > MAX_DECIMAL_PRECISION {
                    return Err(Error::InvalidInput(format!(
                        "decimal precision {precision} must be within 1..=38"
                    )));
                }
                if scale < 0 || scale as u8 > precision {
                    return Err(Error::InvalidInput(format!(
                        "decimal scale {scale} must be within 0..={precision}"
                    )));
                }
                Ok(DataType::Decimal128(precision, scale))
            }
        }
    }
}

/// How the source description is built from Oracle metadata.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct SourceSchemaOptions {
    /// Per-column `NUMBER` overrides keyed by Oracle column name (case-insensitive).
    #[serde(default)]
    pub number_overrides: BTreeMap<String, NumberMapping>,
    /// Chosen unique key when the table has no PK or the user prefers a UK.
    /// Must match a PK, a unique constraint or a unique index (any column order).
    #[serde(default)]
    pub unique_key: Option<Vec<String>>,
}

/// Where the unique key came from.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum UniqueKeyOrigin {
    PrimaryKey,
    UniqueConstraint,
    UniqueIndex,
}

/// One source column with its type mapping.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SourceColumn {
    /// Oracle column name (upper case).
    pub name: String,
    /// Oracle `COLUMN_ID` (1-based).
    pub column_id: u32,
    pub oracle_type: OracleColumnType,
    pub arrow_type: DataType,
    pub doris_type: String,
    pub nullable: bool,
    /// True when `arrow_type` comes from a [`NumberMapping`] override.
    pub overridden: bool,
}

impl SourceColumn {
    pub fn from_meta(col: &ColumnMeta, override_: Option<NumberMapping>) -> Result<Self> {
        let arrow_type = match override_ {
            Some(m) => {
                if !matches!(
                    col.oracle_type,
                    OracleColumnType::Number { .. } | OracleColumnType::Float { .. }
                ) {
                    return Err(Error::InvalidInput(format!(
                        "NUMBER override on column {} which is {:?}, not NUMBER or FLOAT",
                        col.name, col.oracle_type
                    )));
                }
                m.arrow_type()?
            }
            None => col
                .oracle_type
                .to_arrow_type()
                .map_err(|e| Error::InvalidInput(format!("column {}: {e}", col.name)))?,
        };
        let doris_type = doris_type_for(&col.oracle_type, &arrow_type)?;
        Ok(Self {
            name: col.name.clone(),
            column_id: col.column_id,
            oracle_type: col.oracle_type.clone(),
            arrow_type,
            doris_type,
            nullable: col.nullable,
            overridden: override_.is_some(),
        })
    }

    pub fn arrow_field(&self) -> Field {
        Field::new(&self.name, self.arrow_type.clone(), self.nullable).with_metadata(HashMap::from(
            [(
                FIELD_META_ORACLE_TYPE.to_string(),
                format!("{:?}", self.oracle_type),
            )],
        ))
    }

    /// Column descriptor the Arrow row builder reads with.
    pub fn read_column(&self) -> ReadColumn {
        ReadColumn {
            name: self.name.clone(),
            oracle_type: self.oracle_type.clone(),
            arrow_type: self.arrow_type.clone(),
        }
    }
}

/// Column read plan consumed by [`crate::arrow_conv::RecordBatchBuilder`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ReadColumn {
    pub name: String,
    pub oracle_type: OracleColumnType,
    pub arrow_type: DataType,
}

/// Oracle column names of the CDC table's change columns.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CdcColumnNames {
    pub serial_id: String,
    pub op_type: String,
    pub created_at: String,
}

impl Default for CdcColumnNames {
    fn default() -> Self {
        Self {
            serial_id: "SERIAL_ID".into(),
            op_type: "OP_TYPE".into(),
            created_at: "CDC_CREATED_AT".into(),
        }
    }
}

impl CdcColumnNames {
    /// Oracle column for a CDC role, or `None` for other metadata columns.
    pub fn for_role(&self, role: MetaColumn) -> Option<&str> {
        match role {
            MetaColumn::SerialId if !self.serial_id.is_empty() => Some(&self.serial_id),
            MetaColumn::Op => Some(&self.op_type),
            MetaColumn::CdcCreatedAt => Some(&self.created_at),
            _ => None,
        }
    }
}

/// Oracle column names for a time-capture CDC queue table (no `SERIAL_ID`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CdcTimeColumnNames {
    pub op_type: String,
    pub created_at: String,
    /// Optional SCN column (e.g. `CDC_SCN`) populated by `DBMS_FLASHBACK.GET_SYSTEM_CHANGE_NUMBER`.
    #[serde(default)]
    pub scn: Option<String>,
}

impl Default for CdcTimeColumnNames {
    fn default() -> Self {
        Self {
            op_type: "OP_TYPE".into(),
            created_at: "CDC_CREATED_AT".into(),
            scn: None,
        }
    }
}

impl CdcTimeColumnNames {
    pub fn with_scn(mut self, scn_col: impl Into<String>) -> Self {
        self.scn = Some(scn_col.into());
        self
    }
}

/// Result of [`SourceSchema::validate_time_capture_order_precision`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum TimeCaptureOrderCheck {
    /// A microsecond created-at column, a `CDC_SCN` column, or not a time-capture table.
    Safe,
    /// Allowed only because the operator set `accept_tied_order_risk = true`; surfaced by the
    /// `dse_table_tied_order_risk_accepted` gauge and the audit log.
    AcceptedWithRisk { created_at_type: OracleColumnType },
}

/// CDC table bound to a source table.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CdcTable {
    pub owner: String,
    pub table: String,
    pub mode: CdcCaptureMode,
    pub columns: CdcColumnNames,
    /// Optional SCN column (e.g. `CDC_SCN`) in time capture mode.
    pub scn_column: Option<String>,
    /// Oracle type of the created-at column (DATE, TIMESTAMP or TIMESTAMP WITH [LOCAL] TIME ZONE).
    pub created_at_type: OracleColumnType,
}

impl CdcTable {
    pub fn is_time_mode(&self) -> bool {
        self.mode == CdcCaptureMode::Time
    }

    /// Read plan for the three serial-mode CDC fields, in [`CDC_ROLES`] order.
    pub fn read_columns(&self) -> Vec<ReadColumn> {
        vec![
            ReadColumn {
                name: self.columns.serial_id.clone(),
                oracle_type: OracleColumnType::Number {
                    precision: Some(19),
                    scale: Some(0),
                },
                arrow_type: DataType::Int64,
            },
            ReadColumn {
                name: self.columns.op_type.clone(),
                oracle_type: OracleColumnType::Char { byte_len: 1 },
                arrow_type: DataType::Utf8,
            },
            ReadColumn {
                name: self.columns.created_at.clone(),
                oracle_type: self.created_at_type.clone(),
                arrow_type: utc_micros(),
            },
        ]
    }

    /// Read plan for time-mode CDC metadata fields:
    /// `[CDC_ROWID, OP_TYPE, CDC_CREATED_AT, optional CDC_SCN]`.
    pub fn time_read_columns(&self) -> Vec<ReadColumn> {
        let mut cols = vec![
            ReadColumn {
                name: CDC_ROWID_ALIAS.into(),
                oracle_type: OracleColumnType::Varchar2 { byte_len: 32 },
                arrow_type: DataType::Utf8,
            },
            ReadColumn {
                name: self.columns.op_type.clone(),
                oracle_type: OracleColumnType::Char { byte_len: 1 },
                arrow_type: DataType::Utf8,
            },
            ReadColumn {
                name: self.columns.created_at.clone(),
                oracle_type: self.created_at_type.clone(),
                arrow_type: utc_micros(),
            },
        ];
        if let Some(scn) = &self.scn_column {
            cols.push(ReadColumn {
                name: scn.clone(),
                oracle_type: OracleColumnType::Number {
                    precision: Some(19),
                    scale: Some(0),
                },
                arrow_type: DataType::Int64,
            });
        }
        cols
    }
}

fn utc_micros() -> DataType {
    DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into()))
}

/// Description of one Oracle source table (and its CDC table, if any).
#[derive(Debug, Clone, PartialEq)]
pub struct SourceSchema {
    pub owner: String,
    pub table: String,
    /// Source IANA timezone used for `DATE` / `TIMESTAMP` without zone.
    pub timezone: Tz,
    pub columns: Vec<SourceColumn>,
    pub unique_key: Vec<String>,
    pub unique_key_origin: UniqueKeyOrigin,
    pub cdc: Option<CdcTable>,
}

impl SourceSchema {
    /// Build the description from table metadata.
    pub fn from_table_meta(
        meta: &TableMeta,
        timezone: Tz,
        opts: &SourceSchemaOptions,
    ) -> Result<Self> {
        let overrides: BTreeMap<String, NumberMapping> = opts
            .number_overrides
            .iter()
            .map(|(k, v)| (k.trim().to_ascii_uppercase(), *v))
            .collect();
        for name in overrides.keys() {
            if meta.column(name).is_none() {
                return Err(Error::InvalidInput(format!(
                    "NUMBER override for unknown column {name} on {}.{}",
                    meta.owner, meta.table_name
                )));
            }
        }
        let mut columns: Vec<SourceColumn> = meta
            .columns
            .iter()
            .map(|c| SourceColumn::from_meta(c, overrides.get(&c.name).copied()))
            .collect::<Result<_>>()?;
        columns.sort_by_key(|c| c.column_id);
        let (unique_key, unique_key_origin) = resolve_unique_key(meta, opts.unique_key.as_deref())?;
        Ok(Self {
            owner: meta.owner.clone(),
            table: meta.table_name.clone(),
            timezone,
            columns,
            unique_key,
            unique_key_origin,
            cdc: None,
        })
    }

    /// Attach the CDC table. It must contain every source column with the same
    /// Oracle type, plus the three CDC columns.
    pub fn with_cdc_table(mut self, cdc_meta: &TableMeta, names: CdcColumnNames) -> Result<Self> {
        let names = CdcColumnNames {
            serial_id: names.serial_id.trim().to_ascii_uppercase(),
            op_type: names.op_type.trim().to_ascii_uppercase(),
            created_at: names.created_at.trim().to_ascii_uppercase(),
        };
        let where_ = format!("{}.{}", cdc_meta.owner, cdc_meta.table_name);
        for role in CDC_ROLES {
            let name = names.for_role(role).unwrap_or_default();
            if self.column(name).is_some() {
                return Err(Error::InvalidInput(format!(
                    "CDC column {name} ({}) is also a source column of {}.{}",
                    role.key(),
                    self.owner,
                    self.table
                )));
            }
        }
        let serial = cdc_meta.column(&names.serial_id).ok_or_else(|| {
            Error::InvalidInput(format!(
                "CDC table {where_} has no column {}",
                names.serial_id
            ))
        })?;
        if !matches!(
            serial.oracle_type,
            OracleColumnType::Number {
                scale: Some(0) | None,
                ..
            }
        ) {
            return Err(Error::InvalidInput(format!(
                "CDC column {where_}.{} must be an integer NUMBER, found {:?}",
                names.serial_id, serial.oracle_type
            )));
        }
        let op = cdc_meta.column(&names.op_type).ok_or_else(|| {
            Error::InvalidInput(format!(
                "CDC table {where_} has no column {}",
                names.op_type
            ))
        })?;
        if !matches!(
            op.oracle_type,
            OracleColumnType::Char { .. } | OracleColumnType::Varchar2 { .. }
        ) {
            return Err(Error::InvalidInput(format!(
                "CDC column {where_}.{} must be CHAR or VARCHAR2, found {:?}",
                names.op_type, op.oracle_type
            )));
        }
        let created = cdc_meta.column(&names.created_at).ok_or_else(|| {
            Error::InvalidInput(format!(
                "CDC table {where_} has no column {}",
                names.created_at
            ))
        })?;
        if !matches!(
            created.oracle_type,
            OracleColumnType::Date
                | OracleColumnType::Timestamp { .. }
                | OracleColumnType::TimestampTz { .. }
                | OracleColumnType::TimestampLtz { .. }
        ) {
            return Err(Error::InvalidInput(format!(
                "CDC column {where_}.{} must be DATE or TIMESTAMP, found {:?}",
                names.created_at, created.oracle_type
            )));
        }
        for col in &self.columns {
            let cdc_col = cdc_meta.column(&col.name).ok_or_else(|| {
                Error::InvalidInput(format!(
                    "CDC table {where_} is missing source column {}",
                    col.name
                ))
            })?;
            if cdc_col.oracle_type != col.oracle_type {
                return Err(Error::InvalidInput(format!(
                    "column {} is {:?} in {}.{} but {:?} in CDC table {where_}",
                    col.name, col.oracle_type, self.owner, self.table, cdc_col.oracle_type
                )));
            }
        }
        self.cdc = Some(CdcTable {
            owner: cdc_meta.owner.clone(),
            table: cdc_meta.table_name.clone(),
            mode: CdcCaptureMode::Serial,
            scn_column: None,
            created_at_type: created.oracle_type.clone(),
            columns: names,
        });
        Ok(self)
    }

    /// Attach a time-mode CDC queue table (no `SERIAL_ID`, optional `CDC_SCN`).
    ///
    /// Rejects missing `op_type`, `created_at`, optional `scn`, missing/mismatched
    /// source columns, or a missing usable index with leading column `created_at`.
    pub fn with_time_cdc_table(
        mut self,
        cdc_meta: &TableMeta,
        names: CdcTimeColumnNames,
    ) -> Result<Self> {
        let op_type = names.op_type.trim().to_ascii_uppercase();
        let created_at = names.created_at.trim().to_ascii_uppercase();
        let scn = names
            .scn
            .map(|s| s.trim().to_ascii_uppercase())
            .filter(|s| !s.is_empty());
        let where_ = format!("{}.{}", cdc_meta.owner, cdc_meta.table_name);

        for (role, col_name) in [
            (MetaColumn::Op.key(), op_type.as_str()),
            (MetaColumn::CdcCreatedAt.key(), created_at.as_str()),
            (CDC_ROLE_ROWID, CDC_ROWID_ALIAS),
        ] {
            if self.column(col_name).is_some() {
                return Err(Error::InvalidInput(format!(
                    "CDC column {col_name} ({role}) is also a source column of {}.{}",
                    self.owner, self.table
                )));
            }
        }
        if let Some(scn_name) = &scn
            && self.column(scn_name).is_some()
        {
            return Err(Error::InvalidInput(format!(
                "CDC column {scn_name} ({CDC_ROLE_SCN}) is also a source column of {}.{}",
                self.owner, self.table
            )));
        }

        let op = cdc_meta.column(&op_type).ok_or_else(|| {
            Error::InvalidInput(format!("CDC table {where_} has no column {op_type}"))
        })?;
        if !matches!(
            op.oracle_type,
            OracleColumnType::Char { .. } | OracleColumnType::Varchar2 { .. }
        ) {
            return Err(Error::InvalidInput(format!(
                "CDC column {where_}.{op_type} must be CHAR or VARCHAR2, found {:?}",
                op.oracle_type
            )));
        }

        let created = cdc_meta.column(&created_at).ok_or_else(|| {
            Error::InvalidInput(format!("CDC table {where_} has no column {created_at}"))
        })?;
        if !matches!(
            created.oracle_type,
            OracleColumnType::Date
                | OracleColumnType::Timestamp { .. }
                | OracleColumnType::TimestampTz { .. }
                | OracleColumnType::TimestampLtz { .. }
        ) {
            return Err(Error::InvalidInput(format!(
                "CDC column {where_}.{created_at} must be DATE or TIMESTAMP, found {:?}",
                created.oracle_type
            )));
        }

        if let Some(scn_name) = &scn {
            let scn_col = cdc_meta.column(scn_name).ok_or_else(|| {
                Error::InvalidInput(format!("CDC table {where_} has no column {scn_name}"))
            })?;
            if !matches!(
                scn_col.oracle_type,
                OracleColumnType::Number {
                    scale: Some(0) | None,
                    ..
                }
            ) {
                return Err(Error::InvalidInput(format!(
                    "CDC column {where_}.{scn_name} must be an integer NUMBER, found {:?}",
                    scn_col.oracle_type
                )));
            }
        }

        if !has_created_at_index(cdc_meta, &created_at) {
            return Err(missing_created_at_index(&where_, &created_at));
        }

        for col in &self.columns {
            let cdc_col = cdc_meta.column(&col.name).ok_or_else(|| {
                Error::InvalidInput(format!(
                    "CDC table {where_} is missing source column {}",
                    col.name
                ))
            })?;
            if cdc_col.oracle_type != col.oracle_type {
                return Err(Error::InvalidInput(format!(
                    "column {} is {:?} in {}.{} but {:?} in CDC table {where_}",
                    col.name, col.oracle_type, self.owner, self.table, cdc_col.oracle_type
                )));
            }
        }

        self.cdc = Some(CdcTable {
            owner: cdc_meta.owner.clone(),
            table: cdc_meta.table_name.clone(),
            mode: CdcCaptureMode::Time,
            scn_column: scn,
            created_at_type: created.oracle_type.clone(),
            columns: CdcColumnNames {
                serial_id: String::new(),
                op_type,
                created_at,
            },
        });
        Ok(self)
    }

    /// Dry run of [`Self::with_time_cdc_table`] for `migrate-plan`: the created-at index check
    /// and the rest of the queue-table layout checks are reported **separately** (the real
    /// attach stops at the first problem). The layout is validated as if the index existed, so
    /// a missing index never hides a layout error. `Ok` carries the attached schema (for the
    /// checks that need it).
    pub fn time_cdc_dry_run(
        &self,
        cdc_meta: &TableMeta,
        names: CdcTimeColumnNames,
    ) -> (Result<()>, Result<Self>) {
        let created_at = names.created_at.trim().to_ascii_uppercase();
        let has_index = has_created_at_index(cdc_meta, &created_at);
        let index = if has_index {
            Ok(())
        } else {
            Err(missing_created_at_index(
                &format!("{}.{}", cdc_meta.owner, cdc_meta.table_name),
                &created_at,
            ))
        };
        let mut meta = cdc_meta.clone();
        if !has_index {
            meta.indexes.push(crate::metadata::IndexMeta {
                name: "DRY_RUN_CREATED_AT".into(),
                unique: false,
                is_primary_key: false,
                columns: vec![created_at],
                clustering_factor: None,
                distinct_keys: None,
                leaf_blocks: None,
            });
        }
        (index, self.clone().with_time_cdc_table(&meta, names))
    }

    /// Preflight check for time-mode CDC DST fall-back ordering safety.
    ///
    /// Returns `Ok(TimeCaptureDstCheck::Safe)` for non-time-mode tables, non-DST source
    /// timezones, zoned `TIMESTAMP WITH [LOCAL] TIME ZONE` columns, or tables with `CDC_SCN`.
    /// Refuses TZ-naive `TIMESTAMP`/`DATE` in DST zones without `CDC_SCN` unless
    /// `accept_dst_fallback_risk` is true (returning `Ok(TimeCaptureDstCheck::AcceptedWithRisk)`).
    pub fn validate_time_capture_dst_safety(
        &self,
        accept_dst_fallback_risk: bool,
    ) -> Result<crate::tz::TimeCaptureDstCheck> {
        let Some(cdc) = self.cdc.as_ref() else {
            return Ok(crate::tz::TimeCaptureDstCheck::Safe);
        };
        if !cdc.is_time_mode() {
            return Ok(crate::tz::TimeCaptureDstCheck::Safe);
        }
        crate::tz::validate_time_capture_dst_safety(
            self.timezone,
            &cdc.created_at_type,
            cdc.scn_column.is_some(),
            accept_dst_fallback_risk,
        )
    }

    /// Preflight of the time-capture order precision (review TC-2 a). Without `CDC_SCN` the
    /// change order is `CDC_CREATED_AT` alone, so two changes of one key in the same unit of
    /// the column tie and their order is unknown. Time mode without `CDC_SCN` therefore needs a
    /// microsecond column: `TIMESTAMP(6)`, `TIMESTAMP(6) WITH TIME ZONE` or
    /// `TIMESTAMP(6) WITH LOCAL TIME ZONE` (or finer). `DATE` and lower precisions are refused
    /// unless `accept_tied_order_risk` is true (`Ok(TimeCaptureOrderCheck::AcceptedWithRisk)`).
    pub fn validate_time_capture_order_precision(
        &self,
        accept_tied_order_risk: bool,
    ) -> Result<TimeCaptureOrderCheck> {
        let Some(cdc) = self.cdc.as_ref() else {
            return Ok(TimeCaptureOrderCheck::Safe);
        };
        if !cdc.is_time_mode() || cdc.scn_column.is_some() {
            return Ok(TimeCaptureOrderCheck::Safe);
        }
        let fine = matches!(
            cdc.created_at_type,
            OracleColumnType::Timestamp { scale }
                | OracleColumnType::TimestampTz { scale }
                | OracleColumnType::TimestampLtz { scale } if scale >= 6
        );
        if fine {
            return Ok(TimeCaptureOrderCheck::Safe);
        }
        if accept_tied_order_risk {
            return Ok(TimeCaptureOrderCheck::AcceptedWithRisk {
                created_at_type: cdc.created_at_type.clone(),
            });
        }
        Err(Error::InvalidInput(format!(
            "time-mode CDC on {}.{}: created-at column {} is {:?}, coarser than microseconds, \
             and there is no CDC_SCN: two changes of one key in the same unit would tie and \
             their order would be unknown. Use TIMESTAMP(6) (or WITH [LOCAL] TIME ZONE), add a \
             CDC_SCN column, or set accept_tied_order_risk=true (needs approval)",
            cdc.owner, cdc.table, cdc.columns.created_at, cdc.created_at_type
        )))
    }

    /// Case-insensitive column lookup.
    pub fn column(&self, name: &str) -> Option<&SourceColumn> {
        self.columns
            .iter()
            .find(|c| c.name.eq_ignore_ascii_case(name))
    }

    pub fn column_names(&self) -> Vec<String> {
        self.columns.iter().map(|c| c.name.clone()).collect()
    }

    /// Validate engine metadata names against this table's source columns.
    pub fn validate_meta_names(&self, names: &MetaColumnNames) -> Result<()> {
        let cols: Vec<&str> = self.columns.iter().map(|c| c.name.as_str()).collect();
        names.validate(&cols)
    }

    /// Schema of snapshot and incremental batches: source columns in order.
    pub fn arrow_schema(&self) -> SchemaRef {
        Arc::new(Schema::new(
            self.columns
                .iter()
                .map(SourceColumn::arrow_field)
                .collect::<Vec<_>>(),
        ))
    }

    pub fn read_columns(&self) -> Vec<ReadColumn> {
        self.columns.iter().map(SourceColumn::read_column).collect()
    }

    pub fn cdc_table(&self) -> Result<&CdcTable> {
        self.cdc.as_ref().ok_or_else(|| {
            Error::InvalidInput(format!(
                "{}.{} has no CDC table attached",
                self.owner, self.table
            ))
        })
    }

    /// Schema of CDC batches: source columns, then serial id (`Int64`), op
    /// (`Utf8`) and created-at (`Timestamp(us, UTC)`), all non-null and tagged
    /// with [`FIELD_META_CDC_ROLE`].
    ///
    /// Source columns are nullable here regardless of Oracle nullability: a
    /// `B` / `D` row may carry values a later DDL made NOT NULL.
    pub fn cdc_arrow_schema(&self) -> Result<SchemaRef> {
        let cdc = self.cdc_table()?;
        let mut fields: Vec<Field> = self
            .columns
            .iter()
            .map(|c| c.arrow_field().with_nullable(true))
            .collect();
        for (role, rc) in CDC_ROLES.into_iter().zip(cdc.read_columns()) {
            fields.push(
                Field::new(rc.name, rc.arrow_type, false).with_metadata(HashMap::from([(
                    FIELD_META_CDC_ROLE.to_string(),
                    role.key().to_string(),
                )])),
            );
        }
        Ok(Arc::new(Schema::new(fields)))
    }

    /// Read plan for CDC batches (matches [`Self::cdc_arrow_schema`]).
    pub fn cdc_read_columns(&self) -> Result<Vec<ReadColumn>> {
        let mut cols = self.read_columns();
        cols.extend(self.cdc_table()?.read_columns());
        Ok(cols)
    }

    /// Index of a CDC role in serial-mode CDC batches.
    pub fn cdc_field_index(&self, role: MetaColumn) -> Option<usize> {
        CDC_ROLES
            .iter()
            .position(|r| *r == role)
            .map(|i| self.columns.len() + i)
    }

    /// Schema of time-mode CDC batches:
    /// `[CDC_ROWID (Utf8), OP_TYPE (Utf8), CDC_CREATED_AT (Timestamp(us, UTC)), optional CDC_SCN (Int64)]`
    /// followed by all source columns (nullable).
    pub fn time_cdc_arrow_schema(&self) -> Result<SchemaRef> {
        let cdc = self.cdc_table()?;
        if !cdc.is_time_mode() {
            return Err(Error::InvalidInput(format!(
                "{}.{} CDC table is in serial mode, not time mode",
                self.owner, self.table
            )));
        }
        let mut roles: Vec<&str> = vec![
            CDC_ROLE_ROWID,
            MetaColumn::Op.key(),
            MetaColumn::CdcCreatedAt.key(),
        ];
        if cdc.scn_column.is_some() {
            roles.push(CDC_ROLE_SCN);
        }
        let mut fields: Vec<Field> = roles
            .into_iter()
            .zip(cdc.time_read_columns())
            .map(|(role, rc)| {
                Field::new(rc.name, rc.arrow_type, false).with_metadata(HashMap::from([(
                    FIELD_META_CDC_ROLE.to_string(),
                    role.to_string(),
                )]))
            })
            .collect();
        fields.extend(
            self.columns
                .iter()
                .map(|c| c.arrow_field().with_nullable(true)),
        );
        Ok(Arc::new(Schema::new(fields)))
    }

    /// Read plan for time-mode CDC batches (matches [`Self::time_cdc_arrow_schema`]).
    pub fn time_cdc_read_columns(&self) -> Result<Vec<ReadColumn>> {
        let cdc = self.cdc_table()?;
        if !cdc.is_time_mode() {
            return Err(Error::InvalidInput(format!(
                "{}.{} CDC table is in serial mode, not time mode",
                self.owner, self.table
            )));
        }
        let mut cols = cdc.time_read_columns();
        cols.extend(self.read_columns());
        Ok(cols)
    }
}

fn same_columns(a: &[String], b: &[String]) -> bool {
    let mut a: Vec<String> = a.iter().map(|s| s.to_ascii_uppercase()).collect();
    let mut b: Vec<String> = b.iter().map(|s| s.to_ascii_uppercase()).collect();
    a.sort();
    b.sort();
    a == b
}

fn resolve_unique_key(
    meta: &TableMeta,
    chosen: Option<&[String]>,
) -> Result<(Vec<String>, UniqueKeyOrigin)> {
    let table = format!("{}.{}", meta.owner, meta.table_name);
    let Some(chosen) = chosen else {
        if !meta.primary_key.is_empty() {
            return Ok((meta.primary_key.clone(), UniqueKeyOrigin::PrimaryKey));
        }
        if let Some(uk) = meta.unique_keys.first() {
            return Ok((uk.clone(), UniqueKeyOrigin::UniqueConstraint));
        }
        return Err(Error::InvalidInput(format!(
            "{table} has no primary key or unique constraint; choose a unique key backed by a unique index"
        )));
    };
    if chosen.is_empty() {
        return Err(Error::InvalidInput(format!(
            "chosen unique key for {table} is empty"
        )));
    }
    let mut cols = Vec::with_capacity(chosen.len());
    for c in chosen {
        let col = meta.column(c).ok_or_else(|| {
            Error::InvalidInput(format!(
                "chosen unique key column {c} does not exist on {table}"
            ))
        })?;
        if col.nullable {
            return Err(Error::InvalidInput(format!(
                "chosen unique key column {} of {table} is nullable; the raw unique key needs \
                 NOT NULL columns (add a NOT NULL constraint or choose other uk_cols)",
                col.name
            )));
        }
        cols.push(col.name.clone());
    }
    let mut dedup = cols.clone();
    dedup.sort();
    dedup.dedup();
    if dedup.len() != cols.len() {
        return Err(Error::InvalidInput(format!(
            "chosen unique key ({}) of {table} names a column twice",
            cols.join(", ")
        )));
    }
    if !meta.primary_key.is_empty() && same_columns(&cols, &meta.primary_key) {
        return Ok((cols, UniqueKeyOrigin::PrimaryKey));
    }
    if meta.unique_keys.iter().any(|uk| same_columns(&cols, uk)) {
        return Ok((cols, UniqueKeyOrigin::UniqueConstraint));
    }
    if meta
        .indexes
        .iter()
        .any(|i| i.unique && same_columns(&cols, &i.columns))
    {
        return Ok((cols, UniqueKeyOrigin::UniqueIndex));
    }
    Err(Error::InvalidInput(format!(
        "chosen unique key ({}) on {table} is not a primary key, unique constraint or unique index",
        cols.join(", ")
    )))
}

/// Rename the CDC role fields of a CDC batch to the engine's physical
/// metadata names (`names.name(role)`), keeping data and field metadata.
///
/// Fails if a renamed field would collide with a source column.
pub fn rename_cdc_fields(batch: &RecordBatch, names: &MetaColumnNames) -> Result<RecordBatch> {
    let schema = batch.schema();
    let source: Vec<&str> = schema
        .fields()
        .iter()
        .filter(|f| !f.metadata().contains_key(FIELD_META_CDC_ROLE))
        .map(|f| f.name().as_str())
        .collect();
    names.validate(&source)?;
    let fields: Vec<Field> = schema
        .fields()
        .iter()
        .map(|f| {
            match f
                .metadata()
                .get(FIELD_META_CDC_ROLE)
                .and_then(|k| MetaColumn::from_key(k))
            {
                Some(role) => f.as_ref().clone().with_name(names.name(role)),
                None => f.as_ref().clone(),
            }
        })
        .collect();
    let renamed = Arc::new(Schema::new_with_metadata(fields, schema.metadata().clone()));
    RecordBatch::try_new(renamed, batch.columns().to_vec())
        .map_err(|e| Error::Backend(format!("rename CDC fields: {e}")))
}

/// Whether the queue table has a usable, visible index whose **leading** column is
/// `created_at` (the metadata read already leaves out `UNUSABLE` and `INVISIBLE` indexes, and
/// maps the hidden `SYS_EXTRACT_UTC` column of a `TIMESTAMP WITH TIME ZONE` index back to the
/// column name).
fn has_created_at_index(cdc_meta: &TableMeta, created_at: &str) -> bool {
    cdc_meta.indexes.iter().any(|idx| {
        idx.columns
            .first()
            .is_some_and(|c| c.eq_ignore_ascii_case(created_at))
    })
}

/// The refusal when [`has_created_at_index`] fails: time capture reads the queue table only by
/// `created_at` ranges, and its `INDEX_RS_ASC` hints need such an index to have any effect.
fn missing_created_at_index(table: &str, created_at: &str) -> Error {
    Error::InvalidInput(format!(
        "time-mode CDC table {table} requires a usable index with leading column {created_at}: \
         without a visible, usable index starting with {created_at} every settle sweep \
         (every sweep interval, over the whole settle window) and every fast range read scans \
         the whole queue table, and the statements' index hint cannot help; create one, e.g. \
         CREATE INDEX <name> ON {table} ({created_at})"
    ))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::metadata::{IndexMeta, TableStats};

    fn col(name: &str, t: OracleColumnType, nullable: bool, id: u32) -> ColumnMeta {
        ColumnMeta {
            name: name.into(),
            oracle_type: t,
            nullable,
            column_id: id,
        }
    }

    fn num(p: Option<u8>, s: Option<i8>) -> OracleColumnType {
        OracleColumnType::Number {
            precision: p,
            scale: s,
        }
    }

    fn table(name: &str, columns: Vec<ColumnMeta>) -> TableMeta {
        TableMeta {
            owner: "MFG".into(),
            table_name: name.into(),
            is_view: false,
            is_iot: false,
            partitioned: false,
            columns,
            primary_key: Vec::new(),
            unique_keys: Vec::new(),
            indexes: Vec::new(),
            partitions: Vec::new(),
            stats: TableStats::default(),
        }
    }

    fn lot_hist() -> TableMeta {
        let mut t = table(
            "LOT_HIST",
            vec![
                col(
                    "LOT_ID",
                    OracleColumnType::Varchar2 { byte_len: 64 },
                    false,
                    1,
                ),
                col("SEQ_NO", num(Some(10), Some(0)), false, 2),
                col("QTY", num(Some(18), Some(4)), true, 3),
                col("RAW_AMT", num(None, None), true, 4),
                col("PAD", OracleColumnType::Char { byte_len: 8 }, true, 5),
                col(
                    "UPDATED_AT",
                    OracleColumnType::Timestamp { scale: 6 },
                    true,
                    6,
                ),
            ],
        );
        t.unique_keys = vec![vec!["LOT_ID".into(), "SEQ_NO".into()]];
        t
    }

    fn lot_hist_cdc() -> TableMeta {
        let mut cols = lot_hist().columns;
        for c in &mut cols {
            c.nullable = true;
        }
        cols.push(col("SERIAL_ID", num(Some(19), Some(0)), false, 7));
        cols.push(col(
            "CDC_CREATED_AT",
            OracleColumnType::Timestamp { scale: 6 },
            false,
            8,
        ));
        cols.push(col(
            "OP_TYPE",
            OracleColumnType::Char { byte_len: 1 },
            false,
            9,
        ));
        table("LOT_HIST_CDC", cols)
    }

    fn tz() -> Tz {
        chrono_tz::Asia::Taipei
    }

    #[test]
    fn builds_ordered_columns_with_number_mapping() {
        let s = SourceSchema::from_table_meta(&lot_hist(), tz(), &SourceSchemaOptions::default())
            .unwrap();
        let types: Vec<_> = s.columns.iter().map(|c| c.arrow_type.clone()).collect();
        assert_eq!(
            types,
            vec![
                DataType::Utf8,
                DataType::Int64,
                DataType::Decimal128(18, 4),
                DataType::Decimal128(38, 10),
                DataType::Utf8,
                utc_micros(),
            ]
        );
        assert_eq!(s.columns[1].doris_type, "BIGINT");
        assert_eq!(s.columns[3].doris_type, "DECIMAL(38,10)");
        assert_eq!(s.unique_key, vec!["LOT_ID", "SEQ_NO"]);
        assert_eq!(s.unique_key_origin, UniqueKeyOrigin::UniqueConstraint);
        let schema = s.arrow_schema();
        assert!(!schema.field(0).is_nullable());
        assert!(schema.field(2).is_nullable());
        assert_eq!(schema.field(5).name(), "UPDATED_AT");
    }

    #[test]
    fn per_column_number_override() {
        let mut opts = SourceSchemaOptions::default();
        opts.number_overrides.insert(
            "raw_amt".into(),
            NumberMapping::Decimal {
                precision: 30,
                scale: 2,
            },
        );
        opts.number_overrides
            .insert("qty".into(), NumberMapping::Float64);
        let s = SourceSchema::from_table_meta(&lot_hist(), tz(), &opts).unwrap();
        assert_eq!(
            s.column("RAW_AMT").unwrap().arrow_type,
            DataType::Decimal128(30, 2)
        );
        assert_eq!(s.column("RAW_AMT").unwrap().doris_type, "DECIMAL(30,2)");
        assert!(s.column("RAW_AMT").unwrap().overridden);
        assert_eq!(s.column("QTY").unwrap().doris_type, "DOUBLE");

        let mut bad = SourceSchemaOptions::default();
        bad.number_overrides
            .insert("LOT_ID".into(), NumberMapping::Int64);
        assert!(SourceSchema::from_table_meta(&lot_hist(), tz(), &bad).is_err());
        let mut unknown = SourceSchemaOptions::default();
        unknown
            .number_overrides
            .insert("NOPE".into(), NumberMapping::Int64);
        assert!(SourceSchema::from_table_meta(&lot_hist(), tz(), &unknown).is_err());
        let mut invalid = SourceSchemaOptions::default();
        invalid.number_overrides.insert(
            "QTY".into(),
            NumberMapping::Decimal {
                precision: 5,
                scale: 6,
            },
        );
        assert!(SourceSchema::from_table_meta(&lot_hist(), tz(), &invalid).is_err());
    }

    #[test]
    fn unique_key_prefers_pk_and_validates_chosen() {
        let mut t = lot_hist();
        t.primary_key = vec!["SEQ_NO".into()];
        let s = SourceSchema::from_table_meta(&t, tz(), &SourceSchemaOptions::default()).unwrap();
        assert_eq!(s.unique_key, vec!["SEQ_NO"]);
        assert_eq!(s.unique_key_origin, UniqueKeyOrigin::PrimaryKey);

        let opts = SourceSchemaOptions {
            unique_key: Some(vec!["seq_no".into(), "lot_id".into()]),
            ..Default::default()
        };
        let s = SourceSchema::from_table_meta(&t, tz(), &opts).unwrap();
        assert_eq!(s.unique_key, vec!["SEQ_NO", "LOT_ID"]);
        assert_eq!(s.unique_key_origin, UniqueKeyOrigin::UniqueConstraint);

        t.indexes.push(IndexMeta {
            name: "UX_PAD".into(),
            unique: true,
            is_primary_key: false,
            columns: vec!["PAD".into()],
            clustering_factor: None,
            distinct_keys: None,
            leaf_blocks: None,
        });
        let opts = SourceSchemaOptions {
            unique_key: Some(vec!["PAD".into()]),
            ..Default::default()
        };
        // GC-01: a chosen key on a nullable column is refused with a clear message.
        let e = SourceSchema::from_table_meta(&t, tz(), &opts).unwrap_err();
        assert!(
            e.to_string().contains("PAD") && e.to_string().contains("nullable"),
            "{e}"
        );
        t.columns
            .iter_mut()
            .find(|c| c.name == "PAD")
            .unwrap()
            .nullable = false;
        // A table with only a unique index (no PK, no UK constraint) bootstraps on that key.
        let s = SourceSchema::from_table_meta(&t, tz(), &opts).unwrap();
        assert_eq!(s.unique_key, vec!["PAD"]);
        assert_eq!(s.unique_key_origin, UniqueKeyOrigin::UniqueIndex);
        let mut only_index = t.clone();
        only_index.primary_key.clear();
        only_index.unique_keys.clear();
        assert!(
            SourceSchema::from_table_meta(&only_index, tz(), &SourceSchemaOptions::default())
                .is_err()
        );
        let s = SourceSchema::from_table_meta(&only_index, tz(), &opts).unwrap();
        assert_eq!(s.unique_key, vec!["PAD"]);
        let dup = SourceSchemaOptions {
            unique_key: Some(vec!["LOT_ID".into(), "lot_id".into()]),
            ..Default::default()
        };
        assert!(SourceSchema::from_table_meta(&t, tz(), &dup).is_err());
        let missing = SourceSchemaOptions {
            unique_key: Some(vec!["NOPE".into()]),
            ..Default::default()
        };
        let e = SourceSchema::from_table_meta(&t, tz(), &missing).unwrap_err();
        assert!(e.to_string().contains("does not exist"), "{e}");

        let opts = SourceSchemaOptions {
            unique_key: Some(vec!["QTY".into()]),
            ..Default::default()
        };
        assert!(SourceSchema::from_table_meta(&t, tz(), &opts).is_err());

        let mut none = lot_hist();
        none.unique_keys.clear();
        assert!(
            SourceSchema::from_table_meta(&none, tz(), &SourceSchemaOptions::default()).is_err()
        );
    }

    #[test]
    fn cdc_schema_appends_typed_role_fields() {
        let s = SourceSchema::from_table_meta(&lot_hist(), tz(), &SourceSchemaOptions::default())
            .unwrap()
            .with_cdc_table(&lot_hist_cdc(), CdcColumnNames::default())
            .unwrap();
        let schema = s.cdc_arrow_schema().unwrap();
        assert_eq!(schema.fields().len(), 9);
        assert!(schema.field(0).is_nullable());
        let serial = s.cdc_field_index(MetaColumn::SerialId).unwrap();
        assert_eq!(schema.field(serial).name(), "SERIAL_ID");
        assert_eq!(schema.field(serial).data_type(), &DataType::Int64);
        assert_eq!(
            schema
                .field(serial)
                .metadata()
                .get(FIELD_META_CDC_ROLE)
                .unwrap(),
            MetaColumn::SerialId.key()
        );
        let op = s.cdc_field_index(MetaColumn::Op).unwrap();
        assert_eq!(schema.field(op).data_type(), &DataType::Utf8);
        let at = s.cdc_field_index(MetaColumn::CdcCreatedAt).unwrap();
        assert_eq!(schema.field(at).data_type(), &utc_micros());
        assert_eq!(s.cdc_field_index(MetaColumn::Seq), None);
        // No field is named like an engine metadata column.
        let defaults = MetaColumnNames::defaults();
        assert!(schema.fields().iter().all(|f| !defaults.is_meta(f.name())));
    }

    #[test]
    fn cdc_table_must_match_source_columns() {
        let base =
            SourceSchema::from_table_meta(&lot_hist(), tz(), &SourceSchemaOptions::default())
                .unwrap();
        let mut missing = lot_hist_cdc();
        missing.columns.retain(|c| c.name != "QTY");
        assert!(
            base.clone()
                .with_cdc_table(&missing, CdcColumnNames::default())
                .is_err()
        );

        let mut drift = lot_hist_cdc();
        drift.columns[2].oracle_type = num(Some(20), Some(4));
        assert!(
            base.clone()
                .with_cdc_table(&drift, CdcColumnNames::default())
                .is_err()
        );

        let mut no_op = lot_hist_cdc();
        no_op.columns.retain(|c| c.name != "OP_TYPE");
        assert!(
            base.clone()
                .with_cdc_table(&no_op, CdcColumnNames::default())
                .is_err()
        );

        // Custom Oracle CDC column names are supported.
        let mut custom = lot_hist_cdc();
        for c in &mut custom.columns {
            c.name = match c.name.as_str() {
                "SERIAL_ID" => "CHG_NO".into(),
                "OP_TYPE" => "CHG_OP".into(),
                "CDC_CREATED_AT" => "CHG_TIME".into(),
                other => other.into(),
            };
        }
        let names = CdcColumnNames {
            serial_id: "chg_no".into(),
            op_type: "chg_op".into(),
            created_at: "chg_time".into(),
        };
        let s = base.with_cdc_table(&custom, names).unwrap();
        let schema = s.cdc_arrow_schema().unwrap();
        assert_eq!(
            schema
                .field(s.cdc_field_index(MetaColumn::Op).unwrap())
                .name(),
            "CHG_OP"
        );
    }

    #[test]
    fn rename_cdc_fields_uses_meta_column_names() {
        use arrow::array::{
            ArrayRef, Decimal128Array, Int64Array, StringArray, TimestampMicrosecondArray,
        };
        let s = SourceSchema::from_table_meta(&lot_hist(), tz(), &SourceSchemaOptions::default())
            .unwrap()
            .with_cdc_table(&lot_hist_cdc(), CdcColumnNames::default())
            .unwrap();
        let schema = s.cdc_arrow_schema().unwrap();
        let ts = || {
            Arc::new(TimestampMicrosecondArray::from(vec![1_i64]).with_timezone("UTC")) as ArrayRef
        };
        let cols: Vec<ArrayRef> = vec![
            Arc::new(StringArray::from(vec!["L1"])),
            Arc::new(Int64Array::from(vec![1])),
            Arc::new(
                Decimal128Array::from(vec![10_000])
                    .with_precision_and_scale(18, 4)
                    .unwrap(),
            ),
            Arc::new(
                Decimal128Array::from(vec![Some(1)])
                    .with_precision_and_scale(38, 10)
                    .unwrap(),
            ),
            Arc::new(StringArray::from(vec!["AB      "])),
            ts(),
            Arc::new(Int64Array::from(vec![42])),
            Arc::new(StringArray::from(vec!["U"])),
            ts(),
        ];
        let batch = RecordBatch::try_new(schema, cols).unwrap();
        let names = MetaColumnNames::with_overrides([
            (MetaColumn::SerialId, "chg_serial"),
            (MetaColumn::Op, "chg_op"),
            (MetaColumn::CdcCreatedAt, "chg_at"),
        ])
        .unwrap();
        let out = rename_cdc_fields(&batch, &names).unwrap();
        let schema = out.schema();
        let got: Vec<&str> = schema
            .fields()
            .iter()
            .skip(6)
            .map(|f| f.name().as_str())
            .collect();
        assert_eq!(got, vec!["chg_serial", "chg_op", "chg_at"]);
        assert_eq!(out.num_rows(), 1);

        // A metadata name colliding with a source column is refused.
        let clash = MetaColumnNames::with_overrides([(MetaColumn::Op, "LOT_ID")]).unwrap();
        assert!(rename_cdc_fields(&batch, &clash).is_err());
        assert!(s.validate_meta_names(&clash).is_err());
        assert!(s.validate_meta_names(&names).is_ok());
    }

    /// Review TC-2 (a): without CDC_SCN, time mode needs a microsecond created-at column.
    #[test]
    fn time_mode_order_precision_needs_microseconds_or_scn_or_accepted_risk() {
        let src = lot_hist();
        let mut cdc_cols = src.columns.clone();
        cdc_cols.push(col(
            "OP_TYPE",
            OracleColumnType::Char { byte_len: 1 },
            false,
            7,
        ));
        cdc_cols.push(col(
            "CDC_CREATED_AT",
            OracleColumnType::Timestamp { scale: 6 },
            false,
            8,
        ));
        cdc_cols.push(col("CDC_SCN", num(Some(19), Some(0)), false, 9));
        let mut cdc = table("LOT_HIST_TC_CDC", cdc_cols);
        cdc.indexes.push(IndexMeta {
            name: "IDX_TC_CA".into(),
            unique: false,
            is_primary_key: false,
            columns: vec!["CDC_CREATED_AT".into()],
            clustering_factor: None,
            distinct_keys: None,
            leaf_blocks: None,
        });
        let base = SourceSchema::from_table_meta(
            &src,
            chrono_tz::Asia::Taipei,
            &SourceSchemaOptions::default(),
        )
        .unwrap();
        let no_scn = base
            .clone()
            .with_time_cdc_table(&cdc, CdcTimeColumnNames::default())
            .unwrap();
        let with_scn = base
            .clone()
            .with_time_cdc_table(&cdc, CdcTimeColumnNames::default().with_scn("CDC_SCN"))
            .unwrap();
        let typed = |s: &SourceSchema, t: OracleColumnType| {
            let mut s = s.clone();
            s.cdc.as_mut().unwrap().created_at_type = t;
            s
        };
        for t in [
            OracleColumnType::Timestamp { scale: 6 },
            OracleColumnType::Timestamp { scale: 9 },
            OracleColumnType::TimestampTz { scale: 6 },
            OracleColumnType::TimestampLtz { scale: 6 },
        ] {
            assert_eq!(
                typed(&no_scn, t.clone())
                    .validate_time_capture_order_precision(false)
                    .unwrap(),
                TimeCaptureOrderCheck::Safe,
                "{t:?}"
            );
        }
        for t in [
            OracleColumnType::Date,
            OracleColumnType::Timestamp { scale: 3 },
            OracleColumnType::TimestampTz { scale: 0 },
            OracleColumnType::TimestampLtz { scale: 5 },
        ] {
            let s = typed(&no_scn, t.clone());
            let e = s.validate_time_capture_order_precision(false).unwrap_err();
            assert!(e.to_string().contains("accept_tied_order_risk"), "{e}");
            assert_eq!(
                s.validate_time_capture_order_precision(true).unwrap(),
                TimeCaptureOrderCheck::AcceptedWithRisk {
                    created_at_type: t.clone()
                }
            );
            // CDC_SCN orders them: no risk to accept
            assert_eq!(
                typed(&with_scn, t.clone())
                    .validate_time_capture_order_precision(false)
                    .unwrap(),
                TimeCaptureOrderCheck::Safe
            );
        }
        // serial tables are not concerned
        assert_eq!(
            base.validate_time_capture_order_precision(false).unwrap(),
            TimeCaptureOrderCheck::Safe
        );
    }

    #[test]
    fn time_cdc_dry_run_reports_the_index_and_the_layout_independently() {
        let src = lot_hist();
        let base = SourceSchema::from_table_meta(
            &src,
            chrono_tz::Asia::Taipei,
            &SourceSchemaOptions::default(),
        )
        .unwrap();
        let mut cols = src.columns.clone();
        cols.push(col(
            "OP_TYPE",
            OracleColumnType::Char { byte_len: 1 },
            false,
            7,
        ));
        cols.push(col(
            "CDC_CREATED_AT",
            OracleColumnType::Timestamp { scale: 6 },
            false,
            8,
        ));
        // No created-at index, layout fine: only the index fails, the schema is still built.
        let cdc = table("LOT_HIST_TC_CDC", cols.clone());
        let (index, layout) = base.time_cdc_dry_run(&cdc, CdcTimeColumnNames::default());
        let msg = index.unwrap_err().to_string();
        assert!(
            msg.contains("requires a usable index with leading column CDC_CREATED_AT")
                && msg.contains("scans the whole queue table")
                && msg.contains("index hint cannot help"),
            "the refusal must say why the index matters: {msg}"
        );
        assert!(layout.unwrap().cdc_table().unwrap().is_time_mode());
        // No index and a broken layout (no OP_TYPE): both are reported.
        cols.retain(|c| c.name != "OP_TYPE");
        let cdc = table("LOT_HIST_TC_CDC", cols);
        let (index, layout) = base.time_cdc_dry_run(&cdc, CdcTimeColumnNames::default());
        assert!(index.is_err());
        assert!(layout.unwrap_err().to_string().contains("OP_TYPE"));
    }

    #[test]
    fn time_mode_cdc_discovery_accepts_no_serial_and_requires_created_at_index() {
        let src = lot_hist();
        let mut cdc_cols = src.columns.clone();
        cdc_cols.push(col(
            "OP_TYPE",
            OracleColumnType::Char { byte_len: 1 },
            false,
            7,
        ));
        cdc_cols.push(col(
            "CDC_CREATED_AT",
            OracleColumnType::TimestampTz { scale: 6 },
            false,
            8,
        ));
        cdc_cols.push(col("CDC_SCN", num(Some(19), Some(0)), false, 9));
        let mut cdc = table("LOT_HIST_TC_CDC", cdc_cols);

        let base = SourceSchema::from_table_meta(
            &src,
            chrono_tz::Asia::Taipei,
            &SourceSchemaOptions::default(),
        )
        .unwrap();

        // Missing index on CDC_CREATED_AT must be rejected.
        let err = base
            .clone()
            .with_time_cdc_table(&cdc, CdcTimeColumnNames::default())
            .unwrap_err()
            .to_string();
        assert!(
            err.contains("index") && err.contains("CDC_CREATED_AT"),
            "unexpected error: {err}"
        );

        // Index where CDC_CREATED_AT is NOT the leading column must also be rejected.
        cdc.indexes.push(IndexMeta {
            name: "IDX_WRONG_ORDER".into(),
            unique: false,
            is_primary_key: false,
            columns: vec!["OP_TYPE".into(), "CDC_CREATED_AT".into()],
            clustering_factor: None,
            distinct_keys: None,
            leaf_blocks: None,
        });
        assert!(
            base.clone()
                .with_time_cdc_table(&cdc, CdcTimeColumnNames::default())
                .is_err()
        );

        // Usable index with leading CDC_CREATED_AT succeeds (with and without CDC_SCN).
        cdc.indexes.push(IndexMeta {
            name: "IDX_TC_CA".into(),
            unique: false,
            is_primary_key: false,
            columns: vec!["CDC_CREATED_AT".into()],
            clustering_factor: None,
            distinct_keys: None,
            leaf_blocks: None,
        });

        let without_scn = base
            .clone()
            .with_time_cdc_table(&cdc, CdcTimeColumnNames::default())
            .unwrap();
        assert!(without_scn.cdc_table().unwrap().is_time_mode());
        assert_eq!(without_scn.cdc_table().unwrap().scn_column, None);
        let arrow_no_scn = without_scn.time_cdc_arrow_schema().unwrap();
        let names_no_scn: Vec<&str> = arrow_no_scn
            .fields()
            .iter()
            .take(3)
            .map(|f| f.name().as_str())
            .collect();
        assert_eq!(names_no_scn, vec!["CDC_ROWID", "OP_TYPE", "CDC_CREATED_AT"]);
        assert_eq!(arrow_no_scn.fields().len(), 3 + 6);

        let with_scn = base
            .with_time_cdc_table(&cdc, CdcTimeColumnNames::default().with_scn("CDC_SCN"))
            .unwrap();
        assert_eq!(
            with_scn.cdc_table().unwrap().scn_column.as_deref(),
            Some("CDC_SCN")
        );
        let arrow_scn = with_scn.time_cdc_arrow_schema().unwrap();
        let names_scn: Vec<&str> = arrow_scn
            .fields()
            .iter()
            .take(4)
            .map(|f| f.name().as_str())
            .collect();
        assert_eq!(
            names_scn,
            vec!["CDC_ROWID", "OP_TYPE", "CDC_CREATED_AT", "CDC_SCN"]
        );
        assert_eq!(
            arrow_scn
                .field(0)
                .metadata()
                .get(FIELD_META_CDC_ROLE)
                .map(String::as_str),
            Some(CDC_ROLE_ROWID)
        );
        assert_eq!(
            arrow_scn
                .field(3)
                .metadata()
                .get(FIELD_META_CDC_ROLE)
                .map(String::as_str),
            Some(CDC_ROLE_SCN)
        );
    }
}
