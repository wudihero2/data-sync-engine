//! Oracle source implementation:
//! - [`SourceSchema`]: ordered columns with Oracle / Arrow / Doris types, unique key,
//!   source timezone and CDC table columns (no engine metadata names; see `schema`)
//! - Connection configuration, `SecretProvider` integration, and session NLS/timezone init
//! - Dictionary view resolver (`DBA_` -> `ALL_` -> `USER_`) cached per source
//! - Table, column (Arrow + Doris DDL), index, partition, statistics, and IOT introspection
//! - Chunk planner (`sample_block`, `extents`, `histogram`, `index_ffs`, per-partition, oversplit)
//! - Arrow `RecordBatch` readers (snapshot, CDC tail + hole re-poll, incremental, binary search, change probe)

pub mod arrow_conv;
pub mod binds;
pub mod config;
pub mod dict;
pub mod metadata;
pub mod planner;
pub mod preflight;
pub mod purge;
pub mod reader;
pub mod schema;
pub mod session;
pub mod session_label;
pub mod sql;
pub mod sql_guard;
#[cfg(test)]
mod sql_guard_builders;
pub mod types;
pub mod tz;

pub use binds::{
    IDENT_BIND_CHARS, IdentBind, NTextBind, ROWID_BIND_CHARS, RowidBind, TEXT_BIND_CHARS,
    TEXT_BIND_MAX_BYTES, TextBind, check_text_len, is_national,
};
pub use config::{OracleCheckout, OracleConfig, OracleConn, OracleConnector, OracleSession};
pub use dict::{DictLevel, DictResolver, DictView};
pub use metadata::{ColumnMeta, IndexMeta, PartitionMeta, TableMeta, TableStats};
pub use planner::{ChunkAxis, ChunkMethod, PlanRequest};
pub use preflight::{
    LeadingIndexColumn, PREFLIGHT_CONSTRAINTS_SQL, PREFLIGHT_LEADING_INDEXES_SQL,
    PREFLIGHT_ROW_LIMIT, PREFLIGHT_TABLE_SQL, TablePreflightReport, is_likely_watermark_column,
    run_table_preflight,
};
pub use purge::{
    BoundLimit, PartitionAction, PurgeGuards, PurgeMethod, PurgePlan, PurgeReport, PurgeRequest,
    SafeBound, TimeBoundLimit, TimePurgeBound, TimePurgePlan, TimePurgeReport, TimePurgeRequest,
    TimeSafeBound,
};
pub use reader::{
    CdcBatch, OracleClient, OracleSource, TimeCdcBatch, TimeCdcRowIdPage, read_cdc_serial_range,
};
pub use schema::{
    CDC_ROLE_ROWID, CDC_ROLE_SCN, CDC_ROWID_ALIAS, CdcCaptureMode, CdcColumnNames, CdcTable,
    CdcTimeColumnNames, FIELD_META_CDC_ROLE, NumberMapping, SourceColumn, SourceSchema,
    SourceSchemaOptions, TimeCaptureOrderCheck, UniqueKeyOrigin, rename_cdc_fields,
};
pub use session_label::{SessionLabel, current_session_label, inherit, with_session_label};
pub use sql::{ChangeProbeTarget, TIME_CDC_BUCKET_SECS, TimeChangeProbeTarget};
pub use types::{OracleColumnType, OracleRowId};
pub use tz::{
    DstAmbiguityWarning, TimeCaptureDstCheck, timezone_observes_dst,
    validate_time_capture_dst_safety,
};
