//! Oracle source implementation (Part 1):
//! - Connection configuration, `SecretProvider` integration, and session NLS/timezone init
//! - Dictionary view resolver (`DBA_` -> `ALL_` -> `USER_`) cached per source
//! - Table, column (Arrow + Doris DDL), index, partition, statistics, and IOT introspection
//! - Chunk planner (`sample_block`, `extents`, `histogram`, `index_ffs`, per-partition, oversplit)
//! - Arrow `RecordBatch` readers (snapshot, CDC tail + hole re-poll, incremental, binary search, change probe)

pub mod arrow_conv;
pub mod config;
pub mod dict;
pub mod metadata;
pub mod planner;
pub mod reader;
pub mod sql;
pub mod types;
pub mod tz;

pub use config::{OracleConfig, OracleConnector};
pub use dict::{DictLevel, DictResolver, DictView};
pub use metadata::{ColumnMeta, IndexMeta, PartitionMeta, TableMeta, TableStats};
pub use planner::{ChunkAxis, ChunkMethod, PlanRequest};
pub use reader::{CdcBatch, OracleClient, OracleSource};
pub use sql::ChangeProbeTarget;
pub use types::{OracleColumnType, OracleRowId};
pub use tz::DstAmbiguityWarning;
