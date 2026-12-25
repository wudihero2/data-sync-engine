//! Shared contracts and deterministic primitives for the sync engine.
pub mod alert;
pub mod batching;
pub mod cancel;
pub mod cdc_holes;
pub mod chunking;
#[cfg(feature = "conformance")]
pub mod conformance;
pub mod console;
pub mod identity;
pub mod layout;
pub mod meta_columns;
pub mod meta_lock;
pub mod migrate_plan;
pub mod rowid;
pub mod schedule;
pub mod seq;
pub mod snowflake;
pub mod source_health;
pub mod sql_literal;
pub mod time_capture;
pub mod traits;
pub mod tuning;
pub mod types;
pub use arrow::record_batch::RecordBatch;
pub use cancel::{CancelToken, check_cancelled};
pub use layout::{LayoutValidationError, PartitionGranularity, RawPartition, TableLayout};
pub use source_health::{SourceHealth, TableAnalyzed};
pub use time_capture::{CdcCaptureMode, CdcCaptureSpec};
pub use tuning::{ChunkMethodSetting, TableTuning};
pub use types::*;

#[derive(Debug, thiserror::Error)]
pub enum Error {
    #[error("invalid input: {0}")]
    InvalidInput(String),
    #[error("stale fencing token")]
    StaleToken,
    #[error("resource is already held")]
    Busy,
    #[error("resource was not found")]
    NotFound,
    #[error("optimistic version conflict")]
    Conflict,
    #[error("numeric capacity exhausted")]
    Overflow,
    #[error("backend error: {0}")]
    Backend(String),
    /// The job was cancelled at a safe point ([`cancel::CancelToken`]); never retried.
    #[error("cancelled: {0}")]
    Cancelled(String),
}
pub type Result<T> = std::result::Result<T, Error>;
