//! `dse-pipeline`: the glue between the real Oracle source (dse-source-oracle), the engine
//! (dse-engine) and the real Doris sink (dse-sink-doris).
//!
//! - [`source::OracleEngineSource`]: the engine's `EngineSource` on Oracle (CDC tail and hole
//!   re-reads, serial ranges, snapshot chunks, incremental windows, max serial, binary search
//!   by time), with `SourceSchema` converted to the engine `TableSchema` ([`schema`]).
//! - [`context::Sinks`]: `DorisLogSink`, `DorisRawApplier`, `DorisRawWriter`,
//!   `DorisSwapTarget` and the rename / rebind hooks; [`context::PipelineContext`] carries the
//!   stores, secrets, notifier, clock, write gate and table registry.
//! - [`bootstrap`]: read the Oracle schema, ensure Doris `log`, `raw`, `raw_v`, report drift.
//! - [`runners`]: one runner per `dse_jobs::JobAction` ([`runners::run_job`]).
//! - [`stream::CdcHandle`]: a running CDC stream other runners interleave with.

pub mod bootstrap;
pub mod context;
pub mod hooks;
pub mod runners;
pub mod schema;
pub mod source;
pub mod stream;

pub use bootstrap::{BootstrapReport, TableSpec, bootstrap_table};
pub use context::{
    DorisAdmin, OracleDorisSides, PipelineContext, PipelineSettings, ReconcileSides, SinkAdmin,
    Sinks, Stores, SyncMode, TableEntry, WallClock,
};
pub use hooks::{Hooks, MemoryNamesStore, MetaNamesStore, NoPurge, PurgeGuard, PurgedBounds};
pub use runners::{JobOutcome, run_job};
pub use source::OracleEngineSource;
pub use stream::CdcHandle;
