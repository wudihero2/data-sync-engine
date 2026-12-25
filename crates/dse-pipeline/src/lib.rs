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
//! - [`stream::CdcHandle`]: the stream owner of a table; other runners, in any process,
//!   coordinate with it through the shared [`control`] record, the write gate and leases
//!   ([`ops`], [`datainit`]).
//! - [`switch`]: light SwitchSource that never skips a row committed after the switch.

pub mod bootstrap;
pub mod context;
pub mod control;
pub mod datainit;
pub mod hooks;
pub mod ops;
pub mod probe;
pub mod restore;
pub mod runners;
pub mod schema;
pub mod schema_swap;
pub mod source;
pub mod stream;
pub mod swap_receipt;
pub mod switch;
pub mod time_reconcile;

pub use bootstrap::{
    BootstrapReport, PreflightItem, PreflightOutcome, TableSpec, bootstrap_table,
    time_preflight_checks,
};
pub use context::{
    DorisAdmin, OracleDorisSides, PipelineContext, PipelineSettings, ReconcileSides, SinkAdmin,
    Sinks, Stores, SyncMode, TableEntry, WallClock,
};
pub use control::{ControlStore, TableControl};
pub use hooks::{
    Hooks, MemoryNamesStore, MetaNamesStore, NoPurge, PurgeGuard, PurgedBounds, TableConfigWatch,
    WatchedConfig,
};
pub use runners::{JobOutcome, run_job};
pub use source::OracleEngineSource;
pub use stream::CdcHandle;
pub use switch::{SourceGroupSettings, SwitchSettings};
