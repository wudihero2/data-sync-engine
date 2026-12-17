//! `dse-engine` (part 1) — Job runtime and correctness core for `doris-sync-engine`.
//!
//! Provides:
//! - Enumerator / Reader runtime with sticky `LeaseStore` leases, fencing tokens,
//!   `WorkQueue`, `ConcurrencyLimiter` scopes, per-table pause/resume, and graceful shutdown
//! - Per-table [`WriteGate`] (`ConcurrencyLimiter` scope `table:{name}:write` + drain timeout + `Notifier`)
//! - Job state machines: [`CdcStreamJob`], [`BatchIncrJob`], [`FullJob`], [`DataInitCdcSession`],
//!   [`DataInitIncrJob`], and [`switch_source_light`]
//! - Engine sink/source extension traits (`LogSink`, `RawApplier`, `RawWriter`, `SwapTarget`, `EngineSource`)
//! - High-fidelity in-memory [`FakeOracle`] and [`FakeDoris`] (with Stage 0 Spike 3 swap quirk & OOM injection)

pub mod arrow_util;
pub mod cdc;
pub mod checkpoint;
pub mod clock;
pub mod fakes;
pub mod jobs;
pub mod runtime;
pub mod traits;
pub mod write_gate;

pub use cdc::{CdcStepOutcome, CdcStreamConfig, CdcStreamJob, DualApplyState};
pub use checkpoint::{SavedHole, TableCheckpointState};
pub use clock::ManualClock;
pub use fakes::{FakeDoris, FakeOracle, FakeRawRow, InFlightWriteBarrier, OracleRow};
pub use jobs::{
    BatchIncrConfig, BatchIncrJob, BatchIncrResult, DataInitCdcConfig, DataInitCdcSession,
    DataInitIncrJob, DataInitPhase, FullJob, FullJobConfig, FullJobResult, SwitchSourceResult,
    switch_source_light,
};
pub use runtime::{
    EnumeratorLease, MemoryNotifier, PauseController, ReaderConcurrency, ReaderRuntime,
    ReaderStepOutcome, ShutdownSignal, enumerator_lease_key,
};
pub use traits::{
    ApplyReceipt, ApplyRequest, BackupRetention, CdcOp, EngineSource, LogBatch, LogRow, LogSink,
    LogWriteReceipt, OOM_ERROR_TAG, RawApplier, RawRowInput, RawTarget, RawWriteBatch, RawWriter,
    SwapReceipt, SwapTarget, is_oom_error,
};
pub use write_gate::{
    DEFAULT_WRITE_GATE_SLOTS, ExclusiveWritePermit, SharedWritePermit, WriteGate, write_gate_scope,
};
