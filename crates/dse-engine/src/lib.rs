//! `dse-engine` (part 1) — Job runtime and correctness core for `data-sync-engine`.
//!
//! Provides:
//! - Enumerator / Reader runtime with sticky `LeaseStore` leases, fencing tokens,
//!   `WorkQueue`, `ConcurrencyLimiter` scopes, per-table pause/resume, and graceful shutdown
//! - Per-table [`WriteGate`] (`ConcurrencyLimiter` scope `table:{name}:write` + drain timeout + `Notifier`)
//! - Job state machines: [`CdcStreamJob`], [`BatchIncrJob`], [`FullJob`], [`DataInitCdcSession`],
//!   [`DataInitIncrJob`], and [`switch_source_light`]
//! - Engine sink/source extension traits (`LogSink`, `RawApplier`, `RawWriter`, `SwapTarget`, `EngineSource`)
//! - High-fidelity in-memory [`FakeOracle`] and [`FakeDoris`] (with Stage 0 Spike 3 swap quirk & OOM injection)
//!
//! # Row payload
//!
//! Rows move as Arrow `RecordBatch`es described by a [`TableSchema`]: the source columns
//! (names, Arrow types, nullability), the unique key (a composite of one or more columns),
//! the Oracle CDC column names and the table's `MetaColumnNames`.
//!
//! - [`LogBatch::data`]: source columns + the log metadata columns ([`payload::LOG_META`]:
//!   cdc_date, serial_id, op, cdc_created_at, src, epoch, seq, batch_id, split_id, job_id,
//!   worker, label, log_id, extracted_at), filled by the engine and named by logical id.
//! - [`RawWriteBatch::data`]: source columns + the raw metadata columns ([`payload::RAW_META`]),
//!   used for snapshot and incremental rows written straight to `raw` / `shadow`.
//! - `B` rows carry the `:old` image, so a key-changing update tombstones the old composite key
//!   when `log` is applied to `raw`.
//!
//! See [`payload`] for the exact layouts and [`testkit`] for the multi-column test table.

pub mod cdc;
pub mod cdc_replay;
pub mod checkpoint;
pub mod clock;
pub mod fakes;
pub mod gss;
pub mod jobs;
pub mod memory;
pub mod native_time;
pub mod ops_metrics;
pub mod payload;
pub mod row;
pub mod runtime;
pub mod snapshot_resume;
pub mod switch;
pub mod testkit;
pub mod traits;
pub mod write_gate;

pub use cdc::{
    CdcStepOutcome, CdcStreamConfig, CdcStreamJob, DEFAULT_APPLY_MAX_ROWS, DualApplyState,
    apply_range_capped,
};
pub use checkpoint::{
    SWITCH_HOLE_AUDIT_KEEP, SavedHole, SwitchHoleAudit, SwitchHoleRange, TableCheckpointState,
};
pub use clock::ManualClock;
pub use fakes::{
    FakeDoris, FakeOracle, FakeRawRow, InFlightWriteBarrier, LogEntry, OracleRow, SplitReadFault,
};
pub use gss::{GssConfig, GssDone, GssLease, GssScheduler, GssStats, SplitCuts, Subdivision};
pub use jobs::{
    BatchIncrConfig, BatchIncrJob, BatchIncrResult, DataInitCdcConfig, DataInitCdcSession,
    DataInitIncrJob, DataInitPhase, FullJob, FullJobConfig, FullJobResult, RoundShape,
    ShadowCheck, ShadowExpectation, SwitchSourceResult, check_shadow_count, next_write_ids,
    plan_round_windows, snapshot_dup_slack, switch_source_light, verify_shadow_count, worker_no,
};
pub use payload::{
    CdcColumns, ColumnDef, NUMBER_WATERMARK_LIMIT, TableSchema, TimeColumn, WatermarkKind,
    check_switch_time_column,
};
pub use row::{Datum, Row, RowKey};
pub use runtime::{
    EnumeratorLease, MemoryNotifier, PauseController, ReaderConcurrency, ReaderRuntime,
    ReaderStepOutcome, ShutdownSignal, SplitDrain, SplitRetryPolicy, enumerator_lease_key,
};
pub use switch::{
    RewindAnchor, RewindPolicy, SwitchPlan, plan_switch, plan_switch_time, rewind_start_ms,
    start_serial_before,
};
pub use traits::{
    ApplyReceipt, ApplyRequest, BackupRetention, CdcOp, DEFAULT_ROWID_RANGE_LIMIT, EngineSource,
    LogBatch, LogRangeStats, LogSink, LogWriteReceipt, MAX_PROBE_GROUP, MAX_ROWID_RANGE_LIMIT,
    OOM_ERROR_TAG, ProbeMax, ProbePosition, ProbeRequest, ROWID_RANGE_TRUNCATED_TAG, RawApplier,
    RawTarget, RawWriteBatch, RawWriter, RestoreSwap, ShadowMarker, SwapReceipt, SwapTarget,
    TimeProbe, TimeRowidPage, is_oom_error, is_rowid_range_truncated,
};
pub use write_gate::{
    DEFAULT_WRITE_GATE_SLOTS, ExclusiveWritePermit, SharedWritePermit, WriteGate, write_gate_scope,
};

pub mod timing;
