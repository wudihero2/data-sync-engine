//! `dse-worker` — Worker pod process shell for `data-sync-engine`.
//!
//! Provides:
//! - Single YAML configuration with environment variable overrides ([`WorkerConfig`])
//! - Store construction for coordination (`local`, `pg`, `k8s`) and state (`local`, `pg`,
//!   `doris`, `s3`) using `dse-ops`'s [`dse_ops::ChainSecretProvider`]
//! - `WorkerRegistry` registration, periodic heartbeats, and graceful deregistration
//! - Sticky Enumerator lease management (`dse_engine::EnumeratorLease`) + Reader split loop
//!   (`dse_engine::ReaderRuntime`) executing through a pluggable [`JobExecutor`] trait object
//! - HTTP `/healthz`, `/readyz`, and Prometheus `/metrics` endpoints
//! - Alert routing (`DSE-006` lease lost, `DSE-004` shutdown timeout) through `dse-ops`

pub mod config;
pub mod doris_write_cap;
pub mod dq_executor;
pub mod http;
pub mod metrics;
pub mod pipeline_executor;
pub mod purge_executor;
pub mod runtime;
pub mod scheduler;
mod snapshot;
pub mod source_health;
pub mod stores;

pub use config::{
    CoordMode, CoordinationConfig, DorisPipelineConfig, DorisStateConfig, K8sCoordSettings,
    S3StateConfig, StateStoreConfig, StateStoreMode, WorkerConfig,
};
pub use dq_executor::{DqJobExecutor, DynamicDqExecutor};
pub use metrics::WorkerMetrics;
pub use pipeline_executor::{
    CAPTURE_CACHE_BATCH, CaptureConfigCache, ConfigStoreMetaNamesStore, DorisPurgeGuardCallback,
    DynamicPipelineLoader, DynamicReconcileSides, LoaderConfigWatch, PipelineJobExecutor,
    WorkerNotifierBridge, build_pipeline_context,
};
pub use purge_executor::{
    DorisTableBinding, OracleCdcPurgeTarget, OraclePurgeGuardsProvider, PurgeJobExecutor,
    StateStoreOracleGuardsProvider,
};
pub use runtime::{
    JobExecutor, RebalanceSettings, RunningWorker, StubJobExecutor, WorkerAlertRouter,
};
pub use scheduler::{LeaderlessScheduler, SchedulerConfig, SchedulerTickReport};
pub use stores::WorkerStores;
