//! `dse-coord-k8s` — Leader-memory coordination backed by a Kubernetes `coordination.k8s.io/v1 Lease`.
//!
//! Architecture (`docs/architecture.md` §5):
//! - [`K8sLeaseElection`] implements [`dse_core::traits::LeaderElection`] on a K8s `Lease` using
//!   `kube-rs` with `resourceVersion` optimistic CAS, `lease_duration`, `renew_deadline`, and
//!   strictly monotonic fencing tokens derived from `(leaseTransitions, holderIdentity)`.
//! - [`K8sCoordNode`] runs the active leader's in-memory `LeaseStore`, `WorkQueue`,
//!   `TriggerDedup`, `ConcurrencyLimiter`, `WorkerRegistry`, and `RuntimeInspector` (reusing
//!   [`dse_coord_local::Local`]) and serves follower pods over an authenticated, term-fenced
//!   internal HTTP API.
//! - On leader failover, the new leader rebuilds its state from [`dse_core::traits::StateStore`]
//!   checkpoints and the new K8s `Lease`, bumping every fencing token strictly above both the
//!   previous leader's tokens and every persisted checkpoint token so stale writes are rejected.
//!
//! ## Security Requirements
//! - Every internal RPC carries `Authorization: Bearer <secret>` resolved from a Kubernetes
//!   `Secret` via [`dse_core::traits::SecretProvider`] (for example [`K8sSecretProvider`]), never
//!   logged, and compared in constant time ([`SharedSecret`]).
//! - Every internal RPC request and response carries the K8s `Lease` transition number in
//!   [`HEADER_LEADER_TERM`] (`x-dse-leader-term`); leaders reject requests from lower terms and
//!   followers drop replies from lower terms.
//! - Bind the internal RPC listener to the pod's specific IP (from the Kubernetes Downward API,
//!   e.g. `<POD_IP>:18081`, or `127.0.0.1:0` in local tests) and enforce a Kubernetes
//!   `NetworkPolicy` restricting ingress on that port exclusively to `dse` pods (see `README.md`).

pub mod clock;
pub mod config_route;
pub mod console_route;
pub mod leader_state;
pub mod lease;
#[cfg(any(test, feature = "test-util"))]
pub mod mock_k8s;
pub mod node;
pub mod rpc;
pub mod s3;
pub mod secret;
pub mod takeover;

pub use clock::{ManualClock, SystemWallClock, WallClock};
pub use config_route::LeaderRoutedConfigStore;
pub use console_route::{ConsoleBackends, RoutedConsoleStores};
/// Re-exported so callers can pass a [`kube::Client`] without their own `kube` dependency.
pub use kube;
pub use leader_state::{
    CheckpointTableLister, InspectorTableLister, LeaderMemoryState, LeaderOpError, TakeoverPhase,
    TrackedTables,
};
pub use lease::{
    ANNOTATION_FENCING_TOKEN, ANNOTATION_LEADER_ADDR, ANNOTATION_TTL_MS, K8sLeaseConfig,
    K8sLeaseElection, LeaderRecord, holder_identity_tag, leader_fencing_token,
};
pub use node::{
    ElectionStep, K8sCoordConfig, K8sCoordNode, LEADER_METRIC_MODE, LEADER_REFRESH_FLOOR,
    NodeHandle,
};
pub use rpc::HEADER_LEADER_TERM;
pub use secret::{K8sSecretProvider, SharedSecret};
pub use takeover::{
    ConfigSnapshotStore, LEADER_SNAPSHOT_KEY, LeaderSnapshot, LeaderSnapshotStore, QueueReconciler,
    TakeoverSettings,
};

/// Idempotently install the process-level `rustls` `ring` CryptoProvider before building a
/// [`kube::Client`] or opening TLS connections.
pub fn install_rustls_crypto_provider() {
    // Workspace aligns on the `ring` rustls provider across kube, sqlx, lettre, and reqwest.
    #[allow(deprecated)]
    let _ = rustls::crypto::ring::default_provider().install_default();
}

/// Build the default [`kube::Client`] after ensuring the `rustls` crypto provider is installed.
pub async fn try_default_kube_client() -> Result<kube::Client, kube::Error> {
    install_rustls_crypto_provider();
    kube::Client::try_default().await
}

/// Build a [`kube::Client`] from an explicit [`kube::Config`] after ensuring the `rustls`
/// crypto provider is installed.
pub fn try_kube_client_from_config(config: kube::Config) -> Result<kube::Client, kube::Error> {
    install_rustls_crypto_provider();
    kube::Client::try_from(config)
}
