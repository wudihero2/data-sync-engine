//! `dse-coord-k8s` — Leader-memory coordination backed by a Kubernetes `coordination.k8s.io/v1 Lease`.
//!
//! Architecture (`docs/architecture.md` §5):
//! - [`K8sLeaseElection`] implements [`dse_core::traits::LeaderElection`] on a K8s `Lease` using
//!   `kube-rs` with `resourceVersion` optimistic CAS, `lease_duration`, `renew_deadline`, and
//!   strictly monotonic fencing tokens derived from `(leaseTransitions, holderIdentity)`.
//! - [`K8sCoordNode`] runs the active leader's in-memory `LeaseStore`, `WorkQueue`,
//!   `TriggerDedup`, `ConcurrencyLimiter`, `WorkerRegistry`, and `RuntimeInspector` (reusing
//!   [`dse_coord_local::Local`]) and serves follower pods over an internal pod-network HTTP API.
//! - On leader failover, the new leader rebuilds its state from [`dse_core::traits::StateStore`]
//!   checkpoints and the new K8s `Lease`, bumping every fencing token strictly above both the
//!   previous leader's tokens and every persisted checkpoint token so stale writes are rejected.

pub mod clock;
pub mod leader_state;
pub mod lease;
#[cfg(any(test, feature = "test-util"))]
pub mod mock_k8s;
pub mod node;
pub mod rpc;

pub use clock::{ManualClock, SystemWallClock, WallClock};
pub use leader_state::{
    CheckpointTableLister, InspectorTableLister, LeaderMemoryState, LeaderOpError, TrackedTables,
};
pub use lease::{
    ANNOTATION_FENCING_TOKEN, ANNOTATION_LEADER_ADDR, ANNOTATION_TTL_MS, K8sLeaseConfig,
    K8sLeaseElection, LeaderRecord, holder_identity_tag, leader_fencing_token,
};
pub use node::{ElectionStep, K8sCoordConfig, K8sCoordNode, NodeHandle};
