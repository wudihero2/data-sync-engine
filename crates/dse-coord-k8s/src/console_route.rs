//! Leader-routed console store writes (audit, sessions, API tokens, approvals) for k8s mode.
//!
//! The Doris console stores, and the S3 ones on a backend without conditional writes, are only
//! safe with one writer: ids are `MAX + 1` and approval transitions are read-check-write under a
//! process-local lock. With several server replicas, each replica would be its own writer. The
//! routed stores here keep reads local and send every write to the active leader, which applies
//! it to its own backends under one lock, after re-checking that it is still the leader of the
//! term the request was authorised for (the same fencing as
//! [`crate::LeaderRoutedConfigStore`]). Every write therefore has one writer however many server
//! replicas run. When no leader can be found, writes fail with [`Error::Busy`] and are not
//! applied anywhere.

use crate::leader_state::{LeaderMemoryState, LeaderOpError};
use crate::node::K8sCoordNode;
use async_trait::async_trait;
use chrono::{DateTime, Utc};
use dse_core::console::{
    ApiTokenRecord, ApiTokenStore, ApprovalRequest, ApprovalStatus, ApprovalStore, AuditEntry,
    AuditStore, SessionRecord, SessionStore,
};
use dse_core::{Error, Result};
use serde::{Deserialize, Serialize};
use std::sync::Arc;
use tokio::sync::{Mutex, RwLock};

/// Prefix marking errors from the leader's backend (as opposed to routing failures).
const BACKEND_ERROR_PREFIX: &str = "console backend: ";

/// The four console stores of one pod.
#[derive(Clone)]
pub struct ConsoleBackends {
    pub audit: Arc<dyn AuditStore>,
    pub session: Arc<dyn SessionStore>,
    pub api_token: Arc<dyn ApiTokenStore>,
    pub approval: Arc<dyn ApprovalStore>,
}

/// Backends a leader applies routed console writes to, with the lock that serialises them.
pub struct ConsoleWriteTarget {
    backends: ConsoleBackends,
    lock: Mutex<()>,
}

impl ConsoleWriteTarget {
    pub(crate) fn new(backends: ConsoleBackends) -> Self {
        Self {
            backends,
            lock: Mutex::new(()),
        }
    }
}

/// Shared slot holding the pod's [`ConsoleWriteTarget`] (read by the RPC server).
pub type ConsoleTargetSlot = Arc<RwLock<Option<Arc<ConsoleWriteTarget>>>>;

/// One console write (`/internal/v1/console/op`).
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "op", content = "args", rename_all = "snake_case")]
pub enum ConsoleOp {
    AuditAppend(AuditEntry),
    SessionPut(SessionRecord),
    SessionDelete(String),
    SessionDeleteForUser(String),
    SessionPrune(usize),
    TokenInsert(ApiTokenRecord),
    TokenTouch {
        id: u64,
        at: DateTime<Utc>,
    },
    TokenRevoke {
        id: u64,
        at: DateTime<Utc>,
    },
    ApprovalInsert(ApprovalRequest),
    ApprovalTransition {
        id: u64,
        expected: ApprovalStatus,
        updated: ApprovalRequest,
    },
}

/// Result of a [`ConsoleOp`].
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "kind", content = "value", rename_all = "snake_case")]
pub enum ConsoleReply {
    Done,
    Count(u64),
    Token(ApiTokenRecord),
    Approval(ApprovalRequest),
}

fn backend_err(e: Error) -> LeaderOpError {
    LeaderOpError::Core(match e {
        Error::Backend(m) => Error::Backend(format!("{BACKEND_ERROR_PREFIX}{m}")),
        other => other,
    })
}

/// Apply `op` as the leader of `term`: under the target lock, refuse unless `leader` is still
/// active and on `term`, then run it on the backend.
pub(crate) async fn apply_console_as_leader(
    target: &ConsoleWriteTarget,
    leader: &LeaderMemoryState,
    term: u64,
    op: ConsoleOp,
) -> std::result::Result<ConsoleReply, LeaderOpError> {
    let _serialised = target.lock.lock().await;
    if !leader.is_active().await {
        leader.mark_stepped_down();
        return Err(LeaderOpError::NotLeader);
    }
    if leader.leader_term() != term {
        return Err(LeaderOpError::StaleTerm {
            observed: term,
            expected: leader.leader_term(),
        });
    }
    let b = &target.backends;
    let reply = match op {
        ConsoleOp::AuditAppend(e) => {
            ConsoleReply::Count(b.audit.append(e).await.map_err(backend_err)?)
        }
        ConsoleOp::SessionPut(r) => {
            b.session.put(r).await.map_err(backend_err)?;
            ConsoleReply::Done
        }
        ConsoleOp::SessionDelete(h) => {
            b.session.delete(&h).await.map_err(backend_err)?;
            ConsoleReply::Done
        }
        ConsoleOp::SessionDeleteForUser(u) => {
            b.session.delete_for_user(&u).await.map_err(backend_err)?;
            ConsoleReply::Done
        }
        ConsoleOp::SessionPrune(n) => {
            ConsoleReply::Count(b.session.prune_expired(n).await.map_err(backend_err)?)
        }
        ConsoleOp::TokenInsert(r) => {
            ConsoleReply::Token(b.api_token.insert(r).await.map_err(backend_err)?)
        }
        ConsoleOp::TokenTouch { id, at } => {
            b.api_token
                .touch_last_used(id, at)
                .await
                .map_err(backend_err)?;
            ConsoleReply::Done
        }
        ConsoleOp::TokenRevoke { id, at } => {
            ConsoleReply::Token(b.api_token.revoke(id, at).await.map_err(backend_err)?)
        }
        ConsoleOp::ApprovalInsert(r) => {
            ConsoleReply::Approval(b.approval.insert(r).await.map_err(backend_err)?)
        }
        ConsoleOp::ApprovalTransition {
            id,
            expected,
            updated,
        } => ConsoleReply::Approval(
            b.approval
                .transition(id, expected, updated)
                .await
                .map_err(backend_err)?,
        ),
    };
    Ok(reply)
}

/// Route `op` to the leader (locally when this pod leads).
async fn route(node: &K8sCoordNode, op: ConsoleOp) -> Result<ConsoleReply> {
    let res = node
        .route_op(
            |st| {
                let node = node.clone();
                let op = op.clone();
                async move {
                    let Some(target) = node.console_target().await else {
                        return Err(LeaderOpError::Core(Error::Backend(format!(
                            "{BACKEND_ERROR_PREFIX}this pod has no routed console stores"
                        ))));
                    };
                    let term = st.leader_term();
                    apply_console_as_leader(&target, &st, term, op).await
                }
            },
            |rpc, addr, term| {
                let op = op.clone();
                async move {
                    rpc.post_json::<ConsoleOp, ConsoleReply>(
                        &addr,
                        "/internal/v1/console/op",
                        term,
                        &op,
                    )
                    .await
                }
            },
        )
        .await;
    match res {
        // Routing could not reach a leader: the write was not applied anywhere.
        Err(Error::Backend(m)) if !m.starts_with(BACKEND_ERROR_PREFIX) => Err(Error::Busy),
        Err(Error::Backend(m)) => Err(Error::Backend(
            m.trim_start_matches(BACKEND_ERROR_PREFIX).to_string(),
        )),
        other => other,
    }
}

fn unexpected(r: ConsoleReply) -> Error {
    Error::Backend(format!("unexpected console reply {r:?}"))
}

/// The four leader-routed console stores of one pod.
#[derive(Clone)]
pub struct RoutedConsoleStores {
    pub audit: Arc<LeaderRoutedAuditStore>,
    pub session: Arc<LeaderRoutedSessionStore>,
    pub api_token: Arc<LeaderRoutedApiTokenStore>,
    pub approval: Arc<LeaderRoutedApprovalStore>,
}

impl RoutedConsoleStores {
    pub(crate) fn new(node: K8sCoordNode, b: ConsoleBackends) -> Self {
        Self {
            audit: Arc::new(LeaderRoutedAuditStore {
                node: node.clone(),
                backend: b.audit,
            }),
            session: Arc::new(LeaderRoutedSessionStore {
                node: node.clone(),
                backend: b.session,
            }),
            api_token: Arc::new(LeaderRoutedApiTokenStore {
                node: node.clone(),
                backend: b.api_token,
            }),
            approval: Arc::new(LeaderRoutedApprovalStore {
                node,
                backend: b.approval,
            }),
        }
    }
}

/// [`AuditStore`]: local reads, appends applied by the leader.
pub struct LeaderRoutedAuditStore {
    node: K8sCoordNode,
    backend: Arc<dyn AuditStore>,
}

#[async_trait]
impl AuditStore for LeaderRoutedAuditStore {
    async fn append(&self, entry: AuditEntry) -> Result<u64> {
        match route(&self.node, ConsoleOp::AuditAppend(entry)).await? {
            ConsoleReply::Count(id) => Ok(id),
            r => Err(unexpected(r)),
        }
    }
    async fn list(&self, limit: usize) -> Result<Vec<AuditEntry>> {
        self.backend.list(limit).await
    }
    async fn count(&self) -> Result<u64> {
        self.backend.count().await
    }
}

/// [`SessionStore`]: local reads, writes applied by the leader.
pub struct LeaderRoutedSessionStore {
    node: K8sCoordNode,
    backend: Arc<dyn SessionStore>,
}

#[async_trait]
impl SessionStore for LeaderRoutedSessionStore {
    async fn put(&self, record: SessionRecord) -> Result<()> {
        route(&self.node, ConsoleOp::SessionPut(record))
            .await
            .map(|_| ())
    }
    async fn get(&self, token_hash: &str) -> Result<Option<SessionRecord>> {
        self.backend.get(token_hash).await
    }
    async fn delete(&self, token_hash: &str) -> Result<()> {
        route(&self.node, ConsoleOp::SessionDelete(token_hash.into()))
            .await
            .map(|_| ())
    }
    async fn delete_for_user(&self, username: &str) -> Result<()> {
        route(&self.node, ConsoleOp::SessionDeleteForUser(username.into()))
            .await
            .map(|_| ())
    }
    async fn prune_expired(&self, batch_limit: usize) -> Result<u64> {
        match route(&self.node, ConsoleOp::SessionPrune(batch_limit)).await? {
            ConsoleReply::Count(n) => Ok(n),
            r => Err(unexpected(r)),
        }
    }
}

/// [`ApiTokenStore`]: local reads, writes applied by the leader.
pub struct LeaderRoutedApiTokenStore {
    node: K8sCoordNode,
    backend: Arc<dyn ApiTokenStore>,
}

#[async_trait]
impl ApiTokenStore for LeaderRoutedApiTokenStore {
    async fn insert(&self, record: ApiTokenRecord) -> Result<ApiTokenRecord> {
        match route(&self.node, ConsoleOp::TokenInsert(record)).await? {
            ConsoleReply::Token(r) => Ok(r),
            r => Err(unexpected(r)),
        }
    }
    async fn list(&self) -> Result<Vec<ApiTokenRecord>> {
        self.backend.list().await
    }
    async fn get_by_id(&self, id: u64) -> Result<Option<ApiTokenRecord>> {
        self.backend.get_by_id(id).await
    }
    async fn get_by_hash(&self, token_hash: &str) -> Result<Option<ApiTokenRecord>> {
        self.backend.get_by_hash(token_hash).await
    }
    async fn touch_last_used(&self, id: u64, used_at: DateTime<Utc>) -> Result<()> {
        route(&self.node, ConsoleOp::TokenTouch { id, at: used_at })
            .await
            .map(|_| ())
    }
    async fn revoke(&self, id: u64, revoked_at: DateTime<Utc>) -> Result<ApiTokenRecord> {
        match route(&self.node, ConsoleOp::TokenRevoke { id, at: revoked_at }).await? {
            ConsoleReply::Token(r) => Ok(r),
            r => Err(unexpected(r)),
        }
    }
}

/// [`ApprovalStore`]: local reads, inserts and transitions applied by the leader.
pub struct LeaderRoutedApprovalStore {
    node: K8sCoordNode,
    backend: Arc<dyn ApprovalStore>,
}

#[async_trait]
impl ApprovalStore for LeaderRoutedApprovalStore {
    async fn list(&self) -> Result<Vec<ApprovalRequest>> {
        self.backend.list().await
    }
    async fn list_page(&self, before: Option<u64>, limit: usize) -> Result<Vec<ApprovalRequest>> {
        self.backend.list_page(before, limit).await
    }
    async fn get(&self, id: u64) -> Result<Option<ApprovalRequest>> {
        self.backend.get(id).await
    }
    async fn pending_count(&self) -> Result<usize> {
        self.backend.pending_count().await
    }
    async fn insert(&self, req: ApprovalRequest) -> Result<ApprovalRequest> {
        match route(&self.node, ConsoleOp::ApprovalInsert(req)).await? {
            ConsoleReply::Approval(r) => Ok(r),
            r => Err(unexpected(r)),
        }
    }
    async fn transition(
        &self,
        id: u64,
        expected: ApprovalStatus,
        updated: ApprovalRequest,
    ) -> Result<ApprovalRequest> {
        match route(
            &self.node,
            ConsoleOp::ApprovalTransition {
                id,
                expected,
                updated,
            },
        )
        .await?
        {
            ConsoleReply::Approval(r) => Ok(r),
            r => Err(unexpected(r)),
        }
    }
}
