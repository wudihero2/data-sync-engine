//! Authenticated, term-fenced internal pod-to-pod HTTP JSON RPC server and client.
//!
//! Security model:
//! - Every `/internal/v1/*` request requires `Authorization: Bearer <secret>` resolved via
//!   [`dse_core::traits::SecretProvider`] (for example [`crate::K8sSecretProvider`]), never logged,
//!   and verified in constant time via [`SharedSecret::constant_time_eq`].
//! - Every coordination request and every leader response carries the Kubernetes `Lease`
//!   transition number (`leaseTransitions`) in [`HEADER_LEADER_TERM`] (`x-dse-leader-term`):
//!   - Leaders reject requests carrying a lower term (`409 stale_term`) and step down if a caller
//!     presents a higher term (`503 not_leader`).
//!   - Followers drop any reply whose `x-dse-leader-term` header is missing or lower than the
//!     expected term.
//! - Operators should bind the listener to the pod's specific IP (not a wildcard address) and
//!   apply a Kubernetes `NetworkPolicy` limiting ingress on this port to `dse` pods only.

use crate::config_route::{ConfigTargetSlot, apply_put_as_leader};
use crate::console_route::{ConsoleOp, ConsoleTargetSlot, apply_console_as_leader};
use crate::leader_state::{LeaderMemoryState, LeaderOpError};
use crate::secret::SharedSecret;
use axum::Json;
use axum::Router;
use axum::extract::{Query, State};
use axum::http::{HeaderMap, HeaderName, HeaderValue, StatusCode, header};
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use chrono::{DateTime, Utc};
use dse_core::traits::{
    Lease, LeaseInfo, LeasedSplit, WorkItemInfo, WorkItemState, WorkerInfo, WorkerRecord,
};
use dse_core::{Error, FencingToken, Split};
use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};
use std::fmt;
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::RwLock;

/// HTTP header carrying the Kubernetes `Lease` transition number (`leaseTransitions`) on every
/// internal RPC request and leader response.
pub const HEADER_LEADER_TERM: &str = "x-dse-leader-term";

// ---------------------------------------------------------------------------
// Wire DTOs
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct WireLease {
    pub key: String,
    pub owner: String,
    pub token: FencingToken,
}

impl From<Lease> for WireLease {
    fn from(l: Lease) -> Self {
        Self {
            key: l.key,
            owner: l.owner,
            token: l.token,
        }
    }
}

impl From<WireLease> for Lease {
    fn from(l: WireLease) -> Self {
        Self {
            key: l.key,
            owner: l.owner,
            token: l.token,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct WireLeasedSplit {
    pub split: Split,
    pub lease: WireLease,
}

impl From<LeasedSplit> for WireLeasedSplit {
    fn from(s: LeasedSplit) -> Self {
        Self {
            split: s.split,
            lease: s.lease.into(),
        }
    }
}

impl From<WireLeasedSplit> for LeasedSplit {
    fn from(s: WireLeasedSplit) -> Self {
        Self {
            split: s.split,
            lease: s.lease.into(),
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct WireWorkerRecord {
    pub info: WorkerInfo,
    pub started_at: DateTime<Utc>,
    pub heartbeat_at: DateTime<Utc>,
    pub expires_at: DateTime<Utc>,
}

impl From<WorkerRecord> for WireWorkerRecord {
    fn from(r: WorkerRecord) -> Self {
        Self {
            info: r.info,
            started_at: r.started_at,
            heartbeat_at: r.heartbeat_at,
            expires_at: r.expires_at,
        }
    }
}

impl From<WireWorkerRecord> for WorkerRecord {
    fn from(r: WireWorkerRecord) -> Self {
        Self {
            info: r.info,
            started_at: r.started_at,
            heartbeat_at: r.heartbeat_at,
            expires_at: r.expires_at,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct WireWorkItemInfo {
    pub split: Split,
    pub state: WorkItemState,
    pub owner: Option<String>,
    pub token: Option<FencingToken>,
    pub expires_at: Option<DateTime<Utc>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub failure_reason: Option<String>,
}

impl From<WorkItemInfo> for WireWorkItemInfo {
    fn from(w: WorkItemInfo) -> Self {
        Self {
            split: w.split,
            state: w.state,
            owner: w.owner,
            token: w.token,
            expires_at: w.expires_at,
            failure_reason: w.failure_reason,
        }
    }
}

impl From<WireWorkItemInfo> for WorkItemInfo {
    fn from(w: WireWorkItemInfo) -> Self {
        Self {
            split: w.split,
            state: w.state,
            owner: w.owner,
            token: w.token,
            expires_at: w.expires_at,
            failure_reason: w.failure_reason,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct WireLeaseInfo {
    pub key: String,
    pub owner: String,
    pub token: FencingToken,
    pub expires_at: DateTime<Utc>,
    pub active: bool,
}

impl From<LeaseInfo> for WireLeaseInfo {
    fn from(l: LeaseInfo) -> Self {
        Self {
            key: l.key,
            owner: l.owner,
            token: l.token,
            expires_at: l.expires_at,
            active: l.active,
        }
    }
}

impl From<WireLeaseInfo> for LeaseInfo {
    fn from(l: WireLeaseInfo) -> Self {
        Self {
            key: l.key,
            owner: l.owner,
            token: l.token,
            expires_at: l.expires_at,
            active: l.active,
        }
    }
}

#[derive(Debug, Serialize, Deserialize)]
struct RpcErrorBody {
    code: String,
    message: String,
}

#[derive(Debug, Serialize, Deserialize)]
pub struct HealthResponse {
    pub pod_id: String,
    pub is_leader: bool,
    pub term: Option<u64>,
    pub leader_token: Option<FencingToken>,
    pub token_offset: Option<FencingToken>,
}

#[derive(Debug, Serialize, Deserialize)]
pub struct LeaseAcquireReq {
    pub key: String,
    pub owner: String,
    pub ttl_ms: u64,
}

#[derive(Debug, Serialize, Deserialize)]
pub struct LeaseRenewReq {
    pub lease: WireLease,
    pub ttl_ms: u64,
}

#[derive(Debug, Serialize, Deserialize)]
pub struct LeaseOnlyReq {
    pub lease: WireLease,
}

#[derive(Debug, Serialize, Deserialize)]
pub struct WorkEnqueueReq {
    pub split: Split,
}

/// A worker reports a work item it holds under a lease granted by an older leader.
#[derive(Debug, Serialize, Deserialize)]
pub struct WorkResubmitReq {
    pub split: Split,
    pub lease: WireLease,
    pub ttl_ms: u64,
}

#[derive(Debug, Serialize, Deserialize)]
pub struct WorkLeaseReq {
    pub worker: String,
    pub n: usize,
    pub ttl_ms: u64,
}

#[derive(Debug, Serialize, Deserialize)]
pub struct WorkFailReq {
    pub lease: WireLease,
    pub retryable: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reason: Option<String>,
}

#[derive(Debug, Serialize, Deserialize)]
pub struct WorkRerunReq {
    pub split_id: u64,
}

#[derive(Debug, Serialize, Deserialize)]
pub struct WorkItemStateReq {
    pub split_id: u64,
}

#[derive(Debug, Serialize, Deserialize)]
pub struct WorkItemStateResp {
    pub state: Option<WorkItemState>,
}

#[derive(Debug, Serialize, Deserialize)]
pub struct WorkCancelPendingReq {
    pub split_id: u64,
    pub reason: String,
}

#[derive(Debug, Serialize, Deserialize)]
pub struct WorkCancelPendingResp {
    pub cancelled: bool,
}

#[derive(Debug, Serialize, Deserialize)]
pub struct TriggerClaimReq {
    pub schedule: String,
    pub fire_at: DateTime<Utc>,
}

#[derive(Debug, Serialize, Deserialize)]
pub struct TriggerClaimResp {
    pub claimed: bool,
}

#[derive(Debug, Serialize, Deserialize)]
pub struct LimitAcquireReq {
    pub scope: String,
    pub owner: String,
    pub limit: usize,
    pub ttl_ms: u64,
}

#[derive(Debug, Serialize, Deserialize)]
pub struct WorkerRegisterReq {
    pub info: WorkerInfo,
    pub ttl_ms: u64,
}

#[derive(Debug, Serialize, Deserialize)]
pub struct WorkerHeartbeatReq {
    pub worker_id: String,
    pub ttl_ms: u64,
}

#[derive(Debug, Serialize, Deserialize)]
pub struct WorkerDeregisterReq {
    pub worker_id: String,
}

#[derive(Debug, Deserialize)]
struct LimitQuery {
    #[serde(default)]
    limit: usize,
}

#[derive(Debug, Deserialize)]
struct WorkQuery {
    #[serde(default)]
    limit: usize,
    /// Only pending and leased items. Older leaders ignore it and return everything.
    #[serde(default)]
    active: bool,
}

// ---------------------------------------------------------------------------
// Server router
// ---------------------------------------------------------------------------

/// Follower -> leader `ConfigStore::put` (`/internal/v1/config/put`).
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ConfigPutReq {
    pub key: String,
    #[serde(default)]
    pub expected: Option<u64>,
    pub value: serde_json::Value,
}

/// Wire form of [`dse_core::traits::ConfigEntry`].
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct WireConfigEntry {
    pub version: u64,
    pub value: serde_json::Value,
}

#[derive(Clone)]
pub struct RpcServerState {
    pub pod_id: String,
    pub shared_secret: SharedSecret,
    pub leader_state: Arc<RwLock<Option<Arc<LeaderMemoryState>>>>,
    /// Backend the leader applies routed `ConfigStore` writes to (set by
    /// [`crate::K8sCoordNode::leader_routed_config_store`]).
    pub config_target: ConfigTargetSlot,
    /// Backends the leader applies routed console writes to (set by
    /// [`crate::K8sCoordNode::leader_routed_console_stores`]).
    pub console_target: ConsoleTargetSlot,
}

impl RpcServerState {
    fn verify_bearer(&self, headers: &HeaderMap) -> std::result::Result<(), Response> {
        let auth = headers
            .get(header::AUTHORIZATION)
            .and_then(|v| v.to_str().ok())
            .unwrap_or("");
        let token = auth
            .strip_prefix("Bearer ")
            .or_else(|| auth.strip_prefix("bearer "))
            .map(str::trim)
            .filter(|t| !t.is_empty());
        match token {
            Some(tok) if self.shared_secret.constant_time_eq(tok) => Ok(()),
            _ => Err(unauthorized_response()),
        }
    }

    async fn active_leader(&self) -> std::result::Result<Arc<LeaderMemoryState>, LeaderOpError> {
        let guard = self.leader_state.read().await;
        let Some(st) = guard.as_ref().cloned() else {
            return Err(LeaderOpError::NotLeader);
        };
        drop(guard);
        if !st.is_active().await {
            st.mark_stepped_down();
            return Err(LeaderOpError::NotLeader);
        }
        Ok(st)
    }

    /// Authenticate the Bearer secret, validate `x-dse-leader-term`, and return the active
    /// leader state + current Lease transition number.
    async fn authorize_leader_call(
        &self,
        headers: &HeaderMap,
    ) -> std::result::Result<(Arc<LeaderMemoryState>, u64), Response> {
        self.verify_bearer(headers)?;

        let req_term = parse_term_header(headers).ok_or_else(|| {
            (
                StatusCode::BAD_REQUEST,
                Json(RpcErrorBody {
                    code: "invalid_term".into(),
                    message: format!("missing or invalid {HEADER_LEADER_TERM} header"),
                }),
            )
                .into_response()
        })?;

        let st = match self.active_leader().await {
            Ok(s) => s,
            Err(e) => return Err(err_response(None, e)),
        };
        let current_term = st.leader_term();

        if req_term < current_term {
            return Err(with_term_header(
                (
                    StatusCode::CONFLICT,
                    Json(RpcErrorBody {
                        code: "stale_term".into(),
                        message: format!(
                            "request term {req_term} is older than active leader term {current_term}"
                        ),
                    }),
                )
                    .into_response(),
                current_term,
            ));
        }

        if req_term > current_term {
            // Caller already observed a newer Lease transition; step down immediately.
            st.mark_stepped_down();
            return Err(err_response(Some(current_term), LeaderOpError::NotLeader));
        }

        Ok((st, current_term))
    }
}

fn parse_term_header(headers: &HeaderMap) -> Option<u64> {
    headers
        .get(HEADER_LEADER_TERM)
        .and_then(|v| v.to_str().ok())
        .and_then(|s| s.trim().parse::<u64>().ok())
        .filter(|&t| t > 0)
}

fn with_term_header(mut resp: Response, term: u64) -> Response {
    if let Ok(val) = HeaderValue::from_str(&term.to_string()) {
        resp.headers_mut()
            .insert(HeaderName::from_static(HEADER_LEADER_TERM), val);
    }
    resp
}

fn unauthorized_response() -> Response {
    (
        StatusCode::UNAUTHORIZED,
        Json(RpcErrorBody {
            code: "unauthorized".into(),
            message: "missing or invalid internal RPC bearer token".into(),
        }),
    )
        .into_response()
}

fn err_response(term: Option<u64>, err: LeaderOpError) -> Response {
    let resp = match err {
        LeaderOpError::Unauthorized => unauthorized_response(),
        LeaderOpError::NotLeader => (
            StatusCode::SERVICE_UNAVAILABLE,
            Json(RpcErrorBody {
                code: "not_leader".into(),
                message: "this pod is not the active leader".into(),
            }),
        )
            .into_response(),
        LeaderOpError::StaleTerm { observed, expected } => (
            StatusCode::CONFLICT,
            Json(RpcErrorBody {
                code: "stale_term".into(),
                message: format!("stale leader term: observed {observed}, expected >= {expected}"),
            }),
        )
            .into_response(),
        LeaderOpError::Core(e) => {
            let (status, code, message) = match e {
                Error::InvalidInput(m) => (StatusCode::BAD_REQUEST, "invalid_input", m),
                Error::NotFound => (StatusCode::NOT_FOUND, "not_found", "not found".into()),
                Error::Conflict => (StatusCode::CONFLICT, "conflict", "conflict".into()),
                Error::StaleToken => (
                    StatusCode::CONFLICT,
                    "stale_token",
                    "stale fencing token".into(),
                ),
                Error::Busy => (StatusCode::CONFLICT, "busy", "busy".into()),
                Error::Overflow => (
                    StatusCode::BAD_REQUEST,
                    "overflow",
                    "numeric overflow".into(),
                ),
                Error::Backend(m) => (StatusCode::INTERNAL_SERVER_ERROR, "backend", m),
                Error::Cancelled(m) => (StatusCode::CONFLICT, "cancelled", m),
            };
            (
                status,
                Json(RpcErrorBody {
                    code: code.into(),
                    message,
                }),
            )
                .into_response()
        }
    };
    match term {
        Some(t) => with_term_header(resp, t),
        None => resp,
    }
}

fn ok_json_term<T: Serialize>(term: u64, v: T) -> Response {
    with_term_header((StatusCode::OK, Json(v)).into_response(), term)
}

fn ok_empty_term(term: u64) -> Response {
    with_term_header(
        (StatusCode::OK, Json(serde_json::json!({"ok": true}))).into_response(),
        term,
    )
}

/// Build the internal HTTP JSON router mounted by every pod on its configured internal address.
pub fn build_internal_router(state: RpcServerState) -> Router {
    Router::new()
        .route("/internal/v1/health", get(handle_health))
        .route("/internal/v1/lease/acquire", post(handle_lease_acquire))
        .route("/internal/v1/lease/renew", post(handle_lease_renew))
        .route("/internal/v1/lease/release", post(handle_lease_release))
        .route("/internal/v1/work/enqueue", post(handle_work_enqueue))
        .route("/internal/v1/config/put", post(handle_config_put))
        .route("/internal/v1/console/op", post(handle_console_op))
        .route("/internal/v1/work/lease", post(handle_work_lease))
        .route("/internal/v1/work/renew", post(handle_work_renew))
        .route("/internal/v1/work/resubmit", post(handle_work_resubmit))
        .route("/internal/v1/work/complete", post(handle_work_complete))
        .route("/internal/v1/work/fail", post(handle_work_fail))
        .route("/internal/v1/work/rerun", post(handle_work_rerun))
        .route("/internal/v1/work/state", post(handle_work_state))
        .route(
            "/internal/v1/work/cancel-pending",
            post(handle_work_cancel_pending),
        )
        .route("/internal/v1/trigger/claim", post(handle_trigger_claim))
        .route("/internal/v1/limit/acquire", post(handle_limit_acquire))
        .route("/internal/v1/limit/renew", post(handle_limit_renew))
        .route("/internal/v1/limit/release", post(handle_limit_release))
        .route(
            "/internal/v1/workers/register",
            post(handle_worker_register),
        )
        .route(
            "/internal/v1/workers/heartbeat",
            post(handle_worker_heartbeat),
        )
        .route(
            "/internal/v1/workers/deregister",
            post(handle_worker_deregister),
        )
        .route("/internal/v1/workers", get(handle_worker_list))
        .route("/internal/v1/inspect/work", get(handle_inspect_work))
        .route("/internal/v1/inspect/leases", get(handle_inspect_leases))
        .route(
            "/internal/v1/inspect/checkpoints",
            get(handle_inspect_checkpoints),
        )
        .with_state(state)
}

async fn handle_health(State(state): State<RpcServerState>, headers: HeaderMap) -> Response {
    if let Err(resp) = state.verify_bearer(&headers) {
        return resp;
    }
    match state.active_leader().await {
        Ok(st) => {
            let term = st.leader_term();
            ok_json_term(
                term,
                HealthResponse {
                    pod_id: state.pod_id,
                    is_leader: true,
                    term: Some(term),
                    leader_token: Some(st.leader_lease().token),
                    token_offset: Some(st.token_offset()),
                },
            )
        }
        Err(_) => (
            StatusCode::OK,
            Json(HealthResponse {
                pod_id: state.pod_id,
                is_leader: false,
                term: None,
                leader_token: None,
                token_offset: None,
            }),
        )
            .into_response(),
    }
}

async fn handle_lease_acquire(
    State(state): State<RpcServerState>,
    headers: HeaderMap,
    Json(req): Json<LeaseAcquireReq>,
) -> Response {
    let (st, term) = match state.authorize_leader_call(&headers).await {
        Ok(v) => v,
        Err(resp) => return resp,
    };
    match st
        .lease_acquire(&req.key, &req.owner, Duration::from_millis(req.ttl_ms))
        .await
    {
        Ok(v) => ok_json_term(term, v.map(WireLease::from)),
        Err(e) => err_response(Some(term), e),
    }
}

async fn handle_lease_renew(
    State(state): State<RpcServerState>,
    headers: HeaderMap,
    Json(req): Json<LeaseRenewReq>,
) -> Response {
    let (st, term) = match state.authorize_leader_call(&headers).await {
        Ok(v) => v,
        Err(resp) => return resp,
    };
    let lease: Lease = req.lease.into();
    match st
        .lease_renew(&lease, Duration::from_millis(req.ttl_ms))
        .await
    {
        Ok(()) => ok_empty_term(term),
        Err(e) => err_response(Some(term), e),
    }
}

async fn handle_lease_release(
    State(state): State<RpcServerState>,
    headers: HeaderMap,
    Json(req): Json<LeaseOnlyReq>,
) -> Response {
    let (st, term) = match state.authorize_leader_call(&headers).await {
        Ok(v) => v,
        Err(resp) => return resp,
    };
    let lease: Lease = req.lease.into();
    match st.lease_release(&lease).await {
        Ok(()) => ok_empty_term(term),
        Err(e) => err_response(Some(term), e),
    }
}

async fn handle_config_put(
    State(state): State<RpcServerState>,
    headers: HeaderMap,
    Json(req): Json<ConfigPutReq>,
) -> Response {
    // Bearer secret + term fencing: a request from a lower (deposed) term is refused here.
    let (st, term) = match state.authorize_leader_call(&headers).await {
        Ok(v) => v,
        Err(resp) => return resp,
    };
    let Some(target) = state.config_target.read().await.clone() else {
        return err_response(
            Some(term),
            LeaderOpError::Core(Error::Backend(
                "this leader does not route ConfigStore writes".into(),
            )),
        );
    };
    match apply_put_as_leader(&target, &st, term, &req.key, req.expected, req.value).await {
        Ok(e) => ok_json_term(
            term,
            WireConfigEntry {
                version: e.version,
                value: e.value,
            },
        ),
        Err(e) => err_response(Some(term), e),
    }
}

async fn handle_console_op(
    State(state): State<RpcServerState>,
    headers: HeaderMap,
    Json(op): Json<ConsoleOp>,
) -> Response {
    let (st, term) = match state.authorize_leader_call(&headers).await {
        Ok(v) => v,
        Err(resp) => return resp,
    };
    let Some(target) = state.console_target.read().await.clone() else {
        return err_response(
            Some(term),
            LeaderOpError::Core(Error::Backend(
                "console backend: this leader does not route console store writes".into(),
            )),
        );
    };
    match apply_console_as_leader(&target, &st, term, op).await {
        Ok(reply) => ok_json_term(term, reply),
        Err(e) => err_response(Some(term), e),
    }
}

async fn handle_work_enqueue(
    State(state): State<RpcServerState>,
    headers: HeaderMap,
    Json(req): Json<WorkEnqueueReq>,
) -> Response {
    let (st, term) = match state.authorize_leader_call(&headers).await {
        Ok(v) => v,
        Err(resp) => return resp,
    };
    match st.work_enqueue(req.split).await {
        Ok(()) => ok_empty_term(term),
        Err(e) => err_response(Some(term), e),
    }
}

async fn handle_work_lease(
    State(state): State<RpcServerState>,
    headers: HeaderMap,
    Json(req): Json<WorkLeaseReq>,
) -> Response {
    let (st, term) = match state.authorize_leader_call(&headers).await {
        Ok(v) => v,
        Err(resp) => return resp,
    };
    match st
        .work_lease(&req.worker, req.n, Duration::from_millis(req.ttl_ms))
        .await
    {
        Ok(items) => ok_json_term(
            term,
            items
                .into_iter()
                .map(WireLeasedSplit::from)
                .collect::<Vec<_>>(),
        ),
        Err(e) => err_response(Some(term), e),
    }
}

async fn handle_work_renew(
    State(state): State<RpcServerState>,
    headers: HeaderMap,
    Json(req): Json<LeaseRenewReq>,
) -> Response {
    let (st, term) = match state.authorize_leader_call(&headers).await {
        Ok(v) => v,
        Err(resp) => return resp,
    };
    let lease: Lease = req.lease.into();
    match st
        .work_renew(&lease, Duration::from_millis(req.ttl_ms))
        .await
    {
        Ok(()) => ok_empty_term(term),
        Err(e) => err_response(Some(term), e),
    }
}

async fn handle_work_resubmit(
    State(state): State<RpcServerState>,
    headers: HeaderMap,
    Json(req): Json<WorkResubmitReq>,
) -> Response {
    let (st, term) = match state.authorize_leader_call(&headers).await {
        Ok(v) => v,
        Err(resp) => return resp,
    };
    let lease: Lease = req.lease.into();
    match st
        .work_resubmit(req.split, &lease, Duration::from_millis(req.ttl_ms))
        .await
    {
        Ok(()) => ok_empty_term(term),
        Err(e) => err_response(Some(term), e),
    }
}

async fn handle_work_complete(
    State(state): State<RpcServerState>,
    headers: HeaderMap,
    Json(req): Json<LeaseOnlyReq>,
) -> Response {
    let (st, term) = match state.authorize_leader_call(&headers).await {
        Ok(v) => v,
        Err(resp) => return resp,
    };
    let lease: Lease = req.lease.into();
    match st.work_complete(&lease).await {
        Ok(()) => ok_empty_term(term),
        Err(e) => err_response(Some(term), e),
    }
}

async fn handle_work_fail(
    State(state): State<RpcServerState>,
    headers: HeaderMap,
    Json(req): Json<WorkFailReq>,
) -> Response {
    let (st, term) = match state.authorize_leader_call(&headers).await {
        Ok(v) => v,
        Err(resp) => return resp,
    };
    let lease: Lease = req.lease.into();
    match st
        .work_fail_with_reason(&lease, req.retryable, req.reason.as_deref())
        .await
    {
        Ok(()) => ok_empty_term(term),
        Err(e) => err_response(Some(term), e),
    }
}

async fn handle_work_rerun(
    State(state): State<RpcServerState>,
    headers: HeaderMap,
    Json(req): Json<WorkRerunReq>,
) -> Response {
    let (st, term) = match state.authorize_leader_call(&headers).await {
        Ok(v) => v,
        Err(resp) => return resp,
    };
    match st.work_rerun(req.split_id).await {
        Ok(()) => ok_empty_term(term),
        Err(e) => err_response(Some(term), e),
    }
}

async fn handle_work_state(
    State(state): State<RpcServerState>,
    headers: HeaderMap,
    Json(req): Json<WorkItemStateReq>,
) -> Response {
    let (st, term) = match state.authorize_leader_call(&headers).await {
        Ok(v) => v,
        Err(resp) => return resp,
    };
    match st.work_item_state(req.split_id).await {
        Ok(v) => ok_json_term(term, WorkItemStateResp { state: v }),
        Err(e) => err_response(Some(term), e),
    }
}

async fn handle_work_cancel_pending(
    State(state): State<RpcServerState>,
    headers: HeaderMap,
    Json(req): Json<WorkCancelPendingReq>,
) -> Response {
    let (st, term) = match state.authorize_leader_call(&headers).await {
        Ok(v) => v,
        Err(resp) => return resp,
    };
    match st.work_cancel_pending(req.split_id, &req.reason).await {
        Ok(v) => ok_json_term(term, WorkCancelPendingResp { cancelled: v }),
        Err(e) => err_response(Some(term), e),
    }
}

async fn handle_trigger_claim(
    State(state): State<RpcServerState>,
    headers: HeaderMap,
    Json(req): Json<TriggerClaimReq>,
) -> Response {
    let (st, term) = match state.authorize_leader_call(&headers).await {
        Ok(v) => v,
        Err(resp) => return resp,
    };
    match st.trigger_claim(&req.schedule, req.fire_at).await {
        Ok(claimed) => ok_json_term(term, TriggerClaimResp { claimed }),
        Err(e) => err_response(Some(term), e),
    }
}

async fn handle_limit_acquire(
    State(state): State<RpcServerState>,
    headers: HeaderMap,
    Json(req): Json<LimitAcquireReq>,
) -> Response {
    let (st, term) = match state.authorize_leader_call(&headers).await {
        Ok(v) => v,
        Err(resp) => return resp,
    };
    match st
        .limit_acquire(
            &req.scope,
            &req.owner,
            req.limit,
            Duration::from_millis(req.ttl_ms),
        )
        .await
    {
        Ok(v) => ok_json_term(term, v.map(WireLease::from)),
        Err(e) => err_response(Some(term), e),
    }
}

async fn handle_limit_renew(
    State(state): State<RpcServerState>,
    headers: HeaderMap,
    Json(req): Json<LeaseRenewReq>,
) -> Response {
    let (st, term) = match state.authorize_leader_call(&headers).await {
        Ok(v) => v,
        Err(resp) => return resp,
    };
    let lease: Lease = req.lease.into();
    match st
        .limit_renew(&lease, Duration::from_millis(req.ttl_ms))
        .await
    {
        Ok(()) => ok_empty_term(term),
        Err(e) => err_response(Some(term), e),
    }
}

async fn handle_limit_release(
    State(state): State<RpcServerState>,
    headers: HeaderMap,
    Json(req): Json<LeaseOnlyReq>,
) -> Response {
    let (st, term) = match state.authorize_leader_call(&headers).await {
        Ok(v) => v,
        Err(resp) => return resp,
    };
    let lease: Lease = req.lease.into();
    match st.limit_release(&lease).await {
        Ok(()) => ok_empty_term(term),
        Err(e) => err_response(Some(term), e),
    }
}

async fn handle_worker_register(
    State(state): State<RpcServerState>,
    headers: HeaderMap,
    Json(req): Json<WorkerRegisterReq>,
) -> Response {
    let (st, term) = match state.authorize_leader_call(&headers).await {
        Ok(v) => v,
        Err(resp) => return resp,
    };
    match st
        .worker_register(&req.info, Duration::from_millis(req.ttl_ms))
        .await
    {
        Ok(()) => ok_empty_term(term),
        Err(e) => err_response(Some(term), e),
    }
}

async fn handle_worker_heartbeat(
    State(state): State<RpcServerState>,
    headers: HeaderMap,
    Json(req): Json<WorkerHeartbeatReq>,
) -> Response {
    let (st, term) = match state.authorize_leader_call(&headers).await {
        Ok(v) => v,
        Err(resp) => return resp,
    };
    match st
        .worker_heartbeat(&req.worker_id, Duration::from_millis(req.ttl_ms))
        .await
    {
        Ok(()) => ok_empty_term(term),
        Err(e) => err_response(Some(term), e),
    }
}

async fn handle_worker_deregister(
    State(state): State<RpcServerState>,
    headers: HeaderMap,
    Json(req): Json<WorkerDeregisterReq>,
) -> Response {
    let (st, term) = match state.authorize_leader_call(&headers).await {
        Ok(v) => v,
        Err(resp) => return resp,
    };
    match st.worker_deregister(&req.worker_id).await {
        Ok(()) => ok_empty_term(term),
        Err(e) => err_response(Some(term), e),
    }
}

async fn handle_worker_list(State(state): State<RpcServerState>, headers: HeaderMap) -> Response {
    let (st, term) = match state.authorize_leader_call(&headers).await {
        Ok(v) => v,
        Err(resp) => return resp,
    };
    match st.worker_list().await {
        Ok(v) => ok_json_term(
            term,
            v.into_iter()
                .map(WireWorkerRecord::from)
                .collect::<Vec<_>>(),
        ),
        Err(e) => err_response(Some(term), e),
    }
}

async fn handle_inspect_work(
    State(state): State<RpcServerState>,
    headers: HeaderMap,
    Query(q): Query<WorkQuery>,
) -> Response {
    let (st, term) = match state.authorize_leader_call(&headers).await {
        Ok(v) => v,
        Err(resp) => return resp,
    };
    let items = if q.active {
        st.inspect_active_work_items(q.limit).await
    } else {
        st.inspect_work_items(q.limit).await
    };
    match items {
        Ok(v) => ok_json_term(
            term,
            v.into_iter()
                .map(WireWorkItemInfo::from)
                .collect::<Vec<_>>(),
        ),
        Err(e) => err_response(Some(term), e),
    }
}

async fn handle_inspect_leases(
    State(state): State<RpcServerState>,
    headers: HeaderMap,
    Query(q): Query<LimitQuery>,
) -> Response {
    let (st, term) = match state.authorize_leader_call(&headers).await {
        Ok(v) => v,
        Err(resp) => return resp,
    };
    match st.inspect_leases(q.limit).await {
        Ok(v) => ok_json_term(
            term,
            v.into_iter().map(WireLeaseInfo::from).collect::<Vec<_>>(),
        ),
        Err(e) => err_response(Some(term), e),
    }
}

async fn handle_inspect_checkpoints(
    State(state): State<RpcServerState>,
    headers: HeaderMap,
) -> Response {
    let (st, term) = match state.authorize_leader_call(&headers).await {
        Ok(v) => v,
        Err(resp) => return resp,
    };
    match st.inspect_checkpoint_tables().await {
        Ok(v) => ok_json_term(term, v),
        Err(e) => err_response(Some(term), e),
    }
}

// ---------------------------------------------------------------------------
// Follower HTTP RPC client
// ---------------------------------------------------------------------------

#[derive(Clone)]
pub struct RpcClient {
    http: reqwest::Client,
    shared_secret: SharedSecret,
}

impl fmt::Debug for RpcClient {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("RpcClient")
            .field("shared_secret", &self.shared_secret)
            .finish()
    }
}

impl RpcClient {
    pub fn new(shared_secret: SharedSecret) -> Self {
        let http = reqwest::Client::builder()
            .timeout(Duration::from_secs(10))
            .build()
            .expect("build internal RPC HTTP client");
        Self {
            http,
            shared_secret,
        }
    }

    pub async fn post_json<Req: Serialize, Resp: DeserializeOwned>(
        &self,
        base_url: &str,
        path: &str,
        expected_term: u64,
        body: &Req,
    ) -> std::result::Result<(Resp, u64), LeaderOpError> {
        let url = format!("{}{}", base_url.trim_end_matches('/'), path);
        let resp = self
            .http
            .post(&url)
            .bearer_auth(self.shared_secret.as_bearer_token())
            .header(HEADER_LEADER_TERM, expected_term.to_string())
            .json(body)
            .send()
            .await
            .map_err(|_| LeaderOpError::NotLeader)?;
        decode_response(resp, expected_term).await
    }

    pub async fn post_void<Req: Serialize>(
        &self,
        base_url: &str,
        path: &str,
        expected_term: u64,
        body: &Req,
    ) -> std::result::Result<u64, LeaderOpError> {
        let (_, term): (serde_json::Value, u64) =
            self.post_json(base_url, path, expected_term, body).await?;
        Ok(term)
    }

    pub async fn get_json<Resp: DeserializeOwned>(
        &self,
        base_url: &str,
        path: &str,
        expected_term: u64,
    ) -> std::result::Result<(Resp, u64), LeaderOpError> {
        let url = format!("{}{}", base_url.trim_end_matches('/'), path);
        let resp = self
            .http
            .get(&url)
            .bearer_auth(self.shared_secret.as_bearer_token())
            .header(HEADER_LEADER_TERM, expected_term.to_string())
            .send()
            .await
            .map_err(|_| LeaderOpError::NotLeader)?;
        decode_response(resp, expected_term).await
    }
}

async fn decode_response<Resp: DeserializeOwned>(
    resp: reqwest::Response,
    expected_term: u64,
) -> std::result::Result<(Resp, u64), LeaderOpError> {
    let status = resp.status();
    let resp_term = resp
        .headers()
        .get(HEADER_LEADER_TERM)
        .and_then(|v| v.to_str().ok())
        .and_then(|s| s.trim().parse::<u64>().ok())
        .filter(|&t| t > 0);

    if status == StatusCode::UNAUTHORIZED {
        return Err(LeaderOpError::Unauthorized);
    }

    let text = resp
        .text()
        .await
        .map_err(|e| LeaderOpError::Core(Error::Backend(format!("read RPC body: {e}"))))?;

    if status.is_success() {
        // Followers MUST drop any reply lacking a term header or carrying a lower term.
        let Some(observed) = resp_term else {
            return Err(LeaderOpError::StaleTerm {
                observed: 0,
                expected: expected_term,
            });
        };
        if observed < expected_term {
            return Err(LeaderOpError::StaleTerm {
                observed,
                expected: expected_term,
            });
        }
        let body = serde_json::from_str(&text)
            .map_err(|e| LeaderOpError::Core(Error::Backend(format!("decode RPC body: {e}"))))?;
        return Ok((body, observed));
    }

    if let Ok(err) = serde_json::from_str::<RpcErrorBody>(&text) {
        if err.code == "unauthorized" {
            return Err(LeaderOpError::Unauthorized);
        }
        if err.code == "stale_term" {
            return Err(LeaderOpError::StaleTerm {
                observed: resp_term.unwrap_or(0),
                expected: expected_term,
            });
        }
        if err.code == "not_leader" {
            return Err(LeaderOpError::NotLeader);
        }
        // Drop error replies from a lower term as stale rather than trusting an old leader.
        if let Some(observed) = resp_term
            && observed < expected_term
        {
            return Err(LeaderOpError::StaleTerm {
                observed,
                expected: expected_term,
            });
        }
        return Err(match err.code.as_str() {
            "invalid_input" | "invalid_term" => {
                LeaderOpError::Core(Error::InvalidInput(err.message))
            }
            "not_found" => LeaderOpError::Core(Error::NotFound),
            "conflict" => LeaderOpError::Core(Error::Conflict),
            "stale_token" => LeaderOpError::Core(Error::StaleToken),
            "busy" => LeaderOpError::Core(Error::Busy),
            "overflow" => LeaderOpError::Core(Error::Overflow),
            "cancelled" => LeaderOpError::Core(Error::Cancelled(err.message)),
            _ => LeaderOpError::Core(Error::Backend(err.message)),
        });
    }

    if status == StatusCode::SERVICE_UNAVAILABLE {
        return Err(LeaderOpError::NotLeader);
    }
    // Every known route answers errors with an `RpcErrorBody`; a bare 404 means the leader runs
    // an older release without this route (rolling upgrade). Callers may degrade on it.
    if status == StatusCode::NOT_FOUND {
        return Err(LeaderOpError::Core(
            dse_core::traits::unsupported_operation(&format!(
                "leader has no route for this internal RPC (HTTP 404: {text})"
            )),
        ));
    }
    Err(LeaderOpError::Core(Error::Backend(format!(
        "internal RPC HTTP {status}: {text}"
    ))))
}

#[cfg(test)]
mod tests {
    use super::*;
    use dse_core::traits::is_unsupported_operation;

    fn reply(status: u16, body: &'static str) -> reqwest::Response {
        reqwest::Response::from(
            http::Response::builder()
                .status(status)
                .header(HEADER_LEADER_TERM, "1")
                .body(body)
                .unwrap(),
        )
    }

    /// Rolling upgrade: a leader from an older release answers a route it does not know with
    /// axum's bare 404, which callers can tell apart (and degrade on); a known route's
    /// `not_found` error body stays `NotFound`.
    #[tokio::test]
    async fn bare_404_from_an_older_leader_is_an_unsupported_operation() {
        let err = decode_response::<serde_json::Value>(reply(404, ""), 1)
            .await
            .unwrap_err();
        assert!(
            matches!(err, LeaderOpError::Core(ref e) if is_unsupported_operation(e)),
            "{err:?}"
        );
        let err = decode_response::<serde_json::Value>(
            reply(404, r#"{"code":"not_found","message":"no such item"}"#),
            1,
        )
        .await
        .unwrap_err();
        assert!(
            matches!(err, LeaderOpError::Core(Error::NotFound)),
            "{err:?}"
        );
    }
}
