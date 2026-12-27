//! JSON HTTP API (`/api/v1/*`) for `dse-cli` and automation clients.
//!
//! Shares the exact same `AppState`, RBAC roles, `ConfigRepo`, `ApprovalService`, `AuditStore`,
//! `StateStore`, `WorkQueue`, and `RuntimeInspector` as the HTML console, authenticated with
//! `Authorization: Bearer <token>` backed by dedicated API tokens (`ApiTokenService` /
//! `ApiTokenStore`, completely separate from web session cookies and TTL).

use crate::approval::{
    ApprovalPreview, ApprovalRequest, ApprovalService, DangerousAction, check_replay_guard_params,
    load_checkpoint_for_guard,
};
use crate::audit::{AuditEntry, AuditStore};
use crate::auth::{PublicUser, Role};
use crate::bootstrap::TableBootstrapStatus;
use crate::meta::{
    MetaColumnEntryView, MetaRenamePreview, apply_override_pairs, build_column_views,
    validate_table_rename,
};
use crate::models::{
    CheckpointSummary, NotificationChannelConfig, ScheduleConfig, SourceConfig, SyncTableConfig,
};
use crate::tokens::{ApiTokenView, CreatedApiToken};
use crate::web::AppState;
use axum::Json;
use axum::Router;
use axum::extract::{Path, Query, State};
use axum::http::{HeaderMap, Method, StatusCode, header};
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use chrono::{DateTime, Utc};
use dse_core::meta_columns::{MetaColumnNames, MetaColumnNamesRevision};
use dse_core::traits::{LeaseInfo, WorkItemInfo, WorkerRecord};
use dse_core::{Error, SplitPayload};
use dse_jobs::JobSpec;
use dse_ops::{AlertCatalogueEntry, AlertLang, ChannelDeliveryReport, catalogue_entries};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::collections::{BTreeMap, BTreeSet};

/// Build the `/api/v1/*` sub-router mounted by [`crate::web::build_router`].
pub fn api_router() -> Router<AppState> {
    Router::new()
        .route(
            "/api/v1/sources",
            get(api_sources_list).post(api_sources_create),
        )
        .route("/api/v1/sources/{name}", get(api_sources_show))
        .route(
            "/api/v1/tables",
            get(api_tables_list)
                .post(api_tables_create)
                .put(api_tables_create),
        )
        .route("/api/v1/tables/{name}", get(api_tables_show))
        .route(
            "/api/v1/tables/{name}/checkpoint",
            get(api_tables_checkpoint_show),
        )
        .route(
            "/api/v1/tables/{name}/checkpoint/adjust",
            post(api_tables_checkpoint_adjust),
        )
        .route(
            "/api/v1/tables/{name}/identity-change",
            post(api_table_identity_change),
        )
        .route(
            "/api/v1/tables/{name}/bootstrap",
            post(api_tables_bootstrap),
        )
        .route("/api/v1/tables/{name}/pause", post(api_tables_pause))
        .route("/api/v1/tables/{name}/resume", post(api_tables_resume))
        .route(
            "/api/v1/tables/{name}/cdc-capture",
            post(api_tables_cdc_capture),
        )
        .route(
            "/api/v1/tables/{name}/tuning",
            post(api_tables_tuning).patch(api_tables_tuning),
        )
        .route(
            "/api/v1/tables/{name}/migrate-plan",
            get(api_tables_migrate_plan),
        )
        .route(
            "/api/v1/schedules",
            get(api_schedules_list).post(api_schedules_create),
        )
        .route("/api/v1/schedules/{name}/pause", post(api_schedules_pause))
        .route(
            "/api/v1/schedules/{name}/resume",
            post(api_schedules_resume),
        )
        .route(
            "/api/v1/schedules/{name}/run-now",
            post(api_schedules_run_now),
        )
        .route("/api/v1/dq", get(api_dq_list))
        .route("/api/v1/dq/{table}", get(api_dq_table))
        .route("/api/v1/sources/{name}/health", get(api_source_health))
        .route("/api/v1/jobs", get(api_jobs_list))
        .route("/api/v1/jobs/{id}/rerun", post(api_job_rerun))
        .route("/api/v1/jobs/{id}/cancel", post(api_job_cancel))
        .route("/api/v1/cluster", get(api_cluster_show))
        .route("/api/v1/replay/preview", post(api_replay_preview))
        .route("/api/v1/replay/submit", post(api_replay_submit))
        .route("/api/v1/purge/preview", post(api_purge_preview))
        .route(
            "/api/v1/approvals",
            get(api_approvals_list).post(api_approvals_submit),
        )
        .route("/api/v1/users", post(api_users_create))
        .route(
            "/api/v1/approvals/{id}/approve",
            post(api_approvals_approve),
        )
        .route("/api/v1/approvals/{id}/reject", post(api_approvals_reject))
        .route("/api/v1/audit", get(api_audit_tail))
        .route("/api/v1/config/export", get(api_config_export))
        .route("/api/v1/config/import", post(api_config_import))
        .route(
            "/api/v1/tokens",
            get(api_tokens_list).post(api_tokens_create),
        )
        .route("/api/v1/tokens/self", post(api_tokens_create_self))
        .route("/api/v1/tokens/{id}/revoke", post(api_tokens_revoke))
        .route(
            "/api/v1/meta/profile",
            get(api_meta_profile_show).post(api_meta_profile_update),
        )
        .route("/api/v1/meta/tables/{name}", get(api_meta_table_show))
        .route(
            "/api/v1/meta/tables/{name}/history",
            get(api_meta_table_history),
        )
        .route(
            "/api/v1/meta/tables/{name}/rename/preview",
            post(api_meta_table_rename_preview),
        )
        .route(
            "/api/v1/meta/tables/{name}/rename",
            post(api_meta_table_rename_submit),
        )
        .route(
            "/api/v1/tables/{name}/restore-backup",
            post(api_tables_restore_backup),
        )
        .route(
            "/api/v1/meta/tables/{name}/add-missing",
            post(api_meta_table_add_missing_submit),
        )
        .route(
            "/api/v1/notifications",
            get(api_notifications_list).post(api_notifications_upsert),
        )
        .route(
            "/api/v1/notifications/{name}/test",
            post(api_notifications_test),
        )
        .route("/api/v1/alerts/catalogue", get(api_alerts_catalogue))
        .route(
            "/api/v1/requests",
            get(api_requests_list).post(api_requests_create),
        )
        .route("/api/v1/requests/{id}", get(api_requests_show))
        .route(
            "/api/v1/requests/{id}/withdraw",
            post(api_requests_withdraw),
        )
        .route("/api/v1/requests/{id}/reject", post(api_requests_reject))
        .route(
            "/api/v1/requests/{id}/preflight",
            post(api_requests_preflight),
        )
        .route("/api/v1/requests/{id}/convert", post(api_requests_convert))
}

// ---------------------------------------------------------------------------
// API error & auth helpers
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ApiErrorBody {
    pub code: String,
    pub error: String,
}

fn api_error(status: StatusCode, code: &str, msg: impl Into<String>) -> Response {
    (
        status,
        Json(ApiErrorBody {
            code: code.to_string(),
            error: msg.into(),
        }),
    )
        .into_response()
}

fn map_core_error(err: Error) -> Response {
    match err {
        Error::InvalidInput(msg) => api_error(StatusCode::BAD_REQUEST, "bad_request", msg),
        Error::NotFound => api_error(StatusCode::NOT_FOUND, "not_found", "resource not found"),
        Error::Conflict => api_error(
            StatusCode::CONFLICT,
            "conflict",
            "optimistic version conflict",
        ),
        Error::StaleToken => api_error(StatusCode::CONFLICT, "stale_token", "stale fencing token"),
        Error::Busy => api_error(StatusCode::CONFLICT, "busy", "resource busy"),
        Error::Overflow => api_error(StatusCode::BAD_REQUEST, "overflow", "numeric overflow"),
        Error::Cancelled(msg) => api_error(StatusCode::CONFLICT, "cancelled", msg),
        Error::Backend(msg) => {
            tracing::error!(error = %msg, "backend error in API request");
            api_error(
                StatusCode::INTERNAL_SERVER_ERROR,
                "backend_error",
                redact_backend_message(&msg),
            )
        }
    }
}

/// Mask credentials in backend error text before it reaches an API client:
/// `scheme://user:pass@host` userinfo and `password=`/`secret=`/`token=` values.
pub(crate) fn redact_backend_message(msg: &str) -> String {
    let mut out = String::with_capacity(msg.len());
    for (i, word) in msg.split(' ').enumerate() {
        if i > 0 {
            out.push(' ');
        }
        out.push_str(&redact_word(word));
    }
    out
}

fn redact_word(word: &str) -> String {
    if let Some(scheme_end) = word.find("://") {
        let rest = &word[scheme_end + 3..];
        let host_end = rest.find('/').unwrap_or(rest.len());
        if let Some(at) = rest[..host_end].rfind('@') {
            return format!("{}://***@{}", &word[..scheme_end], &rest[at + 1..]);
        }
    }
    let lower = word.to_ascii_lowercase();
    for key in [
        "password", "passwd", "pwd", "secret", "token", "apikey", "api_key",
    ] {
        if let Some(pos) = lower.find(key) {
            let after = &word[pos + key.len()..];
            if let Some(sep) = after.find(['=', ':'])
                && after[..sep].chars().all(|c| c == '"' || c == '\'')
            {
                let cut = pos + key.len() + sep + 1;
                return format!("{}***", &word[..cut]);
            }
        }
    }
    word.to_string()
}

#[cfg(test)]
mod redact_tests {
    use super::redact_backend_message as r;

    #[test]
    fn masks_url_userinfo() {
        let out = r("connect mysql://root:hunter2@db.local:9030/x failed");
        assert!(!out.contains("hunter2") && !out.contains("root"));
        assert!(out.contains("db.local:9030"));
    }

    #[test]
    fn masks_key_values() {
        for s in [
            "password=hunter2",
            "PASSWORD:hunter2",
            "token=abc123",
            "api_key=zzz",
        ] {
            let out = r(&format!("bad {s} here"));
            assert!(
                !out.contains("hunter2") && !out.contains("abc123") && !out.contains("zzz"),
                "{out}"
            );
        }
        assert_eq!(r("table not found"), "table not found");
    }
}

struct ApiAuthUser {
    username: String,
    role: Role,
    /// True when the token was minted by its own owner (see [`crate::tokens::ApiTokenRecord::is_self_minted`]).
    self_minted: bool,
}

async fn require_api_auth(
    state: &AppState,
    headers: &HeaderMap,
    method: &str,
    path: &str,
) -> Result<ApiAuthUser, Response> {
    let auth_header = headers
        .get(header::AUTHORIZATION)
        .and_then(|v| v.to_str().ok())
        .unwrap_or("");
    let Some(token) = auth_header
        .strip_prefix("Bearer ")
        .or_else(|| auth_header.strip_prefix("bearer "))
        .map(str::trim)
        .filter(|t| !t.is_empty())
    else {
        return Err(api_error(
            StatusCode::UNAUTHORIZED,
            "unauthorized",
            "missing or malformed Authorization: Bearer token",
        ));
    };

    let tok = match state.tokens.authenticate(token).await {
        Ok(Some(t)) => t,
        Ok(None) => {
            return Err(api_error(
                StatusCode::UNAUTHORIZED,
                "unauthorized",
                "invalid, revoked, or expired API token",
            ));
        }
        Err(e) => return Err(map_core_error(e)),
    };

    let Ok(Some((user, _))) = state.users.get(&tok.owner_user).await else {
        return Err(api_error(
            StatusCode::UNAUTHORIZED,
            "unauthorized",
            "account not found",
        ));
    };
    if !user.enabled {
        return Err(api_error(
            StatusCode::UNAUTHORIZED,
            "unauthorized",
            "account disabled",
        ));
    }
    if !user.role.dominates(tok.role) {
        return Err(api_error(
            StatusCode::FORBIDDEN,
            "forbidden",
            "token role exceeds current account role",
        ));
    }
    state
        .tokens
        .audit_role_difference(&tok, user.role, method, path)
        .await;

    let self_minted = tok.is_self_minted();
    Ok(ApiAuthUser {
        username: tok.owner_user,
        role: tok.role,
        self_minted,
    })
}

/// Dangerous actions (submitting a request that needs two-person approval, and approving one)
/// require a token minted by its own owner. An admin who mints a token for another account holds
/// its plaintext, so without this check a single admin could submit as themselves and approve
/// through a token owned by someone else.
fn require_self_minted(auth: &ApiAuthUser) -> Result<(), Response> {
    if auth.self_minted {
        Ok(())
    } else {
        Err(api_error(
            StatusCode::FORBIDDEN,
            "delegated_token_forbidden",
            "this action needs a token minted by its owner; create one with \
             `dse token create` or on the console Tokens page",
        ))
    }
}

fn require_api_perm(allowed: bool) -> Result<(), Response> {
    if allowed {
        Ok(())
    } else {
        Err(api_error(
            StatusCode::FORBIDDEN,
            "forbidden",
            "insufficient role permissions",
        ))
    }
}

/// Like [`write_audit`] but reports failure; used before security-relevant operations.
async fn audit_strict(
    audit: &dyn AuditStore,
    auth: &ApiAuthUser,
    action: &str,
    target: &str,
    before: Option<Value>,
    after: Option<Value>,
    result: &str,
) -> std::result::Result<(), ()> {
    audit
        .append(AuditEntry {
            id: 0,
            timestamp: Utc::now(),
            actor: auth.username.clone(),
            role: auth.role,
            action: action.to_string(),
            target: target.to_string(),
            before,
            after,
            result: result.to_string(),
            emergency: false,
            reason: None,
        })
        .await
        .map(|_| ())
        .map_err(|_| ())
}

fn audit_unavailable() -> Response {
    api_error(
        StatusCode::SERVICE_UNAVAILABLE,
        "audit_unavailable",
        "audit log unavailable; the operation was refused",
    )
}

async fn write_audit(
    audit: &dyn AuditStore,
    auth: &ApiAuthUser,
    action: &str,
    target: &str,
    before: Option<Value>,
    after: Option<Value>,
    result: &str,
) {
    if let Err(e) = audit
        .append(AuditEntry {
            id: 0,
            timestamp: Utc::now(),
            actor: auth.username.clone(),
            role: auth.role,
            action: action.to_string(),
            target: target.to_string(),
            before,
            after,
            result: result.to_string(),
            emergency: false,
            reason: None,
        })
        .await
    {
        tracing::error!(%action, error = %e, "audit append failed");
    }
}

// ---------------------------------------------------------------------------
// API response/request DTOs
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ApiSource {
    pub version: u64,
    #[serde(flatten)]
    pub source: SourceConfig,
}

fn is_serial_capture(mode: &dse_core::CdcCaptureMode) -> bool {
    *mode == dse_core::CdcCaptureMode::Serial
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ApiCheckpointStatus {
    pub has_checkpoint: bool,
    pub token: u64,
    pub epoch: u32,
    pub high_watermark: u64,
    pub hole_count: usize,
    pub suspect_hole_count: usize,
    pub last_batch_id: u64,
    pub applied_batch_id: u64,
    pub lag_seconds: Option<u64>,
    pub lag_display: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub source_name: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub rewind_apply_barrier: Option<u64>,
    #[serde(default, skip_serializing_if = "is_serial_capture")]
    pub capture_mode: dse_core::CdcCaptureMode,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub hw_ts_micros: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub hw_ts_display: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub unsettled_buckets: Option<usize>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_sweep_ms: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_sweep_display: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub time_paused_reason: Option<String>,
    /// Alert code of the pause: `DSE-013` rows deleted, `DSE-014` clock step, or `unknown`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub time_paused_code: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reconciled_through_micros: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reconciled_through_display: Option<String>,
}

impl From<CheckpointSummary> for ApiCheckpointStatus {
    fn from(s: CheckpointSummary) -> Self {
        let is_time = s.capture_mode == dse_core::CdcCaptureMode::Time;
        Self {
            has_checkpoint: s.has_checkpoint,
            token: s.token,
            epoch: s.epoch,
            high_watermark: s.high_watermark,
            hole_count: s.hole_count,
            suspect_hole_count: s.suspect_hole_count,
            last_batch_id: s.last_batch_id,
            applied_batch_id: s.applied_batch_id,
            lag_seconds: s.lag_seconds,
            lag_display: s.lag_display,
            source_name: s.source_name,
            rewind_apply_barrier: s.rewind_apply_barrier,
            capture_mode: s.capture_mode,
            hw_ts_micros: s.hw_ts_micros,
            hw_ts_display: s.hw_ts_display,
            unsettled_buckets: is_time.then_some(s.unsettled_buckets),
            last_sweep_ms: s.last_sweep_ms,
            last_sweep_display: s.last_sweep_display,
            time_paused_reason: s.time_paused_reason,
            time_paused_code: s.time_paused_code,
            reconciled_through_micros: s.reconciled_through_micros,
            reconciled_through_display: s.reconciled_through_display,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ApiTable {
    pub version: u64,
    #[serde(flatten)]
    pub table: SyncTableConfig,
    pub checkpoint: ApiCheckpointStatus,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub bootstrap: Option<TableBootstrapStatus>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ApiSchedule {
    pub version: u64,
    #[serde(flatten)]
    pub schedule: ScheduleConfig,
    pub next_fires: Vec<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ApiScheduleRunResponse {
    pub schedule: String,
    pub table: String,
    pub job_kind: String,
    pub split_id: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ApiWorkItem {
    pub id: u64,
    pub job_id: u64,
    pub table: String,
    pub payload_kind: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub job_kind: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub approval_id: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub schedule_name: Option<String>,
    pub estimated_rows: Option<u64>,
    pub state: String,
    pub owner: Option<String>,
    pub token: Option<u64>,
    pub expires_at: Option<DateTime<Utc>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub failure_reason: Option<String>,
}

impl From<WorkItemInfo> for ApiWorkItem {
    fn from(w: WorkItemInfo) -> Self {
        let decoded = JobSpec::from_split(&w.split).and_then(Result::ok);
        let payload_kind = if let Some(ref spec) = decoded {
            spec.kind_name()
        } else {
            match w.split.payload {
                SplitPayload::RowId { .. } => "rowid",
                SplitPayload::Index { .. } => "index",
                SplitPayload::Serial { .. } => "serial",
                SplitPayload::Holes(_) => "holes",
                SplitPayload::Watermark { .. } => "watermark",
                SplitPayload::Null { .. } => "null",
            }
        };
        let (job_kind, approval_id, schedule_name) = match decoded {
            Some(spec) => (
                Some(spec.kind_name().to_string()),
                spec.approval_id,
                spec.schedule_name,
            ),
            None => (None, None, None),
        };
        Self {
            id: w.split.id,
            job_id: w.split.job_id,
            table: w.split.table,
            payload_kind: payload_kind.to_string(),
            job_kind,
            approval_id,
            schedule_name,
            estimated_rows: w.split.estimated_rows,
            state: w.state.as_str().to_string(),
            owner: w.owner,
            token: w.token,
            expires_at: w.expires_at,
            failure_reason: w.failure_reason,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ApiJobRerunResponse {
    pub id: u64,
    pub state: String,
}

/// Optional body of `POST /api/v1/jobs/{id}/cancel`.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct ApiJobCancelRequest {
    #[serde(default)]
    pub reason: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ApiJobCancelResponse {
    pub id: u64,
    /// Always `cancel_requested`: the job stops at its next safe point (or before it starts).
    pub state: String,
    /// Work item state when the request was recorded (`pending` or `leased`).
    pub job_state: String,
    pub kind: String,
    pub table: String,
    pub requested_by: String,
    pub requested_at: DateTime<Utc>,
    pub reason: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ApiLease {
    pub key: String,
    pub owner: String,
    pub token: u64,
    pub expires_at: DateTime<Utc>,
    pub active: bool,
}

impl From<LeaseInfo> for ApiLease {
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

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ApiJobsResponse {
    pub work_items: Vec<ApiWorkItem>,
    pub leases: Vec<ApiLease>,
    /// True when either list was cut at `limit`.
    #[serde(default)]
    pub truncated: bool,
}

/// Default and maximum number of work items (and of leases) `/api/v1/jobs` returns.
pub const JOBS_LIST_DEFAULT_LIMIT: usize = 500;
pub const JOBS_LIST_MAX_LIMIT: usize = 5000;

#[derive(Debug, Default, Deserialize)]
pub struct ApiJobsQuery {
    pub limit: Option<usize>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ApiWorker {
    pub id: String,
    pub host: String,
    pub version: String,
    pub capabilities: Vec<String>,
    pub started_at: DateTime<Utc>,
    pub heartbeat_at: DateTime<Utc>,
    pub expires_at: DateTime<Utc>,
    pub is_leader: bool,
}

impl ApiWorker {
    fn from_record(w: WorkerRecord, leader_owner: Option<&str>) -> Self {
        let is_leader = leader_owner.is_some_and(|o| o == w.info.id);
        Self {
            id: w.info.id,
            host: w.info.host,
            version: w.info.version,
            capabilities: w.info.capabilities,
            started_at: w.started_at,
            heartbeat_at: w.heartbeat_at,
            expires_at: w.expires_at,
            is_leader,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ApiClusterResponse {
    pub store_mode: String,
    pub config_version: u64,
    pub leader: Option<ApiLease>,
    pub workers: Vec<ApiWorker>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ApiReplayRequest {
    pub target_table: String,
    #[serde(default)]
    pub params: Option<Value>,
    pub reason: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ApiApprovalDecision {
    #[serde(default)]
    pub note: Option<String>,
}

#[derive(Debug, Deserialize)]
struct AuditQuery {
    #[serde(default)]
    limit: Option<usize>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ApiConfigBundle {
    #[serde(default)]
    pub config_version: u64,
    #[serde(default)]
    pub meta_profile: MetaColumnNames,
    #[serde(default)]
    pub sources: Vec<SourceConfig>,
    #[serde(default)]
    pub tables: Vec<SyncTableConfig>,
    #[serde(default)]
    pub schedules: Vec<ScheduleConfig>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ApiConfigImportRequest {
    #[serde(default)]
    pub meta_profile: Option<MetaColumnNames>,
    #[serde(default)]
    pub sources: Vec<SourceConfig>,
    #[serde(default)]
    pub tables: Vec<SyncTableConfig>,
    #[serde(default)]
    pub schedules: Vec<ScheduleConfig>,
    #[serde(default)]
    pub dry_run: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ApiConfigDiffItem {
    pub kind: String,
    pub name: String,
    /// `create`, `update`, or `unchanged`
    pub action: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub before: Option<Value>,
    pub after: Value,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ApiConfigImportResponse {
    pub dry_run: bool,
    pub applied_count: usize,
    pub config_version: u64,
    pub changes: Vec<ApiConfigDiffItem>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ApiCreateTokenRequest {
    pub name: String,
    pub role: String,
    #[serde(default)]
    pub owner_user: Option<String>,
    #[serde(default)]
    pub expires_in_days: Option<u64>,
}

/// Body of `POST /api/v1/tokens/self`: mint a token owned by the authenticating user.
/// Authenticates with username and password (never with a Bearer token, so a delegated token
/// cannot be turned into a self-minted one). `role` defaults to the user's own role.
///
/// With OIDC configured, an `id_token` from the provider (audience = dse's client ID, at most
/// 10 minutes old) can be given instead of username and password.
#[derive(Clone, Deserialize)]
pub struct ApiSelfTokenRequest {
    #[serde(default)]
    pub username: String,
    #[serde(default)]
    pub password: String,
    #[serde(default)]
    pub id_token: Option<String>,
    pub name: String,
    #[serde(default)]
    pub role: Option<String>,
    #[serde(default)]
    pub expires_in_days: Option<u64>,
}

impl std::fmt::Debug for ApiSelfTokenRequest {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ApiSelfTokenRequest")
            .field("username", &self.username)
            .field("password", &"<redacted>")
            .field("id_token", &self.id_token.as_ref().map(|_| "<redacted>"))
            .field("name", &self.name)
            .field("role", &self.role)
            .field("expires_in_days", &self.expires_in_days)
            .finish()
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ApiMetaProfileResponse {
    pub version: u64,
    pub names: MetaColumnNames,
    pub columns: Vec<MetaColumnEntryView>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ApiMetaUpdateProfileRequest {
    #[serde(default)]
    pub overrides: BTreeMap<String, String>,
    #[serde(default)]
    pub expected_version: Option<u64>,
    #[serde(default)]
    pub replace: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ApiMetaTableResponse {
    pub table: String,
    pub version: u64,
    pub source_columns: Vec<String>,
    pub names: MetaColumnNames,
    pub columns: Vec<MetaColumnEntryView>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ApiRestoreBackupRequest {
    pub reason: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ApiTableCheckpointResponse {
    pub table: String,
    pub sync_mode: String,
    pub capture_mode: dse_core::CdcCaptureMode,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub checkpoint_interval_secs: Option<u64>,
    pub effective_checkpoint_interval_secs: u64,
    pub summary: ApiCheckpointStatus,
    pub high_watermark: u64,
    pub epoch: u32,
    pub last_batch_id: u64,
    pub applied_batch_id: u64,
    pub open_holes: Value,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub coverage_ms: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub time_capture: Option<Value>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub incr_watermark: Option<Value>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub paused_reason: Option<Value>,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct ApiAdjustCheckpointRequest {
    #[serde(default)]
    pub high_watermark: Option<i64>,
    #[serde(default)]
    pub time_coverage_ms: Option<i64>,
    #[serde(default)]
    pub incr_watermark: Option<String>,
    #[serde(default)]
    pub clear_paused: bool,
    pub reason: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ApiMetaRenameRequest {
    #[serde(default)]
    pub overrides: BTreeMap<String, String>,
    pub reason: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ApiNotificationChannel {
    pub version: u64,
    #[serde(flatten)]
    pub channel: NotificationChannelConfig,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ApiSubmitApprovalRequest {
    pub action: String,
    pub target_table: String,
    #[serde(default)]
    pub params: Option<Value>,
    pub reason: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ApiCreateUserRequest {
    pub username: String,
    pub password: String,
    pub role: String,
}

// ---------------------------------------------------------------------------
// Handlers
// ---------------------------------------------------------------------------

async fn api_sources_list(State(state): State<AppState>, headers: HeaderMap) -> Response {
    let _auth = match require_api_auth(&state, &headers, "GET", "/api/v1/sources").await {
        Ok(u) => u,
        Err(resp) => return resp,
    };
    match state.config_repo.list_sources().await {
        Ok(rows) => {
            let out: Vec<ApiSource> = rows
                .into_iter()
                .map(|v| ApiSource {
                    version: v.version,
                    source: v.item,
                })
                .collect();
            (StatusCode::OK, Json(out)).into_response()
        }
        Err(e) => map_core_error(e),
    }
}

async fn api_sources_show(
    State(state): State<AppState>,
    Path(name): Path<String>,
    headers: HeaderMap,
) -> Response {
    let _auth = match require_api_auth(&state, &headers, "GET", "/api/v1/sources/{name}").await {
        Ok(u) => u,
        Err(resp) => return resp,
    };
    match state.config_repo.get_source(&name).await {
        Ok(Some(v)) => (
            StatusCode::OK,
            Json(ApiSource {
                version: v.version,
                source: v.item,
            }),
        )
            .into_response(),
        Ok(None) => api_error(
            StatusCode::NOT_FOUND,
            "not_found",
            format!("source '{name}' not found"),
        ),
        Err(e) => map_core_error(e),
    }
}

async fn build_api_table(
    state: &AppState,
    version: u64,
    table: SyncTableConfig,
    now: DateTime<Utc>,
) -> ApiTable {
    let cp = state.state_store.load(&table.name).await.ok().flatten();
    let suspect_ms = state.config_repo.hole_suspect_after_ms(&table.source).await;
    let sum = CheckpointSummary::from_checkpoint(cp.as_ref(), now, suspect_ms);
    let bootstrap = state
        .config_repo
        .get_table_bootstrap(&table.name)
        .await
        .ok()
        .flatten();
    ApiTable {
        version,
        table,
        checkpoint: sum.into(),
        bootstrap,
    }
}

async fn api_tables_list(State(state): State<AppState>, headers: HeaderMap) -> Response {
    let _auth = match require_api_auth(&state, &headers, "GET", "/api/v1/tables").await {
        Ok(u) => u,
        Err(resp) => return resp,
    };
    match state.config_repo.list_tables().await {
        Ok(rows) => {
            let now = Utc::now();
            let mut out = Vec::with_capacity(rows.len());
            for v in rows {
                out.push(build_api_table(&state, v.version, v.item, now).await);
            }
            (StatusCode::OK, Json(out)).into_response()
        }
        Err(e) => map_core_error(e),
    }
}

async fn api_tables_show(
    State(state): State<AppState>,
    Path(name): Path<String>,
    headers: HeaderMap,
) -> Response {
    let _auth = match require_api_auth(&state, &headers, "GET", "/api/v1/tables/{name}").await {
        Ok(u) => u,
        Err(resp) => return resp,
    };
    match state.config_repo.get_table(&name).await {
        Ok(Some(v)) => {
            let item = build_api_table(&state, v.version, v.item, Utc::now()).await;
            (StatusCode::OK, Json(item)).into_response()
        }
        Ok(None) => api_error(
            StatusCode::NOT_FOUND,
            "not_found",
            format!("table '{name}' not found"),
        ),
        Err(e) => map_core_error(e),
    }
}

#[derive(Debug, Deserialize)]
struct ApiIdentityChangeRequest {
    /// Identity fields to set, for example `{"uk_cols": ["A"], "cdc_table": null}`.
    changes: serde_json::Map<String, Value>,
    #[serde(default)]
    reason: String,
    /// Table version the change was prepared against; defaults to the current one.
    #[serde(default)]
    expected_version: Option<u64>,
    /// Return the diff without filing an approval.
    #[serde(default)]
    dry_run: bool,
}

#[derive(Debug, Serialize)]
struct ApiIdentityChangeResponse {
    table: String,
    version: u64,
    changes: Vec<ApiIdentityDiff>,
    submitted: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    approval: Option<ApprovalRequest>,
}

#[derive(Debug, Serialize)]
struct ApiIdentityDiff {
    field: String,
    from: Value,
    to: Value,
}

/// Fields that `identity-change` may set: identity-level (see `requires_approval`) and not
/// owned by another workflow (`name`, the metadata names of `dse meta rename`, and the capture
/// settings of `dse tables cdc-capture`, which runs the time-capture preflight first).
///
/// `accept_dst_fallback_risk` belongs to `cdc-capture` on a CDC table, but a `batch_incr` table
/// has no capture settings and uses the flag for the BatchIncr DST overlap guard
/// (`runners::check_incr_dst_overlap`), so there it is set here, like `accept_late_commit_risk`.
fn identity_change_allowed(table: &SyncTableConfig, field: &str) -> bool {
    if field == "accept_dst_fallback_risk" {
        return table.mode == "batch_incr";
    }
    crate::models::requires_approval(field)
        && !matches!(
            field,
            "name"
                | "meta_columns"
                | "meta_columns_version"
                | "cdc_capture"
                | "accept_dst_fallback_risk"
                | "accept_tied_order_risk"
        )
}

/// Preview (`dry_run`) or file a two-person approval for identity-level changes of a table.
async fn api_table_identity_change(
    State(state): State<AppState>,
    Path(name): Path<String>,
    headers: HeaderMap,
    Json(body): Json<ApiIdentityChangeRequest>,
) -> Response {
    let auth = match require_api_auth(
        &state,
        &headers,
        "POST",
        "/api/v1/tables/{name}/identity-change",
    )
    .await
    {
        Ok(u) => u,
        Err(resp) => return resp,
    };
    if let Err(resp) = require_api_perm(auth.role.can_operate()) {
        return resp;
    }
    if !body.dry_run
        && let Err(resp) = require_self_minted(&auth)
    {
        return resp;
    }
    let current = match state.config_repo.get_table(&name).await {
        Ok(Some(v)) => v,
        Ok(None) => {
            return api_error(
                StatusCode::NOT_FOUND,
                "not_found",
                format!("table '{name}' not found"),
            );
        }
        Err(e) => return map_core_error(e),
    };
    if let Some(v) = body.expected_version
        && v != current.version
    {
        return map_core_error(Error::Conflict);
    }
    if body.changes.is_empty() {
        return api_error(StatusCode::BAD_REQUEST, "invalid_input", "changes is empty");
    }
    let mut value = serde_json::to_value(&current.item).unwrap_or(Value::Null);
    for (field, new) in &body.changes {
        if !identity_change_allowed(&current.item, field)
            || value.get(field).is_none() && !new.is_null() && !is_optional_identity_field(field)
        {
            return api_error(
                StatusCode::BAD_REQUEST,
                "invalid_input",
                format!("'{field}' is not an identity field that can be changed here"),
            );
        }
        value[field] = new.clone();
    }
    let proposed: SyncTableConfig = match serde_json::from_value(value) {
        Ok(t) => t,
        Err(e) => {
            return api_error(
                StatusCode::BAD_REQUEST,
                "invalid_input",
                format!("invalid value: {e}"),
            );
        }
    };
    if let Err(e) = proposed.validate() {
        return map_core_error(e);
    }
    let fields = crate::models::identity_changes(&current.item, &proposed);
    if fields.is_empty() {
        return api_error(
            StatusCode::BAD_REQUEST,
            "invalid_input",
            "no identity field differs from the current config",
        );
    }
    let old_v = serde_json::to_value(&current.item).unwrap_or(Value::Null);
    let new_v = serde_json::to_value(&proposed).unwrap_or(Value::Null);
    let changes: Vec<ApiIdentityDiff> = fields
        .iter()
        .map(|f| ApiIdentityDiff {
            field: f.clone(),
            from: old_v.get(f).cloned().unwrap_or(Value::Null),
            to: new_v.get(f).cloned().unwrap_or(Value::Null),
        })
        .collect();
    if body.dry_run {
        return (
            StatusCode::OK,
            Json(ApiIdentityChangeResponse {
                table: name,
                version: current.version,
                changes,
                submitted: false,
                approval: None,
            }),
        )
            .into_response();
    }
    let reason = body.reason.trim();
    if reason.is_empty() {
        return api_error(
            StatusCode::BAD_REQUEST,
            "invalid_input",
            "reason is required".to_string(),
        );
    }
    match state
        .approvals
        .request_identity_change(&auth.username, auth.role, &current, proposed, reason)
        .await
    {
        Ok(req) => (
            StatusCode::CREATED,
            Json(ApiIdentityChangeResponse {
                table: name,
                version: current.version,
                changes,
                submitted: true,
                approval: Some(req),
            }),
        )
            .into_response(),
        Err(e) => map_core_error(e),
    }
}

/// Optional table fields that are absent from the serialized config when `None`.
fn is_optional_identity_field(field: &str) -> bool {
    // `number_overrides` and the false risk flags are omitted from the stored JSON.
    matches!(
        field,
        "cdc_table"
            | "seq_column"
            | "number_overrides"
            | "accept_late_commit_risk"
            | "accept_dst_fallback_risk"
    )
}

async fn api_schedules_list(State(state): State<AppState>, headers: HeaderMap) -> Response {
    let _auth = match require_api_auth(&state, &headers, "GET", "/api/v1/schedules").await {
        Ok(u) => u,
        Err(resp) => return resp,
    };
    match state.config_repo.list_schedules().await {
        Ok(rows) => {
            let now = Utc::now();
            let out: Vec<ApiSchedule> = rows
                .into_iter()
                .map(|v| {
                    let next_fires = v.item.next_five_fires(now).unwrap_or_default();
                    ApiSchedule {
                        version: v.version,
                        schedule: v.item,
                        next_fires,
                    }
                })
                .collect();
            (StatusCode::OK, Json(out)).into_response()
        }
        Err(e) => map_core_error(e),
    }
}

async fn api_schedule_set_paused(
    state: AppState,
    name: String,
    headers: HeaderMap,
    paused: bool,
) -> Response {
    let route = if paused {
        "/api/v1/schedules/{name}/pause"
    } else {
        "/api/v1/schedules/{name}/resume"
    };
    let auth = match require_api_auth(&state, &headers, "POST", route).await {
        Ok(u) => u,
        Err(resp) => return resp,
    };
    if let Err(resp) = require_api_perm(auth.role.can_operate()) {
        return resp;
    }
    let existing = match state.config_repo.get_schedule(&name).await {
        Ok(Some(v)) => v,
        Ok(None) => {
            return api_error(
                StatusCode::NOT_FOUND,
                "not_found",
                format!("schedule '{name}' not found"),
            );
        }
        Err(e) => return map_core_error(e),
    };
    let before = serde_json::to_value(&existing.item).unwrap_or(Value::Null);
    let mut updated = existing.item;
    updated.paused = paused;
    let action = if paused {
        "schedule.pause"
    } else {
        "schedule.resume"
    };
    match state
        .config_repo
        .put_schedule(updated, Some(existing.version))
        .await
    {
        Ok(saved) => {
            write_audit(
                state.audit.as_ref(),
                &auth,
                action,
                &saved.item.name,
                Some(before),
                Some(serde_json::to_value(&saved.item).unwrap_or(Value::Null)),
                "ok",
            )
            .await;
            let next_fires = saved.item.next_five_fires(Utc::now()).unwrap_or_default();
            (
                StatusCode::OK,
                Json(ApiSchedule {
                    version: saved.version,
                    schedule: saved.item,
                    next_fires,
                }),
            )
                .into_response()
        }
        Err(e) => map_core_error(e),
    }
}

async fn api_schedules_pause(
    State(state): State<AppState>,
    Path(name): Path<String>,
    headers: HeaderMap,
) -> Response {
    api_schedule_set_paused(state, name, headers, true).await
}

async fn api_schedules_resume(
    State(state): State<AppState>,
    Path(name): Path<String>,
    headers: HeaderMap,
) -> Response {
    api_schedule_set_paused(state, name, headers, false).await
}

async fn api_schedules_run_now(
    State(state): State<AppState>,
    Path(name): Path<String>,
    headers: HeaderMap,
) -> Response {
    let auth = match require_api_auth(&state, &headers, "POST", "/api/v1/schedules/{name}/run-now")
        .await
    {
        Ok(u) => u,
        Err(resp) => return resp,
    };
    if let Err(resp) = require_api_perm(auth.role.can_operate()) {
        return resp;
    }
    let existing = match state.config_repo.get_schedule(&name).await {
        Ok(Some(v)) => v,
        Ok(None) => {
            return api_error(
                StatusCode::NOT_FOUND,
                "not_found",
                format!("schedule '{name}' not found"),
            );
        }
        Err(e) => return map_core_error(e),
    };
    let split_id = state.next_manual_run_id();
    let target_table = existing
        .item
        .sync_table
        .clone()
        .unwrap_or_else(|| existing.item.name.clone());
    let spec = match existing
        .item
        .build_job_spec(&target_table, Some(Utc::now()))
    {
        Ok(s) => s,
        Err(e) => return map_core_error(e),
    };
    let split = match spec.into_split(split_id, split_id) {
        Ok(s) => s,
        Err(e) => return map_core_error(e),
    };
    match state.work_queue.enqueue(split).await {
        Ok(()) => {
            write_audit(
                state.audit.as_ref(),
                &auth,
                "schedule.run_now",
                &existing.item.name,
                None,
                Some(json!({
                    "schedule": existing.item.name,
                    "job_kind": spec.kind_name(),
                    "table": target_table,
                    "job_id": split_id,
                    "split_id": split_id
                })),
                "ok",
            )
            .await;
            (
                StatusCode::OK,
                Json(ApiScheduleRunResponse {
                    schedule: existing.item.name,
                    table: target_table,
                    job_kind: spec.kind_name().to_string(),
                    split_id,
                }),
            )
                .into_response()
        }
        Err(e) => map_core_error(e),
    }
}

#[derive(Debug, Default, Deserialize)]
struct ApiDqQuery {
    page: Option<usize>,
    per_page: Option<usize>,
}

/// Latest DQ result per check kind for one page of tables (`page` from 1, `per_page` 1..=100).
async fn api_dq_list(
    State(state): State<AppState>,
    headers: HeaderMap,
    Query(q): Query<ApiDqQuery>,
) -> Response {
    let _auth = match require_api_auth(&state, &headers, "GET", "/api/v1/dq").await {
        Ok(u) => u,
        Err(resp) => return resp,
    };
    let Some((page, per_page)) = crate::dq_view::clamp_page(q.page, q.per_page) else {
        return api_error(
            StatusCode::BAD_REQUEST,
            "invalid_page",
            format!(
                "page must be >= 1 and per_page between 1 and {}",
                crate::dq_view::DQ_PAGE_MAX
            ),
        );
    };
    match crate::dq_view::latest_page(&state, page, per_page).await {
        Ok(p) => (StatusCode::OK, Json(p)).into_response(),
        Err(e) => map_core_error(e),
    }
}

#[derive(Debug, Default, Deserialize)]
struct ApiDqTableQuery {
    limit: Option<usize>,
}

/// Recent DQ results of one table, newest first (the retained ring, at most 10).
async fn api_dq_table(
    State(state): State<AppState>,
    Path(table): Path<String>,
    headers: HeaderMap,
    Query(q): Query<ApiDqTableQuery>,
) -> Response {
    let _auth = match require_api_auth(&state, &headers, "GET", "/api/v1/dq/{table}").await {
        Ok(u) => u,
        Err(resp) => return resp,
    };
    match state.config_repo.get_table(&table).await {
        Ok(Some(_)) => {}
        Ok(None) => {
            return api_error(
                StatusCode::NOT_FOUND,
                "not_found",
                format!("table '{table}' not found"),
            );
        }
        Err(e) => return map_core_error(e),
    }
    let limit = q.limit.unwrap_or(dse_dq::DQ_RESULTS_PER_TABLE);
    match crate::dq_view::table_history(&state, &table, limit).await {
        Ok(items) => (StatusCode::OK, Json(items)).into_response(),
        Err(e) => map_core_error(e),
    }
}

/// Dictionary level and `LAST_ANALYZED` of a source's tables as last published by a worker.
async fn api_source_health(
    State(state): State<AppState>,
    Path(name): Path<String>,
    headers: HeaderMap,
) -> Response {
    let _auth =
        match require_api_auth(&state, &headers, "GET", "/api/v1/sources/{name}/health").await {
            Ok(u) => u,
            Err(resp) => return resp,
        };
    match state.config_repo.get_source(&name).await {
        Ok(Some(_)) => {}
        Ok(None) => {
            return api_error(
                StatusCode::NOT_FOUND,
                "not_found",
                format!("source '{name}' not found"),
            );
        }
        Err(e) => return map_core_error(e),
    }
    match crate::dq_view::source_health(&state, &name).await {
        Some(h) => (StatusCode::OK, Json(h)).into_response(),
        None => api_error(
            StatusCode::NOT_FOUND,
            "no_health",
            format!("no worker has published health for source '{name}' yet"),
        ),
    }
}

async fn api_jobs_list(
    State(state): State<AppState>,
    headers: HeaderMap,
    Query(q): Query<ApiJobsQuery>,
) -> Response {
    let _auth = match require_api_auth(&state, &headers, "GET", "/api/v1/jobs").await {
        Ok(u) => u,
        Err(resp) => return resp,
    };
    // Bounded: the inspector treats 0 as unlimited, so never pass it through.
    let limit = q.limit.unwrap_or(JOBS_LIST_DEFAULT_LIMIT);
    if limit == 0 || limit > JOBS_LIST_MAX_LIMIT {
        return api_error(
            StatusCode::BAD_REQUEST,
            "invalid_limit",
            format!("limit must be between 1 and {JOBS_LIST_MAX_LIMIT}"),
        );
    }
    let mut truncated = false;
    let work_items = match state.inspector.list_work_items(limit + 1).await {
        Ok(mut v) => {
            truncated |= v.len() > limit;
            v.truncate(limit);
            v.into_iter().map(ApiWorkItem::from).collect()
        }
        Err(e) => return map_core_error(e),
    };
    let leases = match state.inspector.list_leases(limit + 1).await {
        Ok(mut v) => {
            truncated |= v.len() > limit;
            v.truncate(limit);
            v.into_iter().map(ApiLease::from).collect()
        }
        Err(e) => return map_core_error(e),
    };
    (
        StatusCode::OK,
        Json(ApiJobsResponse {
            work_items,
            leases,
            truncated,
        }),
    )
        .into_response()
}

async fn api_job_rerun(
    State(state): State<AppState>,
    Path(id): Path<u64>,
    headers: HeaderMap,
) -> Response {
    let auth = match require_api_auth(&state, &headers, "POST", "/api/v1/jobs/{id}/rerun").await {
        Ok(u) => u,
        Err(resp) => return resp,
    };
    if let Err(resp) = require_api_perm(auth.role.can_operate()) {
        return resp;
    }
    // A cancel request made for the earlier run is withdrawn before the item is requeued.
    match dse_jobs::rerun_job(
        state.work_queue.as_ref(),
        state.config_repo.raw_store(),
        id,
        &auth.username,
        Utc::now(),
    )
    .await
    {
        Ok(()) => {
            write_audit(
                state.audit.as_ref(),
                &auth,
                "job.rerun",
                &id.to_string(),
                None,
                Some(json!({ "split_id": id, "new_state": "pending" })),
                "ok",
            )
            .await;
            (
                StatusCode::OK,
                Json(ApiJobRerunResponse {
                    id,
                    state: "pending".to_string(),
                }),
            )
                .into_response()
        }
        Err(e) => map_core_error(e),
    }
}

/// Record a cancel request for the queued or running job `id` (shared by the API and the
/// console). Only BatchIncr, Full, DataInit, Reconcile, DQ and Purge jobs are cancellable; the
/// job stops at its next safe point and fails as cancelled. Idempotent.
pub(crate) async fn request_job_cancel(
    state: &AppState,
    id: u64,
    requested_by: &str,
    reason: &str,
) -> dse_core::Result<ApiJobCancelResponse> {
    // One scan of the active items (queued and leased, never the finished history).
    let item = state
        .inspector
        .list_active_work_items(0)
        .await?
        .into_iter()
        .find(|w| w.split.id == id)
        .ok_or_else(|| {
            Error::InvalidInput(format!(
                "job {id} is not queued or running (finished jobs cannot be cancelled)"
            ))
        })?;
    let spec = JobSpec::from_split(&item.split)
        .ok_or_else(|| Error::InvalidInput(format!("work item {id} is not a job")))??;
    dse_jobs::ensure_cancellable(&spec)?;
    let rec = dse_jobs::request_cancel(
        state.config_repo.raw_store(),
        id,
        requested_by,
        reason,
        Utc::now(),
    )
    .await?;
    Ok(ApiJobCancelResponse {
        id,
        state: "cancel_requested".into(),
        job_state: item.state.as_str().into(),
        kind: spec.kind_name().into(),
        table: spec.table,
        requested_by: rec.requested_by,
        requested_at: rec.requested_at,
        reason: rec.reason,
    })
}

async fn api_job_cancel(
    State(state): State<AppState>,
    Path(id): Path<u64>,
    headers: HeaderMap,
    body: axum::body::Bytes,
) -> Response {
    let auth = match require_api_auth(&state, &headers, "POST", "/api/v1/jobs/{id}/cancel").await {
        Ok(u) => u,
        Err(resp) => return resp,
    };
    if let Err(resp) = require_api_perm(auth.role.can_operate()) {
        return resp;
    }
    let req: ApiJobCancelRequest = if body.iter().all(u8::is_ascii_whitespace) {
        ApiJobCancelRequest::default()
    } else {
        match serde_json::from_slice(&body) {
            Ok(r) => r,
            Err(e) => {
                return api_error(
                    StatusCode::BAD_REQUEST,
                    "bad_request",
                    format!("invalid cancel request body: {e}"),
                );
            }
        }
    };
    let reason = req.reason.unwrap_or_default();
    match request_job_cancel(&state, id, &auth.username, &reason).await {
        Ok(resp) => {
            write_audit(
                state.audit.as_ref(),
                &auth,
                "job.cancel",
                &id.to_string(),
                Some(json!({ "split_id": id, "job_state": resp.job_state })),
                Some(json!({
                    "state": "cancel_requested",
                    "kind": resp.kind,
                    "table": resp.table,
                    "reason": resp.reason,
                })),
                "ok",
            )
            .await;
            (StatusCode::ACCEPTED, Json(resp)).into_response()
        }
        Err(e) => {
            let not_found =
                matches!(&e, Error::InvalidInput(m) if m.contains("not queued or running"));
            write_audit(
                state.audit.as_ref(),
                &auth,
                "job.cancel",
                &id.to_string(),
                None,
                Some(json!({ "error": e.to_string() })),
                "refused",
            )
            .await;
            if not_found {
                return api_error(StatusCode::NOT_FOUND, "not_found", e.to_string());
            }
            map_core_error(e)
        }
    }
}

async fn api_cluster_show(State(state): State<AppState>, headers: HeaderMap) -> Response {
    let _auth = match require_api_auth(&state, &headers, "GET", "/api/v1/cluster").await {
        Ok(u) => u,
        Err(resp) => return resp,
    };
    let config_version = match state.config_repo.config_version().await {
        Ok(v) => v,
        Err(e) => return map_core_error(e),
    };
    let leader_info = match state.inspector.current_leader().await {
        Ok(l) => l,
        Err(e) => return map_core_error(e),
    };
    let leader_owner = leader_info.as_ref().map(|l| l.owner.clone());
    let worker_records = match state.inspector.list_workers().await {
        Ok(w) => w,
        Err(e) => return map_core_error(e),
    };
    let workers = worker_records
        .into_iter()
        .map(|w| ApiWorker::from_record(w, leader_owner.as_deref()))
        .collect();
    (
        StatusCode::OK,
        Json(ApiClusterResponse {
            store_mode: state.store_mode.as_str().to_string(),
            config_version,
            leader: leader_info.map(ApiLease::from),
            workers,
        }),
    )
        .into_response()
}

async fn api_replay_preview(
    State(state): State<AppState>,
    headers: HeaderMap,
    Json(body): Json<ApiReplayRequest>,
) -> Response {
    let auth = match require_api_auth(&state, &headers, "POST", "/api/v1/replay/preview").await {
        Ok(u) => u,
        Err(resp) => return resp,
    };
    if let Err(resp) = require_api_perm(auth.role.can_operate()) {
        return resp;
    }
    let target = body.target_table.trim();
    let table_cfg = state
        .config_repo
        .get_table(target)
        .await
        .ok()
        .flatten()
        .map(|v| v.item);
    let cp = match load_checkpoint_for_guard(state.state_store.as_ref(), target).await {
        Ok(cp) => cp,
        Err(e) => return map_core_error(e),
    };
    let suspect_ms = state
        .config_repo
        .hole_suspect_after_ms_of(table_cfg.as_ref())
        .await;
    let cp_sum = CheckpointSummary::from_checkpoint(cp.as_ref(), Utc::now(), suspect_ms);
    let params = body.params.unwrap_or_else(|| json!({}));
    if let Err(e) = check_replay_guard_params(
        state.config_repo.raw_store(),
        target,
        &params,
        cp_sum.has_checkpoint.then_some(cp_sum.epoch),
    )
    .await
    {
        return map_core_error(e);
    }
    let range = crate::replay_estimate::estimate_range(
        &params,
        cp_sum.has_checkpoint.then_some(cp_sum.high_watermark),
        cp_sum.has_checkpoint.then_some(cp_sum.last_batch_id),
    );
    match ApprovalService::build_preview(
        DangerousAction::Replay,
        target,
        params,
        &body.reason,
        table_cfg.as_ref(),
        Some(&cp_sum),
    ) {
        Ok(mut preview) => {
            if let (Some((estimator, log_db)), Some((basis, from, to)), Some(cfg), true) = (
                &state.replay_estimator,
                range,
                table_cfg.as_ref(),
                cp_sum.has_checkpoint,
            ) {
                let req = crate::replay_estimate::ReplayEstimateRequest {
                    log_db: log_db.clone(),
                    log_table: cfg.name.clone(),
                    meta: cfg.meta_columns.clone(),
                    epoch: cp_sum.epoch,
                    basis,
                    from,
                    to,
                    cap: crate::replay_estimate::DEFAULT_ESTIMATE_CAP,
                };
                // An estimate failure leaves the preview usable without one.
                match estimator.count(&req).await {
                    Ok(rows) => {
                        preview.replay_estimate = Some(crate::replay_estimate::ReplayEstimate {
                            rows,
                            capped: rows >= req.cap,
                            basis,
                            from,
                            to,
                            epoch: req.epoch,
                        });
                    }
                    Err(e) => tracing::warn!(table = %target, error = %e,
                        "replay preview: row estimate failed"),
                }
            }
            (StatusCode::OK, Json::<ApprovalPreview>(preview)).into_response()
        }
        Err(e) => map_core_error(e),
    }
}

async fn api_purge_preview(
    State(state): State<AppState>,
    headers: HeaderMap,
    Json(body): Json<ApiReplayRequest>,
) -> Response {
    let auth = match require_api_auth(&state, &headers, "POST", "/api/v1/purge/preview").await {
        Ok(u) => u,
        Err(resp) => return resp,
    };
    if let Err(resp) = require_api_perm(auth.role.can_operate()) {
        return resp;
    }
    let target = body.target_table.trim();
    let table_cfg = state
        .config_repo
        .get_table(target)
        .await
        .ok()
        .flatten()
        .map(|v| v.item);
    let cp = match load_checkpoint_for_guard(state.state_store.as_ref(), target).await {
        Ok(cp) => cp,
        Err(e) => return map_core_error(e),
    };
    let suspect_ms = state
        .config_repo
        .hole_suspect_after_ms_of(table_cfg.as_ref())
        .await;
    let cp_sum = CheckpointSummary::from_checkpoint(cp.as_ref(), Utc::now(), suspect_ms);
    let params = body.params.unwrap_or_else(|| json!({}));
    match ApprovalService::build_preview(
        DangerousAction::Purge,
        target,
        params,
        &body.reason,
        table_cfg.as_ref(),
        Some(&cp_sum),
    ) {
        Ok(preview) => match state.approvals.with_computed_purge_preview(preview).await {
            Ok(preview) => (StatusCode::OK, Json::<ApprovalPreview>(preview)).into_response(),
            Err(e) => map_core_error(e),
        },
        Err(e) => map_core_error(e),
    }
}

async fn api_replay_submit(
    State(state): State<AppState>,
    headers: HeaderMap,
    Json(body): Json<ApiReplayRequest>,
) -> Response {
    let auth = match require_api_auth(&state, &headers, "POST", "/api/v1/replay/submit").await {
        Ok(u) => u,
        Err(resp) => return resp,
    };
    if let Err(resp) = require_api_perm(auth.role.can_operate()) {
        return resp;
    }
    if let Err(resp) = require_self_minted(&auth) {
        return resp;
    }
    // The purge guard is checked by ApprovalService::request (with the table's epoch).
    let params = body.params.unwrap_or_else(|| json!({}));
    match state
        .approvals
        .request(
            &auth.username,
            auth.role,
            DangerousAction::Replay,
            &body.target_table,
            params,
            &body.reason,
        )
        .await
    {
        Ok(req) => (StatusCode::CREATED, Json::<ApprovalRequest>(req)).into_response(),
        Err(e) => map_core_error(e),
    }
}
/// Default page size of `GET /api/v1/approvals`.
pub const APPROVALS_LIST_DEFAULT_LIMIT: usize = 100;
/// Largest page size accepted by `GET /api/v1/approvals`.
pub const APPROVALS_LIST_MAX_LIMIT: usize = 1000;
/// Response header carrying the cursor for the next (older) page of approvals.
pub const NEXT_BEFORE_HEADER: &str = "x-dse-next-before";

#[derive(Debug, Deserialize)]
struct ApiApprovalsQuery {
    #[serde(default)]
    limit: Option<usize>,
    #[serde(default)]
    before: Option<u64>,
}

/// Newest-first page of approval requests. The body stays a JSON array; when older requests
/// exist the `x-dse-next-before` header holds the `before` value for the next page.
async fn api_approvals_list(
    State(state): State<AppState>,
    Query(q): Query<ApiApprovalsQuery>,
    headers: HeaderMap,
) -> Response {
    let _auth = match require_api_auth(&state, &headers, "GET", "/api/v1/approvals").await {
        Ok(u) => u,
        Err(resp) => return resp,
    };
    let limit = q.limit.unwrap_or(APPROVALS_LIST_DEFAULT_LIMIT);
    if limit == 0 || limit > APPROVALS_LIST_MAX_LIMIT {
        return api_error(
            StatusCode::BAD_REQUEST,
            "bad_request",
            format!("limit must be between 1 and {APPROVALS_LIST_MAX_LIMIT}"),
        );
    }
    match state.approvals.list_page(q.before, limit + 1).await {
        Ok(mut items) => {
            let next_before = if items.len() > limit {
                items.truncate(limit);
                items.last().map(|r| r.id)
            } else {
                None
            };
            let mut resp = (StatusCode::OK, Json(items)).into_response();
            if let Some(nb) = next_before {
                resp.headers_mut().insert(
                    header::HeaderName::from_static(NEXT_BEFORE_HEADER),
                    header::HeaderValue::from(nb),
                );
            }
            resp
        }
        Err(e) => map_core_error(e),
    }
}

async fn api_approvals_approve(
    State(state): State<AppState>,
    Path(id): Path<u64>,
    headers: HeaderMap,
    Json(body): Json<ApiApprovalDecision>,
) -> Response {
    let auth =
        match require_api_auth(&state, &headers, "POST", "/api/v1/approvals/{id}/approve").await {
            Ok(u) => u,
            Err(resp) => return resp,
        };
    if let Err(resp) = require_api_perm(auth.role.can_approve()) {
        return resp;
    }
    if let Err(resp) = require_self_minted(&auth) {
        return resp;
    }
    match state
        .approvals
        .approve_and_execute(&auth.username, auth.role, id, body.note.as_deref())
        .await
    {
        Ok(updated) => (StatusCode::OK, Json(updated)).into_response(),
        Err(Error::InvalidInput(msg)) if msg.contains("two-person rule") => {
            api_error(StatusCode::FORBIDDEN, "self_approval_forbidden", msg)
        }
        Err(e) => map_core_error(e),
    }
}

async fn api_approvals_reject(
    State(state): State<AppState>,
    Path(id): Path<u64>,
    headers: HeaderMap,
    Json(body): Json<ApiApprovalDecision>,
) -> Response {
    let auth =
        match require_api_auth(&state, &headers, "POST", "/api/v1/approvals/{id}/reject").await {
            Ok(u) => u,
            Err(resp) => return resp,
        };
    if let Err(resp) = require_api_perm(auth.role.can_approve()) {
        return resp;
    }
    match state
        .approvals
        .reject(&auth.username, auth.role, id, body.note.as_deref())
        .await
    {
        Ok(updated) => (StatusCode::OK, Json(updated)).into_response(),
        Err(e) => map_core_error(e),
    }
}

async fn api_audit_tail(
    State(state): State<AppState>,
    Query(query): Query<AuditQuery>,
    headers: HeaderMap,
) -> Response {
    let auth = match require_api_auth(&state, &headers, "GET", "/api/v1/audit").await {
        Ok(u) => u,
        Err(resp) => return resp,
    };
    if let Err(resp) = require_api_perm(auth.role.can_view_audit()) {
        return resp;
    }
    let limit = query.limit.unwrap_or(50).clamp(1, 1000);
    match state.audit.list(limit).await {
        Ok(entries) => (StatusCode::OK, Json(entries)).into_response(),
        Err(e) => map_core_error(e),
    }
}

async fn api_config_export(State(state): State<AppState>, headers: HeaderMap) -> Response {
    let _auth = match require_api_auth(&state, &headers, "GET", "/api/v1/config/export").await {
        Ok(u) => u,
        Err(resp) => return resp,
    };
    let config_version = match state.config_repo.config_version().await {
        Ok(v) => v,
        Err(e) => return map_core_error(e),
    };
    let meta_profile = match state.config_repo.get_global_meta_profile().await {
        Ok(v) => v.item,
        Err(e) => return map_core_error(e),
    };
    let sources = match state.config_repo.list_sources().await {
        Ok(v) => v.into_iter().map(|e| e.item).collect(),
        Err(e) => return map_core_error(e),
    };
    let tables = match state.config_repo.list_tables().await {
        Ok(v) => v.into_iter().map(|e| e.item).collect(),
        Err(e) => return map_core_error(e),
    };
    let schedules = match state.config_repo.list_schedules().await {
        Ok(v) => v.into_iter().map(|e| e.item).collect(),
        Err(e) => return map_core_error(e),
    };
    (
        StatusCode::OK,
        Json(ApiConfigBundle {
            config_version,
            meta_profile,
            sources,
            tables,
            schedules,
        }),
    )
        .into_response()
}

async fn api_config_import(
    State(state): State<AppState>,
    headers: HeaderMap,
    Json(body): Json<ApiConfigImportRequest>,
) -> Response {
    let auth = match require_api_auth(&state, &headers, "POST", "/api/v1/config/import").await {
        Ok(u) => u,
        Err(resp) => return resp,
    };
    if let Err(resp) = require_api_perm(auth.role.can_operate()) {
        return resp;
    }

    // Validate EVERY entry up front (including duplicate names within the import payload,
    // global meta_profile, and immutability of existing table meta_columns) before writing
    // anything to ConfigStore.
    if let Some(ref mp) = body.meta_profile
        && let Err(e) = mp.validate(&[])
    {
        return map_core_error(e);
    }
    let current_global_profile = match state.config_repo.get_global_meta_profile().await {
        Ok(v) => v,
        Err(e) => return map_core_error(e),
    };
    let effective_global_profile = body
        .meta_profile
        .clone()
        .unwrap_or_else(|| current_global_profile.item.clone());

    let mut seen_src = BTreeSet::new();
    for s in &body.sources {
        if !seen_src.insert(&s.name) {
            return api_error(
                StatusCode::BAD_REQUEST,
                "duplicate_name",
                format!("duplicate source '{}' in import payload", s.name),
            );
        }
        if let Err(e) = s.validate() {
            return map_core_error(e);
        }
        if let Some(ex) = match state.config_repo.get_source(&s.name).await {
            Ok(v) => v,
            Err(e) => return map_core_error(e),
        } {
            let changed = crate::models::source_identity_changes(&ex.item, s);
            if !changed.is_empty() {
                let attached = match state.config_repo.tables_referencing_source(&s.name).await {
                    Ok(v) => v,
                    Err(e) => return map_core_error(e),
                };
                if !attached.is_empty() {
                    return api_error(
                        StatusCode::CONFLICT,
                        "source_identity_change_requires_approval",
                        format!(
                            "cannot change source identity fields [{}] of source '{}' referenced by tables [{}] via config import; create a new source and use the SwitchSource approval workflow",
                            changed.join(","),
                            s.name,
                            attached.join(",")
                        ),
                    );
                }
            }
        }
    }
    let mut seen_tbl = BTreeSet::new();
    let mut prepared_tables = Vec::with_capacity(body.tables.len());
    for mut t in body.tables {
        if !seen_tbl.insert(t.name.clone()) {
            return api_error(
                StatusCode::BAD_REQUEST,
                "duplicate_name",
                format!("duplicate table '{}' in import payload", t.name),
            );
        }
        let existing = match state.config_repo.get_table(&t.name).await {
            Ok(v) => v,
            Err(e) => return map_core_error(e),
        };
        if let Some(ref ex) = existing {
            if ex.item.meta_columns != t.meta_columns {
                return api_error(
                    StatusCode::BAD_REQUEST,
                    "meta_rename_requires_approval",
                    format!(
                        "cannot change metadata column names of existing table '{}' via config import; use 'dse meta rename' approval workflow",
                        t.name
                    ),
                );
            }
            let identity = crate::models::identity_changes(&ex.item, &t);
            if !identity.is_empty() {
                return api_error(
                    StatusCode::CONFLICT,
                    "identity_change_requires_approval",
                    format!(
                        "cannot change identity fields [{}] of existing table '{}' via config import; submit an UpdateTableIdentity approval (POST /api/v1/approvals)",
                        identity.join(","),
                        t.name
                    ),
                );
            }
            t.meta_columns_version = ex.item.meta_columns_version.max(1);
        } else {
            if let Err(resp) = refuse_risk_flags_on_new_table(&t) {
                return resp;
            }
            // New table inherits global meta_profile overlaid with its own overrides and freezes them.
            t.meta_columns = match effective_global_profile.overlay(&t.meta_columns) {
                Ok(m) => m,
                Err(e) => return map_core_error(e),
            };
            t.meta_columns_version = t.meta_columns_version.max(1);
        }
        if let Err(e) = t.validate() {
            return map_core_error(e);
        }
        prepared_tables.push((t, existing));
    }
    let mut seen_sch = BTreeSet::new();
    for sc in &body.schedules {
        if !seen_sch.insert(&sc.name) {
            return api_error(
                StatusCode::BAD_REQUEST,
                "duplicate_name",
                format!("duplicate schedule '{}' in import payload", sc.name),
            );
        }
        if let Err(e) = sc.validate() {
            return map_core_error(e);
        }
    }

    let mut changes = Vec::new();
    let mut applied_count = 0usize;

    // 0. Global metadata naming profile (if included in import payload)
    if let Some(mp) = body.meta_profile {
        let after_val = serde_json::to_value(&mp).unwrap_or(Value::Null);
        let before_val =
            Some(serde_json::to_value(&current_global_profile.item).unwrap_or(Value::Null));
        let action = if current_global_profile.item == mp {
            "unchanged"
        } else if current_global_profile.version == 0 {
            "create"
        } else {
            "update"
        };
        let expected = if current_global_profile.version == 0 {
            None
        } else {
            Some(current_global_profile.version)
        };
        if !body.dry_run && action != "unchanged" {
            match state
                .config_repo
                .put_global_meta_profile(mp.clone(), expected)
                .await
            {
                Ok(_) => {
                    applied_count += 1;
                    write_audit(
                        state.audit.as_ref(),
                        &auth,
                        &format!("config.import.meta_profile.{action}"),
                        "global",
                        before_val.clone(),
                        Some(after_val.clone()),
                        "ok",
                    )
                    .await;
                }
                Err(e) => return map_core_error(e),
            }
        }
        changes.push(ApiConfigDiffItem {
            kind: "meta_profile".into(),
            name: "global".into(),
            action: action.into(),
            before: before_val,
            after: after_val,
        });
    }

    // 1. Sources
    for src in body.sources {
        let existing = match state.config_repo.get_source(&src.name).await {
            Ok(v) => v,
            Err(e) => return map_core_error(e),
        };
        let after_val = serde_json::to_value(&src).unwrap_or(Value::Null);
        let (action, before_val, expected) = match existing {
            None => ("create", None, None),
            Some(ex) if ex.item == src => (
                "unchanged",
                Some(serde_json::to_value(&ex.item).unwrap_or(Value::Null)),
                Some(ex.version),
            ),
            Some(ex) => (
                "update",
                Some(serde_json::to_value(&ex.item).unwrap_or(Value::Null)),
                Some(ex.version),
            ),
        };
        if !body.dry_run && action != "unchanged" {
            match state.config_repo.put_source(src.clone(), expected).await {
                Ok(_) => {
                    applied_count += 1;
                    write_audit(
                        state.audit.as_ref(),
                        &auth,
                        &format!("config.import.source.{action}"),
                        &src.name,
                        before_val.clone(),
                        Some(after_val.clone()),
                        "ok",
                    )
                    .await;
                }
                Err(e) => return map_core_error(e),
            }
        }
        changes.push(ApiConfigDiffItem {
            kind: "source".into(),
            name: src.name,
            action: action.into(),
            before: before_val,
            after: after_val,
        });
    }

    // 2. Sync tables
    for (tbl, existing) in prepared_tables {
        let after_val = serde_json::to_value(&tbl).unwrap_or(Value::Null);
        let (action, before_val, expected) = match existing {
            None => ("create", None, None),
            Some(ex) if ex.item == tbl => (
                "unchanged",
                Some(serde_json::to_value(&ex.item).unwrap_or(Value::Null)),
                Some(ex.version),
            ),
            Some(ex) => (
                "update",
                Some(serde_json::to_value(&ex.item).unwrap_or(Value::Null)),
                Some(ex.version),
            ),
        };
        if !body.dry_run && action != "unchanged" {
            match state.config_repo.put_table(tbl.clone(), expected).await {
                Ok(saved) => {
                    applied_count += 1;
                    if action == "create" {
                        ensure_log_retention(&state.config_repo, &saved.item).await;
                        let rev = MetaColumnNamesRevision {
                            table: saved.item.name.clone(),
                            version: saved.item.meta_columns_version,
                            names: saved.item.meta_columns.clone(),
                            changed_by: auth.username.clone(),
                            changed_at_ms: Utc::now().timestamp_millis(),
                            reason: Some("initial table binding (config import)".to_string()),
                        };
                        let _ = state.meta_revisions.append(&rev).await;
                    }
                    write_audit(
                        state.audit.as_ref(),
                        &auth,
                        &format!("config.import.table.{action}"),
                        &tbl.name,
                        before_val.clone(),
                        Some(after_val.clone()),
                        "ok",
                    )
                    .await;
                }
                Err(e) => return map_core_error(e),
            }
        }
        changes.push(ApiConfigDiffItem {
            kind: "table".into(),
            name: tbl.name,
            action: action.into(),
            before: before_val,
            after: after_val,
        });
    }

    // 3. Schedules
    for sch in body.schedules {
        let existing = match state.config_repo.get_schedule(&sch.name).await {
            Ok(v) => v,
            Err(e) => return map_core_error(e),
        };
        let after_val = serde_json::to_value(&sch).unwrap_or(Value::Null);
        let (action, before_val, expected) = match existing {
            None => ("create", None, None),
            Some(ex) if ex.item == sch => (
                "unchanged",
                Some(serde_json::to_value(&ex.item).unwrap_or(Value::Null)),
                Some(ex.version),
            ),
            Some(ex) => (
                "update",
                Some(serde_json::to_value(&ex.item).unwrap_or(Value::Null)),
                Some(ex.version),
            ),
        };
        if !body.dry_run && action != "unchanged" {
            match state.config_repo.put_schedule(sch.clone(), expected).await {
                Ok(_) => {
                    applied_count += 1;
                    write_audit(
                        state.audit.as_ref(),
                        &auth,
                        &format!("config.import.schedule.{action}"),
                        &sch.name,
                        before_val.clone(),
                        Some(after_val.clone()),
                        "ok",
                    )
                    .await;
                }
                Err(e) => return map_core_error(e),
            }
        }
        changes.push(ApiConfigDiffItem {
            kind: "schedule".into(),
            name: sch.name,
            action: action.into(),
            before: before_val,
            after: after_val,
        });
    }

    let config_version = match state.config_repo.config_version().await {
        Ok(v) => v,
        Err(e) => return map_core_error(e),
    };
    (
        StatusCode::OK,
        Json(ApiConfigImportResponse {
            dry_run: body.dry_run,
            applied_count,
            config_version,
            changes,
        }),
    )
        .into_response()
}

async fn api_tokens_list(State(state): State<AppState>, headers: HeaderMap) -> Response {
    let auth = match require_api_auth(&state, &headers, "GET", "/api/v1/tokens").await {
        Ok(u) => u,
        Err(resp) => return resp,
    };
    if let Err(resp) = require_api_perm(auth.role.can_admin()) {
        return resp;
    }
    match state.tokens.list().await {
        Ok(items) => (StatusCode::OK, Json::<Vec<ApiTokenView>>(items)).into_response(),
        Err(e) => map_core_error(e),
    }
}

async fn api_tokens_create_self(
    State(state): State<AppState>,
    peer: crate::web::PeerAddr,
    Json(body): Json<ApiSelfTokenRequest>,
) -> Response {
    if let Some(id_token) = body.id_token.as_deref().filter(|t| !t.trim().is_empty()) {
        return api_tokens_exchange_id_token(&state, id_token, &body).await;
    }
    if !state.local_login_enabled() {
        return api_error(
            StatusCode::FORBIDDEN,
            "local_login_disabled",
            "password sign-in is disabled; exchange an OIDC id_token instead",
        );
    }
    let username = body.username.trim().to_string();
    let key = crate::auth::login_limit_key(&username, crate::web::peer_ip(&peer));
    let audit_fail = |result: &'static str| {
        let state = state.clone();
        let username = username.clone();
        async move {
            let _ = state
                .audit
                .append(AuditEntry {
                    id: 0,
                    timestamp: Utc::now(),
                    actor: username.clone(),
                    role: Role::Viewer,
                    action: "token.create_self".into(),
                    target: username,
                    before: None,
                    after: None,
                    result: result.into(),
                    emergency: false,
                    reason: None,
                })
                .await;
        }
    };
    if state.rate_limiter.check_locked(&key).await.is_some() {
        state.metrics.inc_login_failure();
        audit_fail("locked").await;
        return api_error(
            StatusCode::TOO_MANY_REQUESTS,
            "locked",
            "too many failed logins; try again later",
        );
    }
    let user = match state.users.authenticate(&username, &body.password).await {
        Ok(Some(u)) => u,
        _ => {
            state.metrics.inc_login_failure();
            let locked = state.rate_limiter.record_failure(&key).await;
            audit_fail(if locked {
                "locked"
            } else {
                "invalid_credentials"
            })
            .await;
            return if locked {
                api_error(
                    StatusCode::TOO_MANY_REQUESTS,
                    "locked",
                    "too many failed logins; try again later",
                )
            } else {
                api_error(
                    StatusCode::UNAUTHORIZED,
                    "unauthorized",
                    "invalid username or password",
                )
            };
        }
    };
    state.rate_limiter.clear(&key).await;
    let role = match body
        .role
        .as_deref()
        .map(str::trim)
        .filter(|r| !r.is_empty())
    {
        Some(raw) => match Role::parse(raw) {
            Ok(r) => r,
            Err(e) => return map_core_error(e),
        },
        None => user.role,
    };
    match state
        .tokens
        .create_self(
            &user.username,
            user.role,
            &body.name,
            role,
            body.expires_in_days,
        )
        .await
    {
        Ok(created) => (StatusCode::CREATED, Json::<CreatedApiToken>(created)).into_response(),
        Err(e) => map_core_error(e),
    }
}

/// SSO variant of `POST /api/v1/tokens/self`: validate an OIDC ID token, map it to the
/// just-in-time account and mint a self-owned token for it.
async fn api_tokens_exchange_id_token(
    state: &AppState,
    id_token: &str,
    body: &ApiSelfTokenRequest,
) -> Response {
    let Some(oidc) = state.oidc.clone() else {
        return api_error(
            StatusCode::BAD_REQUEST,
            "bad_request",
            "single sign-on is not configured",
        );
    };
    let max_age = oidc.config().exchange_max_age;
    let claims = match oidc.validate_id_token(id_token, None, Some(max_age)).await {
        Ok(c) => c,
        Err(e) => {
            crate::web::audit_oidc_failure(state, &e).await;
            return api_error(StatusCode::UNAUTHORIZED, "unauthorized", e.to_string());
        }
    };
    let user = match crate::web::oidc_sign_in(state, &oidc, &claims).await {
        Ok(u) => u,
        Err(crate::web::SsoDenied::NoRole) | Err(crate::web::SsoDenied::Disabled) => {
            return api_error(
                StatusCode::FORBIDDEN,
                "forbidden",
                "this identity is not mapped to a dse role",
            );
        }
        Err(crate::web::SsoDenied::Backend(e)) => {
            return api_error(StatusCode::INTERNAL_SERVER_ERROR, "internal", e);
        }
    };
    let role = match body
        .role
        .as_deref()
        .map(str::trim)
        .filter(|r| !r.is_empty())
    {
        Some(raw) => match Role::parse(raw) {
            Ok(r) => r,
            Err(e) => return map_core_error(e),
        },
        None => user.role,
    };
    match state
        .tokens
        .create_self(
            &user.username,
            user.role,
            &body.name,
            role,
            body.expires_in_days,
        )
        .await
    {
        Ok(created) => (StatusCode::CREATED, Json::<CreatedApiToken>(created)).into_response(),
        Err(e) => map_core_error(e),
    }
}

async fn api_tokens_create(
    State(state): State<AppState>,
    headers: HeaderMap,
    Json(body): Json<ApiCreateTokenRequest>,
) -> Response {
    let auth = match require_api_auth(&state, &headers, "POST", "/api/v1/tokens").await {
        Ok(u) => u,
        Err(resp) => return resp,
    };
    if let Err(resp) = require_api_perm(auth.role.can_admin()) {
        return resp;
    }
    // A delegated token must not mint tokens: its holder could otherwise mint a token that
    // counts as self-minted by the delegated owner.
    if let Err(resp) = require_self_minted(&auth) {
        return resp;
    }
    let role = match Role::parse(&body.role) {
        Ok(r) => r,
        Err(e) => return map_core_error(e),
    };
    let owner = body
        .owner_user
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .unwrap_or(&auth.username)
        .to_string();
    match state.users.get(&owner).await {
        Ok(Some(_)) => {}
        Ok(None) => {
            return api_error(
                StatusCode::BAD_REQUEST,
                "bad_request",
                format!("owner account '{owner}' not found"),
            );
        }
        Err(e) => return map_core_error(e),
    }
    match state
        .tokens
        .create(
            &auth.username,
            auth.role,
            &owner,
            &body.name,
            role,
            body.expires_in_days,
        )
        .await
    {
        Ok(created) => (StatusCode::CREATED, Json::<CreatedApiToken>(created)).into_response(),
        Err(e) => map_core_error(e),
    }
}

async fn api_tokens_revoke(
    State(state): State<AppState>,
    Path(id): Path<u64>,
    headers: HeaderMap,
) -> Response {
    let auth = match require_api_auth(&state, &headers, "POST", "/api/v1/tokens/{id}/revoke").await
    {
        Ok(u) => u,
        Err(resp) => return resp,
    };
    if let Err(resp) = require_api_perm(auth.role.can_admin()) {
        return resp;
    }
    match state.tokens.revoke(&auth.username, auth.role, id).await {
        Ok(view) => (StatusCode::OK, Json::<ApiTokenView>(view)).into_response(),
        Err(e) => map_core_error(e),
    }
}

// ---------------------------------------------------------------------------
// Metadata column naming endpoints (`/api/v1/meta/*`)
// ---------------------------------------------------------------------------

async fn api_meta_profile_show(State(state): State<AppState>, headers: HeaderMap) -> Response {
    let _auth = match require_api_auth(&state, &headers, "GET", "/api/v1/meta/profile").await {
        Ok(u) => u,
        Err(resp) => return resp,
    };
    match state.config_repo.get_global_meta_profile().await {
        Ok(v) => {
            let columns = build_column_views(&v.item);
            (
                StatusCode::OK,
                Json(ApiMetaProfileResponse {
                    version: v.version,
                    names: v.item,
                    columns,
                }),
            )
                .into_response()
        }
        Err(e) => map_core_error(e),
    }
}

async fn api_meta_profile_update(
    State(state): State<AppState>,
    headers: HeaderMap,
    Json(body): Json<ApiMetaUpdateProfileRequest>,
) -> Response {
    let auth = match require_api_auth(&state, &headers, "POST", "/api/v1/meta/profile").await {
        Ok(u) => u,
        Err(resp) => return resp,
    };
    if let Err(resp) = require_api_perm(auth.role.can_operate()) {
        return resp;
    }
    let current = match state.config_repo.get_global_meta_profile().await {
        Ok(v) => v,
        Err(e) => return map_core_error(e),
    };
    let pairs: Vec<(String, String)> = body.overrides.into_iter().collect();
    let base = if body.replace {
        None
    } else {
        Some(&current.item)
    };
    let next = match apply_override_pairs(&pairs, base) {
        Ok(v) => v,
        Err(e) => return map_core_error(e),
    };
    let expected = body.expected_version.or(if current.version == 0 {
        None
    } else {
        Some(current.version)
    });
    let before = serde_json::to_value(&current.item).unwrap_or(Value::Null);
    match state
        .config_repo
        .put_global_meta_profile(next, expected)
        .await
    {
        Ok(saved) => {
            write_audit(
                state.audit.as_ref(),
                &auth,
                "meta.profile.update",
                "global",
                Some(before),
                Some(serde_json::to_value(&saved.item).unwrap_or(Value::Null)),
                "ok",
            )
            .await;
            let columns = build_column_views(&saved.item);
            (
                StatusCode::OK,
                Json(ApiMetaProfileResponse {
                    version: saved.version,
                    names: saved.item,
                    columns,
                }),
            )
                .into_response()
        }
        Err(e) => map_core_error(e),
    }
}

async fn api_meta_table_show(
    State(state): State<AppState>,
    Path(name): Path<String>,
    headers: HeaderMap,
) -> Response {
    let _auth = match require_api_auth(&state, &headers, "GET", "/api/v1/meta/tables/{name}").await
    {
        Ok(u) => u,
        Err(resp) => return resp,
    };
    match state.config_repo.get_table(&name).await {
        Ok(Some(v)) => {
            let columns = build_column_views(&v.item.meta_columns);
            let source_columns = v.item.all_source_columns();
            (
                StatusCode::OK,
                Json(ApiMetaTableResponse {
                    table: v.item.name,
                    version: v.item.meta_columns_version.max(1),
                    source_columns,
                    names: v.item.meta_columns,
                    columns,
                }),
            )
                .into_response()
        }
        Ok(None) => api_error(
            StatusCode::NOT_FOUND,
            "not_found",
            format!("table '{name}' not found"),
        ),
        Err(e) => map_core_error(e),
    }
}

async fn api_meta_table_history(
    State(state): State<AppState>,
    Path(name): Path<String>,
    headers: HeaderMap,
) -> Response {
    let _auth = match require_api_auth(
        &state,
        &headers,
        "GET",
        "/api/v1/meta/tables/{name}/history",
    )
    .await
    {
        Ok(u) => u,
        Err(resp) => return resp,
    };
    match state.config_repo.get_table(&name).await {
        Ok(Some(_)) => {}
        Ok(None) => {
            return api_error(
                StatusCode::NOT_FOUND,
                "not_found",
                format!("table '{name}' not found"),
            );
        }
        Err(e) => return map_core_error(e),
    }
    match state.meta_revisions.list(&name).await {
        Ok(revs) => (StatusCode::OK, Json::<Vec<MetaColumnNamesRevision>>(revs)).into_response(),
        Err(e) => map_core_error(e),
    }
}

async fn api_meta_table_rename_preview(
    State(state): State<AppState>,
    Path(name): Path<String>,
    headers: HeaderMap,
    Json(body): Json<ApiMetaRenameRequest>,
) -> Response {
    let auth = match require_api_auth(
        &state,
        &headers,
        "POST",
        "/api/v1/meta/tables/{name}/rename/preview",
    )
    .await
    {
        Ok(u) => u,
        Err(resp) => return resp,
    };
    if let Err(resp) = require_api_perm(auth.role.can_operate()) {
        return resp;
    }
    let table = match state.config_repo.get_table(&name).await {
        Ok(Some(v)) => v.item,
        Ok(None) => {
            return api_error(
                StatusCode::NOT_FOUND,
                "not_found",
                format!("table '{name}' not found"),
            );
        }
        Err(e) => return map_core_error(e),
    };
    let pairs: Vec<(String, String)> = body.overrides.into_iter().collect();
    let next = match apply_override_pairs(&pairs, Some(&table.meta_columns)) {
        Ok(v) => v,
        Err(e) => return map_core_error(e),
    };
    match validate_table_rename(&table, &next, &body.reason) {
        Ok(pv) => (StatusCode::OK, Json::<MetaRenamePreview>(pv)).into_response(),
        Err(e) => map_core_error(e),
    }
}

async fn api_meta_table_rename_submit(
    State(state): State<AppState>,
    Path(name): Path<String>,
    headers: HeaderMap,
    Json(body): Json<ApiMetaRenameRequest>,
) -> Response {
    let auth = match require_api_auth(
        &state,
        &headers,
        "POST",
        "/api/v1/meta/tables/{name}/rename",
    )
    .await
    {
        Ok(u) => u,
        Err(resp) => return resp,
    };
    if let Err(resp) = require_api_perm(auth.role.can_operate()) {
        return resp;
    }
    if let Err(resp) = require_self_minted(&auth) {
        return resp;
    }
    let table = match state.config_repo.get_table(&name).await {
        Ok(Some(v)) => v.item,
        Ok(None) => {
            return api_error(
                StatusCode::NOT_FOUND,
                "not_found",
                format!("table '{name}' not found"),
            );
        }
        Err(e) => return map_core_error(e),
    };
    let pairs: Vec<(String, String)> = body.overrides.into_iter().collect();
    let next = match apply_override_pairs(&pairs, Some(&table.meta_columns)) {
        Ok(v) => v,
        Err(e) => return map_core_error(e),
    };
    let pv = match validate_table_rename(&table, &next, &body.reason) {
        Ok(v) => v,
        Err(e) => return map_core_error(e),
    };
    let params = match rename_job_params(&pv) {
        Ok(v) => v,
        Err(e) => return map_core_error(e),
    };
    match state
        .approvals
        .request(
            &auth.username,
            auth.role,
            DangerousAction::RenameMetaColumns,
            &table.name,
            params,
            &pv.reason,
        )
        .await
    {
        Ok(req) => (StatusCode::CREATED, Json::<ApprovalRequest>(req)).into_response(),
        Err(e) => map_core_error(e),
    }
}

/// Request a two-person approval to add the optional log metadata columns (`cdc_rowid`) that a
/// table created before they existed lacks. Same action, gate and revision rules as a rename;
/// the job params carry target `add_missing`. `overrides` must be empty.
async fn api_meta_table_add_missing_submit(
    State(state): State<AppState>,
    Path(name): Path<String>,
    headers: HeaderMap,
    Json(body): Json<ApiMetaRenameRequest>,
) -> Response {
    let auth = match require_api_auth(
        &state,
        &headers,
        "POST",
        "/api/v1/meta/tables/{name}/add-missing",
    )
    .await
    {
        Ok(u) => u,
        Err(resp) => return resp,
    };
    if let Err(resp) = require_api_perm(auth.role.can_operate()) {
        return resp;
    }
    if let Err(resp) = require_self_minted(&auth) {
        return resp;
    }
    let table = match state.config_repo.get_table(&name).await {
        Ok(Some(v)) => v.item,
        Ok(None) => {
            return api_error(
                StatusCode::NOT_FOUND,
                "not_found",
                format!("table '{name}' not found"),
            );
        }
        Err(e) => return map_core_error(e),
    };
    if !body.overrides.is_empty() {
        return api_error(
            StatusCode::BAD_REQUEST,
            "invalid_input",
            "add-missing takes no overrides; use rename to change names".to_string(),
        );
    }
    let reason = body.reason.trim();
    if reason.is_empty() {
        return api_error(
            StatusCode::BAD_REQUEST,
            "invalid_input",
            "reason is required".to_string(),
        );
    }
    let params = match add_missing_job_params(table.meta_columns_version.max(1)) {
        Ok(v) => v,
        Err(e) => return map_core_error(e),
    };
    match state
        .approvals
        .request(
            &auth.username,
            auth.role,
            DangerousAction::RenameMetaColumns,
            &table.name,
            params,
            reason,
        )
        .await
    {
        Ok(req) => (StatusCode::CREATED, Json::<ApprovalRequest>(req)).into_response(),
        Err(e) => map_core_error(e),
    }
}

/// Inspect a table's current checkpoint state and effective checkpoint interval (Viewer+ RBAC).
async fn api_tables_checkpoint_show(
    State(state): State<AppState>,
    Path(name): Path<String>,
    headers: HeaderMap,
) -> Response {
    let auth =
        match require_api_auth(&state, &headers, "GET", "/api/v1/tables/{name}/checkpoint").await {
            Ok(u) => u,
            Err(resp) => return resp,
        };
    let _ = auth;
    let table = match state.config_repo.get_table(&name).await {
        Ok(Some(v)) => v.item,
        Ok(None) => {
            return api_error(
                StatusCode::NOT_FOUND,
                "not_found",
                format!("table '{name}' not found"),
            );
        }
        Err(e) => return map_core_error(e),
    };
    let cp = match state.state_store.load(&table.name).await {
        Ok(cp) => cp,
        Err(e) => return map_core_error(e),
    };
    let suspect_ms = state.config_repo.hole_suspect_after_ms(&table.source).await;
    let summary = CheckpointSummary::from_checkpoint(cp.as_ref(), Utc::now(), suspect_ms);
    let raw_state = cp.as_ref().map(|c| &c.state);
    let open_holes = raw_state
        .and_then(|s| s.get("holes"))
        .cloned()
        .unwrap_or_else(|| json!([]));
    let coverage_ms = raw_state
        .and_then(|s| s.get("coverage_ms"))
        .and_then(Value::as_i64);
    let time_capture = raw_state.and_then(|s| s.get("time_capture")).cloned();
    let incr_watermark = raw_state
        .and_then(|s| s.get("incr_watermark_ms"))
        .filter(|v| !v.is_null())
        .cloned();
    let paused_reason = time_capture
        .as_ref()
        .and_then(|tc| tc.get("paused_reason"))
        .filter(|v| !v.is_null())
        .cloned();
    let capture_mode = if table.is_time_capture() {
        dse_core::CdcCaptureMode::Time
    } else {
        summary.capture_mode
    };
    let resp = ApiTableCheckpointResponse {
        table: table.name.clone(),
        sync_mode: table.mode.clone(),
        capture_mode,
        checkpoint_interval_secs: table.tuning.checkpoint_interval_secs,
        effective_checkpoint_interval_secs: table.tuning.checkpoint_interval_secs.unwrap_or(5),
        high_watermark: summary.high_watermark,
        epoch: summary.epoch,
        last_batch_id: summary.last_batch_id,
        applied_batch_id: summary.applied_batch_id,
        summary: ApiCheckpointStatus::from(summary),
        open_holes,
        coverage_ms,
        time_capture,
        incr_watermark,
        paused_reason,
    };
    (StatusCode::OK, Json(resp)).into_response()
}

/// Request a two-person approval to manually adjust a table's checkpoint position (Operator+ RBAC).
async fn api_tables_checkpoint_adjust(
    State(state): State<AppState>,
    Path(name): Path<String>,
    headers: HeaderMap,
    Json(body): Json<ApiAdjustCheckpointRequest>,
) -> Response {
    let auth = match require_api_auth(
        &state,
        &headers,
        "POST",
        "/api/v1/tables/{name}/checkpoint/adjust",
    )
    .await
    {
        Ok(u) => u,
        Err(resp) => return resp,
    };
    if let Err(resp) = require_api_perm(auth.role.can_operate()) {
        return resp;
    }
    if let Err(resp) = require_self_minted(&auth) {
        return resp;
    }
    let table = match state.config_repo.get_table(&name).await {
        Ok(Some(v)) => v.item,
        Ok(None) => {
            return api_error(
                StatusCode::NOT_FOUND,
                "not_found",
                format!("table '{name}' not found"),
            );
        }
        Err(e) => return map_core_error(e),
    };
    let adj = dse_jobs::AdjustCheckpointParams {
        high_watermark: body.high_watermark,
        time_coverage_ms: body.time_coverage_ms,
        incr_watermark: body.incr_watermark,
        clear_paused: body.clear_paused,
    };
    let params = match serde_json::to_value(&adj) {
        Ok(v) => v,
        Err(e) => return map_core_error(Error::Backend(e.to_string())),
    };
    if let Err(e) = crate::approval::validate_adjust_checkpoint_params(Some(&table), &params) {
        return api_error(StatusCode::BAD_REQUEST, "invalid_input", e.to_string());
    }
    match state
        .approvals
        .request(
            &auth.username,
            auth.role,
            DangerousAction::AdjustCheckpoint,
            &table.name,
            params,
            &body.reason,
        )
        .await
    {
        Ok(req) => (StatusCode::CREATED, Json::<ApprovalRequest>(req)).into_response(),
        Err(e) => map_core_error(e),
    }
}

/// Request a two-person approval to swap the table's retained DataInit/Full backup back
/// (`RestoreBackup`, runbook 2.1.1). The worker takes the write gate, swaps, replays the log
/// batches applied after the original swap and refuses when the backup is gone or the log was
/// purged past the needed point. Never swap the backup back by hand.
async fn api_tables_restore_backup(
    State(state): State<AppState>,
    Path(name): Path<String>,
    headers: HeaderMap,
    Json(body): Json<ApiRestoreBackupRequest>,
) -> Response {
    let auth = match require_api_auth(
        &state,
        &headers,
        "POST",
        "/api/v1/tables/{name}/restore-backup",
    )
    .await
    {
        Ok(u) => u,
        Err(resp) => return resp,
    };
    if let Err(resp) = require_api_perm(auth.role.can_operate()) {
        return resp;
    }
    if let Err(resp) = require_self_minted(&auth) {
        return resp;
    }
    let table = match state.config_repo.get_table(&name).await {
        Ok(Some(v)) => v.item,
        Ok(None) => {
            return api_error(
                StatusCode::NOT_FOUND,
                "not_found",
                format!("table '{name}' not found"),
            );
        }
        Err(e) => return map_core_error(e),
    };
    match state
        .approvals
        .request(
            &auth.username,
            auth.role,
            DangerousAction::RestoreBackup,
            &table.name,
            json!({}),
            &body.reason,
        )
        .await
    {
        Ok(req) => (StatusCode::CREATED, Json::<ApprovalRequest>(req)).into_response(),
        Err(e) => map_core_error(e),
    }
}

/// Approval params of an add-missing-columns request against metadata names `version`.
pub fn add_missing_job_params(version: u64) -> dse_core::Result<Value> {
    serde_json::to_value(dse_jobs::RenameMetaColumnsParams {
        expected_version: version,
        target: dse_jobs::MetaRenameTarget::AddMissing,
    })
    .map_err(|e| dse_core::Error::Backend(e.to_string()))
}

/// Approval params of a metadata rename: the `dse_jobs::RenameMetaColumnsParams` job contract
/// (the changes against the version the preview was made from). An unknown logical key is
/// `InvalidInput` (400).
pub fn rename_job_params(pv: &crate::MetaRenamePreview) -> dse_core::Result<Value> {
    use dse_core::meta_columns::MetaColumn;
    use dse_jobs::{MetaColumnRename, MetaRenameTarget, RenameMetaColumnsParams};
    let changes = pv
        .changes
        .iter()
        .map(|c| {
            Ok(MetaColumnRename {
                logical_key: MetaColumn::from_key(&c.logical_key).ok_or_else(|| {
                    dse_core::Error::InvalidInput(format!(
                        "unknown metadata column '{}'",
                        c.logical_key
                    ))
                })?,
                new_name: c.new_name.clone(),
            })
        })
        .collect::<dse_core::Result<Vec<_>>>()?;
    serde_json::to_value(RenameMetaColumnsParams {
        expected_version: pv.from_version,
        target: MetaRenameTarget::Changes(changes),
    })
    .map_err(|e| dse_core::Error::Backend(e.to_string()))
}

// ---------------------------------------------------------------------------
// Notification channels & alert catalogue (`/api/v1/notifications`, `/api/v1/alerts/catalogue`)
// ---------------------------------------------------------------------------

async fn api_notifications_list(State(state): State<AppState>, headers: HeaderMap) -> Response {
    let auth = match require_api_auth(&state, &headers, "GET", "/api/v1/notifications").await {
        Ok(u) => u,
        Err(resp) => return resp,
    };
    // Webhook URLs usually embed a secret token: only admins who can edit channels see them.
    let full = auth.role.can_admin();
    match state.config_repo.list_notification_channels().await {
        Ok(rows) => {
            let out: Vec<ApiNotificationChannel> = rows
                .into_iter()
                .map(|v| ApiNotificationChannel {
                    version: v.version,
                    channel: if full { v.item } else { v.item.redacted() },
                })
                .collect();
            (StatusCode::OK, Json(out)).into_response()
        }
        Err(e) => map_core_error(e),
    }
}

async fn api_notifications_upsert(
    State(state): State<AppState>,
    headers: HeaderMap,
    Json(body): Json<NotificationChannelConfig>,
) -> Response {
    let auth = match require_api_auth(&state, &headers, "POST", "/api/v1/notifications").await {
        Ok(u) => u,
        Err(resp) => return resp,
    };
    if let Err(resp) = require_api_perm(auth.role.can_admin()) {
        return resp;
    }
    let existing = match state.config_repo.get_notification_channel(&body.name).await {
        Ok(v) => v,
        Err(e) => return map_core_error(e),
    };
    let (expected, before, action, status) = match existing {
        Some(ex) => (
            Some(ex.version),
            Some(serde_json::to_value(&ex.item).unwrap_or(Value::Null)),
            "notification.edit",
            StatusCode::OK,
        ),
        None => (None, None, "notification.create", StatusCode::CREATED),
    };
    match state
        .config_repo
        .put_notification_channel(body, expected)
        .await
    {
        Ok(saved) => {
            write_audit(
                state.audit.as_ref(),
                &auth,
                action,
                &saved.item.name,
                before,
                Some(serde_json::to_value(&saved.item).unwrap_or(Value::Null)),
                "ok",
            )
            .await;
            (
                status,
                Json(ApiNotificationChannel {
                    version: saved.version,
                    channel: saved.item,
                }),
            )
                .into_response()
        }
        Err(e) => map_core_error(e),
    }
}

async fn api_notifications_test(
    State(state): State<AppState>,
    Path(name): Path<String>,
    headers: HeaderMap,
) -> Response {
    let auth = match require_api_auth(
        &state,
        &headers,
        "POST",
        "/api/v1/notifications/{name}/test",
    )
    .await
    {
        Ok(u) => u,
        Err(resp) => return resp,
    };
    if let Err(resp) = require_api_perm(auth.role.can_admin()) {
        return resp;
    }
    match state
        .notifications
        .send_test_alert(&name, &auth.username, AlertLang::En)
        .await
    {
        Ok(rep) => {
            let result = if rep.ok { "ok" } else { "error" };
            write_audit(
                state.audit.as_ref(),
                &auth,
                "notification.test",
                &name,
                None,
                Some(serde_json::to_value(&rep).unwrap_or(Value::Null)),
                result,
            )
            .await;
            let status = if rep.ok {
                StatusCode::OK
            } else {
                StatusCode::BAD_GATEWAY
            };
            (status, Json::<ChannelDeliveryReport>(rep)).into_response()
        }
        Err(e) => map_core_error(e),
    }
}

async fn api_alerts_catalogue(State(state): State<AppState>, headers: HeaderMap) -> Response {
    let _auth = match require_api_auth(&state, &headers, "GET", "/api/v1/alerts/catalogue").await {
        Ok(u) => u,
        Err(resp) => return resp,
    };
    let entries: Vec<AlertCatalogueEntry> = catalogue_entries();
    (StatusCode::OK, Json(entries)).into_response()
}

async fn api_sources_create(
    State(state): State<AppState>,
    headers: HeaderMap,
    Json(body): Json<SourceConfig>,
) -> Response {
    let auth = match require_api_auth(&state, &headers, "POST", "/api/v1/sources").await {
        Ok(u) => u,
        Err(resp) => return resp,
    };
    if let Err(resp) = require_api_perm(auth.role.can_operate()) {
        return resp;
    }
    if let Err(e) = body.validate() {
        return map_core_error(e);
    }
    match state.config_repo.put_source(body.clone(), None).await {
        Ok(saved) => {
            write_audit(
                state.audit.as_ref(),
                &auth,
                "source.create",
                &saved.item.name,
                None,
                Some(serde_json::to_value(&saved.item).unwrap_or(Value::Null)),
                "ok",
            )
            .await;
            (
                StatusCode::CREATED,
                Json(ApiSource {
                    version: saved.version,
                    source: saved.item,
                }),
            )
                .into_response()
        }
        Err(e) => map_core_error(e),
    }
}

/// Create a new table's log retention schedule (`layout.log_retention_days`). A failure is
/// logged and leaves the table created; the schedule can be added by hand.
pub(crate) async fn ensure_log_retention(
    repo: &crate::models::ConfigRepo,
    table: &SyncTableConfig,
) {
    match repo.ensure_log_retention_schedule(table, false).await {
        Ok(Some(true)) => tracing::info!(table = %table.name, "log retention schedule created"),
        Ok(_) => {}
        Err(e) => tracing::warn!(table = %table.name, error = %e,
            "table created, but its log retention schedule could not be created"),
    }
}

#[derive(Deserialize, Default)]
struct ApiTableCreateQuery {
    /// `false` skips the default Reconcile schedules of a CDC table.
    #[serde(default)]
    default_reconcile: Option<bool>,
}

async fn create_sync_table_via_api(
    state: &AppState,
    auth: &ApiAuthUser,
    mut body: SyncTableConfig,
    revision_reason: &str,
    default_reconcile: bool,
) -> std::result::Result<ApiTable, Response> {
    let global_profile = state
        .config_repo
        .get_global_meta_profile()
        .await
        .map_err(map_core_error)?
        .item;
    body.meta_columns = global_profile
        .overlay(&body.meta_columns)
        .map_err(map_core_error)?;
    body.meta_columns_version = body.meta_columns_version.max(1);
    refuse_risk_flags_on_new_table(&body)?;
    body.validate().map_err(map_core_error)?;
    let saved = state
        .config_repo
        .put_table(body, None)
        .await
        .map_err(map_core_error)?;
    ensure_log_retention(&state.config_repo, &saved.item).await;
    let rev = MetaColumnNamesRevision {
        table: saved.item.name.clone(),
        version: saved.item.meta_columns_version,
        names: saved.item.meta_columns.clone(),
        changed_by: auth.username.clone(),
        changed_at_ms: Utc::now().timestamp_millis(),
        reason: Some(revision_reason.to_string()),
    };
    let _ = state.meta_revisions.append(&rev).await;
    if default_reconcile {
        // Best effort: the table exists either way; the schedules can be added later.
        match state
            .config_repo
            .ensure_default_reconcile_schedules(&saved.item)
            .await
        {
            Ok(names) => {
                for n in names {
                    write_audit(
                        state.audit.as_ref(),
                        auth,
                        "schedule.create",
                        &n,
                        None,
                        None,
                        "ok",
                    )
                    .await;
                }
            }
            Err(e) => tracing::warn!(
                table = %saved.item.name,
                error = %e,
                "default reconcile schedules not created"
            ),
        }
    }
    write_audit(
        state.audit.as_ref(),
        auth,
        "table.create",
        &saved.item.name,
        None,
        Some(serde_json::to_value(&saved.item).unwrap_or(Value::Null)),
        "ok",
    )
    .await;
    Ok(build_api_table(state, saved.version, saved.item, Utc::now()).await)
}

/// The risk acknowledgements are identity-level (two-person approval). A new table may not be
/// created with one set, from the API or a config import: that would let one operator accept
/// the risk alone. Create it without, then file an identity change.
fn refuse_risk_flags_on_new_table(t: &SyncTableConfig) -> std::result::Result<(), Response> {
    let set: Vec<&str> = [
        ("accept_late_commit_risk", t.accept_late_commit_risk),
        ("accept_dst_fallback_risk", t.accept_dst_fallback_risk),
        ("accept_tied_order_risk", t.accept_tied_order_risk),
    ]
    .into_iter()
    .filter_map(|(f, on)| on.then_some(f))
    .collect();
    if set.is_empty() {
        return Ok(());
    }
    Err(api_error(
        StatusCode::BAD_REQUEST,
        "risk_flag_requires_approval",
        format!(
            "table '{}': [{}] cannot be set when the table is created; create it without, then \
             submit an identity change (POST /api/v1/tables/{}/identity-change) for approval",
            t.name,
            set.join(","),
            t.name
        ),
    ))
}

async fn api_tables_create(
    State(state): State<AppState>,
    headers: HeaderMap,
    Query(query): Query<ApiTableCreateQuery>,
    Json(body): Json<SyncTableConfig>,
) -> Response {
    let auth = match require_api_auth(&state, &headers, "POST", "/api/v1/tables").await {
        Ok(u) => u,
        Err(resp) => return resp,
    };
    if let Err(resp) = require_api_perm(auth.role.can_operate()) {
        return resp;
    }
    match create_sync_table_via_api(
        &state,
        &auth,
        body,
        "initial table binding (api)",
        query.default_reconcile.unwrap_or(true),
    )
    .await
    {
        Ok(item) => (StatusCode::CREATED, Json(item)).into_response(),
        Err(resp) => resp,
    }
}

async fn api_tables_pause(
    state: State<AppState>,
    name: Path<String>,
    headers: HeaderMap,
) -> Response {
    api_tables_set_paused(state.0, name.0, headers, true).await
}

async fn api_tables_resume(
    state: State<AppState>,
    name: Path<String>,
    headers: HeaderMap,
) -> Response {
    api_tables_set_paused(state.0, name.0, headers, false).await
}

/// Pause or resume a table's CDC stream (same semantics and audit action as the console
/// button: the lease stays, the checkpoint does not advance while paused; an explicit
/// pause/resume also cancels an automatic OOM resume).
async fn api_tables_set_paused(
    state: AppState,
    name: String,
    headers: HeaderMap,
    paused: bool,
) -> Response {
    let (route, action) = if paused {
        ("/api/v1/tables/{name}/pause", "table.pause")
    } else {
        ("/api/v1/tables/{name}/resume", "table.resume")
    };
    let auth = match require_api_auth(&state, &headers, "POST", route).await {
        Ok(u) => u,
        Err(resp) => return resp,
    };
    if let Err(resp) = require_api_perm(auth.role.can_operate()) {
        return resp;
    }
    let current = match state.config_repo.get_table(&name).await {
        Ok(Some(v)) => v,
        Ok(None) => {
            return api_error(
                StatusCode::NOT_FOUND,
                "not_found",
                format!("table '{name}' not found"),
            );
        }
        Err(e) => return map_core_error(e),
    };
    let before = serde_json::to_value(&current.item).unwrap_or(Value::Null);
    match state
        .config_repo
        .set_table_paused(current.item, current.version, paused)
        .await
    {
        Ok(saved) => {
            write_audit(
                state.audit.as_ref(),
                &auth,
                action,
                &saved.item.name,
                Some(before),
                serde_json::to_value(&saved.item).ok(),
                "ok",
            )
            .await;
            let item = build_api_table(&state, saved.version, saved.item, Utc::now()).await;
            (StatusCode::OK, Json(item)).into_response()
        }
        Err(e) => map_core_error(e),
    }
}

async fn api_tables_bootstrap(
    State(state): State<AppState>,
    Path(name): Path<String>,
    headers: HeaderMap,
) -> Response {
    let auth =
        match require_api_auth(&state, &headers, "POST", "/api/v1/tables/{name}/bootstrap").await {
            Ok(u) => u,
            Err(resp) => return resp,
        };
    if let Err(resp) = require_api_perm(auth.role.can_operate()) {
        return resp;
    }
    let Some(ref bootstrapper) = state.bootstrapper else {
        return api_error(
            StatusCode::NOT_IMPLEMENTED,
            "bootstrap_unconfigured",
            "table bootstrapper is not configured on this server",
        );
    };
    let table = match state.config_repo.get_table(&name).await {
        Ok(Some(v)) => v.item,
        Ok(None) => {
            return api_error(
                StatusCode::NOT_FOUND,
                "not_found",
                format!("table '{name}' not found"),
            );
        }
        Err(e) => return map_core_error(e),
    };
    let source = match state.config_repo.get_source(&table.source).await {
        Ok(opt) => opt.map(|v| v.item),
        Err(e) => return map_core_error(e),
    };
    match bootstrapper.bootstrap(&table, source.as_ref()).await {
        Ok(status) => {
            let _ = state
                .config_repo
                .put_table_bootstrap(&table.name, &status)
                .await;
            write_audit(
                state.audit.as_ref(),
                &auth,
                "table.bootstrap",
                &table.name,
                None,
                Some(serde_json::to_value(&status).unwrap_or(Value::Null)),
                "ok",
            )
            .await;
            (StatusCode::OK, Json(status)).into_response()
        }
        Err(e) => {
            let err_status = TableBootstrapStatus::from_error(e.to_string(), Utc::now());
            let _ = state
                .config_repo
                .put_table_bootstrap(&table.name, &err_status)
                .await;
            write_audit(
                state.audit.as_ref(),
                &auth,
                "table.bootstrap",
                &table.name,
                None,
                Some(serde_json::to_value(&err_status).unwrap_or(Value::Null)),
                "error",
            )
            .await;
            map_core_error(e)
        }
    }
}

/// Why a capture-mode change of `current` to `next` is refused, if it is.
pub fn cdc_capture_change_error(
    current: &SyncTableConfig,
    next: &dse_core::CdcCaptureSpec,
) -> Option<String> {
    use dse_core::CdcCaptureMode;
    if current.mode != "cdc" {
        return Some(format!(
            "table '{}' is mode '{}'; a capture mode applies to cdc tables only",
            current.name, current.mode
        ));
    }
    if let Err(e) = next.validate() {
        return Some(e.to_string());
    }
    if current.cdc_capture.mode == CdcCaptureMode::Time && next.mode == CdcCaptureMode::Serial {
        return Some(format!(
            "table '{}' cannot switch from time capture back to serial; run DataInit with a \
             serial queue table instead",
            current.name
        ));
    }
    None
}

/// Body of `POST /api/v1/tables/{name}/cdc-capture`: the capture settings plus the reason a
/// change that needs two-person approval is filed with.
#[derive(Debug, Deserialize)]
pub struct ApiCdcCaptureRequest {
    #[serde(flatten)]
    pub capture: dse_core::CdcCaptureSpec,
    #[serde(default)]
    pub reason: Option<String>,
    /// Set `accept_dst_fallback_risk` with the change (identity-level: needs approval).
    #[serde(default)]
    pub accept_dst_fallback_risk: Option<bool>,
    /// Set `accept_tied_order_risk` with the change (identity-level: needs approval).
    #[serde(default)]
    pub accept_tied_order_risk: Option<bool>,
}

/// Set a CDC table's capture mode and time-capture knobs.
///
/// - Switching to time capture (or changing its settings) runs the bootstrap preflight with
///   the new settings first (the queue table has a created-at index, the Doris log has
///   `cdc_rowid`; a log without it must get the gated add-missing first) and refuses on
///   failure.
/// - A change of the mode or `scn_column`, or a smaller `settle_window_secs`, is identity-level
///   (`identity_changes`): it is filed as an `UpdateTableIdentity` approval (202 with the
///   request) and applied when a second person approves. Other tuning applies directly (200).
/// - The running CDC stream notices the change within `config_watch_interval` (30 s) and
///   restarts itself from its checkpoint (serial to time = rebaseline; see
///   docs/cdc-time-capture.md section 7.11).
async fn api_tables_cdc_capture(
    State(state): State<AppState>,
    Path(name): Path<String>,
    headers: HeaderMap,
    Json(body): Json<ApiCdcCaptureRequest>,
) -> Response {
    let auth = match require_api_auth(
        &state,
        &headers,
        "POST",
        "/api/v1/tables/{name}/cdc-capture",
    )
    .await
    {
        Ok(u) => u,
        Err(resp) => return resp,
    };
    if let Err(resp) = require_api_perm(auth.role.can_operate()) {
        return resp;
    }
    let current = match state.config_repo.get_table(&name).await {
        Ok(Some(v)) => v,
        Ok(None) => {
            return api_error(
                StatusCode::NOT_FOUND,
                "not_found",
                format!("table '{name}' not found"),
            );
        }
        Err(e) => return map_core_error(e),
    };
    let table = current.item.clone();
    if let Some(msg) = cdc_capture_change_error(&table, &body.capture) {
        return api_error(StatusCode::BAD_REQUEST, "invalid_input", msg);
    }
    let mut next = table.clone();
    next.cdc_capture = body.capture;
    if let Some(accept) = body.accept_dst_fallback_risk {
        next.accept_dst_fallback_risk = accept;
    }
    if let Some(accept) = body.accept_tied_order_risk {
        next.accept_tied_order_risk = accept;
    }
    if next == table {
        let item = build_api_table(&state, current.version, table, Utc::now()).await;
        return (StatusCode::OK, Json(item)).into_response();
    }
    if next.is_time_capture() {
        let Some(ref bootstrapper) = state.bootstrapper else {
            return api_error(
                StatusCode::NOT_IMPLEMENTED,
                "bootstrap_unconfigured",
                "time capture needs the bootstrap preflight; the table bootstrapper is not \
                 configured on this server",
            );
        };
        let source = match state.config_repo.get_source(&next.source).await {
            Ok(opt) => opt.map(|v| v.item),
            Err(e) => return map_core_error(e),
        };
        if let Err(e) = bootstrapper.bootstrap(&next, source.as_ref()).await {
            return api_error(
                StatusCode::CONFLICT,
                "preflight_failed",
                format!("time capture preflight failed for '{name}': {e}"),
            );
        }
    }
    if !crate::models::identity_changes(&table, &next).is_empty() {
        // Same rule as `identity-change`: filing an approval needs a self-minted token.
        if let Err(resp) = require_self_minted(&auth) {
            return resp;
        }
        let reason = body.reason.as_deref().map(str::trim).unwrap_or("");
        if reason.is_empty() {
            return api_error(
                StatusCode::BAD_REQUEST,
                "invalid_input",
                "this capture change needs two-person approval; give a reason".to_string(),
            );
        }
        return match state
            .approvals
            .request_identity_change(&auth.username, auth.role, &current, next, reason)
            .await
        {
            Ok(req) => (StatusCode::ACCEPTED, Json::<ApprovalRequest>(req)).into_response(),
            Err(e) => map_core_error(e),
        };
    }
    match state
        .config_repo
        .put_table(next, Some(current.version))
        .await
    {
        Ok(saved) => {
            write_audit(
                state.audit.as_ref(),
                &auth,
                "table.cdc_capture",
                &saved.item.name,
                serde_json::to_value(&table.cdc_capture).ok(),
                serde_json::to_value(&saved.item.cdc_capture).ok(),
                "ok",
            )
            .await;
            let item = build_api_table(&state, saved.version, saved.item, Utc::now()).await;
            (StatusCode::OK, Json(item)).into_response()
        }
        Err(e) => map_core_error(e),
    }
}

/// Set a table's per-table tuning (rewind window, flush rows/bytes, poll interval, chunk method
/// and column, batch-incremental overlap). The body is the whole [`dse_core::TableTuning`]: a
/// field that is absent returns to the worker default. Single-operator (not identity-level).
/// Running streams pick it up within `config_watch_interval` without a restart (poll interval)
/// or with a checkpoint restart (flush size); DataInit, Full and BatchIncr read it when they
/// start. Audited as `table.tuning`.
async fn api_tables_tuning(
    State(state): State<AppState>,
    Path(name): Path<String>,
    method: Method,
    headers: HeaderMap,
    Json(body): Json<dse_core::TableTuning>,
) -> Response {
    let auth = match require_api_auth(
        &state,
        &headers,
        method.as_str(),
        "/api/v1/tables/{name}/tuning",
    )
    .await
    {
        Ok(u) => u,
        Err(resp) => return resp,
    };
    if let Err(resp) = require_api_perm(auth.role.can_operate()) {
        return resp;
    }
    let current = match state.config_repo.get_table(&name).await {
        Ok(Some(v)) => v,
        Ok(None) => {
            return api_error(
                StatusCode::NOT_FOUND,
                "not_found",
                format!("table '{name}' not found"),
            );
        }
        Err(e) => return map_core_error(e),
    };
    if let Err(e) = body.validate() {
        return api_error(StatusCode::BAD_REQUEST, "invalid_input", e.to_string());
    }
    let table = current.item.clone();
    let mut next = table.clone();
    next.tuning = body;
    if next == table {
        let item = build_api_table(&state, current.version, table, Utc::now()).await;
        return (StatusCode::OK, Json(item)).into_response();
    }
    match state
        .config_repo
        .put_table(next, Some(current.version))
        .await
    {
        Ok(saved) => {
            write_audit(
                state.audit.as_ref(),
                &auth,
                "table.tuning",
                &saved.item.name,
                serde_json::to_value(&table.tuning).ok(),
                serde_json::to_value(&saved.item.tuning).ok(),
                "ok",
            )
            .await;
            let item = build_api_table(&state, saved.version, saved.item, Utc::now()).await;
            (StatusCode::OK, Json(item)).into_response()
        }
        Err(e) => map_core_error(e),
    }
}

/// Query of `GET /api/v1/tables/{name}/migrate-plan`: the time-capture knobs to plan for.
#[derive(Debug, Default, Deserialize)]
pub struct ApiMigratePlanQuery {
    pub settle_window_secs: Option<u64>,
    pub sweep_interval_secs: Option<u64>,
    pub safety_lag_ms: Option<u64>,
    pub max_span_secs: Option<u64>,
    pub scn_column: Option<String>,
}

/// Dry run of moving a serial CDC table to time capture (docs/runbook.md section 7): the
/// preflight of the `cdc-capture` setter (it only reads), the serial position, and the ordered
/// steps with their commands. Changes nothing and files no approval.
async fn api_tables_migrate_plan(
    State(state): State<AppState>,
    Path(name): Path<String>,
    Query(q): Query<ApiMigratePlanQuery>,
    headers: HeaderMap,
) -> Response {
    let auth = match require_api_auth(
        &state,
        &headers,
        "GET",
        "/api/v1/tables/{name}/migrate-plan",
    )
    .await
    {
        Ok(u) => u,
        Err(resp) => return resp,
    };
    if let Err(resp) = require_api_perm(auth.role.can_operate()) {
        return resp;
    }
    let current = match state.config_repo.get_table(&name).await {
        Ok(Some(v)) => v,
        Ok(None) => {
            return api_error(
                StatusCode::NOT_FOUND,
                "not_found",
                format!("table '{name}' not found"),
            );
        }
        Err(e) => return map_core_error(e),
    };
    let table = current.item;
    let target = dse_core::CdcCaptureSpec {
        mode: dse_core::CdcCaptureMode::Time,
        settle_window_secs: q.settle_window_secs,
        sweep_interval_secs: q.sweep_interval_secs,
        safety_lag_ms: q.safety_lag_ms,
        max_span_secs: q.max_span_secs,
        scn_column: q.scn_column,
    };
    let cp = state.state_store.load(&table.name).await.ok().flatten();
    let suspect_ms = state.config_repo.hole_suspect_after_ms(&table.source).await;
    let summary = CheckpointSummary::from_checkpoint(cp.as_ref(), Utc::now(), suspect_ms);
    // Only a serial cdc table with valid settings reaches the (read-only) preflight.
    let preflight = if table.mode == "cdc"
        && table.cdc_capture.mode == dse_core::CdcCaptureMode::Serial
        && target.validate().is_ok()
    {
        match state.bootstrapper {
            None => crate::migrate_plan::Preflight::Unavailable,
            Some(ref bootstrapper) => {
                let source = match state.config_repo.get_source(&table.source).await {
                    Ok(opt) => opt.map(|v| v.item),
                    Err(e) => return map_core_error(e),
                };
                let mut next = table.clone();
                next.cdc_capture = target.clone();
                match bootstrapper.time_preflight(&next, source.as_ref()).await {
                    Ok(items) => crate::migrate_plan::Preflight::Items(items),
                    Err(e) => crate::migrate_plan::Preflight::Failed(e.to_string()),
                }
            }
        }
    } else {
        crate::migrate_plan::Preflight::Passed
    };
    let plan = crate::migrate_plan::build_plan(&table, &target, &summary, &preflight);
    (StatusCode::OK, Json(plan)).into_response()
}

async fn api_schedules_create(
    State(state): State<AppState>,
    headers: HeaderMap,
    Json(body): Json<ScheduleConfig>,
) -> Response {
    let auth = match require_api_auth(&state, &headers, "POST", "/api/v1/schedules").await {
        Ok(u) => u,
        Err(resp) => return resp,
    };
    if let Err(resp) = require_api_perm(auth.role.can_operate()) {
        return resp;
    }
    if let Err(e) = body.validate() {
        return map_core_error(e);
    }
    match state.config_repo.put_schedule(body, None).await {
        Ok(saved) => {
            write_audit(
                state.audit.as_ref(),
                &auth,
                "schedule.create",
                &saved.item.name,
                None,
                Some(serde_json::to_value(&saved.item).unwrap_or(Value::Null)),
                "ok",
            )
            .await;
            let next_fires = saved.item.next_five_fires(Utc::now()).unwrap_or_default();
            (
                StatusCode::CREATED,
                Json(ApiSchedule {
                    version: saved.version,
                    schedule: saved.item,
                    next_fires,
                }),
            )
                .into_response()
        }
        Err(e) => map_core_error(e),
    }
}

async fn api_approvals_submit(
    State(state): State<AppState>,
    headers: HeaderMap,
    Json(body): Json<ApiSubmitApprovalRequest>,
) -> Response {
    let auth = match require_api_auth(&state, &headers, "POST", "/api/v1/approvals").await {
        Ok(u) => u,
        Err(resp) => return resp,
    };
    if let Err(resp) = require_api_perm(auth.role.can_operate()) {
        return resp;
    }
    if let Err(resp) = require_self_minted(&auth) {
        return resp;
    }
    let action = match DangerousAction::parse(&body.action) {
        Ok(a) => a,
        Err(e) => return map_core_error(e),
    };
    // A Replay's start is checked against the purge guard by ApprovalService::request.
    let params = body.params.unwrap_or_else(|| json!({}));
    match state
        .approvals
        .request(
            &auth.username,
            auth.role,
            action,
            &body.target_table,
            params,
            &body.reason,
        )
        .await
    {
        Ok(req) => (StatusCode::CREATED, Json::<ApprovalRequest>(req)).into_response(),
        Err(e) => map_core_error(e),
    }
}

async fn api_users_create(
    State(state): State<AppState>,
    headers: HeaderMap,
    Json(body): Json<ApiCreateUserRequest>,
) -> Response {
    let auth = match require_api_auth(&state, &headers, "POST", "/api/v1/users").await {
        Ok(u) => u,
        Err(resp) => return resp,
    };
    if let Err(resp) = require_api_perm(auth.role.can_admin()) {
        return resp;
    }
    let role = match Role::parse(&body.role) {
        Ok(r) => r,
        Err(e) => return map_core_error(e),
    };
    // Fail closed: record the audit row before creating the account.
    if audit_strict(
        state.audit.as_ref(),
        &auth,
        "user.create",
        body.username.trim(),
        None,
        Some(json!({"username": body.username.trim(), "role": role.as_str()})),
        "ok",
    )
    .await
    .is_err()
    {
        return audit_unavailable();
    }
    match state
        .users
        .create_user(&body.username, &body.password, role)
        .await
    {
        Ok(created) => (StatusCode::CREATED, Json::<PublicUser>(created)).into_response(),
        Err(e) => {
            write_audit(
                state.audit.as_ref(),
                &auth,
                "user.create",
                body.username.trim(),
                None,
                None,
                &format!("failed:{e}"),
            )
            .await;
            map_core_error(e)
        }
    }
}

// ---------------------------------------------------------------------------
// Self-service table sync requests API
// ---------------------------------------------------------------------------

#[derive(Debug, Default, Deserialize)]
struct ApiRequestsListQuery {
    #[serde(default)]
    status: Option<String>,
    #[serde(default)]
    source: Option<String>,
    #[serde(default)]
    requester: Option<String>,
    #[serde(default)]
    mine_only: Option<bool>,
}

#[derive(Debug, Default, Deserialize)]
struct ApiRequestRejectBody {
    #[serde(default)]
    review_note: Option<String>,
}

#[derive(Debug, Deserialize)]
struct ApiRequestConvertBody {
    table: SyncTableConfig,
    #[serde(default)]
    review_note: Option<String>,
}

async fn api_requests_list(
    State(state): State<AppState>,
    headers: HeaderMap,
    axum::extract::Query(query): axum::extract::Query<ApiRequestsListQuery>,
) -> Response {
    let auth = match require_api_auth(&state, &headers, "GET", "/api/v1/requests").await {
        Ok(u) => u,
        Err(resp) => return resp,
    };
    let status = match query
        .status
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
    {
        Some(raw) => match crate::table_request::TableRequestStatus::parse(raw) {
            Ok(st) => Some(st),
            Err(e) => return map_core_error(e),
        },
        None => None,
    };
    let filter = crate::table_request::TableRequestFilter {
        status,
        source: query.source,
        requester: query.requester,
        mine_only: query.mine_only.unwrap_or(false),
    };
    match state
        .table_requests
        .list(&auth.username, auth.role, &filter)
        .await
    {
        Ok(items) => Json(json!({ "items": items })).into_response(),
        Err(e) => map_core_error(e),
    }
}

async fn api_requests_create(
    State(state): State<AppState>,
    headers: HeaderMap,
    Json(body): Json<crate::table_request::NewTableRequest>,
) -> Response {
    let auth = match require_api_auth(&state, &headers, "POST", "/api/v1/requests").await {
        Ok(u) => u,
        Err(resp) => return resp,
    };
    match state
        .table_requests
        .submit(&auth.username, auth.role, body)
        .await
    {
        Ok(req) => {
            state.notify_table_request_submitted(&req);
            (StatusCode::CREATED, Json(req)).into_response()
        }
        Err(e) => map_core_error(e),
    }
}

async fn api_requests_show(
    State(state): State<AppState>,
    Path(id): Path<u64>,
    headers: HeaderMap,
) -> Response {
    let auth = match require_api_auth(&state, &headers, "GET", "/api/v1/requests/{id}").await {
        Ok(u) => u,
        Err(resp) => return resp,
    };
    let req = match state.table_requests.get(id).await {
        Ok(Some(r)) => r,
        Ok(None) => return api_error(StatusCode::NOT_FOUND, "not_found", "request not found"),
        Err(e) => return map_core_error(e),
    };
    if !auth.role.can_operate() && !req.is_owned_by(&auth.username) {
        return api_error(
            StatusCode::FORBIDDEN,
            "forbidden",
            "you may only view your own table requests",
        );
    }
    let preflight = if auth.role.can_operate() {
        state.table_requests.cached_preflight(id).await
    } else {
        None
    };
    Json(json!({
        "request": req,
        "preflight": preflight,
    }))
    .into_response()
}

async fn api_requests_withdraw(
    State(state): State<AppState>,
    Path(id): Path<u64>,
    headers: HeaderMap,
) -> Response {
    let auth =
        match require_api_auth(&state, &headers, "POST", "/api/v1/requests/{id}/withdraw").await {
            Ok(u) => u,
            Err(resp) => return resp,
        };
    let existing = match state.table_requests.get(id).await {
        Ok(Some(r)) => r,
        Ok(None) => return api_error(StatusCode::NOT_FOUND, "not_found", "request not found"),
        Err(e) => return map_core_error(e),
    };
    if !existing.is_owned_by(&auth.username) {
        return api_error(
            StatusCode::FORBIDDEN,
            "forbidden",
            "only the requester may withdraw this request",
        );
    }
    match state
        .table_requests
        .withdraw(id, &auth.username, auth.role)
        .await
    {
        Ok(req) => Json(req).into_response(),
        Err(e) => map_core_error(e),
    }
}

async fn api_requests_reject(
    State(state): State<AppState>,
    Path(id): Path<u64>,
    headers: HeaderMap,
    body: Option<Json<ApiRequestRejectBody>>,
) -> Response {
    let auth =
        match require_api_auth(&state, &headers, "POST", "/api/v1/requests/{id}/reject").await {
            Ok(u) => u,
            Err(resp) => return resp,
        };
    if let Err(resp) = require_api_perm(auth.role.can_operate()) {
        return resp;
    }
    let note = body.and_then(|Json(b)| b.review_note);
    match state
        .table_requests
        .reject(id, &auth.username, auth.role, note.as_deref())
        .await
    {
        Ok(req) => Json(req).into_response(),
        Err(e) => map_core_error(e),
    }
}

async fn api_requests_preflight(
    State(state): State<AppState>,
    Path(id): Path<u64>,
    headers: HeaderMap,
) -> Response {
    let auth =
        match require_api_auth(&state, &headers, "POST", "/api/v1/requests/{id}/preflight").await {
            Ok(u) => u,
            Err(resp) => return resp,
        };
    if let Err(resp) = require_api_perm(auth.role.can_operate()) {
        return resp;
    }
    match state
        .table_requests
        .run_preflight(id, &auth.username, auth.role)
        .await
    {
        Ok(pf) => Json(pf).into_response(),
        Err(Error::Busy) => api_error(
            StatusCode::TOO_MANY_REQUESTS,
            "rate_limited",
            "preflight rate limit exceeded; retry shortly",
        ),
        Err(e) => map_core_error(e),
    }
}

async fn api_requests_convert(
    State(state): State<AppState>,
    Path(id): Path<u64>,
    headers: HeaderMap,
    Json(body): Json<ApiRequestConvertBody>,
) -> Response {
    let auth =
        match require_api_auth(&state, &headers, "POST", "/api/v1/requests/{id}/convert").await {
            Ok(u) => u,
            Err(resp) => return resp,
        };
    if let Err(resp) = require_api_perm(auth.role.can_operate()) {
        return resp;
    }
    if let Err(e) = state
        .table_requests
        .begin_convert(id, &auth.username, auth.role, body.review_note.as_deref())
        .await
    {
        return map_core_error(e);
    }
    let table_name = body.table.name.clone();
    let created_table = match create_sync_table_via_api(
        &state,
        &auth,
        body.table,
        &format!("initial table binding (converted from request #{id})"),
        true,
    )
    .await
    {
        Ok(t) => t,
        Err(resp) => {
            state.table_requests.abort_convert(id, &auth.username).await;
            return resp;
        }
    };
    match state
        .table_requests
        .mark_created(
            id,
            &auth.username,
            auth.role,
            &table_name,
            body.review_note.as_deref(),
        )
        .await
    {
        Ok(req) => (
            StatusCode::CREATED,
            Json(json!({
                "request": req,
                "table": created_table,
            })),
        )
            .into_response(),
        Err(e) => map_core_error(e),
    }
}

#[cfg(test)]
mod add_missing_tests {
    use super::add_missing_job_params;

    #[test]
    fn add_missing_params_are_the_rename_job_contract() {
        let v = add_missing_job_params(3).unwrap();
        assert_eq!(
            v,
            serde_json::json!({"expected_version": 3, "target": "add_missing"})
        );
        let p: dse_jobs::RenameMetaColumnsParams = serde_json::from_value(v).unwrap();
        assert_eq!(p.to_version(), 4);
        assert_eq!(p.target, dse_jobs::MetaRenameTarget::AddMissing);
    }
}

#[cfg(test)]
mod cdc_capture_tests {
    use super::cdc_capture_change_error;
    use crate::models::SyncTableConfig;
    use dse_core::CdcCaptureSpec;
    use dse_core::meta_columns::MetaColumnNames;

    fn table(mode: &str) -> SyncTableConfig {
        SyncTableConfig {
            name: "lot_hist".into(),
            source: "ora_mfga".into(),
            mode: mode.into(),
            src_table: "MFGA.LOT_HIST".into(),
            cdc_table: Some("MFGA.LOT_HIST_CDC".into()),
            uk_cols: vec!["LOT_ID".into()],
            seq_column: Some("UPDATED_AT".into()),
            group_commit: "off".into(),
            two_phase_commit: false,
            paused: false,
            source_columns: vec![],
            meta_columns: MetaColumnNames::defaults(),
            meta_columns_version: 1,
            max_wait_ms: None,
            tuning: Default::default(),
            cdc_capture: CdcCaptureSpec::default(),
            accept_dst_fallback_risk: false,
            accept_tied_order_risk: false,
            accept_late_commit_risk: false,
            layout: Default::default(),
            number_overrides: Default::default(),
            key_reconcile: Default::default(),
        }
    }

    #[test]
    fn capture_change_rules() {
        let serial = table("cdc");
        assert_eq!(
            cdc_capture_change_error(&serial, &CdcCaptureSpec::time()),
            None
        );
        let mut bad = CdcCaptureSpec::time();
        bad.settle_window_secs = Some(90);
        assert!(cdc_capture_change_error(&serial, &bad).is_some());
        let incr = table("batch_incr");
        assert!(
            cdc_capture_change_error(&incr, &CdcCaptureSpec::time())
                .unwrap()
                .contains("cdc tables only")
        );
        let mut time = table("cdc");
        time.cdc_capture = CdcCaptureSpec::time();
        let mut knobs = CdcCaptureSpec::time();
        knobs.sweep_interval_secs = Some(30);
        assert_eq!(cdc_capture_change_error(&time, &knobs), None);
        assert!(
            cdc_capture_change_error(&time, &CdcCaptureSpec::default())
                .unwrap()
                .contains("back to serial")
        );
    }
}
