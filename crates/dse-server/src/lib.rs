//! `dse-server` — Web console and HTTP API for `data-sync-engine`.
//!
//! Provides:
//! - Configurable storage backends via [`StoreBundle`] (`local` using `dse-coord-local` +
//!   in-memory stores, or `pg` using `dse-coord-pg` + `dse-state-pg` + PostgreSQL append-only
//!   `dse_audit`, `dse_approval`, and hashed-token `dse_session` tables)
//! - Axum + Askama bilingual (`zh-TW` / `en`) console with embedded Bootstrap 5.3 assets
//! - Argon2id password authentication, HMAC-signed `HttpOnly; SameSite=Lax` cookies backed by
//!   [`SessionStore`] (`InMemorySessionStore` / `PgSessionStore`), CSRF verification on every
//!   `POST`, login lockout rate limiting, and explicit first-admin bootstrap
//! - 4-role RBAC (`viewer`, `operator`, `approver`, `admin`) enforced on every route
//! - Append-only [`AuditStore`] trait (`InMemoryAuditStore`, `PgAuditStore`)
//! - Two-person approval workflow (`DataInit`, `SwitchSource`, `Replay`, `Purge`) with pre-submit
//!   impact preview, backed by [`ApprovalStore`] (`InMemoryApprovalStore`, `PgApprovalStore`), plus
//!   admin-only emergency single-person execution flagged in audit
//! - Read-only Overview checkpoints (`StateStore` + `dse_core::traits::RuntimeInspector`),
//!   `/jobs` (`WorkQueue` + leases), and `/cluster` (leader + `WorkerRegistry` heartbeats)
//! - `/healthz` and Prometheus `/metrics`

pub mod api;
pub mod approval;
pub mod audit;
pub mod auth;
pub mod bootstrap;
pub mod dq_view;
pub mod i18n;
pub mod meta;
pub mod metrics;
pub mod migrate_plan;
pub mod models;
pub mod notify;
pub mod oidc;
pub mod purge_preview;
pub mod replay_estimate;
pub mod store_select;
pub mod stores;
pub mod table_request;
pub mod tokens;
pub mod web;

pub use api::{
    ApiApprovalDecision, ApiCheckpointStatus, ApiClusterResponse, ApiConfigBundle,
    ApiConfigDiffItem, ApiConfigImportRequest, ApiConfigImportResponse, ApiCreateTokenRequest,
    ApiCreateUserRequest, ApiErrorBody, ApiJobsResponse, ApiLease, ApiMetaProfileResponse,
    ApiMetaRenameRequest, ApiMetaTableResponse, ApiMetaUpdateProfileRequest,
    ApiNotificationChannel, ApiReplayRequest, ApiSchedule, ApiScheduleRunResponse, ApiSource,
    ApiSubmitApprovalRequest, ApiTable, ApiWorkItem, ApiWorker,
};
pub use approval::{
    ApprovalPreview, ApprovalRequest, ApprovalService, ApprovalStatus, ApprovalStore,
    DangerousAction, InMemoryApprovalStore,
};
pub use audit::{AuditEntry, AuditStore, InMemoryAuditStore};
pub use auth::{
    CSRF_COOKIE_NAME, DEFAULT_LOGIN_LIMITER_MAX_KEYS, InMemorySessionStore, LANG_COOKIE_NAME,
    LoginRateLimiter, PublicUser, Role, SESSION_COOKIE_NAME, Session, SessionManager,
    SessionPruneConfig, SessionPrunerHandle, SessionRecord, SessionStore, UserService,
    generate_signing_key, hash_password, hash_session_token, login_limit_key, verify_password,
};
pub use bootstrap::{
    PipelineTableBootstrapper, TableBootstrapStatus, TableBootstrapper, table_spec_for_config,
};
pub use i18n::{Lang, Strings};
pub use meta::{
    ConfigMetaRevisionStore, LocalMetaRevisionStore, MetaColumnEntryView, MetaRenameChange,
    MetaRenamePreview, MetaRevisionStore, PgMetaRevisionStore, apply_override_pairs,
    build_column_views, creation_only_reason, format_overrides_lines, is_renamable_after_creation,
    parse_overrides_text, validate_table_rename,
};
pub use metrics::Metrics;
pub use models::{
    CheckpointSummary, ConfigRepo, DEFAULT_HOLE_SUSPECT_AFTER_MS, KeyReconcileSpec,
    NotificationChannelConfig, ScheduleConfig, SourceConfig, SyncTableConfig, Versioned,
    identity_changes, redact_url_to_origin, requires_approval,
};
pub use notify::NotificationDispatcher;
pub use oidc::{OidcClient, OidcConfig};
pub use purge_preview::{
    ComputedPurgePreview, DorisPreviewer, PurgePreviewService, PurgePreviewer, check_not_widened,
};
pub use stores::{
    DorisStateSettings, PgApiTokenStore, PgApprovalStore, PgAuditStore, PgSessionStore,
    S3StateSettings, StateStoreConfig, StateStoreMode, StoreBundle, StoreConfig, StoreMode,
    run_console_migrations,
};
pub use table_request::{
    DesiredSyncMode, MAX_BUSINESS_REASON_CHARS, MAX_OPEN_REQUESTS_PER_REQUESTER,
    MAX_OPEN_REQUESTS_TOTAL, NewTableRequest, OraclePreflightRunner, PREFLIGHT_CACHE_TTL_SECS,
    PreflightResult, TablePreflightRunner, TableRequest, TableRequestFilter, TableRequestService,
    TableRequestStatus,
};
pub use tokens::{
    API_TOKEN_PREFIX, ApiTokenConfig, ApiTokenRecord, ApiTokenService, ApiTokenStore, ApiTokenView,
    CreatedApiToken, DEFAULT_TOKEN_MAX_TTL_DAYS, DEFAULT_TOKEN_TTL_DAYS, InMemoryApiTokenStore,
};
pub use web::{AppState, DEFAULT_METRICS_REFRESH, build_router, resolve_cookie_secure};
