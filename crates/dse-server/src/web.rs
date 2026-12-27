//! Axum HTTP router, Askama HTML views, embedded static assets, RBAC & CSRF enforcement,
//! `/healthz`, and `/metrics`.

use crate::approval::{ApprovalPreview, ApprovalService, ApprovalStatus, DangerousAction};
use crate::audit::{AuditEntry, AuditStore};
use crate::auth::{
    CSRF_COOKIE_NAME, LANG_COOKIE_NAME, LoginRateLimiter, Role, SESSION_COOKIE_NAME, Session,
    SessionManager, UserService, constant_time_eq, get_cookie, login_limit_key, random_hex,
};
use crate::bootstrap::{TableBootstrapStatus, TableBootstrapper};
use crate::i18n::{Lang, Strings};
use crate::meta::{
    MetaRevisionStore, build_column_views, format_overrides_lines, parse_overrides_text,
    validate_table_rename,
};
use crate::metrics::{Metrics, RuntimeMetricsSnapshot, TableMetricRow};
use crate::models::{
    CheckpointSummary, ConfigRepo, DEFAULT_HOLE_SUSPECT_AFTER_MS, NotificationChannelConfig,
    ScheduleConfig, SourceConfig, SyncTableConfig,
};
use crate::notify::NotificationDispatcher;
use crate::purge_preview::ComputedPurgePreview;
use crate::stores::{StoreBundle, StoreMode};
use crate::table_request::{
    DesiredSyncMode, NewTableRequest, OraclePreflightRunner, PreflightResult, TableRequest,
    TableRequestFilter, TableRequestService, TableRequestStatus,
};
use crate::tokens::{ApiTokenConfig, ApiTokenService};
use askama::Template;
use axum::Extension;
use axum::Router;
use axum::extract::{ConnectInfo, Form, MatchedPath, Path, Query, Request, State};
use axum::http::{HeaderMap, HeaderValue, StatusCode, header};
use axum::middleware::{self, Next};
use axum::response::{Html, IntoResponse, Redirect, Response};
use axum::routing::{get, post};
use chrono::{DateTime, Utc};
use dse_core::meta_columns::MetaColumnNamesRevision;
use dse_core::traits::{
    LeaderElection, LeaseInfo, LeaseStore, RuntimeInspector, SecretProvider, StateStore,
    WorkItemInfo, WorkQueue, WorkerRecord, WorkerRegistry,
};
use dse_core::{Error, SplitPayload};
use dse_jobs::JobSpec;
use dse_ops::{AlertKind, AlertLang, ChainSecretProvider};
use serde::Deserialize;
use serde_json::{Value, json};
use std::collections::BTreeSet;
use std::net::SocketAddr;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

const STATIC_BOOTSTRAP_CSS: &[u8] = include_bytes!("../static/bootstrap.min.css");
const STATIC_BOOTSTRAP_JS: &[u8] = include_bytes!("../static/bootstrap.bundle.min.js");
const STATIC_APP_CSS: &[u8] = include_bytes!("../static/app.css");
const STATIC_APP_JS: &[u8] = include_bytes!("../static/app.js");
const STATIC_FAVICON_SVG: &[u8] = include_bytes!("../static/favicon.svg");

const CSP_HEADER: &str =
    "default-src 'self'; style-src 'self'; script-src 'self'; img-src 'self' data:";

/// Shared application state for the console HTTP server.
#[derive(Clone)]
pub struct AppState {
    pub store_mode: StoreMode,
    pub config_repo: ConfigRepo,
    pub state_store: Arc<dyn StateStore>,
    pub lease_store: Arc<dyn LeaseStore>,
    pub leader_election: Arc<dyn LeaderElection>,
    pub work_queue: Arc<dyn WorkQueue>,
    pub worker_registry: Arc<dyn WorkerRegistry>,
    pub inspector: Arc<dyn RuntimeInspector>,
    pub meta_revisions: Arc<dyn MetaRevisionStore>,
    pub users: UserService,
    pub approvals: ApprovalService,
    pub table_requests: TableRequestService,
    pub notifications: NotificationDispatcher,
    pub audit: Arc<dyn AuditStore>,
    pub sessions: SessionManager,
    pub tokens: ApiTokenService,
    pub rate_limiter: LoginRateLimiter,
    pub metrics: Arc<Metrics>,
    pub bootstrapper: Option<Arc<dyn TableBootstrapper>>,
    /// Add `Secure` to every cookie the console sets (see [`resolve_cookie_secure`]).
    pub cookie_secure: bool,
    /// OIDC single sign-on, when configured.
    pub oidc: Option<crate::oidc::OidcClient>,
    /// Minimum time between two runtime scans behind `/metrics`; scrapes in between are served
    /// from the cached snapshot.
    pub metrics_refresh: Duration,
    metrics_cache: MetricsCache,
    manual_run_seq: Arc<AtomicU64>,
    /// Estimates a Replay's affected rows from the Doris log (and the log database).
    pub replay_estimator: Option<(Arc<dyn crate::replay_estimate::ReplayEstimator>, String)>,
}

/// Last runtime snapshot served by `/metrics` and when it was taken.
type MetricsCache =
    Arc<tokio::sync::Mutex<Option<(std::time::Instant, Arc<RuntimeMetricsSnapshot>)>>>;

/// Default refresh interval of the cached `/metrics` runtime snapshot.
pub const DEFAULT_METRICS_REFRESH: Duration = Duration::from_secs(15);

/// Decide whether cookies get the `Secure` attribute. An explicit `DSE_COOKIE_SECURE`
/// (`true`/`false`, `1`/`0`, `yes`/`no`, `on`/`off`) wins; otherwise it is on exactly when the
/// public URL (`DSE_PUBLIC_URL`) is `https://`.
pub fn resolve_cookie_secure(
    flag: Option<&str>,
    public_url: Option<&str>,
) -> std::result::Result<bool, String> {
    if let Some(raw) = flag.map(str::trim).filter(|s| !s.is_empty()) {
        return match raw.to_ascii_lowercase().as_str() {
            "1" | "true" | "yes" | "on" => Ok(true),
            "0" | "false" | "no" | "off" => Ok(false),
            _ => Err(format!(
                "invalid DSE_COOKIE_SECURE '{raw}' (expected true or false)"
            )),
        };
    }
    Ok(public_url
        .map(|u| u.trim().to_ascii_lowercase().starts_with("https://"))
        .unwrap_or(false))
}

impl AppState {
    /// Construct an [`AppState`] from a [`StoreBundle`] (`local` or `pg`) with default
    /// session TTL (8h) and login lockout (5 failures in 15m triggers a 15m lockout).
    pub fn from_bundle(bundle: StoreBundle, signing_key: Vec<u8>) -> Self {
        Self::from_bundle_with_options(
            bundle,
            signing_key,
            Duration::from_secs(8 * 3600),
            LoginRateLimiter::new(
                5,
                Duration::from_secs(15 * 60),
                Duration::from_secs(15 * 60),
            ),
        )
    }

    pub fn from_bundle_with_options(
        bundle: StoreBundle,
        signing_key: Vec<u8>,
        session_ttl: Duration,
        rate_limiter: LoginRateLimiter,
    ) -> Self {
        Self::from_bundle_full(
            bundle,
            signing_key,
            session_ttl,
            rate_limiter,
            ApiTokenConfig::default(),
        )
    }

    pub fn from_bundle_full(
        bundle: StoreBundle,
        signing_key: Vec<u8>,
        session_ttl: Duration,
        rate_limiter: LoginRateLimiter,
        token_cfg: ApiTokenConfig,
    ) -> Self {
        let metrics = Arc::new(Metrics::new());
        let audit_store: Arc<dyn crate::audit::AuditStore> =
            Arc::new(crate::audit::CountingAuditStore::new(
                Arc::clone(&bundle.audit_store),
                Arc::clone(&metrics),
            ));
        let config_repo = ConfigRepo::new(Arc::clone(&bundle.config_store));
        let users = UserService::new(Arc::clone(&bundle.config_store));
        let secrets: Arc<dyn SecretProvider> = Arc::new(ChainSecretProvider::default_standard());
        let notifications = NotificationDispatcher::new(config_repo.clone(), Arc::clone(&secrets));
        let table_requests = TableRequestService::new(
            Arc::clone(&bundle.config_store),
            config_repo.clone(),
            Arc::clone(&audit_store),
            Arc::new(OraclePreflightRunner::new(Arc::clone(&secrets))),
        );
        let approvals = ApprovalService::with_runtime(
            Arc::clone(&bundle.approval_store),
            Arc::clone(&audit_store),
            Arc::clone(&metrics),
            notifications.clone(),
            Arc::clone(&bundle.work_queue),
        )
        .with_config_store(Arc::clone(&bundle.config_store))
        .with_state_store(Arc::clone(&bundle.state_store));
        let sessions = SessionManager::with_store(signing_key, session_ttl, bundle.session_store);
        let tokens = ApiTokenService::new(
            Arc::clone(&bundle.api_token_store),
            Arc::clone(&audit_store),
            token_cfg,
        );
        let seed_seq = u64::try_from(Utc::now().timestamp_millis()).unwrap_or(1) << 12;
        Self {
            store_mode: bundle.mode,
            config_repo,
            state_store: bundle.state_store,
            lease_store: bundle.lease_store,
            leader_election: bundle.leader_election,
            work_queue: bundle.work_queue,
            worker_registry: bundle.worker_registry,
            inspector: bundle.inspector,
            meta_revisions: bundle.meta_revision_store,
            users,
            approvals,
            table_requests,
            notifications,
            audit: audit_store,
            sessions,
            tokens,
            rate_limiter,
            metrics,
            bootstrapper: None,
            cookie_secure: false,
            oidc: None,
            metrics_refresh: DEFAULT_METRICS_REFRESH,
            metrics_cache: Arc::new(tokio::sync::Mutex::new(None)),
            manual_run_seq: Arc::new(AtomicU64::new(seed_seq.max(1))),
            replay_estimator: None,
        }
    }

    /// Show an estimated affected row count in Replay previews (bounded Doris log counts).
    pub fn with_replay_estimator(
        mut self,
        estimator: Arc<dyn crate::replay_estimate::ReplayEstimator>,
        log_db: impl Into<String>,
    ) -> Self {
        self.replay_estimator = Some((estimator, log_db.into()));
        self
    }

    /// Enable OIDC single sign-on.
    pub fn with_oidc(mut self, oidc: crate::oidc::OidcClient) -> Self {
        self.oidc = Some(oidc);
        self
    }

    /// True unless OIDC is configured with local password sign-in disabled.
    pub fn local_login_enabled(&self) -> bool {
        self.oidc
            .as_ref()
            .is_none_or(|o| !o.config().disable_local_login)
    }

    /// Mark every cookie the console sets as `Secure` (send over HTTPS only).
    pub fn with_cookie_secure(mut self, secure: bool) -> Self {
        self.cookie_secure = secure;
        self
    }

    /// Override how often `/metrics` rescans runtime state (default 15 s).
    pub fn with_metrics_refresh(mut self, every: Duration) -> Self {
        self.metrics_refresh = every;
        self
    }

    /// Replace the Oracle preflight runner (primarily for tests).
    pub fn with_preflight_runner(
        mut self,
        runner: Arc<dyn crate::table_request::TablePreflightRunner>,
    ) -> Self {
        self.table_requests = self.table_requests.with_preflight_runner(runner);
        self
    }

    /// Fire-and-forget deduplicated notification when a table sync request is submitted.
    pub(crate) fn notify_table_request_submitted(&self, req: &TableRequest) {
        let notifications = self.notifications.clone();
        let mut event = dse_ops::AlertEvent::custom(
            "table_request.submitted",
            dse_ops::AlertSeverity::Info,
            format!(
                "[DSE] Table sync request #{}: {}.{} ({})",
                req.id, req.oracle_owner, req.oracle_table, req.source
            ),
            format!(
                "Requester: {}\nSource: {}\nTable: {}.{}\nMode hint: {}\nReason: {}",
                req.requester,
                req.source,
                req.oracle_owner,
                req.oracle_table,
                req.desired_mode.as_str(),
                req.business_reason
            ),
        );
        event.dedup_key = format!("table_request:submitted:{}", req.id);
        event.table = Some(req.qualified_src_table());
        tokio::spawn(async move {
            let _ = notifications.dispatch_alert(&event).await;
        });
    }

    pub(crate) fn next_manual_run_id(&self) -> u64 {
        self.manual_run_seq.fetch_add(1, Ordering::Relaxed)
    }

    /// Attach a [`TableBootstrapper`] invoked during table creation to ensure Doris objects and
    /// record layout drift for the `/tables` page.
    pub fn with_bootstrapper(mut self, bootstrapper: Arc<dyn TableBootstrapper>) -> Self {
        self.bootstrapper = Some(bootstrapper);
        self
    }

    /// Compute the real Doris purge preview (cutoff, partitions with row counts, clamp, epoch
    /// scope) when a purge is requested and again when it is approved.
    pub fn with_purge_previewer(
        mut self,
        previewer: Arc<dyn crate::purge_preview::PurgePreviewer>,
        log_db: impl Into<String>,
        raw_db: impl Into<String>,
    ) -> Self {
        let svc = crate::purge_preview::PurgePreviewService::new(
            previewer,
            self.config_repo.clone(),
            Arc::clone(&self.state_store),
            log_db,
            raw_db,
        );
        self.approvals = self.approvals.clone().with_purge_preview(svc);
        self
    }

    /// Replace the [`SecretProvider`] used by notification dispatchers and approval alerts
    /// (useful for injecting custom K8s secret dirs or deterministic test providers).
    pub fn with_secret_provider(mut self, secrets: Arc<dyn SecretProvider>) -> Self {
        let disp = self.notifications.with_secrets(secrets);
        self.approvals.replace_notifier(disp.clone());
        self.notifications = disp;
        self
    }
}

/// Build the complete Axum [`Router`] with all console pages, static assets, `/healthz`,
/// `/metrics`, security headers, and Prometheus HTTP request counters.
pub fn build_router(state: AppState) -> Router {
    Router::new()
        // Observability & embedded static assets
        .route("/healthz", get(healthz))
        .route("/metrics", get(metrics_endpoint))
        .route("/static/{file}", get(static_asset))
        // Language switcher & auth
        .route("/lang/{lang}", get(switch_lang))
        .route("/login", get(login_page).post(login_submit))
        .route("/logout", post(logout_submit))
        .route(crate::oidc::OIDC_LOGIN_PATH, get(oidc_login))
        .route(crate::oidc::OIDC_CALLBACK_PATH, get(oidc_callback))
        // Console pages
        .route("/", get(overview_page))
        .route("/tables", get(tables_page).post(tables_create))
        .route("/tables/{name}/edit", post(tables_edit))
        .route("/tables/{name}/pause", post(tables_pause))
        .route("/tables/{name}/resume", post(tables_resume))
        .route(
            "/tables/{name}/checkpoint/adjust",
            post(tables_checkpoint_adjust),
        )
        .route("/tables/{name}/meta", get(table_meta_page))
        .route("/tables/{name}/meta/preview", post(table_meta_preview))
        .route("/tables/{name}/meta/rename", post(table_meta_rename_submit))
        .route("/meta", get(meta_profile_page))
        .route("/meta/profile", post(meta_profile_update))
        .route("/sources", get(sources_page).post(sources_create))
        .route("/sources/{name}/edit", post(sources_edit))
        .route("/schedules", get(schedules_page).post(schedules_create))
        .route("/schedules/{name}/edit", post(schedules_edit))
        .route("/schedules/{name}/toggle", post(schedules_toggle))
        .route("/schedules/{name}/run", post(schedules_run_now))
        .route("/dq", get(dq_page))
        .route("/jobs", get(jobs_page))
        .route("/jobs/{id}/rerun", post(jobs_rerun))
        .route("/jobs/{id}/cancel", post(jobs_cancel))
        .route("/cluster", get(cluster_page))
        .route("/approvals", get(approvals_page))
        .route("/approvals/preview", post(approvals_preview))
        .route("/approvals/request", post(approvals_request))
        .route("/approvals/{id}/approve", post(approvals_approve))
        .route("/approvals/{id}/reject", post(approvals_reject))
        .route("/approvals/emergency", post(approvals_emergency))
        .route("/audit", get(audit_page))
        .route("/users", get(users_page).post(users_create))
        .route("/users/{username}/role", post(users_change_role))
        .route("/users/{username}/toggle", post(users_toggle))
        .route("/tokens", get(tokens_page).post(tokens_create))
        .route("/tokens/{id}/revoke", post(tokens_revoke))
        .route(
            "/notifications",
            get(notifications_page).post(notifications_create),
        )
        .route("/notifications/{name}/edit", post(notifications_edit))
        .route("/notifications/{name}/toggle", post(notifications_toggle))
        .route("/notifications/{name}/test", post(notifications_test))
        .route("/requests", get(requests_page).post(requests_create))
        .route("/requests/new", get(requests_new_page))
        .route("/requests/{id}", get(requests_detail_page))
        .route("/requests/{id}/withdraw", post(requests_withdraw))
        .route("/requests/{id}/reject", post(requests_reject))
        .route("/requests/{id}/preflight", post(requests_preflight))
        .route("/requests/{id}/convert", post(requests_convert))
        // JSON API for dse-cli
        .merge(crate::api::api_router())
        .layer(middleware::from_fn_with_state(
            state.clone(),
            metrics_and_security_headers,
        ))
        .with_state(state)
}

async fn metrics_and_security_headers(
    State(state): State<AppState>,
    req: Request,
    next: Next,
) -> Response {
    let method = req.method().as_str().to_string();
    // Label by route template only: a raw unmatched path would let any client create
    // unbounded metric series.
    let path = req
        .extensions()
        .get::<MatchedPath>()
        .map(|p| p.as_str().to_string())
        .unwrap_or_else(|| "<unmatched>".to_string());
    let mut resp = next.run(req).await;
    state
        .metrics
        .record_http_request(&method, &path, resp.status().as_u16());

    let headers = resp.headers_mut();
    headers.insert(
        header::HeaderName::from_static("content-security-policy"),
        HeaderValue::from_static(CSP_HEADER),
    );
    headers.insert(
        header::X_CONTENT_TYPE_OPTIONS,
        HeaderValue::from_static("nosniff"),
    );
    headers.insert(header::X_FRAME_OPTIONS, HeaderValue::from_static("DENY"));
    headers.insert(
        header::REFERRER_POLICY,
        HeaderValue::from_static("same-origin"),
    );
    // Pages and API responses carry config, audit and CSRF tokens: never cache them. Static
    // assets keep their own caching headers.
    if path != "/static/{file}" && !headers.contains_key(header::CACHE_CONTROL) {
        headers.insert(header::CACHE_CONTROL, HeaderValue::from_static("no-store"));
    }
    if state.cookie_secure {
        mark_cookies_secure(headers);
    }
    resp
}

/// Append `; Secure` to every `Set-Cookie` header that does not already carry it.
fn mark_cookies_secure(headers: &mut HeaderMap) {
    let cookies: Vec<HeaderValue> = headers
        .get_all(header::SET_COOKIE)
        .iter()
        .cloned()
        .collect();
    if cookies.is_empty() {
        return;
    }
    headers.remove(header::SET_COOKIE);
    for hv in cookies {
        let updated = match hv.to_str() {
            Ok(v)
                if !v
                    .split(';')
                    .any(|attr| attr.trim().eq_ignore_ascii_case("secure")) =>
            {
                HeaderValue::from_str(&format!("{v}; Secure")).unwrap_or(hv)
            }
            _ => hv,
        };
        headers.append(header::SET_COOKIE, updated);
    }
}

// ---------------------------------------------------------------------------
// Helpers: language, auth, RBAC, CSRF, audit, rendering
// ---------------------------------------------------------------------------

struct AuthUser {
    session: Session,
    role: Role,
}

fn detect_lang(headers: &HeaderMap) -> Lang {
    headers
        .get(header::COOKIE)
        .and_then(|v| v.to_str().ok())
        .and_then(|c| get_cookie(c, LANG_COOKIE_NAME))
        .map(Lang::from_code)
        .unwrap_or(Lang::ZhTw)
}

async fn require_auth(state: &AppState, headers: &HeaderMap) -> Result<AuthUser, Response> {
    let cookie_hdr = headers
        .get(header::COOKIE)
        .and_then(|v| v.to_str().ok())
        .unwrap_or("");
    let Some(signed) = get_cookie(cookie_hdr, SESSION_COOKIE_NAME) else {
        return Err(Redirect::to("/login").into_response());
    };
    let Some(session) = state.sessions.lookup(signed).await else {
        return Err(Redirect::to("/login").into_response());
    };
    let Ok(Some((user, _))) = state.users.get(&session.username).await else {
        state.sessions.revoke(&session.id).await;
        return Err(Redirect::to("/login").into_response());
    };
    if !user.enabled {
        state.sessions.revoke(&session.id).await;
        return Err(Redirect::to("/login").into_response());
    }
    Ok(AuthUser {
        session,
        role: user.role,
    })
}

fn check_permission(allowed: bool, t: &'static Strings) -> Result<(), Response> {
    if allowed {
        Ok(())
    } else {
        Err((StatusCode::FORBIDDEN, t.err_forbidden).into_response())
    }
}

fn check_csrf(expected: &str, provided: &str) -> Result<(), Response> {
    if expected.is_empty() || !constant_time_eq(expected, provided) {
        Err((StatusCode::FORBIDDEN, "CSRF token mismatch").into_response())
    } else {
        Ok(())
    }
}

async fn build_nav(state: &AppState, auth: &AuthUser) -> NavContext {
    let pending_approvals = state.approvals.pending_count().await.unwrap_or(0);
    let open_requests = if auth.role.can_operate() {
        state.table_requests.open_count().await.unwrap_or(0)
    } else {
        0
    };
    let initial = auth
        .session
        .username
        .chars()
        .next()
        .unwrap_or('U')
        .to_ascii_uppercase()
        .to_string();
    NavContext {
        username: auth.session.username.clone(),
        initial,
        role: auth.role.as_str(),
        csrf: auth.session.csrf_token.clone(),
        pending_approvals,
        open_requests,
        can_view_audit: auth.role.can_view_audit(),
        can_admin: auth.role.can_admin(),
    }
}

fn render_template<T: Template>(status: StatusCode, tmpl: &T) -> Response {
    match tmpl.render() {
        Ok(html) => (status, Html(html)).into_response(),
        Err(e) => (
            StatusCode::INTERNAL_SERVER_ERROR,
            format!("template render error: {e}"),
        )
            .into_response(),
    }
}

fn parse_checkbox(val: &Option<String>) -> bool {
    matches!(
        val.as_deref().map(str::trim),
        Some("true" | "on" | "1" | "yes")
    )
}

fn opt_non_empty(s: Option<String>) -> Option<String> {
    s.map(|v| v.trim().to_string()).filter(|v| !v.is_empty())
}

struct AuditParams<'a> {
    actor: &'a str,
    role: Role,
    action: &'a str,
    target: &'a str,
    before: Option<Value>,
    after: Option<Value>,
    result: &'a str,
}

fn audit_entry(params: AuditParams<'_>) -> AuditEntry {
    AuditEntry {
        id: 0,
        timestamp: Utc::now(),
        actor: params.actor.to_string(),
        role: params.role,
        action: params.action.to_string(),
        target: params.target.to_string(),
        before: params.before,
        after: params.after,
        result: params.result.to_string(),
        emergency: false,
        reason: None,
    }
}

async fn record_audit(state: &AppState, params: AuditParams<'_>) {
    let action = params.action.to_string();
    if let Err(e) = state.audit.append(audit_entry(params)).await {
        tracing::error!(%action, error = %e, "audit append failed");
    }
}

/// Security-relevant admin operations (users, roles) record their audit row BEFORE acting and
/// are refused when it cannot be written (fail closed). A later failure of the operation itself
/// is recorded with [`record_audit`] as `failed:<reason>`.
async fn audit_strict(state: &AppState, params: AuditParams<'_>) -> std::result::Result<(), ()> {
    state
        .audit
        .append(audit_entry(params))
        .await
        .map(|_| ())
        .map_err(|_| ())
}

// ---------------------------------------------------------------------------
// Public endpoints: /healthz, /metrics, /static/*, /lang/*
// ---------------------------------------------------------------------------

async fn healthz() -> impl IntoResponse {
    (StatusCode::OK, "ok")
}

async fn metrics_endpoint(State(state): State<AppState>) -> Response {
    // `/metrics` is unauthenticated: scan runtime state at most once per `metrics_refresh`
    // and serve the cached snapshot in between, so scrapes cannot drive load on the stores.
    // Holding the lock across the scan also collapses concurrent scrapes into one scan.
    let snapshot = {
        let mut cache = state.metrics_cache.lock().await;
        match cache.as_ref() {
            Some((at, snap)) if at.elapsed() < state.metrics_refresh => Arc::clone(snap),
            _ => {
                let snap = Arc::new(collect_runtime_metrics(&state).await);
                *cache = Some((std::time::Instant::now(), Arc::clone(&snap)));
                snap
            }
        }
    };
    let body = state.metrics.render_prometheus_with_runtime(&snapshot);
    let mut resp = (StatusCode::OK, body).into_response();
    resp.headers_mut().insert(
        header::CONTENT_TYPE,
        HeaderValue::from_static("text/plain; version=0.0.4; charset=utf-8"),
    );
    resp
}

async fn collect_runtime_metrics(state: &AppState) -> RuntimeMetricsSnapshot {
    let audit_entries = state.audit.count().await.unwrap_or(0);
    let work_items = state
        .inspector
        .list_active_work_items(0)
        .await
        .unwrap_or_default();

    let mut work_queue_pending = 0u64;
    let mut work_queue_leased = 0u64;
    let mut per_table_counts: std::collections::BTreeMap<String, (u64, u64)> =
        std::collections::BTreeMap::new();
    let mut table_names: std::collections::BTreeSet<String> = std::collections::BTreeSet::new();
    let mut table_source: std::collections::HashMap<String, String> = Default::default();

    for item in work_items {
        table_names.insert(item.split.table.clone());
        match item.state {
            dse_core::traits::WorkItemState::Pending => {
                work_queue_pending += 1;
                per_table_counts.entry(item.split.table).or_default().0 += 1;
            }
            dse_core::traits::WorkItemState::Leased => {
                work_queue_leased += 1;
                per_table_counts.entry(item.split.table).or_default().1 += 1;
            }
            dse_core::traits::WorkItemState::Done | dse_core::traits::WorkItemState::Failed => {}
        }
    }

    let mut dst_risk_tables = std::collections::BTreeSet::new();
    let mut tied_risk_tables = std::collections::BTreeSet::new();
    let mut late_risk_tables = std::collections::BTreeSet::new();
    if let Ok(cfg_tables) = state.config_repo.list_tables().await {
        for t in cfg_tables {
            if t.item.accept_dst_fallback_risk {
                dst_risk_tables.insert(t.item.name.clone());
            }
            if t.item.accept_tied_order_risk {
                tied_risk_tables.insert(t.item.name.clone());
            }
            if t.item.accept_late_commit_risk {
                late_risk_tables.insert(t.item.name.clone());
            }
            table_source.insert(t.item.name.clone(), t.item.source.clone());
            table_names.insert(t.item.name);
        }
    }
    if let Ok(cp_tables) = state.inspector.list_checkpoint_tables().await {
        // Snapshot progress records share the StateStore; they are not tables.
        for t in cp_tables {
            if !dse_core::is_snapshot_progress_key(&t) {
                table_names.insert(t);
            }
        }
    }

    let now = Utc::now();
    let suspect_by_source = state.config_repo.hole_suspect_after_by_source().await;
    let control_store = dse_pipeline::ControlStore::new(state.config_repo.raw_store_arc());
    let mut tables = Vec::with_capacity(table_names.len());
    for table in table_names {
        let (pending_splits, leased_splits) =
            per_table_counts.get(&table).copied().unwrap_or((0, 0));
        let cp = state.state_store.load(&table).await.ok().flatten();
        let suspect_ms = table_source
            .get(&table)
            .and_then(|s| suspect_by_source.get(s))
            .copied()
            .unwrap_or(DEFAULT_HOLE_SUSPECT_AFTER_MS);
        let sum = CheckpointSummary::from_checkpoint(cp.as_ref(), now, suspect_ms);
        let control_lag = cp
            .as_ref()
            .and_then(|cp| cp.state.get("coverage_ms")?.as_i64());
        let control_lag = match control_lag {
            Some(ms) => Some(ms),
            None => control_store
                .load(&table)
                .await
                .ok()
                .and_then(|ctl| ctl.coverage)
                .map(|cov| cov.poll_ms),
        }
        .filter(|ms| *ms > 0)
        .map(|ms| {
            let diff_ms = now.timestamp_millis().saturating_sub(ms).max(0) as u64;
            diff_ms / 1000
        });
        let lag_seconds = match (sum.lag_seconds, control_lag) {
            (Some(a), Some(b)) => Some(a.min(b)),
            (Some(a), None) => Some(a),
            (None, Some(b)) => Some(b),
            (None, None) => None,
        };
        let accept_dst_fallback_risk = dst_risk_tables.contains(&table);
        let accept_tied_order_risk = tied_risk_tables.contains(&table);
        let accept_late_commit_risk = late_risk_tables.contains(&table);
        tables.push(TableMetricRow {
            table,
            pending_splits,
            leased_splits,
            lag_seconds,
            holes: sum.hole_count as u64,
            suspect_holes: sum.suspect_hole_count as u64,
            accept_dst_fallback_risk,
            accept_tied_order_risk,
            accept_late_commit_risk,
        });
    }

    RuntimeMetricsSnapshot {
        audit_entries,
        work_queue_pending,
        work_queue_leased,
        tables,
    }
}

async fn static_asset(Path(file): Path<String>) -> Response {
    let (content_type, bytes): (&'static str, &'static [u8]) = match file.as_str() {
        "bootstrap.min.css" => ("text/css; charset=utf-8", STATIC_BOOTSTRAP_CSS),
        "bootstrap.bundle.min.js" => ("application/javascript; charset=utf-8", STATIC_BOOTSTRAP_JS),
        "app.css" => ("text/css; charset=utf-8", STATIC_APP_CSS),
        "app.js" => ("application/javascript; charset=utf-8", STATIC_APP_JS),
        "favicon.svg" => ("image/svg+xml", STATIC_FAVICON_SVG),
        _ => return (StatusCode::NOT_FOUND, "not found").into_response(),
    };
    let mut resp = (StatusCode::OK, bytes).into_response();
    resp.headers_mut()
        .insert(header::CONTENT_TYPE, HeaderValue::from_static(content_type));
    resp.headers_mut().insert(
        header::CACHE_CONTROL,
        HeaderValue::from_static("public, max-age=86400"),
    );
    resp
}

async fn switch_lang(Path(lang): Path<String>, headers: HeaderMap) -> Response {
    let chosen = Lang::from_code(&lang);
    let target = headers
        .get(header::REFERER)
        .and_then(|v| v.to_str().ok())
        .and_then(extract_safe_relative_path)
        .unwrap_or_else(|| "/".to_string());
    let cookie = format!(
        "{LANG_COOKIE_NAME}={}; HttpOnly; SameSite=Lax; Path=/; Max-Age=31536000",
        chosen.code()
    );
    let mut resp = Redirect::to(&target).into_response();
    if let Ok(hv) = HeaderValue::from_str(&cookie) {
        resp.headers_mut().append(header::SET_COOKIE, hv);
    }
    resp
}

fn extract_safe_relative_path(referer: &str) -> Option<String> {
    let path = if let Some(rest) = referer
        .strip_prefix("http://")
        .or_else(|| referer.strip_prefix("https://"))
    {
        let idx = rest.find('/')?;
        &rest[idx..]
    } else {
        referer
    };
    // Browsers turn `/\host` into `//host` and drop tabs and newlines, so either could
    // become an off-site redirect.
    if path.starts_with('/')
        && !path.starts_with("//")
        && !path.contains('\\')
        && !path.chars().any(char::is_control)
    {
        Some(path.to_string())
    } else {
        None
    }
}

// ---------------------------------------------------------------------------
// Login & Logout
// ---------------------------------------------------------------------------

struct NavContext {
    username: String,
    initial: String,
    role: &'static str,
    csrf: String,
    pending_approvals: usize,
    open_requests: usize,
    can_view_audit: bool,
    can_admin: bool,
}

#[derive(Template)]
#[template(path = "login.html")]
struct LoginTemplate {
    t: &'static Strings,
    flash_error: Option<String>,
    login_csrf: String,
    sso_enabled: bool,
    local_login: bool,
}

fn render_login_with_csrf(
    state: &AppState,
    status: StatusCode,
    t: &'static Strings,
    flash_error: Option<String>,
) -> Response {
    let login_csrf = random_hex(24);
    let tmpl = LoginTemplate {
        t,
        flash_error,
        login_csrf: login_csrf.clone(),
        sso_enabled: state.oidc.is_some(),
        local_login: state.local_login_enabled(),
    };
    let mut resp = render_template(status, &tmpl);
    let cookie =
        format!("{CSRF_COOKIE_NAME}={login_csrf}; HttpOnly; SameSite=Lax; Path=/; Max-Age=3600");
    if let Ok(hv) = HeaderValue::from_str(&cookie) {
        resp.headers_mut().append(header::SET_COOKIE, hv);
    }
    resp
}

async fn login_page(State(state): State<AppState>, headers: HeaderMap) -> Response {
    let t = detect_lang(&headers).strings();
    render_login_with_csrf(&state, StatusCode::OK, t, None)
}

#[derive(Deserialize)]
struct LoginForm {
    #[serde(default)]
    _csrf: String,
    #[serde(default)]
    username: String,
    #[serde(default)]
    password: String,
}

/// Peer address of the TCP connection, when the server was started with connect info
/// (`into_make_service_with_connect_info`). Forwarded headers are deliberately not trusted.
pub(crate) type PeerAddr = Option<Extension<ConnectInfo<SocketAddr>>>;

pub(crate) fn peer_ip(peer: &PeerAddr) -> Option<std::net::IpAddr> {
    peer.as_ref().map(|Extension(ConnectInfo(addr))| addr.ip())
}

async fn login_submit(
    State(state): State<AppState>,
    peer: PeerAddr,
    headers: HeaderMap,
    Form(form): Form<LoginForm>,
) -> Response {
    let t = detect_lang(&headers).strings();
    let cookie_csrf = headers
        .get(header::COOKIE)
        .and_then(|v| v.to_str().ok())
        .and_then(|c| get_cookie(c, CSRF_COOKIE_NAME))
        .unwrap_or("");
    if let Err(resp) = check_csrf(cookie_csrf, &form._csrf) {
        return resp;
    }
    if !state.local_login_enabled() {
        return render_login_with_csrf(
            &state,
            StatusCode::FORBIDDEN,
            t,
            Some(t.local_login_disabled.to_string()),
        );
    }

    let username = form.username.trim().to_string();
    let key = login_limit_key(&username, peer_ip(&peer));

    if state.rate_limiter.check_locked(&key).await.is_some() {
        state.metrics.inc_login_failure();
        record_audit(
            &state,
            AuditParams {
                actor: &username,
                role: Role::Viewer,
                action: "auth.login",
                target: &username,
                before: None,
                after: None,
                result: "locked",
            },
        )
        .await;
        return render_login_with_csrf(
            &state,
            StatusCode::TOO_MANY_REQUESTS,
            t,
            Some(t.err_locked.to_string()),
        );
    }

    match state.users.authenticate(&username, &form.password).await {
        Ok(Some(user)) => {
            state.rate_limiter.clear(&key).await;
            let (_session, session_cookie) = state.sessions.create(&user.username).await;
            record_audit(
                &state,
                AuditParams {
                    actor: &user.username,
                    role: user.role,
                    action: "auth.login",
                    target: &user.username,
                    before: None,
                    after: Some(json!({"role": user.role.as_str()})),
                    result: "ok",
                },
            )
            .await;
            let mut resp = Redirect::to("/").into_response();
            if let Ok(hv) = HeaderValue::from_str(&session_cookie) {
                resp.headers_mut().append(header::SET_COOKIE, hv);
            }
            resp
        }
        _ => {
            state.metrics.inc_login_failure();
            let now_locked = state.rate_limiter.record_failure(&key).await;
            record_audit(
                &state,
                AuditParams {
                    actor: &username,
                    role: Role::Viewer,
                    action: "auth.login",
                    target: &username,
                    before: None,
                    after: None,
                    result: if now_locked {
                        "locked"
                    } else {
                        "invalid_credentials"
                    },
                },
            )
            .await;
            if now_locked {
                render_login_with_csrf(
                    &state,
                    StatusCode::TOO_MANY_REQUESTS,
                    t,
                    Some(t.err_locked.to_string()),
                )
            } else {
                render_login_with_csrf(
                    &state,
                    StatusCode::UNAUTHORIZED,
                    t,
                    Some(t.err_invalid_login.to_string()),
                )
            }
        }
    }
}

#[derive(Deserialize)]
struct CsrfOnlyForm {
    #[serde(default)]
    _csrf: String,
}

// ---------------------------------------------------------------------------
// OIDC single sign-on
// ---------------------------------------------------------------------------

/// Cookie carrying the signed [`crate::oidc::PendingLogin`] between login and callback.
pub const OIDC_FLOW_COOKIE: &str = "dse_oidc";
const OIDC_FLOW_TTL: Duration = Duration::from_secs(600);

/// Outcome of mapping validated ID token claims to a dse account.
pub(crate) enum SsoDenied {
    NoRole,
    Disabled,
    Backend(String),
}

/// Map validated claims to a just-in-time account (keyed by issuer + subject), with audit.
pub(crate) async fn oidc_sign_in(
    state: &AppState,
    oidc: &crate::oidc::OidcClient,
    claims: &crate::oidc::IdTokenClaims,
) -> std::result::Result<crate::auth::UserRecord, SsoDenied> {
    use crate::auth::OidcSignInOutcome;
    let role = oidc.map_role(claims);
    let display = claims.display_name();
    let identity = json!({"issuer": claims.iss, "subject": claims.sub, "display_name": display});
    let signin = match state
        .users
        .upsert_oidc_user(&claims.iss, &claims.sub, &display, role)
        .await
    {
        Ok(s) => s,
        Err(e) => return Err(SsoDenied::Backend(e.to_string())),
    };
    let actor = if signin.user.username.is_empty() {
        display.clone()
    } else {
        signin.user.username.clone()
    };
    if signin.created {
        record_audit(
            state,
            AuditParams {
                actor: "oidc",
                role: Role::Admin,
                action: "user.create",
                target: &signin.user.username,
                before: None,
                after: Some(json!({
                    "role": signin.user.role.as_str(),
                    "source": "oidc",
                    "identity": identity,
                })),
                result: "ok",
            },
        )
        .await;
    } else if let Some(prev) = signin.previous_role
        && signin.outcome == OidcSignInOutcome::Allowed
        && prev != signin.user.role
    {
        record_audit(
            state,
            AuditParams {
                actor: "oidc",
                role: Role::Admin,
                action: "user.role",
                target: &signin.user.username,
                before: Some(json!({"role": prev.as_str()})),
                after: Some(json!({"role": signin.user.role.as_str(), "source": "oidc"})),
                result: "ok",
            },
        )
        .await;
    }
    let result = match signin.outcome {
        OidcSignInOutcome::Allowed => "ok",
        OidcSignInOutcome::NoRole => "denied:no_role",
        OidcSignInOutcome::Disabled => "denied:disabled",
    };
    record_audit(
        state,
        AuditParams {
            actor: &actor,
            role: signin.user.role,
            action: "auth.oidc.login",
            target: &actor,
            before: None,
            after: Some(json!({
                "identity": identity,
                "role": role.map(|r| r.as_str()),
            })),
            result,
        },
    )
    .await;
    match signin.outcome {
        OidcSignInOutcome::Allowed => Ok(signin.user),
        OidcSignInOutcome::NoRole => {
            if !signin.user.username.is_empty() {
                state.sessions.revoke_user(&signin.user.username).await;
            }
            Err(SsoDenied::NoRole)
        }
        OidcSignInOutcome::Disabled => Err(SsoDenied::Disabled),
    }
}

/// Audit a refused sign-on (token or provider error) under `auth.oidc.login`.
pub(crate) async fn audit_oidc_failure(state: &AppState, err: &crate::oidc::OidcError) {
    let result = format!("denied:{}", err.code);
    record_audit(
        state,
        AuditParams {
            actor: "oidc",
            role: Role::Viewer,
            action: "auth.oidc.login",
            target: "-",
            before: None,
            after: Some(json!({"detail": err.detail})),
            result: &result,
        },
    )
    .await;
}

fn oidc_flow_cookie(value: &str, max_age: u64) -> String {
    format!(
        "{OIDC_FLOW_COOKIE}={value}; HttpOnly; SameSite=Lax; Path=/auth/oidc; Max-Age={max_age}"
    )
}

async fn oidc_login(State(state): State<AppState>, headers: HeaderMap) -> Response {
    let t = detect_lang(&headers).strings();
    let Some(oidc) = state.oidc.clone() else {
        return (StatusCode::NOT_FOUND, "single sign-on is not configured").into_response();
    };
    let pending = crate::oidc::PendingLogin::new(OIDC_FLOW_TTL);
    let url = match oidc.authorize_url(&pending).await {
        Ok(u) => u,
        Err(e) => {
            tracing::warn!(error = %e, "OIDC discovery failed");
            audit_oidc_failure(&state, &e).await;
            return render_login_with_csrf(
                &state,
                StatusCode::BAD_GATEWAY,
                t,
                Some(t.sso_failed.to_string()),
            );
        }
    };
    let signed = state.sessions.sign_value(&pending.encode());
    let mut resp = Redirect::to(&url).into_response();
    if let Ok(hv) = HeaderValue::from_str(&oidc_flow_cookie(&signed, OIDC_FLOW_TTL.as_secs())) {
        resp.headers_mut().append(header::SET_COOKIE, hv);
    }
    resp
}

#[derive(Deserialize)]
struct OidcCallbackQuery {
    #[serde(default)]
    code: Option<String>,
    #[serde(default)]
    state: Option<String>,
    #[serde(default)]
    error: Option<String>,
}

async fn oidc_callback(
    State(state): State<AppState>,
    Query(q): Query<OidcCallbackQuery>,
    headers: HeaderMap,
) -> Response {
    let t = detect_lang(&headers).strings();
    let Some(oidc) = state.oidc.clone() else {
        return (StatusCode::NOT_FOUND, "single sign-on is not configured").into_response();
    };
    let fail = |status: StatusCode, msg: &'static str| {
        let mut resp = render_login_with_csrf(&state, status, t, Some(msg.to_string()));
        if let Ok(hv) = HeaderValue::from_str(&oidc_flow_cookie("", 0)) {
            resp.headers_mut().append(header::SET_COOKIE, hv);
        }
        resp
    };
    // The flow cookie binds the callback to the browser that started the sign-on.
    let pending = headers
        .get(header::COOKIE)
        .and_then(|v| v.to_str().ok())
        .and_then(|c| get_cookie(c, OIDC_FLOW_COOKIE))
        .and_then(|signed| state.sessions.verify_value(signed))
        .and_then(crate::oidc::PendingLogin::decode);
    let Some(pending) = pending else {
        let err = crate::oidc::OidcError {
            code: "bad_state",
            detail: "missing or invalid sign-on cookie".into(),
        };
        audit_oidc_failure(&state, &err).await;
        return fail(StatusCode::BAD_REQUEST, t.sso_failed);
    };
    if pending.expires_at < Utc::now().timestamp()
        || !constant_time_eq(q.state.as_deref().unwrap_or(""), &pending.state)
    {
        let err = crate::oidc::OidcError {
            code: "bad_state",
            detail: "state does not match this sign-on".into(),
        };
        audit_oidc_failure(&state, &err).await;
        return fail(StatusCode::BAD_REQUEST, t.sso_failed);
    }
    if let Some(error) = q.error {
        let err = crate::oidc::OidcError {
            code: "provider",
            detail: format!("provider returned error '{error}'"),
        };
        audit_oidc_failure(&state, &err).await;
        return fail(StatusCode::UNAUTHORIZED, t.sso_failed);
    }
    let code = q.code.unwrap_or_default();
    let claims = match oidc.exchange_code(&code, &pending.verifier).await {
        Ok(id_token) => {
            oidc.validate_id_token(&id_token, Some(&pending.nonce), None)
                .await
        }
        Err(e) => Err(e),
    };
    let claims = match claims {
        Ok(c) => c,
        Err(e) => {
            tracing::warn!(error = %e, "OIDC sign-on refused");
            audit_oidc_failure(&state, &e).await;
            return fail(StatusCode::UNAUTHORIZED, t.sso_failed);
        }
    };
    let user = match oidc_sign_in(&state, &oidc, &claims).await {
        Ok(u) => u,
        Err(SsoDenied::NoRole) | Err(SsoDenied::Disabled) => {
            return fail(StatusCode::FORBIDDEN, t.sso_no_role);
        }
        Err(SsoDenied::Backend(e)) => {
            tracing::warn!(error = %e, "OIDC account update failed");
            return fail(StatusCode::INTERNAL_SERVER_ERROR, t.sso_failed);
        }
    };
    let (_session, session_cookie) = state.sessions.create(&user.username).await;
    let mut resp = Redirect::to("/").into_response();
    for c in [session_cookie, oidc_flow_cookie("", 0)] {
        if let Ok(hv) = HeaderValue::from_str(&c) {
            resp.headers_mut().append(header::SET_COOKIE, hv);
        }
    }
    resp
}

async fn logout_submit(
    State(state): State<AppState>,
    headers: HeaderMap,
    Form(form): Form<CsrfOnlyForm>,
) -> Response {
    let auth = match require_auth(&state, &headers).await {
        Ok(u) => u,
        Err(resp) => return resp,
    };
    if let Err(resp) = check_csrf(&auth.session.csrf_token, &form._csrf) {
        return resp;
    }
    state.sessions.revoke(&auth.session.id).await;
    record_audit(
        &state,
        AuditParams {
            actor: &auth.session.username,
            role: auth.role,
            action: "auth.logout",
            target: &auth.session.username,
            before: None,
            after: None,
            result: "ok",
        },
    )
    .await;
    // SSO accounts also end the provider session (RP-initiated logout) when supported.
    let mut target = "/login".to_string();
    if let Some(oidc) = &state.oidc
        && let Ok(Some((user, _))) = state.users.get(&auth.session.username).await
        && user.oidc.is_some()
        && let Some(url) = oidc.end_session_url().await
    {
        target = url;
    }
    let mut resp = Redirect::to(&target).into_response();
    if let Ok(hv) = HeaderValue::from_str(&SessionManager::clear_cookie_header()) {
        resp.headers_mut().append(header::SET_COOKIE, hv);
    }
    resp
}

// ---------------------------------------------------------------------------
// 1. Overview (總覽) — live per-table checkpoint status from StateStore
// ---------------------------------------------------------------------------

struct OverviewTableRow {
    name: String,
    source: String,
    mode: String,
    is_time_capture: bool,
    accept_dst_fallback_risk: bool,
    paused: bool,
    high_watermark: String,
    hole_count: usize,
    suspect_hole_count: usize,
    unsettled_buckets: usize,
    last_sweep_display: String,
    time_paused_reason: String,
    time_paused_code: String,
    reconciled_through_display: String,
    last_batch_id: String,
    lag_display: String,
}

#[derive(Template)]
#[template(path = "overview.html")]
struct OverviewTemplate {
    t: &'static Strings,
    nav: Option<NavContext>,
    active: &'static str,
    flash_error: Option<String>,
    flash_ok: Option<String>,
    store_mode: &'static str,
    config_version: u64,
    source_count: usize,
    table_count: usize,
    schedule_count: usize,
    pending_approvals: usize,
    audit_count: u64,
    tables: Vec<OverviewTableRow>,
    source_health: Vec<OverviewSourceRow>,
    failed_jobs: Vec<WorkItemRowView>,
}

struct OverviewSourceRow {
    name: String,
    dict_level: String,
    seen: String,
    stale: bool,
}

/// Failed work items shown on the overview.
const OVERVIEW_FAILED_JOBS_MAX: usize = 5;
/// Work items scanned to find them (one bounded inspector read).
const OVERVIEW_FAILED_SCAN: usize = 200;

async fn overview_page(State(state): State<AppState>, headers: HeaderMap) -> Response {
    let t = detect_lang(&headers).strings();
    let auth = match require_auth(&state, &headers).await {
        Ok(u) => u,
        Err(resp) => return resp,
    };
    let nav = build_nav(&state, &auth).await;
    let source_count = state
        .config_repo
        .list_sources()
        .await
        .map(|v| v.len())
        .unwrap_or(0);
    let table_cfgs = state.config_repo.list_tables().await.unwrap_or_default();
    let table_count = table_cfgs.len();
    let schedule_count = state
        .config_repo
        .list_schedules()
        .await
        .map(|v| v.len())
        .unwrap_or(0);
    let config_version = state.config_repo.config_version().await.unwrap_or(0);
    let pending_approvals = nav.pending_approvals;
    let audit_count = state.audit.count().await.unwrap_or(0);

    let now = Utc::now();
    let suspect_by_source = state.config_repo.hole_suspect_after_by_source().await;
    let mut seen_tables = BTreeSet::new();
    let mut tables = Vec::with_capacity(table_cfgs.len());
    for v in table_cfgs {
        seen_tables.insert(v.item.name.clone());
        let cp = state.state_store.load(&v.item.name).await.ok().flatten();
        let suspect_ms = suspect_by_source
            .get(&v.item.source)
            .copied()
            .unwrap_or(DEFAULT_HOLE_SUSPECT_AFTER_MS);
        let sum = CheckpointSummary::from_checkpoint(cp.as_ref(), now, suspect_ms);
        let is_time_capture =
            v.item.is_time_capture() || sum.capture_mode == dse_core::CdcCaptureMode::Time;
        let high_watermark = if !sum.has_checkpoint {
            "-".into()
        } else if is_time_capture {
            sum.hw_ts_display.clone().unwrap_or_else(|| "-".into())
        } else {
            sum.high_watermark.to_string()
        };
        tables.push(OverviewTableRow {
            name: v.item.name,
            source: v.item.source,
            mode: v.item.mode,
            is_time_capture,
            accept_dst_fallback_risk: v.item.accept_dst_fallback_risk,
            paused: v.item.paused,
            high_watermark,
            hole_count: sum.hole_count,
            suspect_hole_count: sum.suspect_hole_count,
            unsettled_buckets: sum.unsettled_buckets,
            last_sweep_display: sum.last_sweep_display.unwrap_or_else(|| "-".into()),
            time_paused_reason: sum.time_paused_reason.unwrap_or_default(),
            time_paused_code: sum.time_paused_code.unwrap_or_default(),
            reconciled_through_display: sum
                .reconciled_through_display
                .unwrap_or_else(|| "-".into()),
            last_batch_id: if sum.has_checkpoint {
                sum.last_batch_id.to_string()
            } else {
                "-".into()
            },
            lag_display: sum.lag_display,
        });
    }
    for cp_table in state
        .inspector
        .list_checkpoint_tables()
        .await
        .unwrap_or_default()
    {
        if dse_core::is_snapshot_progress_key(&cp_table) || !seen_tables.insert(cp_table.clone()) {
            continue;
        }
        let cp = state.state_store.load(&cp_table).await.ok().flatten();
        let sum =
            CheckpointSummary::from_checkpoint(cp.as_ref(), now, DEFAULT_HOLE_SUSPECT_AFTER_MS);
        let is_time_capture = sum.capture_mode == dse_core::CdcCaptureMode::Time;
        let high_watermark = if !sum.has_checkpoint {
            "-".into()
        } else if is_time_capture {
            sum.hw_ts_display.clone().unwrap_or_else(|| "-".into())
        } else {
            sum.high_watermark.to_string()
        };
        tables.push(OverviewTableRow {
            name: cp_table,
            source: "-".into(),
            mode: "-".into(),
            is_time_capture,
            accept_dst_fallback_risk: false,
            paused: false,
            high_watermark,
            hole_count: sum.hole_count,
            suspect_hole_count: sum.suspect_hole_count,
            unsettled_buckets: sum.unsettled_buckets,
            last_sweep_display: sum.last_sweep_display.unwrap_or_else(|| "-".into()),
            time_paused_reason: sum.time_paused_reason.unwrap_or_default(),
            time_paused_code: sum.time_paused_code.unwrap_or_default(),
            reconciled_through_display: sum
                .reconciled_through_display
                .unwrap_or_else(|| "-".into()),
            last_batch_id: if sum.has_checkpoint {
                sum.last_batch_id.to_string()
            } else {
                "-".into()
            },
            lag_display: sum.lag_display,
        });
    }

    let mut source_health = Vec::new();
    for v in state.config_repo.list_sources().await.unwrap_or_default() {
        let h = crate::dq_view::source_health(&state, &v.item.name).await;
        source_health.push(OverviewSourceRow {
            name: v.item.name,
            dict_level: h
                .as_ref()
                .and_then(|h| h.dict_level.clone())
                .unwrap_or_else(|| "-".into()),
            seen: h
                .as_ref()
                .map(|h| h.published_at.format("%Y-%m-%d %H:%M:%S UTC").to_string())
                .unwrap_or_default(),
            stale: h.as_ref().is_none_or(|h| h.is_stale(now)),
        });
    }
    let failed_jobs: Vec<WorkItemRowView> = state
        .inspector
        .list_work_items(OVERVIEW_FAILED_SCAN)
        .await
        .unwrap_or_default()
        .into_iter()
        .filter(|w| w.state == dse_core::traits::WorkItemState::Failed)
        .take(OVERVIEW_FAILED_JOBS_MAX)
        .map(WorkItemRowView::from)
        .collect();
    let tmpl = OverviewTemplate {
        t,
        nav: Some(nav),
        active: "overview",
        flash_error: None,
        flash_ok: None,
        store_mode: state.store_mode.as_str(),
        config_version,
        source_count,
        table_count,
        schedule_count,
        pending_approvals,
        audit_count,
        tables,
        source_health,
        failed_jobs,
    };
    render_template(StatusCode::OK, &tmpl)
}

// ---------------------------------------------------------------------------
// 2. Sync Tables (同步表)
// ---------------------------------------------------------------------------

struct TableRowView {
    idx: usize,
    name: String,
    source: String,
    mode: String,
    is_time_capture: bool,
    accept_dst_fallback_risk: bool,
    src_table: String,
    cdc_table: String,
    uk_cols: String,
    seq_column: String,
    group_commit: String,
    two_phase_commit: bool,
    max_wait_ms: String,
    checkpoint_interval_secs: String,
    checkpoint_summary: String,
    checkpoint_hw: u64,
    checkpoint_time_ms: String,
    checkpoint_incr: String,
    checkpoint_paused: bool,
    is_batch_incr: bool,
    tuning: Vec<TuningFieldView>,
    raw_partition_column: String,
    raw_partition_granularity: String,
    raw_partition_options: Vec<String>,
    log_retention_days: String,
    paused: bool,
    version: u64,
    bootstrap_checked: bool,
    bootstrap_clean: bool,
    bootstrap_error: String,
    drift_items: Vec<String>,
}

#[derive(Template)]
#[template(path = "tables.html")]
struct TablesTemplate {
    t: &'static Strings,
    nav: Option<NavContext>,
    active: &'static str,
    flash_error: Option<String>,
    flash_ok: Option<String>,
    can_operate: bool,
    csrf: String,
    items: Vec<TableRowView>,
    tuning_blank: Vec<TuningFieldView>,
}

async fn render_tables_page(
    state: &AppState,
    auth: &AuthUser,
    t: &'static Strings,
    status: StatusCode,
    flash_error: Option<String>,
    flash_ok: Option<String>,
) -> Response {
    let nav = build_nav(state, auth).await;
    let rows = state.config_repo.list_tables().await.unwrap_or_default();
    let now = Utc::now();
    let suspect_by_source = state.config_repo.hole_suspect_after_by_source().await;
    let mut items = Vec::with_capacity(rows.len());
    for (idx, v) in rows.into_iter().enumerate() {
        let cp = state.state_store.load(&v.item.name).await.ok().flatten();
        let suspect_ms = suspect_by_source
            .get(&v.item.source)
            .copied()
            .unwrap_or(DEFAULT_HOLE_SUSPECT_AFTER_MS);
        let cp_sum = CheckpointSummary::from_checkpoint(cp.as_ref(), now, suspect_ms);
        let raw_incr = cp
            .as_ref()
            .and_then(|c| c.state.get("incr_watermark_ms"))
            .and_then(Value::as_i64);
        let raw_cov_ms = cp
            .as_ref()
            .and_then(|c| c.state.get("coverage_ms"))
            .and_then(Value::as_i64)
            .or_else(|| cp_sum.hw_ts_micros.map(|us| us / 1000));
        let is_batch_incr = v.item.mode == "batch_incr";
        let effective_cp_secs = v.item.tuning.checkpoint_interval_secs.unwrap_or(5);
        let cp_interval_str = v
            .item
            .tuning
            .checkpoint_interval_secs
            .map(|s| s.to_string())
            .unwrap_or_default();
        let checkpoint_summary = if !cp_sum.has_checkpoint {
            format!("— ({effective_cp_secs}s)")
        } else if is_batch_incr {
            format!(
                "wm={} ({effective_cp_secs}s)",
                raw_incr
                    .map(|w| w.to_string())
                    .unwrap_or_else(|| "-".into())
            )
        } else if v.item.is_time_capture() || cp_sum.capture_mode == dse_core::CdcCaptureMode::Time
        {
            format!(
                "ts={} ({effective_cp_secs}s)",
                cp_sum.hw_ts_display.as_deref().unwrap_or("-")
            )
        } else {
            format!(
                "hw={} e{} ({effective_cp_secs}s)",
                cp_sum.high_watermark, cp_sum.epoch
            )
        };
        let bs = state
            .config_repo
            .get_table_bootstrap(&v.item.name)
            .await
            .ok()
            .flatten();
        let (bootstrap_checked, bootstrap_clean, bootstrap_error, drift_items, date_uk_cols) =
            match bs {
                Some(s) => (
                    true,
                    s.clean && s.error.is_none(),
                    s.error.unwrap_or_default(),
                    s.drift_items,
                    s.date_uk_cols,
                ),
                None => (false, false, String::new(), Vec::new(), Vec::new()),
            };
        let is_time_capture = v.item.is_time_capture();
        let (raw_partition_column, raw_partition_granularity) = match &v.item.layout.raw_partition {
            Some(p) => (p.column.clone(), p.granularity.as_str().to_string()),
            None => (String::new(), "day".to_string()),
        };
        let mut raw_partition_options = date_uk_cols;
        if !raw_partition_options.is_empty()
            && !raw_partition_column.is_empty()
            && !raw_partition_options
                .iter()
                .any(|c| c.eq_ignore_ascii_case(&raw_partition_column))
        {
            raw_partition_options.push(raw_partition_column.clone());
        }
        let log_retention_days = v
            .item
            .layout
            .log_retention_days
            .map(|d| d.to_string())
            .unwrap_or_default();
        items.push(TableRowView {
            idx,
            name: v.item.name,
            source: v.item.source,
            mode: v.item.mode,
            is_time_capture,
            accept_dst_fallback_risk: v.item.accept_dst_fallback_risk,
            src_table: v.item.src_table,
            cdc_table: v.item.cdc_table.unwrap_or_default(),
            uk_cols: v.item.uk_cols.join(", "),
            seq_column: v.item.seq_column.unwrap_or_default(),
            group_commit: v.item.group_commit,
            two_phase_commit: v.item.two_phase_commit,
            max_wait_ms: v
                .item
                .max_wait_ms
                .map(|ms| ms.to_string())
                .unwrap_or_default(),
            checkpoint_interval_secs: cp_interval_str,
            checkpoint_summary,
            checkpoint_hw: cp_sum.high_watermark,
            checkpoint_time_ms: raw_cov_ms.map(|m| m.to_string()).unwrap_or_default(),
            checkpoint_incr: raw_incr.map(|w| w.to_string()).unwrap_or_default(),
            checkpoint_paused: cp_sum.time_paused_reason.is_some(),
            is_batch_incr,
            tuning: tuning_fields(&v.item.tuning),
            raw_partition_column,
            raw_partition_granularity,
            raw_partition_options,
            log_retention_days,
            paused: v.item.paused,
            version: v.version,
            bootstrap_checked,
            bootstrap_clean,
            bootstrap_error,
            drift_items,
        });
    }
    let tmpl = TablesTemplate {
        t,
        nav: Some(nav),
        active: "tables",
        flash_error,
        flash_ok,
        can_operate: auth.role.can_operate(),
        csrf: auth.session.csrf_token.clone(),
        items,
        tuning_blank: tuning_fields(&Default::default()),
    };
    render_template(status, &tmpl)
}

async fn tables_page(State(state): State<AppState>, headers: HeaderMap) -> Response {
    let t = detect_lang(&headers).strings();
    let auth = match require_auth(&state, &headers).await {
        Ok(u) => u,
        Err(resp) => return resp,
    };
    render_tables_page(&state, &auth, t, StatusCode::OK, None, None).await
}

#[derive(Deserialize)]
struct TableCreateForm {
    #[serde(default)]
    _csrf: String,
    /// Checked: do not create the default Reconcile schedules of a CDC table.
    #[serde(default)]
    no_default_reconcile: Option<String>,
    name: String,
    source: String,
    mode: String,
    src_table: String,
    #[serde(default)]
    cdc_table: Option<String>,
    uk_cols: String,
    #[serde(default)]
    seq_column: Option<String>,
    #[serde(default = "default_off")]
    group_commit: String,
    #[serde(default)]
    two_phase_commit: Option<String>,
    #[serde(default)]
    max_wait_ms: Option<String>,
    #[serde(flatten)]
    tuning: TuningForm,
    #[serde(flatten)]
    layout: LayoutForm,
    #[serde(default)]
    source_columns: Option<String>,
    #[serde(default)]
    meta_overrides: Option<String>,
}

fn default_off() -> String {
    "off".into()
}

fn parse_uk_cols(raw: &str) -> Vec<String> {
    raw.split(',')
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_string)
        .collect()
}

/// One tuning input of the table forms.
struct TuningFieldView {
    name: &'static str,
    value: String,
    placeholder: &'static str,
}

/// The tuning inputs of a table, filled from `t` (all empty for the create form).
fn tuning_fields(t: &dse_core::TableTuning) -> Vec<TuningFieldView> {
    let num = |v: Option<u64>| v.map(|v| v.to_string()).unwrap_or_default();
    let f = |name, value, placeholder| TuningFieldView {
        name,
        value,
        placeholder,
    };
    vec![
        f("rewind_window_secs", num(t.rewind_window_secs), "1800"),
        f("max_rows", num(t.max_rows), "10000"),
        f("max_bytes", num(t.max_bytes), "67108864"),
        f("poll_interval_ms", num(t.poll_interval_ms), "200"),
        f("poll_max_ms", num(t.poll_max_ms), "5000"),
        f(
            "chunk_method",
            t.chunk_method
                .map(|m| {
                    serde_json::to_value(m)
                        .ok()
                        .and_then(|v| v.as_str().map(str::to_string))
                        .unwrap_or_default()
                })
                .unwrap_or_default(),
            "sample_block | extents | histogram | index_ffs",
        ),
        f(
            "chunk_column",
            t.chunk_column.clone().unwrap_or_default(),
            "",
        ),
        f("incr_overlap_secs", num(t.incr_overlap_secs), "300"),
        f("incr_safety_secs", num(t.incr_safety_secs), "5"),
        f(
            "incr_overlap_units",
            num(t.incr_overlap_units),
            "required for a NUMBER watermark",
        ),
    ]
}

/// Per-table tuning inputs of the create and edit forms (empty = worker default).
#[derive(Debug, Default, Deserialize)]
struct TuningForm {
    #[serde(default)]
    rewind_window_secs: Option<String>,
    #[serde(default)]
    max_rows: Option<String>,
    #[serde(default)]
    max_bytes: Option<String>,
    #[serde(default)]
    poll_interval_ms: Option<String>,
    #[serde(default)]
    poll_max_ms: Option<String>,
    #[serde(default)]
    chunk_method: Option<String>,
    #[serde(default)]
    chunk_column: Option<String>,
    #[serde(default)]
    incr_overlap_secs: Option<String>,
    #[serde(default)]
    incr_safety_secs: Option<String>,
    #[serde(default)]
    incr_overlap_units: Option<String>,
    #[serde(default)]
    checkpoint_interval_secs: Option<String>,
}

impl TuningForm {
    fn into_tuning(self) -> dse_core::Result<dse_core::TableTuning> {
        let t = dse_core::TableTuning {
            rewind_window_secs: parse_opt_u64("rewind_window_secs", self.rewind_window_secs)?,
            max_rows: parse_opt_u64("max_rows", self.max_rows)?,
            max_bytes: parse_opt_u64("max_bytes", self.max_bytes)?,
            poll_interval_ms: parse_opt_u64("poll_interval_ms", self.poll_interval_ms)?,
            poll_max_ms: parse_opt_u64("poll_max_ms", self.poll_max_ms)?,
            chunk_method: opt_non_empty(self.chunk_method)
                .map(|m| dse_core::ChunkMethodSetting::parse(&m))
                .transpose()?,
            chunk_column: opt_non_empty(self.chunk_column),
            incr_overlap_secs: parse_opt_u64("incr_overlap_secs", self.incr_overlap_secs)?,
            incr_safety_secs: parse_opt_u64("incr_safety_secs", self.incr_safety_secs)?,
            incr_overlap_units: parse_opt_u64("incr_overlap_units", self.incr_overlap_units)?,
            checkpoint_interval_secs: parse_opt_u64(
                "checkpoint_interval_secs",
                self.checkpoint_interval_secs,
            )?,
        };
        t.validate()?;
        Ok(t)
    }
}

#[derive(Deserialize)]
struct TableAdjustCheckpointForm {
    #[serde(default)]
    _csrf: String,
    #[serde(default)]
    high_watermark: Option<String>,
    #[serde(default)]
    time_coverage_ms: Option<String>,
    #[serde(default)]
    incr_watermark: Option<String>,
    #[serde(default)]
    clear_paused: Option<String>,
    #[serde(default)]
    reason: String,
}

async fn tables_checkpoint_adjust(
    State(state): State<AppState>,
    Path(name): Path<String>,
    headers: HeaderMap,
    Form(form): Form<TableAdjustCheckpointForm>,
) -> Response {
    let t = detect_lang(&headers).strings();
    let auth = match require_auth(&state, &headers).await {
        Ok(u) => u,
        Err(resp) => return resp,
    };
    if let Err(resp) = check_permission(auth.role.can_operate(), t) {
        return resp;
    }
    if let Err(resp) = check_csrf(&auth.session.csrf_token, &form._csrf) {
        return resp;
    }
    let table = match state.config_repo.get_table(&name).await {
        Ok(Some(v)) => v.item,
        Ok(None) => {
            return render_tables_page(
                &state,
                &auth,
                t,
                StatusCode::NOT_FOUND,
                Some(format!("table '{name}' not found")),
                None,
            )
            .await;
        }
        Err(e) => {
            return render_tables_page(
                &state,
                &auth,
                t,
                StatusCode::INTERNAL_SERVER_ERROR,
                Some(e.to_string()),
                None,
            )
            .await;
        }
    };
    let parse_opt_i64 = |field: &str, raw: Option<String>| -> dse_core::Result<Option<i64>> {
        match opt_non_empty(raw) {
            None => Ok(None),
            Some(s) => s.parse::<i64>().map(Some).map_err(|_| {
                Error::InvalidInput(format!("{field} must be an integer (got '{s}')"))
            }),
        }
    };
    let hw = match parse_opt_i64("high_watermark", form.high_watermark) {
        Ok(v) => v,
        Err(e) => {
            return render_tables_page(
                &state,
                &auth,
                t,
                StatusCode::BAD_REQUEST,
                Some(e.to_string()),
                None,
            )
            .await;
        }
    };
    let tc_ms = match parse_opt_i64("time_coverage_ms", form.time_coverage_ms) {
        Ok(v) => v,
        Err(e) => {
            return render_tables_page(
                &state,
                &auth,
                t,
                StatusCode::BAD_REQUEST,
                Some(e.to_string()),
                None,
            )
            .await;
        }
    };
    let adj = dse_jobs::AdjustCheckpointParams {
        high_watermark: hw,
        time_coverage_ms: tc_ms,
        incr_watermark: opt_non_empty(form.incr_watermark),
        clear_paused: form.clear_paused.as_deref() == Some("true"),
    };
    let params = match serde_json::to_value(&adj) {
        Ok(v) => v,
        Err(e) => {
            return render_tables_page(
                &state,
                &auth,
                t,
                StatusCode::INTERNAL_SERVER_ERROR,
                Some(e.to_string()),
                None,
            )
            .await;
        }
    };
    if let Err(e) = crate::approval::validate_adjust_checkpoint_params(Some(&table), &params) {
        return render_tables_page(
            &state,
            &auth,
            t,
            StatusCode::BAD_REQUEST,
            Some(e.to_string()),
            None,
        )
        .await;
    }
    match state
        .approvals
        .request(
            &auth.session.username,
            auth.role,
            DangerousAction::AdjustCheckpoint,
            &table.name,
            params,
            &form.reason,
        )
        .await
    {
        Ok(req) => {
            render_tables_page(
                &state,
                &auth,
                t,
                StatusCode::CREATED,
                None,
                Some(format!(
                    "{}: #{} ({} on {})",
                    t.tbl_adjust_checkpoint,
                    req.id,
                    req.action.as_str(),
                    req.target_table
                )),
            )
            .await
        }
        Err(e) => {
            render_tables_page(
                &state,
                &auth,
                t,
                StatusCode::BAD_REQUEST,
                Some(e.to_string()),
                None,
            )
            .await
        }
    }
}

fn parse_opt_u64(field: &str, raw: Option<String>) -> dse_core::Result<Option<u64>> {
    match opt_non_empty(raw) {
        None => Ok(None),
        Some(s) => s.parse::<u64>().map(Some).map_err(|_| {
            Error::InvalidInput(format!(
                "{field} must be a non-negative integer (got '{s}')"
            ))
        }),
    }
}

/// Per-table physical layout inputs of the create and edit forms.
#[derive(Debug, Default, Deserialize)]
struct LayoutForm {
    #[serde(default)]
    raw_partition_column: Option<String>,
    #[serde(default)]
    raw_partition_granularity: Option<String>,
    #[serde(default)]
    log_retention_days: Option<String>,
}

fn format_layout_error(err: dse_core::LayoutValidationError, t: &'static Strings) -> String {
    match err {
        dse_core::LayoutValidationError::InvalidColumnName(col) => {
            format!("{}: '{col}'", t.err_layout_invalid_col)
        }
        dse_core::LayoutValidationError::ColumnNotInUniqueKey { column, unique_key } => {
            format!(
                "{}: '{column}' ({})",
                t.err_layout_col_not_uk,
                unique_key.join(", ")
            )
        }
        dse_core::LayoutValidationError::InvalidGranularity(raw) => {
            format!("{}: '{raw}'", t.err_layout_invalid_granularity)
        }
        dse_core::LayoutValidationError::LogRetentionOutOfRange { got, .. } => {
            format!("{} ({got})", t.err_layout_retention_range)
        }
    }
}

impl LayoutForm {
    fn into_layout(
        self,
        uk_cols: &[String],
        t: &'static Strings,
    ) -> std::result::Result<dse_core::TableLayout, String> {
        let granularity = match opt_non_empty(self.raw_partition_granularity) {
            Some(g) => {
                dse_core::PartitionGranularity::parse(&g).map_err(|e| format_layout_error(e, t))?
            }
            None => dse_core::PartitionGranularity::Day,
        };
        let raw_partition = opt_non_empty(self.raw_partition_column)
            .map(|col| dse_core::RawPartition::new(col, granularity));
        let log_retention_days = match opt_non_empty(self.log_retention_days) {
            None => None,
            Some(raw) => match raw.parse::<u32>() {
                Ok(v) => Some(v),
                Err(_) => return Err(format!("{}: '{raw}'", t.err_layout_retention_int)),
            },
        };
        let layout = dse_core::TableLayout {
            raw_partition,
            log_retention_days,
        };
        layout
            .validate_layout(uk_cols)
            .map_err(|e| format_layout_error(e, t))?;
        Ok(layout)
    }
}

async fn tables_create(
    State(state): State<AppState>,
    headers: HeaderMap,
    Form(form): Form<TableCreateForm>,
) -> Response {
    let t = detect_lang(&headers).strings();
    let auth = match require_auth(&state, &headers).await {
        Ok(u) => u,
        Err(resp) => return resp,
    };
    if let Err(resp) = check_permission(auth.role.can_operate(), t) {
        return resp;
    }
    if let Err(resp) = check_csrf(&auth.session.csrf_token, &form._csrf) {
        return resp;
    }
    let global_profile = match state.config_repo.get_global_meta_profile().await {
        Ok(v) => v.item,
        Err(e) => {
            return render_tables_page(
                &state,
                &auth,
                t,
                StatusCode::INTERNAL_SERVER_ERROR,
                Some(e.to_string()),
                None,
            )
            .await;
        }
    };
    let per_table_overrides =
        match parse_overrides_text(form.meta_overrides.as_deref().unwrap_or(""), None) {
            Ok(v) => v,
            Err(e) => {
                return render_tables_page(
                    &state,
                    &auth,
                    t,
                    StatusCode::BAD_REQUEST,
                    Some(e.to_string()),
                    None,
                )
                .await;
            }
        };
    let effective_meta = match global_profile.overlay(&per_table_overrides) {
        Ok(v) => v,
        Err(e) => {
            return render_tables_page(
                &state,
                &auth,
                t,
                StatusCode::BAD_REQUEST,
                Some(e.to_string()),
                None,
            )
            .await;
        }
    };
    let max_wait_ms = match parse_opt_u64("max_wait_ms", form.max_wait_ms) {
        Ok(v) => v,
        Err(e) => {
            return render_tables_page(
                &state,
                &auth,
                t,
                StatusCode::BAD_REQUEST,
                Some(e.to_string()),
                None,
            )
            .await;
        }
    };
    let tuning = match form.tuning.into_tuning() {
        Ok(v) => v,
        Err(e) => {
            return render_tables_page(
                &state,
                &auth,
                t,
                StatusCode::BAD_REQUEST,
                Some(e.to_string()),
                None,
            )
            .await;
        }
    };
    let uk_cols = parse_uk_cols(&form.uk_cols);
    let layout = match form.layout.into_layout(&uk_cols, t) {
        Ok(v) => v,
        Err(msg) => {
            return render_tables_page(&state, &auth, t, StatusCode::BAD_REQUEST, Some(msg), None)
                .await;
        }
    };
    let cfg = SyncTableConfig {
        name: form.name.trim().to_string(),
        source: form.source.trim().to_string(),
        mode: form.mode.trim().to_string(),
        src_table: form.src_table.trim().to_string(),
        cdc_table: opt_non_empty(form.cdc_table),
        uk_cols,
        seq_column: opt_non_empty(form.seq_column),
        group_commit: form.group_commit.trim().to_string(),
        two_phase_commit: parse_checkbox(&form.two_phase_commit),
        paused: false,
        source_columns: parse_uk_cols(form.source_columns.as_deref().unwrap_or("")),
        meta_columns: effective_meta,
        meta_columns_version: 1,
        max_wait_ms,
        tuning,
        cdc_capture: Default::default(),
        accept_dst_fallback_risk: false,
        accept_tied_order_risk: false,
        accept_late_commit_risk: false,
        layout,
        number_overrides: Default::default(),
        key_reconcile: Default::default(),
    };
    match state.config_repo.put_table(cfg, None).await {
        Ok(saved) => {
            crate::api::ensure_log_retention(&state.config_repo, &saved.item).await;
            let rev = MetaColumnNamesRevision {
                table: saved.item.name.clone(),
                version: saved.item.meta_columns_version,
                names: saved.item.meta_columns.clone(),
                changed_by: auth.session.username.clone(),
                changed_at_ms: Utc::now().timestamp_millis(),
                reason: Some("initial table binding".to_string()),
            };
            let _ = state.meta_revisions.append(&rev).await;
            if !parse_checkbox(&form.no_default_reconcile) {
                match state
                    .config_repo
                    .ensure_default_reconcile_schedules(&saved.item)
                    .await
                {
                    Ok(names) => {
                        for n in names {
                            record_audit(
                                &state,
                                AuditParams {
                                    actor: &auth.session.username,
                                    role: auth.role,
                                    action: "schedule.create",
                                    target: &n,
                                    before: None,
                                    after: None,
                                    result: "ok",
                                },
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
            let bootstrap_status = if let Some(ref bootstrapper) = state.bootstrapper {
                let source_cfg = state
                    .config_repo
                    .get_source(&saved.item.source)
                    .await
                    .ok()
                    .flatten()
                    .map(|v| v.item);
                let status = match bootstrapper
                    .bootstrap(&saved.item, source_cfg.as_ref())
                    .await
                {
                    Ok(st) => st,
                    Err(e) => TableBootstrapStatus::from_error(e.to_string(), Utc::now()),
                };
                let _ = state
                    .config_repo
                    .put_table_bootstrap(&saved.item.name, &status)
                    .await;
                Some(status)
            } else {
                None
            };
            let mut after_val = serde_json::to_value(&saved.item).unwrap_or(Value::Null);
            if let (Some(obj), Some(bs)) = (after_val.as_object_mut(), bootstrap_status) {
                obj.insert(
                    "bootstrap".to_string(),
                    serde_json::to_value(&bs).unwrap_or(Value::Null),
                );
            }
            record_audit(
                &state,
                AuditParams {
                    actor: &auth.session.username,
                    role: auth.role,
                    action: "table.create",
                    target: &saved.item.name,
                    before: None,
                    after: Some(after_val),
                    result: "ok",
                },
            )
            .await;
            Redirect::to("/tables").into_response()
        }
        Err(Error::Conflict) => {
            render_tables_page(
                &state,
                &auth,
                t,
                StatusCode::CONFLICT,
                Some(t.err_conflict.to_string()),
                None,
            )
            .await
        }
        Err(e) => {
            render_tables_page(
                &state,
                &auth,
                t,
                StatusCode::BAD_REQUEST,
                Some(e.to_string()),
                None,
            )
            .await
        }
    }
}

#[derive(Deserialize)]
struct TableEditForm {
    #[serde(default)]
    _csrf: String,
    expected_version: u64,
    source: String,
    mode: String,
    src_table: String,
    #[serde(default)]
    cdc_table: Option<String>,
    uk_cols: String,
    #[serde(default)]
    seq_column: Option<String>,
    #[serde(default = "default_off")]
    group_commit: String,
    #[serde(default)]
    two_phase_commit: Option<String>,
    #[serde(default)]
    max_wait_ms: Option<String>,
    #[serde(flatten)]
    tuning: TuningForm,
    #[serde(flatten)]
    layout: LayoutForm,
}

async fn tables_edit(
    State(state): State<AppState>,
    Path(name): Path<String>,
    headers: HeaderMap,
    Form(form): Form<TableEditForm>,
) -> Response {
    let t = detect_lang(&headers).strings();
    let auth = match require_auth(&state, &headers).await {
        Ok(u) => u,
        Err(resp) => return resp,
    };
    if let Err(resp) = check_permission(auth.role.can_operate(), t) {
        return resp;
    }
    if let Err(resp) = check_csrf(&auth.session.csrf_token, &form._csrf) {
        return resp;
    }
    let Some(existing) = state.config_repo.get_table(&name).await.ok().flatten() else {
        return (StatusCode::NOT_FOUND, "table not found").into_response();
    };
    let before = serde_json::to_value(&existing.item).unwrap_or(Value::Null);
    let existing_item = existing.item.clone();
    let existing_version = existing.version;
    let max_wait_ms = match parse_opt_u64("max_wait_ms", form.max_wait_ms) {
        Ok(v) => v,
        Err(e) => {
            return render_tables_page(
                &state,
                &auth,
                t,
                StatusCode::BAD_REQUEST,
                Some(e.to_string()),
                None,
            )
            .await;
        }
    };
    let tuning = match form.tuning.into_tuning() {
        Ok(v) => v,
        Err(e) => {
            return render_tables_page(
                &state,
                &auth,
                t,
                StatusCode::BAD_REQUEST,
                Some(e.to_string()),
                None,
            )
            .await;
        }
    };
    let uk_cols = parse_uk_cols(&form.uk_cols);
    let layout = match form.layout.into_layout(&uk_cols, t) {
        Ok(v) => v,
        Err(msg) => {
            return render_tables_page(&state, &auth, t, StatusCode::BAD_REQUEST, Some(msg), None)
                .await;
        }
    };
    let updated = SyncTableConfig {
        name: existing.item.name,
        source: form.source.trim().to_string(),
        mode: form.mode.trim().to_string(),
        src_table: form.src_table.trim().to_string(),
        cdc_table: opt_non_empty(form.cdc_table),
        uk_cols,
        seq_column: opt_non_empty(form.seq_column),
        group_commit: form.group_commit.trim().to_string(),
        two_phase_commit: parse_checkbox(&form.two_phase_commit),
        paused: existing.item.paused,
        source_columns: existing.item.source_columns,
        meta_columns: existing.item.meta_columns,
        meta_columns_version: existing.item.meta_columns_version,
        max_wait_ms,
        tuning,
        // Changed only through the preflighted cdc-capture setter.
        cdc_capture: existing.item.cdc_capture,
        accept_dst_fallback_risk: existing.item.accept_dst_fallback_risk,
        accept_tied_order_risk: existing.item.accept_tied_order_risk,
        accept_late_commit_risk: existing.item.accept_late_commit_risk,
        // Identity-level: any change flows through request_identity_change below.
        layout,
        number_overrides: existing.item.number_overrides,
        key_reconcile: existing.item.key_reconcile.clone(),
    };
    // Identity-level fields (source, mode, src_table, cdc_table, uk_cols, seq_column, ...) are
    // never applied by one operator: they go through two-person approval.
    let changed = crate::models::identity_changes(&existing_item, &updated);
    if !changed.is_empty() {
        if existing_version != form.expected_version {
            return render_tables_page(
                &state,
                &auth,
                t,
                StatusCode::CONFLICT,
                Some(t.err_conflict.to_string()),
                None,
            )
            .await;
        }
        let current = crate::models::Versioned {
            item: existing_item,
            version: existing_version,
        };
        let reason = format!(
            "console table edit: identity fields changed: {}",
            changed.join(",")
        );
        return match state
            .approvals
            .request_identity_change(
                &auth.session.username,
                auth.role,
                &current,
                updated,
                &reason,
            )
            .await
        {
            Ok(_) => Redirect::to("/approvals").into_response(),
            Err(e) => {
                render_tables_page(
                    &state,
                    &auth,
                    t,
                    StatusCode::BAD_REQUEST,
                    Some(e.to_string()),
                    None,
                )
                .await
            }
        };
    }
    match state
        .config_repo
        .put_table(updated, Some(form.expected_version))
        .await
    {
        Ok(saved) => {
            record_audit(
                &state,
                AuditParams {
                    actor: &auth.session.username,
                    role: auth.role,
                    action: "table.edit",
                    target: &saved.item.name,
                    before: Some(before),
                    after: Some(serde_json::to_value(&saved.item).unwrap_or(Value::Null)),
                    result: "ok",
                },
            )
            .await;
            Redirect::to("/tables").into_response()
        }
        Err(Error::Conflict) => {
            render_tables_page(
                &state,
                &auth,
                t,
                StatusCode::CONFLICT,
                Some(t.err_conflict.to_string()),
                None,
            )
            .await
        }
        Err(e) => {
            render_tables_page(
                &state,
                &auth,
                t,
                StatusCode::BAD_REQUEST,
                Some(e.to_string()),
                None,
            )
            .await
        }
    }
}

#[derive(Deserialize)]
struct VersionedActionForm {
    #[serde(default)]
    _csrf: String,
    expected_version: u64,
}

async fn tables_pause(
    State(state): State<AppState>,
    Path(name): Path<String>,
    headers: HeaderMap,
    Form(form): Form<VersionedActionForm>,
) -> Response {
    tables_set_paused(state, name, headers, form, true).await
}

async fn tables_resume(
    State(state): State<AppState>,
    Path(name): Path<String>,
    headers: HeaderMap,
    Form(form): Form<VersionedActionForm>,
) -> Response {
    tables_set_paused(state, name, headers, form, false).await
}

async fn tables_set_paused(
    state: AppState,
    name: String,
    headers: HeaderMap,
    form: VersionedActionForm,
    paused: bool,
) -> Response {
    let t = detect_lang(&headers).strings();
    let auth = match require_auth(&state, &headers).await {
        Ok(u) => u,
        Err(resp) => return resp,
    };
    if let Err(resp) = check_permission(auth.role.can_operate(), t) {
        return resp;
    }
    if let Err(resp) = check_csrf(&auth.session.csrf_token, &form._csrf) {
        return resp;
    }
    let Some(existing) = state.config_repo.get_table(&name).await.ok().flatten() else {
        return (StatusCode::NOT_FOUND, "table not found").into_response();
    };
    let before = serde_json::to_value(&existing.item).unwrap_or(Value::Null);
    match state
        .config_repo
        .set_table_paused(existing.item, form.expected_version, paused)
        .await
    {
        Ok(saved) => {
            record_audit(
                &state,
                AuditParams {
                    actor: &auth.session.username,
                    role: auth.role,
                    action: if paused {
                        "table.pause"
                    } else {
                        "table.resume"
                    },
                    target: &saved.item.name,
                    before: Some(before),
                    after: Some(serde_json::to_value(&saved.item).unwrap_or(Value::Null)),
                    result: "ok",
                },
            )
            .await;
            Redirect::to("/tables").into_response()
        }
        Err(Error::Conflict) => {
            render_tables_page(
                &state,
                &auth,
                t,
                StatusCode::CONFLICT,
                Some(t.err_conflict.to_string()),
                None,
            )
            .await
        }
        Err(e) => {
            render_tables_page(
                &state,
                &auth,
                t,
                StatusCode::BAD_REQUEST,
                Some(e.to_string()),
                None,
            )
            .await
        }
    }
}

// ---------------------------------------------------------------------------
// 3. Sources (來源)
// ---------------------------------------------------------------------------

struct SourceRowView {
    idx: usize,
    name: String,
    kind: String,
    source_group: String,
    dsn: String,
    username: String,
    secret_ref: String,
    timezone: String,
    change_probe: bool,
    hole_suspect_after_secs: String,
    version: u64,
    dict_level: String,
    health_seen: String,
    health_stale: bool,
    attached_tables: String,
    analyzed: Vec<AnalyzedView>,
}

/// Tables listed per source on the console (the published entry holds at most 500).
const SOURCE_ANALYZED_DISPLAY_MAX: usize = 100;

struct AnalyzedView {
    name: String,
    last_analyzed: String,
    num_rows: String,
}

#[derive(Template)]
#[template(path = "sources.html")]
struct SourcesTemplate {
    t: &'static Strings,
    nav: Option<NavContext>,
    active: &'static str,
    flash_error: Option<String>,
    flash_ok: Option<String>,
    can_operate: bool,
    csrf: String,
    items: Vec<SourceRowView>,
}

async fn render_sources_page(
    state: &AppState,
    auth: &AuthUser,
    t: &'static Strings,
    status: StatusCode,
    flash_error: Option<String>,
    flash_ok: Option<String>,
) -> Response {
    let nav = build_nav(state, auth).await;
    let rows = state.config_repo.list_sources().await.unwrap_or_default();
    let mut attached_by_source: std::collections::BTreeMap<String, Vec<String>> =
        std::collections::BTreeMap::new();
    for tbl in state.config_repo.list_tables().await.unwrap_or_default() {
        attached_by_source
            .entry(tbl.item.source)
            .or_default()
            .push(tbl.item.name);
    }
    let now = Utc::now();
    let mut items = Vec::with_capacity(rows.len());
    for (idx, v) in rows.into_iter().enumerate() {
        let attached_tables = attached_by_source
            .remove(&v.item.name)
            .map(|mut ts| {
                ts.sort();
                ts.join(", ")
            })
            .unwrap_or_default();
        let health = crate::dq_view::source_health(state, &v.item.name).await;
        let (dict_level, health_seen, health_stale, analyzed) = match &health {
            Some(h) => (
                h.dict_level.clone().unwrap_or_else(|| "-".into()),
                format!(
                    "{} ({})",
                    h.published_at.format("%Y-%m-%d %H:%M:%S UTC"),
                    h.worker_id
                ),
                h.is_stale(now),
                h.tables
                    .iter()
                    .take(SOURCE_ANALYZED_DISPLAY_MAX)
                    .map(|a| AnalyzedView {
                        name: format!("{}.{}", a.owner, a.table),
                        last_analyzed: a
                            .last_analyzed
                            .map(|d| d.format("%Y-%m-%d %H:%M:%S UTC").to_string())
                            .unwrap_or_else(|| "-".into()),
                        num_rows: a
                            .num_rows
                            .map(|n| n.to_string())
                            .unwrap_or_else(|| "-".into()),
                    })
                    .collect(),
            ),
            None => ("-".into(), String::new(), false, Vec::new()),
        };
        items.push(SourceRowView {
            idx,
            name: v.item.name,
            kind: v.item.kind,
            source_group: v.item.source_group.unwrap_or_default(),
            dsn: v.item.dsn,
            username: v.item.username,
            secret_ref: v.item.secret_ref,
            timezone: v.item.timezone,
            change_probe: v.item.change_probe,
            hole_suspect_after_secs: v
                .item
                .hole_suspect_after_secs
                .map(|s| s.to_string())
                .unwrap_or_default(),
            version: v.version,
            dict_level,
            health_seen,
            health_stale,
            attached_tables,
            analyzed,
        });
    }
    let tmpl = SourcesTemplate {
        t,
        nav: Some(nav),
        active: "sources",
        flash_error,
        flash_ok,
        can_operate: auth.role.can_operate(),
        csrf: auth.session.csrf_token.clone(),
        items,
    };
    render_template(status, &tmpl)
}

async fn sources_page(State(state): State<AppState>, headers: HeaderMap) -> Response {
    let t = detect_lang(&headers).strings();
    let auth = match require_auth(&state, &headers).await {
        Ok(u) => u,
        Err(resp) => return resp,
    };
    render_sources_page(&state, &auth, t, StatusCode::OK, None, None).await
}

#[derive(Deserialize)]
struct SourceCreateForm {
    #[serde(default)]
    _csrf: String,
    name: String,
    kind: String,
    #[serde(default)]
    source_group: Option<String>,
    dsn: String,
    username: String,
    secret_ref: String,
    timezone: String,
    #[serde(default)]
    change_probe: Option<String>,
    #[serde(default)]
    hole_suspect_after_secs: Option<String>,
}

async fn sources_create(
    State(state): State<AppState>,
    headers: HeaderMap,
    Form(form): Form<SourceCreateForm>,
) -> Response {
    let t = detect_lang(&headers).strings();
    let auth = match require_auth(&state, &headers).await {
        Ok(u) => u,
        Err(resp) => return resp,
    };
    if let Err(resp) = check_permission(auth.role.can_operate(), t) {
        return resp;
    }
    if let Err(resp) = check_csrf(&auth.session.csrf_token, &form._csrf) {
        return resp;
    }
    let hole_suspect_after_secs =
        match parse_opt_u64("hole_suspect_after_secs", form.hole_suspect_after_secs) {
            Ok(v) => v,
            Err(e) => {
                return render_sources_page(
                    &state,
                    &auth,
                    t,
                    StatusCode::BAD_REQUEST,
                    Some(e.to_string()),
                    None,
                )
                .await;
            }
        };
    let cfg = SourceConfig {
        name: form.name.trim().to_string(),
        kind: form.kind.trim().to_string(),
        source_group: opt_non_empty(form.source_group),
        dsn: form.dsn.trim().to_string(),
        username: form.username.trim().to_string(),
        secret_ref: form.secret_ref.trim().to_string(),
        timezone: form.timezone.trim().to_string(),
        change_probe: parse_checkbox(&form.change_probe),
        enabled: true,
        default_owner: None,
        hole_suspect_after_secs,
    };
    match state.config_repo.put_source(cfg, None).await {
        Ok(saved) => {
            record_audit(
                &state,
                AuditParams {
                    actor: &auth.session.username,
                    role: auth.role,
                    action: "source.create",
                    target: &saved.item.name,
                    before: None,
                    after: Some(serde_json::to_value(&saved.item).unwrap_or(Value::Null)),
                    result: "ok",
                },
            )
            .await;
            Redirect::to("/sources").into_response()
        }
        Err(Error::Conflict) => {
            render_sources_page(
                &state,
                &auth,
                t,
                StatusCode::CONFLICT,
                Some(t.err_conflict.to_string()),
                None,
            )
            .await
        }
        Err(e) => {
            render_sources_page(
                &state,
                &auth,
                t,
                StatusCode::BAD_REQUEST,
                Some(e.to_string()),
                None,
            )
            .await
        }
    }
}

#[derive(Deserialize)]
struct SourceEditForm {
    #[serde(default)]
    _csrf: String,
    expected_version: u64,
    kind: String,
    #[serde(default)]
    source_group: Option<String>,
    dsn: String,
    username: String,
    secret_ref: String,
    timezone: String,
    #[serde(default)]
    change_probe: Option<String>,
    #[serde(default)]
    hole_suspect_after_secs: Option<String>,
}

async fn sources_edit(
    State(state): State<AppState>,
    Path(name): Path<String>,
    headers: HeaderMap,
    Form(form): Form<SourceEditForm>,
) -> Response {
    let t = detect_lang(&headers).strings();
    let auth = match require_auth(&state, &headers).await {
        Ok(u) => u,
        Err(resp) => return resp,
    };
    if let Err(resp) = check_permission(auth.role.can_operate(), t) {
        return resp;
    }
    if let Err(resp) = check_csrf(&auth.session.csrf_token, &form._csrf) {
        return resp;
    }
    let Some(existing) = state.config_repo.get_source(&name).await.ok().flatten() else {
        return (StatusCode::NOT_FOUND, "source not found").into_response();
    };
    let before = serde_json::to_value(&existing.item).unwrap_or(Value::Null);
    let hole_suspect_after_secs =
        match parse_opt_u64("hole_suspect_after_secs", form.hole_suspect_after_secs) {
            Ok(v) => v,
            Err(e) => {
                return render_sources_page(
                    &state,
                    &auth,
                    t,
                    StatusCode::BAD_REQUEST,
                    Some(e.to_string()),
                    None,
                )
                .await;
            }
        };
    let updated = SourceConfig {
        name: existing.item.name.clone(),
        kind: form.kind.trim().to_string(),
        source_group: opt_non_empty(form.source_group),
        dsn: form.dsn.trim().to_string(),
        username: form.username.trim().to_string(),
        secret_ref: form.secret_ref.trim().to_string(),
        timezone: form.timezone.trim().to_string(),
        change_probe: parse_checkbox(&form.change_probe),
        enabled: existing.item.enabled,
        default_owner: existing.item.default_owner.clone(),
        hole_suspect_after_secs,
    };
    let changed = crate::models::source_identity_changes(&existing.item, &updated);
    if !changed.is_empty() {
        let attached = match state
            .config_repo
            .tables_referencing_source(&existing.item.name)
            .await
        {
            Ok(v) => v,
            Err(e) => {
                return render_sources_page(
                    &state,
                    &auth,
                    t,
                    StatusCode::INTERNAL_SERVER_ERROR,
                    Some(e.to_string()),
                    None,
                )
                .await;
            }
        };
        if !attached.is_empty() {
            return render_sources_page(
                &state,
                &auth,
                t,
                StatusCode::CONFLICT,
                Some(format!(
                    "cannot change source identity fields [{}] of source '{}' referenced by tables [{}]; create a new source and use SwitchSource approval",
                    changed.join(","),
                    existing.item.name,
                    attached.join(",")
                )),
                None,
            )
            .await;
        }
    }
    match state
        .config_repo
        .put_source(updated, Some(form.expected_version))
        .await
    {
        Ok(saved) => {
            record_audit(
                &state,
                AuditParams {
                    actor: &auth.session.username,
                    role: auth.role,
                    action: "source.edit",
                    target: &saved.item.name,
                    before: Some(before),
                    after: Some(serde_json::to_value(&saved.item).unwrap_or(Value::Null)),
                    result: "ok",
                },
            )
            .await;
            Redirect::to("/sources").into_response()
        }
        Err(Error::Conflict) => {
            render_sources_page(
                &state,
                &auth,
                t,
                StatusCode::CONFLICT,
                Some(t.err_conflict.to_string()),
                None,
            )
            .await
        }
        Err(e) => {
            render_sources_page(
                &state,
                &auth,
                t,
                StatusCode::BAD_REQUEST,
                Some(e.to_string()),
                None,
            )
            .await
        }
    }
}

// ---------------------------------------------------------------------------
// 4. Schedules (排程)
// ---------------------------------------------------------------------------

struct ScheduleRowView {
    idx: usize,
    name: String,
    sync_table: String,
    job_kind: String,
    cron: String,
    timezone: String,
    misfire_policy: String,
    overlap_policy: String,
    paused: bool,
    version: u64,
    first_fire: String,
    next_fires: Vec<String>,
}

#[derive(Template)]
#[template(path = "schedules.html")]
struct SchedulesTemplate {
    t: &'static Strings,
    nav: Option<NavContext>,
    active: &'static str,
    flash_error: Option<String>,
    flash_ok: Option<String>,
    can_operate: bool,
    csrf: String,
    items: Vec<ScheduleRowView>,
}

async fn render_schedules_page(
    state: &AppState,
    auth: &AuthUser,
    t: &'static Strings,
    status: StatusCode,
    flash_error: Option<String>,
    flash_ok: Option<String>,
) -> Response {
    let nav = build_nav(state, auth).await;
    let rows = state.config_repo.list_schedules().await.unwrap_or_default();
    let now = Utc::now();
    let items = rows
        .into_iter()
        .enumerate()
        .map(|(idx, v)| {
            let next_fires = v.item.next_five_fires(now).unwrap_or_default();
            let first_fire = next_fires
                .first()
                .cloned()
                .unwrap_or_else(|| "-".to_string());
            ScheduleRowView {
                idx,
                name: v.item.name,
                sync_table: v.item.sync_table.unwrap_or_default(),
                job_kind: v.item.job_kind,
                cron: v.item.cron,
                timezone: v.item.timezone,
                misfire_policy: v.item.misfire_policy,
                overlap_policy: v.item.overlap_policy,
                paused: v.item.paused,
                version: v.version,
                first_fire,
                next_fires,
            }
        })
        .collect();
    let tmpl = SchedulesTemplate {
        t,
        nav: Some(nav),
        active: "schedules",
        flash_error,
        flash_ok,
        can_operate: auth.role.can_operate(),
        csrf: auth.session.csrf_token.clone(),
        items,
    };
    render_template(status, &tmpl)
}

async fn schedules_page(State(state): State<AppState>, headers: HeaderMap) -> Response {
    let t = detect_lang(&headers).strings();
    let auth = match require_auth(&state, &headers).await {
        Ok(u) => u,
        Err(resp) => return resp,
    };
    render_schedules_page(&state, &auth, t, StatusCode::OK, None, None).await
}

#[derive(Deserialize)]
struct ScheduleCreateForm {
    #[serde(default)]
    _csrf: String,
    name: String,
    #[serde(default)]
    sync_table: Option<String>,
    job_kind: String,
    cron: String,
    timezone: String,
    misfire_policy: String,
    overlap_policy: String,
}

async fn schedules_create(
    State(state): State<AppState>,
    headers: HeaderMap,
    Form(form): Form<ScheduleCreateForm>,
) -> Response {
    let t = detect_lang(&headers).strings();
    let auth = match require_auth(&state, &headers).await {
        Ok(u) => u,
        Err(resp) => return resp,
    };
    if let Err(resp) = check_permission(auth.role.can_operate(), t) {
        return resp;
    }
    if let Err(resp) = check_csrf(&auth.session.csrf_token, &form._csrf) {
        return resp;
    }
    let cfg = ScheduleConfig {
        name: form.name.trim().to_string(),
        sync_table: opt_non_empty(form.sync_table),
        job_kind: form.job_kind.trim().to_string(),
        cron: form.cron.trim().to_string(),
        timezone: form.timezone.trim().to_string(),
        misfire_policy: form.misfire_policy.trim().to_string(),
        overlap_policy: form.overlap_policy.trim().to_string(),
        paused: false,
        params: None,
    };
    match state.config_repo.put_schedule(cfg, None).await {
        Ok(saved) => {
            record_audit(
                &state,
                AuditParams {
                    actor: &auth.session.username,
                    role: auth.role,
                    action: "schedule.create",
                    target: &saved.item.name,
                    before: None,
                    after: Some(serde_json::to_value(&saved.item).unwrap_or(Value::Null)),
                    result: "ok",
                },
            )
            .await;
            Redirect::to("/schedules").into_response()
        }
        Err(Error::Conflict) => {
            render_schedules_page(
                &state,
                &auth,
                t,
                StatusCode::CONFLICT,
                Some(t.err_conflict.to_string()),
                None,
            )
            .await
        }
        Err(e) => {
            render_schedules_page(
                &state,
                &auth,
                t,
                StatusCode::BAD_REQUEST,
                Some(e.to_string()),
                None,
            )
            .await
        }
    }
}

#[derive(Deserialize)]
struct ScheduleEditForm {
    #[serde(default)]
    _csrf: String,
    expected_version: u64,
    #[serde(default)]
    sync_table: Option<String>,
    job_kind: String,
    cron: String,
    timezone: String,
    misfire_policy: String,
    overlap_policy: String,
}

async fn schedules_edit(
    State(state): State<AppState>,
    Path(name): Path<String>,
    headers: HeaderMap,
    Form(form): Form<ScheduleEditForm>,
) -> Response {
    let t = detect_lang(&headers).strings();
    let auth = match require_auth(&state, &headers).await {
        Ok(u) => u,
        Err(resp) => return resp,
    };
    if let Err(resp) = check_permission(auth.role.can_operate(), t) {
        return resp;
    }
    if let Err(resp) = check_csrf(&auth.session.csrf_token, &form._csrf) {
        return resp;
    }
    let Some(existing) = state.config_repo.get_schedule(&name).await.ok().flatten() else {
        return (StatusCode::NOT_FOUND, "schedule not found").into_response();
    };
    let before = serde_json::to_value(&existing.item).unwrap_or(Value::Null);
    let updated = ScheduleConfig {
        name: existing.item.name,
        sync_table: opt_non_empty(form.sync_table),
        job_kind: form.job_kind.trim().to_string(),
        cron: form.cron.trim().to_string(),
        timezone: form.timezone.trim().to_string(),
        misfire_policy: form.misfire_policy.trim().to_string(),
        overlap_policy: form.overlap_policy.trim().to_string(),
        paused: existing.item.paused,
        params: existing.item.params,
    };
    match state
        .config_repo
        .put_schedule(updated, Some(form.expected_version))
        .await
    {
        Ok(saved) => {
            record_audit(
                &state,
                AuditParams {
                    actor: &auth.session.username,
                    role: auth.role,
                    action: "schedule.edit",
                    target: &saved.item.name,
                    before: Some(before),
                    after: Some(serde_json::to_value(&saved.item).unwrap_or(Value::Null)),
                    result: "ok",
                },
            )
            .await;
            Redirect::to("/schedules").into_response()
        }
        Err(Error::Conflict) => {
            render_schedules_page(
                &state,
                &auth,
                t,
                StatusCode::CONFLICT,
                Some(t.err_conflict.to_string()),
                None,
            )
            .await
        }
        Err(e) => {
            render_schedules_page(
                &state,
                &auth,
                t,
                StatusCode::BAD_REQUEST,
                Some(e.to_string()),
                None,
            )
            .await
        }
    }
}

async fn schedules_toggle(
    State(state): State<AppState>,
    Path(name): Path<String>,
    headers: HeaderMap,
    Form(form): Form<VersionedActionForm>,
) -> Response {
    let t = detect_lang(&headers).strings();
    let auth = match require_auth(&state, &headers).await {
        Ok(u) => u,
        Err(resp) => return resp,
    };
    if let Err(resp) = check_permission(auth.role.can_operate(), t) {
        return resp;
    }
    if let Err(resp) = check_csrf(&auth.session.csrf_token, &form._csrf) {
        return resp;
    }
    let Some(existing) = state.config_repo.get_schedule(&name).await.ok().flatten() else {
        return (StatusCode::NOT_FOUND, "schedule not found").into_response();
    };
    let before = serde_json::to_value(&existing.item).unwrap_or(Value::Null);
    let mut updated = existing.item;
    updated.paused = !updated.paused;
    let action = if updated.paused {
        "schedule.pause"
    } else {
        "schedule.resume"
    };
    match state
        .config_repo
        .put_schedule(updated, Some(form.expected_version))
        .await
    {
        Ok(saved) => {
            record_audit(
                &state,
                AuditParams {
                    actor: &auth.session.username,
                    role: auth.role,
                    action,
                    target: &saved.item.name,
                    before: Some(before),
                    after: Some(serde_json::to_value(&saved.item).unwrap_or(Value::Null)),
                    result: "ok",
                },
            )
            .await;
            Redirect::to("/schedules").into_response()
        }
        Err(Error::Conflict) => {
            render_schedules_page(
                &state,
                &auth,
                t,
                StatusCode::CONFLICT,
                Some(t.err_conflict.to_string()),
                None,
            )
            .await
        }
        Err(e) => {
            render_schedules_page(
                &state,
                &auth,
                t,
                StatusCode::BAD_REQUEST,
                Some(e.to_string()),
                None,
            )
            .await
        }
    }
}

async fn schedules_run_now(
    State(state): State<AppState>,
    Path(name): Path<String>,
    headers: HeaderMap,
    Form(form): Form<CsrfOnlyForm>,
) -> Response {
    let t = detect_lang(&headers).strings();
    let auth = match require_auth(&state, &headers).await {
        Ok(u) => u,
        Err(resp) => return resp,
    };
    if let Err(resp) = check_permission(auth.role.can_operate(), t) {
        return resp;
    }
    if let Err(resp) = check_csrf(&auth.session.csrf_token, &form._csrf) {
        return resp;
    }
    let Some(existing) = state.config_repo.get_schedule(&name).await.ok().flatten() else {
        return (StatusCode::NOT_FOUND, "schedule not found").into_response();
    };
    let split_id = state.manual_run_seq.fetch_add(1, Ordering::Relaxed);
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
        Err(e) => {
            return render_schedules_page(
                &state,
                &auth,
                t,
                StatusCode::BAD_REQUEST,
                Some(e.to_string()),
                None,
            )
            .await;
        }
    };
    let split = match spec.into_split(split_id, split_id) {
        Ok(s) => s,
        Err(e) => {
            return render_schedules_page(
                &state,
                &auth,
                t,
                StatusCode::INTERNAL_SERVER_ERROR,
                Some(e.to_string()),
                None,
            )
            .await;
        }
    };
    match state.work_queue.enqueue(split).await {
        Ok(()) => {
            record_audit(
                &state,
                AuditParams {
                    actor: &auth.session.username,
                    role: auth.role,
                    action: "schedule.run_now",
                    target: &existing.item.name,
                    before: None,
                    after: Some(json!({
                        "schedule": existing.item.name,
                        "job_kind": spec.kind_name(),
                        "table": target_table,
                        "job_id": split_id,
                        "split_id": split_id
                    })),
                    result: "ok",
                },
            )
            .await;
            Redirect::to("/jobs").into_response()
        }
        Err(e) => {
            render_schedules_page(
                &state,
                &auth,
                t,
                StatusCode::INTERNAL_SERVER_ERROR,
                Some(e.to_string()),
                None,
            )
            .await
        }
    }
}

// ---------------------------------------------------------------------------
// 4b. Jobs (工作 — read-only WorkQueue & Leases via dse_core::traits::RuntimeInspector)
// ---------------------------------------------------------------------------

fn fmt_utc(dt: DateTime<Utc>) -> String {
    dt.format("%Y-%m-%d %H:%M:%S UTC").to_string()
}

fn payload_kind_label(payload: &SplitPayload) -> &'static str {
    match payload {
        SplitPayload::RowId { .. } => "rowid",
        SplitPayload::Index { .. } => "index",
        SplitPayload::Serial { .. } => "serial",
        SplitPayload::Holes(_) => "holes",
        SplitPayload::Watermark { .. } => "watermark",
        SplitPayload::Null { .. } => "null",
    }
}

fn lease_category_label(key: &str) -> &'static str {
    if key == "leader" {
        "leader"
    } else if key.starts_with("lease:") {
        "lease"
    } else if key.starts_with("work:") {
        "work"
    } else if key.starts_with("slot:") {
        "slot"
    } else {
        "other"
    }
}

struct WorkItemRowView {
    id: String,
    job_id: u64,
    table: String,
    payload_kind: &'static str,
    estimated_rows: String,
    state: &'static str,
    failure_reason: String,
    can_rerun: bool,
    /// Queued or running job of a kind that stops at safe points.
    can_cancel: bool,
    owner: String,
    token: String,
    expires_at: String,
}

impl From<WorkItemInfo> for WorkItemRowView {
    fn from(w: WorkItemInfo) -> Self {
        let spec = JobSpec::from_split(&w.split).and_then(|r| r.ok());
        let payload_kind = match &spec {
            Some(spec) => spec.kind_name(),
            None => payload_kind_label(&w.split.payload),
        };
        let can_rerun = w.state == dse_core::traits::WorkItemState::Failed;
        let can_cancel = !w.state.is_terminal()
            && spec
                .as_ref()
                .is_some_and(|s| dse_jobs::is_cancellable(&s.action));
        Self {
            id: w.split.id.to_string(),
            job_id: w.split.job_id,
            table: w.split.table,
            payload_kind,
            estimated_rows: w
                .split
                .estimated_rows
                .map(|v| v.to_string())
                .unwrap_or_else(|| "-".into()),
            state: w.state.as_str(),
            failure_reason: w.failure_reason.unwrap_or_else(|| "-".into()),
            can_rerun,
            can_cancel,
            owner: w.owner.unwrap_or_else(|| "-".into()),
            token: w.token.map(|v| v.to_string()).unwrap_or_else(|| "-".into()),
            expires_at: w.expires_at.map(fmt_utc).unwrap_or_else(|| "-".into()),
        }
    }
}

struct LeaseRowView {
    key: String,
    category: &'static str,
    owner: String,
    token: u64,
    expires_at: String,
    active: bool,
}

impl From<LeaseInfo> for LeaseRowView {
    fn from(l: LeaseInfo) -> Self {
        Self {
            category: lease_category_label(&l.key),
            key: l.key,
            owner: l.owner,
            token: l.token,
            expires_at: fmt_utc(l.expires_at),
            active: l.active,
        }
    }
}

struct WorkerRowView {
    id: String,
    is_leader: bool,
    host: String,
    version: String,
    capabilities: String,
    heartbeat_at: String,
    expires_at: String,
}

impl WorkerRowView {
    fn from_record(w: WorkerRecord, leader_owner: Option<&str>) -> Self {
        let is_leader = leader_owner.is_some_and(|o| o == w.info.id);
        let capabilities = if w.info.capabilities.is_empty() {
            "-".into()
        } else {
            w.info.capabilities.join(", ")
        };
        Self {
            id: w.info.id,
            is_leader,
            host: w.info.host,
            version: w.info.version,
            capabilities,
            heartbeat_at: fmt_utc(w.heartbeat_at),
            expires_at: fmt_utc(w.expires_at),
        }
    }
}

#[derive(Template)]
#[template(path = "jobs.html")]
struct JobsTemplate {
    t: &'static Strings,
    nav: Option<NavContext>,
    active: &'static str,
    flash_error: Option<String>,
    flash_ok: Option<String>,
    can_operate: bool,
    csrf_token: String,
    work_items: Vec<WorkItemRowView>,
    leases: Vec<LeaseRowView>,
}

struct DqRowView {
    table: String,
    kind: &'static str,
    status: &'static str,
    tag: &'static str,
    ran_at: String,
    at_position: String,
    summary: String,
}

#[derive(Template)]
#[template(path = "dq.html")]
struct DqTemplate {
    t: &'static Strings,
    nav: Option<NavContext>,
    active: &'static str,
    flash_error: Option<String>,
    flash_ok: Option<String>,
    rows: Vec<DqRowView>,
    page: usize,
    pages: usize,
}

#[derive(Debug, Default, Deserialize)]
struct DqPageQuery {
    page: Option<usize>,
}

async fn dq_page(
    State(state): State<AppState>,
    headers: HeaderMap,
    Query(q): Query<DqPageQuery>,
) -> Response {
    let t = detect_lang(&headers).strings();
    let auth = match require_auth(&state, &headers).await {
        Ok(u) => u,
        Err(resp) => return resp,
    };
    let nav = build_nav(&state, &auth).await;
    let per_page = crate::dq_view::DQ_PAGE_DEFAULT;
    let page = q.page.unwrap_or(1).max(1);
    let mut flash_error = None;
    let (rows, pages) = match crate::dq_view::latest_page(&state, page, per_page).await {
        Ok(p) => {
            let pages = p.total_tables.div_ceil(per_page).max(1);
            let rows = p
                .items
                .iter()
                .map(|r| DqRowView {
                    table: r.table.clone(),
                    kind: r.check_kind.as_str(),
                    status: r.status.as_str(),
                    tag: match r.status {
                        dse_dq::DqStatus::Pass => "cc-jst-succeeded",
                        dse_dq::DqStatus::Lag | dse_dq::DqStatus::Inconclusive => "cc-tag-warn",
                        dse_dq::DqStatus::Diff | dse_dq::DqStatus::Error => "cc-tag-danger",
                    },
                    ran_at: r.ran_at.format("%Y-%m-%d %H:%M:%S UTC").to_string(),
                    at_position: r.at_position.clone().unwrap_or_default(),
                    summary: crate::dq_view::summary_display(r),
                })
                .collect();
            (rows, pages)
        }
        Err(e) => {
            flash_error = Some(e.to_string());
            (Vec::new(), 1)
        }
    };
    render_template(
        StatusCode::OK,
        &DqTemplate {
            t,
            nav: Some(nav),
            active: "dq",
            flash_error,
            flash_ok: None,
            rows,
            page: page.min(pages),
            pages,
        },
    )
}

async fn render_jobs_page(
    state: &AppState,
    auth: &AuthUser,
    t: &'static Strings,
    status: StatusCode,
    flash_error: Option<String>,
    flash_ok: Option<String>,
) -> Response {
    let nav = build_nav(state, auth).await;
    let work_items = state
        .inspector
        .list_work_items(200)
        .await
        .unwrap_or_default()
        .into_iter()
        .map(WorkItemRowView::from)
        .collect();
    let leases = state
        .inspector
        .list_leases(200)
        .await
        .unwrap_or_default()
        .into_iter()
        .map(LeaseRowView::from)
        .collect();
    let tmpl = JobsTemplate {
        t,
        nav: Some(nav),
        active: "jobs",
        flash_error,
        flash_ok,
        can_operate: auth.role.can_operate(),
        csrf_token: auth.session.csrf_token.clone(),
        work_items,
        leases,
    };
    render_template(status, &tmpl)
}

async fn jobs_page(State(state): State<AppState>, headers: HeaderMap) -> Response {
    let t = detect_lang(&headers).strings();
    let auth = match require_auth(&state, &headers).await {
        Ok(u) => u,
        Err(resp) => return resp,
    };
    render_jobs_page(&state, &auth, t, StatusCode::OK, None, None).await
}

async fn jobs_rerun(
    State(state): State<AppState>,
    Path(id): Path<u64>,
    headers: HeaderMap,
    Form(form): Form<CsrfOnlyForm>,
) -> Response {
    let t = detect_lang(&headers).strings();
    let auth = match require_auth(&state, &headers).await {
        Ok(u) => u,
        Err(resp) => return resp,
    };
    if let Err(resp) = check_permission(auth.role.can_operate(), t) {
        return resp;
    }
    if let Err(resp) = check_csrf(&auth.session.csrf_token, &form._csrf) {
        return resp;
    }
    // A cancel request made for the earlier run is withdrawn before the item is requeued.
    match dse_jobs::rerun_job(
        state.work_queue.as_ref(),
        state.config_repo.raw_store(),
        id,
        &auth.session.username,
        chrono::Utc::now(),
    )
    .await
    {
        Ok(()) => {
            record_audit(
                &state,
                AuditParams {
                    actor: &auth.session.username,
                    role: auth.role,
                    action: "job.rerun",
                    target: &id.to_string(),
                    before: None,
                    after: Some(serde_json::json!({ "split_id": id, "new_state": "pending" })),
                    result: "ok",
                },
            )
            .await;
            Redirect::to("/jobs").into_response()
        }
        Err(e) => {
            let status = match e {
                Error::NotFound => StatusCode::NOT_FOUND,
                Error::Conflict => StatusCode::CONFLICT,
                _ => StatusCode::INTERNAL_SERVER_ERROR,
            };
            render_jobs_page(&state, &auth, t, status, Some(e.to_string()), None).await
        }
    }
}

async fn jobs_cancel(
    State(state): State<AppState>,
    Path(id): Path<u64>,
    headers: HeaderMap,
    Form(form): Form<CsrfOnlyForm>,
) -> Response {
    let t = detect_lang(&headers).strings();
    let auth = match require_auth(&state, &headers).await {
        Ok(u) => u,
        Err(resp) => return resp,
    };
    if let Err(resp) = check_permission(auth.role.can_operate(), t) {
        return resp;
    }
    if let Err(resp) = check_csrf(&auth.session.csrf_token, &form._csrf) {
        return resp;
    }
    let by = auth.session.username.clone();
    match crate::api::request_job_cancel(&state, id, &by, "cancelled from the console").await {
        Ok(resp) => {
            record_audit(
                &state,
                AuditParams {
                    actor: &by,
                    role: auth.role,
                    action: "job.cancel",
                    target: &id.to_string(),
                    before: Some(
                        serde_json::json!({ "split_id": id, "job_state": resp.job_state }),
                    ),
                    after: Some(serde_json::json!({
                        "state": "cancel_requested",
                        "kind": resp.kind,
                        "table": resp.table,
                        "reason": resp.reason,
                    })),
                    result: "ok",
                },
            )
            .await;
            render_jobs_page(
                &state,
                &auth,
                t,
                StatusCode::OK,
                None,
                Some(format!("{} ({id})", t.job_cancel_requested)),
            )
            .await
        }
        Err(e) => {
            let status = match &e {
                Error::InvalidInput(_) => StatusCode::CONFLICT,
                _ => StatusCode::INTERNAL_SERVER_ERROR,
            };
            render_jobs_page(&state, &auth, t, status, Some(e.to_string()), None).await
        }
    }
}

// ---------------------------------------------------------------------------
// 4c. Cluster (叢集 — read-only Leader & WorkerRegistry heartbeats)
// ---------------------------------------------------------------------------

#[derive(Template)]
#[template(path = "cluster.html")]
struct ClusterTemplate {
    t: &'static Strings,
    nav: Option<NavContext>,
    active: &'static str,
    flash_error: Option<String>,
    flash_ok: Option<String>,
    store_mode: &'static str,
    config_version: u64,
    leader: Option<LeaseRowView>,
    workers: Vec<WorkerRowView>,
}

async fn cluster_page(State(state): State<AppState>, headers: HeaderMap) -> Response {
    let t = detect_lang(&headers).strings();
    let auth = match require_auth(&state, &headers).await {
        Ok(u) => u,
        Err(resp) => return resp,
    };
    let nav = build_nav(&state, &auth).await;
    let config_version = state.config_repo.config_version().await.unwrap_or(0);
    let leader_info = state.inspector.current_leader().await.ok().flatten();
    let leader_owner = leader_info.as_ref().map(|l| l.owner.clone());
    let worker_records = state.inspector.list_workers().await.unwrap_or_default();
    let workers = worker_records
        .into_iter()
        .map(|w| WorkerRowView::from_record(w, leader_owner.as_deref()))
        .collect();
    let tmpl = ClusterTemplate {
        t,
        nav: Some(nav),
        active: "cluster",
        flash_error: None,
        flash_ok: None,
        store_mode: state.store_mode.as_str(),
        config_version,
        leader: leader_info.map(LeaseRowView::from),
        workers,
    };
    render_template(StatusCode::OK, &tmpl)
}

// ---------------------------------------------------------------------------
// 5. Approvals (核准)
// ---------------------------------------------------------------------------

struct ApprovalPreviewView {
    action: &'static str,
    target_table: String,
    params_json: String,
    reason: String,
    bound_source: String,
    checkpoint_hw: String,
    impact_summary: String,
    /// Server-computed Doris purge plan as text (empty when not a Doris purge).
    purge_plan: String,
}

impl From<ApprovalPreview> for ApprovalPreviewView {
    fn from(p: ApprovalPreview) -> Self {
        Self {
            action: p.action.as_str(),
            target_table: p.target_table,
            params_json: serde_json::to_string(&p.params).unwrap_or_else(|_| "{}".into()),
            reason: p.reason,
            bound_source: p.bound_source.unwrap_or_else(|| "-".into()),
            checkpoint_hw: p
                .checkpoint_hw
                .map(|v| v.to_string())
                .unwrap_or_else(|| "-".into()),
            impact_summary: p.impact_summary,
            purge_plan: p
                .computed_purge_preview
                .and_then(|v| serde_json::from_value::<ComputedPurgePreview>(v).ok())
                .map(|c| c.render_text())
                .unwrap_or_default(),
        }
    }
}

struct ApprovalRowView {
    id: u64,
    action: &'static str,
    target_table: String,
    requested_by: String,
    decided_by: String,
    reason: String,
    status: &'static str,
    status_css: &'static str,
    emergency: bool,
    can_decide: bool,
    self_requested: bool,
    /// Server-computed Doris purge plan (empty for other requests).
    purge_plan: String,
    /// Human-readable checkpoint adjustment details (empty for other actions).
    checkpoint_preview: String,
}

#[derive(Template)]
#[template(path = "approvals.html")]
struct ApprovalsTemplate {
    t: &'static Strings,
    nav: Option<NavContext>,
    active: &'static str,
    flash_error: Option<String>,
    flash_ok: Option<String>,
    can_operate: bool,
    can_approve: bool,
    can_admin: bool,
    csrf: String,
    preview: Option<ApprovalPreviewView>,
    items: Vec<ApprovalRowView>,
    /// True when showing an older page (`?before=`).
    is_paged: bool,
    /// Cursor for the next (older) page, when there is one.
    next_before: Option<u64>,
}

/// Approvals shown per console page (newest first).
pub const APPROVALS_PAGE_SIZE: usize = 50;

async fn render_approvals_page(
    state: &AppState,
    auth: &AuthUser,
    t: &'static Strings,
    status: StatusCode,
    flash_error: Option<String>,
    flash_ok: Option<String>,
) -> Response {
    render_approvals_page_with_preview(state, auth, t, status, flash_error, flash_ok, None).await
}

async fn render_approvals_page_with_preview(
    state: &AppState,
    auth: &AuthUser,
    t: &'static Strings,
    status: StatusCode,
    flash_error: Option<String>,
    flash_ok: Option<String>,
    preview: Option<ApprovalPreviewView>,
) -> Response {
    render_approvals_page_at(state, auth, t, status, flash_error, flash_ok, preview, None).await
}

#[allow(clippy::too_many_arguments)]
async fn render_approvals_page_at(
    state: &AppState,
    auth: &AuthUser,
    t: &'static Strings,
    status: StatusCode,
    flash_error: Option<String>,
    flash_ok: Option<String>,
    preview: Option<ApprovalPreviewView>,
    before: Option<u64>,
) -> Response {
    let nav = build_nav(state, auth).await;
    let mut rows = state
        .approvals
        .list_page(before, APPROVALS_PAGE_SIZE + 1)
        .await
        .unwrap_or_default();
    let next_before = if rows.len() > APPROVALS_PAGE_SIZE {
        rows.truncate(APPROVALS_PAGE_SIZE);
        rows.last().map(|r| r.id)
    } else {
        None
    };
    let can_approve = auth.role.can_approve();
    let now = Utc::now();
    let mut items = Vec::with_capacity(rows.len());
    for r in rows {
        let status_css = match r.status {
            ApprovalStatus::Pending => "pending",
            ApprovalStatus::ApprovedExecuted | ApprovalStatus::EmergencyExecuted => "succeeded",
            ApprovalStatus::Rejected => "rejected",
            ApprovalStatus::Expired => "expired",
        };
        let self_requested =
            r.status == ApprovalStatus::Pending && r.requested_by == auth.session.username;
        let can_decide = can_approve && r.status == ApprovalStatus::Pending && !self_requested;
        let checkpoint_preview = if r.action == DangerousAction::AdjustCheckpoint {
            let cp = state.state_store.load(&r.target_table).await.ok().flatten();
            let sum =
                CheckpointSummary::from_checkpoint(cp.as_ref(), now, DEFAULT_HOLE_SUSPECT_AFTER_MS);
            crate::approval::format_adjust_checkpoint_summary(&r.params, Some(&sum))
        } else {
            String::new()
        };
        items.push(ApprovalRowView {
            id: r.id,
            action: r.action.as_str(),
            target_table: r.target_table,
            requested_by: r.requested_by,
            decided_by: r.decided_by.unwrap_or_else(|| "-".into()),
            reason: r.reason,
            status: r.status.as_str(),
            status_css,
            emergency: r.emergency,
            can_decide,
            self_requested,
            purge_plan: crate::purge_preview::stored_preview(&r.params)
                .map(|c| c.render_text())
                .unwrap_or_default(),
            checkpoint_preview,
        });
    }
    let tmpl = ApprovalsTemplate {
        t,
        nav: Some(nav),
        active: "approvals",
        flash_error,
        flash_ok,
        can_operate: auth.role.can_operate(),
        can_approve,
        can_admin: auth.role.can_admin(),
        csrf: auth.session.csrf_token.clone(),
        preview,
        items,
        is_paged: before.is_some(),
        next_before,
    };
    render_template(status, &tmpl)
}

#[derive(Deserialize)]
struct ApprovalsPageQuery {
    #[serde(default)]
    before: Option<u64>,
}

async fn approvals_page(
    State(state): State<AppState>,
    Query(q): Query<ApprovalsPageQuery>,
    headers: HeaderMap,
) -> Response {
    let t = detect_lang(&headers).strings();
    let auth = match require_auth(&state, &headers).await {
        Ok(u) => u,
        Err(resp) => return resp,
    };
    render_approvals_page_at(&state, &auth, t, StatusCode::OK, None, None, None, q.before).await
}

#[derive(Deserialize)]
struct ApprovalRequestForm {
    #[serde(default)]
    _csrf: String,
    action: String,
    target_table: String,
    #[serde(default)]
    params: String,
    #[serde(default)]
    reason: String,
    /// Only used by `/approvals/emergency` (required there).
    #[serde(default)]
    incident_id: String,
}

async fn approvals_preview(
    State(state): State<AppState>,
    headers: HeaderMap,
    Form(form): Form<ApprovalRequestForm>,
) -> Response {
    let t = detect_lang(&headers).strings();
    let auth = match require_auth(&state, &headers).await {
        Ok(u) => u,
        Err(resp) => return resp,
    };
    if let Err(resp) = check_permission(auth.role.can_operate(), t) {
        return resp;
    }
    if let Err(resp) = check_csrf(&auth.session.csrf_token, &form._csrf) {
        return resp;
    }
    let action = match DangerousAction::parse(&form.action) {
        Ok(a) => a,
        Err(e) => {
            return render_approvals_page(
                &state,
                &auth,
                t,
                StatusCode::BAD_REQUEST,
                Some(e.to_string()),
                None,
            )
            .await;
        }
    };
    let params_val: Value = if form.params.trim().is_empty() {
        json!({})
    } else {
        match serde_json::from_str(&form.params) {
            Ok(v) => v,
            Err(e) => {
                return render_approvals_page(
                    &state,
                    &auth,
                    t,
                    StatusCode::BAD_REQUEST,
                    Some(format!("invalid JSON params: {e}")),
                    None,
                )
                .await;
            }
        }
    };
    let target = form.target_table.trim();
    let table_cfg = state
        .config_repo
        .get_table(target)
        .await
        .ok()
        .flatten()
        .map(|v| v.item);
    let cp = match crate::approval::load_checkpoint_for_guard(state.state_store.as_ref(), target)
        .await
    {
        Ok(cp) => cp,
        Err(e) => {
            return render_approvals_page(
                &state,
                &auth,
                t,
                StatusCode::SERVICE_UNAVAILABLE,
                Some(e.to_string()),
                None,
            )
            .await;
        }
    };
    let suspect_ms = state
        .config_repo
        .hole_suspect_after_ms_of(table_cfg.as_ref())
        .await;
    let cp_sum = CheckpointSummary::from_checkpoint(cp.as_ref(), Utc::now(), suspect_ms);
    match ApprovalService::build_preview(
        action,
        target,
        params_val,
        &form.reason,
        table_cfg.as_ref(),
        Some(&cp_sum),
    ) {
        Ok(preview) => match state.approvals.with_computed_purge_preview(preview).await {
            Ok(preview) => {
                render_approvals_page_with_preview(
                    &state,
                    &auth,
                    t,
                    StatusCode::OK,
                    None,
                    None,
                    Some(preview.into()),
                )
                .await
            }
            Err(e) => {
                render_approvals_page(
                    &state,
                    &auth,
                    t,
                    StatusCode::BAD_REQUEST,
                    Some(e.to_string()),
                    None,
                )
                .await
            }
        },
        Err(e) => {
            render_approvals_page(
                &state,
                &auth,
                t,
                StatusCode::BAD_REQUEST,
                Some(e.to_string()),
                None,
            )
            .await
        }
    }
}

async fn approvals_request(
    State(state): State<AppState>,
    headers: HeaderMap,
    Form(form): Form<ApprovalRequestForm>,
) -> Response {
    let t = detect_lang(&headers).strings();
    let auth = match require_auth(&state, &headers).await {
        Ok(u) => u,
        Err(resp) => return resp,
    };
    if let Err(resp) = check_permission(auth.role.can_operate(), t) {
        return resp;
    }
    if let Err(resp) = check_csrf(&auth.session.csrf_token, &form._csrf) {
        return resp;
    }
    let action = match DangerousAction::parse(&form.action) {
        Ok(a) => a,
        Err(e) => {
            return render_approvals_page(
                &state,
                &auth,
                t,
                StatusCode::BAD_REQUEST,
                Some(e.to_string()),
                None,
            )
            .await;
        }
    };
    let params_val: Value = if form.params.trim().is_empty() {
        json!({})
    } else {
        match serde_json::from_str(&form.params) {
            Ok(v) => v,
            Err(e) => {
                return render_approvals_page(
                    &state,
                    &auth,
                    t,
                    StatusCode::BAD_REQUEST,
                    Some(format!("invalid JSON params: {e}")),
                    None,
                )
                .await;
            }
        }
    };
    match state
        .approvals
        .request(
            &auth.session.username,
            auth.role,
            action,
            &form.target_table,
            params_val,
            &form.reason,
        )
        .await
    {
        Ok(_) => Redirect::to("/approvals").into_response(),
        Err(e) => {
            render_approvals_page(
                &state,
                &auth,
                t,
                StatusCode::BAD_REQUEST,
                Some(e.to_string()),
                None,
            )
            .await
        }
    }
}

#[derive(Deserialize)]
struct ApprovalDecisionForm {
    #[serde(default)]
    _csrf: String,
    #[serde(default)]
    note: Option<String>,
}

async fn approvals_approve(
    State(state): State<AppState>,
    Path(id): Path<u64>,
    headers: HeaderMap,
    Form(form): Form<ApprovalDecisionForm>,
) -> Response {
    let t = detect_lang(&headers).strings();
    let auth = match require_auth(&state, &headers).await {
        Ok(u) => u,
        Err(resp) => return resp,
    };
    if let Err(resp) = check_permission(auth.role.can_approve(), t) {
        return resp;
    }
    if let Err(resp) = check_csrf(&auth.session.csrf_token, &form._csrf) {
        return resp;
    }
    match state
        .approvals
        .approve_and_execute(&auth.session.username, auth.role, id, form.note.as_deref())
        .await
    {
        Ok(_) => Redirect::to("/approvals").into_response(),
        Err(Error::InvalidInput(msg)) if msg.contains("two-person rule") => {
            render_approvals_page(&state, &auth, t, StatusCode::FORBIDDEN, Some(msg), None).await
        }
        Err(Error::NotFound) => {
            (StatusCode::NOT_FOUND, "approval request not found").into_response()
        }
        Err(Error::Conflict) => {
            render_approvals_page(
                &state,
                &auth,
                t,
                StatusCode::CONFLICT,
                Some(t.err_conflict.to_string()),
                None,
            )
            .await
        }
        Err(e) => {
            render_approvals_page(
                &state,
                &auth,
                t,
                StatusCode::BAD_REQUEST,
                Some(e.to_string()),
                None,
            )
            .await
        }
    }
}

async fn approvals_reject(
    State(state): State<AppState>,
    Path(id): Path<u64>,
    headers: HeaderMap,
    Form(form): Form<ApprovalDecisionForm>,
) -> Response {
    let t = detect_lang(&headers).strings();
    let auth = match require_auth(&state, &headers).await {
        Ok(u) => u,
        Err(resp) => return resp,
    };
    if let Err(resp) = check_permission(auth.role.can_approve(), t) {
        return resp;
    }
    if let Err(resp) = check_csrf(&auth.session.csrf_token, &form._csrf) {
        return resp;
    }
    match state
        .approvals
        .reject(&auth.session.username, auth.role, id, form.note.as_deref())
        .await
    {
        Ok(_) => Redirect::to("/approvals").into_response(),
        Err(Error::NotFound) => {
            (StatusCode::NOT_FOUND, "approval request not found").into_response()
        }
        Err(Error::Conflict) => {
            render_approvals_page(
                &state,
                &auth,
                t,
                StatusCode::CONFLICT,
                Some(t.err_conflict.to_string()),
                None,
            )
            .await
        }
        Err(e) => {
            render_approvals_page(
                &state,
                &auth,
                t,
                StatusCode::BAD_REQUEST,
                Some(e.to_string()),
                None,
            )
            .await
        }
    }
}

async fn approvals_emergency(
    State(state): State<AppState>,
    headers: HeaderMap,
    Form(form): Form<ApprovalRequestForm>,
) -> Response {
    let t = detect_lang(&headers).strings();
    let auth = match require_auth(&state, &headers).await {
        Ok(u) => u,
        Err(resp) => return resp,
    };
    if let Err(resp) = check_permission(auth.role.can_admin(), t) {
        return resp;
    }
    if let Err(resp) = check_csrf(&auth.session.csrf_token, &form._csrf) {
        return resp;
    }
    let action = match DangerousAction::parse(&form.action) {
        Ok(a) => a,
        Err(e) => {
            return render_approvals_page(
                &state,
                &auth,
                t,
                StatusCode::BAD_REQUEST,
                Some(e.to_string()),
                None,
            )
            .await;
        }
    };
    let params_val: Value = if form.params.trim().is_empty() {
        json!({})
    } else {
        match serde_json::from_str(&form.params) {
            Ok(v) => v,
            Err(e) => {
                return render_approvals_page(
                    &state,
                    &auth,
                    t,
                    StatusCode::BAD_REQUEST,
                    Some(format!("invalid JSON params: {e}")),
                    None,
                )
                .await;
            }
        }
    };
    match state
        .approvals
        .emergency_execute(
            &auth.session.username,
            auth.role,
            action,
            &form.target_table,
            params_val,
            &form.reason,
            &form.incident_id,
        )
        .await
    {
        Ok(_) => Redirect::to("/approvals").into_response(),
        Err(e) => {
            render_approvals_page(
                &state,
                &auth,
                t,
                StatusCode::BAD_REQUEST,
                Some(e.to_string()),
                None,
            )
            .await
        }
    }
}

// ---------------------------------------------------------------------------
// 6. Audit (稽核)
// ---------------------------------------------------------------------------

struct AuditRowView {
    id: u64,
    timestamp: String,
    actor: String,
    role: &'static str,
    action: String,
    target: String,
    result: String,
    emergency: bool,
    before_json: String,
    after_json: String,
}

#[derive(Template)]
#[template(path = "audit.html")]
struct AuditTemplate {
    t: &'static Strings,
    nav: Option<NavContext>,
    active: &'static str,
    flash_error: Option<String>,
    flash_ok: Option<String>,
    items: Vec<AuditRowView>,
}

async fn audit_page(State(state): State<AppState>, headers: HeaderMap) -> Response {
    let t = detect_lang(&headers).strings();
    let auth = match require_auth(&state, &headers).await {
        Ok(u) => u,
        Err(resp) => return resp,
    };
    if let Err(resp) = check_permission(auth.role.can_view_audit(), t) {
        return resp;
    }
    let nav = build_nav(&state, &auth).await;
    let rows = state.audit.list(200).await.unwrap_or_default();
    let items = rows
        .into_iter()
        .map(|e| AuditRowView {
            id: e.id,
            timestamp: e.timestamp.format("%Y-%m-%d %H:%M:%S UTC").to_string(),
            actor: e.actor,
            role: e.role.as_str(),
            action: e.action,
            target: e.target,
            result: e.result,
            emergency: e.emergency,
            before_json: e
                .before
                .and_then(|v| serde_json::to_string_pretty(&v).ok())
                .unwrap_or_else(|| "null".into()),
            after_json: e
                .after
                .and_then(|v| serde_json::to_string_pretty(&v).ok())
                .unwrap_or_else(|| "null".into()),
        })
        .collect();
    let tmpl = AuditTemplate {
        t,
        nav: Some(nav),
        active: "audit",
        flash_error: None,
        flash_ok: None,
        items,
    };
    render_template(StatusCode::OK, &tmpl)
}

// ---------------------------------------------------------------------------
// 7. Users (帳號)
// ---------------------------------------------------------------------------

struct UserRowView {
    idx: usize,
    username: String,
    role: &'static str,
    enabled: bool,
    version: u64,
}

#[derive(Template)]
#[template(path = "users.html")]
struct UsersTemplate {
    t: &'static Strings,
    nav: Option<NavContext>,
    active: &'static str,
    flash_error: Option<String>,
    flash_ok: Option<String>,
    csrf: String,
    items: Vec<UserRowView>,
}

/// Record that a user operation, already authorized and audited as intended, did not happen.
async fn record_user_failure(
    state: &AppState,
    auth: &AuthUser,
    action: &str,
    target: &str,
    err: &Error,
) {
    record_audit(
        state,
        AuditParams {
            actor: &auth.session.username,
            role: auth.role,
            action,
            target,
            before: None,
            after: None,
            result: &format!("failed:{err}"),
        },
    )
    .await;
}

async fn audit_unavailable_page(
    state: &AppState,
    auth: &AuthUser,
    t: &'static Strings,
) -> Response {
    render_users_page(
        state,
        auth,
        t,
        StatusCode::SERVICE_UNAVAILABLE,
        Some("audit log unavailable; the operation was refused".to_string()),
        None,
    )
    .await
}

async fn render_users_page(
    state: &AppState,
    auth: &AuthUser,
    t: &'static Strings,
    status: StatusCode,
    flash_error: Option<String>,
    flash_ok: Option<String>,
) -> Response {
    let nav = build_nav(state, auth).await;
    let rows = state.users.list().await.unwrap_or_default();
    let items = rows
        .into_iter()
        .enumerate()
        .map(|(idx, u)| UserRowView {
            idx,
            username: u.username,
            role: u.role.as_str(),
            enabled: u.enabled,
            version: u.version,
        })
        .collect();
    let tmpl = UsersTemplate {
        t,
        nav: Some(nav),
        active: "users",
        flash_error,
        flash_ok,
        csrf: auth.session.csrf_token.clone(),
        items,
    };
    render_template(status, &tmpl)
}

async fn users_page(State(state): State<AppState>, headers: HeaderMap) -> Response {
    let t = detect_lang(&headers).strings();
    let auth = match require_auth(&state, &headers).await {
        Ok(u) => u,
        Err(resp) => return resp,
    };
    if let Err(resp) = check_permission(auth.role.can_admin(), t) {
        return resp;
    }
    render_users_page(&state, &auth, t, StatusCode::OK, None, None).await
}

#[derive(Deserialize)]
struct UserCreateForm {
    #[serde(default)]
    _csrf: String,
    username: String,
    password: String,
    role: String,
}

async fn users_create(
    State(state): State<AppState>,
    headers: HeaderMap,
    Form(form): Form<UserCreateForm>,
) -> Response {
    let t = detect_lang(&headers).strings();
    let auth = match require_auth(&state, &headers).await {
        Ok(u) => u,
        Err(resp) => return resp,
    };
    if let Err(resp) = check_permission(auth.role.can_admin(), t) {
        return resp;
    }
    if let Err(resp) = check_csrf(&auth.session.csrf_token, &form._csrf) {
        return resp;
    }
    let role = match Role::parse(&form.role) {
        Ok(r) => r,
        Err(e) => {
            return render_users_page(
                &state,
                &auth,
                t,
                StatusCode::BAD_REQUEST,
                Some(e.to_string()),
                None,
            )
            .await;
        }
    };
    if audit_strict(
        &state,
        AuditParams {
            actor: &auth.session.username,
            role: auth.role,
            action: "user.create",
            target: form.username.trim(),
            before: None,
            after: Some(json!({"username": form.username.trim(), "role": role.as_str()})),
            result: "ok",
        },
    )
    .await
    .is_err()
    {
        return audit_unavailable_page(&state, &auth, t).await;
    }
    let created = state
        .users
        .create_user(&form.username, &form.password, role)
        .await;
    if let Err(e) = &created {
        record_user_failure(&state, &auth, "user.create", form.username.trim(), e).await;
    }
    match created {
        Ok(_) => Redirect::to("/users").into_response(),
        Err(Error::Conflict) => {
            render_users_page(
                &state,
                &auth,
                t,
                StatusCode::CONFLICT,
                Some(t.err_conflict.to_string()),
                None,
            )
            .await
        }
        Err(e) => {
            render_users_page(
                &state,
                &auth,
                t,
                StatusCode::BAD_REQUEST,
                Some(e.to_string()),
                None,
            )
            .await
        }
    }
}

#[derive(Deserialize)]
struct UserRoleForm {
    #[serde(default)]
    _csrf: String,
    expected_version: u64,
    role: String,
}

async fn users_change_role(
    State(state): State<AppState>,
    Path(username): Path<String>,
    headers: HeaderMap,
    Form(form): Form<UserRoleForm>,
) -> Response {
    let t = detect_lang(&headers).strings();
    let auth = match require_auth(&state, &headers).await {
        Ok(u) => u,
        Err(resp) => return resp,
    };
    if let Err(resp) = check_permission(auth.role.can_admin(), t) {
        return resp;
    }
    if let Err(resp) = check_csrf(&auth.session.csrf_token, &form._csrf) {
        return resp;
    }
    let role = match Role::parse(&form.role) {
        Ok(r) => r,
        Err(e) => {
            return render_users_page(
                &state,
                &auth,
                t,
                StatusCode::BAD_REQUEST,
                Some(e.to_string()),
                None,
            )
            .await;
        }
    };
    let current = state.users.get(&username).await.ok().flatten();
    if audit_strict(
        &state,
        AuditParams {
            actor: &auth.session.username,
            role: auth.role,
            action: "user.role",
            target: &username,
            before: current.map(|(r, _)| json!({"role": r.role.as_str(), "enabled": r.enabled})),
            after: Some(json!({"role": role.as_str()})),
            result: "ok",
        },
    )
    .await
    .is_err()
    {
        return audit_unavailable_page(&state, &auth, t).await;
    }
    let changed = state
        .users
        .update_role(&username, form.expected_version, role)
        .await;
    if let Err(e) = &changed {
        record_user_failure(&state, &auth, "user.role", &username, e).await;
    }
    match changed {
        Ok(_) => Redirect::to("/users").into_response(),
        Err(Error::Conflict) => {
            render_users_page(
                &state,
                &auth,
                t,
                StatusCode::CONFLICT,
                Some(t.err_conflict.to_string()),
                None,
            )
            .await
        }
        Err(Error::NotFound) => (StatusCode::NOT_FOUND, "user not found").into_response(),
        Err(e) => {
            render_users_page(
                &state,
                &auth,
                t,
                StatusCode::BAD_REQUEST,
                Some(e.to_string()),
                None,
            )
            .await
        }
    }
}

#[derive(Deserialize)]
struct UserToggleForm {
    #[serde(default)]
    _csrf: String,
    expected_version: u64,
    enabled: String,
}

async fn users_toggle(
    State(state): State<AppState>,
    Path(username): Path<String>,
    headers: HeaderMap,
    Form(form): Form<UserToggleForm>,
) -> Response {
    let t = detect_lang(&headers).strings();
    let auth = match require_auth(&state, &headers).await {
        Ok(u) => u,
        Err(resp) => return resp,
    };
    if let Err(resp) = check_permission(auth.role.can_admin(), t) {
        return resp;
    }
    if let Err(resp) = check_csrf(&auth.session.csrf_token, &form._csrf) {
        return resp;
    }
    let enabled = matches!(form.enabled.trim(), "true" | "1" | "on");
    let toggle_action = if enabled {
        "user.enable"
    } else {
        "user.disable"
    };
    let current = state.users.get(&username).await.ok().flatten();
    if audit_strict(
        &state,
        AuditParams {
            actor: &auth.session.username,
            role: auth.role,
            action: toggle_action,
            target: &username,
            before: current.map(|(r, _)| json!({"role": r.role.as_str(), "enabled": r.enabled})),
            after: Some(json!({"enabled": enabled})),
            result: "ok",
        },
    )
    .await
    .is_err()
    {
        return audit_unavailable_page(&state, &auth, t).await;
    }
    let toggled = state
        .users
        .set_enabled(&username, form.expected_version, enabled)
        .await;
    if let Err(e) = &toggled {
        record_user_failure(&state, &auth, toggle_action, &username, e).await;
    }
    match toggled {
        Ok(_) => {
            if !enabled {
                state.sessions.revoke_user(&username).await;
            }
            Redirect::to("/users").into_response()
        }
        Err(Error::Conflict) => {
            render_users_page(
                &state,
                &auth,
                t,
                StatusCode::CONFLICT,
                Some(t.err_conflict.to_string()),
                None,
            )
            .await
        }
        Err(Error::NotFound) => (StatusCode::NOT_FOUND, "user not found").into_response(),
        Err(e) => {
            render_users_page(
                &state,
                &auth,
                t,
                StatusCode::BAD_REQUEST,
                Some(e.to_string()),
                None,
            )
            .await
        }
    }
}

// ---------------------------------------------------------------------------
// 8. API Tokens (API 權杖 — Admin only)
// ---------------------------------------------------------------------------

struct TokenRowView {
    id: u64,
    name: String,
    owner_user: String,
    role: &'static str,
    expires_at: String,
    last_used_at: String,
    status: String,
    status_css: &'static str,
}

#[derive(Template)]
#[template(path = "tokens.html")]
struct TokensTemplate {
    t: &'static Strings,
    nav: Option<NavContext>,
    active: &'static str,
    flash_error: Option<String>,
    flash_ok: Option<String>,
    csrf: String,
    current_user: String,
    /// Admins see every token and may mint tokens for other users; everyone else sees and
    /// mints only their own.
    is_admin: bool,
    allowed_roles: Vec<&'static str>,
    default_ttl_days: u64,
    max_ttl_days: u64,
    created_plaintext: Option<String>,
    items: Vec<TokenRowView>,
}

async fn render_tokens_page(
    state: &AppState,
    auth: &AuthUser,
    t: &'static Strings,
    status: StatusCode,
    flash_error: Option<String>,
    flash_ok: Option<String>,
    created_plaintext: Option<String>,
) -> Response {
    let nav = build_nav(state, auth).await;
    let is_admin = auth.role.can_admin();
    let me = crate::approval::canonical_principal(&auth.session.username);
    let rows = state.tokens.list().await.unwrap_or_default();
    let cfg = state.tokens.config();
    let items = rows
        .into_iter()
        .filter(|tok| is_admin || crate::approval::canonical_principal(&tok.owner_user) == me)
        .map(|tok| {
            let status_css = match tok.status.as_str() {
                "active" => "succeeded",
                "revoked" => "failed",
                "expired" => "expired",
                _ => "pending",
            };
            TokenRowView {
                id: tok.id,
                name: tok.name,
                owner_user: tok.owner_user,
                role: tok.role.as_str(),
                expires_at: fmt_utc(tok.expires_at),
                last_used_at: tok.last_used_at.map(fmt_utc).unwrap_or_else(|| "-".into()),
                status: tok.status,
                status_css,
            }
        })
        .collect();
    let allowed_roles: Vec<&'static str> = match auth.role {
        Role::Viewer => vec!["viewer"],
        Role::Operator => vec!["viewer", "operator"],
        Role::Approver => vec!["viewer", "operator", "approver"],
        Role::Admin => vec!["viewer", "operator", "approver", "admin"],
    };
    let tmpl = TokensTemplate {
        t,
        nav: Some(nav),
        active: "tokens",
        flash_error,
        flash_ok,
        csrf: auth.session.csrf_token.clone(),
        current_user: auth.session.username.clone(),
        is_admin,
        allowed_roles,
        default_ttl_days: cfg.default_ttl_days,
        max_ttl_days: cfg.max_ttl_days,
        created_plaintext,
        items,
    };
    render_template(status, &tmpl)
}

async fn tokens_page(State(state): State<AppState>, headers: HeaderMap) -> Response {
    let t = detect_lang(&headers).strings();
    let auth = match require_auth(&state, &headers).await {
        Ok(u) => u,
        Err(resp) => return resp,
    };
    // Every user may see and mint their own tokens (self-service); admins see all.
    render_tokens_page(&state, &auth, t, StatusCode::OK, None, None, None).await
}

#[derive(Deserialize)]
struct TokenCreateForm {
    #[serde(default)]
    _csrf: String,
    name: String,
    #[serde(default)]
    owner_user: Option<String>,
    role: String,
    #[serde(default)]
    expires_in_days: Option<String>,
}

async fn tokens_create(
    State(state): State<AppState>,
    headers: HeaderMap,
    Form(form): Form<TokenCreateForm>,
) -> Response {
    let t = detect_lang(&headers).strings();
    let auth = match require_auth(&state, &headers).await {
        Ok(u) => u,
        Err(resp) => return resp,
    };
    if let Err(resp) = check_csrf(&auth.session.csrf_token, &form._csrf) {
        return resp;
    }
    let role = match Role::parse(&form.role) {
        Ok(r) => r,
        Err(e) => {
            return render_tokens_page(
                &state,
                &auth,
                t,
                StatusCode::BAD_REQUEST,
                Some(e.to_string()),
                None,
                None,
            )
            .await;
        }
    };
    let owner = opt_non_empty(form.owner_user).unwrap_or_else(|| auth.session.username.clone());
    let self_service = crate::approval::canonical_principal(&owner)
        == crate::approval::canonical_principal(&auth.session.username);
    // Only admins may mint tokens for another account (and those tokens cannot submit or
    // approve dangerous actions).
    if let Err(resp) = check_permission(self_service || auth.role.can_admin(), t) {
        return resp;
    }
    if state.users.get(&owner).await.ok().flatten().is_none() {
        return render_tokens_page(
            &state,
            &auth,
            t,
            StatusCode::BAD_REQUEST,
            Some(format!("owner account '{owner}' not found")),
            None,
            None,
        )
        .await;
    }
    let ttl_days = match opt_non_empty(form.expires_in_days) {
        Some(raw) => match raw.parse::<u64>() {
            Ok(d) => Some(d),
            Err(_) => {
                return render_tokens_page(
                    &state,
                    &auth,
                    t,
                    StatusCode::BAD_REQUEST,
                    Some(format!("invalid expires_in_days '{raw}'")),
                    None,
                    None,
                )
                .await;
            }
        },
        None => None,
    };
    let created = if self_service {
        state
            .tokens
            .create_self(
                &auth.session.username,
                auth.role,
                &form.name,
                role,
                ttl_days,
            )
            .await
    } else {
        state
            .tokens
            .create(
                &auth.session.username,
                auth.role,
                &owner,
                &form.name,
                role,
                ttl_days,
            )
            .await
    };
    match created {
        Ok(created) => {
            render_tokens_page(
                &state,
                &auth,
                t,
                StatusCode::CREATED,
                None,
                None,
                Some(created.plaintext),
            )
            .await
        }
        Err(e) => {
            render_tokens_page(
                &state,
                &auth,
                t,
                StatusCode::BAD_REQUEST,
                Some(e.to_string()),
                None,
                None,
            )
            .await
        }
    }
}

async fn tokens_revoke(
    State(state): State<AppState>,
    Path(id): Path<u64>,
    headers: HeaderMap,
    Form(form): Form<CsrfOnlyForm>,
) -> Response {
    let t = detect_lang(&headers).strings();
    let auth = match require_auth(&state, &headers).await {
        Ok(u) => u,
        Err(resp) => return resp,
    };
    if let Err(resp) = check_csrf(&auth.session.csrf_token, &form._csrf) {
        return resp;
    }
    match state
        .tokens
        .revoke(&auth.session.username, auth.role, id)
        .await
    {
        Ok(_) => Redirect::to("/tokens").into_response(),
        Err(Error::NotFound) => (StatusCode::NOT_FOUND, "token not found").into_response(),
        Err(Error::InvalidInput(_)) if !auth.role.can_admin() => {
            (StatusCode::FORBIDDEN, t.err_forbidden).into_response()
        }
        Err(e) => {
            render_tokens_page(
                &state,
                &auth,
                t,
                StatusCode::BAD_REQUEST,
                Some(e.to_string()),
                None,
                None,
            )
            .await
        }
    }
}

// ---------------------------------------------------------------------------
// 9. Metadata Column Naming (中繼資料欄位命名)
// ---------------------------------------------------------------------------

struct MetaColumnRowView {
    logical_key: String,
    physical_name: String,
    is_overridden: bool,
    layers: String,
    comment_tag: String,
    renamable: bool,
}

struct MetaProfileTableRow {
    name: String,
    meta_version: u64,
    override_count: usize,
}

#[derive(Template)]
#[template(path = "meta_profile.html")]
struct MetaProfileTemplate {
    t: &'static Strings,
    nav: Option<NavContext>,
    active: &'static str,
    flash_error: Option<String>,
    flash_ok: Option<String>,
    can_operate: bool,
    csrf: String,
    profile_version: u64,
    overrides_text: String,
    columns: Vec<MetaColumnRowView>,
    tables: Vec<MetaProfileTableRow>,
}

fn to_meta_column_rows(names: &dse_core::meta_columns::MetaColumnNames) -> Vec<MetaColumnRowView> {
    build_column_views(names)
        .into_iter()
        .map(|v| MetaColumnRowView {
            logical_key: v.logical_key,
            physical_name: v.physical_name,
            is_overridden: v.is_overridden,
            layers: v.layers.join(", "),
            comment_tag: v.comment_tag,
            renamable: v.renamable,
        })
        .collect()
}

async fn render_meta_profile_page(
    state: &AppState,
    auth: &AuthUser,
    t: &'static Strings,
    status: StatusCode,
    flash_error: Option<String>,
    flash_ok: Option<String>,
) -> Response {
    let nav = build_nav(state, auth).await;
    let profile = state
        .config_repo
        .get_global_meta_profile()
        .await
        .unwrap_or_else(|_| crate::models::Versioned {
            version: 0,
            item: dse_core::meta_columns::MetaColumnNames::defaults(),
        });
    let tables = state
        .config_repo
        .list_tables()
        .await
        .unwrap_or_default()
        .into_iter()
        .map(|v| MetaProfileTableRow {
            name: v.item.name,
            meta_version: v.item.meta_columns_version.max(1),
            override_count: v.item.meta_columns.overrides().len(),
        })
        .collect();
    let tmpl = MetaProfileTemplate {
        t,
        nav: Some(nav),
        active: "meta",
        flash_error,
        flash_ok,
        can_operate: auth.role.can_operate(),
        csrf: auth.session.csrf_token.clone(),
        profile_version: profile.version,
        overrides_text: format_overrides_lines(&profile.item),
        columns: to_meta_column_rows(&profile.item),
        tables,
    };
    render_template(status, &tmpl)
}

async fn meta_profile_page(State(state): State<AppState>, headers: HeaderMap) -> Response {
    let t = detect_lang(&headers).strings();
    let auth = match require_auth(&state, &headers).await {
        Ok(u) => u,
        Err(resp) => return resp,
    };
    render_meta_profile_page(&state, &auth, t, StatusCode::OK, None, None).await
}

#[derive(Deserialize)]
struct MetaProfileForm {
    #[serde(default)]
    _csrf: String,
    #[serde(default)]
    expected_version: u64,
    #[serde(default)]
    overrides: String,
}

async fn meta_profile_update(
    State(state): State<AppState>,
    headers: HeaderMap,
    Form(form): Form<MetaProfileForm>,
) -> Response {
    let t = detect_lang(&headers).strings();
    let auth = match require_auth(&state, &headers).await {
        Ok(u) => u,
        Err(resp) => return resp,
    };
    if let Err(resp) = check_permission(auth.role.can_operate(), t) {
        return resp;
    }
    if let Err(resp) = check_csrf(&auth.session.csrf_token, &form._csrf) {
        return resp;
    }
    let next = match parse_overrides_text(&form.overrides, None) {
        Ok(v) => v,
        Err(e) => {
            return render_meta_profile_page(
                &state,
                &auth,
                t,
                StatusCode::BAD_REQUEST,
                Some(e.to_string()),
                None,
            )
            .await;
        }
    };
    let before = state
        .config_repo
        .get_global_meta_profile()
        .await
        .ok()
        .map(|v| serde_json::to_value(&v.item).unwrap_or(Value::Null));
    let expected = if form.expected_version == 0 {
        None
    } else {
        Some(form.expected_version)
    };
    match state
        .config_repo
        .put_global_meta_profile(next, expected)
        .await
    {
        Ok(saved) => {
            record_audit(
                &state,
                AuditParams {
                    actor: &auth.session.username,
                    role: auth.role,
                    action: "meta.profile.update",
                    target: "global",
                    before,
                    after: Some(serde_json::to_value(&saved.item).unwrap_or(Value::Null)),
                    result: "ok",
                },
            )
            .await;
            Redirect::to("/meta").into_response()
        }
        Err(Error::Conflict) => {
            render_meta_profile_page(
                &state,
                &auth,
                t,
                StatusCode::CONFLICT,
                Some(t.err_conflict.to_string()),
                None,
            )
            .await
        }
        Err(e) => {
            render_meta_profile_page(
                &state,
                &auth,
                t,
                StatusCode::BAD_REQUEST,
                Some(e.to_string()),
                None,
            )
            .await
        }
    }
}

struct MetaRenameChangeView {
    logical_key: String,
    old_name: String,
    new_name: String,
    layers: String,
    comment_tag: String,
}

struct MetaRenamePreviewView {
    from_version: u64,
    to_version: u64,
    reason: String,
    overrides_text: String,
    changes: Vec<MetaRenameChangeView>,
}

struct MetaRevisionRowView {
    version: u64,
    changed_by: String,
    changed_at: String,
    reason: String,
    overrides_json: String,
}

#[derive(Template)]
#[template(path = "table_meta.html")]
struct TableMetaTemplate {
    t: &'static Strings,
    nav: Option<NavContext>,
    active: &'static str,
    flash_error: Option<String>,
    flash_ok: Option<String>,
    can_operate: bool,
    csrf: String,
    table_name: String,
    bound_source: String,
    sync_mode: String,
    meta_version: u64,
    source_cols_display: String,
    raw_partition_display: String,
    log_retention_days_display: String,
    log_retention_schedule_name: String,
    overrides_text: String,
    columns: Vec<MetaColumnRowView>,
    revisions: Vec<MetaRevisionRowView>,
    preview: Option<MetaRenamePreviewView>,
}

async fn render_table_meta_page(
    state: &AppState,
    auth: &AuthUser,
    t: &'static Strings,
    table: &SyncTableConfig,
    status: StatusCode,
    flash_error: Option<String>,
    preview: Option<MetaRenamePreviewView>,
) -> Response {
    let nav = build_nav(state, auth).await;
    let raw_revs = state
        .meta_revisions
        .list(&table.name)
        .await
        .unwrap_or_default();
    let revisions = raw_revs
        .into_iter()
        .map(|r| {
            let ts = DateTime::from_timestamp_millis(r.changed_at_ms)
                .map(fmt_utc)
                .unwrap_or_else(|| r.changed_at_ms.to_string());
            let overrides_json =
                serde_json::to_string(&r.names).unwrap_or_else(|_| "{}".to_string());
            MetaRevisionRowView {
                version: r.version,
                changed_by: r.changed_by,
                changed_at: ts,
                reason: r.reason.unwrap_or_else(|| "-".to_string()),
                overrides_json,
            }
        })
        .collect();
    let src_cols = table.all_source_columns();
    let source_cols_display = if src_cols.is_empty() {
        "-".to_string()
    } else {
        src_cols.join(", ")
    };
    let raw_partition_display = match &table.layout.raw_partition {
        Some(p) => format!("{} ({})", p.column, p.granularity.as_str()),
        None => t.tbl_layout_none.to_string(),
    };
    let (log_retention_days_display, log_retention_schedule_name) =
        match table.layout.log_retention_days {
            Some(d) => (
                d.to_string(),
                crate::models::log_retention_schedule_name(&table.name),
            ),
            None => (t.tbl_layout_none.to_string(), t.tbl_layout_none.to_string()),
        };
    let tmpl = TableMetaTemplate {
        t,
        nav: Some(nav),
        active: "tables",
        flash_error,
        flash_ok: None,
        can_operate: auth.role.can_operate(),
        csrf: auth.session.csrf_token.clone(),
        table_name: table.name.clone(),
        bound_source: table.source.clone(),
        sync_mode: table.mode.clone(),
        meta_version: table.meta_columns_version.max(1),
        source_cols_display,
        raw_partition_display,
        log_retention_days_display,
        log_retention_schedule_name,
        overrides_text: format_overrides_lines(&table.meta_columns),
        columns: to_meta_column_rows(&table.meta_columns),
        revisions,
        preview,
    };
    render_template(status, &tmpl)
}

async fn table_meta_page(
    State(state): State<AppState>,
    Path(name): Path<String>,
    headers: HeaderMap,
) -> Response {
    let t = detect_lang(&headers).strings();
    let auth = match require_auth(&state, &headers).await {
        Ok(u) => u,
        Err(resp) => return resp,
    };
    let Some(table) = state.config_repo.get_table(&name).await.ok().flatten() else {
        return (StatusCode::NOT_FOUND, "table not found").into_response();
    };
    render_table_meta_page(&state, &auth, t, &table.item, StatusCode::OK, None, None).await
}

#[derive(Deserialize)]
struct TableMetaRenameForm {
    #[serde(default)]
    _csrf: String,
    #[serde(default)]
    overrides: String,
    #[serde(default)]
    reason: String,
}

async fn table_meta_preview(
    State(state): State<AppState>,
    Path(name): Path<String>,
    headers: HeaderMap,
    Form(form): Form<TableMetaRenameForm>,
) -> Response {
    let t = detect_lang(&headers).strings();
    let auth = match require_auth(&state, &headers).await {
        Ok(u) => u,
        Err(resp) => return resp,
    };
    if let Err(resp) = check_permission(auth.role.can_operate(), t) {
        return resp;
    }
    if let Err(resp) = check_csrf(&auth.session.csrf_token, &form._csrf) {
        return resp;
    }
    let Some(table) = state.config_repo.get_table(&name).await.ok().flatten() else {
        return (StatusCode::NOT_FOUND, "table not found").into_response();
    };
    let next = match parse_overrides_text(&form.overrides, Some(&table.item.meta_columns)) {
        Ok(v) => v,
        Err(e) => {
            return render_table_meta_page(
                &state,
                &auth,
                t,
                &table.item,
                StatusCode::BAD_REQUEST,
                Some(e.to_string()),
                None,
            )
            .await;
        }
    };
    match validate_table_rename(&table.item, &next, &form.reason) {
        Ok(pv) => {
            let view = MetaRenamePreviewView {
                from_version: pv.from_version,
                to_version: pv.to_version,
                reason: pv.reason,
                overrides_text: form.overrides,
                changes: pv
                    .changes
                    .into_iter()
                    .map(|c| MetaRenameChangeView {
                        logical_key: c.logical_key,
                        old_name: c.old_name,
                        new_name: c.new_name,
                        layers: c.layers.join(", "),
                        comment_tag: c.comment_tag,
                    })
                    .collect(),
            };
            render_table_meta_page(
                &state,
                &auth,
                t,
                &table.item,
                StatusCode::OK,
                None,
                Some(view),
            )
            .await
        }
        Err(e) => {
            render_table_meta_page(
                &state,
                &auth,
                t,
                &table.item,
                StatusCode::BAD_REQUEST,
                Some(e.to_string()),
                None,
            )
            .await
        }
    }
}
async fn table_meta_rename_submit(
    State(state): State<AppState>,
    Path(name): Path<String>,
    headers: HeaderMap,
    Form(form): Form<TableMetaRenameForm>,
) -> Response {
    let t = detect_lang(&headers).strings();
    let auth = match require_auth(&state, &headers).await {
        Ok(u) => u,
        Err(resp) => return resp,
    };
    if let Err(resp) = check_permission(auth.role.can_operate(), t) {
        return resp;
    }
    if let Err(resp) = check_csrf(&auth.session.csrf_token, &form._csrf) {
        return resp;
    }
    let Some(table) = state.config_repo.get_table(&name).await.ok().flatten() else {
        return (StatusCode::NOT_FOUND, "table not found").into_response();
    };
    let next = match parse_overrides_text(&form.overrides, Some(&table.item.meta_columns)) {
        Ok(v) => v,
        Err(e) => {
            return render_table_meta_page(
                &state,
                &auth,
                t,
                &table.item,
                StatusCode::BAD_REQUEST,
                Some(e.to_string()),
                None,
            )
            .await;
        }
    };
    let pv = match validate_table_rename(&table.item, &next, &form.reason) {
        Ok(v) => v,
        Err(e) => {
            return render_table_meta_page(
                &state,
                &auth,
                t,
                &table.item,
                StatusCode::BAD_REQUEST,
                Some(e.to_string()),
                None,
            )
            .await;
        }
    };
    let params = match crate::api::rename_job_params(&pv) {
        Ok(v) => v,
        Err(e) => {
            return render_table_meta_page(
                &state,
                &auth,
                t,
                &table.item,
                StatusCode::BAD_REQUEST,
                Some(e.to_string()),
                None,
            )
            .await;
        }
    };
    match state
        .approvals
        .request(
            &auth.session.username,
            auth.role,
            DangerousAction::RenameMetaColumns,
            &table.item.name,
            params,
            &pv.reason,
        )
        .await
    {
        Ok(_) => Redirect::to("/approvals").into_response(),
        Err(e) => {
            render_table_meta_page(
                &state,
                &auth,
                t,
                &table.item,
                StatusCode::BAD_REQUEST,
                Some(e.to_string()),
                None,
            )
            .await
        }
    }
}

// ---------------------------------------------------------------------------
// 10. Notifications & Alert Catalogue (告警通知)
// ---------------------------------------------------------------------------

struct NotificationChannelRowView {
    idx: usize,
    name: String,
    kind: String,
    target_summary: String,
    secret_ref: String,
    secret_ref_edit: String,
    min_severity: String,
    enabled: bool,
    version: u64,
    webhook_url: String,
    smtp_host: String,
    smtp_port: String,
    smtp_username: String,
    smtp_from: String,
    smtp_to: String,
    smtp_tls: String,
    rate_limit_per_min: u32,
    dedup_window_secs: u64,
}

struct AlertCatalogueRowView {
    code: &'static str,
    severity: &'static str,
    title: &'static str,
}

#[derive(Template)]
#[template(path = "notifications.html")]
struct NotificationsTemplate {
    t: &'static Strings,
    nav: Option<NavContext>,
    active: &'static str,
    flash_error: Option<String>,
    flash_ok: Option<String>,
    can_admin: bool,
    csrf: String,
    items: Vec<NotificationChannelRowView>,
    catalogue: Vec<AlertCatalogueRowView>,
}

fn to_alert_lang(lang: Lang) -> AlertLang {
    match lang {
        Lang::ZhTw => AlertLang::ZhTw,
        Lang::En => AlertLang::En,
    }
}

async fn render_notifications_page(
    state: &AppState,
    auth: &AuthUser,
    lang: Lang,
    status: StatusCode,
    flash_error: Option<String>,
    flash_ok: Option<String>,
) -> Response {
    let t = lang.strings();
    let alert_lang = to_alert_lang(lang);
    let nav = build_nav(state, auth).await;
    let rows = state
        .config_repo
        .list_notification_channels()
        .await
        .unwrap_or_default();
    let items = rows
        .into_iter()
        .enumerate()
        .map(|(idx, mut v)| {
            if !auth.role.can_admin() {
                v.item = v.item.redacted();
            }
            let target_summary = v.item.target_summary();
            let secret_ref = v.item.secret_ref_display();
            let secret_ref_edit = if v.item.kind == "smtp" {
                v.item.smtp_password_secret_ref.clone().unwrap_or_default()
            } else {
                v.item.webhook_secret_ref.clone().unwrap_or_default()
            };
            NotificationChannelRowView {
                idx,
                name: v.item.name,
                kind: v.item.kind,
                target_summary,
                secret_ref,
                secret_ref_edit,
                min_severity: v.item.min_severity,
                enabled: v.item.enabled,
                version: v.version,
                webhook_url: v.item.webhook_url.unwrap_or_default(),
                smtp_host: v.item.smtp_host.unwrap_or_default(),
                smtp_port: v.item.smtp_port.unwrap_or(587).to_string(),
                smtp_username: v.item.smtp_username.unwrap_or_default(),
                smtp_from: v.item.smtp_from.unwrap_or_default(),
                smtp_to: v.item.smtp_to.join(", "),
                smtp_tls: v.item.smtp_tls,
                rate_limit_per_min: v.item.rate_limit_per_min,
                dedup_window_secs: v.item.dedup_window_secs,
            }
        })
        .collect();
    let catalogue = AlertKind::ALL
        .into_iter()
        .map(|k| AlertCatalogueRowView {
            code: k.code(),
            severity: k.default_severity().as_str(),
            title: k.title(alert_lang),
        })
        .collect();
    let tmpl = NotificationsTemplate {
        t,
        nav: Some(nav),
        active: "notifications",
        flash_error,
        flash_ok,
        can_admin: auth.role.can_admin(),
        csrf: auth.session.csrf_token.clone(),
        items,
        catalogue,
    };
    render_template(status, &tmpl)
}

async fn notifications_page(State(state): State<AppState>, headers: HeaderMap) -> Response {
    let lang = detect_lang(&headers);
    let auth = match require_auth(&state, &headers).await {
        Ok(u) => u,
        Err(resp) => return resp,
    };
    render_notifications_page(&state, &auth, lang, StatusCode::OK, None, None).await
}

#[derive(Deserialize)]
struct NotificationChannelForm {
    #[serde(default)]
    _csrf: String,
    #[serde(default)]
    expected_version: Option<u64>,
    #[serde(default)]
    name: String,
    kind: String,
    #[serde(default = "default_info_sev")]
    min_severity: String,
    #[serde(default)]
    webhook_url: Option<String>,
    #[serde(default)]
    secret_ref: Option<String>,
    #[serde(default)]
    smtp_host: Option<String>,
    #[serde(default)]
    smtp_port: Option<String>,
    #[serde(default)]
    smtp_username: Option<String>,
    #[serde(default)]
    smtp_from: Option<String>,
    #[serde(default)]
    smtp_to: Option<String>,
    #[serde(default = "default_starttls")]
    smtp_tls: String,
    #[serde(default)]
    rate_limit_per_min: Option<String>,
    #[serde(default)]
    dedup_window_secs: Option<String>,
}

fn default_info_sev() -> String {
    "info".into()
}

fn default_starttls() -> String {
    "starttls".into()
}

fn build_channel_from_form(
    name: String,
    enabled: bool,
    form: &NotificationChannelForm,
) -> Result<NotificationChannelConfig, String> {
    let kind = form.kind.trim().to_ascii_lowercase();
    let sref = opt_non_empty(form.secret_ref.clone());
    let smtp_port = match opt_non_empty(form.smtp_port.clone()) {
        Some(raw) => Some(
            raw.parse::<u16>()
                .map_err(|_| format!("invalid smtp_port '{raw}'"))?,
        ),
        None => None,
    };
    let rate_limit_per_min = match opt_non_empty(form.rate_limit_per_min.clone()) {
        Some(raw) => raw
            .parse::<u32>()
            .map_err(|_| format!("invalid rate_limit_per_min '{raw}'"))?,
        None => 30,
    };
    let dedup_window_secs = match opt_non_empty(form.dedup_window_secs.clone()) {
        Some(raw) => raw
            .parse::<u64>()
            .map_err(|_| format!("invalid dedup_window_secs '{raw}'"))?,
        None => 300,
    };
    let smtp_to = parse_uk_cols(form.smtp_to.as_deref().unwrap_or(""));
    let (webhook_secret_ref, smtp_password_secret_ref) = if kind == "smtp" {
        (None, sref)
    } else {
        (sref, None)
    };
    Ok(NotificationChannelConfig {
        name,
        kind,
        enabled,
        min_severity: form.min_severity.trim().to_ascii_lowercase(),
        webhook_url: opt_non_empty(form.webhook_url.clone()),
        webhook_secret_ref,
        smtp_host: opt_non_empty(form.smtp_host.clone()),
        smtp_port,
        smtp_username: opt_non_empty(form.smtp_username.clone()),
        smtp_password_secret_ref,
        smtp_from: opt_non_empty(form.smtp_from.clone()),
        smtp_to,
        smtp_tls: form.smtp_tls.trim().to_ascii_lowercase(),
        rate_limit_per_min,
        dedup_window_secs,
    })
}

async fn notifications_create(
    State(state): State<AppState>,
    headers: HeaderMap,
    Form(form): Form<NotificationChannelForm>,
) -> Response {
    let lang = detect_lang(&headers);
    let t = lang.strings();
    let auth = match require_auth(&state, &headers).await {
        Ok(u) => u,
        Err(resp) => return resp,
    };
    if let Err(resp) = check_permission(auth.role.can_admin(), t) {
        return resp;
    }
    if let Err(resp) = check_csrf(&auth.session.csrf_token, &form._csrf) {
        return resp;
    }
    let cfg = match build_channel_from_form(form.name.trim().to_string(), true, &form) {
        Ok(c) => c,
        Err(msg) => {
            return render_notifications_page(
                &state,
                &auth,
                lang,
                StatusCode::BAD_REQUEST,
                Some(msg),
                None,
            )
            .await;
        }
    };
    match state.config_repo.put_notification_channel(cfg, None).await {
        Ok(saved) => {
            record_audit(
                &state,
                AuditParams {
                    actor: &auth.session.username,
                    role: auth.role,
                    action: "notification.create",
                    target: &saved.item.name,
                    before: None,
                    after: Some(serde_json::to_value(&saved.item).unwrap_or(Value::Null)),
                    result: "ok",
                },
            )
            .await;
            Redirect::to("/notifications").into_response()
        }
        Err(Error::Conflict) => {
            render_notifications_page(
                &state,
                &auth,
                lang,
                StatusCode::CONFLICT,
                Some(t.err_conflict.to_string()),
                None,
            )
            .await
        }
        Err(e) => {
            render_notifications_page(
                &state,
                &auth,
                lang,
                StatusCode::BAD_REQUEST,
                Some(e.to_string()),
                None,
            )
            .await
        }
    }
}

async fn notifications_edit(
    State(state): State<AppState>,
    Path(name): Path<String>,
    headers: HeaderMap,
    Form(form): Form<NotificationChannelForm>,
) -> Response {
    let lang = detect_lang(&headers);
    let t = lang.strings();
    let auth = match require_auth(&state, &headers).await {
        Ok(u) => u,
        Err(resp) => return resp,
    };
    if let Err(resp) = check_permission(auth.role.can_admin(), t) {
        return resp;
    }
    if let Err(resp) = check_csrf(&auth.session.csrf_token, &form._csrf) {
        return resp;
    }
    let Some(existing) = state
        .config_repo
        .get_notification_channel(&name)
        .await
        .ok()
        .flatten()
    else {
        return (StatusCode::NOT_FOUND, "notification channel not found").into_response();
    };
    let before = serde_json::to_value(&existing.item).unwrap_or(Value::Null);
    let cfg = match build_channel_from_form(existing.item.name, existing.item.enabled, &form) {
        Ok(c) => c,
        Err(msg) => {
            return render_notifications_page(
                &state,
                &auth,
                lang,
                StatusCode::BAD_REQUEST,
                Some(msg),
                None,
            )
            .await;
        }
    };
    let expected = form.expected_version.unwrap_or(existing.version);
    match state
        .config_repo
        .put_notification_channel(cfg, Some(expected))
        .await
    {
        Ok(saved) => {
            record_audit(
                &state,
                AuditParams {
                    actor: &auth.session.username,
                    role: auth.role,
                    action: "notification.edit",
                    target: &saved.item.name,
                    before: Some(before),
                    after: Some(serde_json::to_value(&saved.item).unwrap_or(Value::Null)),
                    result: "ok",
                },
            )
            .await;
            Redirect::to("/notifications").into_response()
        }
        Err(Error::Conflict) => {
            render_notifications_page(
                &state,
                &auth,
                lang,
                StatusCode::CONFLICT,
                Some(t.err_conflict.to_string()),
                None,
            )
            .await
        }
        Err(e) => {
            render_notifications_page(
                &state,
                &auth,
                lang,
                StatusCode::BAD_REQUEST,
                Some(e.to_string()),
                None,
            )
            .await
        }
    }
}

async fn notifications_toggle(
    State(state): State<AppState>,
    Path(name): Path<String>,
    headers: HeaderMap,
    Form(form): Form<VersionedActionForm>,
) -> Response {
    let lang = detect_lang(&headers);
    let t = lang.strings();
    let auth = match require_auth(&state, &headers).await {
        Ok(u) => u,
        Err(resp) => return resp,
    };
    if let Err(resp) = check_permission(auth.role.can_admin(), t) {
        return resp;
    }
    if let Err(resp) = check_csrf(&auth.session.csrf_token, &form._csrf) {
        return resp;
    }
    let Some(existing) = state
        .config_repo
        .get_notification_channel(&name)
        .await
        .ok()
        .flatten()
    else {
        return (StatusCode::NOT_FOUND, "notification channel not found").into_response();
    };
    let before = serde_json::to_value(&existing.item).unwrap_or(Value::Null);
    let mut updated = existing.item;
    updated.enabled = !updated.enabled;
    let action = if updated.enabled {
        "notification.enable"
    } else {
        "notification.disable"
    };
    match state
        .config_repo
        .put_notification_channel(updated, Some(form.expected_version))
        .await
    {
        Ok(saved) => {
            record_audit(
                &state,
                AuditParams {
                    actor: &auth.session.username,
                    role: auth.role,
                    action,
                    target: &saved.item.name,
                    before: Some(before),
                    after: Some(serde_json::to_value(&saved.item).unwrap_or(Value::Null)),
                    result: "ok",
                },
            )
            .await;
            Redirect::to("/notifications").into_response()
        }
        Err(Error::Conflict) => {
            render_notifications_page(
                &state,
                &auth,
                lang,
                StatusCode::CONFLICT,
                Some(t.err_conflict.to_string()),
                None,
            )
            .await
        }
        Err(e) => {
            render_notifications_page(
                &state,
                &auth,
                lang,
                StatusCode::BAD_REQUEST,
                Some(e.to_string()),
                None,
            )
            .await
        }
    }
}

async fn notifications_test(
    State(state): State<AppState>,
    Path(name): Path<String>,
    headers: HeaderMap,
    Form(form): Form<CsrfOnlyForm>,
) -> Response {
    let lang = detect_lang(&headers);
    let t = lang.strings();
    let auth = match require_auth(&state, &headers).await {
        Ok(u) => u,
        Err(resp) => return resp,
    };
    if let Err(resp) = check_permission(auth.role.can_admin(), t) {
        return resp;
    }
    if let Err(resp) = check_csrf(&auth.session.csrf_token, &form._csrf) {
        return resp;
    }
    match state
        .notifications
        .send_test_alert(&name, &auth.session.username, to_alert_lang(lang))
        .await
    {
        Ok(rep) if rep.ok => {
            record_audit(
                &state,
                AuditParams {
                    actor: &auth.session.username,
                    role: auth.role,
                    action: "notification.test",
                    target: &name,
                    before: None,
                    after: Some(serde_json::to_value(&rep).unwrap_or(Value::Null)),
                    result: "ok",
                },
            )
            .await;
            render_notifications_page(
                &state,
                &auth,
                lang,
                StatusCode::OK,
                None,
                Some(format!("{}: {name}", t.notif_test_ok)),
            )
            .await
        }
        Ok(rep) => {
            let err_msg = rep
                .error
                .clone()
                .unwrap_or_else(|| "test alert failed".into());
            record_audit(
                &state,
                AuditParams {
                    actor: &auth.session.username,
                    role: auth.role,
                    action: "notification.test",
                    target: &name,
                    before: None,
                    after: Some(serde_json::to_value(&rep).unwrap_or(Value::Null)),
                    result: "error",
                },
            )
            .await;
            render_notifications_page(
                &state,
                &auth,
                lang,
                StatusCode::BAD_GATEWAY,
                Some(err_msg),
                None,
            )
            .await
        }
        Err(Error::NotFound) => {
            (StatusCode::NOT_FOUND, "notification channel not found").into_response()
        }
        Err(e) => {
            render_notifications_page(
                &state,
                &auth,
                lang,
                StatusCode::BAD_REQUEST,
                Some(e.to_string()),
                None,
            )
            .await
        }
    }
}

// ---------------------------------------------------------------------------
// Self-service table sync requests (申請頁)
// ---------------------------------------------------------------------------

struct RequestRowView {
    id: u64,
    requester: String,
    created_at: String,
    source: String,
    src_table: String,
    desired_mode: String,
    desired_freshness: String,
    target_doris_db: String,
    business_reason: String,
    contact: String,
    status_label: &'static str,
    status_class: &'static str,
    reviewer: String,
    review_note: String,
    resulting_table: String,
}

fn request_status_display(
    status: TableRequestStatus,
    t: &'static Strings,
) -> (&'static str, &'static str) {
    match status {
        TableRequestStatus::Submitted => (t.req_status_submitted, "cc-status-warn"),
        TableRequestStatus::Approved => (t.req_status_approved, "cc-status-on"),
        TableRequestStatus::Created => (t.req_status_created, "cc-status-on"),
        TableRequestStatus::Rejected => (t.req_status_rejected, "cc-status-off"),
        TableRequestStatus::Withdrawn => (t.req_status_withdrawn, "cc-status-off"),
    }
}

fn to_request_row_view(r: &TableRequest, t: &'static Strings) -> RequestRowView {
    let (status_label, status_class) = request_status_display(r.status, t);
    let desired_mode = match r.desired_mode {
        DesiredSyncMode::NotSure => t.req_mode_not_sure.to_string(),
        other => other.as_str().to_string(),
    };
    RequestRowView {
        id: r.id,
        requester: r.requester.clone(),
        created_at: r.created_at.format("%Y-%m-%d %H:%M UTC").to_string(),
        source: r.source.clone(),
        src_table: r.qualified_src_table(),
        desired_mode,
        desired_freshness: if r.desired_freshness.is_empty() {
            "—".to_string()
        } else {
            r.desired_freshness.clone()
        },
        target_doris_db: r.target_doris_db.clone().unwrap_or_else(|| "—".to_string()),
        business_reason: r.business_reason.clone(),
        contact: if r.contact.is_empty() {
            "—".to_string()
        } else {
            r.contact.clone()
        },
        status_label,
        status_class,
        reviewer: r.reviewer.clone().unwrap_or_default(),
        review_note: r.review_note.clone().unwrap_or_default(),
        resulting_table: r.resulting_table.clone().unwrap_or_default(),
    }
}

struct PreflightView {
    exists: bool,
    num_rows: String,
    last_analyzed: String,
    primary_key: String,
    unique_keys: String,
    leading_indexes: String,
    has_usable_watermark_index: bool,
    watermark_candidates: String,
    cached: bool,
}

fn to_preflight_view(pf: &PreflightResult) -> PreflightView {
    let r = &pf.report;
    let uk_str = if r.unique_keys.is_empty() {
        "—".to_string()
    } else {
        r.unique_keys
            .iter()
            .map(|cols| format!("({})", cols.join(", ")))
            .collect::<Vec<_>>()
            .join("; ")
    };
    let leading_str = if r.leading_indexes.is_empty() {
        "—".to_string()
    } else {
        r.leading_indexes
            .iter()
            .map(|i| format!("{}:{}", i.index_name, i.column_name))
            .collect::<Vec<_>>()
            .join(", ")
    };
    let wm_str = r
        .watermark_index_candidates
        .iter()
        .map(|i| format!("{} ({})", i.column_name, i.index_name))
        .collect::<Vec<_>>()
        .join(", ");
    PreflightView {
        exists: r.exists,
        num_rows: r
            .num_rows
            .map(|n| n.to_string())
            .unwrap_or_else(|| "—".to_string()),
        last_analyzed: r
            .last_analyzed
            .map(|dt| dt.format("%Y-%m-%d %H:%M UTC").to_string())
            .unwrap_or_else(|| "—".to_string()),
        primary_key: if r.primary_key.is_empty() {
            "—".to_string()
        } else {
            r.primary_key.join(", ")
        },
        unique_keys: uk_str,
        leading_indexes: leading_str,
        has_usable_watermark_index: r.has_usable_watermark_index,
        watermark_candidates: wm_str,
        cached: pf.cached,
    }
}

#[derive(Template)]
#[template(path = "requests.html")]
struct RequestsTemplate {
    t: &'static Strings,
    nav: Option<NavContext>,
    active: &'static str,
    flash_error: Option<String>,
    flash_ok: Option<String>,
    can_operate: bool,
    sources: Vec<String>,
    filter_status: String,
    filter_source: String,
    filter_requester: String,
    filter_mine_only: bool,
    items: Vec<RequestRowView>,
}

#[derive(Template)]
#[template(path = "request_new.html")]
struct RequestNewTemplate {
    t: &'static Strings,
    nav: Option<NavContext>,
    active: &'static str,
    flash_error: Option<String>,
    flash_ok: Option<String>,
    csrf: String,
    sources: Vec<String>,
    form_source: String,
    form_owner: String,
    form_table: String,
    form_mode: String,
    form_freshness: String,
    form_doris_db: String,
    form_reason: String,
    form_contact: String,
}

#[derive(Template)]
#[template(path = "request_detail.html")]
struct RequestDetailTemplate {
    t: &'static Strings,
    nav: Option<NavContext>,
    active: &'static str,
    flash_error: Option<String>,
    flash_ok: Option<String>,
    csrf: String,
    req: RequestRowView,
    can_operate: bool,
    can_withdraw: bool,
    can_reject: bool,
    can_convert: bool,
    self_approve_blocked: bool,
    preflight: Option<PreflightView>,
    prefill_table_name: String,
    prefill_mode: String,
    prefill_uk_cols: String,
    prefill_seq_col: String,
    tuning_blank: Vec<TuningFieldView>,
}

#[derive(Debug, Default, Deserialize)]
struct RequestsFilterQuery {
    #[serde(default)]
    status: String,
    #[serde(default)]
    source: String,
    #[serde(default)]
    requester: String,
    #[serde(default)]
    mine_only: Option<String>,
}

#[derive(Deserialize)]
struct RequestCreateForm {
    #[serde(default)]
    _csrf: String,
    #[serde(default)]
    source: String,
    #[serde(default)]
    oracle_owner: String,
    #[serde(default)]
    oracle_table: String,
    #[serde(default)]
    desired_mode: String,
    #[serde(default)]
    desired_freshness: String,
    #[serde(default)]
    target_doris_db: Option<String>,
    #[serde(default)]
    business_reason: String,
    #[serde(default)]
    contact: String,
}

#[derive(Deserialize)]
struct RequestActionCsrfForm {
    #[serde(default)]
    _csrf: String,
}

#[derive(Deserialize)]
struct RequestRejectForm {
    #[serde(default)]
    _csrf: String,
    #[serde(default)]
    review_note: Option<String>,
}

#[derive(Deserialize)]
struct RequestConvertForm {
    #[serde(default)]
    _csrf: String,
    name: String,
    source: String,
    mode: String,
    src_table: String,
    #[serde(default)]
    cdc_table: Option<String>,
    uk_cols: String,
    #[serde(default)]
    seq_column: Option<String>,
    #[serde(default = "default_off")]
    group_commit: String,
    #[serde(default)]
    two_phase_commit: Option<String>,
    #[serde(default)]
    max_wait_ms: Option<String>,
    #[serde(flatten)]
    tuning: TuningForm,
    #[serde(default)]
    source_columns: Option<String>,
    #[serde(default)]
    meta_overrides: Option<String>,
    #[serde(default)]
    review_note: Option<String>,
}

async fn requests_page(
    State(state): State<AppState>,
    headers: HeaderMap,
    axum::extract::Query(query): axum::extract::Query<RequestsFilterQuery>,
) -> Response {
    let t = detect_lang(&headers).strings();
    let auth = match require_auth(&state, &headers).await {
        Ok(u) => u,
        Err(resp) => return resp,
    };
    let status = if query.status.trim().is_empty() {
        None
    } else {
        TableRequestStatus::parse(&query.status).ok()
    };
    let mine_only = parse_checkbox(&query.mine_only);
    let filter = TableRequestFilter {
        status,
        source: opt_non_empty(Some(query.source.clone())),
        requester: opt_non_empty(Some(query.requester.clone())),
        mine_only,
    };
    let rows = state
        .table_requests
        .list(&auth.session.username, auth.role, &filter)
        .await
        .unwrap_or_default();
    let sources: Vec<String> = state
        .config_repo
        .list_sources()
        .await
        .unwrap_or_default()
        .into_iter()
        .filter(|s| s.item.kind.eq_ignore_ascii_case("oracle"))
        .map(|s| s.item.name)
        .collect();
    let nav = build_nav(&state, &auth).await;
    let tmpl = RequestsTemplate {
        t,
        nav: Some(nav),
        active: "requests",
        flash_error: None,
        flash_ok: None,
        can_operate: auth.role.can_operate(),
        sources,
        filter_status: query.status,
        filter_source: query.source,
        filter_requester: query.requester,
        filter_mine_only: mine_only,
        items: rows.iter().map(|r| to_request_row_view(r, t)).collect(),
    };
    render_template(StatusCode::OK, &tmpl)
}

async fn render_request_new_page(
    state: &AppState,
    auth: &AuthUser,
    t: &'static Strings,
    status: StatusCode,
    flash_error: Option<String>,
    form: Option<&RequestCreateForm>,
) -> Response {
    let sources: Vec<String> = state
        .config_repo
        .list_sources()
        .await
        .unwrap_or_default()
        .into_iter()
        .filter(|s| s.item.kind.eq_ignore_ascii_case("oracle"))
        .map(|s| s.item.name)
        .collect();
    let nav = build_nav(state, auth).await;
    let tmpl = RequestNewTemplate {
        t,
        nav: Some(nav),
        active: "requests",
        flash_error,
        flash_ok: None,
        csrf: auth.session.csrf_token.clone(),
        sources,
        form_source: form.map(|f| f.source.clone()).unwrap_or_default(),
        form_owner: form.map(|f| f.oracle_owner.clone()).unwrap_or_default(),
        form_table: form.map(|f| f.oracle_table.clone()).unwrap_or_default(),
        form_mode: form
            .map(|f| f.desired_mode.clone())
            .filter(|s| !s.is_empty())
            .unwrap_or_else(|| "not_sure".to_string()),
        form_freshness: form
            .map(|f| f.desired_freshness.clone())
            .unwrap_or_default(),
        form_doris_db: form
            .and_then(|f| f.target_doris_db.clone())
            .unwrap_or_default(),
        form_reason: form.map(|f| f.business_reason.clone()).unwrap_or_default(),
        form_contact: form.map(|f| f.contact.clone()).unwrap_or_default(),
    };
    render_template(status, &tmpl)
}

async fn requests_new_page(State(state): State<AppState>, headers: HeaderMap) -> Response {
    let t = detect_lang(&headers).strings();
    let auth = match require_auth(&state, &headers).await {
        Ok(u) => u,
        Err(resp) => return resp,
    };
    render_request_new_page(&state, &auth, t, StatusCode::OK, None, None).await
}

async fn requests_create(
    State(state): State<AppState>,
    headers: HeaderMap,
    Form(form): Form<RequestCreateForm>,
) -> Response {
    let t = detect_lang(&headers).strings();
    let auth = match require_auth(&state, &headers).await {
        Ok(u) => u,
        Err(resp) => return resp,
    };
    if let Err(resp) = check_csrf(&auth.session.csrf_token, &form._csrf) {
        return resp;
    }
    let input = NewTableRequest {
        source: form.source.clone(),
        oracle_owner: form.oracle_owner.clone(),
        oracle_table: form.oracle_table.clone(),
        desired_mode: form.desired_mode.clone(),
        desired_freshness: form.desired_freshness.clone(),
        target_doris_db: form.target_doris_db.clone(),
        business_reason: form.business_reason.clone(),
        contact: form.contact.clone(),
    };
    match state
        .table_requests
        .submit(&auth.session.username, auth.role, input)
        .await
    {
        Ok(req) => {
            state.notify_table_request_submitted(&req);
            Redirect::to(&format!("/requests/{}", req.id)).into_response()
        }
        Err(e) => {
            render_request_new_page(
                &state,
                &auth,
                t,
                StatusCode::BAD_REQUEST,
                Some(e.to_string()),
                Some(&form),
            )
            .await
        }
    }
}

#[allow(clippy::too_many_arguments)]
async fn render_request_detail_page(
    state: &AppState,
    auth: &AuthUser,
    t: &'static Strings,
    req: &TableRequest,
    status: StatusCode,
    flash_error: Option<String>,
    flash_ok: Option<String>,
    preflight: Option<PreflightResult>,
) -> Response {
    let can_operate = auth.role.can_operate();
    let is_owner = req.is_owned_by(&auth.session.username);
    let can_withdraw = is_owner && req.status == TableRequestStatus::Submitted;
    let can_reject = can_operate && req.status.can_transition_to(TableRequestStatus::Rejected);
    let self_approve_blocked = can_operate && is_owner && req.status.is_open();
    let can_convert =
        can_operate && !is_owner && req.status.can_transition_to(TableRequestStatus::Created);

    let pf = match preflight {
        Some(p) if can_operate => Some(p),
        None if can_operate => state.table_requests.cached_preflight(req.id).await,
        _ => None,
    };

    let prefill_uk_cols = pf
        .as_ref()
        .map(|p| {
            if !p.report.primary_key.is_empty() {
                p.report.primary_key.join(",")
            } else if let Some(first_uk) = p.report.unique_keys.first() {
                first_uk.join(",")
            } else {
                String::new()
            }
        })
        .unwrap_or_default();
    let prefill_seq_col = pf
        .as_ref()
        .and_then(|p| p.report.watermark_index_candidates.first())
        .map(|c| c.column_name.clone())
        .unwrap_or_default();

    let nav = build_nav(state, auth).await;
    let tmpl = RequestDetailTemplate {
        t,
        nav: Some(nav),
        active: "requests",
        flash_error,
        flash_ok,
        csrf: auth.session.csrf_token.clone(),
        req: to_request_row_view(req, t),
        can_operate,
        can_withdraw,
        can_reject,
        can_convert,
        self_approve_blocked,
        preflight: pf.as_ref().map(to_preflight_view),
        prefill_table_name: req.suggested_table_name(),
        prefill_mode: req.desired_mode.suggested_table_mode().to_string(),
        prefill_uk_cols,
        prefill_seq_col,
        tuning_blank: tuning_fields(&dse_core::TableTuning::default()),
    };
    render_template(status, &tmpl)
}

async fn requests_detail_page(
    State(state): State<AppState>,
    Path(id): Path<u64>,
    headers: HeaderMap,
) -> Response {
    let t = detect_lang(&headers).strings();
    let auth = match require_auth(&state, &headers).await {
        Ok(u) => u,
        Err(resp) => return resp,
    };
    let req = match state.table_requests.get(id).await {
        Ok(Some(r)) => r,
        Ok(None) => return (StatusCode::NOT_FOUND, "not found").into_response(),
        Err(e) => return (StatusCode::INTERNAL_SERVER_ERROR, e.to_string()).into_response(),
    };
    if !auth.role.can_operate() && !req.is_owned_by(&auth.session.username) {
        return (StatusCode::FORBIDDEN, t.err_forbidden).into_response();
    }
    render_request_detail_page(&state, &auth, t, &req, StatusCode::OK, None, None, None).await
}

async fn requests_withdraw(
    State(state): State<AppState>,
    Path(id): Path<u64>,
    headers: HeaderMap,
    Form(form): Form<RequestActionCsrfForm>,
) -> Response {
    let t = detect_lang(&headers).strings();
    let auth = match require_auth(&state, &headers).await {
        Ok(u) => u,
        Err(resp) => return resp,
    };
    if let Err(resp) = check_csrf(&auth.session.csrf_token, &form._csrf) {
        return resp;
    }
    let existing = match state.table_requests.get(id).await {
        Ok(Some(r)) => r,
        Ok(None) => return (StatusCode::NOT_FOUND, "not found").into_response(),
        Err(e) => return (StatusCode::INTERNAL_SERVER_ERROR, e.to_string()).into_response(),
    };
    if !existing.is_owned_by(&auth.session.username) {
        return (StatusCode::FORBIDDEN, t.err_forbidden).into_response();
    }
    match state
        .table_requests
        .withdraw(id, &auth.session.username, auth.role)
        .await
    {
        Ok(_) => Redirect::to(&format!("/requests/{id}")).into_response(),
        Err(e) => {
            render_request_detail_page(
                &state,
                &auth,
                t,
                &existing,
                StatusCode::BAD_REQUEST,
                Some(e.to_string()),
                None,
                None,
            )
            .await
        }
    }
}

async fn requests_reject(
    State(state): State<AppState>,
    Path(id): Path<u64>,
    headers: HeaderMap,
    Form(form): Form<RequestRejectForm>,
) -> Response {
    let t = detect_lang(&headers).strings();
    let auth = match require_auth(&state, &headers).await {
        Ok(u) => u,
        Err(resp) => return resp,
    };
    if let Err(resp) = check_permission(auth.role.can_operate(), t) {
        return resp;
    }
    if let Err(resp) = check_csrf(&auth.session.csrf_token, &form._csrf) {
        return resp;
    }
    match state
        .table_requests
        .reject(
            id,
            &auth.session.username,
            auth.role,
            form.review_note.as_deref(),
        )
        .await
    {
        Ok(_) => Redirect::to(&format!("/requests/{id}")).into_response(),
        Err(Error::NotFound) => (StatusCode::NOT_FOUND, "not found").into_response(),
        Err(e) => {
            let Some(existing) = state.table_requests.get(id).await.ok().flatten() else {
                return (StatusCode::NOT_FOUND, "not found").into_response();
            };
            render_request_detail_page(
                &state,
                &auth,
                t,
                &existing,
                StatusCode::BAD_REQUEST,
                Some(e.to_string()),
                None,
                None,
            )
            .await
        }
    }
}

async fn requests_preflight(
    State(state): State<AppState>,
    Path(id): Path<u64>,
    headers: HeaderMap,
    Form(form): Form<RequestActionCsrfForm>,
) -> Response {
    let t = detect_lang(&headers).strings();
    let auth = match require_auth(&state, &headers).await {
        Ok(u) => u,
        Err(resp) => return resp,
    };
    if let Err(resp) = check_permission(auth.role.can_operate(), t) {
        return resp;
    }
    if let Err(resp) = check_csrf(&auth.session.csrf_token, &form._csrf) {
        return resp;
    }
    let req = match state.table_requests.get(id).await {
        Ok(Some(r)) => r,
        Ok(None) => return (StatusCode::NOT_FOUND, "not found").into_response(),
        Err(e) => return (StatusCode::INTERNAL_SERVER_ERROR, e.to_string()).into_response(),
    };
    match state
        .table_requests
        .run_preflight(id, &auth.session.username, auth.role)
        .await
    {
        Ok(pf) => {
            render_request_detail_page(&state, &auth, t, &req, StatusCode::OK, None, None, Some(pf))
                .await
        }
        Err(Error::Busy) => {
            render_request_detail_page(
                &state,
                &auth,
                t,
                &req,
                StatusCode::TOO_MANY_REQUESTS,
                Some("preflight rate limit exceeded; retry shortly".into()),
                None,
                None,
            )
            .await
        }
        Err(e) => {
            render_request_detail_page(
                &state,
                &auth,
                t,
                &req,
                StatusCode::BAD_REQUEST,
                Some(e.to_string()),
                None,
                None,
            )
            .await
        }
    }
}

async fn requests_convert(
    State(state): State<AppState>,
    Path(id): Path<u64>,
    headers: HeaderMap,
    Form(form): Form<RequestConvertForm>,
) -> Response {
    let t = detect_lang(&headers).strings();
    let auth = match require_auth(&state, &headers).await {
        Ok(u) => u,
        Err(resp) => return resp,
    };
    if let Err(resp) = check_permission(auth.role.can_operate(), t) {
        return resp;
    }
    if let Err(resp) = check_csrf(&auth.session.csrf_token, &form._csrf) {
        return resp;
    }
    let existing = match state
        .table_requests
        .begin_convert(
            id,
            &auth.session.username,
            auth.role,
            form.review_note.as_deref(),
        )
        .await
    {
        Ok(r) => r,
        Err(Error::NotFound) => return (StatusCode::NOT_FOUND, "not found").into_response(),
        Err(e) => {
            let Some(cur) = state.table_requests.get(id).await.ok().flatten() else {
                return (StatusCode::NOT_FOUND, "not found").into_response();
            };
            return render_request_detail_page(
                &state,
                &auth,
                t,
                &cur,
                StatusCode::BAD_REQUEST,
                Some(e.to_string()),
                None,
                None,
            )
            .await;
        }
    };

    let global_profile = match state.config_repo.get_global_meta_profile().await {
        Ok(v) => v.item,
        Err(e) => {
            state
                .table_requests
                .abort_convert(id, &auth.session.username)
                .await;
            return render_request_detail_page(
                &state,
                &auth,
                t,
                &existing,
                StatusCode::INTERNAL_SERVER_ERROR,
                Some(e.to_string()),
                None,
                None,
            )
            .await;
        }
    };
    let per_table_overrides =
        match parse_overrides_text(form.meta_overrides.as_deref().unwrap_or(""), None) {
            Ok(v) => v,
            Err(e) => {
                state
                    .table_requests
                    .abort_convert(id, &auth.session.username)
                    .await;
                return render_request_detail_page(
                    &state,
                    &auth,
                    t,
                    &existing,
                    StatusCode::BAD_REQUEST,
                    Some(e.to_string()),
                    None,
                    None,
                )
                .await;
            }
        };
    let effective_meta = match global_profile.overlay(&per_table_overrides) {
        Ok(v) => v,
        Err(e) => {
            state
                .table_requests
                .abort_convert(id, &auth.session.username)
                .await;
            return render_request_detail_page(
                &state,
                &auth,
                t,
                &existing,
                StatusCode::BAD_REQUEST,
                Some(e.to_string()),
                None,
                None,
            )
            .await;
        }
    };
    let max_wait_ms = match parse_opt_u64("max_wait_ms", form.max_wait_ms) {
        Ok(v) => v,
        Err(e) => {
            state
                .table_requests
                .abort_convert(id, &auth.session.username)
                .await;
            return render_request_detail_page(
                &state,
                &auth,
                t,
                &existing,
                StatusCode::BAD_REQUEST,
                Some(e.to_string()),
                None,
                None,
            )
            .await;
        }
    };
    let tuning = match form.tuning.into_tuning() {
        Ok(v) => v,
        Err(e) => {
            state
                .table_requests
                .abort_convert(id, &auth.session.username)
                .await;
            return render_request_detail_page(
                &state,
                &auth,
                t,
                &existing,
                StatusCode::BAD_REQUEST,
                Some(e.to_string()),
                None,
                None,
            )
            .await;
        }
    };

    let cfg = SyncTableConfig {
        name: form.name.trim().to_string(),
        source: form.source.trim().to_string(),
        mode: form.mode.trim().to_string(),
        src_table: form.src_table.trim().to_string(),
        cdc_table: opt_non_empty(form.cdc_table),
        uk_cols: parse_uk_cols(&form.uk_cols),
        seq_column: opt_non_empty(form.seq_column),
        group_commit: form.group_commit.trim().to_string(),
        two_phase_commit: parse_checkbox(&form.two_phase_commit),
        paused: false,
        source_columns: parse_uk_cols(form.source_columns.as_deref().unwrap_or("")),
        meta_columns: effective_meta,
        meta_columns_version: 1,
        max_wait_ms,
        tuning,
        cdc_capture: Default::default(),
        accept_dst_fallback_risk: false,
        accept_tied_order_risk: false,
        accept_late_commit_risk: false,
        layout: Default::default(),
        number_overrides: Default::default(),
        key_reconcile: Default::default(),
    };

    match state.config_repo.put_table(cfg, None).await {
        Ok(saved) => {
            let mark_res = state
                .table_requests
                .mark_created(
                    id,
                    &auth.session.username,
                    auth.role,
                    &saved.item.name,
                    form.review_note.as_deref(),
                )
                .await;
            crate::api::ensure_log_retention(&state.config_repo, &saved.item).await;
            let rev = MetaColumnNamesRevision {
                table: saved.item.name.clone(),
                version: saved.item.meta_columns_version,
                names: saved.item.meta_columns.clone(),
                changed_by: auth.session.username.clone(),
                changed_at_ms: Utc::now().timestamp_millis(),
                reason: Some(format!(
                    "initial table binding (converted from request #{id})"
                )),
            };
            let _ = state.meta_revisions.append(&rev).await;
            let bootstrap_status = if let Some(ref bootstrapper) = state.bootstrapper {
                let source_cfg = state
                    .config_repo
                    .get_source(&saved.item.source)
                    .await
                    .ok()
                    .flatten()
                    .map(|v| v.item);
                let status = match bootstrapper
                    .bootstrap(&saved.item, source_cfg.as_ref())
                    .await
                {
                    Ok(st) => st,
                    Err(e) => TableBootstrapStatus::from_error(e.to_string(), Utc::now()),
                };
                let _ = state
                    .config_repo
                    .put_table_bootstrap(&saved.item.name, &status)
                    .await;
                Some(status)
            } else {
                None
            };
            let mut after_val = serde_json::to_value(&saved.item).unwrap_or(Value::Null);
            if let (Some(obj), Some(bs)) = (after_val.as_object_mut(), bootstrap_status) {
                obj.insert(
                    "bootstrap".to_string(),
                    serde_json::to_value(&bs).unwrap_or(Value::Null),
                );
            }
            record_audit(
                &state,
                AuditParams {
                    actor: &auth.session.username,
                    role: auth.role,
                    action: "table.create",
                    target: &saved.item.name,
                    before: None,
                    after: Some(after_val),
                    result: "ok",
                },
            )
            .await;

            match mark_res {
                Ok(_) => Redirect::to(&format!("/requests/{id}")).into_response(),
                Err(e) => {
                    tracing::error!(request_id = id, table = %saved.item.name, error = %e, "table created but failed to mark request created");
                    let latest = state
                        .table_requests
                        .get(id)
                        .await
                        .ok()
                        .flatten()
                        .unwrap_or(existing);
                    render_request_detail_page(
                        &state,
                        &auth,
                        t,
                        &latest,
                        StatusCode::INTERNAL_SERVER_ERROR,
                        Some(format!(
                            "table '{}' created, but request status update failed: {e}",
                            saved.item.name
                        )),
                        None,
                        None,
                    )
                    .await
                }
            }
        }
        Err(e) => {
            state
                .table_requests
                .abort_convert(id, &auth.session.username)
                .await;
            render_request_detail_page(
                &state,
                &auth,
                t,
                &existing,
                StatusCode::BAD_REQUEST,
                Some(e.to_string()),
                None,
                None,
            )
            .await
        }
    }
}

#[cfg(test)]
mod tuning_form_tests {
    use super::*;

    #[test]
    fn tuning_form_parses_validates_and_empty_means_default() {
        assert!(TuningForm::default().into_tuning().unwrap().is_default());
        let t = TuningForm {
            poll_interval_ms: Some("1500".into()),
            chunk_method: Some(" index_ffs ".into()),
            chunk_column: Some("LOT_ID".into()),
            max_rows: Some(String::new()),
            ..Default::default()
        }
        .into_tuning()
        .unwrap();
        assert_eq!(t.poll_interval_ms, Some(1500));
        assert_eq!(t.chunk_method, Some(dse_core::ChunkMethodSetting::IndexFfs));
        assert_eq!(t.max_rows, None);
        for bad in [
            TuningForm {
                max_rows: Some("5".into()),
                ..Default::default()
            },
            TuningForm {
                max_rows: Some("abc".into()),
                ..Default::default()
            },
            TuningForm {
                chunk_method: Some("nope".into()),
                ..Default::default()
            },
        ] {
            assert!(bad.into_tuning().is_err());
        }
    }
}
