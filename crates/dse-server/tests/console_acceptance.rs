//! Per-page console acceptance without a browser.
//!
//! [`ROUTES`] lists every console route (taken from `build_router` in src/web.rs; the first
//! test fails when a route is added there without a row here). For each actor (viewer,
//! operator, approver, admin, and an operator who signed in through OIDC) the tests visit
//! every page and submit every form, checking:
//! * status codes against the RBAC rule of the row;
//! * every form on every page carries the session's CSRF token, and every form handler
//!   refuses a missing or wrong one;
//! * no page leaks secrets, token plaintext after creation, webhook URLs to roles that cannot
//!   edit channels, or other users' tokens;
//! * every response has the security headers;
//! * pages render in both zh-TW and en (no untranslated text in en).
mod common;
mod oidc_mock;

use axum::body::Body;
use axum::http::{Request, Response, StatusCode, header};
use common::{TestEnv, body_text, extract_set_cookie, form_encode};
use dse_server::DangerousAction;
use dse_server::{NotificationChannelConfig, Role, ScheduleConfig, SourceConfig, SyncTableConfig};
use serde_json::json;
use std::collections::BTreeSet;
use tower::ServiceExt;

// ---------------------------------------------------------------------------
// The route table
// ---------------------------------------------------------------------------

/// Who may use a route.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Perm {
    /// No session needed.
    Public,
    /// Any signed-in role.
    Any,
    /// Operator and admin.
    Operate,
    /// Approver and admin.
    Approve,
    /// Approver and admin (audit log).
    Audit,
    /// Admin only.
    Admin,
}

impl Perm {
    fn allows(self, role: Role) -> bool {
        match self {
            Perm::Public | Perm::Any => true,
            Perm::Operate => role.can_operate(),
            Perm::Approve => role.can_approve(),
            Perm::Audit => role.can_view_audit(),
            Perm::Admin => role.can_admin(),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Kind {
    /// Console page (GET, HTML).
    Page,
    /// Console form handler (POST, CSRF protected).
    Form,
    /// Covered by dedicated checks (login, logout, OIDC, static, metrics, language).
    Special,
}

struct RouteCase {
    method: &'static str,
    /// Route template exactly as in `build_router`.
    template: &'static str,
    /// Concrete path; `$NAME` placeholders are resolved at request time.
    path: &'static str,
    perm: Perm,
    kind: Kind,
    /// Form fields (besides `_csrf`); `$NAME` placeholders are resolved at request time.
    fields: &'static [(&'static str, &'static str)],
}

const fn page(template: &'static str, path: &'static str, perm: Perm) -> RouteCase {
    RouteCase {
        method: "GET",
        template,
        path,
        perm,
        kind: Kind::Page,
        fields: &[],
    }
}

const fn form(
    template: &'static str,
    path: &'static str,
    perm: Perm,
    fields: &'static [(&'static str, &'static str)],
) -> RouteCase {
    RouteCase {
        method: "POST",
        template,
        path,
        perm,
        kind: Kind::Form,
        fields,
    }
}

const fn special(
    method: &'static str,
    template: &'static str,
    path: &'static str,
    perm: Perm,
) -> RouteCase {
    RouteCase {
        method,
        template,
        path,
        perm,
        kind: Kind::Special,
        fields: &[],
    }
}

const TABLE_FIELDS: &[(&str, &str)] = &[
    ("expected_version", "$V_TABLE"),
    ("source", "ora_mfga"),
    ("mode", "cdc"),
    ("src_table", "MFGA.LOT_HIST"),
    ("cdc_table", "MFGA.LOT_HIST_CDC"),
    ("uk_cols", "LOT_ID,SEQ_NO"),
    ("group_commit", "off"),
];
const SOURCE_FIELDS: &[(&str, &str)] = &[
    ("expected_version", "$V_SOURCE"),
    ("kind", "oracle"),
    ("source_group", "mfg"),
    ("dsn", "127.0.0.1:11521/FREEPDB1"),
    ("username", "DSE_READER"),
    ("secret_ref", "oracle/mfga"),
    ("timezone", "Asia/Taipei"),
];
const SCHEDULE_FIELDS: &[(&str, &str)] = &[
    ("expected_version", "$V_SCHED"),
    ("sync_table", "lot_hist"),
    ("job_kind", "reconcile"),
    ("cron", "0 3 * * *"),
    ("timezone", "Asia/Taipei"),
    ("misfire_policy", "run_once"),
    ("overlap_policy", "skip"),
];
const APPROVAL_FIELDS: &[(&str, &str)] = &[
    ("action", "purge"),
    ("target_table", "lot_hist"),
    ("params", r#"{"target":"log","retention_days":7}"#),
    ("reason", "acceptance"),
    ("incident_id", "INC-ACC-1"),
];

/// Every console route. Keep in the order of `build_router`.
const ROUTES: &[RouteCase] = &[
    special("GET", "/healthz", "/healthz", Perm::Public),
    special("GET", "/metrics", "/metrics", Perm::Public),
    special("GET", "/static/{file}", "/static/app.css", Perm::Public),
    special("GET", "/lang/{lang}", "/lang/en", Perm::Public),
    special("GET", "/login", "/login", Perm::Public),
    special("POST", "/login", "/login", Perm::Public),
    special("POST", "/logout", "/logout", Perm::Any),
    special("GET", "/auth/oidc/login", "/auth/oidc/login", Perm::Public),
    special(
        "GET",
        "/auth/oidc/callback",
        "/auth/oidc/callback",
        Perm::Public,
    ),
    page("/", "/", Perm::Any),
    page("/tables", "/tables", Perm::Any),
    form(
        "/tables",
        "/tables",
        Perm::Operate,
        &[
            ("name", "acc_table"),
            ("source", "ora_mfga"),
            ("mode", "cdc"),
            ("src_table", "MFGA.ACC_T"),
            ("cdc_table", "MFGA.ACC_T_CDC"),
            ("uk_cols", "ID"),
            ("group_commit", "off"),
        ],
    ),
    form(
        "/tables/{name}/edit",
        "/tables/lot_hist/edit",
        Perm::Operate,
        TABLE_FIELDS,
    ),
    form(
        "/tables/{name}/pause",
        "/tables/lot_hist/pause",
        Perm::Operate,
        &[("expected_version", "$V_TABLE")],
    ),
    form(
        "/tables/{name}/resume",
        "/tables/lot_hist/resume",
        Perm::Operate,
        &[("expected_version", "$V_TABLE")],
    ),
    form(
        "/tables/{name}/checkpoint/adjust",
        "/tables/lot_hist/checkpoint/adjust",
        Perm::Operate,
        &[("high_watermark", "50"), ("reason", "acceptance")],
    ),
    page("/tables/{name}/meta", "/tables/lot_hist/meta", Perm::Any),
    form(
        "/tables/{name}/meta/preview",
        "/tables/lot_hist/meta/preview",
        Perm::Operate,
        &[("overrides", "op=dse_op_acc"), ("reason", "acceptance")],
    ),
    form(
        "/tables/{name}/meta/rename",
        "/tables/lot_hist/meta/rename",
        Perm::Operate,
        &[("overrides", "op=dse_op_acc"), ("reason", "acceptance")],
    ),
    page("/meta", "/meta", Perm::Any),
    form(
        "/meta/profile",
        "/meta/profile",
        Perm::Operate,
        &[("expected_version", "$V_PROFILE"), ("overrides", "")],
    ),
    page("/sources", "/sources", Perm::Any),
    form(
        "/sources",
        "/sources",
        Perm::Operate,
        &[
            ("name", "ora_acc"),
            ("kind", "oracle"),
            ("dsn", "127.0.0.1:11521/FREEPDB1"),
            ("username", "DSE_READER"),
            ("secret_ref", "oracle/acc"),
            ("timezone", "Asia/Taipei"),
        ],
    ),
    form(
        "/sources/{name}/edit",
        "/sources/ora_mfga/edit",
        Perm::Operate,
        SOURCE_FIELDS,
    ),
    page("/schedules", "/schedules", Perm::Any),
    form(
        "/schedules",
        "/schedules",
        Perm::Operate,
        &[
            ("name", "acc_sched"),
            ("sync_table", "lot_hist"),
            ("job_kind", "reconcile"),
            ("cron", "0 4 * * *"),
            ("timezone", "Asia/Taipei"),
            ("misfire_policy", "run_once"),
            ("overlap_policy", "skip"),
        ],
    ),
    form(
        "/schedules/{name}/edit",
        "/schedules/nightly_reconcile/edit",
        Perm::Operate,
        SCHEDULE_FIELDS,
    ),
    form(
        "/schedules/{name}/toggle",
        "/schedules/nightly_reconcile/toggle",
        Perm::Operate,
        &[("expected_version", "$V_SCHED")],
    ),
    form(
        "/schedules/{name}/run",
        "/schedules/nightly_reconcile/run",
        Perm::Operate,
        &[],
    ),
    page("/dq", "/dq", Perm::Any),
    page("/jobs", "/jobs", Perm::Any),
    form("/jobs/{id}/rerun", "/jobs/90001/rerun", Perm::Operate, &[]),
    form(
        "/jobs/{id}/cancel",
        "/jobs/90002/cancel",
        Perm::Operate,
        &[],
    ),
    page("/cluster", "/cluster", Perm::Any),
    page("/approvals", "/approvals", Perm::Any),
    form(
        "/approvals/preview",
        "/approvals/preview",
        Perm::Operate,
        APPROVAL_FIELDS,
    ),
    form(
        "/approvals/request",
        "/approvals/request",
        Perm::Operate,
        APPROVAL_FIELDS,
    ),
    form(
        "/approvals/{id}/approve",
        "/approvals/$REQ_APPROVE/approve",
        Perm::Approve,
        &[("note", "ok")],
    ),
    form(
        "/approvals/{id}/reject",
        "/approvals/$REQ_REJECT/reject",
        Perm::Approve,
        &[("note", "no")],
    ),
    form(
        "/approvals/emergency",
        "/approvals/emergency",
        Perm::Admin,
        APPROVAL_FIELDS,
    ),
    page("/audit", "/audit", Perm::Audit),
    page("/users", "/users", Perm::Admin),
    form(
        "/users",
        "/users",
        Perm::Admin,
        &[
            ("username", "acc_user"),
            ("password", "AccPass1234!"),
            ("role", "viewer"),
        ],
    ),
    form(
        "/users/{username}/role",
        "/users/victim1/role",
        Perm::Admin,
        &[("expected_version", "$V_VICTIM"), ("role", "operator")],
    ),
    form(
        "/users/{username}/toggle",
        "/users/victim1/toggle",
        Perm::Admin,
        &[("expected_version", "$V_VICTIM"), ("enabled", "false")],
    ),
    // Self-service: every role mints its own token (minting for others is admin-only and
    // checked in security_review.rs).
    page("/tokens", "/tokens", Perm::Any),
    form(
        "/tokens",
        "/tokens",
        Perm::Any,
        &[
            ("name", "acc-tok"),
            ("role", "viewer"),
            ("expires_in_days", "7"),
        ],
    ),
    // Revoking another user's token is admin-only (own tokens: security_review.rs).
    form(
        "/tokens/{id}/revoke",
        "/tokens/$VICTIM_TOKEN_ID/revoke",
        Perm::Admin,
        &[],
    ),
    page("/notifications", "/notifications", Perm::Any),
    form(
        "/notifications",
        "/notifications",
        Perm::Admin,
        &[
            ("name", "acc_hook"),
            ("kind", "webhook"),
            ("min_severity", "info"),
            ("webhook_url", "http://127.0.0.1:9/acc"),
            ("rate_limit_per_min", "30"),
            ("dedup_window_secs", "300"),
        ],
    ),
    form(
        "/notifications/{name}/edit",
        "/notifications/ops_hook/edit",
        Perm::Admin,
        &[
            ("expected_version", "$V_NOTIF"),
            ("name", "ops_hook"),
            ("kind", "webhook"),
            ("min_severity", "warning"),
            ("webhook_url", WEBHOOK_URL),
            ("rate_limit_per_min", "30"),
            ("dedup_window_secs", "300"),
        ],
    ),
    form(
        "/notifications/{name}/toggle",
        "/notifications/ops_hook/toggle",
        Perm::Admin,
        &[("expected_version", "$V_NOTIF")],
    ),
    form(
        "/notifications/{name}/test",
        "/notifications/ops_hook/test",
        Perm::Admin,
        &[],
    ),
    // Self-service table sync requests (own withdraw + mocked preflight tested in table_requests.rs)
    page("/requests", "/requests", Perm::Any),
    page("/requests/new", "/requests/new", Perm::Any),
    page("/requests/{id}", "/requests/$TBL_REQ_REJECT", Perm::Operate),
    form(
        "/requests",
        "/requests",
        Perm::Any,
        &[
            ("source", "ora_mfga"),
            ("oracle_owner", "MFGA"),
            ("oracle_table", "ACC_REQ_TBL"),
            ("desired_mode", "cdc"),
            ("desired_freshness", "< 5 min"),
            ("business_reason", "acceptance test request"),
            ("contact", "acc@example.local"),
        ],
    ),
    special(
        "POST",
        "/requests/{id}/withdraw",
        "/requests/$TBL_REQ_REJECT/withdraw",
        Perm::Any,
    ),
    special(
        "POST",
        "/requests/{id}/preflight",
        "/requests/$TBL_REQ_REJECT/preflight",
        Perm::Operate,
    ),
    form(
        "/requests/{id}/reject",
        "/requests/$TBL_REQ_REJECT/reject",
        Perm::Operate,
        &[("review_note", "acceptance reject")],
    ),
    form(
        "/requests/{id}/convert",
        "/requests/$TBL_REQ_CONVERT/convert",
        Perm::Operate,
        &[
            ("name", "mfga_acc_conv"),
            ("source", "ora_mfga"),
            ("mode", "batch_full"),
            ("src_table", "MFGA.ACC_CONV"),
            ("uk_cols", "ID"),
            ("group_commit", "off"),
            ("review_note", "acceptance convert"),
        ],
    ),
];

// ---------------------------------------------------------------------------
// Fixtures
// ---------------------------------------------------------------------------

/// Webhook URL with a secret path; port 9 refuses connections, so test alerts fail fast.
const WEBHOOK_URL: &str = "http://127.0.0.1:9/services/T0/SECRETPATH";
const PASSWORD: &str = "Pass1234!";

struct Fixture {
    req_approve: u64,
    req_reject: u64,
    victim_token_id: u64,
    victim_token_plaintext: String,
    tbl_req_reject: u64,
    tbl_req_convert: u64,
}

async fn seed(env: &TestEnv) -> Fixture {
    let repo = &env.state.config_repo;
    repo.put_source(
        SourceConfig {
            name: "ora_mfga".into(),
            kind: "oracle".into(),
            source_group: Some("mfg".into()),
            dsn: "127.0.0.1:11521/FREEPDB1".into(),
            username: "DSE_READER".into(),
            secret_ref: "oracle/mfga".into(),
            timezone: "Asia/Taipei".into(),
            change_probe: true,
            enabled: true,
            default_owner: None,
            hole_suspect_after_secs: None,
        },
        None,
    )
    .await
    .unwrap();
    repo.put_table(
        SyncTableConfig {
            name: "lot_hist".into(),
            source: "ora_mfga".into(),
            mode: "cdc".into(),
            src_table: "MFGA.LOT_HIST".into(),
            cdc_table: Some("MFGA.LOT_HIST_CDC".into()),
            uk_cols: vec!["LOT_ID".into(), "SEQ_NO".into()],
            seq_column: None,
            group_commit: "off".into(),
            two_phase_commit: false,
            paused: false,
            source_columns: vec!["QTY".into(), "STATUS".into()],
            meta_columns: dse_core::meta_columns::MetaColumnNames::defaults(),
            meta_columns_version: 1,
            max_wait_ms: None,
            tuning: Default::default(),
            cdc_capture: Default::default(),
            accept_dst_fallback_risk: false,
            accept_tied_order_risk: false,
            accept_late_commit_risk: false,
            layout: Default::default(),
            number_overrides: Default::default(),
            key_reconcile: Default::default(),
        },
        None,
    )
    .await
    .unwrap();
    repo.put_schedule(
        ScheduleConfig {
            name: "nightly_reconcile".into(),
            sync_table: Some("lot_hist".into()),
            job_kind: "reconcile".into(),
            cron: "0 2 * * *".into(),
            timezone: "Asia/Taipei".into(),
            misfire_policy: "run_once".into(),
            overlap_policy: "skip".into(),
            paused: false,
            params: None,
        },
        None,
    )
    .await
    .unwrap();
    for (name, role) in [("oper2", Role::Operator), ("victim1", Role::Viewer)] {
        env.state
            .users
            .create_user(name, PASSWORD, role)
            .await
            .unwrap();
    }
    let mut ids = Vec::new();
    for _ in 0..2 {
        ids.push(
            env.state
                .approvals
                .request(
                    "oper2",
                    Role::Operator,
                    DangerousAction::Purge,
                    "lot_hist",
                    json!({"target": "log", "retention_days": 7}),
                    "seeded",
                )
                .await
                .unwrap()
                .id,
        );
    }
    // Register the dead-port webhook channel after seeding approvals so fixture setup
    // does not pay GuardedNotifier retry backoffs against 127.0.0.1:9.
    repo.put_notification_channel(
        NotificationChannelConfig {
            name: "ops_hook".into(),
            kind: "webhook".into(),
            enabled: true,
            min_severity: "info".into(),
            webhook_url: Some(WEBHOOK_URL.into()),
            webhook_secret_ref: Some("env:DSE_WEBHOOK_SECRET".into()),
            smtp_host: None,
            smtp_port: None,
            smtp_username: None,
            smtp_password_secret_ref: None,
            smtp_from: None,
            smtp_to: vec![],
            smtp_tls: "starttls".into(),
            rate_limit_per_min: 30,
            dedup_window_secs: 300,
        },
        None,
    )
    .await
    .unwrap();
    let tok = env
        .state
        .tokens
        .create(
            "admin1",
            Role::Admin,
            "victim1",
            "victim-token",
            Role::Viewer,
            Some(7),
        )
        .await
        .unwrap();
    // Seed one Failed work item for `/jobs/{id}/rerun` acceptance coverage.
    env.state
        .work_queue
        .enqueue(dse_core::Split {
            id: 90_001,
            job_id: 90_001,
            table: "lot_hist".into(),
            partition: None,
            payload: dse_core::SplitPayload::Holes(vec![1]),
            estimated_rows: Some(1),
        })
        .await
        .unwrap();
    let leased = env
        .state
        .work_queue
        .lease("seed-worker", 1, std::time::Duration::from_secs(30))
        .await
        .unwrap();
    env.state
        .work_queue
        .fail_with_reason(&leased[0].lease, false, Some("seeded failure"))
        .await
        .unwrap();
    let tbl_req_reject = env
        .state
        .table_requests
        .submit(
            "victim1",
            Role::Viewer,
            dse_server::NewTableRequest {
                source: "ora_mfga".into(),
                oracle_owner: "MFGA".into(),
                oracle_table: "ACC_REJ".into(),
                desired_mode: "cdc".into(),
                desired_freshness: "< 5 min".into(),
                target_doris_db: Some("ods_mfg".into()),
                business_reason: "seeded reject request".into(),
                contact: "victim1@example.local".into(),
            },
        )
        .await
        .unwrap()
        .id;
    let tbl_req_convert = env
        .state
        .table_requests
        .submit(
            "victim1",
            Role::Viewer,
            dse_server::NewTableRequest {
                source: "ora_mfga".into(),
                oracle_owner: "MFGA".into(),
                oracle_table: "ACC_CONV".into(),
                desired_mode: "full".into(),
                desired_freshness: "daily".into(),
                target_doris_db: Some("ods_mfg".into()),
                business_reason: "seeded convert request".into(),
                contact: "victim1@example.local".into(),
            },
        )
        .await
        .unwrap()
        .id;
    // And one queued Full job for `/jobs/{id}/cancel` (cancel is idempotent across actors).
    env.state
        .work_queue
        .enqueue(
            dse_jobs::JobSpec::new("lot_hist", dse_jobs::JobAction::Full(Default::default()))
                .into_split(90_002, 90_002)
                .unwrap(),
        )
        .await
        .unwrap();
    Fixture {
        req_approve: ids[0],
        req_reject: ids[1],
        victim_token_id: tok.token.id,
        victim_token_plaintext: tok.plaintext,
        tbl_req_reject,
        tbl_req_convert,
    }
}

async fn resolve(env: &TestEnv, fx: &Fixture, raw: &str) -> String {
    if !raw.contains('$') {
        return raw.to_string();
    }
    let repo = &env.state.config_repo;
    let mut out = raw.to_string();
    let pairs: Vec<(&str, String)> = vec![
        ("$REQ_APPROVE", fx.req_approve.to_string()),
        ("$REQ_REJECT", fx.req_reject.to_string()),
        ("$VICTIM_TOKEN_ID", fx.victim_token_id.to_string()),
        ("$TBL_REQ_REJECT", fx.tbl_req_reject.to_string()),
        ("$TBL_REQ_CONVERT", fx.tbl_req_convert.to_string()),
    ];
    for (k, v) in pairs {
        out = out.replace(k, &v);
    }
    if out.contains("$V_TABLE") {
        let v = repo.get_table("lot_hist").await.unwrap().unwrap().version;
        out = out.replace("$V_TABLE", &v.to_string());
    }
    if out.contains("$V_SOURCE") {
        let v = repo.get_source("ora_mfga").await.unwrap().unwrap().version;
        out = out.replace("$V_SOURCE", &v.to_string());
    }
    if out.contains("$V_SCHED") {
        let v = repo
            .get_schedule("nightly_reconcile")
            .await
            .unwrap()
            .unwrap()
            .version;
        out = out.replace("$V_SCHED", &v.to_string());
    }
    if out.contains("$V_NOTIF") {
        let v = repo
            .get_notification_channel("ops_hook")
            .await
            .unwrap()
            .unwrap()
            .version;
        out = out.replace("$V_NOTIF", &v.to_string());
    }
    if out.contains("$V_PROFILE") {
        let v = repo.get_global_meta_profile().await.unwrap().version;
        out = out.replace("$V_PROFILE", &v.to_string());
    }
    if out.contains("$V_VICTIM") {
        let v = env.state.users.get("victim1").await.unwrap().unwrap().1;
        out = out.replace("$V_VICTIM", &v.to_string());
    }
    assert!(!out.contains('$'), "unresolved placeholder in {raw}");
    out
}

// ---------------------------------------------------------------------------
// Actors
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, Copy)]
enum Actor {
    Viewer,
    Operator,
    Approver,
    Admin,
    /// Operator who signed in through OIDC (mock provider).
    OidcOperator,
}

const ACTORS: [Actor; 5] = [
    Actor::Viewer,
    Actor::Operator,
    Actor::Approver,
    Actor::Admin,
    Actor::OidcOperator,
];

impl Actor {
    fn role(self) -> Role {
        match self {
            Actor::Viewer => Role::Viewer,
            Actor::Operator | Actor::OidcOperator => Role::Operator,
            Actor::Approver => Role::Approver,
            Actor::Admin => Role::Admin,
        }
    }
}

struct Session {
    env: TestEnv,
    fx: Fixture,
    /// `dse_session=...`
    cookie: String,
    csrf: String,
    username: String,
    _mock: Option<oidc_mock::Mock>,
}

async fn session_for(actor: Actor) -> Session {
    let (env, mock) = match actor {
        Actor::OidcOperator => {
            let key = oidc_mock::Signer::es256("k1");
            let mock = oidc_mock::Mock::start(&[&key]).await;
            let env = oidc_mock::env_with(mock.config()).await;
            let resp = oidc_mock::sign_in(&env, &mock, &key, "sub-acc", &["/dse-operators"]).await;
            assert_eq!(resp.status(), StatusCode::SEE_OTHER, "OIDC sign-in");
            (env, Some((mock, oidc_mock::session_cookie(&resp).unwrap())))
        }
        _ => (TestEnv::new().await, None),
    };
    let fx = seed(&env).await;
    let (cookie, mock) = match mock {
        Some((mock, cookie)) => (cookie, Some(mock)),
        None => {
            let user = match actor {
                Actor::Viewer => "viewer1",
                Actor::Operator => "oper1",
                Actor::Approver => "appr1",
                _ => "admin1",
            };
            (env.login_as(user, PASSWORD).await.0, None)
        }
    };
    let signed = cookie.strip_prefix("dse_session=").unwrap();
    let sess = env.state.sessions.lookup(signed).await.unwrap();
    Session {
        env,
        fx,
        cookie,
        csrf: sess.csrf_token,
        username: sess.username,
        _mock: mock,
    }
}

impl Session {
    async fn send(
        &self,
        method: &str,
        path: &str,
        body: Option<String>,
        lang: &str,
    ) -> Response<Body> {
        let mut req = Request::builder()
            .method(method)
            .uri(path)
            .header(header::COOKIE, format!("{}; dse_lang={lang}", self.cookie));
        if body.is_some() {
            req = req.header(header::CONTENT_TYPE, "application/x-www-form-urlencoded");
        }
        let req = req.body(Body::from(body.unwrap_or_default())).unwrap();
        self.env.app.clone().oneshot(req).await.unwrap()
    }

    async fn form_body(&self, case: &RouteCase, csrf: Option<&str>) -> String {
        let mut pairs = Vec::new();
        if let Some(c) = csrf {
            pairs.push(("_csrf".to_string(), c.to_string()));
        }
        for (k, v) in case.fields {
            pairs.push((k.to_string(), resolve(&self.env, &self.fx, v).await));
        }
        let refs: Vec<(&str, &str)> = pairs
            .iter()
            .map(|(k, v)| (k.as_str(), v.as_str()))
            .collect();
        form_encode(&refs)
    }
}

// ---------------------------------------------------------------------------
// Checks
// ---------------------------------------------------------------------------

fn assert_security_headers(resp: &Response<Body>, what: &str) {
    let h = resp.headers();
    for (name, want) in [
        ("x-content-type-options", Some("nosniff")),
        ("x-frame-options", Some("DENY")),
        ("referrer-policy", Some("same-origin")),
        ("content-security-policy", None),
    ] {
        let got = h.get(name).and_then(|v| v.to_str().ok());
        assert!(got.is_some(), "{what}: missing {name}");
        if let Some(w) = want {
            assert_eq!(got, Some(w), "{what}: {name}");
        }
    }
    if !what.contains("/static/") {
        assert_eq!(
            h.get(header::CACHE_CONTROL).and_then(|v| v.to_str().ok()),
            Some("no-store"),
            "{what}: cache-control"
        );
    }
}

/// `(action, csrf value or None)` for every POST form in the page.
fn forms(html: &str) -> Vec<(String, Option<String>)> {
    let mut out = Vec::new();
    let mut rest = html;
    while let Some(start) = rest.find("<form") {
        let after = &rest[start..];
        let end = after.find("</form>").unwrap_or(after.len());
        let block = &after[..end];
        let tag_end = block.find('>').unwrap_or(block.len());
        let tag = &block[..tag_end];
        if tag.to_ascii_lowercase().contains("method=\"post\"") {
            let action = attr(tag, "action").unwrap_or_default();
            let csrf = block.find("name=\"_csrf\"").map(|i| {
                let input_start = block[..i].rfind('<').unwrap_or(0);
                let input_end = i + block[i..].find('>').unwrap_or(0);
                attr(&block[input_start..input_end], "value").unwrap_or_default()
            });
            out.push((action, csrf));
        }
        rest = &after[end.max(5)..];
    }
    out
}

fn attr(tag: &str, name: &str) -> Option<String> {
    let needle = format!("{name}=\"");
    let i = tag.find(&needle)? + needle.len();
    let j = tag[i..].find('"')?;
    Some(tag[i..i + j].to_string())
}

/// Route template matching a concrete path (`{x}` matches one segment).
fn template_for(method: &str, path: &str) -> Option<&'static str> {
    let segs: Vec<&str> = path.split('?').next().unwrap().split('/').collect();
    ROUTES
        .iter()
        .filter(|r| r.method == method)
        .find(|r| {
            let t: Vec<&str> = r.template.split('/').collect();
            t.len() == segs.len()
                && t.iter().zip(&segs).all(|(a, b)| {
                    (a.starts_with('{') && a.ends_with('}') && !b.is_empty()) || a == b
                })
        })
        .map(|r| r.template)
}

/// First CJK character outside the language switcher (whose "中文" link is meant to stay).
fn has_cjk(s: &str) -> Option<char> {
    s.replace(">中文<", "><")
        .chars()
        .find(|c| ('\u{4e00}'..='\u{9fff}').contains(c))
}

/// Strings no page may ever contain.
fn forbidden_strings(s: &Session) -> Vec<String> {
    vec![
        PASSWORD.to_string(),
        "$argon2".into(),
        "test-signing-key".into(),
        dse_server::auth::NO_PASSWORD_HASH.into(),
        oidc_mock::CLIENT_SECRET.into(),
        s.fx.victim_token_plaintext.clone(),
    ]
}

fn check_page_content(s: &Session, role: Role, path: &str, html: &str) {
    for secret in forbidden_strings(s) {
        assert!(!html.contains(&secret), "{path}: leaks {secret:?}");
    }
    assert_eq!(
        html.contains("SECRETPATH"),
        role.can_admin() && path == "/notifications",
        "{path} as {role:?}: webhook URL visibility"
    );
    if path == "/tokens" && !role.can_admin() {
        assert!(
            !html.contains("victim-token"),
            "/tokens shows another user's token"
        );
    }
    if path == "/users" || path == "/audit" {
        // Only reachable by the roles allowed above; nothing more to check here.
    }
    for (action, csrf) in forms(html) {
        assert!(
            template_for("POST", &action).is_some(),
            "{path}: form action {action} has no POST row in ROUTES"
        );
        if action == "/login" {
            continue;
        }
        assert_eq!(
            csrf.as_deref(),
            Some(s.csrf.as_str()),
            "{path}: form {action} must carry the session CSRF token"
        );
    }
}

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

/// The table must list exactly the console routes registered in `build_router`.
#[test]
fn route_table_matches_build_router() {
    let src = include_str!("../src/web.rs");
    let start = src.find("pub fn build_router").unwrap();
    let body = &src[start
        ..start
            + src[start..]
                .find(".merge(crate::api::api_router())")
                .unwrap()];
    let mut registered = BTreeSet::new();
    let mut rest = body;
    while let Some(i) = rest.find(".route(") {
        let args = &rest[i + 7..];
        // The route call ends at the parenthesis that closes `.route(`.
        let mut depth = 1;
        let mut end = 0;
        for (j, c) in args.char_indices() {
            match c {
                '(' => depth += 1,
                ')' => {
                    depth -= 1;
                    if depth == 0 {
                        end = j;
                        break;
                    }
                }
                _ => {}
            }
        }
        let call = &args[..end];
        let (path_expr, handlers) = call.split_once(',').unwrap();
        let path_expr = path_expr.trim();
        let path = match path_expr {
            "crate::oidc::OIDC_LOGIN_PATH" => dse_server::oidc::OIDC_LOGIN_PATH.to_string(),
            "crate::oidc::OIDC_CALLBACK_PATH" => dse_server::oidc::OIDC_CALLBACK_PATH.to_string(),
            p => p.trim_matches('"').to_string(),
        };
        for (needle, method) in [("get(", "GET"), ("post(", "POST")] {
            if handlers.contains(needle) {
                registered.insert((method.to_string(), path.clone()));
            }
        }
        rest = &args[end..];
    }
    let table: BTreeSet<(String, String)> = ROUTES
        .iter()
        .map(|r| (r.method.to_string(), r.template.to_string()))
        .collect();
    assert_eq!(ROUTES.len(), table.len(), "duplicate rows in ROUTES");
    let missing: Vec<_> = registered.difference(&table).collect();
    let extra: Vec<_> = table.difference(&registered).collect();
    assert!(
        missing.is_empty(),
        "routes without a row in ROUTES: {missing:?}"
    );
    assert!(
        extra.is_empty(),
        "rows in ROUTES with no such route: {extra:?}"
    );
    for r in ROUTES {
        assert_eq!(
            template_for(r.method, r.path),
            Some(r.template),
            "{} path",
            r.template
        );
    }
}

#[tokio::test]
async fn anonymous_requests_are_sent_to_login() {
    let env = TestEnv::new().await;
    for r in ROUTES.iter().filter(|r| r.perm != Perm::Public) {
        // Complete form bodies (placeholders become 1), so form parsing cannot answer first.
        let fill = |v: &str| {
            if v.contains('$') {
                "1".to_string()
            } else {
                v.to_string()
            }
        };
        let path: String = r.path.split('/').map(fill).collect::<Vec<_>>().join("/");
        let mut pairs = vec![("_csrf".to_string(), "x".to_string())];
        pairs.extend(r.fields.iter().map(|(k, v)| (k.to_string(), fill(v))));
        let refs: Vec<(&str, &str)> = pairs
            .iter()
            .map(|(k, v)| (k.as_str(), v.as_str()))
            .collect();
        let req = Request::builder()
            .method(r.method)
            .uri(&path)
            .header(header::CONTENT_TYPE, "application/x-www-form-urlencoded")
            .body(Body::from(form_encode(&refs)))
            .unwrap();
        let resp = env.app.clone().oneshot(req).await.unwrap();
        assert_security_headers(&resp, r.path);
        let status = resp.status();
        let loc = resp
            .headers()
            .get(header::LOCATION)
            .and_then(|v| v.to_str().ok())
            .map(str::to_string);
        assert!(
            status == StatusCode::SEE_OTHER && loc.as_deref() == Some("/login"),
            "anonymous {} {} -> {status} {loc:?}",
            r.method,
            r.path
        );
        let html = body_text(resp).await;
        assert!(
            !html.contains("SECRETPATH") && !html.contains("lot_hist"),
            "{}",
            r.path
        );
    }
    // Public routes answer without a session.
    for r in ROUTES
        .iter()
        .filter(|r| r.perm == Perm::Public && r.method == "GET")
    {
        let resp = env.get(r.path, None).await;
        assert_security_headers(&resp, r.path);
        assert!(
            resp.status().as_u16() < 500,
            "{} -> {}",
            r.path,
            resp.status()
        );
    }
}

/// Every page for every actor, in both languages.
#[tokio::test]
async fn every_page_for_every_role_in_both_languages() {
    for actor in ACTORS {
        let s = session_for(actor).await;
        let role = actor.role();
        for r in ROUTES.iter().filter(|r| r.kind == Kind::Page) {
            let path = resolve(&s.env, &s.fx, r.path).await;
            let mut bodies = Vec::new();
            for lang in ["zh-TW", "en"] {
                let resp = s.send("GET", &path, None, lang).await;
                assert_security_headers(&resp, &path);
                let want = if r.perm.allows(role) {
                    StatusCode::OK
                } else {
                    StatusCode::FORBIDDEN
                };
                assert_eq!(resp.status(), want, "{actor:?} GET {path} ({lang})");
                let html = body_text(resp).await;
                check_page_content(&s, role, &path, &html);
                if want == StatusCode::OK {
                    match lang {
                        "en" => {
                            assert!(html.contains("<html lang=\"en\""), "{path}: en lang attr");
                            if let Some(c) = has_cjk(&html) {
                                let i = html.replace(">中文<", "><").find(c).unwrap();
                                panic!(
                                    "{actor:?} {path}: untranslated text in en: {:?}",
                                    &html[i.saturating_sub(80)..(i + 80).min(html.len())]
                                );
                            }
                        }
                        _ => assert!(
                            html.contains("<html lang=\"zh-Hant\""),
                            "{path}: zh-TW lang attr"
                        ),
                    }
                    bodies.push(html);
                }
            }
            if bodies.len() == 2 {
                assert_ne!(
                    bodies[0], bodies[1],
                    "{path}: zh-TW and en render the same text"
                );
            }
        }
        // The signed-in user's name shows up (the session is the actor's).
        let html = body_text(s.send("GET", "/", None, "en").await).await;
        assert!(html.contains(&s.username), "{actor:?}: own name in the nav");
    }
}

/// Every form for every actor: RBAC, CSRF required, no server errors.
#[tokio::test]
async fn every_form_for_every_role_with_csrf() {
    for actor in ACTORS {
        let s = session_for(actor).await;
        let role = actor.role();
        for r in ROUTES.iter().filter(|r| r.kind == Kind::Form) {
            let path = resolve(&s.env, &s.fx, r.path).await;
            // Missing and wrong CSRF tokens are refused before anything changes.
            for csrf in [None, Some("0000wrong")] {
                let body = s.form_body(r, csrf).await;
                let resp = s.send("POST", &path, Some(body), "en").await;
                assert_security_headers(&resp, &path);
                assert_eq!(
                    resp.status(),
                    StatusCode::FORBIDDEN,
                    "{actor:?} POST {path} with csrf {csrf:?}"
                );
            }
            let body = s.form_body(r, Some(&s.csrf)).await;
            let resp = s.send("POST", &path, Some(body), "en").await;
            assert_security_headers(&resp, &path);
            let status = resp.status();
            let html = body_text(resp).await;
            if r.perm.allows(role) && r.template == "/notifications/{name}/test" {
                // The webhook points at a closed port: the test alert is sent and fails upstream.
                assert_eq!(status, StatusCode::BAD_GATEWAY, "{actor:?} POST {path}");
            } else if r.perm.allows(role) {
                assert!(
                    matches!(status.as_u16(), 200 | 201 | 303),
                    "{actor:?} POST {path} -> {status}: {}",
                    &html[..html.len().min(600)]
                );
                assert!(
                    !html.contains("alert-danger"),
                    "{actor:?} POST {path}: error flash: {}",
                    flash(&html)
                );
            } else {
                assert_eq!(status, StatusCode::FORBIDDEN, "{actor:?} POST {path}");
            }
            for secret in forbidden_strings(&s) {
                assert!(!html.contains(&secret), "POST {path}: leaks {secret:?}");
            }
        }
        // Logout last: requires CSRF, then ends the session.
        for csrf in [None, Some("0000wrong")] {
            let body = csrf
                .map(|c| form_encode(&[("_csrf", c)]))
                .unwrap_or_default();
            let resp = s.send("POST", "/logout", Some(body), "en").await;
            assert_eq!(
                resp.status(),
                StatusCode::FORBIDDEN,
                "{actor:?} logout csrf {csrf:?}"
            );
        }
        let resp = s
            .send(
                "POST",
                "/logout",
                Some(form_encode(&[("_csrf", &s.csrf)])),
                "en",
            )
            .await;
        assert_eq!(resp.status(), StatusCode::SEE_OTHER);
        assert_eq!(
            s.send("GET", "/", None, "en").await.status(),
            StatusCode::SEE_OTHER
        );
    }
}

fn flash(html: &str) -> &str {
    let i = html.find("alert-danger").unwrap_or(0);
    &html[i..(i + 300).min(html.len())]
}

/// Forms discovered on the admin's pages all have rows in ROUTES (and so are exercised above).
#[tokio::test]
async fn every_form_on_every_page_is_in_the_table() {
    let s = session_for(Actor::Admin).await;
    let mut seen = BTreeSet::new();
    let mut pages = Vec::new();
    for r in ROUTES.iter().filter(|r| r.kind == Kind::Page) {
        let path = resolve(&s.env, &s.fx, r.path).await;
        pages.push(body_text(s.send("GET", &path, None, "en").await).await);
    }
    // Forms that only show in another state: resume (paused table), rename (after a preview).
    for template in ["/tables/{name}/pause", "/tables/{name}/meta/preview"] {
        let r = ROUTES.iter().find(|r| r.template == template).unwrap();
        let body = s.form_body(r, Some(&s.csrf)).await;
        let path = resolve(&s.env, &s.fx, r.path).await;
        pages.push(body_text(s.send("POST", &path, Some(body), "en").await).await);
    }
    pages.push(body_text(s.send("GET", "/tables", None, "en").await).await);
    for html in &pages {
        let path = "(page)";
        for (action, _) in forms(html) {
            seen.insert(
                template_for("POST", &action)
                    .unwrap_or_else(|| panic!("{path}: form {action} has no row in ROUTES")),
            );
        }
    }
    let form_rows: BTreeSet<&str> = ROUTES
        .iter()
        .filter(|r| r.kind == Kind::Form)
        .map(|r| r.template)
        .collect();
    let unseen: Vec<_> = form_rows.difference(&seen).collect();
    assert!(
        unseen.is_empty(),
        "form rows not reachable from any page: {unseen:?}"
    );
}

/// Login: CSRF bound to the login cookie; token plaintext is shown once and never again.
#[tokio::test]
async fn login_csrf_and_token_plaintext_shown_once() {
    let env = TestEnv::new().await;
    let (login_cookie, login_csrf) = env.fetch_login_csrf().await;
    for csrf in ["", "0000wrong"] {
        let body = form_encode(&[
            ("_csrf", csrf),
            ("username", "admin1"),
            ("password", PASSWORD),
        ]);
        let resp = env.post_form("/login", &body, Some(&login_cookie)).await;
        assert_eq!(resp.status(), StatusCode::FORBIDDEN, "login csrf {csrf:?}");
        assert!(extract_set_cookie(&resp, "dse_session").is_none());
    }
    let html = body_text(env.get("/login", None).await).await;
    assert_eq!(forms(&html).len(), 1);
    assert!(
        forms(&html)[0].1.as_deref().is_some_and(|c| !c.is_empty()),
        "login form CSRF"
    );
    let _ = login_csrf;

    let (cookie, csrf) = env.login_as("oper1", PASSWORD).await;
    let body = form_encode(&[("_csrf", &csrf), ("name", "once"), ("role", "operator")]);
    let resp = env.post_form("/tokens", &body, Some(&cookie)).await;
    assert_eq!(resp.status(), StatusCode::CREATED);
    let html = body_text(resp).await;
    let start = html.find("dse_tok_").expect("plaintext shown on creation");
    let plaintext: String = html[start..]
        .chars()
        .take_while(|c| c.is_ascii_alphanumeric() || *c == '_')
        .collect();
    assert!(plaintext.len() > 20);
    for r in ROUTES
        .iter()
        .filter(|r| r.kind == Kind::Page && r.perm.allows(Role::Operator))
    {
        let html = body_text(env.get(r.path, Some(&cookie)).await).await;
        assert!(
            !html.contains(&plaintext),
            "{}: token plaintext shown again",
            r.path
        );
    }
}

/// Console layout fields: create matches API, validation reuses server rules in zh-TW and en,
/// dropdown appears when DATE/DATETIME UK columns are known, edit routes to identity approval
/// (never direct write), CSRF is enforced, and `/tables/{name}/meta` shows layout & schedule.
#[tokio::test]
async fn table_layout_console_create_edit_validation_and_meta() {
    let env = TestEnv::new().await;
    seed(&env).await;
    let (oper_c, oper_csrf) = env.login_as("oper1", PASSWORD).await;
    let (admin_c, _) = env.login_as("admin1", PASSWORD).await;
    let api_tok = env
        .state
        .tokens
        .create(
            "admin1",
            Role::Admin,
            "oper1",
            "layout-api",
            Role::Operator,
            Some(7),
        )
        .await
        .unwrap()
        .plaintext;

    // 1. CSRF on POST /tables with layout fields is enforced.
    let create_fields = [
        ("name", "tbl_console"),
        ("source", "ora_mfga"),
        ("mode", "cdc"),
        ("src_table", "MFGA.TBL_LAYOUT"),
        ("cdc_table", "MFGA.TBL_LAYOUT_CDC"),
        ("uk_cols", "LOT_ID,TX_TIME"),
        ("group_commit", "off"),
        ("raw_partition_column", "TX_TIME"),
        ("raw_partition_granularity", "month"),
        ("log_retention_days", "45"),
    ];
    for bad_csrf in ["", "0000wrong"] {
        let mut f = vec![("_csrf", bad_csrf)];
        f.extend_from_slice(&create_fields);
        let resp = env
            .post_form("/tables", &form_encode(&f), Some(&oper_c))
            .await;
        assert_eq!(resp.status(), StatusCode::FORBIDDEN);
        assert!(
            env.state
                .config_repo
                .get_table("tbl_console")
                .await
                .unwrap()
                .is_none()
        );
    }

    // 2. Validation reuses server-side rules with clear zh-TW and en messages.
    for (lang, bad_col, bad_gran, bad_ret, want_sub) in [
        ("zh-TW", "QTY", "day", "30", "主鍵／唯一鍵"),
        ("en", "QTY", "day", "30", "unique key"),
        ("zh-TW", "TX_TIME", "year", "30", "day 或 month"),
        ("en", "TX_TIME", "year", "30", "granularity must be"),
        ("zh-TW", "TX_TIME", "day", "0", "1 到 3650"),
        ("en", "TX_TIME", "day", "3651", "1 and 3650"),
        ("zh-TW", "TX_TIME", "day", "abc", "正整數"),
        ("en", "TX_TIME", "day", "-5", "positive integer"),
    ] {
        let cookie = format!("{oper_c}; dse_lang={lang}");
        let body = form_encode(&[
            ("_csrf", &oper_csrf),
            ("name", "tbl_bad"),
            ("source", "ora_mfga"),
            ("mode", "cdc"),
            ("src_table", "MFGA.TBL_BAD"),
            ("cdc_table", "MFGA.TBL_BAD_CDC"),
            ("uk_cols", "LOT_ID,TX_TIME"),
            ("group_commit", "off"),
            ("raw_partition_column", bad_col),
            ("raw_partition_granularity", bad_gran),
            ("log_retention_days", bad_ret),
        ]);
        let resp = env.post_form("/tables", &body, Some(&cookie)).await;
        assert_eq!(
            resp.status(),
            StatusCode::BAD_REQUEST,
            "lang={lang} col={bad_col} gran={bad_gran} ret={bad_ret}"
        );
        let html = body_text(resp).await;
        assert!(
            html.contains(want_sub),
            "lang={lang}: expected `{want_sub}` in error flash: {}",
            flash(&html)
        );
        if lang == "en" {
            assert!(
                has_cjk(&html).is_none(),
                "en error page must not contain CJK: {}",
                flash(&html)
            );
        }
    }

    // 3. Create with layout via console produces the exact same SyncTableConfig as API.
    let mut cf = vec![("_csrf", oper_csrf.as_str())];
    cf.extend_from_slice(&create_fields);
    let resp = env
        .post_form("/tables", &form_encode(&cf), Some(&oper_c))
        .await;
    assert_eq!(resp.status(), StatusCode::SEE_OTHER);
    assert_eq!(resp.headers()["location"], "/tables");

    let api_req = Request::builder()
        .method("POST")
        .uri("/api/v1/tables")
        .header(header::AUTHORIZATION, format!("Bearer {api_tok}"))
        .header(header::CONTENT_TYPE, "application/json")
        .body(Body::from(
            json!({
                "name": "tbl_api",
                "source": "ora_mfga",
                "mode": "cdc",
                "src_table": "MFGA.TBL_LAYOUT",
                "cdc_table": "MFGA.TBL_LAYOUT_CDC",
                "uk_cols": ["LOT_ID", "TX_TIME"],
                "group_commit": "off",
                "two_phase_commit": false,
                "paused": false,
                "layout": {
                    "raw_partition": { "column": "TX_TIME", "granularity": "month" },
                    "log_retention_days": 45
                }
            })
            .to_string(),
        ))
        .unwrap();
    let api_resp = env.app.clone().oneshot(api_req).await.unwrap();
    assert_eq!(api_resp.status(), StatusCode::CREATED);

    let mut cfg_console = env
        .state
        .config_repo
        .get_table("tbl_console")
        .await
        .unwrap()
        .unwrap()
        .item;
    let mut cfg_api = env
        .state
        .config_repo
        .get_table("tbl_api")
        .await
        .unwrap()
        .unwrap()
        .item;
    cfg_console.name = "same".into();
    cfg_api.name = "same".into();
    assert_eq!(cfg_console, cfg_api);

    let sched_console = env
        .state
        .config_repo
        .get_schedule("tbl_console-log-retention")
        .await
        .unwrap()
        .expect("console create must create log retention schedule");
    assert_eq!(
        sched_console.item.params.as_ref().unwrap()["retention_days"],
        json!(45)
    );

    // 4. Before bootstrap knows DATE/DATETIME UK columns, edit modal uses text input;
    //    after bootstrap records `date_uk_cols`, edit modal offers a dropdown.
    let html_text = body_text(env.get("/tables", Some(&oper_c)).await).await;
    assert!(
        html_text.contains(r#"<input class="form-control cc-mono" id="edit-tbl-partcol-"#)
            && html_text.contains(r#"name="raw_partition_column" value="TX_TIME""#),
        "edit modal should use text input when date_uk_cols is unknown"
    );
    env.state
        .config_repo
        .put_table_bootstrap(
            "tbl_console",
            &dse_server::TableBootstrapStatus {
                bootstrapped_at: chrono::Utc::now(),
                log_state: "existing".into(),
                raw_state: "existing".into(),
                raw_v_state: "existing".into(),
                clean: true,
                drift_items: Vec::new(),
                warnings: Vec::new(),
                error: None,
                date_uk_cols: vec!["TX_TIME".into()],
            },
        )
        .await
        .unwrap();
    let html_select = body_text(env.get("/tables", Some(&oper_c)).await).await;
    assert!(
        html_select.contains(r#"<select class="form-select cc-mono" id="edit-tbl-partcol-"#)
            && html_select.contains(r#"name="raw_partition_column">"#)
            && html_select.contains(r#"<option value="TX_TIME" selected>TX_TIME</option>"#),
        "edit modal should render dropdown of DATE/DATETIME UK columns when known"
    );

    // 5. Edit layout creates an identity-change approval request instead of writing directly,
    //    and enforces CSRF.
    let cur = env
        .state
        .config_repo
        .get_table("tbl_console")
        .await
        .unwrap()
        .unwrap();
    let edit_fields = [
        ("expected_version", cur.version.to_string()),
        ("source", "ora_mfga".into()),
        ("mode", "cdc".into()),
        ("src_table", "MFGA.TBL_LAYOUT".into()),
        ("cdc_table", "MFGA.TBL_LAYOUT_CDC".into()),
        ("uk_cols", "LOT_ID,TX_TIME".into()),
        ("group_commit", "off".into()),
        ("raw_partition_column", "TX_TIME".into()),
        ("raw_partition_granularity", "day".into()),
        ("log_retention_days", "90".into()),
    ];
    let bad_edit = {
        let mut f: Vec<(&str, &str)> = vec![("_csrf", "0000wrong")];
        for (k, v) in &edit_fields {
            f.push((*k, v.as_str()));
        }
        form_encode(&f)
    };
    let resp = env
        .post_form("/tables/tbl_console/edit", &bad_edit, Some(&oper_c))
        .await;
    assert_eq!(resp.status(), StatusCode::FORBIDDEN);

    let ok_edit = {
        let mut f: Vec<(&str, &str)> = vec![("_csrf", oper_csrf.as_str())];
        for (k, v) in &edit_fields {
            f.push((*k, v.as_str()));
        }
        form_encode(&f)
    };
    let resp = env
        .post_form("/tables/tbl_console/edit", &ok_edit, Some(&oper_c))
        .await;
    assert_eq!(resp.status(), StatusCode::SEE_OTHER);
    assert_eq!(resp.headers()["location"], "/approvals");

    // Table config must NOT be written directly.
    let unchanged = env
        .state
        .config_repo
        .get_table("tbl_console")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(unchanged.version, cur.version);
    assert_eq!(unchanged.item.layout, cur.item.layout);

    // Pending UpdateTableIdentity request exists for layout.
    let req = env
        .state
        .approvals
        .list()
        .await
        .unwrap()
        .into_iter()
        .find(|r| {
            r.action == DangerousAction::UpdateTableIdentity && r.target_table == "tbl_console"
        })
        .expect("layout edit must create UpdateTableIdentity approval request");
    assert_eq!(req.params["changes"], json!(["layout"]));

    // Second person approves -> config and log retention schedule update.
    env.state
        .approvals
        .approve_and_execute("appr1", Role::Approver, req.id, Some("approved"))
        .await
        .unwrap();
    let updated = env
        .state
        .config_repo
        .get_table("tbl_console")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(updated.version, cur.version + 1);
    assert_eq!(
        updated
            .item
            .layout
            .raw_partition
            .as_ref()
            .unwrap()
            .granularity,
        dse_core::PartitionGranularity::Day
    );
    assert_eq!(updated.item.layout.log_retention_days, Some(90));
    let sched_after = env
        .state
        .config_repo
        .get_schedule("tbl_console-log-retention")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        sched_after.item.params.as_ref().unwrap()["retention_days"],
        json!(90)
    );

    // 6. Table meta/detail page shows current layout and log retention schedule name in both langs.
    for lang in ["zh-TW", "en"] {
        let cookie = format!("{admin_c}; dse_lang={lang}");
        let resp = env.get("/tables/tbl_console/meta", Some(&cookie)).await;
        assert_eq!(resp.status(), StatusCode::OK);
        let html = body_text(resp).await;
        assert!(html.contains("TX_TIME (day)"), "meta ({lang}) layout");
        assert!(html.contains("90"), "meta ({lang}) retention days");
        assert!(
            html.contains("tbl_console-log-retention"),
            "meta ({lang}) schedule name"
        );
        if lang == "en" {
            assert!(has_cjk(&html).is_none(), "meta (en) must not contain CJK");
        }
    }
}
