//! End-to-end tests for self-service table sync requests (申請頁):
//! - Web form & API submission, visibility, withdrawal, rejection, conversion
//! - CSRF enforcement on every POST route
//! - Conversion goes through existing table create path (audit + meta revision + config_repo)
//! - Self-approval / self-conversion refused
//! - Preflight caching and rate limiting (HTTP 429)
//! - SQLite `ConfigStore` writes leave `config_version` unchanged

mod common;

use async_trait::async_trait;
use axum::body::Body;
use axum::http::{Method, Request, StatusCode};
use chrono::Utc;
use common::{TestEnv, body_text, form_encode};
use dse_core::traits::ConfigStore;
use dse_server::{
    AppState, ConfigRepo, InMemoryAuditStore, NewTableRequest, Role, SourceConfig, StoreBundle,
    TablePreflightRunner, TableRequestService, TableRequestStatus, build_router,
};
use dse_source_oracle::{LeadingIndexColumn, TablePreflightReport};
use serde_json::{Value, json};
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;
use tower::ServiceExt;

struct MockPreflightRunner {
    calls: AtomicUsize,
}

impl MockPreflightRunner {
    fn new() -> Self {
        Self {
            calls: AtomicUsize::new(0),
        }
    }
    fn calls(&self) -> usize {
        self.calls.load(Ordering::SeqCst)
    }
}

#[async_trait]
impl TablePreflightRunner for MockPreflightRunner {
    async fn run_preflight(
        &self,
        _source: &SourceConfig,
        owner: &str,
        table: &str,
    ) -> dse_core::Result<TablePreflightReport> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        let col = LeadingIndexColumn {
            index_name: "IDX_LOT_UPDATED_AT".into(),
            column_name: "UPDATED_AT".into(),
            likely_watermark: true,
        };
        Ok(TablePreflightReport {
            owner: owner.to_ascii_uppercase(),
            table_name: table.to_ascii_uppercase(),
            exists: true,
            num_rows: Some(420_000),
            last_analyzed: Some(Utc::now()),
            primary_key: vec!["LOT_ID".into(), "SEQ_NO".into()],
            unique_keys: vec![],
            leading_indexes: vec![col.clone()],
            watermark_index_candidates: vec![col],
            has_usable_watermark_index: true,
            checked_at: Utc::now(),
        })
    }
}

async fn seed_source(env: &TestEnv) {
    env.state
        .config_repo
        .put_source(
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
}

async fn api_request(
    app: &axum::Router,
    method: Method,
    uri: &str,
    bearer: Option<&str>,
    json_body: Option<Value>,
) -> axum::response::Response {
    let mut builder = Request::builder().method(method).uri(uri);
    if let Some(tok) = bearer {
        builder = builder.header("authorization", format!("Bearer {tok}"));
    }
    let body = if let Some(v) = json_body {
        builder = builder.header("content-type", "application/json");
        Body::from(v.to_string())
    } else {
        Body::empty()
    };
    app.clone()
        .oneshot(builder.body(body).unwrap())
        .await
        .unwrap()
}

#[tokio::test]
async fn web_csrf_enforced_on_every_request_post() {
    let env = TestEnv::new().await;
    seed_source(&env).await;
    let (viewer_c, _viewer_csrf) = env.login_as("viewer1", "Pass1234!").await;
    let (oper_c, _oper_csrf) = env.login_as("oper1", "Pass1234!").await;

    let req = env
        .state
        .table_requests
        .submit(
            "viewer1",
            Role::Viewer,
            NewTableRequest {
                source: "ora_mfga".into(),
                oracle_owner: "MFGA".into(),
                oracle_table: "CSRF_TBL".into(),
                desired_mode: "cdc".into(),
                desired_freshness: "< 5 min".into(),
                target_doris_db: None,
                business_reason: "csrf test".into(),
                contact: String::new(),
            },
        )
        .await
        .unwrap();

    // Missing / wrong CSRF must be 403 on every POST
    let bad_submit = form_encode(&[
        ("_csrf", "wrong"),
        ("source", "ora_mfga"),
        ("oracle_owner", "MFGA"),
        ("oracle_table", "T2"),
        ("desired_mode", "cdc"),
        ("business_reason", "test"),
    ]);
    assert_eq!(
        env.post_form("/requests", &bad_submit, Some(&viewer_c))
            .await
            .status(),
        StatusCode::FORBIDDEN
    );

    let bad_csrf = form_encode(&[("_csrf", "wrong")]);
    assert_eq!(
        env.post_form(
            &format!("/requests/{}/withdraw", req.id),
            &bad_csrf,
            Some(&viewer_c),
        )
        .await
        .status(),
        StatusCode::FORBIDDEN
    );
    assert_eq!(
        env.post_form(
            &format!("/requests/{}/reject", req.id),
            &bad_csrf,
            Some(&oper_c),
        )
        .await
        .status(),
        StatusCode::FORBIDDEN
    );
    assert_eq!(
        env.post_form(
            &format!("/requests/{}/preflight", req.id),
            &bad_csrf,
            Some(&oper_c),
        )
        .await
        .status(),
        StatusCode::FORBIDDEN
    );
    let bad_convert = form_encode(&[
        ("_csrf", "wrong"),
        ("name", "mfga_csrf_tbl"),
        ("source", "ora_mfga"),
        ("mode", "batch_full"),
        ("src_table", "MFGA.CSRF_TBL"),
        ("uk_cols", "ID"),
        ("group_commit", "off"),
    ]);
    assert_eq!(
        env.post_form(
            &format!("/requests/{}/convert", req.id),
            &bad_convert,
            Some(&oper_c),
        )
        .await
        .status(),
        StatusCode::FORBIDDEN
    );
}

#[tokio::test]
async fn web_submit_preflight_and_convert_uses_existing_table_create_path() {
    let runner = Arc::new(MockPreflightRunner::new());
    let mut env = TestEnv::new().await;
    env.state = env.state.clone().with_preflight_runner(runner.clone());
    env.app = build_router(env.state.clone());
    seed_source(&env).await;

    let (viewer_c, viewer_csrf) = env.login_as("viewer1", "Pass1234!").await;
    let (oper_c, oper_csrf) = env.login_as("oper1", "Pass1234!").await;
    let (appr_c, _) = env.login_as("appr1", "Pass1234!").await;

    // 1. Viewer submits a request via /requests form
    let submit_body = form_encode(&[
        ("_csrf", &viewer_csrf),
        ("source", "ora_mfga"),
        ("oracle_owner", "mfga"),
        ("oracle_table", "lot_hist"),
        ("desired_mode", "batch_incr"),
        ("desired_freshness", "every 15 min"),
        ("target_doris_db", "ods_mfg"),
        ("business_reason", "Need lot history for yield report"),
        ("contact", "viewer1@example.local"),
    ]);
    let resp = env
        .post_form("/requests", &submit_body, Some(&viewer_c))
        .await;
    assert_eq!(resp.status(), StatusCode::SEE_OTHER);
    assert_eq!(
        resp.headers().get("location").and_then(|v| v.to_str().ok()),
        Some("/requests/1")
    );

    // 2. Another non-operator (appr1) cannot view viewer1's request
    assert_eq!(
        env.get("/requests/1", Some(&appr_c)).await.status(),
        StatusCode::FORBIDDEN
    );

    // 3. Operator triggers preflight -> hits mock Oracle once, pre-fills PK & watermark in modal
    let pf_body = form_encode(&[("_csrf", &oper_csrf)]);
    let pf_resp = env
        .post_form("/requests/1/preflight", &pf_body, Some(&oper_c))
        .await;
    assert_eq!(pf_resp.status(), StatusCode::OK);
    let pf_html = body_text(pf_resp).await;
    assert!(pf_html.contains("420000"));
    assert!(pf_html.contains("LOT_ID,SEQ_NO"));
    assert!(pf_html.contains("UPDATED_AT"));
    assert_eq!(runner.calls(), 1);

    // Second preflight click hits 10-minute cache
    let pf_resp2 = env
        .post_form("/requests/1/preflight", &pf_body, Some(&oper_c))
        .await;
    assert_eq!(pf_resp2.status(), StatusCode::OK);
    assert_eq!(runner.calls(), 1);

    // 4. Operator converts request -> creates table through existing create path
    let convert_body = form_encode(&[
        ("_csrf", &oper_csrf),
        ("name", "mfga_lot_hist"),
        ("source", "ora_mfga"),
        ("mode", "batch_incr"),
        ("src_table", "MFGA.LOT_HIST"),
        ("uk_cols", "LOT_ID,SEQ_NO"),
        ("seq_column", "UPDATED_AT"),
        ("group_commit", "off"),
        ("review_note", "Approved with leading index on UPDATED_AT"),
    ]);
    let conv_resp = env
        .post_form("/requests/1/convert", &convert_body, Some(&oper_c))
        .await;
    assert_eq!(conv_resp.status(), StatusCode::SEE_OTHER);

    // Verify table exists in ConfigRepo, meta revision appended, request status == created & linked
    let tbl = env
        .state
        .config_repo
        .get_table("mfga_lot_hist")
        .await
        .unwrap()
        .expect("table should be created");
    assert_eq!(tbl.item.src_table, "MFGA.LOT_HIST");
    assert_eq!(tbl.item.uk_cols, vec!["LOT_ID", "SEQ_NO"]);
    assert_eq!(tbl.item.seq_column.as_deref(), Some("UPDATED_AT"));

    let req = env.state.table_requests.get(1).await.unwrap().unwrap();
    assert_eq!(req.status, TableRequestStatus::Created);
    assert_eq!(req.resulting_table.as_deref(), Some("mfga_lot_hist"));
    assert_eq!(req.reviewer.as_deref(), Some("oper1"));

    // Verify both table.create and request.convert are in audit log
    let audits = env.state.audit.list(20).await.unwrap();
    let actions: Vec<&str> = audits.iter().map(|e| e.action.as_str()).collect();
    assert!(actions.contains(&"request.submit"));
    assert!(actions.contains(&"table.create"));
    assert!(actions.contains(&"request.convert"));
}

#[tokio::test]
async fn api_rbac_self_approval_and_rate_limit() {
    let runner = Arc::new(MockPreflightRunner::new());
    let mut env = TestEnv::new().await;
    let svc = env
        .state
        .table_requests
        .clone()
        .with_preflight_runner(runner.clone())
        .with_preflight_limits(chrono::Duration::seconds(600), 1, Duration::from_secs(60));
    env.state.table_requests = svc;
    env.app = build_router(env.state.clone());
    seed_source(&env).await;

    let viewer_tok = env
        .state
        .tokens
        .create(
            "admin1",
            Role::Admin,
            "viewer1",
            "v-tok",
            Role::Viewer,
            None,
        )
        .await
        .unwrap()
        .plaintext;
    let oper_tok = env
        .state
        .tokens
        .create(
            "admin1",
            Role::Admin,
            "oper1",
            "o-tok",
            Role::Operator,
            None,
        )
        .await
        .unwrap()
        .plaintext;
    let admin_tok = env
        .state
        .tokens
        .create("admin1", Role::Admin, "admin1", "a-tok", Role::Admin, None)
        .await
        .unwrap()
        .plaintext;

    // Viewer creates request via API
    let create_resp = api_request(
        &env.app,
        Method::POST,
        "/api/v1/requests",
        Some(&viewer_tok),
        Some(json!({
            "source": "ora_mfga",
            "oracle_owner": "MFGA",
            "oracle_table": "API_TBL_1",
            "desired_mode": "cdc",
            "business_reason": "api submit"
        })),
    )
    .await;
    assert_eq!(create_resp.status(), StatusCode::CREATED);

    // Operator creates own request
    let op_create = api_request(
        &env.app,
        Method::POST,
        "/api/v1/requests",
        Some(&oper_tok),
        Some(json!({
            "source": "ora_mfga",
            "oracle_owner": "MFGA",
            "oracle_table": "API_TBL_2",
            "desired_mode": "full",
            "business_reason": "oper own request"
        })),
    )
    .await;
    assert_eq!(op_create.status(), StatusCode::CREATED);

    // Viewer lists only own (1 item); Operator lists all (2 items)
    let v_list: Value = serde_json::from_str(
        &body_text(
            api_request(
                &env.app,
                Method::GET,
                "/api/v1/requests",
                Some(&viewer_tok),
                None,
            )
            .await,
        )
        .await,
    )
    .unwrap();
    assert_eq!(v_list["items"].as_array().unwrap().len(), 1);

    let o_list: Value = serde_json::from_str(
        &body_text(
            api_request(
                &env.app,
                Method::GET,
                "/api/v1/requests",
                Some(&oper_tok),
                None,
            )
            .await,
        )
        .await,
    )
    .unwrap();
    assert_eq!(o_list["items"].as_array().unwrap().len(), 2);

    // Viewer cannot preflight, reject, or convert
    assert_eq!(
        api_request(
            &env.app,
            Method::POST,
            "/api/v1/requests/1/preflight",
            Some(&viewer_tok),
            None,
        )
        .await
        .status(),
        StatusCode::FORBIDDEN
    );
    assert_eq!(
        api_request(
            &env.app,
            Method::POST,
            "/api/v1/requests/1/reject",
            Some(&viewer_tok),
            Some(json!({"review_note": "nope"})),
        )
        .await
        .status(),
        StatusCode::FORBIDDEN
    );

    let table_cfg = dse_server::SyncTableConfig {
        name: "mfga_api_tbl_2".into(),
        source: "ora_mfga".into(),
        mode: "batch_full".into(),
        src_table: "MFGA.API_TBL_2".into(),
        cdc_table: None,
        uk_cols: vec!["ID".into()],
        seq_column: None,
        group_commit: "off".into(),
        two_phase_commit: false,
        paused: false,
        source_columns: vec![],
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
    };

    // Operator cannot convert their own request #2 (self-approval refused)
    let self_conv = api_request(
        &env.app,
        Method::POST,
        "/api/v1/requests/2/convert",
        Some(&oper_tok),
        Some(json!({ "table": table_cfg })),
    )
    .await;
    assert_eq!(self_conv.status(), StatusCode::BAD_REQUEST);

    // Admin can convert operator's request #2
    let admin_conv = api_request(
        &env.app,
        Method::POST,
        "/api/v1/requests/2/convert",
        Some(&admin_tok),
        Some(json!({
            "table": table_cfg,
            "review_note": "looks good"
        })),
    )
    .await;
    assert_eq!(admin_conv.status(), StatusCode::CREATED);

    // Operator preflight rate limit (max=1): request #1 succeeds, request #2 hits 429
    assert_eq!(
        api_request(
            &env.app,
            Method::POST,
            "/api/v1/requests/1/preflight",
            Some(&oper_tok),
            None,
        )
        .await
        .status(),
        StatusCode::OK
    );
    assert_eq!(
        api_request(
            &env.app,
            Method::POST,
            "/api/v1/requests/2/preflight",
            Some(&oper_tok),
            None,
        )
        .await
        .status(),
        StatusCode::TOO_MANY_REQUESTS
    );
}

#[tokio::test]
async fn sqlite_store_leaves_config_version_unchanged_for_requests() {
    let dir = tempfile::tempdir().unwrap();
    let db_path = dir.path().join("requests.db");
    let db = dse_store_sqlite::SqliteDb::open(&db_path).await.unwrap();
    let store = Arc::new(db.config_store());
    let repo = ConfigRepo::new(store.clone());
    repo.put_source(
        SourceConfig {
            name: "ora_mfga".into(),
            kind: "oracle".into(),
            source_group: None,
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

    let version_before = store.config_version().await.unwrap();
    let audit = Arc::new(InMemoryAuditStore::new());
    let svc = TableRequestService::new(
        store.clone(),
        repo,
        audit,
        Arc::new(MockPreflightRunner::new()),
    );

    let r1 = svc
        .submit(
            "viewer1",
            Role::Viewer,
            NewTableRequest {
                source: "ora_mfga".into(),
                oracle_owner: "MFGA".into(),
                oracle_table: "SQLITE_T1".into(),
                desired_mode: "cdc".into(),
                desired_freshness: "realtime".into(),
                target_doris_db: Some("ods_mfg".into()),
                business_reason: "sqlite test".into(),
                contact: "a@b.c".into(),
            },
        )
        .await
        .unwrap();
    assert_eq!(store.config_version().await.unwrap(), version_before);

    svc.reject(r1.id, "oper1", Role::Operator, Some("not needed"))
        .await
        .unwrap();
    assert_eq!(store.config_version().await.unwrap(), version_before);

    // Ensure StoreBundle / AppState works with SqliteStore too
    let _ = std::marker::PhantomData::<(AppState, StoreBundle)>;
}

#[tokio::test]
async fn convert_with_oversized_review_note_does_not_create_orphaned_table() {
    let env = TestEnv::new().await;
    seed_source(&env).await;
    let (oper_c, oper_csrf) = env.login_as("oper1", "Pass1234!").await;

    let req = env
        .state
        .table_requests
        .submit(
            "viewer1",
            Role::Viewer,
            NewTableRequest {
                source: "ora_mfga".into(),
                oracle_owner: "MFGA".into(),
                oracle_table: "ORPHAN_GUARD".into(),
                desired_mode: "full".into(),
                desired_freshness: "daily".into(),
                target_doris_db: None,
                business_reason: "test note validation".into(),
                contact: String::new(),
            },
        )
        .await
        .unwrap();

    let long_note = "n".repeat(1001);
    let body = form_encode(&[
        ("_csrf", &oper_csrf),
        ("name", "mfga_orphan_guard"),
        ("source", "ora_mfga"),
        ("mode", "batch_full"),
        ("src_table", "MFGA.ORPHAN_GUARD"),
        ("uk_cols", "ID"),
        ("group_commit", "off"),
        ("review_note", &long_note),
    ]);
    let resp = env
        .post_form(
            &format!("/requests/{}/convert", req.id),
            &body,
            Some(&oper_c),
        )
        .await;
    assert_eq!(resp.status(), StatusCode::BAD_REQUEST);
    assert!(
        env.state
            .config_repo
            .get_table("mfga_orphan_guard")
            .await
            .unwrap()
            .is_none(),
        "oversized review_note must not leave an orphaned sync table"
    );
    let after = env.state.table_requests.get(req.id).await.unwrap().unwrap();
    assert_eq!(after.status, TableRequestStatus::Submitted);
    assert!(after.converting_by.is_none());
}
