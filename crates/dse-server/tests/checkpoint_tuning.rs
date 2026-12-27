//! Tier 0 tests for per-table `checkpoint_interval_secs` tuning, `GET /api/v1/tables/{name}/checkpoint`,
//! and two-person-approved `AdjustCheckpoint` (API, RBAC, audit, and bilingual Console UI).
mod common;

use axum::body::Body;
use axum::http::{Request, StatusCode, header};
use common::{TestEnv, body_text, form_encode};
use dse_core::traits::Checkpoint;
use dse_server::approval::DangerousAction;
use dse_server::{Role, SourceConfig, SyncTableConfig};
use serde_json::{Value, json};
use tower::ServiceExt;

async fn mint_token(env: &TestEnv, actor: &str, role: Role, label: &str) -> String {
    env.state
        .tokens
        .create_self(actor, role, label, role, Some(1))
        .await
        .unwrap()
        .plaintext
}

async fn api_req(
    env: &TestEnv,
    method: &str,
    uri: &str,
    tok: &str,
    body: Option<Value>,
) -> (StatusCode, Value) {
    let mut b = Request::builder()
        .method(method)
        .uri(uri)
        .header(header::AUTHORIZATION, format!("Bearer {tok}"));
    let body = match body {
        Some(v) => {
            b = b.header(header::CONTENT_TYPE, "application/json");
            Body::from(v.to_string())
        }
        None => Body::empty(),
    };
    let resp = env
        .app
        .clone()
        .oneshot(b.body(body).unwrap())
        .await
        .unwrap();
    let status = resp.status();
    let text = body_text(resp).await;
    (status, serde_json::from_str(&text).unwrap_or(Value::Null))
}

async fn seed_table_with_checkpoint(env: &TestEnv, name: &str) {
    env.state
        .config_repo
        .put_source(
            SourceConfig {
                name: "MFGA".into(),
                kind: "oracle".into(),
                source_group: None,
                dsn: "oracle://127.0.0.1:1521/ORCL".into(),
                username: "dse".into(),
                secret_ref: "env:DSE_ORACLE_PASS".into(),
                timezone: "UTC".into(),
                change_probe: true,
                enabled: true,
                default_owner: None,
                hole_suspect_after_secs: None,
            },
            None,
        )
        .await
        .unwrap();
    let tbl: SyncTableConfig = serde_json::from_value(json!({
        "name": name,
        "source": "MFGA",
        "mode": "cdc",
        "src_table": "MES.LOT_HIST",
        "cdc_table": "MES.LOT_HIST_CDC",
        "uk_cols": ["ID"],
        "group_commit": "off",
        "two_phase_commit": false,
        "paused": false
    }))
    .unwrap();
    env.state.config_repo.put_table(tbl, None).await.unwrap();
    env.state
        .state_store
        .save_batch(&[Checkpoint {
            table: name.into(),
            token: 7,
            state: json!({
                "source_name": "MFGA",
                "epoch": 2,
                "hw": 1500,
                "holes": [{"start": 100, "end": 105, "first_seen_ms": 1000}],
                "last_batch_id": 42,
                "applied_batch_id": 41,
                "coverage_ms": 1700000000000i64,
                "incr_watermark_ms": null
            }),
        }])
        .await
        .unwrap();
}

#[tokio::test]
async fn checkpoint_inspect_tuning_patch_and_two_person_adjust_rbac() {
    let env = TestEnv::new().await;
    seed_table_with_checkpoint(&env, "lot_hist").await;

    let viewer_tok = mint_token(&env, "viewer1", Role::Viewer, "v").await;
    let oper_tok = mint_token(&env, "oper1", Role::Operator, "o").await;
    let appr_tok = mint_token(&env, "appr1", Role::Approver, "a").await;

    // 1. Viewer can inspect checkpoint via GET /api/v1/tables/{name}/checkpoint.
    let (status, body) = api_req(
        &env,
        "GET",
        "/api/v1/tables/lot_hist/checkpoint",
        &viewer_tok,
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["table"], "lot_hist");
    assert_eq!(body["sync_mode"], "cdc");
    assert_eq!(body["effective_checkpoint_interval_secs"], 5);
    assert_eq!(body["high_watermark"], 1500);
    assert_eq!(body["epoch"], 2);
    assert_eq!(body["last_batch_id"], 42);
    assert_eq!(body["applied_batch_id"], 41);
    assert_eq!(body["open_holes"].as_array().unwrap().len(), 1);

    // 2. PATCH /api/v1/tables/{name}/tuning updates checkpoint_interval_secs (and rejects out-of-range).
    let (status, _) = api_req(
        &env,
        "PATCH",
        "/api/v1/tables/lot_hist/tuning",
        &oper_tok,
        Some(json!({"checkpoint_interval_secs": 0})),
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST);

    let (status, body) = api_req(
        &env,
        "PATCH",
        "/api/v1/tables/lot_hist/tuning",
        &oper_tok,
        Some(json!({"checkpoint_interval_secs": 30})),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["tuning"]["checkpoint_interval_secs"], 30);

    let (status, body) = api_req(
        &env,
        "GET",
        "/api/v1/tables/lot_hist/checkpoint",
        &viewer_tok,
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body["checkpoint_interval_secs"], 30);
    assert_eq!(body["effective_checkpoint_interval_secs"], 30);

    // 3. RBAC on POST /api/v1/tables/{name}/checkpoint/adjust: Viewer gets 403.
    let (status, _) = api_req(
        &env,
        "POST",
        "/api/v1/tables/lot_hist/checkpoint/adjust",
        &viewer_tok,
        Some(json!({"high_watermark": 1000, "reason": "viewer attempt"})),
    )
    .await;
    assert_eq!(status, StatusCode::FORBIDDEN);

    // Mode mismatch rejected at request time.
    let (status, _) = api_req(
        &env,
        "POST",
        "/api/v1/tables/lot_hist/checkpoint/adjust",
        &oper_tok,
        Some(json!({"incr_watermark": "100", "reason": "wrong mode"})),
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST);

    // Operator submits valid AdjustCheckpoint request -> 201 Pending.
    let (status, req_body) = api_req(
        &env,
        "POST",
        "/api/v1/tables/lot_hist/checkpoint/adjust",
        &oper_tok,
        Some(json!({"high_watermark": 1000, "reason": "rewind past bad batch"})),
    )
    .await;
    assert_eq!(status, StatusCode::CREATED, "{req_body}");
    assert_eq!(req_body["action"], "AdjustCheckpoint");
    assert_eq!(req_body["status"], "Pending");
    let appr_id = req_body["id"].as_u64().unwrap();

    // Self-approval is blocked (Operator cannot approve own request; Admin/Approver self-approve also blocked).
    let (status, _) = api_req(
        &env,
        "POST",
        &format!("/api/v1/approvals/{appr_id}/approve"),
        &oper_tok,
        Some(json!({"note": "self"})),
    )
    .await;
    assert!(
        status == StatusCode::FORBIDDEN || status == StatusCode::BAD_REQUEST,
        "expected self-approve blocked, got {status}"
    );

    // Distinct Approver approves -> ApprovedExecuted & job enqueued!
    let (status, approved) = api_req(
        &env,
        "POST",
        &format!("/api/v1/approvals/{appr_id}/approve"),
        &appr_tok,
        Some(json!({"note": "verified"})),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{approved}");
    assert_eq!(approved["status"], "ApprovedExecuted");

    // Audit trail recorded before_checkpoint state.
    let audit = env.state.audit.list(50).await.unwrap();
    let req_audit = audit
        .iter()
        .find(|a| a.action == "approval.request.AdjustCheckpoint")
        .expect("request audit entry");
    assert_eq!(
        req_audit.before.as_ref().unwrap()["checkpoint_state"]["hw"],
        1500
    );
    let appr_audit = audit
        .iter()
        .find(|a| a.action == "approval.approve.AdjustCheckpoint")
        .expect("approve audit entry");
    assert_eq!(
        appr_audit.before.as_ref().unwrap()["before_checkpoint"]["state"]["hw"],
        1500
    );
}

#[tokio::test]
async fn console_ui_renders_checkpoint_interval_and_adjust_modal_bilingual() {
    let env = TestEnv::new().await;
    seed_table_with_checkpoint(&env, "lot_hist").await;

    let (cookie, csrf) = env.login_as("oper1", "Pass1234!").await;

    // English rendering on /tables.
    let req_en = Request::builder()
        .method("GET")
        .uri("/tables")
        .header(header::COOKIE, format!("{cookie}; dse_lang=en"))
        .body(Body::empty())
        .unwrap();
    let resp_en = env.app.clone().oneshot(req_en).await.unwrap();
    assert_eq!(resp_en.status(), StatusCode::OK);
    let html_en = body_text(resp_en).await;
    assert!(html_en.contains("Checkpoint Interval (secs)"), "{html_en}");
    assert!(html_en.contains("Adjust Checkpoint"), "{html_en}");
    assert!(
        html_en.contains("id=\"create-tbl-cp-interval\""),
        "{html_en}"
    );
    assert!(
        html_en.contains("for=\"create-tbl-cp-interval\""),
        "{html_en}"
    );
    assert!(html_en.contains("modal-adjust-cp-0"), "{html_en}");
    assert!(html_en.contains("hw=1500 e2 (5s)"), "{html_en}");

    // Traditional Chinese rendering on /tables.
    let req_zh = Request::builder()
        .method("GET")
        .uri("/tables")
        .header(header::COOKIE, format!("{cookie}; dse_lang=zh-TW"))
        .body(Body::empty())
        .unwrap();
    let resp_zh = env.app.clone().oneshot(req_zh).await.unwrap();
    assert_eq!(resp_zh.status(), StatusCode::OK);
    let html_zh = body_text(resp_zh).await;
    assert!(html_zh.contains("Checkpoint 間隔 (秒)"), "{html_zh}");
    assert!(html_zh.contains("調整 Checkpoint"), "{html_zh}");

    // Submit AdjustCheckpoint via the web modal form -> creates pending approval.
    let form = form_encode(&[
        ("_csrf", csrf.as_str()),
        ("high_watermark", "900"),
        ("reason", "ui manual adjust"),
    ]);
    let post = Request::builder()
        .method("POST")
        .uri("/tables/lot_hist/checkpoint/adjust")
        .header(header::COOKIE, &cookie)
        .header(header::CONTENT_TYPE, "application/x-www-form-urlencoded")
        .body(Body::from(form))
        .unwrap();
    let resp = env.app.clone().oneshot(post).await.unwrap();
    assert_eq!(resp.status(), StatusCode::CREATED);

    let pending = env.state.approvals.list().await.unwrap();
    assert_eq!(pending.len(), 1);
    assert_eq!(pending[0].action, DangerousAction::AdjustCheckpoint);

    // /approvals renders AdjustCheckpoint preview cleanly in both en and zh-TW.
    for (lang, expected_label) in [
        ("en", "Checkpoint Adjustment Details"),
        ("zh-TW", "Checkpoint 調整明細"),
    ] {
        let req = Request::builder()
            .method("GET")
            .uri("/approvals")
            .header(header::COOKIE, format!("{cookie}; dse_lang={lang}"))
            .body(Body::empty())
            .unwrap();
        let resp = env.app.clone().oneshot(req).await.unwrap();
        assert_eq!(resp.status(), StatusCode::OK);
        let html = body_text(resp).await;
        assert!(html.contains("AdjustCheckpoint"), "{html}");
        assert!(html.contains(expected_label), "{html}");
        assert!(html.contains("high_watermark: 1500 → 900"), "{html}");
    }
}
