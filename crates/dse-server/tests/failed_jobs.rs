mod common;

use axum::body::Body;
use axum::http::{Request, StatusCode, header};
use common::{TestEnv, body_text, form_encode};
use dse_core::traits::WorkItemState;
use dse_core::{Split, SplitPayload};
use dse_server::Role;
use std::time::Duration;
use tower::ServiceExt;

fn sample_split(id: u64, table: &str) -> Split {
    Split {
        id,
        job_id: id,
        table: table.into(),
        partition: None,
        payload: SplitPayload::Holes(vec![1]),
        estimated_rows: Some(10),
    }
}

async fn mint_token(env: &TestEnv, owner: &str, role: Role) -> String {
    env.state
        .tokens
        .create(
            "admin1",
            Role::Admin,
            owner,
            "failed-jobs-test",
            role,
            Some(1),
        )
        .await
        .unwrap()
        .plaintext
}

async fn api_req(
    env: &TestEnv,
    method: &str,
    uri: &str,
    tok: &str,
) -> (StatusCode, serde_json::Value) {
    let req = Request::builder()
        .method(method)
        .uri(uri)
        .header(header::AUTHORIZATION, format!("Bearer {tok}"))
        .body(Body::empty())
        .unwrap();
    let resp = env.app.clone().oneshot(req).await.unwrap();
    let status = resp.status();
    let text = body_text(resp).await;
    (
        status,
        serde_json::from_str(&text).unwrap_or(serde_json::Value::Null),
    )
}

#[tokio::test]
async fn console_and_api_display_failed_state_and_audit_operator_rerun() {
    let env = TestEnv::new().await;
    let (oper_c, oper_csrf) = env.login_as("oper1", "Pass1234!").await;
    let (view_c, view_csrf) = env.login_as("viewer1", "Pass1234!").await;
    let oper_tok = mint_token(&env, "oper1", Role::Operator).await;
    let view_tok = mint_token(&env, "viewer1", Role::Viewer).await;

    // Seed one Failed item (id=9001) and one Done item (id=9002).
    env.state
        .work_queue
        .enqueue(sample_split(9001, "lot_failed"))
        .await
        .unwrap();
    let leased1 = env
        .state
        .work_queue
        .lease("w1", 1, Duration::from_secs(30))
        .await
        .unwrap();
    env.state
        .work_queue
        .fail_with_reason(&leased1[0].lease, false, Some("column type mismatch"))
        .await
        .unwrap();

    env.state
        .work_queue
        .enqueue(sample_split(9002, "lot_done"))
        .await
        .unwrap();
    let leased2 = env
        .state
        .work_queue
        .lease("w1", 1, Duration::from_secs(30))
        .await
        .unwrap();
    env.state
        .work_queue
        .complete(&leased2[0].lease)
        .await
        .unwrap();

    // 1. /api/v1/jobs exposes Failed state and failure_reason.
    let (status, json) = api_req(&env, "GET", "/api/v1/jobs", &oper_tok).await;
    assert_eq!(status, StatusCode::OK);
    let items = json["work_items"].as_array().unwrap();
    let f = items.iter().find(|i| i["id"] == 9001).unwrap();
    assert_eq!(f["state"], "failed");
    assert_eq!(f["failure_reason"], "column type mismatch");

    // 2. /jobs console page renders `failed`, reason, and rerun form for Operator (not Viewer).
    let oper_html = body_text(env.get("/jobs", Some(&oper_c)).await).await;
    assert!(oper_html.contains("cc-jst-failed"));
    assert!(oper_html.contains("column type mismatch"));
    assert!(oper_html.contains("/jobs/9001/rerun"));

    let view_html = body_text(env.get("/jobs", Some(&view_c)).await).await;
    assert!(view_html.contains("cc-jst-failed"));
    assert!(!view_html.contains("/jobs/9001/rerun"));

    // 3. Viewer is forbidden from rerunning via both console and API.
    let view_post = env
        .post_form(
            "/jobs/9001/rerun",
            &form_encode(&[("_csrf", &view_csrf)]),
            Some(&view_c),
        )
        .await;
    assert_eq!(view_post.status(), StatusCode::FORBIDDEN);
    let (view_status, _) = api_req(&env, "POST", "/api/v1/jobs/9001/rerun", &view_tok).await;
    assert_eq!(view_status, StatusCode::FORBIDDEN);

    // 4. Operator cannot rerun a Done item (409 Conflict).
    let (done_status, _) = api_req(&env, "POST", "/api/v1/jobs/9002/rerun", &oper_tok).await;
    assert_eq!(done_status, StatusCode::CONFLICT);

    // 5. Operator reruns 9001 via console -> redirects to /jobs, item becomes Pending, audit logged.
    let rerun_resp = env
        .post_form(
            "/jobs/9001/rerun",
            &form_encode(&[("_csrf", &oper_csrf)]),
            Some(&oper_c),
        )
        .await;
    assert_eq!(rerun_resp.status(), StatusCode::SEE_OTHER);

    let after = env.state.inspector.list_work_items(100).await.unwrap();
    let w = after.iter().find(|i| i.split.id == 9001).unwrap();
    assert_eq!(w.state, WorkItemState::Pending);
    assert!(w.failure_reason.is_none());

    // Fail 9001 again and rerun via API to test API path + audit as well.
    let leased3 = env
        .state
        .work_queue
        .lease("w1", 1, Duration::from_secs(30))
        .await
        .unwrap();
    env.state
        .work_queue
        .fail_with_reason(&leased3[0].lease, false, Some("second error"))
        .await
        .unwrap();
    let (api_status, rerun_json) =
        api_req(&env, "POST", "/api/v1/jobs/9001/rerun", &oper_tok).await;
    assert_eq!(api_status, StatusCode::OK);
    assert_eq!(rerun_json["id"], 9001);
    assert_eq!(rerun_json["state"], "pending");

    let audits = env.state.audit.list(50).await.unwrap();
    let rerun_audits: Vec<_> = audits
        .iter()
        .filter(|e| e.action == "job.rerun" && e.target == "9001" && e.result == "ok")
        .collect();
    assert_eq!(
        rerun_audits.len(),
        2,
        "both console and API reruns must record job.rerun audit entries"
    );
}
