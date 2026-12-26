//! `POST /api/v1/jobs/{id}/cancel` and the console Cancel button (Tier 0, in-memory stores).

mod common;

use axum::body::Body;
use axum::http::{Request, StatusCode, header};
use common::{TestEnv, body_text, form_encode};
use dse_jobs::cancel::load_cancel;
use dse_jobs::{CancelState, JobAction, JobSpec};
use dse_server::Role;
use std::time::Duration;
use tower::ServiceExt;

async fn mint_token(env: &TestEnv, owner: &str, role: Role) -> String {
    env.state
        .tokens
        .create("admin1", Role::Admin, owner, "cancel-test", role, Some(1))
        .await
        .unwrap()
        .plaintext
}

async fn post(env: &TestEnv, uri: &str, tok: &str, body: &str) -> (StatusCode, serde_json::Value) {
    let req = Request::builder()
        .method("POST")
        .uri(uri)
        .header(header::AUTHORIZATION, format!("Bearer {tok}"))
        .header(header::CONTENT_TYPE, "application/json")
        .body(Body::from(body.to_string()))
        .unwrap();
    let resp = env.app.clone().oneshot(req).await.unwrap();
    let status = resp.status();
    let text = body_text(resp).await;
    (
        status,
        serde_json::from_str(&text).unwrap_or(serde_json::Value::Null),
    )
}

async fn enqueue(env: &TestEnv, id: u64, action: JobAction) {
    env.state
        .work_queue
        .enqueue(
            JobSpec::new(format!("t{id}"), action)
                .into_split(id, id)
                .unwrap(),
        )
        .await
        .unwrap();
}

async fn record(env: &TestEnv, id: u64) -> Option<CancelState> {
    load_cancel(env.state.config_repo.raw_store(), id)
        .await
        .unwrap()
        .map(|(_, r)| r.state)
}

#[tokio::test]
async fn api_cancel_records_request_audits_and_refuses_what_it_cannot_cancel() {
    let env = TestEnv::new().await;
    let oper = mint_token(&env, "oper1", Role::Operator).await;
    let viewer = mint_token(&env, "viewer1", Role::Viewer).await;
    enqueue(&env, 9101, JobAction::Full(Default::default())).await;
    enqueue(&env, 9102, JobAction::CdcStream(Default::default())).await;

    // Viewer: forbidden, nothing recorded.
    let (s, _) = post(&env, "/api/v1/jobs/9101/cancel", &viewer, "").await;
    assert_eq!(s, StatusCode::FORBIDDEN);
    assert_eq!(record(&env, 9101).await, None);

    // Operator, no body: accepted; idempotent with a body.
    let (s, j) = post(&env, "/api/v1/jobs/9101/cancel", &oper, "").await;
    assert_eq!(s, StatusCode::ACCEPTED, "{j}");
    assert_eq!(j["state"], "cancel_requested");
    assert_eq!(j["job_state"], "pending");
    assert_eq!(j["kind"], "full");
    assert_eq!(j["requested_by"], "oper1");
    let (s, j) = post(
        &env,
        "/api/v1/jobs/9101/cancel",
        &oper,
        r#"{"reason":"second"}"#,
    )
    .await;
    assert_eq!(s, StatusCode::ACCEPTED);
    assert_eq!(
        j["reason"], "cancel requested by oper1",
        "first request kept"
    );
    assert_eq!(record(&env, 9101).await, Some(CancelState::Requested));

    // Not cancellable kind, unknown id, bad body.
    let (s, j) = post(&env, "/api/v1/jobs/9102/cancel", &oper, "").await;
    assert_eq!(s, StatusCode::BAD_REQUEST, "{j}");
    assert!(j.to_string().contains("cannot be cancelled"), "{j}");
    let (s, _) = post(&env, "/api/v1/jobs/424242/cancel", &oper, "").await;
    assert_eq!(s, StatusCode::NOT_FOUND);
    let (s, _) = post(&env, "/api/v1/jobs/9101/cancel", &oper, "{nope").await;
    assert_eq!(s, StatusCode::BAD_REQUEST);
    assert_eq!(record(&env, 9102).await, None);

    let audits = env.state.audit.list(50).await.unwrap();
    let ok = audits
        .iter()
        .filter(|e| e.action == "job.cancel" && e.target == "9101" && e.result == "ok")
        .count();
    assert_eq!(ok, 2);
    assert!(
        audits
            .iter()
            .any(|e| e.action == "job.cancel" && e.target == "9102" && e.result == "refused")
    );
}

#[tokio::test]
async fn finished_jobs_are_not_cancellable_and_rerun_withdraws_a_pending_request() {
    let env = TestEnv::new().await;
    let oper = mint_token(&env, "oper1", Role::Operator).await;
    enqueue(&env, 9201, JobAction::Reconcile(Default::default())).await;
    let (s, _) = post(&env, "/api/v1/jobs/9201/cancel", &oper, "").await;
    assert_eq!(s, StatusCode::ACCEPTED);

    // The job failed on its own before a worker saw the request.
    let leased = env
        .state
        .work_queue
        .lease("w1", 1, Duration::from_secs(30))
        .await
        .unwrap();
    env.state
        .work_queue
        .fail_with_reason(&leased[0].lease, false, Some("boom"))
        .await
        .unwrap();
    let (s, _) = post(&env, "/api/v1/jobs/9201/cancel", &oper, "").await;
    assert_eq!(s, StatusCode::NOT_FOUND, "a failed job cannot be cancelled");

    // Rerun withdraws the old request, so the rerun is not cancelled.
    let (s, _) = post(&env, "/api/v1/jobs/9201/rerun", &oper, "").await;
    assert_eq!(s, StatusCode::OK);
    assert_eq!(record(&env, 9201).await, Some(CancelState::Cleared));
}

#[tokio::test]
async fn console_shows_cancel_only_to_operators_on_active_cancellable_jobs() {
    let env = TestEnv::new().await;
    let (oper_c, oper_csrf) = env.login_as("oper1", "Pass1234!").await;
    let (view_c, view_csrf) = env.login_as("viewer1", "Pass1234!").await;
    enqueue(&env, 9301, JobAction::BatchIncr(Default::default())).await;
    enqueue(&env, 9302, JobAction::CdcStream(Default::default())).await;

    let html = body_text(env.get("/jobs", Some(&oper_c)).await).await;
    assert!(html.contains("/jobs/9301/cancel"));
    assert!(!html.contains("/jobs/9302/cancel"));
    let html = body_text(env.get("/jobs", Some(&view_c)).await).await;
    assert!(!html.contains("/jobs/9301/cancel"));

    let resp = env
        .post_form(
            "/jobs/9301/cancel",
            &form_encode(&[("_csrf", &view_csrf)]),
            Some(&view_c),
        )
        .await;
    assert_eq!(resp.status(), StatusCode::FORBIDDEN);
    let resp = env
        .post_form(
            "/jobs/9301/cancel",
            &form_encode(&[("_csrf", &oper_csrf)]),
            Some(&oper_c),
        )
        .await;
    assert_eq!(resp.status(), StatusCode::OK);
    let html = body_text(resp).await;
    assert!(html.contains("9301"), "flash names the job");
    assert_eq!(record(&env, 9301).await, Some(CancelState::Requested));
    let audits = env.state.audit.list(20).await.unwrap();
    assert!(
        audits
            .iter()
            .any(|e| e.action == "job.cancel" && e.target == "9301" && e.actor == "oper1")
    );
}

/// The server's maintenance task (session pruner) expires resolved cancel records older than
/// 7 days, resolves a request whose job is no longer active as `moot`, and keeps pending and
/// recent ones.
#[tokio::test]
async fn maintenance_task_expires_old_resolved_cancel_records() {
    let env = TestEnv::new().await;
    let store = env.state.config_repo.raw_store_arc();
    let old = chrono::Utc::now() - chrono::Duration::days(8);
    // 3 is still queued; 4 has no work item any more (its job ended before the request).
    enqueue(&env, 3, JobAction::Full(Default::default())).await;
    for id in [1u64, 2, 3, 4] {
        dse_jobs::request_cancel(store.as_ref(), id, "oper1", "", old)
            .await
            .unwrap();
    }
    dse_jobs::cancel::resolve_cancel(store.as_ref(), 1, CancelState::Applied, "w", "", old)
        .await
        .unwrap();
    dse_jobs::cancel::resolve_cancel(
        store.as_ref(),
        2,
        CancelState::Applied,
        "w",
        "",
        chrono::Utc::now(),
    )
    .await
    .unwrap();
    let version = store.config_version().await.unwrap();
    let handle = env.state.sessions.spawn_maintenance(
        dse_server::SessionPruneConfig {
            interval: Duration::from_millis(20),
            batch_limit: 10,
        },
        Some((
            std::sync::Arc::clone(&store),
            std::sync::Arc::clone(&env.state.work_queue),
        )),
    );
    tokio::time::sleep(Duration::from_millis(100)).await;
    handle.shutdown().await;
    assert_eq!(record(&env, 1).await, None, "old applied record expired");
    assert_eq!(
        record(&env, 2).await,
        Some(CancelState::Applied),
        "recent kept"
    );
    assert_eq!(
        record(&env, 3).await,
        Some(CancelState::Requested),
        "pending kept"
    );
    assert_eq!(
        record(&env, 4).await,
        Some(CancelState::Moot),
        "orphaned request resolved"
    );
    assert_eq!(
        store.config_version().await.unwrap(),
        version,
        "no config bump"
    );
}

/// Review rv-jobs #4: a rerun withdraws the earlier run's pending cancel request before the
/// item is requeued, and refuses (409) a job that is not failed, leaving its request alone.
#[tokio::test]
async fn rerun_withdraws_the_request_first_and_refuses_unfinished_jobs() {
    let env = TestEnv::new().await;
    let tok = mint_token(&env, "oper1", Role::Operator).await;
    let store = env.state.config_repo.raw_store_arc();
    enqueue(&env, 41, JobAction::Full(Default::default())).await;
    let leased = env
        .state
        .work_queue
        .lease("w", 1, Duration::from_secs(60))
        .await
        .unwrap();
    env.state
        .work_queue
        .fail(&leased[0].lease, false)
        .await
        .unwrap();
    enqueue(&env, 42, JobAction::Full(Default::default())).await;
    for id in [41u64, 42] {
        dse_jobs::request_cancel(store.as_ref(), id, "oper1", "", chrono::Utc::now())
            .await
            .unwrap();
    }

    let (st, _) = post(&env, "/api/v1/jobs/41/rerun", &tok, "").await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(record(&env, 41).await, Some(CancelState::Cleared));

    let (st, _) = post(&env, "/api/v1/jobs/42/rerun", &tok, "").await;
    assert_eq!(st, StatusCode::CONFLICT);
    assert_eq!(record(&env, 42).await, Some(CancelState::Requested));
}
