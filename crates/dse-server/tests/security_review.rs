//! Regression tests for the 2026-12-19 security review of dse-server.
mod common;

use axum::body::Body;
use axum::http::{Request, StatusCode, header};
use common::{TestEnv, body_text};
use dse_jobs::{JobAction, JobSpec, PurgeParams};
use dse_server::Role;
use tower::ServiceExt;

async fn viewer_token(env: &TestEnv) -> String {
    env.state
        .tokens
        .create(
            "admin1",
            Role::Admin,
            "oper1",
            "sec-review",
            Role::Viewer,
            Some(1),
        )
        .await
        .unwrap()
        .plaintext
}

async fn api_get(env: &TestEnv, uri: &str, tok: &str) -> (StatusCode, serde_json::Value) {
    let req = Request::builder()
        .method("GET")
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

/// `/api/v1/jobs` used to return every work item and lease (unbounded). It is capped by
/// `limit` (default 500, at most 5000) and says when the list was cut.
#[tokio::test]
async fn jobs_list_is_bounded_and_reports_truncation() {
    let env = TestEnv::new().await;
    for id in 1..=3u64 {
        let split = JobSpec::new(format!("t{id}"), JobAction::Purge(PurgeParams::default()))
            .with_approval_id(id)
            .into_split(id, id)
            .unwrap();
        env.state.work_queue.enqueue(split).await.unwrap();
    }
    let tok = viewer_token(&env).await;
    let (status, body) = api_get(&env, "/api/v1/jobs?limit=2", &tok).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["work_items"].as_array().unwrap().len(), 2, "{body}");
    assert_eq!(body["truncated"], true, "{body}");

    let (_, body) = api_get(&env, "/api/v1/jobs", &tok).await;
    assert_eq!(body["work_items"].as_array().unwrap().len(), 3);
    assert_eq!(body["truncated"], false);

    let (status, _) = api_get(&env, "/api/v1/jobs?limit=0", &tok).await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
}

/// Unmatched paths are counted under one label: an unauthenticated client requesting random
/// paths must not create a new `/metrics` series per path (unbounded memory and scrape size).
#[tokio::test]
async fn unmatched_paths_do_not_create_metric_series() {
    let env = TestEnv::new().await;
    for i in 0..3 {
        let resp = env.get(&format!("/no-such-page-{i}"), None).await;
        assert_eq!(resp.status(), StatusCode::NOT_FOUND);
    }
    let text = body_text(env.get("/metrics", None).await).await;
    assert!(!text.contains("no-such-page"), "{text}");
    assert!(text.contains("path=\"<unmatched>\""), "{text}");
}

/// Authenticated console pages carry `Cache-Control: no-store` so a shared proxy or the
/// browser cache does not keep pages with config, audit or CSRF tokens.
#[tokio::test]
async fn console_pages_are_not_cacheable() {
    let env = TestEnv::new().await;
    let (cookie, _) = env.login_as("admin1", "Pass1234!").await;
    let resp = env.get("/audit", Some(&cookie)).await;
    assert_eq!(resp.status(), StatusCode::OK);
    assert_eq!(
        resp.headers()
            .get(header::CACHE_CONTROL)
            .and_then(|v| v.to_str().ok()),
        Some("no-store")
    );
}

/// `/lang/{lang}` redirects back to the Referer's path. A path starting with `/\` or
/// containing control characters is turned into `//host` by browsers (open redirect), so such
/// a Referer falls back to `/`.
#[tokio::test]
async fn language_switch_does_not_redirect_off_site() {
    let env = TestEnv::new().await;
    for referer in [
        "http://dse.local/\\evil.example/x",
        "/\\evil.example",
        "http://dse.local/\t/evil.example",
    ] {
        let req = Request::builder()
            .method("GET")
            .uri("/lang/en")
            .header(header::REFERER, referer)
            .body(Body::empty())
            .unwrap();
        let resp = env.app.clone().oneshot(req).await.unwrap();
        let location = resp
            .headers()
            .get(header::LOCATION)
            .and_then(|v| v.to_str().ok())
            .unwrap_or_default()
            .to_string();
        assert_eq!(location, "/", "{referer:?} -> {location:?}");
    }
    let req = Request::builder()
        .method("GET")
        .uri("/lang/en")
        .header(header::REFERER, "http://dse.local/tables?x=1")
        .body(Body::empty())
        .unwrap();
    let resp = env.app.clone().oneshot(req).await.unwrap();
    assert_eq!(resp.headers()[header::LOCATION], "/tables?x=1");
}
