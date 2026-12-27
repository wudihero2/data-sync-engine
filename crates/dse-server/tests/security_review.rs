//! Regression tests for the 2026-12-19 security review of dse-server.
mod common;

use axum::body::Body;
use axum::extract::ConnectInfo;
use axum::http::{Request, StatusCode, header};
use common::{TestEnv, body_text, extract_set_cookie, form_encode};
use dse_jobs::{JobAction, JobSpec, PurgeParams};
use dse_server::approval::DangerousAction;
use dse_server::{LoginRateLimiter, NotificationChannelConfig, Role, build_router};
use serde_json::json;
use std::net::SocketAddr;
use std::time::Duration;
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

// ---------------------------------------------------------------------------
// Token ownership: dangerous actions need a token minted by its owner.
// ---------------------------------------------------------------------------

async fn api_post(
    env: &TestEnv,
    uri: &str,
    tok: Option<&str>,
    body: serde_json::Value,
    peer: Option<SocketAddr>,
) -> (StatusCode, serde_json::Value) {
    let mut req = Request::builder()
        .method("POST")
        .uri(uri)
        .header(header::CONTENT_TYPE, "application/json");
    if let Some(t) = tok {
        req = req.header(header::AUTHORIZATION, format!("Bearer {t}"));
    }
    let mut req = req.body(Body::from(body.to_string())).unwrap();
    if let Some(addr) = peer {
        req.extensions_mut().insert(ConnectInfo(addr));
    }
    let resp = env.app.clone().oneshot(req).await.unwrap();
    let status = resp.status();
    let text = body_text(resp).await;
    (
        status,
        serde_json::from_str(&text).unwrap_or(serde_json::Value::String(text)),
    )
}

/// Token minted by admin1 for `owner` (a delegated token: admin1 holds its plaintext).
async fn delegated_token(env: &TestEnv, owner: &str, role: Role) -> String {
    env.state
        .tokens
        .create(
            "admin1",
            Role::Admin,
            owner,
            &format!("deleg-{owner}"),
            role,
            Some(1),
        )
        .await
        .unwrap()
        .plaintext
}

/// Token `user` mints for themselves through `POST /api/v1/tokens/self`.
async fn self_token(env: &TestEnv, user: &str) -> String {
    let (status, body) = api_post(
        env,
        "/api/v1/tokens/self",
        None,
        json!({"username": user, "password": "Pass1234!", "name": format!("self-{user}")}),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::CREATED, "{body}");
    body["plaintext"].as_str().unwrap().to_string()
}

async fn purge_request(env: &TestEnv, by: &str, role: Role) -> u64 {
    env.state
        .approvals
        .request(
            by,
            role,
            DangerousAction::Purge,
            "orders",
            json!({"target": "log", "retention_days": 7}),
            "cleanup",
        )
        .await
        .unwrap()
        .id
}

/// A single admin used to defeat the two-person rule: submit as admin1, mint an approver token
/// for appr1 (the creator sees the plaintext), and approve through it.
#[tokio::test]
async fn admin_cannot_self_approve_through_a_token_minted_for_another_user() {
    let env = TestEnv::new().await;
    let id = purge_request(&env, "admin1", Role::Admin).await;
    let deleg = delegated_token(&env, "appr1", Role::Approver).await;
    let (status, body) = api_post(
        &env,
        &format!("/api/v1/approvals/{id}/approve"),
        Some(&deleg),
        json!({}),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::FORBIDDEN, "{body}");
    assert_eq!(body["code"], "delegated_token_forbidden", "{body}");
    let req = env.state.approvals.list().await.unwrap();
    assert_eq!(req[0].status.as_str(), "pending");

    // The approver's own token works.
    let own = self_token(&env, "appr1").await;
    let (status, body) = api_post(
        &env,
        &format!("/api/v1/approvals/{id}/approve"),
        Some(&own),
        json!({}),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["decided_by"], "appr1", "{body}");
}

/// Delegated tokens cannot submit requests that need approval (any submit endpoint), but keep
/// working for everything else.
#[tokio::test]
async fn delegated_tokens_cannot_submit_dangerous_action_requests() {
    let env = TestEnv::new().await;
    let deleg = delegated_token(&env, "oper1", Role::Operator).await;
    let submits = [
        (
            "/api/v1/approvals",
            json!({"action": "purge", "target_table": "orders",
                   "params": {"target": "log", "retention_days": 7}, "reason": "x"}),
        ),
        (
            "/api/v1/replay/submit",
            json!({"target_table": "orders", "params": {}, "reason": "x"}),
        ),
        (
            "/api/v1/meta/tables/orders/rename",
            json!({"overrides": {"op": "op_x"}, "reason": "x"}),
        ),
        (
            "/api/v1/tables/orders/restore-backup",
            json!({"reason": "x"}),
        ),
    ];
    for (uri, body) in submits {
        let (status, resp) = api_post(&env, uri, Some(&deleg), body, None).await;
        assert_eq!(status, StatusCode::FORBIDDEN, "{uri}: {resp}");
        assert_eq!(resp["code"], "delegated_token_forbidden", "{uri}: {resp}");
    }
    assert!(env.state.approvals.list().await.unwrap().is_empty());

    // Non-dangerous calls still work with the delegated token.
    let (status, body) = api_get(&env, "/api/v1/approvals", &deleg).await;
    assert_eq!(status, StatusCode::OK, "{body}");

    // The operator's own token can submit.
    let own = self_token(&env, "oper1").await;
    let (status, body) = api_post(
        &env,
        "/api/v1/approvals",
        Some(&own),
        json!({"action": "purge", "target_table": "orders",
               "params": {"target": "log", "retention_days": 7}, "reason": "x"}),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::CREATED, "{body}");
    assert_eq!(body["requested_by"], "oper1", "{body}");
}

/// A delegated admin token must not mint tokens: a token it minted would count as self-minted
/// by the delegated owner and reopen the bypass.
#[tokio::test]
async fn delegated_admin_token_cannot_mint_tokens() {
    let env = TestEnv::new().await;
    env.state
        .users
        .create_user("admin2", "Pass1234!", Role::Admin)
        .await
        .unwrap();
    let deleg = delegated_token(&env, "admin2", Role::Admin).await;
    let (status, body) = api_post(
        &env,
        "/api/v1/tokens",
        Some(&deleg),
        json!({"name": "laundered", "role": "admin"}),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::FORBIDDEN, "{body}");
    assert_eq!(body["code"], "delegated_token_forbidden", "{body}");

    // admin2's own token may mint.
    let own = self_token(&env, "admin2").await;
    let (status, body) = api_post(
        &env,
        "/api/v1/tokens",
        Some(&own),
        json!({"name": "ci", "role": "viewer", "owner_user": "viewer1"}),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::CREATED, "{body}");
}

#[tokio::test]
async fn self_service_endpoint_mints_owned_tokens_up_to_the_user_role() {
    let env = TestEnv::new().await;
    let (status, body) = api_post(
        &env,
        "/api/v1/tokens/self",
        None,
        json!({"username": "oper1", "password": "Pass1234!", "name": "laptop"}),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::CREATED, "{body}");
    assert_eq!(body["token"]["owner_user"], "oper1");
    assert_eq!(body["token"]["created_by"], "oper1");
    assert_eq!(body["token"]["role"], "operator");
    assert!(body["plaintext"].as_str().unwrap().starts_with("dse_tok_"));

    // A lower role is allowed, a higher one is not.
    let (status, body) = api_post(
        &env,
        "/api/v1/tokens/self",
        None,
        json!({"username": "oper1", "password": "Pass1234!", "name": "ro", "role": "viewer"}),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::CREATED, "{body}");
    for role in ["admin", "approver"] {
        let (status, body) = api_post(
            &env,
            "/api/v1/tokens/self",
            None,
            json!({"username": "oper1", "password": "Pass1234!", "name": "up", "role": role}),
            None,
        )
        .await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "{role}: {body}");
    }

    // A bearer token is not a credential for this endpoint.
    let deleg = delegated_token(&env, "appr1", Role::Approver).await;
    let (status, _) = api_post(
        &env,
        "/api/v1/tokens/self",
        Some(&deleg),
        json!({"username": "appr1", "password": "wrong", "name": "x"}),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::UNAUTHORIZED);
}

#[tokio::test]
async fn self_service_endpoint_shares_the_login_lockout() {
    let env = TestEnv::new().await; // 3 failures lock
    let peer: SocketAddr = "10.0.0.5:40000".parse().unwrap();
    for _ in 0..2 {
        let (status, _) = api_post(
            &env,
            "/api/v1/tokens/self",
            None,
            json!({"username": "appr1", "password": "nope", "name": "x"}),
            Some(peer),
        )
        .await;
        assert_eq!(status, StatusCode::UNAUTHORIZED);
    }
    let (status, _) = api_post(
        &env,
        "/api/v1/tokens/self",
        None,
        json!({"username": "appr1", "password": "nope", "name": "x"}),
        Some(peer),
    )
    .await;
    assert_eq!(status, StatusCode::TOO_MANY_REQUESTS);
    let (status, _) = api_post(
        &env,
        "/api/v1/tokens/self",
        None,
        json!({"username": "appr1", "password": "Pass1234!", "name": "x"}),
        Some(peer),
    )
    .await;
    assert_eq!(
        status,
        StatusCode::TOO_MANY_REQUESTS,
        "locked even with the right password"
    );
}

/// Every role can open `/tokens` and mint its own token; only admins mint for others, and
/// non-admins see only their own tokens.
#[tokio::test]
async fn console_tokens_page_is_self_service_for_every_role() {
    let env = TestEnv::new().await;
    let _ = delegated_token(&env, "oper1", Role::Viewer).await;
    let (cookie, csrf) = env.login_as("appr1", "Pass1234!").await;
    let page = env.get("/tokens", Some(&cookie)).await;
    assert_eq!(page.status(), StatusCode::OK);
    let html = body_text(page).await;
    assert!(
        !html.contains("deleg-oper1"),
        "other users' tokens are hidden"
    );
    assert!(
        !html.contains("name=\"owner_user\""),
        "no owner field for non-admins"
    );

    let other = form_encode(&[
        ("_csrf", &csrf),
        ("name", "for-oper1"),
        ("owner_user", "oper1"),
        ("role", "viewer"),
    ]);
    let resp = env.post_form("/tokens", &other, Some(&cookie)).await;
    assert_eq!(resp.status(), StatusCode::FORBIDDEN);

    let mine = form_encode(&[("_csrf", &csrf), ("name", "appr-cli"), ("role", "approver")]);
    let resp = env.post_form("/tokens", &mine, Some(&cookie)).await;
    assert_eq!(resp.status(), StatusCode::CREATED);
    let html = body_text(resp).await;
    assert!(html.contains("dse_tok_"), "plaintext shown once");
    let toks = env.state.tokens.list().await.unwrap();
    let t = toks.iter().find(|t| t.name == "appr-cli").unwrap();
    assert_eq!(
        (t.owner_user.as_str(), t.created_by.as_str()),
        ("appr1", "appr1")
    );

    // Above the user's own role is refused.
    let up = form_encode(&[("_csrf", &csrf), ("name", "up"), ("role", "admin")]);
    let resp = env.post_form("/tokens", &up, Some(&cookie)).await;
    assert_eq!(resp.status(), StatusCode::BAD_REQUEST);

    // Users may revoke their own tokens but not others'.
    let other_id = toks.iter().find(|t| t.name == "deleg-oper1").unwrap().id;
    let form = form_encode(&[("_csrf", &csrf)]);
    let resp = env
        .post_form(&format!("/tokens/{other_id}/revoke"), &form, Some(&cookie))
        .await;
    assert_eq!(resp.status(), StatusCode::FORBIDDEN);
    let resp = env
        .post_form(&format!("/tokens/{}/revoke", t.id), &form, Some(&cookie))
        .await;
    assert_eq!(resp.status(), StatusCode::SEE_OTHER);
}

// ---------------------------------------------------------------------------
// Cookies, login lockout
// ---------------------------------------------------------------------------

#[test]
fn cookie_secure_defaults_on_for_https_public_urls() {
    use dse_server::resolve_cookie_secure;
    assert_eq!(resolve_cookie_secure(None, None), Ok(false));
    assert_eq!(
        resolve_cookie_secure(None, Some("http://dse.local")),
        Ok(false)
    );
    assert_eq!(
        resolve_cookie_secure(None, Some("HTTPS://dse.example.com")),
        Ok(true)
    );
    assert_eq!(
        resolve_cookie_secure(Some("false"), Some("https://x")),
        Ok(false)
    );
    assert_eq!(resolve_cookie_secure(Some("1"), None), Ok(true));
    assert!(resolve_cookie_secure(Some("maybe"), None).is_err());
}

#[tokio::test]
async fn cookies_carry_secure_when_enabled() {
    let mut env = TestEnv::new().await;
    // Default (plain http dev setup): no Secure.
    let resp = env.get("/login", None).await;
    let c = extract_set_cookie(&resp, "dse_csrf").unwrap();
    assert!(!c.to_ascii_lowercase().contains("secure"), "{c}");

    env.state = env.state.clone().with_cookie_secure(true);
    env.app = build_router(env.state.clone());
    let resp = env.get("/login", None).await;
    let c = extract_set_cookie(&resp, "dse_csrf").unwrap();
    assert!(c.contains("; Secure"), "{c}");
    let (login_cookie, login_csrf) = env.fetch_login_csrf().await;
    let body = form_encode(&[
        ("_csrf", &login_csrf),
        ("username", "viewer1"),
        ("password", "Pass1234!"),
    ]);
    let resp = env.post_form("/login", &body, Some(&login_cookie)).await;
    assert_eq!(resp.status(), StatusCode::SEE_OTHER);
    let sess = extract_set_cookie(&resp, "dse_session").unwrap();
    assert!(
        sess.contains("; Secure") && sess.contains("HttpOnly"),
        "{sess}"
    );
    let resp = env.get("/lang/en", None).await;
    let lang = extract_set_cookie(&resp, "dse_lang").unwrap();
    assert!(lang.contains("; Secure"), "{lang}");
}

async fn login_from(env: &TestEnv, user: &str, pass: &str, peer: SocketAddr) -> StatusCode {
    let (login_cookie, login_csrf) = env.fetch_login_csrf().await;
    let body = form_encode(&[
        ("_csrf", &login_csrf),
        ("username", user),
        ("password", pass),
    ]);
    let mut req = Request::builder()
        .method("POST")
        .uri("/login")
        .header(header::CONTENT_TYPE, "application/x-www-form-urlencoded")
        .header(header::COOKIE, login_cookie)
        .body(Body::from(body))
        .unwrap();
    req.extensions_mut().insert(ConnectInfo(peer));
    env.app.clone().oneshot(req).await.unwrap().status()
}

/// Lockout used to be keyed by username only, so anyone could lock a real user out by failing
/// three logins for that name. It is keyed by username and client IP now.
#[tokio::test]
async fn login_lockout_is_per_username_and_client_ip() {
    let env = TestEnv::new().await; // 3 failures lock
    let attacker: SocketAddr = "203.0.113.9:5555".parse().unwrap();
    let user_ip: SocketAddr = "10.1.2.3:6666".parse().unwrap();
    for _ in 0..3 {
        login_from(&env, "appr1", "guess", attacker).await;
    }
    assert_eq!(
        login_from(&env, "appr1", "Pass1234!", attacker).await,
        StatusCode::TOO_MANY_REQUESTS
    );
    assert_eq!(
        login_from(&env, "appr1", "Pass1234!", user_ip).await,
        StatusCode::SEE_OTHER,
        "the real user on another address is not locked out"
    );
}

#[tokio::test]
async fn login_limiter_map_is_bounded_and_keeps_locks() {
    let limiter = LoginRateLimiter::new(2, Duration::from_secs(600), Duration::from_secs(600))
        .with_max_keys(4);
    // Lock one key.
    limiter.record_failure("victim|1.1.1.1").await;
    assert!(limiter.record_failure("victim|1.1.1.1").await);
    // Flood with distinct keys.
    for i in 0..100 {
        limiter.record_failure(&format!("junk{i}|2.2.2.2")).await;
    }
    assert!(limiter.tracked_keys().await <= 4);
    assert!(
        limiter.check_locked("victim|1.1.1.1").await.is_some(),
        "flooding unlocked keys must not evict a lock"
    );
}

// ---------------------------------------------------------------------------
// Approvals paging, webhook redaction, metrics cache, secret flags
// ---------------------------------------------------------------------------

#[tokio::test]
async fn approvals_list_is_paged_in_api_and_console() {
    let env = TestEnv::new().await;
    let mut ids = Vec::new();
    for _ in 0..55 {
        ids.push(purge_request(&env, "oper1", Role::Operator).await);
    }
    let tok = viewer_token(&env).await;
    let req = Request::builder()
        .uri("/api/v1/approvals?limit=20")
        .header(header::AUTHORIZATION, format!("Bearer {tok}"))
        .body(Body::empty())
        .unwrap();
    let resp = env.app.clone().oneshot(req).await.unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    let next = resp.headers()["x-dse-next-before"]
        .to_str()
        .unwrap()
        .to_string();
    let page: serde_json::Value = serde_json::from_str(&body_text(resp).await).unwrap();
    let page = page.as_array().unwrap();
    assert_eq!(page.len(), 20);
    assert_eq!(page[0]["id"], ids[54]);
    assert_eq!(next, ids[35].to_string());

    let (_, page2) = api_get(
        &env,
        &format!("/api/v1/approvals?limit=20&before={next}"),
        &tok,
    )
    .await;
    assert_eq!(page2[0]["id"], ids[34]);

    let (_, all) = api_get(&env, "/api/v1/approvals", &tok).await;
    assert_eq!(all.as_array().unwrap().len(), 55, "default limit 100");
    for bad in ["limit=0", "limit=1001"] {
        let (status, _) = api_get(&env, &format!("/api/v1/approvals?{bad}"), &tok).await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "{bad}");
    }

    let (cookie, _) = env.login_as("viewer1", "Pass1234!").await;
    let html = body_text(env.get("/approvals", Some(&cookie)).await).await;
    let older = format!("/approvals?before={}", ids[5]);
    assert!(
        html.contains(&older),
        "first console page links to the older page"
    );
    let html = body_text(env.get(&older, Some(&cookie)).await).await;
    assert!(
        html.contains("href=\"/approvals\""),
        "older page links back to newest"
    );
    assert!(
        !html.contains("/approvals?before="),
        "last page has no older link"
    );
}

#[tokio::test]
async fn webhook_urls_are_redacted_for_roles_below_operator() {
    let env = TestEnv::new().await;
    env.state
        .config_repo
        .put_notification_channel(
            NotificationChannelConfig {
                name: "ops_hook".into(),
                kind: "webhook".into(),
                enabled: true,
                min_severity: "info".into(),
                webhook_url: Some("https://hooks.example.com/services/T0/SECRETPATH?k=1".into()),
                webhook_secret_ref: None,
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

    for (user, role, full) in [
        ("viewer1", Role::Viewer, false),
        ("appr1", Role::Approver, false),
        ("oper1", Role::Operator, false),
        ("admin1", Role::Admin, true),
    ] {
        let tok = delegated_token(&env, user, role).await;
        let (status, body) = api_get(&env, "/api/v1/notifications", &tok).await;
        assert_eq!(status, StatusCode::OK);
        let url = body[0]["webhook_url"].as_str().unwrap();
        if full {
            assert!(url.contains("SECRETPATH"), "{user}: {url}");
        } else {
            assert_eq!(url, "https://hooks.example.com/<redacted>", "{user}");
        }
        let (_, export) = api_get(&env, "/api/v1/config/export", &tok).await;
        assert!(!export.to_string().contains("SECRETPATH"), "{user}: export");

        let (cookie, _) = env.login_as(user, "Pass1234!").await;
        let html = body_text(env.get("/notifications", Some(&cookie)).await).await;
        assert_eq!(html.contains("SECRETPATH"), full, "{user}: console");
        assert!(
            html.contains("hooks.example.com"),
            "{user}: host stays visible"
        );
    }

    // Audit #6 H1: Operator cannot create, update, or test notification channels via API or web.
    let oper_tok = delegated_token(&env, "oper1", Role::Operator).await;
    let create_req = Request::builder()
        .method("POST")
        .uri("/api/v1/notifications")
        .header(header::AUTHORIZATION, format!("Bearer {oper_tok}"))
        .header(header::CONTENT_TYPE, "application/json")
        .body(Body::from(
            serde_json::to_vec(&NotificationChannelConfig {
                name: "oper_hook".into(),
                kind: "webhook".into(),
                enabled: true,
                min_severity: "info".into(),
                webhook_url: Some("http://127.0.0.1:9/hook".into()),
                webhook_secret_ref: Some("env:DSE_SECRET".into()),
                smtp_host: None,
                smtp_port: None,
                smtp_username: None,
                smtp_password_secret_ref: None,
                smtp_from: None,
                smtp_to: vec![],
                smtp_tls: "starttls".into(),
                rate_limit_per_min: 30,
                dedup_window_secs: 300,
            })
            .unwrap(),
        ))
        .unwrap();
    let create_resp = env.app.clone().oneshot(create_req).await.unwrap();
    assert_eq!(create_resp.status(), StatusCode::FORBIDDEN);

    let test_req = Request::builder()
        .method("POST")
        .uri("/api/v1/notifications/ops_hook/test")
        .header(header::AUTHORIZATION, format!("Bearer {oper_tok}"))
        .body(Body::empty())
        .unwrap();
    let test_resp = env.app.clone().oneshot(test_req).await.unwrap();
    assert_eq!(test_resp.status(), StatusCode::FORBIDDEN);

    let (oper_c, oper_csrf) = env.login_as("oper1", "Pass1234!").await;
    assert_eq!(
        env.post_form(
            "/notifications",
            &form_encode(&[
                ("_csrf", &oper_csrf),
                ("name", "oper_web_hook"),
                ("kind", "webhook"),
                ("min_severity", "info"),
                ("webhook_url", "http://127.0.0.1:9/hook"),
            ]),
            Some(&oper_c),
        )
        .await
        .status(),
        StatusCode::FORBIDDEN
    );
    assert_eq!(
        env.post_form(
            "/notifications/ops_hook/test",
            &form_encode(&[("_csrf", &oper_csrf)]),
            Some(&oper_c),
        )
        .await
        .status(),
        StatusCode::FORBIDDEN
    );
}

#[test]
fn redact_url_keeps_scheme_and_host_only() {
    use dse_server::redact_url_to_origin as r;
    assert_eq!(
        r("https://h.example:8443/a/b?c#d"),
        "https://h.example:8443/<redacted>"
    );
    assert_eq!(
        r("http://user:pw@h.example/x"),
        "http://h.example/<redacted>"
    );
    assert_eq!(r("https://h.example"), "https://h.example");
    assert_eq!(r("not a url"), "<redacted>");
}

fn pending_depth(metrics: &str) -> String {
    metrics
        .lines()
        .find(|l| l.starts_with("dse_work_queue_depth{state=\"pending\"}"))
        .unwrap_or_default()
        .to_string()
}

/// `/metrics` is unauthenticated and used to scan the work queue and every table on each
/// scrape. It serves a snapshot refreshed at most every 15 s now.
#[tokio::test]
async fn metrics_scrapes_are_served_from_a_cached_snapshot() {
    let env = TestEnv::new().await;
    assert_eq!(env.state.metrics_refresh, Duration::from_secs(15));
    let first = body_text(env.get("/metrics", None).await).await;
    assert!(pending_depth(&first).ends_with(" 0"), "{first}");
    let split = JobSpec::new("t1", JobAction::Purge(PurgeParams::default()))
        .with_approval_id(1)
        .into_split(1, 1)
        .unwrap();
    env.state.work_queue.enqueue(split).await.unwrap();
    let second = body_text(env.get("/metrics", None).await).await;
    assert!(pending_depth(&second).ends_with(" 0"), "cached: {second}");
    // HTTP counters are not cached.
    assert!(second.contains("path=\"/metrics\""), "{second}");

    let fresh_state = env.state.clone().with_metrics_refresh(Duration::ZERO);
    let fresh_app = build_router(fresh_state);
    let req = Request::builder()
        .uri("/metrics")
        .body(Body::empty())
        .unwrap();
    let third = body_text(fresh_app.oneshot(req).await.unwrap()).await;
    assert!(pending_depth(&third).ends_with(" 1"), "refreshed: {third}");
}

/// Secrets passed as flags stay supported but print a warning (they show up in `ps`).
#[test]
fn secret_flags_print_a_warning() {
    let out = std::process::Command::new(env!("CARGO_BIN_EXE_dse-server"))
        .args([
            "--session-secret",
            "0123456789abcdef0123",
            "--bootstrap-admin-password",
            "not-a-real-password",
            "--bind",
            "not-an-address",
        ])
        .env_remove("DSE_SESSION_SECRET")
        .output()
        .unwrap();
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert!(
        stderr.contains("warning: --session-secret") && stderr.contains("DSE_SESSION_SECRET"),
        "{stderr}"
    );
    assert!(
        stderr.contains("warning: --bootstrap-admin-password"),
        "{stderr}"
    );
    assert!(!stderr.contains("not-a-real-password"), "{stderr}");
    assert_eq!(out.status.code(), Some(2), "{stderr}");
}

/// RestoreBackup (runbook 2.1.1) is filed as a two-person approval; it is never run directly.
#[tokio::test]
async fn restore_backup_files_a_pending_two_person_approval() {
    let env = TestEnv::new().await;
    let own = self_token(&env, "oper1").await;
    let (status, body) = api_post(
        &env,
        "/api/v1/tables/lot_hist/restore-backup",
        Some(&own),
        json!({"reason": "rebuilt table lost rows"}),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::NOT_FOUND, "{body}");
    env.state
        .config_repo
        .put_table(
            dse_server::SyncTableConfig {
                name: "lot_hist".into(),
                source: "ora_mfga".into(),
                mode: "cdc".into(),
                src_table: "MFGA.LOT_HIST".into(),
                cdc_table: Some("MFGA.LOT_HIST_CDC".into()),
                uk_cols: vec!["LOT_ID".into()],
                seq_column: None,
                group_commit: "off".into(),
                two_phase_commit: false,
                paused: false,
                source_columns: vec![],
                meta_columns: dse_core::meta_columns::MetaColumnNames::defaults(),
                meta_columns_version: 1,
                max_wait_ms: None,
                cdc_capture: Default::default(),
                accept_dst_fallback_risk: false,
                accept_tied_order_risk: false,
                accept_late_commit_risk: false,
                tuning: Default::default(),
                number_overrides: Default::default(),
                layout: Default::default(),
                key_reconcile: Default::default(),
            },
            None,
        )
        .await
        .unwrap();
    let (status, body) = api_post(
        &env,
        "/api/v1/tables/lot_hist/restore-backup",
        Some(&own),
        json!({"reason": "rebuilt table lost rows"}),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::CREATED, "{body}");
    assert_eq!(body["action"], "RestoreBackup", "{body}");
    assert_eq!(body["target_table"], "lot_hist", "{body}");
    assert_eq!(body["status"], "Pending", "{body}");
    assert_eq!(
        DangerousAction::parse("restore_backup").unwrap(),
        DangerousAction::RestoreBackup
    );
    let viewer = viewer_token(&env).await;
    let (status, _) = api_post(
        &env,
        "/api/v1/tables/lot_hist/restore-backup",
        Some(&viewer),
        json!({"reason": "x"}),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::FORBIDDEN);
}

#[tokio::test]
async fn source_identity_edit_rejected_when_tables_attached_but_allowed_otherwise() {
    let env = TestEnv::new().await;
    let attached_src = dse_server::SourceConfig {
        name: "ora_attached".into(),
        kind: "oracle".into(),
        source_group: Some("mfg".into()),
        dsn: "10.0.0.1:1521/ORCL1".into(),
        username: "DSE_READER".into(),
        secret_ref: "env:ORA_PASS_1".into(),
        timezone: "Asia/Taipei".into(),
        change_probe: true,
        enabled: true,
        default_owner: Some("MFGA".into()),
        hole_suspect_after_secs: None,
    };
    let unattached_src = dse_server::SourceConfig {
        name: "ora_unattached".into(),
        kind: "oracle".into(),
        source_group: None,
        dsn: "10.0.0.2:1521/ORCL2".into(),
        username: "DSE_READER".into(),
        secret_ref: "env:ORA_PASS_2".into(),
        timezone: "Asia/Taipei".into(),
        change_probe: false,
        enabled: true,
        default_owner: None,
        hole_suspect_after_secs: None,
    };
    let saved_attached = env
        .state
        .config_repo
        .put_source(attached_src.clone(), None)
        .await
        .unwrap();
    let saved_unattached = env
        .state
        .config_repo
        .put_source(unattached_src.clone(), None)
        .await
        .unwrap();
    env.state
        .config_repo
        .put_table(
            dse_server::SyncTableConfig {
                name: "lot_hist".into(),
                source: "ora_attached".into(),
                mode: "cdc".into(),
                src_table: "MFGA.LOT_HIST".into(),
                cdc_table: Some("MFGA.LOT_HIST_CDC".into()),
                uk_cols: vec!["LOT_ID".into()],
                seq_column: None,
                group_commit: "off".into(),
                two_phase_commit: false,
                paused: false,
                source_columns: vec![],
                meta_columns: dse_core::meta_columns::MetaColumnNames::defaults(),
                meta_columns_version: 1,
                max_wait_ms: None,
                cdc_capture: Default::default(),
                accept_dst_fallback_risk: false,
                accept_tied_order_risk: false,
                accept_late_commit_risk: false,
                tuning: Default::default(),
                number_overrides: Default::default(),
                layout: Default::default(),
                key_reconcile: Default::default(),
            },
            None,
        )
        .await
        .unwrap();

    let oper_tok = delegated_token(&env, "oper1", Role::Operator).await;
    let (oper_c, oper_csrf) = env.login_as("oper1", "Pass1234!").await;

    // 1. Changing dsn of attached source via API import -> 409 CONFLICT
    let mut bad_attached = attached_src.clone();
    bad_attached.dsn = "10.0.0.99:1521/OTHERDB".into();
    let (status, body) = api_post(
        &env,
        "/api/v1/config/import",
        Some(&oper_tok),
        json!({ "sources": [bad_attached], "tables": [], "schedules": [] }),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::CONFLICT, "{body}");
    assert_eq!(body["code"], "source_identity_change_requires_approval");

    // 2. Changing dsn of attached source via web edit -> 409 CONFLICT
    let resp = env
        .post_form(
            "/sources/ora_attached/edit",
            &form_encode(&[
                ("_csrf", &oper_csrf),
                ("expected_version", &saved_attached.version.to_string()),
                ("kind", "oracle"),
                ("source_group", "mfg"),
                ("dsn", "10.0.0.99:1521/OTHERDB"),
                ("username", "DSE_READER"),
                ("secret_ref", "env:ORA_PASS_1"),
                ("timezone", "Asia/Taipei"),
            ]),
            Some(&oper_c),
        )
        .await;
    assert_eq!(resp.status(), StatusCode::CONFLICT);
    assert_eq!(
        env.state
            .config_repo
            .get_source("ora_attached")
            .await
            .unwrap()
            .unwrap()
            .item
            .dsn,
        "10.0.0.1:1521/ORCL1"
    );

    // 3. Updating non-identity credential/tuning fields on attached source succeeds (API + web)
    let mut rotated = attached_src.clone();
    rotated.secret_ref = "env:ORA_PASS_ROTATED".into();
    rotated.hole_suspect_after_secs = Some(1800);
    let (status, body) = api_post(
        &env,
        "/api/v1/config/import",
        Some(&oper_tok),
        json!({ "sources": [rotated], "tables": [], "schedules": [] }),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    let v_after = env
        .state
        .config_repo
        .get_source("ora_attached")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(v_after.item.secret_ref, "env:ORA_PASS_ROTATED");
    assert_eq!(v_after.item.hole_suspect_after_secs, Some(1800));

    let resp = env
        .post_form(
            "/sources/ora_attached/edit",
            &form_encode(&[
                ("_csrf", &oper_csrf),
                ("expected_version", &v_after.version.to_string()),
                ("kind", "oracle"),
                ("source_group", "mfg"),
                ("dsn", "10.0.0.1:1521/ORCL1"),
                ("username", "DSE_READER_2"),
                ("secret_ref", "env:ORA_PASS_ROTATED_2"),
                ("timezone", "Asia/Taipei"),
            ]),
            Some(&oper_c),
        )
        .await;
    assert_eq!(resp.status(), StatusCode::SEE_OTHER);

    // 4. Changing dsn of an UNATTACHED source succeeds (both API import and web edit)
    let mut moved_unattached = unattached_src.clone();
    moved_unattached.dsn = "10.0.0.20:1521/ORCL2_NEW".into();
    let (status, body) = api_post(
        &env,
        "/api/v1/config/import",
        Some(&oper_tok),
        json!({ "sources": [moved_unattached], "tables": [], "schedules": [] }),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    let v_un = env
        .state
        .config_repo
        .get_source("ora_unattached")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(v_un.item.dsn, "10.0.0.20:1521/ORCL2_NEW");

    let resp = env
        .post_form(
            "/sources/ora_unattached/edit",
            &form_encode(&[
                ("_csrf", &oper_csrf),
                ("expected_version", &v_un.version.to_string()),
                ("kind", "oracle"),
                ("dsn", "10.0.0.21:1521/ORCL2_FINAL"),
                ("username", "DSE_READER"),
                ("secret_ref", "env:ORA_PASS_2"),
                ("timezone", "Asia/Taipei"),
            ]),
            Some(&oper_c),
        )
        .await;
    assert_eq!(resp.status(), StatusCode::SEE_OTHER);
    assert_eq!(saved_unattached.version, 1);
    assert_eq!(
        env.state
            .config_repo
            .get_source("ora_unattached")
            .await
            .unwrap()
            .unwrap()
            .item
            .dsn,
        "10.0.0.21:1521/ORCL2_FINAL"
    );
}

#[tokio::test]
async fn invalid_dq_schedule_params_rejected_on_save_and_import() {
    let env = TestEnv::new().await;
    let oper_tok = delegated_token(&env, "oper1", Role::Operator).await;

    let bad_dq = dse_server::ScheduleConfig {
        name: "bad_dq_sched".into(),
        sync_table: Some("lot_hist".into()),
        job_kind: "dq".into(),
        cron: "*/5 * * * *".into(),
        timezone: "UTC".into(),
        misfire_policy: "run_once".into(),
        overlap_policy: "skip".into(),
        paused: false,
        params: Some(json!({ "checks": ["not_a_real_check"] })),
    };
    // Direct repository save rejects invalid DQ check kind.
    assert!(
        env.state
            .config_repo
            .put_schedule(bad_dq.clone(), None)
            .await
            .is_err()
    );

    // Config import rejects invalid DQ check kind with 400.
    let (status, body) = api_post(
        &env,
        "/api/v1/config/import",
        Some(&oper_tok),
        json!({ "sources": [], "tables": [], "schedules": [bad_dq] }),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{body}");

    // Non-positive or overflowing segments are also rejected.
    let bad_seg = dse_server::ScheduleConfig {
        name: "bad_dq_seg".into(),
        sync_table: Some("lot_hist".into()),
        job_kind: "dq".into(),
        cron: "*/5 * * * *".into(),
        timezone: "UTC".into(),
        misfire_policy: "run_once".into(),
        overlap_policy: "skip".into(),
        paused: false,
        params: Some(json!({ "checks": ["source_vs_raw_count"], "segments": 0 })),
    };
    assert!(
        env.state
            .config_repo
            .put_schedule(bad_seg, None)
            .await
            .is_err()
    );

    // Valid DQ schedule passes both import and save.
    let good_dq = dse_server::ScheduleConfig {
        name: "good_dq_sched".into(),
        sync_table: Some("lot_hist".into()),
        job_kind: "dq".into(),
        cron: "*/5 * * * *".into(),
        timezone: "UTC".into(),
        misfire_policy: "run_once".into(),
        overlap_policy: "skip".into(),
        paused: false,
        params: Some(
            json!({ "checks": ["source_vs_raw_count"], "segments": 4, "sample_limit": 20 }),
        ),
    };
    let (status, body) = api_post(
        &env,
        "/api/v1/config/import",
        Some(&oper_tok),
        json!({ "sources": [], "tables": [], "schedules": [good_dq] }),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
}
