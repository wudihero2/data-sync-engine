#![allow(dead_code)]

use axum::Router;
use axum::body::Body;
use axum::http::{Request, Response, StatusCode, header};
use dse_server::{
    AppState, LoginRateLimiter, Role, SESSION_COOKIE_NAME, StoreBundle, build_router,
};
use http_body_util::BodyExt;
use std::time::Duration;
use tower::ServiceExt;

pub struct TestEnv {
    pub state: AppState,
    pub app: Router,
}

impl TestEnv {
    pub async fn new() -> Self {
        Self::with_rate_limiter(LoginRateLimiter::new(
            3,
            Duration::from_secs(600),
            Duration::from_secs(600),
        ))
        .await
    }

    pub async fn with_rate_limiter(limiter: LoginRateLimiter) -> Self {
        Self::from_bundle(StoreBundle::local(), limiter).await
    }

    pub async fn from_bundle(bundle: StoreBundle, limiter: LoginRateLimiter) -> Self {
        let signing_key = b"test-signing-key-32-bytes-long!!".to_vec();
        let state = AppState::from_bundle_with_options(
            bundle,
            signing_key,
            Duration::from_secs(3600),
            limiter,
        );
        state
            .users
            .create_user("viewer1", "Pass1234!", Role::Viewer)
            .await
            .unwrap();
        state
            .users
            .create_user("oper1", "Pass1234!", Role::Operator)
            .await
            .unwrap();
        state
            .users
            .create_user("appr1", "Pass1234!", Role::Approver)
            .await
            .unwrap();
        state
            .users
            .create_user("admin1", "Pass1234!", Role::Admin)
            .await
            .unwrap();
        let app = build_router(state.clone());
        Self { state, app }
    }

    pub fn with_secret_provider(
        self,
        secrets: std::sync::Arc<dyn dse_core::traits::SecretProvider>,
    ) -> Self {
        let state = self.state.with_secret_provider(secrets);
        let app = build_router(state.clone());
        Self { state, app }
    }

    pub async fn login_as(&self, username: &str, password: &str) -> (String, String) {
        let (login_cookie, login_csrf) = self.fetch_login_csrf().await;
        let body = form_encode(&[
            ("_csrf", &login_csrf),
            ("username", username),
            ("password", password),
        ]);
        let resp = self.post_form("/login", &body, Some(&login_cookie)).await;
        assert_eq!(
            resp.status(),
            StatusCode::SEE_OTHER,
            "login_as({username}) failed with status {}",
            resp.status()
        );
        let session_cookie = extract_set_cookie(&resp, SESSION_COOKIE_NAME)
            .expect("session cookie must be set on login");
        let signed = session_cookie
            .split(';')
            .next()
            .unwrap()
            .strip_prefix(&format!("{SESSION_COOKIE_NAME}="))
            .unwrap();
        let sess = self
            .state
            .sessions
            .lookup(signed)
            .await
            .expect("session must exist after login");
        (
            session_cookie.split(';').next().unwrap().to_string(),
            sess.csrf_token,
        )
    }

    pub async fn fetch_login_csrf(&self) -> (String, String) {
        let resp = self.get("/login", None).await;
        assert_eq!(resp.status(), StatusCode::OK);
        let cookie = extract_set_cookie(&resp, "dse_csrf")
            .expect("dse_csrf cookie missing on GET /login")
            .split(';')
            .next()
            .unwrap()
            .to_string();
        let csrf = cookie.strip_prefix("dse_csrf=").unwrap().to_string();
        (cookie, csrf)
    }

    pub async fn get(&self, uri: &str, cookie: Option<&str>) -> Response<Body> {
        let mut req = Request::builder().method("GET").uri(uri);
        if let Some(c) = cookie {
            req = req.header(header::COOKIE, c);
        }
        self.app
            .clone()
            .oneshot(req.body(Body::empty()).unwrap())
            .await
            .unwrap()
    }

    pub async fn post_form(&self, uri: &str, body: &str, cookie: Option<&str>) -> Response<Body> {
        let mut req = Request::builder()
            .method("POST")
            .uri(uri)
            .header(header::CONTENT_TYPE, "application/x-www-form-urlencoded");
        if let Some(c) = cookie {
            req = req.header(header::COOKIE, c);
        }
        self.app
            .clone()
            .oneshot(req.body(Body::from(body.to_string())).unwrap())
            .await
            .unwrap()
    }
}

pub fn extract_set_cookie(resp: &Response<Body>, name: &str) -> Option<String> {
    let prefix = format!("{name}=");
    for val in resp.headers().get_all(header::SET_COOKIE) {
        if let Ok(s) = val.to_str()
            && s.starts_with(&prefix)
        {
            return Some(s.to_string());
        }
    }
    None
}

pub async fn body_text(resp: Response<Body>) -> String {
    let bytes = resp.into_body().collect().await.unwrap().to_bytes();
    String::from_utf8_lossy(&bytes).into_owned()
}

pub fn form_encode(pairs: &[(&str, &str)]) -> String {
    pairs
        .iter()
        .map(|(k, v)| format!("{}={}", url_escape(k), url_escape(v)))
        .collect::<Vec<_>>()
        .join("&")
}

fn url_escape(s: &str) -> String {
    let mut out = String::with_capacity(s.len());
    for b in s.bytes() {
        match b {
            b'A'..=b'Z' | b'a'..=b'z' | b'0'..=b'9' | b'-' | b'_' | b'.' | b'~' => {
                out.push(b as char);
            }
            b' ' => out.push('+'),
            _ => out.push_str(&format!("%{b:02X}")),
        }
    }
    out
}
