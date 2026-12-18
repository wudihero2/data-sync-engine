//! OIDC single sign-on against an in-process mock provider on 127.0.0.1 (discovery, JWKS,
//! token endpoint with PKCE and client authentication, signed ID tokens).
mod common;

use axum::Router;
use axum::body::Body;
use axum::extract::{Form, State};
use axum::http::{HeaderMap, Request, StatusCode, header};
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use base64::Engine;
use base64::engine::general_purpose::{STANDARD, URL_SAFE_NO_PAD as B64};
use common::{TestEnv, body_text, extract_set_cookie, form_encode};
use dse_server::approval::DangerousAction;
use dse_server::{OidcClient, OidcConfig, Role, build_router};
use ring::rand::SystemRandom;
use ring::signature::{self, EcdsaKeyPair, KeyPair, RsaKeyPair};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tower::ServiceExt;

const CLIENT_ID: &str = "dse-console";
const CLIENT_SECRET: &str = "mock-client-secret";
const PUBLIC_URL: &str = "http://dse.test";

// ---------------------------------------------------------------------------
// Signing keys
// ---------------------------------------------------------------------------

enum KeyKind {
    Es(EcdsaKeyPair),
    Rsa(RsaKeyPair),
}

struct Signer {
    kid: String,
    key: KeyKind,
}

impl Signer {
    fn es256(kid: &str) -> Self {
        let rng = SystemRandom::new();
        let pkcs8 = EcdsaKeyPair::generate_pkcs8(&signature::ECDSA_P256_SHA256_FIXED_SIGNING, &rng)
            .unwrap();
        let kp = EcdsaKeyPair::from_pkcs8(
            &signature::ECDSA_P256_SHA256_FIXED_SIGNING,
            pkcs8.as_ref(),
            &rng,
        )
        .unwrap();
        Self {
            kid: kid.into(),
            key: KeyKind::Es(kp),
        }
    }

    /// RS256 with a throwaway 2048-bit test key (PKCS#1 DER in tests/fixtures; not used
    /// anywhere else).
    fn rs256(kid: &str) -> Self {
        let der = STANDARD
            .decode(include_str!("fixtures/oidc-test-rsa-pkcs1.b64").trim())
            .unwrap();
        Self {
            kid: kid.into(),
            key: KeyKind::Rsa(RsaKeyPair::from_der(&der).unwrap()),
        }
    }

    fn alg(&self) -> &'static str {
        match self.key {
            KeyKind::Es(_) => "ES256",
            KeyKind::Rsa(_) => "RS256",
        }
    }

    fn jwk(&self) -> Value {
        match &self.key {
            KeyKind::Es(kp) => {
                let p = kp.public_key().as_ref();
                json!({"kty": "EC", "crv": "P-256", "kid": self.kid, "use": "sig", "alg": "ES256",
                       "x": B64.encode(&p[1..33]), "y": B64.encode(&p[33..65])})
            }
            KeyKind::Rsa(kp) => {
                let c = signature::RsaPublicKeyComponents::<Vec<u8>>::from(kp.public());
                json!({"kty": "RSA", "kid": self.kid, "use": "sig", "alg": "RS256",
                       "n": B64.encode(&c.n), "e": B64.encode(&c.e)})
            }
        }
    }

    fn sign_with_header(&self, header: &Value, claims: &Value) -> String {
        let input = format!(
            "{}.{}",
            B64.encode(header.to_string()),
            B64.encode(claims.to_string())
        );
        let rng = SystemRandom::new();
        let sig = match &self.key {
            KeyKind::Es(kp) => kp.sign(&rng, input.as_bytes()).unwrap().as_ref().to_vec(),
            KeyKind::Rsa(kp) => {
                let mut sig = vec![0u8; kp.public().modulus_len()];
                kp.sign(
                    &signature::RSA_PKCS1_SHA256,
                    &rng,
                    input.as_bytes(),
                    &mut sig,
                )
                .unwrap();
                sig
            }
        };
        format!("{input}.{}", B64.encode(sig))
    }

    fn sign(&self, claims: &Value) -> String {
        self.sign_with_header(
            &json!({"alg": self.alg(), "kid": self.kid, "typ": "JWT"}),
            claims,
        )
    }
}

// ---------------------------------------------------------------------------
// Mock provider
// ---------------------------------------------------------------------------

#[derive(Default)]
struct MockState {
    jwks: Vec<Value>,
    /// code -> (id_token, PKCE challenge)
    codes: HashMap<String, (String, String)>,
    jwks_fetches: usize,
    token_requests: usize,
}

#[derive(Clone)]
struct Mock {
    issuer: String,
    st: Arc<Mutex<MockState>>,
}

async fn discovery(State(m): State<Mock>) -> Response {
    let i = &m.issuer;
    axum::Json(json!({
        "issuer": i,
        "authorization_endpoint": format!("{i}/auth"),
        "token_endpoint": format!("{i}/token"),
        "jwks_uri": format!("{i}/jwks"),
        "end_session_endpoint": format!("{i}/logout"),
    }))
    .into_response()
}

async fn jwks(State(m): State<Mock>) -> Response {
    let mut st = m.st.lock().unwrap();
    st.jwks_fetches += 1;
    axum::Json(json!({ "keys": st.jwks })).into_response()
}

async fn token(
    State(m): State<Mock>,
    headers: HeaderMap,
    Form(form): Form<HashMap<String, String>>,
) -> Response {
    let err = |e: &str| (StatusCode::BAD_REQUEST, axum::Json(json!({"error": e}))).into_response();
    let mut st = m.st.lock().unwrap();
    st.token_requests += 1;
    let expected_auth = format!(
        "Basic {}",
        STANDARD.encode(format!("{CLIENT_ID}:{CLIENT_SECRET}"))
    );
    if headers
        .get(header::AUTHORIZATION)
        .and_then(|v| v.to_str().ok())
        != Some(expected_auth.as_str())
    {
        return (
            StatusCode::UNAUTHORIZED,
            axum::Json(json!({"error": "invalid_client"})),
        )
            .into_response();
    }
    if form.get("grant_type").map(String::as_str) != Some("authorization_code")
        || form.get("redirect_uri").map(String::as_str)
            != Some(&format!("{PUBLIC_URL}/auth/oidc/callback"))
    {
        return err("invalid_request");
    }
    let Some((id_token, challenge)) = form.get("code").and_then(|c| st.codes.remove(c)) else {
        return err("invalid_grant");
    };
    let verifier = form.get("code_verifier").cloned().unwrap_or_default();
    if B64.encode(Sha256::digest(verifier.as_bytes())) != challenge {
        return err("invalid_grant");
    }
    axum::Json(json!({"id_token": id_token, "access_token": "at", "token_type": "Bearer"}))
        .into_response()
}

impl Mock {
    async fn start(keys: &[&Signer]) -> Self {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let issuer = format!("http://{}/realms/test", listener.local_addr().unwrap());
        let st = Arc::new(Mutex::new(MockState {
            jwks: keys.iter().map(|k| k.jwk()).collect(),
            ..Default::default()
        }));
        let mock = Mock { issuer, st };
        let app = Router::new()
            .route(
                "/realms/test/.well-known/openid-configuration",
                get(discovery),
            )
            .route("/realms/test/jwks", get(jwks))
            .route("/realms/test/token", post(token))
            .with_state(mock.clone());
        tokio::spawn(async move {
            let _ = axum::serve(listener, app).await;
        });
        mock
    }

    fn set_keys(&self, keys: &[&Signer]) {
        self.st.lock().unwrap().jwks = keys.iter().map(|k| k.jwk()).collect();
    }

    fn jwks_fetches(&self) -> usize {
        self.st.lock().unwrap().jwks_fetches
    }

    fn add_code(&self, id_token: String, challenge: &str) -> String {
        let mut st = self.st.lock().unwrap();
        let code = format!("code-{}", st.codes.len() + st.token_requests + 1);
        st.codes
            .insert(code.clone(), (id_token, challenge.to_string()));
        code
    }

    fn config(&self) -> OidcConfig {
        let mut cfg = OidcConfig::new(&self.issuer, CLIENT_ID, PUBLIC_URL);
        cfg.client_secret = Some(CLIENT_SECRET.into());
        cfg.role_map = vec![
            ("/dse-admins".into(), Role::Admin),
            ("/dse-approvers".into(), Role::Approver),
            ("/dse-operators".into(), Role::Operator),
        ];
        cfg.jwks_min_refresh = Duration::ZERO;
        cfg
    }
}

/// Edits test claims before signing.
type Mutator = Box<dyn Fn(&mut Value) + Send>;

async fn env_with(cfg: OidcConfig) -> TestEnv {
    let mut env = TestEnv::new().await;
    env.state = env.state.clone().with_oidc(OidcClient::new(cfg).unwrap());
    env.app = build_router(env.state.clone());
    env
}

// ---------------------------------------------------------------------------
// Browser side of the flow
// ---------------------------------------------------------------------------

struct Flow {
    cookie: String,
    state: String,
    nonce: String,
    challenge: String,
    authorize_url: reqwest::Url,
}

async fn start_flow(env: &TestEnv) -> Flow {
    let resp = env.get("/auth/oidc/login", None).await;
    assert_eq!(resp.status(), StatusCode::SEE_OTHER);
    let loc = resp.headers()[header::LOCATION]
        .to_str()
        .unwrap()
        .to_string();
    let cookie = extract_set_cookie(&resp, "dse_oidc")
        .unwrap()
        .split(';')
        .next()
        .unwrap()
        .to_string();
    let url = reqwest::Url::parse(&loc).unwrap();
    let q: HashMap<String, String> = url.query_pairs().into_owned().collect();
    Flow {
        cookie,
        state: q["state"].clone(),
        nonce: q["nonce"].clone(),
        challenge: q["code_challenge"].clone(),
        authorize_url: url,
    }
}

fn claims(mock: &Mock, flow: &Flow, sub: &str, groups: &[&str]) -> Value {
    let now = chrono::Utc::now().timestamp();
    json!({
        "iss": mock.issuer, "aud": CLIENT_ID, "azp": CLIENT_ID, "sub": sub,
        "exp": now + 300, "iat": now, "nonce": flow.nonce,
        "groups": groups, "preferred_username": "Alice Smith",
    })
}

async fn finish_flow(env: &TestEnv, mock: &Mock, flow: &Flow, id_token: String) -> Response {
    let code = mock.add_code(id_token, &flow.challenge);
    env.get(
        &format!("/auth/oidc/callback?code={code}&state={}", flow.state),
        Some(&flow.cookie),
    )
    .await
}

fn session_cookie(resp: &Response) -> Option<String> {
    extract_set_cookie(resp, "dse_session")
        .filter(|c| !c.starts_with("dse_session=;"))
        .map(|c| c.split(';').next().unwrap().to_string())
}

async fn audit_results(env: &TestEnv, action: &str) -> Vec<String> {
    env.state
        .audit
        .list(500)
        .await
        .unwrap()
        .into_iter()
        .filter(|e| e.action == action)
        .map(|e| e.result)
        .collect()
}

async fn sign_in(env: &TestEnv, mock: &Mock, key: &Signer, sub: &str, groups: &[&str]) -> Response {
    let flow = start_flow(env).await;
    let token = key.sign(&claims(mock, &flow, sub, groups));
    finish_flow(env, mock, &flow, token).await
}

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

#[tokio::test]
async fn sso_sign_in_uses_pkce_and_creates_a_stable_jit_account() {
    let key = Signer::es256("k1");
    let mock = Mock::start(&[&key]).await;
    let env = env_with(mock.config()).await;

    let flow = start_flow(&env).await;
    let q: HashMap<String, String> = flow.authorize_url.query_pairs().into_owned().collect();
    assert!(
        flow.authorize_url
            .as_str()
            .starts_with(&format!("{}/auth?", mock.issuer))
    );
    assert_eq!(q["response_type"], "code");
    assert_eq!(q["client_id"], CLIENT_ID);
    assert_eq!(q["code_challenge_method"], "S256");
    assert_eq!(q["redirect_uri"], "http://dse.test/auth/oidc/callback");
    assert!(q["scope"].split(' ').any(|s| s == "openid"));

    let token = key.sign(&claims(&mock, &flow, "sub-alice", &["/dse-admins"]));
    let resp = finish_flow(&env, &mock, &flow, token).await;
    assert_eq!(
        resp.status(),
        StatusCode::SEE_OTHER,
        "{}",
        body_text(resp).await
    );
    assert_eq!(resp.headers()[header::LOCATION], "/");
    let cookie = session_cookie(&resp).expect("session cookie");
    assert_eq!(env.get("/", Some(&cookie)).await.status(), StatusCode::OK);

    let (user, _) = env
        .state
        .users
        .find_oidc_user(&mock.issuer, "sub-alice")
        .await
        .unwrap()
        .unwrap();
    assert!(
        user.username.starts_with("alice_smith-"),
        "{}",
        user.username
    );
    assert_eq!(user.role, Role::Admin);
    // No usable password: local sign-in as this account is impossible.
    assert!(
        env.state
            .users
            .authenticate(&user.username, "")
            .await
            .unwrap()
            .is_none()
    );
    assert_eq!(audit_results(&env, "user.create").await, vec!["ok"]);
    assert_eq!(audit_results(&env, "auth.oidc.login").await, vec!["ok"]);

    // Renamed at the provider and moved to approvers: same principal, new role.
    let flow = start_flow(&env).await;
    let mut c = claims(&mock, &flow, "sub-alice", &["/dse-approvers"]);
    c["preferred_username"] = json!("alice.renamed");
    let resp = finish_flow(&env, &mock, &flow, key.sign(&c)).await;
    assert_eq!(resp.status(), StatusCode::SEE_OTHER);
    let (again, _) = env
        .state
        .users
        .find_oidc_user(&mock.issuer, "sub-alice")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(again.username, user.username);
    assert_eq!(again.role, Role::Approver);
    assert_eq!(audit_results(&env, "user.role").await, vec!["ok"]);
    assert_eq!(audit_results(&env, "user.create").await.len(), 1);

    // A different subject with the same display name is a different principal.
    let resp = sign_in(&env, &mock, &key, "sub-other", &["/dse-operators"]).await;
    assert_eq!(resp.status(), StatusCode::SEE_OTHER);
    let (other, _) = env
        .state
        .users
        .find_oidc_user(&mock.issuer, "sub-other")
        .await
        .unwrap()
        .unwrap();
    assert_ne!(other.username, user.username);
}

/// The SSO account is one principal: it cannot approve its own request, in any spelling.
#[tokio::test]
async fn sso_principal_cannot_approve_its_own_request() {
    let key = Signer::es256("k1");
    let mock = Mock::start(&[&key]).await;
    let env = env_with(mock.config()).await;
    sign_in(&env, &mock, &key, "sub-boss", &["/dse-admins"]).await;
    let (user, _) = env
        .state
        .users
        .find_oidc_user(&mock.issuer, "sub-boss")
        .await
        .unwrap()
        .unwrap();
    let req = env
        .state
        .approvals
        .request(
            &user.username,
            Role::Admin,
            DangerousAction::Purge,
            "orders",
            json!({"target": "log", "retention_days": 7}),
            "cleanup",
        )
        .await
        .unwrap();
    for actor in [user.username.clone(), user.username.to_uppercase()] {
        let err = env
            .state
            .approvals
            .approve_and_execute(&actor, Role::Admin, req.id, None)
            .await
            .unwrap_err();
        assert!(err.to_string().contains("two-person"), "{err}");
    }
}

#[tokio::test]
async fn invalid_id_tokens_are_refused() {
    let key = Signer::es256("k1");
    let stranger = Signer::es256("k1"); // same kid, different key
    let mock = Mock::start(&[&key]).await;
    let env = env_with(mock.config()).await;
    let now = chrono::Utc::now().timestamp();

    let cases: Vec<(&str, Mutator, &str)> = vec![
        (
            "wrong_audience",
            Box::new(|c| c["aud"] = json!("someone-else")),
            "k1",
        ),
        (
            "wrong_audience",
            Box::new(|c| c["azp"] = json!("someone-else")),
            "k1",
        ),
        (
            "expired",
            Box::new(move |c| c["exp"] = json!(now - 600)),
            "k1",
        ),
        (
            "expired",
            Box::new(move |c| c["nbf"] = json!(now + 600)),
            "k1",
        ),
        (
            "bad_nonce",
            Box::new(|c| c["nonce"] = json!("not-the-nonce")),
            "k1",
        ),
        (
            "bad_nonce",
            Box::new(|c| {
                c.as_object_mut().unwrap().remove("nonce");
            }),
            "k1",
        ),
        (
            "wrong_issuer",
            Box::new(|c| c["iss"] = json!("https://evil.example/realms/test")),
            "k1",
        ),
        ("unknown_kid", Box::new(|_| {}), "k-unknown"),
        ("bad_signature", Box::new(|_| {}), "stranger"),
    ];
    let mut expected = Vec::new();
    for (code, mutate, signer) in cases {
        let flow = start_flow(&env).await;
        let mut c = claims(&mock, &flow, "sub-x", &["/dse-admins"]);
        mutate(&mut c);
        let token = match signer {
            "k1" => key.sign(&c),
            "stranger" => stranger.sign(&c),
            kid => key.sign_with_header(&json!({"alg": "ES256", "kid": kid}), &c),
        };
        let resp = finish_flow(&env, &mock, &flow, token).await;
        assert_eq!(resp.status(), StatusCode::UNAUTHORIZED, "{code}");
        assert!(session_cookie(&resp).is_none(), "{code}: no session");
        expected.push(format!("denied:{code}"));
    }
    // Algorithms other than RS256/ES256 (none, HS256) are refused outright.
    for alg in ["none", "HS256"] {
        let flow = start_flow(&env).await;
        let c = claims(&mock, &flow, "sub-x", &["/dse-admins"]);
        let token = key.sign_with_header(&json!({"alg": alg, "kid": "k1"}), &c);
        let resp = finish_flow(&env, &mock, &flow, token).await;
        assert_eq!(resp.status(), StatusCode::UNAUTHORIZED, "{alg}");
        expected.push("denied:invalid_token".into());
    }
    let mut got = audit_results(&env, "auth.oidc.login").await;
    got.reverse(); // audit list is newest first
    assert_eq!(got, expected);
    assert!(
        env.state
            .users
            .find_oidc_user(&mock.issuer, "sub-x")
            .await
            .unwrap()
            .is_none()
    );
}

/// Keys rotate at the provider: a token with a new kid triggers one JWKS refresh and
/// verifies; the retired key stops working once the cache has been refreshed.
#[tokio::test]
async fn rotated_signing_keys_are_picked_up_and_retired_keys_refused() {
    let old = Signer::es256("2026-old");
    let new = Signer::rs256("2027-new");
    let mock = Mock::start(&[&old]).await;
    let env = env_with(mock.config()).await;

    assert_eq!(
        sign_in(&env, &mock, &old, "sub-r", &["/dse-admins"])
            .await
            .status(),
        StatusCode::SEE_OTHER
    );
    assert_eq!(mock.jwks_fetches(), 1);

    mock.set_keys(&[&new]);
    let resp = sign_in(&env, &mock, &new, "sub-r", &["/dse-admins"]).await;
    assert_eq!(
        resp.status(),
        StatusCode::SEE_OTHER,
        "RS256 token with the new kid"
    );
    assert_eq!(
        mock.jwks_fetches(),
        2,
        "unknown kid refreshed the JWKS once"
    );

    let resp = sign_in(&env, &mock, &old, "sub-r", &["/dse-admins"]).await;
    assert_eq!(resp.status(), StatusCode::UNAUTHORIZED, "retired key");
    assert_eq!(
        audit_results(&env, "auth.oidc.login").await[0],
        "denied:unknown_kid"
    );
}

/// Tokens with made-up kids cannot make dse hammer the provider's JWKS endpoint.
#[tokio::test]
async fn unknown_kid_refreshes_are_rate_limited() {
    let key = Signer::es256("k1");
    let mock = Mock::start(&[&key]).await;
    let mut cfg = mock.config();
    cfg.jwks_min_refresh = Duration::from_secs(30);
    let env = env_with(cfg).await;
    assert_eq!(
        sign_in(&env, &mock, &key, "s", &["/dse-admins"])
            .await
            .status(),
        StatusCode::SEE_OTHER
    );
    for _ in 0..3 {
        let flow = start_flow(&env).await;
        let c = claims(&mock, &flow, "s", &["/dse-admins"]);
        let token = key.sign_with_header(&json!({"alg": "ES256", "kid": "bogus"}), &c);
        assert_eq!(
            finish_flow(&env, &mock, &flow, token).await.status(),
            StatusCode::UNAUTHORIZED
        );
    }
    assert_eq!(mock.jwks_fetches(), 1);
}

#[tokio::test]
async fn identities_without_a_mapped_role_get_no_access() {
    let key = Signer::es256("k1");
    let mock = Mock::start(&[&key]).await;
    let env = env_with(mock.config()).await;

    // New identity, no mapped group: refused, no account.
    let resp = sign_in(&env, &mock, &key, "sub-n", &["/unrelated"]).await;
    assert_eq!(resp.status(), StatusCode::FORBIDDEN);
    assert!(session_cookie(&resp).is_none());
    assert!(
        env.state
            .users
            .find_oidc_user(&mock.issuer, "sub-n")
            .await
            .unwrap()
            .is_none()
    );
    assert_eq!(
        audit_results(&env, "auth.oidc.login").await,
        vec!["denied:no_role"]
    );

    // Existing account loses its group: refused, account disabled and sessions revoked.
    let resp = sign_in(&env, &mock, &key, "sub-m", &["/dse-operators"]).await;
    let cookie = session_cookie(&resp).unwrap();
    let resp = sign_in(&env, &mock, &key, "sub-m", &[]).await;
    assert_eq!(resp.status(), StatusCode::FORBIDDEN);
    let (user, _) = env
        .state
        .users
        .find_oidc_user(&mock.issuer, "sub-m")
        .await
        .unwrap()
        .unwrap();
    assert!(!user.enabled);
    assert_eq!(
        env.get("/", Some(&cookie)).await.status(),
        StatusCode::SEE_OTHER,
        "old session revoked"
    );

    // The group comes back: the account is enabled again.
    let resp = sign_in(&env, &mock, &key, "sub-m", &["/dse-operators"]).await;
    assert_eq!(resp.status(), StatusCode::SEE_OTHER);

    // An admin disables the account in dse: sign-on does not re-enable it.
    let (user, v) = env
        .state
        .users
        .find_oidc_user(&mock.issuer, "sub-m")
        .await
        .unwrap()
        .unwrap();
    env.state
        .users
        .set_enabled(&user.username, v, false)
        .await
        .unwrap();
    let resp = sign_in(&env, &mock, &key, "sub-m", &["/dse-operators"]).await;
    assert_eq!(resp.status(), StatusCode::FORBIDDEN);
    assert_eq!(
        audit_results(&env, "auth.oidc.login").await[0],
        "denied:disabled"
    );
}

#[tokio::test]
async fn callback_requires_the_browser_that_started_the_flow() {
    let key = Signer::es256("k1");
    let mock = Mock::start(&[&key]).await;
    let env = env_with(mock.config()).await;
    let flow = start_flow(&env).await;
    let token = key.sign(&claims(&mock, &flow, "s", &["/dse-admins"]));
    let code = mock.add_code(token, &flow.challenge);

    // No flow cookie, wrong state, tampered cookie.
    let no_cookie = env
        .get(
            &format!("/auth/oidc/callback?code={code}&state={}", flow.state),
            None,
        )
        .await;
    assert_eq!(no_cookie.status(), StatusCode::BAD_REQUEST);
    let wrong_state = env
        .get(
            &format!("/auth/oidc/callback?code={code}&state=forged"),
            Some(&flow.cookie),
        )
        .await;
    assert_eq!(wrong_state.status(), StatusCode::BAD_REQUEST);
    let tampered = format!("{}x", flow.cookie);
    let resp = env
        .get(
            &format!("/auth/oidc/callback?code={code}&state={}", flow.state),
            Some(&tampered),
        )
        .await;
    assert_eq!(resp.status(), StatusCode::BAD_REQUEST);
    // A flow cookie from another sign-on has another PKCE verifier: the provider refuses.
    let other = start_flow(&env).await;
    let resp = env
        .get(
            &format!("/auth/oidc/callback?code={code}&state={}", other.state),
            Some(&other.cookie),
        )
        .await;
    assert_eq!(resp.status(), StatusCode::UNAUTHORIZED);
    let results = audit_results(&env, "auth.oidc.login").await;
    assert_eq!(results[0], "denied:code_exchange");
    assert_eq!(
        results.iter().filter(|r| *r == "denied:bad_state").count(),
        3
    );
}

#[tokio::test]
async fn local_login_can_be_disabled() {
    let key = Signer::es256("k1");
    let mock = Mock::start(&[&key]).await;
    let open_env = env_with(mock.config()).await;
    let html = body_text(open_env.get("/login", None).await).await;
    assert!(html.contains("/auth/oidc/login") && html.contains("name=\"password\""));

    let mut cfg = mock.config();
    cfg.disable_local_login = true;
    let env = env_with(cfg).await;
    let html = body_text(env.get("/login", None).await).await;
    assert!(html.contains("/auth/oidc/login"));
    assert!(!html.contains("name=\"password\""), "no password form");

    let (login_cookie, login_csrf) = env.fetch_login_csrf().await;
    let body = form_encode(&[
        ("_csrf", &login_csrf),
        ("username", "admin1"),
        ("password", "Pass1234!"),
    ]);
    let resp = env.post_form("/login", &body, Some(&login_cookie)).await;
    assert_eq!(resp.status(), StatusCode::FORBIDDEN);
    assert!(session_cookie(&resp).is_none());

    let req = Request::builder()
        .method("POST")
        .uri("/api/v1/tokens/self")
        .header(header::CONTENT_TYPE, "application/json")
        .body(Body::from(
            json!({"username": "admin1", "password": "Pass1234!", "name": "x"}).to_string(),
        ))
        .unwrap();
    let resp = env.app.clone().oneshot(req).await.unwrap();
    assert_eq!(resp.status(), StatusCode::FORBIDDEN);
    assert!(body_text(resp).await.contains("local_login_disabled"));
}

async fn exchange(env: &TestEnv, id_token: &str) -> (StatusCode, Value) {
    let req = Request::builder()
        .method("POST")
        .uri("/api/v1/tokens/self")
        .header(header::CONTENT_TYPE, "application/json")
        .body(Body::from(
            json!({"id_token": id_token, "name": "sso-cli"}).to_string(),
        ))
        .unwrap();
    let resp = env.app.clone().oneshot(req).await.unwrap();
    let status = resp.status();
    (
        status,
        serde_json::from_str(&body_text(resp).await).unwrap_or(Value::Null),
    )
}

/// API access for SSO users: exchange a fresh ID token for a self-minted dse token.
#[tokio::test]
async fn id_tokens_can_be_exchanged_for_self_minted_api_tokens() {
    let key = Signer::es256("k1");
    let mock = Mock::start(&[&key]).await;
    let env = env_with(mock.config()).await;
    let now = chrono::Utc::now().timestamp();
    let base = json!({"iss": mock.issuer, "aud": CLIENT_ID, "sub": "sub-api", "exp": now + 300,
                      "iat": now, "groups": ["/dse-operators"], "preferred_username": "bob"});

    let (status, body) = exchange(&env, &key.sign(&base)).await;
    assert_eq!(status, StatusCode::CREATED, "{body}");
    let owner = body["token"]["owner_user"].as_str().unwrap().to_string();
    assert!(owner.starts_with("bob-"), "{owner}");
    assert_eq!(body["token"]["created_by"], owner.as_str());
    assert_eq!(body["token"]["role"], "operator");

    // The minted token is self-minted, so it may submit dangerous actions.
    let tok = body["plaintext"].as_str().unwrap();
    let req = Request::builder()
        .method("POST")
        .uri("/api/v1/approvals")
        .header(header::CONTENT_TYPE, "application/json")
        .header(header::AUTHORIZATION, format!("Bearer {tok}"))
        .body(Body::from(
            json!({"action": "purge", "target_table": "orders",
                   "params": {"target": "log", "retention_days": 7}, "reason": "x"})
            .to_string(),
        ))
        .unwrap();
    assert_eq!(
        env.app.clone().oneshot(req).await.unwrap().status(),
        StatusCode::CREATED
    );

    let mut stale = base.clone();
    stale["iat"] = json!(now - 3600);
    let (status, _) = exchange(&env, &key.sign(&stale)).await;
    assert_eq!(status, StatusCode::UNAUTHORIZED, "old ID token");
    let mut wrong_aud = base.clone();
    wrong_aud["aud"] = json!("other-client");
    let (status, _) = exchange(&env, &key.sign(&wrong_aud)).await;
    assert_eq!(status, StatusCode::UNAUTHORIZED);
    let mut no_role = base.clone();
    no_role["sub"] = json!("sub-api-2");
    no_role["groups"] = json!([]);
    let (status, _) = exchange(&env, &key.sign(&no_role)).await;
    assert_eq!(status, StatusCode::FORBIDDEN);
}

#[tokio::test]
async fn logout_ends_the_provider_session_for_sso_accounts() {
    let key = Signer::es256("k1");
    let mock = Mock::start(&[&key]).await;
    let env = env_with(mock.config()).await;
    let resp = sign_in(&env, &mock, &key, "sub-l", &["/dse-admins"]).await;
    let cookie = session_cookie(&resp).unwrap();
    let signed = cookie.strip_prefix("dse_session=").unwrap();
    let sess = env.state.sessions.lookup(signed).await.unwrap();
    let resp = env
        .post_form(
            "/logout",
            &form_encode(&[("_csrf", &sess.csrf_token)]),
            Some(&cookie),
        )
        .await;
    assert_eq!(resp.status(), StatusCode::SEE_OTHER);
    let loc = reqwest::Url::parse(resp.headers()[header::LOCATION].to_str().unwrap()).unwrap();
    assert!(
        loc.as_str()
            .starts_with(&format!("{}/logout?", mock.issuer))
    );
    let q: HashMap<String, String> = loc.query_pairs().into_owned().collect();
    assert_eq!(q["client_id"], CLIENT_ID);
    assert_eq!(q["post_logout_redirect_uri"], "http://dse.test/login");
    assert_eq!(
        env.get("/", Some(&cookie)).await.status(),
        StatusCode::SEE_OTHER
    );

    // Local accounts still go back to /login.
    let (cookie, csrf) = env.login_as("viewer1", "Pass1234!").await;
    let resp = env
        .post_form("/logout", &form_encode(&[("_csrf", &csrf)]), Some(&cookie))
        .await;
    assert_eq!(resp.headers()[header::LOCATION], "/login");
}

#[tokio::test]
async fn discovery_must_match_the_configured_issuer() {
    let key = Signer::es256("k1");
    let mock = Mock::start(&[&key]).await;
    // Discovery is fetched from the same place, but the document names a different issuer.
    let mut cfg = mock.config();
    cfg.issuer = format!("{}/", mock.issuer); // trailing slash: not the same issuer string
    let env = env_with(cfg).await;
    let resp = env.get("/auth/oidc/login", None).await;
    assert_eq!(resp.status(), StatusCode::BAD_GATEWAY);
    assert_eq!(
        audit_results(&env, "auth.oidc.login").await,
        vec!["denied:provider"]
    );
}
