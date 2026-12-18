//! In-process mock OIDC provider (discovery, JWKS, token endpoint with PKCE and client
//! authentication) and browser-side helpers, shared by the OIDC and console acceptance tests.
#![allow(dead_code)]

use crate::common::{TestEnv, extract_set_cookie};
use axum::Router;
use axum::extract::{Form, State};
use axum::http::{HeaderMap, StatusCode, header};
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use base64::Engine;
use base64::engine::general_purpose::{STANDARD, URL_SAFE_NO_PAD as B64};
use dse_server::{OidcClient, OidcConfig, Role, build_router};
use ring::rand::SystemRandom;
use ring::signature::{self, EcdsaKeyPair, KeyPair, RsaKeyPair};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use std::time::Duration;

pub const CLIENT_ID: &str = "dse-console";
pub const CLIENT_SECRET: &str = "mock-client-secret";
pub const PUBLIC_URL: &str = "http://dse.test";

// ---------------------------------------------------------------------------
// Signing keys
// ---------------------------------------------------------------------------

pub enum KeyKind {
    Es(EcdsaKeyPair),
    Rsa(RsaKeyPair),
}

pub struct Signer {
    pub kid: String,
    key: KeyKind,
}

impl Signer {
    pub fn es256(kid: &str) -> Self {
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
    pub fn rs256(kid: &str) -> Self {
        let der = STANDARD
            .decode(include_str!("../fixtures/oidc-test-rsa-pkcs1.b64").trim())
            .unwrap();
        Self {
            kid: kid.into(),
            key: KeyKind::Rsa(RsaKeyPair::from_der(&der).unwrap()),
        }
    }

    pub fn alg(&self) -> &'static str {
        match self.key {
            KeyKind::Es(_) => "ES256",
            KeyKind::Rsa(_) => "RS256",
        }
    }

    pub fn jwk(&self) -> Value {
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

    pub fn sign_with_header(&self, header: &Value, claims: &Value) -> String {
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

    pub fn sign(&self, claims: &Value) -> String {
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
pub struct MockState {
    pub jwks: Vec<Value>,
    /// code -> (id_token, PKCE challenge)
    pub codes: HashMap<String, (String, String)>,
    pub jwks_fetches: usize,
    pub token_requests: usize,
}

#[derive(Clone)]
pub struct Mock {
    pub issuer: String,
    pub st: Arc<Mutex<MockState>>,
}

pub async fn discovery(State(m): State<Mock>) -> Response {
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

pub async fn jwks(State(m): State<Mock>) -> Response {
    let mut st = m.st.lock().unwrap();
    st.jwks_fetches += 1;
    axum::Json(json!({ "keys": st.jwks })).into_response()
}

pub async fn token(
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
    pub async fn start(keys: &[&Signer]) -> Self {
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

    pub fn set_keys(&self, keys: &[&Signer]) {
        self.st.lock().unwrap().jwks = keys.iter().map(|k| k.jwk()).collect();
    }

    pub fn jwks_fetches(&self) -> usize {
        self.st.lock().unwrap().jwks_fetches
    }

    pub fn add_code(&self, id_token: String, challenge: &str) -> String {
        let mut st = self.st.lock().unwrap();
        let code = format!("code-{}", st.codes.len() + st.token_requests + 1);
        st.codes
            .insert(code.clone(), (id_token, challenge.to_string()));
        code
    }

    pub fn config(&self) -> OidcConfig {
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
pub type Mutator = Box<dyn Fn(&mut Value) + Send>;

pub async fn env_with(cfg: OidcConfig) -> TestEnv {
    let mut env = TestEnv::new().await;
    env.state = env.state.clone().with_oidc(OidcClient::new(cfg).unwrap());
    env.app = build_router(env.state.clone());
    env
}

// ---------------------------------------------------------------------------
// Browser side of the flow
// ---------------------------------------------------------------------------

pub struct Flow {
    pub cookie: String,
    pub state: String,
    pub nonce: String,
    pub challenge: String,
    pub authorize_url: reqwest::Url,
}

pub async fn start_flow(env: &TestEnv) -> Flow {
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

pub fn claims(mock: &Mock, flow: &Flow, sub: &str, groups: &[&str]) -> Value {
    let now = chrono::Utc::now().timestamp();
    json!({
        "iss": mock.issuer, "aud": CLIENT_ID, "azp": CLIENT_ID, "sub": sub,
        "exp": now + 300, "iat": now, "nonce": flow.nonce,
        "groups": groups, "preferred_username": "Alice Smith",
    })
}

pub async fn finish_flow(env: &TestEnv, mock: &Mock, flow: &Flow, id_token: String) -> Response {
    let code = mock.add_code(id_token, &flow.challenge);
    env.get(
        &format!("/auth/oidc/callback?code={code}&state={}", flow.state),
        Some(&flow.cookie),
    )
    .await
}

pub fn session_cookie(resp: &Response) -> Option<String> {
    extract_set_cookie(resp, "dse_session")
        .filter(|c| !c.starts_with("dse_session=;"))
        .map(|c| c.split(';').next().unwrap().to_string())
}

pub async fn audit_results(env: &TestEnv, action: &str) -> Vec<String> {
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

pub async fn sign_in(
    env: &TestEnv,
    mock: &Mock,
    key: &Signer,
    sub: &str,
    groups: &[&str],
) -> Response {
    let flow = start_flow(env).await;
    let token = key.sign(&claims(mock, &flow, sub, groups));
    finish_flow(env, mock, &flow, token).await
}
