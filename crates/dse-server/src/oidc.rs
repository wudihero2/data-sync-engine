//! OpenID Connect single sign-on (authorization code flow with PKCE).
//!
//! * Discovery from the issuer URL (`/.well-known/openid-configuration`); the discovered
//!   `issuer` must equal the configured one.
//! * ID token validation: `RS256` or `ES256` signature against the provider's JWKS (keys are
//!   looked up by `kid`; an unknown `kid` triggers one JWKS refresh, rate limited, so key
//!   rotation works), `iss`, `aud` (and `azp`), `exp`/`nbf`/`iat` with clock skew, and `nonce`.
//! * Roles come from a configurable claim (`groups`, or a dotted path such as
//!   `realm_access.roles`) through an ordered value-to-role map; no match means no access.
//!
//! Provider endpoints must be `https://` unless they are on a loopback host.

use crate::auth::Role;
use base64::Engine;
use base64::engine::general_purpose::URL_SAFE_NO_PAD as B64;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use sha2::{Digest, Sha256};
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::sync::RwLock;

/// Path of the redirect URI served by dse-server.
pub const OIDC_CALLBACK_PATH: &str = "/auth/oidc/callback";
/// Path that starts the sign-on.
pub const OIDC_LOGIN_PATH: &str = "/auth/oidc/login";

/// Why a sign-on or token check failed. `code` goes into the audit result (`denied:<code>`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OidcError {
    pub code: &'static str,
    pub detail: String,
}

impl OidcError {
    fn new(code: &'static str, detail: impl Into<String>) -> Self {
        Self {
            code,
            detail: detail.into(),
        }
    }
}

impl std::fmt::Display for OidcError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}: {}", self.code, self.detail)
    }
}

pub type OidcResult<T> = std::result::Result<T, OidcError>;

/// OIDC settings (from `DSE_OIDC_*`, see [`OidcConfig::from_env_vars`]).
#[derive(Clone)]
pub struct OidcConfig {
    pub issuer: String,
    pub client_id: String,
    /// Confidential client secret (sent with HTTP Basic auth). `None` for a public client.
    pub client_secret: Option<String>,
    /// `<public URL>/auth/oidc/callback`.
    pub redirect_uri: String,
    /// `<public URL>/login`, sent to the provider's end-session endpoint.
    pub post_logout_redirect_uri: String,
    pub scopes: String,
    pub role_claim: String,
    /// Ordered `(claim value, role)` pairs; the first value present in the claim wins.
    pub role_map: Vec<(String, Role)>,
    /// Refuse local username/password sign-in.
    pub disable_local_login: bool,
    pub clock_skew: Duration,
    /// Minimum time between two JWKS fetches triggered by an unknown `kid`.
    pub jwks_min_refresh: Duration,
    /// Cached JWKS older than this is refetched before use (drops retired keys).
    pub jwks_max_age: Duration,
    /// Maximum age (`iat`) of an ID token exchanged at `POST /api/v1/tokens/self`.
    pub exchange_max_age: Duration,
}

impl std::fmt::Debug for OidcConfig {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("OidcConfig")
            .field("issuer", &self.issuer)
            .field("client_id", &self.client_id)
            .field(
                "client_secret",
                &self.client_secret.as_ref().map(|_| "<redacted>"),
            )
            .field("redirect_uri", &self.redirect_uri)
            .field("role_claim", &self.role_claim)
            .field("role_map", &self.role_map)
            .field("disable_local_login", &self.disable_local_login)
            .finish()
    }
}

impl OidcConfig {
    /// Defaults for everything except the provider and client.
    pub fn new(issuer: &str, client_id: &str, public_url: &str) -> Self {
        let base = public_url.trim().trim_end_matches('/');
        Self {
            issuer: issuer.trim().to_string(),
            client_id: client_id.trim().to_string(),
            client_secret: None,
            redirect_uri: format!("{base}{OIDC_CALLBACK_PATH}"),
            post_logout_redirect_uri: format!("{base}/login"),
            scopes: "openid profile email".into(),
            role_claim: "groups".into(),
            role_map: Vec::new(),
            disable_local_login: false,
            clock_skew: Duration::from_secs(60),
            jwks_min_refresh: Duration::from_secs(30),
            jwks_max_age: Duration::from_secs(600),
            exchange_max_age: Duration::from_secs(600),
        }
    }

    /// Parse `value=role,value=role` (order is precedence). Values may contain `=` except
    /// in the last position; the role is after the last `=`.
    pub fn parse_role_map(raw: &str) -> std::result::Result<Vec<(String, Role)>, String> {
        let mut out = Vec::new();
        for item in raw.split(',').map(str::trim).filter(|s| !s.is_empty()) {
            let (value, role) = item
                .rsplit_once('=')
                .ok_or_else(|| format!("invalid role map entry '{item}' (expected value=role)"))?;
            let value = value.trim();
            if value.is_empty() {
                return Err(format!("invalid role map entry '{item}' (empty value)"));
            }
            let role = Role::parse(role).map_err(|e| e.to_string())?;
            out.push((value.to_string(), role));
        }
        Ok(out)
    }

    /// Build from environment-style lookups. Returns `Ok(None)` when `DSE_OIDC_ISSUER` is
    /// unset. The client secret comes from `DSE_OIDC_CLIENT_SECRET` or the file named by
    /// `DSE_OIDC_CLIENT_SECRET_FILE` (in Kubernetes: a `secretKeyRef`).
    pub fn from_env_vars(
        get: impl Fn(&str) -> Option<String>,
        public_url: Option<&str>,
    ) -> std::result::Result<Option<Self>, String> {
        let get = |k: &str| {
            get(k)
                .map(|v| v.trim().to_string())
                .filter(|v| !v.is_empty())
        };
        let Some(issuer) = get("DSE_OIDC_ISSUER") else {
            return Ok(None);
        };
        let client_id = get("DSE_OIDC_CLIENT_ID")
            .ok_or("DSE_OIDC_CLIENT_ID is required when DSE_OIDC_ISSUER is set")?;
        let public_url = public_url
            .map(str::trim)
            .filter(|u| !u.is_empty())
            .ok_or("DSE_PUBLIC_URL is required for OIDC (it defines the redirect URI)")?;
        let mut cfg = Self::new(&issuer, &client_id, public_url);
        cfg.client_secret = match (
            get("DSE_OIDC_CLIENT_SECRET"),
            get("DSE_OIDC_CLIENT_SECRET_FILE"),
        ) {
            (Some(s), _) => Some(s),
            (None, Some(path)) => Some(
                std::fs::read_to_string(&path)
                    .map_err(|e| format!("cannot read DSE_OIDC_CLIENT_SECRET_FILE: {e}"))?
                    .trim()
                    .to_string(),
            ),
            (None, None) => None,
        };
        if let Some(scopes) = get("DSE_OIDC_SCOPES") {
            cfg.scopes = scopes;
        }
        if !cfg.scopes.split_whitespace().any(|s| s == "openid") {
            cfg.scopes = format!("openid {}", cfg.scopes);
        }
        if let Some(claim) = get("DSE_OIDC_ROLE_CLAIM") {
            cfg.role_claim = claim;
        }
        cfg.role_map = Self::parse_role_map(&get("DSE_OIDC_ROLE_MAP").unwrap_or_default())?;
        if cfg.role_map.is_empty() {
            return Err("DSE_OIDC_ROLE_MAP must map at least one claim value to a role".into());
        }
        cfg.disable_local_login = match get("DSE_OIDC_DISABLE_LOCAL_LOGIN").as_deref() {
            None => false,
            Some(v) => match v.to_ascii_lowercase().as_str() {
                "1" | "true" | "yes" | "on" => true,
                "0" | "false" | "no" | "off" => false,
                _ => return Err(format!("invalid DSE_OIDC_DISABLE_LOCAL_LOGIN '{v}'")),
            },
        };
        check_endpoint_url("DSE_OIDC_ISSUER", &cfg.issuer).map_err(|e| e.detail)?;
        Ok(Some(cfg))
    }
}

/// Endpoints must use TLS unless they point at a loopback host (tests, local dev).
fn check_endpoint_url(label: &str, url: &str) -> OidcResult<()> {
    let parsed = reqwest::Url::parse(url)
        .map_err(|e| OidcError::new("provider", format!("{label} '{url}' is not a URL: {e}")))?;
    match parsed.scheme() {
        "https" => Ok(()),
        "http" => {
            let host = parsed.host_str().unwrap_or("");
            let host = host.trim_start_matches('[').trim_end_matches(']');
            let loopback = host.eq_ignore_ascii_case("localhost")
                || host
                    .parse::<std::net::IpAddr>()
                    .is_ok_and(|ip| ip.is_loopback());
            if loopback {
                Ok(())
            } else {
                Err(OidcError::new(
                    "provider",
                    format!("{label} '{url}' must use https://"),
                ))
            }
        }
        other => Err(OidcError::new(
            "provider",
            format!("{label} '{url}' has unsupported scheme '{other}'"),
        )),
    }
}

/// The parts of the discovery document dse uses.
#[derive(Debug, Clone, Deserialize)]
pub struct ProviderMetadata {
    pub issuer: String,
    pub authorization_endpoint: String,
    pub token_endpoint: String,
    pub jwks_uri: String,
    #[serde(default)]
    pub end_session_endpoint: Option<String>,
}

#[derive(Debug, Clone, Deserialize)]
struct Jwk {
    kty: String,
    #[serde(default)]
    kid: Option<String>,
    #[serde(default)]
    alg: Option<String>,
    #[serde(default, rename = "use")]
    use_: Option<String>,
    #[serde(default)]
    n: Option<String>,
    #[serde(default)]
    e: Option<String>,
    #[serde(default)]
    crv: Option<String>,
    #[serde(default)]
    x: Option<String>,
    #[serde(default)]
    y: Option<String>,
}

#[derive(Default)]
struct JwksCache {
    keys: Vec<Jwk>,
    fetched_at: Option<Instant>,
}

/// Validated ID token claims dse uses.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct IdTokenClaims {
    pub iss: String,
    pub sub: String,
    #[serde(default)]
    pub preferred_username: Option<String>,
    #[serde(default)]
    pub email: Option<String>,
    #[serde(default)]
    pub name: Option<String>,
    /// All claims, for the role claim lookup.
    #[serde(skip)]
    pub raw: Value,
}

impl IdTokenClaims {
    /// Human-readable name for the account and audit (never used as the identity key).
    pub fn display_name(&self) -> String {
        self.preferred_username
            .clone()
            .or_else(|| self.email.clone())
            .or_else(|| self.name.clone())
            .unwrap_or_else(|| self.sub.clone())
    }
}

/// Per-sign-on secrets kept in a signed, short-lived cookie between `/auth/oidc/login`
/// and the callback (stateless, so any server replica can finish the flow).
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PendingLogin {
    pub state: String,
    pub nonce: String,
    pub verifier: String,
    /// Unix seconds.
    pub expires_at: i64,
}

impl PendingLogin {
    pub fn new(ttl: Duration) -> Self {
        Self {
            state: random_b64(24),
            nonce: random_b64(24),
            verifier: random_b64(32),
            expires_at: chrono::Utc::now().timestamp() + ttl.as_secs() as i64,
        }
    }

    /// S256 PKCE challenge for [`Self::verifier`].
    pub fn code_challenge(&self) -> String {
        B64.encode(Sha256::digest(self.verifier.as_bytes()))
    }

    pub fn encode(&self) -> String {
        B64.encode(serde_json::to_vec(self).unwrap_or_default())
    }

    pub fn decode(raw: &str) -> Option<Self> {
        serde_json::from_slice(&B64.decode(raw).ok()?).ok()
    }
}

fn random_b64(n: usize) -> String {
    use rand_core::RngCore;
    let mut buf = vec![0u8; n];
    rand_core::OsRng.fill_bytes(&mut buf);
    B64.encode(buf)
}

struct Inner {
    cfg: OidcConfig,
    http: reqwest::Client,
    metadata: RwLock<Option<ProviderMetadata>>,
    jwks: RwLock<JwksCache>,
}

/// OIDC relying party: discovery, code exchange and ID token validation.
#[derive(Clone)]
pub struct OidcClient {
    inner: Arc<Inner>,
}

impl OidcClient {
    pub fn new(cfg: OidcConfig) -> OidcResult<Self> {
        check_endpoint_url("issuer", &cfg.issuer)?;
        let http = reqwest::Client::builder()
            .no_proxy()
            .timeout(Duration::from_secs(10))
            .redirect(reqwest::redirect::Policy::none())
            .build()
            .map_err(|e| OidcError::new("provider", format!("HTTP client: {e}")))?;
        Ok(Self {
            inner: Arc::new(Inner {
                cfg,
                http,
                metadata: RwLock::new(None),
                jwks: RwLock::new(JwksCache::default()),
            }),
        })
    }

    pub fn config(&self) -> &OidcConfig {
        &self.inner.cfg
    }

    async fn get_json(&self, url: &str) -> OidcResult<Value> {
        let resp = self
            .inner
            .http
            .get(url)
            .send()
            .await
            .map_err(|e| OidcError::new("provider", format!("GET {url}: {e}")))?;
        if !resp.status().is_success() {
            return Err(OidcError::new(
                "provider",
                format!("GET {url}: HTTP {}", resp.status()),
            ));
        }
        resp.json()
            .await
            .map_err(|e| OidcError::new("provider", format!("GET {url}: invalid JSON: {e}")))
    }

    /// Discovery document, fetched once and cached (retried on the next call after a failure).
    pub async fn metadata(&self) -> OidcResult<ProviderMetadata> {
        if let Some(m) = self.inner.metadata.read().await.as_ref() {
            return Ok(m.clone());
        }
        let url = format!(
            "{}/.well-known/openid-configuration",
            self.inner.cfg.issuer.trim_end_matches('/')
        );
        let doc = self.get_json(&url).await?;
        let meta: ProviderMetadata = serde_json::from_value(doc)
            .map_err(|e| OidcError::new("provider", format!("discovery document: {e}")))?;
        if meta.issuer != self.inner.cfg.issuer {
            return Err(OidcError::new(
                "provider",
                format!(
                    "discovery issuer '{}' differs from configured '{}'",
                    meta.issuer, self.inner.cfg.issuer
                ),
            ));
        }
        for (label, url) in [
            ("authorization_endpoint", &meta.authorization_endpoint),
            ("token_endpoint", &meta.token_endpoint),
            ("jwks_uri", &meta.jwks_uri),
        ] {
            check_endpoint_url(label, url)?;
        }
        if let Some(end) = &meta.end_session_endpoint {
            check_endpoint_url("end_session_endpoint", end)?;
        }
        *self.inner.metadata.write().await = Some(meta.clone());
        Ok(meta)
    }

    /// Provider URL the browser is sent to.
    pub async fn authorize_url(&self, pending: &PendingLogin) -> OidcResult<String> {
        let meta = self.metadata().await?;
        let cfg = &self.inner.cfg;
        let mut url = reqwest::Url::parse(&meta.authorization_endpoint)
            .map_err(|e| OidcError::new("provider", e.to_string()))?;
        url.query_pairs_mut()
            .append_pair("response_type", "code")
            .append_pair("client_id", &cfg.client_id)
            .append_pair("redirect_uri", &cfg.redirect_uri)
            .append_pair("scope", &cfg.scopes)
            .append_pair("state", &pending.state)
            .append_pair("nonce", &pending.nonce)
            .append_pair("code_challenge", &pending.code_challenge())
            .append_pair("code_challenge_method", "S256");
        Ok(url.into())
    }

    /// Provider logout URL (RP-initiated logout), when the provider supports it.
    pub async fn end_session_url(&self) -> Option<String> {
        let meta = self.metadata().await.ok()?;
        let mut url = reqwest::Url::parse(meta.end_session_endpoint.as_deref()?).ok()?;
        url.query_pairs_mut()
            .append_pair("client_id", &self.inner.cfg.client_id)
            .append_pair(
                "post_logout_redirect_uri",
                &self.inner.cfg.post_logout_redirect_uri,
            );
        Some(url.into())
    }

    /// Exchange an authorization code (with the PKCE verifier) for an ID token.
    pub async fn exchange_code(&self, code: &str, verifier: &str) -> OidcResult<String> {
        let meta = self.metadata().await?;
        let cfg = &self.inner.cfg;
        let mut req = self.inner.http.post(&meta.token_endpoint).form(&[
            ("grant_type", "authorization_code"),
            ("code", code),
            ("redirect_uri", cfg.redirect_uri.as_str()),
            ("client_id", cfg.client_id.as_str()),
            ("code_verifier", verifier),
        ]);
        if let Some(secret) = &cfg.client_secret {
            req = req.basic_auth(&cfg.client_id, Some(secret));
        }
        let resp = req
            .send()
            .await
            .map_err(|e| OidcError::new("provider", format!("token endpoint: {e}")))?;
        let status = resp.status();
        let body: Value = resp.json().await.unwrap_or(Value::Null);
        if !status.is_success() {
            let err = body
                .get("error")
                .and_then(Value::as_str)
                .unwrap_or("unknown");
            return Err(OidcError::new(
                "code_exchange",
                format!("token endpoint HTTP {status}: {err}"),
            ));
        }
        body.get("id_token")
            .and_then(Value::as_str)
            .map(str::to_string)
            .ok_or_else(|| OidcError::new("code_exchange", "token response has no id_token"))
    }

    async fn refresh_jwks(&self) -> OidcResult<()> {
        let meta = self.metadata().await?;
        let doc = self.get_json(&meta.jwks_uri).await?;
        let keys: Vec<Jwk> = doc
            .get("keys")
            .cloned()
            .map(serde_json::from_value)
            .transpose()
            .map_err(|e| OidcError::new("provider", format!("JWKS: {e}")))?
            .unwrap_or_default();
        let mut cache = self.inner.jwks.write().await;
        cache.keys = keys;
        cache.fetched_at = Some(Instant::now());
        Ok(())
    }

    fn pick_key(keys: &[Jwk], kid: Option<&str>, alg: &str) -> Option<Jwk> {
        let want_kty = if alg == "RS256" { "RSA" } else { "EC" };
        let usable = |k: &&Jwk| {
            k.kty == want_kty
                && k.use_.as_deref().is_none_or(|u| u == "sig")
                && k.alg.as_deref().is_none_or(|a| a == alg)
        };
        match kid {
            Some(kid) => keys
                .iter()
                .filter(usable)
                .find(|k| k.kid.as_deref() == Some(kid))
                .cloned(),
            None => {
                let mut it = keys.iter().filter(usable);
                match (it.next(), it.next()) {
                    (Some(k), None) => Some(k.clone()),
                    _ => None,
                }
            }
        }
    }

    async fn key_for(&self, kid: Option<&str>, alg: &str) -> OidcResult<Jwk> {
        let cfg = &self.inner.cfg;
        {
            let cache = self.inner.jwks.read().await;
            let fresh = cache
                .fetched_at
                .is_some_and(|t| t.elapsed() < cfg.jwks_max_age);
            if fresh && let Some(k) = Self::pick_key(&cache.keys, kid, alg) {
                return Ok(k);
            }
        }
        // Unknown kid (or stale cache): refresh, but not more often than jwks_min_refresh so
        // tokens with made-up kids cannot hammer the provider.
        let may_refresh = {
            let cache = self.inner.jwks.read().await;
            cache.fetched_at.is_none_or(|t| {
                t.elapsed() >= cfg.jwks_min_refresh || t.elapsed() >= cfg.jwks_max_age
            })
        };
        if may_refresh {
            self.refresh_jwks().await?;
        }
        let cache = self.inner.jwks.read().await;
        Self::pick_key(&cache.keys, kid, alg).ok_or_else(|| {
            OidcError::new(
                "unknown_kid",
                format!("no {alg} signing key with kid {kid:?} in the provider's JWKS"),
            )
        })
    }

    /// Validate an ID token. `expected_nonce` is checked when given (sign-on flow);
    /// `max_age` limits how old `iat` may be (token exchange, where no nonce exists).
    pub async fn validate_id_token(
        &self,
        token: &str,
        expected_nonce: Option<&str>,
        max_age: Option<Duration>,
    ) -> OidcResult<IdTokenClaims> {
        let bad = |d: &str| OidcError::new("invalid_token", d.to_string());
        let mut parts = token.trim().split('.');
        let (Some(h64), Some(p64), Some(s64), None) =
            (parts.next(), parts.next(), parts.next(), parts.next())
        else {
            return Err(bad("not a compact JWS"));
        };
        let header: Value = serde_json::from_slice(&B64.decode(h64).map_err(|_| bad("header"))?)
            .map_err(|_| bad("header JSON"))?;
        let alg = header.get("alg").and_then(Value::as_str).unwrap_or("");
        if alg != "RS256" && alg != "ES256" {
            return Err(bad(&format!(
                "unsupported alg '{alg}' (RS256 or ES256 only)"
            )));
        }
        let kid = header.get("kid").and_then(Value::as_str);
        let sig = B64.decode(s64).map_err(|_| bad("signature encoding"))?;
        let key = self.key_for(kid, alg).await?;
        let signed = format!("{h64}.{p64}");
        verify_signature(&key, alg, signed.as_bytes(), &sig)?;

        let raw: Value = serde_json::from_slice(&B64.decode(p64).map_err(|_| bad("payload"))?)
            .map_err(|_| bad("payload JSON"))?;
        let mut claims: IdTokenClaims =
            serde_json::from_value(raw.clone()).map_err(|e| bad(&format!("claims: {e}")))?;
        claims.raw = raw;
        let cfg = &self.inner.cfg;

        if claims.iss != cfg.issuer {
            return Err(OidcError::new(
                "wrong_issuer",
                format!("iss '{}' is not '{}'", claims.iss, cfg.issuer),
            ));
        }
        let auds: Vec<&str> = match claims.raw.get("aud") {
            Some(Value::String(a)) => vec![a.as_str()],
            Some(Value::Array(a)) => a.iter().filter_map(Value::as_str).collect(),
            _ => Vec::new(),
        };
        if !auds.contains(&cfg.client_id.as_str()) {
            return Err(OidcError::new(
                "wrong_audience",
                format!("aud {auds:?} does not contain '{}'", cfg.client_id),
            ));
        }
        if let Some(azp) = claims.raw.get("azp").and_then(Value::as_str)
            && azp != cfg.client_id
        {
            return Err(OidcError::new(
                "wrong_audience",
                format!("azp '{azp}' is not '{}'", cfg.client_id),
            ));
        }
        if claims.sub.trim().is_empty() {
            return Err(bad("empty sub"));
        }
        let now = chrono::Utc::now().timestamp();
        let skew = cfg.clock_skew.as_secs() as i64;
        let num = |name: &str| claims.raw.get(name).and_then(Value::as_i64);
        let exp = num("exp").ok_or_else(|| bad("missing exp"))?;
        if now > exp + skew {
            return Err(OidcError::new(
                "expired",
                format!("exp {exp} is in the past"),
            ));
        }
        if let Some(nbf) = num("nbf")
            && now + skew < nbf
        {
            return Err(OidcError::new(
                "expired",
                format!("nbf {nbf} is in the future"),
            ));
        }
        let iat = num("iat").ok_or_else(|| bad("missing iat"))?;
        if let Some(max) = max_age
            && now - iat > max.as_secs() as i64 + skew
        {
            return Err(OidcError::new(
                "expired",
                format!("issued {}s ago (limit {}s)", now - iat, max.as_secs()),
            ));
        }
        if let Some(expected) = expected_nonce {
            let got = claims
                .raw
                .get("nonce")
                .and_then(Value::as_str)
                .unwrap_or("");
            if !crate::auth::constant_time_eq(got, expected) {
                return Err(OidcError::new(
                    "bad_nonce",
                    "nonce does not match this sign-on",
                ));
            }
        }
        Ok(claims)
    }

    /// Role for the claims, using the first matching `role_map` entry (`None`: no access).
    pub fn map_role(&self, claims: &IdTokenClaims) -> Option<Role> {
        let values = claim_values(&claims.raw, &self.inner.cfg.role_claim);
        self.inner
            .cfg
            .role_map
            .iter()
            .find(|(v, _)| values.iter().any(|c| c == v))
            .map(|(_, r)| *r)
    }
}

/// String values at a dotted claim path (`groups`, `realm_access.roles`); a claim whose name
/// itself contains dots is matched first.
pub fn claim_values(claims: &Value, path: &str) -> Vec<String> {
    let node = claims
        .get(path)
        .or_else(|| path.split('.').try_fold(claims, |cur, part| cur.get(part)));
    match node {
        Some(Value::String(s)) => vec![s.clone()],
        Some(Value::Array(a)) => a
            .iter()
            .filter_map(Value::as_str)
            .map(str::to_string)
            .collect(),
        _ => Vec::new(),
    }
}

fn verify_signature(key: &Jwk, alg: &str, msg: &[u8], sig: &[u8]) -> OidcResult<()> {
    use ring::signature;
    let bad_key = |d: &str| OidcError::new("invalid_token", format!("JWKS key: {d}"));
    let ok = match alg {
        "RS256" => {
            let n = B64
                .decode(key.n.as_deref().ok_or_else(|| bad_key("missing n"))?)
                .map_err(|_| bad_key("n"))?;
            let e = B64
                .decode(key.e.as_deref().ok_or_else(|| bad_key("missing e"))?)
                .map_err(|_| bad_key("e"))?;
            signature::RsaPublicKeyComponents { n: &n, e: &e }
                .verify(&signature::RSA_PKCS1_2048_8192_SHA256, msg, sig)
                .is_ok()
        }
        "ES256" => {
            if key.crv.as_deref() != Some("P-256") {
                return Err(bad_key("ES256 needs crv P-256"));
            }
            let x = B64
                .decode(key.x.as_deref().ok_or_else(|| bad_key("missing x"))?)
                .map_err(|_| bad_key("x"))?;
            let y = B64
                .decode(key.y.as_deref().ok_or_else(|| bad_key("missing y"))?)
                .map_err(|_| bad_key("y"))?;
            let mut point = Vec::with_capacity(65);
            point.push(0x04);
            point.extend_from_slice(&x);
            point.extend_from_slice(&y);
            signature::UnparsedPublicKey::new(&signature::ECDSA_P256_SHA256_FIXED, point)
                .verify(msg, sig)
                .is_ok()
        }
        _ => false,
    };
    if ok {
        Ok(())
    } else {
        Err(OidcError::new("bad_signature", "signature does not verify"))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn role_map_parsing_and_precedence() {
        let map =
            OidcConfig::parse_role_map("/dse-admins=admin, team=a=b=viewer ,ops=operator").unwrap();
        assert_eq!(map[0], ("/dse-admins".into(), Role::Admin));
        assert_eq!(map[1], ("team=a=b".into(), Role::Viewer));
        assert!(OidcConfig::parse_role_map("x=superuser").is_err());
        assert!(OidcConfig::parse_role_map("noequals").is_err());
        assert!(OidcConfig::parse_role_map("=admin").is_err());
    }

    #[test]
    fn claim_paths() {
        let c = json!({"groups": ["a", "b"], "realm_access": {"roles": ["r1"]}, "x.y": "dotted", "role": "solo"});
        assert_eq!(claim_values(&c, "groups"), vec!["a", "b"]);
        assert_eq!(claim_values(&c, "realm_access.roles"), vec!["r1"]);
        assert_eq!(claim_values(&c, "x.y"), vec!["dotted"]);
        assert_eq!(claim_values(&c, "role"), vec!["solo"]);
        assert!(claim_values(&c, "missing.path").is_empty());
    }

    #[test]
    fn env_config_requires_client_public_url_and_role_map() {
        let env = |pairs: Vec<(&'static str, &'static str)>| {
            move |k: &str| {
                pairs
                    .iter()
                    .find(|(n, _)| *n == k)
                    .map(|(_, v)| v.to_string())
            }
        };
        assert!(
            OidcConfig::from_env_vars(env(vec![]), None)
                .unwrap()
                .is_none()
        );
        let base = vec![
            ("DSE_OIDC_ISSUER", "https://sso.example.com/realms/corp"),
            ("DSE_OIDC_CLIENT_ID", "dse"),
            ("DSE_OIDC_ROLE_MAP", "/admins=admin"),
        ];
        assert!(OidcConfig::from_env_vars(env(base.clone()), None).is_err());
        let cfg = OidcConfig::from_env_vars(env(base.clone()), Some("https://dse.example.com/"))
            .unwrap()
            .unwrap();
        assert_eq!(
            cfg.redirect_uri,
            "https://dse.example.com/auth/oidc/callback"
        );
        assert!(!cfg.disable_local_login);
        let mut no_map = base.clone();
        no_map.retain(|(k, _)| *k != "DSE_OIDC_ROLE_MAP");
        assert!(OidcConfig::from_env_vars(env(no_map), Some("https://d")).is_err());
        let mut plain = base.clone();
        plain[0] = ("DSE_OIDC_ISSUER", "http://sso.example.com/realms/corp");
        assert!(
            OidcConfig::from_env_vars(env(plain), Some("https://d")).is_err(),
            "non-loopback http issuer"
        );
    }

    #[test]
    fn pending_login_round_trips_and_uses_s256() {
        let p = PendingLogin::new(Duration::from_secs(600));
        let back = PendingLogin::decode(&p.encode()).unwrap();
        assert_eq!(back.state, p.state);
        assert_eq!(
            p.code_challenge(),
            B64.encode(Sha256::digest(p.verifier.as_bytes()))
        );
        assert!(p.verifier.len() >= 43, "RFC 7636 minimum length");
    }
}
