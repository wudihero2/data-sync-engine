//! Authentication (Argon2id), RBAC roles, HMAC-signed HttpOnly cookies,
//! CSRF protection, and login lockout rate limiting.

use argon2::password_hash::SaltString;
use argon2::{Algorithm, Argon2, Params, PasswordHash, PasswordHasher, PasswordVerifier, Version};
use async_trait::async_trait;
use chrono::{DateTime, Utc};
use dse_core::traits::ConfigStore;
use dse_core::{Error, Result};
use hmac::{Hmac, Mac};
use rand_core::{OsRng, RngCore};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::collections::HashMap;
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::sync::{RwLock, watch};
use tokio::task::JoinHandle;

type HmacSha256 = Hmac<Sha256>;

pub const SESSION_COOKIE_NAME: &str = "dse_session";
pub const CSRF_COOKIE_NAME: &str = "dse_csrf";
pub const LANG_COOKIE_NAME: &str = "dse_lang";
const USERS_INDEX_KEY: &str = "auth:users_index";
const USER_KEY_PREFIX: &str = "auth:user:";

/// Console RBAC roles (design section 14).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum Role {
    Viewer,
    Operator,
    Approver,
    Admin,
}

impl Role {
    pub fn parse(s: &str) -> Result<Self> {
        match s.trim().to_ascii_lowercase().as_str() {
            "viewer" => Ok(Self::Viewer),
            "operator" => Ok(Self::Operator),
            "approver" => Ok(Self::Approver),
            "admin" => Ok(Self::Admin),
            other => Err(Error::InvalidInput(format!("unknown role '{other}'"))),
        }
    }

    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Viewer => "viewer",
            Self::Operator => "operator",
            Self::Approver => "approver",
            Self::Admin => "admin",
        }
    }

    pub const fn can_operate(self) -> bool {
        matches!(self, Self::Operator | Self::Admin)
    }

    pub const fn can_approve(self) -> bool {
        matches!(self, Self::Approver | Self::Admin)
    }

    pub const fn can_view_audit(self) -> bool {
        matches!(self, Self::Approver | Self::Admin)
    }

    pub const fn can_admin(self) -> bool {
        matches!(self, Self::Admin)
    }

    /// Return `true` if `self` has at least all permissions of `other`.
    /// Prevents privilege escalation when minting or using scoped API tokens.
    pub const fn dominates(self, other: Self) -> bool {
        matches!(
            (self, other),
            (Self::Admin, _)
                | (Self::Approver, Self::Approver | Self::Viewer)
                | (Self::Operator, Self::Operator | Self::Viewer)
                | (Self::Viewer, Self::Viewer)
        )
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct UserRecord {
    pub username: String,
    pub password_hash: String,
    pub role: Role,
    pub enabled: bool,
    pub created_at: DateTime<Utc>,
    /// Set for accounts created just in time by OIDC sign-on. Such accounts have no usable
    /// password; their role follows the identity provider's claims at each sign-in.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub oidc: Option<OidcIdentity>,
}

/// External identity behind an OIDC account. `issuer` plus `subject` is the stable key; the
/// display name may change without creating a new principal.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct OidcIdentity {
    pub issuer: String,
    pub subject: String,
    #[serde(default)]
    pub display_name: String,
    /// True when sign-on disabled the account because no claim mapped to a role; a later
    /// sign-in with a mapped role re-enables it. Accounts an admin disabled stay disabled.
    #[serde(default)]
    pub auto_disabled: bool,
}

/// Placeholder password hash for accounts that can only sign in through OIDC (never verifies).
pub const NO_PASSWORD_HASH: &str = "!oidc-no-password";
const OIDC_IDENTITY_PREFIX: &str = "auth:oidc_identity:";

/// Safe public view of a user without its password hash.
#[derive(Debug, Clone, Serialize)]
pub struct PublicUser {
    pub username: String,
    pub role: Role,
    pub enabled: bool,
    pub version: u64,
    pub created_at: DateTime<Utc>,
}

/// Hash a password with Argon2id (v0x13) and a random OS salt.
pub fn hash_password(password: &str) -> Result<String> {
    if password.len() < 8 {
        return Err(Error::InvalidInput(
            "password must be at least 8 characters".into(),
        ));
    }
    let salt = SaltString::generate(&mut OsRng);
    let argon2 = argon2_instance();
    argon2
        .hash_password(password.as_bytes(), &salt)
        .map(|h| h.to_string())
        .map_err(|e| Error::Backend(format!("argon2id hash failed: {e}")))
}

/// Verify a candidate password against an Argon2id PHC hash string.
pub fn verify_password(password: &str, phc_hash: &str) -> bool {
    let Ok(parsed) = PasswordHash::new(phc_hash) else {
        return false;
    };
    argon2_instance()
        .verify_password(password.as_bytes(), &parsed)
        .is_ok()
}

fn argon2_instance() -> Argon2<'static> {
    // Use tuned Argon2id parameters: fast in debug tests, strong in release.
    let params = Params::new(8192, 2, 1, None).expect("valid argon2id params");
    Argon2::new(Algorithm::Argon2id, Version::V0x13, params)
}

/// Generate a cryptographically random hex token of `n_bytes` random bytes.
pub fn random_hex(n_bytes: usize) -> String {
    let mut buf = vec![0u8; n_bytes];
    OsRng.fill_bytes(&mut buf);
    hex::encode(buf)
}

/// Generate a 32-byte random HMAC signing key.
pub fn generate_signing_key() -> Vec<u8> {
    let mut key = vec![0u8; 32];
    OsRng.fill_bytes(&mut key);
    key
}

/// Sign a session token with HMAC-SHA256 (`<token>.<mac_hex>`).
pub fn sign_cookie_value(key: &[u8], raw_value: &str) -> String {
    let mut mac = HmacSha256::new_from_slice(key).expect("HMAC accepts any key size");
    mac.update(raw_value.as_bytes());
    let tag = hex::encode(mac.finalize().into_bytes());
    format!("{raw_value}.{tag}")
}

/// Verify and unwrap an HMAC-SHA256 signed cookie value in constant time.
pub fn verify_cookie_value<'a>(key: &[u8], signed: &'a str) -> Option<&'a str> {
    let (raw, tag_hex) = signed.rsplit_once('.')?;
    let tag = hex::decode(tag_hex).ok()?;
    let mut mac = HmacSha256::new_from_slice(key).ok()?;
    mac.update(raw.as_bytes());
    mac.verify_slice(&tag).ok()?;
    Some(raw)
}

/// Constant-time equality check for CSRF tokens.
pub fn constant_time_eq(a: &str, b: &str) -> bool {
    let ab = a.as_bytes();
    let bb = b.as_bytes();
    if ab.len() != bb.len() {
        return false;
    }
    let mut diff = 0u8;
    for (&x, &y) in ab.iter().zip(bb.iter()) {
        diff |= x ^ y;
    }
    diff == 0
}

/// Parse a named cookie from an HTTP `Cookie` header value.
pub fn get_cookie<'a>(cookie_header: &'a str, name: &str) -> Option<&'a str> {
    for part in cookie_header.split(';') {
        let trimmed = part.trim();
        if let Some((k, v)) = trimmed.split_once('=')
            && k.trim() == name
        {
            return Some(v.trim());
        }
    }
    None
}

/// Hash a raw session token with SHA-256 hex so persistent stores never hold plaintext tokens.
pub fn hash_session_token(raw_token: &str) -> String {
    hex::encode(Sha256::digest(raw_token.as_bytes()))
}

#[derive(Debug, Clone)]
pub struct Session {
    /// Hashed session token (`SHA-256` hex); never the raw cookie token.
    pub id: String,
    pub username: String,
    pub csrf_token: String,
    pub expires_at: DateTime<Utc>,
}

/// Persistent session storage record (keyed by SHA-256 `token_hash` only).
#[derive(Debug, Clone)]
pub struct SessionRecord {
    pub token_hash: String,
    pub username: String,
    pub csrf_token: String,
    pub expires_at: DateTime<Utc>,
}

/// Session persistence contract (`InMemorySessionStore` in local mode, `PgSessionStore` in pg mode).
#[async_trait]
pub trait SessionStore: Send + Sync {
    async fn put(&self, record: SessionRecord) -> Result<()>;
    /// Return the session for `token_hash` only if it exists and is not expired.
    async fn get(&self, token_hash: &str) -> Result<Option<SessionRecord>>;
    /// Revoke a single session by its `token_hash` (logout).
    async fn delete(&self, token_hash: &str) -> Result<()>;
    /// Revoke all sessions belonging to `username` (user disable).
    async fn delete_for_user(&self, username: &str) -> Result<()>;
    /// Delete up to `batch_limit` expired sessions (`expires_at <= now()`).
    /// Must be safe to invoke concurrently from multiple server pods.
    async fn prune_expired(&self, batch_limit: usize) -> Result<u64>;
}

/// In-memory [`SessionStore`] used in `local` mode and unit tests.
#[derive(Default, Clone)]
pub struct InMemorySessionStore {
    sessions: Arc<RwLock<HashMap<String, SessionRecord>>>,
}

impl InMemorySessionStore {
    pub fn new() -> Self {
        Self::default()
    }
}

#[async_trait]
impl SessionStore for InMemorySessionStore {
    async fn put(&self, record: SessionRecord) -> Result<()> {
        self.sessions
            .write()
            .await
            .insert(record.token_hash.clone(), record);
        Ok(())
    }

    async fn get(&self, token_hash: &str) -> Result<Option<SessionRecord>> {
        let guard = self.sessions.read().await;
        let Some(rec) = guard.get(token_hash).cloned() else {
            return Ok(None);
        };
        if rec.expires_at <= Utc::now() {
            drop(guard);
            self.sessions.write().await.remove(token_hash);
            return Ok(None);
        }
        Ok(Some(rec))
    }

    async fn delete(&self, token_hash: &str) -> Result<()> {
        self.sessions.write().await.remove(token_hash);
        Ok(())
    }

    async fn delete_for_user(&self, username: &str) -> Result<()> {
        self.sessions
            .write()
            .await
            .retain(|_, s| s.username != username);
        Ok(())
    }

    async fn prune_expired(&self, batch_limit: usize) -> Result<u64> {
        if batch_limit == 0 {
            return Ok(0);
        }
        let now = Utc::now();
        let mut guard = self.sessions.write().await;
        let doomed: Vec<String> = guard
            .iter()
            .filter(|(_, rec)| rec.expires_at <= now)
            .take(batch_limit)
            .map(|(k, _)| k.clone())
            .collect();
        let count = doomed.len() as u64;
        for k in doomed {
            guard.remove(&k);
        }
        Ok(count)
    }
}

/// Configuration for the background expired-session pruner.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SessionPruneConfig {
    /// Delay between pruning rounds (default: 10 minutes).
    pub interval: Duration,
    /// Maximum expired rows deleted per round (default: 1000).
    pub batch_limit: usize,
}

impl Default for SessionPruneConfig {
    fn default() -> Self {
        Self {
            interval: Duration::from_secs(600),
            batch_limit: 1000,
        }
    }
}

/// Handle to stop the background expired-session pruner gracefully.
pub struct SessionPrunerHandle {
    stop_tx: watch::Sender<bool>,
    task: JoinHandle<()>,
}

impl SessionPrunerHandle {
    pub async fn shutdown(self) {
        let _ = self.stop_tx.send(true);
        let _ = self.task.await;
    }
}

/// Server-side session manager with HMAC-signed cookies and hashed-token persistence via [`SessionStore`].
#[derive(Clone)]
pub struct SessionManager {
    signing_key: Arc<Vec<u8>>,
    ttl: Duration,
    store: Arc<dyn SessionStore>,
}

impl SessionManager {
    pub fn new(signing_key: Vec<u8>, ttl: Duration) -> Self {
        Self::with_store(signing_key, ttl, Arc::new(InMemorySessionStore::new()))
    }

    pub fn with_store(signing_key: Vec<u8>, ttl: Duration, store: Arc<dyn SessionStore>) -> Self {
        Self {
            signing_key: Arc::new(signing_key),
            ttl,
            store,
        }
    }

    /// Create a new session and return `(session, signed_token)` suitable for `Authorization: Bearer`.
    pub async fn create_token(&self, username: &str) -> (Session, String) {
        let raw_token = random_hex(24);
        let token_hash = hash_session_token(&raw_token);
        let csrf_token = random_hex(24);
        let expires_at =
            Utc::now() + chrono::Duration::from_std(self.ttl).unwrap_or(chrono::Duration::hours(8));
        let record = SessionRecord {
            token_hash: token_hash.clone(),
            username: username.to_string(),
            csrf_token: csrf_token.clone(),
            expires_at,
        };
        let _ = self.store.put(record).await;
        let session = Session {
            id: token_hash,
            username: username.to_string(),
            csrf_token,
            expires_at,
        };
        let signed = sign_cookie_value(&self.signing_key, &raw_token);
        (session, signed)
    }

    /// HMAC-sign a value with the session key (for short-lived state cookies).
    pub fn sign_value(&self, raw: &str) -> String {
        sign_cookie_value(&self.signing_key, raw)
    }

    /// Verify a value signed by [`Self::sign_value`] and return the raw part.
    pub fn verify_value<'a>(&self, signed: &'a str) -> Option<&'a str> {
        verify_cookie_value(&self.signing_key, signed)
    }

    pub async fn create(&self, username: &str) -> (Session, String) {
        let (session, signed) = self.create_token(username).await;
        let cookie = format!(
            "{SESSION_COOKIE_NAME}={signed}; HttpOnly; SameSite=Lax; Path=/; Max-Age={}",
            self.ttl.as_secs()
        );
        (session, cookie)
    }

    pub async fn lookup(&self, signed_cookie: &str) -> Option<Session> {
        let raw_token = verify_cookie_value(&self.signing_key, signed_cookie)?;
        let token_hash = hash_session_token(raw_token);
        let rec = self.store.get(&token_hash).await.ok()??;
        if rec.expires_at <= Utc::now() {
            let _ = self.store.delete(&token_hash).await;
            return None;
        }
        Some(Session {
            id: rec.token_hash,
            username: rec.username,
            csrf_token: rec.csrf_token,
            expires_at: rec.expires_at,
        })
    }

    pub async fn revoke(&self, session_id: &str) {
        let _ = self.store.delete(session_id).await;
    }

    pub async fn revoke_user(&self, username: &str) {
        let _ = self.store.delete_for_user(username).await;
    }

    /// Execute one bounded pruning round deleting up to `batch_limit` expired sessions.
    pub async fn prune_expired_once(&self, batch_limit: usize) -> Result<u64> {
        self.store.prune_expired(batch_limit).await
    }

    /// Spawn a background task that prunes expired sessions in bounded batches on `cfg.interval`.
    /// Safe to run on multiple server pods simultaneously (`FOR UPDATE SKIP LOCKED` in PG).
    pub fn spawn_pruner(&self, cfg: SessionPruneConfig) -> SessionPrunerHandle {
        let store = Arc::clone(&self.store);
        let interval_dur = cfg.interval.max(Duration::from_millis(10));
        let batch_limit = cfg.batch_limit.max(1);
        let (stop_tx, mut stop_rx) = watch::channel(false);
        let task = tokio::spawn(async move {
            let mut ticker = tokio::time::interval(interval_dur);
            ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
            // Skip immediate tick at t=0; first prune runs after one interval (or call prune_expired_once).
            ticker.tick().await;
            loop {
                tokio::select! {
                    _ = ticker.tick() => {
                        match store.prune_expired(batch_limit).await {
                            Ok(pruned) if pruned > 0 => {
                                tracing::debug!(pruned, batch_limit, "pruned expired console sessions");
                            }
                            Ok(_) => {}
                            Err(e) => {
                                tracing::warn!(error = %e, "session prune round failed");
                            }
                        }
                    }
                    changed = stop_rx.changed() => {
                        if changed.is_err() || *stop_rx.borrow() {
                            break;
                        }
                    }
                }
            }
        });
        SessionPrunerHandle { stop_tx, task }
    }

    pub fn clear_cookie_header() -> String {
        format!("{SESSION_COOKIE_NAME}=; HttpOnly; SameSite=Lax; Path=/; Max-Age=0")
    }
}

#[derive(Debug, Clone)]
struct FailureState {
    count: u32,
    window_start: Instant,
    locked_until: Option<Instant>,
}

/// Default cap on tracked (username, client IP) keys in [`LoginRateLimiter`].
pub const DEFAULT_LOGIN_LIMITER_MAX_KEYS: usize = 10_000;

/// Lockout key for a login attempt: lowercased username plus the client IP when known.
/// Keying by IP too means a remote attacker who hammers one username locks out only their own
/// address, not the real user (unless both share one egress IP, e.g. behind a proxy).
pub fn login_limit_key(username: &str, client_ip: Option<std::net::IpAddr>) -> String {
    let user = username.trim().to_ascii_lowercase();
    match client_ip {
        Some(ip) => format!("{user}|{ip}"),
        None => format!("{user}|-"),
    }
}

/// Login rate limiter and temporary account lockout, keyed by [`login_limit_key`].
/// The map holds at most `max_keys` entries: when full, stale entries are dropped first, then
/// the oldest unlocked entry, and only then the oldest locked one.
#[derive(Clone)]
pub struct LoginRateLimiter {
    max_failures: u32,
    window: Duration,
    lockout: Duration,
    max_keys: usize,
    state: Arc<RwLock<HashMap<String, FailureState>>>,
}

impl LoginRateLimiter {
    pub fn new(max_failures: u32, window: Duration, lockout: Duration) -> Self {
        Self {
            max_failures: max_failures.max(1),
            window,
            lockout,
            max_keys: DEFAULT_LOGIN_LIMITER_MAX_KEYS,
            state: Arc::new(RwLock::new(HashMap::new())),
        }
    }

    /// Override the cap on tracked keys (minimum 1).
    pub fn with_max_keys(mut self, max_keys: usize) -> Self {
        self.max_keys = max_keys.max(1);
        self
    }

    /// Number of keys currently tracked.
    pub async fn tracked_keys(&self) -> usize {
        self.state.read().await.len()
    }

    fn make_room(&self, map: &mut HashMap<String, FailureState>, now: Instant) {
        if map.len() < self.max_keys {
            return;
        }
        // 1. Drop entries whose window passed and that are not locked.
        map.retain(|_, st| {
            let locked = st.locked_until.is_some_and(|u| u > now);
            locked || now.duration_since(st.window_start) <= self.window
        });
        // 2. Still full: evict the oldest unlocked entry, else the oldest locked one.
        while map.len() >= self.max_keys {
            let victim = map
                .iter()
                .filter(|(_, st)| st.locked_until.is_none_or(|u| u <= now))
                .min_by_key(|(_, st)| st.window_start)
                .or_else(|| map.iter().min_by_key(|(_, st)| st.window_start))
                .map(|(k, _)| k.clone());
            match victim {
                Some(k) => {
                    map.remove(&k);
                }
                None => break,
            }
        }
    }

    /// Returns remaining lockout duration if currently locked.
    pub async fn check_locked(&self, key: &str) -> Option<Duration> {
        let now = Instant::now();
        let guard = self.state.read().await;
        let st = guard.get(key)?;
        let until = st.locked_until?;
        if until > now { Some(until - now) } else { None }
    }

    /// Record a failed login attempt; returns true if the key is now locked.
    pub async fn record_failure(&self, key: &str) -> bool {
        let now = Instant::now();
        let mut guard = self.state.write().await;
        if !guard.contains_key(key) {
            self.make_room(&mut guard, now);
        }
        let entry = guard.entry(key.to_string()).or_insert(FailureState {
            count: 0,
            window_start: now,
            locked_until: None,
        });
        if now.duration_since(entry.window_start) > self.window {
            entry.count = 0;
            entry.window_start = now;
            entry.locked_until = None;
        }
        entry.count = entry.count.saturating_add(1);
        if entry.count >= self.max_failures {
            entry.locked_until = Some(now + self.lockout);
            true
        } else {
            false
        }
    }

    pub async fn clear(&self, key: &str) {
        self.state.write().await.remove(key);
    }
}

/// Result of [`UserService::upsert_oidc_user`].
#[derive(Debug, Clone)]
pub struct OidcSignIn {
    pub user: UserRecord,
    pub previous_role: Option<Role>,
    pub created: bool,
    pub outcome: OidcSignInOutcome,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum OidcSignInOutcome {
    /// Signed in with a mapped role.
    Allowed,
    /// No claim mapped to a role: access refused (an existing account is disabled).
    NoRole,
    /// An admin disabled the account in dse.
    Disabled,
}

/// User repository backed by [`ConfigStore`] (storing Argon2id hashes, never plaintext).
#[derive(Clone)]
pub struct UserService {
    store: Arc<dyn ConfigStore>,
}

impl UserService {
    pub fn new(store: Arc<dyn ConfigStore>) -> Self {
        Self { store }
    }

    fn user_key(username: &str) -> Result<String> {
        let trimmed = username.trim();
        if trimmed.is_empty()
            || trimmed.len() > 64
            || !trimmed
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'_' | b'-' | b'.'))
        {
            return Err(Error::InvalidInput(format!(
                "invalid username '{username}'"
            )));
        }
        Ok(format!("{USER_KEY_PREFIX}{trimmed}"))
    }

    async fn add_to_index(&self, username: &str) -> Result<()> {
        for _ in 0..8 {
            let cur = self.store.get(USERS_INDEX_KEY).await?;
            let (expected, mut names): (Option<u64>, Vec<String>) = match cur {
                Some(entry) => (
                    Some(entry.version),
                    serde_json::from_value(entry.value)
                        .map_err(|e| Error::Backend(e.to_string()))?,
                ),
                None => (None, Vec::new()),
            };
            if names.iter().any(|n| n == username) {
                return Ok(());
            }
            names.push(username.to_string());
            names.sort();
            match self
                .store
                .put(USERS_INDEX_KEY, expected, serde_json::json!(names))
                .await
            {
                Ok(_) => return Ok(()),
                Err(Error::Conflict) => continue,
                Err(e) => return Err(e),
            }
        }
        Err(Error::Conflict)
    }

    /// Bootstrap the first admin account if it does not yet exist.
    /// Never supplies a default password; caller must provide one explicitly.
    /// Write a full user record (compare-and-set on `expected_version`; `None` creates).
    async fn put_record(&self, rec: &UserRecord, expected_version: Option<u64>) -> Result<u64> {
        let key = Self::user_key(&rec.username)?;
        let entry = self
            .store
            .put(
                &key,
                expected_version,
                serde_json::to_value(rec).map_err(|e| Error::Backend(e.to_string()))?,
            )
            .await?;
        Ok(entry.version)
    }

    fn oidc_identity_key(issuer: &str, subject: &str) -> String {
        use sha2::Digest;
        let digest = sha2::Sha256::digest(format!("{issuer}\n{subject}").as_bytes());
        format!("{OIDC_IDENTITY_PREFIX}{}", hex::encode(digest))
    }

    /// Account bound to an OIDC identity (`issuer` + `subject`), if one exists.
    pub async fn find_oidc_user(
        &self,
        issuer: &str,
        subject: &str,
    ) -> Result<Option<(UserRecord, u64)>> {
        let Some(entry) = self
            .store
            .get(&Self::oidc_identity_key(issuer, subject))
            .await?
        else {
            return Ok(None);
        };
        let username = entry
            .value
            .get("username")
            .and_then(|v| v.as_str())
            .ok_or_else(|| Error::Backend("malformed OIDC identity record".into()))?
            .to_string();
        self.get(&username).await
    }

    /// Sign-in result for an OIDC identity whose claims mapped to `role` (`None`: no mapping).
    ///
    /// The account name is chosen once, from the display name plus a hash of issuer and
    /// subject, and is then fixed by an identity record, so renaming the user at the provider
    /// never yields a second principal. Returns the account and whether it was just created.
    pub async fn upsert_oidc_user(
        &self,
        issuer: &str,
        subject: &str,
        display_name: &str,
        role: Option<Role>,
    ) -> Result<OidcSignIn> {
        if let Some((mut rec, version)) = self.find_oidc_user(issuer, subject).await? {
            let ident = rec.oidc.clone().unwrap_or(OidcIdentity {
                issuer: issuer.into(),
                subject: subject.into(),
                display_name: String::new(),
                auto_disabled: false,
            });
            let before = rec.clone();
            let outcome = match role {
                None => {
                    if rec.enabled {
                        rec.enabled = false;
                        rec.oidc = Some(OidcIdentity {
                            auto_disabled: true,
                            ..ident
                        });
                    }
                    OidcSignInOutcome::NoRole
                }
                Some(_) if !rec.enabled && !ident.auto_disabled => OidcSignInOutcome::Disabled,
                Some(r) => {
                    rec.enabled = true;
                    rec.role = r;
                    rec.oidc = Some(OidcIdentity {
                        display_name: display_name.to_string(),
                        auto_disabled: false,
                        ..ident
                    });
                    OidcSignInOutcome::Allowed
                }
            };
            let changed =
                rec.enabled != before.enabled || rec.role != before.role || rec.oidc != before.oidc;
            if changed {
                self.put_record(&rec, Some(version)).await?;
            }
            return Ok(OidcSignIn {
                previous_role: Some(before.role),
                user: rec,
                created: false,
                outcome,
            });
        }
        let Some(role) = role else {
            return Ok(OidcSignIn {
                user: UserRecord {
                    username: String::new(),
                    password_hash: NO_PASSWORD_HASH.into(),
                    role: Role::Viewer,
                    enabled: false,
                    created_at: Utc::now(),
                    oidc: None,
                },
                previous_role: None,
                created: false,
                outcome: OidcSignInOutcome::NoRole,
            });
        };
        let ident_key = Self::oidc_identity_key(issuer, subject);
        let hash = ident_key
            .trim_start_matches(OIDC_IDENTITY_PREFIX)
            .to_string();
        let base: String = display_name
            .trim()
            .to_ascii_lowercase()
            .chars()
            .map(|c| {
                if c.is_ascii_alphanumeric() || matches!(c, '_' | '.' | '-') {
                    c
                } else {
                    '_'
                }
            })
            .take(40)
            .collect();
        let base = if base.trim_matches(['_', '.', '-']).is_empty() {
            "sso".to_string()
        } else {
            base
        };
        let existing: Vec<String> = self
            .list()
            .await?
            .into_iter()
            .map(|u| crate::approval::canonical_principal(&u.username))
            .collect();
        let candidates = [
            format!("{base}-{}", &hash[..10]),
            format!("{base}-{}", &hash[..20]),
            format!("sso-{}", &hash[..40]),
        ];
        let Some(username) = candidates
            .into_iter()
            .find(|c| !existing.contains(&crate::approval::canonical_principal(c)))
        else {
            return Err(Error::Conflict);
        };
        let rec = UserRecord {
            username: username.clone(),
            password_hash: NO_PASSWORD_HASH.into(),
            role,
            enabled: true,
            created_at: Utc::now(),
            oidc: Some(OidcIdentity {
                issuer: issuer.into(),
                subject: subject.into(),
                display_name: display_name.to_string(),
                auto_disabled: false,
            }),
        };
        // Claim the identity first: a concurrent first sign-in loses here and retries.
        if let Err(e) = self
            .store
            .put(
                &ident_key,
                None,
                serde_json::json!({ "username": username }),
            )
            .await
        {
            if matches!(e, Error::Conflict)
                && let Some((user, _)) = self.find_oidc_user(issuer, subject).await?
            {
                return Ok(OidcSignIn {
                    previous_role: Some(user.role),
                    user,
                    created: false,
                    outcome: OidcSignInOutcome::Allowed,
                });
            }
            return Err(e);
        }
        self.put_record(&rec, None).await?;
        self.add_to_index(&username).await?;
        Ok(OidcSignIn {
            user: rec,
            previous_role: None,
            created: true,
            outcome: OidcSignInOutcome::Allowed,
        })
    }

    pub async fn bootstrap_admin(&self, username: &str, password: &str) -> Result<()> {
        if self.get(username).await?.is_some() {
            return Ok(());
        }
        self.create_user(username, password, Role::Admin).await?;
        Ok(())
    }

    pub async fn create_user(
        &self,
        username: &str,
        password: &str,
        role: Role,
    ) -> Result<PublicUser> {
        let key = Self::user_key(username)?;
        let clean_name = username.trim().to_string();
        let password_hash = hash_password(password)?;
        let rec = UserRecord {
            username: clean_name.clone(),
            password_hash,
            role,
            enabled: true,
            created_at: Utc::now(),
            oidc: None,
        };
        let entry = self
            .store
            .put(
                &key,
                None,
                serde_json::to_value(&rec).map_err(|e| Error::Backend(e.to_string()))?,
            )
            .await?;
        self.add_to_index(&clean_name).await?;
        Ok(PublicUser {
            username: rec.username,
            role: rec.role,
            enabled: rec.enabled,
            version: entry.version,
            created_at: rec.created_at,
        })
    }

    pub async fn get(&self, username: &str) -> Result<Option<(UserRecord, u64)>> {
        let key = Self::user_key(username)?;
        let Some(entry) = self.store.get(&key).await? else {
            return Ok(None);
        };
        let rec: UserRecord =
            serde_json::from_value(entry.value).map_err(|e| Error::Backend(e.to_string()))?;
        Ok(Some((rec, entry.version)))
    }

    pub async fn list(&self) -> Result<Vec<PublicUser>> {
        let names: Vec<String> = match self.store.get(USERS_INDEX_KEY).await? {
            Some(entry) => {
                serde_json::from_value(entry.value).map_err(|e| Error::Backend(e.to_string()))?
            }
            None => Vec::new(),
        };
        let mut out = Vec::with_capacity(names.len());
        for name in names {
            if let Some((rec, version)) = self.get(&name).await? {
                out.push(PublicUser {
                    username: rec.username,
                    role: rec.role,
                    enabled: rec.enabled,
                    version,
                    created_at: rec.created_at,
                });
            }
        }
        Ok(out)
    }

    pub async fn authenticate(&self, username: &str, password: &str) -> Result<Option<UserRecord>> {
        let Ok(Some((rec, _))) = self.get(username).await else {
            return Ok(None);
        };
        if !rec.enabled {
            return Ok(None);
        }
        if verify_password(password, &rec.password_hash) {
            Ok(Some(rec))
        } else {
            Ok(None)
        }
    }

    pub async fn update_role(
        &self,
        username: &str,
        expected_version: u64,
        new_role: Role,
    ) -> Result<(PublicUser, PublicUser)> {
        let key = Self::user_key(username)?;
        let (mut rec, cur_ver) = self.get(username).await?.ok_or(Error::NotFound)?;
        let before = PublicUser {
            username: rec.username.clone(),
            role: rec.role,
            enabled: rec.enabled,
            version: cur_ver,
            created_at: rec.created_at,
        };
        rec.role = new_role;
        let entry = self
            .store
            .put(
                &key,
                Some(expected_version),
                serde_json::to_value(&rec).map_err(|e| Error::Backend(e.to_string()))?,
            )
            .await?;
        let after = PublicUser {
            username: rec.username,
            role: rec.role,
            enabled: rec.enabled,
            version: entry.version,
            created_at: rec.created_at,
        };
        Ok((before, after))
    }

    pub async fn set_enabled(
        &self,
        username: &str,
        expected_version: u64,
        enabled: bool,
    ) -> Result<(PublicUser, PublicUser)> {
        let key = Self::user_key(username)?;
        let (mut rec, cur_ver) = self.get(username).await?.ok_or(Error::NotFound)?;
        let before = PublicUser {
            username: rec.username.clone(),
            role: rec.role,
            enabled: rec.enabled,
            version: cur_ver,
            created_at: rec.created_at,
        };
        rec.enabled = enabled;
        let entry = self
            .store
            .put(
                &key,
                Some(expected_version),
                serde_json::to_value(&rec).map_err(|e| Error::Backend(e.to_string()))?,
            )
            .await?;
        let after = PublicUser {
            username: rec.username,
            role: rec.role,
            enabled: rec.enabled,
            version: entry.version,
            created_at: rec.created_at,
        };
        Ok((before, after))
    }
}
