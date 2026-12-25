//! Separate API tokens for CLI, CI, and scripts (independent of web session TTL).
//!
//! - Plaintext tokens (`dse_tok_<48-hex>`) are returned ONCE at creation and never stored.
//! - Stores persist only the SHA-256 hex digest (`token_hash`) plus `last_used_at` and `revoked_at`.
//! - Role cannot exceed the creator's role (nor the token owner's current account role at use time).
//! - Default expiry is 90 days; maximum expiry is configurable (`ApiTokenConfig::max_ttl_days`).
//! - Every create, revoke, and use under a different role than the account's own role is audited.

use crate::audit::{AuditEntry, AuditStore};
use crate::auth::{Role, hash_session_token, random_hex};
use async_trait::async_trait;
use chrono::{DateTime, Utc};
pub use dse_core::console::{ApiTokenRecord, ApiTokenStore, ApiTokenView};
use dse_core::{Error, Result};
use serde::{Deserialize, Serialize};
use serde_json::json;
use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};
use tokio::sync::RwLock;

pub const API_TOKEN_PREFIX: &str = "dse_tok_";
pub const DEFAULT_TOKEN_TTL_DAYS: u64 = 90;
pub const DEFAULT_TOKEN_MAX_TTL_DAYS: u64 = 365;

/// Configurable TTL bounds for API tokens (independent from web session TTL).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ApiTokenConfig {
    pub default_ttl_days: u64,
    pub max_ttl_days: u64,
}

impl Default for ApiTokenConfig {
    fn default() -> Self {
        Self {
            default_ttl_days: DEFAULT_TOKEN_TTL_DAYS,
            max_ttl_days: DEFAULT_TOKEN_MAX_TTL_DAYS,
        }
    }
}

/// Response returned ONCE upon creating a new API token.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CreatedApiToken {
    pub token: ApiTokenView,
    /// Plaintext bearer token shown once at creation and never persisted.
    pub plaintext: String,
}

/// In-memory [`ApiTokenStore`] used in `local` mode and unit tests.
#[derive(Default, Clone)]
pub struct InMemoryApiTokenStore {
    items: Arc<RwLock<Vec<ApiTokenRecord>>>,
}

impl InMemoryApiTokenStore {
    pub fn new() -> Self {
        Self::default()
    }
}

#[async_trait]
impl ApiTokenStore for InMemoryApiTokenStore {
    async fn insert(&self, mut record: ApiTokenRecord) -> Result<ApiTokenRecord> {
        let mut g = self.items.write().await;
        let id = g.iter().map(|r| r.id).max().unwrap_or(0) + 1;
        record.id = id;
        g.push(record.clone());
        Ok(record)
    }

    async fn list(&self) -> Result<Vec<ApiTokenRecord>> {
        let g = self.items.read().await;
        Ok(g.iter().rev().cloned().collect())
    }

    async fn get_by_id(&self, id: u64) -> Result<Option<ApiTokenRecord>> {
        let g = self.items.read().await;
        Ok(g.iter().find(|r| r.id == id).cloned())
    }

    async fn get_by_hash(&self, token_hash: &str) -> Result<Option<ApiTokenRecord>> {
        let g = self.items.read().await;
        Ok(g.iter().find(|r| r.token_hash == token_hash).cloned())
    }

    async fn touch_last_used(&self, id: u64, used_at: DateTime<Utc>) -> Result<()> {
        let mut g = self.items.write().await;
        if let Some(rec) = g.iter_mut().find(|r| r.id == id) {
            rec.last_used_at = Some(used_at);
        }
        Ok(())
    }

    async fn revoke(&self, id: u64, revoked_at: DateTime<Utc>) -> Result<ApiTokenRecord> {
        let mut g = self.items.write().await;
        let rec = g.iter_mut().find(|r| r.id == id).ok_or(Error::NotFound)?;
        if rec.revoked_at.is_none() {
            rec.revoked_at = Some(revoked_at);
        }
        Ok(rec.clone())
    }
}

/// Minimum interval between persisted `last_used_at` writes (and between role-difference audit
/// entries) for one token, so API request volume does not become store/audit write volume.
pub const TOKEN_USE_WRITE_MIN_INTERVAL: Duration = Duration::from_secs(60);

/// Upper bound on tracked tokens per throttle map; beyond it expired entries are dropped.
const THROTTLE_MAX_ENTRIES: usize = 4096;

/// Per-key "at most once per interval" gate (process-local, monotonic clock).
#[derive(Debug, Default)]
struct WriteThrottle {
    last: Mutex<HashMap<u64, Instant>>,
}

impl WriteThrottle {
    /// True when the caller may write now (and records the write).
    fn allow(&self, key: u64, now: Instant, interval: Duration) -> bool {
        let Ok(mut m) = self.last.lock() else {
            return true;
        };
        if let Some(prev) = m.get(&key)
            && now.saturating_duration_since(*prev) < interval
        {
            return false;
        }
        if m.len() >= THROTTLE_MAX_ENTRIES {
            m.retain(|_, t| now.saturating_duration_since(*t) < interval);
        }
        m.insert(key, now);
        true
    }

    /// Forget `key` so the next call writes (used when a write failed).
    fn forget(&self, key: u64) {
        if let Ok(mut m) = self.last.lock() {
            m.remove(&key);
        }
    }
}

/// High-level API token lifecycle service enforcing role caps, TTL limits, and auditing.
#[derive(Clone)]
pub struct ApiTokenService {
    store: Arc<dyn ApiTokenStore>,
    audit: Arc<dyn AuditStore>,
    cfg: ApiTokenConfig,
    touch_throttle: Arc<WriteThrottle>,
    audit_throttle: Arc<WriteThrottle>,
    write_interval: Duration,
}

impl ApiTokenService {
    pub fn new(
        store: Arc<dyn ApiTokenStore>,
        audit: Arc<dyn AuditStore>,
        cfg: ApiTokenConfig,
    ) -> Self {
        Self {
            store,
            audit,
            cfg,
            touch_throttle: Arc::default(),
            audit_throttle: Arc::default(),
            write_interval: TOKEN_USE_WRITE_MIN_INTERVAL,
        }
    }

    /// Override the per-token write throttle interval (tests).
    pub fn with_write_interval(mut self, interval: Duration) -> Self {
        self.write_interval = interval;
        self
    }

    pub fn config(&self) -> ApiTokenConfig {
        self.cfg
    }

    /// Create a new API token (admin-only in callers, role cannot exceed creator's role).
    /// Returns the plaintext token ONCE alongside its public metadata.
    pub async fn create(
        &self,
        creator: &str,
        creator_role: Role,
        owner_user: &str,
        name: &str,
        token_role: Role,
        ttl_days: Option<u64>,
    ) -> Result<CreatedApiToken> {
        if !creator_role.can_admin() {
            return Err(Error::InvalidInput(
                "creating API tokens requires admin role".into(),
            ));
        }
        self.insert_token(
            creator,
            creator_role,
            owner_user,
            name,
            token_role,
            ttl_days,
        )
        .await
    }

    /// Self-service token minting: any authenticated (enabled) user may mint a token that they
    /// own themselves, with a role no higher than their own. Only tokens whose creator is their
    /// owner may submit or approve dangerous actions, so this is how approvers and operators get
    /// API access for two-person flows.
    pub async fn create_self(
        &self,
        username: &str,
        user_role: Role,
        name: &str,
        token_role: Role,
        ttl_days: Option<u64>,
    ) -> Result<CreatedApiToken> {
        self.insert_token(username, user_role, username, name, token_role, ttl_days)
            .await
    }

    async fn insert_token(
        &self,
        creator: &str,
        creator_role: Role,
        owner_user: &str,
        name: &str,
        token_role: Role,
        ttl_days: Option<u64>,
    ) -> Result<CreatedApiToken> {
        if !creator_role.dominates(token_role) {
            return Err(Error::InvalidInput(format!(
                "token role '{}' cannot exceed creator role '{}'",
                token_role.as_str(),
                creator_role.as_str()
            )));
        }
        let clean_name = name.trim();
        if clean_name.is_empty() || clean_name.len() > 96 {
            return Err(Error::InvalidInput(
                "token name must be 1..=96 characters".into(),
            ));
        }
        let clean_owner = owner_user.trim();
        if clean_owner.is_empty() {
            return Err(Error::InvalidInput("owner_user is required".into()));
        }

        let days = ttl_days.unwrap_or(self.cfg.default_ttl_days);
        if days == 0 || days > self.cfg.max_ttl_days {
            return Err(Error::InvalidInput(format!(
                "expires_in_days must be between 1 and {}",
                self.cfg.max_ttl_days
            )));
        }

        let now = Utc::now();
        let expires_at = now + chrono::Duration::days(i64::try_from(days).unwrap_or(90));
        let plaintext = format!("{API_TOKEN_PREFIX}{}", random_hex(24));
        let token_hash = hash_session_token(&plaintext);

        let saved = self
            .store
            .insert(ApiTokenRecord {
                id: 0,
                name: clean_name.to_string(),
                token_hash,
                owner_user: clean_owner.to_string(),
                role: token_role,
                created_by: creator.to_string(),
                created_at: now,
                expires_at,
                last_used_at: None,
                revoked_at: None,
            })
            .await?;

        let view = saved.to_view(now);
        // Audit NEVER records plaintext token or token_hash.
        if let Err(e) = self
            .audit
            .append(AuditEntry {
                id: 0,
                timestamp: now,
                actor: creator.to_string(),
                role: creator_role,
                action: "token.create".into(),
                target: format!("{}#{}", saved.name, saved.id),
                before: None,
                after: Some(json!({
                    "id": saved.id,
                    "name": saved.name,
                    "owner_user": saved.owner_user,
                    "self_minted": saved.is_self_minted(),
                    "role": saved.role.as_str(),
                    "expires_at": saved.expires_at,
                })),
                result: "ok".into(),
                emergency: false,
                reason: None,
            })
            .await
        {
            // Fail closed: a token whose creation cannot be audited must not stay usable.
            let _ = self.store.revoke(saved.id, now).await;
            return Err(e);
        }

        Ok(CreatedApiToken {
            token: view,
            plaintext,
        })
    }

    pub async fn list(&self) -> Result<Vec<ApiTokenView>> {
        let now = Utc::now();
        let rows = self.store.list().await?;
        Ok(rows.into_iter().map(|r| r.to_view(now)).collect())
    }

    /// Revoke a token. Admins may revoke any token; other users only tokens they own.
    pub async fn revoke(&self, actor: &str, actor_role: Role, id: u64) -> Result<ApiTokenView> {
        let now = Utc::now();
        let existing = self.store.get_by_id(id).await?.ok_or(Error::NotFound)?;
        if !actor_role.can_admin()
            && crate::approval::canonical_principal(&existing.owner_user)
                != crate::approval::canonical_principal(actor)
        {
            return Err(Error::InvalidInput(
                "revoking another user's API token requires admin role".into(),
            ));
        }
        let before = existing.to_view(now);
        // Fail closed: audit first; without the row the token stays as it is.
        self.audit
            .append(AuditEntry {
                id: 0,
                timestamp: now,
                actor: actor.to_string(),
                role: actor_role,
                action: "token.revoke".into(),
                target: format!("{}#{}", existing.name, existing.id),
                before: Some(serde_json::to_value(&before).unwrap_or_default()),
                after: Some(json!({"revoked": true})),
                result: "ok".into(),
                emergency: false,
                reason: None,
            })
            .await?;
        let updated = self.store.revoke(id, now).await?;
        let after = updated.to_view(now);

        Ok(after)
    }

    /// Authenticate a plaintext Bearer token, updating `last_used_at` on success.
    /// Does not check whether the owner user account is enabled — callers MUST verify the user
    /// record and also call [`Self::audit_role_difference`] when `token.role != account.role`.
    pub async fn authenticate(&self, plaintext: &str) -> Result<Option<ApiTokenRecord>> {
        let trimmed = plaintext.trim();
        if !trimmed.starts_with(API_TOKEN_PREFIX) {
            return Ok(None);
        }
        let hash = hash_session_token(trimmed);
        let Some(rec) = self.store.get_by_hash(&hash).await? else {
            return Ok(None);
        };
        let now = Utc::now();
        if rec.revoked_at.is_some() || rec.expires_at <= now {
            return Ok(None);
        }
        if self
            .touch_throttle
            .allow(rec.id, Instant::now(), self.write_interval)
            && let Err(e) = self.store.touch_last_used(rec.id, now).await
        {
            self.touch_throttle.forget(rec.id);
            return Err(e);
        }
        let mut updated = rec;
        updated.last_used_at = Some(now);
        Ok(Some(updated))
    }

    /// Write an audit entry whenever an API token is used under a role that differs from its
    /// owner's account role.
    pub async fn audit_role_difference(
        &self,
        token: &ApiTokenRecord,
        account_role: Role,
        method: &str,
        path: &str,
    ) {
        if token.role == account_role {
            return;
        }
        if !self
            .audit_throttle
            .allow(token.id, Instant::now(), self.write_interval)
        {
            return;
        }
        let _ = self
            .audit
            .append(AuditEntry {
                id: 0,
                timestamp: Utc::now(),
                actor: token.owner_user.clone(),
                role: token.role,
                action: "token.use_different_role".into(),
                target: format!("{}#{}", token.name, token.id),
                before: None,
                after: Some(json!({
                    "token_id": token.id,
                    "token_name": token.name,
                    "token_role": token.role.as_str(),
                    "account_role": account_role.as_str(),
                    "method": method,
                    "path": path,
                })),
                result: "ok".into(),
                emergency: false,
                reason: None,
            })
            .await;
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::audit::InMemoryAuditStore;

    #[tokio::test]
    async fn token_create_list_auth_last_used_revoke_and_bounds() {
        let store = Arc::new(InMemoryApiTokenStore::new());
        let audit = Arc::new(InMemoryAuditStore::new());
        let svc = ApiTokenService::new(
            Arc::clone(&store) as _,
            Arc::clone(&audit) as _,
            ApiTokenConfig {
                default_ttl_days: 90,
                max_ttl_days: 180,
            },
        );

        // Non-admin cannot create
        assert!(
            svc.create("oper1", Role::Operator, "oper1", "ci", Role::Operator, None)
                .await
                .is_err()
        );
        // Exceeding max_ttl_days rejected
        assert!(
            svc.create(
                "admin1",
                Role::Admin,
                "oper1",
                "ci",
                Role::Operator,
                Some(181)
            )
            .await
            .is_err()
        );
        assert!(
            svc.create(
                "admin1",
                Role::Admin,
                "oper1",
                "ci",
                Role::Operator,
                Some(0)
            )
            .await
            .is_err()
        );

        // Create default 90-day token
        let created = svc
            .create("admin1", Role::Admin, "oper1", "ci-bot", Role::Viewer, None)
            .await
            .unwrap();
        assert!(created.plaintext.starts_with(API_TOKEN_PREFIX));
        assert_eq!(created.token.role, Role::Viewer);
        assert_eq!(created.token.status, "active");
        assert!(created.token.last_used_at.is_none());

        // Stored hash != plaintext
        let stored = store.get_by_id(created.token.id).await.unwrap().unwrap();
        assert_ne!(stored.token_hash, created.plaintext);
        assert_eq!(stored.token_hash, hash_session_token(&created.plaintext));

        // Authenticate updates last_used_at
        let authed = svc.authenticate(&created.plaintext).await.unwrap().unwrap();
        assert!(authed.last_used_at.is_some());
        let listed = svc.list().await.unwrap();
        assert_eq!(listed.len(), 1);
        assert!(listed[0].last_used_at.is_some());

        // Different role use writes audit
        svc.audit_role_difference(&authed, Role::Operator, "GET", "/api/v1/sources")
            .await;

        // Revoke disables token and writes audit
        let revoked = svc
            .revoke("admin1", Role::Admin, created.token.id)
            .await
            .unwrap();
        assert_eq!(revoked.status, "revoked");
        assert!(
            svc.authenticate(&created.plaintext)
                .await
                .unwrap()
                .is_none()
        );

        let audits = audit.list(20).await.unwrap();
        assert!(audits.iter().any(|a| a.action == "token.create"));
        assert!(
            audits
                .iter()
                .any(|a| a.action == "token.use_different_role")
        );
        assert!(audits.iter().any(|a| a.action == "token.revoke"));
        // Plaintext token NEVER appears anywhere in audit!
        let audit_json = serde_json::to_string(&audits).unwrap();
        assert!(!audit_json.contains(&created.plaintext));
    }

    /// Store that counts `touch_last_used` calls.
    struct CountingStore {
        inner: InMemoryApiTokenStore,
        touches: std::sync::atomic::AtomicUsize,
    }

    #[async_trait]
    impl ApiTokenStore for CountingStore {
        async fn insert(&self, r: ApiTokenRecord) -> Result<ApiTokenRecord> {
            self.inner.insert(r).await
        }
        async fn list(&self) -> Result<Vec<ApiTokenRecord>> {
            self.inner.list().await
        }
        async fn get_by_id(&self, id: u64) -> Result<Option<ApiTokenRecord>> {
            self.inner.get_by_id(id).await
        }
        async fn get_by_hash(&self, h: &str) -> Result<Option<ApiTokenRecord>> {
            self.inner.get_by_hash(h).await
        }
        async fn touch_last_used(&self, id: u64, at: DateTime<Utc>) -> Result<()> {
            self.touches
                .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            self.inner.touch_last_used(id, at).await
        }
        async fn revoke(&self, id: u64, at: DateTime<Utc>) -> Result<ApiTokenRecord> {
            self.inner.revoke(id, at).await
        }
    }

    async fn counting_service(
        interval: Duration,
    ) -> (
        ApiTokenService,
        Arc<CountingStore>,
        Arc<InMemoryAuditStore>,
        String,
    ) {
        let store = Arc::new(CountingStore {
            inner: InMemoryApiTokenStore::new(),
            touches: Default::default(),
        });
        let audit = Arc::new(InMemoryAuditStore::new());
        let svc = ApiTokenService::new(
            Arc::clone(&store) as _,
            Arc::clone(&audit) as _,
            ApiTokenConfig {
                default_ttl_days: 90,
                max_ttl_days: 180,
            },
        )
        .with_write_interval(interval);
        let created = svc
            .create("admin1", Role::Admin, "oper1", "bot", Role::Operator, None)
            .await
            .unwrap();
        (svc, store, audit, created.plaintext)
    }

    #[tokio::test]
    async fn hundred_api_calls_touch_last_used_at_most_once() {
        let (svc, store, _audit, plain) = counting_service(TOKEN_USE_WRITE_MIN_INTERVAL).await;
        for _ in 0..100 {
            assert!(svc.authenticate(&plain).await.unwrap().is_some());
        }
        assert_eq!(store.touches.load(std::sync::atomic::Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn touch_resumes_after_interval() {
        let (svc, store, _audit, plain) = counting_service(Duration::from_millis(30)).await;
        svc.authenticate(&plain).await.unwrap();
        svc.authenticate(&plain).await.unwrap();
        tokio::time::sleep(Duration::from_millis(60)).await;
        svc.authenticate(&plain).await.unwrap();
        assert_eq!(store.touches.load(std::sync::atomic::Ordering::SeqCst), 2);
    }

    #[tokio::test]
    async fn role_difference_audit_once_per_token_per_interval() {
        let (svc, _store, audit, plain) = counting_service(TOKEN_USE_WRITE_MIN_INTERVAL).await;
        let tok = svc.authenticate(&plain).await.unwrap().unwrap();
        for _ in 0..100 {
            svc.audit_role_difference(&tok, Role::Viewer, "GET", "/api/v1/x")
                .await;
        }
        let entries = audit.list(1000).await.unwrap();
        let n = entries
            .iter()
            .filter(|e| e.action == "token.use_different_role")
            .count();
        assert_eq!(n, 1);
    }
}
