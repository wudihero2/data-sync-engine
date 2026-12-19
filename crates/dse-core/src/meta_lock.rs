//! Serialize the writes of a single-writer meta backend through a [`ConcurrencyLimiter`].
//!
//! Doris (no row locks) and S3 without conditional writes cannot arbitrate between writers:
//! two `MAX(id)+1` appends, or two read-check-write updates, can interleave and both land. In
//! pg coordination there is no leader to route those writes to, but PostgreSQL is there as a
//! lock service: every write takes the one slot of the `meta:write` scope (a short-TTL PG
//! lease), runs its read-check-write, and releases the slot. Reads are not locked.
//!
//! The lock fails closed: a write that cannot take the slot within [`MetaWriteLock::timeout`]
//! returns [`Error::Busy`], and a write still running when the slot's TTL ends is dropped and
//! returns [`Error::Busy`] too, because another writer may hold the slot by then. A write that
//! is dropped mid-way may still have landed its first statements; callers see an error and the
//! version checks of the next write catch the rest. The backends cannot be fenced, so a writer
//! frozen (GC pause, stopped VM) between its last check and its write can still land one late
//! write after its slot expired; see docs/architecture.md 6.1.
use crate::console::{
    ApiTokenRecord, ApiTokenStore, ApprovalRequest, ApprovalStatus, ApprovalStore, AuditEntry,
    AuditStore, SessionRecord, SessionStore,
};
use crate::traits::{ConcurrencyLimiter, ConfigEntry, ConfigStore};
use crate::{Error, Result};
use async_trait::async_trait;
use chrono::{DateTime, Utc};
use serde_json::Value;
use std::future::Future;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};

/// The limiter scope every serialized meta write takes, with one slot.
pub const META_WRITE_SCOPE: &str = "meta:write";

/// A one-slot lock around single-writer meta writes. Cheap to clone; share one per process.
#[derive(Clone)]
pub struct MetaWriteLock {
    limiter: Arc<dyn ConcurrencyLimiter>,
    owner: Arc<str>,
    seq: Arc<AtomicU64>,
    /// Slot lifetime; a write must finish within it.
    pub ttl: Duration,
    /// How long a write waits for the slot before failing with [`Error::Busy`].
    pub timeout: Duration,
    /// Pause between attempts to take the slot.
    pub poll: Duration,
}

impl MetaWriteLock {
    /// `owner` names this process (pod id); each write takes the slot under a unique owner
    /// derived from it, so two writes of one process also exclude each other.
    pub fn new(limiter: Arc<dyn ConcurrencyLimiter>, owner: &str) -> Self {
        Self {
            limiter,
            owner: Arc::from(owner),
            seq: Arc::new(AtomicU64::new(0)),
            ttl: Duration::from_secs(10),
            timeout: Duration::from_secs(5),
            poll: Duration::from_millis(20),
        }
    }

    pub fn with_timing(mut self, ttl: Duration, timeout: Duration, poll: Duration) -> Self {
        self.ttl = ttl;
        self.timeout = timeout;
        self.poll = poll;
        self
    }

    /// Acquire the slot, run `write`, release. Fails closed (see the module docs).
    pub async fn run<T, F>(&self, write: F) -> Result<T>
    where
        F: Future<Output = Result<T>> + Send,
        T: Send,
    {
        let owner = format!(
            "{}#{}",
            self.owner,
            self.seq.fetch_add(1, Ordering::Relaxed)
        );
        let deadline = Instant::now() + self.timeout;
        let lease = loop {
            match self
                .limiter
                .acquire(META_WRITE_SCOPE, &owner, 1, self.ttl)
                .await
            {
                Ok(Some(lease)) => break lease,
                Ok(None) => {}
                Err(e) => {
                    return Err(Error::Backend(format!(
                        "meta write lock unavailable, write refused: {e}"
                    )));
                }
            }
            if Instant::now() >= deadline {
                return Err(Error::Busy);
            }
            tokio::time::sleep(self.poll).await;
        };
        // Stop short of the TTL so the slot cannot pass to another writer while this one runs.
        let budget = self.ttl.mul_f64(0.8);
        let out = match tokio::time::timeout(budget, write).await {
            Ok(r) => r,
            Err(_) => Err(Error::Busy),
        };
        // A failed release only delays the next writer until the TTL ends.
        let _ = self.limiter.release(&lease).await;
        out
    }
}

/// [`ConfigStore`] whose `put` runs under a [`MetaWriteLock`].
pub struct LockedConfigStore {
    pub inner: Arc<dyn ConfigStore>,
    pub lock: MetaWriteLock,
}

#[async_trait]
impl ConfigStore for LockedConfigStore {
    async fn get(&self, key: &str) -> Result<Option<ConfigEntry>> {
        self.inner.get(key).await
    }
    async fn get_many(&self, keys: &[String]) -> Result<Vec<Option<ConfigEntry>>> {
        self.inner.get_many(keys).await
    }
    async fn put(&self, key: &str, expected: Option<u64>, value: Value) -> Result<ConfigEntry> {
        self.lock.run(self.inner.put(key, expected, value)).await
    }
    async fn config_version(&self) -> Result<u64> {
        self.inner.config_version().await
    }
    async fn watch(&self, after: u64, poll_interval: Duration) -> Result<u64> {
        self.inner.watch(after, poll_interval).await
    }
}

/// [`AuditStore`] whose `append` runs under a [`MetaWriteLock`].
pub struct LockedAuditStore {
    pub inner: Arc<dyn AuditStore>,
    pub lock: MetaWriteLock,
}

#[async_trait]
impl AuditStore for LockedAuditStore {
    async fn append(&self, entry: AuditEntry) -> Result<u64> {
        self.lock.run(self.inner.append(entry)).await
    }
    async fn list(&self, limit: usize) -> Result<Vec<AuditEntry>> {
        self.inner.list(limit).await
    }
    async fn count(&self) -> Result<u64> {
        self.inner.count().await
    }
}

/// [`SessionStore`] whose writes run under a [`MetaWriteLock`].
pub struct LockedSessionStore {
    pub inner: Arc<dyn SessionStore>,
    pub lock: MetaWriteLock,
}

#[async_trait]
impl SessionStore for LockedSessionStore {
    async fn put(&self, record: SessionRecord) -> Result<()> {
        self.lock.run(self.inner.put(record)).await
    }
    async fn get(&self, token_hash: &str) -> Result<Option<SessionRecord>> {
        self.inner.get(token_hash).await
    }
    async fn delete(&self, token_hash: &str) -> Result<()> {
        self.lock.run(self.inner.delete(token_hash)).await
    }
    async fn delete_for_user(&self, username: &str) -> Result<()> {
        self.lock.run(self.inner.delete_for_user(username)).await
    }
    async fn prune_expired(&self, batch_limit: usize) -> Result<u64> {
        self.lock.run(self.inner.prune_expired(batch_limit)).await
    }
}

/// [`ApiTokenStore`] whose writes run under a [`MetaWriteLock`].
pub struct LockedApiTokenStore {
    pub inner: Arc<dyn ApiTokenStore>,
    pub lock: MetaWriteLock,
}

#[async_trait]
impl ApiTokenStore for LockedApiTokenStore {
    async fn insert(&self, record: ApiTokenRecord) -> Result<ApiTokenRecord> {
        self.lock.run(self.inner.insert(record)).await
    }
    async fn list(&self) -> Result<Vec<ApiTokenRecord>> {
        self.inner.list().await
    }
    async fn get_by_id(&self, id: u64) -> Result<Option<ApiTokenRecord>> {
        self.inner.get_by_id(id).await
    }
    async fn get_by_hash(&self, token_hash: &str) -> Result<Option<ApiTokenRecord>> {
        self.inner.get_by_hash(token_hash).await
    }
    async fn touch_last_used(&self, id: u64, used_at: DateTime<Utc>) -> Result<()> {
        self.lock.run(self.inner.touch_last_used(id, used_at)).await
    }
    async fn revoke(&self, id: u64, revoked_at: DateTime<Utc>) -> Result<ApiTokenRecord> {
        self.lock.run(self.inner.revoke(id, revoked_at)).await
    }
}

/// [`ApprovalStore`] whose writes run under a [`MetaWriteLock`].
pub struct LockedApprovalStore {
    pub inner: Arc<dyn ApprovalStore>,
    pub lock: MetaWriteLock,
}

#[async_trait]
impl ApprovalStore for LockedApprovalStore {
    async fn list(&self) -> Result<Vec<ApprovalRequest>> {
        self.inner.list().await
    }
    async fn list_page(&self, before: Option<u64>, limit: usize) -> Result<Vec<ApprovalRequest>> {
        self.inner.list_page(before, limit).await
    }
    async fn get(&self, id: u64) -> Result<Option<ApprovalRequest>> {
        self.inner.get(id).await
    }
    async fn pending_count(&self) -> Result<usize> {
        self.inner.pending_count().await
    }
    async fn insert(&self, req: ApprovalRequest) -> Result<ApprovalRequest> {
        self.lock.run(self.inner.insert(req)).await
    }
    async fn transition(
        &self,
        id: u64,
        expected: ApprovalStatus,
        updated: ApprovalRequest,
    ) -> Result<ApprovalRequest> {
        self.lock
            .run(self.inner.transition(id, expected, updated))
            .await
    }
}
