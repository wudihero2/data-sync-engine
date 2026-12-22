//! Append-only audit store recording who, when, what, before/after values, and result.

use crate::metrics::Metrics;
use async_trait::async_trait;
use dse_core::Result;
pub use dse_core::console::{AuditEntry, AuditStore};
use std::sync::Arc;
use tokio::sync::RwLock;

/// Decorator that counts failed appends in `dse_audit_append_failures_total` and logs them.
/// Callers decide whether a failure blocks the operation (high-impact: yes, fail closed).
pub struct CountingAuditStore {
    inner: Arc<dyn AuditStore>,
    metrics: Arc<Metrics>,
}

impl CountingAuditStore {
    pub fn new(inner: Arc<dyn AuditStore>, metrics: Arc<Metrics>) -> Self {
        Self { inner, metrics }
    }
}

#[async_trait]
impl AuditStore for CountingAuditStore {
    async fn append(&self, entry: AuditEntry) -> Result<u64> {
        let action = entry.action.clone();
        match self.inner.append(entry).await {
            Ok(id) => Ok(id),
            Err(e) => {
                self.metrics.inc_audit_append_failure();
                tracing::error!(%action, error = %e, "audit append failed");
                Err(e)
            }
        }
    }

    async fn list(&self, limit: usize) -> Result<Vec<AuditEntry>> {
        self.inner.list(limit).await
    }

    async fn count(&self) -> Result<u64> {
        self.inner.count().await
    }
}

/// In-memory append-only implementation of [`AuditStore`].
#[derive(Default, Clone)]
pub struct InMemoryAuditStore {
    entries: Arc<RwLock<Vec<AuditEntry>>>,
}

impl InMemoryAuditStore {
    pub fn new() -> Self {
        Self::default()
    }
}

#[async_trait]
impl AuditStore for InMemoryAuditStore {
    async fn append(&self, mut entry: AuditEntry) -> Result<u64> {
        let mut guard = self.entries.write().await;
        let id = (guard.len() as u64) + 1;
        entry.id = id;
        guard.push(entry);
        Ok(id)
    }

    async fn list(&self, limit: usize) -> Result<Vec<AuditEntry>> {
        let guard = self.entries.read().await;
        let iter = guard.iter().rev();
        let out: Vec<AuditEntry> = if limit == 0 {
            iter.cloned().collect()
        } else {
            iter.take(limit).cloned().collect()
        };
        Ok(out)
    }

    async fn count(&self) -> Result<u64> {
        Ok(self.entries.read().await.len() as u64)
    }
}
