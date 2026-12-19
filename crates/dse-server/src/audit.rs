//! Append-only audit store recording who, when, what, before/after values, and result.

use async_trait::async_trait;
use dse_core::Result;
pub use dse_core::console::{AuditEntry, AuditStore};
use std::sync::Arc;
use tokio::sync::RwLock;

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
