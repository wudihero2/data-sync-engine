//! Append-only audit store recording who, when, what, before/after values, and result.

use crate::auth::Role;
use async_trait::async_trait;
use chrono::{DateTime, Utc};
use dse_core::Result;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::sync::Arc;
use tokio::sync::RwLock;

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AuditEntry {
    pub id: u64,
    pub timestamp: DateTime<Utc>,
    pub actor: String,
    pub role: Role,
    pub action: String,
    pub target: String,
    pub before: Option<Value>,
    pub after: Option<Value>,
    pub result: String,
    pub emergency: bool,
    pub reason: Option<String>,
}

/// Strictly append-only audit log contract (no update or delete operations).
#[async_trait]
pub trait AuditStore: Send + Sync {
    async fn append(&self, entry: AuditEntry) -> Result<u64>;
    async fn list(&self, limit: usize) -> Result<Vec<AuditEntry>>;
    async fn count(&self) -> Result<u64>;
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
