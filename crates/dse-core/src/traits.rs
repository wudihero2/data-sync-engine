//! Object-safe async plugin contracts. Lease operations reject expired or stale
//! tokens, including renew/release; successful acquisitions increase tokens.
use crate::{FencingToken, RecordBatch, Result, Split};
use async_trait::async_trait;
use chrono::{DateTime, Utc};
use serde_json::Value;
use std::time::Duration;

#[derive(Debug, Clone, Default)]
pub struct SourceCapabilities {
    pub chunking: bool,
    pub cdc: bool,
    pub incremental: bool,
    pub retention: bool,
    pub direct_csv: bool,
}
#[derive(Debug, Clone, Default)]
pub struct TransformCapabilities {
    pub preserves_schema: bool,
    pub preserves_row_count: bool,
}
#[derive(Debug, Clone, Default)]
pub struct EncoderCapabilities {
    pub format: String,
    pub compression: Option<String>,
}
#[derive(Debug, Clone, Default)]
pub struct SinkCapabilities {
    pub two_phase_commit: bool,
    pub group_commit: bool,
    pub atomic_swap: bool,
    pub sequence_column: bool,
    pub apply_log_to_raw: bool,
    pub retention: bool,
    pub direct_csv: bool,
}
#[async_trait]
pub trait Source: Send + Sync {
    fn capabilities(&self) -> SourceCapabilities;
    /// Return None only at end-of-split; implementations retain cursor state.
    async fn read(&mut self, split: &Split) -> Result<Option<RecordBatch>>;
}
#[async_trait]
pub trait Transform: Send + Sync {
    fn capabilities(&self) -> TransformCapabilities;
    async fn transform(&self, batch: RecordBatch) -> Result<RecordBatch>;
}
#[async_trait]
pub trait Encoder: Send + Sync {
    fn capabilities(&self) -> EncoderCapabilities;
    async fn encode(&self, batch: RecordBatch) -> Result<Vec<u8>>;
}
#[async_trait]
pub trait Sink: Send + Sync {
    fn capabilities(&self) -> SinkCapabilities;
    async fn write(&self, split: &Split, bytes: Vec<u8>) -> Result<()>;
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Lease {
    pub key: String,
    pub owner: String,
    pub token: FencingToken,
}
#[async_trait]
pub trait LeaseStore: Send + Sync {
    async fn acquire(&self, key: &str, owner: &str, ttl: Duration) -> Result<Option<Lease>>;
    async fn renew(&self, lease: &Lease, ttl: Duration) -> Result<()>;
    async fn release(&self, lease: &Lease) -> Result<()>;
}
#[async_trait]
pub trait LeaderElection: Send + Sync {
    async fn campaign(&self, owner: &str, ttl: Duration) -> Result<Option<Lease>>;
    async fn renew(&self, lease: &Lease, ttl: Duration) -> Result<()>;
    async fn resign(&self, lease: &Lease) -> Result<()>;
}
#[derive(Debug, Clone)]
pub struct LeasedSplit {
    pub split: Split,
    pub lease: Lease,
}
#[async_trait]
pub trait WorkQueue: Send + Sync {
    /// Duplicate split IDs must return Conflict, never replace existing work.
    async fn enqueue(&self, split: Split) -> Result<()>;
    async fn lease(&self, worker: &str, n: usize, ttl: Duration) -> Result<Vec<LeasedSplit>>;
    async fn renew(&self, lease: &Lease, ttl: Duration) -> Result<()>;
    async fn complete(&self, lease: &Lease) -> Result<()>;
    /// Retryable failures return work to pending; terminal failures stay failed.
    async fn fail(&self, lease: &Lease, retryable: bool) -> Result<()>;
}
#[async_trait]
pub trait TriggerDedup: Send + Sync {
    /// Atomically claim a scheduled UTC instant; false means already claimed.
    async fn claim(&self, schedule: &str, fire_at: DateTime<Utc>) -> Result<bool>;
}
#[async_trait]
pub trait ConcurrencyLimiter: Send + Sync {
    /// Limit is scope-wide and must be consistent across callers.
    async fn acquire(
        &self,
        scope: &str,
        owner: &str,
        limit: usize,
        ttl: Duration,
    ) -> Result<Option<Lease>>;
    async fn renew(&self, lease: &Lease, ttl: Duration) -> Result<()>;
    async fn release(&self, lease: &Lease) -> Result<()>;
}
#[derive(Debug, Clone, PartialEq)]
pub struct Checkpoint {
    pub table: String,
    pub token: FencingToken,
    pub state: Value,
}
#[derive(Debug, Clone, Copy)]
pub struct StateStoreGuarantees {
    pub reject_stale_writes: bool,
    pub atomic_batch: bool,
}
#[derive(Debug)]
pub struct TableSaveResult {
    pub table: String,
    pub result: Result<()>,
}
#[async_trait]
pub trait StateStore: Send + Sync {
    /// Legacy implementations provide strict transactional semantics by default.
    fn guarantees(&self) -> StateStoreGuarantees {
        StateStoreGuarantees {
            reject_stale_writes: true,
            atomic_batch: true,
        }
    }
    /// Never expose a token lower than the highest successfully stored token for
    /// this table. Stale writes may be rejected or stored but remain invisible.
    async fn load(&self, table: &str) -> Result<Option<Checkpoint>>;
    /// Incremental writes: omitted tables remain intact. Atomic per table only
    /// unless guarantees().atomic_batch is true. On an error callers may retry
    /// all entries; use save_batch_report for individual retry decisions.
    async fn save_batch(&self, updates: &[Checkpoint]) -> Result<()>;
    /// One result per input entry, in input order. An error may mean an uncertain
    /// outcome (for example a network timeout after upload); retries are safe.
    /// Nontransactional implementations MUST override this method to report
    /// individual outcomes instead of hiding partial success.
    async fn save_batch_report(&self, updates: &[Checkpoint]) -> Vec<TableSaveResult> {
        let outcome = self.save_batch(updates).await;
        updates
            .iter()
            .map(|c| TableSaveResult {
                table: c.table.clone(),
                result: match &outcome {
                    Ok(()) => Ok(()),
                    Err(crate::Error::StaleToken) => Err(crate::Error::StaleToken),
                    Err(e) => Err(crate::Error::Backend(e.to_string())),
                },
            })
            .collect()
    }
}
#[derive(Debug, Clone, PartialEq)]
pub struct ConfigEntry {
    pub version: u64,
    pub value: Value,
}
#[async_trait]
pub trait ConfigStore: Send + Sync {
    async fn get(&self, key: &str) -> Result<Option<ConfigEntry>>;
    /// None means create-only. Each success increments both the entry version
    /// and global config_version; conflicts must not change either version.
    async fn put(&self, key: &str, expected: Option<u64>, value: Value) -> Result<ConfigEntry>;
    async fn config_version(&self) -> Result<u64>;
    /// Poll until the global version differs. Cancellation drops the future;
    /// there is no detached task. Backend errors are returned to the caller.
    async fn watch(&self, after: u64, poll_interval: Duration) -> Result<u64> {
        if poll_interval.is_zero() {
            return Err(crate::Error::InvalidInput(
                "poll interval must be positive".into(),
            ));
        }
        loop {
            let version = self.config_version().await?;
            if version != after {
                return Ok(version);
            }
            tokio::time::sleep(poll_interval).await;
        }
    }
}
#[async_trait]
pub trait DqCheck: Send + Sync {
    async fn check(&self, table: &str) -> Result<Value>;
}
#[async_trait]
pub trait SecretProvider: Send + Sync {
    async fn resolve(&self, reference: &str) -> Result<String>;
}
#[async_trait]
pub trait Notifier: Send + Sync {
    async fn notify(&self, subject: &str, message: &str) -> Result<()>;
}
