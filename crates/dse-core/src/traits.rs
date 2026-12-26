//! Object-safe async plugin contracts. Lease operations reject expired or stale
//! tokens, including renew/release; successful acquisitions increase tokens.
use crate::{FencingToken, RecordBatch, Result, Split};
use async_trait::async_trait;
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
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
/// Message prefix of the error a backend returns for an operation it does not implement, for
/// example a Kubernetes/S3 leader from an older release that has no route for a newer RPC.
/// Callers that can degrade (the scheduler's `overlap_policy` probe) test it with
/// [`is_unsupported_operation`].
pub const UNSUPPORTED_OPERATION: &str = "unsupported coordination operation";
/// The error for an operation this backend (or its leader) does not implement.
pub fn unsupported_operation(op: &str) -> crate::Error {
    crate::Error::Backend(format!("{UNSUPPORTED_OPERATION}: {op}"))
}
/// `true` for errors built by [`unsupported_operation`].
pub fn is_unsupported_operation(e: &crate::Error) -> bool {
    matches!(e, crate::Error::Backend(m) if m.starts_with(UNSUPPORTED_OPERATION))
}
#[async_trait]
pub trait WorkQueue: Send + Sync {
    /// Duplicate split IDs must return Conflict, never replace existing work.
    async fn enqueue(&self, split: Split) -> Result<()>;
    async fn lease(&self, worker: &str, n: usize, ttl: Duration) -> Result<Vec<LeasedSplit>>;
    async fn renew(&self, lease: &Lease, ttl: Duration) -> Result<()>;
    /// Renew many work leases at once. The result has one entry per input lease, in order, with
    /// exactly the outcome [`Self::renew`] would give that lease (`StaleToken` when the owner or
    /// token no longer matches or the lease expired). One lost lease never fails the others.
    /// The default loops [`Self::renew`]; backends with a set-based statement override it.
    async fn renew_many(&self, leases: &[Lease], ttl: Duration) -> Vec<Result<()>> {
        let mut out = Vec::with_capacity(leases.len());
        for lease in leases {
            out.push(self.renew(lease, ttl).await);
        }
        out
    }
    async fn complete(&self, lease: &Lease) -> Result<()>;
    /// Retryable failures return work to pending; terminal failures stay failed.
    async fn fail(&self, lease: &Lease, retryable: bool) -> Result<()>;
    /// Like [`Self::fail`], attaching a human-readable failure reason on terminal failures.
    async fn fail_with_reason(
        &self,
        lease: &Lease,
        retryable: bool,
        reason: Option<&str>,
    ) -> Result<()> {
        let _ = reason;
        self.fail(lease, retryable).await
    }
    /// Explicitly return a terminal [`WorkItemState::Failed`] item to `Pending` for a new
    /// attempt under its existing deterministic `split_id`. Returns `NotFound` if absent, or
    /// `Conflict` if the item is not in `Failed` state (never reopens `Done`, `Pending`, or
    /// `Leased` items).
    async fn rerun(&self, split_id: u64) -> Result<()> {
        let _ = split_id;
        Err(crate::Error::Backend(
            "rerun not supported by this work queue".into(),
        ))
    }
    /// Point lookup of one item's state by `split_id` (`None` when absent or already compacted).
    /// One bounded keyed read; the scheduler uses it to apply `overlap_policy` without listing
    /// the queue. Backends must override; the default reports the operation as unsupported.
    async fn item_state(&self, split_id: u64) -> Result<Option<WorkItemState>> {
        let _ = split_id;
        Err(unsupported_operation("item_state"))
    }
    /// Cancel an item that is still [`WorkItemState::Pending`]: it becomes terminal
    /// [`WorkItemState::Failed`] with `reason`. Returns `true` when this call cancelled it and
    /// `false` when it is absent, leased (running) or already terminal. A running item is
    /// never touched.
    async fn cancel_pending(&self, split_id: u64, reason: &str) -> Result<bool> {
        let _ = (split_id, reason);
        Err(unsupported_operation("cancel_pending"))
    }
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
    /// One non-waiting drain round. Report each grant immediately so the caller
    /// can renew it and clean up partial progress even if another request stalls.
    /// Backends with a scope lock should claim free slots in one transaction.
    /// Cancellation may race with a backend commit. A committed grant whose
    /// callback has not run remains occupied until `ttl` expires. Callers must
    /// treat an incomplete round as failure and never assume exclusive ownership.
    async fn acquire_available(
        &self,
        scope: &str,
        owner: &str,
        limit: usize,
        ttl: Duration,
        remaining: usize,
        grant: &mut (dyn FnMut(Lease) + Send),
    ) -> Result<()> {
        use futures_util::stream::{FuturesUnordered, StreamExt};
        let mut requests = (0..remaining)
            .map(|_| self.acquire(scope, owner, limit, ttl))
            .collect::<FuturesUnordered<_>>();
        let mut error = None;
        while let Some(result) = requests.next().await {
            match result {
                Ok(Some(lease)) => grant(lease),
                Ok(None) => {}
                Err(e) => {
                    error.get_or_insert(e);
                }
            }
        }
        error.map_or(Ok(()), Err)
    }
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
/// Key prefix of scheduler progress cursors. Writes to these keys are `ConfigStore` entries (own
/// entry version, compare-and-swap, durable) but do **not** bump the global `config_version`:
/// progress is written once per cron fire, and a bump would make every worker reload its whole
/// config cache each time. Nothing derives configuration from them.
pub const PROGRESS_KEY_PREFIX: &str = "schedule-progress:";

/// Key prefix of persisted DQ results (`dq-result:<table>`, a bounded ring per table). They are
/// written after every DQ run and nothing derives configuration from them, so like progress
/// cursors they do not bump the global `config_version`.
pub const DQ_RESULT_KEY_PREFIX: &str = "dq-result:";

/// Key prefix of self-service table sync request records (`table-request:*`). Requests are
/// console workflow records rather than runtime worker config, so writing them does not bump
/// the global `config_version`.
pub const TABLE_REQUEST_KEY_PREFIX: &str = "table-request:";
/// Key prefix of job cancel requests (`job_cancel:<work item id>`, see `dse_jobs::cancel`).
/// Workers learn about them only from their own bounded poll, never from the global version:
/// a cancel must not make every worker and server reload its configuration (and so must not
/// disturb running CDC streams), so these writes do not bump it.
pub const JOB_CANCEL_KEY_PREFIX: &str = "job_cancel:";

/// Whether a successful `put` of `key` increments the global `config_version`.
pub fn bumps_config_version(key: &str) -> bool {
    !key.starts_with(PROGRESS_KEY_PREFIX)
        && !key.starts_with(DQ_RESULT_KEY_PREFIX)
        && !key.starts_with(TABLE_REQUEST_KEY_PREFIX)
        && !key.starts_with(JOB_CANCEL_KEY_PREFIX)
        && !key.starts_with(crate::source_health::SOURCE_HEALTH_KEY_PREFIX)
}

#[async_trait]
pub trait ConfigStore: Send + Sync {
    async fn get(&self, key: &str) -> Result<Option<ConfigEntry>>;
    /// Read entries in input order, preserving missing keys and duplicates.
    /// Implementations need not provide a consistent snapshot across keys.
    async fn get_many(&self, keys: &[String]) -> Result<Vec<Option<ConfigEntry>>> {
        let mut entries = Vec::with_capacity(keys.len());
        for key in keys {
            entries.push(self.get(key).await?);
        }
        Ok(entries)
    }

    /// None means create-only. Each success increments both the entry version
    /// and global config_version (except keys under [`PROGRESS_KEY_PREFIX`], which leave the
    /// global version alone); conflicts must not change either version.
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
    /// Free-text notification. Engine and pipeline code raise [`Self::alert`] instead, so
    /// receivers never guess the alert code from the subject.
    async fn notify(&self, subject: &str, message: &str) -> Result<()>;

    /// A structured alert of `kind` about `table`. The default prefixes the subject with
    /// `[DSE-0xx] ` and calls [`Self::notify`]; routing receivers override it.
    async fn alert(
        &self,
        kind: crate::alert::EngineAlert,
        table: &str,
        subject: &str,
        message: &str,
    ) -> Result<()> {
        let _ = table;
        self.notify(&format!("[{}] {subject}", kind.code()), message)
            .await
    }

    async fn notify_oom_pause(
        &self,
        table: &str,
        pause: crate::batching::OomPauseState,
    ) -> Result<()> {
        let recovery = pause.resume_at_ms.map_or_else(
            || "Manual resume required.".to_owned(),
            |ms| format!("Automatic retry at Unix timestamp {ms} ms."),
        );
        self.alert(
            crate::alert::EngineAlert::DorisOverload,
            table,
            &format!("CDC OOM pause {} for {table}", pause.count),
            &format!(
                "Doris returned MEM_LIMIT_EXCEEDED after retrying at the AIMD floor. {recovery}"
            ),
        )
        .await
    }
}

/// Static metadata advertised by a worker pod when registering in [`WorkerRegistry`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct WorkerInfo {
    pub id: String,
    pub host: String,
    pub version: String,
    pub capabilities: Vec<String>,
}

/// Live worker registration entry including server-assigned timestamps and expiry.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WorkerRecord {
    pub info: WorkerInfo,
    pub started_at: DateTime<Utc>,
    pub heartbeat_at: DateTime<Utc>,
    pub expires_at: DateTime<Utc>,
}

/// Worker liveness registry with TTL-based heartbeats and explicit graceful deregistration.
#[async_trait]
pub trait WorkerRegistry: Send + Sync {
    /// Register (or re-register) a worker with a positive TTL.
    async fn register(&self, info: &WorkerInfo, ttl: Duration) -> Result<()>;
    /// Renew an active worker's heartbeat and expiry; returns `NotFound` if unknown or expired.
    async fn heartbeat(&self, worker_id: &str, ttl: Duration) -> Result<()>;
    /// Remove a worker on graceful shutdown (idempotent).
    async fn deregister(&self, worker_id: &str) -> Result<()>;
    /// List all non-expired workers ordered by `id`.
    async fn list_workers(&self) -> Result<Vec<WorkerRecord>>;
}

/// Execution state of a split in [`WorkQueue`] as reported by [`RuntimeInspector`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum WorkItemState {
    Pending,
    Leased,
    Done,
    Failed,
}

impl WorkItemState {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Pending => "pending",
            Self::Leased => "leased",
            Self::Done => "done",
            Self::Failed => "failed",
        }
    }

    pub const fn is_terminal(self) -> bool {
        matches!(self, Self::Done | Self::Failed)
    }
}

/// Read-only view of a [`WorkQueue`] item with its current lease metadata (if leased)
/// or terminal failure reason (if [`WorkItemState::Failed`]).
#[derive(Debug, Clone, PartialEq)]
pub struct WorkItemInfo {
    pub split: Split,
    pub state: WorkItemState,
    pub owner: Option<String>,
    pub token: Option<FencingToken>,
    pub expires_at: Option<DateTime<Utc>>,
    pub failure_reason: Option<String>,
}

/// Read-only view of a lease record with owner, fencing token, expiry, and active status.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LeaseInfo {
    pub key: String,
    pub owner: String,
    pub token: FencingToken,
    pub expires_at: DateTime<Utc>,
    pub active: bool,
}

/// Read-only runtime inspection contract for console UIs and observability without adding
/// listing methods to the core coordination/state mutation traits.
#[async_trait]
pub trait RuntimeInspector: Send + Sync {
    /// List queued, leased, and completed work items (`limit == 0` means backend default / all).
    async fn list_work_items(&self, limit: usize) -> Result<Vec<WorkItemInfo>>;
    /// List only queued and leased work items, never terminal (`Done` or `Failed`) ones
    /// (`limit == 0` means all). Hot paths such as the rebalance tick use this so the
    /// finished-work history is not copied and shipped on every call. Backends should override
    /// the filtering default.
    async fn list_active_work_items(&self, limit: usize) -> Result<Vec<WorkItemInfo>> {
        let mut items: Vec<WorkItemInfo> = self
            .list_work_items(0)
            .await?
            .into_iter()
            .filter(|w| !w.state.is_terminal())
            .collect();
        if limit > 0 {
            items.truncate(limit);
        }
        Ok(items)
    }
    /// List leases ordered with active leases first (`limit == 0` means backend default / all).
    async fn list_leases(&self, limit: usize) -> Result<Vec<LeaseInfo>>;
    /// Return the currently active leader / rebalancer lease, if one is elected.
    async fn current_leader(&self) -> Result<Option<LeaseInfo>>;
    /// List all currently active (non-expired) workers with heartbeat metadata.
    async fn list_workers(&self) -> Result<Vec<WorkerRecord>>;
    /// List table names that currently have a persisted checkpoint, sorted ascending.
    async fn list_checkpoint_tables(&self) -> Result<Vec<String>>;
}
