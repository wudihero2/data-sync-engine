//! Leader takeover without losing the work queue (docs/open-questions.md, discussion 8):
//!
//! 1. The leader persists enqueue, completion, failure, and new trigger claims before it
//!    acknowledges them. The term-fenced snapshot is also refreshed every `snapshot_interval`
//!    and on clean step-down for changes to live leases and scope limits.
//! 2. A new leader loads the latest snapshot, then holds dispatch for a grace window (default:
//!    work lease TTL plus a margin). Workers resubmit the items they hold with their lease token;
//!    a resubmission can recover a pending lease but cannot reopen finished work.
//! 3. After the window the leader reconciles with the ConfigStore through a
//!    [`QueueReconciler`]: every desired slot (an enabled CDC table) gets exactly one item.

use async_trait::async_trait;
use chrono::{DateTime, Utc};
use dse_core::traits::ConfigStore;
use dse_core::{Error, Result, Split};
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;

/// ConfigStore key of the leader snapshot.
pub const LEADER_SNAPSHOT_KEY: &str = "coord:leader_snapshot";

/// Margin added to the work lease TTL for the default grace window.
pub const DEFAULT_GRACE_MARGIN: Duration = Duration::from_secs(5);

/// Default snapshot interval.
pub const DEFAULT_SNAPSHOT_INTERVAL: Duration = Duration::from_secs(5);
/// Default upper bound for snapshot load/save I/O so a slow metadata store cannot starve
/// the election heartbeat loop. Further clamped below the election renewal margin.
pub const DEFAULT_SNAPSHOT_IO_TIMEOUT: Duration = Duration::from_secs(3);
/// Cron submissions at or before the durable cutoff are retired, even after a clock rollback.
pub const QUEUE_RETENTION: Duration = Duration::from_secs(24 * 3600);
/// Finished cron work older than this is folded into its schedule's watermark
/// ([`LeaderSnapshot::cron_watermarks`]) instead of being kept for [`QUEUE_RETENTION`].
/// Schedulers enqueue a schedule's fires in ascending order, so a lagging pod can only
/// re-submit a fire that is already covered; the delay leaves a wide margin for clock skew.
pub const CRON_COMPACT_AFTER: Duration = Duration::from_secs(10 * 60);

/// Snapshot format version.
pub const SNAPSHOT_FORMAT: u32 = 1;

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct SnapshotWork {
    pub split: Split,
    pub done: bool,
    #[serde(default)]
    pub failed: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub failure_reason: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub finished_at: Option<DateTime<Utc>>,
}

/// A live lease as its holder sees it (the token the holder presents).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SnapshotLease {
    pub key: String,
    pub owner: String,
    pub token: u64,
    pub expires_at: DateTime<Utc>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SnapshotFire {
    pub schedule: String,
    pub fire_at: DateTime<Utc>,
}

/// Leader memory state at `taken_at`, written by the leader of `term`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct LeaderSnapshot {
    pub format: u32,
    pub term: u64,
    pub taken_at: DateTime<Utc>,
    pub work: Vec<SnapshotWork>,
    pub leases: Vec<SnapshotLease>,
    pub fires: Vec<SnapshotFire>,
    pub limits: BTreeMap<String, usize>,
    /// Monotonic time fence covering retired scheduled work and trigger keys.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub retired_through: Option<DateTime<Utc>>,
    /// Per-schedule fence newer than `retired_through`: finished cron work and trigger keys
    /// of a schedule at or before its watermark were compacted away and stay retired.
    /// One entry per schedule replaces up to a day of individual records.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub cron_watermarks: BTreeMap<String, DateTime<Utc>>,
}

impl LeaderSnapshot {
    pub fn empty(term: u64, taken_at: DateTime<Utc>) -> Self {
        Self {
            format: SNAPSHOT_FORMAT,
            term,
            taken_at,
            work: Vec::new(),
            leases: Vec::new(),
            fires: Vec::new(),
            limits: BTreeMap::new(),
            retired_through: None,
            cron_watermarks: BTreeMap::new(),
        }
    }
}

/// Durable home of the leader snapshot (the pluggable meta store).
#[async_trait]
pub trait LeaderSnapshotStore: Send + Sync {
    async fn load(&self) -> Result<Option<LeaderSnapshot>>;
    /// Must refuse with [`Error::StaleToken`] when the stored snapshot has a newer term.
    async fn save(&self, snapshot: &LeaderSnapshot) -> Result<()>;
    /// Store permanent IDs of finished work without a cron timestamp. Return false when
    /// the store has no archive, so the caller keeps those records in the snapshot.
    async fn archive_finished(&self, _term: u64, _ids: &[u64]) -> Result<bool> {
        Ok(false)
    }
    async fn is_archived(&self, _id: u64) -> Result<bool> {
        Ok(false)
    }
}

/// [`LeaderSnapshotStore`] on a [`ConfigStore`] key. In k8s mode the ConfigStore is the
/// leader-routed meta store (Doris today), so the write is made by the leader itself.
pub struct ConfigSnapshotStore {
    store: Arc<dyn ConfigStore>,
    key: String,
}

impl ConfigSnapshotStore {
    pub fn new(store: Arc<dyn ConfigStore>) -> Self {
        Self::with_key(store, LEADER_SNAPSHOT_KEY)
    }

    pub fn with_key(store: Arc<dyn ConfigStore>, key: impl Into<String>) -> Self {
        Self {
            store,
            key: key.into(),
        }
    }

    fn finished_key(&self, id: u64) -> String {
        format!("{}:finished:{id}", self.key)
    }
}

fn stored_term(v: &serde_json::Value) -> u64 {
    v.get("term")
        .and_then(serde_json::Value::as_u64)
        .unwrap_or(0)
}

#[async_trait]
impl LeaderSnapshotStore for ConfigSnapshotStore {
    async fn load(&self) -> Result<Option<LeaderSnapshot>> {
        let Some(entry) = self.store.get(&self.key).await? else {
            return Ok(None);
        };
        serde_json::from_value(entry.value)
            .map(Some)
            .map_err(|e| Error::Backend(format!("decode leader snapshot: {e}")))
    }

    async fn save(&self, snapshot: &LeaderSnapshot) -> Result<()> {
        let encode = || {
            serde_json::to_value(snapshot)
                .map_err(|e| Error::Backend(format!("encode leader snapshot: {e}")))
        };
        // `ConfigStore::put` takes a JSON value, so one tree is unavoidable; build it once
        // and move it into the write instead of cloning a second copy per attempt.
        let mut value = Some(encode()?);
        // CAS on the entry version so a concurrent writer is detected, and the term check
        // fences a deposed leader that still writes.
        for _ in 0..3 {
            let current = self.store.get(&self.key).await?;
            if let Some(cur) = &current
                && stored_term(&cur.value) > snapshot.term
            {
                return Err(Error::StaleToken);
            }
            let version = current.map(|c| c.version);
            let value = match value.take() {
                Some(v) => v,
                None => encode()?,
            };
            match self.store.put(&self.key, version, value).await {
                Ok(_) => return Ok(()),
                Err(Error::Conflict) => continue,
                Err(e) => return Err(e),
            }
        }
        Err(Error::Conflict)
    }

    async fn archive_finished(&self, _term: u64, ids: &[u64]) -> Result<bool> {
        for &id in ids {
            match self
                .store
                .put(&self.finished_key(id), None, serde_json::Value::Bool(true))
                .await
            {
                Ok(_) | Err(Error::Conflict) => {}
                Err(e) => return Err(e),
            }
        }
        Ok(true)
    }

    async fn is_archived(&self, id: u64) -> Result<bool> {
        Ok(self.store.get(&self.finished_key(id)).await?.is_some())
    }
}

/// Maps work items to slots and lists the desired slots from the ConfigStore.
#[async_trait]
pub trait QueueReconciler: Send + Sync {
    /// The slot an item fills (for example its table for a `cdc_stream` item), or `None` when
    /// the item is not reconciled.
    fn slot(&self, split: &Split) -> Option<String>;
    /// One `(slot, split)` per slot that must have an item. `term` lets implementations derive
    /// deterministic split ids per leadership term.
    async fn desired(&self, term: u64) -> Result<Vec<(String, Split)>>;
}

/// Takeover configuration installed with [`crate::K8sCoordNode::configure_takeover`].
#[derive(Clone)]
pub struct TakeoverSettings {
    pub snapshots: Arc<dyn LeaderSnapshotStore>,
    pub reconciler: Option<Arc<dyn QueueReconciler>>,
    pub snapshot_interval: Duration,
    /// How long a new leader holds dispatch while workers resubmit.
    pub grace: Duration,
    /// Upper bound for snapshot load/save I/O (further clamped below the election renewal margin).
    pub snapshot_io_timeout: Option<Duration>,
}

impl TakeoverSettings {
    pub fn new(snapshots: Arc<dyn LeaderSnapshotStore>, grace: Duration) -> Self {
        Self {
            snapshots,
            reconciler: None,
            snapshot_interval: DEFAULT_SNAPSHOT_INTERVAL,
            grace,
            snapshot_io_timeout: None,
        }
    }

    /// Grace window of `work_lease_ttl` plus [`DEFAULT_GRACE_MARGIN`].
    pub fn for_work_lease_ttl(
        snapshots: Arc<dyn LeaderSnapshotStore>,
        work_lease_ttl: Duration,
    ) -> Self {
        Self::new(snapshots, work_lease_ttl + DEFAULT_GRACE_MARGIN)
    }

    pub fn with_reconciler(mut self, reconciler: Arc<dyn QueueReconciler>) -> Self {
        self.reconciler = Some(reconciler);
        self
    }

    pub fn with_snapshot_interval(mut self, interval: Duration) -> Self {
        self.snapshot_interval = interval.max(Duration::from_millis(100));
        self
    }

    pub fn with_snapshot_io_timeout(mut self, timeout: Duration) -> Self {
        self.snapshot_io_timeout = Some(timeout.max(Duration::from_millis(1)));
        self
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use dse_core::SplitPayload;

    #[test]
    fn snapshot_work_deserializes_legacy_payload_without_failed_fields() {
        let legacy = serde_json::json!({
            "split": {
                "id": 7,
                "job_id": 1,
                "table": "lot",
                "partition": null,
                "payload": { "Holes": [1] },
                "estimated_rows": 10
            },
            "done": false
        });
        let w: SnapshotWork = serde_json::from_value(legacy).unwrap();
        assert_eq!(w.split.id, 7);
        assert!(!w.done);
        assert!(!w.failed);
        assert!(w.failure_reason.is_none());

        let failed = SnapshotWork {
            split: Split {
                id: 8,
                job_id: 2,
                table: "lot".into(),
                partition: None,
                payload: SplitPayload::Holes(vec![2]),
                estimated_rows: Some(1),
            },
            done: false,
            failed: true,
            failure_reason: Some("bad column type".into()),
            finished_at: None,
        };
        let bytes = serde_json::to_vec(&failed).unwrap();
        let back: SnapshotWork = serde_json::from_slice(&bytes).unwrap();
        assert_eq!(back, failed);
    }
}
