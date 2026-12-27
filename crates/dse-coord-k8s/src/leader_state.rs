//! Leader-side in-memory coordination state backed by [`dse_coord_local::Local`].
//!
//! Each leadership term constructs a fresh `LeaderMemoryState` from:
//! 1. The newly acquired Kubernetes `Lease` (whose fencing token encodes `leaseTransitions` and
//!    `holderIdentity`), and
//! 2. Existing checkpoints loaded from [`StateStore`].
//!
//! All sub-lease fencing tokens (`LeaseStore`, `WorkQueue`, `ConcurrencyLimiter`) are offset by
//! `token_offset = leader_lease.token.max(max_checkpoint_token)` so that EVERY token issued by
//! the new leader is strictly greater than EVERY token ever issued by an older leader or
//! persisted in `StateStore`. Any stale token `<= token_offset` is immediately rejected with
//! [`Error::StaleToken`].

use crate::clock::WallClock;
use crate::takeover::{
    CRON_COMPACT_AFTER, DEFAULT_SNAPSHOT_IO_TIMEOUT, LeaderSnapshot, QUEUE_RETENTION,
    QueueReconciler, SnapshotFire, SnapshotLease, SnapshotWork, TakeoverSettings,
};
use async_trait::async_trait;
use chrono::{DateTime, Utc};
use dse_coord_local::{Clock as LocalClock, Local};
use dse_core::traits::{
    Checkpoint, ConcurrencyLimiter, Lease, LeaseInfo, LeaseStore, LeasedSplit, RuntimeInspector,
    StateStore, TriggerDedup, WorkItemInfo, WorkItemState, WorkQueue, WorkerInfo, WorkerRecord,
    WorkerRegistry,
};
use dse_core::{Error, FencingToken, Result, Split};
use std::collections::{BTreeMap, BTreeSet};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex as StdMutex};
use std::time::Duration;
use tokio::sync::{Mutex, RwLock};
use tracing::{error, info, warn};

/// Supplies table names whose checkpoints should be reloaded from [`StateStore`] on leader
/// takeover and exposed via [`RuntimeInspector::list_checkpoint_tables`].
#[async_trait]
pub trait CheckpointTableLister: Send + Sync {
    async fn list_tables(&self) -> Result<Vec<String>>;
}

/// Dynamic in-memory set of tracked table names.
#[derive(Default, Clone)]
pub struct TrackedTables {
    tables: Arc<RwLock<BTreeSet<String>>>,
}

impl TrackedTables {
    pub fn new<I, S>(tables: I) -> Self
    where
        I: IntoIterator<Item = S>,
        S: Into<String>,
    {
        Self {
            tables: Arc::new(RwLock::new(tables.into_iter().map(Into::into).collect())),
        }
    }

    pub async fn insert(&self, table: impl Into<String>) {
        self.tables.write().await.insert(table.into());
    }
}

#[async_trait]
impl CheckpointTableLister for TrackedTables {
    async fn list_tables(&self) -> Result<Vec<String>> {
        Ok(self.tables.read().await.iter().cloned().collect())
    }
}

/// Adapter exposing any [`RuntimeInspector`] (such as `dse_coord_local::Local` used as a shared
/// test `StateStore`) as a [`CheckpointTableLister`].
pub struct InspectorTableLister(pub Arc<dyn RuntimeInspector>);

#[async_trait]
impl CheckpointTableLister for InspectorTableLister {
    async fn list_tables(&self) -> Result<Vec<String>> {
        self.0.list_checkpoint_tables().await
    }
}

/// Error returned when a pod's local leader state is no longer active or an internal RPC fails
/// authentication or term fencing.
#[derive(Debug)]
pub enum LeaderOpError {
    NotLeader,
    Unauthorized,
    StaleTerm { observed: u64, expected: u64 },
    Core(Error),
}

impl From<Error> for LeaderOpError {
    fn from(e: Error) -> Self {
        Self::Core(e)
    }
}

/// In-memory coordination state owned by the currently elected Kubernetes leader pod.
pub struct LeaderMemoryState {
    leader_lease: Lease,
    token_offset: FencingToken,
    local: Local,
    clock: Arc<dyn WallClock>,
    state_store: Arc<dyn StateStore>,
    table_lister: Arc<dyn CheckpointTableLister>,
    renew_deadline: Duration,
    lease_duration: Duration,
    renew_deadline_at: Mutex<DateTime<Utc>>,
    lease_expires_at: Mutex<DateTime<Utc>>,
    stepped_down: AtomicBool,
    phase: Mutex<TakeoverPhase>,
    /// Leases granted by an older leader and adopted by this one (from the snapshot or a
    /// resubmission), keyed by lease key. Holders keep presenting the old token.
    adopted: Mutex<BTreeMap<String, Adopted>>,
    settings: Mutex<Option<TakeoverSettings>>,
    /// Serializes queue changes, dispatch, recovery, and snapshot publication.
    queue: Mutex<()>,
    retention: StdMutex<QueueRetention>,
    /// An earlier leader's state is being recovered (a snapshot was found, or could not be
    /// read): reconcile after the grace window. A brand-new cluster has nothing to recover.
    recovering: AtomicBool,
    pub(crate) config_write: Mutex<()>,
    pub(crate) console_write: Mutex<()>,
    election: Option<Arc<dyn crate::node::Election>>,
}

#[derive(Default)]
struct QueueRetention {
    retired_through: Option<DateTime<Utc>>,
    /// Durable per-schedule fences (see [`LeaderSnapshot::cron_watermarks`]).
    cron_watermarks: BTreeMap<String, DateTime<Utc>>,
    /// Earliest pending or leased fire per schedule. `retired_through` never covers it or
    /// anything after it: a cron job may stay leased for longer than [`QUEUE_RETENTION`].
    /// Derived from the work items whenever retention advances or a snapshot is restored.
    live_caps: BTreeMap<String, DateTime<Utc>>,
    finished: BTreeMap<u64, DateTime<Utc>>,
}

impl QueueRetention {
    /// Retired by the global time fence: at or before `retired_through` and before the
    /// schedule's earliest live fire.
    fn retires_by_time(&self, schedule: &str, at: DateTime<Utc>) -> bool {
        self.retired_through.is_some_and(|cutoff| at <= cutoff)
            && self.live_caps.get(schedule).is_none_or(|cap| at < *cap)
    }

    /// A cron fire of `schedule` at `at` was compacted or retired by time.
    fn retires(&self, schedule: &str, at: DateTime<Utc>) -> bool {
        self.retires_by_time(schedule, at)
            || self.cron_watermarks.get(schedule).is_some_and(|w| at <= *w)
    }
}

/// Earliest not-done cron fire per schedule.
fn earliest_live_fires<'a>(
    work: impl Iterator<Item = (&'a Split, bool)>,
) -> BTreeMap<String, DateTime<Utc>> {
    let mut out: BTreeMap<String, DateTime<Utc>> = BTreeMap::new();
    for (split, done) in work {
        if done {
            continue;
        }
        if let Some((schedule, at)) = cron_fire(split) {
            let e = out.entry(schedule).or_insert(at);
            *e = (*e).min(at);
        }
    }
    out
}

const ARCHIVE_PER_SNAPSHOT: usize = 128;

/// Only deterministic cron IDs may be retired by time. Manual and approved
/// work can be submitted again without a canonical timestamp.
fn cron_fire(split: &Split) -> Option<(String, DateTime<Utc>)> {
    let spec = dse_jobs::JobSpec::from_split(split)?.ok()?;
    let fire_at = spec.scheduled_fire_at?;
    let schedule = spec.schedule_name?;
    (split.id == dse_jobs::scheduled_job_id(&schedule, fire_at)).then_some((schedule, fire_at))
}

/// An older-term lease adopted by this leader.
#[derive(Debug, Clone)]
struct Adopted {
    /// The lease as the holder presents it.
    old: Lease,
    /// The lease in this leader's `Local`.
    local: Lease,
}

/// Where a leader is in the takeover sequence.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TakeoverPhase {
    /// No takeover configured: dispatch immediately (legacy behaviour).
    Open,
    /// Loading the snapshot; dispatch held.
    Loading { since: DateTime<Utc> },
    /// Grace window: dispatch held while workers resubmit what they hold.
    Holding { until: DateTime<Utc> },
    /// Reconciled; dispatching; snapshots every interval.
    Ready { next_snapshot: DateTime<Utc> },
}

impl TakeoverPhase {
    pub fn holds_dispatch(&self) -> bool {
        matches!(self, Self::Loading { .. } | Self::Holding { .. })
    }
}

/// If a save fails or is cancelled, it may still land on the backend. Close the term before
/// accepting further queue operations so that delayed writes cannot regress a later ack.
struct SnapshotWrite<'a>(&'a LeaderMemoryState, bool);

impl Drop for SnapshotWrite<'_> {
    fn drop(&mut self) {
        if !self.1 {
            self.0.mark_stepped_down();
        }
    }
}

impl LeaderMemoryState {
    /// Rebuild in-memory coordination state on leadership takeover from [`StateStore`]
    /// checkpoints and the newly acquired K8s [`Lease`].
    pub async fn rebuild(
        leader_lease: Lease,
        clock: Arc<dyn WallClock>,
        state_store: Arc<dyn StateStore>,
        table_lister: Arc<dyn CheckpointTableLister>,
        renew_deadline: Duration,
        lease_duration: Duration,
    ) -> Result<Self> {
        let tables = table_lister.list_tables().await?;
        let mut max_cp_token: FencingToken = 0;

        // Only the maximum token is needed. The checkpoints themselves are not kept: with
        // thousands of tables they would pin every table's state for the whole term.
        for table in tables {
            if let Some(cp) = state_store.load(&table).await? {
                max_cp_token = max_cp_token.max(cp.token);
            }
        }

        // Guarantee every new token issued by this leader is strictly greater than BOTH the
        // leader lease's fencing token AND every checkpoint token already persisted in StateStore.
        let token_offset = leader_lease.token.max(max_cp_token);

        let local_clock: Arc<dyn LocalClock> = clock.clone();
        let local = Local::new(local_clock);
        let now = clock.now_utc();
        let renew_at = now
            + chrono::Duration::from_std(renew_deadline)
                .unwrap_or_else(|_| chrono::Duration::zero());
        let expires_at = now
            + chrono::Duration::from_std(lease_duration)
                .unwrap_or_else(|_| chrono::Duration::zero());

        Ok(Self {
            leader_lease,
            token_offset,
            local,
            clock,
            state_store,
            table_lister,
            renew_deadline,
            lease_duration,
            renew_deadline_at: Mutex::new(renew_at),
            lease_expires_at: Mutex::new(expires_at),
            stepped_down: AtomicBool::new(false),
            phase: Mutex::new(TakeoverPhase::Open),
            adopted: Mutex::new(BTreeMap::new()),
            settings: Mutex::new(None),
            queue: Mutex::new(()),
            retention: StdMutex::default(),
            recovering: AtomicBool::new(false),
            config_write: Mutex::new(()),
            console_write: Mutex::new(()),
            election: None,
        })
    }

    pub fn leader_lease(&self) -> &Lease {
        &self.leader_lease
    }

    /// Kubernetes `Lease` transition number (`leaseTransitions`) for this leadership term.
    pub fn leader_term(&self) -> u64 {
        self.leader_lease.token >> 32
    }

    pub fn token_offset(&self) -> FencingToken {
        self.token_offset
    }

    /// Current checkpoints of the tracked tables, read from [`StateStore`] on demand
    /// (the leader keeps none in memory after [`Self::rebuild`]).
    pub async fn recovered_checkpoints(&self) -> Result<BTreeMap<String, Checkpoint>> {
        let mut out = BTreeMap::new();
        for table in self.table_lister.list_tables().await? {
            if dse_core::is_snapshot_progress_key(&table) {
                continue; // a snapshot progress record, not a table checkpoint
            }
            if let Some(cp) = self.state_store.load(&table).await? {
                out.insert(table, cp);
            }
        }
        Ok(out)
    }

    /// Mark this leader instance as stepped down so all further local or RPC operations fail
    /// immediately with [`LeaderOpError::NotLeader`].
    pub fn mark_stepped_down(&self) {
        self.stepped_down.store(true, Ordering::Release);
    }

    /// Extend local validity deadlines after a successful K8s `Lease` renewal.
    pub async fn record_renewal(&self, renew_deadline: Duration, lease_duration: Duration) {
        let now = self.clock.now_utc();
        *self.renew_deadline_at.lock().await = now
            + chrono::Duration::from_std(renew_deadline)
                .unwrap_or_else(|_| chrono::Duration::zero());
        *self.lease_expires_at.lock().await = now
            + chrono::Duration::from_std(lease_duration)
                .unwrap_or_else(|_| chrono::Duration::zero());
    }

    /// True if this leader has not stepped down AND has not exceeded `renew_deadline` or
    /// `lease_duration` according to the injected clock.
    pub async fn is_active(&self) -> bool {
        if self.stepped_down.load(Ordering::Acquire) {
            return false;
        }
        let now = self.clock.now_utc();
        let rd = *self.renew_deadline_at.lock().await;
        let exp = *self.lease_expires_at.lock().await;
        now < rd && now < exp
    }

    pub(crate) fn with_election(mut self, election: Arc<dyn crate::node::Election>) -> Self {
        self.election = Some(election);
        self
    }

    /// Called under the metadata write lock just before handing the mutation to the store.
    pub(crate) async fn ensure_metadata_authority(
        &self,
        term: u64,
    ) -> std::result::Result<(), LeaderOpError> {
        self.ensure_active().await?;
        if self.leader_term() != term {
            return Err(LeaderOpError::StaleTerm {
                observed: term,
                expected: self.leader_term(),
            });
        }
        let election = self.election.as_ref().ok_or(LeaderOpError::NotLeader)?;
        let cfg = election.config();
        let margin = chrono::Duration::from_std(
            cfg.retry_period
                .min(cfg.lease_duration - cfg.renew_deadline),
        )
        .map_err(|_| Error::Overflow)?;
        let record = election
            .inspect_leader()
            .await?
            .ok_or(LeaderOpError::NotLeader)?;
        if !record.active
            || record.holder_identity != self.leader_lease.owner
            || record.token != self.leader_lease.token
            || record.lease_transitions != term
        {
            self.mark_stepped_down();
            return Err(LeaderOpError::NotLeader);
        }
        let renew = *self.renew_deadline_at.lock().await;
        let expires = *self.lease_expires_at.lock().await;
        let now = self.clock.now_utc();
        let remaining = renew.min(expires).min(record.expires_at) - now;
        if self.stepped_down.load(Ordering::Acquire) || remaining <= chrono::Duration::zero() {
            return Err(LeaderOpError::NotLeader);
        }
        if remaining <= margin {
            return Err(Error::Busy.into());
        }
        Ok(())
    }

    async fn ensure_active(&self) -> std::result::Result<(), LeaderOpError> {
        if self.is_active().await {
            Ok(())
        } else {
            self.mark_stepped_down();
            Err(LeaderOpError::NotLeader)
        }
    }

    fn export_lease(&self, mut lease: Lease) -> Result<Lease> {
        lease.token = self
            .token_offset
            .checked_add(lease.token)
            .ok_or(Error::Overflow)?;
        Ok(lease)
    }

    async fn import_lease(&self, lease: &Lease) -> Result<Lease> {
        if lease.token <= self.token_offset {
            if let Some(a) = self.adopted.lock().await.get(&lease.key)
                && a.old == *lease
            {
                return Ok(a.local.clone());
            }
            return Err(Error::StaleToken);
        }
        Ok(Lease {
            key: lease.key.clone(),
            owner: lease.owner.clone(),
            token: lease.token - self.token_offset,
        })
    }

    // ---- LeaseStore ----

    pub async fn lease_acquire(
        &self,
        key: &str,
        owner: &str,
        ttl: Duration,
    ) -> std::result::Result<Option<Lease>, LeaderOpError> {
        let phase = self.phase.lock().await;
        self.ensure_recovered(*phase).await?;
        let opt = LeaseStore::acquire(&self.local, key, owner, ttl).await?;
        match opt {
            Some(l) => Ok(Some(self.export_lease(l)?)),
            None => Ok(None),
        }
    }

    pub async fn lease_renew(
        &self,
        lease: &Lease,
        ttl: Duration,
    ) -> std::result::Result<(), LeaderOpError> {
        self.ensure_active().await?;
        let local_l = self.import_lease(lease).await?;
        LeaseStore::renew(&self.local, &local_l, ttl).await?;
        Ok(())
    }

    pub async fn lease_release(&self, lease: &Lease) -> std::result::Result<(), LeaderOpError> {
        self.ensure_active().await?;
        let local_l = self.import_lease(lease).await?;
        LeaseStore::release(&self.local, &local_l).await?;
        Ok(())
    }

    // ---- WorkQueue ----

    pub async fn work_enqueue(&self, split: Split) -> std::result::Result<(), LeaderOpError> {
        let _queue = self.queue.lock().await;
        let settings = self.queue_settings().await?;
        if self.local.work_state(split.id).await.is_some()
            || self.retired_work(&split, settings.as_ref()).await?
        {
            return Err(Error::Conflict.into());
        }
        if self.slot_taken_by_other(&split).await? {
            // A second item for a filled slot (e.g. a second cdc_stream for one table).
            return Err(Error::Conflict.into());
        }
        self.local.enqueue(split).await?;
        self.persist_queue(settings.as_ref()).await?;
        Ok(())
    }

    pub async fn work_lease(
        &self,
        worker: &str,
        n: usize,
        ttl: Duration,
    ) -> std::result::Result<Vec<LeasedSplit>, LeaderOpError> {
        let _queue = self.queue.lock().await;
        self.ensure_active().await?;
        if self.phase.lock().await.holds_dispatch() {
            return Ok(Vec::new());
        }
        let items = self.local.lease(worker, n, ttl).await?;
        let mut out = Vec::with_capacity(items.len());
        for item in items {
            out.push(LeasedSplit {
                split: item.split,
                lease: self.export_lease(item.lease)?,
            });
        }
        Ok(out)
    }

    pub async fn work_renew(
        &self,
        lease: &Lease,
        ttl: Duration,
    ) -> std::result::Result<(), LeaderOpError> {
        self.ensure_active().await?;
        let local_l = self.import_lease(lease).await?;
        WorkQueue::renew(&self.local, &local_l, ttl).await?;
        Ok(())
    }

    pub async fn work_complete(&self, lease: &Lease) -> std::result::Result<(), LeaderOpError> {
        let _queue = self.queue.lock().await;
        let settings = self.queue_settings().await?;
        let local_l = self.import_lease(lease).await?;
        self.local.complete(&local_l).await?;
        self.note_finished(&local_l.key);
        self.persist_queue(settings.as_ref()).await?;
        Ok(())
    }

    pub async fn work_fail(
        &self,
        lease: &Lease,
        retryable: bool,
    ) -> std::result::Result<(), LeaderOpError> {
        self.work_fail_with_reason(lease, retryable, None).await
    }

    pub async fn work_fail_with_reason(
        &self,
        lease: &Lease,
        retryable: bool,
        reason: Option<&str>,
    ) -> std::result::Result<(), LeaderOpError> {
        let _queue = self.queue.lock().await;
        let settings = self.queue_settings().await?;
        let local_l = self.import_lease(lease).await?;
        self.local
            .fail_with_reason(&local_l, retryable, reason)
            .await?;
        self.persist_queue(settings.as_ref()).await?;
        Ok(())
    }

    pub async fn work_rerun(&self, split_id: u64) -> std::result::Result<(), LeaderOpError> {
        let _queue = self.queue.lock().await;
        let settings = self.queue_settings().await?;
        self.local.rerun(split_id).await?;
        self.persist_queue(settings.as_ref()).await?;
        Ok(())
    }

    pub async fn work_item_state(
        &self,
        split_id: u64,
    ) -> std::result::Result<Option<WorkItemState>, LeaderOpError> {
        self.ensure_active().await?;
        Ok(self.local.item_state(split_id).await?)
    }

    pub async fn work_cancel_pending(
        &self,
        split_id: u64,
        reason: &str,
    ) -> std::result::Result<bool, LeaderOpError> {
        let _queue = self.queue.lock().await;
        let settings = self.queue_settings().await?;
        let cancelled = self.local.cancel_pending(split_id, reason).await?;
        if cancelled {
            self.persist_queue(settings.as_ref()).await?;
        }
        Ok(cancelled)
    }

    // ---- TriggerDedup ----

    pub async fn trigger_claim(
        &self,
        schedule: &str,
        fire_at: DateTime<Utc>,
    ) -> std::result::Result<bool, LeaderOpError> {
        let _queue = self.queue.lock().await;
        let settings = self.queue_settings().await?;
        if self.retention().retires(schedule, fire_at) {
            return Ok(false);
        }
        let claimed = self.local.claim(schedule, fire_at).await?;
        if claimed {
            self.persist_queue(settings.as_ref()).await?;
        }
        Ok(claimed)
    }

    /// Must be called under the queue lock. During recovery we cannot distinguish missing
    /// work from acknowledged work that is temporarily unreadable.
    async fn queue_settings(&self) -> std::result::Result<Option<TakeoverSettings>, LeaderOpError> {
        self.ensure_recovered(*self.phase.lock().await).await?;
        Ok(self.settings.lock().await.clone())
    }

    async fn ensure_recovered(
        &self,
        phase: TakeoverPhase,
    ) -> std::result::Result<(), LeaderOpError> {
        self.ensure_active().await?;
        if matches!(phase, TakeoverPhase::Loading { .. }) {
            return Err(Error::Backend("leader queue snapshot is still loading".into()).into());
        }
        Ok(())
    }

    async fn persist_queue(&self, settings: Option<&TakeoverSettings>) -> Result<()> {
        if let Some(settings) = settings {
            self.write_snapshot(settings).await?;
        }
        Ok(())
    }

    fn retention(&self) -> std::sync::MutexGuard<'_, QueueRetention> {
        self.retention.lock().unwrap_or_else(|e| e.into_inner())
    }

    fn note_finished(&self, key: &str) {
        if let Some(id) = key.strip_prefix("work:").and_then(|id| id.parse().ok()) {
            self.record_finished(id);
        }
    }

    fn record_finished(&self, id: u64) {
        self.retention
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .finished
            .insert(id, self.clock.now_utc());
    }

    async fn retired_work(
        &self,
        split: &Split,
        settings: Option<&TakeoverSettings>,
    ) -> Result<bool> {
        if let Some((schedule, at)) = cron_fire(split) {
            return Ok(self.retention().retires(&schedule, at));
        }
        if let Some(settings) = settings {
            return settings
                .snapshots
                .is_archived(split.id)
                .await
                .map_err(snapshot_backend_error);
        }
        Ok(false)
    }

    // ---- ConcurrencyLimiter ----

    pub async fn limit_acquire(
        &self,
        scope: &str,
        owner: &str,
        limit: usize,
        ttl: Duration,
    ) -> std::result::Result<Option<Lease>, LeaderOpError> {
        let phase = self.phase.lock().await;
        self.ensure_recovered(*phase).await?;
        let opt = ConcurrencyLimiter::acquire(&self.local, scope, owner, limit, ttl).await?;
        match opt {
            Some(l) => Ok(Some(self.export_lease(l)?)),
            None => Ok(None),
        }
    }

    pub async fn limit_renew(
        &self,
        lease: &Lease,
        ttl: Duration,
    ) -> std::result::Result<(), LeaderOpError> {
        self.ensure_active().await?;
        let local_l = self.import_lease(lease).await?;
        ConcurrencyLimiter::renew(&self.local, &local_l, ttl).await?;
        Ok(())
    }

    pub async fn limit_release(&self, lease: &Lease) -> std::result::Result<(), LeaderOpError> {
        self.ensure_active().await?;
        let local_l = self.import_lease(lease).await?;
        ConcurrencyLimiter::release(&self.local, &local_l).await?;
        Ok(())
    }

    // ---- WorkerRegistry ----

    pub async fn worker_register(
        &self,
        info: &WorkerInfo,
        ttl: Duration,
    ) -> std::result::Result<(), LeaderOpError> {
        self.ensure_active().await?;
        self.local.register(info, ttl).await?;
        Ok(())
    }

    pub async fn worker_heartbeat(
        &self,
        worker_id: &str,
        ttl: Duration,
    ) -> std::result::Result<(), LeaderOpError> {
        self.ensure_active().await?;
        self.local.heartbeat(worker_id, ttl).await?;
        Ok(())
    }

    pub async fn worker_deregister(
        &self,
        worker_id: &str,
    ) -> std::result::Result<(), LeaderOpError> {
        self.ensure_active().await?;
        self.local.deregister(worker_id).await?;
        Ok(())
    }

    pub async fn worker_list(&self) -> std::result::Result<Vec<WorkerRecord>, LeaderOpError> {
        self.ensure_active().await?;
        Ok(WorkerRegistry::list_workers(&self.local).await?)
    }

    // ---- RuntimeInspector ----

    pub async fn inspect_work_items(
        &self,
        limit: usize,
    ) -> std::result::Result<Vec<WorkItemInfo>, LeaderOpError> {
        self.ensure_active().await?;
        let mut items = self.local.list_work_items(limit).await?;
        for item in &mut items {
            if let Some(tok) = item.token {
                item.token = Some(self.token_offset.checked_add(tok).ok_or(Error::Overflow)?);
            }
        }
        Ok(items)
    }

    /// Like [`Self::inspect_work_items`] but only pending and leased items: the finished
    /// history is neither cloned nor sent over RPC.
    pub async fn inspect_active_work_items(
        &self,
        limit: usize,
    ) -> std::result::Result<Vec<WorkItemInfo>, LeaderOpError> {
        self.ensure_active().await?;
        let mut items = self.local.list_active_work_items(limit).await?;
        for item in &mut items {
            if let Some(tok) = item.token {
                item.token = Some(self.token_offset.checked_add(tok).ok_or(Error::Overflow)?);
            }
        }
        Ok(items)
    }

    pub async fn inspect_leases(
        &self,
        limit: usize,
    ) -> std::result::Result<Vec<LeaseInfo>, LeaderOpError> {
        self.ensure_active().await?;
        let mut items = self.local.list_leases(limit).await?;
        for item in &mut items {
            item.token = self
                .token_offset
                .checked_add(item.token)
                .ok_or(Error::Overflow)?;
        }
        Ok(items)
    }

    pub async fn inspect_checkpoint_tables(
        &self,
    ) -> std::result::Result<Vec<String>, LeaderOpError> {
        self.ensure_active().await?;
        let mut names = BTreeSet::new();
        for t in self.table_lister.list_tables().await? {
            if dse_core::is_snapshot_progress_key(&t) {
                continue;
            }
            if self.state_store.load(&t).await?.is_some() {
                names.insert(t);
            }
        }
        Ok(names.into_iter().collect())
    }
}

// ---- Takeover: snapshot, resubmission, reconcile ----

fn std_to_chrono(d: Duration) -> chrono::Duration {
    chrono::Duration::from_std(d).unwrap_or_else(|_| chrono::Duration::zero())
}

impl LeaderMemoryState {
    pub async fn phase(&self) -> TakeoverPhase {
        *self.phase.lock().await
    }

    /// Hold dispatch until [`Self::drive_takeover`] has loaded the snapshot and the grace
    /// window has passed. Called before the state is published to RPC callers.
    pub async fn hold_for_takeover(&self) {
        *self.phase.lock().await = TakeoverPhase::Loading {
            since: self.clock.now_utc(),
        };
    }

    /// Current memory state as a snapshot stamped with this leader's term.
    pub async fn export_snapshot(&self) -> Result<LeaderSnapshot> {
        let taken_at = self.clock.now_utc();
        let ex = self.local.export_coordination().await;
        let adopted = self.adopted.lock().await;
        let mut leases = Vec::with_capacity(ex.leases.len());
        for (l, expires_at) in ex.leases {
            let (owner, token) = match adopted.get(&l.key) {
                Some(a) if a.local == l => (a.old.owner.clone(), a.old.token),
                _ => (
                    l.owner.clone(),
                    self.token_offset
                        .checked_add(l.token)
                        .ok_or(Error::Overflow)?,
                ),
            };
            leases.push(SnapshotLease {
                key: l.key,
                owner,
                token,
                expires_at,
            });
        }
        let mut snap = LeaderSnapshot::empty(self.leader_term(), taken_at);
        let retention = self.retention.lock().unwrap_or_else(|e| e.into_inner());
        snap.work = ex
            .work
            .into_iter()
            .map(|r| SnapshotWork {
                finished_at: r.done.then(|| {
                    retention
                        .finished
                        .get(&r.split.id)
                        .copied()
                        .unwrap_or(taken_at)
                }),
                split: r.split,
                done: r.done,
                failed: r.failed,
                failure_reason: r.failure_reason,
            })
            .collect();
        snap.leases = leases;
        snap.fires = ex
            .fires
            .into_iter()
            .map(|(schedule, fire_at)| SnapshotFire { schedule, fire_at })
            .collect();
        snap.limits = ex.limits.into_iter().collect();
        snap.retired_through = retention.retired_through;
        snap.cron_watermarks = retention.cron_watermarks.clone();
        Ok(snap)
    }

    /// Merge an older term's snapshot: missing work items, fires and limits are added; its live
    /// leases are adopted (holders keep their token) for at least `hold`. Existing state wins.
    pub async fn restore_snapshot(&self, snap: &LeaderSnapshot, hold: Duration) -> Result<usize> {
        if snap.term >= self.leader_term() {
            return Err(Error::StaleToken);
        }
        self.local
            .restore_coordination(
                snap.work
                    .iter()
                    .map(|w| dse_coord_local::WorkRecord {
                        split: w.split.clone(),
                        done: w.done,
                        failed: w.failed,
                        failure_reason: w.failure_reason.clone(),
                    })
                    .collect(),
                snap.fires
                    .iter()
                    .map(|f| (f.schedule.clone(), f.fire_at))
                    .collect(),
                snap.limits.iter().map(|(k, v)| (k.clone(), *v)).collect(),
            )
            .await;
        {
            let mut retention = self.retention.lock().unwrap_or_else(|e| e.into_inner());
            retention.retired_through = retention.retired_through.max(snap.retired_through);
            // Restored live items must stay outside the time fence before anything checks it.
            for (schedule, at) in earliest_live_fires(snap.work.iter().map(|w| (&w.split, w.done)))
            {
                let cap = retention.live_caps.entry(schedule).or_insert(at);
                *cap = (*cap).min(at);
            }
            for (schedule, at) in &snap.cron_watermarks {
                let w = retention
                    .cron_watermarks
                    .entry(schedule.clone())
                    .or_insert(*at);
                *w = (*w).max(*at);
            }
            for item in snap.work.iter().filter(|item| item.done) {
                retention
                    .finished
                    .entry(item.split.id)
                    .or_insert(item.finished_at.unwrap_or(snap.taken_at));
            }
        }
        let now = self.clock.now_utc();
        let mut adopted = self.adopted.lock().await;
        let mut n = 0;
        for sl in &snap.leases {
            if sl.token > self.token_offset {
                continue;
            }
            let remaining = (sl.expires_at - now).to_std().unwrap_or_default().max(hold);
            if let Some(local) = self
                .local
                .adopt_lease(&sl.key, &sl.owner, remaining, None)
                .await?
            {
                adopted.insert(
                    sl.key.clone(),
                    Adopted {
                        old: Lease {
                            key: sl.key.clone(),
                            owner: sl.owner.clone(),
                            token: sl.token,
                        },
                        local,
                    },
                );
                n += 1;
            }
        }
        Ok(n)
    }

    /// A worker reports a work item it holds under a lease from an older leader. The holder
    /// keeps its token. A resubmission wins over an older pending lease for the same item.
    /// It loses to finished work or a lease this leader granted.
    pub async fn work_resubmit(
        &self,
        split: Split,
        lease: &Lease,
        ttl: Duration,
    ) -> std::result::Result<(), LeaderOpError> {
        self.ensure_active().await?;
        if lease.token > self.token_offset {
            return self.work_renew(lease, ttl).await;
        }
        if lease.key != format!("work:{}", split.id) {
            return Err(Error::InvalidInput(format!(
                "lease key {} does not match work item {}",
                lease.key, split.id
            ))
            .into());
        }
        let _queue = self.queue.lock().await;
        let settings = self.queue_settings().await?;
        let state = self.local.work_state(split.id).await;
        if state.is_none() && self.retired_work(&split, settings.as_ref()).await? {
            return Err(Error::StaleToken.into());
        }
        let mut adopted = self.adopted.lock().await;
        let mut replace = None;
        if let Some(a) = adopted.get(&lease.key) {
            if a.old == *lease {
                match WorkQueue::renew(&self.local, &a.local, ttl).await {
                    Ok(()) => return Ok(()),
                    // Expired: re-adopt below if nobody took it since.
                    Err(Error::StaleToken) => {}
                    Err(e) => return Err(e.into()),
                }
            } else if a.old.token > lease.token {
                return Err(Error::StaleToken.into());
            } else {
                replace = Some(a.local.clone());
            }
        }
        let mut replacing = None;
        match state {
            Some(false) => {}
            Some(true) => return Err(Error::StaleToken.into()),
            None => {
                replacing = settings.as_ref().map(|_| SnapshotWrite(self, false));
                if !self.clear_slot_for(&split).await? {
                    if let Some(write) = replacing.as_mut() {
                        write.1 = true;
                    }
                    return Err(Error::StaleToken.into());
                }
                self.local.reopen_work(split).await;
            }
        }
        let Some(local) = self
            .local
            .adopt_lease(&lease.key, &lease.owner, ttl, replace.as_ref())
            .await?
        else {
            return Err(Error::StaleToken.into());
        };
        adopted.insert(
            lease.key.clone(),
            Adopted {
                old: lease.clone(),
                local,
            },
        );
        drop(adopted);
        self.persist_queue(settings.as_ref()).await?;
        if let Some(write) = replacing.as_mut() {
            write.1 = true;
        }
        Ok(())
    }

    /// Before (re)opening `split`: another not-done item in the same slot that nobody holds is
    /// retired (the resubmitted one wins); one that is held makes the resubmission lose.
    async fn clear_slot_for(&self, split: &Split) -> Result<bool> {
        let reconciler = self
            .settings
            .lock()
            .await
            .as_ref()
            .and_then(|s| s.reconciler.clone());
        let Some(r) = reconciler else {
            return Ok(true);
        };
        let Some(slot) = r.slot(split) else {
            return Ok(true);
        };
        let mut superseded = Vec::new();
        for it in self.local.list_work_items(0).await? {
            if it.split.id == split.id
                || it.state.is_terminal()
                || r.slot(&it.split).as_deref() != Some(slot.as_str())
            {
                continue;
            }
            if it.state == dse_core::traits::WorkItemState::Leased {
                return Ok(false);
            }
            superseded.push(it.split.id);
        }
        for id in superseded {
            self.local.retire_work(id).await;
            self.record_finished(id);
        }
        Ok(true)
    }

    /// True if another active (non-terminal) item fills `split`'s reconciler slot.
    async fn slot_taken_by_other(&self, split: &Split) -> Result<bool> {
        let reconciler = self
            .settings
            .lock()
            .await
            .as_ref()
            .and_then(|s| s.reconciler.clone());
        let Some(r) = reconciler else {
            return Ok(false);
        };
        let Some(slot) = r.slot(split) else {
            return Ok(false);
        };
        Ok(self.local.list_work_items(0).await?.iter().any(|it| {
            it.split.id != split.id
                && !it.state.is_terminal()
                && r.slot(&it.split).as_deref() == Some(slot.as_str())
        }))
    }

    /// Enqueue one item for every desired slot that has no active (non-terminal) item.
    async fn reconcile(&self, r: &dyn QueueReconciler) -> Result<usize> {
        let desired = r.desired(self.leader_term()).await?;
        let mut filled: BTreeSet<String> = self
            .local
            .list_work_items(0)
            .await?
            .iter()
            .filter(|it| !it.state.is_terminal())
            .filter_map(|it| r.slot(&it.split))
            .collect();
        let mut added = 0;
        for (slot, split) in desired {
            if !filled.insert(slot.clone()) {
                continue;
            }
            match self.local.enqueue(split).await {
                Ok(()) => {
                    added += 1;
                    info!(slot = %slot, "takeover reconcile: re-enqueued missing item");
                }
                Err(Error::Conflict) => {}
                Err(e) => return Err(e),
            }
        }
        Ok(added)
    }

    /// Write a snapshot unless loading is still in progress.
    pub async fn save_snapshot(&self, settings: &TakeoverSettings) -> Result<()> {
        let _queue = self.queue.lock().await;
        if matches!(*self.phase.lock().await, TakeoverPhase::Loading { .. }) {
            return Ok(());
        }
        self.write_snapshot(settings).await
    }

    /// Explicit timeout for snapshot load/save I/O, strictly smaller than the election
    /// renewal margin (`lease_duration - renew_deadline`) so a slow metadata store cannot
    /// starve the election heartbeat loop.
    pub(crate) fn snapshot_io_timeout(&self, settings: &TakeoverSettings) -> Duration {
        let margin = self.lease_duration.saturating_sub(self.renew_deadline);
        let ceiling = if margin.is_zero() {
            (self.renew_deadline / 4).max(Duration::from_millis(1))
        } else {
            (margin / 2).max(Duration::from_millis(1))
        };
        match settings.snapshot_io_timeout {
            Some(t) if !t.is_zero() => t.min(ceiling),
            _ => ceiling.min(DEFAULT_SNAPSHOT_IO_TIMEOUT),
        }
    }

    /// All writers of a term publish snapshots under the same lock. A backend Conflict
    /// here is an I/O error, distinct from a duplicate enqueue.
    async fn write_snapshot(&self, settings: &TakeoverSettings) -> Result<()> {
        let mut write = SnapshotWrite(self, false);
        let io_timeout = self.snapshot_io_timeout(settings);
        self.ensure_active().await.map_err(|_| Error::StaleToken)?;
        let mut snap = self.export_snapshot().await?;
        let cutoff = (snap.taken_at - std_to_chrono(QUEUE_RETENTION))
            .max(snap.retired_through.unwrap_or(DateTime::<Utc>::MIN_UTC));
        let mut expired = BTreeSet::new();
        let mut archive = Vec::new();
        // Fold finished cron work into per-schedule watermarks. A watermark advances only
        // through finished fires that precede the schedule's earliest pending or leased fire
        // (a contiguous finished prefix), so it never covers live work: a late claim or a
        // resubmission of that work after a takeover must still be accepted.
        let compact_before = snap.taken_at - std_to_chrono(CRON_COMPACT_AFTER);
        let mut marks = std::mem::take(&mut snap.cron_watermarks);
        let earliest_live = earliest_live_fires(snap.work.iter().map(|w| (&w.split, w.done)));
        let mut finished_cron = Vec::new();
        for item in snap.work.iter().filter(|item| item.done) {
            if let Some((schedule, at)) = cron_fire(&item.split) {
                if item.finished_at.is_some_and(|f| f <= compact_before)
                    && earliest_live.get(&schedule).is_none_or(|live| at < *live)
                {
                    let w = marks.entry(schedule.clone()).or_insert(at);
                    *w = (*w).max(at);
                }
                let aged = item.finished_at.is_some_and(|f| f <= cutoff);
                finished_cron.push((item.split.id, schedule, at, aged));
            }
        }
        // A watermark is always below its schedule's earliest live fire, so the (capped)
        // time fence covers it once it is at or before the cutoff.
        marks.retain(|_, w| *w > cutoff);
        let next = QueueRetention {
            retired_through: Some(cutoff),
            cron_watermarks: marks,
            live_caps: earliest_live,
            finished: BTreeMap::new(),
        };
        for (id, schedule, at, aged) in finished_cron {
            if (aged && next.retires_by_time(&schedule, at))
                || next
                    .cron_watermarks
                    .get(&schedule)
                    .is_some_and(|w| at <= *w)
            {
                expired.insert(id);
            }
        }
        // Archive markers are permanent "never run again" records: finished items only.
        for item in snap
            .work
            .iter()
            .filter(|item| item.done && item.finished_at.is_some_and(|at| at <= cutoff))
        {
            if cron_fire(&item.split).is_none() && archive.len() < ARCHIVE_PER_SNAPSHOT {
                archive.push(item.split.id);
            }
        }
        if !archive.is_empty()
            && tokio::time::timeout(
                io_timeout,
                settings.snapshots.archive_finished(snap.term, &archive),
            )
            .await
            .map_err(|_| {
                Error::Backend(format!(
                    "leader snapshot: archive_finished timed out after {}ms",
                    io_timeout.as_millis()
                ))
            })?
            .map_err(snapshot_backend_error)?
        {
            expired.extend(archive);
        }
        snap.work.retain(|item| !expired.contains(&item.split.id));
        snap.fires
            .retain(|fire| !next.retires(&fire.schedule, fire.fire_at));
        snap.retired_through = Some(cutoff);
        snap.cron_watermarks = next.cron_watermarks.clone();
        tokio::time::timeout(io_timeout, settings.snapshots.save(&snap))
            .await
            .map_err(|_| {
                Error::Backend(format!(
                    "leader snapshot: save timed out after {}ms",
                    io_timeout.as_millis()
                ))
            })?
            .map_err(snapshot_backend_error)?;
        self.ensure_active().await.map_err(|_| Error::StaleToken)?;
        self.local
            .prune_finished(
                &expired.iter().copied().collect::<Vec<_>>(),
                |schedule, at| next.retires(schedule, at),
            )
            .await;
        if !expired.is_empty() {
            let mut adopted = self.adopted.lock().await;
            for id in &expired {
                adopted.remove(&format!("work:{id}"));
            }
        }
        {
            let mut retention = self.retention.lock().unwrap_or_else(|e| e.into_inner());
            retention.retired_through = next.retired_through;
            retention.cron_watermarks = next.cron_watermarks;
            retention.live_caps = next.live_caps;
            for id in expired {
                retention.finished.remove(&id);
            }
        }
        write.1 = true;
        Ok(())
    }

    /// Advance the takeover sequence; called after every election step while leader.
    /// An unreadable snapshot keeps queue admission and dispatch closed.
    /// Returns an error when the election Lease term regressed to or below the durable snapshot
    /// term (e.g. after Lease deletion/recreation), after explicitly resigning leadership.
    pub async fn drive_takeover(&self, settings: &TakeoverSettings) -> Result<()> {
        // Do not hold up a lease renewal waiting for an RPC's durable publication.
        let Ok(_queue) = self.queue.try_lock() else {
            return Ok(());
        };
        if !self.is_active().await {
            return Ok(());
        }
        *self.settings.lock().await = Some(settings.clone());
        let io_timeout = self.snapshot_io_timeout(settings);
        let now = self.clock.now_utc();
        let phase = *self.phase.lock().await;
        match phase {
            TakeoverPhase::Open | TakeoverPhase::Loading { .. } => {
                let since = match phase {
                    TakeoverPhase::Loading { since } => since,
                    _ => now,
                };
                *self.phase.lock().await = TakeoverPhase::Loading { since };
                let term = self.leader_term();
                match tokio::time::timeout(io_timeout, settings.snapshots.load()).await {
                    Ok(Ok(Some(snap))) if snap.term < term => {
                        self.recovering.store(true, Ordering::Release);
                        match self.restore_snapshot(&snap, settings.grace).await {
                            Ok(n) => info!(
                                term,
                                snapshot_term = snap.term,
                                items = snap.work.len(),
                                adopted_leases = n,
                                "loaded leader snapshot"
                            ),
                            Err(e) => {
                                warn!(term, error = %e, "restoring leader snapshot failed");
                                return Ok(());
                            }
                        }
                    }
                    Ok(Ok(Some(snap))) => {
                        error!(
                            term,
                            snapshot_term = snap.term,
                            "election lease term regressed to or below durable leader snapshot \
                             term (e.g. election Lease was deleted and recreated); resigning \
                             leadership — advance the election Lease term above {} before retrying",
                            snap.term
                        );
                        self.mark_stepped_down();
                        if let Some(election) = &self.election
                            && let Err(e) = election.resign(&self.leader_lease).await
                        {
                            warn!(
                                term,
                                snapshot_term = snap.term,
                                error = %e,
                                "resigning election lease after regressed snapshot term failed"
                            );
                        }
                        return Err(Error::Backend(format!(
                            "election lease term {term} regressed to or below durable leader \
                             snapshot term {}; resigned leadership",
                            snap.term
                        )));
                    }
                    Ok(Ok(None)) => {}
                    Ok(Err(e)) => {
                        warn!(term, error = %e, "loading leader snapshot failed; retrying");
                        return Ok(());
                    }
                    Err(_) => {
                        warn!(
                            term,
                            timeout_ms = io_timeout.as_millis(),
                            "loading leader snapshot timed out; retrying on next tick"
                        );
                        return Ok(());
                    }
                }
                let until = now + std_to_chrono(settings.grace);
                // Stamp the merged state with this term at once: fences older writers.
                if let Err(e) = self.write_snapshot(settings).await {
                    warn!(term, error = %e, "leader snapshot write failed");
                    return Ok(());
                }
                *self.phase.lock().await = TakeoverPhase::Holding { until };
                info!(term, %until, "holding dispatch for worker resubmissions");
            }
            TakeoverPhase::Holding { until } => {
                if now < until {
                    return Ok(());
                }
                if let Some(r) = &settings.reconciler
                    && self.recovering.load(Ordering::Acquire)
                {
                    match self.reconcile(r.as_ref()).await {
                        Ok(added) => {
                            info!(term = self.leader_term(), added, "takeover reconcile done")
                        }
                        Err(e) => {
                            // Keep holding and retry on the next step.
                            warn!(error = %e, "takeover reconcile failed; retrying");
                            return Ok(());
                        }
                    }
                }
                if let Err(e) = self.write_snapshot(settings).await {
                    warn!(error = %e, "leader snapshot write failed");
                    return Ok(());
                }
                *self.phase.lock().await = TakeoverPhase::Ready {
                    next_snapshot: now + std_to_chrono(settings.snapshot_interval),
                };
            }
            TakeoverPhase::Ready { next_snapshot } => {
                if now < next_snapshot {
                    return Ok(());
                }
                *self.phase.lock().await = TakeoverPhase::Ready {
                    next_snapshot: now + std_to_chrono(settings.snapshot_interval),
                };
                if let Err(e) = self.write_snapshot(settings).await {
                    warn!(error = %e, "leader snapshot write failed");
                }
            }
        }
        Ok(())
    }
}

fn snapshot_backend_error(error: Error) -> Error {
    match error {
        Error::StaleToken => Error::StaleToken,
        other => Error::Backend(format!("leader snapshot: {other}")),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{InspectorTableLister, ManualClock};

    async fn rebuild(clock: Arc<ManualClock>) -> LeaderMemoryState {
        let store = Arc::new(Local::default());
        LeaderMemoryState::rebuild(
            Lease {
                key: "leader".into(),
                owner: "pod".into(),
                token: 1 << 32,
            },
            clock,
            store.clone(),
            Arc::new(InspectorTableLister(store)),
            Duration::from_secs(10),
            Duration::from_secs(15),
        )
        .await
        .unwrap()
    }

    #[tokio::test]
    async fn snapshot_deadline_excludes_standby_age() {
        let clock = Arc::new(ManualClock::default());
        clock.advance(Duration::from_secs(2 * 60 * 60));
        let leader = rebuild(clock.clone()).await;
        leader
            .lease_acquire("maintenance", "worker", Duration::from_secs(10))
            .await
            .unwrap()
            .unwrap();
        let snap = leader.export_snapshot().await.unwrap();
        assert_eq!(
            snap.leases[0].expires_at - clock.now_utc(),
            chrono::Duration::seconds(10)
        );
    }
}
