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
use async_trait::async_trait;
use chrono::{DateTime, Utc};
use dse_coord_local::{Clock as LocalClock, Local};
use dse_core::traits::{
    Checkpoint, ConcurrencyLimiter, Lease, LeaseInfo, LeaseStore, LeasedSplit, RuntimeInspector,
    StateStore, TriggerDedup, WorkItemInfo, WorkQueue, WorkerInfo, WorkerRecord, WorkerRegistry,
};
use dse_core::{Error, FencingToken, Result, Split};
use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;
use tokio::sync::{Mutex, RwLock};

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
    recovered_checkpoints: BTreeMap<String, Checkpoint>,
    renew_deadline_at: Mutex<DateTime<Utc>>,
    lease_expires_at: Mutex<DateTime<Utc>>,
    stepped_down: AtomicBool,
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
        let mut recovered = BTreeMap::new();
        let mut max_cp_token: FencingToken = 0;

        for table in tables {
            if let Some(cp) = state_store.load(&table).await? {
                max_cp_token = max_cp_token.max(cp.token);
                recovered.insert(table, cp);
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
            recovered_checkpoints: recovered,
            renew_deadline_at: Mutex::new(renew_at),
            lease_expires_at: Mutex::new(expires_at),
            stepped_down: AtomicBool::new(false),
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

    pub fn recovered_checkpoints(&self) -> &BTreeMap<String, Checkpoint> {
        &self.recovered_checkpoints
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

    fn import_lease(&self, lease: &Lease) -> Result<Lease> {
        if lease.token <= self.token_offset {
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
        self.ensure_active().await?;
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
        let local_l = self.import_lease(lease)?;
        LeaseStore::renew(&self.local, &local_l, ttl).await?;
        Ok(())
    }

    pub async fn lease_release(&self, lease: &Lease) -> std::result::Result<(), LeaderOpError> {
        self.ensure_active().await?;
        let local_l = self.import_lease(lease)?;
        LeaseStore::release(&self.local, &local_l).await?;
        Ok(())
    }

    // ---- WorkQueue ----

    pub async fn work_enqueue(&self, split: Split) -> std::result::Result<(), LeaderOpError> {
        self.ensure_active().await?;
        self.local.enqueue(split).await?;
        Ok(())
    }

    pub async fn work_lease(
        &self,
        worker: &str,
        n: usize,
        ttl: Duration,
    ) -> std::result::Result<Vec<LeasedSplit>, LeaderOpError> {
        self.ensure_active().await?;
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
        let local_l = self.import_lease(lease)?;
        WorkQueue::renew(&self.local, &local_l, ttl).await?;
        Ok(())
    }

    pub async fn work_complete(&self, lease: &Lease) -> std::result::Result<(), LeaderOpError> {
        self.ensure_active().await?;
        let local_l = self.import_lease(lease)?;
        self.local.complete(&local_l).await?;
        Ok(())
    }

    pub async fn work_fail(
        &self,
        lease: &Lease,
        retryable: bool,
    ) -> std::result::Result<(), LeaderOpError> {
        self.ensure_active().await?;
        let local_l = self.import_lease(lease)?;
        self.local.fail(&local_l, retryable).await?;
        Ok(())
    }

    // ---- TriggerDedup ----

    pub async fn trigger_claim(
        &self,
        schedule: &str,
        fire_at: DateTime<Utc>,
    ) -> std::result::Result<bool, LeaderOpError> {
        self.ensure_active().await?;
        Ok(self.local.claim(schedule, fire_at).await?)
    }

    // ---- ConcurrencyLimiter ----

    pub async fn limit_acquire(
        &self,
        scope: &str,
        owner: &str,
        limit: usize,
        ttl: Duration,
    ) -> std::result::Result<Option<Lease>, LeaderOpError> {
        self.ensure_active().await?;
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
        let local_l = self.import_lease(lease)?;
        ConcurrencyLimiter::renew(&self.local, &local_l, ttl).await?;
        Ok(())
    }

    pub async fn limit_release(&self, lease: &Lease) -> std::result::Result<(), LeaderOpError> {
        self.ensure_active().await?;
        let local_l = self.import_lease(lease)?;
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
        let mut names: BTreeSet<String> = self.recovered_checkpoints.keys().cloned().collect();
        for t in self.table_lister.list_tables().await? {
            if self.state_store.load(&t).await?.is_some() {
                names.insert(t);
            }
        }
        Ok(names.into_iter().collect())
    }
}
