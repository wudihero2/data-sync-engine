//! Volatile single-process coordination. Clones share one backend; restarting
//! loses all state and fencing history. Never use independent instances as a cluster.
use async_trait::async_trait;
use chrono::{DateTime, Utc};
use dse_core::meta_columns::MetaColumnNamesRevision;
use dse_core::{Error, Result, Split, traits::*};
use serde_json::Value;
use std::{
    collections::{BTreeMap, BTreeSet},
    sync::Arc,
    time::Duration,
};
use tokio::sync::Mutex;

pub trait Clock: Send + Sync {
    fn now(&self) -> Duration;

    fn wall_anchor(&self) -> (Duration, DateTime<Utc>) {
        (self.now(), Utc::now())
    }
}
pub struct SystemClock(std::time::Instant);
impl Default for SystemClock {
    fn default() -> Self {
        Self(std::time::Instant::now())
    }
}
impl Clock for SystemClock {
    fn now(&self) -> Duration {
        self.0.elapsed()
    }
}
#[derive(Clone)]
struct Held {
    lease: Lease,
    until: Duration,
}
#[derive(Clone)]
struct HeldWorker {
    info: WorkerInfo,
    started: Duration,
    heartbeat: Duration,
    until: Duration,
}
/// Stored state of one work item in [`Local`] and in [`CoordinationExport`].
#[derive(Debug, Clone, PartialEq)]
pub struct WorkRecord {
    pub split: Split,
    pub done: bool,
    pub failed: bool,
    pub failure_reason: Option<String>,
}

impl WorkRecord {
    pub fn is_terminal(&self) -> bool {
        self.done || self.failed
    }
}

#[derive(Default)]
struct Data {
    token: u64,
    leases: BTreeMap<String, Held>,
    work: BTreeMap<u64, WorkRecord>,
    fires: BTreeSet<(String, DateTime<Utc>)>,
    limits: BTreeMap<String, usize>,
    checkpoints: BTreeMap<String, Checkpoint>,
    configs: BTreeMap<String, ConfigEntry>,
    meta_revisions: BTreeMap<String, Vec<MetaColumnNamesRevision>>,
    workers: BTreeMap<String, HeldWorker>,
    version: u64,
}
#[derive(Clone)]
pub struct Local {
    data: Arc<Mutex<Data>>,
    clock: Arc<dyn Clock>,
    base_wall: DateTime<Utc>,
    base_mono: Duration,
}
impl Default for Local {
    fn default() -> Self {
        Self::new(Arc::new(SystemClock::default()))
    }
}
impl Local {
    pub fn new(clock: Arc<dyn Clock>) -> Self {
        let (base_mono, base_wall) = clock.wall_anchor();
        Self {
            data: Arc::new(Mutex::new(Data::default())),
            clock,
            base_wall,
            base_mono,
        }
    }
    fn wall_time(&self, d: Duration) -> DateTime<Utc> {
        self.base_wall
            + chrono::Duration::from_std(d.saturating_sub(self.base_mono)).unwrap_or_default()
    }
    fn deadline(&self, ttl: Duration) -> Result<Duration> {
        if ttl.is_zero() {
            return Err(Error::InvalidInput("TTL must be positive".into()));
        }
        self.clock.now().checked_add(ttl).ok_or(Error::Overflow)
    }
    fn take(&self, d: &mut Data, key: String, owner: &str, ttl: Duration) -> Result<Option<Lease>> {
        let until = self.deadline(ttl)?;
        if d.leases
            .get(&key)
            .is_some_and(|h| h.until > self.clock.now())
        {
            return Ok(None);
        }
        d.token = d.token.checked_add(1).ok_or(Error::Overflow)?;
        let lease = Lease {
            key: key.clone(),
            owner: owner.into(),
            token: d.token,
        };
        d.leases.insert(
            key,
            Held {
                lease: lease.clone(),
                until,
            },
        );
        Ok(Some(lease))
    }
    fn validate(&self, d: &Data, l: &Lease) -> Result<()> {
        if d.leases
            .get(&l.key)
            .is_some_and(|h| h.lease == *l && h.until > self.clock.now())
        {
            Ok(())
        } else {
            Err(Error::StaleToken)
        }
    }
    async fn renew_inner(&self, l: &Lease, ttl: Duration) -> Result<()> {
        let mut d = self.data.lock().await;
        self.validate(&d, l)?;
        let until = self.deadline(ttl)?;
        d.leases.get_mut(&l.key).unwrap().until = until;
        Ok(())
    }
    async fn release_inner(&self, l: &Lease) -> Result<()> {
        let mut d = self.data.lock().await;
        self.validate(&d, l)?;
        d.leases.get_mut(&l.key).unwrap().until = self.clock.now();
        Ok(())
    }
    async fn complete_inner(&self, l: &Lease) -> Result<()> {
        let mut d = self.data.lock().await;
        self.validate(&d, l)?;
        let id = l
            .key
            .strip_prefix("work:")
            .and_then(|s| s.parse::<u64>().ok())
            .ok_or(Error::StaleToken)?;
        let rec = d.work.get_mut(&id).ok_or(Error::NotFound)?;
        rec.done = true;
        rec.failed = false;
        rec.failure_reason = None;
        d.leases.get_mut(&l.key).unwrap().until = self.clock.now();
        Ok(())
    }
    async fn fail_inner(&self, l: &Lease, retryable: bool, reason: Option<&str>) -> Result<()> {
        let mut d = self.data.lock().await;
        self.validate(&d, l)?;
        let id = l
            .key
            .strip_prefix("work:")
            .and_then(|s| s.parse::<u64>().ok())
            .ok_or(Error::StaleToken)?;
        let rec = d.work.get_mut(&id).ok_or(Error::NotFound)?;
        if retryable {
            rec.done = false;
            rec.failed = false;
            rec.failure_reason = None;
        } else {
            rec.done = false;
            rec.failed = true;
            rec.failure_reason = reason.map(str::to_string);
        }
        d.leases.get_mut(&l.key).unwrap().until = self.clock.now();
        Ok(())
    }
}
#[async_trait]
impl LeaseStore for Local {
    async fn acquire(&self, key: &str, owner: &str, ttl: Duration) -> Result<Option<Lease>> {
        self.take(
            &mut *self.data.lock().await,
            format!("lease:{key}"),
            owner,
            ttl,
        )
    }
    async fn renew(&self, l: &Lease, ttl: Duration) -> Result<()> {
        self.renew_inner(l, ttl).await
    }
    async fn release(&self, l: &Lease) -> Result<()> {
        self.release_inner(l).await
    }
}
#[async_trait]
impl LeaderElection for Local {
    async fn campaign(&self, owner: &str, ttl: Duration) -> Result<Option<Lease>> {
        self.take(&mut *self.data.lock().await, "leader".into(), owner, ttl)
    }
    async fn renew(&self, l: &Lease, ttl: Duration) -> Result<()> {
        self.renew_inner(l, ttl).await
    }
    async fn resign(&self, l: &Lease) -> Result<()> {
        self.release_inner(l).await
    }
}
#[async_trait]
impl WorkQueue for Local {
    async fn enqueue(&self, split: Split) -> Result<()> {
        let mut d = self.data.lock().await;
        if d.work.contains_key(&split.id) {
            return Err(Error::Conflict);
        }
        d.work.insert(
            split.id,
            WorkRecord {
                split,
                done: false,
                failed: false,
                failure_reason: None,
            },
        );
        Ok(())
    }
    async fn lease(&self, worker: &str, n: usize, ttl: Duration) -> Result<Vec<LeasedSplit>> {
        self.deadline(ttl)?;
        let mut d = self.data.lock().await;
        let mut splits: Vec<_> = d
            .work
            .values()
            .filter(|r| !r.is_terminal())
            .map(|r| r.split.clone())
            .collect();
        splits.sort_by_key(|s| (std::cmp::Reverse(s.estimated_rows.unwrap_or(0)), s.id));
        let mut result = Vec::new();
        for split in splits {
            if result.len() == n {
                break;
            }
            if let Some(lease) = self.take(&mut d, format!("work:{}", split.id), worker, ttl)? {
                result.push(LeasedSplit { split, lease });
            }
        }
        Ok(result)
    }
    async fn renew(&self, l: &Lease, ttl: Duration) -> Result<()> {
        self.renew_inner(l, ttl).await
    }
    async fn complete(&self, l: &Lease) -> Result<()> {
        self.complete_inner(l).await
    }
    async fn fail(&self, l: &Lease, retryable: bool) -> Result<()> {
        self.fail_inner(l, retryable, None).await
    }
    async fn fail_with_reason(
        &self,
        l: &Lease,
        retryable: bool,
        reason: Option<&str>,
    ) -> Result<()> {
        self.fail_inner(l, retryable, reason).await
    }
    async fn rerun(&self, split_id: u64) -> Result<()> {
        let mut d = self.data.lock().await;
        let rec = d.work.get_mut(&split_id).ok_or(Error::NotFound)?;
        if !rec.failed {
            return Err(Error::Conflict);
        }
        rec.failed = false;
        rec.done = false;
        rec.failure_reason = None;
        Ok(())
    }
    async fn item_state(&self, split_id: u64) -> Result<Option<WorkItemState>> {
        let now = self.clock.now();
        let d = self.data.lock().await;
        Ok(d.work.get(&split_id).map(|r| {
            if r.done {
                WorkItemState::Done
            } else if r.failed {
                WorkItemState::Failed
            } else if d
                .leases
                .get(&format!("work:{split_id}"))
                .is_some_and(|h| h.until > now)
            {
                WorkItemState::Leased
            } else {
                WorkItemState::Pending
            }
        }))
    }
    async fn cancel_pending(&self, split_id: u64, reason: &str) -> Result<bool> {
        let now = self.clock.now();
        let mut d = self.data.lock().await;
        let leased = d
            .leases
            .get(&format!("work:{split_id}"))
            .is_some_and(|h| h.until > now);
        match d.work.get_mut(&split_id) {
            Some(rec) if !rec.is_terminal() && !leased => {
                rec.failed = true;
                rec.failure_reason = Some(reason.to_string());
                Ok(true)
            }
            _ => Ok(false),
        }
    }
}
#[async_trait]
impl TriggerDedup for Local {
    async fn claim(&self, schedule: &str, fire_at: DateTime<Utc>) -> Result<bool> {
        Ok(self
            .data
            .lock()
            .await
            .fires
            .insert((schedule.into(), fire_at)))
    }
}
#[async_trait]
impl ConcurrencyLimiter for Local {
    async fn acquire(
        &self,
        scope: &str,
        owner: &str,
        limit: usize,
        ttl: Duration,
    ) -> Result<Option<Lease>> {
        self.deadline(ttl)?;
        let mut d = self.data.lock().await;
        if d.limits.get(scope).is_some_and(|old| *old != limit) {
            return Err(Error::Conflict);
        }
        d.limits.insert(scope.into(), limit);
        for slot in 0..limit {
            if let Some(l) = self.take(
                &mut d,
                format!("slot:{}:{scope}:{slot}", scope.len()),
                owner,
                ttl,
            )? {
                return Ok(Some(l));
            }
        }
        Ok(None)
    }
    async fn renew(&self, l: &Lease, ttl: Duration) -> Result<()> {
        self.renew_inner(l, ttl).await
    }
    async fn release(&self, l: &Lease) -> Result<()> {
        self.release_inner(l).await
    }
}
#[async_trait]
impl StateStore for Local {
    async fn load(&self, table: &str) -> Result<Option<Checkpoint>> {
        Ok(self.data.lock().await.checkpoints.get(table).cloned())
    }
    async fn save_batch(&self, updates: &[Checkpoint]) -> Result<()> {
        let mut d = self.data.lock().await;
        let mut next = d.checkpoints.clone();
        for c in updates {
            if next.get(&c.table).is_some_and(|old| old.token > c.token) {
                return Err(Error::StaleToken);
            }
            next.insert(c.table.clone(), c.clone());
        }
        d.checkpoints = next;
        Ok(())
    }
}
#[async_trait]
impl ConfigStore for Local {
    async fn get(&self, key: &str) -> Result<Option<ConfigEntry>> {
        Ok(self.data.lock().await.configs.get(key).cloned())
    }
    async fn put(&self, key: &str, expected: Option<u64>, value: Value) -> Result<ConfigEntry> {
        let mut d = self.data.lock().await;
        if d.configs.get(key).map(|e| e.version) != expected {
            return Err(Error::Conflict);
        }
        let entry = ConfigEntry {
            version: expected
                .unwrap_or(0)
                .checked_add(1)
                .ok_or(Error::Overflow)?,
            value,
        };
        if dse_core::traits::bumps_config_version(key) {
            d.version = d.version.checked_add(1).ok_or(Error::Overflow)?;
        }
        d.configs.insert(key.into(), entry.clone());
        Ok(entry)
    }
    async fn config_version(&self) -> Result<u64> {
        Ok(self.data.lock().await.version)
    }
}
#[async_trait]
impl WorkerRegistry for Local {
    async fn register(&self, info: &WorkerInfo, ttl: Duration) -> Result<()> {
        if info.id.trim().is_empty() {
            return Err(Error::InvalidInput("worker id must not be empty".into()));
        }
        let until = self.deadline(ttl)?;
        let now = self.clock.now();
        let mut d = self.data.lock().await;
        let started = d
            .workers
            .get(&info.id)
            .filter(|w| w.until > now)
            .map(|w| w.started)
            .unwrap_or(now);
        d.workers.insert(
            info.id.clone(),
            HeldWorker {
                info: info.clone(),
                started,
                heartbeat: now,
                until,
            },
        );
        Ok(())
    }
    async fn heartbeat(&self, worker_id: &str, ttl: Duration) -> Result<()> {
        let until = self.deadline(ttl)?;
        let now = self.clock.now();
        let mut d = self.data.lock().await;
        let w = d.workers.get_mut(worker_id).ok_or(Error::NotFound)?;
        if w.until <= now {
            return Err(Error::NotFound);
        }
        w.heartbeat = now;
        w.until = until;
        Ok(())
    }
    async fn deregister(&self, worker_id: &str) -> Result<()> {
        self.data.lock().await.workers.remove(worker_id);
        Ok(())
    }
    async fn list_workers(&self) -> Result<Vec<WorkerRecord>> {
        let now = self.clock.now();
        let d = self.data.lock().await;
        Ok(d.workers
            .values()
            .filter(|w| w.until > now)
            .map(|w| WorkerRecord {
                info: w.info.clone(),
                started_at: self.wall_time(w.started),
                heartbeat_at: self.wall_time(w.heartbeat),
                expires_at: self.wall_time(w.until),
            })
            .collect())
    }
}
#[async_trait]
impl RuntimeInspector for Local {
    async fn list_work_items(&self, limit: usize) -> Result<Vec<WorkItemInfo>> {
        self.work_items(limit, false).await
    }
    async fn list_active_work_items(&self, limit: usize) -> Result<Vec<WorkItemInfo>> {
        self.work_items(limit, true).await
    }
    async fn list_leases(&self, limit: usize) -> Result<Vec<LeaseInfo>> {
        let now = self.clock.now();
        let d = self.data.lock().await;
        let mut out: Vec<LeaseInfo> = d
            .leases
            .values()
            .map(|h| LeaseInfo {
                key: h.lease.key.clone(),
                owner: h.lease.owner.clone(),
                token: h.lease.token,
                expires_at: self.wall_time(h.until),
                active: h.until > now,
            })
            .collect();
        out.sort_by(|a, b| b.active.cmp(&a.active).then_with(|| a.key.cmp(&b.key)));
        if limit > 0 {
            out.truncate(limit);
        }
        Ok(out)
    }
    async fn current_leader(&self) -> Result<Option<LeaseInfo>> {
        let now = self.clock.now();
        let d = self.data.lock().await;
        Ok(d.leases
            .get("leader")
            .filter(|h| h.until > now)
            .map(|h| LeaseInfo {
                key: h.lease.key.clone(),
                owner: h.lease.owner.clone(),
                token: h.lease.token,
                expires_at: self.wall_time(h.until),
                active: true,
            }))
    }
    async fn list_workers(&self) -> Result<Vec<WorkerRecord>> {
        <Self as WorkerRegistry>::list_workers(self).await
    }
    async fn list_checkpoint_tables(&self) -> Result<Vec<String>> {
        Ok(self.data.lock().await.checkpoints.keys().cloned().collect())
    }
}

impl Local {
    /// Work items, active first, then failed, then done; `active_only` skips terminal
    /// (`Done` and `Failed`) items before cloning.
    async fn work_items(&self, limit: usize, active_only: bool) -> Result<Vec<WorkItemInfo>> {
        let now = self.clock.now();
        let d = self.data.lock().await;
        let mut items: Vec<&WorkRecord> = d
            .work
            .values()
            .filter(|r| !(active_only && r.is_terminal()))
            .collect();
        items.sort_by_key(|r| {
            (
                r.is_terminal(),
                r.done,
                std::cmp::Reverse(r.split.estimated_rows.unwrap_or(0)),
                r.split.id,
            )
        });
        let take_n = if limit == 0 { items.len() } else { limit };
        Ok(items
            .into_iter()
            .take(take_n)
            .map(|r| {
                let lease_key = format!("work:{}", r.split.id);
                let active_lease = d.leases.get(&lease_key).filter(|h| h.until > now);
                let state = if r.done {
                    WorkItemState::Done
                } else if r.failed {
                    WorkItemState::Failed
                } else if active_lease.is_some() {
                    WorkItemState::Leased
                } else {
                    WorkItemState::Pending
                };
                WorkItemInfo {
                    split: r.split.clone(),
                    state,
                    owner: (!r.is_terminal())
                        .then(|| active_lease.map(|h| h.lease.owner.clone()))
                        .flatten(),
                    token: (!r.is_terminal())
                        .then(|| active_lease.map(|h| h.lease.token))
                        .flatten(),
                    expires_at: (!r.is_terminal())
                        .then(|| active_lease.map(|h| self.wall_time(h.until)))
                        .flatten(),
                    failure_reason: r.failed.then(|| r.failure_reason.clone()).flatten(),
                }
            })
            .collect())
    }
}

/// Coordination state of a [`Local`] (work items, live leases, trigger-dedup records, scope
/// limits) for a leader snapshot. Lease deadlines are wall-clock instants.
#[derive(Debug, Clone, Default)]
pub struct CoordinationExport {
    pub work: Vec<WorkRecord>,
    pub leases: Vec<(Lease, DateTime<Utc>)>,
    pub fires: Vec<(String, DateTime<Utc>)>,
    pub limits: Vec<(String, usize)>,
}

impl Local {
    /// Export the coordination state (only leases that are still live).
    pub async fn export_coordination(&self) -> CoordinationExport {
        let now = self.clock.now();
        let d = self.data.lock().await;
        CoordinationExport {
            work: d.work.values().cloned().collect(),
            leases: d
                .leases
                .values()
                .filter(|h| h.until > now)
                .map(|h| (h.lease.clone(), self.wall_time(h.until)))
                .collect(),
            fires: d.fires.iter().cloned().collect(),
            limits: d.limits.iter().map(|(k, v)| (k.clone(), *v)).collect(),
        }
    }

    /// Restore work items, trigger-dedup records and scope limits that are missing; never
    /// overrides existing entries.
    pub async fn restore_coordination(
        &self,
        work: Vec<WorkRecord>,
        fires: Vec<(String, DateTime<Utc>)>,
        limits: Vec<(String, usize)>,
    ) {
        let mut d = self.data.lock().await;
        for rec in work {
            d.work.entry(rec.split.id).or_insert(rec);
        }
        d.fires.extend(fires);
        for (scope, limit) in limits {
            d.limits.entry(scope).or_insert(limit);
        }
    }

    /// `Some(terminal)` (`done || failed`) if work item `id` exists.
    pub async fn work_state(&self, id: u64) -> Option<bool> {
        self.data
            .lock()
            .await
            .work
            .get(&id)
            .map(WorkRecord::is_terminal)
    }

    /// Drop only `Done` queue entries (never `Failed` entries so operators can inspect/rerun
    /// them) and the fire keys `retired` selects, after the caller published their durable
    /// replacement.
    pub async fn prune_finished(&self, ids: &[u64], retired: impl Fn(&str, DateTime<Utc>) -> bool) {
        let mut d = self.data.lock().await;
        for id in ids {
            if d.work.get(id).is_some_and(|r| r.done) {
                d.work.remove(id);
                d.leases.remove(&format!("work:{id}"));
            }
        }
        d.fires
            .retain(|(schedule, fire_at)| !retired(schedule, *fire_at));
    }

    /// Insert `split` if missing, or mark an existing non-terminal item pending.
    pub async fn reopen_work(&self, split: Split) {
        let mut d = self.data.lock().await;
        d.work
            .entry(split.id)
            .and_modify(|e| {
                e.done = false;
                e.failed = false;
                e.failure_reason = None;
            })
            .or_insert(WorkRecord {
                split,
                done: false,
                failed: false,
                failure_reason: None,
            });
    }

    /// Mark work item `id` done without a lease (superseded by another item).
    pub async fn retire_work(&self, id: u64) {
        if let Some(e) = self.data.lock().await.work.get_mut(&id) {
            e.done = true;
            e.failed = false;
            e.failure_reason = None;
        }
    }

    /// Take the raw lease key `key` (as found in [`Lease::key`], e.g. `work:7`) for `owner`
    /// with a fresh token. If the key is held, it is taken only when the current holder is
    /// exactly `replace`.
    pub async fn adopt_lease(
        &self,
        key: &str,
        owner: &str,
        ttl: Duration,
        replace: Option<&Lease>,
    ) -> Result<Option<Lease>> {
        let mut d = self.data.lock().await;
        if let Some(r) = replace
            && d.leases.get(key).is_some_and(|h| h.lease == *r)
        {
            d.leases.remove(key);
        }
        self.take(&mut d, key.to_string(), owner, ttl)
    }
}

impl Local {
    /// Append one immutable [`MetaColumnNamesRevision`] row for a target table.
    /// Rejects duplicate or out-of-order versions with [`Error::Conflict`].
    pub async fn append_meta_revision(&self, rev: &MetaColumnNamesRevision) -> Result<()> {
        if rev.table.trim().is_empty() || rev.version == 0 {
            return Err(Error::InvalidInput(
                "meta column revision requires non-empty table and version >= 1".into(),
            ));
        }
        let mut d = self.data.lock().await;
        let entry = d.meta_revisions.entry(rev.table.clone()).or_default();
        if entry.iter().any(|existing| existing.version >= rev.version) {
            return Err(Error::Conflict);
        }
        entry.push(rev.clone());
        Ok(())
    }

    /// List all [`MetaColumnNamesRevision`] rows for `table` ordered ascending by version.
    pub async fn list_meta_revisions(&self, table: &str) -> Result<Vec<MetaColumnNamesRevision>> {
        let d = self.data.lock().await;
        Ok(d.meta_revisions.get(table).cloned().unwrap_or_default())
    }

    /// Return the latest [`MetaColumnNamesRevision`] for `table`, if any.
    pub async fn latest_meta_revision(
        &self,
        table: &str,
    ) -> Result<Option<MetaColumnNamesRevision>> {
        let d = self.data.lock().await;
        Ok(d.meta_revisions.get(table).and_then(|v| v.last().cloned()))
    }
}
