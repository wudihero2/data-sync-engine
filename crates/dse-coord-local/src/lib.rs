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
#[derive(Default)]
struct Data {
    token: u64,
    leases: BTreeMap<String, Held>,
    work: BTreeMap<u64, (Split, bool)>,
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
}
impl Default for Local {
    fn default() -> Self {
        Self::new(Arc::new(SystemClock::default()))
    }
}
impl Local {
    pub fn new(clock: Arc<dyn Clock>) -> Self {
        Self {
            data: Arc::new(Mutex::new(Data::default())),
            clock,
            base_wall: Utc::now(),
        }
    }
    fn wall_time(&self, d: Duration) -> DateTime<Utc> {
        self.base_wall + chrono::Duration::from_std(d).unwrap_or_else(|_| chrono::Duration::zero())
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
    async fn finish(&self, l: &Lease, retry: bool) -> Result<()> {
        let mut d = self.data.lock().await;
        self.validate(&d, l)?;
        let id = l
            .key
            .strip_prefix("work:")
            .and_then(|s| s.parse::<u64>().ok())
            .ok_or(Error::StaleToken)?;
        d.work.get_mut(&id).ok_or(Error::NotFound)?.1 = !retry;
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
        d.work.insert(split.id, (split, false));
        Ok(())
    }
    async fn lease(&self, worker: &str, n: usize, ttl: Duration) -> Result<Vec<LeasedSplit>> {
        self.deadline(ttl)?;
        let mut d = self.data.lock().await;
        let mut splits: Vec<_> = d
            .work
            .values()
            .filter(|(_, done)| !*done)
            .map(|(s, _)| s.clone())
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
        self.finish(l, false).await
    }
    async fn fail(&self, l: &Lease, retryable: bool) -> Result<()> {
        self.finish(l, retryable).await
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
        d.version = d.version.checked_add(1).ok_or(Error::Overflow)?;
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
        let now = self.clock.now();
        let d = self.data.lock().await;
        let mut items: Vec<&(Split, bool)> = d.work.values().collect();
        items.sort_by_key(|(s, done)| {
            (
                *done,
                std::cmp::Reverse(s.estimated_rows.unwrap_or(0)),
                s.id,
            )
        });
        let take_n = if limit == 0 { items.len() } else { limit };
        Ok(items
            .into_iter()
            .take(take_n)
            .map(|(split, done)| {
                let lease_key = format!("work:{}", split.id);
                let active_lease = d.leases.get(&lease_key).filter(|h| h.until > now);
                let state = if *done {
                    WorkItemState::Done
                } else if active_lease.is_some() {
                    WorkItemState::Leased
                } else {
                    WorkItemState::Pending
                };
                WorkItemInfo {
                    split: split.clone(),
                    state,
                    owner: active_lease.map(|h| h.lease.owner.clone()),
                    token: active_lease.map(|h| h.lease.token),
                    expires_at: active_lease.map(|h| self.wall_time(h.until)),
                }
            })
            .collect())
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
