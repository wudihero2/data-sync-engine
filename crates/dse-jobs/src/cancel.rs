//! Cooperative cancel of queued and running jobs.
//!
//! All cancel requests live in **one** bounded ConfigStore entry, [`CANCEL_RECORDS_KEY`]: a
//! map from work item (split) id to a small [`CancelRecord`]. The ConfigStore is the one store
//! every coordination backend provides (PG, SQLite, Kubernetes, S3), and keys under
//! `job_cancel:` never bump the global `config_version`
//! ([`dse_core::traits::bumps_config_version`]), so a cancel never makes workers or servers
//! reload configuration (and never disturbs a running CDC stream).
//!
//! Lifecycle of a record (`state`):
//! - `requested`: written by [`request_cancel`] (API, CLI, console, scheduler). Only this state
//!   cancels a job.
//! - `applied`: the worker stopped the job at a safe point; the work item failed with
//!   [`dse_core::Error::Cancelled`] and is not retried.
//! - `moot`: the job ended (succeeded or failed) before it reached a safe point, for example
//!   while it was swapping, or the request arrived after the job had ended (maintenance finds
//!   its work item done, failed or gone, [`prune_cancel_records`]).
//! - `cleared`: a rerun of the work item withdrew an unapplied request ([`rerun_job`]).
//!
//! Bounds: writes are compare-and-swap with at most [`CANCEL_WRITE_ATTEMPTS`] attempts. Every
//! write and every [`prune_cancel_records`] pass (server session pruner) drops resolved
//! records older than [`CANCEL_RESOLVED_RETENTION`]; a maintenance pass also resolves up to
//! [`CANCEL_ORPHAN_CHECKS_PER_PASS`] `requested` records older than [`CANCEL_ORPHAN_GRACE`]
//! whose work item is no longer active (one keyed `item_state` read each), so orphaned requests
//! expire too and never fill the cap. The map never holds more than
//! [`CANCEL_RECORDS_MAX`] records: past that the oldest resolved records go next, and if every
//! record is still `requested` a new request is refused, never evicting a pending one.
//!
//! The worker side is [`CancelWatcher`]: it registers each job it runs and polls with **one**
//! `get` of the map per interval (none while idle), then sets the job's [`CancelToken`]. Job
//! loops observe the token at safe points only.

use crate::{JobAction, JobSpec};
use chrono::{DateTime, Utc};
use dse_core::traits::{ConfigStore, WorkItemState, WorkQueue};
use dse_core::{CancelToken, Error, Result};
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, HashMap};
use std::sync::{Arc, Mutex};
use std::time::Duration;

/// The one ConfigStore key holding every cancel record. It is under
/// [`dse_core::traits::JOB_CANCEL_KEY_PREFIX`], so writes never bump `config_version`.
pub const CANCEL_RECORDS_KEY: &str = "job_cancel:records";

/// Most records the map holds (pending requests are never evicted to stay under it).
pub const CANCEL_RECORDS_MAX: usize = 1000;

/// Resolved records (`applied`, `moot`, `cleared`) older than this are dropped.
pub const CANCEL_RESOLVED_RETENTION: chrono::Duration = chrono::Duration::days(7);

/// Compare-and-swap attempts per write before giving up with `Conflict`.
pub const CANCEL_WRITE_ATTEMPTS: u32 = 8;

/// Default interval between two watcher polls.
pub const DEFAULT_CANCEL_POLL_INTERVAL: Duration = Duration::from_secs(5);

/// A `requested` record younger than this is never resolved by maintenance (its job may be
/// about to start or to report).
pub const CANCEL_ORPHAN_GRACE: chrono::Duration = chrono::Duration::minutes(5);

/// Most work item state lookups (one keyed read each) per maintenance pass.
pub const CANCEL_ORPHAN_CHECKS_PER_PASS: usize = 100;

/// Longest reason kept in a record.
pub const CANCEL_REASON_MAX_CHARS: usize = 200;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum CancelState {
    Requested,
    Applied,
    Moot,
    Cleared,
}

impl CancelState {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Requested => "requested",
            Self::Applied => "applied",
            Self::Moot => "moot",
            Self::Cleared => "cleared",
        }
    }
}

/// A cancel request and what became of it (kept small: the map holds up to 1000).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CancelRecord {
    pub job_id: u64,
    pub state: CancelState,
    pub requested_by: String,
    pub requested_at: DateTime<Utc>,
    /// At most [`CANCEL_REASON_MAX_CHARS`] characters.
    pub reason: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub resolved_at: Option<DateTime<Utc>>,
}

/// Whether jobs of this kind stop at safe points on a cancel request. CDC streams,
/// SwitchSource, Replay and RenameMetaColumns are not cancellable this way.
pub fn is_cancellable(action: &JobAction) -> bool {
    matches!(
        action,
        JobAction::BatchIncr(_)
            | JobAction::Full(_)
            | JobAction::DataInit(_)
            | JobAction::Reconcile(_)
            | JobAction::Dq(_)
            | JobAction::Purge(_)
    )
}

/// Whether the worker ends a cancelled job before it starts (before slots, reads or DDL).
/// `false` for DataInit and Full: a retry of one whose swap already committed must run swap
/// recovery first, so they check at their own entry once they know no swap is pending.
pub fn cancel_stops_before_start(split: &dse_core::Split) -> bool {
    !matches!(
        JobSpec::from_split(split)
            .and_then(std::result::Result::ok)
            .map(|s| s.action),
        Some(JobAction::DataInit(_) | JobAction::Full(_))
    )
}

/// Refuse kinds that do not stop at safe points.
pub fn ensure_cancellable(spec: &JobSpec) -> Result<()> {
    if is_cancellable(&spec.action) {
        Ok(())
    } else {
        Err(Error::InvalidInput(format!(
            "{} jobs cannot be cancelled (only BatchIncr, Full, DataInit, Reconcile, DQ and Purge)",
            spec.kind_name()
        )))
    }
}

type Records = BTreeMap<u64, CancelRecord>;

/// The map with its entry version (`None`: no entry yet).
async fn load_all(store: &dyn ConfigStore) -> Result<(Option<u64>, Records)> {
    match store.get(CANCEL_RECORDS_KEY).await? {
        Some(e) => {
            let map: Records = serde_json::from_value(e.value)
                .map_err(|e| Error::Backend(format!("invalid cancel records: {e}")))?;
            Ok((Some(e.version), map))
        }
        None => Ok((None, Records::new())),
    }
}

/// Drop resolved records older than the retention. Returns how many were dropped.
fn drop_expired(map: &mut Records, now: DateTime<Utc>) -> usize {
    let cutoff = now - CANCEL_RESOLVED_RETENTION;
    let before = map.len();
    map.retain(|_, r| {
        r.state == CancelState::Requested || r.resolved_at.is_none_or(|t| t >= cutoff)
    });
    before - map.len()
}

/// Bring the map to at most [`CANCEL_RECORDS_MAX`] records by dropping the oldest resolved
/// ones. Never drops a `requested` record: `Err` if they alone exceed the cap.
fn enforce_cap(map: &mut Records) -> Result<()> {
    if map.len() <= CANCEL_RECORDS_MAX {
        return Ok(());
    }
    let mut resolved: Vec<(DateTime<Utc>, u64)> = map
        .values()
        .filter(|r| r.state != CancelState::Requested)
        .map(|r| (r.resolved_at.unwrap_or(r.requested_at), r.job_id))
        .collect();
    resolved.sort();
    let excess = map.len() - CANCEL_RECORDS_MAX;
    for (_, id) in resolved.into_iter().take(excess) {
        map.remove(&id);
    }
    if map.len() > CANCEL_RECORDS_MAX {
        return Err(Error::InvalidInput(format!(
            "too many pending cancel requests (limit {CANCEL_RECORDS_MAX}); no pending request \
             is evicted, retry once workers have resolved some"
        )));
    }
    Ok(())
}

/// Read-modify-write of the map with compare-and-swap. `edit` returns the value to hand back
/// and whether the map changed (no write when it did not).
async fn update<T>(
    store: &dyn ConfigStore,
    now: DateTime<Utc>,
    mut edit: impl FnMut(&mut Records) -> Result<(T, bool)>,
) -> Result<T> {
    for _ in 0..CANCEL_WRITE_ATTEMPTS {
        let (version, mut map) = load_all(store).await?;
        let expired = drop_expired(&mut map, now) > 0;
        let (out, changed) = edit(&mut map)?;
        if !changed && !expired {
            return Ok(out);
        }
        enforce_cap(&mut map)?;
        let value = serde_json::to_value(&map)
            .map_err(|e| Error::Backend(format!("serialize cancel records: {e}")))?;
        match store.put(CANCEL_RECORDS_KEY, version, value).await {
            Ok(_) => return Ok(out),
            Err(Error::Conflict) => continue,
            Err(e) => return Err(e),
        }
    }
    Err(Error::Conflict)
}

/// The record of `job_id` with the map's entry version.
pub async fn load_cancel(
    store: &dyn ConfigStore,
    job_id: u64,
) -> Result<Option<(u64, CancelRecord)>> {
    let (version, mut map) = load_all(store).await?;
    Ok(map.remove(&job_id).map(|r| (version.unwrap_or(0), r)))
}

/// Ask the job `job_id` to stop at its next safe point (or at its start if it is still
/// queued). Idempotent: a pending request is returned unchanged. The API, console and CLI
/// call it; the scheduler's `overlap_policy: cancel_old` does not yet (it cancels only a still
/// pending run with `WorkQueue::cancel_pending`), but it can call this for a running one.
///
/// The caller checks that the job exists and is cancellable ([`ensure_cancellable`]); a request
/// for a job that already ended is resolved `moot` by maintenance ([`prune_cancel_records`]).
/// Refused (`InvalidInput`) if [`CANCEL_RECORDS_MAX`] requests are already pending.
pub async fn request_cancel(
    store: &dyn ConfigStore,
    job_id: u64,
    requested_by: &str,
    reason: &str,
    now: DateTime<Utc>,
) -> Result<CancelRecord> {
    let mut reason: String = reason
        .trim()
        .chars()
        .take(CANCEL_REASON_MAX_CHARS)
        .collect();
    if reason.is_empty() {
        reason = format!("cancel requested by {requested_by}")
            .chars()
            .take(CANCEL_REASON_MAX_CHARS)
            .collect();
    }
    let record = CancelRecord {
        job_id,
        state: CancelState::Requested,
        requested_by: requested_by.to_string(),
        requested_at: now,
        reason,
        resolved_at: None,
    };
    update(store, now, |map| match map.get(&job_id) {
        Some(r) if r.state == CancelState::Requested => Ok((r.clone(), false)),
        _ => {
            map.insert(job_id, record.clone());
            Ok((record.clone(), true))
        }
    })
    .await
}

/// Move a `requested` record to `to` (`applied`, `moot` or `cleared`). Returns the new record,
/// or `None` if there was no pending request (nothing to resolve). `resolved_by` and `detail`
/// go to the log (the record stays small).
pub async fn resolve_cancel(
    store: &dyn ConfigStore,
    job_id: u64,
    to: CancelState,
    resolved_by: &str,
    detail: &str,
    now: DateTime<Utc>,
) -> Result<Option<CancelRecord>> {
    if to == CancelState::Requested {
        return Err(Error::InvalidInput(
            "resolve_cancel needs a final state".into(),
        ));
    }
    let out = update(store, now, |map| match map.get_mut(&job_id) {
        Some(r) if r.state == CancelState::Requested => {
            r.state = to;
            r.resolved_at = Some(now);
            Ok((Some(r.clone()), true))
        }
        _ => Ok((None, false)),
    })
    .await?;
    if out.is_some() {
        tracing::info!(
            job_id,
            state = to.as_str(),
            resolved_by,
            detail,
            "cancel request resolved"
        );
    }
    Ok(out)
}

/// Withdraw a pending request before a rerun of the same work item, so the rerun is not
/// cancelled by a request made for the earlier run.
pub async fn clear_cancel(
    store: &dyn ConfigStore,
    job_id: u64,
    cleared_by: &str,
    now: DateTime<Utc>,
) -> Result<Option<CancelRecord>> {
    resolve_cancel(
        store,
        job_id,
        CancelState::Cleared,
        cleared_by,
        "withdrawn by a rerun",
        now,
    )
    .await
}

/// Rotating maintenance cursor `(requested_at, job_id)` so repeated [`prune_cancel_records`]
/// passes advance past older live entries instead of starving newer orphaned cancel records.
static ORPHAN_PRUNE_CURSOR: Mutex<Option<(DateTime<Utc>, u64)>> = Mutex::new(None);

/// Periodic maintenance (server session pruner): drop resolved records older than the
/// retention and, given the work queue, mark `moot` the `requested` records whose job is no
/// longer active (done, failed or gone; at most [`CANCEL_ORPHAN_CHECKS_PER_PASS`] per pass past
/// [`CANCEL_ORPHAN_GRACE`], rotating fairly across all eligible records, one keyed `item_state`
/// read each). Individual lookup errors are skipped so one transient failure does not abort the
/// pass. One `get` of the map; a write only if something changed. Returns how many records were
/// dropped or resolved.
pub async fn prune_cancel_records(
    store: &dyn ConfigStore,
    queue: Option<&dyn WorkQueue>,
    now: DateTime<Utc>,
) -> Result<usize> {
    let (_, map) = load_all(store).await?;
    let mut orphans: BTreeMap<u64, DateTime<Utc>> = BTreeMap::new();
    if let Some(queue) = queue {
        let cutoff = now - CANCEL_ORPHAN_GRACE;
        let mut pending: Vec<&CancelRecord> = map
            .values()
            .filter(|r| r.state == CancelState::Requested && r.requested_at <= cutoff)
            .collect();
        pending.sort_by_key(|r| (r.requested_at, r.job_id));
        if !pending.is_empty() {
            let cursor = *ORPHAN_PRUNE_CURSOR
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            let start = match cursor {
                Some(c) => {
                    let idx = pending.partition_point(|r| (r.requested_at, r.job_id) <= c);
                    if idx >= pending.len() { 0 } else { idx }
                }
                None => 0,
            };
            let mut last_seen = cursor;
            for r in pending[start..]
                .iter()
                .chain(&pending[..start])
                .take(CANCEL_ORPHAN_CHECKS_PER_PASS)
            {
                last_seen = Some((r.requested_at, r.job_id));
                match queue.item_state(r.job_id).await {
                    Ok(None | Some(WorkItemState::Done | WorkItemState::Failed)) => {
                        orphans.insert(r.job_id, r.requested_at);
                    }
                    Ok(Some(WorkItemState::Pending | WorkItemState::Leased)) => {}
                    Err(e) => {
                        tracing::warn!(
                            job_id = r.job_id,
                            error = %e,
                            "cancel maintenance: work item state unknown; skipping record"
                        );
                    }
                }
            }
            *ORPHAN_PRUNE_CURSOR
                .lock()
                .unwrap_or_else(|e| e.into_inner()) = last_seen;
        }
    }
    for _ in 0..CANCEL_WRITE_ATTEMPTS {
        let (version, mut map) = load_all(store).await?;
        let mut changed = drop_expired(&mut map, now);
        for (id, requested_at) in &orphans {
            // Only the request seen above: a newer one (after a rerun) stays.
            if let Some(r) = map.get_mut(id)
                && r.state == CancelState::Requested
                && r.requested_at == *requested_at
            {
                r.state = CancelState::Moot;
                r.resolved_at = Some(now);
                changed += 1;
                tracing::info!(
                    job_id = id,
                    "cancel request resolved as moot: its job is no longer active"
                );
            }
        }
        if changed == 0 {
            return Ok(0);
        }
        let value = serde_json::to_value(&map)
            .map_err(|e| Error::Backend(format!("serialize cancel records: {e}")))?;
        match store.put(CANCEL_RECORDS_KEY, version, value).await {
            Ok(_) => return Ok(changed),
            Err(Error::Conflict) => continue,
            Err(e) => return Err(e),
        }
    }
    Err(Error::Conflict)
}

/// Rerun a failed work item: withdraw its pending cancel request **first**, then return it to
/// pending, so no worker can lease the rerun and read the request made for the earlier run.
/// `NotFound` if absent, `Conflict` if not failed (a live request on a pending or running job is
/// never cleared). A failed withdrawal fails the rerun (the item stays failed).
pub async fn rerun_job(
    queue: &dyn WorkQueue,
    store: &dyn ConfigStore,
    job_id: u64,
    by: &str,
    now: DateTime<Utc>,
) -> Result<()> {
    match queue.item_state(job_id).await? {
        None => return Err(Error::NotFound),
        Some(WorkItemState::Failed) => {}
        Some(_) => return Err(Error::Conflict),
    }
    clear_cancel(store, job_id, by, now).await?;
    queue.rerun(job_id).await
}

type Registry = Arc<Mutex<HashMap<u64, CancelToken>>>;

/// Worker-side observer of cancel requests for the jobs this worker runs.
#[derive(Clone)]
pub struct CancelWatcher {
    store: Arc<dyn ConfigStore>,
    running: Registry,
}

/// Keeps a job registered with its [`CancelWatcher`]; unregisters on drop.
pub struct CancelRegistration {
    running: Registry,
    job_id: u64,
    token: CancelToken,
}

impl CancelRegistration {
    pub fn token(&self) -> CancelToken {
        self.token.clone()
    }
}

impl Drop for CancelRegistration {
    fn drop(&mut self) {
        if let Ok(mut m) = self.running.lock() {
            m.remove(&self.job_id);
        }
    }
}

impl CancelWatcher {
    pub fn new(store: Arc<dyn ConfigStore>) -> Self {
        Self {
            store,
            running: Arc::default(),
        }
    }

    /// Register job `job_id` before it runs. One read: a request made while the job was queued
    /// cancels it before any work. A read error does not block the job (the next poll retries).
    pub async fn register(&self, job_id: u64) -> CancelRegistration {
        let token = CancelToken::new();
        match load_cancel(self.store.as_ref(), job_id).await {
            Ok(Some((_, r))) if r.state == CancelState::Requested => {
                token.cancel(cancel_message(&r));
            }
            Ok(_) => {}
            Err(e) => tracing_warn(job_id, &e),
        }
        if let Ok(mut m) = self.running.lock() {
            m.insert(job_id, token.clone());
        }
        CancelRegistration {
            running: Arc::clone(&self.running),
            job_id,
            token,
        }
    }

    /// Jobs registered right now.
    pub fn running_jobs(&self) -> usize {
        self.running.lock().map(|m| m.len()).unwrap_or(0)
    }

    /// One poll: one `get` of the cancel map (none while nothing runs, whatever the job
    /// count), then cancel the tokens of running jobs with a `requested` record. Returns how
    /// many were cancelled.
    pub async fn poll_once(&self) -> Result<usize> {
        let ids: Vec<(u64, CancelToken)> = {
            let m = self
                .running
                .lock()
                .map_err(|_| Error::Backend("cancel registry poisoned".into()))?;
            m.iter()
                .filter(|(_, t)| !t.is_cancelled())
                .map(|(id, t)| (*id, t.clone()))
                .collect()
        };
        if ids.is_empty() {
            return Ok(0);
        }
        let (_, map) = load_all(self.store.as_ref()).await?;
        let mut n = 0;
        for (id, token) in ids {
            if let Some(r) = map.get(&id)
                && r.state == CancelState::Requested
            {
                token.cancel(cancel_message(r));
                n += 1;
            }
        }
        Ok(n)
    }

    /// Poll every `interval` until `stop` resolves. Errors are logged and retried next tick.
    pub async fn run<F: std::future::Future<Output = ()>>(&self, interval: Duration, stop: F) {
        let interval = interval.max(Duration::from_millis(10));
        tokio::pin!(stop);
        loop {
            tokio::select! {
                () = &mut stop => return,
                () = tokio::time::sleep(interval) => {}
            }
            if let Err(e) = self.poll_once().await {
                tracing_warn(0, &e);
            }
        }
    }

    /// Record how a job whose token was cancelled ended: `applied` if it stopped with
    /// [`Error::Cancelled`] (or any error after the request), `moot` if it still succeeded.
    pub async fn finish(
        &self,
        job_id: u64,
        token: &CancelToken,
        outcome: &Result<u64>,
        worker_id: &str,
    ) -> Result<Option<CancelRecord>> {
        if !token.is_cancelled() {
            // A request that arrived after the last poll: leave it `requested`. The server's
            // maintenance pass marks it `moot` once the work item is no longer active
            // ([`prune_cancel_records`]), and a rerun clears it first ([`rerun_job`]).
            return Ok(None);
        }
        let (to, detail) = match outcome {
            _ if token.is_sealed() => (
                CancelState::Moot,
                "the job was past its point of no return (its swap)".to_string(),
            ),
            Ok(_) => (
                CancelState::Moot,
                "the job finished before a safe point (for example during its swap)".to_string(),
            ),
            Err(e) => (CancelState::Applied, e.to_string()),
        };
        resolve_cancel(
            self.store.as_ref(),
            job_id,
            to,
            worker_id,
            &detail,
            Utc::now(),
        )
        .await
    }
}

fn cancel_message(r: &CancelRecord) -> String {
    format!(
        "job {} cancelled by {}: {}",
        r.job_id, r.requested_by, r.reason
    )
}

fn tracing_warn(job_id: u64, e: &Error) {
    tracing::warn!(job_id, error = %e, "cancel record read failed; retrying on the next poll");
}

#[cfg(test)]
mod tests {
    use super::*;
    use dse_coord_local::Local;

    fn at() -> DateTime<Utc> {
        "2026-12-25T00:00:00Z".parse().unwrap()
    }

    #[tokio::test]
    async fn request_is_idempotent_and_resolves_once() {
        let store = Local::default();
        let r = request_cancel(&store, 7, "alice", "  overlap  ", at())
            .await
            .unwrap();
        assert_eq!(r.state, CancelState::Requested);
        assert_eq!(r.reason, "overlap");
        let again = request_cancel(&store, 7, "bob", "other", at())
            .await
            .unwrap();
        assert_eq!(again.requested_by, "alice");

        let done = resolve_cancel(&store, 7, CancelState::Applied, "w1", "stopped", at())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(done.state, CancelState::Applied);
        assert!(
            resolve_cancel(&store, 7, CancelState::Moot, "w1", "x", at())
                .await
                .unwrap()
                .is_none()
        );
        // A new request after an applied one (rerun, then cancel again) is a fresh request.
        let r2 = request_cancel(&store, 7, "carol", "", at()).await.unwrap();
        assert_eq!(r2.state, CancelState::Requested);
        assert_eq!(r2.reason, "cancel requested by carol");
        let cleared = clear_cancel(&store, 7, "dave", at())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(cleared.state, CancelState::Cleared);
        assert!(
            clear_cancel(&store, 8, "dave", at())
                .await
                .unwrap()
                .is_none()
        );
    }

    #[tokio::test]
    async fn watcher_cancels_queued_and_running_jobs_with_one_read_per_poll() {
        let store: Arc<Local> = Arc::new(Local::default());
        let w = CancelWatcher::new(Arc::clone(&store) as _);
        assert_eq!(w.poll_once().await.unwrap(), 0);

        // Requested while queued: cancelled at registration.
        request_cancel(store.as_ref(), 1, "alice", "queued", at())
            .await
            .unwrap();
        let queued = w.register(1).await;
        assert!(queued.token().is_cancelled());
        assert!(
            queued
                .token()
                .reason()
                .unwrap()
                .contains("cancelled by alice: queued")
        );

        // Requested while running: cancelled by the next poll.
        let running = w.register(2).await;
        let idle = w.register(3).await;
        assert!(!running.token().is_cancelled());
        request_cancel(store.as_ref(), 2, "bob", "", at())
            .await
            .unwrap();
        assert_eq!(w.poll_once().await.unwrap(), 1);
        assert!(running.token().is_cancelled());
        assert!(!idle.token().is_cancelled());
        assert_eq!(w.running_jobs(), 3);

        // Applied after an error, moot after success, untouched if never observed.
        let err: Result<u64> = Err(Error::Cancelled("x".into()));
        let r = w
            .finish(2, &running.token(), &err, "w1")
            .await
            .unwrap()
            .unwrap();
        assert_eq!(r.state, CancelState::Applied);
        let r = w
            .finish(1, &queued.token(), &Ok(5), "w1")
            .await
            .unwrap()
            .unwrap();
        assert_eq!(r.state, CancelState::Moot);
        assert!(
            w.finish(3, &idle.token(), &Ok(1), "w1")
                .await
                .unwrap()
                .is_none()
        );

        drop((queued, running, idle));
        assert_eq!(w.running_jobs(), 0);
    }

    /// Store wrapper counting reads and, once armed, slipping a competing write in front of
    /// the next `put` (a concurrent writer winning the race).
    #[derive(Default)]
    struct Racy {
        inner: Local,
        gets: std::sync::atomic::AtomicUsize,
        get_manys: std::sync::atomic::AtomicUsize,
        race: Mutex<Option<Records>>,
    }

    #[async_trait::async_trait]
    impl ConfigStore for Racy {
        async fn get(&self, key: &str) -> Result<Option<dse_core::traits::ConfigEntry>> {
            self.gets.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            self.inner.get(key).await
        }
        async fn get_many(
            &self,
            keys: &[String],
        ) -> Result<Vec<Option<dse_core::traits::ConfigEntry>>> {
            self.get_manys
                .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            self.inner.get_many(keys).await
        }
        async fn put(
            &self,
            key: &str,
            expected: Option<u64>,
            value: serde_json::Value,
        ) -> Result<dse_core::traits::ConfigEntry> {
            let race = self.race.lock().unwrap().take();
            if let Some(theirs) = race {
                self.inner
                    .put(key, expected, serde_json::to_value(theirs).unwrap())
                    .await
                    .unwrap();
            }
            self.inner.put(key, expected, value).await
        }
        async fn config_version(&self) -> Result<u64> {
            self.inner.config_version().await
        }
    }

    fn resolved(id: u64, at: DateTime<Utc>) -> CancelRecord {
        CancelRecord {
            job_id: id,
            state: CancelState::Applied,
            requested_by: "x".into(),
            requested_at: at,
            reason: "r".into(),
            resolved_at: Some(at),
        }
    }

    async fn seed(store: &dyn ConfigStore, map: &Records) {
        store
            .put(CANCEL_RECORDS_KEY, None, serde_json::to_value(map).unwrap())
            .await
            .unwrap();
    }

    /// A cancel and a resolve racing on the one key both survive (CAS retry), and nothing
    /// bumps `config_version`.
    #[tokio::test]
    async fn concurrent_cancel_and_resolve_keep_both_updates() {
        let store = Racy::default();
        request_cancel(&store, 1, "alice", "", at()).await.unwrap();
        let version = store.config_version().await.unwrap();
        // While job 2 is being requested, another writer resolves job 1 first.
        let theirs = {
            let mut m = Records::new();
            let mut r1 = load_cancel(&store.inner, 1).await.unwrap().unwrap().1;
            r1.state = CancelState::Applied;
            r1.resolved_at = Some(at());
            m.insert(1, r1);
            m
        };
        *store.race.lock().unwrap() = Some(theirs);
        request_cancel(&store, 2, "bob", "", at()).await.unwrap();
        let (_, map) = load_all(&store).await.unwrap();
        assert_eq!(map[&1].state, CancelState::Applied, "resolve kept");
        assert_eq!(map[&2].state, CancelState::Requested, "cancel kept");
        assert_eq!(store.config_version().await.unwrap(), version);

        // Truly concurrent writers on a multi-writer store: every update lands.
        let shared = Arc::new(Local::default());
        let mut tasks = Vec::new();
        for id in 10..14u64 {
            let s = Arc::clone(&shared);
            tasks.push(tokio::spawn(async move {
                request_cancel(s.as_ref(), id, "w", "", at()).await.unwrap();
                resolve_cancel(s.as_ref(), id, CancelState::Moot, "w", "", at())
                    .await
                    .unwrap();
            }));
        }
        for t in tasks {
            t.await.unwrap();
        }
        let (_, map) = load_all(shared.as_ref()).await.unwrap();
        assert!((10..14).all(|id| map[&id].state == CancelState::Moot));
    }

    /// Expiry drops only resolved records older than 7 days, never a pending one.
    #[tokio::test]
    async fn expiry_drops_only_old_resolved_records() {
        let store = Local::default();
        let now = at();
        let old = now - chrono::Duration::days(8);
        let mut m = Records::new();
        m.insert(1, resolved(1, old));
        m.insert(2, resolved(2, now - chrono::Duration::days(6)));
        let mut pending_old = resolved(3, old);
        pending_old.state = CancelState::Requested;
        pending_old.resolved_at = None;
        m.insert(3, pending_old);
        seed(&store, &m).await;

        assert_eq!(prune_cancel_records(&store, None, now).await.unwrap(), 1);
        let (_, map) = load_all(&store).await.unwrap();
        assert_eq!(map.keys().copied().collect::<Vec<_>>(), vec![2, 3]);
        // Nothing left to expire: no write.
        let v = store
            .get(CANCEL_RECORDS_KEY)
            .await
            .unwrap()
            .unwrap()
            .version;
        assert_eq!(prune_cancel_records(&store, None, now).await.unwrap(), 0);
        assert_eq!(
            store
                .get(CANCEL_RECORDS_KEY)
                .await
                .unwrap()
                .unwrap()
                .version,
            v
        );
        // Every write expires too.
        let later = now + chrono::Duration::days(2);
        request_cancel(&store, 4, "a", "", later).await.unwrap();
        let (_, map) = load_all(&store).await.unwrap();
        assert_eq!(map.keys().copied().collect::<Vec<_>>(), vec![3, 4]);
    }

    /// At the cap the oldest resolved records go first; when only pending requests are left,
    /// a new request is refused rather than evicting one.
    #[tokio::test]
    async fn cap_drops_oldest_resolved_then_refuses_instead_of_evicting() {
        let store = Local::default();
        let now = at();
        let mut m = Records::new();
        for id in 0..CANCEL_RECORDS_MAX as u64 {
            if id < 2 {
                m.insert(
                    id,
                    resolved(id, now - chrono::Duration::hours(10 - id as i64)),
                );
            } else {
                let mut r = resolved(id, now);
                r.state = CancelState::Requested;
                r.resolved_at = None;
                m.insert(id, r);
            }
        }
        seed(&store, &m).await;

        // Full: the oldest resolved record (id 0) makes room.
        request_cancel(&store, 5000, "a", "", now).await.unwrap();
        let (_, map) = load_all(&store).await.unwrap();
        assert_eq!(map.len(), CANCEL_RECORDS_MAX);
        assert!(!map.contains_key(&0) && map.contains_key(&1) && map.contains_key(&5000));
        request_cancel(&store, 5001, "a", "", now).await.unwrap();
        let (_, map) = load_all(&store).await.unwrap();
        assert!(!map.contains_key(&1));

        // Only pending requests left: refused, nothing evicted.
        let err = request_cancel(&store, 5002, "a", "", now)
            .await
            .unwrap_err();
        assert!(
            err.to_string().contains("too many pending cancel requests"),
            "{err}"
        );
        let (_, map) = load_all(&store).await.unwrap();
        assert_eq!(map.len(), CANCEL_RECORDS_MAX);
        assert!(map.values().all(|r| r.state == CancelState::Requested));
        // A repeated request for a pending job is still answered (no write needed).
        assert_eq!(
            request_cancel(&store, 5000, "b", "", now)
                .await
                .unwrap()
                .requested_by,
            "a"
        );
        // Reasons are truncated to keep records small.
        let long = "x".repeat(1000);
        let store2 = Local::default();
        let r = request_cancel(&store2, 1, "a", &long, now).await.unwrap();
        assert_eq!(r.reason.chars().count(), CANCEL_REASON_MAX_CHARS);
    }

    /// A worker poll is one `get` (none while idle), however many jobs run.
    #[tokio::test]
    async fn a_worker_poll_is_one_get() {
        use std::sync::atomic::Ordering::SeqCst;
        let store = Arc::new(Racy::default());
        let w = CancelWatcher::new(Arc::clone(&store) as _);
        for _ in 0..3 {
            w.poll_once().await.unwrap();
        }
        assert_eq!(store.gets.load(SeqCst), 0, "idle polls read");
        let mut regs = Vec::new();
        for id in 0..300 {
            regs.push(w.register(id).await);
        }
        request_cancel(store.as_ref(), 299, "alice", "", at())
            .await
            .unwrap();
        let before = store.gets.load(SeqCst);
        assert_eq!(w.poll_once().await.unwrap(), 1);
        assert!(regs[299].token().is_cancelled());
        assert_eq!(store.gets.load(SeqCst) - before, 1);
        assert_eq!(store.get_manys.load(SeqCst), 0);
    }

    #[test]
    fn only_safe_point_kinds_are_cancellable() {
        use crate::{CdcStreamParams, ReplayParams};
        assert!(is_cancellable(&JobAction::Full(Default::default())));
        assert!(is_cancellable(&JobAction::Purge(Default::default())));
        assert!(!is_cancellable(&JobAction::CdcStream(
            CdcStreamParams::default()
        )));
        let replay = JobSpec::new("t", JobAction::Replay(ReplayParams::default()));
        assert!(ensure_cancellable(&replay).is_err());
    }

    fn qsplit(id: u64) -> dse_core::Split {
        dse_core::Split {
            id,
            job_id: id,
            table: format!("t{id}"),
            partition: None,
            payload: dse_core::SplitPayload::Serial {
                lower: Some(1),
                upper: Some(2),
            },
            estimated_rows: None,
        }
    }

    /// Review rv-jobs #3: a `requested` record whose job already ended (poll-window race, API
    /// race, a failed `finish`, a crash) becomes `moot` in maintenance once its work item is
    /// gone, done or failed, so it expires and never fills the cap. Pending and running jobs
    /// keep theirs; so does a request younger than the grace period.
    #[tokio::test]
    async fn orphaned_requests_become_moot_and_never_fill_the_cap() {
        use dse_core::traits::WorkQueue;
        let store = Local::default();
        let queue = Local::default();
        let now = at();
        let old = now - chrono::Duration::minutes(30);
        queue.enqueue(qsplit(2)).await.unwrap();
        let done = queue.lease("w", 1, Duration::from_secs(60)).await.unwrap();
        queue.complete(&done[0].lease).await.unwrap(); // 2: done
        queue.enqueue(qsplit(5)).await.unwrap();
        let running = queue.lease("w", 1, Duration::from_secs(60)).await.unwrap();
        assert_eq!(running[0].split.id, 5); // 5: leased (running)
        queue.enqueue(qsplit(1)).await.unwrap(); // 1: pending
        for id in [1, 2, 3, 5] {
            request_cancel(&store, id, "a", "", old).await.unwrap();
        }
        request_cancel(&store, 4, "a", "", now).await.unwrap(); // within the grace period

        let changed = prune_cancel_records(&store, Some(&queue), now)
            .await
            .unwrap();
        assert_eq!(changed, 2, "2 (done) and 3 (absent) become moot");
        let (_, map) = load_all(&store).await.unwrap();
        for id in [2, 3] {
            assert_eq!(map[&id].state, CancelState::Moot, "job {id}");
            assert_eq!(map[&id].resolved_at, Some(now));
        }
        for id in [1, 4, 5] {
            assert_eq!(map[&id].state, CancelState::Requested, "job {id}");
        }

        // 1000 orphaned requests: new cancels are refused until maintenance resolves them,
        // a bounded number of keyed state lookups per pass.
        let store = Local::default();
        let mut m = Records::new();
        for id in 100..100 + CANCEL_RECORDS_MAX as u64 {
            let mut r = resolved(id, old);
            r.state = CancelState::Requested;
            r.resolved_at = None;
            m.insert(id, r);
        }
        seed(&store, &m).await;
        assert!(request_cancel(&store, 1, "a", "", now).await.is_err());
        let mut passes = 0;
        while prune_cancel_records(&store, Some(&queue), now)
            .await
            .unwrap()
            > 0
        {
            passes += 1;
            assert!(passes <= CANCEL_RECORDS_MAX / CANCEL_ORPHAN_CHECKS_PER_PASS + 1);
        }
        assert_eq!(passes, CANCEL_RECORDS_MAX / CANCEL_ORPHAN_CHECKS_PER_PASS);
        request_cancel(&store, 1, "a", "", now).await.unwrap();
        // Without a queue (or once resolved) nothing more changes.
        assert_eq!(prune_cancel_records(&store, None, now).await.unwrap(), 0);
    }

    /// Review rv-jobs #4: a rerun withdraws a pending request *before* the item goes back to
    /// pending (so no worker can lease it and read the stale request), and a failed withdrawal
    /// fails the rerun instead of being swallowed. Only failed items are rerun.
    #[tokio::test]
    async fn rerun_clears_the_request_before_requeueing_and_fails_if_it_cannot() {
        use dse_core::traits::{WorkItemState, WorkQueue};
        let store = Local::default();
        let queue = Local::default();
        queue.enqueue(qsplit(1)).await.unwrap();
        let l = queue.lease("w", 1, Duration::from_secs(60)).await.unwrap();
        queue.fail(&l[0].lease, false).await.unwrap();
        request_cancel(&store, 1, "a", "", at()).await.unwrap();

        // A queue that checks the record at the moment of the rerun.
        struct Checking<'a> {
            q: &'a Local,
            store: &'a Local,
        }
        #[async_trait::async_trait]
        impl WorkQueue for Checking<'_> {
            async fn enqueue(&self, s: dse_core::Split) -> Result<()> {
                self.q.enqueue(s).await
            }
            async fn lease(
                &self,
                w: &str,
                n: usize,
                ttl: Duration,
            ) -> Result<Vec<dse_core::traits::LeasedSplit>> {
                self.q.lease(w, n, ttl).await
            }
            async fn renew(&self, l: &dse_core::traits::Lease, ttl: Duration) -> Result<()> {
                self.q.renew(l, ttl).await
            }
            async fn complete(&self, l: &dse_core::traits::Lease) -> Result<()> {
                self.q.complete(l).await
            }
            async fn fail(&self, l: &dse_core::traits::Lease, r: bool) -> Result<()> {
                self.q.fail(l, r).await
            }
            async fn rerun(&self, id: u64) -> Result<()> {
                let rec = load_cancel(self.store, id).await?.map(|(_, r)| r.state);
                assert_ne!(
                    rec,
                    Some(CancelState::Requested),
                    "requeued before clearing"
                );
                self.q.rerun(id).await
            }
            async fn item_state(&self, id: u64) -> Result<Option<WorkItemState>> {
                self.q.item_state(id).await
            }
        }
        let checking = Checking {
            q: &queue,
            store: &store,
        };
        rerun_job(&checking, &store, 1, "op", at()).await.unwrap();
        assert_eq!(
            queue.item_state(1).await.unwrap(),
            Some(WorkItemState::Pending)
        );
        assert_eq!(
            load_cancel(&store, 1).await.unwrap().unwrap().1.state,
            CancelState::Cleared
        );
        // Not failed: refused, and a live request on a pending job is never cleared.
        request_cancel(&store, 1, "a", "", at()).await.unwrap();
        assert!(matches!(
            rerun_job(&queue, &store, 1, "op", at()).await,
            Err(Error::Conflict)
        ));
        assert_eq!(
            load_cancel(&store, 1).await.unwrap().unwrap().1.state,
            CancelState::Requested
        );
        assert!(matches!(
            rerun_job(&queue, &store, 99, "op", at()).await,
            Err(Error::NotFound)
        ));

        // The withdrawal fails: the rerun fails and the item stays failed.
        let l = queue.lease("w", 1, Duration::from_secs(60)).await.unwrap();
        queue.fail(&l[0].lease, false).await.unwrap();
        struct Failing;
        #[async_trait::async_trait]
        impl ConfigStore for Failing {
            async fn get(&self, _: &str) -> Result<Option<dse_core::traits::ConfigEntry>> {
                Err(Error::Backend("store down".into()))
            }
            async fn get_many(
                &self,
                _: &[String],
            ) -> Result<Vec<Option<dse_core::traits::ConfigEntry>>> {
                Err(Error::Backend("store down".into()))
            }
            async fn put(
                &self,
                _: &str,
                _: Option<u64>,
                _: serde_json::Value,
            ) -> Result<dse_core::traits::ConfigEntry> {
                Err(Error::Backend("store down".into()))
            }
            async fn config_version(&self) -> Result<u64> {
                Ok(0)
            }
        }
        assert!(rerun_job(&queue, &Failing, 1, "op", at()).await.is_err());
        assert_eq!(
            queue.item_state(1).await.unwrap(),
            Some(WorkItemState::Failed)
        );
    }

    #[test]
    fn datainit_and_full_check_cancel_themselves_after_swap_recovery() {
        use crate::{BatchIncrParams, DataInitParams, FullParams};
        let split_of = |a| {
            let mut spec = JobSpec::new("t", a);
            spec.approval_id = Some(1);
            spec.into_split(1, 1).unwrap()
        };
        assert!(!cancel_stops_before_start(&split_of(JobAction::DataInit(
            DataInitParams::default()
        ))));
        assert!(!cancel_stops_before_start(&split_of(JobAction::Full(
            FullParams::default()
        ))));
        assert!(cancel_stops_before_start(&split_of(JobAction::BatchIncr(
            BatchIncrParams::default()
        ))));
        assert!(cancel_stops_before_start(&qsplit(1)));
    }

    /// Audit #6 M7: >100 older live pending cancel requests must not starve newer orphaned
    /// records, and individual lookup errors must be skipped instead of aborting the pass.
    #[tokio::test]
    async fn rotating_prune_cleans_newer_orphans_past_live_prefix_and_skips_lookup_errors() {
        use std::sync::atomic::{AtomicBool, Ordering};

        let store = Local::default();
        let queue = Local::default();
        let now = at();
        let old = now - chrono::Duration::minutes(30);

        let live_count = (CANCEL_ORPHAN_CHECKS_PER_PASS + 25) as u64; // 125 older live jobs
        let orphan_start = 1000u64;
        let orphan_count = 15u64;

        let mut m = Records::new();
        for id in 1..=live_count {
            queue.enqueue(qsplit(id)).await.unwrap();
            let mut r = resolved(id, old + chrono::Duration::seconds(id as i64));
            r.state = CancelState::Requested;
            r.resolved_at = None;
            m.insert(id, r);
        }
        for offset in 0..orphan_count {
            let id = orphan_start + offset;
            let mut r = resolved(
                id,
                old + chrono::Duration::seconds((live_count + 10 + offset) as i64),
            );
            r.state = CancelState::Requested;
            r.resolved_at = None;
            m.insert(id, r);
        }
        seed(&store, &m).await;

        struct FlakyQueue<'a> {
            q: &'a Local,
            fail_id: u64,
            fail_once: AtomicBool,
        }

        #[async_trait::async_trait]
        impl WorkQueue for FlakyQueue<'_> {
            async fn enqueue(&self, s: dse_core::Split) -> Result<()> {
                self.q.enqueue(s).await
            }
            async fn lease(
                &self,
                w: &str,
                n: usize,
                ttl: Duration,
            ) -> Result<Vec<dse_core::traits::LeasedSplit>> {
                self.q.lease(w, n, ttl).await
            }
            async fn renew(&self, l: &dse_core::traits::Lease, ttl: Duration) -> Result<()> {
                self.q.renew(l, ttl).await
            }
            async fn complete(&self, l: &dse_core::traits::Lease) -> Result<()> {
                self.q.complete(l).await
            }
            async fn fail(&self, l: &dse_core::traits::Lease, r: bool) -> Result<()> {
                self.q.fail(l, r).await
            }
            async fn rerun(&self, id: u64) -> Result<()> {
                self.q.rerun(id).await
            }
            async fn item_state(&self, id: u64) -> Result<Option<WorkItemState>> {
                if id == self.fail_id && self.fail_once.swap(false, Ordering::SeqCst) {
                    return Err(Error::Backend("transient lookup error".into()));
                }
                self.q.item_state(id).await
            }
        }

        // Fail once on an early orphan id so we also prove lookup errors skip instead of aborting.
        let flaky = FlakyQueue {
            q: &queue,
            fail_id: orphan_start + 2,
            fail_once: AtomicBool::new(true),
        };

        // Total eligible records = 140 (> 100). Rotating passes must inspect every record and
        // resolve all 15 newer orphans (including the one that hit a transient lookup error).
        let mut total_resolved = 0usize;
        for _ in 0..4 {
            total_resolved += prune_cancel_records(&store, Some(&flaky), now)
                .await
                .unwrap();
            if total_resolved == orphan_count as usize {
                break;
            }
        }
        assert_eq!(
            total_resolved, orphan_count as usize,
            "rotating prune passes must resolve all newer orphans despite >100 older live jobs"
        );

        let (_, map) = load_all(&store).await.unwrap();
        for id in 1..=live_count {
            assert_eq!(map[&id].state, CancelState::Requested, "live job {id}");
        }
        for offset in 0..orphan_count {
            let id = orphan_start + offset;
            assert_eq!(map[&id].state, CancelState::Moot, "orphan job {id}");
        }
    }
}
