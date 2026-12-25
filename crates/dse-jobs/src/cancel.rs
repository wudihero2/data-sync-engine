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
//!   while it was swapping.
//! - `cleared`: a rerun of the work item withdrew an unapplied request ([`clear_cancel`]).
//!
//! Bounds: writes are compare-and-swap with at most [`CANCEL_WRITE_ATTEMPTS`] attempts. Every
//! write and every [`prune_cancel_records`] pass (server session pruner) drops resolved
//! records older than [`CANCEL_RESOLVED_RETENTION`]. The map never holds more than
//! [`CANCEL_RECORDS_MAX`] records: past that the oldest resolved records go next, and if every
//! record is still `requested` a new request is refused, never evicting a pending one.
//!
//! The worker side is [`CancelWatcher`]: it registers each job it runs and polls with **one**
//! `get` of the map per interval (none while idle), then sets the job's [`CancelToken`]. Job
//! loops observe the token at safe points only.

use crate::{JobAction, JobSpec};
use chrono::{DateTime, Utc};
use dse_core::traits::ConfigStore;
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
/// queued). Idempotent: a pending request is returned unchanged. This is the function the
/// scheduler calls for `overlap_policy: cancel_old`.
///
/// The caller checks that the job exists and is cancellable ([`ensure_cancellable`]); a request
/// for a job that already ended stays `requested` until a rerun clears it ([`clear_cancel`]).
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

/// Periodic maintenance (server session pruner): drop resolved records older than the
/// retention. One `get`; a write only if something expired. Returns how many were dropped.
pub async fn prune_cancel_records(store: &dyn ConfigStore, now: DateTime<Utc>) -> Result<usize> {
    for _ in 0..CANCEL_WRITE_ATTEMPTS {
        let (version, mut map) = load_all(store).await?;
        let dropped = drop_expired(&mut map, now);
        if dropped == 0 {
            return Ok(0);
        }
        let value = serde_json::to_value(&map)
            .map_err(|e| Error::Backend(format!("serialize cancel records: {e}")))?;
        match store.put(CANCEL_RECORDS_KEY, version, value).await {
            Ok(_) => return Ok(dropped),
            Err(Error::Conflict) => continue,
            Err(e) => return Err(e),
        }
    }
    Err(Error::Conflict)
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
            // A request that arrived after the last poll: leave it `requested`. It is moot, but
            // a later rerun clears it; a stale `requested` record never cancels a finished job.
            return Ok(None);
        }
        let (to, detail) = match outcome {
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

        assert_eq!(prune_cancel_records(&store, now).await.unwrap(), 1);
        let (_, map) = load_all(&store).await.unwrap();
        assert_eq!(map.keys().copied().collect::<Vec<_>>(), vec![2, 3]);
        // Nothing left to expire: no write.
        let v = store
            .get(CANCEL_RECORDS_KEY)
            .await
            .unwrap()
            .unwrap()
            .version;
        assert_eq!(prune_cancel_records(&store, now).await.unwrap(), 0);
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
}
