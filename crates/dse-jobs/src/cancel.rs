//! Cooperative cancel of queued and running jobs.
//!
//! A cancel request is a [`CancelRecord`] in the shared [`ConfigStore`] under
//! `job_cancel:{job_id}` (the work item / split id). The ConfigStore is the one store every
//! coordination backend provides (PG, SQLite, Kubernetes, S3), so cancel works everywhere
//! without a new queue primitive.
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
//! The worker side is [`CancelWatcher`]: it registers each job it runs, polls the records of
//! all its running jobs with **one** `get_many` per interval (rate: workers / interval, not
//! jobs), and sets the job's [`CancelToken`]. Job loops observe the token at safe points only.

use crate::{JobAction, JobSpec};
use chrono::{DateTime, Utc};
use dse_core::traits::ConfigStore;
use dse_core::{CancelToken, Error, Result};
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use std::time::Duration;

/// ConfigStore key prefix of cancel records.
pub const CANCEL_RECORD_KEY_PREFIX: &str = "job_cancel:";

/// Most records one `get_many` of a watcher poll reads (a worker runs far fewer jobs).
pub const CANCEL_POLL_MAX_KEYS: usize = 256;

/// Default interval between two watcher polls.
pub const DEFAULT_CANCEL_POLL_INTERVAL: Duration = Duration::from_secs(5);

/// Longest reason kept in a record.
pub const CANCEL_REASON_MAX_CHARS: usize = 500;

pub fn cancel_record_key(job_id: u64) -> String {
    format!("{CANCEL_RECORD_KEY_PREFIX}{job_id}")
}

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

/// A cancel request and what became of it (also the audit trail on the worker side).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CancelRecord {
    pub job_id: u64,
    pub state: CancelState,
    pub requested_by: String,
    pub requested_at: DateTime<Utc>,
    pub reason: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub resolved_by: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub resolved_at: Option<DateTime<Utc>>,
    /// How the job ended (`applied`: where it stopped; `moot`: why it was too late).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub detail: Option<String>,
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

fn parse(job_id: u64, value: serde_json::Value) -> Result<CancelRecord> {
    serde_json::from_value(value)
        .map_err(|e| Error::Backend(format!("invalid cancel record {job_id}: {e}")))
}

fn to_value(r: &CancelRecord) -> Result<serde_json::Value> {
    serde_json::to_value(r).map_err(|e| Error::Backend(format!("serialize cancel record: {e}")))
}

/// The record of `job_id` with its entry version.
pub async fn load_cancel(
    store: &dyn ConfigStore,
    job_id: u64,
) -> Result<Option<(u64, CancelRecord)>> {
    match store.get(&cancel_record_key(job_id)).await? {
        Some(e) => Ok(Some((e.version, parse(job_id, e.value)?))),
        None => Ok(None),
    }
}

/// Ask the job `job_id` to stop at its next safe point (or at its start if it is still
/// queued). Idempotent: a pending request is returned unchanged. This is the function the
/// scheduler calls for `overlap_policy: cancel_old`.
///
/// The caller checks that the job exists and is cancellable ([`ensure_cancellable`]); a request
/// for a job that already ended stays `requested` until a rerun clears it ([`clear_cancel`]).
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
        reason = format!("cancel requested by {requested_by}");
    }
    let record = CancelRecord {
        job_id,
        state: CancelState::Requested,
        requested_by: requested_by.to_string(),
        requested_at: now,
        reason,
        resolved_by: None,
        resolved_at: None,
        detail: None,
    };
    // Two attempts: a concurrent writer can win the CAS once.
    for _ in 0..2 {
        let expected = match load_cancel(store, job_id).await? {
            Some((_, r)) if r.state == CancelState::Requested => return Ok(r),
            Some((v, _)) => Some(v),
            None => None,
        };
        match store
            .put(&cancel_record_key(job_id), expected, to_value(&record)?)
            .await
        {
            Ok(_) => return Ok(record),
            Err(Error::Conflict) => continue,
            Err(e) => return Err(e),
        }
    }
    Err(Error::Conflict)
}

/// Move a `requested` record to `to` (`applied`, `moot` or `cleared`). Returns the new record,
/// or `None` if there was no pending request (nothing to resolve).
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
    for _ in 0..2 {
        let Some((version, mut r)) = load_cancel(store, job_id).await? else {
            return Ok(None);
        };
        if r.state != CancelState::Requested {
            return Ok(None);
        }
        r.state = to;
        r.resolved_by = Some(resolved_by.to_string());
        r.resolved_at = Some(now);
        r.detail = Some(detail.chars().take(CANCEL_REASON_MAX_CHARS).collect());
        match store
            .put(&cancel_record_key(job_id), Some(version), to_value(&r)?)
            .await
        {
            Ok(_) => return Ok(Some(r)),
            Err(Error::Conflict) => continue,
            Err(e) => return Err(e),
        }
    }
    Err(Error::Conflict)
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

    /// One poll: read the records of every registered, not yet cancelled job with one
    /// `get_many` per [`CANCEL_POLL_MAX_KEYS`] jobs (one in practice) and cancel the tokens of
    /// `requested` ones. No read at all when nothing runs. Returns how many were cancelled.
    pub async fn poll_once(&self) -> Result<usize> {
        let ids: Vec<(u64, CancelToken)> = {
            let m = self
                .running
                .lock()
                .map_err(|_| Error::Backend("cancel registry poisoned".into()))?;
            let mut v: Vec<(u64, CancelToken)> = m
                .iter()
                .filter(|(_, t)| !t.is_cancelled())
                .map(|(id, t)| (*id, t.clone()))
                .collect();
            v.sort_by_key(|(id, _)| *id);
            v
        };
        let mut n = 0;
        for chunk in ids.chunks(CANCEL_POLL_MAX_KEYS) {
            let keys: Vec<String> = chunk.iter().map(|(id, _)| cancel_record_key(*id)).collect();
            let entries = self.store.get_many(&keys).await?;
            for ((id, token), entry) in chunk.iter().zip(entries) {
                let Some(entry) = entry else { continue };
                match parse(*id, entry.value) {
                    Ok(r) if r.state == CancelState::Requested => {
                        token.cancel(cancel_message(&r));
                        n += 1;
                    }
                    Ok(_) => {}
                    Err(e) => tracing_warn(*id, &e),
                }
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

    /// Load bound (docs/load-safety.md): no read while nothing runs, then one `get_many` per
    /// `CANCEL_POLL_MAX_KEYS` running jobs per poll; every job is covered (also past 256).
    #[tokio::test]
    async fn poll_reads_are_bounded() {
        use dse_core::traits::ConfigEntry;
        use std::sync::atomic::{AtomicUsize, Ordering};

        #[derive(Default)]
        struct Counting {
            inner: Local,
            gets: AtomicUsize,
            get_manys: AtomicUsize,
            max_keys: AtomicUsize,
        }
        #[async_trait::async_trait]
        impl ConfigStore for Counting {
            async fn get(&self, key: &str) -> Result<Option<ConfigEntry>> {
                self.gets.fetch_add(1, Ordering::SeqCst);
                self.inner.get(key).await
            }
            async fn get_many(&self, keys: &[String]) -> Result<Vec<Option<ConfigEntry>>> {
                self.get_manys.fetch_add(1, Ordering::SeqCst);
                self.max_keys.fetch_max(keys.len(), Ordering::SeqCst);
                let mut out = Vec::new();
                for k in keys {
                    out.push(self.inner.get(k).await?);
                }
                Ok(out)
            }
            async fn put(
                &self,
                key: &str,
                expected: Option<u64>,
                value: serde_json::Value,
            ) -> Result<ConfigEntry> {
                self.inner.put(key, expected, value).await
            }
            async fn config_version(&self) -> Result<u64> {
                self.inner.config_version().await
            }
        }

        let store = Arc::new(Counting::default());
        let w = CancelWatcher::new(Arc::clone(&store) as _);
        for _ in 0..3 {
            w.poll_once().await.unwrap();
        }
        assert_eq!(store.get_manys.load(Ordering::SeqCst), 0, "idle polls read");

        let regs: Vec<_> = futures_join(&w, 300).await;
        assert_eq!(
            store.gets.load(Ordering::SeqCst),
            300,
            "one get per job start"
        );
        // The last job (past the first 256) is cancelled too.
        request_cancel(store.as_ref(), 299, "alice", "", at())
            .await
            .unwrap();
        assert_eq!(w.poll_once().await.unwrap(), 1);
        assert!(regs[299].token().is_cancelled());
        assert_eq!(
            store.get_manys.load(Ordering::SeqCst),
            2,
            "300 jobs: 2 reads"
        );
        assert_eq!(store.max_keys.load(Ordering::SeqCst), CANCEL_POLL_MAX_KEYS);
        // Cancelled jobs are not read again.
        w.poll_once().await.unwrap();
        assert_eq!(store.get_manys.load(Ordering::SeqCst), 4);
        drop(regs);
    }

    async fn futures_join(w: &CancelWatcher, n: u64) -> Vec<CancelRegistration> {
        let mut v = Vec::new();
        for id in 0..n {
            v.push(w.register(id).await);
        }
        v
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
