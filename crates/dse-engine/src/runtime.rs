//! Enumerator/Reader runtime primitives:
//! - Sticky Enumerator lease holding + renewal + immediate stop on fencing token loss
//! - Reader split execution with `WorkQueue` + `ConcurrencyLimiter` scopes (per Oracle source / Doris cluster)
//! - Graceful shutdown signal (stop taking new work, finish current batch, release leases)
//! - Per-table pause / resume controller (keeps lease, freezes checkpoint)
//! - In-memory `Notifier` for tests and simulation assertions

use async_trait::async_trait;
use dse_core::traits::{ConcurrencyLimiter, Lease, LeaseStore, Notifier, WorkQueue};
use dse_core::{Error, Result, Split};
use futures_util::StreamExt;
use std::collections::{HashMap, HashSet};
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, OnceLock};
use std::time::Duration;

/// Shared graceful-shutdown signal: stop claiming new work, finish in-flight batch, release leases.
#[derive(Debug, Default, Clone)]
pub struct ShutdownSignal {
    requested: Arc<AtomicBool>,
}

impl ShutdownSignal {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn request_shutdown(&self) {
        self.requested.store(true, Ordering::SeqCst);
    }

    pub fn is_shutdown(&self) -> bool {
        self.requested.load(Ordering::SeqCst)
    }
}

/// Per-table pause/resume controller (architecture section 8: paused tables keep their
/// enumerator lease while freezing checkpoint progress).
#[derive(Debug, Default, Clone)]
pub struct PauseController {
    paused: Arc<Mutex<HashSet<String>>>,
}

impl PauseController {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn pause(&self, table: &str) {
        if let Ok(mut g) = self.paused.lock() {
            g.insert(table.to_string());
        }
    }

    pub fn resume(&self, table: &str) {
        if let Ok(mut g) = self.paused.lock() {
            g.remove(table);
        }
    }

    pub fn is_paused(&self, table: &str) -> bool {
        self.paused.lock().is_ok_and(|g| g.contains(table))
    }
}

/// In-memory [`Notifier`] capturing alerts for verification in tests and simulations.
#[derive(Debug, Default, Clone)]
pub struct MemoryNotifier {
    alerts: Arc<Mutex<Vec<(String, String)>>>,
}

impl MemoryNotifier {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn alerts(&self) -> Vec<(String, String)> {
        self.alerts.lock().map(|g| g.clone()).unwrap_or_default()
    }
}

#[async_trait]
impl Notifier for MemoryNotifier {
    async fn notify(&self, subject: &str, message: &str) -> Result<()> {
        if let Ok(mut g) = self.alerts.lock() {
            g.push((subject.to_string(), message.to_string()));
        }
        Ok(())
    }
}

/// Lease key for a table's sticky Enumerator.
pub fn enumerator_lease_key(table: &str) -> String {
    format!("enum:{table}")
}

struct EnumRenewalEntry {
    leases: Arc<dyn LeaseStore>,
    lease: Lease,
    ttl: Duration,
    interval: Duration,
    next_due: tokio::time::Instant,
    lost: Arc<AtomicBool>,
}

struct EnumRenewalHub {
    runtime_id: tokio::runtime::Id,
    entries: Mutex<HashMap<u64, EnumRenewalEntry>>,
    notify: tokio::sync::Notify,
}

static ENUM_RENEWAL_HUBS: OnceLock<Mutex<HashMap<tokio::runtime::Id, Arc<EnumRenewalHub>>>> =
    OnceLock::new();
static NEXT_ENUM_RENEWAL_ID: AtomicU64 = AtomicU64::new(1);
static ACTIVE_ENUM_RENEWAL_TASKS: AtomicUsize = AtomicUsize::new(0);

/// Number of active shared `EnumeratorLease` renewal hub tasks across Tokio runtimes.
#[doc(hidden)]
pub fn active_enumerator_renewal_tasks() -> usize {
    ACTIVE_ENUM_RENEWAL_TASKS.load(Ordering::SeqCst)
}

fn enum_hubs_map() -> &'static Mutex<HashMap<tokio::runtime::Id, Arc<EnumRenewalHub>>> {
    ENUM_RENEWAL_HUBS.get_or_init(|| Mutex::new(HashMap::new()))
}

struct EnumHubTaskGuard;
impl Drop for EnumHubTaskGuard {
    fn drop(&mut self) {
        ACTIVE_ENUM_RENEWAL_TASKS.fetch_sub(1, Ordering::SeqCst);
    }
}

async fn run_enum_renewal_hub(hub: Arc<EnumRenewalHub>) {
    ACTIVE_ENUM_RENEWAL_TASKS.fetch_add(1, Ordering::SeqCst);
    let _task_guard = EnumHubTaskGuard;
    loop {
        let now = tokio::time::Instant::now();
        let (due, earliest) = {
            let mut entries = hub.entries.lock().unwrap_or_else(|e| e.into_inner());
            entries.retain(|_, e| !e.lost.load(Ordering::SeqCst));
            if entries.is_empty() {
                drop(entries);
                let mut map = enum_hubs_map().lock().unwrap_or_else(|e| e.into_inner());
                let still_empty = hub
                    .entries
                    .lock()
                    .unwrap_or_else(|e| e.into_inner())
                    .is_empty();
                if still_empty {
                    if map
                        .get(&hub.runtime_id)
                        .is_some_and(|h| Arc::ptr_eq(h, &hub))
                    {
                        map.remove(&hub.runtime_id);
                    }
                    break;
                }
                continue;
            }
            let mut due = Vec::new();
            let mut earliest: Option<tokio::time::Instant> = None;
            for (&id, entry) in entries.iter() {
                if entry.next_due <= now {
                    due.push((
                        id,
                        Arc::clone(&entry.leases),
                        entry.lease.clone(),
                        entry.ttl,
                        entry.interval,
                        Arc::clone(&entry.lost),
                    ));
                } else {
                    earliest = Some(match earliest {
                        Some(cur) => cur.min(entry.next_due),
                        None => entry.next_due,
                    });
                }
            }
            (due, earliest)
        };

        if !due.is_empty() {
            let hub_ref = &hub;
            futures_util::stream::iter(due)
                .for_each_concurrent(16, |(id, leases, lease, ttl, interval, lost)| async move {
                    if lost.load(Ordering::SeqCst) {
                        return;
                    }
                    let res = leases.renew(&lease, ttl).await;
                    let mut entries = hub_ref.entries.lock().unwrap_or_else(|e| e.into_inner());
                    match res {
                        Ok(()) => {
                            if let Some(entry) = entries.get_mut(&id) {
                                entry.next_due = tokio::time::Instant::now() + interval;
                            }
                        }
                        Err(_) => {
                            lost.store(true, Ordering::SeqCst);
                            entries.remove(&id);
                        }
                    }
                })
                .await;
            continue;
        }

        if let Some(when) = earliest {
            tokio::select! {
                _ = tokio::time::sleep_until(when) => {}
                _ = hub.notify.notified() => {}
            }
        }
    }
}

struct EnumRenewalReg {
    hub: Arc<EnumRenewalHub>,
    id: u64,
}

impl Drop for EnumRenewalReg {
    fn drop(&mut self) {
        self.hub
            .entries
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .remove(&self.id);
        self.hub.notify.notify_one();
    }
}

/// Sticky Enumerator lease guard with fencing token tracking and optional background renewal.
pub struct EnumeratorLease {
    leases: Arc<dyn LeaseStore>,
    lease: Option<Lease>,
    ttl: Duration,
    lost: Arc<AtomicBool>,
    renew_reg: Option<EnumRenewalReg>,
}

impl EnumeratorLease {
    /// Attempt to acquire the sticky Enumerator lease for `table`.
    pub async fn acquire(
        leases: Arc<dyn LeaseStore>,
        table: &str,
        owner: &str,
        ttl: Duration,
    ) -> Result<Option<Self>> {
        let key = enumerator_lease_key(table);
        Self::acquire_key(leases, &key, owner, ttl).await
    }

    /// Acquire a renewable lease for a caller-defined coordination key.
    pub async fn acquire_key(
        leases: Arc<dyn LeaseStore>,
        key: &str,
        owner: &str,
        ttl: Duration,
    ) -> Result<Option<Self>> {
        let Some(lease) = leases.acquire(key, owner, ttl).await? else {
            return Ok(None);
        };
        Ok(Some(Self {
            leases,
            lease: Some(lease),
            ttl,
            lost: Arc::new(AtomicBool::new(false)),
            renew_reg: None,
        }))
    }

    /// Register this lease in the shared worker-level renewal loop that marks the lease lost
    /// immediately on renewal failure (consolidating all per-table leases into one task).
    pub fn start_background_renewal(&mut self, interval: Duration) {
        if self.renew_reg.is_some() {
            return;
        }
        let Some(lease) = self.lease.clone() else {
            return;
        };
        let interval = interval.max(Duration::from_nanos(1));
        let entry = EnumRenewalEntry {
            leases: Arc::clone(&self.leases),
            lease,
            ttl: self.ttl,
            interval,
            next_due: tokio::time::Instant::now() + interval,
            lost: Arc::clone(&self.lost),
        };
        let id = NEXT_ENUM_RENEWAL_ID.fetch_add(1, Ordering::Relaxed);
        let handle = tokio::runtime::Handle::current();
        let runtime_id = handle.id();
        let (hub, spawn) = {
            let mut map = enum_hubs_map().lock().unwrap_or_else(|e| e.into_inner());
            if let Some(existing) = map.get(&runtime_id).cloned() {
                existing
                    .entries
                    .lock()
                    .unwrap_or_else(|e| e.into_inner())
                    .insert(id, entry);
                (existing, false)
            } else {
                let mut entries = HashMap::new();
                entries.insert(id, entry);
                let hub = Arc::new(EnumRenewalHub {
                    runtime_id,
                    entries: Mutex::new(entries),
                    notify: tokio::sync::Notify::new(),
                });
                map.insert(runtime_id, Arc::clone(&hub));
                (hub, true)
            }
        };
        if spawn {
            handle.spawn(run_enum_renewal_hub(Arc::clone(&hub)));
        } else {
            hub.notify.notify_one();
        }
        self.renew_reg = Some(EnumRenewalReg { hub, id });
    }

    pub fn fencing_token(&self) -> u64 {
        self.lease.as_ref().map_or(0, |l| l.token)
    }

    pub fn is_lost(&self) -> bool {
        self.lost.load(Ordering::SeqCst) || self.lease.is_none()
    }

    /// The flag the background renewal sets when the lease is lost, for work that runs apart
    /// from this guard (a streamed round's split handlers) and must stop as soon as it is set.
    pub fn lost_flag(&self) -> Arc<AtomicBool> {
        Arc::clone(&self.lost)
    }

    /// Explicitly renew the lease (used in deterministic step-by-step simulation).
    /// Marks `is_lost()` immediately if renewal fails with `StaleToken`.
    pub async fn renew_now(&self) -> Result<()> {
        if self.is_lost() {
            return Err(Error::StaleToken);
        }
        let lease = self.lease.as_ref().ok_or(Error::StaleToken)?;
        match self.leases.renew(lease, self.ttl).await {
            Ok(()) => Ok(()),
            Err(e) => {
                self.lost.store(true, Ordering::SeqCst);
                Err(e)
            }
        }
    }

    /// Mark lost locally (e.g. after a `StateStore` write returns `Error::StaleToken`).
    pub fn mark_lost(&self) {
        self.lost.store(true, Ordering::SeqCst);
    }

    /// Gracefully stop background renewal and release the lease.
    pub async fn release(mut self) -> Result<()> {
        self.renew_reg.take();
        if let Some(lease) = self.lease.take() {
            // Ignore StaleToken on graceful release if lease already expired.
            match self.leases.release(&lease).await {
                Ok(()) | Err(Error::StaleToken) => Ok(()),
                Err(e) => Err(e),
            }
        } else {
            Ok(())
        }
    }
}

impl Drop for EnumeratorLease {
    fn drop(&mut self) {
        self.renew_reg.take();
    }
}

/// Concurrency limits enforced by [`ReaderRuntime`] when executing splits.
#[derive(Debug, Clone)]
pub struct ReaderConcurrency {
    pub oracle_scope: String,
    pub oracle_limit: usize,
    pub doris_scope: String,
    pub doris_limit: usize,
    pub slot_ttl: Duration,
}

impl ReaderConcurrency {
    pub fn for_endpoints(
        oracle_source: &str,
        oracle_limit: usize,
        doris_cluster: &str,
        doris_limit: usize,
        slot_ttl: Duration,
    ) -> Self {
        Self {
            oracle_scope: format!("oracle:{oracle_source}"),
            oracle_limit: oracle_limit.max(1),
            doris_scope: format!("doris:{doris_cluster}"),
            doris_limit: doris_limit.max(1),
            slot_ttl,
        }
    }
}

/// Result of one [`ReaderRuntime::poll_once`] step.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ReaderStepOutcome {
    Shutdown,
    Idle,
    ConcurrencySaturated,
    Completed { split_id: u64, rows: u64 },
    Failed { split_id: u64, retryable: bool },
}

/// How [`ReaderRuntime::drain_splits`] waits and retries (GA-L6): bounded exponential backoff
/// while the concurrency scopes are saturated (or the queue has nothing leasable yet), and a
/// per-split attempt cap for retryable failures. Exceeding either bound fails the drain.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SplitRetryPolicy {
    /// Attempts per split (retryable failures included) before the drain fails.
    pub split_attempts: u32,
    /// First wait after a saturated / idle poll or a retryable failure.
    pub initial_backoff: Duration,
    /// Cap of the doubling backoff.
    pub max_backoff: Duration,
    /// Saturated or idle polls in a row (no split completed in between) before the drain fails.
    pub max_waits: u32,
}

impl SplitRetryPolicy {
    /// Attempts per split, as for the DataInit CDC snapshot (`SPLIT_ATTEMPTS`).
    pub const DEFAULT_SPLIT_ATTEMPTS: u32 = 3;
}

impl Default for SplitRetryPolicy {
    /// About 4.5 minutes of waiting for a slot (0.2 s doubling to 5 s, 60 waits) before a job
    /// gives up; a failed job is retried later from its unchanged checkpoint.
    fn default() -> Self {
        Self {
            split_attempts: Self::DEFAULT_SPLIT_ATTEMPTS,
            initial_backoff: Duration::from_millis(200),
            max_backoff: Duration::from_secs(5),
            max_waits: 60,
        }
    }
}

/// A limiter slot held by a reader: renewed every `ttl / 3` while held (a piece of up to 8
/// steps with retries can outlast the TTL), released by [`Self::release`] or on drop (a
/// dropped drain frees its slots at once instead of at the TTL).
struct HeldSlot {
    limiter: Arc<dyn ConcurrencyLimiter>,
    lease: Option<Lease>,
    renew: Option<tokio::task::JoinHandle<()>>,
}

impl HeldSlot {
    fn hold(limiter: &Arc<dyn ConcurrencyLimiter>, lease: Lease, ttl: Duration) -> Self {
        let (l, renewed) = (Arc::clone(limiter), lease.clone());
        let every = (ttl / 3).max(Duration::from_millis(50));
        let renew = tokio::spawn(async move {
            loop {
                tokio::time::sleep(every).await;
                if l.renew(&renewed, ttl).await.is_err() {
                    break;
                }
            }
        });
        Self {
            limiter: Arc::clone(limiter),
            lease: Some(lease),
            renew: Some(renew),
        }
    }

    async fn release(mut self) {
        if let Some(t) = self.renew.take() {
            t.abort();
        }
        if let Some(l) = self.lease.take() {
            let _ = self.limiter.release(&l).await;
        }
    }

    /// Stop renewing and keep the slot until its TTL (a simulated crash).
    fn abandon(mut self) {
        if let Some(t) = self.renew.take() {
            t.abort();
        }
        self.lease = None;
    }
}

impl Drop for HeldSlot {
    fn drop(&mut self) {
        if let Some(t) = self.renew.take() {
            t.abort();
        }
        if let Some(l) = self.lease.take() {
            let limiter = Arc::clone(&self.limiter);
            if let Ok(h) = tokio::runtime::Handle::try_current() {
                h.spawn(async move {
                    let _ = limiter.release(&l).await;
                });
            }
        }
    }
}

/// The slots one reader holds while it reads: Doris always, Oracle unless the source takes it.
struct ReaderSlots {
    oracle: Option<HeldSlot>,
    doris: HeldSlot,
}

impl ReaderSlots {
    async fn release(self) {
        self.doris.release().await;
        if let Some(o) = self.oracle {
            o.release().await;
        }
    }

    fn abandon(self) {
        self.doris.abandon();
        if let Some(o) = self.oracle {
            o.abandon();
        }
    }
}

/// Shared state of the readers of one [`ReaderRuntime::drain_pieces`].
#[derive(Default)]
struct PieceDrainState {
    completed: Mutex<std::collections::BTreeMap<u64, u64>>,
    failure: Mutex<Option<Error>>,
    stop: AtomicBool,
    /// Readers holding slots now.
    running: AtomicUsize,
    /// Pieces completed (resets the slot-wait count of waiting readers).
    progress: AtomicU64,
    polls: AtomicU64,
}

impl PieceDrainState {
    /// Record the first failure and stop the other readers.
    fn fail(&self, e: Error) {
        let mut f = self.failure.lock().unwrap_or_else(|e| e.into_inner());
        if f.is_none() {
            *f = Some(e);
        }
        self.stop.store(true, Ordering::SeqCst);
    }

    fn completed_len(&self) -> usize {
        self.completed.lock().map(|c| c.len()).unwrap_or(0)
    }
}

/// Result of [`ReaderRuntime::drain_splits`] and [`ReaderRuntime::drain_pieces`].
#[derive(Debug)]
pub struct SplitDrain {
    /// Rows per completed split id (only ids that were asked for).
    pub completed: std::collections::BTreeMap<u64, u64>,
    /// `poll_once` calls made.
    pub polls: u64,
    /// Why the drain stopped before every split completed (`None`: all completed).
    pub failure: Option<Error>,
}

impl SplitDrain {
    pub fn rows(&self) -> u64 {
        self.completed.values().sum()
    }

    /// `Ok(())` only if every split completed.
    pub fn into_result(self) -> Result<Self> {
        match self.failure {
            None => Ok(self),
            Some(e) => Err(e),
        }
    }
}

/// Reader worker pulling splits from [`WorkQueue`], bounding concurrency via
/// [`ConcurrencyLimiter`] (Oracle source + Doris cluster scopes), and reporting
/// `complete` / `fail`.
#[derive(Clone)]
pub struct ReaderRuntime {
    worker_id: String,
    queue: Arc<dyn WorkQueue>,
    limiter: Arc<dyn ConcurrencyLimiter>,
    concurrency: ReaderConcurrency,
    lease_ttl: Duration,
    shutdown: ShutdownSignal,
    retry: SplitRetryPolicy,
    /// The source takes the `oracle:{source}` slot itself ([`crate::EngineSource::gates_oracle_slots`]).
    source_gates_oracle: bool,
    cancel: Option<dse_core::CancelToken>,
}

impl ReaderRuntime {
    pub fn new(
        worker_id: impl Into<String>,
        queue: Arc<dyn WorkQueue>,
        limiter: Arc<dyn ConcurrencyLimiter>,
        concurrency: ReaderConcurrency,
        lease_ttl: Duration,
        shutdown: ShutdownSignal,
    ) -> Self {
        Self {
            worker_id: worker_id.into(),
            queue,
            limiter,
            concurrency,
            lease_ttl,
            shutdown,
            retry: SplitRetryPolicy::default(),
            source_gates_oracle: false,
            cancel: None,
        }
    }

    /// `true`: the source takes (and renews) the `oracle:{source}` slot around each read, so
    /// readers take only the Doris slot; `oracle_limit` still caps the number of readers.
    pub fn with_source_gated_oracle(mut self, on: bool) -> Self {
        self.source_gates_oracle = on;
        self
    }

    /// Replace the wait / retry bounds of [`Self::drain_splits`].
    pub fn with_retry_policy(mut self, retry: SplitRetryPolicy) -> Self {
        self.retry = retry;
        self
    }

    /// Use `cancel` in [`Self::drain_splits`] instead of [`dse_core::CancelToken::current`].
    pub fn with_cancel(mut self, cancel: dse_core::CancelToken) -> Self {
        self.cancel = Some(cancel);
        self
    }

    pub fn retry_policy(&self) -> SplitRetryPolicy {
        self.retry
    }

    /// Poll until every split in `split_ids` has completed, or a bound is hit (GA-C1, GA-C2,
    /// GA-L6). Never returns early with splits silently skipped: the caller gets the completed
    /// set and, unless all completed, the reason in [`SplitDrain::failure`].
    ///
    /// - saturated / idle polls wait with doubling backoff, at most `max_waits` in a row;
    /// - a retryable failure is retried after a backoff, at most `split_attempts` attempts;
    /// - a non-retryable failure or a shutdown stops the drain at once.
    ///
    /// `label` names the job in error messages; `handler` makes one split handler per poll.
    pub async fn drain_splits<H, F, Fut>(
        &self,
        label: &str,
        split_ids: &[u64],
        handler: H,
    ) -> SplitDrain
    where
        H: Fn() -> F,
        F: FnOnce(Split) -> Fut,
        Fut: std::future::Future<Output = Result<u64>>,
    {
        let policy = self.retry;
        let mut pending: HashSet<u64> = split_ids.iter().copied().collect();
        let mut out = SplitDrain {
            completed: std::collections::BTreeMap::new(),
            polls: 0,
            failure: None,
        };
        let mut attempts: HashMap<u64, u32> = HashMap::new();
        let mut waits = 0u32;
        let mut backoff = policy.initial_backoff;
        let next_backoff = |b: Duration| b.saturating_mul(2).min(policy.max_backoff);
        // The job's cancel token: explicit, or the worker's scope (`CancelToken::current`).
        let cancel = self
            .cancel
            .clone()
            .unwrap_or_else(dse_core::CancelToken::current);
        while !pending.is_empty() {
            // Safe point: between splits, never during one (a leased split runs to its end).
            if let Err(e) = cancel.check(&format!(
                "{label}: {} of {} splits completed",
                out.completed.len(),
                split_ids.len()
            )) {
                out.failure = Some(e);
                break;
            }
            out.polls += 1;
            let outcome = match self.poll_once(handler(), false).await {
                Ok(o) => o,
                Err(e) => {
                    out.failure = Some(e);
                    break;
                }
            };
            match outcome {
                ReaderStepOutcome::Completed { split_id, rows } => {
                    if pending.remove(&split_id) {
                        out.completed.insert(split_id, rows);
                    }
                    waits = 0;
                    backoff = policy.initial_backoff;
                    continue;
                }
                ReaderStepOutcome::Failed {
                    split_id,
                    retryable: false,
                } => {
                    out.failure = Some(Error::Backend(format!(
                        "{label}: split {split_id} failed with a non-retryable error; \
                         {} of {} splits completed, job aborted",
                        out.completed.len(),
                        split_ids.len()
                    )));
                    break;
                }
                ReaderStepOutcome::Failed {
                    split_id,
                    retryable: true,
                } => {
                    let n = attempts.entry(split_id).or_insert(0);
                    *n += 1;
                    if *n >= policy.split_attempts.max(1) {
                        out.failure = Some(Error::Backend(format!(
                            "{label}: split {split_id} failed {n} times; \
                             {} of {} splits completed, job aborted",
                            out.completed.len(),
                            split_ids.len()
                        )));
                        break;
                    }
                }
                ReaderStepOutcome::ConcurrencySaturated | ReaderStepOutcome::Idle => {
                    waits += 1;
                    if waits > policy.max_waits {
                        out.failure = Some(Error::Backend(format!(
                            "{label}: no reader slot or leasable split after {} waits; \
                             {} of {} splits completed, job aborted",
                            policy.max_waits,
                            out.completed.len(),
                            split_ids.len()
                        )));
                        break;
                    }
                }
                ReaderStepOutcome::Shutdown => {
                    out.failure = Some(Error::Backend(format!(
                        "{label}: shutdown with {} of {} splits completed",
                        out.completed.len(),
                        split_ids.len()
                    )));
                    break;
                }
            }
            tokio::time::sleep(backoff).await;
            backoff = next_backoff(backoff);
        }
        out
    }

    /// Pull at most 1 split from `WorkQueue`, run `handler` while holding Oracle & Doris
    /// concurrency slots, and report `complete` or `fail`.
    ///
    /// If `simulate_crash` is true, the split is leased and NEVER completed/failed so its
    /// lease expires and another worker can pick it up (Scenario J).
    pub async fn poll_once<F, Fut>(
        &self,
        handler: F,
        simulate_crash: bool,
    ) -> Result<ReaderStepOutcome>
    where
        F: FnOnce(Split) -> Fut,
        Fut: std::future::Future<Output = Result<u64>>,
    {
        if self.shutdown.is_shutdown() {
            return Ok(ReaderStepOutcome::Shutdown);
        }

        // Acquire Oracle & Doris concurrency slots before pulling work
        let Some(slots) = self.acquire_reader_slots().await? else {
            return Ok(ReaderStepOutcome::ConcurrencySaturated);
        };

        let leased = match self.queue.lease(&self.worker_id, 1, self.lease_ttl).await {
            Ok(l) => l,
            Err(e) => {
                slots.release().await;
                return Err(e);
            }
        };
        let Some(item) = leased.into_iter().next() else {
            slots.release().await;
            return Ok(ReaderStepOutcome::Idle);
        };

        let split_id = item.split.id;
        if simulate_crash {
            // Simulate sudden worker crash: slots & split lease expire naturally via TTL so
            // another pod recovers.
            slots.abandon();
            return Ok(ReaderStepOutcome::Failed {
                split_id,
                retryable: true,
            });
        }

        // A split can run longer than its lease TTL (a streamed read): renew the split lease
        // while the handler runs, or `complete` fails with `StaleToken` and the split is re-read
        // from the start. (The concurrency slots renew themselves, see `HeldSlot`.)
        let renew_every = (self.lease_ttl / 3).max(std::time::Duration::from_millis(1));
        let work = handler(item.split);
        tokio::pin!(work);
        let mut ticker =
            tokio::time::interval_at(tokio::time::Instant::now() + renew_every, renew_every);
        ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        let res = loop {
            tokio::select! {
                r = &mut work => break r,
                _ = ticker.tick() => {
                    if let Err(e) = self.queue.renew(&item.lease, self.lease_ttl).await {
                        tracing::warn!(split_id, error = %e, "split lease renewal failed");
                    }
                }
            }
        };
        slots.release().await;

        match res {
            Ok(rows) => {
                self.queue.complete(&item.lease).await?;
                Ok(ReaderStepOutcome::Completed { split_id, rows })
            }
            Err(err) => {
                let retryable = !matches!(err, Error::InvalidInput(_) | Error::Cancelled(_));
                let reason = (!retryable).then(|| err.to_string());
                let _ = self
                    .queue
                    .fail_with_reason(&item.lease, retryable, reason.as_deref())
                    .await;
                Ok(ReaderStepOutcome::Failed {
                    split_id,
                    retryable,
                })
            }
        }
    }

    /// Read every piece of `sched` with up to `readers` concurrent readers (design 7.2, GSS),
    /// with the bounds of [`Self::drain_splits`] (GA-C1, GA-C2, GA-L6):
    ///
    /// - `readers` is capped at the Oracle scope limit; each reader holds one Oracle and one
    ///   Doris slot while it reads a piece, so the `oracle:{source}` limit bounds the job;
    /// - a reader that cannot get slots waits with doubling backoff; after `max_waits` waits in
    ///   a row (no piece completed meanwhile) it retires if a sibling is still reading (the
    ///   siblings drain the rest, GSS cuts included), else the drain fails ("no reader slot");
    /// - a piece is retried from its lower end after a retryable error, at most
    ///   `split_attempts` attempts; `Error::InvalidInput` or a shutdown fails the drain at once;
    /// - a failure stops the other readers at their next step and every slot is released
    ///   before this returns (no slot is left to expire).
    ///
    /// `step` reads and writes one step (`(step, attempt, step index)`) and returns its rows.
    /// The result lists rows per completed piece; `failure` is `None` only if the scheduler is
    /// drained (every planned split read).
    pub async fn drain_pieces<F, Fut>(
        &self,
        label: &str,
        sched: &crate::gss::GssScheduler,
        readers: usize,
        step: F,
    ) -> SplitDrain
    where
        F: Fn(Split, u32, u32) -> Fut,
        Fut: std::future::Future<Output = Result<u64>>,
    {
        let done = |_: crate::gss::GssDone, _: u64| std::future::ready(Ok(()));
        self.drain_pieces_with(label, sched, readers, step, done)
            .await
    }

    /// [`Self::drain_pieces`], calling `on_done(range, rows)` for every finished piece after
    /// its last step returned (every write of the piece acknowledged), before the piece counts
    /// as completed. An error from `on_done` fails the drain.
    pub async fn drain_pieces_with<F, Fut, D, DFut>(
        &self,
        label: &str,
        sched: &crate::gss::GssScheduler,
        readers: usize,
        step: F,
        on_done: D,
    ) -> SplitDrain
    where
        F: Fn(Split, u32, u32) -> Fut,
        Fut: std::future::Future<Output = Result<u64>>,
        D: Fn(crate::gss::GssDone, u64) -> DFut,
        DFut: std::future::Future<Output = Result<()>>,
    {
        let readers = readers.max(1).min(self.concurrency.oracle_limit.max(1));
        let st = PieceDrainState::default();
        let one = |_reader: usize| self.piece_reader(label, sched, &st, &step, &on_done);
        futures_util::future::join_all((0..readers).map(one)).await;
        let completed = st.completed.into_inner().unwrap_or_else(|e| e.into_inner());
        let mut failure = st.failure.into_inner().unwrap_or_else(|e| e.into_inner());
        if failure.is_none() && !sched.is_drained() {
            failure = Some(Error::Backend(format!(
                "{label}: readers stopped with {} of {} pieces completed, job aborted",
                completed.len(),
                sched.stats().pieces
            )));
        }
        SplitDrain {
            completed,
            polls: st.polls.load(Ordering::Relaxed),
            failure,
        }
    }

    /// The Oracle slot (unless the source takes it itself) and the Doris slot of one reader;
    /// `None` if either scope is full.
    async fn acquire_reader_slots(&self) -> Result<Option<ReaderSlots>> {
        let c = &self.concurrency;
        let oracle = if self.source_gates_oracle {
            None
        } else {
            match self
                .limiter
                .acquire(&c.oracle_scope, &self.worker_id, c.oracle_limit, c.slot_ttl)
                .await?
            {
                Some(l) => Some(HeldSlot::hold(&self.limiter, l, c.slot_ttl)),
                None => return Ok(None),
            }
        };
        // On `None` or an error, a held Oracle slot is released by its drop.
        let doris = self
            .limiter
            .acquire(&c.doris_scope, &self.worker_id, c.doris_limit, c.slot_ttl)
            .await;
        match doris {
            Ok(Some(l)) => Ok(Some(ReaderSlots {
                oracle,
                doris: HeldSlot::hold(&self.limiter, l, c.slot_ttl),
            })),
            Ok(None) => {
                if let Some(o) = oracle {
                    o.release().await;
                }
                Ok(None)
            }
            Err(e) => {
                if let Some(o) = oracle {
                    o.release().await;
                }
                Err(e)
            }
        }
    }

    async fn piece_reader<F, Fut, D, DFut>(
        &self,
        label: &str,
        sched: &crate::gss::GssScheduler,
        st: &PieceDrainState,
        step: &F,
        on_done: &D,
    ) where
        F: Fn(Split, u32, u32) -> Fut,
        Fut: std::future::Future<Output = Result<u64>>,
        D: Fn(crate::gss::GssDone, u64) -> DFut,
        DFut: std::future::Future<Output = Result<()>>,
    {
        let policy = self.retry;
        let next_backoff = |b: Duration| b.saturating_mul(2).min(policy.max_backoff);
        let mut waits = 0u32;
        let mut backoff = policy.initial_backoff;
        let mut seen = st.progress.load(Ordering::SeqCst);
        // The job's cancel token: explicit, or the worker's scope (readers run in its task).
        let cancel = self
            .cancel
            .clone()
            .unwrap_or_else(dse_core::CancelToken::current);
        loop {
            if st.stop.load(Ordering::SeqCst) {
                return;
            }
            // Safe point: between pieces, never during one (a leased piece runs to its end).
            // Once every piece is read the job goes on to its own next safe point.
            if !sched.is_drained()
                && let Err(e) = cancel.check(&format!(
                    "{label}: {} of {} pieces completed",
                    st.completed_len(),
                    sched.stats().pieces
                ))
            {
                st.fail(e);
                return;
            }
            if self.shutdown.is_shutdown() {
                st.fail(Error::Backend(format!(
                    "{label}: shutdown with {} pieces completed",
                    st.completed_len()
                )));
                return;
            }
            st.polls.fetch_add(1, Ordering::Relaxed);
            let slots = match self.acquire_reader_slots().await {
                Err(e) => {
                    st.fail(e);
                    return;
                }
                Ok(Some(slots)) => slots,
                Ok(None) => {
                    let now = st.progress.load(Ordering::SeqCst);
                    if now != seen {
                        (seen, waits, backoff) = (now, 0, policy.initial_backoff);
                    }
                    waits += 1;
                    if waits > policy.max_waits {
                        if st.running.load(Ordering::SeqCst) > 0 {
                            return; // siblings hold slots and drain the rest
                        }
                        st.fail(Error::Backend(format!(
                            "{label}: no reader slot after {} waits; {} of {} pieces \
                             completed, job aborted",
                            policy.max_waits,
                            st.completed_len(),
                            sched.stats().pieces
                        )));
                        return;
                    }
                    tokio::time::sleep(backoff).await;
                    backoff = next_backoff(backoff);
                    continue;
                }
            };
            st.running.fetch_add(1, Ordering::SeqCst);
            let lease = sched.acquire();
            let res = match &lease {
                None => None,
                Some(l) => Some(self.read_piece(label, sched, st, l, step, &cancel).await),
            };
            // Record the piece before this reader stops counting as running: a waiting sibling
            // that sees neither progress nor a running reader fails the drain.
            let mut recorded: Result<()> = Ok(());
            let done = match (&lease, &res) {
                (Some(l), Some(Ok(rows))) => {
                    if let Some(range) = sched.finish(l.id) {
                        recorded = on_done(range, *rows).await;
                    }
                    st.completed
                        .lock()
                        .unwrap_or_else(|e| e.into_inner())
                        .insert(l.id, *rows);
                    st.progress.fetch_add(1, Ordering::SeqCst);
                    true
                }
                (Some(l), Some(Err(_))) => {
                    sched.release(l.id);
                    false
                }
                _ => false,
            };
            // A piece that cannot be recorded (a fenced progress write) stops the drain.
            let res = match recorded {
                Ok(()) => res,
                Err(e) => Some(Err(e)),
            };
            slots.release().await;
            st.running.fetch_sub(1, Ordering::SeqCst);
            match res {
                None => return, // nothing left to read or cut
                Some(Err(e)) => {
                    st.fail(e);
                    return;
                }
                Some(Ok(_)) => {
                    debug_assert!(done);
                    let _ = done;
                    (waits, backoff) = (0, policy.initial_backoff);
                }
            }
        }
    }

    /// One piece, step by step, with bounded retries from its lower end.
    async fn read_piece<F, Fut>(
        &self,
        label: &str,
        sched: &crate::gss::GssScheduler,
        st: &PieceDrainState,
        lease: &crate::gss::GssLease,
        step: &F,
        cancel: &dse_core::CancelToken,
    ) -> Result<u64>
    where
        F: Fn(Split, u32, u32) -> Fut,
        Fut: std::future::Future<Output = Result<u64>>,
    {
        let policy = self.retry;
        let mut backoff = policy.initial_backoff;
        let mut attempt = 1u32;
        loop {
            let mut rows = 0u64;
            let mut index = 0u32;
            let res: Result<()> = async {
                while let Some(s) = sched.next_step(lease.id) {
                    if st.stop.load(Ordering::SeqCst) {
                        return Err(Error::Backend(format!("{label}: stopped")));
                    }
                    if self.shutdown.is_shutdown() {
                        st.fail(Error::Backend(format!(
                            "{label}: shutdown with {} pieces completed",
                            st.completed_len()
                        )));
                        return Err(Error::Backend(format!("{label}: stopped")));
                    }
                    rows += step(s, attempt, index).await?;
                    index += 1;
                }
                Ok(())
            }
            .await;
            match res {
                Ok(()) => return Ok(rows),
                Err(_) if st.stop.load(Ordering::SeqCst) => {
                    return Err(Error::Backend(format!("{label}: stopped")));
                }
                Err(e @ Error::InvalidInput(_)) => {
                    return Err(Error::Backend(format!(
                        "{label}: split {} failed with a non-retryable error ({e}); {} pieces \
                         completed, job aborted",
                        lease.id,
                        st.completed_len()
                    )));
                }
                // A cancelled job sends no more reads: no retry, the drain ends as cancelled.
                Err(e @ Error::Cancelled(_)) => return Err(e),
                Err(e) if cancel.stops_job() => {
                    cancel.check(&format!(
                        "{label}: piece {} failed after the cancel ({e}); {} pieces completed",
                        lease.id,
                        st.completed_len()
                    ))?;
                    return Err(e);
                }
                Err(e) if attempt >= policy.split_attempts.max(1) => {
                    return Err(Error::Backend(format!(
                        "{label}: split {} failed {attempt} times ({e}); {} pieces completed, \
                         job aborted",
                        lease.id,
                        st.completed_len()
                    )));
                }
                Err(e) => {
                    tracing::warn!(
                        piece = lease.id,
                        attempt,
                        error = %e,
                        "{label}: snapshot piece failed; retrying it from its lower end"
                    );
                    sched.restart(lease.id);
                    tokio::time::sleep(backoff).await;
                    backoff = backoff.saturating_mul(2).min(policy.max_backoff);
                    attempt += 1;
                }
            }
        }
    }
}
