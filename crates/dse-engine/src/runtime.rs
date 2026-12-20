//! Enumerator/Reader runtime primitives:
//! - Sticky Enumerator lease holding + renewal + immediate stop on fencing token loss
//! - Reader split execution with `WorkQueue` + `ConcurrencyLimiter` scopes (per Oracle source / Doris cluster)
//! - Graceful shutdown signal (stop taking new work, finish current batch, release leases)
//! - Per-table pause / resume controller (keeps lease, freezes checkpoint)
//! - In-memory `Notifier` for tests and simulation assertions

use async_trait::async_trait;
use dse_core::traits::{ConcurrencyLimiter, Lease, LeaseStore, Notifier, WorkQueue};
use dse_core::{Error, Result, Split};
use std::collections::HashSet;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::task::JoinHandle;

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

/// Sticky Enumerator lease guard with fencing token tracking and optional background renewal.
pub struct EnumeratorLease {
    leases: Arc<dyn LeaseStore>,
    lease: Option<Lease>,
    ttl: Duration,
    lost: Arc<AtomicBool>,
    renew_task: Option<JoinHandle<()>>,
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
            renew_task: None,
        }))
    }

    /// Spawn a background renewal loop that marks the lease lost immediately on `StaleToken`.
    pub fn start_background_renewal(&mut self, interval: Duration) {
        if self.renew_task.is_some() {
            return;
        }
        let Some(lease) = self.lease.clone() else {
            return;
        };
        let leases = Arc::clone(&self.leases);
        let ttl = self.ttl;
        let lost = Arc::clone(&self.lost);
        self.renew_task = Some(tokio::spawn(async move {
            loop {
                tokio::time::sleep(interval).await;
                if lost.load(Ordering::SeqCst) {
                    break;
                }
                if leases.renew(&lease, ttl).await.is_err() {
                    lost.store(true, Ordering::SeqCst);
                    break;
                }
            }
        }));
    }

    pub fn fencing_token(&self) -> u64 {
        self.lease.as_ref().map_or(0, |l| l.token)
    }

    pub fn is_lost(&self) -> bool {
        self.lost.load(Ordering::SeqCst) || self.lease.is_none()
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
        if let Some(handle) = self.renew_task.take() {
            handle.abort();
        }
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
        if let Some(handle) = self.renew_task.take() {
            handle.abort();
        }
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
        }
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
        let Some(ora_slot) = self
            .limiter
            .acquire(
                &self.concurrency.oracle_scope,
                &self.worker_id,
                self.concurrency.oracle_limit,
                self.concurrency.slot_ttl,
            )
            .await?
        else {
            return Ok(ReaderStepOutcome::ConcurrencySaturated);
        };

        let dor_slot = match self
            .limiter
            .acquire(
                &self.concurrency.doris_scope,
                &self.worker_id,
                self.concurrency.doris_limit,
                self.concurrency.slot_ttl,
            )
            .await?
        {
            Some(l) => l,
            None => {
                let _ = self.limiter.release(&ora_slot).await;
                return Ok(ReaderStepOutcome::ConcurrencySaturated);
            }
        };

        let leased = self.queue.lease(&self.worker_id, 1, self.lease_ttl).await?;
        let Some(item) = leased.into_iter().next() else {
            let _ = self.limiter.release(&dor_slot).await;
            let _ = self.limiter.release(&ora_slot).await;
            return Ok(ReaderStepOutcome::Idle);
        };

        let split_id = item.split.id;
        if simulate_crash {
            // Simulate sudden worker crash: release local resources? No—slots & split lease
            // expire naturally via TTL so another pod recovers!
            return Ok(ReaderStepOutcome::Failed {
                split_id,
                retryable: true,
            });
        }

        let res = handler(item.split).await;
        let _ = self.limiter.release(&dor_slot).await;
        let _ = self.limiter.release(&ora_slot).await;

        match res {
            Ok(rows) => {
                self.queue.complete(&item.lease).await?;
                Ok(ReaderStepOutcome::Completed { split_id, rows })
            }
            Err(err) => {
                let retryable = !matches!(err, Error::InvalidInput(_));
                let _ = self.queue.fail(&item.lease, retryable).await;
                Ok(ReaderStepOutcome::Failed {
                    split_id,
                    retryable,
                })
            }
        }
    }
}
