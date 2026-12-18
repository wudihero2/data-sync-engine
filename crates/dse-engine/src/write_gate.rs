//! Per-table write gate protecting atomic shadow swaps against Doris's in-flight write quirk
//! (`docs/design.md` section 8.4 & `docs/spikes/stage0.md` Spike 3).
//!
//! Uses a [`ConcurrencyLimiter`] scope `table:{name}:write` with a fixed capacity `max_writers`:
//! - Normal writers (`log -> raw` apply, `BatchIncr`, `Replay`, `Full` finalize) acquire **1 shared slot**.
//! - Swappers (`Full`, `DataInit`) acquire an exclusive swap lease (`table:{name}:write:swap`) so
//!   at most one swapper drains at a time, mark the gate closing, and acquire **all `max_writers` slots**
//!   from `table:{name}:write` (draining every in-flight writer).
//! - If draining exceeds `drain_timeout`, all partially acquired slots are released, an alert is
//!   emitted through [`Notifier`], and the swap is aborted with [`Error::Busy`] (never hard-swaps).

use dse_coord_local::Clock;
use dse_core::traits::{ConcurrencyLimiter, Lease, LeaseStore, Notifier};
use dse_core::{Error, Result};
use std::collections::HashSet;
use std::sync::{
    Arc, Mutex,
    atomic::{AtomicBool, Ordering},
};
use std::time::Duration;

/// Default maximum concurrent shared writers per table write gate.
pub const DEFAULT_WRITE_GATE_SLOTS: usize = 8;

/// Format the `ConcurrencyLimiter` scope for a table's write gate (design 8.4).
pub fn write_gate_scope(table: &str) -> String {
    format!("table:{table}:write")
}

fn swap_coordinator_key(table: &str) -> String {
    format!("table:{table}:write:swap")
}

/// Shared health signal checked before committing a guarded write.
#[derive(Clone, Default)]
pub struct WriteGuard(Arc<AtomicBool>);
impl WriteGuard {
    pub fn is_lost(&self) -> bool {
        self.0.load(Ordering::SeqCst)
    }
    /// `StaleToken` (counted as `dse_stale_token_total{site="guarded_write"}`) once lost.
    pub fn check(&self) -> Result<()> {
        if self.is_lost() {
            crate::ops_metrics::record_stale_token(
                crate::ops_metrics::StaleTokenSite::GuardedWrite,
            );
            Err(Error::StaleToken)
        } else {
            Ok(())
        }
    }
}
struct Renewal {
    task: tokio::task::JoinHandle<()>,
    guard: WriteGuard,
}
impl Drop for Renewal {
    fn drop(&mut self) {
        self.task.abort();
    }
}
fn renew_slot(
    limiter: Arc<dyn ConcurrencyLimiter>,
    lease: Lease,
    ttl: Duration,
    guard: WriteGuard,
) -> Renewal {
    let health = guard.clone();
    let task = tokio::spawn(async move {
        loop {
            tokio::time::sleep((ttl / 3).max(Duration::from_nanos(1))).await;
            if limiter.renew(&lease, ttl).await.is_err() {
                health.0.store(true, Ordering::SeqCst);
                crate::ops_metrics::record_write_guard_lost();
                break;
            }
        }
    });
    Renewal { task, guard }
}
fn renew_swap(
    store: Arc<dyn LeaseStore>,
    lease: Lease,
    ttl: Duration,
    guard: WriteGuard,
) -> Renewal {
    let health = guard.clone();
    let task = tokio::spawn(async move {
        loop {
            tokio::time::sleep((ttl / 3).max(Duration::from_nanos(1))).await;
            if store.renew(&lease, ttl).await.is_err() {
                health.0.store(true, Ordering::SeqCst);
                crate::ops_metrics::record_write_guard_lost();
                break;
            }
        }
    });
    Renewal { task, guard }
}

/// Shared write-gate guard held by a writer while mutating `raw.{table}`.
pub struct SharedWritePermit {
    renewal: Renewal,
    limiter: Arc<dyn ConcurrencyLimiter>,
    lease: Option<Lease>,
}

impl SharedWritePermit {
    pub fn guard(&self) -> &WriteGuard {
        &self.renewal.guard
    }
    pub fn is_lost(&self) -> bool {
        self.guard().is_lost()
    }
    /// Explicitly release the shared write slot back to the limiter.
    pub async fn release(mut self) -> Result<()> {
        self.renewal.task.abort();
        if let Some(lease) = self.lease.take() {
            self.limiter.release(&lease).await?;
        }
        Ok(())
    }
}

/// Exclusive write-gate guard held across an atomic shadow swap.
/// Guarantees zero active writers on `table:{name}:write`.
pub struct ExclusiveWritePermit {
    renewals: Vec<Renewal>,
    guard: WriteGuard,
    table: String,
    limiter: Arc<dyn ConcurrencyLimiter>,
    leases: Arc<dyn LeaseStore>,
    closing_tables: Arc<Mutex<HashSet<String>>>,
    slot_leases: Vec<Lease>,
    swap_lease: Option<Lease>,
}

impl ExclusiveWritePermit {
    pub fn guard(&self) -> &WriteGuard {
        &self.guard
    }
    pub fn is_lost(&self) -> bool {
        self.guard.is_lost()
    }
    /// Release all `max_writers` slots and re-open the write gate.
    pub async fn release(mut self) -> Result<()> {
        self.renewals.clear();
        let mut first_err = None;
        for lease in self.slot_leases.drain(..) {
            if let Err(e) = self.limiter.release(&lease).await
                && first_err.is_none()
            {
                first_err = Some(e);
            }
        }
        if let Some(swap_lease) = self.swap_lease.take()
            && let Err(e) = self.leases.release(&swap_lease).await
            && first_err.is_none()
        {
            first_err = Some(e);
        }
        if let Ok(mut guard) = self.closing_tables.lock() {
            guard.remove(&self.table);
        }
        match first_err {
            Some(e) => Err(e),
            None => Ok(()),
        }
    }
}

/// Distributed per-table write gate backed by [`ConcurrencyLimiter`], [`LeaseStore`], and [`Notifier`].
#[derive(Clone)]
pub struct WriteGate {
    limiter: Arc<dyn ConcurrencyLimiter>,
    leases: Arc<dyn LeaseStore>,
    notifier: Arc<dyn Notifier>,
    clock: Arc<dyn Clock>,
    max_writers: usize,
    slot_ttl: Duration,
    /// In-process closing set to prevent local writer starvation while a swapper drains slots.
    closing_tables: Arc<Mutex<HashSet<String>>>,
}

impl WriteGate {
    pub fn new(
        limiter: Arc<dyn ConcurrencyLimiter>,
        leases: Arc<dyn LeaseStore>,
        notifier: Arc<dyn Notifier>,
        clock: Arc<dyn Clock>,
        max_writers: usize,
        slot_ttl: Duration,
    ) -> Self {
        Self {
            limiter,
            leases,
            notifier,
            clock,
            max_writers: max_writers.max(1),
            slot_ttl,
            closing_tables: Arc::new(Mutex::new(HashSet::new())),
        }
    }

    pub fn max_writers(&self) -> usize {
        self.max_writers
    }

    /// Try to acquire a single shared writer slot on `table:{name}:write`.
    /// Returns `Ok(None)` if the gate is currently closing for a swap or saturated.
    pub async fn try_acquire_shared(
        &self,
        table: &str,
        owner: &str,
    ) -> Result<Option<SharedWritePermit>> {
        if self.closing_tables.lock().is_ok_and(|g| g.contains(table)) {
            return Ok(None);
        }
        let scope = write_gate_scope(table);
        let Some(lease) = self
            .limiter
            .acquire(&scope, owner, self.max_writers, self.slot_ttl)
            .await?
        else {
            return Ok(None);
        };
        Ok(Some(SharedWritePermit {
            renewal: renew_slot(
                self.limiter.clone(),
                lease.clone(),
                self.slot_ttl,
                WriteGuard::default(),
            ),
            limiter: Arc::clone(&self.limiter),
            lease: Some(lease),
        }))
    }

    /// Acquire a shared writer slot, returning [`Error::Busy`] if the gate is closed or full.
    pub async fn acquire_shared(&self, table: &str, owner: &str) -> Result<SharedWritePermit> {
        self.try_acquire_shared(table, owner)
            .await?
            .ok_or(Error::Busy)
    }

    /// Close the gate and drain all shared slots until exclusive ownership is held, or abort
    /// and alert via [`Notifier`] if `drain_timeout` elapses on `self.clock`.
    pub async fn acquire_exclusive(
        &self,
        table: &str,
        owner: &str,
        drain_timeout: Duration,
        poll_step: Duration,
    ) -> Result<ExclusiveWritePermit> {
        let swap_key = swap_coordinator_key(table);
        let Some(swap_lease) = self.leases.acquire(&swap_key, owner, self.slot_ttl).await? else {
            return Err(Error::Busy);
        };

        if let Ok(mut guard) = self.closing_tables.lock() {
            guard.insert(table.to_string());
        }

        let scope = write_gate_scope(table);
        let start = self.clock.now();
        let mut acquired = Vec::with_capacity(self.max_writers);
        let guard = WriteGuard::default();
        let mut renewals = vec![renew_swap(
            self.leases.clone(),
            swap_lease.clone(),
            self.slot_ttl,
            guard.clone(),
        )];

        while acquired.len() < self.max_writers {
            let result = if guard.is_lost() {
                Err(Error::StaleToken)
            } else {
                self.limiter
                    .acquire(&scope, owner, self.max_writers, self.slot_ttl)
                    .await
            };
            match result {
                Ok(Some(lease)) => {
                    renewals.push(renew_slot(
                        self.limiter.clone(),
                        lease.clone(),
                        self.slot_ttl,
                        guard.clone(),
                    ));
                    acquired.push(lease);
                    continue;
                }
                Ok(None) => {}
                Err(e) => {
                    renewals.clear();
                    for lease in acquired.drain(..) {
                        let _ = self.limiter.release(&lease).await;
                    }
                    let _ = self.leases.release(&swap_lease).await;
                    if let Ok(mut g) = self.closing_tables.lock() {
                        g.remove(table);
                    }
                    return Err(e);
                }
            }

            if self.clock.now().saturating_sub(start) >= drain_timeout {
                renewals.clear();
                // Drain timed out: release every partial slot, re-open gate, alert, and abort!
                for lease in acquired.drain(..) {
                    let _ = self.limiter.release(&lease).await;
                }
                let _ = self.leases.release(&swap_lease).await;
                if let Ok(mut guard) = self.closing_tables.lock() {
                    guard.remove(table);
                }
                let subject = format!("WriteGate drain timeout for table {table}");
                let message = format!(
                    "Aborted shadow swap for '{table}' after draining {:?} (owner={owner}); \
                     writers still active on scope '{scope}'.",
                    drain_timeout
                );
                let _ = self.notifier.notify(&subject, &message).await;
                return Err(Error::Busy);
            }

            if poll_step.is_zero() {
                tokio::task::yield_now().await;
            } else {
                tokio::time::sleep(poll_step).await;
            }
        }

        Ok(ExclusiveWritePermit {
            renewals,
            guard,
            table: table.to_string(),
            limiter: Arc::clone(&self.limiter),
            leases: Arc::clone(&self.leases),
            closing_tables: Arc::clone(&self.closing_tables),
            slot_leases: acquired,
            swap_lease: Some(swap_lease),
        })
    }
}
