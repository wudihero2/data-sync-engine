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
use std::collections::HashMap;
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

// The process-local marker has no TTL. Tie it to the drain future and
// then the exclusive permit so cancellation cannot strand a closed gate.
// A delayed drop must not reopen a newer swapper's gate.
struct ClosingTable {
    tables: Arc<Mutex<HashMap<String, u64>>>,
    table: String,
    token: u64,
}

impl Drop for ClosingTable {
    fn drop(&mut self) {
        if let Ok(mut tables) = self.tables.lock()
            && tables.get(&self.table) == Some(&self.token)
        {
            tables.remove(&self.table);
        }
    }
}

// Attempt every release before reopening the swap lease, including on partial failure.
async fn release_slots(limiter: &dyn ConcurrencyLimiter, slots: &[Lease]) -> Result<()> {
    futures_util::future::join_all(slots.iter().map(|lease| limiter.release(lease)))
        .await
        .into_iter()
        .collect()
}

/// Exclusive write-gate guard held across an atomic shadow swap.
/// Guarantees zero active writers on `table:{name}:write`.
pub struct ExclusiveWritePermit {
    renewals: Vec<Renewal>,
    guard: WriteGuard,
    _closing: ClosingTable,
    limiter: Arc<dyn ConcurrencyLimiter>,
    leases: Arc<dyn LeaseStore>,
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
        let mut first_err = release_slots(self.limiter.as_ref(), &self.slot_leases)
            .await
            .err();
        if let Some(swap_lease) = self.swap_lease.take()
            && let Err(e) = self.leases.release(&swap_lease).await
            && first_err.is_none()
        {
            first_err = Some(e);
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
    closing_tables: Arc<Mutex<HashMap<String, u64>>>,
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
            closing_tables: Arc::new(Mutex::new(HashMap::new())),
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
        if self
            .closing_tables
            .lock()
            .is_ok_and(|g| g.contains_key(table))
        {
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

        let closing = ClosingTable {
            tables: Arc::clone(&self.closing_tables),
            table: table.to_string(),
            token: swap_lease.token,
        };
        if let Ok(mut guard) = self.closing_tables.lock() {
            guard.insert(table.to_string(), swap_lease.token);
        }

        let scope = write_gate_scope(table);
        let start = self.clock.now();
        let wall_start = tokio::time::Instant::now();
        let elapsed = || {
            self.clock
                .now()
                .saturating_sub(start)
                .max(wall_start.elapsed())
        };
        let mut acquired = Vec::with_capacity(self.max_writers);
        let guard = WriteGuard::default();
        let mut renewals = vec![renew_swap(
            self.leases.clone(),
            swap_lease.clone(),
            self.slot_ttl,
            guard.clone(),
        )];

        // One deadline for all rounds, including slow requests. The injected
        // clock can advance independently of Tokio in simulations. Zero means
        // a single non-blocking probe, with no wait for occupied slots.
        // A PG commit can win a race with timeout cancellation before reporting
        // its grants. Such slots are never renewed and expire within slot_ttl.
        // Abort the swap and release every reported grant. A retry may wait for
        // those unreported slots, but cannot proceed with incomplete ownership.
        let drain = async {
            loop {
                guard.check()?;
                let remaining = self.max_writers - acquired.len();
                let mut duplicate = false;
                self.limiter
                    .acquire_available(
                        &scope,
                        owner,
                        self.max_writers,
                        self.slot_ttl,
                        remaining,
                        &mut |lease| {
                            // A slot expiring and being reclaimed cannot count twice.
                            duplicate |= acquired.iter().any(|held: &Lease| held.key == lease.key);
                            renewals.push(renew_slot(
                                self.limiter.clone(),
                                lease.clone(),
                                self.slot_ttl,
                                guard.clone(),
                            ));
                            acquired.push(lease);
                        },
                    )
                    .await?;
                guard.check()?;
                if duplicate || acquired.len() > self.max_writers {
                    return Err(Error::StaleToken);
                }
                let spent = elapsed();
                if !drain_timeout.is_zero() && spent >= drain_timeout {
                    return Ok(false);
                }
                if acquired.len() == self.max_writers {
                    return Ok(true);
                }
                if drain_timeout.is_zero() {
                    return Ok(false);
                }
                if poll_step.is_zero() {
                    tokio::task::yield_now().await;
                } else {
                    tokio::time::sleep(poll_step.min(drain_timeout - spent)).await;
                }
                if elapsed() >= drain_timeout {
                    return Ok(false);
                }
            }
        };
        let result = if drain_timeout.is_zero() {
            drain.await
        } else {
            tokio::time::timeout_at(wall_start + drain_timeout, drain)
                .await
                .unwrap_or(Ok(false))
        };
        if !matches!(result, Ok(true)) {
            let spent = elapsed();
            renewals.clear();
            let _ = release_slots(self.limiter.as_ref(), &acquired).await;
            let _ = self.leases.release(&swap_lease).await;
            result?;
            tracing::warn!(
                table, owner, elapsed = ?spent,
                held = acquired.len(), required = self.max_writers, "write gate drain timed out"
            );
            let subject = format!("WriteGate drain timeout for table {table}");
            let message = format!(
                "Aborted shadow swap for '{table}' after draining {drain_timeout:?} (owner={owner}); \
                 writers still active on scope '{scope}'."
            );
            let _ = self.notifier.notify(&subject, &message).await;
            return Err(Error::Busy);
        }

        Ok(ExclusiveWritePermit {
            renewals,
            guard,
            _closing: closing,
            limiter: Arc::clone(&self.limiter),
            leases: Arc::clone(&self.leases),
            slot_leases: acquired,
            swap_lease: Some(swap_lease),
        })
    }
}
