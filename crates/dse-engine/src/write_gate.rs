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
use futures_util::StreamExt;
use std::collections::HashMap;
use std::sync::{
    Arc, Mutex, OnceLock,
    atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering},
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
#[derive(Clone)]
enum RenewTarget {
    Slot(Arc<dyn ConcurrencyLimiter>, Lease),
    Swap(Arc<dyn LeaseStore>, Lease),
}

struct WheelEntry {
    target: RenewTarget,
    ttl: Duration,
    interval: Duration,
    next_due: tokio::time::Instant,
    guard: WriteGuard,
}

struct WriteGateWheel {
    runtime_id: tokio::runtime::Id,
    entries: Mutex<HashMap<u64, WheelEntry>>,
    notify: tokio::sync::Notify,
}

static WRITE_GATE_WHEELS: OnceLock<Mutex<HashMap<tokio::runtime::Id, Arc<WriteGateWheel>>>> =
    OnceLock::new();
static NEXT_WHEEL_ENTRY_ID: AtomicU64 = AtomicU64::new(1);
static ACTIVE_WRITE_GATE_WHEEL_TASKS: AtomicUsize = AtomicUsize::new(0);

/// Number of active shared `WriteGate` renewal wheel tasks across Tokio runtimes.
#[doc(hidden)]
pub fn active_write_gate_renewal_tasks() -> usize {
    ACTIVE_WRITE_GATE_WHEEL_TASKS.load(Ordering::SeqCst)
}

fn wheels_map() -> &'static Mutex<HashMap<tokio::runtime::Id, Arc<WriteGateWheel>>> {
    WRITE_GATE_WHEELS.get_or_init(|| Mutex::new(HashMap::new()))
}

struct WheelTaskGuard;
impl Drop for WheelTaskGuard {
    fn drop(&mut self) {
        ACTIVE_WRITE_GATE_WHEEL_TASKS.fetch_sub(1, Ordering::SeqCst);
    }
}

async fn run_write_gate_wheel(wheel: Arc<WriteGateWheel>) {
    ACTIVE_WRITE_GATE_WHEEL_TASKS.fetch_add(1, Ordering::SeqCst);
    let _task_guard = WheelTaskGuard;
    loop {
        let now = tokio::time::Instant::now();
        let (due, earliest) = {
            let mut entries = wheel.entries.lock().unwrap_or_else(|e| e.into_inner());
            entries.retain(|_, e| !e.guard.is_lost());
            if entries.is_empty() {
                drop(entries);
                let mut map = wheels_map().lock().unwrap_or_else(|e| e.into_inner());
                let still_empty = wheel
                    .entries
                    .lock()
                    .unwrap_or_else(|e| e.into_inner())
                    .is_empty();
                if still_empty {
                    if map
                        .get(&wheel.runtime_id)
                        .is_some_and(|w| Arc::ptr_eq(w, &wheel))
                    {
                        map.remove(&wheel.runtime_id);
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
                        entry.target.clone(),
                        entry.ttl,
                        entry.interval,
                        entry.guard.clone(),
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
            let wheel_ref = &wheel;
            futures_util::stream::iter(due)
                .for_each_concurrent(16, |(id, target, ttl, interval, guard)| async move {
                    if guard.is_lost() {
                        return;
                    }
                    let res = match target {
                        RenewTarget::Slot(limiter, lease) => limiter.renew(&lease, ttl).await,
                        RenewTarget::Swap(store, lease) => store.renew(&lease, ttl).await,
                    };
                    let mut entries = wheel_ref.entries.lock().unwrap_or_else(|e| e.into_inner());
                    match res {
                        Ok(()) => {
                            if let Some(entry) = entries.get_mut(&id) {
                                entry.next_due = tokio::time::Instant::now() + interval;
                            }
                        }
                        Err(_) => {
                            guard.0.store(true, Ordering::SeqCst);
                            crate::ops_metrics::record_write_guard_lost();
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
                _ = wheel.notify.notified() => {}
            }
        }
    }
}

struct Renewal {
    wheel: Arc<WriteGateWheel>,
    id: u64,
    cancelled: bool,
    guard: WriteGuard,
}

impl Renewal {
    fn register(target: RenewTarget, ttl: Duration, guard: WriteGuard) -> Self {
        let interval = (ttl / 3).max(Duration::from_nanos(1));
        let next_due = tokio::time::Instant::now() + interval;
        let id = NEXT_WHEEL_ENTRY_ID.fetch_add(1, Ordering::Relaxed);
        let handle = tokio::runtime::Handle::current();
        let runtime_id = handle.id();
        let entry = WheelEntry {
            target,
            ttl,
            interval,
            next_due,
            guard: guard.clone(),
        };
        let (wheel, spawn) = {
            let mut map = wheels_map().lock().unwrap_or_else(|e| e.into_inner());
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
                let wheel = Arc::new(WriteGateWheel {
                    runtime_id,
                    entries: Mutex::new(entries),
                    notify: tokio::sync::Notify::new(),
                });
                map.insert(runtime_id, Arc::clone(&wheel));
                (wheel, true)
            }
        };
        if spawn {
            handle.spawn(run_write_gate_wheel(Arc::clone(&wheel)));
        } else {
            wheel.notify.notify_one();
        }
        Self {
            wheel,
            id,
            cancelled: false,
            guard,
        }
    }

    fn cancel(&mut self) {
        if !self.cancelled {
            self.cancelled = true;
            self.wheel
                .entries
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .remove(&self.id);
            self.wheel.notify.notify_one();
        }
    }
}

impl Drop for Renewal {
    fn drop(&mut self) {
        self.cancel();
    }
}

fn renew_slot(
    limiter: Arc<dyn ConcurrencyLimiter>,
    lease: Lease,
    ttl: Duration,
    guard: WriteGuard,
) -> Renewal {
    Renewal::register(RenewTarget::Slot(limiter, lease), ttl, guard)
}

fn renew_swap(
    store: Arc<dyn LeaseStore>,
    lease: Lease,
    ttl: Duration,
    guard: WriteGuard,
) -> Renewal {
    Renewal::register(RenewTarget::Swap(store, lease), ttl, guard)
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
        self.renewal.cancel();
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
    ttl: Duration,
    clock: Arc<dyn Clock>,
}

impl ExclusiveWritePermit {
    pub fn guard(&self) -> &WriteGuard {
        &self.guard
    }
    pub fn is_lost(&self) -> bool {
        self.guard.is_lost()
    }
    /// Revalidate every grant at the dispatch boundary. The renewal wheel may not
    /// have observed an expiry or revocation yet.
    pub async fn verify(&self) -> Result<()> {
        self.guard.check()?;
        let started = self.clock.now();
        let swap = self.swap_lease.as_ref().ok_or(Error::StaleToken)?;
        let checks = async {
            let (swap_result, slots) = tokio::join!(
                self.leases.renew(swap, self.ttl),
                futures_util::future::join_all(
                    self.slot_leases
                        .iter()
                        .map(|slot| self.limiter.renew(slot, self.ttl))
                )
            );
            swap_result?;
            slots.into_iter().collect::<Result<()>>()
        };
        match tokio::time::timeout(self.ttl, checks).await {
            Ok(Ok(())) if self.clock.now().saturating_sub(started) < self.ttl => self.guard.check(),
            _ => {
                self.guard.0.store(true, Ordering::SeqCst);
                self.guard.check()
            }
        }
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
            let _ = self
                .notifier
                .alert(
                    dse_core::alert::EngineAlert::WriteGateDrainTimeout,
                    table,
                    &subject,
                    &message,
                )
                .await;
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
            ttl: self.slot_ttl,
            clock: Arc::clone(&self.clock),
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{ManualClock, MemoryNotifier};
    use dse_coord_local::Local;

    struct SelectiveFailLimiter {
        inner: Arc<Local>,
        fail_key: Mutex<Option<String>>,
        renew_calls: AtomicUsize,
    }

    #[async_trait::async_trait]
    impl ConcurrencyLimiter for SelectiveFailLimiter {
        async fn acquire(
            &self,
            scope: &str,
            owner: &str,
            limit: usize,
            ttl: Duration,
        ) -> Result<Option<Lease>> {
            ConcurrencyLimiter::acquire(&*self.inner, scope, owner, limit, ttl).await
        }
        async fn renew(&self, lease: &Lease, ttl: Duration) -> Result<()> {
            self.renew_calls.fetch_add(1, Ordering::SeqCst);
            if self
                .fail_key
                .lock()
                .unwrap()
                .as_deref()
                .is_some_and(|k| k == lease.key)
            {
                return Err(Error::StaleToken);
            }
            ConcurrencyLimiter::renew(&*self.inner, lease, ttl).await
        }
        async fn release(&self, lease: &Lease) -> Result<()> {
            ConcurrencyLimiter::release(&*self.inner, lease).await
        }
    }

    #[tokio::test(start_paused = true)]
    async fn shared_wheel_skips_short_writes_and_marks_only_failed_guard_lost() {
        let clock = Arc::new(ManualClock::new(1_000));
        let local = Arc::new(Local::new(clock.clone()));
        let limiter = Arc::new(SelectiveFailLimiter {
            inner: local.clone(),
            fail_key: Mutex::new(None),
            renew_calls: AtomicUsize::new(0),
        });
        let gate = WriteGate::new(
            limiter.clone(),
            local.clone(),
            Arc::new(MemoryNotifier::new()),
            clock,
            128,
            Duration::from_secs(15),
        );

        // 100 short writes (< ttl/3 = 5s) must trigger 0 renew RPCs and at most 1 wheel task.
        for i in 0..100 {
            let p = gate
                .acquire_shared("t_short", &format!("w{i}"))
                .await
                .unwrap();
            assert!(!p.is_lost());
            p.release().await.unwrap();
        }
        assert_eq!(limiter.renew_calls.load(Ordering::SeqCst), 0);

        // 2 long permits held past ttl/3: fail only permit A's renewal and verify A is marked
        // lost while B stays healthy.
        let p_a = gate.acquire_shared("t_long", "a").await.unwrap();
        let p_b = gate.acquire_shared("t_long", "b").await.unwrap();
        let key_a = p_a.lease.as_ref().unwrap().key.clone();
        *limiter.fail_key.lock().unwrap() = Some(key_a);

        tokio::time::advance(Duration::from_secs(6)).await;
        tokio::task::yield_now().await;
        tokio::time::sleep(Duration::from_millis(10)).await;

        assert!(
            p_a.is_lost(),
            "failed renewal in shared wheel must mark affected WriteGuard lost"
        );
        assert!(matches!(p_a.guard().check(), Err(Error::StaleToken)));
        assert!(
            !p_b.is_lost(),
            "healthy sibling permit must remain valid when another permit fails"
        );
        assert!(limiter.renew_calls.load(Ordering::SeqCst) >= 2);
        let _ = p_a.release().await;
        p_b.release().await.unwrap();
    }

    #[tokio::test(start_paused = true)]
    async fn shared_wheel_renews_write_running_3x_ttl_and_isolates_failed_guard() {
        let ttl = Duration::from_secs(15);
        let clock = Arc::new(ManualClock::new(1_000));
        let local = Arc::new(Local::new(clock.clone()));
        let limiter = Arc::new(SelectiveFailLimiter {
            inner: local.clone(),
            fail_key: Mutex::new(None),
            renew_calls: AtomicUsize::new(0),
        });
        let gate = WriteGate::new(
            limiter.clone(),
            local.clone(),
            Arc::new(MemoryNotifier::new()),
            clock.clone(),
            2,
            ttl,
        );

        // Acquire a shared permit (starts like any short write) and hold it for 3x TTL (45 s),
        // advancing both Tokio virtual time and ManualClock together in 1 s steps.
        let long_permit = gate.acquire_shared("t_long_3x", "w_long").await.unwrap();
        for _ in 0..45 {
            clock.advance(Duration::from_secs(1));
            tokio::time::sleep(Duration::from_secs(1)).await;
            assert!(
                !long_permit.is_lost(),
                "long write must remain renewed throughout 3x TTL"
            );
            long_permit
                .guard()
                .check()
                .expect("guard check must stay Ok throughout 3x TTL");
        }
        // Renewed every ttl/3 = 5 s -> at least 8 renewals over 45 s.
        assert!(
            limiter.renew_calls.load(Ordering::SeqCst) >= 8,
            "expected >= 8 renewals over 3x TTL, got {}",
            limiter.renew_calls.load(Ordering::SeqCst)
        );
        // Prove the lease is genuinely still active in the backing limiter at t = 3x TTL:
        // an exclusive drain probe with timeout=0 must return Busy, never steal the slot.
        assert!(matches!(
            gate.acquire_exclusive("t_long_3x", "swapper", Duration::ZERO, Duration::ZERO)
                .await,
            Err(Error::Busy)
        ));

        // Now acquire a second permit on the same table and fail ONLY the second permit's renewal.
        let doomed_permit = gate.acquire_shared("t_long_3x", "w_doomed").await.unwrap();
        let doomed_key = doomed_permit.lease.as_ref().unwrap().key.clone();
        *limiter.fail_key.lock().unwrap() = Some(doomed_key);

        for _ in 0..6 {
            clock.advance(Duration::from_secs(1));
            tokio::time::sleep(Duration::from_secs(1)).await;
        }
        assert!(
            doomed_permit.is_lost(),
            "failed renewal must mark doomed permit lost"
        );
        assert!(
            matches!(doomed_permit.guard().check(), Err(Error::StaleToken)),
            "next write check on failed permit must return StaleToken"
        );
        assert!(
            !long_permit.is_lost(),
            "healthy sibling permit must not be marked lost when another permit fails"
        );
        assert!(long_permit.guard().check().is_ok());

        let _ = doomed_permit.release().await;
        long_permit.release().await.unwrap();
    }
}
