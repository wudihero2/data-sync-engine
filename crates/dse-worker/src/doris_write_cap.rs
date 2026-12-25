//! Cluster-wide cap on concurrent Doris writes (architecture 10, review GA-L7).
//!
//! Every log Stream Load (`LogSink::write_log`), `log -> raw` apply
//! (`RawApplier::apply_log_to_raw`) and direct raw Stream Load (`RawWriter`) of every worker
//! holds one slot of the [`ConcurrencyLimiter`] scope [`DORIS_WRITE_SCOPE`]
//! (default [`DEFAULT_DORIS_WRITE_CONCURRENCY`], `docs/load-safety.md`). A write that finds
//! every slot taken waits (50 ms -> 500 ms backoff with jitter) instead of failing, so the
//! number of writes Doris sees at once no longer grows with the number of workers.
//!
//! Coordination load: taking a slot from the limiter for every write would cost two
//! coordination-store statements per log batch. A worker instead keeps a slot it just used
//! for up to [`SLOT_IDLE_HOLD`] and hands it to its next write, and gives every slot back after
//! [`SLOT_MAX_HOLD`] so other workers get their turn. The limiter sees about one
//! acquire/release per slot per [`SLOT_MAX_HOLD`] under load (plus the `ttl / 3` renewals),
//! independent of the number of tables.

use crate::pipeline_executor::{ClusterSlotConfig, ClusterSlotGuard};
use async_trait::async_trait;
use dse_core::Result;
use dse_engine::traits::{
    ApplyReceipt, ApplyRequest, LogBatch, LogSink, LogWriteReceipt, RawApplier, RawWriteBatch,
    RawWriter,
};
use dse_engine::write_gate::WriteGuard;
use std::sync::{Arc, Mutex, Weak};
use std::time::Duration;
use tokio::time::Instant;

/// Limiter scope shared by every Doris data write in the cluster.
pub const DORIS_WRITE_SCOPE: &str = "doris:write";
/// Default concurrent Doris writes cluster-wide. Half of one worker's Stream Load transaction
/// budget (`L_sink = 32`), so a few busy workers cannot pile up versions faster than a BE
/// compacts them (`-235`).
pub const DEFAULT_DORIS_WRITE_CONCURRENCY: usize = 16;
/// How long a worker keeps an idle slot for its next write.
pub const SLOT_IDLE_HOLD: Duration = Duration::from_secs(1);
/// Longest a worker reuses one slot before giving it back to the limiter.
pub const SLOT_MAX_HOLD: Duration = Duration::from_secs(5);

struct IdleSlot {
    guard: ClusterSlotGuard,
    acquired: Instant,
    idle_since: Instant,
}

/// One worker's view of the `doris:write` scope.
pub struct DorisWriteSlots {
    cfg: ClusterSlotConfig,
    limit: usize,
    idle_hold: Duration,
    max_hold: Duration,
    idle: Mutex<Vec<IdleSlot>>,
}

impl DorisWriteSlots {
    /// Slots of `cfg.limiter` scope [`DORIS_WRITE_SCOPE`], `limit` cluster-wide. Starts a
    /// background task that returns idle slots; it ends when the last handle is dropped.
    pub fn new(cfg: ClusterSlotConfig, limit: usize) -> Arc<Self> {
        Self::with_holds(cfg, limit, SLOT_IDLE_HOLD, SLOT_MAX_HOLD)
    }

    /// [`Self::new`] with explicit idle / maximum hold times (tests use short ones).
    pub fn with_holds(
        cfg: ClusterSlotConfig,
        limit: usize,
        idle_hold: Duration,
        max_hold: Duration,
    ) -> Arc<Self> {
        let slots = Arc::new(Self {
            cfg,
            limit: limit.max(1),
            idle_hold,
            max_hold,
            idle: Mutex::new(Vec::new()),
        });
        let weak: Weak<Self> = Arc::downgrade(&slots);
        let reap_every = (idle_hold / 2).max(Duration::from_millis(10));
        tokio::spawn(async move {
            loop {
                tokio::time::sleep(reap_every).await;
                let Some(slots) = weak.upgrade() else { break };
                slots.reap();
            }
        });
        slots
    }

    pub fn limit(&self) -> usize {
        self.limit
    }

    /// Slots held idle by this worker (diagnostics, tests).
    pub fn idle_count(&self) -> usize {
        self.idle.lock().map(|g| g.len()).unwrap_or(0)
    }

    fn reusable(&self, acquired: Instant, guard: &ClusterSlotGuard) -> bool {
        acquired.elapsed() < self.max_hold && guard.is_renewing()
    }

    /// Give back idle slots held longer than [`SLOT_IDLE_HOLD`] (dropping a guard releases its
    /// lease in the background).
    fn reap(&self) {
        let expired: Vec<IdleSlot> = match self.idle.lock() {
            Ok(mut idle) => {
                let (keep, expired) = std::mem::take(&mut *idle).into_iter().partition(|s| {
                    s.idle_since.elapsed() < self.idle_hold && self.reusable(s.acquired, &s.guard)
                });
                *idle = keep;
                expired
            }
            Err(_) => Vec::new(),
        };
        drop(expired);
    }

    /// Wait for a slot (reusing one this worker holds idle when it can).
    pub async fn acquire(self: &Arc<Self>) -> Result<DorisWriteSlot> {
        loop {
            let popped = self.idle.lock().ok().and_then(|mut g| g.pop());
            match popped {
                Some(s) if self.reusable(s.acquired, &s.guard) => {
                    return Ok(DorisWriteSlot {
                        slots: Arc::clone(self),
                        held: Some((s.guard, s.acquired)),
                    });
                }
                Some(stale) => drop(stale),
                None => break,
            }
        }
        let guard = ClusterSlotGuard::acquire(&self.cfg, DORIS_WRITE_SCOPE, self.limit).await?;
        Ok(DorisWriteSlot {
            slots: Arc::clone(self),
            held: Some((guard, Instant::now())),
        })
    }
}

/// A held `doris:write` slot; dropping it keeps it idle for reuse or gives it back.
pub struct DorisWriteSlot {
    slots: Arc<DorisWriteSlots>,
    held: Option<(ClusterSlotGuard, Instant)>,
}

impl Drop for DorisWriteSlot {
    fn drop(&mut self) {
        let Some((guard, acquired)) = self.held.take() else {
            return;
        };
        if self.slots.reusable(acquired, &guard)
            && let Ok(mut idle) = self.slots.idle.lock()
        {
            idle.push(IdleSlot {
                guard,
                acquired,
                idle_since: Instant::now(),
            });
        }
        // Otherwise `guard` drops here and releases its lease.
    }
}

/// [`LogSink`] whose log loads hold a `doris:write` slot.
pub struct CappedLogSink {
    inner: Arc<dyn LogSink>,
    slots: Arc<DorisWriteSlots>,
}

impl CappedLogSink {
    pub fn new(inner: Arc<dyn LogSink>, slots: Arc<DorisWriteSlots>) -> Self {
        Self { inner, slots }
    }
}

#[async_trait]
impl LogSink for CappedLogSink {
    fn flush_interval_hint(&self) -> Duration {
        self.inner.flush_interval_hint()
    }
    async fn write_log(&self, batch: &LogBatch) -> Result<LogWriteReceipt> {
        let _slot = self.slots.acquire().await?;
        self.inner.write_log(batch).await
    }
    async fn max_batch_id(&self, table: &str) -> Result<u64> {
        self.inner.max_batch_id(table).await
    }
    async fn max_serial_for_epoch(&self, table: &str, epoch: u32) -> Result<u64> {
        self.inner.max_serial_for_epoch(table, epoch).await
    }
    async fn batch_ids_since(&self, table: &str, since_ms: i64) -> Result<Vec<u64>> {
        self.inner.batch_ids_since(table, since_ms).await
    }
    async fn log_rowids_in_range(
        &self,
        table: &str,
        epoch: u32,
        lo_created_at_exclusive_micros: i64,
        hi_inclusive_micros: i64,
        limit: usize,
    ) -> Result<Vec<String>> {
        self.inner
            .log_rowids_in_range(
                table,
                epoch,
                lo_created_at_exclusive_micros,
                hi_inclusive_micros,
                limit,
            )
            .await
    }
}

/// [`RawApplier`] whose applies hold a `doris:write` slot.
pub struct CappedRawApplier {
    inner: Arc<dyn RawApplier>,
    slots: Arc<DorisWriteSlots>,
}

impl CappedRawApplier {
    pub fn new(inner: Arc<dyn RawApplier>, slots: Arc<DorisWriteSlots>) -> Self {
        Self { inner, slots }
    }
}

#[async_trait]
impl RawApplier for CappedRawApplier {
    async fn apply_log_to_raw(&self, req: &ApplyRequest) -> Result<ApplyReceipt> {
        let _slot = self.slots.acquire().await?;
        self.inner.apply_log_to_raw(req).await
    }
    /// A read: no write slot.
    async fn count_log_rows(&self, req: &ApplyRequest) -> Result<Option<u64>> {
        self.inner.count_log_rows(req).await
    }
}

/// [`RawWriter`] whose raw loads hold a `doris:write` slot.
pub struct CappedRawWriter {
    inner: Arc<dyn RawWriter>,
    slots: Arc<DorisWriteSlots>,
}

impl CappedRawWriter {
    pub fn new(inner: Arc<dyn RawWriter>, slots: Arc<DorisWriteSlots>) -> Self {
        Self { inner, slots }
    }
}

#[async_trait]
impl RawWriter for CappedRawWriter {
    async fn write_raw_guarded(&self, batch: &RawWriteBatch, guard: &WriteGuard) -> Result<u64> {
        let _slot = self.slots.acquire().await?;
        self.inner.write_raw_guarded(batch, guard).await
    }
    async fn write_raw(&self, batch: &RawWriteBatch) -> Result<u64> {
        let _slot = self.slots.acquire().await?;
        self.inner.write_raw(batch).await
    }
}

/// Wrap the log, apply and raw-write sinks of `sinks` with the cluster write cap.
pub fn cap_doris_writes(
    sinks: dse_pipeline::Sinks,
    slots: &Arc<DorisWriteSlots>,
) -> dse_pipeline::Sinks {
    dse_pipeline::Sinks {
        log: Arc::new(CappedLogSink::new(sinks.log, Arc::clone(slots))),
        applier: Arc::new(CappedRawApplier::new(sinks.applier, Arc::clone(slots))),
        writer: Arc::new(CappedRawWriter::new(sinks.writer, Arc::clone(slots))),
        swap: sinks.swap,
        admin: sinks.admin,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use dse_coord_local::Local;
    use dse_core::traits::ConcurrencyLimiter;
    use dse_engine::traits::LogWriteReceipt;
    use std::sync::atomic::{AtomicUsize, Ordering};

    /// Log sink shared by every fake worker: counts writes in flight cluster-wide.
    #[derive(Default)]
    struct CountingDoris {
        in_flight: AtomicUsize,
        peak: AtomicUsize,
        done: AtomicUsize,
    }

    #[async_trait]
    impl LogSink for CountingDoris {
        async fn write_log(&self, batch: &LogBatch) -> Result<LogWriteReceipt> {
            let now = self.in_flight.fetch_add(1, Ordering::SeqCst) + 1;
            self.peak.fetch_max(now, Ordering::SeqCst);
            tokio::time::sleep(Duration::from_millis(5)).await;
            self.in_flight.fetch_sub(1, Ordering::SeqCst);
            self.done.fetch_add(1, Ordering::SeqCst);
            Ok(LogWriteReceipt {
                batch_id: batch.batch_id,
                rows_written: 0,
            })
        }
        async fn max_batch_id(&self, _: &str) -> Result<u64> {
            Ok(0)
        }
        async fn max_serial_for_epoch(&self, _: &str, _: u32) -> Result<u64> {
            Ok(0)
        }
        async fn batch_ids_since(&self, _: &str, _: i64) -> Result<Vec<u64>> {
            Ok(Vec::new())
        }
        async fn log_rowids_in_range(
            &self,
            _: &str,
            _: u32,
            _: i64,
            _: i64,
            _: usize,
        ) -> Result<Vec<String>> {
            Ok(Vec::new())
        }
    }

    fn empty_batch(batch_id: u64) -> LogBatch {
        let schema = dse_engine::testkit::lot_schema("lot");
        let data = dse_engine::testkit::rows_to_batch(&schema, &[]).unwrap();
        LogBatch {
            table: "lot".into(),
            schema,
            batch_id,
            label: format!("lot_{batch_id}"),
            bytes_len: 0,
            data,
        }
    }

    /// GA-L7: four workers with four writers each share one coordination store; at most
    /// `limit = 3` log loads run at once cluster-wide, every write eventually runs (waiting,
    /// not failing), and every slot is back in the limiter afterwards.
    #[tokio::test]
    async fn cluster_cap_bounds_concurrent_log_loads_across_workers() {
        const LIMIT: usize = 3;
        let local = Arc::new(Local::default());
        let doris = Arc::new(CountingDoris::default());
        let mut tasks = Vec::new();
        for w in 0..4 {
            let slots = DorisWriteSlots::with_holds(
                ClusterSlotConfig {
                    limiter: Arc::clone(&local) as _,
                    owner: format!("worker-{w}"),
                    ttl: Duration::from_secs(30),
                },
                LIMIT,
                Duration::from_millis(20),
                Duration::from_millis(100),
            );
            let sink: Arc<dyn LogSink> = Arc::new(CappedLogSink::new(
                Arc::clone(&doris) as _,
                Arc::clone(&slots),
            ));
            for t in 0..4u64 {
                let sink = Arc::clone(&sink);
                let slots = Arc::clone(&slots);
                tasks.push(tokio::spawn(async move {
                    for i in 0..3u64 {
                        sink.write_log(&empty_batch(w * 100 + t * 10 + i))
                            .await
                            .unwrap();
                    }
                    drop(slots);
                }));
            }
        }
        tokio::time::timeout(Duration::from_secs(20), async {
            for t in tasks {
                t.await.unwrap();
            }
        })
        .await
        .expect("writers wait for a slot and finish");
        assert_eq!(doris.done.load(Ordering::SeqCst), 4 * 4 * 3);
        let peak = doris.peak.load(Ordering::SeqCst);
        assert!(peak <= LIMIT, "peak {peak} > cluster cap {LIMIT}");
        assert!(peak >= 1);
        // Idle slots are reaped and released: the limiter hands out all `LIMIT` slots again.
        tokio::time::sleep(Duration::from_millis(150)).await;
        let mut leases = Vec::new();
        for _ in 0..LIMIT {
            let l = local
                .acquire(DORIS_WRITE_SCOPE, "probe", LIMIT, Duration::from_secs(5))
                .await
                .unwrap();
            leases.push(l.expect("slot released"));
        }
        assert!(
            local
                .acquire(DORIS_WRITE_SCOPE, "probe", LIMIT, Duration::from_secs(5))
                .await
                .unwrap()
                .is_none()
        );
    }

    /// GA-L7 during a rolling config change: worker A registered `doris:write` with 2 slots,
    /// worker B is configured with 5. B's writes do not fail; it adopts the stored count, so
    /// the cluster never runs more than 2 loads at once.
    #[tokio::test]
    async fn mismatched_worker_limits_use_the_stored_count_and_never_fail() {
        let local = Arc::new(Local::default());
        let doris = Arc::new(CountingDoris::default());
        let worker = |name: &str, limit: usize| {
            let slots = DorisWriteSlots::with_holds(
                ClusterSlotConfig {
                    limiter: Arc::clone(&local) as _,
                    owner: name.into(),
                    ttl: Duration::from_secs(30),
                },
                limit,
                Duration::from_millis(20),
                Duration::from_millis(100),
            );
            Arc::new(CappedLogSink::new(Arc::clone(&doris) as _, slots)) as Arc<dyn LogSink>
        };
        let a = worker("worker-a", 2);
        let b = worker("worker-b", 5);
        a.write_log(&empty_batch(1)).await.unwrap();
        let mut tasks = Vec::new();
        for (i, sink) in [a, b].into_iter().enumerate() {
            for t in 0..4u64 {
                let sink = Arc::clone(&sink);
                tasks.push(tokio::spawn(async move {
                    for k in 0..3u64 {
                        sink.write_log(&empty_batch(i as u64 * 100 + t * 10 + k))
                            .await
                            .expect("a limit mismatch never fails a write");
                    }
                }));
            }
        }
        tokio::time::timeout(Duration::from_secs(20), async {
            for t in tasks {
                t.await.unwrap();
            }
        })
        .await
        .unwrap();
        assert_eq!(doris.done.load(Ordering::SeqCst), 1 + 2 * 4 * 3);
        let peak = doris.peak.load(Ordering::SeqCst);
        assert!(peak <= 2, "peak {peak} above the stored count 2");
    }

    /// The default fits the per-worker Stream Load transaction budget.
    #[test]
    fn default_cap_is_within_one_worker_budget() {
        const { assert!(DEFAULT_DORIS_WRITE_CONCURRENCY >= 1 && DEFAULT_DORIS_WRITE_CONCURRENCY <= 32) };
    }
}
