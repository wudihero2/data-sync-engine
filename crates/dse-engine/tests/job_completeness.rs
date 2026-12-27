//! Job loops never commit partial work (design gap review GA-C1, GA-C2, GA-L6):
//! - BatchIncr: the watermark never passes a window that was not read (saturated, failed or
//!   skipped splits fail the round and keep the watermark before the first unread window);
//! - Full / DataInit (BatchIncr target): the shadow is swapped in only if every split
//!   completed; otherwise the job fails and live is untouched;
//! - waits under saturation and retries of failed splits are bounded.
//!
//! Every test runs in milliseconds (in-memory fakes, 1 ms backoff).

use dse_coord_local::Local;
use dse_core::traits::{ConcurrencyLimiter, StateStore, WorkQueue};
use dse_engine::testkit::{lot_raw_batch, lot_raw_v, lot_schema};
use dse_engine::{
    BatchIncrConfig, BatchIncrJob, DataInitIncrJob, FakeDoris, FakeOracle, FullJob, FullJobConfig,
    ManualClock, MemoryNotifier, RawTarget, RawWriter, ReaderConcurrency, ReaderRuntime,
    ShadowExpectation, ShutdownSignal, SplitReadFault, SplitRetryPolicy, SwapTarget,
    TableCheckpointState, WriteGate, verify_shadow_count,
};
use std::sync::Arc;
use std::time::Duration;

const POLICY: SplitRetryPolicy = SplitRetryPolicy {
    split_attempts: 3,
    initial_backoff: Duration::from_millis(1),
    max_backoff: Duration::from_millis(2),
    max_waits: 5,
};

async fn with_timeout<F: std::future::Future<Output = ()>>(fut: F) {
    tokio::time::timeout(Duration::from_secs(20), fut)
        .await
        .expect("test timed out");
}

struct H {
    clock: Arc<ManualClock>,
    coord: Arc<Local>,
    oracle: Arc<FakeOracle>,
    doris: Arc<FakeDoris>,
    gate: WriteGate,
    shutdown: ShutdownSignal,
}

impl H {
    fn new() -> Self {
        let clock = Arc::new(ManualClock::new(1_700_000_000_000));
        let coord = Arc::new(Local::new(Arc::clone(&clock) as _));
        let gate = WriteGate::new(
            Arc::clone(&coord) as _,
            Arc::clone(&coord) as _,
            Arc::new(MemoryNotifier::new()) as _,
            Arc::clone(&clock) as _,
            4,
            Duration::from_secs(30),
        );
        Self {
            oracle: FakeOracle::new("MFGA", Arc::clone(&clock) as _),
            doris: FakeDoris::new(),
            clock,
            coord,
            gate,
            shutdown: ShutdownSignal::new(),
        }
    }

    /// A fresh private queue and reader per run, as `PipelineContext::private_reader` does.
    fn private_reader(&self) -> (Arc<Local>, ReaderRuntime) {
        let q = Arc::new(Local::new(Arc::clone(&self.clock) as _));
        let rd = ReaderRuntime::new(
            "worker",
            Arc::clone(&q) as _,
            Arc::clone(&self.coord) as _,
            ReaderConcurrency::for_endpoints("MFGA", 4, "DORIS_MAIN", 4, Duration::from_secs(30)),
            Duration::from_secs(10),
            self.shutdown.clone(),
        )
        .with_retry_policy(POLICY);
        (q, rd)
    }

    /// Take every `oracle:MFGA` slot, as DQ / Reconcile / backlog readers can.
    async fn saturate_oracle(&self) -> Vec<dse_core::traits::Lease> {
        let mut held = Vec::new();
        for i in 0..4 {
            held.push(
                ConcurrencyLimiter::acquire(
                    &*self.coord,
                    "oracle:MFGA",
                    &format!("other-{i}"),
                    4,
                    Duration::from_secs(600),
                )
                .await
                .unwrap()
                .unwrap(),
            );
        }
        held
    }

    async fn release(&self, held: Vec<dse_core::traits::Lease>) {
        for l in held {
            ConcurrencyLimiter::release(&*self.coord, &l).await.unwrap();
        }
    }

    async fn watermark(&self, table: &str) -> Option<i64> {
        let cp = StateStore::load(&*self.coord, table).await.unwrap()?;
        TableCheckpointState::from_json(&cp.state)
            .unwrap()
            .incr_watermark_ms
    }

    async fn incr_round(
        &self,
        cfg: &BatchIncrConfig,
        job_id: u64,
    ) -> dse_core::Result<dse_engine::BatchIncrResult> {
        let mut c = cfg.clone();
        c.job_id = job_id;
        let (q, rd) = self.private_reader();
        BatchIncrJob::run_round(
            &c,
            Arc::clone(&self.coord) as _,
            Arc::clone(&self.oracle) as _,
            Arc::clone(&self.doris) as _,
            Arc::clone(&self.coord) as _,
            q as _,
            &rd,
            &self.gate,
            RawTarget::Live,
            None,
        )
        .await
    }

    async fn seed_live(&self, table: &str) {
        self.doris
            .write_raw(
                &lot_raw_batch(
                    &lot_schema(table),
                    RawTarget::Live,
                    "seed",
                    &[("PRE_EXISTING", -1, 0, 0)],
                    1,
                    0,
                    "MFGA",
                )
                .unwrap(),
            )
            .await
            .unwrap();
    }
}

fn incr_cfg(table: &str) -> BatchIncrConfig {
    BatchIncrConfig {
        table: table.into(),
        schema: lot_schema(table),
        worker_id: "incr-1".into(),
        job_id: 1,
        epoch: 0,
        lease_ttl: Duration::from_secs(30),
        overlap: Duration::from_secs(60),
        numeric_overlap: 0,
        safety_buffer: Duration::from_secs(5),
        max_split_window: Duration::from_secs(30),
        max_splits: 16,
        watermark_indexed: true,
        flush_rows: 10_000,
        flush_bytes: 64 << 20,
    }
}

fn full_cfg(table: &str, job_id: u64) -> FullJobConfig {
    FullJobConfig {
        table: table.into(),
        schema: lot_schema(table),
        worker_id: "full-1".into(),
        job_id,
        epoch: 0,
        target_splits: 4,
        drain_timeout: Duration::from_secs(5),
        backup_retention: Duration::from_secs(3600),
        readers: 4,
        snapshot_gss: true,
        fetch_rows: 1,
        load_rows: 50,
        resume: None,
    }
}

/// Split id of the `i`-th planned snapshot split (`FakeOracle::plan_snapshot_splits`).
fn snapshot_split_id(job_id: u64, i: u64) -> u64 {
    (job_id << 20) + 1000 + i
}

/// Split id of the `i`-th BatchIncr window split.
fn incr_split_id(job_id: u64, i: u64) -> u64 {
    (job_id << 20) + 1 + i
}

/// GA-C1 (review appendix A, now permanent): every `oracle:MFGA` slot is taken during round 2.
/// The round fails without moving the watermark, so round 3 reads `O1` into raw.
#[tokio::test]
async fn batch_incr_saturated_round_keeps_watermark_and_o1_reaches_raw() {
    with_timeout(async {
        let h = H::new();
        let cfg = incr_cfg("orders_incr");
        h.oracle.insert("orders_incr", "O0", 5).unwrap();
        h.clock.advance(Duration::from_secs(10));
        assert_eq!(h.incr_round(&cfg, 1).await.unwrap().rows_written, 1);
        let w1 = h.watermark("orders_incr").await.unwrap();

        h.oracle.insert("orders_incr", "O1", 10).unwrap();
        h.clock.advance(Duration::from_secs(600));
        let held = h.saturate_oracle().await;
        let err = h.incr_round(&cfg, 2).await.unwrap_err();
        assert!(err.to_string().contains("no reader slot"), "{err}");
        assert_eq!(h.watermark("orders_incr").await, Some(w1));
        h.release(held).await;

        h.clock.advance(Duration::from_secs(10));
        let r3 = h.incr_round(&cfg, 3).await.unwrap();
        assert!(r3.rows_written >= 1);
        assert!(lot_raw_v(&h.doris, "orders_incr").contains_key("O1"));
        assert_eq!(h.watermark("orders_incr").await, Some(r3.to_ms));
    })
    .await;
}

/// GA-C1 with a failing split: windows 0..3 of round 2; window 1 always fails (retryable).
/// The round fails after `split_attempts`, the watermark stops at the end of window 0 (the
/// completed prefix), and the next round reads the row in window 1.
#[tokio::test]
async fn batch_incr_failed_split_stops_watermark_at_completed_prefix() {
    with_timeout(async {
        let h = H::new();
        let cfg = incr_cfg("t_fail");
        h.oracle.insert("t_fail", "A0", 1).unwrap();
        h.clock.advance(Duration::from_secs(10));
        h.incr_round(&cfg, 1).await.unwrap();
        let w1 = h.watermark("t_fail").await.unwrap();

        // Round 2 reads (w1 - 60 s, w1 + 140 s] in 30 s windows: 0 ends at w1 - 30 s,
        // 1 at w1, 2 at w1 + 30 s, 3 = (w1 + 30 s, w1 + 60 s] holds B1 (at w1 + 45 s).
        h.clock.advance(Duration::from_secs(40));
        h.oracle.insert("t_fail", "B1", 2).unwrap();
        h.clock.advance(Duration::from_secs(100));
        h.oracle.fail_split_reads(
            incr_split_id(2, 3),
            Some(SplitReadFault {
                times: u32::MAX,
                invalid_input: false,
            }),
        );
        let err = h.incr_round(&cfg, 2).await.unwrap_err();
        assert!(err.to_string().contains("failed 3 times"), "{err}");
        assert!(!lot_raw_v(&h.doris, "t_fail").contains_key("B1"));
        // Windows 0..=2 completed: the watermark moves to their end, not past window 3.
        let w2 = h.watermark("t_fail").await.unwrap();
        assert_eq!(w2, w1 + 30_000);

        // Non-retryable failure of window 0: no window completed before it, watermark stays.
        h.oracle.fail_split_reads(incr_split_id(2, 3), None);
        h.oracle.fail_split_reads(
            incr_split_id(3, 0),
            Some(SplitReadFault {
                times: u32::MAX,
                invalid_input: true,
            }),
        );
        let err = h.incr_round(&cfg, 3).await.unwrap_err();
        assert!(err.to_string().contains("non-retryable"), "{err}");
        assert_eq!(h.watermark("t_fail").await, Some(w2));

        // Fault cleared: B1 is read and the watermark reaches the round's end.
        h.oracle.fail_split_reads(incr_split_id(3, 0), None);
        let r = h.incr_round(&cfg, 4).await.unwrap();
        assert!(lot_raw_v(&h.doris, "t_fail").contains_key("B1"));
        assert_eq!(h.watermark("t_fail").await, Some(r.to_ms));
    })
    .await;
}

/// A transient split failure is retried within the round (attempt 2 succeeds).
#[tokio::test]
async fn batch_incr_transient_split_failure_is_retried_in_round() {
    with_timeout(async {
        let h = H::new();
        let cfg = incr_cfg("t_retry");
        h.oracle.insert("t_retry", "R0", 1).unwrap();
        h.clock.advance(Duration::from_secs(10));
        h.oracle.fail_split_reads(
            incr_split_id(1, 0),
            Some(SplitReadFault {
                times: 2,
                invalid_input: false,
            }),
        );
        let r = h.incr_round(&cfg, 1).await.unwrap();
        assert_eq!(r.rows_written, 1);
        assert_eq!(h.watermark("t_retry").await, Some(r.to_ms));
    })
    .await;
}

/// GA-C2: one split of a Full job fails with `InvalidInput` (non-retryable). The job fails,
/// the shadow is not swapped and live keeps its rows.
#[tokio::test]
async fn full_with_invalid_input_split_fails_without_swap() {
    with_timeout(async {
        let h = H::new();
        for i in 0..20 {
            h.oracle.insert("full_bad", format!("K{i:02}"), i).unwrap();
        }
        h.seed_live("full_bad").await;
        let cfg = full_cfg("full_bad", 7);
        h.oracle.fail_split_reads(
            snapshot_split_id(7, 2),
            Some(SplitReadFault {
                times: u32::MAX,
                invalid_input: true,
            }),
        );
        let (q, rd) = h.private_reader();
        let err = FullJob::run_to_completion(
            &cfg,
            Arc::clone(&h.oracle) as _,
            Arc::clone(&h.doris) as _,
            Arc::clone(&h.doris) as _,
            q as _,
            &rd,
            &h.gate,
            h.clock.as_ref(),
        )
        .await
        .unwrap_err();
        assert!(err.to_string().contains("non-retryable"), "{err}");
        let live = lot_raw_v(&h.doris, "full_bad");
        assert_eq!(live.len(), 1, "live changed: {:?}", live.keys());
        assert!(live.contains_key("PRE_EXISTING"));
        assert_eq!(
            h.doris
                .count_rows("full_bad", RawTarget::Live)
                .await
                .unwrap(),
            1
        );
    })
    .await;
}

/// GA-L6: a split that keeps failing (retryable) is read exactly `split_attempts` times, then
/// the Full job fails without a swap.
#[tokio::test]
async fn full_retryable_split_failure_is_capped() {
    with_timeout(async {
        let h = H::new();
        for i in 0..8 {
            h.oracle.insert("full_cap", format!("K{i:02}"), i).unwrap();
        }
        h.seed_live("full_cap").await;
        let cfg = full_cfg("full_cap", 8);
        h.oracle.fail_split_reads(
            snapshot_split_id(8, 0),
            Some(SplitReadFault {
                times: 1000,
                invalid_input: false,
            }),
        );
        let (q, rd) = h.private_reader();
        let err = FullJob::run_to_completion(
            &cfg,
            Arc::clone(&h.oracle) as _,
            Arc::clone(&h.doris) as _,
            Arc::clone(&h.doris) as _,
            q as _,
            &rd,
            &h.gate,
            h.clock.as_ref(),
        )
        .await
        .unwrap_err();
        assert!(err.to_string().contains("failed 3 times"), "{err}");
        assert!(lot_raw_v(&h.doris, "full_cap").contains_key("PRE_EXISTING"));
        assert_eq!(lot_raw_v(&h.doris, "full_cap").len(), 1);
    })
    .await;
}

/// GA-L6: with every Oracle slot taken, a drain polls exactly `max_waits + 1` times, waits
/// with backoff between polls, and then gives up; a Full job fails without a swap.
#[tokio::test]
async fn saturated_polls_are_bounded_and_back_off() {
    with_timeout(async {
        let h = H::new();
        for i in 0..4 {
            h.oracle.insert("full_sat", format!("K{i:02}"), i).unwrap();
        }
        h.seed_live("full_sat").await;
        let held = h.saturate_oracle().await;

        let (q, rd) = h.private_reader();
        q.enqueue(dse_core::Split {
            id: 1,
            job_id: 1,
            table: "full_sat".into(),
            partition: None,
            payload: dse_core::SplitPayload::Null { column: "k".into() },
            estimated_rows: None,
        })
        .await
        .unwrap();
        let started = std::time::Instant::now();
        let drain = rd
            .drain_splits("probe", &[1], || |_split| async { Ok(0u64) })
            .await;
        let elapsed = started.elapsed();
        assert!(drain.failure.is_some());
        assert!(drain.completed.is_empty());
        assert_eq!(drain.polls, u64::from(POLICY.max_waits) + 1);
        // waits: 1 ms, then 2 ms (capped) for the rest
        let min_wait =
            POLICY.initial_backoff + POLICY.max_backoff * (POLICY.max_waits.saturating_sub(1));
        assert!(
            elapsed >= min_wait,
            "no backoff: {elapsed:?} < {min_wait:?}"
        );

        let (q, rd) = h.private_reader();
        let err = FullJob::run_to_completion(
            &full_cfg("full_sat", 9),
            Arc::clone(&h.oracle) as _,
            Arc::clone(&h.doris) as _,
            Arc::clone(&h.doris) as _,
            q as _,
            &rd,
            &h.gate,
            h.clock.as_ref(),
        )
        .await
        .unwrap_err();
        assert!(err.to_string().contains("no reader slot"), "{err}");
        assert_eq!(lot_raw_v(&h.doris, "full_sat").len(), 1);
        h.release(held).await;
    })
    .await;
}

/// GA-C2 for DataInit of a BatchIncr table: a non-retryable snapshot split fails the job
/// before the catch-up and swap (it used to spin forever); live and the watermark are kept.
#[tokio::test]
async fn datainit_incr_with_failed_split_fails_without_swap() {
    with_timeout(async {
        let h = H::new();
        for i in 0..10 {
            h.oracle.insert("di_bad", format!("K{i:02}"), i).unwrap();
        }
        h.seed_live("di_bad").await;
        h.clock.advance(Duration::from_secs(10));
        let mut icfg = incr_cfg("di_bad");
        icfg.job_id = 31;
        let fcfg = full_cfg("di_bad", 31);
        h.oracle.fail_split_reads(
            snapshot_split_id(31, 1),
            Some(SplitReadFault {
                times: u32::MAX,
                invalid_input: true,
            }),
        );
        let (q, rd) = h.private_reader();
        let err = DataInitIncrJob::run(
            &icfg,
            &fcfg,
            Arc::clone(&h.coord) as _,
            Arc::clone(&h.oracle) as _,
            Arc::clone(&h.doris) as _,
            Arc::clone(&h.doris) as _,
            Arc::clone(&h.coord) as _,
            q as _,
            &rd,
            &h.gate,
            h.clock.as_ref(),
        )
        .await
        .unwrap_err();
        assert!(err.to_string().contains("non-retryable"), "{err}");
        assert_eq!(lot_raw_v(&h.doris, "di_bad").len(), 1);
        assert_eq!(h.watermark("di_bad").await, None);

        // Fault cleared: the retried job swaps in all rows.
        h.oracle.fail_split_reads(snapshot_split_id(31, 1), None);
        let (q, rd) = h.private_reader();
        let (receipt, _) = DataInitIncrJob::run(
            &icfg,
            &fcfg,
            Arc::clone(&h.coord) as _,
            Arc::clone(&h.oracle) as _,
            Arc::clone(&h.doris) as _,
            Arc::clone(&h.doris) as _,
            Arc::clone(&h.coord) as _,
            q as _,
            &rd,
            &h.gate,
            h.clock.as_ref(),
        )
        .await
        .unwrap();
        assert_eq!(receipt.live_rows_after_swap, 10);
    })
    .await;
}

/// Review rv-ops 3/5: the pre-swap count tolerates unique-key merges and retried loads (shadow
/// short by a few rows, or holding more than the writer reported) but not missing rows.
#[test]
fn shadow_count_check_tolerates_merges_and_retries_but_not_missing_rows() {
    let snap = |written| ShadowExpectation::Snapshot { written };
    assert!(verify_shadow_count("t", 10_000, snap(10_000)).is_ok());
    assert!(
        verify_shadow_count("t", 9_999, snap(10_000)).is_ok(),
        "one merged duplicate of 10,000"
    );
    assert!(
        verify_shadow_count("t", 9_998, snap(10_000)).is_err(),
        "slack is floor(0.01 %) = 1"
    );
    assert!(
        verify_shadow_count("t", 10_001, snap(9_999)).is_ok(),
        "retried load kept all rows"
    );
    assert!(verify_shadow_count("t", 5, snap(5)).is_ok());
    assert!(verify_shadow_count("t", 0, snap(0)).is_ok());
    // Review rv-ops2: no fixed floor, a small table may not lose rows.
    assert!(
        verify_shadow_count("t", 19, snap(20)).is_err(),
        "20 rows missing 1"
    );
    assert!(verify_shadow_count("t", 1, snap(17)).is_err());
    assert!(verify_shadow_count("t", 0, snap(16)).is_err());
    assert!(verify_shadow_count("t", 20, snap(30)).is_err());
    assert_eq!(dse_engine::snapshot_dup_slack(9_999), 0);
    assert_eq!(dse_engine::snapshot_dup_slack(10_000), 1);
    // 0.01 % of a large snapshot may merge; 1 % missing may not.
    assert!(verify_shadow_count("t", 9_999_000, snap(10_000_000)).is_ok());
    assert!(verify_shadow_count("t", 9_900_000, snap(10_000_000)).is_err());
    assert!(verify_shadow_count("t", 0, snap(100)).is_err());
    assert!(verify_shadow_count("t", 99, ShadowExpectation::AtLeast(100)).is_err());
}

/// Review rv-ops 5: a snapshot that read nothing (wrong source, empty read) is not swapped
/// over a populated live table.
#[tokio::test]
async fn full_with_an_empty_snapshot_does_not_replace_a_populated_live_table() {
    with_timeout(async {
        let h = H::new();
        h.seed_live("full_empty").await;
        let (q, rd) = h.private_reader();
        let err = FullJob::run_to_completion(
            &full_cfg("full_empty", 41),
            Arc::clone(&h.oracle) as _,
            Arc::clone(&h.doris) as _,
            Arc::clone(&h.doris) as _,
            q as _,
            &rd,
            &h.gate,
            h.clock.as_ref(),
        )
        .await
        .unwrap_err();
        assert!(err.to_string().contains("shadow is empty"), "{err}");
        assert!(lot_raw_v(&h.doris, "full_empty").contains_key("PRE_EXISTING"));
    })
    .await;
}

/// Swap target whose shadow count drops after the first read, as it does when the catch-up
/// round soft-deletes snapshot rows.
struct ShrinkingShadow {
    inner: Arc<FakeDoris>,
    shadow_reads: std::sync::atomic::AtomicU32,
}

#[async_trait::async_trait]
impl SwapTarget for ShrinkingShadow {
    async fn prepare_shadow(&self, t: &str) -> dse_core::Result<()> {
        self.inner.prepare_shadow(t).await
    }
    async fn count_rows(&self, t: &str, target: RawTarget) -> dse_core::Result<u64> {
        let n = self.inner.count_rows(t, target).await?;
        if target == RawTarget::Shadow
            && self
                .shadow_reads
                .fetch_add(1, std::sync::atomic::Ordering::SeqCst)
                >= 1
        {
            return Ok(n / 2);
        }
        Ok(n)
    }
    async fn swap_shadow(&self, t: &str) -> dse_core::Result<dse_engine::SwapReceipt> {
        self.inner.swap_shadow(t).await
    }
    async fn swap_shadow_at(&self, t: &str, at: u64) -> dse_core::Result<dse_engine::SwapReceipt> {
        self.inner.swap_shadow_at(t, at).await
    }
    async fn shadow_marker(&self, t: &str) -> dse_core::Result<Option<dse_engine::ShadowMarker>> {
        self.inner.shadow_marker(t).await
    }
    async fn drop_shadow(&self, t: &str) -> dse_core::Result<()> {
        self.inner.drop_shadow(t).await
    }
}

/// Review rv-ops 4: after the catch-up round the shadow count is no longer compared with the
/// snapshot rows (the check ran before the catch-up); a later shrink must not refuse the swap.
#[tokio::test]
async fn datainit_incr_finalize_does_not_recheck_the_snapshot_count_after_catch_up() {
    with_timeout(async {
        let h = H::new();
        for i in 0..10 {
            h.oracle.insert("di_shrink", format!("K{i:02}"), i).unwrap();
        }
        h.seed_live("di_shrink").await;
        h.clock.advance(Duration::from_secs(10));
        let swap = Arc::new(ShrinkingShadow {
            inner: Arc::clone(&h.doris),
            shadow_reads: Default::default(),
        });
        let (q, rd) = h.private_reader();
        let (receipt, _) = DataInitIncrJob::run(
            &incr_cfg("di_shrink"),
            &full_cfg("di_shrink", 51),
            Arc::clone(&h.coord) as _,
            Arc::clone(&h.oracle) as _,
            Arc::clone(&h.doris) as _,
            swap as _,
            Arc::clone(&h.coord) as _,
            q as _,
            &rd,
            &h.gate,
            h.clock.as_ref(),
        )
        .await
        .unwrap();
        assert_eq!(receipt.live_rows_after_swap, 10);
    })
    .await;
}

struct ExpireOnGrant {
    coord: Arc<Local>,
    clock: Arc<ManualClock>,
}

#[async_trait::async_trait]
impl ConcurrencyLimiter for ExpireOnGrant {
    async fn acquire(
        &self,
        scope: &str,
        owner: &str,
        max: usize,
        ttl: Duration,
    ) -> dse_core::Result<Option<dse_core::traits::Lease>> {
        let lease = self.coord.acquire(scope, owner, max, ttl).await?;
        self.clock.advance(ttl);
        Ok(lease)
    }

    async fn renew(&self, lease: &dse_core::traits::Lease, ttl: Duration) -> dse_core::Result<()> {
        ConcurrencyLimiter::renew(self.coord.as_ref(), lease, ttl).await
    }

    async fn release(&self, lease: &dse_core::traits::Lease) -> dse_core::Result<()> {
        self.coord.release(lease).await
    }
}

#[tokio::test]
async fn full_refuses_swap_after_exclusive_grant_expires() {
    let h = H::new();
    let table = "full_expired";
    h.seed_live(table).await;
    h.doris.prepare_shadow(table).await.unwrap();
    let mut cfg = full_cfg(table, 123);
    cfg.drain_timeout = Duration::ZERO;
    let gate = WriteGate::new(
        Arc::new(ExpireOnGrant {
            coord: Arc::clone(&h.coord),
            clock: Arc::clone(&h.clock),
        }),
        Arc::clone(&h.coord) as _,
        Arc::new(MemoryNotifier::new()),
        Arc::clone(&h.clock) as _,
        1,
        Duration::from_secs(1),
    );

    let result = FullJob::finalize(&cfg, 0, h.doris.as_ref(), &gate, h.clock.as_ref()).await;
    assert!(
        matches!(result, Err(dse_core::Error::StaleToken)),
        "{result:?}"
    );
    assert_eq!(h.doris.swaps_committed(), 0);
}

struct ContendedSwap {
    doris: Arc<FakeDoris>,
    coord: Arc<Local>,
    contender_acquired: std::sync::atomic::AtomicBool,
}

#[async_trait::async_trait]
impl SwapTarget for ContendedSwap {
    async fn prepare_shadow(&self, table: &str) -> dse_core::Result<()> {
        self.doris.prepare_shadow(table).await
    }

    async fn count_rows(&self, table: &str, target: RawTarget) -> dse_core::Result<u64> {
        self.doris.count_rows(table, target).await
    }

    async fn swap_shadow(&self, table: &str) -> dse_core::Result<dse_engine::SwapReceipt> {
        let receipt = self.doris.swap_shadow(table).await?;
        let contender = dse_engine::runtime::EnumeratorLease::acquire(
            Arc::clone(&self.coord) as _,
            table,
            "live-round",
            Duration::from_secs(30),
        )
        .await?;
        self.contender_acquired
            .store(contender.is_some(), std::sync::atomic::Ordering::SeqCst);
        Ok(receipt)
    }

    async fn swap_shadow_at(
        &self,
        table: &str,
        swapped_at_ms: u64,
    ) -> dse_core::Result<dse_engine::SwapReceipt> {
        self.doris.swap_shadow_at(table, swapped_at_ms).await
    }

    async fn shadow_marker(
        &self,
        table: &str,
    ) -> dse_core::Result<Option<dse_engine::traits::ShadowMarker>> {
        self.doris.shadow_marker(table).await
    }

    async fn drop_shadow(&self, table: &str) -> dse_core::Result<()> {
        self.doris.drop_shadow(table).await
    }
}

#[tokio::test]
async fn datainit_incr_holds_enumerator_through_swap_and_watermark_reset() {
    let h = H::new();
    let table = "di_lease";
    h.seed_live(table).await;
    h.oracle.insert(table, "new", 99).unwrap();
    let captured_w = dse_engine::EngineSource::max_watermark(h.oracle.as_ref(), table)
        .await
        .unwrap()
        .unwrap();
    h.clock.advance(Duration::from_secs(10));
    let mut icfg = incr_cfg(table);
    icfg.job_id = 124;
    let fcfg = full_cfg(table, 124);
    let swapper = Arc::new(ContendedSwap {
        doris: Arc::clone(&h.doris),
        coord: Arc::clone(&h.coord),
        contender_acquired: Default::default(),
    });
    let (queue, reader) = h.private_reader();
    DataInitIncrJob::run(
        &icfg,
        &fcfg,
        Arc::clone(&h.coord) as _,
        Arc::clone(&h.oracle) as _,
        Arc::clone(&h.doris) as _,
        Arc::clone(&swapper) as _,
        Arc::clone(&h.coord) as _,
        queue as _,
        &reader,
        &h.gate,
        h.clock.as_ref(),
    )
    .await
    .unwrap();

    assert_eq!(
        h.watermark(table).await,
        Some(captured_w - icfg.overlap.as_millis() as i64)
    );
    assert!(
        !swapper
            .contender_acquired
            .load(std::sync::atomic::Ordering::SeqCst)
    );
}

#[tokio::test]
async fn datainit_incr_fails_closed_when_enumerator_lease_is_held() {
    let h = H::new();
    let table = "di_lease_busy";
    h.seed_live(table).await;
    h.oracle.insert(table, "new", 99).unwrap();
    let held = dse_engine::runtime::EnumeratorLease::acquire(
        Arc::clone(&h.coord) as _,
        table,
        "other-worker",
        Duration::from_secs(30),
    )
    .await
    .unwrap()
    .expect("other worker acquires lease");
    let mut icfg = incr_cfg(table);
    icfg.job_id = 125;
    let fcfg = full_cfg(table, 125);
    let (queue, reader) = h.private_reader();
    let res = DataInitIncrJob::run(
        &icfg,
        &fcfg,
        Arc::clone(&h.coord) as _,
        Arc::clone(&h.oracle) as _,
        Arc::clone(&h.doris) as _,
        Arc::clone(&h.doris) as _,
        Arc::clone(&h.coord) as _,
        queue as _,
        &reader,
        &h.gate,
        h.clock.as_ref(),
    )
    .await;

    assert!(matches!(res, Err(dse_core::Error::Busy)), "{res:?}");
    assert_eq!(h.doris.swaps_committed(), 0);
    assert_eq!(h.watermark(table).await, None);
    held.release().await.unwrap();
}
