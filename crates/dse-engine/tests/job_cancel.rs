//! Cooperative cancel of BatchIncr, Full and DataInit jobs (in-memory fakes, milliseconds).
//!
//! The worker runs each job in its [`CancelToken`] scope; these tests do the same. A cancel
//! is observed only at safe points: between splits and before the swap. A cancelled job ends
//! with `Error::Cancelled`, swaps nothing, leaves live untouched and advances the BatchIncr
//! watermark only over the completed prefix. A cancel that arrives during the swap waits for
//! the swap to finish and the job completes.

use async_trait::async_trait;
use dse_coord_local::Local;
use dse_core::traits::StateStore;
use dse_core::{CancelToken, Error, Result};
use dse_engine::testkit::{lot_raw_batch, lot_raw_v, lot_schema};
use dse_engine::{
    BatchIncrConfig, BatchIncrJob, DataInitIncrJob, FakeDoris, FakeOracle, FullJob, FullJobConfig,
    ManualClock, MemoryNotifier, RawTarget, RawWriteBatch, RawWriter, ReaderConcurrency,
    ReaderRuntime, ShadowMarker, ShutdownSignal, SplitRetryPolicy, SwapReceipt, SwapTarget,
    TableCheckpointState, WriteGate,
};
use std::sync::Arc;
use std::sync::atomic::{AtomicU32, Ordering};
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

/// Raw writer that cancels `token` right after its `after`-th write has completed (the write
/// itself is never interrupted).
struct CancelAfterWrites {
    inner: Arc<FakeDoris>,
    token: CancelToken,
    after: u32,
    writes: AtomicU32,
}

#[async_trait]
impl RawWriter for CancelAfterWrites {
    async fn write_raw(&self, batch: &RawWriteBatch) -> Result<u64> {
        let n = self.inner.write_raw(batch).await?;
        if self.writes.fetch_add(1, Ordering::SeqCst) + 1 == self.after {
            self.token.cancel("test cancel");
        }
        Ok(n)
    }
}

/// Swap target that receives the cancel while it is swapping.
struct CancelDuringSwap {
    inner: Arc<FakeDoris>,
    token: CancelToken,
}

#[async_trait]
impl SwapTarget for CancelDuringSwap {
    async fn prepare_shadow(&self, table: &str) -> Result<()> {
        self.inner.prepare_shadow(table).await
    }
    async fn count_rows(&self, table: &str, target: RawTarget) -> Result<u64> {
        self.inner.count_rows(table, target).await
    }
    async fn swap_shadow(&self, table: &str) -> Result<SwapReceipt> {
        self.token.cancel("cancel during swap");
        tokio::time::sleep(Duration::from_millis(20)).await;
        self.inner.swap_shadow(table).await
    }
    async fn swap_shadow_at(&self, table: &str, at: u64) -> Result<SwapReceipt> {
        self.token.cancel("cancel during swap");
        self.inner.swap_shadow_at(table, at).await
    }
    async fn shadow_marker(&self, table: &str) -> Result<Option<ShadowMarker>> {
        self.inner.shadow_marker(table).await
    }
    async fn drop_shadow(&self, table: &str) -> Result<()> {
        self.inner.drop_shadow(table).await
    }
}

struct H {
    clock: Arc<ManualClock>,
    coord: Arc<Local>,
    oracle: Arc<FakeOracle>,
    doris: Arc<FakeDoris>,
    gate: WriteGate,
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
        }
    }

    fn private_reader(&self) -> (Arc<Local>, ReaderRuntime) {
        let q = Arc::new(Local::new(Arc::clone(&self.clock) as _));
        let rd = ReaderRuntime::new(
            "worker",
            Arc::clone(&q) as _,
            Arc::clone(&self.coord) as _,
            ReaderConcurrency::for_endpoints("MFGA", 4, "DORIS_MAIN", 4, Duration::from_secs(30)),
            Duration::from_secs(10),
            ShutdownSignal::new(),
        )
        .with_retry_policy(POLICY);
        (q, rd)
    }

    fn cancel_after(&self, token: &CancelToken, after: u32) -> Arc<CancelAfterWrites> {
        Arc::new(CancelAfterWrites {
            inner: Arc::clone(&self.doris),
            token: token.clone(),
            after,
            writes: AtomicU32::new(0),
        })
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
        writer: Arc<dyn RawWriter>,
    ) -> Result<dse_engine::BatchIncrResult> {
        let mut c = cfg.clone();
        c.job_id = job_id;
        let (q, rd) = self.private_reader();
        BatchIncrJob::run_round(
            &c,
            Arc::clone(&self.coord) as _,
            Arc::clone(&self.oracle) as _,
            writer,
            Arc::clone(&self.coord) as _,
            q as _,
            &rd,
            &self.gate,
            RawTarget::Live,
            None,
        )
        .await
    }

    async fn full(
        &self,
        cfg: &FullJobConfig,
        writer: Arc<dyn RawWriter>,
        swap: Arc<dyn SwapTarget>,
    ) -> Result<dse_engine::FullJobResult> {
        let (q, rd) = self.private_reader();
        FullJob::run_to_completion(
            cfg,
            Arc::clone(&self.oracle) as _,
            writer,
            swap,
            q as _,
            &rd,
            &self.gate,
            self.clock.as_ref(),
        )
        .await
    }

    async fn seed(&self, table: &str, rows: i64) {
        for i in 0..rows {
            self.oracle.insert(table, format!("K{i:02}"), i).unwrap();
        }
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

    fn live_keys(&self, table: &str) -> Vec<String> {
        lot_raw_v(&self.doris, table).into_keys().collect()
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

fn full_cfg(table: &str, job_id: u64, splits: usize) -> FullJobConfig {
    FullJobConfig {
        table: table.into(),
        schema: lot_schema(table),
        worker_id: "full-1".into(),
        job_id,
        epoch: 0,
        target_splits: splits,
        drain_timeout: Duration::from_secs(5),
        backup_retention: Duration::from_secs(3600),
        // One reader, one statement per split (no GSS cuts): each piece is one split and the
        // cancel lands at a known piece.
        readers: 1,
        snapshot_gss: false,
        fetch_rows: 1,
        load_rows: 50,
        resume: None,
    }
}

fn assert_cancelled(err: &Error, at: &str) {
    assert!(matches!(err, Error::Cancelled(_)), "not cancelled: {err}");
    assert!(err.to_string().contains(at), "{err}");
}

/// BatchIncr: the cancel lands right after window 2 is written. The round stops before window 3,
/// the watermark moves to the end of window 2 (the completed prefix), and the next round
/// reads the row of window 3.
#[tokio::test]
async fn batch_incr_cancel_keeps_watermark_at_completed_prefix() {
    with_timeout(async {
        let h = H::new();
        let cfg = incr_cfg("t_incr");
        h.oracle.insert("t_incr", "A0", 1).unwrap();
        h.clock.advance(Duration::from_secs(10));
        h.incr_round(&cfg, 1, Arc::clone(&h.doris) as _)
            .await
            .unwrap();
        let w1 = h.watermark("t_incr").await.unwrap();

        // Windows of round 2 (30 s): 0 ends w1 - 30 s, 1 at w1, 2 at w1 + 30 s (holds C1 at
        // w1 + 5 s), 3 at w1 + 60 s (holds C2 at w1 + 45 s).
        h.oracle.insert("t_incr", "C1", 2).unwrap();
        h.clock.advance(Duration::from_secs(40));
        h.oracle.insert("t_incr", "C2", 3).unwrap();
        h.clock.advance(Duration::from_secs(100));

        // Window 1 re-reads A0 (overlap): the second write is window 2's.
        let token = CancelToken::new();
        let writer = h.cancel_after(&token, 2);
        let err = token
            .clone()
            .scope(h.incr_round(&cfg, 2, writer as _))
            .await
            .unwrap_err();
        assert_cancelled(&err, "3 of 7 splits completed");
        let raw = lot_raw_v(&h.doris, "t_incr");
        assert!(raw.contains_key("C1"));
        assert!(!raw.contains_key("C2"));
        assert_eq!(h.watermark("t_incr").await, Some(w1 + 30_000));

        let r = h
            .incr_round(&cfg, 3, Arc::clone(&h.doris) as _)
            .await
            .unwrap();
        assert!(lot_raw_v(&h.doris, "t_incr").contains_key("C2"));
        assert_eq!(h.watermark("t_incr").await, Some(r.to_ms));
    })
    .await;
}

/// Full: cancelled after its first chunk. No further chunk is read, nothing is swapped and
/// live keeps its rows.
#[tokio::test]
async fn full_cancel_between_chunks_does_not_swap() {
    with_timeout(async {
        let h = H::new();
        h.seed("t_full", 20).await;
        let token = CancelToken::new();
        let writer = h.cancel_after(&token, 1);
        let err = token
            .clone()
            .scope(h.full(
                &full_cfg("t_full", 5, 4),
                Arc::clone(&writer) as _,
                Arc::clone(&h.doris) as _,
            ))
            .await
            .unwrap_err();
        assert_cancelled(&err, "1 of 4 pieces completed");
        assert_eq!(writer.writes.load(Ordering::SeqCst), 1);
        assert_eq!(h.live_keys("t_full"), vec!["PRE_EXISTING".to_string()]);
    })
    .await;
}

/// Full: the cancel lands after the last chunk. The job stops at the safe point before the
/// swap.
#[tokio::test]
async fn full_cancel_after_last_chunk_stops_before_swap() {
    with_timeout(async {
        let h = H::new();
        h.seed("t_last", 6).await;
        let token = CancelToken::new();
        let writer = h.cancel_after(&token, 1);
        let err = token
            .clone()
            .scope(h.full(
                &full_cfg("t_last", 6, 1),
                writer as _,
                Arc::clone(&h.doris) as _,
            ))
            .await
            .unwrap_err();
        assert_cancelled(&err, "before the swap of t_last");
        assert_eq!(h.live_keys("t_last"), vec!["PRE_EXISTING".to_string()]);
    })
    .await;
}

/// A job cancelled while it was still queued stops before reading anything.
#[tokio::test]
async fn full_cancelled_before_start_reads_nothing() {
    with_timeout(async {
        let h = H::new();
        h.seed("t_pre", 6).await;
        let token = CancelToken::new();
        token.cancel("cancelled while queued");
        let writer = h.cancel_after(&token, u32::MAX);
        let err = token
            .clone()
            .scope(h.full(
                &full_cfg("t_pre", 7, 2),
                Arc::clone(&writer) as _,
                Arc::clone(&h.doris) as _,
            ))
            .await
            .unwrap_err();
        assert_cancelled(&err, "0 of 2 pieces completed");
        assert_eq!(writer.writes.load(Ordering::SeqCst), 0);
        assert_eq!(h.live_keys("t_pre"), vec!["PRE_EXISTING".to_string()]);
    })
    .await;
}

/// A cancel that arrives during the swap waits for it: the job completes with every row.
#[tokio::test]
async fn cancel_during_swap_waits_for_the_swap_to_finish() {
    with_timeout(async {
        let h = H::new();
        h.seed("t_swap", 8).await;
        let token = CancelToken::new();
        let swap = Arc::new(CancelDuringSwap {
            inner: Arc::clone(&h.doris),
            token: token.clone(),
        });
        let res = token
            .clone()
            .scope(h.full(
                &full_cfg("t_swap", 8, 2),
                Arc::clone(&h.doris) as _,
                swap as _,
            ))
            .await
            .unwrap();
        assert!(token.is_cancelled());
        assert_eq!(res.swap_receipt.live_rows_after_swap, 8);
        let live = h.live_keys("t_swap");
        assert_eq!(live.len(), 8);
        assert!(!live.contains(&"PRE_EXISTING".to_string()));
    })
    .await;
}

/// DataInit of a BatchIncr table: cancelled during the snapshot. No catch-up, no swap, live
/// and the watermark are untouched; a later run completes.
#[tokio::test]
async fn datainit_incr_cancel_during_snapshot_keeps_live_and_watermark() {
    with_timeout(async {
        let h = H::new();
        h.seed("t_di", 10).await;
        h.clock.advance(Duration::from_secs(10));
        let mut icfg = incr_cfg("t_di");
        icfg.job_id = 41;
        let fcfg = full_cfg("t_di", 41, 4);
        let run = |writer: Arc<dyn RawWriter>| {
            let (q, rd) = h.private_reader();
            let (icfg, fcfg) = (icfg.clone(), fcfg.clone());
            let h = &h;
            async move {
                DataInitIncrJob::run(
                    &icfg,
                    &fcfg,
                    Arc::clone(&h.coord) as _,
                    Arc::clone(&h.oracle) as _,
                    writer,
                    Arc::clone(&h.doris) as _,
                    Arc::clone(&h.coord) as _,
                    q as _,
                    &rd,
                    &h.gate,
                    h.clock.as_ref(),
                )
                .await
            }
        };
        let token = CancelToken::new();
        let err = token
            .clone()
            .scope(run(h.cancel_after(&token, 1) as _))
            .await
            .unwrap_err();
        assert_cancelled(&err, "1 of 4 pieces completed");
        assert_eq!(h.live_keys("t_di"), vec!["PRE_EXISTING".to_string()]);
        assert_eq!(h.watermark("t_di").await, None);

        let (receipt, _) = run(Arc::clone(&h.doris) as _).await.unwrap();
        assert_eq!(receipt.live_rows_after_swap, 10);
    })
    .await;
}
