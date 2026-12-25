//! Per-job swap receipts (`swap_receipt.rs`, design 8.5): a retried DataInit or Full whose
//! swap already committed completes without a second rebuild; one whose swap never happened
//! rebuilds and swaps once; an older backup on `X__shadow` is never taken for this job's swap.
//! A cancelled job stops before any DDL, unless its swap may already have committed: then the
//! retry still completes it (review rv-jobs #1, #2).

mod support;

use async_trait::async_trait;
use dse_core::{Error, Result};
use dse_engine::testkit::lot_schema;
use dse_engine::{
    FakeDoris, FakeOracle, RawTarget, Row, RowKey, ShadowMarker, SwapReceipt, SwapTarget,
};
use dse_jobs::{CdcStreamParams, DataInitParams, FullParams};
use dse_pipeline::runners::{DataInitOutcome, run_data_init, run_full};
use dse_pipeline::swap_receipt::{self, SwapRecord, SwapStatus};
use dse_pipeline::{CdcHandle, PipelineContext, WallClock};
use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};
use std::time::Duration;
use support::{Cluster, CoordStores, T};

#[derive(Debug, Clone, Copy)]
enum Fail {
    /// The worker dies before the swap statement is sent.
    BeforeSwap,
    /// The swap commits, then the worker dies (or loses its lease) before it hears back.
    AfterCommit,
}

/// FakeDoris swap target that fails the next swap as told.
struct Flaky {
    inner: Arc<FakeDoris>,
    fail: Mutex<Option<Fail>>,
}

#[async_trait]
impl SwapTarget for Flaky {
    async fn prepare_shadow(&self, table: &str) -> Result<()> {
        self.inner.prepare_shadow(table).await
    }
    async fn count_rows(&self, table: &str, target: RawTarget) -> Result<u64> {
        self.inner.count_rows(table, target).await
    }
    async fn swap_shadow(&self, table: &str) -> Result<SwapReceipt> {
        self.inner.swap_shadow(table).await
    }
    async fn swap_shadow_at(&self, table: &str, swapped_at_ms: u64) -> Result<SwapReceipt> {
        let fail = self.fail.lock().unwrap().take();
        match fail {
            Some(Fail::BeforeSwap) => Err(Error::Backend("worker died before the swap".into())),
            Some(Fail::AfterCommit) => {
                self.inner.swap_shadow_at(table, swapped_at_ms).await?;
                Err(Error::Backend("swap acknowledgement lost".into()))
            }
            None => self.inner.swap_shadow_at(table, swapped_at_ms).await,
        }
    }
    async fn drop_shadow(&self, table: &str) -> Result<()> {
        self.inner.drop_shadow(table).await
    }
    async fn shadow_marker(&self, table: &str) -> Result<Option<ShadowMarker>> {
        self.inner.shadow_marker(table).await
    }
}

struct H {
    ctx: PipelineContext,
    oracle: Arc<FakeOracle>,
    doris: Arc<FakeDoris>,
    swap: Arc<Flaky>,
    cluster: Cluster,
}

fn harness(rows: usize) -> H {
    let clock: Arc<WallClock> = Arc::new(WallClock);
    let oracle = FakeOracle::new("MFGA", clock.clone());
    oracle.create_table(lot_schema(T));
    for i in 0..rows {
        oracle.insert(T, format!("K{i:04}"), i as i64).unwrap();
    }
    let cluster = Cluster::new(
        clock.clone(),
        CoordStores::local(clock),
        vec![oracle.clone()],
    );
    let swap = Arc::new(Flaky {
        inner: cluster.doris.clone(),
        fail: Mutex::new(None),
    });
    let mut ctx = cluster.worker("w1");
    let mut sinks = ctx.sinks.clone();
    sinks.swap = swap.clone();
    ctx.sinks = sinks;
    H {
        ctx,
        oracle,
        doris: cluster.doris.clone(),
        swap,
        cluster,
    }
}

impl H {
    fn fail_next_swap(&self, fail: Fail) {
        *self.swap.fail.lock().unwrap() = Some(fail);
    }

    async fn record(&self, job_id: u64) -> Option<SwapRecord> {
        swap_receipt::load(self.cluster.stores.config.as_ref(), T, job_id)
            .await
            .unwrap()
    }

    fn raw_v(&self) -> BTreeMap<RowKey, Row> {
        self.doris
            .raw_v(T)
            .into_iter()
            .map(|(k, r)| (k, r.row))
            .collect()
    }

    fn oracle_rows(&self) -> BTreeMap<RowKey, Row> {
        self.oracle.rows(T).into_iter().collect()
    }

    /// (rebuilds, committed swaps) so far.
    fn counts(&self) -> (usize, usize) {
        (self.doris.shadows_prepared(), self.doris.swaps_committed())
    }
}

/// Run DataInit `job_id` while the stream keeps stepping.
async fn data_init(h: &H, s: &CdcHandle, job_id: u64) -> Result<DataInitOutcome> {
    data_init_in(h, s, job_id, dse_core::CancelToken::none()).await
}

/// [`data_init`] in the cancel scope of `token` (as the worker runs it).
async fn data_init_in(
    h: &H,
    s: &CdcHandle,
    job_id: u64,
    token: dse_core::CancelToken,
) -> Result<DataInitOutcome> {
    let ctx = h.ctx.clone();
    let task =
        tokio::spawn(token.scope(async move {
            run_data_init(&ctx, T, &DataInitParams::default(), job_id).await
        }));
    while !task.is_finished() {
        s.step().await.unwrap();
        tokio::time::sleep(Duration::from_millis(1)).await;
    }
    task.await.unwrap()
}

async fn stream(h: &H) -> Arc<CdcHandle> {
    let s = CdcHandle::start(&h.ctx, T, CdcStreamParams::default(), 1)
        .await
        .unwrap();
    support::drain(&s).await;
    s
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn lost_swap_acknowledgement_completes_without_a_second_rebuild() {
    let h = harness(60);
    let s = stream(&h).await;
    h.fail_next_swap(Fail::AfterCommit);
    let err = data_init(&h, &s, 7).await.unwrap_err();
    assert!(err.to_string().contains("acknowledgement lost"), "{err}");
    assert_eq!(h.counts(), (1, 1), "one rebuild, one committed swap");
    let intent = h.record(7).await.unwrap();
    assert_eq!(intent.status, SwapStatus::Prepared);
    let marker = h.doris.shadow_marker(T).await.unwrap().unwrap();
    assert!(marker.prepared);
    assert_eq!(marker.retention.swapped_at_ms, intent.swapped_at_ms);

    // The stream keeps running on the new Live meanwhile.
    h.oracle.insert(T, "after_swap", 1).unwrap();
    support::drain(&s).await;

    let out = data_init(&h, &s, 7).await.unwrap();
    assert_eq!(
        h.counts(),
        (1, 1),
        "the retry neither rebuilt nor swapped again"
    );
    assert_eq!(out.target, "cdc");
    assert_eq!(out.live_rows, 61);
    assert_eq!(out.backup_retain_until_ms, intent.retain_until_ms);
    let done = h.record(7).await.unwrap();
    assert_eq!(done.status, SwapStatus::Done);
    assert_eq!(done.swapped_at_ms, intent.swapped_at_ms);
    assert_eq!(h.raw_v(), h.oracle_rows());
    s.shutdown(&h.ctx).await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn crash_before_the_swap_rebuilds_and_swaps_once() {
    let h = harness(60);
    let s = stream(&h).await;
    h.fail_next_swap(Fail::BeforeSwap);
    let err = data_init(&h, &s, 7).await.unwrap_err();
    assert!(err.to_string().contains("before the swap"), "{err}");
    assert_eq!(h.counts(), (1, 0));
    assert_eq!(h.record(7).await.unwrap().status, SwapStatus::Prepared);
    assert_eq!(h.doris.shadow_marker(T).await.unwrap(), None);

    let out = data_init(&h, &s, 7).await.unwrap();
    assert_eq!(
        h.counts(),
        (2, 1),
        "rebuilt once more and swapped exactly once"
    );
    assert_eq!(out.live_rows, 60);
    let done = h.record(7).await.unwrap();
    assert_eq!(done.status, SwapStatus::Done);
    let marker = h.doris.shadow_marker(T).await.unwrap().unwrap();
    assert_eq!(marker.retention.swapped_at_ms, done.swapped_at_ms);
    assert_eq!(h.raw_v(), h.oracle_rows());
    s.shutdown(&h.ctx).await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_older_backup_is_not_taken_for_this_jobs_swap() {
    let h = harness(40);
    let s = stream(&h).await;
    // Job 5 swaps normally: its backup (with the prepared flag) now sits on X__shadow.
    data_init(&h, &s, 5).await.unwrap();
    assert_eq!(h.counts(), (1, 1));
    let old = h.doris.shadow_marker(T).await.unwrap().unwrap();
    assert!(old.prepared);

    // Job 7 has an intent of its own but never swapped. Whatever led here, job 5's backup on
    // X__shadow (another swapped_at_ms) must not count as job 7's swap.
    let intent = SwapRecord {
        job_id: 7,
        table: T.into(),
        status: SwapStatus::Prepared,
        swapped_at_ms: old.retention.swapped_at_ms + 1,
        retain_until_ms: old.retention.swapped_at_ms + 2,
        live_rows: None,
        backup_rows: None,
        resume: serde_json::json!({"epoch": 0, "p": 0, "swap_source_ms": 0}),
    };
    swap_receipt::store(h.cluster.stores.config.as_ref(), &intent)
        .await
        .unwrap();
    // Nor does the backup count for a job that has no intent at all.
    assert!(
        swap_receipt::recover(h.cluster.stores.config.as_ref(), h.swap.as_ref(), T, 8)
            .await
            .unwrap()
            .is_none()
    );

    h.oracle.insert(T, "for_job_7", 1).unwrap();
    let out = data_init(&h, &s, 7).await.unwrap();
    assert_eq!(h.counts(), (2, 2), "job 7 rebuilt and swapped");
    assert_eq!(out.live_rows, 41);
    let done = h.record(7).await.unwrap();
    assert_eq!(done.status, SwapStatus::Done);
    assert_ne!(done.swapped_at_ms, old.retention.swapped_at_ms);
    assert_eq!(h.record(5).await.unwrap().status, SwapStatus::Done);
    assert_eq!(h.raw_v(), h.oracle_rows());
    s.shutdown(&h.ctx).await.unwrap();
}

#[tokio::test]
async fn full_with_a_lost_acknowledgement_completes_on_retry() {
    let h = harness(30);
    h.fail_next_swap(Fail::AfterCommit);
    let err = run_full(&h.ctx, T, &FullParams::default(), 9)
        .await
        .unwrap_err();
    assert!(err.to_string().contains("acknowledgement lost"), "{err}");
    assert_eq!(h.counts(), (1, 1));
    let out = run_full(&h.ctx, T, &FullParams::default(), 9)
        .await
        .unwrap();
    assert_eq!(
        h.counts(),
        (1, 1),
        "the retry neither rebuilt nor swapped again"
    );
    assert_eq!(out.live_rows, 30);
    assert_eq!(out.rows_written, 0);
    assert_eq!(h.record(9).await.unwrap().status, SwapStatus::Done);
    assert_eq!(h.doris.count_rows(T, RawTarget::Live).await.unwrap(), 30);
}

fn cancelled() -> dse_core::CancelToken {
    let t = dse_core::CancelToken::new();
    t.cancel("operator");
    t
}

/// Review rv-jobs #2: a DataInit or Full cancelled while queued stops before rotating backups,
/// preparing Shadow or reading the source.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn cancelled_datainit_and_full_stop_before_any_ddl() {
    let h = harness(20);
    let s = stream(&h).await;
    let err = data_init_in(&h, &s, 7, cancelled()).await.unwrap_err();
    assert!(matches!(err, Error::Cancelled(_)), "{err}");
    let err = cancelled()
        .scope(run_full(&h.ctx, T, &FullParams::default(), 9))
        .await
        .unwrap_err();
    assert!(matches!(err, Error::Cancelled(_)), "{err}");
    assert_eq!(h.counts(), (0, 0), "no shadow prepared, no swap");
    assert!(h.record(7).await.is_none() && h.record(9).await.is_none());
    s.shutdown(&h.ctx).await.unwrap();
}

/// Review rv-jobs #1: the swap committed but the job failed after it; the retry runs while a
/// cancel is pending. Swap recovery must still complete the job (no rebuild, receipt done) and
/// the token stays sealed (a transient error there is retried, never cancelled). A retry whose
/// swap never happened stops before rebuilding.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_cancelled_retry_completes_a_committed_swap_and_stops_otherwise() {
    let h = harness(30);
    let s = stream(&h).await;
    h.fail_next_swap(Fail::AfterCommit);
    data_init(&h, &s, 7).await.unwrap_err();
    assert_eq!(h.counts(), (1, 1));
    let token = cancelled();
    let out = data_init_in(&h, &s, 7, token.clone()).await.unwrap();
    assert_eq!(out.live_rows, 30);
    assert!(token.is_sealed(), "recovery is past the point of no return");
    assert_eq!(h.counts(), (1, 1), "no rebuild, no second swap");
    assert_eq!(h.record(7).await.unwrap().status, SwapStatus::Done);

    h.fail_next_swap(Fail::AfterCommit);
    run_full(&h.ctx, T, &FullParams::default(), 9)
        .await
        .unwrap_err();
    assert_eq!(h.counts(), (2, 2));
    let out = cancelled()
        .scope(run_full(&h.ctx, T, &FullParams::default(), 9))
        .await
        .unwrap();
    assert_eq!(out.rows_written, 0);
    assert_eq!(h.counts(), (2, 2));

    h.fail_next_swap(Fail::BeforeSwap);
    data_init(&h, &s, 11).await.unwrap_err();
    assert_eq!(h.counts(), (3, 2));
    let token = cancelled();
    let err = data_init_in(&h, &s, 11, token.clone()).await.unwrap_err();
    assert!(matches!(err, Error::Cancelled(_)), "{err}");
    assert!(!token.is_sealed(), "no swap happened: unsealed again");
    assert_eq!(h.counts(), (3, 2), "stopped before rebuilding");
    support::drain(&s).await;
    assert_eq!(h.raw_v(), h.oracle_rows());
    s.shutdown(&h.ctx).await.unwrap();
}
