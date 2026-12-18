//! CDC DataInit snapshot writers (`datainit.rs`): splits written concurrently up to the
//! parallelism, each streamed batch by batch into bounded Stream Loads, failed splits retried
//! from their start with new labels and no duplicates after the swap.

mod support;

use arrow::record_batch::RecordBatch;
use async_trait::async_trait;
use dse_core::traits::{Source, SourceCapabilities};
use dse_core::{Error, Result, Split};
use dse_engine::testkit::lot_schema;
use dse_engine::{
    EngineSource, FakeDoris, FakeOracle, RawTarget, RawWriteBatch, RawWriter, SwapTarget,
};
use dse_jobs::{CdcStreamParams, DataInitParams};
use dse_pipeline::datainit::{SPLIT_ATTEMPTS, load_rows};
use dse_pipeline::runners::run_data_init;
use dse_pipeline::{CdcHandle, PipelineContext, WallClock};
use std::collections::{BTreeSet, VecDeque};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use support::{Cluster, CoordStores, T};

/// Rows per batch the wrapped reader yields.
const SLICE: usize = 7;

#[derive(Default)]
struct Probe {
    open_readers: AtomicUsize,
    max_open_readers: AtomicUsize,
    in_flight_writes: AtomicUsize,
    max_in_flight_writes: AtomicUsize,
    max_rows_per_write: AtomicUsize,
    shadow_rows_written: AtomicUsize,
    labels: Mutex<Vec<String>>,
    /// Fail the read after the first batch of this many split attempts.
    read_failures: AtomicUsize,
    /// Fail this many Shadow writes.
    write_failures: AtomicUsize,
}

/// FakeOracle that plans 6x the requested splits (like the Oracle planner) and yields each
/// split in small batches.
struct SlicedSource {
    inner: Arc<FakeOracle>,
    probe: Arc<Probe>,
}

struct SlicedReader {
    inner: Box<dyn Source>,
    pending: VecDeque<RecordBatch>,
    yielded: usize,
    probe: Arc<Probe>,
}

impl Drop for SlicedReader {
    fn drop(&mut self) {
        self.probe.open_readers.fetch_sub(1, Ordering::SeqCst);
    }
}

#[async_trait]
impl Source for SlicedReader {
    fn capabilities(&self) -> SourceCapabilities {
        self.inner.capabilities()
    }

    async fn read(&mut self, split: &Split) -> Result<Option<RecordBatch>> {
        let snapshot = matches!(split.payload, dse_core::SplitPayload::RowId { .. });
        if snapshot
            && self.yielded == 1
            && self
                .probe
                .read_failures
                .fetch_update(Ordering::SeqCst, Ordering::SeqCst, |n| n.checked_sub(1))
                .is_ok()
        {
            return Err(Error::Backend("injected read failure".into()));
        }
        if self.pending.is_empty() {
            match self.inner.read(split).await? {
                Some(b) => {
                    let mut off = 0;
                    while off < b.num_rows() {
                        let len = SLICE.min(b.num_rows() - off);
                        self.pending.push_back(b.slice(off, len));
                        off += len;
                    }
                }
                None => return Ok(None),
            }
        }
        // Let other writers run between batches, as a network read would.
        tokio::time::sleep(Duration::from_millis(1)).await;
        self.yielded += 1;
        Ok(self.pending.pop_front())
    }
}

#[async_trait]
impl EngineSource for SlicedSource {
    fn source_name(&self) -> &str {
        self.inner.source_name()
    }
    fn open_reader(&self) -> Box<dyn Source> {
        let n = self.probe.open_readers.fetch_add(1, Ordering::SeqCst) + 1;
        self.probe.max_open_readers.fetch_max(n, Ordering::SeqCst);
        Box::new(SlicedReader {
            inner: self.inner.open_reader(),
            pending: VecDeque::new(),
            yielded: 0,
            probe: Arc::clone(&self.probe),
        })
    }
    async fn max_serial_id(&self, table: &str) -> Result<Option<u64>> {
        self.inner.max_serial_id(table).await
    }
    async fn binary_search_serial_by_time(&self, table: &str, t: i64) -> Result<Option<u64>> {
        self.inner.binary_search_serial_by_time(table, t).await
    }
    async fn max_watermark(&self, table: &str) -> Result<Option<i64>> {
        self.inner.max_watermark(table).await
    }
    async fn plan_snapshot_splits(&self, job: u64, table: &str, n: usize) -> Result<Vec<Split>> {
        self.inner.plan_snapshot_splits(job, table, n * 6).await
    }
    async fn reconcile_cdc_distinct_count(&self, table: &str, a: u64, b: u64) -> Result<u64> {
        self.inner.reconcile_cdc_distinct_count(table, a, b).await
    }
    fn current_time_ms(&self) -> i64 {
        self.inner.current_time_ms()
    }
}

/// FakeDoris raw writer that records Shadow loads and can fail some of them.
struct ProbedWriter {
    inner: Arc<FakeDoris>,
    probe: Arc<Probe>,
}

#[async_trait]
impl RawWriter for ProbedWriter {
    async fn write_raw(&self, batch: &RawWriteBatch) -> Result<u64> {
        if batch.target != RawTarget::Shadow {
            return self.inner.write_raw(batch).await;
        }
        let p = &self.probe;
        let n = p.in_flight_writes.fetch_add(1, Ordering::SeqCst) + 1;
        p.max_in_flight_writes.fetch_max(n, Ordering::SeqCst);
        p.max_rows_per_write
            .fetch_max(batch.num_rows(), Ordering::SeqCst);
        p.labels.lock().unwrap().push(batch.label.clone());
        tokio::time::sleep(Duration::from_millis(2)).await;
        let res = if p
            .write_failures
            .fetch_update(Ordering::SeqCst, Ordering::SeqCst, |n| n.checked_sub(1))
            .is_ok()
        {
            // Half the rows land before the load fails, as a partial attempt could.
            let half = batch.data.slice(0, batch.num_rows() / 2);
            let partial = RawWriteBatch {
                data: half,
                ..batch.clone()
            };
            let _ = self.inner.write_raw(&partial).await;
            Err(Error::Backend("injected stream load failure".into()))
        } else {
            let r = self.inner.write_raw(batch).await;
            if let Ok(rows) = &r {
                p.shadow_rows_written
                    .fetch_add(*rows as usize, Ordering::SeqCst);
            }
            r
        };
        p.in_flight_writes.fetch_sub(1, Ordering::SeqCst);
        res
    }
}

struct H {
    ctx: PipelineContext,
    oracle: Arc<FakeOracle>,
    doris: Arc<FakeDoris>,
    probe: Arc<Probe>,
    _cluster: Cluster,
}

fn harness(rows: usize) -> H {
    let clock: Arc<WallClock> = Arc::new(WallClock);
    let oracle = FakeOracle::new("MFGA", clock.clone());
    oracle.create_table(lot_schema(T));
    for i in 0..rows {
        oracle.insert(T, format!("K{i:04}"), i as i64).unwrap();
    }
    let mut cluster = Cluster::new(
        clock.clone(),
        CoordStores::local(clock),
        vec![oracle.clone()],
    );
    // Small loads: 5 x 4 = 20 rows per Stream Load.
    cluster.settings.batch_rows = 4;
    let probe = Arc::new(Probe::default());
    let mut ctx = cluster.worker("w1");
    ctx.add_source(Arc::new(SlicedSource {
        inner: oracle.clone(),
        probe: Arc::clone(&probe),
    }))
    .unwrap();
    let mut sinks = ctx.sinks.clone();
    sinks.writer = Arc::new(ProbedWriter {
        inner: cluster.doris.clone(),
        probe: Arc::clone(&probe),
    });
    ctx.sinks = sinks;
    H {
        ctx,
        oracle,
        doris: cluster.doris.clone(),
        probe,
        _cluster: cluster,
    }
}

/// Start the stream, drain it, then run DataInit while the stream keeps stepping.
async fn data_init(h: &H, parallelism: u32) -> Result<dse_pipeline::runners::DataInitOutcome> {
    let s = CdcHandle::start(&h.ctx, T, CdcStreamParams::default(), 1)
        .await
        .unwrap();
    support::drain(&s).await;
    let ctx = h.ctx.clone();
    let params = DataInitParams {
        parallelism: Some(parallelism),
        ..DataInitParams::default()
    };
    let task = tokio::spawn(async move { run_data_init(&ctx, T, &params, 7).await });
    while !task.is_finished() {
        s.step().await.unwrap();
        tokio::time::sleep(Duration::from_millis(1)).await;
    }
    let out = task.await.unwrap();
    s.shutdown(&h.ctx).await.unwrap();
    out
}

fn assert_bounded(h: &H, parallelism: usize) {
    let p = &h.probe;
    let open = p.max_open_readers.load(Ordering::SeqCst);
    let in_flight = p.max_in_flight_writes.load(Ordering::SeqCst);
    let per_write = p.max_rows_per_write.load(Ordering::SeqCst);
    let load = load_rows(&h.ctx);
    assert!(
        open <= parallelism && in_flight <= parallelism,
        "readers {open}, writes {in_flight} above parallelism {parallelism}"
    );
    assert!(
        open >= 2.min(parallelism) && in_flight >= 2.min(parallelism),
        "splits did not run concurrently (readers {open}, writes {in_flight})"
    );
    // Buffered rows <= parallelism x (one load + one reader batch).
    assert!(
        per_write < load + SLICE,
        "a load of {per_write} rows exceeds {load} + one batch"
    );
    let labels = p.labels.lock().unwrap();
    let unique: BTreeSet<_> = labels.iter().collect();
    assert_eq!(unique.len(), labels.len(), "Stream Load labels repeat");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn splits_run_concurrently_streamed_and_every_row_lands_once() {
    let h = harness(400);
    let out = data_init(&h, 4).await.unwrap();
    assert_eq!(out.live_rows, 400);
    assert_eq!(h.doris.count_rows(T, RawTarget::Live).await.unwrap(), 400);
    let raw_v: BTreeSet<_> = h
        .doris
        .raw_v(T)
        .into_iter()
        .map(|(k, r)| (k, r.row))
        .collect();
    let want: BTreeSet<_> = h.oracle.rows(T).into_iter().collect();
    assert_eq!(raw_v, want);
    // Without retries every row was loaded exactly once.
    assert_eq!(h.probe.shadow_rows_written.load(Ordering::SeqCst), 400);
    // 24 planned splits for parallelism 4; one load per 20 rows at most.
    let loads = h.probe.labels.lock().unwrap().len();
    assert!(loads >= 400 / load_rows(&h.ctx), "{loads} loads");
    assert_bounded(&h, 4);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn failed_splits_retry_without_duplicates() {
    let h = harness(400);
    h.probe.read_failures.store(2, Ordering::SeqCst);
    h.probe.write_failures.store(2, Ordering::SeqCst);
    let out = data_init(&h, 3).await.unwrap();
    assert_eq!(out.live_rows, 400);
    assert_eq!(h.doris.count_rows(T, RawTarget::Live).await.unwrap(), 400);
    let raw_v: BTreeSet<_> = h
        .doris
        .raw_v(T)
        .into_iter()
        .map(|(k, r)| (k, r.row))
        .collect();
    let want: BTreeSet<_> = h.oracle.rows(T).into_iter().collect();
    assert_eq!(raw_v, want, "retried rows must merge, not duplicate");
    // Retried splits loaded some rows twice (at-least-once); after apply each row shows once.
    assert!(h.probe.shadow_rows_written.load(Ordering::SeqCst) >= 400);
    let labels = h.probe.labels.lock().unwrap().clone();
    assert!(
        labels.iter().any(|l| l.contains("_a2_")),
        "no second attempt in {labels:?}"
    );
    assert_bounded(&h, 3);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_split_failing_every_attempt_fails_the_data_init() {
    let h = harness(120);
    h.probe
        .write_failures
        .store(SPLIT_ATTEMPTS as usize * 50, Ordering::SeqCst);
    let err = data_init(&h, 2).await.unwrap_err();
    assert!(err.to_string().contains("injected"), "{err}");
    // Live is untouched: the swap never ran.
    assert_eq!(h.doris.count_rows(T, RawTarget::Live).await.unwrap(), 120);
}
