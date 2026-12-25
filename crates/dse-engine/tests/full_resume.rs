//! Snapshot resume (Full and BatchIncr DataInit snapshots) against fakes, on a paused clock:
//! a Full is killed part way (its task dropped while a load hangs), then rerun with the same
//! job id. The rerun keeps the shadow, reads none of the ranges the progress record lists as
//! finished, swaps once with every row exactly once, and leaves a `finished` tombstone. A
//! different job id, or a shadow that is gone, reads the whole snapshot again.

use async_trait::async_trait;
use dse_coord_local::Local;
use dse_core::rowid::RowIdCoord;
use dse_core::traits::StateStore;
use dse_core::{Result, Split, SplitPayload};
use dse_engine::snapshot_resume::{MAX_DONE_RANGES, SnapshotProgress, SnapshotResume};
use dse_engine::testkit::{RowIdSource, lot_raw_v, lot_schema};
use dse_engine::{
    FakeDoris, FullJob, FullJobConfig, ManualClock, MemoryNotifier, RawWriteBatch, RawWriter,
    ReaderConcurrency, ReaderRuntime, ShutdownSignal, SplitCuts, SplitRetryPolicy, WriteGate,
};
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

const OBJ: u64 = 94_201;
const TABLE: &str = "resume";
const SPLITS: u64 = 8;
const BLOCKS: u64 = 200;

fn rid(linear: u64) -> String {
    RowIdCoord::block_start(OBJ, linear).encode()
}

fn linear(r: &str) -> u64 {
    RowIdCoord::parse(r).unwrap().linear().unwrap()
}

fn plan(job_id: u64) -> (Vec<Split>, Vec<(String, String)>) {
    let rows = (0..SPLITS * BLOCKS)
        .map(|b| (rid(b), format!("K{b:05}")))
        .collect();
    let splits = (0..SPLITS)
        .map(|i| Split {
            id: (job_id << 20) + i + 1,
            job_id,
            table: TABLE.into(),
            partition: None,
            payload: SplitPayload::RowId {
                lower: Some(rid(i * BLOCKS)),
                upper: Some(rid((i + 1) * BLOCKS)),
            },
            estimated_rows: Some(BLOCKS),
        })
        .collect();
    (splits, rows)
}

/// `[lo, hi)` in linear blocks.
fn span(p: &SplitPayload) -> (u64, u64) {
    let SplitPayload::RowId {
        lower: Some(l),
        upper: Some(h),
    } = p
    else {
        panic!("bounded rowid range expected, got {p:?}")
    };
    (linear(l), linear(h))
}

/// Writes through until `limit` loads, then every further load hangs (the run is killed
/// there by dropping its task).
struct HangAfter {
    inner: Arc<FakeDoris>,
    limit: usize,
    loads: AtomicUsize,
}

#[async_trait]
impl RawWriter for HangAfter {
    async fn write_raw(&self, batch: &RawWriteBatch) -> Result<u64> {
        if self.loads.fetch_add(1, Ordering::SeqCst) >= self.limit {
            std::future::pending::<()>().await;
        }
        self.inner.write_raw(batch).await
    }
}

struct Env {
    clock: Arc<ManualClock>,
    coord: Arc<Local>,
    doris: Arc<FakeDoris>,
}

impl Env {
    fn new() -> Self {
        let clock = Arc::new(ManualClock::new(1_700_000_000_000));
        let coord = Arc::new(Local::new(Arc::clone(&clock) as _));
        Self {
            clock,
            coord,
            doris: FakeDoris::new(),
        }
    }

    fn cfg(&self, job_id: u64, token: u64) -> FullJobConfig {
        FullJobConfig {
            table: TABLE.into(),
            schema: lot_schema(TABLE),
            worker_id: "full-1".into(),
            job_id,
            epoch: 0,
            target_splits: 4,
            drain_timeout: Duration::from_secs(5),
            backup_retention: Duration::from_secs(3600),
            readers: 4,
            snapshot_gss: true,
            fetch_rows: 10,
            load_rows: 40,
            resume: Some(SnapshotResume {
                store: Arc::clone(&self.coord) as _,
                token,
            }),
        }
    }

    fn source(&self, job_id: u64) -> Arc<RowIdSource> {
        let (splits, rows) = plan(job_id);
        Arc::new(
            RowIdSource::new(
                lot_schema(TABLE),
                &rows,
                SplitCuts::RowId,
                Duration::from_micros(50),
                10,
            )
            .with_plan(splits),
        )
    }

    async fn run(
        &self,
        cfg: FullJobConfig,
        source: Arc<RowIdSource>,
        writer: Arc<dyn RawWriter>,
    ) -> Result<dse_engine::FullJobResult> {
        let gate = WriteGate::new(
            Arc::clone(&self.coord) as _,
            Arc::clone(&self.coord) as _,
            Arc::new(MemoryNotifier::new()) as _,
            Arc::clone(&self.clock) as _,
            4,
            Duration::from_secs(30),
        );
        let reader = ReaderRuntime::new(
            "worker",
            Arc::new(Local::new(Arc::clone(&self.clock) as _)) as _,
            Arc::clone(&self.coord) as _,
            ReaderConcurrency::for_endpoints(
                "ROWID_FAKE",
                4,
                "DORIS_MAIN",
                8,
                Duration::from_secs(30),
            ),
            Duration::from_secs(10),
            ShutdownSignal::new(),
        )
        .with_retry_policy(SplitRetryPolicy {
            split_attempts: 2,
            initial_backoff: Duration::from_millis(1),
            max_backoff: Duration::from_millis(2),
            max_waits: 5,
        });
        FullJob::run_to_completion(
            &cfg,
            source as _,
            writer,
            Arc::clone(&self.doris) as _,
            Arc::new(Local::new(Arc::clone(&self.clock) as _)) as _,
            &reader,
            &gate,
            self.clock.as_ref(),
        )
        .await
    }

    async fn progress(&self) -> Option<SnapshotProgress> {
        let cp = StateStore::load(&*self.coord, &dse_core::snapshot_progress_key(TABLE))
            .await
            .unwrap()?;
        Some(serde_json::from_value(cp.state).unwrap())
    }

    /// Run job `job_id` until `loads` loads went through, then drop it.
    async fn run_and_kill(&self, job_id: u64, token: u64, loads: usize) {
        let writer = Arc::new(HangAfter {
            inner: Arc::clone(&self.doris),
            limit: loads,
            loads: AtomicUsize::new(0),
        });
        let run = self.run(
            self.cfg(job_id, token),
            self.source(job_id),
            writer.clone() as _,
        );
        let killed = tokio::time::timeout(Duration::from_secs(60), run).await;
        assert!(killed.is_err(), "the run should hang at load {loads}");
        assert!(writer.loads.load(Ordering::SeqCst) > loads);
    }
}

#[tokio::test(start_paused = true)]
async fn killed_full_resumes_without_rereading_finished_ranges() {
    let env = Env::new();
    let job_id = 11;
    let total = (SPLITS * BLOCKS) as usize;
    env.run_and_kill(job_id, 1, 44).await;

    let before = env
        .progress()
        .await
        .expect("progress recorded before the kill");
    assert_eq!(before.job_id, job_id);
    assert!(!before.finished);
    assert_eq!(before.plan.len(), SPLITS as usize);
    let finished: Vec<(u64, u64)> = before.done.values().flatten().map(span).collect();
    let finished_blocks: u64 = finished.iter().map(|(l, h)| h - l).sum();
    assert!(finished_blocks > 0, "no piece finished before the kill");
    assert!(
        finished_blocks < SPLITS * BLOCKS,
        "everything finished before the kill"
    );
    assert!(before.done_ranges() <= MAX_DONE_RANGES);
    assert_eq!(before.rows, finished_blocks, "one row per block");

    // Rerun, same job id, a later token: the shadow and the finished ranges are kept.
    let source = env.source(job_id);
    let r = env
        .run(
            env.cfg(job_id, 2),
            Arc::clone(&source),
            Arc::clone(&env.doris) as _,
        )
        .await
        .unwrap();
    let reads: Vec<(u64, u64)> = source.reads.lock().unwrap().iter().map(span).collect();
    for (l, h) in &reads {
        for (a, b) in &finished {
            assert!(
                l.max(a) >= h.min(b),
                "rerun read [{l}, {h}) overlapping finished [{a}, {b})"
            );
        }
    }
    let reread: u64 = reads.iter().map(|(l, h)| h - l).sum();
    assert_eq!(
        reread,
        SPLITS * BLOCKS - finished_blocks,
        "only unread blocks are read"
    );
    assert_eq!(r.rows_written_to_shadow, total as u64);
    assert_eq!(lot_raw_v(&env.doris, TABLE).len(), total);
    assert_eq!(env.doris.shadows_prepared(), 1, "the shadow was kept");
    assert_eq!(env.doris.swaps_committed(), 1);
    let after = env.progress().await.unwrap();
    assert!(after.finished && after.plan.is_empty() && after.done.is_empty());
}

#[tokio::test(start_paused = true)]
async fn another_job_or_a_lost_shadow_reads_the_whole_snapshot() {
    // A new job id: the abandoned job's progress is replaced and its shadow recreated.
    let env = Env::new();
    env.run_and_kill(21, 1, 24).await;
    assert_eq!(env.progress().await.unwrap().job_id, 21);
    let source = env.source(22);
    env.run(
        env.cfg(22, 2),
        Arc::clone(&source),
        Arc::clone(&env.doris) as _,
    )
    .await
    .unwrap();
    let read: u64 = source
        .reads
        .lock()
        .unwrap()
        .iter()
        .map(|p| {
            let (l, h) = span(p);
            h - l
        })
        .sum();
    assert_eq!(read, SPLITS * BLOCKS);
    assert_eq!(env.doris.shadows_prepared(), 2);
    assert_eq!(
        lot_raw_v(&env.doris, TABLE).len(),
        (SPLITS * BLOCKS) as usize
    );

    // Same job id, but the tagged shadow is gone (dropped by an operator): start over.
    let env = Env::new();
    env.run_and_kill(31, 1, 24).await;
    dse_engine::SwapTarget::drop_shadow(&*env.doris, TABLE)
        .await
        .unwrap();
    let source = env.source(31);
    env.run(
        env.cfg(31, 2),
        Arc::clone(&source),
        Arc::clone(&env.doris) as _,
    )
    .await
    .unwrap();
    assert!(source.reads.lock().unwrap().len() as u64 >= SPLITS);
    let read: u64 = source
        .reads
        .lock()
        .unwrap()
        .iter()
        .map(|p| {
            let (l, h) = span(p);
            h - l
        })
        .sum();
    assert_eq!(read, SPLITS * BLOCKS);
    assert_eq!(
        lot_raw_v(&env.doris, TABLE).len(),
        (SPLITS * BLOCKS) as usize
    );
}

/// BatchIncr DataInit: a resumed snapshot keeps the watermark its first attempt captured (its
/// finished ranges were read after that W, so the catch-up must start there).
#[tokio::test(start_paused = true)]
async fn resumed_snapshot_keeps_the_first_captured_watermark() {
    let env = Env::new();
    let cfg = env.cfg(41, 1);
    let source = env.source(41);
    let first = FullJob::prepare(&cfg, source.as_ref(), env.doris.as_ref(), Some(1_000))
        .await
        .unwrap();
    assert!(!first.resumed);
    assert_eq!(first.captured_watermark_ms, Some(1_000));
    // One piece finished, then the worker died.
    let log = first.log.clone().unwrap();
    let (root, piece) = first.pieces[0].clone();
    log.record(
        &dse_engine::GssDone {
            root,
            piece: piece.id,
            payload: piece.payload.clone(),
        },
        BLOCKS,
    )
    .await;
    let again = FullJob::prepare(
        &env.cfg(41, 2),
        source.as_ref(),
        env.doris.as_ref(),
        Some(9_000),
    )
    .await
    .unwrap();
    assert!(again.resumed);
    assert_eq!(again.captured_watermark_ms, Some(1_000));
    assert_eq!(again.resumed_rows, BLOCKS);
    assert_eq!(again.pieces.len(), SPLITS as usize - 1);
    assert!(again.pieces.iter().all(|(r, _)| *r != root));
}
