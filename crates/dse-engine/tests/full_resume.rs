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
    EngineSource, FakeDoris, FullJob, FullJobConfig, ManualClock, MemoryNotifier, RawWriteBatch,
    RawWriter, ReaderConcurrency, ReaderRuntime, ShutdownSignal, SplitCuts, SplitRetryPolicy,
    WriteGate,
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
        self.cfg_with(job_id, token, Arc::clone(&self.coord) as _)
    }

    fn cfg_with(&self, job_id: u64, token: u64, store: Arc<dyn StateStore>) -> FullJobConfig {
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
            resume: Some(SnapshotResume { store, token }),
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
        source: Arc<dyn EngineSource>,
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
            source,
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
            Arc::clone(&source) as _,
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
        Arc::clone(&source) as _,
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
        Arc::clone(&source) as _,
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
    .await
    .unwrap();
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
    // Review rv-gss2 #3: the smaller of the stored and the fresh W.
    let lower = FullJob::prepare(
        &env.cfg(41, 3),
        source.as_ref(),
        env.doris.as_ref(),
        Some(500),
    )
    .await
    .unwrap();
    assert!(lower.resumed);
    assert_eq!(lower.captured_watermark_ms, Some(500));
    assert_eq!(again.pieces.len(), SPLITS as usize - 1);
    assert!(again.pieces.iter().all(|(r, _)| *r != root));
}

/// The source's plan fails or hangs (review rv-gss2 #1 fault injection).
#[derive(Clone, Copy, Debug, PartialEq)]
enum PlanFault {
    Error,
    Hang,
}

struct FaultSource {
    inner: Arc<RowIdSource>,
    plan: PlanFault,
}

#[async_trait]
impl EngineSource for FaultSource {
    fn source_name(&self) -> &str {
        self.inner.source_name()
    }
    fn open_reader(&self) -> Box<dyn dse_core::traits::Source> {
        self.inner.open_reader()
    }
    async fn split_cuts(&self, t: &str) -> Result<SplitCuts> {
        self.inner.split_cuts(t).await
    }
    async fn max_serial_id(&self, t: &str) -> Result<Option<u64>> {
        self.inner.max_serial_id(t).await
    }
    async fn binary_search_serial_by_time(&self, t: &str, ms: i64) -> Result<Option<u64>> {
        self.inner.binary_search_serial_by_time(t, ms).await
    }
    async fn max_watermark(&self, t: &str) -> Result<Option<i64>> {
        self.inner.max_watermark(t).await
    }
    async fn plan_snapshot_splits(&self, _: u64, _: &str, _: usize) -> Result<Vec<Split>> {
        match self.plan {
            PlanFault::Error => Err(dse_core::Error::Backend("ORA-03113 in the planner".into())),
            PlanFault::Hang => std::future::pending().await,
        }
    }
    async fn reconcile_cdc_distinct_count(&self, t: &str, a: u64, b: u64) -> Result<u64> {
        self.inner.reconcile_cdc_distinct_count(t, a, b).await
    }
    fn current_time_ms(&self) -> i64 {
        self.inner.current_time_ms()
    }
}

/// Saves of the progress record fail or hang.
#[derive(Clone, Copy, Debug, PartialEq)]
enum SaveFault {
    Error,
    Hang,
}

struct FaultStore {
    inner: Arc<Local>,
    fault: SaveFault,
}

#[async_trait]
impl StateStore for FaultStore {
    async fn load(&self, t: &str) -> Result<Option<dse_core::traits::Checkpoint>> {
        StateStore::load(&*self.inner, t).await
    }
    async fn save_batch(&self, _: &[dse_core::traits::Checkpoint]) -> Result<()> {
        match self.fault {
            SaveFault::Error => Err(dse_core::Error::Backend("state store unavailable".into())),
            SaveFault::Hang => std::future::pending().await,
        }
    }
}

fn blocks_read(source: &RowIdSource) -> u64 {
    source
        .reads
        .lock()
        .unwrap()
        .iter()
        .map(|p| {
            let (l, h) = span(p);
            h - l
        })
        .sum()
}

/// Review rv-gss2 #1: attempt 1 finishes some ranges and dies; the shadow is dropped; attempt
/// 2 of the same job recreates the shadow and then dies or fails at every step before its new
/// record is stored (planning, saving) or never stores one (a plan over 512 splits). Attempt 3
/// must pair no old finished range with the new shadow: it reads everything.
#[tokio::test(start_paused = true)]
async fn a_recreated_shadow_never_pairs_with_older_progress() {
    #[derive(Debug)]
    enum Fault {
        Plan(PlanFault),
        Save(SaveFault),
        BigPlan,
    }
    let job_id = 42;
    for fault in [
        Fault::Plan(PlanFault::Error),
        Fault::Plan(PlanFault::Hang),
        Fault::Save(SaveFault::Error),
        Fault::Save(SaveFault::Hang),
        Fault::BigPlan,
    ] {
        let env = Env::new();
        env.run_and_kill(job_id, 1, 44).await;
        assert!(env.progress().await.unwrap().done_ranges() > 0, "{fault:?}");
        dse_engine::SwapTarget::drop_shadow(&*env.doris, TABLE)
            .await
            .unwrap();

        // Attempt 2: dies or fails right after the shadow is recreated.
        let hang = Arc::new(HangAfter {
            inner: Arc::clone(&env.doris),
            limit: 0,
            loads: AtomicUsize::new(0),
        });
        let (cfg, source): (FullJobConfig, Arc<dyn EngineSource>) = match fault {
            Fault::Plan(p) => (
                env.cfg(job_id, 2),
                Arc::new(FaultSource {
                    inner: env.source(job_id),
                    plan: p,
                }),
            ),
            Fault::Save(f) => (
                env.cfg_with(
                    job_id,
                    2,
                    Arc::new(FaultStore {
                        inner: Arc::clone(&env.coord),
                        fault: f,
                    }),
                ),
                env.source(job_id) as _,
            ),
            Fault::BigPlan => {
                // 640 one-block splits over the same rows: too big to record.
                let rows: Vec<(String, String)> = (0..SPLITS * BLOCKS)
                    .map(|b| (rid(b), format!("K{b:05}")))
                    .collect();
                let splits = (0..640u64)
                    .map(|i| {
                        let lo = i * SPLITS * BLOCKS / 640;
                        let hi = (i + 1) * SPLITS * BLOCKS / 640;
                        Split {
                            id: (job_id << 20) + i + 1,
                            job_id,
                            table: TABLE.into(),
                            partition: None,
                            payload: SplitPayload::RowId {
                                lower: Some(rid(lo)),
                                upper: Some(rid(hi)),
                            },
                            estimated_rows: Some(hi - lo),
                        }
                    })
                    .collect();
                let src = RowIdSource::new(
                    lot_schema(TABLE),
                    &rows,
                    SplitCuts::RowId,
                    Duration::from_micros(50),
                    10,
                )
                .with_plan(splits);
                (env.cfg(job_id, 2), Arc::new(src) as _)
            }
        };
        let attempt2 =
            tokio::time::timeout(Duration::from_secs(60), env.run(cfg, source, hang as _)).await;
        assert!(
            !matches!(attempt2, Ok(Ok(_))),
            "{fault:?}: attempt 2 must not finish"
        );

        // Attempt 3: a healthy rerun of the same job reads the whole snapshot.
        let source = env.source(job_id);
        let r = env
            .run(
                env.cfg(job_id, 3),
                Arc::clone(&source) as _,
                Arc::clone(&env.doris) as _,
            )
            .await;
        let r = r.unwrap_or_else(|e| panic!("{fault:?}: attempt 3 failed: {e}"));
        assert_eq!(blocks_read(&source), SPLITS * BLOCKS, "{fault:?}");
        assert_eq!(r.rows_written_to_shadow, SPLITS * BLOCKS, "{fault:?}");
        assert_eq!(
            lot_raw_v(&env.doris, TABLE).len(),
            (SPLITS * BLOCKS) as usize,
            "{fault:?}"
        );
    }
}

/// Review rv-gss2 #2: a worker whose token is below the stored record's (another worker took
/// the maintenance lease) is fenced: it neither raises its token nor keeps writing.
#[tokio::test(start_paused = true)]
async fn a_fenced_worker_stops() {
    // Fenced before it starts: the record was written with token 10.
    let env = Env::new();
    env.run_and_kill(51, 10, 44).await;
    let source = env.source(51);
    let r = env
        .run(
            env.cfg(51, 5),
            Arc::clone(&source) as _,
            Arc::clone(&env.doris) as _,
        )
        .await;
    assert!(
        matches!(r, Err(dse_core::Error::StaleToken)),
        "stale token must stop the job: {r:?}"
    );
    assert_eq!(env.doris.swaps_committed(), 0);
    assert!(
        source.reads.lock().unwrap().is_empty(),
        "a fenced worker reads nothing"
    );

    // Fenced while running: another worker writes the record with a higher token.
    let env = Env::new();
    struct Takeover {
        inner: Arc<FakeDoris>,
        coord: Arc<Local>,
        after: usize,
        loads: AtomicUsize,
    }
    #[async_trait]
    impl RawWriter for Takeover {
        async fn write_raw(&self, batch: &RawWriteBatch) -> Result<u64> {
            if self.loads.fetch_add(1, Ordering::SeqCst) == self.after {
                let key = dse_core::snapshot_progress_key(TABLE);
                let mut cp = StateStore::load(&*self.coord, &key).await?.unwrap();
                cp.token = 99;
                StateStore::save_batch(&*self.coord, &[cp]).await?;
            }
            self.inner.write_raw(batch).await
        }
    }
    let writer = Arc::new(Takeover {
        inner: Arc::clone(&env.doris),
        coord: Arc::clone(&env.coord),
        after: 4,
        loads: AtomicUsize::new(0),
    });
    let r = env
        .run(env.cfg(52, 1), env.source(52) as _, writer as _)
        .await;
    assert!(r.is_err(), "a fenced progress write must stop the job");
    assert_eq!(env.doris.swaps_committed(), 0);
}
