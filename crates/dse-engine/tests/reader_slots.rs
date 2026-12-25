//! Reader slot handling of in-process snapshot readers (`ReaderRuntime::drain_pieces`) and
//! window readers (`drain_splits`) against fakes, on a paused clock (milliseconds of wall time):
//!
//! - a source that takes the `oracle:{source}` slot itself (the worker's bounded source) is not
//!   given a second slot by the readers: readers == limit finishes without waiting for any
//!   slot TTL (a lease never expires here: the coordination clock is manual);
//! - a shutdown stops a piece at its next step; a dropped drain releases its slots at once;
//! - a Full step is streamed into shadow in loads of at most `load_rows` rows.

use async_trait::async_trait;
use dse_coord_local::Local;
use dse_core::rowid::RowIdCoord;
use dse_core::traits::{ConcurrencyLimiter, WorkQueue};
use dse_core::{Error, Result, Split, SplitPayload};
use dse_engine::testkit::{RowIdSource, lot_raw_v, lot_schema};
use dse_engine::{
    FakeDoris, FullJob, FullJobConfig, GssConfig, GssScheduler, ManualClock, MemoryNotifier,
    RawWriteBatch, RawWriter, ReaderConcurrency, ReaderRuntime, ShutdownSignal, SplitCuts,
    SplitRetryPolicy, WriteGate,
};
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

const OBJ: u64 = 93_117;
const TABLE: &str = "slots";
const SLOT_TTL: Duration = Duration::from_secs(30);

fn rid(linear: u64, row: u64) -> String {
    let mut c = RowIdCoord::block_start(OBJ, linear);
    c.row = row;
    c.encode()
}

/// `n` splits of `blocks` blocks, one row per block.
fn plan(job_id: u64, n: u64, blocks: u64) -> (Vec<Split>, Vec<(String, String)>) {
    let rows = (0..n * blocks)
        .map(|b| (rid(b, 0), format!("K{b:05}")))
        .collect();
    let splits = (0..n)
        .map(|i| Split {
            id: (job_id << 20) + i + 1,
            job_id,
            table: TABLE.into(),
            partition: None,
            payload: SplitPayload::RowId {
                lower: Some(rid(i * blocks, 0)),
                upper: Some(rid((i + 1) * blocks, 0)),
            },
            estimated_rows: Some(blocks),
        })
        .collect();
    (splits, rows)
}

struct Env {
    clock: Arc<ManualClock>,
    coord: Arc<Local>,
}

impl Env {
    fn new() -> Self {
        let clock = Arc::new(ManualClock::new(1_700_000_000_000));
        let coord = Arc::new(Local::new(Arc::clone(&clock) as _));
        Self { clock, coord }
    }

    fn reader(&self, oracle_limit: usize, shutdown: ShutdownSignal) -> ReaderRuntime {
        ReaderRuntime::new(
            "worker",
            Arc::new(Local::new(Arc::clone(&self.clock) as _)) as _,
            Arc::clone(&self.coord) as _,
            ReaderConcurrency::for_endpoints("ROWID_FAKE", oracle_limit, "DORIS_MAIN", 4, SLOT_TTL),
            Duration::from_secs(10),
            shutdown,
        )
        .with_retry_policy(SplitRetryPolicy {
            split_attempts: 2,
            initial_backoff: Duration::from_millis(1),
            max_backoff: Duration::from_millis(2),
            max_waits: 5,
        })
    }

    /// Slots of `scope` free now (taken by a probe owner, up to `limit`).
    async fn free_slots(&self, scope: &str, limit: usize) -> usize {
        let mut n = 0;
        while n < limit
            && ConcurrencyLimiter::acquire(&*self.coord, scope, "probe", limit, SLOT_TTL)
                .await
                .unwrap()
                .is_some()
        {
            n += 1;
        }
        n
    }
}

fn full_cfg(job_id: u64, readers: usize, load_rows: usize) -> FullJobConfig {
    FullJobConfig {
        table: TABLE.into(),
        schema: lot_schema(TABLE),
        worker_id: "full-1".into(),
        job_id,
        epoch: 0,
        target_splits: readers,
        drain_timeout: Duration::from_secs(5),
        backup_retention: Duration::from_secs(3600),
        readers,
        snapshot_gss: true,
        fetch_rows: 10,
        load_rows,
        resume: None,
    }
}

/// Records the largest shadow load, then writes through.
struct Loads {
    inner: Arc<FakeDoris>,
    largest: AtomicUsize,
    loads: AtomicUsize,
}

#[async_trait]
impl RawWriter for Loads {
    async fn write_raw(&self, batch: &RawWriteBatch) -> Result<u64> {
        self.largest.fetch_max(batch.num_rows(), Ordering::SeqCst);
        self.loads.fetch_add(1, Ordering::SeqCst);
        self.inner.write_raw(batch).await
    }
}

async fn run_full(
    env: &Env,
    source: Arc<RowIdSource>,
    oracle_limit: usize,
    cfg: &FullJobConfig,
) -> (
    Result<dse_engine::FullJobResult>,
    Arc<Loads>,
    Arc<FakeDoris>,
) {
    let gate = WriteGate::new(
        Arc::clone(&env.coord) as _,
        Arc::clone(&env.coord) as _,
        Arc::new(MemoryNotifier::new()) as _,
        Arc::clone(&env.clock) as _,
        4,
        SLOT_TTL,
    );
    let doris = FakeDoris::new();
    let loads = Arc::new(Loads {
        inner: Arc::clone(&doris),
        largest: AtomicUsize::new(0),
        loads: AtomicUsize::new(0),
    });
    let reader = env.reader(oracle_limit, ShutdownSignal::new());
    let r = FullJob::run_to_completion(
        cfg,
        source as _,
        Arc::clone(&loads) as _,
        Arc::clone(&doris) as _,
        Arc::new(Local::new(Arc::clone(&env.clock) as _)) as _,
        &reader,
        &gate,
        env.clock.as_ref(),
    )
    .await;
    (r, loads, doris)
}

/// Review rv-gss #1: with the source taking `oracle:{source}` itself, readers == limit used to
/// hold every slot and wait for a second one until the slot TTL.
#[tokio::test(start_paused = true)]
async fn full_readers_equal_to_slot_limit_finish_without_waiting_for_slot_ttl() {
    for limit in [1usize, 2, 4] {
        let env = Env::new();
        let (splits, rows) = plan(3, 6, 200);
        let source = Arc::new(
            RowIdSource::new(
                lot_schema(TABLE),
                &rows,
                SplitCuts::RowId,
                Duration::from_micros(100),
                10,
            )
            .with_plan(splits)
            .with_oracle_gate(Arc::clone(&env.coord) as _, "worker", limit, SLOT_TTL),
        );
        let cfg = full_cfg(3, limit, 50);
        let started = tokio::time::Instant::now();
        let (r, _, doris) = tokio::time::timeout(
            SLOT_TTL / 2,
            run_full(&env, Arc::clone(&source), limit, &cfg),
        )
        .await
        .unwrap_or_else(|_| panic!("limit {limit}: readers waited for a slot TTL"));
        let r = r.unwrap();
        assert_eq!(r.rows_written_to_shadow, rows.len() as u64, "limit {limit}");
        assert_eq!(lot_raw_v(&doris, TABLE).len(), rows.len(), "limit {limit}");
        assert!(started.elapsed() < Duration::from_secs(5), "limit {limit}");
        assert_eq!(env.free_slots("oracle:ROWID_FAKE", limit).await, limit);
        assert_eq!(env.free_slots("doris:DORIS_MAIN", 4).await, 4);
    }
}

/// Review rv-gss #1 on the window path (`drain_splits`, BatchIncr rounds): one slot, the
/// handler takes it itself; the reader must not hold it around the handler.
#[tokio::test(start_paused = true)]
async fn window_reader_with_a_gated_source_takes_no_second_oracle_slot() {
    let env = Env::new();
    let queue = Arc::new(Local::new(Arc::clone(&env.clock) as _));
    let (splits, _) = plan(4, 3, 10);
    for s in &splits {
        WorkQueue::enqueue(&*queue, s.clone()).await.unwrap();
    }
    let reader = ReaderRuntime::new(
        "worker",
        Arc::clone(&queue) as _,
        Arc::clone(&env.coord) as _,
        ReaderConcurrency::for_endpoints("ROWID_FAKE", 1, "DORIS_MAIN", 4, SLOT_TTL),
        Duration::from_secs(10),
        ShutdownSignal::new(),
    )
    .with_source_gated_oracle(true);
    let ids: Vec<u64> = splits.iter().map(|s| s.id).collect();
    let coord = Arc::clone(&env.coord);
    let drain = reader
        .drain_splits("window", &ids, || {
            let coord = Arc::clone(&coord);
            move |_s: Split| async move {
                let Some(l) = ConcurrencyLimiter::acquire(
                    &*coord,
                    "oracle:ROWID_FAKE",
                    "worker",
                    1,
                    SLOT_TTL,
                )
                .await?
                else {
                    return Err(Error::Backend("oracle slot held by the reader".into()));
                };
                ConcurrencyLimiter::release(&*coord, &l).await?;
                Ok(1)
            }
        })
        .await;
    assert!(drain.failure.is_none(), "{:?}", drain.failure);
    assert_eq!(drain.completed.len(), 3);
}

fn one_big_piece() -> GssScheduler {
    let (splits, _) = plan(5, 1, 800);
    GssScheduler::new(splits, SplitCuts::RowId, GssConfig::for_readers(1, 10))
}

/// Review rv-gss #2: a shutdown is seen between the steps of a piece, not after all of them.
#[tokio::test(start_paused = true)]
async fn shutdown_mid_piece_stops_at_the_next_step() {
    let env = Env::new();
    let shutdown = ShutdownSignal::new();
    let reader = env.reader(2, shutdown.clone());
    let sched = one_big_piece();
    let steps = AtomicUsize::new(0);
    let drain = reader
        .drain_pieces("shutdown", &sched, 1, |_s: Split, _a: u32, _i: u32| {
            steps.fetch_add(1, Ordering::SeqCst);
            shutdown.request_shutdown();
            async { Ok(1) }
        })
        .await;
    assert_eq!(
        steps.load(Ordering::SeqCst),
        1,
        "steps read after the shutdown"
    );
    let e = drain
        .failure
        .expect("a shutdown fails the drain")
        .to_string();
    assert!(e.contains("shutdown"), "{e}");
    assert_eq!(env.free_slots("oracle:ROWID_FAKE", 2).await, 2);
    assert_eq!(env.free_slots("doris:DORIS_MAIN", 4).await, 4);
}

/// Review rv-gss #2: dropping a drain mid-step (an outer timeout, an aborted task) releases
/// the readers' slots at once, not at the slot TTL (which never comes on the manual clock).
#[tokio::test(start_paused = true)]
async fn dropped_drain_releases_its_slots_at_once() {
    let env = Env::new();
    let reader = env.reader(2, ShutdownSignal::new());
    let (splits, _) = plan(6, 2, 400);
    let sched = Arc::new(GssScheduler::new(
        splits,
        SplitCuts::RowId,
        GssConfig::for_readers(2, 10),
    ));
    let started = Arc::new(AtomicUsize::new(0));
    let task = {
        let (sched, started) = (Arc::clone(&sched), Arc::clone(&started));
        tokio::spawn(async move {
            reader
                .drain_pieces("dropped", &sched, 2, |_s: Split, _a: u32, _i: u32| {
                    started.fetch_add(1, Ordering::SeqCst);
                    std::future::pending::<Result<u64>>()
                })
                .await
        })
    };
    while started.load(Ordering::SeqCst) < 2 {
        tokio::time::sleep(Duration::from_millis(1)).await;
    }
    assert_eq!(
        env.free_slots("doris:DORIS_MAIN", 4).await,
        2,
        "readers hold slots"
    );
    task.abort();
    assert!(task.await.unwrap_err().is_cancelled());
    tokio::time::sleep(Duration::from_millis(1)).await;
    // The probe took 2 Doris slots above; the readers' 2 are free again.
    assert_eq!(env.free_slots("doris:DORIS_MAIN", 4).await, 2);
    assert_eq!(env.free_slots("oracle:ROWID_FAKE", 2).await, 2);
}

/// Review rv-gss #5: a Full step is streamed into shadow in loads of at most `load_rows` rows
/// (one unsteppable 1,000-row split was one 1,000-row load).
#[tokio::test(start_paused = true)]
async fn full_streams_each_step_in_bounded_loads() {
    let env = Env::new();
    let (splits, rows) = plan(7, 1, 1000);
    let source = Arc::new(
        RowIdSource::new(
            lot_schema(TABLE),
            &rows,
            SplitCuts::None,
            Duration::ZERO,
            10,
        )
        .with_plan(splits),
    );
    let cfg = full_cfg(7, 1, 64);
    let (r, loads, doris) = run_full(&env, source, 2, &cfg).await;
    assert_eq!(r.unwrap().rows_written_to_shadow, 1000);
    assert_eq!(lot_raw_v(&doris, TABLE).len(), 1000);
    let largest = loads.largest.load(Ordering::SeqCst);
    assert!(largest <= 64 + 10, "largest load {largest} rows");
    assert!(loads.loads.load(Ordering::SeqCst) >= 1000 / 74);
}

/// Review rv-jobs2 #1: a piece that fails after the job was cancelled is not retried (no more
/// Oracle reads); the drain ends as cancelled and the readers' slots are free.
#[tokio::test(start_paused = true)]
async fn cancel_during_a_failing_piece_sends_no_retry_read() {
    let env = Env::new();
    let token = dse_core::CancelToken::new();
    let reader = env
        .reader(2, ShutdownSignal::new())
        .with_cancel(token.clone());
    let sched = one_big_piece();
    let steps = AtomicUsize::new(0);
    let drain = reader
        .drain_pieces("cancel", &sched, 1, |_s: Split, _a: u32, _i: u32| {
            steps.fetch_add(1, Ordering::SeqCst);
            token.cancel("operator");
            async { Err(Error::Backend("transient oracle error".into())) }
        })
        .await;
    assert_eq!(steps.load(Ordering::SeqCst), 1, "retried after the cancel");
    let e = drain.failure.expect("a cancel fails the drain");
    assert!(matches!(e, Error::Cancelled(_)), "{e}");
    assert_eq!(env.free_slots("oracle:ROWID_FAKE", 2).await, 2);
    assert_eq!(env.free_slots("doris:DORIS_MAIN", 4).await, 4);
}
