//! Oracle load budgets of one time-capture `CdcStreamJob` (Tier 0, `docs/load-safety.md`): a
//! counting source over `FakeOracle` and a manual clock. Each test runs in milliseconds.
//!
//! - An idle poll costs exactly one Oracle statement (the clock + `MAX(created_at)` probe).
//! - A busy poll costs one probe, one capped estimate and at most `MAX_SPLITS` range reads.
//! - A sweep with nothing late costs one bucket-count statement and no ROWID lists.
//! - A sweep that finds late rows costs one ROWID list per mismatched bucket (at most
//!   `MAX_BACKFILL_BUCKETS_PER_SWEEP`) and fetches in chunks of at most `BACKFILL_FETCH_CHUNK`
//!   ROWIDs; the Oracle reader binds them in fixed 16/64/256 shapes (`sql.rs` tests).
//! - Every range a statement covers is bounded (`max_span` for reads, the settle window for
//!   bucket counts, one bucket for ROWID lists).

use arrow::array::{Int64Array, StringArray};
use async_trait::async_trait;
use dse_coord_local::Local;
use dse_core::time_capture::{CdcCaptureMode, MAX_SPLITS, TimeCaptureConfig};
use dse_core::{RecordBatch, Result, Split};
use dse_engine::cdc::time_mode::{BACKFILL_FETCH_CHUNK, MAX_BACKFILL_BUCKETS_PER_SWEEP};
use dse_engine::testkit::lot_schema;
use dse_engine::{
    CdcStreamConfig, CdcStreamJob, DualApplyState, EngineSource, FakeDoris, FakeOracle,
    ManualClock, MemoryNotifier, PauseController, ShutdownSignal, TableSchema, TimeProbe,
    TimeRowidPage, WriteGate,
};
use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};
use std::time::Duration;

const T: &str = "lot_hist";
const START_MS: u64 = 1_700_000_000_000;

/// One time-capture statement the engine sent to the source.
#[derive(Debug, Clone, PartialEq, Eq)]
enum Stmt {
    Probe,
    Range {
        lo: i64,
        hi: i64,
    },
    Estimate {
        lo: i64,
        hi: i64,
    },
    Buckets {
        lo: i64,
        hi: i64,
    },
    Rowids {
        lo: i64,
        hi: i64,
        limit: usize,
    },
    Fetch {
        n: usize,
    },
    /// Any serial-mode call (must never happen for a time table).
    Serial,
}

enum ReadFault {
    SecondRange { reads: usize },
    InvalidOp,
    InvalidScn,
}

struct CountingSource {
    inner: Arc<FakeOracle>,
    log: Mutex<Vec<Stmt>>,
    fault: Mutex<Option<ReadFault>>,
    /// Report every ROWID list as over its limit (a bucket hotter than the backfill limit).
    truncate_rowids: std::sync::atomic::AtomicBool,
}

impl CountingSource {
    fn take(&self) -> Vec<Stmt> {
        std::mem::take(&mut *self.log.lock().unwrap())
    }
    fn push(&self, s: Stmt) {
        self.log.lock().unwrap().push(s);
    }
}

#[async_trait]
impl EngineSource for CountingSource {
    fn source_name(&self) -> &str {
        self.inner.source_name()
    }
    fn open_reader(&self) -> Box<dyn dse_core::traits::Source> {
        self.inner.open_reader()
    }
    async fn read_split_all(&self, split: &Split) -> Result<Vec<RecordBatch>> {
        self.push(Stmt::Serial);
        self.inner.read_split_all(split).await
    }
    async fn max_serial_id(&self, t: &str) -> Result<Option<u64>> {
        self.push(Stmt::Serial);
        self.inner.max_serial_id(t).await
    }
    async fn binary_search_serial_by_time(&self, t: &str, ms: i64) -> Result<Option<u64>> {
        self.push(Stmt::Serial);
        self.inner.binary_search_serial_by_time(t, ms).await
    }
    async fn max_watermark(&self, t: &str) -> Result<Option<i64>> {
        self.inner.max_watermark(t).await
    }
    async fn plan_snapshot_splits(&self, j: u64, t: &str, n: usize) -> Result<Vec<Split>> {
        self.inner.plan_snapshot_splits(j, t, n).await
    }
    async fn reconcile_cdc_distinct_count(&self, t: &str, a: u64, b: u64) -> Result<u64> {
        self.push(Stmt::Serial);
        self.inner.reconcile_cdc_distinct_count(t, a, b).await
    }
    fn current_time_ms(&self) -> i64 {
        self.inner.current_time_ms()
    }
    async fn time_probe(&self, t: &str) -> Result<TimeProbe> {
        self.push(Stmt::Probe);
        self.inner.time_probe(t).await
    }
    async fn read_time_range(&self, t: &str, lo: i64, hi: i64) -> Result<Vec<RecordBatch>> {
        self.push(Stmt::Range { lo, hi });
        let fault = {
            let mut state = self.fault.lock().unwrap();
            match state.as_mut() {
                Some(ReadFault::SecondRange { reads }) if *reads == 0 => {
                    *reads += 1;
                    None
                }
                Some(ReadFault::InvalidScn) => Some(ReadFault::InvalidScn),
                _ => state.take(),
            }
        };
        if matches!(fault, Some(ReadFault::SecondRange { .. })) {
            return Err(dse_core::Error::Backend(
                "test failure in subrange 2".into(),
            ));
        }
        let mut batches = self.inner.read_time_range(t, lo, hi).await?;
        if let Some(fault) = fault
            && let Some(batch) = batches.first_mut()
        {
            assert_eq!(batch.num_rows(), 2);
            let mut columns = batch.columns().to_vec();
            let schema = batch.schema();
            match fault {
                ReadFault::InvalidOp => {
                    columns[schema.index_of("OP_TYPE").unwrap()] =
                        Arc::new(StringArray::from(vec!["I", "bad"]));
                }
                ReadFault::InvalidScn => {
                    columns[schema.index_of("CDC_SCN").unwrap()] =
                        Arc::new(Int64Array::from(vec![1, i64::MAX]));
                }
                ReadFault::SecondRange { .. } => unreachable!(),
            }
            *batch = RecordBatch::try_new(schema, columns).unwrap();
        }
        Ok(batches)
    }
    async fn estimate_time_range(&self, t: &str, lo: i64, hi: i64, cap: u64) -> Result<u64> {
        self.push(Stmt::Estimate { lo, hi });
        self.inner.estimate_time_range(t, lo, hi, cap).await
    }
    async fn time_bucket_counts(&self, t: &str, lo: i64, hi: i64) -> Result<BTreeMap<i64, u64>> {
        self.push(Stmt::Buckets { lo, hi });
        self.inner.time_bucket_counts(t, lo, hi).await
    }
    async fn time_rowids(&self, t: &str, lo: i64, hi: i64, limit: usize) -> Result<TimeRowidPage> {
        self.push(Stmt::Rowids { lo, hi, limit });
        let mut page = self.inner.time_rowids(t, lo, hi, limit).await?;
        if self
            .truncate_rowids
            .load(std::sync::atomic::Ordering::Relaxed)
        {
            page.truncated = true;
        }
        Ok(page)
    }
    async fn read_time_rowids(&self, t: &str, rowids: &[String]) -> Result<Vec<RecordBatch>> {
        self.push(Stmt::Fetch { n: rowids.len() });
        self.inner.read_time_rowids(t, rowids).await
    }
}

fn tc_cfg() -> TimeCaptureConfig {
    TimeCaptureConfig {
        bucket: Duration::from_secs(60),
        // Longer than the 21 minutes the late transactions below stay open.
        settle_window: Duration::from_secs(1800),
        safety_lag: Duration::from_secs(2),
        max_span: Duration::from_secs(30),
        sweep_interval: Duration::from_secs(15),
    }
}

fn time_schema() -> Arc<TableSchema> {
    Arc::new(
        (*lot_schema(T))
            .clone()
            .with_capture_mode(CdcCaptureMode::Time),
    )
}

struct Harness {
    clock: Arc<ManualClock>,
    coord: Arc<Local>,
    oracle: Arc<FakeOracle>,
    source: Arc<CountingSource>,
    doris: Arc<FakeDoris>,
}

impl Harness {
    fn new() -> Self {
        let clock = Arc::new(ManualClock::new(START_MS));
        let oracle = FakeOracle::new("MFGA", Arc::clone(&clock) as _);
        oracle.create_table(time_schema());
        Self {
            coord: Arc::new(Local::new(Arc::clone(&clock) as _)),
            source: Arc::new(CountingSource {
                inner: Arc::clone(&oracle),
                log: Mutex::default(),
                fault: Mutex::default(),
                truncate_rowids: Default::default(),
            }),
            clock,
            oracle,
            doris: FakeDoris::new(),
        }
    }

    async fn start(&self) -> CdcStreamJob {
        self.start_with(time_schema(), None).await
    }

    async fn start_with(&self, schema: Arc<TableSchema>, split_size: Option<u64>) -> CdcStreamJob {
        let mut cfg = CdcStreamConfig::default_for(schema, "pod-1");
        if let Some(split_size) = split_size {
            cfg.parallel_split_size = split_size;
        }
        cfg.lease_ttl = Duration::from_secs(24 * 3600);
        cfg.trigger.max_wait = Duration::ZERO;
        cfg.checkpoint_interval = Duration::ZERO;
        cfg.time_capture = tc_cfg();
        let coord = &self.coord;
        let notifier = Arc::new(MemoryNotifier::new());
        let gate = WriteGate::new(
            Arc::clone(coord) as _,
            Arc::clone(coord) as _,
            Arc::clone(&notifier) as _,
            Arc::clone(&self.clock) as _,
            4,
            Duration::from_secs(30),
        );
        CdcStreamJob::start(
            cfg,
            Arc::clone(coord) as _,
            Arc::clone(&self.source) as _,
            Arc::clone(&self.doris) as _,
            Arc::clone(&self.doris) as _,
            Arc::clone(coord) as _,
            Arc::clone(coord) as _,
            gate,
            notifier as _,
            PauseController::new(),
            ShutdownSignal::new(),
            Arc::clone(&self.clock) as _,
            Arc::new(Mutex::new(DualApplyState::default())),
        )
        .await
        .unwrap()
        .unwrap()
    }

    /// Advance the clock by `step` and step once; the statements of that step.
    async fn step(&self, job: &mut CdcStreamJob, step: Duration) -> Vec<Stmt> {
        self.clock.advance(step);
        job.step_once(false).await.unwrap();
        self.source.take()
    }

    /// Run `total` in 1 s steps, returning every statement.
    async fn run(&self, job: &mut CdcStreamJob, total: Duration) -> Vec<Stmt> {
        let mut all = Vec::new();
        let mut t = Duration::ZERO;
        while t < total {
            all.extend(self.step(job, Duration::from_secs(1)).await);
            t += Duration::from_secs(1);
        }
        all
    }
}

fn count(stmts: &[Stmt], f: impl Fn(&Stmt) -> bool) -> usize {
    stmts.iter().filter(|s| f(s)).count()
}

/// Every statement covers a bounded range: reads `max_span`, bucket counts the settle window
/// plus one bucket, ROWID lists one bucket; fetches at most one chunk; no serial calls.
fn assert_shapes(stmts: &[Stmt]) {
    let c = tc_cfg();
    let us = |d: Duration| d.as_micros() as i64;
    for s in stmts {
        match *s {
            Stmt::Probe => {}
            Stmt::Range { lo, hi } | Stmt::Estimate { lo, hi } => {
                assert!(hi > lo && hi - lo <= us(c.max_span), "{s:?}");
            }
            Stmt::Buckets { lo, hi } => {
                assert!(hi - lo <= us(c.settle_window + c.bucket), "{s:?}");
            }
            Stmt::Rowids { lo, hi, limit } => {
                assert_eq!(hi - lo, us(c.bucket), "{s:?}");
                assert!(limit <= dse_engine::MAX_ROWID_RANGE_LIMIT, "{s:?}");
            }
            Stmt::Fetch { n } => assert!(n > 0 && n <= BACKFILL_FETCH_CHUNK, "{s:?}"),
            Stmt::Serial => panic!("a time-capture table sent a serial-mode statement"),
        }
    }
}

#[tokio::test]
async fn idle_poll_is_one_probe() {
    let h = Harness::new();
    let mut job = h.start().await;
    h.run(&mut job, Duration::from_secs(5)).await;
    // Between sweeps an idle poll is exactly the probe.
    for _ in 0..10 {
        let s = h.step(&mut job, Duration::from_millis(500)).await;
        assert_shapes(&s);
        let sweeps = count(&s, |x| matches!(x, Stmt::Buckets { .. }));
        assert_eq!(s.len(), 1 + sweeps, "idle poll: {s:?}");
        assert_eq!(s[0], Stmt::Probe);
    }
    // 60 s idle: 120 probes, one sweep per 15 s, nothing else.
    let mut s = Vec::new();
    for _ in 0..120 {
        s.extend(h.step(&mut job, Duration::from_millis(500)).await);
    }
    assert_shapes(&s);
    assert_eq!(count(&s, |x| *x == Stmt::Probe), 120);
    let sweeps = count(&s, |x| matches!(x, Stmt::Buckets { .. }));
    assert!((3..=5).contains(&sweeps), "{sweeps} sweeps in 60 s");
    assert_eq!(s.len(), 120 + sweeps, "{s:?}");
}

#[tokio::test]
async fn busy_poll_is_probe_estimate_and_bounded_reads() {
    let h = Harness::new();
    let mut job = h.start().await;
    h.run(&mut job, Duration::from_secs(3)).await;
    for i in 0..30 {
        h.oracle.insert(T, format!("L{i:03}"), i).unwrap();
        let s = h.step(&mut job, Duration::from_secs(1)).await;
        assert_shapes(&s);
        let fast: Vec<_> = s
            .iter()
            .filter(|x| {
                !matches!(
                    x,
                    Stmt::Buckets { .. } | Stmt::Rowids { .. } | Stmt::Fetch { .. }
                )
            })
            .collect();
        assert_eq!(fast[0], &Stmt::Probe, "{s:?}");
        assert!(
            count(&s, |x| matches!(x, Stmt::Estimate { .. })) <= 1,
            "{s:?}"
        );
        assert!(
            count(&s, |x| matches!(x, Stmt::Range { .. })) <= MAX_SPLITS,
            "{s:?}"
        );
    }
}

#[tokio::test]
async fn settled_sweep_is_one_bucket_count() {
    let h = Harness::new();
    let mut job = h.start().await;
    for i in 0..20 {
        h.oracle.insert(T, format!("L{i:03}"), i).unwrap();
        h.step(&mut job, Duration::from_secs(1)).await;
    }
    let s = h.run(&mut job, Duration::from_secs(120)).await;
    assert_shapes(&s);
    assert!(count(&s, |x| matches!(x, Stmt::Buckets { .. })) >= 6);
    assert_eq!(count(&s, |x| matches!(x, Stmt::Rowids { .. })), 0, "{s:?}");
    assert_eq!(count(&s, |x| matches!(x, Stmt::Fetch { .. })), 0, "{s:?}");
}

#[tokio::test]
async fn late_rows_cost_one_rowid_list_per_bucket_and_chunked_fetches() {
    let h = Harness::new();
    let mut job = h.start().await;
    h.run(&mut job, Duration::from_secs(3)).await;
    // 600 rows in one long transaction (one bucket), plus 20 single-row late transactions in
    // 20 different minutes: 21 mismatched buckets once they commit.
    let big = h.oracle.begin_tx(T);
    for i in 0..600 {
        h.oracle.tx_insert(big, format!("B{i:04}"), i).unwrap();
    }
    let mut small = Vec::new();
    for i in 0..20 {
        h.run(&mut job, Duration::from_secs(30)).await;
        let tx = h.oracle.begin_tx(T);
        h.oracle.tx_insert(tx, format!("S{i:03}"), i).unwrap();
        small.push(tx);
        h.run(&mut job, Duration::from_secs(30)).await;
    }
    h.oracle.commit_tx(big).unwrap();
    for tx in small {
        h.oracle.commit_tx(tx).unwrap();
    }
    // The first sweep after the commits: bounded ROWID lists and chunked fetches.
    let mut first = Vec::new();
    while count(&first, |x| matches!(x, Stmt::Buckets { .. })) == 0 {
        first = h.step(&mut job, Duration::from_secs(1)).await;
    }
    assert_shapes(&first);
    let lists = count(&first, |x| matches!(x, Stmt::Rowids { .. }));
    // 21 mismatched buckets: one sweep backfills at most 16 of them.
    assert_eq!(lists, MAX_BACKFILL_BUCKETS_PER_SWEEP, "{lists} lists");
    let fetched: usize = first
        .iter()
        .map(|x| if let Stmt::Fetch { n } = x { *n } else { 0 })
        .sum();
    assert!(fetched > 0);
    // Everything converges within a few sweeps, and every statement stays bounded.
    let rest = h.run(&mut job, Duration::from_secs(120)).await;
    assert_shapes(&rest);
    let raw = dse_engine::testkit::lot_raw_v(&h.doris, T);
    assert_eq!(raw.len(), 620);
    // A settled table goes back to one bucket count per sweep.
    let s = h.run(&mut job, Duration::from_secs(60)).await;
    assert_eq!(count(&s, |x| matches!(x, Stmt::Rowids { .. })), 0, "{s:?}");
}

/// Review TC-3: a bucket whose ROWID list is over the backfill limit cannot be settled by the
/// backfill (the reconcile is its safety net). Listing it again every sweep (up to 100,000
/// ROWIDs from Oracle per bucket per minute, for the whole settle window) is load without
/// progress: it is listed again only when its Oracle count changes.
#[tokio::test]
async fn truncated_bucket_is_not_relisted_until_its_count_changes() {
    let h = Harness::new();
    let mut job = h.start().await;
    h.run(&mut job, Duration::from_secs(3)).await;
    h.source
        .truncate_rowids
        .store(true, std::sync::atomic::Ordering::Relaxed);
    // Three long transactions write in the same minute and commit at different times.
    let txs: Vec<u64> = (1..=3)
        .map(|i| {
            let tx = h.oracle.begin_tx(T);
            h.oracle.tx_insert(tx, format!("LATE{i}"), i).unwrap();
            tx
        })
        .collect();
    h.run(&mut job, Duration::from_secs(90)).await;
    h.oracle.commit_tx(txs[0]).unwrap();
    // Ten sweeps: the bucket is listed once.
    let s = h.run(&mut job, Duration::from_secs(600)).await;
    assert_shapes(&s);
    assert_eq!(count(&s, |x| matches!(x, Stmt::Rowids { .. })), 1, "{s:?}");
    // A second late row in the same minute changes its count: listed once more.
    h.oracle.commit_tx(txs[1]).unwrap();
    let s = h.run(&mut job, Duration::from_secs(300)).await;
    assert_eq!(count(&s, |x| matches!(x, Stmt::Rowids { .. })), 1, "{s:?}");
    // The listing works again: the next count change settles the bucket.
    h.source
        .truncate_rowids
        .store(false, std::sync::atomic::Ordering::Relaxed);
    h.oracle.commit_tx(txs[2]).unwrap();
    h.run(&mut job, Duration::from_secs(120)).await;
    let raw = dse_engine::testkit::lot_raw_v(&h.doris, T);
    assert!(
        ["LATE1", "LATE2", "LATE3"]
            .iter()
            .all(|k| raw.contains_key(*k)),
        "{raw:?}"
    );
}

/// The hooks the pipeline's grouped probe uses: a quiet time table reports its fast-path
/// position and always wakes by itself for the next sweep (a late commit does not move
/// `MAX(created_at)`, so the sweep is never left to the probe); a new commit moves the probe's
/// answer past the position.
#[tokio::test]
async fn idle_time_job_reports_position_and_sweep_deadline() {
    use dse_engine::{ProbeMax, ProbePosition};
    let h = Harness::new();
    let mut job = h.start().await;
    h.run(&mut job, Duration::from_secs(5)).await;
    let Some(pos @ ProbePosition::Time { hw_ts_micros }) = job.probe_position() else {
        panic!("a quiet time table must report a time position");
    };
    // The sweep interval is 15 s: the job must ask to step again no later than that.
    let due = job.idle_wake_delay().expect("a sweep is scheduled");
    assert!(due <= tc_cfg().sweep_interval, "{due:?}");
    // Nothing newer than the position: no wake; a fresh commit: wake.
    assert!(!pos.is_behind(ProbeMax::Time(Some(hw_ts_micros))));
    assert!(!pos.is_behind(ProbeMax::Time(None)));
    h.clock.advance(Duration::from_secs(1));
    h.oracle.insert(T, "L_NEW", 1).unwrap();
    let max = h.oracle.time_probe(T).await.unwrap().max_created_micros;
    assert!(pos.is_behind(ProbeMax::Time(max)));
    // After the sweep deadline passes the delay is zero, whatever the probe says.
    h.clock.advance(Duration::from_secs(20));
    assert_eq!(job.idle_wake_delay(), Some(Duration::ZERO));
}

#[tokio::test]
async fn failed_time_range_retries_without_duplicate_rows_or_mismatched_columns() {
    for (fault, split_size) in [
        (ReadFault::SecondRange { reads: 0 }, 1),
        (ReadFault::InvalidOp, 10),
    ] {
        let h = Harness::new();
        let mut job = h.start_with(time_schema(), Some(split_size)).await;
        job.step_once(false).await.unwrap();
        h.clock.advance(Duration::from_secs(1));
        h.oracle.insert(T, "first", 11).unwrap();
        h.clock.advance(Duration::from_secs(20));
        h.oracle.insert(T, "second", 22).unwrap();
        h.clock.advance(Duration::from_secs(12));
        *h.source.fault.lock().unwrap() = Some(fault);

        let hw = job.time_capture_state().unwrap().hw_ts_micros;
        assert!(job.step_once(false).await.is_err());
        assert_eq!(job.time_capture_state().unwrap().hw_ts_micros, hw);
        assert!(h.doris.log_rows(T).is_empty());
        job.step_once(false).await.unwrap();

        assert_eq!(h.doris.log_rows(T).len(), 2);
        let live = dse_engine::testkit::lot_raw_v(&h.doris, T);
        assert_eq!(live["first"].value, 11);
        assert_eq!(live["second"].value, 22);
    }
}

#[tokio::test]
async fn invalid_time_scn_keeps_rows_pending_and_blocks_checkpoint() {
    let h = Harness::new();
    let mut schema = (*time_schema()).clone();
    schema.cdc.scn = Some("CDC_SCN".into());
    let schema = Arc::new(schema);
    h.oracle.set_schema(Arc::clone(&schema));
    let mut job = h.start_with(schema, Some(10)).await;
    job.step_once(false).await.unwrap();
    let hw = job.time_capture_state().unwrap().hw_ts_micros;
    h.clock.advance(Duration::from_secs(1));
    h.oracle.insert(T, "first", 11).unwrap();
    h.oracle.insert(T, "second", 22).unwrap();
    h.clock.advance(Duration::from_secs(5));
    *h.source.fault.lock().unwrap() = Some(ReadFault::InvalidScn);

    for _ in 0..2 {
        assert!(matches!(
            job.step_once(false).await,
            Err(dse_core::Error::InvalidInput(_) | dse_core::Error::Overflow)
        ));
        assert_eq!(job.time_capture_state().unwrap().hw_ts_micros, hw);
        assert!(h.doris.log_rows(T).is_empty());
    }
    let checkpoint = dse_core::traits::StateStore::load(h.coord.as_ref(), T)
        .await
        .unwrap()
        .unwrap();
    let saved = dse_engine::TableCheckpointState::from_json(&checkpoint.state).unwrap();
    assert_eq!(saved.time_capture.unwrap().hw_ts_micros, hw);
    let stmts = h.source.take();
    assert_eq!(
        count(&stmts, |s| matches!(s, Stmt::Range { .. })),
        1,
        "retained rows were validated again without rereading"
    );
}
