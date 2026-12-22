//! Oracle load budgets of one `CdcStreamJob` (Tier 0, `docs/load-safety.md`): a counting
//! source over `FakeOracle`, a manual clock and Tokio virtual time. Each test runs in well
//! under a second of wall time.
//!
//! - Old holes are re-read less often (by age), but never dropped: a permanent hole costs
//!   about 125 re-reads in 2 hours instead of one per step, and a transaction that commits
//!   90 minutes late is still picked up.
//! - With `max_poll_serials = N` the tail asks the source for at most `N` serials, and a
//!   sequence jump wider than `N` still advances the stream.
//! - The byte trigger measures the polled Arrow buffers, so wide rows flush at `max_bytes`.

use async_trait::async_trait;
use dse_coord_local::Local;
use dse_core::{Result, Split, SplitPayload};
use dse_engine::testkit::{lot_raw_v, lot_row, lot_schema};
use dse_engine::{
    CdcStepOutcome, CdcStreamConfig, CdcStreamJob, DualApplyState, EngineSource, FakeDoris,
    FakeOracle, ManualClock, MemoryNotifier, PauseController, ShutdownSignal, WriteGate,
};
use std::sync::{Arc, Mutex};
use std::time::Duration;

const T: &str = "lot_hist";

/// Records every split read and `MAX(SERIAL_ID)` probe, then delegates to `FakeOracle`.
struct CountingSource {
    inner: Arc<FakeOracle>,
    reads: Mutex<Vec<SplitPayload>>,
    max_probes: Mutex<u64>,
}

impl CountingSource {
    fn new(inner: Arc<FakeOracle>) -> Arc<Self> {
        Arc::new(Self {
            inner,
            reads: Mutex::default(),
            max_probes: Mutex::default(),
        })
    }
    fn take_reads(&self) -> Vec<SplitPayload> {
        std::mem::take(&mut *self.reads.lock().unwrap())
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
    async fn read_split_all(&self, split: &Split) -> Result<Vec<dse_core::RecordBatch>> {
        self.reads.lock().unwrap().push(split.payload.clone());
        self.inner.read_split_all(split).await
    }
    async fn max_serial_id(&self, t: &str) -> Result<Option<u64>> {
        *self.max_probes.lock().unwrap() += 1;
        self.inner.max_serial_id(t).await
    }
    async fn binary_search_serial_by_time(&self, t: &str, ms: i64) -> Result<Option<u64>> {
        self.inner.binary_search_serial_by_time(t, ms).await
    }
    async fn max_watermark(&self, t: &str) -> Result<Option<i64>> {
        self.inner.max_watermark(t).await
    }
    async fn plan_snapshot_splits(&self, j: u64, t: &str, n: usize) -> Result<Vec<Split>> {
        self.inner.plan_snapshot_splits(j, t, n).await
    }
    async fn reconcile_cdc_distinct_count(&self, t: &str, a: u64, b: u64) -> Result<u64> {
        self.inner.reconcile_cdc_distinct_count(t, a, b).await
    }
    fn current_time_ms(&self) -> i64 {
        self.inner.current_time_ms()
    }
}

struct Harness {
    clock: Arc<ManualClock>,
    oracle: Arc<FakeOracle>,
    source: Arc<CountingSource>,
    doris: Arc<FakeDoris>,
}

impl Harness {
    fn new() -> Self {
        let clock = Arc::new(ManualClock::new(1_700_000_000_000));
        let oracle = FakeOracle::new("MFGA", Arc::clone(&clock) as _);
        Self {
            source: CountingSource::new(Arc::clone(&oracle)),
            clock,
            oracle,
            doris: FakeDoris::new(),
        }
    }

    fn cfg(&self) -> CdcStreamConfig {
        let mut cfg = CdcStreamConfig::default_for(lot_schema(T), "pod-1");
        cfg.lease_ttl = Duration::from_secs(24 * 3600);
        cfg.trigger.max_wait = Duration::ZERO;
        cfg
    }

    async fn start(&self, cfg: CdcStreamConfig) -> CdcStreamJob {
        let coord = Arc::new(Local::new(Arc::clone(&self.clock) as _));
        let notifier = Arc::new(MemoryNotifier::new());
        let gate = WriteGate::new(
            Arc::clone(&coord) as _,
            Arc::clone(&coord) as _,
            Arc::clone(&notifier) as _,
            Arc::clone(&self.clock) as _,
            4,
            Duration::from_secs(30),
        );
        CdcStreamJob::start(
            cfg,
            Arc::clone(&coord) as _,
            Arc::clone(&self.source) as _,
            Arc::clone(&self.doris) as _,
            Arc::clone(&self.doris) as _,
            Arc::clone(&coord) as _,
            Arc::clone(&coord) as _,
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
}

/// True when the read asks for any serial in `lo..=hi`.
fn reads_span(p: &SplitPayload, lo: u64, hi: u64) -> bool {
    match p {
        SplitPayload::Holes(ids) => ids.iter().any(|id| (lo..=hi).contains(id)),
        SplitPayload::Serial { lower, upper } => {
            lower.unwrap_or(0) <= hi && upper.is_none_or(|u| u > lo)
        }
        _ => false,
    }
}

/// One rolled-back serial and one transaction that commits 90 minutes late, stepped every
/// second for 2 hours. Load: the source is asked for the hole serials ~130 times, not 7,200.
/// Correctness: both holes stay tracked; the late commit (its hole is past
/// `hole_suspect_after`) is logged and applied within the 15-minute re-read interval; the
/// permanent hole is only suspect.
#[tokio::test(start_paused = true)]
async fn permanent_hole_rereads_back_off_and_the_hole_stays_tracked() {
    let h = Harness::new();
    let mut cdc = h.start(h.cfg()).await;

    let rolled_back = h.oracle.begin_tx(T);
    let ghost = h.oracle.tx_insert(rolled_back, "LOT_GHOST", 1).unwrap();
    h.oracle.rollback_tx(rolled_back).unwrap();
    let long_tx = h.oracle.begin_tx(T);
    let late = h.oracle.tx_insert(long_tx, "LOT_LATE", 2).unwrap();
    h.oracle.insert(T, "LOT_OK", 3).unwrap();
    cdc.step_once(false).await.unwrap();
    assert_eq!(cdc.open_holes(), vec![(ghost, late)]);
    h.source.take_reads();

    let mut hole_reads = 0usize;
    let mut late_applied_after = None;
    let tick = Duration::from_secs(1);
    for second in 1..=2 * 3600u64 {
        h.clock.advance(tick);
        if second == 90 * 60 {
            h.oracle.commit_tx(long_tx).unwrap();
        }
        cdc.step_once(false).await.unwrap();
        hole_reads += h
            .source
            .take_reads()
            .iter()
            .filter(|p| reads_span(p, ghost, late))
            .count();
        if late_applied_after.is_none() && lot_raw_v(&h.doris, T).contains_key("LOT_LATE") {
            late_applied_after = Some(second - 90 * 60);
        }
        // Never dropped: the rolled-back serial is open the whole time.
        assert!(
            cdc.open_holes()
                .iter()
                .any(|&(s, e)| s <= ghost && ghost <= e),
            "hole {ghost} dropped at {second} s"
        );
    }
    // 5 (< 5 s) + 28 (2 s) + 36 (15 s) + 50 (60 s) + 5 (15 min) = 124 per 2 h.
    assert!(
        hole_reads <= 130,
        "{hole_reads} hole reads in 2 h (one per step would be 7,200)"
    );
    let delay = late_applied_after.expect("late commit was never applied");
    assert!(
        delay <= 15 * 60,
        "late commit applied {delay} s after it committed"
    );
    assert_eq!(cdc.open_holes(), vec![(ghost, ghost)]);
    assert_eq!(cdc.suspect_holes(), vec![(ghost, ghost)]);
    assert_eq!(cdc.low_watermark(), ghost - 1);
    assert!(!lot_raw_v(&h.doris, T).contains_key("LOT_GHOST"));
    // The tail probe stays one MAX(SERIAL_ID) per step (stream idle backoff is the pipeline's).
    assert_eq!(*h.source.max_probes.lock().unwrap(), 2 * 3600 + 1);
}

/// `max_poll_serials = 500` over a 2,000-serial backlog: every tail read asks for at most
/// 500 serials (it used to ask for all 2,000 and keep 500), and the stream still catches up.
/// A sequence jump wider than the cap does not stall the tail.
#[tokio::test(start_paused = true)]
async fn cdc_tail_caps_the_source_range_and_never_stalls() {
    let h = Harness::new();
    let mut cfg = h.cfg();
    cfg.max_poll_serials = Some(500);
    cfg.parallel_split_threshold = 1_000_000;
    let mut cdc = h.start(cfg).await;
    for i in 0..2_000 {
        h.oracle.insert(T, format!("LOT_{i:05}"), i).unwrap();
    }
    let mut steps = 0;
    while cdc.high_watermark() < 2_000 {
        steps += 1;
        assert!(steps <= 4, "tail did not catch up in 4 steps");
        cdc.step_once(false).await.unwrap();
        for p in h.source.take_reads() {
            if let SplitPayload::Serial {
                lower: Some(lo),
                upper: Some(up),
            } = p
            {
                assert!(up - lo <= 500, "tail read asked for {lo}..{up}");
            }
        }
    }
    assert_eq!(steps, 4);
    assert_eq!(lot_raw_v(&h.doris, T).len(), 2_000);

    // A 10,000-serial sequence jump: the capped window is empty, so the tail reads up to
    // MAX(SERIAL_ID) once and moves on.
    h.oracle.jump_sequence(T, 10_000);
    let after = h.oracle.insert(T, "LOT_AFTER_JUMP", 1).unwrap();
    assert!(after > 2_000 + 500);
    cdc.step_once(false).await.unwrap();
    assert_eq!(cdc.high_watermark(), after);
    assert!(lot_raw_v(&h.doris, T).contains_key("LOT_AFTER_JUMP"));
    assert_eq!(cdc.open_holes(), vec![(2_001, after - 1)]);
}

/// The byte trigger uses the polled Arrow buffer size: 20 rows of 16 KiB flush at a 256 KiB
/// `max_bytes` even though the old estimate (128 bytes per row, 2.5 KiB) never would; 20
/// narrow rows stay buffered until the time trigger.
#[tokio::test(start_paused = true)]
async fn wide_rows_flush_at_real_arrow_bytes() {
    for wide in [true, false] {
        let h = Harness::new();
        let mut cfg = h.cfg();
        cfg.trigger.max_rows = 10_000;
        cfg.trigger.max_bytes = 256 * 1024;
        cfg.trigger.max_wait = Duration::from_secs(3600);
        let mut cdc = h.start(cfg).await;
        for i in 0..20u64 {
            let tx = h.oracle.begin_tx(T);
            let mut row = lot_row(&format!("LOT_{i:03}"), 1 + i as i64 * 4 + 1, 0, i);
            if wide {
                row[3] = dse_engine::Datum::Str("x".repeat(16 * 1024));
            }
            h.oracle.tx_insert_row(tx, row).unwrap();
            h.oracle.commit_tx(tx).unwrap();
        }
        let out = cdc.step_once(false).await.unwrap();
        if wide {
            assert!(
                matches!(
                    out,
                    CdcStepOutcome::Processed {
                        rows_logged: 20,
                        ..
                    }
                ),
                "{out:?}"
            );
            assert_eq!(lot_raw_v(&h.doris, T).len(), 20);
        } else {
            assert_eq!(out, CdcStepOutcome::Idle);
            assert!(lot_raw_v(&h.doris, T).is_empty());
            h.clock.advance(Duration::from_secs(3600));
            let out = cdc.step_once(false).await.unwrap();
            assert!(matches!(out, CdcStepOutcome::Processed { .. }), "{out:?}");
            assert_eq!(lot_raw_v(&h.doris, T).len(), 20);
        }
    }
}
