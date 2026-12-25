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
use dse_core::{Error, Result, Split, SplitPayload};
use dse_engine::testkit::{lot_raw_v, lot_row, lot_schema};
use dse_engine::{
    ApplyReceipt, ApplyRequest, CdcStepOutcome, CdcStreamConfig, CdcStreamJob, DualApplyState,
    EngineSource, FakeDoris, FakeOracle, LogBatch, LogSink, LogWriteReceipt, ManualClock,
    MemoryNotifier, PauseController, RawApplier, ShutdownSignal, WriteGate,
};
use std::collections::BTreeSet;
use std::sync::atomic::{AtomicUsize, Ordering};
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
        self.start_with(
            cfg,
            &coord,
            Arc::clone(&self.doris) as _,
            Arc::clone(&self.doris) as _,
        )
        .await
    }

    /// Start on a given coordination store (state survives a restart) with custom log and
    /// apply sinks over `self.doris`.
    async fn start_with(
        &self,
        cfg: CdcStreamConfig,
        coord: &Arc<Local>,
        log: Arc<dyn LogSink>,
        applier: Arc<dyn RawApplier>,
    ) -> CdcStreamJob {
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
            log,
            applier,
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

/// Records every apply range and can fail the next applies with Doris `MEM_LIMIT_EXCEEDED`
/// (or any other error) without touching raw.
struct RecordingApplier {
    inner: Arc<FakeDoris>,
    ranges: Mutex<Vec<(u64, u64)>>,
    oom_next: AtomicUsize,
    fail_all: std::sync::atomic::AtomicBool,
}

impl RecordingApplier {
    fn new(inner: Arc<FakeDoris>) -> Arc<Self> {
        Arc::new(Self {
            inner,
            ranges: Mutex::default(),
            oom_next: AtomicUsize::new(0),
            fail_all: Default::default(),
        })
    }
    fn take(&self) -> Vec<(u64, u64)> {
        std::mem::take(&mut *self.ranges.lock().unwrap())
    }
}

#[async_trait]
impl RawApplier for RecordingApplier {
    async fn apply_log_to_raw(&self, req: &ApplyRequest) -> Result<ApplyReceipt> {
        if self.fail_all.load(Ordering::SeqCst) {
            return Err(Error::Backend("FE unavailable".into()));
        }
        if self
            .oom_next
            .fetch_update(Ordering::SeqCst, Ordering::SeqCst, |v| v.checked_sub(1))
            .is_ok()
        {
            return Err(Error::Backend(
                "MEM_LIMIT_EXCEEDED: errCode = 2, detailMessage = query memory exceeded".into(),
            ));
        }
        self.ranges
            .lock()
            .unwrap()
            .push((req.batch_id_from, req.batch_id_to));
        self.inner.apply_log_to_raw(req).await
    }
}

/// Distinct log batches with an id in `from..=to`.
fn batches_in(doris: &FakeDoris, from: u64, to: u64) -> usize {
    doris
        .log_rows(T)
        .iter()
        .map(|r| r.batch_id)
        .filter(|b| (from..=to).contains(b))
        .collect::<BTreeSet<_>>()
        .len()
}

fn assert_raw_matches_oracle(h: &Harness) {
    let expected = h.oracle.rows(T);
    let actual: std::collections::BTreeMap<_, _> = h
        .doris
        .raw_v(T)
        .into_iter()
        .map(|(k, r)| (k, r.row))
        .collect();
    assert_eq!(actual, expected, "raw_v diverged from Oracle");
}

/// GA-L2: a backlog of 40 one-row batches is applied in chunks of at most
/// `apply_max_batches = 4` (one statement each), all in the same step; a `MEM_LIMIT_EXCEEDED`
/// on an apply halves the chunk to 2 batches, and clean applies grow it back. Raw ends equal
/// to Oracle.
#[tokio::test(start_paused = true)]
async fn apply_range_is_capped_and_halves_on_mem_limit() {
    let h = Harness::new();
    let applier = RecordingApplier::new(Arc::clone(&h.doris));
    let coord = Arc::new(Local::new(Arc::clone(&h.clock) as _));
    let mut cfg = h.cfg();
    (cfg.aimd_initial, cfg.aimd_floor, cfg.aimd_ceiling) = (1, 1, 1);
    cfg.apply_max_batches = 4;
    let mut cdc = h
        .start_with(
            cfg,
            &coord,
            Arc::clone(&h.doris) as _,
            Arc::clone(&applier) as _,
        )
        .await;

    for i in 0..40 {
        h.oracle.insert(T, format!("LOT_{i:03}"), i).unwrap();
    }
    cdc.step_once(false).await.unwrap();
    assert_eq!(
        cdc.applied_batch_id(),
        cdc.last_batch_id(),
        "caught up in one step"
    );
    let ranges = applier.take();
    assert_eq!(ranges.len(), 10, "40 batches in chunks of 4: {ranges:?}");
    for &(from, to) in &ranges {
        assert!(batches_in(&h.doris, from, to) <= 4, "{from}..={to}");
    }
    assert_raw_matches_oracle(&h);

    // An apply hits the Doris memory limit: nothing is lost, the range halves.
    for i in 40..80 {
        h.oracle
            .update(T, &format!("LOT_{:03}", i - 40), format!("LOT_{i:03}"), i)
            .unwrap();
    }
    applier.oom_next.store(1, Ordering::SeqCst);
    h.clock.advance(Duration::from_secs(1));
    cdc.step_once(false).await.unwrap();
    assert!(applier.take().is_empty(), "the OOM step applies nothing");
    assert!(cdc.applied_batch_id() < cdc.last_batch_id());
    let mut seen = Vec::new();
    for _ in 0..10 {
        h.clock.advance(Duration::from_secs(1));
        cdc.step_once(false).await.unwrap();
        seen.extend(applier.take());
        if cdc.applied_batch_id() == cdc.last_batch_id() {
            break;
        }
    }
    assert_eq!(cdc.applied_batch_id(), cdc.last_batch_id());
    let sizes: Vec<usize> = seen
        .iter()
        .map(|&(f, t)| batches_in(&h.doris, f, t))
        .collect();
    // 8 clean applies at 2 batches, then the cap is back to 4.
    let grow = dse_engine::cdc::APPLY_CAP_GROW_AFTER as usize;
    assert!(sizes[..grow].iter().all(|&n| n <= 2), "{sizes:?}");
    assert!(sizes[grow..].iter().all(|&n| n <= 4), "{sizes:?}");
    assert!(sizes[grow..].contains(&4), "cap grows back: {sizes:?}");
    assert_raw_matches_oracle(&h);
}

/// GA-L2 after a restart: the old owner logged 10 batches it could not apply; the checkpoint
/// carries the unapplied-batch list, so the new owner applies the backlog in chunks of at
/// most `apply_max_batches = 3` (no query against `log`) and catches up.
#[tokio::test(start_paused = true)]
async fn restarted_stream_applies_the_checkpointed_backlog_in_capped_chunks() {
    let h = Harness::new();
    let coord = Arc::new(Local::new(Arc::clone(&h.clock) as _));
    let failing = RecordingApplier::new(Arc::clone(&h.doris));
    failing.fail_all.store(true, Ordering::SeqCst);
    let mut cfg = h.cfg();
    (cfg.aimd_initial, cfg.aimd_floor, cfg.aimd_ceiling) = (1, 1, 1);
    cfg.apply_max_batches = 3;
    let mut cdc = h
        .start_with(
            cfg.clone(),
            &coord,
            Arc::clone(&h.doris) as _,
            Arc::clone(&failing) as _,
        )
        .await;
    for i in 0..10 {
        h.oracle.insert(T, format!("LOT_{i:03}"), i).unwrap();
        assert!(cdc.step_once(false).await.is_err());
        h.clock.advance(Duration::from_secs(30));
    }
    cdc.save_checkpoint_now().await.unwrap();
    assert_eq!(cdc.applied_batch_id(), 0);
    cdc.graceful_shutdown().await.unwrap();

    let applier = RecordingApplier::new(Arc::clone(&h.doris));
    let mut cdc = h
        .start_with(
            cfg,
            &coord,
            Arc::clone(&h.doris) as _,
            Arc::clone(&applier) as _,
        )
        .await;
    cdc.step_once(false).await.unwrap();
    assert_eq!(cdc.applied_batch_id(), cdc.last_batch_id());
    let ranges = applier.take();
    assert_eq!(ranges.len(), 4, "10 batches in chunks of 3: {ranges:?}");
    for &(from, to) in &ranges {
        assert!(batches_in(&h.doris, from, to) <= 3, "{from}..={to}");
    }
    assert_raw_matches_oracle(&h);
}

/// Answers like a group-commit `sync_mode` load whose response was lost: the rows are in
/// `log`, the caller sees an error (GA-L1).
struct LostAnswerLog {
    inner: Arc<FakeDoris>,
    calls: AtomicUsize,
}

#[async_trait]
impl LogSink for LostAnswerLog {
    async fn write_log(&self, batch: &LogBatch) -> Result<LogWriteReceipt> {
        let n = self.calls.fetch_add(1, Ordering::SeqCst);
        let receipt = self.inner.write_log(batch).await?;
        if n % 3 == 1 {
            return Err(Error::Backend("connection reset by peer".into()));
        }
        Ok(receipt)
    }
    async fn max_batch_id(&self, t: &str) -> Result<u64> {
        self.inner.max_batch_id(t).await
    }
    async fn max_serial_for_epoch(&self, t: &str, e: u32) -> Result<u64> {
        self.inner.max_serial_for_epoch(t, e).await
    }
    async fn batch_ids_since(&self, t: &str, since: i64) -> Result<Vec<u64>> {
        self.inner.batch_ids_since(t, since).await
    }
    async fn log_rowids_in_range(
        &self,
        t: &str,
        e: u32,
        lo: i64,
        hi: i64,
        limit: usize,
    ) -> Result<Vec<String>> {
        self.inner.log_rowids_in_range(t, e, lo, hi, limit).await
    }
}

/// GA-L1: a `group_commit = "sync"` log load has no label and no 2PC, so a load whose answer
/// is lost may still have committed. Every third load here commits and then fails; the
/// stream re-sends the rows under a new batch id. Inserts, updates (with key changes) and
/// deletes end exactly equal to Oracle: the duplicates carry the same `seq` and the apply
/// keeps one, and nothing is lost.
#[tokio::test(start_paused = true)]
async fn lost_sync_load_answers_resend_without_loss_or_corruption() {
    let h = Harness::new();
    let log = Arc::new(LostAnswerLog {
        inner: Arc::clone(&h.doris),
        calls: AtomicUsize::new(0),
    });
    let coord = Arc::new(Local::new(Arc::clone(&h.clock) as _));
    let mut cfg = h.cfg();
    (cfg.aimd_initial, cfg.aimd_floor, cfg.aimd_ceiling) = (3, 1, 3);
    let mut cdc = h
        .start_with(cfg, &coord, log.clone() as _, Arc::clone(&h.doris) as _)
        .await;
    let mut errors = 0;
    for round in 0..12i64 {
        for i in 0..5 {
            h.oracle
                .insert(T, format!("R{round}_{i}"), round * 10 + i)
                .unwrap();
        }
        if round > 0 {
            let p = round - 1;
            h.oracle
                .update(T, &format!("R{p}_0"), format!("R{p}_0"), 1_000 + round)
                .unwrap();
            h.oracle
                .update(T, &format!("R{p}_1"), format!("K{p}_1"), 2_000 + round)
                .unwrap();
            h.oracle.delete(T, &format!("R{p}_2")).unwrap();
        }
        for _ in 0..20 {
            h.clock.advance(Duration::from_millis(500));
            match cdc.step_once(false).await {
                Ok(_) => {}
                Err(_) => errors += 1,
            }
            if cdc.applied_batch_id() == cdc.last_batch_id() && cdc.open_holes().is_empty() {
                break;
            }
        }
    }
    for _ in 0..5 {
        h.clock.advance(Duration::from_secs(1));
        let _ = cdc.step_once(false).await;
    }
    assert!(errors > 0, "some loads lost their answer");
    let logged = h.doris.log_rows(T);
    let distinct: BTreeSet<_> = logged.iter().map(|r| (r.serial_id, r.op)).collect();
    assert!(
        logged.len() > distinct.len(),
        "the log holds re-sent duplicates"
    );
    assert_raw_matches_oracle(&h);
}

/// GA-L3: above the engine memory high-water mark the AIMD batch size halves before the next
/// log write; below it nothing changes.
#[tokio::test(start_paused = true)]
async fn engine_memory_pressure_halves_the_batch_size() {
    let h = Harness::new();
    let probe = Arc::new(dse_engine::memory::FixedMemoryProbe::default());
    let mut cfg = h.cfg();
    (cfg.aimd_initial, cfg.aimd_ceiling) = (100, 100);
    cfg.memory_probe = Some(probe.clone() as _);
    let mut cdc = h.start(cfg).await;
    probe.set(Some(0.5));
    h.oracle.insert(T, "A", 1).unwrap();
    cdc.step_once(false).await.unwrap();
    assert_eq!(cdc.batch_size(), 100);
    probe.set(Some(0.9));
    h.oracle.insert(T, "B", 2).unwrap();
    h.clock.advance(Duration::from_secs(1));
    cdc.step_once(false).await.unwrap();
    assert_eq!(cdc.batch_size(), 50);
    h.oracle.insert(T, "C", 3).unwrap();
    h.clock.advance(Duration::from_secs(1));
    cdc.step_once(false).await.unwrap();
    assert_eq!(cdc.batch_size(), 25);
    // No data to write: no shrink.
    h.clock.advance(Duration::from_secs(1));
    cdc.step_once(false).await.unwrap();
    assert_eq!(cdc.batch_size(), 25);
    assert_raw_matches_oracle(&h);
}
