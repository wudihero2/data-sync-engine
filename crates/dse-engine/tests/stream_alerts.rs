//! Tier 0: alerts a `CdcStreamJob` raises by itself (review G06), on a manual clock.
//!
//! - DSE-002 once per hole that stays open past `hole_suspect_after` (a hole that shrinks is
//!   the same hole; a new hole is reported on its own).
//! - DSE-003 once when the coverage point falls behind `lag_alert_after`, again only after the
//!   lag dropped below half of it.

use dse_coord_local::Local;
use dse_engine::testkit::lot_schema;
use dse_engine::{
    CdcStepOutcome, CdcStreamConfig, CdcStreamJob, DualApplyState, FakeDoris, FakeOracle,
    ManualClock, MemoryNotifier, PauseController, ShutdownSignal, WriteGate,
};
use std::sync::{Arc, Mutex};
use std::time::Duration;

const T: &str = "lot_alerts";

struct Harness {
    clock: Arc<ManualClock>,
    oracle: Arc<FakeOracle>,
    notifier: Arc<MemoryNotifier>,
}

impl Harness {
    fn new() -> Self {
        let clock = Arc::new(ManualClock::new(1_700_000_000_000));
        let oracle = FakeOracle::new("MFGA", Arc::clone(&clock) as _);
        Self {
            clock,
            oracle,
            notifier: Arc::new(MemoryNotifier::new()),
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
        let doris = FakeDoris::new();
        let gate = WriteGate::new(
            Arc::clone(&coord) as _,
            Arc::clone(&coord) as _,
            Arc::clone(&self.notifier) as _,
            Arc::clone(&self.clock) as _,
            4,
            Duration::from_secs(30),
        );
        CdcStreamJob::start(
            cfg,
            Arc::clone(&coord) as _,
            Arc::clone(&self.oracle) as _,
            Arc::clone(&doris) as _,
            doris as _,
            Arc::clone(&coord) as _,
            Arc::clone(&coord) as _,
            gate,
            Arc::clone(&self.notifier) as _,
            PauseController::new(),
            ShutdownSignal::new(),
            Arc::clone(&self.clock) as _,
            Arc::new(Mutex::new(DualApplyState::default())),
        )
        .await
        .unwrap()
        .unwrap()
    }

    fn count(&self, code: &str) -> usize {
        let prefix = format!("[{code}] ");
        self.notifier
            .alerts()
            .iter()
            .filter(|(s, _)| s.starts_with(&prefix))
            .count()
    }
}

#[tokio::test(start_paused = true)]
async fn suspect_hole_alerts_once_per_hole() {
    let h = Harness::new();
    let mut cfg = h.cfg();
    cfg.lag_alert_after = None;
    let mut cdc = h.start(cfg).await;

    let tx = h.oracle.begin_tx(T);
    let open = h.oracle.tx_insert(tx, "LOT_OPEN", 1).unwrap();
    let tx2 = h.oracle.begin_tx(T);
    let late = h.oracle.tx_insert(tx2, "LOT_LATE", 2).unwrap();
    h.oracle.insert(T, "LOT_OK", 3).unwrap();
    cdc.step_once(false).await.unwrap();
    assert_eq!(cdc.open_holes(), vec![(open, late)]);
    assert_eq!(h.count("DSE-002"), 0);

    h.clock.advance(Duration::from_secs(3601));
    cdc.step_once(false).await.unwrap();
    assert_eq!(h.count("DSE-002"), 1);
    // The hole shrinks (the second transaction commits): still the same hole.
    h.oracle.commit_tx(tx2).unwrap();
    // Old holes are re-read every 15 minutes at most.
    for _ in 0..40 {
        h.clock.advance(Duration::from_secs(31));
        cdc.step_once(false).await.unwrap();
    }
    assert_eq!(cdc.open_holes(), vec![(open, open)]);
    assert_eq!(h.count("DSE-002"), 1);

    // A new hole is reported once it turns suspect.
    let tx3 = h.oracle.begin_tx(T);
    let second = h.oracle.tx_insert(tx3, "LOT_SECOND", 4).unwrap();
    h.oracle.insert(T, "LOT_OK2", 5).unwrap();
    cdc.step_once(false).await.unwrap();
    assert_eq!(cdc.open_holes(), vec![(open, open), (second, second)]);
    h.clock.advance(Duration::from_secs(3601));
    cdc.step_once(false).await.unwrap();
    assert_eq!(h.count("DSE-002"), 2);
    // Review rv-alerts 2: distinct holes have distinct subjects, so the worker's 5-minute
    // dedup on (code, table, subject) never drops the second hole.
    let subjects: Vec<String> = h
        .notifier
        .alerts()
        .into_iter()
        .map(|(s, _)| s)
        .filter(|s| s.starts_with("[DSE-002] "))
        .collect();
    assert_eq!(
        subjects,
        vec![
            format!("[DSE-002] CDC suspect hole: {T} ({open}..={late})"),
            format!("[DSE-002] CDC suspect hole: {T} ({second}..={second})"),
        ]
    );
    let last = h.notifier.alerts().last().unwrap().1.clone();
    assert!(last.contains(&format!("{second}..={second}")), "{last}");
    assert!(!last.contains(&format!("{open}..={open}")), "{last}");
    h.oracle.rollback_tx(tx).unwrap();
    h.oracle.rollback_tx(tx3).unwrap();
}

#[tokio::test(start_paused = true)]
async fn lag_alerts_once_per_excursion() {
    let h = Harness::new();
    let mut cfg = h.cfg();
    cfg.lag_alert_after = Some(Duration::from_secs(600));
    // Rows stay buffered (the coverage point stands still) until max_wait.
    cfg.trigger.max_wait = Duration::from_secs(700);
    let mut cdc = h.start(cfg).await;
    assert_eq!(cdc.step_once(false).await.unwrap(), CdcStepOutcome::Idle);
    assert!(cdc.coverage_ms().is_some());

    h.oracle.insert(T, "LOT_A", 1).unwrap();
    h.clock.advance(Duration::from_secs(601));
    assert_eq!(cdc.step_once(false).await.unwrap(), CdcStepOutcome::Idle);
    assert_eq!(h.count("DSE-003"), 1);
    h.clock.advance(Duration::from_secs(31));
    cdc.step_once(false).await.unwrap();
    assert_eq!(h.count("DSE-003"), 1, "deduplicated while still behind");

    // Flushed: the coverage point catches up and the alert re-arms.
    h.clock.advance(Duration::from_secs(100));
    assert!(matches!(
        cdc.step_once(false).await.unwrap(),
        CdcStepOutcome::Processed { .. }
    ));
    h.clock.advance(Duration::from_secs(31));
    cdc.step_once(false).await.unwrap();
    assert_eq!(h.count("DSE-003"), 1);

    h.oracle.insert(T, "LOT_B", 2).unwrap();
    h.clock.advance(Duration::from_secs(601));
    cdc.step_once(false).await.unwrap();
    assert_eq!(h.count("DSE-003"), 2);
    // Review rv-alerts 2: each excursion has its own subject, so the worker's dedup on
    // (code, table, subject) does not drop the second one.
    let subjects: Vec<String> = h
        .notifier
        .alerts()
        .into_iter()
        .map(|(s, _)| s)
        .filter(|s| s.starts_with("[DSE-003] "))
        .collect();
    assert_eq!(subjects.len(), 2);
    assert_ne!(subjects[0], subjects[1]);
}

/// Review rv-alerts 1: a permanent rolled-back hole is re-read only every 15 minutes once it
/// is suspect, which holds the coverage point back up to 15 minutes. That is not lag: a stream
/// that keeps up with new writes must not raise DSE-003 every 15 minutes.
#[tokio::test(start_paused = true)]
async fn permanent_rollback_hole_does_not_raise_lag_alerts() {
    let h = Harness::new();
    let mut cfg = h.cfg();
    cfg.lag_alert_after = Some(Duration::from_secs(600));
    let mut cdc = h.start(cfg).await;
    let tx = h.oracle.begin_tx(T);
    h.oracle.tx_insert(tx, "LOT_RB", 1).unwrap();
    h.oracle.insert(T, "LOT_OK", 2).unwrap();
    cdc.step_once(false).await.unwrap();
    h.oracle.rollback_tx(tx).unwrap();
    // Three hours of steady writes, one step every 31 s.
    for i in 0..350 {
        h.clock.advance(Duration::from_secs(31));
        h.oracle.insert(T, format!("LOT_N{i}"), 10 + i).unwrap();
        cdc.step_once(false).await.unwrap();
    }
    assert_eq!(
        cdc.open_holes().len(),
        1,
        "the rolled-back serial stays a hole"
    );
    assert_eq!(h.count("DSE-002"), 1);
    assert_eq!(h.count("DSE-003"), 0, "{:?}", h.notifier.alerts());
}
