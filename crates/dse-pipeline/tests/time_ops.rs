//! Operations on time-capture tables through the pipeline (docs/cdc-time-capture.md sections
//! 7.8 to 7.11), on FakeOracle + FakeDoris with a manual clock:
//!
//! - Reconcile writes the per-epoch `reconciled_through` watermark only over settled buckets,
//!   stops it before a queue row the stream missed and repairs that row by ROWID (bounded,
//!   audited);
//! - DataInit rebuilds raw from a snapshot while the stream runs, a transaction committing
//!   across the snapshot included;
//! - SwitchSource starts the new source with a fresh time-capture state one settle window back;
//! - a capture-configuration change restarts a running stream from its checkpoint.
//!
//! Tier 0: no sleeps on the manual clock except to let a concurrent runner progress.

mod support;

use async_trait::async_trait;
use dse_core::time_capture::MAX_TIME_REPAIR_ROWS;
use dse_core::{CdcCaptureMode, CdcCaptureSpec, Result};
use dse_engine::testkit::lot_schema;
use dse_engine::{FakeDoris, FakeOracle, ManualClock, TableSchema};
use dse_jobs::{
    CdcStreamParams, DataInitParams, ReconcileParams, ReplayParams, SwitchSourceParams,
};
use dse_pipeline::runners::{run_data_init, run_replay, run_switch_source};
use dse_pipeline::time_reconcile::{
    load_time_reconcile_watermark, load_time_repair_audit, run_reconcile_time,
};
use dse_pipeline::{CdcHandle, PipelineContext, ReconcileSides, TableConfigWatch, TableEntry};
use dse_reconcile::{FakeTimeSide, KeySide, TimeKeySide};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use support::{Cluster, CoordStores, T, diff};

const START_MS: u64 = 1_766_000_000_000;
const SEC: Duration = Duration::from_secs(1);

fn time_schema() -> Arc<TableSchema> {
    Arc::new(
        (*lot_schema(T))
            .clone()
            .with_capture_mode(CdcCaptureMode::Time),
    )
}

fn capture() -> CdcCaptureSpec {
    CdcCaptureSpec {
        mode: CdcCaptureMode::Time,
        settle_window_secs: Some(120),
        sweep_interval_secs: Some(5),
        safety_lag_ms: Some(1000),
        max_span_secs: Some(30),
        scn_column: None,
    }
}

/// Reconcile sides reading the fakes directly: queue rows `(created, ROWID)` and the log rows
/// of one epoch.
struct FakeSides {
    oracle: Mutex<Arc<FakeOracle>>,
    doris: Arc<FakeDoris>,
    calls: Mutex<u32>,
    /// Extra queue rows (never in the log) the Oracle side reports, split over the first two
    /// buckets after the oldest queue row.
    fake_missing: Mutex<usize>,
}

#[async_trait]
impl ReconcileSides for FakeSides {
    async fn sides(&self, _: &TableEntry, _: u32) -> Result<(Box<dyn KeySide>, Box<dyn KeySide>)> {
        panic!("a time-capture table never uses the serial reconcile")
    }

    async fn time_sides(
        &self,
        _: &TableEntry,
        epoch: u32,
    ) -> Result<(Box<dyn TimeKeySide>, Box<dyn TimeKeySide>)> {
        *self.calls.lock().unwrap() += 1;
        let oracle = self.oracle.lock().unwrap().clone();
        let mut queue: Vec<(i64, String)> = oracle
            .queue_rows(T)
            .into_iter()
            .map(|(created, rowid, _)| (created, rowid))
            .collect();
        let extra = *self.fake_missing.lock().unwrap();
        if let Some(first) = queue.iter().map(|q| q.0).min() {
            queue.extend((0..extra).map(|i| {
                let offset = if i % 2 == 0 { 0 } else { 60_000_000 };
                (first + offset, format!("FAKE{i:06}"))
            }));
        }
        let log = self
            .doris
            .log_rows(T)
            .into_iter()
            .filter(|r| r.epoch == epoch)
            .filter_map(|r| r.cdc_rowid.map(|id| (r.created_us, id)));
        Ok((
            Box::new(FakeTimeSide::new(queue)),
            Box::new(FakeTimeSide::new(log)),
        ))
    }
}

/// Re-registers the table with the configured capture (what the worker's re-bootstrap does),
/// or fails like a refused preflight.
struct TestWatch {
    configured: Mutex<CdcCaptureSpec>,
    fail: Mutex<bool>,
}

#[async_trait]
impl TableConfigWatch for TestWatch {
    async fn cdc_capture(&self, _: &str) -> Result<Option<CdcCaptureSpec>> {
        Ok(Some(self.configured.lock().unwrap().clone()))
    }

    async fn reload(&self, ctx: &PipelineContext, table: &str) -> Result<()> {
        if *self.fail.lock().unwrap() {
            return Err(dse_core::Error::InvalidInput("preflight failed".into()));
        }
        let mut e = ctx.table(table)?;
        e.cdc_capture = self.configured.lock().unwrap().clone();
        ctx.put_table(e)
    }
}

async fn repair_audit(w: &PipelineContext) -> Vec<dse_pipeline::time_reconcile::TimeRepairAudit> {
    load_time_repair_audit(w.control.config().as_ref(), T)
        .await
        .unwrap()
        .1
}

struct H {
    clock: Arc<ManualClock>,
    a: Arc<FakeOracle>,
    b: Arc<FakeOracle>,
    cluster: Cluster,
    sides: Arc<FakeSides>,
}

impl H {
    fn new() -> Self {
        let clock = Arc::new(ManualClock::new(START_MS));
        let a = FakeOracle::with_start_serial("MFGA", clock.clone(), 1);
        let b = FakeOracle::with_start_serial("MFGB", clock.clone(), 1);
        a.create_table(time_schema());
        b.create_table(time_schema());
        let mut cluster = Cluster::new(
            clock.clone(),
            CoordStores::local(clock.clone()),
            vec![a.clone(), b.clone()],
        );
        // The manual clock jumps: keep leases and gate slots alive across the jumps.
        cluster.settings.lease_ttl = Duration::from_secs(24 * 3600);
        // The write-gate drain deadline counts this clock too (`WriteGate::acquire_exclusive`),
        // and the tests advance it 1 s per step of a few real milliseconds. The default 5 s was
        // about 12 ms of real time, less than one 20 ms drain poll: a DataInit swap racing the
        // stream's applies on another worker failed with Busy unless its first poll found
        // every slot free. Ten minutes of this clock is a few real seconds; the wall bound
        // and each test's own step limit still end a stuck drain.
        cluster.settings.drain_timeout = Duration::from_secs(600);
        cluster.settings.config_watch_interval = Duration::ZERO;
        let sides = Arc::new(FakeSides {
            oracle: Mutex::new(a.clone()),
            doris: cluster.doris.clone(),
            calls: Mutex::new(0),
            fake_missing: Mutex::new(0),
        });
        Self {
            clock,
            a,
            b,
            cluster,
            sides,
        }
    }

    /// A worker with the table registered as a time-capture table on MFGA.
    fn worker(&self, id: &str) -> PipelineContext {
        let ctx = self
            .cluster
            .worker(id)
            .with_reconcile(self.sides.clone() as _);
        let mut e = ctx.table(T).unwrap();
        e.ddl.binding.schema = time_schema();
        e.cdc_capture = capture();
        ctx.put_table(e).unwrap();
        ctx
    }

    /// Run a time-mode reconcile while stepping the stream (a repair is queued with the stream
    /// owner, which serves it between steps).
    async fn reconcile_while_stepping(
        &self,
        w: &PipelineContext,
        s: &CdcHandle,
    ) -> dse_pipeline::time_reconcile::TimeReconcileOutcome {
        let w2 = w.clone();
        let task =
            tokio::spawn(async move { run_reconcile_time(&w2, T, &reconcile_params()).await });
        while !task.is_finished() {
            self.clock.advance(SEC);
            s.step().await.unwrap();
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
        task.await.unwrap().unwrap()
    }

    /// Change both sources the same way (the standby has the same changes).
    fn insert(&self, uk: &str, v: i64) {
        self.a.insert(T, uk, v).unwrap();
        self.b.insert(T, uk, v).unwrap();
    }

    fn update(&self, uk: &str, v: i64) {
        self.a.update(T, uk, uk, v).unwrap();
        self.b.update(T, uk, uk, v).unwrap();
    }

    /// Tick `step` and step the stream until `total` has passed.
    async fn run(&self, h: &CdcHandle, total: Duration, step: Duration) {
        let mut t = Duration::ZERO;
        while t < total {
            self.clock.advance(step);
            h.step().await.unwrap();
            t += step;
        }
    }

    fn assert_raw_matches(&self, src: &FakeOracle) {
        let d = diff(&src.rows(T), &self.cluster.raw_v());
        assert!(d.is_empty(), "raw_v differs from {}: {d:?}", src_name(src));
    }
}

fn src_name(s: &FakeOracle) -> String {
    dse_engine::EngineSource::source_name(s).to_string()
}

fn reconcile_params() -> ReconcileParams {
    ReconcileParams::default()
}

#[tokio::test]
async fn reconcile_watermark_covers_settled_buckets_and_repairs_a_missed_row() {
    let h = H::new();
    let w1 = h.worker("w1");
    let s = CdcHandle::start(&w1, T, CdcStreamParams::default(), 1)
        .await
        .unwrap();
    // Before anything settled there is nothing to compare and no watermark.
    let out = run_reconcile_time(&w1, T, &reconcile_params())
        .await
        .unwrap();
    assert_eq!(out.reconciled_through_micros, None, "{out:?}");
    for i in 0..20 {
        h.insert(&format!("K{i:02}"), i);
        h.run(&s, Duration::from_secs(15), SEC).await;
    }
    let out = run_reconcile_time(&w1, T, &reconcile_params())
        .await
        .unwrap();
    assert!(out.clean, "{out:?}");
    let through = out.reconciled_through_micros.expect("watermark");
    let cp = w1.checkpoint(T).await.unwrap();
    let st = cp.time_capture.as_ref().unwrap();
    assert!(
        through <= st.hw_ts_micros - 120_000_000,
        "never past hw - settle: {through} vs hw {}",
        st.hw_ts_micros
    );
    assert!(
        through > st.start_micros.unwrap(),
        "advanced from the start"
    );
    let (_, wm) = load_time_reconcile_watermark(w1.control.config().as_ref(), T)
        .await
        .unwrap();
    let wm = wm.unwrap();
    assert_eq!(
        (wm.epoch, wm.reconciled_through_micros),
        (cp.epoch, through)
    );
    assert_eq!(wm.reconciled_through_utc_micros, through, "UTC column");

    // A transaction stamps its queue row now and commits after the settle window: the stream
    // never sees it. The reconcile finds it, stops the watermark before its bucket and queues
    // a repair by ROWID with the stream owner.
    let tx = h.a.begin_tx(T);
    h.a.tx_insert(tx, "LOST", 1).unwrap();
    let lost_at = i64::try_from(dse_coord_local::Clock::now(&*h.clock).as_micros()).unwrap();
    h.run(&s, Duration::from_secs(200), SEC).await;
    h.a.commit_tx(tx).unwrap();
    h.run(&s, Duration::from_secs(200), SEC).await;
    assert!(
        !diff(&h.a.rows(T), &h.cluster.raw_v()).is_empty(),
        "raw lacks the lost row"
    );
    let out = h.reconcile_while_stepping(&w1, &s).await;
    assert_eq!((out.missing_rowids, out.repair_queued), (1, 1), "{out:?}");
    assert!(!out.clean && !out.repair_refused);
    let stopped = out.reconciled_through_micros.unwrap();
    assert!(
        stopped > through && stopped <= lost_at,
        "watermark {stopped} must stop at or before the missed row at {lost_at}"
    );
    let a = repair_audit(&w1).await;
    assert_eq!(a.len(), 1);
    assert_eq!((a[0].status.as_str(), a[0].missing), ("queued", 1));
    // The repair stays queued (and the reconcile blocked) until the stream wrote the row and
    // saved its checkpoint.
    let cp = w1.checkpoint(T).await.unwrap();
    if cp.time_capture.as_ref().unwrap().repair.is_some() {
        let blocked = run_reconcile_time(&w1, T, &reconcile_params())
            .await
            .unwrap();
        assert!(blocked.blocked_by.is_some(), "{blocked:?}");
        assert_eq!(blocked.reconciled_through_micros, Some(stopped));
    }
    h.run(&s, Duration::from_secs(30), SEC).await;
    let cp = w1.checkpoint(T).await.unwrap();
    let st = cp.time_capture.as_ref().unwrap();
    assert!(st.repair.is_none());
    let done = st.last_repair.unwrap();
    assert_eq!((done.requested, done.fetched, done.written), (1, 1, 1));
    // Applied as usual: raw has the row.
    h.assert_raw_matches(&h.a);
    // The next run audits the counts and moves the watermark past the repaired row.
    let again = run_reconcile_time(&w1, T, &reconcile_params())
        .await
        .unwrap();
    assert!(again.clean, "{again:?}");
    assert!(again.reconciled_through_micros.unwrap() > lost_at);
    let a = repair_audit(&w1).await;
    assert_eq!(
        (a[0].status.as_str(), a[0].fetched, a[0].written),
        ("written", Some(1), Some(1))
    );
    s.shutdown(&w1).await.unwrap();
}

/// GC-05: an `oracle_cdc` Replay of a time-capture table is refused up front (the queue
/// table has no SERIAL_ID), with or without an end, and the checkpoint is unchanged.
#[tokio::test]
async fn oracle_cdc_replay_of_a_time_table_is_refused() {
    let h = H::new();
    let w = h.worker("w1");
    let before = format!("{:?}", w.state.load(T).await.unwrap());
    for p in [
        dse_jobs::ReplayParams {
            from_serial: Some(1),
            ..Default::default()
        },
        dse_jobs::ReplayParams {
            from_serial: Some(1),
            to_serial: Some(5),
            log_only: true,
            ..Default::default()
        },
    ] {
        let e = dse_pipeline::runners::run_replay(&w, T, &p, 1)
            .await
            .unwrap_err();
        assert!(matches!(e, dse_core::Error::InvalidInput(_)), "{e}");
        assert!(e.to_string().contains("serial-capture tables only"), "{e}");
    }
    assert_eq!(format!("{:?}", w.state.load(T).await.unwrap()), before);
}

#[tokio::test]
async fn reconcile_refuses_to_repair_more_than_the_bound_and_alerts() {
    let h = H::new();
    let mut w1 = h.worker("w1");
    let alerts = Arc::new(dse_engine::MemoryNotifier::new());
    w1.notifier = alerts.clone();
    let s = CdcHandle::start(&w1, T, CdcStreamParams::default(), 1)
        .await
        .unwrap();
    h.insert("A", 1);
    h.run(&s, Duration::from_secs(30), SEC).await;
    // The reconcile Oracle side reports more missing rows than one repair may fetch.
    *h.sides.fake_missing.lock().unwrap() = MAX_TIME_REPAIR_ROWS + 1;
    h.run(&s, Duration::from_secs(200), SEC).await;
    let out = h.reconcile_while_stepping(&w1, &s).await;
    assert!(out.repair_refused && out.repair_queued == 0, "{out:?}");
    assert!(out.summary.contains("DataInit"), "{}", out.summary);
    let cp = w1.checkpoint(T).await.unwrap();
    assert!(cp.time_capture.as_ref().unwrap().repair.is_none());
    let (_, a) = load_time_repair_audit(w1.control.config().as_ref(), T)
        .await
        .unwrap();
    assert_eq!(a.last().unwrap().status, "too_many");
    assert_eq!(a.last().unwrap().missing, MAX_TIME_REPAIR_ROWS as u64 + 1);
    assert!(
        alerts
            .alerts()
            .iter()
            .any(|(subject, _)| subject.contains("needs DataInit")),
        "{:?}",
        alerts.alerts()
    );
    s.shutdown(&w1).await.unwrap();
}

#[tokio::test]
async fn reconcile_is_blocked_while_paused_and_compares_at_most_one_day() {
    let h = H::new();
    let w1 = h.worker("w1");
    let s = CdcHandle::start(&w1, T, CdcStreamParams::default(), 1)
        .await
        .unwrap();
    h.insert("A", 1);
    h.run(&s, Duration::from_secs(30), SEC).await;
    // Two days of quiet catch-up: one run compares one day, the next run the rest.
    h.run(&s, Duration::from_secs(2 * 86_400), Duration::from_secs(60))
        .await;
    let first = run_reconcile_time(&w1, T, &reconcile_params())
        .await
        .unwrap();
    let (lo, hi) = first.compared;
    assert!(
        hi - lo <= 86_400_000_000,
        "bounded span: {:?}",
        first.compared
    );
    let second = run_reconcile_time(&w1, T, &reconcile_params())
        .await
        .unwrap();
    assert!(second.reconciled_through_micros > first.reconciled_through_micros);
    // A paused table (DSE-013) is never reconciled.
    s.shutdown(&w1).await.unwrap();
    let mut cp = w1.checkpoint(T).await.unwrap();
    cp.time_capture.as_mut().unwrap().paused_reason =
        Some(dse_core::time_capture::PauseReason::RowsDeleted {
            bucket: 0,
            oracle: 0,
            ledger: 1,
        });
    w1.state
        .save_batch(&[dse_core::traits::Checkpoint {
            table: T.into(),
            token: u64::MAX,
            state: cp.to_json().unwrap(),
        }])
        .await
        .unwrap();
    let calls = *h.sides.calls.lock().unwrap();
    let blocked = run_reconcile_time(&w1, T, &reconcile_params())
        .await
        .unwrap();
    assert!(blocked.blocked_by.unwrap().contains("paused"));
    assert_eq!(*h.sides.calls.lock().unwrap(), calls, "nothing read");
}

#[tokio::test(flavor = "multi_thread")]
async fn data_init_of_a_time_table_under_writes_converges() {
    let h = H::new();
    let w1 = h.worker("w1");
    for i in 0..30 {
        h.insert(&format!("K{i:02}"), i);
    }
    let s = CdcHandle::start(&w1, T, CdcStreamParams::default(), 1)
        .await
        .unwrap();
    h.run(&s, Duration::from_secs(10), SEC).await;
    // The stream started one settle window back: rows older than that are not in raw yet.
    // A long transaction stays open across the snapshot.
    let long = h.a.begin_tx(T);
    h.a.tx_update(long, "K05", "K05", 5_000).unwrap();
    let w2 = h.worker("w2");
    let di =
        tokio::spawn(async move { run_data_init(&w2, T, &DataInitParams::default(), 7).await });
    let mut i = 0i64;
    while !di.is_finished() {
        i += 1;
        match i % 3 {
            0 => {
                let k = format!("K{:02}", i % 30);
                h.a.update(T, &k, &k, 1000 + i).unwrap();
            }
            1 => {
                h.a.insert(T, format!("N{i:03}"), i).unwrap();
            }
            _ => {
                let _ = h.a.delete(T, &format!("N{:03}", i - 1));
            }
        };
        if i == 5 {
            h.a.commit_tx(long).unwrap();
        }
        h.clock.advance(SEC);
        s.step().await.unwrap();
        tokio::time::sleep(Duration::from_millis(2)).await;
        assert!(i < 3000, "DataInit did not finish");
    }
    let out = di.await.unwrap().unwrap();
    assert_eq!((out.target, out.captured_serial), ("cdc", None));
    h.run(&s, Duration::from_secs(30), SEC).await;
    h.assert_raw_matches(&h.a);
    s.shutdown(&w1).await.unwrap();
}

#[tokio::test(flavor = "multi_thread")]
async fn switch_source_of_a_time_table_restarts_capture_on_the_new_source() {
    let h = H::new();
    let w1 = h.worker("w1");
    let s = CdcHandle::start(&w1, T, CdcStreamParams::default(), 1)
        .await
        .unwrap();
    for i in 0..10 {
        h.insert(&format!("K{i}"), i);
        h.run(&s, Duration::from_secs(5), SEC).await;
    }
    let before = w1.checkpoint(T).await.unwrap();
    let old_hw = before.time_capture.as_ref().unwrap().hw_ts_micros;
    // A transaction open on both sources across the switch.
    let (ta, tb) = (h.a.begin_tx(T), h.b.begin_tx(T));
    h.a.tx_update(ta, "K3", "K3", 333).unwrap();
    h.b.tx_update(tb, "K3", "K3", 333).unwrap();
    let w2 = h.worker("w2");
    let task = tokio::spawn(async move {
        run_switch_source(
            &w2,
            T,
            &SwitchSourceParams {
                target_source: Some("MFGB".into()),
                ..Default::default()
            },
            9,
        )
        .await
    });
    while !task.is_finished() {
        h.clock.advance(SEC);
        s.step().await.unwrap();
        tokio::time::sleep(Duration::from_millis(1)).await;
    }
    let out = task.await.unwrap().unwrap();
    assert_eq!((out.new_source.as_str(), out.new_epoch), ("MFGB", 1));
    let cp = w1.checkpoint(T).await.unwrap();
    assert_eq!((cp.source_name.as_str(), cp.epoch), ("MFGB", 1));
    let st = cp.time_capture.as_ref().unwrap();
    // The old stream kept stepping until the switch ran, so its hw then was at least
    // `old_hw`; the new capture starts one settle window before it (and before now).
    let now_us = i64::try_from(dse_coord_local::Clock::now(&*h.clock).as_micros()).unwrap();
    let start = st.start_micros.unwrap();
    assert!(
        start >= old_hw - 120_000_000 && start <= now_us - 120_000_000,
        "re-reads one settle window: start {start}, old hw {old_hw}, now {now_us}"
    );
    h.a.commit_tx(ta).unwrap();
    h.b.commit_tx(tb).unwrap();
    for i in 0..5 {
        h.update(&format!("K{i}"), 100 + i);
        h.insert(&format!("M{i}"), i);
        h.run(&s, Duration::from_secs(5), SEC).await;
    }
    h.run(&s, Duration::from_secs(60), SEC).await;
    h.assert_raw_matches(&h.b);
    // The new epoch has no reconcile watermark yet: the purge waits for a reconcile.
    let (_, wm) = load_time_reconcile_watermark(w1.control.config().as_ref(), T)
        .await
        .unwrap();
    assert!(wm.is_none_or(|w| w.epoch != 1));
    s.shutdown(&w1).await.unwrap();
}

#[tokio::test]
async fn switch_source_to_a_different_time_zone_is_refused() {
    let h = H::new();
    // The standby's queue table keeps CDC_CREATED_AT as a TZ-naive column in another zone.
    h.b.set_schema(Arc::new(
        (*time_schema())
            .clone()
            .with_created_at_tz(Some(chrono_tz::Asia::Taipei)),
    ));
    let w1 = h.worker("w1");
    let s = CdcHandle::start(&w1, T, CdcStreamParams::default(), 1)
        .await
        .unwrap();
    for i in 0..3 {
        h.insert(&format!("K{i}"), i);
        h.run(&s, Duration::from_secs(5), SEC).await;
    }
    let before = w1.checkpoint(T).await.unwrap();
    let w2 = h.worker("w2");
    let task = tokio::spawn(async move {
        run_switch_source(
            &w2,
            T,
            &SwitchSourceParams {
                target_source: Some("MFGB".into()),
                ..Default::default()
            },
            9,
        )
        .await
    });
    while !task.is_finished() {
        h.clock.advance(SEC);
        s.step().await.unwrap();
        tokio::time::sleep(Duration::from_millis(1)).await;
    }
    let err = task.await.unwrap().unwrap_err().to_string();
    assert!(
        err.contains("same zone and type") && err.contains("Asia/Taipei"),
        "{err}"
    );
    // Nothing moved: same source, epoch and capture state.
    let after = w1.checkpoint(T).await.unwrap();
    assert_eq!((after.source_name.as_str(), after.epoch), ("MFGA", 0));
    assert_eq!(
        after.time_capture.as_ref().unwrap().start_micros,
        before.time_capture.as_ref().unwrap().start_micros
    );
    s.shutdown(&w1).await.unwrap();
}

#[tokio::test]
async fn capture_change_restarts_the_running_stream_at_a_checkpoint() {
    let h = H::new();
    let watch = Arc::new(TestWatch {
        configured: Mutex::new(capture()),
        fail: Mutex::new(false),
    });
    let w1 = h.worker("w1").with_config_watch(watch.clone() as _);
    let s = CdcHandle::start(&w1, T, CdcStreamParams::default(), 1)
        .await
        .unwrap();
    for i in 0..5 {
        h.insert(&format!("K{i}"), i);
        h.run(&s, Duration::from_secs(5), SEC).await;
    }
    assert_eq!(s.config_restarts(), 0, "unchanged configuration");
    // A failed reload (preflight) keeps the stream running with the old configuration.
    *watch.fail.lock().unwrap() = true;
    watch.configured.lock().unwrap().sweep_interval_secs = Some(10);
    h.insert("F", 1);
    h.run(&s, Duration::from_secs(5), SEC).await;
    assert_eq!(s.config_restarts(), 0);
    assert_eq!(w1.table(T).unwrap().cdc_capture, capture());
    // Once the reload succeeds the stream restarts from its checkpoint with the new knobs.
    *watch.fail.lock().unwrap() = false;
    h.insert("G", 2);
    h.run(&s, Duration::from_secs(5), SEC).await;
    assert_eq!(s.config_restarts(), 1);
    assert_eq!(
        w1.table(T).unwrap().cdc_capture.sweep_interval_secs,
        Some(10)
    );
    for i in 0..5 {
        h.update(&format!("K{i}"), 50 + i);
        h.run(&s, Duration::from_secs(5), SEC).await;
    }
    h.run(&s, Duration::from_secs(30), SEC).await;
    assert_eq!(s.config_restarts(), 1, "one restart per change");
    h.assert_raw_matches(&h.a);
    s.shutdown(&w1).await.unwrap();
}

/// Applies a prepared source column type change through the real safe-point gate
/// (`dse_pipeline::schema_swap`), as the worker's watch does.
struct SourceChangeWatch {
    configured: CdcCaptureSpec,
    gate: dse_pipeline::schema_swap::SchemaSwapGate,
    applied: Mutex<u32>,
}

#[async_trait]
impl TableConfigWatch for SourceChangeWatch {
    async fn cdc_capture(&self, _: &str) -> Result<Option<CdcCaptureSpec>> {
        Ok(Some(self.configured.clone()))
    }

    async fn reload(&self, _: &PipelineContext, _: &str) -> Result<()> {
        Ok(())
    }

    async fn pending_source_change(&self, table: &str) -> Result<Option<Vec<String>>> {
        Ok(self.gate.pending_for_stream(table))
    }

    async fn apply_source_change(&self, _: &PipelineContext, table: &str) -> Result<bool> {
        let applied = &self.applied;
        Ok(matches!(
            self.gate
                .try_apply(table, true, |_| *applied.lock().unwrap() += 1),
            dse_pipeline::schema_swap::ApplyOutcome::Applied(_)
        ))
    }
}

fn swap_schema() -> dse_source_oracle::SourceSchema {
    use dse_source_oracle::metadata::ColumnMeta;
    use dse_source_oracle::types::OracleColumnType;
    let meta = dse_source_oracle::TableMeta {
        owner: "MFG".into(),
        table_name: "LOT".into(),
        is_view: false,
        is_iot: false,
        partitioned: false,
        columns: vec![ColumnMeta {
            name: "K".into(),
            oracle_type: OracleColumnType::NVarchar2 { char_len: 20 },
            nullable: false,
            column_id: 1,
        }],
        primary_key: vec!["K".into()],
        unique_keys: Vec::new(),
        indexes: Vec::new(),
        partitions: Vec::new(),
        stats: Default::default(),
    };
    dse_source_oracle::SourceSchema::from_table_meta(
        &meta,
        chrono_tz::UTC,
        &dse_source_oracle::SourceSchemaOptions::default(),
    )
    .unwrap()
}

/// Review rv-cursor3 M1: a bind family change prepared while the stream runs is not applied
/// under it (nor while a job of the table is in flight); the stream applies it at a safe point
/// (job stopped, then restarted from its checkpoint), once, and raw ends up exactly like the
/// source: no lost and no duplicated rows.
#[tokio::test]
async fn source_type_change_applies_at_a_stream_safe_point_without_lost_rows() {
    let h = H::new();
    let watch = Arc::new(SourceChangeWatch {
        configured: capture(),
        gate: dse_pipeline::schema_swap::SchemaSwapGate::default(),
        applied: Mutex::new(0),
    });
    let w1 = h.worker("w1").with_config_watch(watch.clone() as _);
    let s = CdcHandle::start(&w1, T, CdcStreamParams::default(), 1)
        .await
        .unwrap();
    let _stream = watch.gate.stream(T);
    for i in 0..5 {
        h.insert(&format!("K{i}"), i);
        h.run(&s, Duration::from_secs(5), SEC).await;
    }
    watch
        .gate
        .set_pending(T, swap_schema(), vec!["K: Varchar2 -> NVarchar2".into()]);
    // Not under the running stream from a job's start, and not while a job is in flight.
    assert_eq!(
        watch
            .gate
            .try_apply(T, false, |_| panic!("applied under a running stream")),
        dse_pipeline::schema_swap::ApplyOutcome::NotSafe
    );
    let job = watch.gate.job(T);
    for i in 5..8 {
        h.insert(&format!("K{i}"), i);
        h.run(&s, Duration::from_secs(5), SEC).await;
    }
    assert_eq!(s.source_change_restarts(), 0, "a job is in flight");
    assert_eq!(*watch.applied.lock().unwrap(), 0);
    drop(job);
    // The stream reaches its safe point: stop, apply, restart from the checkpoint.
    for i in 0..8 {
        h.update(&format!("K{i}"), 100 + i);
        h.run(&s, Duration::from_secs(5), SEC).await;
    }
    h.insert("Z", 9);
    h.run(&s, Duration::from_secs(30), SEC).await;
    assert_eq!(s.source_change_restarts(), 1, "one restart per change");
    assert_eq!(*watch.applied.lock().unwrap(), 1);
    assert_eq!(watch.gate.pending(T), None);
    h.assert_raw_matches(&h.a);
    s.shutdown(&w1).await.unwrap();
}

/// Review rv-cursor4 M1: a standby stream (another worker owns the lease, so it has no job)
/// and a paused stream hold the table's swap gate, but neither blocks a pending change: the
/// standby applies it at its next config watch without starting a job, the paused owner at a
/// stop/restart from its checkpoint. Afterwards a job start finds nothing pending (it runs),
/// and the owner's raw rows still match the source.
#[tokio::test]
async fn pending_source_change_on_a_standby_or_paused_stream_applies_and_frees_jobs() {
    use dse_pipeline::schema_swap::{ApplyOutcome, SchemaSwapGate};
    let h = H::new();
    // w2's stream starts first, then hands its lease over (stopped job, as after a lost
    // lease): it stays a standby whose steps are Idle while w1 owns the table.
    let standby_watch = Arc::new(SourceChangeWatch {
        configured: capture(),
        gate: SchemaSwapGate::default(),
        applied: Mutex::new(0),
    });
    let w2 = h.worker("w2").with_config_watch(standby_watch.clone() as _);
    let s2 = CdcHandle::start(&w2, T, CdcStreamParams::default(), 1)
        .await
        .unwrap();
    let _standby_stream = standby_watch.gate.stream(T);
    let job = s2.lock().await.take().unwrap();
    job.graceful_shutdown().await.unwrap();
    let owner_watch = Arc::new(SourceChangeWatch {
        configured: capture(),
        gate: SchemaSwapGate::default(),
        applied: Mutex::new(0),
    });
    let w1 = h.worker("w1").with_config_watch(owner_watch.clone() as _);
    let s1 = CdcHandle::start(&w1, T, CdcStreamParams::default(), 1)
        .await
        .unwrap();
    let _owner_stream = owner_watch.gate.stream(T);
    for i in 0..3 {
        h.insert(&format!("K{i}"), i);
        h.run(&s1, Duration::from_secs(5), SEC).await;
    }
    assert_eq!(s2.step().await.unwrap(), dse_engine::CdcStepOutcome::Idle);
    assert!(s2.lock().await.as_ref().is_none(), "w1 owns the lease");
    standby_watch
        .gate
        .set_pending(T, swap_schema(), vec!["K: Varchar2 -> NVarchar2".into()]);
    assert_eq!(
        standby_watch
            .gate
            .try_apply(T, false, |_| panic!("under a stream")),
        ApplyOutcome::NotSafe,
        "a job start alone cannot apply under the standby stream"
    );
    // One config-watch interval of standby steps (each returns Idle).
    for _ in 0..35 {
        h.clock.advance(SEC);
        assert_eq!(s2.step().await.unwrap(), dse_engine::CdcStepOutcome::Idle);
    }
    assert_eq!(*standby_watch.applied.lock().unwrap(), 1);
    assert_eq!(standby_watch.gate.pending(T), None);
    assert_eq!(s2.source_change_restarts(), 0, "no job to restart");
    assert!(
        s2.lock().await.as_ref().is_none(),
        "the standby took no lease"
    );
    assert_eq!(
        standby_watch
            .gate
            .try_apply(T, false, |_| panic!("nothing left")),
        ApplyOutcome::NothingPending,
        "the next job start runs"
    );

    // The owner, paused: its config watch still runs, so it applies at a safe point too.
    w1.pause.pause(T);
    owner_watch
        .gate
        .set_pending(T, swap_schema(), vec!["K: Varchar2 -> NVarchar2".into()]);
    h.insert("P", 7);
    h.run(&s1, Duration::from_secs(35), SEC).await;
    assert_eq!(*owner_watch.applied.lock().unwrap(), 1);
    assert_eq!(owner_watch.gate.pending(T), None);
    assert_eq!(s1.source_change_restarts(), 1);
    w1.pause.resume(T);
    for i in 0..3 {
        h.update(&format!("K{i}"), 40 + i);
        h.run(&s1, Duration::from_secs(5), SEC).await;
    }
    h.run(&s1, Duration::from_secs(30), SEC).await;
    h.assert_raw_matches(&h.a);
    s2.shutdown(&w2).await.unwrap();
    s1.shutdown(&w1).await.unwrap();
}

/// Oracle CDC Replay rewinds the serial stream; a time-capture table has no serials, so it is
/// refused with `InvalidInput` before any lease or Oracle read, and the checkpoint stays as it
/// was (review GC-05).
#[tokio::test]
async fn oracle_cdc_replay_of_a_time_table_is_refused_and_leaves_the_checkpoint() {
    let h = H::new();
    let w1 = h.worker("w1");
    let s = CdcHandle::start(&w1, T, CdcStreamParams::default(), 1)
        .await
        .unwrap();
    for i in 0..3 {
        h.insert(&format!("K{i}"), i);
        h.run(&s, Duration::from_secs(5), SEC).await;
    }
    let before = w1.checkpoint(T).await.unwrap().to_json().unwrap();
    let w2 = h.worker("w2");
    let requests = [
        ReplayParams {
            from_serial: Some(1),
            ..Default::default()
        },
        ReplayParams {
            from_time: chrono::DateTime::from_timestamp_millis(START_MS as i64),
            ..Default::default()
        },
        ReplayParams {
            from_serial: Some(1),
            extra: serde_json::json!({"mode": "oracle_cdc"}),
            ..Default::default()
        },
    ];
    for p in &requests {
        let err = run_replay(&w2, T, p, 9).await.unwrap_err();
        assert!(
            matches!(&err, dse_core::Error::InvalidInput(m) if m.contains("time-capture")),
            "{err:?}"
        );
    }
    // The stream did not step meanwhile: any change would be the replay's.
    let after = w1.checkpoint(T).await.unwrap().to_json().unwrap();
    assert_eq!(after, before);
    h.run(&s, Duration::from_secs(2), SEC).await;
    h.assert_raw_matches(&h.a);
    s.shutdown(&w1).await.unwrap();
}

/// Review rv-jobs2 #2: a DataInit waiting for the first time-capture checkpoint of a stream
/// that just started stops promptly when cancelled (not at the catch-up timeout).
#[tokio::test(flavor = "multi_thread")]
async fn data_init_cancelled_while_waiting_for_the_first_checkpoint_stops_promptly() {
    let h = H::new();
    let w1 = h.worker("w1");
    // Started but never stepped: the stream owns the table, no time-capture checkpoint yet.
    let s = CdcHandle::start(&w1, T, CdcStreamParams::default(), 1)
        .await
        .unwrap();
    let mut w2 = h.worker("w2");
    w2.settings.catchup_timeout = Duration::from_secs(3600);
    w2.settings.poll_interval = Duration::from_millis(10);
    let token = dse_core::CancelToken::new();
    let di = tokio::spawn(
        token
            .clone()
            .scope(async move { run_data_init(&w2, T, &DataInitParams::default(), 7).await }),
    );
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert!(
        !di.is_finished(),
        "DataInit did not wait for the checkpoint"
    );
    token.cancel("operator");
    let res = tokio::time::timeout(Duration::from_secs(5), di)
        .await
        .expect("the cancel was not seen while waiting")
        .unwrap();
    let err = res.unwrap_err();
    assert!(matches!(err, dse_core::Error::Cancelled(_)), "{err}");
    assert!(err.to_string().contains("time-capture checkpoint"), "{err}");
    s.shutdown(&w1).await.unwrap();
}
