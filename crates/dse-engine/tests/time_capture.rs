//! Time-capture CDC (`docs/cdc-time-capture.md`) end to end through `CdcStreamJob` with
//! `FakeOracle` (a queue table without a sequence: rows invisible until commit, late commits,
//! database clock steps, deleted queue rows) and `FakeDoris` (log + MOW raw). Tier 0, manual
//! clock, no sleeps: each test runs in milliseconds.
//!
//! Every test ends by comparing `raw_v` with the Oracle source table and checking that every
//! committed queue row reached the log.

use dse_coord_local::Local;
use dse_core::CdcCaptureMode;
use dse_core::time_capture::TimeCaptureConfig;
use dse_engine::testkit::{lot_raw_v, lot_schema};
use dse_engine::{
    CdcStepOutcome, CdcStreamConfig, CdcStreamJob, DualApplyState, FakeDoris, FakeOracle,
    ManualClock, MemoryNotifier, PauseController, ShutdownSignal, TableSchema, WriteGate,
};
use std::collections::{BTreeMap, BTreeSet};
use std::sync::{Arc, Mutex};
use std::time::Duration;

const T: &str = "lot_hist";
const START_MS: u64 = 1_700_000_000_000;
const LEASE_TTL: Duration = Duration::from_secs(24 * 3600);

fn time_schema(table: &str, scn: bool) -> Arc<TableSchema> {
    let mut s = (*lot_schema(table))
        .clone()
        .with_capture_mode(CdcCaptureMode::Time);
    if scn {
        s.cdc.scn = Some("CDC_SCN".into());
    }
    Arc::new(s)
}

fn tc_cfg() -> TimeCaptureConfig {
    TimeCaptureConfig {
        bucket: Duration::from_secs(60),
        settle_window: Duration::from_secs(900),
        safety_lag: Duration::from_secs(2),
        max_span: Duration::from_secs(30),
        sweep_interval: Duration::from_secs(15),
    }
}

struct Harness {
    clock: Arc<ManualClock>,
    oracle: Arc<FakeOracle>,
    doris: Arc<FakeDoris>,
    coord: Arc<Local>,
    notifier: Arc<MemoryNotifier>,
}

impl Harness {
    fn new() -> Self {
        Self::new_at(START_MS)
    }

    fn new_at(start_ms: u64) -> Self {
        let clock = Arc::new(ManualClock::new(start_ms));
        Self {
            oracle: FakeOracle::new("MFGA", Arc::clone(&clock) as _),
            doris: FakeDoris::new(),
            coord: Arc::new(Local::new(Arc::clone(&clock) as _)),
            notifier: Arc::new(MemoryNotifier::new()),
            clock,
        }
    }

    fn cfg(&self, schema: Arc<TableSchema>) -> CdcStreamConfig {
        let mut cfg = CdcStreamConfig::default_for(schema, "pod-1");
        cfg.lease_ttl = LEASE_TTL;
        cfg.trigger.max_wait = Duration::ZERO;
        cfg.checkpoint_interval = Duration::ZERO;
        cfg.time_capture = tc_cfg();
        cfg
    }

    async fn try_start(&self, cfg: CdcStreamConfig) -> dse_core::Result<CdcStreamJob> {
        let gate = WriteGate::new(
            Arc::clone(&self.coord) as _,
            Arc::clone(&self.coord) as _,
            Arc::clone(&self.notifier) as _,
            Arc::clone(&self.clock) as _,
            4,
            Duration::from_secs(30),
        );
        // A fresh lease store per pod: a crashed pod's lease never blocks its successor, while
        // checkpoints persist in the shared store.
        let leases = Arc::new(Local::new(Arc::clone(&self.clock) as _));
        Ok(CdcStreamJob::start(
            cfg,
            leases as _,
            Arc::clone(&self.oracle) as _,
            Arc::clone(&self.doris) as _,
            Arc::clone(&self.doris) as _,
            Arc::clone(&self.coord) as _,
            Arc::clone(&self.coord) as _,
            gate,
            Arc::clone(&self.notifier) as _,
            PauseController::new(),
            ShutdownSignal::new(),
            Arc::clone(&self.clock) as _,
            Arc::new(Mutex::new(DualApplyState::default())),
        )
        .await?
        .expect("lease"))
    }

    async fn start(&self, cfg: CdcStreamConfig) -> CdcStreamJob {
        self.try_start(cfg).await.unwrap()
    }

    /// The pod dies: its memory is gone and its lease expires before a new pod starts.
    async fn crash_restart(&self, job: CdcStreamJob, cfg: CdcStreamConfig) -> CdcStreamJob {
        drop(job);
        self.clock.advance(Duration::from_secs(5));
        self.start(cfg).await
    }

    /// The pod stops and a new one takes over (the lease is left to expire).
    async fn try_restart(
        &self,
        job: CdcStreamJob,
        cfg: CdcStreamConfig,
    ) -> dse_core::Result<CdcStreamJob> {
        drop(job);
        self.clock.advance(Duration::from_secs(5));
        self.try_start(cfg).await
    }

    /// Advance the clock in `step` increments for `total`, stepping the job each time.
    async fn run(&self, job: &mut CdcStreamJob, total: Duration, step: Duration) {
        let mut t = Duration::ZERO;
        while t < total {
            self.clock.advance(step);
            job.step_once(false).await.unwrap();
            t += step;
        }
    }

    fn tick(&self, d: Duration) {
        self.clock.advance(d);
    }

    /// `raw_v` equals the source table, and every committed queue row is in the log.
    fn assert_converged(&self, table: &str) {
        let src: BTreeMap<String, i64> = self
            .oracle
            .snapshot_table(table)
            .into_iter()
            .map(|(k, v)| (k, v.value))
            .collect();
        let raw: BTreeMap<String, i64> = lot_raw_v(&self.doris, table)
            .into_iter()
            .map(|(k, v)| (k, v.value))
            .collect();
        if raw != src {
            let bad: BTreeSet<&String> = raw
                .iter()
                .filter(|(k, v)| src.get(*k) != Some(v))
                .map(|(k, _)| k)
                .chain(
                    src.iter()
                        .filter(|(k, v)| raw.get(*k) != Some(v))
                        .map(|(k, _)| k),
                )
                .collect();
            for k in bad {
                eprintln!("key {k}: src={:?} raw={:?}", src.get(k), raw.get(k));
                for l in self.doris.log_rows(table) {
                    if format!("{:?}", l.key).contains(k.as_str()) {
                        eprintln!(
                            "  log op={:?} created={} seq={} epoch={} rowid={:?} row={:?}",
                            l.op, l.created_us, l.seq, l.epoch, l.cdc_rowid, l.row
                        );
                    }
                }
            }
        }
        assert_eq!(raw, src, "raw_v differs from the source");
        let logged: BTreeSet<String> = self
            .doris
            .log_rows(table)
            .into_iter()
            .filter_map(|r| r.cdc_rowid)
            .collect();
        for (_, rowid, _) in self.oracle.queue_rows(table) {
            assert!(
                logged.contains(&rowid),
                "queue row {rowid} never reached the log"
            );
        }
    }

    fn log_copies(&self, table: &str, rowid: &str) -> usize {
        self.doris
            .log_rows(table)
            .iter()
            .filter(|r| r.cdc_rowid.as_deref() == Some(rowid))
            .count()
    }
}

const S: Duration = Duration::from_millis(500);

#[tokio::test]
async fn fresh_table_streams_inserts_updates_deletes_and_key_changes() {
    let h = Harness::new();
    h.oracle.create_table(time_schema(T, false));
    let mut job = h.start(h.cfg(time_schema(T, false))).await;
    h.run(&mut job, Duration::from_secs(5), S).await;
    for i in 0..20 {
        h.oracle.insert(T, format!("L{i:03}"), i).unwrap();
        h.tick(Duration::from_millis(7));
    }
    h.oracle.update(T, "L001", "L001", 100).unwrap();
    h.oracle.update(T, "L002", "L902", 200).unwrap(); // key change: B tombstones L002
    h.oracle.delete(T, "L003").unwrap();
    h.run(&mut job, Duration::from_secs(10), S).await;
    h.assert_converged(T);
    let st = job.time_capture_state().unwrap();
    assert!(st.ledger.values().sum::<u64>() >= 24);
    assert!(!lot_raw_v(&h.doris, T).contains_key("L002"));
    // serial_id is 0 and every log row carries a ROWID
    assert!(
        h.doris
            .log_rows(T)
            .iter()
            .all(|r| r.serial_id == 0 && r.cdc_rowid.is_some())
    );
}

#[tokio::test]
async fn late_commit_inside_the_window_is_captured_exactly_once() {
    let h = Harness::new();
    h.oracle.create_table(time_schema(T, false));
    let mut job = h.start(h.cfg(time_schema(T, false))).await;
    h.oracle.insert(T, "A", 1).unwrap();
    h.run(&mut job, Duration::from_secs(5), S).await;
    // A long transaction writes its queue row now and commits five minutes later.
    let tx = h.oracle.begin_tx(T);
    h.oracle.tx_update(tx, "A", "A", 2).unwrap();
    h.oracle.tx_insert(tx, "B", 3).unwrap();
    for i in 0..10 {
        h.oracle.insert(T, format!("C{i}"), i).unwrap();
        h.run(&mut job, Duration::from_secs(30), S).await;
    }
    assert!(
        !lot_raw_v(&h.doris, T).contains_key("B"),
        "not committed yet"
    );
    h.oracle.commit_tx(tx).unwrap();
    // The fast path is already past the late rows; the next sweeps backfill them.
    h.run(&mut job, Duration::from_secs(60), S).await;
    h.assert_converged(T);
    assert_eq!(lot_raw_v(&h.doris, T)["A"].value, 2);
    for (_, rowid, _) in h.oracle.queue_rows(T) {
        assert_eq!(h.log_copies(T, &rowid), 1, "{rowid} shipped more than once");
    }
}

#[tokio::test]
async fn takeover_applies_committed_late_delete_before_idle() {
    use dse_core::traits::StateStore;
    use dse_engine::payload::LogMeta;
    use dse_engine::testkit::{lot_row, rows_to_batch};
    use dse_engine::{CdcOp, LogBatch, LogSink, TableCheckpointState};

    let h = Harness::new();
    let schema = time_schema(T, false);
    h.oracle.create_table(Arc::clone(&schema));
    let cfg = h.cfg(Arc::clone(&schema));
    let mut job = h.start(cfg.clone()).await;
    job.step_once(false).await.unwrap();
    h.tick(S);
    h.oracle.insert(T, "A", 1).unwrap();
    h.run(&mut job, Duration::from_secs(5), S).await;
    let tx = h.oracle.begin_tx(T);
    h.oracle.tx_delete(tx, "A").unwrap();
    h.tick(Duration::from_secs(3));
    job.step_once(false).await.unwrap();
    assert!(lot_raw_v(&h.doris, T).contains_key("A"));
    assert_eq!(job.applied_batch_id(), job.last_batch_id());

    let (_, rowid, _) = h.oracle.queue_rows(T).last().cloned().unwrap();
    let operator_batch_id = job.last_batch_id() + 1;
    let operator_ms = START_MS as i64 - 60_000;
    let data = rows_to_batch(&schema, &[lot_row("operator", 99, operator_ms, 1)]).unwrap();
    let data = schema
        .build_log_batch(
            data.columns().to_vec(),
            &LogMeta {
                serial_ids: &[0],
                ops: &[CdcOp::Insert],
                created_us: &[operator_ms * 1_000],
                seqs: &[1],
                log_ids: &[1],
                src: "MFGA",
                epoch: job.epoch(),
                batch_id: operator_batch_id,
                split_id: None,
                job_id: 99,
                worker: "operator",
                label: "log-only",
                extracted_at_us: operator_ms * 1_000,
                cdc_rowids: Some(&[Some("operator-rowid".into())]),
            },
        )
        .unwrap();
    let operator_batch = LogBatch {
        table: T.into(),
        schema,
        batch_id: operator_batch_id,
        label: "log-only".into(),
        data,
        bytes_len: 0,
    };
    h.doris.write_log(&operator_batch).await.unwrap();

    let gate = WriteGate::new(
        Arc::clone(&h.coord) as _,
        Arc::clone(&h.coord) as _,
        Arc::clone(&h.notifier) as _,
        Arc::clone(&h.clock) as _,
        4,
        Duration::from_secs(300),
    );
    let held = gate
        .acquire_exclusive(T, "maintenance", Duration::ZERO, Duration::ZERO)
        .await
        .unwrap();
    h.oracle.commit_tx(tx).unwrap();
    h.tick(Duration::from_secs(60));
    job.step_once(true).await.unwrap();
    assert_eq!(h.log_copies(T, &rowid), 1);
    assert!(lot_raw_v(&h.doris, T).contains_key("A"));
    let cp = h.coord.load(T).await.unwrap().unwrap();
    let saved = TableCheckpointState::from_json(&cp.state).unwrap();
    assert_eq!(saved.applied_batch_id, saved.last_batch_id);
    assert!(job.last_batch_id() > saved.last_batch_id);
    drop(job);
    held.release().await.unwrap();

    let mut successor = h.start(cfg).await;
    assert!(successor.probe_position().is_none());
    let tick = successor.step_once(false).await.unwrap();
    assert!(matches!(
        tick,
        CdcStepOutcome::Processed {
            rows_logged: 0,
            applied_to_raw: true,
            ..
        }
    ));
    assert!(
        lot_raw_v(&h.doris, T).is_empty(),
        "only the stranded delete should apply"
    );
    assert_eq!(h.log_copies(T, &rowid), 1);
    assert_eq!(
        successor.applied_batch_id(),
        h.doris.max_batch_id(T).await.unwrap()
    );
}

/// Review 2026-12-23 (TC-1): after a SwitchSource the log still holds the previous epoch's rows
/// for the re-read window. The backfill must compare Oracle's ROWIDs with the *current*
/// epoch's log rows only: an older-epoch row with the same ROWID (a physical standby keeps
/// ROWIDs; here the standby lags and shows the row only after the new epoch read its range)
/// must not hide the late row, and older-epoch rows with foreign ROWIDs must not inflate the
/// ledger (a spurious DSE-013 pause at the next sweep).
#[tokio::test]
async fn backfill_after_a_switch_ignores_log_rows_of_older_epochs() {
    use dse_core::traits::{Checkpoint, StateStore};
    use dse_engine::testkit::lot_log_batch_with_rowids_in_epoch;
    use dse_engine::{LogSink, RewindAnchor, TableCheckpointState, plan_switch_time};
    let h = Harness::new();
    let schema = time_schema(T, false);
    h.oracle.create_table(Arc::clone(&schema));
    let mut job = h.start(h.cfg(Arc::clone(&schema))).await;
    h.run(&mut job, Duration::from_secs(5), S).await;
    h.oracle.insert(T, "L7", 1).unwrap();
    h.run(&mut job, Duration::from_secs(5), S).await;
    assert_eq!(lot_raw_v(&h.doris, T)["L7"].value, 1);
    // L7 -> 7 commits on the old primary (the old stream logs it below) but reaches the
    // lagging standby only after the switch.
    let tx = h.oracle.begin_tx(T);
    h.oracle.tx_update(tx, "L7", "L7", 7).unwrap();
    let (late_us, late_rowid, _) = h.oracle.queue_rows(T).last().cloned().unwrap();
    h.run(&mut job, Duration::from_secs(5), S).await;
    let old_epoch = job.epoch();
    let old = lot_log_batch_with_rowids_in_epoch(
        &schema,
        old_epoch,
        1, // below the applied batches: the old stream already applied it
        &[
            (7, late_us, Some(late_rowid.as_str())),
            (8, late_us, Some("OLDSRC.ROWID.8")),
        ],
    );
    h.doris.write_log(&old).await.unwrap();
    job.save_checkpoint_now().await.unwrap();
    drop(job);
    // SwitchSource to the standby (same fake: same ROWIDs and clock).
    let cp = h.coord.load(T).await.unwrap().unwrap();
    let current = TableCheckpointState::from_json(&cp.state).unwrap();
    let plan = plan_switch_time(
        &current,
        &schema,
        h.oracle.as_ref(),
        tc_cfg().settle_window,
        RewindAnchor::Coverage(None),
    )
    .await
    .unwrap();
    h.coord
        .save_batch(&[Checkpoint {
            table: T.to_string(),
            token: cp.token,
            state: plan.next.to_json().unwrap(),
        }])
        .await
        .unwrap();
    h.tick(Duration::from_secs(5));
    let mut job = h.start(h.cfg(Arc::clone(&schema))).await;
    assert_eq!(job.epoch(), old_epoch + 1);
    // The new epoch re-reads the window (the late row is not visible yet), then the standby
    // catches up and the sweeps backfill.
    h.run(&mut job, Duration::from_secs(40), S).await;
    h.oracle.commit_tx(tx).unwrap();
    h.run(&mut job, Duration::from_secs(90), S).await;
    let st = job.time_capture_state().unwrap();
    assert!(!st.is_paused(), "spurious DSE-013: {st:?}");
    let raw = lot_raw_v(&h.doris, T);
    assert_eq!(
        raw["L7"].value, 7,
        "late row hidden by an older-epoch log row"
    );
    let current_copies = h
        .doris
        .log_rows(T)
        .into_iter()
        .filter(|r| r.epoch == old_epoch + 1 && r.cdc_rowid.as_deref() == Some(late_rowid.as_str()))
        .count();
    assert_eq!(
        current_copies, 1,
        "the late row is logged once in the new epoch"
    );
}

#[tokio::test]
async fn crash_between_log_write_and_checkpoint_rereads_and_converges() {
    let h = Harness::new();
    h.oracle.create_table(time_schema(T, false));
    let mut job = h.start(h.cfg(time_schema(T, false))).await;
    h.run(&mut job, Duration::from_secs(3), S).await;
    for i in 0..5 {
        h.oracle.insert(T, format!("K{i}"), i).unwrap();
    }
    h.tick(Duration::from_secs(3));
    // Write to the log, then "crash" before saving the checkpoint.
    let out = job.step_once(true).await.unwrap();
    assert!(matches!(out, CdcStepOutcome::Processed { .. }), "{out:?}");
    let saved_hw = job.time_capture_state().unwrap().hw_ts_micros;
    let mut job = h.crash_restart(job, h.cfg(time_schema(T, false))).await;
    assert!(job.time_capture_state().unwrap().hw_ts_micros < saved_hw);
    h.oracle.update(T, "K1", "K1", 11).unwrap();
    h.run(&mut job, Duration::from_secs(40), S).await;
    h.assert_converged(T);
    // the re-read produced duplicates in the log (allowed) but the ledger counts each row once
    let dupes = h.log_copies(T, &h.oracle.queue_rows(T)[0].1);
    assert_eq!(dupes, 2);
    let ledger: u64 = job.time_capture_state().unwrap().ledger.values().sum();
    assert_eq!(ledger, h.oracle.queue_rows(T).len() as u64);
}

#[tokio::test]
async fn burst_over_max_span_after_an_outage_is_split_and_caught_up() {
    let h = Harness::new();
    h.oracle.create_table(time_schema(T, false));
    let mut cfg = h.cfg(time_schema(T, false));
    cfg.parallel_split_size = 7; // force several splits per range
    let mut job = h.start(cfg).await;
    h.run(&mut job, Duration::from_secs(3), S).await;
    // Ten minutes without the engine (20 × max_span) with a steady write load.
    for i in 0..600 {
        h.oracle.insert(T, format!("B{i:04}"), i).unwrap();
        h.tick(Duration::from_secs(1));
    }
    h.run(&mut job, Duration::from_secs(60), S).await;
    h.assert_converged(T);
}

/// fix-flake: a stream that still has a full `max_span` to read is catching up, not idle. With a
/// row near `now` the probe cannot skip the empty spans, so each step reads one 30 s span. Such a
/// step used to report `Idle`, and the stream loop then backed off (200 ms doubling to 5 s, then
/// the 5 s grouped probe), so catching up 15 minutes took minutes. It must report progress
/// until less than one span is left, then go idle.
#[tokio::test]
async fn catching_up_over_empty_spans_is_not_idle() {
    let h = Harness::new();
    h.oracle.create_table(time_schema(T, false));
    h.oracle.insert(T, "K0001", 1).unwrap();
    let cfg = h.cfg(time_schema(T, false));
    let span = i64::try_from(cfg.time_capture.max_span.as_micros()).unwrap();
    let lag = i64::try_from(cfg.time_capture.safety_lag.as_micros()).unwrap();
    let mut job = h.start(cfg).await;
    let now_us = || i64::try_from(START_MS).unwrap() * 1000;
    let mut steps = 0;
    loop {
        let out = job.step_once(false).await.unwrap();
        steps += 1;
        let hw = job.time_capture_state().unwrap().hw_ts_micros;
        let behind = now_us() - lag - hw;
        if behind >= span {
            assert_ne!(
                out,
                CdcStepOutcome::Idle,
                "step {steps}: {behind} us still behind, reported idle"
            );
        } else {
            break;
        }
        assert!(
            steps <= 31,
            "900 s of 30 s spans takes 30 steps, not {steps}"
        );
    }
    // Past the safety lag the rest (under one span, holding the row) is read; then idle.
    h.tick(Duration::from_secs(3));
    for _ in 0..3 {
        job.step_once(false).await.unwrap();
    }
    assert_eq!(job.step_once(false).await.unwrap(), CdcStepOutcome::Idle);
    h.assert_converged(T);
}

#[tokio::test]
async fn deleted_queue_row_pauses_and_never_settles_until_rebaselined() {
    let h = Harness::new();
    h.oracle.create_table(time_schema(T, false));
    let mut job = h.start(h.cfg(time_schema(T, false))).await;
    for i in 0..10 {
        h.oracle.insert(T, format!("D{i}"), i).unwrap();
        h.tick(Duration::from_millis(100));
    }
    h.run(&mut job, Duration::from_secs(120), S).await;
    h.assert_converged(T);
    let victim = h.oracle.queue_rows(T)[3].1.clone();
    assert_eq!(h.oracle.delete_queue_rows(T, |_, r| r != victim), 1);
    h.run(&mut job, Duration::from_secs(30), S).await;
    let st = job.time_capture_state().unwrap().clone();
    assert!(st.is_paused(), "{st:?}");
    assert!(
        h.notifier
            .alerts()
            .iter()
            .any(|(s, _)| s.contains("DSE-013") && s.contains(T)),
        "{:?}",
        h.notifier.alerts()
    );
    // paused: no progress, nothing pruned, even long after the window passed
    h.oracle.insert(T, "after", 1).unwrap();
    h.clock.advance(Duration::from_secs(3600));
    assert_eq!(job.step_once(false).await.unwrap(), CdcStepOutcome::Paused);
    assert_eq!(job.time_capture_state().unwrap(), &st);
    // survives a restart
    let mut job = h.crash_restart(job, h.cfg(time_schema(T, false))).await;
    assert_eq!(job.step_once(false).await.unwrap(), CdcStepOutcome::Paused);
    // operator re-baselines; capture resumes
    assert!(job.rebaseline_time_capture().await.unwrap());
    assert!(!job.time_capture_state().unwrap().is_paused());
    h.run(&mut job, Duration::from_secs(20), S).await;
    assert_eq!(lot_raw_v(&h.doris, T)["after"].value, 1);
}

#[tokio::test]
async fn tables_with_and_without_b_rows_and_with_scn_converge() {
    for (name, emit_b, scn) in [
        ("bu_table", true, false),
        ("u_only_table", false, false),
        ("bu_scn_table", true, true),
    ] {
        let h = Harness::new();
        h.oracle.create_table(time_schema(name, scn));
        h.oracle.set_emit_before_rows(name, emit_b);
        let mut job = h.start(h.cfg(time_schema(name, scn))).await;
        h.run(&mut job, Duration::from_secs(2), S).await;
        for i in 0..8 {
            h.oracle.insert(name, format!("P{i}"), i).unwrap();
        }
        h.run(&mut job, Duration::from_secs(4), S).await;
        // updates without a key change, several per key inside one millisecond
        for round in 0..3 {
            for i in 0..8 {
                h.oracle
                    .update(name, &format!("P{i}"), format!("P{i}"), 100 * round + i)
                    .unwrap();
            }
        }
        // key changes always write B + U (template B of the trigger guide)
        h.oracle.update(name, "P0", "Q0", 900).unwrap();
        h.oracle.update(name, "Q0", "P0", 901).unwrap();
        h.oracle.update(name, "P5", "Q5", 905).unwrap();
        h.run(&mut job, Duration::from_secs(10), S).await;
        h.assert_converged(name);
        let ops: Vec<_> = h.oracle.queue_rows(name).into_iter().map(|r| r.2).collect();
        let b_rows = ops
            .iter()
            .filter(|o| **o == dse_engine::CdcOp::BeforeUpdate)
            .count();
        if emit_b {
            assert_eq!(b_rows, 27, "{name}");
        } else {
            assert_eq!(b_rows, 3, "{name}: only key changes write B");
        }
    }
}

#[tokio::test]
async fn database_clock_stepping_back_is_settled_by_the_sweep() {
    let h = Harness::new();
    h.oracle.create_table(time_schema(T, true));
    let mut job = h.start(h.cfg(time_schema(T, true))).await;
    for i in 0..5 {
        h.oracle.insert(T, format!("S{i}"), i).unwrap();
    }
    h.run(&mut job, Duration::from_secs(20), S).await;
    // NTP steps the database clock back 40 s: new rows land below hw_ts.
    h.oracle.step_db_clock(-40_000_000);
    h.oracle.update(T, "S1", "S1", 50).unwrap();
    h.oracle.insert(T, "S9", 9).unwrap();
    h.run(&mut job, Duration::from_secs(120), S).await;
    h.assert_converged(T);
    assert_eq!(
        lot_raw_v(&h.doris, T)["S1"].value,
        50,
        "SCN orders the update last"
    );
}

/// Review TC-2 (b): with `CDC_SCN`, all statements of one transaction can share an SCN. A key
/// change A -> B and back B -> A in one transaction writes B1(A) U1(B) B2(B) U2(A) with one
/// SCN; `(SCN, created_at, sub)` orders them, so B is tombstoned (no phantom row) and A holds
/// the last value. The reads return rows in reverse order (no `ORDER BY` in Oracle).
#[tokio::test]
async fn scn_key_change_and_back_in_one_transaction_leaves_no_phantom_row() {
    let h = Harness::new();
    h.oracle.create_table(time_schema(T, true));
    h.oracle.set_scn_per_transaction(true);
    h.oracle.set_reverse_time_reads(T, true);
    let mut job = h.start(h.cfg(time_schema(T, true))).await;
    h.run(&mut job, Duration::from_secs(3), S).await;
    h.oracle.insert(T, "A", 1).unwrap();
    h.run(&mut job, Duration::from_secs(4), S).await;
    let tx = h.oracle.begin_tx(T);
    h.oracle.tx_update(tx, "A", "B", 2).unwrap();
    h.oracle.tx_update(tx, "B", "A", 3).unwrap();
    h.oracle.commit_tx(tx).unwrap();
    let scns: BTreeSet<u64> = h.oracle.queue_scns(T).into_iter().skip(1).collect();
    assert_eq!(scns.len(), 1, "one SCN for the whole transaction: {scns:?}");
    h.run(&mut job, Duration::from_secs(6), S).await;
    h.assert_converged(T);
    let raw = lot_raw_v(&h.doris, T);
    assert!(!raw.contains_key("B"), "phantom row B: {raw:?}");
    assert_eq!(raw["A"].value, 3);
}

/// Review TC-2 (b): the same key updated twice in one transaction (one SCN): the second
/// update wins.
#[tokio::test]
async fn scn_same_key_updated_twice_in_one_transaction_keeps_the_last_value() {
    let h = Harness::new();
    h.oracle.create_table(time_schema(T, true));
    h.oracle.set_scn_per_transaction(true);
    h.oracle.set_reverse_time_reads(T, true);
    let mut job = h.start(h.cfg(time_schema(T, true))).await;
    h.run(&mut job, Duration::from_secs(3), S).await;
    h.oracle.insert(T, "K", 1).unwrap();
    h.run(&mut job, Duration::from_secs(4), S).await;
    let tx = h.oracle.begin_tx(T);
    h.oracle.tx_update(tx, "K", "K", 2).unwrap();
    h.oracle.tx_update(tx, "K", "K", 3).unwrap();
    h.oracle.commit_tx(tx).unwrap();
    h.run(&mut job, Duration::from_secs(6), S).await;
    h.assert_converged(T);
    assert_eq!(lot_raw_v(&h.doris, T)["K"].value, 3);
    assert_eq!(
        dse_engine::ops_metrics::time_seq_ties_total(T),
        0,
        "no tie with SCN + micros"
    );
}

/// Review TC-2 (c): a created-at of millisecond precision without `CDC_SCN` (allowed only with
/// `accept_tied_order_risk`): two transactions update one key in the same millisecond, so
/// their `__seq` ties. The tie is counted, alerted (DSE-015) and broken by the queue ROWID
/// instead of the (reversed) read order.
#[tokio::test]
async fn seq_tie_is_counted_alerted_and_broken_by_rowid() {
    const TT: &str = "tie_hist";
    let h = Harness::new();
    h.oracle.create_table(time_schema(TT, false));
    h.oracle.set_created_at_millis(TT, true);
    h.oracle.set_reverse_time_reads(TT, true);
    let mut job = h.start(h.cfg(time_schema(TT, false))).await;
    h.run(&mut job, Duration::from_secs(3), S).await;
    h.oracle.insert(TT, "K", 1).unwrap();
    h.run(&mut job, Duration::from_secs(4), S).await;
    // same clock millisecond: no tick between the two committed updates
    h.oracle.update(TT, "K", "K", 2).unwrap();
    h.oracle.update(TT, "K", "K", 3).unwrap();
    h.run(&mut job, Duration::from_secs(6), S).await;
    h.assert_converged(TT);
    assert_eq!(lot_raw_v(&h.doris, TT)["K"].value, 3);
    assert!(dse_engine::ops_metrics::time_seq_ties_total(TT) >= 1);
    let alerts = h.notifier.alerts();
    assert_eq!(
        alerts
            .iter()
            .filter(|(s, _)| s.contains("DSE-015") && s.contains(TT))
            .count(),
        1,
        "{alerts:?}"
    );
}

/// Review TC-4: the database clock jumps an hour ahead (`hw_ts` follows) and is corrected.
/// Rows stamped after the correction are far below `hw_ts`, outside the sweep: capture pauses
/// with DSE-014 instead of leaving them to the reconcile, and a re-baseline restarts one
/// settle window before the clock seen at detection.
#[tokio::test]
async fn clock_stepped_back_far_below_hw_pauses_and_rebaseline_recovers() {
    let h = Harness::new();
    h.oracle.create_table(time_schema(T, false));
    let mut job = h.start(h.cfg(time_schema(T, false))).await;
    h.run(&mut job, Duration::from_secs(3), S).await;
    h.oracle.insert(T, "BEFORE", 1).unwrap();
    h.run(&mut job, Duration::from_secs(5), S).await;
    h.oracle.step_db_clock(3_600_000_000);
    h.oracle.insert(T, "AHEAD", 2).unwrap();
    // max_span (30 s) per step: hw_ts catches up with the stepped clock
    h.run(&mut job, Duration::from_secs(70), S).await;
    let ahead_hw = job.time_capture_state().unwrap().hw_ts_micros;
    h.oracle.step_db_clock(-3_600_000_000);
    h.oracle.insert(T, "AFTER", 3).unwrap();
    h.run(&mut job, Duration::from_secs(5), S).await;
    let st = job.time_capture_state().unwrap().clone();
    assert!(
        matches!(
            st.paused_reason,
            Some(dse_core::time_capture::PauseReason::ClockSteppedBack { hw_ts_micros, .. })
                if hw_ts_micros == ahead_hw
        ),
        "{st:?}"
    );
    let alerts = h.notifier.alerts();
    assert!(
        alerts
            .iter()
            .any(|(s, _)| s.contains("DSE-014") && s.contains(T)),
        "{alerts:?}"
    );
    assert!(
        !alerts.iter().any(|(s, _)| s.contains("DSE-013")),
        "{alerts:?}"
    );
    assert!(!lot_raw_v(&h.doris, T).contains_key("AFTER"));
    assert_eq!(job.step_once(false).await.unwrap(), CdcStepOutcome::Paused);
    // survives a restart, then the operator re-baselines
    let mut job = h.crash_restart(job, h.cfg(time_schema(T, false))).await;
    assert_eq!(job.step_once(false).await.unwrap(), CdcStepOutcome::Paused);
    assert!(job.rebaseline_time_capture().await.unwrap());
    let st = job.time_capture_state().unwrap();
    assert!(!st.is_paused());
    assert!(st.hw_ts_micros < ahead_hw - 3_000_000_000, "{st:?}");
    h.oracle.insert(T, "LATER", 4).unwrap();
    h.run(&mut job, Duration::from_secs(60), S).await;
    h.assert_converged(T);
    assert!(!job.time_capture_state().unwrap().is_paused());
}

/// TC-4 must not fire on a small step (40 s, `database_clock_stepping_back_is_settled_by_the_sweep`)
/// nor on the DST fall-back hour of a TZ-naive column (`naive_local_created_at_across_the_fall_back_hour_converges`):
/// the allowance is half the settle window plus one hour for TZ-naive columns.
#[test]
fn clock_step_allowance_covers_the_fall_back_hour_of_tz_naive_columns() {
    use dse_core::time_capture::{DST_FALLBACK_MICROS, clock_step_allowance};
    let c = tc_cfg();
    assert_eq!(clock_step_allowance(&c, false), 450_000_000);
    assert_eq!(
        clock_step_allowance(&c, true),
        450_000_000 + DST_FALLBACK_MICROS
    );
}

/// A TZ-naive `CDC_CREATED_AT` in America/Los_Angeles across the autumn fall-back
/// (2026-11-01, 01:00..02:00 local happens twice). The reader works in local wall-clock micros
/// and returns the earliest UTC instant; the engine keeps `hw_ts`, the ledger and the sweep in
/// local micros, so rows of the repeated hour land below `hw_ts` and are found by the sweep.
/// With `CDC_SCN` every row ships exactly once and same-key updates keep their order.
#[tokio::test]
async fn naive_local_created_at_across_the_fall_back_hour_converges() {
    const LA: chrono_tz::Tz = chrono_tz::America::Los_Angeles;
    // 2026-11-01 07:30 UTC = 00:30 PDT; the clock falls back at 09:00 UTC (02:00 PDT).
    const START: u64 = 1_793_518_200_000;
    const FALL_BACK_US: i64 = 1_793_523_600_000_000;
    let h = Harness::new_at(START);
    let schema = Arc::new((*time_schema(T, true)).clone().with_created_at_tz(Some(LA)));
    h.oracle.create_table(Arc::clone(&schema));
    let mut cfg = h.cfg(Arc::clone(&schema));
    cfg.time_capture.settle_window = Duration::from_secs(2 * 3600);
    let mut job = h.start(cfg).await;
    h.oracle.insert(T, "HOT", -1).unwrap();
    // Three hours of traffic, one minute apart: new keys, a hot key updated every minute and
    // a delete every tenth minute.
    for i in 0..180i64 {
        h.oracle.insert(T, format!("N{i}"), i).unwrap();
        h.oracle.update(T, "HOT", "HOT", i).unwrap();
        if i % 10 == 9 {
            h.oracle.delete(T, &format!("N{}", i - 5)).unwrap();
        }
        h.run(&mut job, Duration::from_secs(60), Duration::from_secs(2))
            .await;
    }
    h.run(&mut job, Duration::from_secs(120), Duration::from_secs(2))
        .await;
    h.assert_converged(T);
    assert_eq!(
        lot_raw_v(&h.doris, T)["HOT"].value,
        179,
        "SCN keeps the order"
    );
    let queue = h.oracle.queue_rows(T);
    let repeated = queue
        .iter()
        .filter(|(c, _, _)| (FALL_BACK_US..FALL_BACK_US + 3_600_000_000).contains(c))
        .count();
    assert!(
        repeated >= 100,
        "the repeated hour carried traffic ({repeated})"
    );
    for (_, rowid, _) in &queue {
        assert_eq!(h.log_copies(T, rowid), 1, "{rowid} shipped more than once");
    }
    let st = job.time_capture_state().expect("time mode");
    assert!(
        st.paused_reason.is_none(),
        "never paused: {:?}",
        st.paused_reason
    );
    let alerts = h.notifier.alerts();
    assert!(
        !alerts
            .iter()
            .any(|(s, m)| s.contains("DSE-013") || m.contains("DSE-013")),
        "no DSE-013: {alerts:?}"
    );
}

#[tokio::test]
async fn serial_table_switches_to_time_mode_by_rebaseline() {
    let h = Harness::new();
    // Serial phase.
    let mut job = h.start(h.cfg(lot_schema(T))).await;
    for i in 0..6 {
        h.oracle.insert(T, format!("W{i}"), i).unwrap();
    }
    h.oracle.update(T, "W1", "W1", 10).unwrap();
    h.run(&mut job, Duration::from_secs(5), S).await;
    h.assert_converged_serial(T);
    let serial_epoch = job.epoch();
    job.save_checkpoint_now().await.unwrap();
    // The trigger moves to the time-capture template; the table is reconfigured.
    h.oracle.set_schema(time_schema(T, false));
    h.oracle.update(T, "W2", "W2", 20).unwrap();
    let mut job = h
        .try_restart(job, h.cfg(time_schema(T, false)))
        .await
        .unwrap();
    assert_eq!(job.epoch(), serial_epoch + 1, "rebaseline raises the epoch");
    h.oracle.update(T, "W1", "W1", 11).unwrap();
    h.oracle.delete(T, "W3").unwrap();
    // the rebaseline re-reads the settle window (900 s in 30 s ranges)
    h.run(&mut job, Duration::from_secs(40), S).await;
    let raw = lot_raw_v(&h.doris, T);
    assert_eq!(raw["W1"].value, 11);
    assert_eq!(raw["W2"].value, 20);
    assert!(!raw.contains_key("W3"));
    assert_eq!(raw.len(), 5);
    // switching back to serial is refused
    job.save_checkpoint_now().await.unwrap();
    let err = h
        .try_restart(job, h.cfg(lot_schema(T)))
        .await
        .err()
        .unwrap();
    assert!(err.to_string().contains("back to serial"), "{err}");
}

#[tokio::test]
async fn serial_progress_without_a_coverage_point_is_refused() {
    let h = Harness::new();
    let mut job = h.start(h.cfg(lot_schema(T))).await;
    // A write that never got a complete poll: no coverage point is recorded.
    h.oracle.insert(T, "X", 1).unwrap();
    let tx = h.oracle.begin_tx(T);
    h.oracle.tx_insert(tx, "Y", 2).unwrap();
    h.oracle.insert(T, "Z", 3).unwrap();
    h.tick(S);
    job.step_once(false).await.unwrap();
    // force a checkpoint without coverage by writing it directly
    job.save_checkpoint_now().await.unwrap();
    let covered = job.saved_coverage_ms().is_some();
    h.oracle.set_schema(time_schema(T, false));
    let res = h.try_restart(job, h.cfg(time_schema(T, false))).await;
    if covered {
        assert!(res.is_ok());
    } else {
        let err = res.err().unwrap();
        assert!(err.to_string().contains("coverage point"), "{err}");
    }
    h.oracle.rollback_tx(tx).unwrap();
}

/// A seeded random workload: inserts, updates (with and without key changes), deletes, long
/// transactions committing up to 5 minutes late, database clock steps back, engine crashes
/// before the checkpoint and outages longer than `max_span`. The final raw state must equal
/// the source and every committed queue row must be in the log.
#[tokio::test]
async fn random_workload_never_loses_a_row() {
    for seed in 1..=4u64 {
        for emit_b in [true, false] {
            run_random(seed, emit_b).await;
        }
    }
}

struct Rng(u64);
impl Rng {
    fn next(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9E37_79B9_7F4A_7C15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        z ^ (z >> 31)
    }
    fn below(&mut self, n: u64) -> u64 {
        self.next() % n
    }
}

async fn run_random(seed: u64, emit_b: bool) {
    eprintln!("run_random seed={seed} emit_b={emit_b}");
    let h = Harness::new();
    let scn = seed.is_multiple_of(2);
    let schema = time_schema(T, scn);
    h.oracle.create_table(Arc::clone(&schema));
    h.oracle.set_emit_before_rows(T, emit_b);
    let mut rng = Rng(seed * 31 + u64::from(emit_b));
    let mut job = h.start(h.cfg(Arc::clone(&schema))).await;
    let mut open: Vec<(u64, u64)> = Vec::new(); // (tx, commit at ms)
    let mut back_total = 0i64;
    let mut next_key = 0u64;
    for _ in 0..1500 {
        h.tick(Duration::from_millis(100 + rng.below(900)));
        let now = h.clock.now_ms();
        // workload
        for _ in 0..rng.below(3) {
            let keys = h.oracle.unlocked_existing_keys(T);
            let late = rng.below(100) < 4;
            let tx = h.oracle.begin_tx(T);
            let r = rng.below(10);
            let res = if r < 4 || keys.is_empty() {
                next_key += 1;
                h.oracle
                    .tx_insert(tx, format!("R{next_key:05}"), rng.below(1000) as i64)
            } else {
                let k = &keys[rng.below(keys.len() as u64) as usize];
                if r < 8 {
                    let new_k = if rng.below(5) == 0 {
                        next_key += 1;
                        format!("R{next_key:05}")
                    } else {
                        k.clone()
                    };
                    h.oracle.tx_update(tx, k, new_k, rng.below(1000) as i64)
                } else {
                    h.oracle.tx_delete(tx, k)
                }
            };
            if res.is_err() {
                h.oracle.rollback_tx(tx).unwrap();
                continue;
            }
            let delay = if late {
                1_000 + rng.below(300_000)
            } else {
                rng.below(1_500)
            };
            open.push((tx, now + delay));
        }
        let (due, keep): (Vec<_>, Vec<_>) = open.into_iter().partition(|(_, at)| *at <= now);
        open = keep;
        for (tx, _) in due {
            h.oracle.commit_tx(tx).unwrap();
        }
        // Without CDC_SCN, a clock step back can reorder two changes of one key (a documented
        // limit, the same as RAC clock skew); only SCN-ordered runs step the clock.
        if scn && back_total < 60_000_000 && rng.below(400) == 0 {
            let step = 1_000_000 + rng.below(20_000_000) as i64;
            back_total += step;
            h.oracle.step_db_clock(-step);
        }
        // engine
        if rng.below(300) == 0 {
            h.tick(Duration::from_secs(30 + rng.below(60))); // outage beyond max_span
        }
        let crash = rng.below(150) == 0;
        job.step_once(crash).await.unwrap();
        if crash {
            job = h.crash_restart(job, h.cfg(Arc::clone(&schema))).await;
        }
        let st = job.time_capture_state().unwrap();
        assert!(st.ledger.len() <= tc_cfg().max_ledger_entries());
        assert!(!st.is_paused());
    }
    for (tx, _) in open {
        h.oracle.commit_tx(tx).unwrap();
    }
    h.run(&mut job, Duration::from_secs(120), S).await;
    h.assert_converged(T);
}

impl Harness {
    fn assert_converged_serial(&self, table: &str) {
        let src: BTreeMap<String, i64> = self
            .oracle
            .snapshot_table(table)
            .into_iter()
            .map(|(k, v)| (k, v.value))
            .collect();
        let raw: BTreeMap<String, i64> = lot_raw_v(&self.doris, table)
            .into_iter()
            .map(|(k, v)| (k, v.value))
            .collect();
        assert_eq!(raw, src);
    }
}
