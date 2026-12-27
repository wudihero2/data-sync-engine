//! Scenario tests covering docs/roadmap.md section 3 items A, B, C, D, E, F, G, H, J, K, L, M, N
//! plus runtime invariants (WriteGate drain timeout, Doris swap quirk proof, pause/resume,
//! graceful shutdown, parallel backlog splits, and DataInit for BatchIncr).

use dse_coord_local::Local;
use dse_core::Error;
use dse_core::traits::{LeaderElection, LeaseStore, WorkQueue};
use dse_engine::testkit::{
    lot_key, lot_raw_all, lot_raw_batch, lot_raw_v, lot_schema, lot_schema_with_meta, renamed_meta,
};
use dse_engine::{
    BatchIncrConfig, BatchIncrJob, CdcOp, CdcStepOutcome, CdcStreamConfig, CdcStreamJob,
    DataInitCdcConfig, DataInitCdcSession, DataInitIncrJob, DataInitPhase, DualApplyState,
    EngineSource, FakeDoris, FakeOracle, FullJob, FullJobConfig, InFlightWriteBarrier, ManualClock,
    MemoryNotifier, PauseController, RawTarget, RawWriter, ReaderConcurrency, ReaderRuntime,
    ReaderStepOutcome, RewindPolicy, Row, RowKey, ShutdownSignal, SwapTarget, WriteGate,
    switch_source_light,
};
use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};
use std::time::Duration;

async fn with_timeout<F: std::future::Future<Output = ()>>(fut: F) {
    tokio::time::timeout(Duration::from_secs(60), fut)
        .await
        .expect("scenario timed out after 60s");
}

struct Harness {
    clock: Arc<ManualClock>,
    coord: Arc<Local>,
    oracle: Arc<FakeOracle>,
    doris: Arc<FakeDoris>,
    notifier: Arc<MemoryNotifier>,
    pause: PauseController,
    shutdown: ShutdownSignal,
    gate: WriteGate,
    dual_apply: Arc<Mutex<DualApplyState>>,
}

impl Harness {
    fn new(table_src_name: &str) -> Self {
        let clock = Arc::new(ManualClock::new(1_700_000_000_000));
        let coord = Arc::new(Local::new(Arc::clone(&clock) as _));
        let oracle = FakeOracle::new(table_src_name, Arc::clone(&clock) as _);
        let doris = FakeDoris::new();
        let notifier = Arc::new(MemoryNotifier::new());
        let pause = PauseController::new();
        let shutdown = ShutdownSignal::new();
        let gate = WriteGate::new(
            Arc::clone(&coord) as _,
            Arc::clone(&coord) as _,
            Arc::clone(&notifier) as _,
            Arc::clone(&clock) as _,
            4,
            Duration::from_secs(30),
        );
        let dual_apply = Arc::new(Mutex::new(DualApplyState::default()));
        Self {
            clock,
            coord,
            oracle,
            doris,
            notifier,
            pause,
            shutdown,
            gate,
            dual_apply,
        }
    }

    async fn start_cdc_with_cfg(
        &self,
        cfg: CdcStreamConfig,
        source: Arc<FakeOracle>,
    ) -> Option<CdcStreamJob> {
        CdcStreamJob::start(
            cfg,
            Arc::clone(&self.coord) as _,
            source as _,
            Arc::clone(&self.doris) as _,
            Arc::clone(&self.doris) as _,
            Arc::clone(&self.coord) as _,
            Arc::clone(&self.coord) as _,
            self.gate.clone(),
            Arc::clone(&self.notifier) as _,
            self.pause.clone(),
            self.shutdown.clone(),
            Arc::clone(&self.clock) as _,
            Arc::clone(&self.dual_apply),
        )
        .await
        .unwrap()
    }

    fn reader(&self, worker: &str) -> ReaderRuntime {
        ReaderRuntime::new(
            worker,
            Arc::clone(&self.coord) as _,
            Arc::clone(&self.coord) as _,
            ReaderConcurrency::for_endpoints("MFGA", 4, "DORIS_MAIN", 4, Duration::from_secs(30)),
            Duration::from_secs(10),
            self.shutdown.clone(),
        )
    }

    /// Every source column of every live row equals Oracle (composite keys, the nullable
    /// string, the decimal and the timestamp included).
    fn assert_raw_v_matches(&self, table: &str, oracle: &FakeOracle) {
        let expected: BTreeMap<RowKey, Row> = oracle.rows(table);
        let actual: BTreeMap<RowKey, Row> = self
            .doris
            .raw_v(table)
            .into_iter()
            .map(|(k, r)| (k, r.row))
            .collect();
        assert_eq!(
            actual, expected,
            "raw_v diverged from Oracle on table {table}"
        );
    }
}

/// Scenario A: Long transaction (> 1 hour) creates a hole that becomes suspect, then commits
/// and is picked up on the very next poll; both log and raw_v contain it.
#[tokio::test]
async fn scenario_a_long_transaction_hole_becomes_suspect_then_fills_on_commit() {
    with_timeout(async {
        let h = Harness::new("MFGA");
        let mut cfg = CdcStreamConfig::default_for(lot_schema("lot_hist"), "pod-1");
        cfg.lease_ttl = Duration::from_secs(7200);
        cfg.trigger.max_wait = Duration::ZERO;
        let mut cdc = h
            .start_cdc_with_cfg(cfg, Arc::clone(&h.oracle))
            .await
            .unwrap();

        let tx1 = h.oracle.begin_tx("lot_hist");
        let s1 = h.oracle.tx_insert(tx1, "LOT_LONG", 777).unwrap();
        assert_eq!(s1, 1);

        for i in 2..=6 {
            h.oracle
                .insert("lot_hist", format!("LOT_{i}"), i * 10)
                .unwrap();
        }
        cdc.step_once(false).await.unwrap();
        assert_eq!(cdc.open_holes(), vec![(1, 1)]);
        assert_eq!(cdc.low_watermark(), 0);
        assert!(cdc.suspect_holes().is_empty());

        h.clock.advance(Duration::from_secs(3700));
        assert_eq!(cdc.suspect_holes(), vec![(1, 1)]);

        h.oracle.commit_tx(tx1).unwrap();
        cdc.step_once(false).await.unwrap();
        assert!(cdc.open_holes().is_empty());
        assert_eq!(cdc.low_watermark(), 6);
        h.assert_raw_v_matches("lot_hist", &h.oracle);
        assert_eq!(lot_raw_v(&h.doris, "lot_hist")["LOT_LONG"].value, 777);
    })
    .await;
}

/// Scenario B: Rollback leaves a permanent hole that becomes suspect and never blocks other data.
#[tokio::test]
async fn scenario_b_rollback_creates_permanent_suspect_hole_without_blocking() {
    with_timeout(async {
        let h = Harness::new("MFGA");
        let mut cfg = CdcStreamConfig::default_for(lot_schema("lot_hist"), "pod-1");
        cfg.lease_ttl = Duration::from_secs(7200);
        cfg.trigger.max_wait = Duration::ZERO;
        let mut cdc = h
            .start_cdc_with_cfg(cfg, Arc::clone(&h.oracle))
            .await
            .unwrap();

        let tx_rb = h.oracle.begin_tx("lot_hist");
        let rb_serial = h.oracle.tx_insert(tx_rb, "LOT_GHOST", 999).unwrap();
        h.oracle.rollback_tx(tx_rb).unwrap();

        h.oracle.insert("lot_hist", "LOT_OK_1", 10).unwrap();
        h.oracle.insert("lot_hist", "LOT_OK_2", 20).unwrap();

        cdc.step_once(false).await.unwrap();
        assert_eq!(cdc.open_holes(), vec![(rb_serial, rb_serial)]);
        h.assert_raw_v_matches("lot_hist", &h.oracle);
        assert!(!lot_raw_v(&h.doris, "lot_hist").contains_key("LOT_GHOST"));

        h.clock.advance(Duration::from_secs(3700));
        assert_eq!(cdc.suspect_holes(), vec![(rb_serial, rb_serial)]);
        h.oracle.insert("lot_hist", "LOT_OK_3", 30).unwrap();
        cdc.step_once(false).await.unwrap();
        assert_eq!(cdc.suspect_holes(), vec![(rb_serial, rb_serial)]);
        h.assert_raw_v_matches("lot_hist", &h.oracle);
    })
    .await;
}

/// Scenario C: Pod crashes after writing Doris log/raw and BEFORE saving checkpoint.
/// Restart replays the same serial range -> log has duplicates (allowed), raw_v is exact.
#[tokio::test]
async fn scenario_c_crash_before_checkpoint_replays_safely_with_idempotent_raw() {
    with_timeout(async {
        let h = Harness::new("MFGA");
        let mut cfg = CdcStreamConfig::default_for(lot_schema("lot_hist"), "pod-1");
        cfg.trigger.max_wait = Duration::ZERO;
        cfg.checkpoint_interval = Duration::ZERO;
        let mut cdc = h
            .start_cdc_with_cfg(cfg.clone(), Arc::clone(&h.oracle))
            .await
            .unwrap();

        h.oracle.insert("lot_hist", "K1", 100).unwrap();
        h.oracle.insert("lot_hist", "K2", 200).unwrap();
        let out = cdc.step_once(true).await.unwrap();
        assert!(matches!(
            out,
            CdcStepOutcome::Processed {
                checkpoint_saved: false,
                ..
            }
        ));
        assert_eq!(h.doris.log_len("lot_hist"), 2);
        drop(cdc);

        h.clock.advance(Duration::from_secs(20));
        let mut cfg2 = cfg;
        cfg2.worker_id = "pod-2".into();
        let mut cdc2 = h
            .start_cdc_with_cfg(cfg2, Arc::clone(&h.oracle))
            .await
            .unwrap();
        assert_eq!(cdc2.high_watermark(), 0);

        cdc2.step_once(false).await.unwrap();
        assert_eq!(cdc2.high_watermark(), 2);
        assert_eq!(h.doris.log_len("lot_hist"), 4);
        assert_eq!(h.doris.batch_id_collisions("lot_hist"), 0);
        h.assert_raw_v_matches("lot_hist", &h.oracle);
    })
    .await;
}

/// Scenario C2 (GC-06 regression): the replacement pod's process-wide generator is BEHIND the
/// crashed pod's (generators are shared per process and keep logical time across tables, so a
/// number's clock can run ahead of wall time). The crashed pod wrote a batch after its last
/// checkpoint; the replacement must not mint `saved last_batch_id + 1`, which lies in the
/// crashed pod's worker-number space and equals the id that pod's generator issued next.
#[tokio::test]
async fn scenario_c2_replacement_with_lagging_generator_never_reuses_batch_id() {
    with_timeout(async {
        let h = Harness::new("MFGA");
        let (ahead_no, behind_no) = (1017u16, 1018u16);
        // Push the crashed pod's generator ~11 days ahead of the manual clock.
        dse_core::snowflake::shared(ahead_no)
            .unwrap()
            .next(1_701_000_000_000)
            .unwrap();
        let mut cfg = CdcStreamConfig::default_for(lot_schema("lot_c2"), "pod-c2-1");
        cfg.worker_no = ahead_no;
        cfg.trigger.max_wait = Duration::ZERO;
        cfg.checkpoint_interval = Duration::ZERO;
        let mut cdc = h
            .start_cdc_with_cfg(cfg.clone(), Arc::clone(&h.oracle))
            .await
            .unwrap();
        h.oracle.insert("lot_c2", "K1", 100).unwrap();
        cdc.step_once(false).await.unwrap();
        cdc.save_checkpoint_now().await.unwrap();
        h.oracle.insert("lot_c2", "K2", 200).unwrap();
        cdc.step_once(true).await.unwrap(); // logged, checkpoint not saved
        let unsaved = cdc.last_batch_id();
        drop(cdc);

        h.clock.advance(Duration::from_secs(20));
        let mut cfg2 = cfg;
        cfg2.worker_id = "pod-c2-2".into();
        cfg2.worker_no = behind_no;
        let mut cdc2 = h
            .start_cdc_with_cfg(cfg2, Arc::clone(&h.oracle))
            .await
            .unwrap();
        cdc2.step_once(false).await.unwrap();
        let replay = cdc2.last_batch_id();
        assert_ne!(
            replay, unsaved,
            "replacement reused the crashed pod's batch id"
        );
        assert_eq!(
            (replay >> 12) & 0x3ff,
            u64::from(behind_no),
            "batch id {replay} is outside the replacement's worker-number space"
        );
        assert_eq!(h.doris.batch_id_collisions("lot_c2"), 0);
        h.assert_raw_v_matches("lot_c2", &h.oracle);
    })
    .await;
}

/// Scenario D: RAC sequence jumps (`CACHE 20` dropped across nodes) -> no data lost,
/// and Reconcile distinct count matches Oracle without false alarms.
#[tokio::test]
async fn scenario_d_rac_sequence_jumps_no_data_loss_and_reconcile_clean() {
    with_timeout(async {
        let h = Harness::new("MFGA");
        let mut cfg = CdcStreamConfig::default_for(lot_schema("lot_hist"), "pod-1");
        cfg.trigger.max_wait = Duration::ZERO;
        let mut cdc = h
            .start_cdc_with_cfg(cfg, Arc::clone(&h.oracle))
            .await
            .unwrap();

        h.oracle.insert("lot_hist", "A", 1).unwrap();
        h.oracle.jump_sequence("lot_hist", 20);
        h.oracle.insert("lot_hist", "B", 2).unwrap();
        h.oracle.jump_sequence("lot_hist", 40);
        h.oracle.update("lot_hist", "A", "A", 11).unwrap();

        cdc.step_once(false).await.unwrap();
        h.assert_raw_v_matches("lot_hist", &h.oracle);

        let max_s = h.oracle.max_serial_id("lot_hist").await.unwrap().unwrap();
        let ora_cnt = h
            .oracle
            .reconcile_cdc_distinct_count("lot_hist", 1, max_s)
            .await
            .unwrap();
        let dor_cnt = h.doris.log_distinct_count("lot_hist", 1, max_s);
        assert_eq!(
            ora_cnt, dor_cnt,
            "Reconcile must not false-alarm on RAC sequence jumps"
        );
    })
    .await;
}

/// Scenario E: UK-changing UPDATE emits B (:old) + U (:new) with the same SERIAL_ID;
/// old UK is soft-deleted (__is_deleted = 1, absent from raw_v) and new UK exists.
#[tokio::test]
async fn scenario_e_uk_changing_update_soft_deletes_old_uk_and_upserts_new_uk() {
    with_timeout(async {
        let h = Harness::new("MFGA");
        // Non-default metadata column names: the log and raw layouts follow MetaColumnNames.
        let schema = lot_schema_with_meta("lot_hist", renamed_meta());
        assert!(
            schema
                .log_arrow_schema()
                .field_with_name("chg_serial")
                .is_ok()
        );
        assert!(
            schema
                .raw_arrow_schema()
                .field_with_name("chg_deleted")
                .is_ok()
        );
        let mut cfg = CdcStreamConfig::default_for(schema, "pod-1");
        cfg.trigger.max_wait = Duration::ZERO;
        let mut cdc = h
            .start_cdc_with_cfg(cfg, Arc::clone(&h.oracle))
            .await
            .unwrap();

        h.oracle.insert("lot_hist", "OLD_KEY", 42).unwrap();
        cdc.step_once(false).await.unwrap();
        assert_eq!(lot_raw_v(&h.doris, "lot_hist")["OLD_KEY"].value, 42);

        let serial = h
            .oracle
            .update("lot_hist", "OLD_KEY", "NEW_KEY", 99)
            .unwrap();
        cdc.step_once(false).await.unwrap();
        // B carries the old composite key, U the new one, both on the same SERIAL_ID.
        let log = h.doris.log_rows("lot_hist");
        let b = log
            .iter()
            .find(|r| r.serial_id == serial && r.op == CdcOp::BeforeUpdate)
            .unwrap();
        let u = log
            .iter()
            .find(|r| r.serial_id == serial && r.op == CdcOp::Update)
            .unwrap();
        assert_eq!(b.key, lot_key("OLD_KEY"));
        assert_eq!(u.key, lot_key("NEW_KEY"));
        assert_ne!(b.key[1], u.key[1], "both key parts change");

        h.assert_raw_v_matches("lot_hist", &h.oracle);
        assert!(!lot_raw_v(&h.doris, "lot_hist").contains_key("OLD_KEY"));
        assert!(lot_raw_all(&h.doris, "lot_hist")["OLD_KEY"].is_deleted);
        assert_eq!(lot_raw_v(&h.doris, "lot_hist")["NEW_KEY"].value, 99);
    })
    .await;
}

/// Scenario F: Rapid same-key mutations in ONE batch (I -> U -> U -> D -> I) yield the final I.
#[tokio::test]
async fn scenario_f_rapid_same_key_mutations_in_single_batch() {
    with_timeout(async {
        let h = Harness::new("MFGA");
        let mut cfg = CdcStreamConfig::default_for(lot_schema("lot_hist"), "pod-1");
        cfg.trigger.max_wait = Duration::ZERO;
        let mut cdc = h
            .start_cdc_with_cfg(cfg, Arc::clone(&h.oracle))
            .await
            .unwrap();

        h.oracle.insert("lot_hist", "HOT", 1).unwrap();
        h.oracle.update("lot_hist", "HOT", "HOT", 2).unwrap();
        h.oracle.update("lot_hist", "HOT", "HOT", 3).unwrap();
        h.oracle.delete("lot_hist", "HOT").unwrap();
        h.oracle.insert("lot_hist", "HOT", 4).unwrap();

        cdc.step_once(false).await.unwrap();
        h.assert_raw_v_matches("lot_hist", &h.oracle);
        let row = &lot_raw_all(&h.doris, "lot_hist")["HOT"];
        assert_eq!(row.value, 4);
        assert!(!row.is_deleted);
    })
    .await;
}

/// Scenario G: Zombie enumerator paused past lease TTL is fenced on both renewal and StateStore
/// write (`Error::StaleToken`) and stops immediately while the new enumerator stays consistent.
#[tokio::test]
async fn scenario_g_zombie_enumerator_fenced_and_stopped_on_lease_loss() {
    with_timeout(async {
        let h = Harness::new("MFGA");
        let mut cfg1 = CdcStreamConfig::default_for(lot_schema("lot_hist"), "pod-zombie");
        cfg1.lease_ttl = Duration::from_secs(10);
        cfg1.trigger.max_wait = Duration::ZERO;
        cfg1.checkpoint_interval = Duration::ZERO;
        let mut zombie = h
            .start_cdc_with_cfg(cfg1, Arc::clone(&h.oracle))
            .await
            .unwrap();

        h.oracle.insert("lot_hist", "K1", 1).unwrap();
        zombie.step_once(false).await.unwrap();

        h.clock.advance(Duration::from_secs(15));
        let mut cfg2 = CdcStreamConfig::default_for(lot_schema("lot_hist"), "pod-new");
        cfg2.lease_ttl = Duration::from_secs(10);
        cfg2.trigger.max_wait = Duration::ZERO;
        cfg2.checkpoint_interval = Duration::ZERO;
        let mut fresh = h
            .start_cdc_with_cfg(cfg2, Arc::clone(&h.oracle))
            .await
            .unwrap();
        assert!(fresh.fencing_token() > zombie.fencing_token());

        h.oracle.insert("lot_hist", "K2", 2).unwrap();
        fresh.step_once(false).await.unwrap();

        let cp_err = zombie.save_checkpoint_now().await.unwrap_err();
        assert!(matches!(cp_err, Error::StaleToken));
        assert!(zombie.is_lease_lost());
        assert!(matches!(
            zombie.step_once(false).await.unwrap_err(),
            Error::StaleToken
        ));

        h.assert_raw_v_matches("lot_hist", &h.oracle);
    })
    .await;
}

/// Scenario H: Leader dies -> lease expires -> standby pod campaigns and wins leadership within TTL.
#[tokio::test]
async fn scenario_h_leader_failover_re_elects_within_ttl() {
    with_timeout(async {
        let h = Harness::new("MFGA");
        let ttl = Duration::from_secs(15);

        let l1 = h
            .coord
            .campaign("pod-leader-1", ttl)
            .await
            .unwrap()
            .expect("pod-1 wins initial election");
        assert!(
            h.coord
                .campaign("pod-leader-2", ttl)
                .await
                .unwrap()
                .is_none()
        );

        h.clock.advance(Duration::from_secs(15));
        let l2 = h
            .coord
            .campaign("pod-leader-2", ttl)
            .await
            .unwrap()
            .expect("pod-2 wins after TTL");
        assert!(l2.token > l1.token);

        assert!(matches!(
            LeaderElection::renew(h.coord.as_ref(), &l1, ttl)
                .await
                .unwrap_err(),
            Error::StaleToken
        ));
    })
    .await;
}

/// Scenario J: Full snapshot fails mid-way (worker 1 crashes after leasing split 1);
/// split lease expires -> worker 2 retries it -> FullFinalize swaps under WriteGate;
/// live table untouched until swap and exact afterward.
#[tokio::test]
async fn scenario_j_full_snapshot_worker_crash_recovers_and_live_untouched_until_swap() {
    with_timeout(async {
        let h = Harness::new("MFGA");
        for i in 1..=20 {
            h.oracle
                .insert("full_tbl", format!("K{i:02}"), i * 5)
                .unwrap();
        }
        h.doris
            .write_raw(
                &lot_raw_batch(
                    &lot_schema("full_tbl"),
                    RawTarget::Live,
                    "seed",
                    &[("PRE_EXISTING", -1, 0, 0)],
                    1,
                    0,
                    "MFGA",
                )
                .unwrap(),
            )
            .await
            .unwrap();

        let cfg = FullJobConfig {
            table: "full_tbl".into(),
            schema: lot_schema("full_tbl"),
            worker_id: "fin-1".into(),
            job_id: 7,
            epoch: 0,
            target_splits: 4,
            drain_timeout: Duration::from_secs(5),
            backup_retention: Duration::from_secs(3600),
            readers: 4,
            snapshot_gss: true,
            fetch_rows: 1,
            load_rows: 50,
            resume: None,
        };
        let splits =
            FullJob::plan_and_enqueue(&cfg, h.oracle.as_ref(), h.doris.as_ref(), h.coord.as_ref())
                .await
                .unwrap();
        assert_eq!(splits.len(), 4);

        let r1 = h.reader("worker-1");
        let r2 = h.reader("worker-2");

        let crash = FullJob::run_one_chunk(
            &cfg,
            Arc::clone(&h.oracle) as _,
            Arc::clone(&h.doris) as _,
            &r1,
            true,
        )
        .await
        .unwrap();
        assert!(matches!(
            crash,
            ReaderStepOutcome::Failed {
                retryable: true,
                ..
            }
        ));

        let mut completed = 0usize;
        let mut total_rows = 0u64;
        for _ in 0..3 {
            if let ReaderStepOutcome::Completed { rows, .. } = FullJob::run_one_chunk(
                &cfg,
                Arc::clone(&h.oracle) as _,
                Arc::clone(&h.doris) as _,
                &r2,
                false,
            )
            .await
            .unwrap()
            {
                completed += 1;
                total_rows += rows;
            }
        }
        assert_eq!(completed, 3);
        assert!(lot_raw_v(&h.doris, "full_tbl").contains_key("PRE_EXISTING"));

        h.clock.advance(Duration::from_secs(11));
        if let ReaderStepOutcome::Completed { rows, .. } = FullJob::run_one_chunk(
            &cfg,
            Arc::clone(&h.oracle) as _,
            Arc::clone(&h.doris) as _,
            &r2,
            false,
        )
        .await
        .unwrap()
        {
            completed += 1;
            total_rows += rows;
        }
        assert_eq!(completed, 4);
        assert_eq!(total_rows, 20);

        // GO-13: the pre-swap count check accepts the exact count and refuses a mismatch in
        // either direction without touching the live table.
        let check = FullJob::check_shadow_before_swap(
            &cfg,
            h.doris.as_ref(),
            dse_engine::ShadowExpectation::Snapshot {
                written: total_rows,
            },
        )
        .await
        .unwrap();
        assert_eq!((check.shadow_rows, check.shortfall_rows), (20, 0));
        assert_eq!(
            dse_engine::ops_metrics::shadow_shortfall("full_tbl"),
            Some(0)
        );
        // Far more rows written than the shadow holds: rows are missing.
        let err = FullJob::check_shadow_before_swap(
            &cfg,
            h.doris.as_ref(),
            dse_engine::ShadowExpectation::Snapshot { written: 2_000 },
        )
        .await
        .unwrap_err();
        assert!(err.to_string().contains("swap refused"), "{err}");
        // Fewer rows written than the shadow holds (retried loads) is no shortfall.
        let c = FullJob::check_shadow_before_swap(
            &cfg,
            h.doris.as_ref(),
            dse_engine::ShadowExpectation::Snapshot { written: 19 },
        )
        .await
        .unwrap();
        assert_eq!(c.shortfall_rows, 0);
        // A small table gets no slack: one row missing is refused (review rv-ops2).
        let err = FullJob::check_shadow_before_swap(
            &cfg,
            h.doris.as_ref(),
            dse_engine::ShadowExpectation::Snapshot { written: 21 },
        )
        .await
        .unwrap_err();
        assert!(err.to_string().contains("swap refused"), "{err}");
        // The gauge carries a recorded shortfall for the alert and the runbook check.
        dse_engine::ops_metrics::record_shadow_shortfall("full_tbl", 10);
        assert_eq!(
            dse_engine::ops_metrics::shadow_shortfall("full_tbl"),
            Some(10)
        );
        assert!(
            dse_engine::ops_metrics::render_prometheus()
                .contains("dse_shadow_count_shortfall_rows{table=\"full_tbl\"} 10"),
        );
        assert!(
            dse_engine::verify_shadow_count("t", 5, dse_engine::ShadowExpectation::AtLeast(5))
                .is_ok()
        );
        assert!(
            dse_engine::verify_shadow_count("t", 4, dse_engine::ShadowExpectation::AtLeast(5))
                .is_err()
        );
        assert!(lot_raw_v(&h.doris, "full_tbl").contains_key("PRE_EXISTING"));

        let (receipt, retention) = FullJob::finalize(
            &cfg,
            total_rows,
            h.doris.as_ref(),
            &h.gate,
            h.clock.as_ref(),
        )
        .await
        .unwrap();
        assert_eq!(receipt.live_rows_after_swap, 20);
        assert_eq!(receipt.backup_rows_in_shadow, 1);
        assert!(retention.retain_until_ms > retention.swapped_at_ms);
        h.assert_raw_v_matches("full_tbl", &h.oracle);
    })
    .await;
}

/// Scenario K: BatchIncr overlap with same-timestamp ties across two rounds ->
/// no missed rows, and older values re-read in overlap never overwrite newer values (__seq).
#[tokio::test]
async fn scenario_k_batch_incr_overlap_and_sequence_column_monotonicity() {
    with_timeout(async {
        let h = Harness::new("MFGA");
        let reader = h.reader("incr-worker");
        let base_cfg = BatchIncrConfig {
            table: "orders_incr".into(),
            schema: lot_schema("orders_incr"),
            worker_id: "incr-1".into(),
            job_id: 1,
            epoch: 0,
            lease_ttl: Duration::from_secs(30),
            overlap: Duration::from_secs(60),
            numeric_overlap: 0,
            safety_buffer: Duration::from_secs(5),
            max_split_window: Duration::from_secs(30),
            max_splits: 16,
            watermark_indexed: true,
            flush_rows: 10_000,
            flush_bytes: 64 << 20,
        };

        // A row two hours older than everything else: the first round (no watermark yet) must
        // read from the beginning, not from `to - overlap` or `now`.
        h.oracle.insert("orders_incr", "O0", 7).unwrap();
        h.clock.advance(Duration::from_secs(2 * 3600));

        // Round 1 (initial watermark = None): 3 rows at t0 (same timestamp!) -> 1 open-lower split
        h.oracle.insert("orders_incr", "O1", 10).unwrap();
        h.oracle.insert("orders_incr", "O2", 20).unwrap();
        h.oracle.insert("orders_incr", "O3", 30).unwrap();
        h.clock.advance(Duration::from_secs(10)); // past safety_buffer (5s)

        let r1 = BatchIncrJob::run_round(
            &base_cfg,
            Arc::clone(&h.coord) as _,
            Arc::clone(&h.oracle) as _,
            Arc::clone(&h.doris) as _,
            Arc::clone(&h.coord) as _,
            Arc::clone(&h.coord) as _,
            &reader,
            &h.gate,
            RawTarget::Live,
            None,
        )
        .await
        .unwrap();
        assert_eq!(r1.rows_written, 4);
        assert_eq!(r1.splits_executed, 1);
        assert!(lot_raw_v(&h.doris, "orders_incr").contains_key("O0"));
        assert!(r1.from_ms.is_none());

        // Verify max_splits cap prevents runaway splits on a wide bounded window (1h / 30s = 120 > 8)
        let mut cfg_big = base_cfg.clone();
        cfg_big.job_id = 90;
        cfg_big.max_splits = 8;
        let big_to = h.oracle.current_time_ms();
        let big_from = big_to - 3_600 * 1000;
        let r_big = BatchIncrJob::run_round(
            &cfg_big,
            Arc::clone(&h.coord) as _,
            Arc::clone(&h.oracle) as _,
            Arc::clone(&h.doris) as _,
            Arc::clone(&h.coord) as _,
            Arc::clone(&h.coord) as _,
            &reader,
            &h.gate,
            RawTarget::Live,
            Some((big_from, Some(big_to))),
        )
        .await
        .unwrap();
        assert!(r_big.splits_executed <= 8);

        // Update O2 to newer value 200 at t0 + 10s, and insert O4
        h.oracle.update("orders_incr", "O2", "O2", 200).unwrap();
        h.oracle.insert("orders_incr", "O4", 40).unwrap();
        h.clock.advance(Duration::from_secs(10));

        // Round 2: bounded window (W - 60s, now - 5s] = 70s > max_split_window (30s) -> 3 splits!
        let mut cfg2 = base_cfg.clone();
        cfg2.job_id = 2;
        let r2 = BatchIncrJob::run_round(
            &cfg2,
            Arc::clone(&h.coord) as _,
            Arc::clone(&h.oracle) as _,
            Arc::clone(&h.doris) as _,
            Arc::clone(&h.coord) as _,
            Arc::clone(&h.coord) as _,
            &reader,
            &h.gate,
            RawTarget::Live,
            None,
        )
        .await
        .unwrap();
        assert!(r2.rows_written >= 4); // overlap re-read O1..O4
        assert!(r2.splits_executed >= 2);

        // Manually attempt a stale write for O2 with an older timestamp -> __seq must reject it!
        h.doris
            .write_raw(
                &lot_raw_batch(
                    &lot_schema("orders_incr"),
                    RawTarget::Live,
                    "stale_overlap",
                    &[("O2", 1, 1, 0)],
                    1,
                    0,
                    "MFGA",
                )
                .unwrap(),
            )
            .await
            .unwrap();

        h.assert_raw_v_matches("orders_incr", &h.oracle);
        assert_eq!(lot_raw_v(&h.doris, "orders_incr")["O2"].value, 200);
    })
    .await;
}

/// Scenario K2: BatchIncr on an exact-NUMBER watermark (`ROW_VERSION`, Int64): the window top
/// is `MAX(watermark)` (no clock), bounds are integer positions, `__seq` follows the number,
/// and an empty table reads nothing and saves no watermark.
#[tokio::test]
async fn scenario_k2_batch_incr_on_a_numeric_watermark() {
    use dse_engine::testkit::ROW_VERSION;
    with_timeout(async {
        let h = Harness::new("MFGA");
        let reader = h.reader("incr-worker");
        let schema = Arc::new(
            (*lot_schema("ver_incr"))
                .clone()
                .with_watermark(ROW_VERSION)
                .unwrap(),
        );
        assert!(schema.watermark_kind().unwrap().is_number());
        h.oracle.create_table(Arc::clone(&schema));
        let mut cfg = BatchIncrConfig {
            table: "ver_incr".into(),
            schema,
            worker_id: "incr-1".into(),
            job_id: 1,
            epoch: 0,
            lease_ttl: Duration::from_secs(30),
            overlap: Duration::from_secs(3600),
            numeric_overlap: 1,
            safety_buffer: Duration::from_secs(5),
            max_split_window: Duration::from_secs(30),
            max_splits: 4,
            watermark_indexed: true,
            flush_rows: 10_000,
            flush_bytes: 64 << 20,
        };
        let round = |cfg: BatchIncrConfig| {
            let h = &h;
            let reader = &reader;
            async move {
                BatchIncrJob::run_round(
                    &cfg,
                    Arc::clone(&h.coord) as _,
                    Arc::clone(&h.oracle) as _,
                    Arc::clone(&h.doris) as _,
                    Arc::clone(&h.coord) as _,
                    Arc::clone(&h.coord) as _,
                    reader,
                    &h.gate,
                    RawTarget::Live,
                    None,
                )
                .await
                .unwrap()
            }
        };

        // Empty table: nothing read, no watermark saved.
        let r0 = round(cfg.clone()).await;
        assert_eq!((r0.splits_executed, r0.rows_written), (0, 0));

        for (i, v) in [10, 20, 30].into_iter().enumerate() {
            h.oracle.insert("ver_incr", format!("V{i}"), v).unwrap();
        }
        // No clock advance: a numeric window does not wait for the safety buffer.
        cfg.job_id = 2;
        let r1 = round(cfg.clone()).await;
        assert_eq!(r1.rows_written, 3);
        assert_eq!(r1.to_ms, 3, "top = MAX(ROW_VERSION)");
        h.assert_raw_v_matches("ver_incr", &h.oracle);

        // Nothing new: W - overlap = 2 < MAX = 3 re-reads only the overlap row.
        cfg.job_id = 3;
        let r2 = round(cfg.clone()).await;
        assert_eq!((r2.from_ms, r2.to_ms, r2.rows_written), (Some(2), 3, 1));

        // Updates raise the version; a wide window splits by max_splits only.
        h.oracle.update("ver_incr", "V0", "V0", 11).unwrap();
        for i in 3..20 {
            h.oracle.insert("ver_incr", format!("V{i}"), i).unwrap();
        }
        cfg.job_id = 4;
        let r3 = round(cfg.clone()).await;
        assert_eq!((r3.from_ms, r3.to_ms), (Some(2), 21));
        assert!(r3.splits_executed <= 4 && r3.splits_executed >= 2, "{r3:?}");
        h.assert_raw_v_matches("ver_incr", &h.oracle);

        // A stale write of V0 with a lower version loses to the raw row (__seq by number).
        h.doris
            .write_raw(
                &lot_raw_batch(
                    &cfg.schema,
                    RawTarget::Live,
                    "stale_ver",
                    &[("V0", 1, 1, 0)],
                    1,
                    0,
                    "MFGA",
                )
                .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(lot_raw_v(&h.doris, "ver_incr")["V0"].value, 11);
    })
    .await;
}

/// Scenario K3: a late commit on a NUMBER watermark (review of GC-04). Session A takes
/// version 4 but commits after session B's version 5 and after a round read `MAX = 5`. The
/// next round reads `(5 - overlap, ...]`, so the overlap must be larger than the gap (1): with
/// 0 or 1 the row is lost for good, with 2 it is captured.
#[tokio::test]
async fn scenario_k3_numeric_watermark_late_commit_needs_an_overlap() {
    use dse_engine::testkit::ROW_VERSION;
    async fn run(overlap_units: u64) -> bool {
        let h = Harness::new("MFGA");
        let reader = h.reader("incr-worker");
        let table = "late_incr";
        let schema = Arc::new(
            (*lot_schema(table))
                .clone()
                .with_watermark(ROW_VERSION)
                .unwrap(),
        );
        h.oracle.create_table(Arc::clone(&schema));
        let cfg = |job_id| BatchIncrConfig {
            table: table.into(),
            schema: Arc::clone(&schema),
            worker_id: "incr-1".into(),
            job_id,
            epoch: 0,
            lease_ttl: Duration::from_secs(30),
            overlap: Duration::from_secs(3600),
            numeric_overlap: overlap_units,
            safety_buffer: Duration::from_secs(5),
            max_split_window: Duration::from_secs(30),
            max_splits: 4,
            watermark_indexed: true,
            flush_rows: 10_000,
            flush_bytes: 64 << 20,
        };
        let round = |job_id| {
            let (h, reader, cfg) = (&h, &reader, cfg(job_id));
            async move {
                BatchIncrJob::run_round(
                    &cfg,
                    Arc::clone(&h.coord) as _,
                    Arc::clone(&h.oracle) as _,
                    Arc::clone(&h.doris) as _,
                    Arc::clone(&h.coord) as _,
                    Arc::clone(&h.coord) as _,
                    reader,
                    &h.gate,
                    RawTarget::Live,
                    None,
                )
                .await
                .unwrap()
            }
        };
        for i in 0..3 {
            h.oracle.insert(table, format!("K{i}"), i).unwrap(); // versions 1..=3
        }
        let tx = h.oracle.begin_tx(table);
        h.oracle.tx_insert(tx, "LATE", 40).unwrap(); // version 4, not committed yet
        h.oracle.insert(table, "K3", 3).unwrap(); // version 5, committed first
        let r1 = round(1).await;
        assert_eq!(
            (r1.to_ms, r1.rows_written),
            (5, 4),
            "LATE is invisible to round 1"
        );
        h.oracle.commit_tx(tx).unwrap();
        let r2 = round(2).await;
        assert_eq!(r2.from_ms, Some(5 - overlap_units as i64));
        lot_raw_v(&h.doris, table).contains_key("LATE")
    }
    with_timeout(async {
        assert!(!run(0).await, "overlap 0 loses the late commit");
        assert!(
            !run(1).await,
            "the lower bound is exclusive: overlap = gap still loses it"
        );
        assert!(run(2).await, "an overlap larger than the gap captures it");
    })
    .await;
}

/// Counts raw writes (one per streamed piece of a split).
struct CountingWriter(Arc<FakeDoris>, std::sync::atomic::AtomicUsize);

#[async_trait::async_trait]
impl RawWriter for CountingWriter {
    async fn write_raw(&self, batch: &dse_engine::RawWriteBatch) -> dse_core::Result<u64> {
        self.1.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        self.0.write_raw(batch).await
    }
}

/// Scenario K4: round shapes and their load budget (design 6). Without a usable watermark
/// index a round is one statement: a number reads `wm > W - overlap` with no `MAX` query and
/// takes the new `W` from the rows read (unchanged when nothing is read, never the lower
/// bound); the read streams into raw writes of at most `flush_rows`. With an index: one
/// `MAX` plus range splits, as before.
#[tokio::test]
async fn scenario_k4_round_shape_and_load_budget_by_watermark_index() {
    use dse_engine::testkit::ROW_VERSION;
    with_timeout(async {
        for indexed in [false, true] {
            let h = Harness::new("MFGA");
            let reader = h.reader("incr-worker");
            let table = "shape_incr";
            let schema = Arc::new(
                (*lot_schema(table))
                    .clone()
                    .with_watermark(ROW_VERSION)
                    .unwrap(),
            );
            h.oracle.create_table(Arc::clone(&schema));
            let writer = Arc::new(CountingWriter(
                Arc::clone(&h.doris),
                std::sync::atomic::AtomicUsize::new(0),
            ));
            let cfg = |job_id| BatchIncrConfig {
                table: table.into(),
                schema: Arc::clone(&schema),
                worker_id: "incr-1".into(),
                job_id,
                epoch: 0,
                lease_ttl: Duration::from_secs(30),
                overlap: Duration::from_secs(3600),
                numeric_overlap: 2,
                safety_buffer: Duration::from_secs(5),
                max_split_window: Duration::from_secs(30),
                max_splits: 8,
                watermark_indexed: indexed,
                flush_rows: 4,
                flush_bytes: 64 << 20,
            };
            let round = |job_id| {
                let (h, reader, cfg, writer) = (&h, &reader, cfg(job_id), Arc::clone(&writer));
                async move {
                    BatchIncrJob::run_round(
                        &cfg,
                        Arc::clone(&h.coord) as _,
                        Arc::clone(&h.oracle) as _,
                        writer as _,
                        Arc::clone(&h.coord) as _,
                        Arc::clone(&h.coord) as _,
                        reader,
                        &h.gate,
                        RawTarget::Live,
                        None,
                    )
                    .await
                    .unwrap()
                }
            };
            let writes = || writer.1.load(std::sync::atomic::Ordering::Relaxed);

            // Empty table.
            let r0 = round(1).await;
            assert_eq!(r0.rows_written, 0);
            for i in 0..10 {
                h.oracle.insert(table, format!("K{i}"), i).unwrap(); // versions 1..=10
            }
            let r1 = round(2).await;
            assert_eq!(r1.rows_written, 10);
            assert_eq!(r1.new_watermark_ms, 10, "W = MAX = largest value read");
            h.assert_raw_v_matches(table, &h.oracle);
            // Nothing new: re-reads the overlap (values 9, 10), W unchanged.
            let r2 = round(3).await;
            assert_eq!(
                (r2.from_ms, r2.rows_written, r2.new_watermark_ms),
                (Some(8), 2, 10)
            );
            if indexed {
                assert_eq!(h.oracle.max_watermark_calls(), 3, "one MAX per round");
                assert!(
                    r1.splits_executed == 1 && r2.splits_executed == 2,
                    "{r1:?} {r2:?}"
                );
            } else {
                assert_eq!(h.oracle.max_watermark_calls(), 0, "no MAX query");
                assert_eq!((r1.splits_executed, r2.splits_executed), (1, 1));
                // 10 rows streamed in pieces of at most 4 rows (FakeOracle reads one batch
                // per split, so pieces follow its batches: at least one write per round).
                assert!(writes() >= 2, "{}", writes());
                assert_eq!(r1.to_ms, 10);
            }
            // A wide window of new rows: still one statement without an index.
            for i in 10..40 {
                h.oracle.insert(table, format!("K{i}"), i).unwrap(); // versions 11..=40
            }
            let r3 = round(4).await;
            assert_eq!((r3.rows_written, r3.new_watermark_ms), (32, 40));
            assert_eq!(r3.splits_executed, if indexed { 8 } else { 1 });
            h.assert_raw_v_matches(table, &h.oracle);
        }
    })
    .await;
}

/// A late commit on an unindexed NUMBER watermark (single-read round, W from the rows read):
/// the overlap rule is the same as with `MAX` (lost with overlap 1, captured with 2).
#[tokio::test]
async fn scenario_k4b_single_read_late_commit_follows_the_overlap_rule() {
    use dse_engine::testkit::ROW_VERSION;
    async fn run(overlap_units: u64) -> bool {
        let h = Harness::new("MFGA");
        let reader = h.reader("incr-worker");
        let table = "late_single";
        let schema = Arc::new(
            (*lot_schema(table))
                .clone()
                .with_watermark(ROW_VERSION)
                .unwrap(),
        );
        h.oracle.create_table(Arc::clone(&schema));
        let cfg = |job_id| BatchIncrConfig {
            table: table.into(),
            schema: Arc::clone(&schema),
            worker_id: "incr-1".into(),
            job_id,
            epoch: 0,
            lease_ttl: Duration::from_secs(30),
            overlap: Duration::from_secs(3600),
            numeric_overlap: overlap_units,
            safety_buffer: Duration::from_secs(5),
            max_split_window: Duration::from_secs(30),
            max_splits: 8,
            watermark_indexed: false,
            flush_rows: 10_000,
            flush_bytes: 64 << 20,
        };
        let round = |job_id| {
            let (h, reader, cfg) = (&h, &reader, cfg(job_id));
            async move {
                BatchIncrJob::run_round(
                    &cfg,
                    Arc::clone(&h.coord) as _,
                    Arc::clone(&h.oracle) as _,
                    Arc::clone(&h.doris) as _,
                    Arc::clone(&h.coord) as _,
                    Arc::clone(&h.coord) as _,
                    reader,
                    &h.gate,
                    RawTarget::Live,
                    None,
                )
                .await
                .unwrap()
            }
        };
        for i in 0..3 {
            h.oracle.insert(table, format!("K{i}"), i).unwrap();
        }
        let tx = h.oracle.begin_tx(table);
        h.oracle.tx_insert(tx, "LATE", 40).unwrap(); // version 4, uncommitted
        h.oracle.insert(table, "K3", 3).unwrap(); // version 5
        assert_eq!(round(1).await.new_watermark_ms, 5);
        h.oracle.commit_tx(tx).unwrap();
        round(2).await;
        lot_raw_v(&h.doris, table).contains_key("LATE")
    }
    with_timeout(async {
        assert!(!run(1).await, "overlap = gap loses it, as with MAX");
        assert!(run(2).await, "overlap > gap captures it");
    })
    .await;
}

/// Scenario L: DataInit (CDC) under continuous I/U/D, UK-changing updates, and long transactions:
/// - Zero user-visible regression at every single step
/// - WriteGate protects the swap (0 unsynchronized swaps)
/// - Post-swap rewind runs idempotently
/// - Final raw_v matches Oracle exactly
#[tokio::test]
async fn scenario_l_datainit_cdc_continuous_writes_no_regression_and_exact_convergence() {
    with_timeout(async {
        let h = Harness::new("MFGA");
        let mut cfg = CdcStreamConfig::default_for(lot_schema("lot_hist"), "pod-1");
        cfg.trigger.max_wait = Duration::ZERO;
        cfg.checkpoint_interval = Duration::ZERO;
        let mut cdc = h
            .start_cdc_with_cfg(cfg, Arc::clone(&h.oracle))
            .await
            .unwrap();

        for i in 1..=10 {
            h.oracle
                .insert("lot_hist", format!("K{i:02}"), i * 10)
                .unwrap();
        }
        cdc.step_once(false).await.unwrap();
        h.assert_raw_v_matches("lot_hist", &h.oracle);

        let pre_versions: BTreeMap<String, u64> = lot_raw_v(&h.doris, "lot_hist")
            .into_iter()
            .map(|(k, r)| (k, r.source_version))
            .collect();

        let long_tx = h.oracle.begin_tx("lot_hist");
        h.oracle.tx_insert(long_tx, "K_LONG", 555).unwrap();

        let mut di = DataInitCdcSession::begin(
            DataInitCdcConfig {
                table: "lot_hist".into(),
                worker_id: "datainit-1".into(),
                job_id: 99,
                target_splits: 3,
                drain_timeout: Duration::from_secs(5),
                rewind_window: Duration::from_secs(1800),
                backup_retention: Duration::from_secs(3600),
            },
            &cdc,
            h.oracle.as_ref(),
            h.doris.as_ref(),
        )
        .await
        .unwrap();
        assert_eq!(di.captured_p(), 10);

        let mut step_num = 0;
        while !di.is_done() {
            step_num += 1;
            match step_num {
                1 => {
                    h.oracle.update("lot_hist", "K01", "K01", 111).unwrap();
                    h.oracle.delete("lot_hist", "K02").unwrap();
                }
                2 => {
                    h.oracle
                        .update("lot_hist", "K03", "K03_RENAMED", 333)
                        .unwrap();
                    h.oracle.insert("lot_hist", "K_NEW", 888).unwrap();
                }
                3 => {
                    h.oracle.commit_tx(long_tx).unwrap();
                }
                4 => {
                    h.oracle.update("lot_hist", "K04", "K04", 444).unwrap();
                }
                _ => {}
            }

            h.clock.advance(Duration::from_secs(1));
            cdc.step_once(false).await.unwrap();
            di.advance_step(
                &cdc,
                h.oracle.as_ref(),
                h.doris.as_ref(),
                h.doris.as_ref(),
                h.doris.as_ref(),
                h.doris.as_ref(),
                &h.gate,
                h.clock.as_ref(),
            )
            .await
            .unwrap();

            let live_now = lot_raw_v(&h.doris, "lot_hist");
            for (k, r) in &live_now {
                if let Some(&old_ver) = pre_versions.get(k) {
                    assert!(
                        r.source_version >= old_ver,
                        "user-visible regression on key {k}: version {} < pre-DataInit {}",
                        r.source_version,
                        old_ver
                    );
                }
            }
        }

        assert_eq!(di.phase(), DataInitPhase::Done);
        assert!(di.rewind_batches_replayed() >= 1);
        assert!(di.retention().is_some());
        assert_eq!(h.doris.unsynchronized_swaps(), 0);
        assert_eq!(h.doris.lost_writes_during_swap(), 0);
        assert_eq!(h.doris.misrouted_applies_during_swap(), 0);

        cdc.step_once(false).await.unwrap();
        h.assert_raw_v_matches("lot_hist", &h.oracle);
    })
    .await;
}

/// Scenario M: SwitchSource (light, MFGA -> MFGB with independent SERIAL_IDs):
/// stops MFGA enumerator, increments epoch + 1, binary-searches 30m rewind on MFGB,
/// starts new enumerator -> raw_v matches MFGB exactly.
#[tokio::test]
async fn scenario_m_switch_source_light_increments_epoch_and_replays_from_standby() {
    with_timeout(async {
        let h = Harness::new("MFGA");
        // Attach standby MFGB starting at a totally different SERIAL_ID offset (500_000!)
        let mfgb = h.oracle.spawn_standby("MFGB", 500_000);

        let mut cfg = CdcStreamConfig::default_for(lot_schema("lot_hist"), "pod-1");
        cfg.lease_ttl = Duration::from_secs(120);
        // The rewind starts before every MFGB serial (hw 0, 500k below them): read it inline.
        cfg.parallel_split_threshold = 1_000_000;
        cfg.trigger.max_wait = Duration::ZERO;
        cfg.checkpoint_interval = Duration::ZERO;
        let mut cdc = h
            .start_cdc_with_cfg(cfg.clone(), Arc::clone(&h.oracle))
            .await
            .unwrap();

        // Steady traffic on MFGA (mirrored to MFGB with independent serials)
        for i in 1..=5 {
            h.oracle
                .insert("lot_hist", format!("K{i}"), i * 10)
                .unwrap();
            cdc.step_once(false).await.unwrap();
            h.clock.advance(Duration::from_secs(60));
        }
        assert_eq!(cdc.epoch(), 0);
        h.assert_raw_v_matches("lot_hist", &h.oracle);

        // MFGA stops (detach mirrors); MFGB receives new traffic directly
        h.oracle.detach_mirrors();
        mfgb.update("lot_hist", "K2", "K2", 2222).unwrap();
        mfgb.insert("lot_hist", "K_MFGB_ONLY", 9999).unwrap();

        // SwitchSource (light): epoch 0 -> 1, 30-minute binary search rewind on MFGB
        let (mut cdc_b, sw) = switch_source_light(
            cdc,
            cfg,
            RewindPolicy::new(Duration::from_secs(1800), Duration::from_secs(1800)),
            Arc::clone(&h.coord) as _,
            Arc::clone(&mfgb) as _,
            Arc::clone(&h.doris) as _,
            Arc::clone(&h.doris) as _,
            Arc::clone(&h.coord) as _,
            Arc::clone(&h.coord) as _,
            h.gate.clone(),
            Arc::clone(&h.notifier) as _,
            h.pause.clone(),
            h.shutdown.clone(),
            Arc::clone(&h.clock) as _,
            Arc::clone(&h.dual_apply),
        )
        .await
        .unwrap();

        assert_eq!(sw.old_epoch, 0);
        assert_eq!(sw.new_epoch, 1);
        assert_eq!(sw.new_source_name, "MFGB");
        assert_eq!(cdc_b.epoch(), 1);
        // Every MFGB row is inside the rewind: the predecessor of the first one is 0 (no serial
        // before it), not `first - 1`.
        assert_eq!(sw.start_serial_hw, 0);
        assert!(sw.plan.coverage_ms.is_some());
        assert_eq!(sw.plan.switch_max_serial, 500_006);

        cdc_b.step_once(false).await.unwrap();
        h.assert_raw_v_matches("lot_hist", &mfgb);
        assert_eq!(lot_raw_v(&h.doris, "lot_hist")["K2"].value, 2222);
        assert_eq!(lot_raw_v(&h.doris, "lot_hist")["K_MFGB_ONLY"].value, 9999);
    })
    .await;
}

/// Scenario N: Doris OOM (`MEM_LIMIT_EXCEEDED`) triggers AIMD halving until batches fit,
/// recovers slowly after consecutive successes, loses zero data, and pauses + notifies at floor.
#[tokio::test]
async fn scenario_n_oom_aimd_halving_recovery_and_floor_pause() {
    with_timeout(async {
        let h = Harness::new("MFGA");
        let mut cfg = CdcStreamConfig::default_for(lot_schema("lot_hist"), "pod-1");
        cfg.trigger.max_wait = Duration::ZERO;
        cfg.aimd_initial = 16;
        cfg.aimd_floor = 2;
        cfg.aimd_ceiling = 32;
        cfg.aimd_successes_to_grow = 2;
        let mut cdc = h
            .start_cdc_with_cfg(cfg, Arc::clone(&h.oracle))
            .await
            .unwrap();

        h.doris.set_oom_row_threshold(4);
        for i in 1..=12 {
            h.oracle.insert("lot_hist", format!("K{i:02}"), i).unwrap();
        }

        let out = cdc.step_once(false).await.unwrap();
        assert!(matches!(
            out,
            CdcStepOutcome::Processed {
                rows_logged: 12,
                ..
            }
        ));
        assert!(cdc.aimd_batch_size() <= 5);
        h.assert_raw_v_matches("lot_hist", &h.oracle);

        h.doris.set_oom_row_threshold(100);
        let size_before = cdc.aimd_batch_size();
        for i in 13..=16 {
            h.oracle.insert("lot_hist", format!("K{i:02}"), i).unwrap();
            cdc.step_once(false).await.unwrap();
        }
        assert!(cdc.aimd_batch_size() > size_before);
        h.assert_raw_v_matches("lot_hist", &h.oracle);

        h.doris.set_oom_row_threshold(0);
        h.oracle.insert("lot_hist", "K_FLOOR", 999).unwrap();
        for secs in [2, 4, 8] {
            assert_eq!(
                cdc.step_once(false).await.unwrap(),
                CdcStepOutcome::RetryingOnOom
            );
            assert_eq!(cdc.oom_retry_delay(), Some(Duration::from_secs(secs)));
            assert!(!h.pause.is_paused("lot_hist"));
            assert_eq!(
                cdc.step_once(false).await.unwrap(),
                CdcStepOutcome::RetryingOnOom
            );
            h.clock.advance(Duration::from_secs(secs));
        }
        let paused = cdc.step_once(false).await.unwrap();
        assert_eq!(paused, CdcStepOutcome::PausedOnOom);
        assert!(h.pause.is_paused("lot_hist"));
        assert!(!h.notifier.alerts().is_empty());

        h.doris.set_oom_row_threshold(100);
        h.pause.resume("lot_hist");
        cdc.step_once(false).await.unwrap();
        h.assert_raw_v_matches("lot_hist", &h.oracle);
    })
    .await;
}

/// Prove BOTH sides of Stage 0 Spike 3:
/// 1. Without WriteGate, a swap while a Live write is in flight silently drops rows in FakeDoris.
/// 2. With WriteGate, swap waits/drains in-flight writes (or aborts & alerts on drain timeout).
#[tokio::test]
async fn write_gate_prevents_doris_spike3_silent_loss_and_aborts_on_drain_timeout() {
    with_timeout(async {
        let doris = FakeDoris::new();
        doris.prepare_shadow("t1").await.unwrap();
        let barrier = Arc::new(InFlightWriteBarrier::default());
        doris.set_write_barrier(Some(Arc::clone(&barrier)));

        let doris_w = Arc::clone(&doris);
        let write_task = tokio::spawn(async move {
            doris_w
                .write_raw(
                    &lot_raw_batch(
                        &lot_schema("t1"),
                        RawTarget::Live,
                        "in_flight",
                        &[("LOST_KEY", 42, 1, 1)],
                        10,
                        0,
                        "MFGA",
                    )
                    .unwrap(),
                )
                .await
        });

        barrier.entered.notified().await;
        doris.swap_shadow("t1").await.unwrap();
        barrier.release.notify_waiters();
        let written = write_task.await.unwrap().unwrap();
        assert_eq!(written, 1);
        assert_eq!(doris.unsynchronized_swaps(), 1);
        assert_eq!(doris.lost_writes_during_swap(), 1);
        assert!(!lot_raw_v(&doris, "t1").contains_key("LOST_KEY"));

        let h = Harness::new("MFGA");
        let held_shared = h.gate.acquire_shared("t1", "writer-1").await.unwrap();
        let gate_clone = h.gate.clone();
        let clock_clone = Arc::clone(&h.clock);

        let swap_task = tokio::spawn(async move {
            gate_clone
                .acquire_exclusive(
                    "t1",
                    "swapper-1",
                    Duration::from_secs(5),
                    Duration::from_millis(2),
                )
                .await
        });

        tokio::time::sleep(Duration::from_millis(10)).await;
        clock_clone.advance(Duration::from_secs(6));
        let err = swap_task
            .await
            .unwrap()
            .err()
            .expect("swap must abort on drain timeout");
        assert!(matches!(err, Error::Busy));
        assert!(!h.notifier.alerts().is_empty());

        held_shared.release().await.unwrap();
        let excl = h
            .gate
            .acquire_exclusive("t1", "swapper-2", Duration::from_secs(5), Duration::ZERO)
            .await
            .unwrap();
        assert!(
            h.gate
                .try_acquire_shared("t1", "writer-2")
                .await
                .unwrap()
                .is_none()
        );
        excl.release().await.unwrap();
        let p2 = h.gate.acquire_shared("t1", "writer-2").await.unwrap();
        p2.release().await.unwrap();
    })
    .await;
}

/// Verify runtime controls: pause/resume keeps lease & freezes checkpoint, graceful shutdown
/// releases lease, parallel backlog splits route through WorkQueue + ReaderRuntime, and DataInitIncr works.
#[tokio::test]
async fn runtime_pause_resume_graceful_shutdown_parallel_backlog_and_datainit_incr() {
    with_timeout(async {
        let h = Harness::new("MFGA");
        let mut cfg = CdcStreamConfig::default_for(lot_schema("lot_hist"), "pod-1");
        cfg.trigger.max_wait = Duration::ZERO;
        cfg.parallel_split_threshold = 5;
        cfg.parallel_split_size = 3;
        let mut cdc = h
            .start_cdc_with_cfg(cfg, Arc::clone(&h.oracle))
            .await
            .unwrap();

        h.pause.pause("lot_hist");
        h.oracle.insert("lot_hist", "P1", 1).unwrap();
        assert_eq!(cdc.step_once(false).await.unwrap(), CdcStepOutcome::Paused);
        assert_eq!(cdc.high_watermark(), 0);
        assert!(
            h.coord
                .acquire("enum:lot_hist", "pod-2", Duration::from_secs(10))
                .await
                .unwrap()
                .is_none()
        );
        h.pause.resume("lot_hist");

        for i in 2..=8 {
            h.oracle.insert("lot_hist", format!("P{i}"), i).unwrap();
        }
        let out = cdc.step_once(false).await.unwrap();
        assert_eq!(out, CdcStepOutcome::EnqueuedBacklogSplits(3));

        let reader = h.reader("reader-1");
        for _ in 0..3 {
            let leased = h
                .coord
                .lease("reader-1", 1, Duration::from_secs(10))
                .await
                .unwrap();
            assert_eq!(leased.len(), 1);
            let rows = cdc.ingest_parallel_split(&leased[0].split).await.unwrap();
            assert!(rows > 0);
            h.coord.complete(&leased[0].lease).await.unwrap();
        }
        cdc.step_once(false).await.unwrap();
        h.assert_raw_v_matches("lot_hist", &h.oracle);

        cdc.graceful_shutdown().await.unwrap();
        let new_lease = h
            .coord
            .acquire("enum:lot_hist", "pod-2", Duration::from_secs(10))
            .await
            .unwrap();
        assert!(new_lease.is_some());

        h.oracle.insert("incr_di", "A1", 10).unwrap();
        h.oracle.insert("incr_di", "A2", 20).unwrap();
        h.clock.advance(Duration::from_secs(10));
        let incr_cfg = BatchIncrConfig {
            table: "incr_di".into(),
            schema: lot_schema("incr_di"),
            worker_id: "di-incr".into(),
            job_id: 30,
            epoch: 0,
            lease_ttl: Duration::from_secs(30),
            overlap: Duration::from_secs(60),
            numeric_overlap: 0,
            safety_buffer: Duration::from_secs(1),
            max_split_window: Duration::from_secs(300),
            max_splits: 16,
            watermark_indexed: true,
            flush_rows: 10_000,
            flush_bytes: 64 << 20,
        };
        let full_cfg = FullJobConfig {
            table: "incr_di".into(),
            schema: lot_schema("incr_di"),
            worker_id: "di-incr".into(),
            job_id: 31,
            epoch: 0,
            target_splits: 2,
            drain_timeout: Duration::from_secs(5),
            backup_retention: Duration::from_secs(3600),
            readers: 2,
            snapshot_gss: true,
            fetch_rows: 1,
            load_rows: 50,
            resume: None,
        };
        let (receipt, _) = DataInitIncrJob::run(
            &incr_cfg,
            &full_cfg,
            Arc::clone(&h.coord) as _,
            Arc::clone(&h.oracle) as _,
            Arc::clone(&h.doris) as _,
            Arc::clone(&h.doris) as _,
            Arc::clone(&h.coord) as _,
            Arc::clone(&h.coord) as _,
            &reader,
            &h.gate,
            h.clock.as_ref(),
        )
        .await
        .unwrap();
        assert_eq!(receipt.live_rows_after_swap, 2);
        h.assert_raw_v_matches("incr_di", &h.oracle);
    })
    .await;
}

/// Regression tests for ALL 3 CDC/SwitchSource/DataInit design findings:
/// 1. `rewind_apply_barrier` (`cdc.rs`): SwitchSource rewind spans multiple poll+apply batches
///    (`max_poll_serials = Some(1)`) on a key updated in epoch 0 after the rewind start;
///    without the barrier, early rewind batches regress `raw_v` backwards in time!
/// 2. `epoch_filter` in `DataInit` (`jobs.rs` CatchUp/ReadyToSwap): MFGA (epoch 0, serial 500_000+)
///    inserts `K_DEL`; SwitchSource to MFGB (epoch 1, serial 10+); MFGB deletes `K_DEL` at serial 11;
///    DataInit runs with `P = 11`. Without `epoch_filter`, MFGA's old epoch-0 INSERT (`500_000 > 11`)
///    RESURRECTS `K_DEL` in `Shadow` -> `raw_v`!
/// 3. `epoch_filter` in `CdcStream` dual-apply (`cdc.rs`): an unapplied epoch-0 batch containing
///    `K_DUAL_DEL` (`serial 500_000`) remains in `log` across SwitchSource; after `K_DUAL_DEL` is
///    deleted in epoch 1 and DataInit enables dual-apply, `apply_pending_batches` covers the old
///    batch. Without `epoch_filter: Some(dual.epoch)`, dual-apply RESURRECTS `K_DUAL_DEL` in `Shadow`!
#[tokio::test]
async fn switch_source_multi_batch_rewind_and_post_switch_datainit_have_zero_regression() {
    with_timeout(async {
        let h = Harness::new("MFGA");
        // MFGA serials start at 500_000; MFGB serials start at 10 (strictly lower than MFGA!)
        let mfga = FakeOracle::with_start_serial("MFGA", Arc::clone(&h.clock) as _, 500_000);
        let mfgb = mfga.spawn_standby("MFGB", 10);

        let mut cfg = CdcStreamConfig::default_for(lot_schema("lot_hist"), "pod-1");
        // Outlives the one-hour jump that puts the history before the rewind start.
        cfg.lease_ttl = Duration::from_secs(7200);
        cfg.trigger.max_wait = Duration::ZERO;
        cfg.checkpoint_interval = Duration::ZERO;
        cfg.aimd_initial = 2;
        cfg.aimd_floor = 1;
        cfg.aimd_ceiling = 2;
        cfg.parallel_split_threshold = 1_000_000;
        // Poll 1 serial per step_once so SwitchSource rewind spans multiple poll+apply cycles!
        cfg.max_poll_serials = Some(1);

        let mut cdc = h
            .start_cdc_with_cfg(cfg.clone(), Arc::clone(&mfga))
            .await
            .unwrap();

        // History older than the rewind start (MFGA 500_000, MFGB 10): MFGB is re-read from
        // its predecessor, so the switch opens no hole below MFGB's serials.
        mfga.insert("lot_hist", "K_OLD", 0).unwrap();
        for _ in 0..2 {
            cdc.step_once(false).await.unwrap();
        }
        h.clock.advance(Duration::from_secs(3600));

        // K_DEL inserted at serial 500_001; K1 mutates 4 times (10 -> 20 -> 30 -> 40) at 500_002..500_005
        mfga.insert("lot_hist", "K_DEL", 999).unwrap();
        mfga.insert("lot_hist", "K1", 10).unwrap();
        mfga.update("lot_hist", "K1", "K1", 20).unwrap();
        mfga.update("lot_hist", "K1", "K1", 30).unwrap();
        mfga.update("lot_hist", "K1", "K1", 40).unwrap();
        for _ in 0..8 {
            cdc.step_once(false).await.unwrap();
        }
        assert_eq!(lot_raw_v(&h.doris, "lot_hist")["K1"].value, 40);
        assert_eq!(lot_raw_v(&h.doris, "lot_hist")["K_DEL"].value, 999);
        let ver_before_switch = lot_raw_v(&h.doris, "lot_hist")["K1"].source_version;

        // Fail over to MFGB (serials 10..14); update K1 -> 50 and DELETE K_DEL on MFGB!
        mfga.detach_mirrors();
        mfgb.update("lot_hist", "K1", "K1", 50).unwrap();
        mfgb.delete("lot_hist", "K_DEL").unwrap();

        let (mut cdc_b, sw) = switch_source_light(
            cdc,
            cfg.clone(),
            RewindPolicy::new(Duration::from_secs(1800), Duration::from_secs(1800)),
            Arc::clone(&h.coord) as _,
            Arc::clone(&mfgb) as _,
            Arc::clone(&h.doris) as _,
            Arc::clone(&h.doris) as _,
            Arc::clone(&h.coord) as _,
            Arc::clone(&h.coord) as _,
            h.gate.clone(),
            Arc::clone(&h.notifier) as _,
            h.pause.clone(),
            h.shutdown.clone(),
            Arc::clone(&h.clock) as _,
            Arc::clone(&h.dual_apply),
        )
        .await
        .unwrap();
        assert_eq!(sw.new_epoch, 1);

        // Step CDC one serial at a time through the multi-poll rewind;
        // K1 MUST NEVER regress below ver_before_switch (would fail without rewind_apply_barrier)!
        for _ in 0..10 {
            cdc_b.step_once(false).await.unwrap();
            let cur = &lot_raw_v(&h.doris, "lot_hist")["K1"];
            assert!(
                cur.source_version >= ver_before_switch,
                "SwitchSource multi-batch rewind regressed K1 from ver {ver_before_switch} to {} (val={})",
                cur.source_version,
                cur.value
            );
        }
        assert_eq!(lot_raw_v(&h.doris, "lot_hist")["K1"].value, 50);
        assert!(!lot_raw_v(&h.doris, "lot_hist").contains_key("K_DEL"));

        // Now run DataInit on epoch 1 (`P = 16`): log STILL holds epoch-0 `INSERT K_DEL` at serial 500_000 (> P)!
        // Without `epoch_filter` in jobs.rs, `K_DEL` resurrects in Shadow -> raw_v!
        let mut di = DataInitCdcSession::begin(
            DataInitCdcConfig {
                table: "lot_hist".into(),
                worker_id: "di-post-sw".into(),
                job_id: 77,
                target_splits: 2,
                drain_timeout: Duration::from_secs(5),
                rewind_window: Duration::from_secs(1800),
                backup_retention: Duration::from_secs(3600),
            },
            &cdc_b,
            mfgb.as_ref(),
            h.doris.as_ref(),
        )
        .await
        .unwrap();
        while !di.is_done() {
            cdc_b.step_once(false).await.unwrap();
            di.advance_step(
                &cdc_b,
                mfgb.as_ref(),
                h.doris.as_ref(),
                h.doris.as_ref(),
                h.doris.as_ref(),
                h.doris.as_ref(),
                &h.gate,
                h.clock.as_ref(),
            )
            .await
            .unwrap();
            assert_eq!(lot_raw_v(&h.doris, "lot_hist")["K1"].value, 50);
            assert!(
                !lot_raw_v(&h.doris, "lot_hist").contains_key("K_DEL"),
                "epoch-0 row K_DEL resurrected during post-SwitchSource DataInit!"
            );
        }
        h.assert_raw_v_matches("lot_hist", &mfgb);
    })
    .await;
}

/// Targeted mutation test for `cdc.rs` dual-apply `epoch_filter: Some(dual.epoch)`:
/// Leaves an unapplied epoch-0 batch (`K_DUAL_DEL`, serial 500_000) in `log` across SwitchSource
/// (WriteGate was held during epoch-0 apply), deletes `K_DUAL_DEL` in epoch 1, enables
/// DataInit dual-apply (`P = 12`), and lets `apply_pending_batches` run across that batch range.
/// Without `epoch_filter: Some(dual.epoch)` in `cdc.rs`, `K_DUAL_DEL` resurrects in Shadow!
#[tokio::test]
async fn dual_apply_epoch_filter_prevents_unapplied_old_epoch_batch_from_resurrecting_deleted_row()
{
    with_timeout(async {
        let h = Harness::new("MFGA");
        let mfga = FakeOracle::with_start_serial("MFGA", Arc::clone(&h.clock) as _, 500_000);
        let mfgb = mfga.spawn_standby("MFGB", 10);

        let mut cfg = CdcStreamConfig::default_for(lot_schema("lot_hist"), "pod-1");
        // Outlives the one-hour jump that puts the history before the rewind start.
        cfg.lease_ttl = Duration::from_secs(7200);
        cfg.trigger.max_wait = Duration::ZERO;
        cfg.checkpoint_interval = Duration::ZERO;
        cfg.parallel_split_threshold = 1_000_000;

        let mut cdc = h
            .start_cdc_with_cfg(cfg.clone(), Arc::clone(&mfga))
            .await
            .unwrap();

        // History older than the rewind start: MFGB is re-read from its predecessor (serial 10),
        // so the switch opens no hole below MFGB's serials and DataInit's `P` is MFGB's hw.
        mfga.insert("lot_hist", "K_OLD", 0).unwrap();
        cdc.step_once(false).await.unwrap();
        let applied_old = cdc.applied_batch_id();
        assert_eq!(applied_old, cdc.last_batch_id());
        h.clock.advance(Duration::from_secs(3600));

        // Hold exclusive WriteGate so epoch-0 batch is logged (`last_batch_id > applied_batch_id`)
        // without being applied to Live yet!
        let held_gate = h
            .gate
            .acquire_exclusive(
                "lot_hist",
                "blocker",
                Duration::from_secs(5),
                Duration::ZERO,
            )
            .await
            .unwrap();
        mfga.insert("lot_hist", "K_DUAL_DEL", 123).unwrap();
        mfga.insert("lot_hist", "K_KEEP", 1).unwrap();
        cdc.step_once(false).await.unwrap();
        assert!(cdc.applied_batch_id() < cdc.last_batch_id());

        // SwitchSource while epoch-0 batch is still unapplied; delete K_DUAL_DEL on MFGB!
        mfga.detach_mirrors();
        mfgb.delete("lot_hist", "K_DUAL_DEL").unwrap();
        mfgb.insert("lot_hist", "K_NEW_E1", 2).unwrap();

        let (mut cdc_b, _) = switch_source_light(
            cdc,
            cfg,
            RewindPolicy::new(Duration::from_secs(1800), Duration::from_secs(1800)),
            Arc::clone(&h.coord) as _,
            Arc::clone(&mfgb) as _,
            Arc::clone(&h.doris) as _,
            Arc::clone(&h.doris) as _,
            Arc::clone(&h.coord) as _,
            Arc::clone(&h.coord) as _,
            h.gate.clone(),
            Arc::clone(&h.notifier) as _,
            h.pause.clone(),
            h.shutdown.clone(),
            Arc::clone(&h.clock) as _,
            Arc::clone(&h.dual_apply),
        )
        .await
        .unwrap();

        // Log MFGB's changes (including DELETE K_DUAL_DEL at serial 13) while WriteGate is still held,
        // so `applied_batch_id` STILL lags behind the epoch-0 batch!
        cdc_b.step_once(false).await.unwrap();
        assert_eq!(cdc_b.high_watermark(), 14);
        assert_eq!(cdc_b.low_watermark(), 14, "no hole: P is past the delete");
        assert_eq!(cdc_b.applied_batch_id(), applied_old);

        // Start DataInit (`P = 14`): snapshot of MFGB has NO K_DUAL_DEL; CatchUp enables dual-apply!
        let mut di = DataInitCdcSession::begin(
            DataInitCdcConfig {
                table: "lot_hist".into(),
                worker_id: "di-dual".into(),
                job_id: 88,
                target_splits: 1,
                drain_timeout: Duration::from_secs(5),
                rewind_window: Duration::from_secs(1800),
                backup_retention: Duration::from_secs(3600),
            },
            &cdc_b,
            mfgb.as_ref(),
            h.doris.as_ref(),
        )
        .await
        .unwrap();
        // Snapshotting -> CatchUp -> ReadyToSwap (dual_apply is now ACTIVE!)
        di.advance_step(
            &cdc_b,
            mfgb.as_ref(),
            h.doris.as_ref(),
            h.doris.as_ref(),
            h.doris.as_ref(),
            h.doris.as_ref(),
            &h.gate,
            h.clock.as_ref(),
        )
        .await
        .unwrap();
        di.advance_step(
            &cdc_b,
            mfgb.as_ref(),
            h.doris.as_ref(),
            h.doris.as_ref(),
            h.doris.as_ref(),
            h.doris.as_ref(),
            &h.gate,
            h.clock.as_ref(),
        )
        .await
        .unwrap();
        assert_eq!(di.phase(), DataInitPhase::ReadyToSwap);

        // Release WriteGate: `cdc_b.step_once` now runs `apply_pending_batches()` with dual_apply=true
        // over `1..=last_batch_id` (which INCLUDES the unapplied epoch-0 batch with K_DUAL_DEL serial 500_000)!
        held_gate.release().await.unwrap();
        cdc_b.step_once(false).await.unwrap();

        // Finish DataInit swap & rewind
        while !di.is_done() {
            di.advance_step(
                &cdc_b,
                mfgb.as_ref(),
                h.doris.as_ref(),
                h.doris.as_ref(),
                h.doris.as_ref(),
                h.doris.as_ref(),
                &h.gate,
                h.clock.as_ref(),
            )
            .await
            .unwrap();
        }

        // K_DUAL_DEL must NOT be resurrected in raw_v!
        assert!(
            !lot_raw_v(&h.doris, "lot_hist").contains_key("K_DUAL_DEL"),
            "dual-apply resurrected epoch-0 K_DUAL_DEL in Shadow!"
        );
        h.assert_raw_v_matches("lot_hist", &mfgb);
    })
    .await;
}

/// Targeted mutation test for `DataInit` catch-up using `log_sink.max_batch_id(table)`:
/// With an open rollback hole at serial 1 (`P = 0`), Pod-1 saves checkpoint after `K1 = 15 (serial 2)`,
/// then writes & applies `K1 = 20 (serial 3)` to Live and crashes BEFORE saving checkpoint.
/// Pod-2 restarts at `last_batch_id = b1`; DataInit runs immediately before Pod-2 re-polls serial 3.
/// Without `log_sink.max_batch_id`, CatchUp stops at `b1` (`K1 = 15, seq=2`), overwriting Shadow's
/// snapshot (`K1 = 20, seq=0`) and regressing Live from 20 -> 15 on swap!
#[tokio::test]
async fn datainit_after_pre_checkpoint_crash_catches_up_orphan_log_batches_without_regression() {
    with_timeout(async {
        let h = Harness::new("MFGA");
        let mut cfg = CdcStreamConfig::default_for(lot_schema("lot_hist"), "pod-1");
        cfg.trigger.max_wait = Duration::ZERO;
        cfg.checkpoint_interval = Duration::ZERO;
        let mut pod1 = h
            .start_cdc_with_cfg(cfg.clone(), Arc::clone(&h.oracle))
            .await
            .unwrap();

        // Rollback hole at serial 1 so low_watermark stays 0
        let tx_rb = h.oracle.begin_tx("lot_hist");
        h.oracle.tx_insert(tx_rb, "GHOST", 0).unwrap();
        h.oracle.rollback_tx(tx_rb).unwrap();

        // Serial 2: K1 = 15 -> logged, applied, AND checkpoint saved (hw=2, holes=[1], last_batch_id=b1)
        h.oracle.insert("lot_hist", "K1", 15).unwrap();
        pod1.step_once(false).await.unwrap();
        assert_eq!(lot_raw_v(&h.doris, "lot_hist")["K1"].value, 15);

        // Serial 3: K1 = 20 -> logged & applied to Live, then Pod-1 CRASHES BEFORE saving checkpoint!
        h.oracle.update("lot_hist", "K1", "K1", 20).unwrap();
        pod1.step_once(true).await.unwrap();
        assert_eq!(lot_raw_v(&h.doris, "lot_hist")["K1"].value, 20);
        let ver_before_di = lot_raw_v(&h.doris, "lot_hist")["K1"].source_version;
        drop(pod1);

        // Pod-2 takes over from stale checkpoint (hw=2, last_batch_id=b1, applied_batch_id=b1)
        h.clock.advance(Duration::from_secs(20));
        let mut cfg2 = cfg;
        cfg2.worker_id = "pod-2".into();
        let pod2 = h
            .start_cdc_with_cfg(cfg2, Arc::clone(&h.oracle))
            .await
            .unwrap();
        assert_eq!(pod2.high_watermark(), 2);
        assert_eq!(pod2.low_watermark(), 0);

        // DataInit runs BEFORE pod2 polls serial 3!
        let mut di = DataInitCdcSession::begin(
            DataInitCdcConfig {
                table: "lot_hist".into(),
                worker_id: "di-crash".into(),
                job_id: 91,
                target_splits: 1,
                drain_timeout: Duration::from_secs(5),
                rewind_window: Duration::from_secs(1800),
                backup_retention: Duration::from_secs(3600),
            },
            &pod2,
            h.oracle.as_ref(),
            h.doris.as_ref(),
        )
        .await
        .unwrap();
        while !di.is_done() {
            di.advance_step(
                &pod2,
                h.oracle.as_ref(),
                h.doris.as_ref(),
                h.doris.as_ref(),
                h.doris.as_ref(),
                h.doris.as_ref(),
                &h.gate,
                h.clock.as_ref(),
            )
            .await
            .unwrap();
            let cur = &lot_raw_v(&h.doris, "lot_hist")["K1"];
            assert!(
                cur.source_version >= ver_before_di && cur.value == 20,
                "DataInit regressed K1 after pre-checkpoint crash: got val={} ver={} (expected 20, ver>={ver_before_di})",
                cur.value,
                cur.source_version
            );
        }
    })
    .await;
}

/// Targeted scenario for Design 8.1 Bug 5 (discovered by strengthened simulation):
/// When CDC lags behind Oracle at snapshot time (e.g., `cdc.hw = 1`, while Oracle already has
/// `K1 = 20` at serial 2 and `K1 = 30` at serial 3), Snapshot writes `K1 = 30` with
/// `__seq = encode(epoch, 0, 0)`. If DataInit swapped before CDC/log caught up to
/// `snapshot_max_serial = 3`, the next CDC poll of serial 2 (`K1 = 20, __seq = (epoch, 2, U)`)
/// would overwrite the snapshot row (`__seq = 0`) and regress `raw_v` from `30` back to `20`!
#[tokio::test]
async fn datainit_waits_for_cdc_to_reach_snapshot_max_serial_preventing_regression() {
    with_timeout(async {
        let h = Harness::new("MFGA");
        let mut cfg = CdcStreamConfig::default_for(lot_schema("lot_hist"), "pod-1");
        cfg.trigger.max_wait = Duration::ZERO;
        cfg.checkpoint_interval = Duration::ZERO;
        cfg.max_poll_serials = Some(1);
        let mut cdc = h
            .start_cdc_with_cfg(cfg, Arc::clone(&h.oracle))
            .await
            .unwrap();

        // Serial 1: K1 = 10 -> synced to Live
        h.oracle.insert("lot_hist", "K1", 10).unwrap();
        cdc.step_once(false).await.unwrap();
        assert_eq!(cdc.high_watermark(), 1);
        assert_eq!(lot_raw_v(&h.doris, "lot_hist")["K1"].value, 10);

        // Serial 2 (K1 = 20) and Serial 3 (K1 = 30) happen in Oracle while CDC lags at hw = 1!
        h.oracle.update("lot_hist", "K1", "K1", 20).unwrap();
        h.oracle.update("lot_hist", "K1", "K1", 30).unwrap();

        let mut di = DataInitCdcSession::begin(
            DataInitCdcConfig {
                table: "lot_hist".into(),
                worker_id: "di-lag".into(),
                job_id: 92,
                target_splits: 1,
                drain_timeout: Duration::from_secs(5),
                rewind_window: Duration::from_secs(1800),
                backup_retention: Duration::from_secs(3600),
            },
            &cdc,
            h.oracle.as_ref(),
            h.doris.as_ref(),
        )
        .await
        .unwrap();

        // Step 1 finishes snapshot (K1 = 30 with seq = 0, snapshot_max_serial = 3)
        let phase = di
            .advance_step(
                &cdc,
                h.oracle.as_ref(),
                h.doris.as_ref(),
                h.doris.as_ref(),
                h.doris.as_ref(),
                h.doris.as_ref(),
                &h.gate,
                h.clock.as_ref(),
            )
            .await
            .unwrap();
        assert_eq!(phase, DataInitPhase::CatchUp);

        // Poll ONLY serial 2 (hw = 2 < snapshot_max_serial = 3): CatchUp MUST wait!
        cdc.step_once(false).await.unwrap();
        assert_eq!(cdc.high_watermark(), 2);
        let phase_while_lagging = di
            .advance_step(
                &cdc,
                h.oracle.as_ref(),
                h.doris.as_ref(),
                h.doris.as_ref(),
                h.doris.as_ref(),
                h.doris.as_ref(),
                &h.gate,
                h.clock.as_ref(),
            )
            .await
            .unwrap();
        assert_eq!(
            phase_while_lagging,
            DataInitPhase::CatchUp,
            "DataInit must wait in CatchUp until CDC/log reaches snapshot_max_serial"
        );

        // Now interleave remaining CDC & DataInit steps and verify K1 NEVER regresses!
        let mut max_seen_ver = lot_raw_v(&h.doris, "lot_hist")["K1"].source_version;
        while !di.is_done() {
            cdc.step_once(false).await.unwrap();
            di.advance_step(
                &cdc,
                h.oracle.as_ref(),
                h.doris.as_ref(),
                h.doris.as_ref(),
                h.doris.as_ref(),
                h.doris.as_ref(),
                &h.gate,
                h.clock.as_ref(),
            )
            .await
            .unwrap();
            let cur = &lot_raw_v(&h.doris, "lot_hist")["K1"];
            assert!(
                cur.source_version >= max_seen_ver,
                "raw_v regressed on K1: ver {} < max_seen {max_seen_ver} (val={})",
                cur.source_version,
                cur.value
            );
            max_seen_ver = cur.source_version;
        }
        assert_eq!(lot_raw_v(&h.doris, "lot_hist")["K1"].value, 30);
    })
    .await;
}

/// A raw write that takes `steps x 5 s` on both clocks (the coordination `ManualClock` and
/// paused tokio time, which drives lease renewal); at the end another worker tries to take the
/// table's enumerator lease.
struct SlowWriter {
    doris: Arc<FakeDoris>,
    clock: Arc<ManualClock>,
    coord: Arc<Local>,
    table: &'static str,
    steps: u32,
    intruder_got_lease: std::sync::atomic::AtomicBool,
}

#[async_trait::async_trait]
impl RawWriter for SlowWriter {
    async fn write_raw(&self, batch: &dse_engine::RawWriteBatch) -> dse_core::Result<u64> {
        for _ in 0..self.steps {
            self.clock.advance(Duration::from_secs(5));
            tokio::time::sleep(Duration::from_secs(5)).await;
        }
        let other = dse_engine::runtime::EnumeratorLease::acquire(
            Arc::clone(&self.coord) as _,
            self.table,
            "intruder",
            Duration::from_secs(30),
        )
        .await?;
        self.intruder_got_lease
            .store(other.is_some(), std::sync::atomic::Ordering::SeqCst);
        self.doris.write_raw(batch).await
    }
}

/// Review rv-incr #3: a streamed round longer than every lease TTL (45 s against a 30 s
/// enumerator lease, a 10 s split lease and 30 s concurrency slots) keeps its leases: no
/// second worker can take the table meanwhile, the split completes (no `StaleToken`, no
/// re-read loop) and the watermark advances.
#[tokio::test(start_paused = true)]
async fn scenario_k4c_long_streamed_round_keeps_its_leases() {
    use dse_engine::testkit::ROW_VERSION;
    let h = Harness::new("MFGA");
    let reader = h.reader("incr-worker");
    let table = "slow_incr";
    let schema = Arc::new(
        (*lot_schema(table))
            .clone()
            .with_watermark(ROW_VERSION)
            .unwrap(),
    );
    h.oracle.create_table(Arc::clone(&schema));
    for i in 0..12 {
        h.oracle.insert(table, format!("K{i}"), i).unwrap(); // versions 1..=12
    }
    let writer = Arc::new(SlowWriter {
        doris: Arc::clone(&h.doris),
        clock: Arc::clone(&h.clock),
        coord: Arc::clone(&h.coord),
        table,
        steps: 9,
        intruder_got_lease: std::sync::atomic::AtomicBool::new(false),
    });
    let cfg = BatchIncrConfig {
        table: table.into(),
        schema: Arc::clone(&schema),
        worker_id: "incr-1".into(),
        job_id: 1,
        epoch: 0,
        lease_ttl: Duration::from_secs(30),
        overlap: Duration::from_secs(3600),
        numeric_overlap: 2,
        safety_buffer: Duration::from_secs(5),
        max_split_window: Duration::from_secs(30),
        max_splits: 8,
        watermark_indexed: false,
        flush_rows: 10_000,
        flush_bytes: 64 << 20,
    };
    let r = BatchIncrJob::run_round(
        &cfg,
        Arc::clone(&h.coord) as _,
        Arc::clone(&h.oracle) as _,
        Arc::clone(&writer) as _,
        Arc::clone(&h.coord) as _,
        Arc::clone(&h.coord) as _,
        &reader,
        &h.gate,
        RawTarget::Live,
        None,
    )
    .await;
    assert!(
        !writer
            .intruder_got_lease
            .load(std::sync::atomic::Ordering::SeqCst),
        "the enumerator lease is renewed while the round runs"
    );
    let r = r.expect("a long round completes");
    assert_eq!(
        (r.rows_written, r.splits_executed, r.new_watermark_ms),
        (12, 1, 12)
    );
    h.assert_raw_v_matches(table, &h.oracle);
}

/// First raw write fails (retryable) after deleting the source row with the highest version,
/// so the retried attempt reads a smaller maximum.
struct FailOnceWriter {
    doris: Arc<FakeDoris>,
    oracle: Arc<FakeOracle>,
    table: &'static str,
    calls: std::sync::atomic::AtomicUsize,
}

#[async_trait::async_trait]
impl RawWriter for FailOnceWriter {
    async fn write_raw(&self, batch: &dse_engine::RawWriteBatch) -> dse_core::Result<u64> {
        if self.calls.fetch_add(1, std::sync::atomic::Ordering::SeqCst) == 0 {
            self.oracle.delete(self.table, "K9").unwrap();
            return Err(Error::Backend("stream load timed out".into()));
        }
        self.doris.write_raw(batch).await
    }
}

/// Review rv-incr #6: an open-top single read takes the new `W` from the rows of the attempt
/// that completed; the maximum of a failed attempt does not leak into it.
#[tokio::test(start_paused = true)]
async fn scenario_k4d_single_read_watermark_comes_from_the_completed_attempt() {
    use dse_engine::testkit::ROW_VERSION;
    let h = Harness::new("MFGA");
    let reader = h.reader("incr-worker");
    let table = "retry_incr";
    let schema = Arc::new(
        (*lot_schema(table))
            .clone()
            .with_watermark(ROW_VERSION)
            .unwrap(),
    );
    h.oracle.create_table(Arc::clone(&schema));
    for i in 0..10 {
        h.oracle.insert(table, format!("K{i}"), i).unwrap(); // versions 1..=10, K9 = 10
    }
    let writer = Arc::new(FailOnceWriter {
        doris: Arc::clone(&h.doris),
        oracle: Arc::clone(&h.oracle),
        table,
        calls: std::sync::atomic::AtomicUsize::new(0),
    });
    let cfg = BatchIncrConfig {
        table: table.into(),
        schema: Arc::clone(&schema),
        worker_id: "incr-1".into(),
        job_id: 1,
        epoch: 0,
        lease_ttl: Duration::from_secs(30),
        overlap: Duration::from_secs(3600),
        numeric_overlap: 2,
        safety_buffer: Duration::from_secs(5),
        max_split_window: Duration::from_secs(30),
        max_splits: 8,
        watermark_indexed: false,
        flush_rows: 10_000,
        flush_bytes: 64 << 20,
    };
    let r = BatchIncrJob::run_round(
        &cfg,
        Arc::clone(&h.coord) as _,
        Arc::clone(&h.oracle) as _,
        Arc::clone(&writer) as _,
        Arc::clone(&h.coord) as _,
        Arc::clone(&h.coord) as _,
        &reader,
        &h.gate,
        RawTarget::Live,
        None,
    )
    .await
    .expect("the retried split completes");
    assert_eq!(
        writer.calls.load(std::sync::atomic::Ordering::SeqCst),
        2,
        "one retry"
    );
    assert_eq!(
        (r.rows_written, r.new_watermark_ms),
        (9, 9),
        "W is the largest value of the completed read"
    );
}

/// Lease store whose enumerator-lease renewals fail once `broken` is set (a coordination-store
/// outage for that key only: split leases and slots keep renewing).
struct EnumRenewFails {
    inner: Arc<Local>,
    broken: Arc<std::sync::atomic::AtomicBool>,
}

#[async_trait::async_trait]
impl LeaseStore for EnumRenewFails {
    async fn acquire(
        &self,
        key: &str,
        owner: &str,
        ttl: Duration,
    ) -> dse_core::Result<Option<dse_core::traits::Lease>> {
        self.inner.acquire(key, owner, ttl).await
    }
    async fn renew(&self, lease: &dse_core::traits::Lease, ttl: Duration) -> dse_core::Result<()> {
        if self.broken.load(std::sync::atomic::Ordering::SeqCst)
            && lease
                .key
                .ends_with(&dse_engine::enumerator_lease_key("lost_incr"))
        {
            return Err(Error::StaleToken);
        }
        LeaseStore::renew(self.inner.as_ref(), lease, ttl).await
    }
    async fn release(&self, lease: &dse_core::traits::Lease) -> dse_core::Result<()> {
        LeaseStore::release(self.inner.as_ref(), lease).await
    }
}

/// On its first flush, breaks the enumerator-lease renewal and waits (tokio time) past a
/// renewal tick, so the background renewal fails and marks the lease lost.
struct LeaseThiefWriter {
    doris: Arc<FakeDoris>,
    broken: Arc<std::sync::atomic::AtomicBool>,
    writes: std::sync::atomic::AtomicUsize,
}

#[async_trait::async_trait]
impl RawWriter for LeaseThiefWriter {
    async fn write_raw(&self, batch: &dse_engine::RawWriteBatch) -> dse_core::Result<u64> {
        if self
            .writes
            .fetch_add(1, std::sync::atomic::Ordering::SeqCst)
            == 0
        {
            self.broken.store(true, std::sync::atomic::Ordering::SeqCst);
            tokio::time::sleep(Duration::from_secs(11)).await;
        }
        self.doris.write_raw(batch).await
    }
}
/// Review rv-incr2 minor: once the enumerator lease is lost (renewal failed, another worker
/// owns the table), the round stops at the next flush or split instead of reading and writing
/// the rest of the window: one write only, `StaleToken`, and the watermark is not saved.
#[tokio::test(start_paused = true)]
async fn scenario_k4e_round_stops_when_its_lease_is_lost() {
    use dse_engine::testkit::ROW_VERSION;
    let h = Harness::new("MFGA");
    // One reader, so the splits run one after the other.
    let reader = ReaderRuntime::new(
        "incr-worker",
        Arc::clone(&h.coord) as _,
        Arc::clone(&h.coord) as _,
        ReaderConcurrency::for_endpoints("MFGA", 1, "DORIS_MAIN", 1, Duration::from_secs(30)),
        Duration::from_secs(10),
        h.shutdown.clone(),
    );
    let table = "lost_incr";
    let schema = Arc::new(
        (*lot_schema(table))
            .clone()
            .with_watermark(ROW_VERSION)
            .unwrap(),
    );
    h.oracle.create_table(Arc::clone(&schema));
    for i in 0..10 {
        h.oracle.insert(table, format!("K{i}"), i).unwrap();
    }
    let broken = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let leases = Arc::new(EnumRenewFails {
        inner: Arc::clone(&h.coord),
        broken: Arc::clone(&broken),
    });
    let writer = Arc::new(LeaseThiefWriter {
        doris: Arc::clone(&h.doris),
        broken,
        writes: std::sync::atomic::AtomicUsize::new(0),
    });
    let cfg = BatchIncrConfig {
        table: table.into(),
        schema: Arc::clone(&schema),
        worker_id: "incr-1".into(),
        job_id: 1,
        epoch: 0,
        lease_ttl: Duration::from_secs(30),
        overlap: Duration::from_secs(3600),
        numeric_overlap: 2,
        safety_buffer: Duration::from_secs(5),
        max_split_window: Duration::from_secs(30),
        max_splits: 8,
        watermark_indexed: true,
        flush_rows: 10_000,
        flush_bytes: 64 << 20,
    };
    // An explicit window of 10 values in 8 range splits: several splits follow the first.
    let err = BatchIncrJob::run_round(
        &cfg,
        leases as _,
        Arc::clone(&h.oracle) as _,
        Arc::clone(&writer) as _,
        Arc::clone(&h.coord) as _,
        Arc::clone(&h.coord) as _,
        &reader,
        &h.gate,
        RawTarget::Live,
        Some((0, Some(10))),
    )
    .await
    .unwrap_err();
    assert!(matches!(err, Error::StaleToken), "{err:?}");
    assert_eq!(
        writer.writes.load(std::sync::atomic::Ordering::SeqCst),
        1,
        "no write after the lease was lost"
    );
    assert!(
        dse_core::traits::StateStore::load(h.coord.as_ref(), table)
            .await
            .unwrap()
            .is_none(),
        "no watermark saved by the worker that lost the lease"
    );
}

async fn step_di(
    h: &Harness,
    di: &mut DataInitCdcSession,
    cdc: &CdcStreamJob,
) -> dse_core::Result<DataInitPhase> {
    di.advance_step(
        cdc,
        h.oracle.as_ref(),
        h.doris.as_ref(),
        h.doris.as_ref(),
        h.doris.as_ref(),
        h.doris.as_ref(),
        &h.gate,
        h.clock.as_ref(),
    )
    .await
}

async fn di_ready_to_swap(h: &Harness, cdc: &mut CdcStreamJob, job_id: u64) -> DataInitCdcSession {
    let mut di = DataInitCdcSession::begin(
        DataInitCdcConfig {
            table: "lot_hist".into(),
            worker_id: format!("di-{job_id}"),
            job_id,
            target_splits: 1,
            drain_timeout: Duration::from_secs(5),
            rewind_window: Duration::from_secs(1800),
            backup_retention: Duration::from_secs(3600),
        },
        cdc,
        h.oracle.as_ref(),
        h.doris.as_ref(),
    )
    .await
    .unwrap();
    while di.phase() != DataInitPhase::ReadyToSwap {
        cdc.step_once(false).await.unwrap();
        step_di(h, &mut di, cdc).await.unwrap();
    }
    assert!(h.dual_apply.lock().unwrap().active);
    di
}

/// Review rv-jobs #5: a cancel in `ReadyToSwap` (dual-apply on) stops dual-apply and never
/// swaps, both when it is seen at the step's start and when it arrives while the swap drains
/// the write gate (checked again once the gate is held).
#[tokio::test]
async fn datainit_cdc_cancel_in_ready_to_swap_stops_dual_apply_and_never_swaps() {
    with_timeout(async {
        let h = Harness::new("MFGA");
        let mut cfg = CdcStreamConfig::default_for(lot_schema("lot_hist"), "pod-1");
        cfg.trigger.max_wait = Duration::ZERO;
        cfg.checkpoint_interval = Duration::ZERO;
        let mut cdc = h
            .start_cdc_with_cfg(cfg, Arc::clone(&h.oracle))
            .await
            .unwrap();
        for i in 1..=5 {
            h.oracle.insert("lot_hist", format!("K{i}"), i).unwrap();
        }
        cdc.step_once(false).await.unwrap();

        // 1. Cancelled before the step: stopped at its start, dual-apply off.
        let mut di = di_ready_to_swap(&h, &mut cdc, 77).await;
        let token = dse_core::CancelToken::new();
        token.cancel("operator");
        let res = token.clone().scope(step_di(&h, &mut di, &cdc)).await;
        assert!(matches!(res, Err(Error::Cancelled(_))), "{res:?}");
        assert!(!h.dual_apply.lock().unwrap().active, "dual-apply left on");
        assert_eq!(h.doris.swaps_committed(), 0);

        // 2. Cancelled while the swap drains the gate (a writer holds it shared).
        let mut di = di_ready_to_swap(&h, &mut cdc, 78).await;
        let writer = h.gate.acquire_shared("lot_hist", "writer").await.unwrap();
        let token = dse_core::CancelToken::new();
        let t2 = token.clone();
        let (res, ()) = tokio::join!(
            token.clone().scope(step_di(&h, &mut di, &cdc)),
            async move {
                tokio::time::sleep(Duration::from_millis(50)).await;
                t2.cancel("operator");
                writer.release().await.unwrap();
            }
        );
        assert!(matches!(res, Err(Error::Cancelled(_))), "{res:?}");
        assert_eq!(h.doris.swaps_committed(), 0, "swapped after the cancel");
        assert!(!h.dual_apply.lock().unwrap().active, "dual-apply left on");
        // The gate was released: writers continue on Live.
        h.oracle.insert("lot_hist", "K_AFTER", 9).unwrap();
        cdc.step_once(false).await.unwrap();
        h.assert_raw_v_matches("lot_hist", &h.oracle);
    })
    .await;
}

struct ExpireGateDuringCatchup {
    doris: Arc<FakeDoris>,
    clock: Arc<ManualClock>,
}

#[async_trait::async_trait]
impl dse_engine::RawApplier for ExpireGateDuringCatchup {
    async fn apply_log_to_raw(
        &self,
        req: &dse_engine::ApplyRequest,
    ) -> dse_core::Result<dse_engine::traits::ApplyReceipt> {
        let receipt = self.doris.apply_log_to_raw(req).await?;
        self.clock.advance(Duration::from_secs(2));
        Ok(receipt)
    }
}

#[tokio::test]
async fn datainit_cdc_refuses_swap_after_exclusive_grant_expires_in_catchup() {
    let h = Harness::new("MFGA");
    let mut cfg = CdcStreamConfig::default_for(lot_schema("lot_hist"), "pod-1");
    cfg.trigger.max_wait = Duration::ZERO;
    cfg.checkpoint_interval = Duration::ZERO;
    let mut cdc = h
        .start_cdc_with_cfg(cfg, Arc::clone(&h.oracle))
        .await
        .unwrap();
    h.oracle.insert("lot_hist", "A", 1).unwrap();
    cdc.step_once(false).await.unwrap();
    let mut di = di_ready_to_swap(&h, &mut cdc, 125).await;
    // Commit a new delta after CatchUp so ReadyToSwap must run its final shadow catch-up
    // under the exclusive gate (where ExpireGateDuringCatchup expires the grant).
    h.oracle.insert("lot_hist", "B", 2).unwrap();
    cdc.step_once(false).await.unwrap();
    let gate = WriteGate::new(
        Arc::clone(&h.coord) as _,
        Arc::clone(&h.coord) as _,
        Arc::clone(&h.notifier) as _,
        Arc::clone(&h.clock) as _,
        h.gate.max_writers(),
        Duration::from_secs(1),
    );
    let applier = ExpireGateDuringCatchup {
        doris: Arc::clone(&h.doris),
        clock: Arc::clone(&h.clock),
    };

    let result = di
        .advance_step(
            &cdc,
            h.oracle.as_ref(),
            h.doris.as_ref(),
            h.doris.as_ref(),
            &applier,
            h.doris.as_ref(),
            &gate,
            h.clock.as_ref(),
        )
        .await;
    assert!(matches!(result, Err(Error::StaleToken)), "{result:?}");
    assert_eq!(h.doris.swaps_committed(), 0);
}
