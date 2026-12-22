//! Scenario Q: Deterministic chaos simulation + property-based verification.
//!
//! Runs 200 deterministic seeds (seeds `1..=200`, 180 interleaved steps per seed = 36,000 events),
//! a fixed regression seed, and a `proptest` shrinking suite. Each run randomly interleaves:
//! - Oracle INSERT, UPDATE, UK-changing UPDATE (`B` + `U` sharing `SERIAL_ID`), DELETE
//! - Long transactions held across arbitrary steps before commit (out-of-order `SERIAL_ID`s)
//! - Explicit rollbacks (permanent sequence holes)
//! - RAC sequence jumps (`CACHE 20`)
//! - Pod crashes (drop engine before checkpoint & restart from `StateStore`)
//! - Lease loss + zombie enumerator attempting stale writes (must be fenced with `StaleToken`)
//! - `DataInit` (CDC) started at random times with fine-grained step interleaving
//! - `SwitchSource` (light) failing over to a standby `MFGB` with identical data and different serials
//! - Transient `MEM_LIMIT_EXCEEDED` OOM spikes exercising AIMD backoff
//!
//! Invariants asserted on EVERY seed:
//! 1. Zero user-visible regression at EVERY intermediate step during `DataInit` (no live key ever
//!    shows a `source_version` older than before `DataInit` began).
//! 2. Zero unsynchronized swaps / lost writes / misrouted applies (`WriteGate` holds).
//! 3. After quiescing, `FakeDoris::raw_v` matches the active `FakeOracle` source table 100% identically.

use dse_coord_local::{Clock, Local};
use dse_core::Error;
use dse_engine::testkit::{lot_raw_v, lot_schema, lot_schema_with_meta, renamed_meta};
use dse_engine::{
    CdcStepOutcome, CdcStreamConfig, CdcStreamJob, DataInitCdcConfig, DataInitCdcSession,
    DualApplyState, FakeDoris, FakeOracle, ManualClock, MemoryNotifier, PauseController,
    RewindPolicy, Row, RowKey, ShutdownSignal, WriteGate, switch_source_light,
};
use proptest::prelude::*;
use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};
use std::time::Duration;

/// Deterministic xorshift64* PRNG (zero extra deps, reproducible across platforms).
struct Rng(u64);

impl Rng {
    fn new(seed: u64) -> Self {
        Self(seed.max(1) ^ 0x9E37_79B9_7F4A_7C15)
    }

    fn next_u64(&mut self) -> u64 {
        let mut x = self.0;
        x ^= x >> 12;
        x ^= x << 25;
        x ^= x >> 27;
        self.0 = x;
        x.wrapping_mul(0x2545_F491_4F6C_DD1D)
    }

    fn range(&mut self, bound: usize) -> usize {
        if bound == 0 {
            0
        } else {
            (self.next_u64() as usize) % bound
        }
    }
}

struct SimStats {
    ops_applied: usize,
    crashes: usize,
    zombies_fenced: usize,
    datainits_completed: usize,
    post_switch_datainits: usize,
    switches_completed: usize,
    ooms_injected: usize,
}

async fn step_with_oom_cooldown(
    cdc: &mut CdcStreamJob,
    pause: &PauseController,
    table: &str,
    clock: &ManualClock,
    resume_at: &mut Option<u64>,
) -> CdcStepOutcome {
    // The engine-only simulation models the owner's cooldown with an accelerated clock.
    // Cross-owner CAS and the cap are exercised against the real pipeline in its tests.
    if resume_at.is_some_and(|at| clock.now_ms() >= at) {
        *resume_at = None;
        pause.resume(table);
        cdc.probe_at_aimd_floor();
    }
    let outcome = cdc.step_once(false).await.unwrap();
    if outcome == CdcStepOutcome::PausedOnOom {
        *resume_at = Some(clock.now_ms() + 1_000);
    }
    outcome
}

async fn run_simulation_seed(seed: u64, steps: usize) -> SimStats {
    let mut rng = Rng::new(seed);
    let table = "sim_tbl";
    let clock = Arc::new(ManualClock::new(1_700_000_000_000));
    let mut oom_resume_at = None;
    let coord = Arc::new(Local::new(Arc::clone(&clock) as _));
    // Alternate overlapping / inverted serial spaces between MFGA and MFGB across seeds:
    // - even seeds: MFGA starts high (500_000+), MFGB starts low (10+) -> exposes epoch_filter bugs!
    // - odd seeds:  MFGA starts at 1, MFGB starts at 50 + small offset -> overlapping serials!
    let (mfga_start, mfgb_start) = if seed.is_multiple_of(2) {
        (500_000 + (seed % 1000) * 10, 10 + (seed % 50))
    } else {
        (1, 20 + (seed % 40))
    };
    let mfga = FakeOracle::with_start_serial("MFGA", Arc::clone(&clock) as _, mfga_start);
    let mfgb = mfga.spawn_standby("MFGB", mfgb_start);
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

    let mut active_oracle = Arc::clone(&mfga);
    let mut switched = false;
    let mut worker_seq = 1u64;
    let mut job_seq = 1u64;
    let mut key_seq = 1u64;

    // Every third seed names the metadata columns differently (log and raw layouts follow).
    let schema = if seed.is_multiple_of(3) {
        lot_schema_with_meta(table, renamed_meta())
    } else {
        lot_schema(table)
    };
    let make_cfg = |w: u64| {
        let mut c = CdcStreamConfig::default_for(Arc::clone(&schema), format!("pod-{w}"));
        c.worker_no = (w % 500) as u16;
        c.lease_ttl = Duration::from_secs(15);
        c.checkpoint_interval = Duration::from_secs(2);
        c.trigger.max_wait = Duration::ZERO;
        c.parallel_split_threshold = 1_000_000;
        // Small per-poll cap so SwitchSource rewinds span multiple poll+apply batches!
        c.max_poll_serials = Some(3);
        c.aimd_initial = 3;
        c.aimd_floor = 1;
        c.aimd_ceiling = 8;
        c.aimd_successes_to_grow = 2;
        c
    };

    let mut cdc = CdcStreamJob::start(
        make_cfg(worker_seq),
        Arc::clone(&coord) as _,
        Arc::clone(&active_oracle) as _,
        Arc::clone(&doris) as _,
        Arc::clone(&doris) as _,
        Arc::clone(&coord) as _,
        Arc::clone(&coord) as _,
        gate.clone(),
        Arc::clone(&notifier) as _,
        pause.clone(),
        shutdown.clone(),
        Arc::clone(&clock) as _,
        Arc::clone(&dual_apply),
    )
    .await
    .unwrap()
    .unwrap();

    let mut active_di: Option<(DataInitCdcSession, BTreeMap<String, u64>)> = None;
    // Track highest observed live source_version per key across the ENTIRE run (including SwitchSource & DataInit!)
    let mut high_water_live_ver: BTreeMap<String, u64> = BTreeMap::new();
    let mut stats = SimStats {
        ops_applied: 0,
        crashes: 0,
        zombies_fenced: 0,
        datainits_completed: 0,
        post_switch_datainits: 0,
        switches_completed: 0,
        ooms_injected: 0,
    };

    // Seed a handful of initial keys
    for _ in 0..8 {
        let k = format!("K{key_seq:04}");
        key_seq += 1;
        let v = (rng.next_u64() % 1000) as i64;
        active_oracle.insert(table, k, v).unwrap();
    }
    for _ in 0..4 {
        cdc.step_once(false).await.unwrap();
    }

    for step in 0..steps {
        // Advance clock 0.5s..2.5s
        clock.advance(Duration::from_millis(500 + (rng.next_u64() % 2000)));

        let action = rng.range(100);
        match action {
            // 0..24: Oracle INSERT
            0..24 => {
                let k = format!("K{key_seq:04}");
                key_seq += 1;
                let v = (rng.next_u64() % 10_000) as i64;
                if active_oracle.insert(table, k, v).is_ok() {
                    stats.ops_applied += 1;
                }
            }
            // 24..42: Oracle same-UK UPDATE
            24..42 => {
                let keys = active_oracle.unlocked_existing_keys(table);
                if !keys.is_empty() {
                    let k = &keys[rng.range(keys.len())];
                    let v = (rng.next_u64() % 10_000) as i64;
                    if active_oracle.update(table, k, k.clone(), v).is_ok() {
                        stats.ops_applied += 1;
                    }
                }
            }
            // 42..52: Oracle UK-changing UPDATE (B + U same SERIAL_ID)
            42..52 => {
                let keys = active_oracle.unlocked_existing_keys(table);
                if !keys.is_empty() {
                    let old_k = &keys[rng.range(keys.len())];
                    let new_k = format!("K{key_seq:04}");
                    key_seq += 1;
                    let v = (rng.next_u64() % 10_000) as i64;
                    if active_oracle.update(table, old_k, new_k, v).is_ok() {
                        stats.ops_applied += 1;
                    }
                }
            }
            // 52..60: Oracle DELETE
            52..60 => {
                let keys = active_oracle.unlocked_existing_keys(table);
                if !keys.is_empty() {
                    let k = &keys[rng.range(keys.len())];
                    if active_oracle.delete(table, k).is_ok() {
                        stats.ops_applied += 1;
                    }
                }
            }
            // 60..66: Begin long transaction (held open for later commit or rollback)
            60..66 => {
                let tx = active_oracle.begin_tx(table);
                let k = format!("KL{key_seq:04}");
                key_seq += 1;
                let v = (rng.next_u64() % 10_000) as i64;
                let _ = active_oracle.tx_insert(tx, k, v);
                // Optionally also update an unlocked existing key in the same long tx
                let keys = active_oracle.unlocked_existing_keys(table);
                if !keys.is_empty() && rng.range(2) == 0 {
                    let old_k = &keys[rng.range(keys.len())];
                    let _ = active_oracle.tx_update(tx, old_k, old_k.clone(), v + 1);
                }
            }
            // 66..71: Commit an open long transaction
            66..71 => {
                let open = active_oracle.open_tx_ids();
                if !open.is_empty() {
                    let tx = open[rng.range(open.len())];
                    active_oracle.commit_tx(tx).unwrap();
                    stats.ops_applied += 1;
                }
            }
            // 71..74: Rollback an open long transaction (permanent hole)
            71..74 => {
                let open = active_oracle.open_tx_ids();
                if !open.is_empty() {
                    let tx = open[rng.range(open.len())];
                    active_oracle.rollback_tx(tx).unwrap();
                }
            }
            // 74..77: RAC sequence jump
            74..77 => {
                let delta = 1 + (rng.next_u64() % 25);
                active_oracle.jump_sequence(table, delta);
            }
            // 77..82: Pod crash (write without checkpoint -> drop -> expire lease -> restart)
            77..82 if active_di.is_none() => {
                let _ = cdc.step_once(true).await;
                drop(cdc);
                clock.advance(Duration::from_secs(16));
                worker_seq += 1;
                cdc = CdcStreamJob::start(
                    make_cfg(worker_seq),
                    Arc::clone(&coord) as _,
                    Arc::clone(&active_oracle) as _,
                    Arc::clone(&doris) as _,
                    Arc::clone(&doris) as _,
                    Arc::clone(&coord) as _,
                    Arc::clone(&coord) as _,
                    gate.clone(),
                    Arc::clone(&notifier) as _,
                    pause.clone(),
                    shutdown.clone(),
                    Arc::clone(&clock) as _,
                    Arc::clone(&dual_apply),
                )
                .await
                .unwrap()
                .unwrap();
                stats.crashes += 1;
            }
            // 82..85: Lease loss + Zombie enumerator fencing check
            82..85 if active_di.is_none() => {
                clock.advance(Duration::from_secs(16));
                worker_seq += 1;
                let mut replacement = CdcStreamJob::start(
                    make_cfg(worker_seq),
                    Arc::clone(&coord) as _,
                    Arc::clone(&active_oracle) as _,
                    Arc::clone(&doris) as _,
                    Arc::clone(&doris) as _,
                    Arc::clone(&coord) as _,
                    Arc::clone(&coord) as _,
                    gate.clone(),
                    Arc::clone(&notifier) as _,
                    pause.clone(),
                    shutdown.clone(),
                    Arc::clone(&clock) as _,
                    Arc::clone(&dual_apply),
                )
                .await
                .unwrap()
                .unwrap();
                replacement.step_once(false).await.unwrap();
                replacement.save_checkpoint_now().await.unwrap();

                // Old zombie enumerator MUST be rejected with StaleToken!
                let err = cdc.save_checkpoint_now().await.unwrap_err();
                assert!(
                    matches!(err, Error::StaleToken),
                    "seed {seed} step {step}: zombie checkpoint was not fenced!"
                );
                assert!(cdc.is_lease_lost());
                cdc = replacement;
                stats.zombies_fenced += 1;
            }
            // 85..92: Start DataInit (CDC) — biased to also run AFTER SwitchSource!
            85..92 if active_di.is_none() => {
                let pre_versions: BTreeMap<String, u64> = lot_raw_v(&doris, table)
                    .into_iter()
                    .map(|(k, r)| (k, r.source_version))
                    .collect();
                job_seq += 1;
                let di = DataInitCdcSession::begin(
                    DataInitCdcConfig {
                        table: table.into(),
                        worker_id: format!("di-{job_seq}"),
                        job_id: job_seq,
                        target_splits: 3,
                        drain_timeout: Duration::from_secs(5),
                        rewind_window: Duration::from_secs(600),
                        backup_retention: Duration::from_secs(3600),
                    },
                    &cdc,
                    active_oracle.as_ref(),
                    doris.as_ref(),
                )
                .await
                .unwrap();
                active_di = Some((di, pre_versions));
            }
            // 92..97: SwitchSource (light, MFGA -> MFGB) mid-run when no DataInit is active
            // (only once the stream has a coverage point: a switch without one is refused)
            92..97
                if !switched && active_di.is_none() && step > 18 && cdc.coverage_ms().is_some() =>
            {
                // Model failover: uncommitted txs on failed MFGA roll back on crash
                for tx in active_oracle.open_tx_ids() {
                    active_oracle.rollback_tx(tx).unwrap();
                }
                active_oracle.detach_mirrors();
                worker_seq += 1;
                let (new_cdc, sw) = switch_source_light(
                    cdc,
                    make_cfg(worker_seq),
                    // MFGB mirrors commits (commit-time serials), so no transaction is ever
                    // open on it and a short rewind is enough; it starts after MFGB's oldest
                    // rows, so the new stream starts at a real predecessor.
                    RewindPolicy::new(Duration::from_secs(30), Duration::from_secs(30)),
                    Arc::clone(&coord) as _,
                    Arc::clone(&mfgb) as _,
                    Arc::clone(&doris) as _,
                    Arc::clone(&doris) as _,
                    Arc::clone(&coord) as _,
                    Arc::clone(&coord) as _,
                    gate.clone(),
                    Arc::clone(&notifier) as _,
                    pause.clone(),
                    shutdown.clone(),
                    Arc::clone(&clock) as _,
                    Arc::clone(&dual_apply),
                )
                .await
                .unwrap();
                assert_eq!(sw.new_epoch, sw.old_epoch + 1);
                cdc = new_cdc;
                active_oracle = Arc::clone(&mfgb);
                switched = true;
                stats.switches_completed += 1;
            }
            // 97..99: Transient OOM injection (exercising AIMD backoff)
            97..99 => {
                doris.inject_oom_failures(1);
                stats.ooms_injected += 1;
            }
            // 98..100: Direct CDC step
            _ => {}
        }

        // Advance CDC engine step regularly and check global monotonic non-regression on raw_v!
        if step % 2 == 0 || active_di.is_some() {
            step_with_oom_cooldown(&mut cdc, &pause, table, &clock, &mut oom_resume_at).await;
        }
        for (k, r) in &lot_raw_v(&doris, table) {
            if let Some(&prev_max) = high_water_live_ver.get(k) {
                assert!(
                    r.source_version >= prev_max,
                    "seed {seed} step {step}: raw_v regressed on key {k}: now ver={} < prior ver={prev_max} (switched={switched}, epoch={})",
                    r.source_version,
                    cdc.epoch()
                );
            }
            high_water_live_ver.insert(k.clone(), r.source_version);
        }

        // Advance active DataInit by 1 fine-grained step and verify NO user-visible regression!
        if let Some((ref mut di, ref pre_versions)) = active_di {
            let phase_before = di.phase();
            di.advance_step(
                &cdc,
                active_oracle.as_ref(),
                doris.as_ref(),
                doris.as_ref(),
                doris.as_ref(),
                doris.as_ref(),
                &gate,
                clock.as_ref(),
            )
            .await
            .unwrap_or_else(|e| {
                panic!("seed {seed} step {step}: DataInit step in {phase_before:?} failed: {e:?}")
            });

            let live_now = lot_raw_v(&doris, table);
            for (k, r) in &live_now {
                if let Some(&old_ver) = pre_versions.get(k)
                    && r.source_version < old_ver
                {
                    panic!(
                        "seed {seed} step {step}: user-visible regression on key {k}: \
                         now ver={} (seq={}, epoch={}, src={}) < pre-DataInit ver={old_ver}; \
                         di_phase={:?} captured_p={} cdc_epoch={} cdc_hw={} cdc_last_batch={} \
                         cdc_applied_batch={} switched={switched}",
                        r.source_version,
                        r.seq,
                        r.epoch,
                        r.src,
                        di.phase(),
                        di.captured_p(),
                        cdc.epoch(),
                        cdc.high_watermark(),
                        cdc.last_batch_id(),
                        cdc.applied_batch_id(),
                    );
                }
            }

            if di.is_done() {
                active_di = None;
                stats.datainits_completed += 1;
                if switched {
                    stats.post_switch_datainits += 1;
                }
            }
        }
    }

    // Quiesce phase: settle any remaining open transactions, finish active DataInit, flush CDC
    for tx in active_oracle.open_tx_ids() {
        if rng.range(2) == 0 {
            active_oracle.commit_tx(tx).unwrap();
        } else {
            active_oracle.rollback_tx(tx).unwrap();
        }
    }
    if let Some((mut di, pre_versions)) = active_di.take() {
        while !di.is_done() {
            clock.advance(Duration::from_secs(1));
            step_with_oom_cooldown(&mut cdc, &pause, table, &clock, &mut oom_resume_at).await;
            di.advance_step(
                &cdc,
                active_oracle.as_ref(),
                doris.as_ref(),
                doris.as_ref(),
                doris.as_ref(),
                doris.as_ref(),
                &gate,
                clock.as_ref(),
            )
            .await
            .unwrap();

            let live_now = lot_raw_v(&doris, table);
            for (k, r) in &live_now {
                if let Some(&old_ver) = pre_versions.get(k) {
                    assert!(
                        r.source_version >= old_ver,
                        "seed {seed} quiesce: regression on key {k}: {} < {}",
                        r.source_version,
                        old_ver
                    );
                }
            }
        }
        stats.datainits_completed += 1;
        if switched {
            stats.post_switch_datainits += 1;
        }
    }

    // Old holes are re-read less often (`hole_reread_interval`), so `Idle` alone does not
    // mean caught up: wait until the coverage point passes the start of the quiesce (every
    // change committed before it is in `log`; the quiesce commits happen at that instant).
    let quiesce_start = i64::try_from(clock.now().as_millis()).unwrap();
    for _ in 0..2000 {
        let tick = Duration::from_secs(1);
        clock.advance(cdc.oom_retry_delay().map_or(tick, |retry| retry.max(tick)));
        let outcome =
            step_with_oom_cooldown(&mut cdc, &pause, table, &clock, &mut oom_resume_at).await;
        if outcome == CdcStepOutcome::Idle && cdc.coverage_ms().is_some_and(|c| c > quiesce_start) {
            break;
        }
    }
    cdc.save_checkpoint_now().await.unwrap();

    // Verify WriteGate prevented every Stage 0 Spike 3 swap hazard & Snowflake prevented batch_id collisions
    assert_eq!(
        doris.unsynchronized_swaps(),
        0,
        "seed {seed}: unsynchronized swap"
    );
    assert_eq!(
        doris.lost_writes_during_swap(),
        0,
        "seed {seed}: lost writes"
    );
    assert_eq!(
        doris.misrouted_applies_during_swap(),
        0,
        "seed {seed}: misrouted applies"
    );
    assert_eq!(
        doris.batch_id_collisions(table),
        0,
        "seed {seed}: __batch_id collision"
    );

    // FINAL INVARIANT: raw_v == Oracle source table 100% identically!
    let expected: BTreeMap<RowKey, Row> = active_oracle.rows(table);
    let actual: BTreeMap<RowKey, Row> = doris
        .raw_v(table)
        .into_iter()
        .map(|(k, r)| (k, r.row))
        .collect();

    assert_eq!(
        actual,
        expected,
        "seed {seed}: raw_v diverged from FakeOracle after quiescing (switched={switched}, epoch={})",
        cdc.epoch()
    );

    stats
}

/// Run one seed on its own current-thread runtime with paused Tokio time. Every deadline
/// inside it (the WriteGate drain, lease renewals) then runs on virtual time, so the result
/// never depends on how fast the host is: on a busy host, seeds sharing one runtime starved
/// each other and a DataInit drain that already held every slot hit its 5 s wall deadline.
fn run_seed_paused(seed: u64, steps: usize) -> SimStats {
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .start_paused(true)
        .build()
        .unwrap()
        .block_on(run_simulation_seed(seed, steps))
}

/// Hang watchdog only (a stuck seed would otherwise spin forever on virtual time); far above
/// the normal run time, so host speed does not decide the result.
const HANG_WATCHDOG: Duration = Duration::from_secs(600);

#[test]
fn scenario_q_deterministic_simulation_200_seeds() {
    let mut total_ops = 0usize;
    let mut total_crashes = 0usize;
    let mut total_zombies = 0usize;
    let mut total_datainits = 0usize;
    let mut total_post_switch_datainits = 0usize;
    let mut total_switches = 0usize;
    let mut total_ooms = 0usize;

    // Each seed owns its fake stores, clock and runtime. Two threads run the seeds.
    let (tx, rx) = std::sync::mpsc::channel();
    let threads: Vec<_> = (0..2u64)
        .map(|t| {
            let tx = tx.clone();
            std::thread::spawn(move || {
                for seed in (1u64..=200).filter(|s| s % 2 == t) {
                    tx.send(run_seed_paused(seed, 180)).unwrap();
                }
            })
        })
        .collect();
    drop(tx);
    for _ in 0..200 {
        let st = match rx.recv_timeout(HANG_WATCHDOG) {
            Ok(st) => st,
            // A seed panicked: surface its message below.
            Err(std::sync::mpsc::RecvTimeoutError::Disconnected) => break,
            Err(std::sync::mpsc::RecvTimeoutError::Timeout) => {
                panic!("a simulation seed made no progress for {HANG_WATCHDOG:?}")
            }
        };
        total_ops += st.ops_applied;
        total_crashes += st.crashes;
        total_zombies += st.zombies_fenced;
        total_datainits += st.datainits_completed;
        total_post_switch_datainits += st.post_switch_datainits;
        total_switches += st.switches_completed;
        total_ooms += st.ooms_injected;
    }
    for t in threads {
        if let Err(panic) = t.join() {
            std::panic::resume_unwind(panic);
        }
    }

    // Ensure every fault/feature class was actually exercised across the 200-seed campaign
    assert!(total_ops > 10_000);
    assert!(total_crashes > 100);
    assert!(total_zombies > 100);
    assert!(total_datainits > 100);
    assert!(total_post_switch_datainits > 50);
    assert!(total_switches > 100);
    assert!(total_ooms > 100);
}

#[test]
fn scenario_q_regression_seed_17192() {
    // The final OOM injection exercises a floor retry during quiescence.
    run_seed_paused(17192, 120);
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(32))]
    #[test]
    fn scenario_q_proptest_random_seeds(seed in 1000u64..100_000u64) {
        let _ = run_seed_paused(seed, 120);
    }
}
