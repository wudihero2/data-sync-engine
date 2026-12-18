//! SwitchSource: deterministic reproductions of the rows the engine's light switch loses, and
//! an engine-level simulation (two mirrored FakeOracles, real `CdcStreamJob`, FakeDoris) that
//! the pipeline's switch never skips a row committed after the switch.
//!
//! The sources are two independent FakeOracles fed the same changes, each assigning its own
//! `SERIAL_ID` and `CDC_CREATED_AT` at insert time, like MFGA and MFGB written by the same
//! application (the engine's `spawn_standby` mirror assigns serials at commit time and would
//! hide insert-time effects).

mod support;

use dse_coord_local::Local;
use dse_core::Error;
use dse_engine::{DualApplyState, SwitchSourceResult, switch_source_light};
use dse_jobs::{CdcStreamParams, SwitchSourceParams};
use dse_pipeline::runners::{SwitchSourceOutcome, run_switch_source};
use dse_pipeline::stream::cdc_config;
use dse_pipeline::{CdcHandle, PipelineContext, SourceGroupSettings};
use rand::rngs::StdRng;
use rand::{Rng, SeedableRng};
use std::collections::BTreeSet;
use std::sync::{Arc, Mutex};
use std::time::Duration;
use support::{Cluster, CoordStores, Mirror, MirrorTx, T, diff, drain};

const START_MS: u64 = 1_766_000_000_000;

fn cluster(m: &Mirror, group: SourceGroupSettings) -> Cluster {
    let mut c = Cluster::new(
        m.clock(),
        CoordStores::local(m.clock()),
        vec![m.a.clone(), m.b.clone()],
    );
    // The manual clock jumps: keep leases and gate slots alive across the jumps.
    c.settings.lease_ttl = Duration::from_secs(24 * 3600);
    c.settings.switch.default = group;
    c
}

/// How to switch.
#[derive(Clone, Copy)]
enum Switch {
    /// The engine's `switch_source_light` with this rewind.
    Engine(Duration),
    /// `run_switch_source` from another worker while the owner keeps stepping.
    Pipeline,
}

async fn engine_switch(
    ctx: &PipelineContext,
    h: &CdcHandle,
    rewind: Duration,
) -> SwitchSourceResult {
    let old = h.lock().await.take().expect("running job");
    let target = ctx.source("MFGB").unwrap();
    let cfg = cdc_config(
        ctx,
        ctx.table(T).unwrap().schema(),
        &CdcStreamParams::default(),
        1,
    );
    let (job, r) = switch_source_light(
        old,
        cfg,
        rewind,
        Arc::clone(&ctx.leases),
        target,
        Arc::clone(&ctx.sinks.log),
        Arc::clone(&ctx.sinks.applier),
        Arc::clone(&ctx.state),
        Arc::new(Local::new(Arc::clone(&ctx.clock))),
        ctx.write_gate.clone(),
        Arc::clone(&ctx.notifier),
        ctx.pause.clone(),
        ctx.shutdown.clone(),
        Arc::clone(&ctx.clock),
        Arc::new(Mutex::new(DualApplyState::default())),
    )
    .await
    .unwrap();
    // The handle restarts the stream from the checkpoint the engine saved.
    job.graceful_shutdown().await.unwrap();
    r
}

/// Switch to MFGB from worker `w2` while `h` (owned by another worker) keeps stepping.
async fn pipeline_switch(
    w2: &PipelineContext,
    h: &CdcHandle,
    params: SwitchSourceParams,
) -> dse_core::Result<SwitchSourceOutcome> {
    let w2 = w2.clone();
    let task = tokio::spawn(async move { run_switch_source(&w2, T, &params, 9).await });
    while !task.is_finished() {
        h.step().await.unwrap();
        tokio::time::sleep(Duration::from_millis(1)).await;
    }
    task.await.unwrap()
}

async fn do_switch(c: &Cluster, w1: &PipelineContext, h: &CdcHandle, how: Switch) -> u64 {
    match how {
        Switch::Engine(r) => engine_switch(w1, h, r).await.start_serial_hw,
        Switch::Pipeline => {
            let w2 = c.worker("w2");
            let out = pipeline_switch(
                &w2,
                h,
                SwitchSourceParams {
                    target_source: Some("MFGB".into()),
                    ..Default::default()
                },
            )
            .await
            .unwrap();
            assert_eq!((out.new_source.as_str(), out.new_epoch), ("MFGB", 1));
            out.start_serial_hw
        }
    }
}

fn seed(m: &Mirror, n: usize) {
    for i in 0..n {
        m.insert(&format!("K{i:02}"), i as i64);
    }
}

/// A transaction that starts before the rewind start and commits after the switch.
async fn txn_across_switch(how: Switch, group: SourceGroupSettings) -> Vec<String> {
    let m = Mirror::new(START_MS);
    let c = cluster(&m, group);
    seed(&m, 10);
    m.tick(Duration::from_secs(1));
    let w1 = c.worker("w1");
    let h = CdcHandle::start(&w1, T, CdcStreamParams::default(), 1)
        .await
        .unwrap();
    drain(&h).await;

    m.tick(Duration::from_secs(1));
    let long = m.begin();
    m.tx_insert(&long, "LONG", 7);
    m.tx_update(&long, "K01", "K01", 101);
    for i in 0..20 {
        m.tick(Duration::from_secs(1));
        m.update(
            &format!("K{:02}", 2 + i % 8),
            &format!("K{:02}", 2 + i % 8),
            1000 + i,
        );
    }
    drain(&h).await; // LONG and K01's update are holes on MFGA
    do_switch(&c, &w1, &h, how).await;
    m.tick(Duration::from_secs(1));
    m.commit(long);
    m.tick(Duration::from_secs(1));
    m.insert("AFTER", 1);
    drain(&h).await;
    assert_eq!(m.a.rows(T), m.b.rows(T));
    diff(&m.b.rows(T), &c.raw_v())
}

#[tokio::test(flavor = "multi_thread")]
async fn repro_transaction_open_across_the_rewind_start() {
    // The engine re-reads MFGB from now - 5 s: the 21 s old transaction is skipped.
    let short = SourceGroupSettings {
        rewind: Duration::from_secs(5),
        max_transaction_duration: Duration::from_secs(5),
    };
    let lost = txn_across_switch(Switch::Engine(short.rewind), short).await;
    assert_eq!(
        lost,
        vec!["K01", "LONG"],
        "engine switch skips the open transaction"
    );

    // A rewind shorter than the longest transaction is refused.
    let m = Mirror::new(START_MS);
    let c = cluster(
        &m,
        SourceGroupSettings {
            rewind: Duration::from_secs(5),
            max_transaction_duration: Duration::from_secs(30),
        },
    );
    seed(&m, 2);
    let w1 = c.worker("w1");
    let h = CdcHandle::start(&w1, T, CdcStreamParams::default(), 1)
        .await
        .unwrap();
    drain(&h).await;
    let e = pipeline_switch(
        &c.worker("w2"),
        &h,
        SwitchSourceParams {
            target_source: Some("MFGB".into()),
            ..Default::default()
        },
    )
    .await
    .unwrap_err();
    assert!(
        matches!(&e, Error::InvalidInput(m) if m.contains("max_transaction_duration")),
        "{e}"
    );

    // Rewind >= the longest transaction: nothing is lost.
    let ok = SourceGroupSettings {
        rewind: Duration::from_secs(45),
        max_transaction_duration: Duration::from_secs(30),
    };
    assert_eq!(
        txn_across_switch(Switch::Pipeline, ok).await,
        Vec::<String>::new()
    );
}

/// Quiet table: a transaction starts after the rewind start and is still open at the switch;
/// the first committed serial after the rewind start is newer than its serials.
async fn quiet_table(how: Switch) -> Vec<String> {
    let group = SourceGroupSettings {
        rewind: Duration::from_secs(60),
        max_transaction_duration: Duration::from_secs(45),
    };
    let m = Mirror::new(START_MS);
    let c = cluster(&m, group);
    seed(&m, 5);
    let w1 = c.worker("w1");
    let h = CdcHandle::start(&w1, T, CdcStreamParams::default(), 1)
        .await
        .unwrap();
    drain(&h).await;
    m.tick(Duration::from_secs(100));
    drain(&h).await;
    let long = m.begin(); // starts 30 s before the switch (inside the 60 s rewind)
    m.tx_insert(&long, "LONG", 7);
    m.tick(Duration::from_secs(20));
    m.insert("X", 1); // first commit after the rewind start, newer serial than LONG
    m.tick(Duration::from_secs(10));
    drain(&h).await;
    do_switch(&c, &w1, &h, how).await;
    m.commit(long);
    m.tick(Duration::from_secs(1));
    drain(&h).await;
    diff(&m.b.rows(T), &c.raw_v())
}

#[tokio::test(flavor = "multi_thread")]
async fn repro_first_serial_minus_one_skips_an_open_transaction() {
    assert_eq!(
        quiet_table(Switch::Engine(Duration::from_secs(60))).await,
        vec!["LONG"],
        "engine starts at first_after_T0 - 1 = LONG's serial"
    );
    assert_eq!(quiet_table(Switch::Pipeline).await, Vec::<String>::new());
}

/// The live failure: the old stream lags (its last complete poll is long before the switch)
/// and the rewind is anchored on "now".
async fn lagging_stream(how: Switch) -> Vec<String> {
    let group = SourceGroupSettings {
        rewind: Duration::from_secs(5),
        max_transaction_duration: Duration::from_secs(2),
    };
    let m = Mirror::new(START_MS);
    let c = cluster(&m, group);
    seed(&m, 10);
    let w1 = c.worker("w1");
    let h = CdcHandle::start(&w1, T, CdcStreamParams::default(), 1)
        .await
        .unwrap();
    drain(&h).await;
    // The stream stops polling (slow loads, stalled source) while writes go on for 20 s.
    m.tick(Duration::from_secs(2));
    m.insert("GAP_INS", 1);
    m.tick(Duration::from_secs(1));
    m.delete("K03");
    m.tick(Duration::from_secs(1));
    m.update("K04", "K04X", 44);
    m.tick(Duration::from_secs(1));
    m.update("K05", "K05", 55);
    m.tick(Duration::from_secs(14));
    m.insert("RECENT", 2);
    m.tick(Duration::from_secs(1));
    do_switch(&c, &w1, &h, how).await;
    drain(&h).await;
    diff(&m.b.rows(T), &c.raw_v())
}

#[tokio::test(flavor = "multi_thread")]
async fn repro_lagging_old_stream_loses_and_leaves_stale_rows() {
    // Missing: GAP_INS and K04X (inserted / re-keyed in the gap); stale: K03 (deleted), K04
    // (old key of the re-key), K05 (old value). RECENT is inside the 5 s rewind and arrives.
    assert_eq!(
        lagging_stream(Switch::Engine(Duration::from_secs(5))).await,
        vec!["GAP_INS", "K03", "K04", "K04X", "K05"]
    );
    assert_eq!(lagging_stream(Switch::Pipeline).await, Vec::<String>::new());
}

// ---------------------------------------------------------------------------------------------
// Simulation
// ---------------------------------------------------------------------------------------------

struct OpenTx {
    tx: MirrorTx,
    opened_ms: u64,
    /// Keys this transaction locked.
    keys: Vec<String>,
    /// Only fresh inserts (safe to roll back).
    inserts_only: bool,
}

/// Random mirrored workload with transactions up to `max_transaction_duration`, a stream that
/// lags in random stretches, and one switch in the middle. Returns the keys raw_v gets wrong
/// and how many holes the new stream tracked right after the switch.
async fn simulate(seed: u64, how: Switch) -> (Vec<String>, usize) {
    let group = SourceGroupSettings {
        rewind: Duration::from_secs(30),
        max_transaction_duration: Duration::from_secs(20),
    };
    let max_txn_ms = 20_000u64;
    let m = Mirror::new(START_MS);
    let c = cluster(&m, group);
    let mut rng = StdRng::seed_from_u64(seed);
    let mut existing: BTreeSet<String> = BTreeSet::new();
    let mut locked: BTreeSet<String> = BTreeSet::new();
    let mut next_key = 0u32;
    let mut fresh = |p: &str| {
        next_key += 1;
        format!("{p}{next_key:04}")
    };
    for _ in 0..20 {
        let k = fresh("S");
        m.insert(&k, 1);
        existing.insert(k);
    }
    let w1 = c.worker("w1");
    let h = CdcHandle::start(&w1, T, CdcStreamParams::default(), 1)
        .await
        .unwrap();
    drain(&h).await;
    let mut open: Vec<OpenTx> = Vec::new();
    let mut lag_until = 0u64;
    let mut holes_after_switch = 0;
    let steps = 400;
    for step in 0..steps {
        m.tick(Duration::from_millis(rng.random_range(0..1500)));
        let now = m.now_ms();
        // Commit transactions before they exceed the longest transaction.
        let mut i = 0;
        while i < open.len() {
            let age = now - open[i].opened_ms;
            let roll = rng.random_range(0..100);
            if age + 1500 >= max_txn_ms || roll < 6 {
                let o = open.swap_remove(i);
                for k in &o.keys {
                    locked.remove(k);
                }
                if o.inserts_only && rng.random_range(0..4) == 0 {
                    m.a.rollback_tx(o.tx.a).unwrap();
                    m.b.rollback_tx(o.tx.b).unwrap();
                    for k in &o.keys {
                        existing.remove(k);
                    }
                } else {
                    m.commit(o.tx);
                }
            } else {
                i += 1;
            }
        }
        let free: Vec<String> = existing.difference(&locked).cloned().collect();
        match rng.random_range(0..10) {
            0 if open.len() < 3 => open.push(OpenTx {
                tx: m.begin(),
                opened_ms: now,
                keys: Vec::new(),
                inserts_only: true,
            }),
            1..=4 if !open.is_empty() => {
                let i = rng.random_range(0..open.len());
                let o = &mut open[i];
                if free.is_empty() || rng.random_range(0..3) == 0 {
                    let k = fresh("T");
                    m.tx_insert(&o.tx, &k, rng.random_range(0..1000));
                    existing.insert(k.clone());
                    locked.insert(k.clone());
                    o.keys.push(k);
                } else {
                    let k = free[rng.random_range(0..free.len())].clone();
                    o.inserts_only = false;
                    locked.insert(k.clone());
                    o.keys.push(k.clone());
                    match rng.random_range(0..4) {
                        0 => {
                            m.tx_delete(&o.tx, &k);
                            existing.remove(&k);
                        }
                        1 => {
                            let nk = fresh("R");
                            m.tx_update(&o.tx, &k, &nk, rng.random_range(0..1000));
                            existing.remove(&k);
                            existing.insert(nk.clone());
                            locked.insert(nk.clone());
                            o.keys.push(nk);
                        }
                        _ => m.tx_update(&o.tx, &k, &k, rng.random_range(0..1000)),
                    }
                }
            }
            _ => {
                if free.is_empty() || rng.random_range(0..3) == 0 {
                    let k = fresh("A");
                    m.insert(&k, rng.random_range(0..1000));
                    existing.insert(k);
                } else {
                    let k = free[rng.random_range(0..free.len())].clone();
                    match rng.random_range(0..4) {
                        0 => {
                            m.delete(&k);
                            existing.remove(&k);
                        }
                        1 => {
                            let nk = fresh("R");
                            m.update(&k, &nk, rng.random_range(0..1000));
                            existing.remove(&k);
                            existing.insert(nk);
                        }
                        _ => m.update(&k, &k, rng.random_range(0..1000)),
                    }
                }
            }
        }
        // The stream lags in stretches of up to 40 s.
        if now >= lag_until {
            if rng.random_range(0..25) == 0 {
                lag_until = now + rng.random_range(5_000..40_000);
            } else {
                h.step().await.unwrap();
            }
        }
        if step == steps / 2 {
            do_switch(&c, &w1, &h, how).await;
            // Serials of transactions still open are holes on the new source.
            h.step().await.unwrap();
            h.step().await.unwrap();
            holes_after_switch = h.lock().await.as_ref().map_or(0, |j| j.open_holes().len());
        }
    }
    for o in open.drain(..) {
        m.commit(o.tx);
    }
    m.tick(Duration::from_secs(1));
    drain(&h).await;
    assert_eq!(m.a.rows(T), m.b.rows(T), "seed {seed}: sources diverged");
    assert_eq!(
        h.lock().await.as_ref().map(|j| j.epoch()),
        Some(1),
        "seed {seed}"
    );
    assert_eq!(w1.table(T).unwrap().source, "MFGB");
    (diff(&m.b.rows(T), &c.raw_v()), holes_after_switch)
}

#[tokio::test(flavor = "multi_thread")]
async fn simulated_switches_never_skip_a_committed_row() {
    const SEEDS: u64 = 64;
    let (mut engine_failures, mut with_holes) = (0, 0);
    for seed in 0..SEEDS {
        let (bad, holes) = simulate(seed, Switch::Pipeline).await;
        assert!(
            bad.is_empty(),
            "seed {seed}: pipeline switch got {bad:?} wrong"
        );
        with_holes += usize::from(holes > 0);
        if !simulate(seed, Switch::Engine(Duration::from_secs(30)))
            .await
            .0
            .is_empty()
        {
            engine_failures += 1;
        }
    }
    // The workload is sharp enough to catch the engine's light switch, and transactions open
    // across the switch were tracked as holes on the new source.
    assert!(
        engine_failures > 0,
        "the simulation never caught a lost row"
    );
    assert!(with_holes > 0, "no transaction was open across a switch");
    eprintln!(
        "engine switch lost rows in {engine_failures} of {SEEDS} seeds; holes on the new \
         source after {with_holes} switches"
    );
}
