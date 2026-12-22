//! SwitchSource through the pipeline: the switch runs from another worker (`run_switch_source`
//! queues it in the control record) while the stream owner keeps stepping, and the rewind is
//! anchored on the coverage point the owner persisted. The same reproductions run directly
//! against the engine in `dse-engine/tests/switch_source.rs`; here they check that the
//! cross-process path feeds the engine the right inputs.
//!
//! The sources are two independent FakeOracles fed the same changes, each assigning its own
//! `SERIAL_ID` and `CDC_CREATED_AT` at insert time, like MFGA and MFGB written by the same
//! application.

mod support;

use dse_core::Error;
use dse_jobs::{CdcStreamParams, SwitchSourceParams};
use dse_pipeline::runners::{SwitchSourceOutcome, run_switch_source};
use dse_pipeline::{CdcHandle, PipelineContext, SourceGroupSettings};
use rand::rngs::StdRng;
use rand::{Rng, SeedableRng};
use std::collections::BTreeSet;
use std::time::Duration;
use support::{Cluster, CoordStores, Mirror, MirrorTx, T, diff, drain, drain_covered};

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

/// Switch to MFGB from worker `w2` and check the outcome.
async fn do_switch(c: &Cluster, h: &CdcHandle) -> SwitchSourceOutcome {
    let out = pipeline_switch(
        &c.worker("w2"),
        h,
        SwitchSourceParams {
            target_source: Some("MFGB".into()),
            ..Default::default()
        },
    )
    .await
    .unwrap();
    assert_eq!((out.new_source.as_str(), out.new_epoch), ("MFGB", 1));
    assert!(out.coverage_ms.is_some(), "{out:?}");
    out
}

fn seed(m: &Mirror, n: usize) {
    for i in 0..n {
        m.insert(&format!("K{i:02}"), i as i64);
    }
}

/// A transaction that starts before the rewind start and commits after the switch.
async fn txn_across_switch(group: SourceGroupSettings) -> Vec<String> {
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
    do_switch(&c, &h).await;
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
    assert_eq!(txn_across_switch(ok).await, Vec::<String>::new());
}

/// Quiet table: a transaction starts after the rewind start and is still open at the switch;
/// the first committed serial after the rewind start is newer than its serials.
async fn quiet_table() -> Vec<String> {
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
    do_switch(&c, &h).await;
    let before = w1.checkpoint(T).await.unwrap();
    assert!(
        before.switch_hole.is_some(),
        "switch range must survive pipeline restart"
    );
    m.commit(long);
    m.tick(Duration::from_secs(46));
    drain(&h).await;
    let after = w1.checkpoint(T).await.unwrap();
    assert!(after.switch_hole.is_none());
    assert_eq!(
        after.switch_hole_audit.len(),
        before.switch_hole_audit.len() + 1
    );
    diff(&m.b.rows(T), &c.raw_v())
}

#[tokio::test(flavor = "multi_thread")]
async fn repro_first_serial_minus_one_skips_an_open_transaction() {
    assert_eq!(quiet_table().await, Vec::<String>::new());
}

/// The live failure: the old stream lags (its last complete poll is long before the switch)
/// and the rewind is anchored on "now".
async fn lagging_stream() -> Vec<String> {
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
    do_switch(&c, &h).await;
    drain(&h).await;
    diff(&m.b.rows(T), &c.raw_v())
}

#[tokio::test(flavor = "multi_thread")]
async fn repro_lagging_old_stream_loses_and_leaves_stale_rows() {
    // GAP_INS, K03 (deleted), K04 -> K04X (re-keyed) and K05 change in the 20 s the owner
    // does not poll; the rewind starts before the coverage point the owner persisted.
    assert_eq!(lagging_stream().await, Vec::<String>::new());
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
async fn simulate(seed: u64) -> (Vec<String>, usize) {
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
            do_switch(&c, &h).await;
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
    drain_covered(&h, &m).await;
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
    let mut with_holes = 0;
    for seed in 0..SEEDS {
        let (bad, holes) = simulate(seed).await;
        assert!(
            bad.is_empty(),
            "seed {seed}: pipeline switch got {bad:?} wrong"
        );
        with_holes += usize::from(holes > 0);
    }
    // Transactions open across the switch were tracked as holes on the new source.
    assert!(with_holes > 0, "no transaction was open across a switch");
    eprintln!("holes on the new source after {with_holes} of {SEEDS} switches");
}
