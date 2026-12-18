//! End to end: dse-engine CdcStream and DataInit driven against FakeOracle with the real Doris
//! sink (DorisLogSink, DorisRawApplier, DorisRawWriter, DorisSwapTarget). `raw_v` in Doris must
//! equal the source, and no row may be lost or regress across the DataInit swap.
#![cfg(feature = "it")]
mod support;

use dse_coord_local::Local;
use dse_engine::{
    CdcStreamConfig, CdcStreamJob, DataInitCdcConfig, DataInitCdcSession, DataInitPhase,
    DualApplyState, FakeOracle, ManualClock, MemoryNotifier, PauseController, ShutdownSignal,
    WriteGate, testkit::lot_schema,
};
use dse_sink_doris::{
    Doris,
    apply::{Bindings, DorisRawApplier},
    log_sink::DorisLogSink,
    raw_writer::DorisRawWriter,
    swap::{Always, DorisSwapTarget, TxnDecision},
};
use mysql_async::prelude::Queryable;
use std::{
    collections::BTreeMap,
    sync::{Arc, Mutex},
    time::Duration,
};
use support::*;

/// `raw_v` rows keyed by LOT_ID, rendered as text.
async fn raw_v(doris: &Doris, db: &str, table: &str) -> BTreeMap<String, Vec<Option<String>>> {
    let cols = [
        "LOT_ID",
        "STEP_NO",
        "QTY",
        "NOTE",
        "UPDATED_AT",
        "ROW_VERSION",
    ];
    let sql = format!(
        "SELECT {} FROM `{db}_v`.`{table}`",
        cols.map(|c| format!("CAST(`{c}` AS STRING)")).join(", ")
    );
    let mut conn = doris.sql.get_conn().await.unwrap();
    let rows: Vec<mysql_async::Row> = conn.query(sql).await.unwrap();
    rows.into_iter()
        .map(|r| {
            let v: Vec<Option<String>> = (0..r.len())
                .map(|i| r.get::<Option<String>, _>(i).unwrap())
                .collect();
            (v[0].clone().unwrap(), v)
        })
        .collect()
}

fn source(oracle: &FakeOracle, table: &str) -> BTreeMap<String, Vec<Option<String>>> {
    oracle
        .rows(table)
        .into_values()
        .map(|row| {
            let v: Vec<Option<String>> = row.iter().map(datum_text).collect();
            (v[0].clone().unwrap(), v)
        })
        .collect()
}

#[tokio::test(flavor = "multi_thread")]
async fn cdc_stream_and_datainit_on_real_doris_converge_without_loss() {
    with_db(|doris, db| async move {
        let table = "lot_hist";
        let schema = lot_schema(table);
        let b = binding(schema.clone(), &db);
        create_tables(&doris, &b).await;
        let bindings = Bindings::default();
        bindings.insert(b.clone()).unwrap();
        let log_sink = Arc::new(DorisLogSink::new(doris.clone(), bindings.clone()));
        let applier =
            Arc::new(DorisRawApplier::new(doris.clone(), bindings.clone(), "e2e", 904).unwrap());
        let writer = DorisRawWriter::new(doris.clone(), bindings.clone());
        let swap = DorisSwapTarget::new(
            doris.clone(),
            bindings,
            Arc::new(Always(TxnDecision::Abort)),
            Duration::from_secs(3600),
        );

        // The CDC timestamps must fall inside the log's dynamic partitions.
        let now_ms = chrono::Utc::now().timestamp_millis() as u64;
        let clock = Arc::new(ManualClock::new(now_ms - 600_000));
        let coord = Arc::new(Local::new(Arc::clone(&clock) as _));
        let oracle = FakeOracle::new("MFGA", Arc::clone(&clock) as _);
        let notifier = Arc::new(MemoryNotifier::new());
        let gate = WriteGate::new(
            Arc::clone(&coord) as _,
            Arc::clone(&coord) as _,
            Arc::clone(&notifier) as _,
            Arc::clone(&clock) as _,
            4,
            Duration::from_secs(30),
        );
        let mut cfg = CdcStreamConfig::default_for(Arc::clone(&schema), "pod-1");
        cfg.trigger.max_wait = Duration::ZERO;
        cfg.checkpoint_interval = Duration::ZERO;
        let mut cdc = CdcStreamJob::start(
            cfg,
            Arc::clone(&coord) as _,
            Arc::clone(&oracle) as _,
            Arc::clone(&log_sink) as _,
            Arc::clone(&applier) as _,
            Arc::clone(&coord) as _,
            Arc::clone(&coord) as _,
            gate.clone(),
            Arc::clone(&notifier) as _,
            PauseController::new(),
            ShutdownSignal::new(),
            Arc::clone(&clock) as _,
            Arc::new(Mutex::new(DualApplyState::default())),
        )
        .await
        .unwrap()
        .expect("enumerator lease");

        // Plain CDC: inserts, a same-key update, a key-changing update and a delete.
        for i in 1..=12 {
            oracle.insert(table, format!("K{i:02}"), i * 10).unwrap();
        }
        oracle.update(table, "K01", "K01", 111).unwrap();
        oracle.update(table, "K05", "K05_MOVED", 555).unwrap();
        oracle.delete(table, "K06").unwrap();
        clock.advance(Duration::from_secs(1));
        cdc.step_once(false).await.unwrap();
        assert_eq!(
            raw_v(&doris, &db, table).await,
            source(&oracle, table),
            "after CDC"
        );
        let pre: BTreeMap<String, i64> = raw_v(&doris, &db, table)
            .await
            .into_iter()
            .map(|(k, v)| (k, v[5].as_deref().unwrap().parse().unwrap()))
            .collect();

        // DataInit while CDC keeps writing, including a long transaction committed mid-way.
        let long_tx = oracle.begin_tx(table);
        oracle.tx_insert(long_tx, "K_LONG", 777).unwrap();
        let mut di = DataInitCdcSession::begin(
            DataInitCdcConfig {
                table: table.into(),
                worker_id: "datainit-1".into(),
                job_id: 99,
                target_splits: 3,
                drain_timeout: Duration::from_secs(30),
                rewind_window: Duration::from_secs(1800),
                backup_retention: Duration::from_secs(3600),
            },
            &cdc,
            oracle.as_ref(),
            &swap,
        )
        .await
        .unwrap();
        let mut step = 0;
        while !di.is_done() {
            step += 1;
            assert!(step < 200, "DataInit did not finish");
            match step {
                1 => {
                    oracle.update(table, "K02", "K02", 222).unwrap();
                    oracle.delete(table, "K03").unwrap();
                }
                2 => {
                    oracle.update(table, "K04", "K04_RENAMED", 444).unwrap();
                    oracle.insert(table, "K_NEW", 888).unwrap();
                }
                3 => oracle.commit_tx(long_tx).unwrap(),
                4 => {
                    oracle.update(table, "K07", "K07", 707).unwrap();
                }
                _ => {}
            }
            clock.advance(Duration::from_secs(1));
            cdc.step_once(false).await.unwrap();
            di.advance_step(
                &cdc,
                oracle.as_ref(),
                &writer,
                log_sink.as_ref(),
                applier.as_ref(),
                &swap,
                &gate,
                clock.as_ref(),
            )
            .await
            .unwrap();
            // No user-visible regression at any step, including across the swap.
            for (k, v) in raw_v(&doris, &db, table).await {
                if let Some(old) = pre.get(&k) {
                    let now: i64 = v[5].as_deref().unwrap().parse().unwrap();
                    assert!(now >= *old, "regression on {k}: {now} < {old}");
                }
            }
        }
        assert_eq!(di.phase(), DataInitPhase::Done);
        assert!(di.retention().is_some());
        assert!(swap.backup_retention(table).await.unwrap().is_some());

        // Right after the swap nothing is missing; one more CDC step converges exactly.
        let after_swap = raw_v(&doris, &db, table).await;
        let src = source(&oracle, table);
        for k in after_swap.keys() {
            assert!(
                src.contains_key(k),
                "{k} visible after swap but not in source"
            );
        }
        clock.advance(Duration::from_secs(1));
        cdc.step_once(false).await.unwrap();
        assert_eq!(
            raw_v(&doris, &db, table).await,
            source(&oracle, table),
            "after DataInit"
        );
        assert!(raw_v(&doris, &db, table).await.contains_key("K_LONG"));

        // CDC keeps working on the swapped-in table.
        oracle.insert(table, "K_AFTER", 999).unwrap();
        oracle.delete(table, "K_NEW").unwrap();
        clock.advance(Duration::from_secs(1));
        cdc.step_once(false).await.unwrap();
        assert_eq!(
            raw_v(&doris, &db, table).await,
            source(&oracle, table),
            "after post-swap CDC"
        );
    })
    .await;
}
