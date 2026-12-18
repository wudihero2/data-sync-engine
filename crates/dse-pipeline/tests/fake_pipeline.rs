//! Runners on FakeOracle + FakeDoris: CdcStream, DataInit (CDC target) under a concurrent
//! workload, SwitchSource, Replay (Doris log and Oracle CDC) and the purge guard.

use async_trait::async_trait;
use dse_core::meta_columns::MetaColumnNames;
use dse_core::traits::SecretProvider;
use dse_core::{Error, Result};
use dse_engine::testkit::lot_schema;
use dse_engine::{CdcStepOutcome, FakeDoris, FakeOracle, MemoryNotifier, Row, RowKey};
use dse_jobs::{
    CdcStreamParams, DataInitParams, ReconcileParams, ReplayParams, SwitchSourceParams,
};
use dse_pipeline::hooks::StaticPurgeBounds;
use dse_pipeline::runners::{run_data_init, run_reconcile, run_replay, run_switch_source};
use dse_pipeline::{
    CdcHandle, Hooks, PipelineContext, PipelineSettings, ReconcileSides, SinkAdmin, Sinks, Stores,
    SyncMode, TableEntry, WallClock,
};
use dse_reconcile::KeySide;
use dse_sink_doris::apply::TableBinding;
use dse_sink_doris::ddl::TableDdl;
use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;
use std::time::Duration;

const T: &str = "lot_hist";

struct NoSecrets;
#[async_trait]
impl SecretProvider for NoSecrets {
    async fn resolve(&self, _: &str) -> Result<String> {
        Err(Error::NotFound)
    }
}

struct FakeAdmin;
#[async_trait]
impl SinkAdmin for FakeAdmin {
    fn bind(&self, _: &TableDdl) -> Result<()> {
        Ok(())
    }
    async fn rename_meta_columns(
        &self,
        _: &TableDdl,
        _: &MetaColumnNames,
    ) -> Result<(TableDdl, String)> {
        Err(Error::InvalidInput("FakeDoris cannot rename".into()))
    }
}

struct NoSides;
#[async_trait]
impl ReconcileSides for NoSides {
    async fn sides(&self, _: &TableEntry, _: u32) -> Result<(Box<dyn KeySide>, Box<dyn KeySide>)> {
        panic!("reconcile must be refused before reading anything")
    }
}

struct H {
    ctx: PipelineContext,
    oracle: Arc<FakeOracle>,
    doris: Arc<FakeDoris>,
    purge: Arc<StaticPurgeBounds>,
}

fn harness() -> H {
    let clock: Arc<WallClock> = Arc::new(WallClock);
    let oracle = FakeOracle::new("MFGA", clock.clone());
    oracle.create_table(lot_schema(T));
    let doris = FakeDoris::new();
    let sinks = Sinks {
        log: doris.clone(),
        applier: doris.clone(),
        writer: doris.clone(),
        swap: doris.clone(),
        admin: Arc::new(FakeAdmin),
    };
    let settings = PipelineSettings {
        poll_interval: Duration::from_millis(5),
        max_wait: Duration::ZERO,
        checkpoint_interval: Duration::ZERO,
        drain_timeout: Duration::from_secs(5),
        target_splits: 3,
        ..PipelineSettings::default()
    };
    let purge = Arc::new(StaticPurgeBounds::default());
    let ctx = PipelineContext::new(
        "w1",
        Stores::local(clock.clone()),
        Arc::new(MemoryNotifier::new()),
        clock,
        Arc::new(NoSecrets),
        sinks,
        settings,
    )
    .with_hooks(Hooks {
        purge: purge.clone(),
        ..Hooks::default()
    })
    .with_reconcile(Arc::new(NoSides));
    ctx.add_source(oracle.clone()).unwrap();
    ctx.put_table(TableEntry {
        ddl: TableDdl::new(TableBinding::new(lot_schema(T), "log", "raw"), "raw_v"),
        source: "MFGA".into(),
        mode: SyncMode::Cdc,
        cdc_tables: HashMap::new(),
        meta_version: None,
        epoch_start_serial: None,
    })
    .unwrap();
    H {
        ctx,
        oracle,
        doris,
        purge,
    }
}

impl H {
    fn raw_v(&self) -> BTreeMap<RowKey, Row> {
        self.doris
            .raw_v(T)
            .into_iter()
            .map(|(k, r)| (k, r.row))
            .collect()
    }

    async fn drain(&self, h: &CdcHandle) {
        for _ in 0..200 {
            if h.step().await.unwrap() == CdcStepOutcome::Idle {
                return;
            }
        }
        panic!("stream did not go idle");
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn cdc_stream_then_data_init_under_writes() {
    let h = harness();
    for i in 0..30 {
        h.oracle.insert(T, format!("K{i:02}"), i).unwrap();
    }
    let s = CdcHandle::start(&h.ctx, T, CdcStreamParams::default(), 1)
        .await
        .unwrap();
    assert!(
        CdcHandle::start(&h.ctx, T, CdcStreamParams::default(), 1)
            .await
            .is_err(),
        "one stream per table"
    );
    h.drain(&s).await;
    assert_eq!(h.raw_v(), h.oracle.rows(T));

    // A long transaction stays open across the DataInit snapshot.
    let long = h.oracle.begin_tx(T);
    h.oracle.tx_insert(long, "K_LONG", 999).unwrap();
    let ctx = h.ctx.clone();
    let di =
        tokio::spawn(async move { run_data_init(&ctx, T, &DataInitParams::default(), 7).await });
    let mut i = 0;
    while !di.is_finished() {
        i += 1;
        match i % 3 {
            0 => {
                let k = format!("K{:02}", i % 30);
                h.oracle.update(T, &k, &k, 1000 + i).unwrap();
            }
            1 => {
                h.oracle.insert(T, format!("N{i:03}"), i).unwrap();
            }
            _ => {
                let _ = h.oracle.delete(T, &format!("N{:03}", i - 1));
            }
        }
        if i == 10 {
            h.oracle.commit_tx(long).unwrap();
        }
        s.step().await.unwrap();
        tokio::time::sleep(Duration::from_millis(2)).await;
        assert!(i < 5000, "DataInit did not finish");
    }
    let out = di.await.unwrap().unwrap();
    assert_eq!(out.target, "cdc");
    if i < 10 {
        h.oracle.commit_tx(long).unwrap();
    }
    h.drain(&s).await;
    assert_eq!(h.raw_v(), h.oracle.rows(T));
    s.shutdown(&h.ctx).await.unwrap();
    assert!(h.ctx.stream(T).is_none());
}

#[tokio::test(flavor = "multi_thread")]
async fn switch_source_with_rewind() {
    let h = harness();
    for i in 0..10 {
        h.oracle.insert(T, format!("K{i}"), i).unwrap();
    }
    let mfgb = h.oracle.spawn_standby("MFGB", 500_000);
    h.ctx.add_source(mfgb.clone()).unwrap();
    let s = CdcHandle::start(&h.ctx, T, CdcStreamParams::default(), 1)
        .await
        .unwrap();
    h.drain(&s).await;
    for i in 0..5 {
        h.oracle
            .update(T, &format!("K{i}"), format!("K{i}"), 100 + i)
            .unwrap();
    }
    h.oracle.delete(T, "K9").unwrap();
    let out = run_switch_source(
        &h.ctx,
        T,
        &SwitchSourceParams {
            target_source: Some("MFGB".into()),
            rewind_minutes: Some(30),
            ..Default::default()
        },
        2,
    )
    .await
    .unwrap();
    assert_eq!((out.old_epoch, out.new_epoch), (0, 1));
    assert_eq!(h.ctx.table(T).unwrap().source, "MFGB");
    h.oracle.insert(T, "AFTER", 1).unwrap();
    h.drain(&s).await;
    assert_eq!(h.raw_v(), mfgb.rows(T));
    assert_eq!(mfgb.rows(T), h.oracle.rows(T));
    // Same target again is refused.
    assert!(
        run_switch_source(
            &h.ctx,
            T,
            &SwitchSourceParams {
                target_source: Some("MFGB".into()),
                ..Default::default()
            },
            3
        )
        .await
        .is_err()
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn replay_modes_and_purge_guard() {
    let h = harness();
    for i in 0..20 {
        h.oracle.insert(T, format!("K{i:02}"), i).unwrap();
    }
    let s = CdcHandle::start(&h.ctx, T, CdcStreamParams::default(), 1)
        .await
        .unwrap();
    h.drain(&s).await;
    h.oracle.update(T, "K01", "K01", 111).unwrap();
    h.drain(&s).await;

    // Doris log replay of everything is idempotent.
    let r = run_replay(
        &h.ctx,
        T,
        &ReplayParams {
            from_batch: Some(1),
            ..Default::default()
        },
        5,
    )
    .await
    .unwrap();
    assert!(r.rows > 0);
    assert_eq!(h.raw_v(), h.oracle.rows(T));

    // Oracle CDC replay rewinds the running stream; re-reading changes nothing visible.
    let before_log = h.doris.log_len(T);
    let r = run_replay(
        &h.ctx,
        T,
        &ReplayParams {
            from_serial: Some(3),
            ..Default::default()
        },
        6,
    )
    .await
    .unwrap();
    assert_eq!(r.from, Some(3));
    h.drain(&s).await;
    assert!(h.doris.log_len(T) > before_log, "serials 3.. were re-read");
    assert_eq!(h.raw_v(), h.oracle.rows(T));

    // Purged bounds refuse earlier starts.
    h.purge.set(
        T,
        dse_pipeline::PurgedBounds {
            log_batch_id: Some(u64::MAX),
            cdc_serial: Some(10),
            ..Default::default()
        },
    );
    for p in [
        ReplayParams {
            from_batch: Some(1),
            ..Default::default()
        },
        ReplayParams {
            from_serial: Some(9),
            ..Default::default()
        },
    ] {
        let e = run_replay(&h.ctx, T, &p, 8).await.unwrap_err();
        assert!(e.to_string().contains("purged bound"), "{e}");
    }
    let e = run_reconcile(
        &h.ctx,
        T,
        &ReconcileParams {
            window_minutes: Some(600),
            ..Default::default()
        },
        9,
    )
    .await
    .unwrap_err();
    assert!(e.to_string().contains("purged bound"), "{e}");
    // From the bound on is allowed.
    run_replay(
        &h.ctx,
        T,
        &ReplayParams {
            from_serial: Some(10),
            ..Default::default()
        },
        10,
    )
    .await
    .unwrap();
    h.drain(&s).await;
    assert_eq!(h.raw_v(), h.oracle.rows(T));
}
