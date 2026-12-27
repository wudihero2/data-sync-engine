//! Runners on FakeOracle + FakeDoris: CdcStream, DataInit (CDC target) under a concurrent
//! workload, SwitchSource, Replay (Doris log and Oracle CDC) and the purge guard.

mod support;

use dse_core::Result;
use dse_engine::testkit::lot_schema;
use dse_engine::{FakeDoris, FakeOracle, RawTarget, Row, RowKey, SwapTarget};
use dse_jobs::{
    CdcStreamParams, DataInitParams, FullParams, ReconcileParams, ReplayParams, SwitchSourceParams,
};
use dse_pipeline::hooks::StaticPurgeBounds;
use dse_pipeline::runners::{
    run_batch_incr, run_data_init, run_full, run_reconcile, run_replay, run_switch_source,
};
use dse_pipeline::{CdcHandle, Hooks, PipelineContext, ReconcileSides, TableEntry, WallClock};
use dse_reconcile::KeySide;
use std::collections::BTreeMap;
use std::future::Future;
use std::sync::Arc;
use std::time::Duration;
use support::{Cluster, CoordStores, T};

struct NoSides;
#[async_trait::async_trait]
impl ReconcileSides for NoSides {
    async fn sides(&self, _: &TableEntry, _: u32) -> Result<(Box<dyn KeySide>, Box<dyn KeySide>)> {
        Err(dse_core::Error::InvalidInput(
            "reconcile sides reached".into(),
        ))
    }
}

struct H {
    ctx: PipelineContext,
    oracle: Arc<FakeOracle>,
    doris: Arc<FakeDoris>,
    purge: Arc<StaticPurgeBounds>,
    _cluster: Cluster,
}

fn harness() -> H {
    let clock: Arc<WallClock> = Arc::new(WallClock);
    let oracle = FakeOracle::new("MFGA", clock.clone());
    oracle.create_table(lot_schema(T));
    let cluster = Cluster::new(
        clock.clone(),
        CoordStores::local(clock),
        vec![oracle.clone()],
    );
    let purge = Arc::new(StaticPurgeBounds::default());
    let ctx = cluster
        .worker("w1")
        .with_hooks(Hooks {
            purge: purge.clone(),
            names: cluster.names.clone(),
        })
        .with_reconcile(Arc::new(NoSides));
    H {
        ctx,
        oracle,
        doris: cluster.doris.clone(),
        purge,
        _cluster: cluster,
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
        support::drain(h).await;
    }
}

#[tokio::test]
async fn another_worker_cannot_replace_an_active_rebuilds_shadow() {
    let h = harness();
    let lease = dse_pipeline::stream::acquire_table_maintenance(
        h.ctx.leases.clone(),
        T,
        "rebuilding-worker",
        h.ctx.settings.lease_ttl,
    )
    .await
    .unwrap();
    h.doris.prepare_shadow(T).await.unwrap();
    assert!(matches!(
        run_data_init(&h.ctx, T, &DataInitParams::default(), 7).await,
        Err(dse_core::Error::Busy)
    ));
    assert!(matches!(
        run_full(&h.ctx, T, &FullParams::default(), 8).await,
        Err(dse_core::Error::Busy)
    ));
    assert_eq!(h.doris.count_rows(T, RawTarget::Shadow).await.unwrap(), 0);
    lease.release().await.unwrap();
    h.oracle.insert(T, "new_live", 1).unwrap();
    let out = run_full(&h.ctx, T, &FullParams::default(), 8)
        .await
        .unwrap();
    assert_eq!(out.live_rows, 1);
}

/// Run `f` (a runner) while the stream owner keeps stepping.
async fn stepping<R: Send + 'static>(
    h: &CdcHandle,
    f: impl Future<Output = R> + Send + 'static,
) -> R {
    let task = tokio::spawn(f);
    while !task.is_finished() {
        h.step().await.unwrap();
        tokio::time::sleep(Duration::from_millis(1)).await;
    }
    task.await.unwrap()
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
    let retained = h.doris.count_rows(T, RawTarget::Shadow).await.unwrap();
    // A pre-upgrade worker died after the swap, before clearing this directive.
    h.ctx
        .control
        .update(T, |c| {
            c.dual_apply = Some(dse_pipeline::control::DualApplyDirective {
                epoch: 0,
                min_serial_exclusive: 0,
                job_id: 7,
            });
            Ok(())
        })
        .await
        .unwrap();
    s.shutdown(&h.ctx).await.unwrap();
    let replacement = h._cluster.worker("replacement");
    let s = CdcHandle::start(&replacement, T, CdcStreamParams::default(), 8)
        .await
        .unwrap();
    h.oracle.insert(T, "post_swap", 100).unwrap();
    h.drain(&s).await;
    assert_eq!(h.raw_v(), h.oracle.rows(T));
    assert_eq!(
        h.doris.count_rows(T, RawTarget::Shadow).await.unwrap(),
        retained
    );
    s.shutdown(&replacement).await.unwrap();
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
    let ctx = h.ctx.clone();
    let out = stepping(&s, async move {
        run_switch_source(
            &ctx,
            T,
            &SwitchSourceParams {
                target_source: Some("MFGB".into()),
                rewind_minutes: Some(90),
                ..Default::default()
            },
            2,
        )
        .await
    })
    .await
    .unwrap();
    assert_eq!((out.old_epoch, out.new_epoch), (0, 1));
    assert_eq!(h.ctx.table(T).unwrap().source, "MFGB");
    // WorkQueue redelivers the same job after the stream saved the switch checkpoint
    // and before the control operation recorded its result.
    h.ctx
        .control
        .update(T, |c| {
            let op = c.op_mut("switch-job-2").unwrap();
            op.state = dse_pipeline::control::OpState::Running;
            op.claimed_ms = Some(0);
            op.result = None;
            Ok(())
        })
        .await
        .unwrap();
    let ctx = h.ctx.clone();
    let retried = stepping(&s, async move {
        run_switch_source(
            &ctx,
            T,
            &SwitchSourceParams {
                target_source: Some("MFGB".into()),
                rewind_minutes: Some(90),
                ..Default::default()
            },
            2,
        )
        .await
    })
    .await
    .unwrap();
    assert_eq!((retried.old_epoch, retried.new_epoch), (0, 1));
    assert_eq!(h.ctx.checkpoint(T).await.unwrap().epoch, 1);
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
    let ctx = h.ctx.clone();
    let r = stepping(&s, async move {
        run_replay(
            &ctx,
            T,
            &ReplayParams {
                from_serial: Some(3),
                ..Default::default()
            },
            6,
        )
        .await
    })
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
    // A request that was valid at submission is checked again by the owner.
    for (epoch, message) in [(Some(1), "source epoch changed"), (Some(0), "purged bound")] {
        let ctx = h.ctx.clone();
        let err = stepping(&s, async move {
            dse_pipeline::ops::run_op(
                &ctx,
                T,
                dse_pipeline::control::OpRequest::Rewind {
                    start: 9,
                    epoch,
                    from_time: None,
                },
            )
            .await
        })
        .await
        .unwrap_err();
        assert!(err.to_string().contains(message), "{err}");
    }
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
    // The default daily schedule clamps to the bound instead of failing every day: it gets
    // past the refusal and only stops at the (absent) sides.
    let e = run_reconcile(
        &h.ctx,
        T,
        &ReconcileParams {
            window_minutes: Some(600),
            clamp_to_retention: true,
            ..Default::default()
        },
        9,
    )
    .await
    .unwrap_err();
    assert!(e.to_string().contains("sides reached"), "{e}");
    // From the bound on is allowed.
    let ctx = h.ctx.clone();
    stepping(&s, async move {
        run_replay(
            &ctx,
            T,
            &ReplayParams {
                from_serial: Some(10),
                ..Default::default()
            },
            10,
        )
        .await
    })
    .await
    .unwrap();
    h.drain(&s).await;
    assert_eq!(h.raw_v(), h.oracle.rows(T));
}

/// GA-O8 / GC-05: an `oracle_cdc` Replay with an end re-reads only `from..=to_serial` into new
/// log batches (bounded reads, stream checkpoint untouched); `log_only` writes the log without
/// applying; an end past the stream's high watermark is refused.
#[tokio::test(flavor = "multi_thread")]
async fn oracle_cdc_replay_with_an_end_and_a_log_only_target() {
    let h = harness();
    for i in 0..20 {
        h.oracle.insert(T, format!("K{i:02}"), i).unwrap();
    }
    let s = CdcHandle::start(&h.ctx, T, CdcStreamParams::default(), 1)
        .await
        .unwrap();
    h.drain(&s).await;
    let checkpoint = format!("{:?}", h.ctx.state.load(T).await.unwrap());
    let max_serial = h
        .doris
        .log_rows(T)
        .iter()
        .map(|e| e.serial_id)
        .max()
        .unwrap();
    let before = h.doris.log_len(T);
    let old_batches: std::collections::BTreeSet<u64> =
        h.doris.log_rows(T).iter().map(|e| e.batch_id).collect();

    // Review rv-main #2: the running stream applies every logged batch above its applied batch
    // id, so a log-only Replay is refused until the table is paused.
    let log_only = ReplayParams {
        from_serial: Some(3),
        to_serial: Some(7),
        log_only: true,
        extra: serde_json::json!({"chunk_serials": 2}),
        ..Default::default()
    };
    let key = dse_pipeline::control::sync_table_config_key(T);
    let cfg = h
        ._cluster
        .stores
        .config
        .put(&key, None, serde_json::json!({"name": T, "paused": false}))
        .await
        .unwrap();
    for _ in 0..2 {
        let e = run_replay(&h.ctx, T, &log_only, 20).await.unwrap_err();
        assert!(e.to_string().contains("needs the table paused"), "{e}");
    }
    assert_eq!(
        h.doris.log_len(T),
        before,
        "a refused Replay writes nothing"
    );
    h._cluster
        .stores
        .config
        .put(
            &key,
            Some(cfg.version),
            serde_json::json!({"name": T, "paused": true}),
        )
        .await
        .unwrap();

    // Log only: serials 3..=7 land in the log as new batches, nothing is applied.
    let r = run_replay(&h.ctx, T, &log_only, 21).await.unwrap();
    assert_eq!((r.from, r.to, r.rows), (Some(3), Some(7), 5));
    assert!(
        r.summary.contains("in 3 reads") && r.summary.contains("log only"),
        "{}",
        r.summary
    );
    let replayed: Vec<_> = h
        .doris
        .log_rows(T)
        .into_iter()
        .filter(|e| !old_batches.contains(&e.batch_id))
        .collect();
    assert_eq!(h.doris.log_len(T), before + 5);
    let mut serials: Vec<u64> = replayed.iter().map(|e| e.serial_id).collect();
    serials.sort_unstable();
    assert_eq!(serials, vec![3, 4, 5, 6, 7]);
    let new_batches: std::collections::BTreeSet<u64> =
        replayed.iter().map(|e| e.batch_id).collect();
    assert_eq!(new_batches.len(), 3, "one batch per non-empty chunk");
    assert!(
        new_batches
            .iter()
            .all(|b| old_batches.iter().all(|o| b > o)),
        "replay batches are above the stream's batches"
    );
    assert!(
        h.doris
            .raw_all(T)
            .values()
            .all(|row| row.batch_id.is_none_or(|b| !new_batches.contains(&b))),
        "log_only applies nothing"
    );
    assert_eq!(
        format!("{:?}", h.ctx.state.load(T).await.unwrap()),
        checkpoint
    );

    // Log and apply: the new batches are applied; raw still equals the source.
    let r = run_replay(
        &h.ctx,
        T,
        &ReplayParams {
            from_serial: Some(1),
            to_serial: Some(4),
            ..Default::default()
        },
        22,
    )
    .await
    .unwrap();
    assert_eq!(r.rows, 4);
    assert!(r.summary.contains("rows applied"), "{}", r.summary);
    assert_eq!(h.raw_v(), h.oracle.rows(T));
    assert_eq!(
        format!("{:?}", h.ctx.state.load(T).await.unwrap()),
        checkpoint
    );

    // Log only without an end stops at the stream's high watermark.
    let r = run_replay(
        &h.ctx,
        T,
        &ReplayParams {
            from_serial: Some(max_serial),
            log_only: true,
            ..Default::default()
        },
        23,
    )
    .await
    .unwrap();
    assert_eq!(r.to, Some(max_serial));
    for (from, to, msg) in [(1, max_serial + 1, "beyond the stream"), (5, 4, "empty")] {
        let e = run_replay(
            &h.ctx,
            T,
            &ReplayParams {
                from_serial: Some(from),
                to_serial: Some(to),
                ..Default::default()
            },
            24,
        )
        .await
        .unwrap_err();
        assert!(e.to_string().contains(msg), "{e}");
    }
    s.shutdown(&h.ctx).await.unwrap();
}

#[tokio::test]
async fn replay_compares_serial_purge_bounds_only_in_its_epoch() {
    let h = harness();
    for i in 0..20 {
        h.oracle.insert(T, format!("K{i}"), i).unwrap();
    }
    let stream = CdcHandle::start(&h.ctx, T, CdcStreamParams::default(), 1)
        .await
        .unwrap();
    h.drain(&stream).await;
    let record = |epoch| {
        dse_purge_doris::record_purge_bound_in_epoch(
            &**h.ctx.control.config(),
            T,
            dse_purge_doris::DorisPurgeLayer::Log,
            dse_purge_doris::LayerPurgeBound {
                purged_before_serial: Some(900),
                ..Default::default()
            },
            Some(epoch),
        )
    };
    record(1).await.unwrap();
    let params = ReplayParams {
        from_serial: Some(3),
        ..Default::default()
    };
    let ctx = h.ctx.clone();
    let request = params.clone();
    stepping(
        &stream,
        async move { run_replay(&ctx, T, &request, 6).await },
    )
    .await
    .unwrap();
    h.drain(&stream).await;
    assert_eq!(h.raw_v(), h.oracle.rows(T));
    record(0).await.unwrap();
    assert!(run_replay(&h.ctx, T, &params, 7).await.is_err());
    stream.shutdown(&h.ctx).await.unwrap();
}

#[tokio::test]
async fn deferred_flush_does_not_duplicate_buffered_rows() {
    let mut h = harness();
    h.ctx.settings.max_wait = Duration::from_secs(60);
    let stream = CdcHandle::start(
        &h.ctx,
        T,
        CdcStreamParams {
            batch_size: Some(2),
            ..Default::default()
        },
        1,
    )
    .await
    .unwrap();
    h.oracle.insert(T, "first", 1).unwrap();
    for _ in 0..3 {
        assert!(matches!(
            stream.step().await.unwrap(),
            dse_engine::CdcStepOutcome::Idle
        ));
    }
    h.oracle.insert(T, "second", 2).unwrap();
    stream.step().await.unwrap();
    assert_eq!(stream.stats().rows_logged, 2);
    assert_eq!(h.raw_v(), h.oracle.rows(T));
    stream.shutdown(&h.ctx).await.unwrap();
}

#[tokio::test]
async fn reconcile_persists_last_reconciled_serial_and_marks_max_keys_truncated_inconclusive() {
    use dse_reconcile::Key;
    use dse_reconcile::testing::MemSide;
    use std::sync::Mutex;

    struct ConfigurableSides {
        oracle: Mutex<Vec<Key>>,
        log: Mutex<Vec<Key>>,
    }

    #[async_trait::async_trait]
    impl ReconcileSides for ConfigurableSides {
        async fn sides(
            &self,
            _: &TableEntry,
            _: u32,
        ) -> Result<(Box<dyn KeySide>, Box<dyn KeySide>)> {
            Ok((
                Box::new(MemSide::new(self.oracle.lock().unwrap().clone())),
                Box::new(MemSide::new(self.log.lock().unwrap().clone())),
            ))
        }
    }

    let h = harness();
    for i in 1..=20 {
        h.oracle.insert(T, format!("K{i}"), i).unwrap();
    }
    let stream = CdcHandle::start(&h.ctx, T, CdcStreamParams::default(), 1)
        .await
        .unwrap();
    h.drain(&stream).await;
    stream.shutdown(&h.ctx).await.unwrap();

    let all_20: Vec<Key> = (1..=20).map(|s| Key { serial: s, op: 'I' }).collect();
    let sides = Arc::new(ConfigurableSides {
        oracle: Mutex::new(all_20.clone()),
        log: Mutex::new(all_20.clone()),
    });
    let ctx = h.ctx.clone().with_reconcile(sides.clone());

    // 1. First scheduled reconcile compares [1, 21), is clean, and persists last_reconciled_serial = 21.
    let first = run_reconcile(&ctx, T, &ReconcileParams::default(), 10)
        .await
        .unwrap();
    assert!(first.clean && !first.truncated, "{}", first.summary);
    assert_eq!(first.compared, (1, 21));

    // 2. Second scheduled reconcile with no new serials starts at 21 (empty range, does not re-scan [1, 21)).
    let second = run_reconcile(&ctx, T, &ReconcileParams::default(), 11)
        .await
        .unwrap();
    assert!(second.clean && !second.truncated, "{}", second.summary);
    assert_eq!(second.compared, (21, 21));

    // 3. New serials 21..=40 arrive, but log is missing all of 21..=40.
    for i in 21..=40 {
        h.oracle.insert(T, format!("K{i}"), i).unwrap();
    }
    let stream2 = CdcHandle::start(&h.ctx, T, CdcStreamParams::default(), 2)
        .await
        .unwrap();
    h.drain(&stream2).await;
    stream2.shutdown(&h.ctx).await.unwrap();

    sides
        .oracle
        .lock()
        .unwrap()
        .extend((21..=40).map(|s| Key { serial: s, op: 'I' }));
    // With max_keys = Some(5), reconcile starts at 21 (not 1), truncates at 5 keys,
    // and MUST report truncated/inconclusive, never clean.
    let trunc = run_reconcile(
        &ctx,
        T,
        &ReconcileParams {
            window_minutes: None,
            max_keys: Some(5),
            ..Default::default()
        },
        12,
    )
    .await
    .unwrap();
    assert_eq!(trunc.compared, (21, 41));
    assert_eq!(trunc.reread_serials.len(), 5);
    assert!(trunc.truncated, "{}", trunc.summary);
    assert!(!trunc.clean, "truncated reconcile must never be clean");
    assert!(
        trunc.summary.contains("truncated/inconclusive"),
        "{}",
        trunc.summary
    );

    // 4. Watermark did not advance past the missing range: next scheduled run still starts at 21.
    sides
        .log
        .lock()
        .unwrap()
        .extend((21..=40).map(|s| Key { serial: s, op: 'I' }));
    let healed = run_reconcile(&ctx, T, &ReconcileParams::default(), 13)
        .await
        .unwrap();
    assert_eq!(healed.compared, (21, 41));
    assert!(healed.clean && !healed.truncated, "{}", healed.summary);
}

#[test]
fn cdc_config_max_wait_resolution_order() {
    let mut h = harness();
    h.ctx.settings = dse_pipeline::PipelineSettings::default();
    let schema = h.ctx.table(T).unwrap().schema();

    // 1. Neither per-table nor global env override -> default 2000 ms
    let cfg = dse_pipeline::stream::cdc_config(
        &h.ctx,
        Arc::clone(&schema),
        &CdcStreamParams::default(),
        1,
    );
    assert_eq!(cfg.trigger.max_wait, Duration::from_millis(2_000));

    // 2. Global env override (5000 ms) beats default
    h.ctx.settings.max_wait = Duration::from_millis(5_000);
    let cfg_env = dse_pipeline::stream::cdc_config(
        &h.ctx,
        Arc::clone(&schema),
        &CdcStreamParams::default(),
        2,
    );
    assert_eq!(cfg_env.trigger.max_wait, Duration::from_millis(5_000));

    // 3. Per-table override (750 ms) beats global env override (5000 ms)
    let mut entry = h.ctx.table(T).unwrap();
    entry.max_wait_ms = Some(750);
    h.ctx.put_table(entry).unwrap();
    let cfg_tbl = dse_pipeline::stream::cdc_config(
        &h.ctx,
        Arc::clone(&schema),
        &CdcStreamParams::default(),
        3,
    );
    assert_eq!(cfg_tbl.trigger.max_wait, Duration::from_millis(750));
}

/// Review rv-main #7: while an approved identity change waits for re-initialization, Replay
/// and Reconcile (manual or scheduled) are refused like BatchIncr and Full: the configured
/// queue table may already be the new one while the checkpoint describes the old epoch.
#[tokio::test(flavor = "multi_thread")]
async fn replay_and_reconcile_are_refused_while_reinit_is_required() {
    use dse_core::identity::{ReinitRequired, ReinitState};
    let h = harness();
    let key = dse_pipeline::control::sync_table_config_key(T);
    h._cluster
        .stores
        .config
        .put(&key, None, serde_json::json!({"name": T, "paused": true}))
        .await
        .unwrap();
    for i in 0..5 {
        h.oracle.insert(T, format!("K{i}"), i).unwrap();
    }
    let marker = ReinitRequired {
        state: ReinitState::Required,
        fields: vec!["cdc_table".into()],
        source: "MFGA".into(),
        approval_id: Some(7),
        requested_at: None,
        reset_by_job: None,
        reset_epoch: None,
    };
    h.ctx
        .control
        .update_reinit(T, move |_| Ok(Some(marker.clone())))
        .await
        .unwrap();
    for params in [
        ReplayParams {
            from_batch: Some(1),
            ..Default::default()
        },
        ReplayParams {
            from_serial: Some(1),
            to_serial: Some(3),
            log_only: true,
            ..Default::default()
        },
        ReplayParams {
            from_serial: Some(1),
            ..Default::default()
        },
    ] {
        let e = run_replay(&h.ctx, T, &params, 31).await.unwrap_err();
        assert!(e.to_string().contains("Replay refused"), "{e}");
    }
    // NoSides panics if the reconcile reads anything.
    let e = run_reconcile(&h.ctx, T, &ReconcileParams::default(), 32)
        .await
        .unwrap_err();
    assert!(e.to_string().contains("Reconcile refused"), "{e}");
    assert_eq!(h.doris.log_len(T), 0);
}

/// GC-02: an approved `cdc_table` change points the table at a new queue table whose
/// `SERIAL_ID` restarts at 1. The stream must never continue from the old high watermark
/// (it would skip every new row with a serial at or below it): it stays paused until a
/// DataInit starts a new epoch at serial 0, and then reads those rows.
#[tokio::test(flavor = "multi_thread")]
async fn cdc_table_change_never_resumes_from_the_old_high_watermark() {
    use dse_core::identity::{ReinitRequired, ReinitState};
    use dse_pipeline::stream::load_checkpoint;

    let h = harness();
    let key = dse_pipeline::control::sync_table_config_key(T);
    h._cluster
        .stores
        .config
        .put(&key, None, serde_json::json!({"name": T, "paused": false}))
        .await
        .unwrap();
    for i in 0..40 {
        h.oracle.insert(T, format!("K{i:02}"), i).unwrap();
    }
    let s = CdcHandle::start(&h.ctx, T, CdcStreamParams::default(), 1)
        .await
        .unwrap();
    h.drain(&s).await;
    let old = load_checkpoint(&h.ctx, T, "MFGA").await.unwrap();
    assert!(old.hw >= 40, "old hw {}", old.hw);

    // The approval stores the marker; the worker registers the new queue table (same source
    // name, serials from 1, all below the old hw).
    let marker = ReinitRequired {
        state: ReinitState::Required,
        fields: vec!["cdc_table".into()],
        source: "MFGA".into(),
        approval_id: Some(42),
        requested_at: None,
        reset_by_job: None,
        reset_epoch: None,
    };
    let m = marker.clone();
    h.ctx
        .control
        .update_reinit(T, move |_| Ok(Some(m.clone())))
        .await
        .unwrap();
    let new_queue = FakeOracle::new("MFGA", Arc::new(WallClock));
    new_queue.create_table(lot_schema(T));
    let serials: Vec<u64> = (0..10)
        .map(|i| new_queue.insert(T, format!("N{i:02}"), 100 + i).unwrap())
        .collect();
    assert!(serials.iter().all(|s| *s <= old.hw), "{serials:?}");
    h.ctx.add_source(new_queue.clone()).unwrap();
    // The running job is restarted on the new queue (as a reload would): still blocked.
    s.shutdown(&h.ctx).await.unwrap();
    let s = CdcHandle::start(&h.ctx, T, CdcStreamParams::default(), 2)
        .await
        .unwrap();
    for _ in 0..20 {
        s.step().await.unwrap();
    }
    assert!(h.ctx.pause.is_paused(T), "blocked stream must be paused");
    let blocked = load_checkpoint(&h.ctx, T, "MFGA").await.unwrap();
    assert_eq!((blocked.epoch, blocked.hw), (old.epoch, old.hw));
    assert!(
        !h.raw_v().keys().any(|k| format!("{k:?}").contains("N0")),
        "nothing of the new queue may be read from the old position"
    );

    // Neither SwitchSource (not a source-only change) nor Full may run meanwhile.
    let e = run_switch_source(
        &h.ctx,
        T,
        &SwitchSourceParams {
            target_source: Some("MFGA".into()),
            ..Default::default()
        },
        5,
    )
    .await
    .unwrap_err();
    assert!(e.to_string().contains("DSE-016"), "{e}");
    let e = run_full(&h.ctx, T, &FullParams::default(), 6)
        .await
        .unwrap_err();
    assert!(e.to_string().contains("DSE-016"), "{e}");

    let ctx = h.ctx.clone();
    let out = stepping(&s, async move {
        run_data_init(&ctx, T, &DataInitParams::default(), 7).await
    })
    .await
    .unwrap();
    assert_eq!(out.target, "cdc");
    h.drain(&s).await;
    assert!(!h.ctx.pause.is_paused(T));
    assert_eq!(h.ctx.control.load_reinit(T).await.unwrap(), None);
    let after = load_checkpoint(&h.ctx, T, "MFGA").await.unwrap();
    assert_eq!(after.epoch, old.epoch + 1, "DataInit starts a new epoch");
    // The stream read the new queue from its start: serials 1..=10 are behind it.
    assert!(after.hw >= 10 && after.hw < old.hw, "new hw {}", after.hw);
    assert!(after.holes.is_empty());
    assert_eq!(h.raw_v(), new_queue.rows(T));
    // Later rows of the new queue keep flowing.
    new_queue.insert(T, "N_LATE", 1).unwrap();
    h.drain(&s).await;
    assert_eq!(h.raw_v(), new_queue.rows(T));
    s.shutdown(&h.ctx).await.unwrap();
}

/// GC-02: a source-only identity change is resolved by a SwitchSource to the new source
/// (new epoch with a rewind), which clears the marker; a SwitchSource elsewhere is refused.
#[tokio::test(flavor = "multi_thread")]
async fn source_only_identity_change_is_resolved_by_switch_source() {
    use dse_core::identity::{ReinitRequired, ReinitState};

    let h = harness();
    let key = dse_pipeline::control::sync_table_config_key(T);
    h._cluster
        .stores
        .config
        .put(&key, None, serde_json::json!({"name": T, "paused": false}))
        .await
        .unwrap();
    for i in 0..10 {
        h.oracle.insert(T, format!("K{i}"), i).unwrap();
    }
    let mfgb = h.oracle.spawn_standby("MFGB", 500_000);
    h.ctx.add_source(mfgb.clone()).unwrap();
    let s = CdcHandle::start(&h.ctx, T, CdcStreamParams::default(), 1)
        .await
        .unwrap();
    h.drain(&s).await;
    let marker = ReinitRequired {
        state: ReinitState::Required,
        fields: vec!["source".into()],
        source: "MFGB".into(),
        approval_id: Some(1),
        requested_at: None,
        reset_by_job: None,
        reset_epoch: None,
    };
    h.ctx
        .control
        .update_reinit(T, move |_| Ok(Some(marker.clone())))
        .await
        .unwrap();
    h.oracle.update(T, "K1", "K1", 101).unwrap();
    for _ in 0..5 {
        s.step().await.unwrap();
    }
    assert!(h.ctx.pause.is_paused(T));
    let e = run_switch_source(
        &h.ctx,
        T,
        &SwitchSourceParams {
            target_source: Some("MFGC".into()),
            ..Default::default()
        },
        5,
    )
    .await
    .unwrap_err();
    assert!(e.to_string().contains("DSE-016"), "{e}");
    let ctx = h.ctx.clone();
    let out = stepping(&s, async move {
        run_switch_source(
            &ctx,
            T,
            &SwitchSourceParams {
                target_source: Some("MFGB".into()),
                rewind_minutes: Some(90),
                ..Default::default()
            },
            6,
        )
        .await
    })
    .await
    .unwrap();
    assert_eq!((out.old_epoch, out.new_epoch), (0, 1));
    assert_eq!(h.ctx.control.load_reinit(T).await.unwrap(), None);
    h.drain(&s).await;
    assert!(!h.ctx.pause.is_paused(T));
    assert_eq!(h.raw_v(), mfgb.rows(T));
    s.shutdown(&h.ctx).await.unwrap();
}

fn tuned(h: &H, f: impl FnOnce(&mut dse_core::TableTuning)) -> TableEntry {
    let mut entry = h.ctx.table(T).unwrap();
    f(&mut entry.tuning);
    h.ctx.put_table(entry.clone()).unwrap();
    entry
}

#[test]
fn table_tuning_reaches_the_cdc_engine_config() {
    let mut h = harness();
    h.ctx.settings = dse_pipeline::PipelineSettings::default();
    let schema = h.ctx.table(T).unwrap().schema();
    let params = CdcStreamParams::default();
    let cfg = |h: &H| dse_pipeline::stream::cdc_config(&h.ctx, Arc::clone(&schema), &params, 1);

    // No tuning: worker defaults.
    let base = cfg(&h);
    assert_eq!(base.trigger.max_rows, h.ctx.settings.batch_rows);
    assert_eq!(base.trigger.max_bytes, 64 * 1024 * 1024);
    assert_eq!(base.hole_suspect_after, Duration::from_secs(3600));

    tuned(&h, |t| {
        t.max_rows = Some(321);
        t.max_bytes = Some(5 * 1024 * 1024);
    });
    let mut entry = h.ctx.table(T).unwrap();
    entry.hole_suspect_after = Some(Duration::from_secs(7200));
    h.ctx.put_table(entry).unwrap();
    let c = cfg(&h);
    assert_eq!(c.trigger.max_rows, 321);
    assert_eq!(c.aimd_initial, 321);
    assert_eq!(c.trigger.max_bytes, 5 * 1024 * 1024);
    assert_eq!(c.hole_suspect_after, Duration::from_secs(7200));
    // The table's setting beats the job parameter.
    let with_param = CdcStreamParams {
        batch_size: Some(50),
        ..Default::default()
    };
    let c = dse_pipeline::stream::cdc_config(&h.ctx, Arc::clone(&schema), &with_param, 1);
    assert_eq!(c.trigger.max_rows, 321);
}

#[test]
fn table_tuning_resolves_rewind_overlap_and_safety_over_worker_settings() {
    let mut h = harness();
    h.ctx.settings = dse_pipeline::PipelineSettings::default();
    let s = h.ctx.settings.clone();
    let e = h.ctx.table(T).unwrap();
    assert_eq!(e.rewind_window(&s), Duration::from_secs(30 * 60));
    assert_eq!(e.incr_overlap(&s), Duration::from_secs(300));
    assert_eq!(e.incr_safety_buffer(&s), Duration::from_secs(5));
    let e = tuned(&h, |t| {
        t.rewind_window_secs = Some(7200);
        t.incr_overlap_secs = Some(900);
        t.incr_safety_secs = Some(0);
    });
    assert_eq!(e.rewind_window(&s), Duration::from_secs(7200));
    assert_eq!(e.incr_overlap(&s), Duration::from_secs(900));
    assert_eq!(e.incr_safety_buffer(&s), Duration::ZERO);
}

#[test]
fn chunk_override_follows_the_table_tuning() {
    use dse_pipeline::source::ChunkOverride;
    let t = dse_core::TableTuning {
        chunk_method: Some(dse_core::ChunkMethodSetting::IndexFfs),
        chunk_column: Some("LOT_ID".into()),
        ..Default::default()
    };
    let o = ChunkOverride::from_tuning(&t);
    assert_eq!(o.method, Some(dse_source_oracle::ChunkMethod::IndexFfs));
    assert_eq!(o.column.as_deref(), Some("LOT_ID"));
    assert_eq!(
        ChunkOverride::from_tuning(&Default::default()),
        ChunkOverride::default()
    );
}

/// Follows the table's configuration like the worker's watch does.
struct TuningWatch(std::sync::Mutex<dse_core::TableTuning>);

#[async_trait::async_trait]
impl dse_pipeline::TableConfigWatch for TuningWatch {
    async fn cdc_capture(&self, _: &str) -> Result<Option<dse_core::CdcCaptureSpec>> {
        Ok(Some(Default::default()))
    }

    async fn config(&self, _: &str) -> Result<Option<dse_pipeline::WatchedConfig>> {
        Ok(Some(dse_pipeline::WatchedConfig {
            tuning: self.0.lock().unwrap().clone(),
            ..Default::default()
        }))
    }

    async fn reload(&self, _: &PipelineContext, _: &str) -> Result<()> {
        Ok(())
    }
}

/// A changed poll interval / idle ceiling takes effect without restarting the stream: the
/// running loop sleeps by the new values from its next step on.
#[tokio::test]
async fn changed_poll_interval_takes_effect_without_a_restart() {
    let h = harness();
    let watch = Arc::new(TuningWatch(std::sync::Mutex::new(dse_core::TableTuning {
        poll_interval_ms: Some(200),
        poll_max_ms: Some(200),
        ..Default::default()
    })));
    tuned(&h, |t| *t = watch.0.lock().unwrap().clone());
    let mut ctx = h.ctx.clone().with_config_watch(watch.clone() as _);
    ctx.settings.config_watch_interval = Duration::ZERO;
    let stream = CdcHandle::start(&ctx, T, CdcStreamParams::default(), 1)
        .await
        .unwrap();
    assert_eq!(
        stream.poll_settings(),
        (Duration::from_millis(200), Duration::from_millis(200))
    );
    let runner = {
        let (s, c) = (stream.clone(), ctx.clone());
        tokio::spawn(async move { s.run(&c).await })
    };
    tokio::time::sleep(Duration::from_millis(700)).await;
    assert!(
        stream.stats().steps >= 2,
        "a 200 ms poll steps several times in 700 ms: {}",
        stream.stats().steps
    );

    *watch.0.lock().unwrap() = dse_core::TableTuning {
        poll_interval_ms: Some(30_000),
        poll_max_ms: Some(60_000),
        ..Default::default()
    };
    for _ in 0..150 {
        if stream.poll_settings().0 == Duration::from_secs(30) {
            break;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    assert_eq!(
        stream.poll_settings(),
        (Duration::from_secs(30), Duration::from_secs(60))
    );
    assert_eq!(stream.config_restarts(), 0, "no restart for a poll change");
    let steps = stream.stats().steps;
    tokio::time::sleep(Duration::from_millis(700)).await;
    assert!(
        stream.stats().steps <= steps + 1,
        "the stream keeps polling at the old interval: {} -> {}",
        steps,
        stream.stats().steps
    );
    runner.abort();
    stream.shutdown(&ctx).await.unwrap();
}

/// A changed `checkpoint_interval_secs` takes effect live on the running `CdcHandle` and
/// `CdcStreamJob` without restarting the stream (`config_restarts() == 0`).
#[tokio::test]
async fn changed_checkpoint_interval_takes_effect_without_a_restart() {
    let h = harness();
    let watch = Arc::new(TuningWatch(std::sync::Mutex::new(dse_core::TableTuning {
        checkpoint_interval_secs: Some(3),
        ..Default::default()
    })));
    tuned(&h, |t| *t = watch.0.lock().unwrap().clone());
    let mut ctx = h.ctx.clone().with_config_watch(watch.clone() as _);
    ctx.settings.config_watch_interval = Duration::ZERO;
    let stream = CdcHandle::start(&ctx, T, CdcStreamParams::default(), 1)
        .await
        .unwrap();
    assert_eq!(stream.checkpoint_interval(), Duration::from_secs(3));
    assert_eq!(
        stream.lock().await.as_ref().unwrap().checkpoint_interval(),
        Duration::from_secs(3)
    );

    // Update checkpoint_interval_secs to 120 s; next step applies it live without restarting.
    *watch.0.lock().unwrap() = dse_core::TableTuning {
        checkpoint_interval_secs: Some(120),
        ..Default::default()
    };
    stream.step().await.unwrap();
    assert_eq!(stream.checkpoint_interval(), Duration::from_secs(120));
    assert_eq!(
        stream.lock().await.as_ref().unwrap().checkpoint_interval(),
        Duration::from_secs(120)
    );
    assert_eq!(
        stream.config_restarts(),
        0,
        "checkpoint_interval_secs hot-reload must not restart the stream"
    );

    // Clearing it falls back to worker default (`ctx.settings.checkpoint_interval`).
    *watch.0.lock().unwrap() = dse_core::TableTuning::default();
    stream.step().await.unwrap();
    assert_eq!(
        stream.checkpoint_interval(),
        ctx.settings.checkpoint_interval
    );
    assert_eq!(stream.config_restarts(), 0);
    stream.shutdown(&ctx).await.unwrap();
}

/// Fenced `AdjustCheckpoint` execution for serial CDC (`high_watermark`), time-capture CDC
/// (`time_coverage_ms` + `clear_paused`), and `batch_incr` (`incr_watermark`), plus mode-mismatch
/// rejection and preservation of `epoch` / `applied_batch_id`.
#[tokio::test]
async fn adjust_checkpoint_serial_time_batch_incr_and_mode_mismatch() {
    use dse_core::time_capture::{PauseReason, TimeCaptureState};
    use dse_core::traits::Checkpoint;
    use dse_engine::TableCheckpointState;
    use dse_engine::checkpoint::SavedHole;
    use dse_jobs::{AdjustCheckpointParams, JobAction, JobSpec};
    use dse_pipeline::{SyncMode, run_job};

    // 1. Serial CDC: trims holes above new hw, preserves epoch and applied_batch_id.
    let h = harness();
    let initial = TableCheckpointState {
        source_name: "MFGA".into(),
        epoch: 3,
        hw: 500,
        holes: vec![
            SavedHole {
                start: 100,
                end: 120,
                first_seen_ms: 1000,
            },
            SavedHole {
                start: 180,
                end: 250,
                first_seen_ms: 2000,
            },
            SavedHole {
                start: 300,
                end: 400,
                first_seen_ms: 3000,
            },
        ],
        last_batch_id: 90,
        applied_batch_id: 88,
        rewind_apply_barrier: Some(450),
        ..Default::default()
    };
    h.ctx
        .state
        .save_batch(&[Checkpoint {
            table: T.into(),
            token: 1,
            state: initial.to_json().unwrap(),
        }])
        .await
        .unwrap();

    // Mode-mismatch: time_coverage_ms and incr_watermark rejected on serial CDC table.
    let bad_time = JobSpec::new(
        T,
        JobAction::AdjustCheckpoint(AdjustCheckpointParams {
            time_coverage_ms: Some(1_700_000_000_000),
            ..Default::default()
        }),
    )
    .with_approval_id(10);
    assert!(run_job(&h.ctx, &bad_time, 100).await.is_err());

    let bad_incr = JobSpec::new(
        T,
        JobAction::AdjustCheckpoint(AdjustCheckpointParams {
            incr_watermark: Some("1000".into()),
            ..Default::default()
        }),
    )
    .with_approval_id(11);
    assert!(run_job(&h.ctx, &bad_incr, 101).await.is_err());

    // Valid serial adjustment: hw 500 -> 200.
    let ok_serial = JobSpec::new(
        T,
        JobAction::AdjustCheckpoint(AdjustCheckpointParams {
            high_watermark: Some(200),
            ..Default::default()
        }),
    )
    .with_approval_id(12);
    run_job(&h.ctx, &ok_serial, 102).await.unwrap();
    let cp = h.ctx.checkpoint(T).await.unwrap();
    assert_eq!(cp.hw, 200);
    assert_eq!(cp.epoch, 3, "epoch must be preserved");
    assert_eq!(cp.last_batch_id, 90, "last_batch_id must be preserved");
    assert_eq!(
        cp.applied_batch_id, 88,
        "applied_batch_id must be preserved"
    );
    assert_eq!(cp.rewind_apply_barrier, None);
    // Hole 100..=120 stays; 180..=250 clamped to 180..=200; 300..=400 dropped.
    assert_eq!(cp.holes.len(), 2);
    assert_eq!((cp.holes[0].start, cp.holes[0].end), (100, 120));
    assert_eq!((cp.holes[1].start, cp.holes[1].end), (180, 200));

    // 2. Time-capture CDC: sets coverage_ms & hw_ts_micros, clears ledger buckets >= cutoff, clears paused_reason.
    let h_time = harness();
    {
        let mut e = h_time.ctx.table(T).unwrap();
        e.cdc_capture = dse_core::CdcCaptureSpec::time();
        Arc::make_mut(&mut e.ddl.binding.schema).capture_mode = dse_core::CdcCaptureMode::Time;
        h_time.ctx.put_table(e).unwrap();
    }
    let b1 = 1_700_000_040_000_000i64; // 1700000040s (aligned to 60s? let's use exact multiples of 60_000_000)
    let bucket_min = 60_000_000i64;
    let t0 = 1_700_000_040_000_000i64 / bucket_min * bucket_min;
    let b_before = t0 - bucket_min;
    let b_at = t0;
    let b_after = t0 + bucket_min;
    let _ = b1;
    let mut tc = TimeCaptureState::new(b_after + 30_000_000);
    tc.ledger.insert(b_before, 10);
    tc.ledger.insert(b_at, 20);
    tc.ledger.insert(b_after, 30);
    tc.paused_reason = Some(PauseReason::ClockSteppedBack {
        hw_ts_micros: b_after,
        db_now_micros: b_before,
    });
    let time_cp = TableCheckpointState {
        source_name: "MFGA".into(),
        epoch: 2,
        last_batch_id: 50,
        applied_batch_id: 50,
        coverage_ms: Some((b_after + 30_000_000) / 1000),
        time_capture: Some(tc),
        ..Default::default()
    };
    h_time
        .ctx
        .state
        .save_batch(&[Checkpoint {
            table: T.into(),
            token: 1,
            state: time_cp.to_json().unwrap(),
        }])
        .await
        .unwrap();

    // Serial hw rejected on time-capture table.
    let bad_hw = JobSpec::new(
        T,
        JobAction::AdjustCheckpoint(AdjustCheckpointParams {
            high_watermark: Some(10),
            ..Default::default()
        }),
    )
    .with_approval_id(13);
    assert!(run_job(&h_time.ctx, &bad_hw, 103).await.is_err());

    let target_ms = (b_at + 15_000_000) / 1000;
    let ok_time = JobSpec::new(
        T,
        JobAction::AdjustCheckpoint(AdjustCheckpointParams {
            time_coverage_ms: Some(target_ms),
            clear_paused: true,
            ..Default::default()
        }),
    )
    .with_approval_id(14);
    run_job(&h_time.ctx, &ok_time, 104).await.unwrap();
    let cp_t = h_time.ctx.checkpoint(T).await.unwrap();
    assert_eq!(cp_t.epoch, 2);
    assert_eq!(cp_t.applied_batch_id, 50);
    assert_eq!(cp_t.coverage_ms, Some(target_ms));
    let tc_after = cp_t.time_capture.unwrap();
    assert_eq!(tc_after.hw_ts_micros, target_ms * 1000);
    assert_eq!(tc_after.paused_reason, None);
    assert!(tc_after.ledger.contains_key(&b_before));
    assert!(!tc_after.ledger.contains_key(&b_at));
    assert!(!tc_after.ledger.contains_key(&b_after));

    // 3. BatchIncr: sets incr_watermark_ms and rejects high_watermark.
    let h_incr = harness();
    {
        let mut e = h_incr.ctx.table(T).unwrap();
        e.mode = SyncMode::Incremental {
            watermark_column: "UPDATED_AT".into(),
        };
        h_incr.ctx.put_table(e).unwrap();
    }
    let bad_hw_incr = JobSpec::new(
        T,
        JobAction::AdjustCheckpoint(AdjustCheckpointParams {
            high_watermark: Some(10),
            ..Default::default()
        }),
    )
    .with_approval_id(15);
    assert!(run_job(&h_incr.ctx, &bad_hw_incr, 105).await.is_err());

    let ok_incr = JobSpec::new(
        T,
        JobAction::AdjustCheckpoint(AdjustCheckpointParams {
            incr_watermark: Some("2026-06-01T00:00:00Z".into()),
            ..Default::default()
        }),
    )
    .with_approval_id(16);
    run_job(&h_incr.ctx, &ok_incr, 106).await.unwrap();
    let cp_i = h_incr.ctx.checkpoint(T).await.unwrap();
    assert_eq!(cp_i.incr_watermark_ms, Some(1_780_272_000_000));
}

fn reinit_marker(state: dse_core::identity::ReinitState) -> dse_core::identity::ReinitRequired {
    dse_core::identity::ReinitRequired {
        state,
        fields: vec!["cdc_table".into()],
        source: "MFGA".into(),
        approval_id: Some(9),
        requested_at: None,
        reset_by_job: None,
        reset_epoch: None,
    }
}

async fn store_marker(h: &H, m: dse_core::identity::ReinitRequired) {
    let key = dse_pipeline::control::sync_table_config_key(T);
    h._cluster
        .stores
        .config
        .put(&key, None, serde_json::json!({"name": T, "paused": false}))
        .await
        .unwrap();
    h.ctx
        .control
        .update_reinit(T, move |_| Ok(Some(m.clone())))
        .await
        .unwrap();
}

/// Review rv-main #5: DataInit job 100 reset the position and then failed; the resubmitted
/// DataInit (a new job id) finishes the rebuild and must clear the marker (and resume the
/// stream), not leave the `position_reset` marker behind forever.
#[tokio::test(flavor = "multi_thread")]
async fn retried_data_init_clears_the_marker_a_failed_job_reset() {
    use dse_core::identity::ReinitState;
    let h = harness();
    for i in 0..10 {
        h.oracle.insert(T, format!("K{i}"), i).unwrap();
    }
    let mut m = reinit_marker(ReinitState::PositionReset);
    m.reset_by_job = Some(100);
    m.reset_epoch = Some(1);
    store_marker(&h, m).await;
    let s = CdcHandle::start(&h.ctx, T, CdcStreamParams::default(), 1)
        .await
        .unwrap();
    h.drain(&s).await;
    let ctx = h.ctx.clone();
    stepping(&s, async move {
        run_data_init(&ctx, T, &DataInitParams::default(), 101).await
    })
    .await
    .unwrap();
    assert_eq!(h.ctx.control.load_reinit(T).await.unwrap(), None);
    h.drain(&s).await;
    assert!(!h.ctx.pause.is_paused(T));
    assert_eq!(h.raw_v(), h.oracle.rows(T));
    s.shutdown(&h.ctx).await.unwrap();
}

/// Review rv-main #7: while a re-initialization is required, Replay and Reconcile (serial and
/// time) would read the new queue table against the old epoch's log: refused before reading
/// anything (the harness's reconcile sides panic when reached).
#[tokio::test]
async fn replay_and_reconcile_are_refused_while_reinit_is_required_after_approval() {
    use dse_core::identity::ReinitState;
    let h = harness();
    store_marker(&h, reinit_marker(ReinitState::Required)).await;
    let e = run_replay(&h.ctx, T, &ReplayParams::default(), 3)
        .await
        .unwrap_err();
    assert!(e.to_string().contains("DSE-016"), "{e}");
    let e = run_reconcile(&h.ctx, T, &ReconcileParams::default(), 4)
        .await
        .unwrap_err();
    assert!(e.to_string().contains("DSE-016"), "{e}");
    let e =
        dse_pipeline::time_reconcile::run_reconcile_time(&h.ctx, T, &ReconcileParams::default())
            .await
            .unwrap_err();
    assert!(e.to_string().contains("DSE-016"), "{e}");
    // After the position reset (DataInit still rebuilding) they run again.
    let mut m = reinit_marker(ReinitState::PositionReset);
    m.reset_by_job = Some(5);
    h.ctx
        .control
        .update_reinit(T, move |_| Ok(Some(m.clone())))
        .await
        .unwrap();
    let e = run_replay(&h.ctx, T, &ReplayParams::default(), 6).await;
    assert!(
        e.as_ref()
            .err()
            .is_none_or(|e| !e.to_string().contains("DSE-016")),
        "{e:?}"
    );
}

/// A BatchIncr job on a NUMBER watermark without `tuning.incr_overlap_units` is refused
/// before reading the source; with it (or with `accept_late_commit_risk`) the round runs and
/// re-reads the overlap (review of GC-04).
#[tokio::test]
async fn numeric_watermark_batch_incr_is_refused_without_an_overlap() {
    use dse_engine::testkit::ROW_VERSION;
    use dse_pipeline::SyncMode;
    use dse_sink_doris::{apply::TableBinding, ddl::TableDdl};
    let h = harness();
    let schema = Arc::new(
        (*lot_schema(T))
            .clone()
            .with_watermark(ROW_VERSION)
            .unwrap(),
    );
    h.oracle.create_table(Arc::clone(&schema));
    for i in 0..3 {
        h.oracle.insert(T, format!("K{i}"), i).unwrap();
    }
    let mut entry = h.ctx.table(T).unwrap();
    entry.ddl = TableDdl::new(
        TableBinding::new(Arc::clone(&schema), "log", "raw"),
        "raw_v",
    );
    entry.mode = SyncMode::Incremental {
        watermark_column: ROW_VERSION.into(),
    };
    h.ctx.put_table(entry.clone()).unwrap();
    let params = dse_jobs::BatchIncrParams::default();

    let err = run_batch_incr(&h.ctx, T, &params, 1).await.unwrap_err();
    assert!(
        matches!(&err, dse_core::Error::InvalidInput(m) if m.contains("incr_overlap_units")),
        "{err:?}"
    );
    assert!(h.raw_v().is_empty(), "nothing read or written");

    tuned(&h, |t| t.incr_overlap_units = Some(1));
    let out = run_batch_incr(&h.ctx, T, &params, 2).await.unwrap();
    assert_eq!(out.rows_written, 3);
    let out = run_batch_incr(&h.ctx, T, &params, 3).await.unwrap();
    assert_eq!(out.rows_written, 1, "re-reads the overlap unit below MAX");

    tuned(&h, |t| t.incr_overlap_units = None);
    let mut e = h.ctx.table(T).unwrap();
    e.accept_late_commit_risk = true;
    h.ctx.put_table(e).unwrap();
    let out = run_batch_incr(&h.ctx, T, &params, 4).await.unwrap();
    assert_eq!(out.rows_written, 0, "accepted risk: overlap 0, nothing new");
}

/// Review rv-incr #1: a manual BatchIncr on a NUMBER watermark with only `lower_bound` reads to
/// the source top (not to "now" in epoch milliseconds), so the saved watermark stays in value
/// units and later rows are still read; an RFC 3339 bound on a numeric table is refused.
#[tokio::test]
async fn numeric_batch_incr_backfill_without_upper_bound_keeps_the_watermark_in_value_units() {
    use dse_engine::testkit::ROW_VERSION;
    use dse_pipeline::SyncMode;
    use dse_sink_doris::{apply::TableBinding, ddl::TableDdl};
    let h = harness();
    let schema = Arc::new(
        (*lot_schema(T))
            .clone()
            .with_watermark(ROW_VERSION)
            .unwrap(),
    );
    h.oracle.create_table(Arc::clone(&schema));
    for i in 0..3 {
        h.oracle.insert(T, format!("K{i}"), i).unwrap();
    }
    let mut entry = h.ctx.table(T).unwrap();
    entry.ddl = TableDdl::new(
        TableBinding::new(Arc::clone(&schema), "log", "raw"),
        "raw_v",
    );
    entry.mode = SyncMode::Incremental {
        watermark_column: ROW_VERSION.into(),
    };
    entry.tuning.incr_overlap_units = Some(1);
    h.ctx.put_table(entry).unwrap();

    let scheduled = dse_jobs::BatchIncrParams::default();
    assert_eq!(
        run_batch_incr(&h.ctx, T, &scheduled, 1)
            .await
            .unwrap()
            .rows_written,
        3
    );

    let rfc = dse_jobs::BatchIncrParams {
        lower_bound: Some(serde_json::json!("2026-12-17T00:00:00Z")),
        ..Default::default()
    };
    let err = run_batch_incr(&h.ctx, T, &rfc, 2).await.unwrap_err();
    assert!(matches!(err, dse_core::Error::InvalidInput(_)), "{err:?}");

    let backfill = dse_jobs::BatchIncrParams {
        lower_bound: Some(serde_json::json!(0)),
        ..Default::default()
    };
    let out = run_batch_incr(&h.ctx, T, &backfill, 3).await.unwrap();
    assert_eq!(out.rows_written, 3, "re-reads (0, top]");
    assert!(
        out.to_ms <= 3,
        "the top is MAX(ROW_VERSION), not now in ms: {out:?}"
    );

    h.oracle.insert(T, "K3", 3).unwrap();
    let out = run_batch_incr(&h.ctx, T, &scheduled, 4).await.unwrap();
    assert!(out.rows_written >= 1, "the new row is read: {out:?}");
    assert!(
        h.raw_v().keys().any(|k| format!("{k:?}").contains("K3")),
        "K3 reached raw"
    );
}

/// Review rv-ops3: the Doris `cdc_date` bounds of a scheduled serial reconcile come from the
/// `CREATED_AT` of the data, not the worker clock. A stream days behind Oracle that catches up
/// between runs must not get a bound newer than the rows it just ingested (false missing keys,
/// duplicate re-reads), and a table that was never purged or never clean always has bounds.
#[tokio::test]
async fn reconcile_date_bounds_follow_the_data_not_the_clock() {
    use dse_reconcile::testing::MemSide;
    use dse_reconcile::{Key, LogDates};
    use std::sync::Mutex;

    struct Recording {
        oracle: Mutex<Vec<Key>>,
        log: Mutex<Vec<Key>>,
        seen: Mutex<Vec<LogDates>>,
    }

    #[async_trait::async_trait]
    impl ReconcileSides for Recording {
        async fn sides(
            &self,
            _: &TableEntry,
            _: u32,
        ) -> Result<(Box<dyn KeySide>, Box<dyn KeySide>)> {
            Ok((
                Box::new(MemSide::new(self.oracle.lock().unwrap().clone())),
                Box::new(MemSide::new(self.log.lock().unwrap().clone())),
            ))
        }

        async fn sides_from(
            &self,
            entry: &TableEntry,
            epoch: u32,
            dates: LogDates,
        ) -> Result<(Box<dyn KeySide>, Box<dyn KeySide>)> {
            self.seen.lock().unwrap().push(dates);
            self.sides(entry, epoch).await
        }
    }

    let h = harness();
    // Rows created five days ago (the database clock is five days behind the worker's).
    h.oracle.step_db_clock(-5 * 86_400 * 1_000_000);
    let five_days_ago = chrono::Utc::now().date_naive() - chrono::Days::new(5);
    for i in 1..=20 {
        h.oracle.insert(T, format!("K{i}"), i).unwrap();
    }
    let stream = CdcHandle::start(&h.ctx, T, CdcStreamParams::default(), 1)
        .await
        .unwrap();
    h.drain(&stream).await;
    stream.shutdown(&h.ctx).await.unwrap();

    let keys = |r: std::ops::RangeInclusive<u64>| -> Vec<Key> {
        r.map(|s| Key { serial: s, op: 'I' }).collect()
    };
    // The log only has the first 10 so far (the stream is catching up).
    let sides = Arc::new(Recording {
        oracle: Mutex::new(keys(1..=20)),
        log: Mutex::new(keys(1..=10)),
        seen: Mutex::new(Vec::new()),
    });
    let ctx = h.ctx.clone().with_reconcile(sides.clone());
    let first = run_reconcile(&ctx, T, &ReconcileParams::default(), 20)
        .await
        .unwrap();
    // Consecutive runs while the log catches up: never newer than the data, so the rows the
    // stream just wrote are visible and nothing is reported missing for date reasons.
    sides.log.lock().unwrap().extend(keys(11..=20));
    let second = run_reconcile(&ctx, T, &ReconcileParams::default(), 21)
        .await
        .unwrap();
    assert!(second.clean, "{}", second.summary);
    let _ = first;
    let mut seen = sides.seen.lock().unwrap().clone();
    // The unpruned re-check of the first run's missing keys also goes through `sides_from`.
    seen.retain(|d| *d != LogDates::default());
    assert_eq!(seen.len(), 2);
    for d in &seen {
        // Never purged (no purge bound) and not clean on the first run: still bounded, and
        // by the rows' dates (five days ago minus slack), not by today.
        let from = d.from.expect("a lower date bound");
        assert!(from <= five_days_ago, "{from} vs {five_days_ago}");
        assert!(from >= five_days_ago - chrono::Days::new(3), "{from}");
        assert_eq!(d.to, None, "uncapped runs have no upper bound");
    }
}

/// Review rv-ops3: a scheduled run whose range start is months behind the high watermark reads
/// at most one span of log history; the watermark then advances window by window.
#[tokio::test]
async fn scheduled_reconcile_span_is_capped_when_the_start_is_far_behind() {
    use dse_reconcile::testing::MemSide;
    use dse_reconcile::{Key, LogDates};
    use std::sync::Mutex;

    struct Recording {
        keys: Vec<Key>,
        seen: Mutex<Vec<LogDates>>,
    }

    #[async_trait::async_trait]
    impl ReconcileSides for Recording {
        async fn sides(
            &self,
            _: &TableEntry,
            _: u32,
        ) -> Result<(Box<dyn KeySide>, Box<dyn KeySide>)> {
            Ok((
                Box::new(MemSide::new(self.keys.clone())),
                Box::new(MemSide::new(self.keys.clone())),
            ))
        }

        async fn sides_from(
            &self,
            entry: &TableEntry,
            epoch: u32,
            dates: LogDates,
        ) -> Result<(Box<dyn KeySide>, Box<dyn KeySide>)> {
            self.seen.lock().unwrap().push(dates);
            self.sides(entry, epoch).await
        }
    }

    let h = harness();
    h.oracle.step_db_clock(-90 * 86_400 * 1_000_000);
    for i in 1..=10 {
        h.oracle.insert(T, format!("K{i}"), i).unwrap();
    }
    h.oracle.step_db_clock(90 * 86_400 * 1_000_000);
    for i in 11..=20 {
        h.oracle.insert(T, format!("K{i}"), i).unwrap();
    }
    let stream = CdcHandle::start(&h.ctx, T, CdcStreamParams::default(), 1)
        .await
        .unwrap();
    h.drain(&stream).await;
    stream.shutdown(&h.ctx).await.unwrap();
    let sides = Arc::new(Recording {
        keys: (1..=20).map(|s| Key { serial: s, op: 'I' }).collect(),
        seen: Mutex::new(Vec::new()),
    });
    let ctx = h.ctx.clone().with_reconcile(sides.clone());
    let first = run_reconcile(&ctx, T, &ReconcileParams::default(), 30)
        .await
        .unwrap();
    assert_eq!(first.compared, (1, 11), "{}", first.summary);
    let d = sides.seen.lock().unwrap()[0];
    let span = d.to.unwrap() - d.from.unwrap();
    assert!(span.num_days() <= 7 + 4, "{d:?}");
    // The next run continues from the watermark and reaches the high watermark.
    let second = run_reconcile(&ctx, T, &ReconcileParams::default(), 31)
        .await
        .unwrap();
    assert_eq!(second.compared.1, 21, "{}", second.summary);
}

/// A hole queued by Reconcile is re-read by the stream and then closed in the checkpoint, so
/// the next clean run advances the reconcile watermark past it (live: serial 150 stayed the
/// watermark after its re-read).
#[tokio::test]
async fn reconcile_hole_closes_after_the_reread_and_the_watermark_passes_it() {
    use dse_reconcile::Key;
    use dse_reconcile::testing::MemSide;

    struct S {
        oracle: Vec<Key>,
        log: std::sync::Mutex<Vec<Key>>,
    }
    #[async_trait::async_trait]
    impl ReconcileSides for S {
        async fn sides(
            &self,
            _: &TableEntry,
            _: u32,
        ) -> Result<(Box<dyn KeySide>, Box<dyn KeySide>)> {
            Ok((
                Box::new(MemSide::new(self.oracle.clone())),
                Box::new(MemSide::new(self.log.lock().unwrap().clone())),
            ))
        }
    }
    let h = harness();
    for i in 1..=20 {
        h.oracle.insert(T, format!("K{i}"), i).unwrap();
    }
    let stream = CdcHandle::start(&h.ctx, T, CdcStreamParams::default(), 1)
        .await
        .unwrap();
    h.drain(&stream).await;
    stream.shutdown(&h.ctx).await.unwrap();
    let all: Vec<Key> = (1..=20).map(|s| Key { serial: s, op: 'I' }).collect();
    let mut without_10 = all.clone();
    without_10.retain(|k| k.serial != 10);
    let sides = Arc::new(S {
        oracle: all.clone(),
        log: std::sync::Mutex::new(without_10),
    });
    let ctx = h.ctx.clone().with_reconcile(sides.clone());
    let first = run_reconcile(&ctx, T, &ReconcileParams::default(), 1)
        .await
        .unwrap();
    assert_eq!(first.reread_serials, vec![10], "{}", first.summary);
    assert_eq!(h.ctx.checkpoint(T).await.unwrap().holes.len(), 1);
    // The restarted stream re-reads the hole (the row lands in the log) and closes it.
    let stream = CdcHandle::start(&h.ctx, T, CdcStreamParams::default(), 2)
        .await
        .unwrap();
    h.drain(&stream).await;
    stream.shutdown(&h.ctx).await.unwrap();
    *sides.log.lock().unwrap() = all;
    let cp = h.ctx.checkpoint(T).await.unwrap();
    assert!(cp.holes.is_empty(), "hole still open: {:?}", cp.holes);
    let second = run_reconcile(&ctx, T, &ReconcileParams::default(), 2)
        .await
        .unwrap();
    assert!(second.clean, "{}", second.summary);
    assert_eq!(
        second.report.as_ref().unwrap().reconciled_through,
        21,
        "{}",
        second.summary
    );
}

/// Same as above with the stream running while Reconcile queues the hole (the production path:
/// the op goes through the stream owner).
#[tokio::test(flavor = "multi_thread")]
async fn reconcile_hole_closes_while_the_stream_runs() {
    use dse_reconcile::Key;
    use dse_reconcile::testing::MemSide;

    struct S {
        oracle: Vec<Key>,
        log: std::sync::Mutex<Vec<Key>>,
    }
    #[async_trait::async_trait]
    impl ReconcileSides for S {
        async fn sides(
            &self,
            _: &TableEntry,
            _: u32,
        ) -> Result<(Box<dyn KeySide>, Box<dyn KeySide>)> {
            Ok((
                Box::new(MemSide::new(self.oracle.clone())),
                Box::new(MemSide::new(self.log.lock().unwrap().clone())),
            ))
        }
    }
    let h = harness();
    for i in 1..=20 {
        h.oracle.insert(T, format!("K{i}"), i).unwrap();
    }
    let stream = CdcHandle::start(&h.ctx, T, CdcStreamParams::default(), 1)
        .await
        .unwrap();
    let (s2, c2) = (Arc::clone(&stream), h.ctx.clone());
    let task = tokio::spawn(async move { s2.run(&c2).await });
    let all: Vec<Key> = (1..=20).map(|s| Key { serial: s, op: 'I' }).collect();
    let mut without_10 = all.clone();
    without_10.retain(|k| k.serial != 10);
    let sides = Arc::new(S {
        oracle: all.clone(),
        log: std::sync::Mutex::new(without_10),
    });
    let ctx = h.ctx.clone().with_reconcile(sides.clone());
    let wait = |what: &'static str,
                f: Box<dyn Fn(&dse_engine::TableCheckpointState) -> bool + Send>| {
        let ctx = h.ctx.clone();
        async move {
            let t0 = std::time::Instant::now();
            loop {
                let cp = ctx.checkpoint(T).await.unwrap();
                if f(&cp) {
                    return cp;
                }
                assert!(
                    t0.elapsed() < Duration::from_secs(10),
                    "{what}: {:?}",
                    cp.holes
                );
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
        }
    };
    wait("stream caught up", Box::new(|cp| cp.hw >= 20)).await;
    let first = run_reconcile(&ctx, T, &ReconcileParams::default(), 1)
        .await
        .unwrap();
    assert_eq!(first.reread_serials, vec![10], "{}", first.summary);
    *sides.log.lock().unwrap() = all;
    wait("hole closed", Box::new(|cp| cp.holes.is_empty())).await;
    let second = run_reconcile(&ctx, T, &ReconcileParams::default(), 2)
        .await
        .unwrap();
    assert!(second.clean, "{}", second.summary);
    assert_eq!(second.report.as_ref().unwrap().reconciled_through, 21);
    stream.stop();
    task.await.unwrap().unwrap();
    stream.shutdown(&h.ctx).await.unwrap();
}

/// Review rv-ops4: the date bounds must not make results depend on CREATED_AT following
/// SERIAL_ID. A Doris stand-in that really hides log rows outside the bounds; Oracle rows
/// whose CREATED_AT is out of order (one serial 15 days older than its neighbours, and the
/// inverted case where the first serial is newer than the high watermark).
mod out_of_order_created_at {
    use super::*;
    use dse_reconcile::testing::MemSide;
    use dse_reconcile::{Key, LogDates};
    use std::sync::Mutex;

    struct Pruning {
        oracle: Vec<Key>,
        /// (key, `cdc_date` of its log row); `None` date = row absent from the log.
        log: Vec<(Key, chrono::NaiveDate)>,
        seen: Mutex<Vec<LogDates>>,
        rechecks: Mutex<u32>,
        /// Serial ranges of every re-check statement batch (merged), per `keys` call.
        recheck_ranges: Arc<Mutex<Vec<usize>>>,
    }

    struct CountingOwned {
        inner: MemSide,
        calls: Arc<Mutex<Vec<usize>>>,
    }

    #[async_trait::async_trait]
    impl KeySide for CountingOwned {
        async fn digests(
            &self,
            p: &[dse_reconcile::Probe],
        ) -> Result<Vec<dse_reconcile::BucketDigest>> {
            self.inner.digests(p).await
        }
        async fn keys(&self, r: &[dse_reconcile::SerialRange]) -> Result<Vec<Key>> {
            let merged = dse_reconcile::merge_ranges(r.to_vec());
            self.calls.lock().unwrap().push(merged.len());
            self.inner.keys(&merged).await
        }
    }

    impl Pruning {
        fn log_keys(&self, d: LogDates) -> Vec<Key> {
            self.log
                .iter()
                .filter(|(_, day)| {
                    d.from.is_none_or(|f| *day >= f) && d.to.is_none_or(|t| *day <= t)
                })
                .map(|(k, _)| *k)
                .collect()
        }
    }

    #[async_trait::async_trait]
    impl ReconcileSides for Pruning {
        async fn sides(
            &self,
            e: &TableEntry,
            epoch: u32,
        ) -> Result<(Box<dyn KeySide>, Box<dyn KeySide>)> {
            self.sides_from(e, epoch, LogDates::default()).await
        }
        async fn sides_from(
            &self,
            _: &TableEntry,
            _: u32,
            d: LogDates,
        ) -> Result<(Box<dyn KeySide>, Box<dyn KeySide>)> {
            self.seen.lock().unwrap().push(d);
            Ok((
                Box::new(MemSide::new(self.oracle.clone())),
                Box::new(MemSide::new(self.log_keys(d))),
            ))
        }
        async fn log_side(&self, _: &TableEntry, _: u32, d: LogDates) -> Result<Box<dyn KeySide>> {
            assert_eq!(d, LogDates::default(), "the re-check is not date pruned");
            *self.rechecks.lock().unwrap() += 1;
            Ok(Box::new(CountingOwned {
                inner: MemSide::new(self.log_keys(d)),
                calls: Arc::clone(&self.recheck_ranges),
            }))
        }
    }

    /// 20 rows whose `CREATED_AT` is `days_ago[serial - 1]` days old.
    async fn run(
        days_ago: Vec<i64>,
        drop_from_log: Option<u64>,
    ) -> (Pruning, dse_pipeline::runners::ReconcileOutcome) {
        let dropped: Vec<u64> = drop_from_log.into_iter().collect();
        run_with(days_ago, &dropped, ReconcileParams::default(), None).await
    }

    async fn run_with_table(
        table: &str,
        days_ago: Vec<i64>,
        dropped: &[u64],
        params: ReconcileParams,
        bucket_size: Option<u64>,
    ) -> (Pruning, dse_pipeline::runners::ReconcileOutcome) {
        let mut h = harness();
        if table != T {
            h.oracle.create_table(lot_schema(table));
            let mut entry = h.ctx.table(T).unwrap();
            entry.ddl = dse_sink_doris::ddl::TableDdl::new(
                dse_sink_doris::apply::TableBinding::new(lot_schema(table), "log", "raw"),
                "raw_v",
            );
            h.ctx.put_table(entry).unwrap();
        }
        if let Some(b) = bucket_size {
            h.ctx.settings.reconcile_bucket_size = b;
        }
        let mut offset = 0_i64;
        for (i, d) in days_ago.iter().enumerate() {
            let want = -d * 86_400 * 1_000_000;
            h.oracle.step_db_clock(want - offset);
            offset = want;
            h.oracle.insert(table, format!("K{i}"), i as i64).unwrap();
        }
        let stream = CdcHandle::start(&h.ctx, table, CdcStreamParams::default(), 1)
            .await
            .unwrap();
        h.drain(&stream).await;
        stream.shutdown(&h.ctx).await.unwrap();
        let today = chrono::Utc::now().date_naive();
        let keys: Vec<Key> = (1..=days_ago.len() as u64)
            .map(|s| Key { serial: s, op: 'I' })
            .collect();
        let log = keys
            .iter()
            .filter(|k| !dropped.contains(&k.serial))
            .map(|k| {
                (
                    *k,
                    today - chrono::Days::new(days_ago[k.serial as usize - 1] as u64),
                )
            })
            .collect();
        let sides = Arc::new(Pruning {
            oracle: keys,
            log,
            seen: Mutex::new(Vec::new()),
            rechecks: Mutex::new(0),
            recheck_ranges: Arc::new(Mutex::new(Vec::new())),
        });
        let ctx = h.ctx.clone().with_reconcile(sides.clone());
        let out = run_reconcile(&ctx, table, &params, 1).await.unwrap();
        drop(ctx);
        (Arc::try_unwrap(sides).ok().expect("sides"), out)
    }

    async fn run_with(
        days_ago: Vec<i64>,
        dropped: &[u64],
        params: ReconcileParams,
        bucket_size: Option<u64>,
    ) -> (Pruning, dse_pipeline::runners::ReconcileOutcome) {
        run_with_table(T, days_ago, dropped, params, bucket_size).await
    }

    #[tokio::test]
    async fn an_older_serial_inside_the_range_is_not_reported_missing() {
        // Serial 5 is 20 days old, its neighbours 5: the lower bound (5 + 2 days) hides it.
        let mut days = vec![5; 20];
        days[4] = 20;
        let (sides, out) = run(days, None).await;
        assert!(out.clean, "{}", out.summary);
        assert!(out.reread_serials.is_empty(), "{}", out.summary);
        assert_eq!(out.report.unwrap().reconciled_through, 21);
        assert!(sides.seen.lock().unwrap()[0].from.is_some());
        assert_eq!(
            *sides.rechecks.lock().unwrap(),
            1,
            "the pruned miss was re-checked"
        );
    }

    #[tokio::test]
    async fn a_serial_that_is_really_missing_is_still_reported_after_the_recheck() {
        let mut days = vec![5; 20];
        days[4] = 20;
        let (_, out) = run(days, Some(5)).await;
        assert_eq!(out.missing_keys, 1, "{}", out.summary);
        assert_eq!(out.reread_serials, vec![5]);
    }

    #[tokio::test]
    async fn a_first_serial_newer_than_the_high_watermark_hides_nothing() {
        // The first serial is from today, the rest from 5 days ago (RAC cache drift).
        let mut days = vec![5; 20];
        days[0] = 0;
        let (sides, out) = run(days, None).await;
        assert!(out.clean, "{}", out.summary);
        assert!(out.reread_serials.is_empty(), "{}", out.summary);
        let d = sides.seen.lock().unwrap()[0];
        let five = chrono::Utc::now().date_naive() - chrono::Days::new(5);
        assert!(d.from.unwrap() <= five, "{d:?}");
        assert_eq!(d.to, None, "no upper bound below the high watermark cap");
    }

    /// A bound that hides thousands of interleaved serials: the re-check stays within its
    /// statement cap, nothing unverified is queued and the watermark does not pass them.
    #[tokio::test]
    async fn a_bound_hiding_thousands_of_interleaved_serials_stays_within_the_recheck_cap() {
        // Use a dedicated table name so parallel tests dropping a `CdcStream` on shared `T`
        // (whose `TableMetricsScope` calls `forget_table(T)`) cannot wipe this test's counter.
        const RECHECK_TABLE: &str = "lot_hist_recheck_cap";
        dse_engine::ops_metrics::forget_table(RECHECK_TABLE);
        let n = 3_000_usize;
        // Even serials are 20 days old, odd ones 5; the endpoints are 5, so every even serial
        // in between is hidden by the lower bound: 1,499 single-serial ranges.
        let days: Vec<i64> = (1..=n)
            .map(|s| if s % 2 == 0 && s != n { 20 } else { 5 })
            .collect();
        let (sides, out) =
            run_with_table(RECHECK_TABLE, days, &[], ReconcileParams::default(), None).await;
        let calls = sides.recheck_ranges.lock().unwrap().clone();
        let cap = 4 * dse_reconcile::sql::DORIS_KEY_RANGES_PER_QUERY;
        assert_eq!(calls.len(), 1, "one batch call");
        assert!(calls[0] <= cap, "{} ranges re-checked, cap {cap}", calls[0]);
        // No hole is queued for a key that is in the log, and none for the unchecked rest.
        assert!(out.reread_serials.is_empty(), "{}", out.summary);
        assert!(out.truncated && !out.clean, "{}", out.summary);
        let through = out.report.as_ref().unwrap().reconciled_through;
        // The verified part (the first `cap` hidden serials, 2 .. 2 * cap) is passed, the
        // first unchecked serial is not.
        assert_eq!(through, 2 * cap as u64 + 2, "watermark");
        assert!(dse_engine::ops_metrics::reconcile_recheck_capped_total(RECHECK_TABLE) >= 1);
        dse_engine::ops_metrics::forget_table(RECHECK_TABLE);
    }

    /// `max_keys` truncating a run whose hidden keys are all in the log still moves the
    /// watermark past the verified prefix (it used to re-check the same first keys forever).
    #[tokio::test]
    async fn max_keys_truncation_advances_past_the_verified_keys() {
        let mut days = vec![5; 20];
        for s in [5, 7, 9] {
            days[s - 1] = 20;
        }
        let params = ReconcileParams {
            max_keys: Some(2),
            ..Default::default()
        };
        let (_, out) = run_with(days, &[], params, None).await;
        assert!(out.reread_serials.is_empty(), "{}", out.summary);
        assert!(out.truncated, "{}", out.summary);
        let through = out.report.as_ref().unwrap().reconciled_through;
        assert_eq!(
            through, 9,
            "past 5 and 7, held at the unchecked 9: {}",
            out.summary
        );
    }

    /// Everything the second read verified clears an exhausted query budget too: with 2-serial
    /// buckets the narrowing really uses all 24 queries before the re-check.
    #[tokio::test]
    async fn a_fully_verified_run_is_clean_even_after_the_query_budget_ran_out() {
        let n = 400;
        let days: Vec<i64> = (1..=n)
            .map(|s| if s % 2 == 0 && s != n { 20 } else { 5 })
            .collect();
        let (_, out) = run_with(days, &[], ReconcileParams::default(), Some(2)).await;
        let rep = out.report.as_ref().unwrap();
        assert_eq!(
            rep.queries(),
            24,
            "the budget was exhausted: {}",
            out.summary
        );
        assert!(out.clean, "{}", out.summary);
        assert!(!rep.budget_exhausted && rep.unresolved.is_empty());
        assert_eq!(rep.reconciled_through, 401);
    }

    /// Review rv-ops6 #1 (a): missing ranges below a higher-serial hidden key, `max_keys`
    /// leaves nothing to fetch from the ranges. They must not be trimmed or passed.
    #[tokio::test]
    async fn truncation_never_drops_missing_ranges_below_a_higher_hidden_key() {
        let n = 260;
        // 250 and 251 are 20 days old (hidden by the bounds, present in the log); serials
        // 21..=200 are genuinely absent from the log (whole buckets of 20: missing ranges).
        let days: Vec<i64> = (1..=n)
            .map(|s| if s == 250 || s == 251 { 20 } else { 5 })
            .collect();
        let absent: Vec<u64> = (21..=200).collect();
        for max_keys in [1_u64, 2] {
            let params = ReconcileParams {
                max_keys: Some(max_keys),
                ..Default::default()
            };
            let (_, out) = run_with(days.clone(), &absent, params, Some(20)).await;
            let rep = out.report.as_ref().unwrap();
            assert!(out.truncated && !out.clean, "{}", out.summary);
            assert!(
                rep.reconciled_through <= 21,
                "max_keys {max_keys}: the watermark passed the missing ranges: {}",
                out.summary
            );
            assert!(
                rep.missing_ranges.iter().any(|r| r.range.start <= 21),
                "max_keys {max_keys}: the missing ranges were dropped: {}",
                out.summary
            );
        }
    }
}

/// Audit #4 M7: a config revision that changes ONLY `group_commit` (effective Doris load mode)
/// must trigger `watch_config` reload at a batch boundary instead of staying on the old mode.
#[tokio::test]
async fn group_commit_only_change_triggers_watch_config_reload() {
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

    struct GroupCommitWatch {
        sync_mode: AtomicBool,
        reloads: AtomicUsize,
    }

    #[async_trait::async_trait]
    impl dse_pipeline::TableConfigWatch for GroupCommitWatch {
        async fn cdc_capture(&self, _: &str) -> Result<Option<dse_core::CdcCaptureSpec>> {
            Ok(Some(Default::default()))
        }

        async fn config(&self, _: &str) -> Result<Option<dse_pipeline::WatchedConfig>> {
            Ok(Some(dse_pipeline::WatchedConfig {
                log_group_commit_sync: self.sync_mode.load(Ordering::SeqCst),
                ..Default::default()
            }))
        }

        async fn reload(&self, ctx: &PipelineContext, table: &str) -> Result<()> {
            self.reloads.fetch_add(1, Ordering::SeqCst);
            ctx.set_log_group_commit_sync(table, self.sync_mode.load(Ordering::SeqCst));
            Ok(())
        }
    }

    let h = harness();
    let watch = Arc::new(GroupCommitWatch {
        sync_mode: AtomicBool::new(false),
        reloads: AtomicUsize::new(0),
    });
    let mut ctx = h.ctx.clone().with_config_watch(watch.clone() as _);
    ctx.settings.config_watch_interval = Duration::ZERO;
    ctx.set_log_group_commit_sync(T, false);

    let stream = CdcHandle::start(&ctx, T, CdcStreamParams::default(), 1)
        .await
        .unwrap();

    // Unchanged config does not reload or restart.
    stream.step().await.unwrap();
    assert_eq!(watch.reloads.load(Ordering::SeqCst), 0);
    assert_eq!(stream.config_restarts(), 0);
    assert!(!ctx.log_group_commit_sync(T));

    // Flipping only group_commit to sync triggers reload at the next step (batch boundary).
    watch.sync_mode.store(true, Ordering::SeqCst);
    stream.step().await.unwrap();
    assert_eq!(watch.reloads.load(Ordering::SeqCst), 1);
    assert_eq!(stream.config_restarts(), 1);
    assert!(ctx.log_group_commit_sync(T));

    // Steady state after reload does not reload again.
    stream.step().await.unwrap();
    assert_eq!(watch.reloads.load(Ordering::SeqCst), 1);
    assert_eq!(stream.config_restarts(), 1);

    // Flipping back from sync to labelled 2PC also triggers reload at the next step.
    watch.sync_mode.store(false, Ordering::SeqCst);
    stream.step().await.unwrap();
    assert_eq!(watch.reloads.load(Ordering::SeqCst), 2);
    assert_eq!(stream.config_restarts(), 2);
    assert!(!ctx.log_group_commit_sync(T));

    stream.stop();
}
