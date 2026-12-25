//! Tier 0: alerts and metrics on the production pipeline path (reviews G04-G09, GO-10), on
//! FakeOracle + FakeDoris. The tests share the process-wide `ops_metrics` and run one at a
//! time.
//!
//! - OOM backoff and pause: `dse_aimd_backoff_total{table}`, `dse_oom_paused{table}` and the
//!   AIMD batch size (`dse_batch_size_current` on the worker) on the `/metrics` text, DSE-005.
//! - A stream that loses its table lease: DSE-006 and the stream lease-lost counter.
//! - SwitchSource job: DSE-008 once. DataInit job failure: DSE-007 (not for `Busy`).

mod support;

use dse_engine::testkit::lot_schema;
use dse_engine::{CdcStepOutcome, EnumeratorLease, FakeOracle, ManualClock, MemoryNotifier};
use dse_jobs::{CdcStreamParams, DataInitParams, JobAction, JobSpec, SwitchSourceParams};
use dse_pipeline::control::sync_table_config_key;
use dse_pipeline::{CdcHandle, PipelineContext, WallClock, run_job};
use serde_json::json;
use std::sync::Arc;
use std::time::Duration;
use support::{Cluster, CoordStores, T};

static SERIAL: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

fn count(n: &MemoryNotifier, code: &str) -> usize {
    let prefix = format!("[{code}] ");
    n.alerts()
        .iter()
        .filter(|(s, _)| s.starts_with(&prefix))
        .count()
}

fn metric(text: &str, series: &str) -> Option<f64> {
    text.lines()
        .find_map(|l| l.strip_prefix(series))
        .and_then(|v| v.trim().parse().ok())
}

fn with_notifier(mut ctx: PipelineContext) -> (PipelineContext, Arc<MemoryNotifier>) {
    let n = Arc::new(MemoryNotifier::new());
    ctx.notifier = n.clone();
    (ctx, n)
}

#[tokio::test]
async fn oom_backoff_and_pause_show_on_metrics() {
    let _serial = SERIAL.lock().await;
    let clock = Arc::new(ManualClock::new(1_700_000_000_000));
    let oracle = FakeOracle::new("MFGA", clock.clone());
    let mut c = Cluster::new(
        clock.clone(),
        CoordStores::local(clock.clone()),
        vec![oracle.clone()],
    );
    c.settings.batch_rows = 1;
    c.settings.oom_recovery.cooldown = Duration::from_secs(60);
    // The manual clock jumps past the default lease TTL while paused.
    c.settings.lease_ttl = Duration::from_secs(3600);
    c.stores
        .config
        .put(
            &sync_table_config_key(T),
            None,
            json!({"paused": false, "source": "MFGA"}),
        )
        .await
        .unwrap();
    let (ctx, notifier) = with_notifier(c.worker("owner"));
    let stream = CdcHandle::start(&ctx, T, CdcStreamParams::default(), 1)
        .await
        .unwrap();
    oracle.insert(T, "first", 1).unwrap();
    assert!(matches!(
        stream.step().await.unwrap(),
        CdcStepOutcome::Processed { .. }
    ));
    let series = |name: &str| format!("{name}{{table=\"{T}\"}} ");
    let text = dse_engine::timing::render_prometheus();
    assert_eq!(metric(&text, &series("dse_aimd_backoff_total")), Some(0.0));
    assert_eq!(metric(&text, &series("dse_oom_paused")), Some(0.0));

    oracle.insert(T, "second", 2).unwrap();
    c.doris.inject_oom_failures(4);
    for secs in [2, 4, 8] {
        assert_eq!(stream.step().await.unwrap(), CdcStepOutcome::RetryingOnOom);
        clock.advance(Duration::from_secs(secs));
    }
    assert_eq!(stream.step().await.unwrap(), CdcStepOutcome::PausedOnOom);

    let text = dse_engine::timing::render_prometheus();
    assert!(text.contains("# TYPE dse_aimd_backoff_total counter\n"));
    assert!(text.contains("# TYPE dse_oom_paused gauge\n"));
    assert_eq!(metric(&text, &series("dse_aimd_backoff_total")), Some(4.0));
    assert_eq!(metric(&text, &series("dse_oom_paused")), Some(1.0));
    assert!(
        dse_engine::ops_metrics::aimd_batch_sizes().contains(&(T.to_string(), 1)),
        "AIMD at the floor: {:?}",
        dse_engine::ops_metrics::aimd_batch_sizes()
    );
    assert_eq!(count(&notifier, "DSE-005"), 1, "{:?}", notifier.alerts());

    // Paused steps keep the gauge at 1; after the cooldown the stream resumes and clears it.
    assert_eq!(stream.step().await.unwrap(), CdcStepOutcome::Paused);
    assert_eq!(
        metric(
            &dse_engine::timing::render_prometheus(),
            &series("dse_oom_paused")
        ),
        Some(1.0)
    );
    clock.advance(Duration::from_secs(61));
    assert!(matches!(
        stream.step().await.unwrap(),
        CdcStepOutcome::Processed { .. }
    ));
    assert_eq!(
        metric(
            &dse_engine::timing::render_prometheus(),
            &series("dse_oom_paused")
        ),
        Some(0.0)
    );
    stream.shutdown(&ctx).await.unwrap();
    // The stream is gone: its table series are dropped (bounded labels).
    assert!(dse_engine::ops_metrics::aimd_state(T).is_none());
}

#[tokio::test]
async fn stream_lease_loss_alerts_dse_006() {
    let _serial = SERIAL.lock().await;
    let clock = Arc::new(ManualClock::new(1_700_000_000_000));
    let oracle = FakeOracle::new("MFGA", clock.clone());
    let mut c = Cluster::new(
        clock.clone(),
        CoordStores::local(clock.clone()),
        vec![oracle.clone()],
    );
    c.settings.lease_ttl = Duration::from_secs(2);
    let (ctx, notifier) = with_notifier(c.worker("owner"));
    let stream = Arc::new(
        CdcHandle::start(&ctx, T, CdcStreamParams::default(), 1)
            .await
            .unwrap(),
    );
    oracle.insert(T, "first", 1).unwrap();
    stream.step().await.unwrap();
    let before = dse_engine::ops_metrics::stream_lease_lost_total();

    clock.advance(Duration::from_secs(3));
    let thief = EnumeratorLease::acquire(
        Arc::clone(&ctx.leases),
        T,
        "thief",
        Duration::from_secs(3600),
    )
    .await
    .unwrap()
    .expect("the expired lease is free");
    let run = {
        let (stream, ctx) = (Arc::clone(&stream), ctx.clone());
        tokio::spawn(async move { stream.run(&ctx).await })
    };
    for _ in 0..200 {
        if count(&notifier, "DSE-006") > 0 {
            break;
        }
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    stream.stop();
    run.await.unwrap().unwrap();
    assert_eq!(count(&notifier, "DSE-006"), 1, "{:?}", notifier.alerts());
    assert_eq!(
        dse_engine::ops_metrics::stream_lease_lost_total(),
        before + 1
    );
    drop(thief);
}

#[tokio::test(flavor = "multi_thread")]
async fn switch_source_job_alerts_dse_008_and_failed_data_init_dse_007() {
    let _serial = SERIAL.lock().await;
    let clock: Arc<WallClock> = Arc::new(WallClock);
    let oracle = FakeOracle::new("MFGA", clock.clone());
    oracle.create_table(lot_schema(T));
    let c = Cluster::new(
        clock.clone(),
        CoordStores::local(clock),
        vec![oracle.clone()],
    );
    let (ctx, notifier) = with_notifier(c.worker("w1"));
    for i in 0..5 {
        oracle.insert(T, format!("K{i}"), i).unwrap();
    }
    let mfgb = oracle.spawn_standby("MFGB", 500_000);
    ctx.add_source(mfgb).unwrap();
    let s = CdcHandle::start(&ctx, T, CdcStreamParams::default(), 1)
        .await
        .unwrap();
    support::drain(&s).await;

    let spec = JobSpec::new(
        T,
        JobAction::SwitchSource(SwitchSourceParams {
            target_source: Some("MFGB".into()),
            rewind_minutes: Some(90),
            ..Default::default()
        }),
    )
    .with_approval_id(2);
    let task = {
        let ctx = ctx.clone();
        tokio::spawn(async move { run_job(&ctx, &spec, 2).await })
    };
    while !task.is_finished() {
        s.step().await.unwrap();
        tokio::time::sleep(Duration::from_millis(1)).await;
    }
    task.await.unwrap().unwrap();
    assert_eq!(count(&notifier, "DSE-008"), 1, "{:?}", notifier.alerts());
    assert!(
        notifier
            .alerts()
            .iter()
            .any(|(s, _)| s.contains("SwitchSource done") && s.contains("MFGB epoch 1"))
    );
    s.shutdown(&ctx).await.unwrap();

    // DataInit: `Busy` (another operation holds the table) is retried, not alerted.
    let lease = dse_pipeline::stream::acquire_table_maintenance(
        ctx.leases.clone(),
        T,
        "other",
        ctx.settings.lease_ttl,
    )
    .await
    .unwrap();
    let data_init = |table: &str| {
        JobSpec::new(table, JobAction::DataInit(DataInitParams::default())).with_approval_id(3)
    };
    assert!(matches!(
        run_job(&ctx, &data_init(T), 3).await,
        Err(dse_core::Error::Busy)
    ));
    assert_eq!(count(&notifier, "DSE-007"), 0);
    lease.release().await.unwrap();
    // A real failure (the table is not configured here) is DSE-007.
    assert!(
        run_job(&ctx, &data_init("not_configured"), 4)
            .await
            .is_err()
    );
    assert_eq!(count(&notifier, "DSE-007"), 1, "{:?}", notifier.alerts());
    // Review rv-alerts 5: the subject names the job, so a new job's failure is not taken for
    // a retry of the old one by the 5-minute dedup.
    assert!(
        run_job(&ctx, &data_init("not_configured"), 5)
            .await
            .is_err()
    );
    let subjects: Vec<String> = notifier
        .alerts()
        .into_iter()
        .map(|(s, _)| s)
        .filter(|s| s.starts_with("[DSE-007] "))
        .collect();
    assert_eq!(
        subjects,
        vec![
            "[DSE-007] DataInit failed: not_configured (job 4)".to_string(),
            "[DSE-007] DataInit failed: not_configured (job 5)".to_string(),
        ]
    );
}
