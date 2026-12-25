//! Workers that share only the stores (leases, checkpoints, concurrency slots, control
//! records), the Doris sink and the Oracle sources:
//!
//! - DataInit, SwitchSource and RenameMetaColumns run from a worker that does not own the
//!   stream; the owner serves them through the control record, the exclusive write gate and
//!   the enumerator lease.
//! - The owner crashes (no checkpoint save, lease left to expire); a worker with a fresh
//!   registry takes over and continues on the right source, epoch, epoch start, metadata names
//!   and names revision.
//! - The backlog is split into serial ranges read by two readers from the stream's private
//!   queue (never the shared work queue).
//!
//! The same scenario runs on the local stores and, with the `it` feature, on PostgreSQL
//! (`dse-coord-pg` + `dse-state-pg`, `DSE_PG_URL`).

mod support;

use dse_coord_local::Clock;
use dse_core::meta_columns::MetaColumn;
use dse_core::{Error, Result, Split};
use dse_engine::{CdcStepOutcome, EngineSource, FakeOracle, ManualClock};
use dse_jobs::{
    CdcStreamParams, DataInitParams, MetaColumnRename, MetaRenameTarget, RenameMetaColumnsParams,
    SwitchSourceParams,
};
use dse_pipeline::control::sync_table_config_key;
use dse_pipeline::runners::{
    run_cdc_stream, run_data_init, run_rename_meta_columns, run_switch_source,
};
use dse_pipeline::stream::StreamStats;
use dse_pipeline::{CdcHandle, PipelineContext, SourceGroupSettings, WallClock};
use rand::rngs::StdRng;
use rand::{Rng, SeedableRng};
use serde_json::json;
use std::collections::BTreeSet;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};
use support::{Cluster, CoordStores, Mirror, T, diff};
use tokio::task::JoinHandle;

fn settings(c: &mut Cluster, lease_ttl: Duration) {
    let s = &mut c.settings;
    s.lease_ttl = lease_ttl;
    s.checkpoint_interval = Duration::from_millis(50);
    s.poll_interval = Duration::from_millis(5);
    s.control_poll = Duration::from_millis(10);
    s.switch.default = SourceGroupSettings {
        rewind: Duration::from_secs(3),
        max_transaction_duration: Duration::from_secs(2),
    };
}

/// Mirrored random changes (short transactions) until `stop`.
fn spawn_writer(m: Arc<Mirror>, stop: Arc<AtomicBool>, seed: u64) -> JoinHandle<()> {
    tokio::spawn(async move {
        let mut rng = StdRng::seed_from_u64(seed);
        let mut keys: BTreeSet<String> = (0..200).map(|i| format!("K{i:03}")).collect();
        let mut n = 0u32;
        while !stop.load(Ordering::SeqCst) {
            n += 1;
            let pick: Vec<String> = keys.iter().cloned().collect();
            let k = pick[rng.random_range(0..pick.len())].clone();
            match rng.random_range(0..10) {
                0..=3 => {
                    let nk = format!("W{n:05}");
                    m.insert(&nk, i64::from(n));
                    keys.insert(nk);
                }
                4..=6 => m.update(&k, &k, i64::from(n)),
                7 => {
                    let nk = format!("R{n:05}");
                    m.update(&k, &nk, i64::from(n));
                    keys.remove(&k);
                    keys.insert(nk);
                }
                8 if keys.len() > 50 => {
                    m.delete(&k);
                    keys.remove(&k);
                }
                _ => {
                    // Two changes in one transaction.
                    let tx = m.begin();
                    let nk = format!("X{n:05}");
                    m.tx_insert(&tx, &nk, 1);
                    m.tx_update(&tx, &k, &k, -i64::from(n));
                    tokio::time::sleep(Duration::from_millis(3)).await;
                    m.commit(tx);
                    keys.insert(nk);
                }
            }
            tokio::time::sleep(Duration::from_millis(2)).await;
        }
    })
}

fn spawn_owner(ctx: PipelineContext) -> JoinHandle<Result<StreamStats>> {
    tokio::spawn(async move {
        run_cdc_stream(
            &ctx,
            T,
            CdcStreamParams {
                poll_interval_ms: Some(5),
                ..Default::default()
            },
            1,
        )
        .await
    })
}

async fn wait_owner(ctx: &PipelineContext) -> Arc<CdcHandle> {
    // A deadline, not a tight count: a crashed owner's lease takes a TTL to hand over, and a
    // loaded host stretches every step.
    let deadline = Instant::now() + Duration::from_secs(120);
    while Instant::now() < deadline {
        if let Some(h) = ctx.stream(T) {
            return h;
        }
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    panic!("{} never owned the stream", ctx.worker_id);
}

async fn converge(c: &Cluster, src: &FakeOracle, within: Duration) {
    let start = Instant::now();
    loop {
        let d = diff(&src.rows(T), &c.raw_v());
        if d.is_empty() {
            return;
        }
        assert!(
            start.elapsed() < within,
            "raw_v did not converge: {} keys differ, e.g. {:?}",
            d.len(),
            &d[..d.len().min(8)]
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

async fn scenario(stores: CoordStores, lease_ttl: Duration) {
    let clock: Arc<dyn Clock> = Arc::new(WallClock);
    let m = Arc::new(Mirror::on(Arc::clone(&clock)));
    for i in 0..200 {
        m.insert(&format!("K{i:03}"), i);
    }
    let mut c = Cluster::new(Arc::clone(&clock), stores, vec![m.a.clone(), m.b.clone()]);
    settings(&mut c, lease_ttl);

    // w1 owns the stream; w2 only runs jobs.
    let w1 = c.worker("w1");
    let owner1 = spawn_owner(w1.clone());
    wait_owner(&w1).await;
    let stop = Arc::new(AtomicBool::new(false));
    let writer = spawn_writer(Arc::clone(&m), Arc::clone(&stop), 7);
    let w2 = c.worker("w2");

    let di = run_data_init(&w2, T, &DataInitParams::default(), 7)
        .await
        .unwrap();
    assert_eq!(di.target, "cdc");
    assert!(w2.stream(T).is_none(), "w2 never ran the stream");
    tokio::time::sleep(Duration::from_millis(300)).await;

    let sw = run_switch_source(
        &w2,
        T,
        &SwitchSourceParams {
            target_source: Some("MFGB".into()),
            ..Default::default()
        },
        8,
    )
    .await
    .unwrap();
    assert_eq!((sw.new_source.as_str(), sw.new_epoch), ("MFGB", 1));
    assert!(sw.coverage_ms.is_some(), "{sw:?}");
    let ctl = w2.control.load(T).await.unwrap();
    assert_eq!(ctl.epochs[&1].start_serial, sw.start_serial_hw + 1);
    let served = w1.stream(T).unwrap().stats().ops_run;
    assert_eq!(served, 1, "the owner ran the switch");

    // w1 crashes mid-stream: no checkpoint save, its lease is left to expire.
    tokio::time::sleep(Duration::from_millis(300)).await;
    w1.stream(T).unwrap().abandon().await;
    owner1.abort();

    // w3 starts with a fresh registry (as bootstrap leaves it: MFGA, default names).
    let w3 = c.worker("w3");
    assert_eq!(w3.table(T).unwrap().source, "MFGA");
    let e = w3.refresh_table(T).await.unwrap();
    assert_eq!(e.source, "MFGB");
    assert_eq!(e.epoch_start_serial, Some(sw.start_serial_hw + 1));
    let owner3 = spawn_owner(w3.clone());
    let h3 = wait_owner(&w3).await;
    tokio::time::sleep(Duration::from_millis(500)).await;
    stop.store(true, Ordering::SeqCst);
    writer.await.unwrap();
    converge(&c, &m.b, Duration::from_secs(30)).await;
    assert_eq!(m.a.rows(T), m.b.rows(T));
    assert_eq!(h3.lock().await.as_ref().map(|j| j.epoch()), Some(1));

    // Rename from w2 while w3 owns the stream (no more writes: FakeDoris keeps its schema).
    let r = run_rename_meta_columns(
        &w2,
        T,
        &RenameMetaColumnsParams {
            expected_version: 1,
            target: MetaRenameTarget::Changes(vec![MetaColumnRename {
                logical_key: MetaColumn::Seq,
                new_name: "chg_seq".into(),
            }]),
        },
        9,
    )
    .await
    .unwrap();
    assert!(r.stream_restarted);
    assert_eq!(c.admin.renames.lock().unwrap().len(), 1);
    assert_eq!(c.names.saved().len(), 1);
    let mut renamed = false;
    for _ in 0..400 {
        if let Some(j) = h3.lock().await.as_ref()
            && j.schema().meta.name(MetaColumn::Seq) == "chg_seq"
        {
            renamed = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    assert!(renamed, "the owner restarted the stream with the new names");
    // A retry of the same job after the rename was applied (the first attempt applied it but
    // the final hook failed) repairs the publication without running the DDL again.
    w2.control
        .update(T, |c| {
            let op = c.op_mut("rename-job-9").unwrap();
            op.state = dse_pipeline::control::OpState::Failed;
            op.result = None;
            op.error = Some("injected config publication failure".into());
            Ok(())
        })
        .await
        .unwrap();
    let retry = run_rename_meta_columns(
        &w2,
        T,
        &RenameMetaColumnsParams {
            expected_version: 1,
            target: MetaRenameTarget::Changes(vec![MetaColumnRename {
                logical_key: MetaColumn::Seq,
                new_name: "chg_seq".into(),
            }]),
        },
        9,
    )
    .await
    .unwrap();
    assert_eq!(retry.version, Some(2));
    assert!(retry.renamed.is_empty());
    assert_eq!(c.admin.renames.lock().unwrap().len(), 1);
    assert_eq!(c.names.saved().len(), 2);
    // A stale version is refused (the table is at 2 now), and nothing is renamed.
    let stale = run_rename_meta_columns(
        &w2,
        T,
        &serde_json::from_value::<RenameMetaColumnsParams>(json!({
            "expected_version": 1,
            "target": {"names": {"seq": "x_seq"}}
        }))
        .unwrap(),
        10,
    )
    .await;
    assert!(matches!(stale, Err(Error::Conflict)), "{stale:?}");
    assert_eq!(c.admin.renames.lock().unwrap().len(), 1);

    // w3 crashes too; w4 rebuilds everything from the shared state.
    h3.abandon().await;
    owner3.abort();
    let w4 = c.worker("w4");
    let e = w4.refresh_table(T).await.unwrap();
    assert_eq!(e.source, "MFGB");
    assert_eq!(e.meta_version, Some(2));
    assert_eq!(e.schema().meta.name(MetaColumn::Seq), "chg_seq");
    assert_eq!(e.epoch_start_serial, Some(sw.start_serial_hw + 1));
    assert_eq!(w4.checkpoint(T).await.unwrap().epoch, 1);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn workers_share_only_stores_local() {
    scenario(
        CoordStores::local(Arc::new(WallClock)),
        Duration::from_secs(2),
    )
    .await;
}

#[tokio::test]
async fn owner_observes_operator_pause_and_resume() {
    let clock = Arc::new(ManualClock::new(1_700_000_000_000));
    let oracle = FakeOracle::new("MFGA", clock.clone());
    let c = Cluster::new(
        clock.clone(),
        CoordStores::local(clock.clone()),
        vec![oracle.clone()],
    );
    let key = sync_table_config_key(T);
    let configured = c
        .stores
        .config
        .put(&key, None, json!({"paused": false}))
        .await
        .unwrap();
    let ctx = c.worker("owner");
    let stream = CdcHandle::start(&ctx, T, Default::default(), 1)
        .await
        .unwrap();
    assert_eq!(stream.step().await.unwrap(), CdcStepOutcome::Idle);

    let paused = c
        .stores
        .config
        .put(&key, Some(configured.version), json!({"paused": true}))
        .await
        .unwrap();
    oracle.insert(T, "held", 42).unwrap();
    assert_eq!(stream.step().await.unwrap(), CdcStepOutcome::Paused);
    assert!(ctx.pause.is_paused(T));
    assert!(c.raw_v().is_empty());
    assert_eq!(stream.lock().await.as_ref().unwrap().high_watermark(), 0);
    assert!(matches!(
        CdcHandle::start(&c.worker("other"), T, Default::default(), 2).await,
        Err(Error::Busy)
    ));

    c.stores
        .config
        .put(&key, Some(paused.version), json!({"paused": false}))
        .await
        .unwrap();
    assert!(matches!(
        stream.step().await.unwrap(),
        CdcStepOutcome::Processed { rows_logged: 1, .. }
    ));
    assert!(!ctx.pause.is_paused(T));
    assert_eq!(c.raw_v(), oracle.rows(T));
    stream.shutdown(&ctx).await.unwrap();
}

#[tokio::test]
async fn oom_pause_survives_takeover_and_resume_rereads_tail_and_holes() {
    let clock = Arc::new(ManualClock::new(1_700_000_000_000));
    let oracle = FakeOracle::new("MFGA", clock.clone());
    let mut c = Cluster::new(
        clock.clone(),
        CoordStores::local(clock.clone()),
        vec![oracle.clone()],
    );
    c.settings.batch_rows = 1;
    c.settings.oom_recovery.cooldown = Duration::from_secs(60);
    let key = sync_table_config_key(T);
    c.stores
        .config
        .put(&key, None, json!({"paused": false, "source": "MFGA"}))
        .await
        .unwrap();
    let owner = c.worker("owner");
    let stream = CdcHandle::start(&owner, T, Default::default(), 1)
        .await
        .unwrap();
    oracle.insert(T, "first", 1).unwrap();
    let tx = oracle.begin_tx(T);
    let late_serial = oracle.tx_insert(tx, "late", 2).unwrap();
    let saved_serial = oracle.insert(T, "third", 3).unwrap();
    assert!(matches!(
        stream.step().await.unwrap(),
        CdcStepOutcome::Processed {
            checkpoint_saved: true,
            ..
        }
    ));
    let saved = c.stores.state.load(T).await.unwrap().unwrap();
    assert_eq!(
        stream.lock().await.as_ref().unwrap().high_watermark(),
        saved_serial
    );
    assert_eq!(
        stream.lock().await.as_ref().unwrap().open_holes(),
        vec![(late_serial, late_serial)]
    );

    oracle.commit_tx(tx).unwrap();
    oracle.insert(T, "tail", 4).unwrap();
    c.doris.inject_oom_failures(4);
    for secs in [2, 4, 8] {
        assert_eq!(stream.step().await.unwrap(), CdcStepOutcome::RetryingOnOom);
        clock.advance(Duration::from_secs(secs));
    }
    assert_eq!(stream.step().await.unwrap(), CdcStepOutcome::PausedOnOom);
    assert!(owner.pause.is_paused(T));
    let buffered = stream.lock().await.as_ref().unwrap().pending_flush_delay();
    assert!(buffered.is_some());
    let paused = c.stores.config.get(&key).await.unwrap().unwrap();
    assert_eq!(paused.value["paused"], true);
    assert_eq!(paused.value["source"], "MFGA");
    assert_eq!(
        paused.value["oom_pause"],
        json!({"count": 1, "resume_at_ms": clock.now_ms() + 60_000})
    );
    assert_eq!(
        c.stores.state.load(T).await.unwrap().unwrap().state,
        saved.state
    );

    stream.abandon().await;
    clock.advance(c.settings.lease_ttl + Duration::from_secs(1));
    let replacement = c.worker("replacement");
    let stream = CdcHandle::start(&replacement, T, Default::default(), 2)
        .await
        .unwrap();
    assert!(!replacement.pause.is_paused(T));
    assert_eq!(stream.step().await.unwrap(), CdcStepOutcome::Paused);
    assert!(replacement.pause.is_paused(T));
    assert_eq!(
        stream.lock().await.as_ref().unwrap().pending_flush_delay(),
        None
    );
    assert_eq!(c.raw_v().len(), 2);
    assert_eq!(
        c.stores.state.load(T).await.unwrap().unwrap().state,
        saved.state
    );

    let remaining = paused.value["oom_pause"]["resume_at_ms"].as_u64().unwrap() - clock.now_ms();
    clock.advance(Duration::from_millis(remaining - 1));
    assert_eq!(stream.step().await.unwrap(), CdcStepOutcome::Paused);
    clock.advance(Duration::from_millis(1));
    assert!(matches!(
        stream.step().await.unwrap(),
        CdcStepOutcome::Processed { rows_logged: 2, .. }
    ));
    assert!(!replacement.pause.is_paused(T));
    let resumed = c.stores.config.get(&key).await.unwrap().unwrap();
    assert_eq!(resumed.value, json!({"paused": false, "source": "MFGA"}));
    assert_eq!(c.raw_v(), oracle.rows(T));
    assert!(
        stream
            .lock()
            .await
            .as_ref()
            .unwrap()
            .open_holes()
            .is_empty()
    );
    stream.shutdown(&replacement).await.unwrap();
}

/// Source whose split reads take `delay` (backlog reads in parallel are visible in time).
struct SlowSource {
    inner: Arc<FakeOracle>,
    delay: Duration,
}

#[async_trait::async_trait]
impl EngineSource for SlowSource {
    fn source_name(&self) -> &str {
        self.inner.source_name()
    }
    fn open_reader(&self) -> Box<dyn dse_core::traits::Source> {
        self.inner.open_reader()
    }
    async fn read_split_all(&self, split: &Split) -> Result<Vec<dse_core::RecordBatch>> {
        if split.id != 0 {
            tokio::time::sleep(self.delay).await;
        }
        self.inner.read_split_all(split).await
    }
    async fn max_serial_id(&self, t: &str) -> Result<Option<u64>> {
        self.inner.max_serial_id(t).await
    }
    async fn binary_search_serial_by_time(&self, t: &str, ms: i64) -> Result<Option<u64>> {
        self.inner.binary_search_serial_by_time(t, ms).await
    }
    async fn max_watermark(&self, t: &str) -> Result<Option<i64>> {
        self.inner.max_watermark(t).await
    }
    async fn plan_snapshot_splits(&self, j: u64, t: &str, n: usize) -> Result<Vec<Split>> {
        self.inner.plan_snapshot_splits(j, t, n).await
    }
    async fn reconcile_cdc_distinct_count(&self, t: &str, a: u64, b: u64) -> Result<u64> {
        self.inner.reconcile_cdc_distinct_count(t, a, b).await
    }
    fn current_time_ms(&self) -> i64 {
        self.inner.current_time_ms()
    }
}

// Measure only simulated I/O time. CPU load must not count against the overlap budget.
#[tokio::test(start_paused = true)]
async fn backlog_is_read_by_two_readers_from_a_private_queue() {
    let clock: Arc<dyn Clock> = Arc::new(WallClock);
    let m = Mirror::on(Arc::clone(&clock));
    for i in 0..600 {
        m.insert(&format!("B{i:04}"), i);
    }
    let mut c = Cluster::new(
        Arc::clone(&clock),
        CoordStores::local(Arc::clone(&clock)),
        vec![m.a.clone()],
    );
    c.settings.parallel_split_threshold = 50;
    c.settings.parallel_split_size = 25;
    c.settings.backlog_readers = 2;
    let w1 = c.worker("w1");
    let delay = Duration::from_millis(30);
    w1.add_source(Arc::new(SlowSource {
        inner: m.a.clone(),
        delay,
    }))
    .unwrap();
    let h = CdcHandle::start(&w1, T, CdcStreamParams::default(), 1)
        .await
        .unwrap();
    let t = tokio::time::Instant::now();
    let mut rounds = 0;
    for _ in 0..100 {
        match h.step().await.unwrap() {
            CdcStepOutcome::Idle => break,
            CdcStepOutcome::EnqueuedBacklogSplits(_) => rounds += 1,
            _ => {}
        }
    }
    let elapsed = t.elapsed();
    let stats = h.stats();
    let splits: u64 = stats.backlog_splits.values().sum();
    assert_eq!(rounds, 1, "{stats:?}");
    assert_eq!(splits, 24, "{stats:?}");
    assert_eq!(
        stats.backlog_splits.len(),
        2,
        "both readers worked: {stats:?}"
    );
    assert!(stats.backlog_splits.values().all(|n| *n > 0), "{stats:?}");
    // 24 reads of 30 ms one after another would take 720 ms.
    assert!(
        elapsed < delay * 24 * 3 / 4,
        "reads did not overlap: {elapsed:?} for {splits} splits"
    );
    assert_eq!(diff(&m.a.rows(T), &c.raw_v()), Vec::<String>::new());
    // Nothing went to the shared work queue other job kinds lease from.
    let shared = c.stores.inspector.as_ref().unwrap();
    assert!(shared.list_work_items(0).await.unwrap().is_empty());
    h.shutdown(&w1).await.unwrap();
}

#[cfg(feature = "it")]
mod pg {
    use super::*;
    use dse_coord_pg::PgCoord;
    use dse_state_pg::PgStateStore;
    use sqlx::postgres::PgPoolOptions;

    /// A random `dse_it_*` schema on `DSE_PG_URL`, dropped afterwards.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn workers_share_only_stores_postgres() {
        let Ok(url) = std::env::var("DSE_PG_URL") else {
            assert!(
                std::env::var("DSE_IT_REQUIRED").as_deref() != Ok("1"),
                "DSE_PG_URL must be set when DSE_IT_REQUIRED=1"
            );
            eprintln!("skipping: DSE_PG_URL is unset");
            return;
        };
        let schema = format!("dse_it_{}", uuid::Uuid::new_v4().simple());
        let admin = PgPoolOptions::new()
            .max_connections(1)
            .connect(&url)
            .await
            .unwrap();
        sqlx::query(&format!("CREATE SCHEMA {schema}"))
            .execute(&admin)
            .await
            .unwrap();
        let path = schema.clone();
        let pool = PgPoolOptions::new()
            .max_connections(16)
            .after_connect(move |conn, _| {
                let sql = format!("SET search_path TO {path}");
                Box::pin(async move {
                    sqlx::query(&sql).execute(conn).await?;
                    Ok(())
                })
            })
            .connect(&url)
            .await
            .unwrap();
        let coord = Arc::new(PgCoord::new(pool.clone()).await.unwrap());
        let state = Arc::new(PgStateStore::new(pool.clone()).await.unwrap());
        let stores = CoordStores {
            leases: coord.clone(),
            state,
            limiter: coord.clone(),
            config: coord,
            inspector: None,
        };
        // In a task so a failed assertion still drops the schema.
        // The lease TTL follows the observed store latency: renewals run every TTL/3 and each
        // is a few round trips, so on a loaded host a fixed short TTL can lapse under a live owner
        // (and DataInit then finds no owner). 40 round trips of headroom, clamped to 4..=6 s: short enough that the
        // abandoned-owner takeover does not burn 10..20 s, long enough not to lapse under a
        // live owner on a loaded host.
        let t = Instant::now();
        for _ in 0..5 {
            sqlx::query("SELECT 1").execute(&pool).await.unwrap();
        }
        let rtt = t.elapsed() / 5;
        let ttl = (rtt * 40).clamp(Duration::from_secs(4), Duration::from_secs(6));
        eprintln!("pg round trip {rtt:?}, lease ttl {ttl:?}");
        let res = tokio::spawn(scenario(stores, ttl)).await;
        pool.close().await;
        sqlx::query(&format!("DROP SCHEMA {schema} CASCADE"))
            .execute(&admin)
            .await
            .unwrap();
        admin.close().await;
        res.unwrap();
    }
}

struct WaitingLog {
    hint: Duration,
    inner: Arc<dyn dse_engine::LogSink>,
    waiting: tokio::sync::Notify,
    visible: tokio::sync::Notify,
}

#[async_trait::async_trait]
impl dse_engine::LogSink for WaitingLog {
    fn flush_interval_hint(&self) -> Duration {
        self.hint
    }
    async fn write_log(&self, batch: &dse_engine::LogBatch) -> Result<dse_engine::LogWriteReceipt> {
        let receipt = self.inner.write_log(batch).await?;
        self.waiting.notify_one();
        self.visible.notified().await;
        Ok(receipt)
    }
    async fn max_batch_id(&self, table: &str) -> Result<u64> {
        self.inner.max_batch_id(table).await
    }
    async fn max_serial_for_epoch(&self, table: &str, epoch: u32) -> Result<u64> {
        self.inner.max_serial_for_epoch(table, epoch).await
    }
    async fn batch_ids_since(&self, table: &str, since_ms: i64) -> Result<Vec<u64>> {
        self.inner.batch_ids_since(table, since_ms).await
    }

    async fn log_rowids_in_range(
        &self,
        table: &str,
        epoch: u32,
        lo_created_at_exclusive_micros: i64,
        hi_inclusive_micros: i64,
        limit: usize,
    ) -> Result<Vec<String>> {
        self.inner
            .log_rowids_in_range(
                table,
                epoch,
                lo_created_at_exclusive_micros,
                hi_inclusive_micros,
                limit,
            )
            .await
    }
}

#[tokio::test]
async fn stream_renews_while_job_locked_beyond_ttl() {
    let clock: Arc<dyn Clock> = Arc::new(WallClock);
    let m = Mirror::on(clock.clone());
    let mut c = Cluster::new(
        clock.clone(),
        CoordStores::local(clock),
        vec![m.a.clone(), m.b.clone()],
    );
    c.settings.lease_ttl = Duration::from_millis(300);
    m.insert("pending", 1);
    let mut owner = c.worker("owner");
    let log = Arc::new(WaitingLog {
        hint: Duration::ZERO,
        inner: owner.sinks.log.clone(),
        waiting: Default::default(),
        visible: Default::default(),
    });
    owner.sinks.log = log.clone();
    let other = c.worker("other");
    let h = CdcHandle::start(&owner, T, Default::default(), 1)
        .await
        .unwrap();
    let stream = h.clone();
    let step = tokio::spawn(async move { stream.step().await });
    tokio::time::timeout(Duration::from_secs(2), log.waiting.notified())
        .await
        .unwrap();
    // DataInit on a different worker can drain all slots during log publication.
    let swap = other
        .write_gate
        .acquire_exclusive(T, "other", Duration::ZERO, Duration::ZERO)
        .await
        .unwrap();
    tokio::time::sleep(Duration::from_millis(750)).await;
    assert!(matches!(
        CdcHandle::start(&other, T, Default::default(), 2).await,
        Err(Error::Busy)
    ));
    assert!(!swap.is_lost());
    swap.release().await.unwrap();
    log.visible.notify_one();
    assert!(matches!(
        step.await.unwrap().unwrap(),
        CdcStepOutcome::Processed {
            applied_to_raw: true,
            ..
        }
    ));
    h.abandon().await;
    tokio::time::sleep(Duration::from_millis(400)).await;
    assert!(
        CdcHandle::start(&other, T, Default::default(), 2)
            .await
            .is_ok()
    );
}

#[tokio::test]
async fn slow_publication_counts_toward_the_next_flush_interval() {
    let clock = Arc::new(dse_engine::ManualClock::new(1_700_000_000_000));
    let m = Mirror::on(clock.clone());
    let c = Cluster::new(
        clock.clone(),
        CoordStores::local(clock.clone()),
        vec![m.a.clone(), m.b.clone()],
    );
    let mut ctx = c.worker("owner");
    let interval = Duration::from_secs(2);
    let log = Arc::new(WaitingLog {
        hint: interval,
        inner: ctx.sinks.log.clone(),
        waiting: Default::default(),
        visible: Default::default(),
    });
    ctx.sinks.log = log.clone();
    let h = CdcHandle::start(&ctx, T, Default::default(), 1)
        .await
        .unwrap();
    m.insert("first", 1);
    clock.advance(Duration::from_millis(1500));
    assert!(matches!(h.step().await.unwrap(), CdcStepOutcome::Idle));
    assert_eq!(
        h.lock().await.as_ref().unwrap().pending_flush_delay(),
        Some(Duration::from_millis(500))
    );
    clock.advance(Duration::from_millis(500));
    let stream = h.clone();
    let step = tokio::spawn(async move { stream.step().await });
    tokio::time::timeout(Duration::from_secs(2), log.waiting.notified())
        .await
        .unwrap();
    clock.advance(interval);
    log.visible.notify_one();
    step.await.unwrap().unwrap();
    m.insert("second", 2);
    log.visible.notify_one();
    assert!(matches!(
        h.step().await.unwrap(),
        CdcStepOutcome::Processed { rows_logged: 1, .. }
    ));
    h.shutdown(&ctx).await.unwrap();
}
