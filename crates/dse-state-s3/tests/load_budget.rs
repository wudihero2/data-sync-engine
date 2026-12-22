//! Tier 0 S3/MinIO load budgets (see "Backend load budgets" in `docs/testing.md`). Every test
//! runs on Tokio virtual time (`start_paused`) against the in-memory OpenDAL backend wrapped in
//! [`CountingLayer`], so simulated minutes cost milliseconds of wall time.
use dse_core::traits::{Checkpoint, ConfigStore, StateStore};
use dse_state_s3::counting::{CountingLayer, ObjectOp};
use dse_state_s3::{S3ConfigStore, S3MetaStore, S3StateStore};
use opendal::{Operator, services};
use serde_json::json;
use std::collections::BTreeSet;
use std::sync::Arc;
use std::time::Duration;
use tokio::time::Instant;

/// Default CDC checkpoint interval (`PipelineSettings::checkpoint_interval`).
const CHECKPOINT_EVERY: Duration = Duration::from_secs(5);
/// Simulated run length.
const RUN: Duration = Duration::from_secs(180);

fn counted() -> (Operator, CountingLayer) {
    let counts = CountingLayer::default();
    let op = Operator::new(services::Memory::default())
        .unwrap()
        .layer(counts.clone());
    (op, counts)
}

fn cp(table: &str, token: u64, hw: u64) -> Checkpoint {
    Checkpoint {
        table: table.into(),
        token,
        state: json!({ "hw": hw }),
    }
}

/// `tables` CDC streams, each loading its checkpoint once at takeover and saving every
/// [`CHECKPOINT_EVERY`] for [`RUN`]. Returns requests per simulated second by kind.
async fn checkpoint_cluster(tables: usize) -> (CountingLayer, f64) {
    let (op, counts) = counted();
    let store = Arc::new(S3StateStore::new(op));
    let started = Instant::now();
    let mut tasks = Vec::new();
    for t in 0..tables {
        let store = Arc::clone(&store);
        tasks.push(tokio::spawn(async move {
            let table = format!("t{t:04}");
            store.load(&table).await.unwrap();
            let mut tick = tokio::time::interval(CHECKPOINT_EVERY);
            let mut hw = 0;
            while started.elapsed() < RUN {
                tick.tick().await;
                hw += 1;
                store.save_batch(&[cp(&table, 7, hw)]).await.unwrap();
            }
        }));
    }
    for t in tasks {
        t.await.unwrap();
    }
    let secs = started.elapsed().as_secs_f64();
    (counts, secs)
}

/// Budget for S3 checkpoints: per save one LIST, one PUT and at most one DELETE (retention);
/// per load one LIST and one GET. With `T` tables saving every 5 s that is at most `0.6·T`
/// requests/s, independent of the number of workers.
#[tokio::test(start_paused = true)]
async fn checkpoint_requests_stay_within_per_table_budget_and_scale_linearly() {
    let mut rates = Vec::new();
    for tables in [50usize, 100] {
        let (counts, secs) = checkpoint_cluster(tables).await;
        let saves_per_table = (RUN.as_secs() / CHECKPOINT_EVERY.as_secs()) as f64 + 1.0;
        let saves = tables as f64 * saves_per_table;
        let loads = tables as f64;
        let get = counts.get(ObjectOp::Get) as f64;
        let put = counts.get(ObjectOp::Put) as f64;
        let list = counts.get(ObjectOp::List) as f64;
        let delete = counts.get(ObjectOp::Delete) as f64;
        assert!(put <= saves, "one PUT per save: {put} > {saves}");
        assert!(list <= saves + loads, "one LIST per save or load: {list}");
        assert!(delete <= saves, "at most one DELETE per save: {delete}");
        assert!(get <= loads, "GET only on load, never per save: {get}");
        assert_eq!(
            counts.get(ObjectOp::Head),
            0,
            "no HEAD on the checkpoint path"
        );
        let rate = counts.total() as f64 / secs;
        let budget = 0.6 * tables as f64 + 2.0 * loads / secs;
        assert!(
            rate <= budget,
            "{tables} tables: {rate:.1} req/s over budget {budget:.1} ({:?})",
            counts.snapshot()
        );
        rates.push(rate);
    }
    let growth = rates[1] / rates[0];
    assert!(
        growth <= 2.2,
        "doubling tables must at most double S3 checkpoint load, got ×{growth:.2}"
    );
}

/// Config-version polling costs exactly one GET per poll and never a LIST, so a watcher at the
/// default 200 ms control-poll interval stays at 5 GET/s per worker.
#[tokio::test(start_paused = true)]
async fn config_version_poll_is_one_get_per_interval() {
    let (op, counts) = counted();
    let meta = S3MetaStore::new(op);
    let config: S3ConfigStore = meta.config_store();
    config.put("k", None, json!(1)).await.unwrap();
    counts.reset();
    let poll = Duration::from_millis(200);
    let started = Instant::now();
    let watched = tokio::time::timeout(Duration::from_secs(60), config.watch(1, poll)).await;
    assert!(watched.is_err(), "nothing changed, watch keeps polling");
    let secs = started.elapsed().as_secs_f64();
    let gets = counts.get(ObjectOp::Get) as f64;
    assert!(
        gets <= secs / poll.as_secs_f64() + 1.0,
        "{gets} GETs in {secs} s"
    );
    assert_eq!(counts.get(ObjectOp::List), 0);
    assert_eq!(counts.get(ObjectOp::Put), 0);
}

/// A 60 s outage. Each of 20 pods (own store, as in production) saves one checkpoint every
/// 5 s and, like the CDC loop, simply tries again at its next interval after an error. The
/// store's retry layer must cap each call at 4 attempts with exponential backoff, keep the
/// outage request rate below the healthy rate (no retry storm), and add jitter so the pods'
/// retries do not land on the same instant.
#[tokio::test(start_paused = true)]
async fn outage_retries_back_off_with_jitter_and_stay_below_healthy_rate() {
    const PODS: usize = 20;
    const OUTAGE: Duration = Duration::from_secs(60);
    let (op, counts) = counted();
    counts.fail(true);
    let started = Instant::now();
    let mut tasks = Vec::new();
    for p in 0..PODS {
        let store = S3StateStore::new(op.clone());
        tasks.push(tokio::spawn(async move {
            let table = format!("t{p:02}");
            let mut calls = 0u64;
            while started.elapsed() < OUTAGE {
                calls += 1;
                assert!(store.save_batch(&[cp(&table, 1, calls)]).await.is_err());
                tokio::time::sleep(CHECKPOINT_EVERY).await;
            }
            calls
        }));
    }
    let mut calls = 0;
    for t in tasks {
        calls += t.await.unwrap();
    }
    let attempts = counts.total();
    // The first request of every save (LIST) fails, so it is the only kind attempted.
    assert_eq!(attempts, counts.get(ObjectOp::List));
    assert!(
        attempts <= 4 * calls,
        "at most 4 attempts per call: {attempts} attempts for {calls} calls"
    );
    let elapsed = started.elapsed().as_secs_f64();
    let outage_rate = attempts as f64 / elapsed;
    let healthy_rate = 0.6 * PODS as f64;
    assert!(
        outage_rate <= healthy_rate,
        "outage {outage_rate:.1} req/s must stay below healthy {healthy_rate:.1} req/s"
    );
    // Backoff: per pod the gaps between consecutive attempts within one call grow, so the
    // first-call attempts of all pods span at least 1 + 2 + 4 s.
    let log = counts.attempts();
    let first = log.first().unwrap().1;
    let last_first_call = log
        .iter()
        .filter(|(_, at)| at.duration_since(first) < Duration::from_secs(16))
        .map(|(_, at)| at.duration_since(first))
        .max()
        .unwrap();
    assert!(
        last_first_call >= Duration::from_secs(7),
        "retries must back off (1 s, 2 s, 4 s), last at {last_first_call:?}"
    );
    // Jitter: the 20 pods start together, so without jitter all first retries share one instant.
    let first_retries: BTreeSet<Duration> = log
        .iter()
        .map(|(_, at)| at.duration_since(first))
        .filter(|d| *d > Duration::ZERO && *d < Duration::from_secs(3))
        .collect();
    assert!(
        first_retries.len() >= PODS / 2,
        "retries must be jittered, saw {} distinct first-retry instants",
        first_retries.len()
    );
    // Recovery: after the outage the next save succeeds with the normal per-save cost.
    counts.fail(false);
    counts.reset();
    let store = S3StateStore::new(op);
    store.save_batch(&[cp("t00", 1, 999)]).await.unwrap();
    assert!(counts.total() <= 3, "{:?}", counts.snapshot());
}

/// Saving does not LIST each time: 1000 saves of one table cost one LIST per
/// `RELIST_EVERY_SAVES` (256) plus the first, retention still holds, and a restarted store
/// (cold cache) loads the latest checkpoint and continues the sequence without a clash.
#[tokio::test(start_paused = true)]
async fn thousand_saves_issue_few_lists_and_restart_recovers_latest() {
    let (op, counts) = counted();
    let store = S3StateStore::new(op.clone());
    for hw in 1..=1000 {
        store.save_batch(&[cp("t", 7, hw)]).await.unwrap();
    }
    let lists = counts.get(ObjectOp::List);
    assert!(lists <= 5, "1000 saves issued {lists} LISTs");
    assert_eq!(counts.get(ObjectOp::Put), 1000);
    // Retention (default keep = 10) is unchanged: at most 10 objects remain.
    let left = op.list("checkpoints/t/").await.unwrap().len();
    assert!(left <= 10, "{left} objects left");

    // Restart: a fresh store lists once, reads the latest, and its next save wins.
    let restarted = S3StateStore::new(op.clone());
    let latest = restarted.load("t").await.unwrap().unwrap();
    assert_eq!((latest.token, latest.state), (7, json!({ "hw": 1000 })));
    restarted.save_batch(&[cp("t", 7, 1001)]).await.unwrap();
    // A new owner (higher token) and the stale old owner coexist: load sees the new owner.
    let new_owner = S3StateStore::new(op.clone());
    new_owner.save_batch(&[cp("t", 8, 1)]).await.unwrap();
    // `store` still caches the pre-restart view: its next sequence collides with the restarted
    // writer's object (same token = unsupported concurrency), which the conditional create
    // reports as Conflict; the cache is dropped and the retry re-lists and succeeds.
    assert!(matches!(
        store.save_batch(&[cp("t", 7, 1002)]).await,
        Err(dse_core::Error::Conflict)
    ));
    store.save_batch(&[cp("t", 7, 1002)]).await.unwrap();
    let latest = restarted.load("t").await.unwrap().unwrap();
    assert_eq!((latest.token, latest.state), (8, json!({ "hw": 1 })));
}
