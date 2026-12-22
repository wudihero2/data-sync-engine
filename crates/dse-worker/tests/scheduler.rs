//! Multi-worker leaderless scheduler tests on `Local` and `PgCoord`:
//! - Exact deduplication across concurrent workers via `TriggerDedup`
//! - Pause / resume behaviour (no backlog replay after pause)
//! - Forward clock jumps under both `MisfirePolicy::Skip` and `MisfirePolicy::RunOnce`
//! - Backward clock jumps (no duplicate fires)
//! - DST spring-forward gap (`America/Los_Angeles`, 2026-03-08 02:30 -> 10:00Z)

use chrono::{DateTime, Utc};
use dse_coord_k8s::QueueReconciler;
use dse_coord_local::Local;
use dse_core::schedule::MisfirePolicy;
use dse_core::traits::{Lease, LeasedSplit, RuntimeInspector, WorkQueue};
use dse_core::{Error, Result, Split};
use dse_jobs::JobSpec;
use dse_server::{ConfigRepo, ScheduleConfig};
use dse_worker::runtime::CdcTableReconciler;
use dse_worker::{LeaderlessScheduler, SchedulerConfig};
use std::collections::BTreeSet;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

fn utc(s: &str) -> DateTime<Utc> {
    s.parse().expect("valid RFC3339 UTC timestamp")
}

fn make_schedule(
    name: &str,
    table: &str,
    cron: &str,
    tz: &str,
    misfire: &str,
    paused: bool,
) -> ScheduleConfig {
    ScheduleConfig {
        name: name.into(),
        sync_table: Some(table.into()),
        job_kind: "dq".into(),
        cron: cron.into(),
        timezone: tz.into(),
        misfire_policy: misfire.into(),
        overlap_policy: "skip".into(),
        paused,
        params: None,
    }
}

struct InterruptedEnqueue {
    local: Arc<Local>,
    fail: AtomicBool,
}

#[async_trait::async_trait]
impl WorkQueue for InterruptedEnqueue {
    async fn enqueue(&self, split: Split) -> Result<()> {
        if self.fail.swap(false, Ordering::SeqCst) {
            return Err(Error::Backend("injected enqueue interruption".into()));
        }
        self.local.enqueue(split).await
    }

    async fn lease(&self, worker: &str, n: usize, ttl: Duration) -> Result<Vec<LeasedSplit>> {
        self.local.lease(worker, n, ttl).await
    }

    async fn renew(&self, l: &Lease, ttl: Duration) -> Result<()> {
        WorkQueue::renew(self.local.as_ref(), l, ttl).await
    }

    async fn complete(&self, l: &Lease) -> Result<()> {
        self.local.complete(l).await
    }

    async fn fail(&self, l: &Lease, retryable: bool) -> Result<()> {
        self.local.fail(l, retryable).await
    }
}

#[tokio::test]
async fn restart_catches_up_after_an_unfinished_enqueue_once() {
    let local = Arc::new(Local::default());
    let repo = ConfigRepo::new(local.clone());
    repo.put_schedule(
        make_schedule("lots", "lot_hist", "*/5 * * * *", "UTC", "run_once", false),
        None,
    )
    .await
    .unwrap();
    let failed_queue = Arc::new(InterruptedEnqueue {
        local: local.clone(),
        fail: AtomicBool::new(true),
    });
    let first = LeaderlessScheduler::new(
        repo.clone(),
        local.clone(),
        failed_queue,
        SchedulerConfig::default(),
    );
    first
        .evaluate_at(utc("2026-03-08T00:04:59Z"))
        .await
        .unwrap();
    assert!(matches!(
        first.evaluate_at(utc("2026-03-08T00:05:00Z")).await,
        Err(Error::Backend(_))
    ));
    drop(first);

    let restart = || {
        LeaderlessScheduler::new(
            repo.clone(),
            local.clone(),
            local.clone(),
            SchedulerConfig::default(),
        )
    };
    let now = utc("2026-03-08T00:06:00Z");
    let fired = restart().evaluate_at(now).await.unwrap();
    assert_eq!(fired.claimed_fires.len(), 1);
    assert_eq!(fired.claimed_fires[0].1, utc("2026-03-08T00:05:00Z"));
    assert!(
        restart()
            .evaluate_at(now)
            .await
            .unwrap()
            .claimed_fires
            .is_empty()
    );
    assert_eq!(
        local
            .lease("worker", 10, Duration::from_secs(10))
            .await
            .unwrap()
            .len(),
        1
    );
}

#[tokio::test]
async fn leader_takeover_restores_a_paused_cdc_stream_with_an_enabled_schedule() {
    let repo = ConfigRepo::new(Arc::new(Local::default()));
    repo.put_table(
        serde_json::from_value(serde_json::json!({
            "name": "lot_hist",
            "source": "mfga",
            "mode": "cdc",
            "src_table": "MFGA.LOT_HIST",
            "cdc_table": "MFGA.LOT_HIST_CDC",
            "uk_cols": ["LOT_ID"],
            "group_commit": "off",
            "two_phase_commit": false,
            "paused": true
        }))
        .unwrap(),
        None,
    )
    .await
    .unwrap();
    let mut schedule = make_schedule("lots", "lot_hist", "*/5 * * * *", "UTC", "skip", false);
    schedule.job_kind = "cdc_stream".into();
    let mut schedule = repo.put_schedule(schedule, None).await.unwrap();
    let reconciler = CdcTableReconciler::new(repo.clone());

    let desired = reconciler.desired(1).await.unwrap();
    assert_eq!(desired.len(), 1);
    assert_eq!(desired[0].0, "lot_hist");
    assert_eq!(reconciler.slot(&desired[0].1).as_deref(), Some("lot_hist"));

    schedule.item.paused = true;
    repo.put_schedule(schedule.item, Some(schedule.version))
        .await
        .unwrap();
    assert!(reconciler.desired(2).await.unwrap().is_empty());
}

async fn run_concurrent_eval(
    schedulers: &[LeaderlessScheduler],
    now: DateTime<Utc>,
) -> Vec<(String, DateTime<Utc>, u64)> {
    let mut handles = Vec::with_capacity(schedulers.len());
    for s in schedulers {
        let s = s.clone();
        handles.push(tokio::spawn(
            async move { s.evaluate_at(now).await.unwrap() },
        ));
    }
    let mut claimed = Vec::new();
    for h in handles {
        claimed.extend(h.await.unwrap().claimed_fires);
    }
    claimed
}

async fn exercise_scheduler_scenarios(
    config_repo: ConfigRepo,
    schedulers: Vec<LeaderlessScheduler>,
    inspector: Arc<dyn RuntimeInspector>,
) {
    // 1. Normal schedule + 3 concurrent workers -> exactly 1 fire per tick, zero duplicates
    let s1 = config_repo
        .put_schedule(
            make_schedule("dq_5m", "lot_hist", "*/5 * * * *", "UTC", "run_once", false),
            None,
        )
        .await
        .unwrap();

    for sc in &schedulers {
        sc.seed_cursor("dq_5m", utc("2026-03-08T00:00:00Z")).await;
    }

    let c1 = run_concurrent_eval(&schedulers, utc("2026-03-08T00:05:00Z")).await;
    assert_eq!(c1.len(), 1, "exactly one worker must claim 00:05Z");
    assert_eq!(c1[0].1, utc("2026-03-08T00:05:00Z"));

    // Backward clock jump (NTP step back to 00:04:00Z) -> zero duplicate fires
    let back = run_concurrent_eval(&schedulers, utc("2026-03-08T00:04:00Z")).await;
    assert!(back.is_empty(), "backward clock jump must not re-fire");

    // 2. Pause honours paused flag and does not replay backlog after resume
    let mut paused_cfg = s1.item.clone();
    paused_cfg.paused = true;
    let s1_paused = config_repo
        .put_schedule(paused_cfg, Some(s1.version))
        .await
        .unwrap();
    let during_pause = run_concurrent_eval(&schedulers, utc("2026-03-08T00:20:00Z")).await;
    assert!(during_pause.is_empty(), "paused schedule must not fire");

    let mut resumed_cfg = s1_paused.item.clone();
    resumed_cfg.paused = false;
    config_repo
        .put_schedule(resumed_cfg, Some(s1_paused.version))
        .await
        .unwrap();
    // At 00:21Z (not a 5m boundary, and cursor advanced to 00:20Z during pause) -> 0 fires
    let after_resume_idle = run_concurrent_eval(&schedulers, utc("2026-03-08T00:21:00Z")).await;
    assert!(
        after_resume_idle.is_empty(),
        "resuming must not replay paused backlog"
    );
    // Next boundary 00:25Z fires once
    let after_resume_fire = run_concurrent_eval(&schedulers, utc("2026-03-08T00:25:00Z")).await;
    assert_eq!(after_resume_fire.len(), 1);
    assert_eq!(after_resume_fire[0].1, utc("2026-03-08T00:25:00Z"));

    // 3. Forward clock jump (skip 3 fires: 00:30, 00:35, 00:40 -> now = 00:42:00Z):
    //    - dq_5m (run_once) coalesces into ONE catch-up fire at 00:40:00Z
    //    - dq_skip (skip) drops all 3 missed fires (0 fires)
    config_repo
        .put_schedule(
            make_schedule("dq_skip", "lot_hist", "*/5 * * * *", "UTC", "skip", false),
            None,
        )
        .await
        .unwrap();
    for sc in &schedulers {
        sc.seed_cursor("dq_skip", utc("2026-03-08T00:25:00Z")).await;
    }

    let jumped = run_concurrent_eval(&schedulers, utc("2026-03-08T00:42:00Z")).await;
    let dq_5m_fires: Vec<_> = jumped.iter().filter(|(n, _, _)| n == "dq_5m").collect();
    let dq_skip_fires: Vec<_> = jumped.iter().filter(|(n, _, _)| n == "dq_skip").collect();
    assert_eq!(
        dq_5m_fires.len(),
        1,
        "run_once misfire policy must catch up exactly once across all workers"
    );
    assert_eq!(dq_5m_fires[0].1, utc("2026-03-08T00:40:00Z"));
    assert!(
        dq_skip_fires.is_empty(),
        "skip misfire policy must drop missed fires older than misfire_grace"
    );

    // 4. DST spring-forward gap (America/Los_Angeles 2026-03-08: 02:00 PST jumps to 03:00 PDT = 10:00Z).
    //    Cron `30 2 * * *` must fire ONCE at 10:00:00Z with no lost or duplicated fire.
    config_repo
        .put_schedule(
            make_schedule(
                "dst_spring",
                "lot_hist",
                "30 2 * * *",
                "America/Los_Angeles",
                "run_once",
                false,
            ),
            None,
        )
        .await
        .unwrap();
    for sc in &schedulers {
        sc.seed_cursor("dst_spring", utc("2026-03-08T08:00:00Z"))
            .await;
    }

    // Before the gap completes (09:59Z) -> no dst_spring fire
    let pre_dst = run_concurrent_eval(&schedulers, utc("2026-03-08T09:59:00Z")).await;
    assert!(!pre_dst.iter().any(|(n, _, _)| n == "dst_spring"));

    // At 10:00:02Z (within 5s grace of 10:00:00Z) -> exactly 1 fire at 10:00:00Z
    let at_dst = run_concurrent_eval(&schedulers, utc("2026-03-08T10:00:02Z")).await;
    let dst_fires: Vec<_> = at_dst
        .iter()
        .filter(|(n, _, _)| n == "dst_spring")
        .collect();
    assert_eq!(dst_fires.len(), 1, "DST spring-forward must fire once");
    assert_eq!(dst_fires[0].1, utc("2026-03-08T10:00:00Z"));

    // Re-evaluating at 10:05:00Z must NOT duplicate the DST fire
    let post_dst = run_concurrent_eval(&schedulers, utc("2026-03-08T10:05:00Z")).await;
    assert!(!post_dst.iter().any(|(n, _, _)| n == "dst_spring"));

    // Verify all enqueued work items decode cleanly as unique JobSpec::Dq specs
    let items = inspector.list_work_items(200).await.unwrap();
    let mut seen_ids = BTreeSet::new();
    let mut dst_count = 0usize;
    for it in &items {
        assert!(
            seen_ids.insert(it.split.id),
            "duplicate split id in WorkQueue"
        );
        let spec = JobSpec::from_split(&it.split)
            .expect("scheduled split must carry JobSpec")
            .unwrap();
        assert_eq!(spec.kind_name(), "dq");
        if spec.schedule_name.as_deref() == Some("dst_spring") {
            dst_count += 1;
        }
    }
    assert_eq!(dst_count, 1);
}

#[tokio::test]
async fn multi_worker_local_scheduler_dedups_fires_handles_pause_resume_clock_jumps_and_dst_gap() {
    let local = Arc::new(Local::default());
    let repo = ConfigRepo::new(Arc::clone(&local) as _);
    let cfg = SchedulerConfig {
        tick_interval: Duration::from_secs(1),
        misfire_grace: Duration::from_secs(5),
        lookback_window: Duration::from_secs(3600),
        default_misfire_policy: MisfirePolicy::RunOnce,
    };
    let schedulers = (0..3)
        .map(|_| {
            LeaderlessScheduler::new(
                repo.clone(),
                Arc::clone(&local) as _,
                Arc::clone(&local) as _,
                cfg.clone(),
            )
        })
        .collect();

    exercise_scheduler_scenarios(repo, schedulers, local).await;
}

#[cfg(feature = "it")]
#[tokio::test]
async fn multi_worker_pg_scheduler_dedups_across_workers_clock_jumps_and_dst_gap() {
    use dse_coord_pg::PgCoord;
    use sqlx::postgres::PgPoolOptions;
    use std::time::{SystemTime, UNIX_EPOCH};

    let url = match std::env::var("DSE_PG_URL") {
        Ok(u) if !u.trim().is_empty() => u,
        _ => {
            if std::env::var("DSE_IT_REQUIRED").as_deref() == Ok("1") {
                panic!("DSE_PG_URL must be set when DSE_IT_REQUIRED=1");
            }
            return;
        }
    };

    let admin = PgPoolOptions::new()
        .max_connections(2)
        .connect(&url)
        .await
        .expect("connect PG admin");
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    let schema = format!("dse_it_sch_{}_{}", std::process::id(), nanos);
    sqlx::query(&format!("CREATE SCHEMA {schema}"))
        .execute(&admin)
        .await
        .expect("create random scheduler IT schema");

    let search_schema = schema.clone();
    let pool = PgPoolOptions::new()
        .max_connections(10)
        .after_connect(move |conn, _| {
            let sql = format!("SET search_path TO {search_schema}");
            Box::pin(async move {
                sqlx::query(&sql).execute(conn).await?;
                Ok(())
            })
        })
        .connect(&url)
        .await
        .expect("connect schema-scoped PG pool");

    let coord = Arc::new(PgCoord::new(pool.clone()).await.unwrap());
    let repo = ConfigRepo::new(Arc::clone(&coord) as _);
    let cfg = SchedulerConfig {
        tick_interval: Duration::from_secs(1),
        misfire_grace: Duration::from_secs(5),
        lookback_window: Duration::from_secs(3600),
        default_misfire_policy: MisfirePolicy::RunOnce,
    };
    let schedulers = (0..3)
        .map(|_| {
            LeaderlessScheduler::new(
                repo.clone(),
                Arc::clone(&coord) as _,
                Arc::clone(&coord) as _,
                cfg.clone(),
            )
        })
        .collect();

    exercise_scheduler_scenarios(repo, schedulers, coord).await;

    pool.close().await;
    sqlx::query(&format!("DROP SCHEMA IF EXISTS {schema} CASCADE"))
        .execute(&admin)
        .await
        .expect("drop random scheduler IT schema");
    admin.close().await;
}

/// ConfigStore that counts `put` calls.
struct CountingConfig {
    inner: Arc<Local>,
    puts: std::sync::atomic::AtomicUsize,
}

#[async_trait::async_trait]
impl dse_core::traits::ConfigStore for CountingConfig {
    async fn get(&self, key: &str) -> Result<Option<dse_core::traits::ConfigEntry>> {
        dse_core::traits::ConfigStore::get(self.inner.as_ref(), key).await
    }
    async fn put(
        &self,
        key: &str,
        expected: Option<u64>,
        value: serde_json::Value,
    ) -> Result<dse_core::traits::ConfigEntry> {
        self.puts.fetch_add(1, Ordering::SeqCst);
        dse_core::traits::ConfigStore::put(self.inner.as_ref(), key, expected, value).await
    }
    async fn config_version(&self) -> Result<u64> {
        dse_core::traits::ConfigStore::config_version(self.inner.as_ref()).await
    }
}

/// Ticks with nothing due keep the cursor in memory: config writes (and the global config
/// version every worker watches) stay bounded instead of growing once per tick per schedule.
#[tokio::test]
async fn idle_ticks_do_not_write_the_config_store() {
    use dse_core::traits::ConfigStore;
    let local = Arc::new(Local::default());
    let config = Arc::new(CountingConfig {
        inner: local.clone(),
        puts: Default::default(),
    });
    let repo = ConfigRepo::new(config.clone());
    for (name, cron, paused) in [
        ("hourly", "0 * * * *", false),
        ("daily", "30 4 * * *", false),
        ("paused", "* * * * *", true),
    ] {
        repo.put_schedule(
            make_schedule(name, "lot_hist", cron, "UTC", "run_once", paused),
            None,
        )
        .await
        .unwrap();
    }
    let scheduler = LeaderlessScheduler::new(
        repo.clone(),
        local.clone(),
        local.clone(),
        SchedulerConfig::default(),
    );
    let start = utc("2026-03-08T00:01:00Z");
    let puts_before = config.puts.load(Ordering::SeqCst);
    let version_before = config.config_version().await.unwrap();
    let ticks = 3_000;
    for i in 0..ticks {
        let report = scheduler
            .evaluate_at(start + chrono::Duration::seconds(i))
            .await
            .unwrap();
        assert!(
            report.claimed_fires.is_empty(),
            "nothing is due before 00:51"
        );
    }
    let puts = config.puts.load(Ordering::SeqCst) - puts_before;
    let bumps = config.config_version().await.unwrap() - version_before;
    // One initial cursor per schedule plus at most one coarse checkpoint per schedule per
    // minute; far below one write per tick per schedule (9,000).
    let bound = 3 * (1 + ticks as usize / 60);
    assert!(puts <= bound, "{puts} config writes in {ticks} idle ticks");
    assert!(bumps as usize <= bound, "{bumps} config version bumps");

    // The hourly fire at 01:00 is still enqueued exactly once, and is persisted.
    let report = scheduler
        .evaluate_at(utc("2026-03-08T01:00:00Z"))
        .await
        .unwrap();
    assert_eq!(report.claimed_fires.len(), 1);
    assert_eq!(report.claimed_fires[0].1, utc("2026-03-08T01:00:00Z"));
    let restarted = LeaderlessScheduler::new(
        repo.clone(),
        local.clone(),
        local.clone(),
        SchedulerConfig::default(),
    );
    assert!(
        restarted
            .evaluate_at(utc("2026-03-08T01:00:01Z"))
            .await
            .unwrap()
            .claimed_fires
            .is_empty()
    );
}

/// Two workers on a schedule that fires every minute: progress is persisted once per fire
/// for the whole cluster, and every fire is enqueued exactly once.
#[tokio::test]
async fn frequent_fires_persist_progress_once_per_fire_across_workers() {
    let local = Arc::new(Local::default());
    let config = Arc::new(CountingConfig {
        inner: local.clone(),
        puts: Default::default(),
    });
    let repo = ConfigRepo::new(config.clone());
    repo.put_schedule(
        make_schedule(
            "minutely",
            "lot_hist",
            "* * * * *",
            "UTC",
            "run_once",
            false,
        ),
        None,
    )
    .await
    .unwrap();
    let worker = || {
        LeaderlessScheduler::new(
            repo.clone(),
            local.clone(),
            local.clone(),
            SchedulerConfig::default(),
        )
    };
    let (a, b) = (worker(), worker());
    let start = utc("2026-03-08T00:00:30Z");
    let puts_before = config.puts.load(Ordering::SeqCst);
    let ticks = 600;
    let mut fires = BTreeSet::new();
    for i in 0..ticks {
        let now = start + chrono::Duration::seconds(i);
        // Workers tick at slightly different instants, as real pods do.
        for (w, when) in [(&a, now), (&b, now + chrono::Duration::milliseconds(400))] {
            for (_, at, _) in w.evaluate_at(when).await.unwrap().claimed_fires {
                assert!(fires.insert(at), "fire {at} claimed twice");
            }
        }
    }
    assert_eq!(fires.len(), 10);
    let puts = config.puts.load(Ordering::SeqCst) - puts_before;
    // Initial cursors (one per worker at most) plus one write per fire.
    assert!(
        puts <= 2 + fires.len(),
        "{puts} config writes for {} fires",
        fires.len()
    );
}

/// 4 workers x 100 fires: progress writes (one per fire) must cause no global config version
/// change, hence no config reload on any worker. Before the progress keys were excluded from
/// the version, each fire bumped it, i.e. up to 4 workers x 100 full reloads.
#[tokio::test]
async fn progress_writes_do_not_invalidate_config_caches() {
    use dse_core::traits::ConfigStore;
    let local = Arc::new(Local::default());
    let config = Arc::new(CountingConfig {
        inner: local.clone(),
        puts: Default::default(),
    });
    let repo = ConfigRepo::new(config.clone());
    repo.put_schedule(
        make_schedule(
            "minutely",
            "lot_hist",
            "* * * * *",
            "UTC",
            "run_once",
            false,
        ),
        None,
    )
    .await
    .unwrap();
    let workers: Vec<_> = (0..4)
        .map(|_| {
            LeaderlessScheduler::new(
                repo.clone(),
                local.clone(),
                local.clone(),
                SchedulerConfig::default(),
            )
        })
        .collect();
    let start = utc("2026-03-08T00:00:30Z");
    // Warm up: every worker has loaded the schedule and written its first cursor.
    for w in &workers {
        w.evaluate_at(start).await.unwrap();
    }
    let version = local.config_version().await.unwrap();
    let puts_before = config.puts.load(Ordering::SeqCst);
    let mut fires = BTreeSet::new();
    for minute in 1..=100 {
        for (i, w) in workers.iter().enumerate() {
            let now = start
                + chrono::Duration::minutes(minute)
                + chrono::Duration::milliseconds(100 * i as i64);
            for (_, at, _) in w.evaluate_at(now).await.unwrap().claimed_fires {
                assert!(fires.insert(at), "fire {at} claimed twice");
            }
        }
    }
    assert_eq!(fires.len(), 100, "every fire claimed exactly once");
    assert!(config.puts.load(Ordering::SeqCst) - puts_before >= 100);
    assert_eq!(
        local.config_version().await.unwrap(),
        version,
        "progress writes must not bump the global config version"
    );
}
