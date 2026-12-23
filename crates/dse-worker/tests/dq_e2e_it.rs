#![cfg(feature = "it")]
//! End-to-end live integration test:
//! Schedule fire (`LeaderlessScheduler` + `TriggerDedup` + `WorkQueue`) -> `RunningWorker`
//! running `DqJobExecutor` (`dse-dq`) against live Oracle Free 23 and live Apache Doris 4.1.5
//! -> stored `DqReport` in `DqResultSink` + `DSE-001` alert via `dse-ops` on diff.
//!
//! Run via `./dev/it/run-oracle-it.sh dse-worker -- --test dq_e2e_it --nocapture`.

use async_trait::async_trait;
use chrono::{DateTime, Utc};
use dse_coord_local::Local;
use dse_core::meta_columns::MetaColumnNames;
use dse_core::traits::SecretProvider;
use dse_core::{Error, Result};
use dse_dq::{
    DorisDqClient, DqColumn, DqColumnType, DqEngine, DqResultSink, DqStatus, InMemoryDqResultSink,
    NormOptions, OracleDqClient, PgDqResultSink, StringTrimRule, TableDqSpec, doris_pool_opts,
};
use dse_ops::{AlertEvent, DeliveryOutcome, EnvSecretProvider, RichNotifier};
use dse_server::{ConfigRepo, ScheduleConfig};
use dse_source_oracle::OracleConfig;
use dse_worker::{
    DqJobExecutor, LeaderlessScheduler, RunningWorker, SchedulerConfig, WorkerAlertRouter,
    WorkerConfig, WorkerStores,
};
use mysql_async::Pool;
use mysql_async::prelude::Queryable;
use sqlx::postgres::PgPoolOptions;
use std::collections::HashMap;
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};
use tokio::sync::Mutex;

struct MapSecrets(HashMap<String, String>);

#[async_trait]
impl SecretProvider for MapSecrets {
    async fn resolve(&self, reference: &str) -> Result<String> {
        self.0.get(reference).cloned().ok_or(Error::NotFound)
    }
}

#[derive(Clone, Default)]
struct RecordingNotifier {
    events: Arc<Mutex<Vec<AlertEvent>>>,
}

#[async_trait]
impl RichNotifier for RecordingNotifier {
    fn channel_name(&self) -> &str {
        "dq-e2e-recording"
    }

    async fn send_alert(&self, event: &AlertEvent) -> Result<DeliveryOutcome> {
        self.events.lock().await.push(event.clone());
        Ok(DeliveryOutcome::Sent { attempts: 1 })
    }
}

async fn wait_until<F, Fut>(timeout: Duration, mut pred: F) -> bool
where
    F: FnMut() -> Fut,
    Fut: std::future::Future<Output = bool>,
{
    let deadline = tokio::time::Instant::now() + timeout;
    loop {
        if pred().await {
            return true;
        }
        if tokio::time::Instant::now() >= deadline {
            return false;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

#[tokio::test]
async fn live_schedule_fire_to_dq_worker_to_stored_result_and_diff_alert() {
    let required = std::env::var("DSE_IT_REQUIRED").ok().as_deref() == Some("1");
    let get_req = |name: &str| -> Option<String> {
        match std::env::var(name).ok().filter(|v| !v.is_empty()) {
            Some(v) => Some(v),
            None if required => panic!("DSE_IT_REQUIRED=1 but missing required env var {name}"),
            None => None,
        }
    };

    let Some(oracle_dsn) = get_req("DSE_ORACLE_DSN") else {
        return;
    };
    let Some(oracle_user) = get_req("DSE_ORACLE_USER") else {
        return;
    };
    let Some(oracle_password) = get_req("DSE_ORACLE_PASSWORD") else {
        return;
    };
    let Some(oracle_owner) = get_req("DSE_ORACLE_OWNER") else {
        return;
    };
    let Some(oracle_owner_password) = get_req("DSE_ORACLE_OWNER_PASSWORD") else {
        return;
    };
    let Some(doris_host) = get_req("DSE_DORIS_MYSQL_HOST") else {
        return;
    };
    let Some(doris_user) = get_req("DSE_DORIS_USER") else {
        return;
    };
    let doris_port: u16 = std::env::var("DSE_DORIS_MYSQL_PORT")
        .ok()
        .filter(|v| !v.is_empty())
        .map(|s| s.parse().expect("valid DSE_DORIS_MYSQL_PORT"))
        .unwrap_or(9030);
    let doris_password = std::env::var("DSE_DORIS_PASSWORD").unwrap_or_default();

    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    let suffix = format!("{}_{}", std::process::id(), nanos % 1_000_000_000);
    let ora_table = format!("DSE_IT_WKDQ_{}", nanos % 100_000_000);
    let doris_db = format!("dse_it_wkdq_{suffix}");
    let doris_raw = "raw_orders";

    // 1. Create random Oracle source table and populate 3 rows
    let dsn_clone = oracle_dsn.clone();
    let owner_clone = oracle_owner.clone();
    let owner_pw_clone = oracle_owner_password.clone();
    let reader_clone = oracle_user.clone();
    let ora_table_setup = ora_table.clone();
    tokio::task::spawn_blocking(move || {
        let conn = oracle::Connection::connect(&owner_clone, &owner_pw_clone, &dsn_clone)
            .expect("connect Oracle as owner");
        conn.execute(
            &format!(
                "CREATE TABLE {ora_table_setup} (ID NUMBER(10) PRIMARY KEY, CODE VARCHAR2(32))"
            ),
            &[],
        )
        .expect("create Oracle test table");
        conn.execute(
            &format!("GRANT SELECT ON {ora_table_setup} TO {reader_clone}"),
            &[],
        )
        .expect("grant SELECT to reader");
        for (id, code) in [(1, "A1"), (2, "B2"), (3, "C3")] {
            conn.execute(
                &format!("INSERT INTO {ora_table_setup} (ID, CODE) VALUES (:1, :2)"),
                &[&id, &code],
            )
            .expect("insert Oracle row");
        }
        conn.commit().expect("commit Oracle rows");
    })
    .await
    .unwrap();

    // 2. Create random Doris database and matching raw table (3 identical rows)
    let doris_pool = Pool::new(doris_pool_opts(
        &doris_host,
        doris_port,
        &doris_user,
        (!doris_password.is_empty()).then_some(doris_password.clone()),
    ));
    {
        let mut conn = doris_pool.get_conn().await.expect("connect Doris FE");
        conn.query_drop(format!("CREATE DATABASE IF NOT EXISTS `{doris_db}`"))
            .await
            .unwrap();
        conn.query_drop(format!(
            "CREATE TABLE `{doris_db}`.`{doris_raw}` ( \
                `ID` BIGINT NOT NULL, \
                `CODE` VARCHAR(32) NULL, \
                `__is_deleted` TINYINT NOT NULL DEFAULT '0' \
            ) UNIQUE KEY (`ID`) \
            DISTRIBUTED BY HASH (`ID`) BUCKETS 1 \
            PROPERTIES ('replication_num' = '1')"
        ))
        .await
        .unwrap();
        conn.query_drop(format!(
            "INSERT INTO `{doris_db}`.`{doris_raw}` (`ID`, `CODE`, `__is_deleted`) \
             VALUES (1, 'A1', 0), (2, 'B2', 0), (3, 'C3', 0)"
        ))
        .await
        .unwrap();
    }

    // 3. Set up DqResultSink (PgDqResultSink when DSE_PG_URL is reachable, else InMemoryDqResultSink)
    let mut pg_cleanup: Option<(sqlx::PgPool, sqlx::PgPool, String)> = None;
    let dq_sink: Arc<dyn DqResultSink> = if let Ok(pg_url) = std::env::var("DSE_PG_URL")
        && !pg_url.trim().is_empty()
    {
        let admin = PgPoolOptions::new()
            .max_connections(2)
            .connect(&pg_url)
            .await
            .expect("connect PG admin for DQ E2E");
        let schema = format!("dse_it_wkdq_{suffix}");
        sqlx::query(&format!("CREATE SCHEMA {schema}"))
            .execute(&admin)
            .await
            .unwrap();
        let sc = schema.clone();
        let pool = PgPoolOptions::new()
            .max_connections(5)
            .after_connect(move |conn, _| {
                let sql = format!("SET search_path TO {sc}");
                Box::pin(async move {
                    sqlx::query(&sql).execute(conn).await?;
                    Ok(())
                })
            })
            .connect(&pg_url)
            .await
            .unwrap();
        let pg_sink = PgDqResultSink::new(pool.clone()).await.unwrap();
        pg_cleanup = Some((admin, pool, schema));
        Arc::new(pg_sink)
    } else {
        Arc::new(InMemoryDqResultSink::new())
    };

    // 4. Build DqEngine, DqJobExecutor, LeaderlessScheduler, and RunningWorker
    let ora_cfg = OracleConfig::new("wk_dq_it", &oracle_dsn, &oracle_user, "reader_pw", "UTC");
    let mut smap = HashMap::new();
    smap.insert("reader_pw".to_string(), oracle_password.clone());
    let ora_client = OracleDqClient::new(ora_cfg, Arc::new(MapSecrets(smap))).unwrap();
    let doris_client = DorisDqClient::new(doris_pool.clone());

    let spec = TableDqSpec {
        sync_table_id: Some(77),
        table_name: "wk_orders".into(),
        oracle_owner: oracle_owner.to_uppercase(),
        oracle_table: ora_table.clone(),
        oracle_cdc_table: None,
        doris_raw_db: doris_db.clone(),
        doris_raw_table: doris_raw.into(),
        doris_log_db: None,
        doris_log_table: None,
        uk_columns: vec![DqColumn::new("ID", DqColumnType::Integer, false)],
        value_columns: vec![DqColumn::new(
            "CODE",
            DqColumnType::String { fixed_char: false },
            true,
        )],
        segment_count: 1,
        max_diff_keys: 20,
        cdc_bucket_size: 1000,
        cdc_window: None,
        norm_opts: NormOptions {
            varchar_trim: StringTrimRule::None,
            ..NormOptions::default()
        },
        meta_columns: MetaColumnNames::defaults(),
        capture_mode: dse_core::time_capture::CdcCaptureMode::Serial,
        time_cdc: None,
    };

    let dq_engine = Arc::new(DqEngine::new(
        ora_client,
        doris_client,
        vec![spec],
        Arc::clone(&dq_sink),
    ));

    let local = Arc::new(Local::default());
    let repo = ConfigRepo::new(Arc::clone(&local) as _);
    repo.put_schedule(
        ScheduleConfig {
            name: "dq_live_e2e".into(),
            sync_table: Some("wk_orders".into()),
            job_kind: "dq".into(),
            cron: "* * * * *".into(),
            timezone: "UTC".into(),
            misfire_policy: "run_once".into(),
            overlap_policy: "skip".into(),
            paused: false,
            params: None,
        },
        None,
    )
    .await
    .unwrap();

    let rec_alerts = RecordingNotifier::default();
    let alerts = WorkerAlertRouter::new(repo.clone(), vec![], Arc::new(EnvSecretProvider::new()))
        .with_extra_notifier(Arc::new(rec_alerts.clone()));
    let executor = Arc::new(DqJobExecutor::new(dq_engine, alerts.clone()));

    let worker_cfg = WorkerConfig {
        worker_id: "wk-dq-e2e".into(),
        health_bind: "127.0.0.1:0".into(),
        heartbeat_interval_secs: 2,
        heartbeat_ttl_secs: 10,
        lease_ttl_secs: 10,
        lease_renew_interval_secs: 2,
        poll_interval_ms: 50,
        shutdown_deadline_secs: 10,
        ..Default::default()
    };
    // Only the explicit scheduler below drives this synthetic historical clock.
    // The worker's real-time scheduler must not fire the same schedule as well.
    // Queue, dedup and results remain shared with the explicit scheduler.
    let mut worker_stores = WorkerStores::from_local(Arc::clone(&local));
    worker_stores.config_store = Arc::new(Local::default());
    let worker = RunningWorker::start(worker_cfg, worker_stores, executor, alerts)
        .await
        .unwrap();

    // 5. Fire schedule tick 1 -> worker executes live Oracle vs Doris DQ -> stored status = Pass
    let scheduler = LeaderlessScheduler::new(
        repo.clone(),
        Arc::clone(&local) as _,
        Arc::clone(&local) as _,
        SchedulerConfig::default(),
    );
    let t0: DateTime<Utc> = "2026-12-18T01:00:00Z".parse().unwrap();
    let t1: DateTime<Utc> = "2026-12-18T01:01:00Z".parse().unwrap();
    let t2: DateTime<Utc> = "2026-12-18T01:02:00Z".parse().unwrap();
    scheduler.seed_cursor("dq_live_e2e", t0).await;

    let rep1 = scheduler.evaluate_at(t1).await.unwrap();
    assert_eq!(rep1.claimed_fires.len(), 1);

    let got_pass = wait_until(Duration::from_secs(15), || async {
        let rows = dq_sink.list_recent(Some(77), 10).await.unwrap();
        rows.len() == 1 && rows[0].status == DqStatus::Pass
    })
    .await;
    assert!(
        got_pass,
        "scheduled live DQ run must store Pass report; observed {:?}",
        dq_sink
            .list_recent(Some(77), 10)
            .await
            .unwrap()
            .iter()
            .map(|r| (r.id, r.status))
            .collect::<Vec<_>>()
    );
    assert!(rec_alerts.events.lock().await.is_empty());

    // 6. Insert an extra row in Doris -> fire schedule tick 2 -> stored status = Diff + DSE-001 alert!
    {
        let mut conn = doris_pool.get_conn().await.unwrap();
        conn.query_drop(format!(
            "INSERT INTO `{doris_db}`.`{doris_raw}` (`ID`, `CODE`, `__is_deleted`) \
             VALUES (99, 'EXTRA', 0)"
        ))
        .await
        .unwrap();
    }

    let rep2 = scheduler.evaluate_at(t2).await.unwrap();
    assert_eq!(rep2.claimed_fires.len(), 1);

    let got_diff = wait_until(Duration::from_secs(15), || async {
        let rows = dq_sink.list_recent(Some(77), 10).await.unwrap();
        rows.len() == 2 && rows[0].status == DqStatus::Diff
    })
    .await;
    assert!(
        got_diff,
        "second scheduled DQ run must store Diff report; observed {:?}",
        dq_sink
            .list_recent(Some(77), 10)
            .await
            .unwrap()
            .iter()
            .map(|r| (r.id, r.status))
            .collect::<Vec<_>>()
    );

    let got_alert = wait_until(Duration::from_secs(5), || async {
        rec_alerts
            .events
            .lock()
            .await
            .iter()
            .any(|e| e.code == "DSE-001" && e.table.as_deref() == Some("wk_orders"))
    })
    .await;
    assert!(got_alert, "DQ diff must trigger DSE-001 alert via dse-ops");

    // 7. Graceful shutdown + unconditional cleanup of Oracle table, Doris DB, and PG schema
    assert!(worker.shutdown().await.unwrap());

    if let Ok(mut conn) = doris_pool.get_conn().await {
        let _ = conn
            .query_drop(format!("DROP DATABASE IF EXISTS `{doris_db}`"))
            .await;
    }
    let _ = doris_pool.disconnect().await;

    let ora_table_drop = ora_table.clone();
    let _ = tokio::task::spawn_blocking(move || {
        if let Ok(conn) =
            oracle::Connection::connect(&oracle_owner, &oracle_owner_password, &oracle_dsn)
        {
            let _ = conn.execute(&format!("DROP TABLE {ora_table_drop} PURGE"), &[]);
        }
    })
    .await;

    if let Some((admin, pool, schema)) = pg_cleanup {
        pool.close().await;
        let _ = sqlx::query(&format!("DROP SCHEMA IF EXISTS {schema} CASCADE"))
            .execute(&admin)
            .await;
        admin.close().await;
    }
}
