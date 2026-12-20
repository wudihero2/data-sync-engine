#![cfg(feature = "it")]
//! Live end-to-end integration tests for [`PurgeJobExecutor`] inside [`RunningWorker`]:
//! 1. Doris `log` AUTO PARTITION drop + Replay Guard + DataInit backup cleanup + `DSE-009` alert
//!    via `dse-ops` against `test_doris_pipeline` Doris in a random `dse_it_wkpurge_*` DB.
//! 2. Oracle CDC purge via `dse-source-oracle::purge` + `DSE-009` alert (when `DSE_ORACLE_DSN`
//!    is supplied, e.g., inside `./dev/it/run-oracle-it.sh dse-worker -- --test purge_e2e_it`).

use async_trait::async_trait;
use chrono::{DateTime, Utc};
use dse_coord_local::Local;
use dse_core::meta_columns::MetaColumnNames;
use dse_core::traits::{Checkpoint, SecretProvider, StateStore, WorkQueue};
use dse_core::{Error, Result};
use dse_jobs::{
    ApprovalRecord, ApprovalRecordStatus, JobAction, JobSpec, PurgeParams, PurgeTarget,
    record_approval,
};
use dse_ops::{AlertEvent, DeliveryOutcome, EnvSecretProvider, RichNotifier};
use dse_purge_doris::{
    DorisPurgeClient, GuardCheckRequest, doris_pool_opts, ensure_replay_or_reconcile_allowed,
};
use dse_server::ConfigRepo;
use dse_source_oracle::purge::PurgeGuards;
use dse_source_oracle::schema::{CdcColumnNames, SourceSchemaOptions};
use dse_source_oracle::{OracleClient, OracleConfig, OracleConnector};
use dse_worker::{
    DorisTableBinding, OracleCdcPurgeTarget, OraclePurgeGuardsProvider, PurgeJobExecutor,
    RunningWorker, WorkerAlertRouter, WorkerConfig, WorkerStores,
};
use mysql_async::Pool;
use mysql_async::prelude::Queryable;
use serde_json::json;
use std::collections::HashMap;
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};
use tokio::sync::Mutex;

#[derive(Clone, Default)]
struct RecordingNotifier {
    events: Arc<Mutex<Vec<AlertEvent>>>,
}

#[async_trait]
impl RichNotifier for RecordingNotifier {
    fn channel_name(&self) -> &str {
        "purge-e2e-recording"
    }

    async fn send_alert(&self, event: &AlertEvent) -> Result<DeliveryOutcome> {
        self.events.lock().await.push(event.clone());
        Ok(DeliveryOutcome::Sent { attempts: 1 })
    }
}

struct MapSecrets(HashMap<String, String>);

#[async_trait]
impl SecretProvider for MapSecrets {
    async fn resolve(&self, reference: &str) -> Result<String> {
        self.0.get(reference).cloned().ok_or(Error::NotFound)
    }
}

struct StaticGuards(PurgeGuards);

#[async_trait]
impl OraclePurgeGuardsProvider for StaticGuards {
    async fn fresh_guards(&self, _logical_table: &str) -> Result<PurgeGuards> {
        Ok(self.0.clone())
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
async fn live_worker_doris_purge_records_guard_cleans_backups_and_emits_dse_009() {
    let required = std::env::var("DSE_IT_REQUIRED").ok().as_deref() == Some("1");
    let Some(doris_host) = std::env::var("DSE_DORIS_MYSQL_HOST")
        .ok()
        .filter(|v| !v.is_empty())
        .or_else(|| required.then(|| "127.0.0.1".to_string()))
    else {
        return;
    };
    let doris_port: u16 = std::env::var("DSE_DORIS_MYSQL_PORT")
        .ok()
        .filter(|v| !v.is_empty())
        .map(|s| s.parse().expect("valid DSE_DORIS_MYSQL_PORT"))
        .unwrap_or(9030);
    let doris_user = std::env::var("DSE_DORIS_USER")
        .ok()
        .filter(|v| !v.is_empty())
        .unwrap_or_else(|| "root".to_string());
    let doris_password = std::env::var("DSE_DORIS_PASSWORD")
        .ok()
        .filter(|v| !v.is_empty());

    let pool = Pool::new(doris_pool_opts(
        doris_host,
        doris_port,
        doris_user,
        doris_password,
    ));
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    let db = format!(
        "dse_it_wkpurge_{}_{}",
        std::process::id(),
        nanos % 1_000_000_000
    );

    let mut conn = pool.get_conn().await.expect("connect Doris FE");
    conn.query_drop("SET time_zone = '+00:00'").await.unwrap();
    conn.query_drop(format!("CREATE DATABASE `{db}`"))
        .await
        .unwrap();

    let test_res = async {
        // Create AUTO PARTITION log table + backup tables (one marked expired, one unmarked)
        conn.query_drop(format!(
            "CREATE TABLE `{db}`.`mfg__orders` ( \
                `__cdc_date` DATE NOT NULL, \
                `__serial_id` BIGINT NOT NULL, \
                `__cdc_created_at` DATETIME(6) NOT NULL, \
                `__batch_id` BIGINT NOT NULL, \
                `__epoch` INT NOT NULL \
            ) DUPLICATE KEY (`__cdc_date`, `__serial_id`) \
            AUTO PARTITION BY RANGE (date_trunc(`__cdc_date`, 'day')) () \
            DISTRIBUTED BY HASH (`__serial_id`) BUCKETS 1 \
            PROPERTIES ('replication_num' = '1')"
        ))
        .await
        .unwrap();
        conn.query_drop(format!(
            "INSERT INTO `{db}`.`mfg__orders` VALUES \
             ('2026-01-01', 1, '2026-01-01 01:00:00', 1, 1), \
             ('2026-01-02', 2, '2026-01-02 01:00:00', 1, 1), \
             ('2026-01-05', 3, '2026-01-05 01:00:00', 2, 1)"
        ))
        .await
        .unwrap();

        for tbl in ["mfg__orders__shadow", "unmarked__shadow"] {
            conn.query_drop(format!(
                "CREATE TABLE `{db}`.`{tbl}` (`ID` BIGINT NOT NULL) \
                 UNIQUE KEY (`ID`) DISTRIBUTED BY HASH (`ID`) BUCKETS 1 \
                 PROPERTIES ('replication_num' = '1')"
            ))
            .await
            .unwrap();
        }

        let doris_client = DorisPurgeClient::new(pool.clone());
        let past: DateTime<Utc> = "2026-06-01T00:00:00Z".parse().unwrap();
        doris_client
            .mark_backup_table(&db, "mfg__orders__shadow", "mfg__orders", past)
            .await
            .unwrap();

        let local = Arc::new(Local::default());
        let repo = ConfigRepo::new(Arc::clone(&local) as _);
        let rec_alerts = RecordingNotifier::default();
        let alerts = WorkerAlertRouter::new(repo, vec![], Arc::new(EnvSecretProvider::new()))
            .with_extra_notifier(Arc::new(rec_alerts.clone()));

        let executor = Arc::new(
            PurgeJobExecutor::new(Some(doris_client), Arc::clone(&local) as _, alerts.clone())
                .with_state_store(Arc::clone(&local) as _)
                .with_doris_target(
                    "mfg__orders",
                    DorisTableBinding {
                        log_db: db.clone(),
                        log_table: "mfg__orders".into(),
                        raw_db: db.clone(),
                        raw_table: "mfg__orders".into(),
                        meta_columns: MetaColumnNames::defaults(),
                        allow_raw_purge: false,
                        raw_delete_column: None,
                    },
                ),
        );

        let worker_cfg = WorkerConfig {
            worker_id: "wk-purge-e2e".into(),
            health_bind: "127.0.0.1:0".into(),
            tables: vec![],
            poll_interval_ms: 40,
            heartbeat_interval_secs: 2,
            heartbeat_ttl_secs: 10,
            lease_ttl_secs: 10,
            lease_renew_interval_secs: 2,
            shutdown_deadline_secs: 10,
            ..WorkerConfig::default()
        };
        let stores = WorkerStores::from_local(Arc::clone(&local));
        let worker = RunningWorker::start(worker_cfg, stores, executor, alerts)
            .await
            .expect("start worker");

        // 1. Enqueue approved Log partition purge (< 2026-01-03T00:00:00Z)
        let cutoff: DateTime<Utc> = "2026-01-03T00:00:00Z".parse().unwrap();
        let log_purge = JobSpec::new(
            "mfg__orders",
            JobAction::Purge(PurgeParams {
                target: PurgeTarget::Log,
                before_time: Some(cutoff),
                method: Some("drop_partition".into()),
                ..PurgeParams::default()
            }),
        )
        .with_approval_id(901);
        // The log has been applied through batch 2 (checkpoint), and the server recorded the
        // approval before enqueueing (the worker re-checks both).
        local
            .save_batch(&[Checkpoint {
                table: "mfg__orders".into(),
                token: 1,
                state: json!({
                    "source_name": "mes", "epoch": 1, "hw": 3, "holes": [],
                    "last_batch_id": 2, "applied_batch_id": 2
                }),
            }])
            .await
            .unwrap();
        record_approval(
            &*local,
            &ApprovalRecord::for_job(
                &log_purge,
                ApprovalRecordStatus::ApprovedExecuted,
                "appr1",
                Utc::now(),
            )
            .unwrap(),
        )
        .await
        .unwrap();
        local
            .enqueue(log_purge.into_split(9001, 9001).unwrap())
            .await
            .unwrap();

        assert!(
            wait_until(Duration::from_secs(10), || async {
                !rec_alerts.events.lock().await.is_empty()
            })
            .await,
            "worker did not complete log purge + DSE-009 alert in time"
        );

        // Only 2026-01-05 row remains, and Replay Guard blocks < 2026-01-03
        let rem: u64 = conn
            .query_first(format!("SELECT COUNT(*) FROM `{db}`.`mfg__orders`"))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(rem, 1);
        let early: DateTime<Utc> = "2026-01-02T00:00:00Z".parse().unwrap();
        assert!(
            ensure_replay_or_reconcile_allowed(
                &*local,
                "mfg__orders",
                &GuardCheckRequest::replay(Some(early), None),
            )
            .await
            .is_err()
        );

        // 2. Enqueue scheduled Backup retention cleanup
        let bk_purge = JobSpec::new(
            "mfg__orders",
            JobAction::Purge(PurgeParams {
                target: PurgeTarget::Backup,
                before_time: Some("2026-06-02T00:00:00Z".parse().unwrap()),
                extra: json!({"database": db}),
                ..PurgeParams::default()
            }),
        )
        .with_schedule("backup_cleanup_hourly", None);
        local
            .enqueue(bk_purge.into_split(9002, 9002).unwrap())
            .await
            .unwrap();

        assert!(
            wait_until(Duration::from_secs(10), || async {
                rec_alerts.events.lock().await.len() >= 2
            })
            .await,
            "worker did not complete backup cleanup + DSE-009 alert in time"
        );

        let events = rec_alerts.events.lock().await.clone();
        assert!(events.iter().all(|e| e.code == "DSE-009"));

        let shadows: Vec<String> = conn
            .query(format!(
                "SELECT TABLE_NAME FROM information_schema.tables \
                 WHERE TABLE_SCHEMA = '{db}' AND TABLE_NAME LIKE '%__shadow' ORDER BY TABLE_NAME"
            ))
            .await
            .unwrap();
        assert_eq!(shadows, vec!["unmarked__shadow".to_string()]);

        worker.shutdown().await.expect("shutdown worker");
        Ok::<(), String>(())
    }
    .await;

    if let Ok(mut c) = pool.get_conn().await {
        let _ = c
            .query_drop(format!("DROP DATABASE IF EXISTS `{db}` FORCE"))
            .await;
    }
    test_res.unwrap();
}

#[tokio::test]
async fn live_worker_oracle_cdc_purge_executes_and_emits_dse_009() {
    let Ok(oracle_dsn) = std::env::var("DSE_ORACLE_DSN") else {
        return;
    };
    if oracle_dsn.trim().is_empty() {
        return;
    }
    let oracle_owner = std::env::var("DSE_ORACLE_OWNER").expect("DSE_ORACLE_OWNER");
    let oracle_owner_pw =
        std::env::var("DSE_ORACLE_OWNER_PASSWORD").expect("DSE_ORACLE_OWNER_PASSWORD");

    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    let src_tbl = format!("DSE_IT_WKP_SRC_{}", nanos % 100_000);
    let cdc_tbl = format!("DSE_IT_WKP_CDC_{}", nanos % 100_000);

    // Create temporary source + CDC tables in Oracle
    {
        let dsn = oracle_dsn.clone();
        let own = oracle_owner.clone();
        let pw = oracle_owner_pw.clone();
        let st = src_tbl.clone();
        let ct = cdc_tbl.clone();
        tokio::task::spawn_blocking(move || {
            let conn = oracle::Connection::connect(&own, &pw, &dsn).expect("connect Oracle");
            conn.execute(
                &format!("CREATE TABLE {st} (ID NUMBER(10) PRIMARY KEY, CODE VARCHAR2(16))"),
                &[],
            )
            .unwrap();
            conn.execute(
                &format!(
                    "CREATE TABLE {ct} (\
                        SERIAL_ID NUMBER(18) NOT NULL, \
                        OP_TYPE CHAR(1) NOT NULL, \
                        CDC_CREATED_AT TIMESTAMP(6) NOT NULL, \
                        ID NUMBER(10), CODE VARCHAR2(16)\
                    )"
                ),
                &[],
            )
            .unwrap();
            // Old rows (< 100, 10 days ago) should be deleted; row 150 (>= safe bound) & recent row 50 kept
            conn.execute(
                &format!(
                    "INSERT INTO {ct} VALUES (10, 'I', SYSTIMESTAMP - INTERVAL '10' DAY, 1, 'A')"
                ),
                &[],
            )
            .unwrap();
            conn.execute(
                &format!(
                    "INSERT INTO {ct} VALUES (20, 'U', SYSTIMESTAMP - INTERVAL '10' DAY, 1, 'B')"
                ),
                &[],
            )
            .unwrap();
            conn.execute(
                &format!(
                    "INSERT INTO {ct} VALUES (50, 'U', SYSTIMESTAMP - INTERVAL '1' HOUR, 1, 'C')"
                ),
                &[],
            )
            .unwrap();
            conn.execute(
                &format!(
                    "INSERT INTO {ct} VALUES (150, 'U', SYSTIMESTAMP - INTERVAL '10' DAY, 1, 'D')"
                ),
                &[],
            )
            .unwrap();
            conn.commit().unwrap();
        })
        .await
        .unwrap();
    }

    let test_res = async {
        let mut smap = HashMap::new();
        smap.insert("owner_pw".to_string(), oracle_owner_pw.clone());
        let ora_cfg = OracleConfig::new(
            "ora_purge_it",
            &oracle_dsn,
            &oracle_owner,
            "owner_pw",
            "UTC",
        );
        let ora_conn = OracleConnector::new(ora_cfg, Arc::new(MapSecrets(smap))).unwrap();
        let ora_client = Arc::new(OracleClient::new(ora_conn));
        let schema = ora_client
            .source_schema(
                &oracle_owner.to_uppercase(),
                &src_tbl,
                Some((&cdc_tbl, CdcColumnNames::default())),
                &SourceSchemaOptions::default(),
            )
            .await
            .expect("introspect Oracle CDC table");

        let guards = PurgeGuards {
            applied_high_watermark: Some(100),
            open_hole_starts: Some(vec![]),
            active_job_low_watermarks: Some(vec![]),
        };

        let local = Arc::new(Local::default());
        let repo = ConfigRepo::new(Arc::clone(&local) as _);
        let rec_alerts = RecordingNotifier::default();
        let alerts = WorkerAlertRouter::new(repo, vec![], Arc::new(EnvSecretProvider::new()))
            .with_extra_notifier(Arc::new(rec_alerts.clone()));

        let executor = Arc::new(
            PurgeJobExecutor::new(None, Arc::clone(&local) as _, alerts.clone())
                .with_oracle_target(
                    "mfg__ora_cdc",
                    OracleCdcPurgeTarget {
                        source_name: "ora_purge_it".into(),
                        client: ora_client,
                        schema,
                        guards: Arc::new(StaticGuards(guards)),
                    },
                ),
        );

        let worker_cfg = WorkerConfig {
            worker_id: "wk-ora-purge".into(),
            health_bind: "127.0.0.1:0".into(),
            tables: vec![],
            poll_interval_ms: 40,
            heartbeat_interval_secs: 2,
            heartbeat_ttl_secs: 10,
            lease_ttl_secs: 10,
            lease_renew_interval_secs: 2,
            shutdown_deadline_secs: 10,
            ..WorkerConfig::default()
        };
        let stores = WorkerStores::from_local(Arc::clone(&local));
        let worker = RunningWorker::start(worker_cfg, stores, executor, alerts)
            .await
            .unwrap();

        let ora_job = JobSpec::new(
            "mfg__ora_cdc",
            JobAction::Purge(PurgeParams {
                target: PurgeTarget::OracleCdc,
                // Approval freezes the cutoff. An approved rolling window is rejected.
                before_time: Some(Utc::now() - chrono::Duration::days(3)),
                method: Some("delete".into()),
                source: Some("ora_purge_it".into()),
                batch_rows: Some(100),
                ..PurgeParams::default()
            }),
        )
        .with_approval_id(902);
        record_approval(
            &*local,
            &ApprovalRecord::for_job(
                &ora_job,
                ApprovalRecordStatus::ApprovedExecuted,
                "appr1",
                Utc::now(),
            )
            .unwrap(),
        )
        .await
        .unwrap();
        local
            .enqueue(ora_job.into_split(9003, 9003).unwrap())
            .await
            .unwrap();

        assert!(
            wait_until(Duration::from_secs(15), || async {
                !rec_alerts.events.lock().await.is_empty()
            })
            .await,
            "Oracle CDC purge job did not emit DSE-009 alert in time"
        );
        let events = rec_alerts.events.lock().await.clone();
        assert_eq!(events[0].code, "DSE-009");
        assert!(
            events[0].message.contains("rows_deleted=2"),
            "{}",
            events[0].message
        );

        worker.shutdown().await.unwrap();

        // Confirm only serials 50 and 150 remain in Oracle CDC table
        let dsn = oracle_dsn.clone();
        let own = oracle_owner.clone();
        let pw = oracle_owner_pw.clone();
        let ct = cdc_tbl.clone();
        let rem: Vec<i64> = tokio::task::spawn_blocking(move || {
            let conn = oracle::Connection::connect(&own, &pw, &dsn).unwrap();
            let rows = conn
                .query_as::<i64>(
                    &format!("SELECT SERIAL_ID FROM {ct} ORDER BY SERIAL_ID"),
                    &[],
                )
                .unwrap();
            rows.map(|r| r.unwrap()).collect()
        })
        .await
        .unwrap();
        assert_eq!(rem, vec![50, 150]);

        Ok::<(), String>(())
    }
    .await;

    // Unconditional cleanup of Oracle tables
    let dsn = oracle_dsn.clone();
    let own = oracle_owner.clone();
    let pw = oracle_owner_pw.clone();
    let _ = tokio::task::spawn_blocking(move || {
        if let Ok(conn) = oracle::Connection::connect(&own, &pw, &dsn) {
            let _ = conn.execute(&format!("DROP TABLE {cdc_tbl} PURGE"), &[]);
            let _ = conn.execute(&format!("DROP TABLE {src_tbl} PURGE"), &[]);
        }
    })
    .await;

    test_res.unwrap();
}
