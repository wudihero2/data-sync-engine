#![cfg(feature = "it")]
//! Live end-to-end integration test running a real `CdcStream` job through `RunningWorker` +
//! `PipelineJobExecutor` (`dse_pipeline::run_job`) against live Oracle Free 23 and Apache Doris
//! 4.1.5, verifying Doris `log`, `raw`, and `raw_v` converge with Oracle inserts, updates, and
//! deletes, plus `PipelineTableBootstrapper` cleanliness.
//!
//! Run inside the Oracle Linux container via:
//! `crates/dse-source-oracle/it/with-oracle-users.sh dev/it/run-oracle-it.sh dse-worker -- --test pipeline_cdc_it -- --nocapture`

use async_trait::async_trait;
use dse_coord_local::Local;
use dse_core::meta_columns::MetaColumnNames;
use dse_core::traits::{SecretProvider, WorkQueue};
use dse_core::{Error, Result};
use dse_jobs::{CdcStreamParams, JobAction, JobSpec};
use dse_ops::EnvSecretProvider;
use dse_pipeline::schema::DorisLocation;
use dse_pipeline::{
    OracleEngineSource, PipelineSettings, Sinks, SyncMode, TableSpec, bootstrap_table,
};
use dse_server::{
    ConfigRepo, LocalMetaRevisionStore, PipelineTableBootstrapper, SourceConfig, SyncTableConfig,
    TableBootstrapper,
};
use dse_sink_doris::Doris;
use dse_sink_doris::ddl::DdlOptions;
use dse_source_oracle::{
    CdcColumnNames, OracleClient, OracleConfig, OracleConnector, SourceSchemaOptions,
};
use dse_worker::{
    PipelineJobExecutor, RunningWorker, WorkerAlertRouter, WorkerConfig, WorkerStores,
    build_pipeline_context,
};
use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

struct MapSecrets(HashMap<String, String>);

#[async_trait]
impl SecretProvider for MapSecrets {
    async fn resolve(&self, reference: &str) -> Result<String> {
        self.0.get(reference).cloned().ok_or(Error::NotFound)
    }
}

fn server_tz(conn: &oracle::Connection) -> String {
    let (h, m): (i32, i32) = conn
        .query_row_as(
            "SELECT EXTRACT(TIMEZONE_HOUR FROM SYSTIMESTAMP), \
             EXTRACT(TIMEZONE_MINUTE FROM SYSTIMESTAMP) FROM DUAL",
            &[],
        )
        .unwrap();
    assert_eq!(m, 0);
    match h {
        0 => "UTC".into(),
        h if h > 0 => format!("Etc/GMT-{h}"),
        h => format!("Etc/GMT+{}", -h),
    }
}

fn create_oracle_cdc_fixture(conn: &oracle::Connection, base: &str, reader: &str) {
    let cdc = format!("{base}_CDC");
    let seq = format!("{base}_SEQ");
    let trg = format!("{base}_TRG");

    conn.execute(
        &format!(
            "CREATE TABLE {base} ( \
                LOT_ID VARCHAR2(64) NOT NULL, \
                SEQ_NO NUMBER(10) NOT NULL, \
                QTY NUMBER(18, 4), \
                STATUS VARCHAR2(16), \
                CONSTRAINT PK_{base} PRIMARY KEY (LOT_ID, SEQ_NO) \
             )"
        ),
        &[],
    )
    .expect("create Oracle source table");

    conn.execute(
        &format!(
            "CREATE TABLE {cdc} ( \
                SERIAL_ID NUMBER(18) NOT NULL, \
                OP_TYPE CHAR(1) NOT NULL, \
                CDC_CREATED_AT TIMESTAMP(6) NOT NULL, \
                LOT_ID VARCHAR2(64), \
                SEQ_NO NUMBER(10), \
                QTY NUMBER(18, 4), \
                STATUS VARCHAR2(16) \
             )"
        ),
        &[],
    )
    .expect("create Oracle CDC table");

    conn.execute(
        &format!("CREATE SEQUENCE {seq} START WITH 1 INCREMENT BY 1"),
        &[],
    )
    .expect("create sequence");

    conn.execute(
        &format!(
            "CREATE OR REPLACE TRIGGER {trg} \
             AFTER INSERT OR UPDATE OR DELETE ON {base} \
             FOR EACH ROW \
             DECLARE \
               v_sid NUMBER; \
             BEGIN \
               SELECT {seq}.NEXTVAL INTO v_sid FROM DUAL; \
               IF INSERTING THEN \
                 INSERT INTO {cdc} (SERIAL_ID, OP_TYPE, CDC_CREATED_AT, LOT_ID, SEQ_NO, QTY, STATUS) \
                 VALUES (v_sid, 'I', SYSTIMESTAMP, :NEW.LOT_ID, :NEW.SEQ_NO, :NEW.QTY, :NEW.STATUS); \
               ELSIF UPDATING THEN \
                 INSERT INTO {cdc} (SERIAL_ID, OP_TYPE, CDC_CREATED_AT, LOT_ID, SEQ_NO, QTY, STATUS) \
                 VALUES (v_sid, 'B', SYSTIMESTAMP, :OLD.LOT_ID, :OLD.SEQ_NO, :OLD.QTY, :OLD.STATUS); \
                 INSERT INTO {cdc} (SERIAL_ID, OP_TYPE, CDC_CREATED_AT, LOT_ID, SEQ_NO, QTY, STATUS) \
                 VALUES (v_sid, 'U', SYSTIMESTAMP, :NEW.LOT_ID, :NEW.SEQ_NO, :NEW.QTY, :NEW.STATUS); \
               ELSIF DELETING THEN \
                 INSERT INTO {cdc} (SERIAL_ID, OP_TYPE, CDC_CREATED_AT, LOT_ID, SEQ_NO, QTY, STATUS) \
                 VALUES (v_sid, 'D', SYSTIMESTAMP, :OLD.LOT_ID, :OLD.SEQ_NO, :OLD.QTY, :OLD.STATUS); \
               END IF; \
             END;"
        ),
        &[],
    )
    .expect("create CDC trigger");

    conn.execute(&format!("GRANT SELECT ON {base} TO {reader}"), &[])
        .expect("grant SELECT on source");
    conn.execute(&format!("GRANT SELECT ON {cdc} TO {reader}"), &[])
        .expect("grant SELECT on CDC");
}

fn drop_oracle_cdc_fixture(conn: &oracle::Connection, base: &str) {
    let _ = conn.execute(&format!("DROP TRIGGER {base}_TRG"), &[]);
    let _ = conn.execute(&format!("DROP SEQUENCE {base}_SEQ"), &[]);
    let _ = conn.execute(&format!("DROP TABLE {base}_CDC PURGE"), &[]);
    let _ = conn.execute(&format!("DROP TABLE {base} PURGE"), &[]);
}

#[tokio::test]
async fn live_worker_pipeline_executor_runs_cdc_stream_to_doris_convergence() {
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
    let doris_port: u16 = std::env::var("DSE_DORIS_MYSQL_PORT")
        .ok()
        .filter(|v| !v.is_empty())
        .map(|s| s.parse().expect("valid DSE_DORIS_MYSQL_PORT"))
        .unwrap_or(9030);
    let doris_user = std::env::var("DSE_DORIS_USER")
        .ok()
        .filter(|v| !v.is_empty())
        .unwrap_or_else(|| "root".into());
    let doris_password = std::env::var("DSE_DORIS_PASSWORD").unwrap_or_default();
    let be_host = std::env::var("DSE_DORIS_BE_HOST")
        .ok()
        .filter(|v| !v.is_empty());

    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    let tag = format!("{}_{}", std::process::id(), nanos % 1_000_000);
    let ora_base = format!("DSE_IT_WKC_{}", nanos % 100_000);
    let ora_cdc = format!("{ora_base}_CDC");
    let doris_log_db = format!("dse_it_wkcdc_{tag}_log");
    let doris_raw_db = format!("dse_it_wkcdc_{tag}_raw");
    let doris_view_db = format!("dse_it_wkcdc_{tag}_v");
    let logical_table = "wk_cdc_orders".to_string();

    // 1. Create Oracle source + CDC fixture with trigger
    let tz = {
        let dsn = oracle_dsn.clone();
        let own = oracle_owner.clone();
        let pw = oracle_owner_password.clone();
        let rdr = oracle_user.clone();
        let base = ora_base.clone();
        tokio::task::spawn_blocking(move || {
            let conn = oracle::Connection::connect(&own, &pw, &dsn).expect("connect Oracle owner");
            create_oracle_cdc_fixture(&conn, &base, &rdr);
            server_tz(&conn)
        })
        .await
        .unwrap()
    };

    // 2. Connect Doris and create isolated random databases
    let doris = Doris::new(
        &doris_host,
        doris_port,
        &doris_user,
        &doris_password,
        Duration::from_secs(5),
        Duration::from_secs(120),
    )
    .expect("create Doris client");
    doris
        .discover(move |h, p| format!("http://{}:{p}", be_host.as_deref().unwrap_or(h)))
        .await
        .expect("discover Doris BE");

    for d in [&doris_log_db, &doris_raw_db, &doris_view_db] {
        doris
            .query(&format!("CREATE DATABASE IF NOT EXISTS `{d}`"))
            .await
            .expect("create random Doris DB");
    }

    let test_res = async {
        let mut smap = HashMap::new();
        smap.insert("ora_reader_pw".to_string(), oracle_password.clone());
        let secrets: Arc<dyn SecretProvider> = Arc::new(MapSecrets(smap));

        // 3. Exercise dse-server's PipelineTableBootstrapper (calls dse_pipeline::bootstrap_table)
        let bootstrapper = PipelineTableBootstrapper::new(doris.clone(), Arc::clone(&secrets))
            .with_databases(&doris_log_db, &doris_raw_db, &doris_view_db)
            .with_ddl_options(DdlOptions {
                buckets: Some(1),
                replication_num: Some(1),
            });
        let src_cfg = SourceConfig {
            name: "ora_mfga".into(),
            kind: "oracle".into(),
            source_group: Some("mfg".into()),
            dsn: oracle_dsn.clone(),
            username: oracle_user.clone(),
            secret_ref: "ora_reader_pw".into(),
            timezone: tz.clone(),
            change_probe: false,
            enabled: true,
            default_owner: None,
            hole_suspect_after_secs: None,
        };
        let tbl_cfg = SyncTableConfig {
            name: logical_table.clone(),
            source: "ora_mfga".into(),
            mode: "cdc".into(),
            src_table: format!("{}.{ora_base}", oracle_owner.to_uppercase()),
            cdc_table: Some(format!("{}.{ora_cdc}", oracle_owner.to_uppercase())),
            uk_cols: vec!["LOT_ID".into(), "SEQ_NO".into()],
            seq_column: None,
            group_commit: "off".into(),
            two_phase_commit: false,
            paused: false,
            source_columns: vec!["QTY".into(), "STATUS".into()],
            meta_columns: MetaColumnNames::defaults(),
            meta_columns_version: 1,
            max_wait_ms: None,
            cdc_capture: Default::default(),
            accept_dst_fallback_risk: false,
            accept_tied_order_risk: false,
            accept_late_commit_risk: false,
            number_overrides: Default::default(),
            tuning: Default::default(),
            layout: Default::default(),
            key_reconcile: Default::default(),
        };
        let bs_status = bootstrapper
            .bootstrap(&tbl_cfg, Some(&src_cfg))
            .await
            .expect("PipelineTableBootstrapper succeeds");
        assert!(bs_status.clean, "expected clean bootstrap: {bs_status:?}");
        assert_eq!(bs_status.log_state, "created");
        assert_eq!(bs_status.raw_state, "created");
        assert_eq!(bs_status.raw_v_state, "created");

        // 4. Build PipelineContext from WorkerStores and register Oracle source + table entry
        let local = Arc::new(Local::default());
        let stores = WorkerStores::from_local(Arc::clone(&local));
        let repo = ConfigRepo::new(Arc::clone(&local) as _);
        let alerts = WorkerAlertRouter::new(repo, vec![], Arc::new(EnvSecretProvider::new()));
        let (sinks, _bindings) = Sinks::doris(
            doris.clone(),
            "wk-cdc-it",
            Duration::from_secs(3600),
            None,
        )
        .expect("build Doris sinks");

        let settings = PipelineSettings {
            poll_interval: Duration::from_millis(100),
            max_wait: Duration::from_millis(100),
            checkpoint_interval: Duration::from_millis(200),
            ..PipelineSettings::default()
        };
        let rev_store = Arc::new(LocalMetaRevisionStore(Arc::clone(&local)));
        let ctx = build_pipeline_context(
            "wk-cdc-it",
            &stores,
            Arc::clone(&secrets),
            alerts.clone(),
            sinks,
            settings,
            Some(rev_store),
        );

        let ora_cfg = OracleConfig::new(
            "ora_mfga",
            &oracle_dsn,
            &oracle_user,
            "ora_reader_pw",
            &tz,
        );
        let ora_src = OracleEngineSource::new(OracleClient::new(
            OracleConnector::new(ora_cfg, Arc::clone(&secrets)).unwrap(),
        ));
        let spec = TableSpec {
            table: logical_table.clone(),
            owner: oracle_owner.to_uppercase(),
            source_table: ora_base.clone(),
            cdc_table: Some((ora_cdc.clone(), CdcColumnNames::default())),
            mode: SyncMode::Cdc,
            meta: MetaColumnNames::defaults(),
            meta_version: Some(1),
            schema_options: SourceSchemaOptions::default(),
            doris: DorisLocation {
                log_db: doris_log_db.clone(),
                log_table: logical_table.clone(),
                raw_db: doris_raw_db.clone(),
                raw_table: logical_table.clone(),
                raw_v_db: doris_view_db.clone(),
            },
            ddl_options: DdlOptions {
                buckets: Some(1),
                replication_num: Some(1),
            },
            max_wait_ms: None,
            cdc_capture: Default::default(),
            accept_dst_fallback_risk: false,
            accept_tied_order_risk: false,
            accept_late_commit_risk: false,
            tuning: Default::default(),
            hole_suspect_after: None,
            raw_partition: None,
        };
        let rep = bootstrap_table(&ora_src, &doris, &spec)
            .await
            .expect("bootstrap_table idempotent existing check");
        assert!(rep.report.is_clean(), "drift after idempotent ensure: {:?}", rep.report.diffs);
        ctx.add_source(Arc::new(ora_src)).unwrap();
        ctx.put_table(rep.entry(&spec, "ora_mfga")).unwrap();

        // 5. Start RunningWorker with real PipelineJobExecutor and enqueue a CdcStream job
        let executor = Arc::new(PipelineJobExecutor::new(ctx.clone()));
        let worker_cfg = WorkerConfig {
            worker_id: "wk-cdc-it".into(),
            health_bind: "127.0.0.1:0".into(),
            tables: vec![],
            poll_interval_ms: 50,
            heartbeat_interval_secs: 2,
            heartbeat_ttl_secs: 10,
            lease_ttl_secs: 10,
            lease_renew_interval_secs: 2,
            shutdown_deadline_secs: 15,
            ..WorkerConfig::default()
        };
        let worker = RunningWorker::start(worker_cfg, stores, Arc::clone(&executor) as _, alerts)
            .await
            .expect("start worker");

        let job = JobSpec::new(
            &logical_table,
            JobAction::CdcStream(CdcStreamParams {
                source: Some("ora_mfga".into()),
                poll_interval_ms: Some(100),
                batch_size: Some(100),
            }),
        );
        local
            .enqueue(job.into_split(77001, 77001).unwrap())
            .await
            .unwrap();

        // 6. Execute live Oracle INSERT / UPDATE / DELETE DML while worker streams CDC
        {
            let dsn = oracle_dsn.clone();
            let own = oracle_owner.clone();
            let pw = oracle_owner_password.clone();
            let base = ora_base.clone();
            tokio::task::spawn_blocking(move || {
                let conn = oracle::Connection::connect(&own, &pw, &dsn).unwrap();
                conn.execute(
                    &format!(
                        "INSERT INTO {base} (LOT_ID, SEQ_NO, QTY, STATUS) VALUES ('L1', 1, 10.5000, 'NEW')"
                    ),
                    &[],
                )
                .unwrap();
                conn.execute(
                    &format!(
                        "INSERT INTO {base} (LOT_ID, SEQ_NO, QTY, STATUS) VALUES ('L2', 2, 20.0000, 'RUN')"
                    ),
                    &[],
                )
                .unwrap();
                conn.execute(
                    &format!(
                        "INSERT INTO {base} (LOT_ID, SEQ_NO, QTY, STATUS) VALUES ('L3', 3, 30.0000, 'DEL_ME')"
                    ),
                    &[],
                )
                .unwrap();
                conn.commit().unwrap();

                conn.execute(
                    &format!(
                        "UPDATE {base} SET QTY = 99.2500, STATUS = 'DONE' WHERE LOT_ID = 'L1' AND SEQ_NO = 1"
                    ),
                    &[],
                )
                .unwrap();
                conn.execute(
                    &format!("DELETE FROM {base} WHERE LOT_ID = 'L3' AND SEQ_NO = 3"),
                    &[],
                )
                .unwrap();
                conn.commit().unwrap();
            })
            .await
            .unwrap();
        }

        // 7. Poll Doris raw_v until converged with Oracle state: L1=(99.2500, DONE), L2=(20.0000, RUN)
        let mut expected = BTreeMap::new();
        expected.insert(("L1".to_string(), 1i64), ("99.2500".to_string(), "DONE".to_string()));
        expected.insert(("L2".to_string(), 2i64), ("20.0000".to_string(), "RUN".to_string()));

        let start = Instant::now();
        let deadline = Duration::from_secs(30);
        let mut converged = false;
        while start.elapsed() < deadline {
            let rows = doris
                .query(&format!(
                    "SELECT LOT_ID, SEQ_NO, CAST(QTY AS STRING), STATUS \
                     FROM `{doris_view_db}`.`{logical_table}`"
                ))
                .await
                .unwrap_or_default();
            let got: BTreeMap<(String, i64), (String, String)> = rows
                .into_iter()
                .map(|r| {
                    (
                        (r.get::<String, _>(0).unwrap(), r.get::<i64, _>(1).unwrap()),
                        (r.get::<String, _>(2).unwrap(), r.get::<String, _>(3).unwrap()),
                    )
                })
                .collect();
            if got == expected {
                converged = true;
                break;
            }
            tokio::time::sleep(Duration::from_millis(150)).await;
        }
        assert!(
            converged,
            "Doris raw_v did not converge with Oracle CDC stream within {deadline:?}"
        );

        // Cleanly stop the streaming job & worker
        executor.context().shutdown.request_shutdown();
        worker.shutdown().await.expect("worker shutdown");

        Ok::<(), String>(())
    }
    .await;

    // Unconditional cleanup of Doris DBs and Oracle fixture
    for d in [&doris_view_db, &doris_raw_db, &doris_log_db] {
        let _ = doris
            .query(&format!("DROP DATABASE IF EXISTS `{d}` FORCE"))
            .await;
    }
    let dsn = oracle_dsn.clone();
    let own = oracle_owner.clone();
    let pw = oracle_owner_password.clone();
    let base = ora_base.clone();
    let _ = tokio::task::spawn_blocking(move || {
        if let Ok(conn) = oracle::Connection::connect(&own, &pw, &dsn) {
            drop_oracle_cdc_fixture(&conn, &base);
        }
    })
    .await;

    test_res.unwrap();
}
