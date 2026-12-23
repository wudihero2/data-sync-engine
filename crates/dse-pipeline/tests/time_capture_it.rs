//! Live end-to-end test of CDC time capture (no sequence): Oracle -> engine -> Doris log ->
//! raw. One random owner holds two tables with the no-sequence trigger templates of
//! `dev/spikes/cdc-time-capture/templates/`:
//!
//! - `TU_*`: template A (U-only), inserts, updates and deletes;
//! - `TB_*`: template B (B+U only on a key change), including primary key changes;
//! - a transaction on `TU_*` that stays open past the fast path and commits late; the sweep
//!   must backfill it, and its queue row reaches the log exactly once.
//!
//! Both streams run at once with test-sized knobs (settle 120 s, sweep 5 s). Budget: about
//! 90 s, most of it waiting for the late row's minute bucket to complete. Run inside the
//! Linux container (`scripts/it.sh --chunk pipeline-time`).
//!
//! Environment (DSE_IT_REQUIRED=1 makes a missing variable a failure): DSE_ORACLE_DSN,
//! DSE_ORACLE_USER / _PASSWORD / _OWNER / _OWNER_PASSWORD, DSE_DORIS_MYSQL_HOST,
//! DSE_DORIS_MYSQL_PORT, DSE_DORIS_USER, DSE_DORIS_PASSWORD, optional DSE_DORIS_BE_HOST.
#![cfg(feature = "it")]

use async_trait::async_trait;
use dse_coord_local::Local;
use dse_core::traits::SecretProvider;
use dse_core::{CdcCaptureSpec, Error, Result};
use dse_engine::MemoryNotifier;
use dse_jobs::CdcStreamParams;
use dse_pipeline::bootstrap::bootstrap_into;
use dse_pipeline::schema::DorisLocation;
use dse_pipeline::{
    CdcHandle, OracleEngineSource, PipelineContext, PipelineSettings, Sinks, Stores, SyncMode,
    TableSpec, WallClock,
};
use dse_sink_doris::Doris;
use dse_sink_doris::ddl::DdlOptions;
use dse_source_oracle::{CdcColumnNames, OracleConfig, SourceSchemaOptions};
use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;
use std::time::{Duration, Instant};

struct Env {
    dsn: String,
    user: String,
    password: String,
    owner: String,
    owner_password: String,
    doris_host: String,
    doris_port: u16,
    doris_user: String,
    doris_password: String,
    be_host: Option<String>,
}

fn env() -> Option<Env> {
    let required = std::env::var("DSE_IT_REQUIRED").as_deref() == Ok("1");
    let get = |k: &str| match std::env::var(k).ok().filter(|v| !v.is_empty()) {
        Some(v) => Some(v),
        None if required => panic!("DSE_IT_REQUIRED=1 but {k} is not set"),
        None => {
            eprintln!("skipping: {k} not set");
            None
        }
    };
    Some(Env {
        dsn: get("DSE_ORACLE_DSN")?,
        user: get("DSE_ORACLE_USER")?,
        password: get("DSE_ORACLE_PASSWORD")?,
        owner: get("DSE_ORACLE_OWNER")?,
        owner_password: get("DSE_ORACLE_OWNER_PASSWORD")?,
        doris_host: get("DSE_DORIS_MYSQL_HOST")?,
        doris_port: std::env::var("DSE_DORIS_MYSQL_PORT")
            .ok()
            .and_then(|p| p.parse().ok())
            .unwrap_or(9030),
        doris_user: std::env::var("DSE_DORIS_USER").unwrap_or_else(|_| "root".into()),
        doris_password: std::env::var("DSE_DORIS_PASSWORD").unwrap_or_default(),
        be_host: std::env::var("DSE_DORIS_BE_HOST")
            .ok()
            .filter(|v| !v.is_empty()),
    })
}

struct Secrets(HashMap<String, String>);
#[async_trait]
impl SecretProvider for Secrets {
    async fn resolve(&self, r: &str) -> Result<String> {
        self.0.get(r).cloned().ok_or(Error::NotFound)
    }
}

fn owner_conn(env: &Env) -> oracle::Connection {
    oracle::Connection::connect(&env.owner, &env.owner_password, &env.dsn).expect("owner connect")
}

/// IANA zone matching the Oracle server clock (`SYSTIMESTAMP` feeds CDC_CREATED_AT).
fn server_tz(c: &oracle::Connection) -> String {
    let (h, m): (i32, i32) = c
        .query_row_as(
            "SELECT EXTRACT(TIMEZONE_HOUR FROM SYSTIMESTAMP), \
             EXTRACT(TIMEZONE_MINUTE FROM SYSTIMESTAMP) FROM DUAL",
            &[],
        )
        .unwrap();
    assert_eq!(m, 0, "server offset with minutes is not supported here");
    match h {
        0 => "UTC".into(),
        h if h > 0 => format!("Etc/GMT-{h}"),
        h => format!("Etc/GMT+{}", -h),
    }
}

const COLS: &str = "ORDER_ID NUMBER(19) NOT NULL, LOT_ID VARCHAR2(64), STATUS VARCHAR2(32), \
                    QTY NUMBER(12, 2), UPDATED_AT TIMESTAMP(6)";
const LIST: &str = "ORDER_ID, LOT_ID, STATUS, QTY, UPDATED_AT";

/// Source table, queue table (template 01 without partitioning) and the trigger: template A
/// (U-only) or template B (B row only when ORDER_ID changes); `scn` adds `CDC_SCN` from
/// `DBMS_FLASHBACK.GET_SYSTEM_CHANGE_NUMBER` (template 04; the IT owner has the grant).
fn create_time_table(c: &oracle::Connection, t: &str, reader: &str, b_rows: bool, scn: bool) {
    let (scn_col, scn_val, scn_decl) = if scn {
        (
            "CDC_SCN, ",
            "v_scn, ",
            " v_scn NUMBER(19) := DBMS_FLASHBACK.GET_SYSTEM_CHANGE_NUMBER;",
        )
    } else {
        ("", "", "")
    };
    let img = |p: &str| {
        LIST.split(", ")
            .map(|col| format!(":{p}.{col}"))
            .collect::<Vec<_>>()
            .join(", ")
    };
    let ins = |p: &str, op: &str| {
        format!(
            "INSERT INTO {t}_CDC (CDC_CREATED_AT, {scn_col}OP_TYPE, {LIST}) VALUES (v_ts, \
             {scn_val}'{op}', {});",
            img(p)
        )
    };
    let update = if b_rows {
        format!(
            "IF :OLD.ORDER_ID <> :NEW.ORDER_ID THEN {} END IF; {}",
            ins("OLD", "B"),
            ins("NEW", "U")
        )
    } else {
        ins("NEW", "U")
    };
    for sql in [
        format!("CREATE TABLE {t} ({COLS}, CONSTRAINT {t}_PK PRIMARY KEY (ORDER_ID))"),
        format!(
            "CREATE TABLE {t}_CDC (CDC_CREATED_AT TIMESTAMP(6) NOT NULL, {} OP_TYPE CHAR(1) \
             NOT NULL, {COLS}, CONSTRAINT {t}_CK CHECK (OP_TYPE IN ('I', 'B', 'U', 'D')))",
            if scn { "CDC_SCN NUMBER(19)," } else { "" }
        ),
        format!("CREATE INDEX {t}_CDC_TS ON {t}_CDC (CDC_CREATED_AT)"),
        format!(
            "CREATE OR REPLACE TRIGGER {t}_TRG AFTER INSERT OR UPDATE OR DELETE ON {t} \
             FOR EACH ROW DECLARE v_ts TIMESTAMP(6) := SYSTIMESTAMP;{scn_decl} BEGIN \
             IF INSERTING THEN {} ELSIF UPDATING THEN {update} ELSIF DELETING THEN {} \
             END IF; END;",
            ins("NEW", "I"),
            ins("OLD", "D"),
        ),
        format!("GRANT SELECT ON {t} TO {reader}"),
        format!("GRANT SELECT ON {t}_CDC TO {reader}"),
    ] {
        c.execute(&sql, &[])
            .unwrap_or_else(|e| panic!("{sql}: {e}"));
    }
}

fn drop_time_table(c: &oracle::Connection, t: &str) {
    for sql in [
        format!("DROP TABLE {t} PURGE"),
        format!("DROP TABLE {t}_CDC PURGE"),
    ] {
        let _ = c.execute(&sql, &[]);
    }
}

/// ORDER_ID -> (STATUS, QTY in cents).
type Rows = BTreeMap<i64, (Option<String>, Option<i64>)>;

fn oracle_rows(c: &oracle::Connection, t: &str) -> Rows {
    let sql = format!("SELECT ORDER_ID, STATUS, QTY * 100 FROM {t}");
    c.query(&sql, &[])
        .unwrap()
        .map(|r| {
            let r = r.unwrap();
            (r.get(0).unwrap(), (r.get(1).unwrap(), r.get(2).unwrap()))
        })
        .collect()
}

async fn doris_rows(doris: &Doris, view: &str) -> Rows {
    doris
        .query(&format!(
            "SELECT ORDER_ID, STATUS, CAST(QTY * 100 AS BIGINT) FROM {view}"
        ))
        .await
        .unwrap()
        .into_iter()
        .map(|r| {
            (
                r.get::<i64, _>(0).unwrap(),
                (
                    r.get::<Option<String>, _>(1).unwrap(),
                    r.get::<Option<i64>, _>(2).unwrap(),
                ),
            )
        })
        .collect()
}

const INS: &str = "INSERT INTO {t} (ORDER_ID, LOT_ID, STATUS, QTY, UPDATED_AT) VALUES \
                   (:1, :2, :3, :4 / 100, SYSTIMESTAMP)";
const UPD: &str = "UPDATE {t} SET STATUS = :1, QTY = :2 / 100 WHERE ORDER_ID = :3";
const REKEY: &str = "UPDATE {t} SET ORDER_ID = :1 WHERE ORDER_ID = :2";
const DEL: &str = "DELETE FROM {t} WHERE ORDER_ID = :1";

fn sql(tpl: &str, t: &str) -> String {
    tpl.replace("{t}", t)
}

/// A deterministic workload: 40 inserts, 30 updates, 6 deletes and (with `rekey`) 8 primary
/// key changes, committed in small transactions a little apart.
fn workload(c: &oracle::Connection, t: &str, rekey: bool) {
    for i in 0..40_i64 {
        c.execute(&sql(INS, t), &[&i, &format!("LOT{i}"), &"NEW", &(i * 125)])
            .unwrap();
        if i % 5 == 4 {
            c.commit().unwrap();
            std::thread::sleep(Duration::from_millis(100));
        }
    }
    c.commit().unwrap();
    for i in 0..30_i64 {
        c.execute(&sql(UPD, t), &[&"RUN", &(i * 7 + 1), &(i % 20)])
            .unwrap();
    }
    c.commit().unwrap();
    if rekey {
        for i in 20..28_i64 {
            c.execute(&sql(REKEY, t), &[&(i + 1000), &i]).unwrap();
            c.commit().unwrap();
        }
        // A key change followed by an update of the new key in the same transaction.
        c.execute(&sql(UPD, t), &[&"HOLD", &99_i64, &1020_i64])
            .unwrap();
        c.commit().unwrap();
    }
    for i in 30..36_i64 {
        c.execute(&sql(DEL, t), &[&i]).unwrap();
    }
    c.commit().unwrap();
}

fn capture() -> CdcCaptureSpec {
    CdcCaptureSpec {
        settle_window_secs: Some(120),
        sweep_interval_secs: Some(5),
        safety_lag_ms: Some(1_000),
        max_span_secs: Some(30),
        ..CdcCaptureSpec::time()
    }
}

#[tokio::test]
async fn time_capture_u_only_bu_and_late_commit_converge() {
    let Some(env) = env() else { return };
    let env = Arc::new(env);
    let started = Instant::now();
    let suffix: String = uuid::Uuid::new_v4().simple().to_string()[..6].to_uppercase();
    let (tu, tb) = (format!("TU_{suffix}"), format!("TB_{suffix}"));
    // Review TC-2 (b): a template-B table with CDC_SCN (the SCN __seq layout).
    let ts = format!("TS_{suffix}");
    let db = format!("dse_it_{}", uuid::Uuid::new_v4().simple());
    eprintln!("Oracle tables {tu}, {tb}, {ts}; Doris database {db}");

    let (e2, tu2, tb2, ts2) = (Arc::clone(&env), tu.clone(), tb.clone(), ts.clone());
    let tz = tokio::task::spawn_blocking(move || {
        let c = owner_conn(&e2);
        create_time_table(&c, &tu2, &e2.user, false, false);
        create_time_table(&c, &tb2, &e2.user, true, false);
        create_time_table(&c, &ts2, &e2.user, true, true);
        server_tz(&c)
    })
    .await
    .unwrap();

    let doris = Doris::new(
        &env.doris_host,
        env.doris_port,
        &env.doris_user,
        &env.doris_password,
        Duration::from_secs(5),
        Duration::from_secs(120),
    )
    .unwrap();
    let be = env.be_host.clone();
    doris
        .discover(move |h, p| format!("http://{}:{p}", be.as_deref().unwrap_or(h)))
        .await
        .unwrap();
    for d in [db.clone(), format!("{db}_v")] {
        doris
            .query(&format!("CREATE DATABASE `{d}`"))
            .await
            .unwrap();
    }

    let (env2, doris2, db2, tu2, tb2, ts2) = (
        Arc::clone(&env),
        doris.clone(),
        db.clone(),
        tu.clone(),
        tb.clone(),
        ts.clone(),
    );
    let result = tokio::spawn(async move {
        tokio::time::timeout(
            Duration::from_secs(150),
            body(env2, doris2, db2, tz, tu2, tb2, ts2),
        )
        .await
        .expect("test timed out");
    })
    .await;

    for d in [format!("{db}_v"), db.clone()] {
        let _ = doris
            .query(&format!("DROP DATABASE IF EXISTS `{d}` FORCE"))
            .await;
    }
    let e2 = Arc::clone(&env);
    let _ = tokio::task::spawn_blocking(move || {
        let c = owner_conn(&e2);
        drop_time_table(&c, &tu);
        drop_time_table(&c, &tb);
        drop_time_table(&c, &ts);
    })
    .await;
    eprintln!("total {:?}", started.elapsed());
    if let Err(e) = result {
        std::panic::resume_unwind(e.into_panic());
    }
}

async fn body(
    env: Arc<Env>,
    doris: Doris,
    db: String,
    tz: String,
    tu: String,
    tb: String,
    ts: String,
) {
    let secrets = Arc::new(Secrets(HashMap::from([(
        "mfga".to_string(),
        env.password.clone(),
    )])));
    let src = OracleEngineSource::connect(
        OracleConfig::new("MFGA", &env.dsn, &env.user, "mfga", &tz),
        secrets.clone(),
    )
    .unwrap()
    // Idle streams share one grouped probe (serial and time tables alike).
    .with_grouped_probe(true);
    let settings = PipelineSettings {
        poll_interval: Duration::from_millis(200),
        max_wait: Duration::from_millis(300),
        ..PipelineSettings::default()
    };
    let clock = Arc::new(WallClock);
    let local = Arc::new(Local::new(clock.clone()));
    let (sinks, _) =
        Sinks::doris(doris.clone(), "it-worker", settings.backup_retention, None).unwrap();
    let notifier = Arc::new(MemoryNotifier::new());
    let ctx = PipelineContext::new(
        "it-worker",
        Stores {
            leases: local.clone(),
            state: local.clone(),
            limiter: local.clone(),
        },
        notifier.clone(),
        clock,
        secrets,
        sinks,
        settings,
    )
    .with_config_store(local.clone());
    ctx.add_source(Arc::new(src.clone())).unwrap();

    let mut handles = Vec::new();
    for t in [&tu, &tb, &ts] {
        let table = t.to_lowercase();
        let spec = TableSpec {
            table: table.clone(),
            owner: env.owner.clone(),
            source_table: t.clone(),
            cdc_table: Some((format!("{t}_CDC"), CdcColumnNames::default())),
            mode: SyncMode::Cdc,
            meta: Default::default(),
            meta_version: Some(1),
            schema_options: SourceSchemaOptions::default(),
            doris: DorisLocation::new(&table, &db, &db, &format!("{db}_v")),
            ddl_options: DdlOptions {
                buckets: Some(1),
                replication_num: Some(1),
            },
            max_wait_ms: None,
            cdc_capture: CdcCaptureSpec {
                scn_column: (t == &ts).then(|| "CDC_SCN".to_string()),
                ..capture()
            },
            accept_dst_fallback_risk: false,
            accept_tied_order_risk: false,
        };
        let rep = bootstrap_into(&ctx, &src, &[], &doris, &spec)
            .await
            .unwrap();
        assert!(rep.report.is_clean(), "{:?}", rep.report.diffs);
        assert!(rep.schema.is_time_mode());
        let h = CdcHandle::start(&ctx, &table, CdcStreamParams::default(), 1)
            .await
            .unwrap();
        let (h2, ctx2) = (Arc::clone(&h), ctx.clone());
        let task = tokio::spawn(async move { h2.run(&ctx2).await });
        handles.push((table, h, task));
    }
    eprintln!("streams started at {:?}", Instant::now());

    // The late transaction opens first and commits after the fast path has passed its rows.
    let (e2, tu2) = (Arc::clone(&env), tu.clone());
    let late = std::thread::spawn(move || {
        let c = owner_conn(&e2);
        c.execute(&sql(INS, &tu2), &[&9_001_i64, &"LATE", &"LATE", &4_200_i64])
            .unwrap();
        std::thread::sleep(Duration::from_secs(8));
        c.commit().unwrap();
    });
    let (e2, tu2, tb2, ts2) = (Arc::clone(&env), tu.clone(), tb.clone(), ts.clone());
    tokio::task::spawn_blocking(move || {
        let c = owner_conn(&e2);
        workload(&c, &tu2, false);
        workload(&c, &tb2, true);
        workload(&c, &ts2, true);
        // One transaction: key 7001 -> 7002 -> 7001, then two updates of 7001. Its
        // statements may share one SCN; (SCN, created_at, op) must order them.
        c.execute(&sql(INS, &ts2), &[&7_001_i64, &"TX", &"NEW", &100_i64])
            .unwrap();
        c.commit().unwrap();
        c.execute(&sql(REKEY, &ts2), &[&7_002_i64, &7_001_i64])
            .unwrap();
        c.execute(&sql(REKEY, &ts2), &[&7_001_i64, &7_002_i64])
            .unwrap();
        c.execute(&sql(UPD, &ts2), &[&"MID", &200_i64, &7_001_i64])
            .unwrap();
        c.execute(&sql(UPD, &ts2), &[&"LAST", &300_i64, &7_001_i64])
            .unwrap();
        c.commit().unwrap();
    })
    .await
    .unwrap();
    tokio::task::spawn_blocking(move || late.join().unwrap())
        .await
        .unwrap();

    // Converge: raw_v equals the source for both tables (the late row needs a sweep after
    // its minute bucket completes, so allow up to 100 s).
    let start = Instant::now();
    for t in [&tu, &tb, &ts] {
        let view = format!("`{db}_v`.`{}`", t.to_lowercase());
        loop {
            let (e2, t2) = (Arc::clone(&env), t.clone());
            let want = tokio::task::spawn_blocking(move || oracle_rows(&owner_conn(&e2), &t2))
                .await
                .unwrap();
            let got = doris_rows(&doris, &view).await;
            if want == got {
                eprintln!(
                    "{t}: converged on {} rows after {:?}",
                    want.len(),
                    start.elapsed()
                );
                break;
            }
            if start.elapsed() > Duration::from_secs(100) {
                panic!(
                    "{t} did not converge: oracle {} rows, doris {} rows; alerts {:?}",
                    want.len(),
                    got.len(),
                    notifier.alerts()
                );
            }
            tokio::time::sleep(Duration::from_millis(500)).await;
        }
    }
    let tu_rows = doris_rows(&doris, &format!("`{db}_v`.`{}`", tu.to_lowercase())).await;
    assert!(tu_rows.contains_key(&9_001), "late row in raw_v");
    let tb_rows = doris_rows(&doris, &format!("`{db}_v`.`{}`", tb.to_lowercase())).await;
    assert!(
        tb_rows.contains_key(&1_020) && !tb_rows.contains_key(&20),
        "key change applied"
    );
    let ts_rows = doris_rows(&doris, &format!("`{db}_v`.`{}`", ts.to_lowercase())).await;
    assert!(
        ts_rows.contains_key(&7_001) && !ts_rows.contains_key(&7_002),
        "A -> B -> A in one transaction leaves no phantom row: {:?}",
        ts_rows.get(&7_002)
    );
    // The SCN layout reached Doris as positive LARGEINTs below 2^122 (the convergence above
    // shows Doris orders them like the engine).
    let r = doris
        .query(&format!(
            "SELECT CAST(MIN(__seq) > 0 AND MAX(__seq) < CAST('5316911983139663491615228241121378304' AS LARGEINT) AS INT) \
             FROM `{db}`.`{}_log`",
            ts.to_lowercase()
        ))
        .await
        .unwrap();
    let in_range: i64 = r[0].get(0).unwrap();
    assert_eq!(
        in_range, 1,
        "SCN-layout __seq values are positive LARGEINTs below 2^122"
    );

    // Every queue row reached the log exactly once (no crash in this run).
    for t in [&tu, &tb, &ts] {
        let (e2, t2) = (Arc::clone(&env), t.clone());
        let queued: i64 = tokio::task::spawn_blocking(move || {
            owner_conn(&e2)
                .query_row_as(&format!("SELECT COUNT(*) FROM {t2}_CDC"), &[])
                .unwrap()
        })
        .await
        .unwrap();
        let r = doris
            .query(&format!(
                "SELECT COUNT(*), COUNT(DISTINCT __cdc_rowid) FROM `{db}`.`{}_log`",
                t.to_lowercase()
            ))
            .await
            .unwrap();
        let (n, distinct): (i64, i64) = (r[0].get(0).unwrap(), r[0].get(1).unwrap());
        assert_eq!(distinct, queued, "{t}: every queue row is in the log");
        assert_eq!(n, distinct, "{t}: no queue row was logged twice");
    }
    assert!(
        !notifier.alerts().iter().any(|a| a.0.contains("DSE-013")),
        "no deletion alert: {:?}",
        notifier.alerts()
    );

    for (table, h, task) in handles {
        h.stop();
        let stats = task.await.unwrap().unwrap();
        eprintln!("{table} stream stats: {stats:?}");
        h.shutdown(&ctx).await.unwrap();
    }
}

/// A PipelineContext over local stores and the live Doris, with MFGA registered.
async fn live_ctx(
    env: &Env,
    doris: &Doris,
    tz: &str,
) -> (PipelineContext, OracleEngineSource, Arc<MemoryNotifier>) {
    let secrets = Arc::new(Secrets(HashMap::from([(
        "mfga".to_string(),
        env.password.clone(),
    )])));
    let src = OracleEngineSource::connect(
        OracleConfig::new("MFGA", &env.dsn, &env.user, "mfga", tz),
        secrets.clone(),
    )
    .unwrap();
    let settings = PipelineSettings {
        poll_interval: Duration::from_millis(200),
        max_wait: Duration::from_millis(300),
        catchup_timeout: Duration::from_secs(60),
        target_splits: 2,
        ..PipelineSettings::default()
    };
    let clock = Arc::new(WallClock);
    let local = Arc::new(Local::new(clock.clone()));
    let (sinks, _) =
        Sinks::doris(doris.clone(), "it-worker", settings.backup_retention, None).unwrap();
    let notifier = Arc::new(MemoryNotifier::new());
    let ctx = PipelineContext::new(
        "it-worker",
        Stores {
            leases: local.clone(),
            state: local.clone(),
            limiter: local.clone(),
        },
        notifier.clone(),
        clock,
        secrets,
        sinks,
        settings,
    )
    .with_config_store(local.clone());
    ctx.add_source(Arc::new(src.clone())).unwrap();
    (ctx, src, notifier)
}

/// DataInit of a time-capture table while it is written (docs/cdc-time-capture.md 7.9): rows
/// that exist only in the source table (inserted with the trigger disabled) reach raw through
/// the snapshot, changes during the rebuild through the stream, and a transaction open across
/// the snapshot commits during the catch-up. Budget: about 40 s.
#[tokio::test]
async fn time_capture_data_init_under_writes_converges() {
    let Some(env) = env() else { return };
    let env = Arc::new(env);
    let started = Instant::now();
    let suffix: String = uuid::Uuid::new_v4().simple().to_string()[..6].to_uppercase();
    let td = format!("TD_{suffix}");
    let db = format!("dse_it_{}", uuid::Uuid::new_v4().simple());
    eprintln!("Oracle table {td}; Doris database {db}");

    let (e2, td2) = (Arc::clone(&env), td.clone());
    let tz = tokio::task::spawn_blocking(move || {
        let c = owner_conn(&e2);
        create_time_table(&c, &td2, &e2.user, false, false);
        // 100 rows that never went through the queue: only the snapshot can bring them.
        c.execute(&format!("ALTER TRIGGER {td2}_TRG DISABLE"), &[])
            .unwrap();
        for i in 0..100_i64 {
            c.execute(
                &sql(INS, &td2),
                &[&i, &format!("SEED{i}"), &"SEED", &(i * 10)],
            )
            .unwrap();
        }
        c.commit().unwrap();
        c.execute(&format!("ALTER TRIGGER {td2}_TRG ENABLE"), &[])
            .unwrap();
        server_tz(&c)
    })
    .await
    .unwrap();

    let doris = Doris::new(
        &env.doris_host,
        env.doris_port,
        &env.doris_user,
        &env.doris_password,
        Duration::from_secs(5),
        Duration::from_secs(120),
    )
    .unwrap();
    let be = env.be_host.clone();
    doris
        .discover(move |h, p| format!("http://{}:{p}", be.as_deref().unwrap_or(h)))
        .await
        .unwrap();
    for d in [db.clone(), format!("{db}_v")] {
        doris
            .query(&format!("CREATE DATABASE `{d}`"))
            .await
            .unwrap();
    }
    let (env2, doris2, db2, td2) = (Arc::clone(&env), doris.clone(), db.clone(), td.clone());
    let result = tokio::spawn(async move {
        tokio::time::timeout(
            Duration::from_secs(120),
            data_init_body(env2, doris2, db2, tz, td2),
        )
        .await
        .expect("test timed out");
    })
    .await;
    for d in [format!("{db}_v"), db.clone()] {
        let _ = doris
            .query(&format!("DROP DATABASE IF EXISTS `{d}` FORCE"))
            .await;
    }
    let e2 = Arc::clone(&env);
    let _ = tokio::task::spawn_blocking(move || drop_time_table(&owner_conn(&e2), &td)).await;
    eprintln!("total {:?}", started.elapsed());
    if let Err(e) = result {
        std::panic::resume_unwind(e.into_panic());
    }
}

async fn data_init_body(env: Arc<Env>, doris: Doris, db: String, tz: String, td: String) {
    let (ctx, src, notifier) = live_ctx(&env, &doris, &tz).await;
    let table = td.to_lowercase();
    let spec = TableSpec {
        table: table.clone(),
        owner: env.owner.clone(),
        source_table: td.clone(),
        cdc_table: Some((format!("{td}_CDC"), CdcColumnNames::default())),
        mode: SyncMode::Cdc,
        meta: Default::default(),
        meta_version: Some(1),
        schema_options: SourceSchemaOptions::default(),
        doris: DorisLocation::new(&table, &db, &db, &format!("{db}_v")),
        ddl_options: DdlOptions {
            buckets: Some(1),
            replication_num: Some(1),
        },
        max_wait_ms: None,
        cdc_capture: capture(),
        accept_dst_fallback_risk: false,
        accept_tied_order_risk: false,
    };
    bootstrap_into(&ctx, &src, &[], &doris, &spec)
        .await
        .unwrap();
    let h = CdcHandle::start(&ctx, &table, CdcStreamParams::default(), 1)
        .await
        .unwrap();
    let (h2, ctx2) = (Arc::clone(&h), ctx.clone());
    let stream = tokio::spawn(async move { h2.run(&ctx2).await });

    // Writes during the rebuild: updates of seed rows, new rows, deletes, and one transaction
    // that opens before the snapshot and commits a few seconds into the rebuild.
    let (e2, td2) = (Arc::clone(&env), td.clone());
    let writer = std::thread::spawn(move || {
        let c = owner_conn(&e2);
        let long = owner_conn(&e2);
        long.execute(&sql(UPD, &td2), &[&"LONG", &7_777_i64, &5_i64])
            .unwrap();
        for i in 0..40_i64 {
            c.execute(&sql(UPD, &td2), &[&"RUN", &(i * 3), &(i * 2 % 100)])
                .unwrap();
            c.execute(&sql(INS, &td2), &[&(500 + i), &"NEW", &"NEW", &i])
                .unwrap();
            if i % 4 == 3 {
                c.execute(&sql(DEL, &td2), &[&(90 + i / 4)]).unwrap();
            }
            c.commit().unwrap();
            if i == 10 {
                long.commit().unwrap();
            }
            std::thread::sleep(Duration::from_millis(250));
        }
    });
    tokio::time::sleep(Duration::from_millis(500)).await;
    let di_started = Instant::now();
    let out = dse_pipeline::runners::run_data_init(
        &ctx,
        &table,
        &dse_jobs::DataInitParams::default(),
        77,
    )
    .await
    .unwrap();
    eprintln!("DataInit {out:?} in {:?}", di_started.elapsed());
    assert_eq!((out.target, out.captured_serial), ("cdc", None));
    tokio::task::spawn_blocking(move || writer.join().unwrap())
        .await
        .unwrap();

    let view = format!("`{db}_v`.`{table}`");
    let start = Instant::now();
    loop {
        let (e2, t2) = (Arc::clone(&env), td.clone());
        let want = tokio::task::spawn_blocking(move || oracle_rows(&owner_conn(&e2), &t2))
            .await
            .unwrap();
        let got = doris_rows(&doris, &view).await;
        if want == got {
            eprintln!(
                "{td}: converged on {} rows after {:?}",
                want.len(),
                start.elapsed()
            );
            assert!(got.contains_key(&0) && got[&5].0.as_deref() == Some("LONG"));
            break;
        }
        if start.elapsed() > Duration::from_secs(45) {
            let missing: Vec<_> = want
                .keys()
                .filter(|k| !got.contains_key(k))
                .take(5)
                .collect();
            panic!(
                "{td} did not converge: oracle {} rows, doris {} rows (missing e.g. {missing:?}); \
                 alerts {:?}",
                want.len(),
                got.len(),
                notifier.alerts()
            );
        }
        tokio::time::sleep(Duration::from_millis(500)).await;
    }
    h.stop();
    stream.await.unwrap().unwrap();
    h.shutdown(&ctx).await.unwrap();
}

/// Reconcile repair of a time-capture table (docs/cdc-time-capture.md 7.8): 30 queue rows the
/// stream can never see (stamped 400 s back, written after the stream passed that time, the
/// source rows inserted with the trigger disabled) are found by the reconcile, re-fetched by
/// ROWID through the running stream, applied to raw, audited, and then the watermark passes
/// them. Runs in the `oracle-reconcile` chunk. Budget: about 30 s.
#[tokio::test]
async fn time_reconcile_repairs_missed_settled_rows() {
    let Some(env) = env() else { return };
    let env = Arc::new(env);
    let started = Instant::now();
    let suffix: String = uuid::Uuid::new_v4().simple().to_string()[..6].to_uppercase();
    let tr = format!("TR_{suffix}");
    let db = format!("dse_it_{}", uuid::Uuid::new_v4().simple());
    eprintln!("Oracle table {tr}; Doris database {db}");
    let (e2, tr2) = (Arc::clone(&env), tr.clone());
    let tz = tokio::task::spawn_blocking(move || {
        let c = owner_conn(&e2);
        create_time_table(&c, &tr2, &e2.user, false, false);
        server_tz(&c)
    })
    .await
    .unwrap();
    let doris = Doris::new(
        &env.doris_host,
        env.doris_port,
        &env.doris_user,
        &env.doris_password,
        Duration::from_secs(5),
        Duration::from_secs(120),
    )
    .unwrap();
    let be = env.be_host.clone();
    doris
        .discover(move |h, p| format!("http://{}:{p}", be.as_deref().unwrap_or(h)))
        .await
        .unwrap();
    for d in [db.clone(), format!("{db}_v")] {
        doris
            .query(&format!("CREATE DATABASE `{d}`"))
            .await
            .unwrap();
    }
    let (env2, doris2, db2, tr2) = (Arc::clone(&env), doris.clone(), db.clone(), tr.clone());
    let result = tokio::spawn(async move {
        tokio::time::timeout(
            Duration::from_secs(90),
            repair_body(env2, doris2, db2, tz, tr2),
        )
        .await
        .expect("test timed out");
    })
    .await;
    for d in [format!("{db}_v"), db.clone()] {
        let _ = doris
            .query(&format!("DROP DATABASE IF EXISTS `{d}` FORCE"))
            .await;
    }
    let e2 = Arc::clone(&env);
    let _ = tokio::task::spawn_blocking(move || drop_time_table(&owner_conn(&e2), &tr)).await;
    eprintln!("total {:?}", started.elapsed());
    if let Err(e) = result {
        std::panic::resume_unwind(e.into_panic());
    }
}

async fn repair_body(env: Arc<Env>, doris: Doris, db: String, tz: String, tr: String) {
    use dse_engine::EngineSource;
    use dse_pipeline::time_reconcile::{load_time_repair_audit, run_reconcile_time};
    let (ctx, src, notifier) = live_ctx(&env, &doris, &tz).await;
    let ctx = ctx.with_reconcile(Arc::new(dse_pipeline::context::OracleDorisSides {
        sources: HashMap::from([("MFGA".to_string(), src.clone())]),
        doris: doris.clone(),
    }));
    let table = tr.to_lowercase();
    let spec = TableSpec {
        table: table.clone(),
        owner: env.owner.clone(),
        source_table: tr.clone(),
        cdc_table: Some((format!("{tr}_CDC"), CdcColumnNames::default())),
        mode: SyncMode::Cdc,
        meta: Default::default(),
        meta_version: Some(1),
        schema_options: SourceSchemaOptions::default(),
        doris: DorisLocation::new(&table, &db, &db, &format!("{db}_v")),
        ddl_options: DdlOptions {
            buckets: Some(1),
            replication_num: Some(1),
        },
        max_wait_ms: None,
        cdc_capture: capture(),
        accept_dst_fallback_risk: false,
        accept_tied_order_risk: false,
    };
    bootstrap_into(&ctx, &src, &[], &doris, &spec)
        .await
        .unwrap();
    // Capture starts 10 minutes back, so the reconcile has settled buckets right away.
    let now = src.time_probe(&table).await.unwrap().db_now_micros;
    dse_pipeline::stream::edit_checkpoint(&ctx, &table, "MFGA", |s| {
        s.time_capture = Some(dse_core::time_capture::TimeCaptureState::new(
            now - 600_000_000,
        ));
        s.settle_window_secs = Some(120);
        Ok(())
    })
    .await
    .unwrap();
    let h = CdcHandle::start(&ctx, &table, CdcStreamParams::default(), 1)
        .await
        .unwrap();
    let (h2, ctx2) = (Arc::clone(&h), ctx.clone());
    let stream = tokio::spawn(async move { h2.run(&ctx2).await });
    let (e2, t2) = (Arc::clone(&env), tr.clone());
    tokio::task::spawn_blocking(move || {
        let c = owner_conn(&e2);
        for i in 0..10_i64 {
            c.execute(&sql(INS, &t2), &[&i, &"LOT", &"NEW", &i])
                .unwrap();
        }
        c.commit().unwrap();
    })
    .await
    .unwrap();
    // Wait until the stream passed 400 s back by more than the settle window.
    let caught_up = Instant::now();
    loop {
        let cp = ctx.checkpoint(&table).await.unwrap();
        if cp
            .time_capture
            .as_ref()
            .is_some_and(|s| s.hw_ts_micros > now - 60_000_000)
        {
            break;
        }
        assert!(caught_up.elapsed() < Duration::from_secs(30), "no catch-up");
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
    // 30 rows the stream never sees: source rows without the trigger, queue rows stamped
    // 400 s back (below hw - settle, so neither the fast path nor the sweep reads them).
    let before_insert = src.time_probe(&table).await.unwrap().db_now_micros;
    let (e2, t2) = (Arc::clone(&env), tr.clone());
    tokio::task::spawn_blocking(move || {
        let c = owner_conn(&e2);
        c.execute(&format!("ALTER TRIGGER {t2}_TRG DISABLE"), &[])
            .unwrap();
        for i in 900..930_i64 {
            c.execute(&sql(INS, &t2), &[&i, &"MISSED", &"MISSED", &i])
                .unwrap();
        }
        c.execute(
            &format!(
                "INSERT INTO {t2}_CDC (CDC_CREATED_AT, OP_TYPE, {LIST}) \
                 SELECT CAST(SYSTIMESTAMP AS TIMESTAMP(6)) - NUMTODSINTERVAL(400, 'SECOND'), \
                 'I', {LIST} FROM {t2} WHERE ORDER_ID >= :1"
            ),
            &[&900_i64],
        )
        .unwrap();
        c.commit().unwrap();
        c.execute(&format!("ALTER TRIGGER {t2}_TRG ENABLE"), &[])
            .unwrap();
    })
    .await
    .unwrap();
    let after_insert = src.time_probe(&table).await.unwrap().db_now_micros;
    let (stamp_lo, stamp_hi) = (before_insert - 400_000_000, after_insert - 400_000_000);

    let out = run_reconcile_time(&ctx, &table, &dse_jobs::ReconcileParams::default())
        .await
        .unwrap();
    eprintln!("first reconcile: {}", out.summary);
    assert_eq!((out.missing_rowids, out.repair_queued), (30, 30), "{out:?}");
    let stopped = out.reconciled_through_micros.expect("watermark");
    assert!(
        stopped <= stamp_lo,
        "watermark {stopped} must stop before {stamp_lo}"
    );

    let view = format!("`{db}_v`.`{table}`");
    let start = Instant::now();
    loop {
        let (e2, t2) = (Arc::clone(&env), tr.clone());
        let want = tokio::task::spawn_blocking(move || oracle_rows(&owner_conn(&e2), &t2))
            .await
            .unwrap();
        let got = doris_rows(&doris, &view).await;
        let cp = ctx.checkpoint(&table).await.unwrap();
        let repaired = cp
            .time_capture
            .as_ref()
            .is_some_and(|s| s.repair.is_none() && s.last_repair.is_some());
        if want == got && repaired {
            eprintln!(
                "{tr}: repaired, {} rows after {:?}",
                want.len(),
                start.elapsed()
            );
            let done = cp.time_capture.unwrap().last_repair.unwrap();
            assert_eq!((done.requested, done.fetched, done.written), (30, 30, 30));
            break;
        }
        assert!(
            start.elapsed() < Duration::from_secs(30),
            "{tr} not repaired: oracle {} rows, doris {}; alerts {:?}",
            want.len(),
            got.len(),
            notifier.alerts()
        );
        tokio::time::sleep(Duration::from_millis(500)).await;
    }
    let again = run_reconcile_time(&ctx, &table, &dse_jobs::ReconcileParams::default())
        .await
        .unwrap();
    eprintln!("second reconcile: {}", again.summary);
    assert!(again.clean && again.missing_rowids == 0, "{again:?}");
    assert!(again.reconciled_through_micros.unwrap() > stamp_hi);
    let (_, audit) = load_time_repair_audit(ctx.control.config().as_ref(), &table)
        .await
        .unwrap();
    let last = audit.last().unwrap();
    assert_eq!(
        (
            last.status.as_str(),
            last.missing,
            last.fetched,
            last.written
        ),
        ("written", 30, Some(30), Some(30))
    );
    h.stop();
    stream.await.unwrap().unwrap();
    h.shutdown(&ctx).await.unwrap();
}
