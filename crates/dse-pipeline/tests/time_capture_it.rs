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
    dba_user: Option<String>,
    dba_password: Option<String>,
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
    let opt = |k: &str| std::env::var(k).ok().filter(|v| !v.is_empty());
    Some(Env {
        dsn: get("DSE_ORACLE_DSN")?,
        user: get("DSE_ORACLE_USER")?,
        password: get("DSE_ORACLE_PASSWORD")?,
        owner: get("DSE_ORACLE_OWNER")?,
        owner_password: get("DSE_ORACLE_OWNER_PASSWORD")?,
        dba_user: opt("DSE_ORACLE_DBA_USER"),
        dba_password: opt("DSE_ORACLE_DBA_PASSWORD"),
        doris_host: get("DSE_DORIS_MYSQL_HOST")?,
        doris_port: std::env::var("DSE_DORIS_MYSQL_PORT")
            .ok()
            .and_then(|p| p.parse().ok())
            .unwrap_or(9030),
        doris_user: std::env::var("DSE_DORIS_USER").unwrap_or_else(|_| "root".into()),
        doris_password: std::env::var("DSE_DORIS_PASSWORD").unwrap_or_default(),
        be_host: opt("DSE_DORIS_BE_HOST"),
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

/// One reusable Oracle owner session per test (open once, keep across setup/polls/teardown,
/// close on drop). Never open a fresh connection inside a poll loop.
#[derive(Clone)]
struct OwnerConn(Arc<std::sync::Mutex<oracle::Connection>>);

impl OwnerConn {
    async fn open(env: &Arc<Env>) -> Self {
        let e = Arc::clone(env);
        let c = tokio::task::spawn_blocking(move || owner_conn(&e))
            .await
            .unwrap();
        Self(Arc::new(std::sync::Mutex::new(c)))
    }

    async fn with<R, F>(&self, f: F) -> R
    where
        R: Send + 'static,
        F: FnOnce(&oracle::Connection) -> R + Send + 'static,
    {
        let conn = Arc::clone(&self.0);
        tokio::task::spawn_blocking(move || {
            let guard = conn.lock().unwrap_or_else(|e| e.into_inner());
            f(&guard)
        })
        .await
        .unwrap()
    }
}

/// Maximum `V$SYSSTAT 'logons cumulative'` delta allowed across a `time_capture_it` binary run
/// (`pipeline-time` runs 5 tests; `oracle-reconcile` runs 2). Each test opens 1 reused owner
/// session + 0-2 dedicated background writer sessions + up to 4 pooled `OracleEngineSource`
/// sessions (plus 1 shared DBA session for this check and small Oracle background-job headroom).
/// Before reusing connections in poll loops and pooling `OracleEngineSource::connect`,
/// `pipeline-time` churned ~666 logons per run and tripped ORA-12516; with reuse + pooling it
/// uses ~18 logons, well below this bound.
const MAX_RUN_LOGONS_DELTA: i64 = 60;

static LOGONS_DBA_CONN: std::sync::OnceLock<Option<std::sync::Mutex<oracle::Connection>>> =
    std::sync::OnceLock::new();
static LOGONS_RUN_START: std::sync::OnceLock<i64> = std::sync::OnceLock::new();

fn query_logons_cumulative(env: &Env) -> Option<i64> {
    let conn_opt = LOGONS_DBA_CONN.get_or_init(|| {
        let (u, p) = match (&env.dba_user, &env.dba_password) {
            (Some(u), Some(p)) => (u, p),
            _ => return None,
        };
        let c = oracle::Connection::connect(u, p, &env.dsn).expect("dba connect for logons check");
        Some(std::sync::Mutex::new(c))
    });
    let mutex = conn_opt.as_ref()?;
    let guard = mutex.lock().unwrap_or_else(|e| e.into_inner());
    let val: i64 = guard
        .query_row_as(
            "SELECT VALUE FROM V$SYSSTAT WHERE NAME = :1",
            &[&"logons cumulative"],
        )
        .expect("query V$SYSSTAT logons cumulative");
    Some(val)
}

async fn record_run_start_logons(env: &Arc<Env>) {
    if LOGONS_RUN_START.get().is_some() {
        return;
    }
    let e = Arc::clone(env);
    let _ = tokio::task::spawn_blocking(move || {
        if let Some(v) = query_logons_cumulative(&e) {
            let _ = LOGONS_RUN_START.set(v);
        }
    })
    .await;
}

async fn assert_run_logons_bounded(env: &Arc<Env>, test_name: &str) {
    let e = Arc::clone(env);
    let name = test_name.to_string();
    let check = tokio::task::spawn_blocking(move || {
        let &start = LOGONS_RUN_START.get()?;
        let now = query_logons_cumulative(&e)?;
        Some((now - start, start, now))
    })
    .await
    .unwrap();
    if let Some((delta, start, now)) = check {
        eprintln!(
            "[logons] {name}: cumulative run delta = {delta} (start={start}, now={now}, bound={MAX_RUN_LOGONS_DELTA})"
        );
        assert!(
            delta <= MAX_RUN_LOGONS_DELTA,
            "{name}: Oracle logons delta {delta} exceeded bound {MAX_RUN_LOGONS_DELTA} \
             (start={start}, now={now}); a poll loop or helper may be opening connections per iteration"
        );
    }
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
            std::thread::sleep(Duration::from_millis(20));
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
    record_run_start_logons(&env).await;
    let started = Instant::now();
    let suffix: String = uuid::Uuid::new_v4().simple().to_string()[..6].to_uppercase();
    let (tu, tb) = (format!("TU_{suffix}"), format!("TB_{suffix}"));
    // Review TC-2 (b): a template-B table with CDC_SCN (the SCN __seq layout).
    let ts = format!("TS_{suffix}");
    let db = format!("dse_it_{}", uuid::Uuid::new_v4().simple());
    eprintln!("Oracle tables {tu}, {tb}, {ts}; Doris database {db}");

    let owner = OwnerConn::open(&env).await;
    let (e2, tu2, tb2, ts2) = (Arc::clone(&env), tu.clone(), tb.clone(), ts.clone());
    let tz = owner
        .with(move |c| {
            create_time_table(c, &tu2, &e2.user, false, false);
            create_time_table(c, &tb2, &e2.user, true, false);
            create_time_table(c, &ts2, &e2.user, true, true);
            server_tz(c)
        })
        .await;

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

    let (env2, owner2, doris2, db2, tu2, tb2, ts2) = (
        Arc::clone(&env),
        owner.clone(),
        doris.clone(),
        db.clone(),
        tu.clone(),
        tb.clone(),
        ts.clone(),
    );
    let result = tokio::spawn(async move {
        tokio::time::timeout(
            Duration::from_secs(150),
            body(env2, owner2, doris2, db2, tz, tu2, tb2, ts2),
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
    owner
        .with(move |c| {
            drop_time_table(c, &tu);
            drop_time_table(c, &tb);
            drop_time_table(c, &ts);
        })
        .await;
    drop(owner);
    eprintln!("total {:?}", started.elapsed());
    if let Err(e) = result {
        std::panic::resume_unwind(e.into_panic());
    }
    assert_run_logons_bounded(&env, "time_capture_u_only_bu_and_late_commit_converge").await;
}

#[allow(clippy::too_many_arguments)]
async fn body(
    env: Arc<Env>,
    owner: OwnerConn,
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
            accept_late_commit_risk: false,
            tuning: Default::default(),
            hole_suspect_after: None,
            raw_partition: None,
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
    // Hold stays well above safety_lag (1 s) + poll_interval (200 ms) so the fast path advances
    // past the uncommitted row and the minute-bucket sweep must backfill it.
    let late_open = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let (e2, tu2, late_open2) = (Arc::clone(&env), tu.clone(), Arc::clone(&late_open));
    let late = std::thread::spawn(move || {
        let c = owner_conn(&e2);
        c.execute(&sql(INS, &tu2), &[&9_001_i64, &"LATE", &"LATE", &4_200_i64])
            .unwrap();
        late_open2.store(true, std::sync::atomic::Ordering::SeqCst);
        std::thread::sleep(Duration::from_secs(3));
        c.commit().unwrap();
    });
    let wait_late = Instant::now();
    while !late_open.load(std::sync::atomic::Ordering::SeqCst) {
        assert!(
            wait_late.elapsed() < Duration::from_secs(15),
            "late transaction did not open"
        );
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    let (tu2, tb2, ts2) = (tu.clone(), tb.clone(), ts.clone());
    owner
        .with(move |c| {
            workload(c, &tu2, false);
            workload(c, &tb2, true);
            workload(c, &ts2, true);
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
        .await;
    tokio::task::spawn_blocking(move || late.join().unwrap())
        .await
        .unwrap();

    // Converge: raw_v equals the source for both tables (the late row needs a sweep after
    // its minute bucket completes, so allow up to 100 s).
    let start = Instant::now();
    for t in [&tu, &tb, &ts] {
        let view = format!("`{db}_v`.`{}`", t.to_lowercase());
        loop {
            let t2 = t.clone();
            let want = owner.with(move |c| oracle_rows(c, &t2)).await;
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
        let t2 = t.clone();
        let queued: i64 = owner
            .with(move |c| {
                c.query_row_as(&format!("SELECT COUNT(*) FROM {t2}_CDC"), &[])
                    .unwrap()
            })
            .await;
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
    record_run_start_logons(&env).await;
    let started = Instant::now();
    let suffix: String = uuid::Uuid::new_v4().simple().to_string()[..6].to_uppercase();
    let td = format!("TD_{suffix}");
    let db = format!("dse_it_{}", uuid::Uuid::new_v4().simple());
    eprintln!("Oracle table {td}; Doris database {db}");

    let owner = OwnerConn::open(&env).await;
    let (e2, td2) = (Arc::clone(&env), td.clone());
    let tz = owner
        .with(move |c| {
            create_time_table(c, &td2, &e2.user, false, false);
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
            server_tz(c)
        })
        .await;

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
    let (env2, owner2, doris2, db2, td2) = (
        Arc::clone(&env),
        owner.clone(),
        doris.clone(),
        db.clone(),
        td.clone(),
    );
    let result = tokio::spawn(async move {
        tokio::time::timeout(
            Duration::from_secs(120),
            data_init_body(env2, owner2, doris2, db2, tz, td2),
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
    owner.with(move |c| drop_time_table(c, &td)).await;
    drop(owner);
    eprintln!("total {:?}", started.elapsed());
    if let Err(e) = result {
        std::panic::resume_unwind(e.into_panic());
    }
    assert_run_logons_bounded(&env, "time_capture_data_init_under_writes_converges").await;
}

async fn data_init_body(
    env: Arc<Env>,
    owner: OwnerConn,
    doris: Doris,
    db: String,
    tz: String,
    td: String,
) {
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
        accept_late_commit_risk: false,
        tuning: Default::default(),
        hole_suspect_after: None,
        raw_partition: None,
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
    // that opens before the snapshot and commits a few seconds into the rebuild. Runs until
    // DataInit finishes so concurrent writes span the entire rebuild without trailing sleeps.
    let ready = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let stop = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let (e2, td2, ready2, stop2) = (
        Arc::clone(&env),
        td.clone(),
        Arc::clone(&ready),
        Arc::clone(&stop),
    );
    let writer = std::thread::spawn(move || {
        use std::sync::atomic::Ordering;
        let c = owner_conn(&e2);
        let mut long = Some(owner_conn(&e2));
        long.as_ref()
            .unwrap()
            .execute(&sql(UPD, &td2), &[&"LONG", &7_777_i64, &5_i64])
            .unwrap();
        let mut i = 0_i64;
        while (!stop2.load(Ordering::SeqCst) && i < 200) || i <= 10 {
            c.execute(&sql(UPD, &td2), &[&"RUN", &(i * 3), &(i * 2 % 100)])
                .unwrap();
            c.execute(&sql(INS, &td2), &[&(500 + i), &"NEW", &"NEW", &i])
                .unwrap();
            if i < 40 && i % 4 == 3 {
                c.execute(&sql(DEL, &td2), &[&(90 + i / 4)]).unwrap();
            }
            c.commit().unwrap();
            if i == 0 {
                ready2.store(true, Ordering::SeqCst);
            }
            if i == 10
                && let Some(l) = long.take()
            {
                l.commit().unwrap();
            }
            i += 1;
            if (!stop2.load(Ordering::SeqCst) && i < 200) || i <= 10 {
                std::thread::sleep(Duration::from_millis(200));
            }
        }
        if let Some(l) = long.take() {
            l.commit().unwrap();
        }
    });
    let wait_ready = Instant::now();
    while !ready.load(std::sync::atomic::Ordering::SeqCst) {
        assert!(
            wait_ready.elapsed() < Duration::from_secs(15),
            "DataInit writer did not start"
        );
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    let di_started = Instant::now();
    let out = dse_pipeline::runners::run_data_init(
        &ctx,
        &table,
        &dse_jobs::DataInitParams::default(),
        77,
    )
    .await
    .unwrap();
    stop.store(true, std::sync::atomic::Ordering::SeqCst);
    eprintln!("DataInit {out:?} in {:?}", di_started.elapsed());
    assert_eq!((out.target, out.captured_serial), ("cdc", None));
    tokio::task::spawn_blocking(move || writer.join().unwrap())
        .await
        .unwrap();

    let view = format!("`{db}_v`.`{table}`");
    let start = Instant::now();
    loop {
        let t2 = td.clone();
        let want = owner.with(move |c| oracle_rows(c, &t2)).await;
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
        // time_capture sweeps closed 60-second minute buckets (TRUNC(..., 'MI')): starting early
        // in a minute can require 50-60 s for the active bucket to close and converge.
        if start.elapsed() > Duration::from_secs(75) {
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

/// RestoreBackup of a time-capture table (runbook 2.1.1, G01): DataInit swaps, CDC batches
/// land on the rebuilt table, the rebuilt table loses a row, and the approved restore swaps the
/// backup back under the write gate and replays every log batch after the swap's boundary
/// while the source keeps writing. raw_v must equal the source, the lost row included.
/// Budget: under 60 s.
#[tokio::test]
async fn time_capture_restore_backup_replays_later_batches() {
    let Some(env) = env() else { return };
    let env = Arc::new(env);
    record_run_start_logons(&env).await;
    let started = Instant::now();
    let suffix: String = uuid::Uuid::new_v4().simple().to_string()[..6].to_uppercase();
    let tr = format!("TR_{suffix}");
    let db = format!("dse_it_{}", uuid::Uuid::new_v4().simple());
    eprintln!("Oracle table {tr}; Doris database {db}");

    let owner = OwnerConn::open(&env).await;
    let (e2, tr2) = (Arc::clone(&env), tr.clone());
    let tz = owner
        .with(move |c| {
            create_time_table(c, &tr2, &e2.user, false, false);
            for i in 0..60_i64 {
                c.execute(
                    &sql(INS, &tr2),
                    &[&i, &format!("LOT{i}"), &"SEED", &(i * 10)],
                )
                .unwrap();
            }
            c.commit().unwrap();
            server_tz(c)
        })
        .await;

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
    let (env2, owner2, doris2, db2, tr2) = (
        Arc::clone(&env),
        owner.clone(),
        doris.clone(),
        db.clone(),
        tr.clone(),
    );
    let result = tokio::spawn(async move {
        tokio::time::timeout(
            Duration::from_secs(90),
            restore_body(env2, owner2, doris2, db2, tz, tr2),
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
    owner.with(move |c| drop_time_table(c, &tr)).await;
    drop(owner);
    eprintln!("total {:?}", started.elapsed());
    if let Err(e) = result {
        std::panic::resume_unwind(e.into_panic());
    }
    assert_run_logons_bounded(&env, "time_capture_restore_backup_replays_later_batches").await;
}

/// Wait until `view` equals the source table `t` (at most `within` seconds).
async fn converge(owner: &OwnerConn, doris: &Doris, view: &str, t: &str, within: u64) -> Rows {
    let start = Instant::now();
    loop {
        let t2 = t.to_string();
        let want = owner.with(move |c| oracle_rows(c, &t2)).await;
        let got = doris_rows(doris, view).await;
        if want == got {
            eprintln!("{t}: {} rows equal after {:?}", got.len(), start.elapsed());
            return got;
        }
        assert!(
            start.elapsed() < Duration::from_secs(within),
            "{t} did not converge: oracle {} rows, doris {} rows",
            want.len(),
            got.len()
        );
        tokio::time::sleep(Duration::from_millis(300)).await;
    }
}

async fn restore_body(
    env: Arc<Env>,
    owner: OwnerConn,
    doris: Doris,
    db: String,
    tz: String,
    tr: String,
) {
    let (ctx, src, _notifier) = live_ctx(&env, &doris, &tz).await;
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
        accept_late_commit_risk: false,
        tuning: Default::default(),
        hole_suspect_after: None,
        raw_partition: None,
    };
    bootstrap_into(&ctx, &src, &[], &doris, &spec)
        .await
        .unwrap();
    let h = CdcHandle::start(&ctx, &table, CdcStreamParams::default(), 1)
        .await
        .unwrap();
    let (h2, ctx2) = (Arc::clone(&h), ctx.clone());
    let stream = tokio::spawn(async move { h2.run(&ctx2).await });
    let view = format!("`{db}_v`.`{table}`");
    converge(&owner, &doris, &view, &tr, 30).await;

    let t0 = Instant::now();
    let out = dse_pipeline::runners::run_data_init(
        &ctx,
        &table,
        &dse_jobs::DataInitParams::default(),
        77,
    )
    .await
    .unwrap();
    eprintln!("DataInit {out:?} in {:?}", t0.elapsed());

    // CDC batches applied to the rebuilt table after the swap.
    let tr2 = tr.clone();
    owner
        .with(move |c| {
            for i in 0..10_i64 {
                c.execute(&sql(UPD, &tr2), &[&"AFTER", &(i * 7 + 1), &(10 + i)])
                    .unwrap();
                c.execute(&sql(INS, &tr2), &[&(100 + i), &"NEW", &"NEW", &i])
                    .unwrap();
                c.commit().unwrap();
            }
            for i in 50..55_i64 {
                c.execute(&sql(DEL, &tr2), &[&i]).unwrap();
            }
            c.commit().unwrap();
        })
        .await;
    converge(&owner, &doris, &view, &tr, 30).await;

    // The rebuilt table loses a row no later change touches (the reason to restore).
    doris
        .query(&format!("DELETE FROM `{db}`.`{table}` WHERE ORDER_ID = 3"))
        .await
        .unwrap();
    assert!(!doris_rows(&doris, &view).await.contains_key(&3));

    // The source keeps writing while the restore runs, stopping once the restore finishes.
    let ready = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let stop = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let (e2, tr2, ready2, stop2) = (
        Arc::clone(&env),
        tr.clone(),
        Arc::clone(&ready),
        Arc::clone(&stop),
    );
    let writer = std::thread::spawn(move || {
        use std::sync::atomic::Ordering;
        let c = owner_conn(&e2);
        let mut i = 0_i64;
        while (!stop2.load(Ordering::SeqCst) && i < 100) || i < 2 {
            c.execute(&sql(UPD, &tr2), &[&"DURING", &(i + 500), &(20 + i % 20)])
                .unwrap();
            c.execute(&sql(INS, &tr2), &[&(200 + i), &"DUR", &"DUR", &i])
                .unwrap();
            c.commit().unwrap();
            if i == 0 {
                ready2.store(true, Ordering::SeqCst);
            }
            i += 1;
            if (!stop2.load(Ordering::SeqCst) && i < 100) || i < 2 {
                std::thread::sleep(Duration::from_millis(100));
            }
        }
    });
    let wait_ready = Instant::now();
    while !ready.load(std::sync::atomic::Ordering::SeqCst) {
        assert!(
            wait_ready.elapsed() < Duration::from_secs(15),
            "restore writer did not start"
        );
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    let t0 = Instant::now();
    let restored = dse_pipeline::restore::run_restore_backup(&ctx, &table, 78)
        .await
        .unwrap();
    stop.store(true, std::sync::atomic::Ordering::SeqCst);
    eprintln!("RestoreBackup {restored:?} in {:?}", t0.elapsed());
    assert!(restored.replay_from.is_some() && restored.rows_replayed > 0);
    tokio::task::spawn_blocking(move || writer.join().unwrap())
        .await
        .unwrap();
    let got = converge(&owner, &doris, &view, &tr, 30).await;
    assert!(got.contains_key(&3), "the backup's row is back");
    assert_eq!(
        got[&10].0.as_deref(),
        Some("AFTER"),
        "a batch after the swap"
    );
    assert!(!got.contains_key(&50), "a delete after the swap");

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
    record_run_start_logons(&env).await;
    let started = Instant::now();
    let suffix: String = uuid::Uuid::new_v4().simple().to_string()[..6].to_uppercase();
    let tr = format!("TR_{suffix}");
    let db = format!("dse_it_{}", uuid::Uuid::new_v4().simple());
    eprintln!("Oracle table {tr}; Doris database {db}");
    let owner = OwnerConn::open(&env).await;
    let (e2, tr2) = (Arc::clone(&env), tr.clone());
    let tz = owner
        .with(move |c| {
            create_time_table(c, &tr2, &e2.user, false, false);
            server_tz(c)
        })
        .await;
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
    let (env2, owner2, doris2, db2, tr2) = (
        Arc::clone(&env),
        owner.clone(),
        doris.clone(),
        db.clone(),
        tr.clone(),
    );
    let result = tokio::spawn(async move {
        tokio::time::timeout(
            Duration::from_secs(90),
            repair_body(env2, owner2, doris2, db2, tz, tr2),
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
    owner.with(move |c| drop_time_table(c, &tr)).await;
    drop(owner);
    eprintln!("total {:?}", started.elapsed());
    if let Err(e) = result {
        std::panic::resume_unwind(e.into_panic());
    }
    assert_run_logons_bounded(&env, "time_reconcile_repairs_missed_settled_rows").await;
}

async fn repair_body(
    env: Arc<Env>,
    owner: OwnerConn,
    doris: Doris,
    db: String,
    tz: String,
    tr: String,
) {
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
        accept_late_commit_risk: false,
        tuning: Default::default(),
        hole_suspect_after: None,
        raw_partition: None,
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
    // Rows near now before the stream starts: its first probe sees them, so it cannot skip the
    // empty spans in one step and must read every 30 s span (the path that used to stall).
    let t2 = tr.clone();
    owner
        .with(move |c| {
            for i in 0..10_i64 {
                c.execute(&sql(INS, &t2), &[&i, &"LOT", &"NEW", &i])
                    .unwrap();
            }
            c.commit().unwrap();
        })
        .await;
    let h = CdcHandle::start(&ctx, &table, CdcStreamParams::default(), 1)
        .await
        .unwrap();
    let (h2, ctx2) = (Arc::clone(&h), ctx.clone());
    let stream = tokio::spawn(async move { h2.run(&ctx2).await });
    // Wait until the saved checkpoint passed 400 s back by more than the settle window. Bound:
    // 18 spans of 30 s (max_span) from now - 600 s, each one probe plus one capped estimate,
    // back to back because a catching-up step is not idle (well under a second in memory), then
    // the checkpoint save: every `checkpoint_interval` (5 s), on a step that may sit one idle
    // back-off (at most 5 s) later. About 11 s at worst; 30 s leaves room for a loaded container.
    // Before the fix each empty span cost an idle back-off of up to 5 s (minutes in total).
    let caught_up = Instant::now();
    let mut in_memory = None;
    loop {
        if in_memory.is_none()
            && h.lock().await.as_ref().is_some_and(|j| {
                j.time_capture_state()
                    .is_some_and(|s| s.hw_ts_micros > now - 60_000_000)
            })
        {
            in_memory = Some(caught_up.elapsed());
        }
        let cp = ctx.checkpoint(&table).await.unwrap();
        if cp
            .time_capture
            .as_ref()
            .is_some_and(|s| s.hw_ts_micros > now - 60_000_000)
        {
            eprintln!(
                "{tr}: caught up after {:?} (in memory after {in_memory:?})",
                caught_up.elapsed()
            );
            break;
        }
        assert!(caught_up.elapsed() < Duration::from_secs(30), "no catch-up");
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
    // 30 rows the stream never sees: source rows without the trigger, queue rows stamped
    // 400 s back (below hw - settle, so neither the fast path nor the sweep reads them).
    let before_insert = src.time_probe(&table).await.unwrap().db_now_micros;
    let t2 = tr.clone();
    owner
        .with(move |c| {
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
        .await;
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
        let t2 = tr.clone();
        let want = owner.with(move |c| oracle_rows(c, &t2)).await;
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

/// Scheduled serial-mode Reconcile against real Oracle and Doris (review rv-ops3): 300 rows
/// whose `CDC_CREATED_AT` is five days old (a stream days behind), one log row deleted. The
/// first run must report exactly that serial, the runs after the re-read must find nothing
/// (no false missing from the `cdc_date` bounds), and every run must carry date bounds that
/// follow the rows' dates, not the clock. Runs in the `oracle-reconcile` chunk. Budget: ~20 s.
#[tokio::test]
async fn serial_reconcile_uses_data_dates_against_live_oracle_and_doris() {
    let Some(env) = env() else { return };
    let env = Arc::new(env);
    record_run_start_logons(&env).await;
    let started = Instant::now();
    let suffix: String = uuid::Uuid::new_v4().simple().to_string()[..6].to_uppercase();
    let ts = format!("TS_{suffix}");
    let db = format!("dse_it_{}", uuid::Uuid::new_v4().simple());
    eprintln!("Oracle table {ts}; Doris database {db}");
    let owner = OwnerConn::open(&env).await;
    let (e2, ts2) = (Arc::clone(&env), ts.clone());
    let tz = owner
        .with(move |c| {
            create_serial_table(c, &ts2, &e2.user);
            // 300 rows through the trigger, then the queue rows are moved five days back.
            c.execute(
                &format!(
                    "INSERT INTO {ts2} (ORDER_ID, LOT_ID, STATUS, QTY, UPDATED_AT) \
                     SELECT LEVEL, 'LOT', 'NEW', LEVEL, SYSTIMESTAMP FROM DUAL CONNECT BY LEVEL <= :1"
                ),
                &[&300_i64],
            )
            .unwrap();
            c.execute(
                &format!(
                    "UPDATE {ts2}_CDC SET CDC_CREATED_AT = CDC_CREATED_AT - NUMTODSINTERVAL(5, 'DAY')"
                ),
                &[],
            )
            .unwrap();
            c.commit().unwrap();
            server_tz(c)
        })
        .await;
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
    let (env2, owner2, doris2, db2, ts2) = (
        Arc::clone(&env),
        owner.clone(),
        doris.clone(),
        db.clone(),
        ts.clone(),
    );
    let result = tokio::spawn(async move {
        tokio::time::timeout(
            Duration::from_secs(90),
            serial_reconcile_body(env2, owner2, doris2, db2, tz, ts2),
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
    owner
        .with(move |c| {
            drop_time_table(c, &ts);
            let _ = c.execute(&format!("DROP SEQUENCE {ts}_SQ"), &[]);
        })
        .await;
    drop(owner);
    eprintln!("total {:?}", started.elapsed());
    if let Err(e) = result {
        std::panic::resume_unwind(e.into_panic());
    }
    assert_run_logons_bounded(
        &env,
        "serial_reconcile_uses_data_dates_against_live_oracle_and_doris",
    )
    .await;
}

async fn serial_reconcile_body(
    env: Arc<Env>,
    owner: OwnerConn,
    doris: Doris,
    db: String,
    tz: String,
    ts: String,
) {
    use dse_pipeline::context::OracleDorisSides;
    use dse_pipeline::runners::run_reconcile;
    use dse_pipeline::{ReconcileSides, TableEntry};
    use dse_reconcile::{KeySide, LogDates};
    use std::sync::Mutex;

    struct Recording {
        inner: OracleDorisSides,
        seen: Mutex<Vec<LogDates>>,
    }
    #[async_trait]
    impl ReconcileSides for Recording {
        async fn sides(
            &self,
            entry: &TableEntry,
            epoch: u32,
        ) -> Result<(Box<dyn KeySide>, Box<dyn KeySide>)> {
            self.inner.sides(entry, epoch).await
        }
        async fn sides_from(
            &self,
            entry: &TableEntry,
            epoch: u32,
            dates: LogDates,
        ) -> Result<(Box<dyn KeySide>, Box<dyn KeySide>)> {
            self.seen.lock().unwrap().push(dates);
            self.inner.sides_from(entry, epoch, dates).await
        }
    }

    let (ctx, src, _notifier) = live_ctx(&env, &doris, &tz).await;
    let sides = Arc::new(Recording {
        inner: OracleDorisSides {
            sources: HashMap::from([("MFGA".to_string(), src.clone())]),
            doris: doris.clone(),
        },
        seen: Mutex::new(Vec::new()),
    });
    let ctx = ctx.with_reconcile(sides.clone());
    let table = ts.to_lowercase();
    let spec = TableSpec {
        table: table.clone(),
        owner: env.owner.clone(),
        source_table: ts.clone(),
        cdc_table: Some((format!("{ts}_CDC"), CdcColumnNames::default())),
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
        cdc_capture: Default::default(),
        accept_dst_fallback_risk: false,
        accept_tied_order_risk: false,
        accept_late_commit_risk: false,
        tuning: Default::default(),
        hole_suspect_after: None,
        raw_partition: None,
    };
    bootstrap_into(&ctx, &src, &[], &doris, &spec)
        .await
        .unwrap();
    let h = CdcHandle::start(&ctx, &table, CdcStreamParams::default(), 1)
        .await
        .unwrap();
    let (h2, ctx2) = (Arc::clone(&h), ctx.clone());
    let stream = tokio::spawn(async move { h2.run(&ctx2).await });

    let log = format!("`{db}`.`{table}_log`");
    let s = ctx.table(&table).unwrap().schema();
    let serial = s
        .meta_name(dse_core::meta_columns::MetaColumn::SerialId)
        .to_string();
    let op = s
        .meta_name(dse_core::meta_columns::MetaColumn::Op)
        .to_string();
    let count = |sql: String| {
        let doris = doris.clone();
        async move {
            doris.query(&sql).await.unwrap()[0]
                .get::<i64, _>(0)
                .unwrap()
        }
    };
    let total_sql = format!("SELECT COUNT(*) FROM {log}");
    let start = Instant::now();
    loop {
        let hw = ctx.checkpoint(&table).await.unwrap().hw;
        if hw >= 300 && count(total_sql.clone()).await >= 300 {
            break;
        }
        assert!(
            start.elapsed() < Duration::from_secs(40),
            "log not filled / checkpoint not saved (hw {hw})"
        );
        tokio::time::sleep(Duration::from_millis(300)).await;
    }

    let victim = 150_i64;
    doris
        .query(&format!(
            "DELETE FROM {log} WHERE `{serial}` = {victim} AND `{op}` = 'I'"
        ))
        .await
        .unwrap();
    let victim_sql =
        format!("SELECT COUNT(*) FROM {log} WHERE `{serial}` = {victim} AND `{op}` = 'I'");
    assert_eq!(count(victim_sql.clone()).await, 0);

    let params = dse_jobs::ReconcileParams::default();
    let first = dse_pipeline::runners::run_reconcile(&ctx, &table, &params, 1)
        .await
        .unwrap();
    eprintln!("first: {}", first.summary);
    assert_eq!(first.missing_keys, 1, "{}", first.summary);
    assert_eq!(first.reread_serials, vec![150], "{}", first.summary);
    let start = Instant::now();
    while count(victim_sql.clone()).await == 0 {
        assert!(
            start.elapsed() < Duration::from_secs(30),
            "log row not restored"
        );
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
    // The row lands in Doris before the stream saves the checkpoint that closes the hole, so
    // wait for the hole to go: a run before that still treats the serial as pending.
    let closed = Instant::now();
    loop {
        let cp = ctx.checkpoint(&table).await.unwrap();
        if cp.holes.is_empty() {
            break;
        }
        assert!(
            closed.elapsed() < Duration::from_secs(30),
            "hole never closed: {:?}",
            cp.holes
        );
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    eprintln!("hole closed {:?} after the row was back", closed.elapsed());
    // Run 2 compares through the old hole to the high watermark.
    let second = run_reconcile(&ctx, &table, &params, 2).await.unwrap();
    eprintln!("run 2: {}", second.summary);
    assert!(
        second.clean && second.missing_keys == 0,
        "{}",
        second.summary
    );
    assert_eq!(
        second.report.as_ref().unwrap().reconciled_through,
        301,
        "{}",
        second.summary
    );
    // 50 more rows, again with five-day-old queue rows (one transaction, so the stream never
    // sees them with today's time), and wait until the stream has them: run 3 then reads
    // rows of the date the stream is catching up on, which the old wall-clock bound hid.
    let ts2 = ts.clone();
    owner
        .with(move |c| {
            c.execute(
                &format!(
                    "INSERT INTO {ts2} (ORDER_ID, LOT_ID, STATUS, QTY, UPDATED_AT) \
                     SELECT 300 + LEVEL, 'LOT', 'NEW', LEVEL, SYSTIMESTAMP FROM DUAL \
                     CONNECT BY LEVEL <= :1"
                ),
                &[&50_i64],
            )
            .unwrap();
            c.execute(
                &format!(
                    "UPDATE {ts2}_CDC SET CDC_CREATED_AT = CDC_CREATED_AT - NUMTODSINTERVAL(5, 'DAY') \
                     WHERE SERIAL_ID > :1"
                ),
                &[&300_i64],
            )
            .unwrap();
            c.commit().unwrap();
        })
        .await;
    let start = Instant::now();
    loop {
        let hw = ctx.checkpoint(&table).await.unwrap().hw;
        if hw >= 350 && count(total_sql.clone()).await >= 350 {
            break;
        }
        assert!(
            start.elapsed() < Duration::from_secs(40),
            "stream did not reach 350 (hw {hw})"
        );
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
    let third = run_reconcile(&ctx, &table, &params, 3).await.unwrap();
    eprintln!("run 3: {}", third.summary);
    assert!(third.clean && third.missing_keys == 0, "{}", third.summary);
    assert_eq!(third.compared, (301, 351), "{}", third.summary);
    assert_eq!(
        third.report.as_ref().unwrap().reconciled_through,
        351,
        "{}",
        third.summary
    );

    let five_days_ago = chrono::Utc::now().date_naive() - chrono::Days::new(5);
    let mut seen = sides.seen.lock().unwrap().clone();
    // The unpruned re-check of run 1 goes through `log_side`, which the recorder forwards.
    seen.retain(|d| *d != LogDates::default());
    assert_eq!(seen.len(), 3, "{seen:?}");
    for d in &seen {
        let from = d.from.expect("lower date bound");
        assert!(
            from <= five_days_ago && from >= five_days_ago - chrono::Days::new(3),
            "{from} vs rows of {five_days_ago}"
        );
        assert_eq!(d.to, None, "uncapped run: no upper bound");
    }
    h.stop();
    stream.await.unwrap().unwrap();
    h.shutdown(&ctx).await.unwrap();
}

// ---------------------------------------------------------------------------------------------
// Serial table -> time capture while writes continue (docs/runbook.md section 7)
// ---------------------------------------------------------------------------------------------

/// A table as it exists in production today: queue table with `SERIAL_ID` (from a sequence),
/// `CDC_CREATED_AT`, `OP_TYPE`, an index on `SERIAL_ID` only, and the old trigger writing I / D
/// and B+U sharing one `SERIAL_ID`.
fn create_serial_table(c: &oracle::Connection, t: &str, reader: &str) {
    let img = |p: &str| {
        LIST.split(", ")
            .map(|col| format!(":{p}.{col}"))
            .collect::<Vec<_>>()
            .join(", ")
    };
    let ins = |p: &str, op: &str| {
        format!(
            "INSERT INTO {t}_CDC ({LIST}, SERIAL_ID, CDC_CREATED_AT, OP_TYPE) \
             VALUES ({}, v_ser, v_ts, '{op}');",
            img(p)
        )
    };
    for sql in [
        format!("CREATE TABLE {t} ({COLS}, CONSTRAINT {t}_PK PRIMARY KEY (ORDER_ID))"),
        format!(
            "CREATE TABLE {t}_CDC ({COLS}, SERIAL_ID NUMBER(19) NOT NULL, \
             CDC_CREATED_AT TIMESTAMP(6) NOT NULL, OP_TYPE CHAR(1) NOT NULL)"
        ),
        format!("CREATE INDEX {t}_CDC_SER ON {t}_CDC (SERIAL_ID)"),
        format!("CREATE SEQUENCE {t}_SQ START WITH 1 INCREMENT BY 1 CACHE 20 ORDER"),
        format!(
            "CREATE OR REPLACE TRIGGER {t}_TRG AFTER INSERT OR UPDATE OR DELETE ON {t} \
             FOR EACH ROW DECLARE v_ser NUMBER(19); v_ts TIMESTAMP(6) := SYSTIMESTAMP; BEGIN \
             v_ser := {t}_SQ.NEXTVAL; \
             IF INSERTING THEN {} ELSIF DELETING THEN {} ELSE {} {} END IF; END;",
            ins("NEW", "I"),
            ins("OLD", "D"),
            ins("OLD", "B"),
            ins("NEW", "U")
        ),
        format!("GRANT SELECT ON {t} TO {reader}"),
        format!("GRANT SELECT ON {t}_CDC TO {reader}"),
    ] {
        c.execute(&sql, &[])
            .unwrap_or_else(|e| panic!("{sql}: {e}"));
    }
}

/// The DBA's first step: the created-at index time capture needs, and `SERIAL_ID` nullable so
/// the new trigger may leave it out. The old trigger keeps working unchanged.
fn dba_prepare_queue(c: &oracle::Connection, t: &str) {
    // Wait for concurrent writer DML locks instead of failing immediately with ORA-00054.
    c.execute("ALTER SESSION SET DDL_LOCK_TIMEOUT = 30", &[])
        .expect("set DDL_LOCK_TIMEOUT");
    for sql in [
        format!("CREATE INDEX {t}_CDC_TS ON {t}_CDC (CDC_CREATED_AT)"),
        format!("ALTER TABLE {t}_CDC MODIFY (SERIAL_ID NULL)"),
    ] {
        c.execute(&sql, &[])
            .unwrap_or_else(|e| panic!("{sql}: {e}"));
    }
}

/// The DBA swaps in the no-sequence trigger (template A of docs/oracle-cdc-trigger.md).
fn dba_swap_trigger(c: &oracle::Connection, t: &str) {
    let img = |p: &str| {
        LIST.split(", ")
            .map(|col| format!(":{p}.{col}"))
            .collect::<Vec<_>>()
            .join(", ")
    };
    let ins = |p: &str, op: &str| {
        format!(
            "INSERT INTO {t}_CDC (CDC_CREATED_AT, OP_TYPE, {LIST}) VALUES (v_ts, '{op}', {});",
            img(p)
        )
    };
    let sql = format!(
        "CREATE OR REPLACE TRIGGER {t}_TRG AFTER INSERT OR UPDATE OR DELETE ON {t} \
         FOR EACH ROW DECLARE v_ts TIMESTAMP(6) := SYSTIMESTAMP; BEGIN \
         IF INSERTING THEN {} ELSIF UPDATING THEN {} ELSIF DELETING THEN {} END IF; END;",
        ins("NEW", "I"),
        ins("NEW", "U"),
        ins("OLD", "D"),
    );
    c.execute(&sql, &[])
        .unwrap_or_else(|e| panic!("{sql}: {e}"));
}

/// The DBA's last step, after the switch is verified: the serial column and the sequence go.
fn dba_drop_serial(c: &oracle::Connection, t: &str) {
    // A DBA runs this while the app still writes: wait for row locks instead of ORA-00054.
    c.execute("ALTER SESSION SET DDL_LOCK_TIMEOUT = 30", &[])
        .expect("set DDL_LOCK_TIMEOUT");
    for sql in [
        format!("DROP INDEX {t}_CDC_SER"),
        format!("ALTER TABLE {t}_CDC DROP COLUMN SERIAL_ID"),
        format!("DROP SEQUENCE {t}_SQ"),
    ] {
        c.execute(&sql, &[])
            .unwrap_or_else(|e| panic!("{sql}: {e}"));
    }
}

/// Re-registers the table with the configured capture, like the worker's re-bootstrap after
/// `POST /api/v1/tables/{name}/cdc-capture` was approved (the preflight runs again).
struct MigrateWatch {
    src: OracleEngineSource,
    doris: Doris,
    spec: std::sync::Mutex<TableSpec>,
}

#[async_trait]
impl dse_pipeline::TableConfigWatch for MigrateWatch {
    async fn cdc_capture(&self, _: &str) -> Result<Option<CdcCaptureSpec>> {
        Ok(Some(self.spec.lock().unwrap().cdc_capture.clone()))
    }

    async fn reload(&self, ctx: &PipelineContext, _: &str) -> Result<()> {
        let spec = self.spec.lock().unwrap().clone();
        bootstrap_into(ctx, &self.src, &[], &self.doris, &spec)
            .await
            .map(|_| ())
    }
}

/// Writes (insert / update / delete, one row per commit) until `stop`; returns the count.
fn migrate_writer(
    env: Arc<Env>,
    t: String,
    stop: Arc<std::sync::atomic::AtomicBool>,
    written: Arc<std::sync::atomic::AtomicI64>,
) -> std::thread::JoinHandle<i64> {
    std::thread::spawn(move || {
        use std::sync::atomic::Ordering;
        let c = owner_conn(&env);
        let (mut next, mut n) = (0_i64, 0_i64);
        while !stop.load(Ordering::SeqCst) {
            match n % 5 {
                0..=2 => {
                    c.execute(
                        &sql(INS, &t),
                        &[&next, &format!("LOT{next}"), &"NEW", &(next * 3)],
                    )
                    .unwrap();
                    next += 1;
                }
                3 => {
                    c.execute(&sql(UPD, &t), &[&"RUN", &(n * 7), &(next / 2)])
                        .unwrap();
                }
                _ => {
                    c.execute(&sql(DEL, &t), &[&(next / 3)]).unwrap();
                }
            }
            c.commit().unwrap();
            n += 1;
            written.store(n, Ordering::SeqCst);
            std::thread::sleep(Duration::from_millis(40));
        }
        n
    })
}

/// The operator path of docs/runbook.md section 7 on a running table: serial capture with the
/// old trigger -> the DBA indexes the queue table -> the DBA swaps in the no-sequence trigger
/// while writes continue (rows now have no `SERIAL_ID`) -> the capture mode is switched
/// (the rebaseline re-reads one settle window) -> the DBA drops `SERIAL_ID` and the sequence.
/// `raw_v` must equal the source at the end. Budget: about 45 s.
#[tokio::test]
async fn serial_table_migrates_to_time_capture_under_writes() {
    migrate_live(false).await;
}

/// The same path where the DBA drops `SERIAL_ID` and the sequence in the same maintenance as
/// the trigger swap, before the capture switch: the serial stream can read nothing from then
/// on (its probe fails), and the switch must still recover everything from the queue table
/// through `CDC_CREATED_AT`. Budget: about 45 s.
#[tokio::test]
async fn serial_table_migrates_when_serial_id_is_dropped_with_the_trigger_swap() {
    migrate_live(true).await;
}

async fn migrate_live(drop_at_swap: bool) {
    let Some(env) = env() else { return };
    let env = Arc::new(env);
    record_run_start_logons(&env).await;
    let started = Instant::now();
    let suffix: String = uuid::Uuid::new_v4().simple().to_string()[..6].to_uppercase();
    let tm = format!("TM_{suffix}");
    let db = format!("dse_it_{}", uuid::Uuid::new_v4().simple());
    eprintln!("Oracle table {tm}; Doris database {db}");

    let owner = OwnerConn::open(&env).await;
    let (e2, tm2) = (Arc::clone(&env), tm.clone());
    let tz = owner
        .with(move |c| {
            create_serial_table(c, &tm2, &e2.user);
            server_tz(c)
        })
        .await;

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
    let (env2, owner2, doris2, db2, tm2) = (
        Arc::clone(&env),
        owner.clone(),
        doris.clone(),
        db.clone(),
        tm.clone(),
    );
    let result = tokio::spawn(async move {
        tokio::time::timeout(
            Duration::from_secs(150),
            migrate_body(env2, owner2, doris2, db2, tz, tm2, drop_at_swap),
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
    owner
        .with(move |c| {
            drop_time_table(c, &tm);
            let _ = c.execute(&format!("DROP SEQUENCE {tm}_SQ"), &[]);
        })
        .await;
    drop(owner);
    eprintln!("total {:?}", started.elapsed());
    if let Err(e) = result {
        std::panic::resume_unwind(e.into_panic());
    }
    let label = if drop_at_swap {
        "serial_table_migrates_when_serial_id_is_dropped_with_the_trigger_swap"
    } else {
        "serial_table_migrates_to_time_capture_under_writes"
    };
    assert_run_logons_bounded(&env, label).await;
}

async fn converge_to_source(owner: &OwnerConn, doris: &Doris, view: &str, tm: &str, within: u64) {
    let start = Instant::now();
    loop {
        let t2 = tm.to_string();
        let want = owner.with(move |c| oracle_rows(c, &t2)).await;
        let got = doris_rows(doris, view).await;
        if want == got {
            eprintln!(
                "{tm}: converged on {} rows after {:?}",
                want.len(),
                start.elapsed()
            );
            return;
        }
        if start.elapsed() > Duration::from_secs(within) {
            let missing: Vec<_> = want
                .keys()
                .filter(|k| !got.contains_key(k))
                .take(8)
                .collect();
            let extra: Vec<_> = got
                .keys()
                .filter(|k| !want.contains_key(k))
                .take(8)
                .collect();
            let differ: Vec<_> = want
                .iter()
                .filter(|(k, v)| got.get(k).is_some_and(|g| g != *v))
                .map(|(k, _)| k)
                .take(8)
                .collect();
            panic!(
                "{tm} did not converge: oracle {} rows, doris {} rows; missing {missing:?}, \
                 extra {extra:?}, differing {differ:?}",
                want.len(),
                got.len()
            );
        }
        tokio::time::sleep(Duration::from_millis(500)).await;
    }
}

async fn migrate_body(
    env: Arc<Env>,
    owner: OwnerConn,
    doris: Doris,
    db: String,
    tz: String,
    tm: String,
    drop_at_swap: bool,
) {
    use std::sync::atomic::{AtomicBool, AtomicI64, Ordering};
    let (ctx, src, notifier) = live_ctx(&env, &doris, &tz).await;
    let mut ctx = ctx;
    ctx.settings.config_watch_interval = Duration::from_secs(1);
    let table = tm.to_lowercase();
    let mut spec = TableSpec {
        table: table.clone(),
        owner: env.owner.clone(),
        source_table: tm.clone(),
        cdc_table: Some((format!("{tm}_CDC"), CdcColumnNames::default())),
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
        cdc_capture: CdcCaptureSpec::default(),
        accept_dst_fallback_risk: false,
        accept_tied_order_risk: false,
        accept_late_commit_risk: false,
        tuning: Default::default(),
        hole_suspect_after: None,
        raw_partition: None,
    };
    // 1. Serial capture with the old trigger.
    let rep = bootstrap_into(&ctx, &src, &[], &doris, &spec)
        .await
        .unwrap();
    assert!(rep.report.is_clean(), "{:?}", rep.report.diffs);
    assert!(!rep.schema.is_time_mode());
    // The switch is refused while the queue table has no created-at index (the preflight).
    let mut time_spec = spec.clone();
    time_spec.cdc_capture = capture();
    let refused = bootstrap_into(&ctx, &src, &[], &doris, &time_spec).await;
    assert!(
        refused.is_err(),
        "the preflight must refuse a queue table without a created-at index"
    );
    // The dry run (migrate-plan) reports every check, not only the first failure.
    let dry = dse_pipeline::time_preflight_checks(&src, &doris, &time_spec)
        .await
        .unwrap();
    let outcome = |items: &[dse_pipeline::PreflightItem], id: &str| {
        items.iter().find(|i| i.id == id).unwrap().outcome.clone()
    };
    assert!(matches!(
        outcome(&dry, "created_at_index"),
        dse_pipeline::PreflightOutcome::Fail(_)
    ));
    for id in ["queue_layout", "dst_guard", "cdc_rowid"] {
        assert_eq!(
            outcome(&dry, id),
            dse_pipeline::PreflightOutcome::Ok,
            "{id}"
        );
    }
    // The refused preflight must not have switched the registered table.
    assert!(ctx.table(&table).unwrap().cdc_capture.is_default());

    let watch = Arc::new(MigrateWatch {
        src: src.clone(),
        doris: doris.clone(),
        spec: std::sync::Mutex::new(spec.clone()),
    });
    ctx = ctx.with_config_watch(watch.clone() as _);
    let h = CdcHandle::start(&ctx, &table, CdcStreamParams::default(), 1)
        .await
        .unwrap();
    let (h2, ctx2) = (Arc::clone(&h), ctx.clone());
    let stream = tokio::spawn(async move { h2.run(&ctx2).await });

    let stop = Arc::new(AtomicBool::new(false));
    let written = Arc::new(AtomicI64::new(0));
    let writer = migrate_writer(
        Arc::clone(&env),
        tm.clone(),
        Arc::clone(&stop),
        Arc::clone(&written),
    );
    let on_oracle = |f: fn(&oracle::Connection, &str)| {
        let (owner, t2) = (owner.clone(), tm.clone());
        async move { owner.with(move |c| f(c, &t2)).await }
    };
    let view = format!("`{db}_v`.`{table}`");
    let log_sql = format!("SELECT COUNT(*) FROM `{db}`.`{table}_log`");
    let log_count = || {
        let (doris, sql) = (doris.clone(), log_sql.clone());
        async move {
            doris.query(&sql).await.unwrap()[0]
                .get::<i64, _>(0)
                .unwrap()
        }
    };
    // Queue rows, or only those without a serial id; the table name is the only formatted part.
    let oracle_count = |null_serial_only: bool| {
        let (owner, t2) = (owner.clone(), tm.clone());
        async move {
            owner
                .with(move |c| {
                    if null_serial_only {
                        c.query_row_as::<i64>(
                            &format!("SELECT COUNT(*) FROM {t2}_CDC WHERE SERIAL_ID IS NULL"),
                            &[],
                        )
                    } else {
                        c.query_row_as::<i64>(&format!("SELECT COUNT(*) FROM {t2}_CDC"), &[])
                    }
                    .unwrap()
                })
                .await
        }
    };

    // Wait until serial capture has replicated initial rows into both Doris log and raw_v.
    let t0 = Instant::now();
    loop {
        if log_count().await >= 10 && !doris_rows(&doris, &view).await.is_empty() {
            break;
        }
        assert!(
            t0.elapsed() < Duration::from_secs(30),
            "{tm}: serial capture did not land initial rows"
        );
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
    // 2. The DBA indexes the queue table (old trigger still writing SERIAL_ID).
    on_oracle(dba_prepare_queue).await;
    let dry = dse_pipeline::time_preflight_checks(&src, &doris, &time_spec)
        .await
        .unwrap();
    assert!(
        dry.iter()
            .all(|i| i.outcome == dse_pipeline::PreflightOutcome::Ok),
        "after the DBA's index every check passes: {dry:?}"
    );
    // Wait until serial capture replicates new rows after the DBA's index DDL.
    let before_log = log_count().await;
    let t0 = Instant::now();
    while log_count().await < before_log + 10 {
        assert!(
            t0.elapsed() < Duration::from_secs(30),
            "{tm}: serial capture stalled after dba_prepare_queue"
        );
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
    // 3. The DBA swaps the trigger: from now on the queue rows have no SERIAL_ID. The serial
    //    stream sees nothing new; the rows exist only for time capture.
    on_oracle(dba_swap_trigger).await;
    if drop_at_swap {
        on_oracle(dba_drop_serial).await;
    }
    // Wait until the new trigger has written rows that only time capture can read.
    let before_cdc = oracle_count(false).await;
    let t0 = Instant::now();
    loop {
        let ready = if drop_at_swap {
            oracle_count(false).await >= before_cdc + 15
        } else {
            oracle_count(true).await >= 15
        };
        if ready {
            break;
        }
        assert!(
            t0.elapsed() < Duration::from_secs(30),
            "{tm}: post-swap queue rows were not written"
        );
        tokio::time::sleep(Duration::from_millis(150)).await;
    }
    // 4. The capture mode is switched (approved): the running stream restarts and rebaselines.
    spec.cdc_capture = capture();
    *watch.spec.lock().unwrap() = spec.clone();
    let switched = Instant::now();
    while h.config_restarts() == 0 {
        assert!(
            switched.elapsed() < Duration::from_secs(30),
            "the stream did not restart for the capture change; alerts {:?}",
            notifier.alerts()
        );
        tokio::time::sleep(Duration::from_millis(250)).await;
    }
    eprintln!("capture switched after {:?}", switched.elapsed());
    assert!(ctx.table(&table).unwrap().cdc_capture.mode == dse_core::CdcCaptureMode::Time);
    // Wait until time capture persists its checkpoint and replicates post-switch writes while
    // the writer is still active.
    let before_log = log_count().await;
    let before_writes = written.load(Ordering::SeqCst);
    let t0 = Instant::now();
    loop {
        let cp_ready = ctx.checkpoint(&table).await.unwrap().time_capture.is_some();
        if cp_ready
            && written.load(Ordering::SeqCst) >= before_writes + 15
            && log_count().await >= before_log + 10
        {
            break;
        }
        assert!(
            t0.elapsed() < Duration::from_secs(30),
            "{tm}: time capture did not replicate post-switch rows"
        );
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
    stop.store(true, Ordering::SeqCst);
    let writes = tokio::task::spawn_blocking(move || writer.join().unwrap())
        .await
        .unwrap();
    eprintln!("{writes} source writes");

    converge_to_source(&owner, &doris, &view, &tm, 60).await;
    let cp = ctx.checkpoint(&table).await.unwrap();
    assert_eq!(cp.epoch, 1, "serial -> time is one rebaseline");
    assert!(
        cp.time_capture.is_some(),
        "the checkpoint carries the time-capture state"
    );

    // 5. The DBA drops SERIAL_ID and the sequence; capture goes on.
    if !drop_at_swap {
        on_oracle(dba_drop_serial).await;
    }
    let t2 = tm.clone();
    owner
        .with(move |c| {
            for i in 0..10_i64 {
                c.execute(&sql(INS, &t2), &[&(10_000 + i), &"POST", &"POST", &i])
                    .unwrap();
                c.execute(&sql(UPD, &t2), &[&"POST2", &i, &(10_000 + i / 2)])
                    .unwrap();
            }
            c.execute(&sql(DEL, &t2), &[&10_009_i64]).unwrap();
            c.commit().unwrap();
        })
        .await;
    converge_to_source(&owner, &doris, &view, &tm, 45).await;
    assert!(
        !notifier.alerts().iter().any(|a| a.0.contains("DSE-013")),
        "no deletion alert: {:?}",
        notifier.alerts()
    );
    h.stop();
    stream.await.unwrap().unwrap();
    h.shutdown(&ctx).await.unwrap();
}
