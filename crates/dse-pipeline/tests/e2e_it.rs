//! Real end-to-end tests: Oracle (two random owners acting as MFGA and MFGB, each with a CDC
//! table, a sequence and a trigger writing I / D / B+U sharing one SERIAL_ID) -> engine ->
//! Doris (random `dse_it_*` databases). Run inside the Linux container, see `it/as-mfgb.sh`.
//!
//! Environment (DSE_IT_REQUIRED=1 makes a missing variable a failure):
//! - DSE_ORACLE_DSN, DSE_ORACLE_USER / _PASSWORD / _OWNER / _OWNER_PASSWORD (MFGA)
//! - DSE_ORACLE_MFGB_USER / _PASSWORD / _OWNER / _OWNER_PASSWORD (MFGB)
//! - DSE_DORIS_MYSQL_HOST, DSE_DORIS_MYSQL_PORT, DSE_DORIS_USER, DSE_DORIS_PASSWORD,
//!   optional DSE_DORIS_BE_HOST (stream load host instead of the advertised BE host)
#![cfg(feature = "it")]

use async_trait::async_trait;
use dse_coord_local::Local;
use dse_core::meta_columns::MetaColumn;
use dse_core::traits::SecretProvider;
use dse_core::{Error, Result};
use dse_engine::testkit::renamed_meta;
use dse_engine::{DualApplyState, MemoryNotifier, switch_source_light};
use dse_jobs::{
    CdcStreamParams, DataInitParams, MetaRenameTarget, ReconcileParams, RenameMetaColumnsParams,
    SwitchSourceParams,
};
use dse_pipeline::bootstrap::bootstrap_into;
use dse_pipeline::hooks::MemoryNamesStore;
use dse_pipeline::runners::{
    run_data_init, run_reconcile, run_rename_meta_columns, run_switch_source,
};
use dse_pipeline::schema::DorisLocation;
use dse_pipeline::stream::cdc_config;
use dse_pipeline::{
    CdcHandle, Hooks, OracleDorisSides, OracleEngineSource, PipelineContext, PipelineSettings,
    Sinks, SourceGroupSettings, Stores, SyncMode, TableSpec, WallClock,
};
use dse_sink_doris::Doris;
use dse_sink_doris::ddl::{DdlOptions, columns};
use dse_source_oracle::{CdcColumnNames, OracleConfig, SourceSchemaOptions};
use rand::rngs::StdRng;
use rand::{Rng, SeedableRng};
use std::collections::{BTreeMap, HashMap};
use std::future::Future;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};

// ---------------------------------------------------------------------------------------------
// Environment
// ---------------------------------------------------------------------------------------------

#[derive(Clone)]
struct OraUser {
    user: String,
    password: String,
    owner: String,
    owner_password: String,
}

#[derive(Clone)]
struct Env {
    dsn: String,
    a: OraUser,
    b: OraUser,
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
    let user = |p: &str| -> Option<OraUser> {
        Some(OraUser {
            user: get(&format!("{p}USER"))?,
            password: get(&format!("{p}PASSWORD"))?,
            owner: get(&format!("{p}OWNER"))?,
            owner_password: get(&format!("{p}OWNER_PASSWORD"))?,
        })
    };
    Some(Env {
        dsn: get("DSE_ORACLE_DSN")?,
        a: user("DSE_ORACLE_")?,
        b: user("DSE_ORACLE_MFGB_")?,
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

fn owner_conn(env: &Env, u: &OraUser) -> oracle::Connection {
    oracle::Connection::connect(&u.owner, &u.owner_password, &env.dsn).expect("owner connect")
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
    assert_eq!(
        m, 0,
        "server offset with minutes is not supported by this test"
    );
    match h {
        0 => "UTC".into(),
        // Etc/GMT zones have inverted signs.
        h if h > 0 => format!("Etc/GMT-{h}"),
        h => format!("Etc/GMT+{}", -h),
    }
}

// ---------------------------------------------------------------------------------------------
// Oracle fixture: a table with a CDC table, sequence and trigger
// ---------------------------------------------------------------------------------------------

fn create_cdc_table(c: &oracle::Connection, t: &str, reader: &str) {
    let cols = "LOT_ID VARCHAR2(64) NOT NULL, SEQ_NO NUMBER(10) NOT NULL, QTY NUMBER(18,4), \
                STATUS VARCHAR2(16), UPDATED_AT TIMESTAMP(6)";
    let list = "LOT_ID, SEQ_NO, QTY, STATUS, UPDATED_AT";
    let img = |p: &str| {
        list.split(", ")
            .map(|c| format!(":{p}.{c}"))
            .collect::<Vec<_>>()
            .join(", ")
    };
    let ins = |p: &str, op: &str| {
        format!(
            "INSERT INTO {t}_CDC ({list}, SERIAL_ID, CDC_CREATED_AT, OP_TYPE) \
             VALUES ({}, v_ser, v_ts, '{op}');",
            img(p)
        )
    };
    for sql in [
        format!("CREATE TABLE {t} ({cols}, CONSTRAINT {t}_PK PRIMARY KEY (LOT_ID, SEQ_NO))"),
        format!(
            "CREATE TABLE {t}_CDC ({cols}, SERIAL_ID NUMBER(19) NOT NULL, \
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

fn drop_cdc_table(c: &oracle::Connection, t: &str) {
    for sql in [
        format!("DROP TABLE {t} PURGE"),
        format!("DROP TABLE {t}_CDC PURGE"),
        format!("DROP SEQUENCE {t}_SQ"),
    ] {
        let _ = c.execute(&sql, &[]);
    }
}

/// One row of the test table, all columns as text.
type Rows = BTreeMap<(String, i64), (Option<String>, Option<String>, Option<String>)>;

fn oracle_rows(c: &oracle::Connection, t: &str) -> Rows {
    let sql = format!(
        "SELECT LOT_ID, SEQ_NO, TO_CHAR(QTY, 'FM999999999999990.0000'), STATUS, \
         TO_CHAR(UPDATED_AT, 'YYYY-MM-DD HH24:MI:SS.FF6') FROM {t}"
    );
    let mut out = Rows::new();
    for r in c.query(&sql, &[]).unwrap() {
        let r = r.unwrap();
        out.insert(
            (r.get(0).unwrap(), r.get(1).unwrap()),
            (r.get(2).unwrap(), r.get(3).unwrap(), r.get(4).unwrap()),
        );
    }
    out
}

/// Values written by the workload; QTY in cents, UPDATED_AT as text (source zone = UTC naive
/// in the comparison: both sides are read back as UTC text).
fn upsert_values(rng: &mut StdRng) -> (i64, Option<String>, String) {
    let cents = rng.random_range(0..10_000_000_i64);
    let status = match rng.random_range(0..4) {
        0 => None,
        n => Some(["NEW", "RUN", "HOLD"][n - 1].to_string()),
    };
    let us = rng.random_range(0..86_400_000_000_i64);
    let ts = chrono::DateTime::from_timestamp_micros(1_766_000_000_000_000 + us)
        .unwrap()
        .naive_utc()
        .format("%Y-%m-%d %H:%M:%S%.6f")
        .to_string();
    (cents, status, ts)
}

const INS: &str = "INSERT INTO {t} (LOT_ID, SEQ_NO, QTY, STATUS, UPDATED_AT) VALUES \
                   (:1, :2, :3 / 100, :4, TO_TIMESTAMP(:5, 'YYYY-MM-DD HH24:MI:SS.FF6'))";
const UPD: &str = "UPDATE {t} SET QTY = :1 / 100, STATUS = :2, \
                   UPDATED_AT = TO_TIMESTAMP(:3, 'YYYY-MM-DD HH24:MI:SS.FF6') \
                   WHERE LOT_ID = :4 AND SEQ_NO = :5";
const REKEY: &str = "UPDATE {t} SET SEQ_NO = :1 WHERE LOT_ID = :2 AND SEQ_NO = :3";
const DEL: &str = "DELETE FROM {t} WHERE LOT_ID = :1 AND SEQ_NO = :2";

fn sql(tpl: &str, t: &str) -> String {
    tpl.replace("{t}", t)
}

fn seed(conns: &[&oracle::Connection], t: &str, prefix: &str, n: usize, seed: u64) {
    // Array DML keeps the same per-row triggers and one commit per mirror.
    let insert = sql(INS, t);
    for c in conns {
        let mut rng = StdRng::seed_from_u64(seed);
        let mut batch = c.batch(&insert, 250).build().unwrap();
        batch
            .set_type(4, &oracle::sql_type::OracleType::Varchar2(16))
            .unwrap();
        for i in 0..n {
            let (q, s, u) = upsert_values(&mut rng);
            let id = format!("{prefix}{i:05}");
            batch.append_row(&[&id, &1_i64, &q, &s, &u]).unwrap();
        }
        batch.execute().unwrap();
        c.commit().unwrap();
    }
}

/// A random writer on its own key namespace: inserts, updates (some changing the key),
/// deletes, committing every few operations. With several connections every operation is
/// applied identically to each (mirrored sources).
fn writer(
    conns: Vec<oracle::Connection>,
    t: String,
    ns: String,
    ops: usize,
    seed: u64,
    stop: Arc<AtomicBool>,
) {
    let short = std::env::var("DSE_IT_SHORT").as_deref() == Ok("1");
    let mut rng = StdRng::seed_from_u64(seed);
    let mut keys: Vec<(String, i64)> = Vec::new();
    let mut next = 0usize;
    // Keep producing through the tested operation even on a fast database.
    // A minimum workload also covers cases which join immediately.
    for op in 0..ops {
        if short && op >= 100 && stop.load(Ordering::Relaxed) {
            break;
        }
        let pick = rng.random_range(0..10);
        if keys.is_empty() || pick < 4 {
            let (q, s, u) = upsert_values(&mut rng);
            let k = (format!("{ns}{next:05}"), 1_i64);
            next += 1;
            for c in &conns {
                c.execute(&sql(INS, &t), &[&k.0, &k.1, &q, &s, &u]).unwrap();
            }
            keys.push(k);
        } else if pick < 8 {
            let i = rng.random_range(0..keys.len());
            let (q, s, u) = upsert_values(&mut rng);
            let (id, sn) = keys[i].clone();
            for c in &conns {
                c.execute(&sql(UPD, &t), &[&q, &s, &u, &id, &sn]).unwrap();
            }
        } else if pick < 9 {
            let i = rng.random_range(0..keys.len());
            let (id, sn) = keys[i].clone();
            let nsn = sn + 1000;
            for c in &conns {
                c.execute(&sql(REKEY, &t), &[&nsn, &id, &sn]).unwrap();
            }
            keys[i].1 = nsn;
        } else {
            let i = rng.random_range(0..keys.len());
            let (id, sn) = keys.swap_remove(i);
            for c in &conns {
                c.execute(&sql(DEL, &t), &[&id, &sn]).unwrap();
            }
        }
        if op % 5 == 4 {
            for c in &conns {
                c.commit().unwrap();
            }
            std::thread::sleep(Duration::from_millis(rng.random_range(0..15)));
        }
    }
    for c in &conns {
        c.commit().unwrap();
    }
}

/// A rolled back transaction, then (after `delay` and optional `open_gate`) a long one: its
/// serials commit late, behind newer ones. Signals `opened` / `opened_notify` once the
/// uncommitted inserts are in Oracle. When `release_gate` is provided, holds the transaction open
/// until `release_gate` is set (with a safety cap), instead of sleeping a fixed `hold`.
#[allow(clippy::too_many_arguments)]
fn long_and_rollback(
    conns: Vec<oracle::Connection>,
    t: String,
    delay: Duration,
    hold: Duration,
    open_gate: Option<Arc<AtomicBool>>,
    opened: Arc<AtomicBool>,
    opened_notify: Arc<tokio::sync::Notify>,
    release_gate: Option<Arc<AtomicBool>>,
) {
    let mut rng = StdRng::seed_from_u64(99);
    for c in &conns {
        for i in 0..5 {
            let (q, s, u) = upsert_values(&mut rng);
            c.execute(&sql(INS, &t), &[&format!("RB{i}"), &1_i64, &q, &s, &u])
                .unwrap();
        }
        c.rollback().unwrap();
    }
    if !delay.is_zero() {
        std::thread::sleep(delay);
    }
    if let Some(gate) = open_gate {
        let deadline = Instant::now() + Duration::from_secs(60);
        while !gate.load(Ordering::SeqCst) && Instant::now() < deadline {
            std::thread::sleep(Duration::from_millis(20));
        }
    }
    for i in 0..5 {
        let (q, s, u) = upsert_values(&mut rng);
        for c in &conns {
            c.execute(&sql(INS, &t), &[&format!("LONG{i}"), &1_i64, &q, &s, &u])
                .unwrap();
        }
    }
    opened.store(true, Ordering::SeqCst);
    opened_notify.notify_waiters();
    if let Some(gate) = release_gate {
        let deadline = Instant::now() + Duration::from_secs(60);
        while !gate.load(Ordering::SeqCst) && Instant::now() < deadline {
            std::thread::sleep(Duration::from_millis(20));
        }
    } else {
        std::thread::sleep(hold);
    }
    for c in &conns {
        c.commit().unwrap();
    }
}

// ---------------------------------------------------------------------------------------------
// Pipeline fixture
// ---------------------------------------------------------------------------------------------

struct Fx {
    env: Env,
    owner_a: Arc<std::sync::Mutex<oracle::Connection>>,
    owner_b: Arc<std::sync::Mutex<oracle::Connection>>,
    t: String,
    table: String,
    db: String,
    doris: Doris,
    ctx: PipelineContext,
    names: Arc<MemoryNamesStore>,
    notifier: Arc<MemoryNotifier>,
    /// When gated, the long transaction waits to open until this flag is set.
    long_open_gate: Arc<AtomicBool>,
    /// Set once the long transaction has inserted its uncommitted rows.
    long_opened: Arc<AtomicBool>,
    long_opened_notify: Arc<tokio::sync::Notify>,
    /// When gated, the long transaction holds until this flag is set.
    long_release: Arc<AtomicBool>,
    /// Set once the long transaction of `start_writers` has committed.
    long_committed: Arc<AtomicBool>,
    /// What another worker needs to join (shared stores, table spec, secrets).
    local: Arc<Local>,
    spec: TableSpec,
    tz: String,
    secrets: Arc<Secrets>,
    settings: PipelineSettings,
}

impl Fx {
    fn view(&self) -> String {
        format!("`{}_v`.`{}`", self.db, self.table)
    }

    async fn doris_rows(&self) -> Rows {
        let rows = self
            .doris
            .query(&format!(
                "SELECT LOT_ID, SEQ_NO, CAST(QTY AS STRING), STATUS, \
                 DATE_FORMAT(UPDATED_AT, '%Y-%m-%d %H:%i:%s.%f') FROM {}",
                self.view()
            ))
            .await
            .unwrap();
        rows.into_iter()
            .map(|r| {
                (
                    (r.get::<String, _>(0).unwrap(), r.get::<i64, _>(1).unwrap()),
                    (
                        r.get::<Option<String>, _>(2).unwrap(),
                        r.get::<Option<String>, _>(3).unwrap(),
                        r.get::<Option<String>, _>(4).unwrap(),
                    ),
                )
            })
            .collect()
    }

    async fn oracle_rows(&self, u: &OraUser) -> Rows {
        let conn = if u.owner == self.env.a.owner {
            Arc::clone(&self.owner_a)
        } else {
            Arc::clone(&self.owner_b)
        };
        let t = self.t.clone();
        tokio::task::spawn_blocking(move || {
            let guard = conn.lock().unwrap_or_else(|e| e.into_inner());
            oracle_rows(&guard, &t)
        })
        .await
        .unwrap()
    }

    /// Wait until raw_v equals the source table (the stream keeps running elsewhere).
    /// Stream position, alerts and source maxima, for failure messages.
    async fn debug_state(&self) -> String {
        let entry = self.ctx.table(&self.table).unwrap();
        let mut out = format!(
            "source {}; alerts {:?}",
            entry.source,
            self.notifier.alerts()
        );
        if let Some(h) = self.ctx.stream(&self.table) {
            out += &format!("; stats {:?}", h.stats());
            let g = h.lock().await;
            if let Some(j) = g.as_ref() {
                out += &format!(
                    "; epoch {} hw {} barrier {:?} batches applied {} / written {} holes {}",
                    j.epoch(),
                    j.high_watermark(),
                    j.rewind_apply_barrier(),
                    j.applied_batch_id(),
                    j.last_batch_id(),
                    j.open_holes().len()
                );
            }
        } else {
            out += "; no stream registered";
        }
        for name in ["MFGA", "MFGB"] {
            let src = self.ctx.source(name).unwrap();
            out += &format!(
                "; {name} max serial {:?}",
                src.max_serial_id(&self.table).await
            );
        }
        out
    }

    async fn converge(&self, u: &OraUser, within: Duration) {
        let start = Instant::now();
        loop {
            let want = self.oracle_rows(u).await;
            let got = self.doris_rows().await;
            if want == got {
                eprintln!("converged on {} rows in {:?}", want.len(), start.elapsed());
                return;
            }
            if start.elapsed() > within {
                eprintln!("{}", self.debug_state().await);
                let missing: Vec<_> = want
                    .iter()
                    .filter(|(k, v)| got.get(*k) != Some(*v))
                    .take(5)
                    .collect();
                let extra: Vec<_> = got
                    .keys()
                    .filter(|k| !want.contains_key(*k))
                    .take(5)
                    .collect();
                panic!(
                    "raw_v did not converge: oracle {} rows, doris {} rows; differing {missing:?}; extra {extra:?}",
                    want.len(),
                    got.len()
                );
            }
            tokio::time::sleep(Duration::from_millis(500)).await;
        }
    }

    fn spawn_stream(
        &self,
        h: &Arc<CdcHandle>,
    ) -> tokio::task::JoinHandle<Result<dse_pipeline::stream::StreamStats>> {
        let (h, ctx) = (Arc::clone(h), self.ctx.clone());
        tokio::spawn(async move { h.run(&ctx).await })
    }

    async fn stop_stream(
        &self,
        h: &Arc<CdcHandle>,
        task: tokio::task::JoinHandle<Result<dse_pipeline::stream::StreamStats>>,
    ) {
        h.stop();
        let stats = task.await.unwrap().unwrap();
        eprintln!("stream stats: {stats:?}");
        h.shutdown(&self.ctx).await.unwrap();
    }

    /// Another worker: its own context, sources and sink bindings over the shared stores,
    /// with the table bootstrapped (no drift) as on a fresh pod.
    async fn worker(&self, id: &str) -> PipelineContext {
        let src = |name: &str, u: &OraUser, secret: &str| {
            OracleEngineSource::connect_with_pool(
                OracleConfig::new(name, &self.env.dsn, &u.user, secret, &self.tz),
                self.secrets.clone(),
                6,
            )
            .unwrap()
            .with_grouped_probe(true)
        };
        let (mfga, mfgb) = (
            src("MFGA", &self.env.a, "mfga"),
            src("MFGB", &self.env.b, "mfgb"),
        );
        let (sinks, _) =
            Sinks::doris(self.doris.clone(), id, self.settings.backup_retention, None).unwrap();
        let ctx = PipelineContext::new(
            id,
            shared_stores(&self.local),
            Arc::new(MemoryNotifier::new()),
            Arc::new(WallClock),
            self.secrets.clone(),
            sinks,
            self.settings.clone(),
        )
        .with_config_store(self.local.clone())
        .with_hooks(Hooks {
            names: self.names.clone(),
            ..Hooks::default()
        });
        ctx.add_source(Arc::new(mfga.clone())).unwrap();
        ctx.add_source(Arc::new(mfgb.clone())).unwrap();
        let rep = bootstrap_into(
            &ctx,
            &mfga,
            &[(&mfgb, &self.env.b.owner)],
            &self.doris,
            &self.spec,
        )
        .await
        .unwrap();
        assert!(rep.report.is_clean(), "{:?}", rep.report.diffs);
        ctx
    }

    fn start_writers(&self, mirrored: bool, threads: usize, ops: usize, seed: u64) -> Writers {
        self.start_writers_long(mirrored, threads, ops, seed, Duration::ZERO)
    }

    /// Writers plus a long transaction (6 s) opened `long_delay` after the start.
    fn start_writers_long(
        &self,
        mirrored: bool,
        threads: usize,
        ops: usize,
        seed: u64,
        long_delay: Duration,
    ) -> Writers {
        self.start_writers_with_gate(mirrored, threads, ops, seed, long_delay, false)
    }

    fn start_writers_with_gate(
        &self,
        mirrored: bool,
        threads: usize,
        ops: usize,
        seed: u64,
        long_delay: Duration,
        gated: bool,
    ) -> Writers {
        let stop = Arc::new(AtomicBool::new(false));
        let mut out = Vec::new();
        for i in 0..threads {
            let stop = stop.clone();
            let (env, t) = (self.env.clone(), self.t.clone());
            out.push(std::thread::spawn(move || {
                let mut conns = vec![owner_conn(&env, &env.a)];
                if mirrored {
                    conns.push(owner_conn(&env, &env.b));
                }
                writer(conns, t, format!("W{i}_"), ops, seed + i as u64, stop);
            }));
        }
        let (env, t) = (self.env.clone(), self.t.clone());
        let open_gate = gated.then(|| Arc::clone(&self.long_open_gate));
        let opened = Arc::clone(&self.long_opened);
        let opened_notify = Arc::clone(&self.long_opened_notify);
        let release_gate = gated.then(|| Arc::clone(&self.long_release));
        let done = Arc::clone(&self.long_committed);
        out.push(std::thread::spawn(move || {
            let mut conns = vec![owner_conn(&env, &env.a)];
            if mirrored {
                conns.push(owner_conn(&env, &env.b));
            }
            long_and_rollback(
                conns,
                t,
                long_delay,
                Duration::from_secs(6),
                open_gate,
                opened,
                opened_notify,
                release_gate,
            );
            done.store(true, Ordering::SeqCst);
        }));
        Writers { stop, handles: out }
    }

    async fn wait_long_opened(&self) {
        let deadline = Instant::now() + Duration::from_secs(30);
        while !self.long_opened.load(Ordering::SeqCst) {
            let rem = deadline.saturating_duration_since(Instant::now());
            assert!(!rem.is_zero(), "long transaction did not open in 30s");
            let notified = self.long_opened_notify.notified();
            if self.long_opened.load(Ordering::SeqCst) {
                break;
            }
            let _ = tokio::time::timeout(rem.min(Duration::from_millis(200)), notified).await;
        }
    }
}

struct Writers {
    stop: Arc<AtomicBool>,
    handles: Vec<std::thread::JoinHandle<()>>,
}

async fn join_all(ws: Writers) {
    ws.stop.store(true, Ordering::Relaxed);
    tokio::task::spawn_blocking(move || {
        for w in ws.handles {
            w.join().expect("writer thread panicked");
        }
    })
    .await
    .unwrap();
}

/// Leases, checkpoints and concurrency slots every worker of a test shares.
fn shared_stores(local: &Arc<Local>) -> Stores {
    Stores {
        leases: local.clone(),
        state: local.clone(),
        limiter: local.clone(),
    }
}

/// Set up Oracle tables on both owners, Doris databases and a context, run `body`, and drop
/// everything even when the body fails.
async fn with_fixture<F, Fut>(name: &str, seed_rows: usize, body: F)
where
    F: FnOnce(Arc<Fx>) -> Fut + Send + 'static,
    Fut: Future<Output = ()> + Send + 'static,
{
    let Some(env) = env() else { return };
    let started = std::time::Instant::now();
    let suffix: String = uuid::Uuid::new_v4().simple().to_string()[..6].to_uppercase();
    let t = format!("PL_{suffix}");
    let table = t.to_lowercase();
    let db = format!("dse_it_{}", uuid::Uuid::new_v4().simple());
    eprintln!("[{name}] Oracle table {t}, Doris database {db}");

    let (e2, t2) = (env.clone(), t.clone());
    let (owner_a, owner_b, tz) = tokio::task::spawn_blocking(move || {
        let a = owner_conn(&e2, &e2.a);
        let b = owner_conn(&e2, &e2.b);
        create_cdc_table(&a, &t2, &e2.a.user);
        create_cdc_table(&b, &t2, &e2.b.user);
        seed(&[&a, &b], &t2, "S", seed_rows, 1);
        let tz = server_tz(&a);
        (
            Arc::new(std::sync::Mutex::new(a)),
            Arc::new(std::sync::Mutex::new(b)),
            tz,
        )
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

    let secrets = Arc::new(Secrets(HashMap::from([
        ("mfga".to_string(), env.a.password.clone()),
        ("mfgb".to_string(), env.b.password.clone()),
    ])));
    let mfga = OracleEngineSource::connect_with_pool(
        OracleConfig::new("MFGA", &env.dsn, &env.a.user, "mfga", &tz),
        secrets.clone(),
        6,
    )
    .unwrap();
    let mfgb = OracleEngineSource::connect_with_pool(
        OracleConfig::new("MFGB", &env.dsn, &env.b.user, "mfgb", &tz),
        secrets.clone(),
        6,
    )
    .unwrap();
    let clock = Arc::new(WallClock);
    let settings = PipelineSettings {
        poll_interval: Duration::from_millis(200),
        max_wait: Duration::from_millis(300),
        drain_timeout: Duration::from_secs(60),
        target_splits: 4,
        reconcile_bucket_size: 1_000,
        // Test-sized source group: transactions up to 7 s, rewind 8 s.
        switch: dse_pipeline::SwitchSettings {
            default: SourceGroupSettings {
                rewind: Duration::from_secs(8),
                max_transaction_duration: Duration::from_secs(7),
            },
            ..Default::default()
        },
        ..PipelineSettings::default()
    };
    let local = Arc::new(Local::new(clock.clone()));
    let (sinks, _) =
        Sinks::doris(doris.clone(), "it-worker", settings.backup_retention, None).unwrap();
    let names = Arc::new(MemoryNamesStore::default());
    let notifier = Arc::new(MemoryNotifier::new());
    let ctx = PipelineContext::new(
        "it-worker",
        shared_stores(&local),
        notifier.clone(),
        clock,
        secrets.clone(),
        sinks,
        settings.clone(),
    )
    .with_config_store(local.clone())
    .with_hooks(Hooks {
        names: names.clone(),
        ..Hooks::default()
    })
    .with_reconcile(Arc::new(OracleDorisSides {
        sources: HashMap::from([
            ("MFGA".to_string(), mfga.clone()),
            ("MFGB".to_string(), mfgb.clone()),
        ]),
        doris: doris.clone(),
    }));
    ctx.add_source(Arc::new(mfga.clone())).unwrap();
    ctx.add_source(Arc::new(mfgb.clone())).unwrap();

    let spec = TableSpec {
        table: table.clone(),
        owner: env.a.owner.clone(),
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
        cdc_capture: Default::default(),
        accept_dst_fallback_risk: false,
        accept_tied_order_risk: false,
        accept_late_commit_risk: false,
        tuning: Default::default(),
        hole_suspect_after: None,
        raw_partition: None,
    };
    let fx = Arc::new(Fx {
        env: env.clone(),
        owner_a: Arc::clone(&owner_a),
        owner_b: Arc::clone(&owner_b),
        t: t.clone(),
        table: table.clone(),
        db: db.clone(),
        doris: doris.clone(),
        ctx,
        names,
        notifier,
        long_open_gate: Arc::new(AtomicBool::new(false)),
        long_opened: Arc::new(AtomicBool::new(false)),
        long_opened_notify: Arc::new(tokio::sync::Notify::new()),
        long_release: Arc::new(AtomicBool::new(false)),
        long_committed: Arc::new(AtomicBool::new(false)),
        local,
        spec: spec.clone(),
        tz: tz.clone(),
        secrets,
        settings,
    });
    let fx2 = Arc::clone(&fx);
    eprintln!("[{name}] setup {:?}", started.elapsed());
    let result = tokio::spawn(async move {
        let rep = bootstrap_into(
            &fx2.ctx,
            &mfga,
            &[(&mfgb, &fx2.env.b.owner)],
            &fx2.doris,
            &spec,
        )
        .await
        .unwrap();
        assert!(rep.report.is_clean(), "{:?}", rep.report.diffs);
        // A second bootstrap finds the tables and reports no drift.
        let again = bootstrap_into(
            &fx2.ctx,
            &mfga,
            &[(&mfgb, &fx2.env.b.owner)],
            &fx2.doris,
            &spec,
        )
        .await
        .unwrap();
        assert!(again.report.is_clean(), "{:?}", again.report.diffs);
        tokio::time::timeout(Duration::from_secs(300), body(fx2))
            .await
            .expect("test timed out");
    })
    .await;

    if let Some(h) = fx.ctx.stream(&table) {
        let _ = h.shutdown(&fx.ctx).await;
    }
    for d in [format!("{db}_v"), db.clone()] {
        let _ = doris
            .query(&format!("DROP DATABASE IF EXISTS `{d}` FORCE"))
            .await;
    }
    let t2 = t.clone();
    let _ = tokio::task::spawn_blocking(move || {
        let a = owner_a.lock().unwrap_or_else(|e| e.into_inner());
        let b = owner_b.lock().unwrap_or_else(|e| e.into_inner());
        drop_cdc_table(&a, &t2);
        drop_cdc_table(&b, &t2);
    })
    .await;
    eprintln!("[{name}] total {:?}", started.elapsed());
    if let Err(e) = result {
        std::panic::resume_unwind(e.into_panic());
    }
}

async fn start_stream(fx: &Fx) -> Arc<CdcHandle> {
    CdcHandle::start(&fx.ctx, &fx.table, CdcStreamParams::default(), 1)
        .await
        .unwrap()
}

async fn wait_stream_state(
    h: &Arc<CdcHandle>,
    pred: impl Fn(&dse_engine::CdcStreamJob) -> bool,
    label: &str,
) {
    let deadline = Instant::now() + Duration::from_secs(30);
    loop {
        if h.lock().await.as_ref().is_some_and(&pred) {
            return;
        }
        assert!(
            Instant::now() < deadline,
            "timed out waiting for stream state: {label}"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

// ---------------------------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------------------------

/// CdcStream under concurrent random writers, a long transaction and a rollback.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn cdc_stream_converges_under_workload() {
    with_fixture("cdc_stream", 2_000, |fx| async move {
        let h = start_stream(&fx).await;
        let task = fx.spawn_stream(&h);
        let ws = fx.start_writers(false, 3, 1_500, 10);
        join_all(ws).await;
        fx.converge(&fx.env.a, Duration::from_secs(120)).await;
        // B and U rows of one update share a serial in the log.
        let s = fx.ctx.table(&fx.table).unwrap().schema();
        let (serial, op) = (
            s.meta_name(MetaColumn::SerialId),
            s.meta_name(MetaColumn::Op),
        );
        let rows = fx
            .doris
            .query(&format!(
                "SELECT COUNT(*) FROM (SELECT `{serial}` FROM `{}`.`{}_log` \
                 GROUP BY `{serial}` HAVING SUM(CASE WHEN `{op}` = 'B' THEN 1 ELSE 0 END) > 0 \
                 AND SUM(CASE WHEN `{op}` = 'U' THEN 1 ELSE 0 END) > 0) x",
                fx.db, fx.table
            ))
            .await
            .unwrap();
        assert!(rows[0].get::<i64, _>(0).unwrap() > 0);
        fx.stop_stream(&h, task).await;
    })
    .await;
}

/// DataInit while writers run: raw_v never shows a stable row missing or a monotonic counter
/// going back, and the final state equals the source.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn data_init_under_workload() {
    with_fixture("data_init", 3_000, |fx| async move {
        let h = start_stream(&fx).await;
        let task = fx.spawn_stream(&h);
        fx.converge(&fx.env.a, Duration::from_secs(120)).await;

        // A ticker row whose QTY only grows.
        let (env, t) = (fx.env.clone(), fx.t.clone());
        let stop = Arc::new(AtomicBool::new(false));
        let stop2 = Arc::clone(&stop);
        let ticker = std::thread::spawn(move || {
            let c = owner_conn(&env, &env.a);
            c.execute(
                &format!("INSERT INTO {t} (LOT_ID, SEQ_NO, QTY) VALUES ('TICK', 1, 0)"),
                &[],
            )
            .unwrap();
            c.commit().unwrap();
            while !stop2.load(Ordering::SeqCst) {
                c.execute(
                    &format!("UPDATE {t} SET QTY = QTY + 1 WHERE LOT_ID = 'TICK'"),
                    &[],
                )
                .unwrap();
                c.commit().unwrap();
                std::thread::sleep(Duration::from_millis(50));
            }
        });
        let hw_before = h.lock().await.as_ref().unwrap().high_watermark();
        let ws = fx.start_writers(false, 2, 2_000, 20);
        wait_stream_state(
            &h,
            |j| j.high_watermark() > hw_before,
            "writers advancing stream before DataInit",
        )
        .await;

        // Another worker runs DataInit: it shares only the stores with the stream owner.
        let ctx = fx.worker("w2").await;
        let table = fx.table.clone();
        let di = tokio::spawn(async move {
            run_data_init(&ctx, &table, &DataInitParams::default(), 77).await
        });
        // Sample raw_v while DataInit runs. Seeded rows ("S…") are never touched by writers.
        let mut last_tick = -1.0_f64;
        let mut samples = 0;
        while !di.is_finished() {
            let rows = fx
                .doris
                .query(&format!(
                    "SELECT SUM(CASE WHEN LOT_ID LIKE 'S%' THEN 1 ELSE 0 END), \
                     MAX(CASE WHEN LOT_ID = 'TICK' THEN QTY END) FROM {}",
                    fx.view()
                ))
                .await
                .unwrap();
            let stable: i64 = rows[0].get::<Option<i64>, _>(0).unwrap().unwrap_or(0);
            assert_eq!(
                stable, 3_000,
                "seeded rows missing from raw_v during DataInit"
            );
            if let Some(Some(tick)) = rows[0].get::<Option<String>, _>(1) {
                let tick: f64 = tick.parse().unwrap();
                assert!(
                    tick >= last_tick,
                    "ticker went back from {last_tick} to {tick}"
                );
                last_tick = tick;
            }
            samples += 1;
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        let out = di.await.unwrap().unwrap();
        eprintln!("DataInit: {out:?} ({samples} samples, tick {last_tick})");
        assert_eq!(out.target, "cdc");
        stop.store(true, Ordering::SeqCst);
        tokio::task::spawn_blocking(move || ticker.join().unwrap())
            .await
            .unwrap();
        join_all(ws).await;
        fx.converge(&fx.env.a, Duration::from_secs(120)).await;
        fx.stop_stream(&h, task).await;
    })
    .await;
}

/// SwitchSource from MFGA to MFGB (mirrored writes), run from another worker while a
/// transaction is open across the switch; final state equal.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn switch_source_mfga_to_mfgb() {
    with_fixture("switch_source", 1_000, |fx| async move {
        let h = start_stream(&fx).await;
        let task = fx.spawn_stream(&h);
        let w2 = fx.worker("w2").await;
        // Wait until the stream is active and MFGB has rows older than the rewind window so the
        // rewind cut lands inside MFGB (`start_serial_hw > 0`), while holding the long transaction
        // open across the switch via the AtomicBool/Notify handshake.
        let ws = fx.start_writers_with_gate(true, 2, 6_000, 30, Duration::ZERO, true);
        wait_stream_state(
            &h,
            |j| j.high_watermark() > 0 && j.coverage_ms().is_some(),
            "MFGA stream active before switch",
        )
        .await;
        let rewind_ms = ms_i64(fx.settings.switch.for_source("MFGB").rewind);
        let mfgb = fx.ctx.source("MFGB").unwrap();
        let cut_deadline = Instant::now() + Duration::from_secs(30);
        loop {
            let cov = h.lock().await.as_ref().and_then(|j| j.coverage_ms());
            if let Some(cov) = cov
                && mfgb
                    .binary_search_serial_by_time(&fx.table, cov - rewind_ms)
                    .await
                    .unwrap()
                    .is_some_and(|s| s > 1)
            {
                break;
            }
            assert!(
                Instant::now() < cut_deadline,
                "MFGB did not age past rewind window"
            );
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        // Open the long transaction right before the switch and hold it open across the switch.
        fx.long_open_gate.store(true, Ordering::SeqCst);
        fx.wait_long_opened().await;
        assert!(
            !fx.long_committed.load(Ordering::SeqCst),
            "the long transaction must be open across the switch"
        );
        assert!(
            ws.handles.iter().any(|w| !w.is_finished()),
            "writers must still run across the switch"
        );
        let out = run_switch_source(
            &w2,
            &fx.table,
            &SwitchSourceParams {
                target_source: Some("MFGB".into()),
                ..Default::default()
            },
            3,
        )
        .await
        .unwrap();
        fx.long_release.store(true, Ordering::SeqCst);
        eprintln!("SwitchSource: {out:?}");
        assert_eq!(out.new_source, "MFGB");
        assert_eq!(out.new_epoch, out.old_epoch + 1);
        assert!(out.coverage_ms.is_some(), "{out:?}");
        assert!(out.start_serial_hw > 0, "rewind cut inside MFGB: {out:?}");
        join_all(ws).await;
        assert_eq!(
            fx.oracle_rows(&fx.env.a).await,
            fx.oracle_rows(&fx.env.b).await
        );
        fx.converge(&fx.env.b, Duration::from_secs(120)).await;
        fx.stop_stream(&h, task).await;
    })
    .await;
}

/// Live reproduction of the stale and missing rows: the stream stops polling for a while (as
/// when its loads and applies are slow) while mirrored writes go on.
///
/// 1. The pipeline switch MFGA -> MFGB re-reads from before the old stream's coverage point:
///    raw_v equals the source.
/// 2. The engine's `switch_source_light` MFGB -> MFGA in-process after the same kind of stall
///    (before the fix it anchored a 3 s rewind on now and lost about 2000 keys here): it
///    anchors on the MFGB stream's coverage point, so raw_v equals the source.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn switch_source_after_a_stall_both_ways() {
    with_fixture("switch_lag", 500, |fx| async move {
        let h = start_stream(&fx).await;
        let task = fx.spawn_stream(&h);
        let w2 = fx.worker("w2").await;
        let ws = fx.start_writers_long(true, 2, 9_000, 70, Duration::from_secs(1));
        wait_stream_state(
            &h,
            |j| j.high_watermark() > 0 && j.coverage_ms().is_some(),
            "MFGA stream caught up before first stall",
        )
        .await;

        // 1. Stall, then the pipeline switch from w2.
        fx.ctx.pause.pause(&fx.table);
        tokio::time::sleep(Duration::from_secs(6)).await;
        let out = run_switch_source(
            &w2,
            &fx.table,
            &SwitchSourceParams {
                target_source: Some("MFGB".into()),
                ..Default::default()
            },
            3,
        )
        .await
        .unwrap();
        fx.ctx.pause.resume(&fx.table);
        let now = i64::try_from(fx.ctx.clock.now().as_millis()).unwrap();
        let lag_ms = out.coverage_ms.map(|c| now - c);
        eprintln!("pipeline SwitchSource after a 6 s stall (coverage lag {lag_ms:?} ms): {out:?}");

        // 2. Stall again, then the engine's switch back to MFGA. Wait for MFGB to establish
        //    coverage and for MFGA's rewind cut (`coverage - rewind`) to pass the initial
        //    rolled-back `RB0..RB4` serials (501..505) so the re-read does not re-open them as
        //    permanent holes.
        wait_stream_state(
            &h,
            |j| j.epoch() == out.new_epoch && j.high_watermark() > 0 && j.coverage_ms().is_some(),
            "MFGB stream caught up before second stall",
        )
        .await;
        let rewind_a_ms = ms_i64(fx.ctx.settings.switch.for_source("MFGA").rewind);
        let mfga = fx.ctx.source("MFGA").unwrap();
        let cut_deadline = Instant::now() + Duration::from_secs(30);
        loop {
            let cov = h.lock().await.as_ref().and_then(|j| j.coverage_ms());
            if let Some(cov) = cov
                && mfga
                    .binary_search_serial_by_time(&fx.table, cov - rewind_a_ms)
                    .await
                    .unwrap()
                    .is_some_and(|s| s > 510)
            {
                break;
            }
            assert!(
                Instant::now() < cut_deadline,
                "MFGA rewind window did not pass initial rollback"
            );
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        fx.ctx.pause.pause(&fx.table);
        tokio::time::sleep(Duration::from_secs(6)).await;
        assert!(
            ws.handles.iter().any(|w| !w.is_finished()),
            "writers must still run across the second switch"
        );
        h.stop();
        task.await.unwrap().unwrap();
        let (hw_b, holes_b, old) = {
            let mut g = h.lock().await;
            let j = g.as_ref().unwrap();
            let (hw, holes) = (j.high_watermark(), j.open_holes());
            (hw, holes, g.take().unwrap())
        };
        let ctx = &fx.ctx;
        let rewind = ctx.settings.switch.for_source("MFGA");
        let (job, r) = switch_source_light(
            old,
            cdc_config(
                ctx,
                ctx.table(&fx.table).unwrap().schema(),
                &CdcStreamParams::default(),
                1,
            ),
            rewind,
            Arc::clone(&ctx.leases),
            ctx.source("MFGA").unwrap(),
            Arc::clone(&ctx.sinks.log),
            Arc::clone(&ctx.sinks.applier),
            Arc::clone(&ctx.state),
            Arc::new(Local::new(Arc::clone(&ctx.clock))),
            ctx.write_gate.clone(),
            Arc::clone(&ctx.notifier),
            ctx.pause.clone(),
            ctx.shutdown.clone(),
            Arc::clone(&ctx.clock),
            Arc::new(std::sync::Mutex::new(DualApplyState::default())),
        )
        .await
        .unwrap();
        job.graceful_shutdown().await.unwrap();
        h.shutdown(ctx).await.unwrap();
        ctx.pause.resume(&fx.table);
        let now = i64::try_from(ctx.clock.now().as_millis()).unwrap();
        let coverage = r.plan.coverage_ms.expect("the MFGB stream caught up once");
        eprintln!(
            "engine switch_source_light after a 6 s stall (coverage lag {} ms): MFGB stream \
             hw {hw_b} ({} holes), MFGA re-read from {} (T0 {})",
            now - coverage,
            holes_b.len(),
            r.start_serial_hw + 1,
            r.plan.rewind_start_ms
        );
        assert!(
            now - coverage >= 5_000,
            "no stall: coverage lag {} ms",
            now - coverage
        );
        assert_eq!(r.plan.rewind_start_ms, coverage - ms_i64(rewind.rewind));
        let h2 = start_stream(&fx).await;
        let task2 = fx.spawn_stream(&h2);
        join_all(ws).await;
        // Let the stream read everything, then compare once.
        let max_a = ctx
            .source("MFGA")
            .unwrap()
            .max_serial_id(&fx.table)
            .await
            .unwrap()
            .unwrap();
        let start = Instant::now();
        loop {
            let done = {
                let g = h2.lock().await;
                g.as_ref().is_some_and(|j| {
                    j.high_watermark() >= max_a
                        && j.open_holes().is_empty()
                        && j.rewind_apply_barrier().is_none()
                        && j.applied_batch_id() == j.last_batch_id()
                })
            };
            if done {
                break;
            }
            assert!(
                start.elapsed() < Duration::from_secs(120),
                "{}",
                fx.debug_state().await
            );
            tokio::time::sleep(Duration::from_millis(300)).await;
        }
        let want = fx.oracle_rows(&fx.env.a).await;
        let got = fx.doris_rows().await;
        let missing: Vec<_> = want
            .keys()
            .filter(|k| !got.contains_key(*k))
            .cloned()
            .collect();
        let stale: Vec<_> = got
            .keys()
            .filter(|k| !want.contains_key(*k))
            .cloned()
            .collect();
        let changed: Vec<_> = want
            .iter()
            .filter(|(k, v)| got.get(*k).is_some_and(|g| g != *v))
            .map(|(k, _)| k.clone())
            .collect();
        eprintln!(
            "engine switch result: {} missing, {} stale, {} with old values (of {} rows)",
            missing.len(),
            stale.len(),
            changed.len(),
            want.len()
        );
        assert!(
            missing.is_empty() && stale.is_empty() && changed.is_empty(),
            "engine switch after a stall: missing {:?}, stale {:?}, changed {:?}",
            &missing[..missing.len().min(5)],
            &stale[..stale.len().min(5)],
            &changed[..changed.len().min(5)]
        );
        fx.stop_stream(&h2, task2).await;
    })
    .await;
}

/// Reconcile finds a log row deleted on purpose and the hole re-read writes it back.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn reconcile_restores_deleted_log_row() {
    with_fixture("reconcile", 500, |fx| async move {
        let h = start_stream(&fx).await;
        let task = fx.spawn_stream(&h);
        let ws = fx.start_writers(false, 2, 300, 40);
        join_all(ws).await;
        fx.converge(&fx.env.a, Duration::from_secs(120)).await;

        let clean = run_reconcile(&fx.ctx, &fx.table, &ReconcileParams::default(), 5)
            .await
            .unwrap();
        assert!(clean.clean, "{}", clean.summary);

        let s = fx.ctx.table(&fx.table).unwrap().schema();
        let serial = s.meta_name(MetaColumn::SerialId).to_string();
        let op = s.meta_name(MetaColumn::Op).to_string();
        let log = format!("`{}`.`{}_log`", fx.db, fx.table);
        let victim: i64 = fx
            .doris
            .query(&format!(
                "SELECT MAX(`{serial}`) FROM {log} WHERE `{op}` = 'U'"
            ))
            .await
            .unwrap()[0]
            .get::<i64, _>(0)
            .unwrap();
        fx.doris
            .query(&format!(
                "DELETE FROM {log} WHERE `{serial}` = {victim} AND `{op}` = 'U'"
            ))
            .await
            .unwrap();
        let count_sql =
            format!("SELECT COUNT(*) FROM {log} WHERE `{serial}` = {victim} AND `{op}` = 'U'");
        let count = || async {
            fx.doris.query(&count_sql).await.unwrap()[0]
                .get::<i64, _>(0)
                .unwrap()
        };
        assert_eq!(count().await, 0);

        // Run 5 persisted `last_reconciled_serial` past `victim`, so re-checking an
        // already-reconciled row after manual log deletion uses an explicit window.
        let found = run_reconcile(
            &fx.ctx,
            &fx.table,
            &ReconcileParams {
                window_minutes: Some(60),
                ..Default::default()
            },
            6,
        )
        .await
        .unwrap();
        eprintln!("Reconcile: {}", found.summary);
        assert_eq!(found.missing_keys, 1, "{}", found.summary);
        assert_eq!(found.reread_serials, vec![u64::try_from(victim).unwrap()]);
        // The stream owner re-reads the hole.
        let start = Instant::now();
        while count().await == 0 {
            assert!(
                start.elapsed() < Duration::from_secs(30),
                "log row not restored"
            );
            tokio::time::sleep(Duration::from_millis(200)).await;
        }
        let after = run_reconcile(&fx.ctx, &fx.table, &ReconcileParams::default(), 7)
            .await
            .unwrap();
        assert!(after.clean, "{}", after.summary);
        fx.converge(&fx.env.a, Duration::from_secs(30)).await;
        fx.stop_stream(&h, task).await;
    })
    .await;
}

/// RenameMetaColumns (seq included) while the stream and writers run.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn rename_meta_columns_mid_stream() {
    with_fixture("rename", 1_000, |fx| async move {
        let h = start_stream(&fx).await;
        let task = fx.spawn_stream(&h);
        let ws = fx.start_writers(false, 2, 1_500, 50);
        let w2 = fx.worker("w2").await;
        wait_stream_state(
            &h,
            |j| j.high_watermark() > 0 && j.applied_batch_id() > 0,
            "stream active before meta column rename",
        )
        .await;
        // Requested by another worker; the stream owner runs it.
        let out = run_rename_meta_columns(
            &w2,
            &fx.table,
            &RenameMetaColumnsParams {
                expected_version: 1,
                target: MetaRenameTarget::Names(renamed_meta()),
            },
            9,
        )
        .await
        .unwrap();
        eprintln!("Rename: {out:?}");
        assert!(out.stream_restarted);
        assert_eq!(out.renamed.len(), 11);
        let entry = fx.ctx.table(&fx.table).unwrap();
        assert_eq!(entry.meta_version, Some(2));
        assert_eq!(entry.schema().meta, renamed_meta());
        assert_eq!(fx.names.saved().len(), 1);
        let e2 = w2.refresh_table(&fx.table).await.unwrap();
        assert_eq!(
            (e2.meta_version, e2.schema().meta.clone()),
            (Some(2), renamed_meta())
        );
        join_all(ws).await;
        fx.converge(&fx.env.a, Duration::from_secs(120)).await;
        let raw = columns(&fx.doris, &fx.db, &fx.table).await.unwrap();
        assert!(raw.iter().any(|c| c.name == "chg_seq"));
        assert!(!raw.iter().any(|c| c.name == MetaColumn::Seq.default_name()));
        let check = entry.ddl.ensure(&fx.doris).await.unwrap();
        assert!(check.is_clean(), "{:?}", check.diffs);
        fx.stop_stream(&h, task).await;
    })
    .await;
}

fn ms_i64(d: Duration) -> i64 {
    i64::try_from(d.as_millis()).unwrap()
}
