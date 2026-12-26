// Shared by chaos_it.rs and scale_out_it.rs through `include!` (one copy, no `pub` noise).
// Real dse-server and dse-worker processes on 127.0.0.1 with PG coordination, 10 or 20 CDC tables
// under Oracle load; see the headers of those files.

use mysql_async::prelude::Queryable;
use mysql_async::{OptsBuilder, Pool as DorisPool};
use serde_json::{Value, json};
use sqlx::Row;
use sqlx::postgres::{PgPool, PgPoolOptions};
use std::collections::{BTreeMap, HashMap};
use std::fs::File;
use std::net::TcpListener as StdTcpListener;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Output, Stdio};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, OnceLock};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

// Ten tables still require both incumbents to hand work to the three
// newcomers. Both the DataInit and mirrored switch targets remain in the set.
fn table_count() -> usize {
    if short_drill() { 10 } else { 20 }
}
const DATAINIT_TABLE: usize = 3;
const SWITCH_TABLE: usize = 7;
const WORKERS: usize = 3;
const SEED_ROWS: i64 = 200;
const LOAD_THREADS: usize = 4;
const LEASE_TTL_SECS: u64 = 6;
fn short_drill() -> bool {
    std::env::var("DSE_IT_SHORT").as_deref() == Ok("1")
}
const CHAOS_SECS: u64 = 240;
/// Worker default S3 checkpoint retention (`state_store.s3.retention`).
const S3_RETENTION: usize = 10;
/// Scale-out: workers at start and after scaling up.
const SCALE_FROM: usize = 2;
const SCALE_TO: usize = 5;
/// Scale-out: load time with 2 workers before scaling up, and after scaling down.
const SCALE_WARMUP_SECS: u64 = 40;
const SCALE_TAIL_SECS: u64 = 40;
/// Scale-out: longest wait for the new workers to get tables (asserted; streams are handed off
/// by cooperative rebalance, one per worker per 2 s renew interval).
const SCALE_REBALANCE_LIMIT_SECS: u64 = 120;
/// Scale-out: wait for an automatic takeover after SIGTERM (lease TTL is 6 s).
const SCALE_AUTO_TAKEOVER_SECS: u64 = 30;
const APPROVAL_JOB_ID_BASE: u64 = 1_000_000_000_000;

// ---------------------------------------------------------------------------------------------
// Seeded randomness
// ---------------------------------------------------------------------------------------------

#[derive(Clone)]
struct Rng(u64);

impl Rng {
    fn next_u64(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9E37_79B9_7F4A_7C15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        z ^ (z >> 31)
    }
    /// Uniform in `lo..hi` (`hi` exclusive).
    fn range(&mut self, lo: u64, hi: u64) -> u64 {
        lo + self.next_u64() % (hi - lo).max(1)
    }
    fn pick(&mut self, n: usize) -> usize {
        (self.next_u64() % n as u64) as usize
    }
}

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

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum StateMode {
    Pg,
    Doris,
    S3,
}

#[derive(Clone, Debug)]
struct S3Env {
    endpoint: String,
    bucket: String,
    /// SeaweedFS filer HTTP base URL (no auth), used to read and delete checkpoint objects.
    filer: String,
}

/// Default filer URL: the S3 endpoint with the dev filer port.
fn default_filer(endpoint: &str) -> String {
    match endpoint.trim_end_matches('/').rsplit_once(':') {
        Some((host, port)) if port.bytes().all(|b| b.is_ascii_digit()) => {
            format!("{host}:19001")
        }
        _ => panic!("cannot derive the filer URL from {endpoint}; set DSE_IT_CHAOS_S3_FILER"),
    }
}

#[derive(Clone)]
struct ChaosEnv {
    state: StateMode,
    s3: Option<S3Env>,
    dsn: String,
    mfga: OraUser,
    mfgb: OraUser,
    pg_url: String,
    doris_host: String,
    doris_port: u16,
    doris_user: String,
    doris_password: String,
    doris_be_host: Option<String>,
}

fn must(name: &str) -> String {
    std::env::var(name)
        .ok()
        .filter(|v| !v.is_empty())
        .unwrap_or_else(|| panic!("the live drill is enabled but {name} is not set"))
}

/// The drill environment, when `gate` (`DSE_IT_CHAOS` or `DSE_IT_SCALE_OUT`) is `1`.
fn load_env(gate: &str) -> Option<ChaosEnv> {
    if std::env::var(gate).ok().as_deref() != Some("1") {
        eprintln!("[chaos] skipped: set {gate}=1 (see the header of the test file)");
        return None;
    }
    let opt = |n: &str| std::env::var(n).ok().filter(|v| !v.is_empty());
    let state = match opt("DSE_IT_CHAOS_STATE").as_deref().unwrap_or("pg") {
        "pg" => StateMode::Pg,
        "doris" => StateMode::Doris,
        "s3" => StateMode::S3,
        other => panic!("DSE_IT_CHAOS_STATE must be pg, doris or s3, not {other:?}"),
    };
    let s3 = (state == StateMode::S3).then(|| {
        // The workers resolve the keys themselves (env:DSE_S3_ACCESS_KEY / _SECRET_KEY).
        must("DSE_S3_ACCESS_KEY");
        must("DSE_S3_SECRET_KEY");
        let endpoint = must("DSE_S3_ENDPOINT");
        S3Env {
            filer: opt("DSE_IT_CHAOS_S3_FILER")
                .unwrap_or_else(|| default_filer(&endpoint))
                .trim_end_matches('/')
                .to_string(),
            bucket: must("DSE_S3_BUCKET"),
            endpoint,
        }
    });
    Some(ChaosEnv {
        state,
        s3,
        dsn: must("DSE_ORACLE_DSN"),
        mfga: OraUser {
            user: must("DSE_ORACLE_USER"),
            password: must("DSE_ORACLE_PASSWORD"),
            owner: must("DSE_ORACLE_OWNER").to_uppercase(),
            owner_password: must("DSE_ORACLE_OWNER_PASSWORD"),
        },
        mfgb: OraUser {
            user: must("DSE_ORACLE_MFGB_USER"),
            password: must("DSE_ORACLE_MFGB_PASSWORD"),
            owner: must("DSE_ORACLE_MFGB_OWNER").to_uppercase(),
            owner_password: must("DSE_ORACLE_MFGB_OWNER_PASSWORD"),
        },
        pg_url: must("DSE_PG_URL"),
        doris_host: must("DSE_DORIS_MYSQL_HOST"),
        doris_port: opt("DSE_DORIS_MYSQL_PORT")
            .map(|s| s.parse().expect("DSE_DORIS_MYSQL_PORT"))
            .unwrap_or(9030),
        doris_user: opt("DSE_DORIS_USER").unwrap_or_else(|| "root".into()),
        doris_password: std::env::var("DSE_DORIS_PASSWORD").unwrap_or_default(),
        doris_be_host: opt("DSE_DORIS_BE_HOST"),
    })
}

fn seeds() -> Vec<u64> {
    match std::env::var("DSE_IT_CHAOS_SEEDS") {
        Ok(s) if !s.trim().is_empty() => s
            .split(',')
            .map(|x| {
                x.trim()
                    .parse()
                    .expect("DSE_IT_CHAOS_SEEDS: comma-separated u64")
            })
            .collect(),
        _ => {
            let base = SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .unwrap()
                .as_nanos() as u64
                ^ u64::from(std::process::id());
            let mut r = Rng(base);
            vec![r.next_u64() % 1_000_000, r.next_u64() % 1_000_000]
        }
    }
}

fn pick_free_port() -> u16 {
    StdTcpListener::bind("127.0.0.1:0")
        .and_then(|l| l.local_addr())
        .expect("ephemeral port")
        .port()
}

fn workspace_root() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR"))
        .parent()
        .and_then(Path::parent)
        .expect("workspace root")
        .to_path_buf()
}

static BINARIES: OnceLock<(PathBuf, PathBuf, PathBuf)> = OnceLock::new();

fn binaries() -> (PathBuf, PathBuf, PathBuf) {
    BINARIES
        .get_or_init(|| {
            if let Some(dir) = std::env::var_os("DSE_IT_BIN_DIR") {
                let dir = PathBuf::from(dir);
                let paths = (
                    dir.join("dse-server"),
                    dir.join("dse-worker"),
                    dir.join("dse"),
                );
                for path in [&paths.0, &paths.1, &paths.2] {
                    assert!(
                        std::fs::metadata(path).is_ok_and(|m| m.len() > 0),
                        "missing prepared executable {}",
                        path.display()
                    );
                }
                return paths;
            }
            let root = workspace_root();
            let status = Command::new("cargo")
                .current_dir(&root)
                .args([
                    "build",
                    "-j1", // Serialize links inside the memory-limited runner.
                    "--bin",
                    "dse-server",
                    "--bin",
                    "dse-worker",
                    "--bin",
                    "dse",
                ])
                .status()
                .expect("spawn cargo build");
            assert!(status.success(), "cargo build failed: {status}");
            let dir = std::env::var("CARGO_TARGET_DIR")
                .ok()
                .filter(|s| !s.trim().is_empty())
                .map(PathBuf::from)
                .unwrap_or_else(|| root.join("target"))
                .join("debug");
            (
                dir.join("dse-server"),
                dir.join("dse-worker"),
                dir.join("dse"),
            )
        })
        .clone()
}

/// Suffix of every DSE table name in this round: empty, except with the S3 state store, where
/// the checkpoint paths (`checkpoints/<table>/`) in the shared dev bucket must be run-unique.
static TABLE_SUFFIX: std::sync::Mutex<String> = std::sync::Mutex::new(String::new());

fn lname(i: usize) -> String {
    format!(
        "ch_t{i:02}{}",
        TABLE_SUFFIX.lock().unwrap_or_else(|e| e.into_inner())
    )
}

fn oname(i: usize) -> String {
    format!("CH_T{i:02}")
}

// ---------------------------------------------------------------------------------------------
// Oracle fixture and load
// ---------------------------------------------------------------------------------------------

fn create_tables(dsn: &str, owner: &OraUser, idxs: &[usize]) {
    let conn = oracle::Connection::connect(&owner.owner, &owner.owner_password, dsn)
        .expect("connect Oracle owner");
    for &i in idxs {
        let t = oname(i);
        drop_one(&conn, &t);
        let ddl = [
            format!(
                "CREATE TABLE {t} (ID NUMBER(12) NOT NULL, PART_KEY VARCHAR2(16) NOT NULL, \
                 VAL_NUM NUMBER(18,4), STATUS VARCHAR2(16), \
                 CONSTRAINT PK_{t} PRIMARY KEY (ID, PART_KEY))"
            ),
            format!(
                "CREATE TABLE {t}_CDC (SERIAL_ID NUMBER(19) NOT NULL, OP_TYPE VARCHAR2(2) NOT NULL, \
                 CDC_CREATED_AT TIMESTAMP(6) NOT NULL, ID NUMBER(12), PART_KEY VARCHAR2(16), \
                 VAL_NUM NUMBER(18,4), STATUS VARCHAR2(16), \
                 CONSTRAINT PK_{t}_CDC PRIMARY KEY (SERIAL_ID, OP_TYPE))"
            ),
            format!("CREATE SEQUENCE {t}_SEQ START WITH 1 INCREMENT BY 1 NOCACHE ORDER"),
            format!(
                "CREATE OR REPLACE TRIGGER {t}_TRG AFTER INSERT OR UPDATE OR DELETE ON {t} \
                 FOR EACH ROW DECLARE v_ser NUMBER(19); v_ts TIMESTAMP(6) := SYSTIMESTAMP; \
                 BEGIN v_ser := {t}_SEQ.NEXTVAL; \
                 IF INSERTING THEN \
                   INSERT INTO {t}_CDC VALUES (v_ser, 'I', v_ts, :NEW.ID, :NEW.PART_KEY, :NEW.VAL_NUM, :NEW.STATUS); \
                 ELSIF UPDATING THEN \
                   INSERT INTO {t}_CDC VALUES (v_ser, 'B', v_ts, :OLD.ID, :OLD.PART_KEY, :OLD.VAL_NUM, :OLD.STATUS); \
                   INSERT INTO {t}_CDC VALUES (v_ser, 'U', v_ts, :NEW.ID, :NEW.PART_KEY, :NEW.VAL_NUM, :NEW.STATUS); \
                 ELSE \
                   INSERT INTO {t}_CDC VALUES (v_ser, 'D', v_ts, :OLD.ID, :OLD.PART_KEY, :OLD.VAL_NUM, :OLD.STATUS); \
                 END IF; END;"
            ),
            format!("GRANT SELECT ON {t} TO {}", owner.user),
            format!("GRANT SELECT ON {t}_CDC TO {}", owner.user),
        ];
        for sql in &ddl {
            conn.execute(sql, &[])
                .unwrap_or_else(|e| panic!("{t}: {e}\n{sql}"));
        }
        conn.execute(
            &format!(
                "BEGIN FOR i IN 1..{SEED_ROWS} LOOP \
                   INSERT INTO {t} VALUES (i, 'P0', i * 1.25, CASE MOD(i, 4) WHEN 0 THEN NULL ELSE 'SEED' END); \
                 END LOOP; END;"
            ),
            &[],
        )
        .unwrap_or_else(|e| panic!("seed {t}: {e}"));
        conn.commit().expect("commit seed");
    }
}

fn drop_one(conn: &oracle::Connection, t: &str) {
    let _ = conn.execute(&format!("DROP TRIGGER {t}_TRG"), &[]);
    let _ = conn.execute(&format!("DROP SEQUENCE {t}_SEQ"), &[]);
    let _ = conn.execute(&format!("DROP TABLE {t}_CDC PURGE"), &[]);
    let _ = conn.execute(&format!("DROP TABLE {t} PURGE"), &[]);
}

fn drop_tables(dsn: &str, owner: &OraUser, idxs: &[usize]) {
    if let Ok(conn) = oracle::Connection::connect(&owner.owner, &owner.owner_password, dsn) {
        for &i in idxs {
            drop_one(&conn, &oname(i));
        }
    }
}

/// Stops the load threads when dropped (also when the test panics).
struct StopOnDrop(Arc<AtomicBool>);

impl Drop for StopOnDrop {
    fn drop(&mut self) {
        self.0.store(true, Ordering::SeqCst);
    }
}

#[derive(Default)]
struct LoadStats {
    inserts: AtomicU64,
    updates: AtomicU64,
    uk_changes: AtomicU64,
    deletes: AtomicU64,
    errors: AtomicU64,
}

type KeyUpdate = Box<dyn FnOnce(&mut Vec<(i64, String)>)>;
/// SQL, its binds, and how the thread's key set changes when it commits.
type LoadOp = (String, Vec<Box<dyn oracle::sql_type::ToSql>>, KeyUpdate);

/// One load thread owns `idxs` exclusively, so its key sets match Oracle. Writes to the switch
/// table go to MFGA and MFGB with the same values (the two sources stay identical).
fn run_load(
    env: ChaosEnv,
    idxs: Vec<usize>,
    seed: u64,
    stop: Arc<AtomicBool>,
    stats: Arc<LoadStats>,
) {
    let mut rng = Rng(seed);
    let a = oracle::Connection::connect(&env.mfga.owner, &env.mfga.owner_password, &env.dsn)
        .expect("load connect MFGA");
    let b = idxs.contains(&SWITCH_TABLE).then(|| {
        oracle::Connection::connect(&env.mfgb.owner, &env.mfgb.owner_password, &env.dsn)
            .expect("load connect MFGB")
    });
    let mut keys: HashMap<usize, Vec<(i64, String)>> = idxs
        .iter()
        .map(|&i| {
            (
                i,
                (1..=SEED_ROWS).map(|id| (id, "P0".to_string())).collect(),
            )
        })
        .collect();
    let mut next_id: i64 = SEED_ROWS + 1;
    while !stop.load(Ordering::SeqCst) {
        let i = idxs[rng.pick(idxs.len())];
        let t = oname(i);
        let ks = keys.get_mut(&i).unwrap();
        let roll = rng.range(0, 100);
        let val = (rng.range(0, 1_000_000) as f64) / 4.0;
        let status = match rng.range(0, 5) {
            0 => None,
            n => Some(format!("S{n}")),
        };
        let (sql, binds, apply): LoadOp = if roll < 45 || ks.len() < 20 {
            let id = next_id;
            next_id += 1;
            let pk = format!("P{}", rng.range(0, 4));
            (
                format!("INSERT INTO {t} (ID, PART_KEY, VAL_NUM, STATUS) VALUES (:1, :2, :3, :4)"),
                vec![
                    Box::new(id),
                    Box::new(pk.clone()),
                    Box::new(val),
                    Box::new(status),
                ],
                Box::new(move |ks: &mut Vec<(i64, String)>| ks.push((id, pk))),
            )
        } else if roll < 65 {
            let k = rng.pick(ks.len());
            let (id, pk) = ks[k].clone();
            (
                format!("UPDATE {t} SET VAL_NUM = :1, STATUS = :2 WHERE ID = :3 AND PART_KEY = :4"),
                vec![Box::new(val), Box::new(status), Box::new(id), Box::new(pk)],
                Box::new(|_: &mut Vec<(i64, String)>| {}),
            )
        } else if roll < 80 {
            // Unique-key change: move the row to another PART_KEY.
            let k = rng.pick(ks.len());
            let (id, pk) = ks[k].clone();
            let new_pk = format!("R{}", rng.range(0, 1_000_000));
            (
                format!(
                    "UPDATE {t} SET PART_KEY = :1, VAL_NUM = :2 WHERE ID = :3 AND PART_KEY = :4"
                ),
                vec![
                    Box::new(new_pk.clone()),
                    Box::new(val),
                    Box::new(id),
                    Box::new(pk),
                ],
                Box::new(move |ks: &mut Vec<(i64, String)>| ks[k] = (id, new_pk)),
            )
        } else {
            let k = rng.pick(ks.len());
            let (id, pk) = ks[k].clone();
            (
                format!("DELETE FROM {t} WHERE ID = :1 AND PART_KEY = :2"),
                vec![Box::new(id), Box::new(pk)],
                Box::new(move |ks: &mut Vec<(i64, String)>| {
                    ks.swap_remove(k);
                }),
            )
        };
        let params: Vec<&dyn oracle::sql_type::ToSql> = binds.iter().map(|b| b.as_ref()).collect();
        let mut ok = true;
        let conns: Vec<&oracle::Connection> = match (&b, i == SWITCH_TABLE) {
            (Some(b), true) => vec![&a, b],
            _ => vec![&a],
        };
        for c in &conns {
            match c.execute(&sql, &params) {
                Ok(stmt) if stmt.row_count().unwrap_or(0) == 1 => {}
                Ok(_) => ok = false,
                Err(e) => {
                    eprintln!("[chaos] load error on {t}: {e}");
                    ok = false;
                }
            }
        }
        if ok {
            for c in &conns {
                c.commit().expect("commit load");
            }
            apply(ks);
            let counter = if sql.starts_with("INSERT") {
                &stats.inserts
            } else if sql.starts_with("DELETE") {
                &stats.deletes
            } else if sql.contains("SET PART_KEY") {
                &stats.uk_changes
            } else {
                &stats.updates
            };
            counter.fetch_add(1, Ordering::Relaxed);
        } else {
            for c in &conns {
                let _ = c.rollback();
            }
            stats.errors.fetch_add(1, Ordering::Relaxed);
        }
        std::thread::sleep(Duration::from_millis(40));
    }
}

/// `(ID, PART_KEY) -> (VAL_NUM * 10000, STATUS)`.
type RowMap = BTreeMap<(i64, String), (Option<i64>, Option<String>)>;

fn oracle_rows_on(conn: &oracle::Connection, i: usize) -> RowMap {
    let rows = conn
        .query_as::<(i64, String, Option<i64>, Option<String>)>(
            &format!(
                "SELECT ID, PART_KEY, VAL_NUM * 10000, STATUS FROM {}",
                oname(i)
            ),
            &[],
        )
        .expect("snapshot query");
    rows.map(|r| {
        let (id, pk, v, s) = r.expect("snapshot row");
        ((id, pk), (v, s))
    })
    .collect()
}

fn oracle_rows(dsn: &str, owner: &OraUser, i: usize) -> RowMap {
    let conn = oracle::Connection::connect(&owner.owner, &owner.owner_password, dsn)
        .expect("connect Oracle for snapshot");
    oracle_rows_on(&conn, i)
}

fn spawn_load_threads(
    env: &ChaosEnv,
    stop: &Arc<AtomicBool>,
    stats: &Arc<LoadStats>,
    rng: &mut Rng,
) -> Vec<std::thread::JoinHandle<()>> {
    let mut load = Vec::new();
    for k in 0..LOAD_THREADS {
        let idxs: Vec<usize> = (0..table_count())
            .filter(|i| i % LOAD_THREADS == k)
            .collect();
        let (e, s, st, sd) = (
            env.clone(),
            Arc::clone(stop),
            Arc::clone(stats),
            rng.next_u64(),
        );
        load.push(std::thread::spawn(move || run_load(e, idxs, sd, s, st)));
    }
    load
}

async fn doris_rows(pool: &DorisPool, v_db: &str, i: usize) -> Result<RowMap, String> {
    let mut conn = pool.get_conn().await.map_err(|e| e.to_string())?;
    let rows: Vec<(i64, String, Option<i64>, Option<String>)> = conn
        .query(format!(
            "SELECT CAST(`ID` AS BIGINT), `PART_KEY`, CAST(`VAL_NUM` * 10000 AS BIGINT), `STATUS` \
             FROM `{v_db}`.`{}`",
            lname(i)
        ))
        .await
        .map_err(|e| e.to_string())?;
    Ok(rows
        .into_iter()
        .map(|(id, pk, v, s)| ((id, pk), (v, s)))
        .collect())
}

fn row_hash(k: &(i64, String), v: &(Option<i64>, Option<String>)) -> u64 {
    let s = format!("{}\u{1}{}\u{1}{:?}\u{1}{:?}", k.0, k.1, v.0, v.1);
    s.bytes().fold(0xcbf2_9ce4_8422_2325u64, |h, b| {
        (h ^ u64::from(b)).wrapping_mul(0x0100_0000_01b3)
    })
}

/// Per-row hash compare: `(missing in Doris, extra in Doris, differing rows)`.
fn compare(src: &RowMap, dst: &RowMap) -> (usize, usize, usize) {
    let hs: HashMap<_, _> = src.iter().map(|(k, v)| (k, row_hash(k, v))).collect();
    let hd: HashMap<_, _> = dst.iter().map(|(k, v)| (k, row_hash(k, v))).collect();
    let missing = hs.keys().filter(|k| !hd.contains_key(*k)).count();
    let extra = hd.keys().filter(|k| !hs.contains_key(*k)).count();
    let diff = hs
        .iter()
        .filter(|(k, h)| hd.get(*k).is_some_and(|d| d != *h))
        .count();
    (missing, extra, diff)
}

// ---------------------------------------------------------------------------------------------
// Processes
// ---------------------------------------------------------------------------------------------

/// Send `sig` (e.g. `-STOP`) to `pid` with the shell's builtin `kill`: the slim runner image has
/// no `/bin/kill` (procps), so `Command::new("kill")` fails there. `pid` is our own child's id.
fn send_signal(sig: &str, pid: u32) -> bool {
    Command::new("sh")
        .args(["-c", &format!("kill {sig} {pid}")])
        .status()
        .is_ok_and(|s| s.success())
}

struct Proc {
    label: String,
    child: Option<Child>,
}

impl Proc {
    fn pid(&self) -> Option<u32> {
        self.child.as_ref().map(Child::id)
    }
    fn signal(&self, sig: &str) {
        if let Some(pid) = self.pid() {
            assert!(send_signal(sig, pid), "kill {sig} {pid} failed");
        }
    }
    fn sigkill(&mut self) {
        if let Some(mut c) = self.child.take() {
            let _ = c.kill();
            let _ = c.wait();
        }
    }
    fn stop_graceful(&mut self) {
        let Some(mut c) = self.child.take() else {
            return;
        };
        send_signal("-CONT", c.id());
        send_signal("-TERM", c.id());
        let deadline = Instant::now() + Duration::from_secs(20);
        while Instant::now() < deadline {
            if let Ok(Some(_)) = c.try_wait() {
                return;
            }
            std::thread::sleep(Duration::from_millis(100));
        }
        eprintln!("[chaos] {} did not stop in 20s; killing", self.label);
        let _ = c.kill();
        let _ = c.wait();
    }
}

impl Drop for Proc {
    fn drop(&mut self) {
        if let Some(mut c) = self.child.take() {
            send_signal("-CONT", c.id());
            let _ = c.kill();
            let _ = c.wait();
        }
    }
}

struct Worker {
    id: String,
    port: u16,
    proc: Proc,
}

struct Ctx {
    env: ChaosEnv,
    state: StateBackend,
    tag: String,
    schema: String,
    log_db: String,
    raw_db: String,
    v_db: String,
    server_url: String,
    worker_bin: PathBuf,
    cli_bin: PathBuf,
    admin_token: String,
    approver_token: String,
    log_dir: PathBuf,
}

fn common_env(cmd: &mut Command, ctx_env: &ChaosEnv, log_db: &str, raw_db: &str, v_db: &str) {
    cmd.env("DSE_PG_URL", &ctx_env.pg_url)
        .env("DSE_DORIS_MYSQL_HOST", &ctx_env.doris_host)
        .env("DSE_DORIS_MYSQL_PORT", ctx_env.doris_port.to_string())
        .env("DSE_DORIS_USER", &ctx_env.doris_user)
        .env("DSE_DORIS_PASSWORD", &ctx_env.doris_password)
        .env("DSE_DORIS_LOG_DB", log_db)
        .env("DSE_DORIS_RAW_DB", raw_db)
        .env("DSE_DORIS_RAW_V_DB", v_db)
        .env("DSE_DORIS_REPLICATION_NUM", "1")
        .env("DSE_DORIS_BUCKETS", "1")
        .env("DSE_ORACLE_PASSWORD", &ctx_env.mfga.password)
        .env("DSE_ORACLE_MFGB_PASSWORD", &ctx_env.mfgb.password);
    if let Some(be) = &ctx_env.doris_be_host {
        cmd.env("DSE_DORIS_BE_HOST", be);
    }
}

fn log_file(dir: &Path, name: &str) -> (Stdio, Stdio) {
    let f = File::options()
        .create(true)
        .append(true)
        .open(dir.join(format!("{name}.log")))
        .expect("log file");
    let g = f.try_clone().expect("clone log");
    (Stdio::from(f), Stdio::from(g))
}

fn spawn_worker(ctx: &Ctx, id: &str, port: u16) -> Proc {
    let mut cmd = Command::new(&ctx.worker_bin);
    common_env(&mut cmd, &ctx.env, &ctx.log_db, &ctx.raw_db, &ctx.v_db);
    let (out, err) = log_file(&ctx.log_dir, id);
    cmd.env("DSE_WORKER_ID", id)
        .env("DSE_WORKER_HOST", "127.0.0.1")
        .env("DSE_WORKER_HEALTH_BIND", format!("127.0.0.1:{port}"))
        .env("DSE_COORD_MODE", "pg")
        .env("DSE_PG_URL_SECRET_REF", "env:DSE_PG_URL")
        .env("DSE_PG_SCHEMA", &ctx.schema)
        .env("DSE_PG_MAX_CONNECTIONS", "12")
        .env("DSE_WORKER_HEARTBEAT_INTERVAL_SECS", "2")
        .env("DSE_WORKER_HEARTBEAT_TTL_SECS", "8")
        .env("DSE_WORKER_LEASE_TTL_SECS", LEASE_TTL_SECS.to_string())
        .env("DSE_WORKER_LEASE_RENEW_INTERVAL_SECS", "2")
        .env("DSE_WORKER_POLL_INTERVAL_MS", "300")
        .env("DSE_WORKER_SHUTDOWN_DEADLINE_SECS", "15")
        .env("DSE_WORKER_READER_CONCURRENCY", "32")
        .env("DSE_PIPELINE_SWITCH_REWIND_SECS", "60")
        .env("DSE_PIPELINE_SWITCH_MAX_TXN_SECS", "20")
        .env("RUST_LOG", "info,dse_worker=info,dse_pipeline=info")
        .stdout(out)
        .stderr(err);
    match &ctx.state {
        StateBackend::Pg => {
            cmd.env("DSE_STATE_STORE_MODE", "pg");
        }
        StateBackend::Doris { db } => {
            cmd.env("DSE_STATE_STORE_MODE", "doris")
                .env("DSE_DORIS_META_DB", db);
            if !ctx.env.doris_password.is_empty() {
                cmd.env("DSE_DORIS_PASSWORD_SECRET_REF", "env:DSE_DORIS_PASSWORD");
            }
        }
        StateBackend::S3 { s3 } => {
            cmd.env("DSE_STATE_STORE_MODE", "s3")
                .env("DSE_S3_ENDPOINT", &s3.endpoint)
                .env("DSE_S3_BUCKET", &s3.bucket)
                .env("DSE_S3_PATH_STYLE", "true")
                .env("DSE_S3_ACCESS_KEY_SECRET_REF", "env:DSE_S3_ACCESS_KEY")
                .env("DSE_S3_SECRET_KEY_SECRET_REF", "env:DSE_S3_SECRET_KEY");
        }
    }
    Proc {
        label: id.to_string(),
        child: Some(cmd.spawn().expect("spawn dse-worker")),
    }
}

// ---------------------------------------------------------------------------------------------
// Checkpoints in the chosen StateStore
// ---------------------------------------------------------------------------------------------

#[derive(Clone, Debug)]
enum StateBackend {
    Pg,
    Doris { db: String },
    S3 { s3: S3Env },
}

/// table -> (fencing token, state).
type Checkpoints = BTreeMap<String, (u64, Value)>;

/// Reads every table's current checkpoint straight from the store the workers write to.
#[derive(Clone)]
struct StateReader {
    backend: StateBackend,
    pg: PgPool,
    doris: DorisPool,
    http: reqwest::Client,
}

impl StateReader {
    /// Checkpoint object names (`<token:020>-<seq:020>.json`) in one filer directory; a missing
    /// directory is empty.
    async fn filer_list(&self, dir: &str) -> Result<Vec<String>, String> {
        // Small pages: the filer sizes its buffers by `limit`, and a large one every few seconds
        // drove the 256 MiB SeaweedFS container out of memory.
        const PAGE: usize = 100;
        let mut names = Vec::new();
        let mut last = String::new();
        loop {
            let resp = self
                .http
                .get(format!("{dir}?limit={PAGE}&lastFileName={last}"))
                .header("Accept", "application/json")
                .send()
                .await
                .map_err(|e| format!("filer list {dir}: {e}"))?;
            if resp.status() == reqwest::StatusCode::NOT_FOUND {
                return Ok(names);
            }
            let listing: Value = resp
                .error_for_status()
                .map_err(|e| format!("filer list {dir}: {e}"))?
                .json()
                .await
                .map_err(|e| format!("filer list {dir}: {e}"))?;
            let page: Vec<String> = listing["Entries"]
                .as_array()
                .into_iter()
                .flatten()
                .filter_map(|e| e["FullPath"].as_str())
                .filter_map(|p| p.rsplit('/').next())
                .map(str::to_string)
                .collect();
            let done = page.len() < PAGE;
            if let Some(l) = page.last() {
                last.clone_from(l);
            }
            names.extend(
                page.into_iter()
                    .filter(|n| n.len() == 46 && n.ends_with(".json")),
            );
            if done {
                return Ok(names);
            }
        }
    }

    /// S3 only: checkpoint objects per table under this round's prefixes.
    async fn s3_object_counts(&self) -> Result<BTreeMap<String, usize>, String> {
        let StateBackend::S3 { s3 } = &self.backend else {
            return Ok(BTreeMap::new());
        };
        let mut out = BTreeMap::new();
        for i in 0..table_count() {
            let table = lname(i);
            let dir = format!("{}/buckets/{}/checkpoints/{table}/", s3.filer, s3.bucket);
            out.insert(table, self.filer_list(&dir).await?.len());
        }
        Ok(out)
    }

    /// [`Self::read`] with a few retries for transient store errors.
    async fn read_retrying(&self) -> Result<Checkpoints, String> {
        let mut last = String::new();
        for _ in 0..5 {
            match self.read().await {
                Ok(c) => return Ok(c),
                Err(e) => last = e,
            }
            tokio::time::sleep(Duration::from_secs(2)).await;
        }
        Err(last)
    }

    async fn read(&self) -> Result<Checkpoints, String> {
        let mut out = Checkpoints::new();
        match &self.backend {
            StateBackend::Pg => {
                let rows = sqlx::query(
                    "SELECT table_name, token::text AS token, state FROM dse_checkpoint",
                )
                .fetch_all(&self.pg)
                .await
                .map_err(|e| format!("PG: {e}"))?;
                for r in rows {
                    let token: String = r.get("token");
                    let token = token
                        .parse()
                        .map_err(|e| format!("PG token {token}: {e}"))?;
                    out.insert(r.get("table_name"), (token, r.get("state")));
                }
            }
            StateBackend::Doris { db } => {
                let mut c = self
                    .doris
                    .get_conn()
                    .await
                    .map_err(|e| format!("Doris: {e}"))?;
                let rows: Vec<(String, String, String)> = c
                    .query(format!(
                        "SELECT table_name, CAST(token AS STRING), state FROM `{db}`.`dse_checkpoint`"
                    ))
                    .await
                    .map_err(|e| format!("Doris: {e}"))?;
                for (table, token, state) in rows {
                    let token = token
                        .parse()
                        .map_err(|e| format!("Doris token {token}: {e}"))?;
                    let state = serde_json::from_str(&state)
                        .map_err(|e| format!("Doris state of {table}: {e}"))?;
                    out.insert(table, (token, state));
                }
            }
            StateBackend::S3 { s3 } => {
                for i in 0..table_count() {
                    let table = lname(i);
                    let dir = format!("{}/buckets/{}/checkpoints/{table}/", s3.filer, s3.bucket);
                    // `<token:020>-<seq:020>.json`: the greatest name is the current checkpoint.
                    let Some(newest) = self.filer_list(&dir).await?.into_iter().max() else {
                        continue;
                    };
                    let v: Value = self
                        .http
                        .get(format!("{dir}{newest}"))
                        .send()
                        .await
                        .and_then(reqwest::Response::error_for_status)
                        .map_err(|e| format!("filer read {dir}{newest}: {e}"))?
                        .json()
                        .await
                        .map_err(|e| format!("checkpoint {dir}{newest}: {e}"))?;
                    let token = v["token"]
                        .as_u64()
                        .filter(|_| v["table"] == table.as_str())
                        .ok_or_else(|| format!("checkpoint {dir}{newest}: bad metadata {v}"))?;
                    out.insert(table, (token, v["state"].clone()));
                }
            }
        }
        Ok(out)
    }
}

/// Per-table progress samples: the fencing token never decreases, nor does `(epoch, hw)`.
#[derive(Default)]
struct CheckpointMonitor {
    last: BTreeMap<String, (u64, u64, u64)>,
    regressions: Vec<String>,
    samples: u64,
    read_errors: u64,
}

impl CheckpointMonitor {
    fn observe(&mut self, cps: &Checkpoints) {
        self.samples += 1;
        for (table, (token, state)) in cps {
            let epoch = state["epoch"].as_u64().unwrap_or(0);
            let hw = state["hw"].as_u64().unwrap_or(0);
            if let Some(&(pt, pe, ph)) = self.last.get(table)
                && (*token < pt || (epoch, hw) < (pe, ph))
            {
                let msg = format!(
                    "{table}: (token {pt}, epoch {pe}, hw {ph}) -> (token {token}, epoch {epoch}, hw {hw})"
                );
                eprintln!("[chaos] checkpoint went backwards: {msg}");
                self.regressions.push(msg);
            }
            self.last.insert(table.clone(), (*token, epoch, hw));
        }
    }
}

async fn http_ok(client: &reqwest::Client, url: &str) -> Option<String> {
    let r = client
        .get(url)
        .timeout(Duration::from_secs(5))
        .send()
        .await
        .ok()?;
    if r.status().is_success() {
        r.text().await.ok()
    } else {
        None
    }
}

async fn wait_http(client: &reqwest::Client, url: &str, timeout: Duration) {
    let deadline = Instant::now() + timeout;
    while Instant::now() < deadline {
        if http_ok(client, url).await.is_some() {
            return;
        }
        tokio::time::sleep(Duration::from_millis(300)).await;
    }
    panic!("{url} not ready within {timeout:?}");
}

fn describe(o: &Output) -> String {
    format!(
        "exit={:?}\nstdout: {}\nstderr: {}",
        o.status.code(),
        String::from_utf8_lossy(&o.stdout),
        String::from_utf8_lossy(&o.stderr)
    )
}

async fn cli(ctx: &Ctx, token: &str, args: &[&str], extra_env: &[(&str, &str)]) -> Value {
    let mut cmd = tokio::process::Command::new(&ctx.cli_bin);
    cmd.args(["--server", &ctx.server_url, "--json"])
        .args(args)
        .env("DSE_TOKEN", token);
    for (k, v) in extra_env {
        cmd.env(k, v);
    }
    let out = cmd.output().await.expect("spawn dse");
    assert!(
        out.status.success(),
        "dse {args:?} failed: {}",
        describe(&out)
    );
    serde_json::from_slice(&out.stdout).unwrap_or_else(|e| panic!("dse {args:?}: {e}"))
}

// ---------------------------------------------------------------------------------------------
// Coordination state (read directly from the PG schema)
// ---------------------------------------------------------------------------------------------

/// Active table leases: table -> (owner, token).
async fn table_leases(pg: &PgPool) -> HashMap<String, (String, i64)> {
    let rows = sqlx::query("SELECT key, owner, token FROM dse_lease WHERE expires > now()")
        .fetch_all(pg)
        .await
        .unwrap_or_default();
    let mut out = HashMap::new();
    for r in rows {
        let key: String = r.get("key");
        if key.starts_with("slot:")
            || key.starts_with("work:")
            || key.starts_with("leader")
            || key.contains(":write")
        {
            continue;
        }
        let suffix = key.rsplit(':').next().unwrap_or_default();
        if suffix.starts_with("ch_t") {
            out.insert(
                suffix.to_string(),
                (r.get::<String, _>("owner"), r.get::<i64, _>("token")),
            );
        }
    }
    out
}

fn most_leases(leases: &HashMap<String, (String, i64)>) -> Option<String> {
    let mut count: BTreeMap<&str, usize> = BTreeMap::new();
    for (owner, _) in leases.values() {
        *count.entry(owner).or_default() += 1;
    }
    count
        .into_iter()
        .max_by_key(|(_, n)| *n)
        .map(|(o, _)| o.to_string())
}

/// Every active table-scoped lease (same key family as [`table_leases`], not collapsed): table ->
/// (owner -> keys). More than one owner for a table means two workers held it at once.
async fn table_owners(pg: &PgPool) -> BTreeMap<String, BTreeMap<String, Vec<String>>> {
    let rows = sqlx::query("SELECT key, owner FROM dse_lease WHERE expires > now()")
        .fetch_all(pg)
        .await
        .unwrap_or_default();
    let mut out: BTreeMap<String, BTreeMap<String, Vec<String>>> = BTreeMap::new();
    for r in rows {
        let key: String = r.get("key");
        if key.starts_with("slot:")
            || key.starts_with("work:")
            || key.starts_with("leader")
            || key.contains(":write")
        {
            continue;
        }
        let table = key.rsplit(':').next().unwrap_or_default().to_string();
        if table.starts_with("ch_t") {
            out.entry(table)
                .or_default()
                .entry(r.get("owner"))
                .or_default()
                .push(key);
        }
    }
    out
}

/// Table leases per worker (workers without one included, with 0).
fn lease_counts(
    leases: &HashMap<String, (String, i64)>,
    workers: &[Worker],
) -> BTreeMap<String, usize> {
    let mut out: BTreeMap<String, usize> = workers.iter().map(|w| (w.id.clone(), 0)).collect();
    for (owner, _) in leases.values() {
        *out.entry(owner.clone()).or_default() += 1;
    }
    out
}

/// Sample the table leases; record any table held by two workers at once.
async fn sample_leases(pg: &PgPool, report: &mut Report, double: &mut Vec<String>) {
    report.lease_samples += 1;
    for (table, owners) in table_owners(pg).await {
        if owners.len() > 1 {
            let msg = format!("{table} held by {owners:?}");
            eprintln!("[scale] TWO HOLDERS: {msg}");
            double.push(msg);
        }
    }
}

/// Scenario I: 2 workers under load, add 3 (do the new ones get tables, and how fast), then stop
/// 3 with SIGTERM (how fast do the 2 left take over everything). No table may have two holders.
async fn scale_out(
    ctx: &Ctx,
    http: &reqwest::Client,
    pg: &PgPool,
    workers: &mut Vec<Worker>,
    report: &mut Report,
) {
    let mut double = Vec::new();
    let warm_until =
        Instant::now() + Duration::from_secs(if short_drill() { 12 } else { SCALE_WARMUP_SECS });
    while Instant::now() < warm_until {
        sample_leases(pg, report, &mut double).await;
        tokio::time::sleep(Duration::from_secs(1)).await;
    }
    report.leases_at_2 = lease_counts(&table_leases(pg).await, workers);
    eprintln!("[scale] {SCALE_FROM} workers: {:?}", report.leases_at_2);

    // Scale up.
    let t_up = Instant::now();
    let mut new_ids = Vec::new();
    for n in workers.len() + 1..=SCALE_TO {
        let id = format!("chaos-w{n}");
        let port = pick_free_port();
        let proc = spawn_worker(ctx, &id, port);
        workers.push(Worker {
            id: id.clone(),
            port,
            proc,
        });
        new_ids.push(id);
    }
    for w in workers.iter().filter(|w| new_ids.contains(&w.id)) {
        wait_http(
            http,
            &format!("http://127.0.0.1:{}/readyz", w.port),
            Duration::from_secs(90),
        )
        .await;
    }
    eprintln!(
        "[scale] {} new workers ready after {:?}",
        new_ids.len(),
        t_up.elapsed()
    );
    let deadline = t_up + Duration::from_secs(SCALE_REBALANCE_LIMIT_SECS);
    loop {
        sample_leases(pg, report, &mut double).await;
        let leases = table_leases(pg).await;
        let counts = lease_counts(&leases, workers);
        if leases.len() == table_count() && new_ids.iter().all(|id| counts[id] >= 1) {
            report.rebalance_after = Some(t_up.elapsed());
            break;
        }
        if Instant::now() > deadline {
            break;
        }
        tokio::time::sleep(Duration::from_secs(1)).await;
    }
    report.leases_at_5 = lease_counts(&table_leases(pg).await, workers);
    eprintln!(
        "[scale] {SCALE_TO} workers: {:?}; every new worker holds a table after {:?}",
        report.leases_at_5, report.rebalance_after
    );
    assert!(
        report.rebalance_after.is_some(),
        "cooperative rebalance must give every new worker a table within \
         {SCALE_REBALANCE_LIMIT_SECS}s: {:?}",
        report.leases_at_5
    );

    // Scale down: SIGTERM (sh builtin) to the 3 workers holding the most tables.
    let mut order: Vec<(usize, String)> = report
        .leases_at_5
        .iter()
        .map(|(id, n)| (*n, id.clone()))
        .collect();
    order.sort_by(|a, b| b.cmp(a));
    let stop_ids: Vec<String> = order
        .into_iter()
        .take(SCALE_TO - SCALE_FROM)
        .map(|(_, id)| id)
        .collect();
    let (stopping, kept): (Vec<Worker>, Vec<Worker>) = std::mem::take(workers)
        .into_iter()
        .partition(|w| stop_ids.contains(&w.id));
    *workers = kept;
    let live: Vec<String> = workers.iter().map(|w| w.id.clone()).collect();
    eprintln!("[scale] SIGTERM to {stop_ids:?}; {live:?} must take over");
    let t_down = Instant::now();
    let stops: Vec<_> = stopping
        .into_iter()
        .map(|mut w| {
            tokio::task::spawn_blocking(move || {
                let t = Instant::now();
                w.proc.stop_graceful();
                (w.id, t.elapsed())
            })
        })
        .collect();
    // Automatic takeover (leases released or expired, work re-leased by the 2 left).
    let all_live = |leases: &HashMap<String, (String, i64)>| {
        leases.len() == table_count() && leases.values().all(|(o, _)| live.contains(o))
    };
    let deadline = t_down + Duration::from_secs(SCALE_AUTO_TAKEOVER_SECS);
    loop {
        sample_leases(pg, report, &mut double).await;
        let leases = table_leases(pg).await;
        if all_live(&leases) {
            report.takeover_after = Some(t_down.elapsed());
            break;
        }
        if Instant::now() > deadline {
            break;
        }
        tokio::time::sleep(Duration::from_millis(500)).await;
    }
    report.leases_after_stop = lease_counts(&table_leases(pg).await, workers);
    assert!(
        report.takeover_after.is_some(),
        "survivors must automatically take over all {} tables within {SCALE_AUTO_TAKEOVER_SECS}s: {:?}",
        table_count(),
        report.leases_after_stop
    );
    for h in stops {
        let (id, took) = h.await.expect("stop worker");
        eprintln!("[scale] {id} exited {took:?} after SIGTERM");
    }
    eprintln!(
        "[scale] after stopping 3: {:?}; automatic takeover after {:?}",
        lease_counts(&table_leases(pg).await, workers),
        report.takeover_after
    );
    assert!(
        double.is_empty(),
        "tables held by two workers at once: {double:?}"
    );
}

/// Active write-gate leases (swap lease or shared slots) per table.
async fn write_gate_holders(pg: &PgPool) -> BTreeMap<String, Vec<String>> {
    let rows = sqlx::query(
        "SELECT key, owner FROM dse_lease WHERE expires > now() AND key LIKE '%:write%'",
    )
    .fetch_all(pg)
    .await
    .unwrap_or_default();
    let mut out: BTreeMap<String, Vec<String>> = BTreeMap::new();
    for r in rows {
        let key: String = r.get("key");
        if let Some(t) = (0..table_count())
            .map(lname)
            .find(|t| key.contains(&format!("table:{t}:write")))
        {
            out.entry(t)
                .or_default()
                .push(format!("{key} ({})", r.get::<String, _>("owner")));
        }
    }
    out
}

/// Open holes outside a SwitchSource hole, per table.
async fn non_switch_holes(reader: &StateReader) -> BTreeMap<String, Vec<(u64, u64)>> {
    let mut out = BTreeMap::new();
    let cps = match reader.read().await {
        Ok(c) => c,
        Err(e) => {
            out.insert(format!("<read error: {e}>"), Vec::new());
            return out;
        }
    };
    for (table, (_, state)) in cps {
        let sw = state.get("switch_hole").filter(|v| !v.is_null()).map(|h| {
            (
                h["start"].as_u64().unwrap_or(0),
                h["end"].as_u64().unwrap_or(0),
            )
        });
        let open: Vec<(u64, u64)> = state["holes"]
            .as_array()
            .into_iter()
            .flatten()
            .filter_map(|h| {
                let s = h
                    .get("start")
                    .and_then(Value::as_u64)
                    .or_else(|| h.as_u64())?;
                let e = h.get("end").and_then(Value::as_u64).unwrap_or(s);
                Some((s, e))
            })
            .filter(|(s, e)| !sw.is_some_and(|(a, b)| *s >= a && *e <= b))
            .collect();
        if !open.is_empty() {
            out.insert(table, open);
        }
    }
    out
}

async fn work_items(ctx: &Ctx) -> Vec<Value> {
    cli(ctx, &ctx.admin_token, &["jobs", "list"], &[]).await["work_items"]
        .as_array()
        .cloned()
        .unwrap_or_default()
}

async fn wait_job_done(ctx: &Ctx, job_id: u64, label: &str, timeout: Duration) {
    let deadline = Instant::now() + timeout;
    loop {
        let items = work_items(ctx).await;
        if let Some(w) = items.iter().find(|w| w["job_id"].as_u64() == Some(job_id))
            && w["state"] == "done"
        {
            return;
        }
        if Instant::now() > deadline {
            panic!("{label} job {job_id} not done within {timeout:?}");
        }
        tokio::time::sleep(Duration::from_secs(1)).await;
    }
}

async fn submit_and_approve(ctx: &Ctx, action: &str, table: &str, params: &str) -> u64 {
    let sub = cli(
        ctx,
        &ctx.admin_token,
        &[
            "approvals",
            "submit",
            "--action",
            action,
            "--table",
            table,
            "--reason",
            "chaos drill",
            "--params",
            params,
        ],
        &[],
    )
    .await;
    let id = sub["id"].as_u64().expect("approval id");
    let appr = cli(
        ctx,
        &ctx.approver_token,
        &[
            "approvals",
            "approve",
            &id.to_string(),
            "--note",
            "chaos drill",
        ],
        &[],
    )
    .await;
    assert_eq!(appr["status"], json!("ApprovedExecuted"), "{appr}");
    APPROVAL_JOB_ID_BASE + id
}

// ---------------------------------------------------------------------------------------------
// Cleanup guard
// ---------------------------------------------------------------------------------------------

struct Cleanup {
    env: ChaosEnv,
    schema: String,
    dbs: Vec<String>,
    /// Filer URLs of this round's S3 checkpoint directories.
    s3_dirs: Vec<String>,
}

impl Drop for Cleanup {
    fn drop(&mut self) {
        let env = self.env.clone();
        let schema = self.schema.clone();
        let dbs = self.dbs.clone();
        let s3_dirs = self.s3_dirs.clone();
        assert!(schema.starts_with("dse_it_chaos_"));
        let _ = std::thread::spawn(move || {
            let all: Vec<usize> = (0..table_count()).collect();
            drop_tables(&env.dsn, &env.mfga, &all);
            drop_tables(&env.dsn, &env.mfgb, &all);
            let rt = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .expect("cleanup runtime");
            rt.block_on(async {
                if let Ok(pool) = PgPoolOptions::new()
                    .max_connections(1)
                    .connect(&env.pg_url)
                    .await
                {
                    let r = sqlx::query(&format!("DROP SCHEMA IF EXISTS \"{schema}\" CASCADE"))
                        .execute(&pool)
                        .await;
                    eprintln!("[chaos] drop PG schema {schema}: {:?}", r.map(|_| ()));
                    pool.close().await;
                }
                let pool = DorisPool::new(doris_opts(&env));
                if let Ok(mut c) = pool.get_conn().await {
                    for db in &dbs {
                        assert!(db.starts_with("dse_it_chaos_"));
                        let r = c
                            .query_drop(format!("DROP DATABASE IF EXISTS `{db}`"))
                            .await;
                        eprintln!("[chaos] drop Doris database {db}: {r:?}");
                    }
                }
                let _ = pool.disconnect().await;
                let http = reqwest::Client::new();
                for dir in &s3_dirs {
                    // Only this round's run-unique `checkpoints/ch_tNN_<tag>/` directories.
                    assert!(dir.contains("/checkpoints/ch_t") && dir.ends_with('/'));
                    let r = http
                        .delete(format!("{dir}?recursive=true&ignoreRecursiveError=true"))
                        .send()
                        .await
                        .map(|r| r.status());
                    eprintln!("[chaos] delete S3 checkpoints {dir}: {r:?}");
                }
            });
        })
        .join();
    }
}

fn doris_opts(env: &ChaosEnv) -> OptsBuilder {
    OptsBuilder::default()
        .ip_or_hostname(env.doris_host.clone())
        .tcp_port(env.doris_port)
        .prefer_socket(false)
        .user(Some(env.doris_user.clone()))
        .pass((!env.doris_password.is_empty()).then_some(env.doris_password.clone()))
}

// ---------------------------------------------------------------------------------------------
// The drill
// ---------------------------------------------------------------------------------------------

#[derive(Debug, Clone)]
enum Event {
    KillMostLeases,
    KillRandom,
    DataInit,
    SwitchSource,
    PauseRandom,
}

fn schedule(rng: &mut Rng) -> Vec<(u64, Event)> {
    let mut ev = vec![
        (rng.range(15, 35), Event::KillMostLeases),
        (rng.range(40, 70), Event::DataInit),
        (rng.range(100, 130), Event::SwitchSource),
        (rng.range(150, 175), Event::PauseRandom),
        (rng.range(25, 200), Event::KillRandom),
        (rng.range(25, 200), Event::KillRandom),
    ];
    // Compress only the injection schedule. Keep every fault, real TTL,
    // outage duration, takeover deadline and final convergence check.
    if short_drill() {
        for (at, _) in &mut ev {
            *at = at.div_ceil(2);
        }
    }
    ev.sort_by_key(|(t, _)| *t);
    ev
}

#[derive(Default, Debug)]
struct Report {
    kills: Vec<String>,
    /// Worker running the DataInit split when it was killed (`None`: no split leased yet).
    datainit_owner: Option<String>,
    /// Worker streaming the switch table when it was killed during the SwitchSource.
    switch_owner: Option<String>,
    fenced: Vec<String>,
    stale_token_after_resume: f64,
    /// Scale-out: table leases per worker with 2 workers, after adding 3, and after stopping 3.
    leases_at_2: BTreeMap<String, usize>,
    leases_at_5: BTreeMap<String, usize>,
    leases_after_stop: BTreeMap<String, usize>,
    /// Scale-out: time from starting the 3 new workers until each held a table (`None`: never,
    /// within `SCALE_REBALANCE_LIMIT_SECS`).
    rebalance_after: Option<Duration>,
    /// Scale-out: time from SIGTERM to the 3 workers until the 2 left held every table.
    takeover_after: Option<Duration>,
    /// Lease samples taken while checking that no table had two holders.
    lease_samples: u64,
    state_store: String,
    checkpoint_samples: u64,
    checkpoint_read_errors: u64,
    /// S3 only: checkpoint objects under this round's prefixes at the end.
    s3_objects: usize,
}

fn metric_sum(body: &str, name: &str) -> f64 {
    body.lines()
        .filter(|l| l.starts_with(name) && !l.starts_with('#'))
        .filter_map(|l| l.rsplit(' ').next()?.parse::<f64>().ok())
        .sum()
}

/// What a round does between "all streams running" and the end checks.
// Each test binary constructs one variant.
#[allow(dead_code)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Scenario {
    /// Seeded kills, DataInit, SwitchSource and SIGSTOP with 3 workers (`chaos_it`).
    Chaos,
    /// 2 workers, then 5, then 2 again (`scale_out_it`).
    ScaleOut,
}

async fn run_round(env: &ChaosEnv, seed: u64, scenario: Scenario) -> Report {
    let mut rng = Rng(seed);
    let tag = format!(
        "{seed}_{:x}",
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_secs()
            & 0xffff
    );
    let schema = format!("dse_it_chaos_{tag}");
    let (log_db, raw_db, v_db) = (
        format!("{schema}_log"),
        format!("{schema}_raw"),
        format!("{schema}_v"),
    );
    *TABLE_SUFFIX.lock().unwrap_or_else(|e| e.into_inner()) = match env.state {
        StateMode::S3 => format!("_{tag}"),
        StateMode::Pg | StateMode::Doris => String::new(),
    };
    let state = match env.state {
        StateMode::Pg => StateBackend::Pg,
        StateMode::Doris => StateBackend::Doris {
            db: format!("dse_it_chaos_state_{tag}"),
        },
        StateMode::S3 => StateBackend::S3 {
            s3: env.s3.clone().expect("S3 env"),
        },
    };
    let mut dbs = vec![v_db.clone(), raw_db.clone(), log_db.clone()];
    if let StateBackend::Doris { db } = &state {
        dbs.push(db.clone());
    }
    let s3_dirs = match &state {
        StateBackend::S3 { s3 } => (0..table_count())
            .map(|i| {
                format!(
                    "{}/buckets/{}/checkpoints/{}/",
                    s3.filer,
                    s3.bucket,
                    lname(i)
                )
            })
            .collect(),
        _ => Vec::new(),
    };
    let _cleanup = Cleanup {
        env: env.clone(),
        schema: schema.clone(),
        dbs: dbs.clone(),
        s3_dirs,
    };
    eprintln!("[chaos] state store: {state:?}");
    // Under the (mounted, git-ignored) target dir so the logs survive the runner container.
    let log_dir = workspace_root().join("target").join("chaos").join(&schema);
    std::fs::create_dir_all(&log_dir).expect("log dir");
    eprintln!(
        "[chaos] schema {schema}; process logs in {}",
        log_dir.display()
    );

    let (server_bin, worker_bin, cli_bin) = binaries();
    let doris = DorisPool::new(doris_opts(env));
    {
        let mut c = doris.get_conn().await.expect("connect Doris");
        for db in &dbs {
            c.query_drop(format!("CREATE DATABASE `{db}`"))
                .await
                .expect("create Doris db");
        }
    }
    {
        let e = env.clone();
        tokio::task::spawn_blocking(move || {
            let all: Vec<usize> = (0..table_count()).collect();
            // Every table of a source group must exist in each mirror (the worker loads the
            // table's schema from all of them); only the switch table gets mirrored writes.
            create_tables(&e.dsn, &e.mfga, &all);
            create_tables(&e.dsn, &e.mfgb, &all);
        })
        .await
        .expect("Oracle fixture");
    }

    let http = reqwest::Client::new();
    let server_port = pick_free_port();
    let server_url = format!("http://127.0.0.1:{server_port}");
    let admin_pw = format!("Chaos-admin-{tag}");
    let approver_pw = format!("Chaos-appr-{tag}");
    let mut server = {
        let mut cmd = Command::new(&server_bin);
        common_env(&mut cmd, env, &log_db, &raw_db, &v_db);
        let (out, err) = log_file(&log_dir, "dse-server");
        cmd.args([
            "--bind",
            &format!("127.0.0.1:{server_port}"),
            "--store-mode",
            "pg",
            "--pg-schema",
            &schema,
            "--bootstrap-admin",
            "admin",
        ])
        .env("DSE_BOOTSTRAP_ADMIN_PASSWORD", &admin_pw)
        .env("RUST_LOG", "info")
        .stdout(out)
        .stderr(err);
        Proc {
            label: "dse-server".into(),
            child: Some(cmd.spawn().expect("spawn dse-server")),
        }
    };
    wait_http(
        &http,
        &format!("{server_url}/healthz"),
        Duration::from_secs(60),
    )
    .await;

    let mut ctx = Ctx {
        state: state.clone(),
        env: env.clone(),
        tag: tag.clone(),
        schema: schema.clone(),
        log_db,
        raw_db,
        v_db: v_db.clone(),
        server_url,
        worker_bin,
        cli_bin,
        admin_token: String::new(),
        approver_token: String::new(),
        log_dir: log_dir.clone(),
    };
    // Self-minted tokens (only those may submit or approve dangerous actions).
    ctx.admin_token = cli(
        &ctx,
        "",
        &[
            "token",
            "create",
            "--username",
            "admin",
            "--password-env",
            "CHAOS_PW",
            "--name",
            "chaos-admin",
        ],
        &[("CHAOS_PW", &admin_pw)],
    )
    .await["plaintext"]
        .as_str()
        .expect("admin token")
        .to_string();
    cli(
        &ctx,
        &ctx.admin_token,
        &[
            "users",
            "create",
            "--username",
            "approver1",
            "--password-env",
            "CHAOS_PW",
            "--role",
            "approver",
        ],
        &[("CHAOS_PW", &approver_pw)],
    )
    .await;
    ctx.approver_token = cli(
        &ctx,
        "",
        &[
            "token",
            "create",
            "--username",
            "approver1",
            "--password-env",
            "CHAOS_PW",
            "--name",
            "chaos-appr",
            "--role",
            "approver",
        ],
        &[("CHAOS_PW", &approver_pw)],
    )
    .await["plaintext"]
        .as_str()
        .expect("approver token")
        .to_string();

    let pg = PgPoolOptions::new()
        .max_connections(3)
        .after_connect({
            let s = schema.clone();
            move |conn, _| {
                let sql = format!("SET search_path TO \"{s}\"");
                Box::pin(async move {
                    sqlx::query(&sql).execute(conn).await?;
                    Ok(())
                })
            }
        })
        .connect(&env.pg_url)
        .await
        .expect("connect PG");

    let initial_workers = match scenario {
        Scenario::Chaos => WORKERS,
        Scenario::ScaleOut => SCALE_FROM,
    };
    let mut workers: Vec<Worker> = (1..=initial_workers)
        .map(|n| {
            let id = format!("chaos-w{n}");
            let port = pick_free_port();
            let proc = spawn_worker(&ctx, &id, port);
            Worker { id, port, proc }
        })
        .collect();
    for w in &workers {
        wait_http(
            &http,
            &format!("http://127.0.0.1:{}/readyz", w.port),
            Duration::from_secs(90),
        )
        .await;
    }

    // Config: two sources in one group (switch target), a cdc_stream schedule each.
    let tables: Vec<Value> = (0..table_count())
        .map(|i| {
            json!({
                "name": lname(i), "source": "ora_mfga", "mode": "cdc",
                "src_table": format!("{}.{}", env.mfga.owner, oname(i)),
                "cdc_table": format!("{}.{}_CDC", env.mfga.owner, oname(i)),
                "uk_cols": ["ID", "PART_KEY"], "seq_column": null, "group_commit": "off",
                "two_phase_commit": false, "paused": false,
                "source_columns": ["VAL_NUM", "STATUS"]
            })
        })
        .collect();
    let schedules: Vec<Value> = (0..table_count())
        .map(|i| {
            json!({
                "name": format!("cdc_{}", lname(i)), "sync_table": lname(i), "job_kind": "cdc_stream",
                "cron": "0 0 1 1 *", "timezone": "UTC", "misfire_policy": "skip",
                "overlap_policy": "skip", "paused": false
            })
        })
        .collect();
    let source = |name: &str, u: &OraUser, secret: &str| {
        json!({
            "name": name, "kind": "oracle", "source_group": "mfg", "dsn": env.dsn,
            "username": u.user, "secret_ref": secret, "timezone": "UTC",
            "change_probe": false, "enabled": true, "default_owner": u.owner
        })
    };
    let bundle = json!({
        "sources": [
            source("ora_mfga", &env.mfga, "env:DSE_ORACLE_PASSWORD"),
            source("ora_mfgb", &env.mfgb, "env:DSE_ORACLE_MFGB_PASSWORD"),
        ],
        "tables": tables,
        "schedules": schedules,
    });
    let cfg = log_dir.join("config.json");
    std::fs::write(&cfg, serde_json::to_vec_pretty(&bundle).unwrap()).unwrap();
    cli(
        &ctx,
        &ctx.admin_token,
        &["config", "import", cfg.to_str().unwrap(), "--yes"],
        &[],
    )
    .await;
    for i in 0..table_count() {
        cli(
            &ctx,
            &ctx.admin_token,
            &["tables", "bootstrap", &lname(i)],
            &[],
        )
        .await;
        cli(
            &ctx,
            &ctx.admin_token,
            &["schedules", "run-now", &format!("cdc_{}", lname(i))],
            &[],
        )
        .await;
    }
    let deadline = Instant::now() + Duration::from_secs(180);
    loop {
        let n = table_leases(&pg).await.len();
        if n == table_count() {
            break;
        }
        if Instant::now() >= deadline {
            let all: Vec<(String, String)> =
                sqlx::query("SELECT key, owner FROM dse_lease WHERE expires > now()")
                    .fetch_all(&pg)
                    .await
                    .unwrap_or_default()
                    .into_iter()
                    .map(|r| (r.get("key"), r.get("owner")))
                    .collect();
            let items = work_items(&ctx).await;
            panic!(
                "only {n}/{} streams leased after 180s\nleases: {all:?}\nwork items: {items:?}",
                table_count()
            );
        }
        tokio::time::sleep(Duration::from_secs(1)).await;
    }
    eprintln!(
        "[chaos] all {} streams running; starting load and chaos",
        table_count()
    );

    // Checkpoint sampler on the chosen StateStore.
    let reader = StateReader {
        backend: state.clone(),
        pg: pg.clone(),
        doris: doris.clone(),
        http: http.clone(),
    };
    let monitor = Arc::new(std::sync::Mutex::new(CheckpointMonitor::default()));
    let stop_sampler = Arc::new(AtomicBool::new(false));
    let _stop_sampler_on_panic = StopOnDrop(Arc::clone(&stop_sampler));
    let sampler = {
        let (r, m, s) = (
            reader.clone(),
            Arc::clone(&monitor),
            Arc::clone(&stop_sampler),
        );
        tokio::spawn(async move {
            while !s.load(Ordering::SeqCst) {
                match r.read().await {
                    Ok(cps) => m.lock().unwrap().observe(&cps),
                    Err(e) => {
                        let mut g = m.lock().unwrap();
                        g.read_errors += 1;
                        if g.read_errors <= 5 {
                            eprintln!("[chaos] checkpoint read failed: {e}");
                        }
                    }
                }
                tokio::time::sleep(Duration::from_secs(3)).await;
            }
        })
    };

    // Load.
    let stop = Arc::new(AtomicBool::new(false));
    let _stop_load_on_panic = StopOnDrop(Arc::clone(&stop));
    let stats = Arc::new(LoadStats::default());
    let load = spawn_load_threads(env, &stop, &stats, &mut rng);

    let mut report = Report::default();
    let events = match scenario {
        Scenario::Chaos => schedule(&mut rng),
        Scenario::ScaleOut => {
            scale_out(&ctx, &http, &pg, &mut workers, &mut report).await;
            Vec::new()
        }
    };
    eprintln!("[chaos] schedule: {events:?}");
    let t0 = Instant::now();
    let mut pending_jobs: Vec<(u64, &str)> = Vec::new();
    for (at, ev) in events {
        let wait = Duration::from_secs(at).saturating_sub(t0.elapsed());
        tokio::time::sleep(wait).await;
        let elapsed = t0.elapsed().as_secs();
        match ev {
            Event::KillMostLeases | Event::KillRandom => {
                let idx = match ev {
                    Event::KillMostLeases => {
                        let leases = table_leases(&pg).await;
                        let top = most_leases(&leases).unwrap_or_default();
                        workers.iter().position(|w| w.id == top).unwrap_or(0)
                    }
                    _ => rng.pick(WORKERS),
                };
                let down = Duration::from_secs(rng.range(3, 15));
                kill_and_restart(&ctx, &http, &mut workers[idx], down).await;
                report.kills.push(format!(
                    "t={elapsed}s {:?} {} down {:?}",
                    ev, workers[idx].id, down
                ));
            }
            Event::DataInit => {
                let job = submit_and_approve(
                    &ctx,
                    "datainit",
                    &lname(DATAINIT_TABLE),
                    r#"{"parallelism":2}"#,
                )
                .await;
                eprintln!(
                    "[chaos] t={elapsed}s DataInit job {job} on {}",
                    lname(DATAINIT_TABLE)
                );
                tokio::time::sleep(Duration::from_secs(rng.range(2, 8))).await;
                let runner = running_owner(&ctx, job).await;
                report.datainit_owner = runner.clone();
                let idx = runner
                    .and_then(|o| workers.iter().position(|w| w.id == o))
                    .unwrap_or_else(|| rng.pick(WORKERS));
                kill_and_restart(
                    &ctx,
                    &http,
                    &mut workers[idx],
                    Duration::from_secs(rng.range(3, 10)),
                )
                .await;
                report
                    .kills
                    .push(format!("t={elapsed}s during DataInit {}", workers[idx].id));
                pending_jobs.push((job, "DataInit"));
            }
            Event::SwitchSource => {
                let job = submit_and_approve(
                    &ctx,
                    "switch_source",
                    &lname(SWITCH_TABLE),
                    r#"{"target_source":"ora_mfgb","mode":"light"}"#,
                )
                .await;
                eprintln!(
                    "[chaos] t={elapsed}s SwitchSource job {job} on {}",
                    lname(SWITCH_TABLE)
                );
                tokio::time::sleep(Duration::from_secs(rng.range(2, 6))).await;
                let leases = table_leases(&pg).await;
                report.switch_owner = leases.get(&lname(SWITCH_TABLE)).map(|(o, _)| o.clone());
                let idx = leases
                    .get(&lname(SWITCH_TABLE))
                    .and_then(|(o, _)| workers.iter().position(|w| &w.id == o))
                    .unwrap_or_else(|| rng.pick(WORKERS));
                kill_and_restart(
                    &ctx,
                    &http,
                    &mut workers[idx],
                    Duration::from_secs(rng.range(3, 10)),
                )
                .await;
                report.kills.push(format!(
                    "t={elapsed}s during SwitchSource {}",
                    workers[idx].id
                ));
                pending_jobs.push((job, "SwitchSource"));
            }
            Event::PauseRandom => {
                // Pause the worker holding the most table leases, so there is something to fence.
                let top = most_leases(&table_leases(&pg).await).unwrap_or_default();
                let idx = workers
                    .iter()
                    .position(|w| w.id == top)
                    .unwrap_or_else(|| rng.pick(WORKERS));
                let w = &workers[idx];
                let before: HashMap<String, i64> = table_leases(&pg)
                    .await
                    .into_iter()
                    .filter(|(_, (o, _))| *o == w.id)
                    .map(|(t, (_, tok))| (t, tok))
                    .collect();
                assert!(!before.is_empty(), "no worker holds a table lease to pause");
                let pause = Duration::from_secs(LEASE_TTL_SECS + rng.range(6, 14));
                eprintln!(
                    "[chaos] t={elapsed}s SIGSTOP {} for {pause:?} (holds {} table leases)",
                    w.id,
                    before.len()
                );
                w.proc.signal("-STOP");
                tokio::time::sleep(pause).await;
                // Before it resumes, every lease it held must belong to someone else or carry a new token.
                let after = table_leases(&pg).await;
                let deadline = Instant::now() + Duration::from_secs(30);
                let mut not_taken: Vec<String>;
                loop {
                    let after = table_leases(&pg).await;
                    not_taken = before
                        .iter()
                        .filter(|(t, tok)| {
                            after.get(*t).is_none_or(|(o, nt)| *o == w.id && nt == *tok)
                        })
                        .map(|(t, _)| t.clone())
                        .collect();
                    if not_taken.is_empty() || Instant::now() > deadline {
                        break;
                    }
                    tokio::time::sleep(Duration::from_secs(1)).await;
                }
                drop(after);
                w.proc.signal("-CONT");
                assert!(
                    not_taken.is_empty(),
                    "leases of the paused worker {} were not taken over: {not_taken:?}",
                    w.id
                );
                report.fenced.push(format!(
                    "{}: {} leases taken over while stopped",
                    w.id,
                    before.len()
                ));
                tokio::time::sleep(Duration::from_secs(15)).await;
                let body = http_ok(&http, &format!("http://127.0.0.1:{}/metrics", w.port))
                    .await
                    .unwrap_or_default();
                report.stale_token_after_resume = metric_sum(&body, "dse_stale_token_total");
                eprintln!(
                    "[chaos] {} resumed; dse_stale_token_total={}",
                    w.id, report.stale_token_after_resume
                );
            }
        }
    }
    let rest = match scenario {
        Scenario::Chaos => Duration::from_secs(if short_drill() { 135 } else { CHAOS_SECS })
            .saturating_sub(t0.elapsed()),
        Scenario::ScaleOut => Duration::from_secs(if short_drill() { 12 } else { SCALE_TAIL_SECS }),
    };
    tokio::time::sleep(rest).await;
    stop.store(true, Ordering::SeqCst);
    for h in load {
        h.join().expect("load thread");
    }
    eprintln!(
        "[chaos] load stopped: inserts={} updates={} uk_changes={} deletes={} errors={}",
        stats.inserts.load(Ordering::Relaxed),
        stats.updates.load(Ordering::Relaxed),
        stats.uk_changes.load(Ordering::Relaxed),
        stats.deletes.load(Ordering::Relaxed),
        stats.errors.load(Ordering::Relaxed)
    );

    for (job, label) in &pending_jobs {
        wait_job_done(&ctx, *job, label, Duration::from_secs(300)).await;
    }

    // Convergence: raw_v == Oracle for every table (row count + per-row hash).
    let deadline = Instant::now() + Duration::from_secs(600);
    let (conn_a, conn_b) = {
        let env_c = env.clone();
        tokio::task::spawn_blocking(move || {
            let a = oracle::Connection::connect(
                &env_c.mfga.owner,
                &env_c.mfga.owner_password,
                &env_c.dsn,
            )
            .expect("connect Oracle MFGA for convergence");
            let b = oracle::Connection::connect(
                &env_c.mfgb.owner,
                &env_c.mfgb.owner_password,
                &env_c.dsn,
            )
            .expect("connect Oracle MFGB for convergence");
            (
                Arc::new(std::sync::Mutex::new(a)),
                Arc::new(std::sync::Mutex::new(b)),
            )
        })
        .await
        .unwrap()
    };
    let mut last = BTreeMap::new();
    loop {
        last.clear();
        for i in 0..table_count() {
            let conn = if i == SWITCH_TABLE {
                Arc::clone(&conn_b)
            } else {
                Arc::clone(&conn_a)
            };
            let src = tokio::task::spawn_blocking(move || {
                let guard = conn.lock().unwrap_or_else(|e| e.into_inner());
                oracle_rows_on(&guard, i)
            })
            .await
            .unwrap();
            let dst = doris_rows(&doris, &v_db, i).await.unwrap_or_default();
            let (m, x, d) = compare(&src, &dst);
            if m + x + d > 0 || src.len() != dst.len() {
                last.insert(lname(i), (src.len(), dst.len(), m, x, d));
            }
        }
        if last.is_empty() {
            break;
        }
        assert!(
            Instant::now() < deadline,
            "not converged after 600s: table -> (oracle rows, raw_v rows, missing, extra, differing) {last:?}"
        );
        tokio::time::sleep(Duration::from_secs(5)).await;
    }
    {
        let (dsn, a, b) = (env.dsn.clone(), env.mfga.clone(), env.mfgb.clone());
        let (ra, rb) = tokio::task::spawn_blocking(move || {
            (
                oracle_rows(&dsn, &a, SWITCH_TABLE),
                oracle_rows(&dsn, &b, SWITCH_TABLE),
            )
        })
        .await
        .unwrap();
        assert_eq!(ra, rb, "MFGA and MFGB switch tables diverged (load bug)");
    }
    eprintln!(
        "[chaos] all {} tables converged: raw_v == Oracle row for row",
        table_count()
    );

    // No open hole outside a SwitchSource hole.
    let deadline = Instant::now() + Duration::from_secs(120);
    loop {
        let holes = non_switch_holes(&reader).await;
        if holes.is_empty() {
            break;
        }
        assert!(
            Instant::now() < deadline,
            "open non-switch holes remain: {holes:?}"
        );
        tokio::time::sleep(Duration::from_secs(2)).await;
    }
    // Write gate free.
    let deadline = Instant::now() + Duration::from_secs(60);
    loop {
        let held = write_gate_holders(&pg).await;
        if held.is_empty() {
            break;
        }
        assert!(Instant::now() < deadline, "write gate still held: {held:?}");
        tokio::time::sleep(Duration::from_secs(1)).await;
    }
    // No stuck work item.
    let live: Vec<String> = workers.iter().map(|w| w.id.clone()).collect();
    let deadline = Instant::now() + Duration::from_secs(60);
    loop {
        let stuck: Vec<Value> = work_items(&ctx)
            .await
            .into_iter()
            .filter(|w| w["state"] != "done")
            .filter(|w| {
                let stream = w["job_kind"].as_str() == Some("cdc_stream");
                let leased_live = w["state"] == "leased"
                    && w["owner"]
                        .as_str()
                        .is_some_and(|o| live.iter().any(|l| l == o));
                !(stream && leased_live)
            })
            .collect();
        if stuck.is_empty() {
            break;
        }
        assert!(Instant::now() < deadline, "stuck work items: {stuck:?}");
        tokio::time::sleep(Duration::from_secs(2)).await;
    }
    eprintln!("[chaos] holes, write gate and work queue clean");

    // Every table's checkpoint is readable from the chosen store; none went backwards.
    stop_sampler.store(true, Ordering::SeqCst);
    sampler.await.expect("checkpoint sampler");
    let cps = reader
        .read_retrying()
        .await
        .unwrap_or_else(|e| panic!("final checkpoint read from {state:?} failed: {e}"));
    {
        let mut m = monitor.lock().unwrap();
        m.observe(&cps);
        let missing: Vec<String> = (0..table_count())
            .map(lname)
            .filter(|t| {
                cps.get(t).is_none_or(|(_, st)| {
                    st["epoch"].as_u64().is_none() || st["hw"].as_u64().is_none()
                })
            })
            .collect();
        assert!(
            missing.is_empty(),
            "no readable checkpoint in {state:?} for {missing:?}"
        );
        assert!(
            m.regressions.is_empty(),
            "checkpoints went backwards in {state:?}: {:?}",
            m.regressions
        );
        report.state_store = format!("{:?}", env.state);
        report.checkpoint_samples = m.samples;
        report.checkpoint_read_errors = m.read_errors;
    }
    eprintln!(
        "[chaos] all {} checkpoints readable from {:?}; {} samples, none went backwards ({} read errors)",
        table_count(),
        env.state,
        report.checkpoint_samples,
        report.checkpoint_read_errors
    );
    if env.state == StateMode::S3 {
        let counts = reader
            .s3_object_counts()
            .await
            .unwrap_or_else(|e| panic!("counting S3 checkpoint objects failed: {e}"));
        report.s3_objects = counts.values().sum();
        let over: BTreeMap<&String, &usize> = counts
            .iter()
            .filter(|(_, n)| **n > S3_RETENTION + 1)
            .collect();
        eprintln!(
            "[chaos] {} S3 checkpoint objects under this round's prefixes (max per table {:?})",
            report.s3_objects,
            counts.values().max()
        );
        assert!(
            over.is_empty(),
            "S3 checkpoint objects above retention + 1 = {}: {over:?}",
            S3_RETENTION + 1
        );
    }

    // Stop and join all remaining workers and the server in parallel, then drop/close every
    // client pool before `_cleanup` runs `DROP SCHEMA CASCADE`.
    let mut stops: Vec<_> = std::mem::take(&mut workers)
        .into_iter()
        .map(|mut w| {
            tokio::task::spawn_blocking(move || {
                w.proc.stop_graceful();
            })
        })
        .collect();
    stops.push(tokio::task::spawn_blocking(move || {
        server.stop_graceful();
    }));
    for h in stops {
        let _ = h.await;
    }
    drop(reader);
    let _ = doris.disconnect().await;
    pg.close().await;
    let _ = std::fs::remove_dir_all(&log_dir);
    let _ = &ctx.tag;
    report
}

async fn running_owner(ctx: &Ctx, job_id: u64) -> Option<String> {
    work_items(ctx)
        .await
        .into_iter()
        .find(|w| w["job_id"].as_u64() == Some(job_id) && w["state"] == "leased")
        .and_then(|w| w["owner"].as_str().map(str::to_string))
}

async fn kill_and_restart(ctx: &Ctx, http: &reqwest::Client, w: &mut Worker, down: Duration) {
    eprintln!(
        "[chaos] SIGKILL {} (pid {:?}), restart in {down:?}",
        w.id,
        w.proc.pid()
    );
    w.proc.sigkill();
    tokio::time::sleep(down).await;
    w.proc = spawn_worker(ctx, &w.id, w.port);
    wait_http(
        http,
        &format!("http://127.0.0.1:{}/readyz", w.port),
        Duration::from_secs(90),
    )
    .await;
}
