//! Large-table DataInit benchmark (roadmap stage 1): Oracle -> Doris snapshot throughput through
//! the pipeline API the worker runs (`dse_pipeline::runners::run_data_init`, CDC target).
//!
//! Gated behind `DSE_IT_DATAINIT_RUN=1` (`scripts/systest.sh --datainit`), so `scripts/it.sh`
//! never runs it. Build with `--release`: debug numbers are meaningless.
//!
//! 1. Seeds one 20-column table (numbers, varchar, date, timestamps, a nullable column, a
//!    composite UK) in the throwaway owner schema with server-side `INSERT /*+ APPEND */ ...
//!    CONNECT BY` in 1M-row chunks, adds the primary key afterwards and an empty CDC table.
//! 2. Bootstraps the Doris tables in a random `dse_it_*` database and starts the CdcStream
//!    (CDC DataInit needs a running stream owner; the CDC table stays empty).
//! 3. Phase pass (once): plans the snapshot splits and reads them one at a time (Oracle read and
//!    Arrow conversion), concatenates and encodes each split as the raw writer does.
//! 4. For each split count in `DSE_IT_DATAINIT_SPLITS`: runs DataInit, records the wall time,
//!    the in-process stage histograms (`stream_load`, `commit_2pc`, `wait_visible`,
//!    `doris_gate_wait`), process CPU and peak RSS, and Doris tablet / segment counts, then
//!    verifies the row count and checksums in raw_v.
//!
//! Environment:
//! - `DSE_IT_DATAINIT_READ_ONLY=1`: compare both planners on one seed without loading Doris.
//! - `DSE_ORACLE_DSN`, `DSE_ORACLE_USER` / `_PASSWORD`, `DSE_ORACLE_OWNER` / `_OWNER_PASSWORD`
//! - `DSE_DORIS_MYSQL_HOST`, `DSE_DORIS_MYSQL_PORT`, `DSE_DORIS_USER`, `DSE_DORIS_PASSWORD`,
//!   optional `DSE_DORIS_BE_HOST`
//! - `DSE_IT_DATAINIT_ROWS` (default 1,000,000), `DSE_IT_DATAINIT_SPLITS` (default `8,16,32`)
//! - `DSE_IT_BENCH_DIR`: shared host/container dir (`docker-stats.jsonl`, `STOP_MEMORY`,
//!   `report.md`), written by the host monitor in `scripts/systest.sh`
//! - `DSE_IT_BENCH_VM_MIN_AVAIL_MIB` (default 1536): container-local MemAvailable floor
#![cfg(feature = "it")]

use async_trait::async_trait;
use dse_coord_local::Local;
use dse_core::traits::SecretProvider;
use dse_core::{Error, Result};
use dse_engine::{EngineSource, MemoryNotifier};
use dse_jobs::{CdcStreamParams, DataInitParams};
use dse_pipeline::bootstrap::bootstrap_into;
use dse_pipeline::runners::run_data_init;
use dse_pipeline::schema::DorisLocation;
use dse_pipeline::{
    CdcHandle, OracleEngineSource, PipelineContext, PipelineSettings, Sinks, Stores, SyncMode,
    TableSpec, WallClock,
};
use dse_sink_doris::Doris;
use dse_sink_doris::ddl::DdlOptions;
use dse_source_oracle::{
    CdcColumnNames, ChunkMethod, OracleConfig, PlanRequest, SourceSchemaOptions,
};
use std::collections::{BTreeMap, HashMap};
use std::fmt::Write as _;
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

// ---------------------------------------------------------------------------------------------
// Environment
// ---------------------------------------------------------------------------------------------

#[derive(Clone)]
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
    rows: u64,
    splits: Vec<usize>,
    dir: Option<PathBuf>,
    vm_min_avail_mib: f64,
}

fn env() -> Option<Env> {
    if std::env::var("DSE_IT_DATAINIT_RUN").as_deref() != Ok("1") {
        eprintln!("skipping: DSE_IT_DATAINIT_RUN is not 1");
        return None;
    }
    let req = |k: &str| {
        std::env::var(k)
            .ok()
            .filter(|v| !v.is_empty())
            .unwrap_or_else(|| panic!("DSE_IT_DATAINIT_RUN=1 but {k} is not set"))
    };
    let opt = |k: &str| std::env::var(k).ok().filter(|v| !v.trim().is_empty());
    Some(Env {
        dsn: req("DSE_ORACLE_DSN"),
        user: req("DSE_ORACLE_USER"),
        password: req("DSE_ORACLE_PASSWORD"),
        owner: req("DSE_ORACLE_OWNER"),
        owner_password: req("DSE_ORACLE_OWNER_PASSWORD"),
        doris_host: req("DSE_DORIS_MYSQL_HOST"),
        doris_port: opt("DSE_DORIS_MYSQL_PORT")
            .and_then(|p| p.parse().ok())
            .unwrap_or(9030),
        doris_user: opt("DSE_DORIS_USER").unwrap_or_else(|| "root".into()),
        doris_password: std::env::var("DSE_DORIS_PASSWORD").unwrap_or_default(),
        be_host: opt("DSE_DORIS_BE_HOST"),
        rows: opt("DSE_IT_DATAINIT_ROWS")
            .and_then(|v| v.replace('_', "").parse().ok())
            .unwrap_or(1_000_000),
        splits: opt("DSE_IT_DATAINIT_SPLITS")
            .unwrap_or_else(|| "8,16,32".into())
            .split(',')
            .filter_map(|s| s.trim().parse().ok())
            .collect(),
        dir: opt("DSE_IT_BENCH_DIR").map(PathBuf::from),
        vm_min_avail_mib: opt("DSE_IT_BENCH_VM_MIN_AVAIL_MIB")
            .and_then(|v| v.parse().ok())
            .unwrap_or(1536.0),
    })
}

struct Secrets(HashMap<String, String>);
#[async_trait]
impl SecretProvider for Secrets {
    async fn resolve(&self, r: &str) -> Result<String> {
        self.0.get(r).cloned().ok_or(Error::NotFound)
    }
}

fn now_ms() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as i64
}

fn owner_conn(env: &Env) -> oracle::Connection {
    oracle::Connection::connect(&env.owner, &env.owner_password, &env.dsn).expect("owner connect")
}

/// IANA zone matching the Oracle server clock.
fn server_tz(c: &oracle::Connection) -> String {
    let (h, m): (i32, i32) = c
        .query_row_as(
            "SELECT EXTRACT(TIMEZONE_HOUR FROM SYSTIMESTAMP), \
             EXTRACT(TIMEZONE_MINUTE FROM SYSTIMESTAMP) FROM DUAL",
            &[],
        )
        .unwrap();
    assert_eq!(m, 0, "server offset with minutes is not supported");
    match h {
        0 => "UTC".into(),
        h if h > 0 => format!("Etc/GMT-{h}"),
        h => format!("Etc/GMT+{}", -h),
    }
}

// ---------------------------------------------------------------------------------------------
// Memory guard and process stats
// ---------------------------------------------------------------------------------------------

fn meminfo_avail_mib() -> Option<f64> {
    let s = std::fs::read_to_string("/proc/meminfo").ok()?;
    s.lines()
        .find(|l| l.starts_with("MemAvailable:"))
        .and_then(|l| l.split_whitespace().nth(1))
        .and_then(|v| v.parse::<f64>().ok())
        .map(|kib| kib / 1024.0)
}

fn guard_tripped(env: &Env) -> Option<String> {
    if let Some(dir) = &env.dir
        && let Ok(raw) = std::fs::read_to_string(dir.join("STOP_MEMORY"))
    {
        return Some(format!("host guard: {}", raw.trim()));
    }
    match meminfo_avail_mib() {
        Some(a) if a < env.vm_min_avail_mib => Some(format!(
            "MemAvailable {a:.0} MiB < {:.0} MiB floor",
            env.vm_min_avail_mib
        )),
        _ => None,
    }
}

/// User + system CPU seconds of this process.
fn cpu_secs() -> f64 {
    let Ok(s) = std::fs::read_to_string("/proc/self/stat") else {
        return 0.0;
    };
    // Fields after the command name (which may contain spaces) start at ") ".
    let rest = &s[s.rfind(')').map_or(0, |i| i + 2)..];
    let f: Vec<&str> = rest.split_whitespace().collect();
    let ticks = f.get(11).and_then(|v| v.parse::<f64>().ok()).unwrap_or(0.0)
        + f.get(12).and_then(|v| v.parse::<f64>().ok()).unwrap_or(0.0);
    ticks / 100.0
}

fn rss_mib() -> f64 {
    std::fs::read_to_string("/proc/self/status")
        .ok()
        .and_then(|s| {
            s.lines()
                .find(|l| l.starts_with("VmRSS:"))
                .and_then(|l| l.split_whitespace().nth(1))
                .and_then(|v| v.parse::<f64>().ok())
        })
        .map_or(0.0, |kib| kib / 1024.0)
}

/// Samples RSS every 250 ms and keeps the peak since the last `take`.
struct RssSampler {
    peak_kib: Arc<AtomicU64>,
    stop: Arc<AtomicBool>,
}

impl RssSampler {
    fn start() -> Self {
        let peak_kib = Arc::new(AtomicU64::new(0));
        let stop = Arc::new(AtomicBool::new(false));
        let (p, s) = (Arc::clone(&peak_kib), Arc::clone(&stop));
        std::thread::spawn(move || {
            while !s.load(Ordering::Relaxed) {
                p.fetch_max((rss_mib() * 1024.0) as u64, Ordering::Relaxed);
                std::thread::sleep(Duration::from_millis(250));
            }
        });
        Self { peak_kib, stop }
    }
    fn take_peak_mib(&self) -> f64 {
        self.peak_kib
            .swap((rss_mib() * 1024.0) as u64, Ordering::Relaxed) as f64
            / 1024.0
    }
}

impl Drop for RssSampler {
    fn drop(&mut self) {
        self.stop.store(true, Ordering::Relaxed);
    }
}

/// `stage -> (count, seconds)` from the process-wide stage histograms.
fn stage_sums() -> BTreeMap<String, (u64, f64)> {
    let text = dse_engine::timing::render_prometheus();
    let mut out: BTreeMap<String, (u64, f64)> = BTreeMap::new();
    for line in text.lines() {
        let (kind, rest) = if let Some(r) = line.strip_prefix("dse_stage_seconds_count{stage=\"") {
            ("count", r)
        } else if let Some(r) = line.strip_prefix("dse_stage_seconds_sum{stage=\"") {
            ("sum", r)
        } else {
            continue;
        };
        let Some((stage, val)) = rest.split_once("\"} ") else {
            continue;
        };
        let v: f64 = val.trim().parse().unwrap_or(0.0);
        let e = out.entry(stage.to_string()).or_default();
        if kind == "count" {
            e.0 = v as u64;
        } else {
            e.1 = v;
        }
    }
    out
}

fn stage_delta(
    before: &BTreeMap<String, (u64, f64)>,
    after: &BTreeMap<String, (u64, f64)>,
) -> BTreeMap<String, (u64, f64)> {
    after
        .iter()
        .map(|(k, (c, s))| {
            let (c0, s0) = before.get(k).copied().unwrap_or_default();
            (k.clone(), (c - c0, s - s0))
        })
        .filter(|(_, (c, _))| *c > 0)
        .collect()
}

/// Max memory per container (and min VM MemAvailable) between two timestamps, from the host
/// monitor's `docker-stats.jsonl`.
fn docker_window(
    env: &Env,
    from_ms: i64,
    to_ms: i64,
) -> (BTreeMap<String, (f64, f64)>, Option<f64>) {
    let mut out: BTreeMap<String, (f64, f64)> = BTreeMap::new();
    let mut min_avail: Option<f64> = None;
    let Some(dir) = &env.dir else {
        return (out, min_avail);
    };
    let Ok(text) = std::fs::read_to_string(dir.join("docker-stats.jsonl")) else {
        return (out, min_avail);
    };
    for line in text.lines() {
        let Ok(v) = serde_json::from_str::<serde_json::Value>(line) else {
            continue;
        };
        let ts = v["ts_ms"].as_i64().unwrap_or(0);
        if ts < from_ms || ts > to_ms {
            continue;
        }
        if let Some(a) = v["vm_avail_mib"].as_f64() {
            min_avail = Some(min_avail.map_or(a, |m: f64| m.min(a)));
        }
        if let Some(cs) = v["containers"].as_object() {
            for (name, c) in cs {
                let rss = c["rss_mib"].as_f64().unwrap_or(0.0);
                let cpu = c["cpu_pct"].as_f64().unwrap_or(0.0);
                let e = out.entry(name.clone()).or_default();
                e.0 = e.0.max(rss);
                e.1 = e.1.max(cpu);
            }
        }
    }
    (out, min_avail)
}

// ---------------------------------------------------------------------------------------------
// Oracle fixture
// ---------------------------------------------------------------------------------------------

const COLS: &str = "LOT_ID VARCHAR2(24) NOT NULL, SEQ_NO NUMBER(10) NOT NULL, \
    ROW_NO NUMBER(12) NOT NULL, QTY NUMBER(18,4), PRICE NUMBER(12,2), WEIGHT NUMBER(10,3), \
    STEP_NO NUMBER(5), YIELD_PCT NUMBER(7,4), STATUS VARCHAR2(16), EQP_ID VARCHAR2(20), \
    RECIPE VARCHAR2(40), OPERATOR_ID VARCHAR2(12), PRODUCT VARCHAR2(30), NOTE VARCHAR2(200), \
    MOVE_DATE DATE, TRACK_IN TIMESTAMP(6), TRACK_OUT TIMESTAMP(6), GRADE CHAR(1), \
    FLAG NUMBER(1), UPDATED_AT TIMESTAMP(6)";

/// Deterministic values from the row number `n` (so Oracle and Doris checksums are exact).
const GEN_SELECT: &str = "SELECT \
    'LOT' || TO_CHAR(TRUNC(n / 25)), MOD(n, 25), n, \
    MOD(n * 7919, 100000000) / 10000, MOD(n * 31, 1000000) / 100, MOD(n * 17, 10000000) / 1000, \
    MOD(n, 500), MOD(n * 13, 1000000) / 10000, \
    CASE MOD(n, 5) WHEN 0 THEN 'WAIT' WHEN 1 THEN 'RUN' WHEN 2 THEN 'HOLD' WHEN 3 THEN 'DONE' \
      ELSE 'SCRAP' END, \
    'EQP' || LPAD(MOD(n, 997), 5, '0'), \
    'RCP-' || MOD(n, 10007) || '-' || RPAD('X', MOD(n, 20) + 5, 'X'), \
    'OP' || MOD(n, 3001), 'PRD' || MOD(n, 251) || '_REV' || MOD(n, 7), \
    CASE WHEN MOD(n, 10) < 3 THEN 'note for row ' || n ELSE NULL END, \
    DATE '2020-01-01' + MOD(n, 2000), \
    TIMESTAMP '2020-01-01 00:00:00' + NUMTODSINTERVAL(MOD(n, 63072000) + MOD(n, 1000) / 1000, 'SECOND'), \
    TIMESTAMP '2020-01-01 01:00:00' + NUMTODSINTERVAL(MOD(n, 63072000) + MOD(n, 997) / 1000, 'SECOND'), \
    CHR(65 + MOD(n, 5)), MOD(n, 2), \
    TIMESTAMP '2024-06-01 00:00:00' + NUMTODSINTERVAL(MOD(n, 2592000), 'SECOND')";

fn create_and_seed(env: &Env, t: &str) -> (Duration, f64) {
    let c = owner_conn(env);
    for sql in [
        format!("CREATE TABLE {t} ({COLS}) NOLOGGING"),
        format!(
            "CREATE TABLE {t}_CDC ({COLS}, SERIAL_ID NUMBER(19) NOT NULL, \
             CDC_CREATED_AT TIMESTAMP(6) NOT NULL, OP_TYPE CHAR(1) NOT NULL)"
        ),
        format!("CREATE INDEX {t}_CDC_SER ON {t}_CDC (SERIAL_ID)"),
    ] {
        c.execute(&sql, &[])
            .unwrap_or_else(|e| panic!("{sql}: {e}"));
    }
    let start = Instant::now();
    let chunk = 1_000_000u64;
    let mut base = 0u64;
    while base < env.rows {
        let n = chunk.min(env.rows - base);
        let sql = format!(
            "INSERT /*+ APPEND */ INTO {t} {GEN_SELECT} \
             FROM (SELECT :1 + LEVEL AS n FROM DUAL CONNECT BY LEVEL <= :2)"
        );
        c.execute(&sql, &[&(base as i64), &(n as i64)])
            .unwrap_or_else(|e| panic!("seed chunk at {base}: {e}"));
        c.commit().unwrap();
        base += n;
        eprintln!(
            "[datainit] seeded {base} / {} rows ({:.0?})",
            env.rows,
            start.elapsed()
        );
    }
    for sql in [
        format!("ALTER TABLE {t} ADD CONSTRAINT {t}_PK PRIMARY KEY (LOT_ID, SEQ_NO)"),
        format!("BEGIN DBMS_STATS.GATHER_TABLE_STATS(USER, '{t}', estimate_percent => 1); END;"),
        format!("GRANT SELECT ON {t} TO {}", env.user),
        format!("GRANT SELECT ON {t}_CDC TO {}", env.user),
    ] {
        c.execute(&sql, &[])
            .unwrap_or_else(|e| panic!("{sql}: {e}"));
    }
    let mb: f64 = c
        .query_row_as(
            "SELECT NVL(SUM(BYTES), 0) / 1048576 FROM USER_SEGMENTS WHERE SEGMENT_NAME = :1",
            &[&t],
        )
        .unwrap();
    (start.elapsed(), mb)
}

fn drop_tables(env: &Env, t: &str) {
    let Ok(c) = oracle::Connection::connect(&env.owner, &env.owner_password, &env.dsn) else {
        return;
    };
    for sql in [
        format!("DROP TABLE {t} PURGE"),
        format!("DROP TABLE {t}_CDC PURGE"),
    ] {
        let _ = c.execute(&sql, &[]);
    }
}

/// Whole-table aggregates and a sampled row digest; the same numbers on both sides.
#[derive(Debug, PartialEq)]
struct Checksum {
    rows: i64,
    sum_row_no: i64,
    sum_qty_x10000: i64,
    sum_price_x100: i64,
    notes: i64,
    sum_recipe_len: i64,
    sample: Vec<String>,
}

fn oracle_checksum(env: &Env, t: &str) -> Checksum {
    let c = owner_conn(env);
    let (rows, sum_row_no, sum_qty_x10000, sum_price_x100, notes, sum_recipe_len): (
        i64,
        i64,
        i64,
        i64,
        i64,
        i64,
    ) = c
        .query_row_as(
            &format!(
                "SELECT COUNT(*), SUM(ROW_NO), SUM(QTY * 10000), SUM(PRICE * 100), COUNT(NOTE), \
                 SUM(LENGTH(RECIPE)) FROM {t}"
            ),
            &[],
        )
        .unwrap();
    let sample = c
        .query_as::<String>(
            &format!(
                "SELECT LOT_ID || '|' || SEQ_NO || '|' || ROW_NO || '|' || \
                 TO_CHAR(QTY * 10000) || '|' || TO_CHAR(WEIGHT * 1000) || '|' || STATUS || '|' || \
                 RECIPE || '|' || NVL(NOTE, '<null>') || '|' || \
                 TO_CHAR(MOVE_DATE, 'YYYY-MM-DD') || '|' || \
                 TO_CHAR(TRACK_IN, 'YYYY-MM-DD HH24:MI:SS.FF6') || '|' || GRADE \
                 FROM {t} WHERE MOD(ROW_NO, 99991) = 7 ORDER BY ROW_NO"
            ),
            &[],
        )
        .unwrap()
        .map(|r| r.unwrap())
        .collect();
    Checksum {
        rows,
        sum_row_no,
        sum_qty_x10000,
        sum_price_x100,
        notes,
        sum_recipe_len,
        sample,
    }
}

async fn doris_checksum(doris: &Doris, view: &str) -> Checksum {
    let r = doris
        .query(&format!(
            "SELECT COUNT(*), CAST(SUM(ROW_NO) AS BIGINT), CAST(SUM(QTY * 10000) AS BIGINT), \
             CAST(SUM(PRICE * 100) AS BIGINT), COUNT(NOTE), CAST(SUM(CHAR_LENGTH(RECIPE)) AS BIGINT) \
             FROM {view}"
        ))
        .await
        .unwrap();
    let g = |i: usize| r[0].get::<Option<i64>, _>(i).flatten().unwrap_or(0);
    let sample = doris
        .query(&format!(
            "SELECT CONCAT_WS('|', LOT_ID, CAST(SEQ_NO AS STRING), CAST(ROW_NO AS STRING), \
             CAST(CAST(QTY * 10000 AS BIGINT) AS STRING), CAST(CAST(WEIGHT * 1000 AS BIGINT) AS STRING), \
             STATUS, RECIPE, IFNULL(NOTE, '<null>'), DATE_FORMAT(MOVE_DATE, '%Y-%m-%d'), \
             DATE_FORMAT(TRACK_IN, '%Y-%m-%d %H:%i:%s.%f'), GRADE) \
             FROM {view} WHERE ROW_NO % 99991 = 7 ORDER BY ROW_NO"
        ))
        .await
        .unwrap()
        .into_iter()
        .map(|r| r.get::<String, _>(0).unwrap())
        .collect();
    Checksum {
        rows: g(0),
        sum_row_no: g(1),
        sum_qty_x10000: g(2),
        sum_price_x100: g(3),
        notes: g(4),
        sum_recipe_len: g(5),
        sample,
    }
}

/// Tablets, rowsets, segments and data size of one Doris table.
async fn doris_storage(doris: &Doris, db: &str, table: &str) -> String {
    let tablets = match doris
        .query(&format!("SHOW TABLETS FROM `{db}`.`{table}`"))
        .await
    {
        Ok(rows) => rows
            .iter()
            .filter_map(|r| r.get::<Option<String>, _>(0).flatten())
            .collect::<Vec<_>>(),
        Err(e) => return format!("SHOW TABLETS failed: {e}"),
    };
    let mut out = format!("{} tablets", tablets.len());
    if !tablets.is_empty() {
        match doris
            .query(&format!(
                "SELECT COUNT(*), CAST(SUM(NUM_SEGMENTS) AS BIGINT), \
                 CAST(SUM(DATA_DISK_SIZE) AS BIGINT) FROM information_schema.rowsets \
                 WHERE TABLET_ID IN ({})",
                tablets.join(",")
            ))
            .await
        {
            Ok(r) => {
                let g = |i: usize| r[0].get::<Option<i64>, _>(i).flatten().unwrap_or(0);
                let _ = write!(
                    out,
                    ", {} rowsets, {} segments, {:.0} MiB data",
                    g(0),
                    g(1),
                    g(2) as f64 / 1048576.0
                );
            }
            Err(e) => {
                let _ = write!(out, " (rowsets query failed: {e})");
            }
        }
    }
    out
}

// ---------------------------------------------------------------------------------------------
// The benchmark
// ---------------------------------------------------------------------------------------------

struct RunResult {
    splits: usize,
    planned_splits: usize,
    planning: Duration,
    wall: Duration,
    cpu: f64,
    peak_rss_mib: f64,
    stages: BTreeMap<String, (u64, f64)>,
    storage: String,
    docker: BTreeMap<String, (f64, f64)>,
    vm_min_avail: Option<f64>,
    live_rows: u64,
    verified: std::result::Result<(), String>,
}

struct PhasePass {
    planning: Duration,
    splits: usize,
    rows: u64,
    read: Duration,
    arrow_bytes: u64,
    encode: Duration,
    encoded_bytes: u64,
    max_split_rows: usize,
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn datainit_large_table() {
    let Some(env) = env() else { return };
    let suffix: String = uuid::Uuid::new_v4().simple().to_string()[..6].to_uppercase();
    let t = format!("DI_{suffix}");
    let table = t.to_lowercase();
    let db = format!("dse_it_di_{}", uuid::Uuid::new_v4().simple());
    eprintln!(
        "[datainit] {} rows, splits {:?}, Oracle {}.{t}, Doris {db}",
        env.rows, env.splits, env.owner
    );

    let doris = Doris::new(
        &env.doris_host,
        env.doris_port,
        &env.doris_user,
        &env.doris_password,
        Duration::from_secs(10),
        Duration::from_secs(1800),
    )
    .unwrap();
    let be = env.be_host.clone();
    doris
        .discover(move |h, p| format!("http://{}:{p}", be.as_deref().unwrap_or(h)))
        .await
        .unwrap();

    let body = {
        let (env, t, table, db, doris) = (
            env.clone(),
            t.clone(),
            table.clone(),
            db.clone(),
            doris.clone(),
        );
        tokio::spawn(async move { bench(env, t, table, db, doris).await })
    };
    let result = body.await;

    // Cleanup even on failure (the owner schema itself is dropped by with-oracle-users.sh).
    for d in [format!("{db}_v"), db.clone()] {
        let _ = doris
            .query(&format!("DROP DATABASE IF EXISTS `{d}` FORCE"))
            .await;
    }
    let (e2, t2) = (env.clone(), t.clone());
    let _ = tokio::task::spawn_blocking(move || drop_tables(&e2, &t2)).await;
    eprintln!("[datainit] dropped Doris {db}, {db}_v and Oracle {t}");
    match result {
        Ok(report) => {
            if let Some(dir) = &env.dir {
                std::fs::write(dir.join("report.md"), &report).unwrap();
            }
            println!("{report}");
        }
        Err(e) => std::panic::resume_unwind(e.into_panic()),
    }
}

/// Pin each request to one strategy so an exact-plan error cannot become a sampled result.
async fn compare_planners(env: &Env, source: &OracleEngineSource, t: &str, table: &str) -> String {
    let schema = source
        .client()
        .source_schema(&env.owner, t, None, &SourceSchemaOptions::default())
        .await
        .unwrap();
    source.register(table, schema, None);
    let mut report = format!("# Streaming read of {} rows\n", env.rows);
    for &n in &env.splits {
        for method in [ChunkMethod::IndexFfs, ChunkMethod::SampleBlock] {
            if let Some(reason) = guard_tripped(env) {
                panic!("guard before planning: {reason}");
            }
            let start = Instant::now();
            let meta = source.client().table_metadata(&env.owner, t).await.unwrap();
            let mut request = PlanRequest::new(9, table, n);
            if method == ChunkMethod::IndexFfs {
                request.method = method;
                request.target_chunks = Some(n);
                request.timeout = Some(Duration::from_secs(120));
            }
            let mut splits = source.client().plan_chunks(&meta, &request).await.unwrap();
            let planning = start.elapsed();
            eprintln!(
                "[datainit] {method:?} planned {} splits in {planning:.3?}",
                splits.len()
            );
            let mut counts = Vec::new();
            let start = Instant::now();
            for split in &mut splits {
                split.table = table.to_owned();
                let mut reader = source.open_reader();
                let mut rows = 0u64;
                while let Some(batch) = reader.read(split).await.unwrap() {
                    rows += batch.num_rows() as u64;
                    if let Some(reason) = guard_tripped(env) {
                        panic!("guard during streaming read: {reason}");
                    }
                }
                counts.push(rows);
            }
            let read = start.elapsed();
            assert_eq!(counts.iter().sum::<u64>(), env.rows);
            writeln!(report, "\n{method:?} requested {n}, planned {} in {planning:.3?}, read in {read:.3?} ({:.0} rows/s), rows per split {counts:?}", counts.len(), env.rows as f64 / read.as_secs_f64()).unwrap();
        }
    }
    report
}

async fn bench(env: Env, t: String, table: String, db: String, doris: Doris) -> String {
    let total_start = Instant::now();
    let (e2, t2) = (env.clone(), t.clone());
    let (seed_time, seg_mb, tz) = tokio::task::spawn_blocking(move || {
        let (d, mb) = create_and_seed(&e2, &t2);
        (d, mb, server_tz(&owner_conn(&e2)))
    })
    .await
    .unwrap();
    eprintln!("[datainit] seeded in {seed_time:.0?}, table segment {seg_mb:.0} MiB");
    if let Some(r) = guard_tripped(&env) {
        panic!("memory guard tripped after seeding: {r}");
    }

    let secrets = Arc::new(Secrets(HashMap::from([(
        "src".to_string(),
        env.password.clone(),
    )])));
    let pool_limit = env.splits.iter().copied().max().unwrap_or(4).max(4) + 2;
    let source = OracleEngineSource::connect_with_pool(
        OracleConfig::new("SRC", &env.dsn, &env.user, "src", &tz),
        secrets.clone(),
        pool_limit,
    )
    .unwrap();
    if std::env::var("DSE_IT_DATAINIT_READ_ONLY").as_deref() == Ok("1") {
        return compare_planners(&env, &source, &t, &table).await;
    }

    for d in [db.clone(), format!("{db}_v")] {
        doris
            .query(&format!("CREATE DATABASE `{d}`"))
            .await
            .unwrap();
    }
    let clock = Arc::new(WallClock);
    let settings = PipelineSettings {
        drain_timeout: Duration::from_secs(120),
        ..PipelineSettings::default()
    };
    let local = Arc::new(Local::new(clock.clone()));
    let (sinks, _) = Sinks::doris(
        doris.clone(),
        "bench-worker",
        settings.backup_retention,
        None,
    )
    .unwrap();
    let ctx = PipelineContext::new(
        "bench-worker",
        Stores {
            leases: local.clone(),
            state: local.clone(),
            limiter: local.clone(),
        },
        Arc::new(MemoryNotifier::new()),
        clock,
        secrets.clone(),
        sinks,
        settings.clone(),
    )
    .with_config_store(local.clone());
    ctx.add_source(Arc::new(source.clone())).unwrap();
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
        // BUCKETS AUTO as in production; one replica (the dev cluster has a single BE).
        ddl_options: DdlOptions {
            buckets: None,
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
    let rep = bootstrap_into(&ctx, &source, &[], &doris, &spec)
        .await
        .unwrap();
    assert!(rep.report.is_clean(), "{:?}", rep.report.diffs);

    let stream = CdcHandle::start(&ctx, &table, CdcStreamParams::default(), 1)
        .await
        .unwrap();
    let stream_task = {
        let (h, ctx) = (Arc::clone(&stream), ctx.clone());
        tokio::spawn(async move { h.run(&ctx).await })
    };

    let (e2, t2) = (env.clone(), t.clone());
    let want = tokio::task::spawn_blocking(move || oracle_checksum(&e2, &t2))
        .await
        .unwrap();
    assert_eq!(want.rows as u64, env.rows);

    // Phase pass: Oracle read + Arrow, then the flat encoding the raw writer sends, per split.
    let phase_splits = env.splits[env.splits.len() / 2];
    let phase = {
        let planning_start = Instant::now();
        let splits = source
            .plan_snapshot_splits(9, &table, phase_splits)
            .await
            .unwrap();
        let mut p = PhasePass {
            planning: planning_start.elapsed(),
            splits: splits.len(),
            rows: 0,
            read: Duration::ZERO,
            arrow_bytes: 0,
            encode: Duration::ZERO,
            encoded_bytes: 0,
            max_split_rows: 0,
        };
        for split in &splits {
            if let Some(r) = guard_tripped(&env) {
                panic!("memory guard tripped during the phase pass: {r}");
            }
            let t0 = Instant::now();
            let batches = source.read_split_all(split).await.unwrap();
            p.read += t0.elapsed();
            let rows: usize = batches.iter().map(|b| b.num_rows()).sum();
            p.rows += rows as u64;
            p.max_split_rows = p.max_split_rows.max(rows);
            p.arrow_bytes += batches
                .iter()
                .map(|b| b.get_array_memory_size() as u64)
                .sum::<u64>();
            if let Some(first) = batches.first() {
                let t1 = Instant::now();
                let data = arrow::compute::concat_batches(&first.schema(), &batches).unwrap();
                drop(batches);
                let enc = dse_sink_doris::log_sink::encode_flat(&data).unwrap();
                p.encode += t1.elapsed();
                p.encoded_bytes += enc.len() as u64;
            }
        }
        assert_eq!(p.rows, env.rows, "phase pass read every row once");
        eprintln!(
            "[datainit] phase pass: {} splits, read {:.1?}, encode {:.1?}",
            p.splits, p.read, p.encode
        );
        p
    };

    let sampler = RssSampler::start();
    let mut runs = Vec::new();
    let mut stopped: Option<String> = None;
    for (i, &n) in env.splits.iter().enumerate() {
        if let Some(r) = guard_tripped(&env) {
            stopped = Some(r);
            break;
        }
        // A retained backup in `__shadow` refuses the next DataInit; this database is ours.
        if i > 0 {
            doris
                .query(&format!(
                    "DROP TABLE IF EXISTS `{db}`.`{table}__shadow` FORCE"
                ))
                .await
                .unwrap();
        }
        let planning_start = Instant::now();
        let planned = source
            .plan_snapshot_splits(100 + i as u64, &table, n)
            .await
            .map(|s| s.len())
            .unwrap_or(0);
        let planning = planning_start.elapsed();
        let before = stage_sums();
        let cpu0 = cpu_secs();
        sampler.take_peak_mib();
        let from_ms = now_ms();
        let t0 = Instant::now();
        let job_id = 1_000 + i as u64;
        let params = DataInitParams {
            parallelism: Some(n as u32),
            keep_old_hours: Some(1),
            ..DataInitParams::default()
        };
        let run = run_data_init(&ctx, &table, &params, job_id);
        tokio::pin!(run);
        let outcome = loop {
            tokio::select! {
                o = &mut run => break Some(o),
                _ = tokio::time::sleep(Duration::from_secs(2)) => {
                    if let Some(r) = guard_tripped(&env) {
                        stopped = Some(r);
                        break None;
                    }
                }
            }
        };
        let Some(outcome) = outcome else {
            // Record what the stopped run looked like (the DataInit future is dropped here).
            let (docker, avail) = docker_window(&env, from_ms, now_ms());
            let mut detail = format!(
                "{} after {:.1?} with {n} splits ({planned} planned, about {} rows each); \
                 test process peak RSS {:.0} MiB",
                stopped.take().unwrap_or_default(),
                t0.elapsed(),
                env.rows / planned.max(1) as u64,
                sampler.take_peak_mib()
            );
            for (name, (rss, _)) in &docker {
                let _ = write!(detail, "; {name} max {rss:.0} MiB");
            }
            if let Some(a) = avail {
                let _ = write!(detail, "; VM MemAvailable min {a:.0} MiB");
            }
            eprintln!("[datainit] stopped by the memory guard: {detail}");
            stopped = Some(detail);
            break;
        };
        let outcome = outcome.unwrap_or_else(|e| panic!("DataInit with {n} splits: {e}"));
        let wall = t0.elapsed();
        let cpu = cpu_secs() - cpu0;
        let peak_rss_mib = sampler.take_peak_mib();
        let stages = stage_delta(&before, &stage_sums());
        // Let the host monitor catch the tail of the run.
        tokio::time::sleep(Duration::from_secs(3)).await;
        let (docker, vm_min_avail) = docker_window(&env, from_ms, now_ms());
        let storage = doris_storage(&doris, &db, &table).await;
        let got = doris_checksum(&doris, &format!("`{db}_v`.`{table}`")).await;
        let verified = if got == want {
            Ok(())
        } else {
            Err(format!("raw_v differs: want {want:?}, got {got:?}"))
        };
        eprintln!(
            "[datainit] {n} splits: {wall:.1?}, {:.0} rows/s, live {} rows, verified {:?}; {storage}",
            env.rows as f64 / wall.as_secs_f64(),
            outcome.live_rows,
            verified.as_ref().map(|_| "ok")
        );
        runs.push(RunResult {
            splits: n,
            planned_splits: planned,
            planning,
            wall,
            cpu,
            peak_rss_mib,
            stages,
            storage,
            docker,
            vm_min_avail,
            live_rows: outcome.live_rows,
            verified,
        });
    }
    drop(sampler);
    stream.stop();
    let _ = stream_task.await;
    let _ = stream.shutdown(&ctx).await;

    let report = render(
        &env,
        seed_time,
        seg_mb,
        &phase,
        &runs,
        stopped.as_deref(),
        total_start.elapsed(),
    );
    for r in &runs {
        if let Err(e) = &r.verified {
            panic!(
                "{report}\n\nverification failed with {} splits: {e}",
                r.splits
            );
        }
    }
    if let Some(s) = &stopped {
        eprintln!("[datainit] memory guard stopped the run: {s}");
    }
    report
}

fn render(
    env: &Env,
    seed: Duration,
    seg_mb: f64,
    p: &PhasePass,
    runs: &[RunResult],
    stopped: Option<&str>,
    total: Duration,
) -> String {
    let mib = |b: u64| b as f64 / 1048576.0;
    let rate = |rows: u64, d: Duration| rows as f64 / d.as_secs_f64().max(1e-9);
    let mut md = String::new();
    let _ = writeln!(md, "## DataInit benchmark: {} rows\n", env.rows);
    let _ = writeln!(
        md,
        "- Seed (server-side INSERT APPEND, 1M-row chunks, PK added after): {seed:.1?}, \
         table segment {seg_mb:.0} MiB ({:.0} B/row)",
        seg_mb * 1048576.0 / env.rows as f64
    );
    let _ = writeln!(md, "- Total wall time of the test: {total:.1?}");
    if let Some(s) = stopped {
        let _ = writeln!(md, "- **Stopped by the memory guard:** {s}");
    }
    let _ = writeln!(
        md,
        "\n### Phase pass ({} splits, one at a time)\n",
        p.splits
    );
    let _ = writeln!(
        md,
        "| Phase | Time | Rows/s | MiB | MiB/s |\n|---|---|---|---|---|"
    );
    let _ = writeln!(
        md,
        "| Oracle read + Arrow (`read_split_all`) | {:.1?} | {:.0} | {:.0} (Arrow) | {:.1} |",
        p.read,
        rate(p.rows, p.read),
        mib(p.arrow_bytes),
        mib(p.arrow_bytes) / p.read.as_secs_f64()
    );
    let _ = writeln!(
        md,
        "| Concat + flat encode (`encode_flat`) | {:.1?} | {:.0} | {:.0} (encoded) | {:.1} |",
        p.encode,
        rate(p.rows, p.encode),
        mib(p.encoded_bytes),
        mib(p.encoded_bytes) / p.encode.as_secs_f64()
    );
    let _ = writeln!(
        md,
        "\nPlanning: {:.3?}. Largest split: {} rows.",
        p.planning, p.max_split_rows
    );
    let _ = writeln!(md, "\n### DataInit runs\n");
    for r in runs {
        let _ = writeln!(
            md,
            "Preflight planning ({} requested splits): {:.3?}, {} planned splits. This measurement is separate from DataInit wall time.\n",
            r.splits, r.planning, r.planned_splits
        );
    }
    let _ = writeln!(
        md,
        "Stage seconds are summed over all concurrent snapshot writers, so they can exceed the wall time.\n"
    );
    let _ = writeln!(
        md,
        "| Splits (planned) | Wall | Rows/s | Encoded MiB/s | stream_load s (n) | commit_2pc s | wait_visible s | gate wait s | Wall minus stages s | CPU s (cores) | Peak RSS MiB | Verified |\n|---|---|---|---|---|---|---|---|---|---|---|---|"
    );
    for r in runs {
        let s = |k: &str| r.stages.get(k).copied().unwrap_or_default();
        let (load_n, load) = s("stream_load");
        let known = load + s("commit_2pc").1 + s("wait_visible").1 + s("doris_gate_wait").1;
        let _ = writeln!(
            md,
            "| {} ({}) | {:.1?} | {:.0} | {:.1} | {:.1} ({load_n}) | {:.1} | {:.1} | {:.1} | {:.1} | {:.0} ({:.2}) | {:.0} | {} |",
            r.splits,
            r.planned_splits,
            r.wall,
            rate(env.rows, r.wall),
            mib(p.encoded_bytes) / r.wall.as_secs_f64(),
            load,
            s("commit_2pc").1,
            s("wait_visible").1,
            s("doris_gate_wait").1,
            // Stage seconds are summed over concurrent writers; the remainder only means
            // something when the splits ran one at a time.
            (r.wall.as_secs_f64() - known).max(0.0),
            r.cpu,
            r.cpu / r.wall.as_secs_f64(),
            r.peak_rss_mib,
            match &r.verified {
                Ok(()) => format!("ok ({} live rows)", r.live_rows),
                Err(_) => "**FAILED**".into(),
            }
        );
    }
    let _ = writeln!(md, "\n### Doris storage and container memory per run\n");
    for r in runs {
        let _ = writeln!(md, "- {} splits: {}", r.splits, r.storage);
        let mut line = String::new();
        for (name, (rss, cpu)) in &r.docker {
            let _ = write!(line, "{name} max {rss:.0} MiB / {cpu:.0}% CPU; ");
        }
        if let Some(a) = r.vm_min_avail {
            let _ = write!(line, "VM MemAvailable min {a:.0} MiB");
        }
        if !line.is_empty() {
            let _ = writeln!(md, "  - {line}");
        }
    }
    md
}
