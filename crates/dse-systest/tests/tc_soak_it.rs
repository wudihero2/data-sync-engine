#![cfg(feature = "it")]
//! Tier 2 soak & chaos harness for sequence-free CDC time capture (`DSE_IT_TC_SOAK=1`).
//!
//! Exercises the real `dse-server` + `dse-worker` + `dse` CLI stack in `cdc_capture.mode = "time"`:
//! 1. Oracle workload driver using the no-sequence trigger templates from
//!    `dev/spikes/cdc-time-capture/templates/` (mix of U-only and B+U with PK changes,
//!    concurrent DML sessions, long transactions, rollbacks, bursts, rate cap).
//! 2. Real DSE processes (`dse-server` + `dse-worker`) with ephemeral PG schema and Doris
//!    log/raw/raw_v databases; waits until `dse_cdc_time_lag_seconds == 0` and
//!    `dse_cdc_time_unsettled_buckets == 0` for every table.
//! 3. Chunked, bounded verifier comparing every Oracle business table against Doris
//!    `raw_v` by key set and per-row canonical FNV-1a hash.
//! 4. Opt-in chaos hooks (worker kill/restart N times, Oracle session drop, brief `doris-be`
//!    pause/unpause on `colima-qemu`).
//!
//! Off by default (`DSE_IT_TC_SOAK=1` required). Set `DSE_IT_TC_SOAK_STANDALONE=1` to run
//! the legacy standalone Oracle->Doris mirror smoke check without spawning DSE processes.
//!
//! Run via:
//!   `scripts/systest.sh --tc-soak`
//! or directly inside the Oracle IT container:
//!   `DSE_IT_TC_SOAK=1 dev/it/run-oracle-it.sh dse-systest -- --test tc_soak_it -- --nocapture`

use mysql_async::prelude::Queryable;
use mysql_async::{OptsBuilder, Pool, PoolConstraints, PoolOpts, Row, Value};
use serde_json::{Value as JsonValue, json};
use sqlx::Row as SqlxRow;
use sqlx::postgres::PgPoolOptions;
use std::collections::{BTreeMap, BTreeSet};
use std::fs::File;
use std::net::TcpListener as StdTcpListener;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, OnceLock};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

const DEFAULT_TABLES: usize = 4;
const DEFAULT_DURATION_SECS: u64 = 300;
const DEFAULT_RATE_RPS: u64 = 50;
const DEFAULT_LONG_TX_SECS: u64 = 30;
const DEFAULT_SETTLE_WINDOW_SECS: u64 = 120;
const DEFAULT_SWEEP_INTERVAL_SECS: u64 = 5;
const DEFAULT_BURST_ROWS: usize = 20;
const VERIFY_CHUNK_KEYS: i64 = 2_000;
const MAX_DORIS_PAUSE_SECS: u64 = 10;
const LEASE_TTL_SECS: u64 = 10;

#[derive(Debug, Clone)]
struct SoakEnv {
    oracle_dsn: String,
    oracle_owner: String,
    oracle_owner_pw: String,
    oracle_reader: String,
    oracle_reader_pw: String,
    doris_host: String,
    doris_port: u16,
    doris_user: String,
    doris_pw: String,
    doris_be_host: Option<String>,
    pg_url: Option<String>,
}

#[derive(Debug, Clone)]
struct SoakConfig {
    tables: usize,
    duration: Duration,
    rate_rps: u64,
    long_tx_duration: Duration,
    settle_window_secs: u64,
    sweep_interval_secs: u64,
    burst_rows: usize,
    seed: u64,
    standalone: bool,
    with_scn: bool,
    chaos_kill_worker: u32,
    chaos_drop_oracle: bool,
    chaos_pause_doris_secs: Option<u64>,
    chaos_dir: Option<PathBuf>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum TriggerKind {
    UOnly,
    BPlusU,
}

#[derive(Debug, Clone)]
struct TableSpec {
    logical_name: String,
    biz_table: String,
    cdc_table: String,
    kind: TriggerKind,
}

#[derive(Debug, Default, Clone)]
struct WorkloadStats {
    commits: u64,
    rollbacks: u64,
    long_tx_commits: u64,
    pk_changes: u64,
    bursts: u64,
    rows_inserted: u64,
    rows_updated: u64,
    rows_deleted: u64,
}

#[derive(Debug, Default, PartialEq, Eq)]
struct TableDiff {
    table: String,
    oracle_rows: usize,
    doris_rows: usize,
    chunks_scanned: usize,
    missing_in_doris: Vec<i64>,
    extra_in_doris: Vec<i64>,
    hash_mismatches: Vec<(i64, u64, u64)>,
}

impl TableDiff {
    fn is_clean(&self) -> bool {
        self.missing_in_doris.is_empty()
            && self.extra_in_doris.is_empty()
            && self.hash_mismatches.is_empty()
    }
}

#[derive(Debug, Default, Clone)]
struct OracleMetricsAccum {
    splits_total: u64,
    empty_splits_total: u64,
    rows_total: u64,
    max_checks_total: u64,
    max_unchanged_total: u64,
}

impl OracleMetricsAccum {
    fn add(&mut self, other: &OracleMetricsAccum) {
        self.splits_total += other.splits_total;
        self.empty_splits_total += other.empty_splits_total;
        self.rows_total += other.rows_total;
        self.max_checks_total += other.max_checks_total;
        self.max_unchanged_total += other.max_unchanged_total;
    }

    fn total_statements(&self) -> u64 {
        self.splits_total + self.max_checks_total
    }
}

#[derive(Debug, Default, Clone)]
struct BackfillSummary {
    events: u64,
    rows_fetched: u64,
}

fn env_var_pair(primary: &str, fallback: &str) -> Option<String> {
    std::env::var(primary)
        .ok()
        .filter(|v| !v.is_empty())
        .or_else(|| std::env::var(fallback).ok().filter(|v| !v.is_empty()))
}

fn load_env() -> Option<SoakEnv> {
    if std::env::var("DSE_IT_TC_SOAK").ok().as_deref() != Some("1") {
        return None;
    }
    let req = |k: &str| {
        std::env::var(k)
            .ok()
            .filter(|v| !v.is_empty())
            .unwrap_or_else(|| panic!("DSE_IT_TC_SOAK=1 requires env var {k}"))
    };
    Some(SoakEnv {
        oracle_dsn: req("DSE_ORACLE_DSN"),
        oracle_owner: req("DSE_ORACLE_OWNER"),
        oracle_owner_pw: req("DSE_ORACLE_OWNER_PASSWORD"),
        oracle_reader: req("DSE_ORACLE_USER"),
        oracle_reader_pw: req("DSE_ORACLE_PASSWORD"),
        doris_host: req("DSE_DORIS_MYSQL_HOST"),
        doris_port: req("DSE_DORIS_MYSQL_PORT")
            .parse()
            .expect("valid DSE_DORIS_MYSQL_PORT"),
        doris_user: req("DSE_DORIS_USER"),
        doris_pw: std::env::var("DSE_DORIS_PASSWORD").unwrap_or_default(),
        doris_be_host: std::env::var("DSE_DORIS_BE_HOST")
            .ok()
            .filter(|v| !v.is_empty()),
        pg_url: std::env::var("DSE_PG_URL").ok().filter(|v| !v.is_empty()),
    })
}

fn load_config() -> SoakConfig {
    let standalone =
        env_var_pair("DSE_IT_TC_SOAK_STANDALONE", "DSE_TC_SOAK_STANDALONE").as_deref() == Some("1");
    let env_u64 = |primary: &str, fallback: &str, default: u64| {
        env_var_pair(primary, fallback)
            .and_then(|v| v.parse::<u64>().ok())
            .unwrap_or(default)
    };
    let (def_tables, def_dur, def_rps, def_long_tx) = if standalone {
        (2, 6, 25, 2)
    } else {
        (
            DEFAULT_TABLES as u64,
            DEFAULT_DURATION_SECS,
            DEFAULT_RATE_RPS,
            DEFAULT_LONG_TX_SECS,
        )
    };
    SoakConfig {
        tables: env_u64("DSE_IT_TC_SOAK_TABLES", "DSE_TC_SOAK_TABLES", def_tables).max(2) as usize,
        duration: Duration::from_secs(
            env_u64(
                "DSE_IT_TC_SOAK_DURATION_SECS",
                "DSE_TC_SOAK_DURATION_SECS",
                def_dur,
            )
            .max(2),
        ),
        rate_rps: env_u64("DSE_IT_TC_SOAK_RATE_RPS", "DSE_TC_SOAK_RATE_RPS", def_rps).max(1),
        long_tx_duration: Duration::from_secs(
            env_u64(
                "DSE_IT_TC_SOAK_LONG_TX_SECS",
                "DSE_TC_SOAK_LONG_TX_SECS",
                def_long_tx,
            )
            .max(1),
        ),
        settle_window_secs: env_u64(
            "DSE_IT_TC_SOAK_SETTLE_WINDOW_SECS",
            "DSE_TC_SOAK_SETTLE_WINDOW_SECS",
            DEFAULT_SETTLE_WINDOW_SECS,
        )
        .max(30),
        sweep_interval_secs: env_u64(
            "DSE_IT_TC_SOAK_SWEEP_INTERVAL_SECS",
            "DSE_TC_SOAK_SWEEP_INTERVAL_SECS",
            DEFAULT_SWEEP_INTERVAL_SECS,
        )
        .max(2),
        burst_rows: env_u64(
            "DSE_IT_TC_SOAK_BURST_ROWS",
            "DSE_TC_SOAK_BURST_ROWS",
            DEFAULT_BURST_ROWS as u64,
        )
        .max(1) as usize,
        seed: env_u64("DSE_IT_TC_SOAK_SEED", "DSE_TC_SOAK_SEED", 42),
        standalone,
        with_scn: env_var_pair("DSE_IT_TC_SOAK_WITH_SCN", "DSE_TC_SOAK_WITH_SCN").as_deref()
            == Some("1"),
        chaos_kill_worker: env_u64(
            "DSE_IT_TC_SOAK_CHAOS_KILL_WORKER",
            "DSE_TC_SOAK_CHAOS_KILL_WORKER",
            0,
        ) as u32,
        chaos_drop_oracle: env_var_pair(
            "DSE_IT_TC_SOAK_CHAOS_DROP_ORACLE",
            "DSE_TC_SOAK_CHAOS_DROP_ORACLE",
        )
        .as_deref()
            == Some("1"),
        chaos_pause_doris_secs: env_var_pair(
            "DSE_IT_TC_SOAK_CHAOS_PAUSE_DORIS_SECS",
            "DSE_TC_SOAK_CHAOS_PAUSE_DORIS_SECS",
        )
        .and_then(|v| v.parse::<u64>().ok())
        .filter(|&s| s > 0)
        .map(|s| s.min(MAX_DORIS_PAUSE_SECS)),
        chaos_dir: std::env::var("DSE_IT_TC_SOAK_CHAOS_DIR")
            .ok()
            .filter(|v| !v.is_empty())
            .map(PathBuf::from),
    }
}

fn rand_tag() -> String {
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    format!(
        "{:06X}",
        (nanos ^ (std::process::id() as u128)) as u32 & 0xFF_FFFF
    )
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
                    "--offline",
                    "-j1",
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

struct Proc {
    label: String,
    child: Option<Child>,
}

impl Proc {
    fn kill_and_reap(&mut self) {
        if let Some(mut c) = self.child.take() {
            let _ = c.kill();
            let _ = c.wait();
        }
    }
}

impl Drop for Proc {
    fn drop(&mut self) {
        self.kill_and_reap();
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

fn common_dse_env(
    cmd: &mut Command,
    env: &SoakEnv,
    pg_url: &str,
    log_db: &str,
    raw_db: &str,
    v_db: &str,
) {
    cmd.env("DSE_PG_URL", pg_url)
        .env("DSE_DORIS_MYSQL_HOST", &env.doris_host)
        .env("DSE_DORIS_MYSQL_PORT", env.doris_port.to_string())
        .env("DSE_DORIS_USER", &env.doris_user)
        .env("DSE_DORIS_PASSWORD", &env.doris_pw)
        .env("DSE_DORIS_LOG_DB", log_db)
        .env("DSE_DORIS_RAW_DB", raw_db)
        .env("DSE_DORIS_RAW_V_DB", v_db)
        .env("DSE_DORIS_REPLICATION_NUM", "1")
        .env("DSE_DORIS_BUCKETS", "1")
        .env("DSE_ORACLE_PASSWORD", &env.oracle_reader_pw);
    if let Some(be) = &env.doris_be_host {
        cmd.env("DSE_DORIS_BE_HOST", be);
    }
}

#[allow(clippy::too_many_arguments)]
fn spawn_worker(
    worker_bin: &Path,
    env: &SoakEnv,
    pg_url: &str,
    schema: &str,
    log_db: &str,
    raw_db: &str,
    v_db: &str,
    log_dir: &Path,
    worker_id: &str,
    port: u16,
) -> Proc {
    let mut cmd = Command::new(worker_bin);
    common_dse_env(&mut cmd, env, pg_url, log_db, raw_db, v_db);
    let (out, err) = log_file(log_dir, worker_id);
    cmd.env("DSE_WORKER_ID", worker_id)
        .env("DSE_WORKER_HOST", "127.0.0.1")
        .env("DSE_WORKER_HEALTH_BIND", format!("127.0.0.1:{port}"))
        .env("DSE_COORD_MODE", "pg")
        .env("DSE_STATE_STORE_MODE", "pg")
        .env("DSE_PG_URL_SECRET_REF", "env:DSE_PG_URL")
        .env("DSE_PG_SCHEMA", schema)
        .env("DSE_PG_MAX_CONNECTIONS", "12")
        .env("DSE_WORKER_HEARTBEAT_INTERVAL_SECS", "2")
        .env("DSE_WORKER_HEARTBEAT_TTL_SECS", "8")
        .env("DSE_WORKER_LEASE_TTL_SECS", LEASE_TTL_SECS.to_string())
        .env("DSE_WORKER_LEASE_RENEW_INTERVAL_SECS", "2")
        .env("DSE_WORKER_POLL_INTERVAL_MS", "250")
        .env("DSE_WORKER_SHUTDOWN_DEADLINE_SECS", "15")
        .env("DSE_WORKER_READER_CONCURRENCY", "16")
        .env(
            "RUST_LOG",
            "info,dse_worker=info,dse_pipeline=info,dse_engine=info",
        )
        .stdout(out)
        .stderr(err);
    Proc {
        label: worker_id.to_string(),
        child: Some(cmd.spawn().expect("spawn dse-worker")),
    }
}

async fn wait_http(http: &reqwest::Client, url: &str, timeout: Duration) {
    let deadline = Instant::now() + timeout;
    let mut last_err = String::new();
    while Instant::now() < deadline {
        match http.get(url).send().await {
            Ok(resp) if resp.status().is_success() => return,
            Ok(resp) => last_err = format!("HTTP {}", resp.status()),
            Err(e) => last_err = e.to_string(),
        }
        tokio::time::sleep(Duration::from_millis(250)).await;
    }
    panic!("timed out waiting for {url}: {last_err}");
}

async fn run_cli(
    cli_bin: &Path,
    server_url: &str,
    token: &str,
    args: &[&str],
    extra_env: &[(&str, &str)],
) -> JsonValue {
    let mut cmd = tokio::process::Command::new(cli_bin);
    cmd.args(["--server", server_url, "--json"])
        .args(args)
        .env("DSE_TOKEN", token);
    for (k, v) in extra_env {
        cmd.env(k, v);
    }
    let out = cmd.output().await.expect("spawn dse");
    assert!(
        out.status.success(),
        "dse {args:?} failed ({}):\nstdout: {}\nstderr: {}",
        out.status,
        String::from_utf8_lossy(&out.stdout),
        String::from_utf8_lossy(&out.stderr)
    );
    serde_json::from_slice(&out.stdout).unwrap_or_else(|e| {
        panic!(
            "dse {args:?} json parse failed ({e}): {}",
            String::from_utf8_lossy(&out.stdout)
        )
    })
}

#[derive(Debug, Default)]
struct WorkerMetrics {
    ora: OracleMetricsAccum,
    lag: BTreeMap<String, f64>,
    unsettled: BTreeMap<String, u64>,
    paused: BTreeMap<String, u64>,
}

/// Parse Prometheus text exposition from `dse-worker /metrics`.
fn parse_worker_metrics(body: &str) -> WorkerMetrics {
    let mut ora = OracleMetricsAccum::default();
    let mut lag = BTreeMap::new();
    let mut unsettled = BTreeMap::new();
    let mut paused = BTreeMap::new();

    for line in body.lines() {
        let line = line.trim();
        if line.is_empty() || line.starts_with('#') {
            continue;
        }
        if let Some(rest) = line.strip_prefix("dse_oracle_splits_total ") {
            ora.splits_total = rest.trim().parse().unwrap_or(0);
        } else if let Some(rest) = line.strip_prefix("dse_oracle_empty_splits_total ") {
            ora.empty_splits_total = rest.trim().parse().unwrap_or(0);
        } else if let Some(rest) = line.strip_prefix("dse_oracle_rows_total ") {
            ora.rows_total = rest.trim().parse().unwrap_or(0);
        } else if let Some(rest) = line.strip_prefix("dse_oracle_max_checks_total ") {
            ora.max_checks_total = rest.trim().parse().unwrap_or(0);
        } else if let Some(rest) = line.strip_prefix("dse_oracle_max_unchanged_total ") {
            ora.max_unchanged_total = rest.trim().parse().unwrap_or(0);
        } else if let Some((table, val)) = parse_labeled_metric(line, "dse_cdc_time_lag_seconds")
            && let Ok(v) = val.parse::<f64>()
        {
            lag.insert(table, v);
        } else if let Some((table, val)) =
            parse_labeled_metric(line, "dse_cdc_time_unsettled_buckets")
            && let Ok(v) = val.parse::<f64>()
        {
            unsettled.insert(table, v as u64);
        } else if let Some((table, val)) = parse_labeled_metric(line, "dse_cdc_time_paused")
            && let Ok(v) = val.parse::<f64>()
        {
            paused.insert(table, v as u64);
        }
    }
    WorkerMetrics {
        ora,
        lag,
        unsettled,
        paused,
    }
}

fn parse_labeled_metric(line: &str, metric_name: &str) -> Option<(String, String)> {
    let rest = line.strip_prefix(metric_name)?;
    let rest = rest.strip_prefix('{')?;
    let (labels, val_part) = rest.split_once('}')?;
    let table_marker = "table=\"";
    let start = labels.find(table_marker)? + table_marker.len();
    let end = labels[start..].find('"')? + start;
    let table = labels[start..end].to_string();
    Some((table, val_part.trim().to_string()))
}

async fn scrape_worker_metrics(http: &reqwest::Client, port: u16) -> Option<WorkerMetrics> {
    let resp = http
        .get(format!("http://127.0.0.1:{port}/metrics"))
        .timeout(Duration::from_secs(5))
        .send()
        .await
        .ok()?;
    if !resp.status().is_success() {
        return None;
    }
    let text = resp.text().await.ok()?;
    Some(parse_worker_metrics(&text))
}

/// Scan all `worker-*.log` files in `log_dir` for time-capture sweep backfill lines.
fn scan_backfill_logs(log_dir: &Path) -> BackfillSummary {
    let mut sum = BackfillSummary::default();
    let Ok(entries) = std::fs::read_dir(log_dir) else {
        return sum;
    };
    for entry in entries.flatten() {
        let path = entry.path();
        let Some(name) = path.file_name().and_then(|n| n.to_str()) else {
            continue;
        };
        if !name.starts_with("soak-w") || !name.ends_with(".log") {
            continue;
        }
        let Ok(content) = std::fs::read_to_string(&path) else {
            continue;
        };
        for line in content.lines() {
            if line.contains("time-capture backfill wrote late-committed rows") {
                sum.events += 1;
                // Strip ANSI color escapes before extracting `fetched=<N>` or `"fetched":<N>`.
                let mut clean = String::with_capacity(line.len());
                let mut chars = line.chars().peekable();
                while let Some(c) = chars.next() {
                    if c == '\x1b' && chars.peek() == Some(&'[') {
                        chars.next();
                        for esc in chars.by_ref() {
                            if esc.is_ascii_alphabetic() {
                                break;
                            }
                        }
                    } else {
                        clean.push(c);
                    }
                }
                if let Some(pos) = clean.find("fetched") {
                    let tail = &clean[pos + "fetched".len()..];
                    let digits: String = tail
                        .chars()
                        .skip_while(|c| !c.is_ascii_digit())
                        .take_while(|c| c.is_ascii_digit())
                        .collect();
                    if let Ok(n) = digits.parse::<u64>() {
                        sum.rows_fetched += n;
                    }
                }
            }
        }
    }
    sum
}

/// Deterministic xorshift64 PRNG so any soak seed is reproducible.
struct Rng(u64);
impl Rng {
    fn new(seed: u64) -> Self {
        Self(if seed == 0 {
            0x9E37_79B9_7F4A_7C15
        } else {
            seed
        })
    }
    fn next_u64(&mut self) -> u64 {
        let mut x = self.0;
        x ^= x << 13;
        x ^= x >> 7;
        x ^= x << 17;
        self.0 = x;
        x
    }
    fn range(&mut self, upper: u64) -> u64 {
        if upper <= 1 {
            0
        } else {
            self.next_u64() % upper
        }
    }
}

fn fnv1a_row_hash(order_id: i64, lot_id: &str, status: &str, qty_cents: i64) -> u64 {
    let mut h: u64 = 0xcbf2_9ce4_8422_2325;
    let mut mix = |bytes: &[u8]| {
        for &b in bytes {
            h ^= u64::from(b);
            h = h.wrapping_mul(0x0100_0000_01b3);
        }
        h ^= 0xFF;
        h = h.wrapping_mul(0x0100_0000_01b3);
    };
    mix(&order_id.to_le_bytes());
    mix(lot_id.as_bytes());
    mix(status.as_bytes());
    mix(&qty_cents.to_le_bytes());
    h
}

fn doris_pool(env: &SoakEnv) -> Pool {
    let pool_opts = PoolOpts::default()
        .with_constraints(PoolConstraints::new(0, 4).expect("valid pool bounds"));
    let mut opts = OptsBuilder::default()
        .pool_opts(pool_opts)
        .ip_or_hostname(env.doris_host.clone())
        .tcp_port(env.doris_port)
        .user(Some(env.doris_user.clone()))
        .prefer_socket(false);
    if !env.doris_pw.is_empty() {
        opts = opts.pass(Some(env.doris_pw.clone()));
    }
    Pool::new(opts)
}

fn oracle_connect(env: &SoakEnv) -> oracle::Connection {
    oracle::Connection::connect(&env.oracle_owner, &env.oracle_owner_pw, &env.oracle_dsn)
        .expect("connect to Oracle as DSE_IT owner")
}

/// IANA zone matching the Oracle server clock (`SYSTIMESTAMP` feeds `CDC_CREATED_AT`).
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

/// Create N business + sequence-free CDC queue tables using the templates from
/// `dev/spikes/cdc-time-capture/templates/` (alternating U-only and B+U).
fn create_oracle_tables(
    env: &SoakEnv,
    tag: &str,
    count: usize,
    with_scn: bool,
) -> (Vec<TableSpec>, String) {
    let conn = oracle_connect(env);
    let tz = server_tz(&conn);
    let mut specs = Vec::with_capacity(count);

    for i in 0..count {
        let kind = if i % 2 == 0 {
            TriggerKind::UOnly
        } else {
            TriggerKind::BPlusU
        };
        let biz = format!("DSE_IT_TCS_{tag}_T{i:02}");
        let cdc = format!("DSE_IT_TCS_{tag}_T{i:02}_Q");
        let trg = format!("TRG_TCS_{tag}_T{i:02}");
        let idx = format!("IDX_TCS_{tag}_T{i:02}");
        let logical_name = format!("soak_t{i:02}");

        conn.execute(
            &format!(
                "CREATE TABLE {biz} (\
                    ORDER_ID   NUMBER(19)   PRIMARY KEY, \
                    LOT_ID     VARCHAR2(64) NOT NULL, \
                    STATUS     VARCHAR2(32) NOT NULL, \
                    QTY_CENTS  NUMBER(19)   NOT NULL, \
                    UPDATED_AT TIMESTAMP(6) NOT NULL\
                 )"
            ),
            &[],
        )
        .unwrap();

        // Sequence-free partitioned queue table (01_queue_table.sql / 04_trigger_bu_scn.sql)
        let scn_col_ddl = if with_scn {
            "CDC_SCN        NUMBER(19)   NOT NULL, "
        } else {
            ""
        };
        conn.execute(
            &format!(
                "CREATE TABLE {cdc} (\
                    CDC_CREATED_AT TIMESTAMP(6) NOT NULL, \
                    OP_TYPE        CHAR(1)      NOT NULL, \
                    {scn_col_ddl}\
                    ORDER_ID       NUMBER(19)   NOT NULL, \
                    LOT_ID         VARCHAR2(64), \
                    STATUS         VARCHAR2(32), \
                    QTY_CENTS      NUMBER(19), \
                    UPDATED_AT     TIMESTAMP(6), \
                    CONSTRAINT CK_{cdc}_OP CHECK (OP_TYPE IN ('I', 'B', 'U', 'D'))\
                 ) PARTITION BY RANGE (CDC_CREATED_AT) \
                   INTERVAL (NUMTODSINTERVAL(1, 'DAY')) (\
                     PARTITION P_INIT VALUES LESS THAN (TIMESTAMP '2026-01-01 00:00:00')\
                 )"
            ),
            &[],
        )
        .unwrap();

        conn.execute(
            &format!("CREATE INDEX {idx} ON {cdc} (CDC_CREATED_AT) LOCAL"),
            &[],
        )
        .unwrap();

        let (scn_decl, scn_col, scn_val) = if with_scn {
            (
                "v_scn NUMBER(19) := DBMS_FLASHBACK.GET_SYSTEM_CHANGE_NUMBER; ",
                "CDC_SCN, ",
                "v_scn, ",
            )
        } else {
            ("", "", "")
        };
        let update_branch = match kind {
            TriggerKind::UOnly => format!(
                "INSERT INTO {cdc} (CDC_CREATED_AT, OP_TYPE, {scn_col}ORDER_ID, LOT_ID, STATUS, QTY_CENTS, UPDATED_AT) \
                 VALUES (v_ts, 'U', {scn_val}:NEW.ORDER_ID, :NEW.LOT_ID, :NEW.STATUS, :NEW.QTY_CENTS, :NEW.UPDATED_AT);"
            ),
            TriggerKind::BPlusU => format!(
                "IF :OLD.ORDER_ID <> :NEW.ORDER_ID THEN \
                   INSERT INTO {cdc} (CDC_CREATED_AT, OP_TYPE, {scn_col}ORDER_ID, LOT_ID, STATUS, QTY_CENTS, UPDATED_AT) \
                   VALUES (v_ts, 'B', {scn_val}:OLD.ORDER_ID, :OLD.LOT_ID, :OLD.STATUS, :OLD.QTY_CENTS, :OLD.UPDATED_AT); \
                 END IF; \
                 INSERT INTO {cdc} (CDC_CREATED_AT, OP_TYPE, {scn_col}ORDER_ID, LOT_ID, STATUS, QTY_CENTS, UPDATED_AT) \
                 VALUES (v_ts, 'U', {scn_val}:NEW.ORDER_ID, :NEW.LOT_ID, :NEW.STATUS, :NEW.QTY_CENTS, :NEW.UPDATED_AT);"
            ),
        };

        conn.execute(
            &format!(
                "CREATE OR REPLACE TRIGGER {trg} \
                 AFTER INSERT OR UPDATE OR DELETE ON {biz} \
                 FOR EACH ROW \
                 DECLARE \
                   v_ts TIMESTAMP(6) := SYSTIMESTAMP; \
                   {scn_decl}\
                 BEGIN \
                   IF INSERTING THEN \
                     INSERT INTO {cdc} (CDC_CREATED_AT, OP_TYPE, {scn_col}ORDER_ID, LOT_ID, STATUS, QTY_CENTS, UPDATED_AT) \
                     VALUES (v_ts, 'I', {scn_val}:NEW.ORDER_ID, :NEW.LOT_ID, :NEW.STATUS, :NEW.QTY_CENTS, :NEW.UPDATED_AT); \
                   ELSIF UPDATING THEN \
                     {update_branch} \
                   ELSIF DELETING THEN \
                     INSERT INTO {cdc} (CDC_CREATED_AT, OP_TYPE, {scn_col}ORDER_ID, LOT_ID, STATUS, QTY_CENTS, UPDATED_AT) \
                     VALUES (v_ts, 'D', {scn_val}:OLD.ORDER_ID, :OLD.LOT_ID, :OLD.STATUS, :OLD.QTY_CENTS, :OLD.UPDATED_AT); \
                   END IF; \
                 END;"
            ),
            &[],
        )
        .unwrap();

        for t in [&biz, &cdc] {
            conn.execute(
                &format!("GRANT SELECT ON {t} TO {}", env.oracle_reader),
                &[],
            )
            .unwrap();
        }

        specs.push(TableSpec {
            logical_name,
            biz_table: biz,
            cdc_table: cdc,
            kind,
        });
    }

    (specs, tz)
}

struct OracleCleanupGuard {
    env: SoakEnv,
    tables: Vec<String>,
}

impl Drop for OracleCleanupGuard {
    fn drop(&mut self) {
        if let Ok(conn) = oracle::Connection::connect(
            &self.env.oracle_owner,
            &self.env.oracle_owner_pw,
            &self.env.oracle_dsn,
        ) {
            for t in &self.tables {
                let _ = conn.execute(
                    &format!("DROP TABLE \"{t}\" CASCADE CONSTRAINTS PURGE"),
                    &[],
                );
            }
        }
    }
}

/// Chaos hooks invoked mid-run when opt-in flags are enabled.
struct ChaosHooks;

impl ChaosHooks {
    /// Simulate an Oracle connection drop: attempts to kill one active reader session if
    /// privileged, and drops + reconnects a dedicated Oracle session to verify pool recovery.
    fn simulate_oracle_connection_drop(env: &SoakEnv) {
        let conn = oracle_connect(env);
        let killed_reader = match conn.query_row_as::<(i64, i64)>(
            "SELECT sid, serial# FROM v$session WHERE username = UPPER(:1) AND status IN ('ACTIVE', 'INACTIVE') AND ROWNUM = 1",
            &[&env.oracle_reader],
        ) {
            Ok((sid, serial)) => {
                let sql = format!("ALTER SYSTEM KILL SESSION '{sid},{serial}' IMMEDIATE");
                match conn.execute(&sql, &[]) {
                    Ok(_) => {
                        eprintln!("[tc-soak] chaos: killed Oracle reader session {sid},{serial}");
                        true
                    }
                    Err(e) => {
                        eprintln!(
                            "[tc-soak] chaos: ALTER SYSTEM KILL SESSION not permitted ({e}); falling back to client session drop"
                        );
                        false
                    }
                }
            }
            Err(_) => false,
        };
        let _ = conn.close();
        let reconnected = oracle_connect(env);
        let one: i64 = reconnected
            .query_row_as("SELECT 1 FROM DUAL", &[])
            .expect("reconnected Oracle session healthy");
        assert_eq!(one, 1);
        if !killed_reader {
            eprintln!("[tc-soak] chaos: dropped and reconnected Oracle session cleanly");
        }
    }

    /// Pause `doris-be` for `pause_secs` seconds. When running inside the Linux IT container
    /// (where `docker` CLI is unavailable), delegates to the host-side watcher via `chaos_dir`.
    async fn pause_doris_be(pause_secs: u64, chaos_dir: Option<&Path>) {
        let secs = pause_secs.min(MAX_DORIS_PAUSE_SECS);
        if let Some(dir) = chaos_dir {
            let req_path = dir.join("pause_doris_be");
            let done_path = dir.join("pause_doris_be.done");
            let _ = std::fs::remove_file(&done_path);
            std::fs::write(&req_path, format!("{secs}\n")).expect("write pause_doris_be request");
            let deadline = Instant::now() + Duration::from_secs(secs + 30);
            while Instant::now() < deadline {
                if done_path.exists() {
                    eprintln!("[tc-soak] chaos: host watcher completed {secs}s doris-be pause");
                    return;
                }
                tokio::time::sleep(Duration::from_millis(200)).await;
            }
            panic!("host watcher did not complete doris-be pause within deadline");
        }

        struct UnpauseGuard;
        impl Drop for UnpauseGuard {
            fn drop(&mut self) {
                let _ = Command::new("docker")
                    .args(["--context", "colima-qemu", "unpause", "doris-be"])
                    .status();
            }
        }
        let status = Command::new("docker")
            .args(["--context", "colima-qemu", "pause", "doris-be"])
            .status()
            .expect("invoke docker pause doris-be");
        assert!(status.success(), "docker pause doris-be failed: {status}");
        let _guard = UnpauseGuard;
        tokio::time::sleep(Duration::from_secs(secs)).await;
    }
}

/// Spawn the concurrent Oracle workload threads (steady DML + rollbacks + bursts + long tx).
fn spawn_oracle_workload(
    env: &SoakEnv,
    cfg: &SoakConfig,
    specs: &[TableSpec],
    stop: Arc<AtomicBool>,
) -> Vec<tokio::task::JoinHandle<WorkloadStats>> {
    let next_id = Arc::new(AtomicU64::new(1));
    let mut handles = Vec::new();
    let per_worker_rps = (cfg.rate_rps / 2).max(1);

    for worker_idx in 0..2u64 {
        let env = env.clone();
        let specs = specs.to_vec();
        let stop = Arc::clone(&stop);
        let next_id = Arc::clone(&next_id);
        let burst_rows = cfg.burst_rows;
        let seed = cfg.seed ^ (worker_idx.wrapping_add(1) * 0x9E37_79B9);

        handles.push(tokio::task::spawn_blocking(move || {
            let conn = oracle_connect(&env);
            let mut rng = Rng::new(seed);
            let mut live_ids: Vec<Vec<i64>> = vec![Vec::new(); specs.len()];
            let mut stats = WorkloadStats::default();
            let interval = Duration::from_secs_f64(1.0 / per_worker_rps as f64);
            let mut ops_since_burst = 0usize;

            while !stop.load(Ordering::Relaxed) {
                let tick = Instant::now();
                let do_burst = ops_since_burst >= 40;
                let batch_ops = if do_burst {
                    ops_since_burst = 0;
                    stats.bursts += 1;
                    burst_rows
                } else {
                    1
                };

                for _ in 0..batch_ops {
                    if stop.load(Ordering::Relaxed) {
                        break;
                    }
                    let t_idx = rng.range(specs.len() as u64) as usize;
                    let spec = &specs[t_idx];
                    let rollback = rng.range(10) == 0;
                    let action = rng.range(10);

                    if live_ids[t_idx].is_empty() || action < 5 {
                        let id = next_id.fetch_add(1, Ordering::Relaxed) as i64;
                        let lot = format!("LOT-{id:06}");
                        let status = "OPEN";
                        let qty = 1000 + (id % 500);
                        conn.execute(
                            &format!(
                                "INSERT INTO {} (ORDER_ID, LOT_ID, STATUS, QTY_CENTS, UPDATED_AT) \
                                 VALUES (:1, :2, :3, :4, SYSTIMESTAMP)",
                                spec.biz_table
                            ),
                            &[&id, &lot, &status, &qty],
                        )
                        .unwrap();
                        if rollback {
                            conn.rollback().unwrap();
                            stats.rollbacks += 1;
                        } else {
                            conn.commit().unwrap();
                            live_ids[t_idx].push(id);
                            stats.commits += 1;
                            stats.rows_inserted += 1;
                        }
                    } else if action < 8 {
                        let pos = rng.range(live_ids[t_idx].len() as u64) as usize;
                        let old_id = live_ids[t_idx][pos];
                        let do_pk_change = spec.kind == TriggerKind::BPlusU && rng.range(10) < 4;
                        let new_status = if rng.range(2) == 0 { "RUN" } else { "HOLD" };
                        let new_qty = 2000 + (rng.next_u64() % 900) as i64;

                        if do_pk_change {
                            let new_id = next_id.fetch_add(1, Ordering::Relaxed) as i64;
                            conn.execute(
                                &format!(
                                    "UPDATE {} SET ORDER_ID = :1, STATUS = :2, QTY_CENTS = :3, UPDATED_AT = SYSTIMESTAMP \
                                     WHERE ORDER_ID = :4",
                                    spec.biz_table
                                ),
                                &[&new_id, &new_status, &new_qty, &old_id],
                            )
                            .unwrap();
                            if rollback {
                                conn.rollback().unwrap();
                                stats.rollbacks += 1;
                            } else {
                                conn.commit().unwrap();
                                live_ids[t_idx][pos] = new_id;
                                stats.commits += 1;
                                stats.rows_updated += 1;
                                stats.pk_changes += 1;
                            }
                        } else {
                            conn.execute(
                                &format!(
                                    "UPDATE {} SET STATUS = :1, QTY_CENTS = :2, UPDATED_AT = SYSTIMESTAMP \
                                     WHERE ORDER_ID = :3",
                                    spec.biz_table
                                ),
                                &[&new_status, &new_qty, &old_id],
                            )
                            .unwrap();
                            if rollback {
                                conn.rollback().unwrap();
                                stats.rollbacks += 1;
                            } else {
                                conn.commit().unwrap();
                                stats.commits += 1;
                                stats.rows_updated += 1;
                            }
                        }
                    } else {
                        let pos = rng.range(live_ids[t_idx].len() as u64) as usize;
                        let id = live_ids[t_idx][pos];
                        conn.execute(
                            &format!("DELETE FROM {} WHERE ORDER_ID = :1", spec.biz_table),
                            &[&id],
                        )
                        .unwrap();
                        if rollback {
                            conn.rollback().unwrap();
                            stats.rollbacks += 1;
                        } else {
                            conn.commit().unwrap();
                            live_ids[t_idx].swap_remove(pos);
                            stats.commits += 1;
                            stats.rows_deleted += 1;
                        }
                    }
                    ops_since_burst += 1;
                }

                if let Some(rem) = interval.checked_sub(tick.elapsed()) {
                    std::thread::sleep(rem);
                }
            }
            stats
        }));
    }

    // Worker 3: long-transaction session (holds uncommitted row for `long_tx_duration`, then commits)
    {
        let env = env.clone();
        let spec = specs[0].clone();
        let stop = Arc::clone(&stop);
        let next_id = Arc::clone(&next_id);
        let hold = cfg.long_tx_duration;
        handles.push(tokio::task::spawn_blocking(move || {
            let conn = oracle_connect(&env);
            let mut stats = WorkloadStats::default();
            let mut round = 0u64;
            while !stop.load(Ordering::Relaxed) {
                let tx_start = Instant::now();
                let id = next_id.fetch_add(1, Ordering::Relaxed) as i64;
                let lot = format!("LONG-{id:06}");
                let status = "LONG_TX";
                let qty = 7777i64;
                conn.execute(
                    &format!(
                        "INSERT INTO {} (ORDER_ID, LOT_ID, STATUS, QTY_CENTS, UPDATED_AT) \
                         VALUES (:1, :2, :3, :4, SYSTIMESTAMP)",
                        spec.biz_table
                    ),
                    &[&id, &lot, &status, &qty],
                )
                .unwrap();

                let deadline = Instant::now() + hold;
                while Instant::now() < deadline && !stop.load(Ordering::Relaxed) {
                    std::thread::sleep(Duration::from_millis(100));
                }

                if round.is_multiple_of(2) {
                    conn.commit().unwrap();
                    eprintln!(
                        "[tc-soak] long_tx committed id={id} after {:.1}s hold",
                        tx_start.elapsed().as_secs_f64()
                    );
                    stats.commits += 1;
                    stats.long_tx_commits += 1;
                    stats.rows_inserted += 1;
                } else {
                    conn.rollback().unwrap();
                    stats.rollbacks += 1;
                }
                round += 1;
            }
            stats
        }));
    }

    handles
}

async fn finish_workload(handles: Vec<tokio::task::JoinHandle<WorkloadStats>>) -> WorkloadStats {
    let mut total = WorkloadStats::default();
    for h in handles {
        let s = h.await.unwrap();
        total.commits += s.commits;
        total.rollbacks += s.rollbacks;
        total.long_tx_commits += s.long_tx_commits;
        total.pk_changes += s.pk_changes;
        total.bursts += s.bursts;
        total.rows_inserted += s.rows_inserted;
        total.rows_updated += s.rows_updated;
        total.rows_deleted += s.rows_deleted;
    }
    total
}

/// Mirror Oracle committed business rows into Doris `raw_v` tables directly
/// (legacy standalone verification mode when `DSE_IT_TC_SOAK_STANDALONE=1`).
async fn mirror_oracle_to_doris_standalone(
    env: &SoakEnv,
    pool: &Pool,
    doris_db: &str,
    specs: &[TableSpec],
) {
    let mut conn = pool.get_conn().await.unwrap();
    conn.query_drop(format!("CREATE DATABASE `{doris_db}`"))
        .await
        .unwrap();

    let env_c = env.clone();
    let oconn = Arc::new(std::sync::Mutex::new(
        tokio::task::spawn_blocking(move || oracle_connect(&env_c))
            .await
            .unwrap(),
    ));

    for spec in specs {
        conn.query_drop(format!(
            "CREATE TABLE `{doris_db}`.`{}` (\
                `ORDER_ID` BIGINT NOT NULL, \
                `LOT_ID` VARCHAR(64) NOT NULL, \
                `STATUS` VARCHAR(32) NOT NULL, \
                `QTY_CENTS` BIGINT NOT NULL\
             ) UNIQUE KEY (`ORDER_ID`) DISTRIBUTED BY HASH (`ORDER_ID`) BUCKETS 1 \
             PROPERTIES (\"replication_num\" = \"1\")",
            spec.logical_name
        ))
        .await
        .unwrap();

        let oconn_c = Arc::clone(&oconn);
        let biz = spec.biz_table.clone();
        let rows: Vec<(i64, String, String, i64)> = tokio::task::spawn_blocking(move || {
            let oconn = oconn_c.lock().unwrap_or_else(|e| e.into_inner());
            let mut out = Vec::new();
            for r in oconn
                .query(
                    &format!(
                        "SELECT ORDER_ID, LOT_ID, STATUS, QTY_CENTS FROM {biz} ORDER BY ORDER_ID"
                    ),
                    &[],
                )
                .unwrap()
            {
                let r = r.unwrap();
                out.push((
                    r.get(0).unwrap(),
                    r.get(1).unwrap(),
                    r.get(2).unwrap(),
                    r.get(3).unwrap(),
                ));
            }
            out
        })
        .await
        .unwrap();

        for chunk in rows.chunks(200) {
            let vals: Vec<String> = chunk
                .iter()
                .map(|(id, lot, st, qty)| format!("({id}, '{lot}', '{st}', {qty})"))
                .collect();
            conn.query_drop(format!(
                "INSERT INTO `{doris_db}`.`{}` VALUES {}",
                spec.logical_name,
                vals.join(", ")
            ))
            .await
            .unwrap();
        }
    }
}

fn doris_i64_at(row: &Row, i: usize) -> i64 {
    match row.as_ref(i) {
        Some(Value::Int(v)) => *v,
        Some(Value::UInt(v)) => i64::try_from(*v).unwrap(),
        Some(Value::Bytes(b)) => String::from_utf8_lossy(b).trim().parse().unwrap(),
        other => panic!("unexpected Doris i64 column {i}: {other:?}"),
    }
}

fn doris_str_at(row: &Row, i: usize) -> String {
    match row.as_ref(i) {
        Some(Value::Bytes(b)) => String::from_utf8_lossy(b).into_owned(),
        other => panic!("unexpected Doris string column {i}: {other:?}"),
    }
}

/// Chunked, bounded key-set + per-row hash verifier comparing Oracle business table
/// against Doris `raw_v` in chunks of `VERIFY_CHUNK_KEYS` keys.
async fn verify_table_chunked(
    oconn: &Arc<std::sync::Mutex<oracle::Connection>>,
    pool: &Pool,
    doris_v_db: &str,
    spec: &TableSpec,
) -> TableDiff {
    let oconn_c = Arc::clone(oconn);
    let biz = spec.biz_table.clone();
    let (ora_min, ora_max): (Option<i64>, Option<i64>) = tokio::task::spawn_blocking(move || {
        let conn = oconn_c.lock().unwrap_or_else(|e| e.into_inner());
        conn.query_row_as(
            &format!("SELECT MIN(ORDER_ID), MAX(ORDER_ID) FROM {biz}"),
            &[],
        )
        .unwrap()
    })
    .await
    .unwrap();

    let mut dconn = pool.get_conn().await.unwrap();
    let dbounds: Vec<Row> = dconn
        .query(format!(
            "SELECT CAST(MIN(`ORDER_ID`) AS BIGINT), CAST(MAX(`ORDER_ID`) AS BIGINT) \
             FROM `{doris_v_db}`.`{}`",
            spec.logical_name
        ))
        .await
        .unwrap();
    let (dor_min, dor_max) = if let Some(r) = dbounds.first() {
        let min_v = match r.as_ref(0) {
            Some(Value::NULL) | None => None,
            _ => Some(doris_i64_at(r, 0)),
        };
        let max_v = match r.as_ref(1) {
            Some(Value::NULL) | None => None,
            _ => Some(doris_i64_at(r, 1)),
        };
        (min_v, max_v)
    } else {
        (None, None)
    };

    let mut diff = TableDiff {
        table: spec.biz_table.clone(),
        ..TableDiff::default()
    };

    let (Some(lo_all), Some(hi_all)) = (
        match (ora_min, dor_min) {
            (Some(a), Some(b)) => Some(a.min(b)),
            (a, b) => a.or(b),
        },
        match (ora_max, dor_max) {
            (Some(a), Some(b)) => Some(a.max(b)),
            (a, b) => a.or(b),
        },
    ) else {
        return diff;
    };

    let mut cur = lo_all;
    while cur <= hi_all {
        let end = cur.saturating_add(VERIFY_CHUNK_KEYS);
        diff.chunks_scanned += 1;

        let oconn_c = Arc::clone(oconn);
        let biz = spec.biz_table.clone();
        let ora_map: BTreeMap<i64, u64> = tokio::task::spawn_blocking(move || {
            let conn = oconn_c.lock().unwrap_or_else(|e| e.into_inner());
            let mut m = BTreeMap::new();
            for r in conn
                .query(
                    &format!(
                        "SELECT ORDER_ID, LOT_ID, STATUS, QTY_CENTS FROM {biz} \
                         WHERE ORDER_ID >= :1 AND ORDER_ID < :2"
                    ),
                    &[&cur, &end],
                )
                .unwrap()
            {
                let r = r.unwrap();
                let id: i64 = r.get(0).unwrap();
                let lot: String = r.get(1).unwrap();
                let st: String = r.get(2).unwrap();
                let qty: i64 = r.get(3).unwrap();
                m.insert(id, fnv1a_row_hash(id, &lot, &st, qty));
            }
            m
        })
        .await
        .unwrap();

        let drows: Vec<Row> = dconn
            .query(format!(
                "SELECT CAST(`ORDER_ID` AS BIGINT), `LOT_ID`, `STATUS`, CAST(`QTY_CENTS` AS BIGINT) \
                 FROM `{doris_v_db}`.`{}` \
                 WHERE `ORDER_ID` >= {cur} AND `ORDER_ID` < {end}",
                spec.logical_name
            ))
            .await
            .unwrap();
        let mut dor_map: BTreeMap<i64, u64> = BTreeMap::new();
        for r in &drows {
            let id = doris_i64_at(r, 0);
            let lot = doris_str_at(r, 1);
            let st = doris_str_at(r, 2);
            let qty = doris_i64_at(r, 3);
            dor_map.insert(id, fnv1a_row_hash(id, &lot, &st, qty));
        }

        diff.oracle_rows += ora_map.len();
        diff.doris_rows += dor_map.len();

        let all_keys: BTreeSet<i64> = ora_map.keys().chain(dor_map.keys()).copied().collect();
        for k in all_keys {
            match (ora_map.get(&k), dor_map.get(&k)) {
                (Some(_), None) => diff.missing_in_doris.push(k),
                (None, Some(_)) => diff.extra_in_doris.push(k),
                (Some(&oh), Some(&dh)) if oh != dh => diff.hash_mismatches.push((k, oh, dh)),
                _ => {}
            }
        }
        cur = end;
    }

    diff
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn tc_soak_driver_and_verifier() {
    let Some(env) = load_env() else { return };
    let cfg = load_config();
    let tag = rand_tag();
    let tag_lower = tag.to_ascii_lowercase();
    let started = Instant::now();

    let (specs, oracle_tz) = create_oracle_tables(&env, &tag, cfg.tables, cfg.with_scn);
    let _oracle_guard = OracleCleanupGuard {
        env: env.clone(),
        tables: specs
            .iter()
            .flat_map(|s| [s.biz_table.clone(), s.cdc_table.clone()])
            .collect(),
    };

    if cfg.standalone {
        run_standalone(&env, &cfg, &tag_lower, &specs).await;
        return;
    }

    let pg_url = env
        .pg_url
        .clone()
        .expect("real DSE mode requires DSE_PG_URL");
    let schema = format!("dse_it_tc_soak_{tag_lower}");
    let log_db = format!("dse_it_tc_soak_{tag_lower}_log");
    let raw_db = format!("dse_it_tc_soak_{tag_lower}_raw");
    let v_db = format!("dse_it_tc_soak_{tag_lower}_v");
    let log_dir = std::env::temp_dir().join(format!("dse-tc-soak-{tag_lower}"));
    std::fs::create_dir_all(&log_dir).expect("create soak log dir");

    let pool = doris_pool(&env);
    let pg_admin = PgPoolOptions::new()
        .max_connections(4)
        .connect(&pg_url)
        .await
        .expect("connect PG");
    sqlx::query(&format!("CREATE SCHEMA \"{schema}\""))
        .execute(&pg_admin)
        .await
        .expect("create PG schema");

    {
        let mut dconn = pool.get_conn().await.unwrap();
        for db in [&log_db, &raw_db, &v_db] {
            dconn
                .query_drop(format!("CREATE DATABASE `{db}`"))
                .await
                .unwrap();
        }
    }

    let run_result = run_real_dse_soak(
        &env, &cfg, &tag_lower, &oracle_tz, &specs, &pg_url, &schema, &log_db, &raw_db, &v_db,
        &log_dir, &pool, started,
    )
    .await;

    // Always clean up ephemeral PG schema, Doris DBs, and temp log dir.
    let _ = sqlx::query(&format!("DROP SCHEMA IF EXISTS \"{schema}\" CASCADE"))
        .execute(&pg_admin)
        .await;
    pg_admin.close().await;
    if let Ok(mut dconn) = pool.get_conn().await {
        for db in [&v_db, &raw_db, &log_db] {
            let _ = dconn
                .query_drop(format!("DROP DATABASE IF EXISTS `{db}` FORCE"))
                .await;
        }
    }
    let _ = pool.disconnect().await;
    let _ = std::fs::remove_dir_all(&log_dir);

    if let Err(msg) = run_result {
        panic!("{msg}");
    }
}

#[allow(clippy::too_many_arguments)]
async fn run_real_dse_soak(
    env: &SoakEnv,
    cfg: &SoakConfig,
    tag_lower: &str,
    oracle_tz: &str,
    specs: &[TableSpec],
    pg_url: &str,
    schema: &str,
    log_db: &str,
    raw_db: &str,
    v_db: &str,
    log_dir: &Path,
    pool: &Pool,
    started: Instant,
) -> Result<(), String> {
    let (server_bin, worker_bin, cli_bin) = binaries();
    let http = reqwest::Client::new();
    let server_port = pick_free_port();
    let server_url = format!("http://127.0.0.1:{server_port}");
    let admin_pw = format!("TcSoak-admin-{tag_lower}");

    eprintln!(
        "[tc-soak] starting real DSE stack: tables={} duration={}s rate={}rps long_tx={}s settle={}s sweep={}s with_scn={} kill_worker={} drop_oracle={} pause_doris={:?} tz={}",
        specs.len(),
        cfg.duration.as_secs(),
        cfg.rate_rps,
        cfg.long_tx_duration.as_secs(),
        cfg.settle_window_secs,
        cfg.sweep_interval_secs,
        cfg.with_scn,
        cfg.chaos_kill_worker,
        cfg.chaos_drop_oracle,
        cfg.chaos_pause_doris_secs,
        oracle_tz,
    );

    let mut _server = {
        let mut cmd = Command::new(&server_bin);
        common_dse_env(&mut cmd, env, pg_url, log_db, raw_db, v_db);
        let (out, err) = log_file(log_dir, "dse-server");
        cmd.args([
            "--bind",
            &format!("127.0.0.1:{server_port}"),
            "--store-mode",
            "pg",
            "--pg-schema",
            schema,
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

    let admin_token = run_cli(
        &cli_bin,
        &server_url,
        "",
        &[
            "token",
            "create",
            "--username",
            "admin",
            "--password-env",
            "SOAK_ADMIN_PW",
            "--name",
            "tc-soak-admin",
        ],
        &[("SOAK_ADMIN_PW", &admin_pw)],
    )
    .await["plaintext"]
        .as_str()
        .expect("admin token")
        .to_string();

    let mut worker_gen: u32 = 1;
    let mut worker_port = pick_free_port();
    let mut worker = spawn_worker(
        &worker_bin,
        env,
        pg_url,
        schema,
        log_db,
        raw_db,
        v_db,
        log_dir,
        &format!("soak-w{worker_gen}"),
        worker_port,
    );
    wait_http(
        &http,
        &format!("http://127.0.0.1:{worker_port}/readyz"),
        Duration::from_secs(90),
    )
    .await;

    // Import time-capture configuration for all N tables.
    let tables_json: Vec<JsonValue> = specs
        .iter()
        .map(|s| {
            json!({
                "name": s.logical_name,
                "source": "ora_tc_soak",
                "mode": "cdc",
                "src_table": format!("{}.{}", env.oracle_owner, s.biz_table),
                "cdc_table": format!("{}.{}", env.oracle_owner, s.cdc_table),
                "uk_cols": ["ORDER_ID"],
                "seq_column": null,
                "group_commit": "off",
                "two_phase_commit": false,
                "paused": false,
                "source_columns": ["LOT_ID", "STATUS", "QTY_CENTS", "UPDATED_AT"],
                "cdc_capture": {
                    "mode": "time",
                    "settle_window_secs": cfg.settle_window_secs,
                    "sweep_interval_secs": cfg.sweep_interval_secs,
                    "safety_lag_ms": 1000,
                    "max_span_secs": 30.min(cfg.settle_window_secs),
                    "scn_column": if cfg.with_scn { Some("CDC_SCN") } else { None }
                }
            })
        })
        .collect();
    let schedules_json: Vec<JsonValue> = specs
        .iter()
        .map(|s| {
            json!({
                "name": format!("cdc_{}", s.logical_name),
                "sync_table": s.logical_name,
                "job_kind": "cdc_stream",
                "cron": "0 0 1 1 *",
                "timezone": "UTC",
                "misfire_policy": "skip",
                "overlap_policy": "skip",
                "paused": false
            })
        })
        .collect();
    let bundle = json!({
        "sources": [{
            "name": "ora_tc_soak",
            "kind": "oracle",
            "source_group": "tc_soak",
            "dsn": env.oracle_dsn,
            "username": env.oracle_reader,
            "secret_ref": "env:DSE_ORACLE_PASSWORD",
            "timezone": oracle_tz,
            "change_probe": false,
            "enabled": true,
            "default_owner": env.oracle_owner
        }],
        "tables": tables_json,
        "schedules": schedules_json,
    });
    let cfg_path = log_dir.join("config.json");
    std::fs::write(&cfg_path, serde_json::to_vec_pretty(&bundle).unwrap()).unwrap();
    run_cli(
        &cli_bin,
        &server_url,
        &admin_token,
        &["config", "import", cfg_path.to_str().unwrap(), "--yes"],
        &[],
    )
    .await;

    for s in specs {
        run_cli(
            &cli_bin,
            &server_url,
            &admin_token,
            &["tables", "bootstrap", &s.logical_name],
            &[],
        )
        .await;
        run_cli(
            &cli_bin,
            &server_url,
            &admin_token,
            &["schedules", "run-now", &format!("cdc_{}", s.logical_name)],
            &[],
        )
        .await;
    }

    // Connect PG pool scoped to our ephemeral schema to watch leases.
    let schema_owned = schema.to_string();
    let pg = PgPoolOptions::new()
        .max_connections(4)
        .after_connect(move |conn, _| {
            let sql = format!("SET search_path TO \"{schema_owned}\"");
            Box::pin(async move {
                sqlx::query(&sql).execute(conn).await?;
                Ok(())
            })
        })
        .connect(pg_url)
        .await
        .expect("connect PG schema pool");

    let lease_deadline = Instant::now() + Duration::from_secs(120);
    loop {
        let count: i64 = sqlx::query("SELECT COUNT(*) FROM dse_lease WHERE expires > now()")
            .fetch_one(&pg)
            .await
            .map(|r| r.get(0))
            .unwrap_or(0);
        if count as usize >= specs.len() {
            break;
        }
        if Instant::now() >= lease_deadline {
            return Err(format!(
                "only {count}/{} streams leased after 120s",
                specs.len()
            ));
        }
        tokio::time::sleep(Duration::from_millis(500)).await;
    }
    eprintln!(
        "[tc-soak] all {} time-capture streams leased after {:?}; starting workload",
        specs.len(),
        started.elapsed()
    );

    let active_started = Instant::now();
    let mut ora_metrics_accum = OracleMetricsAccum::default();

    // Start Oracle workload + run chaos schedule over cfg.duration.
    let stop = Arc::new(AtomicBool::new(false));
    let workload_handles = spawn_oracle_workload(env, cfg, specs, Arc::clone(&stop));

    let workload_end = Instant::now() + cfg.duration;
    let total_secs = cfg.duration.as_secs().max(2);

    // Schedule worker kill instants evenly across the workload window.
    let mut kill_times: Vec<Instant> = Vec::new();
    if cfg.chaos_kill_worker > 0 {
        let step = total_secs / (u64::from(cfg.chaos_kill_worker) + 1);
        for k in 1..=cfg.chaos_kill_worker {
            kill_times.push(active_started + Duration::from_secs(step * u64::from(k)));
        }
    }
    let drop_oracle_at = cfg
        .chaos_drop_oracle
        .then(|| active_started + Duration::from_secs(total_secs / 2));
    let pause_doris_at = cfg
        .chaos_pause_doris_secs
        .map(|secs| (active_started + Duration::from_secs(total_secs / 2), secs));

    let mut next_kill_idx = 0usize;
    let mut dropped_oracle = false;
    let mut paused_doris = false;

    while Instant::now() < workload_end {
        let now = Instant::now();
        if next_kill_idx < kill_times.len() && now >= kill_times[next_kill_idx] {
            next_kill_idx += 1;
            if let Some(m) = scrape_worker_metrics(&http, worker_port).await {
                ora_metrics_accum.add(&m.ora);
            }
            eprintln!(
                "[tc-soak] chaos: SIGKILL {} (#{}/{})",
                worker.label, next_kill_idx, cfg.chaos_kill_worker
            );
            worker.kill_and_reap();
            tokio::time::sleep(Duration::from_secs(1)).await;
            worker_gen += 1;
            worker_port = pick_free_port();
            worker = spawn_worker(
                &worker_bin,
                env,
                pg_url,
                schema,
                log_db,
                raw_db,
                v_db,
                log_dir,
                &format!("soak-w{worker_gen}"),
                worker_port,
            );
            wait_http(
                &http,
                &format!("http://127.0.0.1:{worker_port}/readyz"),
                Duration::from_secs(90),
            )
            .await;
            eprintln!("[tc-soak] chaos: restarted worker {}", worker.label);
        }

        if !dropped_oracle && drop_oracle_at.is_some_and(|t| now >= t) {
            dropped_oracle = true;
            let env_c = env.clone();
            tokio::task::spawn_blocking(move || {
                ChaosHooks::simulate_oracle_connection_drop(&env_c)
            })
            .await
            .unwrap();
        }

        if !paused_doris
            && let Some((at, secs)) = pause_doris_at
            && now >= at
        {
            paused_doris = true;
            eprintln!("[tc-soak] chaos: pausing doris-be for {secs}s");
            ChaosHooks::pause_doris_be(secs, cfg.chaos_dir.as_deref()).await;
        }

        tokio::time::sleep(Duration::from_millis(250)).await;
    }

    stop.store(true, Ordering::Relaxed);
    let stats = finish_workload(workload_handles).await;
    let workload_elapsed = active_started.elapsed();
    eprintln!(
        "[tc-soak] workload stopped after {:?}: tables={} commits={} rollbacks={} long_tx_commits={} pk_changes={} bursts={} ins={} upd={} del={}",
        workload_elapsed,
        specs.len(),
        stats.commits,
        stats.rollbacks,
        stats.long_tx_commits,
        stats.pk_changes,
        stats.bursts,
        stats.rows_inserted,
        stats.rows_updated,
        stats.rows_deleted
    );
    assert!(stats.commits > 0, "workload must commit rows");
    assert!(
        stats.long_tx_commits > 0,
        "workload must exercise long tx commits"
    );

    // Wait until every table has lag == 0 AND unsettled_buckets == 0 (and not paused).
    let settle_start = Instant::now();
    let settle_deadline = settle_start + Duration::from_secs(cfg.settle_window_secs + 180);
    let mut last_log = Instant::now();
    loop {
        if let Some(wm) = scrape_worker_metrics(&http, worker_port).await {
            let (lag, unsettled, paused) = (wm.lag, wm.unsettled, wm.paused);
            for s in specs {
                if paused.get(&s.logical_name).copied().unwrap_or(0) != 0 {
                    return Err(format!(
                        "table {} paused settlement (DSE-013 deletion alert?)",
                        s.logical_name
                    ));
                }
            }
            let all_reported = specs.iter().all(|s| {
                lag.contains_key(&s.logical_name) && unsettled.contains_key(&s.logical_name)
            });
            let all_settled = all_reported
                && specs.iter().all(|s| {
                    lag.get(&s.logical_name).copied().unwrap_or(1.0) == 0.0
                        && unsettled.get(&s.logical_name).copied().unwrap_or(1) == 0
                });
            if all_settled {
                eprintln!(
                    "[tc-soak] all {} tables caught up and settled after {:?}",
                    specs.len(),
                    settle_start.elapsed()
                );
                break;
            }
            if last_log.elapsed() >= Duration::from_secs(15) {
                eprintln!(
                    "[tc-soak] waiting for settlement ({:?}): lag={lag:?} unsettled={unsettled:?}",
                    settle_start.elapsed()
                );
                last_log = Instant::now();
            }
        }
        if Instant::now() >= settle_deadline {
            let final_m = scrape_worker_metrics(&http, worker_port).await;
            return Err(format!(
                "timed out waiting for lag=0 and unsettled_buckets=0 after {:?}: {final_m:?}",
                settle_start.elapsed()
            ));
        }
        tokio::time::sleep(Duration::from_secs(2)).await;
    }

    // Final metrics scrape before shutting down worker.
    if let Some(wm) = scrape_worker_metrics(&http, worker_port).await {
        ora_metrics_accum.add(&wm.ora);
    }
    let engine_elapsed = active_started.elapsed();

    // Verify queue row counts and exact Oracle <-> Doris raw_v match for every table.
    let env_c = env.clone();
    let specs_c = specs.to_vec();
    let with_scn = cfg.with_scn;
    let queue_counts: Vec<(String, i64, i64, i64)> = tokio::task::spawn_blocking(move || {
        let conn = oracle_connect(&env_c);
        specs_c
            .iter()
            .map(|s| {
                let total: i64 = conn
                    .query_row_as(&format!("SELECT COUNT(*) FROM {}", s.cdc_table), &[])
                    .unwrap();
                let b_rows: i64 = conn
                    .query_row_as(
                        &format!("SELECT COUNT(*) FROM {} WHERE OP_TYPE = 'B'", s.cdc_table),
                        &[],
                    )
                    .unwrap();
                let bad_scn: i64 = if with_scn {
                    conn.query_row_as(
                        &format!(
                            "SELECT COUNT(*) FROM {} WHERE CDC_SCN IS NULL OR CDC_SCN <= 0",
                            s.cdc_table
                        ),
                        &[],
                    )
                    .unwrap()
                } else {
                    0
                };
                (s.cdc_table.clone(), total, b_rows, bad_scn)
            })
            .collect()
    })
    .await
    .unwrap();

    let mut total_ora_rows = 0usize;
    let mut total_dor_rows = 0usize;
    let mut total_queue_rows = 0i64;
    let mut diffs_found = Vec::new();
    let env_c = env.clone();
    let verify_conn = Arc::new(std::sync::Mutex::new(
        tokio::task::spawn_blocking(move || oracle_connect(&env_c))
            .await
            .unwrap(),
    ));
    for (spec, (q, q_total, b_rows, bad_scn)) in specs.iter().zip(queue_counts.iter()) {
        assert_eq!(
            *bad_scn, 0,
            "queue {q} had {bad_scn} rows with NULL or non-positive CDC_SCN"
        );
        total_queue_rows += *q_total;
        let diff = verify_table_chunked(&verify_conn, pool, v_db, spec).await;
        total_ora_rows += diff.oracle_rows;
        total_dor_rows += diff.doris_rows;
        eprintln!(
            "[tc-soak] verify {} ({q} q_rows={q_total} b_rows={b_rows}): ora={} dor={} chunks={} clean={}",
            diff.table,
            diff.oracle_rows,
            diff.doris_rows,
            diff.chunks_scanned,
            diff.is_clean()
        );
        if !diff.is_clean() {
            diffs_found.push(diff);
        }
    }

    let backfill = scan_backfill_logs(log_dir);
    let mins = (engine_elapsed.as_secs_f64() / 60.0).max(1e-6);
    let stmts_per_min = ora_metrics_accum.total_statements() as f64 / mins;
    eprintln!(
        "[tc-soak] REPORT total_elapsed={:.1}s workload={:.1}s settle={:.1}s ora_rows={} dor_rows={} queue_rows={} long_tx_commits={} backfill_events={} late_rows_backfilled={} oracle_stmts_total={} oracle_stmts_per_min={:.1} (splits={} empty_splits={} max_checks={} max_unchanged={} oracle_rows_read={})",
        started.elapsed().as_secs_f64(),
        workload_elapsed.as_secs_f64(),
        settle_start.elapsed().as_secs_f64(),
        total_ora_rows,
        total_dor_rows,
        total_queue_rows,
        stats.long_tx_commits,
        backfill.events,
        backfill.rows_fetched,
        ora_metrics_accum.total_statements(),
        stmts_per_min,
        ora_metrics_accum.splits_total,
        ora_metrics_accum.empty_splits_total,
        ora_metrics_accum.max_checks_total,
        ora_metrics_accum.max_unchanged_total,
        ora_metrics_accum.rows_total,
    );

    worker.kill_and_reap();
    _server.kill_and_reap();
    pg.close().await;

    if !diffs_found.is_empty() {
        return Err(format!("verifier found diffs: {diffs_found:?}"));
    }
    Ok(())
}

async fn run_standalone(env: &SoakEnv, cfg: &SoakConfig, tag_lower: &str, specs: &[TableSpec]) {
    let doris_db = format!("dse_it_tc_soak_{tag_lower}");
    let stop = Arc::new(AtomicBool::new(false));
    let handles = spawn_oracle_workload(env, cfg, specs, Arc::clone(&stop));
    tokio::time::sleep(cfg.duration).await;
    stop.store(true, Ordering::Relaxed);
    let stats = finish_workload(handles).await;
    assert!(stats.commits > 0, "workload must commit rows");
    assert!(
        stats.long_tx_commits > 0,
        "workload must exercise long tx commits"
    );

    let pool = doris_pool(env);
    mirror_oracle_to_doris_standalone(env, &pool, &doris_db, specs).await;
    let env_c = env.clone();
    let verify_conn = Arc::new(std::sync::Mutex::new(
        tokio::task::spawn_blocking(move || oracle_connect(&env_c))
            .await
            .unwrap(),
    ));
    for spec in specs {
        let diff = verify_table_chunked(&verify_conn, &pool, &doris_db, spec).await;
        assert!(diff.is_clean(), "verifier found unexpected diff: {diff:?}");
    }
    let mut dconn = pool.get_conn().await.unwrap();
    let _ = dconn
        .query_drop(format!("DROP DATABASE IF EXISTS `{doris_db}` FORCE"))
        .await;
    drop(dconn);
    pool.disconnect().await.unwrap();
}
