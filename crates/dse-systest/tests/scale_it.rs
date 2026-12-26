#![cfg(feature = "it")]
//! Multi-table scale & failover benchmark driving real `dse-server`, `dse-worker`, and `dse` CLI
//! binaries against live PostgreSQL, Oracle, and Doris.
//!
//! Gated behind `DSE_IT_SCALE_RUN=1` (invoked by `scripts/systest.sh --scale`) so `scripts/it.sh`
//! never runs it by default.
//!
//! Configurable environment variables (forwarded automatically via `dev/it/run-oracle-it.sh`):
//! - `DSE_IT_SCALE_DORIS_CAP` (default `32`): per-worker Doris limit, forwarded by the IT runner
//! - `DSE_IT_SCALE_ADAPTIVE_FLUSH` (default `true`): compare against fixed waits with `false`
//! - `DSE_IT_SCALE_TABLES` (default `300`): number of CDC tables created in one throwaway schema
//! - `DSE_IT_SCALE_RATE_RPS` (default `200`): target total mixed I/U/D write rate (rows/s)
//! - `DSE_IT_SCALE_DURATION_SECS` (default `600`): steady-state workload duration in seconds
//! - `DSE_IT_SCALE_WORKERS` (default `3`, min `2`): number of `dse-worker` processes
//! - `DSE_IT_SCALE_KILL_AT_SECS` (default `duration / 2`): elapsed seconds to `SIGKILL` worker-1
//! - `DSE_IT_SCALE_DIR`: shared host/container dir for `docker-stats.jsonl`, `STOP_MEMORY`, `report.md`
//! - `DSE_IT_SCALE_VM_MIN_AVAIL_MIB` (default `1536`): container-local VM `MemAvailable` guard floor

use dse_systest::{
    LatencySummary, extract_api_token_from_html, parse_proc_meminfo_kib, parse_proc_stat_cpu_ticks,
    parse_proc_status_rss_kib, parse_set_cookie_value, summarize_latencies,
};
use mysql_async::prelude::Queryable;
use mysql_async::{OptsBuilder, Pool as DorisPool};
use serde_json::{Value, json};
use sqlx::Row;
use sqlx::postgres::PgPoolOptions;
use std::collections::{BTreeMap, HashMap, HashSet, VecDeque};
use std::fmt::Write as _;
use std::fs::File;
use std::net::TcpListener as StdTcpListener;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Output, Stdio};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, OnceLock};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};
use tokio::sync::{Mutex, Semaphore};

static BUILT_BINARIES: OnceLock<(PathBuf, PathBuf, PathBuf)> = OnceLock::new();

fn now_ms() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as i64
}

fn pick_free_port() -> u16 {
    let listener = StdTcpListener::bind("127.0.0.1:0").expect("bind ephemeral port");
    listener.local_addr().expect("local_addr").port()
}

fn workspace_root() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR"))
        .parent()
        .and_then(Path::parent)
        .expect("workspace root")
        .to_path_buf()
}

fn build_real_binaries_once() -> (PathBuf, PathBuf, PathBuf) {
    BUILT_BINARIES
        .get_or_init(|| {
            let root = workspace_root();
            eprintln!("[scale] building real binaries (dse-server, dse-worker, dse)...");
            let status = Command::new("cargo")
                .current_dir(&root)
                .args([
                    "build",
                    "--bin",
                    "dse-server",
                    "--bin",
                    "dse-worker",
                    "--bin",
                    "dse",
                ])
                .stdout(Stdio::inherit())
                .stderr(Stdio::inherit())
                .status()
                .expect("spawn cargo build");
            assert!(
                status.success(),
                "cargo build --bin dse-server --bin dse-worker --bin dse failed with {status}"
            );
            let target_dir = std::env::var("CARGO_TARGET_DIR")
                .ok()
                .filter(|s| !s.trim().is_empty())
                .map(PathBuf::from)
                .unwrap_or_else(|| root.join("target"));
            let debug_dir = target_dir.join("debug");
            let server = debug_dir.join("dse-server");
            let worker = debug_dir.join("dse-worker");
            let cli = debug_dir.join("dse");
            assert!(server.exists(), "missing binary {}", server.display());
            assert!(worker.exists(), "missing binary {}", worker.display());
            assert!(cli.exists(), "missing binary {}", cli.display());
            (server, worker, cli)
        })
        .clone()
}

#[derive(Clone)]
struct ScaleEnv {
    oracle_dsn: String,
    oracle_user: String,
    oracle_password: String,
    oracle_owner: String,
    oracle_owner_password: String,
    pg_url: String,
    doris_host: String,
    doris_port: u16,
    doris_user: String,
    doris_password: String,
    doris_be_host: Option<String>,
    doris_cap: std::num::NonZeroUsize,
    adaptive_flush: bool,
    table_count: usize,
    rate_rps: f64,
    duration_secs: u64,
    worker_count: usize,
    kill_at_secs: u64,
    scale_dir: Option<PathBuf>,
    vm_min_avail_mib: f64,
}

fn load_scale_env() -> Option<ScaleEnv> {
    if std::env::var("DSE_IT_SCALE_RUN").ok().as_deref() != Some("1") {
        return None;
    }
    let req = |name: &str| -> String {
        std::env::var(name)
            .ok()
            .filter(|v| !v.is_empty())
            .unwrap_or_else(|| panic!("DSE_IT_SCALE_RUN=1 but missing required env var {name}"))
    };
    let opt = |name: &str| -> Option<String> {
        std::env::var(name).ok().filter(|v| !v.trim().is_empty())
    };

    let table_count: usize = opt("DSE_IT_SCALE_TABLES")
        .and_then(|v| v.parse().ok())
        .unwrap_or(300)
        .max(1);
    let rate_rps: f64 = opt("DSE_IT_SCALE_RATE_RPS")
        .and_then(|v| v.parse::<f64>().ok())
        .unwrap_or(200.0_f64)
        .max(1.0);
    let duration_secs: u64 = opt("DSE_IT_SCALE_DURATION_SECS")
        .and_then(|v| v.parse().ok())
        .unwrap_or(600)
        .max(10);
    let worker_count: usize = opt("DSE_IT_SCALE_WORKERS")
        .and_then(|v| v.parse().ok())
        .unwrap_or(3)
        .max(2);
    let kill_at_secs: u64 = opt("DSE_IT_SCALE_KILL_AT_SECS")
        .and_then(|v| v.parse().ok())
        .unwrap_or(duration_secs / 2);
    let vm_min_avail_mib: f64 = opt("DSE_IT_SCALE_VM_MIN_AVAIL_MIB")
        .and_then(|v| v.parse().ok())
        .unwrap_or(1536.0);

    Some(ScaleEnv {
        oracle_dsn: req("DSE_ORACLE_DSN"),
        oracle_user: req("DSE_ORACLE_USER"),
        oracle_password: req("DSE_ORACLE_PASSWORD"),
        oracle_owner: req("DSE_ORACLE_OWNER"),
        oracle_owner_password: req("DSE_ORACLE_OWNER_PASSWORD"),
        pg_url: req("DSE_PG_URL"),
        doris_host: req("DSE_DORIS_MYSQL_HOST"),
        doris_port: opt("DSE_DORIS_MYSQL_PORT")
            .map(|s| s.parse().expect("valid DSE_DORIS_MYSQL_PORT"))
            .unwrap_or(9030),
        doris_user: opt("DSE_DORIS_USER").unwrap_or_else(|| "root".into()),
        doris_password: std::env::var("DSE_DORIS_PASSWORD").unwrap_or_default(),
        doris_be_host: opt("DSE_DORIS_BE_HOST"),
        doris_cap: opt("DSE_IT_SCALE_DORIS_CAP")
            .or_else(|| opt("DSE_WORKER_DORIS_CONCURRENCY_LIMIT"))
            .unwrap_or_else(|| "32".into())
            .parse()
            .expect("positive Doris cap"),
        adaptive_flush: opt("DSE_IT_SCALE_ADAPTIVE_FLUSH")
            .unwrap_or_else(|| "true".into())
            .parse()
            .expect("adaptive flush must be true or false"),
        table_count,
        rate_rps,
        duration_secs,
        worker_count,
        kill_at_secs,
        scale_dir: opt("DSE_IT_SCALE_DIR").map(PathBuf::from),
        vm_min_avail_mib,
    })
}

struct ManagedChild {
    label: String,
    child: Option<Child>,
    log_path: PathBuf,
}

impl ManagedChild {
    fn new(label: impl Into<String>, child: Child, log_path: PathBuf) -> Self {
        Self {
            label: label.into(),
            child: Some(child),
            log_path,
        }
    }

    fn pid(&self) -> Option<u32> {
        self.child.as_ref().map(Child::id)
    }

    fn sigkill(&mut self) {
        if let Some(mut c) = self.child.take() {
            let pid = c.id();
            eprintln!("[scale] sending SIGKILL to {} (pid={pid})", self.label);
            let _ = c.kill();
            let _ = c.wait();
        }
    }

    fn shutdown_graceful(&mut self, timeout: Duration) {
        let Some(mut c) = self.child.take() else {
            return;
        };
        let pid = c.id();
        // The rust slim runner image has no `/bin/kill` (procps), so `Command::new("kill")`
        // silently failed there and every graceful shutdown ended in SIGKILL; use the shell's
        // builtin `kill` and log which path was taken.
        let delivered = Command::new("sh")
            .args(["-c", &format!("kill -TERM {pid}")])
            .status()
            .is_ok_and(|s| s.success());
        if !delivered {
            eprintln!("[scale] SIGTERM to {} (pid={pid}) failed", self.label);
        }
        let deadline = std::time::Instant::now() + timeout;
        loop {
            match c.try_wait() {
                Ok(Some(status)) => {
                    eprintln!(
                        "[scale] {} (pid={pid}) stopped on SIGTERM ({status})",
                        self.label
                    );
                    return;
                }
                Ok(None) if std::time::Instant::now() < deadline => {
                    std::thread::sleep(Duration::from_millis(100));
                }
                _ => {
                    eprintln!(
                        "[scale] {} (pid={pid}) did not exit within {timeout:?} of SIGTERM; sending SIGKILL",
                        self.label
                    );
                    let _ = c.kill();
                    let _ = c.wait();
                    return;
                }
            }
        }
    }
}

impl Drop for ManagedChild {
    fn drop(&mut self) {
        if let Some(mut c) = self.child.take() {
            let _ = c.kill();
            let _ = c.wait();
        }
        let _ = std::fs::remove_file(&self.log_path);
    }
}

fn check_memory_guard(env: &ScaleEnv) -> Option<String> {
    if let Some(ref dir) = env.scale_dir {
        let stop_file = dir.join("STOP_MEMORY");
        if let Ok(raw) = std::fs::read_to_string(&stop_file) {
            let trimmed = raw.trim();
            if !trimmed.is_empty() {
                return Some(trimmed.to_string());
            }
            return Some("host memory guard tripped (STOP_MEMORY present)".into());
        }
    }
    if let Ok(meminfo) = std::fs::read_to_string("/proc/meminfo")
        && let Some((_total_kib, avail_kib)) = parse_proc_meminfo_kib(&meminfo)
    {
        let avail_mib = (avail_kib as f64) / 1024.0;
        if avail_mib < env.vm_min_avail_mib {
            return Some(format!(
                "container /proc/meminfo MemAvailable {avail_mib:.0} MiB < {:.0} MiB floor",
                env.vm_min_avail_mib
            ));
        }
    }
    None
}

fn detect_clk_tck() -> f64 {
    Command::new("getconf")
        .arg("CLK_TCK")
        .output()
        .ok()
        .and_then(|o| String::from_utf8(o.stdout).ok())
        .and_then(|s| s.trim().parse::<f64>().ok())
        .filter(|v| *v > 0.0)
        .unwrap_or(100.0)
}

async fn login_and_create_admin_token(server_url: &str, username: &str, password: &str) -> String {
    let client = reqwest::Client::builder()
        .redirect(reqwest::redirect::Policy::none())
        .timeout(Duration::from_secs(15))
        .build()
        .expect("build reqwest client");

    let login_page = client
        .get(format!("{server_url}/login"))
        .send()
        .await
        .expect("GET /login");
    assert_eq!(login_page.status(), reqwest::StatusCode::OK);
    let login_csrf = login_page
        .headers()
        .get_all(reqwest::header::SET_COOKIE)
        .iter()
        .filter_map(|v| v.to_str().ok())
        .find_map(|s| parse_set_cookie_value(s, "dse_csrf"))
        .expect("dse_csrf cookie from GET /login");

    let login_resp = client
        .post(format!("{server_url}/login"))
        .header(reqwest::header::COOKIE, format!("dse_csrf={login_csrf}"))
        .form(&[
            ("_csrf", login_csrf.as_str()),
            ("username", username),
            ("password", password),
        ])
        .send()
        .await
        .expect("POST /login");
    assert!(
        login_resp.status().is_redirection(),
        "expected redirect from POST /login, got {}",
        login_resp.status()
    );

    let mut session_cookie = None;
    for val in login_resp.headers().get_all(reqwest::header::SET_COOKIE) {
        if let Ok(s) = val.to_str()
            && let Some(v) = parse_set_cookie_value(s, "dse_session")
        {
            session_cookie = Some(v);
        }
    }
    let session = session_cookie.expect("dse_session cookie");

    let tokens_page = client
        .get(format!("{server_url}/tokens"))
        .header(reqwest::header::COOKIE, format!("dse_session={session}"))
        .send()
        .await
        .expect("GET /tokens");
    assert_eq!(tokens_page.status(), reqwest::StatusCode::OK);
    let tokens_html = tokens_page.text().await.expect("read GET /tokens HTML");
    let csrf_needle = "name=\"_csrf\" value=\"";
    let csrf_start = tokens_html
        .find(csrf_needle)
        .expect("find _csrf hidden input on /tokens")
        + csrf_needle.len();
    let csrf_end = tokens_html[csrf_start..]
        .find('"')
        .expect("closing quote for _csrf");
    let csrf = tokens_html[csrf_start..csrf_start + csrf_end].to_string();

    let tok_resp = client
        .post(format!("{server_url}/tokens"))
        .header(reqwest::header::COOKIE, format!("dse_session={session}"))
        .form(&[
            ("_csrf", csrf.as_str()),
            ("name", "scale-admin"),
            ("role", "admin"),
            ("expires_in_days", "1"),
        ])
        .send()
        .await
        .expect("POST /tokens");
    assert!(
        tok_resp.status().is_success(),
        "POST /tokens failed with {}",
        tok_resp.status()
    );
    let html = tok_resp.text().await.expect("read /tokens html");
    extract_api_token_from_html(&html).expect("extract dse_tok_ from /tokens HTML")
}

async fn run_dse_cli_async(
    cli_bin: &Path,
    server_url: &str,
    token: &str,
    args: &[String],
) -> Output {
    tokio::process::Command::new(cli_bin)
        .args(["--server", server_url, "--json"])
        .args(args)
        .env("DSE_TOKEN", token)
        .output()
        .await
        .expect("spawn dse CLI")
}

async fn wait_http_200(url: &str, timeout: Duration) -> bool {
    let client = reqwest::Client::builder()
        .timeout(Duration::from_secs(3))
        .build()
        .expect("reqwest client");
    let deadline = Instant::now() + timeout;
    while Instant::now() < deadline {
        if let Ok(resp) = client.get(url).send().await
            && resp.status().is_success()
        {
            return true;
        }
        tokio::time::sleep(Duration::from_millis(250)).await;
    }
    false
}

fn table_logical_name(idx: usize) -> String {
    format!("sc_t{idx:03}")
}

fn table_oracle_name(idx: usize) -> String {
    format!("SC_T{idx:03}")
}

fn create_oracle_scale_tables(env: &ScaleEnv) -> Duration {
    let start = Instant::now();
    let workers = 4usize.min(env.table_count.max(1));
    let total = env.table_count;
    let mut handles = Vec::with_capacity(workers);

    for w in 0..workers {
        let env = env.clone();
        handles.push(std::thread::spawn(move || {
            let conn = oracle::Connection::connect(
                &env.oracle_owner,
                &env.oracle_owner_password,
                &env.oracle_dsn,
            )
            .expect("connect Oracle owner for scale DDL");

            for idx in (w..total).step_by(workers) {
                let tbl = table_oracle_name(idx);
                let cdc = format!("{tbl}_CDC");
                let seq = format!("{tbl}_SEQ");
                let trg = format!("{tbl}_TRG");

                conn.execute(
                    &format!(
                        "CREATE TABLE {tbl} (\
                            ID NUMBER(12) NOT NULL, \
                            PART_KEY VARCHAR2(16) NOT NULL, \
                            VAL_NUM NUMBER(18,4), \
                            STATUS VARCHAR2(16), \
                            PROBE_SEQ NUMBER(12) NOT NULL, \
                            COMMIT_MS NUMBER(19) NOT NULL, \
                            CONSTRAINT PK_{tbl} PRIMARY KEY (ID, PART_KEY)\
                         )"
                    ),
                    &[],
                )
                .unwrap_or_else(|e| panic!("CREATE TABLE {tbl}: {e}"));

                conn.execute(
                    &format!(
                        "CREATE TABLE {cdc} (\
                            SERIAL_ID NUMBER(19) NOT NULL, \
                            OP_TYPE VARCHAR2(2) NOT NULL, \
                            CDC_CREATED_AT TIMESTAMP(6) NOT NULL, \
                            ID NUMBER(12), \
                            PART_KEY VARCHAR2(16), \
                            VAL_NUM NUMBER(18,4), \
                            STATUS VARCHAR2(16), \
                            PROBE_SEQ NUMBER(12), \
                            COMMIT_MS NUMBER(19), \
                            CONSTRAINT PK_{cdc} PRIMARY KEY (SERIAL_ID, OP_TYPE)\
                         )"
                    ),
                    &[],
                )
                .unwrap_or_else(|e| panic!("CREATE TABLE {cdc}: {e}"));

                conn.execute(
                    &format!("CREATE SEQUENCE {seq} START WITH 1 INCREMENT BY 1 CACHE 100"),
                    &[],
                )
                .unwrap_or_else(|e| panic!("CREATE SEQUENCE {seq}: {e}"));

                conn.execute(
                    &format!(
                        "CREATE OR REPLACE TRIGGER {trg} \
                         AFTER INSERT OR UPDATE OR DELETE ON {tbl} \
                         FOR EACH ROW \
                         DECLARE \
                           v_ser NUMBER(19); \
                           v_ts TIMESTAMP(6) := SYSTIMESTAMP; \
                         BEGIN \
                           v_ser := {seq}.NEXTVAL; \
                           IF INSERTING THEN \
                             INSERT INTO {cdc} (SERIAL_ID, OP_TYPE, CDC_CREATED_AT, ID, PART_KEY, VAL_NUM, STATUS, PROBE_SEQ, COMMIT_MS) \
                             VALUES (v_ser, 'I', v_ts, :NEW.ID, :NEW.PART_KEY, :NEW.VAL_NUM, :NEW.STATUS, :NEW.PROBE_SEQ, :NEW.COMMIT_MS); \
                           ELSIF UPDATING THEN \
                             INSERT INTO {cdc} (SERIAL_ID, OP_TYPE, CDC_CREATED_AT, ID, PART_KEY, VAL_NUM, STATUS, PROBE_SEQ, COMMIT_MS) \
                             VALUES (v_ser, 'B', v_ts, :OLD.ID, :OLD.PART_KEY, :OLD.VAL_NUM, :OLD.STATUS, :OLD.PROBE_SEQ, :OLD.COMMIT_MS); \
                             INSERT INTO {cdc} (SERIAL_ID, OP_TYPE, CDC_CREATED_AT, ID, PART_KEY, VAL_NUM, STATUS, PROBE_SEQ, COMMIT_MS) \
                             VALUES (v_ser, 'U', v_ts, :NEW.ID, :NEW.PART_KEY, :NEW.VAL_NUM, :NEW.STATUS, :NEW.PROBE_SEQ, :NEW.COMMIT_MS); \
                           ELSIF DELETING THEN \
                             INSERT INTO {cdc} (SERIAL_ID, OP_TYPE, CDC_CREATED_AT, ID, PART_KEY, VAL_NUM, STATUS, PROBE_SEQ, COMMIT_MS) \
                             VALUES (v_ser, 'D', v_ts, :OLD.ID, :OLD.PART_KEY, :OLD.VAL_NUM, :OLD.STATUS, :OLD.PROBE_SEQ, :OLD.COMMIT_MS); \
                           END IF; \
                         END;"
                    ),
                    &[],
                )
                .unwrap_or_else(|e| panic!("CREATE TRIGGER {trg}: {e}"));

                conn.execute(
                    &format!("GRANT SELECT ON {tbl} TO {}", env.oracle_user),
                    &[],
                )
                .unwrap_or_else(|e| panic!("GRANT SELECT ON {tbl}: {e}"));
                conn.execute(
                    &format!("GRANT SELECT ON {cdc} TO {}", env.oracle_user),
                    &[],
                )
                .unwrap_or_else(|e| panic!("GRANT SELECT ON {cdc}: {e}"));

                let ts = now_ms();
                for id in 1..=5_i64 {
                    conn.execute(
                        &format!(
                            "INSERT INTO {tbl} (ID, PART_KEY, VAL_NUM, STATUS, PROBE_SEQ, COMMIT_MS) \
                             VALUES (:1, 'P0', :2, 'SEED', 0, :3)"
                        ),
                        &[&id, &(id as f64 * 10.25), &ts],
                    )
                    .unwrap_or_else(|e| panic!("seed {tbl}: {e}"));
                }
                conn.commit().expect("commit seed rows");
            }
        }));
    }

    for h in handles {
        h.join().expect("Oracle DDL worker thread panicked");
    }
    start.elapsed()
}

fn spawn_scale_writers(
    env: &ScaleEnv,
    writer_threads: usize,
    probes: &Arc<Vec<Mutex<TableProbeTracker>>>,
    start_workload_flag: &Arc<AtomicBool>,
    stop_flag: &Arc<AtomicBool>,
    total_writes_committed: &Arc<AtomicU64>,
    total_write_errors: &Arc<AtomicU64>,
) -> Vec<std::thread::JoinHandle<()>> {
    let mut writer_handles = Vec::with_capacity(writer_threads);
    let per_thread_rps = (env.rate_rps / (writer_threads as f64)).max(0.5);
    let interval_us = ((1_000_000.0 / per_thread_rps).round() as u64).max(100);
    for w in 0..writer_threads {
        let env_w = env.clone();
        let probes_w = Arc::clone(probes);
        let start_w = Arc::clone(start_workload_flag);
        let stop_w = Arc::clone(stop_flag);
        let commits_w = Arc::clone(total_writes_committed);
        let errs_w = Arc::clone(total_write_errors);
        writer_handles.push(std::thread::spawn(move || {
            let mut conn_opt = None;
            for attempt in 0..20 {
                match oracle::Connection::connect(
                    &env_w.oracle_owner,
                    &env_w.oracle_owner_password,
                    &env_w.oracle_dsn,
                ) {
                    Ok(c) => {
                        conn_opt = Some(c);
                        break;
                    }
                    Err(e) => {
                        if attempt == 19 {
                            eprintln!(
                                "[scale] writer-{w} Oracle connect failed after retries: {e}"
                            );
                            return;
                        }
                        std::thread::sleep(Duration::from_millis(250 * (attempt + 1)));
                    }
                }
            }
            let conn = conn_opt.expect("Oracle writer connection");

            while !start_w.load(Ordering::Relaxed) && !stop_w.load(Ordering::Relaxed) {
                std::thread::sleep(Duration::from_millis(50));
            }

            let mut step: usize = 0;
            let mut next_tick = Instant::now();
            let step_dur = Duration::from_micros(interval_us);

            while !stop_w.load(Ordering::Relaxed) {
                let now_i = Instant::now();
                if next_tick > now_i {
                    std::thread::sleep(next_tick - now_i);
                }
                next_tick += step_dur;
                if next_tick + Duration::from_millis(500) < Instant::now() {
                    next_tick = Instant::now();
                }
                if stop_w.load(Ordering::Relaxed) {
                    break;
                }

                let tbl_idx = (w + step * writer_threads) % env_w.table_count;
                let op_sel = step % 20;
                step = step.wrapping_add(1);
                let tbl = table_oracle_name(tbl_idx);

                // Only permanent P0 rows (ID 1..=5) carry monotonically increasing PROBE_SEQ
                // so DELETEs on P1 rows never lower SELECT MAX(probe_seq) in Doris raw_v.
                let (pseq, ins_id, del_id) = {
                    let mut g = probes_w[tbl_idx].blocking_lock();
                    if op_sel < 11 {
                        g.next_seq += 1;
                        (Some(g.next_seq), None, None)
                    } else if op_sel < 17 {
                        let id = g.next_insert_id;
                        g.next_insert_id += 1;
                        (None, Some(id), None)
                    } else if g.oldest_delete_id < g.next_insert_id {
                        let id = g.oldest_delete_id;
                        g.oldest_delete_id += 1;
                        (None, None, Some(id))
                    } else {
                        g.next_seq += 1;
                        (Some(g.next_seq), None, None)
                    }
                };

                let write_ms = now_ms();
                let exec_res = if let Some(id) = del_id {
                    conn.execute(
                        &format!("DELETE FROM {tbl} WHERE ID = :1 AND PART_KEY = 'P1'"),
                        &[&id],
                    )
                } else if let Some(id) = ins_id {
                    let val = ((id % 10_000) as f64) + 0.1234;
                    conn.execute(
                        &format!(
                            "INSERT INTO {tbl} (ID, PART_KEY, VAL_NUM, STATUS, PROBE_SEQ, COMMIT_MS) \
                             VALUES (:1, 'P1', :2, 'INS', 0, :3)"
                        ),
                        &[&id, &val, &write_ms],
                    )
                } else {
                    let seq_i64 = pseq.unwrap() as i64;
                    let row_id = (seq_i64 % 5) + 1;
                    let val = ((seq_i64 % 10_000) as f64) + 0.5678;
                    conn.execute(
                        &format!(
                            "UPDATE {tbl} SET VAL_NUM = :1, STATUS = 'UPD', PROBE_SEQ = :2, COMMIT_MS = :3 \
                             WHERE ID = :4 AND PART_KEY = 'P0'"
                        ),
                        &[&val, &seq_i64, &write_ms, &row_id],
                    )
                };

                match exec_res.and_then(|_| conn.commit()) {
                    Ok(_) => {
                        let committed_at = now_ms();
                        commits_w.fetch_add(1, Ordering::Relaxed);
                        if let Some(seq) = pseq {
                            let mut g = probes_w[tbl_idx].blocking_lock();
                            g.pending.push_back((seq, committed_at));
                            while g.pending.len() > 128 {
                                g.pending.pop_front();
                            }
                        }
                    }
                    Err(_) => {
                        let _ = conn.rollback();
                        errs_w.fetch_add(1, Ordering::Relaxed);
                    }
                }
            }
        }));
    }
    writer_handles
}

fn drop_oracle_scale_tables(env: &ScaleEnv) {
    let workers = 4usize.min(env.table_count.max(1));
    let total = env.table_count;
    let mut handles = Vec::with_capacity(workers);
    for w in 0..workers {
        let env = env.clone();
        handles.push(std::thread::spawn(move || {
            let Ok(conn) = oracle::Connection::connect(
                &env.oracle_owner,
                &env.oracle_owner_password,
                &env.oracle_dsn,
            ) else {
                return;
            };
            for idx in (w..total).step_by(workers) {
                let tbl = table_oracle_name(idx);
                let _ = conn.execute(&format!("DROP TRIGGER {tbl}_TRG"), &[]);
                let _ = conn.execute(&format!("DROP SEQUENCE {tbl}_SEQ"), &[]);
                let _ = conn.execute(&format!("DROP TABLE {tbl}_CDC PURGE"), &[]);
                let _ = conn.execute(&format!("DROP TABLE {tbl} PURGE"), &[]);
            }
        }));
    }
    for h in handles {
        let _ = h.join();
    }
}

#[derive(Default)]
struct TableProbeTracker {
    next_seq: u64,
    last_seen_seq: u64,
    next_insert_id: i64,
    oldest_delete_id: i64,
    pending: VecDeque<(u64, i64)>,
}

#[derive(Default)]
struct LagBuckets {
    per_table: BTreeMap<(usize, &'static str), Vec<f64>>,
    overall_ms: Vec<f64>,
    pre_kill_ms: Vec<f64>,
    failover_victim_ms: Vec<f64>,
    failover_survivor_ms: Vec<f64>,
    post_failover_ms: Vec<f64>,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum RunPhase {
    PreKill,
    FailoverWindow,
    PostFailover,
}

#[derive(Default, Clone)]
struct PgStatSnapshot {
    ts: Option<Instant>,
    xact_commit: i64,
    xact_rollback: i64,
    tup_returned: i64,
    tup_fetched: i64,
    tup_writes: i64,
    per_table: BTreeMap<String, (i64, i64)>, // table -> (scans, writes)
}

async fn snapshot_pg_stats(pool: &sqlx::PgPool, schema: &str) -> PgStatSnapshot {
    let mut snap = PgStatSnapshot {
        ts: Some(Instant::now()),
        ..Default::default()
    };
    if let Ok(row) = sqlx::query(
        "SELECT xact_commit, xact_rollback, tup_returned, tup_fetched, \
                (tup_inserted + tup_updated + tup_deleted) AS tup_writes \
         FROM pg_stat_database WHERE datname = current_database()",
    )
    .fetch_one(pool)
    .await
    {
        snap.xact_commit = row.try_get("xact_commit").unwrap_or(0);
        snap.xact_rollback = row.try_get("xact_rollback").unwrap_or(0);
        snap.tup_returned = row.try_get("tup_returned").unwrap_or(0);
        snap.tup_fetched = row.try_get("tup_fetched").unwrap_or(0);
        snap.tup_writes = row.try_get("tup_writes").unwrap_or(0);
    }
    if let Ok(rows) = sqlx::query(
        "SELECT relname, \
                (COALESCE(seq_scan, 0) + COALESCE(idx_scan, 0)) AS total_scans, \
                (COALESCE(n_tup_ins, 0) + COALESCE(n_tup_upd, 0) + COALESCE(n_tup_del, 0)) AS total_writes \
         FROM pg_stat_user_tables WHERE schemaname = $1",
    )
    .bind(schema)
    .fetch_all(pool)
    .await
    {
        for r in rows {
            let name: String = r.try_get("relname").unwrap_or_default();
            let scans: i64 = r.try_get("total_scans").unwrap_or(0);
            let writes: i64 = r.try_get("total_writes").unwrap_or(0);
            snap.per_table.insert(name, (scans, writes));
        }
    }
    snap
}

#[derive(Default)]
struct ProcStats {
    cpu_samples: Vec<f64>,
    rss_mib_samples: Vec<f64>,
}

impl ProcStats {
    fn avg_cpu(&self) -> f64 {
        if self.cpu_samples.is_empty() {
            0.0
        } else {
            self.cpu_samples.iter().sum::<f64>() / (self.cpu_samples.len() as f64)
        }
    }
    fn peak_cpu(&self) -> f64 {
        self.cpu_samples.iter().copied().fold(0.0_f64, f64::max)
    }
    fn avg_rss_mib(&self) -> f64 {
        if self.rss_mib_samples.is_empty() {
            0.0
        } else {
            self.rss_mib_samples.iter().sum::<f64>() / (self.rss_mib_samples.len() as f64)
        }
    }
    fn peak_rss_mib(&self) -> f64 {
        self.rss_mib_samples.iter().copied().fold(0.0_f64, f64::max)
    }
}

#[derive(Default)]
struct ContainerMemSummary {
    samples: usize,
    avg_rss_mib: f64,
    peak_rss_mib: f64,
    effective_limit_mib: f64,
    peak_effective_pct: f64,
    peak_cpu_pct: f64,
}

fn parse_docker_stats_jsonl(
    path: &Path,
) -> (
    BTreeMap<String, ContainerMemSummary>,
    Option<f64>,
    Option<f64>,
) {
    let mut per_ctr: BTreeMap<String, (Vec<f64>, f64, f64, f64)> = BTreeMap::new();
    let mut vm_total_mib: Option<f64> = None;
    let mut vm_min_avail_mib: Option<f64> = None;

    let Ok(raw) = std::fs::read_to_string(path) else {
        return (BTreeMap::new(), None, None);
    };
    for line in raw.lines() {
        let Ok(v) = serde_json::from_str::<Value>(line) else {
            continue;
        };
        if let Some(t) = v.get("vm_total_mib").and_then(Value::as_f64) {
            vm_total_mib = Some(t);
        }
        if let Some(a) = v.get("vm_avail_mib").and_then(Value::as_f64) {
            vm_min_avail_mib = Some(match vm_min_avail_mib {
                Some(prev) => prev.min(a),
                None => a,
            });
        }
        if let Some(obj) = v.get("containers").and_then(Value::as_object) {
            for (name, c) in obj {
                let rss = c.get("rss_mib").and_then(Value::as_f64).unwrap_or(0.0);
                let lim = c
                    .get("effective_limit_mib")
                    .and_then(Value::as_f64)
                    .unwrap_or(0.0);
                let pct = c
                    .get("effective_mem_pct")
                    .and_then(Value::as_f64)
                    .unwrap_or(0.0);
                let cpu = c.get("cpu_pct").and_then(Value::as_f64).unwrap_or(0.0);
                let entry = per_ctr
                    .entry(name.clone())
                    .or_insert_with(|| (Vec::new(), lim, 0.0, 0.0));
                entry.0.push(rss);
                if lim > 0.0 {
                    entry.1 = lim;
                }
                entry.2 = entry.2.max(pct);
                entry.3 = entry.3.max(cpu);
            }
        }
    }

    let mut out = BTreeMap::new();
    for (name, (rss_vec, lim, peak_pct, peak_cpu)) in per_ctr {
        let n = rss_vec.len();
        let avg = if n == 0 {
            0.0
        } else {
            rss_vec.iter().sum::<f64>() / (n as f64)
        };
        let peak = rss_vec.iter().copied().fold(0.0_f64, f64::max);
        out.insert(
            name,
            ContainerMemSummary {
                samples: n,
                avg_rss_mib: avg,
                peak_rss_mib: peak,
                effective_limit_mib: lim,
                peak_effective_pct: peak_pct,
                peak_cpu_pct: peak_cpu,
            },
        );
    }
    (out, vm_total_mib, vm_min_avail_mib)
}

async fn fetch_active_table_leases(
    client: &reqwest::Client,
    server_url: &str,
    token: &str,
) -> HashMap<String, String> {
    let mut out = HashMap::new();
    let Ok(resp) = client
        .get(format!("{server_url}/api/v1/jobs"))
        .bearer_auth(token)
        .send()
        .await
    else {
        return out;
    };
    let Ok(body) = resp.json::<Value>().await else {
        return out;
    };
    if let Some(leases) = body.get("leases").and_then(Value::as_array) {
        for l in leases {
            let active = l.get("active").and_then(Value::as_bool).unwrap_or(false);
            let key = l.get("key").and_then(Value::as_str).unwrap_or("");
            let owner = l.get("owner").and_then(Value::as_str).unwrap_or("");
            let suffix = key.rsplit(':').next().unwrap_or(key);
            if active
                && !key.starts_with("work:")
                && !key.starts_with("slot:")
                && !key.starts_with("leader:")
                && !key.starts_with("write_gate:")
                && suffix.starts_with("sc_t")
                && !owner.is_empty()
            {
                out.insert(suffix.to_string(), owner.to_string());
            }
        }
    }
    out
}

fn fmt_latency_row(label: &str, summary: Option<LatencySummary>) -> String {
    match summary {
        Some(s) => format!(
            "| {label} | {} | {:.2} s | {:.2} s | {:.2} s | {:.2} s | {:.2} s |",
            s.count,
            s.p50 / 1000.0,
            s.p95 / 1000.0,
            s.p99 / 1000.0,
            s.max / 1000.0,
            s.mean / 1000.0
        ),
        None => format!("| {label} | 0 | - | - | - | - | - |"),
    }
}

#[tokio::test]
async fn scale_300_tables_benchmark() {
    let Some(env) = load_scale_env() else {
        eprintln!(
            "[scale] DSE_IT_SCALE_RUN != 1; skipping scale benchmark (run via scripts/systest.sh --scale)"
        );
        return;
    };

    #[allow(deprecated)]
    let _ = rustls::crypto::ring::default_provider().install_default();

    let (server_bin, worker_bin, cli_bin) = build_real_binaries_once();
    let tag = format!(
        "{:x}_{}",
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default()
            .as_secs()
            & 0xfffff,
        std::process::id()
    );
    let pg_schema = format!("dse_it_scale_{tag}");
    let doris_log_db = format!("dse_scale_{tag}_log");
    let doris_raw_db = format!("dse_scale_{tag}_raw");
    let doris_raw_v_db = format!("dse_scale_{tag}_v");
    let admin_password = format!("ScaleAdmin!{tag}");

    eprintln!(
        "[scale] starting: tables={}, rate={:.0} rows/s, duration={}s, workers={}, kill_at={}s, schema={pg_schema}",
        env.table_count, env.rate_rps, env.duration_secs, env.worker_count, env.kill_at_secs
    );

    // 1. Create throwaway PG schema & Doris DBs
    let pg_pool = PgPoolOptions::new()
        .max_connections(6)
        .connect(&env.pg_url)
        .await
        .expect("connect PG");
    sqlx::query(&format!("CREATE SCHEMA \"{pg_schema}\""))
        .execute(&pg_pool)
        .await
        .expect("create PG scale schema");

    let doris_opts = OptsBuilder::default()
        .prefer_socket(false)
        .ip_or_hostname(&env.doris_host)
        .tcp_port(env.doris_port)
        .user(Some(&env.doris_user))
        .pass((!env.doris_password.is_empty()).then_some(&env.doris_password));
    let doris_pool = DorisPool::new(doris_opts);
    {
        let mut conn = doris_pool.get_conn().await.expect("connect Doris");
        for db in [&doris_log_db, &doris_raw_db, &doris_raw_v_db] {
            conn.query_drop(format!("CREATE DATABASE IF NOT EXISTS `{db}`"))
                .await
                .unwrap_or_else(|e| panic!("CREATE DATABASE {db}: {e}"));
        }
    }

    // 2. Create 300 CDC tables in the throwaway Oracle schema
    eprintln!("[scale] creating {} Oracle CDC tables...", env.table_count);
    let env_for_ddl = env.clone();
    let oracle_ddl_dur =
        tokio::task::spawn_blocking(move || create_oracle_scale_tables(&env_for_ddl))
            .await
            .expect("join Oracle DDL");
    eprintln!(
        "[scale] created {} Oracle CDC tables + triggers + seed rows in {:.1}s",
        env.table_count,
        oracle_ddl_dur.as_secs_f64()
    );

    // 3. Start real dse-server
    let server_port = pick_free_port();
    let server_bind = format!("127.0.0.1:{server_port}");
    let server_url = format!("http://{server_bind}");
    let server_log = std::env::temp_dir().join(format!("dse-scale-{tag}-server.log"));
    let server_log_file = File::create(&server_log).expect("create server log");
    let server_log_err = server_log_file.try_clone().expect("clone server log");

    let mut server_cmd = Command::new(&server_bin);
    server_cmd
        .args([
            "--bind",
            &server_bind,
            "--store-mode",
            "pg",
            "--pg-url",
            &env.pg_url,
            "--pg-schema",
            &pg_schema,
            "--bootstrap-admin",
            "admin",
            "--bootstrap-admin-password",
            &admin_password,
        ])
        .env("DSE_DORIS_MYSQL_HOST", &env.doris_host)
        .env("DSE_DORIS_MYSQL_PORT", env.doris_port.to_string())
        .env("DSE_DORIS_USER", &env.doris_user)
        .env("DSE_DORIS_PASSWORD", &env.doris_password)
        .env("DSE_DORIS_LOG_DB", &doris_log_db)
        .env("DSE_DORIS_RAW_DB", &doris_raw_db)
        .env("DSE_DORIS_RAW_V_DB", &doris_raw_v_db)
        .env("DSE_DORIS_REPLICATION_NUM", "1")
        .env("DSE_DORIS_BUCKETS", "1")
        .env("DSE_ORACLE_PASSWORD", &env.oracle_password)
        .env("RUST_LOG", "warn,dse_server=warn")
        .stdout(Stdio::from(server_log_file))
        .stderr(Stdio::from(server_log_err));
    if let Some(ref be) = env.doris_be_host {
        server_cmd.env("DSE_DORIS_BE_HOST", be);
    }
    let mut server_child = ManagedChild::new(
        "dse-server",
        server_cmd.spawn().expect("spawn dse-server"),
        server_log.clone(),
    );

    assert!(
        wait_http_200(&format!("{server_url}/healthz"), Duration::from_secs(30)).await,
        "dse-server failed to become healthy"
    );
    let admin_token = login_and_create_admin_token(&server_url, "admin", &admin_password).await;

    // 4. Start N real dse-worker processes with scale-safe tunables
    // Ensure surviving (worker_count - 1) workers can hold 100% of table_count streams after SIGKILL.
    let survivors = (env.worker_count - 1).max(1);
    let reader_concurrency = (env.table_count.div_ceil(survivors) + 24).max(32);
    let mut worker_children: Vec<ManagedChild> = Vec::with_capacity(env.worker_count);
    let mut worker_ids: Vec<String> = Vec::with_capacity(env.worker_count);

    let mut timing_endpoints = Vec::new();
    let mut timing_snapshots = std::collections::BTreeMap::new();
    for idx in 1..=env.worker_count {
        let wid = format!("scale-worker-{idx}");
        let wport = pick_free_port();
        let wbind = format!("127.0.0.1:{wport}");
        let wlog = std::env::temp_dir().join(format!("dse-scale-{tag}-{wid}.log"));
        let wlog_out = File::create(&wlog).expect("create worker log");
        let wlog_err = wlog_out.try_clone().expect("clone worker log");

        let mut cmd = Command::new(&worker_bin);
        cmd.env("DSE_WORKER_ID", &wid)
            .env("DSE_WORKER_HEALTH_BIND", &wbind)
            .env("DSE_COORD_MODE", "pg")
            .env("DSE_STATE_STORE_MODE", "pg")
            .env("DSE_PG_URL", &env.pg_url)
            .env("DSE_PG_SCHEMA", &pg_schema)
            .env_remove("DSE_PG_MAX_CONNECTIONS")
            .env(
                "DSE_WORKER_READER_CONCURRENCY",
                reader_concurrency.to_string(),
            )
            .env("DSE_WORKER_ORACLE_CONCURRENCY_LIMIT", "8")
            .env(
                "DSE_WORKER_DORIS_CONCURRENCY_LIMIT",
                env.doris_cap.to_string(),
            )
            .env("DSE_WORKER_LEASE_TTL_SECS", "24")
            .env("DSE_WORKER_LEASE_RENEW_INTERVAL_SECS", "8")
            .env("DSE_WORKER_POLL_INTERVAL_MS", "2000")
            .env("DSE_PIPELINE_POLL_INTERVAL_MS", "5000")
            .env(
                "DSE_PIPELINE_ADAPTIVE_FLUSH",
                env.adaptive_flush.to_string(),
            )
            .env("DSE_PIPELINE_MAX_WAIT_MS", "1000")
            .env("DSE_PIPELINE_CONTROL_POLL_MS", "5000")
            .env("DSE_PIPELINE_CHECKPOINT_INTERVAL_SECS", "5")
            .env("DSE_WORKER_SHUTDOWN_DEADLINE_SECS", "20")
            .env("DSE_DORIS_MYSQL_HOST", &env.doris_host)
            .env("DSE_DORIS_MYSQL_PORT", env.doris_port.to_string())
            .env("DSE_DORIS_USER", &env.doris_user)
            .env("DSE_DORIS_PASSWORD", &env.doris_password)
            .env("DSE_DORIS_LOG_DB", &doris_log_db)
            .env("DSE_DORIS_RAW_DB", &doris_raw_db)
            .env("DSE_DORIS_RAW_V_DB", &doris_raw_v_db)
            .env("DSE_DORIS_REPLICATION_NUM", "1")
            .env("DSE_DORIS_BUCKETS", "1")
            .env("DSE_ORACLE_PASSWORD", &env.oracle_password)
            .env("RUST_LOG", "warn,dse_worker=warn")
            .stdout(Stdio::from(wlog_out))
            .stderr(Stdio::from(wlog_err));
        if let Some(ref be) = env.doris_be_host {
            cmd.env("DSE_DORIS_BE_HOST", be);
        }
        let child = ManagedChild::new(&wid, cmd.spawn().expect("spawn dse-worker"), wlog);
        assert!(
            wait_http_200(&format!("http://{wbind}/readyz"), Duration::from_secs(30)).await,
            "{wid} failed to become ready"
        );
        timing_endpoints.push(format!("http://{wbind}/metrics"));
        worker_ids.push(wid);
        worker_children.push(child);
    }
    eprintln!(
        "[scale] started dse-server + {} workers (reader_concurrency={reader_concurrency}/worker)",
        env.worker_count
    );

    // 5. Register 1 source + N tables + N cdc_stream schedules via real `dse config import --yes`
    let mut tables_json = Vec::with_capacity(env.table_count);
    let mut schedules_json = Vec::with_capacity(env.table_count);
    for idx in 0..env.table_count {
        let logical = table_logical_name(idx);
        let ora_tbl = table_oracle_name(idx);
        tables_json.push(json!({
            "name": logical,
            "source": "ora_scale",
            "mode": "cdc",
            "src_table": format!("{}.{ora_tbl}", env.oracle_owner),
            "cdc_table": format!("{}.{ora_tbl}_CDC", env.oracle_owner),
            "uk_cols": ["ID", "PART_KEY"],
            "seq_column": null,
            "group_commit": "off",
            "two_phase_commit": false,
            "paused": false,
            "source_columns": ["VAL_NUM", "STATUS", "PROBE_SEQ", "COMMIT_MS"],
            "meta_columns": {},
            "meta_columns_version": 1
        }));
        schedules_json.push(json!({
            "name": format!("cdc_{logical}"),
            "sync_table": logical,
            "job_kind": "cdc_stream",
            "cron": "0 0 1 1 *",
            "timezone": "UTC",
            "misfire_policy": "skip",
            "overlap_policy": "skip",
            "paused": false,
            "params": null
        }));
    }
    let config_bundle = json!({
        "sources": [{
            "name": "ora_scale",
            "kind": "oracle",
            "source_group": null,
            "dsn": env.oracle_dsn,
            "username": env.oracle_user,
            "secret_ref": "env:DSE_ORACLE_PASSWORD",
            "timezone": "UTC",
            "change_probe": false,
            "enabled": true
        }],
        "tables": tables_json,
        "schedules": schedules_json
    });
    let cfg_path = std::env::temp_dir().join(format!("dse-scale-{tag}-config.json"));
    std::fs::write(
        &cfg_path,
        serde_json::to_vec_pretty(&config_bundle).expect("serialize config bundle"),
    )
    .expect("write config bundle");

    let import_start = Instant::now();
    let import_out = run_dse_cli_async(
        &cli_bin,
        &server_url,
        &admin_token,
        &[
            "config".into(),
            "import".into(),
            cfg_path.to_string_lossy().into_owned(),
            "--yes".into(),
        ],
    )
    .await;
    let _ = std::fs::remove_file(&cfg_path);
    assert!(
        import_out.status.success(),
        "dse config import failed: stdout={} stderr={}",
        String::from_utf8_lossy(&import_out.stdout),
        String::from_utf8_lossy(&import_out.stderr)
    );
    let config_import_dur = import_start.elapsed();
    eprintln!(
        "[scale] dse config import ({} tables + schedules) completed in {:.1}s",
        env.table_count,
        config_import_dur.as_secs_f64()
    );

    // 6. Bootstrap all tables via real `dse tables bootstrap <name>` (bounded concurrency = 8)
    let mut guard_tripped: Option<String> = check_memory_guard(&env);
    let bootstrap_start = Instant::now();
    let mut bootstrapped_ok = 0usize;
    let mut bootstrap_errors = 0usize;
    if guard_tripped.is_none() {
        let sem = Arc::new(Semaphore::new(
            std::env::var("DSE_IT_SCALE_CLI_CONCURRENCY")
                .map_or(8, |v| {
                    v.parse::<usize>()
                        .expect("DSE_IT_SCALE_CLI_CONCURRENCY must be positive")
                })
                .max(1),
        ));
        let mut set = tokio::task::JoinSet::new();
        for idx in 0..env.table_count {
            if idx % 25 == 0
                && let Some(reason) = check_memory_guard(&env)
            {
                guard_tripped = Some(reason);
                break;
            }
            let permit = Arc::clone(&sem).acquire_owned().await.unwrap();
            let cli = cli_bin.clone();
            let url = server_url.clone();
            let tok = admin_token.clone();
            let tbl = table_logical_name(idx);
            set.spawn(async move {
                let _p = permit;
                let out = run_dse_cli_async(
                    &cli,
                    &url,
                    &tok,
                    &["tables".into(), "bootstrap".into(), tbl.clone()],
                )
                .await;
                (tbl, out)
            });
        }
        while let Some(res) = set.join_next().await {
            let (tbl, out) = res.expect("bootstrap task panicked");
            if out.status.success() {
                bootstrapped_ok += 1;
            } else {
                bootstrap_errors += 1;
                if bootstrap_errors <= 5 {
                    eprintln!(
                        "[scale] bootstrap failed for {tbl}: {}",
                        String::from_utf8_lossy(&out.stderr).trim()
                    );
                }
            }
        }
    }
    let bootstrap_dur = bootstrap_start.elapsed();
    eprintln!(
        "[scale] bootstrapped {bootstrapped_ok}/{} tables (errors={bootstrap_errors}) in {:.1}s",
        env.table_count,
        bootstrap_dur.as_secs_f64()
    );

    // 7. Pre-connect 4 long-lived Oracle workload writer sessions BEFORE triggering CDC streams,
    // so they already hold connections and never race with the CDC startup burst.
    let writer_threads = 4usize.min(env.table_count.max(1));
    let probes: Arc<Vec<Mutex<TableProbeTracker>>> = Arc::new(
        (0..env.table_count)
            .map(|_| {
                Mutex::new(TableProbeTracker {
                    next_seq: 0,
                    last_seen_seq: 0,
                    next_insert_id: 100,
                    oldest_delete_id: 100,
                    pending: VecDeque::new(),
                })
            })
            .collect(),
    );
    let lag_buckets = Arc::new(Mutex::new(LagBuckets::default()));
    let phase_state = Arc::new(Mutex::new((RunPhase::PreKill, HashSet::<usize>::new())));
    let start_workload_flag = Arc::new(AtomicBool::new(false));
    let stop_flag = Arc::new(AtomicBool::new(false));
    let total_writes_committed = Arc::new(AtomicU64::new(0));
    let total_write_errors = Arc::new(AtomicU64::new(0));

    let writer_handles = if guard_tripped.is_none() && bootstrap_errors == 0 {
        let handles = spawn_scale_writers(
            &env,
            writer_threads,
            &probes,
            &start_workload_flag,
            &stop_flag,
            &total_writes_committed,
            &total_write_errors,
        );
        tokio::time::sleep(Duration::from_millis(400)).await;
        handles
    } else {
        Vec::new()
    };

    // 8. Trigger all cdc_stream schedules via real `dse schedules run-now`
    let trigger_start = Instant::now();
    let mut triggered_ok = 0usize;
    if guard_tripped.is_none() && bootstrap_errors == 0 {
        let sem = Arc::new(Semaphore::new(
            std::env::var("DSE_IT_SCALE_CLI_CONCURRENCY")
                .map_or(8, |v| {
                    v.parse::<usize>()
                        .expect("DSE_IT_SCALE_CLI_CONCURRENCY must be positive")
                })
                .max(1),
        ));
        let mut set = tokio::task::JoinSet::new();
        for idx in 0..env.table_count {
            let permit = Arc::clone(&sem).acquire_owned().await.unwrap();
            let cli = cli_bin.clone();
            let url = server_url.clone();
            let tok = admin_token.clone();
            let sched = format!("cdc_{}", table_logical_name(idx));
            set.spawn(async move {
                let _p = permit;
                let out = run_dse_cli_async(
                    &cli,
                    &url,
                    &tok,
                    &["schedules".into(), "run-now".into(), sched],
                )
                .await;
                out.status.success()
            });
        }
        while let Some(res) = set.join_next().await {
            if res.unwrap_or(false) {
                triggered_ok += 1;
            }
        }
    }
    eprintln!(
        "[scale] triggered {triggered_ok}/{} cdc_stream schedules in {:.1}s",
        env.table_count,
        trigger_start.elapsed().as_secs_f64()
    );

    // 8. Wait until all streams acquire active table leases across workers
    let api_client = reqwest::Client::builder()
        .timeout(Duration::from_secs(10))
        .build()
        .expect("api reqwest client");
    let stream_ready_start = Instant::now();
    let mut initial_leases: HashMap<String, String> = HashMap::new();
    if guard_tripped.is_none() && bootstrap_errors == 0 {
        let ready_timeout = Duration::from_secs((env.table_count as u64).clamp(90, 300));
        let deadline = Instant::now() + ready_timeout;
        loop {
            if let Some(reason) = check_memory_guard(&env) {
                guard_tripped = Some(reason);
                break;
            }
            initial_leases =
                fetch_active_table_leases(&api_client, &server_url, &admin_token).await;
            if initial_leases.len() >= env.table_count {
                break;
            }
            if Instant::now() >= deadline {
                eprintln!(
                    "[scale] WARNING: only {}/{} table leases active after {:.0}s",
                    initial_leases.len(),
                    env.table_count,
                    ready_timeout.as_secs_f64()
                );
                break;
            }
            tokio::time::sleep(Duration::from_secs(2)).await;
        }
    }
    let stream_startup_dur = stream_ready_start.elapsed();
    let mut initial_dist: BTreeMap<String, usize> = BTreeMap::new();
    for owner in initial_leases.values() {
        *initial_dist.entry(owner.clone()).or_default() += 1;
    }
    eprintln!(
        "[scale] {}/{} active stream leases acquired in {:.1}s; distribution={:?}",
        initial_leases.len(),
        env.table_count,
        stream_startup_dur.as_secs_f64(),
        initial_dist
    );

    // 9. Steady-state mixed workload + lag poller + worker CPU/RSS sampler + PG QPS + mid-run SIGKILL
    let pg_snap_start = snapshot_pg_stats(&pg_pool, &pg_schema).await;
    let mut pg_snap_kill = pg_snap_start.clone();

    let clk_tck = detect_clk_tck();
    let mut proc_stats: BTreeMap<String, ProcStats> = BTreeMap::new();
    let mut prev_cpu: HashMap<String, (u64, Instant)> = HashMap::new();
    let killed_worker_id = worker_ids[0].clone();
    let mut killed_victim_table_count = 0usize;
    let mut failover_takeover_secs: Option<f64> = None;
    let mut post_failover_dist: BTreeMap<String, usize> = BTreeMap::new();
    let mut workload_elapsed = Duration::ZERO;

    if guard_tripped.is_none() && !initial_leases.is_empty() {
        start_workload_flag.store(true, Ordering::Relaxed);

        // 9b. Spawn continuous Doris `raw_v` lag poller (concurrency = 6)
        let poller_handle = {
            let pool = doris_pool.clone();
            let raw_v_db = doris_raw_v_db.clone();
            let probes_p = Arc::clone(&probes);
            let buckets_p = Arc::clone(&lag_buckets);
            let phase_p = Arc::clone(&phase_state);
            let stop_p = Arc::clone(&stop_flag);
            let n_tables = env.table_count;
            tokio::spawn(async move {
                let sem = Arc::new(Semaphore::new(6));
                while !stop_p.load(Ordering::Relaxed) {
                    let round_start = Instant::now();
                    let mut set = tokio::task::JoinSet::new();
                    for idx in 0..n_tables {
                        if stop_p.load(Ordering::Relaxed) {
                            break;
                        }
                        let has_pending = {
                            let g = probes_p[idx].lock().await;
                            !g.pending.is_empty()
                        };
                        if !has_pending {
                            continue;
                        }
                        let permit = Arc::clone(&sem).acquire_owned().await.unwrap();
                        let pool_c = pool.clone();
                        let db_c = raw_v_db.clone();
                        set.spawn(async move {
                            let _p = permit;
                            let tbl = table_logical_name(idx);
                            let sql = format!("SELECT MAX(probe_seq) FROM `{db_c}`.`{tbl}`");
                            let Ok(mut conn) = pool_c.get_conn().await else {
                                return (idx, None);
                            };
                            let val: Option<Option<i64>> =
                                conn.query_first(sql).await.ok().flatten();
                            let observed_at = now_ms();
                            (
                                idx,
                                val.flatten()
                                    .and_then(|v| u64::try_from(v).ok())
                                    .map(|s| (s, observed_at)),
                            )
                        });
                    }
                    let mut newly_recorded: Vec<(usize, f64)> = Vec::new();
                    while let Some(res) = set.join_next().await {
                        if let Ok((idx, Some((vis_seq, obs_ms)))) = res {
                            let mut g = probes_p[idx].lock().await;
                            if vis_seq > g.last_seen_seq {
                                g.last_seen_seq = vis_seq;
                                while let Some(&(pseq, commit_ms)) = g.pending.front() {
                                    if pseq <= vis_seq {
                                        g.pending.pop_front();
                                        let lag = (obs_ms - commit_ms).max(0) as f64;
                                        newly_recorded.push((idx, lag));
                                    } else {
                                        break;
                                    }
                                }
                            }
                        }
                    }
                    if !newly_recorded.is_empty() {
                        let (phase, victims) = {
                            let g = phase_p.lock().await;
                            (g.0, g.1.clone())
                        };
                        let mut b = buckets_p.lock().await;
                        for (idx, lag_ms) in newly_recorded {
                            b.overall_ms.push(lag_ms);
                            let window = match phase {
                                RunPhase::PreKill => "pre-kill",
                                RunPhase::FailoverWindow => "failover",
                                RunPhase::PostFailover => "post-failover",
                            };
                            b.per_table.entry((idx, window)).or_default().push(lag_ms);
                            match phase {
                                RunPhase::PreKill => b.pre_kill_ms.push(lag_ms),
                                RunPhase::FailoverWindow => {
                                    if victims.contains(&idx) {
                                        b.failover_victim_ms.push(lag_ms);
                                    } else {
                                        b.failover_survivor_ms.push(lag_ms);
                                    }
                                }
                                RunPhase::PostFailover => b.post_failover_ms.push(lag_ms),
                            }
                        }
                    }
                    let elapsed = round_start.elapsed();
                    if elapsed < Duration::from_millis(500) {
                        tokio::time::sleep(Duration::from_millis(500) - elapsed).await;
                    }
                }
            })
        };

        // 9c. Main loop: monitor memory guard, sample worker/server CPU% + RSS, trigger mid-run SIGKILL
        let workload_start = Instant::now();
        let workload_deadline = workload_start + Duration::from_secs(env.duration_secs);
        let mut kill_done = false;
        let mut kill_instant: Option<Instant> = None;
        let mut victim_table_names: HashSet<String> = HashSet::new();
        let mut failover_end_at: Option<Instant> = None;
        let mut last_progress_log = Instant::now();

        while Instant::now() < workload_deadline {
            if let Some(reason) = check_memory_guard(&env) {
                eprintln!("[scale] MEMORY GUARD TRIPPED during workload: {reason}");
                guard_tripped = Some(reason);
                break;
            }

            // Sample /proc/<pid> CPU% and RSS for dse-server and every live worker
            let mut targets: Vec<(String, u32)> = Vec::new();
            if let Some(pid) = server_child.pid() {
                targets.push(("dse-server".into(), pid));
            }
            for (wid, wc) in worker_ids.iter().zip(worker_children.iter()) {
                if let Some(pid) = wc.pid() {
                    targets.push((wid.clone(), pid));
                }
            }
            for (label, pid) in targets {
                let entry = proc_stats.entry(label.clone()).or_default();
                if let Ok(status_s) = std::fs::read_to_string(format!("/proc/{pid}/status"))
                    && let Some(rss_kib) = parse_proc_status_rss_kib(&status_s)
                {
                    entry.rss_mib_samples.push((rss_kib as f64) / 1024.0);
                }
                if let Ok(stat_s) = std::fs::read_to_string(format!("/proc/{pid}/stat"))
                    && let Some(ticks) = parse_proc_stat_cpu_ticks(&stat_s)
                {
                    let now_i = Instant::now();
                    if let Some((prev_ticks, prev_t)) =
                        prev_cpu.insert(label.clone(), (ticks, now_i))
                    {
                        let dt = now_i.duration_since(prev_t).as_secs_f64();
                        if dt > 0.05 && ticks >= prev_ticks {
                            let cpu_pct = ((ticks - prev_ticks) as f64 / clk_tck) / dt * 100.0;
                            entry.cpu_samples.push(cpu_pct);
                        }
                    }
                }
            }

            for endpoint in &timing_endpoints {
                if let Ok(response) = reqwest::Client::new()
                    .get(endpoint)
                    .timeout(Duration::from_secs(1))
                    .send()
                    .await
                    && let Ok(body) = response.text().await
                {
                    timing_snapshots.insert(endpoint.clone(), body);
                }
            }

            // Mid-run SIGKILL of worker-1 at kill_at_secs
            if !kill_done && workload_start.elapsed() >= Duration::from_secs(env.kill_at_secs) {
                kill_done = true;
                pg_snap_kill = snapshot_pg_stats(&pg_pool, &pg_schema).await;
                let pre_kill_leases =
                    fetch_active_table_leases(&api_client, &server_url, &admin_token).await;
                let mut victim_indices = HashSet::new();
                for (tname, owner) in &pre_kill_leases {
                    if owner == &killed_worker_id {
                        victim_table_names.insert(tname.clone());
                        if let Some(num) = tname
                            .strip_prefix("sc_t")
                            .and_then(|s| s.parse::<usize>().ok())
                        {
                            victim_indices.insert(num);
                        }
                    }
                }
                killed_victim_table_count = victim_table_names.len();
                {
                    let mut p = phase_state.lock().await;
                    *p = (RunPhase::FailoverWindow, victim_indices);
                }
                eprintln!(
                    "[scale] t={:.0}s: SIGKILL {} (owned {killed_victim_table_count} tables)",
                    workload_start.elapsed().as_secs_f64(),
                    killed_worker_id
                );
                worker_children[0].sigkill();
                kill_instant = Some(Instant::now());
            }

            // Track failover lease takeover & transition to PostFailover steady-state
            if let Some(k_inst) = kill_instant {
                if failover_takeover_secs.is_none() {
                    let cur_leases =
                        fetch_active_table_leases(&api_client, &server_url, &admin_token).await;
                    let reclaimed = victim_table_names
                        .iter()
                        .filter(|t| {
                            cur_leases
                                .get(*t)
                                .is_some_and(|owner| owner != &killed_worker_id)
                        })
                        .count();
                    let target_reclaimed =
                        ((killed_victim_table_count as f64) * 0.98).ceil() as usize;
                    if killed_victim_table_count == 0
                        || reclaimed >= target_reclaimed
                        || k_inst.elapsed() >= Duration::from_secs(90)
                    {
                        let dt = k_inst.elapsed().as_secs_f64();
                        failover_takeover_secs = Some(dt);
                        post_failover_dist.clear();
                        for owner in cur_leases.values() {
                            *post_failover_dist.entry(owner.clone()).or_default() += 1;
                        }
                        eprintln!(
                            "[scale] failover lease takeover: {reclaimed}/{killed_victim_table_count} victim tables reclaimed in {:.1}s; dist={:?}",
                            dt, post_failover_dist
                        );
                        failover_end_at = Some(Instant::now() + Duration::from_secs(30));
                    }
                } else if let Some(end_at) = failover_end_at
                    && Instant::now() >= end_at
                {
                    let mut p = phase_state.lock().await;
                    if p.0 == RunPhase::FailoverWindow {
                        p.0 = RunPhase::PostFailover;
                        eprintln!(
                            "[scale] t={:.0}s: entering PostFailover steady-state (2 surviving workers)",
                            workload_start.elapsed().as_secs_f64()
                        );
                    }
                }
            }

            if last_progress_log.elapsed() >= Duration::from_secs(30) {
                last_progress_log = Instant::now();
                let commits = total_writes_committed.load(Ordering::Relaxed);
                let errs = total_write_errors.load(Ordering::Relaxed);
                let b = lag_buckets.lock().await;
                let p50_s = summarize_latencies(&b.overall_ms)
                    .map(|s| s.p50 / 1000.0)
                    .unwrap_or(0.0);
                let p95_s = summarize_latencies(&b.overall_ms)
                    .map(|s| s.p95 / 1000.0)
                    .unwrap_or(0.0);
                eprintln!(
                    "[scale] progress t={:.0}s/{}s: commits={commits} (errs={errs}), lag_samples={}, p50={p50_s:.2}s, p95={p95_s:.2}s",
                    workload_start.elapsed().as_secs_f64(),
                    env.duration_secs,
                    b.overall_ms.len()
                );
            }

            tokio::time::sleep(Duration::from_secs(2)).await;
        }

        workload_elapsed = workload_start.elapsed();
        stop_flag.store(true, Ordering::Relaxed);
        let _ = poller_handle.await;
    }
    stop_flag.store(true, Ordering::Relaxed);
    for h in writer_handles {
        let _ = h.join();
    }

    let pg_snap_end = snapshot_pg_stats(&pg_pool, &pg_schema).await;

    // 10. Brief final convergence check (skip if memory guard tripped)
    let mut converged_tables = 0usize;
    let mut checked_tables = 0usize;
    if guard_tripped.is_none() && !initial_leases.is_empty() {
        let conv_deadline = Instant::now() + Duration::from_secs(30);
        let sample_step = (env.table_count / 60).max(1);
        let sample_indices: Vec<usize> = (0..env.table_count).step_by(sample_step).collect();
        checked_tables = sample_indices.len();
        loop {
            if check_memory_guard(&env).is_some() || Instant::now() >= conv_deadline {
                break;
            }
            let mut ok = 0usize;
            for &idx in &sample_indices {
                let target_seq = probes[idx].lock().await.next_seq;
                let tbl = table_logical_name(idx);
                if let Ok(mut conn) = doris_pool.get_conn().await {
                    let sql = format!("SELECT MAX(probe_seq) FROM `{doris_raw_v_db}`.`{tbl}`");
                    let vis: u64 = conn
                        .query_first::<Option<i64>, _>(sql)
                        .await
                        .ok()
                        .flatten()
                        .flatten()
                        .and_then(|v| u64::try_from(v).ok())
                        .unwrap_or(0);
                    if vis >= target_seq {
                        ok += 1;
                    }
                }
            }
            converged_tables = ok;
            if ok == checked_tables {
                break;
            }
            tokio::time::sleep(Duration::from_secs(2)).await;
        }
    }

    // Preserve diagnostics before ManagedChild removes its temporary log.
    let diagnostics = PathBuf::from("/src/target/scale").join(&tag);
    if std::fs::create_dir_all(&diagnostics).is_ok() {
        for child in &worker_children {
            let _ = std::fs::copy(
                &child.log_path,
                diagnostics.join(format!("{}.log", child.label)),
            );
        }
    }
    // 11. Persist measurements before teardown so a failed cleanup cannot lose the run.
    let buckets = lag_buckets.lock().await;
    let total_commits = total_writes_committed.load(Ordering::Relaxed);
    let total_errs = total_write_errors.load(Ordering::Relaxed);
    let achieved_rps = if workload_elapsed.as_secs_f64() > 0.0 {
        (total_commits as f64) / workload_elapsed.as_secs_f64()
    } else {
        0.0
    };

    let pg_elapsed = pg_snap_end
        .ts
        .zip(pg_snap_start.ts)
        .map(|(e, s)| e.duration_since(s).as_secs_f64())
        .unwrap_or(0.0)
        .max(1e-6);
    let pg_total_xact = (pg_snap_end.xact_commit - pg_snap_start.xact_commit).max(0)
        + (pg_snap_end.xact_rollback - pg_snap_start.xact_rollback).max(0);
    let pg_tps = (pg_total_xact as f64) / pg_elapsed;
    let pg_writes_ps =
        ((pg_snap_end.tup_writes - pg_snap_start.tup_writes).max(0) as f64) / pg_elapsed;

    let pre_pg_elapsed = pg_snap_kill
        .ts
        .zip(pg_snap_start.ts)
        .map(|(e, s)| e.duration_since(s).as_secs_f64())
        .unwrap_or(0.0);
    let pre_pg_tps = if pre_pg_elapsed > 1.0 {
        let x = (pg_snap_kill.xact_commit - pg_snap_start.xact_commit).max(0)
            + (pg_snap_kill.xact_rollback - pg_snap_start.xact_rollback).max(0);
        Some((x as f64) / pre_pg_elapsed)
    } else {
        None
    };

    let (docker_mem, vm_total_mib, vm_min_avail_mib) = match &env.scale_dir {
        Some(dir) => parse_docker_stats_jsonl(&dir.join("docker-stats.jsonl")),
        None => (BTreeMap::new(), None, None),
    };

    let mut md = String::new();
    let _ = writeln!(
        md,
        "# DSE Scale Test Report ({} CDC Tables)\n",
        env.table_count
    );
    let _ = writeln!(md, "## Run Configuration & Lifecycle\n");
    let _ = writeln!(md, "| Metric | Value |");
    let _ = writeln!(md, "| --- | --- |");
    let _ = writeln!(md, "| Per-worker Doris cap | {} |", env.doris_cap);
    let _ = writeln!(md, "| Adaptive CDC flush | {} |", env.adaptive_flush);
    let _ = writeln!(
        md,
        "| Tables | {} CDC tables (1 Oracle schema) |",
        env.table_count
    );
    let _ = writeln!(
        md,
        "| Workers | {} `dse-worker` processes (1 killed via `SIGKILL` at {}s) |",
        env.worker_count, env.kill_at_secs
    );
    let _ = writeln!(
        md,
        "| Target / Achieved Workload | {:.0} rows/s target / {:.1} rows/s achieved ({total_commits} commits, {total_errs} errors) |",
        env.rate_rps, achieved_rps
    );
    let _ = writeln!(
        md,
        "| Workload Duration | {:.1} s (configured {} s) |",
        workload_elapsed.as_secs_f64(),
        env.duration_secs
    );
    let _ = writeln!(
        md,
        "| Memory Guard | {} |",
        guard_tripped.as_deref().unwrap_or("OK (not tripped)")
    );
    let _ = writeln!(
        md,
        "| Oracle DDL + Seed Time | {:.1} s |",
        oracle_ddl_dur.as_secs_f64()
    );
    let _ = writeln!(
        md,
        "| `dse config import` Time | {:.1} s |",
        config_import_dur.as_secs_f64()
    );
    let _ = writeln!(
        md,
        "| `dse tables bootstrap` Time | {:.1} s ({bootstrapped_ok}/{} ok, {bootstrap_errors} err) |",
        bootstrap_dur.as_secs_f64(),
        env.table_count
    );
    let _ = writeln!(
        md,
        "| Stream Startup (active leases) | {:.1} s ({}/{} active; {:?}) |",
        stream_startup_dur.as_secs_f64(),
        initial_leases.len(),
        env.table_count,
        initial_dist
    );
    let _ = writeln!(
        md,
        "| Failover Lease Takeover (`{killed_worker_id}`) | {} ({killed_victim_table_count} victim tables; post={:?}) |",
        failover_takeover_secs
            .map(|s| format!("{s:.1} s"))
            .unwrap_or_else(|| "n/a".into()),
        post_failover_dist
    );
    let _ = writeln!(
        md,
        "| Sampled Final Convergence (`raw_v`) | {converged_tables}/{checked_tables} sampled tables caught up |"
    );

    let _ = writeln!(
        md,
        "\n## Per-table lag distribution\n\n| Table / window | Samples | p50 | p95 | p99 | Max | Mean |\n| --- | ---: | ---: | ---: | ---: | ---: | ---: |"
    );
    for ((idx, window), samples) in &buckets.per_table {
        let label = format!("{} / {window}", table_logical_name(*idx));
        let _ = writeln!(
            md,
            "{}",
            fmt_latency_row(&label, summarize_latencies(samples))
        );
    }

    let _ = writeln!(
        md,
        "\n## End-to-End Lag (Oracle Commit -> Doris `raw_v` Visible)\n"
    );
    let _ = writeln!(md, "| Window | Samples | p50 | p95 | p99 | Max | Mean |");
    let _ = writeln!(md, "| --- | ---: | ---: | ---: | ---: | ---: | ---: |");
    let _ = writeln!(
        md,
        "{}",
        fmt_latency_row("Overall", summarize_latencies(&buckets.overall_ms))
    );
    let _ = writeln!(
        md,
        "{}",
        fmt_latency_row(
            "Pre-kill steady state (3 workers)",
            summarize_latencies(&buckets.pre_kill_ms)
        )
    );
    let _ = writeln!(
        md,
        "{}",
        fmt_latency_row(
            "Failover window (killed worker's tables)",
            summarize_latencies(&buckets.failover_victim_ms)
        )
    );
    let _ = writeln!(
        md,
        "{}",
        fmt_latency_row(
            "Failover window (surviving workers' tables)",
            summarize_latencies(&buckets.failover_survivor_ms)
        )
    );
    let _ = writeln!(
        md,
        "{}",
        fmt_latency_row(
            "Post-failover steady state (2 workers)",
            summarize_latencies(&buckets.post_failover_ms)
        )
    );

    let _ = writeln!(md, "\n## Worker & Server Process Resources (`/proc`)\n");
    let _ = writeln!(
        md,
        "| Process | Avg CPU% | Peak CPU% | Avg RSS (MiB) | Peak RSS (MiB) |"
    );
    let _ = writeln!(md, "| --- | ---: | ---: | ---: | ---: |");
    for (name, st) in &proc_stats {
        let _ = writeln!(
            md,
            "| {name} | {:.1}% | {:.1}% | {:.1} | {:.1} |",
            st.avg_cpu(),
            st.peak_cpu(),
            st.avg_rss_mib(),
            st.peak_rss_mib()
        );
    }

    let _ = writeln!(md, "\n## Container Memory & VM Headroom (`docker stats`)\n");
    let _ = writeln!(
        md,
        "| Container | Samples | Avg RSS (MiB) | Peak RSS (MiB) | Eff Limit (MiB) | Peak Eff Mem% | Peak CPU% |"
    );
    let _ = writeln!(md, "| --- | ---: | ---: | ---: | ---: | ---: | ---: |");
    for (name, cm) in &docker_mem {
        let _ = writeln!(
            md,
            "| {name} | {} | {:.1} | {:.1} | {:.0} | {:.1}% | {:.1}% |",
            cm.samples,
            cm.avg_rss_mib,
            cm.peak_rss_mib,
            cm.effective_limit_mib,
            cm.peak_effective_pct,
            cm.peak_cpu_pct
        );
    }
    if let (Some(tot), Some(min_av)) = (vm_total_mib, vm_min_avail_mib) {
        let _ = writeln!(
            md,
            "\nLinux Docker VM memory: total **{tot:.0} MiB**, minimum `MemAvailable` observed **{min_av:.0} MiB**."
        );
    }

    let _ = writeln!(
        md,
        "\n## PostgreSQL Coordination QPS (`pg_stat_database` & `pg_stat_user_tables`)\n"
    );
    let _ = writeln!(md, "| Scope | Metric | Rate |");
    let _ = writeln!(md, "| --- | --- | ---: |");
    let _ = writeln!(
        md,
        "| Database (whole workload) | Transactions/s (TPS) | {pg_tps:.1} tx/s |"
    );
    if let Some(pre) = pre_pg_tps {
        let _ = writeln!(
            md,
            "| Database (pre-kill) | Transactions/s (TPS) | {pre:.1} tx/s |"
        );
    }
    let _ = writeln!(
        md,
        "| Database (whole workload) | Tuple writes/s | {pg_writes_ps:.1} rows/s |"
    );
    for (tbl, (end_scans, end_writes)) in &pg_snap_end.per_table {
        let (st_scans, st_writes) = pg_snap_start.per_table.get(tbl).copied().unwrap_or((0, 0));
        let d_scans = (end_scans - st_scans).max(0) as f64 / pg_elapsed;
        let d_writes = (end_writes - st_writes).max(0) as f64 / pg_elapsed;
        if d_scans >= 0.05 || d_writes >= 0.05 {
            let _ = writeln!(
                md,
                "| `{tbl}` | scans/s / writes/s | {d_scans:.1} / {d_writes:.1} |"
            );
        }
    }

    eprintln!("\n{md}");
    if let Some(ref dir) = env.scale_dir {
        md.push_str("\n## Stage timing summary\n\n| Stage | Observations | Total seconds | Mean seconds |\n| --- | ---: | ---: | ---: |\n");
        let mut totals = std::collections::BTreeMap::<String, (f64, f64)>::new();
        for snapshot in timing_snapshots.values() {
            for line in snapshot.lines() {
                let count = line.starts_with("dse_stage_seconds_count{");
                let sum = line.starts_with("dse_stage_seconds_sum{");
                if !(count || sum) {
                    continue;
                }
                let Some(stage) = line.split('"').nth(1) else {
                    continue;
                };
                let Some(value) = line
                    .split_whitespace()
                    .last()
                    .and_then(|v| v.parse::<f64>().ok())
                else {
                    continue;
                };
                let entry = totals.entry(stage.to_owned()).or_default();
                if count {
                    entry.0 += value;
                } else {
                    entry.1 += value;
                }
            }
        }
        for (stage, (count, sum)) in totals {
            let mean = if count > 0.0 { sum / count } else { 0.0 };
            md.push_str(&format!(
                "| {stage} | {count:.0} | {sum:.3} | {mean:.6} |\n"
            ));
        }
        md.push_str("\n## Stage timing snapshots\n\nCumulative per-process Prometheus histograms; killed workers retain their last successful scrape.\n\n```text\n");
        for (endpoint, snapshot) in &timing_snapshots {
            md.push_str(&format!("# {endpoint}\n"));
            for line in snapshot
                .lines()
                .filter(|l| l.starts_with("dse_stage_seconds") || l.starts_with("dse_oracle_"))
            {
                md.push_str(line);
                md.push('\n');
            }
        }
        md.push_str("```\n");
        if let Err(e) = std::fs::write(dir.join("report.md"), &md) {
            eprintln!("[scale] failed to persist report: {e}");
        }
    }

    let has_lag_samples = !buckets.overall_ms.is_empty();
    drop(buckets);

    // 12. Stop processes and clean up the isolated databases and schemas.
    eprintln!("[scale] shutting down workers and server...");
    for wc in &mut worker_children {
        wc.shutdown_graceful(Duration::from_secs(20));
    }
    server_child.shutdown_graceful(Duration::from_secs(15));

    eprintln!("[scale] cleaning up Doris DBs, PG schema, and Oracle objects...");
    if let Ok(mut conn) = doris_pool.get_conn().await {
        for db in [&doris_raw_v_db, &doris_raw_db, &doris_log_db] {
            let _ = conn
                .query_drop(format!("DROP DATABASE IF EXISTS `{db}` FORCE"))
                .await;
        }
    }
    let _ = sqlx::query(&format!("DROP SCHEMA IF EXISTS \"{pg_schema}\" CASCADE"))
        .execute(&pg_pool)
        .await;
    pg_pool.close().await;

    let env_drop = env.clone();
    let _ = tokio::task::spawn_blocking(move || drop_oracle_scale_tables(&env_drop)).await;

    // Assertions: fail only if setup itself failed when memory guard did NOT trip
    if guard_tripped.is_none() {
        assert_eq!(bootstrap_errors, 0, "expected zero table bootstrap errors");
        assert!(has_lag_samples, "expected non-empty end-to-end lag samples");
    }
}
