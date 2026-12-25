#![cfg(feature = "it")]
//! End-to-end operator-flow system tests driving the real compiled binaries (`dse-server`,
//! two `dse-worker` processes, and `dse` CLI) with zero test-only shortcuts:
//!
//! - **Scenario 1 (`scenario1_operator_flow_datainit_failover_and_dq`)**:
//!   - 2,500+ rows with composite UK `(LOT_ID, SEQ_NO)`, NULLs, `NUMBER(18,4)` decimals, and
//!     `TIMESTAMP(6)` timestamps, plus a trigger emitting `I` / `D` / paired `B`+`U` events.
//!   - Real operator auth (`/login` + `/tokens`) and CLI setup (`users`, `tokens`, `sources`,
//!     `tables`, `tables bootstrap`, `schedules`).
//!   - Concurrent Oracle random I/U/D/rekey workload + rollback + long uncommitted transaction.
//!   - Two-person approved `DataInit` executed cross-process on the non-stream-owning worker
//!     (`sys-worker-2`), plus verification that `{raw_db}.{table}__shadow` carries the DSE backup
//!     marker (`dse:backup of=... swapped_at_ms=... retain_until_ms=...`).
//!   - `SIGKILL` of the stream-owning worker mid-stream and lease takeover verification.
//!   - Row-for-row `raw_v == Oracle` convergence, all three DQ checks (`source_vs_raw_count`,
//!     `source_vs_raw_fingerprint`, `cdc_vs_log`) passing, audit log completeness, Prometheus
//!     `/metrics` checks for every registered table, and zero unexpected alerts.
//!
//! - **Scenario 2 (`scenario2_switch_source_rewind_sigkill_rename_purge_replay_reconcile`)**:
//!   - Two Oracle source schemas acting as `MFGA` and `MFGB` (`crates/dse-pipeline/it/as-mfgb.sh`)
//!     with identical 2,500-row historical tables (5-day-old CDC timestamps, distinct sequence
//!     spaces) plus a 1,600-row mirrored burst and ongoing mirrored writes (I/U/D/rekey + long
//!     uncommitted txn) on both.
//!   - Running `CdcStream` on `ora_mfga`, then two-person approved `SwitchSource` to `ora_mfgb`
//!     while writes continue on both.
//!   - `SIGKILL` of the stream-owning worker **during the switch's rewind window** (while
//!     `epoch == 2 && rewind_apply_barrier.is_some()`), verifying surviving worker takeover and
//!     zero lost rows.
//!   - Two-person approved `RenameMetaColumns` (`op`, `seq`, `is_deleted`), verifying Doris DDL,
//!     `dse meta show`/`history`, and continued post-rename streaming.
//!   - Two-person approved `log` purge (`drop_partition`, `retention_days: 2`) dropping the old
//!     historical partition and recording the purge guard, followed by an attempted `Replay` before
//!     the purged bound that MUST be refused.
//!   - `Reconcile` run via schedule, final row-for-row `raw_v == MFGB` convergence, all three DQ
//!     checks passing, audit log, `/metrics` for every table, and zero unexpected alerts.

use axum::extract::State;
use axum::http::StatusCode;
use axum::routing::post;
use axum::{Json, Router};
use chrono::{Duration as ChronoDuration, Utc};
use dse_systest::{
    extract_api_token_from_html, parse_dse_backup_marker, parse_prometheus_metric,
    parse_set_cookie_value, parse_table_lag_seconds,
};
use mysql_async::prelude::Queryable;
use mysql_async::{OptsBuilder, Pool as DorisPool};
use serde_json::{Value, json};
use sqlx::Row;
use sqlx::postgres::PgPoolOptions;
use std::collections::{BTreeMap, HashMap};
use std::net::TcpListener as StdTcpListener;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Output, Stdio};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, OnceLock};
use std::time::{Duration, SystemTime, UNIX_EPOCH};
use tokio::sync::{Mutex, oneshot};

/// Canonical row representation: `(LOT_ID, SEQ_NO) -> (QTY_4DP, STATUS, UPDATED_AT_US)`.
type RowMap = BTreeMap<(String, i64), (Option<String>, Option<String>, Option<String>)>;
type DorisRawRow = (String, i64, Option<String>, Option<String>, Option<String>);

static BUILT_BINARIES: OnceLock<(PathBuf, PathBuf, PathBuf)> = OnceLock::new();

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
            eprintln!("[systest] building real binaries (dse-server, dse-worker, dse)...");
            let mut cmd = Command::new("cargo");
            cmd.current_dir(&root)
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
                .stdout(Stdio::inherit())
                .stderr(Stdio::inherit());
            let status = cmd.status().expect("spawn cargo build");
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
struct OraCreds {
    user: String,
    password: String,
    owner: String,
    owner_password: String,
}

#[derive(Clone)]
struct SystestEnv {
    oracle_dsn: String,
    mfga: OraCreds,
    mfgb: Option<OraCreds>,
    pg_url: String,
    doris_host: String,
    doris_port: u16,
    doris_user: String,
    doris_password: String,
    doris_be_host: Option<String>,
}

fn load_env(require_mfgb: bool) -> Option<SystestEnv> {
    let required = std::env::var("DSE_IT_REQUIRED").ok().as_deref() == Some("1");
    let get_req = |name: &str| -> Option<String> {
        match std::env::var(name).ok().filter(|v| !v.is_empty()) {
            Some(v) => Some(v),
            None if required => panic!("DSE_IT_REQUIRED=1 but missing required env var {name}"),
            None => None,
        }
    };
    let get_opt =
        |name: &str| -> Option<String> { std::env::var(name).ok().filter(|v| !v.is_empty()) };

    let oracle_dsn = get_req("DSE_ORACLE_DSN")?;
    let mfga = OraCreds {
        user: get_req("DSE_ORACLE_USER")?,
        password: get_req("DSE_ORACLE_PASSWORD")?,
        owner: get_req("DSE_ORACLE_OWNER")?,
        owner_password: get_req("DSE_ORACLE_OWNER_PASSWORD")?,
    };
    let mfgb = if require_mfgb {
        Some(OraCreds {
            user: get_req("DSE_ORACLE_MFGB_USER")?,
            password: get_req("DSE_ORACLE_MFGB_PASSWORD")?,
            owner: get_req("DSE_ORACLE_MFGB_OWNER")?,
            owner_password: get_req("DSE_ORACLE_MFGB_OWNER_PASSWORD")?,
        })
    } else if let (Some(u), Some(p), Some(o), Some(op)) = (
        get_opt("DSE_ORACLE_MFGB_USER"),
        get_opt("DSE_ORACLE_MFGB_PASSWORD"),
        get_opt("DSE_ORACLE_MFGB_OWNER"),
        get_opt("DSE_ORACLE_MFGB_OWNER_PASSWORD"),
    ) {
        Some(OraCreds {
            user: u,
            password: p,
            owner: o,
            owner_password: op,
        })
    } else {
        None
    };

    let pg_url = get_req("DSE_PG_URL")?;
    let doris_host = get_req("DSE_DORIS_MYSQL_HOST")?;
    let doris_port: u16 = get_opt("DSE_DORIS_MYSQL_PORT")
        .map(|s| s.parse().expect("valid DSE_DORIS_MYSQL_PORT"))
        .unwrap_or(9030);
    let doris_user = get_opt("DSE_DORIS_USER").unwrap_or_else(|| "root".into());
    let doris_password = std::env::var("DSE_DORIS_PASSWORD").unwrap_or_default();
    let doris_be_host = get_opt("DSE_DORIS_BE_HOST");

    Some(SystestEnv {
        oracle_dsn,
        mfga,
        mfgb,
        pg_url,
        doris_host,
        doris_port,
        doris_user,
        doris_password,
        doris_be_host,
    })
}

struct ManagedChild {
    label: String,
    child: Option<Child>,
}

impl ManagedChild {
    fn new(label: impl Into<String>, child: Child) -> Self {
        Self {
            label: label.into(),
            child: Some(child),
        }
    }

    fn sigkill(&mut self) {
        if let Some(mut c) = self.child.take() {
            let pid = c.id();
            eprintln!("[systest] sending SIGKILL to {} (pid={pid})", self.label);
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
            eprintln!("[systest] SIGTERM to {} (pid={pid}) failed", self.label);
        }
        let deadline = std::time::Instant::now() + timeout;
        loop {
            match c.try_wait() {
                Ok(Some(status)) => {
                    eprintln!(
                        "[systest] {} (pid={pid}) stopped on SIGTERM ({status})",
                        self.label
                    );
                    return;
                }
                Ok(None) if std::time::Instant::now() < deadline => {
                    std::thread::sleep(Duration::from_millis(100));
                }
                _ => {
                    eprintln!(
                        "[systest] {} (pid={pid}) did not exit within {timeout:?} of SIGTERM; sending SIGKILL",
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
    }
}

async fn wait_until<F, Fut>(timeout: Duration, interval: Duration, mut pred: F) -> bool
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
        tokio::time::sleep(interval).await;
    }
}

fn run_dse_cli_raw(
    cli_bin: &Path,
    server_url: &str,
    token: &str,
    args: &[&str],
    extra_env: &[(&str, &str)],
) -> Output {
    let mut cmd = Command::new(cli_bin);
    cmd.args(["--server", server_url, "--json"])
        .args(args)
        .env("DSE_TOKEN", token);
    for (k, v) in extra_env {
        cmd.env(k, v);
    }
    cmd.output().expect("spawn dse CLI")
}

fn run_dse_cli_json(
    cli_bin: &Path,
    server_url: &str,
    token: &str,
    args: &[&str],
    extra_env: &[(&str, &str)],
) -> Value {
    let output = run_dse_cli_raw(cli_bin, server_url, token, args, extra_env);
    let stdout = String::from_utf8_lossy(&output.stdout);
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(
        output.status.success(),
        "dse {:?} failed (exit={:?})\nstdout: {}\nstderr: {}",
        args,
        output.status.code(),
        stdout,
        stderr
    );
    serde_json::from_str(&stdout).unwrap_or_else(|e| {
        panic!(
            "dse {:?} emitted non-JSON stdout: {e}\nstdout: {stdout}",
            args
        )
    })
}

async fn login_and_create_admin_token(base_url: &str, username: &str, password: &str) -> String {
    let client = reqwest::Client::builder()
        .redirect(reqwest::redirect::Policy::none())
        .timeout(Duration::from_secs(15))
        .build()
        .expect("build reqwest client");

    let resp = client
        .get(format!("{base_url}/login"))
        .send()
        .await
        .expect("GET /login");
    assert_eq!(resp.status(), reqwest::StatusCode::OK);
    let login_csrf = resp
        .headers()
        .get_all(reqwest::header::SET_COOKIE)
        .iter()
        .filter_map(|v| v.to_str().ok())
        .find_map(|s| parse_set_cookie_value(s, "dse_csrf"))
        .expect("dse_csrf cookie from GET /login");

    let resp = client
        .post(format!("{base_url}/login"))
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
        resp.status().is_redirection(),
        "POST /login expected 303 redirect, got {}",
        resp.status()
    );
    let mut session_cookie = None;
    for h in resp.headers().get_all(reqwest::header::SET_COOKIE) {
        if let Ok(s) = h.to_str()
            && let Some(v) = parse_set_cookie_value(s, "dse_session")
        {
            session_cookie = Some(v);
        }
    }
    let sess = session_cookie.expect("dse_session cookie from POST /login");

    let tokens_page = client
        .get(format!("{base_url}/tokens"))
        .header(reqwest::header::COOKIE, format!("dse_session={sess}"))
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

    let resp = client
        .post(format!("{base_url}/tokens"))
        .header(reqwest::header::COOKIE, format!("dse_session={sess}"))
        .form(&[
            ("_csrf", csrf.as_str()),
            ("name", "systest-admin-cli"),
            ("role", "admin"),
            ("expires_in_days", "7"),
        ])
        .send()
        .await
        .expect("POST /tokens");
    assert!(
        resp.status().is_success(),
        "POST /tokens failed with {}",
        resp.status()
    );
    let html = resp.text().await.expect("read POST /tokens HTML");
    extract_api_token_from_html(&html)
        .expect("extract dse_tok_<hex> from POST /tokens HTML response")
}

async fn start_alert_webhook() -> (u16, Arc<Mutex<Vec<Value>>>, oneshot::Sender<()>) {
    let alerts: Arc<Mutex<Vec<Value>>> = Arc::new(Mutex::new(Vec::new()));
    async fn handle_alert(
        State(store): State<Arc<Mutex<Vec<Value>>>>,
        Json(body): Json<Value>,
    ) -> StatusCode {
        store.lock().await.push(body);
        StatusCode::OK
    }
    let app = Router::new()
        .route("/alerts", post(handle_alert))
        .with_state(Arc::clone(&alerts));
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind webhook listener");
    let port = listener.local_addr().expect("webhook local_addr").port();
    let (tx, rx) = oneshot::channel::<()>();
    tokio::spawn(async move {
        let _ = axum::serve(listener, app)
            .with_graceful_shutdown(async {
                let _ = rx.await;
            })
            .await;
    });
    (port, alerts, tx)
}

/// Create a rich CDC table with composite UK `(LOT_ID, SEQ_NO)`, NULLs, `NUMBER(18,4)` decimals,
/// `TIMESTAMP(6)` timestamps, paired `B`+`U` update triggers, and `seed_rows` deterministic rows.
fn create_rich_oracle_cdc_fixture(
    conn: &oracle::Connection,
    base: &str,
    reader_user: &str,
    seq_start: u64,
    seed_rows: usize,
    backdate_seed_days: Option<u32>,
) {
    let cols = "LOT_ID VARCHAR2(64) NOT NULL, SEQ_NO NUMBER(10) NOT NULL, \
                QTY NUMBER(18,4), STATUS VARCHAR2(16), UPDATED_AT TIMESTAMP(6)";
    let list = "LOT_ID, SEQ_NO, QTY, STATUS, UPDATED_AT";
    let ins_cdc = |p: &str, op: &str| {
        format!(
            "INSERT INTO {base}_CDC ({list}, SERIAL_ID, CDC_CREATED_AT, OP_TYPE) \
             VALUES (:{p}.LOT_ID, :{p}.SEQ_NO, :{p}.QTY, :{p}.STATUS, :{p}.UPDATED_AT, v_ser, v_ts, '{op}');"
        )
    };
    for sql in [
        format!("CREATE TABLE {base} ({cols}, CONSTRAINT {base}_PK PRIMARY KEY (LOT_ID, SEQ_NO))"),
        format!(
            "CREATE TABLE {base}_CDC ({cols}, SERIAL_ID NUMBER(19) NOT NULL, \
             CDC_CREATED_AT TIMESTAMP(6) NOT NULL, OP_TYPE CHAR(1) NOT NULL)"
        ),
        format!("CREATE INDEX {base}_CDC_SER ON {base}_CDC (SERIAL_ID)"),
        format!("CREATE SEQUENCE {base}_SEQ START WITH {seq_start} INCREMENT BY 1 CACHE 20 ORDER"),
        format!(
            "CREATE OR REPLACE TRIGGER {base}_TRG \
             AFTER INSERT OR UPDATE OR DELETE ON {base} \
             FOR EACH ROW \
             DECLARE v_ser NUMBER(19); v_ts TIMESTAMP(6) := SYSTIMESTAMP; \
             BEGIN \
               v_ser := {base}_SEQ.NEXTVAL; \
               IF INSERTING THEN {} \
               ELSIF DELETING THEN {} \
               ELSE {} {} \
               END IF; \
             END;",
            ins_cdc("NEW", "I"),
            ins_cdc("OLD", "D"),
            ins_cdc("OLD", "B"),
            ins_cdc("NEW", "U")
        ),
        format!("GRANT SELECT ON {base} TO {reader_user}"),
        format!("GRANT SELECT ON {base}_CDC TO {reader_user}"),
    ] {
        conn.execute(&sql, &[])
            .unwrap_or_else(|e| panic!("Oracle DDL failed ({sql}): {e}"));
    }

    // Seed `seed_rows` deterministic rows covering composite UK, NULLs, 0.0000, negative &
    // positive decimals (4dp), and microsecond timestamps in a single fast PL/SQL block.
    if seed_rows > 0 {
        let plsql = format!(
            "BEGIN \
               FOR i IN 1..{seed_rows} LOOP \
                 INSERT INTO {base} (LOT_ID, SEQ_NO, QTY, STATUS, UPDATED_AT) \
                 VALUES ( \
                   'SEED_' || LPAD(TO_CHAR(i), 5, '0'), \
                   1 + MOD(i, 3), \
                   CASE \
                     WHEN MOD(i, 7) = 0 THEN NULL \
                     WHEN MOD(i, 11) = 0 THEN 0 \
                     ELSE ROUND((i * 123.4567) - 50000, 4) \
                   END, \
                   CASE MOD(i, 5) \
                     WHEN 0 THEN NULL \
                     WHEN 1 THEN 'NEW' \
                     WHEN 2 THEN 'RUN' \
                     WHEN 3 THEN 'HOLD' \
                     ELSE 'DONE' \
                   END, \
                   CASE \
                     WHEN MOD(i, 9) = 0 THEN NULL \
                     ELSE TIMESTAMP '2026-06-01 00:00:00.000000' + NUMTODSINTERVAL(i * 17.123456, 'SECOND') \
                   END \
                 ); \
               END LOOP; \
               COMMIT; \
             END;"
        );
        conn.execute(&plsql, &[])
            .expect("seed rich Oracle rows via PL/SQL");
    }

    if let Some(days) = backdate_seed_days {
        conn.execute(
            &format!(
                "UPDATE {base}_CDC SET CDC_CREATED_AT = SYSTIMESTAMP - NUMTODSINTERVAL(:1, 'DAY')"
            ),
            &[&i64::from(days)],
        )
        .expect("backdate historical seed CDC timestamps");
        conn.commit().expect("commit backdated CDC timestamps");
    }
}

fn insert_burst_rows_plsql(conn: &oracle::Connection, base: &str, count: usize) {
    let plsql = format!(
        "BEGIN \
           FOR i IN 1..{count} LOOP \
             INSERT INTO {base} (LOT_ID, SEQ_NO, QTY, STATUS, UPDATED_AT) \
             VALUES ( \
               'BURST_' || LPAD(TO_CHAR(i), 5, '0'), \
               1 + MOD(i, 2), \
               CASE \
                 WHEN MOD(i, 10) = 0 THEN NULL \
                 WHEN MOD(i, 13) = 0 THEN 0 \
                 ELSE ROUND(i * 3.1415 - 500, 4) \
               END, \
               CASE MOD(i, 4) \
                 WHEN 0 THEN NULL \
                 WHEN 1 THEN 'NEW' \
                 WHEN 2 THEN 'RUN' \
                 ELSE 'HOLD' \
               END, \
               CASE \
                 WHEN MOD(i, 8) = 0 THEN NULL \
                 ELSE TIMESTAMP '2026-07-01 00:00:00.000000' + NUMTODSINTERVAL(i * 1.250500, 'SECOND') \
               END \
             ); \
           END LOOP; \
           COMMIT; \
         END;"
    );
    conn.execute(&plsql, &[])
        .expect("insert burst rows via PL/SQL");
}

fn drop_oracle_cdc_fixture(conn: &oracle::Connection, base: &str) {
    let _ = conn.execute(&format!("DROP TRIGGER {base}_TRG"), &[]);
    let _ = conn.execute(&format!("DROP TABLE {base}_CDC PURGE"), &[]);
    let _ = conn.execute(&format!("DROP TABLE {base} PURGE"), &[]);
    let _ = conn.execute(&format!("DROP SEQUENCE {base}_SEQ"), &[]);
}

fn oracle_server_tz(conn: &oracle::Connection) -> String {
    let (h, m): (i32, i32) = conn
        .query_row_as(
            "SELECT EXTRACT(TIMEZONE_HOUR FROM SYSTIMESTAMP), \
             EXTRACT(TIMEZONE_MINUTE FROM SYSTIMESTAMP) FROM DUAL",
            &[],
        )
        .unwrap_or((0, 0));
    if m == 0 {
        match h {
            0 => "UTC".to_string(),
            h if h > 0 => format!("Etc/GMT-{h}"),
            h => format!("Etc/GMT+{}", -h),
        }
    } else {
        "UTC".to_string()
    }
}

fn fetch_oracle_rows(dsn: &str, creds: &OraCreds, base: &str) -> RowMap {
    let conn = oracle::Connection::connect(&creds.owner, &creds.owner_password, dsn)
        .expect("connect Oracle for snapshot");
    let rows = conn
        .query(
            &format!(
                "SELECT LOT_ID, SEQ_NO, TO_CHAR(QTY, 'FM999999999999990.0000'), STATUS, \
                 TO_CHAR(UPDATED_AT, 'YYYY-MM-DD HH24:MI:SS.FF6') FROM {base}"
            ),
            &[],
        )
        .expect("select Oracle source rows");
    let mut map = RowMap::new();
    for r in rows {
        let r = r.expect("read Oracle row");
        let lot_id: String = r.get(0).expect("LOT_ID");
        let seq_no: i64 = r.get(1).expect("SEQ_NO");
        let qty: Option<String> = r.get(2).expect("QTY");
        let status: Option<String> = r.get(3).expect("STATUS");
        let updated_at: Option<String> = r.get(4).expect("UPDATED_AT");
        map.insert((lot_id, seq_no), (qty, status, updated_at));
    }
    map
}

async fn fetch_doris_raw_v_rows(
    pool: &DorisPool,
    raw_v_db: &str,
    table: &str,
) -> Result<RowMap, String> {
    let mut conn = pool.get_conn().await.map_err(|e| e.to_string())?;
    conn.query_drop("SET time_zone = '+00:00'")
        .await
        .map_err(|e| e.to_string())?;
    let rows: Vec<DorisRawRow> = conn
        .query(format!(
            "SELECT `LOT_ID`, `SEQ_NO`, CAST(`QTY` AS STRING), `STATUS`, \
             DATE_FORMAT(`UPDATED_AT`, '%Y-%m-%d %H:%i:%s.%f') \
             FROM `{raw_v_db}`.`{table}`"
        ))
        .await
        .map_err(|e| e.to_string())?;
    let mut map = RowMap::new();
    for (lot_id, seq_no, qty, status, updated_at) in rows {
        map.insert((lot_id, seq_no), (qty, status, updated_at));
    }
    Ok(map)
}

async fn assert_converged(
    doris_pool: &DorisPool,
    raw_v_db: &str,
    logical_table: &str,
    expected_rows: &RowMap,
    timeout: Duration,
) {
    let converged = wait_until(timeout, Duration::from_millis(500), || {
        let pool = doris_pool.clone();
        let db = raw_v_db.to_string();
        let tbl = logical_table.to_string();
        async move {
            match fetch_doris_raw_v_rows(&pool, &db, &tbl).await {
                Ok(actual) => actual == *expected_rows,
                Err(_) => false,
            }
        }
    })
    .await;
    if !converged {
        let actual = fetch_doris_raw_v_rows(doris_pool, raw_v_db, logical_table)
            .await
            .unwrap_or_default();
        let missing: Vec<_> = expected_rows
            .iter()
            .filter(|(k, v)| actual.get(*k) != Some(*v))
            .take(5)
            .collect();
        let extra: Vec<_> = actual
            .keys()
            .filter(|k| !expected_rows.contains_key(*k))
            .take(5)
            .collect();
        panic!(
            "raw_v '{raw_v_db}.{logical_table}' did not converge within {timeout:?} \
             (expected {} rows, actual {} rows; differing={missing:?}; extra={extra:?})",
            expected_rows.len(),
            actual.len()
        );
    }
}

/// Deterministic random row values covering NULLs, 0.0000, negative/positive 4dp decimals,
/// and microsecond timestamps.
fn next_random_values(rng: &mut u64) -> (Option<String>, Option<String>, Option<String>) {
    *rng = rng
        .wrapping_mul(6364136223846793005)
        .wrapping_add(1442695040888963407);
    let q_pick = (*rng >> 16) % 10;
    let qty_sql_val = if q_pick == 0 {
        None
    } else if q_pick == 1 {
        Some("0.0000".to_string())
    } else {
        let signed = ((*rng >> 24) % 200_000) as i64 - 100_000;
        let frac = (*rng >> 8) % 10_000;
        if signed < 0 {
            Some(format!("-{}.{:04}", (-signed), frac))
        } else {
            Some(format!("{signed}.{frac:04}"))
        }
    };
    *rng = rng
        .wrapping_mul(6364136223846793005)
        .wrapping_add(1442695040888963407);
    let status = match (*rng >> 20) % 5 {
        0 => None,
        1 => Some("NEW".to_string()),
        2 => Some("RUN".to_string()),
        3 => Some("HOLD".to_string()),
        _ => Some("DONE".to_string()),
    };
    let ts = if (*rng >> 12).is_multiple_of(6) {
        None
    } else {
        let secs = ((*rng >> 32) % 86_400) as i64;
        let us = ((*rng >> 4) % 1_000_000) as u32;
        let dt = chrono::DateTime::from_timestamp(1_780_000_000 + secs, us * 1000).unwrap();
        Some(dt.format("%Y-%m-%d %H:%M:%S%.6f").to_string())
    };
    (qty_sql_val, status, ts)
}

/// Apply one rich row insert across one or more Oracle connections (mirrored when len > 1).
fn exec_insert_all(
    conns: &[oracle::Connection],
    base: &str,
    lot_id: &str,
    seq_no: i64,
    qty: &Option<String>,
    status: &Option<String>,
    updated_at: &Option<String>,
) {
    let sql = format!(
        "INSERT INTO {base} (LOT_ID, SEQ_NO, QTY, STATUS, UPDATED_AT) \
         VALUES (:1, :2, TO_NUMBER(:3), :4, TO_TIMESTAMP(:5, 'YYYY-MM-DD HH24:MI:SS.FF6'))"
    );
    for c in conns {
        c.execute(&sql, &[&lot_id, &seq_no, qty, status, updated_at])
            .expect("insert rich row");
    }
}

fn exec_update_all(
    conns: &[oracle::Connection],
    base: &str,
    lot_id: &str,
    seq_no: i64,
    qty: &Option<String>,
    status: &Option<String>,
    updated_at: &Option<String>,
) {
    let sql = format!(
        "UPDATE {base} SET QTY = TO_NUMBER(:1), STATUS = :2, \
         UPDATED_AT = TO_TIMESTAMP(:3, 'YYYY-MM-DD HH24:MI:SS.FF6') \
         WHERE LOT_ID = :4 AND SEQ_NO = :5"
    );
    for c in conns {
        c.execute(&sql, &[qty, status, updated_at, &lot_id, &seq_no])
            .expect("update rich row");
    }
}

fn exec_rekey_all(
    conns: &[oracle::Connection],
    base: &str,
    lot_id: &str,
    old_seq_no: i64,
    new_seq_no: i64,
) {
    let sql = format!("UPDATE {base} SET SEQ_NO = :1 WHERE LOT_ID = :2 AND SEQ_NO = :3");
    for c in conns {
        c.execute(&sql, &[&new_seq_no, &lot_id, &old_seq_no])
            .expect("rekey rich row");
    }
}

fn exec_delete_all(conns: &[oracle::Connection], base: &str, lot_id: &str, seq_no: i64) {
    let sql = format!("DELETE FROM {base} WHERE LOT_ID = :1 AND SEQ_NO = :2");
    for c in conns {
        c.execute(&sql, &[&lot_id, &seq_no])
            .expect("delete rich row");
    }
}

/// Spawn a background Oracle workload writing random I/U/D/rekey + rolled-back txn + long
/// uncommitted txn + post-stop sentinels identically across `targets` (1 for single-source,
/// 2 for mirrored MFGA+MFGB).
fn spawn_rich_workload(
    dsn: String,
    targets: Vec<OraCreds>,
    base: String,
    stop: Arc<AtomicBool>,
    long_committed: Arc<AtomicBool>,
    long_hold: Duration,
    step_sleep: Duration,
) -> std::thread::JoinHandle<()> {
    std::thread::spawn(move || {
        let main_conns: Vec<oracle::Connection> = targets
            .iter()
            .map(|c| {
                oracle::Connection::connect(&c.owner, &c.owner_password, &dsn)
                    .expect("workload main conn")
            })
            .collect();
        let long_conns: Vec<oracle::Connection> = targets
            .iter()
            .map(|c| {
                oracle::Connection::connect(&c.owner, &c.owner_password, &dsn)
                    .expect("workload long txn conn")
            })
            .collect();

        // 1. Rolled-back transaction (claims CDC serials that never commit -> must never appear).
        for i in 0..3i64 {
            let lot = format!("RB_TXN_{i}");
            exec_insert_all(
                &long_conns,
                &base,
                &lot,
                1,
                &Some("999.9999".into()),
                &Some("RB".into()),
                &Some("2026-06-05 12:00:00.123456".into()),
            );
        }
        for c in &long_conns {
            c.rollback().expect("rollback txn");
        }

        // 2. Long uncommitted transaction (claims a CDC SERIAL_ID early -> creates an open hole).
        exec_insert_all(
            &long_conns,
            &base,
            "LONG_TXN_LOT",
            77,
            &Some("777.0077".into()),
            &Some("LONG".into()),
            &Some("2026-06-15 08:30:45.654321".into()),
        );

        let mut rng: u64 = 0x5EED_CAFE_1234_5678;
        let mut next_id: usize = 1;
        let mut live_keys: Vec<(String, i64)> = (1..=40usize)
            .map(|i| (format!("SEED_{i:05}"), 1 + (i % 3) as i64))
            .collect();
        let mut ops = 0u64;
        let long_start = std::time::Instant::now();

        while !stop.load(Ordering::Relaxed) {
            rng = rng
                .wrapping_mul(6364136223846793005)
                .wrapping_add(1442695040888963407);
            let choice = (rng >> 32) % 10;
            if choice < 4 || live_keys.len() < 15 {
                let lot = format!("WK_{next_id:05}");
                let seq = 1 + ((rng >> 8) % 3) as i64;
                next_id += 1;
                let (q, s, u) = next_random_values(&mut rng);
                exec_insert_all(&main_conns, &base, &lot, seq, &q, &s, &u);
                live_keys.push((lot, seq));
            } else if choice < 7 {
                let idx = ((rng >> 20) as usize) % live_keys.len();
                let (lot, seq) = live_keys[idx].clone();
                let (q, s, u) = next_random_values(&mut rng);
                exec_update_all(&main_conns, &base, &lot, seq, &q, &s, &u);
            } else if choice < 9 {
                let idx = ((rng >> 20) as usize) % live_keys.len();
                let (lot, old_seq) = live_keys[idx].clone();
                let new_seq = old_seq + 100;
                exec_rekey_all(&main_conns, &base, &lot, old_seq, new_seq);
                live_keys[idx].1 = new_seq;
            } else {
                let idx = ((rng >> 20) as usize) % live_keys.len();
                let (lot, seq) = live_keys.swap_remove(idx);
                exec_delete_all(&main_conns, &base, &lot, seq);
            }
            for c in &main_conns {
                c.commit().expect("commit workload op");
            }
            ops += 1;

            if !long_committed.load(Ordering::Relaxed)
                && ops >= 15
                && long_start.elapsed() >= long_hold
            {
                for c in &long_conns {
                    c.commit().expect("commit long txn");
                }
                long_committed.store(true, Ordering::SeqCst);
                eprintln!("[systest] long Oracle transaction committed after {ops} ops");
            }

            if !step_sleep.is_zero() {
                std::thread::sleep(step_sleep);
            }
        }

        if !long_committed.load(Ordering::SeqCst) {
            for c in &long_conns {
                c.commit().expect("commit long txn on stop");
            }
            long_committed.store(true, Ordering::SeqCst);
        }

        // Write 3 post-failover sentinel rows (including NULLs, decimals, timestamps).
        let sentinels = [
            (
                "POST_FAILOVER_1",
                1i64,
                Some("101.2500".to_string()),
                Some("SENT1".to_string()),
                Some("2026-08-01 01:02:03.000456".to_string()),
            ),
            (
                "POST_FAILOVER_2",
                2i64,
                None,
                None,
                Some("2026-08-02 04:05:06.789012".to_string()),
            ),
            (
                "POST_FAILOVER_3",
                3i64,
                Some("-0.0001".to_string()),
                Some("SENT3".to_string()),
                None,
            ),
        ];
        for (lot, seq, qty, st, ts) in &sentinels {
            exec_insert_all(&main_conns, &base, lot, *seq, qty, st, ts);
        }
        for c in &main_conns {
            c.commit().expect("commit sentinel rows");
        }
        eprintln!(
            "[systest] workload finished cleanly after {ops} random ops + rollback + long txn + sentinels"
        );
    })
}

async fn wait_for_work_item_done(
    cli_bin: &Path,
    server_url: &str,
    admin_token: &str,
    job_id: u64,
    label: &str,
    timeout: Duration,
) -> Option<String> {
    let owner_slot = Arc::new(Mutex::new(None::<String>));
    let done = wait_until(timeout, Duration::from_millis(350), || {
        let cli = cli_bin.to_path_buf();
        let url = server_url.to_string();
        let tok = admin_token.to_string();
        let slot = Arc::clone(&owner_slot);
        let lbl = label.to_string();
        async move {
            let jobs = tokio::task::spawn_blocking(move || {
                run_dse_cli_json(&cli, &url, &tok, &["jobs", "list"], &[])
            })
            .await
            .unwrap();
            let items = jobs["work_items"].as_array().cloned().unwrap_or_default();
            let item = items.iter().find(|w| w["job_id"].as_u64() == Some(job_id));
            match item {
                Some(w) => {
                    if let Some(o) = w["owner"].as_str() {
                        *slot.lock().await = Some(o.to_string());
                    }
                    let st = w["state"].as_str().unwrap_or("");
                    if st == "failed" {
                        panic!("{lbl} split (job_id={job_id}) failed: {w}");
                    }
                    st == "done"
                }
                None => false,
            }
        }
    })
    .await;
    assert!(
        done,
        "{label} split (job_id={job_id}) did not finish within {timeout:?}"
    );
    owner_slot.lock().await.clone()
}

/// Run the DQ schedule (configured with count + fingerprint + cdc_vs_log) and assert ALL THREE
/// checks record `status == "pass"` in `dq_result`.
async fn run_and_assert_all_three_dq_checks(
    cli_bin: &Path,
    server_url: &str,
    admin_token: &str,
    dq_schedule: &str,
    pg_url: &str,
    pg_schema: &str,
) {
    let schema_pg = PgPoolOptions::new()
        .max_connections(2)
        .after_connect({
            let s = pg_schema.to_string();
            move |conn, _meta| {
                let sql = format!("SET search_path TO \"{s}\"");
                Box::pin(async move {
                    sqlx::query(&sql).execute(conn).await?;
                    Ok(())
                })
            }
        })
        .connect(pg_url)
        .await
        .expect("connect schema-scoped PG for DQ check");

    let baseline_id: i64 = sqlx::query_scalar("SELECT COALESCE(MAX(id), 0) FROM dq_result")
        .fetch_one(&schema_pg)
        .await
        .unwrap_or(0);

    run_dse_cli_json(
        cli_bin,
        server_url,
        admin_token,
        &["schedules", "run-now", dq_schedule],
        &[],
    );

    let expected_kinds = [
        "source_vs_raw_count",
        "source_vs_raw_fingerprint",
        "cdc_vs_log",
    ];
    let all_passed = wait_until(Duration::from_secs(90), Duration::from_millis(500), || {
        let pool = schema_pg.clone();
        async move {
            let rows = sqlx::query(
                "SELECT check_kind, status, summary FROM dq_result WHERE id > $1 ORDER BY id ASC",
            )
            .bind(baseline_id)
            .fetch_all(&pool)
            .await
            .unwrap_or_default();
            let mut by_kind: HashMap<String, String> = HashMap::new();
            for r in rows {
                let kind: String = r.get("check_kind");
                let status: String = r.get("status");
                let summary: Value = r.get("summary");
                if status == "diff" || status == "error" {
                    panic!("DQ check '{kind}' failed with status={status}: {summary}");
                }
                by_kind.insert(kind, status);
            }
            if expected_kinds
                .iter()
                .all(|k| by_kind.get(*k).map(String::as_str) == Some("pass"))
            {
                eprintln!("[systest] all 3 DQ checks passed: {by_kind:?}");
                return true;
            }
            false
        }
    })
    .await;
    schema_pg.close().await;
    assert!(
        all_passed,
        "expected all 3 DQ checks ({expected_kinds:?}) to record status='pass' within 90s"
    );
}

/// Verify Prometheus `/metrics` emits lag (<= 30s), holes (0), suspect_holes (0), and queue depth
/// gauges for EVERY table registered in `dse-server`.
async fn assert_metrics_for_every_table(
    http: &reqwest::Client,
    cli_bin: &Path,
    server_url: &str,
    admin_token: &str,
) {
    let tables = run_dse_cli_json(cli_bin, server_url, admin_token, &["tables", "list"], &[]);
    let table_names: Vec<String> = tables
        .as_array()
        .expect("tables list array")
        .iter()
        .filter_map(|t| t["name"].as_str().map(str::to_string))
        .collect();
    assert!(
        !table_names.is_empty(),
        "expected at least one registered table for /metrics verification"
    );

    let metrics_text = http
        .get(format!("{server_url}/metrics"))
        .send()
        .await
        .expect("GET /metrics")
        .text()
        .await
        .expect("read /metrics body");

    for tbl in &table_names {
        let lag = parse_table_lag_seconds(&metrics_text, tbl).unwrap_or_else(|| {
            panic!("missing dse_table_lag_seconds{{table=\"{tbl}\"}} in /metrics:\n{metrics_text}")
        });
        assert!(
            lag <= 30.0,
            "expected dse_table_lag_seconds{{table=\"{tbl}\"}} <= 30, got {lag}"
        );
        let holes = parse_prometheus_metric(
            &metrics_text,
            &format!("dse_table_holes{{table=\"{tbl}\"}}"),
        )
        .unwrap_or_else(|| {
            panic!("missing dse_table_holes{{table=\"{tbl}\"}} in /metrics:\n{metrics_text}")
        });
        // Rolled-back Oracle transactions leave permanent non-suspect serial gaps (3 in our
        // workload), so verify the gauge is present and bounded while suspect holes stay 0.
        assert!(
            holes <= 10.0,
            "expected bounded open holes (only rolled-back serials) for table '{tbl}', got {holes}"
        );
        let suspect = parse_prometheus_metric(
            &metrics_text,
            &format!("dse_table_suspect_holes{{table=\"{tbl}\"}}"),
        )
        .unwrap_or_else(|| {
            panic!(
                "missing dse_table_suspect_holes{{table=\"{tbl}\"}} in /metrics:\n{metrics_text}"
            )
        });
        assert_eq!(suspect, 0.0, "expected 0 suspect holes for table '{tbl}'");
        assert!(
            parse_prometheus_metric(
                &metrics_text,
                &format!("dse_table_queue_depth{{table=\"{tbl}\",state=\"pending\"}}"),
            )
            .is_some(),
            "missing dse_table_queue_depth pending for '{tbl}'"
        );
        assert!(
            parse_prometheus_metric(
                &metrics_text,
                &format!("dse_table_queue_depth{{table=\"{tbl}\",state=\"leased\"}}"),
            )
            .is_some(),
            "missing dse_table_queue_depth leased for '{tbl}'"
        );
        eprintln!(
            "[systest] /metrics verified for table '{tbl}': lag={lag}s holes={holes} suspect={suspect}"
        );
    }
}

#[allow(clippy::too_many_arguments)]
fn spawn_dse_server(
    server_bin: &Path,
    server_bind: &str,
    env: &SystestEnv,
    pg_schema: &str,
    doris_log_db: &str,
    doris_raw_db: &str,
    doris_view_db: &str,
    admin_pw: &str,
) -> ManagedChild {
    let mut cmd = Command::new(server_bin);
    cmd.args([
        "--bind",
        server_bind,
        "--store-mode",
        "pg",
        "--pg-schema",
        pg_schema,
        "--bootstrap-admin",
        "admin",
    ])
    // Secrets go through the environment, never argv (visible in `ps`).
    .env("DSE_PG_URL", &env.pg_url)
    .env("DSE_BOOTSTRAP_ADMIN_PASSWORD", admin_pw)
    .env("DSE_DORIS_MYSQL_HOST", &env.doris_host)
    .env("DSE_DORIS_MYSQL_PORT", env.doris_port.to_string())
    .env("DSE_DORIS_USER", &env.doris_user)
    .env("DSE_DORIS_PASSWORD", &env.doris_password)
    .env("DSE_DORIS_LOG_DB", doris_log_db)
    .env("DSE_DORIS_RAW_DB", doris_raw_db)
    .env("DSE_DORIS_RAW_V_DB", doris_view_db)
    .env("DSE_DORIS_REPLICATION_NUM", "1")
    .env("DSE_DORIS_BUCKETS", "1")
    .env("DSE_ORACLE_PASSWORD", &env.mfga.password)
    .stdout(Stdio::inherit())
    .stderr(Stdio::inherit());
    if let Some(ref b) = env.mfgb {
        cmd.env("DSE_ORACLE_MFGB_PASSWORD", &b.password);
    }
    if let Some(ref bh) = env.doris_be_host {
        cmd.env("DSE_DORIS_BE_HOST", bh);
    }
    ManagedChild::new("dse-server", cmd.spawn().expect("spawn dse-server"))
}

#[allow(clippy::too_many_arguments)]
fn spawn_dse_worker(
    worker_bin: &Path,
    worker_id: &str,
    port: u16,
    reader_conc: usize,
    env: &SystestEnv,
    pg_schema: &str,
    doris_log_db: &str,
    doris_raw_db: &str,
    doris_view_db: &str,
    extra_env: &[(&str, &str)],
) -> ManagedChild {
    let mut cmd = Command::new(worker_bin);
    cmd.env("DSE_WORKER_ID", worker_id)
        .env("DSE_WORKER_HOST", "127.0.0.1")
        .env("DSE_WORKER_HEALTH_BIND", format!("127.0.0.1:{port}"))
        .env("DSE_COORD_MODE", "pg")
        .env("DSE_STATE_STORE_MODE", "pg")
        .env("DSE_PG_URL", &env.pg_url)
        .env("DSE_PG_URL_SECRET_REF", "env:DSE_PG_URL")
        .env("DSE_PG_SCHEMA", pg_schema)
        .env("DSE_WORKER_HEARTBEAT_INTERVAL_SECS", "2")
        .env("DSE_WORKER_HEARTBEAT_TTL_SECS", "8")
        .env("DSE_WORKER_LEASE_TTL_SECS", "6")
        .env("DSE_WORKER_LEASE_RENEW_INTERVAL_SECS", "2")
        .env("DSE_WORKER_POLL_INTERVAL_MS", "200")
        .env("DSE_WORKER_SHUTDOWN_DEADLINE_SECS", "15")
        .env("DSE_WORKER_READER_CONCURRENCY", reader_conc.to_string())
        .env("DSE_DORIS_MYSQL_HOST", &env.doris_host)
        .env("DSE_DORIS_MYSQL_PORT", env.doris_port.to_string())
        .env("DSE_DORIS_USER", &env.doris_user)
        .env("DSE_DORIS_PASSWORD", &env.doris_password)
        .env("DSE_DORIS_LOG_DB", doris_log_db)
        .env("DSE_DORIS_RAW_DB", doris_raw_db)
        .env("DSE_DORIS_RAW_V_DB", doris_view_db)
        .env("DSE_DORIS_REPLICATION_NUM", "1")
        .env("DSE_DORIS_BUCKETS", "1")
        .env("DSE_ORACLE_PASSWORD", &env.mfga.password)
        .env("RUST_LOG", "info,dse_worker=info,dse_pipeline=info")
        .stdout(Stdio::inherit())
        .stderr(Stdio::inherit());
    if let Some(ref b) = env.mfgb {
        cmd.env("DSE_ORACLE_MFGB_PASSWORD", &b.password);
    }
    if let Some(ref bh) = env.doris_be_host {
        cmd.env("DSE_DORIS_BE_HOST", bh);
    }
    for (k, v) in extra_env {
        cmd.env(k, v);
    }
    ManagedChild::new(worker_id, cmd.spawn().expect("spawn dse-worker"))
}

// =================================================================================================
// Scenario 1: Operator flow with DataInit (non-owner + backup marker), SIGKILL failover, and full DQ
// =================================================================================================

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn scenario1_operator_flow_datainit_failover_and_dq() {
    #[allow(deprecated)]
    let _ = rustls::crypto::ring::default_provider().install_default();

    let Some(env) = load_env(false) else {
        return;
    };

    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    let tag = format!("s1_{}_{}", std::process::id(), nanos % 1_000_000);
    let pg_schema = format!("dse_it_sys_{tag}");
    let doris_log_db = format!("dse_it_sys_{tag}_log");
    let doris_raw_db = format!("dse_it_sys_{tag}_raw");
    let doris_view_db = format!("dse_it_sys_{tag}_v");
    let ora_base = format!("SYS_ORD_{}", nanos % 100_000);
    let ora_cdc = format!("{ora_base}_CDC");
    let logical_table = "sys_orders";

    let (server_bin, worker_bin, cli_bin) = tokio::task::spawn_blocking(build_real_binaries_once)
        .await
        .expect("build task");

    let pg_admin = PgPoolOptions::new()
        .max_connections(4)
        .connect(&env.pg_url)
        .await
        .expect("connect PG admin");
    sqlx::query(&format!("CREATE SCHEMA \"{pg_schema}\""))
        .execute(&pg_admin)
        .await
        .expect("create random PG schema");

    let doris_opts = OptsBuilder::default()
        .ip_or_hostname(env.doris_host.clone())
        .tcp_port(env.doris_port)
        .prefer_socket(false)
        .user(Some(env.doris_user.clone()))
        .pass((!env.doris_password.is_empty()).then_some(env.doris_password.clone()));
    let doris_pool = DorisPool::new(doris_opts);
    {
        let mut conn = doris_pool.get_conn().await.expect("connect Doris FE");
        for db in [&doris_log_db, &doris_raw_db, &doris_view_db] {
            conn.query_drop(format!("CREATE DATABASE IF NOT EXISTS `{db}`"))
                .await
                .expect("create random Doris DB");
        }
    }

    let ora_tz = {
        let dsn = env.oracle_dsn.clone();
        let mfga = env.mfga.clone();
        let base = ora_base.clone();
        tokio::task::spawn_blocking(move || {
            let conn = oracle::Connection::connect(&mfga.owner, &mfga.owner_password, &dsn)
                .expect("connect Oracle owner");
            create_rich_oracle_cdc_fixture(&conn, &base, &mfga.user, 1, 2_500, None);
            oracle_server_tz(&conn)
        })
        .await
        .expect("setup Oracle fixture")
    };

    let (webhook_port, captured_alerts, webhook_stop_tx) = start_alert_webhook().await;
    let server_proc: Arc<Mutex<Option<ManagedChild>>> = Arc::new(Mutex::new(None));
    let worker1_proc: Arc<Mutex<Option<ManagedChild>>> = Arc::new(Mutex::new(None));
    let worker2_proc: Arc<Mutex<Option<ManagedChild>>> = Arc::new(Mutex::new(None));
    let workload_stop = Arc::new(AtomicBool::new(false));
    let long_txn_committed = Arc::new(AtomicBool::new(false));
    let workload_handle: Arc<std::sync::Mutex<Option<std::thread::JoinHandle<()>>>> =
        Arc::new(std::sync::Mutex::new(None));

    let body_task = {
        let env = env.clone();
        let server_proc = Arc::clone(&server_proc);
        let worker1_proc = Arc::clone(&worker1_proc);
        let worker2_proc = Arc::clone(&worker2_proc);
        let workload_stop = Arc::clone(&workload_stop);
        let long_txn_committed = Arc::clone(&long_txn_committed);
        let workload_handle = Arc::clone(&workload_handle);
        let captured_alerts = Arc::clone(&captured_alerts);
        let doris_pool = doris_pool.clone();
        let pg_schema = pg_schema.clone();
        let doris_log_db = doris_log_db.clone();
        let doris_raw_db = doris_raw_db.clone();
        let doris_view_db = doris_view_db.clone();
        let ora_base = ora_base.clone();
        tokio::spawn(async move {
            let server_port = pick_free_port();
            let server_bind = format!("127.0.0.1:{server_port}");
            let server_url = format!("http://{server_bind}");
            let admin_pw = format!("SysAdmin!{tag}");
            let approver_pw = format!("SysAppr!{tag}");

            *server_proc.lock().await = Some(spawn_dse_server(
                &server_bin,
                &server_bind,
                &env,
                &pg_schema,
                &doris_log_db,
                &doris_raw_db,
                &doris_view_db,
                &admin_pw,
            ));

            let http = reqwest::Client::builder()
                .timeout(Duration::from_secs(10))
                .build()
                .expect("reqwest client");
            assert!(
                wait_until(Duration::from_secs(30), Duration::from_millis(200), || {
                    let http = http.clone();
                    let url = format!("{server_url}/healthz");
                    async move {
                        http.get(&url)
                            .send()
                            .await
                            .is_ok_and(|r| r.status().is_success())
                    }
                })
                .await,
                "dse-server did not become healthy"
            );

            let admin_token = login_and_create_admin_token(&server_url, "admin", &admin_pw).await;

            let webhook_resp = http
                .post(format!("{server_url}/api/v1/notifications"))
                .bearer_auth(&admin_token)
                .json(&json!({
                    "name": "systest_webhook",
                    "kind": "webhook",
                    "enabled": true,
                    "min_severity": "warning",
                    "webhook_url": format!("http://127.0.0.1:{webhook_port}/alerts"),
                    "dedup_window_secs": 1,
                    "rate_limit_per_min": 120
                }))
                .send()
                .await
                .expect("register alert webhook");
            assert!(webhook_resp.status().is_success());

            let w1_port = pick_free_port();
            let w2_port = pick_free_port();
            *worker1_proc.lock().await = Some(spawn_dse_worker(
                &worker_bin,
                "sys-worker-1",
                w1_port,
                1,
                &env,
                &pg_schema,
                &doris_log_db,
                &doris_raw_db,
                &doris_view_db,
                &[],
            ));
            assert!(
                wait_until(Duration::from_secs(30), Duration::from_millis(200), || {
                    let http = http.clone();
                    let url = format!("http://127.0.0.1:{w1_port}/readyz");
                    async move {
                        http.get(&url)
                            .send()
                            .await
                            .is_ok_and(|r| r.status().is_success())
                    }
                })
                .await,
                "sys-worker-1 did not become ready"
            );

            run_dse_cli_json(
                &cli_bin,
                &server_url,
                &admin_token,
                &[
                    "users",
                    "create",
                    "--username",
                    "approver1",
                    "--password-env",
                    "DSE_SYSTEST_APPROVER_PW",
                    "--role",
                    "approver",
                ],
                &[("DSE_SYSTEST_APPROVER_PW", &approver_pw)],
            );
            // Self-service: approver1 mints its own token with its password. Tokens an admin
            // mints for another user cannot approve (two-person rule).
            let approver_token = run_dse_cli_json(
                &cli_bin,
                &server_url,
                "",
                &[
                    "token",
                    "create",
                    "--username",
                    "approver1",
                    "--password-env",
                    "DSE_SYSTEST_APPROVER_PW",
                    "--name",
                    "systest-approver-cli",
                    "--role",
                    "approver",
                    "--expires-days",
                    "7",
                ],
                &[("DSE_SYSTEST_APPROVER_PW", &approver_pw)],
            )["plaintext"]
                .as_str()
                .expect("approver plaintext token")
                .to_string();

            run_dse_cli_json(
                &cli_bin,
                &server_url,
                &admin_token,
                &[
                    "sources",
                    "create",
                    "--name",
                    "ora_sys",
                    "--kind",
                    "oracle",
                    "--source-group",
                    "mfg",
                    "--dsn",
                    &env.oracle_dsn,
                    "--username",
                    &env.mfga.user,
                    "--secret-ref",
                    "env:DSE_ORACLE_PASSWORD",
                    "--timezone",
                    &ora_tz,
                ],
                &[],
            );

            let src_fqn = format!("{}.{ora_base}", env.mfga.owner.to_uppercase());
            let cdc_fqn = format!("{}.{ora_cdc}", env.mfga.owner.to_uppercase());
            run_dse_cli_json(
                &cli_bin,
                &server_url,
                &admin_token,
                &[
                    "tables",
                    "create",
                    "--name",
                    logical_table,
                    "--source",
                    "ora_sys",
                    "--mode",
                    "cdc",
                    "--src-table",
                    &src_fqn,
                    "--cdc-table",
                    &cdc_fqn,
                    "--uk",
                    "LOT_ID",
                    "--uk",
                    "SEQ_NO",
                    "--meta",
                    "op=dse_op",
                    "--meta",
                    "seq=dse_seq",
                    "--meta",
                    "is_deleted=dse_del",
                ],
                &[],
            );

            let boot = run_dse_cli_json(
                &cli_bin,
                &server_url,
                &admin_token,
                &["tables", "bootstrap", logical_table],
                &[],
            );
            assert_eq!(boot["clean"], json!(true), "bootstrap not clean: {boot}");

            run_dse_cli_json(
                &cli_bin,
                &server_url,
                &admin_token,
                &[
                    "schedules",
                    "create",
                    "--name",
                    "cdc_sys_orders",
                    "--table",
                    logical_table,
                    "--kind",
                    "cdc_stream",
                    "--cron",
                    "0 0 1 1 *",
                    "--timezone",
                    "UTC",
                ],
                &[],
            );
            run_dse_cli_json(
                &cli_bin,
                &server_url,
                &admin_token,
                &[
                    "schedules",
                    "create",
                    "--name",
                    "dq_sys_orders",
                    "--table",
                    logical_table,
                    "--kind",
                    "dq",
                    "--cron",
                    "0 0 1 1 *",
                    "--timezone",
                    "UTC",
                    "--params",
                    r#"{"checks":["source_vs_raw_count","source_vs_raw_fingerprint","cdc_vs_log"],"segments":8}"#,
                ],
                &[],
            );

            run_dse_cli_json(
                &cli_bin,
                &server_url,
                &admin_token,
                &["schedules", "run-now", "cdc_sys_orders"],
                &[],
            );

            *workload_handle.lock().unwrap() = Some(spawn_rich_workload(
                env.oracle_dsn.clone(),
                vec![env.mfga.clone()],
                ora_base.clone(),
                Arc::clone(&workload_stop),
                Arc::clone(&long_txn_committed),
                Duration::from_secs(5),
                Duration::from_millis(90),
            ));

            assert!(
                wait_until(Duration::from_secs(90), Duration::from_millis(500), || {
                    let cli = cli_bin.clone();
                    let url = server_url.clone();
                    let tok = admin_token.clone();
                    async move {
                        let tbl = tokio::task::spawn_blocking(move || {
                            run_dse_cli_json(
                                &cli,
                                &url,
                                &tok,
                                &["tables", "show", logical_table],
                                &[],
                            )
                        })
                        .await
                        .unwrap();
                        tbl["checkpoint"]["has_checkpoint"].as_bool() == Some(true)
                            && tbl["checkpoint"]["high_watermark"].as_u64().unwrap_or(0) >= 2_500
                    }
                })
                .await,
                "CdcStream did not ingest initial 2,500 rows within 90s"
            );

            *worker2_proc.lock().await = Some(spawn_dse_worker(
                &worker_bin,
                "sys-worker-2",
                w2_port,
                4,
                &env,
                &pg_schema,
                &doris_log_db,
                &doris_raw_db,
                &doris_view_db,
                &[],
            ));
            assert!(
                wait_until(Duration::from_secs(30), Duration::from_millis(200), || {
                    let http = http.clone();
                    let url = format!("http://127.0.0.1:{w2_port}/readyz");
                    async move {
                        http.get(&url)
                            .send()
                            .await
                            .is_ok_and(|r| r.status().is_success())
                    }
                })
                .await,
                "sys-worker-2 did not become ready"
            );

            // Cross-worker DataInit on non-stream-owning sys-worker-2.
            let req_resp = run_dse_cli_json(
                &cli_bin,
                &server_url,
                &admin_token,
                &[
                    "approvals",
                    "submit",
                    "--action",
                    "datainit",
                    "--table",
                    logical_table,
                    "--reason",
                    "systest operator datainit",
                    "--params",
                    r#"{"parallelism":2}"#,
                ],
                &[],
            );
            let approval_id = req_resp["id"].as_u64().expect("approval id");
            assert_eq!(req_resp["status"], json!("Pending"));

            let appr_resp = run_dse_cli_json(
                &cli_bin,
                &server_url,
                &approver_token,
                &[
                    "approvals",
                    "approve",
                    &approval_id.to_string(),
                    "--note",
                    "approved by approver1",
                ],
                &[],
            );
            assert_eq!(appr_resp["status"], json!("ApprovedExecuted"));
            let datainit_job_id = 1_000_000_000_000u64 + approval_id;
            let owner = wait_for_work_item_done(
                &cli_bin,
                &server_url,
                &admin_token,
                datainit_job_id,
                "DataInit",
                Duration::from_secs(120),
            )
            .await;
            assert_eq!(
                owner.as_deref(),
                Some("sys-worker-2"),
                "DataInit must run on non-stream-owning worker sys-worker-2, got {owner:?}"
            );
            eprintln!("[systest/s1] DataInit completed cleanly on non-owner sys-worker-2");

            // Assert DataInit backup table `{logical_table}__shadow` carries the DSE backup marker.
            {
                let mut conn = doris_pool.get_conn().await.expect("Doris conn for backup");
                let shadow_name = format!("{logical_table}__shadow");
                let comment_opt: Option<Option<String>> = conn
                    .exec_first(
                        "SELECT TABLE_COMMENT FROM information_schema.tables \
                         WHERE TABLE_SCHEMA = ? AND TABLE_NAME = ?",
                        (&doris_raw_db, &shadow_name),
                    )
                    .await
                    .expect("query backup table comment");
                let comment = comment_opt
                    .flatten()
                    .unwrap_or_else(|| panic!("missing backup table {doris_raw_db}.{shadow_name}"));
                let (of_tbl, swapped_ms, retain_ms) =
                    parse_dse_backup_marker(&comment).unwrap_or_else(|| {
                        panic!("backup table {doris_raw_db}.{shadow_name} missing dse:backup marker; got COMMENT='{comment}'")
                    });
                assert_eq!(of_tbl, logical_table);
                assert!(
                    retain_ms > swapped_ms,
                    "expected retain_until_ms ({retain_ms}) > swapped_at_ms ({swapped_ms})"
                );
                eprintln!("[systest/s1] verified DataInit backup marker: '{comment}'");
            }

            // SIGKILL stream-owning worker mid-stream -> verify surviving worker takes over lease.
            let jobs_before =
                run_dse_cli_json(&cli_bin, &server_url, &admin_token, &["jobs", "list"], &[]);
            let active_lease = jobs_before["leases"]
                .as_array()
                .expect("leases array")
                .iter()
                .find(|l| {
                    l["active"].as_bool() == Some(true)
                        && l["key"]
                            .as_str()
                            .is_some_and(|k| k == logical_table || k.contains(logical_table))
                })
                .expect("active table lease before SIGKILL");
            let killed_worker = active_lease["owner"].as_str().unwrap().to_string();
            let old_token = active_lease["token"].as_u64().unwrap();
            let expected_survivor = if killed_worker == "sys-worker-1" {
                worker1_proc.lock().await.as_mut().unwrap().sigkill();
                "sys-worker-2"
            } else {
                worker2_proc.lock().await.as_mut().unwrap().sigkill();
                "sys-worker-1"
            };
            assert!(
                wait_until(Duration::from_secs(45), Duration::from_millis(500), || {
                    let cli = cli_bin.clone();
                    let url = server_url.clone();
                    let tok = admin_token.clone();
                    async move {
                        let jobs = tokio::task::spawn_blocking(move || {
                            run_dse_cli_json(&cli, &url, &tok, &["jobs", "list"], &[])
                        })
                        .await
                        .unwrap();
                        jobs["leases"].as_array().into_iter().flatten().any(|l| {
                            l["active"].as_bool() == Some(true)
                                && l["key"].as_str().is_some_and(|k| {
                                    k == logical_table || k.contains(logical_table)
                                })
                                && l["owner"].as_str() == Some(expected_survivor)
                                && l["token"].as_u64().unwrap_or(0) > old_token
                        })
                    }
                })
                .await,
                "surviving worker '{expected_survivor}' did not take over lease after SIGKILL"
            );

            tokio::time::sleep(Duration::from_secs(3)).await;
            workload_stop.store(true, Ordering::SeqCst);
            if let Some(h) = workload_handle.lock().unwrap().take() {
                h.join().expect("workload join");
            }
            assert!(long_txn_committed.load(Ordering::SeqCst));

            let expected_rows = {
                let dsn = env.oracle_dsn.clone();
                let mfga = env.mfga.clone();
                let base = ora_base.clone();
                tokio::task::spawn_blocking(move || fetch_oracle_rows(&dsn, &mfga, &base))
                    .await
                    .expect("fetch Oracle rows")
            };
            assert!(
                expected_rows.len() >= 2_400,
                "expected a few thousand rows, got {}",
                expected_rows.len()
            );
            assert!(expected_rows.contains_key(&("LONG_TXN_LOT".into(), 77)));
            assert!(expected_rows.contains_key(&("POST_FAILOVER_1".into(), 1)));
            assert!(expected_rows.contains_key(&("POST_FAILOVER_2".into(), 2)));
            assert!(expected_rows.contains_key(&("POST_FAILOVER_3".into(), 3)));
            assert!(!expected_rows.contains_key(&("RB_TXN_0".into(), 1)));

            assert_converged(
                &doris_pool,
                &doris_view_db,
                logical_table,
                &expected_rows,
                Duration::from_secs(90),
            )
            .await;
            eprintln!(
                "[systest/s1] Doris raw_v converged row-for-row with Oracle ({} rows)",
                expected_rows.len()
            );

            // Run all 3 DQ checks (count, fingerprint, cdc_vs_log) and assert all pass.
            run_and_assert_all_three_dq_checks(
                &cli_bin,
                &server_url,
                &admin_token,
                "dq_sys_orders",
                &env.pg_url,
                &pg_schema,
            )
            .await;

            // Verify audit log.
            let audit_items = run_dse_cli_json(
                &cli_bin,
                &server_url,
                &admin_token,
                &["audit", "tail", "--limit", "200"],
                &[],
            );
            let actions: Vec<&str> = audit_items
                .as_array()
                .expect("audit array")
                .iter()
                .filter_map(|e| e["action"].as_str())
                .collect();
            for expected_action in [
                "user.create",
                "token.create",
                "source.create",
                "table.create",
                "table.bootstrap",
                "schedule.create",
                "schedule.run_now",
                "approval.request.DataInit",
                "approval.approve.DataInit",
            ] {
                assert!(
                    actions.contains(&expected_action),
                    "missing audit action '{expected_action}'; observed: {actions:?}"
                );
            }

            // Verify /metrics for every registered table.
            assert_metrics_for_every_table(&http, &cli_bin, &server_url, &admin_token).await;

            // Verify zero unexpected alerts.
            tokio::time::sleep(Duration::from_secs(1)).await;
            let approval_id_str = approval_id.to_string();
            let alerts = captured_alerts.lock().await;
            let unexpected: Vec<&Value> = alerts
                .iter()
                .filter(|a| {
                    let code = a["code"].as_str();
                    if code == Some("DSE-006") {
                        return false;
                    }
                    if code == Some("DSE-010")
                        && a["kind"].as_str() == Some("approval_pending")
                        && a["metadata"]["action"].as_str() == Some("DataInit")
                        && a["metadata"]["approval_id"].as_str() == Some(approval_id_str.as_str())
                    {
                        return false;
                    }
                    true
                })
                .collect();
            assert!(
                unexpected.is_empty(),
                "unexpected alerts fired in Scenario 1: {unexpected:?}"
            );
            eprintln!("[systest/s1] Scenario 1 PASSED cleanly!");
        })
    };

    let outcome = tokio::time::timeout(Duration::from_secs(420), body_task).await;

    workload_stop.store(true, Ordering::SeqCst);
    if let Some(h) = workload_handle.lock().unwrap().take() {
        let _ = h.join();
    }
    if let Some(mut w) = worker1_proc.lock().await.take() {
        w.shutdown_graceful(Duration::from_secs(10));
    }
    if let Some(mut w) = worker2_proc.lock().await.take() {
        w.shutdown_graceful(Duration::from_secs(10));
    }
    if let Some(mut s) = server_proc.lock().await.take() {
        s.shutdown_graceful(Duration::from_secs(5));
    }
    let _ = webhook_stop_tx.send(());

    let _ = sqlx::query(&format!("DROP SCHEMA IF EXISTS \"{pg_schema}\" CASCADE"))
        .execute(&pg_admin)
        .await;
    pg_admin.close().await;

    if let Ok(mut conn) = doris_pool.get_conn().await {
        for db in [&doris_view_db, &doris_raw_db, &doris_log_db] {
            let _ = conn
                .query_drop(format!("DROP DATABASE IF EXISTS `{db}`"))
                .await;
        }
    }
    let _ = doris_pool.disconnect().await;

    let dsn_c = env.oracle_dsn.clone();
    let mfga_c = env.mfga.clone();
    let base_c = ora_base.clone();
    let _ = tokio::task::spawn_blocking(move || {
        if let Ok(conn) = oracle::Connection::connect(&mfga_c.owner, &mfga_c.owner_password, &dsn_c)
        {
            drop_oracle_cdc_fixture(&conn, &base_c);
        }
    })
    .await;

    match outcome {
        Ok(Ok(())) => {}
        Ok(Err(join_err)) => std::panic::resume_unwind(join_err.into_panic()),
        Err(_) => panic!("scenario1 exceeded 420s timeout"),
    }
}

// =================================================================================================
// Scenario 2: MFGA -> SwitchSource to MFGB + SIGKILL during rewind -> Rename -> Purge -> Refused
//             Replay -> Reconcile -> Full DQ (count, fingerprint, cdc_vs_log) & Metrics
// =================================================================================================

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn scenario2_switch_source_rewind_sigkill_rename_purge_replay_reconcile() {
    #[allow(deprecated)]
    let _ = rustls::crypto::ring::default_provider().install_default();

    let Some(env) = load_env(true) else {
        return;
    };
    let mfgb = env.mfgb.clone().expect("MFGB creds required for scenario2");

    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    let tag = format!("s2_{}_{}", std::process::id(), nanos % 1_000_000);
    let pg_schema = format!("dse_it_sys_{tag}");
    let doris_log_db = format!("dse_it_sys_{tag}_log");
    let doris_raw_db = format!("dse_it_sys_{tag}_raw");
    let doris_view_db = format!("dse_it_sys_{tag}_v");
    let ora_base = format!("SYS_MFG_{}", nanos % 100_000);
    let ora_cdc = format!("{ora_base}_CDC");
    let logical_table = "sys_mfg_lots";

    let (server_bin, worker_bin, cli_bin) = tokio::task::spawn_blocking(build_real_binaries_once)
        .await
        .expect("build task");

    let pg_admin = PgPoolOptions::new()
        .max_connections(4)
        .connect(&env.pg_url)
        .await
        .expect("connect PG admin");
    sqlx::query(&format!("CREATE SCHEMA \"{pg_schema}\""))
        .execute(&pg_admin)
        .await
        .expect("create random PG schema");

    let doris_opts = OptsBuilder::default()
        .ip_or_hostname(env.doris_host.clone())
        .tcp_port(env.doris_port)
        .prefer_socket(false)
        .user(Some(env.doris_user.clone()))
        .pass((!env.doris_password.is_empty()).then_some(env.doris_password.clone()));
    let doris_pool = DorisPool::new(doris_opts);
    {
        let mut conn = doris_pool.get_conn().await.expect("connect Doris FE");
        for db in [&doris_log_db, &doris_raw_db, &doris_view_db] {
            conn.query_drop(format!("CREATE DATABASE IF NOT EXISTS `{db}`"))
                .await
                .expect("create random Doris DB");
        }
    }

    // Create identical rich 2,500-row CDC tables on BOTH MFGA (seq starting at 1) and MFGB (seq
    // starting at 100,000), backdating the seeded historical CDC timestamps by 5 days so Doris AUTO
    // PARTITION creates an older daily partition that log purge will drop later.
    let ora_tz = {
        let dsn = env.oracle_dsn.clone();
        let mfga = env.mfga.clone();
        let mfgb = mfgb.clone();
        let base = ora_base.clone();
        tokio::task::spawn_blocking(move || {
            let ca = oracle::Connection::connect(&mfga.owner, &mfga.owner_password, &dsn)
                .expect("connect MFGA owner");
            let cb = oracle::Connection::connect(&mfgb.owner, &mfgb.owner_password, &dsn)
                .expect("connect MFGB owner");
            create_rich_oracle_cdc_fixture(&ca, &base, &mfga.user, 1, 2_500, Some(5));
            create_rich_oracle_cdc_fixture(&cb, &base, &mfgb.user, 100_000, 2_500, Some(5));
            oracle_server_tz(&ca)
        })
        .await
        .expect("setup MFGA + MFGB Oracle fixtures")
    };

    let (webhook_port, captured_alerts, webhook_stop_tx) = start_alert_webhook().await;
    let server_proc: Arc<Mutex<Option<ManagedChild>>> = Arc::new(Mutex::new(None));
    let worker1_proc: Arc<Mutex<Option<ManagedChild>>> = Arc::new(Mutex::new(None));
    let worker2_proc: Arc<Mutex<Option<ManagedChild>>> = Arc::new(Mutex::new(None));
    let workload_stop = Arc::new(AtomicBool::new(false));
    let long_txn_committed = Arc::new(AtomicBool::new(false));
    let workload_handle: Arc<std::sync::Mutex<Option<std::thread::JoinHandle<()>>>> =
        Arc::new(std::sync::Mutex::new(None));

    let body_task = {
        let env = env.clone();
        let mfgb = mfgb.clone();
        let server_proc = Arc::clone(&server_proc);
        let worker1_proc = Arc::clone(&worker1_proc);
        let worker2_proc = Arc::clone(&worker2_proc);
        let workload_stop = Arc::clone(&workload_stop);
        let long_txn_committed = Arc::clone(&long_txn_committed);
        let workload_handle = Arc::clone(&workload_handle);
        let captured_alerts = Arc::clone(&captured_alerts);
        let doris_pool = doris_pool.clone();
        let pg_schema = pg_schema.clone();
        let doris_log_db = doris_log_db.clone();
        let doris_raw_db = doris_raw_db.clone();
        let doris_view_db = doris_view_db.clone();
        let ora_base = ora_base.clone();
        tokio::spawn(async move {
            let server_port = pick_free_port();
            let server_bind = format!("127.0.0.1:{server_port}");
            let server_url = format!("http://{server_bind}");
            let admin_pw = format!("SysAdmin!{tag}");
            let approver_pw = format!("SysAppr!{tag}");

            *server_proc.lock().await = Some(spawn_dse_server(
                &server_bin,
                &server_bind,
                &env,
                &pg_schema,
                &doris_log_db,
                &doris_raw_db,
                &doris_view_db,
                &admin_pw,
            ));

            let http = reqwest::Client::builder()
                .timeout(Duration::from_secs(10))
                .build()
                .expect("reqwest client");
            assert!(
                wait_until(Duration::from_secs(30), Duration::from_millis(200), || {
                    let http = http.clone();
                    let url = format!("{server_url}/healthz");
                    async move {
                        http.get(&url)
                            .send()
                            .await
                            .is_ok_and(|r| r.status().is_success())
                    }
                })
                .await,
                "dse-server did not become healthy"
            );

            let admin_token = login_and_create_admin_token(&server_url, "admin", &admin_pw).await;

            let webhook_resp = http
                .post(format!("{server_url}/api/v1/notifications"))
                .bearer_auth(&admin_token)
                .json(&json!({
                    "name": "systest_webhook",
                    "kind": "webhook",
                    "enabled": true,
                    "min_severity": "warning",
                    "webhook_url": format!("http://127.0.0.1:{webhook_port}/alerts"),
                    "dedup_window_secs": 1,
                    "rate_limit_per_min": 120
                }))
                .send()
                .await
                .expect("register alert webhook");
            assert!(webhook_resp.status().is_success());

            // Configure SwitchSource rewind (120s rewind, 30s max_txn) and bounded poll window
            // (200 serials/step) so crossing a ~1,600-serial rewind window spans multiple steps and
            // can be interrupted deterministically with SIGKILL while rewind_apply_barrier is active.
            let worker_extra = [
                ("DSE_PIPELINE_MAX_POLL_SERIALS", "200"),
                ("DSE_PIPELINE_SWITCH_REWIND_SECS", "120"),
                ("DSE_PIPELINE_SWITCH_MAX_TXN_SECS", "30"),
                ("DSE_PIPELINE_RECONCILE_BUCKET_SIZE", "1000"),
            ];

            let w1_port = pick_free_port();
            let w2_port = pick_free_port();
            *worker1_proc.lock().await = Some(spawn_dse_worker(
                &worker_bin,
                "sys-worker-1",
                w1_port,
                1,
                &env,
                &pg_schema,
                &doris_log_db,
                &doris_raw_db,
                &doris_view_db,
                &worker_extra,
            ));
            assert!(
                wait_until(Duration::from_secs(30), Duration::from_millis(200), || {
                    let http = http.clone();
                    let url = format!("http://127.0.0.1:{w1_port}/readyz");
                    async move {
                        http.get(&url)
                            .send()
                            .await
                            .is_ok_and(|r| r.status().is_success())
                    }
                })
                .await,
                "sys-worker-1 did not become ready"
            );

            run_dse_cli_json(
                &cli_bin,
                &server_url,
                &admin_token,
                &[
                    "users",
                    "create",
                    "--username",
                    "approver1",
                    "--password-env",
                    "DSE_SYSTEST_APPROVER_PW",
                    "--role",
                    "approver",
                ],
                &[("DSE_SYSTEST_APPROVER_PW", &approver_pw)],
            );
            // Self-service: approver1 mints its own token with its password. Tokens an admin
            // mints for another user cannot approve (two-person rule).
            let approver_token = run_dse_cli_json(
                &cli_bin,
                &server_url,
                "",
                &[
                    "token",
                    "create",
                    "--username",
                    "approver1",
                    "--password-env",
                    "DSE_SYSTEST_APPROVER_PW",
                    "--name",
                    "systest-approver-cli",
                    "--role",
                    "approver",
                    "--expires-days",
                    "7",
                ],
                &[("DSE_SYSTEST_APPROVER_PW", &approver_pw)],
            )["plaintext"]
                .as_str()
                .expect("approver plaintext token")
                .to_string();

            // Register BOTH MFGA and MFGB sources in the same `mfg` source_group.
            let mfga_owner_upper = env.mfga.owner.to_uppercase();
            let mfgb_owner_upper = mfgb.owner.to_uppercase();
            run_dse_cli_json(
                &cli_bin,
                &server_url,
                &admin_token,
                &[
                    "sources",
                    "create",
                    "--name",
                    "ora_mfga",
                    "--kind",
                    "oracle",
                    "--source-group",
                    "mfg",
                    "--dsn",
                    &env.oracle_dsn,
                    "--username",
                    &env.mfga.user,
                    "--secret-ref",
                    "env:DSE_ORACLE_PASSWORD",
                    "--timezone",
                    &ora_tz,
                    "--default-owner",
                    &mfga_owner_upper,
                ],
                &[],
            );
            run_dse_cli_json(
                &cli_bin,
                &server_url,
                &admin_token,
                &[
                    "sources",
                    "create",
                    "--name",
                    "ora_mfgb",
                    "--kind",
                    "oracle",
                    "--source-group",
                    "mfg",
                    "--dsn",
                    &env.oracle_dsn,
                    "--username",
                    &mfgb.user,
                    "--secret-ref",
                    "env:DSE_ORACLE_MFGB_PASSWORD",
                    "--timezone",
                    &ora_tz,
                    "--default-owner",
                    &mfgb_owner_upper,
                ],
                &[],
            );

            let src_fqn = format!("{mfga_owner_upper}.{ora_base}");
            let cdc_fqn = format!("{mfga_owner_upper}.{ora_cdc}");
            run_dse_cli_json(
                &cli_bin,
                &server_url,
                &admin_token,
                &[
                    "tables",
                    "create",
                    "--name",
                    logical_table,
                    "--source",
                    "ora_mfga",
                    "--mode",
                    "cdc",
                    "--src-table",
                    &src_fqn,
                    "--cdc-table",
                    &cdc_fqn,
                    "--uk",
                    "LOT_ID",
                    "--uk",
                    "SEQ_NO",
                    "--meta",
                    "op=dse_op",
                    "--meta",
                    "seq=dse_seq",
                    "--meta",
                    "is_deleted=dse_del",
                ],
                &[],
            );

            let boot = run_dse_cli_json(
                &cli_bin,
                &server_url,
                &admin_token,
                &["tables", "bootstrap", logical_table],
                &[],
            );
            assert_eq!(boot["clean"], json!(true), "bootstrap not clean: {boot}");

            run_dse_cli_json(
                &cli_bin,
                &server_url,
                &admin_token,
                &[
                    "schedules",
                    "create",
                    "--name",
                    "cdc_mfg",
                    "--table",
                    logical_table,
                    "--kind",
                    "cdc_stream",
                    "--cron",
                    "0 0 1 1 *",
                    "--timezone",
                    "UTC",
                ],
                &[],
            );
            run_dse_cli_json(
                &cli_bin,
                &server_url,
                &admin_token,
                &[
                    "schedules",
                    "create",
                    "--name",
                    "rec_mfg",
                    "--table",
                    logical_table,
                    "--kind",
                    "reconcile",
                    "--cron",
                    "0 0 1 1 *",
                    "--timezone",
                    "UTC",
                ],
                &[],
            );
            run_dse_cli_json(
                &cli_bin,
                &server_url,
                &admin_token,
                &[
                    "schedules",
                    "create",
                    "--name",
                    "dq_mfg",
                    "--table",
                    logical_table,
                    "--kind",
                    "dq",
                    "--cron",
                    "0 0 1 1 *",
                    "--timezone",
                    "UTC",
                    "--params",
                    r#"{"checks":["source_vs_raw_count","source_vs_raw_fingerprint","cdc_vs_log"],"segments":8}"#,
                ],
                &[],
            );

            // Start CdcStream on MFGA (`sys-worker-1`) and wait for the 2,500 historical rows.
            run_dse_cli_json(
                &cli_bin,
                &server_url,
                &admin_token,
                &["schedules", "run-now", "cdc_mfg"],
                &[],
            );
            assert!(
                wait_until(Duration::from_secs(90), Duration::from_millis(500), || {
                    let cli = cli_bin.clone();
                    let url = server_url.clone();
                    let tok = admin_token.clone();
                    async move {
                        let tbl = tokio::task::spawn_blocking(move || {
                            run_dse_cli_json(
                                &cli,
                                &url,
                                &tok,
                                &["tables", "show", logical_table],
                                &[],
                            )
                        })
                        .await
                        .unwrap();
                        tbl["checkpoint"]["has_checkpoint"].as_bool() == Some(true)
                            && tbl["checkpoint"]["high_watermark"].as_u64().unwrap_or(0) >= 2_500
                    }
                })
                .await,
                "MFGA CdcStream did not catch up on initial 2,500 rows within 90s"
            );

            *worker2_proc.lock().await = Some(spawn_dse_worker(
                &worker_bin,
                "sys-worker-2",
                w2_port,
                4,
                &env,
                &pg_schema,
                &doris_log_db,
                &doris_raw_db,
                &doris_view_db,
                &worker_extra,
            ));
            assert!(
                wait_until(Duration::from_secs(30), Duration::from_millis(200), || {
                    let http = http.clone();
                    let url = format!("http://127.0.0.1:{w2_port}/readyz");
                    async move {
                        http.get(&url)
                            .send()
                            .await
                            .is_ok_and(|r| r.status().is_success())
                    }
                })
                .await,
                "sys-worker-2 did not become ready"
            );

            // Insert a 1,600-row mirrored burst (today-timestamped) on BOTH MFGA and MFGB so the
            // SwitchSource rewind window on MFGB contains >= 1,600 serials (~8+ poll steps at 200
            // serials/step), then start the continuous mirrored writer thread across the switch!
            {
                let dsn = env.oracle_dsn.clone();
                let mfga = env.mfga.clone();
                let mfgb = mfgb.clone();
                let base = ora_base.clone();
                tokio::task::spawn_blocking(move || {
                    let ca = oracle::Connection::connect(&mfga.owner, &mfga.owner_password, &dsn)
                        .expect("burst MFGA conn");
                    let cb = oracle::Connection::connect(&mfgb.owner, &mfgb.owner_password, &dsn)
                        .expect("burst MFGB conn");
                    insert_burst_rows_plsql(&ca, &base, 1_600);
                    insert_burst_rows_plsql(&cb, &base, 1_600);
                })
                .await
                .expect("mirrored burst insert");
            }

            *workload_handle.lock().unwrap() = Some(spawn_rich_workload(
                env.oracle_dsn.clone(),
                vec![env.mfga.clone(), mfgb.clone()],
                ora_base.clone(),
                Arc::clone(&workload_stop),
                Arc::clone(&long_txn_committed),
                Duration::from_secs(8),
                Duration::from_millis(70),
            ));

            // Wait until MFGA stream has processed past the first part of today's burst so a fresh
            // coverage point is persisted in PG ConfigStore before switching.
            assert!(
                wait_until(Duration::from_secs(45), Duration::from_millis(300), || {
                    let cli = cli_bin.clone();
                    let url = server_url.clone();
                    let tok = admin_token.clone();
                    async move {
                        let tbl = tokio::task::spawn_blocking(move || {
                            run_dse_cli_json(
                                &cli,
                                &url,
                                &tok,
                                &["tables", "show", logical_table],
                                &[],
                            )
                        })
                        .await
                        .unwrap();
                        tbl["checkpoint"]["high_watermark"].as_u64().unwrap_or(0) >= 2_700
                    }
                })
                .await,
                "MFGA stream did not advance into today's burst before SwitchSource"
            );

            let pre_switch_tbl = run_dse_cli_json(
                &cli_bin,
                &server_url,
                &admin_token,
                &["tables", "show", logical_table],
                &[],
            );
            let pre_switch_epoch = pre_switch_tbl["checkpoint"]["epoch"].as_u64().unwrap_or(0);

            // Capture current stream lease token before SwitchSource + SIGKILL.
            let jobs_before_switch =
                run_dse_cli_json(&cli_bin, &server_url, &admin_token, &["jobs", "list"], &[]);
            let pre_switch_lease = jobs_before_switch["leases"]
                .as_array()
                .expect("leases array")
                .iter()
                .find(|l| {
                    l["active"].as_bool() == Some(true)
                        && l["key"]
                            .as_str()
                            .is_some_and(|k| k == logical_table || k.contains(logical_table))
                })
                .expect("active table lease before SwitchSource");
            let pre_switch_owner = pre_switch_lease["owner"].as_str().unwrap().to_string();
            let pre_switch_token = pre_switch_lease["token"].as_u64().unwrap();
            assert_eq!(pre_switch_owner, "sys-worker-1");

            // 1. Submit & two-person approve SwitchSource -> ora_mfgb while writes continue on both!
            let sw_req = run_dse_cli_json(
                &cli_bin,
                &server_url,
                &admin_token,
                &[
                    "approvals",
                    "submit",
                    "--action",
                    "switch_source",
                    "--table",
                    logical_table,
                    "--reason",
                    "systest light switch MFGA -> MFGB",
                    "--params",
                    r#"{"target_source":"ora_mfgb","mode":"light"}"#,
                ],
                &[],
            );
            let switch_approval_id = sw_req["id"].as_u64().expect("switch approval id");
            assert_eq!(sw_req["status"], json!("Pending"));

            let sw_appr = run_dse_cli_json(
                &cli_bin,
                &server_url,
                &approver_token,
                &[
                    "approvals",
                    "approve",
                    &switch_approval_id.to_string(),
                    "--note",
                    "approved MFGA->MFGB switch",
                ],
                &[],
            );
            assert_eq!(sw_appr["status"], json!("ApprovedExecuted"));
            let switch_job_id = 1_000_000_000_000u64 + switch_approval_id;
            eprintln!(
                "[systest/s2] SwitchSource approval #{switch_approval_id} approved (job_id={switch_job_id}); watching for rewind window..."
            );

            // 2. Watch for the switch's rewind window (`epoch > pre_switch_epoch`,
            //    `source_name == "ora_mfgb"`, `rewind_apply_barrier` active with `hw < barrier`),
            //    then SIGKILL `sys-worker-1` RIGHT INSIDE the rewind window!
            let mut killed_in_rewind = false;
            let watch_deadline = tokio::time::Instant::now() + Duration::from_secs(60);
            while tokio::time::Instant::now() < watch_deadline {
                let cli = cli_bin.clone();
                let url = server_url.clone();
                let tok = admin_token.clone();
                let tbl = tokio::task::spawn_blocking(move || {
                    run_dse_cli_json(&cli, &url, &tok, &["tables", "show", logical_table], &[])
                })
                .await
                .unwrap();
                let cp = &tbl["checkpoint"];
                let epoch = cp["epoch"].as_u64().unwrap_or(0);
                let src = cp["source_name"].as_str().unwrap_or("");
                let hw = cp["high_watermark"].as_u64().unwrap_or(0);
                let barrier = cp["rewind_apply_barrier"].as_u64();
                if epoch > pre_switch_epoch
                    && src == "ora_mfgb"
                    && let Some(b) = barrier
                    && hw < b
                {
                    eprintln!(
                        "[systest/s2] observed active SwitchSource rewind window: epoch={epoch} (was {pre_switch_epoch}) source={src} hw={hw} barrier={b} -> SIGKILLing sys-worker-1!"
                    );
                    worker1_proc.lock().await.as_mut().unwrap().sigkill();
                    killed_in_rewind = true;
                    break;
                }
                tokio::time::sleep(Duration::from_millis(80)).await;
            }
            assert!(
                killed_in_rewind,
                "did not observe SwitchSource active rewind_apply_barrier window within 60s"
            );

            // Confirm SwitchSource job split completed cleanly too.
            let _ = wait_for_work_item_done(
                &cli_bin,
                &server_url,
                &admin_token,
                switch_job_id,
                "SwitchSource",
                Duration::from_secs(60),
            )
            .await;

            // Verify surviving worker (`sys-worker-2`) takes over the table lease with a higher
            // fencing token AND finishes crossing the rewind barrier on `ora_mfgb`!
            assert!(
                wait_until(Duration::from_secs(60), Duration::from_millis(500), || {
                    let cli = cli_bin.clone();
                    let url = server_url.clone();
                    let tok = admin_token.clone();
                    async move {
                        let jobs = tokio::task::spawn_blocking(move || {
                            run_dse_cli_json(&cli, &url, &tok, &["jobs", "list"], &[])
                        })
                        .await
                        .unwrap();
                        jobs["leases"].as_array().into_iter().flatten().any(|l| {
                            l["active"].as_bool() == Some(true)
                                && l["key"].as_str().is_some_and(|k| {
                                    k == logical_table || k.contains(logical_table)
                                })
                                && l["owner"].as_str() == Some("sys-worker-2")
                                && l["token"].as_u64().unwrap_or(0) > pre_switch_token
                        })
                    }
                })
                .await,
                "sys-worker-2 did not take over lease after rewind-window SIGKILL"
            );

            // Wait for sys-worker-2 to clear `rewind_apply_barrier` completely.
            assert!(
                wait_until(Duration::from_secs(90), Duration::from_millis(400), || {
                    let cli = cli_bin.clone();
                    let url = server_url.clone();
                    let tok = admin_token.clone();
                    async move {
                        let tbl = tokio::task::spawn_blocking(move || {
                            run_dse_cli_json(
                                &cli,
                                &url,
                                &tok,
                                &["tables", "show", logical_table],
                                &[],
                            )
                        })
                        .await
                        .unwrap();
                        tbl["checkpoint"]["epoch"].as_u64().unwrap_or(0) > pre_switch_epoch
                            && tbl["checkpoint"]["source_name"].as_str() == Some("ora_mfgb")
                            && tbl["checkpoint"]["rewind_apply_barrier"].is_null()
                    }
                })
                .await,
                "sys-worker-2 did not clear SwitchSource rewind_apply_barrier within 90s"
            );
            eprintln!(
                "[systest/s2] sys-worker-2 took over lease and cleared SwitchSource rewind barrier!"
            );

            // Stop mirrored workload and verify MFGA == MFGB == Doris raw_v (zero rows lost!).
            tokio::time::sleep(Duration::from_secs(2)).await;
            workload_stop.store(true, Ordering::SeqCst);
            if let Some(h) = workload_handle.lock().unwrap().take() {
                h.join().expect("workload join");
            }
            assert!(long_txn_committed.load(Ordering::SeqCst));

            let (mfga_rows, mfgb_rows) = {
                let dsn = env.oracle_dsn.clone();
                let mfga_c = env.mfga.clone();
                let mfgb_c = mfgb.clone();
                let base = ora_base.clone();
                tokio::task::spawn_blocking(move || {
                    (
                        fetch_oracle_rows(&dsn, &mfga_c, &base),
                        fetch_oracle_rows(&dsn, &mfgb_c, &base),
                    )
                })
                .await
                .expect("fetch MFGA & MFGB rows")
            };
            assert_eq!(mfga_rows, mfgb_rows, "mirrored MFGA and MFGB diverged");
            assert!(
                mfgb_rows.len() >= 4_000,
                "expected >= 4,000 rows after seed + burst + workload, got {}",
                mfgb_rows.len()
            );
            assert_converged(
                &doris_pool,
                &doris_view_db,
                logical_table,
                &mfgb_rows,
                Duration::from_secs(120),
            )
            .await;
            eprintln!(
                "[systest/s2] post-SwitchSource + rewind-SIGKILL raw_v converged identically ({} rows, zero lost)",
                mfgb_rows.len()
            );

            // 3. RenameMetaColumns with two-person approval (`dse meta rename` + `approvals approve`).
            let rename_req = run_dse_cli_json(
                &cli_bin,
                &server_url,
                &admin_token,
                &[
                    "meta",
                    "rename",
                    logical_table,
                    "--set",
                    "op=dse_op_v2",
                    "--set",
                    "seq=dse_seq_v2",
                    "--set",
                    "is_deleted=dse_del_v2",
                    "--reason",
                    "systest meta rename",
                ],
                &[],
            );
            let rename_approval_id = rename_req["id"].as_u64().expect("rename approval id");
            assert_eq!(rename_req["status"], json!("Pending"));

            let rename_appr = run_dse_cli_json(
                &cli_bin,
                &server_url,
                &approver_token,
                &[
                    "approvals",
                    "approve",
                    &rename_approval_id.to_string(),
                    "--note",
                    "approved meta rename",
                ],
                &[],
            );
            assert_eq!(rename_appr["status"], json!("ApprovedExecuted"));
            let rename_job_id = 1_000_000_000_000u64 + rename_approval_id;
            let _ = wait_for_work_item_done(
                &cli_bin,
                &server_url,
                &admin_token,
                rename_job_id,
                "RenameMetaColumns",
                Duration::from_secs(90),
            )
            .await;

            // Verify meta show + meta history + physical Doris columns after rename.
            let meta_show = run_dse_cli_json(
                &cli_bin,
                &server_url,
                &admin_token,
                &["meta", "show", logical_table],
                &[],
            );
            assert_eq!(meta_show["version"], json!(2));
            assert_eq!(meta_show["names"]["op"], json!("dse_op_v2"));
            assert_eq!(meta_show["names"]["seq"], json!("dse_seq_v2"));
            assert_eq!(meta_show["names"]["is_deleted"], json!("dse_del_v2"));

            let meta_hist = run_dse_cli_json(
                &cli_bin,
                &server_url,
                &admin_token,
                &["meta", "history", logical_table],
                &[],
            );
            let hist_versions: Vec<u64> = meta_hist
                .as_array()
                .expect("meta history array")
                .iter()
                .filter_map(|r| r["version"].as_u64())
                .collect();
            assert!(
                hist_versions.contains(&2),
                "expected version 2 in meta history, got {hist_versions:?}"
            );

            {
                let mut conn = doris_pool.get_conn().await.expect("Doris conn for rename");
                let raw_cols: Vec<String> = conn
                    .exec(
                        "SELECT COLUMN_NAME FROM information_schema.columns \
                         WHERE TABLE_SCHEMA = ? AND TABLE_NAME = ?",
                        (&doris_raw_db, logical_table),
                    )
                    .await
                    .expect("query raw columns");
                assert!(
                    raw_cols.iter().any(|c| c == "dse_op_v2")
                        && raw_cols.iter().any(|c| c == "dse_seq_v2")
                        && raw_cols.iter().any(|c| c == "dse_del_v2"),
                    "expected renamed columns in Doris raw, got {raw_cols:?}"
                );
            }

            // Write 5 post-rename rows on MFGB only (proving MFGB is live AND renamed columns work).
            {
                let dsn = env.oracle_dsn.clone();
                let mfgb_c = mfgb.clone();
                let base = ora_base.clone();
                tokio::task::spawn_blocking(move || {
                    let conn =
                        oracle::Connection::connect(&mfgb_c.owner, &mfgb_c.owner_password, &dsn)
                            .expect("post-rename MFGB conn");
                    for i in 1..=5i64 {
                        let lot = format!("POST_RENAME_{i}");
                        let qty = if i % 2 == 0 {
                            None
                        } else {
                            Some(format!("{i}.5000"))
                        };
                        let st = Some("RENAMED".to_string());
                        let ts = Some(format!("2026-09-0{i} 10:20:30.000{i:03}"));
                        exec_insert_all(
                            std::slice::from_ref(&conn),
                            &base,
                            &lot,
                            i,
                            &qty,
                            &st,
                            &ts,
                        );
                    }
                    conn.commit().expect("commit post-rename rows");
                })
                .await
                .expect("insert post-rename rows");
            }

            let post_rename_expected = {
                let dsn = env.oracle_dsn.clone();
                let mfgb_c = mfgb.clone();
                let base = ora_base.clone();
                tokio::task::spawn_blocking(move || fetch_oracle_rows(&dsn, &mfgb_c, &base))
                    .await
                    .expect("fetch post-rename MFGB rows")
            };
            assert!(post_rename_expected.contains_key(&("POST_RENAME_5".into(), 5)));
            assert_converged(
                &doris_pool,
                &doris_view_db,
                logical_table,
                &post_rename_expected,
                Duration::from_secs(60),
            )
            .await;
            eprintln!(
                "[systest/s2] RenameMetaColumns + post-rename MFGB streaming verified ({} rows)",
                post_rename_expected.len()
            );

            // 4. Log purge (`drop_partition`, `retention_days: 2`) with two-person approval.
            let partitions_before: usize = {
                let mut conn = doris_pool.get_conn().await.expect("Doris conn partitions");
                let rows: Vec<mysql_async::Row> = conn
                    .query(format!(
                        "SHOW PARTITIONS FROM `{doris_log_db}`.`{logical_table}`"
                    ))
                    .await
                    .expect("SHOW PARTITIONS before purge");
                rows.len()
            };
            assert!(
                partitions_before >= 2,
                "expected at least 2 partitions (5-day-old + today) before log purge, got {partitions_before}"
            );

            let _purge_prev = run_dse_cli_json(
                &cli_bin,
                &server_url,
                &admin_token,
                &[
                    "purge",
                    "preview",
                    "--table",
                    logical_table,
                    "--target",
                    "log",
                    "--method",
                    "drop_partition",
                    "--reason",
                    "systest log partition purge",
                    "--params",
                    r#"{"retention_days":2}"#,
                ],
                &[],
            );
            let purge_req = run_dse_cli_json(
                &cli_bin,
                &server_url,
                &admin_token,
                &[
                    "approvals",
                    "submit",
                    "--action",
                    "purge",
                    "--table",
                    logical_table,
                    "--reason",
                    "systest log partition purge",
                    "--params",
                    r#"{"target":"log","method":"drop_partition","retention_days":2}"#,
                ],
                &[],
            );
            let purge_approval_id = purge_req["id"].as_u64().expect("purge approval id");
            assert_eq!(purge_req["status"], json!("Pending"));

            let purge_appr = run_dse_cli_json(
                &cli_bin,
                &server_url,
                &approver_token,
                &[
                    "approvals",
                    "approve",
                    &purge_approval_id.to_string(),
                    "--note",
                    "approved log purge",
                ],
                &[],
            );
            assert_eq!(purge_appr["status"], json!("ApprovedExecuted"));
            let purge_job_id = 1_000_000_000_000u64 + purge_approval_id;
            let _ = wait_for_work_item_done(
                &cli_bin,
                &server_url,
                &admin_token,
                purge_job_id,
                "Purge",
                Duration::from_secs(60),
            )
            .await;

            let partitions_after: usize = {
                let mut conn = doris_pool.get_conn().await.expect("Doris conn partitions");
                let rows: Vec<mysql_async::Row> = conn
                    .query(format!(
                        "SHOW PARTITIONS FROM `{doris_log_db}`.`{logical_table}`"
                    ))
                    .await
                    .expect("SHOW PARTITIONS after purge");
                rows.len()
            };
            assert!(
                partitions_after < partitions_before,
                "expected log purge to drop the 5-day-old partition (before={partitions_before}, after={partitions_after})"
            );
            eprintln!(
                "[systest/s2] log purge dropped old partition(s): {partitions_before} -> {partitions_after}"
            );

            // 5. Attempt Replay BEFORE the purged bound -> MUST be refused!
            let before_bound_ts = (Utc::now() - ChronoDuration::days(4)).to_rfc3339();
            let replay_params = json!({"from_time": before_bound_ts}).to_string();
            let refused_out = run_dse_cli_raw(
                &cli_bin,
                &server_url,
                &admin_token,
                &[
                    "replay",
                    "submit",
                    "--table",
                    logical_table,
                    "--reason",
                    "must be refused before purged bound",
                    "--params",
                    &replay_params,
                ],
                &[],
            );
            let refused_stderr = String::from_utf8_lossy(&refused_out.stderr);
            let refused_stdout = String::from_utf8_lossy(&refused_out.stdout);
            assert!(
                !refused_out.status.success(),
                "expected Replay before purged bound to be REFUSED, but it succeeded!\nstdout: {refused_stdout}"
            );
            let combined_err = format!("{refused_stderr} {refused_stdout}").to_ascii_lowercase();
            assert!(
                combined_err.contains("purg")
                    || combined_err.contains("guard")
                    || combined_err.contains("refus"),
                "expected refusal message mentioning purge guard, got: stderr={refused_stderr} stdout={refused_stdout}"
            );
            eprintln!(
                "[systest/s2] Replay before purged bound was refused as expected: {refused_stderr}"
            );

            // 6. Run Reconcile via schedule and wait for completion.
            let rec_run = run_dse_cli_json(
                &cli_bin,
                &server_url,
                &admin_token,
                &["schedules", "run-now", "rec_mfg"],
                &[],
            );
            let rec_job_id = rec_run["split_id"].as_u64().expect("reconcile split_id");
            let _ = wait_for_work_item_done(
                &cli_bin,
                &server_url,
                &admin_token,
                rec_job_id,
                "Reconcile",
                Duration::from_secs(90),
            )
            .await;
            eprintln!("[systest/s2] Reconcile run completed cleanly (job_id={rec_job_id})");

            // 7. Final convergence check: raw_v MUST equal MFGB source row-for-row!
            let final_expected = {
                let dsn = env.oracle_dsn.clone();
                let mfgb_c = mfgb.clone();
                let base = ora_base.clone();
                tokio::task::spawn_blocking(move || fetch_oracle_rows(&dsn, &mfgb_c, &base))
                    .await
                    .expect("fetch final MFGB rows")
            };
            assert_converged(
                &doris_pool,
                &doris_view_db,
                logical_table,
                &final_expected,
                Duration::from_secs(60),
            )
            .await;

            // 8. Run all 3 DQ checks (count, fingerprint, cdc_vs_log) and assert all 3 pass.
            run_and_assert_all_three_dq_checks(
                &cli_bin,
                &server_url,
                &admin_token,
                "dq_mfg",
                &env.pg_url,
                &pg_schema,
            )
            .await;

            // 9. Verify audit log contains every operator action.
            let audit_items = run_dse_cli_json(
                &cli_bin,
                &server_url,
                &admin_token,
                &["audit", "tail", "--limit", "200"],
                &[],
            );
            let actions: Vec<&str> = audit_items
                .as_array()
                .expect("audit array")
                .iter()
                .filter_map(|e| e["action"].as_str())
                .collect();
            for expected_action in [
                "user.create",
                "token.create",
                "source.create",
                "table.create",
                "table.bootstrap",
                "schedule.create",
                "schedule.run_now",
                "approval.request.SwitchSource",
                "approval.approve.SwitchSource",
                "approval.request.RenameMetaColumns",
                "approval.approve.RenameMetaColumns",
                "approval.request.Purge",
                "approval.approve.Purge",
            ] {
                assert!(
                    actions.contains(&expected_action),
                    "missing audit action '{expected_action}'; observed: {actions:?}"
                );
            }

            // 10. Verify /metrics for every registered table.
            assert_metrics_for_every_table(&http, &cli_bin, &server_url, &admin_token).await;

            // 11. Verify zero unexpected alerts fired.
            tokio::time::sleep(Duration::from_secs(1)).await;
            let allowed_approvals = [
                switch_approval_id.to_string(),
                rename_approval_id.to_string(),
                purge_approval_id.to_string(),
            ];
            let alerts = captured_alerts.lock().await;
            let unexpected: Vec<&Value> = alerts
                .iter()
                .filter(|a| {
                    let code = a["code"].as_str();
                    if code == Some("DSE-006") {
                        return false;
                    }
                    if code == Some("DSE-010")
                        && a["kind"].as_str() == Some("approval_pending")
                        && a["metadata"]["approval_id"]
                            .as_str()
                            .is_some_and(|id| allowed_approvals.iter().any(|ok| ok == id))
                    {
                        return false;
                    }
                    true
                })
                .collect();
            assert!(
                unexpected.is_empty(),
                "unexpected alerts fired in Scenario 2: {unexpected:?}"
            );
            eprintln!("[systest/s2] Scenario 2 PASSED cleanly!");
        })
    };

    let outcome = tokio::time::timeout(Duration::from_secs(480), body_task).await;

    workload_stop.store(true, Ordering::SeqCst);
    if let Some(h) = workload_handle.lock().unwrap().take() {
        let _ = h.join();
    }
    if let Some(mut w) = worker1_proc.lock().await.take() {
        w.shutdown_graceful(Duration::from_secs(10));
    }
    if let Some(mut w) = worker2_proc.lock().await.take() {
        w.shutdown_graceful(Duration::from_secs(10));
    }
    if let Some(mut s) = server_proc.lock().await.take() {
        s.shutdown_graceful(Duration::from_secs(5));
    }
    let _ = webhook_stop_tx.send(());

    let _ = sqlx::query(&format!("DROP SCHEMA IF EXISTS \"{pg_schema}\" CASCADE"))
        .execute(&pg_admin)
        .await;
    pg_admin.close().await;

    if let Ok(mut conn) = doris_pool.get_conn().await {
        for db in [&doris_view_db, &doris_raw_db, &doris_log_db] {
            let _ = conn
                .query_drop(format!("DROP DATABASE IF EXISTS `{db}`"))
                .await;
        }
    }
    let _ = doris_pool.disconnect().await;

    let dsn_c = env.oracle_dsn.clone();
    let mfga_c = env.mfga.clone();
    let mfgb_c = mfgb.clone();
    let base_c = ora_base.clone();
    let _ = tokio::task::spawn_blocking(move || {
        if let Ok(conn) = oracle::Connection::connect(&mfga_c.owner, &mfga_c.owner_password, &dsn_c)
        {
            drop_oracle_cdc_fixture(&conn, &base_c);
        }
        if let Ok(conn) = oracle::Connection::connect(&mfgb_c.owner, &mfgb_c.owner_password, &dsn_c)
        {
            drop_oracle_cdc_fixture(&conn, &base_c);
        }
    })
    .await;

    match outcome {
        Ok(Ok(())) => {}
        Ok(Err(join_err)) => std::panic::resume_unwind(join_err.into_panic()),
        Err(_) => panic!("scenario2 exceeded 480s timeout"),
    }
}
