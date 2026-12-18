#![cfg(feature = "it")]
//! End-to-end operator-flow system test driving the real compiled binaries (`dse-server`,
//! two `dse-worker` processes, and `dse` CLI) with zero test-only shortcuts:
//!
//! 1. Build real `dse-server`, `dse-worker`, and `dse` binaries.
//! 2. Provision isolated random PG schema, Doris DBs (`_log`, `_raw`, `_v`), and Oracle source/CDC
//!    table + trigger + sequence.
//! 3. Start `dse-server` (PG mode + Doris bootstrapper) and two `dse-worker` binaries (PG coord +
//!    PG state, random `127.0.0.1` ports) plus a local `127.0.0.1` webhook alert listener.
//! 4. Authenticate as the bootstrapped admin through `/login` + `/tokens` (real browser flow) and
//!    drive everything via `dse` CLI over `/api/v1/*`:
//!    - create `approver1` user + API token (two-person approval)
//!    - create Oracle source (secret by `env:` reference)
//!    - create CDC table binding with renamed metadata columns (`op`, `seq`, `is_deleted`)
//!    - bootstrap the table and verify clean DDL status
//!    - create `CdcStream` and `DQ` schedules, start `CdcStream`
//!    - run concurrent Oracle I/U/D workload including a long uncommitted transaction
//!    - submit & approve `DataInit` (two-person) and verify completion while streaming
//!    - kill the active stream-owning worker with `SIGKILL` mid-stream and verify lease takeover
//!    - stop workload, verify `raw_v` == Oracle source row-for-row, run `DQ` and verify `pass`,
//!      verify audit log has every action, verify `/metrics` lag <= threshold, and verify no alert
//!      other than optional `DSE-006` (LeaseLost) fired.
//! 5. Unconditionally terminate all spawned processes and drop the PG schema, Doris DBs, and
//!    Oracle objects.

use axum::extract::State;
use axum::http::StatusCode;
use axum::routing::post;
use axum::{Json, Router};
use dse_systest::{extract_api_token_from_html, parse_set_cookie_value, parse_table_lag_seconds};
use mysql_async::prelude::Queryable;
use mysql_async::{OptsBuilder, Pool as DorisPool};
use serde_json::{Value, json};
use sqlx::Row;
use sqlx::postgres::PgPoolOptions;
use std::collections::BTreeMap;
use std::net::TcpListener as StdTcpListener;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, SystemTime, UNIX_EPOCH};
use tokio::sync::{Mutex, oneshot};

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

fn build_real_binaries(root: &Path) -> (PathBuf, PathBuf, PathBuf) {
    let mut cmd = Command::new("cargo");
    cmd.current_dir(root)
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
        let _ = Command::new("kill")
            .args(["-TERM", &pid.to_string()])
            .status();
        let deadline = std::time::Instant::now() + timeout;
        loop {
            match c.try_wait() {
                Ok(Some(_)) => return,
                Ok(None) if std::time::Instant::now() < deadline => {
                    std::thread::sleep(Duration::from_millis(100));
                }
                _ => {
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

fn run_dse_cli_json(
    cli_bin: &Path,
    server_url: &str,
    token: &str,
    args: &[&str],
    extra_env: &[(&str, &str)],
) -> Value {
    let mut cmd = Command::new(cli_bin);
    cmd.args(["--server", server_url, "--json"])
        .args(args)
        .env("DSE_TOKEN", token);
    for (k, v) in extra_env {
        cmd.env(k, v);
    }
    let output = cmd.output().expect("spawn dse CLI");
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

    // 1. GET /login -> dse_csrf cookie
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

    // 2. POST /login -> dse_session + rotated dse_csrf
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

    // 2b. GET /tokens with session cookie to read the session's CSRF token from the form.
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

    // 3. POST /tokens -> plaintext admin API token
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

fn create_oracle_cdc_fixture(conn: &oracle::Connection, base: &str, reader_user: &str) {
    let cdc = format!("{base}_CDC");
    let seq = format!("{base}_SEQ");
    let trg = format!("{base}_TRG");
    conn.execute(
        &format!(
            "CREATE TABLE {base} ( \
                ID NUMBER(10) PRIMARY KEY, \
                CODE VARCHAR2(64), \
                QTY NUMBER(10) \
            )"
        ),
        &[],
    )
    .expect("create Oracle source table");
    conn.execute(
        &format!(
            "CREATE TABLE {cdc} ( \
                SERIAL_ID NUMBER(19) PRIMARY KEY, \
                OP_TYPE VARCHAR2(1) NOT NULL, \
                CDC_CREATED_AT TIMESTAMP(6) NOT NULL, \
                ID NUMBER(10) NOT NULL, \
                CODE VARCHAR2(64), \
                QTY NUMBER(10) \
            )"
        ),
        &[],
    )
    .expect("create Oracle CDC table");
    conn.execute(
        &format!("CREATE SEQUENCE {seq} START WITH 1 INCREMENT BY 1"),
        &[],
    )
    .expect("create Oracle CDC sequence");
    conn.execute(
        &format!(
            "CREATE OR REPLACE TRIGGER {trg} \
             AFTER INSERT OR UPDATE OR DELETE ON {base} \
             FOR EACH ROW \
             BEGIN \
               IF INSERTING THEN \
                 INSERT INTO {cdc} (SERIAL_ID, OP_TYPE, CDC_CREATED_AT, ID, CODE, QTY) \
                 VALUES ({seq}.NEXTVAL, 'I', SYSTIMESTAMP, :NEW.ID, :NEW.CODE, :NEW.QTY); \
               ELSIF UPDATING THEN \
                 INSERT INTO {cdc} (SERIAL_ID, OP_TYPE, CDC_CREATED_AT, ID, CODE, QTY) \
                 VALUES ({seq}.NEXTVAL, 'U', SYSTIMESTAMP, :NEW.ID, :NEW.CODE, :NEW.QTY); \
               ELSIF DELETING THEN \
                 INSERT INTO {cdc} (SERIAL_ID, OP_TYPE, CDC_CREATED_AT, ID, CODE, QTY) \
                 VALUES ({seq}.NEXTVAL, 'D', SYSTIMESTAMP, :OLD.ID, :OLD.CODE, :OLD.QTY); \
               END IF; \
             END;"
        ),
        &[],
    )
    .expect("create Oracle CDC trigger");
    conn.execute(&format!("GRANT SELECT ON {base} TO {reader_user}"), &[])
        .expect("grant SELECT on source table");
    conn.execute(&format!("GRANT SELECT ON {cdc} TO {reader_user}"), &[])
        .expect("grant SELECT on CDC table");

    // Seed 20 initial rows before CDC starts (gives DataInit snapshot baseline).
    for id in 1..=20i64 {
        let code = format!("SEED_{id:03}");
        let qty = id * 10;
        conn.execute(
            &format!("INSERT INTO {base} (ID, CODE, QTY) VALUES (:1, :2, :3)"),
            &[&id, &code, &qty],
        )
        .expect("seed Oracle row");
    }
    conn.commit().expect("commit seeded Oracle rows");
}

fn drop_oracle_cdc_fixture(conn: &oracle::Connection, base: &str) {
    let _ = conn.execute(&format!("DROP TRIGGER {base}_TRG"), &[]);
    let _ = conn.execute(&format!("DROP TABLE {base}_CDC PURGE"), &[]);
    let _ = conn.execute(&format!("DROP TABLE {base} PURGE"), &[]);
    let _ = conn.execute(&format!("DROP SEQUENCE {base}_SEQ"), &[]);
}

fn oracle_server_tz(conn: &oracle::Connection) -> String {
    let raw: String = conn
        .query_row_as("SELECT DBTIMEZONE FROM DUAL", &[])
        .unwrap_or_else(|_| "UTC".to_string());
    let t = raw.trim();
    if t == "+00:00" || t == "-00:00" || t.is_empty() {
        "UTC".to_string()
    } else if t == "+08:00" {
        "Asia/Taipei".to_string()
    } else {
        t.to_string()
    }
}

fn fetch_oracle_rows(
    dsn: &str,
    owner: &str,
    pw: &str,
    base: &str,
) -> BTreeMap<i64, (Option<String>, Option<i64>)> {
    let conn = oracle::Connection::connect(owner, pw, dsn).expect("connect Oracle for snapshot");
    let rows = conn
        .query(
            &format!("SELECT ID, CODE, QTY FROM {base} ORDER BY ID"),
            &[],
        )
        .expect("select Oracle source rows");
    let mut map = BTreeMap::new();
    for r in rows {
        let r = r.expect("read Oracle row");
        let id: i64 = r.get(0).expect("ID");
        let code: Option<String> = r.get(1).expect("CODE");
        let qty: Option<i64> = r.get(2).expect("QTY");
        map.insert(id, (code, qty));
    }
    map
}

async fn fetch_doris_raw_v_rows(
    pool: &DorisPool,
    raw_v_db: &str,
    table: &str,
) -> Result<BTreeMap<i64, (Option<String>, Option<i64>)>, String> {
    let mut conn = pool.get_conn().await.map_err(|e| e.to_string())?;
    let rows: Vec<(i64, Option<String>, Option<i64>)> = conn
        .query(format!(
            "SELECT `ID`, `CODE`, `QTY` FROM `{raw_v_db}`.`{table}` ORDER BY `ID`"
        ))
        .await
        .map_err(|e| e.to_string())?;
    let mut map = BTreeMap::new();
    for (id, code, qty) in rows {
        map.insert(id, (code, qty));
    }
    Ok(map)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn real_binaries_operator_flow_with_datainit_sigkill_failover_and_dq() {
    #[allow(deprecated)]
    let _ = rustls::crypto::ring::default_provider().install_default();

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
    let Some(pg_url) = get_req("DSE_PG_URL") else {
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
    let doris_be_host = std::env::var("DSE_DORIS_BE_HOST")
        .ok()
        .filter(|v| !v.is_empty());

    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    let tag = format!("{}_{}", std::process::id(), nanos % 1_000_000);
    let pg_schema = format!("dse_it_sys_{tag}");
    let doris_log_db = format!("dse_it_sys_{tag}_log");
    let doris_raw_db = format!("dse_it_sys_{tag}_raw");
    let doris_view_db = format!("dse_it_sys_{tag}_v");
    let ora_base = format!("SYS_ORD_{}", nanos % 100_000);
    let ora_cdc = format!("{ora_base}_CDC");
    let logical_table = "sys_orders";

    // 1. Build real binaries (`dse-server`, `dse-worker`, `dse`).
    let root = workspace_root();
    eprintln!("[systest] building real binaries (dse-server, dse-worker, dse)...");
    let (server_bin, worker_bin, cli_bin) =
        tokio::task::spawn_blocking(move || build_real_binaries(&root))
            .await
            .expect("build task");

    // 2. Provision isolated PG schema, Doris DBs, and Oracle source+CDC fixture.
    let pg_admin = PgPoolOptions::new()
        .max_connections(4)
        .connect(&pg_url)
        .await
        .expect("connect PG admin");
    sqlx::query(&format!("CREATE SCHEMA \"{pg_schema}\""))
        .execute(&pg_admin)
        .await
        .expect("create random PG schema");

    let doris_opts = OptsBuilder::default()
        .ip_or_hostname(doris_host.clone())
        .tcp_port(doris_port)
        .prefer_socket(false)
        .user(Some(doris_user.clone()))
        .pass((!doris_password.is_empty()).then_some(doris_password.clone()));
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
        let dsn = oracle_dsn.clone();
        let own = oracle_owner.clone();
        let pw = oracle_owner_password.clone();
        let rdr = oracle_user.clone();
        let base = ora_base.clone();
        tokio::task::spawn_blocking(move || {
            let conn = oracle::Connection::connect(&own, &pw, &dsn).expect("connect Oracle owner");
            create_oracle_cdc_fixture(&conn, &base, &rdr);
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
        let server_proc = Arc::clone(&server_proc);
        let worker1_proc = Arc::clone(&worker1_proc);
        let worker2_proc = Arc::clone(&worker2_proc);
        let workload_stop = Arc::clone(&workload_stop);
        let long_txn_committed = Arc::clone(&long_txn_committed);
        let workload_handle = Arc::clone(&workload_handle);
        let captured_alerts = Arc::clone(&captured_alerts);
        let doris_pool = doris_pool.clone();
        let pg_url = pg_url.clone();
        let pg_schema = pg_schema.clone();
        let doris_log_db = doris_log_db.clone();
        let doris_raw_db = doris_raw_db.clone();
        let doris_view_db = doris_view_db.clone();
        let oracle_dsn = oracle_dsn.clone();
        let oracle_owner = oracle_owner.clone();
        let oracle_owner_password = oracle_owner_password.clone();
        let ora_base = ora_base.clone();
        tokio::spawn(async move {
            // 3. Start real dse-server binary on random 127.0.0.1 port.
            let server_port = pick_free_port();
            let server_bind = format!("127.0.0.1:{server_port}");
            let server_url = format!("http://{server_bind}");
            let admin_pw = format!("SysAdmin!{tag}");
            let approver_pw = format!("SysAppr!{tag}");

            let mut srv_cmd = Command::new(&server_bin);
            srv_cmd
                .args([
                    "--bind",
                    &server_bind,
                    "--store-mode",
                    "pg",
                    "--pg-url",
                    &pg_url,
                    "--pg-schema",
                    &pg_schema,
                    "--bootstrap-admin",
                    "admin",
                    "--bootstrap-admin-password",
                    &admin_pw,
                ])
                .env("DSE_DORIS_MYSQL_HOST", &doris_host)
                .env("DSE_DORIS_MYSQL_PORT", doris_port.to_string())
                .env("DSE_DORIS_USER", &doris_user)
                .env("DSE_DORIS_PASSWORD", &doris_password)
                .env("DSE_DORIS_LOG_DB", &doris_log_db)
                .env("DSE_DORIS_RAW_DB", &doris_raw_db)
                .env("DSE_DORIS_RAW_V_DB", &doris_view_db)
                .env("DSE_DORIS_REPLICATION_NUM", "1")
                .env("DSE_ORACLE_PASSWORD", &oracle_password)
                .stdout(Stdio::inherit())
                .stderr(Stdio::inherit());
            if let Some(ref bh) = doris_be_host {
                srv_cmd.env("DSE_DORIS_BE_HOST", bh);
            }
            *server_proc.lock().await = Some(ManagedChild::new(
                "dse-server",
                srv_cmd.spawn().expect("spawn dse-server"),
            ));

            let http = reqwest::Client::builder()
                .timeout(Duration::from_secs(10))
                .build()
                .expect("reqwest client");
            let srv_ready = wait_until(Duration::from_secs(30), Duration::from_millis(200), || {
                let http = http.clone();
                let url = format!("{server_url}/healthz");
                async move {
                    http.get(&url)
                        .send()
                        .await
                        .is_ok_and(|r| r.status().is_success())
                }
            })
            .await;
            assert!(
                srv_ready,
                "dse-server did not become healthy on {server_url}"
            );
            eprintln!("[systest] dse-server ready at {server_url}");

            // 4. Acquire admin API token via real /login + /tokens operator flow.
            let admin_token = login_and_create_admin_token(&server_url, "admin", &admin_pw).await;

            // Register our local 127.0.0.1 webhook channel (warning+ so operational alerts including
            // DSE-006 LeaseLost / DSE-001 DqDiff / DSE-004 / DSE-005 are delivered).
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
            assert!(
                webhook_resp.status().is_success(),
                "POST /api/v1/notifications failed: {}",
                webhook_resp.status()
            );

            // 5. Start worker-1 (1 reader slot) first so it deterministically owns the CdcStream,
            //    then start worker-2 (4 reader slots) so DataInit is guaranteed to execute on the
            //    non-stream-owning worker (cross-process via shared PG ConfigStore control record),
            //    and worker-2 retains spare slots for DQ after worker-1 is SIGKILLed.
            let w1_port = pick_free_port();
            let w2_port = pick_free_port();
            let spawn_worker = |worker_id: &str, port: u16, reader_conc: usize| -> ManagedChild {
                let mut cmd = Command::new(&worker_bin);
                cmd.env("DSE_WORKER_ID", worker_id)
                    .env("DSE_WORKER_HOST", "127.0.0.1")
                    .env("DSE_WORKER_HEALTH_BIND", format!("127.0.0.1:{port}"))
                    .env("DSE_COORD_MODE", "pg")
                    .env("DSE_STATE_STORE_MODE", "pg")
                    .env("DSE_PG_URL", &pg_url)
                    .env("DSE_PG_URL_SECRET_REF", "env:DSE_PG_URL")
                    .env("DSE_PG_SCHEMA", &pg_schema)
                    .env("DSE_WORKER_HEARTBEAT_INTERVAL_SECS", "2")
                    .env("DSE_WORKER_HEARTBEAT_TTL_SECS", "8")
                    .env("DSE_WORKER_LEASE_TTL_SECS", "6")
                    .env("DSE_WORKER_LEASE_RENEW_INTERVAL_SECS", "2")
                    .env("DSE_WORKER_POLL_INTERVAL_MS", "200")
                    .env("DSE_WORKER_SHUTDOWN_DEADLINE_SECS", "15")
                    .env("DSE_WORKER_READER_CONCURRENCY", reader_conc.to_string())
                    .env("DSE_DORIS_MYSQL_HOST", &doris_host)
                    .env("DSE_DORIS_MYSQL_PORT", doris_port.to_string())
                    .env("DSE_DORIS_USER", &doris_user)
                    .env("DSE_DORIS_PASSWORD", &doris_password)
                    .env("DSE_DORIS_LOG_DB", &doris_log_db)
                    .env("DSE_DORIS_RAW_DB", &doris_raw_db)
                    .env("DSE_DORIS_RAW_V_DB", &doris_view_db)
                    .env("DSE_DORIS_REPLICATION_NUM", "1")
                    .env("DSE_ORACLE_PASSWORD", &oracle_password)
                    .env("RUST_LOG", "info,dse_worker=info,dse_pipeline=info")
                    .stdout(Stdio::inherit())
                    .stderr(Stdio::inherit());
                if let Some(ref bh) = doris_be_host {
                    cmd.env("DSE_DORIS_BE_HOST", bh);
                }
                ManagedChild::new(worker_id, cmd.spawn().expect("spawn dse-worker"))
            };

            *worker1_proc.lock().await = Some(spawn_worker("sys-worker-1", w1_port, 1));
            let w1_ready = wait_until(Duration::from_secs(30), Duration::from_millis(200), || {
                let http = http.clone();
                let url = format!("http://127.0.0.1:{w1_port}/readyz");
                async move {
                    http.get(&url)
                        .send()
                        .await
                        .is_ok_and(|r| r.status().is_success())
                }
            })
            .await;
            assert!(
                w1_ready,
                "sys-worker-1 did not become ready on port {w1_port}"
            );
            eprintln!("[systest] sys-worker-1 ready on port {w1_port}");

            // 6. Operator CLI setup: second user (approver1) + token, Oracle source, CDC table with
            //    renamed metadata columns, bootstrap, CdcStream schedule, and DQ schedule.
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
            let approver_tok_resp = run_dse_cli_json(
                &cli_bin,
                &server_url,
                &admin_token,
                &[
                    "tokens",
                    "create",
                    "--name",
                    "systest-approver-cli",
                    "--role",
                    "approver",
                    "--user",
                    "approver1",
                    "--expires-days",
                    "7",
                ],
                &[],
            );
            let approver_token = approver_tok_resp["plaintext"]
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
                    &oracle_dsn,
                    "--username",
                    &oracle_user,
                    "--secret-ref",
                    "env:DSE_ORACLE_PASSWORD",
                    "--timezone",
                    &ora_tz,
                ],
                &[],
            );

            let src_fqn = format!("{}.{ora_base}", oracle_owner.to_uppercase());
            let cdc_fqn = format!("{}.{ora_cdc}", oracle_owner.to_uppercase());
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
                    "ID",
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
            eprintln!("[systest] table '{logical_table}' bootstrapped cleanly: {boot}");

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
                ],
                &[],
            );

            // Start CdcStream via schedule run-now.
            run_dse_cli_json(
                &cli_bin,
                &server_url,
                &admin_token,
                &["schedules", "run-now", "cdc_sys_orders"],
                &[],
            );

            // 7. Start concurrent Oracle workload: random I/U/D + a long uncommitted transaction.
            {
                let dsn = oracle_dsn.clone();
                let own = oracle_owner.clone();
                let pw = oracle_owner_password.clone();
                let base = ora_base.clone();
                let stop = Arc::clone(&workload_stop);
                let long_done = Arc::clone(&long_txn_committed);
                *workload_handle.lock().unwrap() = Some(std::thread::spawn(move || {
                    let conn_main =
                        oracle::Connection::connect(&own, &pw, &dsn).expect("workload main conn");
                    let conn_long = oracle::Connection::connect(&own, &pw, &dsn)
                        .expect("workload long txn conn");

                    // Long uncommitted transaction claims a CDC SERIAL_ID early (creating an open hole).
                    let long_id: i64 = 9001;
                    let long_code = "LONG_TXN_ROW";
                    let long_qty: i64 = 777;
                    conn_long
                        .execute(
                            &format!("INSERT INTO {base} (ID, CODE, QTY) VALUES (:1, :2, :3)"),
                            &[&long_id, &long_code, &long_qty],
                        )
                        .expect("insert long txn row");

                    let mut rng: u64 = 0x5EED_CAFE_1234_5678;
                    let mut next_id: i64 = 21;
                    let mut live_ids: Vec<i64> = (1..=20).collect();
                    let mut ops = 0u64;
                    let long_start = std::time::Instant::now();

                    while !stop.load(Ordering::Relaxed) {
                        rng = rng
                            .wrapping_mul(6364136223846793005)
                            .wrapping_add(1442695040888963407);
                        let choice = (rng >> 32) % 10;
                        if choice < 5 || live_ids.len() < 10 {
                            let id = next_id;
                            next_id += 1;
                            let code = format!("W_INS_{id}");
                            let qty = ((rng >> 16) % 500) as i64;
                            conn_main
                                .execute(
                                    &format!(
                                        "INSERT INTO {base} (ID, CODE, QTY) VALUES (:1, :2, :3)"
                                    ),
                                    &[&id, &code, &qty],
                                )
                                .expect("workload insert");
                            conn_main.commit().expect("workload commit insert");
                            live_ids.push(id);
                        } else if choice < 8 {
                            let idx = ((rng >> 20) as usize) % live_ids.len();
                            let id = live_ids[idx];
                            let code = format!("W_UPD_{ops}");
                            let qty = ((rng >> 8) % 1000) as i64;
                            conn_main
                                .execute(
                                    &format!("UPDATE {base} SET CODE = :1, QTY = :2 WHERE ID = :3"),
                                    &[&code, &qty, &id],
                                )
                                .expect("workload update");
                            conn_main.commit().expect("workload commit update");
                        } else {
                            let idx = ((rng >> 20) as usize) % live_ids.len();
                            let id = live_ids.swap_remove(idx);
                            conn_main
                                .execute(&format!("DELETE FROM {base} WHERE ID = :1"), &[&id])
                                .expect("workload delete");
                            conn_main.commit().expect("workload commit delete");
                        }
                        ops += 1;

                        // Commit the long transaction after ~5s (and at least 15 ops) so hole closes.
                        if !long_done.load(Ordering::Relaxed)
                            && ops >= 15
                            && long_start.elapsed() >= Duration::from_secs(5)
                        {
                            conn_long.commit().expect("commit long txn");
                            long_done.store(true, Ordering::SeqCst);
                            eprintln!(
                                "[systest] long Oracle transaction committed after {ops} ops"
                            );
                        }

                        std::thread::sleep(Duration::from_millis(180));
                    }

                    // Guarantee long transaction is committed even if stopped early.
                    if !long_done.load(Ordering::SeqCst) {
                        conn_long.commit().expect("commit long txn on stop");
                        long_done.store(true, Ordering::SeqCst);
                    }

                    // Write 3 post-failover sentinel rows so we verify the surviving worker caught them.
                    for (id, code, qty) in [
                        (9101i64, "POST_FAILOVER_1", 101i64),
                        (9102i64, "POST_FAILOVER_2", 202i64),
                        (9103i64, "POST_FAILOVER_3", 303i64),
                    ] {
                        conn_main
                            .execute(
                                &format!("INSERT INTO {base} (ID, CODE, QTY) VALUES (:1, :2, :3)"),
                                &[&id, &code, &qty],
                            )
                            .expect("insert sentinel row");
                    }
                    conn_main.commit().expect("commit sentinel rows");
                    eprintln!(
                        "[systest] workload finished cleanly after {ops} random ops + long txn + sentinels"
                    );
                }));
            }

            // 8. Wait until sys-worker-1 is actively streaming and advancing checkpoints, then start
            //    sys-worker-2 so DataInit runs cross-process on the non-stream-owning worker.
            let cdc_active =
                wait_until(Duration::from_secs(60), Duration::from_millis(500), || {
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
                            && tbl["checkpoint"]["high_watermark"].as_u64().unwrap_or(0) > 0
                    }
                })
                .await;
            assert!(
                cdc_active,
                "CdcStream did not advance checkpoint within 60s"
            );

            *worker2_proc.lock().await = Some(spawn_worker("sys-worker-2", w2_port, 4));
            let w2_ready = wait_until(Duration::from_secs(30), Duration::from_millis(200), || {
                let http = http.clone();
                let url = format!("http://127.0.0.1:{w2_port}/readyz");
                async move {
                    http.get(&url)
                        .send()
                        .await
                        .is_ok_and(|r| r.status().is_success())
                }
            })
            .await;
            assert!(
                w2_ready,
                "sys-worker-2 did not become ready on port {w2_port}"
            );

            let cluster = run_dse_cli_json(&cli_bin, &server_url, &admin_token, &["cluster"], &[]);
            let worker_ids: Vec<&str> = cluster["workers"]
                .as_array()
                .expect("cluster.workers array")
                .iter()
                .filter_map(|w| w["id"].as_str())
                .collect();
            assert!(
                worker_ids.contains(&"sys-worker-1") && worker_ids.contains(&"sys-worker-2"),
                "expected both workers registered in cluster, got {worker_ids:?}"
            );
            eprintln!(
                "[systest] CdcStream active on sys-worker-1; both workers registered: {worker_ids:?}"
            );

            // 9. Approve and run DataInit (two-person approval: admin submits, approver1 approves).
            //    Because sys-worker-1's single reader slot holds CdcStream, sys-worker-2 (the worker
            //    that does NOT own the stream) executes DataInit cross-process via the shared PG control store.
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
            eprintln!(
                "[systest] DataInit approval #{approval_id} approved (job_id={datainit_job_id})"
            );

            // Wait for the DataInit split to finish (`done`) and assert it ran on sys-worker-2
            // (not the stream owner sys-worker-1).
            let datainit_owner = Arc::new(Mutex::new(None::<String>));
            let datainit_done =
                wait_until(Duration::from_secs(120), Duration::from_millis(400), || {
                    let cli = cli_bin.clone();
                    let url = server_url.clone();
                    let tok = admin_token.clone();
                    let owner_slot = Arc::clone(&datainit_owner);
                    async move {
                        let jobs = tokio::task::spawn_blocking(move || {
                            run_dse_cli_json(&cli, &url, &tok, &["jobs", "list"], &[])
                        })
                        .await
                        .unwrap();
                        let items = jobs["work_items"].as_array().cloned().unwrap_or_default();
                        let item = items
                            .iter()
                            .find(|w| w["job_id"].as_u64() == Some(datainit_job_id));
                        match item {
                            Some(w) => {
                                if let Some(o) = w["owner"].as_str() {
                                    *owner_slot.lock().await = Some(o.to_string());
                                }
                                let st = w["state"].as_str().unwrap_or("");
                                if st == "failed" {
                                    panic!("DataInit split failed: {w}");
                                }
                                st == "done"
                            }
                            None => false,
                        }
                    }
                })
                .await;
            assert!(datainit_done, "DataInit did not complete within 120s");
            let observed_datainit_owner = datainit_owner.lock().await.clone();
            assert_eq!(
                observed_datainit_owner.as_deref(),
                Some("sys-worker-2"),
                "expected DataInit to run on non-stream-owning worker sys-worker-2, got {observed_datainit_owner:?}"
            );
            eprintln!(
                "[systest] DataInit completed cleanly on non-stream-owning worker sys-worker-2"
            );

            // 10. Kill the worker currently holding the table lease with SIGKILL mid-stream, and
            //     verify the surviving worker takes over by lease with a higher fencing token.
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
                .unwrap_or_else(|| {
                    panic!(
                        "expected active lease for '{logical_table}' before SIGKILL; got: {}",
                        jobs_before["leases"]
                    )
                });
            let killed_worker = active_lease["owner"]
                .as_str()
                .expect("lease owner")
                .to_string();
            let old_token = active_lease["token"].as_u64().expect("lease token");
            let expected_survivor = if killed_worker == "sys-worker-1" {
                worker1_proc.lock().await.as_mut().unwrap().sigkill();
                "sys-worker-2"
            } else if killed_worker == "sys-worker-2" {
                worker2_proc.lock().await.as_mut().unwrap().sigkill();
                "sys-worker-1"
            } else {
                panic!("unexpected lease owner '{killed_worker}'");
            };
            eprintln!(
                "[systest] SIGKILLed '{killed_worker}' (token={old_token}); awaiting takeover by '{expected_survivor}'"
            );

            let took_over = wait_until(Duration::from_secs(45), Duration::from_millis(500), || {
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
                            && l["key"]
                                .as_str()
                                .is_some_and(|k| k == logical_table || k.contains(logical_table))
                            && l["owner"].as_str() == Some(expected_survivor)
                            && l["token"].as_u64().unwrap_or(0) > old_token
                    })
                }
            })
            .await;
            assert!(
                took_over,
                "surviving worker '{expected_survivor}' did not take over lease after SIGKILL within 45s"
            );
            eprintln!("[systest] '{expected_survivor}' took over lease cleanly!");

            // Let the workload continue writing briefly after failover, then stop & join it.
            tokio::time::sleep(Duration::from_secs(3)).await;
            workload_stop.store(true, Ordering::SeqCst);
            let wh = workload_handle.lock().unwrap().take();
            if let Some(h) = wh {
                h.join().expect("workload thread join");
            }
            assert!(
                long_txn_committed.load(Ordering::SeqCst),
                "long transaction must have committed"
            );

            // 11. Wait for raw_v in Doris to match Oracle source row-for-row.
            let expected_rows = {
                let dsn = oracle_dsn.clone();
                let own = oracle_owner.clone();
                let pw = oracle_owner_password.clone();
                let base = ora_base.clone();
                tokio::task::spawn_blocking(move || fetch_oracle_rows(&dsn, &own, &pw, &base))
                    .await
                    .expect("fetch Oracle expected rows")
            };
            assert!(
                expected_rows.contains_key(&9001)
                    && expected_rows.contains_key(&9101)
                    && expected_rows.contains_key(&9103),
                "expected long-txn row (9001) and post-failover sentinel rows in Oracle source"
            );

            let converged = wait_until(Duration::from_secs(60), Duration::from_millis(500), || {
                let pool = doris_pool.clone();
                let db = doris_view_db.clone();
                let expected = expected_rows.clone();
                async move {
                    match fetch_doris_raw_v_rows(&pool, &db, logical_table).await {
                        Ok(actual) => actual == expected,
                        Err(_) => false,
                    }
                }
            })
            .await;
            if !converged {
                let actual = fetch_doris_raw_v_rows(&doris_pool, &doris_view_db, logical_table)
                    .await
                    .unwrap_or_default();
                panic!(
                    "raw_v did not converge to Oracle source within 60s (expected {} rows, actual {} rows)",
                    expected_rows.len(),
                    actual.len()
                );
            }
            eprintln!(
                "[systest] Doris raw_v converged identically to Oracle source ({} rows)",
                expected_rows.len()
            );

            // 12. Run DQ schedule via CLI and verify persisted DQ result passes.
            run_dse_cli_json(
                &cli_bin,
                &server_url,
                &admin_token,
                &["schedules", "run-now", "dq_sys_orders"],
                &[],
            );

            let schema_pg = PgPoolOptions::new()
                .max_connections(2)
                .after_connect({
                    let s = pg_schema.clone();
                    move |conn, _meta| {
                        let sql = format!("SET search_path TO \"{s}\"");
                        Box::pin(async move {
                            sqlx::query(&sql).execute(conn).await?;
                            Ok(())
                        })
                    }
                })
                .connect(&pg_url)
                .await
                .expect("connect schema-scoped PG for DQ check");

            let dq_passed = wait_until(Duration::from_secs(45), Duration::from_millis(500), || {
                let pool = schema_pg.clone();
                async move {
                    let row = sqlx::query(
                        "SELECT status, check_kind FROM dq_result ORDER BY id DESC LIMIT 1",
                    )
                    .fetch_optional(&pool)
                    .await
                    .ok()
                    .flatten();
                    if let Some(r) = row {
                        let status: String = r.get("status");
                        let kind: String = r.get("check_kind");
                        eprintln!("[systest] latest dq_result: check_kind={kind}, status={status}");
                        if status == "diff" || status == "error" {
                            panic!("DQ check failed with status={status} (kind={kind})");
                        }
                        return status == "pass";
                    }
                    false
                }
            })
            .await;
            assert!(
                dq_passed,
                "DQ result did not record status='pass' within 45s"
            );
            schema_pg.close().await;

            // 13. Verify audit log contains every operator action.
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
                    "missing expected audit action '{expected_action}'; observed actions: {actions:?}"
                );
            }
            eprintln!("[systest] audit log verified ({} entries)", actions.len());

            // 14. Verify /metrics shows lag below threshold (<= 30s).
            let metrics_text = http
                .get(format!("{server_url}/metrics"))
                .send()
                .await
                .expect("GET /metrics")
                .text()
                .await
                .expect("read /metrics body");
            let lag_secs = parse_table_lag_seconds(&metrics_text, logical_table).unwrap_or_else(|| {
            panic!("missing dse_table_lag_seconds{{table=\"{logical_table}\"}} in /metrics:\n{metrics_text}")
        });
            assert!(
                lag_secs <= 30.0,
                "expected dse_table_lag_seconds <= 30, got {lag_secs}"
            );
            eprintln!("[systest] /metrics verified: dse_table_lag_seconds={lag_secs}s");

            // 15. Verify no unexpected alerts fired: only expected DSE-006 (LeaseLost) or our
            //     DataInit DSE-010 (approval_pending) notification are allowed.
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
                "unexpected alerts fired (only DSE-006 LeaseLost and DataInit approval_pending DSE-010 are allowed): {unexpected:?}"
            );
            eprintln!(
                "[systest] webhook alerts verified ({} total, 0 unexpected)",
                alerts.len()
            );
        })
    };

    // Execute test body inside a spawned task so unconditional cleanup ALWAYS runs even on panic.
    let outcome = tokio::time::timeout(Duration::from_secs(480), body_task).await;

    // Cleanup: stop workload, shut down remaining processes, drop PG schema, Doris DBs, Oracle fixture.
    workload_stop.store(true, Ordering::SeqCst);
    let wh = workload_handle.lock().unwrap().take();
    if let Some(h) = wh {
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

    let dsn_c = oracle_dsn.clone();
    let own_c = oracle_owner.clone();
    let pw_c = oracle_owner_password.clone();
    let base_c = ora_base.clone();
    let _ = tokio::task::spawn_blocking(move || {
        if let Ok(conn) = oracle::Connection::connect(&own_c, &pw_c, &dsn_c) {
            drop_oracle_cdc_fixture(&conn, &base_c);
        }
    })
    .await;

    match outcome {
        Ok(Ok(())) => {}
        Ok(Err(join_err)) => std::panic::resume_unwind(join_err.into_panic()),
        Err(_) => panic!("operator_flow_it exceeded 480s timeout"),
    }
}
