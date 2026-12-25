#![cfg(feature = "it")]
//! Runs `docs/quickstart.md` against the real binaries so the quickstart cannot drift from the code.
//!
//! Only fenced blocks marked ` ```sh quickstart ` (commands) and ` ```yaml quickstart-config `
//! (the config file for `dse config import`) are used; everything else in the document is prose.
//! Doc text never reaches a shell:
//!
//! - Each command line is split into argv by a small quote-aware splitter (single quotes literal,
//!   double quotes without `\`/`` ` ``, no unquoted shell metacharacters). `${NAME}` is replaced
//!   with a test-owned value and an unknown placeholder fails the test.
//! - The program must be `dse`, `dse-server` or `dse-worker`; any other line in a marked block
//!   fails the test.
//! - A trailing `#> <directive>` is a hint for this test: `save-token VAR` (write the JSON
//!   `plaintext` to the file named by `${VAR}`), `capture VAR=field` (take a field of the JSON
//!   output), `until-job-done VAR` (repeat the line until WorkQueue job `1e12 + ${VAR}` is done),
//!   `expect-fail` (the line must exit non-zero).
//!
//! The live test runs only with `DSE_IT_QUICKSTART=1` (via `dev/it/run-oracle-it.sh` wrapped in
//! `with-oracle-users.sh` / `as-mfgb.sh`, see the end of the quickstart). It binds the server and
//! worker to 127.0.0.1 on random ports, uses a random `dse_it_qs_*` namespace for the PG schema and
//! the Doris databases, and drops them and stops every process at the end, also on failure. The
//! random `DSE_IT_*` Oracle users are dropped by `with-oracle-users.sh`.

use mysql_async::prelude::Queryable;
use mysql_async::{OptsBuilder, Pool as DorisPool};
use serde_json::Value;
use std::collections::BTreeMap;
use std::net::TcpListener as StdTcpListener;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Output, Stdio};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

const ALLOWED_PROGRAMS: [&str; 3] = ["dse", "dse-server", "dse-worker"];
const COMMAND_FENCE: &str = "sh quickstart";
const CONFIG_FENCE: &str = "yaml quickstart-config";
const APPROVAL_JOB_ID_BASE: u64 = 1_000_000_000_000;
const SEED_ROWS: u32 = 300;

// ---------------------------------------------------------------------------------------------
// Document parsing (no shell)
// ---------------------------------------------------------------------------------------------

#[derive(Debug, Clone, PartialEq, Eq)]
enum Directive {
    SaveToken(String),
    Capture { var: String, field: String },
    UntilJobDone(String),
    ExpectFail,
}

#[derive(Debug, Clone)]
struct Step {
    line_no: usize,
    raw: String,
    directive: Option<Directive>,
}

#[derive(Debug)]
struct QuickstartDoc {
    steps: Vec<Step>,
    config_yaml: String,
}

fn parse_directive(text: &str, line_no: usize) -> Result<Directive, String> {
    let mut parts = text.split_whitespace();
    let kind = parts.next().unwrap_or("");
    let arg = parts.next();
    if parts.next().is_some() {
        return Err(format!(
            "line {line_no}: too many words in directive '#> {text}'"
        ));
    }
    let need_var = |a: Option<&str>| -> Result<String, String> {
        match a {
            Some(v) if is_placeholder_name(v) => Ok(v.to_string()),
            _ => Err(format!(
                "line {line_no}: directive '#> {text}' needs a VAR name"
            )),
        }
    };
    match kind {
        "save-token" => Ok(Directive::SaveToken(need_var(arg)?)),
        "until-job-done" => Ok(Directive::UntilJobDone(need_var(arg)?)),
        "expect-fail" if arg.is_none() => Ok(Directive::ExpectFail),
        "capture" => {
            let (var, field) = arg
                .and_then(|a| a.split_once('='))
                .ok_or_else(|| format!("line {line_no}: use '#> capture VAR=field'"))?;
            if !is_placeholder_name(var) || field.is_empty() {
                return Err(format!("line {line_no}: bad capture '{text}'"));
            }
            Ok(Directive::Capture {
                var: var.to_string(),
                field: field.to_string(),
            })
        }
        _ => Err(format!("line {line_no}: unknown directive '#> {text}'")),
    }
}

fn is_placeholder_name(s: &str) -> bool {
    !s.is_empty()
        && s.chars()
            .all(|c| c.is_ascii_uppercase() || c.is_ascii_digit() || c == '_')
}

fn parse_quickstart(md: &str) -> Result<QuickstartDoc, String> {
    enum Mode {
        Prose,
        Commands,
        Config,
        OtherFence,
    }
    let mut mode = Mode::Prose;
    let mut steps = Vec::new();
    let mut config = String::new();
    let mut config_blocks = 0;
    for (idx, line) in md.lines().enumerate() {
        let line_no = idx + 1;
        let trimmed = line.trim();
        if let Some(info) = trimmed.strip_prefix("```") {
            mode = match mode {
                Mode::Prose => match info.trim() {
                    COMMAND_FENCE => Mode::Commands,
                    CONFIG_FENCE => {
                        config_blocks += 1;
                        Mode::Config
                    }
                    _ => Mode::OtherFence,
                },
                _ => Mode::Prose,
            };
            continue;
        }
        match mode {
            Mode::Prose | Mode::OtherFence => {}
            Mode::Config => {
                config.push_str(line);
                config.push('\n');
            }
            Mode::Commands => {
                if trimmed.is_empty() || trimmed.starts_with('#') {
                    continue;
                }
                let (cmd, directive) = match trimmed.find(" #>") {
                    Some(pos) => (
                        trimmed[..pos].trim_end(),
                        Some(parse_directive(trimmed[pos + 3..].trim(), line_no)?),
                    ),
                    None => (trimmed, None),
                };
                steps.push(Step {
                    line_no,
                    raw: cmd.to_string(),
                    directive,
                });
            }
        }
    }
    if !matches!(mode, Mode::Prose) {
        return Err("unterminated fenced block".into());
    }
    if config_blocks != 1 {
        return Err(format!(
            "expected exactly one '{CONFIG_FENCE}' block, found {config_blocks}"
        ));
    }
    if steps.is_empty() {
        return Err(format!("no '{COMMAND_FENCE}' commands found"));
    }
    Ok(QuickstartDoc {
        steps,
        config_yaml: config,
    })
}

/// Resolve `$` at `chars[*i]` (which must start `${NAME}`) through `lookup`.
fn take_placeholder(
    chars: &[char],
    i: &mut usize,
    lookup: &dyn Fn(&str) -> Option<String>,
) -> Result<String, String> {
    if chars.get(*i + 1) != Some(&'{') {
        return Err("bare '$' (only ${NAME} placeholders are allowed)".into());
    }
    let start = *i + 2;
    let end = chars[start..]
        .iter()
        .position(|c| *c == '}')
        .map(|p| start + p)
        .ok_or("unterminated ${")?;
    let name: String = chars[start..end].iter().collect();
    if !is_placeholder_name(&name) {
        return Err(format!("bad placeholder name '{name}'"));
    }
    *i = end + 1;
    lookup(&name).ok_or_else(|| format!("unknown placeholder ${{{name}}}"))
}

/// Split one command line into argv without a shell, substituting `${NAME}` placeholders.
fn split_argv(line: &str, lookup: &dyn Fn(&str) -> Option<String>) -> Result<Vec<String>, String> {
    const META: &[char] = &[
        '|', '&', ';', '<', '>', '(', ')', '`', '*', '?', '~', '!', '\\', '#',
    ];
    let chars: Vec<char> = line.chars().collect();
    let mut argv = Vec::new();
    let mut cur = String::new();
    let mut in_word = false;
    let mut i = 0;
    while i < chars.len() {
        let c = chars[i];
        match c {
            c if c.is_whitespace() => {
                if in_word {
                    argv.push(std::mem::take(&mut cur));
                    in_word = false;
                }
                i += 1;
            }
            '\'' => {
                let end = chars[i + 1..]
                    .iter()
                    .position(|c| *c == '\'')
                    .ok_or("unterminated single quote")?;
                let s: String = chars[i + 1..i + 1 + end].iter().collect();
                if s.contains('$') {
                    return Err("'$' inside single quotes".into());
                }
                cur.push_str(&s);
                in_word = true;
                i += end + 2;
            }
            '"' => {
                i += 1;
                loop {
                    match chars.get(i) {
                        None => return Err("unterminated double quote".into()),
                        Some('"') => {
                            i += 1;
                            break;
                        }
                        Some('\\') | Some('`') => {
                            return Err("'\\' or '`' inside double quotes".into());
                        }
                        Some('$') => cur.push_str(&take_placeholder(&chars, &mut i, lookup)?),
                        Some(ch) => {
                            cur.push(*ch);
                            i += 1;
                        }
                    }
                }
                in_word = true;
            }
            '$' => {
                cur.push_str(&take_placeholder(&chars, &mut i, lookup)?);
                in_word = true;
            }
            c if META.contains(&c) => return Err(format!("shell metacharacter '{c}'")),
            c => {
                cur.push(c);
                in_word = true;
                i += 1;
            }
        }
    }
    if in_word {
        argv.push(cur);
    }
    match argv.first() {
        None => Err("empty command".into()),
        Some(p) if !ALLOWED_PROGRAMS.contains(&p.as_str()) => {
            Err(format!("program '{p}' is not one of {ALLOWED_PROGRAMS:?}"))
        }
        Some(_) => Ok(argv),
    }
}

/// Every placeholder that the live test supplies before the first step.
const STATIC_PLACEHOLDERS: &[&str] = &[
    "NS",
    "SERVER_PORT",
    "WORKER_PORT",
    "PG_SCHEMA",
    "ORACLE_DSN",
    "ORACLE_USER",
    "ORACLE_OWNER",
    "ORACLE_MFGB_USER",
    "ORACLE_MFGB_OWNER",
    "ORACLE_TZ",
    "ADMIN_TOKEN_FILE",
    "APPROVER_TOKEN_FILE",
    "CONFIG_FILE",
];

/// Check the whole document up front: every line splits, uses an allowed program and only
/// placeholders that exist by the time it runs; directives fit the program.
fn validate_doc(doc: &QuickstartDoc) -> Result<(), String> {
    let mut known: Vec<String> = STATIC_PLACEHOLDERS.iter().map(|s| s.to_string()).collect();
    for step in &doc.steps {
        let lookup = |name: &str| known.iter().any(|k| k == name).then(|| format!("<{name}>"));
        let argv = split_argv(&step.raw, &lookup)
            .map_err(|e| format!("line {}: {e}: {}", step.line_no, step.raw))?;
        if argv[0] != "dse" && step.directive.is_some() {
            return Err(format!(
                "line {}: directives apply to dse lines only",
                step.line_no
            ));
        }
        if argv[0] == "dse-worker" && argv.len() != 1 {
            return Err(format!(
                "line {}: dse-worker takes no arguments (env only)",
                step.line_no
            ));
        }
        match &step.directive {
            Some(Directive::Capture { var, .. }) => known.push(var.clone()),
            Some(Directive::SaveToken(var)) | Some(Directive::UntilJobDone(var))
                if !known.iter().any(|k| k == var) =>
            {
                return Err(format!(
                    "line {}: directive uses unknown ${{{var}}}",
                    step.line_no
                ));
            }
            _ => {}
        }
        if matches!(
            step.directive,
            Some(Directive::Capture { .. })
                | Some(Directive::SaveToken(_))
                | Some(Directive::UntilJobDone(_))
        ) && !argv.iter().any(|a| a == "--json")
        {
            return Err(format!(
                "line {}: lines with save-token/capture/until-job-done need --json",
                step.line_no
            ));
        }
    }
    let lookup = |name: &str| STATIC_PLACEHOLDERS.contains(&name).then(|| "x".to_string());
    substitute_text(&doc.config_yaml, &lookup).map_err(|e| format!("config block: {e}"))?;
    Ok(())
}

/// Replace `${NAME}` in the YAML config block (written to a file, never executed).
fn substitute_text(text: &str, lookup: &dyn Fn(&str) -> Option<String>) -> Result<String, String> {
    let chars: Vec<char> = text.chars().collect();
    let mut out = String::new();
    let mut i = 0;
    while i < chars.len() {
        if chars[i] == '$' {
            out.push_str(&take_placeholder(&chars, &mut i, lookup)?);
        } else {
            out.push(chars[i]);
            i += 1;
        }
    }
    Ok(out)
}

fn workspace_root() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR"))
        .parent()
        .and_then(Path::parent)
        .expect("workspace root")
        .to_path_buf()
}

fn read_quickstart() -> QuickstartDoc {
    let path = workspace_root().join("docs/quickstart.md");
    let md =
        std::fs::read_to_string(&path).unwrap_or_else(|e| panic!("read {}: {e}", path.display()));
    parse_quickstart(&md).unwrap_or_else(|e| panic!("docs/quickstart.md: {e}"))
}

#[test]
fn quickstart_doc_marked_blocks_are_valid() {
    let doc = read_quickstart();
    validate_doc(&doc).unwrap_or_else(|e| panic!("docs/quickstart.md: {e}"));
    let programs: Vec<String> = doc
        .steps
        .iter()
        .map(|s| s.raw.split_whitespace().next().unwrap_or("").to_string())
        .collect();
    assert!(programs.iter().any(|p| p == "dse-server"));
    assert!(programs.iter().any(|p| p == "dse-worker"));
    for needle in [
        "config import",
        "tables bootstrap",
        "approvals approve",
        "--action datainit",
        "--action switch_source",
        "purge preview",
        "run-now dq_lot_hist",
    ] {
        assert!(
            doc.steps.iter().any(|s| s.raw.contains(needle)),
            "quickstart lacks a marked '{needle}' step"
        );
    }
}

#[test]
fn splitter_rejects_shell_and_unknown_programs() {
    let lookup = |name: &str| (name == "A").then(|| "v a".to_string());
    assert_eq!(
        split_argv(r#"dse x --p '{"k":1}' "q ${A}" ${A}"#, &lookup).unwrap(),
        vec!["dse", "x", "--p", r#"{"k":1}"#, "q v a", "v a"]
    );
    for bad in [
        "curl http://x",
        "sh -c 'dse'",
        "dse a | tee f",
        "dse a; rm -rf /",
        "dse $(id)",
        "dse `id`",
        "dse ${B}",
        "dse $A",
        "dse '${A}'",
        "dse a > f",
        "dse a && dse b",
        "dse \"a\\\"b\"",
    ] {
        assert!(split_argv(bad, &lookup).is_err(), "accepted: {bad}");
    }
    let md = "```sh quickstart\ndse a\nmysql -e x\n```\n```yaml quickstart-config\na: 1\n```\n";
    let doc = parse_quickstart(md).unwrap();
    assert!(validate_doc(&doc).is_err());
    assert!(parse_directive("rm x", 1).is_err());
}

// ---------------------------------------------------------------------------------------------
// Live run
// ---------------------------------------------------------------------------------------------

struct LiveEnv {
    oracle_dsn: String,
    mfga_user: String,
    mfga_password: String,
    mfga_owner: String,
    mfga_owner_password: String,
    mfgb_user: String,
    mfgb_password: String,
    mfgb_owner: String,
    mfgb_owner_password: String,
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
        .unwrap_or_else(|| panic!("DSE_IT_QUICKSTART=1 but {name} is not set"))
}

fn load_live_env() -> Option<LiveEnv> {
    if std::env::var("DSE_IT_QUICKSTART").ok().as_deref() != Some("1") {
        eprintln!("[quickstart] skipped: set DSE_IT_QUICKSTART=1 (see docs/quickstart.md)");
        return None;
    }
    let opt = |n: &str| std::env::var(n).ok().filter(|v| !v.is_empty());
    Some(LiveEnv {
        oracle_dsn: must("DSE_ORACLE_DSN"),
        mfga_user: must("DSE_ORACLE_USER"),
        mfga_password: must("DSE_ORACLE_PASSWORD"),
        mfga_owner: must("DSE_ORACLE_OWNER").to_uppercase(),
        mfga_owner_password: must("DSE_ORACLE_OWNER_PASSWORD"),
        mfgb_user: must("DSE_ORACLE_MFGB_USER"),
        mfgb_password: must("DSE_ORACLE_MFGB_PASSWORD"),
        mfgb_owner: must("DSE_ORACLE_MFGB_OWNER").to_uppercase(),
        mfgb_owner_password: must("DSE_ORACLE_MFGB_OWNER_PASSWORD"),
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

fn pick_free_port() -> u16 {
    StdTcpListener::bind("127.0.0.1:0")
        .and_then(|l| l.local_addr())
        .expect("ephemeral port")
        .port()
}

fn random_hex() -> String {
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    format!(
        "{:010x}",
        (nanos ^ ((std::process::id() as u128) << 40)) as u64 & 0xff_ffff_ffff
    )
}

fn build_binaries() -> (PathBuf, PathBuf, PathBuf) {
    let root = workspace_root();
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
        .status()
        .expect("spawn cargo build");
    assert!(
        status.success(),
        "cargo build of dse binaries failed: {status}"
    );
    let target = std::env::var("CARGO_TARGET_DIR")
        .ok()
        .filter(|s| !s.trim().is_empty())
        .map(PathBuf::from)
        .unwrap_or_else(|| root.join("target"))
        .join("debug");
    (
        target.join("dse-server"),
        target.join("dse-worker"),
        target.join("dse"),
    )
}

/// Send `sig` (e.g. `-TERM`) to `pid` through the shell's builtin `kill`: the rust slim runner
/// image has no `/bin/kill` (procps), so `Command::new("kill")` silently fails there. `pid` is
/// our own child's id. Returns whether the signal was delivered.
fn send_signal(sig: &str, pid: u32) -> bool {
    Command::new("sh")
        .args(["-c", &format!("kill {sig} {pid}")])
        .status()
        .is_ok_and(|s| s.success())
}

/// Child process that is killed when dropped (also on panic).
struct ManagedChild {
    label: String,
    child: Option<Child>,
}

impl ManagedChild {
    fn stop(&mut self) {
        let Some(mut c) = self.child.take() else {
            return;
        };
        let pid = c.id();
        if !send_signal("-TERM", pid) {
            eprintln!(
                "[quickstart] {}: SIGTERM to pid {pid} failed; using SIGKILL",
                self.label
            );
        }
        let deadline = Instant::now() + Duration::from_secs(15);
        while Instant::now() < deadline {
            if let Ok(Some(status)) = c.try_wait() {
                eprintln!("[quickstart] {} stopped on SIGTERM ({status})", self.label);
                return;
            }
            std::thread::sleep(Duration::from_millis(100));
        }
        eprintln!(
            "[quickstart] {} ignored SIGTERM for 15s; sent SIGKILL",
            self.label
        );
        let _ = c.kill();
        let _ = c.wait();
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

/// Drops the PG schema, the Doris databases and the temp dir when dropped (also on panic).
/// Declared before the child processes so it runs after they are killed.
struct Cleanup {
    pg_url: String,
    pg_schema: String,
    doris_opts: OptsBuilder,
    doris_dbs: Vec<String>,
    tmp_dir: PathBuf,
}

impl Drop for Cleanup {
    fn drop(&mut self) {
        let pg_url = self.pg_url.clone();
        let schema = self.pg_schema.clone();
        let opts = self.doris_opts.clone();
        let dbs = self.doris_dbs.clone();
        assert!(schema.starts_with("dse_it_"));
        let handle = std::thread::spawn(move || {
            let rt = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .expect("cleanup runtime");
            rt.block_on(async move {
                match sqlx::postgres::PgPoolOptions::new()
                    .max_connections(1)
                    .connect(&pg_url)
                    .await
                {
                    Ok(pool) => {
                        let r = sqlx::query(&format!("DROP SCHEMA IF EXISTS \"{schema}\" CASCADE"))
                            .execute(&pool)
                            .await;
                        eprintln!("[quickstart] drop PG schema {schema}: {:?}", r.map(|_| ()));
                        pool.close().await;
                    }
                    Err(e) => eprintln!("[quickstart] PG cleanup connect failed: {e}"),
                }
                let pool = DorisPool::new(opts);
                match pool.get_conn().await {
                    Ok(mut conn) => {
                        for db in &dbs {
                            assert!(db.starts_with("dse_it_"));
                            let r = conn
                                .query_drop(format!("DROP DATABASE IF EXISTS `{db}`"))
                                .await;
                            eprintln!("[quickstart] drop Doris database {db}: {r:?}");
                        }
                    }
                    Err(e) => eprintln!("[quickstart] Doris cleanup connect failed: {e}"),
                }
                let _ = pool.disconnect().await;
            });
        });
        let _ = handle.join();
        let _ = std::fs::remove_dir_all(&self.tmp_dir);
    }
}

fn oracle_server_tz(conn: &oracle::Connection) -> String {
    let (h, m): (i32, i32) = conn
        .query_row_as(
            "SELECT EXTRACT(TIMEZONE_HOUR FROM SYSTIMESTAMP), \
             EXTRACT(TIMEZONE_MINUTE FROM SYSTIMESTAMP) FROM DUAL",
            &[],
        )
        .unwrap_or((0, 0));
    match (h, m) {
        (0, 0) => "UTC".into(),
        (h, 0) if h > 0 => format!("Etc/GMT-{h}"),
        (h, 0) => format!("Etc/GMT+{}", -h),
        _ => "UTC".into(),
    }
}

/// Insert the same rows into `LOT_HIST` of one source owner (the trigger fills `LOT_HIST_CDC`).
fn seed_lot_hist(dsn: &str, owner: &str, password: &str) -> i64 {
    let conn = oracle::Connection::connect(owner, password, dsn).expect("connect Oracle owner");
    conn.execute(
        &format!(
            "BEGIN FOR i IN 1..{SEED_ROWS} LOOP \
               INSERT INTO {owner}.LOT_HIST (LOT_ID, SEQ_NO, QTY, STATUS, STEP_CODE, UPDATED_AT) \
               VALUES ('QS-' || MOD(i, 30), 100000 + i, i * 1.25, \
                       CASE MOD(i, 3) WHEN 0 THEN NULL ELSE 'RUN' END, 'S' || MOD(i, 7), \
                       TIMESTAMP '2026-12-01 00:00:00' + NUMTODSINTERVAL(i, 'SECOND')); \
             END LOOP; END;"
        ),
        &[],
    )
    .expect("seed LOT_HIST");
    conn.commit().expect("commit seed");
    conn.query_row_as::<i64>(&format!("SELECT COUNT(*) FROM {owner}.LOT_HIST"), &[])
        .expect("count LOT_HIST")
}

async fn http_ok(url: &str) -> Option<String> {
    let resp = reqwest::Client::new()
        .get(url)
        .timeout(Duration::from_secs(5))
        .send()
        .await
        .ok()?;
    if resp.status().is_success() {
        resp.text().await.ok()
    } else {
        None
    }
}

async fn wait_http(url: &str, timeout: Duration) {
    let deadline = Instant::now() + timeout;
    while Instant::now() < deadline {
        if http_ok(url).await.is_some() {
            return;
        }
        tokio::time::sleep(Duration::from_millis(300)).await;
    }
    panic!("{url} did not become ready within {timeout:?}");
}

fn describe(output: &Output) -> String {
    format!(
        "exit={:?}\nstdout: {}\nstderr: {}",
        output.status.code(),
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    )
}

fn json_stdout(output: &Output, line_no: usize) -> Value {
    serde_json::from_slice(&output.stdout).unwrap_or_else(|e| {
        panic!(
            "line {line_no}: non-JSON output ({e})\n{}",
            describe(output)
        )
    })
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn quickstart_runs_end_to_end() {
    let Some(env) = load_live_env() else {
        return;
    };
    let doc = read_quickstart();
    validate_doc(&doc).unwrap_or_else(|e| panic!("docs/quickstart.md: {e}"));

    let ns = format!("dse_it_qs_{}", random_hex());
    let (log_db, raw_db, v_db) = (format!("{ns}_log"), format!("{ns}_raw"), format!("{ns}_v"));
    let tmp_dir = std::env::temp_dir().join(&ns);
    std::fs::create_dir_all(&tmp_dir).expect("temp dir");
    let doris_opts = OptsBuilder::default()
        .ip_or_hostname(env.doris_host.clone())
        .tcp_port(env.doris_port)
        .prefer_socket(false)
        .user(Some(env.doris_user.clone()))
        .pass((!env.doris_password.is_empty()).then_some(env.doris_password.clone()));
    // Declared first so it drops last: after every child process below is killed.
    let _cleanup = Cleanup {
        pg_url: env.pg_url.clone(),
        pg_schema: ns.clone(),
        doris_opts: doris_opts.clone(),
        doris_dbs: vec![v_db.clone(), raw_db.clone(), log_db.clone()],
        tmp_dir: tmp_dir.clone(),
    };
    eprintln!("[quickstart] namespace {ns}");

    let (server_bin, worker_bin, cli_bin) = build_binaries();
    let server_port = pick_free_port();
    let worker_port = pick_free_port();
    let server_url = format!("http://127.0.0.1:{server_port}");
    let admin_pw = format!("Qs-admin-{}", random_hex());
    let approver_pw = format!("Qs-appr-{}", random_hex());

    // Mirrors the `mysql ... CREATE DATABASE` step in section 2 of the quickstart.
    let doris = DorisPool::new(doris_opts.clone());
    {
        let mut conn = doris.get_conn().await.expect("connect Doris FE");
        for db in [&log_db, &raw_db, &v_db] {
            conn.query_drop(format!("CREATE DATABASE `{db}`"))
                .await
                .expect("create Doris database");
        }
    }

    let (ora_tz, mfgb_count) = {
        let e = (
            env.oracle_dsn.clone(),
            env.mfga_owner.clone(),
            env.mfga_owner_password.clone(),
            env.mfgb_owner.clone(),
            env.mfgb_owner_password.clone(),
        );
        tokio::task::spawn_blocking(move || {
            let a = seed_lot_hist(&e.0, &e.1, &e.2);
            let b = seed_lot_hist(&e.0, &e.3, &e.4);
            assert_eq!(a, b, "MFGA and MFGB LOT_HIST must start identical");
            let conn = oracle::Connection::connect(&e.1, &e.2, &e.0).expect("connect Oracle");
            (oracle_server_tz(&conn), b)
        })
        .await
        .expect("seed task")
    };

    let mut values: BTreeMap<String, String> = BTreeMap::new();
    for (k, v) in [
        ("NS", ns.clone()),
        ("SERVER_PORT", server_port.to_string()),
        ("WORKER_PORT", worker_port.to_string()),
        ("PG_SCHEMA", ns.clone()),
        ("ORACLE_DSN", env.oracle_dsn.clone()),
        ("ORACLE_USER", env.mfga_user.clone()),
        ("ORACLE_OWNER", env.mfga_owner.clone()),
        ("ORACLE_MFGB_USER", env.mfgb_user.clone()),
        ("ORACLE_MFGB_OWNER", env.mfgb_owner.clone()),
        ("ORACLE_TZ", ora_tz),
        (
            "ADMIN_TOKEN_FILE",
            tmp_dir.join("admin.token").display().to_string(),
        ),
        (
            "APPROVER_TOKEN_FILE",
            tmp_dir.join("approver.token").display().to_string(),
        ),
        (
            "CONFIG_FILE",
            tmp_dir.join("quickstart.yaml").display().to_string(),
        ),
    ] {
        values.insert(k.to_string(), v);
    }
    assert_eq!(values.len(), STATIC_PLACEHOLDERS.len());

    let config = substitute_text(&doc.config_yaml, &|n| values.get(n).cloned())
        .expect("substitute config block");
    std::fs::write(&values["CONFIG_FILE"], config).expect("write config file");

    // Env shared by server and worker (section 2 of the quickstart). Secrets never go on argv.
    let mut common_env: Vec<(&str, String)> = vec![
        ("DSE_PG_URL", env.pg_url.clone()),
        ("DSE_DORIS_MYSQL_HOST", env.doris_host.clone()),
        ("DSE_DORIS_MYSQL_PORT", env.doris_port.to_string()),
        ("DSE_DORIS_USER", env.doris_user.clone()),
        ("DSE_DORIS_PASSWORD", env.doris_password.clone()),
        ("DSE_DORIS_LOG_DB", log_db.clone()),
        ("DSE_DORIS_RAW_DB", raw_db.clone()),
        ("DSE_DORIS_RAW_V_DB", v_db.clone()),
        ("DSE_DORIS_REPLICATION_NUM", "1".into()),
        ("DSE_DORIS_BUCKETS", "1".into()),
        ("DSE_ORACLE_PASSWORD", env.mfga_password.clone()),
        ("DSE_ORACLE_MFGB_PASSWORD", env.mfgb_password.clone()),
    ];
    if let Some(be) = &env.doris_be_host {
        common_env.push(("DSE_DORIS_BE_HOST", be.clone()));
    }

    let mut children: Vec<ManagedChild> = Vec::new();
    for step in &doc.steps {
        let lookup = |n: &str| values.get(n).cloned();
        let argv =
            split_argv(&step.raw, &lookup).unwrap_or_else(|e| panic!("line {}: {e}", step.line_no));
        eprintln!("[quickstart] line {}: {}", step.line_no, step.raw);
        match argv[0].as_str() {
            "dse-server" => {
                let mut cmd = Command::new(&server_bin);
                cmd.args(&argv[1..])
                    .envs(common_env.iter().map(|(k, v)| (*k, v.as_str())))
                    .env("DSE_BOOTSTRAP_ADMIN_PASSWORD", &admin_pw)
                    .stdout(Stdio::inherit())
                    .stderr(Stdio::inherit());
                children.push(ManagedChild {
                    label: "dse-server".into(),
                    child: Some(cmd.spawn().expect("spawn dse-server")),
                });
                wait_http(&format!("{server_url}/healthz"), Duration::from_secs(60)).await;
            }
            "dse-worker" => {
                let mut cmd = Command::new(&worker_bin);
                cmd.envs(common_env.iter().map(|(k, v)| (*k, v.as_str())))
                    .env("DSE_WORKER_ID", "worker-1")
                    .env("DSE_WORKER_HOST", "127.0.0.1")
                    .env("DSE_WORKER_HEALTH_BIND", format!("127.0.0.1:{worker_port}"))
                    .env("DSE_COORD_MODE", "pg")
                    .env("DSE_STATE_STORE_MODE", "pg")
                    .env("DSE_PG_SCHEMA", &ns)
                    .env("DSE_PG_URL_SECRET_REF", "env:DSE_PG_URL")
                    .env("RUST_LOG", "info")
                    .stdout(Stdio::inherit())
                    .stderr(Stdio::inherit());
                children.push(ManagedChild {
                    label: "dse-worker".into(),
                    child: Some(cmd.spawn().expect("spawn dse-worker")),
                });
                wait_http(
                    &format!("http://127.0.0.1:{worker_port}/readyz"),
                    Duration::from_secs(90),
                )
                .await;
            }
            "dse" => {
                let run = || -> Output {
                    Command::new(&cli_bin)
                        .args(&argv[1..])
                        .env("DSE_SERVER", &server_url)
                        .env_remove("DSE_TOKEN")
                        .env("DSE_BOOTSTRAP_ADMIN_PASSWORD", &admin_pw)
                        .env("DSE_APPROVER_PASSWORD", &approver_pw)
                        .output()
                        .expect("spawn dse")
                };
                match &step.directive {
                    Some(Directive::UntilJobDone(var)) => {
                        let id: u64 = values[var].parse().expect("approval id");
                        let job_id = APPROVAL_JOB_ID_BASE + id;
                        let deadline = Instant::now() + Duration::from_secs(300);
                        loop {
                            let out = run();
                            assert!(
                                out.status.success(),
                                "line {}: {}",
                                step.line_no,
                                describe(&out)
                            );
                            let v = json_stdout(&out, step.line_no);
                            let state = v["work_items"]
                                .as_array()
                                .into_iter()
                                .flatten()
                                .find(|w| w["job_id"].as_u64() == Some(job_id))
                                .and_then(|w| w["state"].as_str().map(str::to_string));
                            match state.as_deref() {
                                Some("done") => break,
                                Some("failed") => panic!("job {job_id} failed: {v}"),
                                _ if Instant::now() > deadline => {
                                    panic!("job {job_id} not done in time (state {state:?})")
                                }
                                _ => tokio::time::sleep(Duration::from_secs(1)).await,
                            }
                        }
                    }
                    directive => {
                        let out = run();
                        if directive == &Some(Directive::ExpectFail) {
                            assert!(
                                !out.status.success(),
                                "line {}: expected failure\n{}",
                                step.line_no,
                                describe(&out)
                            );
                            continue;
                        }
                        assert!(
                            out.status.success(),
                            "line {}: {}",
                            step.line_no,
                            describe(&out)
                        );
                        match directive {
                            Some(Directive::SaveToken(var)) => {
                                let v = json_stdout(&out, step.line_no);
                                let token = v["plaintext"].as_str().expect("plaintext token");
                                write_secret_file(Path::new(&values[var]), token);
                            }
                            Some(Directive::Capture { var, field }) => {
                                let v = json_stdout(&out, step.line_no);
                                let got = match &v[field.as_str()] {
                                    Value::String(s) => s.clone(),
                                    Value::Number(n) => n.to_string(),
                                    other => {
                                        panic!("line {}: field {field} = {other}", step.line_no)
                                    }
                                };
                                values.insert(var.clone(), got);
                            }
                            _ => {}
                        }
                    }
                }
            }
            other => panic!("line {}: program {other} not allowed", step.line_no),
        }
    }

    // DQ (section 10): all three checks must pass on the worker's /metrics.
    let worker_metrics = format!("http://127.0.0.1:{worker_port}/metrics");
    let checks = [
        "source_vs_raw_count",
        "source_vs_raw_fingerprint",
        "cdc_vs_log",
    ];
    let deadline = Instant::now() + Duration::from_secs(180);
    loop {
        let body = http_ok(&worker_metrics).await.unwrap_or_default();
        let codes: Vec<Option<f64>> = checks
            .iter()
            .map(|c| {
                dse_systest::parse_prometheus_metric(
                    &body,
                    &format!("dse_dq_status{{table=\"lot_hist\",check=\"{c}\"}}"),
                )
            })
            .collect();
        if codes.iter().all(|c| *c == Some(0.0)) {
            eprintln!("[quickstart] all DQ checks pass");
            break;
        }
        assert!(
            !codes
                .iter()
                .any(|c| matches!(c, Some(v) if *v == 2.0 || *v == 3.0)),
            "DQ diff/error: {codes:?}"
        );
        assert!(
            Instant::now() < deadline,
            "DQ did not pass in time: {codes:?}"
        );
        tokio::time::sleep(Duration::from_secs(1)).await;
    }

    // Doris view matches the switched-to source (MFGB).
    let doris_count: i64 = {
        let mut conn = doris.get_conn().await.expect("Doris conn");
        conn.query_first(format!("SELECT COUNT(*) FROM `{v_db}`.`lot_hist`"))
            .await
            .expect("count Doris view")
            .unwrap_or(-1)
    };
    assert_eq!(
        doris_count, mfgb_count,
        "Doris {v_db}.lot_hist vs MFGB LOT_HIST"
    );
    let _ = doris.disconnect().await;

    // Metrics (section 11).
    let server_metrics = http_ok(&format!("{server_url}/metrics"))
        .await
        .expect("server /metrics");
    assert!(
        server_metrics.contains("table=\"lot_hist\""),
        "server /metrics has no lot_hist series"
    );

    for child in children.iter_mut().rev() {
        child.stop();
    }
    eprintln!("[quickstart] passed; cleanup drops {ns}");
}

fn write_secret_file(path: &Path, content: &str) {
    use std::io::Write;
    use std::os::unix::fs::OpenOptionsExt;
    let mut f = std::fs::OpenOptions::new()
        .write(true)
        .create(true)
        .truncate(true)
        .mode(0o600)
        .open(path)
        .unwrap_or_else(|e| panic!("write {}: {e}", path.display()));
    f.write_all(content.as_bytes()).expect("write token");
}
