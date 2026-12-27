//! End-to-end tests driving `dse-cli` against an in-process `dse-server` (local mode)
//! bound to `127.0.0.1` on an OS-assigned ephemeral port.

use chrono::Utc;
use dse_cli::cli::{EXIT_BAD_INPUT, EXIT_NOT_AUTHORIZED, EXIT_OK, EXIT_SERVER_ERROR};
use dse_cli::run_with_args;
use dse_core::traits::{Checkpoint, WorkerInfo};
use dse_core::{Split, SplitPayload};
use dse_server::bootstrap::{
    PreflightItem, PreflightOutcome, TableBootstrapStatus, TableBootstrapper,
};
use dse_server::{
    AppState, Role, ScheduleConfig, SourceConfig, StoreBundle, SyncTableConfig, build_router,
};
use serde_json::{Value, json};
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;
use tokio::net::TcpListener;
use tokio::sync::oneshot;

static TMP_SEQ: AtomicU64 = AtomicU64::new(0);

struct RunningServer {
    base_url: String,
    state: AppState,
    shutdown_tx: Option<oneshot::Sender<()>>,
    handle: tokio::task::JoinHandle<()>,
}

impl RunningServer {
    async fn start() -> Self {
        Self::start_with(None).await
    }

    async fn start_with(bootstrapper: Option<std::sync::Arc<dyn TableBootstrapper>>) -> Self {
        let mut state = AppState::from_bundle(
            StoreBundle::local(),
            b"e2e-cli-signing-key-32-bytes!!!!".to_vec(),
        );
        if let Some(b) = bootstrapper {
            state = state.with_bootstrapper(b);
        }
        state
            .users
            .create_user("viewer1", "Pass1234!", Role::Viewer)
            .await
            .unwrap();
        state
            .users
            .create_user("oper1", "Pass1234!", Role::Operator)
            .await
            .unwrap();
        state
            .users
            .create_user("appr1", "Pass1234!", Role::Approver)
            .await
            .unwrap();
        state
            .users
            .create_user("admin1", "Pass1234!", Role::Admin)
            .await
            .unwrap();

        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let app = build_router(state.clone());
        let (tx, rx) = oneshot::channel::<()>();
        let handle = tokio::spawn(async move {
            let _ = axum::serve(listener, app)
                .with_graceful_shutdown(async {
                    let _ = rx.await;
                })
                .await;
        });

        Self {
            base_url: format!("http://{addr}"),
            state,
            shutdown_tx: Some(tx),
            handle,
        }
    }

    /// Mint a token the way users do: `dse token create` with the user's own password, so the
    /// token is self-minted and may submit and approve dangerous actions.
    async fn issue_token(&self, username: &str) -> String {
        let pw_file = temp_file_path("pw", "txt");
        std::fs::write(&pw_file, "Pass1234!\n").unwrap();
        let (code, out, err) = run_cli(
            &[
                "dse",
                "--server",
                &self.base_url,
                "--json",
                "token",
                "create",
                "--username",
                username,
                "--password-file",
                pw_file.to_str().unwrap(),
                "--name",
                &format!("e2e-{username}"),
            ],
            None,
        )
        .await;
        let _ = std::fs::remove_file(&pw_file);
        assert_eq!(code, EXIT_OK, "token create for {username}: {err}");
        let v: Value = serde_json::from_str(&out).unwrap();
        assert_eq!(v["token"]["owner_user"], username);
        v["plaintext"].as_str().unwrap().to_string()
    }

    /// Token an admin minted for `username` (delegated: refused for dangerous actions).
    async fn issue_delegated_token(&self, username: &str) -> String {
        let (user, _) = self.state.users.get(username).await.unwrap().unwrap();
        self.state
            .tokens
            .create(
                "admin1",
                Role::Admin,
                username,
                &format!("e2e-deleg-{username}"),
                user.role,
                Some(90),
            )
            .await
            .unwrap()
            .plaintext
    }

    async fn seed_sample_data(&self) {
        self.state
            .config_repo
            .put_source(
                SourceConfig {
                    name: "ora_mfga".into(),
                    kind: "oracle".into(),
                    source_group: Some("mfg".into()),
                    dsn: "127.0.0.1:11521/FREEPDB1".into(),
                    username: "DSE_READER".into(),
                    secret_ref: "env:DSE_ORACLE_MFGA_PASS".into(),
                    timezone: "Asia/Taipei".into(),
                    change_probe: true,
                    enabled: true,
                    default_owner: None,
                    hole_suspect_after_secs: None,
                },
                None,
            )
            .await
            .unwrap();
        self.state
            .config_repo
            .put_table(
                SyncTableConfig {
                    name: "lot_hist".into(),
                    source: "ora_mfga".into(),
                    mode: "cdc".into(),
                    src_table: "MFGA.LOT_HIST".into(),
                    cdc_table: Some("MFGA.LOT_HIST_CDC".into()),
                    uk_cols: vec!["LOT_ID".into(), "SEQ_NO".into()],
                    seq_column: None,
                    group_commit: "off".into(),
                    two_phase_commit: false,
                    paused: false,
                    source_columns: vec!["QTY".into(), "STATUS".into()],
                    meta_columns: dse_core::meta_columns::MetaColumnNames::defaults(),
                    meta_columns_version: 1,
                    max_wait_ms: None,
                    tuning: Default::default(),
                    cdc_capture: Default::default(),
                    accept_dst_fallback_risk: false,
                    accept_tied_order_risk: false,
                    accept_late_commit_risk: false,
                    layout: Default::default(),
                    number_overrides: Default::default(),
                    key_reconcile: Default::default(),
                },
                None,
            )
            .await
            .unwrap();
        self.state
            .config_repo
            .put_schedule(
                ScheduleConfig {
                    name: "dq_hourly".into(),
                    sync_table: Some("lot_hist".into()),
                    job_kind: "dq".into(),
                    cron: "0 * * * *".into(),
                    timezone: "Asia/Taipei".into(),
                    misfire_policy: "run_once".into(),
                    overlap_policy: "skip".into(),
                    paused: false,
                    params: None,
                },
                None,
            )
            .await
            .unwrap();

        let old_ms = (Utc::now().timestamp_millis() - 5_000_000) as u64;
        self.state
            .state_store
            .save_batch(&[Checkpoint {
                table: "lot_hist".into(),
                token: 7,
                state: json!({
                    "source_name": "ora_mfga",
                    "epoch": 2,
                    "hw": 88440,
                    "holes": [{ "start": 100, "end": 101, "first_seen_ms": old_ms }],
                    "last_batch_id": 512,
                    "applied_batch_id": 512,
                    "lag_seconds": 14
                }),
            }])
            .await
            .unwrap();

        self.state
            .work_queue
            .enqueue(Split {
                id: 3001,
                job_id: 19,
                table: "lot_hist".into(),
                partition: None,
                payload: SplitPayload::Serial {
                    lower: Some(1),
                    upper: Some(1000),
                },
                estimated_rows: Some(1000),
            })
            .await
            .unwrap();
        self.state
            .work_queue
            .lease("worker-1", 1, Duration::from_secs(120))
            .await
            .unwrap();
        self.state
            .leader_election
            .campaign("worker-1", Duration::from_secs(120))
            .await
            .unwrap();
        self.state
            .worker_registry
            .register(
                &WorkerInfo {
                    id: "worker-1".into(),
                    host: "node-a.local".into(),
                    version: "0.1.0".into(),
                    capabilities: vec!["cdc".into(), "rebalancer".into()],
                },
                Duration::from_secs(120),
            )
            .await
            .unwrap();
    }

    async fn stop(mut self) {
        if let Some(tx) = self.shutdown_tx.take() {
            let _ = tx.send(());
        }
        let _ = self.handle.await;
    }
}

async fn run_cli(args: &[&str], env_token: Option<&str>) -> (i32, String, String) {
    let mut out = Vec::new();
    let mut err = Vec::new();
    let code = run_with_args(args.iter().copied(), env_token, &mut out, &mut err).await;
    (
        code,
        String::from_utf8(out).unwrap(),
        String::from_utf8(err).unwrap(),
    )
}

fn temp_file_path(prefix: &str, ext: &str) -> PathBuf {
    let seq = TMP_SEQ.fetch_add(1, Ordering::Relaxed);
    std::env::temp_dir().join(format!(
        "dse_cli_{prefix}_{}_{seq}.{ext}",
        std::process::id()
    ))
}

#[tokio::test]
async fn e2e_sources_tables_schedules_jobs_cluster_and_token_file() {
    let srv = RunningServer::start().await;
    srv.seed_sample_data().await;
    let oper_token = srv.issue_token("oper1").await;
    let appr_token = srv.issue_token("appr1").await;

    // Write operator token to a temp file to exercise --token-file (CLI itself never writes tokens)
    let tok_path = temp_file_path("token", "txt");
    std::fs::write(&tok_path, format!("{oper_token}\n")).unwrap();
    let tok_path_str = tok_path.to_str().unwrap();

    // 1. sources list & show (table + --json, via --token-file)
    let (code, out, err) = run_cli(
        &[
            "dse",
            "--server",
            &srv.base_url,
            "--token-file",
            tok_path_str,
            "sources",
            "list",
        ],
        None,
    )
    .await;
    assert_eq!(code, EXIT_OK, "stderr: {err}");
    assert!(out.contains("ora_mfga"));
    assert!(out.contains("env:DSE_ORACLE_MFGA_PASS"));
    assert!(!out.contains(&oper_token), "CLI must never print token");
    assert!(!err.contains(&oper_token), "CLI must never print token");

    let (code, out, err) = run_cli(
        &[
            "dse",
            "--server",
            &srv.base_url,
            "--json",
            "sources",
            "show",
            "ora_mfga",
        ],
        Some(&oper_token),
    )
    .await;
    assert_eq!(code, EXIT_OK, "stderr: {err}");
    let src_json: Value = serde_json::from_str(&out).unwrap();
    assert_eq!(src_json["name"], "ora_mfga");
    assert_eq!(src_json["timezone"], "Asia/Taipei");

    // 2. tables list & show (binding + mode + checkpoint status)
    let (code, out, err) = run_cli(
        &["dse", "--server", &srv.base_url, "tables", "list"],
        Some(&oper_token),
    )
    .await;
    assert_eq!(code, EXIT_OK, "stderr: {err}");
    assert!(out.contains("lot_hist"));
    assert!(out.contains("ora_mfga"));
    assert!(out.contains("cdc"));
    assert!(out.contains("88440"));
    assert!(out.contains("2/2")); // 2 holes, 2 suspect
    assert!(out.contains("512"));
    assert!(out.contains("14s"));

    let (code, out, err) = run_cli(
        &[
            "dse",
            "--server",
            &srv.base_url,
            "--json",
            "tables",
            "show",
            "lot_hist",
        ],
        Some(&oper_token),
    )
    .await;
    assert_eq!(code, EXIT_OK, "stderr: {err}");
    let tbl_json: Value = serde_json::from_str(&out).unwrap();
    assert_eq!(tbl_json["source"], "ora_mfga");
    assert_eq!(tbl_json["checkpoint"]["high_watermark"], 88440);
    assert_eq!(tbl_json["checkpoint"]["suspect_hole_count"], 2);

    // 3. schedules list / pause / resume / run-now
    let (code, out, _) = run_cli(
        &["dse", "--server", &srv.base_url, "schedules", "list"],
        Some(&oper_token),
    )
    .await;
    assert_eq!(code, EXIT_OK);
    assert!(out.contains("dq_hourly"));

    let (code, out, _) = run_cli(
        &[
            "dse",
            "--server",
            &srv.base_url,
            "schedules",
            "pause",
            "dq_hourly",
        ],
        Some(&oper_token),
    )
    .await;
    assert_eq!(code, EXIT_OK);
    assert!(out.contains("paused"));

    let (code, out, _) = run_cli(
        &[
            "dse",
            "--server",
            &srv.base_url,
            "schedules",
            "resume",
            "dq_hourly",
        ],
        Some(&oper_token),
    )
    .await;
    assert_eq!(code, EXIT_OK);
    assert!(out.contains("resumed"));

    let (code, out, _) = run_cli(
        &[
            "dse",
            "--server",
            &srv.base_url,
            "--json",
            "schedules",
            "run-now",
            "dq_hourly",
        ],
        Some(&oper_token),
    )
    .await;
    assert_eq!(code, EXIT_OK);
    let run_json: Value = serde_json::from_str(&out).unwrap();
    let enqueued_split_id = run_json["split_id"].as_u64().unwrap();
    assert_eq!(run_json["schedule"], "dq_hourly");

    // 4. jobs list sees both the seeded split and the newly run-now split
    let (code, out, _) = run_cli(
        &["dse", "--server", &srv.base_url, "jobs", "list"],
        Some(&oper_token),
    )
    .await;
    assert_eq!(code, EXIT_OK);
    assert!(out.contains("3001"));
    assert!(out.contains(&enqueued_split_id.to_string()));
    assert!(out.contains("worker-1"));

    // 5. cluster shows leader and WorkerRegistry worker
    let (code, out, _) = run_cli(
        &["dse", "--server", &srv.base_url, "cluster"],
        Some(&oper_token),
    )
    .await;
    assert_eq!(code, EXIT_OK);
    assert!(out.contains("worker-1"));
    assert!(out.contains("node-a.local"));
    assert!(out.contains("cdc,rebalancer"));

    // 6. audit tail (as approver) contains schedule pause/resume/run_now
    let (code, out, _) = run_cli(
        &[
            "dse",
            "--server",
            &srv.base_url,
            "audit",
            "tail",
            "--limit",
            "20",
        ],
        Some(&appr_token),
    )
    .await;
    assert_eq!(code, EXIT_OK);
    assert!(out.contains("schedule.pause"));
    assert!(out.contains("schedule.resume"));
    assert!(out.contains("schedule.run_now"));

    let _ = std::fs::remove_file(&tok_path);
    srv.stop().await;
}

#[tokio::test]
async fn e2e_tables_pause_and_resume_are_audited() {
    let srv = RunningServer::start().await;
    srv.seed_sample_data().await;
    let oper = srv.issue_token("oper1").await;
    let appr = srv.issue_token("appr1").await;
    for (verb, want) in [("pause", true), ("resume", false), ("pause", true)] {
        let (code, out, err) = run_cli(
            &["dse", "--server", &srv.base_url, "tables", verb, "lot_hist"],
            Some(&oper),
        )
        .await;
        assert_eq!(code, EXIT_OK, "stderr: {err}");
        assert!(out.contains(&format!("{verb}d")), "{out}");
        let (code, out, _) = run_cli(
            &[
                "dse",
                "--server",
                &srv.base_url,
                "--json",
                "tables",
                "show",
                "lot_hist",
            ],
            Some(&oper),
        )
        .await;
        assert_eq!(code, EXIT_OK);
        let v: Value = serde_json::from_str(&out).unwrap();
        assert_eq!(v["paused"], want, "{v}");
    }
    let (code, _, _) = run_cli(
        &[
            "dse",
            "--server",
            &srv.base_url,
            "tables",
            "pause",
            "no_such_table",
        ],
        Some(&oper),
    )
    .await;
    assert_ne!(code, EXIT_OK);
    let (code, out, _) = run_cli(
        &[
            "dse",
            "--server",
            &srv.base_url,
            "audit",
            "tail",
            "--limit",
            "20",
        ],
        Some(&appr),
    )
    .await;
    assert_eq!(code, EXIT_OK);
    assert!(
        out.contains("table.pause") && out.contains("table.resume"),
        "{out}"
    );
    srv.stop().await;
}

#[tokio::test]
async fn e2e_cdc_table_create_adds_default_reconcile_schedules_unless_opted_out() {
    let srv = RunningServer::start().await;
    srv.seed_sample_data().await;
    let oper = srv.issue_token("oper1").await;
    let create = |name: &'static str, extra: Option<&'static str>| {
        let mut v = vec![
            "dse",
            "--server",
            "",
            "tables",
            "create",
            "--name",
            name,
            "--source",
            "ora_mfga",
            "--mode",
            "cdc",
            "--src-table",
            "MFGA.RECON_T",
            "--cdc-table",
            "MFGA.RECON_T_CDC",
            "--uk",
            "ID",
        ];
        if let Some(e) = extra {
            v.push(e);
        }
        v
    };
    for (name, extra, want) in [
        ("recon_a", None, 2usize),
        ("recon_b", Some("--no-default-reconcile"), 0),
    ] {
        let mut argv = create(name, extra);
        argv[2] = &srv.base_url;
        let (code, _, err) = run_cli(&argv, Some(&oper)).await;
        assert_eq!(code, EXIT_OK, "stderr: {err}");
        let scheds = srv.state.config_repo.list_schedules().await.unwrap();
        let mine: Vec<_> = scheds
            .iter()
            .filter(|s| s.item.sync_table.as_deref() == Some(name))
            .collect();
        assert_eq!(mine.len(), want, "{name}: {mine:?}");
        for s in mine {
            assert_eq!(s.item.job_kind, "reconcile");
            assert!(!s.item.paused);
        }
    }
    let a = srv
        .state
        .config_repo
        .get_schedule("recon_a_reconcile_daily")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(a.item.params.unwrap()["window_minutes"], 1440);
    srv.stop().await;
}

#[tokio::test]
async fn e2e_replay_preview_submit_and_two_person_approval_flow() {
    let srv = RunningServer::start().await;
    srv.seed_sample_data().await;
    let oper_token = srv.issue_token("oper1").await;
    let appr_token = srv.issue_token("appr1").await;
    let admin_token = srv.issue_token("admin1").await;

    // 1. Operator runs replay preview -> sees checkpoint HW, does not create approval yet
    let (code, out, err) = run_cli(
        &[
            "dse",
            "--server",
            &srv.base_url,
            "replay",
            "preview",
            "--table",
            "lot_hist",
            "--reason",
            "backfill gap",
            "--params",
            r#"{"from_batch":500}"#,
        ],
        Some(&oper_token),
    )
    .await;
    assert_eq!(code, EXIT_OK, "stderr: {err}");
    assert!(out.contains("88440"));
    assert!(out.contains("ora_mfga"));
    assert_eq!(srv.state.approvals.list().await.unwrap().len(), 0);

    // 2. Admin submits Replay request (so we can also test self-approval rejection!)
    let (code, out, err) = run_cli(
        &[
            "dse",
            "--server",
            &srv.base_url,
            "--json",
            "replay",
            "submit",
            "--table",
            "lot_hist",
            "--reason",
            "backfill gap",
            "--params",
            r#"{"from_batch":500}"#,
        ],
        Some(&admin_token),
    )
    .await;
    assert_eq!(code, EXIT_OK, "stderr: {err}");
    let req_json: Value = serde_json::from_str(&out).unwrap();
    let req_id = req_json["id"].as_u64().unwrap();
    let req_id_str = req_id.to_string();
    assert_eq!(req_json["status"], "Pending");

    // 3. Same user (admin1) trying to approve own request -> EXIT_NOT_AUTHORIZED (3)
    let (code, _, err) = run_cli(
        &[
            "dse",
            "--server",
            &srv.base_url,
            "approvals",
            "approve",
            &req_id_str,
        ],
        Some(&admin_token),
    )
    .await;
    assert_eq!(
        code, EXIT_NOT_AUTHORIZED,
        "self-approval must exit 3: {err}"
    );

    // 4. Different user (appr1) lists and approves -> EXIT_OK
    let (code, out, _) = run_cli(
        &["dse", "--server", &srv.base_url, "approvals", "list"],
        Some(&appr_token),
    )
    .await;
    assert_eq!(code, EXIT_OK);
    assert!(out.contains("lot_hist"));

    let (code, out, err) = run_cli(
        &[
            "dse",
            "--server",
            &srv.base_url,
            "approvals",
            "approve",
            &req_id_str,
            "--note",
            "peer reviewed",
        ],
        Some(&appr_token),
    )
    .await;
    assert_eq!(code, EXIT_OK, "stderr: {err}");
    assert!(out.contains("ApprovedExecuted"));

    // 5. Re-approving same request fails with EXIT_BAD_INPUT (409 Conflict)
    let (code, _, _) = run_cli(
        &[
            "dse",
            "--server",
            &srv.base_url,
            "approvals",
            "approve",
            &req_id_str,
        ],
        Some(&appr_token),
    )
    .await;
    assert_eq!(code, EXIT_BAD_INPUT);

    // 6. Operator submits a second replay request and approver rejects it
    let (code, out, _) = run_cli(
        &[
            "dse",
            "--server",
            &srv.base_url,
            "--json",
            "replay",
            "submit",
            "--table",
            "lot_hist",
            "--reason",
            "cancel test",
        ],
        Some(&oper_token),
    )
    .await;
    assert_eq!(code, EXIT_OK);
    let req2_id = serde_json::from_str::<Value>(&out).unwrap()["id"]
        .as_u64()
        .unwrap()
        .to_string();

    let (code, out, err) = run_cli(
        &[
            "dse",
            "--server",
            &srv.base_url,
            "approvals",
            "reject",
            &req2_id,
            "--note",
            "not needed",
        ],
        Some(&appr_token),
    )
    .await;
    assert_eq!(code, EXIT_OK, "stderr: {err}");
    assert!(out.contains("Rejected"));

    srv.stop().await;
}

#[tokio::test]
async fn e2e_unauthorized_bad_input_and_server_error_exit_codes() {
    let srv = RunningServer::start().await;
    srv.seed_sample_data().await;
    let viewer_token = srv.issue_token("viewer1").await;
    let oper_token = srv.issue_token("oper1").await;

    // Missing token -> EXIT_NOT_AUTHORIZED (3)
    let (code, _, _) = run_cli(&["dse", "--server", &srv.base_url, "sources", "list"], None).await;
    assert_eq!(code, EXIT_NOT_AUTHORIZED);

    // Invalid token -> EXIT_NOT_AUTHORIZED (3)
    let (code, _, _) = run_cli(
        &["dse", "--server", &srv.base_url, "sources", "list"],
        Some("forged.token"),
    )
    .await;
    assert_eq!(code, EXIT_NOT_AUTHORIZED);

    // Viewer cannot pause schedules or read audit -> EXIT_NOT_AUTHORIZED (3)
    let (code, _, _) = run_cli(
        &[
            "dse",
            "--server",
            &srv.base_url,
            "schedules",
            "pause",
            "dq_hourly",
        ],
        Some(&viewer_token),
    )
    .await;
    assert_eq!(code, EXIT_NOT_AUTHORIZED);

    let (code, _, _) = run_cli(
        &["dse", "--server", &srv.base_url, "audit", "tail"],
        Some(&viewer_token),
    )
    .await;
    assert_eq!(code, EXIT_NOT_AUTHORIZED);

    // Operator cannot read audit -> EXIT_NOT_AUTHORIZED (3)
    let (code, _, _) = run_cli(
        &["dse", "--server", &srv.base_url, "audit", "tail"],
        Some(&oper_token),
    )
    .await;
    assert_eq!(code, EXIT_NOT_AUTHORIZED);

    // Bad inputs -> EXIT_BAD_INPUT (2)
    let (code, _, _) = run_cli(
        &[
            "dse",
            "--server",
            &srv.base_url,
            "sources",
            "show",
            "missing",
        ],
        Some(&viewer_token),
    )
    .await;
    assert_eq!(code, EXIT_BAD_INPUT);

    let (code, _, _) = run_cli(
        &[
            "dse",
            "--server",
            &srv.base_url,
            "replay",
            "preview",
            "--table",
            "lot_hist",
            "--reason",
            "x",
            "--params",
            "not-json",
        ],
        Some(&oper_token),
    )
    .await;
    assert_eq!(code, EXIT_BAD_INPUT);

    // Unknown CLI flag -> EXIT_BAD_INPUT (2)
    let (code, _, _) = run_cli(&["dse", "--not-a-real-flag"], Some(&oper_token)).await;
    assert_eq!(code, EXIT_BAD_INPUT);

    // Disabled user's token is immediately rejected -> EXIT_NOT_AUTHORIZED (3)
    let (_, ver) = srv.state.users.get("viewer1").await.unwrap().unwrap();
    srv.state
        .users
        .set_enabled("viewer1", ver, false)
        .await
        .unwrap();
    let (code, _, _) = run_cli(
        &["dse", "--server", &srv.base_url, "sources", "list"],
        Some(&viewer_token),
    )
    .await;
    assert_eq!(code, EXIT_NOT_AUTHORIZED);

    // Unreachable server -> EXIT_SERVER_ERROR (4)
    srv.stop().await;
    let (code, _, _) = run_cli(
        &["dse", "--server", "http://127.0.0.1:1", "cluster"],
        Some(&oper_token),
    )
    .await;
    assert_eq!(code, EXIT_SERVER_ERROR);
}

#[tokio::test]
async fn e2e_config_export_and_import_yaml_shows_diff_and_requires_yes() {
    let srv = RunningServer::start().await;
    srv.seed_sample_data().await;
    let oper_token = srv.issue_token("oper1").await;
    let appr_token = srv.issue_token("appr1").await;

    // 1. Export current config as YAML
    let (code, yaml_out, err) = run_cli(
        &["dse", "--server", &srv.base_url, "config", "export"],
        Some(&oper_token),
    )
    .await;
    assert_eq!(code, EXIT_OK, "stderr: {err}");
    assert!(yaml_out.contains("ora_mfga"));
    assert!(yaml_out.contains("lot_hist"));
    assert!(yaml_out.contains("dq_hourly"));

    // 2. Edit YAML via dse_cli::yaml facade: add a second source, update dq_hourly cron, keep lot_hist unchanged
    let mut doc: Value = dse_cli::yaml::from_str(&yaml_out).unwrap();
    let new_src: Value = dse_cli::yaml::from_str(
        r#"
name: ora_mfgb
kind: oracle
source_group: mfg
dsn: 127.0.0.1:11521/FREEPDB1
username: DSE_READER
secret_ref: env:DSE_ORACLE_MFGB_PASS
timezone: Asia/Taipei
change_probe: false
enabled: true
"#,
    )
    .unwrap();
    doc["sources"].as_array_mut().unwrap().push(new_src);
    doc["schedules"][0]["cron"] = Value::String("*/15 * * * *".into());

    let cfg_path = temp_file_path("import", "yaml");
    std::fs::write(&cfg_path, dse_cli::yaml::to_string(&doc).unwrap()).unwrap();
    let cfg_path_str = cfg_path.to_str().unwrap();

    let v_before = srv.state.config_repo.config_version().await.unwrap();

    // 3. Import WITHOUT --yes -> prints diff AND exits with EXIT_BAD_INPUT (2), does NOT apply
    let (code, out, err) = run_cli(
        &[
            "dse",
            "--server",
            &srv.base_url,
            "config",
            "import",
            cfg_path_str,
        ],
        Some(&oper_token),
    )
    .await;
    assert_eq!(code, EXIT_BAD_INPUT);
    assert!(out.contains("ora_mfgb"));
    assert!(out.contains("create"));
    assert!(out.contains("dq_hourly"));
    assert!(out.contains("update"));
    assert!(out.contains("unchanged"));
    assert!(err.contains("--yes"));
    assert_eq!(
        srv.state.config_repo.config_version().await.unwrap(),
        v_before,
        "dry-run import without --yes must not mutate ConfigStore"
    );

    // 4. Import WITH --yes -> applies changes, bumps config_version, writes audit
    let (code, out, err) = run_cli(
        &[
            "dse",
            "--server",
            &srv.base_url,
            "config",
            "import",
            cfg_path_str,
            "--yes",
        ],
        Some(&oper_token),
    )
    .await;
    assert_eq!(code, EXIT_OK, "stderr: {err}");
    assert!(out.contains("applied=2"));
    assert!(srv.state.config_repo.config_version().await.unwrap() > v_before);
    assert!(
        srv.state
            .config_repo
            .get_source("ora_mfgb")
            .await
            .unwrap()
            .is_some()
    );
    assert_eq!(
        srv.state
            .config_repo
            .get_schedule("dq_hourly")
            .await
            .unwrap()
            .unwrap()
            .item
            .cron,
        "*/15 * * * *"
    );

    // 5. Re-running import WITHOUT --yes when 0 changes remain -> EXIT_OK
    let (code, out, err) = run_cli(
        &[
            "dse",
            "--server",
            &srv.base_url,
            "config",
            "import",
            cfg_path_str,
        ],
        Some(&oper_token),
    )
    .await;
    assert_eq!(code, EXIT_OK, "stderr: {err}");
    assert!(out.contains("unchanged"));

    // 6. Audit records config.import.source.create and config.import.schedule.update
    let (code, audit_out, _) = run_cli(
        &[
            "dse",
            "--server",
            &srv.base_url,
            "audit",
            "tail",
            "--limit",
            "20",
        ],
        Some(&appr_token),
    )
    .await;
    assert_eq!(code, EXIT_OK);
    assert!(audit_out.contains("config.import.source.create"));
    assert!(audit_out.contains("config.import.schedule.update"));

    let _ = std::fs::remove_file(&cfg_path);
    srv.stop().await;
}

#[tokio::test]
async fn e2e_api_tokens_create_list_use_different_role_audit_and_revoke() {
    let srv = RunningServer::start().await;
    srv.seed_sample_data().await;
    let admin_token = srv.issue_token("admin1").await;
    let oper_token = srv.issue_token("oper1").await;

    // 1. Non-admin cannot list or create tokens -> EXIT_NOT_AUTHORIZED (3)
    let (code, _, _) = run_cli(
        &["dse", "--server", &srv.base_url, "tokens", "list"],
        Some(&oper_token),
    )
    .await;
    assert_eq!(code, EXIT_NOT_AUTHORIZED);

    let (code, _, _) = run_cli(
        &[
            "dse",
            "--server",
            &srv.base_url,
            "tokens",
            "create",
            "--name",
            "sneaky",
            "--role",
            "viewer",
        ],
        Some(&oper_token),
    )
    .await;
    assert_eq!(code, EXIT_NOT_AUTHORIZED);

    // 2. Web session token must NOT work as CLI Bearer token -> EXIT_NOT_AUTHORIZED (3)
    let (_, web_session_token) = srv.state.sessions.create_token("admin1").await;
    let (code, _, _) = run_cli(
        &["dse", "--server", &srv.base_url, "sources", "list"],
        Some(&web_session_token),
    )
    .await;
    assert_eq!(code, EXIT_NOT_AUTHORIZED);

    // 3. Admin creates a scoped Viewer token owned by admin1 (different role from account role!)
    let (code, out, err) = run_cli(
        &[
            "dse",
            "--server",
            &srv.base_url,
            "--json",
            "tokens",
            "create",
            "--name",
            "ci-readonly",
            "--role",
            "viewer",
            "--expires-days",
            "30",
        ],
        Some(&admin_token),
    )
    .await;
    assert_eq!(code, EXIT_OK, "stderr: {err}");
    let created: Value = serde_json::from_str(&out).unwrap();
    let tok_id = created["token"]["id"].as_u64().unwrap();
    let tok_id_str = tok_id.to_string();
    let ci_plaintext = created["plaintext"].as_str().unwrap().to_string();
    assert!(ci_plaintext.starts_with(dse_server::API_TOKEN_PREFIX));
    assert_eq!(created["token"]["role"], "viewer");
    assert_eq!(created["token"]["owner_user"], "admin1");
    assert!(
        !out.contains(&admin_token),
        "caller token must never be printed"
    );

    // 4. Listing tokens NEVER reveals plaintext again
    let (code, list_out, err) = run_cli(
        &["dse", "--server", &srv.base_url, "tokens", "list"],
        Some(&admin_token),
    )
    .await;
    assert_eq!(code, EXIT_OK, "stderr: {err}");
    assert!(list_out.contains("ci-readonly"));
    assert!(!list_out.contains(&ci_plaintext));

    // 5. Using the scoped Viewer token works on read endpoints, is forbidden on admin endpoints,
    //    updates last_used_at, and writes a `token.use_different_role` audit entry
    let (code, _, err) = run_cli(
        &["dse", "--server", &srv.base_url, "sources", "list"],
        Some(&ci_plaintext),
    )
    .await;
    assert_eq!(code, EXIT_OK, "stderr: {err}");

    let (code, _, _) = run_cli(
        &["dse", "--server", &srv.base_url, "tokens", "list"],
        Some(&ci_plaintext),
    )
    .await;
    assert_eq!(code, EXIT_NOT_AUTHORIZED);

    // Verify last_used_at is populated in `dse tokens list --json`
    let (code, list_json_out, _) = run_cli(
        &["dse", "--server", &srv.base_url, "--json", "tokens", "list"],
        Some(&admin_token),
    )
    .await;
    assert_eq!(code, EXIT_OK);
    let listed: Vec<Value> = serde_json::from_str(&list_json_out).unwrap();
    let ci_entry = listed
        .iter()
        .find(|t| t["id"].as_u64() == Some(tok_id))
        .unwrap();
    assert!(ci_entry["last_used_at"].is_string());

    // 6. Revoking token immediately stops it and records audit
    let (code, rev_out, err) = run_cli(
        &[
            "dse",
            "--server",
            &srv.base_url,
            "tokens",
            "revoke",
            &tok_id_str,
        ],
        Some(&admin_token),
    )
    .await;
    assert_eq!(code, EXIT_OK, "stderr: {err}");
    assert!(rev_out.contains("revoked"));

    let (code, _, _) = run_cli(
        &["dse", "--server", &srv.base_url, "sources", "list"],
        Some(&ci_plaintext),
    )
    .await;
    assert_eq!(code, EXIT_NOT_AUTHORIZED);

    // 7. Audit tail shows token.create, token.use_different_role, and token.revoke
    let (code, audit_out, err) = run_cli(
        &[
            "dse",
            "--server",
            &srv.base_url,
            "audit",
            "tail",
            "--limit",
            "30",
        ],
        Some(&admin_token),
    )
    .await;
    assert_eq!(code, EXIT_OK, "stderr: {err}");
    assert!(audit_out.contains("token.create"));
    assert!(audit_out.contains("token.use_different_role"));
    assert!(audit_out.contains("token.revoke"));
    assert!(!audit_out.contains(&ci_plaintext));

    srv.stop().await;
}

#[tokio::test]
async fn e2e_meta_profile_show_history_rename_approval_and_yaml_export_import() {
    let srv = RunningServer::start().await;
    srv.seed_sample_data().await;
    let oper_token = srv.issue_token("oper1").await;
    let appr_token = srv.issue_token("appr1").await;
    let viewer_token = srv.issue_token("viewer1").await;

    // 1. Viewer cannot update global meta profile (exit 3)
    let (code, _, _) = run_cli(
        &[
            "dse",
            "--server",
            &srv.base_url,
            "meta",
            "set-profile",
            "--set",
            "seq=dse_seq",
        ],
        Some(&viewer_token),
    )
    .await;
    assert_eq!(code, EXIT_NOT_AUTHORIZED);

    // 2. Operator updates global meta profile, then reads it back with `dse meta show`
    let (code, out, err) = run_cli(
        &[
            "dse",
            "--server",
            &srv.base_url,
            "meta",
            "set-profile",
            "--set",
            "seq=dse_seq",
            "--set",
            "is_deleted=dse_del",
        ],
        Some(&oper_token),
    )
    .await;
    assert_eq!(code, EXIT_OK, "stderr: {err}");
    assert!(out.contains("dse_seq"));
    assert!(out.contains("dse_del"));

    let (code, show_json, err) = run_cli(
        &["dse", "--server", &srv.base_url, "--json", "meta", "show"],
        Some(&viewer_token),
    )
    .await;
    assert_eq!(code, EXIT_OK, "stderr: {err}");
    let prof: Value = serde_json::from_str(&show_json).unwrap();
    assert_eq!(prof["names"]["seq"], "dse_seq");
    assert_eq!(prof["names"]["is_deleted"], "dse_del");

    // 3. Export YAML includes `meta_profile`, and importing a brand new table inherits it
    //    and records v1 revision in `dse meta history`
    let (code, yaml_out, err) = run_cli(
        &["dse", "--server", &srv.base_url, "config", "export"],
        Some(&oper_token),
    )
    .await;
    assert_eq!(code, EXIT_OK, "stderr: {err}");
    assert!(yaml_out.contains("meta_profile:"));
    assert!(yaml_out.contains("dse_seq"));

    let import_yaml = r#"
meta_profile:
  seq: dse_seq
  is_deleted: dse_del
tables:
  - name: new_orders
    source: ora_mfga
    mode: cdc
    src_table: MFGA.NEW_ORDERS
    cdc_table: MFGA.NEW_ORDERS_CDC
    uk_cols:
      - ORDER_ID
    source_columns:
      - AMOUNT
      - STATUS
    group_commit: off
    two_phase_commit: false
    paused: false
    meta_columns:
      op: dse_op
"#;
    let yaml_path = temp_file_path("meta_import", "yaml");
    std::fs::write(&yaml_path, import_yaml).unwrap();
    let yaml_path_str = yaml_path.to_str().unwrap();

    let (code, imp_out, err) = run_cli(
        &[
            "dse",
            "--server",
            &srv.base_url,
            "config",
            "import",
            yaml_path_str,
            "--yes",
        ],
        Some(&oper_token),
    )
    .await;
    assert_eq!(code, EXIT_OK, "stderr: {err}");
    assert!(imp_out.contains("new_orders"));

    // Verify new_orders inherited global profile + overlaid its own op=dse_op
    let (code, tbl_meta_json, err) = run_cli(
        &[
            "dse",
            "--server",
            &srv.base_url,
            "--json",
            "meta",
            "show",
            "new_orders",
        ],
        Some(&viewer_token),
    )
    .await;
    assert_eq!(code, EXIT_OK, "stderr: {err}");
    let tbl_meta: Value = serde_json::from_str(&tbl_meta_json).unwrap();
    assert_eq!(tbl_meta["version"], 1);
    assert_eq!(tbl_meta["names"]["seq"], "dse_seq");
    assert_eq!(tbl_meta["names"]["op"], "dse_op");

    // Verify `dse meta history new_orders` returns v1 revision
    let (code, hist_out, err) = run_cli(
        &[
            "dse",
            "--server",
            &srv.base_url,
            "meta",
            "history",
            "new_orders",
        ],
        Some(&viewer_token),
    )
    .await;
    assert_eq!(code, EXIT_OK, "stderr: {err}");
    assert!(hist_out.contains("v1"));
    assert!(hist_out.contains("oper1"));

    // 4. Attempting to rename creation-only `cdc_date` or collide with source column fails (exit 2)
    let (code, _, err) = run_cli(
        &[
            "dse",
            "--server",
            &srv.base_url,
            "meta",
            "rename",
            "new_orders",
            "--set",
            "cdc_date=dse_cdc_date",
            "--reason",
            "bad partition rename",
            "--preview",
        ],
        Some(&oper_token),
    )
    .await;
    assert_eq!(code, EXIT_BAD_INPUT);
    assert!(err.contains("creation-only"));

    let (code, _, _) = run_cli(
        &[
            "dse",
            "--server",
            &srv.base_url,
            "meta",
            "rename",
            "new_orders",
            "--set",
            "serial_id=status",
            "--reason",
            "collide source col",
            "--preview",
        ],
        Some(&oper_token),
    )
    .await;
    assert_eq!(code, EXIT_BAD_INPUT);

    // 5. Valid rename preview, then submit approval, then approve by a second user
    let (code, pv_out, err) = run_cli(
        &[
            "dse",
            "--server",
            &srv.base_url,
            "meta",
            "rename",
            "new_orders",
            "--set",
            "serial_id=dse_sid",
            "--reason",
            "rename sid",
            "--preview",
        ],
        Some(&oper_token),
    )
    .await;
    assert_eq!(code, EXIT_OK, "stderr: {err}");
    assert!(pv_out.contains("v1 -> v2"));
    assert!(pv_out.contains("dse_sid"));

    let (code, sub_json, err) = run_cli(
        &[
            "dse",
            "--server",
            &srv.base_url,
            "--json",
            "meta",
            "rename",
            "new_orders",
            "--set",
            "serial_id=dse_sid",
            "--reason",
            "rename sid",
        ],
        Some(&oper_token),
    )
    .await;
    assert_eq!(code, EXIT_OK, "stderr: {err}");
    let req: Value = serde_json::from_str(&sub_json).unwrap();
    let req_id = req["id"].as_u64().unwrap().to_string();
    assert_eq!(req["action"], "RenameMetaColumns");
    assert_eq!(req["status"], "Pending");

    let (code, appr_out, err) = run_cli(
        &[
            "dse",
            "--server",
            &srv.base_url,
            "approvals",
            "approve",
            &req_id,
            "--note",
            "lgtm",
        ],
        Some(&appr_token),
    )
    .await;
    assert_eq!(code, EXIT_OK, "stderr: {err}");
    assert!(appr_out.contains("approved"));

    // Verify the approved RenameMetaColumns job spec appears in `dse jobs list --json`
    let (code, jobs_json_out, err) = run_cli(
        &["dse", "--server", &srv.base_url, "--json", "jobs", "list"],
        Some(&viewer_token),
    )
    .await;
    assert_eq!(code, EXIT_OK, "stderr: {err}");
    let jobs_val: Value = serde_json::from_str(&jobs_json_out).unwrap();
    let work_items = jobs_val["work_items"].as_array().unwrap();
    assert!(
        work_items
            .iter()
            .any(|w| w["job_kind"] == "rename_meta_columns"
                && w["table"] == "new_orders"
                && w["approval_id"].as_u64() == req["id"].as_u64()),
        "approved job spec must be listed by dse jobs list: {jobs_json_out}"
    );

    // 6. Direct mutation of existing table's meta_columns via config import is rejected (exit 2)
    let bad_import = import_yaml.replace("op: dse_op", "op: hijacked_op");
    std::fs::write(&yaml_path, bad_import).unwrap();
    let (code, _, err) = run_cli(
        &[
            "dse",
            "--server",
            &srv.base_url,
            "config",
            "import",
            yaml_path_str,
            "--yes",
        ],
        Some(&oper_token),
    )
    .await;
    assert_eq!(code, EXIT_BAD_INPUT);
    assert!(err.contains("dse meta rename"));

    let _ = std::fs::remove_file(&yaml_path);
    srv.stop().await;
}

#[tokio::test]
async fn cli_purge_preview_displays_partitions_estimates_and_enforces_raw_and_log_rules() {
    let srv = RunningServer::start().await;
    let oper_token = srv.issue_token("oper1").await;

    // 1. Log partition drop preview displays partitions, estimated_rows, method
    let (code, out, err) = run_cli(
        &[
            "dse",
            "--server",
            &srv.base_url,
            "purge",
            "preview",
            "--table",
            "lot_hist",
            "--target",
            "log",
            "--method",
            "drop_partition",
            "--params",
            r#"{"partitions":["p20260101","p20260102"],"estimated_rows":4200}"#,
            "--reason",
            "30-day retention",
        ],
        Some(&oper_token),
    )
    .await;
    assert_eq!(code, EXIT_OK, "stderr: {err}");
    assert!(out.contains("drop_partition"), "{out}");
    assert!(out.contains("p20260101, p20260102"), "{out}");
    assert!(out.contains("4200"), "{out}");

    // 2. dynamic_partition_ttl on log is rejected (log uses AUTO PARTITION)
    let (code, _, err) = run_cli(
        &[
            "dse",
            "--server",
            &srv.base_url,
            "purge",
            "preview",
            "--table",
            "lot_hist",
            "--target",
            "log",
            "--method",
            "dynamic_partition_ttl",
            "--reason",
            "should fail",
        ],
        Some(&oper_token),
    )
    .await;
    assert_eq!(code, EXIT_BAD_INPUT);
    assert!(err.contains("AUTO PARTITION"), "{err}");

    // 3. Raw purge without --allow-raw-purge is refused
    let (code, _, err) = run_cli(
        &[
            "dse",
            "--server",
            &srv.base_url,
            "purge",
            "preview",
            "--table",
            "lot_hist",
            "--target",
            "raw",
            "--method",
            "truncate_partition",
            "--reason",
            "should fail",
        ],
        Some(&oper_token),
    )
    .await;
    assert_eq!(code, EXIT_BAD_INPUT);
    assert!(err.contains("allow_raw_purge"), "{err}");

    // 4. Raw purge with --allow-raw-purge succeeds in JSON mode
    let (code, out, err) = run_cli(
        &[
            "dse",
            "--server",
            &srv.base_url,
            "--json",
            "purge",
            "preview",
            "--table",
            "lot_hist",
            "--target",
            "raw",
            "--method",
            "truncate_partition",
            "--allow-raw-purge",
            "--params",
            r#"{"partitions":["p20260101"],"estimated_rows":123}"#,
            "--reason",
            "explicit raw retention",
        ],
        Some(&oper_token),
    )
    .await;
    assert_eq!(code, EXIT_OK, "stderr: {err}");
    let pv: Value = serde_json::from_str(&out).unwrap();
    assert_eq!(pv["purge_preview"]["target"], "raw");
    assert_eq!(pv["purge_preview"]["method"], "truncate_partition");
    assert_eq!(pv["purge_preview"]["allow_raw_purge"], true);
    assert_eq!(pv["purge_preview"]["estimated_rows"], 123);

    srv.stop().await;
}

#[tokio::test]
async fn e2e_self_minted_tokens_are_required_for_submit_and_approve() {
    let srv = RunningServer::start().await;
    let oper_deleg = srv.issue_delegated_token("oper1").await;
    let appr_deleg = srv.issue_delegated_token("appr1").await;
    let submit = |tok: String| {
        let base = srv.base_url.clone();
        async move {
            run_cli(
                &[
                    "dse",
                    "--server",
                    &base,
                    "--json",
                    "approvals",
                    "submit",
                    "--action",
                    "purge",
                    "--table",
                    "orders",
                    "--params",
                    r#"{"target":"log","retention_days":7}"#,
                    "--reason",
                    "cleanup",
                ],
                Some(&tok),
            )
            .await
        }
    };
    let (code, _, err) = submit(oper_deleg.clone()).await;
    assert_eq!(code, EXIT_NOT_AUTHORIZED, "{err}");
    assert!(
        err.contains("delegated_token_forbidden") || err.contains("minted by its owner"),
        "{err}"
    );

    // Delegated tokens still read.
    let (code, _, err) = run_cli(
        &["dse", "--server", &srv.base_url, "approvals", "list"],
        Some(&oper_deleg),
    )
    .await;
    assert_eq!(code, EXIT_OK, "{err}");

    let (code, out, err) = submit(srv.issue_token("oper1").await).await;
    assert_eq!(code, EXIT_OK, "{err}");
    let id = serde_json::from_str::<Value>(&out).unwrap()["id"]
        .as_u64()
        .unwrap()
        .to_string();

    let approve = |tok: String| {
        let base = srv.base_url.clone();
        let id = id.clone();
        async move {
            run_cli(
                &["dse", "--server", &base, "approvals", "approve", &id],
                Some(&tok),
            )
            .await
        }
    };
    let (code, _, err) = approve(appr_deleg).await;
    assert_eq!(code, EXIT_NOT_AUTHORIZED, "{err}");
    let (code, out, err) = approve(srv.issue_token("appr1").await).await;
    assert_eq!(code, EXIT_OK, "{err}");
    assert!(out.contains("approved #"), "{out}");
}

#[tokio::test]
async fn e2e_token_create_checks_password_and_role_cap() {
    let srv = RunningServer::start().await;
    let pw_file = temp_file_path("pw_bad", "txt");
    std::fs::write(&pw_file, "wrong-password\n").unwrap();
    let (code, _, err) = run_cli(
        &[
            "dse",
            "--server",
            &srv.base_url,
            "token",
            "create",
            "--username",
            "appr1",
            "--password-file",
            pw_file.to_str().unwrap(),
            "--name",
            "x",
        ],
        None,
    )
    .await;
    assert_eq!(code, EXIT_NOT_AUTHORIZED, "{err}");

    std::fs::write(&pw_file, "Pass1234!\n").unwrap();
    let (code, _, err) = run_cli(
        &[
            "dse",
            "--server",
            &srv.base_url,
            "token",
            "create",
            "--username",
            "appr1",
            "--password-file",
            pw_file.to_str().unwrap(),
            "--name",
            "x",
            "--role",
            "admin",
        ],
        None,
    )
    .await;
    assert_eq!(code, EXIT_BAD_INPUT, "role above the account role: {err}");

    let (code, out, err) = run_cli(
        &[
            "dse",
            "--server",
            &srv.base_url,
            "token",
            "create",
            "--username",
            "appr1",
            "--password-file",
            pw_file.to_str().unwrap(),
            "--name",
            "ro",
            "--role",
            "viewer",
        ],
        None,
    )
    .await;
    let _ = std::fs::remove_file(&pw_file);
    assert_eq!(code, EXIT_OK, "{err}");
    assert!(out.contains("dse_tok_") && out.contains("viewer"), "{out}");
}

#[tokio::test]
async fn e2e_cli_refuses_plain_http_to_non_loopback_servers() {
    for server in ["http://10.20.30.40:8080", "http://dse.internal:8080"] {
        let (code, _, err) = run_cli(
            &["dse", "--server", server, "jobs", "list"],
            Some("dse_tok_x"),
        )
        .await;
        assert_eq!(code, EXIT_BAD_INPUT, "{server}: {err}");
        assert!(err.contains("--insecure"), "{err}");
        let (code, _, err) = run_cli(
            &[
                "dse",
                "--server",
                server,
                "token",
                "create",
                "--username",
                "u",
                "--password-env",
                "DSE_E2E_UNSET_PW",
                "--name",
                "x",
            ],
            None,
        )
        .await;
        assert_eq!(code, EXIT_BAD_INPUT, "{server}: {err}");
        assert!(
            err.contains("--insecure"),
            "password must not go out over http: {err}"
        );
    }
    // Loopback stays allowed (this whole suite uses http://127.0.0.1).
    let srv = RunningServer::start().await;
    let tok = srv.issue_token("viewer1").await;
    let local = srv.base_url.replace("127.0.0.1", "localhost");
    let (code, _, err) = run_cli(&["dse", "--server", &local, "jobs", "list"], Some(&tok)).await;
    assert_eq!(code, EXIT_OK, "{err}");
}

#[tokio::test]
async fn e2e_approvals_list_pages() {
    let srv = RunningServer::start().await;
    for _ in 0..3 {
        srv.state
            .approvals
            .request(
                "oper1",
                Role::Operator,
                dse_server::approval::DangerousAction::Purge,
                "orders",
                json!({"target": "log", "retention_days": 7}),
                "cleanup",
            )
            .await
            .unwrap();
    }
    let tok = srv.issue_token("viewer1").await;
    let (code, out, err) = run_cli(
        &[
            "dse",
            "--server",
            &srv.base_url,
            "--json",
            "approvals",
            "list",
            "--limit",
            "2",
        ],
        Some(&tok),
    )
    .await;
    assert_eq!(code, EXIT_OK, "{err}");
    let page: Value = serde_json::from_str(&out).unwrap();
    assert_eq!(page.as_array().unwrap().len(), 2);
    let next = page[1]["id"].as_u64().unwrap();
    assert!(err.contains(&format!("--before {next}")), "{err}");
    let (code, out, err) = run_cli(
        &[
            "dse",
            "--server",
            &srv.base_url,
            "--json",
            "approvals",
            "list",
            "--before",
            &next.to_string(),
        ],
        Some(&tok),
    )
    .await;
    assert_eq!(code, EXIT_OK, "{err}");
    assert_eq!(
        serde_json::from_str::<Value>(&out)
            .unwrap()
            .as_array()
            .unwrap()
            .len(),
        1
    );
    assert!(!err.contains("--before"), "{err}");
}

/// Security review 2026-12-23: a 3xx from the server must not be followed, so the
/// bearer token is never replayed to another location.
#[tokio::test]
async fn cli_does_not_follow_redirects_with_bearer_token() {
    use axum::Router;
    use axum::http::{HeaderMap, StatusCode, header};
    use axum::routing::get;
    use std::sync::Arc;
    use std::sync::atomic::AtomicUsize;

    let hits = Arc::new(AtomicUsize::new(0));
    let leaked = Arc::new(AtomicUsize::new(0));
    let (h, l) = (hits.clone(), leaked.clone());
    let target = Router::new().route(
        "/evil",
        get(move |headers: HeaderMap| {
            let (h, l) = (h.clone(), l.clone());
            async move {
                h.fetch_add(1, Ordering::SeqCst);
                if headers.contains_key(header::AUTHORIZATION) {
                    l.fetch_add(1, Ordering::SeqCst);
                }
                "{}"
            }
        }),
    );
    let tl = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let target_addr = tl.local_addr().unwrap();
    tokio::spawn(async move {
        let _ = axum::serve(tl, target).await;
    });
    let location = format!("http://{target_addr}/evil");
    let redirector = Router::new().route(
        "/api/v1/whoami",
        get(move || {
            let location = location.clone();
            async move { (StatusCode::FOUND, [(header::LOCATION, location)]) }
        }),
    );
    let rl = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let raddr = rl.local_addr().unwrap();
    tokio::spawn(async move {
        let _ = axum::serve(rl, redirector).await;
    });

    let client =
        dse_cli::client::ApiClient::new(&format!("http://{raddr}"), "dse_tok_secret".into())
            .unwrap();
    let res = client.get_json::<Value>("/api/v1/whoami").await;
    assert!(res.is_err(), "302 must surface as an error, got {res:?}");
    assert_eq!(hits.load(Ordering::SeqCst), 0, "redirect was followed");
    assert_eq!(
        leaked.load(Ordering::SeqCst),
        0,
        "token leaked via redirect"
    );
}

#[tokio::test]
async fn e2e_tables_identity_change_preview_submit_and_two_person_apply() {
    let srv = RunningServer::start().await;
    srv.seed_sample_data().await;
    let oper = srv.issue_token("oper1").await;
    let run = |args: Vec<&'static str>, tok: String, extra: Vec<String>| {
        let base = srv.base_url.clone();
        async move {
            let mut a: Vec<String> = ["dse", "--server", &base, "--json"]
                .iter()
                .map(|s| s.to_string())
                .collect();
            a.extend(args.iter().map(|s| s.to_string()));
            a.extend(extra);
            let refs: Vec<&str> = a.iter().map(String::as_str).collect();
            run_cli(&refs, Some(&tok)).await
        }
    };

    // Preview: shows the diff, files nothing.
    let (code, out, err) = run(
        vec![
            "tables",
            "identity-change",
            "lot_hist",
            "--preview",
            "--set",
            "uk_cols=LOT_ID",
        ],
        oper.clone(),
        vec![],
    )
    .await;
    assert_eq!(code, EXIT_OK, "{err}");
    let v: Value = serde_json::from_str(&out).unwrap();
    assert_eq!(v["submitted"], false);
    assert_eq!(v["changes"][0]["field"], "uk_cols");
    assert_eq!(v["changes"][0]["to"], json!(["LOT_ID"]));
    assert!(srv.state.approvals.list().await.unwrap().is_empty());

    // Submit needs a reason, then files a pending UpdateTableIdentity request.
    let (code, _, err) = run(
        vec![
            "tables",
            "identity-change",
            "lot_hist",
            "--set",
            "uk_cols=LOT_ID",
        ],
        oper.clone(),
        vec![],
    )
    .await;
    assert_eq!(code, EXIT_BAD_INPUT, "{err}");
    let (code, out, err) = run(
        vec![
            "tables",
            "identity-change",
            "lot_hist",
            "--set",
            "uk_cols=LOT_ID",
            "--reason",
            "narrow key",
        ],
        oper.clone(),
        vec![],
    )
    .await;
    assert_eq!(code, EXIT_OK, "{err}");
    let v: Value = serde_json::from_str(&out).unwrap();
    assert_eq!(v["submitted"], true);
    let id = v["approval"]["id"].as_u64().unwrap().to_string();
    assert_eq!(v["approval"]["action"], "UpdateTableIdentity");

    // Unsupported field and non-identity change are refused.
    let (code, _, _) = run(
        vec![
            "tables",
            "identity-change",
            "lot_hist",
            "--preview",
            "--set",
            "paused=true",
        ],
        oper.clone(),
        vec![],
    )
    .await;
    assert_eq!(code, EXIT_BAD_INPUT);

    // Second person approves; the table now has the new key.
    let appr = srv.issue_token("appr1").await;
    let (code, _, err) = run_cli(
        &[
            "dse",
            "--server",
            &srv.base_url,
            "approvals",
            "approve",
            &id,
        ],
        Some(&appr),
    )
    .await;
    assert_eq!(code, EXIT_OK, "{err}");
    let t = srv
        .state
        .config_repo
        .get_table("lot_hist")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(t.item.uk_cols, vec!["LOT_ID".to_string()]);
}

/// Preflight stub: records every call and answers with the configured outcome.
struct StubPreflight {
    refuse: Option<&'static str>,
    /// Per-check results for the dry run (instead of the single fail-fast refusal).
    items: Option<Vec<PreflightItem>>,
    calls: std::sync::atomic::AtomicUsize,
}

#[async_trait::async_trait]
impl TableBootstrapper for StubPreflight {
    async fn bootstrap(
        &self,
        table: &SyncTableConfig,
        _source: Option<&SourceConfig>,
    ) -> dse_core::Result<TableBootstrapStatus> {
        self.calls.fetch_add(1, Ordering::Relaxed);
        assert!(table.is_time_capture(), "the plan runs the time preflight");
        match self.refuse {
            Some(m) => Err(dse_core::Error::InvalidInput(m.into())),
            None => Ok(TableBootstrapStatus {
                bootstrapped_at: Utc::now(),
                log_state: "existing".into(),
                raw_state: "existing".into(),
                raw_v_state: "existing".into(),
                clean: true,
                drift_items: Vec::new(),
                warnings: Vec::new(),
                error: None,
                date_uk_cols: Vec::new(),
            }),
        }
    }

    async fn time_preflight(
        &self,
        table: &SyncTableConfig,
        source: Option<&SourceConfig>,
    ) -> dse_core::Result<Vec<PreflightItem>> {
        if let Some(items) = &self.items {
            self.calls.fetch_add(1, Ordering::Relaxed);
            return Ok(items.clone());
        }
        self.bootstrap(table, source).await?;
        Ok(
            ["created_at_index", "queue_layout", "dst_guard", "cdc_rowid"]
                .into_iter()
                .map(|id| PreflightItem {
                    id,
                    outcome: PreflightOutcome::Ok,
                })
                .collect(),
        )
    }
}

#[tokio::test]
async fn e2e_migrate_plan_is_a_dry_run_with_ordered_steps() {
    let stub = std::sync::Arc::new(StubPreflight {
        refuse: None,
        items: None,
        calls: Default::default(),
    });
    let srv = RunningServer::start_with(Some(stub.clone())).await;
    srv.seed_sample_data().await;
    let oper = srv.issue_token("oper1").await;
    let before = srv
        .state
        .config_repo
        .get_table("lot_hist")
        .await
        .unwrap()
        .map(|v| (v.version, v.item));

    let (code, out, err) = run_cli(
        &[
            "dse",
            "--server",
            &srv.base_url,
            "tables",
            "migrate-plan",
            "lot_hist",
        ],
        Some(&oper),
    )
    .await;
    assert_eq!(code, EXIT_OK, "{err}");
    assert!(out.contains("migrate-plan for 'lot_hist'"), "{out}");
    assert!(out.contains("[ok       ] created_at_index"), "{out}");
    assert!(
        out.contains("[WARN     ] open_holes"),
        "the seeded checkpoint has a hole: {out}"
    );
    assert!(out.contains("ready (no step below was run"), "{out}");
    let pos = |needle: &str| {
        out.find(needle)
            .unwrap_or_else(|| panic!("{needle}: {out}"))
    };
    assert!(
        pos("dse tables cdc-capture lot_hist --mode time") < pos("dse approvals approve <id>")
            && pos("dse approvals approve <id>") < pos("MODIFY (SERIAL_ID NULL)")
            && pos("MODIFY (SERIAL_ID NULL)") < pos("DROP COLUMN SERIAL_ID"),
        "{out}"
    );
    assert_eq!(stub.calls.load(Ordering::Relaxed), 1);

    // Knobs reach the plan and its command line; --json is the structured plan.
    let (code, out, err) = run_cli(
        &[
            "dse",
            "--server",
            &srv.base_url,
            "--json",
            "tables",
            "migrate-plan",
            "lot_hist",
            "--settle-window-secs",
            "3600",
            "--scn-column",
            "CDC_SCN",
        ],
        Some(&oper),
    )
    .await;
    assert_eq!(code, EXIT_OK, "{err}");
    let v: Value = serde_json::from_str(&out).unwrap();
    assert_eq!(v["ready"], true);
    assert_eq!(v["target"]["settle_window_secs"], 3600);
    let cmds: Vec<String> = v["steps"]
        .as_array()
        .unwrap()
        .iter()
        .filter_map(|s| s["command"].as_str().map(str::to_string))
        .collect();
    assert!(
        cmds.iter()
            .any(|c| c.contains("--settle-window-secs 3600 --scn-column CDC_SCN")),
        "{cmds:?}"
    );

    // Nothing changed: same table version and config, no approval filed.
    let after = srv
        .state
        .config_repo
        .get_table("lot_hist")
        .await
        .unwrap()
        .map(|v| (v.version, v.item));
    assert_eq!(before, after);
    let (code, out, _) = run_cli(
        &[
            "dse",
            "--server",
            &srv.base_url,
            "--json",
            "approvals",
            "list",
        ],
        Some(&oper),
    )
    .await;
    assert_eq!(code, EXIT_OK);
    assert_eq!(
        serde_json::from_str::<Value>(&out)
            .unwrap()
            .as_array()
            .unwrap()
            .len(),
        0
    );
}

#[tokio::test]
async fn e2e_migrate_plan_reports_a_refused_preflight_and_bad_input() {
    let stub = std::sync::Arc::new(StubPreflight {
        refuse: Some(
            "time-mode CDC table MFGA.LOT_HIST_CDC requires a usable index with leading column \
             CDC_CREATED_AT",
        ),
        items: None,
        calls: Default::default(),
    });
    let srv = RunningServer::start_with(Some(stub)).await;
    srv.seed_sample_data().await;
    let oper = srv.issue_token("oper1").await;
    let (code, out, err) = run_cli(
        &[
            "dse",
            "--server",
            &srv.base_url,
            "tables",
            "migrate-plan",
            "lot_hist",
        ],
        Some(&oper),
    )
    .await;
    assert_eq!(code, EXIT_OK, "a dry run reports, it does not fail: {err}");
    assert!(out.contains("[FAIL     ] created_at_index"), "{out}");
    assert!(out.contains("[unchecked] cdc_rowid"), "{out}");
    assert!(out.contains("NOT ready"), "{out}");
    assert!(
        out.contains("CREATE INDEX <index> ON MFGA.LOT_HIST_CDC (CDC_CREATED_AT)"),
        "{out}"
    );

    // A viewer may not run the preflight; an unknown table is not found; bad knobs are refused.
    let viewer = srv.issue_token("viewer1").await;
    let (code, _, _) = run_cli(
        &[
            "dse",
            "--server",
            &srv.base_url,
            "tables",
            "migrate-plan",
            "lot_hist",
        ],
        Some(&viewer),
    )
    .await;
    assert_eq!(code, EXIT_NOT_AUTHORIZED);
    let (code, _, _) = run_cli(
        &[
            "dse",
            "--server",
            &srv.base_url,
            "tables",
            "migrate-plan",
            "nope",
        ],
        Some(&oper),
    )
    .await;
    assert_ne!(code, EXIT_OK);
    let (code, _, _) = run_cli(
        &[
            "dse",
            "--server",
            &srv.base_url,
            "tables",
            "migrate-plan",
            "lot_hist",
            "--scn-column",
            "a b;",
        ],
        Some(&oper),
    )
    .await;
    assert_eq!(code, EXIT_BAD_INPUT);
}

#[tokio::test]
async fn e2e_migrate_plan_reports_every_failed_check_in_one_pass() {
    let stub = std::sync::Arc::new(StubPreflight {
        refuse: None,
        items: Some(vec![
            PreflightItem {
                id: "created_at_index",
                outcome: PreflightOutcome::Fail(
                    "time-mode CDC table MFGA.LOT_HIST_CDC requires a usable index with leading \
                     column CDC_CREATED_AT"
                        .into(),
                ),
            },
            PreflightItem {
                id: "queue_layout",
                outcome: PreflightOutcome::Ok,
            },
            PreflightItem {
                id: "dst_guard",
                outcome: PreflightOutcome::Fail(
                    "needs settle_window_secs >= 4500 in DST time zone".into(),
                ),
            },
            PreflightItem {
                id: "cdc_rowid",
                outcome: PreflightOutcome::Fail(
                    "log lacks cdc_rowid; use dse meta add-missing".into(),
                ),
            },
        ]),
        calls: Default::default(),
    });
    let srv = RunningServer::start_with(Some(stub)).await;
    srv.seed_sample_data().await;
    let oper = srv.issue_token("oper1").await;
    let (code, out, err) = run_cli(
        &[
            "dse",
            "--server",
            &srv.base_url,
            "tables",
            "migrate-plan",
            "lot_hist",
        ],
        Some(&oper),
    )
    .await;
    assert_eq!(code, EXIT_OK, "{err}");
    for id in ["created_at_index", "dst_guard", "cdc_rowid"] {
        assert!(out.contains(&format!("[FAIL     ] {id}")), "{id}: {out}");
    }
    assert!(out.contains("[ok       ] queue_layout"), "{out}");
    assert!(!out.contains("unchecked"), "{out}");
    assert!(out.contains("NOT ready"), "{out}");
    assert!(
        out.contains("CREATE INDEX") && out.contains("dse meta add-missing lot_hist"),
        "{out}"
    );
}

#[tokio::test]
async fn e2e_tables_tuning_merges_validates_and_is_operator_only() {
    let srv = RunningServer::start().await;
    srv.seed_sample_data().await;
    let oper = srv.issue_token("oper1").await;
    let viewer = srv.issue_token("viewer1").await;
    let run = |tok: String, args: Vec<&'static str>| {
        let base = srv.base_url.clone();
        async move {
            let mut a: Vec<String> = [
                "dse", "--server", &base, "--json", "tables", "tuning", "lot_hist",
            ]
            .iter()
            .map(|s| s.to_string())
            .collect();
            a.extend(args.iter().map(|s| s.to_string()));
            let refs: Vec<&str> = a.iter().map(String::as_str).collect();
            run_cli(&refs, Some(&tok)).await
        }
    };
    let stored = || async {
        srv.state
            .config_repo
            .get_table("lot_hist")
            .await
            .unwrap()
            .unwrap()
    };

    let (code, _, err) = run(
        oper.clone(),
        vec![
            "--poll-interval-ms",
            "1000",
            "--max-rows",
            "5000",
            "--checkpoint-interval-secs",
            "15",
        ],
    )
    .await;
    assert_eq!(code, EXIT_OK, "{err}");
    let t = stored().await.item.tuning;
    assert_eq!(
        (t.poll_interval_ms, t.max_rows, t.checkpoint_interval_secs),
        (Some(1000), Some(5000), Some(15))
    );

    // `dse tables checkpoint show` & `dse tables checkpoint adjust`.
    let base_url = srv.base_url.clone();
    let (code, out, err) = run_cli(
        &[
            "dse",
            "--server",
            &base_url,
            "--json",
            "tables",
            "checkpoint",
            "show",
            "lot_hist",
        ],
        Some(&viewer),
    )
    .await;
    assert_eq!(code, EXIT_OK, "{err}");
    let cp_json: serde_json::Value = serde_json::from_str(&out).unwrap();
    assert_eq!(cp_json["table"], "lot_hist");
    assert_eq!(cp_json["effective_checkpoint_interval_secs"], 15);

    let (code, out, err) = run_cli(
        &[
            "dse",
            "--server",
            &base_url,
            "--json",
            "tables",
            "checkpoint",
            "adjust",
            "lot_hist",
            "--high-watermark",
            "42",
            "--reason",
            "cli test adjust",
        ],
        Some(&oper),
    )
    .await;
    assert_eq!(code, EXIT_OK, "{err}");
    let appr_json: serde_json::Value = serde_json::from_str(&out).unwrap();
    assert_eq!(appr_json["action"], "AdjustCheckpoint");
    assert_eq!(appr_json["status"], "Pending");
    assert_eq!(appr_json["params"]["high_watermark"], 42);

    // Fields not given keep their value.
    let (code, _, err) = run(
        oper.clone(),
        vec!["--chunk-method", "index_ffs", "--chunk-column", "LOT_ID"],
    )
    .await;
    assert_eq!(code, EXIT_OK, "{err}");
    let t = stored().await.item.tuning;
    assert_eq!(t.poll_interval_ms, Some(1000));
    assert_eq!(t.chunk_column.as_deref(), Some("LOT_ID"));

    // Out of range or unknown: refused, nothing changes.
    let before = stored().await.version;
    let (code, _, _) = run(oper.clone(), vec!["--max-rows", "5"]).await;
    assert_ne!(code, EXIT_OK);
    let (code, _, _) = run(oper.clone(), vec!["--chunk-method", "bogus"]).await;
    assert_eq!(code, EXIT_BAD_INPUT);
    assert_eq!(stored().await.version, before);

    // A viewer cannot change it.
    let (code, _, _) = run(viewer, vec!["--max-rows", "6000"]).await;
    assert_ne!(code, EXIT_OK);
    assert_eq!(stored().await.item.tuning.max_rows, Some(5000));

    // `--reset` starts from the worker defaults; the change is audited and shown by `show`.
    let (code, _, err) = run(oper.clone(), vec!["--reset", "--rewind-window-secs", "600"]).await;
    assert_eq!(code, EXIT_OK, "{err}");
    let t = stored().await.item.tuning;
    assert_eq!(t.rewind_window_secs, Some(600));
    assert!(t.max_rows.is_none() && t.chunk_column.is_none());
    let base = srv.base_url.clone();
    let (code, out, err) = run_cli(
        &["dse", "--server", &base, "tables", "show", "lot_hist"],
        Some(&oper),
    )
    .await;
    assert_eq!(code, EXIT_OK, "{err}");
    assert!(out.contains("tuning.rewind_window_secs"), "{out}");
    let audit = srv.state.audit.list(100).await.unwrap();
    assert!(audit.iter().any(|a| a.action == "table.tuning"));
}

#[tokio::test]
async fn e2e_source_hole_suspect_after_is_validated_and_resolved() {
    let srv = RunningServer::start().await;
    srv.seed_sample_data().await;
    let oper = srv.issue_token("oper1").await;
    let base = srv.base_url.clone();
    // An out-of-range threshold is refused when the source is stored.
    let (code, _, _) = run_cli(
        &[
            "dse",
            "--server",
            &base,
            "sources",
            "create",
            "ora_x",
            "--dsn",
            "127.0.0.1:1521/X",
            "--username",
            "u",
            "--secret-ref",
            "env:P",
            "--hole-suspect-after-secs",
            "5",
        ],
        Some(&oper),
    )
    .await;
    assert_ne!(code, EXIT_OK);
    assert!(
        srv.state
            .config_repo
            .get_source("ora_x")
            .await
            .unwrap()
            .is_none()
    );
    let mut src = srv
        .state
        .config_repo
        .get_source("ora_mfga")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        srv.state
            .config_repo
            .hole_suspect_after_ms("ora_mfga")
            .await,
        dse_server::DEFAULT_HOLE_SUSPECT_AFTER_MS
    );
    src.item.hole_suspect_after_secs = Some(7200);
    srv.state
        .config_repo
        .put_source(src.item, Some(src.version))
        .await
        .unwrap();
    assert_eq!(
        srv.state
            .config_repo
            .hole_suspect_after_ms("ora_mfga")
            .await,
        7_200_000
    );
}

/// `dse jobs cancel`: operator records a cancel request (idempotent), viewers are refused, and
/// a finished or unknown job is bad input.
#[tokio::test]
async fn e2e_jobs_cancel_records_a_request_for_queued_jobs() {
    let srv = RunningServer::start().await;
    let oper = srv.issue_token("oper1").await;
    let viewer = srv.issue_token("viewer1").await;
    srv.state
        .work_queue
        .enqueue(
            dse_jobs::JobSpec::new("lot_hist", dse_jobs::JobAction::Full(Default::default()))
                .into_split(9401, 9401)
                .unwrap(),
        )
        .await
        .unwrap();
    let base = srv.base_url.clone();

    let (code, _, err) = run_cli(
        &["dse", "--server", &base, "jobs", "cancel", "9401"],
        Some(&viewer),
    )
    .await;
    assert_eq!(code, EXIT_NOT_AUTHORIZED, "{err}");

    let (code, out, err) = run_cli(
        &[
            "dse", "--server", &base, "jobs", "cancel", "9401", "--reason", "overlap",
        ],
        Some(&oper),
    )
    .await;
    assert_eq!(code, EXIT_OK, "{err}");
    assert!(
        out.contains("cancel requested for job 9401 (full on lot_hist, pending)"),
        "{out}"
    );

    let (code, out, err) = run_cli(
        &["dse", "--server", &base, "--json", "jobs", "cancel", "9401"],
        Some(&oper),
    )
    .await;
    assert_eq!(code, EXIT_OK, "{err}");
    let v: Value = serde_json::from_str(&out).unwrap();
    assert_eq!(v["state"], "cancel_requested");
    assert_eq!(v["reason"], "overlap", "the first request is kept");
    assert_eq!(v["requested_by"], "oper1");

    let (code, _, err) = run_cli(
        &["dse", "--server", &base, "jobs", "cancel", "777"],
        Some(&oper),
    )
    .await;
    assert_eq!(code, EXIT_BAD_INPUT);
    assert!(err.contains("not queued or running"), "{err}");
    srv.stop().await;
}
