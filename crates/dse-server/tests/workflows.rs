mod common;

use axum::http::StatusCode;
use chrono::Utc;
use common::{TestEnv, body_text, form_encode};
use dse_core::traits::{Checkpoint, WorkerInfo};
use dse_core::{Split, SplitPayload};
use dse_server::{ApprovalStatus, DangerousAction, Role};
use serde_json::json;
use std::time::Duration;

#[tokio::test]
async fn two_person_approval_rejects_self_approval_and_allows_different_approver() {
    let env = TestEnv::new().await;
    let (admin_c, admin_csrf) = env.login_as("admin1", "Pass1234!").await;
    let (appr_c, appr_csrf) = env.login_as("appr1", "Pass1234!").await;

    // admin1 submits a DataInit request
    let req_body = form_encode(&[
        ("_csrf", &admin_csrf),
        ("action", "DataInit"),
        ("target_table", "lot_hist"),
        ("params", "{\"parallelism\":4}"),
        ("reason", "initial bootstrap"),
    ]);
    assert_eq!(
        env.post_form("/approvals/request", &req_body, Some(&admin_c))
            .await
            .status(),
        StatusCode::SEE_OTHER
    );

    let list = env.state.approvals.list().await.unwrap();
    assert_eq!(list.len(), 1);
    let req_id = list[0].id;
    assert_eq!(list[0].status, ApprovalStatus::Pending);

    // admin1 tries to self-approve -> MUST fail with 403 and remain Pending
    let self_body = form_encode(&[("_csrf", &admin_csrf), ("note", "self")]);
    let self_resp = env
        .post_form(
            &format!("/approvals/{req_id}/approve"),
            &self_body,
            Some(&admin_c),
        )
        .await;
    assert_eq!(self_resp.status(), StatusCode::FORBIDDEN);
    let self_html = body_text(self_resp).await;
    assert!(self_html.contains("two-person rule"));

    let audit_entries = env.state.audit.list(50).await.unwrap();
    assert!(
        audit_entries
            .iter()
            .any(|e| e.result == "denied:self_approval" && e.actor == "admin1"),
        "self-approval denial must be recorded in audit"
    );

    // Different user (appr1) approves -> succeeds & stub-executes
    let appr_body = form_encode(&[("_csrf", &appr_csrf), ("note", "verified")]);
    let appr_resp = env
        .post_form(
            &format!("/approvals/{req_id}/approve"),
            &appr_body,
            Some(&appr_c),
        )
        .await;
    assert_eq!(appr_resp.status(), StatusCode::SEE_OTHER);

    let after = env.state.approvals.list().await.unwrap();
    assert_eq!(after[0].status, ApprovalStatus::ApprovedExecuted);
    assert_eq!(after[0].decided_by.as_deref(), Some("appr1"));
    assert!(
        after[0]
            .execution_stub
            .as_deref()
            .unwrap_or("")
            .contains("DataInit")
    );
}

#[tokio::test]
async fn emergency_single_person_path_requires_reason_and_is_flagged_in_audit() {
    let env = TestEnv::new().await;
    let (admin_c, admin_csrf) = env.login_as("admin1", "Pass1234!").await;

    // Empty reason -> 400 Bad Request
    let no_reason = form_encode(&[
        ("_csrf", &admin_csrf),
        ("action", "SwitchSource"),
        ("target_table", "lot_hist"),
        ("params", "{\"to\":\"MFGB\"}"),
        ("reason", "   "),
        ("incident_id", "INC-4021"),
    ]);
    let bad = env
        .post_form("/approvals/emergency", &no_reason, Some(&admin_c))
        .await;
    assert_eq!(bad.status(), StatusCode::BAD_REQUEST);

    // Valid reason -> succeeds & flags audit + metrics
    let valid = form_encode(&[
        ("_csrf", &admin_csrf),
        ("action", "SwitchSource"),
        ("target_table", "lot_hist"),
        ("params", "{\"to\":\"MFGB\"}"),
        ("reason", "MFGA outage failover"),
        ("incident_id", "INC-4021"),
    ]);
    let ok = env
        .post_form("/approvals/emergency", &valid, Some(&admin_c))
        .await;
    assert_eq!(ok.status(), StatusCode::SEE_OTHER);

    let list = env.state.approvals.list().await.unwrap();
    assert_eq!(list.len(), 1);
    assert_eq!(list[0].action, DangerousAction::SwitchSource);
    assert_eq!(list[0].status, ApprovalStatus::EmergencyExecuted);
    assert!(list[0].emergency);

    let entries = env.state.audit.list(50).await.unwrap();
    let emergency_audit = entries
        .iter()
        .find(|e| e.action == "approval.emergency.SwitchSource")
        .expect("emergency audit entry missing");
    assert!(emergency_audit.emergency);
    assert_eq!(emergency_audit.actor, "admin1");
    assert_eq!(emergency_audit.role, Role::Admin);
    assert_eq!(
        emergency_audit.reason.as_deref(),
        Some("[INC-4021] MFGA outage failover")
    );
    assert_eq!(
        emergency_audit.after.as_ref().unwrap()["incident_id"],
        "INC-4021"
    );

    // Missing incident id -> 400, nothing recorded
    let no_incident = form_encode(&[
        ("_csrf", &admin_csrf),
        ("action", "SwitchSource"),
        ("target_table", "lot_hist"),
        ("params", "{\"to\":\"MFGB\"}"),
        ("reason", "outage"),
    ]);
    let bad = env
        .post_form("/approvals/emergency", &no_incident, Some(&admin_c))
        .await;
    assert_eq!(bad.status(), StatusCode::BAD_REQUEST);
    assert_eq!(env.state.approvals.list().await.unwrap().len(), 1);

    // Verify audit page displays emergency badge and Prometheus counter increments
    let audit_html = body_text(env.get("/audit", Some(&admin_c)).await).await;
    assert!(audit_html.contains("approval.emergency.SwitchSource"));
    assert!(audit_html.contains("緊急單人"));

    let metrics_text = body_text(env.get("/metrics", None).await).await;
    assert!(metrics_text.contains("dse_approvals_emergency_total 1"));
}

#[tokio::test]
async fn table_validation_rules_and_optimistic_conflict_shown_to_user() {
    let env = TestEnv::new().await;
    let (oper_c, oper_csrf) = env.login_as("oper1", "Pass1234!").await;

    // 1. batch_incr without seq_column -> 400
    let missing_seq = form_encode(&[
        ("_csrf", &oper_csrf),
        ("name", "orders_incr"),
        ("source", "ora_mfga"),
        ("mode", "batch_incr"),
        ("src_table", "MFGA.ORDERS"),
        ("uk_cols", "ORDER_ID"),
        ("group_commit", "off"),
    ]);
    let resp = env.post_form("/tables", &missing_seq, Some(&oper_c)).await;
    assert_eq!(resp.status(), StatusCode::BAD_REQUEST);
    let html = body_text(resp).await;
    assert!(html.contains("seq_column"));

    // 2. group_commit=sync + two_phase_commit=true -> 400
    let gc_2pc = form_encode(&[
        ("_csrf", &oper_csrf),
        ("name", "lot_hist"),
        ("source", "ora_mfga"),
        ("mode", "cdc"),
        ("src_table", "MFGA.LOT_HIST"),
        ("cdc_table", "MFGA.LOT_HIST_CDC"),
        ("uk_cols", "LOT_ID,SEQ_NO"),
        ("group_commit", "sync"),
        ("two_phase_commit", "true"),
    ]);
    let resp = env.post_form("/tables", &gc_2pc, Some(&oper_c)).await;
    assert_eq!(resp.status(), StatusCode::BAD_REQUEST);
    let html = body_text(resp).await;
    assert!(html.contains("two_phase_commit"));

    // 3. Valid create -> 303
    let valid = form_encode(&[
        ("_csrf", &oper_csrf),
        ("name", "lot_hist"),
        ("source", "ora_mfga"),
        ("mode", "cdc"),
        ("src_table", "MFGA.LOT_HIST"),
        ("cdc_table", "MFGA.LOT_HIST_CDC"),
        ("uk_cols", "LOT_ID,SEQ_NO"),
        ("group_commit", "sync"),
    ]);
    assert_eq!(
        env.post_form("/tables", &valid, Some(&oper_c))
            .await
            .status(),
        StatusCode::SEE_OTHER
    );

    // 4. First edit with version 1 succeeds (bumps version to 2)
    let edit_v1 = form_encode(&[
        ("_csrf", &oper_csrf),
        ("expected_version", "1"),
        ("source", "ora_mfga"),
        ("mode", "cdc"),
        ("src_table", "MFGA.LOT_HIST"),
        ("cdc_table", "MFGA.LOT_HIST_CDC"),
        ("uk_cols", "LOT_ID,SEQ_NO"),
        ("group_commit", "off"),
    ]);
    assert_eq!(
        env.post_form("/tables/lot_hist/edit", &edit_v1, Some(&oper_c))
            .await
            .status(),
        StatusCode::SEE_OTHER
    );

    // 5. Stale edit with version 1 -> 409 Conflict with user-visible conflict alert (zh-TW)
    let stale_resp = env
        .post_form("/tables/lot_hist/edit", &edit_v1, Some(&oper_c))
        .await;
    assert_eq!(stale_resp.status(), StatusCode::CONFLICT);
    let conflict_html = body_text(stale_resp).await;
    assert!(
        conflict_html.contains("設定已被其他人修改"),
        "zh-TW conflict message missing: {conflict_html}"
    );

    // 6. Same stale edit in English -> 409 Conflict with English conflict alert
    let en_cookie = format!("{oper_c}; dse_lang=en");
    let stale_en = env
        .post_form("/tables/lot_hist/edit", &edit_v1, Some(&en_cookie))
        .await;
    assert_eq!(stale_en.status(), StatusCode::CONFLICT);
    let conflict_en = body_text(stale_en).await;
    assert!(conflict_en.contains("Configuration was modified by another user"));

    // 7. Pause (v2 -> v3) and Resume (v3 -> v4) round-trip with audit before/after
    let pause_v2 = form_encode(&[("_csrf", &oper_csrf), ("expected_version", "2")]);
    assert_eq!(
        env.post_form("/tables/lot_hist/pause", &pause_v2, Some(&oper_c))
            .await
            .status(),
        StatusCode::SEE_OTHER
    );
    assert!(
        env.state
            .config_repo
            .get_table("lot_hist")
            .await
            .unwrap()
            .unwrap()
            .item
            .paused
    );

    let resume_v3 = form_encode(&[("_csrf", &oper_csrf), ("expected_version", "3")]);
    assert_eq!(
        env.post_form("/tables/lot_hist/resume", &resume_v3, Some(&oper_c))
            .await
            .status(),
        StatusCode::SEE_OTHER
    );
    assert!(
        !env.state
            .config_repo
            .get_table("lot_hist")
            .await
            .unwrap()
            .unwrap()
            .item
            .paused
    );

    let audits = env.state.audit.list(50).await.unwrap();
    assert!(
        audits
            .iter()
            .any(|e| e.action == "table.pause" && e.before.is_some() && e.after.is_some())
    );
    assert!(
        audits
            .iter()
            .any(|e| e.action == "table.resume" && e.before.is_some() && e.after.is_some())
    );
}

#[tokio::test]
async fn sources_schedules_next_five_fires_healthz_metrics_and_static() {
    let env = TestEnv::new().await;
    let (oper_c, oper_csrf) = env.login_as("oper1", "Pass1234!").await;

    // Invalid timezone rejected
    let bad_tz = form_encode(&[
        ("_csrf", &oper_csrf),
        ("name", "ora_bad"),
        ("kind", "oracle"),
        ("dsn", "127.0.0.1:11521/FREEPDB1"),
        ("username", "DSE_READER"),
        ("secret_ref", "ora/bad"),
        ("timezone", "+08:00"),
    ]);
    assert_eq!(
        env.post_form("/sources", &bad_tz, Some(&oper_c))
            .await
            .status(),
        StatusCode::BAD_REQUEST
    );

    // Valid source with secret_ref + change_probe
    let good_src = form_encode(&[
        ("_csrf", &oper_csrf),
        ("name", "ora_mfga"),
        ("kind", "oracle"),
        ("source_group", "mfg"),
        ("dsn", "127.0.0.1:11521/FREEPDB1"),
        ("username", "DSE_READER"),
        ("secret_ref", "vault/oracle_mfga"),
        ("timezone", "Asia/Taipei"),
        ("change_probe", "true"),
    ]);
    assert_eq!(
        env.post_form("/sources", &good_src, Some(&oper_c))
            .await
            .status(),
        StatusCode::SEE_OTHER
    );
    let src_html = body_text(env.get("/sources", Some(&oper_c)).await).await;
    assert!(src_html.contains("vault/oracle_mfga"));
    assert!(src_html.contains("Asia/Taipei"));

    // Valid schedule computes and renders 5 next fire times
    let good_sch = form_encode(&[
        ("_csrf", &oper_csrf),
        ("name", "every_15m"),
        ("sync_table", "lot_hist"),
        ("job_kind", "batch_incr"),
        ("cron", "*/15 * * * *"),
        ("timezone", "Asia/Taipei"),
        ("misfire_policy", "run_once"),
        ("overlap_policy", "skip"),
    ]);
    assert_eq!(
        env.post_form("/schedules", &good_sch, Some(&oper_c))
            .await
            .status(),
        StatusCode::SEE_OTHER
    );
    let sch_html = body_text(env.get("/schedules", Some(&oper_c)).await).await;
    // The next-5-fires modal lists 5 <li> elements inside <ol class="cc-steplist cc-mono">
    let ol_start = sch_html
        .find("cc-steplist cc-mono")
        .expect("next 5 fires list missing");
    let ol_slice = &sch_html[ol_start..];
    let ol_end = ol_slice.find("</ol>").unwrap();
    let fire_count = ol_slice[..ol_end].matches("<li>").count();
    assert_eq!(
        fire_count, 5,
        "schedule must render exactly 5 next fire times"
    );

    // Healthz
    let hz = env.get("/healthz", None).await;
    assert_eq!(hz.status(), StatusCode::OK);
    assert_eq!(body_text(hz).await, "ok");

    // Static assets (no CDN)
    for asset in [
        "/static/bootstrap.min.css",
        "/static/bootstrap.bundle.min.js",
        "/static/app.css",
        "/static/app.js",
        "/static/favicon.svg",
    ] {
        let resp = env.get(asset, None).await;
        assert_eq!(resp.status(), StatusCode::OK, "static asset {asset}");
    }
    assert_eq!(
        env.get("/static/missing.js", None).await.status(),
        StatusCode::NOT_FOUND
    );

    // Metrics (Prometheus text format including WorkQueue depth, lag, and holes per table)
    env.state
        .work_queue
        .enqueue(dse_core::Split {
            id: 4101,
            job_id: 1,
            table: "lot_hist".into(),
            partition: None,
            payload: dse_core::SplitPayload::Serial {
                lower: Some(1),
                upper: Some(100),
            },
            estimated_rows: Some(100),
        })
        .await
        .unwrap();
    env.state
        .work_queue
        .enqueue(dse_core::Split {
            id: 4102,
            job_id: 1,
            table: "lot_hist".into(),
            partition: None,
            payload: dse_core::SplitPayload::Serial {
                lower: Some(101),
                upper: Some(200),
            },
            estimated_rows: Some(100),
        })
        .await
        .unwrap();
    env.state
        .work_queue
        .lease("worker-metrics", 1, std::time::Duration::from_secs(60))
        .await
        .unwrap();
    let old_ms = (chrono::Utc::now().timestamp_millis() - 5_000_000) as u64;
    env.state
        .state_store
        .save_batch(&[dse_core::traits::Checkpoint {
            table: "lot_hist".into(),
            token: 1,
            state: serde_json::json!({
                "hw": 500,
                "holes": [{ "start": 10, "end": 12, "first_seen_ms": old_ms }],
                "lag_seconds": 17
            }),
        }])
        .await
        .unwrap();

    let m = env.get("/metrics", None).await;
    assert_eq!(m.status(), StatusCode::OK);
    let ct = m
        .headers()
        .get("content-type")
        .and_then(|v| v.to_str().ok())
        .unwrap_or("");
    assert!(ct.starts_with("text/plain; version=0.0.4"));
    let metrics_body = body_text(m).await;
    assert!(metrics_body.contains("# TYPE dse_http_requests_total counter"));
    assert!(metrics_body.contains("dse_http_requests_total{"));
    assert!(metrics_body.contains("dse_audit_entries_total "));
    assert!(metrics_body.contains("dse_work_queue_depth{state=\"pending\"} 1\n"));
    assert!(metrics_body.contains("dse_work_queue_depth{state=\"leased\"} 1\n"));
    assert!(metrics_body.contains("dse_work_queue_backlog 1\n"));
    assert!(
        metrics_body.contains("dse_table_queue_depth{table=\"lot_hist\",state=\"pending\"} 1\n")
    );
    assert!(
        metrics_body.contains("dse_table_queue_depth{table=\"lot_hist\",state=\"leased\"} 1\n")
    );
    assert!(metrics_body.contains("dse_table_lag_seconds{table=\"lot_hist\"} 17\n"));
    assert!(metrics_body.contains("dse_table_holes{table=\"lot_hist\"} 3\n"));
    assert!(metrics_body.contains("dse_table_suspect_holes{table=\"lot_hist\"} 3\n"));
}

#[tokio::test]
async fn overview_jobs_cluster_render_live_state_and_schedule_run_now_enqueues_work() {
    let env = TestEnv::new().await;
    let (oper_c, oper_csrf) = env.login_as("oper1", "Pass1234!").await;

    let v0 = env.state.config_repo.config_version().await.unwrap();
    let audit0 = env.state.audit.count().await.unwrap();

    // Create source -> bumps config_version & writes audit
    let src_form = form_encode(&[
        ("_csrf", &oper_csrf),
        ("name", "ora_mfga"),
        ("kind", "oracle"),
        ("dsn", "127.0.0.1:11521/FREEPDB1"),
        ("username", "DSE_READER"),
        ("secret_ref", "env:DSE_ORACLE_PASS"),
        ("timezone", "Asia/Taipei"),
    ]);
    assert_eq!(
        env.post_form("/sources", &src_form, Some(&oper_c))
            .await
            .status(),
        StatusCode::SEE_OTHER
    );
    let v1 = env.state.config_repo.config_version().await.unwrap();
    let audit1 = env.state.audit.count().await.unwrap();
    assert!(v1 > v0, "creating source must bump config_version");
    assert_eq!(audit1, audit0 + 1);

    // Create table -> bumps config_version & writes audit
    let tbl_form = form_encode(&[
        ("_csrf", &oper_csrf),
        ("name", "lot_hist"),
        ("source", "ora_mfga"),
        ("mode", "cdc"),
        ("src_table", "MFGA.LOT_HIST"),
        ("cdc_table", "MFGA.LOT_HIST_CDC"),
        ("uk_cols", "LOT_ID,SEQ_NO"),
        ("group_commit", "off"),
    ]);
    assert_eq!(
        env.post_form("/tables", &tbl_form, Some(&oper_c))
            .await
            .status(),
        StatusCode::SEE_OTHER
    );
    let v2 = env.state.config_repo.config_version().await.unwrap();
    let audit2 = env.state.audit.count().await.unwrap();
    assert!(v2 > v1, "creating table must bump config_version");
    // The table plus its two default reconcile schedules, each audited.
    assert_eq!(audit2, audit1 + 3);
    let entries = env.state.audit.list(10).await.unwrap();
    assert_eq!(
        entries
            .iter()
            .filter(|e| e.action == "schedule.create" && e.target.starts_with("lot_hist_reconcile_"))
            .count(),
        2
    );

    // Create schedule -> bumps config_version & writes audit
    let sch_form = form_encode(&[
        ("_csrf", &oper_csrf),
        ("name", "reconcile_hourly"),
        ("sync_table", "lot_hist"),
        ("job_kind", "reconcile"),
        ("cron", "0 * * * *"),
        ("timezone", "Asia/Taipei"),
        ("misfire_policy", "run_once"),
        ("overlap_policy", "skip"),
    ]);
    assert_eq!(
        env.post_form("/schedules", &sch_form, Some(&oper_c))
            .await
            .status(),
        StatusCode::SEE_OTHER
    );
    let v3 = env.state.config_repo.config_version().await.unwrap();
    let audit3 = env.state.audit.count().await.unwrap();
    assert!(v3 > v2, "creating schedule must bump config_version");
    assert_eq!(audit3, audit2 + 1);

    // Save real StateStore checkpoint with hw, open holes, suspect holes, last_batch_id, lag
    let old_ms = (Utc::now().timestamp_millis() - 7_200_000) as u64; // 2h ago -> suspect!
    env.state
        .state_store
        .save_batch(&[Checkpoint {
            table: "lot_hist".into(),
            token: 11,
            state: json!({
                "source_name": "ora_mfga",
                "epoch": 1,
                "hw": 987654,
                "holes": [
                    { "start": 500, "end": 502, "first_seen_ms": old_ms },
                    { "start": 900, "end": 900, "first_seen_ms": Utc::now().timestamp_millis() as u64 }
                ],
                "last_batch_id": 333,
                "applied_batch_id": 333,
                "lag_seconds": 17
            }),
        }])
        .await
        .unwrap();

    // Overview renders live checkpoint metrics
    let ov_html = body_text(env.get("/", Some(&oper_c)).await).await;
    assert!(ov_html.contains("lot_hist"));
    assert!(ov_html.contains("987654")); // hw
    assert!(ov_html.contains("333")); // last_batch_id
    assert!(ov_html.contains("17s")); // lag
    assert!(ov_html.contains(&format!("v{v3}"))); // config_version
    assert!(ov_html.contains(">4<")); // total holes (3 + 1)
    assert!(ov_html.contains(">3<")); // suspect holes (3)

    // Schedule run_now enqueues onto WorkQueue and records audit entry
    let run_resp = env
        .post_form(
            "/schedules/reconcile_hourly/run",
            &form_encode(&[("_csrf", &oper_csrf)]),
            Some(&oper_c),
        )
        .await;
    assert_eq!(run_resp.status(), StatusCode::SEE_OTHER);
    assert_eq!(
        run_resp
            .headers()
            .get("location")
            .and_then(|v| v.to_str().ok()),
        Some("/jobs")
    );
    let audit4 = env.state.audit.count().await.unwrap();
    assert_eq!(audit4, audit3 + 1);
    let latest_audit = &env.state.audit.list(1).await.unwrap()[0];
    assert_eq!(latest_audit.action, "schedule.run_now");
    assert_eq!(latest_audit.target, "reconcile_hourly");

    // Enqueue + lease a split, elect leader, and acquire an enumerator lease
    env.state
        .work_queue
        .enqueue(Split {
            id: 4242,
            job_id: 77,
            table: "lot_hist".into(),
            partition: None,
            payload: SplitPayload::Watermark {
                lower: None,
                upper: None,
            },
            estimated_rows: Some(5000),
        })
        .await
        .unwrap();
    let leased = env
        .state
        .work_queue
        .lease("worker-alpha", 1, Duration::from_secs(60))
        .await
        .unwrap();
    assert_eq!(leased.len(), 1);
    let leader_lease = env
        .state
        .leader_election
        .campaign("pod-leader-0", Duration::from_secs(60))
        .await
        .unwrap()
        .expect("leader lease acquired");
    let enum_lease = env
        .state
        .lease_store
        .acquire("enum:lot_hist", "worker-beta", Duration::from_secs(60))
        .await
        .unwrap()
        .expect("enumerator lease acquired");
    env.state
        .worker_registry
        .register(
            &WorkerInfo {
                id: "pod-leader-0".into(),
                host: "host-leader-0".into(),
                version: "0.1.0".into(),
                capabilities: vec!["cdc".into(), "rebalancer".into()],
            },
            Duration::from_secs(60),
        )
        .await
        .unwrap();
    env.state
        .worker_registry
        .register(
            &WorkerInfo {
                id: "worker-beta".into(),
                host: "host-beta".into(),
                version: "0.1.0".into(),
                capabilities: vec!["snapshot".into()],
            },
            Duration::from_secs(60),
        )
        .await
        .unwrap();

    // /jobs renders WorkQueue items and Leases with owner, token, expiry
    let jobs_html = body_text(env.get("/jobs", Some(&oper_c)).await).await;
    assert!(jobs_html.contains("4242"));
    assert!(jobs_html.contains("worker-alpha"));
    assert!(jobs_html.contains("lease:enum:lot_hist"));
    assert!(jobs_html.contains("worker-beta"));
    assert!(jobs_html.contains(&enum_lease.token.to_string()));
    assert!(jobs_html.contains("pod-leader-0"));

    // /cluster renders current leader + WorkerRegistry heartbeats
    let cluster_html = body_text(env.get("/cluster", Some(&oper_c)).await).await;
    assert!(cluster_html.contains("pod-leader-0"));
    assert!(cluster_html.contains(&leader_lease.token.to_string()));
    assert!(cluster_html.contains("host-leader-0"));
    assert!(cluster_html.contains("worker-beta"));
    assert!(cluster_html.contains("host-beta"));
    assert!(cluster_html.contains("snapshot"));
    assert!(cluster_html.contains("local"));

    // Deregistering worker-beta immediately removes it from /cluster
    env.state
        .worker_registry
        .deregister("worker-beta")
        .await
        .unwrap();
    let cluster_after = body_text(env.get("/cluster", Some(&oper_c)).await).await;
    assert!(!cluster_after.contains("host-beta"));
}

#[tokio::test]
async fn replay_preview_and_secret_hygiene_enforcement() {
    let env = TestEnv::new().await;
    let (oper_c, oper_csrf) = env.login_as("oper1", "Pass1234!").await;
    let (appr_c, appr_csrf) = env.login_as("appr1", "Pass1234!").await;

    // Secret hygiene: inline password in DSN or raw password pattern in secret_ref rejected
    let inline_dsn = form_encode(&[
        ("_csrf", &oper_csrf),
        ("name", "ora_leak"),
        ("kind", "oracle"),
        ("dsn", "oracle://scott:tiger123@127.0.0.1:11521/FREEPDB1"),
        ("username", "scott"),
        ("secret_ref", "env:SCOTT_PASS"),
        ("timezone", "Asia/Taipei"),
    ]);
    assert_eq!(
        env.post_form("/sources", &inline_dsn, Some(&oper_c))
            .await
            .status(),
        StatusCode::BAD_REQUEST
    );
    let raw_pw_ref = form_encode(&[
        ("_csrf", &oper_csrf),
        ("name", "ora_leak2"),
        ("kind", "oracle"),
        ("dsn", "127.0.0.1:11521/FREEPDB1"),
        ("username", "scott"),
        ("secret_ref", "password=super_secret_pw"),
        ("timezone", "Asia/Taipei"),
    ]);
    assert_eq!(
        env.post_form("/sources", &raw_pw_ref, Some(&oper_c))
            .await
            .status(),
        StatusCode::BAD_REQUEST
    );
    // Neither secret string leaked into /sources or audit
    let src_html = body_text(env.get("/sources", Some(&oper_c)).await).await;
    assert!(!src_html.contains("tiger123"));
    assert!(!src_html.contains("super_secret_pw"));

    // Setup table + checkpoint, then run Replay Preview -> Submit -> Different Approver Approves
    let good_tbl = form_encode(&[
        ("_csrf", &oper_csrf),
        ("name", "mfg_lot_hist"),
        ("source", "ora_mfga"),
        ("mode", "cdc"),
        ("src_table", "MFGA.LOT_HIST"),
        ("cdc_table", "MFGA.LOT_HIST_CDC"),
        ("uk_cols", "LOT_ID"),
        ("group_commit", "off"),
    ]);
    assert_eq!(
        env.post_form("/tables", &good_tbl, Some(&oper_c))
            .await
            .status(),
        StatusCode::SEE_OTHER
    );
    env.state
        .state_store
        .save_batch(&[Checkpoint {
            table: "mfg_lot_hist".into(),
            token: 5,
            state: json!({ "hw": 55000, "holes": [], "last_batch_id": 88, "applied_batch_id": 88 }),
        }])
        .await
        .unwrap();

    // Preview does NOT create an approval record yet, but renders impact + confirmation modal
    let preview_resp = env
        .post_form(
            "/approvals/preview",
            &form_encode(&[
                ("_csrf", &oper_csrf),
                ("action", "Replay"),
                ("target_table", "mfg_lot_hist"),
                ("params", r#"{"from_batch":80}"#),
                ("reason", "replay missing batch"),
            ]),
            Some(&oper_c),
        )
        .await;
    assert_eq!(preview_resp.status(), StatusCode::OK);
    let pv_html = body_text(preview_resp).await;
    assert!(pv_html.contains("mfg_lot_hist"));
    assert!(pv_html.contains("55000"));
    assert!(pv_html.contains("modal-confirm-preview"));
    assert_eq!(env.state.approvals.list().await.unwrap().len(), 0);

    // Confirm submission -> creates pending request -> appr1 approves
    let req_resp = env
        .post_form(
            "/approvals/request",
            &form_encode(&[
                ("_csrf", &oper_csrf),
                ("action", "Replay"),
                ("target_table", "mfg_lot_hist"),
                ("params", r#"{"from_batch":80}"#),
                ("reason", "replay missing batch"),
            ]),
            Some(&oper_c),
        )
        .await;
    assert_eq!(req_resp.status(), StatusCode::SEE_OTHER);
    let req = &env.state.approvals.list().await.unwrap()[0];
    assert_eq!(req.status, ApprovalStatus::Pending);

    let appr_resp = env
        .post_form(
            &format!("/approvals/{}/approve", req.id),
            &form_encode(&[("_csrf", &appr_csrf), ("note", "preview verified")]),
            Some(&appr_c),
        )
        .await;
    assert_eq!(appr_resp.status(), StatusCode::SEE_OTHER);
    let done = &env.state.approvals.list().await.unwrap()[0];
    assert_eq!(done.status, ApprovalStatus::ApprovedExecuted);
    assert_eq!(done.decided_by.as_deref(), Some("appr1"));
}

#[tokio::test]
async fn approved_action_is_recorded_exactly_once() {
    let env = TestEnv::new().await;
    let (oper_c, oper_csrf) = env.login_as("oper1", "Pass1234!").await;
    let (appr_c, appr_csrf) = env.login_as("appr1", "Pass1234!").await;
    let (admin_c, admin_csrf) = env.login_as("admin1", "Pass1234!").await;

    // Submit one DataInit request
    assert_eq!(
        env.post_form(
            "/approvals/request",
            &form_encode(&[
                ("_csrf", &oper_csrf),
                ("action", "DataInit"),
                ("target_table", "lot_hist"),
                ("params", r#"{"chunks":16}"#),
                ("reason", "initial rebuild"),
            ]),
            Some(&oper_c),
        )
        .await
        .status(),
        StatusCode::SEE_OTHER
    );
    let req_id = env.state.approvals.list().await.unwrap()[0].id;

    // First approval succeeds and records the stub execution once
    assert_eq!(
        env.post_form(
            &format!("/approvals/{req_id}/approve"),
            &form_encode(&[("_csrf", &appr_csrf), ("note", "first approval")]),
            Some(&appr_c),
        )
        .await
        .status(),
        StatusCode::SEE_OTHER
    );

    // Second approval attempt by another reviewer MUST fail with 409 Conflict
    assert_eq!(
        env.post_form(
            &format!("/approvals/{req_id}/approve"),
            &form_encode(&[("_csrf", &admin_csrf), ("note", "duplicate approval")]),
            Some(&admin_c),
        )
        .await
        .status(),
        StatusCode::CONFLICT
    );

    // Exactly one approval record exists, with real JobSpec enqueued once in WorkQueue and job_id in audit
    let all = env.state.approvals.list().await.unwrap();
    assert_eq!(all.len(), 1);
    assert_eq!(all[0].status, ApprovalStatus::ApprovedExecuted);
    assert_eq!(all[0].decided_by.as_deref(), Some("appr1"));
    let expected_job_id = dse_jobs::approval_job_id(req_id);
    assert!(all[0].execution_stub.as_deref().is_some_and(|s| {
        s.contains(&format!("enqueued job_id={expected_job_id}")) && s.contains("DataInit")
    }));

    let queued = env.state.inspector.list_work_items(50).await.unwrap();
    assert_eq!(
        queued.len(),
        1,
        "approved action must enqueue exactly one WorkQueue item"
    );
    assert_eq!(queued[0].split.id, expected_job_id);
    assert_eq!(queued[0].split.job_id, expected_job_id);
    let spec = dse_jobs::JobSpec::from_split(&queued[0].split)
        .expect("enqueued split must carry JobSpec")
        .unwrap();
    assert_eq!(spec.approval_id, Some(req_id));
    assert_eq!(spec.kind_name(), "data_init");
    assert_eq!(spec.table, "lot_hist");

    let approve_audits: Vec<_> = env
        .state
        .audit
        .list(100)
        .await
        .unwrap()
        .into_iter()
        .filter(|e| e.action == "approval.approve.DataInit" && e.result == "ok")
        .collect();
    assert_eq!(
        approve_audits.len(),
        1,
        "approved action must be audited/recorded exactly once"
    );
    assert_eq!(
        approve_audits[0]
            .after
            .as_ref()
            .and_then(|v| v.get("job_id"))
            .and_then(|v| v.as_u64()),
        Some(expected_job_id),
        "audit entry must record the enqueued job_id"
    );
}

#[tokio::test]
async fn meta_column_naming_profile_table_binding_preview_and_two_person_approval() {
    let env = TestEnv::new().await;
    let (oper_c, oper_csrf) = env.login_as("oper1", "Pass1234!").await;
    let (appr_c, appr_csrf) = env.login_as("appr1", "Pass1234!").await;

    // 1. Update global metadata naming profile via console form
    let prof_resp = env
        .post_form(
            "/meta/profile",
            &form_encode(&[
                ("_csrf", &oper_csrf),
                ("expected_version", "0"),
                ("overrides", "seq=dse_seq\nis_deleted=dse_deleted"),
            ]),
            Some(&oper_c),
        )
        .await;
    assert_eq!(prof_resp.status(), StatusCode::SEE_OTHER);

    // Verify global profile rendered on /meta
    let meta_html = body_text(env.get("/meta", Some(&oper_c)).await).await;
    assert!(meta_html.contains("dse_seq"));
    assert!(meta_html.contains("dse_deleted"));

    // 2. Reject creating a table whose metadata name collides with a source column
    let collide_resp = env
        .post_form(
            "/tables",
            &form_encode(&[
                ("_csrf", &oper_csrf),
                ("name", "bad_tbl"),
                ("source", "ora_mfga"),
                ("mode", "cdc"),
                ("src_table", "MFGA.BAD_TBL"),
                ("cdc_table", "MFGA.BAD_TBL_CDC"),
                ("uk_cols", "ID"),
                ("source_columns", "DSE_SEQ,QTY"),
                ("group_commit", "off"),
            ]),
            Some(&oper_c),
        )
        .await;
    assert_eq!(collide_resp.status(), StatusCode::BAD_REQUEST);

    // 3. Create table inheriting global profile + per-table override -> frozen at v1 + revision recorded
    let create_resp = env
        .post_form(
            "/tables",
            &form_encode(&[
                ("_csrf", &oper_csrf),
                ("name", "lot_hist"),
                ("source", "ora_mfga"),
                ("mode", "cdc"),
                ("src_table", "MFGA.LOT_HIST"),
                ("cdc_table", "MFGA.LOT_HIST_CDC"),
                ("uk_cols", "LOT_ID,SEQ_NO"),
                ("source_columns", "QTY,STATUS"),
                ("meta_overrides", "op=dse_op"),
                ("group_commit", "off"),
            ]),
            Some(&oper_c),
        )
        .await;
    assert_eq!(create_resp.status(), StatusCode::SEE_OTHER);

    let saved = env
        .state
        .config_repo
        .get_table("lot_hist")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(saved.item.meta_columns_version, 1);
    assert_eq!(
        saved
            .item
            .meta_columns
            .name(dse_core::meta_columns::MetaColumn::Seq),
        "dse_seq"
    );
    assert_eq!(
        saved
            .item
            .meta_columns
            .name(dse_core::meta_columns::MetaColumn::Op),
        "dse_op"
    );
    let revs = env.state.meta_revisions.list("lot_hist").await.unwrap();
    assert_eq!(revs.len(), 1);
    assert_eq!(revs[0].version, 1);
    assert_eq!(revs[0].changed_by, "oper1");

    // 4. Subsequent global profile change does NOT mutate existing table's frozen binding
    let prof2 = env
        .post_form(
            "/meta/profile",
            &form_encode(&[
                ("_csrf", &oper_csrf),
                ("expected_version", "1"),
                ("overrides", "seq=other_seq"),
            ]),
            Some(&oper_c),
        )
        .await;
    assert_eq!(prof2.status(), StatusCode::SEE_OTHER);
    let still_frozen = env
        .state
        .config_repo
        .get_table("lot_hist")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        still_frozen
            .item
            .meta_columns
            .name(dse_core::meta_columns::MetaColumn::Seq),
        "dse_seq"
    );

    // 5. Creation-only column (`cdc_date`) rename preview is rejected with 400
    let bad_pv = env
        .post_form(
            "/tables/lot_hist/meta/preview",
            &form_encode(&[
                ("_csrf", &oper_csrf),
                ("overrides", "cdc_date=dse_cdc_date"),
                ("reason", "try partition rename"),
            ]),
            Some(&oper_c),
        )
        .await;
    assert_eq!(bad_pv.status(), StatusCode::BAD_REQUEST);
    let bad_html = body_text(bad_pv).await;
    assert!(bad_html.contains("creation-only"));

    // 6. Valid rename preview renders diff, then submit creates two-person RenameMetaColumns approval
    let pv_resp = env
        .post_form(
            "/tables/lot_hist/meta/preview",
            &form_encode(&[
                ("_csrf", &oper_csrf),
                ("overrides", "serial_id=dse_sid"),
                ("reason", "align naming standard"),
            ]),
            Some(&oper_c),
        )
        .await;
    assert_eq!(pv_resp.status(), StatusCode::OK);
    let pv_html = body_text(pv_resp).await;
    assert!(pv_html.contains("dse_sid"));
    assert!(pv_html.contains("v1 -&gt; v2") || pv_html.contains("v1 -> v2"));

    let sub_resp = env
        .post_form(
            "/tables/lot_hist/meta/rename",
            &form_encode(&[
                ("_csrf", &oper_csrf),
                ("overrides", "serial_id=dse_sid"),
                ("reason", "align naming standard"),
            ]),
            Some(&oper_c),
        )
        .await;
    assert_eq!(sub_resp.status(), StatusCode::SEE_OTHER);

    let pending = env.state.approvals.list().await.unwrap();
    assert_eq!(pending.len(), 1);
    assert_eq!(pending[0].action, DangerousAction::RenameMetaColumns);
    assert_eq!(pending[0].status, ApprovalStatus::Pending);
    // The approval carries the typed job contract: changes against the previewed version.
    let rename: dse_jobs::RenameMetaColumnsParams =
        serde_json::from_value(pending[0].params.clone()).expect("typed rename params");
    assert_eq!(rename.expected_version, 1);
    assert!(matches!(
        &rename.target,
        dse_jobs::MetaRenameTarget::Changes(c) if !c.is_empty()
    ));
    // An unknown logical key is refused as invalid input (400), not sent to the worker.
    let mut bad = dse_server::MetaRenamePreview {
        table: "t".into(),
        from_version: 1,
        to_version: 2,
        reason: "r".into(),
        changes: Vec::new(),
        next_names: Default::default(),
    };
    bad.changes.push(dse_server::MetaRenameChange {
        logical_key: "no_such_column".into(),
        old_name: "a".into(),
        new_name: "b".into(),
        layers: Vec::new(),
        comment_tag: String::new(),
    });
    assert!(matches!(
        dse_server::api::rename_job_params(&bad),
        Err(dse_core::Error::InvalidInput(_))
    ));

    // 7. Approver approves -> recorded once & audited
    let appr_resp = env
        .post_form(
            &format!("/approvals/{}/approve", pending[0].id),
            &form_encode(&[("_csrf", &appr_csrf), ("note", "naming approved")]),
            Some(&appr_c),
        )
        .await;
    assert_eq!(appr_resp.status(), StatusCode::SEE_OTHER);
    let done = &env.state.approvals.list().await.unwrap()[0];
    assert_eq!(done.status, ApprovalStatus::ApprovedExecuted);
    assert!(
        done.execution_stub
            .as_deref()
            .is_some_and(|s| s.contains("RenameMetaColumns"))
    );

    let audits = env.state.audit.list(50).await.unwrap();
    assert!(audits.iter().any(|e| e.action == "meta.profile.update"));
    assert!(
        audits
            .iter()
            .any(|e| e.action == "approval.request.RenameMetaColumns")
    );
    assert!(
        audits
            .iter()
            .any(|e| e.action == "approval.approve.RenameMetaColumns")
    );
}

#[tokio::test]
async fn notification_channels_test_alert_audit_and_approval_pending_webhook() {
    use axum::body::Bytes;
    use axum::extract::State;
    use axum::http::{HeaderMap, Request, header};
    use axum::routing::post;
    use axum::{Router, body::Body};
    use dse_ops::{
        EnvSecretProvider, WEBHOOK_CODE_HEADER, WEBHOOK_SIG_HEADER, WEBHOOK_TS_HEADER,
        verify_webhook_signature,
    };
    use std::sync::Arc;
    use tokio::net::TcpListener;
    use tokio::sync::Mutex;
    use tower::ServiceExt;

    struct CapturedReq {
        headers: Vec<(String, String)>,
        body: Vec<u8>,
    }
    #[derive(Clone, Default)]
    struct HookSink {
        received: Arc<Mutex<Vec<CapturedReq>>>,
    }
    async fn capture(State(sink): State<HookSink>, headers: HeaderMap, body: Bytes) -> StatusCode {
        let hdrs = headers
            .iter()
            .filter_map(|(k, v)| {
                v.to_str()
                    .ok()
                    .map(|s| (k.as_str().to_ascii_lowercase(), s.to_string()))
            })
            .collect();
        sink.received.lock().await.push(CapturedReq {
            headers: hdrs,
            body: body.to_vec(),
        });
        StatusCode::OK
    }

    let sink = HookSink::default();
    let hook_app = Router::new()
        .route("/hook", post(capture))
        .with_state(sink.clone());
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let hook_url = format!("http://{addr}/hook");
    tokio::spawn(async move {
        let _ = axum::serve(listener, hook_app).await;
    });

    let secrets = Arc::new(EnvSecretProvider::with_lookup(|k| {
        (k == "DSE_WF_HOOK_SECRET").then(|| "wf-signing-secret-xyz".into())
    }));
    let env = TestEnv::new().await.with_secret_provider(secrets);
    let (admin_c, admin_csrf) = env.login_as("admin1", "Pass1234!").await;
    let (oper_c, oper_csrf) = env.login_as("oper1", "Pass1234!").await;

    // 1. Plaintext password in secret_ref is rejected with 400
    let bad_resp = env
        .post_form(
            "/notifications",
            &form_encode(&[
                ("_csrf", &admin_csrf),
                ("name", "bad_hook"),
                ("kind", "webhook"),
                ("min_severity", "info"),
                ("webhook_url", &hook_url),
                ("secret_ref", "password=plaintext"),
            ]),
            Some(&admin_c),
        )
        .await;
    assert_eq!(bad_resp.status(), StatusCode::BAD_REQUEST);

    // 2. Register signed webhook channel via console form (secret reference only, Admin only)
    let ok_resp = env
        .post_form(
            "/notifications",
            &form_encode(&[
                ("_csrf", &admin_csrf),
                ("name", "ops_hook"),
                ("kind", "webhook"),
                ("min_severity", "info"),
                ("webhook_url", &hook_url),
                ("secret_ref", "env:DSE_WF_HOOK_SECRET"),
            ]),
            Some(&admin_c),
        )
        .await;
    assert_eq!(ok_resp.status(), StatusCode::SEE_OTHER);

    // 3. Click "send test alert" -> approval-free 200 OK, signed HMAC webhook delivered, audited
    let test_resp = env
        .post_form(
            "/notifications/ops_hook/test",
            &form_encode(&[("_csrf", &admin_csrf)]),
            Some(&admin_c),
        )
        .await;
    assert_eq!(test_resp.status(), StatusCode::OK);
    let test_html = body_text(test_resp).await;
    assert!(test_html.contains("ops_hook"));
    assert!(!test_html.contains("wf-signing-secret-xyz"));

    // 4. Submit an approval request -> ApprovalPending (DSE-010) alert dispatched automatically
    let req_resp = env
        .post_form(
            "/approvals/request",
            &form_encode(&[
                ("_csrf", &oper_csrf),
                ("action", "DataInit"),
                ("target_table", "lot_hist"),
                ("params", "{}"),
                ("reason", "initial bootstrap"),
            ]),
            Some(&oper_c),
        )
        .await;
    assert_eq!(req_resp.status(), StatusCode::SEE_OTHER);

    let deliveries = sink.received.lock().await;
    assert_eq!(deliveries.len(), 2, "expected test alert + DSE-010 alert");

    // Verify first delivery (DSE-TEST) signature & headers
    let r0 = &deliveries[0];
    let get_h = |hdrs: &[(String, String)], k: &str| {
        hdrs.iter()
            .find(|(hk, _)| hk == k)
            .map(|(_, v)| v.clone())
            .unwrap()
    };
    assert_eq!(get_h(&r0.headers, WEBHOOK_CODE_HEADER), "DSE-TEST");
    let ts0: i64 = get_h(&r0.headers, WEBHOOK_TS_HEADER).parse().unwrap();
    assert!(verify_webhook_signature(
        "wf-signing-secret-xyz",
        ts0,
        &r0.body,
        &get_h(&r0.headers, WEBHOOK_SIG_HEADER)
    ));

    // Verify second delivery (DSE-010 ApprovalPending) from alert catalogue
    let r1 = &deliveries[1];
    assert_eq!(get_h(&r1.headers, WEBHOOK_CODE_HEADER), "DSE-010");
    let ts1: i64 = get_h(&r1.headers, WEBHOOK_TS_HEADER).parse().unwrap();
    assert!(verify_webhook_signature(
        "wf-signing-secret-xyz",
        ts1,
        &r1.body,
        &get_h(&r1.headers, WEBHOOK_SIG_HEADER)
    ));
    let payload1: serde_json::Value = serde_json::from_slice(&r1.body).unwrap();
    assert_eq!(payload1["code"], "DSE-010");
    assert_eq!(payload1["severity"], "warning");
    assert_eq!(payload1["table"], "lot_hist");

    // 5. Audit log contains approval-free notification.test and never leaks secret
    let audits = env.state.audit.list(50).await.unwrap();
    assert!(
        audits
            .iter()
            .any(|e| e.action == "notification.test" && e.target == "ops_hook" && e.result == "ok")
    );
    let audit_dump = serde_json::to_string(&audits).unwrap();
    assert!(!audit_dump.contains("wf-signing-secret-xyz"));

    // 6. Verify JSON API endpoints (/api/v1/notifications, /api/v1/alerts/catalogue)
    let tok = env
        .state
        .tokens
        .create(
            "admin1",
            Role::Admin,
            "oper1",
            "ops-api",
            Role::Operator,
            Some(30),
        )
        .await
        .unwrap()
        .plaintext;
    let cat_req = Request::builder()
        .method("GET")
        .uri("/api/v1/alerts/catalogue")
        .header(header::AUTHORIZATION, format!("Bearer {tok}"))
        .body(Body::empty())
        .unwrap();
    let cat_resp = env.app.clone().oneshot(cat_req).await.unwrap();
    assert_eq!(cat_resp.status(), StatusCode::OK);
    let cat_json: Vec<serde_json::Value> =
        serde_json::from_str(&body_text(cat_resp).await).unwrap();
    assert_eq!(cat_json.len(), 17);
    assert!(cat_json.iter().any(|e| e["code"] == "DSE-010"));
    assert!(cat_json.iter().any(|e| e["code"] == "DSE-012"));
    assert!(cat_json.iter().any(|e| e["code"] == "DSE-013"));
    assert!(cat_json.iter().any(|e| e["code"] == "DSE-014"));
    assert!(cat_json.iter().any(|e| e["code"] == "DSE-015"));
    assert!(cat_json.iter().any(|e| e["code"] == "DSE-017"));
}

#[tokio::test]
async fn table_create_runs_bootstrapper_and_displays_drift_on_tables_page_and_api() {
    use async_trait::async_trait;
    use axum::body::Body;
    use axum::http::{Request, header};
    use chrono::Utc;
    use dse_server::{
        AppState, SourceConfig, StoreBundle, SyncTableConfig, TableBootstrapStatus,
        TableBootstrapper, build_router,
    };
    use std::sync::Arc;
    use tower::ServiceExt;

    struct StubBootstrapper;

    #[async_trait]
    impl TableBootstrapper for StubBootstrapper {
        async fn bootstrap(
            &self,
            table: &SyncTableConfig,
            _source: Option<&SourceConfig>,
        ) -> dse_core::Result<TableBootstrapStatus> {
            Ok(TableBootstrapStatus {
                bootstrapped_at: Utc::now(),
                log_state: "created".into(),
                raw_state: "existing".into(),
                raw_v_state: "created".into(),
                clean: false,
                drift_items: vec![format!(
                    "raw.{}.QTY: type mismatch (expected=DECIMAL(18,4), actual=DOUBLE)",
                    table.name
                )],
                warnings: Vec::new(),
                error: None,
                date_uk_cols: Vec::new(),
            })
        }
    }

    let state = AppState::from_bundle(
        StoreBundle::local(),
        b"bootstrap-test-signing-key-32b!!".to_vec(),
    )
    .with_bootstrapper(Arc::new(StubBootstrapper));
    state
        .users
        .create_user("oper1", "Pass1234!", Role::Operator)
        .await
        .unwrap();
    state
        .config_repo
        .put_source(
            SourceConfig {
                name: "ora_mfga".into(),
                kind: "oracle".into(),
                source_group: Some("mfg".into()),
                dsn: "oracle:1521/FREEPDB1".into(),
                username: "DSE_READER".into(),
                secret_ref: "env:ORA_PW".into(),
                timezone: "Asia/Taipei".into(),
                change_probe: false,
                enabled: true,
                default_owner: None,
                hole_suspect_after_secs: None,
            },
            None,
        )
        .await
        .unwrap();

    let app = build_router(state.clone());

    // Log in via POST /login to obtain session cookie + CSRF token
    let login_page = app
        .clone()
        .oneshot(
            Request::builder()
                .uri("/login")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    let pre_cookie = login_page
        .headers()
        .get_all(header::SET_COOKIE)
        .iter()
        .filter_map(|v| v.to_str().ok())
        .filter_map(|s| s.split(';').next())
        .collect::<Vec<_>>()
        .join("; ");
    let login_html = body_text(login_page).await;
    let csrf_pos = login_html.find("name=\"_csrf\" value=\"").unwrap() + 20;
    let pre_csrf = &login_html[csrf_pos..csrf_pos + login_html[csrf_pos..].find('"').unwrap()];

    let login_resp = app
        .clone()
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/login")
                .header(header::CONTENT_TYPE, "application/x-www-form-urlencoded")
                .header(header::COOKIE, &pre_cookie)
                .body(Body::from(form_encode(&[
                    ("_csrf", pre_csrf),
                    ("username", "oper1"),
                    ("password", "Pass1234!"),
                ])))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(login_resp.status(), StatusCode::SEE_OTHER);
    let cookie = login_resp
        .headers()
        .get_all(header::SET_COOKIE)
        .iter()
        .filter_map(|v| v.to_str().ok())
        .filter_map(|s| s.split(';').next())
        .collect::<Vec<_>>()
        .join("; ");

    // Fetch /tables to read authenticated CSRF token
    let tables_pre = app
        .clone()
        .oneshot(
            Request::builder()
                .uri("/tables")
                .header(header::COOKIE, format!("{cookie}; dse_lang=en"))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    let pre_html = body_text(tables_pre).await;
    let cpos = pre_html.find("name=\"_csrf\" value=\"").unwrap() + 20;
    let csrf = pre_html[cpos..cpos + pre_html[cpos..].find('"').unwrap()].to_string();

    // Create table -> invokes StubBootstrapper and stores drift status
    let create_resp = app
        .clone()
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/tables")
                .header(header::CONTENT_TYPE, "application/x-www-form-urlencoded")
                .header(header::COOKIE, format!("{cookie}; dse_lang=en"))
                .body(Body::from(form_encode(&[
                    ("_csrf", &csrf),
                    ("name", "drifted_lot"),
                    ("source", "ora_mfga"),
                    ("mode", "cdc"),
                    ("src_table", "MFG.LOT_HIST"),
                    ("cdc_table", "MFG.LOT_HIST_CDC"),
                    ("uk_cols", "LOT_ID,SEQ_NO"),
                    ("group_commit", "off"),
                ])))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(create_resp.status(), StatusCode::SEE_OTHER);

    // GET /tables renders drift count button and drift detail modal
    let tables_resp = app
        .clone()
        .oneshot(
            Request::builder()
                .uri("/tables")
                .header(header::COOKIE, format!("{cookie}; dse_lang=en"))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(tables_resp.status(), StatusCode::OK);
    let html = body_text(tables_resp).await;
    assert!(
        html.contains("1 drift"),
        "expected drift badge in /tables HTML"
    );
    assert!(
        html.contains("id=\"modal-drift-0\"")
            && html.contains("raw.drifted_lot.QTY: type mismatch"),
        "expected drift detail modal in /tables HTML"
    );

    // GET /api/v1/tables exposes bootstrap status + drift_items
    let tok = state
        .tokens
        .create(
            "oper1",
            Role::Admin,
            "oper1",
            "bs-api",
            Role::Operator,
            Some(30),
        )
        .await
        .unwrap()
        .plaintext;
    let api_resp = app
        .clone()
        .oneshot(
            Request::builder()
                .uri("/api/v1/tables/drifted_lot")
                .header(header::AUTHORIZATION, format!("Bearer {tok}"))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(api_resp.status(), StatusCode::OK);
    let tbl_json: serde_json::Value = serde_json::from_str(&body_text(api_resp).await).unwrap();
    assert_eq!(tbl_json["bootstrap"]["clean"], false);
    assert_eq!(
        tbl_json["bootstrap"]["drift_items"][0],
        "raw.drifted_lot.QTY: type mismatch (expected=DECIMAL(18,4), actual=DOUBLE)"
    );
}

/// Replay preview carries a bounded row estimate from the log (GA-O8): one capped,
/// bind-only count per preview, on the batch range for `doris_log` and the serial range for
/// `oracle_cdc` (ending at `to_serial`, else the high watermark); an estimator failure leaves
/// the preview usable without an estimate.
#[tokio::test]
async fn replay_preview_shows_a_bounded_row_estimate() {
    use async_trait::async_trait;
    use axum::body::Body;
    use axum::http::{Request, header};
    use dse_server::replay_estimate::{
        DEFAULT_ESTIMATE_CAP, ReplayEstimateRequest, ReplayEstimator,
    };
    use std::sync::{Arc, Mutex};
    use tower::ServiceExt;

    #[derive(Default)]
    struct Fake {
        seen: Mutex<Vec<ReplayEstimateRequest>>,
    }
    #[async_trait]
    impl ReplayEstimator for Fake {
        async fn count(&self, req: &ReplayEstimateRequest) -> dse_core::Result<u64> {
            self.seen.lock().unwrap().push(req.clone());
            match req.from {
                13 => Err(dse_core::Error::Backend("doris down".into())),
                7 => Ok(req.cap),
                _ => Ok(req.to - req.from + 1),
            }
        }
    }

    let env = TestEnv::new().await;
    let (oper_c, oper_csrf) = env.login_as("oper1", "Pass1234!").await;
    let tbl = form_encode(&[
        ("_csrf", &oper_csrf),
        ("name", "est_lot_hist"),
        ("source", "ora_mfga"),
        ("mode", "cdc"),
        ("src_table", "MFGA.LOT_HIST"),
        ("cdc_table", "MFGA.LOT_HIST_CDC"),
        ("uk_cols", "LOT_ID"),
        ("group_commit", "off"),
    ]);
    assert_eq!(
        env.post_form("/tables", &tbl, Some(&oper_c)).await.status(),
        StatusCode::SEE_OTHER
    );
    env.state
        .state_store
        .save_batch(&[Checkpoint {
            table: "est_lot_hist".into(),
            token: 5,
            state: json!({ "hw": 500, "holes": [], "last_batch_id": 88, "applied_batch_id": 88 }),
        }])
        .await
        .unwrap();
    let fake = Arc::new(Fake::default());
    let state = env
        .state
        .clone()
        .with_replay_estimator(fake.clone(), "dse_log");
    let app = dse_server::build_router(state.clone());
    let tok = state
        .tokens
        .create(
            "admin1",
            Role::Admin,
            "oper1",
            "est",
            Role::Operator,
            Some(1),
        )
        .await
        .unwrap()
        .plaintext;
    let preview = |params: serde_json::Value| {
        let app = app.clone();
        let tok = tok.clone();
        async move {
            let body = json!({"target_table": "est_lot_hist", "params": params,
                              "reason": "estimate"});
            let req = Request::builder()
                .method("POST")
                .uri("/api/v1/replay/preview")
                .header(header::AUTHORIZATION, format!("Bearer {tok}"))
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from(body.to_string()))
                .unwrap();
            let resp = app.oneshot(req).await.unwrap();
            assert_eq!(resp.status(), StatusCode::OK);
            serde_json::from_str::<serde_json::Value>(&body_text(resp).await).unwrap()
        }
    };

    let v = preview(json!({"mode": "doris_log", "from_batch": 80})).await;
    assert_eq!(
        v["replay_estimate"],
        json!({"rows": 9, "capped": false, "basis": "batch", "from": 80, "to": 88, "epoch": 0})
    );
    let v = preview(
        json!({"mode": "oracle_cdc", "from_serial": 101, "to_serial": 150,
                           "target": "log_only"}),
    )
    .await;
    assert_eq!(v["replay_estimate"]["rows"], 50);
    assert_eq!(v["replay_estimate"]["basis"], "serial");
    let v = preview(json!({"mode": "oracle_cdc", "from_serial": 7})).await;
    assert_eq!(v["replay_estimate"]["capped"], true);
    assert_eq!(v["replay_estimate"]["to"], 500);
    let v = preview(json!({"mode": "oracle_cdc", "from_serial": 13})).await;
    assert!(v["replay_estimate"].is_null(), "{v}");
    // A start given by time cannot be bounded from the log: no count is sent.
    let v = preview(json!({"mode": "doris_log", "from_time": "2026-03-08T10:00:00Z"})).await;
    assert!(v["replay_estimate"].is_null(), "{v}");

    let seen = fake.seen.lock().unwrap().clone();
    assert_eq!(seen.len(), 4, "one count per bounded preview: {seen:?}");
    for r in &seen {
        assert_eq!(
            (r.log_db.as_str(), r.log_table.as_str()),
            ("dse_log", "est_lot_hist")
        );
        assert_eq!(r.cap, DEFAULT_ESTIMATE_CAP);
        let (sql, _) = r.sql().unwrap();
        assert!(sql.contains("LIMIT ?") && !sql.contains("80"), "{sql}");
    }
}
