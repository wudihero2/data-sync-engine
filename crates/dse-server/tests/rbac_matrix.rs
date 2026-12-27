mod common;

use axum::http::StatusCode;
use common::{TestEnv, form_encode};
use dse_server::{
    DangerousAction, NotificationChannelConfig, Role, ScheduleConfig, SourceConfig, SyncTableConfig,
};
use serde_json::json;

/// Seed one fixture of each config resource so edit/pause/toggle/approve routes target real entities.
async fn seed_fixtures(env: &TestEnv) {
    env.state
        .config_repo
        .put_source(
            SourceConfig {
                name: "ora_mfga".into(),
                kind: "oracle".into(),
                source_group: Some("mfg".into()),
                dsn: "127.0.0.1:11521/FREEPDB1".into(),
                username: "DSE_READER".into(),
                secret_ref: "oracle/mfga".into(),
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

    env.state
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

    env.state
        .config_repo
        .put_schedule(
            ScheduleConfig {
                name: "nightly_reconcile".into(),
                sync_table: Some("lot_hist".into()),
                job_kind: "reconcile".into(),
                cron: "0 2 * * *".into(),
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

    env.state
        .config_repo
        .put_notification_channel(
            NotificationChannelConfig {
                name: "ops_hook".into(),
                kind: "webhook".into(),
                enabled: true,
                min_severity: "info".into(),
                webhook_url: Some("http://127.0.0.1:19999/hook".into()),
                webhook_secret_ref: Some("env:DSE_WEBHOOK_SECRET".into()),
                smtp_host: None,
                smtp_port: None,
                smtp_username: None,
                smtp_password_secret_ref: None,
                smtp_from: None,
                smtp_to: vec![],
                smtp_tls: "starttls".into(),
                rate_limit_per_min: 30,
                dedup_window_secs: 300,
            },
            None,
        )
        .await
        .unwrap();
}

#[tokio::test]
async fn rbac_matrix_get_routes_for_all_roles_and_anonymous() {
    let env = TestEnv::new().await;
    seed_fixtures(&env).await;
    let (viewer_c, _) = env.login_as("viewer1", "Pass1234!").await;
    let (oper_c, _) = env.login_as("oper1", "Pass1234!").await;
    let (appr_c, _) = env.login_as("appr1", "Pass1234!").await;
    let (admin_c, _) = env.login_as("admin1", "Pass1234!").await;

    // (path, viewer, operator, approver, admin)
    let matrix: &[(&str, StatusCode, StatusCode, StatusCode, StatusCode)] = &[
        (
            "/",
            StatusCode::OK,
            StatusCode::OK,
            StatusCode::OK,
            StatusCode::OK,
        ),
        (
            "/tables",
            StatusCode::OK,
            StatusCode::OK,
            StatusCode::OK,
            StatusCode::OK,
        ),
        (
            "/tables/lot_hist/meta",
            StatusCode::OK,
            StatusCode::OK,
            StatusCode::OK,
            StatusCode::OK,
        ),
        (
            "/meta",
            StatusCode::OK,
            StatusCode::OK,
            StatusCode::OK,
            StatusCode::OK,
        ),
        (
            "/sources",
            StatusCode::OK,
            StatusCode::OK,
            StatusCode::OK,
            StatusCode::OK,
        ),
        (
            "/schedules",
            StatusCode::OK,
            StatusCode::OK,
            StatusCode::OK,
            StatusCode::OK,
        ),
        (
            "/dq",
            StatusCode::OK,
            StatusCode::OK,
            StatusCode::OK,
            StatusCode::OK,
        ),
        (
            "/jobs",
            StatusCode::OK,
            StatusCode::OK,
            StatusCode::OK,
            StatusCode::OK,
        ),
        (
            "/cluster",
            StatusCode::OK,
            StatusCode::OK,
            StatusCode::OK,
            StatusCode::OK,
        ),
        (
            "/approvals",
            StatusCode::OK,
            StatusCode::OK,
            StatusCode::OK,
            StatusCode::OK,
        ),
        (
            "/notifications",
            StatusCode::OK,
            StatusCode::OK,
            StatusCode::OK,
            StatusCode::OK,
        ),
        (
            "/audit",
            StatusCode::FORBIDDEN,
            StatusCode::FORBIDDEN,
            StatusCode::OK,
            StatusCode::OK,
        ),
        (
            "/users",
            StatusCode::FORBIDDEN,
            StatusCode::FORBIDDEN,
            StatusCode::FORBIDDEN,
            StatusCode::OK,
        ),
        // Self-service: every role may open /tokens (non-admins see only their own tokens).
        (
            "/tokens",
            StatusCode::OK,
            StatusCode::OK,
            StatusCode::OK,
            StatusCode::OK,
        ),
        // Self-service table sync requests: every role may list own and open the form.
        (
            "/requests",
            StatusCode::OK,
            StatusCode::OK,
            StatusCode::OK,
            StatusCode::OK,
        ),
        (
            "/requests/new",
            StatusCode::OK,
            StatusCode::OK,
            StatusCode::OK,
            StatusCode::OK,
        ),
    ];

    for &(path, exp_v, exp_o, exp_ap, exp_ad) in matrix {
        // Anonymous must redirect to /login
        let anon = env.get(path, None).await;
        assert_eq!(anon.status(), StatusCode::SEE_OTHER, "anon GET {path}");
        assert_eq!(
            anon.headers().get("location").and_then(|v| v.to_str().ok()),
            Some("/login"),
            "anon GET {path} location"
        );

        assert_eq!(
            env.get(path, Some(&viewer_c)).await.status(),
            exp_v,
            "viewer GET {path}"
        );
        assert_eq!(
            env.get(path, Some(&oper_c)).await.status(),
            exp_o,
            "operator GET {path}"
        );
        assert_eq!(
            env.get(path, Some(&appr_c)).await.status(),
            exp_ap,
            "approver GET {path}"
        );
        assert_eq!(
            env.get(path, Some(&admin_c)).await.status(),
            exp_ad,
            "admin GET {path}"
        );
    }
}

#[tokio::test]
async fn rbac_matrix_post_config_routes() {
    let env = TestEnv::new().await;
    seed_fixtures(&env).await;

    let (viewer_c, viewer_csrf) = env.login_as("viewer1", "Pass1234!").await;
    let (oper_c, oper_csrf) = env.login_as("oper1", "Pass1234!").await;
    let (appr_c, appr_csrf) = env.login_as("appr1", "Pass1234!").await;
    let (admin_c, admin_csrf) = env.login_as("admin1", "Pass1234!").await;

    // Seed a viewer-owned table request for operator-only POST route checks
    env.state
        .table_requests
        .submit(
            "viewer1",
            Role::Viewer,
            dse_server::NewTableRequest {
                source: "ora_mfga".into(),
                oracle_owner: "MFGA".into(),
                oracle_table: "REQ_TBL".into(),
                desired_mode: "cdc".into(),
                desired_freshness: "< 5 min".into(),
                target_doris_db: Some("ods_mfg".into()),
                business_reason: "rbac test".into(),
                contact: "v1@example.com".into(),
            },
        )
        .await
        .unwrap();

    // Operator + Admin allowed; Viewer + Approver forbidden
    let routes: Vec<(&str, Vec<(&str, &str)>)> = vec![
        (
            "/tables",
            vec![
                ("name", "t_new"),
                ("source", "ora_mfga"),
                ("mode", "batch_full"),
                ("src_table", "MFGA.T1"),
                ("uk_cols", "ID"),
                ("group_commit", "off"),
            ],
        ),
        (
            "/tables/lot_hist/edit",
            vec![
                ("expected_version", "1"),
                ("source", "ora_mfga"),
                ("mode", "cdc"),
                ("src_table", "MFGA.LOT_HIST"),
                ("cdc_table", "MFGA.LOT_HIST_CDC"),
                ("uk_cols", "LOT_ID,SEQ_NO"),
                ("group_commit", "off"),
            ],
        ),
        ("/tables/lot_hist/pause", vec![("expected_version", "1")]),
        ("/tables/lot_hist/resume", vec![("expected_version", "1")]),
        (
            "/sources",
            vec![
                ("name", "ora_mfgb"),
                ("kind", "oracle"),
                ("dsn", "127.0.0.1:11521/FREEPDB1"),
                ("username", "DSE_READER"),
                ("secret_ref", "oracle/mfgb"),
                ("timezone", "Asia/Taipei"),
            ],
        ),
        (
            "/sources/ora_mfga/edit",
            vec![
                ("expected_version", "1"),
                ("kind", "oracle"),
                ("dsn", "127.0.0.1:11521/FREEPDB1"),
                ("username", "DSE_READER"),
                ("secret_ref", "oracle/mfga"),
                ("timezone", "Asia/Taipei"),
            ],
        ),
        (
            "/schedules",
            vec![
                ("name", "hourly_dq"),
                ("job_kind", "dq"),
                ("cron", "0 * * * *"),
                ("timezone", "Asia/Taipei"),
                ("misfire_policy", "run_once"),
                ("overlap_policy", "skip"),
            ],
        ),
        (
            "/schedules/nightly_reconcile/edit",
            vec![
                ("expected_version", "1"),
                ("job_kind", "reconcile"),
                ("cron", "30 2 * * *"),
                ("timezone", "Asia/Taipei"),
                ("misfire_policy", "run_once"),
                ("overlap_policy", "skip"),
            ],
        ),
        (
            "/schedules/nightly_reconcile/toggle",
            vec![("expected_version", "1")],
        ),
        ("/schedules/nightly_reconcile/run", vec![]),
        (
            "/approvals/preview",
            vec![
                ("action", "Replay"),
                ("target_table", "lot_hist"),
                ("params", "{}"),
                ("reason", "preview check"),
            ],
        ),
        ("/meta/profile", vec![("overrides", "seq=dse_seq")]),
        (
            "/tables/lot_hist/meta/preview",
            vec![("overrides", "op=dse_op"), ("reason", "preview check")],
        ),
        (
            "/tables/lot_hist/meta/rename",
            vec![("overrides", "op=dse_op"), ("reason", "rename check")],
        ),
        (
            "/notifications",
            vec![
                ("name", "chan_new"),
                ("kind", "webhook"),
                ("min_severity", "info"),
                ("webhook_url", "http://127.0.0.1:19999/new"),
                ("secret_ref", "env:DSE_HOOK"),
            ],
        ),
        (
            "/notifications/ops_hook/edit",
            vec![
                ("expected_version", "1"),
                ("kind", "webhook"),
                ("min_severity", "warning"),
                ("webhook_url", "http://127.0.0.1:19999/hook"),
                ("secret_ref", "env:DSE_WEBHOOK_SECRET"),
            ],
        ),
        (
            "/notifications/ops_hook/toggle",
            vec![("expected_version", "1")],
        ),
        ("/notifications/ops_hook/test", vec![]),
        ("/requests/1/reject", vec![("review_note", "no")]),
        ("/requests/1/preflight", vec![]),
        (
            "/requests/1/convert",
            vec![
                ("name", "mfga_req_tbl"),
                ("source", "ora_mfga"),
                ("mode", "batch_full"),
                ("src_table", "MFGA.REQ_TBL"),
                ("uk_cols", "ID"),
                ("group_commit", "off"),
            ],
        ),
    ];

    for (path, fields) in &routes {
        // Anonymous -> 303 /login
        let anon_body = form_encode(fields);
        assert_eq!(
            env.post_form(path, &anon_body, None).await.status(),
            StatusCode::SEE_OTHER,
            "anon POST {path}"
        );

        // Viewer -> 403
        let mut vf = vec![("_csrf", viewer_csrf.as_str())];
        vf.extend(fields.iter().copied());
        assert_eq!(
            env.post_form(path, &form_encode(&vf), Some(&viewer_c))
                .await
                .status(),
            StatusCode::FORBIDDEN,
            "viewer POST {path}"
        );

        // Approver -> 403
        let mut apf = vec![("_csrf", appr_csrf.as_str())];
        apf.extend(fields.iter().copied());
        assert_eq!(
            env.post_form(path, &form_encode(&apf), Some(&appr_c))
                .await
                .status(),
            StatusCode::FORBIDDEN,
            "approver POST {path}"
        );

        // Notification channel write/test routes are Admin-only (Audit #6 H1): Operator -> 403
        if path.starts_with("/notifications") {
            let mut opf = vec![("_csrf", oper_csrf.as_str())];
            opf.extend(fields.iter().copied());
            assert_eq!(
                env.post_form(path, &form_encode(&opf), Some(&oper_c))
                    .await
                    .status(),
                StatusCode::FORBIDDEN,
                "operator POST {path}"
            );
        }
    }

    // Verify operator and admin are permitted on create routes (non-403)
    let oper_tbl = form_encode(&[
        ("_csrf", &oper_csrf),
        ("name", "t_oper"),
        ("source", "ora_mfga"),
        ("mode", "batch_full"),
        ("src_table", "MFGA.T_OPER"),
        ("uk_cols", "ID"),
        ("group_commit", "off"),
    ]);
    assert_eq!(
        env.post_form("/tables", &oper_tbl, Some(&oper_c))
            .await
            .status(),
        StatusCode::SEE_OTHER
    );

    let admin_tbl = form_encode(&[
        ("_csrf", &admin_csrf),
        ("name", "t_admin"),
        ("source", "ora_mfga"),
        ("mode", "batch_full"),
        ("src_table", "MFGA.T_ADMIN"),
        ("uk_cols", "ID"),
        ("group_commit", "off"),
    ]);
    assert_eq!(
        env.post_form("/tables", &admin_tbl, Some(&admin_c))
            .await
            .status(),
        StatusCode::SEE_OTHER
    );
}

#[tokio::test]
async fn rbac_matrix_approvals_and_users_post_routes() {
    let env = TestEnv::new().await;

    let (viewer_c, viewer_csrf) = env.login_as("viewer1", "Pass1234!").await;
    let (oper_c, oper_csrf) = env.login_as("oper1", "Pass1234!").await;
    let (appr_c, appr_csrf) = env.login_as("appr1", "Pass1234!").await;
    let (admin_c, admin_csrf) = env.login_as("admin1", "Pass1234!").await;

    // Seed a pending approval by oper1
    let pending = env
        .state
        .approvals
        .request(
            "oper1",
            Role::Operator,
            DangerousAction::DataInit,
            "lot_hist",
            json!({}),
            "initial load",
        )
        .await
        .unwrap();

    // /approvals/request: viewer & approver -> 403; oper & admin -> 303
    for (label, cookie, csrf, exp) in [
        ("viewer", &viewer_c, &viewer_csrf, StatusCode::FORBIDDEN),
        ("approver", &appr_c, &appr_csrf, StatusCode::FORBIDDEN),
        ("operator", &oper_c, &oper_csrf, StatusCode::SEE_OTHER),
        ("admin", &admin_c, &admin_csrf, StatusCode::SEE_OTHER),
    ] {
        let body = form_encode(&[
            ("_csrf", csrf),
            ("action", "Replay"),
            ("target_table", "lot_hist"),
            ("params", "{}"),
            ("reason", "test"),
        ]);
        assert_eq!(
            env.post_form("/approvals/request", &body, Some(cookie))
                .await
                .status(),
            exp,
            "{label} POST /approvals/request"
        );
    }

    // /approvals/{id}/approve & /reject: viewer & operator -> 403; approver -> 303
    let approve_url = format!("/approvals/{}/approve", pending.id);
    for (label, cookie, csrf) in [
        ("viewer", &viewer_c, &viewer_csrf),
        ("operator", &oper_c, &oper_csrf),
    ] {
        let body = form_encode(&[("_csrf", csrf), ("note", "nope")]);
        assert_eq!(
            env.post_form(&approve_url, &body, Some(cookie))
                .await
                .status(),
            StatusCode::FORBIDDEN,
            "{label} POST {approve_url}"
        );
        let reject_url = format!("/approvals/{}/reject", pending.id);
        assert_eq!(
            env.post_form(&reject_url, &body, Some(cookie))
                .await
                .status(),
            StatusCode::FORBIDDEN,
            "{label} POST {reject_url}"
        );
    }

    // /approvals/emergency: viewer, operator, approver -> 403; admin -> 303
    for (label, cookie, csrf, exp) in [
        ("viewer", &viewer_c, &viewer_csrf, StatusCode::FORBIDDEN),
        ("operator", &oper_c, &oper_csrf, StatusCode::FORBIDDEN),
        ("approver", &appr_c, &appr_csrf, StatusCode::FORBIDDEN),
        ("admin", &admin_c, &admin_csrf, StatusCode::SEE_OTHER),
    ] {
        let body = form_encode(&[
            ("_csrf", csrf),
            ("action", "Purge"),
            ("target_table", "lot_hist"),
            ("params", "{\"target\":\"log\",\"retention_days\":7}"),
            ("reason", "urgent production recovery"),
            ("incident_id", "INC-1"),
        ]);
        assert_eq!(
            env.post_form("/approvals/emergency", &body, Some(cookie))
                .await
                .status(),
            exp,
            "{label} POST /approvals/emergency"
        );
    }

    // /users, /users/{u}/role, /users/{u}/toggle: ONLY admin allowed
    for (label, cookie, csrf) in [
        ("viewer", &viewer_c, &viewer_csrf),
        ("operator", &oper_c, &oper_csrf),
        ("approver", &appr_c, &appr_csrf),
    ] {
        let create_body = form_encode(&[
            ("_csrf", csrf),
            ("username", "newbie"),
            ("password", "SecretPass99!"),
            ("role", "viewer"),
        ]);
        assert_eq!(
            env.post_form("/users", &create_body, Some(cookie))
                .await
                .status(),
            StatusCode::FORBIDDEN,
            "{label} POST /users"
        );
        let role_body = form_encode(&[
            ("_csrf", csrf),
            ("expected_version", "1"),
            ("role", "admin"),
        ]);
        assert_eq!(
            env.post_form("/users/viewer1/role", &role_body, Some(cookie))
                .await
                .status(),
            StatusCode::FORBIDDEN,
            "{label} POST /users/viewer1/role"
        );
        let toggle_body = form_encode(&[
            ("_csrf", csrf),
            ("expected_version", "1"),
            ("enabled", "false"),
        ]);
        assert_eq!(
            env.post_form("/users/viewer1/toggle", &toggle_body, Some(cookie))
                .await
                .status(),
            StatusCode::FORBIDDEN,
            "{label} POST /users/viewer1/toggle"
        );
    }

    let admin_create = form_encode(&[
        ("_csrf", &admin_csrf),
        ("username", "newbie"),
        ("password", "SecretPass99!"),
        ("role", "viewer"),
    ]);
    assert_eq!(
        env.post_form("/users", &admin_create, Some(&admin_c))
            .await
            .status(),
        StatusCode::SEE_OTHER
    );

    // /tokens and /tokens/{id}/revoke: ONLY admin allowed
    let seeded_tok = env
        .state
        .tokens
        .create(
            "admin1",
            Role::Admin,
            "admin1",
            "rbac-tok",
            Role::Viewer,
            Some(30),
        )
        .await
        .unwrap();
    for (label, cookie, csrf) in [
        ("viewer", &viewer_c, &viewer_csrf),
        ("operator", &oper_c, &oper_csrf),
        ("approver", &appr_c, &appr_csrf),
    ] {
        // Minting a token for another account stays admin-only...
        let create_tok = form_encode(&[
            ("_csrf", csrf),
            ("name", "unauth-tok"),
            ("owner_user", "admin1"),
            ("role", "viewer"),
            ("expires_in_days", "30"),
        ]);
        assert_eq!(
            env.post_form("/tokens", &create_tok, Some(cookie))
                .await
                .status(),
            StatusCode::FORBIDDEN,
            "{label} POST /tokens for another user"
        );
        // ...while minting one's own token is self-service.
        let own_tok = form_encode(&[
            ("_csrf", csrf),
            ("name", "own-tok"),
            ("role", "viewer"),
            ("expires_in_days", "30"),
        ]);
        assert_eq!(
            env.post_form("/tokens", &own_tok, Some(cookie))
                .await
                .status(),
            StatusCode::CREATED,
            "{label} POST /tokens for self"
        );
        let revoke_tok = form_encode(&[("_csrf", csrf)]);
        assert_eq!(
            env.post_form(
                &format!("/tokens/{}/revoke", seeded_tok.token.id),
                &revoke_tok,
                Some(cookie)
            )
            .await
            .status(),
            StatusCode::FORBIDDEN,
            "{label} POST /tokens/id/revoke"
        );
    }
    let admin_tok = form_encode(&[
        ("_csrf", &admin_csrf),
        ("name", "admin-created-tok"),
        ("role", "operator"),
        ("expires_in_days", "60"),
    ]);
    assert_eq!(
        env.post_form("/tokens", &admin_tok, Some(&admin_c))
            .await
            .status(),
        StatusCode::CREATED
    );
    assert_eq!(
        env.post_form(
            &format!("/tokens/{}/revoke", seeded_tok.token.id),
            &form_encode(&[("_csrf", &admin_csrf)]),
            Some(&admin_c)
        )
        .await
        .status(),
        StatusCode::SEE_OTHER
    );
}
