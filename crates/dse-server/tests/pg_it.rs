#![cfg(feature = "it")]
//! PostgreSQL integration tests for `dse-server` (`StoreMode::Pg`, `PgCoord`, `PgStateStore`,
//! `PgAuditStore`, `PgApprovalStore`, `PgRuntimeInspector`, and full HTTP console flows).
//!
//! Uses a unique random schema per test and drops it (`DROP SCHEMA ... CASCADE`) unconditionally
//! afterwards. Requires `DSE_PG_URL`; when `DSE_IT_REQUIRED=1` and `DSE_PG_URL` is unset, panics
//! instead of skipping.

mod common;

use axum::body::Body;
use axum::http::{Request, StatusCode, header};
use chrono::Utc;
use common::{TestEnv, body_text, form_encode};
use dse_core::traits::{Checkpoint, WorkerInfo};
use dse_core::{Error, Split, SplitPayload};
use dse_server::{
    ApiTokenConfig, ApiTokenService, AppState, ApprovalService, ApprovalStatus, ApprovalStore,
    AuditEntry, AuditStore, DangerousAction, LoginRateLimiter, Metrics, PgApiTokenStore,
    PgApprovalStore, PgAuditStore, PgSessionStore, Role, SESSION_COOKIE_NAME, SessionManager,
    SessionPruneConfig, SessionRecord, SessionStore, StoreBundle, StoreConfig, StoreMode,
    build_router, hash_session_token, run_console_migrations,
};
use serde_json::json;
use sqlx::PgPool;
use sqlx::postgres::PgPoolOptions;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, SystemTime, UNIX_EPOCH};
use tower::ServiceExt;

static SCHEMA_SEQ: AtomicU64 = AtomicU64::new(0);

fn require_pg_url() -> Option<String> {
    match std::env::var("DSE_PG_URL") {
        Ok(url) if !url.trim().is_empty() => Some(url),
        _ => {
            if std::env::var("DSE_IT_REQUIRED").as_deref() == Ok("1") {
                panic!("DSE_PG_URL must be set when DSE_IT_REQUIRED=1");
            }
            eprintln!("skipping dse-server PG integration test: DSE_PG_URL is unset");
            None
        }
    }
}

async fn setup_schema() -> Option<(PgPool, PgPool, String)> {
    let url = require_pg_url()?;
    let admin = PgPoolOptions::new()
        .max_connections(2)
        .connect(&url)
        .await
        .expect("connect PostgreSQL admin pool");
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    let seq = SCHEMA_SEQ.fetch_add(1, Ordering::Relaxed);
    let schema = format!("dse_srv_it_{}_{}_{}", std::process::id(), nanos, seq);
    sqlx::query(&format!("CREATE SCHEMA {schema}"))
        .execute(&admin)
        .await
        .expect("create random test schema");

    let search_schema = schema.clone();
    let pool = PgPoolOptions::new()
        .max_connections(10)
        .after_connect(move |conn, _| {
            let sql = format!("SET search_path TO {search_schema}");
            Box::pin(async move {
                sqlx::query(&sql).execute(conn).await?;
                Ok(())
            })
        })
        .connect(&url)
        .await
        .expect("connect schema-scoped PG pool");
    Some((admin, pool, schema))
}

async fn cleanup_schema(admin: PgPool, pool: PgPool, schema: String) {
    pool.close().await;
    sqlx::query(&format!("DROP SCHEMA IF EXISTS {schema} CASCADE"))
        .execute(&admin)
        .await
        .expect("drop random test schema");
    admin.close().await;
}

/// Run an async block against an isolated random PG schema and drop the schema afterwards.
macro_rules! with_pg_schema {
    ($pool:ident, $body:block) => {{
        if let Some((admin, $pool, schema)) = setup_schema().await {
            $body
            cleanup_schema(admin, $pool, schema).await;
        }
    }};
}

#[tokio::test]
async fn pg_migrations_are_idempotent_and_config_rejects_missing_url() {
    // StoreConfig in Pg mode without URL must fail cleanly
    let err = StoreBundle::from_config(&StoreConfig {
        mode: StoreMode::Pg,
        pg_url: None,
        pg_schema: None,
        pg_max_connections: 2,
        ..StoreConfig::default()
    })
    .await
    .err()
    .expect("pg mode without url must fail");
    assert!(matches!(err, Error::InvalidInput(_)));

    with_pg_schema!(pool, {
        let b1 = StoreBundle::from_pg_pool(pool.clone())
            .await
            .expect("first migration pass");
        assert_eq!(b1.mode, StoreMode::Pg);
        // Running migrations a second time on the same schema must succeed cleanly
        let b2 = StoreBundle::from_pg_pool(pool.clone())
            .await
            .expect("second idempotent migration pass");
        assert_eq!(b2.mode, StoreMode::Pg);
        run_console_migrations(&pool)
            .await
            .expect("direct third idempotent migration pass");
    });
}

#[tokio::test]
async fn pg_audit_store_persists_and_enforces_append_only_at_db_level() {
    with_pg_schema!(pool, {
        let store = PgAuditStore::new(pool.clone()).await.unwrap();
        let id1 = store
            .append(AuditEntry {
                id: 0,
                timestamp: Utc::now(),
                actor: "oper1".into(),
                role: Role::Operator,
                action: "source.create".into(),
                target: "ora_mfga".into(),
                before: None,
                after: Some(json!({"secret_ref": "env:DSE_ORACLE_PASS"})),
                result: "ok".into(),
                emergency: false,
                reason: None,
            })
            .await
            .unwrap();
        let id2 = store
            .append(AuditEntry {
                id: 0,
                timestamp: Utc::now(),
                actor: "admin1".into(),
                role: Role::Admin,
                action: "approval.emergency.Replay".into(),
                target: "lot_hist#1".into(),
                before: None,
                after: Some(json!({"emergency": true})),
                result: "ok".into(),
                emergency: true,
                reason: Some("urgent recovery".into()),
            })
            .await
            .unwrap();
        assert!(id2 > id1);
        assert_eq!(store.count().await.unwrap(), 2);

        let items = store.list(10).await.unwrap();
        assert_eq!(items.len(), 2);
        assert_eq!(items[0].id, id2);
        assert!(items[0].emergency);
        assert_eq!(items[0].reason.as_deref(), Some("urgent recovery"));
        assert_eq!(items[1].id, id1);

        // Database trigger MUST block UPDATE and DELETE on dse_audit
        let upd_err = sqlx::query("UPDATE dse_audit SET result = 'tampered' WHERE id = $1")
            .bind(id1 as i64)
            .execute(&pool)
            .await
            .expect_err("UPDATE on dse_audit must be rejected by append-only trigger");
        assert!(
            upd_err.to_string().contains("append-only"),
            "unexpected UPDATE error: {upd_err}"
        );

        let del_err = sqlx::query("DELETE FROM dse_audit WHERE id = $1")
            .bind(id1 as i64)
            .execute(&pool)
            .await
            .expect_err("DELETE on dse_audit must be rejected by append-only trigger");
        assert!(
            del_err.to_string().contains("append-only"),
            "unexpected DELETE error: {del_err}"
        );
        let trunc_err = sqlx::query("TRUNCATE dse_audit")
            .execute(&pool)
            .await
            .expect_err("TRUNCATE on dse_audit must be rejected by append-only trigger");
        assert!(
            trunc_err.to_string().contains("append-only"),
            "unexpected TRUNCATE error: {trunc_err}"
        );
        assert_eq!(store.count().await.unwrap(), 2);
    });
}

#[tokio::test]
async fn pg_approval_store_persists_two_person_rule_atomic_conflict_and_emergency() {
    with_pg_schema!(pool, {
        let audit = Arc::new(PgAuditStore::new(pool.clone()).await.unwrap());
        let approvals = Arc::new(PgApprovalStore::from_pool(pool.clone()));
        let metrics = Arc::new(Metrics::new());
        let svc = ApprovalService::new(
            Arc::clone(&approvals) as _,
            Arc::clone(&audit) as _,
            Arc::clone(&metrics),
        );

        let req = svc
            .request(
                "oper1",
                Role::Operator,
                DangerousAction::Replay,
                "lot_hist",
                json!({"from_batch": 100}),
                "backfill gap",
            )
            .await
            .unwrap();
        assert_eq!(req.status, ApprovalStatus::Pending);
        assert_eq!(svc.pending_count().await.unwrap(), 1);

        // Self-approval rejected even for admin requesting & approving own item
        let self_req = svc
            .request(
                "admin1",
                Role::Admin,
                DangerousAction::DataInit,
                "lot_hist",
                json!({}),
                "reinit",
            )
            .await
            .unwrap();
        assert!(
            svc.approve_and_execute("admin1", Role::Admin, self_req.id, None)
                .await
                .is_err()
        );

        // Different approver approves -> succeeds; second approval hits atomic Conflict
        let approved = svc
            .approve_and_execute("appr1", Role::Approver, req.id, Some("lgtm"))
            .await
            .unwrap();
        assert_eq!(approved.status, ApprovalStatus::ApprovedExecuted);
        assert_eq!(approved.decided_by.as_deref(), Some("appr1"));
        let dup = svc
            .approve_and_execute("admin1", Role::Admin, req.id, Some("duplicate"))
            .await;
        assert!(matches!(dup, Err(Error::Conflict)));

        // Emergency single-person execution persisted and flagged in dse_audit
        let em = svc
            .emergency_execute(
                "admin1",
                Role::Admin,
                DangerousAction::SwitchSource,
                "lot_hist",
                json!({"to": "MFGB"}),
                "primary DB outage",
                "INC-2",
            )
            .await
            .unwrap();
        assert_eq!(em.status, ApprovalStatus::EmergencyExecuted);
        assert!(em.emergency);

        // Fresh PgApprovalStore instance on same schema sees persisted records
        let reloaded = PgApprovalStore::from_pool(pool.clone());
        assert_eq!(reloaded.list().await.unwrap().len(), 3);
        assert_eq!(reloaded.pending_count().await.unwrap(), 1);
        // Keyset pages: newest first, `id < before`, at most `limit`.
        let all_ids: Vec<u64> = reloaded
            .list()
            .await
            .unwrap()
            .iter()
            .map(|r| r.id)
            .collect();
        let page1 = reloaded.list_page(None, 2).await.unwrap();
        assert_eq!(page1.iter().map(|r| r.id).collect::<Vec<_>>(), all_ids[..2]);
        let page2 = reloaded.list_page(Some(page1[1].id), 2).await.unwrap();
        assert_eq!(page2.iter().map(|r| r.id).collect::<Vec<_>>(), all_ids[2..]);
        let audit_rows = audit.list(20).await.unwrap();
        assert!(
            audit_rows
                .iter()
                .any(|e| e.emergency && e.action == "approval.emergency.SwitchSource")
        );
    });
}

#[tokio::test]
async fn pg_console_end_to_end_config_checkpoints_jobs_cluster_and_reload() {
    with_pg_schema!(pool, {
        let bundle = StoreBundle::from_pg_pool(pool.clone()).await.unwrap();
        let env = TestEnv::from_bundle(
            bundle,
            LoginRateLimiter::new(5, Duration::from_secs(600), Duration::from_secs(600)),
        )
        .await;

        let (oper_c, oper_csrf) = env.login_as("oper1", "Pass1234!").await;
        let (appr_c, appr_csrf) = env.login_as("appr1", "Pass1234!").await;

        let v0 = env.state.config_repo.config_version().await.unwrap();

        // 1. Create Source, SyncTable, Schedule via HTTP handlers -> backed by PG ConfigStore
        assert_eq!(
            env.post_form(
                "/sources",
                &form_encode(&[
                    ("_csrf", &oper_csrf),
                    ("name", "ora_mfga"),
                    ("kind", "oracle"),
                    ("source_group", "mfg"),
                    ("dsn", "127.0.0.1:11521/FREEPDB1"),
                    ("username", "DSE_READER"),
                    ("secret_ref", "env:DSE_ORACLE_MFGA_PASS"),
                    ("timezone", "Asia/Taipei"),
                    ("change_probe", "true"),
                ]),
                Some(&oper_c),
            )
            .await
            .status(),
            StatusCode::SEE_OTHER
        );
        assert_eq!(
            env.post_form(
                "/tables",
                &form_encode(&[
                    ("_csrf", &oper_csrf),
                    ("name", "mfg_lot_hist"),
                    ("source", "ora_mfga"),
                    ("mode", "cdc"),
                    ("src_table", "MFGA.LOT_HIST"),
                    ("cdc_table", "MFGA.LOT_HIST_CDC"),
                    ("uk_cols", "LOT_ID,SEQ_NO"),
                    ("group_commit", "off"),
                ]),
                Some(&oper_c),
            )
            .await
            .status(),
            StatusCode::SEE_OTHER
        );
        assert_eq!(
            env.post_form(
                "/schedules",
                &form_encode(&[
                    ("_csrf", &oper_csrf),
                    ("name", "dq_hourly"),
                    ("sync_table", "mfg_lot_hist"),
                    ("job_kind", "dq"),
                    ("cron", "0 * * * *"),
                    ("timezone", "Asia/Taipei"),
                    ("misfire_policy", "run_once"),
                    ("overlap_policy", "skip"),
                ]),
                Some(&oper_c),
            )
            .await
            .status(),
            StatusCode::SEE_OTHER
        );
        let v_after = env.state.config_repo.config_version().await.unwrap();
        assert!(
            v_after >= v0 + 3,
            "PG config_version must increment on every write"
        );

        // 2. Write real PG StateStore checkpoint and verify Overview renders it
        let old_ms = (Utc::now().timestamp_millis() - 5_000_000) as u64;
        env.state
            .state_store
            .save_batch(&[Checkpoint {
                table: "mfg_lot_hist".into(),
                token: 9,
                state: json!({
                    "source_name": "ora_mfga",
                    "epoch": 2,
                    "hw": 123456,
                    "holes": [{ "start": 700, "end": 701, "first_seen_ms": old_ms }],
                    "last_batch_id": 808,
                    "applied_batch_id": 808,
                    "lag_seconds": 9
                }),
            }])
            .await
            .unwrap();

        let ov_html = body_text(env.get("/", Some(&oper_c)).await).await;
        assert!(ov_html.contains("pg"));
        assert!(ov_html.contains("mfg_lot_hist"));
        assert!(ov_html.contains("123456"));
        assert!(ov_html.contains("808"));
        assert!(ov_html.contains("9s"));
        assert!(ov_html.contains(">2<")); // 2 holes (700..=701), both suspect

        // 3. Schedule run_now + PG WorkQueue + PG LeaderElection + PG LeaseStore -> /jobs & /cluster
        assert_eq!(
            env.post_form(
                "/schedules/dq_hourly/run",
                &form_encode(&[("_csrf", &oper_csrf)]),
                Some(&oper_c),
            )
            .await
            .status(),
            StatusCode::SEE_OTHER
        );
        env.state
            .work_queue
            .enqueue(Split {
                id: 9001,
                job_id: 44,
                table: "mfg_lot_hist".into(),
                partition: None,
                payload: SplitPayload::Serial {
                    lower: Some(1),
                    upper: Some(1000),
                },
                estimated_rows: Some(1000),
            })
            .await
            .unwrap();
        let leased = env
            .state
            .work_queue
            .lease("pg-worker-1", 1, Duration::from_secs(120))
            .await
            .unwrap();
        assert_eq!(leased.len(), 1);
        let leader = env
            .state
            .leader_election
            .campaign("pg-leader-1", Duration::from_secs(120))
            .await
            .unwrap()
            .expect("PG leader election");
        let enum_l = env
            .state
            .lease_store
            .acquire("enum:mfg_lot_hist", "pg-worker-2", Duration::from_secs(120))
            .await
            .unwrap()
            .expect("PG enumerator lease");
        env.state
            .worker_registry
            .register(
                &WorkerInfo {
                    id: "pg-leader-1".into(),
                    host: "k8s-pod-0.dse".into(),
                    version: "0.1.0".into(),
                    capabilities: vec!["cdc".into(), "rebalancer".into()],
                },
                Duration::from_secs(120),
            )
            .await
            .unwrap();
        env.state
            .worker_registry
            .register(
                &WorkerInfo {
                    id: "pg-worker-2".into(),
                    host: "k8s-pod-2.dse".into(),
                    version: "0.1.0".into(),
                    capabilities: vec!["snapshot".into(), "dq".into()],
                },
                Duration::from_secs(120),
            )
            .await
            .unwrap();

        let jobs_html = body_text(env.get("/jobs", Some(&oper_c)).await).await;
        assert!(jobs_html.contains("9001"));
        assert!(jobs_html.contains("pg-worker-1"));
        assert!(jobs_html.contains("lease:enum:mfg_lot_hist"));
        assert!(jobs_html.contains("pg-worker-2"));
        assert!(jobs_html.contains(&enum_l.token.to_string()));

        let cluster_html = body_text(env.get("/cluster", Some(&oper_c)).await).await;
        assert!(cluster_html.contains("pg-leader-1"));
        assert!(cluster_html.contains(&leader.token.to_string()));
        assert!(cluster_html.contains("k8s-pod-0.dse"));
        assert!(cluster_html.contains("pg-worker-2"));
        assert!(cluster_html.contains("k8s-pod-2.dse"));
        assert!(cluster_html.contains("snapshot, dq"));

        // 4. Replay preview + two-person approval persisted in PG
        let pv_resp = env
            .post_form(
                "/approvals/preview",
                &form_encode(&[
                    ("_csrf", &oper_csrf),
                    ("action", "Replay"),
                    ("target_table", "mfg_lot_hist"),
                    ("params", r#"{"from_batch":800}"#),
                    ("reason", "pg replay verify"),
                ]),
                Some(&oper_c),
            )
            .await;
        assert_eq!(pv_resp.status(), StatusCode::OK);
        let pv_html = body_text(pv_resp).await;
        assert!(pv_html.contains("123456"));
        assert!(pv_html.contains("ora_mfga"));

        assert_eq!(
            env.post_form(
                "/approvals/request",
                &form_encode(&[
                    ("_csrf", &oper_csrf),
                    ("action", "Replay"),
                    ("target_table", "mfg_lot_hist"),
                    ("params", r#"{"from_batch":800}"#),
                    ("reason", "pg replay verify"),
                ]),
                Some(&oper_c),
            )
            .await
            .status(),
            StatusCode::SEE_OTHER
        );
        let req_id = env.state.approvals.list().await.unwrap()[0].id;
        assert_eq!(
            env.post_form(
                &format!("/approvals/{req_id}/approve"),
                &form_encode(&[("_csrf", &appr_csrf), ("note", "approved in pg")]),
                Some(&appr_c),
            )
            .await
            .status(),
            StatusCode::SEE_OTHER
        );

        // 5. Simulate server restart: fresh StoreBundle on same PG schema sees everything persisted
        let bundle2 = StoreBundle::from_pg_pool(pool.clone()).await.unwrap();
        // The approval wrote its `approval:{id}` record (re-checked by the worker) on top of
        // the config written before it.
        assert_eq!(
            bundle2.config_store.config_version().await.unwrap(),
            v_after + 1
        );
        assert!(bundle2.audit_store.count().await.unwrap() >= 6);
        let saved_apprs = bundle2.approval_store.list().await.unwrap();
        assert_eq!(saved_apprs.len(), 1);
        assert_eq!(saved_apprs[0].status, ApprovalStatus::ApprovedExecuted);
    });
}

#[tokio::test]
async fn pg_session_store_hashes_tokens_persists_expires_and_revokes_on_logout_and_disable() {
    with_pg_schema!(pool, {
        let signing_key = b"pg-session-test-signing-key-32b!".to_vec();
        let bundle = StoreBundle::from_pg_pool(pool.clone()).await.unwrap();
        let state = AppState::from_bundle_with_options(
            bundle,
            signing_key.clone(),
            Duration::from_secs(3600),
            LoginRateLimiter::new(5, Duration::from_secs(600), Duration::from_secs(600)),
        );
        state
            .users
            .create_user("admin1", "Pass1234!", Role::Admin)
            .await
            .unwrap();
        state
            .users
            .create_user("viewer1", "Pass1234!", Role::Viewer)
            .await
            .unwrap();
        let env = TestEnv {
            app: build_router(state.clone()),
            state,
        };

        // 1. Login creates a hashed session in dse_session (raw token is NEVER stored!)
        let (viewer_cookie, viewer_csrf) = env.login_as("viewer1", "Pass1234!").await;
        let signed_val = viewer_cookie
            .strip_prefix(&format!("{SESSION_COOKIE_NAME}="))
            .unwrap();
        let raw_token = signed_val.rsplit_once('.').unwrap().0;
        let expected_hash = hash_session_token(raw_token);

        let stored_hashes: Vec<String> =
            sqlx::query_scalar("SELECT token_hash FROM dse_session WHERE username = 'viewer1'")
                .fetch_all(&pool)
                .await
                .unwrap();
        assert_eq!(stored_hashes, vec![expected_hash.clone()]);
        assert_ne!(
            stored_hashes[0], raw_token,
            "raw session token must never be stored in PG"
        );

        // 2. Session remains valid on a fresh AppState / second pod sharing the same PG & signing key
        let bundle_pod2 = StoreBundle::from_pg_pool(pool.clone()).await.unwrap();
        let state_pod2 = AppState::from_bundle_with_options(
            bundle_pod2,
            signing_key,
            Duration::from_secs(3600),
            LoginRateLimiter::new(5, Duration::from_secs(600), Duration::from_secs(600)),
        );
        let env_pod2 = TestEnv {
            app: build_router(state_pod2.clone()),
            state: state_pod2,
        };
        assert_eq!(
            env_pod2.get("/", Some(&viewer_cookie)).await.status(),
            StatusCode::OK
        );

        // 3. Logout revokes the session row in PG immediately across all pods
        assert_eq!(
            env.post_form(
                "/logout",
                &form_encode(&[("_csrf", &viewer_csrf)]),
                Some(&viewer_cookie),
            )
            .await
            .status(),
            StatusCode::SEE_OTHER
        );
        assert_eq!(
            env_pod2.get("/", Some(&viewer_cookie)).await.status(),
            StatusCode::SEE_OTHER
        );
        let count_after_logout: i64 =
            sqlx::query_scalar("SELECT COUNT(*) FROM dse_session WHERE token_hash = $1")
                .bind(&expected_hash)
                .fetch_one(&pool)
                .await
                .unwrap();
        assert_eq!(count_after_logout, 0);

        // 4. Disabling a user revokes all of that user's PG sessions
        let (viewer_c2, _) = env.login_as("viewer1", "Pass1234!").await;
        assert_eq!(
            env_pod2.get("/", Some(&viewer_c2)).await.status(),
            StatusCode::OK
        );
        let (admin_c, admin_csrf) = env.login_as("admin1", "Pass1234!").await;
        let (_, ver) = env.state.users.get("viewer1").await.unwrap().unwrap();
        assert_eq!(
            env.post_form(
                "/users/viewer1/toggle",
                &form_encode(&[
                    ("_csrf", &admin_csrf),
                    ("expected_version", &ver.to_string()),
                    ("enabled", "false"),
                ]),
                Some(&admin_c),
            )
            .await
            .status(),
            StatusCode::SEE_OTHER
        );
        let viewer_rows: i64 =
            sqlx::query_scalar("SELECT COUNT(*) FROM dse_session WHERE username = 'viewer1'")
                .fetch_one(&pool)
                .await
                .unwrap();
        assert_eq!(viewer_rows, 0);
        assert_eq!(
            env_pod2.get("/", Some(&viewer_c2)).await.status(),
            StatusCode::SEE_OTHER
        );

        // 5. Expired sessions are rejected by PgSessionStore::get (server now())
        let pg_sessions = PgSessionStore::from_pool(pool.clone());
        let exp_hash = hash_session_token("already-expired-token");
        pg_sessions
            .put(SessionRecord {
                token_hash: exp_hash.clone(),
                username: "admin1".into(),
                csrf_token: "csrf".into(),
                expires_at: Utc::now() - chrono::Duration::seconds(60),
            })
            .await
            .unwrap();
        assert!(pg_sessions.get(&exp_hash).await.unwrap().is_none());
    });
}

#[tokio::test]
async fn pg_session_pruning_bounded_batches_multi_pod_concurrent_and_background_task() {
    with_pg_schema!(pool, {
        run_console_migrations(&pool).await.unwrap();
        let store = Arc::new(PgSessionStore::from_pool(pool.clone()));
        let mgr = SessionManager::with_store(
            b"pg-pruner-signing-key-32-bytes!!".to_vec(),
            Duration::from_secs(3600),
            Arc::clone(&store) as Arc<dyn SessionStore>,
        );

        // 1. Seed 7 expired + 2 active sessions; verify bounded batch deletion (3, 3, 1, 0)
        for i in 0..7 {
            store
                .put(SessionRecord {
                    token_hash: hash_session_token(&format!("pg-exp-{i}")),
                    username: "oper1".into(),
                    csrf_token: "csrf".into(),
                    expires_at: Utc::now() - chrono::Duration::seconds(60 + i),
                })
                .await
                .unwrap();
        }
        let (_, active_1) = mgr.create_token("oper1").await;
        let (_, active_2) = mgr.create_token("admin1").await;

        assert_eq!(mgr.prune_expired_once(3).await.unwrap(), 3);
        assert_eq!(mgr.prune_expired_once(3).await.unwrap(), 3);
        assert_eq!(mgr.prune_expired_once(3).await.unwrap(), 1);
        assert_eq!(mgr.prune_expired_once(3).await.unwrap(), 0);

        // Active sessions remain intact
        assert!(mgr.lookup(&active_1).await.is_some());
        assert!(mgr.lookup(&active_2).await.is_some());

        // 2. Multi-pod concurrency safety: 4 pods concurrently pruning 20 expired rows
        //    in bounded batches (LIMIT 3) using FOR UPDATE SKIP LOCKED
        for i in 0..20 {
            store
                .put(SessionRecord {
                    token_hash: hash_session_token(&format!("pg-race-exp-{i}")),
                    username: "oper1".into(),
                    csrf_token: "csrf".into(),
                    expires_at: Utc::now() - chrono::Duration::seconds(120 + i),
                })
                .await
                .unwrap();
        }
        let mut set = tokio::task::JoinSet::new();
        for _ in 0..4 {
            let pod_store = PgSessionStore::from_pool(pool.clone());
            set.spawn(async move {
                let mut total = 0u64;
                loop {
                    let n = pod_store.prune_expired(3).await.unwrap();
                    if n == 0 {
                        break;
                    }
                    total += n;
                }
                total
            });
        }
        let mut total_pruned = 0u64;
        while let Some(res) = set.join_next().await {
            total_pruned += res.unwrap();
        }
        assert_eq!(total_pruned, 20);
        let remaining_rows: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM dse_session")
            .fetch_one(&pool)
            .await
            .unwrap();
        assert_eq!(
            remaining_rows, 2,
            "only the 2 active sessions should remain"
        );

        // 3. Background pruner task deletes newly expired sessions automatically in PG
        for i in 0..4 {
            store
                .put(SessionRecord {
                    token_hash: hash_session_token(&format!("pg-bg-exp-{i}")),
                    username: "oper1".into(),
                    csrf_token: "csrf".into(),
                    expires_at: Utc::now() - chrono::Duration::seconds(10),
                })
                .await
                .unwrap();
        }
        let pruner = mgr.spawn_pruner(SessionPruneConfig {
            interval: Duration::from_millis(30),
            batch_limit: 2,
        });
        // Observe completion instead of assuming two PG round trips fit in
        // 180 ms under a loaded VM. Keep the exact row and active-session checks.
        let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
        loop {
            let remaining: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM dse_session")
                .fetch_one(&pool)
                .await
                .unwrap();
            if remaining == 2 {
                break;
            }
            assert!(
                tokio::time::Instant::now() < deadline,
                "background pruner did not finish: {remaining} sessions remain"
            );
            tokio::time::sleep(Duration::from_millis(30)).await;
        }
        pruner.shutdown().await;

        let remaining_after_bg: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM dse_session")
            .fetch_one(&pool)
            .await
            .unwrap();
        assert_eq!(remaining_after_bg, 2);
        assert!(mgr.lookup(&active_1).await.is_some());
        assert!(mgr.lookup(&active_2).await.is_some());
    });
}

#[tokio::test]
async fn pg_api_token_store_hashes_tracks_last_used_audits_different_role_revokes_and_blocks_disabled_user()
 {
    with_pg_schema!(pool, {
        let bundle = StoreBundle::from_pg_pool(pool.clone()).await.unwrap();
        let state = AppState::from_bundle_full(
            bundle,
            b"pg-api-token-test-signing-key-32".to_vec(),
            Duration::from_secs(3600),
            LoginRateLimiter::new(5, Duration::from_secs(600), Duration::from_secs(600)),
            ApiTokenConfig {
                default_ttl_days: 90,
                max_ttl_days: 180,
            },
        );
        state
            .users
            .create_user("admin1", "Pass1234!", Role::Admin)
            .await
            .unwrap();
        state
            .users
            .create_user("oper1", "Pass1234!", Role::Operator)
            .await
            .unwrap();
        let app = build_router(state.clone());

        // 1. Create a scoped viewer token owned by admin1 (different role from account role!)
        let created = state
            .tokens
            .create(
                "admin1",
                Role::Admin,
                "admin1",
                "ci-read-pg",
                Role::Viewer,
                Some(90),
            )
            .await
            .unwrap();
        assert_eq!(created.token.role, Role::Viewer);
        assert!(created.token.last_used_at.is_none());

        // Verify PG stores ONLY SHA-256 hash, never plaintext
        let stored_hash: String =
            sqlx::query_scalar("SELECT token_hash FROM dse_api_token WHERE id = $1")
                .bind(created.token.id as i64)
                .fetch_one(&pool)
                .await
                .unwrap();
        assert_eq!(stored_hash, hash_session_token(&created.plaintext));
        assert_ne!(stored_hash, created.plaintext);

        // Max TTL exceeded rejected
        assert!(
            state
                .tokens
                .create(
                    "admin1",
                    Role::Admin,
                    "oper1",
                    "too-long",
                    Role::Viewer,
                    Some(181)
                )
                .await
                .is_err()
        );

        // 2. Web session token must NOT work as Bearer API token
        let (_, web_token) = state.sessions.create_token("admin1").await;
        let web_req = Request::builder()
            .method("GET")
            .uri("/api/v1/sources")
            .header(header::AUTHORIZATION, format!("Bearer {web_token}"))
            .body(Body::empty())
            .unwrap();
        let web_resp = app.clone().oneshot(web_req).await.unwrap();
        assert_eq!(web_resp.status(), StatusCode::UNAUTHORIZED);

        // 3. Using the Viewer API token succeeds on GET /api/v1/sources, updates last_used_at,
        //    writes `token.use_different_role` audit, and is still forbidden on admin endpoints!
        let ok_req = Request::builder()
            .method("GET")
            .uri("/api/v1/sources")
            .header(
                header::AUTHORIZATION,
                format!("Bearer {}", created.plaintext),
            )
            .body(Body::empty())
            .unwrap();
        assert_eq!(
            app.clone().oneshot(ok_req).await.unwrap().status(),
            StatusCode::OK
        );

        let forbidden_req = Request::builder()
            .method("GET")
            .uri("/api/v1/tokens")
            .header(
                header::AUTHORIZATION,
                format!("Bearer {}", created.plaintext),
            )
            .body(Body::empty())
            .unwrap();
        assert_eq!(
            app.clone().oneshot(forbidden_req).await.unwrap().status(),
            StatusCode::FORBIDDEN
        );

        // Fresh PgApiTokenStore sees updated last_used_at
        let pg_tok_store = Arc::new(PgApiTokenStore::from_pool(pool.clone()));
        let pg_audit = Arc::new(PgAuditStore::new(pool.clone()).await.unwrap());
        let reloaded_svc = ApiTokenService::new(
            pg_tok_store,
            Arc::clone(&pg_audit) as _,
            ApiTokenConfig::default(),
        );
        let listed = reloaded_svc.list().await.unwrap();
        assert_eq!(listed.len(), 1);
        assert!(listed[0].last_used_at.is_some());

        // 4. Token for oper1 stops working immediately when oper1 is disabled
        let oper_tok = state
            .tokens
            .create(
                "admin1",
                Role::Admin,
                "oper1",
                "oper-ci",
                Role::Operator,
                Some(30),
            )
            .await
            .unwrap();
        let oper_req1 = Request::builder()
            .method("GET")
            .uri("/api/v1/sources")
            .header(
                header::AUTHORIZATION,
                format!("Bearer {}", oper_tok.plaintext),
            )
            .body(Body::empty())
            .unwrap();
        assert_eq!(
            app.clone().oneshot(oper_req1).await.unwrap().status(),
            StatusCode::OK
        );

        let (_, ver) = state.users.get("oper1").await.unwrap().unwrap();
        state.users.set_enabled("oper1", ver, false).await.unwrap();
        let oper_req2 = Request::builder()
            .method("GET")
            .uri("/api/v1/sources")
            .header(
                header::AUTHORIZATION,
                format!("Bearer {}", oper_tok.plaintext),
            )
            .body(Body::empty())
            .unwrap();
        assert_eq!(
            app.clone().oneshot(oper_req2).await.unwrap().status(),
            StatusCode::UNAUTHORIZED
        );

        // 5. Revoke stops token immediately and records audit
        reloaded_svc
            .revoke("admin1", Role::Admin, created.token.id)
            .await
            .unwrap();
        let after_revoke = Request::builder()
            .method("GET")
            .uri("/api/v1/sources")
            .header(
                header::AUTHORIZATION,
                format!("Bearer {}", created.plaintext),
            )
            .body(Body::empty())
            .unwrap();
        assert_eq!(
            app.clone().oneshot(after_revoke).await.unwrap().status(),
            StatusCode::UNAUTHORIZED
        );

        let audits = pg_audit.list(50).await.unwrap();
        assert!(audits.iter().any(|a| a.action == "token.create"));
        assert!(
            audits
                .iter()
                .any(|a| a.action == "token.use_different_role")
        );
        assert!(audits.iter().any(|a| a.action == "token.revoke"));
        // Plaintext token never leaked into audit log
        let audit_dump = serde_json::to_string(&audits).unwrap();
        assert!(!audit_dump.contains(&created.plaintext));
        assert!(!audit_dump.contains(&oper_tok.plaintext));
    });
}

#[tokio::test]
async fn pg_meta_column_profile_binding_history_and_rename_approval_persisted() {
    with_pg_schema!(pool, {
        let bundle = StoreBundle::from_pg_pool(pool.clone()).await.unwrap();
        let env = TestEnv::from_bundle(
            bundle,
            LoginRateLimiter::new(5, Duration::from_secs(600), Duration::from_secs(600)),
        )
        .await;

        let (oper_c, oper_csrf) = env.login_as("oper1", "Pass1234!").await;
        let (appr_c, appr_csrf) = env.login_as("appr1", "Pass1234!").await;

        // 1. Set global profile in PG ConfigStore
        assert_eq!(
            env.post_form(
                "/meta/profile",
                &form_encode(&[
                    ("_csrf", &oper_csrf),
                    ("expected_version", "0"),
                    ("overrides", "seq=dse_seq\nop=dse_op"),
                ]),
                Some(&oper_c),
            )
            .await
            .status(),
            StatusCode::SEE_OTHER
        );

        // 2. Create table -> freezes effective names + appends v1 revision in dse_meta_column_revision
        assert_eq!(
            env.post_form(
                "/tables",
                &form_encode(&[
                    ("_csrf", &oper_csrf),
                    ("name", "lot_hist"),
                    ("source", "ora_mfga"),
                    ("mode", "cdc"),
                    ("src_table", "MFGA.LOT_HIST"),
                    ("cdc_table", "MFGA.LOT_HIST_CDC"),
                    ("uk_cols", "LOT_ID,SEQ_NO"),
                    ("source_columns", "QTY"),
                    ("meta_overrides", "is_deleted=dse_del"),
                    ("group_commit", "off"),
                ]),
                Some(&oper_c),
            )
            .await
            .status(),
            StatusCode::SEE_OTHER
        );

        // 3. Submit RenameMetaColumns approval and approve with a second user
        assert_eq!(
            env.post_form(
                "/tables/lot_hist/meta/rename",
                &form_encode(&[
                    ("_csrf", &oper_csrf),
                    ("overrides", "serial_id=dse_sid"),
                    ("reason", "pg rename approval"),
                ]),
                Some(&oper_c),
            )
            .await
            .status(),
            StatusCode::SEE_OTHER
        );
        let req = &env.state.approvals.list().await.unwrap()[0];
        assert_eq!(req.action, DangerousAction::RenameMetaColumns);
        assert_eq!(
            env.post_form(
                &format!("/approvals/{}/approve", req.id),
                &form_encode(&[("_csrf", &appr_csrf), ("note", "pg approved")]),
                Some(&appr_c),
            )
            .await
            .status(),
            StatusCode::SEE_OTHER
        );

        // 4. Reload a brand new StoreBundle from the same PG schema and verify persistence
        let reloaded = StoreBundle::from_pg_pool(pool.clone()).await.unwrap();
        let reloaded_state =
            AppState::from_bundle(reloaded, b"reload-key-32-bytes-00000000000!".to_vec());
        let tbl = reloaded_state
            .config_repo
            .get_table("lot_hist")
            .await
            .unwrap()
            .unwrap();
        assert_eq!(tbl.item.meta_columns_version, 1);
        assert_eq!(
            tbl.item
                .meta_columns
                .name(dse_core::meta_columns::MetaColumn::Seq),
            "dse_seq"
        );
        assert_eq!(
            tbl.item
                .meta_columns
                .name(dse_core::meta_columns::MetaColumn::IsDeleted),
            "dse_del"
        );
        let revs = reloaded_state
            .meta_revisions
            .list("lot_hist")
            .await
            .unwrap();
        assert_eq!(revs.len(), 1);
        assert_eq!(revs[0].version, 1);
        assert_eq!(revs[0].changed_by, "oper1");
    });
}

#[tokio::test]
async fn pg_notification_channels_and_test_alert_audit_persisted() {
    use axum::routing::post;
    use tokio::net::TcpListener;

    with_pg_schema!(pool, {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let hook_url = format!("http://{addr}/hook");
        let hook_app = axum::Router::new().route("/hook", post(|| async { StatusCode::OK }));
        tokio::spawn(async move {
            let _ = axum::serve(listener, hook_app).await;
        });

        let bundle = StoreBundle::from_pg_pool(pool.clone()).await.unwrap();
        let env = TestEnv::from_bundle(
            bundle,
            LoginRateLimiter::new(5, Duration::from_secs(600), Duration::from_secs(600)),
        )
        .await;
        let (admin_c, admin_csrf) = env.login_as("admin1", "Pass1234!").await;

        assert_eq!(
            env.post_form(
                "/notifications",
                &form_encode(&[
                    ("_csrf", &admin_csrf),
                    ("name", "pg_hook"),
                    ("kind", "webhook"),
                    ("min_severity", "warning"),
                    ("webhook_url", &hook_url),
                ]),
                Some(&admin_c),
            )
            .await
            .status(),
            StatusCode::SEE_OTHER
        );

        assert_eq!(
            env.post_form(
                "/notifications/pg_hook/test",
                &form_encode(&[("_csrf", &admin_csrf)]),
                Some(&admin_c),
            )
            .await
            .status(),
            StatusCode::OK
        );

        // Reload fresh StoreBundle from PG and verify channel + audit persisted
        let reloaded = StoreBundle::from_pg_pool(pool.clone()).await.unwrap();
        let reloaded_state =
            AppState::from_bundle(reloaded, b"reload-key-32-bytes-00000000000!".to_vec());
        let ch = reloaded_state
            .config_repo
            .get_notification_channel("pg_hook")
            .await
            .unwrap()
            .unwrap();
        assert_eq!(ch.item.kind, "webhook");
        assert_eq!(ch.item.min_severity, "warning");
        let audits = reloaded_state.audit.list(50).await.unwrap();
        assert!(
            audits.iter().any(|e| e.action == "notification.test"
                && e.target == "pg_hook"
                && e.result == "ok")
        );
    });
}

#[tokio::test]
async fn pg_console_stores_pass_the_conformance_suites() {
    with_pg_schema!(pool, {
        run_console_migrations(&pool).await.unwrap();
        dse_core::conformance::audit_store(|| PgAuditStore::from_pool(pool.clone())).await;
        dse_core::conformance::session_store(|| PgSessionStore::from_pool(pool.clone())).await;
        dse_core::conformance::api_token_store(|| PgApiTokenStore::from_pool(pool.clone())).await;
        dse_core::conformance::approval_store(|| PgApprovalStore::from_pool(pool.clone())).await;
    });
}
