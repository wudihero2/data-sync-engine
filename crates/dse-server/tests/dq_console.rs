//! DQ results (`/api/v1/dq`, `/dq`) and published source health (`/sources`, overview).
//! Results are written through the same sink the workers use, into the meta config store.
mod common;

use axum::body::Body;
use axum::http::{Request, StatusCode, header};
use chrono::{Duration as ChronoDuration, Utc};
use common::{TestEnv, body_text};
use dse_core::{SourceHealth, TableAnalyzed};
use dse_dq::{
    CheckKind, ConfigStoreDqResultSink, DQ_RESULTS_PER_TABLE, DqReport, DqResultSink, DqStatus,
};
use dse_server::{Role, SourceConfig, SyncTableConfig};
use serde_json::{Value, json};
use std::collections::BTreeMap;
use tower::ServiceExt;

fn table(name: &str) -> SyncTableConfig {
    SyncTableConfig {
        name: name.into(),
        source: "ora_mfga".into(),
        mode: "cdc".into(),
        src_table: format!("MFGA.{}", name.to_uppercase()),
        cdc_table: Some(format!("MFGA.{}_CDC", name.to_uppercase())),
        uk_cols: vec!["ID".into()],
        seq_column: None,
        group_commit: "off".into(),
        two_phase_commit: false,
        paused: false,
        source_columns: vec![],
        meta_columns: dse_core::meta_columns::MetaColumnNames::defaults(),
        meta_columns_version: 1,
        max_wait_ms: None,
        tuning: Default::default(),
        cdc_capture: Default::default(),
        accept_dst_fallback_risk: false,
        accept_tied_order_risk: false,
        accept_late_commit_risk: false,
        number_overrides: Default::default(),
        layout: Default::default(),
        key_reconcile: Default::default(),
    }
}

fn source() -> SourceConfig {
    SourceConfig {
        name: "ora_mfga".into(),
        kind: "oracle".into(),
        source_group: None,
        dsn: "127.0.0.1:1521/X".into(),
        username: "u".into(),
        secret_ref: "s".into(),
        timezone: "Asia/Taipei".into(),
        change_probe: false,
        enabled: true,
        default_owner: None,
        hole_suspect_after_secs: None,
    }
}

fn report(table: &str, kind: CheckKind, status: DqStatus, n: i64) -> DqReport {
    DqReport {
        id: None,
        sync_table_id: None,
        table: table.into(),
        check_kind: kind,
        ran_at: Utc::now(),
        status,
        at_position: Some(format!("oracle_max={n},applied_hw={n}")),
        summary: json!({"table": table, "mismatching_uk_ranges": [[n, n + 9]]}),
        detail_ref: None,
    }
}

async fn token(env: &TestEnv, role: Role) -> String {
    env.state
        .tokens
        .create("admin1", Role::Admin, "viewer1", "dq-test", role, Some(1))
        .await
        .unwrap()
        .plaintext
}

async fn api_get(env: &TestEnv, uri: &str, tok: &str) -> (StatusCode, Value) {
    let req = Request::builder()
        .uri(uri)
        .header(header::AUTHORIZATION, format!("Bearer {tok}"))
        .body(Body::empty())
        .unwrap();
    let resp = env.app.clone().oneshot(req).await.unwrap();
    let status = resp.status();
    let text = body_text(resp).await;
    (status, serde_json::from_str(&text).unwrap_or(Value::Null))
}

fn sink(env: &TestEnv) -> ConfigStoreDqResultSink {
    ConfigStoreDqResultSink::new(env.state.config_repo.raw_store_arc())
}

#[tokio::test]
async fn dq_api_pages_latest_results_and_bounds_history() {
    let env = TestEnv::new().await;
    let tok = token(&env, Role::Viewer).await;
    for i in 0..3 {
        env.state
            .config_repo
            .put_table(table(&format!("t{i}")), None)
            .await
            .unwrap();
    }
    let s = sink(&env);
    for n in 0..(DQ_RESULTS_PER_TABLE as i64 + 4) {
        s.record(&report(
            "t0",
            CheckKind::SourceVsRawCount,
            DqStatus::Pass,
            n,
        ))
        .await
        .unwrap();
    }
    s.record(&report("t0", CheckKind::CdcVsLog, DqStatus::Lag, 1))
        .await
        .unwrap();
    s.record(&report(
        "t1",
        CheckKind::SourceVsRawFingerprint,
        DqStatus::Diff,
        5,
    ))
    .await
    .unwrap();

    // Page 1 of size 2 = tables t0 and t1: latest per (table, kind) only.
    let (st, j) = api_get(&env, "/api/v1/dq?page=1&per_page=2", &tok).await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(j["total_tables"], 3);
    let items = j["items"].as_array().unwrap();
    assert_eq!(items.len(), 3, "t0 has two kinds, t1 one: {j}");
    let diff = items.iter().find(|i| i["table"] == "t1").unwrap();
    assert_eq!(diff["status"], "diff");
    assert_eq!(diff["at_position"], "oracle_max=5,applied_hw=5");
    assert_eq!(diff["summary"]["mismatching_uk_ranges"], json!([[5, 14]]));
    // Page 2 = t2, which has no result yet.
    let (_, j2) = api_get(&env, "/api/v1/dq?page=2&per_page=2", &tok).await;
    assert!(j2["items"].as_array().unwrap().is_empty());

    // Per table: newest first, bounded by the retained ring.
    let (st, h) = api_get(&env, "/api/v1/dq/t0", &tok).await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(h.as_array().unwrap().len(), DQ_RESULTS_PER_TABLE);
    assert_eq!(h[0]["check_kind"], "cdc_vs_log");
    let (_, h) = api_get(&env, "/api/v1/dq/t0?limit=2", &tok).await;
    assert_eq!(h.as_array().unwrap().len(), 2);
    let (_, h) = api_get(&env, "/api/v1/dq/t0?limit=100000", &tok).await;
    assert_eq!(h.as_array().unwrap().len(), DQ_RESULTS_PER_TABLE);
    assert_eq!(
        api_get(&env, "/api/v1/dq/nope", &tok).await.0,
        StatusCode::NOT_FOUND
    );

    // Bounds and auth.
    for bad in ["page=0", "per_page=0", "per_page=101"] {
        let (st, _) = api_get(&env, &format!("/api/v1/dq?{bad}"), &tok).await;
        assert_eq!(st, StatusCode::BAD_REQUEST, "{bad}");
    }
    let req = Request::builder()
        .uri("/api/v1/dq")
        .body(Body::empty())
        .unwrap();
    let resp = env.app.clone().oneshot(req).await.unwrap();
    assert_eq!(resp.status(), StatusCode::UNAUTHORIZED);
}

#[tokio::test]
async fn dq_console_page_shows_latest_result_with_mismatch_details() {
    let env = TestEnv::new().await;
    let (cookie, _) = env.login_as("viewer1", "Pass1234!").await;
    let html = body_text(env.get("/dq", Some(&cookie)).await).await;
    assert!(html.contains("cc-table"), "empty page renders");

    env.state
        .config_repo
        .put_table(table("lot_hist"), None)
        .await
        .unwrap();
    sink(&env)
        .record(&report(
            "lot_hist",
            CheckKind::SourceVsRawFingerprint,
            DqStatus::Diff,
            42,
        ))
        .await
        .unwrap();
    let resp = env.get("/dq", Some(&cookie)).await;
    assert_eq!(resp.status(), StatusCode::OK);
    let html = body_text(resp).await;
    assert!(html.contains("lot_hist"));
    assert!(html.contains("source_vs_raw_fingerprint"));
    assert!(html.contains("cc-tag-danger"));
    assert!(html.contains("oracle_max=42,applied_hw=42"));
    assert!(html.contains("mismatching_uk_ranges"));
}

#[tokio::test]
async fn source_page_and_api_show_dictionary_level_and_last_analyzed() {
    let env = TestEnv::new().await;
    let (cookie, _) = env.login_as("viewer1", "Pass1234!").await;
    let tok = token(&env, Role::Viewer).await;
    env.state
        .config_repo
        .put_source(source(), None)
        .await
        .unwrap();

    // Nothing published yet.
    assert_eq!(
        api_get(&env, "/api/v1/sources/ora_mfga/health", &tok)
            .await
            .0,
        StatusCode::NOT_FOUND
    );
    assert_eq!(
        api_get(&env, "/api/v1/sources/nope/health", &tok).await.0,
        StatusCode::NOT_FOUND
    );

    let analyzed = Utc::now() - ChronoDuration::days(3);
    let health = SourceHealth {
        published_at: Utc::now(),
        worker_id: "w-1".into(),
        dict_level: Some("ALL".into()),
        dict_views: BTreeMap::from([("Tables".to_string(), "ALL".to_string())]),
        tables: vec![TableAnalyzed {
            owner: "MFGA".into(),
            table: "LOT_HIST".into(),
            last_analyzed: Some(analyzed),
            num_rows: Some(1234),
        }],
    };
    let version0 = env.state.config_repo.config_version().await.unwrap();
    env.state
        .config_repo
        .raw_store()
        .put(
            &SourceHealth::key("ora_mfga"),
            None,
            serde_json::to_value(&health).unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(
        env.state.config_repo.config_version().await.unwrap(),
        version0,
        "publishing health does not make workers reload config"
    );

    let (st, j) = api_get(&env, "/api/v1/sources/ora_mfga/health", &tok).await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(j["dict_level"], "ALL");
    assert_eq!(j["tables"][0]["table"], "LOT_HIST");
    assert_eq!(j["tables"][0]["num_rows"], 1234);

    let html = body_text(env.get("/sources", Some(&cookie)).await).await;
    assert!(html.contains("MFGA.LOT_HIST"));
    assert!(html.contains(&analyzed.format("%Y-%m-%d").to_string()));
    assert!(html.contains(">ALL"));
    assert!(
        !html.contains("cc-tag-warning\" title"),
        "fresh report is not stale"
    );

    // A report older than the staleness limit is flagged on the sources page and overview.
    let mut old = health.clone();
    old.published_at = Utc::now() - ChronoDuration::hours(2);
    let cur = env
        .state
        .config_repo
        .raw_store()
        .get(&SourceHealth::key("ora_mfga"))
        .await
        .unwrap()
        .unwrap();
    env.state
        .config_repo
        .raw_store()
        .put(
            &SourceHealth::key("ora_mfga"),
            Some(cur.version),
            serde_json::to_value(&old).unwrap(),
        )
        .await
        .unwrap();
    let html = body_text(env.get("/sources", Some(&cookie)).await).await;
    assert!(html.contains("cc-tag-warning\" title"));
    let ov = body_text(env.get("/", Some(&cookie)).await).await;
    assert!(ov.contains("ora_mfga"));
    assert!(ov.contains("w-1") || ov.contains("cc-tag-warning"));
}

#[tokio::test]
async fn overview_lists_recent_failed_jobs_bounded() {
    use dse_core::{Split, SplitPayload};
    let env = TestEnv::new().await;
    let (cookie, _) = env.login_as("viewer1", "Pass1234!").await;
    let ok = body_text(env.get("/", Some(&cookie)).await).await;
    assert!(ok.contains("cc-panel"));
    for id in 7001..7009u64 {
        env.state
            .work_queue
            .enqueue(Split {
                id,
                job_id: id,
                table: format!("fj_{id}"),
                partition: None,
                payload: SplitPayload::Holes(vec![1]),
                estimated_rows: None,
            })
            .await
            .unwrap();
    }
    let leased = env
        .state
        .work_queue
        .lease("w1", 8, std::time::Duration::from_secs(30))
        .await
        .unwrap();
    for l in &leased {
        env.state
            .work_queue
            .fail_with_reason(&l.lease, false, Some("boom-reason"))
            .await
            .unwrap();
    }
    let html = body_text(env.get("/", Some(&cookie)).await).await;
    assert_eq!(
        html.matches("boom-reason").count(),
        5,
        "at most five failures are listed"
    );
}
