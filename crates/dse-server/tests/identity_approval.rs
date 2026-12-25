//! Security follow-up (2026-12-23): identity-level table edits need two-person approval, high-impact
//! operations fail closed when the audit append fails, and `/metrics` reads only active work items.
mod common;

use async_trait::async_trait;
use axum::http::StatusCode;
use common::{TestEnv, body_text, form_encode};
use dse_core::Result;
use dse_core::console::{AuditEntry, AuditStore};
use dse_core::traits::{LeaseInfo, RuntimeInspector, WorkItemInfo, WorkerRecord};
use dse_server::approval::{ApprovalStatus, DangerousAction};
use dse_server::{
    InMemoryAuditStore, LoginRateLimiter, Role, StoreBundle, SyncTableConfig, Versioned,
    identity_changes, requires_approval,
};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::time::Duration;

fn table() -> SyncTableConfig {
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
        source_columns: vec![],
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
    }
}

async fn seeded(env: &TestEnv) -> Versioned<SyncTableConfig> {
    env.state
        .config_repo
        .put_table(table(), None)
        .await
        .unwrap()
}

fn edit_form(csrf: &str, version: u64, t: &SyncTableConfig, uk: &str, max_wait: &str) -> String {
    form_encode(&[
        ("_csrf", csrf),
        ("expected_version", &version.to_string()),
        ("source", &t.source),
        ("mode", &t.mode),
        ("src_table", &t.src_table),
        ("cdc_table", t.cdc_table.as_deref().unwrap_or("")),
        ("uk_cols", uk),
        ("group_commit", &t.group_commit),
        ("max_wait_ms", max_wait),
    ])
}

#[test]
fn identity_fields_classification_is_fail_closed() {
    for f in [
        "source",
        "mode",
        "src_table",
        "cdc_table",
        "uk_cols",
        "seq_column",
        "meta_columns",
        "cdc_capture",
        "unknown_future_field",
    ] {
        assert!(requires_approval(f), "{f}");
    }
    for f in [
        "group_commit",
        "two_phase_commit",
        "paused",
        "max_wait_ms",
        "source_columns",
    ] {
        assert!(!requires_approval(f), "{f}");
    }
    let a = table();
    let mut b = a.clone();
    b.max_wait_ms = Some(500);
    b.paused = true;
    assert!(identity_changes(&a, &b).is_empty());
    b.uk_cols = vec!["LOT_ID".into()];
    b.mode = "batch_full".into();
    assert_eq!(identity_changes(&a, &b), vec!["mode", "uk_cols"]);
}

#[tokio::test]
async fn console_identity_edit_is_routed_to_approval_and_knobs_stay_direct() {
    let env = TestEnv::new().await;
    let cur = seeded(&env).await;
    let (c, csrf) = env.login_as("oper1", "Pass1234!").await;

    // Identity change (uk_cols): refused as a direct edit, becomes a pending approval.
    let resp = env
        .post_form(
            "/tables/lot_hist/edit",
            &edit_form(&csrf, cur.version, &cur.item, "LOT_ID", ""),
            Some(&c),
        )
        .await;
    assert_eq!(resp.status(), StatusCode::SEE_OTHER);
    assert_eq!(resp.headers()["location"], "/approvals");
    let after = env
        .state
        .config_repo
        .get_table("lot_hist")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        after.item.uk_cols, cur.item.uk_cols,
        "direct edit must not apply"
    );
    assert_eq!(after.version, cur.version);
    let pending = env.state.approvals.list().await.unwrap();
    assert_eq!(pending.len(), 1);
    assert_eq!(pending[0].action, DangerousAction::UpdateTableIdentity);
    assert_eq!(pending[0].status, ApprovalStatus::Pending);
    assert_eq!(pending[0].requested_by, "oper1");
    let audit = env.state.audit.list(0).await.unwrap();
    assert!(
        audit
            .iter()
            .any(|e| e.action == "approval.request.UpdateTableIdentity")
    );

    // Non-identity knob stays a single-operator edit.
    let resp = env
        .post_form(
            "/tables/lot_hist/edit",
            &edit_form(&csrf, cur.version, &cur.item, "LOT_ID,SEQ_NO", "1500"),
            Some(&c),
        )
        .await;
    assert_eq!(resp.status(), StatusCode::SEE_OTHER);
    assert_eq!(resp.headers()["location"], "/tables");
    let after = env
        .state
        .config_repo
        .get_table("lot_hist")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(after.item.max_wait_ms, Some(1500));
    assert_eq!(env.state.approvals.list().await.unwrap().len(), 1);
}

#[tokio::test]
async fn approved_identity_change_is_applied_by_a_second_person_only() {
    let env = TestEnv::new().await;
    let cur = seeded(&env).await;
    let mut new = cur.item.clone();
    new.uk_cols = vec!["LOT_ID".into()];
    let req = env
        .state
        .approvals
        .request_identity_change("oper1", Role::Operator, &cur, new, "narrow the key")
        .await
        .unwrap();

    // Requester cannot approve their own change.
    let err = env
        .state
        .approvals
        .approve_and_execute("oper1", Role::Approver, req.id, None)
        .await
        .unwrap_err();
    assert!(err.to_string().contains("two-person"), "{err}");
    assert_eq!(
        env.state
            .config_repo
            .get_table("lot_hist")
            .await
            .unwrap()
            .unwrap()
            .item
            .uk_cols
            .len(),
        2
    );

    let done = env
        .state
        .approvals
        .approve_and_execute("appr1", Role::Approver, req.id, Some("ok"))
        .await
        .unwrap();
    assert_eq!(done.status, ApprovalStatus::ApprovedExecuted);
    let after = env
        .state
        .config_repo
        .get_table("lot_hist")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(after.item.uk_cols, vec!["LOT_ID".to_string()]);
    assert_eq!(after.version, cur.version + 1);
    let audit = env.state.audit.list(0).await.unwrap();
    assert!(
        audit
            .iter()
            .any(|e| e.action == "approval.approve.UpdateTableIdentity" && e.actor == "appr1")
    );
}

/// Approve `new` for the seeded table (requested by oper1, approved by appr1).
async fn approve(env: &TestEnv, new: SyncTableConfig, why: &str) -> u64 {
    let cur = env
        .state
        .config_repo
        .get_table("lot_hist")
        .await
        .unwrap()
        .unwrap();
    let req = env
        .state
        .approvals
        .request_identity_change("oper1", Role::Operator, &cur, new, why)
        .await
        .unwrap();
    let done = env
        .state
        .approvals
        .approve_and_execute("appr1", Role::Approver, req.id, None)
        .await
        .unwrap();
    assert_eq!(done.status, ApprovalStatus::ApprovedExecuted);
    req.id
}

/// GC-02: an approved change of where the table is read stores a re-initialization marker in
/// the same write as the new identity; config edits keep it, later changes accumulate, and a
/// change that does not move the read position (seq_column) stores none.
#[tokio::test]
async fn approved_position_changes_require_reinitialization() {
    use dse_core::identity::ReinitState;
    let env = TestEnv::new().await;
    let cur = seeded(&env).await;
    let repo = &env.state.config_repo;

    let mut new = cur.item.clone();
    new.seq_column = Some("UPDATED_AT".into());
    approve(&env, new, "seq column only").await;
    assert_eq!(repo.get_table_reinit("lot_hist").await.unwrap(), None);

    let mut new = repo.get_table("lot_hist").await.unwrap().unwrap().item;
    new.cdc_table = Some("MFGA.LOT_HIST_CDC2".into());
    let first = approve(&env, new, "new queue table").await;
    let m = repo.get_table_reinit("lot_hist").await.unwrap().unwrap();
    assert_eq!(m.state, ReinitState::Required);
    assert_eq!(m.fields, vec!["cdc_table"]);
    assert_eq!(m.source, "ora_mfga");
    assert_eq!(m.approval_id, Some(first));
    assert!(m.describe("lot_hist").contains("DSE-016"));
    let after = repo.get_table("lot_hist").await.unwrap().unwrap();
    assert_eq!(after.item.cdc_table.as_deref(), Some("MFGA.LOT_HIST_CDC2"));

    // A knob edit and a pause toggle keep the marker (only DataInit / SwitchSource clear it).
    let mut knob = after.item.clone();
    knob.max_wait_ms = Some(800);
    let v = repo.put_table(knob, Some(after.version)).await.unwrap();
    assert!(repo.get_table_reinit("lot_hist").await.unwrap().is_some());
    let mut paused = v.item.clone();
    paused.paused = true;
    repo.put_table(paused, Some(v.version)).await.unwrap();
    assert_eq!(
        repo.get_table_reinit("lot_hist")
            .await
            .unwrap()
            .unwrap()
            .fields,
        vec!["cdc_table"]
    );

    // A later source change accumulates; the newest source is where the new epoch starts.
    let mut new = repo.get_table("lot_hist").await.unwrap().unwrap().item;
    new.source = "ora_mfgb".into();
    let second = approve(&env, new, "move to mfgb").await;
    let m = repo.get_table_reinit("lot_hist").await.unwrap().unwrap();
    assert_eq!(m.fields, vec!["cdc_table", "source"]);
    assert_eq!(m.source, "ora_mfgb");
    assert_eq!(m.approval_id, Some(second));
    assert!(
        !m.switch_source_resolves("ora_mfgb"),
        "cdc_table needs DataInit"
    );

    // number_overrides is identity-level and voids the position too.
    let mut new = repo.get_table("lot_hist").await.unwrap().unwrap().item;
    new.number_overrides.insert(
        "QTY".into(),
        dse_source_oracle::NumberMapping::Decimal {
            precision: 38,
            scale: 18,
        },
    );
    approve(&env, new, "wider qty").await;
    let m = repo.get_table_reinit("lot_hist").await.unwrap().unwrap();
    assert_eq!(m.fields, vec!["cdc_table", "number_overrides", "source"]);
    let stored = repo.get_table("lot_hist").await.unwrap().unwrap().item;
    assert_eq!(stored.schema_options().number_overrides.len(), 1);
    assert_eq!(
        stored.schema_options().unique_key,
        Some(vec!["LOT_ID".to_string(), "SEQ_NO".to_string()])
    );
}

/// G21 / GO-08: `layout` is identity-level (approval) but does not move the read position, so
/// an approved layout change stores no re-initialization marker: the stream keeps running and
/// the new raw partition is applied by the next (manually submitted) DataInit. The approval
/// creates or updates the log retention schedule.
#[tokio::test]
async fn approved_layout_change_needs_no_reinitialization() {
    use dse_core::{PartitionGranularity, RawPartition};
    let env = TestEnv::new().await;
    let cur = seeded(&env).await;
    let repo = &env.state.config_repo;
    let mut new = cur.item.clone();
    // The model checks key membership; the DATE type is checked when the DDL is built.
    new.layout.raw_partition = Some(RawPartition::new("SEQ_NO", PartitionGranularity::Month));
    new.layout.log_retention_days = Some(14);
    assert_eq!(identity_changes(&cur.item, &new), vec!["layout"]);
    approve(&env, new, "partition raw by month").await;
    assert_eq!(repo.get_table_reinit("lot_hist").await.unwrap(), None);
    let stored = repo.get_table("lot_hist").await.unwrap().unwrap().item;
    assert_eq!(stored.layout.log_retention_days, Some(14));
    let sch = repo
        .get_schedule("lot_hist-log-retention")
        .await
        .unwrap()
        .expect("approved retention creates the schedule");
    assert_eq!(sch.item.params.as_ref().unwrap()["retention_days"], 14);
}

#[tokio::test]
async fn stale_identity_request_is_not_applied_and_returns_to_pending() {
    let env = TestEnv::new().await;
    let cur = seeded(&env).await;
    let mut new = cur.item.clone();
    new.src_table = "MFGA.LOT_HIST2".into();
    let req = env
        .state
        .approvals
        .request_identity_change("oper1", Role::Operator, &cur, new, "repoint")
        .await
        .unwrap();
    // Someone else edits the table meanwhile (version bump).
    let mut other = cur.item.clone();
    other.max_wait_ms = Some(700);
    env.state
        .config_repo
        .put_table(other, Some(cur.version))
        .await
        .unwrap();

    let err = env
        .state
        .approvals
        .approve_and_execute("appr1", Role::Approver, req.id, None)
        .await
        .unwrap_err();
    assert!(matches!(err, dse_core::Error::Conflict), "{err}");
    let after = env
        .state
        .config_repo
        .get_table("lot_hist")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(after.item.src_table, "MFGA.LOT_HIST");
    let still = env.state.approvals.list().await.unwrap();
    assert_eq!(still[0].status, ApprovalStatus::Pending);
}

#[tokio::test]
async fn identity_change_without_identity_diff_is_not_an_approval() {
    let env = TestEnv::new().await;
    let cur = seeded(&env).await;
    let mut new = cur.item.clone();
    new.max_wait_ms = Some(900);
    assert!(
        env.state
            .approvals
            .request_identity_change("oper1", Role::Operator, &cur, new, "x")
            .await
            .is_err()
    );
}

/// Audit store that fails on demand.
struct FlakyAudit {
    inner: InMemoryAuditStore,
    fail: Arc<AtomicBool>,
}

#[async_trait]
impl AuditStore for FlakyAudit {
    async fn append(&self, e: AuditEntry) -> Result<u64> {
        if self.fail.load(Ordering::SeqCst) {
            return Err(dse_core::Error::Backend("audit down".into()));
        }
        self.inner.append(e).await
    }
    async fn list(&self, limit: usize) -> Result<Vec<AuditEntry>> {
        self.inner.list(limit).await
    }
    async fn count(&self) -> Result<u64> {
        self.inner.count().await
    }
}

async fn flaky_env() -> (TestEnv, Arc<AtomicBool>) {
    let fail = Arc::new(AtomicBool::new(false));
    let mut bundle = StoreBundle::local();
    bundle.audit_store = Arc::new(FlakyAudit {
        inner: InMemoryAuditStore::new(),
        fail: Arc::clone(&fail),
    });
    let env = TestEnv::from_bundle(
        bundle,
        LoginRateLimiter::new(3, Duration::from_secs(600), Duration::from_secs(600)),
    )
    .await;
    (env, fail)
}

#[tokio::test]
async fn high_impact_operations_fail_closed_when_audit_append_fails() {
    let (env, fail) = flaky_env().await;
    let cur = seeded(&env).await;
    let mut new = cur.item.clone();
    new.uk_cols = vec!["LOT_ID".into()];

    // Request: audit down -> error and nothing left pending.
    fail.store(true, Ordering::SeqCst);
    assert!(
        env.state
            .approvals
            .request_identity_change("oper1", Role::Operator, &cur, new.clone(), "r")
            .await
            .is_err()
    );
    assert!(
        env.state
            .approvals
            .list()
            .await
            .unwrap()
            .iter()
            .all(|r| r.status != ApprovalStatus::Pending),
        "an unaudited request must not stay approvable"
    );

    // Approve: request made while audit works, approval attempted while it is down.
    fail.store(false, Ordering::SeqCst);
    let req = env
        .state
        .approvals
        .request_identity_change("oper1", Role::Operator, &cur, new, "r")
        .await
        .unwrap();
    fail.store(true, Ordering::SeqCst);
    assert!(
        env.state
            .approvals
            .approve_and_execute("appr1", Role::Approver, req.id, None)
            .await
            .is_err()
    );
    let after = env
        .state
        .config_repo
        .get_table("lot_hist")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        after.item.uk_cols.len(),
        2,
        "operation must not proceed without its audit row"
    );
    let reqs = env.state.approvals.list().await.unwrap();
    assert_eq!(
        reqs.iter().find(|r| r.id == req.id).unwrap().status,
        ApprovalStatus::Pending
    );

    // Emergency path (admin) is fail closed too.
    assert!(
        env.state
            .approvals
            .emergency_execute(
                "admin1",
                Role::Admin,
                DangerousAction::UpdateTableIdentity,
                "lot_hist",
                serde_json::json!({"table": {"name": "lot_hist"}}),
                "incident",
                "INC-3",
            )
            .await
            .is_err()
    );

    // Once audit works again the same approval goes through; failures were counted.
    fail.store(false, Ordering::SeqCst);
    env.state
        .approvals
        .approve_and_execute("appr1", Role::Approver, req.id, None)
        .await
        .unwrap();
    assert!(env.state.metrics.audit_append_failures() >= 2);
    let text = body_text(env.get("/metrics", None).await).await;
    assert!(text.contains("dse_audit_append_failures_total "), "{text}");
    assert!(
        !text.contains("dse_audit_append_failures_total 0\n"),
        "{text}"
    );
}

#[tokio::test]
async fn low_impact_audit_writes_stay_best_effort_but_are_counted() {
    let (env, fail) = flaky_env().await;
    let cur = seeded(&env).await;
    let (c, csrf) = env.login_as("oper1", "Pass1234!").await;
    fail.store(true, Ordering::SeqCst);
    // A non-identity knob edit still succeeds although its audit row cannot be written.
    let resp = env
        .post_form(
            "/tables/lot_hist/edit",
            &edit_form(&csrf, cur.version, &cur.item, "LOT_ID,SEQ_NO", "1200"),
            Some(&c),
        )
        .await;
    assert_eq!(resp.status(), StatusCode::SEE_OTHER);
    assert_eq!(
        env.state
            .config_repo
            .get_table("lot_hist")
            .await
            .unwrap()
            .unwrap()
            .item
            .max_wait_ms,
        Some(1200)
    );
    assert!(env.state.metrics.audit_append_failures() >= 1);
}

/// Inspector that fails the test if `/metrics` asks for the full (history-including) list.
struct ActiveOnlyInspector {
    inner: Arc<dyn RuntimeInspector>,
    full_calls: Arc<AtomicUsize>,
    active_calls: Arc<AtomicUsize>,
}

#[async_trait]
impl RuntimeInspector for ActiveOnlyInspector {
    async fn list_work_items(&self, limit: usize) -> Result<Vec<WorkItemInfo>> {
        self.full_calls.fetch_add(1, Ordering::SeqCst);
        self.inner.list_work_items(limit).await
    }
    async fn list_active_work_items(&self, limit: usize) -> Result<Vec<WorkItemInfo>> {
        self.active_calls.fetch_add(1, Ordering::SeqCst);
        self.inner.list_active_work_items(limit).await
    }
    async fn list_leases(&self, limit: usize) -> Result<Vec<LeaseInfo>> {
        self.inner.list_leases(limit).await
    }
    async fn current_leader(&self) -> Result<Option<LeaseInfo>> {
        self.inner.current_leader().await
    }
    async fn list_workers(&self) -> Result<Vec<WorkerRecord>> {
        self.inner.list_workers().await
    }
    async fn list_checkpoint_tables(&self) -> Result<Vec<String>> {
        self.inner.list_checkpoint_tables().await
    }
}

#[tokio::test]
async fn metrics_snapshot_reads_active_work_items_only() {
    let full = Arc::new(AtomicUsize::new(0));
    let active = Arc::new(AtomicUsize::new(0));
    let mut bundle = StoreBundle::local();
    bundle.inspector = Arc::new(ActiveOnlyInspector {
        inner: Arc::clone(&bundle.inspector),
        full_calls: Arc::clone(&full),
        active_calls: Arc::clone(&active),
    });
    let env = TestEnv::from_bundle(
        bundle,
        LoginRateLimiter::new(3, Duration::from_secs(600), Duration::from_secs(600)),
    )
    .await;
    let text = body_text(env.get("/metrics", None).await).await;
    assert!(text.contains("dse_work_queue_depth"), "{text}");
    assert_eq!(
        full.load(Ordering::SeqCst),
        0,
        "/metrics must not load finished-work history"
    );
    assert!(active.load(Ordering::SeqCst) >= 1);
}

// --- POST /api/v1/tables/{name}/identity-change ---------------------------------------------

use axum::body::Body;
use axum::http::{Request, header};
use tower::ServiceExt;

async fn self_token(env: &TestEnv, user: &str, role: Role) -> String {
    env.state
        .tokens
        .create_self(user, role, "idc", role, Some(1))
        .await
        .unwrap()
        .plaintext
}

async fn post_json(
    env: &TestEnv,
    uri: &str,
    tok: &str,
    body: serde_json::Value,
) -> (StatusCode, serde_json::Value) {
    let req = Request::builder()
        .method("POST")
        .uri(uri)
        .header(header::AUTHORIZATION, format!("Bearer {tok}"))
        .header(header::CONTENT_TYPE, "application/json")
        .body(Body::from(body.to_string()))
        .unwrap();
    let resp = env.app.clone().oneshot(req).await.unwrap();
    let status = resp.status();
    let text = body_text(resp).await;
    (
        status,
        serde_json::from_str(&text).unwrap_or(serde_json::Value::Null),
    )
}

#[tokio::test]
async fn api_identity_change_previews_submits_and_validates() {
    let env = TestEnv::new().await;
    let cur = seeded(&env).await;
    let tok = self_token(&env, "oper1", Role::Operator).await;
    let uri = "/api/v1/tables/lot_hist/identity-change";

    // dry run: diff, nothing filed
    let (st, v) = post_json(
        &env,
        uri,
        &tok,
        serde_json::json!({
            "changes": {"uk_cols": ["LOT_ID"], "src_table": "MFGA.LOT_HIST2"}, "dry_run": true
        }),
    )
    .await;
    assert_eq!(st, StatusCode::OK, "{v}");
    assert_eq!(v["submitted"], false);
    let fields: Vec<&str> = v["changes"]
        .as_array()
        .unwrap()
        .iter()
        .map(|c| c["field"].as_str().unwrap())
        .collect();
    assert_eq!(fields, vec!["src_table", "uk_cols"]);
    assert!(env.state.approvals.list().await.unwrap().is_empty());

    // rejected inputs
    for (body, want) in [
        (
            serde_json::json!({"changes": {}, "reason": "r"}),
            StatusCode::BAD_REQUEST,
        ),
        (
            serde_json::json!({"changes": {"group_commit": "sync"}, "reason": "r"}),
            StatusCode::BAD_REQUEST,
        ),
        (
            serde_json::json!({"changes": {"name": "x"}, "reason": "r"}),
            StatusCode::BAD_REQUEST,
        ),
        (
            serde_json::json!({"changes": {"cdc_capture": {"mode": "time"}}, "reason": "r"}),
            StatusCode::BAD_REQUEST,
        ),
        (
            serde_json::json!({"changes": {"uk_cols": ["LOT_ID", "SEQ_NO"]}, "reason": "r"}),
            StatusCode::BAD_REQUEST,
        ),
        (
            serde_json::json!({"changes": {"uk_cols": []}, "reason": "r"}),
            StatusCode::BAD_REQUEST,
        ),
        (
            serde_json::json!({"changes": {"uk_cols": ["A"]}, "reason": " "}),
            StatusCode::BAD_REQUEST,
        ),
        (
            serde_json::json!({"changes": {"uk_cols": ["A"]}, "reason": "r", "expected_version": 99}),
            StatusCode::CONFLICT,
        ),
    ] {
        let (st, v) = post_json(&env, uri, &tok, body.clone()).await;
        assert_eq!(st, want, "{body} -> {v}");
    }
    assert!(env.state.approvals.list().await.unwrap().is_empty());

    // viewer cannot, unknown table 404
    let viewer = self_token(&env, "viewer1", Role::Viewer).await;
    let (st, _) = post_json(
        &env,
        uri,
        &viewer,
        serde_json::json!({"changes": {"uk_cols": ["A"]}, "reason": "r"}),
    )
    .await;
    assert_eq!(st, StatusCode::FORBIDDEN);
    let (st, _) = post_json(
        &env,
        "/api/v1/tables/nope/identity-change",
        &tok,
        serde_json::json!({"changes": {"uk_cols": ["A"]}, "reason": "r"}),
    )
    .await;
    assert_eq!(st, StatusCode::NOT_FOUND);

    // submit: 201 with approval; table untouched until a second person approves
    let (st, v) = post_json(&env, uri, &tok, serde_json::json!({
        "changes": {"uk_cols": ["LOT_ID"]}, "reason": "narrow key", "expected_version": cur.version
    })).await;
    assert_eq!(st, StatusCode::CREATED, "{v}");
    assert_eq!(v["submitted"], true);
    assert_eq!(v["approval"]["action"], "UpdateTableIdentity");
    assert_eq!(
        env.state
            .config_repo
            .get_table("lot_hist")
            .await
            .unwrap()
            .unwrap()
            .item
            .uk_cols
            .len(),
        2
    );

    // delegated (admin-minted) tokens may preview but not submit
    let deleg = env
        .state
        .tokens
        .create("admin1", Role::Admin, "oper1", "d", Role::Operator, Some(1))
        .await
        .unwrap()
        .plaintext;
    let (st, _) = post_json(
        &env,
        uri,
        &deleg,
        serde_json::json!({"changes": {"uk_cols": ["B"]}, "reason": "r"}),
    )
    .await;
    assert_eq!(st, StatusCode::FORBIDDEN);
    let (st, _) = post_json(
        &env,
        uri,
        &deleg,
        serde_json::json!({"changes": {"uk_cols": ["B"]}, "dry_run": true}),
    )
    .await;
    assert_eq!(st, StatusCode::OK);
}

// --- user / token admin operations fail closed ----------------------------------------------

#[tokio::test]
async fn user_and_token_admin_operations_fail_closed_when_audit_is_down() {
    let (env, fail) = flaky_env().await;
    let admin_tok = self_token(&env, "admin1", Role::Admin).await;
    let (admin_c, admin_csrf) = env.login_as("admin1", "Pass1234!").await;
    fail.store(true, Ordering::SeqCst);

    // API user create: 503 and no account
    let (st, v) = post_json(
        &env,
        "/api/v1/users",
        &admin_tok,
        serde_json::json!({
            "username": "newbie", "password": "Pass1234!", "role": "viewer"
        }),
    )
    .await;
    assert_eq!(st, StatusCode::SERVICE_UNAVAILABLE, "{v}");
    assert!(env.state.users.get("newbie").await.unwrap().is_none());

    // console user create / role / disable: 503 and unchanged
    let body = form_encode(&[
        ("_csrf", &admin_csrf),
        ("username", "newbie2"),
        ("password", "Pass1234!"),
        ("role", "viewer"),
    ]);
    let resp = env.post_form("/users", &body, Some(&admin_c)).await;
    assert_eq!(resp.status(), StatusCode::SERVICE_UNAVAILABLE);
    assert!(env.state.users.get("newbie2").await.unwrap().is_none());

    let (_, ver) = env.state.users.get("viewer1").await.unwrap().unwrap();
    let body = form_encode(&[
        ("_csrf", &admin_csrf),
        ("expected_version", &ver.to_string()),
        ("role", "admin"),
    ]);
    let resp = env
        .post_form("/users/viewer1/role", &body, Some(&admin_c))
        .await;
    assert_eq!(resp.status(), StatusCode::SERVICE_UNAVAILABLE);
    assert_eq!(
        env.state
            .users
            .get("viewer1")
            .await
            .unwrap()
            .unwrap()
            .0
            .role,
        Role::Viewer
    );

    let body = form_encode(&[
        ("_csrf", &admin_csrf),
        ("expected_version", &ver.to_string()),
        ("enabled", "false"),
    ]);
    let resp = env
        .post_form("/users/viewer1/toggle", &body, Some(&admin_c))
        .await;
    assert_eq!(resp.status(), StatusCode::SERVICE_UNAVAILABLE);
    assert!(
        env.state
            .users
            .get("viewer1")
            .await
            .unwrap()
            .unwrap()
            .0
            .enabled
    );

    // token create: refused and the token is unusable
    let active = || async {
        env.state
            .tokens
            .list()
            .await
            .unwrap()
            .iter()
            .filter(|t| t.status == "active")
            .count()
    };
    let before = active().await;
    assert!(
        env.state
            .tokens
            .create_self("oper1", Role::Operator, "t2", Role::Operator, Some(1))
            .await
            .is_err()
    );
    assert_eq!(
        active().await,
        before,
        "an unaudited token must not stay usable"
    );

    // token revoke: refused and the token stays valid
    fail.store(false, Ordering::SeqCst);
    let made = env
        .state
        .tokens
        .create_self("oper1", Role::Operator, "t3", Role::Operator, Some(1))
        .await
        .unwrap();
    fail.store(true, Ordering::SeqCst);
    assert!(
        env.state
            .tokens
            .revoke("admin1", Role::Admin, made.token.id)
            .await
            .is_err()
    );
    assert!(
        env.state
            .tokens
            .authenticate(&made.plaintext)
            .await
            .unwrap()
            .is_some()
    );

    // audit back: the same operations succeed and are recorded
    fail.store(false, Ordering::SeqCst);
    let (st, _) = post_json(
        &env,
        "/api/v1/users",
        &admin_tok,
        serde_json::json!({
            "username": "newbie", "password": "Pass1234!", "role": "viewer"
        }),
    )
    .await;
    assert_eq!(st, StatusCode::CREATED);
    assert!(
        env.state
            .audit
            .list(0)
            .await
            .unwrap()
            .iter()
            .any(|e| e.action == "user.create" && e.target == "newbie")
    );
    assert!(env.state.metrics.audit_append_failures() >= 5);
}

/// The risk acknowledgements of a `batch_incr` table go through identity-change: the
/// late-commit one always, the DST one only there (a CDC table sets it with cdc-capture, which
/// runs the time-capture preflight).
#[tokio::test]
async fn api_identity_change_sets_batch_incr_risk_flags() {
    let env = TestEnv::new().await;
    seeded(&env).await;
    let mut incr = table();
    incr.name = "lot_incr".into();
    incr.mode = "batch_incr".into();
    incr.cdc_table = None;
    incr.seq_column = Some("UPDATED_AT".into());
    env.state.config_repo.put_table(incr, None).await.unwrap();
    let tok = self_token(&env, "oper1", Role::Operator).await;

    for field in ["accept_dst_fallback_risk", "accept_late_commit_risk"] {
        let (st, v) = post_json(
            &env,
            "/api/v1/tables/lot_incr/identity-change",
            &tok,
            serde_json::json!({"changes": {field: true}, "dry_run": true}),
        )
        .await;
        assert_eq!(st, StatusCode::OK, "{field}: {v}");
        assert_eq!(v["changes"][0]["field"], field);
        assert_eq!(v["changes"][0]["to"], true);
    }
    // The DST flag of a CDC table stays with cdc-capture.
    let (st, v) = post_json(
        &env,
        "/api/v1/tables/lot_hist/identity-change",
        &tok,
        serde_json::json!({"changes": {"accept_dst_fallback_risk": true}, "dry_run": true}),
    )
    .await;
    assert_eq!(st, StatusCode::BAD_REQUEST, "{v}");
    assert!(env.state.approvals.list().await.unwrap().is_empty());
}

/// Review rv-incr #4: the risk acknowledgements (`accept_late_commit_risk`,
/// `accept_dst_fallback_risk`, `accept_tied_order_risk`) are identity-level and need two-person
/// approval. A new table from `POST /api/v1/tables` or `config/import` may not carry them set:
/// create it without, then file an identity change. An existing table importing the flags it
/// already has stays allowed (a config round trip).
#[tokio::test]
async fn api_create_and_import_refuse_risk_flags_without_approval() {
    let env = TestEnv::new().await;
    let tok = self_token(&env, "oper1", Role::Operator).await;
    for flag in [
        "accept_late_commit_risk",
        "accept_dst_fallback_risk",
        "accept_tied_order_risk",
    ] {
        let mut t = serde_json::to_value(table()).unwrap();
        t[flag] = serde_json::json!(true);
        let (st, v) = post_json(&env, "/api/v1/tables", &tok, t.clone()).await;
        assert_eq!(st, StatusCode::BAD_REQUEST, "create with {flag}: {v}");
        let (st, v) = post_json(
            &env,
            "/api/v1/config/import",
            &tok,
            serde_json::json!({"tables": [t]}),
        )
        .await;
        assert_eq!(st, StatusCode::BAD_REQUEST, "import with {flag}: {v}");
        assert!(
            env.state
                .config_repo
                .get_table("lot_hist")
                .await
                .unwrap()
                .is_none(),
            "{flag}: nothing saved"
        );
    }
    let (st, v) = post_json(
        &env,
        "/api/v1/tables",
        &tok,
        serde_json::to_value(table()).unwrap(),
    )
    .await;
    assert_eq!(st, StatusCode::CREATED, "{v}");

    // An approved flag on an existing table round-trips through import unchanged.
    let mut cur = env
        .state
        .config_repo
        .get_table("lot_hist")
        .await
        .unwrap()
        .unwrap();
    let mut approved = cur.item.clone();
    approved.accept_tied_order_risk = true;
    cur = env
        .state
        .config_repo
        .put_table(approved, Some(cur.version))
        .await
        .unwrap();
    let (st, v) = post_json(
        &env,
        "/api/v1/config/import",
        &tok,
        serde_json::json!({"tables": [cur.item], "dry_run": true}),
    )
    .await;
    assert_eq!(st, StatusCode::OK, "{v}");
}
