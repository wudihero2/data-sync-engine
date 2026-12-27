//! Two-person approval workflow for dangerous actions (`DataInit`, `SwitchSource`,
//! `Replay`, `Purge`) plus an admin-only emergency single-person override flagged in audit.
//!
//! Backed by the [`ApprovalStore`] trait with both [`InMemoryApprovalStore`] (local/dev)
//! and `PgApprovalStore` (PostgreSQL table `dse_approval`).

use crate::audit::{AuditEntry, AuditStore};
use crate::auth::Role;
use crate::metrics::Metrics;
use crate::models::{CheckpointSummary, SyncTableConfig};
use crate::notify::NotificationDispatcher;
use crate::purge_preview::{
    PurgePreviewService, SubmittedPreview, check_not_widened, stored_preview,
};
use async_trait::async_trait;
use chrono::{DateTime, Utc};
pub use dse_core::console::{
    ApprovalRequest, ApprovalStatus, ApprovalStore, DangerousAction, canonical_principal,
};
use dse_core::traits::{ConfigStore, StateStore, WorkQueue};
use dse_core::{Error, Result};
use dse_jobs::{
    ApprovalRecord, ApprovalRecordStatus, JobSpec, PurgePreviewSummary, PurgeTarget,
    approval_job_id, record_approval,
};
use dse_ops::{AlertContext, AlertKind, AlertLang};
use dse_purge_doris::{GuardCheckRequest, PurgeCutoff, ensure_replay_or_reconcile_allowed};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::sync::Arc;
use tokio::sync::RwLock;

/// Pre-submission impact preview for a dangerous action (e.g., Replay, DataInit, SwitchSource, Purge).
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ApprovalPreview {
    pub action: DangerousAction,
    pub target_table: String,
    pub params: Value,
    pub reason: String,
    pub table_found: bool,
    pub bound_source: Option<String>,
    pub sync_mode: Option<String>,
    pub checkpoint_hw: Option<u64>,
    pub checkpoint_holes: usize,
    pub checkpoint_last_batch: Option<u64>,
    pub impact_summary: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub purge_preview: Option<PurgePreviewSummary>,
    /// The Doris purge preview computed by the server (cutoff, partitions with row counts,
    /// clamp, epoch scope); only set by [`ApprovalService::with_computed_purge_preview`].
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub computed_purge_preview: Option<Value>,
    /// Estimated rows a Replay affects (bounded Doris log count); see
    /// [`crate::replay_estimate`]. `None` when it cannot be estimated.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub replay_estimate: Option<crate::replay_estimate::ReplayEstimate>,
}

/// Default time a request may stay pending before it can no longer be approved.
pub const DEFAULT_APPROVAL_TTL_DAYS: i64 = 7;

/// Extract `from_time` / `from_serial` from Replay approval params and verify them against the
/// recorded `dse-purge-doris` purge guard in [`ConfigStore`].
///
/// The check always runs: a Replay without a start replays everything still in `log`, which
/// the guard refuses after a purge. A start that is present but not parseable (`from_time` not
/// an RFC 3339 string, `from_serial` not a non-negative integer) is rejected rather than treated
/// as absent. `epoch` is the epoch `from_serial` belongs to (the table's current epoch); `None`
/// compares it with every epoch's bound.
pub async fn check_replay_guard_params(
    store: &dyn ConfigStore,
    table: &str,
    params: &Value,
    epoch: Option<u32>,
) -> Result<()> {
    let from_time = match params.get("from_time") {
        None | Some(Value::Null) => None,
        Some(Value::String(s)) => Some(s.trim().parse::<DateTime<Utc>>().map_err(|e| {
            Error::InvalidInput(format!("from_time '{s}' is not an RFC 3339 timestamp: {e}"))
        })?),
        Some(other) => {
            return Err(Error::InvalidInput(format!(
                "from_time must be an RFC 3339 string, got {other}"
            )));
        }
    };
    let from_serial = match params.get("from_serial") {
        None | Some(Value::Null) => None,
        Some(v) => Some(v.as_u64().ok_or_else(|| {
            Error::InvalidInput(format!(
                "from_serial must be a non-negative integer, got {v}"
            ))
        })?),
    };
    let mut req = GuardCheckRequest::replay(from_time, from_serial);
    if let Some(e) = epoch {
        req = req.with_serial_epoch(e);
    }
    ensure_replay_or_reconcile_allowed(store, table, &req).await
}

/// Load `table`'s checkpoint for a dangerous-action guard. A store error becomes an error that
/// names the state store, so the guard refuses instead of treating the table as checkpoint-less.
pub async fn load_checkpoint_for_guard(
    store: &dyn StateStore,
    table: &str,
) -> Result<Option<dse_core::traits::Checkpoint>> {
    store.load(table).await.map_err(|e| {
        Error::Backend(format!(
            "cannot read the checkpoint of table '{table}' from the state store, so the guard \
             refuses: {e}"
        ))
    })
}

/// Parse and validate `AdjustCheckpoint` params, and (when `table` is provided) verify that
/// the requested adjustment field matches the table's sync / capture mode.
pub fn validate_adjust_checkpoint_params(
    table: Option<&SyncTableConfig>,
    params: &Value,
) -> Result<dse_jobs::AdjustCheckpointParams> {
    let adj: dse_jobs::AdjustCheckpointParams = serde_json::from_value(params.clone())
        .map_err(|e| Error::InvalidInput(format!("bad AdjustCheckpoint params: {e}")))?;
    adj.validate()?;
    if let Some(t) = table {
        let is_time = t.is_time_capture();
        if adj.high_watermark.is_some() && (t.mode != "cdc" || is_time) {
            return Err(Error::InvalidInput(format!(
                "high_watermark adjustment is only valid for serial CDC tables (table '{}' is mode='{}', time_capture={is_time})",
                t.name, t.mode
            )));
        }
        if adj.time_coverage_ms.is_some() && (t.mode != "cdc" || !is_time) {
            return Err(Error::InvalidInput(format!(
                "time_coverage_ms adjustment is only valid for time-capture CDC tables (table '{}' is mode='{}', time_capture={is_time})",
                t.name, t.mode
            )));
        }
        if adj.incr_watermark.is_some() && t.mode != "batch_incr" {
            return Err(Error::InvalidInput(format!(
                "incr_watermark adjustment is only valid for batch_incr tables (table '{}' is mode='{}')",
                t.name, t.mode
            )));
        }
    }
    Ok(adj)
}

/// Format a human-readable summary of an `AdjustCheckpoint` request's target changes.
pub fn format_adjust_checkpoint_summary(
    params: &Value,
    checkpoint: Option<&CheckpointSummary>,
) -> String {
    let Ok(adj) = serde_json::from_value::<dse_jobs::AdjustCheckpointParams>(params.clone()) else {
        return params.to_string();
    };
    let mut parts = Vec::new();
    if let Some(hw) = adj.high_watermark {
        let cur = checkpoint
            .filter(|c| c.has_checkpoint)
            .map(|c| c.high_watermark.to_string())
            .unwrap_or_else(|| "-".into());
        parts.push(format!("high_watermark: {cur} → {hw}"));
    }
    if let Some(ms) = adj.time_coverage_ms {
        let cur = checkpoint
            .filter(|c| c.has_checkpoint)
            .and_then(|c| c.hw_ts_micros.map(|us| (us / 1000).to_string()))
            .unwrap_or_else(|| "-".into());
        parts.push(format!("time_coverage_ms: {cur} → {ms}"));
    }
    if let Some(ref wm) = adj.incr_watermark {
        let cur = params
            .get("current_incr_watermark")
            .and_then(Value::as_str)
            .unwrap_or("-");
        parts.push(format!("incr_watermark: {cur} → {wm}"));
    }
    if adj.clear_paused {
        parts.push("clear_paused=true".into());
    }
    parts.join(", ")
}

/// Parse `UpdateTableIdentity` params: `{"table": <full SyncTableConfig>, "expected_version": N,
/// "changes": [field, ...]}`. The table must be named like the target and pass validation.
pub fn parse_identity_params(target: &str, params: &Value) -> Result<(SyncTableConfig, u64)> {
    let table: SyncTableConfig = serde_json::from_value(
        params
            .get("table")
            .cloned()
            .ok_or_else(|| Error::InvalidInput("params.table is required".into()))?,
    )
    .map_err(|e| Error::InvalidInput(format!("params.table is not a table config: {e}")))?;
    if table.name != target {
        return Err(Error::InvalidInput(format!(
            "params.table.name '{}' does not match target '{target}'",
            table.name
        )));
    }
    table.validate()?;
    let version = params
        .get("expected_version")
        .and_then(Value::as_u64)
        .ok_or_else(|| Error::InvalidInput("params.expected_version is required".into()))?;
    Ok((table, version))
}

/// Check an approval's params up front so invalid ones never finalize an approval.
fn validate_approval_params(
    id: u64,
    action: DangerousAction,
    target: &str,
    params: &Value,
) -> Result<()> {
    if action == DangerousAction::UpdateTableIdentity {
        return parse_identity_params(target, params).map(|_| ());
    }
    JobSpec::from_approval(id, action.as_str(), target, params).map(|_| ())
}

/// In-memory [`ApprovalStore`] used in `local` mode and unit tests.
#[derive(Default, Clone)]
pub struct InMemoryApprovalStore {
    items: Arc<RwLock<Vec<ApprovalRequest>>>,
}

impl InMemoryApprovalStore {
    pub fn new() -> Self {
        Self::default()
    }
}

#[async_trait]
impl ApprovalStore for InMemoryApprovalStore {
    async fn list(&self) -> Result<Vec<ApprovalRequest>> {
        let g = self.items.read().await;
        Ok(g.iter().rev().cloned().collect())
    }

    async fn list_page(&self, before: Option<u64>, limit: usize) -> Result<Vec<ApprovalRequest>> {
        let g = self.items.read().await;
        Ok(g.iter()
            .rev()
            .filter(|r| before.is_none_or(|b| r.id < b))
            .take(limit)
            .cloned()
            .collect())
    }

    async fn get(&self, id: u64) -> Result<Option<ApprovalRequest>> {
        let g = self.items.read().await;
        Ok(g.iter().find(|r| r.id == id).cloned())
    }

    async fn pending_count(&self) -> Result<usize> {
        let g = self.items.read().await;
        Ok(g.iter()
            .filter(|r| r.status == ApprovalStatus::Pending)
            .count())
    }

    async fn insert(&self, mut req: ApprovalRequest) -> Result<ApprovalRequest> {
        let mut g = self.items.write().await;
        let id = g.iter().map(|r| r.id).max().unwrap_or(0) + 1;
        req.id = id;
        g.push(req.clone());
        Ok(req)
    }

    async fn transition(
        &self,
        id: u64,
        expected: ApprovalStatus,
        mut updated: ApprovalRequest,
    ) -> Result<ApprovalRequest> {
        let mut g = self.items.write().await;
        let item = g.iter_mut().find(|r| r.id == id).ok_or(Error::NotFound)?;
        if item.status != expected {
            return Err(Error::Conflict);
        }
        updated.id = id;
        *item = updated.clone();
        Ok(updated)
    }
}

#[derive(Clone)]
pub struct ApprovalService {
    store: Arc<dyn ApprovalStore>,
    audit: Arc<dyn AuditStore>,
    metrics: Arc<Metrics>,
    notifier: Option<NotificationDispatcher>,
    work_queue: Option<Arc<dyn WorkQueue>>,
    /// Shared ConfigStore that receives the approval record the worker re-checks
    /// (`dse_jobs::verify_approved_job`) before running an approved job.
    config_store: Option<Arc<dyn ConfigStore>>,
    /// Checkpoints, read for the table's current epoch when checking a Replay's start.
    state_store: Option<Arc<dyn StateStore>>,
    /// Computes the Doris purge preview stored in `params.preview` at submit and approve.
    purge_preview: Option<PurgePreviewService>,
    /// How long a request may stay pending before it can no longer be approved.
    approval_ttl: chrono::Duration,
}

impl ApprovalService {
    pub fn new(
        store: Arc<dyn ApprovalStore>,
        audit: Arc<dyn AuditStore>,
        metrics: Arc<Metrics>,
    ) -> Self {
        Self {
            store,
            audit,
            metrics,
            notifier: None,
            work_queue: None,
            config_store: None,
            state_store: None,
            purge_preview: None,
            approval_ttl: chrono::Duration::days(DEFAULT_APPROVAL_TTL_DAYS),
        }
    }

    pub fn with_notifier(
        store: Arc<dyn ApprovalStore>,
        audit: Arc<dyn AuditStore>,
        metrics: Arc<Metrics>,
        notifier: NotificationDispatcher,
    ) -> Self {
        Self {
            store,
            audit,
            metrics,
            notifier: Some(notifier),
            work_queue: None,
            config_store: None,
            state_store: None,
            purge_preview: None,
            approval_ttl: chrono::Duration::days(DEFAULT_APPROVAL_TTL_DAYS),
        }
    }

    pub fn with_runtime(
        store: Arc<dyn ApprovalStore>,
        audit: Arc<dyn AuditStore>,
        metrics: Arc<Metrics>,
        notifier: NotificationDispatcher,
        work_queue: Arc<dyn WorkQueue>,
    ) -> Self {
        Self {
            store,
            audit,
            metrics,
            notifier: Some(notifier),
            work_queue: Some(work_queue),
            config_store: None,
            state_store: None,
            purge_preview: None,
            approval_ttl: chrono::Duration::days(DEFAULT_APPROVAL_TTL_DAYS),
        }
    }

    pub fn with_work_queue(mut self, work_queue: Arc<dyn WorkQueue>) -> Self {
        self.work_queue = Some(work_queue);
        self
    }

    /// The shared ConfigStore that approval records are written to before enqueue. Required
    /// whenever a work queue is set: an approved job is never enqueued without its record.
    pub fn with_config_store(mut self, config_store: Arc<dyn ConfigStore>) -> Self {
        self.config_store = Some(config_store);
        self
    }

    /// Checkpoint store the current epoch is read from when a Replay's start is checked.
    pub fn with_state_store(mut self, state_store: Arc<dyn StateStore>) -> Self {
        self.state_store = Some(state_store);
        self
    }

    /// Compute the real Doris purge preview when a purge is requested and again when it is
    /// approved (see [`crate::purge_preview`]).
    pub fn with_purge_preview(mut self, svc: PurgePreviewService) -> Self {
        self.purge_preview = Some(svc);
        self
    }

    /// Fill `computed_purge_preview` of a dry-run preview of a Doris purge.
    pub async fn with_computed_purge_preview(
        &self,
        mut preview: ApprovalPreview,
    ) -> Result<ApprovalPreview> {
        if preview.action == DangerousAction::Purge
            && let Some(svc) = &self.purge_preview
            && let Some(p) = svc
                .compute(&preview.target_table, &preview.params, Utc::now(), None)
                .await?
        {
            preview.computed_purge_preview = Some(p.to_value());
        }
        Ok(preview)
    }

    /// Replace `params.preview` of a Doris purge with the preview computed now. No-op for other
    /// actions, non-Doris purge targets, or without a preview service.
    async fn attach_purge_preview(
        &self,
        action: DangerousAction,
        table: &str,
        mut params: Value,
    ) -> Result<Value> {
        let (DangerousAction::Purge, Some(svc)) = (action, &self.purge_preview) else {
            return Ok(params);
        };
        if let Some(p) = svc.compute(table, &params, Utc::now(), None).await?
            && let Some(obj) = params.as_object_mut()
        {
            obj.insert("preview".into(), p.to_value());
        }
        Ok(params)
    }

    /// Recompute the preview of a pending Doris purge at approval, with the cutoff fixed at
    /// submission. Returns the params to approve: the fresh preview replaces the stored one
    /// (never a wider set) and the cutoff is pinned. Refused when the purge would now act on
    /// anything the stored preview did not cover.
    async fn refresh_purge_preview(&self, req: &ApprovalRequest) -> Result<Value> {
        let (DangerousAction::Purge, Some(svc)) = (req.action, &self.purge_preview) else {
            return Ok(req.params.clone());
        };
        let now = Utc::now();
        let stored = stored_preview(&req.params);
        let pinned = stored.as_ref().and_then(|s| s.cutoff);
        let Some(mut fresh) = svc
            .compute(&req.target_table, &req.params, now, pinned)
            .await?
        else {
            return Ok(req.params.clone());
        };
        let stored = stored.ok_or_else(|| {
            Error::InvalidInput(format!(
                "purge approval refused: request {} carries no computed purge preview; the requester must resubmit the request",
                req.id
            ))
        })?;
        check_not_widened(&stored, &fresh)?;
        fresh.submitted = Some(SubmittedPreview {
            computed_at: stored.computed_at,
            partitions: stored.partitions.clone(),
            estimated_rows: stored.estimated_rows,
        });
        let mut params = req.params.clone();
        if let Some(obj) = params.as_object_mut() {
            // Run exactly the cutoff the approver saw, not one re-derived at execution.
            if fresh.method != "dynamic_partition_ttl"
                && !obj.contains_key("before_serial")
                && !obj.contains_key("before_time")
            {
                match stored.cutoff {
                    Some(PurgeCutoff::BeforeSerial(s)) => {
                        obj.insert("before_serial".into(), json!(s));
                    }
                    Some(PurgeCutoff::BeforeTime(t)) => {
                        obj.insert("before_time".into(), json!(t.to_rfc3339()));
                    }
                    _ => {}
                }
            }
            obj.insert("preview".into(), fresh.to_value());
        }
        Ok(params)
    }

    /// How long a request may stay pending (default [`DEFAULT_APPROVAL_TTL_DAYS`] days).
    pub fn with_approval_ttl(mut self, ttl: chrono::Duration) -> Self {
        self.approval_ttl = ttl;
        self
    }

    pub fn approval_ttl(&self) -> chrono::Duration {
        self.approval_ttl
    }

    /// Current epoch of `table` from its checkpoint, if a state store is configured. A store
    /// that cannot be read is an error (the guard fails closed); a table without a checkpoint
    /// is `None`, which the guard compares with every epoch's bound (the strictest check).
    async fn current_epoch(&self, table: &str) -> Result<Option<u32>> {
        let Some(store) = self.state_store.as_ref() else {
            return Ok(None);
        };
        Ok(load_checkpoint_for_guard(store.as_ref(), table)
            .await?
            .and_then(|cp| cp.state.get("epoch").and_then(Value::as_u64))
            .and_then(|e| u32::try_from(e).ok()))
    }

    /// Check a Replay request's start against the purge guard (no-op for other actions or
    /// without a config store).
    async fn check_replay_guard(&self, req: &ApprovalRequest) -> Result<()> {
        if req.action != DangerousAction::Replay {
            return Ok(());
        }
        let Some(ref store) = self.config_store else {
            return Ok(());
        };
        let epoch = self.current_epoch(&req.target_table).await?;
        check_replay_guard_params(store.as_ref(), &req.target_table, &req.params, epoch).await
    }

    async fn deny(
        &self,
        actor: &str,
        role: Role,
        existing: &ApprovalRequest,
        result: &str,
        note: Option<&str>,
    ) -> Result<()> {
        self.audit
            .append(AuditEntry {
                id: 0,
                timestamp: Utc::now(),
                actor: actor.to_string(),
                role,
                action: format!("approval.approve.{}", existing.action.as_str()),
                target: format!("{}#{}", existing.target_table, existing.id),
                before: Some(serde_json::to_value(existing).unwrap_or(Value::Null)),
                after: None,
                result: result.into(),
                emergency: false,
                reason: note.map(str::to_string),
            })
            .await
            .map(|_| ())
    }

    /// Submit an identity-level table edit for two-person approval. `current` is the stored
    /// table (version = optimistic lock); `new` the proposed config. Returns `InvalidInput`
    /// when nothing identity-level changes (the caller can then apply the edit directly).
    pub async fn request_identity_change(
        &self,
        actor: &str,
        role: Role,
        current: &crate::models::Versioned<SyncTableConfig>,
        new: SyncTableConfig,
        reason: &str,
    ) -> Result<ApprovalRequest> {
        let changes = crate::models::identity_changes(&current.item, &new);
        if changes.is_empty() {
            return Err(Error::InvalidInput(
                "no identity-level change; apply the edit directly".into(),
            ));
        }
        let target = new.name.clone();
        let params = json!({
            "table": new,
            "expected_version": current.version,
            "changes": changes,
            "before": current.item,
        });
        self.request(
            actor,
            role,
            DangerousAction::UpdateTableIdentity,
            &target,
            params,
            reason,
        )
        .await
    }

    /// Apply an approved `UpdateTableIdentity` request to the table config (optimistic: the
    /// stored version must still be the one the request was made against).
    async fn apply_identity_change(&self, req: &ApprovalRequest) -> Result<()> {
        let store = self.config_store.as_ref().ok_or_else(|| {
            Error::InvalidInput("approval service has no config store to apply the change".into())
        })?;
        let (table, expected) = parse_identity_params(&req.target_table, &req.params)?;
        let repo = crate::models::ConfigRepo::new(Arc::clone(store));
        let current = repo.get_table(&table.name).await?.ok_or(Error::NotFound)?;
        if current.version != expected {
            return Err(Error::Conflict);
        }
        if current.item.meta_columns != table.meta_columns
            || current.item.meta_columns_version != table.meta_columns_version
        {
            return Err(Error::InvalidInput(
                "meta column changes need the 'dse meta rename' workflow".into(),
            ));
        }
        // GC-02 / GA-C3: a change of where or how the table is read voids its checkpoint. The
        // same write stores a re-initialization marker; the stream stays paused (DSE-016) until
        // a DataInit (or, for a source-only change, a SwitchSource) starts a new epoch.
        // `layout` is identity-level but is not a reinit field: a new raw partition does not
        // move the read position, so the stream keeps running and the next (manually
        // submitted) DataInit re-lays raw out (docs/runbook.md section 2.3.1).
        let changes = crate::models::identity_changes(&current.item, &table);
        let fields = dse_core::identity::ReinitRequired::fields_needing_reinit(&changes);
        let saved = if fields.is_empty() {
            repo.put_table(table, Some(expected)).await?
        } else {
            let marker = dse_core::identity::ReinitRequired {
                state: dse_core::identity::ReinitState::Required,
                fields,
                source: table.source.clone(),
                approval_id: Some(req.id),
                requested_at: Some(Utc::now().to_rfc3339()),
                reset_by_job: None,
                reset_epoch: None,
            };
            repo.put_table_with_reinit(table, expected, marker).await?
        };
        if let Err(e) = repo.ensure_log_retention_schedule(&saved.item, true).await {
            tracing::warn!(table = %saved.item.name, error = %e,
                "approved table change saved, but its log retention schedule was not updated");
        }
        Ok(())
    }

    pub fn replace_notifier(&mut self, notifier: NotificationDispatcher) {
        self.notifier = Some(notifier);
    }

    async fn enqueue_approved_job(&self, req: &ApprovalRequest) -> Result<u64> {
        let existing_record = match &self.config_store {
            Some(store) => dse_jobs::load_approval_record(store.as_ref(), req.id).await?,
            None => None,
        };
        let approved_at = existing_record
            .as_ref()
            .map(|r| r.decided_at)
            .or(req.decided_at)
            .unwrap_or_else(Utc::now);
        let spec = JobSpec::from_approval_at(
            req.id,
            req.action.as_str(),
            &req.target_table,
            &req.params,
            approved_at,
        )?;
        let job_id = approval_job_id(req.id);
        let split = spec.into_split(job_id, job_id)?;
        // Record exactly this job before enqueueing it: the worker refuses an approved job
        // without a matching record (dse_jobs::verify_approved_job).
        let status = match req.status {
            ApprovalStatus::ApprovedExecuted => ApprovalRecordStatus::ApprovedExecuted,
            ApprovalStatus::EmergencyExecuted => ApprovalRecordStatus::EmergencyExecuted,
            other => {
                return Err(Error::InvalidInput(format!(
                    "approval {} is {}, not approved",
                    req.id,
                    other.as_str()
                )));
            }
        };
        match (&self.config_store, &self.work_queue) {
            (Some(store), _) => {
                let record = ApprovalRecord::for_job(
                    &spec,
                    status,
                    req.decided_by.clone().unwrap_or_default(),
                    approved_at,
                )?;
                record_approval(store.as_ref(), &record).await?;
            }
            (None, Some(_)) => {
                return Err(Error::InvalidInput(
                    "approval service has a work queue but no config store for approval records"
                        .into(),
                ));
            }
            (None, None) => {}
        }
        if let Some(ref queue) = self.work_queue {
            match queue.enqueue(split).await {
                Ok(()) | Err(Error::Conflict) => {}
                Err(e) => return Err(e),
            }
        }
        Ok(job_id)
    }

    pub async fn list(&self) -> Result<Vec<ApprovalRequest>> {
        self.store.list().await
    }

    /// Newest-first page of at most `limit` requests older than `before` (keyset pagination).
    pub async fn list_page(
        &self,
        before: Option<u64>,
        limit: usize,
    ) -> Result<Vec<ApprovalRequest>> {
        self.store.list_page(before, limit).await
    }

    pub async fn pending_count(&self) -> Result<usize> {
        self.store.pending_count().await
    }

    /// Build a read-only preview of a dangerous action (e.g. Replay / DataInit / SwitchSource /
    /// Purge) using current table config and checkpoint state before submitting for two-person
    /// approval.
    pub fn build_preview(
        action: DangerousAction,
        target_table: &str,
        params: Value,
        reason: &str,
        table_cfg: Option<&SyncTableConfig>,
        checkpoint: Option<&CheckpointSummary>,
    ) -> Result<ApprovalPreview> {
        let target = target_table.trim();
        let reason_clean = reason.trim();
        if target.is_empty() {
            return Err(Error::InvalidInput("target_table is required".into()));
        }
        if reason_clean.is_empty() {
            return Err(Error::InvalidInput("reason is required".into()));
        }

        let (table_found, bound_source, sync_mode) = match table_cfg {
            Some(c) => (true, Some(c.source.clone()), Some(c.mode.clone())),
            None => (false, None, None),
        };
        let (checkpoint_hw, checkpoint_holes, checkpoint_last_batch) = match checkpoint {
            Some(cp) if cp.has_checkpoint => (
                Some(cp.high_watermark),
                cp.hole_count,
                Some(cp.last_batch_id),
            ),
            _ => (None, 0, None),
        };

        let mut purge_preview: Option<PurgePreviewSummary> = None;
        let impact_summary = match action {
            DangerousAction::Replay => format!(
                "Replay log->raw on {} (hw={}, holes={}, last_batch={}); params={}",
                target,
                checkpoint_hw
                    .map(|v| v.to_string())
                    .unwrap_or_else(|| "-".into()),
                checkpoint_holes,
                checkpoint_last_batch
                    .map(|v| v.to_string())
                    .unwrap_or_else(|| "-".into()),
                params
            ),
            DangerousAction::DataInit => format!(
                "Full shadow rebuild + atomic swap on {} (source={}, mode={})",
                target,
                bound_source.as_deref().unwrap_or("-"),
                sync_mode.as_deref().unwrap_or("-")
            ),
            DangerousAction::SwitchSource => format!(
                "Switch active source binding for {} (current={}); epoch+1 + rewind",
                target,
                bound_source.as_deref().unwrap_or("-")
            ),
            DangerousAction::Purge => {
                let target_layer = match params
                    .get("target")
                    .or_else(|| params.get("layer"))
                    .and_then(Value::as_str)
                {
                    Some(raw) => PurgeTarget::parse(raw)?,
                    None => PurgeTarget::Log,
                };
                let allow_raw_purge = params
                    .get("allow_raw_purge")
                    .and_then(Value::as_bool)
                    .unwrap_or(false);
                if target_layer == PurgeTarget::Raw && !allow_raw_purge {
                    return Err(Error::InvalidInput(format!(
                        "raw purge refused for '{target}': raw table purge defaults to off and requires explicit allow_raw_purge=true"
                    )));
                }
                let default_method = match target_layer {
                    PurgeTarget::Log => "drop_partition",
                    PurgeTarget::Raw => "drop_partition",
                    PurgeTarget::OracleCdc => "auto",
                    PurgeTarget::Backup => "backup_retention",
                };
                let method = params
                    .get("method")
                    .and_then(Value::as_str)
                    .unwrap_or(default_method)
                    .to_string();
                if target_layer == PurgeTarget::Log
                    && method.eq_ignore_ascii_case("dynamic_partition_ttl")
                {
                    return Err(Error::InvalidInput(format!(
                        "dynamic_partition_ttl is forbidden on log table '{target}': log tables use AUTO PARTITION; use drop_partition or truncate_partition instead"
                    )));
                }
                let preview_obj = params.get("preview");
                let partitions: Vec<String> = params
                    .get("partitions")
                    .or_else(|| preview_obj.and_then(|p| p.get("partitions")))
                    .and_then(Value::as_array)
                    .map(|arr| {
                        arr.iter()
                            .filter_map(|v| {
                                v.as_str().map(str::to_string).or_else(|| {
                                    v.get("partition")
                                        .and_then(|p| p.get("name"))
                                        .and_then(Value::as_str)
                                        .map(str::to_string)
                                })
                            })
                            .collect()
                    })
                    .unwrap_or_default();
                let estimated_rows = params
                    .get("estimated_rows")
                    .or_else(|| preview_obj.and_then(|p| p.get("estimated_rows")))
                    .and_then(Value::as_u64);
                let estimated_batches = params
                    .get("estimated_batches")
                    .or_else(|| preview_obj.and_then(|p| p.get("estimated_batches")))
                    .and_then(Value::as_u64);
                let note = if target_layer == PurgeTarget::Raw {
                    Some("raw purge enabled explicitly; Replay/Reconcile guard will block earlier starts".into())
                } else {
                    None
                };
                let summary_text = format!(
                    "Purge target={} method={} on {} (partitions={}, est_rows={}, hw={})",
                    target_layer.as_str(),
                    method,
                    target,
                    if partitions.is_empty() {
                        "-".to_string()
                    } else {
                        partitions.join(",")
                    },
                    estimated_rows
                        .map(|r| r.to_string())
                        .unwrap_or_else(|| "-".into()),
                    checkpoint_hw
                        .map(|v| v.to_string())
                        .unwrap_or_else(|| "-".into()),
                );
                purge_preview = Some(PurgePreviewSummary {
                    target: target_layer,
                    method,
                    partitions,
                    estimated_rows,
                    estimated_batches,
                    allow_raw_purge,
                    note,
                });
                summary_text
            }
            DangerousAction::RenameMetaColumns
                if params.get("target").and_then(Value::as_str) == Some("add_missing") =>
            {
                format!(
                    "Add the missing optional log metadata columns (cdc_rowid) on {} under exclusive write gate (light-schema-change ALTER TABLE ADD COLUMN NULL, no data rewrite; raw and raw_v untouched; append revision, version +1); params={}",
                    target, params
                )
            }
            DangerousAction::UpdateTableIdentity => {
                let changes = params
                    .get("changes")
                    .and_then(Value::as_array)
                    .map(|a| {
                        a.iter()
                            .filter_map(Value::as_str)
                            .collect::<Vec<_>>()
                            .join(",")
                    })
                    .unwrap_or_default();
                format!(
                    "Change identity fields [{changes}] of table {target} (current source={}, mode={}); applied to the table config on approval, takes effect on the next pipeline reload",
                    bound_source.as_deref().unwrap_or("-"),
                    sync_mode.as_deref().unwrap_or("-")
                )
            }
            DangerousAction::RestoreBackup => format!(
                "Swap the retained DataInit/Full backup {target}__shadow back into raw.{target} under the exclusive write gate, then replay the log batches after the batch boundary recorded at the original swap (last_batch={}); refused when the backup is gone or expired, no restore point was recorded, the epoch changed, or the log was purged past the needed point",
                checkpoint_last_batch
                    .map(|v| v.to_string())
                    .unwrap_or_else(|| "-".into()),
            ),
            DangerousAction::RenameMetaColumns => format!(
                "Rename metadata columns on {} under exclusive write gate (ALTER TABLE RENAME COLUMN + recreate raw_v + append revision); params={}",
                target, params
            ),
            DangerousAction::AdjustCheckpoint => {
                validate_adjust_checkpoint_params(table_cfg, &params)?;
                let diff = format_adjust_checkpoint_summary(&params, checkpoint);
                format!(
                    "Adjust checkpoint on {} (epoch={}, last_batch={}): {}",
                    target,
                    checkpoint
                        .filter(|c| c.has_checkpoint)
                        .map(|c| c.epoch.to_string())
                        .unwrap_or_else(|| "-".into()),
                    checkpoint_last_batch
                        .map(|v| v.to_string())
                        .unwrap_or_else(|| "-".into()),
                    diff,
                )
            }
        };

        Ok(ApprovalPreview {
            action,
            target_table: target.to_string(),
            params,
            reason: reason_clean.to_string(),
            table_found,
            bound_source,
            sync_mode,
            checkpoint_hw,
            checkpoint_holes,
            checkpoint_last_batch,
            impact_summary,
            purge_preview,
            computed_purge_preview: None,
            replay_estimate: None,
        })
    }

    /// Submit a new two-person approval request (Operator or Admin).
    pub async fn request(
        &self,
        actor: &str,
        role: Role,
        action: DangerousAction,
        target_table: &str,
        params: Value,
        reason: &str,
    ) -> Result<ApprovalRequest> {
        if !role.can_operate() {
            return Err(Error::InvalidInput(
                "role cannot submit approval requests".into(),
            ));
        }
        let target = target_table.trim();
        let reason_clean = reason.trim();
        if target.is_empty() {
            return Err(Error::InvalidInput("target_table is required".into()));
        }
        if reason_clean.is_empty() {
            return Err(Error::InvalidInput("reason is required".into()));
        }

        if action == DangerousAction::UpdateTableIdentity {
            parse_identity_params(target, &params)?;
        }
        let mut before_audit = None;
        if action == DangerousAction::AdjustCheckpoint {
            let table_cfg = if let Some(ref cfg) = self.config_store {
                cfg.get(&format!("sync_table:{target}"))
                    .await
                    .ok()
                    .flatten()
                    .and_then(|e| serde_json::from_value::<SyncTableConfig>(e.value).ok())
            } else {
                None
            };
            validate_adjust_checkpoint_params(table_cfg.as_ref(), &params)?;
            if let Some(ref st) = self.state_store
                && let Ok(Some(cp)) = st.load(target).await
            {
                before_audit = Some(json!({
                    "checkpoint_token": cp.token,
                    "checkpoint_state": cp.state,
                }));
            }
        }
        let params = self.attach_purge_preview(action, target, params).await?;
        let req = ApprovalRequest {
            id: 0,
            action,
            target_table: target.to_string(),
            params,
            reason: reason_clean.to_string(),
            requested_by: actor.trim().to_string(),
            requested_at: Utc::now(),
            status: ApprovalStatus::Pending,
            decided_by: None,
            decided_at: None,
            decision_note: None,
            emergency: false,
            execution_stub: None,
        };
        self.check_replay_guard(&req).await?;
        let saved = self.store.insert(req).await?;

        // Fail closed: a request whose audit row cannot be written is withdrawn, never left
        // pending for someone to approve.
        if let Err(e) = self
            .audit
            .append(AuditEntry {
                id: 0,
                timestamp: Utc::now(),
                actor: actor.to_string(),
                role,
                action: format!("approval.request.{}", action.as_str()),
                target: format!("{target}#{}", saved.id),
                before: before_audit,
                after: Some(serde_json::to_value(&saved).unwrap_or(Value::Null)),
                result: "ok".into(),
                emergency: false,
                reason: Some(reason_clean.to_string()),
            })
            .await
        {
            let mut withdrawn = saved.clone();
            withdrawn.status = ApprovalStatus::Rejected;
            withdrawn.decision_note = Some("withdrawn: audit append failed".into());
            let _ = self
                .store
                .transition(saved.id, ApprovalStatus::Pending, withdrawn)
                .await;
            return Err(e);
        }

        if let Some(ref notifier) = self.notifier {
            let event = AlertKind::ApprovalPending.render(
                AlertLang::ZhTw,
                &AlertContext {
                    table: Some(saved.target_table.clone()),
                    actor: Some(saved.requested_by.clone()),
                    action: Some(saved.action.as_str().to_string()),
                    approval_id: Some(saved.id),
                    detail: Some(saved.reason.clone()),
                    ..Default::default()
                },
            );
            let reports = notifier.dispatch_alert(&event).await;
            for rep in reports {
                if !rep.ok {
                    tracing::warn!(
                        channel = %rep.channel,
                        approval_id = saved.id,
                        error = rep.error.as_deref().unwrap_or("unknown"),
                        "approval pending alert delivery failed"
                    );
                }
            }
        }
        Ok(saved)
    }

    /// Approve and stub-execute a pending request (Approver or Admin; MUST be a different user).
    pub async fn approve_and_execute(
        &self,
        actor: &str,
        role: Role,
        id: u64,
        note: Option<&str>,
    ) -> Result<ApprovalRequest> {
        if !role.can_approve() {
            return Err(Error::InvalidInput("role cannot approve requests".into()));
        }
        let existing = self.store.get(id).await?.ok_or(Error::NotFound)?;
        if existing.status != ApprovalStatus::Pending {
            return Err(Error::Conflict);
        }
        if canonical_principal(&existing.requested_by) == canonical_principal(actor) {
            self.deny(actor, role, &existing, "denied:self_approval", note)
                .await?;
            return Err(Error::InvalidInput(
                "two-person rule: approver must be a different user than requester".into(),
            ));
        }
        if Utc::now() - existing.requested_at > self.approval_ttl {
            let mut expired = existing.clone();
            expired.status = ApprovalStatus::Expired;
            expired.decided_at = Some(Utc::now());
            self.store
                .transition(id, ApprovalStatus::Pending, expired)
                .await?;
            self.deny(actor, role, &existing, "denied:expired", note)
                .await?;
            return Err(Error::InvalidInput(format!(
                "approval {id} expired: requested at {} and not approved within {} day(s); submit a new request",
                existing.requested_at.to_rfc3339(),
                self.approval_ttl.num_days()
            )));
        }
        // The purge guard may have advanced since the request was made.
        if let Err(e) = self.check_replay_guard(&existing).await {
            self.deny(actor, role, &existing, "denied:replay_guard", note)
                .await?;
            return Err(e);
        }

        // Recompute the Doris purge preview; never approve more than was shown.
        let mut before = serde_json::to_value(&existing).unwrap_or(Value::Null);
        if existing.action == DangerousAction::AdjustCheckpoint
            && let Some(ref st) = self.state_store
            && let Ok(Some(cp)) = st.load(&existing.target_table).await
        {
            before = json!({
                "request": existing,
                "before_checkpoint": {
                    "token": cp.token,
                    "state": cp.state,
                },
            });
        }
        let mut existing = existing;
        match self.refresh_purge_preview(&existing).await {
            Ok(params) => existing.params = params,
            Err(e) => {
                self.deny(actor, role, &existing, "denied:purge_preview", note)
                    .await?;
                return Err(e);
            }
        }

        // Validate job contract before transitioning so invalid params never finalize approval.
        let job_id = approval_job_id(existing.id);
        validate_approval_params(
            existing.id,
            existing.action,
            &existing.target_table,
            &existing.params,
        )?;

        let now = Utc::now();
        let mut next = existing;
        next.status = ApprovalStatus::ApprovedExecuted;
        next.decided_by = Some(actor.to_string());
        next.decided_at = Some(now);
        next.decision_note = note
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(str::to_string);
        next.execution_stub = Some(if next.action == DangerousAction::UpdateTableIdentity {
            format!(
                "applied table identity change for {} (approved by {actor})",
                next.target_table
            )
        } else {
            format!(
                "enqueued job_id={job_id} ({} for {}, approved by {actor})",
                next.action.as_str(),
                next.target_table
            )
        });

        // Audit first (fail closed): if the approval cannot be recorded, the request stays
        // Pending and nothing runs. Do NOT mark ApprovedExecuted until execution/enqueue is
        // confirmed so a transient queue outage or crash never leaves a misleading executed
        // state without enqueued work.
        let is_identity = next.action == DangerousAction::UpdateTableIdentity;
        let audit_job_id = if is_identity {
            Value::Null
        } else {
            json!(job_id)
        };
        self.audit
            .append(AuditEntry {
                id: 0,
                timestamp: now,
                actor: actor.to_string(),
                role,
                action: format!("approval.approve.{}", next.action.as_str()),
                target: format!("{}#{id}", next.target_table),
                before: Some(before),
                after: Some(json!({
                    "job_id": audit_job_id,
                    "request": next,
                })),
                result: "ok".into(),
                emergency: false,
                reason: next.decision_note.clone(),
            })
            .await?;

        // Idempotent on approval_id: deterministic job_id ensures WorkQueue enqueues at most once
        // and ApprovalRecord::same_authorization allows retrying after a transient queue outage
        // without conflicting on a newer decision timestamp.
        let executed = if is_identity {
            self.apply_identity_change(&next).await
        } else {
            self.enqueue_approved_job(&next).await.map(|_| ())
        };
        if let Err(e) = executed {
            self.deny(actor, role, &next, "failed:execute", note)
                .await?;
            return Err(e);
        }

        let updated = self
            .store
            .transition(id, ApprovalStatus::Pending, next)
            .await?;
        Ok(updated)
    }

    /// Reject a pending request (Approver or Admin).
    pub async fn reject(
        &self,
        actor: &str,
        role: Role,
        id: u64,
        note: Option<&str>,
    ) -> Result<ApprovalRequest> {
        if !role.can_approve() {
            return Err(Error::InvalidInput("role cannot reject requests".into()));
        }
        let existing = self.store.get(id).await?.ok_or(Error::NotFound)?;
        if existing.status != ApprovalStatus::Pending {
            return Err(Error::Conflict);
        }
        let before = serde_json::to_value(&existing).unwrap_or(Value::Null);
        let now = Utc::now();
        let mut next = existing;
        next.status = ApprovalStatus::Rejected;
        next.decided_by = Some(actor.to_string());
        next.decided_at = Some(now);
        next.decision_note = note
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(str::to_string);

        let updated = self
            .store
            .transition(id, ApprovalStatus::Pending, next)
            .await?;

        self.audit
            .append(AuditEntry {
                id: 0,
                timestamp: now,
                actor: actor.to_string(),
                role,
                action: format!("approval.reject.{}", updated.action.as_str()),
                target: format!("{}#{id}", updated.target_table),
                before: Some(before),
                after: Some(serde_json::to_value(&updated).unwrap_or(Value::Null)),
                result: "ok".into(),
                emergency: false,
                reason: updated.decision_note.clone(),
            })
            .await?;
        Ok(updated)
    }

    /// Emergency single-person execution (Admin ONLY; requires a reason and an incident id;
    /// flagged in audit, which stores the incident id).
    #[allow(clippy::too_many_arguments)]
    pub async fn emergency_execute(
        &self,
        actor: &str,
        role: Role,
        action: DangerousAction,
        target_table: &str,
        params: Value,
        reason: &str,
        incident_id: &str,
    ) -> Result<ApprovalRequest> {
        if !role.can_admin() {
            return Err(Error::InvalidInput(
                "emergency execution requires admin role".into(),
            ));
        }
        let incident = validate_incident_id(incident_id)?;
        let target = target_table.trim();
        let reason_clean = reason.trim();
        if target.is_empty() {
            return Err(Error::InvalidInput("target_table is required".into()));
        }
        if reason_clean.is_empty() {
            return Err(Error::InvalidInput(
                "emergency execution requires a non-empty reason".into(),
            ));
        }

        // Validate job contract up front before persisting emergency execution.
        validate_approval_params(1, action, target, &params)?;

        let now = Utc::now();
        let req = ApprovalRequest {
            id: 0,
            action,
            target_table: target.to_string(),
            params,
            reason: reason_clean.to_string(),
            requested_by: actor.to_string(),
            requested_at: now,
            status: ApprovalStatus::EmergencyExecuted,
            decided_by: Some(actor.to_string()),
            decided_at: Some(now),
            decision_note: Some(reason_clean.to_string()),
            emergency: true,
            execution_stub: Some(format!(
                "EMERGENCY single-person {} for {} by {} (incident {incident})",
                action.as_str(),
                target,
                actor
            )),
        };
        let saved = self.store.insert(req).await?;
        let is_identity = action == DangerousAction::UpdateTableIdentity;
        let job_id = if is_identity {
            Value::Null
        } else {
            json!(approval_job_id(saved.id))
        };

        // Audit first (fail closed): without the audit row the emergency run is withdrawn.
        if let Err(e) = self
            .audit
            .append(AuditEntry {
                id: 0,
                timestamp: now,
                actor: actor.to_string(),
                role,
                action: format!("approval.emergency.{}", action.as_str()),
                target: format!("{target}#{}", saved.id),
                before: None,
                after: Some(json!({
                    "job_id": job_id,
                    "request": saved,
                    "emergency": true,
                    "incident_id": incident
                })),
                result: "ok".into(),
                emergency: true,
                reason: Some(format!("[{incident}] {reason_clean}")),
            })
            .await
        {
            let mut withdrawn = saved.clone();
            withdrawn.status = ApprovalStatus::Rejected;
            withdrawn.decision_note = Some("withdrawn: audit append failed".into());
            let _ = self
                .store
                .transition(saved.id, ApprovalStatus::EmergencyExecuted, withdrawn)
                .await;
            return Err(e);
        }

        if is_identity {
            self.apply_identity_change(&saved).await?;
        } else {
            self.enqueue_approved_job(&saved).await?;
        }
        self.metrics.inc_emergency_approval();

        Ok(saved)
    }
}

/// Incident id of an emergency execution: 1..=64 visible characters, no whitespace or control
/// characters (it is stored in the audit record and shown in the audit page).
pub(crate) fn validate_incident_id(raw: &str) -> Result<&str> {
    let id = raw.trim();
    if id.is_empty() {
        return Err(Error::InvalidInput(
            "emergency execution requires an incident id".into(),
        ));
    }
    if id.chars().count() > 64 || id.chars().any(|c| c.is_whitespace() || c.is_control()) {
        return Err(Error::InvalidInput(
            "incident id must be at most 64 characters without whitespace".into(),
        ));
    }
    Ok(id)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::audit::InMemoryAuditStore;
    use dse_coord_local::Local;
    use std::time::Duration;

    fn service(local: &Arc<Local>) -> ApprovalService {
        ApprovalService::new(
            Arc::new(InMemoryApprovalStore::new()),
            Arc::new(InMemoryAuditStore::new()),
            Arc::new(Metrics::new()),
        )
        .with_work_queue(Arc::clone(local) as _)
        .with_config_store(Arc::clone(local) as _)
    }

    async fn leased_spec(local: &Local) -> JobSpec {
        let leased = local
            .lease("w", 1, Duration::from_secs(30))
            .await
            .unwrap()
            .pop()
            .expect("an enqueued job");
        JobSpec::from_split(&leased.split).unwrap().unwrap()
    }

    #[tokio::test]
    async fn approved_and_emergency_jobs_are_recorded_before_enqueue_and_verify() {
        let local = Arc::new(Local::default());
        let svc = service(&local);
        let params = json!({"target": "log", "retention_days": 7});
        let req = svc
            .request(
                "oper1",
                Role::Operator,
                DangerousAction::Purge,
                "t",
                params.clone(),
                "free space",
            )
            .await
            .unwrap();
        svc.approve_and_execute("appr1", Role::Approver, req.id, None)
            .await
            .unwrap();
        let spec = leased_spec(&local).await;
        dse_jobs::verify_approved_job(&*local, &spec).await.unwrap();

        svc.emergency_execute(
            "admin1",
            Role::Admin,
            DangerousAction::Purge,
            "t2",
            params,
            "disk full",
            "INC-1",
        )
        .await
        .unwrap();
        let spec = leased_spec(&local).await;
        dse_jobs::verify_approved_job(&*local, &spec).await.unwrap();
    }

    #[test]
    fn incident_id_is_required_and_bounded() {
        assert_eq!(validate_incident_id("  INC-1 ").unwrap(), "INC-1");
        for bad in ["", "   ", "a b", "x\ny", &"i".repeat(65)] {
            assert!(validate_incident_id(bad).is_err(), "{bad:?}");
        }
        assert!(validate_incident_id(&"i".repeat(64)).is_ok());
    }

    #[tokio::test]
    async fn emergency_execute_without_incident_id_is_rejected_and_stores_nothing() {
        let store = Arc::new(InMemoryApprovalStore::new());
        let svc = bare_service(store.clone());
        let r = svc
            .emergency_execute(
                "admin1",
                Role::Admin,
                DangerousAction::Purge,
                "t",
                json!({"target":"log","retention_days":7}),
                "disk full",
                " ",
            )
            .await;
        assert!(matches!(r, Err(Error::InvalidInput(_))));
        assert!(store.list().await.unwrap().is_empty());
    }

    fn bare_service(store: Arc<InMemoryApprovalStore>) -> ApprovalService {
        ApprovalService::new(
            store,
            Arc::new(InMemoryAuditStore::new()),
            Arc::new(Metrics::new()),
        )
    }

    /// A Replay with no start (or one that cannot be parsed) replays everything still in the
    /// log. After a purge that must be refused, both when requested and when approved (a purge
    /// may have run in between).
    #[tokio::test]
    async fn replay_is_checked_against_the_purge_guard_and_bad_starts_are_rejected() {
        let local = Arc::new(Local::default());
        let svc = service(&local);
        let req = svc
            .request(
                "oper1",
                Role::Operator,
                DangerousAction::Replay,
                "t",
                json!({}),
                "fix",
            )
            .await
            .unwrap();
        dse_purge_doris::record_purge_bound(
            &*local,
            "t",
            dse_purge_doris::DorisPurgeLayer::Log,
            dse_purge_doris::LayerPurgeBound {
                purged_before_time: Some("2026-06-01T00:00:00Z".parse().unwrap()),
                ..Default::default()
            },
        )
        .await
        .unwrap();
        let err = svc
            .approve_and_execute("appr1", Role::Approver, req.id, None)
            .await
            .unwrap_err();
        assert!(err.to_string().contains("no start was given"), "{err}");

        for bad in [
            json!({"from_time": "yesterday"}),
            json!({"from_time": 5}),
            json!({"from_serial": "12"}),
            json!({"from_serial": -1}),
        ] {
            assert!(
                matches!(
                    check_replay_guard_params(&*local, "fresh", &bad, None).await,
                    Err(Error::InvalidInput(_))
                ),
                "{bad} must be rejected"
            );
        }
        // No purge recorded for the table: an unbounded replay is fine.
        check_replay_guard_params(&*local, "fresh", &json!({}), None)
            .await
            .unwrap();
    }

    /// A state store that cannot be reached (Doris or S3 down, wrong credentials).
    struct UnreachableStateStore;

    #[async_trait]
    impl StateStore for UnreachableStateStore {
        async fn load(&self, _table: &str) -> Result<Option<dse_core::traits::Checkpoint>> {
            Err(Error::Backend("connection refused".into()))
        }
        async fn save_batch(&self, _updates: &[dse_core::traits::Checkpoint]) -> Result<()> {
            Err(Error::Backend("connection refused".into()))
        }
    }

    /// The Replay guard needs the table's epoch from the state store. When the store cannot be
    /// read the request is refused with an error naming the store, both at submit and at
    /// approval, instead of continuing as if the table had no checkpoint.
    #[tokio::test]
    async fn replay_is_refused_when_the_state_store_cannot_be_read() {
        let local = Arc::new(Local::default());
        let params = json!({"from_serial": 5000});
        let err = service(&local)
            .with_state_store(Arc::new(UnreachableStateStore))
            .request(
                "oper1",
                Role::Operator,
                DangerousAction::Replay,
                "t",
                params.clone(),
                "fix",
            )
            .await
            .unwrap_err();
        let msg = err.to_string();
        assert!(
            msg.contains("state store") && msg.contains("connection refused"),
            "{msg}"
        );

        // Submitted while the store was fine; the store fails before approval.
        let ok = service(&local);
        let req = ok
            .request(
                "oper1",
                Role::Operator,
                DangerousAction::Replay,
                "t",
                params,
                "fix",
            )
            .await
            .unwrap();
        let svc = ApprovalService {
            store: Arc::clone(&ok.store),
            ..service(&local).with_state_store(Arc::new(UnreachableStateStore))
        };
        let err = svc
            .approve_and_execute("appr1", Role::Approver, req.id, None)
            .await
            .unwrap_err();
        assert!(err.to_string().contains("state store"), "{err}");
    }

    /// The requester cannot approve their own request under another spelling of their name.
    #[tokio::test]
    async fn self_approval_is_refused_for_the_same_principal_in_another_spelling() {
        let local = Arc::new(Local::default());
        let svc = service(&local);
        let params = json!({"target": "log", "retention_days": 7});
        for approver in [" alice", "ALICE", "Alice "] {
            let req = svc
                .request(
                    "alice",
                    Role::Admin,
                    DangerousAction::Purge,
                    "t",
                    params.clone(),
                    "x",
                )
                .await
                .unwrap();
            let err = svc
                .approve_and_execute(approver, Role::Admin, req.id, None)
                .await
                .unwrap_err();
            assert!(
                err.to_string().contains("two-person rule"),
                "{approver}: {err}"
            );
        }
    }

    /// A request older than the approval TTL (default 7 days) can no longer be approved.
    #[tokio::test]
    async fn expired_requests_cannot_be_approved() {
        let local = Arc::new(Local::default());
        let store = Arc::new(InMemoryApprovalStore::new());
        let svc = bare_service(Arc::clone(&store))
            .with_work_queue(Arc::clone(&local) as _)
            .with_config_store(Arc::clone(&local) as _);
        let old = store
            .insert(ApprovalRequest {
                id: 0,
                action: DangerousAction::Purge,
                target_table: "t".into(),
                params: json!({"target": "log", "retention_days": 7}),
                reason: "x".into(),
                requested_by: "oper1".into(),
                requested_at: Utc::now() - chrono::Duration::days(8),
                status: ApprovalStatus::Pending,
                decided_by: None,
                decided_at: None,
                decision_note: None,
                emergency: false,
                execution_stub: None,
            })
            .await
            .unwrap();
        let err = svc
            .approve_and_execute("appr1", Role::Approver, old.id, None)
            .await
            .unwrap_err();
        assert!(err.to_string().contains("expired"), "{err}");
        assert_ne!(
            store.get(old.id).await.unwrap().unwrap().status,
            ApprovalStatus::ApprovedExecuted
        );
        assert!(
            local
                .lease("w", 1, Duration::from_secs(30))
                .await
                .unwrap()
                .is_empty()
        );
    }

    /// When the job cannot be enqueued after approval, the request is not left approved without
    /// a job: it goes back to Pending and a later approval succeeds.
    #[tokio::test]
    async fn failed_enqueue_leaves_the_request_pending_and_retryable() {
        let local = Arc::new(Local::default());
        let store = Arc::new(InMemoryApprovalStore::new());
        // A work queue without a config store for approval records: enqueue fails.
        let broken = bare_service(Arc::clone(&store)).with_work_queue(Arc::clone(&local) as _);
        let req = broken
            .request(
                "oper1",
                Role::Operator,
                DangerousAction::Purge,
                "t",
                json!({"target": "log", "retention_days": 7}),
                "x",
            )
            .await
            .unwrap();
        broken
            .approve_and_execute("appr1", Role::Approver, req.id, None)
            .await
            .unwrap_err();
        assert_eq!(
            store.get(req.id).await.unwrap().unwrap().status,
            ApprovalStatus::Pending
        );
        let fixed = bare_service(Arc::clone(&store))
            .with_work_queue(Arc::clone(&local) as _)
            .with_config_store(Arc::clone(&local) as _);
        fixed
            .approve_and_execute("appr1", Role::Approver, req.id, None)
            .await
            .unwrap();
        let spec = leased_spec(&local).await;
        dse_jobs::verify_approved_job(&*local, &spec).await.unwrap();
    }

    /// Audit #6 H3: A transient queue failure AFTER persisting the authorization record must
    /// neither mark the request `ApprovedExecuted` prematurely nor permanently wedge retries
    /// on a differing decision timestamp.
    #[tokio::test]
    async fn transient_queue_failure_after_record_write_is_idempotently_retryable() {
        use dse_core::Split;
        use dse_core::traits::{Lease, LeasedSplit, WorkItemState, WorkQueue};
        use std::sync::atomic::{AtomicBool, Ordering};

        struct FlakyQueue {
            inner: Arc<Local>,
            fail_enqueue: AtomicBool,
            store: Arc<InMemoryApprovalStore>,
            request_id: u64,
            saw_pending_during_enqueue: AtomicBool,
        }

        #[async_trait]
        impl WorkQueue for FlakyQueue {
            async fn enqueue(&self, split: Split) -> Result<()> {
                // Verify ApprovalRequest has NOT been marked ApprovedExecuted before enqueue.
                let st = self.store.get(self.request_id).await?.unwrap().status;
                if st == ApprovalStatus::Pending {
                    self.saw_pending_during_enqueue
                        .store(true, Ordering::SeqCst);
                }
                if self.fail_enqueue.load(Ordering::SeqCst) {
                    return Err(Error::Backend("transient queue outage".into()));
                }
                self.inner.enqueue(split).await
            }
            async fn lease(
                &self,
                worker_id: &str,
                max_items: usize,
                ttl: Duration,
            ) -> Result<Vec<LeasedSplit>> {
                self.inner.lease(worker_id, max_items, ttl).await
            }
            async fn renew(&self, lease: &Lease, ttl: Duration) -> Result<()> {
                WorkQueue::renew(self.inner.as_ref(), lease, ttl).await
            }
            async fn complete(&self, lease: &Lease) -> Result<()> {
                self.inner.complete(lease).await
            }
            async fn fail(&self, lease: &Lease, retryable: bool) -> Result<()> {
                self.inner.fail(lease, retryable).await
            }
            async fn item_state(&self, id: u64) -> Result<Option<WorkItemState>> {
                self.inner.item_state(id).await
            }
        }

        let local = Arc::new(Local::default());
        let store = Arc::new(InMemoryApprovalStore::new());
        let req = bare_service(Arc::clone(&store))
            .request(
                "oper1",
                Role::Operator,
                DangerousAction::Purge,
                "t",
                json!({"target": "log", "retention_days": 7}),
                "cleanup",
            )
            .await
            .unwrap();

        let flaky = Arc::new(FlakyQueue {
            inner: Arc::clone(&local),
            fail_enqueue: AtomicBool::new(true),
            store: Arc::clone(&store),
            request_id: req.id,
            saw_pending_during_enqueue: AtomicBool::new(false),
        });
        let svc = bare_service(Arc::clone(&store))
            .with_work_queue(Arc::clone(&flaky) as _)
            .with_config_store(Arc::clone(&local) as _);

        // First attempt: authorization record is written to ConfigStore, then queue fails.
        let err = svc
            .approve_and_execute("appr1", Role::Approver, req.id, Some("attempt 1"))
            .await
            .unwrap_err();
        assert!(err.to_string().contains("transient queue outage"), "{err}");
        assert!(
            flaky.saw_pending_during_enqueue.load(Ordering::SeqCst),
            "request must remain Pending until enqueue is confirmed"
        );
        assert_eq!(
            store.get(req.id).await.unwrap().unwrap().status,
            ApprovalStatus::Pending
        );

        // Queue recovers; retry with a fresh decision timestamp (and even another approver).
        flaky.fail_enqueue.store(false, Ordering::SeqCst);
        let done = svc
            .approve_and_execute("appr2", Role::Approver, req.id, Some("attempt 2"))
            .await
            .expect("retry after transient queue outage must succeed cleanly");
        assert_eq!(done.status, ApprovalStatus::ApprovedExecuted);
        assert_eq!(
            store.get(req.id).await.unwrap().unwrap().status,
            ApprovalStatus::ApprovedExecuted
        );

        let spec = leased_spec(&local).await;
        dse_jobs::verify_approved_job(&*local, &spec).await.unwrap();
    }
}
