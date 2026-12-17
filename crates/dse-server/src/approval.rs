//! Two-person approval workflow for dangerous actions (`DataInit`, `SwitchSource`,
//! `Replay`, `Purge`) plus an admin-only emergency single-person override flagged in audit.

use crate::audit::{AuditEntry, AuditStore};
use crate::auth::Role;
use crate::metrics::Metrics;
use chrono::{DateTime, Utc};
use dse_core::traits::ConfigStore;
use dse_core::{Error, Result};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::sync::Arc;

const APPROVALS_KEY: &str = "approvals:records";

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum DangerousAction {
    DataInit,
    SwitchSource,
    Replay,
    Purge,
}

impl DangerousAction {
    pub fn parse(s: &str) -> Result<Self> {
        match s.trim() {
            "DataInit" | "datainit" => Ok(Self::DataInit),
            "SwitchSource" | "switch_source" => Ok(Self::SwitchSource),
            "Replay" | "replay" => Ok(Self::Replay),
            "Purge" | "purge" => Ok(Self::Purge),
            other => Err(Error::InvalidInput(format!(
                "unsupported dangerous action '{other}'"
            ))),
        }
    }

    pub const fn as_str(self) -> &'static str {
        match self {
            Self::DataInit => "DataInit",
            Self::SwitchSource => "SwitchSource",
            Self::Replay => "Replay",
            Self::Purge => "Purge",
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum ApprovalStatus {
    Pending,
    ApprovedExecuted,
    Rejected,
    EmergencyExecuted,
}

impl ApprovalStatus {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Pending => "pending",
            Self::ApprovedExecuted => "approved_executed",
            Self::Rejected => "rejected",
            Self::EmergencyExecuted => "emergency_executed",
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ApprovalRequest {
    pub id: u64,
    pub action: DangerousAction,
    pub target_table: String,
    pub params: Value,
    pub reason: String,
    pub requested_by: String,
    pub requested_at: DateTime<Utc>,
    pub status: ApprovalStatus,
    pub decided_by: Option<String>,
    pub decided_at: Option<DateTime<Utc>>,
    pub decision_note: Option<String>,
    pub emergency: bool,
    pub execution_stub: Option<String>,
}

#[derive(Clone)]
pub struct ApprovalService {
    config: Arc<dyn ConfigStore>,
    audit: Arc<dyn AuditStore>,
    metrics: Arc<Metrics>,
}

impl ApprovalService {
    pub fn new(
        config: Arc<dyn ConfigStore>,
        audit: Arc<dyn AuditStore>,
        metrics: Arc<Metrics>,
    ) -> Self {
        Self {
            config,
            audit,
            metrics,
        }
    }

    async fn load_all(&self) -> Result<(Option<u64>, Vec<ApprovalRequest>)> {
        match self.config.get(APPROVALS_KEY).await? {
            Some(entry) => {
                let list: Vec<ApprovalRequest> =
                    serde_json::from_value(entry.value).map_err(|e| Error::Backend(e.to_string()))?;
                Ok((Some(entry.version), list))
            }
            None => Ok((None, Vec::new())),
        }
    }

    pub async fn list(&self) -> Result<Vec<ApprovalRequest>> {
        let (_, mut items) = self.load_all().await?;
        items.reverse();
        Ok(items)
    }

    pub async fn pending_count(&self) -> Result<usize> {
        let (_, items) = self.load_all().await?;
        Ok(items
            .iter()
            .filter(|r| r.status == ApprovalStatus::Pending)
            .count())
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
            return Err(Error::InvalidInput("role cannot submit approval requests".into()));
        }
        let target = target_table.trim();
        let reason_clean = reason.trim();
        if target.is_empty() {
            return Err(Error::InvalidInput("target_table is required".into()));
        }
        if reason_clean.is_empty() {
            return Err(Error::InvalidInput("reason is required".into()));
        }

        let (expected, mut list) = self.load_all().await?;
        let id = list.iter().map(|r| r.id).max().unwrap_or(0) + 1;
        let req = ApprovalRequest {
            id,
            action,
            target_table: target.to_string(),
            params,
            reason: reason_clean.to_string(),
            requested_by: actor.to_string(),
            requested_at: Utc::now(),
            status: ApprovalStatus::Pending,
            decided_by: None,
            decided_at: None,
            decision_note: None,
            emergency: false,
            execution_stub: None,
        };
        list.push(req.clone());
        self.config
            .put(
                APPROVALS_KEY,
                expected,
                serde_json::to_value(&list).map_err(|e| Error::Backend(e.to_string()))?,
            )
            .await?;

        self.audit
            .append(AuditEntry {
                id: 0,
                timestamp: Utc::now(),
                actor: actor.to_string(),
                role,
                action: format!("approval.request.{}", action.as_str()),
                target: format!("{target}#{id}"),
                before: None,
                after: Some(serde_json::to_value(&req).unwrap_or(Value::Null)),
                result: "ok".into(),
                emergency: false,
                reason: Some(reason_clean.to_string()),
            })
            .await?;
        Ok(req)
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
        let (expected, mut list) = self.load_all().await?;
        let item = list
            .iter_mut()
            .find(|r| r.id == id)
            .ok_or(Error::NotFound)?;
        if item.status != ApprovalStatus::Pending {
            return Err(Error::Conflict);
        }
        if item.requested_by == actor {
            self.audit
                .append(AuditEntry {
                    id: 0,
                    timestamp: Utc::now(),
                    actor: actor.to_string(),
                    role,
                    action: format!("approval.approve.{}", item.action.as_str()),
                    target: format!("{}#{id}", item.target_table),
                    before: Some(serde_json::to_value(&*item).unwrap_or(Value::Null)),
                    after: None,
                    result: "denied:self_approval".into(),
                    emergency: false,
                    reason: note.map(str::to_string),
                })
                .await?;
            return Err(Error::InvalidInput(
                "two-person rule: approver must be a different user than requester".into(),
            ));
        }

        let before = serde_json::to_value(&*item).unwrap_or(Value::Null);
        let now = Utc::now();
        item.status = ApprovalStatus::ApprovedExecuted;
        item.decided_by = Some(actor.to_string());
        item.decided_at = Some(now);
        item.decision_note = note.map(str::trim).filter(|s| !s.is_empty()).map(str::to_string);
        item.execution_stub = Some(format!(
            "stub: recorded {} for {} (approved by {})",
            item.action.as_str(),
            item.target_table,
            actor
        ));
        let updated = item.clone();

        self.config
            .put(
                APPROVALS_KEY,
                expected,
                serde_json::to_value(&list).map_err(|e| Error::Backend(e.to_string()))?,
            )
            .await?;

        self.audit
            .append(AuditEntry {
                id: 0,
                timestamp: now,
                actor: actor.to_string(),
                role,
                action: format!("approval.approve.{}", updated.action.as_str()),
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
        let (expected, mut list) = self.load_all().await?;
        let item = list
            .iter_mut()
            .find(|r| r.id == id)
            .ok_or(Error::NotFound)?;
        if item.status != ApprovalStatus::Pending {
            return Err(Error::Conflict);
        }
        let before = serde_json::to_value(&*item).unwrap_or(Value::Null);
        let now = Utc::now();
        item.status = ApprovalStatus::Rejected;
        item.decided_by = Some(actor.to_string());
        item.decided_at = Some(now);
        item.decision_note = note.map(str::trim).filter(|s| !s.is_empty()).map(str::to_string);
        let updated = item.clone();

        self.config
            .put(
                APPROVALS_KEY,
                expected,
                serde_json::to_value(&list).map_err(|e| Error::Backend(e.to_string()))?,
            )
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

    /// Emergency single-person execution (Admin ONLY; requires a reason; flagged in audit).
    pub async fn emergency_execute(
        &self,
        actor: &str,
        role: Role,
        action: DangerousAction,
        target_table: &str,
        params: Value,
        reason: &str,
    ) -> Result<ApprovalRequest> {
        if !role.can_admin() {
            return Err(Error::InvalidInput(
                "emergency execution requires admin role".into(),
            ));
        }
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

        let (expected, mut list) = self.load_all().await?;
        let id = list.iter().map(|r| r.id).max().unwrap_or(0) + 1;
        let now = Utc::now();
        let req = ApprovalRequest {
            id,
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
                "stub: EMERGENCY single-person {} for {} by {}",
                action.as_str(),
                target,
                actor
            )),
        };
        list.push(req.clone());

        self.config
            .put(
                APPROVALS_KEY,
                expected,
                serde_json::to_value(&list).map_err(|e| Error::Backend(e.to_string()))?,
            )
            .await?;

        self.metrics.inc_emergency_approval();
        self.audit
            .append(AuditEntry {
                id: 0,
                timestamp: now,
                actor: actor.to_string(),
                role,
                action: format!("approval.emergency.{}", action.as_str()),
                target: format!("{target}#{id}"),
                before: None,
                after: Some(json!({
                    "request": req,
                    "emergency": true
                })),
                result: "ok".into(),
                emergency: true,
                reason: Some(reason_clean.to_string()),
            })
            .await?;

        Ok(req)
    }
}
