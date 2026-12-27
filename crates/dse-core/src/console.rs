//! Console store contracts shared by the server and the store backends: RBAC roles,
//! audit, sessions, API tokens and two-person approvals.
use crate::{Error, Result};
use async_trait::async_trait;
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use serde_json::Value;

/// Console RBAC roles (design section 14).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum Role {
    Viewer,
    Operator,
    Approver,
    Admin,
}

impl Role {
    pub fn parse(s: &str) -> Result<Self> {
        match s.trim().to_ascii_lowercase().as_str() {
            "viewer" => Ok(Self::Viewer),
            "operator" => Ok(Self::Operator),
            "approver" => Ok(Self::Approver),
            "admin" => Ok(Self::Admin),
            other => Err(Error::InvalidInput(format!("unknown role '{other}'"))),
        }
    }

    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Viewer => "viewer",
            Self::Operator => "operator",
            Self::Approver => "approver",
            Self::Admin => "admin",
        }
    }

    pub const fn can_operate(self) -> bool {
        matches!(self, Self::Operator | Self::Admin)
    }

    pub const fn can_approve(self) -> bool {
        matches!(self, Self::Approver | Self::Admin)
    }

    pub const fn can_view_audit(self) -> bool {
        matches!(self, Self::Approver | Self::Admin)
    }

    pub const fn can_admin(self) -> bool {
        matches!(self, Self::Admin)
    }

    /// Return `true` if `self` has at least all permissions of `other`.
    /// Prevents privilege escalation when minting or using scoped API tokens.
    pub const fn dominates(self, other: Self) -> bool {
        matches!(
            (self, other),
            (Self::Admin, _)
                | (Self::Approver, Self::Approver | Self::Viewer)
                | (Self::Operator, Self::Operator | Self::Viewer)
                | (Self::Viewer, Self::Viewer)
        )
    }
}

/// Persistent session storage record (keyed by SHA-256 `token_hash` only).
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SessionRecord {
    pub token_hash: String,
    pub username: String,
    pub csrf_token: String,
    pub expires_at: DateTime<Utc>,
}

/// Session persistence contract (`InMemorySessionStore` in local mode, `PgSessionStore` in pg mode).
#[async_trait]
pub trait SessionStore: Send + Sync {
    async fn put(&self, record: SessionRecord) -> Result<()>;
    /// Return the session for `token_hash` only if it exists and is not expired.
    async fn get(&self, token_hash: &str) -> Result<Option<SessionRecord>>;
    /// Revoke a single session by its `token_hash` (logout).
    async fn delete(&self, token_hash: &str) -> Result<()>;
    /// Revoke all sessions belonging to `username` (user disable).
    async fn delete_for_user(&self, username: &str) -> Result<()>;
    /// Delete up to `batch_limit` expired sessions (`expires_at <= now()`).
    /// Must be safe to invoke concurrently from multiple server pods.
    async fn prune_expired(&self, batch_limit: usize) -> Result<u64>;
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AuditEntry {
    pub id: u64,
    pub timestamp: DateTime<Utc>,
    pub actor: String,
    pub role: Role,
    pub action: String,
    pub target: String,
    pub before: Option<Value>,
    pub after: Option<Value>,
    pub result: String,
    pub emergency: bool,
    pub reason: Option<String>,
}

/// Strictly append-only audit log contract (no update or delete operations).
#[async_trait]
pub trait AuditStore: Send + Sync {
    async fn append(&self, entry: AuditEntry) -> Result<u64>;
    async fn list(&self, limit: usize) -> Result<Vec<AuditEntry>>;
    async fn count(&self) -> Result<u64>;
}

/// Internal persisted record for an API token (hash only, never plaintext).
/// Serialized only by the store backends; the API uses [`ApiTokenView`].
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ApiTokenRecord {
    pub id: u64,
    pub name: String,
    pub token_hash: String,
    pub owner_user: String,
    pub role: Role,
    pub created_by: String,
    pub created_at: DateTime<Utc>,
    pub expires_at: DateTime<Utc>,
    pub last_used_at: Option<DateTime<Utc>>,
    pub revoked_at: Option<DateTime<Utc>>,
}

/// Public metadata view of an API token (never exposes plaintext or hash).
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ApiTokenView {
    pub id: u64,
    pub name: String,
    pub owner_user: String,
    pub role: Role,
    pub created_by: String,
    pub created_at: DateTime<Utc>,
    pub expires_at: DateTime<Utc>,
    pub last_used_at: Option<DateTime<Utc>>,
    pub revoked_at: Option<DateTime<Utc>>,
    pub status: String,
}

impl ApiTokenRecord {
    /// True when the token was minted by its own owner (canonical username comparison).
    /// Only self-minted tokens may submit or approve dangerous actions.
    pub fn is_self_minted(&self) -> bool {
        canonical_principal(&self.created_by) == canonical_principal(&self.owner_user)
    }

    pub fn to_view(&self, now: DateTime<Utc>) -> ApiTokenView {
        let status = if self.revoked_at.is_some() {
            "revoked"
        } else if self.expires_at <= now {
            "expired"
        } else {
            "active"
        };
        ApiTokenView {
            id: self.id,
            name: self.name.clone(),
            owner_user: self.owner_user.clone(),
            role: self.role,
            created_by: self.created_by.clone(),
            created_at: self.created_at,
            expires_at: self.expires_at,
            last_used_at: self.last_used_at,
            revoked_at: self.revoked_at,
            status: status.to_string(),
        }
    }
}

/// Persistence contract for API tokens (`InMemoryApiTokenStore` or `PgApiTokenStore`).
#[async_trait]
pub trait ApiTokenStore: Send + Sync {
    async fn insert(&self, record: ApiTokenRecord) -> Result<ApiTokenRecord>;
    async fn list(&self) -> Result<Vec<ApiTokenRecord>>;
    async fn get_by_id(&self, id: u64) -> Result<Option<ApiTokenRecord>>;
    async fn get_by_hash(&self, token_hash: &str) -> Result<Option<ApiTokenRecord>>;
    async fn touch_last_used(&self, id: u64, used_at: DateTime<Utc>) -> Result<()>;
    async fn revoke(&self, id: u64, revoked_at: DateTime<Utc>) -> Result<ApiTokenRecord>;
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum DangerousAction {
    DataInit,
    SwitchSource,
    Replay,
    Purge,
    RenameMetaColumns,
    /// Swap the retained DataInit/Full backup back under the write gate and replay the log
    /// batches applied after the original swap (runbook 2.1.1).
    RestoreBackup,
    /// Change identity fields (`uk_cols`, `src_table`, `mode`, `source`, ...) of an existing
    /// sync table. Applied to the table config on approval; it is not a worker job.
    UpdateTableIdentity,
    /// Manually adjust a table's checkpoint position (serial `high_watermark`, time-capture
    /// `time_coverage_ms`, or BatchIncr `incr_watermark`, with optional `clear_paused`).
    AdjustCheckpoint,
}

impl DangerousAction {
    pub fn parse(s: &str) -> Result<Self> {
        match s.trim() {
            "DataInit" | "datainit" => Ok(Self::DataInit),
            "SwitchSource" | "switch_source" => Ok(Self::SwitchSource),
            "Replay" | "replay" => Ok(Self::Replay),
            "Purge" | "purge" => Ok(Self::Purge),
            "RenameMetaColumns" | "rename_meta_columns" => Ok(Self::RenameMetaColumns),
            "RestoreBackup" | "restore_backup" => Ok(Self::RestoreBackup),
            "UpdateTableIdentity" | "update_table_identity" => Ok(Self::UpdateTableIdentity),
            "AdjustCheckpoint" | "adjust_checkpoint" => Ok(Self::AdjustCheckpoint),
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
            Self::RenameMetaColumns => "RenameMetaColumns",
            Self::RestoreBackup => "RestoreBackup",
            Self::UpdateTableIdentity => "UpdateTableIdentity",
            Self::AdjustCheckpoint => "AdjustCheckpoint",
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum ApprovalStatus {
    Pending,
    ApprovedExecuted,
    Rejected,
    EmergencyExecuted,
    /// Still pending when the approval TTL ran out; it can no longer be approved.
    Expired,
}

impl ApprovalStatus {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Pending => "pending",
            Self::ApprovedExecuted => "approved_executed",
            Self::Rejected => "rejected",
            Self::EmergencyExecuted => "emergency_executed",
            Self::Expired => "expired",
        }
    }

    pub fn parse(s: &str) -> Result<Self> {
        match s.trim() {
            "pending" => Ok(Self::Pending),
            "approved_executed" => Ok(Self::ApprovedExecuted),
            "rejected" => Ok(Self::Rejected),
            "emergency_executed" => Ok(Self::EmergencyExecuted),
            "expired" => Ok(Self::Expired),
            other => Err(Error::Backend(format!("unknown approval status '{other}'"))),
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

/// Canonical principal id used by the two-person rule: usernames are compared trimmed and
/// ASCII case-insensitively, so `alice`, ` alice` and `ALICE` are one principal.
pub fn canonical_principal(name: &str) -> String {
    name.trim().to_ascii_lowercase()
}

/// Persistent storage contract for two-person approval requests.
#[async_trait]
pub trait ApprovalStore: Send + Sync {
    async fn list(&self) -> Result<Vec<ApprovalRequest>>;
    /// Newest-first page of at most `limit` requests with `id < before` (all when `None`).
    async fn list_page(&self, before: Option<u64>, limit: usize) -> Result<Vec<ApprovalRequest>> {
        Ok(self
            .list()
            .await?
            .into_iter()
            .filter(|r| before.is_none_or(|b| r.id < b))
            .take(limit)
            .collect())
    }
    async fn get(&self, id: u64) -> Result<Option<ApprovalRequest>>;
    async fn pending_count(&self) -> Result<usize>;
    async fn insert(&self, req: ApprovalRequest) -> Result<ApprovalRequest>;
    /// Atomically transition request `id` from `expected` to `updated.status`.
    /// Must return `Error::NotFound` if `id` does not exist or `Error::Conflict` if its status
    /// no longer matches `expected`.
    async fn transition(
        &self,
        id: u64,
        expected: ApprovalStatus,
        updated: ApprovalRequest,
    ) -> Result<ApprovalRequest>;
}
