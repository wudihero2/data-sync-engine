//! Approval records the worker re-checks before running an approved job.
//!
//! A [`JobSpec`] carrying an `approval_id` arrives through the `WorkQueue`, and anything that can
//! enqueue could forge one. So the server writes an [`ApprovalRecord`] to the shared
//! [`ConfigStore`] (key `approval:{id}`) **before** it enqueues the approved job, and the worker
//! calls [`verify_approved_job`] before running it. Verification fails closed: a missing record,
//! a status other than approved, or a job that differs from the approved one (action, table or
//! the digest of its typed params) is refused.

use crate::JobSpec;
use chrono::{DateTime, Utc};
use dse_core::traits::ConfigStore;
use dse_core::{Error, Result};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

/// ConfigStore key prefix of approval records.
pub const APPROVAL_RECORD_KEY_PREFIX: &str = "approval:";

/// The ConfigStore key of the record for `approval_id`.
pub fn approval_record_key(approval_id: u64) -> String {
    format!("{APPROVAL_RECORD_KEY_PREFIX}{approval_id}")
}

/// How an approved job was authorised.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ApprovalRecordStatus {
    /// Two-person approval (`ApprovalStatus::ApprovedExecuted`).
    ApprovedExecuted,
    /// Single-person admin emergency execution (`ApprovalStatus::EmergencyExecuted`).
    EmergencyExecuted,
}

/// What the server approved, as the worker sees it.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ApprovalRecord {
    pub approval_id: u64,
    pub status: ApprovalRecordStatus,
    /// [`JobAction::kind_name`](crate::JobAction::kind_name) of the approved job.
    pub action: String,
    pub table: String,
    /// [`job_params_digest`] of the exact job that was enqueued.
    pub params_digest: String,
    pub decided_by: String,
    pub decided_at: DateTime<Utc>,
}

impl ApprovalRecord {
    /// The record for `spec` (which must carry an `approval_id`), exactly as it is enqueued.
    pub fn for_job(
        spec: &JobSpec,
        status: ApprovalRecordStatus,
        decided_by: impl Into<String>,
        decided_at: DateTime<Utc>,
    ) -> Result<Self> {
        let approval_id = spec.approval_id.ok_or_else(|| {
            Error::InvalidInput("an approval record needs a job with an approval_id".into())
        })?;
        Ok(Self {
            approval_id,
            status,
            action: spec.kind_name().to_string(),
            table: spec.table.clone(),
            params_digest: job_params_digest(spec)?,
            decided_by: decided_by.into(),
            decided_at,
        })
    }

    /// Returns `true` if `other` authorizes the exact same approval decision (same approval id,
    /// status, action, table, and params digest). Differences in `decided_at` or `decided_by`
    /// during a retry after a transient queue outage remain idempotent, while any attempt to
    /// change the approved status, action, table, or parameters still conflicts.
    pub fn same_authorization(&self, other: &Self) -> bool {
        self.approval_id == other.approval_id
            && self.status == other.status
            && self.action == other.action
            && self.table == other.table
            && self.params_digest == other.params_digest
    }
}

/// SHA-256 (hex) of the job's table and typed action, as serialized into the split.
pub fn job_params_digest(spec: &JobSpec) -> Result<String> {
    let bytes = serde_json::to_vec(&serde_json::json!({
        "table": spec.table,
        "action": spec.action,
    }))
    .map_err(|e| Error::Backend(format!("failed to serialize job for digest: {e}")))?;
    Ok(Sha256::digest(&bytes)
        .iter()
        .map(|b| format!("{b:02x}"))
        .collect())
}

/// Write `record` (server side, before enqueue). Idempotent for the same record; a different
/// record already stored under the same approval id is a conflict.
pub async fn record_approval(store: &dyn ConfigStore, record: &ApprovalRecord) -> Result<()> {
    let key = approval_record_key(record.approval_id);
    let value = serde_json::to_value(record)
        .map_err(|e| Error::Backend(format!("failed to serialize approval record: {e}")))?;
    match store.put(&key, None, value).await {
        Ok(_) => Ok(()),
        Err(Error::Conflict) => match load_record(store, record.approval_id).await? {
            Some(existing) if existing.same_authorization(record) => Ok(()),
            _ => Err(Error::Conflict),
        },
        Err(e) => Err(e),
    }
}

/// Load an existing [`ApprovalRecord`] for `approval_id`, if one has already been persisted.
pub async fn load_approval_record(
    store: &dyn ConfigStore,
    approval_id: u64,
) -> Result<Option<ApprovalRecord>> {
    load_record(store, approval_id).await
}

async fn load_record(store: &dyn ConfigStore, approval_id: u64) -> Result<Option<ApprovalRecord>> {
    let Some(entry) = store.get(&approval_record_key(approval_id)).await? else {
        return Ok(None);
    };
    serde_json::from_value(entry.value)
        .map(Some)
        .map_err(|e| Error::Backend(format!("invalid approval record {approval_id}: {e}")))
}

/// Worker-side check before running `spec`. Jobs without an `approval_id` (scheduled runs) are
/// not approval-authorised and pass through; every job with one must match its stored record.
pub async fn verify_approved_job(store: &dyn ConfigStore, spec: &JobSpec) -> Result<()> {
    let Some(approval_id) = spec.approval_id else {
        return Ok(());
    };
    let refuse = |why: String| {
        Err(Error::InvalidInput(format!(
            "{} job for table '{}' refused: approval {approval_id} {why}",
            spec.kind_name(),
            spec.table
        )))
    };
    let Some(record) = load_record(store, approval_id).await? else {
        return refuse(
            "has no approval record (not approved, or not recorded by the server)".into(),
        );
    };
    if record.approval_id != approval_id {
        return refuse(format!("record names approval {}", record.approval_id));
    }
    if record.action != spec.kind_name() {
        return refuse(format!("approved action '{}', not this one", record.action));
    }
    if record.table != spec.table {
        return refuse(format!("approved table '{}', not this one", record.table));
    }
    if record.params_digest != job_params_digest(spec)? {
        return refuse("approved different parameters than this job carries".into());
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{JobAction, PurgeParams};
    use dse_coord_local::Local;

    fn purge(table: &str, days: u32) -> JobSpec {
        JobSpec::new(
            table,
            JobAction::Purge(PurgeParams {
                retention_days: Some(days),
                ..PurgeParams::default()
            }),
        )
        .with_approval_id(7)
    }

    fn record(spec: &JobSpec) -> ApprovalRecord {
        ApprovalRecord::for_job(
            spec,
            ApprovalRecordStatus::ApprovedExecuted,
            "appr1",
            "2026-12-19T00:00:00Z".parse().unwrap(),
        )
        .unwrap()
    }

    #[tokio::test]
    async fn verify_fails_closed_and_accepts_only_the_approved_job() {
        let store = Local::default();
        let spec = purge("t", 7);

        // Missing record: refused.
        let err = verify_approved_job(&store, &spec).await.unwrap_err();
        assert!(err.to_string().contains("no approval record"), "{err}");

        record_approval(&store, &record(&spec)).await.unwrap();
        // Idempotent re-record of the same approval (including retry with a newer decided_at).
        record_approval(&store, &record(&spec)).await.unwrap();
        let retry_record = ApprovalRecord::for_job(
            &spec,
            ApprovalRecordStatus::ApprovedExecuted,
            "appr2",
            "2026-12-19T00:05:00Z".parse().unwrap(),
        )
        .unwrap();
        record_approval(&store, &retry_record).await.unwrap();
        verify_approved_job(&store, &spec).await.unwrap();

        // Round trip through a split keeps the digest.
        let split = spec.into_split(1, 1).unwrap();
        let decoded = JobSpec::from_split(&split).unwrap().unwrap();
        verify_approved_job(&store, &decoded).await.unwrap();

        // Changed params, table or action under the same approval id: refused.
        let err = verify_approved_job(&store, &purge("t", 1))
            .await
            .unwrap_err();
        assert!(err.to_string().contains("different parameters"), "{err}");
        let err = verify_approved_job(&store, &purge("other", 7))
            .await
            .unwrap_err();
        assert!(err.to_string().contains("approved table"), "{err}");
        let other_action =
            JobSpec::new("t", JobAction::DataInit(Default::default())).with_approval_id(7);
        let err = verify_approved_job(&store, &other_action)
            .await
            .unwrap_err();
        assert!(err.to_string().contains("approved action"), "{err}");

        // A different record cannot replace the stored one.
        assert!(matches!(
            record_approval(&store, &record(&purge("t", 1))).await,
            Err(Error::Conflict)
        ));

        // Scheduled jobs (no approval id) are not approval-authorised and pass.
        let scheduled = JobSpec::new("t", JobAction::Purge(PurgeParams::default()))
            .with_schedule("nightly", None);
        verify_approved_job(&store, &scheduled).await.unwrap();
    }
}
