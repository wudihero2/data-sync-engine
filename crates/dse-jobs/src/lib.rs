//! Serializable, versioned job contracts shared across `dse-server`, `dse-worker`, and `dse-cli`.
//!
//! Deliberately free of engine, Oracle, Doris, and PostgreSQL internals so every layer can
//! construct, validate, enqueue, inspect, and route job specs through `dse_core::Split` and
//! `dse_core::traits::WorkQueue` without coupling to execution implementations.

mod approval;
pub mod cancel;

pub use approval::{
    APPROVAL_RECORD_KEY_PREFIX, ApprovalRecord, ApprovalRecordStatus, approval_record_key,
    job_params_digest, load_approval_record, record_approval, verify_approved_job,
};

pub use cancel::{
    CancelRecord, CancelState, CancelWatcher, clear_cancel, ensure_cancellable, is_cancellable,
    prune_cancel_records, request_cancel, rerun_job,
};

use chrono::{DateTime, Utc};
use dse_core::meta_columns::{MetaColumn, MetaColumnNames};
use dse_core::{Error, Result, Split, SplitPayload};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use sha2::{Digest, Sha256};

/// Current schema version for [`JobSpec`].
pub const JOB_SPEC_VERSION: u32 = 1;

/// Marker placed in [`SplitPayload::Index::column`] when a [`Split`] transports a serialized
/// [`JobSpec`] through [`dse_core::traits::WorkQueue`].
pub const JOB_SPEC_PAYLOAD_MARKER: &str = "__dse_job_spec__";

/// Base ID offset for deterministic, idempotent approval-triggered job IDs.
pub const APPROVAL_JOB_ID_BASE: u64 = 1_000_000_000_000;

/// Compute the deterministic `job_id` / `split_id` for an approved dangerous action so repeated
/// enqueue attempts for the same `approval_id` collide cleanly on `WorkQueue` (at-most-once).
pub fn approval_job_id(approval_id: u64) -> u64 {
    APPROVAL_JOB_ID_BASE.saturating_add(approval_id)
}

/// Compute a deterministic, non-zero `job_id` / `split_id` for a scheduled cron fire instant.
/// Disjoint from [`APPROVAL_JOB_ID_BASE`] (high bit cleared, masked to `[1, 1<<60)`).
pub fn scheduled_job_id(schedule_name: &str, fire_at: DateTime<Utc>) -> u64 {
    let mut hasher = Sha256::new();
    hasher.update(b"dse-scheduled-job-v1:");
    hasher.update(schedule_name.as_bytes());
    hasher.update(b":");
    hasher.update(fire_at.timestamp_nanos_opt().unwrap_or(0).to_le_bytes());
    let digest = hasher.finalize();
    let raw = u64::from_le_bytes(digest[..8].try_into().expect("8 bytes"));
    let masked = raw & ((1u64 << 60) - 1);
    masked.max(1)
}

/// Versioned job contract carried across `dse-server`, `dse-worker`, and `dse-cli`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct JobSpec {
    /// Contract schema version (currently [`JOB_SPEC_VERSION`] = 1).
    pub version: u32,
    /// Target sync table name (or source/scope name for source-level Purge).
    pub table: String,
    /// Approval request ID authorizing this job (required for interactive dangerous actions).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub approval_id: Option<u64>,
    /// Originating schedule name when triggered by the scheduler or `run-now`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub schedule_name: Option<String>,
    /// Scheduled UTC fire instant when triggered by a schedule.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub scheduled_fire_at: Option<DateTime<Utc>>,
    /// Concrete job action and typed parameters.
    pub action: JobAction,
}

/// Concrete action variants covering every operational job in `data-sync-engine`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum JobAction {
    CdcStream(CdcStreamParams),
    BatchIncr(BatchIncrParams),
    Full(FullParams),
    DataInit(DataInitParams),
    SwitchSource(SwitchSourceParams),
    Replay(ReplayParams),
    Reconcile(ReconcileParams),
    Dq(DqParams),
    Purge(PurgeParams),
    RenameMetaColumns(RenameMetaColumnsParams),
    /// Swap the retained DataInit/Full backup back and replay the later log batches.
    RestoreBackup(RestoreBackupParams),
    /// Key reconcile with delete repair of a `batch_incr` table (needs `key_reconcile.enabled`
    /// in the table config, which is identity-level and approved like other such settings).
    KeyReconcile(KeyReconcileParams),
    /// Controlled manual checkpoint position adjustment (requires two-person approval + fencing).
    AdjustCheckpoint(AdjustCheckpointParams),
}

/// Parameters of a controlled manual checkpoint position adjustment (`AdjustCheckpoint`).
/// Exactly one of `high_watermark`, `time_coverage_ms`, or `incr_watermark` must be set.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct AdjustCheckpointParams {
    /// Target high watermark for a serial CDC table (`>= 0`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub high_watermark: Option<i64>,
    /// Target time-capture coverage timestamp in epoch milliseconds (`>= 0`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub time_coverage_ms: Option<i64>,
    /// Target incremental watermark for a `batch_incr` table (integer ms/units or RFC 3339).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub incr_watermark: Option<String>,
    /// Clear `paused_reason` (e.g. DSE-013 / DSE-014) when resuming from the adjusted checkpoint.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub clear_paused: bool,
}

/// Parse a `batch_incr` watermark string: accepts an `i64` (epoch ms or numeric watermark units)
/// or an RFC 3339 timestamp (converted to epoch ms).
pub fn parse_incr_watermark(raw: &str) -> Result<i64> {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return Err(Error::InvalidInput(
            "incr_watermark must not be empty".into(),
        ));
    }
    if let Ok(n) = trimmed.parse::<i64>() {
        return Ok(n);
    }
    if let Ok(dt) = trimmed.parse::<DateTime<Utc>>() {
        return Ok(dt.timestamp_millis());
    }
    Err(Error::InvalidInput(format!(
        "incr_watermark '{trimmed}' must be an integer (epoch ms or numeric units) or an RFC 3339 timestamp"
    )))
}

impl AdjustCheckpointParams {
    pub fn validate(&self) -> Result<()> {
        let count = usize::from(self.high_watermark.is_some())
            + usize::from(self.time_coverage_ms.is_some())
            + usize::from(self.incr_watermark.is_some());
        if count == 0 {
            return Err(Error::InvalidInput(
                "AdjustCheckpoint requires exactly one of high_watermark, time_coverage_ms, or incr_watermark".into(),
            ));
        }
        if count > 1 {
            return Err(Error::InvalidInput(
                "AdjustCheckpoint accepts only one of high_watermark, time_coverage_ms, or incr_watermark at a time".into(),
            ));
        }
        if let Some(hw) = self.high_watermark
            && hw < 0
        {
            return Err(Error::InvalidInput(format!(
                "high_watermark must be >= 0 (got {hw})"
            )));
        }
        if let Some(ms) = self.time_coverage_ms {
            if ms < 0 {
                return Err(Error::InvalidInput(format!(
                    "time_coverage_ms must be >= 0 (got {ms})"
                )));
            }
            if ms.checked_mul(1000).is_none() {
                return Err(Error::InvalidInput(format!(
                    "time_coverage_ms out of range (got {ms})"
                )));
            }
        }
        if let Some(ref wm) = self.incr_watermark {
            parse_incr_watermark(wm)?;
        }
        Ok(())
    }
}

/// RestoreBackup takes no knobs: the backup and its restore point are found by the worker.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct RestoreBackupParams {
    #[serde(default, skip_serializing_if = "Value::is_null")]
    pub extra: Value,
}

/// Parameters of one key reconcile run; the table config holds the settings.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct KeyReconcileParams {
    /// Report only, write nothing (also when the table config allows repairs).
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub dry_run: bool,
}

#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct CdcStreamParams {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub source: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub poll_interval_ms: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub batch_size: Option<u64>,
}

#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct BatchIncrParams {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub seq_column: Option<String>,
    /// Re-read window of a time watermark (default: the worker's `incr_overlap`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub overlap_seconds: Option<u64>,
    /// Re-read window of a numeric watermark, in units of its last digit (value times
    /// `10^scale`), overriding the table's `tuning.incr_overlap_units` (`>= 1`; a numeric
    /// table needs one of the two, see `numeric_incr_overlap`). Ignored for a time watermark.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub overlap_units: Option<u64>,
    /// Start of an explicit window (exclusive), in watermark positions: RFC 3339 or epoch ms
    /// for a time watermark; an integer (value times `10^scale`) for a numeric one.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub lower_bound: Option<Value>,
    /// End of the window (inclusive, same units). Default: the source top of a scheduled round
    /// (`MAX(wm)`, or an open read without a watermark index, for a number; `now - safety` for
    /// a time).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub upper_bound: Option<Value>,
}

#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct FullParams {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub parallelism: Option<u32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub chunk_rows: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub keep_old_hours: Option<u32>,
}

#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct DataInitParams {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub parallelism: Option<u32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub keep_old_hours: Option<u32>,
    #[serde(default, skip_serializing_if = "Value::is_null")]
    pub extra: Value,
}

#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct SwitchSourceParams {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub target_source: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub rewind_minutes: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub mode: Option<String>,
    #[serde(default, skip_serializing_if = "Value::is_null")]
    pub extra: Value,
}

#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct ReplayParams {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub from_batch: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub to_batch: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub from_serial: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub from_time: Option<DateTime<Utc>>,
    /// Last serial of an `oracle_cdc` Replay (inclusive). With it (or with `log_only`) the
    /// Replay re-reads only `from..=to_serial` into new log batches instead of rewinding the
    /// stream; serial tables only.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub to_serial: Option<u64>,
    /// `oracle_cdc` target: write the re-read rows to `log` only, without applying them to
    /// raw (params `target: "log_only"`; default `log_and_apply`).
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub log_only: bool,
    #[serde(default, skip_serializing_if = "Value::is_null")]
    pub extra: Value,
}

#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct ReconcileParams {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub window_minutes: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_keys: Option<u64>,
    /// With `window_minutes`: start at the purged bound instead of refusing a window that
    /// reaches before it (the default daily schedule, when retention is under one day).
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub clamp_to_retention: bool,
}

/// DQ check kinds selectable inside [`DqParams`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum DqCheckKind {
    SourceVsRawCount,
    SourceVsRawFingerprint,
    CdcVsLog,
}

impl DqCheckKind {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::SourceVsRawCount => "source_vs_raw_count",
            Self::SourceVsRawFingerprint => "source_vs_raw_fingerprint",
            Self::CdcVsLog => "cdc_vs_log",
        }
    }
}

#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct DqParams {
    /// Checks to run; empty defaults to `[DqCheckKind::SourceVsRawCount]`.
    #[serde(default)]
    pub checks: Vec<DqCheckKind>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub segments: Option<u32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub sample_limit: Option<usize>,
}

/// Storage layer targeted by a [`JobAction::Purge`] job.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum PurgeTarget {
    #[default]
    Log,
    Raw,
    OracleCdc,
    Backup,
}

impl PurgeTarget {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Log => "log",
            Self::Raw => "raw",
            Self::OracleCdc => "oracle_cdc",
            Self::Backup => "backup",
        }
    }

    pub fn parse(s: &str) -> Result<Self> {
        match s.trim().to_ascii_lowercase().as_str() {
            "log" | "doris_log" => Ok(Self::Log),
            "raw" | "doris_raw" => Ok(Self::Raw),
            "oracle_cdc" | "oracle" | "cdc" => Ok(Self::OracleCdc),
            "backup" | "shadow" | "datainit_backup" => Ok(Self::Backup),
            other => Err(Error::InvalidInput(format!(
                "unsupported purge target '{other}' (expected log, raw, oracle_cdc, or backup)"
            ))),
        }
    }
}

/// Engine-free purge dry-run preview summary displayed in approval flows and CLI output.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct PurgePreviewSummary {
    pub target: PurgeTarget,
    pub method: String,
    #[serde(default)]
    pub partitions: Vec<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub estimated_rows: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub estimated_batches: Option<u64>,
    #[serde(default)]
    pub allow_raw_purge: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub note: Option<String>,
}

#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct PurgeParams {
    #[serde(default)]
    pub target: PurgeTarget,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub before_time: Option<DateTime<Utc>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub before_serial: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub retention_days: Option<u32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub method: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub source: Option<String>,
    /// Raw table purge defaults to off and requires explicit opt-in.
    #[serde(default)]
    pub allow_raw_purge: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub column: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub batch_rows: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_batches: Option<u32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub preview: Option<PurgePreviewSummary>,
    #[serde(default, skip_serializing_if = "Value::is_null")]
    pub extra: Value,
}

/// Rename a table's metadata columns.
///
/// ```json
/// {"expected_version": 1, "target": {"changes": [{"logical_key": "serial_id", "new_name": "dse_sid"}]}}
/// {"expected_version": 1, "target": {"names": {"serial_id": "dse_sid", "seq": "chg_seq"}}}
/// {"expected_version": 1, "target": "add_missing"}
/// ```
///
/// Unknown fields, unknown metadata columns and unknown target kinds are rejected.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RenameMetaColumnsParams {
    /// The table's current metadata names version the request was made against (optimistic
    /// concurrency: refused with a conflict if the table is at another version). The rename
    /// produces `expected_version + 1`.
    pub expected_version: u64,
    pub target: MetaRenameTarget,
}

/// What a metadata rename changes.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case", deny_unknown_fields)]
pub enum MetaRenameTarget {
    /// Rename these columns; the others keep their current names.
    Changes(Vec<MetaColumnRename>),
    /// The complete set of names afterwards (columns not listed use their default name).
    Names(MetaColumnNames),
    /// No rename: add the optional metadata columns (`cdc_rowid`) that the table's log is
    /// missing (a log created before the column existed), under the same gate, approval and
    /// revision rules as a rename. Names stay as they are; the version still advances.
    AddMissing,
}

/// One column to rename.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct MetaColumnRename {
    pub logical_key: MetaColumn,
    pub new_name: String,
}

impl RenameMetaColumnsParams {
    /// The version the rename produces.
    pub fn to_version(&self) -> u64 {
        self.expected_version.saturating_add(1)
    }

    /// The names after the rename, given the table's `current` names (validated).
    pub fn next_names(&self, current: &MetaColumnNames) -> Result<MetaColumnNames> {
        let mut names = match &self.target {
            MetaRenameTarget::Names(n) => n.overrides().clone(),
            MetaRenameTarget::AddMissing => current.overrides().clone(),
            MetaRenameTarget::Changes(changes) => {
                if changes.is_empty() {
                    return Err(Error::InvalidInput("no metadata column to rename".into()));
                }
                let mut names = current.overrides().clone();
                for c in changes {
                    names.insert(c.logical_key, c.new_name.clone());
                }
                names
            }
        };
        names.retain(|c, n| n.as_str() != c.default_name());
        MetaColumnNames::with_overrides(names)
    }
}

impl JobAction {
    pub const fn kind_name(&self) -> &'static str {
        match self {
            Self::CdcStream(_) => "cdc_stream",
            Self::BatchIncr(_) => "batch_incr",
            Self::Full(_) => "full",
            Self::DataInit(_) => "data_init",
            Self::SwitchSource(_) => "switch_source",
            Self::Replay(_) => "replay",
            Self::Reconcile(_) => "reconcile",
            Self::Dq(_) => "dq",
            Self::Purge(_) => "purge",
            Self::RenameMetaColumns(_) => "rename_meta_columns",
            Self::RestoreBackup(_) => "restore_backup",
            Self::KeyReconcile(_) => "key_reconcile",
            Self::AdjustCheckpoint(_) => "adjust_checkpoint",
        }
    }

    /// Whether this action requires an approval ID when triggered interactively.
    pub const fn requires_approval(&self) -> bool {
        matches!(
            self,
            Self::DataInit(_)
                | Self::SwitchSource(_)
                | Self::Replay(_)
                | Self::Purge(_)
                | Self::RenameMetaColumns(_)
                | Self::RestoreBackup(_)
                | Self::AdjustCheckpoint(_)
        )
    }
}

impl JobSpec {
    pub fn new(table: impl Into<String>, action: JobAction) -> Self {
        Self {
            version: JOB_SPEC_VERSION,
            table: table.into(),
            approval_id: None,
            schedule_name: None,
            scheduled_fire_at: None,
            action,
        }
    }

    pub fn with_approval_id(mut self, approval_id: u64) -> Self {
        self.approval_id = Some(approval_id);
        self
    }

    pub fn with_schedule(
        mut self,
        schedule_name: impl Into<String>,
        fire_at: Option<DateTime<Utc>>,
    ) -> Self {
        self.schedule_name = Some(schedule_name.into());
        self.scheduled_fire_at = fire_at;
        self
    }

    pub fn kind_name(&self) -> &'static str {
        self.action.kind_name()
    }

    /// Validate version, non-empty table, and approval authorization requirements.
    pub fn validate(&self) -> Result<()> {
        if self.version != JOB_SPEC_VERSION {
            return Err(Error::InvalidInput(format!(
                "unsupported JobSpec version {} (expected {})",
                self.version, JOB_SPEC_VERSION
            )));
        }
        if self.table.trim().is_empty() {
            return Err(Error::InvalidInput(
                "JobSpec table must not be empty".into(),
            ));
        }
        match &self.action {
            JobAction::DataInit(_)
            | JobAction::SwitchSource(_)
            | JobAction::Replay(_)
            | JobAction::RenameMetaColumns(_)
            | JobAction::RestoreBackup(_) => {
                if self.approval_id.is_none() {
                    return Err(Error::InvalidInput(format!(
                        "job action '{}' requires an approval_id",
                        self.action.kind_name()
                    )));
                }
            }
            JobAction::AdjustCheckpoint(p) => {
                if self.approval_id.is_none() {
                    return Err(Error::InvalidInput(format!(
                        "job action '{}' requires an approval_id",
                        self.action.kind_name()
                    )));
                }
                p.validate()?;
            }
            JobAction::Purge(p) => {
                if self.approval_id.is_none() && self.schedule_name.is_none() {
                    return Err(Error::InvalidInput(
                        "purge job requires either an approval_id or an authorized schedule_name"
                            .into(),
                    ));
                }
                if p.target == PurgeTarget::Raw && !p.allow_raw_purge {
                    return Err(Error::InvalidInput(
                        "raw purge defaults to off and requires explicit allow_raw_purge=true"
                            .into(),
                    ));
                }
                if p.target == PurgeTarget::Log
                    && p.method
                        .as_deref()
                        .is_some_and(|m| m.eq_ignore_ascii_case("dynamic_partition_ttl"))
                {
                    return Err(Error::InvalidInput(
                        "dynamic_partition_ttl is forbidden on log tables (log uses AUTO PARTITION); use drop_partition or truncate_partition".into(),
                    ));
                }
            }
            JobAction::CdcStream(_)
            | JobAction::BatchIncr(_)
            | JobAction::Full(_)
            | JobAction::Reconcile(_)
            | JobAction::Dq(_)
            | JobAction::KeyReconcile(_) => {}
        }
        Ok(())
    }

    /// Build a [`JobSpec`] for a scheduled or manual `run-now` execution.
    pub fn from_schedule(
        schedule_name: &str,
        table: &str,
        job_kind: &str,
        fire_at: Option<DateTime<Utc>>,
    ) -> Result<Self> {
        let action = match job_kind.trim().to_ascii_lowercase().as_str() {
            "cdc_stream" | "cdc" => JobAction::CdcStream(CdcStreamParams::default()),
            "batch_incr" => JobAction::BatchIncr(BatchIncrParams::default()),
            "full" | "batch_full" => JobAction::Full(FullParams::default()),
            "reconcile" => JobAction::Reconcile(ReconcileParams::default()),
            "dq" => JobAction::Dq(DqParams {
                checks: vec![DqCheckKind::SourceVsRawCount],
                segments: None,
                sample_limit: None,
            }),
            "purge" => JobAction::Purge(PurgeParams::default()),
            "key_reconcile" => JobAction::KeyReconcile(KeyReconcileParams::default()),
            other => {
                return Err(Error::InvalidInput(format!(
                    "unsupported scheduled job_kind '{other}'"
                )));
            }
        };
        let spec = Self::new(table, action).with_schedule(schedule_name, fire_at);
        spec.validate()?;
        Ok(spec)
    }

    /// Build a validated [`JobSpec`] from an approved dangerous action and its JSON params.
    ///
    /// A Purge `retention_days` without an explicit `before_time`/`before_serial` is resolved to a
    /// fixed `before_time` here, at approval time, so the cutoff never moves forward between
    /// approval and execution.
    pub fn from_approval(
        approval_id: u64,
        action_name: &str,
        target_table: &str,
        params: &Value,
    ) -> Result<Self> {
        Self::from_approval_at(approval_id, action_name, target_table, params, Utc::now())
    }

    /// [`Self::from_approval`] with an explicit approval time.
    pub fn from_approval_at(
        approval_id: u64,
        action_name: &str,
        target_table: &str,
        params: &Value,
        approved_at: DateTime<Utc>,
    ) -> Result<Self> {
        let p = ApprovalParams(params);
        let action = match action_name.trim() {
            "DataInit" | "data_init" | "datainit" => JobAction::DataInit(DataInitParams {
                parallelism: match p.u32("parallelism")? {
                    Some(v) => Some(v),
                    None => p.u32("chunks")?,
                },
                keep_old_hours: p.u32("keep_old_hours")?,
                extra: params.clone(),
            }),
            "SwitchSource" | "switch_source" => JobAction::SwitchSource(SwitchSourceParams {
                target_source: match p.string("target_source")? {
                    Some(v) => Some(v),
                    None => p.string("to")?,
                },
                rewind_minutes: p.u64("rewind_minutes")?,
                mode: p.string("mode")?,
                extra: params.clone(),
            }),
            "Replay" | "replay" => JobAction::Replay(ReplayParams {
                from_batch: p.u64("from_batch")?,
                to_batch: p.u64("to_batch")?,
                from_serial: p.u64("from_serial")?,
                from_time: p.time("from_time")?,
                to_serial: p.u64("to_serial")?,
                log_only: match p.string("target")?.as_deref() {
                    None | Some("log_and_apply") => false,
                    Some("log_only") => true,
                    Some(other) => {
                        return Err(Error::InvalidInput(format!(
                            "replay target must be log_and_apply or log_only (got {other})"
                        )));
                    }
                },
                extra: params.clone(),
            }),
            "Purge" | "purge" => {
                let target = match p.string("target")? {
                    Some(raw) => PurgeTarget::parse(&raw)?,
                    None => match p.string("layer")? {
                        Some(raw) => PurgeTarget::parse(&raw)?,
                        None => PurgeTarget::Log,
                    },
                };
                // `preview` stays lenient: approval requests may carry the full Doris preview
                // (partitions as objects), which is informational and not a purge bound.
                let preview = p
                    .present("preview")
                    .and_then(|v| serde_json::from_value::<PurgePreviewSummary>(v.clone()).ok());
                let before_serial = p.u64("before_serial")?;
                let retention_days = p.u32("retention_days")?;
                let before_time = match (p.time("before_time")?, before_serial, retention_days) {
                    (Some(t), _, _) => Some(t),
                    (None, None, Some(days)) => Some(
                        approved_at
                            .checked_sub_signed(chrono::Duration::days(i64::from(days)))
                            .ok_or(Error::Overflow)?,
                    ),
                    _ => None,
                };
                require_purge_cutoff(target, before_time, before_serial)?;
                JobAction::Purge(PurgeParams {
                    target,
                    before_time,
                    before_serial,
                    retention_days,
                    method: p.string("method")?,
                    source: p.string("source")?,
                    allow_raw_purge: p.bool("allow_raw_purge")?.unwrap_or(false),
                    column: p.string("column")?,
                    batch_rows: p.u64("batch_rows")?,
                    max_batches: p.u32("max_batches")?,
                    preview,
                    extra: params.clone(),
                })
            }
            "RenameMetaColumns" | "rename_meta_columns" => {
                JobAction::RenameMetaColumns(serde_json::from_value(params.clone()).map_err(
                    |e| Error::InvalidInput(format!("bad RenameMetaColumns params: {e}")),
                )?)
            }
            "RestoreBackup" | "restore_backup" => JobAction::RestoreBackup(RestoreBackupParams {
                extra: params.clone(),
            }),
            "AdjustCheckpoint" | "adjust_checkpoint" => {
                let adj: AdjustCheckpointParams =
                    serde_json::from_value(params.clone()).map_err(|e| {
                        Error::InvalidInput(format!("bad AdjustCheckpoint params: {e}"))
                    })?;
                adj.validate()?;
                JobAction::AdjustCheckpoint(adj)
            }
            other => {
                return Err(Error::InvalidInput(format!(
                    "unsupported approval action '{other}'"
                )));
            }
        };
        let spec = Self::new(target_table, action).with_approval_id(approval_id);
        spec.validate()?;
        Ok(spec)
    }

    /// Encode this validated [`JobSpec`] into a [`Split`] suitable for `WorkQueue::enqueue`.
    pub fn into_split(&self, split_id: u64, job_id: u64) -> Result<Split> {
        self.validate()?;
        let val = serde_json::to_value(self)
            .map_err(|e| Error::Backend(format!("failed to serialize JobSpec: {e}")))?;
        Ok(Split {
            id: split_id,
            job_id,
            table: self.table.clone(),
            partition: Some(self.kind_name().to_string()),
            payload: SplitPayload::Index {
                column: JOB_SPEC_PAYLOAD_MARKER.to_string(),
                lower: Some(val),
                upper: None,
            },
            estimated_rows: None,
        })
    }

    /// Attempt to decode a [`JobSpec`] from a [`Split`]. Returns `None` for normal data splits
    /// (RowId / Serial / Holes / Watermark / non-marker Index splits).
    pub fn from_split(split: &Split) -> Option<Result<Self>> {
        match &split.payload {
            SplitPayload::Index {
                column,
                lower: Some(val),
                upper: None,
            } if column == JOB_SPEC_PAYLOAD_MARKER => {
                let res = serde_json::from_value::<Self>(val.clone())
                    .map_err(|e| Error::InvalidInput(format!("invalid JobSpec payload: {e}")))
                    .and_then(|spec| {
                        spec.validate()?;
                        Ok(spec)
                    });
                Some(res)
            }
            _ => None,
        }
    }
}

/// Strict reader for typed approval params: an absent or `null` key is `None`, but a key that is
/// present with the wrong type or an unparseable value is an error, so a malformed bound can never
/// silently turn into "no bound" (an unbounded replay or a purge without the approved cutoff).
struct ApprovalParams<'a>(&'a Value);

impl<'a> ApprovalParams<'a> {
    fn present(&self, key: &str) -> Option<&'a Value> {
        self.0.get(key).filter(|v| !v.is_null())
    }

    fn invalid(key: &str, expected: &str, v: &Value) -> Error {
        Error::InvalidInput(format!(
            "approval param '{key}' must be {expected}, got {v}"
        ))
    }

    fn u64(&self, key: &str) -> Result<Option<u64>> {
        self.present(key)
            .map(|v| {
                v.as_u64()
                    .ok_or_else(|| Self::invalid(key, "a non-negative integer", v))
            })
            .transpose()
    }

    fn u32(&self, key: &str) -> Result<Option<u32>> {
        self.present(key)
            .map(|v| {
                v.as_u64()
                    .and_then(|n| u32::try_from(n).ok())
                    .ok_or_else(|| Self::invalid(key, "a non-negative 32-bit integer", v))
            })
            .transpose()
    }

    fn bool(&self, key: &str) -> Result<Option<bool>> {
        self.present(key)
            .map(|v| {
                v.as_bool()
                    .ok_or_else(|| Self::invalid(key, "a boolean", v))
            })
            .transpose()
    }

    fn string(&self, key: &str) -> Result<Option<String>> {
        self.present(key)
            .map(|v| {
                v.as_str()
                    .map(str::to_string)
                    .ok_or_else(|| Self::invalid(key, "a string", v))
            })
            .transpose()
    }

    fn time(&self, key: &str) -> Result<Option<DateTime<Utc>>> {
        self.present(key)
            .map(|v| {
                v.as_str()
                    .and_then(|s| s.parse::<DateTime<Utc>>().ok())
                    .ok_or_else(|| Self::invalid(key, "an RFC 3339 timestamp", v))
            })
            .transpose()
    }
}

/// Submit-time check (G17): a Purge of the Oracle CDC table or the Doris log needs a fixed
/// cutoff (`before_time`, or `retention_days` which is resolved to `before_time` at approval
/// time; the log also accepts `before_serial`). Without it
/// the executor would refuse the approved job later, after two people already signed off.
fn require_purge_cutoff(
    target: PurgeTarget,
    before_time: Option<DateTime<Utc>>,
    before_serial: Option<u64>,
) -> Result<()> {
    match target {
        PurgeTarget::OracleCdc if before_time.is_none() => Err(Error::InvalidInput(
            "Purge of oracle_cdc needs a cutoff: set before_time (RFC 3339, e.g. \"2026-11-01T00:00:00Z\") or retention_days"
                .into(),
        )),
        PurgeTarget::Log
            if before_time.is_none() && before_serial.is_none() =>
        {
            Err(Error::InvalidInput(
                "Purge of log needs a cutoff: set before_time (RFC 3339), before_serial or retention_days"
                    .into(),
            ))
        }
        _ => Ok(()),
    }
}

#[cfg(test)]
mod tests {
    #[test]
    fn purge_submit_requires_a_cutoff_for_oracle_cdc_and_log() {
        let bad = [
            json!({"layer": "oracle_cdc", "before_date": "2026-11-01", "method": "truncate_partition"}),
            json!({"layer": "oracle_cdc"}),
            json!({"layer": "oracle_cdc", "before_serial": 5}),
            json!({"target": "log"}),
            json!({}),
            json!({"target": "log", "method": "range_partition"}),
        ];
        for p in bad {
            let e = JobSpec::from_approval(1, "Purge", "t", &p).expect_err(&p.to_string());
            assert!(e.to_string().contains("cutoff"), "{e}");
        }
        let ok = [
            json!({"layer": "oracle_cdc", "before_time": "2026-11-01T00:00:00Z", "method": "truncate_partition"}),
            json!({"layer": "oracle_cdc", "retention_days": 30}),
            json!({"target": "log", "before_serial": 5}),
            json!({"target": "raw", "allow_raw_purge": true}),
        ];
        for p in ok {
            if let Err(e) = JobSpec::from_approval(1, "Purge", "t", &p) {
                panic!("{p}: {e}");
            }
        }
    }

    #[test]
    fn add_missing_keeps_names_and_round_trips() {
        let p: RenameMetaColumnsParams =
            serde_json::from_str(r#"{"expected_version":3,"target":"add_missing"}"#).unwrap();
        assert_eq!(p.target, MetaRenameTarget::AddMissing);
        assert_eq!(p.to_version(), 4);
        let cur = MetaColumnNames::with_overrides([(MetaColumn::Seq, "my_seq")]).unwrap();
        assert_eq!(p.next_names(&cur).unwrap(), cur);
        assert_eq!(
            serde_json::to_value(&p).unwrap(),
            serde_json::json!({"expected_version":3,"target":"add_missing"})
        );
    }

    use super::*;
    use serde_json::json;

    #[test]
    fn rename_params_round_trip_and_reject_unknown_fields() {
        let changes = json!({
            "expected_version": 3,
            "target": {"changes": [
                {"logical_key": "serial_id", "new_name": "dse_sid"},
                {"logical_key": "seq", "new_name": "__seq"}
            ]}
        });
        let p: RenameMetaColumnsParams = serde_json::from_value(changes.clone()).unwrap();
        assert_eq!(p.expected_version, 3);
        assert_eq!(p.to_version(), 4);
        assert_eq!(serde_json::to_value(&p).unwrap(), changes);
        let names = json!({"expected_version": 1, "target": {"names": {"seq": "chg_seq"}}});
        let p: RenameMetaColumnsParams = serde_json::from_value(names.clone()).unwrap();
        assert_eq!(serde_json::to_value(&p).unwrap(), names);
        let spec = JobSpec::new("lot_hist", JobAction::RenameMetaColumns(p));
        let back: JobSpec = serde_json::from_str(&serde_json::to_string(&spec).unwrap()).unwrap();
        assert_eq!(back, spec);

        for bad in [
            // unknown top-level field, and the old ad hoc shape
            json!({"expected_version": 1, "target": {"names": {}}, "to_version": 2}),
            json!({"from_version": 1, "changes": [{"key": "seq", "to": "x"}]}),
            // unknown field in a change, unknown column, unknown target kind
            json!({"expected_version": 1, "target": {"changes": [
                {"logical_key": "seq", "new_name": "x", "old_name": "__seq"}]}}),
            json!({"expected_version": 1, "target": {"changes": [
                {"logical_key": "nope", "new_name": "x"}]}}),
            json!({"expected_version": 1, "target": {"overrides": {"seq": "x"}}}),
            json!({"expected_version": 1, "target": {"names": {"nope": "x"}}}),
            // the version is required
            json!({"target": {"names": {"seq": "x"}}}),
        ] {
            assert!(
                serde_json::from_value::<RenameMetaColumnsParams>(bad.clone()).is_err(),
                "{bad}"
            );
            assert!(JobSpec::from_approval(1, "RenameMetaColumns", "t", &bad).is_err());
        }
        let ok = JobSpec::from_approval(1, "RenameMetaColumns", "t", &changes).unwrap();
        assert!(matches!(ok.action, JobAction::RenameMetaColumns(p) if p.expected_version == 3));
    }

    /// RestoreBackup comes only from an approval and is refused without one.
    #[test]
    fn restore_backup_needs_an_approval() {
        for name in ["RestoreBackup", "restore_backup"] {
            let spec = JobSpec::from_approval(9, name, "t", &json!({})).unwrap();
            assert!(matches!(spec.action, JobAction::RestoreBackup(_)));
            assert_eq!(spec.approval_id, Some(9));
            assert_eq!(spec.action.kind_name(), "restore_backup");
            spec.validate().unwrap();
        }
        let bare = JobSpec::new("t", JobAction::RestoreBackup(Default::default()));
        assert!(bare.validate().is_err());
    }

    #[test]
    fn rename_next_names_overlay_changes_and_replace_with_names() {
        let current = MetaColumnNames::with_overrides([(MetaColumn::Seq, "chg_seq")]).unwrap();
        let change = |k, n: &str| RenameMetaColumnsParams {
            expected_version: 2,
            target: MetaRenameTarget::Changes(vec![MetaColumnRename {
                logical_key: k,
                new_name: n.into(),
            }]),
        };
        let next = change(MetaColumn::SerialId, "dse_sid")
            .next_names(&current)
            .unwrap();
        assert_eq!(
            next.overrides().clone(),
            [
                (MetaColumn::SerialId, "dse_sid".to_string()),
                (MetaColumn::Seq, "chg_seq".to_string())
            ]
            .into()
        );
        // Back to the default name drops the override.
        let next = change(MetaColumn::Seq, MetaColumn::Seq.default_name())
            .next_names(&current)
            .unwrap();
        assert!(next.overrides().is_empty());
        // A full target replaces the current names.
        let full = RenameMetaColumnsParams {
            expected_version: 2,
            target: MetaRenameTarget::Names(
                MetaColumnNames::with_overrides([(MetaColumn::SerialId, "sid")]).unwrap(),
            ),
        };
        assert_eq!(
            full.next_names(&current).unwrap().overrides().clone(),
            [(MetaColumn::SerialId, "sid".to_string())].into()
        );
        // Invalid identifiers and empty change lists are refused.
        assert!(
            change(MetaColumn::Seq, "bad name")
                .next_names(&current)
                .is_err()
        );
        let empty = RenameMetaColumnsParams {
            expected_version: 2,
            target: MetaRenameTarget::Changes(vec![]),
        };
        assert!(empty.next_names(&current).is_err());
    }

    #[test]
    fn serde_and_split_round_trip_for_every_job_action() {
        let now: DateTime<Utc> = "2026-12-18T00:00:00Z".parse().unwrap();
        let specs = vec![
            JobSpec::new(
                "lot_hist",
                JobAction::CdcStream(CdcStreamParams {
                    source: Some("ora_mfga".into()),
                    poll_interval_ms: Some(500),
                    batch_size: Some(2000),
                }),
            ),
            JobSpec::new(
                "orders_incr",
                JobAction::BatchIncr(BatchIncrParams {
                    seq_column: Some("UPDATED_AT".into()),
                    overlap_seconds: Some(300),
                    overlap_units: None,
                    lower_bound: Some(json!("2026-12-17T00:00:00Z")),
                    upper_bound: None,
                }),
            )
            .with_schedule("incr_15m", Some(now)),
            JobSpec::new(
                "dim_product",
                JobAction::Full(FullParams {
                    parallelism: Some(8),
                    chunk_rows: Some(100_000),
                    keep_old_hours: Some(24),
                }),
            )
            .with_schedule("nightly_full", Some(now)),
            JobSpec::new(
                "lot_hist",
                JobAction::DataInit(DataInitParams {
                    parallelism: Some(16),
                    keep_old_hours: Some(48),
                    extra: json!({"chunks": 16}),
                }),
            )
            .with_approval_id(10),
            JobSpec::new(
                "lot_hist",
                JobAction::SwitchSource(SwitchSourceParams {
                    target_source: Some("ora_mfgb".into()),
                    rewind_minutes: Some(10),
                    mode: Some("light".into()),
                    extra: json!({}),
                }),
            )
            .with_approval_id(11),
            JobSpec::new(
                "lot_hist",
                JobAction::Replay(ReplayParams {
                    from_batch: Some(100),
                    to_batch: Some(200),
                    from_serial: None,
                    from_time: None,
                    extra: json!({}),
                    log_only: false,
                    to_serial: None,
                }),
            )
            .with_approval_id(12),
            JobSpec::new(
                "lot_hist",
                JobAction::Reconcile(ReconcileParams {
                    window_minutes: Some(60),
                    max_keys: Some(10_000),
                    clamp_to_retention: false,
                }),
            )
            .with_schedule("reconcile_5m", Some(now)),
            JobSpec::new(
                "lot_hist",
                JobAction::Dq(DqParams {
                    checks: vec![
                        DqCheckKind::SourceVsRawCount,
                        DqCheckKind::SourceVsRawFingerprint,
                        DqCheckKind::CdcVsLog,
                    ],
                    segments: Some(16),
                    sample_limit: Some(50),
                }),
            )
            .with_schedule("dq_hourly", Some(now)),
            JobSpec::new(
                "lot_hist",
                JobAction::Purge(PurgeParams {
                    target: PurgeTarget::Log,
                    before_time: Some(now),
                    before_serial: None,
                    retention_days: Some(30),
                    method: Some("drop_partition".into()),
                    source: None,
                    allow_raw_purge: false,
                    column: None,
                    batch_rows: None,
                    max_batches: None,
                    preview: Some(PurgePreviewSummary {
                        target: PurgeTarget::Log,
                        method: "drop_partition".into(),
                        partitions: vec!["p20260101".into()],
                        estimated_rows: Some(420),
                        estimated_batches: None,
                        allow_raw_purge: false,
                        note: None,
                    }),
                    extra: json!({}),
                }),
            )
            .with_approval_id(13),
            JobSpec::new(
                "lot_hist",
                JobAction::Purge(PurgeParams {
                    target: PurgeTarget::Raw,
                    before_time: Some(now),
                    before_serial: None,
                    retention_days: Some(365),
                    method: Some("drop_partition".into()),
                    source: None,
                    allow_raw_purge: true,
                    column: None,
                    batch_rows: None,
                    max_batches: None,
                    preview: None,
                    extra: json!({}),
                }),
            )
            .with_approval_id(14),
            JobSpec::new(
                "ora_mfga",
                JobAction::Purge(PurgeParams {
                    target: PurgeTarget::OracleCdc,
                    before_time: Some(now),
                    before_serial: None,
                    retention_days: Some(7),
                    method: Some("truncate_partition".into()),
                    source: Some("ora_mfga".into()),
                    allow_raw_purge: false,
                    column: None,
                    batch_rows: None,
                    max_batches: None,
                    preview: None,
                    extra: json!({}),
                }),
            )
            .with_approval_id(15),
            JobSpec::new(
                "raw",
                JobAction::Purge(PurgeParams {
                    target: PurgeTarget::Backup,
                    ..PurgeParams::default()
                }),
            )
            .with_schedule("backup_cleanup_hourly", Some(now)),
            JobSpec::new(
                "lot_hist",
                JobAction::RenameMetaColumns(RenameMetaColumnsParams {
                    expected_version: 1,
                    target: MetaRenameTarget::Changes(vec![MetaColumnRename {
                        logical_key: MetaColumn::SerialId,
                        new_name: "dse_sid".into(),
                    }]),
                }),
            )
            .with_approval_id(16),
        ];

        for (idx, spec) in specs.into_iter().enumerate() {
            spec.validate().expect("spec must validate");
            let json_str = serde_json::to_string(&spec).unwrap();
            let decoded: JobSpec = serde_json::from_str(&json_str).unwrap();
            assert_eq!(decoded, spec);

            let split = spec
                .into_split(1000 + idx as u64, 1000 + idx as u64)
                .unwrap();
            let from_sp = JobSpec::from_split(&split).unwrap().unwrap();
            assert_eq!(from_sp, spec);
        }
    }

    #[test]
    fn approved_retention_is_fixed_to_a_cutoff_at_approval_time() {
        let before = Utc::now();
        let spec = JobSpec::from_approval(1, "Purge", "t", &json!({"retention_days": 7})).unwrap();
        let after = Utc::now();
        let JobAction::Purge(p) = spec.action else {
            panic!()
        };
        let cutoff = p
            .before_time
            .expect("retention resolved to a fixed before_time");
        assert!(cutoff >= before - chrono::Duration::days(7));
        assert!(cutoff <= after - chrono::Duration::days(7));
        // An explicit bound is kept as approved.
        let spec = JobSpec::from_approval(
            1,
            "Purge",
            "t",
            &json!({"retention_days": 7, "before_time": "2026-01-01T00:00:00Z"}),
        )
        .unwrap();
        let JobAction::Purge(p) = spec.action else {
            panic!()
        };
        assert_eq!(p.before_time, Some("2026-01-01T00:00:00Z".parse().unwrap()));
    }

    #[test]
    fn malformed_typed_approval_params_are_rejected_not_dropped() {
        // A malformed bound must not silently become "no bound" (an unbounded replay or a purge
        // without the approved cutoff).
        let cases = [
            ("Replay", json!({"from_time": "yesterday"})),
            ("Replay", json!({"from_serial": "100"})),
            ("Replay", json!({"from_batch": -1})),
            ("Purge", json!({"before_time": "2026-13-40"})),
            ("Purge", json!({"before_serial": 1.5})),
            ("Purge", json!({"retention_days": 4294967297u64})),
            ("Purge", json!({"allow_raw_purge": "true", "target": "log"})),
            ("DataInit", json!({"parallelism": 4294967297u64})),
            ("SwitchSource", json!({"rewind_minutes": "30"})),
        ];
        for (action, params) in cases {
            assert!(
                JobSpec::from_approval(1, action, "t", &params).is_err(),
                "{action} {params} should be rejected"
            );
        }
        // Well-typed and absent params still work.
        let ok = JobSpec::from_approval(
            1,
            "Replay",
            "t",
            &json!({"from_time": "2026-03-08T10:00:00Z", "from_serial": 5}),
        )
        .unwrap();
        let JobAction::Replay(r) = ok.action else {
            panic!()
        };
        assert_eq!(r.from_serial, Some(5));
        assert!(r.from_time.is_some());
        assert!(
            JobSpec::from_approval(
                1,
                "Purge",
                "t",
                &json!({"retention_days": 7, "before_time": null})
            )
            .is_ok()
        );
        assert!(JobSpec::from_approval(1, "Replay", "t", &json!({})).is_ok());
    }

    #[test]
    fn replay_end_and_target_are_parsed_from_the_approval() {
        let spec = JobSpec::from_approval(
            1,
            "Replay",
            "t",
            &json!({"mode": "oracle_cdc", "from_serial": 3, "to_serial": 7, "target": "log_only"}),
        )
        .unwrap();
        let JobAction::Replay(r) = &spec.action else {
            panic!()
        };
        assert_eq!(
            (r.from_serial, r.to_serial, r.log_only),
            (Some(3), Some(7), true)
        );
        // The job payload keeps both across the queue.
        let back: JobSpec = serde_json::from_value(serde_json::to_value(&spec).unwrap()).unwrap();
        assert_eq!(back, spec);
        let JobAction::Replay(r) =
            JobSpec::from_approval(1, "Replay", "t", &json!({"target": "log_and_apply"}))
                .unwrap()
                .action
        else {
            panic!()
        };
        assert_eq!((r.to_serial, r.log_only), (None, false));
        for bad in [
            json!({"target": "raw_only"}),
            json!({"target": 1}),
            json!({"to_serial": "7"}),
            json!({"to_serial": -1}),
        ] {
            assert!(
                JobSpec::from_approval(1, "Replay", "t", &bad).is_err(),
                "{bad} should be rejected"
            );
        }
    }

    #[test]
    fn validation_enforces_version_and_approval_requirements() {
        let mut bad_ver = JobSpec::new("t", JobAction::CdcStream(CdcStreamParams::default()));
        bad_ver.version = 99;
        assert!(bad_ver.validate().is_err());

        let missing_appr = JobSpec::new("t", JobAction::DataInit(DataInitParams::default()));
        assert!(missing_appr.validate().is_err());
        assert!(missing_appr.with_approval_id(42).validate().is_ok());

        let unauth_purge = JobSpec::new("t", JobAction::Purge(PurgeParams::default()));
        assert!(unauth_purge.validate().is_err());
        assert!(
            unauth_purge
                .clone()
                .with_schedule("purge_daily", None)
                .validate()
                .is_ok()
        );
        assert!(unauth_purge.with_approval_id(7).validate().is_ok());

        // Raw purge requires explicit allow_raw_purge=true
        let raw_denied = JobSpec::new(
            "t",
            JobAction::Purge(PurgeParams {
                target: PurgeTarget::Raw,
                allow_raw_purge: false,
                ..PurgeParams::default()
            }),
        )
        .with_approval_id(8);
        assert!(raw_denied.validate().is_err());

        // Normal data splits are NOT treated as JobSpecs
        let data_split = Split {
            id: 1,
            job_id: 1,
            table: "t".into(),
            partition: None,
            payload: SplitPayload::Serial {
                lower: Some(1),
                upper: Some(10),
            },
            estimated_rows: Some(10),
        };
        assert!(JobSpec::from_split(&data_split).is_none());

        // Deterministic IDs
        assert_eq!(approval_job_id(42), approval_job_id(42));
        assert_ne!(approval_job_id(42), approval_job_id(43));
        let t1: DateTime<Utc> = "2026-03-08T10:00:00Z".parse().unwrap();
        let t2: DateTime<Utc> = "2026-03-09T10:00:00Z".parse().unwrap();
        assert_eq!(scheduled_job_id("dq", t1), scheduled_job_id("dq", t1));
        assert_ne!(scheduled_job_id("dq", t1), scheduled_job_id("dq", t2));
    }

    #[test]
    fn key_reconcile_is_schedulable_and_round_trips() {
        let spec =
            JobSpec::from_schedule("orders_nightly_keys", "orders", "key_reconcile", None).unwrap();
        assert_eq!(spec.kind_name(), "key_reconcile");
        assert!(!spec.action.requires_approval());
        let dry = JobSpec::new(
            "orders",
            JobAction::KeyReconcile(KeyReconcileParams { dry_run: true }),
        );
        let json = serde_json::to_value(&dry).unwrap();
        assert_eq!(json["action"]["kind"], "key_reconcile");
        assert_eq!(json["action"]["dry_run"], true);
        let back: JobSpec = serde_json::from_value(json).unwrap();
        assert_eq!(back, dry);
    }

    #[test]
    fn adjust_checkpoint_requires_approval_and_validates_target() {
        // Exactly one target must be set.
        assert!(AdjustCheckpointParams::default().validate().is_err());
        assert!(
            AdjustCheckpointParams {
                high_watermark: Some(10),
                time_coverage_ms: Some(1000),
                ..Default::default()
            }
            .validate()
            .is_err()
        );
        assert!(
            AdjustCheckpointParams {
                high_watermark: Some(-1),
                ..Default::default()
            }
            .validate()
            .is_err()
        );
        assert!(
            AdjustCheckpointParams {
                time_coverage_ms: Some(-5),
                ..Default::default()
            }
            .validate()
            .is_err()
        );
        assert!(
            AdjustCheckpointParams {
                incr_watermark: Some("not-a-timestamp".into()),
                ..Default::default()
            }
            .validate()
            .is_err()
        );
        // Valid targets.
        assert!(
            AdjustCheckpointParams {
                high_watermark: Some(0),
                clear_paused: true,
                ..Default::default()
            }
            .validate()
            .is_ok()
        );
        assert_eq!(
            parse_incr_watermark("2026-06-01T00:00:00Z").unwrap(),
            1_780_272_000_000
        );
        assert_eq!(parse_incr_watermark("12345").unwrap(), 12345);

        // Requires approval_id.
        let bare = JobSpec::new(
            "lot_hist",
            JobAction::AdjustCheckpoint(AdjustCheckpointParams {
                high_watermark: Some(50),
                ..Default::default()
            }),
        );
        assert!(bare.action.requires_approval());
        assert!(bare.validate().is_err());

        // Round-trip via from_approval.
        let spec = JobSpec::from_approval(
            77,
            "AdjustCheckpoint",
            "lot_hist",
            &json!({"high_watermark": 50, "clear_paused": true}),
        )
        .unwrap();
        assert_eq!(spec.kind_name(), "adjust_checkpoint");
        assert_eq!(spec.approval_id, Some(77));
        assert!(matches!(
            spec.action,
            JobAction::AdjustCheckpoint(AdjustCheckpointParams {
                high_watermark: Some(50),
                clear_paused: true,
                ..
            })
        ));
    }
}
