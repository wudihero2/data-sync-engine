//! Serializable request, preview, and report types for Apache Doris purge operations.

use chrono::{DateTime, NaiveDate, Utc};
use dse_core::meta_columns::{MetaColumn, MetaColumnNames};
use dse_core::{Error, Result};
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;

/// Default rows deleted per bounded lightweight `DELETE` batch.
pub const DEFAULT_DELETE_BATCH_ROWS: u64 = 10_000;

/// Storage layer in Doris targeted by a purge operation.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum DorisPurgeLayer {
    Log,
    Raw,
}

impl DorisPurgeLayer {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Log => "log",
            Self::Raw => "raw",
        }
    }
}

/// Action taken on each eligible range partition in [`DorisPurgeMethod::DropOrTruncatePartition`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum PartitionPurgeOp {
    Drop,
    Truncate,
}

impl PartitionPurgeOp {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Drop => "drop_partition",
            Self::Truncate => "truncate_partition",
        }
    }
}

/// Time unit for Doris dynamic partition TTL properties.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(rename_all = "UPPERCASE")]
pub enum DynamicPartitionTimeUnit {
    Hour,
    #[default]
    Day,
    Week,
    Month,
    Year,
}

impl DynamicPartitionTimeUnit {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Hour => "HOUR",
            Self::Day => "DAY",
            Self::Week => "WEEK",
            Self::Month => "MONTH",
            Self::Year => "YEAR",
        }
    }
}

/// Configuration for [`DorisPurgeMethod::DynamicPartitionTtl`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DynamicPartitionConfig {
    /// Positive number of time units to retain (`dynamic_partition.start = "-{retain_units}"`).
    pub retain_units: u32,
    #[serde(default)]
    pub time_unit: DynamicPartitionTimeUnit,
    /// Optional `dynamic_partition.end` (number of future partitions to pre-create, e.g. `3`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub end: Option<u32>,
    /// Optional `dynamic_partition.prefix` (e.g. `"p"`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub prefix: Option<String>,
    /// Optional `dynamic_partition.buckets` (when enabling dynamic partitioning on an existing table).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub buckets: Option<u32>,
    /// Optional `dynamic_partition.time_zone` (defaults to `"UTC"` if explicitly set).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub time_zone: Option<String>,
}

impl DynamicPartitionConfig {
    pub fn days(retain_days: u32) -> Self {
        Self {
            retain_units: retain_days,
            time_unit: DynamicPartitionTimeUnit::Day,
            end: None,
            prefix: None,
            buckets: None,
            time_zone: None,
        }
    }

    pub fn validate(&self) -> Result<()> {
        if self.retain_units == 0 {
            return Err(Error::InvalidInput(
                "dynamic_partition retain_units must be positive".into(),
            ));
        }
        if let Some(ref prefix) = self.prefix
            && (prefix.is_empty()
                || !prefix
                    .chars()
                    .all(|c| c.is_ascii_alphanumeric() || c == '_'))
        {
            return Err(Error::InvalidInput(format!(
                "invalid dynamic_partition.prefix '{prefix}'"
            )));
        }
        if let Some(buckets) = self.buckets
            && buckets == 0
        {
            return Err(Error::InvalidInput(
                "dynamic_partition.buckets must be positive".into(),
            ));
        }
        Ok(())
    }

    /// Key-value properties sent to `ALTER TABLE ... SET (...)`.
    pub fn to_properties(&self) -> BTreeMap<String, String> {
        let mut props = BTreeMap::new();
        props.insert("dynamic_partition.enable".into(), "true".into());
        props.insert(
            "dynamic_partition.time_unit".into(),
            self.time_unit.as_str().into(),
        );
        props.insert(
            "dynamic_partition.start".into(),
            format!("-{}", self.retain_units),
        );
        if let Some(end) = self.end {
            props.insert("dynamic_partition.end".into(), end.to_string());
        }
        if let Some(ref prefix) = self.prefix {
            props.insert("dynamic_partition.prefix".into(), prefix.clone());
        }
        if let Some(buckets) = self.buckets {
            props.insert("dynamic_partition.buckets".into(), buckets.to_string());
        }
        if let Some(ref tz) = self.time_zone {
            props.insert("dynamic_partition.time_zone".into(), tz.clone());
        }
        props
    }
}

/// Exclusive upper cutoff for partition purge or lightweight delete (`< cutoff`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", content = "value", rename_all = "snake_case")]
pub enum PurgeCutoff {
    /// Purge rows / partitions strictly older than this UTC timestamp.
    BeforeTime(DateTime<Utc>),
    /// Purge rows / partitions strictly older than this UTC date.
    BeforeDate(NaiveDate),
    /// Purge rows / partitions with serial strictly less than this bound.
    BeforeSerial(u64),
}

impl PurgeCutoff {
    pub fn as_utc_time(self) -> Option<DateTime<Utc>> {
        match self {
            Self::BeforeTime(t) => Some(t),
            Self::BeforeDate(d) => d.and_hms_opt(0, 0, 0).map(|ndt| ndt.and_utc()),
            Self::BeforeSerial(_) => None,
        }
    }

    pub fn as_serial(self) -> Option<u64> {
        match self {
            Self::BeforeSerial(s) => Some(s),
            _ => None,
        }
    }
}

/// Three Doris purge methods (docs/design.md section 11).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "method", rename_all = "snake_case")]
pub enum DorisPurgeMethod {
    /// Configure or update Doris `dynamic_partition.start` and related TTL properties.
    DynamicPartitionTtl(DynamicPartitionConfig),
    /// Drop or truncate range partitions whose entire upper bound is `<= cutoff`.
    DropOrTruncatePartition {
        op: PartitionPurgeOp,
        cutoff: PurgeCutoff,
    },
    /// Last-resort bounded lightweight `DELETE` by a time or serial column (`col < cutoff`).
    LightweightDelete {
        cutoff: PurgeCutoff,
        /// Explicit column name to filter on.
        /// Required for `Raw`; for `Log`, defaults via `MetaColumnNames` (`cdc_created_at` / `cdc_date` / `serial_id`).
        #[serde(default, skip_serializing_if = "Option::is_none")]
        column: Option<String>,
        /// Maximum rows targeted per `DELETE` batch (must be > 0).
        #[serde(default = "default_batch_rows")]
        batch_rows: u64,
        /// Optional maximum number of batches per execution (remainder runs next cycle).
        #[serde(default, skip_serializing_if = "Option::is_none")]
        max_batches: Option<u32>,
    },
}

const fn default_batch_rows() -> u64 {
    DEFAULT_DELETE_BATCH_ROWS
}

impl DorisPurgeMethod {
    pub const fn name(&self) -> &'static str {
        match self {
            Self::DynamicPartitionTtl(_) => "dynamic_partition_ttl",
            Self::DropOrTruncatePartition {
                op: PartitionPurgeOp::Drop,
                ..
            } => "drop_partition",
            Self::DropOrTruncatePartition {
                op: PartitionPurgeOp::Truncate,
                ..
            } => "truncate_partition",
            Self::LightweightDelete { .. } => "lightweight_delete",
        }
    }

    /// True if this method drops/truncates partitions (removing `__seq` tombstones on `raw`).
    pub const fn drops_sequence_tombstones(&self) -> bool {
        matches!(
            self,
            Self::DynamicPartitionTtl(_) | Self::DropOrTruncatePartition { .. }
        )
    }
}

/// Full request to preview and then execute a Doris purge on a `log` or `raw` table.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DorisPurgeRequest {
    /// Logical sync table identifier (used for Replay Guard recording, e.g. `mfg__mfg_lot_hist`).
    pub logical_table: String,
    /// Doris database name (e.g. `log` or `raw`).
    pub database: String,
    /// Doris physical table name (e.g. `mfg__mfg_lot_hist`).
    pub table: String,
    /// Layer (`Log` or `Raw`).
    pub layer: DorisPurgeLayer,
    /// Explicit opt-in required whenever `layer == DorisPurgeLayer::Raw`. Defaults to `false`.
    #[serde(default)]
    pub allow_raw_purge: bool,
    /// Effective metadata column names for `Log` default column resolution.
    #[serde(default = "MetaColumnNames::defaults")]
    pub meta_columns: MetaColumnNames,
    /// Purge method and parameters.
    pub method: DorisPurgeMethod,
    /// How far the log has been applied to raw (required for `Log`: a log purge is clamped so
    /// rows not yet applied are never purged, and refused when this is unknown).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub apply_coverage: Option<LogApplyCoverage>,
    /// Partitions the approval covered. When set, a partition purge that would act on any other
    /// partition is refused.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub approved_partitions: Option<Vec<String>>,
}

/// Apply progress of one logical table's log (from its checkpoint), used to clamp log purges.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct LogApplyCoverage {
    /// Current source and epoch of the stream.
    pub source: String,
    pub epoch: u32,
    /// Log batches `<= applied_batch_id` have been applied to raw.
    pub applied_batch_id: u64,
    /// Contiguous CDC serial high watermark of the current epoch.
    pub hw: u64,
    /// Start of the lowest open CDC hole of the current epoch, if any.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub lowest_open_hole: Option<u64>,
}

impl LogApplyCoverage {
    /// First serial of the current epoch that may not be in the log or applied yet:
    /// `min(lowest_open_hole, hw + 1)`.
    pub fn first_unsettled_serial(&self) -> u64 {
        let above_hw = self.hw.saturating_add(1);
        self.lowest_open_hole.map_or(above_hw, |h| h.min(above_hw))
    }

    /// Read the apply coverage from a table checkpoint's JSON state (`TableCheckpointState`).
    /// `None` unless `applied_batch_id`, `hw` and `epoch` are all present. Read-only helper
    /// shared by every caller that previews a log purge.
    pub fn from_checkpoint_state(state: &serde_json::Value) -> Option<Self> {
        use serde_json::Value;
        let applied_batch_id = state.get("applied_batch_id").and_then(Value::as_u64)?;
        let hw = state.get("hw").and_then(Value::as_u64)?;
        let epoch = u32::try_from(state.get("epoch").and_then(Value::as_u64)?).ok()?;
        let lowest_open_hole = state
            .get("holes")
            .and_then(Value::as_array)
            .and_then(|holes| {
                holes
                    .iter()
                    .filter_map(|h| {
                        h.get("start")
                            .and_then(Value::as_u64)
                            .or_else(|| h.as_u64())
                    })
                    .min()
            });
        Some(Self {
            source: state
                .get("source_name")
                .and_then(Value::as_str)
                .unwrap_or_default()
                .to_string(),
            epoch,
            applied_batch_id,
            hw,
            lowest_open_hole,
        })
    }
}

/// Clamp a `log` purge cutoff so it never reaches a row that is not yet applied to raw.
///
/// `first_unapplied_time` is the earliest created-at of any log row that is not applied
/// (batch above `applied_batch_id`, a later epoch, or a current-epoch serial at or above
/// [`LogApplyCoverage::first_unsettled_serial`]); `first_unapplied_serial` is the lowest such
/// serial in the current epoch. Returns the clamped cutoff and a note when it moved.
pub fn clamp_log_cutoff(
    cutoff: PurgeCutoff,
    coverage: &LogApplyCoverage,
    first_unapplied_time: Option<DateTime<Utc>>,
    first_unapplied_serial: Option<u64>,
) -> (PurgeCutoff, Option<String>) {
    match cutoff {
        PurgeCutoff::BeforeTime(_) | PurgeCutoff::BeforeDate(_) => {
            let Some(asked) = cutoff.as_utc_time() else {
                return (cutoff, None);
            };
            match first_unapplied_time {
                Some(first) if first < asked => (
                    PurgeCutoff::BeforeTime(first),
                    Some(format!(
                        "cutoff clamped from {} to {} (oldest log row not yet applied to raw)",
                        asked.to_rfc3339(),
                        first.to_rfc3339()
                    )),
                ),
                _ => (cutoff, None),
            }
        }
        PurgeCutoff::BeforeSerial(asked) => {
            let mut limit = coverage.first_unsettled_serial();
            if let Some(s) = first_unapplied_serial {
                limit = limit.min(s);
            }
            if limit < asked {
                (
                    PurgeCutoff::BeforeSerial(limit),
                    Some(format!(
                        "serial cutoff clamped from {asked} to {limit} in epoch {} (unapplied rows, open hole or high watermark)",
                        coverage.epoch
                    )),
                )
            } else {
                (cutoff, None)
            }
        }
    }
}

impl DorisPurgeRequest {
    /// Enforce safety invariants before touching Doris:
    /// - Raw purge is refused unless `allow_raw_purge == true`.
    /// - Raw `LightweightDelete` requires an explicit filter column.
    /// - Method-specific parameter bounds are valid.
    pub fn validate(&self) -> Result<()> {
        if self.logical_table.trim().is_empty() {
            return Err(Error::InvalidInput(
                "logical_table must not be empty".into(),
            ));
        }
        crate::sql::validate_ident(&self.database)?;
        crate::sql::validate_ident(&self.table)?;

        if self.layer == DorisPurgeLayer::Raw && !self.allow_raw_purge {
            return Err(Error::InvalidInput(format!(
                "raw purge refused for '{}.{}': raw table purge defaults to off and requires explicit allow_raw_purge=true",
                self.database, self.table
            )));
        }

        match &self.method {
            DorisPurgeMethod::DynamicPartitionTtl(cfg) => {
                if self.layer == DorisPurgeLayer::Log {
                    return Err(Error::InvalidInput(format!(
                        "dynamic_partition_ttl is forbidden on log table '{}.{}': log tables use AUTO PARTITION so late or replayed rows are never rejected; use drop_partition or truncate_partition instead",
                        self.database, self.table
                    )));
                }
                cfg.validate()?;
            }
            DorisPurgeMethod::DropOrTruncatePartition { .. } => {}
            DorisPurgeMethod::LightweightDelete {
                column, batch_rows, ..
            } => {
                if *batch_rows == 0 {
                    return Err(Error::InvalidInput(
                        "lightweight delete batch_rows must be positive".into(),
                    ));
                }
                if self.layer == DorisPurgeLayer::Raw && column.is_none() {
                    return Err(Error::InvalidInput(format!(
                        "raw lightweight delete on '{}.{}' requires an explicit time or serial column",
                        self.database, self.table
                    )));
                }
                self.resolve_delete_column()?;
            }
        }
        Ok(())
    }

    /// Resolve the filter column for [`DorisPurgeMethod::LightweightDelete`].
    pub fn resolve_delete_column(&self) -> Result<String> {
        match &self.method {
            DorisPurgeMethod::LightweightDelete { cutoff, column, .. } => {
                if self.layer == DorisPurgeLayer::Raw {
                    let col = column.as_ref().ok_or_else(|| {
                        Error::InvalidInput(
                            "raw lightweight delete requires an explicit column".into(),
                        )
                    })?;
                    crate::sql::validate_ident(col)?;
                    return Ok(col.clone());
                }
                let col = match cutoff {
                    PurgeCutoff::BeforeTime(_) => {
                        self.meta_columns.name(MetaColumn::CdcCreatedAt).to_string()
                    }
                    PurgeCutoff::BeforeDate(_) => {
                        self.meta_columns.name(MetaColumn::CdcDate).to_string()
                    }
                    PurgeCutoff::BeforeSerial(_) => {
                        self.meta_columns.name(MetaColumn::SerialId).to_string()
                    }
                };
                if column
                    .as_ref()
                    .is_some_and(|explicit| !explicit.eq_ignore_ascii_case(&col))
                {
                    return Err(Error::InvalidInput(format!(
                        "log lightweight delete requires the configured metadata column '{col}'"
                    )));
                }
                crate::sql::validate_ident(&col)?;
                Ok(col)
            }
            _ => Err(Error::InvalidInput(
                "resolve_delete_column is only valid for LightweightDelete".into(),
            )),
        }
    }
}

/// Parsed upper bound of a Doris range partition.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", content = "value", rename_all = "snake_case")]
pub enum PartitionUpperBound {
    Date(NaiveDate),
    DateTime(DateTime<Utc>),
    Serial(i128),
    MaxValue,
    Unknown(String),
}

/// Partition metadata read from `SHOW PARTITIONS FROM db.tbl`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PartitionInfo {
    pub name: String,
    pub range_raw: String,
    pub upper_bound: PartitionUpperBound,
    pub row_count: u64,
}

/// Per-partition preview decision.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "action", rename_all = "snake_case")]
pub enum PartitionDecision {
    Drop,
    Truncate,
    ExpireByTtl,
    Skip { reason: String },
}

/// Planned action for a single partition.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PartitionPurgePlan {
    pub partition: PartitionInfo,
    pub decision: PartitionDecision,
}

/// Preview of property changes for [`DorisPurgeMethod::DynamicPartitionTtl`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DynamicPartitionPlan {
    pub current_properties: BTreeMap<String, String>,
    pub desired_properties: BTreeMap<String, String>,
    pub alter_sql: String,
}

/// Dry-run preview produced before every purge (for approval display and execution bounding).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DorisPurgePreview {
    pub logical_table: String,
    pub database: String,
    pub table: String,
    pub layer: DorisPurgeLayer,
    pub method_name: String,
    pub method: DorisPurgeMethod,
    pub allow_raw_purge: bool,
    pub previewed_at: DateTime<Utc>,
    /// Effective cutoff used for preview & Replay Guard recording.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub effective_cutoff: Option<PurgeCutoff>,
    /// Filter column resolved for lightweight delete.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub delete_column: Option<String>,
    /// Estimated rows affected across targeted partitions or matching the delete predicate.
    pub estimated_rows: u64,
    /// Estimated batches for lightweight delete (`0` for partition / TTL methods).
    pub estimated_batches: u64,
    /// Partition-level plan (populated for `DropOrTruncatePartition` and `DynamicPartitionTtl`).
    #[serde(default)]
    pub partitions: Vec<PartitionPurgePlan>,
    /// Dynamic partition property changes (populated for `DynamicPartitionTtl`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub dynamic_partition: Option<DynamicPartitionPlan>,
    /// Human-readable one-line summary for approval screens and audit logs.
    pub summary: String,
    /// For a `log` serial purge: the epoch the serial cutoff belongs to. Deletes are scoped to
    /// rows of this epoch and the Replay guard records the serial bound under it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub serial_epoch: Option<u32>,
    /// Metadata column holding the epoch (set together with `serial_epoch`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub epoch_column: Option<String>,
}

impl DorisPurgePreview {
    /// Names of partitions scheduled to be dropped, truncated, or expired.
    pub fn targeted_partition_names(&self) -> Vec<String> {
        self.partitions
            .iter()
            .filter(|p| !matches!(p.decision, PartitionDecision::Skip { .. }))
            .map(|p| p.partition.name.clone())
            .collect()
    }
}

/// Execution receipt returned after running a previewed purge.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct DorisPurgeReport {
    pub logical_table: String,
    pub database: String,
    pub table: String,
    pub layer: String,
    pub method: String,
    pub rows_purged: u64,
    pub batches: u64,
    pub dropped_partitions: Vec<String>,
    pub truncated_partitions: Vec<String>,
    pub skipped_partitions: Vec<(String, String)>,
    pub dynamic_properties_applied: BTreeMap<String, String>,
    pub replay_guard_recorded: bool,
    pub summary: String,
}

#[cfg(test)]
mod clamp_tests {
    use super::*;

    fn coverage(hole: Option<u64>) -> LogApplyCoverage {
        LogApplyCoverage {
            source: "mes".into(),
            epoch: 2,
            applied_batch_id: 10,
            hw: 500,
            lowest_open_hole: hole,
        }
    }

    #[test]
    fn log_cutoff_never_reaches_an_unapplied_row() {
        let asked: DateTime<Utc> = "2026-06-10T00:00:00Z".parse().unwrap();
        let first: DateTime<Utc> = "2026-06-03T07:00:00Z".parse().unwrap();
        // Oldest unapplied row before the cutoff: clamped to it.
        let (c, note) = clamp_log_cutoff(
            PurgeCutoff::BeforeTime(asked),
            &coverage(None),
            Some(first),
            None,
        );
        assert_eq!(c, PurgeCutoff::BeforeTime(first));
        assert!(note.unwrap().contains("not yet applied"));
        // A date cutoff is clamped the same way.
        let (c, _) = clamp_log_cutoff(
            PurgeCutoff::BeforeDate(NaiveDate::from_ymd_opt(2026, 6, 10).unwrap()),
            &coverage(None),
            Some(first),
            None,
        );
        assert_eq!(c, PurgeCutoff::BeforeTime(first));
        // Everything below the cutoff is applied: unchanged.
        let (c, note) = clamp_log_cutoff(
            PurgeCutoff::BeforeTime(first),
            &coverage(None),
            Some(asked),
            None,
        );
        assert_eq!(c, PurgeCutoff::BeforeTime(first));
        assert!(note.is_none());

        // Serial: clamped to hw + 1, the lowest hole, or the lowest unapplied serial.
        let serial = |n, hole, unapplied| {
            clamp_log_cutoff(
                PurgeCutoff::BeforeSerial(n),
                &coverage(hole),
                None,
                unapplied,
            )
            .0
        };
        assert_eq!(serial(1000, None, None), PurgeCutoff::BeforeSerial(501));
        assert_eq!(
            serial(1000, Some(300), None),
            PurgeCutoff::BeforeSerial(300)
        );
        assert_eq!(
            serial(1000, Some(300), Some(120)),
            PurgeCutoff::BeforeSerial(120)
        );
        assert_eq!(serial(100, Some(300), None), PurgeCutoff::BeforeSerial(100));
    }
}
