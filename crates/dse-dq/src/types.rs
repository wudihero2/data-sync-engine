//! Shared domain types for `dse-dq`: statuses, check kinds, reports, segment fingerprints,
//! drill-down diffs, CDC position snapshots, and table DQ specifications.

use crate::normalize::{DqColumn, NormOptions};
use chrono::{DateTime, SecondsFormat, Utc};
use dse_core::meta_columns::MetaColumnNames;
use dse_core::time_capture::CdcCaptureMode;
use serde::{Deserialize, Serialize};
use serde_json::Value;

/// Outcome status of a data-quality check (design 13.1 & 13.2).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum DqStatus {
    Pass,
    Lag,
    Diff,
    Error,
    /// The check ran but could not compare anything conclusively (for example an empty CDC
    /// window with no explicit window, or segment fingerprints that disagree while no row
    /// differs). Never a pass; `summary.reason` says why.
    Inconclusive,
}

impl DqStatus {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Pass => "pass",
            Self::Lag => "lag",
            Self::Diff => "diff",
            Self::Error => "error",
            Self::Inconclusive => "inconclusive",
        }
    }

    /// Numeric Prometheus gauge value (`dse_dq_status{check}`, design 13.2):
    /// `0` = pass, `1` = lag, `2` = diff, `3` = error, `4` = inconclusive.
    pub const fn metric_code(self) -> u8 {
        match self {
            Self::Pass => 0,
            Self::Lag => 1,
            Self::Diff => 2,
            Self::Error => 3,
            Self::Inconclusive => 4,
        }
    }

    pub fn parse(s: &str) -> Option<Self> {
        match s {
            "pass" => Some(Self::Pass),
            "lag" => Some(Self::Lag),
            "diff" => Some(Self::Diff),
            "error" => Some(Self::Error),
            "inconclusive" => Some(Self::Inconclusive),
            _ => None,
        }
    }
}

/// Kind of DQ check recorded in `dq_result.check_kind` (docs/schema.md 4.3).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum CheckKind {
    SourceVsRawCount,
    SourceVsRawFingerprint,
    CdcVsLog,
}

impl CheckKind {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::SourceVsRawCount => "source_vs_raw_count",
            Self::SourceVsRawFingerprint => "source_vs_raw_fingerprint",
            Self::CdcVsLog => "cdc_vs_log",
        }
    }

    pub fn parse(s: &str) -> Option<Self> {
        match s {
            "source_vs_raw_count" => Some(Self::SourceVsRawCount),
            "source_vs_raw_fingerprint" => Some(Self::SourceVsRawFingerprint),
            "cdc_vs_log" => Some(Self::CdcVsLog),
            _ => None,
        }
    }
}

/// Recorded result of a single DQ check run, persisted via [`crate::sink::DqResultSink`].
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct DqReport {
    pub id: Option<i64>,
    pub sync_table_id: Option<i64>,
    pub table: String,
    pub check_kind: CheckKind,
    pub ran_at: DateTime<Utc>,
    pub status: DqStatus,
    pub at_position: Option<String>,
    pub summary: Value,
    pub detail_ref: Option<String>,
}

/// Order-independent aggregate fingerprint for one UK segment.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
pub struct SegmentFingerprint {
    pub segment_id: usize,
    pub row_count: u64,
    /// Exact sum of 64-bit MD5 row hash prefixes (128-bit prevents overflow across millions of rows).
    pub hash_sum: u128,
}

/// Kind of key-level discrepancy discovered when drilling down into a mismatched segment.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum DiffKind {
    MissingInRaw,
    ExtraInRaw,
    ValueDiff,
}

/// Per-column canonical difference for a [`DiffKind::ValueDiff`] row.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ColumnDiff {
    pub column: String,
    pub oracle: String,
    pub doris: String,
}

/// Single key-level discrepancy returned by segment drill-down.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RowDiff {
    pub kind: DiffKind,
    /// Canonical UK values in UK column order.
    pub key: Vec<String>,
    /// Populated for [`DiffKind::ValueDiff`] with each differing non-UK column.
    pub columns: Vec<ColumnDiff>,
}

/// Per `(bucket_id, op_type)` distinct event count used by `cdc_vs_log`.
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct CdcBucketCount {
    pub bucket_id: i64,
    pub op_type: String,
    pub distinct_count: u64,
}

/// CDC watermark & hole/time-capture snapshot captured at DQ check time for lag classification.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct CdcPosition {
    /// Capture mode (`serial` default, or `time`).
    #[serde(default)]
    pub capture_mode: CdcCaptureMode,
    /// Oracle CDC `MAX(SERIAL_ID)` observed at check time (serial mode).
    pub oracle_max_serial: Option<i64>,
    /// Highest `SERIAL_ID` ingested into Doris `log` (serial mode).
    pub log_hw_serial: Option<i64>,
    /// Highest `SERIAL_ID` applied into Doris `raw` (serial mode).
    pub applied_hw_serial: Option<i64>,
    /// Active uncommitted / in-flight CDC hole `SERIAL_ID`s at check time (serial mode).
    pub open_holes: Vec<i64>,
    /// True when the position provider hit its DQ open-hole expansion cap and could not expand
    /// every open hole into `open_holes`. DQ must never classify unexplained differences as
    /// confirmed [`DqStatus::Diff`] when this flag is set (it reports [`DqStatus::Inconclusive`]).
    #[serde(default)]
    pub open_holes_truncated: bool,
    /// Time-capture high watermark (`time_capture.hw_ts_micros`, native column microseconds).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub hw_ts_micros: Option<i64>,
    /// Conservative UTC high watermark (`hw_ts_micros_min`, time mode).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub hw_ts_micros_min: Option<i64>,
    /// Observed time lag in seconds (`MAX(CDC_CREATED_AT) - hw_ts` or `now - hw_ts`, time mode).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub time_lag_seconds: Option<u64>,
    /// Number of unsettled time-capture ledger buckets (time mode).
    #[serde(default)]
    pub unsettled_buckets: usize,
    /// True when time capture is paused (e.g. `DSE-013` rows deleted inside settle window).
    #[serde(default)]
    pub time_capture_paused: bool,
}

impl CdcPosition {
    /// True when this position represents a time-capture CDC stream.
    pub fn is_time_capture(&self) -> bool {
        self.capture_mode == CdcCaptureMode::Time
            || self.hw_ts_micros.is_some()
            || self.hw_ts_micros_min.is_some()
    }

    /// Compact human-readable position string persisted in `dq_result.at_position`.
    pub fn to_position_string(&self) -> String {
        if self.is_time_capture() {
            let mut parts = Vec::new();
            if let Some(us) = self.hw_ts_micros_min.or(self.hw_ts_micros) {
                let ts = DateTime::<Utc>::from_timestamp_micros(us)
                    .map(|dt| dt.to_rfc3339_opts(SecondsFormat::Secs, true))
                    .unwrap_or_else(|| us.to_string());
                parts.push(format!("hw_ts={ts}"));
            }
            if let Some(lag) = self.time_lag_seconds {
                parts.push(format!("time_lag={lag}s"));
            }
            parts.push(format!("unsettled={}", self.unsettled_buckets));
            if self.time_capture_paused {
                parts.push("paused=DSE-013".into());
            }
            return parts.join(",");
        }

        let mut parts = Vec::new();
        if let Some(m) = self.oracle_max_serial {
            parts.push(format!("oracle_max={m}"));
        }
        if let Some(l) = self.log_hw_serial {
            parts.push(format!("log_hw={l}"));
        }
        if let Some(a) = self.applied_hw_serial {
            parts.push(format!("applied_hw={a}"));
        }
        if self.open_holes_truncated {
            parts.push(format!("holes={}+(truncated)", self.open_holes.len()));
        } else if !self.open_holes.is_empty() {
            parts.push(format!("holes={}", self.open_holes.len()));
        }
        if parts.is_empty() {
            "none".to_string()
        } else {
            parts.join(",")
        }
    }

    /// True if the source CDC table has events beyond `applied_hw_serial` / open holes (serial)
    /// or non-zero time lag / unsettled buckets (time mode, when not paused).
    pub fn has_unapplied_range(&self) -> bool {
        if self.is_time_capture() {
            if self.time_capture_paused {
                return false;
            }
            return self.time_lag_seconds.is_some_and(|s| s > 0) || self.unsettled_buckets > 0;
        }
        if self.open_holes_truncated || !self.open_holes.is_empty() {
            return true;
        }
        matches!(
            (self.oracle_max_serial, self.applied_hw_serial),
            (Some(ora), Some(app)) if ora > app
        )
    }

    /// True if the source CDC table has events beyond `log_hw_serial` / open holes (serial)
    /// or non-zero time lag / unsettled buckets (time mode, when not paused).
    pub fn has_uningested_range(&self) -> bool {
        if self.is_time_capture() {
            if self.time_capture_paused {
                return false;
            }
            return self.time_lag_seconds.is_some_and(|s| s > 0) || self.unsettled_buckets > 0;
        }
        if self.open_holes_truncated || !self.open_holes.is_empty() {
            return true;
        }
        matches!(
            (self.oracle_max_serial, self.log_hw_serial),
            (Some(ora), Some(log_hw)) if ora > log_hw
        )
    }
}

/// Configuration describing one synced table for DQ verification.
#[derive(Debug, Clone)]
pub struct TableDqSpec {
    pub sync_table_id: Option<i64>,
    /// Logical table identifier (e.g. `mfg__mfg_lot_hist`).
    pub table_name: String,
    pub oracle_owner: String,
    pub oracle_table: String,
    pub oracle_cdc_table: Option<String>,
    pub doris_raw_db: String,
    pub doris_raw_table: String,
    pub doris_log_db: Option<String>,
    pub doris_log_table: Option<String>,
    /// Unique key columns (ordered; present in both Oracle source and Doris raw).
    pub uk_columns: Vec<DqColumn>,
    /// Non-UK value columns to include in row fingerprints and drill-down.
    pub value_columns: Vec<DqColumn>,
    /// Target number of UK segments for `source_vs_raw_fingerprint` (default 16).
    pub segment_count: usize,
    /// Maximum number of differing keys collected during segment drill-down (default 1000).
    pub max_diff_keys: usize,
    /// `SERIAL_ID` bucket width for `cdc_vs_log` (default 10_000).
    pub cdc_bucket_size: i64,
    /// Optional explicit `[from_serial, to_serial]` window for `cdc_vs_log`.
    pub cdc_window: Option<(i64, i64)>,
    pub norm_opts: NormOptions,
    /// Effective Doris metadata column physical names (never hard-coded in SQL).
    pub meta_columns: MetaColumnNames,
    /// CDC capture mode (`serial` default, or `time`).
    pub capture_mode: CdcCaptureMode,
}

impl TableDqSpec {
    /// All compared columns in canonical order: UK columns first, then value columns.
    pub fn all_columns(&self) -> Vec<DqColumn> {
        let mut cols = Vec::with_capacity(self.uk_columns.len() + self.value_columns.len());
        cols.extend(self.uk_columns.iter().cloned());
        cols.extend(self.value_columns.iter().cloned());
        cols
    }
}
