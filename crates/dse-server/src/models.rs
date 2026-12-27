//! Console domain models (Sources, Sync Tables, Schedules) persisted via [`ConfigStore`].

use chrono::{DateTime, Utc};
use chrono_tz::Tz;
use dse_core::identity::{REINIT_FIELD, ReinitRequired};
use dse_core::meta_columns::MetaColumnNames;
use dse_core::schedule::next_fire;
use dse_core::traits::{Checkpoint, ConfigStore};
use dse_core::{CdcCaptureSpec, TableTuning};
use dse_core::{Error, Result};
use dse_source_oracle::{NumberMapping, SourceSchemaOptions};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::collections::{BTreeMap, BTreeSet};
use std::str::FromStr;
use std::sync::Arc;

const SOURCES_INDEX: &str = "index:sources";
const TABLES_INDEX: &str = "index:sync_tables";
const SCHEDULES_INDEX: &str = "index:schedules";
const NOTIFY_CHANNELS_INDEX: &str = "index:notification_channels";
const META_GLOBAL_PROFILE_KEY: &str = "meta_columns:global_profile";

fn default_meta_columns_version() -> u64 {
    1
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SourceConfig {
    pub name: String,
    /// `oracle` or `doris`
    pub kind: String,
    pub source_group: Option<String>,
    pub dsn: String,
    pub username: String,
    /// Secret name only (resolved at runtime via `SecretProvider`; never a password).
    pub secret_ref: String,
    /// IANA timezone name (required for Oracle sources, e.g. `Asia/Taipei`).
    pub timezone: String,
    pub change_probe: bool,
    pub enabled: bool,
    /// Optional default Oracle schema owner when this source participates as a mirror in a
    /// `source_group` with a different schema name than the table's initial `src_table`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub default_owner: Option<String>,
    /// Age after which a CDC hole of a table fed by this source is flagged suspect (alert only;
    /// 60 s to 7 days). `None`: [`DEFAULT_HOLE_SUSPECT_AFTER_MS`] (1 hour). Set it above the
    /// longest transaction the source runs (`docs/schema.md` `source.hole_suspect_after`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub hole_suspect_after_secs: Option<u64>,
}

impl SourceConfig {
    pub fn validate(&self) -> Result<()> {
        validate_slug("source name", &self.name)?;
        if !matches!(self.kind.as_str(), "oracle" | "doris") {
            return Err(Error::InvalidInput(
                "source kind must be 'oracle' or 'doris'".into(),
            ));
        }
        if self.dsn.trim().is_empty() {
            return Err(Error::InvalidInput("dsn is required".into()));
        }
        if self.dsn.contains('@') && self.dsn.contains("://") {
            return Err(Error::InvalidInput(
                "dsn must not embed inline credentials; use username + secret_ref".into(),
            ));
        }
        if self.username.trim().is_empty() {
            return Err(Error::InvalidInput("username is required".into()));
        }
        if let Some(secs) = self.hole_suspect_after_secs {
            dse_core::tuning::validate_hole_suspect_after_secs(secs)?;
        }
        let sref = self.secret_ref.trim();
        if sref.is_empty() {
            return Err(Error::InvalidInput(
                "secret_ref (secret name) is required".into(),
            ));
        }
        let lower_ref = sref.to_ascii_lowercase();
        if sref.len() > 128
            || sref.bytes().any(|b| b.is_ascii_whitespace())
            || lower_ref.contains("password=")
            || lower_ref.contains("secret=")
            || !sref
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'_' | b'-' | b'.' | b'/' | b':'))
        {
            return Err(Error::InvalidInput(
                "secret_ref must be a SecretProvider reference (e.g. env:DSE_ORACLE_PASS or oracle/mfga), never a raw password".into(),
            ));
        }
        Tz::from_str(self.timezone.trim()).map_err(|_| {
            Error::InvalidInput(format!(
                "invalid IANA timezone '{}' (fixed offsets are not allowed)",
                self.timezone
            ))
        })?;
        Ok(())
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SyncTableConfig {
    pub name: String,
    pub source: String,
    /// `cdc`, `batch_incr`, or `batch_full`
    pub mode: String,
    pub src_table: String,
    pub cdc_table: Option<String>,
    pub uk_cols: Vec<String>,
    /// Required when `mode == "batch_incr"` (design section 6).
    pub seq_column: Option<String>,
    /// `off` or `sync` only (`async` is forbidden per design 2.4).
    pub group_commit: String,
    /// Forbidden when `group_commit == "sync"` (Stage 0 Spike 2).
    pub two_phase_commit: bool,
    pub paused: bool,
    /// Optional list of known source table columns used for collision validation against metadata
    /// column names (combined with `uk_cols` and `seq_column`).
    #[serde(default)]
    pub source_columns: Vec<String>,
    /// Frozen effective physical metadata column names for this table binding (overrides only;
    /// resolved from global profile overlaid with per-table overrides at creation time).
    #[serde(default)]
    pub meta_columns: MetaColumnNames,
    /// Monotonic revision version of `meta_columns` (starts at 1 on creation, +1 per rename).
    #[serde(default = "default_meta_columns_version")]
    pub meta_columns_version: u64,
    /// Optional per-table CDC flush `max_wait` override in milliseconds (`200..=60_000`).
    /// When `None`, falls back to worker global `DSE_PIPELINE_MAX_WAIT_MS` or default (`2000` ms).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_wait_ms: Option<u64>,
    /// Per-table overrides of worker defaults (rewind window, flush size, poll interval, chunk
    /// method and column, batch-incremental overlap). Single-operator; see [`TableTuning`].
    #[serde(default, skip_serializing_if = "TableTuning::is_default")]
    pub tuning: TableTuning,
    /// CDC capture mode (`serial` default, or `time` for queue tables without a sequence) and
    /// the time-capture knobs. Switching an existing table to time capture goes through
    /// `POST /api/v1/tables/{name}/cdc-capture`, which runs the preflight first.
    #[serde(default, skip_serializing_if = "CdcCaptureSpec::is_default")]
    pub cdc_capture: CdcCaptureSpec,
    /// Explicit operator acknowledgement of the autumn DST fall-back ordering risk for
    /// time-mode CDC on a TZ-naive `TIMESTAMP`/`DATE` column in a DST-observing source timezone
    /// without `CDC_SCN`. Recorded in audit and surfaced via `dse_table_dst_fallback_risk_accepted`.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub accept_dst_fallback_risk: bool,
    /// Explicit operator acknowledgement that a time-mode table without `CDC_SCN` has a
    /// created-at column coarser than microseconds (`DATE`, `TIMESTAMP(p < 6)`): changes of one
    /// key in the same unit tie (broken by ROWID, alert DSE-015). Identity-level (approval),
    /// recorded in audit and surfaced via `dse_table_tied_order_risk_accepted`.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub accept_tied_order_risk: bool,
    /// Explicit operator acknowledgement that a BatchIncr table on an exact-NUMBER watermark
    /// runs without `tuning.incr_overlap_units`: a row whose value is below the saved MAX but
    /// commits after the read is never captured (design 6). Identity-level (approval), recorded
    /// in audit and surfaced via `dse_table_late_commit_risk_accepted`.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub accept_late_commit_risk: bool,
    /// Physical layout fixed at creation: raw partition column (a unique key column) and log
    /// retention days (creates the log purge schedule). Identity-level (approval); a changed
    /// raw partition takes effect at the next DataInit.
    #[serde(default, skip_serializing_if = "dse_core::TableLayout::is_default")]
    pub layout: dse_core::TableLayout,
    /// Per-column `NUMBER` / `FLOAT` type overrides keyed by Oracle column name
    /// (case-insensitive), e.g. `{"QTY": {"kind": "decimal", "precision": 38, "scale": 18}}`.
    /// Without one, an unconstrained `NUMBER` maps to `DECIMAL(38,10)`. Identity-level
    /// (approval); applied to a new raw table only (an existing raw table is never altered).
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub number_overrides: BTreeMap<String, NumberMapping>,
    /// Key reconcile with delete repair (`batch_incr` tables only; off by default). Enabling or
    /// changing it is identity-level (two-person approval): it lets the engine soft-delete rows.
    #[serde(default, skip_serializing_if = "KeyReconcileSpec::is_default")]
    pub key_reconcile: KeyReconcileSpec,
}

/// Most slices per key reconcile coverage cycle (`dse_dq::keyrecon::MAX_SLICES`).
pub const KEY_RECONCILE_MAX_SLICES: u32 = 366;
/// Largest key reconcile `mass_delete_max` (`dse_dq::keyrecon::MAX_REPAIR_PER_RUN`).
pub const KEY_RECONCILE_MAX_REPAIR: u64 = 10_000;

/// Per-table key reconcile settings (docs/runbook.md "Key reconcile"; `dse_dq::keyrecon`).
///
/// `batch_incr` cannot see Oracle deletes. A scheduled `key_reconcile` job compares the PK
/// index with the live `raw` keys over a rolling slice and soft-deletes keys Oracle no longer
/// has (re-confirmed right before the write). Recommended: nightly key reconcile + weekly Full.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct KeyReconcileSpec {
    /// Allow `key_reconcile` jobs on this table.
    #[serde(default)]
    pub enabled: bool,
    /// Slices per coverage cycle (default 7: the whole key space once a week of nightly runs).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub slices: Option<u32>,
    /// Guard: candidates above this per mille of the slice's keys stop the repair (default 50).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub mass_delete_per_mille: Option<u32>,
    /// Guard: candidates above this count stop the repair (default and maximum 10,000).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub mass_delete_max: Option<u64>,
    /// Report only, never write.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub report_only: bool,
    /// Re-pull keys Oracle has and `raw` lacks (default off). Reserved: validation refuses
    /// `true` until the re-pull exists; missing keys are reported.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub repair_missing: bool,
}

impl KeyReconcileSpec {
    pub fn is_default(&self) -> bool {
        self == &Self::default()
    }

    /// Bounds; `mode` is the table's sync mode (only `batch_incr` may enable it).
    pub fn validate(&self, mode: &str) -> Result<()> {
        if self.enabled && mode != "batch_incr" {
            return Err(Error::InvalidInput(format!(
                "key_reconcile is for batch_incr tables (mode is '{mode}'); cdc tables already receive deletes, batch_full tables are replaced by each Full"
            )));
        }
        if self.repair_missing {
            return Err(Error::InvalidInput(
                "key_reconcile.repair_missing is not available yet: keys missing in raw are reported (dq_result, DSE-001); re-pull them with a Full or a BatchIncr window".into(),
            ));
        }
        if let Some(s) = self.slices
            && !(1..=KEY_RECONCILE_MAX_SLICES).contains(&s)
        {
            return Err(Error::InvalidInput(format!(
                "key_reconcile.slices must be 1..={KEY_RECONCILE_MAX_SLICES}"
            )));
        }
        if let Some(p) = self.mass_delete_per_mille
            && !(1..=1000).contains(&p)
        {
            return Err(Error::InvalidInput(
                "key_reconcile.mass_delete_per_mille must be 1..=1000".into(),
            ));
        }
        if let Some(m) = self.mass_delete_max
            && !(1..=KEY_RECONCILE_MAX_REPAIR).contains(&m)
        {
            return Err(Error::InvalidInput(format!(
                "key_reconcile.mass_delete_max must be 1..={KEY_RECONCILE_MAX_REPAIR}"
            )));
        }
        Ok(())
    }
}

/// Table config fields a single operator may change directly. Every other field (`source`,
/// `mode`, `src_table`, `cdc_table`, `uk_cols`, `seq_column`, meta columns, and any field added
/// later such as a CDC capture mode) is identity-level and needs two-person approval.
pub const NON_IDENTITY_FIELDS: &[&str] = &[
    "group_commit",
    "two_phase_commit",
    "paused",
    "max_wait_ms",
    "tuning",
    "source_columns",
];

/// True when changing `field` of an existing table needs two-person approval (fail closed:
/// unknown fields count as identity-level). Setters such as `cdc-capture` must use this.
pub fn requires_approval(field: &str) -> bool {
    !NON_IDENTITY_FIELDS.contains(&field)
}

/// `cdc_capture` knobs a single operator may tune: they change cost and latency, not what is
/// captured. `settle_window_secs` is single-operator only when it does not shrink (a smaller
/// window narrows the late-commit safety net). The mode and `scn_column` need approval.
pub const CDC_CAPTURE_TUNING_FIELDS: &[&str] = &[
    "sweep_interval_secs",
    "safety_lag_ms",
    "max_span_secs",
    "settle_window_secs",
];

/// Identity-level changes inside `cdc_capture`, as `cdc_capture.<field>` (fail closed: an
/// unknown sub-field needs approval).
fn cdc_capture_identity_changes(old: &CdcCaptureSpec, new: &CdcCaptureSpec) -> Vec<String> {
    let a = serde_json::to_value(old).unwrap_or(Value::Null);
    let b = serde_json::to_value(new).unwrap_or(Value::Null);
    let (Some(a), Some(b)) = (a.as_object(), b.as_object()) else {
        return vec!["cdc_capture".into()];
    };
    let mut keys: BTreeSet<&String> = a.keys().collect();
    keys.extend(b.keys());
    let default_settle = dse_core::time_capture::TimeCaptureConfig::default()
        .settle_window
        .as_secs();
    let settle = |s: &CdcCaptureSpec| s.settle_window_secs.unwrap_or(default_settle);
    keys.into_iter()
        .filter(|k| a.get(*k).unwrap_or(&Value::Null) != b.get(*k).unwrap_or(&Value::Null))
        .filter(|k| match k.as_str() {
            "settle_window_secs" => settle(new) < settle(old),
            f => !CDC_CAPTURE_TUNING_FIELDS.contains(&f),
        })
        .map(|k| format!("cdc_capture.{k}"))
        .collect()
}

/// Names of physical source-identity fields that differ between `old` and `new`, sorted.
/// Changing these on a source referenced by one or more configured tables would silently
/// repoint live tables to a different physical source outside the approval workflow.
pub fn source_identity_changes(old: &SourceConfig, new: &SourceConfig) -> Vec<&'static str> {
    let mut changed = Vec::new();
    if old.default_owner != new.default_owner {
        changed.push("default_owner");
    }
    if old.dsn != new.dsn {
        changed.push("dsn");
    }
    if old.kind != new.kind {
        changed.push("kind");
    }
    changed
}

/// Names of the identity-level fields (see [`requires_approval`]) that differ between `old`
/// and `new`, sorted. Empty means a single operator may apply the edit. `cdc_capture` is
/// checked per sub-field ([`CDC_CAPTURE_TUNING_FIELDS`]).
pub fn identity_changes(old: &SyncTableConfig, new: &SyncTableConfig) -> Vec<String> {
    let a = serde_json::to_value(old).unwrap_or(Value::Null);
    let b = serde_json::to_value(new).unwrap_or(Value::Null);
    let (Some(a), Some(b)) = (a.as_object(), b.as_object()) else {
        return vec!["<unserializable>".into()];
    };
    let mut keys: BTreeSet<&String> = a.keys().collect();
    keys.extend(b.keys());
    let mut out: Vec<String> = keys
        .into_iter()
        .filter(|k| {
            k.as_str() != "cdc_capture"
                && requires_approval(k)
                && a.get(*k).unwrap_or(&Value::Null) != b.get(*k).unwrap_or(&Value::Null)
        })
        .cloned()
        .collect();
    out.extend(cdc_capture_identity_changes(
        &old.cdc_capture,
        &new.cdc_capture,
    ));
    out.sort();
    out
}

impl SyncTableConfig {
    /// How the Oracle description of this table is built (GC-01, GO-07): `uk_cols` is the raw
    /// unique key (it must match a PK, unique constraint or unique index and its columns must
    /// be `NOT NULL`, checked against the dictionary at bootstrap) and `number_overrides` the
    /// per-column `NUMBER` mapping. Every place that describes the table (bootstrap in server
    /// and worker, mirrors, DQ) must use this, so the key never differs between them.
    pub fn schema_options(&self) -> SourceSchemaOptions {
        let uk: Vec<String> = self
            .uk_cols
            .iter()
            .map(|c| c.trim().to_string())
            .filter(|c| !c.is_empty())
            .collect();
        SourceSchemaOptions {
            number_overrides: self.number_overrides.clone(),
            unique_key: (!uk.is_empty()).then_some(uk),
        }
    }

    pub fn is_time_capture(&self) -> bool {
        self.cdc_capture.mode == dse_core::CdcCaptureMode::Time
    }

    /// Deduplicated list of all known source columns (`uk_cols`, `seq_column`, and
    /// `source_columns`) used to validate metadata column name collisions.
    pub fn all_source_columns(&self) -> Vec<String> {
        let mut seen = BTreeSet::new();
        let mut out = Vec::new();
        for c in self
            .uk_cols
            .iter()
            .chain(self.seq_column.iter())
            .chain(self.source_columns.iter())
        {
            let trimmed = c.trim();
            if !trimmed.is_empty() && seen.insert(trimmed.to_ascii_lowercase()) {
                out.push(trimmed.to_string());
            }
        }
        out
    }

    pub fn validate(&self) -> Result<()> {
        validate_slug("sync table name", &self.name)?;
        if self.source.trim().is_empty() {
            return Err(Error::InvalidInput("source is required".into()));
        }
        if self.src_table.trim().is_empty() {
            return Err(Error::InvalidInput("src_table is required".into()));
        }
        if self.uk_cols.is_empty() {
            return Err(Error::InvalidInput(
                "at least one unique key column is required".into(),
            ));
        }
        match self.mode.as_str() {
            "cdc" => {
                if self
                    .cdc_table
                    .as_deref()
                    .map(str::trim)
                    .unwrap_or("")
                    .is_empty()
                {
                    return Err(Error::InvalidInput(
                        "cdc_table is required when mode is 'cdc'".into(),
                    ));
                }
            }
            "batch_incr" => {
                if self
                    .seq_column
                    .as_deref()
                    .map(str::trim)
                    .unwrap_or("")
                    .is_empty()
                {
                    return Err(Error::InvalidInput(
                        "seq_column is required when mode is 'batch_incr'".into(),
                    ));
                }
            }
            "batch_full" => {}
            other => {
                return Err(Error::InvalidInput(format!(
                    "mode must be cdc, batch_incr, or batch_full (got '{other}')"
                )));
            }
        }
        match self.group_commit.as_str() {
            "off" => {}
            "sync" => {
                if self.two_phase_commit {
                    return Err(Error::InvalidInput(
                        "group_commit='sync' cannot be combined with two_phase_commit=true".into(),
                    ));
                }
            }
            other => {
                return Err(Error::InvalidInput(format!(
                    "group_commit must be 'off' or 'sync' (got '{other}'; 'async' is forbidden)"
                )));
            }
        }
        if self.meta_columns_version == 0 {
            return Err(Error::InvalidInput(
                "meta_columns_version must be >= 1".into(),
            ));
        }
        if let Some(ms) = self.max_wait_ms {
            dse_core::batching::validate_max_wait_ms(ms)?;
        }
        self.tuning.validate()?;
        self.cdc_capture.validate()?;
        let mut seen = BTreeSet::new();
        for (col, mapping) in &self.number_overrides {
            let c = col.trim();
            if c.is_empty() {
                return Err(Error::InvalidInput(
                    "number_overrides has an empty column name".into(),
                ));
            }
            if !seen.insert(c.to_ascii_uppercase()) {
                return Err(Error::InvalidInput(format!(
                    "number_overrides names column {c} twice"
                )));
            }
            mapping.arrow_type()?;
        }
        self.key_reconcile.validate(&self.mode)?;
        if self.is_time_capture() && self.mode != "cdc" {
            return Err(Error::InvalidInput(
                "cdc_capture mode 'time' needs mode 'cdc'".into(),
            ));
        }
        let src_cols = self.all_source_columns();
        let src_refs: Vec<&str> = src_cols.iter().map(String::as_str).collect();
        self.meta_columns.validate(&src_refs)?;
        self.layout.validate(&self.uk_cols)?;
        if self.layout.log_retention_days.is_some() {
            validate_slug(
                "log retention schedule name (table name too long)",
                &log_retention_schedule_name(&self.name),
            )?;
        }
        Ok(())
    }

    /// The log purge schedule `layout.log_retention_days` asks for (`None` without one): daily
    /// at 03:17 UTC, `drop_partition` of log partitions older than the retention.
    pub fn log_retention_schedule(&self) -> Option<ScheduleConfig> {
        let days = self.layout.log_retention_days?;
        Some(ScheduleConfig {
            name: log_retention_schedule_name(&self.name),
            sync_table: Some(self.name.clone()),
            job_kind: "purge".into(),
            cron: "17 3 * * *".into(),
            timezone: "UTC".into(),
            misfire_policy: "run_once".into(),
            overlap_policy: "skip".into(),
            paused: false,
            params: Some(serde_json::json!({
                "target": "log",
                "method": "drop_partition",
                "retention_days": days,
            })),
        })
    }
}

/// Name of the log purge schedule created for a table's `layout.log_retention_days`.
pub fn log_retention_schedule_name(table: &str) -> String {
    format!("{table}-log-retention")
}

/// Stable 64-bit FNV-1a of a table name (not `std`'s hasher: the value must not change
/// between builds, it decides when a schedule fires).
fn stable_name_hash(name: &str) -> u64 {
    name.bytes().fold(0xcbf2_9ce4_8422_2325, |h, b| {
        (h ^ u64::from(b)).wrapping_mul(0x0100_0000_01b3)
    })
}

/// `(name suffix, cron with seconds, params)` of the default Reconcile schedules of a CDC table.
/// The 5-minute one has no `window_minutes`: it resumes from the persisted reconcile watermark,
/// which only a non-windowed run creates and advances (time-mode Oracle CDC purge waits on it).
/// The daily one re-checks the last 24 hours, clamped to the purged bound (retention may be
/// shorter than a day). Staggered per table so N tables do not hit Oracle and Doris in the same second:
/// the 5-minute one fires at minute `o` of every 5 (o in 0..5) and second `s` (0..60); the daily
/// one at a minute in 03:00-03:59 and a second, all derived from a stable hash of the name.
pub fn default_reconcile_schedules(table: &str) -> [(&'static str, String, Option<Value>); 2] {
    let h = stable_name_hash(table);
    let offset = h % 5;
    let sec = (h / 5) % 60;
    let daily_min = (h / 300) % 60;
    let daily_sec = (h / 18_000) % 60;
    [
        ("5m", format!("{sec} {offset}-59/5 * * * *"), None),
        (
            "daily",
            format!("{daily_sec} {daily_min} 3 * * *"),
            Some(serde_json::json!({"window_minutes": 1440, "clamp_to_retention": true})),
        ),
    ]
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ScheduleConfig {
    pub name: String,
    pub sync_table: Option<String>,
    /// `batch_incr`, `full`, `reconcile`, `dq`, `purge`, `key_reconcile`
    pub job_kind: String,
    pub cron: String,
    pub timezone: String,
    /// `run_once` or `skip`
    pub misfire_policy: String,
    /// `skip`, `queue`, or `cancel_old`
    pub overlap_policy: String,
    pub paused: bool,
    /// Optional job-specific schedule parameters (e.g. `{"checks": ["source_vs_raw_count",
    /// "source_vs_raw_fingerprint", "cdc_vs_log"]}` for `dq`, or `{"window_minutes": 60}` for
    /// `reconcile`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub params: Option<Value>,
}

impl ScheduleConfig {
    pub fn validate(&self) -> Result<()> {
        validate_slug("schedule name", &self.name)?;
        if !matches!(
            self.job_kind.as_str(),
            "cdc_stream" | "batch_incr" | "full" | "reconcile" | "dq" | "purge" | "key_reconcile"
        ) {
            return Err(Error::InvalidInput(format!(
                "invalid job_kind '{}'",
                self.job_kind
            )));
        }
        if !matches!(self.misfire_policy.as_str(), "run_once" | "skip") {
            return Err(Error::InvalidInput(format!(
                "invalid misfire_policy '{}'",
                self.misfire_policy
            )));
        }
        if !matches!(
            self.overlap_policy.as_str(),
            "skip" | "queue" | "cancel_old"
        ) {
            return Err(Error::InvalidInput(format!(
                "invalid overlap_policy '{}'",
                self.overlap_policy
            )));
        }
        // Validate cron expression + IANA timezone via dse_core::schedule::next_fire
        let _ = next_fire(&self.cron, &self.timezone, Utc::now())?;
        // Validate schedule parameters with the exact typed parser used at execution time.
        if self.params.is_some() {
            let table = self.sync_table.as_deref().unwrap_or(&self.name);
            self.build_job_spec(table, None)?;
        }
        Ok(())
    }

    /// Compute the next 5 fire times (formatted in the schedule's timezone) using `dse_core::schedule::next_fire`.
    pub fn next_five_fires(&self, from: DateTime<Utc>) -> Result<Vec<String>> {
        let tz = Tz::from_str(&self.timezone)
            .map_err(|_| Error::InvalidInput(format!("invalid timezone '{}'", self.timezone)))?;
        let mut out = Vec::with_capacity(5);
        let mut cursor = from;
        for _ in 0..5 {
            let fire = next_fire(&self.cron, &self.timezone, cursor)?;
            out.push(
                fire.with_timezone(&tz)
                    .format("%Y-%m-%d %H:%M %Z")
                    .to_string(),
            );
            cursor = fire;
        }
        Ok(out)
    }

    /// Build a [`dse_jobs::JobSpec`] for this schedule, applying any optional `params` overrides.
    pub fn build_job_spec(
        &self,
        target_table: &str,
        fire_at: Option<DateTime<Utc>>,
    ) -> Result<dse_jobs::JobSpec> {
        let mut spec =
            dse_jobs::JobSpec::from_schedule(&self.name, target_table, &self.job_kind, fire_at)?;
        if let Some(ref params) = self.params {
            match &mut spec.action {
                dse_jobs::JobAction::Dq(dq) => {
                    if let Some(checks_val) = params.get("checks").filter(|v| !v.is_null()) {
                        let arr = checks_val.as_array().ok_or_else(|| {
                            Error::InvalidInput(format!(
                                "invalid DQ checks parameter {checks_val}: expected array"
                            ))
                        })?;
                        let mut parsed = Vec::with_capacity(arr.len());
                        for item in arr {
                            let kind: dse_jobs::DqCheckKind = serde_json::from_value(item.clone())
                                .map_err(|e| {
                                    Error::InvalidInput(format!(
                                        "invalid DQ check kind {item}: {e}"
                                    ))
                                })?;
                            parsed.push(kind);
                        }
                        if !parsed.is_empty() {
                            dq.checks = parsed;
                        }
                    }
                    if let Some(seg_val) = params.get("segments").filter(|v| !v.is_null()) {
                        let seg = seg_val
                            .as_u64()
                            .and_then(|v| u32::try_from(v).ok())
                            .filter(|v| *v > 0)
                            .ok_or_else(|| {
                                Error::InvalidInput(format!("invalid DQ segments {seg_val}"))
                            })?;
                        dq.segments = Some(seg);
                    }
                    if let Some(lim_val) = params.get("sample_limit").filter(|v| !v.is_null()) {
                        let lim = lim_val
                            .as_u64()
                            .and_then(|v| usize::try_from(v).ok())
                            .ok_or_else(|| {
                                Error::InvalidInput(format!("invalid DQ sample_limit {lim_val}"))
                            })?;
                        dq.sample_limit = Some(lim);
                    }
                }
                dse_jobs::JobAction::KeyReconcile(kr) => {
                    if let Some(d) = params.get("dry_run").and_then(Value::as_bool) {
                        kr.dry_run = d;
                    }
                }
                dse_jobs::JobAction::Reconcile(rec) => {
                    if let Some(w) = params.get("window_minutes").and_then(Value::as_u64) {
                        rec.window_minutes = Some(w);
                    }
                    if let Some(m) = params.get("max_keys").and_then(Value::as_u64) {
                        rec.max_keys = Some(m);
                    }
                    if let Some(c) = params.get("clamp_to_retention").and_then(Value::as_bool) {
                        rec.clamp_to_retention = c;
                    }
                }
                // Scheduled purges are log partition retention only; raw, Oracle CDC and
                // backup purges go through two-person approval.
                dse_jobs::JobAction::Purge(p) => {
                    let target = match params.get("target").and_then(Value::as_str) {
                        Some(t) => dse_jobs::PurgeTarget::parse(t)?,
                        None => dse_jobs::PurgeTarget::Log,
                    };
                    if target != dse_jobs::PurgeTarget::Log {
                        return Err(Error::InvalidInput(format!(
                            "scheduled purge supports target log only (got {}); other \
                             purges need an approved request",
                            target.as_str()
                        )));
                    }
                    p.target = target;
                    if let Some(v) = params.get("retention_days") {
                        let days = v
                            .as_u64()
                            .and_then(|d| u32::try_from(d).ok())
                            .filter(|d| (1..=dse_core::layout::MAX_LOG_RETENTION_DAYS).contains(d))
                            .ok_or_else(|| {
                                Error::InvalidInput(format!("invalid retention_days {v}"))
                            })?;
                        p.retention_days = Some(days);
                    }
                    if let Some(m) = params.get("method").and_then(Value::as_str) {
                        if !matches!(m, "drop_partition" | "truncate_partition") {
                            return Err(Error::InvalidInput(format!(
                                "scheduled log purge method must be drop_partition or \
                                 truncate_partition (got {m})"
                            )));
                        }
                        p.method = Some(m.to_string());
                    }
                }
                _ => {}
            }
            spec.validate()?;
        }
        Ok(spec)
    }
}

#[derive(Debug, Clone)]
pub struct Versioned<T> {
    pub item: T,
    pub version: u64,
}

fn validate_slug(label: &str, name: &str) -> Result<()> {
    let trimmed = name.trim();
    if trimmed.is_empty()
        || trimmed.len() > 96
        || !trimmed
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'_' | b'-' | b'.'))
    {
        return Err(Error::InvalidInput(format!("invalid {label} '{name}'")));
    }
    Ok(())
}

/// Typed CRUD wrapper over `dse_core::traits::ConfigStore` preserving per-item optimistic versions.
#[derive(Clone)]
pub struct ConfigRepo {
    store: Arc<dyn ConfigStore>,
}

impl ConfigRepo {
    pub fn new(store: Arc<dyn ConfigStore>) -> Self {
        Self { store }
    }

    pub fn raw_store(&self) -> &dyn ConfigStore {
        &*self.store
    }

    pub fn raw_store_arc(&self) -> Arc<dyn ConfigStore> {
        Arc::clone(&self.store)
    }

    async fn add_index(&self, index_key: &str, name: &str) -> Result<()> {
        for _ in 0..8 {
            let cur = self.store.get(index_key).await?;
            let (expected, mut names): (Option<u64>, Vec<String>) = match cur {
                Some(entry) => (
                    Some(entry.version),
                    serde_json::from_value(entry.value)
                        .map_err(|e| Error::Backend(e.to_string()))?,
                ),
                None => (None, Vec::new()),
            };
            if names.iter().any(|n| n == name) {
                return Ok(());
            }
            names.push(name.to_string());
            names.sort();
            match self
                .store
                .put(index_key, expected, serde_json::json!(names))
                .await
            {
                Ok(_) => return Ok(()),
                Err(Error::Conflict) => continue,
                Err(e) => return Err(e),
            }
        }
        Err(Error::Conflict)
    }

    async fn list_index(&self, index_key: &str) -> Result<Vec<String>> {
        match self.store.get(index_key).await? {
            Some(entry) => {
                serde_json::from_value(entry.value).map_err(|e| Error::Backend(e.to_string()))
            }
            None => Ok(Vec::new()),
        }
    }

    // --- Sources ---
    pub async fn list_sources(&self) -> Result<Vec<Versioned<SourceConfig>>> {
        let mut out = Vec::new();
        for name in self.list_index(SOURCES_INDEX).await? {
            if let Some(v) = self.get_source(&name).await? {
                out.push(v);
            }
        }
        Ok(out)
    }

    /// Suspect-hole threshold (ms) of tables fed by `source` (the default when the source is
    /// unknown or sets none).
    pub async fn hole_suspect_after_ms(&self, source: &str) -> u64 {
        match self.get_source(source).await {
            Ok(Some(v)) => v.item.hole_suspect_after_ms(),
            _ => DEFAULT_HOLE_SUSPECT_AFTER_MS,
        }
    }

    /// [`Self::hole_suspect_after_ms`] of a table's source (the default without a table).
    pub async fn hole_suspect_after_ms_of(&self, table: Option<&SyncTableConfig>) -> u64 {
        match table {
            Some(t) => self.hole_suspect_after_ms(&t.source).await,
            None => DEFAULT_HOLE_SUSPECT_AFTER_MS,
        }
    }

    /// Suspect-hole threshold (ms) per source name, for pages that list many tables.
    pub async fn hole_suspect_after_by_source(&self) -> std::collections::HashMap<String, u64> {
        self.list_sources()
            .await
            .unwrap_or_default()
            .into_iter()
            .map(|v| (v.item.name.clone(), v.item.hole_suspect_after_ms()))
            .collect()
    }

    pub async fn get_source(&self, name: &str) -> Result<Option<Versioned<SourceConfig>>> {
        let Some(entry) = self.store.get(&format!("source:{name}")).await? else {
            return Ok(None);
        };
        let item: SourceConfig =
            serde_json::from_value(entry.value).map_err(|e| Error::Backend(e.to_string()))?;
        Ok(Some(Versioned {
            item,
            version: entry.version,
        }))
    }

    pub async fn put_source(
        &self,
        item: SourceConfig,
        expected: Option<u64>,
    ) -> Result<Versioned<SourceConfig>> {
        item.validate()?;
        let val = serde_json::to_value(&item).map_err(|e| Error::Backend(e.to_string()))?;
        let entry = self
            .store
            .put(&format!("source:{}", item.name), expected, val)
            .await?;
        self.add_index(SOURCES_INDEX, &item.name).await?;
        Ok(Versioned {
            item,
            version: entry.version,
        })
    }

    /// Names of configured tables that reference `source_name`, sorted.
    pub async fn tables_referencing_source(&self, source_name: &str) -> Result<Vec<String>> {
        let mut refs: Vec<String> = self
            .list_tables()
            .await?
            .into_iter()
            .filter(|t| t.item.source == source_name)
            .map(|t| t.item.name)
            .collect();
        refs.sort();
        Ok(refs)
    }

    // --- Sync Tables ---
    pub async fn list_tables(&self) -> Result<Vec<Versioned<SyncTableConfig>>> {
        let mut out = Vec::new();
        for name in self.list_index(TABLES_INDEX).await? {
            if let Some(v) = self.get_table(&name).await? {
                out.push(v);
            }
        }
        Ok(out)
    }

    pub async fn get_table(&self, name: &str) -> Result<Option<Versioned<SyncTableConfig>>> {
        let key = dse_pipeline::control::sync_table_config_key(name);
        let Some(entry) = self.store.get(&key).await? else {
            return Ok(None);
        };
        let item: SyncTableConfig =
            serde_json::from_value(entry.value).map_err(|e| Error::Backend(e.to_string()))?;
        Ok(Some(Versioned {
            item,
            version: entry.version,
        }))
    }

    pub async fn put_table(
        &self,
        item: SyncTableConfig,
        expected: Option<u64>,
    ) -> Result<Versioned<SyncTableConfig>> {
        self.put_table_inner(item, expected, false, None).await
    }

    /// Store an approved identity change and, in the same write, merge `reinit` into the
    /// table's re-initialization marker (GC-02). One write: a crash can never leave the new
    /// identity without its marker.
    pub(crate) async fn put_table_with_reinit(
        &self,
        item: SyncTableConfig,
        expected: u64,
        reinit: ReinitRequired,
    ) -> Result<Versioned<SyncTableConfig>> {
        self.put_table_inner(item, Some(expected), false, Some(reinit))
            .await
    }

    /// The table's re-initialization marker, if an approved identity change waits for one.
    pub async fn get_table_reinit(&self, name: &str) -> Result<Option<ReinitRequired>> {
        let key = dse_pipeline::control::sync_table_config_key(name);
        match self.store.get(&key).await? {
            Some(entry) => dse_pipeline::control::decode_reinit(&entry.value),
            None => Ok(None),
        }
    }

    /// An explicit pause (including an already paused table) revokes automatic resume.
    pub(crate) async fn set_table_paused(
        &self,
        mut item: SyncTableConfig,
        expected: u64,
        paused: bool,
    ) -> Result<Versioned<SyncTableConfig>> {
        item.paused = paused;
        self.put_table_inner(item, Some(expected), true, None).await
    }

    async fn put_table_inner(
        &self,
        item: SyncTableConfig,
        expected: Option<u64>,
        operator_action: bool,
        reinit: Option<ReinitRequired>,
    ) -> Result<Versioned<SyncTableConfig>> {
        item.validate()?;
        let key = dse_pipeline::control::sync_table_config_key(&item.name);
        let mut val = serde_json::to_value(&item).map_err(|e| Error::Backend(e.to_string()))?;
        let current = match expected {
            Some(version) => Some(
                self.store
                    .get(&key)
                    .await?
                    .filter(|row| row.version == version)
                    .ok_or(Error::Conflict)?,
            ),
            // An unconditional put still keeps the runtime fields of an existing record.
            None => self.store.get(&key).await?,
        };
        let mut marker = None;
        if let Some(current) = &current {
            let field = dse_pipeline::control::OOM_PAUSE_FIELD;
            if expected.is_some()
                && let Some(runtime) = current.value.get(field).filter(|v| v.is_object())
            {
                val[field] = runtime.clone();
                if operator_action || current.value["paused"] != val["paused"] {
                    val[field]["resume_at_ms"] = Value::Null;
                }
            }
            // The re-initialization marker is cleared only by DataInit or SwitchSource
            // (dse-pipeline), never by a config edit or import.
            marker = dse_pipeline::control::decode_reinit(&current.value)?;
        }
        if let Some(next) = reinit {
            marker = Some(ReinitRequired::merge(marker.as_ref(), next));
        }
        if let Some(m) = &marker {
            val[REINIT_FIELD] =
                serde_json::to_value(m).map_err(|e| Error::Backend(e.to_string()))?;
        }
        let entry = self.store.put(&key, expected, val).await?;
        self.add_index(TABLES_INDEX, &item.name).await?;
        Ok(Versioned {
            item,
            version: entry.version,
        })
    }

    // --- Schedules ---
    pub async fn list_schedules(&self) -> Result<Vec<Versioned<ScheduleConfig>>> {
        let mut out = Vec::new();
        let keys: Vec<String> = self
            .list_index(SCHEDULES_INDEX)
            .await?
            .into_iter()
            .map(|name| format!("schedule:{name}"))
            .collect();
        for entry in self.store.get_many(&keys).await?.into_iter().flatten() {
            let item =
                serde_json::from_value(entry.value).map_err(|e| Error::Backend(e.to_string()))?;
            out.push(Versioned {
                item,
                version: entry.version,
            });
        }
        Ok(out)
    }

    pub async fn get_schedule(&self, name: &str) -> Result<Option<Versioned<ScheduleConfig>>> {
        let Some(entry) = self.store.get(&format!("schedule:{name}")).await? else {
            return Ok(None);
        };
        let item: ScheduleConfig =
            serde_json::from_value(entry.value).map_err(|e| Error::Backend(e.to_string()))?;
        Ok(Some(Versioned {
            item,
            version: entry.version,
        }))
    }

    /// Create the log purge schedule of `table.layout.log_retention_days` if it does not exist
    /// yet. Idempotent and create-only: an existing schedule (possibly edited by an operator)
    /// keeps its cron and pause state. With `update_retention` (an approved change of the
    /// retention) an existing schedule of that name gets the new `retention_days`. Returns
    /// `None` without a retention, else whether this call wrote the schedule.
    pub async fn ensure_log_retention_schedule(
        &self,
        table: &SyncTableConfig,
        update_retention: bool,
    ) -> Result<Option<bool>> {
        let Some(schedule) = table.log_retention_schedule() else {
            return Ok(None);
        };
        let want = schedule.params.clone();
        match self.put_schedule(schedule, None).await {
            Ok(_) => Ok(Some(true)),
            Err(Error::Conflict) if update_retention => {
                let Some(mut current) = self
                    .get_schedule(&log_retention_schedule_name(&table.name))
                    .await?
                else {
                    return Ok(Some(false));
                };
                let days = want.as_ref().and_then(|p| p.get("retention_days")).cloned();
                let params = current
                    .item
                    .params
                    .get_or_insert_with(|| serde_json::json!({}));
                if current.item.job_kind != "purge" || params.get("retention_days") == days.as_ref()
                {
                    return Ok(Some(false));
                }
                params["retention_days"] = days.unwrap_or(Value::Null);
                self.put_schedule(current.item, Some(current.version))
                    .await?;
                Ok(Some(true))
            }
            Err(Error::Conflict) => Ok(Some(false)),
            Err(e) => Err(e),
        }
    }

    pub async fn put_schedule(
        &self,
        item: ScheduleConfig,
        expected: Option<u64>,
    ) -> Result<Versioned<ScheduleConfig>> {
        item.validate()?;
        let val = serde_json::to_value(&item).map_err(|e| Error::Backend(e.to_string()))?;
        let entry = self
            .store
            .put(&format!("schedule:{}", item.name), expected, val)
            .await?;
        self.add_index(SCHEDULES_INDEX, &item.name).await?;
        Ok(Versioned {
            item,
            version: entry.version,
        })
    }

    /// Create the default Reconcile schedules of a CDC table (GO-12 / GA-O7): an incremental
    /// watermark-resuming run (no `window_minutes`) every 5 minutes and a full-day window
    /// (1440 min) once a day. Idempotent: a schedule that
    /// already exists (also one an operator edited or paused) is left alone. Returns the names
    /// created. Other modes get none.
    pub async fn ensure_default_reconcile_schedules(
        &self,
        table: &SyncTableConfig,
    ) -> Result<Vec<String>> {
        if table.mode != "cdc" {
            return Ok(Vec::new());
        }
        let mut created = Vec::new();
        for (suffix, cron, params) in default_reconcile_schedules(&table.name) {
            let name = format!("{}_reconcile_{suffix}", table.name);
            if self.get_schedule(&name).await?.is_some() {
                continue;
            }
            let item = ScheduleConfig {
                name: name.clone(),
                sync_table: Some(table.name.clone()),
                job_kind: "reconcile".into(),
                cron,
                timezone: "UTC".into(),
                misfire_policy: "skip".into(),
                overlap_policy: "skip".into(),
                paused: false,
                params,
            };
            match self.put_schedule(item, None).await {
                Ok(_) => created.push(name),
                // Lost a race with a concurrent create: the schedule exists, which is the goal.
                Err(Error::Conflict) => {}
                Err(e) => return Err(e),
            }
        }
        Ok(created)
    }

    pub async fn config_version(&self) -> Result<u64> {
        self.store.config_version().await
    }

    // --- Table Bootstrap & Layout Drift Status ---
    pub async fn get_table_bootstrap(
        &self,
        table: &str,
    ) -> Result<Option<crate::bootstrap::TableBootstrapStatus>> {
        let key = format!("table_bootstrap:{}", table.trim());
        match self.store.get(&key).await? {
            Some(entry) => serde_json::from_value(entry.value)
                .map(Some)
                .map_err(|e| Error::Backend(e.to_string())),
            None => Ok(None),
        }
    }

    pub async fn put_table_bootstrap(
        &self,
        table: &str,
        status: &crate::bootstrap::TableBootstrapStatus,
    ) -> Result<()> {
        let key = format!("table_bootstrap:{}", table.trim());
        let val = serde_json::to_value(status).map_err(|e| Error::Backend(e.to_string()))?;
        for _ in 0..8 {
            let expected = self.store.get(&key).await?.map(|e| e.version);
            match self.store.put(&key, expected, val.clone()).await {
                Ok(_) => return Ok(()),
                Err(Error::Conflict) => continue,
                Err(e) => return Err(e),
            }
        }
        Err(Error::Conflict)
    }

    // --- Global Metadata Column Naming Profile ---
    pub async fn get_global_meta_profile(&self) -> Result<Versioned<MetaColumnNames>> {
        match self.store.get(META_GLOBAL_PROFILE_KEY).await? {
            Some(entry) => {
                let item: MetaColumnNames = serde_json::from_value(entry.value)
                    .map_err(|e| Error::Backend(e.to_string()))?;
                Ok(Versioned {
                    item,
                    version: entry.version,
                })
            }
            None => Ok(Versioned {
                item: MetaColumnNames::defaults(),
                version: 0,
            }),
        }
    }

    pub async fn put_global_meta_profile(
        &self,
        item: MetaColumnNames,
        expected: Option<u64>,
    ) -> Result<Versioned<MetaColumnNames>> {
        item.validate(&[])?;
        let expected_opt = expected.filter(|&v| v > 0);
        let val = serde_json::to_value(&item).map_err(|e| Error::Backend(e.to_string()))?;
        let entry = self
            .store
            .put(META_GLOBAL_PROFILE_KEY, expected_opt, val)
            .await?;
        Ok(Versioned {
            item,
            version: entry.version,
        })
    }

    // --- Notification Channels (webhook / smtp; secret references only) ---
    pub async fn list_notification_channels(
        &self,
    ) -> Result<Vec<Versioned<NotificationChannelConfig>>> {
        let names = self.list_index(NOTIFY_CHANNELS_INDEX).await?;
        let mut out = Vec::with_capacity(names.len());
        for name in names {
            if let Some(v) = self.get_notification_channel(&name).await? {
                out.push(v);
            }
        }
        Ok(out)
    }

    pub async fn get_notification_channel(
        &self,
        name: &str,
    ) -> Result<Option<Versioned<NotificationChannelConfig>>> {
        let Some(entry) = self.store.get(&format!("notify_channel:{name}")).await? else {
            return Ok(None);
        };
        let item: NotificationChannelConfig =
            serde_json::from_value(entry.value).map_err(|e| Error::Backend(e.to_string()))?;
        Ok(Some(Versioned {
            item,
            version: entry.version,
        }))
    }

    pub async fn put_notification_channel(
        &self,
        item: NotificationChannelConfig,
        expected: Option<u64>,
    ) -> Result<Versioned<NotificationChannelConfig>> {
        item.validate()?;
        let val = serde_json::to_value(&item).map_err(|e| Error::Backend(e.to_string()))?;
        let entry = self
            .store
            .put(&format!("notify_channel:{}", item.name), expected, val)
            .await?;
        self.add_index(NOTIFY_CHANNELS_INDEX, &item.name).await?;
        Ok(Versioned {
            item,
            version: entry.version,
        })
    }
}

fn default_min_severity() -> String {
    "info".into()
}

fn default_smtp_tls() -> String {
    "starttls".into()
}

fn default_rate_limit_per_min() -> u32 {
    30
}

fn default_dedup_window_secs() -> u64 {
    300
}

/// Persisted notification channel configuration (`webhook`, `teams`, or `smtp`).
///
/// Stores secret references (`webhook_secret_ref` / `smtp_password_secret_ref`) only; plaintext
/// credentials are rejected by [`NotificationChannelConfig::validate`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct NotificationChannelConfig {
    pub name: String,
    /// `webhook`, `teams`, or `smtp`
    pub kind: String,
    pub enabled: bool,
    /// `info`, `warning`, or `critical`
    #[serde(default = "default_min_severity")]
    pub min_severity: String,
    #[serde(default)]
    pub webhook_url: Option<String>,
    #[serde(default)]
    pub webhook_secret_ref: Option<String>,
    #[serde(default)]
    pub smtp_host: Option<String>,
    #[serde(default)]
    pub smtp_port: Option<u16>,
    #[serde(default)]
    pub smtp_username: Option<String>,
    #[serde(default)]
    pub smtp_password_secret_ref: Option<String>,
    #[serde(default)]
    pub smtp_from: Option<String>,
    #[serde(default)]
    pub smtp_to: Vec<String>,
    #[serde(default = "default_smtp_tls")]
    pub smtp_tls: String,
    #[serde(default = "default_rate_limit_per_min")]
    pub rate_limit_per_min: u32,
    #[serde(default = "default_dedup_window_secs")]
    pub dedup_window_secs: u64,
}

/// Reduce a URL to `scheme://host[:port]`, dropping user info, path, query and fragment
/// (which often carry the webhook's secret token). Non-URLs become `<redacted>`.
pub fn redact_url_to_origin(url: &str) -> String {
    let trimmed = url.trim();
    let Some((scheme, rest)) = trimmed.split_once("://") else {
        return "<redacted>".into();
    };
    let authority = rest.split(['/', '?', '#']).next().unwrap_or("");
    let host = authority.rsplit_once('@').map_or(authority, |(_, h)| h);
    if scheme.is_empty() || host.is_empty() {
        return "<redacted>".into();
    }
    let redacted_tail = if authority.len() < rest.len() || host.len() < authority.len() {
        "/<redacted>"
    } else {
        ""
    };
    format!("{scheme}://{host}{redacted_tail}")
}

impl NotificationChannelConfig {
    /// Copy with the webhook URL reduced to scheme and host, for callers who may see that a
    /// channel exists but not its full endpoint (roles that cannot operate: viewer, approver).
    pub fn redacted(&self) -> Self {
        let mut out = self.clone();
        out.webhook_url = self.webhook_url.as_deref().map(redact_url_to_origin);
        out
    }

    pub fn target_summary(&self) -> String {
        match self.kind.as_str() {
            "webhook" | "teams" => self.webhook_url.clone().unwrap_or_else(|| "-".into()),
            "smtp" => {
                let host = self.smtp_host.as_deref().unwrap_or("-");
                let port = self.smtp_port.unwrap_or(587);
                format!("{host}:{port} -> {}", self.smtp_to.join(", "))
            }
            _ => "-".into(),
        }
    }

    pub fn secret_ref_display(&self) -> String {
        match self.kind.as_str() {
            "webhook" | "teams" => self
                .webhook_secret_ref
                .clone()
                .filter(|s| !s.trim().is_empty())
                .unwrap_or_else(|| "-".into()),
            "smtp" => self
                .smtp_password_secret_ref
                .clone()
                .filter(|s| !s.trim().is_empty())
                .unwrap_or_else(|| "-".into()),
            _ => "-".into(),
        }
    }

    pub fn validate(&self) -> Result<()> {
        validate_slug("notification channel name", &self.name)?;
        dse_ops::AlertSeverity::parse(&self.min_severity)?;
        match self.kind.as_str() {
            "webhook" | "teams" => {
                let url = self
                    .webhook_url
                    .as_deref()
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
                    .ok_or_else(|| {
                        Error::InvalidInput(format!(
                            "webhook_url is required for {} channel",
                            self.kind
                        ))
                    })?;
                let cfg = dse_ops::WebhookConfig {
                    name: self.name.clone(),
                    url: url.to_string(),
                    secret_ref: self
                        .webhook_secret_ref
                        .as_deref()
                        .map(str::trim)
                        .filter(|s| !s.is_empty())
                        .map(str::to_string),
                    timeout_ms: 10_000,
                    extra_headers: Default::default(),
                };
                cfg.validate()?;
            }
            "smtp" => {
                let host = self
                    .smtp_host
                    .as_deref()
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
                    .ok_or_else(|| {
                        Error::InvalidInput("smtp_host is required for smtp channel".into())
                    })?;
                let port = self.smtp_port.unwrap_or(587);
                let from = self
                    .smtp_from
                    .as_deref()
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
                    .ok_or_else(|| {
                        Error::InvalidInput("smtp_from is required for smtp channel".into())
                    })?;
                let tls = dse_ops::SmtpTlsMode::parse(&self.smtp_tls)?;
                let cfg = dse_ops::SmtpConfig {
                    name: self.name.clone(),
                    host: host.to_string(),
                    port,
                    username: self
                        .smtp_username
                        .as_deref()
                        .map(str::trim)
                        .filter(|s| !s.is_empty())
                        .map(str::to_string),
                    password_secret_ref: self
                        .smtp_password_secret_ref
                        .as_deref()
                        .map(str::trim)
                        .filter(|s| !s.is_empty())
                        .map(str::to_string),
                    from: from.to_string(),
                    to: self.smtp_to.clone(),
                    tls,
                    timeout_ms: 15_000,
                };
                cfg.validate()?;
            }
            other => {
                return Err(Error::InvalidInput(format!(
                    "notification channel kind must be 'webhook', 'teams', or 'smtp' (got '{other}')"
                )));
            }
        }
        Ok(())
    }
}

/// Default suspect-hole threshold (1 hour, matching `docs/schema.md` `hole_suspect_after`).
pub const DEFAULT_HOLE_SUSPECT_AFTER_MS: u64 = 3_600_000;

impl SourceConfig {
    /// Suspect-hole threshold of tables fed by this source, in ms.
    pub fn hole_suspect_after_ms(&self) -> u64 {
        self.hole_suspect_after_secs
            .map_or(DEFAULT_HOLE_SUSPECT_AFTER_MS, |s| s.saturating_mul(1000))
    }
}

/// Parsed checkpoint status summary displayed on the Overview page and Approval previews.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct CheckpointSummary {
    pub has_checkpoint: bool,
    pub token: u64,
    pub epoch: u32,
    pub high_watermark: u64,
    pub hole_count: usize,
    pub suspect_hole_count: usize,
    pub last_batch_id: u64,
    pub applied_batch_id: u64,
    pub lag_seconds: Option<u64>,
    pub lag_display: String,
    pub source_name: Option<String>,
    pub rewind_apply_barrier: Option<u64>,
    pub capture_mode: dse_core::CdcCaptureMode,
    pub hw_ts_micros: Option<i64>,
    pub hw_ts_display: Option<String>,
    pub unsettled_buckets: usize,
    pub last_sweep_ms: Option<i64>,
    pub last_sweep_display: Option<String>,
    pub time_paused_reason: Option<String>,
    /// Alert code of the pause (`DSE-013`, `DSE-014`, or `unknown`), for console tags.
    pub time_paused_code: Option<String>,
    pub reconciled_through_micros: Option<i64>,
    pub reconciled_through_display: Option<String>,
}

fn format_utc_micros(us: i64) -> String {
    DateTime::<Utc>::from_timestamp_micros(us)
        .map(|dt| dt.to_rfc3339_opts(chrono::SecondsFormat::Secs, true))
        .unwrap_or_else(|| us.to_string())
}

fn format_utc_millis(ms: i64) -> String {
    DateTime::<Utc>::from_timestamp_millis(ms)
        .map(|dt| dt.to_rfc3339_opts(chrono::SecondsFormat::Secs, true))
        .unwrap_or_else(|| ms.to_string())
}

fn format_time_pause_reason(val: &Value) -> Option<String> {
    if val.is_null() {
        return None;
    }
    if let Ok(reason) = serde_json::from_value::<dse_core::time_capture::PauseReason>(val.clone()) {
        return match reason {
            dse_core::time_capture::PauseReason::RowsDeleted {
                bucket,
                oracle,
                ledger,
            } => Some(format!(
                "DSE-013: rows deleted in bucket {} (oracle={oracle}, ledger={ledger})",
                format_utc_micros(bucket)
            )),
            dse_core::time_capture::PauseReason::ClockSteppedBack {
                hw_ts_micros,
                db_now_micros,
            } => Some(format!(
                "DSE-014: database clock {} is far below hw_ts {}",
                format_utc_micros(db_now_micros),
                format_utc_micros(hw_ts_micros)
            )),
        };
    }
    // Unrecognised (newer or corrupt) reason: never label it as another code.
    let (code, kind) = dse_core::time_capture::pause_code_and_kind(val)?;
    Some(format!("{code}: paused ({kind}): {val}"))
}

#[derive(Deserialize)]
struct RawSavedHole {
    #[serde(default)]
    start: u64,
    #[serde(default)]
    end: u64,
    #[serde(default)]
    first_seen_ms: u64,
    #[serde(default)]
    suspect: Option<bool>,
}

impl CheckpointSummary {
    /// Parse a [`Checkpoint`] stored by `dse-engine` (or compatible JSON) into display metrics.
    pub fn from_checkpoint(
        cp: Option<&Checkpoint>,
        now: DateTime<Utc>,
        suspect_after_ms: u64,
    ) -> Self {
        let Some(cp) = cp else {
            return Self {
                has_checkpoint: false,
                lag_display: "-".into(),
                ..Self::default()
            };
        };
        let state = &cp.state;
        let hw = state.get("hw").and_then(Value::as_u64).unwrap_or(0);
        let epoch = state.get("epoch").and_then(Value::as_u64).unwrap_or(0) as u32;
        let last_batch_id = state
            .get("last_batch_id")
            .or_else(|| state.get("log_batch"))
            .and_then(Value::as_u64)
            .unwrap_or(0);
        let applied_batch_id = state
            .get("applied_batch_id")
            .or_else(|| state.get("applied_batch"))
            .and_then(Value::as_u64)
            .unwrap_or(0);

        let now_ms = u64::try_from(now.timestamp_millis()).unwrap_or(0);
        let mut hole_count = 0usize;
        let mut suspect_hole_count = 0usize;
        if let Some(arr) = state.get("holes").and_then(Value::as_array) {
            for item in arr {
                if let Ok(h) = serde_json::from_value::<RawSavedHole>(item.clone()) {
                    let span_len = if h.end >= h.start && h.start > 0 {
                        usize::try_from(h.end - h.start + 1).unwrap_or(1)
                    } else {
                        1
                    };
                    hole_count = hole_count.saturating_add(span_len);
                    let is_suspect = match h.suspect {
                        Some(flag) => flag,
                        None => {
                            h.first_seen_ms > 0
                                && now_ms.saturating_sub(h.first_seen_ms) >= suspect_after_ms
                        }
                    };
                    if is_suspect {
                        suspect_hole_count = suspect_hole_count.saturating_add(span_len);
                    }
                }
            }
        }

        let tc_obj = state.get("time_capture").and_then(Value::as_object);
        let capture_mode = if tc_obj.is_some() {
            dse_core::CdcCaptureMode::Time
        } else {
            dse_core::CdcCaptureMode::Serial
        };
        let hw_ts_micros = tc_obj.and_then(|tc| tc.get("hw_ts_micros").and_then(Value::as_i64));
        let hw_ts_utc_micros = state
            .get("hw_ts_micros_min")
            .and_then(Value::as_i64)
            .or(hw_ts_micros);
        let hw_ts_display = hw_ts_utc_micros.map(format_utc_micros);
        let unsettled_buckets = tc_obj
            .and_then(|tc| tc.get("ledger").and_then(Value::as_object))
            .map_or(0, |m| m.len());
        let last_sweep_ms = tc_obj.and_then(|tc| tc.get("last_sweep_ms").and_then(Value::as_i64));
        let last_sweep_display = last_sweep_ms.map(format_utc_millis);
        let paused_value = tc_obj.and_then(|tc| tc.get("paused_reason"));
        let time_paused_reason = paused_value.and_then(format_time_pause_reason);
        let time_paused_code = paused_value
            .and_then(dse_core::time_capture::pause_code_and_kind)
            .map(|(code, _)| code);
        let reconciled_through_micros = state
            .get("reconciled_through_micros")
            .and_then(Value::as_i64);
        let reconciled_through_display = reconciled_through_micros.map(format_utc_micros);

        // Compute lag display from explicit lag_seconds, time-capture hw_ts,
        // last_cdc_created_at_ms / updated_at_ms, Snowflake timestamp embedded in
        // applied_batch_id (bits 22..63 when >= 2020-01-01 UTC), or pending unapplied batches.
        const MIN_EPOCH_MS_2020: u64 = 1_577_836_800_000;
        let lag_seconds = if let Some(s) = state.get("lag_seconds").and_then(Value::as_u64) {
            Some(s)
        } else if capture_mode == dse_core::CdcCaptureMode::Time
            && let Some(ts_us) = hw_ts_utc_micros
        {
            let diff_us = now.timestamp_micros().saturating_sub(ts_us).max(0) as u64;
            Some(diff_us / 1_000_000)
        } else if let Some(ts_ms) = state
            .get("last_cdc_created_at_ms")
            .or_else(|| state.get("updated_at_ms"))
            .or_else(|| state.get("incr_watermark_ms"))
            .and_then(Value::as_i64)
            .filter(|&v| v > 0)
        {
            let diff_ms = now.timestamp_millis().saturating_sub(ts_ms).max(0) as u64;
            Some(diff_ms / 1000)
        } else {
            let snowflake_ms = (applied_batch_id >> 22).max(last_batch_id >> 22);
            if snowflake_ms >= MIN_EPOCH_MS_2020 {
                let diff_ms = now_ms.saturating_sub(snowflake_ms);
                Some(diff_ms / 1000)
            } else {
                None
            }
        };

        let lag_display = match lag_seconds {
            Some(s) if s < 60 => format!("{s}s"),
            Some(s) if s < 3600 => format!("{}m {}s", s / 60, s % 60),
            Some(s) => format!("{}h {}m", s / 3600, (s % 3600) / 60),
            None if last_batch_id > applied_batch_id => {
                format!("Δ{}b", last_batch_id - applied_batch_id)
            }
            None => "0s".into(),
        };

        let source_name = state
            .get("source_name")
            .and_then(Value::as_str)
            .filter(|s| !s.is_empty())
            .map(str::to_string);
        let rewind_apply_barrier = state.get("rewind_apply_barrier").and_then(Value::as_u64);

        Self {
            has_checkpoint: true,
            token: cp.token,
            epoch,
            high_watermark: hw,
            hole_count,
            suspect_hole_count,
            last_batch_id,
            applied_batch_id,
            lag_seconds,
            lag_display,
            source_name,
            rewind_apply_barrier,
            capture_mode,
            hw_ts_micros,
            hw_ts_display,
            unsettled_buckets,
            last_sweep_ms,
            last_sweep_display,
            time_paused_reason,
            time_paused_code,
            reconciled_through_micros,
            reconciled_through_display,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use chrono::TimeZone;

    #[test]
    fn cdc_capture_mode_and_shrinking_settle_window_need_approval_tuning_does_not() {
        let serial: SyncTableConfig = serde_json::from_value(serde_json::json!({
            "name": "t", "source": "ora", "mode": "cdc", "src_table": "O.T",
            "cdc_table": "O.T_CDC", "uk_cols": ["ID"], "group_commit": "off",
            "two_phase_commit": false, "paused": false
        }))
        .unwrap();
        let mut time = serial.clone();
        time.cdc_capture = CdcCaptureSpec::time();
        assert_eq!(identity_changes(&serial, &time), vec!["cdc_capture.mode"]);
        assert_eq!(identity_changes(&time, &serial), vec!["cdc_capture.mode"]);
        // Tuning knobs and a wider settle window: single operator.
        let mut tuned = time.clone();
        tuned.cdc_capture.sweep_interval_secs = Some(30);
        tuned.cdc_capture.safety_lag_ms = Some(500);
        tuned.cdc_capture.max_span_secs = Some(60);
        tuned.cdc_capture.settle_window_secs = Some(4 * 3600);
        assert!(identity_changes(&time, &tuned).is_empty());
        // Narrower than the current (default 7200 s) window: approval.
        let mut narrow = time.clone();
        narrow.cdc_capture.settle_window_secs = Some(3600);
        assert_eq!(
            identity_changes(&time, &narrow),
            vec!["cdc_capture.settle_window_secs"]
        );
        assert!(identity_changes(&narrow, &time).is_empty());
        // The SCN order column changes what orders rows: approval.
        let mut scn = time.clone();
        scn.cdc_capture.scn_column = Some("CDC_SCN".into());
        assert_eq!(
            identity_changes(&time, &scn),
            vec!["cdc_capture.scn_column"]
        );
        // Mixed with a top-level identity field, sorted.
        let mut both = narrow.clone();
        both.src_table = "O.T2".into();
        assert_eq!(
            identity_changes(&time, &both),
            vec!["cdc_capture.settle_window_secs", "src_table"]
        );
    }

    /// Key reconcile: off by default, batch_incr only, bounded, and identity-level.
    #[test]
    fn key_reconcile_is_batch_incr_only_and_needs_approval() {
        let base: SyncTableConfig = serde_json::from_value(serde_json::json!({
            "name": "orders", "source": "ora", "mode": "batch_incr", "seq_column": "UPDATED_AT",
            "src_table": "APP.ORDERS", "uk_cols": ["ID"], "group_commit": "off",
            "two_phase_commit": false, "paused": false
        }))
        .unwrap();
        assert!(!base.key_reconcile.enabled, "off by default");
        assert!(
            serde_json::to_value(&base)
                .unwrap()
                .get("key_reconcile")
                .is_none()
        );
        let mut on = base.clone();
        on.key_reconcile.enabled = true;
        on.validate().unwrap();
        assert_eq!(identity_changes(&base, &on), vec!["key_reconcile"]);
        assert!(requires_approval("key_reconcile"));
        let mut cdc = on.clone();
        cdc.mode = "cdc".into();
        cdc.cdc_table = Some("APP.ORDERS_CDC".into());
        let err = cdc.validate().unwrap_err().to_string();
        assert!(err.contains("cdc tables already receive deletes"), "{err}");
        for bad in [
            KeyReconcileSpec {
                slices: Some(0),
                ..on.key_reconcile.clone()
            },
            KeyReconcileSpec {
                mass_delete_per_mille: Some(1001),
                ..on.key_reconcile.clone()
            },
            KeyReconcileSpec {
                mass_delete_max: Some(KEY_RECONCILE_MAX_REPAIR + 1),
                ..on.key_reconcile.clone()
            },
            KeyReconcileSpec {
                repair_missing: true,
                ..on.key_reconcile.clone()
            },
        ] {
            assert!(bad.validate("batch_incr").is_err(), "{bad:?}");
        }
        assert!(
            serde_json::from_value::<KeyReconcileSpec>(
                serde_json::json!({"enabled": true, "hard_delete": true})
            )
            .is_err(),
            "unknown fields (no hard delete) are rejected"
        );
    }

    #[tokio::test]
    async fn default_reconcile_schedules_are_created_once_for_cdc_tables_only() {
        let repo = ConfigRepo::new(Arc::new(dse_coord_local::Local::default()));
        let cdc: SyncTableConfig = serde_json::from_value(serde_json::json!({
            "name": "lot", "source": "ora", "mode": "cdc", "src_table": "O.T",
            "cdc_table": "O.T_CDC", "uk_cols": ["ID"], "group_commit": "off",
            "two_phase_commit": false, "paused": false
        }))
        .unwrap();
        let created = repo.ensure_default_reconcile_schedules(&cdc).await.unwrap();
        assert_eq!(created, vec!["lot_reconcile_5m", "lot_reconcile_daily"]);
        let five = repo
            .get_schedule("lot_reconcile_5m")
            .await
            .unwrap()
            .unwrap();
        // Not windowed: only such a run creates the reconcile watermark (purge waits on it).
        assert!(five.item.params.is_none());
        let spec = five.item.build_job_spec("lot", None).unwrap();
        assert!(
            matches!(spec.action, dse_jobs::JobAction::Reconcile(ref r) if r.window_minutes.is_none())
        );
        let daily = repo
            .get_schedule("lot_reconcile_daily")
            .await
            .unwrap()
            .unwrap();
        let spec = daily.item.build_job_spec("lot", None).unwrap();
        assert!(matches!(spec.action, dse_jobs::JobAction::Reconcile(ref r)
            if r.window_minutes == Some(1440) && r.clamp_to_retention));
        assert_eq!(five.item.sync_table.as_deref(), Some("lot"));
        // Operator edits survive a second call (idempotent, never overwrites).
        let mut edited = five.item.clone();
        edited.paused = true;
        repo.put_schedule(edited, Some(five.version)).await.unwrap();
        assert!(
            repo.ensure_default_reconcile_schedules(&cdc)
                .await
                .unwrap()
                .is_empty()
        );
        assert!(
            repo.get_schedule("lot_reconcile_5m")
                .await
                .unwrap()
                .unwrap()
                .item
                .paused
        );
        let mut batch = cdc.clone();
        batch.name = "b".into();
        batch.mode = "batch_full".into();
        assert!(
            repo.ensure_default_reconcile_schedules(&batch)
                .await
                .unwrap()
                .is_empty()
        );
    }

    #[test]
    fn default_reconcile_schedules_are_staggered_deterministically_and_valid() {
        assert_eq!(
            default_reconcile_schedules("lot_hist"),
            default_reconcile_schedules("lot_hist")
        );
        let from = chrono::Utc.with_ymd_and_hms(2026, 12, 25, 0, 0, 0).unwrap();
        let (mut fives, mut dailies) = (
            std::collections::HashSet::new(),
            std::collections::HashSet::new(),
        );
        for i in 0..300 {
            let t = format!("tbl_{i}");
            let [(_, five, p5), (_, daily, p1440)] = default_reconcile_schedules(&t);
            assert!(p5.is_none() && p1440.is_some());
            let f1 = next_fire(&five, "UTC", from).unwrap();
            let f2 = next_fire(&five, "UTC", f1).unwrap();
            assert_eq!((f2 - f1).num_seconds(), 300, "{five}");
            fives.insert((f1.timestamp() % 300) as u32);
            let d = next_fire(&daily, "UTC", from).unwrap();
            let secs = (d - from).num_seconds();
            assert!((3 * 3600..4 * 3600).contains(&secs), "{daily} -> {d}");
            dailies.insert(secs);
        }
        // 300 tables spread over many distinct seconds (a fixed cron would give exactly 1).
        assert!(fives.len() > 100, "5m spread: {}", fives.len());
        assert!(dailies.len() > 200, "daily spread: {}", dailies.len());
    }

    #[tokio::test]
    async fn table_edit_preserves_oom_state_but_explicit_pause_revokes_auto_resume() {
        let store = Arc::new(dse_coord_local::Local::default());
        let repo = ConfigRepo::new(store.clone());
        let table: SyncTableConfig = serde_json::from_value(serde_json::json!({
            "name": "t", "source": "ora", "mode": "batch_full",
            "src_table": "T", "uk_cols": ["ID"], "group_commit": "off",
            "two_phase_commit": false, "paused": true
        }))
        .unwrap();
        let key = dse_pipeline::control::sync_table_config_key("t");
        let saved = repo.put_table(table.clone(), None).await.unwrap();
        let mut original = serde_json::to_value(&table).unwrap();
        original["oom_pause"] = serde_json::json!({"count": 2, "resume_at_ms": 10});
        let oom = store
            .put(&key, Some(saved.version), original)
            .await
            .unwrap();

        let edited = repo
            .put_table(table.clone(), Some(oom.version))
            .await
            .unwrap();
        assert_eq!(
            store.get(&key).await.unwrap().unwrap().value["oom_pause"]["resume_at_ms"],
            10
        );
        let paused = repo
            .set_table_paused(table, edited.version, true)
            .await
            .unwrap();
        assert_eq!(
            store.get(&key).await.unwrap().unwrap().value["oom_pause"],
            serde_json::json!({"count": 2, "resume_at_ms": null})
        );
        assert!(paused.item.paused);
    }

    #[test]
    fn sync_table_validation_enforces_mode_and_group_commit_rules() {
        let base = SyncTableConfig {
            name: "lot_hist".into(),
            source: "ora_mfga".into(),
            mode: "batch_incr".into(),
            src_table: "MFGA.LOT_HIST".into(),
            cdc_table: None,
            uk_cols: vec!["LOT_ID".into()],
            seq_column: None,
            group_commit: "off".into(),
            two_phase_commit: false,
            paused: false,
            source_columns: vec![],
            meta_columns: MetaColumnNames::defaults(),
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
        };
        assert!(base.validate().is_err());

        // Accepting the tied-order risk is identity-level (two-person approval), like the DST
        // risk; it is omitted from the stored JSON while false.
        let mut tied = base.clone();
        tied.accept_tied_order_risk = true;
        assert_eq!(
            identity_changes(&base, &tied),
            vec!["accept_tied_order_risk"]
        );
        assert!(requires_approval("accept_tied_order_risk"));
        assert!(
            serde_json::to_value(&base)
                .unwrap()
                .get("accept_tied_order_risk")
                .is_none()
        );

        // Accepting the NUMBER-watermark late-commit risk is identity-level too, and settable
        // through identity-change although absent from the stored JSON while false.
        let mut late = base.clone();
        late.accept_late_commit_risk = true;
        assert_eq!(
            identity_changes(&base, &late),
            vec!["accept_late_commit_risk"]
        );
        assert!(requires_approval("accept_late_commit_risk"));
        assert!(
            serde_json::to_value(&base)
                .unwrap()
                .get("accept_late_commit_risk")
                .is_none()
        );

        // Tuning is single-operator (not identity-level), validated with bounds, and stays out
        // of the stored JSON while unset, so existing configs are unchanged.
        let mut tuned = base.clone();
        tuned.tuning.poll_interval_ms = Some(1000);
        tuned.tuning.max_rows = Some(5000);
        assert!(identity_changes(&base, &tuned).is_empty());
        assert!(!requires_approval("tuning"));
        assert!(serde_json::to_value(&base).unwrap().get("tuning").is_none());
        assert_eq!(
            serde_json::to_value(&tuned).unwrap()["tuning"]["poll_interval_ms"],
            1000
        );
        let mut bad_tuning = tuned.clone();
        bad_tuning.tuning.max_rows = Some(1);
        bad_tuning.seq_column = Some("LAST_UPDATE_TIME".into());
        assert!(bad_tuning.validate().is_err());
        bad_tuning.tuning.max_rows = Some(5000);
        assert!(bad_tuning.validate().is_ok());

        let mut ok_incr = base.clone();
        ok_incr.seq_column = Some("LAST_UPDATE_TIME".into());
        assert!(ok_incr.validate().is_ok());

        let mut bad_gc = ok_incr.clone();
        bad_gc.group_commit = "sync".into();
        bad_gc.two_phase_commit = true;
        assert!(bad_gc.validate().is_err());

        let mut bad_async = ok_incr.clone();
        bad_async.group_commit = "async".into();
        assert!(bad_async.validate().is_err());

        let mut bad_cdc = base;
        bad_cdc.mode = "cdc".into();
        assert!(bad_cdc.validate().is_err());
        bad_cdc.cdc_table = Some("MFGA.LOT_HIST_CDC".into());
        assert!(bad_cdc.validate().is_ok());

        // Per-table max_wait_ms bounds: 200..=60_000 ms
        let mut mw = bad_cdc.clone();
        mw.max_wait_ms = Some(199);
        assert!(mw.validate().is_err());
        mw.max_wait_ms = Some(60_001);
        assert!(mw.validate().is_err());
        mw.max_wait_ms = Some(200);
        assert!(mw.validate().is_ok());
        mw.max_wait_ms = Some(60_000);
        assert!(mw.validate().is_ok());
        mw.max_wait_ms = Some(2_000);
        mw.validate().unwrap();
        // Time capture: knobs validated, CDC mode only.
        let mut tc = mw.clone();
        tc.mode = "cdc".into();
        tc.cdc_table = Some("MFGA.LOT_HIST_CDC".into());
        tc.cdc_capture = CdcCaptureSpec::time();
        tc.validate().unwrap();
        tc.cdc_capture.settle_window_secs = Some(90);
        assert!(tc.validate().is_err());
        tc.cdc_capture = CdcCaptureSpec::time();
        tc.mode = "batch_incr".into();
        tc.seq_column = Some("UPDATED_AT".into());
        assert!(tc.validate().is_err());
        let json = serde_json::to_value(&mw).unwrap();
        assert!(
            json.get("cdc_capture").is_none(),
            "serial tables keep the old JSON"
        );
        assert!(mw.validate().is_ok());
    }

    #[test]
    fn source_validation_rejects_fixed_offset_and_accepts_iana_tz() {
        let mut src = SourceConfig {
            name: "ora_mfga".into(),
            kind: "oracle".into(),
            source_group: Some("mfg".into()),
            dsn: "127.0.0.1:11521/FREEPDB1".into(),
            username: "DSE_READER".into(),
            secret_ref: "oracle/mfga".into(),
            timezone: "+08:00".into(),
            change_probe: true,
            enabled: true,
            default_owner: None,
            hole_suspect_after_secs: None,
        };
        assert!(src.validate().is_err());
        src.timezone = "Asia/Taipei".into();
        assert!(src.validate().is_ok());
    }

    #[test]
    fn schedule_computes_five_chronological_fire_times() {
        let sch = ScheduleConfig {
            name: "every_30m".into(),
            sync_table: Some("lot_hist".into()),
            job_kind: "batch_incr".into(),
            cron: "0,30 * * * *".into(),
            timezone: "Asia/Taipei".into(),
            misfire_policy: "run_once".into(),
            overlap_policy: "skip".into(),
            paused: false,
            params: None,
        };
        assert!(sch.validate().is_ok());
        let start = Utc.with_ymd_and_hms(2026, 6, 1, 0, 0, 0).unwrap();
        let fires = sch.next_five_fires(start).unwrap();
        assert_eq!(fires.len(), 5);
        assert_eq!(fires[0], "2026-06-01 08:30 CST");
        assert_eq!(fires[4], "2026-06-01 10:30 CST");
    }

    #[test]
    fn source_validation_rejects_inline_credentials_and_raw_passwords() {
        let mut src = SourceConfig {
            name: "ora_mfga".into(),
            kind: "oracle".into(),
            source_group: Some("mfg".into()),
            dsn: "postgres://user:rawpass@127.0.0.1:5432/db".into(),
            username: "DSE_READER".into(),
            secret_ref: "env:DSE_ORACLE_PASS".into(),
            timezone: "Asia/Taipei".into(),
            change_probe: false,
            enabled: true,
            default_owner: None,
            hole_suspect_after_secs: None,
        };
        assert!(src.validate().is_err());

        src.dsn = "127.0.0.1:11521/FREEPDB1".into();
        src.secret_ref = "password=supersecret".into();
        assert!(src.validate().is_err());

        src.secret_ref = "my secret with spaces".into();
        assert!(src.validate().is_err());

        src.secret_ref = "env:DSE_ORACLE_MFGA_PASSWORD".into();
        assert!(src.validate().is_ok());
    }

    #[test]
    fn checkpoint_summary_parses_hw_holes_suspect_holes_and_lag() {
        let now = Utc.with_ymd_and_hms(2026, 12, 18, 12, 0, 0).unwrap();
        let old_ms = (now.timestamp_millis() - 4_000_000) as u64; // > 1h ago -> suspect
        let fresh_ms = (now.timestamp_millis() - 30_000) as u64; // 30s ago -> not suspect
        let cp = Checkpoint {
            table: "lot_hist".into(),
            token: 7,
            state: serde_json::json!({
                "source_name": "MFGA",
                "epoch": 2,
                "hw": 12345,
                "holes": [
                    { "start": 100, "end": 101, "first_seen_ms": old_ms },
                    { "start": 200, "end": 200, "first_seen_ms": fresh_ms }
                ],
                "last_batch_id": 900,
                "applied_batch_id": 899,
                "last_cdc_created_at_ms": now.timestamp_millis() - 42_000
            }),
        };
        let sum = CheckpointSummary::from_checkpoint(Some(&cp), now, DEFAULT_HOLE_SUSPECT_AFTER_MS);
        assert!(sum.has_checkpoint);
        assert_eq!(sum.token, 7);
        assert_eq!(sum.epoch, 2);
        assert_eq!(sum.high_watermark, 12345);
        assert_eq!(sum.hole_count, 3);
        assert_eq!(sum.suspect_hole_count, 2);
        assert_eq!(sum.last_batch_id, 900);
        assert_eq!(sum.applied_batch_id, 899);
        assert_eq!(sum.lag_seconds, Some(42));
        assert_eq!(sum.lag_display, "42s");
        assert_eq!(sum.capture_mode, dse_core::CdcCaptureMode::Serial);
        assert!(sum.hw_ts_micros.is_none());
    }

    #[test]
    fn checkpoint_summary_parses_time_capture_state_and_paused_reason() {
        let now = Utc.with_ymd_and_hms(2026, 12, 23, 1, 0, 0).unwrap();
        let hw_us = Utc
            .with_ymd_and_hms(2026, 12, 23, 0, 59, 30)
            .unwrap()
            .timestamp_micros();
        let bucket_us = Utc
            .with_ymd_and_hms(2026, 12, 23, 0, 58, 0)
            .unwrap()
            .timestamp_micros();
        let sweep_ms = Utc
            .with_ymd_and_hms(2026, 12, 23, 0, 59, 40)
            .unwrap()
            .timestamp_millis();
        let recon_us = Utc
            .with_ymd_and_hms(2026, 12, 23, 0, 0, 0)
            .unwrap()
            .timestamp_micros();
        let cp = Checkpoint {
            table: "orders_time".into(),
            token: 11,
            state: serde_json::json!({
                "source_name": "MFGA",
                "epoch": 3,
                "hw": 0,
                "holes": [],
                "last_batch_id": 500,
                "applied_batch_id": 500,
                "hw_ts_micros_min": hw_us,
                "reconciled_through_micros": recon_us,
                "time_capture": {
                    "hw_ts_micros": hw_us,
                    "ledger": {
                        "1766451480000000": 10,
                        "1766451540000000": 4
                    },
                    "last_sweep_ms": sweep_ms,
                    "paused_reason": {
                        "kind": "rows_deleted",
                        "bucket": bucket_us,
                        "oracle": 7,
                        "ledger": 10
                    }
                }
            }),
        };
        let sum = CheckpointSummary::from_checkpoint(Some(&cp), now, DEFAULT_HOLE_SUSPECT_AFTER_MS);
        assert!(sum.has_checkpoint);
        assert_eq!(sum.capture_mode, dse_core::CdcCaptureMode::Time);
        assert_eq!(sum.hw_ts_micros, Some(hw_us));
        assert_eq!(sum.hw_ts_display.as_deref(), Some("2026-12-23T00:59:30Z"));
        assert_eq!(sum.lag_seconds, Some(30));
        assert_eq!(sum.lag_display, "30s");
        assert_eq!(sum.unsettled_buckets, 2);
        assert_eq!(sum.last_sweep_ms, Some(sweep_ms));
        assert_eq!(
            sum.last_sweep_display.as_deref(),
            Some("2026-12-23T00:59:40Z")
        );
        assert_eq!(
            sum.reconciled_through_display.as_deref(),
            Some("2026-12-23T00:00:00Z")
        );
        assert_eq!(sum.time_paused_code.as_deref(), Some("DSE-013"));
        let paused = sum.time_paused_reason.as_deref().unwrap();
        assert!(paused.contains("DSE-013"));
        assert!(paused.contains("oracle=7"));
        assert!(paused.contains("ledger=10"));
    }

    #[test]
    fn checkpoint_summary_shows_the_actual_pause_code_not_always_dse_013() {
        let now = Utc.with_ymd_and_hms(2026, 12, 23, 1, 0, 0).unwrap();
        let summary = |reason: serde_json::Value| {
            let cp = Checkpoint {
                table: "orders_time".into(),
                token: 1,
                state: serde_json::json!({
                    "hw": 0,
                    "hw_ts_micros_min": 1_766_451_570_000_000i64,
                    "time_capture": {
                        "hw_ts_micros": 1_766_451_570_000_000i64,
                        "ledger": {},
                        "paused_reason": reason
                    }
                }),
            };
            CheckpointSummary::from_checkpoint(Some(&cp), now, DEFAULT_HOLE_SUSPECT_AFTER_MS)
        };
        let stepped = summary(serde_json::json!({
            "kind": "clock_stepped_back",
            "hw_ts_micros": 1_766_451_570_000_000i64,
            "db_now_micros": 1_766_440_000_000_000i64
        }));
        assert_eq!(stepped.time_paused_code.as_deref(), Some("DSE-014"));
        let reason = stepped.time_paused_reason.unwrap();
        assert!(reason.starts_with("DSE-014: database clock"), "{reason}");
        assert!(!reason.contains("DSE-013"), "{reason}");

        let unknown = summary(serde_json::json!({"kind": "future_thing"}));
        assert_eq!(unknown.time_paused_code.as_deref(), Some("unknown"));
        let reason = unknown.time_paused_reason.unwrap();
        assert!(
            reason.starts_with("unknown: paused (future_thing)"),
            "{reason}"
        );

        let running = summary(serde_json::Value::Null);
        assert_eq!(running.time_paused_code, None);
        assert_eq!(running.time_paused_reason, None);

        let api = crate::api::ApiCheckpointStatus::from(summary(serde_json::json!({
            "kind": "rows_deleted", "bucket": 0, "oracle": 1, "ledger": 2
        })));
        assert_eq!(api.time_paused_code.as_deref(), Some("DSE-013"));
    }

    #[test]
    fn source_hole_suspect_after_is_bounded_and_defaults_to_one_hour() {
        let mut src = SourceConfig {
            name: "ora_a".into(),
            kind: "oracle".into(),
            source_group: None,
            dsn: "db:1521/svc".into(),
            username: "u".into(),
            secret_ref: "env:P".into(),
            timezone: "Asia/Taipei".into(),
            change_probe: false,
            enabled: true,
            default_owner: None,
            hole_suspect_after_secs: None,
        };
        src.validate().unwrap();
        assert_eq!(src.hole_suspect_after_ms(), DEFAULT_HOLE_SUSPECT_AFTER_MS);
        assert!(
            serde_json::to_value(&src)
                .unwrap()
                .get("hole_suspect_after_secs")
                .is_none()
        );
        src.hole_suspect_after_secs = Some(7200);
        src.validate().unwrap();
        assert_eq!(src.hole_suspect_after_ms(), 7_200_000);
        src.hole_suspect_after_secs = Some(59);
        assert!(src.validate().is_err());
        src.hole_suspect_after_secs = Some(8 * 24 * 3600);
        assert!(src.validate().is_err());
    }

    fn layout_table() -> SyncTableConfig {
        SyncTableConfig {
            name: "lot_hist".into(),
            source: "ora_mfga".into(),
            mode: "batch_incr".into(),
            src_table: "MFGA.LOT_HIST".into(),
            cdc_table: None,
            uk_cols: vec!["LOT_ID".into(), "TX_TIME".into()],
            seq_column: Some("UPDATED_AT".into()),
            group_commit: "off".into(),
            two_phase_commit: false,
            paused: false,
            source_columns: vec![],
            meta_columns: MetaColumnNames::defaults(),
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

    /// GO-08 / G21: the raw partition column must be a key column, and the layout is
    /// identity-level (changing it needs approval; it takes effect at the next DataInit).
    #[test]
    fn table_layout_is_validated_and_identity_level() {
        use dse_core::{PartitionGranularity, RawPartition};
        let base = layout_table();
        base.validate().unwrap();
        assert!(serde_json::to_value(&base).unwrap().get("layout").is_none());
        let mut part = base.clone();
        part.layout.raw_partition = Some(RawPartition::new("tx_time", PartitionGranularity::Day));
        part.validate().unwrap();
        assert_eq!(identity_changes(&base, &part), vec!["layout"]);
        assert!(requires_approval("layout"));
        let mut month = part.clone();
        month.layout.raw_partition =
            Some(RawPartition::new("TX_TIME", PartitionGranularity::Month));
        assert_eq!(identity_changes(&part, &month), vec!["layout"]);
        let mut bad = base.clone();
        bad.layout.raw_partition = Some(RawPartition::new("QTY", PartitionGranularity::Day));
        assert!(
            bad.validate()
                .unwrap_err()
                .to_string()
                .contains("unique key")
        );
        let mut ret = base.clone();
        ret.layout.log_retention_days = Some(0);
        assert!(ret.validate().is_err());
        ret.layout.log_retention_days = Some(30);
        ret.validate().unwrap();
        assert_eq!(identity_changes(&base, &ret), vec!["layout"]);
        let mut long = ret.clone();
        long.name = "x".repeat(90);
        assert!(
            long.validate().is_err(),
            "schedule name would exceed 96 chars"
        );
    }

    /// The retention schedule is a daily log `drop_partition` purge, created once (an existing
    /// one, possibly edited by an operator, is left alone) and updated only on an approved
    /// retention change. Scheduled purges accept log targets only.
    #[tokio::test]
    async fn log_retention_schedule_is_created_idempotently() {
        let store = Arc::new(dse_coord_local::Local::default());
        let repo = ConfigRepo::new(store);
        let plain = layout_table();
        assert_eq!(
            repo.ensure_log_retention_schedule(&plain, false)
                .await
                .unwrap(),
            None
        );
        let mut t = layout_table();
        t.layout.log_retention_days = Some(30);
        assert_eq!(
            repo.ensure_log_retention_schedule(&t, false).await.unwrap(),
            Some(true)
        );
        assert_eq!(
            repo.ensure_log_retention_schedule(&t, false).await.unwrap(),
            Some(false)
        );
        let sch = repo
            .get_schedule("lot_hist-log-retention")
            .await
            .unwrap()
            .unwrap();
        assert_eq!(sch.item.job_kind, "purge");
        assert_eq!(sch.item.sync_table.as_deref(), Some("lot_hist"));
        let spec = sch.item.build_job_spec("lot_hist", None).unwrap();
        let dse_jobs::JobAction::Purge(p) = spec.action else {
            panic!("purge expected")
        };
        assert_eq!(p.target, dse_jobs::PurgeTarget::Log);
        assert_eq!(p.retention_days, Some(30));
        assert_eq!(p.method.as_deref(), Some("drop_partition"));

        // An operator pause survives; a plain re-ensure changes nothing.
        let mut paused = sch.item.clone();
        paused.paused = true;
        let v = repo
            .put_schedule(paused, Some(sch.version))
            .await
            .unwrap()
            .version;
        t.layout.log_retention_days = Some(7);
        assert_eq!(
            repo.ensure_log_retention_schedule(&t, false).await.unwrap(),
            Some(false)
        );
        // An approved retention change updates the days and keeps the pause.
        assert_eq!(
            repo.ensure_log_retention_schedule(&t, true).await.unwrap(),
            Some(true)
        );
        let sch = repo
            .get_schedule("lot_hist-log-retention")
            .await
            .unwrap()
            .unwrap();
        assert!(sch.version > v && sch.item.paused);
        assert_eq!(sch.item.params.as_ref().unwrap()["retention_days"], 7);
        assert_eq!(
            repo.ensure_log_retention_schedule(&t, true).await.unwrap(),
            Some(false)
        );

        // Scheduled purges are log retention only.
        let mut raw = sch.item.clone();
        raw.params = Some(serde_json::json!({"target": "raw", "retention_days": 30}));
        assert!(
            raw.validate()
                .unwrap_err()
                .to_string()
                .contains("target log only")
        );
        raw.params = Some(serde_json::json!({"target": "log", "method": "delete"}));
        assert!(raw.validate().is_err());
        raw.params = Some(serde_json::json!({"retention_days": 0}));
        assert!(raw.validate().is_err());
    }

    #[test]
    fn teams_channel_reuses_webhook_validation_and_redaction() {
        let ch = NotificationChannelConfig {
            name: "ops-teams".into(),
            kind: "teams".into(),
            enabled: true,
            min_severity: "warning".into(),
            webhook_url: Some("https://teams.example.local/webhookb2/secret-path?sig=abc".into()),
            webhook_secret_ref: Some("env:TEAMS_HMAC_SECRET".into()),
            smtp_host: None,
            smtp_port: None,
            smtp_username: None,
            smtp_password_secret_ref: None,
            smtp_from: None,
            smtp_to: vec![],
            smtp_tls: "starttls".into(),
            rate_limit_per_min: 30,
            dedup_window_secs: 300,
        };
        ch.validate().unwrap();
        assert_eq!(ch.secret_ref_display(), "env:TEAMS_HMAC_SECRET");
        assert_eq!(
            ch.redacted().webhook_url.as_deref(),
            Some("https://teams.example.local/<redacted>")
        );

        let mut bad_cred = ch.clone();
        bad_cred.webhook_url = Some("https://user:pass@teams.example.local/hook".into());
        assert!(bad_cred.validate().is_err());

        let mut bad_secret = ch;
        bad_secret.webhook_secret_ref = Some("secret=plaintext".into());
        assert!(bad_secret.validate().is_err());
    }
}
