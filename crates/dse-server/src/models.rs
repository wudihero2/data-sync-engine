//! Console domain models (Sources, Sync Tables, Schedules) persisted via [`ConfigStore`].

use chrono::{DateTime, Utc};
use chrono_tz::Tz;
use dse_core::schedule::next_fire;
use dse_core::traits::ConfigStore;
use dse_core::{Error, Result};
use serde::{Deserialize, Serialize};
use std::str::FromStr;
use std::sync::Arc;

const SOURCES_INDEX: &str = "index:sources";
const TABLES_INDEX: &str = "index:sync_tables";
const SCHEDULES_INDEX: &str = "index:schedules";

#[derive(Debug, Clone, Serialize, Deserialize)]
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
        if self.username.trim().is_empty() {
            return Err(Error::InvalidInput("username is required".into()));
        }
        if self.secret_ref.trim().is_empty() {
            return Err(Error::InvalidInput(
                "secret_ref (secret name) is required".into(),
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

#[derive(Debug, Clone, Serialize, Deserialize)]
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
}

impl SyncTableConfig {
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
        Ok(())
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ScheduleConfig {
    pub name: String,
    pub sync_table: Option<String>,
    /// `batch_incr`, `full`, `reconcile`, `dq`, `purge`
    pub job_kind: String,
    pub cron: String,
    pub timezone: String,
    /// `run_once` or `skip`
    pub misfire_policy: String,
    /// `skip`, `queue`, or `cancel_old`
    pub overlap_policy: String,
    pub paused: bool,
}

impl ScheduleConfig {
    pub fn validate(&self) -> Result<()> {
        validate_slug("schedule name", &self.name)?;
        if !matches!(
            self.job_kind.as_str(),
            "batch_incr" | "full" | "reconcile" | "dq" | "purge"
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
        if !matches!(self.overlap_policy.as_str(), "skip" | "queue" | "cancel_old") {
            return Err(Error::InvalidInput(format!(
                "invalid overlap_policy '{}'",
                self.overlap_policy
            )));
        }
        // Validate cron expression + IANA timezone via dse_core::schedule::next_fire
        let _ = next_fire(&self.cron, &self.timezone, Utc::now())?;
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
            out.push(fire.with_timezone(&tz).format("%Y-%m-%d %H:%M %Z").to_string());
            cursor = fire;
        }
        Ok(out)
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
        let Some(entry) = self.store.get(&format!("sync_table:{name}")).await? else {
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
        item.validate()?;
        let val = serde_json::to_value(&item).map_err(|e| Error::Backend(e.to_string()))?;
        let entry = self
            .store
            .put(&format!("sync_table:{}", item.name), expected, val)
            .await?;
        self.add_index(TABLES_INDEX, &item.name).await?;
        Ok(Versioned {
            item,
            version: entry.version,
        })
    }

    // --- Schedules ---
    pub async fn list_schedules(&self) -> Result<Vec<Versioned<ScheduleConfig>>> {
        let mut out = Vec::new();
        for name in self.list_index(SCHEDULES_INDEX).await? {
            if let Some(v) = self.get_schedule(&name).await? {
                out.push(v);
            }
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
}

#[cfg(test)]
mod tests {
    use super::*;
    use chrono::TimeZone;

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
        };
        assert!(base.validate().is_err());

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
        };
        assert!(sch.validate().is_ok());
        let start = Utc.with_ymd_and_hms(2026, 6, 1, 0, 0, 0).unwrap();
        let fires = sch.next_five_fires(start).unwrap();
        assert_eq!(fires.len(), 5);
        assert_eq!(fires[0], "2026-06-01 08:30 CST");
        assert_eq!(fires[4], "2026-06-01 10:30 CST");
    }
}
