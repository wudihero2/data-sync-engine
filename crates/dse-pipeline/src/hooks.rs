//! Callbacks the runners need from the rest of the system.

use async_trait::async_trait;
use dse_core::Result;
use dse_core::meta_columns::MetaColumnNames;
use std::collections::HashMap;
use std::sync::{Arc, Mutex};

/// What has been purged for a table. Replay and Reconcile refuse to start before these.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct PurgedBounds {
    /// Log batches with a lower `batch_id` may have been purged from Doris.
    pub log_batch_id: Option<u64>,
    /// Log rows with `cdc_created_at` before this (epoch ms) may have been purged from Doris.
    pub log_time_ms: Option<i64>,
    /// Exclusive bound: Oracle CDC serials below it may have been purged.
    pub cdc_serial: Option<u64>,
}

/// Purge bounds of a table (dse-purge-doris and the Oracle CDC purge record them).
#[async_trait]
pub trait PurgeGuard: Send + Sync {
    async fn bounds(&self, table: &str) -> Result<PurgedBounds>;
    async fn bounds_for_epoch(&self, table: &str, _epoch: u32) -> Result<PurgedBounds> {
        self.bounds(table).await
    }
}

/// Nothing was ever purged.
pub struct NoPurge;

#[async_trait]
impl PurgeGuard for NoPurge {
    async fn bounds(&self, _table: &str) -> Result<PurgedBounds> {
        Ok(PurgedBounds::default())
    }
}

/// Fixed bounds per table (tests, static configuration).
#[derive(Default)]
pub struct StaticPurgeBounds(pub Mutex<HashMap<String, PurgedBounds>>);

impl StaticPurgeBounds {
    pub fn set(&self, table: &str, bounds: PurgedBounds) {
        if let Ok(mut g) = self.0.lock() {
            g.insert(table.to_string(), bounds);
        }
    }
}

#[async_trait]
impl PurgeGuard for StaticPurgeBounds {
    async fn bounds(&self, table: &str) -> Result<PurgedBounds> {
        Ok(self
            .0
            .lock()
            .ok()
            .and_then(|g| g.get(table).copied())
            .unwrap_or_default())
    }
}

/// Saves a new `MetaColumnNames` revision after a successful rename.
#[async_trait]
pub trait MetaNamesStore: Send + Sync {
    async fn save(&self, table: &str, version: Option<u64>, names: &MetaColumnNames) -> Result<()>;
}

/// Keeps the revisions in memory.
#[derive(Default)]
pub struct MemoryNamesStore(pub Mutex<Vec<(String, Option<u64>, MetaColumnNames)>>);

impl MemoryNamesStore {
    pub fn saved(&self) -> Vec<(String, Option<u64>, MetaColumnNames)> {
        self.0.lock().map(|g| g.clone()).unwrap_or_default()
    }
}

#[async_trait]
impl MetaNamesStore for MemoryNamesStore {
    async fn save(&self, table: &str, version: Option<u64>, names: &MetaColumnNames) -> Result<()> {
        if let Ok(mut g) = self.0.lock() {
            g.push((table.to_string(), version, names.clone()));
        }
        Ok(())
    }
}

/// The callbacks of a [`crate::PipelineContext`].
#[derive(Clone)]
pub struct Hooks {
    pub purge: Arc<dyn PurgeGuard>,
    pub names: Arc<dyn MetaNamesStore>,
}

impl Default for Hooks {
    fn default() -> Self {
        Self {
            purge: Arc::new(NoPurge),
            names: Arc::new(MemoryNamesStore::default()),
        }
    }
}

/// The configuration of a table a running CDC stream follows (see [`TableConfigWatch`]).
#[derive(Debug, Clone, Default, PartialEq)]
pub struct WatchedConfig {
    pub cdc_capture: dse_core::CdcCaptureSpec,
    pub tuning: dse_core::TableTuning,
    /// Suspect-hole threshold of the table's source (`None`: worker default).
    pub hole_suspect_after: Option<std::time::Duration>,
    /// Effective Doris log load mode: `true` when `group_commit == "sync"` and `!two_phase_commit`.
    pub log_group_commit_sync: bool,
}

/// How a running CDC stream learns that its table's capture configuration changed
/// (`POST /api/v1/tables/{name}/cdc-capture`), so it can restart itself at a checkpoint
/// boundary instead of waiting for an operator.
#[async_trait]
pub trait TableConfigWatch: Send + Sync {
    /// The configured capture of `table` now (`None`: not known here; keep running).
    async fn cdc_capture(&self, table: &str) -> Result<Option<dse_core::CdcCaptureSpec>>;

    /// Everything of `table`'s configuration a running stream follows: capture, tuning and the
    /// suspect-hole threshold of its source. Defaults to the capture alone (no tuning), so a
    /// watch that only knows capture keeps working.
    async fn config(&self, table: &str) -> Result<Option<WatchedConfig>> {
        Ok(self
            .cdc_capture(table)
            .await?
            .map(|cdc_capture| WatchedConfig {
                cdc_capture,
                ..WatchedConfig::default()
            }))
    }

    /// Re-bootstrap `table` into `ctx` from its configuration (the preflight runs again; an
    /// error leaves the running stream untouched).
    async fn reload(&self, ctx: &crate::PipelineContext, table: &str) -> Result<()>;

    /// A prepared source column type change of `table` (`crate::schema_swap`) that a running
    /// stream may apply now: the stream then stops its job, calls
    /// [`Self::apply_source_change`] and restarts from its checkpoint. `None`: nothing to do
    /// (or a job of the table is in flight).
    async fn pending_source_change(&self, _table: &str) -> Result<Option<Vec<String>>> {
        Ok(None)
    }

    /// Apply the prepared change of `table`; called by the table's stream with its job
    /// stopped. `Ok(false)`: nothing applied (no change pending, or no longer safe).
    async fn apply_source_change(
        &self,
        _ctx: &crate::PipelineContext,
        _table: &str,
    ) -> Result<bool> {
        Ok(false)
    }
}
