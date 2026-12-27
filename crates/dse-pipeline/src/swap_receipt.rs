//! Durable per-job swap receipts (design 8.5).
//!
//! DataInit and Full end with an atomic swap. If the swap commits and the worker dies, or loses
//! its lease, before the job is marked complete, the retried job must not rebuild the table:
//! a second rebuild costs a full snapshot and leaves a second retained backup (the archive
//! limit can then refuse it).
//!
//! * Before the swap, [`ReceiptSwap`] records an intent for the job in the config store
//!   (metaStore): `status = prepared` with the `swapped_at_ms` it then passes to
//!   [`SwapTarget::swap_shadow_at`], which writes it into the backup marker.
//! * After the swap returns, the record becomes `status = done` with the row counts.
//! * A retry calls [`recover`] first. `done` means the swap happened. `prepared` means it
//!   happened only if `X__shadow` now carries a prepared backup marker
//!   (`dse_swap_prepared=true`) with the same `swapped_at_ms`. An older backup has another
//!   `swapped_at_ms` and never counts. Otherwise the job rebuilds as usual.
//!
//! Records live under one key per table, `swap-receipts:{table}`, keyed inside by job id. The
//! config store cannot delete keys, so the list is bounded instead: each write keeps the
//! [`KEEP`] most recent jobs. The table maintenance lease serializes DataInit and Full per
//! table, so a pending retry is never pushed out by newer jobs in practice.
//!
//! Limit: when another rebuild of the same table has already moved the backup away
//! (archived or dropped) before the retry runs, a `prepared` record finds no evidence and the
//! retry rebuilds. That is redundant work, never a wrong result.

use dse_coord_local::Clock;
use dse_core::traits::ConfigStore;
use dse_core::{Error, Result};
use dse_engine::traits::retention_deadline_ms;
use dse_engine::{RawTarget, ShadowMarker, SwapReceipt, SwapTarget};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::sync::Arc;
use std::time::Duration;

/// Receipts kept per table.
pub const KEEP: usize = 8;

/// Config store key holding the receipts of `table`.
pub fn receipts_key(table: &str) -> String {
    format!("swap-receipts:{table}")
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SwapStatus {
    /// Intent recorded; the swap may or may not have committed.
    Prepared,
    /// The swap returned success.
    Done,
}

/// One job's swap intent or receipt.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct SwapRecord {
    pub job_id: u64,
    pub table: String,
    pub status: SwapStatus,
    /// Written into the backup marker by the swap; the match key on recovery.
    pub swapped_at_ms: u64,
    pub retain_until_ms: u64,
    #[serde(default)]
    pub live_rows: Option<u64>,
    #[serde(default)]
    pub backup_rows: Option<u64>,
    /// What the job needs to finish after the swap (CDC: epoch, P, source time; incremental:
    /// the watermark to resume from).
    #[serde(default)]
    pub resume: Value,
}

impl SwapRecord {
    pub fn receipt(&self) -> SwapReceipt {
        SwapReceipt {
            table: self.table.clone(),
            live_rows_after_swap: self.live_rows.unwrap_or(0),
            backup_rows_in_shadow: self.backup_rows.unwrap_or(0),
        }
    }
}

fn parse(value: &Value) -> Vec<SwapRecord> {
    value["receipts"]
        .as_array()
        .map(|a| {
            a.iter()
                .filter_map(|v| serde_json::from_value(v.clone()).ok())
                .collect()
        })
        .unwrap_or_default()
}

/// The record of `job_id` on `table`, if any.
pub async fn load(
    config: &dyn ConfigStore,
    table: &str,
    job_id: u64,
) -> Result<Option<SwapRecord>> {
    Ok(config
        .get(&receipts_key(table))
        .await?
        .and_then(|e| parse(&e.value).into_iter().find(|r| r.job_id == job_id)))
}

/// The exact deadline stored before the physical swap.
pub(crate) async fn recorded_retention(
    config: &dyn ConfigStore,
    table: &str,
    job_id: u64,
) -> Result<u64> {
    Ok(load(config, table, job_id)
        .await?
        .ok_or(Error::NotFound)?
        .retain_until_ms)
}

/// Every record kept for `table` (at most [`KEEP`]).
pub async fn all(config: &dyn ConfigStore, table: &str) -> Result<Vec<SwapRecord>> {
    Ok(config
        .get(&receipts_key(table))
        .await?
        .map(|e| parse(&e.value))
        .unwrap_or_default())
}

/// Insert or replace `record` (by job id), keeping the [`KEEP`] most recent records.
pub async fn store(config: &dyn ConfigStore, record: &SwapRecord) -> Result<()> {
    let key = receipts_key(&record.table);
    let previous = config.get(&key).await?;
    let mut records = previous
        .as_ref()
        .map(|e| parse(&e.value))
        .unwrap_or_default();
    records.retain(|r| r.job_id != record.job_id);
    records.push(record.clone());
    let excess = records.len().saturating_sub(KEEP);
    let records = records.split_off(excess);
    let value = serde_json::json!({ "receipts": records });
    config.put(&key, previous.map(|e| e.version), value).await?;
    Ok(())
}

/// Whether the swap behind `record` committed, given the backup marker now on Shadow.
pub fn swap_happened(record: &SwapRecord, marker: Option<&ShadowMarker>) -> bool {
    match record.status {
        SwapStatus::Done => true,
        SwapStatus::Prepared => {
            marker.is_some_and(|m| m.prepared && m.retention.swapped_at_ms == record.swapped_at_ms)
        }
    }
}

/// On a job's (re)start: the record of a swap this job already made, completed to `done`;
/// `None` when the job must build and swap. Seals the job's cancel token
/// ([`dse_core::CancelToken::seal`]) while a swap may have committed; unseals it when none did.
pub async fn recover(
    config: &dyn ConfigStore,
    swap: &dyn SwapTarget,
    table: &str,
    job_id: u64,
) -> Result<Option<SwapRecord>> {
    let Some(mut record) = load(config, table, job_id).await? else {
        return Ok(None);
    };
    // The swap may have committed: past the point of no return until proven otherwise, so a
    // cancel never stops (and a transient error here never cancels) the completion of a swap.
    let cancel = dse_core::CancelToken::current();
    cancel.seal();
    let marker = swap.shadow_marker(table).await?;
    if let Some(marker) = marker
        .as_ref()
        .filter(|m| m.prepared && m.retention.swapped_at_ms == record.swapped_at_ms)
        && record.retain_until_ms != marker.retention.retain_until_ms
    {
        record.retain_until_ms = marker.retention.retain_until_ms;
        if record.status == SwapStatus::Done {
            store(config, &record).await?;
        }
    }
    if record.status == SwapStatus::Done {
        return Ok(Some(record));
    }
    if !swap_happened(&record, marker.as_ref()) {
        cancel.unseal();
        tracing::warn!(
            table,
            job_id,
            swapped_at_ms = record.swapped_at_ms,
            marker = ?marker,
            "swap intent without a matching backup marker: the swap did not happen, rebuilding"
        );
        return Ok(None);
    }
    tracing::warn!(
        table,
        job_id,
        swapped_at_ms = record.swapped_at_ms,
        "swap committed but its receipt was lost: completing the job without a rebuild"
    );
    record.live_rows = swap.count_rows(table, RawTarget::Live).await.ok();
    record.backup_rows = swap.count_rows(table, RawTarget::Shadow).await.ok();
    record.status = SwapStatus::Done;
    store(config, &record).await?;
    Ok(Some(record))
}

/// [`SwapTarget`] that records the job's swap intent before the swap and its receipt after.
pub struct ReceiptSwap {
    inner: Arc<dyn SwapTarget>,
    config: Arc<dyn ConfigStore>,
    clock: Arc<dyn Clock>,
    job_id: u64,
    retention: Duration,
    resume: Value,
}

impl ReceiptSwap {
    pub fn new(
        inner: Arc<dyn SwapTarget>,
        config: Arc<dyn ConfigStore>,
        clock: Arc<dyn Clock>,
        job_id: u64,
        retention: Duration,
    ) -> Self {
        Self {
            inner,
            config,
            clock,
            job_id,
            retention,
            resume: Value::Null,
        }
    }

    pub fn with_resume(mut self, resume: Value) -> Self {
        self.resume = resume;
        self
    }
}

#[async_trait::async_trait]
impl SwapTarget for ReceiptSwap {
    async fn prepare_shadow(&self, table: &str) -> Result<()> {
        self.inner.prepare_shadow(table).await
    }

    async fn prepare_shadow_for_job(
        &self,
        table: &str,
        keep: Option<&str>,
        generation: &str,
    ) -> Result<bool> {
        self.inner
            .prepare_shadow_for_job(table, keep, generation)
            .await
    }

    async fn count_rows(&self, table: &str, target: RawTarget) -> Result<u64> {
        self.inner.count_rows(table, target).await
    }

    async fn swap_shadow(&self, table: &str) -> Result<SwapReceipt> {
        let now = u64::try_from(self.clock.now().as_millis()).unwrap_or(u64::MAX);
        self.swap_shadow_at(table, now.max(1)).await
    }

    async fn swap_shadow_at(&self, table: &str, swapped_at_ms: u64) -> Result<SwapReceipt> {
        let mut record = SwapRecord {
            job_id: self.job_id,
            table: table.to_string(),
            status: SwapStatus::Prepared,
            swapped_at_ms,
            retain_until_ms: retention_deadline_ms(swapped_at_ms, self.retention),
            live_rows: None,
            backup_rows: None,
            resume: self.resume.clone(),
        };
        store(self.config.as_ref(), &record).await?;
        // An error here may still have committed; the marker tells the retry.
        let receipt = dse_sink_doris::swap::with_swap_retention_deadline(
            record.retain_until_ms,
            self.inner.swap_shadow_at(table, swapped_at_ms),
        )
        .await?;
        record.status = SwapStatus::Done;
        record.live_rows = Some(receipt.live_rows_after_swap);
        record.backup_rows = Some(receipt.backup_rows_in_shadow);
        if let Err(e) = store(self.config.as_ref(), &record).await {
            // The swap is done; the retry finds the intent plus the marker.
            tracing::warn!(table, job_id = self.job_id, error = %e, "swap receipt not recorded");
            return Err(Error::Backend(format!(
                "swap of {table} committed but its receipt was not recorded: {e}"
            )));
        }
        Ok(receipt)
    }

    async fn drop_shadow(&self, table: &str) -> Result<()> {
        self.inner.drop_shadow(table).await
    }

    async fn shadow_marker(&self, table: &str) -> Result<Option<ShadowMarker>> {
        self.inner.shadow_marker(table).await
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::WallClock;
    use dse_coord_local::Local;
    use dse_engine::traits::BackupRetention;

    fn record(job_id: u64, status: SwapStatus, at: u64) -> SwapRecord {
        SwapRecord {
            job_id,
            table: "lot".into(),
            status,
            swapped_at_ms: at,
            retain_until_ms: at + 10,
            live_rows: None,
            backup_rows: None,
            resume: Value::Null,
        }
    }

    fn marker(at: u64, prepared: bool) -> ShadowMarker {
        ShadowMarker {
            retention: BackupRetention {
                table: "lot".into(),
                swapped_at_ms: at,
                retain_until_ms: at + 10,
            },
            prepared,
        }
    }

    #[test]
    fn only_the_intents_own_marker_proves_the_swap() {
        let prepared = record(7, SwapStatus::Prepared, 500);
        assert!(swap_happened(&prepared, Some(&marker(500, true))));
        // No marker, an older backup, or a marker without the prepared flag: not this swap.
        assert!(!swap_happened(&prepared, None));
        assert!(!swap_happened(&prepared, Some(&marker(400, true))));
        assert!(!swap_happened(&prepared, Some(&marker(500, false))));
        assert!(swap_happened(&record(7, SwapStatus::Done, 500), None));
    }

    #[tokio::test]
    async fn receipts_are_bounded_per_table() {
        let config = Local::new(Arc::new(WallClock));
        for job in 1..=(KEEP as u64 + 3) {
            store(&config, &record(job, SwapStatus::Prepared, job))
                .await
                .unwrap();
        }
        store(&config, &record(5, SwapStatus::Done, 5))
            .await
            .unwrap();
        let all = parse(
            &config
                .get(&receipts_key("lot"))
                .await
                .unwrap()
                .unwrap()
                .value,
        );
        assert_eq!(all.len(), KEEP);
        assert!(load(&config, "lot", 1).await.unwrap().is_none());
        assert_eq!(
            load(&config, "lot", 5).await.unwrap().unwrap().status,
            SwapStatus::Done
        );
        assert!(load(&config, "other", 5).await.unwrap().is_none());
    }
}
