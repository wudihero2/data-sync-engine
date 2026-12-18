//! Wires [`dse_pipeline::run_job`] into `dse-worker`'s [`JobExecutor`] for every job kind
//! except `Dq` (handled by [`crate::DqJobExecutor`]) and `Purge` (handled by
//! [`crate::PurgeJobExecutor`]).
//!
//! Builds [`PipelineContext`] from [`WorkerStores`], secrets, and [`WorkerAlertRouter`], and
//! plugs in:
//! - [`DorisPurgeGuardCallback`] (`dse-purge-doris` Replay/Reconcile guard in `ConfigStore`)
//! - [`ConfigStoreMetaNamesStore`] (updates `SyncTableConfig.meta_columns` + revision history in
//!   `ConfigStore` and any attached [`MetaRevisionStore`]).

use crate::dq_executor::DqJobExecutor;
use crate::purge_executor::PurgeJobExecutor;
use crate::runtime::{JobExecutor, StubJobExecutor, WorkerAlertRouter};
use crate::stores::WorkerStores;
use async_trait::async_trait;
use chrono::Utc;
use dse_core::meta_columns::{MetaColumnNames, MetaColumnNamesRevision};
use dse_core::traits::{ConfigStore, Notifier, SecretProvider};
use dse_core::{Error, Result, Split};
use dse_jobs::{JobAction, JobSpec};
use dse_ops::{AlertEvent, AlertKind, AlertSeverity};
use dse_pipeline::{
    Hooks, MetaNamesStore, PipelineContext, PipelineSettings, PurgeGuard, PurgedBounds, Sinks,
    Stores, WallClock, run_job,
};
use dse_purge_doris::load_purge_guard;
use dse_server::{ConfigRepo, MetaRevisionStore};
use std::collections::BTreeMap;
use std::sync::Arc;
use tracing::info;

const META_REVISIONS_KEY_PREFIX: &str = "meta_columns:revisions:";

/// Adapts [`WorkerAlertRouter`] (which routes structured `dse-ops` alerts) to the engine's
/// [`dse_core::traits::Notifier`] trait expected by [`PipelineContext`].
#[derive(Clone)]
pub struct WorkerNotifierBridge {
    alerts: WorkerAlertRouter,
}

impl WorkerNotifierBridge {
    pub fn new(alerts: WorkerAlertRouter) -> Self {
        Self { alerts }
    }
}

#[async_trait]
impl Notifier for WorkerNotifierBridge {
    async fn notify(&self, subject: &str, message: &str) -> Result<()> {
        let lower = subject.to_ascii_lowercase();
        let (kind, severity) = if lower.contains("datainit") && lower.contains("fail") {
            (AlertKind::DataInitFailure, AlertSeverity::Critical)
        } else if lower.contains("switch") {
            (AlertKind::SwitchSourceDone, AlertSeverity::Info)
        } else if lower.contains("drain") || lower.contains("write gate") {
            (AlertKind::WriteGateDrainTimeout, AlertSeverity::Critical)
        } else if lower.contains("hole") {
            (AlertKind::SuspectHole, AlertSeverity::Warning)
        } else if lower.contains("lease") {
            (AlertKind::LeaseLost, AlertSeverity::Warning)
        } else if lower.contains("aimd") || lower.contains("floor") {
            (AlertKind::AimdFloorPause, AlertSeverity::Warning)
        } else {
            (AlertKind::LagOverThreshold, AlertSeverity::Warning)
        };

        let event = AlertEvent {
            code: kind.code().to_string(),
            kind: Some(kind),
            severity,
            subject: subject.to_string(),
            message: message.to_string(),
            table: None,
            metadata: BTreeMap::new(),
            occurred_at: Utc::now(),
            dedup_key: format!("pipeline:{}:{subject}", kind.code()),
        };
        self.alerts.emit(&event).await;
        Ok(())
    }
}

/// [`dse_pipeline::PurgeGuard`] backed by `dse-purge-doris`'s per-table guard in [`ConfigStore`].
#[derive(Clone)]
pub struct DorisPurgeGuardCallback {
    config_store: Arc<dyn ConfigStore>,
}

impl DorisPurgeGuardCallback {
    pub fn new(config_store: Arc<dyn ConfigStore>) -> Self {
        Self { config_store }
    }
}

#[async_trait]
impl PurgeGuard for DorisPurgeGuardCallback {
    async fn bounds(&self, table: &str) -> Result<PurgedBounds> {
        let Some(guard) = load_purge_guard(&*self.config_store, table).await? else {
            return Ok(PurgedBounds::default());
        };
        let mut max_time_ms: Option<i64> = None;
        let mut max_serial: Option<u64> = None;
        for layer in [guard.log.as_ref(), guard.raw.as_ref()]
            .into_iter()
            .flatten()
        {
            if let Some(t) = layer.purged_before_time {
                let ms = t.timestamp_millis();
                max_time_ms = Some(max_time_ms.map_or(ms, |prev| prev.max(ms)));
            }
            if let Some(s) = layer.purged_before_serial {
                max_serial = Some(max_serial.map_or(s, |prev| prev.max(s)));
            }
        }
        Ok(PurgedBounds {
            log_batch_id: None,
            log_time_ms: max_time_ms,
            cdc_serial: max_serial,
        })
    }
}

/// [`dse_pipeline::MetaNamesStore`] backed by [`ConfigStore`] (updating the table binding via
/// [`ConfigRepo`] and appending an immutable revision record in `ConfigStore` plus any attached
/// [`MetaRevisionStore`]).
#[derive(Clone)]
pub struct ConfigStoreMetaNamesStore {
    config_store: Arc<dyn ConfigStore>,
    config_repo: ConfigRepo,
    meta_revisions: Option<Arc<dyn MetaRevisionStore>>,
    actor: String,
}

impl ConfigStoreMetaNamesStore {
    pub fn new(
        config_store: Arc<dyn ConfigStore>,
        meta_revisions: Option<Arc<dyn MetaRevisionStore>>,
        actor: impl Into<String>,
    ) -> Self {
        let config_repo = ConfigRepo::new(Arc::clone(&config_store));
        Self {
            config_store,
            config_repo,
            meta_revisions,
            actor: actor.into(),
        }
    }

    async fn append_config_store_revision(&self, rev: &MetaColumnNamesRevision) -> Result<()> {
        let key = format!("{META_REVISIONS_KEY_PREFIX}{}", rev.table);
        for _ in 0..8 {
            let cur = self.config_store.get(&key).await?;
            let (expected, mut list): (Option<u64>, Vec<MetaColumnNamesRevision>) = match cur {
                Some(entry) => (
                    Some(entry.version),
                    serde_json::from_value(entry.value).map_err(|e| {
                        Error::Backend(format!("corrupt meta revisions '{key}': {e}"))
                    })?,
                ),
                None => (None, Vec::new()),
            };
            if list.iter().any(|r| r.version == rev.version) {
                return Ok(());
            }
            list.push(rev.clone());
            let val = serde_json::to_value(&list)
                .map_err(|e| Error::Backend(format!("serialize meta revisions: {e}")))?;
            match self.config_store.put(&key, expected, val).await {
                Ok(_) => return Ok(()),
                Err(Error::Conflict) => continue,
                Err(e) => return Err(e),
            }
        }
        Err(Error::Conflict)
    }
}

#[async_trait]
impl MetaNamesStore for ConfigStoreMetaNamesStore {
    async fn save(&self, table: &str, version: Option<u64>, names: &MetaColumnNames) -> Result<()> {
        let mut effective_version = version.unwrap_or(1);

        // Update SyncTableConfig in ConfigStore if this table is registered there.
        for _ in 0..8 {
            let Some(cur) = self.config_repo.get_table(table).await? else {
                break;
            };
            let mut updated = cur.item.clone();
            let next_ver =
                version.unwrap_or_else(|| updated.meta_columns_version.saturating_add(1));
            effective_version = next_ver;
            updated.meta_columns = names.clone();
            updated.meta_columns_version = next_ver;
            match self.config_repo.put_table(updated, Some(cur.version)).await {
                Ok(_) => break,
                Err(Error::Conflict) => continue,
                Err(e) => return Err(e),
            }
        }

        let rev = MetaColumnNamesRevision {
            table: table.to_string(),
            version: effective_version,
            names: names.clone(),
            changed_by: self.actor.clone(),
            changed_at_ms: Utc::now().timestamp_millis(),
            reason: Some("pipeline rename_meta_columns".into()),
        };

        self.append_config_store_revision(&rev).await?;
        if let Some(ref store) = self.meta_revisions {
            let _ = store.append(&rev).await;
        }
        Ok(())
    }
}

/// Build a [`PipelineContext`] from [`WorkerStores`], secrets, [`WorkerAlertRouter`], and sinks,
/// wired with the `dse-purge-doris` [`PurgeGuard`] and `ConfigStore` [`MetaNamesStore`] hooks.
pub fn build_pipeline_context(
    worker_id: impl Into<String>,
    stores: &WorkerStores,
    secrets: Arc<dyn SecretProvider>,
    alerts: WorkerAlertRouter,
    sinks: Sinks,
    settings: PipelineSettings,
    meta_revisions: Option<Arc<dyn MetaRevisionStore>>,
) -> PipelineContext {
    let worker_id = worker_id.into();
    let pipeline_stores = Stores {
        leases: Arc::clone(&stores.lease_store),
        state: Arc::clone(&stores.state_store),
        limiter: Arc::clone(&stores.concurrency_limiter),
    };
    let notifier: Arc<dyn Notifier> = Arc::new(WorkerNotifierBridge::new(alerts));
    let hooks = Hooks {
        purge: Arc::new(DorisPurgeGuardCallback::new(Arc::clone(
            &stores.config_store,
        ))),
        names: Arc::new(ConfigStoreMetaNamesStore::new(
            Arc::clone(&stores.config_store),
            meta_revisions,
            worker_id.clone(),
        )),
    };
    PipelineContext::new(
        worker_id,
        pipeline_stores,
        notifier,
        Arc::new(WallClock),
        secrets,
        sinks,
        settings,
    )
    .with_hooks(hooks)
}

/// Worker [`JobExecutor`] dispatching:
/// - `JobAction::Dq` -> configured [`DqJobExecutor`] (or `fallback`)
/// - `JobAction::Purge` -> configured [`PurgeJobExecutor`] (or `fallback`)
/// - All other `JobAction` variants -> [`dse_pipeline::run_job`]
/// - Non-`JobSpec` splits -> `fallback`
pub struct PipelineJobExecutor {
    ctx: PipelineContext,
    dq: Option<Arc<DqJobExecutor>>,
    purge: Option<Arc<PurgeJobExecutor>>,
    fallback: Arc<dyn JobExecutor>,
}

impl PipelineJobExecutor {
    pub fn new(ctx: PipelineContext) -> Self {
        Self {
            ctx,
            dq: None,
            purge: None,
            fallback: Arc::new(StubJobExecutor),
        }
    }

    pub fn with_dq(mut self, dq: Arc<DqJobExecutor>) -> Self {
        self.dq = Some(dq);
        self
    }

    pub fn with_purge(mut self, purge: Arc<PurgeJobExecutor>) -> Self {
        self.purge = Some(purge);
        self
    }

    pub fn with_fallback(mut self, fallback: Arc<dyn JobExecutor>) -> Self {
        self.fallback = fallback;
        self
    }

    pub fn context(&self) -> &PipelineContext {
        &self.ctx
    }
}

fn outcome_row_count(detail: &serde_json::Value) -> u64 {
    detail
        .get("rows_logged")
        .or_else(|| detail.get("rows_written"))
        .or_else(|| detail.get("live_rows"))
        .and_then(serde_json::Value::as_u64)
        .unwrap_or(0)
}

#[async_trait]
impl JobExecutor for PipelineJobExecutor {
    async fn execute_split(&self, split: &Split) -> Result<u64> {
        if let Some(decoded) = JobSpec::from_split(split) {
            let spec = decoded?;
            match &spec.action {
                JobAction::Dq(_) => {
                    if let Some(ref dq) = self.dq {
                        return dq.execute_split(split).await;
                    }
                    return self.fallback.execute_split(split).await;
                }
                JobAction::Purge(_) => {
                    if let Some(ref purge) = self.purge {
                        return purge.execute_split(split).await;
                    }
                    return self.fallback.execute_split(split).await;
                }
                _ => {
                    let outcome = run_job(&self.ctx, &spec, split.job_id).await?;
                    info!(
                        job_id = split.job_id,
                        kind = outcome.kind,
                        table = %outcome.table,
                        summary = %outcome.summary,
                        "pipeline job completed"
                    );
                    return Ok(outcome_row_count(&outcome.detail));
                }
            }
        }
        self.fallback.execute_split(split).await
    }

    async fn enumerate_tick(&self, table: &str, fencing_token: u64) -> Result<Option<u64>> {
        self.fallback.enumerate_tick(table, fencing_token).await
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use chrono::DateTime;
    use dse_coord_local::Local;
    use dse_core::meta_columns::MetaColumn;
    use dse_purge_doris::{DorisPurgeLayer, LayerPurgeBound, record_purge_bound};
    use dse_server::{LocalMetaRevisionStore, SyncTableConfig};

    #[tokio::test]
    async fn purge_guard_callback_reads_dse_purge_doris_bounds() {
        let local = Arc::new(Local::default());
        let cb = DorisPurgeGuardCallback::new(Arc::clone(&local) as _);

        assert_eq!(
            cb.bounds("lot_hist").await.unwrap(),
            PurgedBounds::default()
        );

        let t_log: DateTime<Utc> = "2026-06-01T00:00:00Z".parse().unwrap();
        let t_raw: DateTime<Utc> = "2026-06-15T00:00:00Z".parse().unwrap();
        record_purge_bound(
            &*local,
            "lot_hist",
            DorisPurgeLayer::Log,
            LayerPurgeBound {
                purged_before_time: Some(t_log),
                purged_before_serial: Some(400),
                last_method: Some("drop_partition".into()),
                drops_sequence_tombstones: true,
                updated_at: Some(t_log),
            },
        )
        .await
        .unwrap();
        record_purge_bound(
            &*local,
            "lot_hist",
            DorisPurgeLayer::Raw,
            LayerPurgeBound {
                purged_before_time: Some(t_raw),
                purged_before_serial: Some(250),
                last_method: Some("truncate_partition".into()),
                drops_sequence_tombstones: true,
                updated_at: Some(t_raw),
            },
        )
        .await
        .unwrap();

        let b = cb.bounds("lot_hist").await.unwrap();
        assert_eq!(b.log_time_ms, Some(t_raw.timestamp_millis()));
        assert_eq!(b.cdc_serial, Some(400));
    }

    #[tokio::test]
    async fn meta_names_store_updates_table_binding_and_appends_revisions() {
        let local = Arc::new(Local::default());
        let repo = ConfigRepo::new(Arc::clone(&local) as _);
        repo.put_table(
            SyncTableConfig {
                name: "lot_hist".into(),
                source: "ora_mfga".into(),
                mode: "cdc".into(),
                src_table: "MFG.LOT_HIST".into(),
                cdc_table: Some("MFG.LOT_HIST_CDC".into()),
                uk_cols: vec!["LOT_ID".into()],
                seq_column: None,
                group_commit: "off".into(),
                two_phase_commit: false,
                paused: false,
                source_columns: vec!["QTY".into()],
                meta_columns: MetaColumnNames::defaults(),
                meta_columns_version: 1,
            },
            None,
        )
        .await
        .unwrap();

        let rev_store = Arc::new(LocalMetaRevisionStore(Arc::clone(&local)));
        let names_store = ConfigStoreMetaNamesStore::new(
            Arc::clone(&local) as _,
            Some(Arc::clone(&rev_store) as _),
            "worker-1",
        );

        let next = MetaColumnNames::with_overrides([(MetaColumn::Seq, "dse_seq")]).unwrap();
        names_store.save("lot_hist", Some(2), &next).await.unwrap();

        let updated = repo.get_table("lot_hist").await.unwrap().unwrap().item;
        assert_eq!(updated.meta_columns_version, 2);
        assert_eq!(updated.meta_columns.name(MetaColumn::Seq), "dse_seq");

        let revs = rev_store.list("lot_hist").await.unwrap();
        assert_eq!(revs.len(), 1);
        assert_eq!(revs[0].version, 2);
        assert_eq!(revs[0].names.name(MetaColumn::Seq), "dse_seq");
    }
}
