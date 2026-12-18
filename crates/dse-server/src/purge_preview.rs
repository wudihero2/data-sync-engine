//! Server-side Doris purge preview for two-person approvals.
//!
//! When a Doris `log` / `raw` purge is requested, and again when it is approved, the server
//! computes what the purge would do with the same `dse-purge-doris` decision code the worker
//! runs (`DorisPurgeClient::preview_at`): the resolved cutoff, the partitions to drop or
//! truncate with their row counts, the clamp from the table's applied high watermark and lowest
//! open hole, and the epoch scope of a serial purge. The result is stored in `params.preview`
//! (partition names stay under `partitions`, which is what the worker enforces).
//!
//! At approval the preview is recomputed with the cutoff fixed at submission. Anything the new
//! preview would act on that the stored one did not cover refuses the approval
//! ([`check_not_widened`]); the approved set is never widened.

use crate::models::ConfigRepo;
use async_trait::async_trait;
use chrono::{DateTime, Utc};
use dse_core::meta_columns::MetaColumnNames;
use dse_core::traits::StateStore;
use dse_core::{Error, Result};
use dse_jobs::{JobAction, JobSpec, PurgeParams, PurgeTarget};
use dse_pipeline::ControlStore;
use dse_purge_doris::{
    DEFAULT_DELETE_BATCH_ROWS, DorisPurgeClient, DorisPurgeLayer, DorisPurgeMethod,
    DorisPurgePreview, DorisPurgeRequest, DynamicPartitionConfig, LogApplyCoverage,
    PartitionDecision, PartitionPurgeOp, PurgeCutoff,
};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::sync::Arc;

/// Computes a [`DorisPurgePreview`] (read-only). [`DorisPreviewer`] runs it against Doris; tests
/// use fakes.
#[async_trait]
pub trait PurgePreviewer: Send + Sync {
    /// `raw_time_zone` is the IANA zone of the table's source, used for raw partition bounds.
    async fn preview(
        &self,
        req: &DorisPurgeRequest,
        raw_time_zone: Option<&str>,
        now: DateTime<Utc>,
    ) -> Result<DorisPurgePreview>;
}

/// [`PurgePreviewer`] backed by the Doris FE (MySQL protocol).
pub struct DorisPreviewer {
    client: DorisPurgeClient,
}

impl DorisPreviewer {
    pub fn new(client: DorisPurgeClient) -> Self {
        Self { client }
    }
}

#[async_trait]
impl PurgePreviewer for DorisPreviewer {
    async fn preview(
        &self,
        req: &DorisPurgeRequest,
        raw_time_zone: Option<&str>,
        now: DateTime<Utc>,
    ) -> Result<DorisPurgePreview> {
        let client = match raw_time_zone {
            Some(tz) if req.layer == DorisPurgeLayer::Raw => {
                self.client.clone().with_raw_partition_time_zone_name(tz)?
            }
            _ => self.client.clone(),
        };
        client.preview_at(req, now).await
    }
}

/// One partition the purge acts on.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PartitionDetail {
    pub name: String,
    pub rows: u64,
    /// `drop`, `truncate` or `expire_by_ttl`.
    pub action: String,
    pub range: String,
}

/// How the log purge was bounded by what is applied to raw.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ClampInfo {
    pub epoch: u32,
    pub applied_batch_id: u64,
    pub high_watermark: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub lowest_open_hole: Option<u64>,
    /// True when the effective cutoff is lower than the requested one.
    pub clamped: bool,
}

/// Epoch a serial purge is scoped to.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct EpochScope {
    pub epoch: u32,
    pub column: String,
}

/// The preview as stored in `params.preview`. The first block is the shape of
/// `dse_jobs::PurgePreviewSummary` (what the worker reads); the rest is shown to approvers.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ComputedPurgePreview {
    pub target: PurgeTarget,
    pub method: String,
    /// Names of the partitions to drop / truncate / expire; the worker refuses any other.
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

    pub database: String,
    pub table: String,
    pub computed_at: DateTime<Utc>,
    /// Cutoff as requested, with `retention_days` resolved at the time of the request.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cutoff: Option<PurgeCutoff>,
    /// Cutoff after the clamp from the applied high watermark and lowest open hole.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub effective_cutoff: Option<PurgeCutoff>,
    #[serde(default)]
    pub partition_details: Vec<PartitionDetail>,
    /// Partitions that exist but are not touched.
    #[serde(default)]
    pub kept_partitions: usize,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub epoch_scope: Option<EpochScope>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub clamp: Option<ClampInfo>,
    pub summary: String,
    /// Set at approval: what the submission-time preview covered.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub submitted: Option<SubmittedPreview>,
}

/// The preview computed when the request was submitted, kept after approval.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SubmittedPreview {
    pub computed_at: DateTime<Utc>,
    pub partitions: Vec<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub estimated_rows: Option<u64>,
}

impl ComputedPurgePreview {
    pub fn to_value(&self) -> Value {
        serde_json::to_value(self).unwrap_or(Value::Null)
    }

    /// Multi-line text for the approval page.
    pub fn render_text(&self) -> String {
        let cut = |c: &Option<PurgeCutoff>| match c {
            Some(PurgeCutoff::BeforeTime(t)) => format!("time < {}", t.to_rfc3339()),
            Some(PurgeCutoff::BeforeDate(d)) => format!("date < {d}"),
            Some(PurgeCutoff::BeforeSerial(s)) => format!("serial < {s}"),
            None => "-".to_string(),
        };
        let mut out = format!(
            "{}.{} ({}), method {}, computed {}\ncutoff: {}\neffective cutoff: {}\nestimated rows: {}\n",
            self.database,
            self.table,
            self.target.as_str(),
            self.method,
            self.computed_at.to_rfc3339(),
            cut(&self.cutoff),
            cut(&self.effective_cutoff),
            self.estimated_rows
                .map_or_else(|| "-".to_string(), |r| r.to_string()),
        );
        if let Some(c) = &self.clamp {
            out.push_str(&format!(
                "clamp: epoch {} applied batch {} hw {} lowest open hole {}{}\n",
                c.epoch,
                c.applied_batch_id,
                c.high_watermark,
                c.lowest_open_hole
                    .map_or_else(|| "-".to_string(), |h| h.to_string()),
                if c.clamped { " (cutoff lowered)" } else { "" }
            ));
        }
        if let Some(e) = &self.epoch_scope {
            out.push_str(&format!("epoch scope: {} = {}\n", e.column, e.epoch));
        }
        if self.partition_details.is_empty() {
            out.push_str("partitions: none\n");
        } else {
            out.push_str("partitions:\n");
            for p in &self.partition_details {
                out.push_str(&format!("  {} {} ({} rows)\n", p.action, p.name, p.rows));
            }
        }
        out
    }
}

/// Everything the server needs to build the same request the worker would.
#[derive(Clone)]
pub struct PurgePreviewService {
    previewer: Arc<dyn PurgePreviewer>,
    config_repo: ConfigRepo,
    state_store: Arc<dyn StateStore>,
    log_db: String,
    raw_db: String,
}

impl PurgePreviewService {
    pub fn new(
        previewer: Arc<dyn PurgePreviewer>,
        config_repo: ConfigRepo,
        state_store: Arc<dyn StateStore>,
        log_db: impl Into<String>,
        raw_db: impl Into<String>,
    ) -> Self {
        Self {
            previewer,
            config_repo,
            state_store,
            log_db: log_db.into(),
            raw_db: raw_db.into(),
        }
    }

    /// Resolve the purge in `params` for `table` and preview it. `None` when it is not a Doris
    /// log / raw purge (Oracle CDC, backup retention). `pinned` fixes the cutoff (approval).
    pub async fn compute(
        &self,
        table: &str,
        params: &Value,
        now: DateTime<Utc>,
        pinned: Option<PurgeCutoff>,
    ) -> Result<Option<ComputedPurgePreview>> {
        // Same parsing as the worker's JobSpec (`retention_days` resolves against `now`).
        let spec = JobSpec::from_approval_at(0, "Purge", table, params, now)?;
        let JobAction::Purge(pp) = &spec.action else {
            return Ok(None);
        };
        let layer = match pp.target {
            PurgeTarget::Log => DorisPurgeLayer::Log,
            PurgeTarget::Raw => DorisPurgeLayer::Raw,
            PurgeTarget::OracleCdc | PurgeTarget::Backup => return Ok(None),
        };
        let (req, requested) = self.build_request(table, pp, layer, pinned).await?;
        let tz = self.raw_time_zone(table, layer).await?;
        let preview = self.previewer.preview(&req, tz.as_deref(), now).await?;
        Ok(Some(summarize(pp, &req, &preview, requested, now)))
    }

    async fn raw_time_zone(&self, table: &str, layer: DorisPurgeLayer) -> Result<Option<String>> {
        if layer != DorisPurgeLayer::Raw {
            return Ok(None);
        }
        let Some(tbl) = self.config_repo.get_table(table).await? else {
            return Ok(None);
        };
        let source = &tbl.item.source;
        let src = self
            .config_repo
            .get_source(source)
            .await?
            .ok_or_else(|| {
                Error::InvalidInput(format!(
                    "raw purge of '{table}': source '{source}' is not configured, so the partition time zone is unknown"
                ))
            })?;
        Ok(Some(src.item.timezone))
    }

    async fn meta_columns(&self, table: &str) -> MetaColumnNames {
        let mut cols = MetaColumnNames::defaults();
        if let Ok(Some(tbl)) = self.config_repo.get_table(table).await {
            cols = tbl.item.meta_columns;
        }
        let ctl = ControlStore::new(self.config_repo.raw_store_arc());
        if let Ok(ctl) = ctl.load(table).await
            && let Some(names) = ctl.meta_names
        {
            cols = names;
        }
        cols
    }

    /// The request the worker builds for an approved purge (fixed cutoff, apply coverage of the
    /// table's checkpoint). Returns it with the cutoff as requested.
    async fn build_request(
        &self,
        table: &str,
        pp: &PurgeParams,
        layer: DorisPurgeLayer,
        pinned: Option<PurgeCutoff>,
    ) -> Result<(DorisPurgeRequest, Option<PurgeCutoff>)> {
        let database = match layer {
            DorisPurgeLayer::Log => self.log_db.clone(),
            DorisPurgeLayer::Raw => self.raw_db.clone(),
        };
        let method_str = pp
            .method
            .as_deref()
            .unwrap_or("drop_partition")
            .trim()
            .to_ascii_lowercase();
        let fixed = pinned.or_else(|| {
            pp.before_serial
                .map(PurgeCutoff::BeforeSerial)
                .or(pp.before_time.map(PurgeCutoff::BeforeTime))
        });
        let need = |what: &str| {
            fixed.ok_or_else(|| {
                Error::InvalidInput(format!(
                    "{what} requires before_time, before_serial, or retention_days"
                ))
            })
        };
        let method = match method_str.as_str() {
            "dynamic_partition_ttl" | "dynamic_partition" | "ttl" => {
                let retain_days = pp.retention_days.ok_or_else(|| {
                    Error::InvalidInput("dynamic_partition_ttl requires retention_days > 0".into())
                })?;
                let mut cfg = DynamicPartitionConfig::days(retain_days);
                if let Some(end) = pp
                    .extra
                    .get("dynamic_partition_end")
                    .and_then(Value::as_u64)
                {
                    cfg.end = u32::try_from(end).ok();
                }
                if let Some(prefix) = pp
                    .extra
                    .get("dynamic_partition_prefix")
                    .and_then(Value::as_str)
                {
                    cfg.prefix = Some(prefix.to_string());
                }
                DorisPurgeMethod::DynamicPartitionTtl(cfg)
            }
            "drop_partition" | "drop" => DorisPurgeMethod::DropOrTruncatePartition {
                op: PartitionPurgeOp::Drop,
                cutoff: need("drop_partition")?,
            },
            "truncate_partition" | "truncate" => DorisPurgeMethod::DropOrTruncatePartition {
                op: PartitionPurgeOp::Truncate,
                cutoff: need("truncate_partition")?,
            },
            "lightweight_delete" | "delete" => DorisPurgeMethod::LightweightDelete {
                cutoff: need("lightweight_delete")?,
                column: pp.column.clone(),
                batch_rows: pp.batch_rows.unwrap_or(DEFAULT_DELETE_BATCH_ROWS),
                max_batches: pp.max_batches,
            },
            other => {
                return Err(Error::InvalidInput(format!(
                    "unsupported Doris purge method '{other}'"
                )));
            }
        };
        let requested = match &method {
            DorisPurgeMethod::DynamicPartitionTtl(_) => None,
            _ => fixed,
        };
        let apply_coverage = match layer {
            DorisPurgeLayer::Log => self
                .state_store
                .load(table)
                .await?
                .and_then(|cp| LogApplyCoverage::from_checkpoint_state(&cp.state)),
            DorisPurgeLayer::Raw => None,
        };
        let req = DorisPurgeRequest {
            logical_table: table.to_string(),
            database,
            table: table.to_string(),
            layer,
            allow_raw_purge: pp.allow_raw_purge,
            meta_columns: self.meta_columns(table).await,
            method,
            apply_coverage,
            approved_partitions: None,
        };
        req.validate()?;
        Ok((req, requested))
    }
}

fn summarize(
    pp: &PurgeParams,
    req: &DorisPurgeRequest,
    preview: &DorisPurgePreview,
    requested: Option<PurgeCutoff>,
    now: DateTime<Utc>,
) -> ComputedPurgePreview {
    let mut partition_details = Vec::new();
    let mut kept = 0;
    for plan in &preview.partitions {
        let action = match plan.decision {
            PartitionDecision::Drop => "drop",
            PartitionDecision::Truncate => "truncate",
            PartitionDecision::ExpireByTtl => "expire_by_ttl",
            PartitionDecision::Skip { .. } => {
                kept += 1;
                continue;
            }
        };
        partition_details.push(PartitionDetail {
            name: plan.partition.name.clone(),
            rows: plan.partition.row_count,
            action: action.into(),
            range: plan.partition.range_raw.clone(),
        });
    }
    let partitions = preview.targeted_partition_names();
    let clamp = req.apply_coverage.as_ref().and_then(|c| {
        (req.layer == DorisPurgeLayer::Log).then(|| ClampInfo {
            epoch: c.epoch,
            applied_batch_id: c.applied_batch_id,
            high_watermark: c.hw,
            lowest_open_hole: c.lowest_open_hole,
            clamped: requested.is_some() && requested != preview.effective_cutoff,
        })
    });
    ComputedPurgePreview {
        target: pp.target,
        method: preview.method_name.clone(),
        partitions,
        estimated_rows: Some(preview.estimated_rows),
        estimated_batches: Some(preview.estimated_batches),
        allow_raw_purge: preview.allow_raw_purge,
        note: None,
        database: preview.database.clone(),
        table: preview.table.clone(),
        computed_at: now,
        cutoff: requested,
        effective_cutoff: preview.effective_cutoff,
        partition_details,
        kept_partitions: kept,
        epoch_scope: match (preview.serial_epoch, &preview.epoch_column) {
            (Some(epoch), Some(column)) => Some(EpochScope {
                epoch,
                column: column.clone(),
            }),
            _ => None,
        },
        clamp,
        summary: preview.summary.clone(),
        submitted: None,
    }
}

fn cutoff_rank(c: PurgeCutoff) -> Option<(u8, i128)> {
    match c {
        PurgeCutoff::BeforeTime(t) => Some((0, i128::from(t.timestamp_micros()))),
        PurgeCutoff::BeforeDate(_) => None,
        PurgeCutoff::BeforeSerial(s) => Some((1, i128::from(s))),
    }
}

/// Refuse when `fresh` would act on anything `stored` did not show: another table or scope, a
/// partition outside the stored set, or (lightweight delete) a higher cutoff or more rows.
pub fn check_not_widened(
    stored: &ComputedPurgePreview,
    fresh: &ComputedPurgePreview,
) -> Result<()> {
    let resubmit = "the requester must resubmit the request";
    if (&stored.target, &stored.database, &stored.table)
        != (&fresh.target, &fresh.database, &fresh.table)
    {
        return Err(Error::InvalidInput(format!(
            "purge approval refused: the purge now targets {}.{} ({}) instead of {}.{} ({}); {resubmit}",
            fresh.database,
            fresh.table,
            fresh.target.as_str(),
            stored.database,
            stored.table,
            stored.target.as_str()
        )));
    }
    if stored.epoch_scope != fresh.epoch_scope {
        return Err(Error::InvalidInput(format!(
            "purge approval refused: the epoch scope changed since submission ({:?} -> {:?}); {resubmit}",
            stored.epoch_scope.as_ref().map(|e| e.epoch),
            fresh.epoch_scope.as_ref().map(|e| e.epoch),
        )));
    }
    let extra: Vec<&str> = fresh
        .partitions
        .iter()
        .filter(|p| !stored.partitions.contains(p))
        .map(String::as_str)
        .collect();
    if !extra.is_empty() {
        return Err(Error::InvalidInput(format!(
            "purge approval refused: it would now also act on partition(s) [{}] that were not in the preview shown at submission ([{}]); {resubmit}",
            extra.join(", "),
            stored.partitions.join(", ")
        )));
    }
    if fresh.method == "lightweight_delete" {
        let grew = match (stored.effective_cutoff, fresh.effective_cutoff) {
            (Some(a), Some(b)) => match (cutoff_rank(a), cutoff_rank(b)) {
                (Some((ka, va)), Some((kb, vb))) => ka != kb || vb > va,
                _ => a != b,
            },
            (None, None) => false,
            _ => true,
        };
        if grew {
            return Err(Error::InvalidInput(format!(
                "purge approval refused: the effective cutoff moved up since submission ({:?} -> {:?}); {resubmit}",
                stored.effective_cutoff, fresh.effective_cutoff
            )));
        }
        if fresh.estimated_rows.unwrap_or(0) > stored.estimated_rows.unwrap_or(0) {
            return Err(Error::InvalidInput(format!(
                "purge approval refused: the delete would now remove ~{} rows, more than the ~{} in the preview shown at submission; {resubmit}",
                fresh.estimated_rows.unwrap_or(0),
                stored.estimated_rows.unwrap_or(0)
            )));
        }
    }
    Ok(())
}

/// Parse the preview stored in `params.preview`, if it is a server-computed one.
pub fn stored_preview(params: &Value) -> Option<ComputedPurgePreview> {
    let v = params.get("preview")?;
    // Only a server-computed preview carries `computed_at`.
    v.get("computed_at")?;
    serde_json::from_value(v.clone()).ok()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::approval::{
        ApprovalService, ApprovalStatus, DangerousAction, InMemoryApprovalStore,
    };
    use crate::audit::InMemoryAuditStore;
    use crate::auth::Role;
    use crate::metrics::Metrics;
    use chrono::{Duration as Days, NaiveDate};
    use dse_coord_local::Local;
    use dse_core::traits::{Checkpoint, ConfigStore, WorkQueue};
    use dse_purge_doris::{
        PartitionInfo, PartitionPurgePlan, PartitionUpperBound, clamp_log_cutoff, sql,
    };
    use serde_json::json;
    use std::sync::Mutex;

    /// Stands in for Doris: lists canned partitions and decides like `preview_at` (clamp from
    /// the request's apply coverage, then `decide_partition_purge_in`).
    #[derive(Default)]
    struct FakePreviewer {
        parts: Mutex<Vec<PartitionInfo>>,
        seen: Mutex<Vec<DorisPurgeRequest>>,
    }

    impl FakePreviewer {
        fn with(parts: Vec<PartitionInfo>) -> Arc<Self> {
            Arc::new(Self {
                parts: Mutex::new(parts),
                seen: Mutex::new(Vec::new()),
            })
        }
        fn set(&self, parts: Vec<PartitionInfo>) {
            *self.parts.lock().unwrap() = parts;
        }
        fn last_request(&self) -> DorisPurgeRequest {
            self.seen
                .lock()
                .unwrap()
                .last()
                .cloned()
                .expect("a preview")
        }
    }

    #[async_trait]
    impl PurgePreviewer for FakePreviewer {
        async fn preview(
            &self,
            req: &DorisPurgeRequest,
            _tz: Option<&str>,
            now: DateTime<Utc>,
        ) -> Result<DorisPurgePreview> {
            self.seen.lock().unwrap().push(req.clone());
            let DorisPurgeMethod::DropOrTruncatePartition { op, cutoff } = &req.method else {
                panic!("fake handles partition purges only");
            };
            let mut cutoff = *cutoff;
            let mut serial_epoch = None;
            if req.layer == DorisPurgeLayer::Log {
                let cov = req.apply_coverage.as_ref().ok_or_else(|| {
                    Error::InvalidInput(
                        "log purge refused: the applied high watermark is unknown".into(),
                    )
                })?;
                cutoff = clamp_log_cutoff(cutoff, cov, None, None).0;
                if matches!(cutoff, PurgeCutoff::BeforeSerial(_)) {
                    serial_epoch = Some(cov.epoch);
                }
            }
            let mut plans = Vec::new();
            let mut rows = 0;
            for p in self.parts.lock().unwrap().iter() {
                let decision = sql::decide_partition_purge(p, cutoff, sql::op_to_decision(*op));
                if !matches!(decision, PartitionDecision::Skip { .. }) {
                    rows += p.row_count;
                }
                plans.push(PartitionPurgePlan {
                    partition: p.clone(),
                    decision,
                });
            }
            Ok(DorisPurgePreview {
                logical_table: req.logical_table.clone(),
                database: req.database.clone(),
                table: req.table.clone(),
                layer: req.layer,
                method_name: req.method.name().into(),
                method: req.method.clone(),
                allow_raw_purge: req.allow_raw_purge,
                previewed_at: now,
                effective_cutoff: Some(cutoff),
                delete_column: None,
                estimated_rows: rows,
                estimated_batches: 0,
                partitions: plans,
                dynamic_partition: None,
                summary: "fake".into(),
                serial_epoch,
                epoch_column: serial_epoch.map(|_| "dse_epoch".to_string()),
            })
        }
    }

    fn date_part(name: &str, days_ago: i64, rows: u64) -> PartitionInfo {
        let d: NaiveDate = (Utc::now() - Days::days(days_ago)).date_naive();
        PartitionInfo {
            name: name.into(),
            range_raw: format!("upper {d}"),
            upper_bound: PartitionUpperBound::Date(d),
            row_count: rows,
        }
    }

    fn serial_part(name: &str, upper: i128, rows: u64) -> PartitionInfo {
        PartitionInfo {
            name: name.into(),
            range_raw: format!("upper {upper}"),
            upper_bound: PartitionUpperBound::Serial(upper),
            row_count: rows,
        }
    }

    fn setup(fake: &Arc<FakePreviewer>) -> (Arc<Local>, ApprovalService) {
        let local = Arc::new(Local::default());
        let repo = ConfigRepo::new(Arc::clone(&local) as Arc<dyn ConfigStore>);
        let preview = PurgePreviewService::new(
            Arc::clone(fake) as Arc<dyn PurgePreviewer>,
            repo,
            Arc::clone(&local) as Arc<dyn StateStore>,
            "log",
            "raw",
        );
        let svc = ApprovalService::new(
            Arc::new(InMemoryApprovalStore::new()),
            Arc::new(InMemoryAuditStore::new()),
            Arc::new(Metrics::new()),
        )
        .with_work_queue(Arc::clone(&local) as _)
        .with_config_store(Arc::clone(&local) as _)
        .with_state_store(Arc::clone(&local) as _)
        .with_purge_preview(preview);
        (local, svc)
    }

    async fn checkpoint(local: &Local, state: Value) {
        local
            .save_batch(&[Checkpoint {
                table: "t".into(),
                token: 1,
                state,
            }])
            .await
            .unwrap();
    }

    fn cp_state(hw: u64, holes: Value) -> Value {
        json!({"source_name": "ora", "epoch": 2, "hw": hw, "applied_batch_id": 9, "holes": holes})
    }

    async fn submit(
        svc: &ApprovalService,
        params: Value,
    ) -> Result<crate::approval::ApprovalRequest> {
        svc.request(
            "oper1",
            Role::Operator,
            DangerousAction::Purge,
            "t",
            params,
            "free space",
        )
        .await
    }

    async fn approve(svc: &ApprovalService, id: u64) -> Result<crate::approval::ApprovalRequest> {
        svc.approve_and_execute("appr1", Role::Approver, id, None)
            .await
    }

    #[tokio::test]
    async fn submit_computes_and_stores_the_preview_over_operator_typed_values() {
        let fake = FakePreviewer::with(vec![
            date_part("p_old", 30, 100),
            date_part("p_mid", 10, 50),
            date_part("p_new", -1, 7),
        ]);
        let (local, svc) = setup(&fake);
        checkpoint(&local, cp_state(500, json!([]))).await;
        let typed = json!({
            "target": "log", "retention_days": 7,
            "preview": {"method": "drop_partition", "partitions": ["p_new"], "computed_at": "2020-01-01T00:00:00Z"}
        });
        let req = submit(&svc, typed).await.unwrap();
        let pv = stored_preview(&req.params).expect("server preview");
        assert_eq!(
            pv.partitions,
            vec!["p_old", "p_mid"],
            "typed partitions are ignored"
        );
        assert_eq!(pv.estimated_rows, Some(150));
        assert_eq!(pv.kept_partitions, 1);
        assert_eq!(pv.partition_details[0].rows, 100);
        assert!(pv.computed_at > Utc::now() - Days::minutes(1));
        let Some(PurgeCutoff::BeforeTime(cut)) = pv.cutoff else {
            panic!("retention_days resolves to a time cutoff");
        };
        assert!((Utc::now() - Days::days(7) - cut).num_seconds().abs() < 60);
        // The worker reads the same object through PurgePreviewSummary.
        let spec = JobSpec::from_approval(1, "Purge", "t", &req.params).unwrap();
        let JobAction::Purge(pp) = spec.action else {
            panic!()
        };
        assert_eq!(pp.preview.unwrap().partitions, vec!["p_old", "p_mid"]);
        // Doris never saw an approved-partition list at submit.
        assert!(fake.last_request().approved_partitions.is_none());
    }

    #[tokio::test]
    async fn approving_an_unchanged_set_pins_the_submitted_cutoff() {
        let fake = FakePreviewer::with(vec![date_part("p_old", 30, 100), date_part("p_new", 1, 5)]);
        let (local, svc) = setup(&fake);
        checkpoint(&local, cp_state(500, json!([]))).await;
        let req = submit(&svc, json!({"target": "log", "retention_days": 7}))
            .await
            .unwrap();
        let submitted = stored_preview(&req.params).unwrap();
        let done = approve(&svc, req.id).await.unwrap();
        assert_eq!(done.status, ApprovalStatus::ApprovedExecuted);
        let pv = stored_preview(&done.params).unwrap();
        assert_eq!(pv.partitions, vec!["p_old"]);
        assert_eq!(
            pv.submitted.as_ref().unwrap().computed_at,
            submitted.computed_at
        );
        // The queued job runs the cutoff the approver saw, not one derived at execution.
        let leased = local
            .lease("w", 1, std::time::Duration::from_secs(30))
            .await
            .unwrap()
            .pop()
            .expect("enqueued");
        let spec = JobSpec::from_split(&leased.split).unwrap().unwrap();
        let JobAction::Purge(pp) = spec.action else {
            panic!()
        };
        assert_eq!(
            pp.before_time.map(PurgeCutoff::BeforeTime),
            submitted.cutoff
        );
        assert_eq!(pp.preview.unwrap().partitions, vec!["p_old"]);
        // The approval-time recompute ran with the submitted cutoff.
        let DorisPurgeMethod::DropOrTruncatePartition { cutoff, .. } = fake.last_request().method
        else {
            panic!()
        };
        assert_eq!(Some(cutoff), submitted.cutoff);
    }

    #[tokio::test]
    async fn approval_is_refused_when_the_set_grew_and_never_widened_when_it_shrank() {
        let fake = FakePreviewer::with(vec![date_part("p_a", 30, 1), date_part("p_b", 20, 1)]);
        let (local, svc) = setup(&fake);
        checkpoint(&local, cp_state(500, json!([]))).await;
        // A fixed cutoff after every partition above: they all qualify.
        let cutoff = (Utc::now() - Days::days(5)).to_rfc3339();
        let params = json!({"target": "log", "before_time": cutoff});
        let grew = submit(&svc, params.clone()).await.unwrap();
        assert_eq!(stored_preview(&grew.params).unwrap().partitions.len(), 2);
        let shrank = submit(&svc, params).await.unwrap();

        // Another old partition appears before approval.
        fake.set(vec![
            date_part("p_a", 30, 1),
            date_part("p_b", 20, 1),
            date_part("p_c", 15, 9),
        ]);
        let err = approve(&svc, grew.id).await.unwrap_err();
        let Error::InvalidInput(msg) = err else {
            panic!("{err:?}")
        };
        assert!(msg.contains("p_c") && msg.contains("resubmit"), "{msg}");
        assert!(
            msg.contains("[p_c]"),
            "only the new partition is named: {msg}"
        );
        // Still pending, nothing enqueued.
        let listed = svc.list().await.unwrap();
        assert!(listed.iter().all(|r| r.status == ApprovalStatus::Pending));
        assert!(
            local
                .lease("w", 1, std::time::Duration::from_secs(30))
                .await
                .unwrap()
                .is_empty()
        );

        // One partition disappears: approved, and the approved set is the smaller fresh one.
        fake.set(vec![date_part("p_a", 30, 1)]);
        let done = approve(&svc, shrank.id).await.unwrap();
        assert_eq!(
            stored_preview(&done.params).unwrap().partitions,
            vec!["p_a"]
        );
        assert_eq!(
            stored_preview(&done.params)
                .unwrap()
                .submitted
                .unwrap()
                .partitions,
            vec!["p_a", "p_b"]
        );
    }

    #[tokio::test]
    async fn clamp_from_high_watermark_and_lowest_hole_is_applied_and_recorded() {
        let fake = FakePreviewer::with(vec![
            serial_part("p0", 100, 10),
            serial_part("p1", 200, 10),
            serial_part("p2", 300, 10),
            serial_part("p3", 400, 10),
        ]);
        let (local, svc) = setup(&fake);
        checkpoint(&local, cp_state(250, json!([{"start": 150, "end": 160}]))).await;
        let req = submit(&svc, json!({"target": "log", "before_serial": 400}))
            .await
            .unwrap();
        // The request carried the checkpoint's coverage.
        let cov = fake
            .last_request()
            .apply_coverage
            .expect("coverage from the checkpoint");
        assert_eq!(
            (cov.epoch, cov.hw, cov.lowest_open_hole),
            (2, 250, Some(150))
        );
        let pv = stored_preview(&req.params).unwrap();
        assert_eq!(pv.cutoff, Some(PurgeCutoff::BeforeSerial(400)));
        assert_eq!(pv.effective_cutoff, Some(PurgeCutoff::BeforeSerial(150)));
        assert_eq!(pv.partitions, vec!["p0"]);
        let clamp = pv.clamp.clone().unwrap();
        assert!(clamp.clamped);
        assert_eq!(
            (clamp.high_watermark, clamp.lowest_open_hole),
            (250, Some(150))
        );
        assert_eq!(
            pv.epoch_scope,
            Some(EpochScope {
                epoch: 2,
                column: "dse_epoch".into()
            })
        );

        // The hole closes and hw advances before approval: the clamp relaxes, p1 would now be
        // dropped too, so the approval is refused.
        checkpoint(&local, cp_state(450, json!([]))).await;
        let err = approve(&svc, req.id).await.unwrap_err();
        let Error::InvalidInput(msg) = err else {
            panic!("{err:?}")
        };
        assert!(
            msg.contains("p1") && msg.contains("p2") && msg.contains("p3"),
            "{msg}"
        );
    }

    #[tokio::test]
    async fn epoch_change_between_submit_and_approve_is_refused() {
        let fake = FakePreviewer::with(vec![serial_part("p0", 100, 10)]);
        let (local, svc) = setup(&fake);
        checkpoint(&local, cp_state(500, json!([]))).await;
        let req = submit(&svc, json!({"target": "log", "before_serial": 100}))
            .await
            .unwrap();
        let mut state = cp_state(500, json!([]));
        state["epoch"] = json!(3);
        checkpoint(&local, state).await;
        let Error::InvalidInput(msg) = approve(&svc, req.id).await.unwrap_err() else {
            panic!()
        };
        assert!(msg.contains("epoch scope"), "{msg}");
    }

    #[tokio::test]
    async fn log_purge_without_a_checkpoint_cannot_be_submitted() {
        let fake = FakePreviewer::with(vec![date_part("p_old", 30, 1)]);
        let (_local, svc) = setup(&fake);
        let err = submit(&svc, json!({"target": "log", "retention_days": 7}))
            .await
            .unwrap_err();
        assert!(matches!(err, Error::InvalidInput(m) if m.contains("applied high watermark")));
    }

    #[tokio::test]
    async fn non_doris_purge_targets_are_left_alone() {
        let fake = FakePreviewer::with(vec![]);
        let (_local, svc) = setup(&fake);
        let params = json!({"target": "oracle_cdc", "retention_days": 7});
        let req = submit(&svc, params.clone()).await.unwrap();
        assert_eq!(req.params, params);
        assert!(fake.seen.lock().unwrap().is_empty());
        assert_eq!(
            approve(&svc, req.id).await.unwrap().status,
            ApprovalStatus::ApprovedExecuted
        );
    }

    #[test]
    fn lightweight_delete_may_not_gain_rows_or_a_higher_cutoff() {
        let now = Utc::now();
        let base = ComputedPurgePreview {
            target: PurgeTarget::Log,
            method: "lightweight_delete".into(),
            partitions: vec![],
            estimated_rows: Some(10),
            estimated_batches: Some(1),
            allow_raw_purge: false,
            note: None,
            database: "log".into(),
            table: "t".into(),
            computed_at: now,
            cutoff: Some(PurgeCutoff::BeforeSerial(100)),
            effective_cutoff: Some(PurgeCutoff::BeforeSerial(100)),
            partition_details: vec![],
            kept_partitions: 0,
            epoch_scope: None,
            clamp: None,
            summary: String::new(),
            submitted: None,
        };
        check_not_widened(&base, &base).unwrap();
        let mut fewer = base.clone();
        fewer.estimated_rows = Some(3);
        fewer.effective_cutoff = Some(PurgeCutoff::BeforeSerial(80));
        check_not_widened(&base, &fewer).unwrap();
        let mut more = base.clone();
        more.estimated_rows = Some(11);
        assert!(check_not_widened(&base, &more).is_err());
        let mut higher = base.clone();
        higher.effective_cutoff = Some(PurgeCutoff::BeforeSerial(101));
        assert!(check_not_widened(&base, &higher).is_err());
    }
}
