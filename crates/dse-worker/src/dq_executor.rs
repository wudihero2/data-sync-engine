//! Real [`JobExecutor`] implementation for DQ (`JobAction::Dq`) jobs backed by `dse-dq`,
//! persisting results via `DqResultSink` and alerting `DSE-001` (`AlertKind::DqDiff`) via `dse-ops`
//! whenever any check reports `DqStatus::Diff`.
//!
//! All non-DQ job kinds delegate cleanly to a configurable fallback executor (defaulting to
//! [`StubJobExecutor`]) until the remaining engine pipelines are wired.

use crate::runtime::{JobExecutor, StubJobExecutor, WorkerAlertRouter};
use async_trait::async_trait;
use dse_core::{Result, Split};
use dse_dq::{DqEngine, DqReport, DqStatus};
use dse_jobs::{DqCheckKind, JobAction, JobSpec};
use dse_ops::{AlertContext, AlertKind, AlertLang};
use std::sync::Arc;
use tracing::{info, warn};

/// Executes `JobAction::Dq` splits via [`DqEngine`] and delegates all other splits to `fallback`.
pub struct DqJobExecutor {
    dq_engine: Arc<DqEngine>,
    alerts: WorkerAlertRouter,
    fallback: Arc<dyn JobExecutor>,
    alert_lang: AlertLang,
}

impl DqJobExecutor {
    pub fn new(dq_engine: Arc<DqEngine>, alerts: WorkerAlertRouter) -> Self {
        Self {
            dq_engine,
            alerts,
            fallback: Arc::new(StubJobExecutor),
            alert_lang: AlertLang::ZhTw,
        }
    }

    pub fn with_fallback(mut self, fallback: Arc<dyn JobExecutor>) -> Self {
        self.fallback = fallback;
        self
    }

    pub fn with_alert_lang(mut self, lang: AlertLang) -> Self {
        self.alert_lang = lang;
        self
    }

    async fn run_dq_job(&self, spec: &JobSpec, checks: &[DqCheckKind]) -> Result<Vec<DqReport>> {
        let effective_checks: Vec<DqCheckKind> = if checks.is_empty() {
            vec![DqCheckKind::SourceVsRawCount]
        } else {
            checks.to_vec()
        };

        let mut reports = Vec::with_capacity(effective_checks.len());
        for kind in effective_checks {
            let report = match kind {
                DqCheckKind::SourceVsRawCount => {
                    self.dq_engine.run_source_vs_raw_count(&spec.table).await?
                }
                DqCheckKind::SourceVsRawFingerprint => {
                    self.dq_engine
                        .run_source_vs_raw_fingerprint(&spec.table)
                        .await?
                }
                DqCheckKind::CdcVsLog => self.dq_engine.run_cdc_vs_log(&spec.table).await?,
            };
            info!(
                table = %report.table,
                check = report.check_kind.as_str(),
                status = report.status.as_str(),
                result_id = ?report.id,
                "DQ check completed"
            );
            if report.status == DqStatus::Diff {
                warn!(
                    table = %report.table,
                    check = report.check_kind.as_str(),
                    summary = %report.summary,
                    "DQ diff detected; emitting DSE-001 alert"
                );
                let event = AlertKind::DqDiff.render(
                    self.alert_lang,
                    &AlertContext {
                        table: Some(report.table.clone()),
                        action: Some(report.check_kind.as_str().to_string()),
                        detail: Some(format!(
                            "check={} position={} summary={}",
                            report.check_kind.as_str(),
                            report.at_position.as_deref().unwrap_or("-"),
                            report.summary
                        )),
                        ..Default::default()
                    },
                );
                self.alerts.emit(&event).await;
            }
            reports.push(report);
        }
        Ok(reports)
    }
}

#[async_trait]
impl JobExecutor for DqJobExecutor {
    async fn execute_split(&self, split: &Split) -> Result<u64> {
        if let Some(decoded) = JobSpec::from_split(split) {
            let spec = decoded?;
            if let JobAction::Dq(ref params) = spec.action {
                let reports = self.run_dq_job(&spec, &params.checks).await?;
                return Ok(reports.len() as u64);
            }
        }
        self.fallback.execute_split(split).await
    }

    async fn enumerate_tick(&self, table: &str, fencing_token: u64) -> Result<Option<u64>> {
        self.fallback.enumerate_tick(table, fencing_token).await
    }
}
