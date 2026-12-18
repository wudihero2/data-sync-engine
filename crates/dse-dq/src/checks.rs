//! Concrete [`dse_core::traits::DqCheck`] implementations for:
//! 1. `source_vs_raw_count`
//! 2. `source_vs_raw_fingerprint` (per-UK-segment fingerprint + drill-down + lag classification)
//! 3. `cdc_vs_log` (per-bucket & per-OP_TYPE `COUNT(DISTINCT ...)` + lag classification)
//!
//! Every check records its [`DqReport`] (pass / lag / diff / error) through [`DqResultSink`].

use crate::diff::{compare_segments, drill_down_rows};
use crate::doris::DorisDqClient;
use crate::lag::{
    CdcBucketWindow, classify_cdc_vs_log_split, classify_count, classify_fingerprint_diffs,
    resolve_cdc_window, split_cdc_window_at_log_hw,
};
use crate::oracle_exec::OracleDqClient;
use crate::sink::DqResultSink;
use crate::types::{CdcBucketCount, CdcPosition, CheckKind, DqReport, DqStatus, TableDqSpec};
use async_trait::async_trait;
use chrono::Utc;
use dse_core::traits::DqCheck;
use dse_core::{Error, Result};
use serde_json::{Value, json};
use std::collections::{HashMap, HashSet};
use std::sync::Arc;

/// Optional external provider supplying checkpoint watermarks (`log_hw_serial`,
/// `applied_hw_serial`, `open_holes`) from `StateStore` for lag classification.
#[async_trait]
pub trait CdcPositionProvider: Send + Sync {
    async fn position_for(&self, table: &str) -> Result<Option<CdcPosition>>;
}

/// Static in-memory [`CdcPositionProvider`] useful for tests and explicit position overrides.
#[derive(Default, Clone)]
pub struct StaticPositionProvider {
    positions: HashMap<String, CdcPosition>,
}

impl StaticPositionProvider {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn with_position(mut self, table: impl Into<String>, pos: CdcPosition) -> Self {
        self.positions.insert(table.into(), pos);
        self
    }
}

#[async_trait]
impl CdcPositionProvider for StaticPositionProvider {
    async fn position_for(&self, table: &str) -> Result<Option<CdcPosition>> {
        Ok(self.positions.get(table).cloned())
    }
}

/// Shared DQ runner holding Oracle + Doris clients, table specs, optional CDC position provider,
/// and the [`DqResultSink`].
#[derive(Clone)]
pub struct DqEngine {
    oracle: OracleDqClient,
    doris: DorisDqClient,
    specs: Arc<HashMap<String, TableDqSpec>>,
    sink: Arc<dyn DqResultSink>,
    positions: Option<Arc<dyn CdcPositionProvider>>,
}

impl DqEngine {
    pub fn new(
        oracle: OracleDqClient,
        doris: DorisDqClient,
        specs: Vec<TableDqSpec>,
        sink: Arc<dyn DqResultSink>,
    ) -> Self {
        let map = specs
            .into_iter()
            .map(|s| (s.table_name.clone(), s))
            .collect();
        Self {
            oracle,
            doris,
            specs: Arc::new(map),
            sink,
            positions: None,
        }
    }

    pub fn with_position_provider(mut self, provider: Arc<dyn CdcPositionProvider>) -> Self {
        self.positions = Some(provider);
        self
    }

    fn spec_for(&self, table: &str) -> Result<&TableDqSpec> {
        self.specs.get(table).ok_or(Error::NotFound)
    }

    /// Capture CDC position at check time, combining external checkpoint info (if supplied)
    /// with live Oracle CDC `MAX(SERIAL_ID)` and Doris `raw`/`log` `MAX(__serial_id)`.
    async fn capture_position(&self, spec: &TableDqSpec) -> Result<CdcPosition> {
        let mut pos = if let Some(provider) = &self.positions {
            provider
                .position_for(&spec.table_name)
                .await?
                .unwrap_or_default()
        } else {
            CdcPosition::default()
        };

        if pos.oracle_max_serial.is_none() {
            let (_, max_ser) = self.oracle.cdc_serial_bounds(spec).await?;
            pos.oracle_max_serial = max_ser;
        }
        if pos.applied_hw_serial.is_none() && spec.oracle_cdc_table.is_some() {
            pos.applied_hw_serial = self.doris.raw_max_serial(spec).await?;
        }
        if pos.log_hw_serial.is_none() && spec.doris_log_table.is_some() {
            pos.log_hw_serial = self.doris.log_max_serial(spec).await?;
        }
        Ok(pos)
    }

    async fn record_error_report(
        &self,
        spec: Option<&TableDqSpec>,
        table: &str,
        kind: CheckKind,
        err: &Error,
    ) {
        let report = DqReport {
            id: None,
            sync_table_id: spec.and_then(|s| s.sync_table_id),
            table: table.to_string(),
            check_kind: kind,
            ran_at: Utc::now(),
            status: DqStatus::Error,
            at_position: None,
            summary: json!({
                "table": table,
                "error": err.to_string(),
            }),
            detail_ref: None,
        };
        let _ = self.sink.record(&report).await;
    }

    /// Execute `source_vs_raw_count` and persist the result to [`DqResultSink`].
    pub async fn run_source_vs_raw_count(&self, table: &str) -> Result<DqReport> {
        let spec = match self.spec_for(table) {
            Ok(s) => s,
            Err(e) => {
                self.record_error_report(None, table, CheckKind::SourceVsRawCount, &e)
                    .await;
                return Err(e);
            }
        };
        match self.exec_source_vs_raw_count(spec).await {
            Ok(mut report) => {
                let id = self.sink.record(&report).await?;
                report.id = Some(id);
                Ok(report)
            }
            Err(e) => {
                self.record_error_report(Some(spec), table, CheckKind::SourceVsRawCount, &e)
                    .await;
                Err(e)
            }
        }
    }

    async fn exec_source_vs_raw_count(&self, spec: &TableDqSpec) -> Result<DqReport> {
        let pos = self.capture_position(spec).await?;
        let oracle_count = self.oracle.source_count(spec).await?;
        let raw_count = self.doris.raw_count(spec).await?;
        let pending_events = if oracle_count != raw_count && pos.has_unapplied_range() {
            self.oracle
                .pending_cdc_event_count(spec, pos.applied_hw_serial, &pos.open_holes)
                .await?
        } else {
            0
        };
        let status = classify_count(oracle_count, raw_count, &pos, pending_events);
        let summary = json!({
            "table": spec.table_name,
            "oracle_count": oracle_count,
            "raw_count": raw_count,
            "delta": (oracle_count as i128) - (raw_count as i128),
            "pending_cdc_events": pending_events,
            "position": pos,
        });
        Ok(DqReport {
            id: None,
            sync_table_id: spec.sync_table_id,
            table: spec.table_name.clone(),
            check_kind: CheckKind::SourceVsRawCount,
            ran_at: Utc::now(),
            status,
            at_position: Some(pos.to_position_string()),
            summary,
            detail_ref: None,
        })
    }

    /// Execute `source_vs_raw_fingerprint` (segment fingerprint + drill-down + lag classification)
    /// and persist the result to [`DqResultSink`].
    pub async fn run_source_vs_raw_fingerprint(&self, table: &str) -> Result<DqReport> {
        let spec = match self.spec_for(table) {
            Ok(s) => s,
            Err(e) => {
                self.record_error_report(None, table, CheckKind::SourceVsRawFingerprint, &e)
                    .await;
                return Err(e);
            }
        };
        match self.exec_source_vs_raw_fingerprint(spec).await {
            Ok(mut report) => {
                let id = self.sink.record(&report).await?;
                report.id = Some(id);
                Ok(report)
            }
            Err(e) => {
                self.record_error_report(Some(spec), table, CheckKind::SourceVsRawFingerprint, &e)
                    .await;
                Err(e)
            }
        }
    }

    async fn exec_source_vs_raw_fingerprint(&self, spec: &TableDqSpec) -> Result<DqReport> {
        let pos = self.capture_position(spec).await?;
        let plan = self.oracle.plan_segments(spec).await?;
        let ora_fps = self.oracle.segment_fingerprints(spec, &plan).await?;
        let dor_fps = self.doris.segment_fingerprints(spec, &plan).await?;

        let seg_summary = compare_segments(&ora_fps, &dor_fps, plan.num_segments());

        let value_col_names: Vec<String> =
            spec.value_columns.iter().map(|c| c.name.clone()).collect();
        let mut all_ora_rows = Vec::new();
        let mut all_dor_rows = Vec::new();
        for &seg_id in &seg_summary.mismatched_segments {
            let mut o_rows = self.oracle.fetch_segment_rows(spec, &plan, seg_id).await?;
            let mut d_rows = self.doris.fetch_segment_rows(spec, &plan, seg_id).await?;
            all_ora_rows.append(&mut o_rows);
            all_dor_rows.append(&mut d_rows);
        }

        let drill = drill_down_rows(
            &all_ora_rows,
            &all_dor_rows,
            &value_col_names,
            spec.max_diff_keys.max(1),
        );

        let pending_keys: HashSet<Vec<String>> =
            if !drill.diffs.is_empty() && pos.has_unapplied_range() {
                self.oracle
                    .pending_cdc_keys(spec, pos.applied_hw_serial, &pos.open_holes)
                    .await?
            } else {
                HashSet::new()
            };

        let (status, breakdown) = classify_fingerprint_diffs(
            seg_summary.mismatched_segments.len(),
            &drill.diffs,
            drill.truncated,
            &pos,
            &pending_keys,
        );
        let reason = (status == DqStatus::Inconclusive).then_some(
            "segment fingerprints differ but no row differs (fingerprint SQL and row canonicalization disagree)",
        );

        let summary = json!({
            "reason": reason,
            "table": spec.table_name,
            "segments": seg_summary,
            "drill_down": {
                "missing_in_raw": drill.missing_in_raw,
                "extra_in_raw": drill.extra_in_raw,
                "value_diffs": drill.value_diffs,
                "total_diff_keys": drill.total_diff_keys,
                "truncated": drill.truncated,
                "diffs": drill.diffs,
            },
            "lag_breakdown": breakdown,
            "position": pos,
        });
        Ok(DqReport {
            id: None,
            sync_table_id: spec.sync_table_id,
            table: spec.table_name.clone(),
            check_kind: CheckKind::SourceVsRawFingerprint,
            ran_at: Utc::now(),
            status,
            at_position: Some(pos.to_position_string()),
            summary,
            detail_ref: None,
        })
    }

    /// Execute `cdc_vs_log` and persist the result to [`DqResultSink`].
    pub async fn run_cdc_vs_log(&self, table: &str) -> Result<DqReport> {
        let spec = match self.spec_for(table) {
            Ok(s) => s,
            Err(e) => {
                self.record_error_report(None, table, CheckKind::CdcVsLog, &e)
                    .await;
                return Err(e);
            }
        };
        match self.exec_cdc_vs_log(spec).await {
            Ok(mut report) => {
                let id = self.sink.record(&report).await?;
                report.id = Some(id);
                Ok(report)
            }
            Err(e) => {
                self.record_error_report(Some(spec), table, CheckKind::CdcVsLog, &e)
                    .await;
                Err(e)
            }
        }
    }

    async fn exec_cdc_vs_log(&self, spec: &TableDqSpec) -> Result<DqReport> {
        let pos = self.capture_position(spec).await?;
        let (min_ser, max_ser) = self.oracle.cdc_serial_bounds(spec).await?;
        let Some((from_serial, to_serial)) =
            resolve_cdc_window(spec.cdc_window, (min_ser, max_ser))
        else {
            // Nothing to compare (empty CDC table, no explicit window): not a pass.
            return Ok(DqReport {
                id: None,
                sync_table_id: spec.sync_table_id,
                table: spec.table_name.clone(),
                check_kind: CheckKind::CdcVsLog,
                ran_at: Utc::now(),
                status: DqStatus::Inconclusive,
                at_position: Some(pos.to_position_string()),
                summary: json!({
                    "table": spec.table_name,
                    "empty_cdc_window": true,
                    "reason": "the CDC table is empty and no explicit window was given; nothing was compared",
                    "position": pos,
                }),
                detail_ref: None,
            });
        };

        // Query the settled range (at or below the log HW) and the not-yet-ingested range above
        // it separately, so a bucket crossing the HW cannot hide a missing event below it.
        let (settled, above_hw) =
            split_cdc_window_at_log_hw((from_serial, to_serial), pos.log_hw_serial);
        let mut sides: [(Vec<CdcBucketCount>, Vec<CdcBucketCount>); 2] = Default::default();
        for (range, side) in [settled, above_hw].into_iter().zip(sides.iter_mut()) {
            if let Some((lo, hi)) = range {
                side.0 = self.oracle.cdc_buckets(spec, lo, hi).await?;
                side.1 = self.doris.log_cdc_buckets(spec, lo, hi).await?;
            }
        }
        let [(settled_ora, settled_dor), (tail_ora, tail_dor)] = &sides;
        let (status, cmp) = classify_cdc_vs_log_split(
            CdcBucketWindow {
                oracle: settled_ora,
                doris: settled_dor,
            },
            CdcBucketWindow {
                oracle: tail_ora,
                doris: tail_dor,
            },
            spec.cdc_bucket_size,
            &pos,
        );
        let summary = json!({
            "table": spec.table_name,
            "window": [from_serial, to_serial],
            "settled_window": settled,
            "above_log_hw_window": above_hw,
            "comparison": cmp,
            "position": pos,
        });
        Ok(DqReport {
            id: None,
            sync_table_id: spec.sync_table_id,
            table: spec.table_name.clone(),
            check_kind: CheckKind::CdcVsLog,
            ran_at: Utc::now(),
            status,
            at_position: Some(pos.to_position_string()),
            summary,
            detail_ref: None,
        })
    }

    /// Build a [`dse_core::traits::DqCheck`] handle for a specific [`CheckKind`].
    pub fn as_check(&self, kind: CheckKind) -> KindDqCheck {
        KindDqCheck {
            engine: self.clone(),
            kind,
        }
    }
}

/// Concrete [`DqCheck`] adapter executing one [`CheckKind`] via [`DqEngine`] and returning
/// the serialized [`DqReport`] as `serde_json::Value`.
#[derive(Clone)]
pub struct KindDqCheck {
    engine: DqEngine,
    kind: CheckKind,
}

#[async_trait]
impl DqCheck for KindDqCheck {
    async fn check(&self, table: &str) -> Result<Value> {
        let report = match self.kind {
            CheckKind::SourceVsRawCount => self.engine.run_source_vs_raw_count(table).await?,
            CheckKind::SourceVsRawFingerprint => {
                self.engine.run_source_vs_raw_fingerprint(table).await?
            }
            CheckKind::CdcVsLog => self.engine.run_cdc_vs_log(table).await?,
        };
        serde_json::to_value(report).map_err(|e| Error::Backend(e.to_string()))
    }
}
