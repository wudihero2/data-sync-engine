//! Concrete [`dse_core::traits::DqCheck`] implementations for:
//! 1. `source_vs_raw_count`
//! 2. `source_vs_raw_fingerprint` (per-UK-segment fingerprint + drill-down + lag classification)
//! 3. `cdc_vs_log` (per-bucket & per-OP_TYPE `COUNT(DISTINCT ...)` + lag classification)
//!
//! Every check records its [`DqReport`] (pass / lag / diff / error) through [`DqResultSink`].

use crate::diff::{CanonicalRow, compare_segments, drill_down_rows};
use crate::doris::DorisDqClient;
use crate::lag::{
    CdcBucketWindow, classify_cdc_vs_log_split, classify_count, classify_fingerprint_diffs,
    classify_time_cdc_vs_log, resolve_cdc_window, resolve_time_cdc_window,
    split_cdc_window_at_log_hw,
};
use crate::oracle_exec::OracleDqClient;
use crate::sink::DqResultSink;
use crate::sqlgen::{DRILL_DOWN_ROW_LIMIT, MAX_DRILL_DOWN_SEGMENTS};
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
/// Rows gathered for the drilled-down mismatched segments of one run.
#[derive(Debug, Default)]
struct DrillRows {
    oracle_rows: Vec<CanonicalRow>,
    doris_rows: Vec<CanonicalRow>,
    /// Mismatched segments not drilled because of [`MAX_DRILL_DOWN_SEGMENTS`].
    omitted_segments: usize,
    /// Drilled segments dropped because a side returned more than [`DRILL_DOWN_ROW_LIMIT`] rows.
    /// Their partial rows would produce bogus missing/extra keys, so none are used.
    row_limited_segments: Vec<usize>,
}

/// Fetch at most [`MAX_DRILL_DOWN_SEGMENTS`] mismatched segments through `fetch`
/// (`segment_id -> (oracle_rows, doris_rows)`), each limited to [`DRILL_DOWN_ROW_LIMIT`] rows.
async fn collect_drill_rows<F, Fut>(mismatched: &[usize], mut fetch: F) -> Result<DrillRows>
where
    F: FnMut(usize) -> Fut,
    Fut: std::future::Future<Output = Result<(Vec<CanonicalRow>, Vec<CanonicalRow>)>>,
{
    let take = mismatched.len().min(MAX_DRILL_DOWN_SEGMENTS);
    let mut out = DrillRows {
        omitted_segments: mismatched.len() - take,
        ..DrillRows::default()
    };
    for &seg_id in &mismatched[..take] {
        let (mut o, mut d) = fetch(seg_id).await?;
        if o.len() > DRILL_DOWN_ROW_LIMIT || d.len() > DRILL_DOWN_ROW_LIMIT {
            out.row_limited_segments.push(seg_id);
            continue;
        }
        out.oracle_rows.append(&mut o);
        out.doris_rows.append(&mut d);
    }
    Ok(out)
}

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
    ///
    /// `known_bounds` are `(MIN, MAX)` CDC serials the caller already fetched; they replace the
    /// extra `cdc_serial_bounds` round trip so one job queries the bounds at most once.
    async fn capture_position(
        &self,
        spec: &TableDqSpec,
        known_bounds: Option<(Option<i64>, Option<i64>)>,
    ) -> Result<CdcPosition> {
        let mut pos = if let Some(provider) = &self.positions {
            provider
                .position_for(&spec.table_name)
                .await?
                .unwrap_or_default()
        } else {
            CdcPosition::default()
        };

        if spec.capture_mode == dse_core::time_capture::CdcCaptureMode::Time
            || pos.is_time_capture()
        {
            pos.capture_mode = dse_core::time_capture::CdcCaptureMode::Time;
            return Ok(pos);
        }

        if pos.oracle_max_serial.is_none() {
            pos.oracle_max_serial = match known_bounds {
                Some((_, max_ser)) => max_ser,
                None => self.oracle.cdc_serial_bounds(spec).await?.1,
            };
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
        let pos = self.capture_position(spec, None).await?;
        let oracle_count = self.oracle.source_count(spec).await?;
        let raw_count = self.doris.raw_count(spec).await?;
        let pending_events =
            if oracle_count != raw_count && pos.has_unapplied_range() && !pos.is_time_capture() {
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
        let pos = self.capture_position(spec, None).await?;
        let plan = self.oracle.plan_segments(spec).await?;
        let ora_fps = self.oracle.segment_fingerprints(spec, &plan).await?;
        let dor_fps = self.doris.segment_fingerprints(spec, &plan).await?;

        let seg_summary = compare_segments(&ora_fps, &dor_fps, plan.num_segments());

        let value_col_names: Vec<String> =
            spec.value_columns.iter().map(|c| c.name.clone()).collect();
        let fetched = collect_drill_rows(&seg_summary.mismatched_segments, |seg_id| {
            let plan = &plan;
            async move {
                let o = self.oracle.fetch_segment_rows(spec, plan, seg_id).await?;
                let d = self.doris.fetch_segment_rows(spec, plan, seg_id).await?;
                Ok((o, d))
            }
        })
        .await?;

        let mut drill = drill_down_rows(
            &fetched.oracle_rows,
            &fetched.doris_rows,
            &value_col_names,
            spec.max_diff_keys.max(1),
        );
        // Segments left undrilled (count cap or row cap) can hold more diffs: never a pass.
        drill.truncated |= fetched.omitted_segments > 0 || !fetched.row_limited_segments.is_empty();

        let pending_keys =
            if !drill.diffs.is_empty() && pos.has_unapplied_range() && !pos.is_time_capture() {
                self.oracle
                    .pending_cdc_keys(
                        spec,
                        pos.applied_hw_serial,
                        &pos.open_holes,
                        drill.diffs.iter().map(|diff| diff.key.clone()).collect(),
                    )
                    .await?
            } else {
                Some(HashSet::new())
            };

        let (mut status, breakdown) = classify_fingerprint_diffs(
            seg_summary.mismatched_segments.len(),
            &drill.diffs,
            drill.truncated,
            &pos,
            pending_keys.as_ref().unwrap_or(&HashSet::new()),
        );
        let reason = if pending_keys.is_none() {
            status = DqStatus::Inconclusive;
            Some("pending CDC key lookup exceeded its Oracle statement budget")
        } else {
            (status == DqStatus::Inconclusive).then_some(
                "segment fingerprints differ but no row differs (fingerprint SQL and row canonicalization disagree)",
            )
        };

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
                "omitted_segments": fetched.omitted_segments,
                "row_limited_segments": fetched.row_limited_segments,
                "diffs": drill.diffs,
            },
            "lag_breakdown": pending_keys.as_ref().map(|_| breakdown),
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
        if spec.capture_mode == dse_core::time_capture::CdcCaptureMode::Time {
            return self.exec_time_cdc_vs_log(spec).await;
        }
        let bounds = self.oracle.cdc_serial_bounds(spec).await?;
        let pos = self.capture_position(spec, Some(bounds)).await?;
        let (min_ser, max_ser) = bounds;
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

    async fn exec_time_cdc_vs_log(&self, spec: &TableDqSpec) -> Result<DqReport> {
        let pos = self.capture_position(spec, None).await?;
        let Some(tc) = spec.time_cdc.as_ref() else {
            return Ok(missing_time_cdc_report(spec, &pos));
        };
        let binding = spec.time_reconcile_binding()?;
        let bucket_secs = dse_source_oracle::sql::TIME_CDC_BUCKET_SECS;
        let bounds = if tc.time_window.is_some() {
            (None, None)
        } else {
            self.oracle.cdc_time_bounds(&binding).await?
        };
        let Some((range, window_truncated)) =
            resolve_time_cdc_window(tc.time_window, bounds, bucket_secs, tc.max_buckets)
        else {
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
                    "capture_mode": "time",
                    "empty_cdc_window": true,
                    "reason": "the time-capture CDC table is empty and no explicit window was given; nothing was compared",
                    "position": pos,
                }),
                detail_ref: None,
            });
        };

        let (ora_buckets, dor_buckets) = tokio::try_join!(
            self.oracle
                .time_cdc_bucket_counts(&binding, range, bucket_secs),
            self.doris
                .log_time_cdc_buckets(&binding, range, bucket_secs),
        )?;
        let (status, cmp) = classify_time_cdc_vs_log(
            &ora_buckets,
            &dor_buckets,
            bucket_secs,
            &pos,
            window_truncated,
            tc.max_buckets,
        );
        let summary = json!({
            "table": spec.table_name,
            "capture_mode": "time",
            "window": [range.lo_micros, range.hi_micros],
            "window_truncated": window_truncated,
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

/// Build an [`DqStatus::Inconclusive`] report when time-mode `cdc_vs_log` lacks discovered
/// `created_at` column metadata (`TableDqSpec.time_cdc` is `None`), refusing to guess the
/// coordinate space.
fn missing_time_cdc_report(spec: &TableDqSpec, pos: &CdcPosition) -> DqReport {
    DqReport {
        id: None,
        sync_table_id: spec.sync_table_id,
        table: spec.table_name.clone(),
        check_kind: CheckKind::CdcVsLog,
        ran_at: Utc::now(),
        status: DqStatus::Inconclusive,
        at_position: Some(pos.to_position_string()),
        summary: json!({
            "table": spec.table_name,
            "capture_mode": "time",
            "reason": "time-capture cdc_vs_log requires discovered created_at column name and OracleColumnType (TableDqSpec.time_cdc is None); refusing to guess coordinate space",
            "position": pos,
        }),
        detail_ref: None,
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
            CheckKind::KeyReconcile => {
                return Err(Error::InvalidInput(
                    "key_reconcile writes repairs and runs as its own job kind, not as a DqCheck"
                        .into(),
                ));
            }
        };
        serde_json::to_value(report).map_err(|e| Error::Backend(e.to_string()))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicUsize, Ordering};

    fn rows(n: usize) -> Vec<CanonicalRow> {
        (0..n)
            .map(|i| CanonicalRow {
                uk: vec![i.to_string()],
                values: vec![],
            })
            .collect()
    }

    #[tokio::test]
    async fn dq_drill_down_bounds_queries_and_rows() {
        let calls = AtomicUsize::new(0);
        let mismatched: Vec<usize> = (0..8).collect();
        let got = collect_drill_rows(&mismatched, |_| {
            calls.fetch_add(1, Ordering::SeqCst);
            async { Ok((rows(3), rows(3))) }
        })
        .await
        .unwrap();
        assert_eq!(calls.load(Ordering::SeqCst), MAX_DRILL_DOWN_SEGMENTS);
        assert_eq!(got.omitted_segments, 8 - MAX_DRILL_DOWN_SEGMENTS);
        assert_eq!(got.oracle_rows.len(), 3 * MAX_DRILL_DOWN_SEGMENTS);
    }

    #[tokio::test]
    async fn dq_drill_down_row_limit_hit_is_reported_not_used() {
        let got = collect_drill_rows(&[5], |_| async {
            Ok((rows(DRILL_DOWN_ROW_LIMIT + 1), rows(DRILL_DOWN_ROW_LIMIT)))
        })
        .await
        .unwrap();
        assert_eq!(got.row_limited_segments, vec![5]);
        assert!(got.oracle_rows.is_empty() && got.doris_rows.is_empty());
    }

    #[test]
    fn truncated_drill_down_without_diffs_is_never_pass() {
        let (status, _) =
            classify_fingerprint_diffs(8, &[], true, &CdcPosition::default(), &HashSet::new());
        assert_ne!(status, DqStatus::Pass);
    }

    #[test]
    fn missing_time_cdc_metadata_refuses_to_guess_and_reports_inconclusive() {
        let spec = TableDqSpec {
            sync_table_id: None,
            table_name: "mfg__time_unknown".into(),
            oracle_owner: "MFGA".into(),
            oracle_table: "ORDERS".into(),
            oracle_cdc_table: Some("ORDERS_CDC".into()),
            doris_raw_db: "raw".into(),
            doris_raw_table: "mfg__time_unknown".into(),
            doris_log_db: Some("log".into()),
            doris_log_table: Some("mfg__time_unknown".into()),
            uk_columns: vec![],
            value_columns: vec![],
            segment_count: 1,
            max_diff_keys: 100,
            cdc_bucket_size: 100,
            cdc_window: None,
            norm_opts: crate::normalize::NormOptions::default(),
            meta_columns: dse_core::meta_columns::MetaColumnNames::defaults(),
            capture_mode: dse_core::time_capture::CdcCaptureMode::Time,
            time_cdc: None,
        };
        assert!(spec.time_reconcile_binding().is_err());
        let pos = CdcPosition {
            capture_mode: dse_core::time_capture::CdcCaptureMode::Time,
            ..CdcPosition::default()
        };
        let report = missing_time_cdc_report(&spec, &pos);
        assert_eq!(report.status, DqStatus::Inconclusive);
        assert_eq!(report.check_kind, CheckKind::CdcVsLog);
        let reason = report.summary["reason"].as_str().unwrap();
        assert!(reason.contains("refusing to guess"));
    }
}
