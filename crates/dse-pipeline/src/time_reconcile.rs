//! Reconcile of a time-capture table and its `reconciled_through` watermark
//! (docs/cdc-time-capture.md section 7.8).
//!
//! The run compares per-minute counts of the Oracle queue table and of the Doris log
//! ([`dse_reconcile::reconcile_time`]) over the **settled** part of the current epoch, then
//! persists how far everything matched. The time-mode Oracle purge never deletes queue rows at
//! or above that watermark (`min(hw_ts - settle_window, reconciled_through)`), so a row the
//! stream missed stays in the queue until someone looks at it.
//!
//! Range of one run, in the column's native micros (`(lo, hi]`):
//!
//! - `hi` = `hw_ts - settle_window`, aligned down to a bucket start: buckets above it are
//!   still being swept (unsettled, or a backfill in progress) and are never compared.
//! - `lo` = the persisted watermark of this epoch (minus one microsecond: the watermark is
//!   exclusive), else where capture of the epoch began (`TimeCaptureState::start_micros`;
//!   older rows are in the queue but were never captured, the initial load covered them).
//!   A purged log range is skipped.
//! - At most [`MAX_TIME_RECONCILE_SPAN`] per run (one bucket-count row per minute on each
//!   side), so a long backlog is caught up over several runs.
//!
//! The watermark never moves past a missing row, an unresolved or truncated bucket, or a
//! paused table (`DSE-013`). It is stored per epoch: a SwitchSource or a serial-to-time
//! rebaseline starts the new epoch without one, so the purge waits for a reconcile.

use crate::context::PipelineContext;
use dse_core::{Error, Result};
use dse_jobs::ReconcileParams;
use dse_reconcile::{TimeRange, TimeReconcileReport, TimeReconcileRequest, reconcile_time};
use serde::{Deserialize, Serialize};
use std::time::Duration;

const TIME_RECONCILE_WATERMARK_PREFIX: &str = "dse-pipeline:reconcile-time:";

/// The longest range one time-mode reconcile compares (1,440 one-minute buckets).
pub const MAX_TIME_RECONCILE_SPAN: Duration = Duration::from_secs(24 * 3600);

/// Persisted progress of the time-mode reconcile of one table.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct TimeReconcileWatermark {
    pub epoch: u32,
    /// Exclusive, native micros: every queue row created before it (and after the epoch's
    /// start) is in the log.
    pub reconciled_through_micros: i64,
    /// The same bound as a UTC instant (the earliest instant of an ambiguous wall clock time,
    /// so never later than the native bound): what the Oracle purge compares against.
    pub reconciled_through_utc_micros: i64,
}

/// Config-store key of the time-mode reconcile watermark of `table`.
pub fn time_reconcile_watermark_key(table: &str) -> String {
    format!("{TIME_RECONCILE_WATERMARK_PREFIX}{table}")
}

/// The time-mode reconcile watermark of `table`, with its config version.
pub async fn load_time_reconcile_watermark(
    config: &dyn dse_core::traits::ConfigStore,
    table: &str,
) -> Result<(Option<u64>, Option<TimeReconcileWatermark>)> {
    let Some(entry) = config.get(&time_reconcile_watermark_key(table)).await? else {
        return Ok((None, None));
    };
    let wm = serde_json::from_value(entry.value)
        .map_err(|e| Error::Backend(format!("decode time reconcile watermark for {table}: {e}")))?;
    Ok((Some(entry.version), Some(wm)))
}

/// What one time-mode reconcile found.
#[derive(Debug, Clone, Serialize)]
pub struct TimeReconcileOutcome {
    pub summary: String,
    /// Compared native range `(lo, hi]` (empty when nothing was compared).
    pub compared: (i64, i64),
    pub missing_rowids: usize,
    pub extra_rowids: usize,
    pub unresolved_buckets: usize,
    pub clean: bool,
    pub truncated: bool,
    /// The watermark after this run (`None`: there is none for this epoch).
    pub reconciled_through_micros: Option<i64>,
    /// Why nothing was compared, if so.
    pub blocked_by: Option<String>,
    #[serde(skip)]
    pub report: Option<TimeReconcileReport>,
}

impl TimeReconcileOutcome {
    fn blocked(reason: String, wm: Option<TimeReconcileWatermark>) -> Self {
        Self {
            summary: format!("time-reconcile not run: {reason}"),
            compared: (0, 0),
            missing_rowids: 0,
            extra_rowids: 0,
            unresolved_buckets: 0,
            clean: false,
            truncated: false,
            reconciled_through_micros: wm.map(|w| w.reconciled_through_micros),
            blocked_by: Some(reason),
            report: None,
        }
    }
}

fn micros(d: Duration) -> i64 {
    i64::try_from(d.as_micros()).unwrap_or(i64::MAX)
}

/// Reconcile the settled part of the current epoch of time-capture `table` and advance its
/// watermark (see the module docs).
pub async fn run_reconcile_time(
    ctx: &PipelineContext,
    table: &str,
    params: &ReconcileParams,
) -> Result<TimeReconcileOutcome> {
    let sides = ctx
        .reconcile
        .clone()
        .ok_or_else(|| Error::InvalidInput("no reconcile sides configured".into()))?;
    let entry = ctx.refresh_table(table).await?;
    let schema = entry.schema();
    let cfg = entry.cdc_capture.time_config()?;
    let cp = ctx.checkpoint(table).await?;
    let epoch = cp.epoch;
    let config = ctx.control.config();
    let (_, wm) = load_time_reconcile_watermark(config.as_ref(), table).await?;
    let wm = wm.filter(|w| w.epoch == epoch);
    let Some(state) = cp.time_capture.as_ref() else {
        return Ok(TimeReconcileOutcome::blocked(
            "the stream has not captured anything yet in time mode".into(),
            wm,
        ));
    };
    if let Some(reason) = &state.paused_reason {
        return Ok(TimeReconcileOutcome::blocked(
            format!(
                "time capture is paused ({}, {reason:?}); rebaseline first",
                reason.code()
            ),
            wm,
        ));
    }
    let bucket = micros(cfg.bucket);
    let settled = state.hw_ts_micros.saturating_sub(micros(cfg.settle_window));
    let hi_settled = settled.div_euclid(bucket) * bucket;
    let base_lo = match (wm, state.start_micros) {
        (Some(w), _) => w.reconciled_through_micros.saturating_sub(1),
        (None, Some(start)) => start,
        (None, None) => {
            return Ok(TimeReconcileOutcome::blocked(
                "the checkpoint does not record where capture of this epoch began (written \
                 before reconcile support); rebaseline the table to start a new epoch"
                    .into(),
                None,
            ));
        }
    };
    let explicit_window = params.window_minutes.is_some();
    let lo = match params.window_minutes {
        Some(m) => base_lo
            .max(hi_settled.saturating_sub(micros(Duration::from_secs(m.saturating_mul(60))))),
        None => base_lo,
    };
    let hi = hi_settled.min(lo.saturating_add(micros(MAX_TIME_RECONCILE_SPAN)));
    let bounds = ctx.hooks.purge.bounds_for_epoch(table, epoch).await?;
    let mut req = TimeReconcileRequest::new(TimeRange::new(lo, hi.max(lo)));
    req.purge_cutoff_micros = bounds.log_time_ms.map(|ms| {
        dse_engine::native_time::utc_to_native(schema.created_at_tz, ms.saturating_mul(1000))
    });
    let rep = if req.range.is_empty() {
        TimeReconcileReport {
            requested: req.range,
            compared: req.range,
            reconciled_through_micros: req.range.hi_micros,
            ..TimeReconcileReport::default()
        }
    } else {
        let (oracle, log) = sides.time_sides(&entry, epoch).await?;
        reconcile_time(oracle.as_ref(), log.as_ref(), &req).await?
    };
    if !rep.missing_rowids.is_empty() {
        tracing::warn!(
            table,
            epoch,
            missing = rep.missing_rowids.len(),
            first = rep.missing_rowids.first().map(String::as_str),
            "time-mode reconcile: settled queue rows are missing from the log; the purge \
             watermark stops before them (rebuild with DataInit to repair raw)"
        );
    }
    // The epoch must not have changed while comparing (a SwitchSource or rebaseline).
    let saved = if ctx.checkpoint(table).await?.epoch == epoch {
        save_time_reconcile_watermark(ctx, table, epoch, &rep, explicit_window, |n| {
            dse_engine::native_time::native_bound_to_utc(schema.created_at_tz, n)
        })
        .await?
    } else {
        wm
    };
    Ok(TimeReconcileOutcome {
        summary: rep.summary(),
        compared: (rep.compared.lo_micros, rep.compared.hi_micros),
        missing_rowids: rep.missing_rowids.len(),
        extra_rowids: rep.extra_rowids.len(),
        unresolved_buckets: rep.unresolved_buckets.len(),
        clean: rep.is_clean(),
        truncated: rep.keys_truncated,
        reconciled_through_micros: saved.map(|w| w.reconciled_through_micros),
        blocked_by: None,
        report: Some(rep),
    })
}

/// The watermark after `rep`, by the serial reconcile's rules: a scheduled run creates it, a
/// contiguous run advances it, a run that found a problem below it moves it back, and an
/// explicit window never creates one (it did not start at the epoch's beginning).
fn next_watermark(
    prev: Option<TimeReconcileWatermark>,
    epoch: u32,
    rep: &TimeReconcileReport,
    explicit_window: bool,
    to_utc: impl Fn(i64) -> i64,
) -> Option<TimeReconcileWatermark> {
    let through = rep.reconciled_through_micros;
    let make = || TimeReconcileWatermark {
        epoch,
        reconciled_through_micros: through,
        reconciled_through_utc_micros: to_utc(through),
    };
    match prev.filter(|w| w.epoch == epoch) {
        None if explicit_window || rep.compared.is_empty() => None,
        None => Some(make()),
        Some(p) => {
            let contiguous_advance = rep.requested.lo_micros < p.reconciled_through_micros
                && through > p.reconciled_through_micros;
            let regression_found = !rep.is_clean() && through < p.reconciled_through_micros;
            (contiguous_advance || regression_found).then(make)
        }
    }
}

async fn save_time_reconcile_watermark(
    ctx: &PipelineContext,
    table: &str,
    epoch: u32,
    rep: &TimeReconcileReport,
    explicit_window: bool,
    to_utc: impl Fn(i64) -> i64,
) -> Result<Option<TimeReconcileWatermark>> {
    let config = ctx.control.config();
    let key = time_reconcile_watermark_key(table);
    for attempt in 0..2 {
        let (version, existing) = load_time_reconcile_watermark(config.as_ref(), table).await?;
        let current = existing.filter(|w| w.epoch == epoch);
        let Some(next) = next_watermark(existing, epoch, rep, explicit_window, &to_utc) else {
            return Ok(current);
        };
        let value = serde_json::to_value(next).map_err(|e| {
            Error::Backend(format!("encode time reconcile watermark for {table}: {e}"))
        })?;
        match config.put(&key, version, value).await {
            Ok(_) => return Ok(Some(next)),
            Err(Error::Conflict) if attempt == 0 => continue,
            Err(Error::Conflict) => return Ok(current),
            Err(e) => return Err(e),
        }
    }
    Ok(None)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn rep(lo: i64, hi: i64, through: i64, clean: bool) -> TimeReconcileReport {
        TimeReconcileReport {
            requested: TimeRange::new(lo, hi),
            compared: TimeRange::new(lo, hi),
            reconciled_through_micros: through,
            missing_rowids: if clean { vec![] } else { vec!["R".into()] },
            ..TimeReconcileReport::default()
        }
    }

    #[test]
    fn watermark_rules_follow_the_serial_reconcile() {
        let id = |n| n;
        // First scheduled run creates it; an explicit window does not.
        let w = next_watermark(None, 1, &rep(10, 100, 100, true), false, id).unwrap();
        assert_eq!(w.reconciled_through_micros, 100);
        assert!(next_watermark(None, 1, &rep(10, 100, 100, true), true, id).is_none());
        // Contiguous advance (lo = watermark - 1).
        let w2 = next_watermark(Some(w), 1, &rep(99, 200, 200, true), false, id).unwrap();
        assert_eq!(w2.reconciled_through_micros, 200);
        // A gap does not advance it.
        assert!(next_watermark(Some(w2), 1, &rep(300, 400, 400, true), false, id).is_none());
        // A missing row below it moves it back.
        let w3 = next_watermark(Some(w2), 1, &rep(0, 400, 150, false), true, id).unwrap();
        assert_eq!(w3.reconciled_through_micros, 150);
        // Another epoch's watermark is ignored.
        assert!(next_watermark(Some(w2), 2, &rep(10, 100, 100, true), true, id).is_none());
        // The UTC bound is stored next to the native one.
        let w4 = next_watermark(None, 1, &rep(0, 50, 50, true), false, |n| n - 7).unwrap();
        assert_eq!(w4.reconciled_through_utc_micros, 43);
    }
}
