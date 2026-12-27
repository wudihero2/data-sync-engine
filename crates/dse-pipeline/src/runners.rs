//! One runner per `dse_jobs::JobAction`.
//!
//! Every runner takes the table, its typed parameters, the job id and a [`PipelineContext`],
//! and returns a typed outcome; [`run_job`] dispatches a whole `JobSpec` and returns a
//! [`JobOutcome`] (summary + JSON detail).
//!
//! Runners that act on a streaming table (DataInit with a CDC target, SwitchSource, Replay
//! from Oracle CDC, Reconcile, RenameMetaColumns) never touch the stream's memory: they read
//! the saved checkpoint and the control record, and changes that need the stream stopped go
//! through [`crate::ops::run_op`] (run by the stream owner, wherever it runs, or directly when
//! no stream runs). Every runner starts from [`PipelineContext::refresh_table`].

use crate::context::{PipelineContext, SyncMode, TableEntry};
use crate::control::OpRequest;
use crate::ops::{job_op_id, run_job_op, run_op};
use crate::stream::{CdcHandle, StreamStats, acquire_table_maintenance, load_checkpoint};
use crate::switch::SwitchRecord;
use chrono::{DateTime, Utc};
use dse_core::identity::ReinitRequired;
use dse_core::{Error, Result, Split, SplitPayload};
use dse_engine::checkpoint::SavedHole;
use dse_engine::payload::RawMeta;
use dse_engine::{
    ApplyRequest, BatchIncrConfig, BatchIncrJob, DataInitIncrJob, EngineSource, FullJob,
    FullJobConfig, RawTarget, RawWriteBatch, SharedWritePermit, TableCheckpointState, TableSchema,
    worker_no,
};
use dse_jobs::{
    AdjustCheckpointParams, BatchIncrParams, CdcStreamParams, DataInitParams, FullParams,
    JobAction, JobSpec, ReconcileParams, RenameMetaColumnsParams, ReplayParams, SwitchSourceParams,
};
use dse_reconcile::LogDates;
use dse_reconcile::{ReconcileReport, ReconcileRequest, SerialRange, merge_ranges, reconcile};
use serde::Serialize;
use serde_json::Value;
use std::collections::BTreeSet;
use std::sync::Arc;
use std::time::Duration;

/// Result of [`run_job`].
#[derive(Debug, Clone, Serialize)]
pub struct JobOutcome {
    pub kind: &'static str,
    pub table: String,
    pub summary: String,
    pub detail: Value,
}

fn outcome(spec: &JobSpec, summary: String, detail: impl Serialize) -> Result<JobOutcome> {
    Ok(JobOutcome {
        kind: spec.kind_name(),
        table: spec.table.clone(),
        summary,
        detail: serde_json::to_value(detail)
            .map_err(|e| Error::Backend(format!("serialize outcome: {e}")))?,
    })
}

/// Run one job spec to completion. `CdcStream` runs until the context shuts down or the
/// stream is stopped. `Dq` and `Purge` are not pipeline jobs and are refused.
pub async fn run_job(ctx: &PipelineContext, spec: &JobSpec, job_id: u64) -> Result<JobOutcome> {
    spec.validate()?;
    let t = spec.table.as_str();
    match &spec.action {
        JobAction::CdcStream(p) => {
            let s = run_cdc_stream(ctx, t, p.clone(), job_id).await?;
            outcome(
                spec,
                format!(
                    "{} rows logged in {} batches",
                    s.rows_logged, s.batches_written
                ),
                s,
            )
        }
        JobAction::BatchIncr(p) => {
            let o = run_batch_incr(ctx, t, p, job_id).await?;
            outcome(spec, format!("{} rows written", o.rows_written), o)
        }
        JobAction::Full(p) => {
            let o = run_full(ctx, t, p, job_id).await?;
            outcome(spec, format!("{} rows swapped in", o.rows_written), o)
        }
        JobAction::DataInit(p) => {
            let o = match run_data_init(ctx, t, p, job_id).await {
                Ok(o) => o,
                Err(e) => {
                    alert_data_init_failed(ctx, t, job_id, &e).await;
                    return Err(e);
                }
            };
            outcome(spec, format!("swapped, {} live rows", o.live_rows), o)
        }
        JobAction::SwitchSource(p) => {
            let o = run_switch_source(ctx, t, p, job_id).await?;
            alert_switch_done(ctx, t, job_id, &o).await;
            outcome(
                spec,
                format!("now on {} epoch {}", o.new_source, o.new_epoch),
                o,
            )
        }
        JobAction::Replay(p) => {
            let o = run_replay(ctx, t, p, job_id).await?;
            outcome(spec, o.summary.clone(), o)
        }
        JobAction::Reconcile(p) => {
            if ctx.refresh_table(t).await?.schema().is_time_mode() {
                let o = crate::time_reconcile::run_reconcile_time(ctx, t, p).await?;
                outcome(spec, o.summary.clone(), o)
            } else {
                let o = run_reconcile(ctx, t, p, job_id).await?;
                outcome(spec, o.summary.clone(), o)
            }
        }
        JobAction::RenameMetaColumns(p) => {
            let o = run_rename_meta_columns(ctx, t, p, job_id).await?;
            outcome(spec, o.summary.clone(), o)
        }
        JobAction::RestoreBackup(_) => {
            let o = crate::restore::run_restore_backup(ctx, t, job_id).await?;
            let summary = match (o.replay_from, o.replay_to) {
                (Some(a), Some(b)) => format!(
                    "backup of {} ms restored, log batches {a}..={b} replayed ({} rows)",
                    o.of_swapped_at_ms, o.rows_replayed
                ),
                _ => format!("backup of {} ms restored", o.of_swapped_at_ms),
            };
            outcome(spec, summary, o)
        }
        JobAction::AdjustCheckpoint(p) => {
            let o = run_adjust_checkpoint(ctx, t, p, job_id).await?;
            outcome(spec, o.summary.clone(), o)
        }
        JobAction::Dq(_) | JobAction::Purge(_) | JobAction::KeyReconcile(_) => {
            Err(Error::InvalidInput(format!(
                "{} jobs are not run by dse-pipeline",
                spec.kind_name()
            )))
        }
    }
}

// ---------------------------------------------------------------------------------------------
// Helpers
// ---------------------------------------------------------------------------------------------

/// Outcome of [`run_adjust_checkpoint`].
#[derive(Debug, Clone, Serialize)]
pub struct AdjustCheckpointOutcome {
    pub table: String,
    pub epoch: u32,
    pub high_watermark: u64,
    pub coverage_ms: Option<i64>,
    pub incr_watermark_ms: Option<i64>,
    pub clear_paused: bool,
    pub before: Value,
    pub after: Value,
    pub summary: String,
}

/// Apply an approved manual checkpoint adjustment under the table's enumerator lease.
pub async fn run_adjust_checkpoint(
    ctx: &PipelineContext,
    table: &str,
    params: &AdjustCheckpointParams,
    job_id: u64,
) -> Result<AdjustCheckpointOutcome> {
    params.validate()?;
    let high_watermark = params
        .high_watermark
        .map(|hw| {
            u64::try_from(hw)
                .map_err(|_| Error::InvalidInput(format!("high_watermark must be >= 0 (got {hw})")))
        })
        .transpose()?;
    let incr_watermark_ms = params
        .incr_watermark
        .as_deref()
        .map(dse_jobs::parse_incr_watermark)
        .transpose()?;
    let req = OpRequest::AdjustCheckpoint {
        high_watermark,
        time_coverage_ms: params.time_coverage_ms,
        incr_watermark_ms,
        clear_paused: params.clear_paused,
    };
    let val = run_job_op(ctx, table, job_id, req).await?;
    let epoch = val.get("epoch").and_then(Value::as_u64).unwrap_or(0) as u32;
    let hw = val.get("hw").and_then(Value::as_u64).unwrap_or(0);
    let coverage_ms = val.get("coverage_ms").and_then(Value::as_i64);
    let incr_wm = val.get("incr_watermark_ms").and_then(Value::as_i64);
    let before = val.get("before").cloned().unwrap_or(Value::Null);
    let after = val.get("after").cloned().unwrap_or(Value::Null);
    let mut parts = Vec::new();
    if let Some(h) = high_watermark {
        parts.push(format!("hw={h}"));
    }
    if let Some(t) = params.time_coverage_ms {
        parts.push(format!("time_coverage_ms={t}"));
    }
    if let Some(w) = incr_watermark_ms {
        parts.push(format!("incr_watermark_ms={w}"));
    }
    if params.clear_paused {
        parts.push("clear_paused=true".into());
    }
    let summary = format!(
        "checkpoint adjusted on {table} (epoch={epoch}, {})",
        parts.join(", ")
    );
    Ok(AdjustCheckpointOutcome {
        table: table.to_string(),
        epoch,
        high_watermark: hw,
        coverage_ms,
        incr_watermark_ms: incr_wm,
        clear_paused: params.clear_paused,
        before,
        after,
        summary,
    })
}

/// DSE-007 when a DataInit job fails. `Busy` (another operation holds the table) is not a
/// failure: the work item is retried. The subject names the job, so retries of one job
/// deduplicate while a newly submitted job alerts again.
async fn alert_data_init_failed(ctx: &PipelineContext, table: &str, job_id: u64, e: &Error) {
    if matches!(e, Error::Busy) {
        return;
    }
    let _ = ctx
        .notifier
        .alert(
            dse_core::alert::EngineAlert::DataInitFailure,
            table,
            &format!("DataInit failed: {table} (job {job_id})"),
            &format!(
                "DataInit job {job_id} of '{table}' failed: {e}. The live raw table is \
                 swapped only at the end, so it is unaffected unless the swap itself failed; \
                 check the job log and dse_audit, clean up any leftover __shadow table, then \
                 resubmit."
            ),
        )
        .await;
}

/// DSE-008 when a SwitchSource job returns. A retried job of the same switch reports the same
/// epoch; receivers deduplicate on the subject.
async fn alert_switch_done(
    ctx: &PipelineContext,
    table: &str,
    job_id: u64,
    o: &SwitchSourceOutcome,
) {
    let _ = ctx
        .notifier
        .alert(
            dse_core::alert::EngineAlert::SwitchSourceDone,
            table,
            &format!(
                "SwitchSource done: {table} now on {} epoch {}",
                o.new_source, o.new_epoch
            ),
            &format!(
                "SwitchSource job {job_id} of '{table}' switched from {} (epoch {}) to {} \
                 (epoch {}); the new source is re-read from serial {} (rewind start {} ms). \
                 Check that its HW advances and run a DQ check.",
                o.old_source,
                o.old_epoch,
                o.new_source,
                o.new_epoch,
                o.start_serial_hw,
                o.rewind_start_ms
            ),
        )
        .await;
}

/// A shared write slot, waiting with backoff (at most `drain_timeout`) while the gate is full
/// or closing: a running stream holds a slot during each apply, so a single non-waiting
/// attempt races it.
pub(crate) async fn shared_permit(ctx: &PipelineContext, table: &str) -> Result<SharedWritePermit> {
    let deadline = tokio::time::Instant::now() + ctx.settings.drain_timeout;
    let mut wait = crate::stream::spin_backoff(&format!("{}:{table}", ctx.worker_id));
    loop {
        if let Some(p) = ctx
            .write_gate
            .try_acquire_shared(table, &ctx.worker_id)
            .await?
        {
            return Ok(p);
        }
        let now = tokio::time::Instant::now();
        if now >= deadline {
            return Err(Error::Busy);
        }
        let delay = wait.next().min(deadline.saturating_duration_since(now));
        tokio::time::sleep(delay).await;
    }
}

/// Current epoch, high watermark and open holes of a table (saved checkpoint).
async fn cdc_position(
    ctx: &PipelineContext,
    entry: &TableEntry,
) -> Result<(u32, u64, Vec<(u64, u64)>)> {
    let table = &entry.ddl.binding.schema.table;
    let cp = load_checkpoint(ctx, table, &entry.source).await?;
    Ok((
        cp.epoch,
        cp.hw,
        cp.holes.iter().map(|h| (h.start, h.end)).collect(),
    ))
}

/// Read `split` from `source` and write it to `target` at sequence `seq` (snapshot rows lose to
/// any CDC row of the same epoch). `gate`: hold a shared write permit while writing.
#[allow(clippy::too_many_arguments)]
pub(crate) async fn write_source_split(
    ctx: &PipelineContext,
    schema: &Arc<TableSchema>,
    source: &dyn EngineSource,
    split: &Split,
    target: RawTarget,
    mode: &str,
    epoch: u32,
    seq: i128,
    job_id: u64,
    gate: bool,
) -> Result<u64> {
    let table = schema.table.as_str();
    let batches = source.read_split_all(split).await?;
    let now_ms = ctx.now_ms();
    let ids = dse_core::snowflake::shared(worker_no(&ctx.worker_id))?;
    let mut parts = Vec::new();
    for b in batches.iter().filter(|b| b.num_rows() > 0) {
        let n = b.num_rows();
        let write_ids: Vec<u64> = (0..n).map(|_| ids.next(now_ms)).collect::<Result<_>>()?;
        parts.push(
            schema.build_raw_batch(
                b,
                &RawMeta {
                    seqs: &vec![seq; n],
                    write_ids: &write_ids,
                    src: source.source_name(),
                    epoch,
                    mode,
                    job_id,
                    split_id: Some(split.id),
                    worker: &ctx.worker_id,
                    extracted_at_us: i64::try_from(now_ms)
                        .unwrap_or(i64::MAX / 1000)
                        .saturating_mul(1000),
                },
            )?,
        );
    }
    if parts.is_empty() {
        return Ok(0);
    }
    let data = arrow::compute::concat_batches(&schema.raw_arrow_schema(), &parts)
        .map_err(|e| Error::Backend(format!("arrow concat: {e}")))?;
    let batch = RawWriteBatch {
        table: table.to_string(),
        schema: Arc::clone(schema),
        target,
        label: format!("{table}_{mode}_{job_id}_{}", split.id),
        data,
    };
    let permit = if gate {
        Some(shared_permit(ctx, table).await?)
    } else {
        None
    };
    let res = ctx.sinks.writer.write_raw(&batch).await;
    if let Some(p) = permit {
        let _ = p.release().await;
    }
    res
}

fn ms_of(v: &Value) -> Result<i64> {
    match v {
        Value::Number(n) => n
            .as_i64()
            .ok_or_else(|| Error::InvalidInput(format!("bad bound {n}"))),
        Value::String(s) => DateTime::parse_from_rfc3339(s)
            .map(|t| t.timestamp_millis())
            .map_err(|e| Error::InvalidInput(format!("bad bound {s}: {e}"))),
        other => Err(Error::InvalidInput(format!("bad bound {other}"))),
    }
}

/// A bound of a numeric watermark: a JSON integer in watermark positions (value times
/// `10^scale`). Strings (timestamps) and fractions are refused instead of converted.
fn numeric_bound(v: &Value) -> Result<i64> {
    v.as_i64().ok_or_else(|| {
        Error::InvalidInput(format!(
            "bad bound {v}: a numeric watermark takes an integer (value times 10^scale)"
        ))
    })
}

/// Add single-serial holes to a checkpoint, merging with the open holes.
pub fn add_holes(state: &mut TableCheckpointState, serials: &BTreeSet<u64>, now_ms: u64) {
    let mut spans: Vec<SavedHole> = state.holes.clone();
    spans.extend(
        serials
            .iter()
            .filter(|s| **s > 0 && **s <= state.hw)
            .map(|s| SavedHole {
                start: *s,
                end: *s,
                first_seen_ms: now_ms,
            }),
    );
    spans.sort_by_key(|h| h.start);
    let mut out: Vec<SavedHole> = Vec::with_capacity(spans.len());
    for h in spans {
        match out.last_mut() {
            Some(last) if h.start <= last.end.saturating_add(1) => {
                last.end = last.end.max(h.end);
                last.first_seen_ms = last.first_seen_ms.min(h.first_seen_ms);
            }
            _ => out.push(h),
        }
    }
    state.holes = out;
}

// ---------------------------------------------------------------------------------------------
// CdcStream
// ---------------------------------------------------------------------------------------------

/// Start the table's CDC stream and run it until stopped or the context shuts down; the
/// checkpoint is saved and the lease released on the way out.
pub async fn run_cdc_stream(
    ctx: &PipelineContext,
    table: &str,
    params: CdcStreamParams,
    job_id: u64,
) -> Result<StreamStats> {
    let entry = ctx.refresh_table(table).await?;
    if entry.mode != SyncMode::Cdc {
        return Err(Error::InvalidInput(format!("{table} is not a CDC table")));
    }
    // Stand by while another worker owns the stream (it takes over when that lease expires).
    let handle = loop {
        match CdcHandle::start(ctx, table, params.clone(), job_id).await {
            Ok(h) => break h,
            Err(Error::Busy) if !ctx.shutdown.is_shutdown() => {
                tokio::time::sleep(ctx.settings.poll_interval.max(ctx.settings.lease_ttl / 10))
                    .await;
            }
            Err(e) => return Err(e),
        }
    };
    let res = handle.run(ctx).await;
    let shut = handle.shutdown(ctx).await;
    let stats = res?;
    shut?;
    Ok(stats)
}

// ---------------------------------------------------------------------------------------------
// BatchIncr and Full
// ---------------------------------------------------------------------------------------------

#[derive(Debug, Clone, Serialize)]
pub struct BatchIncrOutcome {
    pub from_ms: Option<i64>,
    pub to_ms: i64,
    pub splits: usize,
    pub rows_written: u64,
}

/// Smallest BatchIncr overlap for a TZ-naive time watermark in a DST time zone
/// (docs/design.md section 1.3; open-questions 2026-12-17 fourth discussion 32).
pub const MIN_INCR_OVERLAP_DST_SECS: u64 = 3600;

/// Refuse a BatchIncr round whose overlap cannot cover the repeated autumn fall-back hour.
///
/// A TZ-naive `DATE` / `TIMESTAMP` watermark in a DST zone maps a wall-clock value of the
/// repeated hour to its earlier instant, up to one hour before the instant the row was written,
/// so a row updated then can fall below `W - overlap` and be missed until the next Full. The
/// overlap must therefore be at least [`MIN_INCR_OVERLAP_DST_SECS`]. A lower overlap is allowed
/// only with `accept_dst_fallback_risk` (identity-level, approval-gated), with a warning.
/// Explicit-TZ and numeric watermarks and non-DST zones are not affected.
pub fn check_incr_dst_overlap(
    schema: &TableSchema,
    overlap: Duration,
    accept_dst_fallback_risk: bool,
    reference_year: i32,
) -> Result<()> {
    let Some(tz) = schema.watermark_tz else {
        return Ok(());
    };
    if schema.watermark_kind()?.is_number()
        || overlap.as_secs() >= MIN_INCR_OVERLAP_DST_SECS
        || !dse_source_oracle::timezone_observes_dst(tz, reference_year)
    {
        return Ok(());
    }
    let col = schema.watermark_column.as_deref().unwrap_or_default();
    if accept_dst_fallback_risk {
        tracing::warn!(
            table = %schema.table,
            timezone = %tz,
            overlap_secs = overlap.as_secs(),
            "BatchIncr on a TZ-naive watermark {col} in a DST time zone with an overlap below \
             one hour: rows updated in the autumn fall-back hour may be missed until the next \
             Full (risk accepted via accept_dst_fallback_risk)"
        );
        return Ok(());
    }
    Err(Error::InvalidInput(format!(
        "table {}: BatchIncr on TZ-naive watermark {col} in DST time zone '{tz}' needs an \
         overlap of at least {MIN_INCR_OVERLAP_DST_SECS} s (got {} s) to cover the repeated \
         autumn fall-back hour; raise overlap_seconds (or the worker's incr_overlap), use a \
         TIMESTAMP WITH TIME ZONE column, or set accept_dst_fallback_risk=true (needs approval)",
        schema.table,
        overlap.as_secs()
    )))
}

/// The re-read overlap of a BatchIncr round on an exact-NUMBER watermark, in units of its
/// last digit (design 6, review of GC-04).
///
/// A numeric watermark has no clock, so no safety buffer: a row whose value is below the saved
/// `MAX` but whose transaction commits after the read (two sessions take 100 and 101, 101
/// commits first) is only caught if the next round re-reads down to it. The table must
/// therefore set `tuning.incr_overlap_units` (validated `>= 1`) larger than the largest value
/// gap that can commit late (the next round reads `(W - overlap, ..]`) (for sequence-fed IDs about concurrent sessions x sequence cache
/// size); a job's `overlap_units` overrides it. Without either the job is refused, unless the
/// table carries `accept_late_commit_risk` (identity-level, approval-gated), which runs with
/// overlap 0 and warns.
pub fn numeric_incr_overlap(
    table: &str,
    tuning_units: Option<u64>,
    job_units: Option<u64>,
    accept_late_commit_risk: bool,
) -> Result<u64> {
    match job_units.or(tuning_units) {
        Some(0) => Err(Error::InvalidInput(format!(
            "table {table}: overlap_units must be at least 1 for a NUMBER watermark"
        ))),
        Some(u) => Ok(u),
        None if accept_late_commit_risk => {
            tracing::warn!(
                table,
                "BatchIncr on a NUMBER watermark without incr_overlap_units: rows whose value \
                 is below the saved MAX but commit after a round are missed until the next \
                 Full (risk accepted via accept_late_commit_risk)"
            );
            Ok(0)
        }
        None => Err(Error::InvalidInput(format!(
            "table {table}: BatchIncr on a NUMBER watermark needs tuning.incr_overlap_units \
             (>= 1, in units of the last digit) covering the largest value gap that can commit \
             late, e.g. concurrent sessions x sequence cache size for sequence-fed IDs; or set \
             accept_late_commit_risk=true (needs approval)"
        ))),
    }
}

/// Default bytes of source data per BatchIncr raw write (the CDC flush default).
const BATCH_INCR_FLUSH_BYTES: usize = 64 * 1024 * 1024;

fn incr_config(
    ctx: &PipelineContext,
    entry: &TableEntry,
    params: &BatchIncrParams,
    job_id: u64,
    epoch: u32,
) -> Result<BatchIncrConfig> {
    let SyncMode::Incremental { .. } = &entry.mode else {
        return Err(Error::InvalidInput(format!(
            "{} is not an incremental table",
            entry.ddl.binding.raw_table
        )));
    };
    let schema = entry.schema();
    let overlap = params
        .overlap_seconds
        .map_or_else(|| entry.incr_overlap(&ctx.settings), Duration::from_secs);
    check_incr_dst_overlap(
        &schema,
        overlap,
        entry.accept_dst_fallback_risk,
        chrono::Datelike::year(&Utc::now()),
    )?;
    let numeric_overlap = if schema.watermark_kind()?.is_number() {
        numeric_incr_overlap(
            &schema.table,
            entry.tuning.incr_overlap_units,
            params.overlap_units,
            entry.accept_late_commit_risk,
        )?
    } else {
        0
    };
    Ok(BatchIncrConfig {
        table: schema.table.clone(),
        schema,
        worker_id: ctx.worker_id.clone(),
        job_id,
        epoch,
        lease_ttl: ctx.settings.lease_ttl,
        overlap,
        numeric_overlap,
        safety_buffer: entry.incr_safety_buffer(&ctx.settings),
        max_split_window: Duration::from_secs(3600),
        max_splits: ctx.settings.target_splits.max(1),
        watermark_indexed: entry.watermark_indexed.unwrap_or(true),
        flush_rows: usize::try_from(entry.tuning.max_rows.unwrap_or(ctx.settings.batch_rows))
            .unwrap_or(usize::MAX)
            .max(1),
        flush_bytes: entry
            .tuning
            .max_bytes
            .map_or(BATCH_INCR_FLUSH_BYTES, |b| b as usize)
            .max(1),
    })
}

pub async fn run_batch_incr(
    ctx: &PipelineContext,
    table: &str,
    params: &BatchIncrParams,
    job_id: u64,
) -> Result<BatchIncrOutcome> {
    refuse_while_reinit_required(ctx, table, "BatchIncr").await?;
    let entry = ctx.refresh_table(table).await?;
    let epoch = load_checkpoint(ctx, table, &entry.source).await?.epoch;
    let cfg = incr_config(ctx, &entry, params, job_id, epoch)?;
    // Bounds are watermark positions: epoch ms (RFC 3339 or integer) for a time watermark, the
    // integer value times `10^scale` for a number. A missing upper bound is resolved by the
    // round like a scheduled one (`MAX(wm)` / open read, or `now - safety`).
    let numeric = cfg.kind()?.is_number();
    let bound = |v: &Value| {
        if numeric { numeric_bound(v) } else { ms_of(v) }
    };
    let window = match (&params.lower_bound, &params.upper_bound) {
        (Some(lo), hi) => Some((bound(lo)?, hi.as_ref().map(bound).transpose()?)),
        (None, Some(_)) => {
            return Err(Error::InvalidInput(
                "upper_bound needs a lower_bound".into(),
            ));
        }
        (None, None) => None,
    };
    let source = ctx.source(&entry.source)?;
    let (queue, reader) = ctx.private_reader(&entry.source);
    let r = BatchIncrJob::run_round(
        &cfg,
        Arc::clone(&ctx.leases),
        source,
        Arc::clone(&ctx.sinks.writer),
        Arc::clone(&ctx.state),
        queue,
        &reader,
        &ctx.write_gate,
        RawTarget::Live,
        window,
    )
    .await?;
    // Incremental tables have no stream owner: their rounds run the automatic expiry.
    if ctx.backup_expiry_due(table)
        && let Err(e) = crate::restore::expire_backups_now(ctx, table).await
    {
        tracing::warn!(table, error = %e, "automatic backup expiry failed; retrying next interval");
    }
    Ok(BatchIncrOutcome {
        from_ms: r.from_ms,
        to_ms: r.to_ms,
        splits: r.splits_executed,
        rows_written: r.rows_written,
    })
}

#[derive(Debug, Clone, Serialize)]
pub struct FullOutcome {
    pub splits: usize,
    pub rows_written: u64,
    /// Rows written beyond what the shadow held at the pre-swap count check (0: none; see
    /// `dse_engine::ShadowCheck`). Non-zero must be confirmed by a Reconcile or DQ run.
    pub shadow_shortfall_rows: u64,
    pub live_rows: u64,
    pub backup_retain_until_ms: u64,
}

fn full_config(
    ctx: &PipelineContext,
    entry: &TableEntry,
    parallelism: Option<u32>,
    keep_old_hours: Option<u32>,
    job_id: u64,
    epoch: u32,
) -> FullJobConfig {
    let schema = entry.schema();
    let parallelism = parallelism.map_or(ctx.settings.target_splits, |p| p as usize);
    FullJobConfig {
        table: schema.table.clone(),
        schema,
        worker_id: ctx.worker_id.clone(),
        job_id,
        epoch,
        target_splits: parallelism,
        drain_timeout: ctx.settings.drain_timeout,
        backup_retention: keep_old_hours.map_or(ctx.settings.backup_retention, |h| {
            Duration::from_secs(u64::from(h) * 3600)
        }),
        // As the DataInit snapshot: one reader per requested split (the planner oversplits),
        // capped by the source's Oracle reader slots in `ReaderRuntime::drain_pieces`.
        readers: parallelism,
        snapshot_gss: ctx.settings.snapshot_gss,
        fetch_rows: ctx.settings.batch_rows,
        load_rows: crate::datainit::load_rows(ctx),
        resume: None,
    }
}

/// Durable snapshot progress of a Full or BatchIncr DataInit job, written with the table
/// maintenance lease's token (a retry of the job resumes from the ranges it finished).
fn snapshot_resume(
    ctx: &PipelineContext,
    token: u64,
) -> dse_engine::snapshot_resume::SnapshotResume {
    dse_engine::snapshot_resume::SnapshotResume {
        store: Arc::clone(&ctx.state),
        token,
    }
}

/// Snapshot the source into the shadow table and swap it in.
pub async fn run_full(
    ctx: &PipelineContext,
    table: &str,
    params: &FullParams,
    job_id: u64,
) -> Result<FullOutcome> {
    stop_if_cancelled_at_start(ctx, table, job_id, "Full").await?;
    refuse_while_reinit_required(ctx, table, "Full").await?;
    let lease = acquire_table_maintenance(
        ctx.leases.clone(),
        table,
        &ctx.worker_id,
        ctx.settings.lease_ttl,
    )
    .await?;
    let result = run_full_with_lease(ctx, table, params, job_id, lease.fencing_token()).await;
    let _ = lease.release().await;
    result
}

async fn run_full_with_lease(
    ctx: &PipelineContext,
    table: &str,
    params: &FullParams,
    job_id: u64,
    token: u64,
) -> Result<FullOutcome> {
    if let Some(done) = recover_swap(ctx, table, job_id).await? {
        return Ok(FullOutcome {
            splits: 0,
            rows_written: 0,
            shadow_shortfall_rows: 0,
            live_rows: done.receipt().live_rows_after_swap,
            backup_retain_until_ms: done.retain_until_ms,
        });
    }
    dse_core::check_cancelled(&format!("Full of {table} before the rebuild"))?;
    let entry = ctx.refresh_table(table).await?;
    let epoch = load_checkpoint(ctx, table, &entry.source).await?.epoch;
    let mut cfg = full_config(
        ctx,
        &entry,
        params.parallelism,
        params.keep_old_hours,
        job_id,
        epoch,
    );
    cfg.resume = Some(snapshot_resume(ctx, token));
    let source = ctx.source(&entry.source)?;
    let (queue, reader) = ctx.private_reader(&entry.source);
    let point = crate::restore::point_before_rebuild(ctx, &entry).await;
    let swap = receipt_swap(
        ctx,
        job_id,
        cfg.backup_retention,
        crate::restore::with_point(Value::Null, point.as_ref()),
    );
    let r = FullJob::run_to_completion(
        &cfg,
        source,
        Arc::clone(&ctx.sinks.writer),
        swap,
        queue,
        &reader,
        &ctx.write_gate,
        ctx.clock.as_ref(),
    )
    .await?;
    let retention_deadline =
        crate::swap_receipt::recorded_retention(ctx.control.config().as_ref(), table, job_id)
            .await
            .unwrap_or(r.retention.retain_until_ms);
    Ok(FullOutcome {
        splits: r.splits_completed,
        rows_written: r.rows_written_to_shadow,
        shadow_shortfall_rows: r.shadow_shortfall_rows,
        live_rows: r.swap_receipt.live_rows_after_swap,
        backup_retain_until_ms: retention_deadline,
    })
}

/// Entry safe point of DataInit and Full (the worker leaves these two to it,
/// `dse_jobs::cancel::cancel_stops_before_start`): a cancelled job stops before any lease,
/// re-initialization, DDL or read. Not when a swap of this job may already have committed: its
/// retry runs swap recovery first and checks again once recovery finds no swap.
async fn stop_if_cancelled_at_start(
    ctx: &PipelineContext,
    table: &str,
    job_id: u64,
    what: &str,
) -> Result<()> {
    let cancel = dse_core::CancelToken::current();
    if !cancel.stops_job() {
        return Ok(());
    }
    if crate::swap_receipt::load(ctx.control.config().as_ref(), table, job_id)
        .await?
        .is_some()
    {
        return Ok(());
    }
    cancel.check(&format!("{what} of {table} before it started"))
}

/// The swap this job already made, if its receipt was lost (see [`crate::swap_receipt`]).
async fn recover_swap(
    ctx: &PipelineContext,
    table: &str,
    job_id: u64,
) -> Result<Option<crate::swap_receipt::SwapRecord>> {
    crate::swap_receipt::recover(
        ctx.control.config().as_ref(),
        ctx.sinks.swap.as_ref(),
        table,
        job_id,
    )
    .await
}

/// The table's swap target, recording this job's swap intent and receipt.
fn receipt_swap(
    ctx: &PipelineContext,
    job_id: u64,
    retention: Duration,
    resume: Value,
) -> Arc<dyn dse_engine::SwapTarget> {
    Arc::new(
        crate::swap_receipt::ReceiptSwap::new(
            Arc::clone(&ctx.sinks.swap),
            Arc::clone(ctx.control.config()),
            Arc::clone(&ctx.clock),
            job_id,
            retention,
        )
        .with_resume(resume),
    )
}

/// Finish an incremental DataInit whose swap already committed: point the checkpoint
/// watermark at the recorded `W - overlap`, as the job does after its swap.
async fn finish_swapped_incr(
    ctx: &PipelineContext,
    table: &str,
    source_name: &str,
    done: &crate::swap_receipt::SwapRecord,
) -> Result<DataInitOutcome> {
    let watermark = done.resume["watermark_ms"].as_i64().ok_or_else(|| {
        Error::Backend(format!("swap receipt of {table} has no resume watermark"))
    })?;
    let Some(lease) = dse_engine::EnumeratorLease::acquire(
        Arc::clone(&ctx.leases),
        table,
        &ctx.worker_id,
        ctx.settings.lease_ttl,
    )
    .await?
    else {
        // The receipt stays; the next attempt recovers again.
        return Err(Error::Busy);
    };
    let res = async {
        let mut saved = load_checkpoint(ctx, table, source_name).await?;
        saved.incr_watermark_ms = Some(watermark);
        saved.source_name = source_name.to_string();
        ctx.state
            .save_batch(&[dse_core::traits::Checkpoint {
                table: table.to_string(),
                token: lease.fencing_token(),
                state: saved.to_json()?,
            }])
            .await
    }
    .await;
    let _ = lease.release().await;
    res?;
    let receipt = done.receipt();
    Ok(DataInitOutcome {
        target: "incremental",
        captured_serial: None,
        shadow_shortfall_rows: 0,
        live_rows: receipt.live_rows_after_swap,
        backup_rows: receipt.backup_rows_in_shadow,
        rewind_batches: 0,
        backup_retain_until_ms: done.retain_until_ms,
    })
}

// ---------------------------------------------------------------------------------------------
// DataInit
// ---------------------------------------------------------------------------------------------

#[derive(Debug, Clone, Serialize)]
pub struct DataInitOutcome {
    /// `cdc` or `incremental`.
    pub target: &'static str,
    pub captured_serial: Option<u64>,
    /// Rows the snapshot wrote beyond what the shadow held at the pre-swap count check (0: none;
    /// 0 also when the swap was recovered from a receipt). Non-zero must be confirmed by a
    /// Reconcile or DQ run.
    pub shadow_shortfall_rows: u64,
    pub live_rows: u64,
    pub backup_rows: u64,
    pub rewind_batches: usize,
    pub backup_retain_until_ms: u64,
}

/// Rebuild the table from a snapshot while it keeps syncing, then swap.
///
/// CDC tables: [`crate::datainit`] (any worker; the stream runs wherever its owner is).
/// Incremental tables: `DataInitIncrJob` (snapshot, catch-up window, swap).
pub async fn run_data_init(
    ctx: &PipelineContext,
    table: &str,
    params: &DataInitParams,
    job_id: u64,
) -> Result<DataInitOutcome> {
    // Re-initialization after an identity change (GC-02): reset the position to a new epoch
    // before the rebuild, so the snapshot and the catch-up belong to the new epoch. The reset
    // runs as a control operation (the stream owner executes it and takes the table
    // maintenance lease itself), so it comes before this job takes that lease.
    stop_if_cancelled_at_start(ctx, table, job_id, "DataInit").await?;
    let reinit = ctx.control.load_reinit(table).await?;
    if let Some(m) = reinit.as_ref().filter(|m| m.blocks_stream()) {
        let res = run_job_op(
            ctx,
            table,
            job_id,
            OpRequest::Reinit {
                source: m.source.clone(),
            },
        )
        .await?;
        let epoch = res
            .get("epoch")
            .and_then(Value::as_u64)
            .and_then(|e| u32::try_from(e).ok());
        let reset_for = m.clone();
        ctx.control
            .update_reinit(table, |cur| {
                Ok(ReinitRequired::after_reset(cur, &reset_for, job_id, epoch))
            })
            .await?;
        tracing::info!(
            table,
            job_id,
            ?epoch,
            "re-initialization: position reset, rebuilding raw"
        );
    }
    // The marker this rebuild resolves: this job's reset, or the reset of a failed earlier
    // DataInit that this resubmission completes (review rv-main #5).
    let observed = ctx.control.load_reinit(table).await?;
    let lease = acquire_table_maintenance(
        ctx.leases.clone(),
        table,
        &ctx.worker_id,
        ctx.settings.lease_ttl,
    )
    .await?;
    let result = run_data_init_with_lease(ctx, table, params, job_id, &lease).await;
    let _ = lease.release().await;
    if result.is_ok() {
        // A newer approval (Required again) or a newer reset by another job stays.
        ctx.control
            .update_reinit(table, |cur| {
                Ok(ReinitRequired::after_data_init(cur, observed.as_ref()))
            })
            .await?;
    }
    result
}

/// Refuse `what` while an approved identity change waits for re-initialization: it would run
/// from the void position of the old configuration.
pub(crate) async fn refuse_while_reinit_required(
    ctx: &PipelineContext,
    table: &str,
    what: &str,
) -> Result<()> {
    match ctx.control.load_reinit(table).await? {
        Some(m) if m.blocks_stream() => Err(Error::InvalidInput(format!(
            "{what} refused: {}",
            m.describe(table)
        ))),
        _ => Ok(()),
    }
}

async fn run_data_init_with_lease(
    ctx: &PipelineContext,
    table: &str,
    params: &DataInitParams,
    job_id: u64,
    lease: &dse_engine::EnumeratorLease,
) -> Result<DataInitOutcome> {
    let entry = ctx.refresh_table(table).await?;
    let source = ctx.source(&entry.source)?;
    let retention = params
        .keep_old_hours
        .map_or(ctx.settings.backup_retention, |h| {
            Duration::from_secs(u64::from(h) * 3600)
        });
    match &entry.mode {
        SyncMode::Incremental { .. } => {
            if let Some(done) = recover_swap(ctx, table, job_id).await? {
                return finish_swapped_incr(ctx, table, &entry.source, &done).await;
            }
            dse_core::check_cancelled(&format!("DataInit of {table} before the rebuild"))?;
            let epoch = load_checkpoint(ctx, table, &entry.source).await?.epoch;
            let point = crate::restore::point_before_rebuild(ctx, &entry).await;
            let incr = incr_config(ctx, &entry, &BatchIncrParams::default(), job_id, epoch)?;
            let mut full = full_config(
                ctx,
                &entry,
                params.parallelism,
                params.keep_old_hours,
                job_id,
                epoch,
            );
            full.resume = Some(snapshot_resume(ctx, lease.fencing_token()));
            crate::datainit::rotate_backups(
                ctx.sinks.admin.as_ref(),
                ctx.control.config().as_ref(),
                table,
                job_id,
            )
            .await?;
            // The job reads W itself a moment later, so this one is never larger: resuming
            // from it re-reads at least the job's catch-up window.
            let mut w = match source.max_watermark(table).await? {
                Some(w) => w,
                None if incr.kind()?.is_number() => incr.kind()?.floor(),
                None => 0,
            };
            // A resumed snapshot catches up from its first attempt's (older) W.
            if let Some(r) = &full.resume
                && let Some(st) = dse_engine::snapshot_resume::load(r, table, job_id).await
                && st.resumable(job_id)
                && let Some(first) = st.progress.captured_watermark_ms
            {
                w = w.min(first);
            }
            let overlap = incr.overlap_pos()?;
            let swap = receipt_swap(
                ctx,
                job_id,
                full.backup_retention,
                crate::restore::with_point(
                    serde_json::json!({ "watermark_ms": w.saturating_sub(overlap) }),
                    point.as_ref(),
                ),
            );
            let (queue, reader) = ctx.private_reader(&entry.source);
            let (receipt, ret, shortfall) = DataInitIncrJob::run_reporting(
                &incr,
                &full,
                Arc::clone(&ctx.leases),
                source,
                Arc::clone(&ctx.sinks.writer),
                swap,
                Arc::clone(&ctx.state),
                queue,
                &reader,
                &ctx.write_gate,
                ctx.clock.as_ref(),
            )
            .await?;
            Ok(DataInitOutcome {
                target: "incremental",
                captured_serial: None,
                shadow_shortfall_rows: shortfall,
                live_rows: receipt.live_rows_after_swap,
                backup_rows: receipt.backup_rows_in_shadow,
                rewind_batches: 0,
                backup_retain_until_ms: ret.retain_until_ms,
            })
        }
        SyncMode::Cdc => {
            let splits = params
                .parallelism
                .map_or(ctx.settings.target_splits, |p| p as usize);
            crate::datainit::run_cdc(ctx, &entry, source, splits, retention, job_id, lease).await
        }
    }
}

// ---------------------------------------------------------------------------------------------
// SwitchSource
// ---------------------------------------------------------------------------------------------

#[derive(Debug, Clone, Serialize)]
pub struct SwitchSourceOutcome {
    pub old_source: String,
    pub new_source: String,
    pub old_epoch: u32,
    pub new_epoch: u32,
    /// The new source is read from `start_serial_hw + 1` (the rewind point).
    pub start_serial_hw: u64,
    /// Rewind start (epoch ms) and the old stream's coverage point it was anchored on.
    pub rewind_start_ms: i64,
    pub coverage_ms: Option<i64>,
    /// Applies waited until the new source was re-read up to here.
    pub switch_max_serial: u64,
}

/// Light SwitchSource (see [`crate::switch`]): the new source is re-read from the rewind
/// start before the old stream's coverage point, the epoch is bumped and applies wait until
/// the re-read reaches the new source's `MAX(SERIAL_ID)` at the switch.
///
/// The rewind is the target's source-group rewind (default 90 minutes), overridden by
/// `rewind_minutes` or `extra.rewind_seconds`, never shorter than the group's
/// `max_transaction_duration`. `extra.start_time_ms` sets the rewind start explicitly (for a
/// table whose stream never recorded a coverage point).
pub async fn run_switch_source(
    ctx: &PipelineContext,
    table: &str,
    params: &SwitchSourceParams,
    job_id: u64,
) -> Result<SwitchSourceOutcome> {
    if let Some(mode) = &params.mode
        && mode != "light"
    {
        return Err(Error::InvalidInput(format!(
            "SwitchSource mode {mode} is not supported (light only; use DataInit for a full rebuild)"
        )));
    }
    let target = params
        .target_source
        .clone()
        .ok_or_else(|| Error::InvalidInput("SwitchSource needs target_source".into()))?;
    let reinit = ctx.control.load_reinit(table).await?;
    if let Some(m) = reinit.as_ref().filter(|m| m.blocks_stream())
        && !m.switch_source_resolves(&target)
    {
        return Err(Error::InvalidInput(format!(
            "SwitchSource to {target} refused: {}",
            m.describe(table)
        )));
    }
    let entry = ctx.refresh_table(table).await?;
    if entry.source == target {
        let id = job_op_id("switch", job_id);
        let control = ctx.control.load(table).await?;
        let current_epoch = ctx.checkpoint(table).await?.epoch;
        if control.op(&id).is_none()
            && control
                .epochs
                .get(&current_epoch)
                .and_then(|e| e.op.as_deref())
                != Some(id.as_str())
        {
            return Err(Error::InvalidInput(format!(
                "{table} already reads {target}"
            )));
        }
    }
    ctx.source(&target)?;
    // `extra.rewind_seconds` (finer than minutes) wins over `rewind_minutes`.
    let rewind = match params.extra.get("rewind_seconds").and_then(Value::as_u64) {
        Some(s) => Some(Duration::from_secs(s)),
        None => params.rewind_minutes.map(|m| Duration::from_secs(m * 60)),
    };
    let group = ctx.settings.switch.for_source(&target).with_rewind(rewind);
    group.validate()?;
    let start_time_ms = params.extra.get("start_time_ms").map(ms_of).transpose()?;
    let v = run_job_op(
        ctx,
        table,
        job_id,
        OpRequest::Switch {
            target,
            rewind_ms: rewind.map(|r| u64::try_from(r.as_millis()).unwrap_or(u64::MAX)),
            start_time_ms,
        },
    )
    .await?;
    let SwitchRecord { plan, .. } =
        serde_json::from_value(v).map_err(|e| Error::Backend(format!("bad switch result: {e}")))?;
    ctx.refresh_table(table).await?;
    if reinit.is_some() {
        // A source-only identity change is resolved by this switch (new epoch on the new
        // source): clear the marker unless a newer change needs more.
        let new_source = plan.new_source.clone();
        ctx.control
            .update_reinit(table, |cur| {
                Ok(cur.filter(|c| !c.switch_source_resolves(&new_source)))
            })
            .await?;
    }
    Ok(SwitchSourceOutcome {
        old_source: plan.old_source,
        new_source: plan.new_source,
        old_epoch: plan.old_epoch,
        new_epoch: plan.new_epoch,
        start_serial_hw: plan.start_serial_hw,
        rewind_start_ms: plan.rewind_start_ms,
        coverage_ms: plan.coverage_ms,
        switch_max_serial: plan.switch_max_serial,
    })
}

// ---------------------------------------------------------------------------------------------
// Replay
// ---------------------------------------------------------------------------------------------

/// Where a Replay reads from.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum ReplayMode {
    /// Re-apply a batch range of the Doris log to raw.
    DorisLog,
    /// Re-read the Oracle CDC table from a serial (or time) through the stream.
    OracleCdc,
    /// Re-read a range of the Oracle source table and merge it into raw at snapshot sequence.
    OracleSource,
}

impl ReplayMode {
    fn of(p: &ReplayParams) -> Result<Self> {
        match p.extra.get("mode").and_then(Value::as_str) {
            Some("doris_log" | "log") => Ok(Self::DorisLog),
            Some("oracle_cdc" | "cdc") => Ok(Self::OracleCdc),
            Some("oracle_source" | "source") => Ok(Self::OracleSource),
            Some(other) => Err(Error::InvalidInput(format!("unknown replay mode {other}"))),
            None if p.from_batch.is_some() || p.to_batch.is_some() => Ok(Self::DorisLog),
            None if p.from_serial.is_some() || p.from_time.is_some() => Ok(Self::OracleCdc),
            None if p.extra.get("split").is_some() => Ok(Self::OracleSource),
            None => Err(Error::InvalidInput(
                "replay needs from_batch, from_serial, from_time or extra.split".into(),
            )),
        }
    }
}

#[derive(Debug, Clone, Serialize)]
pub struct ReplayOutcome {
    pub mode: ReplayMode,
    pub summary: String,
    pub from: Option<u64>,
    pub to: Option<u64>,
    pub rows: u64,
}

fn refuse(what: &str, from: impl std::fmt::Display, bound: impl std::fmt::Display) -> Error {
    Error::InvalidInput(format!(
        "{what} starts at {from}, before the purged bound {bound}"
    ))
}

/// Oracle CDC Replay rewinds the serial stream (`SERIAL_ID` search, `MAX(SERIAL_ID)`, hw):
/// a time-capture table has no serials, so it is refused up front with `InvalidInput`. Use a
/// time-mode Reconcile repair, DataInit, or a Doris-log Replay for such a table.
pub fn refuse_oracle_cdc_on_time_table(entry: &TableEntry) -> Result<()> {
    if entry.schema().is_time_mode() || entry.cdc_capture.mode == dse_core::CdcCaptureMode::Time {
        return Err(Error::InvalidInput(format!(
            "oracle_cdc replay works on serial-capture tables only (SERIAL_ID); {} is a \
             time-capture table. Use from_batch / from_time Doris-log replay, a time Reconcile \
             repair, or DataInit",
            entry.ddl.binding.raw_table
        )));
    }
    Ok(())
}

/// An `oracle_cdc` Replay with an end (`to_serial`) or a log-only target re-reads only that
/// serial range into new log batches ([`replay_cdc_bounded`]); without either it rewinds the
/// stream (which then re-reads up to the newest row and applies).
fn is_bounded_cdc_replay(p: &ReplayParams) -> bool {
    p.to_serial.is_some() || p.log_only
}

/// Bounded `oracle_cdc` Replay of `start..=to_serial` (default: the stream's applied high
/// watermark). The range may not pass that watermark: rows above it are still ahead of the
/// stream, which reads them itself. The stream's checkpoint is not touched. Unless the target
/// is `log_only`, the written batches (and only those, with the current epoch) are then
/// applied to raw, where the stream's own `seq` keeps a newer raw version.
async fn replay_cdc_bounded(
    ctx: &PipelineContext,
    table: &str,
    entry: &TableEntry,
    params: &ReplayParams,
    job_id: u64,
    start: u64,
) -> Result<ReplayOutcome> {
    use dse_engine::cdc_replay::{
        CdcRangeReplay, DEFAULT_REPLAY_CHUNK_SERIALS, check_replay_range, replay_cdc_range,
    };
    // The running stream applies every logged batch above its applied batch id, so a log-only
    // Replay into a running stream would be applied at its next step (review rv-main #2).
    // Require the table to be paused; resuming applies the batches.
    if params.log_only && ctx.control.load_paused(table).await? != Some(true) {
        return Err(Error::InvalidInput(format!(
            "a log_only Replay of {table} needs the table paused first: the running stream \
             would apply the replayed batches at its next step (resuming it applies them)"
        )));
    }
    let cp = load_checkpoint(ctx, table, &entry.source).await?;
    let (epoch, hw) = (cp.epoch, cp.hw);
    let to = params.to_serial.unwrap_or(hw);
    if to > hw {
        return Err(Error::InvalidInput(format!(
            "to_serial {to} is beyond the stream's applied high watermark {hw} for {table}; \
             rows above it are still ahead of the stream"
        )));
    }
    let chunk = params
        .extra
        .get("chunk_serials")
        .and_then(Value::as_u64)
        .unwrap_or(DEFAULT_REPLAY_CHUNK_SERIALS);
    check_replay_range(start, to, chunk)?;
    let source = ctx.source(&entry.source)?;
    let now_ms = ctx.now_ms();
    let report = replay_cdc_range(&CdcRangeReplay {
        schema: entry.schema(),
        source: source.as_ref(),
        log_sink: ctx.sinks.log.as_ref(),
        epoch,
        from: start,
        to,
        chunk_serials: chunk,
        job_id,
        worker_id: &ctx.worker_id,
        worker_no: worker_no(&ctx.worker_id),
        batch_floor: cp.last_batch_id,
        now_ms,
        extracted_at_us: i64::try_from(now_ms)
            .unwrap_or(i64::MAX / 1000)
            .saturating_mul(1000),
    })
    .await?;
    let target = if params.log_only {
        "log only"
    } else {
        "log, then applied"
    };
    let Some((first, last)) = report.batch_range() else {
        return Ok(ReplayOutcome {
            mode: ReplayMode::OracleCdc,
            summary: format!(
                "no CDC rows in serials {start}..={to} ({} reads)",
                report.reads
            ),
            from: Some(start),
            to: Some(to),
            rows: 0,
        });
    };
    let mut applied = None;
    if !params.log_only {
        let permit = shared_permit(ctx, table).await?;
        // Capped like the doris_log Replay: key buckets of at most DEFAULT_APPLY_MAX_ROWS rows.
        let res = dse_engine::apply_range_capped(
            ctx.sinks.applier.as_ref(),
            &ApplyRequest {
                table: table.to_string(),
                target: RawTarget::Live,
                batch_id_from: first,
                batch_id_to: last,
                epoch_filter: Some(epoch),
                min_serial_exclusive: None,
                job_id,
                key_bucket: None,
            },
            dse_engine::DEFAULT_APPLY_MAX_ROWS,
            || async { permit.guard().check() },
        )
        .await;
        let _ = permit.release().await;
        applied = Some(res?.rows_applied);
    }
    Ok(ReplayOutcome {
        mode: ReplayMode::OracleCdc,
        summary: format!(
            "re-read CDC serials {start}..={to} (epoch {epoch}) in {} reads into log batches \
             {first}..={last}: {} rows, {target}{}",
            report.reads,
            report.rows,
            applied.map_or(String::new(), |n| format!(" ({n} rows applied)"))
        ),
        from: Some(start),
        to: Some(to),
        rows: report.rows,
    })
}

pub async fn run_replay(
    ctx: &PipelineContext,
    table: &str,
    params: &ReplayParams,
    job_id: u64,
) -> Result<ReplayOutcome> {
    // A Replay re-reads or re-applies in the current epoch, whose position an approved
    // identity change voided (review rv-main #7).
    refuse_while_reinit_required(ctx, table, "Replay").await?;
    let mode = ReplayMode::of(params)?;
    if mode == ReplayMode::OracleCdc {
        // Before any lease, checkpoint write or Oracle query (review GC-05); bounded
        // replays read SERIAL_ID ranges too.
        refuse_oracle_cdc_on_time_table(&ctx.table(table)?)?;
    }
    // Oracle CDC Replay (unbounded) queues a control operation whose executor takes this same
    // lease; the bounded one (`to_serial` / `log_only`) writes log batches itself.
    if mode == ReplayMode::OracleCdc && !is_bounded_cdc_replay(params) {
        return run_replay_inner(ctx, table, params, job_id, mode).await;
    }
    let lease = acquire_table_maintenance(
        ctx.leases.clone(),
        table,
        &ctx.worker_id,
        ctx.settings.lease_ttl,
    )
    .await?;
    let result = run_replay_inner(ctx, table, params, job_id, mode).await;
    let _ = lease.release().await;
    result
}

async fn run_replay_inner(
    ctx: &PipelineContext,
    table: &str,
    params: &ReplayParams,
    job_id: u64,
    mode: ReplayMode,
) -> Result<ReplayOutcome> {
    let entry = ctx.refresh_table(table).await?;
    let serial_epoch = cdc_position(ctx, &entry).await?.0;
    let bounds = ctx
        .hooks
        .purge
        .bounds_for_epoch(table, serial_epoch)
        .await?;
    let source = ctx.source(&entry.source)?;
    match mode {
        ReplayMode::DorisLog => {
            if let (Some(t), Some(b)) = (params.from_time, bounds.log_time_ms)
                && t.timestamp_millis() < b
            {
                return Err(refuse("replay", t, b));
            }
            let from = match (params.from_batch, params.from_time) {
                (Some(b), _) => b,
                (None, Some(t)) => ctx
                    .sinks
                    .log
                    .batch_ids_since(table, t.timestamp_millis())
                    .await?
                    .first()
                    .copied()
                    .unwrap_or(u64::MAX),
                (None, None) => 1,
            };
            if let Some(b) = bounds.log_batch_id
                && from < b
            {
                return Err(refuse("replay", from, b));
            }
            let to = match params.to_batch {
                Some(t) => t,
                None => ctx.sinks.log.max_batch_id(table).await?,
            };
            if from > to {
                return Ok(ReplayOutcome {
                    mode,
                    summary: "nothing to replay".into(),
                    from: Some(from),
                    to: Some(to),
                    rows: 0,
                });
            }
            let epoch = match params.extra.get("epoch").and_then(Value::as_u64) {
                Some(e) => u32::try_from(e).map_err(|_| Error::Overflow)?,
                None => cdc_position(ctx, &entry).await?.0,
            };
            let permit = shared_permit(ctx, table).await?;
            // Key buckets of at most DEFAULT_APPLY_MAX_ROWS log rows each, so an operator
            // replay of a long range cannot exceed the apply cap (docs/load-safety.md).
            let res = dse_engine::apply_range_capped(
                ctx.sinks.applier.as_ref(),
                &ApplyRequest {
                    table: table.to_string(),
                    target: RawTarget::Live,
                    batch_id_from: from,
                    batch_id_to: to,
                    epoch_filter: Some(epoch),
                    min_serial_exclusive: None,
                    job_id,
                    key_bucket: None,
                },
                dse_engine::DEFAULT_APPLY_MAX_ROWS,
                || async { permit.guard().check() },
            )
            .await;
            let _ = permit.release().await;
            let r = res?;
            Ok(ReplayOutcome {
                mode,
                summary: format!(
                    "re-applied log batches {from}..={to} (epoch {epoch}): {} rows",
                    r.rows_applied
                ),
                from: Some(from),
                to: Some(to),
                rows: r.rows_applied,
            })
        }
        ReplayMode::OracleCdc => {
            // Checked before anything reads the queue table: time capture has no SERIAL_ID.
            if entry.schema().is_time_mode() {
                return Err(Error::InvalidInput(format!(
                    "oracle_cdc replay works on serial-capture tables only; {table} uses time \
                     capture (repair it with Reconcile, or re-read it with DataInit)"
                )));
            }
            let start = match (params.from_serial, params.from_time) {
                (Some(s), _) => s,
                (None, Some(t)) => source
                    .binary_search_serial_by_time(table, t.timestamp_millis())
                    .await?
                    .ok_or_else(|| Error::InvalidInput(format!("no CDC rows after {t}")))?,
                (None, None) => {
                    return Err(Error::InvalidInput(
                        "oracle_cdc replay needs from_serial or from_time".into(),
                    ));
                }
            }
            .max(1);
            dse_purge_doris::ensure_replay_or_reconcile_allowed(
                &**ctx.control.config(),
                table,
                &dse_purge_doris::GuardCheckRequest::replay(params.from_time, Some(start))
                    .with_serial_epoch(serial_epoch),
            )
            .await?;
            if let Some(b) = bounds.cdc_serial
                && start < b
            {
                return Err(refuse("replay", start, b));
            }
            if is_bounded_cdc_replay(params) {
                return replay_cdc_bounded(ctx, table, &entry, params, job_id, start).await;
            }
            let v = run_op(
                ctx,
                table,
                OpRequest::Rewind {
                    start,
                    epoch: Some(serial_epoch),
                    from_time: params.from_time,
                },
            )
            .await?;
            let max = v.get("max").and_then(Value::as_u64).unwrap_or(0);
            Ok(ReplayOutcome {
                mode,
                summary: format!(
                    "stream rewound to serial {start}; re-reads up to {max} before applying"
                ),
                from: Some(start),
                to: Some(max),
                rows: 0,
            })
        }
        ReplayMode::OracleSource => {
            let splits: Vec<Split> = match params.extra.get("split") {
                Some(v) => {
                    let payload: SplitPayload = serde_json::from_value(v.clone())
                        .map_err(|e| Error::InvalidInput(format!("bad extra.split: {e}")))?;
                    vec![Split {
                        id: job_id,
                        job_id,
                        table: table.to_string(),
                        partition: None,
                        payload,
                        estimated_rows: None,
                    }]
                }
                None => {
                    source
                        .plan_snapshot_splits(job_id, table, ctx.settings.target_splits)
                        .await?
                }
            };
            let (epoch, _, _) = cdc_position(ctx, &entry).await?;
            let schema = entry.schema();
            let snapshot_seq = schema.snapshot_seq(epoch)?;
            let mut rows = 0u64;
            for split in &splits {
                rows += write_source_split(
                    ctx,
                    &schema,
                    source.as_ref(),
                    split,
                    RawTarget::Live,
                    "replay",
                    epoch,
                    snapshot_seq,
                    job_id,
                    true,
                )
                .await?;
            }
            Ok(ReplayOutcome {
                mode,
                summary: format!(
                    "merged {rows} source rows from {} splits at snapshot sequence (newer CDC rows win)",
                    splits.len()
                ),
                from: None,
                to: None,
                rows,
            })
        }
    }
}

// ---------------------------------------------------------------------------------------------
// Reconcile
// ---------------------------------------------------------------------------------------------

const RECONCILE_WATERMARK_PREFIX: &str = "dse-pipeline:reconcile:";

#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
struct ReconcileWatermark {
    epoch: u32,
    /// Exclusive: every serial `< reconciled_through` in `epoch` has been reconciled.
    reconciled_through: u64,
}

/// Days of slack below the known start time of a reconcile range when it is turned into a
/// `__cdc_date` lower bound (late commits and clock skew); a row older than this is only
/// reported as missing and re-read, never lost.
const LOG_DATE_SLACK_DAYS: i64 = 2;

/// The `__cdc_date` lower bound for log rows created at or after `start_ms`.
fn log_date_lower_bound(start_ms: i64) -> Option<chrono::NaiveDate> {
    DateTime::<Utc>::from_timestamp_millis(start_ms)
        .map(|t| t.date_naive() - chrono::Days::new(LOG_DATE_SLACK_DAYS as u64))
}

/// Statements of the unpruned re-check of keys a date-pruned run reported missing (each at
/// most `DORIS_KEY_RANGES_PER_QUERY` serial ranges); keys beyond it are not queued.
const MAX_RECHECK_QUERIES: usize = 4;

/// Keys a date-pruned run materializes when the schedule sets no `max_keys`.
const DEFAULT_PRUNED_MAX_KEYS: u64 = 10_000;

/// How many of the sorted candidate keys fit into `MAX_RECHECK_QUERIES` statements: the
/// longest prefix whose merged consecutive-serial ranges stay within the cap.
fn recheck_prefix(keys: &[dse_reconcile::Key]) -> usize {
    let cap = MAX_RECHECK_QUERIES * dse_reconcile::sql::DORIS_KEY_RANGES_PER_QUERY;
    let (mut ranges, mut last) = (0usize, None::<u64>);
    for (i, k) in keys.iter().enumerate() {
        if last != Some(k.serial) {
            if last.is_none_or(|l| k.serial != l + 1) {
                ranges += 1;
                if ranges > cap {
                    return i;
                }
            }
            last = Some(k.serial);
        }
    }
    keys.len()
}

/// Longest stretch of log history (by `CREATED_AT`) one scheduled reconcile run reads, so a
/// table whose range start is stuck far behind cannot open months of partitions every run.
const MAX_RECONCILE_LOG_SPAN_MS: i64 = 7 * 24 * 3_600_000;

/// The log date window of a scheduled run over serials created between `from_ms` and `to_ms`,
/// and, when that span is longer than [`MAX_RECONCILE_LOG_SPAN_MS`], the time at which the
/// run's serial range must stop. Derived only from the data (`CREATED_AT` of the range ends),
/// never from the worker clock: the log partition of a row is the date of its `CREATED_AT`,
/// so a stream days behind Oracle still gets the dates of the rows it is ingesting.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct LogWindow {
    dates: LogDates,
    cap_at_ms: Option<i64>,
}

fn plan_log_window(from_ms: i64, to_ms: i64) -> LogWindow {
    let upper = |ms: i64| {
        DateTime::<Utc>::from_timestamp_millis(ms)
            .map(|t| t.date_naive() + chrono::Days::new(LOG_DATE_SLACK_DAYS as u64))
    };
    let capped = to_ms.saturating_sub(from_ms) > MAX_RECONCILE_LOG_SPAN_MS;
    let end = if capped {
        from_ms.saturating_add(MAX_RECONCILE_LOG_SPAN_MS)
    } else {
        to_ms
    };
    // An upper date bound only where the run stops below the high watermark: at the stream
    // tip the log has no newer partitions to prune, and a timestamp spike inside the range
    // (a serial whose CREATED_AT is far newer than its neighbours) would be hidden by it.
    LogWindow {
        dates: LogDates {
            from: log_date_lower_bound(from_ms),
            to: if capped { upper(end) } else { None },
        },
        cap_at_ms: capped.then_some(end),
    }
}

fn reconcile_watermark_key(table: &str) -> String {
    format!("{RECONCILE_WATERMARK_PREFIX}{table}")
}

async fn load_reconcile_watermark(
    ctx: &PipelineContext,
    table: &str,
) -> Result<(Option<u64>, Option<ReconcileWatermark>)> {
    let Some(entry) = ctx
        .control
        .config()
        .get(&reconcile_watermark_key(table))
        .await?
    else {
        return Ok((None, None));
    };
    let wm: ReconcileWatermark = serde_json::from_value(entry.value)
        .map_err(|e| Error::Backend(format!("decode reconcile watermark for {table}: {e}")))?;
    Ok((Some(entry.version), Some(wm)))
}

/// Hard invariant of the saved watermark, independent of how the report was built: it may
/// never pass the lowest serial that is still missing, unresolved, pending, in an open hole
/// of the compared range, or queued/unchecked (`unverified_floor`).
fn watermark_floor(
    rep: &ReconcileReport,
    open_holes: &[(u64, u64)],
    unverified_floor: Option<u64>,
) -> Option<u64> {
    rep.missing_keys
        .first()
        .map(|k| k.serial)
        .into_iter()
        .chain(rep.pending_keys.first().map(|k| k.serial))
        .chain(rep.missing_ranges.iter().map(|r| r.range.start))
        .chain(rep.pending_ranges.iter().map(|r| r.range.start))
        .chain(rep.unresolved.iter().map(|r| r.range.start))
        // A hole below the compared range (an explicit window starting later) is no blocker.
        .chain(
            open_holes
                .iter()
                .filter(|h| h.1 >= rep.compared.start)
                .map(|h| h.0.max(rep.compared.start)),
        )
        .chain(unverified_floor)
        .min()
}

async fn save_reconcile_watermark(
    ctx: &PipelineContext,
    table: &str,
    epoch: u32,
    rep: &ReconcileReport,
    explicit_window: bool,
    open_holes: &[(u64, u64)],
    unverified_floor: Option<u64>,
) -> Result<()> {
    if let Some(floor) = watermark_floor(rep, open_holes, unverified_floor)
        && rep.reconciled_through > floor
    {
        tracing::warn!(
            table,
            reconciled_through = rep.reconciled_through,
            floor,
            "reconcile watermark would pass an unverified serial; not saved"
        );
        dse_engine::ops_metrics::record_reconcile_watermark_guard_trip(table);
        return Ok(());
    }
    let key = reconcile_watermark_key(table);
    for attempt in 0..2 {
        let (version, existing) = load_reconcile_watermark(ctx, table).await?;
        let next = match existing.filter(|wm| wm.epoch == epoch) {
            None => {
                if explicit_window || rep.compared.is_empty() {
                    return Ok(());
                }
                ReconcileWatermark {
                    epoch,
                    reconciled_through: rep.reconciled_through,
                }
            }
            Some(prev) => {
                let contiguous_advance = rep.requested.start <= prev.reconciled_through
                    && rep.reconciled_through > prev.reconciled_through;
                let regression_found =
                    !rep.is_clean() && rep.reconciled_through < prev.reconciled_through;
                if contiguous_advance || regression_found {
                    ReconcileWatermark {
                        epoch,
                        reconciled_through: rep.reconciled_through,
                    }
                } else {
                    return Ok(());
                }
            }
        };
        let value = serde_json::to_value(next)
            .map_err(|e| Error::Backend(format!("encode reconcile watermark for {table}: {e}")))?;
        match ctx.control.config().put(&key, version, value).await {
            Ok(_) => return Ok(()),
            Err(Error::Conflict) if attempt == 0 => continue,
            Err(Error::Conflict) => return Ok(()),
            Err(e) => return Err(e),
        }
    }
    Ok(())
}

#[derive(Debug, Clone, Serialize)]
pub struct ReconcileOutcome {
    pub summary: String,
    pub compared: (u64, u64),
    pub missing_keys: usize,
    pub pending_keys: usize,
    pub extra_keys: usize,
    /// Serials handed to the stream's hole re-read.
    pub reread_serials: Vec<u64>,
    pub clean: bool,
    /// True when `max_keys` capped key materialization (result is truncated/inconclusive).
    pub truncated: bool,
    #[serde(skip)]
    pub report: Option<ReconcileReport>,
}

/// Compare the Oracle CDC table with the Doris log over the current epoch and feed the
/// serials missing from the log to the stream's hole re-read (as open holes in its
/// checkpoint). Refuses a window that starts before the purged CDC bound.
///
/// Scheduled runs (`window_minutes == None`) resume from the persisted `last_reconciled_serial`
/// for the current epoch so unpurged history is not re-scanned on every run while never hiding
/// unreconciled ranges.
pub async fn run_reconcile(
    ctx: &PipelineContext,
    table: &str,
    params: &ReconcileParams,
    _job_id: u64,
) -> Result<ReconcileOutcome> {
    // The configured queue table may already be the new one while the checkpoint still
    // describes the old epoch (review rv-main #7).
    refuse_while_reinit_required(ctx, table, "Reconcile").await?;
    let sides = ctx
        .reconcile
        .clone()
        .ok_or_else(|| Error::InvalidInput("no reconcile sides configured".into()))?;
    let entry = ctx.refresh_table(table).await?;
    let source = ctx.source(&entry.source)?;
    let (epoch, hw, holes) = cdc_position(ctx, &entry).await?;
    let bounds = ctx.hooks.purge.bounds_for_epoch(table, epoch).await?;
    let floor = entry.epoch_start_serial.unwrap_or(1).max(1);
    let mut requested_time = params.window_minutes.map(|m| {
        source
            .current_time_ms()
            .saturating_sub(i64::try_from(m.saturating_mul(60_000)).unwrap_or(i64::MAX))
    });
    if let (Some(start), Some(bound)) = (requested_time, bounds.log_time_ms)
        && start < bound
    {
        if !params.clamp_to_retention {
            return Err(refuse("reconcile window", start, bound));
        }
        requested_time = Some(bound);
    }
    let from_time_ms = requested_time.or(bounds.log_time_ms);
    let base_from = match from_time_ms {
        Some(at) => {
            let s = source
                .binary_search_serial_by_time(table, at)
                .await?
                .unwrap_or(hw + 1);
            if requested_time.is_some()
                && !params.clamp_to_retention
                && let Some(b) = bounds.cdc_serial
                && s < b
            {
                return Err(refuse("reconcile window", s, b));
            }
            s.max(floor).max(bounds.cdc_serial.unwrap_or(1))
        }
        None => bounds.cdc_serial.unwrap_or(1).max(floor),
    };
    let from = if requested_time.is_none() {
        let (_, wm) = load_reconcile_watermark(ctx, table).await?;
        let wm = wm.filter(|w| w.epoch == epoch);
        wm.map_or(base_from, |w| base_from.max(w.reconciled_through))
    } else {
        base_from
    };
    // Doris prunes the log's daily partitions only with `cdc_date` bounds, and the date of a
    // row is its `CREATED_AT`, so the bounds come from the data position and never from the
    // clock: the window start, else the `CREATED_AT` of the first serial to compare (one index
    // probe of Oracle), else the purged bound. A scheduled run also stops where the log span
    // exceeds `MAX_RECONCILE_LOG_SPAN_MS`, so one stuck table reads a bounded set of partitions.
    let mut to_excl = hw + 1;
    let mut dates = LogDates {
        from: requested_time
            .or(from_time_ms)
            .and_then(log_date_lower_bound),
        to: None,
    };
    if requested_time.is_none() && from <= hw {
        let from_at = source.created_at_ms_at_or_after_serial(table, from).await?;
        let hw_at = source.created_at_ms_at_or_after_serial(table, hw).await?;
        match (from_at, hw_at) {
            (Some(a), Some(b)) => {
                // The two probes need not be in time order (RAC caches, backfills): use both.
                let plan = plan_log_window(a.min(b), a.max(b));
                dates = plan.dates;
                if let Some(cap) = plan.cap_at_ms {
                    match source.binary_search_serial_by_time(table, cap).await? {
                        Some(s) => to_excl = to_excl.min(s.max(from + 1)),
                        None => dates.to = None,
                    }
                }
            }
            (Some(a), None) => dates.from = log_date_lower_bound(a),
            _ => {}
        }
    }
    let mut req = ReconcileRequest::new(
        SerialRange::new(from.min(to_excl), to_excl),
        ctx.settings.reconcile_bucket_size,
        hw,
    );
    req.open_holes = holes;
    req.purge_bound = bounds.cdc_serial;
    let (oracle, log) = sides.sides_from(&entry, epoch, dates).await?;
    let mut rep = reconcile(oracle.as_ref(), log.as_ref(), &req).await?;

    let mut keys: BTreeSet<dse_reconcile::Key> = rep.missing_keys.iter().copied().collect();
    let whole: Vec<SerialRange> = merge_ranges(
        rep.missing_ranges
            .iter()
            .chain(&rep.unresolved)
            .map(|r| r.range)
            .collect(),
    );
    let mut truncated = false;
    let pruned = dates.from.is_some() || dates.to.is_some();
    // A date-pruned run that may have to re-check missing keys never materializes an
    // unbounded key set, whatever the schedule's `max_keys`.
    let max_keys = params
        .max_keys
        .or(pruned.then_some(DEFAULT_PRUNED_MAX_KEYS));
    // What was materialized from the missing/unresolved ranges (`whole`), and whether all of
    // it: only that decides how much of the ranges a second read can verify.
    let mut fetched_from_whole: Vec<dse_reconcile::Key> = Vec::new();
    let mut whole_complete = true;
    match max_keys {
        Some(max) => {
            let keep = usize::try_from(max).unwrap_or(usize::MAX);
            if keys.len() > keep {
                truncated = true;
                whole_complete = whole.is_empty();
                keys = keys.into_iter().take(keep).collect();
            } else if !whole.is_empty() {
                let remaining = keep - keys.len();
                let (fetched, hit_limit) = oracle.keys_limited(&whole, Some(remaining)).await?;
                if hit_limit {
                    truncated = true;
                    whole_complete = false;
                }
                fetched_from_whole = fetched.clone();
                keys.extend(fetched);
                if keys.len() > keep {
                    truncated = true;
                    whole_complete = false;
                    keys = keys.into_iter().take(keep).collect();
                }
            }
        }
        None => {
            if !whole.is_empty() {
                let (fetched, _) = oracle.keys_limited(&whole, None).await?;
                fetched_from_whole = fetched.clone();
                keys.extend(fetched);
            }
        }
    }
    rep.keys_truncated = truncated;
    // Everything below this serial that is in a missing or unresolved range was fetched from
    // Oracle (and so checked by the second read); `None`: all of `whole` was fetched or there
    // is none. Derived only from the keys fetched from `whole` that survived the truncation,
    // never from `rep.missing_keys`, which may sit at higher serials. With nothing fetched
    // nothing is trimmed.
    let mut verified_below: Option<u64> = None;
    let mut unverified_floor: Option<u64> = None;
    if !whole_complete {
        verified_below = Some(
            fetched_from_whole
                .iter()
                .rev()
                .find(|k| keys.contains(k))
                // A B/U pair shares one serial: after a `B` its `U` may be cut off.
                .map_or(whole[0].start, |k| {
                    if k.op == 'B' { k.serial } else { k.serial + 1 }
                }),
        );
    }
    // Correctness must not depend on CREATED_AT following SERIAL_ID: keys a date-pruned read
    // reported missing are looked up once more in the whole log (only those keys, the
    // registered key statement, at most `MAX_RECHECK_QUERIES` statements). Only keys still
    // missing are queued; keys beyond the cap are not queued, stay in the report and hold the
    // watermark. A clean run costs nothing extra.
    if pruned && !keys.is_empty() {
        // The Oracle side stays alive: in the worker it carries the Doris reconcile slot,
        // which must cover the unpruned re-check too.
        let candidates: Vec<dse_reconcile::Key> = keys.iter().copied().collect();
        let checked_n = recheck_prefix(&candidates);
        let (checked, unchecked) = candidates.split_at(checked_n);
        let ranges = merge_ranges(
            checked
                .iter()
                .map(|k| SerialRange::new(k.serial, k.serial + 1))
                .collect(),
        );
        let log = sides.log_side(&entry, epoch, LogDates::default()).await?;
        let present: BTreeSet<dse_reconcile::Key> = log.keys(&ranges).await?.into_iter().collect();
        let found: BTreeSet<dse_reconcile::Key> = checked
            .iter()
            .filter(|k| present.contains(k))
            .copied()
            .collect();
        if !unchecked.is_empty() {
            truncated = true;
            rep.keys_truncated = true;
            dse_engine::ops_metrics::record_reconcile_recheck_capped(table);
            tracing::warn!(
                table,
                unchecked = unchecked.len(),
                max_statements = MAX_RECHECK_QUERIES,
                "date-pruned reconcile re-check hit its statement cap; the remaining keys are not queued and hold the watermark"
            );
        }
        if !found.is_empty() {
            tracing::warn!(
                table,
                found = found.len(),
                "date-pruned reconcile reported keys missing that the log holds outside the date bounds"
            );
        }
        let still_missing: BTreeSet<dse_reconcile::Key> = checked
            .iter()
            .filter(|k| !found.contains(k))
            .copied()
            .collect();
        // Verified: everything below the first key that is still missing or not checked.
        let first_open = still_missing
            .first()
            .map(|k| k.serial)
            .into_iter()
            .chain(unchecked.first().map(|k| k.serial))
            .chain(verified_below)
            .min();
        unverified_floor = still_missing
            .first()
            .map(|k| k.serial)
            .into_iter()
            .chain(unchecked.first().map(|k| k.serial))
            .min();
        keys = still_missing;
        rep.missing_keys.retain(|k| !found.contains(k));
        match first_open {
            None => {
                rep.missing_ranges.clear();
                rep.unresolved.clear();
                rep.budget_exhausted = false;
            }
            Some(below) => rep.trim_verified_below(below),
        }
        rep.recompute_reconciled_through(&req.open_holes, hw);
    }
    let serials: BTreeSet<u64> = keys.iter().map(|k| k.serial).collect();
    // Last safe point: before holes are queued and the watermark is saved.
    dse_core::check_cancelled(&format!("reconcile of {table} before saving its results"))?;
    if !serials.is_empty() {
        run_op(
            ctx,
            table,
            OpRequest::AddHoles {
                serials: serials.iter().copied().collect(),
                epoch: Some(epoch),
                from_time: from_time_ms.and_then(DateTime::<Utc>::from_timestamp_millis),
            },
        )
        .await?;
    }
    save_reconcile_watermark(
        ctx,
        table,
        epoch,
        &rep,
        requested_time.is_some(),
        &req.open_holes,
        unverified_floor,
    )
    .await?;
    let clean = rep.is_clean() && !truncated;
    Ok(ReconcileOutcome {
        summary: format!(
            "{}; {} serials queued for re-read",
            rep.summary(),
            serials.len()
        ),
        compared: (rep.compared.start, rep.compared.end),
        missing_keys: rep.missing_keys.len(),
        pending_keys: rep.pending_keys.len(),
        extra_keys: rep.extra_keys.len(),
        reread_serials: serials.into_iter().collect(),
        clean,
        truncated,
        report: Some(rep),
    })
}

// ---------------------------------------------------------------------------------------------
// RenameMetaColumns
// ---------------------------------------------------------------------------------------------

#[derive(Debug, Clone, Serialize)]
pub struct RenameOutcome {
    pub summary: String,
    pub renamed: Vec<(String, String, String)>,
    pub version: Option<u64>,
    pub stream_restarted: bool,
}

/// Rename metadata columns: the stream owner (or this runner when no stream runs) stops the
/// stream, takes the exclusive write gate, renames log, raw and shadow, saves the new names
/// revision through the hook and in the control record, releases the gate and restarts the
/// stream with the new names. Other workers pick the names up from the control record.
pub async fn run_rename_meta_columns(
    ctx: &PipelineContext,
    table: &str,
    params: &RenameMetaColumnsParams,
    job_id: u64,
) -> Result<RenameOutcome> {
    let entry = ctx.refresh_table(table).await?;
    // Optimistic concurrency: the request names the version it was made against (a table
    // without a recorded version is at 1). The stream owner checks again under the gate.
    let current_version = entry.meta_version.unwrap_or(1);
    let next = params.next_names(&entry.schema().meta)?;
    let already_applied = current_version == params.to_version() && next == entry.schema().meta;
    if params.expected_version != current_version && !already_applied {
        tracing::warn!(
            table,
            expected_version = params.expected_version,
            current_version,
            "rename refused: the table is at another metadata names version"
        );
        return Err(Error::Conflict);
    }
    let stream_running = crate::ops::owner_exists(ctx, table).await?;
    let v = run_job_op(
        ctx,
        table,
        job_id,
        OpRequest::Rename {
            next,
            from_version: Some(params.expected_version),
            to_version: Some(params.to_version()),
        },
    )
    .await?;
    ctx.refresh_table(table).await?;
    if already_applied {
        return Ok(RenameOutcome {
            summary: format!("already applied (version {current_version})"),
            renamed: Vec::new(),
            version: Some(current_version),
            stream_restarted: false,
        });
    }
    let renamed = v
        .get("renamed")
        .cloned()
        .map(serde_json::from_value)
        .transpose()
        .map_err(|e| Error::Backend(format!("bad rename result: {e}")))?
        .unwrap_or_default();
    Ok(RenameOutcome {
        summary: v
            .get("summary")
            .and_then(Value::as_str)
            .unwrap_or_default()
            .to_string(),
        renamed,
        version: Some(params.to_version()),
        stream_restarted: stream_running,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn incr_schema(dt: arrow::datatypes::DataType, tz: Option<chrono_tz::Tz>) -> TableSchema {
        TableSchema::new(
            "t",
            [
                dse_engine::ColumnDef::new("ID", arrow::datatypes::DataType::Int64, false),
                dse_engine::ColumnDef::new("WM", dt, false),
            ],
            ["ID"],
            dse_engine::CdcColumns::default(),
            dse_core::meta_columns::MetaColumnNames::defaults(),
        )
        .unwrap()
        .with_watermark("WM")
        .unwrap()
        .with_watermark_tz(tz)
    }

    #[test]
    fn numeric_watermark_needs_an_explicit_overlap_or_the_approval() {
        // No overlap anywhere: refused with the rule in the message.
        let err = numeric_incr_overlap("t", None, None, false)
            .unwrap_err()
            .to_string();
        assert!(
            err.contains("incr_overlap_units")
                && err.contains("sequence cache")
                && err.contains("accept_late_commit_risk"),
            "{err}"
        );
        // Zero is refused even with the approval (an explicit 0 is a mistake, not consent).
        assert!(numeric_incr_overlap("t", Some(0), None, true).is_err());
        assert!(numeric_incr_overlap("t", Some(5), Some(0), false).is_err());
        // The table's tuning, overridden by the job's value.
        assert_eq!(
            numeric_incr_overlap("t", Some(40), None, false).unwrap(),
            40
        );
        assert_eq!(
            numeric_incr_overlap("t", Some(40), Some(7), false).unwrap(),
            7
        );
        assert_eq!(numeric_incr_overlap("t", None, Some(7), false).unwrap(), 7);
        // The approval-gated acknowledgement runs with overlap 0.
        assert_eq!(numeric_incr_overlap("t", None, None, true).unwrap(), 0);
    }

    #[test]
    fn dst_zone_naive_time_watermark_needs_one_hour_overlap() {
        use arrow::datatypes::{DataType, TimeUnit};
        let la = chrono_tz::America::Los_Angeles;
        let ts = DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into()));
        let naive = incr_schema(ts.clone(), Some(la));
        let short = Duration::from_secs(300);
        let err = check_incr_dst_overlap(&naive, short, false, 2026)
            .unwrap_err()
            .to_string();
        assert!(
            err.contains("at least 3600 s")
                && err.contains("America/Los_Angeles")
                && err.contains("accept_dst_fallback_risk"),
            "{err}"
        );
        // 3600 s and more pass; so does 3,700 s from the audit's example.
        check_incr_dst_overlap(&naive, Duration::from_secs(3600), false, 2026).unwrap();
        check_incr_dst_overlap(&naive, Duration::from_secs(3700), false, 2026).unwrap();
        // The approval-gated acknowledgement allows a shorter overlap.
        check_incr_dst_overlap(&naive, short, true, 2026).unwrap();
        // Not affected: an explicit-TZ column, a zone without DST, a numeric watermark.
        check_incr_dst_overlap(&incr_schema(ts.clone(), None), short, false, 2026).unwrap();
        check_incr_dst_overlap(
            &incr_schema(ts, Some(chrono_tz::Asia::Taipei)),
            short,
            false,
            2026,
        )
        .unwrap();
        check_incr_dst_overlap(&incr_schema(DataType::Int64, Some(la)), short, false, 2026)
            .unwrap();
    }

    #[test]
    fn log_date_bound_leaves_slack_and_watermarks_stay_compatible() {
        // 2026-12-25T10:00:00Z minus two days.
        let ms = 1_798_192_800_000;
        assert_eq!(log_date_lower_bound(ms).unwrap().to_string(), "2026-12-23");
        // A watermark written by the build that stored `at_ms` still decodes.
        let old: ReconcileWatermark =
            serde_json::from_str(r#"{"epoch":1,"reconciled_through":9,"at_ms":5}"#).unwrap();
        assert_eq!(old.reconciled_through, 9);
    }

    #[test]
    fn log_window_comes_from_the_data_and_caps_the_span() {
        let day = 86_400_000;
        let dec20 = 1_797_768_000_000; // 2026-12-20T12:00Z
        // A stream days behind: the bounds follow the rows' CREATED_AT, not today.
        let w = plan_log_window(dec20, dec20 + day);
        assert_eq!(w.dates.from.unwrap().to_string(), "2026-12-18");
        // No upper bound unless the run is capped below the high watermark.
        assert_eq!(w.dates.to, None);
        assert_eq!(w.cap_at_ms, None);
        // Stuck months behind: the run stops a span after its start.
        let w = plan_log_window(dec20, dec20 + 90 * day);
        assert_eq!(w.cap_at_ms, Some(dec20 + MAX_RECONCILE_LOG_SPAN_MS));
        assert_eq!(w.dates.to.unwrap().to_string(), "2026-12-29");
    }

    #[test]
    fn the_watermark_floor_covers_open_holes_pending_and_missing() {
        let rep = ReconcileReport {
            compared: SerialRange::new(100, 200),
            reconciled_through: 200,
            ..Default::default()
        };
        // Nothing open: no floor, any watermark may be saved.
        assert_eq!(watermark_floor(&rep, &[], None), None);
        // Only an open hole inside the compared range is below the new watermark.
        assert_eq!(watermark_floor(&rep, &[(150, 160)], None), Some(150));
        assert!(rep.reconciled_through > watermark_floor(&rep, &[(150, 160)], None).unwrap());
        // A hole that starts below the range counts from the range start; one that ended
        // before it (an explicit window starting later) does not count.
        assert_eq!(watermark_floor(&rep, &[(90, 120)], None), Some(100));
        assert_eq!(watermark_floor(&rep, &[(10, 20)], None), None);
        // Pending keys and ranges.
        let pk = ReconcileReport {
            pending_keys: vec![dse_reconcile::Key {
                serial: 170,
                op: 'I',
            }],
            ..rep.clone()
        };
        assert_eq!(watermark_floor(&pk, &[], None), Some(170));
        let pr = ReconcileReport {
            pending_ranges: vec![dse_reconcile::RangeCount {
                range: SerialRange::new(180, 190),
                oracle_keys: 1,
                log_keys: 0,
            }],
            ..rep
        };
        assert_eq!(watermark_floor(&pr, &[], Some(185)), Some(180));
    }

    #[test]
    fn holes_merge() {
        let mut s = TableCheckpointState {
            hw: 100,
            holes: vec![SavedHole {
                start: 10,
                end: 12,
                first_seen_ms: 5,
            }],
            ..Default::default()
        };
        add_holes(&mut s, &BTreeSet::from([9, 13, 20, 21, 150, 0]), 50);
        assert_eq!(
            s.holes
                .iter()
                .map(|h| (h.start, h.end, h.first_seen_ms))
                .collect::<Vec<_>>(),
            vec![(9, 13, 5), (20, 21, 50)]
        );
        s.restore_tracker().unwrap();
    }

    #[tokio::test(start_paused = true)]
    async fn shared_permit_uses_exponential_jittered_backoff() {
        use crate::{PipelineSettings, SinkAdmin, Sinks, Stores, WallClock};
        use dse_coord_local::Clock;
        use dse_core::meta_columns::MetaColumnNames;
        use dse_core::traits::SecretProvider;
        use dse_engine::{FakeDoris, MemoryNotifier};
        use dse_sink_doris::ddl::TableDdl;
        use dse_sink_doris::swap::{BackupDrop, BackupRotation};

        struct NoSecrets;
        #[async_trait::async_trait]
        impl SecretProvider for NoSecrets {
            async fn resolve(&self, _: &str) -> Result<String> {
                Err(Error::NotFound)
            }
        }

        struct NoopAdmin;
        #[async_trait::async_trait]
        impl SinkAdmin for NoopAdmin {
            fn bind(&self, _: &TableDdl) -> Result<()> {
                Ok(())
            }
            async fn rename_meta_columns(
                &self,
                _: &TableDdl,
                _: &MetaColumnNames,
            ) -> Result<(TableDdl, String)> {
                unreachable!()
            }
            async fn plan_backup_rotation(&self, table: &str) -> Result<BackupRotation> {
                Ok(BackupRotation {
                    table: table.into(),
                    ..Default::default()
                })
            }
            async fn execute_backup_rotation(&self, _: &BackupRotation) -> Result<Vec<BackupDrop>> {
                Ok(Vec::new())
            }
        }

        let clock: Arc<dyn Clock> = Arc::new(WallClock);
        let doris = Arc::new(FakeDoris::default());
        let settings = PipelineSettings {
            drain_timeout: Duration::from_secs(3),
            ..Default::default()
        };
        let ctx = PipelineContext::new(
            "w1",
            Stores::local(Arc::clone(&clock)),
            Arc::new(MemoryNotifier::new()),
            Arc::clone(&clock),
            Arc::new(NoSecrets),
            Sinks {
                log: doris.clone(),
                applier: doris.clone(),
                writer: doris.clone(),
                swap: doris.clone(),
                admin: Arc::new(NoopAdmin),
            },
            settings,
        );
        // Hold exclusive gate so `shared_permit` must back off until deadline.
        let excl = ctx
            .write_gate
            .acquire_exclusive(
                "t1",
                "other",
                Duration::from_secs(1),
                Duration::from_millis(10),
            )
            .await
            .unwrap();
        let start = tokio::time::Instant::now();
        let res = shared_permit(&ctx, "t1").await;
        assert!(matches!(res, Err(Error::Busy)));
        assert!(start.elapsed() >= Duration::from_secs(3));
        excl.release().await.unwrap();
    }
}
