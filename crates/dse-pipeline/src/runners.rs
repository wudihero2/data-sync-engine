//! One runner per `dse_jobs::JobAction`.
//!
//! Every runner takes the table, its typed parameters, the job id and a [`PipelineContext`],
//! and returns a typed outcome; [`run_job`] dispatches a whole `JobSpec` and returns a
//! [`JobOutcome`] (summary + JSON detail).
//!
//! Runners that act on a streaming table (DataInit with a CDC target, SwitchSource, Replay
//! from Oracle CDC, Reconcile, RenameMetaColumns) use the table's [`CdcHandle`] running in the
//! same process; Replay and Reconcile also work on the saved checkpoint when no stream runs.

use crate::context::{PipelineContext, SyncMode, TableEntry};
use crate::stream::{CdcHandle, StreamStats, edit_checkpoint, load_checkpoint};
use chrono::{DateTime, Utc};
use dse_core::meta_columns::{MetaColumn, MetaColumnNames};
use dse_core::snowflake::Snowflake;
use dse_core::{Error, Result, Split, SplitPayload, seq};
use dse_engine::checkpoint::SavedHole;
use dse_engine::payload::RawMeta;
use dse_engine::{
    ApplyRequest, BatchIncrConfig, BatchIncrJob, DataInitCdcConfig, DataInitCdcSession,
    DataInitIncrJob, DataInitPhase, FullJob, FullJobConfig, RawTarget, RawWriteBatch,
    SharedWritePermit, TableCheckpointState, switch_source_light, worker_no,
};
use dse_jobs::{
    BatchIncrParams, CdcStreamParams, DataInitParams, FullParams, JobAction, JobSpec,
    ReconcileParams, RenameMetaColumnsParams, ReplayParams, SwitchSourceParams,
};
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
            let o = run_data_init(ctx, t, p, job_id).await?;
            outcome(spec, format!("swapped, {} live rows", o.live_rows), o)
        }
        JobAction::SwitchSource(p) => {
            let o = run_switch_source(ctx, t, p, job_id).await?;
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
            let o = run_reconcile(ctx, t, p, job_id).await?;
            outcome(spec, o.summary.clone(), o)
        }
        JobAction::RenameMetaColumns(p) => {
            let o = run_rename_meta_columns(ctx, t, p, job_id).await?;
            outcome(spec, o.summary.clone(), o)
        }
        JobAction::Dq(_) | JobAction::Purge(_) => Err(Error::InvalidInput(format!(
            "{} jobs are not run by dse-pipeline",
            spec.kind_name()
        ))),
    }
}

// ---------------------------------------------------------------------------------------------
// Helpers
// ---------------------------------------------------------------------------------------------

async fn shared_permit(ctx: &PipelineContext, table: &str) -> Result<SharedWritePermit> {
    let deadline = tokio::time::Instant::now() + ctx.settings.drain_timeout;
    loop {
        if let Some(p) = ctx
            .write_gate
            .try_acquire_shared(table, &ctx.worker_id)
            .await?
        {
            return Ok(p);
        }
        if tokio::time::Instant::now() >= deadline {
            return Err(Error::Busy);
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

fn require_stream(ctx: &PipelineContext, table: &str, what: &str) -> Result<Arc<CdcHandle>> {
    ctx.stream(table).ok_or_else(|| {
        Error::InvalidInput(format!(
            "{what} needs the CdcStream of {table} running in this worker"
        ))
    })
}

/// Current epoch, high watermark and open holes of a table (live job if streaming).
async fn cdc_position(
    ctx: &PipelineContext,
    entry: &TableEntry,
) -> Result<(u32, u64, Vec<(u64, u64)>)> {
    let table = &entry.ddl.binding.schema.table;
    if let Some(h) = ctx.stream(table) {
        let g = h.lock().await;
        if let Some(job) = g.as_ref() {
            return Ok((job.epoch(), job.high_watermark(), job.open_holes()));
        }
    }
    let cp = load_checkpoint(ctx, table, &entry.source).await?;
    Ok((
        cp.epoch,
        cp.hw,
        cp.holes.iter().map(|h| (h.start, h.end)).collect(),
    ))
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
    let entry = ctx.table(table)?;
    if entry.mode != SyncMode::Cdc {
        return Err(Error::InvalidInput(format!("{table} is not a CDC table")));
    }
    let handle = CdcHandle::start(ctx, table, params, job_id).await?;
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
    Ok(BatchIncrConfig {
        table: schema.table.clone(),
        schema,
        worker_id: ctx.worker_id.clone(),
        job_id,
        epoch,
        lease_ttl: ctx.settings.lease_ttl,
        overlap: params
            .overlap_seconds
            .map_or(ctx.settings.incr_overlap, Duration::from_secs),
        safety_buffer: ctx.settings.incr_safety_buffer,
        max_split_window: Duration::from_secs(3600),
        max_splits: ctx.settings.target_splits.max(1),
    })
}

pub async fn run_batch_incr(
    ctx: &PipelineContext,
    table: &str,
    params: &BatchIncrParams,
    job_id: u64,
) -> Result<BatchIncrOutcome> {
    let entry = ctx.table(table)?;
    let epoch = load_checkpoint(ctx, table, &entry.source).await?.epoch;
    let cfg = incr_config(ctx, &entry, params, job_id, epoch)?;
    let window = match (&params.lower_bound, &params.upper_bound) {
        (Some(lo), hi) => Some((
            ms_of(lo)?,
            match hi {
                Some(h) => ms_of(h)?,
                None => Utc::now().timestamp_millis(),
            },
        )),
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
    FullJobConfig {
        table: schema.table.clone(),
        schema,
        worker_id: ctx.worker_id.clone(),
        job_id,
        epoch,
        target_splits: parallelism.map_or(ctx.settings.target_splits, |p| p as usize),
        drain_timeout: ctx.settings.drain_timeout,
        backup_retention: keep_old_hours.map_or(ctx.settings.backup_retention, |h| {
            Duration::from_secs(u64::from(h) * 3600)
        }),
    }
}

/// Snapshot the source into the shadow table and swap it in.
pub async fn run_full(
    ctx: &PipelineContext,
    table: &str,
    params: &FullParams,
    job_id: u64,
) -> Result<FullOutcome> {
    let entry = ctx.table(table)?;
    let epoch = load_checkpoint(ctx, table, &entry.source).await?.epoch;
    let cfg = full_config(
        ctx,
        &entry,
        params.parallelism,
        params.keep_old_hours,
        job_id,
        epoch,
    );
    let source = ctx.source(&entry.source)?;
    let (queue, reader) = ctx.private_reader(&entry.source);
    let r = FullJob::run_to_completion(
        &cfg,
        source,
        Arc::clone(&ctx.sinks.writer),
        Arc::clone(&ctx.sinks.swap),
        queue,
        &reader,
        &ctx.write_gate,
        ctx.clock.as_ref(),
    )
    .await?;
    Ok(FullOutcome {
        splits: r.splits_completed,
        rows_written: r.rows_written_to_shadow,
        live_rows: r.swap_receipt.live_rows_after_swap,
        backup_retain_until_ms: r.retention.retain_until_ms,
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
    pub live_rows: u64,
    pub backup_rows: u64,
    pub rewind_batches: usize,
    pub backup_retain_until_ms: u64,
}

/// Rebuild the table from a snapshot while it keeps syncing, then swap.
///
/// CDC tables: drives `DataInitCdcSession` between steps of the running stream (it steps the
/// stream itself while catching up, so it also works when nothing else runs the stream).
/// Incremental tables: `DataInitIncrJob` (snapshot, catch-up window, swap).
pub async fn run_data_init(
    ctx: &PipelineContext,
    table: &str,
    params: &DataInitParams,
    job_id: u64,
) -> Result<DataInitOutcome> {
    let entry = ctx.table(table)?;
    let source = ctx.source(&entry.source)?;
    let retention = params
        .keep_old_hours
        .map_or(ctx.settings.backup_retention, |h| {
            Duration::from_secs(u64::from(h) * 3600)
        });
    match &entry.mode {
        SyncMode::Incremental { .. } => {
            let epoch = load_checkpoint(ctx, table, &entry.source).await?.epoch;
            let incr = incr_config(ctx, &entry, &BatchIncrParams::default(), job_id, epoch)?;
            let full = full_config(
                ctx,
                &entry,
                params.parallelism,
                params.keep_old_hours,
                job_id,
                epoch,
            );
            let (queue, reader) = ctx.private_reader(&entry.source);
            let (receipt, ret) = DataInitIncrJob::run(
                &incr,
                &full,
                Arc::clone(&ctx.leases),
                source,
                Arc::clone(&ctx.sinks.writer),
                Arc::clone(&ctx.sinks.swap),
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
                live_rows: receipt.live_rows_after_swap,
                backup_rows: receipt.backup_rows_in_shadow,
                rewind_batches: 0,
                backup_retain_until_ms: ret.retain_until_ms,
            })
        }
        SyncMode::Cdc => {
            let handle = require_stream(ctx, table, "DataInit")?;
            let cfg = DataInitCdcConfig {
                table: table.to_string(),
                worker_id: ctx.worker_id.clone(),
                job_id,
                target_splits: params
                    .parallelism
                    .map_or(ctx.settings.target_splits, |p| p as usize),
                drain_timeout: ctx.settings.drain_timeout,
                rewind_window: ctx.settings.rewind_window,
                backup_retention: retention,
            };
            let mut session = {
                let g = handle.lock().await;
                let job = g.as_ref().ok_or(Error::Busy)?;
                DataInitCdcSession::begin(cfg, job, source.as_ref(), ctx.sinks.swap.as_ref())
                    .await?
            };
            let poll = handle.poll_interval(ctx);
            while !session.is_done() {
                if ctx.shutdown.is_shutdown() {
                    session.abort();
                    return Err(Error::Backend("DataInit interrupted by shutdown".into()));
                }
                let before = session.phase();
                let step = {
                    let g = handle.lock().await;
                    let job = g.as_ref().ok_or(Error::Busy)?;
                    session
                        .advance_step(
                            job,
                            source.as_ref(),
                            ctx.sinks.writer.as_ref(),
                            ctx.sinks.log.as_ref(),
                            ctx.sinks.applier.as_ref(),
                            ctx.sinks.swap.as_ref(),
                            &ctx.write_gate,
                            ctx.clock.as_ref(),
                        )
                        .await
                };
                let after = match step {
                    Ok(p) => p,
                    Err(e) => {
                        session.abort();
                        return Err(e);
                    }
                };
                if before == DataInitPhase::CatchUp && after == DataInitPhase::CatchUp {
                    // Waiting for the stream to reach the snapshot's MAX(SERIAL_ID).
                    if let Err(e) = handle.step().await {
                        tracing::warn!(table, error = %e, "CDC step during DataInit failed");
                    }
                    tokio::time::sleep(poll).await;
                }
            }
            let receipt = session
                .swap_receipt()
                .cloned()
                .ok_or_else(|| Error::Backend("DataInit finished without a swap receipt".into()))?;
            Ok(DataInitOutcome {
                target: "cdc",
                captured_serial: Some(session.captured_p()),
                live_rows: receipt.live_rows_after_swap,
                backup_rows: receipt.backup_rows_in_shadow,
                rewind_batches: session.rewind_batches_replayed(),
                backup_retain_until_ms: session.retention().map_or(0, |r| r.retain_until_ms),
            })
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
}

/// Light SwitchSource: stop the stream, rewind the new source by `rewind_minutes` (or
/// `extra.rewind_seconds`), bump the epoch and stream from there; applies wait until the
/// rewind window is read (barrier).
///
/// The new source is re-read from the first serial whose `CDC_CREATED_AT` (insert time, not
/// commit time) is inside the rewind window, so the window must cover the longest open
/// transaction plus the old stream's lag: a transaction older than the window that the old
/// source's stream had not read yet is skipped.
pub async fn run_switch_source(
    ctx: &PipelineContext,
    table: &str,
    params: &SwitchSourceParams,
    _job_id: u64,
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
    let entry = ctx.table(table)?;
    if entry.source == target {
        return Err(Error::InvalidInput(format!(
            "{table} already reads {target}"
        )));
    }
    let new_source = ctx.source(&target)?;
    let handle = require_stream(ctx, table, "SwitchSource")?;
    // `extra.rewind_seconds` (finer than minutes) wins over `rewind_minutes`.
    let rewind = match params.extra.get("rewind_seconds").and_then(Value::as_u64) {
        Some(s) => Duration::from_secs(s),
        None => params
            .rewind_minutes
            .map_or(ctx.settings.rewind_window, |m| Duration::from_secs(m * 60)),
    };
    let mut g = handle.lock().await;
    let old = g.take().ok_or(Error::Busy)?;
    let res = switch_source_light(
        old,
        handle.config(ctx, entry.schema()),
        rewind,
        Arc::clone(&ctx.leases),
        new_source,
        Arc::clone(&ctx.sinks.log),
        Arc::clone(&ctx.sinks.applier),
        Arc::clone(&ctx.state),
        Arc::new(dse_coord_local::Local::new(Arc::clone(&ctx.clock))),
        ctx.write_gate.clone(),
        Arc::clone(&ctx.notifier),
        ctx.pause.clone(),
        ctx.shutdown.clone(),
        Arc::clone(&ctx.clock),
        handle.dual_apply(),
    )
    .await;
    match res {
        Ok((job, r)) => {
            *g = Some(job);
            ctx.update_table(table, |e| {
                e.source = target.clone();
                e.epoch_start_serial = Some(r.start_serial_hw + 1);
            })?;
            Ok(SwitchSourceOutcome {
                old_source: entry.source,
                new_source: r.new_source_name,
                old_epoch: r.old_epoch,
                new_epoch: r.new_epoch,
                start_serial_hw: r.start_serial_hw,
            })
        }
        Err(e) => {
            // The old job was shut down; resume from whatever the checkpoint now says.
            let saved = load_checkpoint(ctx, table, &entry.source).await?;
            if saved.source_name == target {
                ctx.update_table(table, |en| en.source = target.clone())?;
            }
            let now = ctx.table(table)?;
            *g = handle.start_job(ctx, &now).await.ok();
            Err(e)
        }
    }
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

pub async fn run_replay(
    ctx: &PipelineContext,
    table: &str,
    params: &ReplayParams,
    job_id: u64,
) -> Result<ReplayOutcome> {
    let entry = ctx.table(table)?;
    let mode = ReplayMode::of(params)?;
    let bounds = ctx.hooks.purge.bounds(table).await?;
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
            let res = ctx
                .sinks
                .applier
                .apply_log_to_raw(&ApplyRequest {
                    table: table.to_string(),
                    target: RawTarget::Live,
                    batch_id_from: from,
                    batch_id_to: to,
                    epoch_filter: Some(epoch),
                    min_serial_exclusive: None,
                    job_id,
                })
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
            if let Some(b) = bounds.cdc_serial
                && start < b
            {
                return Err(refuse("replay", start, b));
            }
            let max = source.max_serial_id(table).await?.unwrap_or(0);
            let rewind = |s: &mut TableCheckpointState| -> Result<()> {
                if start <= s.hw {
                    s.hw = start - 1;
                    s.holes.retain(|h| h.start < start);
                    for h in &mut s.holes {
                        h.end = h.end.min(start - 1);
                    }
                    if max > s.hw {
                        s.rewind_apply_barrier = Some(max);
                    }
                }
                Ok(())
            };
            match ctx.stream(table) {
                Some(h) => {
                    let mut g = h.lock().await;
                    h.restart(ctx, &mut g, rewind).await?;
                }
                None => {
                    edit_checkpoint(ctx, table, &entry.source, rewind).await?;
                }
            }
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
            let snapshot_seq = seq::encode(epoch, 0, 0)?;
            let mut ids = Snowflake::new(worker_no(&ctx.worker_id))?;
            let mut rows = 0u64;
            for split in &splits {
                let batches = source.read_split_all(split).await?;
                let now_ms = ctx.now_ms();
                let mut parts = Vec::new();
                for b in batches.iter().filter(|b| b.num_rows() > 0) {
                    let n = b.num_rows();
                    let write_ids: Vec<u64> =
                        (0..n).map(|_| ids.next(now_ms)).collect::<Result<_>>()?;
                    parts.push(
                        schema.build_raw_batch(
                            b,
                            &RawMeta {
                                seqs: &vec![snapshot_seq; n],
                                write_ids: &write_ids,
                                src: source.source_name(),
                                epoch,
                                mode: "replay",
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
                    continue;
                }
                let data = arrow::compute::concat_batches(&schema.raw_arrow_schema(), &parts)
                    .map_err(|e| Error::Backend(format!("arrow concat: {e}")))?;
                let batch = RawWriteBatch {
                    table: table.to_string(),
                    schema: Arc::clone(&schema),
                    target: RawTarget::Live,
                    label: format!("{table}_replay_{job_id}_{}", split.id),
                    data,
                };
                let permit = shared_permit(ctx, table).await?;
                let res = ctx.sinks.writer.write_raw(&batch).await;
                let _ = permit.release().await;
                rows += res?;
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
    #[serde(skip)]
    pub report: Option<ReconcileReport>,
}

/// Compare the Oracle CDC table with the Doris log over the current epoch and feed the
/// serials missing from the log to the stream's hole re-read (as open holes in its
/// checkpoint). Refuses a window that starts before the purged CDC bound.
pub async fn run_reconcile(
    ctx: &PipelineContext,
    table: &str,
    params: &ReconcileParams,
    _job_id: u64,
) -> Result<ReconcileOutcome> {
    let sides = ctx
        .reconcile
        .clone()
        .ok_or_else(|| Error::InvalidInput("no reconcile sides configured".into()))?;
    let entry = ctx.table(table)?;
    let source = ctx.source(&entry.source)?;
    let bounds = ctx.hooks.purge.bounds(table).await?;
    let (epoch, hw, holes) = cdc_position(ctx, &entry).await?;
    let floor = entry.epoch_start_serial.unwrap_or(1).max(1);
    let from = match params.window_minutes {
        Some(m) => {
            let at = source
                .current_time_ms()
                .saturating_sub(i64::try_from(m.saturating_mul(60_000)).unwrap_or(i64::MAX));
            let s = source
                .binary_search_serial_by_time(table, at)
                .await?
                .unwrap_or(hw + 1);
            if let Some(b) = bounds.cdc_serial
                && s < b
            {
                return Err(refuse("reconcile window", s, b));
            }
            s.max(floor)
        }
        None => bounds.cdc_serial.unwrap_or(1).max(floor),
    };
    let mut req = ReconcileRequest::new(
        SerialRange::new(from.min(hw + 1), hw + 1),
        ctx.settings.reconcile_bucket_size,
        hw,
    );
    req.open_holes = holes;
    req.purge_bound = bounds.cdc_serial;
    let (oracle, log) = sides.sides(&entry, epoch).await?;
    let rep = reconcile(oracle.as_ref(), log.as_ref(), &req).await?;

    let mut serials: BTreeSet<u64> = rep.missing_keys.iter().map(|k| k.serial).collect();
    let whole: Vec<SerialRange> = merge_ranges(
        rep.missing_ranges
            .iter()
            .chain(&rep.unresolved)
            .map(|r| r.range)
            .chain(rep.repull.iter().copied())
            .collect(),
    );
    if !whole.is_empty() {
        serials.extend(oracle.keys(&whole).await?.into_iter().map(|k| k.serial));
    }
    if let Some(max) = params.max_keys {
        let keep = usize::try_from(max).unwrap_or(usize::MAX);
        serials = serials.into_iter().take(keep).collect();
    }
    if !serials.is_empty() {
        let now = ctx.now_ms();
        let feed = |s: &mut TableCheckpointState| -> Result<()> {
            add_holes(s, &serials, now);
            Ok(())
        };
        match ctx.stream(table) {
            Some(h) => {
                let mut g = h.lock().await;
                h.restart(ctx, &mut g, feed).await?;
            }
            None => {
                edit_checkpoint(ctx, table, &entry.source, feed).await?;
            }
        }
    }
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
        clean: rep.is_clean(),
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

/// New names from the params: a full `MetaColumnNames` (`{"overrides": {...}}`), or a map of
/// logical key to physical name applied over the current names.
pub fn next_names(
    current: &MetaColumnNames,
    params: &RenameMetaColumnsParams,
) -> Result<MetaColumnNames> {
    if let Ok(n) = serde_json::from_value::<MetaColumnNames>(params.next_names.clone())
        && !params.next_names.is_null()
        && params.next_names.get("overrides").is_some()
    {
        return Ok(n);
    }
    let mut map: Vec<(MetaColumn, String)> = current
        .overrides()
        .iter()
        .map(|(k, v)| (*k, v.clone()))
        .collect();
    let mut set = |key: &str, name: &str| -> Result<()> {
        let col = MetaColumn::from_key(key)
            .ok_or_else(|| Error::InvalidInput(format!("unknown metadata column {key}")))?;
        map.retain(|(c, _)| *c != col);
        if name != col.default_name() {
            map.push((col, name.to_string()));
        }
        Ok(())
    };
    match &params.next_names {
        Value::Object(o) => {
            for (k, v) in o {
                let name = v
                    .as_str()
                    .ok_or_else(|| Error::InvalidInput(format!("name of {k} must be a string")))?;
                set(k, name)?;
            }
        }
        Value::Null => {}
        other => return Err(Error::InvalidInput(format!("bad next_names {other}"))),
    }
    for c in &params.changes {
        let key = c
            .get("column")
            .or_else(|| c.get("key"))
            .and_then(Value::as_str);
        let name = c
            .get("name")
            .or_else(|| c.get("to"))
            .and_then(Value::as_str);
        match (key, name) {
            (Some(k), Some(n)) => set(k, n)?,
            _ => return Err(Error::InvalidInput(format!("bad rename change {c}"))),
        }
    }
    MetaColumnNames::with_overrides(map)
}

/// Rename metadata columns: stop the stream (checkpoint saved), take the exclusive write gate,
/// rename on log, raw and shadow, save the new names revision through the hook, rebind the
/// table, release the gate and restart the stream with the new names.
pub async fn run_rename_meta_columns(
    ctx: &PipelineContext,
    table: &str,
    params: &RenameMetaColumnsParams,
    _job_id: u64,
) -> Result<RenameOutcome> {
    let entry = ctx.table(table)?;
    if let (Some(want), Some(have)) = (params.from_version, entry.meta_version)
        && want != have
    {
        return Err(Error::Conflict);
    }
    let current = entry.schema().meta.clone();
    let next = next_names(&current, params)?;
    let renamed: Vec<(String, String, String)> = current
        .diff(&next)
        .into_iter()
        .map(|(c, from, to)| (c.key().to_string(), from, to))
        .collect();
    let handle = ctx.stream(table);
    let mut guard = match &handle {
        Some(h) => Some(h.lock().await),
        None => None,
    };
    let mut had_job = false;
    if let Some(g) = guard.as_mut()
        && let Some(job) = g.take()
    {
        had_job = true;
        job.graceful_shutdown().await?;
    }
    let res = async {
        let permit = ctx
            .write_gate
            .acquire_exclusive(
                table,
                &ctx.worker_id,
                ctx.settings.drain_timeout,
                Duration::from_millis(20),
            )
            .await?;
        let res = async {
            let (ddl, summary) = ctx
                .sinks
                .admin
                .rename_meta_columns(&entry.ddl, &next)
                .await?;
            ctx.hooks
                .names
                .save(table, params.to_version, &next)
                .await?;
            ctx.update_table(table, |e| {
                e.ddl = ddl;
                if params.to_version.is_some() {
                    e.meta_version = params.to_version;
                }
            })?;
            Ok::<_, Error>(summary)
        }
        .await;
        let _ = permit.release().await;
        res
    }
    .await;
    let mut restarted = false;
    if let (Some(h), Some(g)) = (&handle, guard.as_mut())
        && had_job
    {
        let now = ctx.table(table)?;
        **g = Some(h.start_job(ctx, &now).await?);
        restarted = true;
    }
    let summary = res?;
    Ok(RenameOutcome {
        summary,
        renamed,
        version: params.to_version,
        stream_restarted: restarted,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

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

    #[test]
    fn rename_params() {
        let cur = MetaColumnNames::defaults();
        let p = RenameMetaColumnsParams {
            next_names: json!({"seq": "chg_seq"}),
            changes: vec![json!({"column": "is_deleted", "name": "chg_del"})],
            ..Default::default()
        };
        let n = next_names(&cur, &p).unwrap();
        assert_eq!(n.name(MetaColumn::Seq), "chg_seq");
        assert_eq!(n.name(MetaColumn::IsDeleted), "chg_del");
        // Back to the default name drops the override.
        let back = next_names(
            &n,
            &RenameMetaColumnsParams {
                next_names: json!({"seq": MetaColumn::Seq.default_name()}),
                ..Default::default()
            },
        )
        .unwrap();
        assert_eq!(back.name(MetaColumn::Seq), MetaColumn::Seq.default_name());
        assert_eq!(back.name(MetaColumn::IsDeleted), "chg_del");
        let full = next_names(
            &cur,
            &RenameMetaColumnsParams {
                next_names: serde_json::to_value(&n).unwrap(),
                ..Default::default()
            },
        )
        .unwrap();
        assert_eq!(full, n);
        assert!(
            next_names(
                &cur,
                &RenameMetaColumnsParams {
                    next_names: json!({"nope": "x"}),
                    ..Default::default()
                }
            )
            .is_err()
        );
    }
}
