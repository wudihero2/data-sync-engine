//! Operations that need a table's stream stopped or restarted (SwitchSource, rewind, re-read
//! serials, rename), run by whoever holds the table's enumerator lease.
//!
//! A runner calls [`run_op`]: if it can take the enumerator lease there is no stream owner and
//! it runs the operation itself; otherwise it queues the operation in the control record and
//! waits while the owner runs it between two steps ([`crate::stream::CdcHandle`]). A queued
//! operation whose owner disappears is taken over by the waiting runner once it can get the
//! lease. Every operation is safe to run again after a crash.

use crate::context::PipelineContext;
use crate::control::{ControlOp, OpRequest, OpState};
use crate::runners::add_holes;
use crate::stream::{acquire_lease, acquire_table_maintenance, edit_checkpoint_with};
use crate::switch::switch_checkpoint;
use dse_core::{Error, Result};
use dse_engine::{EnumeratorLease, TableCheckpointState};
use dse_purge_doris::GuardCheckRequest;
use serde_json::{Value, json};
use std::collections::BTreeSet;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

static NEXT_OP: AtomicU64 = AtomicU64::new(1);

fn now_ms(ctx: &PipelineContext) -> i64 {
    i64::try_from(ctx.clock.now().as_millis()).unwrap_or(i64::MAX)
}

fn stale_before(ctx: &PipelineContext) -> i64 {
    now_ms(ctx) - i64::try_from((ctx.settings.lease_ttl * 2).as_millis()).unwrap_or(0)
}

/// Mark `id` running by this worker if it is still runnable. `false` if someone else has it.
pub(crate) async fn claim(
    ctx: &PipelineContext,
    table: &str,
    id: &str,
    stale_before: i64,
) -> Result<bool> {
    let me = ctx.worker_id.clone();
    let at = now_ms(ctx);
    let (ok, _) = ctx
        .control
        .update(table, |c| {
            let Some(op) = c.op_mut(id) else {
                return Ok(false);
            };
            let runnable = op.is_runnable(stale_before);
            if runnable {
                op.state = OpState::Running;
                op.by = Some(me.clone());
                op.claimed_ms = Some(at);
            }
            Ok(runnable)
        })
        .await?;
    Ok(ok)
}

/// Record the outcome of `id`.
pub(crate) async fn finish(
    ctx: &PipelineContext,
    table: &str,
    id: &str,
    res: Result<Value>,
) -> Result<()> {
    let (state, result, error) = match res {
        Ok(v) => (OpState::Done, Some(v), None),
        Err(e) => (OpState::Failed, None, Some(error_text(&e))),
    };
    ctx.control
        .update(table, |c| {
            if let Some(op) = c.op_mut(id) {
                op.state = state;
                op.result.clone_from(&result);
                op.error.clone_from(&error);
            }
            Ok(())
        })
        .await?;
    Ok(())
}

/// Errors cross processes as text; keep the kind recognisable.
fn error_text(e: &Error) -> String {
    match e {
        Error::Conflict => "conflict: optimistic version conflict".into(),
        Error::Busy => "busy: resource is already held".into(),
        other => other.to_string(),
    }
}

fn error_from_text(s: &str) -> Error {
    if s.starts_with("conflict:") {
        Error::Conflict
    } else if s.starts_with("busy:") {
        Error::Busy
    } else if let Some(rest) = s.strip_prefix("invalid input: ") {
        Error::InvalidInput(rest.to_string())
    } else {
        Error::Backend(s.to_string())
    }
}

/// Run `req` on `table` (see the module docs) and return its result.
pub async fn run_op(ctx: &PipelineContext, table: &str, req: OpRequest) -> Result<Value> {
    let id = format!(
        "{}-{}-{}-{}",
        req.name(),
        ctx.worker_id,
        now_ms(ctx),
        NEXT_OP.fetch_add(1, Ordering::Relaxed)
    );
    run_op_with_id(ctx, table, id, req).await
}

pub(crate) async fn run_job_op(
    ctx: &PipelineContext,
    table: &str,
    job_id: u64,
    req: OpRequest,
) -> Result<Value> {
    let id = job_op_id(req.name(), job_id);
    run_op_with_id(ctx, table, id, req).await
}

pub(crate) fn job_op_id(kind: &str, job_id: u64) -> String {
    format!("{kind}-job-{job_id}")
}

async fn run_op_with_id(
    ctx: &PipelineContext,
    table: &str,
    id: String,
    req: OpRequest,
) -> Result<Value> {
    push(ctx, table, &id, &req).await?;
    let deadline = tokio::time::Instant::now() + ctx.settings.op_timeout;
    let poll = ctx
        .settings
        .control_poll
        .clamp(Duration::from_millis(5), Duration::from_millis(500));
    loop {
        let c = ctx.control.load(table).await?;
        let Some(op) = c.op(&id) else {
            return Err(Error::Backend(format!("operation {id} vanished")));
        };
        match op.state {
            OpState::Done => return Ok(op.result.clone().unwrap_or(Value::Null)),
            OpState::Failed => {
                return Err(error_from_text(op.error.as_deref().unwrap_or("failed")));
            }
            OpState::Pending | OpState::Running => {
                // The owner may be gone: take the operation over once the lease is free. Never
                // while a live owner runs it: between stopping its job and re-taking the lease
                // the owner briefly frees the lease, and grabbing it there fails the operation
                // with Busy and leaves the stream stopped.
                if op.is_runnable(stale_before(ctx))
                    && let Some(mut lease) = EnumeratorLease::acquire(
                        Arc::clone(&ctx.leases),
                        table,
                        &ctx.worker_id,
                        ctx.settings.lease_ttl,
                    )
                    .await?
                {
                    lease.start_background_renewal(ctx.settings.lease_ttl / 3);
                    let res = async {
                        if !claim(ctx, table, &id, stale_before(ctx)).await? {
                            return Ok(None);
                        }
                        let r = execute(ctx, table, &id, &req, &lease).await;
                        lease.renew_now().await?;
                        finish(ctx, table, &id, clone_res(&r)).await?;
                        r.map(Some)
                    }
                    .await;
                    let _ = lease.release().await;
                    if let Some(v) = res? {
                        return Ok(v);
                    }
                }
            }
        }
        if tokio::time::Instant::now() >= deadline {
            // Withdraw it if nobody started it.
            let (withdrawn, _) = ctx
                .control
                .update(table, |c| {
                    Ok(match c.op_mut(&id) {
                        Some(op) if op.state == OpState::Pending => {
                            op.state = OpState::Failed;
                            op.error = Some("withdrawn: no stream owner ran it in time".into());
                            true
                        }
                        _ => false,
                    })
                })
                .await?;
            if withdrawn {
                return Err(Error::Busy);
            }
        }
        tokio::time::sleep(poll).await;
    }
}

fn clone_res(r: &Result<Value>) -> Result<Value> {
    match r {
        Ok(v) => Ok(v.clone()),
        Err(e) => Err(error_from_text(&error_text(e))),
    }
}

async fn push(ctx: &PipelineContext, table: &str, id: &str, req: &OpRequest) -> Result<()> {
    ctx.control
        .update(table, |c| {
            if let Some(existing) = c.op_mut(id) {
                if existing.request != *req {
                    return Err(Error::InvalidInput(format!(
                        "operation {id} already has a different request"
                    )));
                }
                if existing.state == OpState::Failed
                    && existing.error.as_deref().is_some_and(|text| {
                        matches!(
                            error_from_text(text),
                            Error::Backend(_) | Error::Busy | Error::Conflict
                        )
                    })
                {
                    existing.state = OpState::Pending;
                    existing.by = None;
                    existing.claimed_ms = None;
                    existing.error = None;
                }
                return Ok(());
            }
            c.ops.push(ControlOp {
                id: id.to_string(),
                request: req.clone(),
                state: OpState::Pending,
                by: None,
                claimed_ms: None,
                result: None,
                error: None,
            });
            Ok(())
        })
        .await?;
    Ok(())
}

/// Run `req` while holding the table's enumerator `lease` (no job runs).
pub(crate) async fn execute(
    ctx: &PipelineContext,
    table: &str,
    id: &str,
    req: &OpRequest,
    lease: &EnumeratorLease,
) -> Result<Value> {
    let maintenance = acquire_table_maintenance(
        Arc::clone(&ctx.leases),
        table,
        &ctx.worker_id,
        ctx.settings.lease_ttl,
    )
    .await?;
    let result = execute_with_lease(ctx, table, id, req, lease).await;
    let _ = maintenance.release().await;
    result
}

async fn execute_with_lease(
    ctx: &PipelineContext,
    table: &str,
    id: &str,
    req: &OpRequest,
    lease: &EnumeratorLease,
) -> Result<Value> {
    let entry = ctx.refresh_table(table).await?;
    match req {
        OpRequest::Switch {
            target,
            rewind_ms,
            start_time_ms,
        } => {
            let new_source = ctx.source(target)?;
            let group = ctx
                .settings
                .switch
                .for_source(target)
                .with_rewind(rewind_ms.map(Duration::from_millis));
            let plan = switch_checkpoint(
                ctx.state.as_ref(),
                &ctx.control,
                lease,
                &entry.schema(),
                new_source.as_ref(),
                group,
                Some(id),
                *start_time_ms,
                now_ms(ctx),
                entry
                    .schema()
                    .is_time_mode()
                    .then(|| entry.cdc_capture.time_config())
                    .transpose()?
                    .map(|c| c.settle_window),
            )
            .await?;
            ctx.refresh_table(table).await?;
            serde_json::to_value(plan).map_err(|e| Error::Backend(e.to_string()))
        }
        OpRequest::Rewind {
            start,
            epoch,
            from_time,
        } => {
            crate::runners::refuse_oracle_cdc_on_time_table(&entry)?;
            let start = (*start).max(1);
            check_repair_range(
                ctx,
                table,
                *epoch,
                GuardCheckRequest::replay(*from_time, Some(start)),
            )
            .await?;
            let source = ctx.source(&entry.source)?;
            let max = source.max_serial_id(table).await?.unwrap_or(0);
            let s = edit_checkpoint_with(ctx, table, &entry.source, lease, |s| {
                rewind_to(s, start, max);
                Ok(())
            })
            .await?;
            Ok(json!({"start": start, "max": max, "hw": s.hw, "barrier": s.rewind_apply_barrier}))
        }
        OpRequest::AddHoles {
            serials,
            epoch,
            from_time,
        } => {
            let set: BTreeSet<u64> = serials.iter().copied().collect();
            check_repair_range(
                ctx,
                table,
                *epoch,
                GuardCheckRequest::reconcile(*from_time, set.first().copied()),
            )
            .await?;
            let now = ctx.now_ms();
            let s = edit_checkpoint_with(ctx, table, &entry.source, lease, |s| {
                add_holes(s, &set, now);
                Ok(())
            })
            .await?;
            Ok(json!({"serials": set.len(), "holes": s.holes.len()}))
        }
        OpRequest::RepairTimeRows {
            id,
            rowids,
            epoch,
            from_time,
        } => {
            if rowids.len() > dse_core::time_capture::MAX_TIME_REPAIR_ROWS {
                return Err(Error::InvalidInput(format!(
                    "{table}: {} repair ROWIDs exceed the bound of {}",
                    rowids.len(),
                    dse_core::time_capture::MAX_TIME_REPAIR_ROWS
                )));
            }
            check_repair_range(
                ctx,
                table,
                *epoch,
                GuardCheckRequest::reconcile(*from_time, None),
            )
            .await?;
            let s = edit_checkpoint_with(ctx, table, &entry.source, lease, |s| {
                let st = s.time_capture.as_mut().ok_or_else(|| {
                    Error::InvalidInput(format!("{table} has no time-capture state to repair"))
                })?;
                // A repair still queued (not yet written) is replaced: the new list comes
                // from a newer comparison of the same rows.
                st.repair = Some(dse_core::time_capture::TimeRepair {
                    id: *id,
                    rowids: rowids.clone(),
                });
                Ok(())
            })
            .await?;
            Ok(json!({"repair_id": id, "rowids": rowids.len(), "epoch": s.epoch}))
        }
        OpRequest::Reinit { source } => reinit_checkpoint(ctx, table, id, source, lease).await,
        OpRequest::Rename {
            next,
            from_version,
            to_version,
        } => {
            let current_version = entry.meta_version.unwrap_or(1);
            if let Some(want) = from_version
                && *want != current_version
            {
                // Already applied by an earlier attempt of the same request.
                if to_version.is_some_and(|v| v == current_version) && entry.schema().meta == *next
                {
                    ctx.hooks.names.save(table, *to_version, next).await?;
                    return Ok(json!({
                        "summary": format!("already applied (version {current_version})"),
                        "renamed": Vec::<(String, String, String)>::new(),
                        "version": to_version,
                    }));
                }
                tracing::warn!(
                    table,
                    expected_version = *want,
                    current_version,
                    "rename refused: the table is at another metadata names version"
                );
                return Err(Error::Conflict);
            }
            let current = entry.schema().meta.clone();
            let renamed: Vec<(String, String, String)> = current
                .diff(next)
                .into_iter()
                .map(|(c, from, to)| (c.key().to_string(), from, to))
                .collect();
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
                    .rename_meta_columns(&entry.ddl, next)
                    .await?;
                let (n, v) = (next.clone(), *to_version);
                ctx.control
                    .update(table, |c| {
                        c.meta_names = Some(n.clone());
                        if v.is_some() {
                            c.meta_version = v;
                        }
                        Ok(())
                    })
                    .await?;
                ctx.hooks.names.save(table, *to_version, next).await?;
                ctx.update_table(table, |e| {
                    e.ddl = ddl;
                    if to_version.is_some() {
                        e.meta_version = *to_version;
                    }
                })?;
                Ok::<_, Error>(summary)
            }
            .await;
            let _ = permit.release().await;
            let summary = res?;
            Ok(json!({"summary": summary, "renamed": renamed, "version": to_version}))
        }
        OpRequest::AdjustCheckpoint {
            high_watermark,
            time_coverage_ms,
            incr_watermark_ms,
            clear_paused,
        } => {
            let is_time = entry.schema().is_time_mode();
            if high_watermark.is_some() && (entry.mode != crate::context::SyncMode::Cdc || is_time)
            {
                return Err(Error::InvalidInput(format!(
                    "{table}: high_watermark adjustment is only valid for serial CDC tables (table mode is {:?}, time_mode={is_time})",
                    entry.mode
                )));
            }
            if time_coverage_ms.is_some()
                && (entry.mode != crate::context::SyncMode::Cdc || !is_time)
            {
                return Err(Error::InvalidInput(format!(
                    "{table}: time_coverage_ms adjustment is only valid for time-capture CDC tables (table mode is {:?}, time_mode={is_time})",
                    entry.mode
                )));
            }
            if incr_watermark_ms.is_some()
                && !matches!(entry.mode, crate::context::SyncMode::Incremental { .. })
            {
                return Err(Error::InvalidInput(format!(
                    "{table}: incr_watermark adjustment is only valid for batch_incr tables (table mode is {:?})",
                    entry.mode
                )));
            }
            let tc_cfg = if time_coverage_ms.is_some() {
                Some(entry.cdc_capture.time_config()?)
            } else {
                None
            };
            let mut before_json = Value::Null;
            let after = edit_checkpoint_with(ctx, table, &entry.source, lease, |s| {
                before_json = s.to_json()?;
                if let Some(new_hw) = *high_watermark {
                    s.hw = new_hw;
                    if new_hw == 0 {
                        s.holes.clear();
                    } else {
                        s.holes.retain(|h| h.start <= new_hw);
                        for h in &mut s.holes {
                            if h.end > new_hw {
                                h.end = new_hw;
                            }
                        }
                    }
                    if s.rewind_apply_barrier.is_some_and(|b| b > new_hw) {
                        s.rewind_apply_barrier = None;
                    }
                }
                if let Some(cov_ms) = *time_coverage_ms {
                    let cov_us = cov_ms.checked_mul(1000).ok_or_else(|| {
                        Error::InvalidInput(format!("time_coverage_ms out of range: {cov_ms}"))
                    })?;
                    let cfg = tc_cfg
                        .as_ref()
                        .ok_or_else(|| Error::Backend("missing time capture config".into()))?;
                    let cutoff_bucket = dse_core::time_capture::bucket_of(cov_us, cfg);
                    s.coverage_ms = Some(cov_ms);
                    s.hw_ts_micros_min = Some(cov_us);
                    let tc = s.time_capture.get_or_insert_with(|| {
                        dse_core::time_capture::TimeCaptureState::new(cov_us)
                    });
                    tc.hw_ts_micros = cov_us;
                    tc.ledger
                        .retain(|&bucket_start, _| bucket_start < cutoff_bucket);
                }
                if let Some(wm) = *incr_watermark_ms {
                    s.incr_watermark_ms = Some(wm);
                }
                if *clear_paused && let Some(ref mut tc) = s.time_capture {
                    tc.paused_reason = None;
                }
                Ok(())
            })
            .await?;
            let after_json = after.to_json()?;
            Ok(json!({
                "table": table,
                "epoch": after.epoch,
                "hw": after.hw,
                "coverage_ms": after.coverage_ms,
                "incr_watermark_ms": after.incr_watermark_ms,
                "clear_paused": *clear_paused,
                "before": before_json,
                "after": after_json,
            }))
        }
    }
}

async fn check_repair_range(
    ctx: &PipelineContext,
    table: &str,
    expected_epoch: Option<u32>,
    request: GuardCheckRequest,
) -> Result<()> {
    let epoch = ctx.checkpoint(table).await?.epoch;
    if expected_epoch.is_some_and(|expected| expected != epoch) {
        return Err(Error::InvalidInput(format!(
            "{table}: source epoch changed while the re-read was queued"
        )));
    }
    let bounds = ctx.hooks.purge.bounds_for_epoch(table, epoch).await?;
    if let (Some(start), Some(bound)) = (request.from_serial, bounds.cdc_serial)
        && start < bound
    {
        return Err(Error::InvalidInput(format!(
            "{table}: queued re-read starts at {start}, before the purged bound {bound}"
        )));
    }
    dse_purge_doris::ensure_replay_or_reconcile_allowed(
        ctx.control.config().as_ref(),
        table,
        &request.with_serial_epoch(epoch),
    )
    .await
}

/// Re-read from `start`: lower the high watermark, drop holes at or above it and defer applies
/// until the re-read reaches `max` (the source's current `MAX(SERIAL_ID)`).
pub fn rewind_to(s: &mut TableCheckpointState, start: u64, max: u64) {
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
}

/// Wait until a stream owner exists for `table` (someone holds its enumerator lease).
pub(crate) async fn owner_exists(ctx: &PipelineContext, table: &str) -> Result<bool> {
    match EnumeratorLease::acquire(
        Arc::clone(&ctx.leases),
        table,
        &ctx.worker_id,
        ctx.settings.lease_ttl,
    )
    .await?
    {
        Some(l) => {
            let _ = l.release().await;
            Ok(false)
        }
        None => Ok(true),
    }
}

#[allow(dead_code)]
pub(crate) async fn lease_for(ctx: &PipelineContext, table: &str) -> Result<EnumeratorLease> {
    acquire_lease(ctx, table).await
}

/// Re-initialization (see [`OpRequest::Reinit`]): reload the table from its configuration (so a
/// new `cdc_table`, `src_table`, `mode` or `source` is registered without a worker restart),
/// then start epoch `old + 1` on `source` with an empty position: `hw = 0`, no holes, no
/// time-capture state, no incremental watermark, no rewind barrier. Every `__seq` of the new
/// epoch is above every `__seq` of the old one, so rows of the old mode or source can never win
/// over new rows in raw (GA-C3). Idempotent: a re-run of the same operation id finds its epoch.
async fn reinit_checkpoint(
    ctx: &PipelineContext,
    table: &str,
    id: &str,
    source: &str,
    lease: &EnumeratorLease,
) -> Result<Value> {
    if let Some(watch) = ctx.config_watch.clone() {
        watch.reload(ctx, table).await?;
    }
    ctx.source(source)?;
    let entry = ctx.table(table)?;
    let cp = crate::stream::load_checkpoint(ctx, table, &entry.source).await?;
    let ctl = ctx.control.load(table).await?;
    if ctl
        .epochs
        .get(&cp.epoch)
        .is_some_and(|e| e.op.as_deref() == Some(id))
    {
        ctx.refresh_table(table).await?;
        return Ok(json!({"epoch": cp.epoch, "source": source, "already_done": true}));
    }
    let old_epoch = cp.epoch;
    let new_epoch = old_epoch
        .checked_add(1)
        .ok_or_else(|| Error::InvalidInput(format!("{table}: epoch overflow")))?;
    // The control record first (like SwitchSource): a crash before the checkpoint save leaves
    // an entry for an epoch the table never reached, which a re-run overwrites.
    let op = id.to_string();
    let src = source.to_string();
    ctx.control
        .update(table, |c| {
            c.epochs.insert(
                new_epoch,
                crate::control::EpochStart {
                    source: src.clone(),
                    start_serial: 1,
                    op: Some(op.clone()),
                },
            );
            c.coverage = None;
            c.dual_apply = None;
            Ok(())
        })
        .await?;
    let s = edit_checkpoint_with(ctx, table, source, lease, |s| {
        *s = reset_position(s, source, new_epoch);
        Ok(())
    })
    .await?;
    ctx.refresh_table(table).await?;
    tracing::warn!(
        table,
        old_epoch,
        new_epoch,
        source,
        "re-initialization: the old checkpoint is void; the stream restarts from serial 0"
    );
    Ok(json!({
        "old_epoch": old_epoch,
        "epoch": s.epoch,
        "source": source,
        "hw": s.hw,
        "already_done": false,
    }))
}

/// A fresh position on `source` in `epoch`. Only the per-table batch id counters (log batch ids
/// must never repeat) and the switch-hole audit trail survive.
pub(crate) fn reset_position(
    old: &TableCheckpointState,
    source: &str,
    epoch: u32,
) -> TableCheckpointState {
    TableCheckpointState {
        source_name: source.to_string(),
        epoch,
        last_batch_id: old.last_batch_id,
        applied_batch_id: old.applied_batch_id,
        switch_hole_audit: old.switch_hole_audit.clone(),
        ..TableCheckpointState::default()
    }
}
