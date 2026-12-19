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
use crate::stream::{acquire_lease, edit_checkpoint_with};
use crate::switch::switch_checkpoint;
use dse_core::{Error, Result};
use dse_engine::{EnumeratorLease, TableCheckpointState};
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
    // No stream owner: run it here, recorded in the control record like a queued one.
    if let Some(lease) = EnumeratorLease::acquire(
        Arc::clone(&ctx.leases),
        table,
        &ctx.worker_id,
        ctx.settings.lease_ttl,
    )
    .await?
    {
        let res = async {
            push(ctx, table, &id, &req, OpState::Running).await?;
            let r = execute(ctx, table, &id, &req, &lease).await;
            finish(ctx, table, &id, clone_res(&r)).await?;
            r
        }
        .await;
        let _ = lease.release().await;
        return res;
    }
    push(ctx, table, &id, &req, OpState::Pending).await?;
    let deadline = tokio::time::Instant::now() + ctx.settings.op_timeout;
    let poll = ctx
        .settings
        .control_poll
        .clamp(Duration::from_millis(5), Duration::from_millis(500));
    loop {
        tokio::time::sleep(poll).await;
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
                    && let Some(lease) = EnumeratorLease::acquire(
                        Arc::clone(&ctx.leases),
                        table,
                        &ctx.worker_id,
                        ctx.settings.lease_ttl,
                    )
                    .await?
                {
                    let res = async {
                        if !claim(ctx, table, &id, stale_before(ctx)).await? {
                            return Ok(None);
                        }
                        let r = execute(ctx, table, &id, &req, &lease).await;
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
    }
}

fn clone_res(r: &Result<Value>) -> Result<Value> {
    match r {
        Ok(v) => Ok(v.clone()),
        Err(e) => Err(error_from_text(&error_text(e))),
    }
}

async fn push(
    ctx: &PipelineContext,
    table: &str,
    id: &str,
    req: &OpRequest,
    state: OpState,
) -> Result<()> {
    let me = ctx.worker_id.clone();
    let at = now_ms(ctx);
    ctx.control
        .update(table, |c| {
            c.ops.push(ControlOp {
                id: id.to_string(),
                request: req.clone(),
                state,
                by: (state == OpState::Running).then(|| me.clone()),
                claimed_ms: (state == OpState::Running).then_some(at),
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
            )
            .await?;
            ctx.refresh_table(table).await?;
            serde_json::to_value(plan).map_err(|e| Error::Backend(e.to_string()))
        }
        OpRequest::Rewind { start } => {
            let start = (*start).max(1);
            let source = ctx.source(&entry.source)?;
            let max = source.max_serial_id(table).await?.unwrap_or(0);
            let s = edit_checkpoint_with(ctx, table, &entry.source, lease, |s| {
                rewind_to(s, start, max);
                Ok(())
            })
            .await?;
            Ok(json!({"start": start, "max": max, "hw": s.hw, "barrier": s.rewind_apply_barrier}))
        }
        OpRequest::AddHoles { serials } => {
            let set: BTreeSet<u64> = serials.iter().copied().collect();
            let now = ctx.now_ms();
            let s = edit_checkpoint_with(ctx, table, &entry.source, lease, |s| {
                add_holes(s, &set, now);
                Ok(())
            })
            .await?;
            Ok(json!({"serials": set.len(), "holes": s.holes.len()}))
        }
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
                ctx.hooks.names.save(table, *to_version, next).await?;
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
    }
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
