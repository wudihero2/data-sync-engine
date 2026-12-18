//! DataInit for a CDC table, run from any worker while the stream runs in another.
//!
//! The steps are the engine's `DataInitCdcSession` (design 8.1), but every fact about the
//! stream comes from shared state instead of the stream's memory:
//!
//! 1. `P` = low watermark and the epoch of the **saved** checkpoint (it lags the running job,
//!    so `P` is lower: more log is replayed onto Shadow, never less).
//! 2. Snapshot into Shadow at sequence `(epoch, 0, 0)`.
//! 3. Catch up once the log holds every serial up to the snapshot's `MAX(SERIAL_ID)`
//!    (`log.max_serial_for_epoch`, or the saved high watermark) and no SwitchSource barrier is
//!    pending: apply the epoch's log batches with serial `> P` to Shadow, then ask the stream
//!    owner to dual-apply through the control record.
//! 4. Take the exclusive write gate (shared stores: the owner's applies drain), apply every log
//!    batch to Shadow once more, swap, withdraw the dual-apply directive, release. Batches the
//!    owner logged but had not applied yet go to the new Live after the gate opens, so the
//!    dual-apply directive only keeps the final catch-up small; correctness does not wait on
//!    the owner seeing it.
//! 5. Re-apply the last `rewind_window` of log batches to the new Live.
//!
//! The epoch must not change meanwhile (a SwitchSource aborts the DataInit).

use crate::context::{PipelineContext, TableEntry};
use crate::ops::owner_exists;
use crate::runners::{DataInitOutcome, write_source_split};
use dse_core::{Error, Result, seq};
use dse_engine::traits::retention_deadline_ms;
use dse_engine::{ApplyRequest, EngineSource, RawTarget, TableCheckpointState};
use std::sync::Arc;
use std::time::Duration;

fn low_watermark(cp: &TableCheckpointState) -> u64 {
    cp.holes
        .iter()
        .map(|h| h.start.saturating_sub(1))
        .min()
        .unwrap_or(cp.hw)
        .min(cp.hw)
}

pub(crate) async fn run_cdc(
    ctx: &PipelineContext,
    entry: &TableEntry,
    source: Arc<dyn EngineSource>,
    target_splits: usize,
    retention: Duration,
    job_id: u64,
) -> Result<DataInitOutcome> {
    let table = entry.ddl.binding.schema.table.clone();
    if !owner_exists(ctx, &table).await? {
        return Err(Error::InvalidInput(format!(
            "DataInit of {table} needs its CdcStream running (in any worker)"
        )));
    }
    let cp = ctx.checkpoint(&table).await?;
    let (epoch, p) = (cp.epoch, low_watermark(&cp));
    let res = steps(
        ctx,
        entry,
        source,
        target_splits,
        retention,
        job_id,
        epoch,
        p,
    )
    .await;
    if res.is_err() {
        let _ = ctx
            .control
            .update(&table, |c| {
                if c.dual_apply.is_some_and(|d| d.job_id == job_id) {
                    c.dual_apply = None;
                }
                Ok(())
            })
            .await;
    }
    res
}

async fn same_epoch(
    ctx: &PipelineContext,
    table: &str,
    epoch: u32,
) -> Result<TableCheckpointState> {
    let cp = ctx.checkpoint(table).await?;
    if cp.epoch != epoch {
        return Err(Error::Conflict);
    }
    Ok(cp)
}

#[allow(clippy::too_many_arguments)]
async fn steps(
    ctx: &PipelineContext,
    entry: &TableEntry,
    source: Arc<dyn EngineSource>,
    target_splits: usize,
    retention: Duration,
    job_id: u64,
    epoch: u32,
    p: u64,
) -> Result<DataInitOutcome> {
    let table = entry.ddl.binding.schema.table.as_str();
    let schema = entry.schema();
    let (log, applier, swap) = (&ctx.sinks.log, &ctx.sinks.applier, &ctx.sinks.swap);

    // 2. Snapshot into Shadow.
    swap.prepare_shadow(table).await?;
    let splits = source
        .plan_snapshot_splits(job_id, table, target_splits.max(1))
        .await?;
    let snapshot_seq = seq::encode(epoch, 0, 0)?;
    for split in &splits {
        write_source_split(
            ctx,
            &schema,
            source.as_ref(),
            split,
            RawTarget::Shadow,
            "datainit",
            epoch,
            snapshot_seq,
            job_id,
            false,
        )
        .await?;
    }
    let snapshot_max = source.max_serial_id(table).await?.unwrap_or(0);

    // 3. Catch up. The owner may hand the lease over briefly (an operation restarting the
    // stream, a takeover): only a stream gone for two lease periods fails the DataInit.
    let deadline = tokio::time::Instant::now() + ctx.settings.catchup_timeout;
    let mut owner_gone_since: Option<tokio::time::Instant> = None;
    loop {
        let cp = same_epoch(ctx, table, epoch).await?;
        let logged = log.max_serial_for_epoch(table, epoch).await?;
        if cp.rewind_apply_barrier.is_none() && cp.hw.max(logged) >= snapshot_max {
            break;
        }
        let now = tokio::time::Instant::now();
        if now >= deadline {
            return Err(Error::Backend(format!(
                "DataInit of {table}: the stream did not reach serial {snapshot_max} in time"
            )));
        }
        if owner_exists(ctx, table).await? {
            owner_gone_since = None;
        } else if now.duration_since(*owner_gone_since.get_or_insert(now))
            > ctx.settings.lease_ttl * 2
        {
            return Err(Error::InvalidInput(format!(
                "DataInit of {table}: its CdcStream stopped"
            )));
        }
        tokio::time::sleep(ctx.settings.poll_interval).await;
    }
    let shadow = |to: u64| ApplyRequest {
        table: table.to_string(),
        target: RawTarget::Shadow,
        batch_id_from: 1,
        batch_id_to: to,
        epoch_filter: Some(epoch),
        min_serial_exclusive: Some(p),
        job_id,
    };
    let latest = log.max_batch_id(table).await?;
    if latest > 0 {
        applier.apply_log_to_raw(&shadow(latest)).await?;
    }
    ctx.control
        .update(table, |c| {
            c.dual_apply = Some(crate::control::DualApplyDirective {
                epoch,
                min_serial_exclusive: p,
                job_id,
            });
            Ok(())
        })
        .await?;

    // 4. Swap under the exclusive gate.
    let permit = ctx
        .write_gate
        .acquire_exclusive(
            table,
            &ctx.worker_id,
            ctx.settings.drain_timeout,
            Duration::from_millis(20),
        )
        .await?;
    let swapped = async {
        same_epoch(ctx, table, epoch).await?;
        let latest = log.max_batch_id(table).await?;
        if latest > 0 {
            applier.apply_log_to_raw(&shadow(latest)).await?;
        }
        swap.swap_shadow(table).await
    }
    .await;
    let withdraw = ctx
        .control
        .update(table, |c| {
            c.dual_apply = None;
            Ok(())
        })
        .await;
    let _ = permit.release().await;
    let receipt = swapped?;
    withdraw?;
    let swap_ms = source.current_time_ms();
    let now_ms = ctx.now_ms();

    // 5. Re-apply the recent log to the new Live.
    let since =
        swap_ms.saturating_sub(i64::try_from(ctx.settings.rewind_window.as_millis()).unwrap_or(0));
    let batch_ids = log.batch_ids_since(table, since).await?;
    let mut rewind_batches = 0;
    if let (Some(&lo), Some(&hi)) = (batch_ids.first(), batch_ids.last()) {
        let permit = ctx.write_gate.acquire_shared(table, &ctx.worker_id).await?;
        let r = applier
            .apply_log_to_raw(&ApplyRequest {
                table: table.to_string(),
                target: RawTarget::Live,
                batch_id_from: lo,
                batch_id_to: hi,
                epoch_filter: Some(epoch),
                min_serial_exclusive: Some(p),
                job_id,
            })
            .await;
        let _ = permit.release().await;
        r?;
        rewind_batches = batch_ids.len();
    }
    Ok(DataInitOutcome {
        target: "cdc",
        captured_serial: Some(p),
        live_rows: receipt.live_rows_after_swap,
        backup_rows: receipt.backup_rows_in_shadow,
        rewind_batches,
        backup_retain_until_ms: retention_deadline_ms(now_ms, retention),
    })
}
