//! DataInit for a CDC table, run from any worker while the stream runs in another.
//!
//! The steps are the engine's `DataInitCdcSession` (design 8.1), but every fact about the
//! stream comes from shared state instead of the stream's memory:
//!
//! 1. `P` = low watermark and the epoch of the **saved** checkpoint (it lags the running job,
//!    so `P` is lower: more log is replayed onto Shadow, never less).
//! 2. Snapshot into Shadow at sequence `(epoch, 0, 0)`: up to `parallelism` splits at a time,
//!    each streamed batch by batch into Stream Loads of at most [`load_rows`] rows, so memory
//!    is bounded by parallelism times one load. A failed split is retried from its start with
//!    new labels; rows it loaded before failing are rewritten with the same key and sequence,
//!    which the unique-key raw table merges (at-least-once, no duplicates after apply).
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
use crate::runners::DataInitOutcome;
use arrow::record_batch::RecordBatch;
use dse_core::snowflake::Snowflake;
use dse_core::{Error, Result, Split, seq};
use dse_engine::payload::RawMeta;
use dse_engine::traits::retention_deadline_ms;
use dse_engine::{
    ApplyRequest, EngineSource, RawTarget, RawWriteBatch, TableCheckpointState, TableSchema,
    worker_no,
};
use std::collections::VecDeque;
use std::sync::{Arc, Mutex};
use std::time::Duration;

/// Attempts per snapshot split before the DataInit fails.
pub const SPLIT_ATTEMPTS: u32 = 3;

/// Rows per snapshot Stream Load: five CDC batches (`batch_rows`, default 10,000).
pub fn load_rows(ctx: &PipelineContext) -> usize {
    usize::try_from(ctx.settings.batch_rows)
        .unwrap_or(usize::MAX)
        .saturating_mul(5)
        .max(1)
}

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

/// Persist intent before destructive IO, then persist receipts. An interrupted operation
/// leaves a durable planned record for reconciliation, including partially completed drops.
pub(crate) async fn rotate_backups(
    admin: &dyn crate::context::SinkAdmin,
    config: &dyn dse_core::traits::ConfigStore,
    table: &str,
    job_id: u64,
) -> Result<()> {
    let rotation = admin.plan_backup_rotation(table).await?;
    for record in &rotation.drops {
        let key = format!("backup-drop:{job_id}:{}:{}", table, record.archive);
        let previous = config.get(&key).await?;
        config
            .put(
                &key,
                previous.map(|e| e.version),
                serde_json::json!({"status":"planned","record":record}),
            )
            .await?;
    }
    let dropped = admin.execute_backup_rotation(&rotation).await?;
    for record in dropped {
        let key = format!("backup-drop:{job_id}:{}:{}", table, record.archive);
        let previous = config.get(&key).await?;
        config
            .put(
                &key,
                previous.map(|e| e.version),
                serde_json::json!({"status":"completed","record":record}),
            )
            .await?;
    }
    Ok(())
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
    rotate_backups(
        ctx.sinks.admin.as_ref(),
        ctx.control.config().as_ref(),
        table,
        job_id,
    )
    .await?;
    swap.prepare_shadow(table).await?;
    let splits = source
        .plan_snapshot_splits(job_id, table, target_splits.max(1))
        .await?;
    let snapshot_seq = seq::encode(epoch, 0, 0)?;
    write_snapshot(
        ctx,
        &schema,
        &source,
        splits,
        target_splits,
        epoch,
        snapshot_seq,
        job_id,
    )
    .await?;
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

// ---------------------------------------------------------------------------------------------
// Snapshot writers
// ---------------------------------------------------------------------------------------------

/// What every snapshot writer task shares.
struct SnapshotJob {
    ctx: PipelineContext,
    schema: Arc<TableSchema>,
    source: Arc<dyn EngineSource>,
    queue: Mutex<VecDeque<Split>>,
    /// One generator for all tasks: two generators with the same worker number could hand out
    /// the same id within one millisecond.
    ids: Mutex<Snowflake>,
    epoch: u32,
    seq: i128,
    job_id: u64,
    load_rows: usize,
}

/// Write `splits` to Shadow with up to `parallelism` splits in flight. Returns rows written
/// (rows of retried attempts count once).
#[allow(clippy::too_many_arguments)]
async fn write_snapshot(
    ctx: &PipelineContext,
    schema: &Arc<TableSchema>,
    source: &Arc<dyn EngineSource>,
    splits: Vec<Split>,
    parallelism: usize,
    epoch: u32,
    seq: i128,
    job_id: u64,
) -> Result<u64> {
    let tasks = parallelism.max(1).min(splits.len());
    let job = Arc::new(SnapshotJob {
        ctx: ctx.clone(),
        schema: Arc::clone(schema),
        source: Arc::clone(source),
        queue: Mutex::new(splits.into()),
        ids: Mutex::new(Snowflake::new(worker_no(&ctx.worker_id))?),
        epoch,
        seq,
        job_id,
        load_rows: load_rows(ctx),
    });
    let mut set = tokio::task::JoinSet::new();
    for _ in 0..tasks {
        let job = Arc::clone(&job);
        set.spawn(async move {
            let mut rows = 0u64;
            loop {
                let next = job
                    .queue
                    .lock()
                    .map_err(|_| Error::Backend("snapshot queue poisoned".into()))?
                    .pop_front();
                let Some(split) = next else {
                    return Ok::<u64, Error>(rows);
                };
                rows += write_split(&job, &split).await?;
            }
        });
    }
    let mut total = 0u64;
    while let Some(joined) = set.join_next().await {
        // An error drops the set, which aborts the other writers; the DataInit fails and the
        // shadow is prepared afresh by the next attempt.
        total += joined.map_err(|e| Error::Backend(format!("snapshot writer: {e}")))??;
    }
    Ok(total)
}

/// One split with retries. Every attempt re-reads the split from its start.
async fn write_split(job: &SnapshotJob, split: &Split) -> Result<u64> {
    let mut attempt = 1;
    loop {
        match write_split_attempt(job, split, attempt).await {
            Ok(rows) => return Ok(rows),
            Err(e) if attempt < SPLIT_ATTEMPTS && !matches!(e, Error::Conflict) => {
                tracing::warn!(
                    table = %job.schema.table,
                    split = split.id,
                    attempt,
                    error = %e,
                    "DataInit snapshot split failed; retrying it from the start"
                );
                tokio::time::sleep(job.ctx.settings.poll_interval).await;
                attempt += 1;
            }
            Err(e) => return Err(e),
        }
    }
}

async fn write_split_attempt(job: &SnapshotJob, split: &Split, attempt: u32) -> Result<u64> {
    let mut reader = job.source.open_reader();
    let mut parts: Vec<RecordBatch> = Vec::new();
    let mut buffered = 0usize;
    let mut chunk = 0u32;
    let mut written = 0u64;
    loop {
        let batch = reader.read(split).await?;
        let done = batch.is_none();
        if let Some(b) = batch.filter(|b| b.num_rows() > 0) {
            buffered += b.num_rows();
            parts.push(raw_batch(job, split, &b)?);
        }
        if buffered > 0 && (done || buffered >= job.load_rows) {
            written += load(job, split, attempt, chunk, std::mem::take(&mut parts)).await?;
            buffered = 0;
            chunk += 1;
        }
        if done {
            return Ok(written);
        }
    }
}

/// Source batch -> raw layout with the snapshot sequence and fresh write ids.
fn raw_batch(job: &SnapshotJob, split: &Split, b: &RecordBatch) -> Result<RecordBatch> {
    let n = b.num_rows();
    let now_ms = job.ctx.now_ms();
    let write_ids: Vec<u64> = {
        let mut ids = job
            .ids
            .lock()
            .map_err(|_| Error::Backend("snowflake poisoned".into()))?;
        (0..n).map(|_| ids.next(now_ms)).collect::<Result<_>>()?
    };
    job.schema.build_raw_batch(
        b,
        &RawMeta {
            seqs: &vec![job.seq; n],
            write_ids: &write_ids,
            src: job.source.source_name(),
            epoch: job.epoch,
            mode: "datainit",
            job_id: job.job_id,
            split_id: Some(split.id),
            worker: &job.ctx.worker_id,
            extracted_at_us: i64::try_from(now_ms)
                .unwrap_or(i64::MAX / 1000)
                .saturating_mul(1000),
        },
    )
}

/// One Stream Load into Shadow. Labels are unique per split, attempt and chunk.
async fn load(
    job: &SnapshotJob,
    split: &Split,
    attempt: u32,
    chunk: u32,
    parts: Vec<RecordBatch>,
) -> Result<u64> {
    let data = arrow::compute::concat_batches(&job.schema.raw_arrow_schema(), &parts)
        .map_err(|e| Error::Backend(format!("arrow concat: {e}")))?;
    drop(parts);
    let table = job.schema.table.as_str();
    let batch = RawWriteBatch {
        table: table.to_string(),
        schema: Arc::clone(&job.schema),
        target: RawTarget::Shadow,
        label: format!(
            "{table}_datainit_{}_{}_a{attempt}_c{chunk}",
            job.job_id, split.id
        ),
        data,
    };
    job.ctx.sinks.writer.write_raw(&batch).await
}

#[cfg(test)]
mod backup_audit_tests {
    use super::*;
    use crate::{SinkAdmin, WallClock};
    use dse_coord_local::Local;
    use dse_core::meta_columns::MetaColumnNames;
    use dse_core::traits::ConfigStore;
    use dse_sink_doris::ddl::TableDdl;
    use dse_sink_doris::swap::{BackupDrop, BackupRotation};

    struct Admin {
        config: Arc<Local>,
        fail: bool,
    }
    #[async_trait::async_trait]
    impl SinkAdmin for Admin {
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
                drops: vec![BackupDrop {
                    table: table.into(),
                    archive: "old_archive".into(),
                    expiry_ms: 1,
                    reason: "retention expired".into(),
                }],
                ..Default::default()
            })
        }
        async fn execute_backup_rotation(&self, plan: &BackupRotation) -> Result<Vec<BackupDrop>> {
            let audit = self
                .config
                .get("backup-drop:7:lot:old_archive")
                .await?
                .unwrap();
            assert_eq!(audit.value["status"], "planned");
            assert_eq!(audit.value["record"]["expiry_ms"], 1);
            if self.fail {
                return Err(Error::Backend("interrupted drop".into()));
            }
            Ok(plan.drops.clone())
        }
    }
    #[tokio::test]
    async fn drop_intent_precedes_io_and_survives_failure() {
        for fail in [false, true] {
            let config = Arc::new(Local::new(Arc::new(WallClock)));
            let admin = Admin {
                config: config.clone(),
                fail,
            };
            let result = rotate_backups(&admin, config.as_ref(), "lot", 7).await;
            assert_eq!(result.is_err(), fail);
            let audit = config
                .get("backup-drop:7:lot:old_archive")
                .await
                .unwrap()
                .unwrap();
            assert_eq!(
                audit.value["status"],
                if fail { "planned" } else { "completed" }
            );
        }
    }
}
