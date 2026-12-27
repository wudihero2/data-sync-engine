//! DataInit for a CDC table, run from any worker while the stream runs in another.
//!
//! The steps are the engine's `DataInitCdcSession` (design 8.1), but every fact about the
//! stream comes from shared state instead of the stream's memory:
//!
//! 1. `P` = low watermark and the epoch of the **saved** checkpoint (it lags the running job,
//!    so `P` is lower: more log is replayed onto Shadow, never less).
//! 2. Snapshot into Shadow at sequence `(epoch, 0, 0)`: up to `parallelism` pieces at a time,
//!    scheduled by GSS (design 7.2: big first, idle writers take the unread tail of running
//!    pieces, read in steps), each streamed batch by batch into Stream Loads of at most
//!    [`load_rows`] rows, so memory is bounded by parallelism times one load. A failed split is retried from its start with
//!    new labels; rows it loaded before failing are rewritten with the same key and sequence,
//!    which the unique-key raw table merges (at-least-once, no duplicates after apply).
//! 3. Catch up once the log holds every serial up to the snapshot's `MAX(SERIAL_ID)`
//!    (`log.max_serial_for_epoch`, or the saved high watermark) and no SwitchSource barrier is
//!    pending: apply the epoch's log batches with serial `> P` to Shadow.
//! 4. Take the exclusive write gate (shared stores: the owner's applies drain), apply every log
//!    batch to Shadow once more, swap, and release. Batches the owner logged but had not
//!    applied yet go to the new Live after the gate opens. Shadow writes belong to the
//!    rebuild, so a crashed rebuild cannot leave the stream writing to a retained backup.
//! 5. Re-apply the last `rewind_window` of log batches to the new Live.
//!
//! The epoch must not change meanwhile (a SwitchSource aborts the DataInit).
//!
//! **Time-capture tables** (docs/cdc-time-capture.md section 7.9) have no `SERIAL_ID`, so
//! there is no `P`: the stream's position is left alone, and
//!
//! - step 3 waits until the saved `hw_ts` has passed the source clock read right after the
//!   snapshot, and one sweep started after that has run (late commits that committed before
//!   the snapshot ended are then in `log`);
//! - steps 3 to 5 apply **every** log row of the epoch (no serial filter). That is correct
//!   because the snapshot's `__seq` `(epoch, 0, 0)` is below every CDC row of the epoch: per key
//!   the raw table keeps the highest `__seq`, i.e. the newest logged change, or the snapshot
//!   when the key has no logged change. A change missing from `log` at the swap is logged later
//!   and applied to the new Live with a higher `__seq`. It costs the same scan as the serial
//!   catch-up (which also reads batches `1..=latest`, filtered by serial).
//!
//! The swap records a per-job receipt ([`crate::swap_receipt`]). A retry of a job whose swap
//! already committed skips steps 1 to 4 and only re-runs step 5.

use crate::context::{PipelineContext, TableEntry};
use crate::ops::owner_exists;
use crate::runners::DataInitOutcome;
use arrow::record_batch::RecordBatch;
use dse_core::snowflake::SharedSnowflake;
use dse_core::{Error, Result, Split};
use dse_engine::payload::RawMeta;
use dse_engine::{
    ApplyRequest, EngineSource, EnumeratorLease, GssConfig, GssLease, GssScheduler, RawTarget,
    RawWriteBatch, SwapTarget, TableCheckpointState, TableSchema, worker_no,
};
use std::sync::Arc;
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
    lease: &EnumeratorLease,
) -> Result<DataInitOutcome> {
    let table = entry.ddl.binding.schema.table.clone();
    if let Some(done) = crate::swap_receipt::recover(
        ctx.control.config().as_ref(),
        ctx.sinks.swap.as_ref(),
        &table,
        job_id,
    )
    .await?
    {
        return finish_swapped(ctx, &table, &done, job_id).await;
    }
    dse_core::check_cancelled(&format!("DataInit of {table} before the rebuild"))?;
    if !owner_exists(ctx, &table).await? {
        return Err(Error::InvalidInput(format!(
            "DataInit of {table} needs its CdcStream running (in any worker)"
        )));
    }
    let mut cp = ctx.checkpoint(&table).await?;
    if entry.ddl.binding.schema.is_time_mode() {
        // A stream that just started has not saved its first time-capture checkpoint yet.
        let deadline = tokio::time::Instant::now() + ctx.settings.catchup_timeout;
        while cp.time_capture.is_none() {
            dse_core::check_cancelled(&format!(
                "DataInit of {table} waiting for its time-capture checkpoint"
            ))?;
            if tokio::time::Instant::now() >= deadline {
                return Err(Error::Backend(format!(
                    "DataInit of {table}: its time-capture stream saved no checkpoint in time"
                )));
            }
            tokio::time::sleep(ctx.settings.poll_interval).await;
            cp = ctx.checkpoint(&table).await?;
        }
    }
    let (epoch, p) = (cp.epoch, low_watermark(&cp));
    steps(
        ctx,
        entry,
        source,
        target_splits,
        retention,
        job_id,
        epoch,
        p,
        lease,
    )
    .await
}

/// Facts step 5 needs, recorded with the swap intent.
#[derive(serde::Serialize, serde::Deserialize)]
struct CdcResume {
    epoch: u32,
    p: u64,
    swap_source_ms: i64,
    /// A time-capture table: its log rows have no serial, so no `SERIAL_ID > P` filter.
    #[serde(default)]
    time_mode: bool,
    /// What a RestoreBackup of this swap's backup replays (see [`crate::restore`]).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    restore: Option<crate::restore::RestorePoint>,
}

/// The `SERIAL_ID > P` filter of the catch-up applies: none for a time-capture table (its
/// log rows carry serial 0; the whole epoch is applied, see the module docs).
fn serial_filter(time_mode: bool, p: u64) -> Option<u64> {
    (!time_mode).then_some(p)
}

/// Finish a job whose swap already committed (its receipt was lost): step 5 only.
async fn finish_swapped(
    ctx: &PipelineContext,
    table: &str,
    done: &crate::swap_receipt::SwapRecord,
    job_id: u64,
) -> Result<DataInitOutcome> {
    let resume: CdcResume = serde_json::from_value(done.resume.clone())
        .map_err(|e| Error::Backend(format!("swap receipt of {table}: {e}")))?;
    let rewind_batches = rewind_live(
        ctx,
        table,
        resume.epoch,
        serial_filter(resume.time_mode, resume.p),
        resume.swap_source_ms,
        job_id,
    )
    .await?;
    let receipt = done.receipt();
    Ok(DataInitOutcome {
        target: "cdc",
        captured_serial: (!resume.time_mode).then_some(resume.p),
        shadow_shortfall_rows: 0,
        live_rows: receipt.live_rows_after_swap,
        backup_rows: receipt.backup_rows_in_shadow,
        rewind_batches,
        backup_retain_until_ms: done.retain_until_ms,
    })
}

/// Step 5: re-apply the log of the `rewind_window` before the swap to the new Live.
async fn rewind_live(
    ctx: &PipelineContext,
    table: &str,
    epoch: u32,
    min_serial_exclusive: Option<u64>,
    swap_ms: i64,
    job_id: u64,
) -> Result<usize> {
    let window = ctx.table(table).map_or(ctx.settings.rewind_window, |e| {
        e.rewind_window(&ctx.settings)
    });
    let since = swap_ms.saturating_sub(i64::try_from(window.as_millis()).unwrap_or(0));
    let batch_ids = ctx.sinks.log.batch_ids_since(table, since).await?;
    let (Some(&lo), Some(&hi)) = (batch_ids.first(), batch_ids.last()) else {
        return Ok(0);
    };
    // Wait for a slot: the stream applies concurrently and holds one during each apply (a
    // single non-waiting attempt failed the job with Busy after its swap had committed).
    let permit = crate::runners::shared_permit(ctx, table).await?;
    let r = ctx
        .sinks
        .applier
        .apply_log_to_raw(&ApplyRequest {
            table: table.to_string(),
            target: RawTarget::Live,
            batch_id_from: lo,
            batch_id_to: hi,
            epoch_filter: Some(epoch),
            min_serial_exclusive,
            job_id,
            key_bucket: None,
        })
        .await;
    let _ = permit.release().await;
    r?;
    Ok(batch_ids.len())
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

fn drop_key(job_id: u64, table: &str, archive: &str) -> String {
    format!("backup-drop:{job_id}:{table}:{archive}")
}

/// Per-table list of drop intents that have no receipt yet: `{"pending":[{"key","record"}]}`.
/// The config store cannot list keys, so this is how the next rotation finds them.
fn pending_key(table: &str) -> String {
    format!("backup-drop-pending:{table}")
}

async fn put_value(
    config: &dyn dse_core::traits::ConfigStore,
    key: &str,
    value: serde_json::Value,
) -> Result<()> {
    let previous = config.get(key).await?;
    config.put(key, previous.map(|e| e.version), value).await?;
    Ok(())
}

/// Rewrite the pending list: drop entries whose key is in `done`, append `add`.
async fn update_pending(
    config: &dyn dse_core::traits::ConfigStore,
    table: &str,
    done: &[String],
    add: Vec<serde_json::Value>,
) -> Result<()> {
    let key = pending_key(table);
    let previous = config.get(&key).await?;
    let mut pending: Vec<serde_json::Value> = previous
        .as_ref()
        .and_then(|e| e.value["pending"].as_array().cloned())
        .unwrap_or_default();
    pending.retain(|p| {
        !p["key"]
            .as_str()
            .is_some_and(|k| done.iter().any(|d| d == k))
    });
    pending.extend(add);
    config
        .put(
            &key,
            previous.map(|e| e.version),
            serde_json::json!({ "pending": pending }),
        )
        .await?;
    Ok(())
}

/// Settle drop intents left without a receipt by an interrupted rotation: record the
/// receipt when the backup is gone, drop it first when it is still the planned expired
/// backup. Only tables named in an intent are ever considered.
async fn reconcile_pending_drops(
    admin: &dyn crate::context::SinkAdmin,
    config: &dyn dse_core::traits::ConfigStore,
    table: &str,
) -> Result<()> {
    let Some(entry) = config.get(&pending_key(table)).await? else {
        return Ok(());
    };
    let pending = entry.value["pending"]
        .as_array()
        .cloned()
        .unwrap_or_default();
    if pending.is_empty() {
        return Ok(());
    }
    let mut done = Vec::new();
    for p in pending {
        let (Some(key), Ok(record)) = (
            p["key"].as_str(),
            serde_json::from_value::<dse_sink_doris::swap::BackupDrop>(p["record"].clone()),
        ) else {
            tracing::warn!(table, entry = %p, "ignoring malformed backup drop intent");
            continue;
        };
        let reconciled = match admin.reconcile_backup_drop(&record).await? {
            dse_sink_doris::swap::ReconcileOutcome::Gone => "gone",
            dse_sink_doris::swap::ReconcileOutcome::Dropped => "dropped",
            dse_sink_doris::swap::ReconcileOutcome::Kept => {
                tracing::warn!(table, archive = %record.archive, "backup drop intent still pending: backup not expired");
                continue;
            }
        };
        tracing::warn!(table, archive = %record.archive, reconciled, "backup drop receipt reconciled");
        put_value(
            config,
            key,
            serde_json::json!({"status":"completed","record":record,"reconciled":reconciled}),
        )
        .await?;
        done.push(key.to_string());
    }
    update_pending(config, table, &done, Vec::new()).await
}

/// Persist intent before destructive IO, then persist receipts. An interrupted operation
/// leaves durable planned records (listed under [`pending_key`]); the next rotation for the
/// table reconciles them first.
pub(crate) async fn rotate_backups(
    admin: &dyn crate::context::SinkAdmin,
    config: &dyn dse_core::traits::ConfigStore,
    table: &str,
    job_id: u64,
) -> Result<()> {
    reconcile_pending_drops(admin, config, table).await?;
    let rotation = admin.plan_backup_rotation(table).await?;
    execute_audited(admin, config, table, job_id, &rotation)
        .await
        .map(|_| ())
}

/// Drops at most this many expired backups of one table per automatic expiry pass.
pub const EXPIRY_MAX_DROPS: usize = 4;

/// Automatic backup expiry (GO-03): drop the expired backups of `table` (Shadow and archives,
/// at most [`EXPIRY_MAX_DROPS`]) with the same durable intent and receipt records as the
/// rotation before a DataInit. Never archives, never touches an unexpired backup. The caller
/// holds the table maintenance lease. Returns the drops made.
pub async fn expire_backups(
    admin: &dyn crate::context::SinkAdmin,
    config: &dyn dse_core::traits::ConfigStore,
    table: &str,
    pass_id: u64,
) -> Result<Vec<dse_sink_doris::swap::BackupDrop>> {
    reconcile_pending_drops(admin, config, table).await?;
    let plan = admin.plan_backup_expiry(table, EXPIRY_MAX_DROPS).await?;
    if plan.drops.is_empty() {
        return Ok(Vec::new());
    }
    execute_audited(admin, config, table, pass_id, &plan).await
}

async fn execute_audited(
    admin: &dyn crate::context::SinkAdmin,
    config: &dyn dse_core::traits::ConfigStore,
    table: &str,
    job_id: u64,
    rotation: &dse_sink_doris::swap::BackupRotation,
) -> Result<Vec<dse_sink_doris::swap::BackupDrop>> {
    if !rotation.drops.is_empty() {
        // The list first: a crash after it but before a record leaves an entry that
        // still carries its own record.
        let add = rotation
            .drops
            .iter()
            .map(|r| serde_json::json!({"key": drop_key(job_id, table, &r.archive), "record": r}))
            .collect();
        update_pending(config, table, &[], add).await?;
        for record in &rotation.drops {
            put_value(
                config,
                &drop_key(job_id, table, &record.archive),
                serde_json::json!({"status":"planned","record":record}),
            )
            .await?;
        }
    }
    let dropped = admin.execute_backup_rotation(rotation).await?;
    let mut done = Vec::new();
    for record in &dropped {
        let key = drop_key(job_id, table, &record.archive);
        put_value(
            config,
            &key,
            serde_json::json!({"status":"completed","record":record}),
        )
        .await?;
        done.push(key);
    }
    if !done.is_empty() {
        update_pending(config, table, &done, Vec::new()).await?;
    }
    Ok(dropped)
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
    lease: &EnumeratorLease,
) -> Result<DataInitOutcome> {
    let table = entry.ddl.binding.schema.table.as_str();
    let schema = entry.schema();
    let time_mode = schema.is_time_mode();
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
    let snapshot_seq = schema.snapshot_seq(epoch)?;
    let snapshot_rows = write_snapshot(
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
    // The shadow holds only the snapshot so far: refuse to go on (and later swap) if it is
    // short of what was written, or empty over a populated live table.
    let shadow_shortfall_rows = dse_engine::check_shadow_count(
        table,
        job_id,
        swap.as_ref(),
        dse_engine::ShadowExpectation::Snapshot {
            written: snapshot_rows,
        },
    )
    .await?
    .shortfall_rows;
    // Catch-up target. Serial: the snapshot's MAX(SERIAL_ID). Time capture: the source clock
    // (native micros) once the snapshot is read, plus one sweep started after it, so changes
    // committed before the snapshot ended are logged (late commits included) before the swap.
    let (snapshot_max, time_target) = if time_mode {
        let probe = source.time_probe(table).await?;
        (
            0,
            Some((
                probe.db_now_micros,
                i64::try_from(ctx.now_ms()).unwrap_or(i64::MAX),
            )),
        )
    } else {
        (source.max_serial_id(table).await?.unwrap_or(0), None)
    };

    // 3. Catch up. The owner may hand the lease over briefly (an operation restarting the
    // stream, a takeover): only a stream gone for two lease periods fails the DataInit.
    let deadline = tokio::time::Instant::now() + ctx.settings.catchup_timeout;
    let mut owner_gone_since: Option<tokio::time::Instant> = None;
    loop {
        dse_core::check_cancelled(&format!("DataInit of {table} during catch-up"))?;
        let cp = same_epoch(ctx, table, epoch).await?;
        let caught_up = match time_target {
            Some((native, at_ms)) => match &cp.time_capture {
                Some(st) if st.is_paused() => {
                    let code = st.paused_reason.as_ref().map_or("unknown", |r| r.code());
                    return Err(Error::InvalidInput(format!(
                        "DataInit of {table}: time capture is paused ({code}); rebaseline first"
                    )));
                }
                Some(st) => {
                    cp.rewind_apply_barrier.is_none()
                        && st.hw_ts_micros >= native
                        && st.last_sweep_ms.is_some_and(|m| m >= at_ms)
                }
                None => false,
            },
            None => {
                let logged = log.max_serial_for_epoch(table, epoch).await?;
                cp.rewind_apply_barrier.is_none() && cp.hw.max(logged) >= snapshot_max
            }
        };
        if caught_up {
            break;
        }
        let now = tokio::time::Instant::now();
        if now >= deadline {
            return Err(Error::Backend(match time_target {
                Some((native, _)) => format!(
                    "DataInit of {table}: the time-capture stream did not reach {native} (native \
                     micros) and sweep once in time"
                ),
                None => format!(
                    "DataInit of {table}: the stream did not reach serial {snapshot_max} in time"
                ),
            }));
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
        min_serial_exclusive: serial_filter(time_mode, p),
        job_id,
        key_bucket: None,
    };
    let latest = log.max_batch_id(table).await?;
    if latest > 0 {
        applier.apply_log_to_raw(&shadow(latest)).await?;
    }
    // 4. Swap under the exclusive gate. Last safe points: before the gate and once it is
    // held; from the swap on a cancel waits and the job completes.
    let cancel = dse_core::CancelToken::current();
    cancel.check(&format!("DataInit of {table} before the swap"))?;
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
        cancel.check(&format!("DataInit of {table} before the swap"))?;
        lease.renew_now().await?;
        let cp = same_epoch(ctx, table, epoch).await?;
        let latest = log.max_batch_id(table).await?;
        if latest > 0 {
            applier.apply_log_to_raw(&shadow(latest)).await?;
        }
        // The gate is closed: the saved `applied_batch_id` is at most what Live (the backup
        // after the swap) holds.
        let restore = match crate::restore::log_point(ctx, entry, &cp, latest).await {
            Ok(p) => Some(p),
            Err(e) => {
                tracing::warn!(table, error = %e, "restore point not recorded: a later RestoreBackup of this swap will be refused");
                None
            }
        };
        lease.renew_now().await?;
        permit.guard().check()?;
        let resume = CdcResume {
            epoch,
            p,
            swap_source_ms: source.current_time_ms(),
            time_mode,
            restore,
        };
        // Point of no return: from the swap on a later error (step 5, markers) is retried so
        // swap recovery finishes the job; it is never turned into a cancel.
        cancel.seal();
        crate::swap_receipt::ReceiptSwap::new(
            Arc::clone(swap),
            Arc::clone(ctx.control.config()),
            Arc::clone(&ctx.clock),
            job_id,
            retention,
        )
        .with_resume(serde_json::to_value(&resume).map_err(|e| Error::Backend(e.to_string()))?)
        .swap_shadow(table)
        .await
    }
    .await;
    let _ = permit.release().await;
    let receipt = swapped?;
    let swap_ms = source.current_time_ms();
    let retention_deadline =
        crate::swap_receipt::recorded_retention(ctx.control.config().as_ref(), table, job_id)
            .await?;

    // 5. Re-apply the recent log to the new Live.
    let rewind_batches = rewind_live(
        ctx,
        table,
        epoch,
        serial_filter(time_mode, p),
        swap_ms,
        job_id,
    )
    .await?;
    Ok(DataInitOutcome {
        target: "cdc",
        captured_serial: (!time_mode).then_some(p),
        shadow_shortfall_rows,
        live_rows: receipt.live_rows_after_swap,
        backup_rows: receipt.backup_rows_in_shadow,
        rewind_batches,
        backup_retain_until_ms: retention_deadline,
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
    /// Hands out pieces and their steps (design 7.2, [`dse_engine::gss`]).
    gss: GssScheduler,
    /// One generator for all tasks: two generators with the same worker number could hand out
    /// the same id within one millisecond.
    ids: SharedSnowflake,
    epoch: u32,
    seq: i128,
    job_id: u64,
    load_rows: usize,
}

/// Write `splits` to Shadow with up to `parallelism` pieces in flight, scheduled by GSS: big
/// pieces first, and a writer that runs out of pieces takes the unread tail of the largest
/// running one. Returns rows written (rows of retried attempts count once).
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
    // Cuts are an optimisation: if the source cannot say, read every split with one statement.
    let cuts = match source.split_cuts(&schema.table).await {
        Ok(c) => c,
        Err(e) => {
            tracing::warn!(table = %schema.table, error = %e, "GSS: split cuts unknown; not cutting");
            dse_engine::SplitCuts::None
        }
    };
    let mut cfg = GssConfig::for_readers(tasks, ctx.settings.batch_rows);
    cfg.cuts = ctx.settings.snapshot_gss;
    let job = Arc::new(SnapshotJob {
        ctx: ctx.clone(),
        schema: Arc::clone(schema),
        source: Arc::clone(source),
        gss: GssScheduler::new(splits, cuts.clone(), cfg),
        ids: dse_core::snowflake::shared(worker_no(&ctx.worker_id))?,
        epoch,
        seq,
        job_id,
        load_rows: load_rows(ctx),
    });
    let mut set = tokio::task::JoinSet::new();
    // Spawned writers do not inherit the job's cancel scope: pass the token in.
    let cancel = dse_core::CancelToken::current();
    for _ in 0..tasks {
        let job = Arc::clone(&job);
        let cancel = cancel.clone();
        set.spawn(dse_source_oracle::inherit(async move {
            let mut rows = 0u64;
            loop {
                // Safe point: between pieces (a piece is written to its end).
                cancel.check(&format!(
                    "DataInit snapshot of {} between splits",
                    job.schema.table
                ))?;
                let Some(piece) = job.gss.acquire() else {
                    break;
                };
                match write_piece(&job, &piece, &cancel).await {
                    Ok(n) => {
                        job.gss.finish(piece.id);
                        rows += n;
                    }
                    Err(e) => {
                        job.gss.release(piece.id);
                        return Err(e);
                    }
                }
            }
            Ok::<u64, Error>(rows)
        }));
    }
    let mut total = 0u64;
    while let Some(joined) = set.join_next().await {
        // An error drops the set, which aborts the other writers; the DataInit fails and the
        // shadow is prepared afresh by the next attempt.
        total += joined.map_err(|e| Error::Backend(format!("snapshot writer: {e}")))??;
    }
    let stats = job.gss.stats();
    tracing::info!(
        table = %schema.table,
        job_id,
        rows = total,
        pieces = stats.pieces,
        subdivisions = stats.subdivisions,
        statements = stats.steps,
        ?cuts,
        "DataInit snapshot written"
    );
    Ok(total)
}

/// One piece with retries. Every attempt re-reads the piece from its lower end (up to its
/// current upper end) with exponential jittered backoff between retries.
/// No retry once the job is cancelled: the piece's error ends the job (as cancelled).
async fn write_piece(
    job: &SnapshotJob,
    piece: &GssLease,
    cancel: &dse_core::CancelToken,
) -> Result<u64> {
    let mut attempt = 1;
    let mut backoff = crate::stream::RetryBackoff::new(
        &format!("{}:split-{}", job.schema.table, piece.id),
        job.ctx.settings.poll_interval,
    );
    loop {
        match write_piece_attempt(job, piece.id, attempt).await {
            Ok(rows) => return Ok(rows),
            Err(e)
                if attempt < SPLIT_ATTEMPTS
                    && !matches!(e, Error::Conflict | Error::Cancelled(_))
                    && !cancel.stops_job() =>
            {
                let delay = backoff.next_for(&e);
                tracing::warn!(
                    table = %job.schema.table,
                    split = piece.id,
                    attempt,
                    delay_ms = delay.as_millis() as u64,
                    error = %e,
                    "DataInit snapshot split failed; retrying it from the start"
                );
                job.gss.restart(piece.id);
                tokio::time::sleep(delay).await;
                attempt += 1;
            }
            Err(e) => return Err(e),
        }
    }
}

/// Read the piece step by step (each step one statement, read to its end by a fresh reader)
/// and load it in Stream Loads of at most `load_rows` rows.
async fn write_piece_attempt(job: &SnapshotJob, piece: u64, attempt: u32) -> Result<u64> {
    let mut parts: Vec<RecordBatch> = Vec::new();
    let mut buffered = 0usize;
    let mut chunk = 0u32;
    let mut written = 0u64;
    let mut last: Option<Split> = None;
    while let Some(step) = job.gss.next_step(piece) {
        let mut reader = job.source.open_reader();
        while let Some(b) = reader.read(&step).await? {
            if b.num_rows() == 0 {
                continue;
            }
            buffered += b.num_rows();
            parts.push(raw_batch(job, &step, &b)?);
            if buffered >= job.load_rows {
                written += load(job, &step, attempt, chunk, std::mem::take(&mut parts)).await?;
                buffered = 0;
                chunk += 1;
            }
        }
        last = Some(step);
    }
    if let (true, Some(step)) = (buffered > 0, last.as_ref()) {
        written += load(job, step, attempt, chunk, parts).await?;
    }
    Ok(written)
}

/// Source batch -> raw layout with the snapshot sequence and fresh write ids.
fn raw_batch(job: &SnapshotJob, split: &Split, b: &RecordBatch) -> Result<RecordBatch> {
    let n = b.num_rows();
    let now_ms = job.ctx.now_ms();
    let write_ids: Vec<u64> = job.ids.next_n(now_ms, n)?;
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
        async fn plan_backup_expiry(&self, table: &str, max: usize) -> Result<BackupRotation> {
            assert_eq!(max, EXPIRY_MAX_DROPS);
            self.plan_backup_rotation(table).await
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
    /// GO-03: the automatic expiry audits each drop before it (fail-closed) and completes it.
    #[tokio::test]
    async fn automatic_expiry_audits_every_drop() {
        for fail in [false, true] {
            let config = Arc::new(Local::new(Arc::new(WallClock)));
            let admin = Admin {
                config: config.clone(),
                fail,
            };
            let result = expire_backups(&admin, config.as_ref(), "lot", 7).await;
            assert_eq!(result.as_ref().map(Vec::len).ok(), (!fail).then_some(1));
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

#[cfg(test)]
mod backup_reconcile_tests {
    use super::*;
    use crate::{SinkAdmin, WallClock};
    use dse_coord_local::Local;
    use dse_core::meta_columns::MetaColumnNames;
    use dse_core::traits::ConfigStore;
    use dse_engine::traits::BackupRetention;
    use dse_sink_doris::ddl::TableDdl;
    use dse_sink_doris::swap::{
        BackupDrop, BackupRotation, ReconcileAction, ReconcileOutcome, backup_comment,
        reconcile_action,
    };
    use std::collections::BTreeMap;
    use std::sync::Mutex;

    const NOW: u64 = 1_000;

    /// Doris stand-in: backup tables by name with their retention deadline.
    #[derive(Default)]
    struct Archives {
        tables: Mutex<BTreeMap<String, u64>>,
        plan: Mutex<bool>,
        fail_after: Mutex<Option<usize>>,
        reconciled: Mutex<Vec<String>>,
    }
    #[async_trait::async_trait]
    impl SinkAdmin for Archives {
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
            let drops = if *self.plan.lock().unwrap() {
                self.tables
                    .lock()
                    .unwrap()
                    .iter()
                    .filter(|(_, e)| **e <= NOW)
                    .map(|(n, e)| BackupDrop {
                        table: table.into(),
                        archive: n.clone(),
                        expiry_ms: *e,
                        reason: "retention expired".into(),
                    })
                    .collect()
            } else {
                Vec::new()
            };
            Ok(BackupRotation {
                table: table.into(),
                drops,
                ..Default::default()
            })
        }
        async fn execute_backup_rotation(&self, plan: &BackupRotation) -> Result<Vec<BackupDrop>> {
            let mut dropped = Vec::new();
            for record in &plan.drops {
                if self
                    .fail_after
                    .lock()
                    .unwrap()
                    .is_some_and(|n| dropped.len() == n)
                {
                    return Err(Error::Backend("crash during drop".into()));
                }
                self.tables.lock().unwrap().remove(&record.archive);
                dropped.push(record.clone());
            }
            Ok(dropped)
        }
        async fn reconcile_backup_drop(&self, record: &BackupDrop) -> Result<ReconcileOutcome> {
            self.reconciled.lock().unwrap().push(record.archive.clone());
            let comment = self.tables.lock().unwrap().get(&record.archive).map(|e| {
                backup_comment(&BackupRetention {
                    table: "lot".into(),
                    swapped_at_ms: 0,
                    retain_until_ms: *e,
                })
            });
            Ok(
                match reconcile_action(comment.as_deref(), "lot", record, NOW) {
                    ReconcileAction::Gone => ReconcileOutcome::Gone,
                    ReconcileAction::Keep => ReconcileOutcome::Kept,
                    ReconcileAction::Drop => {
                        self.tables.lock().unwrap().remove(&record.archive);
                        ReconcileOutcome::Dropped
                    }
                },
            )
        }
    }

    async fn status(config: &Local, archive: &str) -> (String, Option<String>) {
        let e = config
            .get(&format!("backup-drop:7:lot:{archive}"))
            .await
            .unwrap()
            .unwrap();
        (
            e.value["status"].as_str().unwrap().to_string(),
            e.value["reconciled"].as_str().map(str::to_string),
        )
    }

    #[tokio::test]
    async fn interrupted_drops_are_reconciled_on_the_next_rotation() {
        let config = Local::new(Arc::new(WallClock));
        let admin = Archives::default();
        admin.tables.lock().unwrap().extend([
            ("lot__backup_a1".to_string(), 1),
            ("lot__backup_a2".to_string(), 2),
            ("lot__backup_a3".to_string(), 3),
            ("lot__shadow".to_string(), 4),
        ]);
        *admin.plan.lock().unwrap() = true;
        *admin.fail_after.lock().unwrap() = Some(1);
        // Crash after the first DROP: four intents, no receipts.
        assert!(rotate_backups(&admin, &config, "lot", 7).await.is_err());
        for a in [
            "lot__backup_a1",
            "lot__backup_a2",
            "lot__backup_a3",
            "lot__shadow",
        ] {
            assert_eq!(status(&config, a).await, ("planned".into(), None), "{a}");
        }

        // Meanwhile: a2 is dropped by hand, the shadow name is reused by a newer
        // unexpired backup, and an expired backup appears that no intent mentions.
        let mut t = admin.tables.lock().unwrap().clone();
        t.remove("lot__backup_a2");
        t.insert("lot__shadow".into(), 5_000);
        t.insert("lot__backup_stray".into(), 1);
        *admin.tables.lock().unwrap() = t;
        *admin.plan.lock().unwrap() = false;
        *admin.fail_after.lock().unwrap() = None;

        rotate_backups(&admin, &config, "lot", 8).await.unwrap();
        assert_eq!(
            status(&config, "lot__backup_a1").await,
            ("completed".into(), Some("gone".into()))
        );
        assert_eq!(
            status(&config, "lot__backup_a2").await,
            ("completed".into(), Some("gone".into()))
        );
        assert_eq!(
            status(&config, "lot__backup_a3").await,
            ("completed".into(), Some("dropped".into()))
        );
        assert_eq!(
            status(&config, "lot__shadow").await,
            ("completed".into(), Some("gone".into()))
        );
        let left = admin.tables.lock().unwrap().clone();
        assert_eq!(
            left.into_iter().collect::<Vec<_>>(),
            vec![
                ("lot__backup_stray".to_string(), 1),
                ("lot__shadow".to_string(), 5_000)
            ],
            "only the planned expired backup is dropped"
        );

        // Receipts are final: the next rotation has nothing to reconcile.
        let before = admin.reconciled.lock().unwrap().len();
        rotate_backups(&admin, &config, "lot", 9).await.unwrap();
        assert_eq!(admin.reconciled.lock().unwrap().len(), before);
    }
}

#[cfg(test)]
mod split_retry_backoff_tests {
    use super::*;
    use crate::{PipelineSettings, SinkAdmin, Sinks, Stores, WallClock};
    use dse_coord_local::Clock;
    use dse_core::meta_columns::MetaColumnNames;
    use dse_core::traits::{SecretProvider, Source, SourceCapabilities};
    use dse_core::{Split, SplitPayload};
    use dse_engine::testkit::lot_schema;
    use dse_engine::{FakeDoris, MemoryNotifier};
    use dse_sink_doris::ddl::TableDdl;
    use dse_sink_doris::swap::{BackupDrop, BackupRotation};
    use std::sync::Mutex;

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

    struct FailingSource {
        attempt_times: Arc<Mutex<Vec<tokio::time::Instant>>>,
    }

    struct FailingReader {
        attempt_times: Arc<Mutex<Vec<tokio::time::Instant>>>,
    }

    #[async_trait::async_trait]
    impl Source for FailingReader {
        fn capabilities(&self) -> SourceCapabilities {
            SourceCapabilities::default()
        }
        async fn read(&mut self, _: &Split) -> Result<Option<RecordBatch>> {
            self.attempt_times
                .lock()
                .unwrap()
                .push(tokio::time::Instant::now());
            Err(Error::Backend("transient oracle error".into()))
        }
    }

    #[async_trait::async_trait]
    impl EngineSource for FailingSource {
        fn source_name(&self) -> &str {
            "SRC"
        }
        fn open_reader(&self) -> Box<dyn Source> {
            Box::new(FailingReader {
                attempt_times: Arc::clone(&self.attempt_times),
            })
        }
        async fn read_split_all(&self, _: &Split) -> Result<Vec<RecordBatch>> {
            unreachable!()
        }
        async fn plan_snapshot_splits(&self, _: u64, _: &str, _: usize) -> Result<Vec<Split>> {
            unreachable!()
        }
        async fn max_serial_id(&self, _: &str) -> Result<Option<u64>> {
            Ok(Some(0))
        }
        async fn max_watermark(&self, _: &str) -> Result<Option<i64>> {
            Ok(None)
        }
        async fn binary_search_serial_by_time(&self, _: &str, _: i64) -> Result<Option<u64>> {
            Ok(None)
        }
        async fn reconcile_cdc_distinct_count(&self, _: &str, _: u64, _: u64) -> Result<u64> {
            Ok(0)
        }
        fn current_time_ms(&self) -> i64 {
            0
        }
    }

    #[tokio::test(start_paused = true)]
    async fn datainit_split_retry_uses_exponential_jittered_backoff() {
        let clock: Arc<dyn Clock> = Arc::new(WallClock);
        let doris = Arc::new(FakeDoris::default());
        let times_a = Arc::new(Mutex::new(Vec::new()));
        let source_a: Arc<dyn EngineSource> = Arc::new(FailingSource {
            attempt_times: Arc::clone(&times_a),
        });
        let settings = PipelineSettings {
            poll_interval: Duration::from_millis(500),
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
        ctx.add_source(Arc::clone(&source_a)).unwrap();
        let schema = lot_schema("lot");
        let split_1 = Split {
            id: 1,
            job_id: 99,
            table: "lot".into(),
            partition: None,
            payload: SplitPayload::Serial {
                lower: Some(0),
                upper: Some(10),
            },
            estimated_rows: None,
        };
        let split_2 = Split {
            id: 2,
            ..split_1.clone()
        };
        let split_3 = Split {
            id: 3,
            ..split_1.clone()
        };
        let job = SnapshotJob {
            ctx,
            schema,
            source: source_a,
            gss: GssScheduler::new(
                vec![split_1, split_2, split_3],
                dse_engine::SplitCuts::None,
                GssConfig::for_readers(1, 100),
            ),
            ids: dse_core::snowflake::shared(1).unwrap(),
            epoch: 1,
            seq: 1,
            job_id: 99,
            load_rows: 100,
        };
        let piece_1 = job.gss.acquire().unwrap();
        let piece_2 = job.gss.acquire().unwrap();
        assert_eq!((piece_1.id, piece_2.id), (1, 2));

        let none = dse_core::CancelToken::none();
        let err = write_piece(&job, &piece_1, &none).await.unwrap_err();
        assert!(err.to_string().contains("transient oracle error"));
        let ts1 = times_a.lock().unwrap().clone();
        assert_eq!(ts1.len(), SPLIT_ATTEMPTS as usize);
        let d1 = ts1[1].duration_since(ts1[0]);
        let d2 = ts1[2].duration_since(ts1[1]);
        assert!(
            d2 > d1,
            "second retry delay ({d2:?}) must exceed first ({d1:?})"
        );
        assert!(
            d1 >= Duration::from_millis(375) && d1 <= Duration::from_millis(625),
            "first delay out of +/-25% jitter range: {d1:?}"
        );
        assert!(
            d2 >= Duration::from_millis(750) && d2 <= Duration::from_millis(1250),
            "second delay out of +/-25% jitter range: {d2:?}"
        );

        // A sibling split gets a different jittered delay (no thundering herd).
        times_a.lock().unwrap().clear();
        let _ = write_piece(&job, &piece_2, &none).await.unwrap_err();
        let ts2 = times_a.lock().unwrap().clone();
        let d1_sibling = ts2[1].duration_since(ts2[0]);
        assert_ne!(d1, d1_sibling, "sibling splits should jitter independently");

        // Review rv-jobs #6: once the job is cancelled a failed piece is not retried (no more
        // Oracle reads or backoff): one attempt, then its error ends the job.
        times_a.lock().unwrap().clear();
        let cancelled = dse_core::CancelToken::new();
        cancelled.cancel("operator");
        let piece_3 = job.gss.acquire().unwrap();
        let _ = write_piece(&job, &piece_3, &cancelled).await.unwrap_err();
        assert_eq!(times_a.lock().unwrap().len(), 1, "retried after the cancel");
    }
}
