//! RestoreBackup: put the backup a DataInit or Full swapped out back into `raw` (G01, GO-02).
//!
//! A manual `REPLACE WITH TABLE` back is wrong twice: it skips the write gate (an apply in
//! flight across the swap is lost, stage 0 spike 3) and the backup only holds what was applied
//! up to the original swap. The stream's `applied_batch_id` never goes back, so every batch it
//! applied to the rebuilt table after the swap would be missing from the restored one.
//!
//! **At the swap** the job records a [`RestorePoint`] in its swap receipt (`resume.restore`):
//!
//! * CDC tables: the saved checkpoint's `applied_batch_id` `B` (the saved value lags the
//!   applies, so the backup holds at least every batch `<= B`), the newest logged batch `M`,
//!   [`LogRangeStats`] of the log batches in `(B, M]`, the low watermark `L`, the time and a
//!   late-row window. Time-capture tables use the same batch coordinate; their serial is 0, so
//!   only the time and the count checks apply.
//! * Incremental tables (BatchIncr writes raw directly; there is no log to replay): the
//!   checkpoint's incremental watermark `W` before the rebuild. The watermark only moves forward,
//!   so the backup holds every row BatchIncr read up to `W`. A restore without it is refused.
//!
//! **The restore** (approval-gated job, table maintenance lease held):
//!
//! 1. The backup on `{table}__shadow` must exist, be unexpired, and match a receipt with a
//!    restore point; the epoch must not have changed since (a SwitchSource refuses).
//! 2. Purge guard: the log rows needed are those in batches `> B`. Refused when the purged
//!    batch bound is above `B + 1`, when the log rows in `(B, M]` no longer add up to the
//!    recorded count, or when a purge bound (time, or serial of the epoch) passed the earliest
//!    coordinate a needed row can have: the recorded minimum of `(B, M]`, and for rows logged
//!    after `M`, `L + 1` (serial) and the record time minus the window (time).
//! 3. Exclusive write gate: swap the backup back ([`SwapTarget::restore_backup`]), apply log
//!    batches `B + 1 ..= max_batch_id` to Live, release. Re-applying a batch the backup already
//!    holds is harmless (the raw table keeps the highest `__seq` per key). The stream resumes
//!    from its own `applied_batch_id` afterwards; anything it re-applies is idempotent too.
//!    Incremental tables: the table's enumerator lease is held from before the gate until the
//!    checkpoint's incremental watermark is set to `W - overlap`, so no round runs in between;
//!    the next rounds re-read everything changed since. BatchIncr never sees deletes, so a row
//!    deleted at the source before the rebuild comes back with the backup (as it would have
//!    stayed without the rebuild); a later Full removes it.
//!
//! The result is "backup + every later batch", the same rows the stream would have produced
//! had the swap never happened. A restore record (`restore-receipts:{table}`) is written before
//! the swap with the live comment and the restore time, so a retried job finishes the swap
//! idempotently instead of starting another one.

use crate::context::{PipelineContext, SyncMode, TableEntry};
use crate::hooks::PurgedBounds;
use crate::stream::{acquire_table_maintenance, load_checkpoint};
use crate::swap_receipt::{self, SwapRecord};
use dse_core::{Error, Result};
use dse_engine::{
    ApplyRequest, LogRangeStats, RawTarget, RestoreSwap, ShadowMarker, TableCheckpointState,
};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::time::Duration;

/// What a restore of the backup made by one swap needs (recorded at that swap).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum RestorePoint {
    /// CDC table: replay log batches `> applied_batch_id`.
    Log {
        epoch: u32,
        /// `B`: every batch up to here is in the backup.
        applied_batch_id: u64,
        /// `M`: newest batch in the log when the point was recorded.
        logged_batch_id: u64,
        /// Log rows in `(B, M]` when the point was recorded.
        range: LogRangeStats,
        /// Serial tables: every serial `<= L` was logged by `M`.
        low_watermark: u64,
        time_mode: bool,
        /// Engine clock (epoch ms) when the point was recorded.
        recorded_ms: i64,
        /// A row logged after `M` was created at most this long before `recorded_ms`.
        window_ms: u64,
    },
    /// Incremental table: BatchIncr resumes from the watermark the backup was read to.
    Incremental { incr_watermark_ms: Option<i64> },
}

impl RestorePoint {
    /// The restore point inside a swap receipt's `resume`, if one was recorded.
    pub fn of_resume(resume: &Value) -> Option<Self> {
        serde_json::from_value(resume.get("restore")?.clone()).ok()
    }

    /// Earliest `cdc_created_at` (ms) a log row needed by the restore can have.
    pub fn needed_time_ms(&self) -> Option<i64> {
        let Self::Log {
            range,
            recorded_ms,
            window_ms,
            ..
        } = self
        else {
            return None;
        };
        let late = recorded_ms.saturating_sub(i64::try_from(*window_ms).unwrap_or(i64::MAX));
        Some(range.min_created_ms.map_or(late, |m| m.min(late)))
    }

    /// Smallest serial (of the epoch) a log row needed by the restore can have.
    pub fn needed_serial(&self) -> Option<u64> {
        let Self::Log {
            range,
            low_watermark,
            time_mode: false,
            ..
        } = self
        else {
            return None;
        };
        let after = low_watermark.saturating_add(1);
        Some(range.min_serial.map_or(after, |m| m.min(after)))
    }
}

/// Late-row window of `entry`: the longest a row may be logged after it was created.
pub fn late_window(ctx: &PipelineContext, entry: &TableEntry) -> Duration {
    let mut w = ctx
        .settings
        .switch
        .for_source(&entry.source)
        .max_transaction_duration
        .max(ctx.settings.rewind_window);
    if entry.schema().is_time_mode()
        && let Ok(t) = entry.cdc_capture.time_config()
    {
        w = w.max(t.settle_window);
    }
    w
}

fn low_watermark(cp: &TableCheckpointState) -> u64 {
    cp.holes
        .iter()
        .map(|h| h.start.saturating_sub(1))
        .min()
        .unwrap_or(cp.hw)
        .min(cp.hw)
}

/// Record the restore point of a CDC table from its saved checkpoint `cp`: one aggregate
/// query on the log. `logged` is the newest batch in the log (`M`).
pub async fn log_point(
    ctx: &PipelineContext,
    entry: &TableEntry,
    cp: &TableCheckpointState,
    logged: u64,
) -> Result<RestorePoint> {
    let table = entry.ddl.binding.schema.table.as_str();
    let b = cp.applied_batch_id;
    let range = if logged > b {
        ctx.sinks
            .log
            .log_range_stats(table, b, logged, cp.epoch)
            .await?
    } else {
        LogRangeStats::default()
    };
    Ok(RestorePoint::Log {
        epoch: cp.epoch,
        applied_batch_id: b,
        logged_batch_id: logged.max(b),
        range,
        low_watermark: low_watermark(cp),
        time_mode: entry.schema().is_time_mode(),
        recorded_ms: i64::try_from(ctx.now_ms()).unwrap_or(i64::MAX),
        window_ms: u64::try_from(late_window(ctx, entry).as_millis()).unwrap_or(u64::MAX),
    })
}

/// The restore point of `entry` now (before a Full or an incremental DataInit), or `None`
/// (with a warning) when it cannot be read: the swap still runs, a restore is then refused.
pub async fn point_before_rebuild(
    ctx: &PipelineContext,
    entry: &TableEntry,
) -> Option<RestorePoint> {
    let table = entry.ddl.binding.schema.table.as_str();
    let res = async {
        let cp = load_checkpoint(ctx, table, &entry.source).await?;
        match entry.mode {
            SyncMode::Incremental { .. } => Ok(RestorePoint::Incremental {
                incr_watermark_ms: cp.incr_watermark_ms,
            }),
            SyncMode::Cdc => {
                let logged = ctx.sinks.log.max_batch_id(table).await?;
                log_point(ctx, entry, &cp, logged).await
            }
        }
    }
    .await;
    match res {
        Ok(p) => Some(p),
        Err(e) => {
            tracing::warn!(table, error = %e, "restore point not recorded: a later RestoreBackup of this swap will be refused");
            None
        }
    }
}

/// `{"restore": point}` merged into a receipt's `resume` value.
pub fn with_point(mut resume: Value, point: Option<&RestorePoint>) -> Value {
    let Some(point) = point.and_then(|p| serde_json::to_value(p).ok()) else {
        return resume;
    };
    match resume.as_object_mut() {
        Some(o) => {
            o.insert("restore".into(), point);
            resume
        }
        None => serde_json::json!({ "restore": point }),
    }
}

fn refuse(table: &str, why: impl std::fmt::Display) -> Error {
    Error::InvalidInput(format!(
        "RestoreBackup of {table} refused: {why}; rebuild with DataInit instead"
    ))
}

/// Purge-guard check of a CDC restore point (step 2 without the count, which needs the log).
pub fn check_purge_bounds(table: &str, point: &RestorePoint, bounds: &PurgedBounds) -> Result<()> {
    let RestorePoint::Log {
        applied_batch_id, ..
    } = point
    else {
        return Ok(());
    };
    if let Some(b) = bounds.log_batch_id
        && b > applied_batch_id.saturating_add(1)
    {
        return Err(refuse(
            table,
            format!(
                "log batches below {b} were purged; the restore replays from batch {}",
                applied_batch_id + 1
            ),
        ));
    }
    if let (Some(t), Some(need)) = (bounds.log_time_ms, point.needed_time_ms())
        && t > need
    {
        return Err(refuse(
            table,
            format!(
                "log rows created before {t} ms were purged; the restore needs rows from {need} ms"
            ),
        ));
    }
    if let (Some(s), Some(need)) = (bounds.cdc_serial, point.needed_serial())
        && s > need
    {
        return Err(refuse(
            table,
            format!("log serials below {s} were purged; the restore needs serial {need}"),
        ));
    }
    Ok(())
}

/// The swap receipt that made the backup now on Shadow.
fn receipt_of<'a>(records: &'a [SwapRecord], marker: &ShadowMarker) -> Option<&'a SwapRecord> {
    records
        .iter()
        .filter(|r| r.swapped_at_ms == marker.retention.swapped_at_ms)
        .find(|r| swap_receipt::swap_happened(r, Some(marker)))
}

/// Durable record of one RestoreBackup job (written before its swap).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct RestoreRecord {
    pub job_id: u64,
    pub table: String,
    pub of_swapped_at_ms: u64,
    pub restored_at_ms: u64,
    pub retention_ms: u64,
    pub live_comment: String,
    pub point: RestorePoint,
    #[serde(default)]
    pub outcome: Option<RestoreOutcome>,
}

/// Config store key of the restore records of `table`.
pub fn restore_key(table: &str) -> String {
    format!("restore-receipts:{table}")
}

/// Records kept per table.
pub const RESTORE_KEEP: usize = 8;

async fn load_record(
    ctx: &PipelineContext,
    table: &str,
    job_id: u64,
) -> Result<Option<RestoreRecord>> {
    Ok(ctx
        .control
        .config()
        .get(&restore_key(table))
        .await?
        .and_then(|e| serde_json::from_value::<Vec<RestoreRecord>>(e.value["records"].clone()).ok())
        .and_then(|v| v.into_iter().find(|r| r.job_id == job_id)))
}

async fn store_record(ctx: &PipelineContext, record: &RestoreRecord) -> Result<()> {
    let config = ctx.control.config();
    let key = restore_key(&record.table);
    let previous = config.get(&key).await?;
    let mut records: Vec<RestoreRecord> = previous
        .as_ref()
        .and_then(|e| serde_json::from_value(e.value["records"].clone()).ok())
        .unwrap_or_default();
    records.retain(|r| r.job_id != record.job_id);
    records.push(record.clone());
    let excess = records.len().saturating_sub(RESTORE_KEEP);
    let records = records.split_off(excess);
    config
        .put(
            &key,
            previous.map(|e| e.version),
            serde_json::json!({ "records": records }),
        )
        .await?;
    Ok(())
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct RestoreOutcome {
    pub of_swapped_at_ms: u64,
    pub restored_at_ms: u64,
    /// Log batches re-applied (`None` for incremental tables).
    pub replay_from: Option<u64>,
    pub replay_to: Option<u64>,
    pub rows_replayed: u64,
    pub live_rows: u64,
    /// Rows of the table swapped out, now the backup on Shadow.
    pub backup_rows: u64,
    /// Incremental tables: the watermark BatchIncr resumes from.
    pub incr_watermark_ms: Option<i64>,
}

/// Run an approved RestoreBackup of `table`.
pub async fn run_restore_backup(
    ctx: &PipelineContext,
    table: &str,
    job_id: u64,
) -> Result<RestoreOutcome> {
    let lease = acquire_table_maintenance(
        ctx.leases.clone(),
        table,
        &ctx.worker_id,
        ctx.settings.lease_ttl,
    )
    .await?;
    let res = restore_with_lease(ctx, table, job_id, &lease).await;
    let _ = lease.release().await;
    res
}

async fn plan(ctx: &PipelineContext, entry: &TableEntry, job_id: u64) -> Result<RestoreRecord> {
    let table = entry.ddl.binding.schema.table.as_str();
    let marker = ctx
        .sinks
        .swap
        .shadow_marker(table)
        .await?
        .ok_or_else(|| refuse(table, "no retained backup on its __shadow table"))?;
    let now = ctx.now_ms();
    if marker.retention.retain_until_ms <= now {
        return Err(refuse(
            table,
            format!(
                "the backup expired at {} ms and may be dropped at any time",
                marker.retention.retain_until_ms
            ),
        ));
    }
    let records = swap_receipt::all(ctx.control.config().as_ref(), table).await?;
    let point = receipt_of(&records, &marker)
        .and_then(|r| RestorePoint::of_resume(&r.resume))
        .ok_or_else(|| {
            refuse(
                table,
                format!(
                    "no restore point was recorded for the swap at {} ms (a swap by an older \
                     engine, or its receipt is gone)",
                    marker.retention.swapped_at_ms
                ),
            )
        })?;
    check_point(ctx, entry, &point).await?;
    Ok(RestoreRecord {
        job_id,
        table: table.to_string(),
        of_swapped_at_ms: marker.retention.swapped_at_ms,
        restored_at_ms: now.max(marker.retention.swapped_at_ms + 1),
        retention_ms: u64::try_from(ctx.settings.backup_retention.as_millis()).unwrap_or(u64::MAX),
        live_comment: ctx.sinks.admin.live_comment(table).await?,
        point,
        outcome: None,
    })
}

/// Steps 1 (epoch) and 2 (purge guard and log count) for `point`.
async fn check_point(
    ctx: &PipelineContext,
    entry: &TableEntry,
    point: &RestorePoint,
) -> Result<()> {
    let table = entry.ddl.binding.schema.table.as_str();
    match (point, &entry.mode) {
        (
            RestorePoint::Incremental {
                incr_watermark_ms: None,
            },
            SyncMode::Incremental { .. },
        ) => Err(refuse(
            table,
            "no incremental watermark was recorded at the swap (BatchIncr had never completed a \
             round), so the rows the backup lacks cannot be bounded",
        )),
        (RestorePoint::Incremental { .. }, SyncMode::Incremental { .. }) => Ok(()),
        (
            RestorePoint::Log {
                epoch,
                applied_batch_id,
                logged_batch_id,
                range,
                ..
            },
            SyncMode::Cdc,
        ) => {
            let cp = load_checkpoint(ctx, table, &entry.source).await?;
            if cp.epoch != *epoch {
                return Err(refuse(
                    table,
                    format!(
                        "the source epoch changed from {epoch} to {} since the swap (SwitchSource)",
                        cp.epoch
                    ),
                ));
            }
            let bounds = ctx.hooks.purge.bounds_for_epoch(table, *epoch).await?;
            check_purge_bounds(table, point, &bounds)?;
            if logged_batch_id > applied_batch_id {
                let now = ctx
                    .sinks
                    .log
                    .log_range_stats(table, *applied_batch_id, *logged_batch_id, *epoch)
                    .await?;
                if now.rows != range.rows {
                    return Err(refuse(
                        table,
                        format!(
                            "log batches {}..={logged_batch_id} held {} rows at the swap and \
                             hold {} now (purged)",
                            applied_batch_id + 1,
                            range.rows,
                            now.rows
                        ),
                    ));
                }
            }
            Ok(())
        }
        _ => Err(refuse(
            table,
            "the table's sync mode changed since the swap",
        )),
    }
}

async fn restore_with_lease(
    ctx: &PipelineContext,
    table: &str,
    job_id: u64,
    lease: &dse_engine::EnumeratorLease,
) -> Result<RestoreOutcome> {
    let entry = ctx.refresh_table(table).await?;
    let mut record = match load_record(ctx, table, job_id).await? {
        Some(r) => {
            if let Some(done) = r.outcome {
                return Ok(done);
            }
            // A retry: the swap may already have run; the swap target finishes it.
            check_point(ctx, &entry, &r.point).await?;
            r
        }
        None => {
            let r = plan(ctx, &entry, job_id).await?;
            store_record(ctx, &r).await?;
            r
        }
    };
    let swap_req = RestoreSwap {
        table: table.to_string(),
        of_swapped_at_ms: record.of_swapped_at_ms,
        restored_at_ms: record.restored_at_ms,
        retention_ms: record.retention_ms,
        live_comment: record.live_comment.clone(),
    };
    // Incremental tables: hold the table's enumerator lease from before the swap until the
    // watermark is reset, so no BatchIncr round runs between the two. It is renewed in the
    // background: the drain, the swap and its counts can outlast `lease_ttl`.
    let incr_lease = match &record.point {
        RestorePoint::Incremental { .. } => {
            let mut l = crate::stream::acquire_lease(ctx, table).await?;
            l.start_background_renewal(ctx.settings.lease_ttl / 3);
            Some(l)
        }
        RestorePoint::Log { .. } => None,
    };
    let permit = match ctx
        .write_gate
        .acquire_exclusive(
            table,
            &ctx.worker_id,
            ctx.settings.drain_timeout,
            Duration::from_millis(20),
        )
        .await
    {
        Ok(p) => p,
        Err(e) => {
            if let Some(l) = incr_lease {
                let _ = l.release().await;
            }
            return Err(e);
        }
    };
    let gated = async {
        lease.renew_now().await?;
        if let Some(l) = &incr_lease {
            // Lost (expired, taken by a round): stop before swapping.
            l.renew_now().await?;
        }
        permit.guard().check()?;
        let receipt = ctx.sinks.swap.restore_backup(&swap_req).await?;
        let mut replay = (None, None, 0u64);
        if let RestorePoint::Log {
            applied_batch_id, ..
        } = &record.point
        {
            let latest = ctx.sinks.log.max_batch_id(table).await?;
            if latest > *applied_batch_id {
                // A long replay range is applied in key buckets of at most
                // DEFAULT_APPLY_MAX_ROWS log rows each (docs/load-safety.md).
                let r = dse_engine::apply_range_capped(
                    ctx.sinks.applier.as_ref(),
                    &ApplyRequest {
                        table: table.to_string(),
                        target: RawTarget::Live,
                        batch_id_from: applied_batch_id + 1,
                        batch_id_to: latest,
                        epoch_filter: None,
                        min_serial_exclusive: None,
                        job_id,
                        key_bucket: None,
                    },
                    dse_engine::DEFAULT_APPLY_MAX_ROWS,
                    || async {
                        lease.renew_now().await?;
                        permit.guard().check()
                    },
                )
                .await?;
                replay = (Some(applied_batch_id + 1), Some(latest), r.rows_applied);
            }
        }
        permit.guard().check()?;
        Ok::<_, Error>((receipt, replay))
    }
    .await;
    let _ = permit.release().await;
    let reset = match (&gated, &record.point, &incr_lease) {
        (
            Ok(_),
            RestorePoint::Incremental {
                incr_watermark_ms: Some(w),
            },
            Some(l),
        ) => Some(reset_incr_watermark(ctx, &entry, l, *w).await),
        _ => None,
    };
    if let Some(l) = incr_lease {
        let _ = l.release().await;
    }
    let (receipt, (replay_from, replay_to, rows_replayed)) = gated?;
    let incr_watermark_ms = reset.transpose()?;
    let outcome = RestoreOutcome {
        of_swapped_at_ms: record.of_swapped_at_ms,
        restored_at_ms: record.restored_at_ms,
        replay_from,
        replay_to,
        rows_replayed,
        live_rows: receipt.live_rows_after_swap,
        backup_rows: receipt.backup_rows_in_shadow,
        incr_watermark_ms,
    };
    record.outcome = Some(outcome.clone());
    store_record(ctx, &record).await?;
    tracing::warn!(
        table,
        job_id,
        of_swapped_at_ms = outcome.of_swapped_at_ms,
        replay_from = ?outcome.replay_from,
        replay_to = ?outcome.replay_to,
        rows = outcome.rows_replayed,
        "RestoreBackup finished: backup swapped back and later batches replayed"
    );
    Ok(outcome)
}

/// The watermark a restored incremental table resumes from: the one recorded for the backup
/// minus the table's overlap. A round reads from `watermark - overlap`, so the first round
/// after the restore re-reads everything changed since `w - 2 * overlap`: a superset of what
/// the backup lacks, and re-reading a row is idempotent.
pub fn incr_restore_watermark(w: i64, overlap: Duration) -> i64 {
    w.saturating_sub(i64::try_from(overlap.as_millis()).unwrap_or(i64::MAX))
}

/// Point the checkpoint's incremental watermark at the backup's `w` minus the overlap, under
/// the table's enumerator `lease`. Returns the watermark saved.
async fn reset_incr_watermark(
    ctx: &PipelineContext,
    entry: &TableEntry,
    lease: &dse_engine::EnumeratorLease,
    w: i64,
) -> Result<i64> {
    let table = entry.ddl.binding.schema.table.as_str();
    // Still ours (no round ran since the swap): otherwise fail loudly, a retry finishes.
    lease.renew_now().await?;
    let watermark = incr_restore_watermark(w, entry.incr_overlap(&ctx.settings));
    let mut saved = load_checkpoint(ctx, table, &entry.source).await?;
    saved.incr_watermark_ms = Some(watermark);
    ctx.state
        .save_batch(&[dse_core::traits::Checkpoint {
            table: table.to_string(),
            token: lease.fencing_token(),
            state: saved.to_json()?,
        }])
        .await?;
    Ok(watermark)
}

/// Automatic backup expiry of `table` (GO-03), when no other maintenance holds the table.
/// Returns the drops made (empty when busy or nothing expired).
pub async fn expire_backups_now(
    ctx: &PipelineContext,
    table: &str,
) -> Result<Vec<dse_sink_doris::swap::BackupDrop>> {
    // The expiry lease first: a maintenance job that finds the table held waits for a pass
    // holding it instead of failing (see `acquire_table_maintenance`).
    let Some(marker) = dse_engine::EnumeratorLease::acquire_key(
        ctx.leases.clone(),
        &crate::stream::expiry_key(table),
        &ctx.worker_id,
        ctx.settings.lease_ttl,
    )
    .await?
    else {
        return Ok(Vec::new());
    };
    let lease = match crate::stream::try_table_maintenance(
        ctx.leases.clone(),
        table,
        &ctx.worker_id,
        ctx.settings.lease_ttl,
    )
    .await
    {
        Ok(l) => l,
        Err(e) => {
            let _ = marker.release().await;
            return match e {
                Error::Busy => Ok(Vec::new()),
                e => Err(e),
            };
        }
    };
    let res = crate::datainit::expire_backups(
        ctx.sinks.admin.as_ref(),
        ctx.control.config().as_ref(),
        table,
        ctx.now_ms(),
    )
    .await;
    let _ = lease.release().await;
    let _ = marker.release().await;
    let dropped = res?;
    for d in &dropped {
        tracing::warn!(
            table,
            archive = %d.archive,
            expiry_ms = d.expiry_ms,
            reason = %d.reason,
            "automatic backup expiry dropped a backup"
        );
    }
    Ok(dropped)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn point(time_mode: bool) -> RestorePoint {
        RestorePoint::Log {
            epoch: 0,
            applied_batch_id: 100,
            logged_batch_id: 120,
            range: LogRangeStats {
                rows: 7,
                min_created_ms: Some(9_000),
                min_serial: Some(40),
            },
            low_watermark: 55,
            time_mode,
            recorded_ms: 10_000,
            window_ms: 3_000,
        }
    }

    #[test]
    fn needed_coordinates_cover_rows_logged_after_the_point() {
        let p = point(false);
        assert_eq!(p.needed_time_ms(), Some(7_000));
        assert_eq!(p.needed_serial(), Some(40));
        let RestorePoint::Log { range, .. } = &mut p.clone() else {
            unreachable!()
        };
        assert_eq!(range.rows, 7);
        // Time mode: no serial coordinate.
        assert_eq!(point(true).needed_serial(), None);
        // Empty range: the low watermark and the window decide.
        let mut empty = point(false);
        if let RestorePoint::Log { range, .. } = &mut empty {
            *range = LogRangeStats::default();
        }
        assert_eq!(empty.needed_serial(), Some(56));
        assert_eq!(empty.needed_time_ms(), Some(7_000));
    }

    #[test]
    fn purge_bounds_past_the_needed_point_refuse() {
        let p = point(false);
        let ok = |b: PurgedBounds| check_purge_bounds("t", &p, &b);
        ok(PurgedBounds::default()).unwrap();
        ok(PurgedBounds {
            log_batch_id: Some(101),
            log_time_ms: Some(7_000),
            cdc_serial: Some(40),
        })
        .unwrap();
        for bad in [
            PurgedBounds {
                log_batch_id: Some(102),
                ..Default::default()
            },
            PurgedBounds {
                log_time_ms: Some(7_001),
                ..Default::default()
            },
            PurgedBounds {
                cdc_serial: Some(41),
                ..Default::default()
            },
        ] {
            let e = ok(bad).unwrap_err().to_string();
            assert!(e.contains("RestoreBackup of t refused"), "{e}");
        }
        // Time mode ignores serial bounds (its log rows carry serial 0).
        check_purge_bounds(
            "t",
            &point(true),
            &PurgedBounds {
                cdc_serial: Some(1_000),
                ..Default::default()
            },
        )
        .unwrap();
    }

    #[test]
    fn restore_point_rides_in_the_resume_value() {
        let p = point(false);
        let v = with_point(serde_json::json!({"epoch": 3}), Some(&p));
        assert_eq!(v["epoch"], 3);
        assert_eq!(RestorePoint::of_resume(&v), Some(p.clone()));
        let v = with_point(Value::Null, Some(&p));
        assert_eq!(RestorePoint::of_resume(&v), Some(p));
        assert_eq!(RestorePoint::of_resume(&Value::Null), None);
        let inc = RestorePoint::Incremental {
            incr_watermark_ms: Some(5),
        };
        let v = with_point(serde_json::json!({"watermark_ms": 1}), Some(&inc));
        assert_eq!(RestorePoint::of_resume(&v), Some(inc));
        assert_eq!(with_point(Value::Null, None), Value::Null);
    }
}
