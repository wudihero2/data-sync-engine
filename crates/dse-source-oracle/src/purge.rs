//! Oracle CDC table purge (design section 11, source side).
//!
//! Two methods:
//! - **Delete**: `DELETE ... WHERE serial < :bound AND created_at < :cutoff AND ROWNUM <= :n`,
//!   one commit per batch, until a batch deletes fewer than `n` rows.
//! - **Partition**: `ALTER TABLE ... TRUNCATE PARTITION` (or `DROP PARTITION` for
//!   interval-created partitions) with `UPDATE GLOBAL INDEXES`, for partitions whose
//!   every row is below the safe bound and older than the retention cutoff.
//!   `Auto` picks partitions when the dictionary says the CDC table is partitioned.
//!
//! **Safe bound.** Nothing at or above
//! `min(applied high watermark, lowest open hole start, low watermark of every active
//! DataInit / Replay)` is ever purged. The caller must pass all three; a missing one
//! refuses the purge with an explanation ([`PurgeGuards::safe_bound`]).
//!
//! **Approval flow.** [`OracleClient::purge_preview`] returns a serializable
//! [`PurgePlan`] (bound, cutoff, row estimate, partitions affected) without changing
//! anything. [`OracleClient::purge_execute`] runs an approved plan with freshly
//! reported guards and never goes past `min(plan bound, fresh bound)` or the plan's
//! partition list.

use crate::binds::IdentBind;
use crate::config::quote_ident;
use crate::dict::{DictResolver, DictView};
use crate::reader::OracleClient;
use crate::schema::{CdcTable, SourceSchema};
use crate::sql::{format_table_ref, time_cdc_created_lt_predicate, time_cdc_max_expr};
use crate::types::OracleColumnType;
use crate::tz::{oracle_timestamp_to_utc, utc_to_source_naive};
use chrono::{DateTime, Duration as ChronoDuration, NaiveDateTime, Utc};
use chrono_tz::Tz;
use dse_core::cdc_holes::Tracker;
use dse_core::{Error, Result};
use serde::{Deserialize, Serialize};
use std::time::Duration;

/// Default rows per DELETE batch.
pub const DEFAULT_DELETE_BATCH_ROWS: u32 = 10_000;
/// Default cap on DELETE batches per purge run (the next run continues).
pub const DEFAULT_MAX_DELETE_BATCHES: u32 = 500;
/// Default pause between consecutive DELETE batches to throttle Oracle redo/undo pressure.
pub const DEFAULT_DELETE_BATCH_PAUSE: Duration = Duration::from_millis(100);

fn default_delete_batch_pause() -> Duration {
    DEFAULT_DELETE_BATCH_PAUSE
}

/// Watermarks reported by the engine. `None` means "not reported" and refuses
/// the purge; an empty list means "known to be none".
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct PurgeGuards {
    /// Highest serial id applied to the target (log) for this CDC table.
    pub applied_high_watermark: Option<u64>,
    /// Start of every open hole in the CDC hole tracker (`Some(vec![])` = no holes).
    pub open_hole_starts: Option<Vec<u64>>,
    /// Low watermark (lowest serial still needed) of every active DataInit or
    /// Replay on this table (`Some(vec![])` = none active).
    pub active_job_low_watermarks: Option<Vec<u64>>,
}

/// Which guard set the safe bound.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum BoundLimit {
    AppliedHighWatermark,
    OpenHole,
    ActiveJob,
}

/// Exclusive upper bound: only serial ids `< bound` may be purged.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct SafeBound {
    pub bound: u64,
    pub limited_by: BoundLimit,
}

impl PurgeGuards {
    /// Guards from a hole tracker (applied high watermark and open holes);
    /// active job low watermarks still have to be filled in.
    pub fn from_tracker(tracker: &Tracker) -> Self {
        Self {
            applied_high_watermark: Some(tracker.high_watermark()),
            open_hole_starts: Some(tracker.holes().keys().copied().collect()),
            active_job_low_watermarks: None,
        }
    }

    /// `min(applied hw, lowest hole start, lowest active job low watermark)`.
    pub fn safe_bound(&self) -> Result<SafeBound> {
        let mut missing = Vec::new();
        if self.applied_high_watermark.is_none() {
            missing.push("the applied high watermark");
        }
        if self.open_hole_starts.is_none() {
            missing.push("the open CDC holes (pass an empty list when there are none)");
        }
        if self.active_job_low_watermarks.is_none() {
            missing.push(
                "the low watermarks of active DataInit / Replay jobs (pass an empty list when none run)",
            );
        }
        if !missing.is_empty() {
            return Err(Error::InvalidInput(format!(
                "purge refused: missing {}; without them a purge could delete changes \
                 that are not applied yet or that a running job still needs",
                missing.join(", ")
            )));
        }
        let mut best = SafeBound {
            bound: self.applied_high_watermark.unwrap_or(0),
            limited_by: BoundLimit::AppliedHighWatermark,
        };
        let candidates = self
            .open_hole_starts
            .iter()
            .flatten()
            .map(|h| (*h, BoundLimit::OpenHole))
            .chain(
                self.active_job_low_watermarks
                    .iter()
                    .flatten()
                    .map(|w| (*w, BoundLimit::ActiveJob)),
            );
        for (v, why) in candidates {
            if v < best.bound {
                best = SafeBound {
                    bound: v,
                    limited_by: why,
                };
            }
        }
        Ok(best)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum PurgeMethod {
    /// Partition purge when the CDC table is partitioned, else delete.
    Auto,
    Delete,
    /// Truncate eligible partitions.
    TruncatePartition,
    /// Drop eligible interval partitions; range-section partitions (which Oracle
    /// cannot always drop) are truncated instead.
    DropPartition,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PurgeRequest {
    pub method: PurgeMethod,
    /// Keep changes newer than this (by the CDC created-at column).
    pub retention: Duration,
    pub delete_batch_rows: u32,
    /// Stop after this many DELETE batches (the next run continues).
    pub max_delete_batches: Option<u32>,
    /// Pause between consecutive DELETE batches to avoid saturating Oracle redo/undo.
    #[serde(default = "default_delete_batch_pause")]
    pub delete_batch_pause: Duration,
    pub guards: PurgeGuards,
}

impl PurgeRequest {
    pub fn new(method: PurgeMethod, retention: Duration, guards: PurgeGuards) -> Self {
        Self {
            method,
            retention,
            delete_batch_rows: DEFAULT_DELETE_BATCH_ROWS,
            max_delete_batches: Some(DEFAULT_MAX_DELETE_BATCHES),
            delete_batch_pause: DEFAULT_DELETE_BATCH_PAUSE,
            guards,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ResolvedMethod {
    Delete,
    Partition,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "action", rename_all = "snake_case")]
pub enum PartitionAction {
    Truncate,
    Drop,
    Skip { reason: String },
}

/// What a partition holds, as read for the preview (and re-read before execution).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PartitionStats {
    pub name: String,
    pub position: u32,
    /// Created by interval partitioning (`*_TAB_PARTITIONS.INTERVAL = 'YES'`).
    pub interval: bool,
    pub rows: u64,
    pub max_serial: Option<u64>,
    pub max_created_utc: Option<DateTime<Utc>>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PartitionPlan {
    pub stats: PartitionStats,
    pub action: PartitionAction,
}

/// Dry-run result shown for approval; pass it back to `purge_execute`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PurgePlan {
    pub owner: String,
    pub cdc_table: String,
    pub method: ResolvedMethod,
    pub requested: PurgeMethod,
    pub safe_bound: SafeBound,
    pub oracle_now_utc: DateTime<Utc>,
    /// Only changes created before this instant are purged.
    pub cutoff_utc: DateTime<Utc>,
    /// Rows that would be removed (exact count at preview time).
    pub estimated_rows: u64,
    /// Delete: number of batches at `delete_batch_rows`.
    pub estimated_batches: u64,
    pub delete_batch_rows: u32,
    pub max_delete_batches: Option<u32>,
    #[serde(default = "default_delete_batch_pause")]
    pub delete_batch_pause: Duration,
    /// Partition method: every partition with its action (skips explain why).
    pub partitions: Vec<PartitionPlan>,
}

impl PurgePlan {
    /// One-line summary for the approval screen and audit log.
    pub fn summary(&self) -> String {
        let limit = match self.safe_bound.limited_by {
            BoundLimit::AppliedHighWatermark => "applied high watermark",
            BoundLimit::OpenHole => "open CDC hole",
            BoundLimit::ActiveJob => "active DataInit/Replay",
        };
        let what = match self.method {
            ResolvedMethod::Delete => format!(
                "delete about {} rows in {} batch(es) of {}",
                self.estimated_rows, self.estimated_batches, self.delete_batch_rows
            ),
            ResolvedMethod::Partition => {
                let acted: Vec<String> = self
                    .partitions
                    .iter()
                    .filter_map(|p| match p.action {
                        PartitionAction::Truncate => Some(format!("truncate {}", p.stats.name)),
                        PartitionAction::Drop => Some(format!("drop {}", p.stats.name)),
                        PartitionAction::Skip { .. } => None,
                    })
                    .collect();
                format!(
                    "{} ({} rows); {} partition(s) kept",
                    if acted.is_empty() {
                        "no partition to purge".to_string()
                    } else {
                        acted.join(", ")
                    },
                    self.estimated_rows,
                    self.partitions.len() - acted.len()
                )
            }
        };
        format!(
            "purge {}.{}: serial < {} (limited by {limit}) and created before {}: {what}",
            self.owner,
            self.cdc_table,
            self.safe_bound.bound,
            self.cutoff_utc.to_rfc3339()
        )
    }
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct PurgeReport {
    pub rows_deleted: u64,
    pub batches: u64,
    pub truncated: Vec<String>,
    pub dropped: Vec<String>,
    /// Partitions in the plan that were not purged at execution, with the reason.
    pub skipped: Vec<(String, String)>,
    /// Bound actually used: `min(plan bound, fresh bound)`.
    pub bound: u64,
}

/// Decide what to do with one partition.
pub fn decide_partition(
    stats: &PartitionStats,
    bound: u64,
    cutoff_utc: DateTime<Utc>,
    method: PurgeMethod,
) -> PartitionAction {
    if stats.rows == 0 {
        return PartitionAction::Skip {
            reason: "empty".into(),
        };
    }
    match stats.max_serial {
        Some(s) if s < bound => {}
        Some(s) => {
            return PartitionAction::Skip {
                reason: format!("holds serial {s}, at or above the safe bound {bound}"),
            };
        }
        None => {
            return PartitionAction::Skip {
                reason: "no serial ids".into(),
            };
        }
    }
    match stats.max_created_utc {
        Some(t) if t < cutoff_utc => {}
        Some(t) => {
            return PartitionAction::Skip {
                reason: format!(
                    "holds changes from {} inside the retention window",
                    t.to_rfc3339()
                ),
            };
        }
        None => {
            return PartitionAction::Skip {
                reason: "no created-at values".into(),
            };
        }
    }
    if method == PurgeMethod::DropPartition && stats.interval {
        PartitionAction::Drop
    } else {
        PartitionAction::Truncate
    }
}

/// Predicate on the created-at column against bind `:{n}` (UTC instant for zoned
/// types, source wall clock otherwise).
fn created_predicate(cdc: &CdcTable, bind: usize) -> Result<String> {
    let col = quote_ident(&cdc.columns.created_at)?;
    Ok(match cdc.created_at_type {
        OracleColumnType::TimestampTz { .. } | OracleColumnType::TimestampLtz { .. } => {
            format!("SYS_EXTRACT_UTC({col}) < :{bind}")
        }
        _ => format!("{col} < :{bind}"),
    })
}

fn created_select(cdc: &CdcTable) -> Result<String> {
    let col = quote_ident(&cdc.columns.created_at)?;
    Ok(match cdc.created_at_type {
        OracleColumnType::TimestampTz { .. } | OracleColumnType::TimestampLtz { .. } => {
            format!("SYS_EXTRACT_UTC({col})")
        }
        _ => col,
    })
}

/// `DELETE ... WHERE serial < :1 AND created < :2 AND ROWNUM <= :3`.
pub fn build_delete_batch_sql(cdc: &CdcTable) -> Result<String> {
    let from = format_table_ref(&cdc.owner, &cdc.table, None)?;
    let serial = quote_ident(&cdc.columns.serial_id)?;
    Ok(format!(
        "DELETE FROM {from} WHERE {serial} < :1 AND {} AND ROWNUM <= :3",
        created_predicate(cdc, 2)?
    ))
}

/// `SELECT COUNT(*) ... WHERE serial < :1 AND created < :2`.
pub fn build_purge_count_sql(cdc: &CdcTable) -> Result<String> {
    let from = format_table_ref(&cdc.owner, &cdc.table, None)?;
    let serial = quote_ident(&cdc.columns.serial_id)?;
    Ok(format!(
        "SELECT COUNT(*) FROM {from} WHERE {serial} < :1 AND {}",
        created_predicate(cdc, 2)?
    ))
}

/// `SELECT COUNT(*), MAX(serial), MAX(created) FROM t PARTITION (p)`.
pub fn build_partition_stats_sql(cdc: &CdcTable, partition: &str) -> Result<String> {
    let from = format_table_ref(&cdc.owner, &cdc.table, Some(partition))?;
    let serial = quote_ident(&cdc.columns.serial_id)?;
    Ok(format!(
        "SELECT COUNT(*), MAX({serial}), MAX({}) FROM {from}",
        created_select(cdc)?
    ))
}

/// `LOCK TABLE t PARTITION (p) IN EXCLUSIVE MODE NOWAIT`.
pub fn build_partition_lock_sql(cdc: &CdcTable, partition: &str) -> Result<String> {
    Ok(format!(
        "LOCK TABLE {} IN EXCLUSIVE MODE NOWAIT",
        format_table_ref(&cdc.owner, &cdc.table, Some(partition))?
    ))
}

/// `ALTER TABLE t {TRUNCATE|DROP} PARTITION p UPDATE GLOBAL INDEXES`.
pub fn build_partition_ddl(cdc: &CdcTable, partition: &str, drop: bool) -> Result<String> {
    Ok(format!(
        "ALTER TABLE {} {} PARTITION {} UPDATE GLOBAL INDEXES",
        format_table_ref(&cdc.owner, &cdc.table, None)?,
        if drop { "DROP" } else { "TRUNCATE" },
        quote_ident(partition)?
    ))
}

/// Which guard set the safe created-at cutoff in time-capture purge mode.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum TimeBoundLimit {
    SettleWindow,
    ReconciledThrough,
    Retention,
}

/// Exclusive UTC-microsecond cutoff for time-mode purge:
/// only rows strictly older than `cutoff_micros` may be purged.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct TimeSafeBound {
    pub cutoff_micros: i64,
    pub limited_by: TimeBoundLimit,
}

/// Engine-reported bounds for time-mode Oracle CDC purge.
///
/// The safe cutoff is `min(hw_ts_micros_min - settle_window, reconciled_through_micros)`.
/// Never purges inside the settle window or past the reconciled-through point;
/// any missing (`None`) field refuses the purge.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct TimePurgeBound {
    /// Minimum applied `hw_ts` across all consumers, in UTC microseconds.
    pub hw_ts_micros_min: Option<i64>,
    /// Settle window duration; rows at or above `hw_ts_micros_min - settle_window`
    /// are never purged.
    pub settle_window: Option<Duration>,
    /// Exclusive UTC microseconds through which the CDC table has been reconciled.
    pub reconciled_through_micros: Option<i64>,
}

impl TimePurgeBound {
    /// Compute `min(hw_ts_micros_min - settle_window, reconciled_through_micros)`.
    pub fn safe_cutoff_utc(&self) -> Result<TimeSafeBound> {
        let mut missing = Vec::new();
        if self.hw_ts_micros_min.is_none() {
            missing.push("the minimum consumer hw_ts");
        }
        if self.settle_window.is_none() {
            missing.push("the settle_window duration");
        }
        if self.reconciled_through_micros.is_none() {
            missing.push("the reconciled_through timestamp");
        }
        if !missing.is_empty() {
            return Err(Error::InvalidInput(format!(
                "time-mode purge refused: missing {}; without them a purge could delete \
                 rows inside the settle window or not yet reconciled",
                missing.join(", ")
            )));
        }
        let hw_min = self.hw_ts_micros_min.unwrap();
        let settle = self.settle_window.unwrap();
        let reconciled = self.reconciled_through_micros.unwrap();
        let settle_micros = i64::try_from(settle.as_micros()).map_err(|_| Error::Overflow)?;
        let settled_cutoff = hw_min.checked_sub(settle_micros).ok_or(Error::Overflow)?;
        if reconciled < settled_cutoff {
            Ok(TimeSafeBound {
                cutoff_micros: reconciled,
                limited_by: TimeBoundLimit::ReconciledThrough,
            })
        } else {
            Ok(TimeSafeBound {
                cutoff_micros: settled_cutoff,
                limited_by: TimeBoundLimit::SettleWindow,
            })
        }
    }

    /// Combine [`Self::safe_cutoff_utc`] with a retention cutoff (`oracle_now_utc - retention`),
    /// returning the tighter (earlier) bound.
    pub fn effective_cutoff(&self, retention_cutoff_micros: i64) -> Result<TimeSafeBound> {
        let safe = self.safe_cutoff_utc()?;
        if retention_cutoff_micros < safe.cutoff_micros {
            Ok(TimeSafeBound {
                cutoff_micros: retention_cutoff_micros,
                limited_by: TimeBoundLimit::Retention,
            })
        } else {
            Ok(safe)
        }
    }
}

/// Request for a time-mode Oracle CDC purge preview.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TimePurgeRequest {
    pub method: PurgeMethod,
    /// Additional retention floor (`oracle_now_utc - retention`).
    pub retention: Duration,
    pub delete_batch_rows: u32,
    pub max_delete_batches: Option<u32>,
    #[serde(default = "default_delete_batch_pause")]
    pub delete_batch_pause: Duration,
    pub bound: TimePurgeBound,
}

impl TimePurgeRequest {
    pub fn new(method: PurgeMethod, retention: Duration, bound: TimePurgeBound) -> Self {
        Self {
            method,
            retention,
            delete_batch_rows: DEFAULT_DELETE_BATCH_ROWS,
            max_delete_batches: Some(DEFAULT_MAX_DELETE_BATCHES),
            delete_batch_pause: DEFAULT_DELETE_BATCH_PAUSE,
            bound,
        }
    }
}

/// Dry-run plan for time-mode Oracle CDC purge.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TimePurgePlan {
    pub owner: String,
    pub cdc_table: String,
    pub method: ResolvedMethod,
    pub requested: PurgeMethod,
    pub safe_bound: TimeSafeBound,
    pub oracle_now_utc: DateTime<Utc>,
    pub effective_cutoff_utc: DateTime<Utc>,
    pub estimated_rows: u64,
    pub estimated_batches: u64,
    pub delete_batch_rows: u32,
    pub max_delete_batches: Option<u32>,
    #[serde(default = "default_delete_batch_pause")]
    pub delete_batch_pause: Duration,
    pub partitions: Vec<PartitionPlan>,
}

impl TimePurgePlan {
    pub fn summary(&self) -> String {
        let limit = match self.safe_bound.limited_by {
            TimeBoundLimit::SettleWindow => "settle window (hw_ts - settle_window)",
            TimeBoundLimit::ReconciledThrough => "reconciled_through",
            TimeBoundLimit::Retention => "retention window",
        };
        format!(
            "time-purge {}.{}: created_at < {} (limited by {limit}), estimated {} rows",
            self.owner,
            self.cdc_table,
            self.effective_cutoff_utc.to_rfc3339(),
            self.estimated_rows
        )
    }
}

/// Execution result of a time-mode Oracle CDC purge.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct TimePurgeReport {
    pub rows_deleted: u64,
    pub batches: u64,
    pub truncated: Vec<String>,
    pub dropped: Vec<String>,
    pub skipped: Vec<(String, String)>,
    /// Effective exclusive cutoff actually used (`min(plan cutoff, fresh bound)`), UTC micros.
    pub effective_cutoff_micros: i64,
}

/// Decide what to do with one partition in time-capture mode (no `SERIAL_ID`).
pub fn decide_time_partition(
    stats: &PartitionStats,
    effective_cutoff_utc: DateTime<Utc>,
    method: PurgeMethod,
) -> PartitionAction {
    if stats.rows == 0 {
        return PartitionAction::Skip {
            reason: "empty".into(),
        };
    }
    match stats.max_created_utc {
        Some(t) if t < effective_cutoff_utc => {}
        Some(t) => {
            return PartitionAction::Skip {
                reason: format!(
                    "holds changes from {} at or after safe cutoff {}",
                    t.to_rfc3339(),
                    effective_cutoff_utc.to_rfc3339()
                ),
            };
        }
        None => {
            return PartitionAction::Skip {
                reason: "no created-at values".into(),
            };
        }
    }
    if method == PurgeMethod::DropPartition && stats.interval {
        PartitionAction::Drop
    } else {
        PartitionAction::Truncate
    }
}

/// Time-mode batched DELETE: `DELETE FROM t WHERE <created_lt_1> AND ROWNUM <= :2`.
pub fn build_time_delete_batch_sql(cdc: &CdcTable) -> Result<String> {
    let from = format_table_ref(&cdc.owner, &cdc.table, None)?;
    let pred = time_cdc_created_lt_predicate(&cdc.columns.created_at, &cdc.created_at_type, 1)?;
    Ok(format!("DELETE FROM {from} WHERE {pred} AND ROWNUM <= :2"))
}

/// Time-mode count estimate: `SELECT COUNT(*) FROM t WHERE <created_lt_1>`.
pub fn build_time_purge_count_sql(cdc: &CdcTable) -> Result<String> {
    let from = format_table_ref(&cdc.owner, &cdc.table, None)?;
    let pred = time_cdc_created_lt_predicate(&cdc.columns.created_at, &cdc.created_at_type, 1)?;
    Ok(format!("SELECT COUNT(*) FROM {from} WHERE {pred}"))
}

/// Time-mode partition stats: `SELECT COUNT(*), <max_created_expr> FROM t PARTITION (p)`.
pub fn build_time_partition_stats_sql(cdc: &CdcTable, partition: &str) -> Result<String> {
    let from = format_table_ref(&cdc.owner, &cdc.table, Some(partition))?;
    let max_expr = time_cdc_max_expr(&cdc.columns.created_at, &cdc.created_at_type)?;
    Ok(format!("SELECT COUNT(*), {max_expr} FROM {from}"))
}

fn time_partition_stats(
    conn: &crate::OracleConn<'_>,
    cdc: &CdcTable,
    tz: Tz,
    name: &str,
    position: u32,
    interval: bool,
) -> Result<PartitionStats> {
    use chrono::TimeZone;
    let sql = build_time_partition_stats_sql(cdc, name)?;
    let (rows, max_created): (i64, Option<oracle::sql_type::Timestamp>) = conn
        .query_row_as(&sql, &[])
        .map_err(backend("time partition stats"))?;
    let max_created_utc = match max_created {
        Some(ts) => {
            let naive = oracle_timestamp_to_utc(&ts, false, chrono_tz::UTC)?.0;
            Some(if cdc.created_at_type.has_explicit_tz() {
                naive
            } else {
                match tz.from_local_datetime(&naive.naive_utc()).latest() {
                    Some(d) => d.with_timezone(&Utc),
                    None => naive + ChronoDuration::hours(24),
                }
            })
        }
        None => None,
    };
    Ok(PartitionStats {
        name: name.to_string(),
        position,
        interval,
        rows: u64_of(rows)?,
        max_serial: None,
        max_created_utc,
    })
}

fn backend(ctx: &str) -> impl Fn(oracle::Error) -> Error + '_ {
    move |e| Error::Backend(format!("{ctx}: {e}"))
}

fn u64_of(v: i64) -> Result<u64> {
    u64::try_from(v).map_err(|_| Error::Overflow)
}

fn bind_cutoff(cdc: &CdcTable, cutoff_utc: DateTime<Utc>, tz: Tz) -> NaiveDateTime {
    if cdc.created_at_type.has_explicit_tz() {
        cutoff_utc.naive_utc()
    } else {
        utc_to_source_naive(cutoff_utc, tz)
    }
}

/// `(name, position, interval)` of every partition, in position order.
fn list_partitions(
    conn: &crate::OracleConn<'_>,
    resolver: &DictResolver,
    cdc: &CdcTable,
) -> Result<Vec<(String, u32, bool)>> {
    let lvl = resolver.resolve(conn, DictView::TabPartitions)?;
    let view = DictView::TabPartitions.qualified_name(lvl);
    let rows = if lvl.has_owner_column() {
        conn.query(
            &format!(
                "SELECT partition_name, partition_position, interval FROM {view} \
                 WHERE table_owner = :1 AND table_name = :2 ORDER BY partition_position"
            ),
            &[&IdentBind(&cdc.owner), &IdentBind(&cdc.table)],
        )
    } else {
        conn.query(
            &format!(
                "SELECT partition_name, partition_position, interval FROM {view} \
                 WHERE table_name = :1 ORDER BY partition_position"
            ),
            &[&IdentBind(&cdc.table)],
        )
    }
    .map_err(backend("list CDC partitions"))?;
    let mut out = Vec::new();
    for r in rows {
        let r = r.map_err(backend("fetch partition"))?;
        let name: String = r.get(0).map_err(backend("partition_name"))?;
        let pos: i64 = r.get(1).map_err(backend("partition_position"))?;
        let interval: Option<String> = r.get(2).map_err(backend("interval"))?;
        out.push((
            name,
            u32::try_from(pos).unwrap_or(0),
            interval.as_deref() == Some("YES"),
        ));
    }
    Ok(out)
}

/// Rows, max serial and max created-at (as UTC) of one partition. A source
/// wall clock in a DST overlap takes the later instant and one in a gap counts as
/// a day newer, so the retention check errs on the side of keeping data.
fn partition_stats(
    conn: &crate::OracleConn<'_>,
    cdc: &CdcTable,
    tz: Tz,
    name: &str,
    position: u32,
    interval: bool,
) -> Result<PartitionStats> {
    use chrono::TimeZone;
    let sql = build_partition_stats_sql(cdc, name)?;
    let (rows, max_serial, max_created): (i64, Option<i64>, Option<oracle::sql_type::Timestamp>) =
        conn.query_row_as(&sql, &[])
            .map_err(backend("partition stats"))?;
    let max_created_utc = match max_created {
        Some(ts) => {
            // Read the fields as a naive value first.
            let naive = oracle_timestamp_to_utc(&ts, false, chrono_tz::UTC)?.0;
            Some(if cdc.created_at_type.has_explicit_tz() {
                naive
            } else {
                match tz.from_local_datetime(&naive.naive_utc()).latest() {
                    Some(d) => d.with_timezone(&Utc),
                    None => naive + ChronoDuration::hours(24),
                }
            })
        }
        None => None,
    };
    Ok(PartitionStats {
        name: name.to_string(),
        position,
        interval,
        rows: u64_of(rows)?,
        max_serial: max_serial.map(u64_of).transpose()?,
        max_created_utc,
    })
}

/// Run bounded DELETE batches with a pause between consecutive batches.
///
/// Stops early as soon as `max_delete_batches` is reached or a batch deletes
/// fewer than `delete_batch_rows` rows. Never skips rows protected by the purge
/// guard (the guard bound is enforced by `run_batch`).
pub async fn execute_delete_batches<F, Fut>(
    delete_batch_rows: u32,
    max_delete_batches: Option<u32>,
    delete_batch_pause: Duration,
    mut run_batch: F,
) -> Result<(u64, u64)>
where
    F: FnMut() -> Fut,
    Fut: std::future::Future<Output = Result<u64>>,
{
    if delete_batch_rows == 0 {
        return Err(Error::InvalidInput(
            "delete_batch_rows must be positive".into(),
        ));
    }
    let mut batches: u64 = 0;
    let mut rows_deleted: u64 = 0;
    loop {
        if max_delete_batches.is_some_and(|m| batches >= u64::from(m)) {
            break;
        }
        // Safe point: between committed delete batches.
        dse_core::check_cancelled("Oracle CDC purge between delete batches")?;
        let n = run_batch().await?;
        batches += 1;
        rows_deleted += n;
        if n < u64::from(delete_batch_rows) {
            break;
        }
        if max_delete_batches.is_some_and(|m| batches >= u64::from(m)) {
            break;
        }
        if !delete_batch_pause.is_zero() {
            tokio::time::sleep(delete_batch_pause).await;
        }
    }
    Ok((batches, rows_deleted))
}

impl OracleClient {
    /// Dry run: compute the safe bound, cutoff and what would be purged.
    /// Changes nothing. The connection's user needs SELECT on the CDC table.
    pub async fn purge_preview(
        &self,
        source: &SourceSchema,
        req: &PurgeRequest,
    ) -> Result<PurgePlan> {
        let safe = req.guards.safe_bound()?;
        if req.delete_batch_rows == 0 {
            return Err(Error::InvalidInput(
                "delete_batch_rows must be positive".into(),
            ));
        }
        let retention = ChronoDuration::from_std(req.retention)
            .map_err(|_| Error::InvalidInput("retention out of range".into()))?;
        let cdc = source.cdc_table()?.clone();
        let tz = source.timezone;
        let conn = self.connector().checkout().await?;
        let resolver = self.dict_resolver().clone();
        let req = req.clone();
        conn.spawn(move |conn| {
            let now: oracle::sql_type::Timestamp = conn
                .query_row_as("SELECT SYSTIMESTAMP FROM DUAL", &[])
                .map_err(backend("SYSTIMESTAMP"))?;
            let now_utc = oracle_timestamp_to_utc(&now, true, tz)?.0;
            let cutoff_utc = now_utc - retention;
            let parts = list_partitions(conn, &resolver, &cdc)?;
            let method = match (req.method, parts.is_empty()) {
                (PurgeMethod::Delete, _) | (PurgeMethod::Auto, true) => ResolvedMethod::Delete,
                (PurgeMethod::Auto, false) => ResolvedMethod::Partition,
                (_, true) => {
                    return Err(Error::InvalidInput(format!(
                        "{}.{} is not partitioned; use the delete method",
                        cdc.owner, cdc.table
                    )));
                }
                (_, false) => ResolvedMethod::Partition,
            };
            let mut plan = PurgePlan {
                owner: cdc.owner.clone(),
                cdc_table: cdc.table.clone(),
                method,
                requested: req.method,
                safe_bound: safe,
                oracle_now_utc: now_utc,
                cutoff_utc,
                estimated_rows: 0,
                estimated_batches: 0,
                delete_batch_rows: req.delete_batch_rows,
                max_delete_batches: req.max_delete_batches,
                delete_batch_pause: req.delete_batch_pause,
                partitions: Vec::new(),
            };
            match method {
                ResolvedMethod::Delete => {
                    let bound = i64::try_from(safe.bound).map_err(|_| Error::Overflow)?;
                    let cutoff = bind_cutoff(&cdc, cutoff_utc, tz);
                    let n: i64 = conn
                        .query_row_as(&build_purge_count_sql(&cdc)?, &[&bound, &cutoff])
                        .map_err(backend("purge row estimate"))?;
                    plan.estimated_rows = u64_of(n)?;
                    let per = u64::from(req.delete_batch_rows);
                    plan.estimated_batches = plan.estimated_rows.div_ceil(per);
                }
                ResolvedMethod::Partition => {
                    let partition_mode = match req.method {
                        PurgeMethod::DropPartition => PurgeMethod::DropPartition,
                        _ => PurgeMethod::TruncatePartition,
                    };
                    for (name, pos, interval) in parts {
                        let stats = partition_stats(conn, &cdc, tz, &name, pos, interval)?;
                        let action =
                            decide_partition(&stats, safe.bound, cutoff_utc, partition_mode);
                        if !matches!(action, PartitionAction::Skip { .. }) {
                            plan.estimated_rows += stats.rows;
                        }
                        plan.partitions.push(PartitionPlan { stats, action });
                    }
                }
            }
            Ok(plan)
        })
        .await
        .map_err(|e| Error::Backend(format!("purge preview join error: {e}")))?
    }

    /// Execute an approved plan. `guards` must be freshly reported; the bound used
    /// is `min(plan bound, fresh bound)`. Partitions are re-checked under an
    /// exclusive partition lock right before the DDL; a busy or changed partition
    /// is skipped and reported, never forced. The connection's user needs DELETE
    /// (delete method) or ALTER on the CDC table (partition method).
    pub async fn purge_execute(
        &self,
        source: &SourceSchema,
        plan: &PurgePlan,
        guards: &PurgeGuards,
    ) -> Result<PurgeReport> {
        let fresh = guards.safe_bound()?;
        let bound = fresh.bound.min(plan.safe_bound.bound);
        let cdc = source.cdc_table()?.clone();
        if cdc.owner != plan.owner || cdc.table != plan.cdc_table {
            return Err(Error::InvalidInput(format!(
                "plan is for {}.{} but the source CDC table is {}.{}",
                plan.owner, plan.cdc_table, cdc.owner, cdc.table
            )));
        }
        let tz = source.timezone;
        let plan = plan.clone();
        match plan.method {
            ResolvedMethod::Delete => {
                let sql = build_delete_batch_sql(&cdc)?;
                let b = i64::try_from(bound).map_err(|_| Error::Overflow)?;
                let cutoff = bind_cutoff(&cdc, plan.cutoff_utc, tz);
                let limit = i64::from(plan.delete_batch_rows);
                let connector = self.connector().clone();
                let (batches, rows_deleted) = execute_delete_batches(
                    plan.delete_batch_rows,
                    plan.max_delete_batches,
                    plan.delete_batch_pause,
                    || {
                        let connector = connector.clone();
                        let sql = sql.clone();
                        async move {
                            let conn = connector.checkout().await?;
                            conn.spawn(move |conn| {
                                let mut stmt = conn
                                    .statement(&sql)
                                    .build()
                                    .map_err(backend("prepare delete"))?;
                                stmt.execute(&[&b, &cutoff, &limit])
                                    .map_err(backend("delete batch"))?;
                                let n = stmt.row_count().map_err(backend("row count"))?;
                                conn.commit().map_err(backend("commit delete batch"))?;
                                Ok(n)
                            })
                            .await
                            .map_err(|e| Error::Backend(format!("purge execute join error: {e}")))?
                        }
                    },
                )
                .await?;
                Ok(PurgeReport {
                    bound,
                    batches,
                    rows_deleted,
                    ..PurgeReport::default()
                })
            }
            ResolvedMethod::Partition => {
                let conn = self.connector().checkout().await?;
                // The blocking closure runs outside the job's cancel scope: pass the token in.
                let cancel = dse_core::CancelToken::current();
                conn.spawn(move |conn| {
                    let mut report = PurgeReport {
                        bound,
                        ..PurgeReport::default()
                    };
                    let mode = match plan.requested {
                        PurgeMethod::DropPartition => PurgeMethod::DropPartition,
                        _ => PurgeMethod::TruncatePartition,
                    };
                    for p in &plan.partitions {
                        if matches!(p.action, PartitionAction::Skip { .. }) {
                            continue;
                        }
                        // Safe point: between partition DDLs.
                        cancel.check("Oracle CDC purge between partitions")?;
                        let name = &p.stats.name;
                        if let Err(e) = conn.execute(&build_partition_lock_sql(&cdc, name)?, &[]) {
                            let _ = conn.rollback();
                            report
                                .skipped
                                .push((name.clone(), format!("could not lock partition: {e}")));
                            continue;
                        }
                        let now = partition_stats(
                            conn,
                            &cdc,
                            tz,
                            name,
                            p.stats.position,
                            p.stats.interval,
                        )?;
                        let action = decide_partition(&now, bound, plan.cutoff_utc, mode);
                        let drop = match action {
                            PartitionAction::Skip { reason } if now.rows > 0 => {
                                let _ = conn.rollback();
                                report.skipped.push((name.clone(), reason));
                                continue;
                            }
                            PartitionAction::Skip { .. } => {
                                // Emptied since the preview: nothing left to purge.
                                let _ = conn.rollback();
                                continue;
                            }
                            PartitionAction::Drop => true,
                            PartitionAction::Truncate => false,
                        };
                        // Only act as approved: a truncate plan never drops.
                        let drop = drop && p.action == PartitionAction::Drop;
                        conn.execute(&build_partition_ddl(&cdc, name, drop)?, &[])
                            .map_err(backend("partition purge DDL"))?;
                        report.rows_deleted += now.rows;
                        if drop {
                            report.dropped.push(name.clone());
                        } else {
                            report.truncated.push(name.clone());
                        }
                    }
                    Ok(report)
                })
                .await
                .map_err(|e| Error::Backend(format!("purge execute join error: {e}")))?
            }
        }
    }

    /// Dry-run preview for time-mode Oracle CDC purge (`hw_ts - settle_window`,
    /// clamped by `reconciled_through` and `retention`).
    pub async fn time_purge_preview(
        &self,
        source: &SourceSchema,
        req: &TimePurgeRequest,
    ) -> Result<TimePurgePlan> {
        let _ = req.bound.safe_cutoff_utc()?;
        if req.delete_batch_rows == 0 {
            return Err(Error::InvalidInput(
                "delete_batch_rows must be positive".into(),
            ));
        }
        let retention = ChronoDuration::from_std(req.retention)
            .map_err(|_| Error::InvalidInput("retention out of range".into()))?;
        let cdc = source.cdc_table()?.clone();
        if !cdc.is_time_mode() {
            return Err(Error::InvalidInput(format!(
                "{}.{} is in serial mode; use purge_preview",
                cdc.owner, cdc.table
            )));
        }
        let tz = source.timezone;
        let conn = self.connector().checkout().await?;
        let resolver = self.dict_resolver().clone();
        let req = req.clone();
        conn.spawn(move |conn| {
            let now: oracle::sql_type::Timestamp = conn
                .query_row_as("SELECT SYSTIMESTAMP FROM DUAL", &[])
                .map_err(backend("SYSTIMESTAMP"))?;
            let now_utc = oracle_timestamp_to_utc(&now, true, tz)?.0;
            let retention_cutoff_micros = (now_utc - retention).timestamp_micros();
            let effective = req.bound.effective_cutoff(retention_cutoff_micros)?;
            let effective_cutoff_utc = DateTime::<Utc>::from_timestamp_micros(
                effective.cutoff_micros,
            )
            .ok_or_else(|| Error::InvalidInput("effective cutoff timestamp out of range".into()))?;

            let parts = list_partitions(conn, &resolver, &cdc)?;
            let method = match (req.method, parts.is_empty()) {
                (PurgeMethod::Delete, _) | (PurgeMethod::Auto, true) => ResolvedMethod::Delete,
                (PurgeMethod::Auto, false) => ResolvedMethod::Partition,
                (_, true) => {
                    return Err(Error::InvalidInput(format!(
                        "{}.{} is not partitioned; use the delete method",
                        cdc.owner, cdc.table
                    )));
                }
                (_, false) => ResolvedMethod::Partition,
            };

            let mut plan = TimePurgePlan {
                owner: cdc.owner.clone(),
                cdc_table: cdc.table.clone(),
                method,
                requested: req.method,
                safe_bound: effective,
                oracle_now_utc: now_utc,
                effective_cutoff_utc,
                estimated_rows: 0,
                estimated_batches: 0,
                delete_batch_rows: req.delete_batch_rows,
                max_delete_batches: req.max_delete_batches,
                delete_batch_pause: req.delete_batch_pause,
                partitions: Vec::new(),
            };

            match method {
                ResolvedMethod::Delete => {
                    let cutoff = bind_cutoff(&cdc, effective_cutoff_utc, tz);
                    let n: i64 = conn
                        .query_row_as(&build_time_purge_count_sql(&cdc)?, &[&cutoff])
                        .map_err(backend("time purge row estimate"))?;
                    plan.estimated_rows = u64_of(n)?;
                    let per = u64::from(req.delete_batch_rows);
                    plan.estimated_batches = plan.estimated_rows.div_ceil(per);
                }
                ResolvedMethod::Partition => {
                    let partition_mode = match req.method {
                        PurgeMethod::DropPartition => PurgeMethod::DropPartition,
                        _ => PurgeMethod::TruncatePartition,
                    };
                    for (name, pos, interval) in parts {
                        let stats = time_partition_stats(conn, &cdc, tz, &name, pos, interval)?;
                        let action =
                            decide_time_partition(&stats, effective_cutoff_utc, partition_mode);
                        if !matches!(action, PartitionAction::Skip { .. }) {
                            plan.estimated_rows += stats.rows;
                        }
                        plan.partitions.push(PartitionPlan { stats, action });
                    }
                }
            }
            Ok(plan)
        })
        .await
        .map_err(|e| Error::Backend(format!("time purge preview join error: {e}")))?
    }

    /// Execute an approved time-mode purge plan against fresh `TimePurgeBound`,
    /// clamping to `min(plan.effective_cutoff_utc, fresh_bound)`.
    pub async fn time_purge_execute(
        &self,
        source: &SourceSchema,
        plan: &TimePurgePlan,
        fresh_bound: &TimePurgeBound,
    ) -> Result<TimePurgeReport> {
        let fresh = fresh_bound.safe_cutoff_utc()?;
        let effective_micros = fresh
            .cutoff_micros
            .min(plan.effective_cutoff_utc.timestamp_micros());
        let effective_cutoff_utc = DateTime::<Utc>::from_timestamp_micros(effective_micros)
            .ok_or_else(|| Error::InvalidInput("effective cutoff timestamp out of range".into()))?;
        let cdc = source.cdc_table()?.clone();
        if !cdc.is_time_mode() {
            return Err(Error::InvalidInput(format!(
                "{}.{} is in serial mode; use purge_execute",
                cdc.owner, cdc.table
            )));
        }
        if cdc.owner != plan.owner || cdc.table != plan.cdc_table {
            return Err(Error::InvalidInput(format!(
                "plan is for {}.{} but the source CDC table is {}.{}",
                plan.owner, plan.cdc_table, cdc.owner, cdc.table
            )));
        }
        let tz = source.timezone;
        let plan = plan.clone();

        match plan.method {
            ResolvedMethod::Delete => {
                let sql = build_time_delete_batch_sql(&cdc)?;
                let cutoff = bind_cutoff(&cdc, effective_cutoff_utc, tz);
                let limit = i64::from(plan.delete_batch_rows);
                let connector = self.connector().clone();
                let (batches, rows_deleted) = execute_delete_batches(
                    plan.delete_batch_rows,
                    plan.max_delete_batches,
                    plan.delete_batch_pause,
                    || {
                        let connector = connector.clone();
                        let sql = sql.clone();
                        async move {
                            let conn = connector.checkout().await?;
                            conn.spawn(move |conn| {
                                let mut stmt = conn
                                    .statement(&sql)
                                    .build()
                                    .map_err(backend("prepare time delete"))?;
                                stmt.execute(&[&cutoff, &limit])
                                    .map_err(backend("time delete batch"))?;
                                let n = stmt.row_count().map_err(backend("row count"))?;
                                conn.commit().map_err(backend("commit time delete batch"))?;
                                Ok(n)
                            })
                            .await
                            .map_err(|e| {
                                Error::Backend(format!("time purge execute join error: {e}"))
                            })?
                        }
                    },
                )
                .await?;
                Ok(TimePurgeReport {
                    rows_deleted,
                    batches,
                    effective_cutoff_micros: effective_micros,
                    ..TimePurgeReport::default()
                })
            }
            ResolvedMethod::Partition => {
                let conn = self.connector().checkout().await?;
                let cancel = dse_core::CancelToken::current();
                conn.spawn(move |conn| {
                    let mut report = TimePurgeReport {
                        effective_cutoff_micros: effective_micros,
                        ..TimePurgeReport::default()
                    };
                    let mode = match plan.requested {
                        PurgeMethod::DropPartition => PurgeMethod::DropPartition,
                        _ => PurgeMethod::TruncatePartition,
                    };
                    for p in &plan.partitions {
                        if matches!(p.action, PartitionAction::Skip { .. }) {
                            continue;
                        }
                        // Safe point: between partition DDLs.
                        cancel.check("Oracle CDC time purge between partitions")?;
                        let name = &p.stats.name;
                        if let Err(e) = conn.execute(&build_partition_lock_sql(&cdc, name)?, &[]) {
                            let _ = conn.rollback();
                            report
                                .skipped
                                .push((name.clone(), format!("could not lock partition: {e}")));
                            continue;
                        }
                        let now = time_partition_stats(
                            conn,
                            &cdc,
                            tz,
                            name,
                            p.stats.position,
                            p.stats.interval,
                        )?;
                        let action = decide_time_partition(&now, effective_cutoff_utc, mode);
                        let drop = match action {
                            PartitionAction::Skip { reason } if now.rows > 0 => {
                                let _ = conn.rollback();
                                report.skipped.push((name.clone(), reason));
                                continue;
                            }
                            PartitionAction::Skip { .. } => {
                                let _ = conn.rollback();
                                continue;
                            }
                            PartitionAction::Drop => true,
                            PartitionAction::Truncate => false,
                        };
                        let drop = drop && p.action == PartitionAction::Drop;
                        conn.execute(&build_partition_ddl(&cdc, name, drop)?, &[])
                            .map_err(backend("time partition purge DDL"))?;
                        report.rows_deleted += now.rows;
                        if drop {
                            report.dropped.push(name.clone());
                        } else {
                            report.truncated.push(name.clone());
                        }
                    }
                    Ok(report)
                })
                .await
                .map_err(|e| Error::Backend(format!("time purge execute join error: {e}")))?
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::schema::CdcColumnNames;

    fn guards(hw: u64, holes: &[u64], jobs: &[u64]) -> PurgeGuards {
        PurgeGuards {
            applied_high_watermark: Some(hw),
            open_hole_starts: Some(holes.to_vec()),
            active_job_low_watermarks: Some(jobs.to_vec()),
        }
    }

    #[test]
    fn safe_bound_is_minimum_of_guards() {
        assert_eq!(
            guards(100, &[], &[]).safe_bound().unwrap(),
            SafeBound {
                bound: 100,
                limited_by: BoundLimit::AppliedHighWatermark
            }
        );
        assert_eq!(
            guards(100, &[70, 40], &[90]).safe_bound().unwrap(),
            SafeBound {
                bound: 40,
                limited_by: BoundLimit::OpenHole
            }
        );
        assert_eq!(
            guards(100, &[70], &[10]).safe_bound().unwrap(),
            SafeBound {
                bound: 10,
                limited_by: BoundLimit::ActiveJob
            }
        );
        assert_eq!(guards(0, &[], &[]).safe_bound().unwrap().bound, 0);
    }

    #[test]
    fn missing_guards_refuse_with_explanation() {
        let mut g = guards(100, &[], &[]);
        g.open_hole_starts = None;
        let e = g.safe_bound().unwrap_err().to_string();
        assert!(
            e.contains("purge refused") && e.contains("open CDC holes"),
            "{e}"
        );
        let e = PurgeGuards::default().safe_bound().unwrap_err().to_string();
        assert!(
            e.contains("applied high watermark") && e.contains("DataInit"),
            "{e}"
        );
        let t = Tracker::new(5);
        let from = PurgeGuards::from_tracker(&t);
        assert_eq!(from.applied_high_watermark, Some(5));
        assert!(
            from.safe_bound().is_err(),
            "job low watermarks still required"
        );
    }

    fn stats(
        rows: u64,
        max_serial: Option<u64>,
        max_created: &str,
        interval: bool,
    ) -> PartitionStats {
        PartitionStats {
            name: "P".into(),
            position: 2,
            interval,
            rows,
            max_serial,
            max_created_utc: Some(max_created.parse().unwrap()),
        }
    }

    #[test]
    fn partition_decisions() {
        let cutoff: DateTime<Utc> = "2026-02-01T00:00:00Z".parse().unwrap();
        let old = "2026-01-05T00:00:00Z";
        assert_eq!(
            decide_partition(
                &stats(5, Some(9), old, true),
                10,
                cutoff,
                PurgeMethod::DropPartition
            ),
            PartitionAction::Drop
        );
        assert_eq!(
            decide_partition(
                &stats(5, Some(9), old, false),
                10,
                cutoff,
                PurgeMethod::DropPartition
            ),
            PartitionAction::Truncate,
            "range-section partitions are truncated"
        );
        assert_eq!(
            decide_partition(
                &stats(5, Some(9), old, true),
                10,
                cutoff,
                PurgeMethod::TruncatePartition
            ),
            PartitionAction::Truncate
        );
        let at_bound = decide_partition(
            &stats(5, Some(10), old, true),
            10,
            cutoff,
            PurgeMethod::Auto,
        );
        assert!(
            matches!(at_bound, PartitionAction::Skip { reason } if reason.contains("safe bound"))
        );
        let young = decide_partition(
            &stats(5, Some(1), "2026-02-01T00:00:00Z", true),
            10,
            cutoff,
            PurgeMethod::Auto,
        );
        assert!(matches!(young, PartitionAction::Skip { reason } if reason.contains("retention")));
        assert!(matches!(
            decide_partition(&stats(0, None, old, true), 10, cutoff, PurgeMethod::Auto),
            PartitionAction::Skip { .. }
        ));
    }

    fn cdc(created: OracleColumnType) -> CdcTable {
        CdcTable {
            owner: "MFG".into(),
            table: "LOT_HIST_CDC".into(),
            mode: crate::schema::CdcCaptureMode::Serial,
            columns: CdcColumnNames::default(),
            scn_column: None,
            created_at_type: created,
        }
    }

    #[test]
    fn purge_sql() {
        let c = cdc(OracleColumnType::Timestamp { scale: 6 });
        assert_eq!(
            build_delete_batch_sql(&c).unwrap(),
            "DELETE FROM \"MFG\".\"LOT_HIST_CDC\" WHERE \"SERIAL_ID\" < :1 \
             AND \"CDC_CREATED_AT\" < :2 AND ROWNUM <= :3"
        );
        assert_eq!(
            build_purge_count_sql(&c).unwrap(),
            "SELECT COUNT(*) FROM \"MFG\".\"LOT_HIST_CDC\" WHERE \"SERIAL_ID\" < :1 \
             AND \"CDC_CREATED_AT\" < :2"
        );
        assert_eq!(
            build_partition_stats_sql(&c, "sys_p101").unwrap(),
            "SELECT COUNT(*), MAX(\"SERIAL_ID\"), MAX(\"CDC_CREATED_AT\") \
             FROM \"MFG\".\"LOT_HIST_CDC\" PARTITION (\"SYS_P101\")"
        );
        assert_eq!(
            build_partition_lock_sql(&c, "SYS_P101").unwrap(),
            "LOCK TABLE \"MFG\".\"LOT_HIST_CDC\" PARTITION (\"SYS_P101\") IN EXCLUSIVE MODE NOWAIT"
        );
        assert_eq!(
            build_partition_ddl(&c, "SYS_P101", false).unwrap(),
            "ALTER TABLE \"MFG\".\"LOT_HIST_CDC\" TRUNCATE PARTITION \"SYS_P101\" UPDATE GLOBAL INDEXES"
        );
        assert!(
            build_partition_ddl(&c, "SYS_P101", true)
                .unwrap()
                .contains(" DROP PARTITION ")
        );
        assert!(build_partition_ddl(&c, "P; DROP", true).is_err());

        let z = cdc(OracleColumnType::TimestampTz { scale: 6 });
        assert!(
            build_delete_batch_sql(&z)
                .unwrap()
                .contains("SYS_EXTRACT_UTC(\"CDC_CREATED_AT\") < :2")
        );
        let mut custom = cdc(OracleColumnType::Date);
        custom.columns.serial_id = "CHG_NO".into();
        assert!(
            build_delete_batch_sql(&custom)
                .unwrap()
                .contains("\"CHG_NO\" < :1")
        );
    }

    #[test]
    fn cutoff_binding_follows_created_type() {
        let utc: DateTime<Utc> = "2026-07-01T00:00:00Z".parse().unwrap();
        let taipei = chrono_tz::Asia::Taipei;
        assert_eq!(
            bind_cutoff(&cdc(OracleColumnType::Timestamp { scale: 6 }), utc, taipei).to_string(),
            "2026-07-01 08:00:00"
        );
        assert_eq!(
            bind_cutoff(
                &cdc(OracleColumnType::TimestampLtz { scale: 6 }),
                utc,
                taipei
            )
            .to_string(),
            "2026-07-01 00:00:00"
        );
    }

    #[test]
    fn plan_summary_mentions_bound_and_actions() {
        let plan = PurgePlan {
            owner: "MFG".into(),
            cdc_table: "T_CDC".into(),
            method: ResolvedMethod::Partition,
            requested: PurgeMethod::Auto,
            safe_bound: SafeBound {
                bound: 15,
                limited_by: BoundLimit::OpenHole,
            },
            oracle_now_utc: "2026-12-18T00:00:00Z".parse().unwrap(),
            cutoff_utc: "2026-12-11T00:00:00Z".parse().unwrap(),
            estimated_rows: 10,
            estimated_batches: 0,
            delete_batch_rows: 100,
            max_delete_batches: None,
            delete_batch_pause: DEFAULT_DELETE_BATCH_PAUSE,
            partitions: vec![PartitionPlan {
                stats: stats(10, Some(9), "2026-01-01T00:00:00Z", true),
                action: PartitionAction::Truncate,
            }],
        };
        let s = plan.summary();
        assert!(
            s.contains("serial < 15") && s.contains("open CDC hole") && s.contains("truncate P"),
            "{s}"
        );
        let json = serde_json::to_string(&plan).unwrap();
        assert_eq!(serde_json::from_str::<PurgePlan>(&json).unwrap(), plan);
    }

    #[tokio::test(start_paused = true)]
    async fn oracle_purge_respects_batch_cap_and_pause() {
        let req = PurgeRequest::new(
            PurgeMethod::Delete,
            Duration::from_secs(86_400),
            guards(10_000_000, &[], &[]),
        );
        assert_eq!(req.max_delete_batches, Some(DEFAULT_MAX_DELETE_BATCHES));
        assert_eq!(req.delete_batch_pause, DEFAULT_DELETE_BATCH_PAUSE);
        assert_eq!(req.max_delete_batches, Some(500));
        assert_eq!(req.delete_batch_pause, Duration::from_millis(100));

        // Guard still fails closed when any watermark is missing.
        assert!(PurgeGuards::default().safe_bound().is_err());

        // 1,000 full batches available: must stop at 500 with 499 pauses of 100 ms.
        let mut remaining: u64 = 1_000 * u64::from(req.delete_batch_rows);
        let start = tokio::time::Instant::now();
        let mut timestamps = Vec::new();
        let (batches, deleted) = execute_delete_batches(
            req.delete_batch_rows,
            req.max_delete_batches,
            req.delete_batch_pause,
            || {
                let take = remaining.min(u64::from(req.delete_batch_rows));
                remaining -= take;
                timestamps.push(start.elapsed());
                async move { Ok(take) }
            },
        )
        .await
        .unwrap();
        assert_eq!(batches, 500);
        assert_eq!(deleted, 500 * u64::from(req.delete_batch_rows));
        assert_eq!(remaining, 500 * u64::from(req.delete_batch_rows));
        assert_eq!(start.elapsed(), Duration::from_millis(49_900));
        for pair in timestamps.windows(2) {
            assert_eq!(pair[1] - pair[0], Duration::from_millis(100));
        }

        // Partial final batch stops early without an extra trailing sleep.
        let mut left: u64 = 15_000;
        let t2 = tokio::time::Instant::now();
        let (b2, d2) =
            execute_delete_batches(10_000, Some(500), Duration::from_millis(100), || {
                let take = left.min(10_000);
                left -= take;
                async move { Ok(take) }
            })
            .await
            .unwrap();
        assert_eq!(b2, 2);
        assert_eq!(d2, 15_000);
        assert_eq!(t2.elapsed(), Duration::from_millis(100));
    }

    /// Cooperative cancel: the batch loop stops between committed batches.
    #[tokio::test]
    async fn delete_batches_stop_between_batches_on_cancel() {
        let token = dse_core::CancelToken::new();
        let calls = std::sync::Arc::new(std::sync::atomic::AtomicU32::new(0));
        let (t, c) = (token.clone(), std::sync::Arc::clone(&calls));
        let err = token
            .clone()
            .scope(execute_delete_batches(
                100,
                Some(50),
                Duration::ZERO,
                move || {
                    if c.fetch_add(1, std::sync::atomic::Ordering::SeqCst) + 1 == 2 {
                        t.cancel("test cancel");
                    }
                    async move { Ok(100) }
                },
            ))
            .await
            .unwrap_err();
        assert!(matches!(err, Error::Cancelled(_)), "{err}");
        // Batch 2 committed in full, batch 3 never started.
        assert_eq!(calls.load(std::sync::atomic::Ordering::SeqCst), 2);
    }

    #[test]
    fn time_purge_bound_never_purges_inside_settle_window_or_past_reconcile() {
        // Missing any guard refuses the purge.
        let missing_all = TimePurgeBound::default();
        assert!(missing_all.safe_cutoff_utc().is_err());
        let missing_recon = TimePurgeBound {
            hw_ts_micros_min: Some(10_000_000_000),
            settle_window: Some(Duration::from_secs(7200)),
            reconciled_through_micros: None,
        };
        assert!(missing_recon.safe_cutoff_utc().is_err());

        // Settle window tighter than reconciled_through -> SettleWindow wins.
        let hw = 20_000_000_000i64;
        let settle = Duration::from_secs(7200); // 7_200_000_000 us
        let b1 = TimePurgeBound {
            hw_ts_micros_min: Some(hw),
            settle_window: Some(settle),
            reconciled_through_micros: Some(hw),
        };
        assert_eq!(
            b1.safe_cutoff_utc().unwrap(),
            TimeSafeBound {
                cutoff_micros: hw - 7_200_000_000,
                limited_by: TimeBoundLimit::SettleWindow,
            }
        );

        // Reconciled-through tighter than settle window -> ReconciledThrough wins.
        let b2 = TimePurgeBound {
            hw_ts_micros_min: Some(hw),
            settle_window: Some(settle),
            reconciled_through_micros: Some(10_000_000_000),
        };
        assert_eq!(
            b2.safe_cutoff_utc().unwrap(),
            TimeSafeBound {
                cutoff_micros: 10_000_000_000,
                limited_by: TimeBoundLimit::ReconciledThrough,
            }
        );

        // Retention tighter than both -> Retention wins.
        assert_eq!(
            b2.effective_cutoff(5_000_000_000).unwrap(),
            TimeSafeBound {
                cutoff_micros: 5_000_000_000,
                limited_by: TimeBoundLimit::Retention,
            }
        );
    }

    #[test]
    fn time_purge_sql_uses_sys_extract_utc_for_tstz() {
        let mut c = cdc(OracleColumnType::Timestamp { scale: 6 });
        c.mode = crate::schema::CdcCaptureMode::Time;
        assert_eq!(
            build_time_delete_batch_sql(&c).unwrap(),
            "DELETE FROM \"MFG\".\"LOT_HIST_CDC\" WHERE \"CDC_CREATED_AT\" < :1 AND ROWNUM <= :2"
        );
        assert_eq!(
            build_time_purge_count_sql(&c).unwrap(),
            "SELECT COUNT(*) FROM \"MFG\".\"LOT_HIST_CDC\" WHERE \"CDC_CREATED_AT\" < :1"
        );
        assert_eq!(
            build_time_partition_stats_sql(&c, "P_OLD").unwrap(),
            "SELECT COUNT(*), MAX(\"CDC_CREATED_AT\") FROM \"MFG\".\"LOT_HIST_CDC\" PARTITION (\"P_OLD\")"
        );

        let mut tz = cdc(OracleColumnType::TimestampTz { scale: 6 });
        tz.mode = crate::schema::CdcCaptureMode::Time;
        assert_eq!(
            build_time_delete_batch_sql(&tz).unwrap(),
            "DELETE FROM \"MFG\".\"LOT_HIST_CDC\" WHERE SYS_EXTRACT_UTC(\"CDC_CREATED_AT\") < :1 AND ROWNUM <= :2"
        );
        assert_eq!(
            build_time_partition_stats_sql(&tz, "P_OLD").unwrap(),
            "SELECT COUNT(*), MAX(SYS_EXTRACT_UTC(\"CDC_CREATED_AT\")) FROM \"MFG\".\"LOT_HIST_CDC\" PARTITION (\"P_OLD\")"
        );

        // LTZ: the bound is an LTZ value (an absolute instant), so the created_at index can be
        // range-scanned; the batch stays bounded by ROWNUM <= :2.
        let mut ltz = cdc(OracleColumnType::TimestampLtz { scale: 6 });
        ltz.mode = crate::schema::CdcCaptureMode::Time;
        assert_eq!(
            build_time_delete_batch_sql(&ltz).unwrap(),
            "DELETE FROM \"MFG\".\"LOT_HIST_CDC\" WHERE \"CDC_CREATED_AT\" < CAST(FROM_TZ(:1, 'UTC') AS TIMESTAMP WITH LOCAL TIME ZONE) AND ROWNUM <= :2"
        );
        assert_eq!(
            build_time_purge_count_sql(&ltz).unwrap(),
            "SELECT COUNT(*) FROM \"MFG\".\"LOT_HIST_CDC\" WHERE \"CDC_CREATED_AT\" < CAST(FROM_TZ(:1, 'UTC') AS TIMESTAMP WITH LOCAL TIME ZONE)"
        );
    }
}
