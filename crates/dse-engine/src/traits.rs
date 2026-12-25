//! Engine-facing sink, applier, swap, and source extension traits.
//!
//! Payloads are Arrow [`RecordBatch`]es described by [`TableSchema`] (see [`crate::payload`]).
//!
//! Defined inside `dse-engine` so the job runtime and deterministic simulation are decoupled
//! from concrete Oracle/Doris clients; `dse-sink-doris` and `dse-source-oracle` can implement
//! these traits directly (or they can be promoted into `dse-core` once stabilized).

use crate::payload::TableSchema;
use async_trait::async_trait;
use dse_core::traits::Source;
use dse_core::{Error, RecordBatch, Result, Split};
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;

/// Sentinel substring identifying Doris memory-limit OOM errors for AIMD backoff.
pub const OOM_ERROR_TAG: &str = "MEM_LIMIT_EXCEEDED";

/// Returns true if an error represents a Doris/engine memory limit requiring AIMD backoff.
pub fn is_oom_error(err: &Error) -> bool {
    matches!(err, Error::Backend(msg) if msg.contains(OOM_ERROR_TAG))
}

/// Target physical table on the sink side (live table vs shadow table during Full / DataInit).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum RawTarget {
    Live,
    Shadow,
}

/// CDC operation type matching Oracle trigger `OP_TYPE`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub enum CdcOp {
    Insert,
    BeforeUpdate,
    Update,
    Delete,
}

impl CdcOp {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Insert => "I",
            Self::BeforeUpdate => "B",
            Self::Update => "U",
            Self::Delete => "D",
        }
    }

    pub fn parse(s: &str) -> Result<Self> {
        match s {
            "I" => Ok(Self::Insert),
            "B" => Ok(Self::BeforeUpdate),
            "U" => Ok(Self::Update),
            "D" => Ok(Self::Delete),
            other => Err(Error::InvalidInput(format!("unknown CDC op '{other}'"))),
        }
    }

    /// Sub-order component of `__seq` (design section 4.1 & 4.2):
    /// `U` = 1 so same-UK updates always beat their `B` row (`0`); `I`, `D`, `B` = 0.
    pub const fn seq_sub_order(self) -> u32 {
        match self {
            Self::Update => 1,
            Self::Insert | Self::BeforeUpdate | Self::Delete => 0,
        }
    }
}

/// Batch of CDC rows ready to be written to `LogSink` (at-least-once).
///
/// `data` has the layout of [`TableSchema::log_arrow_schema`]: the source columns (for `B`
/// rows the `:old` image, so a key change carries the old key values) followed by the
/// [`crate::payload::LOG_META`] metadata columns named through `schema.meta`. Rows are sorted
/// by `(serial_id, op sub-order)` and a `SERIAL_ID` is never split across batches.
#[derive(Debug, Clone)]
pub struct LogBatch {
    pub table: String,
    pub schema: Arc<TableSchema>,
    pub batch_id: u64,
    pub label: String,
    pub data: RecordBatch,
    pub bytes_len: u64,
}

impl LogBatch {
    pub fn num_rows(&self) -> usize {
        self.data.num_rows()
    }
}

/// Receipt returned after durably writing a batch to `LogSink`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LogWriteReceipt {
    pub batch_id: u64,
    pub rows_written: u64,
}

/// At-least-once bronze `log` sink (duplicates are permitted).
#[async_trait]
pub trait LogSink: Send + Sync {
    /// Minimum interval for small CDC flushes under publish pressure. Row and
    /// byte thresholds still take precedence. Other sinks need no backoff.
    fn flush_interval_hint(&self) -> Duration {
        Duration::ZERO
    }

    async fn write_log(&self, batch: &LogBatch) -> Result<LogWriteReceipt>;

    /// Return the highest `__batch_id` currently present in `log` for `table` (0 if empty).
    /// Used by `DataInit` catch-up so batches written by a previously crashed pod (whose
    /// checkpoint was not yet persisted) are never missed before shadow swap.
    async fn max_batch_id(&self, table: &str) -> Result<u64>;

    /// Return the highest `SERIAL_ID` currently present in `log` for `table` in `epoch` (0 if none).
    /// Used by `DataInit` catch-up to confirm `log` has caught up to the snapshot's `MAX(SERIAL_ID)`
    /// before swapping `Shadow -> Live`, preventing pre-snapshot serials (`> P`) from regressing
    /// newer snapshot rows (`__seq = encode(epoch, 0, 0)`).
    async fn max_serial_for_epoch(&self, table: &str, epoch: u32) -> Result<u64>;

    /// Return all batch IDs written for `table` whose `cdc_created_at_ms >= since_ms`
    /// (used for DataInit post-swap N-minute rewind replay).
    async fn batch_ids_since(&self, table: &str, since_ms: i64) -> Result<Vec<u64>>;

    /// Distinct non-NULL `cdc_rowid` values of `table`'s log rows of `epoch` whose
    /// `cdc_created_at` is in `(lo_created_at_exclusive_micros, hi_inclusive_micros]` (UTC
    /// microseconds since the Unix epoch), sorted ascending. Used by the time-capture settle
    /// scan to find which queue rows are already in the log.
    ///
    /// The result is bounded by `limit` (see [`DEFAULT_ROWID_RANGE_LIMIT`]); if more than `limit`
    /// distinct rowids exist the call fails with an error satisfying
    /// [`is_rowid_range_truncated`]; it never returns a silently cut list. An empty range
    /// (`hi <= lo`) returns an empty list.
    ///
    /// Only rows of `epoch` count: after a SwitchSource (or a rebaseline) the log still holds
    /// the previous generation's rows for the re-read window. Their ROWIDs belong to another
    /// queue table (counting them inflates the ledger: a spurious DSE-013) or, on a physical
    /// standby, equal the new source's ROWIDs (they would hide a late row from the backfill
    /// although only a row of the current epoch outranks the epoch's re-read rows).
    async fn log_rowids_in_range(
        &self,
        table: &str,
        epoch: u32,
        lo_created_at_exclusive_micros: i64,
        hi_inclusive_micros: i64,
        limit: usize,
    ) -> Result<Vec<String>>;

    /// Aggregate over `table`'s log rows with `__batch_id` in `(from_exclusive, to_inclusive]`:
    /// the row count (every epoch), the earliest `cdc_created_at` and the smallest serial among
    /// rows of `epoch`. One aggregate statement returning one row. `RestoreBackup` records it at
    /// the swap and compares it before replaying, so a purge of that range is detected.
    async fn log_range_stats(
        &self,
        table: &str,
        from_exclusive: u64,
        to_inclusive: u64,
        epoch: u32,
    ) -> Result<LogRangeStats> {
        let _ = (from_exclusive, to_inclusive, epoch);
        Err(Error::InvalidInput(format!(
            "log range statistics are not supported by this log sink ({table})"
        )))
    }
}

/// Result of [`LogSink::log_range_stats`].
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct LogRangeStats {
    /// Rows in the batch range, all epochs.
    pub rows: u64,
    /// Earliest `cdc_created_at` in the range (epoch ms, UTC), all epochs.
    pub min_created_ms: Option<i64>,
    /// Smallest serial of the requested epoch in the range (time-capture rows carry 0).
    pub min_serial: Option<u64>,
}

/// Default `limit` for [`LogSink::log_rowids_in_range`].
pub const DEFAULT_ROWID_RANGE_LIMIT: usize = 100_000;

/// Largest `limit` a sink accepts for [`LogSink::log_rowids_in_range`] (bounds memory and the
/// Doris result set).
pub const MAX_ROWID_RANGE_LIMIT: usize = 1_000_000;

/// Tag in the error of [`LogSink::log_rowids_in_range`] when the range holds more than `limit`
/// distinct rowids.
pub const ROWID_RANGE_TRUNCATED_TAG: &str = "ROWID_RANGE_TRUNCATED";

/// Whether `e` reports that a rowid range exceeded its `limit` (narrow the range and retry).
pub fn is_rowid_range_truncated(e: &Error) -> bool {
    matches!(e, Error::Backend(t) if t.contains(ROWID_RANGE_TRUNCATED_TAG))
}

/// Error for a rowid range with more than `limit` distinct rowids.
pub fn rowid_range_truncated(table: &str, limit: usize) -> Error {
    Error::Backend(format!(
        "{ROWID_RANGE_TRUNCATED_TAG}: more than {limit} distinct cdc_rowid values in range for {table}; narrow the range"
    ))
}

/// Validate `limit` of [`LogSink::log_rowids_in_range`].
pub fn check_rowid_range_limit(limit: usize) -> Result<()> {
    if limit == 0 || limit > MAX_ROWID_RANGE_LIMIT {
        return Err(Error::InvalidInput(format!(
            "rowid range limit {limit} must be in 1..={MAX_ROWID_RANGE_LIMIT}"
        )));
    }
    Ok(())
}

/// Request to apply a `__batch_id` range from `log` into `raw` (or `shadow`) inside the sink.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ApplyRequest {
    pub table: String,
    pub target: RawTarget,
    pub batch_id_from: u64,
    pub batch_id_to: u64,
    /// Optional `epoch` filter (used during DataInit catch-up / post-swap rewind so older
    /// epochs left in `log` after SwitchSource cannot pollute the new table).
    pub epoch_filter: Option<u32>,
    /// Optional `SERIAL_ID > P` lower bound (used during DataInit catch-up per design 8.1).
    pub min_serial_exclusive: Option<u64>,
    pub job_id: u64,
    /// `Some((bucket, buckets))`: apply only unique keys whose key hash falls in `bucket` of
    /// `buckets` (`0 <= bucket < buckets`). A SwitchSource rewind window is applied in several
    /// key buckets, each over the whole window, so no statement exceeds the apply cap and no
    /// key shows an older value in between. A key-changing `B` row belongs to its own (old)
    /// key's bucket; its paired `U` row is joined from the whole range.
    pub key_bucket: Option<(u32, u32)>,
}

#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct ApplyReceipt {
    pub rows_applied: u64,
}

/// Server-side `log -> raw` applier capability (`apply_log_to_raw`, design section 5).
#[async_trait]
pub trait RawApplier: Send + Sync {
    async fn apply_log_to_raw(&self, req: &ApplyRequest) -> Result<ApplyReceipt>;

    /// Log rows `req` covers (an upper bound on the rows an apply reads), or `None` when this
    /// applier cannot tell. Lets one-off applies over an arbitrary range (restore replay,
    /// operator `doris_log` Replay) split themselves into capped key buckets
    /// ([`crate::cdc::apply_range_capped`]).
    async fn count_log_rows(&self, _req: &ApplyRequest) -> Result<Option<u64>> {
        Ok(None)
    }
}

/// Batch of rows written directly to `raw` or `shadow` (BatchIncr, Full, DataInit snapshots).
///
/// `data` has the layout of [`TableSchema::raw_arrow_schema`]: the source columns followed by
/// the [`crate::payload::RAW_META`] metadata columns named through `schema.meta`. The sink
/// merges by the composite unique key with the `seq` column as the MOW sequence column.
#[derive(Debug, Clone)]
pub struct RawWriteBatch {
    pub table: String,
    pub schema: Arc<TableSchema>,
    pub target: RawTarget,
    pub label: String,
    pub data: RecordBatch,
}

impl RawWriteBatch {
    pub fn num_rows(&self) -> usize {
        self.data.num_rows()
    }
}

/// Direct writer into `raw` / `shadow` with sequence-column merge semantics.
#[async_trait]
pub trait RawWriter: Send + Sync {
    async fn write_raw_guarded(
        &self,
        batch: &RawWriteBatch,
        guard: &crate::write_gate::WriteGuard,
    ) -> Result<u64> {
        guard.check()?;
        self.write_raw(batch).await
    }
    async fn write_raw(&self, batch: &RawWriteBatch) -> Result<u64>;
}

/// Backup retention metadata recorded after an atomic shadow swap (design 7.1 / 8.1).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct BackupRetention {
    pub table: String,
    pub swapped_at_ms: u64,
    pub retain_until_ms: u64,
}

/// Receipt from an atomic `ALTER TABLE raw.X REPLACE WITH TABLE X__shadow PROPERTIES('swap'='true')`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SwapReceipt {
    pub table: String,
    pub live_rows_after_swap: u64,
    pub backup_rows_in_shadow: u64,
}

/// Backup marker found on `Shadow` (system guide 5.2). The swap writes it on the old `Live`
/// just before `REPLACE WITH TABLE`; the comment travels with the physical table, so the marker
/// on `X__shadow` is the evidence that the swap committed. `prepared` is the
/// `dse_swap_prepared=true` flag of a marker written by [`SwapTarget::swap_shadow_at`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ShadowMarker {
    pub retention: BackupRetention,
    pub prepared: bool,
}

/// Shadow table lifecycle and atomic swap contract (design 7.1, 8.1–8.4).
#[async_trait]
pub trait SwapTarget: Send + Sync {
    /// Create or truncate the shadow table for `table`.
    async fn prepare_shadow(&self, table: &str) -> Result<()>;

    /// Prepare the shadow of `table` for a snapshot. With `keep = Some(g)`, a shadow tagged
    /// with generation `g` is kept and `true` returned. Otherwise the shadow is recreated as by
    /// [`Self::prepare_shadow`], tagged with `generation` (a fresh id, never reused) where
    /// supported, and `false` returned. The default never keeps a shadow. Wrappers must
    /// forward it.
    async fn prepare_shadow_for_job(
        &self,
        table: &str,
        keep: Option<&str>,
        generation: &str,
    ) -> Result<bool> {
        let _ = (keep, generation);
        self.prepare_shadow(table).await?;
        Ok(false)
    }

    /// Count live (`__is_deleted = 0`) rows in `Live` or `Shadow`.
    async fn count_rows(&self, table: &str, target: RawTarget) -> Result<u64>;

    /// Atomically swap `Live` and `Shadow` (caller MUST hold exclusive [`crate::WriteGate`]).
    async fn swap_shadow(&self, table: &str) -> Result<SwapReceipt>;

    /// [`Self::swap_shadow`] with the caller's `swapped_at_ms` in the backup marker, so a
    /// durable intent written before the swap can be matched with the marker afterwards.
    async fn swap_shadow_at(&self, table: &str, swapped_at_ms: u64) -> Result<SwapReceipt>;

    /// The backup marker on `Shadow` for `table`, if `Shadow` exists and carries one.
    async fn shadow_marker(&self, table: &str) -> Result<Option<ShadowMarker>>;

    /// Drop the shadow backup table after retention expires.
    async fn drop_shadow(&self, table: &str) -> Result<()>;

    /// Swap the retained backup on `Shadow` (marker with `swapped_at_ms == of_swapped_at_ms`)
    /// back into `Live` (caller MUST hold the exclusive [`crate::WriteGate`]). The table that
    /// was live is kept on `Shadow` as a backup marked `swapped_at_ms = restored_at_ms`,
    /// retained for `retention`, carrying `restore_of_ms = of_swapped_at_ms`; `live_comment` is
    /// the comment the restored table gets (the live table's comment before the restore).
    ///
    /// Idempotent for the same arguments: a retry after a crash at any step finishes the
    /// restore. `NotFound` when neither the backup nor a finished restore of it is there.
    async fn restore_backup(&self, req: &RestoreSwap) -> Result<SwapReceipt> {
        Err(Error::InvalidInput(format!(
            "restoring a backup is not supported by this swap target ({})",
            req.table
        )))
    }
}

/// Arguments of [`SwapTarget::restore_backup`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RestoreSwap {
    pub table: String,
    pub of_swapped_at_ms: u64,
    pub restored_at_ms: u64,
    pub retention_ms: u64,
    pub live_comment: String,
}

/// Engine source contract extending [`dse_core::traits::Source`] with CDC probing,
/// binary search (SwitchSource), watermark inspection (BatchIncr), and snapshot planning.
#[async_trait]
pub trait EngineSource: Send + Sync {
    /// Logical source name (e.g. `MFGA`, `MFGB`, `MES`).
    fn source_name(&self) -> &str;

    /// Create a fresh stateful [`dse_core::traits::Source`] reader instance for reading splits.
    fn open_reader(&self) -> Box<dyn Source>;

    /// Read one split into Arrow [`RecordBatch`]es using [`dse_core::traits::Source`].
    async fn read_split_all(&self, split: &Split) -> Result<Vec<RecordBatch>> {
        let mut reader = self.open_reader();
        let mut out = Vec::new();
        while let Some(batch) = reader.read(split).await? {
            if batch.num_rows() > 0 {
                out.push(batch);
            }
        }
        Ok(out)
    }

    /// Current `MAX(SERIAL_ID)` visible in the source CDC table.
    async fn max_serial_id(&self, table: &str) -> Result<Option<u64>>;

    /// Binary search for the first `SERIAL_ID` with `CDC_CREATED_AT >= target_time_ms`
    /// using only the `SERIAL_ID` index (design section 9 SwitchSource).
    async fn binary_search_serial_by_time(
        &self,
        table: &str,
        target_time_ms: i64,
    ) -> Result<Option<u64>>;

    /// `CDC_CREATED_AT` (UTC ms) of the first CDC row with `SERIAL_ID >= serial`: one
    /// `SERIAL_ID` index range probe (`FETCH FIRST 1 ROWS ONLY`, bind only). `None` when no such
    /// row exists. Reconcile derives its `cdc_date` bounds from it (data position, not the
    /// clock). Sources without the probe return `None` (no date bound then).
    async fn created_at_ms_at_or_after_serial(
        &self,
        table: &str,
        serial: u64,
    ) -> Result<Option<i64>> {
        let _ = (table, serial);
        Ok(None)
    }

    /// Current `MAX(watermark_col)` visible in the source table (for BatchIncr / DataInit), as
    /// a watermark position ([`crate::WatermarkKind`]: epoch ms for a time, the value times
    /// `10^scale` for a number).
    async fn max_watermark(&self, table: &str) -> Result<Option<i64>>;

    /// Plan gapless snapshot splits for `Full` / `DataInit`.
    async fn plan_snapshot_splits(
        &self,
        job_id: u64,
        table: &str,
        target_splits: usize,
    ) -> Result<Vec<Split>>;

    /// Whether this source itself takes (and renews) the `oracle:{source}` limiter slot around
    /// every read. Readers must then not take that slot again: holding one and waiting for a
    /// second one deadlocks once all slots are held by readers. Wrappers must forward it.
    fn gates_oracle_slots(&self) -> bool {
        false
    }

    /// Which snapshot split bounds of `table` the GSS scheduler may cut ([`crate::gss`]).
    /// Wrappers must forward it; the default keeps every split one statement.
    async fn split_cuts(&self, table: &str) -> Result<crate::gss::SplitCuts> {
        let _ = table;
        Ok(crate::gss::SplitCuts::None)
    }

    /// Source-side distinct `(SERIAL_ID, OP_TYPE)` count over `[from_serial, to_serial]`
    /// (used by lightweight Reconcile verification, design 2.3).
    async fn reconcile_cdc_distinct_count(
        &self,
        table: &str,
        from_serial: u64,
        to_serial: u64,
    ) -> Result<u64>;

    /// Current source clock timestamp in epoch milliseconds.
    fn current_time_ms(&self) -> i64;

    // ---- Grouped change probe (idle streams of one source share one query per tick). Sources
    // without it keep the defaults and every stream polls on its own.

    /// True when [`Self::probe_changes`] works, so idle streams of this source may be woken by
    /// the per-source probe instead of polling the queue table themselves.
    fn supports_grouped_probe(&self) -> bool {
        false
    }

    /// The newest position of each requested queue table, in one grouped query per
    /// [`MAX_PROBE_GROUP`] tables and kind: `MAX(SERIAL_ID)` for serial tables,
    /// `MAX(CDC_CREATED_AT)` (native micros) for time-capture tables. A table missing from the
    /// result is treated as changed by the caller.
    async fn probe_changes(&self, tables: &[ProbeRequest]) -> Result<BTreeMap<String, ProbeMax>> {
        let _ = tables;
        Err(Error::InvalidInput(format!(
            "source {} does not support the grouped change probe",
            self.source_name()
        )))
    }

    // ---- Time-capture mode (`docs/cdc-time-capture.md`). Times are UTC microseconds and
    // ranges are `(lo_exclusive, hi_inclusive]` on the queue table's `CDC_CREATED_AT`. Sources
    // without time-mode support keep the defaults, which refuse.

    /// Created-at coordinates of time-capture `table` on this source, from the registered
    /// description (no query; `None`: unknown here). SwitchSource refuses a target whose
    /// coordinates differ (see [`crate::payload::check_switch_time_column`]).
    fn time_column(&self, _table: &str) -> Result<Option<crate::payload::TimeColumn>> {
        Ok(None)
    }

    /// Oracle's clock and the queue table's `MAX(CDC_CREATED_AT)` (index-only), in one statement.
    async fn time_probe(&self, table: &str) -> Result<TimeProbe> {
        Err(time_mode_unsupported(self.source_name(), table))
    }

    /// Fast-path read of the committed queue rows in the range, in
    /// [`TableSchema::time_cdc_arrow_schema`] layout (each row carries its ROWID).
    async fn read_time_range(&self, table: &str, lo: i64, hi: i64) -> Result<Vec<RecordBatch>> {
        let _ = (lo, hi);
        Err(time_mode_unsupported(self.source_name(), table))
    }

    /// Capped index-only row count of the range (`min(count, cap)`), used to split big ranges.
    async fn estimate_time_range(&self, table: &str, lo: i64, hi: i64, cap: u64) -> Result<u64> {
        let _ = (lo, hi, cap);
        Err(time_mode_unsupported(self.source_name(), table))
    }

    /// Index-only per-minute `COUNT(*)` of the range, keyed by bucket start.
    async fn time_bucket_counts(
        &self,
        table: &str,
        lo: i64,
        hi: i64,
    ) -> Result<BTreeMap<i64, u64>> {
        let _ = (lo, hi);
        Err(time_mode_unsupported(self.source_name(), table))
    }

    /// Index-only ROWID list of the range, at most `limit` (with `truncated` set when there
    /// were more).
    async fn time_rowids(
        &self,
        table: &str,
        lo: i64,
        hi: i64,
        limit: usize,
    ) -> Result<TimeRowidPage> {
        let _ = (lo, hi, limit);
        Err(time_mode_unsupported(self.source_name(), table))
    }

    /// Read queue rows by ROWID (fixed 16/64/256 bind shapes), same layout as
    /// [`Self::read_time_range`]. ROWIDs that no longer exist are skipped.
    async fn read_time_rowids(&self, table: &str, rowids: &[String]) -> Result<Vec<RecordBatch>> {
        let _ = rowids;
        Err(time_mode_unsupported(self.source_name(), table))
    }
}

/// Most tables one grouped probe statement covers (the `UNION ALL` branch cap).
pub const MAX_PROBE_GROUP: usize = 32;

/// How far an idle stream has read: the position the grouped probe compares the source's
/// newest value with.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ProbePosition {
    /// Serial mode: the contiguous high watermark.
    Serial { hw: u64 },
    /// Time mode: the fast-path high watermark in native created-at micros.
    Time { hw_ts_micros: i64 },
}

/// Which probe a table needs.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ProbeRequest {
    pub table: String,
    pub time_mode: bool,
}

/// The newest value of one queue table.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ProbeMax {
    Serial(Option<u64>),
    Time(Option<i64>),
}

impl ProbePosition {
    /// True when the source may hold changes this position has not read. Fails open: a kind
    /// mismatch counts as a change, an empty table as none.
    pub fn is_behind(self, max: ProbeMax) -> bool {
        match (self, max) {
            (Self::Serial { hw }, ProbeMax::Serial(m)) => m.is_some_and(|m| m > hw),
            (Self::Time { hw_ts_micros }, ProbeMax::Time(m)) => m.is_some_and(|m| m > hw_ts_micros),
            _ => true,
        }
    }
}

/// Result of [`EngineSource::time_probe`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct TimeProbe {
    /// Oracle's `SYSTIMESTAMP` in UTC microseconds.
    pub db_now_micros: i64,
    /// `MAX(CDC_CREATED_AT)` in UTC microseconds, `None` for an empty queue table.
    pub max_created_micros: Option<i64>,
}

/// Result of [`EngineSource::time_rowids`].
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct TimeRowidPage {
    pub rowids: Vec<String>,
    pub truncated: bool,
}

fn time_mode_unsupported(source: &str, table: &str) -> Error {
    Error::InvalidInput(format!(
        "source {source} does not support time-capture CDC (table {table})"
    ))
}

/// Helper computing `now + retention` in milliseconds.
pub fn retention_deadline_ms(now_ms: u64, retention: Duration) -> u64 {
    let add = u64::try_from(retention.as_millis()).unwrap_or(u64::MAX);
    now_ms.saturating_add(add)
}
