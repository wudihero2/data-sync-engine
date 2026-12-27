//! Job state machines for:
//! - `BatchIncr` (design section 6): watermark W, overlap, safety buffer, `seq_column` -> raw, split large windows
//! - `Full` (design section 7): plan -> `FullChunk` splits -> shadow -> `FullFinalize` (count check + WriteGate + swap + retention)
//! - `DataInit` (design section 8.1–8.4): CDC (step-by-step state machine for simulation interleaving), BatchIncr, and Full
//! - `SwitchSource` (light, design section 9): stop old enumerator -> `epoch + 1` -> binary search start serial -> start new enumerator

use crate::cdc::{CdcStreamConfig, CdcStreamJob, DualApplyState};
use crate::checkpoint::TableCheckpointState;
use crate::payload::{RawMeta, TableSchema};
use crate::row::datum_at;
use crate::runtime::{
    EnumeratorLease, PauseController, ReaderRuntime, ReaderStepOutcome, ShutdownSignal,
};
use crate::switch::{RewindAnchor, RewindPolicy, SwitchPlan, plan_switch};
use crate::traits::{
    ApplyRequest, BackupRetention, EngineSource, LogSink, RawApplier, RawTarget, RawWriteBatch,
    RawWriter, SwapReceipt, SwapTarget, retention_deadline_ms,
};
use crate::write_gate::WriteGate;
use arrow::compute::concat_batches;
use chrono::DateTime;
use dse_coord_local::Clock;
use dse_core::seq;
use dse_core::traits::{Checkpoint, LeaseStore, Notifier, StateStore, WorkQueue};
use dse_core::{Error, RecordBatch, Result, Split, SplitPayload};
use serde_json::json;
use std::sync::{Arc, Mutex};
use std::time::Duration;

// ===========================================================================
// 0. Direct raw writes (snapshot and incremental rows)
// ===========================================================================

/// Snowflake worker number (0..1024) of this process: the lease-allocated one when the worker
/// installed it at startup, else the FNV-1a hash of `worker_id` (tests, single-process tools).
pub fn worker_no(worker_id: &str) -> u16 {
    dse_core::snowflake::process_worker_no(worker_id)
}

/// `n` raw `write_id`s from the process-wide generator of this worker's number.
pub fn next_write_ids(worker_id: &str, n: usize, now_ms: i64) -> Result<Vec<u64>> {
    let now = u64::try_from(now_ms).unwrap_or(0);
    dse_core::snowflake::shared(worker_no(worker_id))?.next_n(now, n)
}

/// How a job stamps source rows it writes straight into `raw` / `shadow`.
struct DirectWrite<'a> {
    schema: &'a Arc<TableSchema>,
    target: RawTarget,
    mode: &'a str,
    epoch: u32,
    src: &'a str,
    job_id: u64,
    worker: &'a str,
    now_ms: i64,
}

/// Offset added to a numeric `seq_column` value so negative values map to nonnegative orders
/// (one fixed offset for every column: `|value * 10^scale| < 10^18`, so the order stays in
/// `[1, 2 * 10^18)`, below `2^63`).
pub const NUMBER_SEQ_OFFSET: i128 = crate::payload::NUMBER_WATERMARK_LIMIT as i128;

/// The `__seq` order value of one `seq_column` value (docs/open-questions.md, 2026-12-17
/// third discussion 3b):
///
/// - a time: UTC microseconds ([`seq::map_timestamp`]; before 1970 is refused);
/// - an exact number: the value times `10^scale` plus [`NUMBER_SEQ_OFFSET`]
///   ([`seq::map_number`]; more than 18 digits is refused).
///
/// Time orders were milliseconds times 1000 before (sub-millisecond digits dropped). The
/// microsecond order of a value is never below its old order, and both orders are monotone,
/// so rows already in raw keep their relative order with new writes of the same or later
/// values: only an older value read after a newer one was written in the same millisecond
/// could lose, and BatchIncr reads current source rows under one enumerator lease.
pub fn seq_order(d: &crate::row::Datum, data_type: &arrow::datatypes::DataType) -> Result<u64> {
    match crate::payload::WatermarkKind::of(data_type)? {
        crate::payload::WatermarkKind::Time => {
            let us = crate::row::datum_epoch_us(d, data_type)
                .ok_or_else(|| Error::InvalidInput("NULL or non-time seq_column value".into()))?;
            let when = DateTime::from_timestamp_micros(us).ok_or(Error::Overflow)?;
            seq::map_timestamp(when, 0)
        }
        crate::payload::WatermarkKind::Number { precision, scale } => {
            let (coefficient, source_scale) = match d {
                crate::row::Datum::Int(v) => (i128::from(*v), 0),
                crate::row::Datum::Decimal { value, scale } => (
                    *value,
                    u32::try_from(*scale).map_err(|_| {
                        Error::InvalidInput("negative decimal scale in seq_column".into())
                    })?,
                ),
                _ => {
                    return Err(Error::InvalidInput(
                        "NULL or non-numeric seq_column value".into(),
                    ));
                }
            };
            seq::map_number(
                coefficient,
                precision,
                source_scale,
                scale,
                NUMBER_SEQ_OFFSET,
            )
        }
    }
}

/// `__seq` of an incremental row: its `seq_column` (= watermark column) value (design section
/// 4.2), see [`seq_order`].
fn watermark_seq(schema: &TableSchema, batch: &RecordBatch, epoch: u32) -> Result<Vec<i128>> {
    let col = schema
        .watermark_column
        .as_deref()
        .ok_or_else(|| Error::InvalidInput(format!("{}: no watermark column", schema.table)))?;
    let i = schema.column_index(col).ok_or(Error::NotFound)?;
    let dt = &schema.columns[i].data_type;
    let arr = batch
        .column_by_name(col)
        .ok_or_else(|| Error::InvalidInput(format!("{}: batch has no {col}", schema.table)))?;
    (0..batch.num_rows())
        .map(|r| {
            let order = seq_order(&datum_at(arr.as_ref(), r)?, dt)
                .map_err(|e| Error::InvalidInput(format!("{}: {col}: {e}", schema.table)))?;
            seq::encode(epoch, order, 0)
        })
        .collect()
}

impl DirectWrite<'_> {
    /// One raw batch from `batches` (source columns); `seq_of` gives each batch's `__seq`s.
    fn build(
        &self,
        label: String,
        split_id: Option<u64>,
        batches: &[RecordBatch],
        seq_of: impl Fn(&RecordBatch) -> Result<Vec<i128>>,
    ) -> Result<Option<RawWriteBatch>> {
        let mut parts = Vec::new();
        for b in batches.iter().filter(|b| b.num_rows() > 0) {
            let seqs = seq_of(b)?;
            let write_ids = next_write_ids(self.worker, b.num_rows(), self.now_ms)?;
            parts.push(self.schema.build_raw_batch(
                b,
                &RawMeta {
                    seqs: &seqs,
                    write_ids: &write_ids,
                    src: self.src,
                    epoch: self.epoch,
                    mode: self.mode,
                    job_id: self.job_id,
                    split_id,
                    worker: self.worker,
                    extracted_at_us: self.now_ms.saturating_mul(1000),
                },
            )?);
        }
        if parts.is_empty() {
            return Ok(None);
        }
        let data = concat_batches(&self.schema.raw_arrow_schema(), &parts)
            .map_err(|e| Error::Backend(format!("arrow concat: {e}")))?;
        Ok(Some(RawWriteBatch {
            table: self.schema.table.clone(),
            schema: Arc::clone(self.schema),
            target: self.target,
            label,
            data,
        }))
    }
}

// ===========================================================================
// 1. BatchIncr job (design section 6)
// ===========================================================================

#[derive(Debug, Clone)]
pub struct BatchIncrConfig {
    pub table: String,
    /// Table schema; `watermark_column` drives the window and `__seq`.
    pub schema: Arc<TableSchema>,
    pub worker_id: String,
    pub job_id: u64,
    pub epoch: u32,
    pub lease_ttl: Duration,
    /// Re-read window before previous watermark `W` (absorbs late commits & same-timestamp ties)
    /// of a time watermark.
    pub overlap: Duration,
    /// Re-read window of a numeric watermark, in units of its last digit (value times
    /// `10^scale`); a time watermark uses [`Self::overlap`].
    pub numeric_overlap: u64,
    /// Lag behind source clock so uncommitted in-flight writes are not missed.
    pub safety_buffer: Duration,
    /// Split windows larger than this duration into multiple `SplitPayload::Watermark` splits.
    pub max_split_window: Duration,
    /// Hard upper bound on splits emitted per round (prevents runaway split loops).
    pub max_splits: usize,
    /// Whether the source table has a usable leading index on the watermark column (from the
    /// bootstrap's dictionary read; unknown counts as indexed). Picks the [`RoundShape`].
    pub watermark_indexed: bool,
    /// Rows / bytes of source data per raw write: a round streams its reads and writes them
    /// in pieces of at most this size (the table's `max_rows` / `max_bytes` flush limits), so
    /// a large first window never sits in memory whole.
    pub flush_rows: usize,
    pub flush_bytes: usize,
}

/// How a BatchIncr round reads the source (design section 6, "round shapes").
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RoundShape {
    /// Indexed watermark: the top (`MAX(wm)` for a number, `now - safety` for a time) and
    /// the window cut into range splits, each an index range scan.
    RangeSplits,
    /// No usable index: every range split would be a full scan, so the round is one
    /// statement. A number reads only `wm > W - overlap` (no `MAX` query) and takes the new
    /// `W` from the rows read; a time keeps its bound `now - safety` (a bind value, not a
    /// query) and the new `W` is that bound, as with range splits.
    SingleRead,
}

impl RoundShape {
    pub fn name(self) -> &'static str {
        match self {
            Self::RangeSplits => "range_splits",
            Self::SingleRead => "single_read",
        }
    }
}

/// The watermark windows `(lower, upper]` of one round (`None`: open). Pure, so the round
/// shape and its statement count are testable without a source.
///
/// - [`RoundShape::SingleRead`]: exactly one window, `(from, to]` (`to` is `None` for a number
///   watermark: the upper end is open).
/// - [`RoundShape::RangeSplits`]: `(None, to]` on a first round, else `(from, to]` cut into
///   spans of `max_span` and at most `max_splits` pieces.
pub fn plan_round_windows(
    shape: RoundShape,
    from: Option<i64>,
    to: Option<i64>,
    max_span: i64,
    max_splits: i64,
) -> Vec<(Option<i64>, Option<i64>)> {
    match (shape, from, to) {
        (RoundShape::SingleRead, _, _) | (_, None, _) | (_, _, None) => vec![(from, to)],
        (RoundShape::RangeSplits, Some(from), Some(to)) => {
            let max_splits = max_splits.max(1);
            // In i128: `to - from` and the ceiling division overflow i64 on extreme bounds.
            let span = i128::from(to) - i128::from(from);
            let min_step_for_cap = (span + i128::from(max_splits) - 1) / i128::from(max_splits);
            let step = i128::from(max_span).max(min_step_for_cap).max(1);
            let step = i64::try_from(step).unwrap_or(i64::MAX);
            let mut out = Vec::new();
            let mut cursor = from;
            while cursor < to {
                // The last allowed window takes the rest, so the cap holds even when the step
                // had to be clamped to i64.
                let next = if out.len() as i64 + 1 >= max_splits {
                    to
                } else {
                    cursor.saturating_add(step).min(to)
                };
                out.push((Some(cursor), Some(next)));
                cursor = next;
            }
            out
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BatchIncrResult {
    pub from_ms: Option<i64>,
    pub to_ms: i64,
    pub splits_executed: usize,
    pub rows_written: u64,
    pub new_watermark_ms: i64,
}

impl BatchIncrConfig {
    /// The round shape for this table's watermark index.
    pub fn round_shape(&self) -> RoundShape {
        if self.watermark_indexed {
            RoundShape::RangeSplits
        } else {
            RoundShape::SingleRead
        }
    }

    /// The watermark's kind (time or number).
    pub fn kind(&self) -> Result<crate::payload::WatermarkKind> {
        self.schema.watermark_kind()
    }

    /// The overlap in watermark positions: milliseconds for a time, units for a number.
    pub fn overlap_pos(&self) -> Result<i64> {
        Ok(if self.kind()?.is_number() {
            i64::try_from(self.numeric_overlap).unwrap_or(i64::MAX)
        } else {
            i64::try_from(self.overlap.as_millis()).unwrap_or(i64::MAX)
        })
    }

    /// The current top of the source in watermark positions: `source now - safety buffer`
    /// (`safety` false: now) for a time; `MAX(watermark)` for a number (`None`: no rows).
    pub async fn source_top(&self, source: &dyn EngineSource, safety: bool) -> Result<Option<i64>> {
        if self.kind()?.is_number() {
            return source.max_watermark(&self.table).await;
        }
        let safety_ms = if safety {
            i64::try_from(self.safety_buffer.as_millis()).unwrap_or(i64::MAX)
        } else {
            0
        };
        Ok(Some(source.current_time_ms().saturating_sub(safety_ms)))
    }
}

pub struct BatchIncrJob;

impl BatchIncrJob {
    /// Execute one incremental round: `(W - overlap, source_now - safety_buffer] -> raw`.
    #[allow(clippy::too_many_arguments)]
    pub async fn run_round(
        cfg: &BatchIncrConfig,
        leases: Arc<dyn LeaseStore>,
        source: Arc<dyn EngineSource>,
        raw_writer: Arc<dyn RawWriter>,
        state_store: Arc<dyn StateStore>,
        work_queue: Arc<dyn WorkQueue>,
        reader: &ReaderRuntime,
        write_gate: &WriteGate,
        target: RawTarget,
        override_window: Option<(i64, Option<i64>)>,
    ) -> Result<BatchIncrResult> {
        let Some(mut lease) =
            EnumeratorLease::acquire(leases, &cfg.table, &cfg.worker_id, cfg.lease_ttl).await?
        else {
            return Err(Error::Busy);
        };
        // A streamed round can outlast the TTL: keep the table's lease (and with it the
        // checkpoint fencing token) while it runs, so no second worker starts the same round.
        lease.start_background_renewal((cfg.lease_ttl / 3).max(Duration::from_millis(1)));

        let result = Self::run_leased_round(
            cfg,
            &lease,
            source,
            raw_writer,
            state_store,
            work_queue,
            reader,
            write_gate,
            target,
            override_window,
        )
        .await;
        let released = lease.release().await;
        let result = result?;
        released?;
        Ok(result)
    }

    #[allow(clippy::too_many_arguments)]
    async fn run_leased_round(
        cfg: &BatchIncrConfig,
        lease: &EnumeratorLease,
        source: Arc<dyn EngineSource>,
        raw_writer: Arc<dyn RawWriter>,
        state_store: Arc<dyn StateStore>,
        work_queue: Arc<dyn WorkQueue>,
        reader: &ReaderRuntime,
        write_gate: &WriteGate,
        target: RawTarget,
        override_window: Option<(i64, Option<i64>)>,
    ) -> Result<BatchIncrResult> {
        let mut saved = match state_store.load(&cfg.table).await? {
            Some(cp) => TableCheckpointState::from_json(&cp.state)?,
            None => TableCheckpointState {
                source_name: source.source_name().to_string(),
                epoch: cfg.epoch,
                ..TableCheckpointState::default()
            },
        };

        let kind = cfg.kind()?;
        let shape = cfg.round_shape();
        let overlap_ms = cfg.overlap_pos()?;
        // A time window is cut into spans of `max_split_window`; a numeric one only by
        // `max_splits` (its units have no duration).
        let max_span_ms = if kind.is_number() {
            1
        } else {
            i64::try_from(cfg.max_split_window.as_millis())
                .unwrap_or(i64::MAX)
                .max(1)
        };
        let max_splits = cfg.max_splits.max(1) as i64;
        // A single read of a number watermark has no top: the new `W` comes from the rows.
        let open_top = shape == RoundShape::SingleRead && kind.is_number();

        // An explicit window without an upper bound ends at the same top as a scheduled round
        // (`MAX(wm)` / open for a number, `now - safety` for a time), never at the wall clock.
        let (from_opt, to_opt): (Option<i64>, Option<i64>) = match override_window {
            Some((a, Some(b))) => (Some(a), Some(b)),
            _ => {
                let from_opt = match override_window {
                    Some((a, _)) => Some(a),
                    None => saved
                        .incr_watermark_ms
                        .map(|w| w.saturating_sub(overlap_ms)),
                };
                if open_top {
                    (from_opt, None)
                } else {
                    let Some(to_ms) = cfg.source_top(source.as_ref(), true).await? else {
                        // A numeric watermark on an empty table: nothing to read yet.
                        return Ok(BatchIncrResult {
                            from_ms: from_opt,
                            to_ms: from_opt.unwrap_or(kind.floor()),
                            splits_executed: 0,
                            rows_written: 0,
                            new_watermark_ms: saved.incr_watermark_ms.unwrap_or(kind.floor()),
                        });
                    };
                    (from_opt, Some(to_ms))
                }
            }
        };
        tracing::info!(
            table = %cfg.table,
            shape = shape.name(),
            watermark_indexed = cfg.watermark_indexed,
            numeric = kind.is_number(),
            from = ?from_opt,
            to = ?to_opt,
            "BatchIncr round shape: {}",
            if cfg.watermark_indexed {
                "indexed watermark, range splits (index range scans)"
            } else if kind.is_number() {
                "no usable watermark index, one read from W - overlap without a MAX query"
            } else {
                "no usable watermark index, one read up to now - safety"
            }
        );

        if let (Some(from_ms), Some(to_ms)) = (from_opt, to_opt)
            && to_ms <= from_ms
        {
            return Ok(BatchIncrResult {
                from_ms: Some(from_ms),
                to_ms,
                splits_executed: 0,
                rows_written: 0,
                new_watermark_ms: saved.incr_watermark_ms.unwrap_or(to_ms),
            });
        }

        // Range splits on an indexed watermark (strictly capped by max_splits; a first round is
        // one open-lower-bound split `(None, to]`), or one split without an index.
        // `split_ids` holds `(split id, window end)` in window order (`None`: open top).
        let windows = plan_round_windows(shape, from_opt, to_opt, max_span_ms, max_splits);
        let mut split_ids: Vec<(u64, Option<i64>)> = Vec::new();
        let base_split_id = (cfg.job_id << 20) + 1;
        for (idx, (lower, upper)) in windows.iter().enumerate() {
            let split_id = base_split_id + idx as u64;
            let split = Split {
                id: split_id,
                job_id: cfg.job_id,
                table: cfg.table.clone(),
                partition: None,
                payload: SplitPayload::Watermark {
                    lower: lower.map(|v| json!(v)),
                    upper: upper.map(|v| json!(v)),
                },
                estimated_rows: None,
            };
            work_queue.enqueue(split).await?;
            split_ids.push((split_id, *upper));
        }

        let epoch = saved.epoch.max(cfg.epoch);
        let src_name = source.source_name().to_string();
        // Largest watermark position read this round (`i64::MIN`: none).
        let max_read = Arc::new(std::sync::atomic::AtomicI64::new(i64::MIN));
        let ids: Vec<u64> = split_ids.iter().map(|(id, _)| *id).collect();
        let label = format!("BatchIncr {} job {}", cfg.table, cfg.job_id);
        let (flush_rows, flush_bytes) = (cfg.flush_rows.max(1), cfg.flush_bytes.max(1));

        let reader = &reader
            .clone()
            .with_source_gated_oracle(source.gates_oracle_slots());
        let drain = reader
            .drain_splits(&label, &ids, || {
                let source_c = Arc::clone(&source);
                let writer_c = Arc::clone(&raw_writer);
                let gate_c = write_gate.clone();
                let table_c = cfg.table.clone();
                let worker_c = cfg.worker_id.clone();
                let src_c = src_name.clone();
                let schema_c = Arc::clone(&cfg.schema);
                let job_id = cfg.job_id;
                let max_read_c = Arc::clone(&max_read);
                let lost_c = lease.lost_flag();
                move |split: Split| async move {
                    // Another worker may own the table once the lease is lost: stop before
                    // reading (each split, each retry) and before every write.
                    let lost = || lost_c.load(std::sync::atomic::Ordering::SeqCst);
                    if lost() {
                        return Err(Error::StaleToken);
                    }
                    let w = DirectWrite {
                        schema: &schema_c,
                        target,
                        mode: if target == RawTarget::Live {
                            "batch_incr"
                        } else {
                            "datainit"
                        },
                        epoch,
                        src: &src_c,
                        job_id,
                        worker: &worker_c,
                        now_ms: source_c.current_time_ms(),
                    };
                    // Stream the split: write every `flush_rows` / `flush_bytes` of source data,
                    // so memory holds one piece, not the whole window.
                    let mut written = 0u64;
                    // This attempt's largest value: published only if the attempt completes,
                    // so a failed (retried) attempt cannot move `W` past what was written.
                    let mut attempt_max: Option<i64> = None;
                    let mut part = 0u32;
                    let mut pending: Vec<RecordBatch> = Vec::new();
                    let (mut p_rows, mut p_bytes) = (0usize, 0usize);
                    let mut src_reader = source_c.open_reader();
                    loop {
                        let next = src_reader.read(&split).await?;
                        let flush = match &next {
                            Some(b) if b.num_rows() > 0 => {
                                if let Some(m) = max_watermark_pos(&schema_c, b)? {
                                    attempt_max = attempt_max.max(Some(m));
                                }
                                p_rows += b.num_rows();
                                p_bytes += b.get_array_memory_size();
                                pending.push(b.clone());
                                p_rows >= flush_rows || p_bytes >= flush_bytes
                            }
                            Some(_) => false,
                            None => !pending.is_empty(),
                        };
                        if flush {
                            if lost() {
                                return Err(Error::StaleToken);
                            }
                            let label = if part == 0 {
                                format!("{table_c}_incr_{}", split.id)
                            } else {
                                format!("{table_c}_incr_{}_{part}", split.id)
                            };
                            part += 1;
                            let batch = w.build(label, Some(split.id), &pending, |b| {
                                watermark_seq(&schema_c, b, epoch)
                            })?;
                            pending.clear();
                            (p_rows, p_bytes) = (0, 0);
                            if let Some(batch) = batch {
                                written += if target == RawTarget::Live {
                                    let permit = gate_c.acquire_shared(&table_c, &worker_c).await?;
                                    let res =
                                        writer_c.write_raw_guarded(&batch, permit.guard()).await;
                                    let _ = permit.release().await;
                                    res?
                                } else {
                                    writer_c.write_raw(&batch).await?
                                };
                            }
                        }
                        if next.is_none() {
                            break;
                        }
                    }
                    if let Some(m) = attempt_max {
                        max_read_c.fetch_max(m, std::sync::atomic::Ordering::Relaxed);
                    }
                    Ok(written)
                }
            })
            .await;

        let rows_written = drain.rows();
        let splits_executed = drain.completed.len();
        // GA-C1 invariant: the watermark never passes a window that was not read. It moves to
        // the end of the contiguous prefix of completed windows (all of them: the top). The
        // open top of a single read ends at the largest value read; nothing read leaves `W`
        // as it was (never the lower bound), and `W` never moves back (`w > old` below).
        // An explicit window only moves the watermark if it starts at or before it; otherwise
        // `(W, lower]` would be skipped.
        let contiguous = match (override_window, saved.incr_watermark_ms) {
            (None, _) => true,
            (Some((lo, _)), Some(w)) => lo <= w,
            (Some(_), None) => false,
        };
        let open_top_end = match max_read.load(std::sync::atomic::Ordering::Relaxed) {
            i64::MIN => None,
            m => Some(m),
        };
        let ends: Vec<(u64, i64)> = split_ids
            .iter()
            .map_while(|(id, end)| end.or(open_top_end).map(|e| (*id, e)))
            .collect();
        let new_watermark = completed_prefix_end(&ends, &drain.completed).filter(|_| contiguous);

        // A lost lease means another worker may own the table and its checkpoint: no save.
        if target == RawTarget::Live
            && !lease.is_lost()
            && let Some(w) = new_watermark
            && saved.incr_watermark_ms.is_none_or(|old| w > old)
        {
            saved.incr_watermark_ms = Some(w);
            saved.source_name = src_name;
            let cp = Checkpoint {
                table: cfg.table.clone(),
                token: lease.fencing_token(),
                state: saved.to_json()?,
            };
            state_store.save_batch(&[cp]).await?;
        }
        let lost = lease.is_lost();
        if lost {
            tracing::warn!(
                table = %cfg.table,
                job_id = cfg.job_id,
                completed = splits_executed,
                "BatchIncr round stopped: enumerator lease lost, watermark not saved"
            );
            return Err(Error::StaleToken);
        }

        if let Some(e) = drain.failure {
            tracing::error!(
                table = %cfg.table,
                job_id = cfg.job_id,
                completed = splits_executed,
                splits = split_ids.len(),
                watermark_ms = ?saved.incr_watermark_ms,
                error = %e,
                "BatchIncr round incomplete; watermark kept before the first unread window"
            );
            return Err(e);
        }

        let top = to_opt.or(new_watermark);
        Ok(BatchIncrResult {
            from_ms: from_opt,
            to_ms: top.unwrap_or(kind.floor()),
            splits_executed,
            rows_written,
            new_watermark_ms: if target == RawTarget::Live {
                saved.incr_watermark_ms.or(top).unwrap_or(kind.floor())
            } else {
                top.unwrap_or(kind.floor())
            },
        })
    }
}

/// Largest watermark position (see [`crate::WatermarkKind`]) in `batch`, `None` if it has no
/// non-NULL watermark value.
fn max_watermark_pos(schema: &TableSchema, batch: &RecordBatch) -> Result<Option<i64>> {
    let Some(col) = schema.watermark_column.as_deref() else {
        return Ok(None);
    };
    let kind = schema.watermark_kind()?;
    let Ok(i) = batch.schema().index_of(col) else {
        return Ok(None);
    };
    let arr = batch.column(i);
    let dt = arr.data_type().clone();
    let mut best: Option<i64> = None;
    for r in 0..batch.num_rows() {
        if let Some(p) = crate::row::datum_watermark_pos(&datum_at(arr.as_ref(), r)?, &dt, kind) {
            best = Some(best.map_or(p, |b| b.max(p)));
        }
    }
    Ok(best)
}

/// End of the contiguous prefix of completed windows (`(split id, window end)` in window
/// order), or `None` if the first window did not complete.
fn completed_prefix_end(
    windows: &[(u64, i64)],
    completed: &std::collections::BTreeMap<u64, u64>,
) -> Option<i64> {
    windows
        .iter()
        .take_while(|(id, _)| completed.contains_key(id))
        .last()
        .map(|(_, end)| *end)
}

// ===========================================================================
// 2. Full job (design section 7): Plan -> FullChunk*N -> FullFinalize
// ===========================================================================

#[derive(Debug, Clone)]
pub struct FullJobConfig {
    pub table: String,
    pub schema: Arc<TableSchema>,
    pub worker_id: String,
    pub job_id: u64,
    pub epoch: u32,
    pub target_splits: usize,
    pub drain_timeout: Duration,
    pub backup_retention: Duration,
    /// Concurrent in-process snapshot readers (capped by the `oracle:{source}` slot limit).
    pub readers: usize,
    /// GSS stepped reads and tail cuts (design 7.2); off: one statement per split, big first.
    pub snapshot_gss: bool,
    /// Source fetch batch rows (a GSS cut leaves the thief at least two batches).
    pub fetch_rows: u64,
    /// Rows per shadow Stream Load: a step is streamed and loaded in chunks of this size, so
    /// memory stays at about `readers` x `load_rows` rows whatever the split size.
    pub load_rows: usize,
    /// Durable progress (resume after a crash with the same `job_id`); `None`: a retry reads
    /// the whole snapshot again.
    pub resume: Option<crate::snapshot_resume::SnapshotResume>,
}

/// A snapshot ready to read ([`FullJob::prepare`]): the job's plan and what is left of it.
pub struct SnapshotPlan {
    /// The job's split plan (a resumed job keeps the plan of its first attempt).
    pub plan: Vec<Split>,
    /// `(planned split id, piece)` still to read: the whole plan, or its unread ranges.
    pub pieces: Vec<(u64, Split)>,
    /// The shadow and the finished ranges of an earlier attempt were kept.
    pub resumed: bool,
    /// Rows the kept ranges wrote (part of the finalize row-count check).
    pub resumed_rows: u64,
    /// The watermark the first attempt captured (BatchIncr DataInit), else the one given.
    pub captured_watermark_ms: Option<i64>,
    pub log: Option<Arc<crate::snapshot_resume::ProgressLog>>,
}

#[derive(Debug, Clone)]
pub struct FullJobResult {
    pub splits_completed: usize,
    pub rows_written_to_shadow: u64,
    /// Rows written minus rows the shadow held at the pre-swap check (see [`ShadowCheck`]).
    pub shadow_shortfall_rows: u64,
    pub swap_receipt: SwapReceipt,
    pub retention: BackupRetention,
}

/// A shadow generation id never used before: job, lease token and wall-clock nanoseconds (the
/// token alone repeats when tests or a re-elected leader reuse one).
fn shadow_generation(cfg: &FullJobConfig) -> String {
    static SEQ: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |d| d.as_nanos());
    let seq = SEQ.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    let token = cfg.resume.as_ref().map_or(0, |r| r.token);
    format!("{}-{token}-{nanos}-{seq}", cfg.job_id)
}

/// What the shadow table must hold before a swap.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ShadowExpectation {
    /// A fresh shadow filled by one run that wrote `written` rows (the sum the writer
    /// reported). The shadow is a unique-key table: a row read twice (moved or deleted and
    /// re-inserted between two splits of a non-flashback snapshot) merges into one, so a
    /// shortfall of up to [`snapshot_dup_slack`] rows is normal; more rows than written are
    /// normal too (a split whose load committed but was retried after the live row changed).
    /// A larger shortfall means rows are missing.
    Snapshot { written: u64 },
    /// A resumed run (earlier chunks were written by another process): at least this many.
    AtLeast(u64),
}

/// Rows a unique-key shadow may hold fewer than were written: `floor(written * 0.0001)`, so
/// none for a table under 10,000 rows (no fixed floor that could hide most of a small table).
pub fn snapshot_dup_slack(written: u64) -> u64 {
    written / 10_000
}

/// Pure comparison behind [`FullJob::check_shadow_before_swap`].
pub fn verify_shadow_count(
    table: &str,
    shadow_rows: u64,
    expected: ShadowExpectation,
) -> Result<()> {
    let ok = match expected {
        ShadowExpectation::Snapshot { written } => {
            // Rows were written but none are there: never a merge, whatever the slack.
            (written == 0 || shadow_rows > 0)
                && shadow_rows.saturating_add(snapshot_dup_slack(written)) >= written
        }
        ShadowExpectation::AtLeast(n) => shadow_rows >= n,
    };
    if ok {
        return Ok(());
    }
    Err(Error::Backend(format!(
        "shadow count check failed for '{table}': shadow has {shadow_rows} rows, expected {expected:?}; swap refused, the live raw table is untouched"
    )))
}

/// Outcome of a passed pre-swap count check.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, serde::Serialize)]
pub struct ShadowCheck {
    pub shadow_rows: u64,
    /// Rows written minus rows the shadow holds (0 when it holds at least as many). Within the
    /// tolerance but not zero means distinct keys were fewer than rows written, or rows are
    /// missing: confirm with a Reconcile or DQ run.
    pub shortfall_rows: u64,
}

/// Count the shadow of `table`, compare it with `expected`, and refuse an empty shadow over a
/// non-empty live table (a source read that returned nothing must not wipe the table). The
/// shortfall is exported (`dse_shadow_count_shortfall_rows`) and logged at warn when above 0.
pub async fn check_shadow_count(
    table: &str,
    job_id: u64,
    swap_target: &dyn SwapTarget,
    expected: ShadowExpectation,
) -> Result<ShadowCheck> {
    let shadow_rows = swap_target.count_rows(table, RawTarget::Shadow).await?;
    verify_shadow_count(table, shadow_rows, expected)?;
    if shadow_rows == 0 {
        let live = swap_target.count_rows(table, RawTarget::Live).await?;
        if live > 0 {
            return Err(Error::Backend(format!(
                "shadow count check failed for '{table}': the shadow is empty but live holds {live} rows; swap refused, the live raw table is untouched"
            )));
        }
    }
    let shortfall_rows = match expected {
        ShadowExpectation::Snapshot { written } => written.saturating_sub(shadow_rows),
        ShadowExpectation::AtLeast(_) => 0,
    };
    crate::ops_metrics::record_shadow_shortfall(table, shortfall_rows);
    if shortfall_rows > 0 {
        tracing::warn!(
            table,
            job_id,
            shadow_rows,
            shortfall_rows,
            "shadow holds fewer rows than the snapshot wrote (within tolerance); \
             confirm with a Reconcile or DQ run before trusting the swap"
        );
    }
    Ok(ShadowCheck {
        shadow_rows,
        shortfall_rows,
    })
}

pub struct FullJob;

impl FullJob {
    /// Prepare the shadow table and plan the snapshot splits (read in process by
    /// [`Self::run_all_chunks`]; nothing is enqueued).
    pub async fn plan(
        cfg: &FullJobConfig,
        source: &dyn EngineSource,
        swap_target: &dyn SwapTarget,
    ) -> Result<Vec<Split>> {
        swap_target.prepare_shadow(&cfg.table).await?;
        source
            .plan_snapshot_splits(cfg.job_id, &cfg.table, cfg.target_splits.max(1))
            .await
    }

    /// Prepare the shadow and the plan of snapshot job `cfg.job_id`. With `cfg.resume` and an
    /// unfinished progress record of this job whose shadow generation still tags the shadow,
    /// the shadow is kept and only the unread ranges of the recorded plan are returned.
    /// Otherwise the shadow is recreated under a fresh generation (so no older record can ever
    /// pair with it, whatever fails afterwards), the source is planned, and the new plan
    /// replaces any older record (an abandoned job's progress is dropped here).
    ///
    /// A stored record with a higher token than `cfg.resume`'s means another worker holds the
    /// table: `Err(StaleToken)` before anything is touched.
    pub async fn prepare(
        cfg: &FullJobConfig,
        source: &dyn EngineSource,
        swap_target: &dyn SwapTarget,
        captured_watermark_ms: Option<i64>,
    ) -> Result<SnapshotPlan> {
        use crate::snapshot_resume::{ProgressLog, SnapshotProgress};
        let stored = match &cfg.resume {
            Some(r) => crate::snapshot_resume::load(r, &cfg.table, cfg.job_id).await,
            None => None,
        };
        if let (Some(r), Some(s)) = (&cfg.resume, &stored)
            && s.token > r.token
        {
            tracing::error!(
                table = %cfg.table,
                job_id = cfg.job_id,
                token = r.token,
                stored_token = s.token,
                "snapshot progress has a newer token: another worker holds this table; stopping"
            );
            return Err(Error::StaleToken);
        }
        let keep = stored
            .as_ref()
            .filter(|s| s.resumable(cfg.job_id))
            .and_then(|s| s.progress.shadow.clone());
        let generation = shadow_generation(cfg);
        let kept = swap_target
            .prepare_shadow_for_job(&cfg.table, keep.as_deref(), &generation)
            .await?;
        let Some(r) = &cfg.resume else {
            let plan = source
                .plan_snapshot_splits(cfg.job_id, &cfg.table, cfg.target_splits.max(1))
                .await?;
            return Ok(SnapshotPlan {
                pieces: plan.iter().map(|s| (s.id, s.clone())).collect(),
                plan,
                resumed: false,
                resumed_rows: 0,
                captured_watermark_ms,
                log: None,
            });
        };
        if let (true, Some(s)) = (kept, &stored) {
            let p = s.progress.clone();
            let pieces = p.unread();
            tracing::warn!(
                table = %cfg.table,
                job_id = cfg.job_id,
                splits = p.plan.len(),
                finished_ranges = p.done_ranges(),
                finished_rows = p.rows,
                unread_pieces = pieces.len(),
                "snapshot resumed: the shadow and the finished ranges of the last attempt are kept"
            );
            // Catch up from the lower W: never later than what either capture saw.
            let w = match (p.captured_watermark_ms, captured_watermark_ms) {
                (Some(a), Some(b)) => Some(a.min(b)),
                (a, b) => a.or(b),
            };
            return Ok(SnapshotPlan {
                plan: p.plan.clone(),
                pieces,
                resumed: true,
                resumed_rows: p.rows,
                captured_watermark_ms: w,
                log: Some(Arc::new(ProgressLog::new(
                    Arc::clone(&r.store),
                    &cfg.table,
                    r.token,
                    p,
                ))),
            });
        }
        if keep.is_some() {
            tracing::warn!(
                table = %cfg.table,
                job_id = cfg.job_id,
                "snapshot progress found but its shadow is gone; reading the whole snapshot"
            );
        }
        let plan = source
            .plan_snapshot_splits(cfg.job_id, &cfg.table, cfg.target_splits.max(1))
            .await?;
        let log = Arc::new(ProgressLog::new(
            Arc::clone(&r.store),
            &cfg.table,
            r.token,
            SnapshotProgress {
                job_id: cfg.job_id,
                shadow: Some(generation),
                plan: plan.clone(),
                captured_watermark_ms,
                ..SnapshotProgress::default()
            },
        ));
        log.save().await?;
        Ok(SnapshotPlan {
            pieces: plan.iter().map(|s| (s.id, s.clone())).collect(),
            plan,
            resumed: false,
            resumed_rows: 0,
            captured_watermark_ms,
            log: Some(log),
        })
    }

    /// [`Self::plan`] and enqueue all `FullChunk` splits (for queue-driven readers,
    /// [`Self::run_one_chunk`]).
    pub async fn plan_and_enqueue(
        cfg: &FullJobConfig,
        source: &dyn EngineSource,
        swap_target: &dyn SwapTarget,
        work_queue: &dyn WorkQueue,
    ) -> Result<Vec<Split>> {
        let splits = Self::plan(cfg, source, swap_target).await?;
        for s in &splits {
            work_queue.enqueue(s.clone()).await?;
        }
        Ok(splits)
    }

    /// Execute one `FullChunk` split via `ReaderRuntime`, writing into `RawTarget::Shadow`
    /// with `__seq = encode(epoch, 0, 0)`.
    pub async fn run_one_chunk(
        cfg: &FullJobConfig,
        source: Arc<dyn EngineSource>,
        raw_writer: Arc<dyn RawWriter>,
        reader: &ReaderRuntime,
        simulate_crash: bool,
    ) -> Result<ReaderStepOutcome> {
        reader
            .poll_once(Self::chunk_handler(cfg, source, raw_writer), simulate_crash)
            .await
    }

    /// Read every planned split into the shadow with up to `cfg.readers` in-process readers
    /// scheduled by GSS (design 7.2: big first, stepped reads, idle readers take the unread
    /// tail of running pieces), under the bounds of [`ReaderRuntime::drain_pieces`]. Errors
    /// unless every split was read; returns the shadow row total.
    pub async fn run_all_chunks(
        cfg: &FullJobConfig,
        snap: &SnapshotPlan,
        source: &Arc<dyn EngineSource>,
        raw_writer: &Arc<dyn RawWriter>,
        reader: &ReaderRuntime,
        label: &str,
    ) -> Result<u64> {
        // Cuts are an optimisation: if the source cannot say, read each split in one statement.
        let cuts = match source.split_cuts(&cfg.table).await {
            Ok(c) => c,
            Err(e) => {
                tracing::warn!(table = %cfg.table, error = %e, "GSS: split cuts unknown; not cutting");
                crate::gss::SplitCuts::None
            }
        };
        let readers = cfg.readers.max(1).min(snap.pieces.len().max(1));
        let mut gss = crate::gss::GssConfig::for_readers(readers, cfg.fetch_rows);
        gss.cuts = cfg.snapshot_gss;
        let sched = crate::gss::GssScheduler::with_roots(snap.pieces.clone(), cuts.clone(), gss);
        let epoch = cfg.epoch;
        let src_name = source.source_name().to_string();
        let snapshot_seq = cfg.schema.snapshot_seq(epoch)?;
        let load_rows = cfg.load_rows.max(1);
        let step = |split: Split, attempt: u32, index: u32| {
            let (source, raw_writer) = (Arc::clone(source), Arc::clone(raw_writer));
            let src_name = src_name.clone();
            async move {
                let w = DirectWrite {
                    schema: &cfg.schema,
                    target: RawTarget::Shadow,
                    mode: "batch_full",
                    epoch,
                    src: &src_name,
                    job_id: cfg.job_id,
                    worker: &cfg.worker_id,
                    now_ms: source.current_time_ms(),
                };
                // Streamed in loads of about `load_rows` rows: memory stays bounded whatever
                // the step size (an unsteppable split is a whole split). A fresh label per
                // attempt, step and chunk: a retried piece rewrites its rows with the same key
                // and sequence, which the unique-key raw table merges.
                let mut reader = source.open_reader();
                let (mut parts, mut buffered, mut chunk, mut written) = (Vec::new(), 0, 0u32, 0);
                let mut eof = false;
                while !eof {
                    match reader.read(&split).await? {
                        Some(b) if b.num_rows() == 0 => continue,
                        Some(b) => {
                            buffered += b.num_rows();
                            parts.push(b);
                            if buffered < load_rows {
                                continue;
                            }
                        }
                        None => eof = true,
                    }
                    let label = format!(
                        "{}_full_{}_s{index}_c{chunk}_a{attempt}",
                        cfg.table, split.id
                    );
                    let batches = std::mem::take(&mut parts);
                    buffered = 0;
                    if let Some(batch) = w.build(label, Some(split.id), &batches, |b| {
                        Ok(vec![snapshot_seq; b.num_rows()])
                    })? {
                        written += raw_writer.write_raw(&batch).await?;
                        chunk += 1;
                    }
                }
                Ok(written)
            }
        };
        // A source that takes the `oracle:{source}` slot itself must not get a second one
        // from the readers (readers == limit would wait for each other until the slot TTL).
        let reader = &reader
            .clone()
            .with_source_gated_oracle(source.gates_oracle_slots());
        // Recorded after the piece's last load was acknowledged; a fenced write stops the job.
        let on_done = |range: crate::gss::GssDone, rows: u64| {
            let log = snap.log.clone();
            async move {
                match log {
                    Some(log) => log.record(&range, rows).await,
                    None => Ok(()),
                }
            }
        };
        let drain = reader
            .drain_pieces_with(label, &sched, readers, step, on_done)
            .await;
        let stats = sched.stats();
        if let Some(e) = &drain.failure {
            tracing::error!(
                table = %cfg.table,
                job_id = cfg.job_id,
                completed = drain.completed.len(),
                pieces = stats.pieces,
                splits = snap.plan.len(),
                resumed = snap.resumed,
                error = %e,
                "{label}: snapshot incomplete; shadow is NOT swapped, live is untouched \
                 (finished ranges are kept for a retry of this job)"
            );
        }
        let drain = drain.into_result()?;
        tracing::info!(
            table = %cfg.table,
            job_id = cfg.job_id,
            rows = drain.rows(),
            readers,
            pieces = stats.pieces,
            subdivisions = stats.subdivisions,
            statements = stats.steps,
            resumed = snap.resumed,
            resumed_rows = snap.resumed_rows,
            ?cuts,
            "{label}: snapshot written"
        );
        Ok(drain.rows().saturating_add(snap.resumed_rows))
    }

    fn chunk_handler(
        cfg: &FullJobConfig,
        source: Arc<dyn EngineSource>,
        raw_writer: Arc<dyn RawWriter>,
    ) -> impl FnOnce(Split) -> std::pin::Pin<Box<dyn std::future::Future<Output = Result<u64>> + Send>>
    {
        let epoch = cfg.epoch;
        let table = cfg.table.clone();
        let src_name = source.source_name().to_string();
        let schema = Arc::clone(&cfg.schema);
        let (job_id, worker) = (cfg.job_id, cfg.worker_id.clone());
        move |split: Split| {
            Box::pin(async move {
                let batches = source.read_split_all(&split).await?;
                let snapshot_seq = schema.snapshot_seq(epoch)?;
                let w = DirectWrite {
                    schema: &schema,
                    target: RawTarget::Shadow,
                    mode: "batch_full",
                    epoch,
                    src: &src_name,
                    job_id,
                    worker: &worker,
                    now_ms: source.current_time_ms(),
                };
                let Some(batch) = w.build(
                    format!("{table}_full_{}", split.id),
                    Some(split.id),
                    &batches,
                    |b| Ok(vec![snapshot_seq; b.num_rows()]),
                )?
                else {
                    return Ok(0);
                };
                raw_writer.write_raw(&batch).await
            })
        }
    }

    /// Note: `finalize` is handed only a lower bound (`expected_min_rows`); it cannot know the
    /// exact written count because the chunks may have been written by other processes or by an
    /// earlier attempt. Callers that ran every chunk themselves (`run_to_completion`, the
    /// DataInit Full+Incr path) call [`Self::check_shadow_before_swap`] with `Snapshot { written }` first.
    /// `FullFinalize`: verify shadow completeness against expected row count, acquire exclusive
    /// `WriteGate`, perform atomic shadow swap, release gate, and return backup retention record.
    pub async fn finalize(
        cfg: &FullJobConfig,
        expected_min_rows: u64,
        swap_target: &dyn SwapTarget,
        write_gate: &WriteGate,
        clock: &dyn Clock,
    ) -> Result<(SwapReceipt, BackupRetention)> {
        Self::finalize_with_lease(cfg, expected_min_rows, swap_target, write_gate, clock, None)
            .await
    }

    async fn finalize_with_lease(
        cfg: &FullJobConfig,
        expected_min_rows: u64,
        swap_target: &dyn SwapTarget,
        write_gate: &WriteGate,
        clock: &dyn Clock,
        lease: Option<&EnumeratorLease>,
    ) -> Result<(SwapReceipt, BackupRetention)> {
        let shadow_rows = swap_target
            .count_rows(&cfg.table, RawTarget::Shadow)
            .await?;
        if shadow_rows < expected_min_rows {
            return Err(Error::Backend(format!(
                "FullFinalize completeness check failed for '{}': shadow has {} rows, expected at least {}",
                cfg.table, shadow_rows, expected_min_rows
            )));
        }

        // Safe points: before taking the gate and once it is held, before the swap. From
        // `swap_shadow` on the job is past its point of no return: a cancel then waits for the
        // swap to finish and the job completes.
        let cancel = dse_core::CancelToken::current();
        cancel.check(&format!("before the swap of {}", cfg.table))?;
        let permit = write_gate
            .acquire_exclusive(
                &cfg.table,
                &cfg.worker_id,
                cfg.drain_timeout,
                Duration::ZERO,
            )
            .await?;
        let swap_res = async {
            if let Some(lease) = lease {
                lease.renew_now().await?;
            }
            permit.verify().await?;
            if lease.is_some_and(EnumeratorLease::is_lost) {
                return Err(Error::StaleToken);
            }
            cancel.check(&format!("before the swap of {}", cfg.table))?;
            // Point of no return. Errors after swap must go through recovery.
            cancel.seal();
            swap_target.swap_shadow(&cfg.table).await
        }
        .await;
        let _ = permit.release().await;
        let receipt = swap_res?;

        let now_ms = u64::try_from(clock.now().as_millis()).unwrap_or(u64::MAX);
        let retention = BackupRetention {
            table: cfg.table.clone(),
            swapped_at_ms: now_ms,
            retain_until_ms: retention_deadline_ms(now_ms, cfg.backup_retention),
        };
        Ok((receipt, retention))
    }

    /// Pre-swap count check (GO-13), kept apart from [`Self::finalize`] so the swap path stays
    /// small. Compares the shadow row count with what the plan says it must hold and refuses
    /// the swap (an error the job runner turns into a failure alert) on any mismatch.
    pub async fn check_shadow_before_swap(
        cfg: &FullJobConfig,
        swap_target: &dyn SwapTarget,
        expected: ShadowExpectation,
    ) -> Result<ShadowCheck> {
        check_shadow_count(&cfg.table, cfg.job_id, swap_target, expected).await
    }

    /// Convenience helper running `plan_and_enqueue` -> all chunks -> `finalize`.
    #[allow(clippy::too_many_arguments)]
    pub async fn run_to_completion(
        cfg: &FullJobConfig,
        source: Arc<dyn EngineSource>,
        raw_writer: Arc<dyn RawWriter>,
        swap_target: Arc<dyn SwapTarget>,
        work_queue: Arc<dyn WorkQueue>,
        reader: &ReaderRuntime,
        write_gate: &WriteGate,
        clock: &dyn Clock,
    ) -> Result<FullJobResult> {
        // Splits are read in process (GSS); the queue is not used for the snapshot.
        let _ = work_queue;
        let snap = Self::prepare(cfg, source.as_ref(), swap_target.as_ref(), None).await?;
        // GA-C2: finalize (and swap) only if every split completed.
        let label = format!("Full {} job {}", cfg.table, cfg.job_id);
        let total_rows =
            Self::run_all_chunks(cfg, &snap, &source, &raw_writer, reader, &label).await?;
        // The shadow was prepared empty by `plan_and_enqueue` and every split ran in this call.
        // `finalize` gets no lower bound: the tolerant check above already decided.
        let check = Self::check_shadow_before_swap(
            cfg,
            swap_target.as_ref(),
            ShadowExpectation::Snapshot {
                written: total_rows,
            },
        )
        .await?;
        let (swap_receipt, retention) =
            Self::finalize(cfg, 0, swap_target.as_ref(), write_gate, clock).await?;
        if let Some(log) = &snap.log {
            log.finish().await;
        }
        Ok(FullJobResult {
            splits_completed: snap.plan.len(),
            rows_written_to_shadow: total_rows,
            shadow_shortfall_rows: check.shortfall_rows,
            swap_receipt,
            retention,
        })
    }
}

// ===========================================================================
// 3. DataInit (design section 8.1–8.4): CDC, BatchIncr, Full
// ===========================================================================

#[derive(Debug, Clone)]
pub struct DataInitCdcConfig {
    pub table: String,
    pub worker_id: String,
    pub job_id: u64,
    pub target_splits: usize,
    pub drain_timeout: Duration,
    pub rewind_window: Duration,
    pub backup_retention: Duration,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DataInitPhase {
    Snapshotting,
    CatchUp,
    ReadyToSwap,
    PostSwapRewind,
    Done,
}

/// Step-by-step `DataInit` (CDC target) state machine implementing design 8.1 & 8.4:
/// 1. Capture `P = low_watermark` BEFORE snapshot (CDC keeps running uninterrupted).
/// 2. Snapshot chunks into `Shadow` (`__seq = encode(epoch, 0, 0)`).
/// 3. Catch up `log` (`epoch == current_epoch`, `SERIAL_ID > P`) to `Shadow`, then enable dual-apply.
/// 4. Acquire exclusive `WriteGate` (`table:{name}:write`), run final catch-up of already-logged
///    batches into `Shadow`, atomically swap `Live <-> Shadow`, disable dual-apply, release gate.
/// 5. Post-swap rewind replay of N minutes of log batches to the new `Live`.
/// 6. Record backup retention for the old table (now in `Shadow`).
pub struct DataInitCdcSession {
    cfg: DataInitCdcConfig,
    phase: DataInitPhase,
    captured_p: u64,
    snapshot_max_serial: u64,
    epoch: u32,
    pending_splits: Vec<Split>,
    /// Rows the snapshot writer reported so far (checked against the shadow before catch-up).
    snapshot_rows: u64,
    /// Shortfall seen by the pre-catch-up count check (see [`ShadowCheck`]).
    shadow_shortfall_rows: u64,
    dual_apply: Arc<Mutex<DualApplyState>>,
    shadow_applied_batch_id: u64,
    swap_time_ms: Option<i64>,
    swap_receipt: Option<SwapReceipt>,
    retention: Option<BackupRetention>,
    rewind_batches_replayed: usize,
}

impl DataInitCdcSession {
    /// Step 1: capture `P = low_watermark` BEFORE snapshot, prepare shadow, and plan splits.
    pub async fn begin(
        cfg: DataInitCdcConfig,
        cdc: &CdcStreamJob,
        source: &dyn EngineSource,
        swap_target: &dyn SwapTarget,
    ) -> Result<Self> {
        let captured_p = cdc.low_watermark();
        let epoch = cdc.epoch();
        swap_target.prepare_shadow(&cfg.table).await?;
        let pending_splits = source
            .plan_snapshot_splits(cfg.job_id, &cfg.table, cfg.target_splits.max(1))
            .await?;
        Ok(Self {
            cfg,
            phase: DataInitPhase::Snapshotting,
            captured_p,
            snapshot_max_serial: 0,
            epoch,
            pending_splits,
            snapshot_rows: 0,
            shadow_shortfall_rows: 0,
            dual_apply: cdc.dual_apply_handle(),
            shadow_applied_batch_id: 0,
            swap_time_ms: None,
            swap_receipt: None,
            retention: None,
            rewind_batches_replayed: 0,
        })
    }

    pub fn phase(&self) -> DataInitPhase {
        self.phase
    }

    pub fn captured_p(&self) -> u64 {
        self.captured_p
    }

    pub fn is_done(&self) -> bool {
        self.phase == DataInitPhase::Done
    }

    pub fn swap_receipt(&self) -> Option<&SwapReceipt> {
        self.swap_receipt.as_ref()
    }

    /// Rows the snapshot wrote beyond what the shadow held at the count check.
    pub fn shadow_shortfall_rows(&self) -> u64 {
        self.shadow_shortfall_rows
    }

    pub fn retention(&self) -> Option<&BackupRetention> {
        self.retention.as_ref()
    }

    pub fn rewind_batches_replayed(&self) -> usize {
        self.rewind_batches_replayed
    }

    /// Advance the `DataInit` state machine by one fine-grained step (allowing tests and
    /// simulations to interleave Oracle mutations and `CdcStream` ticks between every step!).
    #[allow(clippy::too_many_arguments)]
    pub async fn advance_step(
        &mut self,
        cdc: &CdcStreamJob,
        source: &dyn EngineSource,
        raw_writer: &dyn RawWriter,
        log_sink: &dyn LogSink,
        raw_applier: &dyn RawApplier,
        swap_target: &dyn SwapTarget,
        write_gate: &WriteGate,
        clock: &dyn Clock,
    ) -> Result<DataInitPhase> {
        // Safe point: each step before the swap starts. A step never stops halfway; after the
        // swap (`PostSwapRewind`) the session always runs to `Done`. A cancelled session aborts
        // (dual-apply off), so the stream stops writing Shadow.
        if matches!(
            self.phase,
            DataInitPhase::Snapshotting | DataInitPhase::CatchUp | DataInitPhase::ReadyToSwap
        ) && let Err(e) = dse_core::check_cancelled(&format!(
            "DataInit {} in phase {:?}",
            self.cfg.table, self.phase
        )) {
            self.abort();
            return Err(e);
        }
        match self.phase {
            DataInitPhase::Snapshotting => {
                // The split leaves `pending_splits` only once it is written: an error here
                // fails the step and a retried step re-reads the same split (GA-C2).
                if let Some(split) = self.pending_splits.last().cloned() {
                    let batches = source.read_split_all(&split).await?;
                    let snapshot_seq = cdc.schema().snapshot_seq(self.epoch)?;
                    let w = DirectWrite {
                        schema: cdc.schema(),
                        target: RawTarget::Shadow,
                        mode: "datainit",
                        epoch: self.epoch,
                        src: source.source_name(),
                        job_id: self.cfg.job_id,
                        worker: &self.cfg.worker_id,
                        now_ms: source.current_time_ms(),
                    };
                    if let Some(batch) = w.build(
                        format!("{}_datainit_snap_{}", self.cfg.table, split.id),
                        Some(split.id),
                        &batches,
                        |b| Ok(vec![snapshot_seq; b.num_rows()]),
                    )? {
                        self.snapshot_rows += raw_writer.write_raw(&batch).await?;
                    }
                    self.pending_splits.pop();
                }
                if self.pending_splits.is_empty() {
                    // The shadow holds only the snapshot now: it must not be short or empty.
                    self.shadow_shortfall_rows = check_shadow_count(
                        &self.cfg.table,
                        self.cfg.job_id,
                        swap_target,
                        ShadowExpectation::Snapshot {
                            written: self.snapshot_rows,
                        },
                    )
                    .await?
                    .shortfall_rows;
                    self.snapshot_max_serial =
                        source.max_serial_id(&self.cfg.table).await?.unwrap_or(0);
                    self.phase = DataInitPhase::CatchUp;
                }
            }
            DataInitPhase::CatchUp => {
                // Wait until any in-progress SwitchSource rewind has completed AND `log`/CDC has
                // reached at least `snapshot_max_serial` (the source's MAX(SERIAL_ID) when the
                // snapshot finished). Without this barrier, swapping while CDC lags behind the
                // snapshot allows an older pre-snapshot serial (`P < s < snapshot_max_serial`)
                // with `__seq = encode(epoch, s, sub) > encode(epoch, 0, 0)` to overwrite a newer
                // snapshot row and cause user-visible regression!
                let log_max_serial = log_sink
                    .max_serial_for_epoch(&self.cfg.table, self.epoch)
                    .await?;
                let caught_up_serial = cdc.high_watermark().max(log_max_serial);
                // A reached barrier whose uncapped apply still waits (e.g. for the write gate)
                // does not block: that apply runs as a dual apply once enabled below.
                if cdc.rewind_in_progress() || caught_up_serial < self.snapshot_max_serial {
                    return Ok(self.phase);
                }
                // Apply all log batches up to max(cdc.last_batch_id, log.max_batch_id) with
                // epoch == self.epoch & SERIAL_ID > P (covers batches from a crashed prior pod too),
                // routed through bounded apply_range_capped so wide catch-up intervals are split
                // into memory-bounded chunks rather than one unbounded INSERT .. SELECT.
                let log_max = log_sink.max_batch_id(&self.cfg.table).await?;
                let latest = cdc.last_batch_id().max(log_max);
                let from_batch = self.shadow_applied_batch_id.saturating_add(1);
                if latest >= from_batch {
                    let req = ApplyRequest {
                        table: self.cfg.table.clone(),
                        target: RawTarget::Shadow,
                        batch_id_from: from_batch,
                        batch_id_to: latest,
                        epoch_filter: Some(self.epoch),
                        min_serial_exclusive: Some(self.captured_p),
                        job_id: self.cfg.job_id,
                        key_bucket: None,
                    };
                    crate::cdc::apply_range_capped(raw_applier, &req, cdc.apply_max_rows(), || {
                        std::future::ready(dse_core::check_cancelled(&format!(
                            "DataInit {} shadow catch-up",
                            self.cfg.table
                        )))
                    })
                    .await?;
                    self.shadow_applied_batch_id = latest;
                }
                // Enable dual-apply so all subsequent CDC applies write to BOTH Live and Shadow
                if let Ok(mut g) = self.dual_apply.lock() {
                    *g = DualApplyState {
                        active: true,
                        epoch: self.epoch,
                        min_serial_exclusive: self.captured_p,
                    };
                }
                self.phase = DataInitPhase::ReadyToSwap;
            }
            DataInitPhase::ReadyToSwap => {
                // Acquire exclusive WriteGate (blocks new writers and drains in-flight writers)
                let permit = write_gate
                    .acquire_exclusive(
                        &self.cfg.table,
                        &self.cfg.worker_id,
                        self.cfg.drain_timeout,
                        Duration::ZERO,
                    )
                    .await?;
                // Last safe point, once the gate is held (a cancel may have arrived while it
                // drained the writers). From the swap on, the job is past its point of no
                // return: the token is sealed so a later error is retried, never cancelled.
                let cancel = dse_core::CancelToken::current();
                if let Err(e) =
                    cancel.check(&format!("DataInit {} before the swap", self.cfg.table))
                {
                    self.abort();
                    let _ = permit.release().await;
                    return Err(e);
                }

                // While holding exclusive gate, ensure Shadow has caught up to every batch
                // in `log` beyond `shadow_applied_batch_id` (bounded via `apply_range_capped`
                // with lease/permit/cancel checks before each chunk) so zero user-visible
                // regression can occur on swap!
                let mut swap_started = false;
                let mut final_applied_to = self.shadow_applied_batch_id;
                let swap_res = async {
                    let log_max = log_sink.max_batch_id(&self.cfg.table).await?;
                    let latest_applied = cdc.applied_batch_id().max(log_max);
                    let from_batch = self.shadow_applied_batch_id.saturating_add(1);
                    if latest_applied >= from_batch {
                        let req = ApplyRequest {
                            table: self.cfg.table.clone(),
                            target: RawTarget::Shadow,
                            batch_id_from: from_batch,
                            batch_id_to: latest_applied,
                            epoch_filter: Some(self.epoch),
                            min_serial_exclusive: Some(self.captured_p),
                            job_id: self.cfg.job_id,
                            key_bucket: None,
                        };
                        crate::cdc::apply_range_capped(
                            raw_applier,
                            &req,
                            cdc.apply_max_rows(),
                            || async {
                                cdc.renew_lease().await?;
                                permit.verify().await?;
                                cdc.check_owner()?;
                                cancel.check(&format!(
                                    "DataInit {} final shadow catch-up",
                                    self.cfg.table
                                ))?;
                                Ok(())
                            },
                        )
                        .await?;
                        final_applied_to = latest_applied;
                    }

                    cdc.renew_lease().await?;
                    permit.verify().await?;
                    cdc.check_owner()?;
                    cancel.check(&format!("DataInit {} before the swap", self.cfg.table))?;
                    cancel.seal();
                    swap_started = true;
                    swap_target.swap_shadow(&self.cfg.table).await
                }
                .await;
                self.shadow_applied_batch_id = final_applied_to;
                if matches!(&swap_res, Err(Error::Cancelled(_))) {
                    self.abort();
                } else if swap_started && let Ok(mut dual) = self.dual_apply.lock() {
                    // A failed acknowledgement can still mean the swap committed.
                    dual.active = false;
                }
                let _ = permit.release().await;

                let receipt = swap_res?;
                let swap_src_ms = source.current_time_ms();
                let now_ms = u64::try_from(clock.now().as_millis()).unwrap_or(u64::MAX);
                self.swap_time_ms = Some(swap_src_ms);
                self.swap_receipt = Some(receipt);
                self.retention = Some(BackupRetention {
                    table: self.cfg.table.clone(),
                    swapped_at_ms: now_ms,
                    retain_until_ms: retention_deadline_ms(now_ms, self.cfg.backup_retention),
                });
                self.phase = DataInitPhase::PostSwapRewind;
            }
            DataInitPhase::PostSwapRewind => {
                // Post-swap N-minute rewind replay (design 8.1 step 6): idempotent second safety net
                let swap_ms = self
                    .swap_time_ms
                    .unwrap_or_else(|| source.current_time_ms());
                let rewind_ms = i64::try_from(self.cfg.rewind_window.as_millis()).unwrap_or(0);
                let since_ms = swap_ms.saturating_sub(rewind_ms);
                let batch_ids = log_sink.batch_ids_since(&self.cfg.table, since_ms).await?;
                if let (Some(&min_b), Some(&max_b)) = (batch_ids.first(), batch_ids.last()) {
                    let permit = write_gate
                        .acquire_shared(&self.cfg.table, &self.cfg.worker_id)
                        .await?;
                    let req = ApplyRequest {
                        table: self.cfg.table.clone(),
                        target: RawTarget::Live,
                        batch_id_from: min_b,
                        batch_id_to: max_b,
                        epoch_filter: Some(self.epoch),
                        min_serial_exclusive: Some(self.captured_p),
                        job_id: self.cfg.job_id,
                        key_bucket: None,
                    };
                    let res = crate::cdc::apply_range_capped(
                        raw_applier,
                        &req,
                        cdc.apply_max_rows(),
                        || std::future::ready(permit.guard().check()),
                    )
                    .await;
                    let _ = permit.release().await;
                    res?;
                    self.rewind_batches_replayed = batch_ids.len();
                }
                self.phase = DataInitPhase::Done;
            }
            DataInitPhase::Done => {}
        }
        Ok(self.phase)
    }

    /// Abort cleanly if DataInit is cancelled (disables dual-apply).
    pub fn abort(&mut self) {
        if let Ok(mut g) = self.dual_apply.lock() {
            g.active = false;
        }
        self.phase = DataInitPhase::Done;
    }
}

/// `DataInit` for a `BatchIncr` target table (design section 8.2):
/// 1. Capture `W = MAX(watermark)` before snapshot.
/// 2. Snapshot source into `Shadow` (`__seq = encode(epoch, 0, 0)`).
/// 3. Catch up `Shadow` with incremental window `> W - overlap`.
/// 4. Swap under the exclusive `WriteGate`, then reset the watermark to `W - overlap`
///    before releasing the enumerator lease held across catch-up and swap.
pub struct DataInitIncrJob;

impl DataInitIncrJob {
    /// [`Self::run_reporting`] without the shadow shortfall.
    #[allow(clippy::too_many_arguments)]
    pub async fn run(
        incr_cfg: &BatchIncrConfig,
        full_cfg: &FullJobConfig,
        leases: Arc<dyn LeaseStore>,
        source: Arc<dyn EngineSource>,
        raw_writer: Arc<dyn RawWriter>,
        swap_target: Arc<dyn SwapTarget>,
        state_store: Arc<dyn StateStore>,
        work_queue: Arc<dyn WorkQueue>,
        reader: &ReaderRuntime,
        write_gate: &WriteGate,
        clock: &dyn Clock,
    ) -> Result<(SwapReceipt, BackupRetention)> {
        let (receipt, retention, _) = Self::run_reporting(
            incr_cfg,
            full_cfg,
            leases,
            source,
            raw_writer,
            swap_target,
            state_store,
            work_queue,
            reader,
            write_gate,
            clock,
        )
        .await?;
        Ok((receipt, retention))
    }

    /// Runs the job; the third value is the shadow shortfall of the pre-catch-up count check
    /// (see [`ShadowCheck`]).
    #[allow(clippy::too_many_arguments)]
    pub async fn run_reporting(
        incr_cfg: &BatchIncrConfig,
        full_cfg: &FullJobConfig,
        leases: Arc<dyn LeaseStore>,
        source: Arc<dyn EngineSource>,
        raw_writer: Arc<dyn RawWriter>,
        swap_target: Arc<dyn SwapTarget>,
        state_store: Arc<dyn StateStore>,
        work_queue: Arc<dyn WorkQueue>,
        reader: &ReaderRuntime,
        write_gate: &WriteGate,
        clock: &dyn Clock,
    ) -> Result<(SwapReceipt, BackupRetention, u64)> {
        // 1. Capture W before snapshot (a resumed snapshot keeps its first attempt's W: the
        //    ranges it already read were read after that W, not after a new one). An empty
        //    numeric table starts at the floor (negative values stay readable), not at 0.
        let fresh_w = match source.max_watermark(&full_cfg.table).await? {
            Some(w) => w,
            None if incr_cfg.kind()?.is_number() => incr_cfg.kind()?.floor(),
            None => 0,
        };

        // 2. Snapshot source into Shadow
        // Read in process (GSS): the queue stays free for the catch-up round's window splits.
        let snap = FullJob::prepare(
            full_cfg,
            source.as_ref(),
            swap_target.as_ref(),
            Some(fresh_w),
        )
        .await?;
        let captured_w = snap.captured_watermark_ms.unwrap_or(fresh_w);
        // Every split must complete before the catch-up and swap (GA-C2).
        let label = format!("DataInit {} job {}", full_cfg.table, full_cfg.job_id);
        let snapshot_rows =
            FullJob::run_all_chunks(full_cfg, &snap, &source, &raw_writer, reader, &label).await?;
        // The shadow was just prepared empty and holds only the snapshot here. After the
        // catch-up round it cannot be compared any more (catch-up upserts add keys and
        // soft-delete others), hence the check is here and `finalize` below gets no bound.
        let shortfall = FullJob::check_shadow_before_swap(
            full_cfg,
            swap_target.as_ref(),
            ShadowExpectation::Snapshot {
                written: snapshot_rows,
            },
        )
        .await?
        .shortfall_rows;

        // 3. Catch up Shadow from (W - overlap) to source_now
        let overlap_ms = incr_cfg.overlap_pos()?;
        let catchup_from = captured_w.saturating_sub(overlap_ms);
        let Some(mut lease) = EnumeratorLease::acquire(
            leases,
            &incr_cfg.table,
            &incr_cfg.worker_id,
            incr_cfg.lease_ttl,
        )
        .await?
        else {
            return Err(Error::Busy);
        };
        lease.start_background_renewal((incr_cfg.lease_ttl / 3).max(Duration::from_millis(1)));
        let result = async {
            let catchup_to = incr_cfg
                .source_top(source.as_ref(), false)
                .await?
                .unwrap_or(captured_w);
            BatchIncrJob::run_leased_round(
                incr_cfg,
                &lease,
                Arc::clone(&source),
                raw_writer,
                Arc::clone(&state_store),
                work_queue,
                reader,
                write_gate,
                RawTarget::Shadow,
                Some((catchup_from, Some(catchup_to))),
            )
            .await?;

            let mut saved = match state_store.load(&incr_cfg.table).await? {
                Some(cp) => TableCheckpointState::from_json(&cp.state)?,
                None => TableCheckpointState::default(),
            };
            saved.incr_watermark_ms = Some(catchup_from);
            saved.source_name = source.source_name().to_string();
            let cp = Checkpoint {
                table: incr_cfg.table.clone(),
                token: lease.fencing_token(),
                state: saved.to_json()?,
            };

            let swapped = FullJob::finalize_with_lease(
                full_cfg,
                0,
                swap_target.as_ref(),
                write_gate,
                clock,
                Some(&lease),
            )
            .await?;
            lease.renew_now().await?;
            state_store.save_batch(&[cp]).await?;
            if let Some(log) = &snap.log {
                log.finish().await;
            }
            Ok::<_, Error>(swapped)
        }
        .await;
        let released = lease.release().await;
        let (receipt, retention) = result?;
        released?;

        Ok((receipt, retention, shortfall))
    }
}

// ===========================================================================
// 4. SwitchSource (light, design section 9)
// ===========================================================================

#[derive(Debug, Clone)]
pub struct SwitchSourceResult {
    pub old_epoch: u32,
    pub new_epoch: u32,
    pub new_source_name: String,
    pub start_serial_hw: u64,
    /// The full plan (rewind start, coverage point, apply barrier).
    pub plan: SwitchPlan,
}

/// Lightweight `SwitchSource` (design section 9), following the rules in [`crate::switch`]:
/// 1. Take the old stream's coverage point, stop its enumerator and release its lease.
/// 2. Plan the switch: `epoch + 1`, rewind start `T0 = min(now, coverage) - rewind` (the
///    rewind validated against `max_transaction_duration`), new high watermark at the
///    predecessor of the first serial created at or after `T0`, apply barrier at the new
///    source's `MAX(SERIAL_ID)`.
/// 3. Persist the new checkpoint under a fresh lease and start the new `CdcStreamJob`, which
///    drains `[start_serial_hw + 1 ..= switch_max_serial]` into `log` (open serials become
///    holes) before applying it to `raw` in one range, so `epoch + 1` never causes a transient
///    time-travel regression on `raw_v`.
#[allow(clippy::too_many_arguments)]
pub async fn switch_source_light(
    old_cdc: CdcStreamJob,
    new_cfg: CdcStreamConfig,
    rewind: RewindPolicy,
    leases: Arc<dyn LeaseStore>,
    new_source: Arc<dyn EngineSource>,
    log_sink: Arc<dyn LogSink>,
    raw_applier: Arc<dyn RawApplier>,
    state_store: Arc<dyn StateStore>,
    work_queue: Arc<dyn WorkQueue>,
    write_gate: WriteGate,
    notifier: Arc<dyn Notifier>,
    pause: PauseController,
    shutdown: ShutdownSignal,
    clock: Arc<dyn Clock>,
    dual_apply: Arc<Mutex<DualApplyState>>,
) -> Result<(CdcStreamJob, SwitchSourceResult)> {
    rewind.validate()?;
    let table = old_cdc.table().to_string();
    let schema = Arc::clone(old_cdc.schema());
    let coverage = old_cdc.coverage_ms();
    let current = TableCheckpointState {
        source_name: old_cdc.source_name().to_string(),
        epoch: old_cdc.epoch(),
        last_batch_id: old_cdc.last_batch_id(),
        applied_batch_id: old_cdc.applied_batch_id(),
        switch_hole_audit: old_cdc.switch_hole_audit().to_vec(),
        ..TableCheckpointState::default()
    };

    // 1. Stop old enumerator and release its lease
    old_cdc.graceful_shutdown().await?;

    // 2. Plan from the old stream's coverage point
    let now_ms = i64::try_from(clock.now().as_millis()).unwrap_or(i64::MAX);
    let mut plan = plan_switch(
        &current,
        &schema,
        new_source.as_ref(),
        rewind,
        RewindAnchor::Coverage(coverage),
        now_ms,
    )
    .await?;

    // 3. Acquire a fresh lease to write the incremented-epoch checkpoint with a newer fencing token
    let Some(switch_lease) = EnumeratorLease::acquire(
        Arc::clone(&leases),
        &table,
        &new_cfg.worker_id,
        new_cfg.lease_ttl,
    )
    .await?
    else {
        return Err(Error::Busy);
    };
    // The switch completes when the new checkpoint is saved: the switch hole (Q56) is closed
    // `max_transaction_duration` after this.
    plan.mark_switched_at(i64::try_from(clock.now().as_millis()).unwrap_or(i64::MAX));
    plan.save(state_store.as_ref(), &table, &switch_lease)
        .await?;
    switch_lease.release().await?;

    // 4. Start new CdcStreamJob on new_source; it restores the apply barrier from the
    //    checkpoint, so the rewind window is applied in one range.
    let new_job = CdcStreamJob::start(
        new_cfg,
        leases,
        Arc::clone(&new_source),
        log_sink,
        raw_applier,
        state_store,
        work_queue,
        write_gate,
        notifier,
        pause,
        shutdown,
        clock,
        dual_apply,
    )
    .await?
    .ok_or(Error::Busy)?;

    let res = SwitchSourceResult {
        old_epoch: plan.old_epoch,
        new_epoch: plan.new_epoch,
        new_source_name: plan.new_source.clone(),
        start_serial_hw: plan.start_serial_hw,
        plan,
    };
    Ok((new_job, res))
}

#[cfg(test)]
mod watermark_seq_tests {
    use super::*;
    use crate::row::Datum;
    use crate::{NUMBER_WATERMARK_LIMIT, WatermarkKind};
    use arrow::datatypes::{DataType, TimeUnit};

    const OFFSET: u64 = NUMBER_WATERMARK_LIMIT as u64;

    #[test]
    /// Review rv-incr #5: extreme explicit windows neither overflow nor exceed `max_splits`,
    /// and the windows stay contiguous from `from` to `to`.
    fn round_windows_extreme_bounds_do_not_overflow_and_stay_capped() {
        for (from, to) in [
            (i64::MIN, 0),
            (i64::MIN, i64::MAX),
            (-5, i64::MAX),
            (0, i64::MAX),
        ] {
            for max_splits in [1, 2, 8] {
                let w = plan_round_windows(
                    RoundShape::RangeSplits,
                    Some(from),
                    Some(to),
                    1,
                    max_splits,
                );
                assert!(
                    !w.is_empty() && w.len() as i64 <= max_splits,
                    "{from}..{to}/{max_splits}: {}",
                    w.len()
                );
                assert_eq!(w.first().unwrap().0, Some(from));
                assert_eq!(w.last().unwrap().1, Some(to));
                for pair in w.windows(2) {
                    assert_eq!(pair[0].1, pair[1].0, "contiguous");
                    assert!(pair[0].0 < pair[0].1, "non-empty");
                }
            }
        }
    }

    #[test]
    fn round_windows_single_read_is_one_statement_range_splits_are_capped() {
        // Unindexed: one window whatever its width; a number has an open top.
        assert_eq!(
            plan_round_windows(RoundShape::SingleRead, Some(98), None, 1, 8),
            vec![(Some(98), None)]
        );
        assert_eq!(
            plan_round_windows(RoundShape::SingleRead, None, None, 1, 8),
            vec![(None, None)]
        );
        assert_eq!(
            plan_round_windows(
                RoundShape::SingleRead,
                Some(0),
                Some(86_400_000),
                3_600_000,
                8
            ),
            vec![(Some(0), Some(86_400_000))]
        );
        // Indexed: spans of max_span, at most max_splits, covering (from, to] exactly.
        let w = plan_round_windows(RoundShape::RangeSplits, Some(0), Some(1000), 1, 8);
        assert_eq!(w.len(), 8);
        assert_eq!(w.first().unwrap().0, Some(0));
        assert_eq!(w.last().unwrap().1, Some(1000));
        assert!(w.windows(2).all(|p| p[0].1 == p[1].0));
        let w = plan_round_windows(
            RoundShape::RangeSplits,
            Some(0),
            Some(7_200_000),
            3_600_000,
            8,
        );
        assert_eq!(w.len(), 2);
        assert_eq!(
            plan_round_windows(RoundShape::RangeSplits, None, Some(5), 1, 8),
            vec![(None, Some(5))]
        );
    }

    #[test]
    fn numeric_seq_orders_negatives_decimals_and_refuses_19_digits() {
        let int = DataType::Int64;
        assert_eq!(seq_order(&Datum::Int(0), &int).unwrap(), OFFSET);
        assert_eq!(seq_order(&Datum::Int(-5), &int).unwrap(), OFFSET - 5);
        assert_eq!(seq_order(&Datum::Int(7), &int).unwrap(), OFFSET + 7);
        let max = NUMBER_WATERMARK_LIMIT - 1;
        assert_eq!(seq_order(&Datum::Int(-max), &int).unwrap(), 1);
        assert_eq!(seq_order(&Datum::Int(max), &int).unwrap(), 2 * OFFSET - 1);
        const { assert!(2 * OFFSET - 1 < 1 << 63) };
        // 19 digits: refused, never truncated.
        assert!(seq_order(&Datum::Int(NUMBER_WATERMARK_LIMIT), &int).is_err());
        assert!(seq_order(&Datum::Int(i64::MIN), &int).is_err());

        // NUMBER(10, 2): the value times 100, order kept across signs.
        let dec = DataType::Decimal128(10, 2);
        let d = |v: i128| Datum::Decimal { value: v, scale: 2 };
        let vals = [-12_345, -1, 0, 1, 250, 99_999_999];
        let orders: Vec<u64> = vals
            .iter()
            .map(|v| seq_order(&d(*v), &dec).unwrap())
            .collect();
        assert!(orders.windows(2).all(|w| w[0] < w[1]), "{orders:?}");
        assert_eq!(orders[4], OFFSET + 250);
        // Over the declared precision: refused.
        assert!(seq_order(&d(10_000_000_000), &dec).is_err());
        assert!(seq_order(&Datum::Null, &dec).is_err());
    }

    #[test]
    fn time_seq_keeps_microseconds_and_is_never_below_the_old_millisecond_order() {
        let ts = DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into()));
        let a = 1_766_000_000_123_456_i64;
        let b = a + 1; // same millisecond
        let oa = seq_order(&Datum::Timestamp(a), &ts).unwrap();
        let ob = seq_order(&Datum::Timestamp(b), &ts).unwrap();
        assert_eq!(oa, a as u64);
        assert!(oa < ob, "two values in one millisecond no longer tie");
        // Compatibility: the old order (milliseconds times 1000) is never above the new one.
        let old = (a.div_euclid(1000) * 1000) as u64;
        assert!(old <= oa && old < ob);
        // DATE (days) and pre-1970 values.
        assert_eq!(
            seq_order(&Datum::Date(1), &DataType::Date32).unwrap(),
            86_400_000_000
        );
        assert!(seq_order(&Datum::Timestamp(-1), &ts).is_err());
    }

    #[test]
    fn watermark_kind_refuses_strings_floats_and_wide_numbers() {
        assert_eq!(
            WatermarkKind::of(&DataType::Decimal128(18, 4)).unwrap(),
            WatermarkKind::Number {
                precision: 18,
                scale: 4
            }
        );
        assert_eq!(
            WatermarkKind::of(&DataType::Date32).unwrap(),
            WatermarkKind::Time
        );
        let err = WatermarkKind::of(&DataType::Utf8).unwrap_err().to_string();
        assert!(err.contains("strings cannot be sequence columns"), "{err}");
        assert!(WatermarkKind::of(&DataType::Decimal128(19, 0)).is_err());
        assert!(WatermarkKind::of(&DataType::Decimal128(38, 10)).is_err());
        assert!(WatermarkKind::of(&DataType::Decimal128(10, -2)).is_err());
        assert!(WatermarkKind::of(&DataType::Float64).is_err());

        // `with_watermark` refuses a VARCHAR seq_column when the table is described.
        let s = crate::testkit::lot_schema("t");
        let err = (*s)
            .clone()
            .with_watermark(crate::testkit::LOT_ID)
            .unwrap_err()
            .to_string();
        assert!(err.contains("LOT_ID") && err.contains("strings"), "{err}");
    }

    #[test]
    fn watermark_positions_are_scaled_integers_for_numbers() {
        let k = WatermarkKind::Number {
            precision: 10,
            scale: 2,
        };
        let dt = DataType::Decimal128(10, 2);
        let pos = |d: &Datum| crate::row::datum_watermark_pos(d, &dt, k);
        assert_eq!(
            pos(&Datum::Decimal {
                value: -150,
                scale: 2
            }),
            Some(-150)
        );
        assert_eq!(
            pos(&Datum::Decimal {
                value: 15,
                scale: 1
            }),
            Some(150)
        );
        assert_eq!(pos(&Datum::Int(3)), Some(300));
        assert_eq!(pos(&Datum::Null), None);
        let ts = DataType::Timestamp(TimeUnit::Microsecond, None);
        assert_eq!(
            crate::row::datum_watermark_pos(&Datum::Timestamp(5_999), &ts, WatermarkKind::Time),
            Some(5)
        );
    }
}

#[cfg(test)]
mod tests {
    use super::{DataInitCdcConfig, DataInitCdcSession, DataInitPhase, completed_prefix_end};
    use crate::cdc::{CdcStreamConfig, CdcStreamJob, DualApplyState};
    use crate::fakes::{FakeDoris, FakeOracle};
    use crate::runtime::{PauseController, ShutdownSignal};
    use crate::traits::{ApplyReceipt, ApplyRequest, RawApplier, RawTarget};
    use crate::write_gate::WriteGate;
    use crate::{ManualClock, MemoryNotifier};
    use async_trait::async_trait;
    use dse_coord_local::Local;
    use dse_core::Result;
    use std::collections::BTreeMap;
    use std::sync::{Arc, Mutex};
    use std::time::Duration;

    /// GA-C1: the watermark may only cover the contiguous prefix of completed windows.
    #[test]
    fn watermark_stops_at_first_unread_window() {
        let windows = [(1, 10), (2, 20), (3, 30)];
        let done = |ids: &[u64]| ids.iter().map(|&i| (i, 0)).collect::<BTreeMap<_, _>>();
        assert_eq!(completed_prefix_end(&windows, &done(&[1, 2, 3])), Some(30));
        assert_eq!(completed_prefix_end(&windows, &done(&[1, 3])), Some(10));
        assert_eq!(completed_prefix_end(&windows, &done(&[2, 3])), None);
        assert_eq!(completed_prefix_end(&windows, &done(&[])), None);
        assert_eq!(completed_prefix_end(&[], &done(&[])), None);
    }

    struct RecordingApplier {
        inner: Arc<FakeDoris>,
        recorded: Mutex<Vec<ApplyRequest>>,
    }

    #[async_trait]
    impl RawApplier for RecordingApplier {
        async fn apply_log_to_raw(&self, req: &ApplyRequest) -> Result<ApplyReceipt> {
            self.recorded.lock().unwrap().push(req.clone());
            self.inner.apply_log_to_raw(req).await
        }

        async fn count_log_rows(&self, req: &ApplyRequest) -> Result<Option<u64>> {
            self.inner.count_log_rows(req).await
        }
    }

    /// Audit #3 H9: CDC DataInit shadow catch-up must split wide retained log intervals into
    /// bounded chunks via `apply_range_capped` instead of issuing one unbounded apply, and
    /// `ReadyToSwap` must only apply the delta beyond `shadow_applied_batch_id`.
    #[tokio::test]
    async fn datainit_shadow_catchup_splits_wide_range_into_bounded_chunks() {
        let table = "mfg__lot_h9";
        let schema = crate::testkit::lot_schema(table);
        let clock = Arc::new(ManualClock::new(1_700_000_000_000));
        let coord = Arc::new(Local::new(Arc::clone(&clock) as _));
        let oracle = FakeOracle::new("ora_a", Arc::clone(&clock) as _);
        let doris = FakeDoris::new();
        let applier = Arc::new(RecordingApplier {
            inner: Arc::clone(&doris),
            recorded: Mutex::new(Vec::new()),
        });
        let notifier = Arc::new(MemoryNotifier::new());
        let pause = PauseController::new();
        let shutdown = ShutdownSignal::new();
        let write_gate = WriteGate::new(
            Arc::clone(&coord) as _,
            Arc::clone(&coord) as _,
            Arc::clone(&notifier) as _,
            Arc::clone(&clock) as _,
            4,
            Duration::from_secs(30),
        );
        let dual_apply = Arc::new(Mutex::new(DualApplyState::default()));

        let mut cdc_cfg = CdcStreamConfig::default_for(schema, "w1");
        cdc_cfg.apply_max_rows = 10;
        cdc_cfg.trigger.max_rows = 5;
        cdc_cfg.trigger.max_wait = Duration::ZERO;
        cdc_cfg.checkpoint_interval = Duration::ZERO;
        let mut cdc = CdcStreamJob::start(
            cdc_cfg,
            Arc::clone(&coord) as _,
            Arc::clone(&oracle) as _,
            Arc::clone(&doris) as _,
            Arc::clone(&doris) as _,
            Arc::clone(&coord) as _,
            Arc::clone(&coord) as _,
            write_gate.clone(),
            Arc::clone(&notifier) as _,
            pause,
            shutdown,
            Arc::clone(&clock) as _,
            dual_apply,
        )
        .await
        .unwrap()
        .expect("cdc stream should acquire lease");

        // Seed 5 initial rows and sync them through CDC so P = 5.
        for i in 1..=5 {
            oracle.insert(table, format!("INIT_{i}"), i * 10).unwrap();
        }
        cdc.step_once(false).await.unwrap();

        // Begin DataInit (captures P = 5).
        let mut session = DataInitCdcSession::begin(
            DataInitCdcConfig {
                table: table.into(),
                worker_id: "w1".into(),
                job_id: 77,
                target_splits: 2,
                drain_timeout: Duration::from_secs(5),
                rewind_window: Duration::from_secs(0),
                backup_retention: Duration::from_secs(60),
            },
            &cdc,
            oracle.as_ref(),
            doris.as_ref(),
        )
        .await
        .unwrap();

        // Insert 40 CDC rows (> apply_max_rows = 10) across multiple batches while snapshotting.
        for i in 1..=40 {
            oracle
                .insert(table, format!("CDC_{i:02}"), i * 100)
                .unwrap();
            if i % 8 == 0 {
                clock.advance(Duration::from_secs(1));
                cdc.step_once(false).await.unwrap();
            }
        }
        clock.advance(Duration::from_secs(1));
        cdc.step_once(false).await.unwrap();

        // Drive Snapshotting -> CatchUp -> ReadyToSwap -> PostSwapRewind -> Done.
        let mut steps = 0;
        while !session.is_done() {
            steps += 1;
            assert!(steps < 32, "DataInit did not converge");
            let phase = session
                .advance_step(
                    &cdc,
                    oracle.as_ref(),
                    doris.as_ref(),
                    doris.as_ref(),
                    applier.as_ref(),
                    doris.as_ref(),
                    &write_gate,
                    clock.as_ref(),
                )
                .await
                .unwrap();
            if phase == DataInitPhase::CatchUp {
                clock.advance(Duration::from_secs(1));
                cdc.step_once(false).await.unwrap();
            }
        }

        let recorded = applier.recorded.lock().unwrap().clone();
        let shadow_calls: Vec<_> = recorded
            .iter()
            .filter(|r| r.target == RawTarget::Shadow)
            .collect();
        assert!(
            shadow_calls.len() > 1,
            "expected wide shadow catch-up to be split into multiple bounded chunks, got {shadow_calls:?}"
        );
        assert!(
            shadow_calls.iter().all(|r| r.key_bucket.is_some()),
            "expected every wide shadow catch-up chunk to carry a key_bucket bound, got {shadow_calls:?}"
        );
        // Every chunk covered the same wide batch window without a redundant full re-apply in ReadyToSwap.
        let total_buckets = shadow_calls[0].key_bucket.unwrap().1 as usize;
        assert_eq!(
            shadow_calls.len(),
            total_buckets,
            "ReadyToSwap must not re-apply already-caught-up batches when no new batches arrived"
        );

        // Final Live table has all 5 initial rows + all 40 CDC rows = 45 rows.
        assert_eq!(doris.raw_v(table).len(), 45);
    }
}
