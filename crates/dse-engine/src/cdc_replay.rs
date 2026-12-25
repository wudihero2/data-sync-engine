//! Bounded Oracle CDC Replay of a serial range (design 10; review GA-O8 / GC-05).
//!
//! `replay_cdc_range` re-reads the committed CDC rows with `from <= SERIAL_ID <= to` from the
//! source, in chunks of at most `chunk_serials` serials (one bounded `SplitPayload::Serial`
//! read each, the same statement the stream's backlog readers use), and writes each chunk to
//! `log` as a new batch, stamped exactly as the stream stamps it (same `seq`, so re-applying a
//! replayed row can never overwrite a newer raw version). It does not touch the stream's
//! checkpoint and never applies: the caller applies the written batch range afterwards unless
//! the Replay targets the log only.
//!
//! Serial mode only: time-capture tables are refused before this is called.
use crate::payload::{CdcColumnsView, LogMeta, TableSchema, gather};
use crate::traits::{EngineSource, LogBatch, LogSink};
use arrow::array::ArrayRef;
use dse_core::seq;
use dse_core::snowflake::Snowflake;
use dse_core::{Error, Result, Split, SplitPayload};
use std::sync::Arc;

/// Default serials per source read.
pub const DEFAULT_REPLAY_CHUNK_SERIALS: u64 = 5_000;
/// Largest serials per source read (bounds the rows held in memory per chunk).
pub const MAX_REPLAY_CHUNK_SERIALS: u64 = 50_000;
/// Widest serial range one bounded Replay may cover (bounds the number of source reads:
/// at most `MAX_REPLAY_SPAN / chunk_serials`, 2,000 at the default chunk).
pub const MAX_REPLAY_SPAN: u64 = 10_000_000;

/// One bounded CDC Replay.
pub struct CdcRangeReplay<'a> {
    pub schema: Arc<TableSchema>,
    pub source: &'a dyn EngineSource,
    pub log_sink: &'a dyn LogSink,
    pub epoch: u32,
    /// First serial (inclusive).
    pub from: u64,
    /// Last serial (inclusive).
    pub to: u64,
    pub chunk_serials: u64,
    pub job_id: u64,
    pub worker_id: &'a str,
    pub worker_no: u16,
    /// Milliseconds since the snowflake epoch (batch and log ids).
    pub now_ms: u64,
    /// `extracted_at` stamp in microseconds.
    pub extracted_at_us: i64,
}

/// What a bounded Replay read and wrote.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct CdcRangeReplayReport {
    /// Source reads issued (`ceil((to - from + 1) / chunk_serials)`).
    pub reads: u64,
    /// Log batches written, in order (empty chunks write nothing).
    pub batch_ids: Vec<u64>,
    pub rows: u64,
}

impl CdcRangeReplayReport {
    pub fn batch_range(&self) -> Option<(u64, u64)> {
        Some((*self.batch_ids.first()?, *self.batch_ids.last()?))
    }
}

/// Number of source reads a Replay of `from..=to` in chunks of `chunk` issues.
pub fn replay_reads(from: u64, to: u64, chunk: u64) -> u64 {
    if to < from {
        return 0;
    }
    (to - from + 1).div_ceil(chunk.max(1))
}

/// Check the range and chunk of a bounded Replay.
pub fn check_replay_range(from: u64, to: u64, chunk: u64) -> Result<()> {
    if from == 0 || to < from {
        return Err(Error::InvalidInput(format!(
            "replay range {from}..={to} is empty or starts at 0"
        )));
    }
    if to - from + 1 > MAX_REPLAY_SPAN {
        return Err(Error::InvalidInput(format!(
            "replay range {from}..={to} spans more than {MAX_REPLAY_SPAN} serials; split it"
        )));
    }
    if chunk == 0 || chunk > MAX_REPLAY_CHUNK_SERIALS {
        return Err(Error::InvalidInput(format!(
            "replay chunk_serials must be 1..={MAX_REPLAY_CHUNK_SERIALS} (got {chunk})"
        )));
    }
    Ok(())
}

pub async fn replay_cdc_range(r: &CdcRangeReplay<'_>) -> Result<CdcRangeReplayReport> {
    check_replay_range(r.from, r.to, r.chunk_serials)?;
    let table = r.schema.table.clone();
    let mut ids = Snowflake::new(r.worker_no)?;
    let mut report = CdcRangeReplayReport::default();
    let mut lo = r.from;
    while lo <= r.to {
        let hi = lo.saturating_add(r.chunk_serials - 1).min(r.to);
        let split = Split {
            id: r.job_id,
            job_id: r.job_id,
            table: table.clone(),
            partition: None,
            payload: SplitPayload::Serial {
                lower: Some(lo),
                // Exclusive upper bound.
                upper: Some(hi + 1),
            },
            estimated_rows: None,
        };
        report.reads += 1;
        let batches = r.source.read_split_all(&split).await?;
        // (serial, sub-order, batch, row): the stream's log order.
        let mut rows = Vec::new();
        let mut cols: Vec<Vec<ArrayRef>> = Vec::with_capacity(batches.len());
        for b in &batches {
            let view = CdcColumnsView::new(&r.schema, b)?;
            let bi = cols.len();
            for i in 0..b.num_rows() {
                let (serial, op) = (view.serial(i)?, view.op(i)?);
                if (lo..=hi).contains(&serial) {
                    rows.push((serial, op, view.created_us(i), bi, i));
                }
            }
            cols.push(r.schema.source_columns(b)?);
        }
        if !rows.is_empty() {
            rows.sort_by_key(|x| (x.0, x.1.seq_sub_order()));
            let indices: Vec<(usize, usize)> = rows.iter().map(|x| (x.3, x.4)).collect();
            let source = gather(&cols, &indices)?;
            let batch_id = ids.next(r.now_ms)?;
            let mut seqs = Vec::with_capacity(rows.len());
            let mut log_ids = Vec::with_capacity(rows.len());
            for x in &rows {
                seqs.push(seq::encode(r.epoch, x.0, x.1.seq_sub_order())?);
                log_ids.push(ids.next(r.now_ms)?);
            }
            let serial_ids: Vec<u64> = rows.iter().map(|x| x.0).collect();
            let ops: Vec<_> = rows.iter().map(|x| x.1).collect();
            let created_us: Vec<i64> = rows.iter().map(|x| x.2).collect();
            let label = format!("{table}_replay_{}_{}", r.job_id, report.reads);
            let data = r.schema.build_log_batch(
                source,
                &LogMeta {
                    serial_ids: &serial_ids,
                    ops: &ops,
                    created_us: &created_us,
                    seqs: &seqs,
                    log_ids: &log_ids,
                    src: r.source.source_name(),
                    epoch: r.epoch,
                    batch_id,
                    split_id: None,
                    job_id: r.job_id,
                    worker: r.worker_id,
                    label: &label,
                    extracted_at_us: r.extracted_at_us,
                    cdc_rowids: None,
                },
            )?;
            let batch = LogBatch {
                table: table.clone(),
                schema: Arc::clone(&r.schema),
                batch_id,
                label,
                bytes_len: data.get_array_memory_size() as u64,
                data,
            };
            let receipt = r.log_sink.write_log(&batch).await?;
            report.rows += receipt.rows_written;
            report.batch_ids.push(batch_id);
        }
        lo = match hi.checked_add(1) {
            Some(v) => v,
            None => break,
        };
    }
    Ok(report)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn range_checks_and_read_counts_are_bounded() {
        assert_eq!(replay_reads(1, 10_000, 5_000), 2);
        assert_eq!(replay_reads(1, 10_001, 5_000), 3);
        assert_eq!(replay_reads(5, 5, 5_000), 1);
        assert_eq!(replay_reads(6, 5, 5_000), 0);
        assert!(check_replay_range(1, MAX_REPLAY_SPAN, DEFAULT_REPLAY_CHUNK_SERIALS).is_ok());
        assert_eq!(
            replay_reads(1, MAX_REPLAY_SPAN, DEFAULT_REPLAY_CHUNK_SERIALS),
            2_000
        );
        assert!(check_replay_range(1, MAX_REPLAY_SPAN + 1, 5_000).is_err());
        assert!(check_replay_range(0, 10, 5_000).is_err());
        assert!(check_replay_range(10, 9, 5_000).is_err());
        assert!(check_replay_range(1, 10, MAX_REPLAY_CHUNK_SERIALS + 1).is_err());
        assert!(check_replay_range(1, 10, 0).is_err());
    }
}
