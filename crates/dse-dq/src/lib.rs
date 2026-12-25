//! `dse-dq` — Data-quality verification checks for `data-sync-engine`
//! (`docs/design.md` sections 2.3 and 13.1; `docs/schema.md` section 4.3).
//!
//! Implements [`dse_core::traits::DqCheck`] for:
//! - `source_vs_raw_count`: Oracle `COUNT(*)` vs Doris raw `COUNT(*) WHERE __is_deleted = 0`
//! - `source_vs_raw_fingerprint`: UK-segmented order-independent MD5-sum fingerprints with
//!   row-level drill-down (missing / extra / value-diff keys, capped)
//! - `cdc_vs_log`: per-`SERIAL_ID`-bucket & per-`OP_TYPE` `COUNT(DISTINCT ...)` comparison
//!   (tolerant of at-least-once duplicates in `log`)
//! - Lag classification: differences within the unapplied / uningested CDC range are reported
//!   as `lag` rather than `diff`.
//! - `key_reconcile` ([`keyrecon`]): key-only fingerprints of the PK index vs live `raw` keys,
//!   hierarchical key-range drill-down and soft-delete repair of rows deleted in Oracle
//!   (`batch_incr` tables).
//! - Result sinks: [`DqResultSink`] with [`InMemoryDqResultSink`] and PostgreSQL [`PgDqResultSink`].

pub mod checks;
pub mod diff;
pub mod doris;
pub mod keyrecon;
pub mod lag;
pub mod normalize;
pub mod oracle_exec;
pub mod sink;
pub mod sqlgen;
pub mod types;

pub use checks::{CdcPositionProvider, DqEngine, KindDqCheck, StaticPositionProvider};
pub use diff::{
    CanonicalRow, DrillDownResult, SegmentCompareSummary, compare_segments, drill_down_rows,
};
pub use doris::{DorisDqClient, doris_pool_opts};
pub use lag::{
    BucketMismatch, CdcBucketWindow, CdcVsLogSummary, FingerprintLagBreakdown, SerialRange,
    TimeCdcVsLogSummary, classify_cdc_vs_log, classify_cdc_vs_log_split, classify_count,
    classify_fingerprint_diffs, classify_time_cdc_vs_log, resolve_cdc_window,
    resolve_time_cdc_window, split_cdc_window_at_log_hw,
};
pub use normalize::{
    DqColumn, DqColumnType, FIELD_SEP, NormOptions, StringTrimRule, ValueOrigin, canonicalize_bool,
    canonicalize_datetime_utc, canonicalize_decimal_fixed, canonicalize_float,
    canonicalize_integer, fingerprint_canonical_rows, md5_u32_prefix, md5_u64_prefix,
    normalize_value, row_payload,
};
pub use oracle_exec::OracleDqClient;
pub use sink::{
    ConfigStoreDqResultSink, DQ_RESULTS_PER_TABLE, DQ_SUMMARY_MAX_BYTES, DqResultSink,
    InMemoryDqResultSink, PgDqResultSink, TeeDqResultSink,
};
pub use sqlgen::SegmentPlan;
pub use types::{
    CdcBucketCount, CdcPosition, CheckKind, ColumnDiff, DEFAULT_MAX_TIME_CDC_BUCKETS, DiffKind,
    DqReport, DqStatus, RowDiff, SegmentFingerprint, TableDqSpec, TimeCdcDqSpec,
};
