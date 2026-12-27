//! Time-mode reconciliation (docs/cdc-time-capture.md section 4).
//!
//! Compares per-minute counts and commutative ROWID digests over
//! `(lo_micros, hi_micros]`. Mismatched buckets
//! are diffed by ROWID (`missing = oracle - doris`, `extra = doris - oracle`) under
//! strict query-budget and `max_rowids_per_bucket` caps. Any truncation marks the
//! report inconclusive (`keys_truncated = true`, `is_clean() == false`).
//!
//! ## Bucket Keying Convention
//!
//! - **`TIMESTAMP WITH [LOCAL] TIME ZONE`**: buckets are keyed by **UTC minute
//!   microseconds** (`TRUNC(SYS_EXTRACT_UTC(col), 'MI')` on Oracle;
//!   `DATE_TRUNC(created_at, 'minute')` on Doris).
//! - **`TIMESTAMP` / `DATE` (no timezone)**: buckets are keyed by **native
//!   source-local minute microseconds** (`NaiveDateTime::and_utc().timestamp_micros()`
//!   of `TRUNC(col, 'MI')` on Oracle; `DATE_TRUNC(CONVERT_TZ(created_at, 'UTC', tz), 'minute')`
//!   on Doris). Keying in native source-local time ensures that an autumn DST
//!   fall-back repeated hour maps consistently to one bucket on both sides rather
//!   than colliding or splitting across UTC offsets.

use async_trait::async_trait;
use chrono::{DateTime, Duration as ChronoDuration, NaiveDateTime, TimeZone, Utc};
use chrono_tz::Tz;
use dse_core::meta_columns::{MetaColumn, MetaColumnNames};
use dse_core::sql_literal::{date_literal, datetime_literal, string_literal};
use dse_core::{Error, Result};
use dse_source_oracle::config::validate_ident;
use dse_source_oracle::sql::{
    TIME_CDC_BUCKET_SECS, build_time_cdc_bucket_digest_query, build_time_cdc_rowid_list_query,
};
use dse_source_oracle::tz::{oracle_timestamp_to_utc, parse_iana_tz};
use dse_source_oracle::{OracleColumnType, OracleConnector, OracleSession};
use mysql_async::prelude::Queryable;
use mysql_async::{Pool, Row, Value};
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

/// Half-open time range `(lo_micros, hi_micros]` in the bucket coordinate space
/// (UTC microseconds for zoned Oracle columns; native source-local microseconds
/// for TZ-naive `TIMESTAMP` / `DATE` columns).
#[derive(
    Debug, Clone, Copy, Default, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize,
)]
pub struct TimeRange {
    pub lo_micros: i64,
    pub hi_micros: i64,
}

impl TimeRange {
    pub fn new(lo_micros: i64, hi_micros: i64) -> Self {
        Self {
            lo_micros,
            hi_micros,
        }
    }

    pub fn is_empty(&self) -> bool {
        self.hi_micros <= self.lo_micros
    }
}

/// Distinct row count and order-independent identity digest for one minute.
///
/// `bucket_key_micros` is the start of the minute bucket in UTC microseconds for
/// zoned Oracle columns, or in native source-local microseconds for TZ-naive
/// `TIMESTAMP` / `DATE` columns.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct TimeBucketCount {
    pub bucket_key_micros: i64,
    pub count: u64,
    pub rowid_digest: u64,
}

/// One time bucket whose Oracle and Doris counts or digests disagreed.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct TimeBucketMismatch {
    pub bucket_key_micros: i64,
    pub oracle_count: u64,
    pub doris_count: u64,
}

/// Per-bucket ROWID diff ready for backfill (`missing_rowids` can be passed
/// directly to `OracleClient::read_time_cdc_by_rowids` with 16/64/256 binds).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TimeRepairBucket {
    pub bucket_key_micros: i64,
    pub missing_rowids: Vec<String>,
    pub extra_rowids: Vec<String>,
    /// True when either side hit `max_rowids_per_bucket` (diff is incomplete).
    pub truncated: bool,
}

/// Table binding for time-mode reconciliation.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TimeReconcileBinding {
    pub oracle_owner: String,
    pub oracle_cdc_table: String,
    pub oracle_created_at_col: String,
    pub oracle_created_at_type: OracleColumnType,
    /// Source IANA timezone (e.g. `Asia/Taipei`, `UTC`).
    pub source_timezone: String,
    pub doris_db: String,
    pub doris_log_table: String,
    /// Physical names of the log's metadata columns (`cdc_date`, `cdc_created_at`, `epoch`).
    pub meta_names: MetaColumnNames,
    /// Physical column name of the Oracle ROWID column in the Doris log table.
    pub doris_rowid_column: String,
    /// Compare only log rows of this epoch (SwitchSource), if set.
    pub log_epoch: Option<i64>,
}

/// Query budget and row-cap limits for time-mode reconciliation.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct TimeReconcileLimits {
    /// Total queries across both sides (at least 2: one bucket-count per side).
    pub max_queries: u32,
    /// Bucket width in seconds (must be 60 s).
    pub bucket_secs: u64,
    /// Maximum ROWIDs fetched per mismatched bucket (`keys_limited` cap).
    pub max_rowids_per_bucket: usize,
}

impl Default for TimeReconcileLimits {
    fn default() -> Self {
        Self {
            max_queries: 24,
            bucket_secs: TIME_CDC_BUCKET_SECS,
            max_rowids_per_bucket: 10_000,
        }
    }
}

/// Input for one time-mode reconciliation run.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TimeReconcileRequest {
    pub range: TimeRange,
    /// Exclusive purge cutoff: buckets strictly before this are skipped.
    pub purge_cutoff_micros: Option<i64>,
    pub limits: TimeReconcileLimits,
}

impl TimeReconcileRequest {
    pub fn new(range: TimeRange) -> Self {
        Self {
            range,
            purge_cutoff_micros: None,
            limits: TimeReconcileLimits::default(),
        }
    }

    pub fn validate(&self) -> Result<()> {
        let bad = |m: &str| Err(Error::InvalidInput(format!("time reconcile: {m}")));
        if self.range.lo_micros > self.range.hi_micros {
            return bad("range lo_micros is after hi_micros");
        }
        if self.limits.max_queries < 2 {
            return bad("max_queries must be at least 2");
        }
        if self.limits.bucket_secs != TIME_CDC_BUCKET_SECS {
            return bad("bucket_secs must be 60");
        }
        if self.limits.max_rowids_per_bucket == 0 {
            return bad("max_rowids_per_bucket must be positive");
        }
        Ok(())
    }
}

/// Result of one time-mode reconciliation run.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct TimeReconcileReport {
    pub requested: TimeRange,
    pub compared: TimeRange,
    pub skipped_purged: Option<TimeRange>,
    pub buckets: u64,
    pub matched_buckets: u64,
    pub mismatched_buckets: Vec<TimeBucketMismatch>,
    pub repairs: Vec<TimeRepairBucket>,
    pub unresolved_buckets: Vec<TimeBucketMismatch>,
    /// Flattened, sorted, deduplicated missing ROWIDs across all repaired buckets.
    pub missing_rowids: Vec<String>,
    /// Flattened, sorted, deduplicated extra ROWIDs in Doris (reported only).
    pub extra_rowids: Vec<String>,
    /// Exclusive upper bound through which all buckets matched cleanly.
    /// Never advances past missing, unresolved, or truncated buckets.
    pub reconciled_through_micros: i64,
    pub oracle_queries: u32,
    pub log_queries: u32,
    pub budget_exhausted: bool,
    /// True when any ROWID diff hit `max_rowids_per_bucket` (inconclusive, never Pass).
    pub keys_truncated: bool,
}

impl TimeReconcileReport {
    pub fn queries(&self) -> u32 {
        self.oracle_queries + self.log_queries
    }

    /// True only when no rows are missing, no buckets are unresolved, the query
    /// budget was not exhausted, and no ROWID fetch was truncated.
    pub fn is_clean(&self) -> bool {
        self.missing_rowids.is_empty()
            && self.unresolved_buckets.is_empty()
            && !self.budget_exhausted
            && !self.keys_truncated
    }

    pub fn summary(&self) -> String {
        let mut notes = Vec::new();
        if self.budget_exhausted {
            notes.push("query budget exhausted");
        }
        if self.keys_truncated {
            notes.push("truncated/inconclusive: max_rowids_per_bucket reached");
        }
        let suffix = if notes.is_empty() {
            String::new()
        } else {
            format!(" ({})", notes.join("; "))
        };
        format!(
            "time-reconcile ({}, {}]: {}/{} buckets matched; missing {} rowids; extra {} rowids; \
             {} unresolved buckets; reconciled through {}; {} queries{suffix}",
            self.compared.lo_micros,
            self.compared.hi_micros,
            self.matched_buckets,
            self.buckets,
            self.missing_rowids.len(),
            self.extra_rowids.len(),
            self.unresolved_buckets.len(),
            self.reconciled_through_micros,
            self.queries(),
        )
    }
}

/// One side of a time-mode comparison (Oracle CDC queue or Doris log).
#[async_trait]
pub trait TimeKeySide: Send + Sync {
    /// Per-bucket distinct row counts over `(range.lo_micros, range.hi_micros]`.
    async fn bucket_counts(
        &self,
        range: TimeRange,
        bucket_secs: u64,
    ) -> Result<Vec<TimeBucketCount>>;

    /// Distinct ROWIDs in `(range.lo_micros, range.hi_micros]`, capped at `max_rowids`.
    /// Returns `(rowids, truncated)`.
    async fn rowids_limited(
        &self,
        range: TimeRange,
        max_rowids: usize,
    ) -> Result<(Vec<String>, bool)>;
}

/// Reconcile Oracle and Doris in time-capture mode over `req.range`.
pub async fn reconcile_time(
    oracle: &dyn TimeKeySide,
    log: &dyn TimeKeySide,
    req: &TimeReconcileRequest,
) -> Result<TimeReconcileReport> {
    req.validate()?;
    let (compared, skipped_purged) = match req.purge_cutoff_micros {
        Some(cut) if cut > req.range.lo_micros => {
            let clamped = cut.min(req.range.hi_micros);
            (
                TimeRange::new(clamped, req.range.hi_micros),
                Some(TimeRange::new(req.range.lo_micros, clamped)),
            )
        }
        _ => (req.range, None),
    };

    let mut report = TimeReconcileReport {
        requested: req.range,
        compared,
        skipped_purged,
        reconciled_through_micros: compared.hi_micros,
        ..TimeReconcileReport::default()
    };
    if compared.is_empty() {
        return Ok(report);
    }

    let bucket_width_micros = i64::try_from(req.limits.bucket_secs)
        .map_err(|_| Error::Overflow)?
        .checked_mul(1_000_000)
        .ok_or(Error::Overflow)?;

    let (ora_counts, log_counts) = tokio::try_join!(
        oracle.bucket_counts(compared, req.limits.bucket_secs),
        log.bucket_counts(compared, req.limits.bucket_secs),
    )?;
    report.oracle_queries += 1;
    report.log_queries += 1;

    let by_bucket = |counts: Vec<TimeBucketCount>| -> BTreeMap<i64, (u64, u64)> {
        counts
            .into_iter()
            .map(|bucket| {
                (
                    bucket.bucket_key_micros,
                    (bucket.count, bucket.rowid_digest),
                )
            })
            .collect()
    };
    let ora_map = by_bucket(ora_counts);
    let log_map = by_bucket(log_counts);

    let all_buckets: BTreeSet<i64> = ora_map.keys().chain(log_map.keys()).copied().collect();
    report.buckets = all_buckets.len() as u64;

    let mut missing_all: BTreeSet<String> = BTreeSet::new();
    let mut extra_all: BTreeSet<String> = BTreeSet::new();
    let mut earliest_blocked: Option<i64> = None;

    for bkt in all_buckets {
        let (oc, od) = ora_map.get(&bkt).copied().unwrap_or_default();
        let (lc, ld) = log_map.get(&bkt).copied().unwrap_or_default();
        if oc == lc && od == ld {
            report.matched_buckets += 1;
            continue;
        }
        let mismatch = TimeBucketMismatch {
            bucket_key_micros: bkt,
            oracle_count: oc,
            doris_count: lc,
        };
        report.mismatched_buckets.push(mismatch);

        if report.queries() + 2 > req.limits.max_queries {
            report.budget_exhausted = true;
            report.unresolved_buckets.push(mismatch);
            earliest_blocked = Some(earliest_blocked.map_or(bkt, |e| e.min(bkt)));
            continue;
        }

        // Bucket covers [bkt, bkt + bucket_width_micros), intersected with `compared`
        // as a half-open `(lo, hi]` query. Subtract 1 us from `bkt` so rows at exact
        // `bkt.000000` are included in `(lo, hi]`.
        let bkt_lo = bkt.saturating_sub(1).max(compared.lo_micros);
        let bkt_hi = bkt
            .saturating_add(bucket_width_micros)
            .saturating_sub(1)
            .min(compared.hi_micros);
        let bkt_range = TimeRange::new(bkt_lo, bkt_hi);

        // Safe point: between buckets (read-only; nothing is saved before the end).
        dse_core::check_cancelled("time reconcile between buckets")?;
        let ((ora_rids, ora_trunc), (log_rids, log_trunc)) = tokio::try_join!(
            oracle.rowids_limited(bkt_range, req.limits.max_rowids_per_bucket),
            log.rowids_limited(bkt_range, req.limits.max_rowids_per_bucket),
        )?;
        report.oracle_queries += 1;
        report.log_queries += 1;

        let truncated = ora_trunc || log_trunc;
        if truncated {
            report.keys_truncated = true;
        }

        let ora_set: BTreeSet<String> = ora_rids.into_iter().collect();
        let log_set: BTreeSet<String> = log_rids.into_iter().collect();

        let missing: Vec<String> = ora_set.difference(&log_set).cloned().collect();
        let extra: Vec<String> = log_set.difference(&ora_set).cloned().collect();

        if !missing.is_empty() || truncated {
            earliest_blocked = Some(earliest_blocked.map_or(bkt, |e| e.min(bkt)));
        }
        for m in &missing {
            missing_all.insert(m.clone());
        }
        for e in &extra {
            extra_all.insert(e.clone());
        }

        report.repairs.push(TimeRepairBucket {
            bucket_key_micros: bkt,
            missing_rowids: missing,
            extra_rowids: extra,
            truncated,
        });
    }

    report.missing_rowids = missing_all.into_iter().collect();
    report.extra_rowids = extra_all.into_iter().collect();
    if let Some(blocked) = earliest_blocked {
        report.reconciled_through_micros = blocked.clamp(compared.lo_micros, compared.hi_micros);
    }
    Ok(report)
}

// ---------------------------------------------------------------------------
// Oracle time-mode side
// ---------------------------------------------------------------------------

fn ora_err(e: impl std::fmt::Display) -> Error {
    Error::Backend(format!("oracle time reconcile: {e}"))
}

fn micros_to_naive(micros: i64) -> Result<NaiveDateTime> {
    DateTime::<Utc>::from_timestamp_micros(micros)
        .map(|dt| dt.naive_utc())
        .ok_or_else(|| Error::InvalidInput(format!("timestamp micros out of range: {micros}")))
}

/// Oracle CDC table side for time-mode reconciliation.
pub struct OracleTimeCdcSide {
    conn: Arc<OracleSession>,
    owner: String,
    cdc_table: String,
    created_at_col: String,
    created_at_type: OracleColumnType,
}

impl OracleTimeCdcSide {
    pub fn new(conn: impl Into<OracleSession>, binding: &TimeReconcileBinding) -> Result<Self> {
        let owner = validate_ident(&binding.oracle_owner)?;
        let cdc_table = validate_ident(&binding.oracle_cdc_table)?;
        let created_at_col = validate_ident(&binding.oracle_created_at_col)?;
        Ok(Self {
            conn: Arc::new(conn.into()),
            owner,
            cdc_table,
            created_at_col,
            created_at_type: binding.oracle_created_at_type.clone(),
        })
    }

    pub async fn connect(
        connector: &OracleConnector,
        binding: &TimeReconcileBinding,
    ) -> Result<Self> {
        let owner = validate_ident(&binding.oracle_owner)?;
        let cdc_table = validate_ident(&binding.oracle_cdc_table)?;
        let created_at_col = validate_ident(&binding.oracle_created_at_col)?;
        Ok(Self {
            conn: Arc::new(connector.connect().await?),
            owner,
            cdc_table,
            created_at_col,
            created_at_type: binding.oracle_created_at_type.clone(),
        })
    }
}

#[async_trait]
impl TimeKeySide for OracleTimeCdcSide {
    async fn bucket_counts(
        &self,
        range: TimeRange,
        bucket_secs: u64,
    ) -> Result<Vec<TimeBucketCount>> {
        if range.is_empty() {
            return Ok(Vec::new());
        }
        let sql = build_time_cdc_bucket_digest_query(
            &self.owner,
            &self.cdc_table,
            &self.created_at_col,
            &self.created_at_type,
            bucket_secs,
        )?;
        let lo = micros_to_naive(range.lo_micros)?;
        let hi = micros_to_naive(range.hi_micros)?;
        let conn = Arc::clone(&self.conn);
        tokio::task::spawn_blocking(move || {
            let digest_modulus = 1i64 << 60;
            let rows = conn
                .conn()
                .query_named(&sql, &[("1", &lo), ("2", &hi), ("3", &digest_modulus)])
                .map_err(ora_err)?;
            let mut out = Vec::new();
            for r in rows {
                let r = r.map_err(ora_err)?;
                let ts: oracle::sql_type::Timestamp = r.get(0).map_err(ora_err)?;
                let cnt: i64 = r.get(1).map_err(ora_err)?;
                let rowid_digest: u64 = r.get(2).map_err(ora_err)?;
                // Key buckets in the column's native value (UTC for SYS_EXTRACT_UTC,
                // source-local wall clock for TZ-naive TIMESTAMP/DATE).
                let native = oracle_timestamp_to_utc(&ts, false, chrono_tz::UTC)?.0;
                out.push(TimeBucketCount {
                    bucket_key_micros: native.timestamp_micros(),
                    count: u64::try_from(cnt).map_err(|_| Error::Overflow)?,
                    rowid_digest,
                });
            }
            Ok(out)
        })
        .await
        .map_err(ora_err)?
    }

    async fn rowids_limited(
        &self,
        range: TimeRange,
        max_rowids: usize,
    ) -> Result<(Vec<String>, bool)> {
        if range.is_empty() {
            return Ok((Vec::new(), false));
        }
        let sql = build_time_cdc_rowid_list_query(
            &self.owner,
            &self.cdc_table,
            &self.created_at_col,
            &self.created_at_type,
        )?;
        let lo = micros_to_naive(range.lo_micros)?;
        let hi = micros_to_naive(range.hi_micros)?;
        let probe_cap = i64::try_from(max_rowids.checked_add(1).ok_or(Error::Overflow)?)
            .map_err(|_| Error::Overflow)?;
        let conn = Arc::clone(&self.conn);
        tokio::task::spawn_blocking(move || {
            let rows = conn
                .conn()
                .query(&sql, &[&lo, &hi, &probe_cap])
                .map_err(ora_err)?;
            let mut out = Vec::with_capacity(max_rowids.min(1024));
            let mut truncated = false;
            for r in rows {
                let r = r.map_err(ora_err)?;
                if out.len() == max_rowids {
                    truncated = true;
                    break;
                }
                let rid: String = r.get(0).map_err(ora_err)?;
                out.push(rid);
            }
            Ok((out, truncated))
        })
        .await
        .map_err(ora_err)?
    }
}

// ---------------------------------------------------------------------------
// Doris time-mode side (bound MySQL queries with cdc_date partition pruning)
// ---------------------------------------------------------------------------

fn doris_err(e: impl std::fmt::Display) -> Error {
    Error::Backend(format!("doris time reconcile: {e}"))
}

fn quote_doris(ident: &str) -> Result<String> {
    let trimmed = ident.trim();
    if trimmed.is_empty()
        || trimmed.len() > 128
        || !trimmed
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'_')
    {
        return Err(Error::InvalidInput(format!(
            "invalid Doris identifier: '{ident}'"
        )));
    }
    Ok(format!("`{trimmed}`"))
}

/// Resolved Doris SQL identifiers and timezone mode for time-mode reconciliation.
#[derive(Debug, Clone)]
pub struct DorisTimeSqlSpec {
    pub table: String,
    pub cdc_date: String,
    pub created_at: String,
    pub rowid_col: String,
    pub epoch_col: Option<String>,
    pub log_epoch: Option<i64>,
    /// When `Some(tz_name)`, Doris `created_at` (stored in UTC) is converted to `tz_name`
    /// for native source-local bucket keying.
    pub convert_to_tz: Option<String>,
    pub source_tz: Tz,
}

impl DorisTimeSqlSpec {
    pub fn from_binding(binding: &TimeReconcileBinding) -> Result<Self> {
        let source_tz = parse_iana_tz(&binding.source_timezone)?;
        let db = quote_doris(&binding.doris_db)?;
        let tbl = quote_doris(&binding.doris_log_table)?;
        let cdc_date = quote_doris(binding.meta_names.name(MetaColumn::CdcDate))?;
        let created_at = quote_doris(binding.meta_names.name(MetaColumn::CdcCreatedAt))?;
        let rowid_col = quote_doris(&binding.doris_rowid_column)?;
        let epoch_col = match binding.log_epoch {
            Some(_) => Some(quote_doris(binding.meta_names.name(MetaColumn::Epoch))?),
            None => None,
        };
        let convert_to_tz =
            if binding.oracle_created_at_type.has_explicit_tz() || source_tz == chrono_tz::UTC {
                None
            } else {
                Some(source_tz.to_string())
            };
        Ok(Self {
            table: format!("{db}.{tbl}"),
            cdc_date,
            created_at,
            rowid_col,
            epoch_col,
            log_epoch: binding.log_epoch,
            convert_to_tz,
            source_tz,
        })
    }

    /// Build the `WHERE` clause (with `cdc_date` partition pruning, `created_at` range,
    /// and optional `epoch`) for Doris FE text-protocol queries (Doris FE rejects MySQL
    /// binary `COM_STMT_PREPARE`). Every interpolated value is a typed primitive
    /// (`NaiveDate`, `NaiveDateTime`, `i64`), never untrusted text.
    pub fn where_clause(&self, range: TimeRange) -> Result<String> {
        let lo_naive = micros_to_naive(range.lo_micros)?;
        let hi_naive = micros_to_naive(range.hi_micros)?;

        let (lo_utc, hi_utc) = match &self.convert_to_tz {
            None => (lo_naive.and_utc(), hi_naive.and_utc()),
            Some(_) => {
                // Use earliest for lo and latest for hi so a DST fall-back repeated hour
                // includes both UTC occurrences.
                let lo_u = self
                    .source_tz
                    .from_local_datetime(&lo_naive)
                    .earliest()
                    .map(|d| d.with_timezone(&Utc))
                    .unwrap_or_else(|| lo_naive.and_utc() - ChronoDuration::hours(24));
                let hi_u = self
                    .source_tz
                    .from_local_datetime(&hi_naive)
                    .latest()
                    .map(|d| d.with_timezone(&Utc))
                    .unwrap_or_else(|| hi_naive.and_utc() + ChronoDuration::hours(24));
                (lo_u, hi_u)
            }
        };

        // Pad cdc_date by +/- 1 day so partition pruning is always safe across TZ offsets.
        let date_lo = date_literal(&(lo_utc - ChronoDuration::days(1)).date_naive());
        let date_hi = date_literal(&(hi_utc + ChronoDuration::days(1)).date_naive());
        let lo_utc_lit = datetime_literal(&lo_utc.naive_utc());
        let hi_utc_lit = datetime_literal(&hi_utc.naive_utc());

        let mut preds = vec![format!(
            "{} >= {date_lo} AND {} <= {date_hi}",
            self.cdc_date, self.cdc_date
        )];

        match &self.convert_to_tz {
            None => {
                preds.push(format!(
                    "{} > {lo_utc_lit} AND {} <= {hi_utc_lit}",
                    self.created_at, self.created_at
                ));
            }
            Some(tz_name) => {
                let tz = string_literal(tz_name);
                let lo_local_lit = datetime_literal(&lo_naive);
                let hi_local_lit = datetime_literal(&hi_naive);
                preds.push(format!(
                    "{} >= {lo_utc_lit} AND {} <= {hi_utc_lit} AND CONVERT_TZ({}, 'UTC', {tz}) > {lo_local_lit} AND CONVERT_TZ({}, 'UTC', {tz}) <= {hi_local_lit}",
                    self.created_at, self.created_at, self.created_at, self.created_at
                ));
            }
        }

        if let (Some(col), Some(epoch)) = (&self.epoch_col, self.log_epoch) {
            preds.push(format!("{col} = {epoch}"));
        }

        Ok(preds.join(" AND "))
    }

    /// Doris count and identity digest per minute, deduplicated by ROWID.
    pub fn bucket_count_sql(&self, range: TimeRange) -> Result<String> {
        let where_sql = self.where_clause(range)?;
        let bucket_expr = match &self.convert_to_tz {
            None => format!("DATE_TRUNC({}, 'minute')", self.created_at),
            Some(tz_name) => format!(
                "DATE_TRUNC(CONVERT_TZ({}, 'UTC', {}), 'minute')",
                self.created_at,
                string_literal(tz_name)
            ),
        };
        let rowid = &self.rowid_col;
        let table = &self.table;
        Ok(format!(
            "SELECT bucket_ts, COUNT(*) AS row_cnt, \
             MOD(SUM(CAST(CONV(SUBSTR(MD5(rid), 1, 15), 16, 10) AS LARGEINT)), 1152921504606846976) AS row_digest \
             FROM (SELECT DISTINCT {bucket_expr} AS bucket_ts, {rowid} AS rid \
             FROM {table} WHERE {where_sql} AND {rowid} IS NOT NULL) AS identities GROUP BY bucket_ts"
        ))
    }

    /// Fixed-shape Doris distinct ROWID list SQL with `LIMIT` cap.
    pub fn rowids_sql(&self, range: TimeRange, fetch_cap: usize) -> Result<String> {
        let where_sql = self.where_clause(range)?;
        Ok(format!(
            "SELECT DISTINCT {} FROM {} WHERE {where_sql} LIMIT {fetch_cap}",
            self.rowid_col, self.table
        ))
    }
}

/// Doris log side for time-mode reconciliation.
pub struct DorisTimeLogSide {
    pool: Pool,
    spec: DorisTimeSqlSpec,
}

impl DorisTimeLogSide {
    pub fn new(pool: Pool, binding: &TimeReconcileBinding) -> Result<Self> {
        Ok(Self {
            pool,
            spec: DorisTimeSqlSpec::from_binding(binding)?,
        })
    }
}

fn doris_bucket_micros_at(row: &Row, i: usize) -> Result<i64> {
    match row.as_ref(i) {
        Some(Value::Date(y, m, d, hh, mm, ss, us)) => {
            let date = chrono::NaiveDate::from_ymd_opt(i32::from(*y), u32::from(*m), u32::from(*d))
                .ok_or_else(|| doris_err(format!("invalid date {y}-{m}-{d}")))?;
            let time = chrono::NaiveTime::from_hms_micro_opt(
                u32::from(*hh),
                u32::from(*mm),
                u32::from(*ss),
                *us,
            )
            .ok_or_else(|| doris_err(format!("invalid time {hh}:{mm}:{ss}.{us}")))?;
            Ok(NaiveDateTime::new(date, time).and_utc().timestamp_micros())
        }
        Some(Value::Bytes(b)) => {
            let s = String::from_utf8_lossy(b);
            let s = s.trim();
            let ndt = NaiveDateTime::parse_from_str(s, "%Y-%m-%d %H:%M:%S%.f")
                .or_else(|_| NaiveDateTime::parse_from_str(s, "%Y-%m-%d %H:%M:%S"))
                .map_err(|e| doris_err(format!("parse bucket timestamp '{s}': {e}")))?;
            Ok(ndt.and_utc().timestamp_micros())
        }
        other => Err(doris_err(format!(
            "bucket column {i}: unexpected {other:?}"
        ))),
    }
}

fn doris_u64_at(row: &Row, i: usize) -> Result<u64> {
    match row.as_ref(i) {
        Some(Value::Int(v)) => u64::try_from(*v).map_err(doris_err),
        Some(Value::UInt(v)) => Ok(*v),
        Some(Value::Bytes(b)) => {
            let s = String::from_utf8_lossy(b);
            s.trim().parse().map_err(|e| doris_err(format!("{e}: {s}")))
        }
        other => Err(doris_err(format!("count column {i}: unexpected {other:?}"))),
    }
}

fn doris_str_at(row: &Row, i: usize) -> Result<String> {
    match row.as_ref(i) {
        Some(Value::Bytes(b)) => Ok(String::from_utf8_lossy(b).into_owned()),
        other => Err(doris_err(format!("rowid column {i}: unexpected {other:?}"))),
    }
}

#[async_trait]
impl TimeKeySide for DorisTimeLogSide {
    async fn bucket_counts(
        &self,
        range: TimeRange,
        bucket_secs: u64,
    ) -> Result<Vec<TimeBucketCount>> {
        if bucket_secs != TIME_CDC_BUCKET_SECS {
            return Err(Error::InvalidInput(format!(
                "time reconcile bucket_secs must be {TIME_CDC_BUCKET_SECS}"
            )));
        }
        if range.is_empty() {
            return Ok(Vec::new());
        }
        let sql = self.spec.bucket_count_sql(range)?;
        let mut conn = self.pool.get_conn().await.map_err(doris_err)?;
        let rows: Vec<Row> = conn.query(sql).await.map_err(doris_err)?;
        let mut out = Vec::with_capacity(rows.len());
        for r in &rows {
            out.push(TimeBucketCount {
                bucket_key_micros: doris_bucket_micros_at(r, 0)?,
                count: doris_u64_at(r, 1)?,
                rowid_digest: doris_u64_at(r, 2)?,
            });
        }
        Ok(out)
    }

    async fn rowids_limited(
        &self,
        range: TimeRange,
        max_rowids: usize,
    ) -> Result<(Vec<String>, bool)> {
        if range.is_empty() {
            return Ok((Vec::new(), false));
        }
        let fetch_cap = max_rowids.checked_add(1).ok_or(Error::Overflow)?;
        let sql = self.spec.rowids_sql(range, fetch_cap)?;
        let mut conn = self.pool.get_conn().await.map_err(doris_err)?;
        let rows: Vec<Row> = conn.query(sql).await.map_err(doris_err)?;
        let truncated = rows.len() > max_rowids;
        let mut out = Vec::with_capacity(rows.len().min(max_rowids));
        for r in rows.iter().take(max_rowids) {
            out.push(doris_str_at(r, 0)?);
        }
        Ok((out, truncated))
    }
}

// ---------------------------------------------------------------------------
// In-memory fake side for offline tests
// ---------------------------------------------------------------------------

/// In-memory [`TimeKeySide`] holding `(native_created_at_micros, rowid)` rows.
#[derive(Debug, Default, Clone)]
pub struct FakeTimeSide {
    rows: Vec<(i64, String)>,
}

impl FakeTimeSide {
    pub fn new(rows: impl IntoIterator<Item = (i64, impl Into<String>)>) -> Self {
        Self {
            rows: rows.into_iter().map(|(ts, rid)| (ts, rid.into())).collect(),
        }
    }
}

#[async_trait]
impl TimeKeySide for FakeTimeSide {
    async fn bucket_counts(
        &self,
        range: TimeRange,
        bucket_secs: u64,
    ) -> Result<Vec<TimeBucketCount>> {
        let width = i64::try_from(bucket_secs).map_err(|_| Error::Overflow)? * 1_000_000;
        let mut by_bucket: BTreeMap<i64, BTreeSet<&str>> = BTreeMap::new();
        for (ts, rid) in &self.rows {
            if *ts > range.lo_micros && *ts <= range.hi_micros {
                let bkt = ts.div_euclid(width) * width;
                by_bucket.entry(bkt).or_default().insert(rid.as_str());
            }
        }
        Ok(by_bucket
            .into_iter()
            .map(|(bkt, set)| TimeBucketCount {
                bucket_key_micros: bkt,
                count: set.len() as u64,
                rowid_digest: set.iter().fold(0u64, |sum, rid| {
                    use std::hash::{DefaultHasher, Hash, Hasher};
                    let mut hasher = DefaultHasher::new();
                    rid.hash(&mut hasher);
                    sum.wrapping_add(hasher.finish())
                }),
            })
            .collect())
    }

    async fn rowids_limited(
        &self,
        range: TimeRange,
        max_rowids: usize,
    ) -> Result<(Vec<String>, bool)> {
        let mut set: BTreeSet<String> = BTreeSet::new();
        for (ts, rid) in &self.rows {
            if *ts > range.lo_micros && *ts <= range.hi_micros {
                set.insert(rid.clone());
            }
        }
        let truncated = set.len() > max_rowids;
        let out: Vec<String> = set.into_iter().take(max_rowids).collect();
        Ok((out, truncated))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const MIN: i64 = 60_000_000;

    #[test]
    fn doris_time_sql_uses_binds_and_partition_pruning() {
        let names = MetaColumnNames::with_overrides([
            (MetaColumn::CdcDate, "chg_dt"),
            (MetaColumn::CdcCreatedAt, "chg_ts"),
            (MetaColumn::Epoch, "chg_ep"),
        ])
        .unwrap();
        let binding = TimeReconcileBinding {
            oracle_owner: "MFG".into(),
            oracle_cdc_table: "WO_CDC".into(),
            oracle_created_at_col: "CDC_CREATED_AT".into(),
            oracle_created_at_type: OracleColumnType::TimestampTz { scale: 6 },
            source_timezone: "Asia/Taipei".into(),
            doris_db: "log".into(),
            doris_log_table: "mfg__wo".into(),
            meta_names: names.clone(),
            doris_rowid_column: "chg_rid".into(),
            log_epoch: Some(2),
        };
        let spec = DorisTimeSqlSpec::from_binding(&binding).unwrap();
        let range = TimeRange::new(1_700_000_000_000_000, 1_700_000_600_000_000);
        let sql = spec.bucket_count_sql(range).unwrap();
        assert!(sql.contains(
            "SELECT DISTINCT DATE_TRUNC(`chg_ts`, 'minute') AS bucket_ts, `chg_rid` AS rid"
        ));
        assert!(sql.contains(
            "MOD(SUM(CAST(CONV(SUBSTR(MD5(rid), 1, 15), 16, 10) AS LARGEINT)), 1152921504606846976)"
        ));
        assert!(sql.contains("`chg_dt` >= '2023-11-13' AND `chg_dt` <= '2023-11-15'"));
        assert!(sql.contains("`chg_ep` = 2"));

        let rid_sql = spec.rowids_sql(range, 101).unwrap();
        assert_eq!(
            rid_sql,
            "SELECT DISTINCT `chg_rid` FROM `log`.`mfg__wo` \
             WHERE `chg_dt` >= '2023-11-13' AND `chg_dt` <= '2023-11-15' \
             AND `chg_ts` > '2023-11-14 22:13:20.000000' AND `chg_ts` <= '2023-11-14 22:23:20.000000' \
             AND `chg_ep` = 2 \
             LIMIT 101"
        );

        // TZ-naive non-UTC column uses CONVERT_TZ for native source-local bucketing.
        let mut naive_binding = binding;
        naive_binding.oracle_created_at_type = OracleColumnType::Timestamp { scale: 6 };
        naive_binding.log_epoch = None;
        let naive_spec = DorisTimeSqlSpec::from_binding(&naive_binding).unwrap();
        let nsql = naive_spec.bucket_count_sql(range).unwrap();
        assert!(nsql.contains("DATE_TRUNC(CONVERT_TZ(`chg_ts`, 'UTC', 'Asia/Taipei'), 'minute')"));
        assert!(nsql.contains("`chg_dt` >= "));
    }

    #[tokio::test]
    async fn equal_bucket_counts_with_different_rowids_block_purge() {
        let m = 100 * MIN;
        let oracle = FakeTimeSide::new([(m + 1, "A"), (m + 2, "B")]);
        let doris = FakeTimeSide::new([(m + 1, "A"), (m + 2, "X"), (m + 2, "X")]);
        let req = TimeReconcileRequest::new(TimeRange::new(m - 1, m + MIN - 1));
        let report = reconcile_time(&oracle, &doris, &req).await.unwrap();
        assert_eq!(report.mismatched_buckets[0].oracle_count, 2);
        assert_eq!(report.mismatched_buckets[0].doris_count, 2);
        assert_eq!(report.repairs[0].missing_rowids, ["B"]);
        assert_eq!(report.extra_rowids, ["X"]);
        assert_eq!(report.reconciled_through_micros, m);
    }

    #[tokio::test]
    async fn fake_side_finds_missing_extra_respects_budget_and_truncation() {
        let base = 1_700_000_040_000_000i64; // aligned to minute boundary? ensure clean minute:
        let m0 = (base / MIN) * MIN;
        let m1 = m0 + MIN;
        let m2 = m0 + 2 * MIN;
        let m3 = m0 + 3 * MIN;

        let oracle = FakeTimeSide::new([
            (m0 + 1_000, "RID_M0_A"),    // matched
            (m1 + 1_000, "RID_M1_A"),    // matched
            (m1 + 2_000, "RID_M1_MISS"), // missing in Doris
            (m2 + 1_000, "RID_M2_A"),    // matched
        ]);
        let doris = FakeTimeSide::new([
            (m0 + 1_000, "RID_M0_A"),
            (m0 + 1_000, "RID_M0_A"), // duplicate in Doris -> COUNT(DISTINCT) = 1
            (m1 + 1_000, "RID_M1_A"),
            (m2 + 1_000, "RID_M2_A"),
            (m2 + 2_000, "RID_M2_EXTRA"), // extra in Doris
        ]);

        // 1. Normal run: finds missing in m1 and extra in m2; reconciled_through stops at m1.
        let req = TimeReconcileRequest::new(TimeRange::new(m0 - 1, m3));
        let rep = reconcile_time(&oracle, &doris, &req).await.unwrap();
        assert!(!rep.is_clean());
        assert_eq!(rep.buckets, 3);
        assert_eq!(rep.matched_buckets, 1);
        assert_eq!(rep.missing_rowids, vec!["RID_M1_MISS"]);
        assert_eq!(rep.extra_rowids, vec!["RID_M2_EXTRA"]);
        assert_eq!(rep.reconciled_through_micros, m1);
        assert_eq!(rep.queries(), 6); // 2 bucket counts + 2*2 mismatched bucket diffs

        // 2. Purge cutoff skips m0 and m1 -> only m2 compared (only extra, no missing -> clean!).
        let mut req_purged = TimeReconcileRequest::new(TimeRange::new(m0 - 1, m3));
        req_purged.purge_cutoff_micros = Some(m2 - 1);
        let rep_purged = reconcile_time(&oracle, &doris, &req_purged).await.unwrap();
        assert!(rep_purged.is_clean());
        assert!(rep_purged.skipped_purged.is_some());
        assert_eq!(rep_purged.extra_rowids, vec!["RID_M2_EXTRA"]);
        assert_eq!(rep_purged.reconciled_through_micros, m3);

        // 3. Query budget exhaustion (max_queries = 4: 2 counts + 1 bucket diff; 2nd is unresolved).
        let mut req_budget = TimeReconcileRequest::new(TimeRange::new(m0 - 1, m3));
        req_budget.limits.max_queries = 4;
        let rep_budget = reconcile_time(&oracle, &doris, &req_budget).await.unwrap();
        assert!(!rep_budget.is_clean());
        assert!(rep_budget.budget_exhausted);
        assert_eq!(rep_budget.unresolved_buckets.len(), 1);
        assert_eq!(rep_budget.queries(), 4);

        // 4. Truncation (max_rowids_per_bucket = 1) is ALWAYS inconclusive (never Pass).
        let mut req_trunc = TimeReconcileRequest::new(TimeRange::new(m0 - 1, m3));
        req_trunc.limits.max_rowids_per_bucket = 1;
        let rep_trunc = reconcile_time(&oracle, &doris, &req_trunc).await.unwrap();
        assert!(rep_trunc.keys_truncated);
        assert!(!rep_trunc.is_clean());
        assert!(rep_trunc.summary().contains("truncated/inconclusive"));
    }

    /// Review rv-jobs #2: a cancel stops the per-bucket key queries at the next bucket instead
    /// of running every mismatched bucket's queries first.
    #[tokio::test]
    async fn cancel_stops_between_mismatched_buckets() {
        use std::sync::atomic::{AtomicUsize, Ordering};
        struct Cancelling {
            inner: FakeTimeSide,
            token: dse_core::CancelToken,
            rowid_queries: AtomicUsize,
        }
        #[async_trait]
        impl TimeKeySide for Cancelling {
            async fn bucket_counts(
                &self,
                range: TimeRange,
                bucket_secs: u64,
            ) -> Result<Vec<TimeBucketCount>> {
                self.inner.bucket_counts(range, bucket_secs).await
            }
            async fn rowids_limited(
                &self,
                range: TimeRange,
                max_rowids: usize,
            ) -> Result<(Vec<String>, bool)> {
                self.rowid_queries.fetch_add(1, Ordering::SeqCst);
                self.token.cancel("operator");
                self.inner.rowids_limited(range, max_rowids).await
            }
        }
        let m0 = (1_700_000_040_000_000i64 / MIN) * MIN;
        let token = dse_core::CancelToken::new();
        let oracle = Cancelling {
            inner: FakeTimeSide::new([(m0 + 1, "A"), (m0 + MIN + 1, "B"), (m0 + 2 * MIN + 1, "C")]),
            token: token.clone(),
            rowid_queries: AtomicUsize::new(0),
        };
        let doris = FakeTimeSide::new(Vec::<(i64, String)>::new());
        let req = TimeReconcileRequest::new(TimeRange::new(m0 - 1, m0 + 3 * MIN));
        let res = token
            .clone()
            .scope(reconcile_time(&oracle, &doris, &req))
            .await;
        assert!(matches!(res, Err(Error::Cancelled(_))), "{res:?}");
        assert_eq!(
            oracle.rowid_queries.load(Ordering::SeqCst),
            1,
            "one bucket only"
        );
    }

    #[test]
    fn dst_reconcile_where_clause_and_bucket_keying_america_la_and_taipei() {
        let at = MetaColumn::CdcCreatedAt.default_name();
        use chrono::NaiveDate;

        let make_binding = |tz: &str, col_ty: OracleColumnType| TimeReconcileBinding {
            oracle_owner: "MFG".into(),
            oracle_cdc_table: "LOT_CDC".into(),
            oracle_created_at_col: "CDC_CREATED_AT".into(),
            oracle_created_at_type: col_ty,
            source_timezone: tz.into(),
            doris_db: "dse_log".into(),
            doris_log_table: "lot_hist".into(),
            meta_names: MetaColumnNames::defaults(),
            doris_rowid_column: MetaColumn::CdcRowid.default_name().into(),
            log_epoch: Some(1),
        };

        // 1. America/Los_Angeles + TIMESTAMP(6) across 2026-11-01 01:00..02:00 fall-back:
        //    earliest(01:00) = 08:00 UTC (-07:00), latest(02:00) = 10:00 UTC (-08:00),
        //    covering BOTH occurrences, and bucket key uses CONVERT_TZ(..., 'UTC', 'America/Los_Angeles').
        let la_ts = DorisTimeSqlSpec::from_binding(&make_binding(
            "America/Los_Angeles",
            OracleColumnType::Timestamp { scale: 6 },
        ))
        .unwrap();
        let fb_lo = NaiveDate::from_ymd_opt(2026, 11, 1)
            .unwrap()
            .and_hms_opt(1, 0, 0)
            .unwrap()
            .and_utc()
            .timestamp_micros();
        let fb_hi = NaiveDate::from_ymd_opt(2026, 11, 1)
            .unwrap()
            .and_hms_opt(1, 59, 59)
            .unwrap()
            .and_utc()
            .timestamp_micros();
        let fb_sql = la_ts
            .bucket_count_sql(TimeRange::new(fb_lo, fb_hi))
            .unwrap();
        assert!(
            fb_sql.contains(&format!(
                "DATE_TRUNC(CONVERT_TZ(`{at}`, 'UTC', 'America/Los_Angeles'), 'minute')"
            )),
            "TZ-naive LA bucket must key in native local time: {fb_sql}"
        );
        assert!(
            fb_sql.contains("2026-11-01 08:00:00.000000")
                && fb_sql.contains("2026-11-01 09:59:59.000000"),
            "fall-back coarse UTC range must span PDT earliest to PST latest: {fb_sql}"
        );

        // 2. America/Los_Angeles + TIMESTAMP(6) with a bound inside the non-existent
        //    2026-03-08 02:30 spring-forward gap does not error and falls back to +/-24h coarse UTC.
        let gap_lo = NaiveDate::from_ymd_opt(2026, 3, 8)
            .unwrap()
            .and_hms_opt(1, 50, 0)
            .unwrap()
            .and_utc()
            .timestamp_micros();
        let gap_hi = NaiveDate::from_ymd_opt(2026, 3, 8)
            .unwrap()
            .and_hms_opt(2, 30, 0)
            .unwrap()
            .and_utc()
            .timestamp_micros();
        let gap_sql = la_ts.where_clause(TimeRange::new(gap_lo, gap_hi)).unwrap();
        assert!(gap_sql.contains(&format!(
            "CONVERT_TZ(`{at}`, 'UTC', 'America/Los_Angeles') <= '2026-03-08 02:30:00.000000'"
        )));

        // 3. America/Los_Angeles + TIMESTAMP(6) WITH TIME ZONE: pure UTC buckets, no CONVERT_TZ.
        let la_tstz = DorisTimeSqlSpec::from_binding(&make_binding(
            "America/Los_Angeles",
            OracleColumnType::TimestampTz { scale: 6 },
        ))
        .unwrap();
        let tz_sql = la_tstz
            .bucket_count_sql(TimeRange::new(fb_lo, fb_hi))
            .unwrap();
        assert!(
            !tz_sql.contains("CONVERT_TZ"),
            "TSTZ must stay in UTC: {tz_sql}"
        );
        assert!(tz_sql.contains(&format!("DATE_TRUNC(`{at}`, 'minute')")));

        // 4. Asia/Taipei (no DST) + TIMESTAMP(6): CONVERT_TZ to Asia/Taipei, unambiguous -8h offset.
        let tpe_ts = DorisTimeSqlSpec::from_binding(&make_binding(
            "Asia/Taipei",
            OracleColumnType::Timestamp { scale: 6 },
        ))
        .unwrap();
        let tpe_sql = tpe_ts
            .bucket_count_sql(TimeRange::new(fb_lo, fb_hi))
            .unwrap();
        assert!(tpe_sql.contains(&format!("CONVERT_TZ(`{at}`, 'UTC', 'Asia/Taipei')")));
        assert!(tpe_sql.contains("2026-10-31 17:00:00.000000"));
    }
}
