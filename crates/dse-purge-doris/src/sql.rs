//! Pure SQL builders and Doris metadata parsers for `dse-purge-doris`.

use crate::types::{
    PartitionDecision, PartitionInfo, PartitionPurgeOp, PartitionUpperBound, PurgeCutoff,
};
use chrono::{DateTime, NaiveDate, NaiveDateTime, TimeZone, Utc};
use chrono_tz::Tz;
use dse_core::{Error, Result};
use std::collections::BTreeMap;

/// Validate a Doris database, table, column, or partition identifier.
pub fn validate_ident(ident: &str) -> Result<()> {
    if ident.is_empty() || ident.len() > 128 {
        return Err(Error::InvalidInput(format!(
            "invalid Doris identifier '{ident}': length must be 1..=128"
        )));
    }
    let mut chars = ident.chars();
    let first = chars.next().expect("non-empty");
    if !(first.is_ascii_alphabetic() || first == '_') {
        return Err(Error::InvalidInput(format!(
            "invalid Doris identifier '{ident}': must start with ASCII letter or underscore"
        )));
    }
    if !chars.all(|c| c.is_ascii_alphanumeric() || c == '_') {
        return Err(Error::InvalidInput(format!(
            "invalid Doris identifier '{ident}': only ASCII letters, digits, and underscores allowed"
        )));
    }
    Ok(())
}

/// Quote a validated Doris identifier with backticks.
pub fn quote_ident(ident: &str) -> Result<String> {
    validate_ident(ident)?;
    Ok(format!("`{ident}`"))
}

/// Format a validated `\`db\`.\`table\`` reference.
pub fn format_table_ref(db: &str, table: &str) -> Result<String> {
    Ok(format!("{}.{}", quote_ident(db)?, quote_ident(table)?))
}

/// Escape a string value for inclusion inside single-quoted SQL literals.
pub fn escape_sql_string(s: &str) -> String {
    s.replace('\\', "\\\\").replace('\'', "\\'")
}

/// Escape a string value for inclusion inside double-quoted Doris property literals.
pub fn escape_prop_value(s: &str) -> String {
    s.replace('\\', "\\\\").replace('"', "\\\"")
}

/// A complete single-quoted Doris string literal.
pub fn string_literal(s: &str) -> String {
    format!("'{}'", escape_sql_string(s))
}

/// A complete double-quoted Doris property literal (`"key"` or `"value"`).
pub fn prop_literal(s: &str) -> String {
    format!("\"{}\"", escape_prop_value(s))
}

/// A purge cursor key rendered as a Doris literal: an integer serial, or a
/// quoted, escaped time value. Only the constructors build one, so a raw
/// string can never reach the delete-batch SQL.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct KeyLiteral(String);

impl KeyLiteral {
    /// An integer serial key, rendered unquoted.
    pub fn serial(v: i128) -> Self {
        Self(v.to_string())
    }

    /// A time or date key as Doris returned it, rendered as a string literal.
    pub fn text(v: &str) -> Self {
        Self(string_literal(v))
    }

    /// The literal's SQL text.
    pub fn as_sql(&self) -> &str {
        &self.0
    }
}

/// Format a [`PurgeCutoff`] as a Doris SQL literal.
pub fn format_cutoff_literal(cutoff: PurgeCutoff) -> String {
    match cutoff {
        PurgeCutoff::BeforeTime(ts) => {
            format!("'{}'", ts.format("%Y-%m-%d %H:%M:%S%.6f"))
        }
        PurgeCutoff::BeforeDate(d) => format!("'{}'", d.format("%Y-%m-%d")),
        PurgeCutoff::BeforeSerial(s) => s.to_string(),
    }
}

/// `SHOW PARTITIONS FROM \`db\`.\`tbl\``.
pub fn build_show_partitions_sql(db: &str, table: &str) -> Result<String> {
    Ok(format!(
        "SHOW PARTITIONS FROM {}",
        format_table_ref(db, table)?
    ))
}

/// `SHOW CREATE TABLE \`db\`.\`tbl\``.
pub fn build_show_create_table_sql(db: &str, table: &str) -> Result<String> {
    Ok(format!(
        "SHOW CREATE TABLE {}",
        format_table_ref(db, table)?
    ))
}

/// `ALTER TABLE \`db\`.\`tbl\` SET ("dynamic_partition.enable" = "true", ...)`.
pub fn build_alter_dynamic_partition_sql(
    db: &str,
    table: &str,
    props: &BTreeMap<String, String>,
) -> Result<String> {
    if props.is_empty() {
        return Err(Error::InvalidInput(
            "dynamic_partition properties must not be empty".into(),
        ));
    }
    let tbl = format_table_ref(db, table)?;
    let mut pairs = Vec::with_capacity(props.len());
    for (k, v) in props {
        if !k.starts_with("dynamic_partition.")
            || !k
                .chars()
                .all(|c| c.is_ascii_alphanumeric() || c == '_' || c == '.')
        {
            return Err(Error::InvalidInput(format!(
                "invalid dynamic partition property key '{k}'"
            )));
        }
        pairs.push(format!("{} = {}", prop_literal(k), prop_literal(v)));
    }
    Ok(format!("ALTER TABLE {tbl} SET ({})", pairs.join(", ")))
}

/// `ALTER TABLE \`db\`.\`tbl\` DROP PARTITION \`p\``.
pub fn build_drop_partition_sql(db: &str, table: &str, partition: &str) -> Result<String> {
    Ok(format!(
        "ALTER TABLE {} DROP PARTITION {}",
        format_table_ref(db, table)?,
        quote_ident(partition)?
    ))
}

/// `TRUNCATE TABLE \`db\`.\`tbl\` PARTITION (\`p\`)`.
pub fn build_truncate_partition_sql(db: &str, table: &str, partition: &str) -> Result<String> {
    Ok(format!(
        "TRUNCATE TABLE {} PARTITION ({})",
        format_table_ref(db, table)?,
        quote_ident(partition)?
    ))
}

/// `SELECT COUNT(*) FROM \`db\`.\`tbl\` WHERE \`col\` < <cutoff>`.
pub fn build_count_before_cutoff_sql(
    db: &str,
    table: &str,
    column: &str,
    cutoff: PurgeCutoff,
    scope: Option<EpochScope<'_>>,
) -> Result<String> {
    Ok(format!(
        "SELECT COUNT(*) FROM {} WHERE {} < {}{}",
        format_table_ref(db, table)?,
        quote_ident(column)?,
        format_cutoff_literal(cutoff),
        scope_predicate(scope)?
    ))
}

/// Restricts a lightweight delete to rows of one epoch (`AND \`epoch_col\` = N`), so a serial
/// cutoff only touches the serial space it was taken from.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct EpochScope<'a> {
    pub column: &'a str,
    pub epoch: u32,
}

fn scope_predicate(scope: Option<EpochScope<'_>>) -> Result<String> {
    Ok(match scope {
        Some(s) => format!(" AND {} = {}", quote_ident(s.column)?, s.epoch),
        None => String::new(),
    })
}

/// Earliest created-at, and lowest current-epoch serial, of log rows not yet applied to raw:
/// a batch above `applied_batch_id`, a later epoch, or a current-epoch serial at or above
/// `first_unsettled_serial` (an open hole or the high watermark).
#[allow(clippy::too_many_arguments)]
pub fn build_first_unapplied_log_sql(
    db: &str,
    table: &str,
    created_at_col: &str,
    serial_col: &str,
    batch_col: &str,
    epoch_col: &str,
    epoch: u32,
    applied_batch_id: u64,
    first_unsettled_serial: u64,
) -> Result<String> {
    let tbl = format_table_ref(db, table)?;
    let created = quote_ident(created_at_col)?;
    let sid = quote_ident(serial_col)?;
    let batch = quote_ident(batch_col)?;
    let ep = quote_ident(epoch_col)?;
    Ok(format!(
        "SELECT MIN({created}), MIN(CASE WHEN {ep} = {epoch} THEN {sid} END) FROM {tbl} \
         WHERE {batch} > {applied_batch_id} OR {ep} > {epoch} \
         OR ({ep} = {epoch} AND {sid} >= {first_unsettled_serial})"
    ))
}

#[derive(Debug, Clone, Copy)]
pub(crate) enum BoundExpr<'a> {
    Bind,
    Literal(&'a KeyLiteral),
}

#[derive(Debug, Clone, Copy)]
pub(crate) enum CutoffExpr {
    Bind,
    Literal(PurgeCutoff),
}

#[derive(Debug, Clone)]
pub(crate) enum DeleteScope {
    None,
    Epoch {
        column: String,
        epoch: u32,
    },
    PriorEpochs {
        epoch_col: String,
        batch_col: String,
    },
    CurrentEpochTime {
        epoch_col: String,
        batch_col: String,
        serial_col: String,
    },
    CurrentEpochSettled {
        epoch_col: String,
        batch_col: String,
        serial_col: String,
    },
}

pub(crate) fn delete_scope_predicate(scope: &DeleteScope) -> Result<String> {
    match scope {
        DeleteScope::None => Ok(String::new()),
        DeleteScope::Epoch { column, epoch } => scope_predicate(Some(EpochScope {
            column,
            epoch: *epoch,
        })),
        DeleteScope::PriorEpochs {
            epoch_col,
            batch_col,
        } => Ok(format!(
            " AND {} < ? AND {} <= ?",
            quote_ident(epoch_col)?,
            quote_ident(batch_col)?,
        )),
        DeleteScope::CurrentEpochTime {
            epoch_col,
            batch_col,
            serial_col,
        } => Ok(format!(
            " AND {} = ? AND {} <= ? AND {} IS NULL",
            quote_ident(epoch_col)?,
            quote_ident(batch_col)?,
            quote_ident(serial_col)?,
        )),
        DeleteScope::CurrentEpochSettled {
            epoch_col,
            batch_col,
            serial_col,
        } => Ok(format!(
            " AND {} = ? AND {} <= ? AND {} < ?",
            quote_ident(epoch_col)?,
            quote_ident(batch_col)?,
            quote_ident(serial_col)?,
        )),
    }
}

/// SQL to find the upper key and row count of the next bounded batch of rows `< cutoff`.
///
/// `prev_upper_literal` is `None` for the first batch and `Some(sql_literal)` for subsequent
/// batches (`col > prev_upper`), guaranteeing strict forward progress even when many rows share
/// the same timestamp or serial value.
pub fn build_next_delete_batch_sql(
    db: &str,
    table: &str,
    column: &str,
    prev_upper: Option<&KeyLiteral>,
    cutoff: PurgeCutoff,
    batch_rows: u64,
    scope: Option<EpochScope<'_>>,
) -> Result<String> {
    let delete_scope = match scope {
        Some(s) => DeleteScope::Epoch {
            column: s.column.to_string(),
            epoch: s.epoch,
        },
        None => DeleteScope::None,
    };
    build_next_delete_batch_scoped_sql(
        db,
        table,
        column,
        prev_upper.map(BoundExpr::Literal),
        CutoffExpr::Literal(cutoff),
        batch_rows,
        &delete_scope,
    )
}

pub(crate) fn build_next_delete_batch_scoped_sql(
    db: &str,
    table: &str,
    column: &str,
    prev_upper: Option<BoundExpr<'_>>,
    cutoff: CutoffExpr,
    batch_rows: u64,
    scope: &DeleteScope,
) -> Result<String> {
    if batch_rows == 0 {
        return Err(Error::InvalidInput("batch_rows must be positive".into()));
    }
    let tbl = format_table_ref(db, table)?;
    let col = quote_ident(column)?;
    let cut = match cutoff {
        CutoffExpr::Bind => "?".to_string(),
        CutoffExpr::Literal(c) => format_cutoff_literal(c),
    };
    let scoped = delete_scope_predicate(scope)?;
    let predicate = match prev_upper {
        Some(BoundExpr::Bind) => format!("{col} > ? AND {col} < {cut}{scoped}"),
        Some(BoundExpr::Literal(prev)) => {
            format!("{col} > {} AND {col} < {cut}{scoped}", prev.as_sql())
        }
        None => format!("{col} < {cut}{scoped}"),
    };
    Ok(format!(
        "SELECT MAX(`__dse_k`), COUNT(*) FROM (\
            SELECT {col} AS `__dse_k` FROM {tbl} \
            WHERE {predicate} \
            ORDER BY {col} ASC LIMIT {batch_rows}\
        ) `__dse_batch`"
    ))
}

/// SQL to delete one bounded batch (`[prev_upper, batch_upper]` strictly below `cutoff`).
pub fn build_delete_batch_sql(
    db: &str,
    table: &str,
    column: &str,
    prev_upper: Option<&KeyLiteral>,
    batch_upper: &KeyLiteral,
    cutoff: PurgeCutoff,
    scope: Option<EpochScope<'_>>,
) -> Result<String> {
    let delete_scope = match scope {
        Some(s) => DeleteScope::Epoch {
            column: s.column.to_string(),
            epoch: s.epoch,
        },
        None => DeleteScope::None,
    };
    build_delete_batch_scoped_sql(
        db,
        table,
        column,
        prev_upper.map(BoundExpr::Literal),
        BoundExpr::Literal(batch_upper),
        CutoffExpr::Literal(cutoff),
        &delete_scope,
    )
}

pub(crate) fn build_delete_batch_scoped_sql(
    db: &str,
    table: &str,
    column: &str,
    prev_upper: Option<BoundExpr<'_>>,
    upper: BoundExpr<'_>,
    cutoff: CutoffExpr,
    scope: &DeleteScope,
) -> Result<String> {
    let tbl = format_table_ref(db, table)?;
    let col = quote_ident(column)?;
    let upper_sql = match upper {
        BoundExpr::Bind => "?",
        BoundExpr::Literal(u) => u.as_sql(),
    };
    let cut = match cutoff {
        CutoffExpr::Bind => "?".to_string(),
        CutoffExpr::Literal(c) => format_cutoff_literal(c),
    };
    let scoped = delete_scope_predicate(scope)?;
    let predicate = match prev_upper {
        Some(BoundExpr::Bind) => {
            format!("{col} > ? AND {col} <= {upper_sql} AND {col} < {cut}{scoped}")
        }
        Some(BoundExpr::Literal(prev)) => format!(
            "{col} > {} AND {col} <= {upper_sql} AND {col} < {cut}{scoped}",
            prev.as_sql()
        ),
        None => format!("{col} <= {upper_sql} AND {col} < {cut}{scoped}"),
    };
    Ok(format!("DELETE FROM {tbl} WHERE {predicate}"))
}

/// SQL to count exact rows matching one bounded batch predicate (for accurate rows_purged reporting).
pub fn build_count_batch_sql(
    db: &str,
    table: &str,
    column: &str,
    prev_upper: Option<&KeyLiteral>,
    batch_upper: &KeyLiteral,
    cutoff: PurgeCutoff,
    scope: Option<EpochScope<'_>>,
) -> Result<String> {
    let delete_scope = match scope {
        Some(s) => DeleteScope::Epoch {
            column: s.column.to_string(),
            epoch: s.epoch,
        },
        None => DeleteScope::None,
    };
    build_count_batch_scoped_sql(
        db,
        table,
        column,
        prev_upper.map(BoundExpr::Literal),
        BoundExpr::Literal(batch_upper),
        CutoffExpr::Literal(cutoff),
        &delete_scope,
    )
}

pub(crate) fn build_count_batch_scoped_sql(
    db: &str,
    table: &str,
    column: &str,
    prev_upper: Option<BoundExpr<'_>>,
    upper: BoundExpr<'_>,
    cutoff: CutoffExpr,
    scope: &DeleteScope,
) -> Result<String> {
    let tbl = format_table_ref(db, table)?;
    let col = quote_ident(column)?;
    let upper_sql = match upper {
        BoundExpr::Bind => "?",
        BoundExpr::Literal(u) => u.as_sql(),
    };
    let cut = match cutoff {
        CutoffExpr::Bind => "?".to_string(),
        CutoffExpr::Literal(c) => format_cutoff_literal(c),
    };
    let scoped = delete_scope_predicate(scope)?;
    let predicate = match prev_upper {
        Some(BoundExpr::Bind) => {
            format!("{col} > ? AND {col} <= {upper_sql} AND {col} < {cut}{scoped}")
        }
        Some(BoundExpr::Literal(prev)) => format!(
            "{col} > {} AND {col} <= {upper_sql} AND {col} < {cut}{scoped}",
            prev.as_sql()
        ),
        None => format!("{col} <= {upper_sql} AND {col} < {cut}{scoped}"),
    };
    Ok(format!("SELECT COUNT(*) FROM {tbl} WHERE {predicate}"))
}

/// `ALTER TABLE \`db\`.\`tbl\` MODIFY COMMENT '...'` (used to stamp the DataInit backup marker).
pub fn build_modify_table_comment_sql(db: &str, table: &str, comment: &str) -> Result<String> {
    Ok(format!(
        "ALTER TABLE {} MODIFY COMMENT {}",
        format_table_ref(db, table)?,
        string_literal(comment)
    ))
}

/// `DROP TABLE IF EXISTS \`db\`.\`tbl\``.
pub fn build_drop_table_sql(db: &str, table: &str) -> Result<String> {
    Ok(format!(
        "DROP TABLE IF EXISTS {}",
        format_table_ref(db, table)?
    ))
}

/// Query `information_schema.tables` for all tables and views in `db`.
pub fn build_list_tables_sql(db: &str) -> Result<String> {
    validate_ident(db)?;
    Ok(format!(
        "SELECT TABLE_NAME, TABLE_TYPE, COALESCE(TABLE_COMMENT, '') \
         FROM information_schema.tables \
         WHERE TABLE_SCHEMA = {} \
         ORDER BY TABLE_NAME",
        string_literal(db)
    ))
}

/// Parse the exclusive upper bound from Doris `SHOW PARTITIONS` `Range` text.
///
/// Examples:
/// - `[types: [DATEV2]; keys: [2026-01-01]; ..types: [DATEV2]; keys: [2026-01-02]; )`
/// - `[types: [DATETIMEV2]; keys: [2026-01-01 00:00:00]; ..types: [DATETIMEV2]; keys: [2026-01-02 00:00:00]; )`
/// - `[types: [BIGINT]; keys: [0]; ..types: [BIGINT]; keys: [1000]; )`
/// - `[types: [DATEV2]; keys: [2026-01-01]; ..types: [DATEV2]; keys: [MAXVALUE]; )`
pub fn parse_partition_upper_bound(range_raw: &str) -> PartitionUpperBound {
    let Some((_, upper_side)) = range_raw.split_once("..") else {
        return PartitionUpperBound::Unknown(range_raw.to_string());
    };
    let Some((_, after_keys)) = upper_side.split_once("keys:") else {
        return PartitionUpperBound::Unknown(range_raw.to_string());
    };
    let after_keys = after_keys.trim();
    let Some(start) = after_keys.find('[') else {
        return PartitionUpperBound::Unknown(range_raw.to_string());
    };
    let rest = &after_keys[start + 1..];
    let Some(end) = rest.find(']') else {
        return PartitionUpperBound::Unknown(range_raw.to_string());
    };
    let raw_key = rest[..end].trim();
    if raw_key.eq_ignore_ascii_case("MAXVALUE") {
        return PartitionUpperBound::MaxValue;
    }
    if raw_key.contains(',') {
        // Multi-column range partition: do not guess single-column ordering.
        return PartitionUpperBound::Unknown(raw_key.to_string());
    }
    if let Ok(d) = NaiveDate::parse_from_str(raw_key, "%Y-%m-%d") {
        return PartitionUpperBound::Date(d);
    }
    for fmt in ["%Y-%m-%d %H:%M:%S%.f", "%Y-%m-%d %H:%M:%S"] {
        if let Ok(dt) = NaiveDateTime::parse_from_str(raw_key, fmt) {
            return PartitionUpperBound::DateTime(dt.and_utc());
        }
    }
    if let Ok(n) = raw_key.parse::<i128>() {
        return PartitionUpperBound::Serial(n);
    }
    PartitionUpperBound::Unknown(raw_key.to_string())
}

/// Parse a Doris `DATETIME`/`DATE` text value (read on a `+00:00` session) as UTC.
pub fn parse_doris_utc(raw: &str) -> Result<DateTime<Utc>> {
    let raw = raw.trim();
    for fmt in ["%Y-%m-%d %H:%M:%S%.f", "%Y-%m-%d %H:%M:%S"] {
        if let Ok(dt) = NaiveDateTime::parse_from_str(raw, fmt) {
            return Ok(dt.and_utc());
        }
    }
    if let Ok(d) = NaiveDate::parse_from_str(raw, "%Y-%m-%d")
        && let Some(dt) = d.and_hms_opt(0, 0, 0)
    {
        return Ok(dt.and_utc());
    }
    Err(Error::Backend(format!(
        "unexpected Doris datetime value '{raw}'"
    )))
}

/// [`decide_partition_purge_in`] for partitions whose `DATE` / `DATETIME` bounds are UTC (the
/// `log` layer, whose time columns are written on a `+00:00` session).
pub fn decide_partition_purge(
    info: &PartitionInfo,
    cutoff: PurgeCutoff,
    action_if_eligible: PartitionDecision,
) -> PartitionDecision {
    decide_partition_purge_in(info, cutoff, action_if_eligible, Tz::UTC)
}

/// `local` read as a wall-clock time in `tz`, as an instant. `latest` picks the later instant of
/// an ambiguous (DST fold) time; a time inside a DST gap has none.
fn local_instant(local: NaiveDateTime, tz: Tz, latest: bool) -> Option<DateTime<Utc>> {
    let mapped = tz.from_local_datetime(&local);
    let chosen = if latest {
        mapped.latest()
    } else {
        mapped.earliest()
    };
    chosen.map(|t| t.with_timezone(&Utc))
}

/// Decide whether a single range partition is completely below `cutoff` and eligible for purge.
///
/// Because Doris range partitions are half-open `[lower, upper)`, a partition is strictly older
/// than `cutoff` if and only if `upper <= cutoff`. Any partition straddling `cutoff` or ending
/// at `MAXVALUE` is skipped.
///
/// `partition_tz` is the zone the partition column's `DATE` / `DATETIME` values are local to: a
/// `raw` table partitioned by a local business date ends a partition at local midnight, not UTC
/// midnight. Bounds are converted conservatively (the latest instant for an upper bound, the
/// earliest for a date cutoff) and a bound that does not exist in the zone is skipped.
pub fn decide_partition_purge_in(
    info: &PartitionInfo,
    cutoff: PurgeCutoff,
    action_if_eligible: PartitionDecision,
    partition_tz: Tz,
) -> PartitionDecision {
    let midnight = |d: NaiveDate| d.and_hms_opt(0, 0, 0).expect("midnight");
    let not_in_zone = |what: &str| PartitionDecision::Skip {
        reason: format!("{what} does not exist in time zone {partition_tz}"),
    };
    match (&info.upper_bound, cutoff) {
        (PartitionUpperBound::MaxValue, _) => PartitionDecision::Skip {
            reason: "unbounded MAXVALUE partition".into(),
        },
        (PartitionUpperBound::Unknown(raw), _) => PartitionDecision::Skip {
            reason: format!("unparseable partition upper bound '{raw}'"),
        },
        (PartitionUpperBound::Date(upper), PurgeCutoff::BeforeDate(cut)) => {
            if *upper <= cut {
                action_if_eligible
            } else {
                PartitionDecision::Skip {
                    reason: format!("upper bound {upper} exceeds cutoff {cut}"),
                }
            }
        }
        (PartitionUpperBound::Date(upper), PurgeCutoff::BeforeTime(cut)) => {
            let Some(upper_at) = local_instant(midnight(*upper), partition_tz, true) else {
                return not_in_zone(&format!("upper bound {upper} 00:00"));
            };
            if upper_at <= cut {
                action_if_eligible
            } else {
                PartitionDecision::Skip {
                    reason: format!(
                        "upper bound {} exceeds cutoff {}",
                        upper_at.to_rfc3339(),
                        cut.to_rfc3339()
                    ),
                }
            }
        }
        (PartitionUpperBound::DateTime(upper), PurgeCutoff::BeforeTime(cut)) => {
            // Parsed as UTC wall-clock text; re-read it in the partition zone.
            let Some(upper_at) = local_instant(upper.naive_utc(), partition_tz, true) else {
                return not_in_zone(&format!("upper bound {}", upper.naive_utc()));
            };
            if upper_at <= cut {
                action_if_eligible
            } else {
                PartitionDecision::Skip {
                    reason: format!(
                        "upper bound {} exceeds cutoff {}",
                        upper_at.to_rfc3339(),
                        cut.to_rfc3339()
                    ),
                }
            }
        }
        (PartitionUpperBound::DateTime(upper), PurgeCutoff::BeforeDate(cut)) => {
            // Both are wall-clock values in the partition zone: compare them as such.
            let upper_local = upper.naive_utc();
            let cut_local = midnight(cut);
            if upper_local <= cut_local {
                action_if_eligible
            } else {
                PartitionDecision::Skip {
                    reason: format!("upper bound {upper_local} exceeds cutoff {cut_local}"),
                }
            }
        }
        (PartitionUpperBound::Serial(upper), PurgeCutoff::BeforeSerial(cut)) => {
            if *upper <= i128::from(cut) {
                action_if_eligible
            } else {
                PartitionDecision::Skip {
                    reason: format!("upper bound {upper} exceeds cutoff {cut}"),
                }
            }
        }
        (upper, cut) => PartitionDecision::Skip {
            reason: format!("partition bound {upper:?} is incompatible with cutoff {cut:?}"),
        },
    }
}

/// Helper converting [`PartitionPurgeOp`] into its corresponding [`PartitionDecision`].
pub const fn op_to_decision(op: PartitionPurgeOp) -> PartitionDecision {
    match op {
        PartitionPurgeOp::Drop => PartitionDecision::Drop,
        PartitionPurgeOp::Truncate => PartitionDecision::Truncate,
    }
}

/// Parse `"dynamic_partition.*" = "..."` properties out of `SHOW CREATE TABLE` DDL.
pub fn parse_dynamic_partition_properties(create_ddl: &str) -> BTreeMap<String, String> {
    let mut out = BTreeMap::new();
    for line in create_ddl.lines() {
        let trimmed = line.trim().trim_end_matches(',');
        if !trimmed.starts_with("\"dynamic_partition.") {
            continue;
        }
        if let Some((lhs, rhs)) = trimmed.split_once('=') {
            let key = lhs.trim().trim_matches('"');
            let val = rhs.trim().trim_matches('"');
            out.insert(key.to_string(), val.to_string());
        }
    }
    out
}

/// Compute the UTC cutoff implied by a `DynamicPartitionConfig` relative to `now_utc`.
pub fn dynamic_partition_cutoff_utc(
    cfg: &crate::types::DynamicPartitionConfig,
    now_utc: DateTime<Utc>,
) -> DateTime<Utc> {
    use crate::types::DynamicPartitionTimeUnit;
    use chrono::Duration as ChronoDuration;

    let n = i64::from(cfg.retain_units);
    match cfg.time_unit {
        DynamicPartitionTimeUnit::Hour => now_utc - ChronoDuration::hours(n),
        DynamicPartitionTimeUnit::Day => now_utc - ChronoDuration::days(n),
        DynamicPartitionTimeUnit::Week => now_utc - ChronoDuration::weeks(n),
        DynamicPartitionTimeUnit::Month => now_utc - ChronoDuration::days(n * 30),
        DynamicPartitionTimeUnit::Year => now_utc - ChronoDuration::days(n * 365),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::types::DynamicPartitionConfig;

    #[test]
    fn identifier_validation_blocks_injection() {
        assert!(validate_ident("mfg__mfg_lot_hist").is_ok());
        assert!(validate_ident("__cdc_created_at").is_ok());
        assert!(validate_ident("p20260101").is_ok());
        assert!(validate_ident("").is_err());
        assert!(validate_ident("1bad").is_err());
        assert!(validate_ident("bad`name").is_err());
        assert!(validate_ident("a; DROP TABLE x").is_err());
    }

    #[test]
    fn builds_valid_sql_for_all_three_purge_methods() {
        let cfg = DynamicPartitionConfig {
            retain_units: 30,
            end: Some(3),
            prefix: Some("p".into()),
            ..DynamicPartitionConfig::days(30)
        };
        let alter =
            build_alter_dynamic_partition_sql("log", "mfg__lot", &cfg.to_properties()).unwrap();
        assert!(alter.starts_with("ALTER TABLE `log`.`mfg__lot` SET ("));
        assert!(alter.contains("\"dynamic_partition.enable\" = \"true\""));
        assert!(alter.contains("\"dynamic_partition.start\" = \"-30\""));
        assert!(alter.contains("\"dynamic_partition.end\" = \"3\""));
        assert!(alter.contains("\"dynamic_partition.prefix\" = \"p\""));

        assert_eq!(
            build_drop_partition_sql("log", "mfg__lot", "p20260101").unwrap(),
            "ALTER TABLE `log`.`mfg__lot` DROP PARTITION `p20260101`"
        );
        assert_eq!(
            build_truncate_partition_sql("raw", "mfg__lot", "p20260101").unwrap(),
            "TRUNCATE TABLE `raw`.`mfg__lot` PARTITION (`p20260101`)"
        );

        let cutoff = PurgeCutoff::BeforeTime("2026-06-01T00:00:00Z".parse().unwrap());
        let cnt =
            build_count_before_cutoff_sql("log", "mfg__lot", "__cdc_created_at", cutoff, None)
                .unwrap();
        assert_eq!(
            cnt,
            "SELECT COUNT(*) FROM `log`.`mfg__lot` WHERE `__cdc_created_at` < '2026-06-01 00:00:00.000000'"
        );

        let next_b = build_next_delete_batch_sql(
            "log",
            "mfg__lot",
            "__serial_id",
            Some(&KeyLiteral::serial(100)),
            PurgeCutoff::BeforeSerial(500),
            50,
            None,
        )
        .unwrap();
        assert!(next_b.contains("WHERE `__serial_id` > 100 AND `__serial_id` < 500"));
        assert!(next_b.contains("ORDER BY `__serial_id` ASC LIMIT 50"));

        let del = build_delete_batch_sql(
            "log",
            "mfg__lot",
            "__serial_id",
            Some(&KeyLiteral::serial(100)),
            &KeyLiteral::serial(149),
            PurgeCutoff::BeforeSerial(500),
            None,
        )
        .unwrap();
        assert_eq!(
            del,
            "DELETE FROM `log`.`mfg__lot` WHERE `__serial_id` > 100 AND `__serial_id` <= 149 AND `__serial_id` < 500"
        );

        // A serial cutoff on log is scoped to its epoch.
        let scope = Some(EpochScope {
            column: "__epoch",
            epoch: 3,
        });
        let del = build_delete_batch_sql(
            "log",
            "mfg__lot",
            "__serial_id",
            None,
            &KeyLiteral::serial(149),
            PurgeCutoff::BeforeSerial(500),
            scope,
        )
        .unwrap();
        assert_eq!(
            del,
            "DELETE FROM `log`.`mfg__lot` WHERE `__serial_id` <= 149 AND `__serial_id` < 500 AND `__epoch` = 3"
        );
        let next_b = build_next_delete_batch_sql(
            "log",
            "mfg__lot",
            "__serial_id",
            None,
            PurgeCutoff::BeforeSerial(500),
            50,
            scope,
        )
        .unwrap();
        assert!(next_b.contains("WHERE `__serial_id` < 500 AND `__epoch` = 3"));
        let first = build_first_unapplied_log_sql(
            "log",
            "mfg__lot",
            "__cdc_created_at",
            "__serial_id",
            "__batch_id",
            "__epoch",
            3,
            40,
            900,
        )
        .unwrap();
        assert!(first.contains("WHERE `__batch_id` > 40 OR `__epoch` > 3"));
        assert!(first.contains("OR (`__epoch` = 3 AND `__serial_id` >= 900)"));
        assert!(
            build_count_before_cutoff_sql(
                "log",
                "mfg__lot",
                "__serial_id",
                PurgeCutoff::BeforeSerial(500),
                scope
            )
            .unwrap()
            .ends_with("< 500 AND `__epoch` = 3")
        );
    }

    #[test]
    fn parses_doris_partition_ranges_and_decides_eligibility() {
        let r_date =
            "[types: [DATEV2]; keys: [2026-01-01]; ..types: [DATEV2]; keys: [2026-01-02]; )";
        assert_eq!(
            parse_partition_upper_bound(r_date),
            PartitionUpperBound::Date(NaiveDate::from_ymd_opt(2026, 1, 2).unwrap())
        );

        let r_dt = "[types: [DATETIMEV2]; keys: [2026-01-01 00:00:00]; ..types: [DATETIMEV2]; keys: [2026-01-02 00:00:00]; )";
        assert_eq!(
            parse_partition_upper_bound(r_dt),
            PartitionUpperBound::DateTime("2026-01-02T00:00:00Z".parse().unwrap())
        );

        let r_int = "[types: [BIGINT]; keys: [0]; ..types: [BIGINT]; keys: [1000]; )";
        assert_eq!(
            parse_partition_upper_bound(r_int),
            PartitionUpperBound::Serial(1000)
        );

        let r_max = "[types: [DATEV2]; keys: [2026-01-02]; ..types: [DATEV2]; keys: [MAXVALUE]; )";
        assert_eq!(
            parse_partition_upper_bound(r_max),
            PartitionUpperBound::MaxValue
        );

        let p_old = PartitionInfo {
            name: "p20260101".into(),
            range_raw: r_date.into(),
            upper_bound: parse_partition_upper_bound(r_date),
            row_count: 100,
        };
        let p_max = PartitionInfo {
            name: "p_max".into(),
            range_raw: r_max.into(),
            upper_bound: parse_partition_upper_bound(r_max),
            row_count: 5,
        };

        let cut = PurgeCutoff::BeforeDate(NaiveDate::from_ymd_opt(2026, 1, 2).unwrap());
        assert_eq!(
            decide_partition_purge(&p_old, cut, PartitionDecision::Drop),
            PartitionDecision::Drop
        );
        assert!(matches!(
            decide_partition_purge(&p_max, cut, PartitionDecision::Drop),
            PartitionDecision::Skip { .. }
        ));

        // Cutoff strictly earlier than upper bound -> skip straddling partition
        let earlier = PurgeCutoff::BeforeDate(NaiveDate::from_ymd_opt(2026, 1, 1).unwrap());
        assert!(matches!(
            decide_partition_purge(&p_old, earlier, PartitionDecision::Drop),
            PartitionDecision::Skip { .. }
        ));
    }

    /// A `raw` table partitioned by a local business date ends each partition at local midnight.
    /// Read as UTC midnight, a west-of-UTC partition looked older than it is and was dropped
    /// with rows after the cutoff; the log layer stays UTC.
    #[test]
    fn date_partitions_of_a_local_time_zone_end_at_local_midnight() {
        let r_date =
            "[types: [DATEV2]; keys: [2026-01-01]; ..types: [DATEV2]; keys: [2026-01-02]; )";
        let p = PartitionInfo {
            name: "p20260101".into(),
            range_raw: r_date.into(),
            upper_bound: parse_partition_upper_bound(r_date),
            row_count: 1,
        };
        // 2026-01-02 00:00 in Los Angeles is 08:00 UTC; rows up to then are in the partition.
        let cut = PurgeCutoff::BeforeTime("2026-01-02T04:00:00Z".parse().unwrap());
        let la: Tz = "America/Los_Angeles".parse().unwrap();
        assert!(matches!(
            decide_partition_purge_in(&p, cut, PartitionDecision::Drop, la),
            PartitionDecision::Skip { .. }
        ));
        assert_eq!(
            decide_partition_purge(&p, cut, PartitionDecision::Drop),
            PartitionDecision::Drop,
            "UTC (log) partitions end at UTC midnight"
        );
        // Taipei midnight is 16:00 UTC the day before: eligible for a cutoff after it.
        let taipei: Tz = "Asia/Taipei".parse().unwrap();
        let cut = PurgeCutoff::BeforeTime("2026-01-01T20:00:00Z".parse().unwrap());
        assert_eq!(
            decide_partition_purge_in(&p, cut, PartitionDecision::Drop, taipei),
            PartitionDecision::Drop
        );
        // DATETIME bounds are wall-clock text in the same zone.
        let r_dt = "[types: [DATETIMEV2]; keys: [2026-01-01 00:00:00]; ..types: [DATETIMEV2]; keys: [2026-01-02 00:00:00]; )";
        let p_dt = PartitionInfo {
            upper_bound: parse_partition_upper_bound(r_dt),
            range_raw: r_dt.into(),
            ..p
        };
        let cut = PurgeCutoff::BeforeTime("2026-01-02T04:00:00Z".parse().unwrap());
        assert!(matches!(
            decide_partition_purge_in(&p_dt, cut, PartitionDecision::Drop, la),
            PartitionDecision::Skip { .. }
        ));
    }

    #[test]
    fn parses_dynamic_partition_properties_from_create_ddl() {
        let ddl = r#"CREATE TABLE `mfg__lot` (
  `__cdc_date` DATE NOT NULL
)
PROPERTIES (
"replication_allocation" = "tag.location.default: 1",
"dynamic_partition.enable" = "true",
"dynamic_partition.time_unit" = "DAY",
"dynamic_partition.start" = "-30",
"dynamic_partition.end" = "3",
"dynamic_partition.prefix" = "p"
);"#;
        let props = parse_dynamic_partition_properties(ddl);
        assert_eq!(
            props.get("dynamic_partition.start").map(String::as_str),
            Some("-30")
        );
        assert_eq!(
            props.get("dynamic_partition.time_unit").map(String::as_str),
            Some("DAY")
        );
        assert_eq!(props.len(), 5);
    }
}
