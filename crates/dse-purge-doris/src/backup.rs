//! DataInit backup retention cleanup (`raw.{table}__shadow`, docs/schema.md section 1).
//!
//! Safety invariants:
//! - Only `BASE TABLE` objects (never views) whose name matches `{non_empty_base}__shadow`
//!   (per `docs/schema.md` section 1) are considered.
//! - Every candidate MUST carry an explicit DSE backup marker (`dse:backup=true` plus a
//!   valid `retain_until=<RFC3339>` or `retain_until_ms=<epoch_ms>`) in its table `COMMENT`
//!   (or `SHOW CREATE TABLE` properties).
//! - Unmarked `__shadow` tables, live tables, views, and backups with `retain_until > now`
//!   are NEVER dropped.

use crate::sql::validate_ident;
use chrono::{DateTime, TimeZone, Utc};
use serde::{Deserialize, Serialize};

/// Required suffix for DataInit shadow/backup tables per `docs/schema.md` section 1.
pub const BACKUP_TABLE_SUFFIX: &str = "__shadow";

/// Standard DSE backup marker key stored inside table `COMMENT`.
pub const BACKUP_MARKER_KEY: &str = "dse:backup=true";

/// Parsed DSE backup marker extracted from a table's `COMMENT` or properties.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct BackupMarker {
    /// Original logical/live table name recorded in the marker (if present).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub source_table: Option<String>,
    /// UTC deadline before which the backup must be preserved.
    pub retain_until: DateTime<Utc>,
}

/// Format the canonical table `COMMENT` stamped onto a DataInit backup table after swap.
pub fn format_backup_comment(source_table: &str, retain_until: DateTime<Utc>) -> String {
    format!(
        "{BACKUP_MARKER_KEY};table={};retain_until={}",
        source_table.trim(),
        retain_until.to_rfc3339()
    )
}

/// Return `Some(base_table_name)` iff `table_name` matches `{base}__shadow` with a valid,
/// non-empty base table name per `docs/schema.md` section 1.
pub fn backup_base_table_name(table_name: &str) -> Option<&str> {
    let base = table_name.strip_suffix(BACKUP_TABLE_SUFFIX).or_else(|| {
        let (base, suffix) = table_name.rsplit_once("__backup_")?;
        (suffix.len() == 32 && suffix.bytes().all(|c| c.is_ascii_hexdigit())).then_some(base)
    })?;
    if base.is_empty() || validate_ident(base).is_err() || validate_ident(table_name).is_err() {
        return None;
    }
    Some(base)
}

/// True iff `table_name` matches the `docs/schema.md` backup naming convention (`{table}__shadow`).
pub fn is_backup_table_name(table_name: &str) -> bool {
    backup_base_table_name(table_name).is_some()
}

/// Parse a DSE backup marker from a table `COMMENT` (or `SHOW CREATE TABLE` text).
///
/// Accepts semicolon-, pipe-, or whitespace-separated key=value tokens containing:
/// - `dse:backup=true` (or `dse:backup=1`)
/// - `retain_until=<RFC3339 UTC>` OR `retain_until_ms=<u64 epoch milliseconds>`
/// - optional `table=<logical_table>`
pub fn parse_backup_marker(text: &str) -> Option<BackupMarker> {
    let mut has_marker = false;
    let mut source_table: Option<String> = None;
    let mut retain_until: Option<DateTime<Utc>> = None;

    for token in text.split([';', '|', ' ', '\t', '\n', '\r', ',']) {
        let tok = token.trim().trim_matches('"').trim_matches('\'');
        if tok.is_empty() {
            continue;
        }
        let Some((k, v)) = tok.split_once('=') else {
            continue;
        };
        let key = k.trim();
        let val = v.trim().trim_matches('"').trim_matches('\'');
        match key {
            "dse:backup" if val.eq_ignore_ascii_case("true") || val == "1" => {
                has_marker = true;
            }
            "table" | "dse:table" if !val.is_empty() => {
                source_table = Some(val.to_string());
            }
            "retain_until" | "dse:retain_until" => {
                if let Ok(dt) = val.parse::<DateTime<Utc>>() {
                    retain_until = Some(dt);
                }
            }
            "retain_until_ms" | "dse:retain_until_ms" => {
                if let Ok(ms) = val.parse::<i64>()
                    && let Some(dt) = Utc.timestamp_millis_opt(ms).single()
                {
                    retain_until = Some(dt);
                }
            }
            _ => {}
        }
    }

    if !has_marker {
        return None;
    }
    Some(BackupMarker {
        source_table,
        retain_until: retain_until?,
    })
}

/// Decision for a table discovered in the backup database.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "action", rename_all = "snake_case")]
pub enum BackupCleanupDecision {
    Drop,
    Skip { reason: String },
}

/// Inspected table entry in a [`BackupCleanupPlan`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct BackupTableEntry {
    pub database: String,
    pub table_name: String,
    pub table_type: String,
    pub comment: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub marker: Option<BackupMarker>,
    pub decision: BackupCleanupDecision,
}

/// Dry-run plan for DataInit backup table cleanup.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct BackupCleanupPlan {
    pub database: String,
    pub evaluated_at: DateTime<Utc>,
    pub entries: Vec<BackupTableEntry>,
    pub drop_candidates: Vec<String>,
}

/// Execution receipt returned after dropping expired DataInit backups.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct BackupCleanupReport {
    pub database: String,
    pub dropped: Vec<String>,
    pub skipped: Vec<(String, String)>,
}

/// Pure eligibility evaluation for a single table in `database`.
pub fn evaluate_backup_candidate(
    database: &str,
    table_name: &str,
    table_type: &str,
    comment: &str,
    now_utc: DateTime<Utc>,
) -> BackupTableEntry {
    let is_base_table = table_type.eq_ignore_ascii_case("BASE TABLE");
    let marker = parse_backup_marker(comment);

    let decision = if !is_base_table {
        BackupCleanupDecision::Skip {
            reason: format!("not a BASE TABLE (type={table_type})"),
        }
    } else if !is_backup_table_name(table_name) {
        BackupCleanupDecision::Skip {
            reason: "name does not match {table}__shadow backup naming".into(),
        }
    } else {
        match &marker {
            None => BackupCleanupDecision::Skip {
                reason: "missing valid dse:backup=true marker or retain_until timestamp".into(),
            },
            Some(m) if m.retain_until > now_utc => BackupCleanupDecision::Skip {
                reason: format!("retention active until {}", m.retain_until.to_rfc3339()),
            },
            Some(_) => BackupCleanupDecision::Drop,
        }
    };

    BackupTableEntry {
        database: database.to_string(),
        table_name: table_name.to_string(),
        table_type: table_type.to_string(),
        comment: comment.to_string(),
        marker,
        decision,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn backup_naming_and_marker_safety_never_drops_unmarked_or_live_tables() {
        let now: DateTime<Utc> = "2026-06-10T12:00:00Z".parse().unwrap();
        let past: DateTime<Utc> = "2026-06-10T11:00:00Z".parse().unwrap();
        let future: DateTime<Utc> = "2026-06-11T12:00:00Z".parse().unwrap();

        assert!(is_backup_table_name("mfg__lot_hist__shadow"));
        assert_eq!(
            backup_base_table_name("lot__backup_0123456789abcdef0123456789abcdef"),
            Some("lot")
        );
        assert!(!is_backup_table_name("lot__backup_short"));
        assert!(!is_backup_table_name(
            "lot__backup_0123456789abcdef0123456789abcdeg"
        ));
        assert!(!is_backup_table_name("__shadow"));
        assert!(!is_backup_table_name("mfg__lot_hist"));
        assert!(!is_backup_table_name("mfg__lot_hist__backup"));

        // 1. Valid expired backup -> Drop
        let expired_comment = format_backup_comment("mfg__lot_hist", past);
        let e1 = evaluate_backup_candidate(
            "raw",
            "mfg__lot_hist__shadow",
            "BASE TABLE",
            &expired_comment,
            now,
        );
        assert_eq!(e1.decision, BackupCleanupDecision::Drop);

        // 2. Valid unexpired backup -> Skip
        let active_comment = format_backup_comment("mfg__lot_hist", future);
        let e2 = evaluate_backup_candidate(
            "raw",
            "mfg__lot_hist__shadow",
            "BASE TABLE",
            &active_comment,
            now,
        );
        assert!(matches!(e2.decision, BackupCleanupDecision::Skip { .. }));

        // 3. Matching __shadow name WITHOUT marker -> NEVER Drop
        let e3 = evaluate_backup_candidate(
            "raw",
            "user_table__shadow",
            "BASE TABLE",
            "user created table",
            now,
        );
        assert!(matches!(e3.decision, BackupCleanupDecision::Skip { .. }));

        // 4. Live table WITH backup marker comment -> NEVER Drop
        let e4 =
            evaluate_backup_candidate("raw", "mfg__lot_hist", "BASE TABLE", &expired_comment, now);
        assert!(matches!(e4.decision, BackupCleanupDecision::Skip { .. }));

        // 5. VIEW matching __shadow + marker -> NEVER Drop
        let e5 = evaluate_backup_candidate(
            "raw",
            "mfg__lot_hist__shadow",
            "VIEW",
            &expired_comment,
            now,
        );
        assert!(matches!(e5.decision, BackupCleanupDecision::Skip { .. }));

        // 6. Marker with retain_until_ms also parses cleanly
        let ms_comment = format!(
            "dse:backup=true;table=t1;retain_until_ms={}",
            past.timestamp_millis()
        );
        let e6 = evaluate_backup_candidate("raw", "t1__shadow", "BASE TABLE", &ms_comment, now);
        assert_eq!(e6.decision, BackupCleanupDecision::Drop);
    }
}
