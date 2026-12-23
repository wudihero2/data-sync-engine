//! Typed SQL literal helpers for dialects without useful server-side binds
//! (Doris over the MySQL protocol). Every value that reaches Doris SQL text
//! goes through one of these, or through an integer type; dse-sqllint enforces
//! that (`workspace_doris_sql_is_injection_safe_and_bounded`).

use chrono::{NaiveDate, NaiveDateTime};

/// Hard cap on items in one generated `IN (...)` list or `OR` chain. Every
/// builder that emits such a list chunks by a cap <= this value; the lint
/// checks the cap constant, and unit tests assert the chunking.
pub const MAX_SQL_LIST_ITEMS: usize = 256;

/// Escape a string for a single-quoted MySQL/Doris literal (backslash and
/// quote escaped, NUL rejected by replacement with `\0`).
pub fn escape_string(s: &str) -> String {
    let mut out = String::with_capacity(s.len() + 2);
    for c in s.chars() {
        match c {
            '\\' => out.push_str("\\\\"),
            '\'' => out.push_str("\\'"),
            '\0' => out.push_str("\\0"),
            '\n' => out.push_str("\\n"),
            '\r' => out.push_str("\\r"),
            '\u{1a}' => out.push_str("\\Z"),
            c => out.push(c),
        }
    }
    out
}

/// `'...'` string literal.
pub fn string_literal(s: &str) -> String {
    format!("'{}'", escape_string(s))
}

/// `"..."` double-quoted string (Doris `PROPERTIES ("k" = "v")`): backslash
/// and double quote escaped.
pub fn property_literal(s: &str) -> String {
    let mut out = String::with_capacity(s.len() + 2);
    out.push('"');
    for c in s.chars() {
        match c {
            '\\' => out.push_str("\\\\"),
            '"' => out.push_str("\\\""),
            '\0' => out.push_str("\\0"),
            '\n' => out.push_str("\\n"),
            '\r' => out.push_str("\\r"),
            c => out.push(c),
        }
    }
    out.push('"');
    out
}

/// `'YYYY-MM-DD HH:MM:SS[.ffffff]'` — the formatter output only contains
/// digits, `-`, `:`, `.` and a space, so no escaping is needed.
pub fn datetime_literal(ts: &NaiveDateTime) -> String {
    format!("'{}'", ts.format("%Y-%m-%d %H:%M:%S%.6f"))
}

/// `'YYYY-MM-DD'`.
pub fn date_literal(d: &NaiveDate) -> String {
    format!("'{}'", d.format("%Y-%m-%d"))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn escapes_quotes_and_backslashes() {
        assert_eq!(string_literal("a'b\\c"), "'a\\'b\\\\c'");
        assert_eq!(string_literal("x\0y"), "'x\\0y'");
    }

    #[test]
    fn escapes_property_values() {
        assert_eq!(property_literal("a\"b\\c"), "\"a\\\"b\\\\c\"");
        assert_eq!(property_literal("true"), "\"true\"");
    }

    #[test]
    fn formats_temporal_literals() {
        let d = NaiveDate::from_ymd_opt(2026, 12, 23).unwrap();
        assert_eq!(date_literal(&d), "'2026-12-23'");
        let ts = d.and_hms_micro_opt(1, 2, 3, 4).unwrap();
        assert_eq!(datetime_literal(&ts), "'2026-12-23 01:02:03.000004'");
    }
}
