//! Literal guard for Oracle SQL text.
//!
//! Oracle hard-parses every distinct SQL text. A value written into the text
//! (`WHERE id = 42`, `IN ('A', 'B')`) instead of a bind creates a new cursor per
//! value and drives parser CPU up. This module tokenizes SQL text and reports
//! numeric and quoted-string literals that are not on the allowlist below.
//!
//! It has no dependencies so that `crates/dse-sqllint` can include the same
//! source file (`#[path]`) for the static lint. At run time [`debug_check`]
//! panics in debug builds (tests, live IT) and compiles to nothing in release.
//!
//! The static lint marks `format!` holes with [`HOLE`]; a hole inside a quoted
//! literal means a runtime value was formatted into a SQL string literal.

/// Marker the static lint substitutes for a `format!` hole.
pub const HOLE: char = '\u{1}';

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TokKind {
    /// Unquoted identifier or keyword.
    Ident,
    /// `"QUOTED"` identifier.
    QuotedIdent,
    /// `'...'`, `N'...'` or `q'[...]'` literal.
    Str,
    /// Numeric literal.
    Num,
    /// `:1` or `:name` bind placeholder.
    Bind,
    /// A `format!` hole (static lint only).
    Hole,
    /// Any other single character.
    Punct,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Tok {
    pub kind: TokKind,
    pub text: String,
    /// True for a string literal that contains a [`HOLE`].
    pub has_hole: bool,
}

fn ident_start(c: char) -> bool {
    c.is_ascii_alphabetic() || c == '_'
}

fn ident_char(c: char) -> bool {
    c.is_ascii_alphanumeric() || matches!(c, '_' | '$' | '#')
}

/// Tokenize SQL text. Comments and whitespace are dropped.
pub fn tokenize(sql: &str) -> Vec<Tok> {
    let chars: Vec<char> = sql.chars().collect();
    let mut out = Vec::new();
    let mut i = 0;
    let tok = |kind, s: &[char], has_hole| Tok {
        kind,
        text: s.iter().collect(),
        has_hole,
    };
    while i < chars.len() {
        let c = chars[i];
        if c.is_whitespace() {
            i += 1;
        } else if c == '-' && chars.get(i + 1) == Some(&'-') {
            while i < chars.len() && chars[i] != '\n' {
                i += 1;
            }
        } else if c == '/' && chars.get(i + 1) == Some(&'*') {
            i += 2;
            while i < chars.len() && !(chars[i] == '*' && chars.get(i + 1) == Some(&'/')) {
                i += 1;
            }
            i = (i + 2).min(chars.len());
        } else if c == HOLE {
            out.push(tok(TokKind::Hole, &chars[i..i + 1], false));
            i += 1;
        } else if matches!(c, 'q' | 'Q') && chars.get(i + 1) == Some(&'\'') && i + 2 < chars.len() {
            // q'[...]' alternative quoting.
            let open = chars[i + 2];
            let close = match open {
                '[' => ']',
                '(' => ')',
                '{' => '}',
                '<' => '>',
                other => other,
            };
            let start = i;
            i += 3;
            while i < chars.len() && !(chars[i] == close && chars.get(i + 1) == Some(&'\'')) {
                i += 1;
            }
            i = (i + 2).min(chars.len());
            let s = &chars[start..i];
            out.push(tok(TokKind::Str, s, s.contains(&HOLE)));
        } else if c == '\''
            || (matches!(c, 'n' | 'N') && chars.get(i + 1) == Some(&'\'') && !prev_ident(&out))
        {
            let start = i;
            i += if c == '\'' { 1 } else { 2 };
            loop {
                if i >= chars.len() {
                    break;
                }
                if chars[i] == '\'' {
                    if chars.get(i + 1) == Some(&'\'') {
                        i += 2;
                        continue;
                    }
                    i += 1;
                    break;
                }
                i += 1;
            }
            let s = &chars[start..i];
            out.push(tok(TokKind::Str, s, s.contains(&HOLE)));
        } else if c == '"' {
            let start = i;
            i += 1;
            while i < chars.len() && chars[i] != '"' {
                i += 1;
            }
            i = (i + 1).min(chars.len());
            out.push(tok(TokKind::QuotedIdent, &chars[start..i], false));
        } else if c == ':'
            && chars
                .get(i + 1)
                .is_some_and(|&n| ident_char(n) || n == HOLE)
        {
            let start = i;
            i += 1;
            while i < chars.len() && (ident_char(chars[i]) || chars[i] == HOLE) {
                i += 1;
            }
            out.push(tok(TokKind::Bind, &chars[start..i], false));
        } else if ident_start(c) {
            let start = i;
            while i < chars.len() && ident_char(chars[i]) {
                i += 1;
            }
            out.push(tok(TokKind::Ident, &chars[start..i], false));
        } else if c.is_ascii_digit()
            || (c == '.' && chars.get(i + 1).is_some_and(|d| d.is_ascii_digit()))
        {
            let start = i;
            while i < chars.len() && (chars[i].is_ascii_digit() || chars[i] == '.') {
                i += 1;
            }
            if i < chars.len() && matches!(chars[i], 'e' | 'E') {
                let mut j = i + 1;
                if j < chars.len() && matches!(chars[j], '+' | '-') {
                    j += 1;
                }
                if j < chars.len() && chars[j].is_ascii_digit() {
                    i = j;
                    while i < chars.len() && chars[i].is_ascii_digit() {
                        i += 1;
                    }
                }
            }
            // `1d`, `2f` binary float suffixes.
            if i < chars.len() && matches!(chars[i], 'd' | 'D' | 'f' | 'F') {
                i += 1;
            }
            out.push(tok(TokKind::Num, &chars[start..i], false));
        } else {
            out.push(tok(TokKind::Punct, &chars[i..i + 1], false));
            i += 1;
        }
    }
    out
}

fn prev_ident(out: &[Tok]) -> bool {
    out.last().is_some_and(|t| t.kind == TokKind::Ident)
}

/// First keyword of the statement, upper-cased (`SELECT`, `INSERT`, `BEGIN`...).
pub fn leading_keyword(sql: &str) -> Option<String> {
    tokenize(sql)
        .into_iter()
        .find(|t| t.kind != TokKind::Punct || t.text != "(")
        .filter(|t| t.kind == TokKind::Ident)
        .map(|t| t.text.to_ascii_uppercase())
}

/// DDL, session and PL/SQL statements. Oracle cannot bind into DDL, and these
/// run once per object or per physical session, not per value.
pub fn is_ddl_or_plsql(sql: &str) -> bool {
    matches!(
        leading_keyword(sql).as_deref(),
        Some(
            "CREATE"
                | "ALTER"
                | "DROP"
                | "TRUNCATE"
                | "GRANT"
                | "REVOKE"
                | "COMMENT"
                | "RENAME"
                | "PURGE"
                | "ANALYZE"
                | "BEGIN"
                | "DECLARE"
                | "CALL"
                | "FLASHBACK"
                | "AUDIT"
                | "NOAUDIT"
        )
    )
}

/// Numeric literals allowed anywhere. Each is a structural constant of fixed
/// SQL text, never a data value.
pub const ALLOWED_NUMBERS: &[(&str, &str)] = &[
    (
        "0",
        "neutral element: NVL(x, 0), COALESCE(SUM(...), 0), MOD(...) = 0",
    ),
    (
        "1",
        "existence probes and counters: SELECT 1, ROWNUM = 1, + 1",
    ),
    // dse-reconcile checksum constants (lib.rs CHECKSUM_*), compiled into the
    // digest text; a dse-reconcile test keeps these in sync.
    ("2147483647", "reconcile CHECKSUM_MOD"),
    ("506952114", "reconcile CHECKSUM_SERIAL_MUL"),
    ("104729", "reconcile CHECKSUM_HIGH_MUL"),
    ("40503", "reconcile CHECKSUM_OP_MUL"),
];

/// Quoted-string literals allowed anywhere (exact text without quotes). Each
/// is a fixed constant written once in the source, never a data value.
pub const ALLOWED_STRINGS: &[(&str, &str)] = &[
    (" ", "TRIM/RTRIM pad character in DQ canonical text"),
    (
        "N",
        "DQ canonical token for NULL (sqlgen.rs, same on the Doris side)",
    ),
    ("V", "DQ canonical token prefix for a value"),
    ("V0", "DQ canonical boolean false"),
    ("V1", "DQ canonical boolean true"),
    ("MD5", "STANDARD_HASH algorithm name in DQ fingerprints"),
    ("AL32UTF8", "UTF-8 encoding for DQ fingerprints"),
    (
        "USERENV",
        "SYS_CONTEXT namespace for the DQ database charset check",
    ),
    (
        "LANGUAGE",
        "SYS_CONTEXT language and database charset for DQ",
    ),
    (
        "%.AL32UTF8",
        "SYS_CONTEXT suffix for a UTF-8 database charset",
    ),
    (
        "~",
        "NVL sentinel when joining nullable partition names (metadata.rs)",
    ),
    ("UNUSABLE", "ALL_INDEXES.STATUS filter (metadata.rs)"),
    (
        "VISIBLE",
        "ALL_INDEXES.VISIBILITY filter (metadata.rs; the optimizer ignores invisible indexes)",
    ),
    (
        "TABLE",
        "dictionary OBJECT_TYPE / SEGMENT_TYPE (metadata.rs)",
    ),
    ("TABLE PARTITION", "dictionary OBJECT_TYPE / SEGMENT_TYPE"),
    (
        "TABLE SUBPARTITION",
        "dictionary OBJECT_TYPE / SEGMENT_TYPE",
    ),
    ("SECOND", "NUMTODSINTERVAL unit"),
    (
        "P",
        "ALL_CONSTRAINTS.CONSTRAINT_TYPE primary key (metadata.rs)",
    ),
    ("U", "ALL_CONSTRAINTS.CONSTRAINT_TYPE unique key"),
    ("ENABLED", "ALL_CONSTRAINTS.STATUS"),
    (
        "BINARY",
        "session init NLS_COMP / NLS_SORT (byte-order string comparison, config.rs)",
    ),
];

/// Numeric format model (`'FM9990.00'`, `'TM9'`, `'XXXXXXXX'`).
fn is_number_format(body: &str) -> bool {
    let b = body.to_ascii_uppercase();
    if matches!(b.as_str(), "TM" | "TM9" | "TME") {
        return true;
    }
    let rest = b.strip_prefix("FM").unwrap_or(&b);
    rest.chars().any(|c| matches!(c, '9' | '0' | 'X'))
        && rest
            .chars()
            .all(|c| matches!(c, '9' | '0' | 'X' | '.' | ',' | 'D' | 'G'))
}

/// Oracle datetime format elements. A string made only of these and
/// separators is a format mask (`'YYYY-MM-DD HH24:MI:SS'`, `'MI'`).
const MASK_ELEMENTS: &[&str] = &[
    "SYYYY", "YYYY", "IYYY", "YYY", "YY", "Y", "RRRR", "RR", "MM", "MON", "MONTH", "DDD", "DD",
    "D", "DY", "DAY", "HH", "HH12", "HH24", "MI", "SS", "SSSSS", "FF", "FF1", "FF2", "FF3", "FF4",
    "FF5", "FF6", "FF7", "FF8", "FF9", "TZH", "TZM", "TZR", "TZD", "AM", "PM", "IW", "WW", "W",
    "Q", "J", "X", "T", "FM", "FX",
];

fn is_format_mask(body: &str) -> bool {
    // Single letters ('D', 'X') read more like codes than masks.
    if body.chars().count() < 2 {
        return false;
    }
    body.split(|c: char| " -/:.,;".contains(c))
        .filter(|w| !w.is_empty())
        .all(|w| MASK_ELEMENTS.contains(&w.to_ascii_uppercase().as_str()))
}

/// Type names whose parenthesized precision (`NUMBER(38)`) is fixed text, and
/// clauses where Oracle requires a literal (the audit bounds `SAMPLE BLOCK` to
/// 16 rates and the planner seed to 7). Any numeric argument is allowed.
const LITERAL_ARG_ANY: &[&str] = &[
    "NUMBER",
    "TIMESTAMP",
    "VARCHAR2",
    "NVARCHAR2",
    "CHAR",
    "NCHAR",
    "RAW",
    "FLOAT",
    "DAY",
    "SECOND",
    "YEAR",
    "DECIMAL",
    "INTERVAL",
    "BLOCK",
    "SAMPLE",
    "SEED",
    // Character codes (`CHR(31)` separates DQ canonical columns).
    "CHR",
    "NCHR",
    "RAW",
];

/// Functions whose non-first numeric arguments are structural (positions,
/// lengths, rounding scale), not data.
const LITERAL_ARG_AFTER_FIRST: &[&str] = &["SUBSTR", "ROUND", "TRUNC", "LPAD", "RPAD"];

/// Functions whose non-first string argument is a configured time zone.
const TZ_ARG_AFTER_FIRST: &[&str] = &["FROM_TZ"];

/// Enclosing function name of token `i` and whether `i` is in its first
/// argument.
fn enclosing_call(toks: &[Tok], i: usize) -> Option<(String, bool)> {
    let mut depth = 0usize;
    let mut first = true;
    let mut j = i;
    while j > 0 {
        j -= 1;
        match toks[j].text.as_str() {
            ")" => depth += 1,
            "(" if depth > 0 => depth -= 1,
            "(" => {
                let name = (j > 0 && toks[j - 1].kind == TokKind::Ident)
                    .then(|| toks[j - 1].text.to_ascii_uppercase())?;
                return Some((name, first));
            }
            "," if depth == 0 => first = false,
            _ => {}
        }
    }
    None
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LiteralIssue {
    /// The literal as written (`'ABC'`, `42`).
    pub literal: String,
    /// `"string"`, `"number"` or `"formatted value inside a quoted literal"`.
    pub kind: &'static str,
}

fn string_body(text: &str) -> Option<&str> {
    let t = text.strip_prefix(['n', 'N']).unwrap_or(text);
    if let Some(rest) = t.strip_prefix(['q', 'Q']) {
        return rest.get(2..rest.len().saturating_sub(2));
    }
    t.strip_prefix('\'')?.strip_suffix('\'')
}

/// Literals in `sql` that are not allowlisted.
pub fn literal_issues(sql: &str) -> Vec<LiteralIssue> {
    let toks = tokenize(sql);
    let mut out = Vec::new();
    for (i, t) in toks.iter().enumerate() {
        match t.kind {
            TokKind::Str => {
                if t.has_hole {
                    out.push(LiteralIssue {
                        literal: t.text.replace(HOLE, "{..}"),
                        kind: "formatted value inside a quoted literal",
                    });
                    continue;
                }
                let body = string_body(&t.text).unwrap_or("");
                if ALLOWED_STRINGS.iter().any(|(s, _)| *s == body)
                    || is_format_mask(body)
                    || is_number_format(body)
                {
                    continue;
                }
                if let Some((f, first)) = enclosing_call(&toks, i)
                    && !first
                    && TZ_ARG_AFTER_FIRST.contains(&f.as_str())
                {
                    continue;
                }
                out.push(LiteralIssue {
                    literal: t.text.clone(),
                    kind: "string",
                });
            }
            TokKind::Num => {
                if ALLOWED_NUMBERS.iter().any(|(n, _)| *n == t.text) {
                    continue;
                }
                if let Some((f, first)) = enclosing_call(&toks, i)
                    && (LITERAL_ARG_ANY.contains(&f.as_str())
                        || (!first && LITERAL_ARG_AFTER_FIRST.contains(&f.as_str())))
                {
                    continue;
                }
                out.push(LiteralIssue {
                    literal: t.text.clone(),
                    kind: "number",
                });
            }
            _ => {}
        }
    }
    out
}

/// Runtime guard at the point where SQL text reaches the `oracle` crate.
///
/// Debug builds (unit tests, live IT) panic on a non-allowlisted literal in a
/// query or DML statement. DDL, session statements and PL/SQL blocks are
/// skipped here: Oracle cannot bind them, and the static lint
/// (`crates/dse-sqllint`) checks how they are built. Release builds skip the
/// check entirely.
#[inline]
pub fn debug_check(sql: &str) {
    #[cfg(debug_assertions)]
    {
        if is_ddl_or_plsql(sql) {
            return;
        }
        let issues = literal_issues(sql);
        assert!(
            issues.is_empty(),
            "Oracle SQL embeds literal values instead of binds {issues:?}: {sql}\n\
             Bind the value (:n) or add a justified entry to \
             crates/dse-source-oracle/src/sql_guard.rs"
        );
    }
    #[cfg(not(debug_assertions))]
    let _ = sql;
}

#[cfg(test)]
mod tests {
    use super::*;

    fn kinds(sql: &str) -> Vec<&'static str> {
        literal_issues(sql).into_iter().map(|i| i.kind).collect()
    }

    #[test]
    fn binds_and_identifiers_pass() {
        assert!(
            kinds("SELECT \"A1\", COUNT(1) FROM \"T\" WHERE \"ID\" > :1 AND ROWNUM <= :n")
                .is_empty()
        );
        assert!(kinds("SELECT TO_CHAR(\"TS\", 'YYYY-MM-DD HH24:MI:SS') FROM DUAL").is_empty());
        assert!(
            kinds("SELECT CAST(x AS TIMESTAMP(6) WITH TIME ZONE), CAST(y AS NUMBER(38, 0)) FROM t")
                .is_empty()
        );
        assert!(kinds("SELECT ROWID FROM t SAMPLE BLOCK (12.5) SEED (7)").is_empty());
        assert!(kinds("SELECT 1 FROM DUAL -- 'comment' 42\n /* 'x' 9 */").is_empty());
        assert!(kinds("SELECT T2.C3 FROM T2").is_empty());
        assert!(kinds("SELECT SUBSTR(RAWTOHEX(STANDARD_HASH(x, 'MD5')), 1, 16), TO_NUMBER(y, 'XXXXXXXX') FROM t").is_empty());
        assert!(kinds("SELECT TO_CHAR(ROUND(q, 6), 'FM9990.000000') || CHR(31) FROM t").is_empty());
        assert!(kinds("SELECT FROM_TZ(CAST(c AS TIMESTAMP(6)), 'Asia/Taipei') FROM t").is_empty());
    }

    #[test]
    fn literals_are_reported() {
        assert_eq!(kinds("SELECT * FROM t WHERE c = 'ABC'"), ["string"]);
        assert_eq!(kinds("SELECT * FROM t WHERE id = 42"), ["number"]);
        assert_eq!(
            kinds("SELECT * FROM t WHERE id IN (3, 4.5, 1e3)"),
            ["number"; 3]
        );
        assert_eq!(
            kinds("SELECT * FROM t WHERE c = N'xyz' OR d = q'[it's]'"),
            ["string"; 2]
        );
        assert_eq!(kinds("SELECT * FROM t WHERE c = 'D'"), ["string"]);
        assert_eq!(kinds("SELECT * FROM t WHERE c = 'a''b'"), ["string"]);
        assert_eq!(
            kinds("SELECT SUBSTR(c, 5) FROM t WHERE ROUND(7, 2) = 1"),
            ["number"]
        );
        assert_eq!(
            kinds("SELECT FROM_TZ('2026-01-01', 'UTC') FROM t"),
            ["string"]
        );
        let hole = format!("SELECT * FROM t WHERE c = '{HOLE}'");
        assert_eq!(kinds(&hole), ["formatted value inside a quoted literal"]);
    }

    #[test]
    fn statement_classes() {
        assert!(is_ddl_or_plsql("  CREATE TABLE t (x NUMBER(10))"));
        assert!(is_ddl_or_plsql("BEGIN NULL; END;"));
        assert!(!is_ddl_or_plsql("(SELECT 1 FROM DUAL)"));
        assert_eq!(
            leading_keyword("(SELECT 1 FROM DUAL)").as_deref(),
            Some("SELECT")
        );
    }

    #[test]
    #[cfg(debug_assertions)]
    #[should_panic(expected = "embeds literal values")]
    fn debug_check_panics_on_literal() {
        debug_check("SELECT * FROM t WHERE c = 'ABC'");
    }

    #[test]
    fn debug_check_allows_binds_and_ddl() {
        debug_check("SELECT * FROM t WHERE c = :1");
        debug_check("CREATE TABLE t (c VARCHAR2(10) DEFAULT 'x')");
    }
}
