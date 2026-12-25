//! Fixed-type bind values, so one statement keeps one child cursor.
//!
//! The `oracle` crate binds `&str` / `String` as `NVARCHAR2(len)` sized from the value itself,
//! and a cached statement recreates the bind variable whenever a longer value comes in. The
//! declared bind type and length then depend on each session's call history: Oracle files the
//! same text under new child cursors (`V$SQL_SHARED_CURSOR` "Bind mismatch", the max-length
//! buckets 32 / 128 / 2000 / 4000 bytes), which costs hard parses and shared pool. An `NVARCHAR2`
//! bind against a `VARCHAR2` column also makes Oracle convert the column.
//!
//! * [`IdentBind`] binds an identifier (owner, table, column, index, partition name) always as
//!   `VARCHAR2(128 CHAR)`.
//! * Source data strings are bound by the column's type ([`BindValue::text_for`]): a
//!   `VARCHAR2` / `CHAR` column value as [`TextBind`] (`VARCHAR2(4000 CHAR)`), an `NVARCHAR2` /
//!   `NCHAR` column value as [`NTextBind`] (`NVARCHAR2(4000 CHAR)`). The national type matters:
//!   a `VARCHAR2` bind is converted to the database character set on the way in, and on a
//!   non-Unicode database (`ZHT16BIG5`, `ZHT16MSWIN950`, `WE8MSWIN1252`) every character outside
//!   it becomes `?` before Oracle compares it with the `NVARCHAR2` column.
//! * A ROWID string is bound as [`RowidBind`] (`VARCHAR2(64 CHAR)`).
//!
//! Lengths are characters: `oracle` 0.6.3 declares `Varchar2(n)` / `NVarchar2(n)` with character
//! semantics, and ODPI-C sizes the client buffer as `n` times the client's maximum bytes per
//! character, 4 for its AL32UTF8 / UTF-16 client ([`CLIENT_MAX_BYTES_PER_CHAR`]). A value longer
//! than the buffer fails with `DPI-1019` (never truncated); the bind builders check the length
//! first and return an error naming the table and column ([`check_text_len`]).
use crate::sql::BindValue;
use crate::types::OracleColumnType;
use dse_core::{Error, Result};
use oracle::sql_type::{OracleType, ToSql};
use oracle::{Connection, SqlValue};

/// Client buffer bytes per declared character (ODPI-C `maxBytesPerCharacter` and
/// `nmaxBytesPerCharacter` of the `oracle` crate's UTF-8 client).
pub const CLIENT_MAX_BYTES_PER_CHAR: u32 = 4;
/// Declared length of an identifier bind in characters (Oracle's identifier limit is 128 bytes;
/// client buffer 512 bytes).
pub const IDENT_BIND_CHARS: u32 = 128;
/// Declared length of a `VARCHAR2` / `NVARCHAR2` data bind in characters: client buffer
/// [`TEXT_BIND_MAX_BYTES`] = 16,000 bytes. Every `MAX_STRING_SIZE=STANDARD` value fits (at most
/// 4,000 bytes in the database charset, so at most 4,000 characters). The values bound are index
/// keys (split column bounds, primary keys), and an index key is at most about 6,400 bytes on an
/// 8 KB block; a longer `EXTENDED` key fails with an error naming its table and column.
pub const TEXT_BIND_CHARS: u32 = 4000;
/// Largest UTF-8 value of a [`TextBind`] / [`NTextBind`].
pub const TEXT_BIND_MAX_BYTES: usize = (TEXT_BIND_CHARS * CLIENT_MAX_BYTES_PER_CHAR) as usize;
/// Declared length of a ROWID bind in characters (a heap ROWID string has 18).
pub const ROWID_BIND_CHARS: u32 = 64;
/// Largest ROWID string of a [`RowidBind`].
pub const ROWID_BIND_MAX_BYTES: usize = (ROWID_BIND_CHARS * CLIENT_MAX_BYTES_PER_CHAR) as usize;

/// An identifier bound as `VARCHAR2(128 CHAR)` whatever its length (see the module docs).
#[derive(Debug, Clone, Copy)]
pub struct IdentBind<'a>(pub &'a str);

impl IdentBind<'_> {
    pub const ORACLE_TYPE: OracleType = OracleType::Varchar2(IDENT_BIND_CHARS);
}

impl ToSql for IdentBind<'_> {
    fn oratype(&self, _conn: &Connection) -> oracle::Result<OracleType> {
        Ok(Self::ORACLE_TYPE)
    }
    fn to_sql(&self, val: &mut SqlValue) -> oracle::Result<()> {
        self.0.to_sql(val)
    }
}

/// A `VARCHAR2` / `CHAR` column value bound as `VARCHAR2(4000 CHAR)` (see the module docs).
#[derive(Debug, Clone, Copy)]
pub struct TextBind<'a>(pub &'a str);

impl TextBind<'_> {
    pub const ORACLE_TYPE: OracleType = OracleType::Varchar2(TEXT_BIND_CHARS);
}

impl ToSql for TextBind<'_> {
    fn oratype(&self, _conn: &Connection) -> oracle::Result<OracleType> {
        Ok(Self::ORACLE_TYPE)
    }
    fn to_sql(&self, val: &mut SqlValue) -> oracle::Result<()> {
        self.0.to_sql(val)
    }
}

/// An `NVARCHAR2` / `NCHAR` column value bound as `NVARCHAR2(4000 CHAR)`: lossless on every
/// database charset, one bind shape (see the module docs).
#[derive(Debug, Clone, Copy)]
pub struct NTextBind<'a>(pub &'a str);

impl NTextBind<'_> {
    pub const ORACLE_TYPE: OracleType = OracleType::NVarchar2(TEXT_BIND_CHARS);
}

impl ToSql for NTextBind<'_> {
    fn oratype(&self, _conn: &Connection) -> oracle::Result<OracleType> {
        Ok(Self::ORACLE_TYPE)
    }
    fn to_sql(&self, val: &mut SqlValue) -> oracle::Result<()> {
        self.0.to_sql(val)
    }
}

/// A ROWID string (`CHARTOROWID(:n)`) bound as `VARCHAR2(64 CHAR)`.
#[derive(Debug, Clone, Copy)]
pub struct RowidBind<'a>(pub &'a str);

impl<'a> RowidBind<'a> {
    pub const ORACLE_TYPE: OracleType = OracleType::Varchar2(ROWID_BIND_CHARS);

    /// A ROWID bind; errs when `rowid` is longer than [`ROWID_BIND_MAX_BYTES`] (a UROWID of an
    /// IOT can be), instead of failing the bind with `DPI-1019`.
    pub fn new(rowid: &'a str) -> Result<Self> {
        if rowid.len() > ROWID_BIND_MAX_BYTES {
            return Err(Error::InvalidInput(format!(
                "ROWID string of {} bytes is longer than the {ROWID_BIND_MAX_BYTES}-byte bind",
                rowid.len()
            )));
        }
        Ok(Self(rowid))
    }
}

impl ToSql for RowidBind<'_> {
    fn oratype(&self, _conn: &Connection) -> oracle::Result<OracleType> {
        Ok(Self::ORACLE_TYPE)
    }
    fn to_sql(&self, val: &mut SqlValue) -> oracle::Result<()> {
        self.0.to_sql(val)
    }
}

/// True for the national character types (`NVARCHAR2`, `NCHAR`), whose values need an
/// `NVARCHAR2` bind.
pub fn is_national(ty: &OracleColumnType) -> bool {
    matches!(
        ty,
        OracleColumnType::NVarchar2 { .. } | OracleColumnType::NChar { .. }
    )
}

/// `[+-]digits[.digits][E[+-]digits]` (or `.digits`): Oracle's text form of a number.
fn is_decimal_text(s: &str) -> bool {
    let s = s.strip_prefix(['+', '-']).unwrap_or(s);
    let (mantissa, exp) = match s.find(['e', 'E']) {
        Some(i) => (&s[..i], Some(&s[i + 1..])),
        None => (s, None),
    };
    let (int, frac) = mantissa.split_once('.').unwrap_or((mantissa, ""));
    let digits = |t: &str| t.bytes().all(|b| b.is_ascii_digit());
    let mantissa_ok = digits(int) && digits(frac) && !(int.is_empty() && frac.is_empty());
    let exp_ok = exp.is_none_or(|e| {
        let e = e.strip_prefix(['+', '-']).unwrap_or(e);
        !e.is_empty() && digits(e)
    });
    mantissa_ok && exp_ok
}

/// `Err` naming `table`.`column` when `value` does not fit a data bind (never truncated).
pub fn check_text_len(value: &str, table: &str, column: &str) -> Result<()> {
    if value.len() > TEXT_BIND_MAX_BYTES {
        return Err(Error::InvalidInput(format!(
            "{table}.{column}: a key value of {} bytes is longer than the {TEXT_BIND_MAX_BYTES}-byte \
             string bind ({TEXT_BIND_CHARS} characters); it is not truncated, so this table cannot \
             be split or reconciled on this column",
            value.len()
        )));
    }
    Ok(())
}

impl BindValue {
    /// The bind of a string value of a column of type `ty`: [`BindValue::NString`] for
    /// `NVARCHAR2` / `NCHAR`, [`BindValue::String`] for `VARCHAR2` / `CHAR`. Any other type is
    /// refused (never bound as a guess), and so is a value that does not fit the bind; the error
    /// names `table`.`column` (and the type).
    pub fn text_for(
        ty: &OracleColumnType,
        value: String,
        table: &str,
        column: &str,
    ) -> Result<Self> {
        let national = match ty {
            OracleColumnType::Varchar2 { .. } | OracleColumnType::Char { .. } => false,
            OracleColumnType::NVarchar2 { .. } | OracleColumnType::NChar { .. } => true,
            other => {
                return Err(Error::InvalidInput(format!(
                    "{table}.{column}: a string value cannot be bound for Oracle column type \
                     {other:?} (only VARCHAR2, CHAR, NVARCHAR2 and NCHAR take a string bind)"
                )));
            }
        };
        check_text_len(&value, table, column)?;
        Ok(if national {
            Self::NString(value)
        } else {
            Self::String(value)
        })
    }

    /// A numeric column's value carried as decimal text (a `NUMBER` too wide or not integral
    /// for `i64`, fetched as text by the boundary query). It is bound as `VARCHAR2` text and
    /// Oracle converts the bind side (`TO_NUMBER`, `NLS_NUMERIC_CHARACTERS = '.,'` from the
    /// session init), so no precision is lost and the index stays usable. Errs (naming
    /// `table`.`column` and the type) unless `ty` is numeric and `value` is a decimal number.
    pub fn number_text(
        ty: &OracleColumnType,
        value: String,
        table: &str,
        column: &str,
    ) -> Result<Self> {
        let binary = matches!(
            ty,
            OracleColumnType::BinaryFloat | OracleColumnType::BinaryDouble
        );
        let numeric = binary
            || matches!(
                ty,
                OracleColumnType::Number { .. } | OracleColumnType::Float { .. }
            );
        if !numeric {
            return Err(Error::InvalidInput(format!(
                "{table}.{column}: a number cannot be bound for Oracle column type {ty:?}"
            )));
        }
        let special = binary
            && ["inf", "-inf", "nan"]
                .iter()
                .any(|w| value.eq_ignore_ascii_case(w));
        if !(special || is_decimal_text(&value)) {
            return Err(Error::InvalidInput(format!(
                "{table}.{column}: bound '{value}' of Oracle column type {ty:?} is not a number"
            )));
        }
        check_text_len(&value, table, column)?;
        Ok(Self::String(value))
    }

    /// A ROWID string bind; errs when it is longer than [`ROWID_BIND_MAX_BYTES`].
    pub fn rowid(value: String) -> Result<Self> {
        RowidBind::new(&value)?;
        Ok(Self::Rowid(value))
    }

    /// The declared Oracle type of a string bind (`None` for numbers and timestamps, which keep
    /// their own fixed types).
    pub fn string_oracle_type(&self) -> Option<OracleType> {
        match self {
            Self::String(_) => Some(TextBind::ORACLE_TYPE),
            Self::NString(_) => Some(NTextBind::ORACLE_TYPE),
            Self::Rowid(_) => Some(RowidBind::ORACLE_TYPE),
            Self::Int(_) | Self::Uint(_) | Self::Float(_) | Self::Timestamp(_) => None,
        }
    }
}

/// Typed binds: strings as [`TextBind`] / [`NTextBind`] / [`RowidBind`], the rest as their own
/// type.
impl ToSql for BindValue {
    fn oratype(&self, conn: &Connection) -> oracle::Result<OracleType> {
        use BindValue as B;
        match self {
            B::String(s) => TextBind(s).oratype(conn),
            B::NString(s) => NTextBind(s).oratype(conn),
            B::Rowid(s) => RowidBind(s).oratype(conn),
            B::Int(i) => i.oratype(conn),
            B::Uint(u) => u.oratype(conn),
            B::Float(f) => f.oratype(conn),
            B::Timestamp(t) => t.oratype(conn),
        }
    }
    fn to_sql(&self, val: &mut SqlValue) -> oracle::Result<()> {
        use BindValue as B;
        match self {
            B::String(s) | B::NString(s) | B::Rowid(s) => s.as_str().to_sql(val),
            B::Int(i) => i.to_sql(val),
            B::Uint(u) => u.to_sql(val),
            B::Float(f) => f.to_sql(val),
            B::Timestamp(t) => t.to_sql(val),
        }
    }
}

/// The `&[` .. `]` bind slices of `src` with all whitespace removed, so a slice that wraps over
/// lines (`&[\n    &owner\n]`) reads `&[&owner]`. Brackets are matched by depth, so an indexed
/// element (`&[&arr[0], &owner]`) does not end the slice early.
#[cfg(test)]
pub(crate) fn bind_slices(src: &str) -> Vec<String> {
    let mut out = Vec::new();
    let mut rest = src;
    while let Some(i) = rest.find("&[") {
        let span = &rest[i..];
        let mut depth = 0usize;
        let mut end = span.len();
        for (j, b) in span.bytes().enumerate().skip(1) {
            match b {
                b'[' => depth += 1,
                b']' => {
                    depth -= 1;
                    if depth == 0 {
                        end = j + 1;
                        break;
                    }
                }
                _ => {}
            }
        }
        out.push(span[..end].chars().filter(|c| !c.is_whitespace()).collect());
        rest = &span[2..];
    }
    out
}

/// `src` without whitespace, so a guard's pattern also matches a statement wrapped over lines.
#[cfg(test)]
pub(crate) fn squeeze(src: &str) -> String {
    src.chars().filter(|c| !c.is_whitespace()).collect()
}

/// Product code of a source file: the text before its `#[cfg(test)]` module.
#[cfg(test)]
pub(crate) fn product_code(src: &str) -> &str {
    src.find("#[cfg(test)]\nmod tests")
        .map_or(src, |i| &src[..i])
}

#[cfg(test)]
mod tests {
    use super::*;

    /// fix-cursor guard: the dictionary lookups bind identifiers through `IdentBind` only. A
    /// plain `&owner` / `&table_name` in a bind slice is an `NVARCHAR2(len)` bind again.
    #[test]
    fn dictionary_lookups_bind_identifiers_with_a_fixed_type() {
        let sources = [
            ("metadata.rs", include_str!("metadata.rs")),
            ("preflight.rs", include_str!("preflight.rs")),
            ("purge.rs", include_str!("purge.rs")),
        ];
        let idents = [
            "owner",
            "table_name",
            "part",
            "column_name",
            "cdc.owner",
            "cdc.table",
        ];
        let mut found = 0;
        for (file, src) in sources {
            for slice in bind_slices(src) {
                // Whitespace is gone, so the element ends at `,` or `]`.
                for id in idents {
                    for plain in [format!("&{id},"), format!("&{id}]")] {
                        assert!(
                            !slice.contains(&plain),
                            "{file}: plain identifier bind `&{id}` in `{slice}`: use IdentBind"
                        );
                    }
                }
                found += slice.matches("IdentBind(").count();
            }
        }
        assert!(
            found >= 20,
            "expected the IdentBind call sites, found {found}"
        );
    }

    /// The guard's own blind spots (reviews rv-cursor / rv-cursor2 L1): a wrapped slice without
    /// a trailing comma, and an indexed element before an identifier.
    #[test]
    fn bind_slices_join_wrapped_slices() {
        let src = "q(&sql, &[\n    &owner\n]);\nq(&sql, &[&a, &table_name ]);\nq(&[])\n\
                   q(&[&arr[0], &owner])";
        let slices = bind_slices(src);
        assert_eq!(
            slices,
            vec!["&[&owner]", "&[&a,&table_name]", "&[]", "&[&arr[0],&owner]"]
        );
    }

    #[test]
    fn string_binds_have_fixed_types_and_national_columns_get_nvarchar2() {
        assert_eq!(IdentBind::ORACLE_TYPE, OracleType::Varchar2(128));
        assert_eq!(TextBind::ORACLE_TYPE, OracleType::Varchar2(4000));
        assert_eq!(NTextBind::ORACLE_TYPE, OracleType::NVarchar2(4000));
        assert_eq!(RowidBind::ORACLE_TYPE, OracleType::Varchar2(64));
        assert_eq!(TEXT_BIND_MAX_BYTES, 16_000);

        let national = [
            OracleColumnType::NVarchar2 { char_len: 10 },
            OracleColumnType::NChar { char_len: 3 },
        ];
        let plain = [
            OracleColumnType::Varchar2 { byte_len: 10 },
            OracleColumnType::Char { byte_len: 3 },
        ];
        for ty in &national {
            let b = BindValue::text_for(ty, "中α".into(), "T", "C").unwrap();
            assert_eq!(b, BindValue::NString("中α".into()));
            assert_eq!(b.string_oracle_type(), Some(OracleType::NVarchar2(4000)));
        }
        for ty in &plain {
            let b = BindValue::text_for(ty, "x".into(), "T", "C").unwrap();
            assert_eq!(b.string_oracle_type(), Some(OracleType::Varchar2(4000)));
        }
        assert_eq!(
            BindValue::rowid("AAAS1aAAEAAAAADAAA".into())
                .unwrap()
                .string_oracle_type(),
            Some(OracleType::Varchar2(64))
        );
        assert_eq!(BindValue::Int(1).string_oracle_type(), None);
    }

    /// Review M1: a value longer than the bind errs with the table and column, never truncated.
    #[test]
    fn values_longer_than_the_bind_err_with_table_and_column() {
        let ty = OracleColumnType::NVarchar2 { char_len: 2000 };
        let fits = "中".repeat(TEXT_BIND_MAX_BYTES / 3);
        assert!(BindValue::text_for(&ty, fits, "MFG.LOT", "LOT_ID").is_ok());
        let long = "x".repeat(TEXT_BIND_MAX_BYTES + 1);
        let err = BindValue::text_for(&ty, long, "MFG.LOT", "LOT_ID")
            .unwrap_err()
            .to_string();
        assert!(err.contains("MFG.LOT.LOT_ID"), "{err}");
        assert!(err.contains("not truncated"), "{err}");
        assert!(BindValue::rowid("A".repeat(ROWID_BIND_MAX_BYTES + 1)).is_err());
    }

    /// Guard (review C1/C2, rv-cursor2 L1): every source data string bind of this crate goes
    /// through the type-choosing constructors. Over every product source file of the crate
    /// (read at test time, whitespace removed so wrapped statements match too):
    /// `BindValue::String(` / `NString(` / `Rowid(` and `TextBind(` / `NTextBind(` are built
    /// only in `binds.rs`; and every cast to `&dyn ToSql` is one of the reviewed bind lists
    /// (`BindValue`s, `i64`s, typed tags, `RowidBind`s). A new cast fails here until reviewed.
    #[test]
    fn source_data_strings_bind_by_column_type() {
        let dir = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("src");
        let mut casts: Vec<(String, String)> = Vec::new();
        let mut files = 0;
        for entry in std::fs::read_dir(&dir).unwrap() {
            let path = entry.unwrap().path();
            let name = path.file_name().unwrap().to_string_lossy().to_string();
            if !name.ends_with(".rs") || name == "binds.rs" || name == "sql_guard_builders.rs" {
                continue;
            }
            files += 1;
            let src = std::fs::read_to_string(&path).unwrap();
            let code = squeeze(product_code(&src));
            for ctor in [
                "BindValue::String(",
                "BindValue::NString(",
                "BindValue::Rowid(",
                "TextBind(",
                "NTextBind(",
            ] {
                assert!(
                    !code.contains(ctor),
                    "{name}: `{ctor}` outside binds.rs: choose the bind with \
                     BindValue::text_for(column type, ..), number_text or rowid"
                );
            }
            // `<list>.iter().map(|x| x as &dyn ToSql)`: record the list each cast binds.
            let mut rest = code.as_str();
            while let Some(i) = rest.find("as&dynToSql") {
                let before = &rest[..i];
                let list = before
                    .rfind(".iter().map(")
                    .map(|j| {
                        let head = &before[..j];
                        let start = head
                            .rfind(|c: char| !(c.is_alphanumeric() || c == '_'))
                            .map_or(0, |k| k + 1);
                        head[start..].to_string()
                    })
                    .unwrap_or_default();
                casts.push((name.clone(), list));
                rest = &rest[i + 1..];
            }
        }
        assert!(files >= 15, "read {files} source files");
        casts.sort();
        let reviewed: Vec<(String, String)> = [
            ("reader.rs", "bind_i64s"),
            ("reader.rs", "bind_i64s"),
            ("reader.rs", "binds"),
            ("reader.rs", "typed"),
            ("reader.rs", "typed"),
            ("reader.rs", "typed"),
        ]
        .iter()
        .map(|(f, l)| (f.to_string(), l.to_string()))
        .collect();
        assert_eq!(
            casts, reviewed,
            "casts to &dyn ToSql changed: review the new bind (a String must go through \
             BindValue::text_for / RowidBind), then update this list"
        );
        let reader = squeeze(product_code(include_str!("reader.rs")));
        assert!(reader.contains("fnbind_values_to_sql(binds:&[BindValue])"));
        assert!(
            reader.contains(".map(|s|RowidBind::new(s))"),
            "time CDC ROWID list binds RowidBind::new (length checked)"
        );
        assert_eq!(
            reader
                .matches("lettyped:Vec<_>=tags.iter().map(|tag|(tag,&tag_type))")
                .count(),
            2,
            "change probe tags bind with the fixed tag type"
        );
        let sql = squeeze(product_code(include_str!("sql.rs")));
        assert!(
            sql.contains("BindValue::index_bound(lo,ty,")
                && sql.contains("BindValue::index_bound(hi,ty,")
                && sql.contains("Self::text_for(ty,text,table,column)"),
            "snapshot index bounds bind by the split column type"
        );
        assert!(sql.contains("BindValue::rowid("), "snapshot ROWID bounds");
    }

    /// Review rv-cursor2 M1: a type that takes no string bind is refused with the table,
    /// column and type; numeric text must be a number of a numeric column.
    #[test]
    fn unknown_or_non_string_types_are_refused() {
        for ty in [
            OracleColumnType::Unsupported("XMLTYPE".into()),
            OracleColumnType::Raw { byte_len: 16 },
            OracleColumnType::Date,
            OracleColumnType::Number {
                precision: Some(10),
                scale: Some(0),
            },
        ] {
            let err = BindValue::text_for(&ty, "x".into(), "MFG.LOT", "K")
                .unwrap_err()
                .to_string();
            assert!(
                err.contains("MFG.LOT.K") && err.contains(&format!("{ty:?}")),
                "{err}"
            );
        }
        let num = OracleColumnType::Number {
            precision: None,
            scale: None,
        };
        for ok in ["12345678901234567890", "-1.5", ".5", "1E+20", "+3.25e-7"] {
            assert_eq!(
                BindValue::number_text(&num, ok.into(), "T", "C").unwrap(),
                BindValue::String(ok.into()),
                "{ok}"
            );
        }
        for bad in ["", "abc", "1.2.3", "1e", "Inf", "1,5", "--1"] {
            assert!(
                BindValue::number_text(&num, bad.into(), "T", "C").is_err(),
                "{bad}"
            );
        }
        assert!(
            BindValue::number_text(&OracleColumnType::BinaryDouble, "Inf".into(), "T", "C").is_ok()
        );
        let err = BindValue::number_text(
            &OracleColumnType::Varchar2 { byte_len: 4 },
            "1".into(),
            "MFG.LOT",
            "K",
        )
        .unwrap_err()
        .to_string();
        assert!(
            err.contains("MFG.LOT.K") && err.contains("Varchar2"),
            "{err}"
        );
        assert!(RowidBind::new(&"A".repeat(ROWID_BIND_MAX_BYTES + 1)).is_err());
        assert!(RowidBind::new("AAAS1aAAEAAAAADAAA").is_ok());
    }
}
