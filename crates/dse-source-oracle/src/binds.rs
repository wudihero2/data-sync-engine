//! Fixed-type bind values, so one statement keeps one child cursor.
//!
//! The `oracle` crate binds `&str` / `String` as `NVARCHAR2(len)` sized from the value itself,
//! and a cached statement recreates the bind variable whenever a longer value comes in. The
//! declared bind type and length then depend on each session's call history: Oracle files the
//! same text under new child cursors (`V$SQL_SHARED_CURSOR` "Bind mismatch", the max-length
//! buckets 32 / 128 / 2000 / 4000 bytes), which costs hard parses and shared pool. An `NVARCHAR2`
//! bind against a `VARCHAR2` column also makes Oracle convert the column.
//!
//! [`IdentBind`] binds an identifier (owner, table, column, index, partition name; at most 128
//! bytes, see [`crate::config::validate_ident`]) always as `VARCHAR2(128)`. [`TextBind`] and
//! [`crate::sql::BindValue::String`] bind a data value (a string key bound) always as
//! `VARCHAR2(4000)`, like the grouped change probe's tags.
use oracle::sql_type::{OracleType, ToSql};
use oracle::{Connection, SqlValue};

/// Declared length of an identifier bind: Oracle's identifier limit in bytes.
pub const IDENT_BIND_BYTES: u32 = 128;
/// Declared length of a string data bind: the `VARCHAR2` limit of a standard database. A longer
/// value fails the bind instead of opening another child cursor.
pub const TEXT_BIND_BYTES: u32 = 4000;

/// An identifier bound as `VARCHAR2(128)` whatever its length (see the module docs).
#[derive(Debug, Clone, Copy)]
pub struct IdentBind<'a>(pub &'a str);

impl ToSql for IdentBind<'_> {
    fn oratype(&self, _conn: &Connection) -> oracle::Result<OracleType> {
        Ok(OracleType::Varchar2(IDENT_BIND_BYTES))
    }
    fn to_sql(&self, val: &mut SqlValue) -> oracle::Result<()> {
        self.0.to_sql(val)
    }
}

/// A string data value bound as `VARCHAR2(4000)` whatever its length (see the module docs).
#[derive(Debug, Clone, Copy)]
pub struct TextBind<'a>(pub &'a str);

impl ToSql for TextBind<'_> {
    fn oratype(&self, _conn: &Connection) -> oracle::Result<OracleType> {
        Ok(OracleType::Varchar2(TEXT_BIND_BYTES))
    }
    fn to_sql(&self, val: &mut SqlValue) -> oracle::Result<()> {
        self.0.to_sql(val)
    }
}

/// Typed binds: strings as [`TextBind`], the rest as their own type.
impl ToSql for crate::sql::BindValue {
    fn oratype(&self, conn: &Connection) -> oracle::Result<OracleType> {
        use crate::sql::BindValue as B;
        match self {
            B::String(s) => TextBind(s).oratype(conn),
            B::Int(i) => i.oratype(conn),
            B::Uint(u) => u.oratype(conn),
            B::Float(f) => f.oratype(conn),
            B::Timestamp(t) => t.oratype(conn),
        }
    }
    fn to_sql(&self, val: &mut SqlValue) -> oracle::Result<()> {
        use crate::sql::BindValue as B;
        match self {
            B::String(s) => TextBind(s).to_sql(val),
            B::Int(i) => i.to_sql(val),
            B::Uint(u) => u.to_sql(val),
            B::Float(f) => f.to_sql(val),
            B::Timestamp(t) => t.to_sql(val),
        }
    }
}

#[cfg(test)]
mod tests {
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
            // Bind slices may wrap over lines: join each `&[` .. `]` span.
            let mut rest = src;
            while let Some(i) = rest.find("&[") {
                let span = &rest[i..];
                let end = span.find(']').unwrap_or(span.len());
                let slice = &span[..end];
                for id in idents {
                    for plain in [format!("&{id},"), format!("&{id}]"), format!("&{id} ")] {
                        let probe = format!("{slice}]");
                        assert!(
                            !probe.contains(&plain),
                            "{file}: plain identifier bind `&{id}` in `{slice}]`: use IdentBind"
                        );
                    }
                }
                found += slice.matches("IdentBind(").count();
                rest = &span[end.max(1)..];
            }
        }
        assert!(
            found >= 20,
            "expected the IdentBind call sites, found {found}"
        );
    }
}
