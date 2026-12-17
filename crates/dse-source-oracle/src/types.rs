//! Oracle type mapping (Arrow + Doris DDL) and Oracle Base64 ROWID ordering.

use arrow::datatypes::{DataType, TimeUnit};
use dse_core::{Error, Result};
use serde::{Deserialize, Serialize};
use std::cmp::Ordering;

/// Maximum Doris `VARCHAR` length (bytes) before falling back to `STRING`.
const DORIS_MAX_VARCHAR_BYTES: u32 = 65_533;

/// Parsed Oracle column data type from `*_TAB_COLUMNS`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum OracleColumnType {
    Number {
        precision: Option<u8>,
        scale: Option<i8>,
    },
    Float {
        binary_precision: Option<u8>,
    },
    BinaryFloat,
    BinaryDouble,
    Varchar2 {
        byte_len: u32,
    },
    NVarchar2 {
        char_len: u32,
    },
    Char {
        byte_len: u32,
    },
    NChar {
        char_len: u32,
    },
    Date,
    Timestamp {
        scale: u8,
    },
    TimestampTz {
        scale: u8,
    },
    TimestampLtz {
        scale: u8,
    },
    Raw {
        byte_len: u32,
    },
    Unsupported(String),
}

impl OracleColumnType {
    /// Parse column type metadata as returned by Oracle `*_TAB_COLUMNS`.
    pub fn from_dictionary(
        data_type: &str,
        data_length: Option<u32>,
        data_precision: Option<i32>,
        data_scale: Option<i32>,
        char_length: Option<u32>,
    ) -> Self {
        let upper = data_type.trim().to_ascii_uppercase();
        if upper == "NUMBER" {
            let precision = data_precision.and_then(|p| u8::try_from(p).ok());
            let scale = data_scale.and_then(|s| i8::try_from(s).ok());
            return Self::Number { precision, scale };
        }
        if upper == "FLOAT" {
            return Self::Float {
                binary_precision: data_precision.and_then(|p| u8::try_from(p).ok()),
            };
        }
        if upper == "BINARY_FLOAT" {
            return Self::BinaryFloat;
        }
        if upper == "BINARY_DOUBLE" {
            return Self::BinaryDouble;
        }
        if upper == "VARCHAR2" || upper == "VARCHAR" {
            return Self::Varchar2 {
                byte_len: data_length.unwrap_or(4000),
            };
        }
        if upper == "NVARCHAR2" {
            return Self::NVarchar2 {
                char_len: char_length.or(data_length).unwrap_or(2000),
            };
        }
        if upper == "CHAR" {
            return Self::Char {
                byte_len: data_length.unwrap_or(1),
            };
        }
        if upper == "NCHAR" {
            return Self::NChar {
                char_len: char_length.or(data_length).unwrap_or(1),
            };
        }
        if upper == "DATE" {
            return Self::Date;
        }
        if upper.starts_with("TIMESTAMP") {
            let scale = parse_timestamp_scale(&upper)
                .or_else(|| data_scale.and_then(|s| u8::try_from(s).ok()))
                .unwrap_or(6);
            if upper.contains("WITH LOCAL TIME ZONE") {
                return Self::TimestampLtz { scale };
            }
            if upper.contains("WITH TIME ZONE") {
                return Self::TimestampTz { scale };
            }
            return Self::Timestamp { scale };
        }
        if upper == "RAW" {
            return Self::Raw {
                byte_len: data_length.unwrap_or(2000),
            };
        }
        Self::Unsupported(upper)
    }

    /// Default Arrow mapping for this Oracle type (docs/open-questions.md, 2026-12-18):
    ///
    /// - `NUMBER(p, 0)` with `p <= 18` -> `Int64`
    /// - `NUMBER(p, s)` otherwise -> `Decimal128` (see [`default_number_decimal`])
    /// - `NUMBER` without precision -> `Decimal128(38, 10)` (override per column with
    ///   [`crate::schema::NumberMapping`])
    /// - `FLOAT(b)` / `BINARY_DOUBLE` -> `Float64`, `BINARY_FLOAT` -> `Float32`
    /// - `DATE` and `TIMESTAMP*` -> `Timestamp(Microsecond, "UTC")`
    /// - `VARCHAR2`/`CHAR`/`NVARCHAR2`/`NCHAR` -> `Utf8` (CHAR padding preserved)
    /// - `RAW` -> `Binary`
    /// - LOBs and unsupported types -> `Err(Error::InvalidInput)` (design 1.1)
    pub fn to_arrow_type(&self) -> Result<DataType> {
        match self {
            Self::Number {
                precision: Some(p),
                scale: Some(0),
            } if *p <= MAX_INT64_PRECISION => Ok(DataType::Int64),
            Self::Number { precision, scale } => {
                let (p, s) = default_number_decimal(*precision, *scale);
                Ok(DataType::Decimal128(p, s))
            }
            Self::BinaryFloat => Ok(DataType::Float32),
            Self::BinaryDouble | Self::Float { .. } => Ok(DataType::Float64),
            Self::Varchar2 { .. }
            | Self::NVarchar2 { .. }
            | Self::Char { .. }
            | Self::NChar { .. } => Ok(DataType::Utf8),
            Self::Date
            | Self::Timestamp { .. }
            | Self::TimestampTz { .. }
            | Self::TimestampLtz { .. } => {
                Ok(DataType::Timestamp(TimeUnit::Microsecond, Some(UTC.into())))
            }
            Self::Raw { .. } => Ok(DataType::Binary),
            Self::Unsupported(t) => Err(Error::InvalidInput(format!(
                "unsupported Oracle column type '{t}' (LOBs are not supported in v1)"
            ))),
        }
    }

    /// Doris DDL type for the default Arrow mapping (schema.md section 3).
    ///
    /// Use [`doris_type_for`] when a per-column override changes the Arrow type.
    pub fn to_doris_ddl_type(&self) -> Result<String> {
        doris_type_for(self, &self.to_arrow_type()?)
    }

    /// True if this type is preferred as an index-chunking key (numeric or date/timestamp).
    pub fn is_preferred_index_chunk_type(&self) -> bool {
        matches!(
            self,
            Self::Number { .. }
                | Self::Float { .. }
                | Self::BinaryFloat
                | Self::BinaryDouble
                | Self::Date
                | Self::Timestamp { .. }
                | Self::TimestampTz { .. }
                | Self::TimestampLtz { .. }
        )
    }

    /// True for zoned timestamps. Readers select them through `SYS_EXTRACT_UTC`
    /// (see `sql::select_item`), so the fetched value is UTC (offset fields 0).
    pub fn has_explicit_tz(&self) -> bool {
        matches!(self, Self::TimestampTz { .. } | Self::TimestampLtz { .. })
    }
}

fn parse_timestamp_scale(upper: &str) -> Option<u8> {
    let start = upper.find('(')?;
    let end = upper[start + 1..].find(')')?;
    upper[start + 1..start + 1 + end].trim().parse::<u8>().ok()
}

/// Largest `NUMBER(p, 0)` precision that maps to `Int64` (every 18-digit integer fits in i64).
pub const MAX_INT64_PRECISION: u8 = 18;
/// Arrow/Doris maximum decimal precision.
pub const MAX_DECIMAL_PRECISION: u8 = 38;
/// Default `(precision, scale)` for `NUMBER` declared without precision.
pub const UNSPECIFIED_NUMBER_DECIMAL: (u8, i8) = (38, 10);
const UTC: &str = "UTC";

/// Default decimal `(precision, scale)` for an Oracle `NUMBER(p, s)`.
///
/// - no precision and no scale (`NUMBER`) -> `(38, 10)`
/// - no precision, scale 0 (`INTEGER`, `NUMBER(*, 0)`) -> `(38, 0)`
/// - negative scale (`NUMBER(p, -k)`, rounded integers) -> `(min(p + k, 38), 0)`
/// - scale greater than precision (`NUMBER(3, 5)` = `0.00xyz`) -> `(s, s)`
/// - otherwise `(p, s)`; precision is clamped to `1..=38`
pub fn default_number_decimal(precision: Option<u8>, scale: Option<i8>) -> (u8, i8) {
    match (precision, scale) {
        (None, None) => UNSPECIFIED_NUMBER_DECIMAL,
        (None, Some(s)) if s <= 0 => (MAX_DECIMAL_PRECISION, 0),
        (None, Some(s)) => (MAX_DECIMAL_PRECISION, s.min(MAX_DECIMAL_PRECISION as i8)),
        (Some(p), s) => {
            let p = p.clamp(1, MAX_DECIMAL_PRECISION);
            let s = s.unwrap_or(0);
            if s < 0 {
                let digits = u16::from(p) + u16::from(s.unsigned_abs());
                (
                    u8::try_from(digits.min(38)).unwrap_or(MAX_DECIMAL_PRECISION),
                    0,
                )
            } else if s as u8 > p {
                let s = s.min(MAX_DECIMAL_PRECISION as i8);
                (s as u8, s)
            } else {
                (p, s)
            }
        }
    }
}

/// Doris DDL type for an Oracle column given its effective Arrow type.
pub fn doris_type_for(oracle: &OracleColumnType, arrow: &DataType) -> Result<String> {
    let varchar = |bytes: u32, factor: u32, min: u32| {
        let scaled = bytes.saturating_mul(factor).max(min);
        if scaled <= DORIS_MAX_VARCHAR_BYTES {
            format!("VARCHAR({scaled})")
        } else {
            "STRING".into()
        }
    };
    match (oracle, arrow) {
        (OracleColumnType::Unsupported(t), _) => Err(Error::InvalidInput(format!(
            "unsupported Oracle column type '{t}' for Doris DDL"
        ))),
        (
            OracleColumnType::Number {
                precision: Some(p),
                scale: Some(0),
            },
            DataType::Int64,
        ) if *p <= 9 => Ok("INT".into()),
        (_, DataType::Int64) => Ok("BIGINT".into()),
        (_, DataType::Decimal128(p, s)) => Ok(format!("DECIMAL({p},{s})")),
        (_, DataType::Float32) => Ok("FLOAT".into()),
        (_, DataType::Float64) => Ok("DOUBLE".into()),
        (
            OracleColumnType::Varchar2 { byte_len } | OracleColumnType::Char { byte_len },
            DataType::Utf8,
        ) => Ok(varchar(*byte_len, 3, 1)),
        (
            OracleColumnType::NVarchar2 { char_len } | OracleColumnType::NChar { char_len },
            DataType::Utf8,
        ) => Ok(varchar(*char_len, 3, 1)),
        (_, DataType::Utf8) => Ok("STRING".into()),
        (OracleColumnType::Raw { byte_len }, DataType::Binary) => Ok(varchar(*byte_len, 2, 2)),
        (OracleColumnType::Date, DataType::Timestamp(..)) => Ok("DATETIME".into()),
        (_, DataType::Timestamp(..)) => Ok("DATETIME(6)".into()),
        (o, a) => Err(Error::InvalidInput(format!(
            "no Doris type for Oracle {o:?} mapped to Arrow {a:?}"
        ))),
    }
}

/// Parse an Oracle decimal string (with `.` decimal separator) into an exact
/// `Decimal128` unscaled integer at the given `target_scale`.
pub fn parse_decimal128(text: &str, precision: u8, target_scale: i8) -> Result<i128> {
    let s = text.trim();
    if s.is_empty() {
        return Err(Error::InvalidInput("empty decimal string".into()));
    }
    let (neg, rest) = if let Some(r) = s.strip_prefix('-') {
        (true, r)
    } else if let Some(r) = s.strip_prefix('+') {
        (false, r)
    } else {
        (false, s)
    };

    // Handle optional scientific notation (e.g. "1.23E+5")
    let (mantissa, exp_shift): (&str, i32) = if let Some(pos) = rest.find(['e', 'E']) {
        let e: i32 = rest[pos + 1..]
            .parse()
            .map_err(|_| Error::InvalidInput(format!("invalid exponent in decimal '{s}'")))?;
        (&rest[..pos], e)
    } else {
        (rest, 0)
    };

    let (int_part, frac_part) = match mantissa.split_once('.') {
        Some((i, f)) => (i, f),
        None => (mantissa, ""),
    };

    if int_part.is_empty() && frac_part.is_empty() {
        return Err(Error::InvalidInput(format!("invalid decimal '{s}'")));
    }
    if !int_part.bytes().all(|b| b.is_ascii_digit())
        || !frac_part.bytes().all(|b| b.is_ascii_digit())
    {
        return Err(Error::InvalidInput(format!("invalid decimal '{s}'")));
    }

    let mut digits = String::with_capacity(int_part.len() + frac_part.len());
    digits.push_str(int_part);
    digits.push_str(frac_part);
    let raw_scale = i32::try_from(frac_part.len()).map_err(|_| Error::Overflow)? - exp_shift;
    let target = i32::from(target_scale);

    let mut val: i128 = digits
        .parse()
        .map_err(|_| Error::InvalidInput(format!("decimal '{s}' exceeds i128")))?;

    if target >= raw_scale {
        let shift = u32::try_from(target - raw_scale).map_err(|_| Error::Overflow)?;
        let factor = 10_i128.checked_pow(shift).ok_or(Error::Overflow)?;
        val = val.checked_mul(factor).ok_or(Error::Overflow)?;
    } else {
        let shift = u32::try_from(raw_scale - target).map_err(|_| Error::Overflow)?;
        let divisor = 10_i128.checked_pow(shift).ok_or(Error::Overflow)?;
        if val % divisor != 0 {
            return Err(Error::InvalidInput(format!(
                "decimal '{s}' has more fractional digits than scale {target_scale}"
            )));
        }
        val /= divisor;
    }

    if precision < 38 {
        let limit = 10_i128.pow(u32::from(precision));
        if val >= limit {
            return Err(Error::Overflow);
        }
    }

    Ok(if neg { -val } else { val })
}

/// Oracle extended ROWID string ordered by Oracle's native Base64 alphabet
/// (`A-Z` = 0..25, `a-z` = 26..51, `0-9` = 52..61, `+` = 62, `/` = 63).
///
/// Using this wrapper with `dse_core::chunking::from_samples` ensures boundary
/// validation matches Oracle's binary ROWID order rather than ASCII order.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct OracleRowId(pub String);

fn oracle_b64_rank(b: u8) -> u8 {
    match b {
        b'A'..=b'Z' => b - b'A',
        b'a'..=b'z' => 26 + (b - b'a'),
        b'0'..=b'9' => 52 + (b - b'0'),
        b'+' => 62,
        b'/' => 63,
        other => other.saturating_add(64),
    }
}

impl Ord for OracleRowId {
    fn cmp(&self, other: &Self) -> Ordering {
        for (a, b) in self.0.bytes().zip(other.0.bytes()) {
            let ord = oracle_b64_rank(a).cmp(&oracle_b64_rank(b));
            if ord != Ordering::Equal {
                return ord;
            }
        }
        self.0.len().cmp(&other.0.len())
    }
}

impl PartialOrd for OracleRowId {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn maps_oracle_types_to_arrow_and_doris() {
        let int_col = OracleColumnType::from_dictionary("NUMBER", None, Some(9), Some(0), None);
        assert_eq!(int_col.to_arrow_type().unwrap(), DataType::Int64);
        assert_eq!(int_col.to_doris_ddl_type().unwrap(), "INT");

        let bigint_col = OracleColumnType::from_dictionary("NUMBER", None, Some(18), Some(0), None);
        assert_eq!(bigint_col.to_arrow_type().unwrap(), DataType::Int64);
        assert_eq!(bigint_col.to_doris_ddl_type().unwrap(), "BIGINT");

        let dec_col = OracleColumnType::from_dictionary("NUMBER", None, Some(18), Some(4), None);
        assert_eq!(
            dec_col.to_arrow_type().unwrap(),
            DataType::Decimal128(18, 4)
        );
        assert_eq!(dec_col.to_doris_ddl_type().unwrap(), "DECIMAL(18,4)");

        let unspec_num = OracleColumnType::from_dictionary("NUMBER", None, None, None, None);
        assert_eq!(
            unspec_num.to_arrow_type().unwrap(),
            DataType::Decimal128(38, 10)
        );
        assert_eq!(unspec_num.to_doris_ddl_type().unwrap(), "DECIMAL(38,10)");

        let vc = OracleColumnType::from_dictionary("VARCHAR2", Some(64), None, None, Some(64));
        assert_eq!(vc.to_arrow_type().unwrap(), DataType::Utf8);
        assert_eq!(vc.to_doris_ddl_type().unwrap(), "VARCHAR(192)");

        let date_col = OracleColumnType::from_dictionary("DATE", None, None, None, None);
        assert_eq!(
            date_col.to_arrow_type().unwrap(),
            DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into()))
        );
        assert_eq!(date_col.to_doris_ddl_type().unwrap(), "DATETIME");

        let ts_col = OracleColumnType::from_dictionary("TIMESTAMP(6)", None, None, Some(6), None);
        assert_eq!(
            ts_col.to_arrow_type().unwrap(),
            DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into()))
        );
        assert_eq!(ts_col.to_doris_ddl_type().unwrap(), "DATETIME(6)");

        let clob = OracleColumnType::from_dictionary("CLOB", None, None, None, None);
        assert!(clob.to_arrow_type().is_err());
        assert!(clob.to_doris_ddl_type().is_err());
    }

    #[test]
    fn parses_decimals_including_odpic_leading_dot() {
        assert_eq!(parse_decimal128(".5", 10, 4).unwrap(), 5000);
        assert_eq!(parse_decimal128("-.25", 10, 4).unwrap(), -2500);
        assert_eq!(parse_decimal128("12345.6789", 18, 4).unwrap(), 123_456_789);
        assert_eq!(parse_decimal128("42", 18, 4).unwrap(), 420_000);
        assert_eq!(parse_decimal128("1.5E+2", 10, 2).unwrap(), 15_000);
        assert!(parse_decimal128("1.23456", 10, 4).is_err());
    }

    #[test]
    fn oracle_rowid_orders_by_base64_not_ascii() {
        // In Oracle Base64: 'A' < 'a' < '0' < '+' < '/'
        let a = OracleRowId("AAAS1aAAEAAAAADAAA".into());
        let b = OracleRowId("AAAS1aAAEAAAAA0AAA".into());
        let c = OracleRowId("AAAS1aAAEAAAAA+AAA".into());
        let d = OracleRowId("AAAS1aAAEAAAAA/AAA".into());
        assert!(a < b);
        assert!(b < c);
        assert!(c < d);
        let chunks = dse_core::chunking::from_samples(&[a, b, c, d], false).unwrap();
        assert_eq!(chunks.len(), 5);
    }

    mod prop {
        use super::super::*;
        use proptest::prelude::*;

        fn arrow_valid(dt: &DataType) -> bool {
            match dt {
                DataType::Decimal128(p, s) => (1..=38).contains(p) && *s >= 0 && (*s as u8) <= *p,
                DataType::Int64 => true,
                _ => false,
            }
        }

        /// Largest absolute unscaled value a `NUMBER(p, s)` can hold, as text.
        fn max_text(p: u8, s: i8) -> String {
            let nines = "9".repeat(p as usize);
            if s <= 0 {
                format!("{nines}{}", "0".repeat(s.unsigned_abs() as usize))
            } else if (s as u8) >= p {
                format!("0.{}{nines}", "0".repeat((s as u8 - p) as usize))
            } else {
                let split = (p - s as u8) as usize;
                format!("{}.{}", &nines[..split], &nines[split..])
            }
        }

        proptest! {
            #![proptest_config(ProptestConfig::with_cases(2000))]

            /// Every Oracle NUMBER(p, s) maps to a valid Arrow type, Int64 exactly
            /// when s = 0 and p <= 18, and the type holds the column's extreme values.
            #[test]
            fn number_mapping_is_valid_and_holds_extremes(
                p in proptest::option::of(1u8..=38),
                s in proptest::option::of(-84i8..=127),
            ) {
                let t = OracleColumnType::Number { precision: p, scale: s };
                let dt = t.to_arrow_type().unwrap();
                prop_assert!(arrow_valid(&dt), "{t:?} -> {dt:?}");
                let is_int = matches!((p, s), (Some(p), Some(0)) if p <= 18);
                prop_assert_eq!(dt == DataType::Int64, is_int);
                if p.is_none() && s.is_none() {
                    prop_assert_eq!(&dt, &DataType::Decimal128(38, 10));
                }
                let ddl = t.to_doris_ddl_type().unwrap();
                match &dt {
                    DataType::Int64 => {
                        prop_assert!(ddl == "INT" || ddl == "BIGINT");
                        let max: i128 = max_text(p.unwrap(), 0).parse().unwrap();
                        prop_assert!(max <= i128::from(i64::MAX));
                        if ddl == "INT" {
                            prop_assert!(max <= i128::from(i32::MAX));
                        }
                    }
                    DataType::Decimal128(dp, ds) => {
                        prop_assert_eq!(ddl, format!("DECIMAL({dp},{ds})"));
                        // Declared columns: the extreme value fits exactly when the
                        // Oracle digits fit in 38 (always true except very negative scales).
                        if let (Some(op), Some(os)) = (p, s) {
                            let digits = if os < 0 { u16::from(op) + u16::from(os.unsigned_abs()) } else { u16::from(op.max(os as u8)) };
                            let text = max_text(op, os);
                            let parsed = parse_decimal128(&text, *dp, *ds);
                            if digits <= 38 && os <= 38 {
                                let v = parsed.unwrap();
                                let neg = parse_decimal128(&format!("-{text}"), *dp, *ds).unwrap();
                                prop_assert_eq!(v, -neg);
                            } else {
                                prop_assert!(parsed.is_err());
                            }
                        }
                    }
                    other => prop_assert!(false, "unexpected {other:?}"),
                }
            }

            /// parse_decimal128 is exact: random digits at a scale round-trip.
            #[test]
            fn decimal_parse_round_trips(
                unscaled in -(10i128.pow(30))..10i128.pow(30),
                scale in 0i8..=8,
            ) {
                let mag = unscaled.unsigned_abs().to_string();
                let s = scale as usize;
                let padded = format!("{:0>width$}", mag, width = s + 1);
                let (int, frac) = padded.split_at(padded.len() - s);
                let sign = if unscaled < 0 { "-" } else { "" };
                let text = if s == 0 { format!("{sign}{int}") } else { format!("{sign}{int}.{frac}") };
                prop_assert_eq!(parse_decimal128(&text, 38, scale).unwrap(), unscaled);
                // ODPI-C style leading dot for |x| < 1
                if int == "0" && s > 0 {
                    let odpi = format!("{sign}.{frac}");
                    prop_assert_eq!(parse_decimal128(&odpi, 38, scale).unwrap(), unscaled);
                }
                // More fractional digits than the scale are refused, never rounded.
                if unscaled % 10 != 0 && scale > 0 {
                    prop_assert!(parse_decimal128(&text, 38, scale - 1).is_err());
                }
            }

            /// Doris VARCHAR length is always 3x the Oracle byte length (or STRING).
            #[test]
            fn char_types_map_to_utf8_and_bounded_varchar(len in 1u32..=32_767) {
                for t in [
                    OracleColumnType::Varchar2 { byte_len: len },
                    OracleColumnType::Char { byte_len: len },
                    OracleColumnType::NVarchar2 { char_len: len },
                    OracleColumnType::NChar { char_len: len },
                ] {
                    prop_assert_eq!(t.to_arrow_type().unwrap(), DataType::Utf8);
                    let ddl = t.to_doris_ddl_type().unwrap();
                    if len * 3 <= 65_533 {
                        prop_assert_eq!(ddl, format!("VARCHAR({})", len * 3));
                    } else {
                        prop_assert_eq!(ddl, "STRING");
                    }
                }
            }
        }
    }

    #[test]
    fn number_edge_cases() {
        let t = |p, s| {
            OracleColumnType::Number {
                precision: p,
                scale: s,
            }
            .to_arrow_type()
            .unwrap()
        };
        assert_eq!(t(Some(18), Some(0)), DataType::Int64);
        assert_eq!(t(Some(19), Some(0)), DataType::Decimal128(19, 0));
        assert_eq!(t(Some(38), Some(0)), DataType::Decimal128(38, 0));
        assert_eq!(t(None, Some(0)), DataType::Decimal128(38, 0)); // INTEGER
        assert_eq!(t(Some(10), Some(-2)), DataType::Decimal128(12, 0));
        assert_eq!(t(Some(38), Some(-5)), DataType::Decimal128(38, 0));
        assert_eq!(t(Some(3), Some(5)), DataType::Decimal128(5, 5));
        assert_eq!(t(Some(5), Some(5)), DataType::Decimal128(5, 5));
        assert_eq!(t(None, None), DataType::Decimal128(38, 10));
        for (src, arrow, ddl) in [
            ("BINARY_FLOAT", DataType::Float32, "FLOAT"),
            ("BINARY_DOUBLE", DataType::Float64, "DOUBLE"),
            ("FLOAT", DataType::Float64, "DOUBLE"),
            ("RAW", DataType::Binary, "VARCHAR(32)"),
            (
                "TIMESTAMP(9) WITH TIME ZONE",
                DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into())),
                "DATETIME(6)",
            ),
            (
                "TIMESTAMP(3) WITH LOCAL TIME ZONE",
                DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into())),
                "DATETIME(6)",
            ),
        ] {
            let t = OracleColumnType::from_dictionary(src, Some(16), Some(126), None, None);
            assert_eq!(t.to_arrow_type().unwrap(), arrow, "{src}");
            assert_eq!(t.to_doris_ddl_type().unwrap(), ddl, "{src}");
        }
        for unsupported in [
            "CLOB",
            "BLOB",
            "NCLOB",
            "LONG",
            "LONG RAW",
            "XMLTYPE",
            "INTERVAL DAY(2) TO SECOND(6)",
            "ROWID",
        ] {
            let t = OracleColumnType::from_dictionary(unsupported, None, None, None, None);
            assert!(t.to_arrow_type().is_err(), "{unsupported}");
        }
        // Huge values outside the default unspecified mapping fail instead of truncating.
        assert!(parse_decimal128("1E+30", 38, 10).is_err());
        assert!(parse_decimal128("0.12345678901", 38, 10).is_err());
        assert_eq!(parse_decimal128("1E+27", 38, 10).unwrap(), 10i128.pow(37));
    }
}
