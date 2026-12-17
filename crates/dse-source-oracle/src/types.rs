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

    /// Map this Oracle type to an Arrow `DataType`.
    ///
    /// - `NUMBER(p, 0)` with `p <= 18` -> `Int64`
    /// - `NUMBER(p, s)` with `1 <= p <= 38` and `0 <= s <= p` -> `Decimal128(p, s)`
    /// - Unspecified `NUMBER` (no precision/scale) or negative scale -> `Utf8` (lossless)
    /// - `DATE` and `TIMESTAMP*` -> `Timestamp(Microsecond, Some("UTC"))`
    /// - `VARCHAR2`/`CHAR`/`NVARCHAR2`/`NCHAR` -> `Utf8`
    /// - `RAW` -> `Binary`
    /// - LOBs and unsupported types -> `Err(Error::InvalidInput)` (design 1.1)
    pub fn to_arrow_type(&self) -> Result<DataType> {
        match self {
            Self::Number {
                precision: Some(p),
                scale: Some(0),
            } if *p <= 18 => Ok(DataType::Int64),
            Self::Number {
                precision: Some(p),
                scale: Some(s),
            } if *p >= 1 && *p <= 38 && *s >= 0 && i32::from(*s) <= i32::from(*p) => {
                Ok(DataType::Decimal128(*p, *s))
            }
            Self::Number { .. } => Ok(DataType::Utf8),
            Self::BinaryFloat => Ok(DataType::Float32),
            Self::BinaryDouble | Self::Float { .. } => Ok(DataType::Float64),
            Self::Varchar2 { .. }
            | Self::NVarchar2 { .. }
            | Self::Char { .. }
            | Self::NChar { .. } => Ok(DataType::Utf8),
            Self::Date
            | Self::Timestamp { .. }
            | Self::TimestampTz { .. }
            | Self::TimestampLtz { .. } => Ok(DataType::Timestamp(
                TimeUnit::Microsecond,
                Some("UTC".into()),
            )),
            Self::Raw { .. } => Ok(DataType::Binary),
            Self::Unsupported(t) => Err(Error::InvalidInput(format!(
                "unsupported Oracle column type '{t}' (LOBs are not supported in v1)"
            ))),
        }
    }

    /// Map this Oracle type to a Doris DDL column type (schema.md section 3).
    ///
    /// - `NUMBER(p, 0)`: `p <= 9` -> `INT`, `p <= 18` -> `BIGINT`, `p <= 38` -> `DECIMAL(p, 0)`
    /// - `NUMBER(p, s)` (`s > 0`, `p <= 38`) -> `DECIMAL(p, s)`
    /// - Unspecified `NUMBER` -> `DECIMAL(38, 10)`
    /// - `DATE` -> `DATETIME`
    /// - `TIMESTAMP*` -> `DATETIME(6)`
    /// - `VARCHAR2(n)` / `CHAR(n)` / `NVARCHAR2(n)` / `NCHAR(n)` -> `VARCHAR(n * 3)` (capped at 65533, else `STRING`)
    /// - `RAW(n)` -> `VARCHAR(n * 2)` (hex-encoded)
    pub fn to_doris_ddl_type(&self) -> Result<String> {
        match self {
            Self::Number {
                precision: Some(p),
                scale: Some(0),
            } if *p <= 9 => Ok("INT".into()),
            Self::Number {
                precision: Some(p),
                scale: Some(0),
            } if *p <= 18 => Ok("BIGINT".into()),
            Self::Number {
                precision: Some(p),
                scale: Some(s),
            } if *p >= 1 && *p <= 38 && *s >= 0 && i32::from(*s) <= i32::from(*p) => {
                Ok(format!("DECIMAL({p},{s})"))
            }
            Self::Number { .. } => Ok("DECIMAL(38,10)".into()),
            Self::BinaryFloat => Ok("FLOAT".into()),
            Self::BinaryDouble | Self::Float { .. } => Ok("DOUBLE".into()),
            Self::Varchar2 { byte_len } | Self::Char { byte_len } => {
                let scaled = byte_len.saturating_mul(3).max(1);
                if scaled <= DORIS_MAX_VARCHAR_BYTES {
                    Ok(format!("VARCHAR({scaled})"))
                } else {
                    Ok("STRING".into())
                }
            }
            Self::NVarchar2 { char_len } | Self::NChar { char_len } => {
                let scaled = char_len.saturating_mul(3).max(1);
                if scaled <= DORIS_MAX_VARCHAR_BYTES {
                    Ok(format!("VARCHAR({scaled})"))
                } else {
                    Ok("STRING".into())
                }
            }
            Self::Date => Ok("DATETIME".into()),
            Self::Timestamp { .. } | Self::TimestampTz { .. } | Self::TimestampLtz { .. } => {
                Ok("DATETIME(6)".into())
            }
            Self::Raw { byte_len } => {
                let scaled = byte_len.saturating_mul(2).max(2);
                if scaled <= DORIS_MAX_VARCHAR_BYTES {
                    Ok(format!("VARCHAR({scaled})"))
                } else {
                    Ok("STRING".into())
                }
            }
            Self::Unsupported(t) => Err(Error::InvalidInput(format!(
                "unsupported Oracle column type '{t}' for Doris DDL"
            ))),
        }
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

    /// True when Oracle carries an explicit timezone offset on the fetched timestamp.
    pub fn has_explicit_tz(&self) -> bool {
        matches!(self, Self::TimestampTz { .. } | Self::TimestampLtz { .. })
    }
}

fn parse_timestamp_scale(upper: &str) -> Option<u8> {
    let start = upper.find('(')?;
    let end = upper[start + 1..].find(')')?;
    upper[start + 1..start + 1 + end].trim().parse::<u8>().ok()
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
        assert_eq!(unspec_num.to_arrow_type().unwrap(), DataType::Utf8);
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
}
