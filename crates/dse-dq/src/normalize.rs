//! Canonical value normalisation and order-independent MD5 row fingerprinting.
//!
//! Both Oracle SQL, Doris SQL, and Rust row-level drill-down reduce every column value
//! to the **exact same canonical UTF-8 token** before MD5 hashing:
//! - `NULL` (and, by default, empty string `""` after trimming to align with Oracle's
//!   `'' IS NULL` semantics) -> `"N"`
//! - Non-NULL -> `"V"` + canonical text
//!
//! See `crates/dse-dq/README.md` for the full specification of NULL, numeric, UTC
//! date/timestamp, string-trimming, and hashing rules.

use crate::types::SegmentFingerprint;
use chrono::{DateTime, NaiveDate, NaiveDateTime, TimeZone, Utc};
use chrono_tz::Tz;
use dse_core::{Error, Result};
use md5::{Digest, Md5};
use serde::{Deserialize, Serialize};
use std::str::FromStr;

/// ASCII Unit Separator (`0x1F`) separating canonical column tokens within a row payload.
pub const FIELD_SEP: char = '\x1F';

/// Logical column type driving canonical formatting on Oracle, Doris, and Rust.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum DqColumnType {
    /// Exact integer (`NUMBER(p,0)`, `INT`, `BIGINT`, `LARGEINT`).
    Integer,
    /// Exact fixed-scale decimal (`NUMBER(p,s)`, `DECIMAL(p,s)`).
    Decimal { precision: u8, scale: u8 },
    /// Approximate floating-point (`BINARY_FLOAT`, `BINARY_DOUBLE`, `FLOAT`, `DOUBLE`).
    Float,
    /// Character string (`VARCHAR2`/`NVARCHAR2`/`VARCHAR`/`STRING`, or fixed-width `CHAR`/`NCHAR`).
    String { fixed_char: bool },
    /// Oracle national character data with the same canonical rules as other strings.
    NationalString { fixed_char: bool },
    /// Date / Timestamp normalized to UTC (`frac == 0` -> `YYYY-MM-DD HH:MM:SS`,
    /// `frac > 0` -> `YYYY-MM-DD HH:MM:SS.ffffff` with 6 microsecond digits).
    DateTimeUtc { frac: u8 },
    /// Oracle `TIMESTAMP WITH TIME ZONE` (`local_tz = false`) or
    /// `TIMESTAMP WITH LOCAL TIME ZONE` (`local_tz = true`), normalized to UTC on
    /// the Oracle server via `SYS_EXTRACT_UTC` without applying `source_timezone`.
    ZonedDateTimeUtc {
        frac: u8,
        #[serde(default)]
        local_tz: bool,
    },
    /// Boolean (`0` / `1`).
    Bool,
}

/// Column definition participating in DQ checks.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DqColumn {
    pub name: String,
    pub col_type: DqColumnType,
    pub nullable: bool,
}

impl DqColumn {
    pub fn new(name: impl Into<String>, col_type: DqColumnType, nullable: bool) -> Self {
        Self {
            name: name.into(),
            col_type,
            nullable,
        }
    }
}

/// Whitespace trimming rule for `VARCHAR` / `VARCHAR2` / `STRING` columns.
/// Note: `CHAR` / `NCHAR` (`fixed_char = true`) ALWAYS right-trims ASCII spaces (`' '`)
/// because Oracle right-pads fixed-width `CHAR(n)` values.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum StringTrimRule {
    #[default]
    None,
    RightTrim,
    TrimBoth,
}

/// Normalisation options shared across SQL generation and Rust drill-down.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct NormOptions {
    pub varchar_trim: StringTrimRule,
    /// Align Doris `""` with Oracle's `'' == NULL` semantics (default `true`).
    pub empty_string_is_null: bool,
    /// Decimal places to round approximate `Float` values before hashing (default `6`).
    pub float_scale: u8,
    /// Source Oracle IANA timezone used to convert naive Oracle `DATE` / `TIMESTAMP` to UTC.
    pub source_timezone: String,
}

impl Default for NormOptions {
    fn default() -> Self {
        Self {
            varchar_trim: StringTrimRule::None,
            empty_string_is_null: true,
            float_scale: 6,
            source_timezone: "UTC".to_string(),
        }
    }
}

/// Which database dialect produced the raw text value being normalised in Rust.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ValueOrigin {
    /// Naive `DATE`/`TIMESTAMP` strings are interpreted in `opts.source_timezone` and converted to UTC.
    OracleLocal,
    /// `DATETIME`/`DATETIME(6)` strings are already in UTC (`SET time_zone = '+00:00'`).
    DorisUtc,
}

/// Normalize a single raw value into its canonical `"N"` or `"V<canonical>"` token.
pub fn normalize_value(
    col_type: &DqColumnType,
    raw: Option<&str>,
    origin: ValueOrigin,
    opts: &NormOptions,
) -> Result<String> {
    let Some(val) = raw else {
        return Ok("N".to_string());
    };
    match col_type {
        DqColumnType::Integer => {
            let trimmed = val.trim();
            if trimmed.is_empty() && opts.empty_string_is_null {
                return Ok("N".to_string());
            }
            let canon = canonicalize_integer(trimmed)?;
            Ok(format!("V{canon}"))
        }
        DqColumnType::Decimal { scale, .. } => {
            let trimmed = val.trim();
            if trimmed.is_empty() && opts.empty_string_is_null {
                return Ok("N".to_string());
            }
            let canon = canonicalize_decimal_fixed(trimmed, *scale)?;
            Ok(format!("V{canon}"))
        }
        DqColumnType::Float => {
            let trimmed = val.trim();
            if trimmed.is_empty() && opts.empty_string_is_null {
                return Ok("N".to_string());
            }
            let canon = canonicalize_float(trimmed, opts.float_scale)?;
            Ok(format!("V{canon}"))
        }
        DqColumnType::String { fixed_char } | DqColumnType::NationalString { fixed_char } => {
            let trimmed = if *fixed_char {
                match opts.varchar_trim {
                    StringTrimRule::TrimBoth => val.trim_matches(' '),
                    StringTrimRule::None | StringTrimRule::RightTrim => val.trim_end_matches(' '),
                }
            } else {
                match opts.varchar_trim {
                    StringTrimRule::None => val,
                    StringTrimRule::RightTrim => val.trim_end_matches(' '),
                    StringTrimRule::TrimBoth => val.trim_matches(' '),
                }
            };
            if trimmed.is_empty() && opts.empty_string_is_null {
                Ok("N".to_string())
            } else {
                Ok(format!("V{trimmed}"))
            }
        }
        DqColumnType::DateTimeUtc { frac } | DqColumnType::ZonedDateTimeUtc { frac, .. } => {
            let trimmed = val.trim();
            if trimmed.is_empty() && opts.empty_string_is_null {
                return Ok("N".to_string());
            }
            let canon = canonicalize_datetime_utc(trimmed, *frac, origin, &opts.source_timezone)?;
            Ok(format!("V{canon}"))
        }
        DqColumnType::Bool => {
            let trimmed = val.trim();
            if trimmed.is_empty() && opts.empty_string_is_null {
                return Ok("N".to_string());
            }
            let canon = canonicalize_bool(trimmed)?;
            Ok(format!("V{canon}"))
        }
    }
}

/// Canonical minimal integer string: no `+`, no leading zeros, `"-0"` -> `"0"`, strips `.000`.
pub fn canonicalize_integer(raw: &str) -> Result<String> {
    let s = raw.trim();
    let (neg, body) = match s.as_bytes().first() {
        Some(b'-') => (true, &s[1..]),
        Some(b'+') => (false, &s[1..]),
        Some(_) => (false, s),
        None => return Err(Error::InvalidInput("empty integer value".into())),
    };
    let (int_part, frac_part) = body.split_once('.').unwrap_or((body, ""));
    if int_part.is_empty()
        || !int_part.bytes().all(|b| b.is_ascii_digit())
        || !frac_part.bytes().all(|b| b == b'0')
    {
        return Err(Error::InvalidInput(format!(
            "invalid integer value '{raw}'"
        )));
    }
    let digits = int_part.trim_start_matches('0');
    if digits.is_empty() {
        Ok("0".to_string())
    } else if neg {
        Ok(format!("-{digits}"))
    } else {
        Ok(digits.to_string())
    }
}

/// Canonical fixed-scale decimal string matching Oracle `TO_CHAR(x, 'FM99..90.00..0')`
/// and Doris `CAST(CAST(x AS DECIMAL(p, s)) AS STRING)`.
///
/// Examples with `scale = 4`:
/// - `".5"` / `"00.5000"` / `"+0.5"` -> `"0.5000"`
/// - `"-0.000"` / `"-0"` / `"0"` -> `"0.0000"`
/// - `"-12.34"` -> `"-12.3400"`
///
/// With `scale = 0`, omits the decimal point (`"12"`, `"0"`, `"-5"`).
pub fn canonicalize_decimal_fixed(raw: &str, scale: u8) -> Result<String> {
    let s = raw.trim();
    let (neg, body) = match s.as_bytes().first() {
        Some(b'-') => (true, &s[1..]),
        Some(b'+') => (false, &s[1..]),
        Some(_) => (false, s),
        None => return Err(Error::InvalidInput("empty decimal value".into())),
    };
    if body.contains(['e', 'E']) {
        return Err(Error::InvalidInput(format!(
            "scientific notation not supported for fixed decimal '{raw}'"
        )));
    }
    let (int_raw, frac_raw) = body.split_once('.').unwrap_or((body, ""));
    if (int_raw.is_empty() && frac_raw.is_empty())
        || !int_raw.bytes().all(|b| b.is_ascii_digit())
        || !frac_raw.bytes().all(|b| b.is_ascii_digit())
    {
        return Err(Error::InvalidInput(format!(
            "invalid decimal value '{raw}'"
        )));
    }
    let sc = scale as usize;
    let frac_trimmed = frac_raw.trim_end_matches('0');
    if frac_trimmed.len() > sc {
        return Err(Error::InvalidInput(format!(
            "decimal '{raw}' exceeds configured scale {scale}"
        )));
    }
    let int_trimmed = int_raw.trim_start_matches('0');
    let int_digits = if int_trimmed.is_empty() {
        "0"
    } else {
        int_trimmed
    };
    let is_zero = int_digits == "0" && frac_trimmed.is_empty();

    let mut out = String::with_capacity(int_digits.len() + sc + 2);
    if neg && !is_zero {
        out.push('-');
    }
    out.push_str(int_digits);
    if sc > 0 {
        out.push('.');
        out.push_str(frac_trimmed);
        for _ in frac_trimmed.len()..sc {
            out.push('0');
        }
    }
    Ok(out)
}

/// Canonical float representation rounded to `float_scale` fixed decimal digits,
/// with special values `"NaN"`, `"Inf"`, `"-Inf"`, and `"-0"` normalized to `"0.000000"`.
pub fn canonicalize_float(raw: &str, float_scale: u8) -> Result<String> {
    let s = raw.trim();
    match s.to_ascii_lowercase().as_str() {
        "nan" => return Ok("NaN".to_string()),
        "inf" | "+inf" | "infinity" | "+infinity" => return Ok("Inf".to_string()),
        "-inf" | "-infinity" => return Ok("-Inf".to_string()),
        _ => {}
    }
    let f: f64 = s
        .parse()
        .map_err(|_| Error::InvalidInput(format!("invalid float value '{raw}'")))?;
    if f.is_nan() {
        return Ok("NaN".to_string());
    }
    if f.is_infinite() {
        return Ok(if f.is_sign_positive() {
            "Inf".to_string()
        } else {
            "-Inf".to_string()
        });
    }
    let sc = float_scale as usize;
    let factor = 10_f64.powi(float_scale as i32);
    let rounded = (f * factor).round() / factor;
    let normalized = if rounded == 0.0 { 0.0 } else { rounded };
    Ok(format!("{normalized:.sc$}"))
}

pub fn canonicalize_bool(raw: &str) -> Result<String> {
    match raw.trim().to_ascii_lowercase().as_str() {
        "1" | "true" | "t" => Ok("1".to_string()),
        "0" | "false" | "f" => Ok("0".to_string()),
        _ => Err(Error::InvalidInput(format!("invalid bool value '{raw}'"))),
    }
}

/// Convert an Oracle-local or Doris-UTC date/timestamp string into canonical UTC text:
/// - `frac == 0`: `"YYYY-MM-DD HH:MM:SS"`
/// - `frac > 0`: `"YYYY-MM-DD HH:MM:SS.ffffff"` (6 microsecond digits)
pub fn canonicalize_datetime_utc(
    raw: &str,
    frac: u8,
    origin: ValueOrigin,
    source_timezone: &str,
) -> Result<String> {
    let s = raw.trim();

    // 1. Try RFC 3339 / explicit timezone offset first (works for Oracle TSTZ & ISO strings)
    if let Ok(dt) = DateTime::parse_from_rfc3339(s) {
        return Ok(format_utc(dt.with_timezone(&Utc), frac));
    }
    for fmt in [
        "%Y-%m-%d %H:%M:%S%.f %:z",
        "%Y-%m-%d %H:%M:%S%.f %z",
        "%Y-%m-%d %H:%M:%S %:z",
        "%Y-%m-%d %H:%M:%S %z",
        "%Y-%m-%d %H:%M:%S%.f%:z",
        "%Y-%m-%d %H:%M:%S%:z",
    ] {
        if let Ok(dt) = DateTime::parse_from_str(s, fmt) {
            return Ok(format_utc(dt.with_timezone(&Utc), frac));
        }
    }

    // 2. Parse naive datetime (or bare date YYYY-MM-DD -> 00:00:00)
    let naive = parse_naive_datetime(s)?;
    let utc = match origin {
        ValueOrigin::DorisUtc => Utc.from_utc_datetime(&naive),
        ValueOrigin::OracleLocal => {
            let tz = Tz::from_str(source_timezone.trim()).map_err(|_| {
                Error::InvalidInput(format!("invalid IANA timezone '{source_timezone}'"))
            })?;
            // Per design 1.3: DST fall-back ambiguity chooses the earlier (first) instant.
            match tz.from_local_datetime(&naive) {
                chrono::LocalResult::Single(dt) => dt.with_timezone(&Utc),
                chrono::LocalResult::Ambiguous(earliest, _) => earliest.with_timezone(&Utc),
                chrono::LocalResult::None => {
                    return Err(Error::InvalidInput(format!(
                        "non-existent local datetime '{raw}' in timezone '{source_timezone}'"
                    )));
                }
            }
        }
    };
    Ok(format_utc(utc, frac))
}

fn parse_naive_datetime(s: &str) -> Result<NaiveDateTime> {
    for fmt in [
        "%Y-%m-%d %H:%M:%S%.f",
        "%Y-%m-%dT%H:%M:%S%.f",
        "%Y-%m-%d %H:%M:%S",
        "%Y-%m-%dT%H:%M:%S",
    ] {
        if let Ok(ndt) = NaiveDateTime::parse_from_str(s, fmt) {
            return Ok(ndt);
        }
    }
    if let Ok(d) = NaiveDate::parse_from_str(s, "%Y-%m-%d") {
        return Ok(d.and_hms_opt(0, 0, 0).expect("valid midnight"));
    }
    Err(Error::InvalidInput(format!(
        "cannot parse datetime value '{s}'"
    )))
}

fn format_utc(dt: DateTime<Utc>, frac: u8) -> String {
    if frac == 0 {
        dt.format("%Y-%m-%d %H:%M:%S").to_string()
    } else {
        let micros = dt.timestamp_subsec_micros();
        format!("{}.{micros:06}", dt.format("%Y-%m-%d %H:%M:%S"))
    }
}

/// Double embedded ASCII Unit Separators and join the canonical field tokens
/// with a single separator. Every token starts with N or V, so a separator
/// run may end with a field boundary but cannot begin a new field's value.
pub fn row_payload(canonical_fields: &[String]) -> String {
    let mut out = String::new();
    for (i, field) in canonical_fields.iter().enumerate() {
        if i > 0 {
            out.push(FIELD_SEP);
        }
        for ch in field.chars() {
            out.push(ch);
            if ch == FIELD_SEP {
                out.push(ch);
            }
        }
    }
    out
}

/// First 64 bits (16 hex chars) of `MD5(payload)` interpreted as big-endian unsigned `u64`.
///
/// Matches:
/// - Oracle: `TO_NUMBER(SUBSTR(RAWTOHEX(STANDARD_HASH(payload, 'MD5')), 1, 16), 'XXXXXXXXXXXXXXXX')`
/// - Doris:  `CAST(CONV(SUBSTR(MD5(payload), 1, 16), 16, 10) AS LARGEINT)`
pub fn md5_u64_prefix(payload: &str) -> u64 {
    let digest = Md5::digest(payload.as_bytes());
    u64::from_be_bytes([
        digest[0], digest[1], digest[2], digest[3], digest[4], digest[5], digest[6], digest[7],
    ])
}

/// First 32 bits (8 hex chars) of `MD5(payload)` interpreted as big-endian `u32` (for hash segmentation).
pub fn md5_u32_prefix(payload: &str) -> u32 {
    let digest = Md5::digest(payload.as_bytes());
    u32::from_be_bytes([digest[0], digest[1], digest[2], digest[3]])
}

/// Compute an order-independent [`SegmentFingerprint`] from canonicalized row field vectors.
pub fn fingerprint_canonical_rows(segment_id: usize, rows: &[Vec<String>]) -> SegmentFingerprint {
    let mut hash_sum: u128 = 0;
    for row in rows {
        let payload = row_payload(row);
        hash_sum += u128::from(md5_u64_prefix(&payload));
    }
    SegmentFingerprint {
        segment_id,
        row_count: rows.len() as u64,
        hash_sum,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use proptest::prelude::*;

    #[test]
    fn canonical_values_match_across_oracle_and_doris_inputs() {
        let opts = NormOptions {
            varchar_trim: StringTrimRule::None,
            empty_string_is_null: true,
            float_scale: 6,
            source_timezone: "Asia/Taipei".to_string(),
        };

        // NULL & Oracle empty string alignment
        assert_eq!(
            normalize_value(
                &DqColumnType::String { fixed_char: false },
                None,
                ValueOrigin::OracleLocal,
                &opts
            )
            .unwrap(),
            normalize_value(
                &DqColumnType::String { fixed_char: false },
                Some(""),
                ValueOrigin::DorisUtc,
                &opts
            )
            .unwrap()
        );
        assert_eq!(
            normalize_value(
                &DqColumnType::String { fixed_char: false },
                None,
                ValueOrigin::OracleLocal,
                &opts
            )
            .unwrap(),
            "N"
        );

        // Fixed CHAR(n) right-padding in Oracle vs trimmed in Doris
        assert_eq!(
            normalize_value(
                &DqColumnType::String { fixed_char: true },
                Some("OK    "),
                ValueOrigin::OracleLocal,
                &opts
            )
            .unwrap(),
            normalize_value(
                &DqColumnType::String { fixed_char: true },
                Some("OK"),
                ValueOrigin::DorisUtc,
                &opts
            )
            .unwrap()
        );
        assert_eq!(
            normalize_value(
                &DqColumnType::String { fixed_char: true },
                Some("    "),
                ValueOrigin::OracleLocal,
                &opts
            )
            .unwrap(),
            "N"
        );

        // Decimals
        let dec4 = DqColumnType::Decimal {
            precision: 18,
            scale: 4,
        };
        assert_eq!(
            normalize_value(&dec4, Some(".5"), ValueOrigin::OracleLocal, &opts).unwrap(),
            normalize_value(&dec4, Some("0.5000"), ValueOrigin::DorisUtc, &opts).unwrap()
        );
        assert_eq!(
            normalize_value(&dec4, Some("-0.00"), ValueOrigin::OracleLocal, &opts).unwrap(),
            normalize_value(&dec4, Some("0.0000"), ValueOrigin::DorisUtc, &opts).unwrap()
        );
        assert_eq!(
            normalize_value(&dec4, Some("00012.34"), ValueOrigin::OracleLocal, &opts).unwrap(),
            "V12.3400"
        );

        // Dates & Timestamps: Oracle Asia/Taipei (+08:00) vs Doris UTC
        let dt6 = DqColumnType::DateTimeUtc { frac: 6 };
        assert_eq!(
            normalize_value(
                &dt6,
                Some("2026-06-15 20:30:45.12"),
                ValueOrigin::OracleLocal,
                &opts
            )
            .unwrap(),
            normalize_value(
                &dt6,
                Some("2026-06-15 12:30:45.120000"),
                ValueOrigin::DorisUtc,
                &opts
            )
            .unwrap()
        );
        let dt0 = DqColumnType::DateTimeUtc { frac: 0 };
        assert_eq!(
            normalize_value(
                &dt0,
                Some("2026-06-15 08:00:00"),
                ValueOrigin::OracleLocal,
                &opts
            )
            .unwrap(),
            normalize_value(
                &dt0,
                Some("2026-06-15 00:00:00"),
                ValueOrigin::DorisUtc,
                &opts
            )
            .unwrap()
        );

        // Order-independent fingerprint sum
        let r1 = vec!["VLOT01".into(), "V1".into(), "V12.3400".into()];
        let r2 = vec!["VLOT02".into(), "V2".into(), "N".into()];
        let fp_a = fingerprint_canonical_rows(0, &[r1.clone(), r2.clone()]);
        let fp_b = fingerprint_canonical_rows(0, &[r2, r1]);
        assert_eq!(fp_a, fp_b);
        assert_eq!(fp_a.row_count, 2);
    }

    proptest! {
        #[test]
        fn prop_integer_oracle_and_doris_hash_identically(
            n in -1_000_000_000_000i64..=1_000_000_000_000i64,
            leading_zeros in 0usize..5,
            trailing_zero_frac in 0usize..4,
            plus_sign in any::<bool>()
        ) {
            let opts = NormOptions::default();
            let sign = if n < 0 { "-" } else if plus_sign { "+" } else { "" };
            let abs_str = n.unsigned_abs().to_string();
            let zeros = "0".repeat(leading_zeros);
            let frac = if trailing_zero_frac > 0 {
                format!(".{}", "0".repeat(trailing_zero_frac))
            } else {
                String::new()
            };
            let oracle_repr = format!("{sign}{zeros}{abs_str}{frac}");
            let doris_repr = n.to_string();

            let o_norm = normalize_value(&DqColumnType::Integer, Some(&oracle_repr), ValueOrigin::OracleLocal, &opts).unwrap();
            let d_norm = normalize_value(&DqColumnType::Integer, Some(&doris_repr), ValueOrigin::DorisUtc, &opts).unwrap();
            prop_assert_eq!(&o_norm, &d_norm);
            prop_assert_eq!(md5_u64_prefix(&o_norm), md5_u64_prefix(&d_norm));
        }

        #[test]
        fn prop_decimal_oracle_and_doris_hash_identically(
            whole in -999_999i64..=999_999i64,
            frac in 0u32..10_000u32,
            neg_zero in any::<bool>()
        ) {
            let opts = NormOptions::default();
            let col_type = DqColumnType::Decimal { precision: 18, scale: 4 };
            let doris_repr = if whole == 0 && frac == 0 {
                "0.0000".to_string()
            } else if whole < 0 {
                format!("-{}.{frac:04}", whole.unsigned_abs())
            } else {
                format!("{whole}.{frac:04}")
            };

            // Oracle TM9 style: strips trailing fraction zeros and leading 0 for (-1, 1)
            let mut frac_s = format!("{frac:04}");
            while frac_s.ends_with('0') {
                frac_s.pop();
            }
            let oracle_repr = if whole == 0 && frac == 0 {
                if neg_zero { "-0".to_string() } else { "0".to_string() }
            } else if whole == 0 {
                format!(".{frac_s}")
            } else if frac_s.is_empty() {
                format!("{whole}")
            } else {
                format!("{whole}.{frac_s}")
            };

            let o_norm = normalize_value(&col_type, Some(&oracle_repr), ValueOrigin::OracleLocal, &opts).unwrap();
            let d_norm = normalize_value(&col_type, Some(&doris_repr), ValueOrigin::DorisUtc, &opts).unwrap();
            prop_assert_eq!(&o_norm, &d_norm);
            prop_assert_eq!(md5_u64_prefix(&o_norm), md5_u64_prefix(&d_norm));
        }

        #[test]
        fn prop_utc_datetime_oracle_taipei_and_doris_utc_hash_identically(
            secs in 1_577_836_800i64..1_893_456_000i64, // 2020..2030
            micros in 0u32..1_000_000u32
        ) {
            let opts = NormOptions {
                source_timezone: "Asia/Taipei".to_string(),
                ..NormOptions::default()
            };
            let col_type = DqColumnType::DateTimeUtc { frac: 6 };
            let utc_dt = Utc.timestamp_opt(secs, micros * 1_000).unwrap();
            let taipei: Tz = "Asia/Taipei".parse().unwrap();
            let local_dt = utc_dt.with_timezone(&taipei);

            // Oracle local representation (e.g. stripped trailing fraction zeros)
            let mut frac_trimmed = format!("{micros:06}");
            while frac_trimmed.ends_with('0') {
                frac_trimmed.pop();
            }
            let oracle_repr = if frac_trimmed.is_empty() {
                local_dt.format("%Y-%m-%d %H:%M:%S").to_string()
            } else {
                format!("{}.{}", local_dt.format("%Y-%m-%d %H:%M:%S"), frac_trimmed)
            };
            // Doris UTC representation with full 6 fractional digits
            let doris_repr = format!("{}.{micros:06}", utc_dt.format("%Y-%m-%d %H:%M:%S"));

            let o_norm = normalize_value(&col_type, Some(&oracle_repr), ValueOrigin::OracleLocal, &opts).unwrap();
            let d_norm = normalize_value(&col_type, Some(&doris_repr), ValueOrigin::DorisUtc, &opts).unwrap();
            prop_assert_eq!(&o_norm, &d_norm);
            prop_assert_eq!(md5_u64_prefix(&o_norm), md5_u64_prefix(&d_norm));
        }

        #[test]
        fn prop_fixed_char_padding_oracle_and_doris_hash_identically(
            core in "[A-Za-z0-9_-]{0,16}",
            pad_spaces in 0usize..12
        ) {
            let opts = NormOptions::default();
            let col_type = DqColumnType::String { fixed_char: true };
            let oracle_padded = format!("{core}{}", " ".repeat(pad_spaces));
            let doris_val = if core.is_empty() { None } else { Some(core.as_str()) };

            let o_norm = normalize_value(&col_type, Some(&oracle_padded), ValueOrigin::OracleLocal, &opts).unwrap();
            let d_norm = normalize_value(&col_type, doris_val, ValueOrigin::DorisUtc, &opts).unwrap();
            prop_assert_eq!(&o_norm, &d_norm);
            prop_assert_eq!(md5_u64_prefix(&o_norm), md5_u64_prefix(&d_norm));
        }
    }
}
