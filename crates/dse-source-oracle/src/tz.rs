//! Timezone and DST ambiguity conversion helpers (design section 1.3).

use chrono::{DateTime, FixedOffset, LocalResult, NaiveDateTime, TimeZone, Utc};
use chrono_tz::Tz;
use dse_core::{Error, Result};
use std::str::FromStr;

/// Emitted when a wall-clock timestamp falls in an autumn DST fall-back hour
/// (design 1.3: choose the earlier instant and emit a warning).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DstAmbiguityWarning {
    pub timezone: String,
    pub local_time: NaiveDateTime,
    pub chosen_utc: DateTime<Utc>,
    pub later_utc: DateTime<Utc>,
}

/// Parse and validate an IANA timezone name (e.g., `Asia/Taipei`, `America/Los_Angeles`).
pub fn parse_iana_tz(name: &str) -> Result<Tz> {
    let trimmed = name.trim();
    if trimmed.is_empty() {
        return Err(Error::InvalidInput("timezone must not be empty".into()));
    }
    Tz::from_str(trimmed).map_err(|_| {
        Error::InvalidInput(format!(
            "invalid IANA timezone '{trimmed}'; fixed offsets are not permitted"
        ))
    })
}

/// Convert an Oracle wall-clock `DATE` / `TIMESTAMP` (without timezone) to UTC
/// using the source's configured IANA timezone.
///
/// Follows design 1.3:
/// - Unambiguous local time -> exact UTC instant.
/// - Autumn DST overlap (ambiguous hour) -> chooses the earlier instant and
///   returns a `DstAmbiguityWarning` (and logs via `tracing::warn!`).
/// - Spring DST gap (non-existent wall-clock time) -> returns `Error::InvalidInput`.
pub fn oracle_naive_to_utc(
    local: NaiveDateTime,
    tz: Tz,
) -> Result<(DateTime<Utc>, Option<DstAmbiguityWarning>)> {
    match tz.from_local_datetime(&local) {
        LocalResult::Single(dt) => Ok((dt.with_timezone(&Utc), None)),
        LocalResult::Ambiguous(earliest, latest) => {
            let chosen_utc = earliest.with_timezone(&Utc);
            let later_utc = latest.with_timezone(&Utc);
            tracing::warn!(
                timezone = %tz,
                local_time = %local,
                chosen_utc = %chosen_utc,
                later_utc = %later_utc,
                "ambiguous DST wall-clock timestamp from Oracle; selecting earlier instant"
            );
            Ok((
                chosen_utc,
                Some(DstAmbiguityWarning {
                    timezone: tz.to_string(),
                    local_time: local,
                    chosen_utc,
                    later_utc,
                }),
            ))
        }
        LocalResult::None => Err(Error::InvalidInput(format!(
            "non-existent local time {local} in timezone {tz} (spring DST gap)"
        ))),
    }
}

/// Convert an Oracle `oracle::sql_type::Timestamp` to UTC.
///
/// When `has_tz_offset` is true (TIMESTAMP WITH [LOCAL] TIME ZONE), uses the
/// explicit offset reported by Oracle directly. Otherwise interprets the
/// wall-clock fields in `source_tz` using `oracle_naive_to_utc`.
pub fn oracle_timestamp_to_utc(
    ts: &oracle::sql_type::Timestamp,
    has_tz_offset: bool,
    source_tz: Tz,
) -> Result<(DateTime<Utc>, Option<DstAmbiguityWarning>)> {
    let date =
        chrono::NaiveDate::from_ymd_opt(ts.year(), ts.month(), ts.day()).ok_or_else(|| {
            Error::InvalidInput(format!(
                "invalid Oracle date {}-{:02}-{:02}",
                ts.year(),
                ts.month(),
                ts.day()
            ))
        })?;
    let time =
        chrono::NaiveTime::from_hms_nano_opt(ts.hour(), ts.minute(), ts.second(), ts.nanosecond())
            .ok_or_else(|| {
                Error::InvalidInput(format!(
                    "invalid Oracle time {:02}:{:02}:{:02}.{:09}",
                    ts.hour(),
                    ts.minute(),
                    ts.second(),
                    ts.nanosecond()
                ))
            })?;
    let naive = NaiveDateTime::new(date, time);

    if has_tz_offset {
        let total_secs = ts.tz_hour_offset() * 3600 + ts.tz_minute_offset() * 60;
        let offset = FixedOffset::east_opt(total_secs).ok_or_else(|| {
            Error::InvalidInput(format!("invalid Oracle TZ offset {total_secs}s"))
        })?;
        let dt = offset
            .from_local_datetime(&naive)
            .single()
            .ok_or_else(|| Error::InvalidInput("invalid fixed-offset datetime".into()))?;
        Ok((dt.with_timezone(&Utc), None))
    } else {
        oracle_naive_to_utc(naive, source_tz)
    }
}

/// Convert a UTC instant into a wall-clock `NaiveDateTime` in `source_tz`
/// (used for binding watermark bounds against Oracle `DATE`/`TIMESTAMP` columns).
pub fn utc_to_source_naive(utc: DateTime<Utc>, source_tz: Tz) -> NaiveDateTime {
    utc.with_timezone(&source_tz).naive_local()
}

#[cfg(test)]
mod tests {
    use super::*;
    use chrono::NaiveDate;

    #[test]
    fn parses_iana_and_rejects_fixed_offsets() {
        assert_eq!(
            parse_iana_tz("Asia/Taipei").unwrap(),
            chrono_tz::Asia::Taipei
        );
        assert_eq!(
            parse_iana_tz("America/Los_Angeles").unwrap(),
            chrono_tz::America::Los_Angeles
        );
        assert!(parse_iana_tz("+08:00").is_err());
        assert!(parse_iana_tz("").is_err());
    }

    #[test]
    fn converts_standard_taipei_time_to_utc() {
        let tz = parse_iana_tz("Asia/Taipei").unwrap();
        let local = NaiveDate::from_ymd_opt(2026, 6, 15)
            .unwrap()
            .and_hms_micro_opt(12, 30, 0, 123_456)
            .unwrap();
        let (utc, warn) = oracle_naive_to_utc(local, tz).unwrap();
        assert!(warn.is_none());
        assert_eq!(utc.to_rfc3339(), "2026-06-15T04:30:00.123456+00:00");
    }

    #[test]
    fn dst_fall_back_picks_earlier_and_warns() {
        // America/Los_Angeles falls back on 2026-11-01 at 02:00 PDT (-07:00) -> 01:00 PST (-08:00).
        // 01:30 local occurs twice: 08:30 UTC (PDT, earlier) and 09:30 UTC (PST, later).
        let tz = parse_iana_tz("America/Los_Angeles").unwrap();
        let local = NaiveDate::from_ymd_opt(2026, 11, 1)
            .unwrap()
            .and_hms_opt(1, 30, 0)
            .unwrap();
        let (utc, warn) = oracle_naive_to_utc(local, tz).unwrap();
        assert_eq!(utc.to_rfc3339(), "2026-11-01T08:30:00+00:00");
        let w = warn.expect("expected DST ambiguity warning");
        assert_eq!(w.chosen_utc.to_rfc3339(), "2026-11-01T08:30:00+00:00");
        assert_eq!(w.later_utc.to_rfc3339(), "2026-11-01T09:30:00+00:00");
    }

    #[test]
    fn dst_spring_forward_gap_returns_error() {
        // America/Los_Angeles springs forward on 2026-03-08 at 02:00 -> 03:00.
        let tz = parse_iana_tz("America/Los_Angeles").unwrap();
        let local = NaiveDate::from_ymd_opt(2026, 3, 8)
            .unwrap()
            .and_hms_opt(2, 30, 0)
            .unwrap();
        assert!(oracle_naive_to_utc(local, tz).is_err());
    }
}
