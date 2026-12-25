//! Timezone and DST ambiguity conversion helpers (design section 1.3).

use crate::types::OracleColumnType;
use chrono::{
    DateTime, Datelike, FixedOffset, LocalResult, NaiveDate, NaiveDateTime, Offset, TimeZone, Utc,
};
use chrono_tz::Tz;
use dse_core::{Error, Result};
use std::str::FromStr;

/// Result of checking DST fall-back ordering safety for time-mode CDC.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum TimeCaptureDstCheck {
    /// Safe: either `created_at` carries an explicit timezone (`TIMESTAMP WITH [LOCAL] TIME ZONE`),
    /// a monotonic `CDC_SCN` column is configured, or the source timezone does not observe DST.
    Safe,
    /// Allowed only because the operator explicitly set `accept_dst_fallback_risk = true`.
    /// Callers should surface this as a warning metric / alert and record it in audit.
    AcceptedWithRisk {
        timezone: String,
        created_at_type: OracleColumnType,
    },
}

/// Returns `true` if `tz` has any UTC-offset transitions across `[reference_year - 3, reference_year + 3]`.
///
/// Samples the 1st and 15th of every month across the 7-year window so both Northern and
/// Southern Hemisphere DST schedules (and non-hourly offsets) are detected reliably.
pub fn timezone_observes_dst(tz: Tz, reference_year: i32) -> bool {
    let mut first_offset: Option<i32> = None;
    for year in (reference_year - 3)..=(reference_year + 3) {
        for month in 1..=12u32 {
            for day in [1u32, 15u32] {
                if let Some(d) = NaiveDate::from_ymd_opt(year, month, day) {
                    let utc = d.and_hms_opt(12, 0, 0).expect("valid noon").and_utc();
                    let off = utc.with_timezone(&tz).offset().fix().local_minus_utc();
                    match first_offset {
                        None => first_offset = Some(off),
                        Some(prev) if prev != off => return true,
                        Some(_) => {}
                    }
                }
            }
        }
    }
    false
}

/// Validate that time-mode CDC will not silently mis-order same-key updates across an autumn
/// DST fall-back hour.
///
/// Refuses TZ-naive `TIMESTAMP` / `DATE` columns in a DST-observing timezone unless either:
/// - a monotonic `CDC_SCN` column is configured (`has_scn_column == true`), or
/// - the operator explicitly acknowledges the risk (`accept_dst_fallback_risk == true`), in which
///   case [`TimeCaptureDstCheck::AcceptedWithRisk`] is returned and a warning is logged.
///
/// Non-DST timezones (e.g. `Asia/Taipei`, `UTC`) and zoned columns (`TIMESTAMP WITH [LOCAL] TIME ZONE`)
/// always return `Ok(TimeCaptureDstCheck::Safe)`.
pub fn validate_time_capture_dst_safety(
    source_tz: Tz,
    created_at_type: &OracleColumnType,
    has_scn_column: bool,
    accept_dst_fallback_risk: bool,
) -> Result<TimeCaptureDstCheck> {
    validate_time_capture_dst_safety_at_year(
        source_tz,
        created_at_type,
        has_scn_column,
        accept_dst_fallback_risk,
        Utc::now().year(),
    )
}

pub(crate) fn validate_time_capture_dst_safety_at_year(
    source_tz: Tz,
    created_at_type: &OracleColumnType,
    has_scn_column: bool,
    accept_dst_fallback_risk: bool,
    reference_year: i32,
) -> Result<TimeCaptureDstCheck> {
    if created_at_type.has_explicit_tz() || has_scn_column {
        return Ok(TimeCaptureDstCheck::Safe);
    }
    if !timezone_observes_dst(source_tz, reference_year) {
        return Ok(TimeCaptureDstCheck::Safe);
    }
    if accept_dst_fallback_risk {
        tracing::warn!(
            timezone = %source_tz,
            created_at_type = ?created_at_type,
            "time-mode CDC on TZ-naive column in DST timezone without CDC_SCN accepted via accept_dst_fallback_risk=true; same-key updates across autumn fall-back may order backwards"
        );
        return Ok(TimeCaptureDstCheck::AcceptedWithRisk {
            timezone: source_tz.to_string(),
            created_at_type: created_at_type.clone(),
        });
    }
    Err(Error::InvalidInput(format!(
        "time-mode CDC on TZ-naive {created_at_type:?} in DST-observing timezone '{source_tz}' \
         without CDC_SCN can order same-key updates backwards across the autumn fall-back hour; \
         use TIMESTAMP WITH TIME ZONE, add a CDC_SCN column, or set accept_dst_fallback_risk=true"
    )))
}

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

/// Bind values for a time watermark window `lower < wm <= upper`, matching the predicate of
/// [`crate::sql::build_incremental_query`] for the column type.
///
/// `TIMESTAMP WITH [LOCAL] TIME ZONE` columns are compared in UTC (`SYS_EXTRACT_UTC` /
/// `FROM_TZ(:n, 'UTC')`), so their binds are naive UTC: a source-zone wall clock is ambiguous
/// across the autumn fall-back and can give `lower > upper`. `DATE` / `TIMESTAMP` hold source
/// wall clock and keep source-zone binds.
pub fn incremental_time_binds(
    col: &crate::types::OracleColumnType,
    lower: DateTime<Utc>,
    upper: DateTime<Utc>,
    source_tz: Tz,
) -> (NaiveDateTime, NaiveDateTime) {
    use crate::types::OracleColumnType as T;
    match col {
        T::TimestampTz { .. } | T::TimestampLtz { .. } => (lower.naive_utc(), upper.naive_utc()),
        _ => (
            utc_to_source_naive(lower, source_tz),
            utc_to_source_naive(upper, source_tz),
        ),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use chrono::NaiveDate;

    /// Review rv-incr #2: across the autumn fall-back a source-zone wall clock runs backwards,
    /// so naive local binds give `lower > upper` (an empty window that still moves `W`). A
    /// `TIMESTAMP WITH [LOCAL] TIME ZONE` watermark is bound in UTC; a naive `TIMESTAMP` /
    /// `DATE` keeps source-zone binds (its values are wall clock).
    #[test]
    fn incremental_time_binds_are_utc_for_zoned_columns_across_dst_fall_back() {
        use crate::types::OracleColumnType;
        let la = chrono_tz::America::Los_Angeles;
        let at = |h, m| {
            NaiveDate::from_ymd_opt(2026, 11, 1)
                .unwrap()
                .and_hms_opt(h, m, 0)
                .unwrap()
                .and_utc()
        };
        let (lower, upper) = (at(8, 40), at(9, 15)); // 01:40 PDT, 01:15 PST
        for ty in [
            OracleColumnType::TimestampTz { scale: 6 },
            OracleColumnType::TimestampLtz { scale: 6 },
        ] {
            let (lo, hi) = incremental_time_binds(&ty, lower, upper, la);
            assert!(lo < hi, "{ty:?}: {lo} < {hi}");
            assert_eq!((lo, hi), (lower.naive_utc(), upper.naive_utc()), "{ty:?}");
        }
        let (lo, hi) =
            incremental_time_binds(&OracleColumnType::Timestamp { scale: 6 }, lower, upper, la);
        assert_eq!(
            (lo, hi),
            (
                utc_to_source_naive(lower, la),
                utc_to_source_naive(upper, la)
            )
        );
    }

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
    fn detects_dst_observing_vs_fixed_timezones() {
        assert!(timezone_observes_dst(chrono_tz::America::Los_Angeles, 2026));
        assert!(timezone_observes_dst(chrono_tz::America::New_York, 2026));
        assert!(timezone_observes_dst(chrono_tz::Europe::London, 2026));
        assert!(timezone_observes_dst(chrono_tz::Australia::Sydney, 2026));

        assert!(!timezone_observes_dst(chrono_tz::Asia::Taipei, 2026));
        assert!(!timezone_observes_dst(chrono_tz::Asia::Tokyo, 2026));
        assert!(!timezone_observes_dst(chrono_tz::UTC, 2026));
        assert!(!timezone_observes_dst(chrono_tz::America::Phoenix, 2026));
    }

    #[test]
    fn time_capture_dst_safety_guard_rules() {
        let ts_naive = OracleColumnType::Timestamp { scale: 6 };
        let date_naive = OracleColumnType::Date;
        let tstz = OracleColumnType::TimestampTz { scale: 6 };
        let tsltz = OracleColumnType::TimestampLtz { scale: 6 };

        // 1. TZ-naive TIMESTAMP/DATE in DST zone without CDC_SCN and without ack -> REFUSED.
        let err = validate_time_capture_dst_safety_at_year(
            chrono_tz::America::Los_Angeles,
            &ts_naive,
            false,
            false,
            2026,
        )
        .unwrap_err();
        assert!(err.to_string().contains("accept_dst_fallback_risk=true"));
        assert!(
            validate_time_capture_dst_safety_at_year(
                chrono_tz::America::Los_Angeles,
                &date_naive,
                false,
                false,
                2026,
            )
            .is_err()
        );

        // 2. Explicit accept_dst_fallback_risk=true -> AcceptedWithRisk.
        assert_eq!(
            validate_time_capture_dst_safety_at_year(
                chrono_tz::America::Los_Angeles,
                &ts_naive,
                false,
                true,
                2026,
            )
            .unwrap(),
            TimeCaptureDstCheck::AcceptedWithRisk {
                timezone: "America/Los_Angeles".into(),
                created_at_type: ts_naive.clone(),
            }
        );

        // 3. With CDC_SCN -> Safe even on TZ-naive TIMESTAMP in DST zone.
        assert_eq!(
            validate_time_capture_dst_safety_at_year(
                chrono_tz::America::Los_Angeles,
                &ts_naive,
                true,
                false,
                2026,
            )
            .unwrap(),
            TimeCaptureDstCheck::Safe
        );

        // 4. TIMESTAMP WITH [LOCAL] TIME ZONE -> Safe even in DST zone without CDC_SCN.
        assert_eq!(
            validate_time_capture_dst_safety_at_year(
                chrono_tz::America::Los_Angeles,
                &tstz,
                false,
                false,
                2026,
            )
            .unwrap(),
            TimeCaptureDstCheck::Safe
        );
        assert_eq!(
            validate_time_capture_dst_safety_at_year(
                chrono_tz::America::Los_Angeles,
                &tsltz,
                false,
                false,
                2026,
            )
            .unwrap(),
            TimeCaptureDstCheck::Safe
        );

        // 5. Non-DST zone (Asia/Taipei, UTC) -> Safe on TZ-naive TIMESTAMP without CDC_SCN.
        assert_eq!(
            validate_time_capture_dst_safety_at_year(
                chrono_tz::Asia::Taipei,
                &ts_naive,
                false,
                false,
                2026,
            )
            .unwrap(),
            TimeCaptureDstCheck::Safe
        );
        assert_eq!(
            validate_time_capture_dst_safety_at_year(
                chrono_tz::UTC,
                &ts_naive,
                false,
                false,
                2026,
            )
            .unwrap(),
            TimeCaptureDstCheck::Safe
        );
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

    mod prop {
        use super::super::*;
        use chrono::{Duration, NaiveDate};
        use proptest::prelude::*;

        const ZONES: [&str; 8] = [
            "Asia/Taipei",
            "America/Los_Angeles",
            "America/New_York",
            "Europe/London",
            "Europe/Berlin",
            "Australia/Sydney",    // southern hemisphere DST
            "Australia/Lord_Howe", // 30-minute DST shift
            "America/Santiago",
        ];

        fn naive(secs: i64, micros: u32) -> NaiveDateTime {
            NaiveDate::from_ymd_opt(1970, 1, 1)
                .unwrap()
                .and_hms_opt(0, 0, 0)
                .unwrap()
                + Duration::seconds(secs)
                + Duration::microseconds(i64::from(micros))
        }

        proptest! {
            #![proptest_config(ProptestConfig::with_cases(4000))]

            /// For any wall-clock time: Single maps back exactly; Ambiguous picks the
            /// earlier instant, warns, and both instants show the same wall clock;
            /// a gap time is refused and no instant shows that wall clock.
            #[test]
            fn wall_clock_to_utc_is_consistent(
                zone in 0usize..ZONES.len(),
                // 1900-01-01 .. 2100-01-01
                secs in -2_208_988_800i64..4_102_444_800,
                micros in 0u32..1_000_000,
            ) {
                let tz = parse_iana_tz(ZONES[zone]).unwrap();
                let local = naive(secs, micros);
                match oracle_naive_to_utc(local, tz) {
                    Ok((utc, None)) => {
                        prop_assert_eq!(utc_to_source_naive(utc, tz), local);
                        prop_assert!(tz.from_local_datetime(&local).single().is_some());
                    }
                    Ok((utc, Some(w))) => {
                        prop_assert_eq!(w.chosen_utc, utc);
                        prop_assert!(w.chosen_utc < w.later_utc);
                        prop_assert_eq!(utc_to_source_naive(w.chosen_utc, tz), local);
                        prop_assert_eq!(utc_to_source_naive(w.later_utc, tz), local);
                        prop_assert_eq!(w.local_time, local);
                    }
                    Err(_) => {
                        // Spring-forward gap: the wall clock never happens. Check the
                        // instants around it (gaps are at most 2 hours).
                        let approx = local.and_utc();
                        for h in -26..=26 {
                            let cand = approx + Duration::minutes(h * 60);
                            prop_assert_ne!(utc_to_source_naive(cand, tz), local);
                        }
                    }
                }
            }

            /// UTC -> source wall clock -> UTC is the identity except inside a
            /// fall-back overlap, where the later instant collapses onto the earlier.
            #[test]
            fn utc_round_trip(
                zone in 0usize..ZONES.len(),
                secs in -2_208_988_800i64..4_102_444_800,
                micros in 0u32..1_000_000,
            ) {
                let tz = parse_iana_tz(ZONES[zone]).unwrap();
                let utc = naive(secs, micros).and_utc();
                let local = utc_to_source_naive(utc, tz);
                let (back, warn) = oracle_naive_to_utc(local, tz).unwrap();
                match warn {
                    None => prop_assert_eq!(back, utc),
                    Some(w) => {
                        prop_assert!(back <= utc);
                        prop_assert!(utc == w.chosen_utc || utc == w.later_utc);
                    }
                }
                prop_assert_eq!(back.timestamp_subsec_micros(), utc.timestamp_subsec_micros());
            }
        }

        #[test]
        fn known_gaps_and_overlaps() {
            // Europe/London 2026: gap 01:00-02:00 on 03-29, overlap 01:00-02:00 on 10-25.
            let tz = parse_iana_tz("Europe/London").unwrap();
            let at = |m, d, h, mi| {
                NaiveDate::from_ymd_opt(2026, m, d)
                    .unwrap()
                    .and_hms_opt(h, mi, 0)
                    .unwrap()
            };
            assert!(oracle_naive_to_utc(at(3, 29, 1, 0), tz).is_err());
            assert!(oracle_naive_to_utc(at(3, 29, 1, 59), tz).is_err());
            assert_eq!(
                oracle_naive_to_utc(at(3, 29, 2, 0), tz)
                    .unwrap()
                    .0
                    .to_rfc3339(),
                "2026-03-29T01:00:00+00:00"
            );
            assert_eq!(
                oracle_naive_to_utc(at(3, 29, 0, 59), tz)
                    .unwrap()
                    .0
                    .to_rfc3339(),
                "2026-03-29T00:59:00+00:00"
            );
            let (utc, w) = oracle_naive_to_utc(at(10, 25, 1, 0), tz).unwrap();
            assert_eq!(utc.to_rfc3339(), "2026-10-25T00:00:00+00:00");
            assert_eq!(
                w.unwrap().later_utc.to_rfc3339(),
                "2026-10-25T01:00:00+00:00"
            );
            assert!(
                oracle_naive_to_utc(at(10, 25, 2, 0), tz)
                    .unwrap()
                    .1
                    .is_none()
            );
            // Lord Howe shifts by 30 minutes: 02:00-02:30 is a gap on 2026-10-04.
            let lh = parse_iana_tz("Australia/Lord_Howe").unwrap();
            assert!(oracle_naive_to_utc(at(10, 4, 2, 15), lh).is_err());
            assert!(
                oracle_naive_to_utc(at(10, 4, 2, 30), lh)
                    .unwrap()
                    .1
                    .is_none()
            );
            // Taipei has no DST since 1979.
            let tp = parse_iana_tz("Asia/Taipei").unwrap();
            assert!(
                oracle_naive_to_utc(at(3, 8, 2, 30), tp)
                    .unwrap()
                    .1
                    .is_none()
            );
        }
    }
}
