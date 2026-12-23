//! Native coordinates of a time-capture `CDC_CREATED_AT` column.
//!
//! The source reader takes range bounds, bucket starts, the probe and estimates in the column's
//! **native** micros: the source-local wall clock for a TZ-naive `TIMESTAMP`/`DATE` column, UTC
//! for `TIMESTAMP WITH [LOCAL] TIME ZONE` ([`TableSchema::created_at_tz`] is `None`). The
//! engine therefore keeps `hw_ts`, the ledger buckets and the sweep windows in native micros,
//! and uses the UTC instant in returned batches only for `__seq` (`time_seq`) and the log's
//! `created_at`.
//!
//! The reader turns a naive value into UTC by taking the **earliest** instant of an ambiguous
//! (autumn fall-back) wall-clock time; spring-gap values do not occur. That mapping is
//! monotonic in native time, so a native range maps to one UTC range of logged rows
//! ([`native_bound_to_utc`]).
//!
//! [`TableSchema::created_at_tz`]: crate::payload::TableSchema::created_at_tz

use chrono::{DateTime, LocalResult, NaiveDateTime, Offset, TimeZone};
use chrono_tz::Tz;

/// Native micros of the instant `utc_us` (identity without a time zone).
pub fn utc_to_native(tz: Option<Tz>, utc_us: i64) -> i64 {
    let Some(tz) = tz else { return utc_us };
    let Some(dt) = DateTime::from_timestamp_micros(utc_us) else {
        return utc_us;
    };
    let off = i64::from(
        tz.offset_from_utc_datetime(&dt.naive_utc())
            .fix()
            .local_minus_utc(),
    );
    utc_us.saturating_add(off * 1_000_000)
}

fn naive_of(native_us: i64) -> Option<NaiveDateTime> {
    DateTime::from_timestamp_micros(native_us).map(|d| d.naive_utc())
}

/// The earliest UTC instant whose wall clock is `native_us`; `None` in a spring gap.
pub fn native_to_utc_earliest(tz: Option<Tz>, native_us: i64) -> Option<i64> {
    let Some(tz) = tz else {
        return Some(native_us);
    };
    match tz.from_local_datetime(&naive_of(native_us)?) {
        LocalResult::Single(d) => Some(d.timestamp_micros()),
        LocalResult::Ambiguous(a, b) => Some(a.timestamp_micros().min(b.timestamp_micros())),
        LocalResult::None => None,
    }
}

/// The UTC bound matching the native bound `native_us` under the reader's earliest-instant
/// mapping: a row has `native <= native_us` exactly when its returned UTC is `<=` the result.
/// A bound inside a spring gap maps to just before the transition instant.
pub fn native_bound_to_utc(tz: Option<Tz>, native_us: i64) -> i64 {
    if let Some(u) = native_to_utc_earliest(tz, native_us) {
        return u;
    }
    let tz = tz.expect("UTC has no gaps");
    // Inside a gap: the wall clock jumps forward at the transition instant `t`, so
    // `native_us - offset_after < t <= native_us - offset_before`. Bisect for `t`.
    let off_at = |u: i64| {
        DateTime::from_timestamp_micros(u)
            .map(|d| {
                i64::from(
                    tz.offset_from_utc_datetime(&d.naive_utc())
                        .fix()
                        .local_minus_utc(),
                )
            })
            .unwrap_or(0)
            * 1_000_000
    };
    // UTC offsets lie within -12h..+14h, so the instant of `native_us` lies within
    // `native_us - 14h ..= native_us + 12h`; probe the offsets 18h either side of it.
    const H18: i64 = 18 * 3_600_000_000;
    let before = off_at(native_us.saturating_sub(H18));
    let after = off_at(native_us.saturating_add(H18));
    let (mut lo, mut hi) = (
        native_us.saturating_sub(after.max(before)),
        native_us.saturating_sub(after.min(before)),
    );
    let off_lo = off_at(lo);
    while hi - lo > 1 {
        let mid = lo + (hi - lo) / 2;
        if off_at(mid) == off_lo {
            lo = mid;
        } else {
            hi = mid;
        }
    }
    // `hi` is the first instant with the new offset.
    hi - 1
}

#[cfg(test)]
mod tests {
    use super::*;
    use chrono::NaiveDate;

    fn us(y: i32, mo: u32, d: u32, h: u32, mi: u32) -> i64 {
        NaiveDate::from_ymd_opt(y, mo, d)
            .unwrap()
            .and_hms_opt(h, mi, 0)
            .unwrap()
            .and_utc()
            .timestamp_micros()
    }

    const H: i64 = 3_600_000_000;
    const LA: Option<Tz> = Some(chrono_tz::America::Los_Angeles);

    #[test]
    fn utc_is_identity() {
        assert_eq!(utc_to_native(None, 42), 42);
        assert_eq!(native_to_utc_earliest(None, 42), Some(42));
        assert_eq!(native_bound_to_utc(None, 42), 42);
    }

    #[test]
    fn fall_back_hour_maps_to_earliest_instant() {
        // 2026-11-01 01:30 local happens at 08:30 UTC (PDT) and 09:30 UTC (PST).
        assert_eq!(
            utc_to_native(LA, us(2026, 11, 1, 8, 30)),
            us(2026, 11, 1, 1, 30)
        );
        assert_eq!(
            utc_to_native(LA, us(2026, 11, 1, 9, 30)),
            us(2026, 11, 1, 1, 30)
        );
        assert_eq!(
            native_to_utc_earliest(LA, us(2026, 11, 1, 1, 30)),
            Some(us(2026, 11, 1, 8, 30))
        );
        assert_eq!(
            native_bound_to_utc(LA, us(2026, 11, 1, 2, 0)),
            us(2026, 11, 1, 10, 0)
        );
    }

    #[test]
    fn spring_gap_bound_is_just_before_the_transition() {
        // 2026-03-08 02:00..03:00 local does not exist; the jump is at 10:00 UTC.
        assert_eq!(native_to_utc_earliest(LA, us(2026, 3, 8, 2, 30)), None);
        let t = us(2026, 3, 8, 10, 0);
        assert_eq!(native_bound_to_utc(LA, us(2026, 3, 8, 2, 0)), t - 1);
        assert_eq!(native_bound_to_utc(LA, us(2026, 3, 8, 3, 0) - 1), t - 1);
        assert_eq!(
            native_bound_to_utc(LA, us(2026, 3, 8, 1, 59)),
            t - 60_000_000
        );
        assert_eq!(native_bound_to_utc(LA, us(2026, 3, 8, 3, 0)), t);
        assert_eq!(utc_to_native(LA, t), us(2026, 3, 8, 3, 0));
        assert_eq!(utc_to_native(LA, t - H), us(2026, 3, 8, 1, 0));
    }
}
