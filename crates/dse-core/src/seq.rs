//! Nonnegative sequence values; invalid widths are rejected rather than truncated.
use crate::{Error, Result};

/// UTC microseconds since Unix epoch. Pre-epoch values require a configured
/// offset; the same offset must be used for every value of a column.
pub fn map_timestamp(value: chrono::DateTime<chrono::Utc>, offset: i128) -> Result<u64> {
    u64::try_from(
        i128::from(value.timestamp_micros())
            .checked_add(offset)
            .ok_or(Error::Overflow)?,
    )
    .map_err(|_| Error::Overflow)
}

#[cfg(test)]
mod timestamp_tests {
    use super::*;
    #[test]
    fn epoch_and_microseconds() {
        for micros in [0, 1, 1_234_567, i64::MAX / 1000] {
            let time = chrono::DateTime::from_timestamp_micros(micros).unwrap();
            assert_eq!(map_timestamp(time, 0).unwrap(), micros as u64);
        }
        let before = chrono::DateTime::from_timestamp_micros(-1).unwrap();
        assert!(map_timestamp(before, 0).is_err());
        assert_eq!(map_timestamp(before, 10).unwrap(), 9);
    }
}

pub fn encode(epoch: u32, order: u64, sub: u32) -> Result<i128> {
    if epoch >= 1 << 31 {
        return Err(Error::Overflow);
    }
    Ok((i128::from(epoch) << 96) | (i128::from(order) << 32) | i128::from(sub))
}
/// Bits of the SCN-ordered time-capture layout ([`encode_scn_time`]).
pub const SCN_LAYOUT_EPOCH_BITS: u32 = 20;
/// Largest-plus-one SCN the SCN layout holds (`2^48`).
pub const SCN_LAYOUT_MAX_SCN: u64 = 1 << 48;
/// Largest-plus-one UTC microsecond value the SCN layout holds (`2^53`, year 2255).
pub const SCN_LAYOUT_MAX_MICROS: i64 = 1 << 53;
const SCN_LAYOUT_EPOCH_SHIFT: u32 = 102;
const SCN_LAYOUT_SCN_SHIFT: u32 = 54;

/// `__seq` of a time-capture table ordered by `CDC_SCN` (docs/cdc-time-capture.md section 2):
///
/// ```text
/// bit 121..102  epoch (20 bits)
/// bit 101..54   SCN (48 bits)
/// bit  53..1    CDC_CREATED_AT, UTC microseconds (53 bits)
/// bit       0   op sub-order (B = 0, U = 1, I / D = 0)
/// ```
///
/// 122 bits, so the value is a positive Doris `LARGEINT` (bit 127 is the sign) and compares
/// as the tuple `(epoch, SCN, created_at, sub)`. Statements of one transaction can share an
/// SCN; they run one after another in one session, so their `SYSTIMESTAMP` separates them.
///
/// Across epochs it stays above every value of a lower epoch in either layout: `E << 102`
/// is at least `E << 96`, and the standard layout of epoch `E - 1` stays below `E << 96`. The
/// reverse does not hold (a standard-layout value of epoch `E` is below SCN-layout values of
/// epoch `E - 1` for `E >= 2`), so a table never changes from the SCN layout to the standard
/// one within its history (refused on restore).
pub fn encode_scn_time(epoch: u32, scn: u64, created_micros: i64, sub: u32) -> Result<i128> {
    if epoch >= 1 << SCN_LAYOUT_EPOCH_BITS
        || scn >= SCN_LAYOUT_MAX_SCN
        || !(0..SCN_LAYOUT_MAX_MICROS).contains(&created_micros)
        || sub > 1
    {
        return Err(Error::Overflow);
    }
    Ok((i128::from(epoch) << SCN_LAYOUT_EPOCH_SHIFT)
        | (i128::from(scn) << SCN_LAYOUT_SCN_SHIFT)
        | (i128::from(created_micros) << 1)
        | i128::from(sub))
}

/// Inverse of [`encode_scn_time`]: `(epoch, scn, created_micros, sub)`.
pub fn decode_scn_time(value: i128) -> Result<(u32, u64, i64, u32)> {
    if !(0..1i128 << (SCN_LAYOUT_EPOCH_SHIFT + SCN_LAYOUT_EPOCH_BITS)).contains(&value) {
        return Err(Error::Overflow);
    }
    Ok((
        (value >> SCN_LAYOUT_EPOCH_SHIFT) as u32,
        ((value >> SCN_LAYOUT_SCN_SHIFT) as u64) & (SCN_LAYOUT_MAX_SCN - 1),
        ((value >> 1) as i64) & (SCN_LAYOUT_MAX_MICROS - 1),
        (value & 1) as u32,
    ))
}

/// The lowest `__seq` of `epoch` (snapshot rows): `encode(epoch, 0, 0)`, or
/// `encode_scn_time(epoch, 0, 0, 0)` for SCN-ordered tables, so a snapshot of epoch `E` sorts
/// below every change of `E` and above every value of lower epochs in its layout.
pub fn epoch_floor(epoch: u32, scn_layout: bool) -> Result<i128> {
    if scn_layout {
        encode_scn_time(epoch, 0, 0, 0)
    } else {
        encode(epoch, 0, 0)
    }
}

pub fn decode(value: i128) -> Result<(u32, u64, u32)> {
    if value < 0 {
        return Err(Error::Overflow);
    }
    Ok(((value >> 96) as u32, (value >> 32) as u64, value as u32))
}
pub fn encode_bigint(epoch: u16, order: u64, sub: u8) -> Result<i64> {
    if epoch >= 1 << 15 || order >= 1 << 47 || sub > 1 {
        return Err(Error::Overflow);
    }
    Ok((i64::from(epoch) << 48) | ((order as i64) << 1) | i64::from(sub))
}
pub fn decode_bigint(value: i64) -> Result<(u16, u64, u8)> {
    if value < 0 {
        return Err(Error::Overflow);
    }
    Ok((
        (value >> 48) as u16,
        ((value >> 1) as u64) & ((1 << 47) - 1),
        (value & 1) as u8,
    ))
}
/// Exact decimal mapping: coefficient / 10^source_scale, multiplied by
/// 10^target_scale, then offset. Rounding is forbidden. Configure offset once
/// per column so all values share the same order-preserving mapping.
pub fn map_number(
    coefficient: i128,
    precision: u8,
    source_scale: u32,
    target_scale: u32,
    offset: i128,
) -> Result<u64> {
    if precision == 0
        || precision > 18
        || coefficient.unsigned_abs() >= 10_u128.pow(u32::from(precision))
    {
        return Err(Error::InvalidInput(
            "NUMBER must fit its declared precision of at most 18 digits".into(),
        ));
    }
    let scaled = if target_scale >= source_scale {
        coefficient
            .checked_mul(
                10_i128
                    .checked_pow(target_scale - source_scale)
                    .ok_or(Error::Overflow)?,
            )
            .ok_or(Error::Overflow)?
    } else {
        let divisor = 10_i128
            .checked_pow(source_scale - target_scale)
            .ok_or(Error::Overflow)?;
        if coefficient % divisor != 0 {
            return Err(Error::InvalidInput(
                "decimal scaling would lose precision".into(),
            ));
        }
        coefficient / divisor
    };
    u64::try_from(scaled.checked_add(offset).ok_or(Error::Overflow)?).map_err(|_| Error::Overflow)
}
pub fn map_string(_: &str) -> Result<u64> {
    Err(Error::InvalidInput(
        "strings cannot be sequence columns".into(),
    ))
}

#[cfg(test)]
mod tests {
    use super::*;
    use proptest::prelude::*;
    #[test]
    fn boundaries() {
        assert_eq!(
            encode((1 << 31) - 1, u64::MAX, u32::MAX).unwrap(),
            i128::MAX
        );
        assert!(encode(1 << 31, 0, 0).is_err());
        assert_eq!(encode_bigint(32767, (1 << 47) - 1, 1).unwrap(), i64::MAX);
        assert!(encode_bigint(32768, 0, 0).is_err());
        assert!(encode_bigint(0, 1 << 47, 0).is_err());
        assert!(encode_bigint(0, 0, 2).is_err());
        assert!(decode(-1).is_err());
        assert!(decode_bigint(-1).is_err());
    }

    #[test]
    fn scn_layout_bounds_sign_and_tuple_order() {
        let max = encode_scn_time(
            (1 << SCN_LAYOUT_EPOCH_BITS) - 1,
            SCN_LAYOUT_MAX_SCN - 1,
            SCN_LAYOUT_MAX_MICROS - 1,
            1,
        )
        .unwrap();
        assert_eq!(max, (1i128 << 122) - 1);
        assert!(
            max > 0 && max <= i128::MAX >> 5,
            "fits a positive LARGEINT with 5 spare bits"
        );
        assert_eq!(
            decode_scn_time(max).unwrap(),
            (
                (1 << 20) - 1,
                SCN_LAYOUT_MAX_SCN - 1,
                SCN_LAYOUT_MAX_MICROS - 1,
                1
            )
        );
        assert!(encode_scn_time(1 << 20, 0, 0, 0).is_err());
        assert!(encode_scn_time(0, SCN_LAYOUT_MAX_SCN, 0, 0).is_err());
        assert!(encode_scn_time(0, 0, SCN_LAYOUT_MAX_MICROS, 0).is_err());
        assert!(encode_scn_time(0, 0, -1, 0).is_err());
        assert!(encode_scn_time(0, 0, 0, 2).is_err());
        assert!(decode_scn_time(-1).is_err() && decode_scn_time(1 << 122).is_err());
        // (scn, micros, sub) is lexicographic.
        let s = |scn, us, sub| encode_scn_time(3, scn, us, sub).unwrap();
        assert!(s(10, 5, 0) < s(10, 5, 1));
        assert!(s(10, 5, 1) < s(10, 6, 0));
        assert!(s(10, SCN_LAYOUT_MAX_MICROS - 1, 1) < s(11, 0, 0));
        // An SCN-layout epoch floor is above every lower epoch in either layout and below
        // every change of its own epoch.
        for e in 1..50u32 {
            let floor = epoch_floor(e, true).unwrap();
            assert!(floor > encode(e - 1, u64::MAX, u32::MAX).unwrap());
            assert!(floor > encode_scn_time(e - 1, SCN_LAYOUT_MAX_SCN - 1, 0, 1).unwrap());
            assert!(floor < encode_scn_time(e, 1, 0, 0).unwrap());
            assert_eq!(epoch_floor(e, false).unwrap(), encode(e, 0, 0).unwrap());
        }
    }
    #[test]
    fn business_mapping() {
        assert_eq!(map_number(-125, 3, 2, 3, 2000).unwrap(), 750);
        assert_eq!(map_number(120, 3, 2, 1, 0).unwrap(), 12);
        assert!(map_number(121, 3, 2, 1, 0).is_err());
        assert!(map_number(1, 19, 0, 0, 0).is_err());
        assert!(map_string("2026").is_err());
    }
    proptest! {
        #[test] fn tuple_order(a in (0u32..1<<31, any::<u64>(), any::<u32>()), b in (0u32..1<<31, any::<u64>(), any::<u32>())) {
            let x=encode(a.0,a.1,a.2).unwrap(); let y=encode(b.0,b.1,b.2).unwrap();
            prop_assert_eq!(a.cmp(&b), x.cmp(&y)); prop_assert_eq!(decode(x).unwrap(),a);
        }
        #[test] fn bigint_order(a in (0u16..32768,0u64..1<<47,0u8..2), b in (0u16..32768,0u64..1<<47,0u8..2)) {
            let x=encode_bigint(a.0,a.1,a.2).unwrap(); let y=encode_bigint(b.0,b.1,b.2).unwrap();
            prop_assert_eq!(a.cmp(&b),x.cmp(&y)); prop_assert_eq!(decode_bigint(x).unwrap(),a);
        }
    }
}
