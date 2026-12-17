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
