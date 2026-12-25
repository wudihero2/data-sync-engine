//! Row-level values for the fakes and for key handling: [`Datum`] (one cell), conversion
//! between Arrow arrays and datums, and an order-preserving text encoding of composite keys.
//!
//! The engine itself moves whole Arrow columns; it only reads single cells for the CDC
//! columns and for composite unique keys (in the fakes).

use arrow::array::{
    Array, ArrayRef, BooleanArray, Date32Array, Decimal128Array, Int8Array, Int16Array, Int32Array,
    Int64Array, LargeStringArray, StringArray, TimestampMicrosecondArray,
    TimestampMillisecondArray, TimestampNanosecondArray, TimestampSecondArray, UInt8Array,
    UInt16Array, UInt32Array, UInt64Array,
};
use arrow::datatypes::{DataType, TimeUnit};
use dse_core::{Error, Result};
use std::sync::Arc;

/// One cell. Integers of every width are `Int` (or `UInt` for `UInt64`); timestamps keep the
/// column's own unit; decimals keep their scale.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum Datum {
    Null,
    Bool(bool),
    Int(i64),
    UInt(u64),
    Str(String),
    Decimal { value: i128, scale: i8 },
    Timestamp(i64),
    Date(i32),
}

/// Composite unique key: the UK columns' values in UK order.
pub type RowKey = Vec<Datum>;

/// A full source row in [`crate::TableSchema`] column order.
pub type Row = Vec<Datum>;

fn unsupported(dt: &DataType) -> Error {
    Error::InvalidInput(format!(
        "unsupported Arrow type {dt} in engine row handling"
    ))
}

macro_rules! get {
    ($arr:expr, $ty:ty) => {
        $arr.as_any()
            .downcast_ref::<$ty>()
            .ok_or_else(|| unsupported($arr.data_type()))?
    };
}

/// Read cell `i` of `array`.
pub fn datum_at(array: &dyn Array, i: usize) -> Result<Datum> {
    if array.is_null(i) {
        return Ok(Datum::Null);
    }
    Ok(match array.data_type() {
        DataType::Boolean => Datum::Bool(get!(array, BooleanArray).value(i)),
        DataType::Int8 => Datum::Int(get!(array, Int8Array).value(i).into()),
        DataType::Int16 => Datum::Int(get!(array, Int16Array).value(i).into()),
        DataType::Int32 => Datum::Int(get!(array, Int32Array).value(i).into()),
        DataType::Int64 => Datum::Int(get!(array, Int64Array).value(i)),
        DataType::UInt8 => Datum::Int(get!(array, UInt8Array).value(i).into()),
        DataType::UInt16 => Datum::Int(get!(array, UInt16Array).value(i).into()),
        DataType::UInt32 => Datum::Int(get!(array, UInt32Array).value(i).into()),
        DataType::UInt64 => Datum::UInt(get!(array, UInt64Array).value(i)),
        DataType::Utf8 => Datum::Str(get!(array, StringArray).value(i).to_string()),
        DataType::LargeUtf8 => Datum::Str(get!(array, LargeStringArray).value(i).to_string()),
        DataType::Decimal128(_, s) => Datum::Decimal {
            value: get!(array, Decimal128Array).value(i),
            scale: *s,
        },
        DataType::Timestamp(TimeUnit::Second, _) => {
            Datum::Timestamp(get!(array, TimestampSecondArray).value(i))
        }
        DataType::Timestamp(TimeUnit::Millisecond, _) => {
            Datum::Timestamp(get!(array, TimestampMillisecondArray).value(i))
        }
        DataType::Timestamp(TimeUnit::Microsecond, _) => {
            Datum::Timestamp(get!(array, TimestampMicrosecondArray).value(i))
        }
        DataType::Timestamp(TimeUnit::Nanosecond, _) => {
            Datum::Timestamp(get!(array, TimestampNanosecondArray).value(i))
        }
        DataType::Date32 => Datum::Date(get!(array, Date32Array).value(i)),
        other => return Err(unsupported(other)),
    })
}

/// Build an array of `data_type` from datums (`Null` allowed anywhere; nullability is the
/// caller's schema concern).
pub fn datums_to_array(data_type: &DataType, values: &[Datum]) -> Result<ArrayRef> {
    let bad =
        |d: &Datum| Error::InvalidInput(format!("value {d:?} does not fit Arrow type {data_type}"));
    macro_rules! ints {
        ($arr:ty, $t:ty) => {{
            let v: Result<Vec<Option<$t>>> = values
                .iter()
                .map(|d| match d {
                    Datum::Null => Ok(None),
                    Datum::Int(x) => <$t>::try_from(*x).map(Some).map_err(|_| bad(d)),
                    Datum::UInt(x) => <$t>::try_from(*x).map(Some).map_err(|_| bad(d)),
                    _ => Err(bad(d)),
                })
                .collect();
            Arc::new(<$arr>::from(v?)) as ArrayRef
        }};
    }
    macro_rules! ts {
        ($arr:ty, $tz:expr) => {{
            let v: Result<Vec<Option<i64>>> = values
                .iter()
                .map(|d| match d {
                    Datum::Null => Ok(None),
                    Datum::Timestamp(x) => Ok(Some(*x)),
                    _ => Err(bad(d)),
                })
                .collect();
            Arc::new(<$arr>::from(v?).with_timezone_opt($tz.clone())) as ArrayRef
        }};
    }
    Ok(match data_type {
        DataType::Boolean => {
            let v: Result<Vec<Option<bool>>> = values
                .iter()
                .map(|d| match d {
                    Datum::Null => Ok(None),
                    Datum::Bool(b) => Ok(Some(*b)),
                    _ => Err(bad(d)),
                })
                .collect();
            Arc::new(BooleanArray::from(v?))
        }
        DataType::Int8 => ints!(Int8Array, i8),
        DataType::Int16 => ints!(Int16Array, i16),
        DataType::Int32 => ints!(Int32Array, i32),
        DataType::Int64 => ints!(Int64Array, i64),
        DataType::UInt8 => ints!(UInt8Array, u8),
        DataType::UInt16 => ints!(UInt16Array, u16),
        DataType::UInt32 => ints!(UInt32Array, u32),
        DataType::UInt64 => ints!(UInt64Array, u64),
        DataType::Utf8 | DataType::LargeUtf8 => {
            let v: Result<Vec<Option<&str>>> = values
                .iter()
                .map(|d| match d {
                    Datum::Null => Ok(None),
                    Datum::Str(s) => Ok(Some(s.as_str())),
                    _ => Err(bad(d)),
                })
                .collect();
            if matches!(data_type, DataType::Utf8) {
                Arc::new(StringArray::from(v?))
            } else {
                Arc::new(LargeStringArray::from(v?))
            }
        }
        DataType::Decimal128(p, s) => {
            let v: Result<Vec<Option<i128>>> = values
                .iter()
                .map(|d| match d {
                    Datum::Null => Ok(None),
                    Datum::Decimal { value, scale } if scale == s => Ok(Some(*value)),
                    Datum::Int(x) if *s == 0 => Ok(Some(i128::from(*x))),
                    _ => Err(bad(d)),
                })
                .collect();
            Arc::new(
                Decimal128Array::from(v?)
                    .with_precision_and_scale(*p, *s)
                    .map_err(|e| Error::InvalidInput(e.to_string()))?,
            )
        }
        DataType::Timestamp(TimeUnit::Second, tz) => ts!(TimestampSecondArray, tz),
        DataType::Timestamp(TimeUnit::Millisecond, tz) => ts!(TimestampMillisecondArray, tz),
        DataType::Timestamp(TimeUnit::Microsecond, tz) => ts!(TimestampMicrosecondArray, tz),
        DataType::Timestamp(TimeUnit::Nanosecond, tz) => ts!(TimestampNanosecondArray, tz),
        DataType::Date32 => {
            let v: Result<Vec<Option<i32>>> = values
                .iter()
                .map(|d| match d {
                    Datum::Null => Ok(None),
                    Datum::Date(x) => Ok(Some(*x)),
                    _ => Err(bad(d)),
                })
                .collect();
            Arc::new(Date32Array::from(v?))
        }
        other => return Err(unsupported(other)),
    })
}

/// Milliseconds since the epoch for a timestamp, date or integer (ms) watermark value.
pub fn datum_epoch_ms(d: &Datum, data_type: &DataType) -> Option<i64> {
    match (d, data_type) {
        (Datum::Timestamp(v), DataType::Timestamp(unit, _)) => Some(match unit {
            TimeUnit::Second => v.saturating_mul(1000),
            TimeUnit::Millisecond => *v,
            TimeUnit::Microsecond => v.div_euclid(1000),
            TimeUnit::Nanosecond => v.div_euclid(1_000_000),
        }),
        (Datum::Date(d), _) => Some(i64::from(*d) * 86_400_000),
        (Datum::Int(v), _) => Some(*v),
        _ => None,
    }
}

/// Position of a watermark value (see [`crate::WatermarkKind`]): UTC epoch milliseconds for a
/// time, the value times `10^scale` for a number. `None` for NULL or a value of another kind.
pub fn datum_watermark_pos(
    d: &Datum,
    data_type: &DataType,
    kind: crate::WatermarkKind,
) -> Option<i64> {
    match (kind, d) {
        (crate::WatermarkKind::Time, Datum::Timestamp(_) | Datum::Date(_)) => {
            datum_epoch_ms(d, data_type)
        }
        (crate::WatermarkKind::Number { scale, .. }, Datum::Int(v)) => {
            i64::try_from(i128::from(*v).checked_mul(10i128.checked_pow(scale)?)?).ok()
        }
        (crate::WatermarkKind::Number { scale, .. }, Datum::Decimal { value, scale: s }) => {
            let s = u32::try_from(*s).ok()?;
            let v = if s <= scale {
                value.checked_mul(10i128.checked_pow(scale - s)?)?
            } else {
                let d = 10i128.checked_pow(s - scale)?;
                if value % d != 0 {
                    return None;
                }
                value / d
            };
            i64::try_from(v).ok()
        }
        _ => None,
    }
}

/// UTC epoch microseconds of a timestamp or date value (the time `seq_column` order).
pub fn datum_epoch_us(d: &Datum, data_type: &DataType) -> Option<i64> {
    match (d, data_type) {
        (Datum::Timestamp(v), DataType::Timestamp(unit, _)) => match unit {
            TimeUnit::Second => v.checked_mul(1_000_000),
            TimeUnit::Millisecond => v.checked_mul(1000),
            TimeUnit::Microsecond => Some(*v),
            TimeUnit::Nanosecond => Some(v.div_euclid(1000)),
        },
        (Datum::Date(d), _) => i64::from(*d).checked_mul(86_400_000_000),
        _ => None,
    }
}

/// Text encoding of a key whose byte order equals the key order (for range split bounds).
/// Every component is a type tag plus big-endian bytes (sign bit flipped for signed values);
/// strings are escaped so `0x00` only ends them.
pub fn sortable_key(key: &[Datum]) -> String {
    let mut out = Vec::new();
    for d in key {
        match d {
            Datum::Null => out.push(0u8),
            Datum::Bool(b) => out.extend([1, u8::from(*b)]),
            Datum::Int(v) => {
                out.push(2);
                out.extend(((*v as u64) ^ (1 << 63)).to_be_bytes());
            }
            Datum::UInt(v) => {
                out.push(3);
                out.extend(v.to_be_bytes());
            }
            Datum::Str(s) => {
                out.push(4);
                for b in s.bytes() {
                    if b <= 1 {
                        out.extend([1, b]);
                    } else {
                        out.push(b);
                    }
                }
                out.push(0);
            }
            Datum::Decimal { value, scale } => {
                out.push(5);
                out.extend(((*scale as u8) ^ 0x80).to_be_bytes());
                out.extend(((*value as u128) ^ (1 << 127)).to_be_bytes());
            }
            Datum::Timestamp(v) => {
                out.push(6);
                out.extend(((*v as u64) ^ (1 << 63)).to_be_bytes());
            }
            Datum::Date(v) => {
                out.push(7);
                out.extend(((*v as u32) ^ (1 << 31)).to_be_bytes());
            }
        }
    }
    out.iter().map(|b| format!("{b:02x}")).collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn roundtrip_and_sortable_order() {
        let dt = DataType::Decimal128(18, 3);
        let vals = vec![
            Datum::Decimal {
                value: -1500,
                scale: 3,
            },
            Datum::Null,
        ];
        let arr = datums_to_array(&dt, &vals).unwrap();
        assert_eq!(datum_at(arr.as_ref(), 0).unwrap(), vals[0]);
        assert_eq!(datum_at(arr.as_ref(), 1).unwrap(), Datum::Null);

        let keys = [
            vec![Datum::Str("A".into()), Datum::Int(-5)],
            vec![Datum::Str("A".into()), Datum::Int(3)],
            vec![Datum::Str("AB".into()), Datum::Int(-9)],
            vec![Datum::Str("B".into()), Datum::Int(0)],
        ];
        for w in keys.windows(2) {
            assert!(w[0] < w[1]);
            assert!(sortable_key(&w[0]) < sortable_key(&w[1]), "{w:?}");
        }
    }
}
