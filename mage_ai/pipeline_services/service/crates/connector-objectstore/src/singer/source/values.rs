//! Parquet values as the Python sources wrote them: read by Polars into pyarrow-backed
//! pandas, typed by `infer_dtype`, turned into Python objects by pyarrow and written by
//! simplejson (`encode_complex`, `use_decimal`, `ignore_nan`).
//!
//! Integers, floats (NaN and infinities as null), booleans and text as themselves; dates,
//! times and date-times by `isoformat` (nanosecond date-times and durations as pandas'
//! `Timestamp` and `Timedelta` write them, other durations as `timedelta_text`); decimals as
//! Python's `str(Decimal)`, a JSON number; bytes as UTF-8 text, else `\x` and their hex; lists
//! as arrays, structs as objects, maps as arrays of `[key, value]`.
//!
//! Different on purpose: `time32` values are read (Polars made the ones in seconds null), and
//! date-times with a fixed offset as their zone (`+05:30`) are read (Polars failed on them).

use arrow_array::cast::AsArray;
use arrow_array::timezone::Tz;
use arrow_array::types::{
    Date32Type, Date64Type, Decimal32Type, Decimal64Type, Decimal128Type, Decimal256Type,
    DurationMicrosecondType, DurationMillisecondType, DurationNanosecondType, DurationSecondType,
    Float16Type, Float32Type, Float64Type, Int8Type, Int16Type, Int32Type, Int64Type,
    Time32MillisecondType, Time32SecondType, Time64MicrosecondType, Time64NanosecondType,
    TimestampMicrosecondType, TimestampMillisecondType, TimestampNanosecondType,
    TimestampSecondType, UInt8Type, UInt16Type, UInt32Type, UInt64Type,
};
use arrow_array::{Array, ArrowPrimitiveType};
use arrow_schema::{DataType, TimeUnit};
use chrono::{DateTime, NaiveDate, NaiveDateTime, NaiveTime, Offset, TimeZone, Timelike, Utc};
use mage_singer::PyValue;
use std::fmt::Write as _;

/// A column's JSON schema type, as `infer_dtype` and `convert_data_type` gave it.
pub fn json_type(data_type: &DataType) -> &'static str {
    match data_type {
        DataType::Int8
        | DataType::Int16
        | DataType::Int32
        | DataType::Int64
        | DataType::UInt8
        | DataType::UInt16
        | DataType::UInt32
        | DataType::UInt64 => "integer",
        DataType::Float16 | DataType::Float32 | DataType::Float64 => "number",
        DataType::Boolean => "boolean",
        DataType::List(_)
        | DataType::LargeList(_)
        | DataType::FixedSizeList(_, _)
        | DataType::ListView(_)
        | DataType::LargeListView(_) => "array",
        DataType::Struct(_) | DataType::Map(_, _) => "object",
        DataType::Dictionary(_, values) => json_type(values),
        _ => "string",
    }
}

/// The value at `row`.
pub fn value(array: &dyn Array, row: usize) -> Result<PyValue, String> {
    fn int<T: ArrowPrimitiveType>(array: &dyn Array, row: usize) -> PyValue
    where
        T::Native: ToString,
    {
        PyValue::Int(array.as_primitive::<T>().value(row).to_string())
    }

    if array.is_null(row) {
        return Ok(PyValue::Null);
    }
    Ok(match array.data_type() {
        DataType::Null => PyValue::Null,
        DataType::Boolean => PyValue::Bool(array.as_boolean().value(row)),
        DataType::Int8 => int::<Int8Type>(array, row),
        DataType::Int16 => int::<Int16Type>(array, row),
        DataType::Int32 => int::<Int32Type>(array, row),
        DataType::Int64 => int::<Int64Type>(array, row),
        DataType::UInt8 => int::<UInt8Type>(array, row),
        DataType::UInt16 => int::<UInt16Type>(array, row),
        DataType::UInt32 => int::<UInt32Type>(array, row),
        DataType::UInt64 => int::<UInt64Type>(array, row),
        DataType::Float16 => float(array.as_primitive::<Float16Type>().value(row).to_f64()),
        DataType::Float32 => float(f64::from(array.as_primitive::<Float32Type>().value(row))),
        DataType::Float64 => float(array.as_primitive::<Float64Type>().value(row)),
        DataType::Utf8 => PyValue::Str(array.as_string::<i32>().value(row).to_string()),
        DataType::LargeUtf8 => PyValue::Str(array.as_string::<i64>().value(row).to_string()),
        DataType::Utf8View => PyValue::Str(array.as_string_view().value(row).to_string()),
        DataType::Binary => bytes(array.as_binary::<i32>().value(row)),
        DataType::LargeBinary => bytes(array.as_binary::<i64>().value(row)),
        DataType::BinaryView => bytes(array.as_binary_view().value(row)),
        DataType::FixedSizeBinary(_) => bytes(array.as_fixed_size_binary().value(row)),
        DataType::Date32 => {
            let days = array.as_primitive::<Date32Type>().value(row);
            let date = NaiveDate::from_num_days_from_ce_opt(days + 719_163)
                .ok_or_else(|| format!("date {days} days from 1970 is out of range"))?;
            PyValue::Str(date.format("%Y-%m-%d").to_string())
        }
        DataType::Date64 => {
            // Read by Polars as a date-time in milliseconds.
            let ms = array.as_primitive::<Date64Type>().value(row);
            let time = from_nanos(i128::from(ms) * 1_000_000)?;
            PyValue::Str(isoformat(&time, false, None))
        }
        DataType::Timestamp(unit, zone) => {
            let raw = match unit {
                TimeUnit::Second => array.as_primitive::<TimestampSecondType>().value(row),
                TimeUnit::Millisecond => {
                    array.as_primitive::<TimestampMillisecondType>().value(row)
                }
                TimeUnit::Microsecond => {
                    array.as_primitive::<TimestampMicrosecondType>().value(row)
                }
                TimeUnit::Nanosecond => array.as_primitive::<TimestampNanosecondType>().value(row),
            };
            let nanos = i128::from(raw) * unit_nanos(*unit);
            let utc = from_nanos(nanos)?;
            let nanosecond_precision = *unit == TimeUnit::Nanosecond;
            match zone {
                None => PyValue::Str(isoformat(&utc, nanosecond_precision, None)),
                Some(zone) => {
                    let zone: Tz = zone.parse().map_err(|e| format!("time zone {zone}: {e}"))?;
                    let at = zone.from_utc_datetime(&utc);
                    let offset = at.offset().fix().local_minus_utc();
                    PyValue::Str(isoformat(
                        &at.naive_local(),
                        nanosecond_precision,
                        Some(offset),
                    ))
                }
            }
        }
        DataType::Time32(unit) => {
            let raw = match unit {
                TimeUnit::Second => array.as_primitive::<Time32SecondType>().value(row),
                _ => array.as_primitive::<Time32MillisecondType>().value(row),
            };
            time(i128::from(raw) * unit_nanos(*unit))?
        }
        DataType::Time64(unit) => {
            let raw = match unit {
                TimeUnit::Microsecond => array.as_primitive::<Time64MicrosecondType>().value(row),
                _ => array.as_primitive::<Time64NanosecondType>().value(row),
            };
            time(i128::from(raw) * unit_nanos(*unit))?
        }
        DataType::Duration(unit) => {
            let raw = match unit {
                TimeUnit::Second => array.as_primitive::<DurationSecondType>().value(row),
                TimeUnit::Millisecond => array.as_primitive::<DurationMillisecondType>().value(row),
                TimeUnit::Microsecond => array.as_primitive::<DurationMicrosecondType>().value(row),
                TimeUnit::Nanosecond => array.as_primitive::<DurationNanosecondType>().value(row),
            };
            let nanos = i128::from(raw) * unit_nanos(*unit);
            PyValue::Str(if *unit == TimeUnit::Nanosecond {
                timedelta_isoformat(nanos)
            } else {
                timedelta_text(nanos / 1000)
            })
        }
        DataType::Decimal32(_, scale) => decimal(
            i128::from(array.as_primitive::<Decimal32Type>().value(row)),
            *scale,
        ),
        DataType::Decimal64(_, scale) => decimal(
            i128::from(array.as_primitive::<Decimal64Type>().value(row)),
            *scale,
        ),
        DataType::Decimal128(_, scale) => {
            decimal(array.as_primitive::<Decimal128Type>().value(row), *scale)
        }
        DataType::Decimal256(_, scale) => {
            let unscaled = array.as_primitive::<Decimal256Type>().value(row);
            let text = unscaled.to_string();
            let (negative, digits) = match text.strip_prefix('-') {
                Some(rest) => (true, rest.to_string()),
                None => (false, text),
            };
            PyValue::Decimal(mage_singer::pyvalue::decimal_string(
                negative,
                &digits,
                -i64::from(*scale),
            ))
        }
        DataType::List(_) => list(array.as_list::<i32>().value(row).as_ref())?,
        DataType::LargeList(_) => list(array.as_list::<i64>().value(row).as_ref())?,
        DataType::FixedSizeList(_, _) => list(array.as_fixed_size_list().value(row).as_ref())?,
        DataType::ListView(_) => list(array.as_list_view::<i32>().value(row).as_ref())?,
        DataType::LargeListView(_) => list(array.as_list_view::<i64>().value(row).as_ref())?,
        DataType::Struct(fields) => {
            let array = array.as_struct();
            let mut pairs = Vec::with_capacity(fields.len());
            for (field, column) in fields.iter().zip(array.columns()) {
                pairs.push((field.name().clone(), value(column.as_ref(), row)?));
            }
            PyValue::Dict(pairs)
        }
        DataType::Map(_, _) => {
            let entries = array.as_map().value(row);
            let keys = entries.column(0);
            let values = entries.column(1);
            let mut pairs = Vec::with_capacity(entries.len());
            for index in 0..entries.len() {
                pairs.push(PyValue::List(vec![
                    value(keys.as_ref(), index)?,
                    value(values.as_ref(), index)?,
                ]));
            }
            PyValue::List(pairs)
        }
        DataType::Dictionary(_, _) => {
            let dictionary = array.as_any_dictionary();
            let key = dictionary_key(dictionary.keys(), row)?;
            value(dictionary.values().as_ref(), key)?
        }
        other => {
            // Types Polars did not read (intervals, unions, ...): as Arrow displays them.
            let options = arrow_cast::display::FormatOptions::default();
            let formatter = arrow_cast::display::ArrayFormatter::try_new(array, &options)
                .map_err(|e| format!("{other}: {e}"))?;
            PyValue::Str(formatter.value(row).to_string())
        }
    })
}

fn list(items: &dyn Array) -> Result<PyValue, String> {
    let mut values = Vec::with_capacity(items.len());
    for index in 0..items.len() {
        values.push(value(items, index)?);
    }
    Ok(PyValue::List(values))
}

fn dictionary_key(keys: &dyn Array, row: usize) -> Result<usize, String> {
    let key = match keys.data_type() {
        DataType::Int8 => i128::from(keys.as_primitive::<Int8Type>().value(row)),
        DataType::Int16 => i128::from(keys.as_primitive::<Int16Type>().value(row)),
        DataType::Int32 => i128::from(keys.as_primitive::<Int32Type>().value(row)),
        DataType::Int64 => i128::from(keys.as_primitive::<Int64Type>().value(row)),
        DataType::UInt8 => i128::from(keys.as_primitive::<UInt8Type>().value(row)),
        DataType::UInt16 => i128::from(keys.as_primitive::<UInt16Type>().value(row)),
        DataType::UInt32 => i128::from(keys.as_primitive::<UInt32Type>().value(row)),
        DataType::UInt64 => i128::from(keys.as_primitive::<UInt64Type>().value(row)),
        other => return Err(format!("dictionary keys of type {other}")),
    };
    usize::try_from(key).map_err(|_| format!("dictionary key {key}"))
}

fn float(f: f64) -> PyValue {
    if f.is_finite() {
        PyValue::Float(f)
    } else {
        PyValue::Null
    }
}

/// Bytes as UTF-8 text, else PostgreSQL's bytea text (`bytes_text`).
fn bytes(value: &[u8]) -> PyValue {
    if let Ok(text) = std::str::from_utf8(value) {
        PyValue::Str(text.to_string())
    } else {
        let mut text = String::with_capacity(2 + value.len() * 2);
        text.push_str("\\x");
        for byte in value {
            let _ = write!(text, "{byte:02x}");
        }
        PyValue::Str(text)
    }
}

fn decimal(unscaled: i128, scale: i8) -> PyValue {
    let digits = unscaled.unsigned_abs().to_string();
    PyValue::Decimal(mage_singer::pyvalue::decimal_string(
        unscaled < 0,
        &digits,
        -i64::from(scale),
    ))
}

fn unit_nanos(unit: TimeUnit) -> i128 {
    match unit {
        TimeUnit::Second => 1_000_000_000,
        TimeUnit::Millisecond => 1_000_000,
        TimeUnit::Microsecond => 1_000,
        TimeUnit::Nanosecond => 1,
    }
}

fn from_nanos(nanos: i128) -> Result<NaiveDateTime, String> {
    let seconds = nanos.div_euclid(1_000_000_000);
    let rest = u32::try_from(nanos.rem_euclid(1_000_000_000).max(0)).unwrap_or(u32::MAX);
    i64::try_from(seconds)
        .ok()
        .and_then(|s| DateTime::<Utc>::from_timestamp(s, rest))
        .map(|t| t.naive_utc())
        .ok_or_else(|| format!("date-time {nanos} ns from 1970 is out of range"))
}

/// `datetime.isoformat()`, or pandas' `Timestamp.isoformat()` for nanosecond values, with
/// the zone's offset when there is one.
pub fn isoformat(time: &NaiveDateTime, nanoseconds: bool, offset: Option<i32>) -> String {
    let mut text = time.format("%Y-%m-%dT%H:%M:%S").to_string();
    let nanos = time.nanosecond() % 1_000_000_000;
    let micros = nanos / 1000;
    let rest = nanos % 1000;
    if micros > 0 {
        let _ = write!(text, ".{micros:06}");
        if nanoseconds && rest > 0 {
            let _ = write!(text, "{rest:03}");
        }
    } else if nanoseconds && rest > 0 {
        let _ = write!(text, ".{rest:09}");
    }
    if let Some(offset) = offset {
        text.push_str(&utc_offset(offset));
    }
    text
}

/// Python's `+HH:MM` (with `:SS` when the offset has seconds).
fn utc_offset(seconds: i32) -> String {
    let sign = if seconds < 0 { '-' } else { '+' };
    let seconds = seconds.unsigned_abs();
    let (hours, minutes, rest) = (seconds / 3600, seconds / 60 % 60, seconds % 60);
    if rest > 0 {
        format!("{sign}{hours:02}:{minutes:02}:{rest:02}")
    } else {
        format!("{sign}{hours:02}:{minutes:02}")
    }
}

/// `datetime.time.isoformat()`: microseconds at most, as pyarrow converted them.
fn time(nanos: i128) -> Result<PyValue, String> {
    let seconds = u32::try_from(nanos.div_euclid(1_000_000_000))
        .map_err(|_| format!("time {nanos} ns is out of range"))?;
    let micros = u32::try_from((nanos.rem_euclid(1_000_000_000) / 1000).max(0)).unwrap_or(u32::MAX);
    let time = NaiveTime::from_num_seconds_from_midnight_opt(seconds, micros * 1000)
        .ok_or_else(|| format!("time {nanos} ns is out of range"))?;
    let mut text = time.format("%H:%M:%S").to_string();
    if micros > 0 {
        let _ = write!(text, ".{micros:06}");
    }
    Ok(PyValue::Str(text))
}

/// MageML's `timedelta_text`: `[-]H:MM:SS[.ffffff]` in total hours.
pub fn timedelta_text(micros: i128) -> String {
    let sign = if micros < 0 { "-" } else { "" };
    let micros = micros.unsigned_abs();
    let (seconds, fraction) = (micros / 1_000_000, micros % 1_000_000);
    let (minutes, seconds) = (seconds / 60, seconds % 60);
    let (hours, minutes) = (minutes / 60, minutes % 60);
    let text = format!("{sign}{hours}:{minutes:02}:{seconds:02}");
    if fraction > 0 {
        format!("{text}.{fraction:06}")
    } else {
        text
    }
}

/// pandas' `Timedelta.isoformat()`: `P<d>DT<h>H<m>M<s>[.fff...]S`, from floored components.
pub fn timedelta_isoformat(nanos: i128) -> String {
    const DAY: i128 = 86_400_000_000_000;
    let days = nanos.div_euclid(DAY);
    let rest = nanos.rem_euclid(DAY);
    let hours = rest / 3_600_000_000_000;
    let minutes = rest / 60_000_000_000 % 60;
    let seconds = rest / 1_000_000_000 % 60;
    let fraction = rest % 1_000_000_000;
    let mut text = format!("{seconds}.{fraction:09}");
    while text.ends_with('0') {
        text.pop();
    }
    if text.ends_with('.') {
        text.pop();
    }
    format!("P{days}DT{hours}H{minutes}M{text}S")
}
