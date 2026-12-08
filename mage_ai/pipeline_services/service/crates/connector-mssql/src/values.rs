//! SQL Server's values as records hold them, as the engine's other SQL sources write
//! Python's: integers and booleans as themselves, `float` and `real` as Python floats,
//! `decimal`, `numeric` and `money` exact with their scale's digits (pyodbc's Decimal),
//! text as it is (`char` padded), `uniqueidentifier` in capitals (pyodbc's text), dates and
//! times as `isoformat()` (microseconds; `datetimeoffset` with its offset), bytes as `\x`
//! and hex (as the PostgreSQL source).
//!
//! Different on purpose: the Python source wrote date-times two ways (`2024-01-02
//! 03:04:05.123` with a fraction, `2024-01-02T03:04:05.000` without) and dropped a
//! `datetimeoffset`'s offset; here every one is `isoformat()`. Bytes were raw characters
//! when they decoded as UTF-8 and hex otherwise; here always hex.
//!
//! `money` is exact, as pyodbc's Decimal was: the source selects it as DECIMAL(19, 4), since
//! tiberius reads money as a float (922337203685477.5807 was 922337203685477.6, I-801).
//!
//! As SQL Server shows it: a `datetime` (1/300 s ticks) to the millisecond, `.003`,
//! `.007`, `.997` (the ODBC driver's values), not its ticks' `.003333`.

use chrono::{NaiveDate, NaiveDateTime, NaiveTime, Timelike};
use mage_singer::PyValue;
use std::fmt::Write as _;
use tiberius::{ColumnData, ColumnType, FromSql};

/// A number's text with `scale` digits after the point.
fn scaled(value: i128, scale: u8) -> String {
    let negative = value < 0;
    let digits = value.unsigned_abs().to_string();
    let scale = usize::from(scale);
    let text = if scale == 0 {
        digits
    } else if digits.len() > scale {
        format!(
            "{}.{}",
            &digits[..digits.len() - scale],
            &digits[digits.len() - scale..]
        )
    } else {
        format!("0.{}{digits}", "0".repeat(scale - digits.len()))
    };
    if negative { format!("-{text}") } else { text }
}

/// `datetime.isoformat()`'s fraction: six digits, none when zero.
fn fraction(nanos: u32) -> String {
    let micros = nanos / 1000;
    if micros == 0 {
        String::new()
    } else {
        format!(".{micros:06}")
    }
}

fn time_text(time: NaiveTime) -> String {
    format!("{}{}", time.format("%H:%M:%S"), fraction(time.nanosecond()))
}

fn datetime_text(at: &NaiveDateTime) -> String {
    format!("{}T{}", at.date().format("%Y-%m-%d"), time_text(at.time()))
}

/// A `datetime` as SQL Server shows it: its 1/300 s ticks rounded to the millisecond
/// (tick 1 is .003, tick 2 .007, tick 299 .997).
pub(crate) fn datetime_milliseconds(at: NaiveDateTime) -> NaiveDateTime {
    let nanos = at.nanosecond();
    let millis = (nanos + 500_000) / 1_000_000;
    let base = at - chrono::Duration::nanoseconds(i64::from(nanos));
    base + chrono::Duration::milliseconds(i64::from(millis))
}

/// Whether a TDS time (`increments` of 10^-scale seconds) is a whole day or more.
pub(crate) fn end_of_day(increments: u64, scale: u8) -> bool {
    increments >= 86_400 * 10u64.pow(u32::from(scale.min(7)))
}

fn hex(bytes: &[u8]) -> String {
    let mut out = String::with_capacity(2 + bytes.len() * 2);
    out.push_str("\\x");
    for b in bytes {
        let _ = write!(out, "{b:02x}");
    }
    out
}

/// A cell's value; an error names what cannot be read.
pub fn value(kind: ColumnType, data: &ColumnData<'_>) -> Result<PyValue, String> {
    let fail = |e: tiberius::error::Error| e.to_string();
    // tiberius reads dates and times from a `'static` cell: theirs are copied.
    let timed: ColumnData<'static> = match data {
        ColumnData::Date(v) => ColumnData::Date(*v),
        ColumnData::Time(v) => ColumnData::Time(*v),
        ColumnData::DateTime(v) => ColumnData::DateTime(*v),
        ColumnData::SmallDateTime(v) => ColumnData::SmallDateTime(*v),
        ColumnData::DateTime2(v) => ColumnData::DateTime2(*v),
        ColumnData::DateTimeOffset(v) => ColumnData::DateTimeOffset(*v),
        _ => ColumnData::Bit(None),
    };
    let data_timed = &timed;
    Ok(match data {
        ColumnData::U8(v) => v.map_or(PyValue::Null, |n| PyValue::Int(n.to_string())),
        ColumnData::I16(v) => v.map_or(PyValue::Null, |n| PyValue::Int(n.to_string())),
        ColumnData::I32(v) => v.map_or(PyValue::Null, |n| PyValue::Int(n.to_string())),
        ColumnData::I64(v) => v.map_or(PyValue::Null, |n| PyValue::Int(n.to_string())),
        ColumnData::Bit(v) => v.map_or(PyValue::Null, PyValue::Bool),
        ColumnData::F32(v) => v.map_or(PyValue::Null, |f| PyValue::Float(f64::from(f))),
        ColumnData::F64(v) => match v {
            None => PyValue::Null,
            // money and smallmoney read as a float (a query that does not select them as
            // DECIMAL(19, 4), as the source does): four decimals, exact up to 2**53
            // ten-thousandths.
            Some(f) if matches!(kind, ColumnType::Money | ColumnType::Money4) => {
                PyValue::Decimal(scaled(mage_num::f64_to_i128((f * 10_000.0).round()), 4))
            }
            Some(f) => PyValue::Float(*f),
        },
        ColumnData::Numeric(v) => v.map_or(PyValue::Null, |n| {
            PyValue::Decimal(scaled(n.value(), n.scale()))
        }),
        ColumnData::String(v) => v
            .as_ref()
            .map_or(PyValue::Null, |s| PyValue::Str(s.to_string())),
        ColumnData::Guid(v) => v.map_or(PyValue::Null, |g| {
            PyValue::Str(g.to_string().to_uppercase())
        }),
        ColumnData::Binary(v) => v.as_ref().map_or(PyValue::Null, |b| PyValue::Str(hex(b))),
        ColumnData::Xml(v) => v
            .as_ref()
            .map_or(PyValue::Null, |x| PyValue::Str(x.to_string())),
        ColumnData::Date(_) => NaiveDate::from_sql(data_timed)
            .map_err(fail)?
            .map_or(PyValue::Null, |d| {
                PyValue::Str(d.format("%Y-%m-%d").to_string())
            }),
        // A day's end, as Babelfish stores TIME(7) '23:59:59.9999999' (PostgreSQL rounds
        // it to 24:00:00): written as such, where chrono's time wrapped it to 00:00:00.
        ColumnData::Time(Some(t)) if end_of_day(t.increments(), t.scale()) => {
            PyValue::Str("24:00:00".into())
        }
        ColumnData::Time(_) => NaiveTime::from_sql(data_timed)
            .map_err(fail)?
            .map_or(PyValue::Null, |t| PyValue::Str(time_text(t))),
        ColumnData::DateTime(_) => NaiveDateTime::from_sql(data_timed)
            .map_err(fail)?
            .map_or(PyValue::Null, |at| {
                PyValue::Str(datetime_text(&datetime_milliseconds(at)))
            }),
        ColumnData::SmallDateTime(_) | ColumnData::DateTime2(_) => {
            NaiveDateTime::from_sql(data_timed)
                .map_err(fail)?
                .map_or(PyValue::Null, |at| PyValue::Str(datetime_text(&at)))
        }
        ColumnData::DateTimeOffset(_) => {
            chrono::DateTime::<chrono::FixedOffset>::from_sql(data_timed)
                .map_err(fail)?
                .map_or(PyValue::Null, |at| {
                    let offset = at.offset().local_minus_utc();
                    let sign = if offset < 0 { '-' } else { '+' };
                    let offset = offset.unsigned_abs();
                    PyValue::Str(format!(
                        "{}{sign}{:02}:{:02}",
                        datetime_text(&at.naive_local()),
                        offset / 3600,
                        offset % 3600 / 60
                    ))
                })
        }
    })
}

#[cfg(test)]
pub(crate) fn scaled_text(value: i128, scale: u8) -> String {
    scaled(value, scale)
}
