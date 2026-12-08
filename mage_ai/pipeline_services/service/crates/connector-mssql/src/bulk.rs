//! Rows sent by TDS bulk load (`INSERT BULK`): each value converted to its column's own
//! type, as the table has it (a table the destination made, or one made before it with
//! other types). Bulk load takes a value only in its column's exact type, so a table with
//! a type not handled here is written by INSERT statements instead.

use chrono::{DateTime, FixedOffset, NaiveDate, NaiveDateTime, NaiveTime, TimeZone, Utc};
use mage_singer::PyValue;
use mage_singer::pyvalue::float_str;
use tiberius::numeric::Numeric;
use tiberius::time::{Date, DateTime2, DateTimeOffset, Time};
use tiberius::{ColumnData, Uuid};

/// How a column's values are sent.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Kind {
    BigInt,
    Int,
    SmallInt,
    TinyInt,
    Bit,
    Float,
    Real,
    /// decimal and numeric: their precision and scale.
    Numeric(u8, u8),
    Text,
    /// Date-times and times: their fractional digits (tiberius' own conversions send seven
    /// whatever the column has, which a column of six read ten times too large).
    DateTimeOffset(u8),
    DateTime2(u8),
    Date,
    Time(u8),
    Guid,
}

/// A column of the table, in the table's order.
#[derive(Debug, Clone)]
pub struct TableColumn {
    pub name: String,
    /// None: a type bulk load is not used for here.
    pub kind: Option<Kind>,
    /// Identity and computed columns: the server fills them, bulk load leaves them out.
    pub filled_by_server: bool,
    /// The table's identity column, which `keep_identity` lets a stream write.
    pub identity: bool,
}

/// A SQL Server type's kind (`sys.types` name, precision, scale).
pub fn kind_of(type_name: &str, precision: u8, scale: u8) -> Option<Kind> {
    Some(match type_name.to_lowercase().as_str() {
        "bigint" => Kind::BigInt,
        "int" => Kind::Int,
        "smallint" => Kind::SmallInt,
        "tinyint" => Kind::TinyInt,
        "bit" => Kind::Bit,
        "float" => Kind::Float,
        "real" => Kind::Real,
        "decimal" | "numeric" => Kind::Numeric(precision, scale),
        "char" | "varchar" | "nchar" | "nvarchar" | "sysname" => Kind::Text,
        "datetimeoffset" => Kind::DateTimeOffset(scale.min(7)),
        "datetime2" => Kind::DateTime2(scale.min(7)),
        "date" => Kind::Date,
        "time" => Kind::Time(scale.min(7)),
        "uniqueidentifier" => Kind::Guid,
        _ => return None,
    })
}

/// A null of the kind.
pub fn null(kind: Kind) -> ColumnData<'static> {
    match kind {
        Kind::BigInt => ColumnData::I64(None),
        Kind::Int => ColumnData::I32(None),
        Kind::SmallInt => ColumnData::I16(None),
        Kind::TinyInt => ColumnData::U8(None),
        Kind::Bit => ColumnData::Bit(None),
        Kind::Float => ColumnData::F64(None),
        Kind::Real => ColumnData::F32(None),
        Kind::Numeric(..) => ColumnData::Numeric(None),
        Kind::Text => ColumnData::String(None),
        Kind::DateTimeOffset(_) => ColumnData::DateTimeOffset(None),
        Kind::DateTime2(_) => ColumnData::DateTime2(None),
        Kind::Date => ColumnData::Date(None),
        Kind::Time(_) => ColumnData::Time(None),
        Kind::Guid => ColumnData::Guid(None),
    }
}

/// A value's number text (`1`, `-2.5`, `1e-07`).
fn number_text(value: &PyValue) -> Option<String> {
    match value {
        PyValue::Int(d) | PyValue::Decimal(d) => Some(d.clone()),
        PyValue::Float(f) if f.is_finite() => Some(float_str(*f)),
        PyValue::Bool(b) => Some(if *b { "1" } else { "0" }.into()),
        PyValue::Str(s) => {
            let t = s.trim();
            t.parse::<f64>()
                .ok()
                .filter(|f| f.is_finite())
                .map(|_| t.to_string())
        }
        _ => None,
    }
}

/// An integer, when the value is one (`2.0` is 2).
fn integer(value: &PyValue) -> Option<i128> {
    let text = number_text(value)?;
    if let Ok(n) = text.parse::<i128>() {
        return Some(n);
    }
    let f = text.parse::<f64>().ok()?;
    (f.fract() == 0.0 && f.abs() < 1e38).then_some(mage_num::f64_to_i128(f))
}

/// A number scaled to `scale` digits after the point, rounded half away from zero.
pub fn scaled(text: &str, scale: u8) -> Option<i128> {
    let text = text.trim();
    if text.contains(['e', 'E']) {
        let f = text.parse::<f64>().ok()?;
        return scaled(&format!("{f:.*}", usize::from(scale) + 1), scale);
    }
    let (negative, digits) = match text.strip_prefix('-') {
        Some(rest) => (true, rest),
        None => (false, text.strip_prefix('+').unwrap_or(text)),
    };
    let (whole, fraction) = digits.split_once('.').unwrap_or((digits, ""));
    if whole.is_empty() && fraction.is_empty()
        || !whole.bytes().all(|b| b.is_ascii_digit())
        || !fraction.bytes().all(|b| b.is_ascii_digit())
    {
        return None;
    }
    let scale = usize::from(scale);
    let mut kept: String = fraction.chars().take(scale).collect();
    while kept.len() < scale {
        kept.push('0');
    }
    let mut n: i128 = format!("{}{kept}", if whole.is_empty() { "0" } else { whole })
        .parse()
        .ok()?;
    if fraction.as_bytes().get(scale).is_some_and(|d| *d >= b'5') {
        n += 1;
    }
    Some(if negative { -n } else { n })
}

/// ISO 8601 text as a moment: with its offset, else read as UTC.
pub fn moment(text: &str) -> Option<DateTime<FixedOffset>> {
    let text = text.trim();
    if let Ok(at) = DateTime::parse_from_rfc3339(text) {
        return Some(at);
    }
    let spaced = text.replacen(' ', "T", 1);
    if let Ok(at) = DateTime::parse_from_rfc3339(&spaced) {
        return Some(at);
    }
    for format in ["%Y-%m-%dT%H:%M:%S%.f%:z", "%Y-%m-%dT%H:%M:%S%.f%z"] {
        if let Ok(at) = DateTime::parse_from_str(&spaced, format) {
            return Some(at);
        }
    }
    let naive = NaiveDateTime::parse_from_str(&spaced, "%Y-%m-%dT%H:%M:%S%.f")
        .or_else(|_| NaiveDateTime::parse_from_str(&spaced, "%Y-%m-%dT%H:%M"))
        .ok()
        .or_else(|| {
            NaiveDate::parse_from_str(text, "%Y-%m-%d")
                .ok()
                .and_then(|d| d.and_hms_opt(0, 0, 0))
        })?;
    Some(Utc.from_utc_datetime(&naive).fixed_offset())
}

fn text_of(value: &PyValue) -> String {
    match value {
        PyValue::Str(s) => s.clone(),
        PyValue::Dict(_) | PyValue::List(_) => value.dumps(),
        other => other.py_str_any(),
    }
}

/// A date as TDS counts it: days since 0001-01-01.
fn tds_date(date: NaiveDate) -> Result<Date, String> {
    let first = NaiveDate::from_ymd_opt(1, 1, 1).expect("a date");
    u32::try_from((date - first).num_days())
        .map(Date::new)
        .map_err(|_| format!("{date} is before year 1"))
}

/// A time of day in increments of the column's fractional digits.
fn tds_time(time: NaiveTime, scale: u8) -> Time {
    use chrono::Timelike;
    let nanos = u64::from(time.num_seconds_from_midnight()) * 1_000_000_000
        + u64::from(time.nanosecond().min(999_999_999));
    Time::new(nanos / 10u64.pow(9 - u32::from(scale)), scale)
}

/// A value as its column's type; an error says why it is not one.
pub fn data(kind: Kind, value: Option<&PyValue>) -> Result<ColumnData<'static>, String> {
    let Some(value) = value.filter(|v| !v.is_null()) else {
        return Ok(null(kind));
    };
    let not = |what: &str| format!("{} is not {what}", text_of(value));
    let int_in = |low: i128, high: i128, what: &str| {
        integer(value)
            .filter(|n| (low..=high).contains(n))
            .ok_or_else(|| not(what))
    };
    Ok(match kind {
        Kind::BigInt => ColumnData::I64(Some(
            i64::try_from(int_in(
                i128::from(i64::MIN),
                i128::from(i64::MAX),
                "a bigint",
            )?)
            .unwrap_or(
                if (int_in(i128::from(i64::MIN), i128::from(i64::MAX), "a bigint")?) < 0 {
                    i64::MIN
                } else {
                    i64::MAX
                },
            ),
        )),
        Kind::Int => ColumnData::I32(Some(
            i32::try_from(int_in(
                i128::from(i32::MIN),
                i128::from(i32::MAX),
                "an int",
            )?)
            .unwrap_or(
                if (int_in(i128::from(i32::MIN), i128::from(i32::MAX), "an int")?) < 0 {
                    i32::MIN
                } else {
                    i32::MAX
                },
            ),
        )),
        Kind::SmallInt => ColumnData::I16(Some(
            i16::try_from(int_in(
                i128::from(i16::MIN),
                i128::from(i16::MAX),
                "a smallint",
            )?)
            .unwrap_or(
                if (int_in(i128::from(i16::MIN), i128::from(i16::MAX), "a smallint")?) < 0 {
                    i16::MIN
                } else {
                    i16::MAX
                },
            ),
        )),
        Kind::TinyInt => ColumnData::U8(Some(
            u8::try_from((int_in(0, 255, "a tinyint")?).max(0)).unwrap_or(u8::MAX),
        )),
        Kind::Bit => ColumnData::Bit(Some(match value {
            PyValue::Bool(b) => *b,
            PyValue::Str(s) => match s.trim().to_lowercase().as_str() {
                "true" | "1" => true,
                "false" | "0" => false,
                _ => return Err(not("a bit")),
            },
            other => match integer(other) {
                Some(0) => false,
                Some(1) => true,
                _ => return Err(not("a bit")),
            },
        })),
        Kind::Float | Kind::Real => {
            let f: f64 = number_text(value)
                .and_then(|t| t.parse().ok())
                .ok_or_else(|| not("a number SQL Server holds"))?;
            if kind == Kind::Real {
                ColumnData::F32(Some(mage_num::f64_to_f32(f)))
            } else {
                ColumnData::F64(Some(f))
            }
        }
        Kind::Numeric(precision, scale) => {
            let n = number_text(value)
                .and_then(|t| scaled(&t, scale))
                .ok_or_else(|| not("a number SQL Server holds"))?;
            if n.unsigned_abs().to_string().len() > usize::from(precision) {
                return Err(format!(
                    "{} has more digits than decimal({precision}, {scale}) holds",
                    text_of(value)
                ));
            }
            ColumnData::Numeric(Some(Numeric::new_with_scale(n, scale)))
        }
        Kind::Text => ColumnData::String(Some(text_of(value).into())),
        Kind::DateTimeOffset(scale) => {
            let at = moment(&text_of(value)).ok_or_else(|| not("a date-time"))?;
            let utc = at.naive_utc();
            ColumnData::DateTimeOffset(Some(DateTimeOffset::new(
                DateTime2::new(tds_date(utc.date())?, tds_time(utc.time(), scale)),
                i16::try_from(at.offset().local_minus_utc() / 60).unwrap_or(
                    if (at.offset().local_minus_utc() / 60) < 0 {
                        i16::MIN
                    } else {
                        i16::MAX
                    },
                ),
            )))
        }
        Kind::DateTime2(scale) => {
            let at = moment(&text_of(value))
                .ok_or_else(|| not("a date-time"))?
                .naive_local();
            ColumnData::DateTime2(Some(DateTime2::new(
                tds_date(at.date())?,
                tds_time(at.time(), scale),
            )))
        }
        Kind::Date => ColumnData::Date(Some(tds_date(
            moment(&text_of(value))
                .ok_or_else(|| not("a date"))?
                .date_naive(),
        )?)),
        Kind::Time(scale) => ColumnData::Time(Some(tds_time(
            NaiveTime::parse_from_str(text_of(value).trim(), "%H:%M:%S%.f")
                .map_err(|_| not("a time"))?,
            scale,
        ))),
        Kind::Guid => ColumnData::Guid(Some(
            Uuid::parse_str(text_of(value).trim()).map_err(|_| not("a uniqueidentifier"))?,
        )),
    })
}
