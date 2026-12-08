//! MySQL's text-protocol value, read as the Python source reads it: mysql-connector converts
//! each column by its type, flags and character set, and `encode_complex` writes dates and
//! times as `isoformat()`, TIME as total hours, sets as their sorted members, and bytes as
//! UTF-8 text or `\x` hex. The session's time zone must be `+00:00`, as the Python
//! connection sets it.
//!
//! Kept from mysql-connector: a date or datetime Python cannot hold (`0000-00-00`, a zero
//! month or day, `2023-02-29` under `ALLOW_INVALID_DATES`) is null; BIT is an unsigned
//! integer of its big-endian bytes; YEAR and the integer types are integers; FLOAT and DOUBLE
//! are Python floats; DECIMAL is `str(Decimal)`; JSON is its text (an object column parses
//! it); text of the binary character set is bytes.

use crate::pgtext::decimal_str;
use crate::{PyValue, SingerError};
use std::fmt::Write as _;

/// MySQL's binary character set: its strings are bytes.
pub const BINARY_CHARSET: u16 = 63;
const SET_FLAG: u16 = 2048;

/// How mysql-connector converts a column.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Caster {
    Integer,
    Bit,
    Decimal,
    Float,
    Date,
    DateTime,
    Time,
    /// SET: its members, sorted, as Python's `set` gives them to `encode_complex`.
    Set,
    Text,
    /// Bytes: UTF-8 text when they are, `\x` hex otherwise.
    Binary,
    Null,
}

/// The caster of a column from its type code, flags and character set.
pub fn caster(column_type: u8, flags: u16, charset: u16) -> Caster {
    match column_type {
        // TINY, SHORT, LONG, LONGLONG, INT24, YEAR
        1 | 2 | 3 | 8 | 9 | 13 => Caster::Integer,
        16 => Caster::Bit,
        // DECIMAL, NEWDECIMAL
        0 | 246 => Caster::Decimal,
        // FLOAT, DOUBLE
        4 | 5 => Caster::Float,
        // DATE, NEWDATE
        10 | 14 => Caster::Date,
        // TIMESTAMP, DATETIME and their fractional forms
        7 | 12 | 17 | 18 => Caster::DateTime,
        11 | 19 => Caster::Time,
        6 => Caster::Null,
        245 => Caster::Text,
        _ if flags & SET_FLAG != 0 || column_type == 248 => Caster::Set,
        _ if charset == BINARY_CHARSET => Caster::Binary,
        _ => Caster::Text,
    }
}

fn refuse(bytes: &[u8], why: &str) -> SingerError {
    SingerError::Invalid(format!("{:?}: {why}", String::from_utf8_lossy(bytes)))
}

fn text(bytes: &[u8]) -> Result<&str, SingerError> {
    std::str::from_utf8(bytes).map_err(|_| refuse(bytes, "not UTF-8"))
}

/// A value of a column from its text-protocol bytes (never NULL: that is no bytes at all).
pub fn decode(caster: Caster, bytes: &[u8]) -> Result<PyValue, SingerError> {
    Ok(match caster {
        Caster::Integer => {
            let value: i128 = text(bytes)?
                .parse()
                .map_err(|_| refuse(bytes, "not an integer"))?;
            PyValue::Int(value.to_string())
        }
        Caster::Bit => {
            if bytes.len() > 8 {
                return Err(refuse(bytes, "a BIT longer than 64 bits"));
            }
            let value = bytes.iter().fold(0u64, |n, b| (n << 8) | u64::from(*b));
            PyValue::Int(value.to_string())
        }
        Caster::Decimal => PyValue::Decimal(decimal_str(text(bytes)?)?),
        Caster::Float => PyValue::Float(
            text(bytes)?
                .parse::<f64>()
                .map_err(|_| refuse(bytes, "not a number"))?,
        ),
        Caster::Date => date(text(bytes)?).map_or(PyValue::Null, PyValue::Str),
        Caster::DateTime => datetime(text(bytes)?).map_or(PyValue::Null, PyValue::Str),
        Caster::Time => {
            PyValue::Str(time(text(bytes)?).ok_or_else(|| refuse(bytes, "not a TIME"))?)
        }
        Caster::Set => {
            let mut members: Vec<&str> = text(bytes)?.split(',').collect();
            members.sort_unstable();
            members.dedup();
            PyValue::Str(members.join(","))
        }
        Caster::Text => PyValue::Str(text(bytes)?.to_string()),
        Caster::Binary => PyValue::Str(if let Ok(text) = std::str::from_utf8(bytes) {
            text.to_string()
        } else {
            let mut out = String::with_capacity(2 + bytes.len() * 2);
            out.push_str("\\x");
            for b in bytes {
                let _ = write!(out, "{b:02x}");
            }
            out
        }),
        Caster::Null => PyValue::Null,
    })
}

fn number(text: &str) -> Option<u32> {
    if text.is_empty() || !text.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    text.parse().ok()
}

fn days_in_month(year: u32, month: u32) -> u32 {
    match month {
        4 | 6 | 9 | 11 => 30,
        2 if (year.is_multiple_of(4) && !year.is_multiple_of(100)) || year.is_multiple_of(400) => {
            29
        }
        2 => 28,
        _ => 31,
    }
}

/// `YYYY-MM-DD` when Python's date holds it.
fn date(text: &str) -> Option<String> {
    let mut parts = text.splitn(3, '-');
    let (year, month, day) = (
        number(parts.next()?)?,
        number(parts.next()?)?,
        number(parts.next()?)?,
    );
    let valid = (1..=9999).contains(&year)
        && (1..=12).contains(&month)
        && day >= 1
        && day <= days_in_month(year, month);
    valid.then(|| format!("{year:04}-{month:02}-{day:02}"))
}

/// Microseconds of a fraction of a second: up to six digits.
fn micros(fraction: &str) -> Option<u32> {
    if fraction.len() > 6 {
        return None;
    }
    number(&format!("{fraction:0<6}"))
}

/// `YYYY-MM-DD HH:MM:SS[.f]` as `datetime.isoformat()`, when Python's datetime holds it.
fn datetime(text: &str) -> Option<String> {
    let (day, clock) = text.split_once(' ')?;
    let day = date(day)?;
    let (whole, fraction) = clock.split_once('.').unwrap_or((clock, ""));
    let mut parts = whole.splitn(3, ':');
    let (hours, minutes, seconds) = (
        number(parts.next()?)?,
        number(parts.next()?)?,
        number(parts.next()?)?,
    );
    let fraction = if fraction.is_empty() {
        0
    } else {
        micros(fraction)?
    };
    if hours > 23 || minutes > 59 || seconds > 59 {
        return None;
    }
    let mut out = format!("{day}T{hours:02}:{minutes:02}:{seconds:02}");
    if fraction != 0 {
        let _ = write!(out, ".{fraction:06}");
    }
    Some(out)
}

/// TIME (`[-]H:MM:SS[.f]`, up to 838 hours) as a timedelta that `timedelta_text` writes:
/// `[-]H:MM:SS[.ffffff]` in total hours.
fn time(text: &str) -> Option<String> {
    let (negative, rest) = match text.strip_prefix('-') {
        Some(rest) => (true, rest),
        None => (false, text),
    };
    let (whole, fraction) = rest.split_once('.').unwrap_or((rest, ""));
    let mut parts = whole.splitn(3, ':');
    let (hours, minutes, seconds) = (
        u64::from(number(parts.next()?)?),
        u64::from(number(parts.next()?)?),
        u64::from(number(parts.next()?)?),
    );
    let fraction = if fraction.is_empty() {
        0
    } else {
        u64::from(micros(fraction)?)
    };
    let total = ((hours * 60 + minutes) * 60 + seconds) * 1_000_000 + fraction;
    let sign = if negative && total != 0 { "-" } else { "" };
    let (seconds, fraction) = (total / 1_000_000, total % 1_000_000);
    let mut out = format!(
        "{sign}{}:{:02}:{:02}",
        seconds / 3600,
        seconds / 60 % 60,
        seconds % 60
    );
    if fraction != 0 {
        let _ = write!(out, ".{fraction:06}");
    }
    Some(out)
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Every value of the fixture MySQL gave (`scripts/singer/golden.py`), decoded as the
    /// Python source wrote it.
    #[test]
    fn values_match_the_python_source() {
        let path = concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/tests/golden/mysql_values.json"
        );
        let cells: serde_json::Value =
            serde_json::from_str(&std::fs::read_to_string(path).unwrap()).unwrap();
        let mut checked = 0;
        for cell in cells.as_array().unwrap() {
            let column = cell["column"].as_str().unwrap();
            let Some(raw) = cell["raw"].as_str() else {
                continue;
            };
            let bytes: Vec<u8> = (0..raw.len())
                .step_by(2)
                .map(|i| u8::from_str_radix(&raw[i..i + 2], 16).unwrap())
                .collect();
            let charset = if cell["binary"].as_bool().unwrap() {
                BINARY_CHARSET
            } else {
                255
            };
            let caster = caster(
                u8::try_from(cell["type"].as_u64().unwrap()).unwrap_or(u8::MAX),
                u16::try_from(cell["flags"].as_u64().unwrap()).unwrap_or(u16::MAX),
                charset,
            );
            let decoded = decode(caster, &bytes);
            match cell.get("value").and_then(|v| v.as_str()) {
                Some(expected) => {
                    let mut ours = String::new();
                    decoded
                        .unwrap_or_else(|e| panic!("{column} {raw}: {e}"))
                        .simplejson_into(&mut ours);
                    assert_eq!(ours, expected, "{column} {raw} ({caster:?})");
                }
                None => assert!(decoded.is_err(), "{column} {raw}"),
            }
            checked += 1;
        }
        assert!(checked > 80, "{checked}");
    }

    #[test]
    fn odd_times_and_dates() {
        assert_eq!(time("-00:00:00").unwrap(), "0:00:00");
        assert_eq!(time("100:00:00.5").unwrap(), "100:00:00.500000");
        assert!(time("1:2").is_none());
        assert!(date("2024-13-01").is_none());
        assert!(datetime("2024-01-01 24:00:00").is_none());
        assert!(datetime("2024-01-01T00:00:00").is_none());
        assert_eq!(
            decode(Caster::Binary, &[0, 0xff]).unwrap(),
            PyValue::Str("\\x00ff".into())
        );
        assert!(decode(Caster::Bit, &[1; 9]).is_err());
        assert!(decode(Caster::Integer, b"1.5").is_err());
    }
}
