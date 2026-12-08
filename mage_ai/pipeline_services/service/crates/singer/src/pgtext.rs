//! PostgreSQL's text output of a value, read as the Python source reads it: psycopg2 casts
//! each column by its type OID (its `string_types`, with `register_uuid`), and
//! `encode_complex` writes dates and times as `isoformat()`, intervals as total hours, bytes
//! as `\x` hex. The session must use `DateStyle=ISO`, `IntervalStyle=postgres` and
//! `bytea_output=hex`.
//!
//! Kept from psycopg2: `infinity` dates and timestamps as their extremes (but refused inside
//! arrays), BC dates and years past 9999 refused, an interval's year as 365 days and month
//! as 30, NaN and infinite numbers as null in the message, the elements of an array cast as
//! its element type, arrays of other types as their text. Not kept: psycopg2 read a time of
//! `24:00:00` as midnight, the day's start; here it stays `24:00:00` (I-802).
//! Different on purpose: a range (`int4range`, `daterange`, ...), which psycopg2 reads as an
//! object the Python source cannot write (its sync fails), is written as its text.

use crate::{PyValue, SingerError};
use std::fmt::Write as _;

/// How psycopg2 casts a column of a type.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Caster {
    Integer,
    Float,
    Decimal,
    Boolean,
    Date,
    Time,
    DateTime,
    DateTimeTz,
    Interval,
    Binary,
    Uuid,
    Json,
    /// The text as it is: text types, enums, network types, money, geometry, ranges.
    Text,
}

/// A column's caster: a scalar, or an array of one.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ColumnCaster {
    pub element: Caster,
    pub array: bool,
}

/// psycopg2's caster for a type OID (`psycopg2.extensions.string_types`).
pub fn caster(oid: u32) -> ColumnCaster {
    let scalar = |element| ColumnCaster {
        element,
        array: false,
    };
    let array = |element| ColumnCaster {
        element,
        array: true,
    };
    match oid {
        20 | 21 | 23 | 26 => scalar(Caster::Integer),
        700 | 701 => scalar(Caster::Float),
        1700 => scalar(Caster::Decimal),
        16 => scalar(Caster::Boolean),
        1082 => scalar(Caster::Date),
        1083 | 1266 => scalar(Caster::Time),
        1114 => scalar(Caster::DateTime),
        1184 => scalar(Caster::DateTimeTz),
        704 | 1186 => scalar(Caster::Interval),
        17 => scalar(Caster::Binary),
        2950 => scalar(Caster::Uuid),
        114 | 3802 => scalar(Caster::Json),
        1005 | 1006 | 1007 | 1013 | 1016 | 1028 => array(Caster::Integer),
        1021 | 1022 => array(Caster::Float),
        1231 => array(Caster::Decimal),
        1000 => array(Caster::Boolean),
        1182 => array(Caster::Date),
        1183 | 1270 => array(Caster::Time),
        1115 => array(Caster::DateTime),
        1185 => array(Caster::DateTimeTz),
        1187 => array(Caster::Interval),
        1001 => array(Caster::Binary),
        2951 => array(Caster::Uuid),
        199 | 3807 => array(Caster::Json),
        651 | 1002 | 1003 | 1009 | 1014 | 1015 | 1040 | 1041 => array(Caster::Text),
        _ => scalar(Caster::Text),
    }
}

fn refuse(text: &str, why: &str) -> SingerError {
    SingerError::Invalid(format!("{text:?}: {why}"))
}

/// A value of a column, from its text.
pub fn decode(caster: ColumnCaster, text: &str) -> Result<PyValue, SingerError> {
    if caster.array {
        let mut parser = ArrayText {
            chars: text.as_bytes(),
            at: 0,
        };
        let value = parser.array(caster.element, 0)?;
        if parser.at != parser.chars.len() {
            return Err(refuse(text, "text after the array"));
        }
        return Ok(value);
    }
    scalar(caster.element, text, false)
}

fn scalar(caster: Caster, text: &str, in_array: bool) -> Result<PyValue, SingerError> {
    Ok(match caster {
        Caster::Integer => {
            let digits = text.strip_prefix('-').unwrap_or(text);
            if digits.is_empty() || !digits.bytes().all(|b| b.is_ascii_digit()) {
                return Err(refuse(text, "not an integer"));
            }
            PyValue::Int(text.to_string())
        }
        Caster::Float => PyValue::Float(
            text.parse::<f64>()
                .map_err(|_| refuse(text, "not a number"))?,
        ),
        Caster::Decimal => match text {
            // simplejson's ignore_nan writes them as null.
            "NaN" | "Infinity" | "-Infinity" => PyValue::Null,
            _ => PyValue::Decimal(decimal_str(text)?),
        },
        Caster::Boolean => match text {
            "t" => PyValue::Bool(true),
            "f" => PyValue::Bool(false),
            _ => return Err(refuse(text, "not a boolean")),
        },
        Caster::Date => PyValue::Str(date(text, in_array)?),
        Caster::Time => PyValue::Str(time_of_day(text)?),
        Caster::DateTime => PyValue::Str(datetime(text, false, in_array)?),
        Caster::DateTimeTz => PyValue::Str(datetime(text, true, in_array)?),
        Caster::Interval => PyValue::Str(interval(text)?),
        Caster::Binary | Caster::Uuid | Caster::Text => PyValue::Str(text.to_string()),
        Caster::Json => PyValue::parse(text)?,
    })
}

/// `str(Decimal(text))`, which simplejson's `use_decimal` writes: PostgreSQL's plain digits,
/// in scientific notation (`1E-7`) once the first digit is past the sixth decimal place.
pub fn decimal_str(text: &str) -> Result<String, SingerError> {
    let (sign, digits) = match text.strip_prefix('-') {
        Some(rest) => ("-", rest),
        None => ("", text),
    };
    let (whole, fraction) = digits.split_once('.').unwrap_or((digits, ""));
    if whole.is_empty()
        || !whole.bytes().all(|b| b.is_ascii_digit())
        || !fraction.bytes().all(|b| b.is_ascii_digit())
    {
        return Err(refuse(text, "not a numeric"));
    }
    // Decimal's coefficient (leading zeros dropped, trailing kept) and exponent.
    let all = format!("{whole}{fraction}");
    let trimmed = all.trim_start_matches('0');
    let coefficient = if trimmed.is_empty() { "0" } else { trimmed };
    let exponent = -i64::try_from(fraction.len()).unwrap_or(i64::MAX);
    let left_digits = exponent + i64::try_from(coefficient.len()).unwrap_or(i64::MAX);
    let dot = if left_digits > -6 { left_digits } else { 1 };
    let n = i64::try_from(coefficient.len()).unwrap_or(i64::MAX);
    let (int_part, frac_part) = if dot <= 0 {
        (
            "0".to_string(),
            format!(
                ".{}{coefficient}",
                "0".repeat(usize::try_from(-dot).unwrap_or(0))
            ),
        )
    } else if dot >= n {
        (
            format!(
                "{coefficient}{}",
                "0".repeat(usize::try_from(dot - n).unwrap_or(0))
            ),
            String::new(),
        )
    } else {
        let (a, b) = coefficient.split_at(usize::try_from(dot).unwrap_or(0));
        (a.to_string(), format!(".{b}"))
    };
    let exponent_text = if left_digits == dot {
        String::new()
    } else {
        format!("E{:+}", left_digits - dot)
    };
    Ok(format!("{sign}{int_part}{frac_part}{exponent_text}"))
}

/// `YYYY-MM-DD`, as Python's date reads it.
fn date(text: &str, in_array: bool) -> Result<String, SingerError> {
    match text {
        "infinity" | "-infinity" if in_array => {
            return Err(refuse(
                text,
                "an infinite date in an array, which psycopg2 refuses",
            ));
        }
        "infinity" => return Ok("9999-12-31".into()),
        "-infinity" => return Ok("0001-01-01".into()),
        _ => {}
    }
    if text.ends_with(" BC") {
        return Err(refuse(
            text,
            "a date before year 1, which Python's date cannot hold",
        ));
    }
    let bytes = text.as_bytes();
    if bytes.len() != 10 || bytes[4] != b'-' || bytes[7] != b'-' {
        return Err(refuse(text, "a date past year 9999, or not ISO"));
    }
    Ok(text.to_string())
}

/// Seconds' fraction as `isoformat()` writes it: six digits, or none when zero.
fn fraction(digits: &str) -> Result<String, SingerError> {
    if digits.is_empty() {
        return Ok(String::new());
    }
    if digits.len() > 6 || !digits.bytes().all(|b| b.is_ascii_digit()) {
        return Err(refuse(digits, "not a fraction of a second"));
    }
    let padded = format!("{digits:0<6}");
    Ok(if padded == "000000" {
        String::new()
    } else {
        format!(".{padded}")
    })
}

/// A UTC offset as `isoformat()` writes it: `+HH:MM`, and `:SS` when it has seconds.
fn offset(text: &str) -> Result<String, SingerError> {
    let (sign, rest) = text.split_at(1);
    let parts: Vec<&str> = rest.split(':').collect();
    let number = |p: Option<&&str>| -> Result<u32, SingerError> {
        p.map_or(Ok(0), |s| {
            s.parse::<u32>().map_err(|_| refuse(text, "not an offset"))
        })
    };
    let (hours, minutes, seconds) = (
        number(parts.first())?,
        number(parts.get(1))?,
        number(parts.get(2))?,
    );
    let mut out = format!("{sign}{hours:02}:{minutes:02}");
    if seconds != 0 {
        let _ = write!(out, ":{seconds:02}");
    }
    Ok(out)
}

/// `HH:MM:SS[.f]` with an optional offset; 24:00:00 stays 24:00:00 (psycopg2 read it as
/// midnight, I-802).
fn time_of_day(text: &str) -> Result<String, SingerError> {
    let split = text[1..].find(['+', '-']).map(|i| i + 1);
    let (clock, zone) = match split {
        Some(i) => (&text[..i], Some(&text[i..])),
        None => (text, None),
    };
    let (whole, frac) = clock.split_once('.').unwrap_or((clock, ""));
    let mut parts = whole.splitn(3, ':');
    let (Some(h), Some(m), Some(s)) = (parts.next(), parts.next(), parts.next()) else {
        return Err(refuse(text, "not a time"));
    };
    let hours: u32 = h.parse().map_err(|_| refuse(text, "not a time"))?;
    // PostgreSQL's 24:00:00 (the end of a day) stays itself: psycopg2 read it as 00:00:00,
    // the day's start, a different value written without a word (I-802).
    let mut out = format!("{hours:02}:{m}:{s}{}", fraction(frac)?);
    if let Some(zone) = zone {
        out.push_str(&offset(zone)?);
    }
    Ok(out)
}

/// `YYYY-MM-DD HH:MM:SS[.f][offset]` as `datetime.isoformat()`; infinities as datetime's
/// extremes (refused in arrays, as psycopg2 refuses them).
fn datetime(text: &str, zoned: bool, in_array: bool) -> Result<String, SingerError> {
    let utc = if zoned { "+00:00" } else { "" };
    match text {
        "infinity" | "-infinity" if in_array => {
            return Err(refuse(
                text,
                "an infinite timestamp in an array, which psycopg2 refuses",
            ));
        }
        "infinity" => return Ok(format!("9999-12-31T23:59:59.999999{utc}")),
        "-infinity" => return Ok(format!("0001-01-01T00:00:00{utc}")),
        _ => {}
    }
    if text.ends_with(" BC") {
        return Err(refuse(
            text,
            "a timestamp before year 1, which Python cannot hold",
        ));
    }
    let Some((day, clock)) = text.split_once(' ') else {
        return Err(refuse(text, "not a timestamp"));
    };
    let day = date(day, in_array)?;
    let time = if zoned {
        time_of_day(clock)?
    } else {
        let (whole, frac) = clock.split_once('.').unwrap_or((clock, ""));
        format!("{whole}{}", fraction(frac)?)
    };
    Ok(format!("{day}T{time}"))
}

/// An interval as psycopg2 reads it (a year 365 days, a month 30) and `timedelta_text`
/// writes it: `[-]H:MM:SS[.ffffff]` in total hours.
fn interval(text: &str) -> Result<String, SingerError> {
    let mut days: i128 = 0;
    let mut micros: i128 = 0;
    let mut tokens = text.split_whitespace().peekable();
    while let Some(token) = tokens.next() {
        if token.contains(':') {
            let (sign, clock) = match token.as_bytes()[0] {
                b'-' => (-1, &token[1..]),
                b'+' => (1, &token[1..]),
                _ => (1, token),
            };
            let (whole, frac) = clock.split_once('.').unwrap_or((clock, ""));
            let mut parts = whole.splitn(3, ':');
            let number = |p: Option<&str>| -> Result<i128, SingerError> {
                p.unwrap_or("0")
                    .parse::<i128>()
                    .map_err(|_| refuse(text, "not an interval"))
            };
            let (h, m, s) = (
                number(parts.next())?,
                number(parts.next())?,
                number(parts.next())?,
            );
            let fraction: i128 = if frac.is_empty() {
                0
            } else {
                format!("{frac:0<6}")[..6]
                    .parse()
                    .map_err(|_| refuse(text, "not an interval"))?
            };
            micros += sign * (((h * 60 + m) * 60 + s) * 1_000_000 + fraction);
            continue;
        }
        let amount: i128 = token.parse().map_err(|_| refuse(text, "not an interval"))?;
        let unit = tokens
            .next()
            .ok_or_else(|| refuse(text, "not an interval"))?;
        days += amount
            * match unit.trim_end_matches('s') {
                "year" => 365,
                "mon" => 30,
                "day" => 1,
                _ => return Err(refuse(text, "an interval unit psycopg2 does not read")),
            };
    }
    // timedelta's range; psycopg2 fails past it.
    if days.abs() > 999_999_999 {
        return Err(refuse(text, "an interval past Python's timedelta"));
    }
    let total = days * 86_400_000_000 + micros;
    let sign = if total < 0 { "-" } else { "" };
    let total = total.abs();
    let (seconds, frac) = (total / 1_000_000, total % 1_000_000);
    let (minutes, seconds) = (seconds / 60, seconds % 60);
    let (hours, minutes) = (minutes / 60, minutes % 60);
    let mut out = format!("{sign}{hours}:{minutes:02}:{seconds:02}");
    if frac != 0 {
        let _ = write!(out, ".{frac:06}");
    }
    Ok(out)
}

/// PostgreSQL's array text, as psycopg2's array casters read it.
struct ArrayText<'a> {
    chars: &'a [u8],
    at: usize,
}

impl ArrayText<'_> {
    fn text(&self) -> String {
        String::from_utf8_lossy(self.chars).into_owned()
    }

    fn array(&mut self, element: Caster, depth: usize) -> Result<PyValue, SingerError> {
        if depth > 64 || self.chars.get(self.at) != Some(&b'{') {
            return Err(refuse(&self.text(), "not an array"));
        }
        self.at += 1;
        let mut items = Vec::new();
        if self.chars.get(self.at) == Some(&b'}') {
            self.at += 1;
            return Ok(PyValue::List(items));
        }
        loop {
            match self.chars.get(self.at) {
                Some(b'{') => items.push(self.array(element, depth + 1)?),
                Some(b'"') => {
                    self.at += 1;
                    let mut bytes = Vec::new();
                    loop {
                        match self.chars.get(self.at) {
                            Some(b'\\') => {
                                bytes.push(
                                    *self.chars.get(self.at + 1).ok_or_else(|| {
                                        refuse(&self.text(), "an escape at the end")
                                    })?,
                                );
                                self.at += 2;
                            }
                            Some(b'"') => {
                                self.at += 1;
                                break;
                            }
                            Some(b) => {
                                bytes.push(*b);
                                self.at += 1;
                            }
                            None => return Err(refuse(&self.text(), "an unclosed quote")),
                        }
                    }
                    let item =
                        String::from_utf8(bytes).map_err(|_| refuse(&self.text(), "not UTF-8"))?;
                    items.push(scalar(element, &item, true)?);
                }
                Some(_) => {
                    let start = self.at;
                    while let Some(b) = self.chars.get(self.at) {
                        if *b == b',' || *b == b'}' {
                            break;
                        }
                        self.at += 1;
                    }
                    let item = std::str::from_utf8(&self.chars[start..self.at])
                        .map_err(|_| refuse(&self.text(), "not UTF-8"))?;
                    items.push(if item == "NULL" {
                        PyValue::Null
                    } else {
                        scalar(element, item, true)?
                    });
                }
                None => return Err(refuse(&self.text(), "an unclosed array")),
            }
            match self.chars.get(self.at) {
                Some(b',') => self.at += 1,
                Some(b'}') => {
                    self.at += 1;
                    return Ok(PyValue::List(items));
                }
                _ => return Err(refuse(&self.text(), "an array without , or }")),
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const RANGES: [u32; 12] = [
        3904, 3905, 3906, 3907, 3908, 3909, 3910, 3911, 3912, 3913, 3926, 3927,
    ];

    #[test]
    fn values_read_as_the_python_source_writes_them() {
        let fixture: serde_json::Value =
            serde_json::from_str(include_str!("../tests/golden/postgres_text_values.json"))
                .unwrap();
        // The caster table matches psycopg2's.
        for (oid, name) in fixture["casters"].as_object().unwrap() {
            let oid: u32 = oid.parse().unwrap();
            let name = name.as_str().unwrap();
            let found = caster(oid);
            let expected_array = name.ends_with("ARRAY") || name.ends_with("[]");
            if RANGES.contains(&oid) {
                assert_eq!(found.element, Caster::Text, "{oid} {name}");
                continue;
            }
            assert_eq!(found.array, expected_array, "{oid} {name}");
        }
        for case in fixture["cases"].as_array().unwrap() {
            let oid = u32::try_from(case["oid"].as_u64().unwrap()).unwrap_or(u32::MAX);
            let text = case["text"].as_str().unwrap();
            let ours = decode(caster(oid), text);
            if RANGES.contains(&oid) {
                // Python cannot write ranges; we write their text.
                assert_eq!(ours.unwrap(), PyValue::Str(text.into()), "{oid} {text:?}");
                continue;
            }
            match case.get("line").and_then(|l| l.as_str()) {
                Some(line) => {
                    let expected = line
                        .strip_prefix(r#"{"type": "RECORD", "stream": "s", "record": {"v": "#)
                        .and_then(|l| l.strip_suffix("}}"))
                        .unwrap();
                    let value = ours.unwrap_or_else(|e| panic!("{oid} {text:?}: {e}"));
                    // Different on purpose: a time of 24:00:00 stays itself, where psycopg2
                    // wrote the day's start (I-802).
                    let expected =
                        if [1083, 1266, 1183, 1270].contains(&oid) && text.contains("24:00:00") {
                            expected.replacen("00:00:00", "24:00:00", 1)
                        } else {
                            expected.to_string()
                        };
                    assert_eq!(value.simplejson(), expected, "{oid} {text:?}");
                }
                None => assert!(
                    ours.is_err(),
                    "{oid} {text:?}: Python failed, we read {ours:?}"
                ),
            }
        }
    }
}
