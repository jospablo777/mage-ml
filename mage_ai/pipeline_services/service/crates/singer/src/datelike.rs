//! Date and date-time values as the singer-sdk destinations read them (`parse_datelike`:
//! dateutil's parser, missing parts from 1970-01-01) and write them (UTC without an offset,
//! `%Y-%m-%d %H:%M:%S.%f`).
//!
//! Read as dateutil reads them: ISO dates and date-times (`T`, `t` or a space between),
//! compact `YYYYMMDD[THHMMSS]`, `YYYY/MM/DD`, `a/b/YYYY` (day first when `a` passes 12),
//! a year or a year and month alone, a time alone, fractions past microseconds cut,
//! offsets as `Z`, `UTC`, `GMT`, `+HH`, `+HHMM` or `+HH:MM`, `AM` and `PM`; dates with a
//! month name (`Feb 29 2024`, `29-Feb-2024`, `Thursday, February 29th, 2024 3:04 PM`).
//!
//! Refused where dateutil wrote a value that may not be the one meant: a zone name other
//! than UTC or GMT (dateutil dropped it and kept the clock time), a two-digit year (read
//! by today's century), a month name without its year (1970), a weekday alone.

use crate::SingerError;
use std::fmt::Write as _;

/// Why a value is not written.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum DateError {
    /// dateutil refuses it too (a 13th month, February 30th, 24:00): the sync fails.
    #[error("not a date")]
    Invalid,
    /// dateutil may read it (other words, an ambiguous year, a zone name); this reader
    /// does not.
    #[error("not a date the engine reads")]
    Unsupported,
}

impl DateError {
    pub fn into_error(self, column: &str, text: &str) -> SingerError {
        SingerError::Invalid(match self {
            DateError::Invalid => format!("Column {column}: {text:?} is not a date."),
            DateError::Unsupported => format!(
                "Column {column}: {text:?} is not a date the engine reads: ISO 8601, \
                 YYYY/MM/DD, MM/DD/YYYY, or a month name with a four-digit year (Feb 29 \
                 2024 3:04 PM), with an offset, UTC or GMT and no other zone name."
            ),
        })
    }
}

fn digits(text: &str) -> Option<u32> {
    (!text.is_empty() && text.bytes().all(|b| b.is_ascii_digit()))
        .then(|| text.parse().ok())
        .flatten()
}

fn leap(year: i64) -> bool {
    (year % 4 == 0 && year % 100 != 0) || year % 400 == 0
}

fn days_in(year: i64, month: u32) -> u32 {
    match month {
        4 | 6 | 9 | 11 => 30,
        2 if leap(year) => 29,
        2 => 28,
        _ => 31,
    }
}

/// Days since 1970-01-01 of a date (proleptic Gregorian).
fn days_from_civil(year: i64, month: u32, day: u32) -> i64 {
    let y = if month <= 2 { year - 1 } else { year };
    let era = y.div_euclid(400);
    let yoe = y - era * 400;
    let m = i64::from(month);
    let doy = (153 * (if m > 2 { m - 3 } else { m + 9 }) + 2) / 5 + i64::from(day) - 1;
    let doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
    era * 146_097 + doe - 719_468
}

fn civil_from_days(days: i64) -> (i64, u32, u32) {
    let z = days + 719_468;
    let era = z.div_euclid(146_097);
    let doe = z - era * 146_097;
    let yoe = (doe - doe / 1460 + doe / 36_524 - doe / 146_096) / 365;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let day = u32::try_from((doy - (153 * mp + 2) / 5 + 1).max(0)).unwrap_or(u32::MAX);
    let month = u32::try_from((if mp < 10 { mp + 3 } else { mp - 9 }).max(0)).unwrap_or(u32::MAX);
    (yoe + era * 400 + i64::from(month <= 2), month, day)
}

struct Date {
    year: i64,
    month: u32,
    day: u32,
}

fn date(text: &str) -> Result<Option<Date>, DateError> {
    let parts: Vec<&str> = text.split(['-', '/']).collect();
    let (year, month, day) = match parts.as_slice() {
        // YYYY, YYYYMMDD
        [one] if one.len() == 4 => (digits(one), Some(1), Some(1)),
        [one] if one.len() == 8 => (digits(&one[..4]), digits(&one[4..6]), digits(&one[6..])),
        [y, m] if y.len() == 4 && text.contains('-') => (digits(y), digits(m), Some(1)),
        [y, m, d] if y.len() == 4 => (digits(y), digits(m), digits(d)),
        // a/b/YYYY: month first, unless the first passes 12.
        [a, b, y] if y.len() == 4 && text.contains('/') => {
            let (a, b) = (digits(a), digits(b));
            match (a, b) {
                (Some(a), Some(b)) if a > 12 => (digits(y), Some(b), Some(a)),
                (a, b) => (digits(y), a, b),
            }
        }
        _ => return Ok(None),
    };
    let (Some(year), Some(month), Some(day)) = (year, month, day) else {
        return Ok(None);
    };
    let year = i64::from(year);
    if !(1..=12).contains(&month) || day == 0 || day > days_in(year, month) || year == 0 {
        return Err(DateError::Invalid);
    }
    Ok(Some(Date { year, month, day }))
}

/// `HH[:MM[:SS[.f]]]` or compact `HHMM[SS]`, then `AM` or `PM`: microseconds since
/// midnight.
fn time(text: &str) -> Result<Option<i64>, DateError> {
    let lower = text.to_ascii_lowercase();
    let half = ["am", "pm"].into_iter().find(|h| lower.ends_with(h));
    let Some(half) = half else {
        return clock_time(text);
    };
    let clock = text[..text.len() - 2].trim_end();
    let Some(micros) = clock_time(clock)? else {
        return Ok(None);
    };
    twelve_hour(micros, half == "pm").map(Some)
}

/// A 12-hour clock's time on the 24-hour clock, as dateutil's `_adjust_ampm` (0 PM is
/// noon).
fn twelve_hour(micros: i64, pm: bool) -> Result<i64, DateError> {
    const HOUR: i64 = 3_600_000_000;
    match micros / HOUR {
        13.. => Err(DateError::Invalid),
        12 if !pm => Ok(micros - 12 * HOUR),
        12 => Ok(micros),
        _ if pm => Ok(micros + 12 * HOUR),
        _ => Ok(micros),
    }
}

fn clock_time(text: &str) -> Result<Option<i64>, DateError> {
    let (clock, fraction) = text.split_once(['.', ',']).unwrap_or((text, ""));
    let parts: Vec<&str> = clock.split(':').collect();
    let (hour, minute, second) = match parts.as_slice() {
        [h] if h.len() <= 2 => (digits(h), Some(0), Some(0)),
        [h] if h.len() == 4 => (digits(&h[..2]), digits(&h[2..]), Some(0)),
        [h] if h.len() == 6 => (digits(&h[..2]), digits(&h[2..4]), digits(&h[4..])),
        [h, m] => (digits(h), digits(m), Some(0)),
        [h, m, s] => (digits(h), digits(m), digits(s)),
        _ => return Ok(None),
    };
    let (Some(hour), Some(minute), Some(second)) = (hour, minute, second) else {
        return Ok(None);
    };
    let micros = if fraction.is_empty() {
        0
    } else {
        let cut: String = fraction.chars().take(6).collect();
        match digits(fraction) {
            Some(_) => i64::from(digits(&format!("{cut:0<6}")).unwrap_or(0)),
            None => return Ok(None),
        }
    };
    if hour > 23 || minute > 59 || second > 59 {
        return Err(DateError::Invalid);
    }
    Ok(Some(
        ((i64::from(hour) * 60 + i64::from(minute)) * 60 + i64::from(second)) * 1_000_000 + micros,
    ))
}

/// A trailing offset: `Z`, `+HH`, `+HHMM`, `+HH:MM` (a space before it allowed), in
/// microseconds east of UTC, and the text before it.
fn offset(text: &str) -> Result<(&str, Option<i64>), DateError> {
    if let Some(rest) = text.strip_suffix(['Z', 'z']) {
        return Ok((rest.trim_end(), Some(0)));
    }
    if let Some(at) = text.len().checked_sub(4)
        && text.is_char_boundary(at)
        // In capitals, as dateutil's UTCZONE.
        && matches!(&text[at..], " UTC" | " GMT")
    {
        let before = text[..at].trim_end();
        // dateutil read a zone after a time only.
        return if before.contains(':') {
            Ok((before, Some(0)))
        } else {
            Err(DateError::Invalid)
        };
    }
    let Some(at) = text.rfind(['+', '-']) else {
        return Ok((text, None));
    };
    // A '-' of a date is not an offset: one needs a time before it.
    let (before, zone) = text.split_at(at);
    if !before.contains(':') && !before.contains(['T', 't']) && before.len() < 9 {
        return Ok((text, None));
    }
    let sign = if zone.starts_with('-') { -1 } else { 1 };
    let body = zone[1..].replace(':', "");
    let (hours, minutes) = match body.len() {
        2 => (digits(&body), Some(0)),
        4 => (digits(&body[..2]), digits(&body[2..])),
        _ => return Err(DateError::Unsupported),
    };
    let (Some(hours), Some(minutes)) = (hours, minutes) else {
        return Err(DateError::Unsupported);
    };
    if hours > 23 || minutes > 59 {
        return Err(DateError::Invalid);
    }
    Ok((
        before.trim_end(),
        Some(sign * i64::from(hours * 60 + minutes) * 60_000_000),
    ))
}

/// A date or date-time value as the destination writes it: UTC, `%Y-%m-%d %H:%M:%S.%f`.
pub fn written(text: &str) -> Result<String, DateError> {
    let (date, micros, zone) = parsed(text)?;
    Ok(utc_text(&date, micros, zone))
}

/// A date or date-time value as Python's `datetime.isoformat()` writes what dateutil read:
/// its own clock and offset (`+00:00` for `Z`, none without one), the fraction only when
/// there is one. The search destinations' client sent records' dates so.
pub fn isoformat(text: &str) -> Result<String, DateError> {
    let (date, micros, zone) = parsed(text)?;
    let (seconds, fraction) = (micros / 1_000_000, micros % 1_000_000);
    let mut out = format!(
        "{:04}-{:02}-{:02}T{:02}:{:02}:{:02}",
        date.year,
        date.month,
        date.day,
        seconds / 3600,
        seconds / 60 % 60,
        seconds % 60
    );
    if fraction != 0 {
        let _ = write!(out, ".{fraction:06}");
    }
    if let Some(east) = zone {
        let sign = if east < 0 { '-' } else { '+' };
        let minutes = east.abs() / 60_000_000;
        let _ = write!(out, "{sign}{:02}:{:02}", minutes / 60, minutes % 60);
    }
    Ok(out)
}

/// The date, the time of day in microseconds and the offset east of UTC dateutil reads.
fn parsed(text: &str) -> Result<(Date, i64, Option<i64>), DateError> {
    let text = text.trim_matches(crate::clickhouse::is_python_space);
    if text.is_empty() {
        return Err(DateError::Invalid);
    }
    if has_name(text) {
        return words(text);
    }
    let (body, zone) = offset(text)?;
    let split = body.find(['T', 't', ' ']);
    let (day, clock) = match split {
        Some(i) => (&body[..i], Some(body[i + 1..].trim())),
        None => (body, None),
    };
    let (date, micros) = match (date(day)?, clock) {
        (Some(date), None) => (date, 0),
        (Some(date), Some(clock)) => (date, time(clock)?.ok_or(DateError::Unsupported)?),
        // A time alone takes 1970-01-01.
        (None, Some(_)) if day.contains(':') => (
            Date {
                year: 1970,
                month: 1,
                day: 1,
            },
            time(body)?.ok_or(DateError::Unsupported)?,
        ),
        (None, None) if day.contains(':') => (
            Date {
                year: 1970,
                month: 1,
                day: 1,
            },
            time(day)?.ok_or(DateError::Unsupported)?,
        ),
        _ => {
            return Err(
                if day.chars().any(char::is_alphabetic) && !day.contains('W') {
                    DateError::Unsupported
                } else if day
                    .chars()
                    .all(|c| c.is_ascii_digit() || "-/:.".contains(c))
                {
                    DateError::Invalid
                } else {
                    DateError::Unsupported
                },
            );
        }
    };
    Ok((date, micros, zone))
}

/// A local date and time, and its offset east of UTC, as UTC `%Y-%m-%d %H:%M:%S.%f`.
fn utc_text(date: &Date, micros: i64, zone: Option<i64>) -> String {
    let mut total = days_from_civil(date.year, date.month, date.day) * 86_400_000_000 + micros;
    if let Some(east) = zone {
        total -= east;
    }
    let days = total.div_euclid(86_400_000_000);
    let rest = total.rem_euclid(86_400_000_000);
    let (year, month, day) = civil_from_days(days);
    let (seconds, fraction) = (rest / 1_000_000, rest % 1_000_000);
    format!(
        "{year:04}-{month:02}-{day:02} {:02}:{:02}:{:02}.{fraction:06}",
        seconds / 3600,
        seconds / 60 % 60,
        seconds % 60
    )
}

/// dateutil's month names (`MONTHS`), each month's forms.
const MONTHS: [&[&str]; 12] = [
    &["jan", "january"],
    &["feb", "february"],
    &["mar", "march"],
    &["apr", "april"],
    &["may"],
    &["jun", "june"],
    &["jul", "july"],
    &["aug", "august"],
    &["sep", "sept", "september"],
    &["oct", "october"],
    &["nov", "november"],
    &["dec", "december"],
];

/// dateutil's weekday names (`WEEKDAYS`).
const WEEKDAYS: [&str; 14] = [
    "mon",
    "monday",
    "tue",
    "tuesday",
    "wed",
    "wednesday",
    "thu",
    "thursday",
    "fri",
    "friday",
    "sat",
    "saturday",
    "sun",
    "sunday",
];

/// Words dateutil skips between the parts (`JUMP`, and ordinal suffixes).
const SKIPPED: [&str; 8] = ["at", "on", "and", "of", "t", "st", "nd", "rd"];

fn month_named(word: &str) -> Option<u32> {
    MONTHS
        .iter()
        .position(|forms| forms.contains(&word))
        .map(|i| u32::try_from(i).unwrap_or(u32::MAX) + 1)
}

/// Whether the text names a month or a weekday.
fn has_name(text: &str) -> bool {
    text.split(|c: char| !c.is_ascii_alphabetic())
        .filter(|w| w.len() >= 3)
        .any(|w| {
            let w = w.to_ascii_lowercase();
            month_named(&w).is_some() || WEEKDAYS.contains(&w.as_str())
        })
}

enum Token<'a> {
    Word(&'a str),
    Number(&'a str),
    Clock(&'a str),
    /// A `+HH[:MM]` or `-HH[:MM]` after a time.
    Offset(&'a str),
}

fn tokens(text: &str) -> Vec<Token<'_>> {
    let bytes = text.as_bytes();
    let mut out = Vec::new();
    let mut clock_seen = false;
    let mut i = 0;
    while i < bytes.len() {
        let b = bytes[i];
        let start = i;
        if b.is_ascii_alphabetic() {
            while i < bytes.len() && bytes[i].is_ascii_alphabetic() {
                i += 1;
            }
            out.push(Token::Word(&text[start..i]));
        } else if b.is_ascii_digit() {
            let mut clock = false;
            while i < bytes.len() {
                let c = bytes[i];
                let next_digit = bytes.get(i + 1).is_some_and(u8::is_ascii_digit);
                if c.is_ascii_digit() || (c == b':' && next_digit) {
                    clock |= c == b':';
                } else if (c == b'.' || c == b',') && clock && next_digit {
                } else {
                    break;
                }
                i += 1;
            }
            if clock {
                clock_seen = true;
                out.push(Token::Clock(&text[start..i]));
            } else {
                out.push(Token::Number(&text[start..i]));
            }
        } else if (b == b'+' || b == b'-')
            && clock_seen
            && bytes.get(i + 1).is_some_and(u8::is_ascii_digit)
        {
            i += 1;
            while i < bytes.len() && (bytes[i].is_ascii_digit() || bytes[i] == b':') {
                i += 1;
            }
            out.push(Token::Offset(&text[start..i]));
        } else if b.is_ascii() {
            // A separator: space , - / . ; '
            if !b" \t,-/.;'".contains(&b) {
                out.push(Token::Word(""));
            }
            i += 1;
        } else {
            // Other letters: no part of a date dateutil reads.
            out.push(Token::Word(""));
            i += text[i..].chars().next().map_or(1, char::len_utf8);
        }
    }
    out
}

/// A date with a month or weekday name: the date, the time and the offset.
fn words(text: &str) -> Result<(Date, i64, Option<i64>), DateError> {
    let tokens = tokens(text);
    let mut month = None;
    let mut numbers: Vec<&str> = Vec::new();
    let mut clock: Option<i64> = None;
    let mut zone: Option<i64> = None;
    let mut half: Option<bool> = None;
    let mut i = 0;
    while i < tokens.len() {
        match &tokens[i] {
            Token::Word(word) => {
                let lower = word.to_ascii_lowercase();
                match lower.as_str() {
                    w if month_named(w).is_some() => {
                        if month.replace(month_named(w)).is_some() {
                            return Err(DateError::Invalid);
                        }
                    }
                    w if WEEKDAYS.contains(&w) || SKIPPED.contains(&w) || w == "th" => {}
                    "am" | "pm" if clock.is_some() && half.is_none() => {
                        half = Some(lower == "pm");
                    }
                    // In capitals, as dateutil's UTCZONE.
                    _ if matches!(*word, "UTC" | "GMT" | "Z" | "z")
                        && clock.is_some()
                        && zone.is_none() =>
                    {
                        zone = Some(0);
                    }
                    _ => return Err(DateError::Unsupported),
                }
            }
            Token::Clock(text) => {
                if clock.is_some() {
                    return Err(DateError::Invalid);
                }
                clock = Some(clock_time(text)?.ok_or(DateError::Invalid)?);
            }
            Token::Number(digits_text) => {
                // An hour before AM or PM.
                let hour_of = matches!(tokens.get(i + 1),
                    Some(Token::Word(w)) if w.eq_ignore_ascii_case("am")
                        || w.eq_ignore_ascii_case("pm"));
                if hour_of && clock.is_none() && digits_text.len() <= 2 {
                    clock = Some(clock_time(digits_text)?.ok_or(DateError::Invalid)?);
                } else {
                    numbers.push(digits_text);
                }
            }
            Token::Offset(text) => {
                if zone.is_some() {
                    return Err(DateError::Invalid);
                }
                let (_, east) = offset(&format!("00:00{text}"))?;
                zone = east;
            }
        }
        i += 1;
    }
    let micros = match (clock, half) {
        (Some(micros), Some(pm)) => twelve_hour(micros, pm)?,
        (Some(micros), None) => micros,
        (None, _) => 0,
    };
    let date = match month {
        Some(Some(month)) => {
            let mut year = None;
            let mut day = None;
            for n in &numbers {
                let value = digits(n).ok_or(DateError::Invalid)?;
                let slot = match n.len() {
                    4 => &mut year,
                    1 | 2 => &mut day,
                    _ => return Err(DateError::Invalid),
                };
                if slot.replace(value).is_some() {
                    // Two days: one of them a two-digit year.
                    return Err(DateError::Unsupported);
                }
            }
            let year = i64::from(year.ok_or(DateError::Unsupported)?);
            let day = day.unwrap_or(1);
            if day == 0 || day > days_in(year, month) || year == 0 {
                return Err(DateError::Invalid);
            }
            Date { year, month, day }
        }
        // A weekday with a numeric date, or a weekday alone.
        _ => match numbers.as_slice() {
            [y, m, d] if y.len() == 4 => {
                date(&format!("{y}-{m}-{d}"))?.ok_or(DateError::Invalid)?
            }
            _ => return Err(DateError::Unsupported),
        },
    };
    Ok((date, micros, zone))
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Every fixture value: written as dateutil and the sink write it, or refused where
    /// dateutil refuses it; a form dateutil reads and this reader does not is refused as
    /// unsupported, never written another way.
    #[test]
    fn dates_match_dateutil() {
        let path = concat!(env!("CARGO_MANIFEST_DIR"), "/tests/golden/sdk_dates.json");
        let cases: serde_json::Value =
            serde_json::from_str(&std::fs::read_to_string(path).unwrap()).unwrap();
        let mut unsupported = Vec::new();
        for case in cases.as_array().unwrap() {
            let text = case["text"].as_str().unwrap();
            let ours = written(text);
            match case["written"].as_str() {
                Some(expected) => match ours {
                    Ok(value) => {
                        assert_eq!(value, expected, "{text:?}");
                        assert_eq!(
                            isoformat(text).unwrap(),
                            case["iso"].as_str().unwrap(),
                            "{text:?} isoformat"
                        );
                    }
                    Err(DateError::Unsupported) => unsupported.push(text.to_string()),
                    Err(e) => panic!("{text:?}: {e:?}, dateutil wrote {expected}"),
                },
                None => assert!(ours.is_err(), "{text:?}: {ours:?}, dateutil refused it"),
            }
        }
        unsupported.sort();
        unsupported.dedup();
        // Refused on purpose: a zone dateutil dropped, a two-digit year, no year, a
        // weekday alone.
        assert_eq!(
            unsupported,
            [
                "3 Feb 24",
                "Feb 28",
                "Feb 29 2024 10:00 EST",
                "Feb 3 24",
                "Monday",
            ]
        );
    }
}
