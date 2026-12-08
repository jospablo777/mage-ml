//! ISO 8601 text as pandas' `to_datetime(format='ISO8601')` reads it (numpy's
//! `parse_iso_8601_datetime`, which pandas vendors): `tests/golden/iso_datetimes.json`
//! holds what pandas gives for each text.
//!
//! Lenient where numpy is: leading whitespace, `-`, `/`, `.`, `\` or a space between the
//! date's parts (or none: `20260101`), one-digit months, days, hours and minutes when
//! separators are used, whitespace before and after the offset, offsets of one-digit hours
//! or minutes. `NaT`, `nan` and the empty text are null. Different on purpose: `now` and
//! `today` (the moment pandas reads them) are refused.

/// A parsed date-time: the instant in UTC (seconds since 1970 and nanoseconds), the offset
/// the text gave (None when naive), and whether pandas keeps it in nanoseconds (more than
/// six fraction digits).
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct Parsed {
    pub seconds: i64,
    pub nanos: u32,
    pub offset_seconds: Option<i32>,
    pub nanosecond_unit: bool,
}

impl Parsed {
    /// Microseconds since 1970, rounded down (as `// Timedelta(microseconds=1)`).
    pub fn floor_micros(&self) -> i64 {
        self.seconds * 1_000_000 + i64::from(self.nanos / 1_000)
    }

    /// Nanoseconds since 1970, when they fit 64 bits.
    pub fn total_nanos(&self) -> Option<i64> {
        self.seconds
            .checked_mul(1_000_000_000)?
            .checked_add(i64::from(self.nanos))
    }
}

const NULLS: &[&str] = &["", "NaT", "nat", "NAT", "nan", "NaN", "NAN"];

fn is_space(c: u8) -> bool {
    matches!(c, b' ' | b'\t' | b'\n' | 0x0b | 0x0c | b'\r')
}

fn is_leap(year: i64) -> bool {
    (year % 4 == 0 && year % 100 != 0) || year % 400 == 0
}

fn days_in_month(year: i64, month: u32) -> u32 {
    match month {
        1 | 3 | 5 | 7 | 8 | 10 | 12 => 31,
        4 | 6 | 9 | 11 => 30,
        _ if is_leap(year) => 29,
        _ => 28,
    }
}

/// Days from 1970-01-01 to a proleptic Gregorian date (Howard Hinnant's `days_from_civil`).
fn days_from_civil(year: i64, month: u32, day: u32) -> i64 {
    let y = if month <= 2 { year - 1 } else { year };
    let era = (if y >= 0 { y } else { y - 399 }) / 400;
    let yoe = y - era * 400;
    let m = i64::from(month);
    let doy = (153 * (if m > 2 { m - 3 } else { m + 9 }) + 2) / 5 + i64::from(day) - 1;
    let doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
    era * 146_097 + doe - 719_468
}

struct Cursor<'a> {
    s: &'a [u8],
    i: usize,
}

impl Cursor<'_> {
    fn end(&self) -> bool {
        self.i >= self.s.len()
    }

    fn peek(&self) -> Option<u8> {
        self.s.get(self.i).copied()
    }

    fn digit(&self) -> Option<u32> {
        self.peek()
            .filter(u8::is_ascii_digit)
            .map(|c| u32::from(c - b'0'))
    }

    /// One digit, then a second when there is one (`exact` asks for two).
    fn one_or_two(&mut self, exact: bool) -> Option<(u32, bool)> {
        let first = self.digit()?;
        self.i += 1;
        match self.digit() {
            Some(second) => {
                self.i += 1;
                Some((first * 10 + second, true))
            }
            None if exact => None,
            None => Some((first, false)),
        }
    }

    fn skip_spaces(&mut self) {
        while self.peek().is_some_and(is_space) {
            self.i += 1;
        }
    }
}

/// Text pandas does not read as ISO 8601.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct NotIso;

/// `text` as pandas reads it: Ok(None) for a null, Err for text pandas refuses.
pub fn parse(text: &str) -> Result<Option<Parsed>, NotIso> {
    if NULLS.contains(&text) {
        return Ok(None);
    }
    let mut c = Cursor {
        s: text.as_bytes(),
        i: 0,
    };
    c.skip_spaces();
    let negative = c.peek() == Some(b'-');
    if negative {
        c.i += 1;
    }
    // The year: four digits.
    let mut year: i64 = 0;
    for _ in 0..4 {
        year = year * 10 + i64::from(c.digit().ok_or(NotIso)?);
        c.i += 1;
    }
    if negative {
        year = -year;
    }
    let (mut month, mut day) = (1, 1);
    let (mut hour, mut minute, mut second, mut nanos) = (0u32, 0u32, 0u32, 0u32);
    let mut nanosecond_unit = false;
    let mut offset: Option<i32> = None;
    'date: {
        if c.end() {
            break 'date;
        }
        let separator = match c.peek() {
            Some(d) if d.is_ascii_digit() => None,
            Some(s @ (b'-' | b'.' | b'/' | b'\\' | b' ')) => {
                c.i += 1;
                Some(s)
            }
            _ => return Err(NotIso),
        };
        month = c.one_or_two(separator.is_none()).ok_or(NotIso)?.0;
        if !(1..=12).contains(&month) {
            return Err(NotIso);
        }
        if c.end() {
            if separator.is_none() {
                return Err(NotIso);
            }
            break 'date;
        }
        if let Some(s) = separator {
            if c.peek() != Some(s) {
                return Err(NotIso);
            }
            c.i += 1;
        }
        day = c.one_or_two(separator.is_none()).ok_or(NotIso)?.0;
        if day < 1 || day > days_in_month(year, month) {
            return Err(NotIso);
        }
        if c.end() {
            break 'date;
        }
        // The time.
        if !matches!(c.peek(), Some(b'T' | b' ')) || c.i + 1 == c.s.len() {
            return Err(NotIso);
        }
        c.i += 1;
        let (h, two) = c.one_or_two(false).ok_or(NotIso)?;
        hour = h;
        if hour >= 24 {
            return Err(NotIso);
        }
        if c.end() {
            if !two {
                return Err(NotIso);
            }
            break 'date;
        }
        let colons = match c.peek() {
            Some(b':') => {
                c.i += 1;
                true
            }
            Some(d) if d.is_ascii_digit() => {
                if !two {
                    return Err(NotIso);
                }
                false
            }
            _ => {
                if !two {
                    return Err(NotIso);
                }
                break 'date;
            }
        };
        if c.end() {
            return Err(NotIso);
        }
        minute = c.one_or_two(!colons).ok_or(NotIso)?.0;
        if minute >= 60 {
            return Err(NotIso);
        }
        if c.end() {
            break 'date;
        }
        match c.peek() {
            Some(b':') if colons => c.i += 1,
            Some(d) if !colons && d.is_ascii_digit() => {}
            _ => break 'date,
        }
        if c.end() {
            return Err(NotIso);
        }
        second = c.one_or_two(!colons).ok_or(NotIso)?.0;
        if second >= 60 {
            return Err(NotIso);
        }
        if c.peek() == Some(b'.') {
            c.i += 1;
            let mut digits = 0;
            while let Some(d) = c.digit() {
                if digits < 9 {
                    nanos = nanos * 10 + d;
                }
                digits += 1;
                c.i += 1;
            }
            for _ in digits.min(9)..9 {
                nanos *= 10;
            }
            nanosecond_unit = digits > 6;
        }
    }
    // The offset.
    c.skip_spaces();
    if !c.end() {
        match c.peek() {
            Some(b'Z') => {
                c.i += 1;
                offset = Some(0);
            }
            Some(sign @ (b'+' | b'-')) => {
                c.i += 1;
                let (hours, _) = c.one_or_two(false).ok_or(NotIso)?;
                let mut minutes = 0;
                match c.peek() {
                    Some(b':') => {
                        c.i += 1;
                        minutes = c.one_or_two(false).ok_or(NotIso)?.0;
                    }
                    Some(d) if d.is_ascii_digit() => {
                        minutes = c.one_or_two(true).ok_or(NotIso)?.0;
                    }
                    _ => {}
                }
                if hours >= 24 || minutes >= 60 {
                    return Err(NotIso);
                }
                let total = (hours * 3600 + minutes * 60).cast_signed();
                offset = Some(if sign == b'-' { -total } else { total });
            }
            _ => return Err(NotIso),
        }
        c.skip_spaces();
        if !c.end() {
            return Err(NotIso);
        }
    }
    let local =
        days_from_civil(year, month, day) * 86_400 + i64::from(hour * 3600 + minute * 60 + second);
    let parsed = Parsed {
        seconds: local - i64::from(offset.unwrap_or(0)),
        nanos,
        offset_seconds: offset,
        nanosecond_unit,
    };
    // pandas keeps nanoseconds in 64 bits.
    if nanosecond_unit && parsed.total_nanos().is_none() {
        return Err(NotIso);
    }
    Ok(Some(parsed))
}
