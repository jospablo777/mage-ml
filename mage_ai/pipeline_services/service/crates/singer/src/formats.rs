//! JSON Schema `format` checks as jsonschema's `FormatChecker()` makes them in a MageML
//! installation, for the formats the engine checks (see [`crate::validate::Draft7Validator`]):
//!
//! - `date-time`: rfc3339-validator on the text upper-cased (ASCII digits, `T`, seconds
//!   below 60, a `Z` or `±hh:mm` offset; the day must exist, year 0 does not).
//! - `date`: `YYYY-MM-DD` in ASCII digits that `date.fromisoformat` takes.
//! - `time`: `strptime(value, "%H:%M:%S")` (`FormatChecker()` holds draft 3's time check):
//!   one or two digits each, hours to 23, minutes and seconds to 59 (the pattern takes
//!   61, the datetime it builds does not), no fraction or offset.
//! - `email`: an `@` anywhere.
//! - `ipv4` and `ipv6`: Python's `ipaddress` (no leading zeros in IPv4 parts; an IPv6
//!   address with a `%` scope fails).
//! - `uuid`: what `uuid.UUID` reads, with hyphens at positions 8, 13, 18 and 23.
//!
//! Any other format passes.

use std::sync::OnceLock;

use regex::Regex;

/// Whether `value` is valid for `format`.
pub fn conforms(format: &str, value: &str) -> bool {
    match format {
        "date-time" => date_time(value),
        "date" => date(value),
        "time" => time(value),
        "email" => value.contains('@'),
        "ipv4" => ipv4(value).is_some(),
        "ipv6" => ipv6(value),
        "uuid" => uuid(value),
        _ => true,
    }
}

fn days_in_month(year: u32, month: u32) -> u32 {
    match month {
        1 | 3 | 5 | 7 | 8 | 10 | 12 => 31,
        4 | 6 | 9 | 11 => 30,
        _ if (year.is_multiple_of(4) && !year.is_multiple_of(100)) || year.is_multiple_of(400) => {
            29
        }
        _ => 28,
    }
}

fn date_time(value: &str) -> bool {
    static RFC3339: OnceLock<Regex> = OnceLock::new();
    let pattern = RFC3339.get_or_init(|| {
        Regex::new(
            r"^([0-9]{4})-(0[1-9]|1[0-2])-([0-9]{2})T(?:[01][0-9]|2[0-3]):[0-5][0-9]:[0-5][0-9](?:\.[0-9]+)?(?:Z|[+-](?:[01][0-9]|2[0-3]):[0-5][0-9])$",
        )
        .expect("the RFC 3339 pattern")
    });
    // Python's str.upper(): `t` and `z` count, and so does any letter that upper-cases to them.
    let upper = value.to_uppercase();
    let Some(parts) = pattern.captures(&upper) else {
        return false;
    };
    let number = |i: usize| parts[i].parse::<u32>().unwrap_or(0);
    let (year, month, day) = (number(1), number(2), number(3));
    year != 0 && (1..=days_in_month(year, month)).contains(&day)
}

fn date(value: &str) -> bool {
    let bytes = value.as_bytes();
    if bytes.len() != 10
        || bytes[4] != b'-'
        || bytes[7] != b'-'
        || !bytes
            .iter()
            .enumerate()
            .all(|(i, b)| i == 4 || i == 7 || b.is_ascii_digit())
    {
        return false;
    }
    let number = |range: std::ops::Range<usize>| value[range].parse::<u32>().unwrap_or(0);
    let (year, month, day) = (number(0..4), number(5..7), number(8..10));
    year >= 1 && (1..=12).contains(&month) && (1..=days_in_month(year, month)).contains(&day)
}

fn time(value: &str) -> bool {
    // _strptime's expressions (seconds as the datetime allows them); `\d` is any Unicode
    // decimal digit there, as here.
    static STRPTIME: OnceLock<Regex> = OnceLock::new();
    STRPTIME
        .get_or_init(|| {
            Regex::new(r"^(?:2[0-3]|[0-1]\d|\d):(?:[0-5]\d|\d):(?:[0-5]\d|\d)$")
                .expect("the time pattern")
        })
        .is_match(value)
}

/// `ipaddress.IPv4Address`: four parts of one to three ASCII digits, none past 255, none
/// with a leading zero.
fn ipv4(value: &str) -> Option<u32> {
    let parts: Vec<&str> = value.split('.').collect();
    if parts.len() != 4 {
        return None;
    }
    let mut address = 0u32;
    for part in parts {
        if part.is_empty()
            || part.len() > 3
            || !part.bytes().all(|b| b.is_ascii_digit())
            || (part.len() > 1 && part.starts_with('0'))
        {
            return None;
        }
        let octet: u32 = part.parse().ok()?;
        if octet > 255 {
            return None;
        }
        address = (address << 8) | octet;
    }
    Some(address)
}

/// `ipaddress.IPv6Address` without a scope (`_ip_int_from_string`).
fn ipv6(value: &str) -> bool {
    const HEXTETS: usize = 8;
    if value.is_empty() || value.contains('%') {
        return false;
    }
    let mut parts: Vec<String> = value.split(':').map(str::to_string).collect();
    if parts.len() < 3 {
        return false;
    }
    if let Some(last) = parts.pop_if(|p| p.contains('.')) {
        let Some(v4) = ipv4(&last) else {
            return false;
        };
        parts.push(format!("{:x}", (v4 >> 16) & 0xFFFF));
        parts.push(format!("{:x}", v4 & 0xFFFF));
    }
    if parts.len() > HEXTETS + 1 {
        return false;
    }
    let mut skip = None;
    for (i, part) in parts.iter().enumerate().take(parts.len() - 1).skip(1) {
        if part.is_empty() {
            if skip.is_some() {
                return false;
            }
            skip = Some(i);
        }
    }
    let (high, low) = match skip {
        Some(at) => {
            let mut high = at;
            let mut low = parts.len() - at - 1;
            if parts[0].is_empty() {
                high -= 1;
                if high != 0 {
                    return false;
                }
            }
            if parts[parts.len() - 1].is_empty() {
                low -= 1;
                if low != 0 {
                    return false;
                }
            }
            if HEXTETS < high + low + 1 {
                return false;
            }
            (high, low)
        }
        None => {
            if parts.len() != HEXTETS || parts[0].is_empty() || parts[HEXTETS - 1].is_empty() {
                return false;
            }
            (parts.len(), 0)
        }
    };
    let hextet =
        |p: &String| !p.is_empty() && p.len() <= 4 && p.bytes().all(|b| b.is_ascii_hexdigit());
    parts[..high].iter().all(hextet) && parts[parts.len() - low..].iter().all(hextet)
}

/// `uuid.UUID(value)` reads it, and its hyphens are where jsonschema wants them. (UUID also
/// reads what Python's int() takes in base 16, such as `_` between digits; 32 hex digits
/// in those places are what UUIDs hold.)
fn uuid(value: &str) -> bool {
    let chars: Vec<char> = value.chars().collect();
    if [8, 13, 18, 23].iter().any(|&i| chars.get(i) != Some(&'-')) {
        return false;
    }
    let hex = value.replace("urn:", "").replace("uuid:", "");
    let hex = hex.trim_matches(|c| c == '{' || c == '}').replace('-', "");
    hex.chars().count() == 32 && hex.chars().all(|c| c.is_ascii_hexdigit())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn formats_conform_as_jsonschema_judges_them() {
        let cases: serde_json::Value =
            serde_json::from_str(include_str!("../tests/golden/formats7.json")).unwrap();
        for case in cases.as_array().unwrap() {
            let format = case["format"].as_str().unwrap();
            let value = case["value"].as_str().unwrap();
            assert_eq!(
                conforms(format, value),
                case["ok"].as_bool().unwrap(),
                "{format} {value:?}"
            );
        }
    }
}
