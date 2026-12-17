//! Float to integer conversions, named for what they do: the value rounded toward zero,
//! saturating at the integer type's bounds, NaN as zero. That is Rust's `as` from a float;
//! these say it on purpose where clippy's cast lints ask whether a cast may truncate.
//!
//! Round first (`round`, `ceil`, `floor`) when the code wants another rounding.
//!
//! And [`hex`], the lowercase hex digits of bytes (digests, keys, ids), which every connector
//! that signs or names things writes; and [`is_json_number`], whether a database's text of a
//! number may go into a JSON message as it is.

#![allow(
    clippy::cast_possible_truncation,
    clippy::cast_sign_loss,
    reason = "the conversions this crate names: saturating, NaN as zero"
)]

/// `value` toward zero, saturating at `i64::MIN` and `i64::MAX`; NaN is 0.
#[must_use]
pub fn f64_to_i64(value: f64) -> i64 {
    value as i64
}

/// `value` toward zero, saturating at 0 and `u64::MAX`; NaN is 0.
#[must_use]
pub fn f64_to_u64(value: f64) -> u64 {
    value as u64
}

/// `value` toward zero, saturating at 0 and `usize::MAX`; NaN is 0.
#[must_use]
pub fn f64_to_usize(value: f64) -> usize {
    value as usize
}

/// `value` toward zero, saturating at `i32::MIN` and `i32::MAX`; NaN is 0.
#[must_use]
pub fn f64_to_i32(value: f64) -> i32 {
    value as i32
}

/// `value` toward zero, saturating at 0 and `u32::MAX`; NaN is 0.
#[must_use]
pub fn f64_to_u32(value: f64) -> u32 {
    value as u32
}

/// `value` toward zero, saturating at `i128::MIN` and `i128::MAX`; NaN is 0.
#[must_use]
pub fn f64_to_i128(value: f64) -> i128 {
    value as i128
}

/// `value` as the nearest `f32`, infinite past its range.
#[must_use]
pub fn f64_to_f32(value: f64) -> f32 {
    value as f32
}

/// The lowercase hex digits of `bytes`, two a byte: `[0xab, 0x01]` is `"ab01"`.
#[must_use]
pub fn hex(bytes: &[u8]) -> String {
    const DIGITS: &[u8; 16] = b"0123456789abcdef";
    let mut out = String::with_capacity(bytes.len() * 2);
    for byte in bytes {
        out.push(char::from(DIGITS[usize::from(byte >> 4)]));
        out.push(char::from(DIGITS[usize::from(byte & 0x0f)]));
    }
    out
}

/// Whether `text` is a JSON number, the whole of it:
/// `-? (0 | [1-9][0-9]*) (. [0-9]+)? ([eE] [+-]? [0-9]+)?`. The CDC sources write a number
/// column's text into the message as the database sent it, to keep every digit; a text
/// that only began like a number made the message no JSON (Linux campaign, stage 3).
#[must_use]
pub fn is_json_number(text: &[u8]) -> bool {
    fn digits(text: &[u8], at: &mut usize) -> usize {
        let start = *at;
        while text.get(*at).is_some_and(u8::is_ascii_digit) {
            *at += 1;
        }
        *at - start
    }
    let mut at = usize::from(text.first() == Some(&b'-'));
    match text.get(at) {
        Some(b'0') => at += 1,
        Some(b'1'..=b'9') => {
            digits(text, &mut at);
        }
        _ => return false,
    }
    if text.get(at) == Some(&b'.') {
        at += 1;
        if digits(text, &mut at) == 0 {
            return false;
        }
    }
    if matches!(text.get(at), Some(b'e' | b'E')) {
        at += 1;
        if matches!(text.get(at), Some(b'+' | b'-')) {
            at += 1;
        }
        if digits(text, &mut at) == 0 {
            return false;
        }
    }
    at == text.len()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn json_numbers_are_whole() {
        for text in [
            "0",
            "-0",
            "12",
            "-12.50",
            "1e+20",
            "1.5E-7",
            "0.001",
            "123456789012345678901234567890",
        ] {
            assert!(is_json_number(text.as_bytes()), "{text}");
        }
        for text in [
            "", "-", "01", "1.", ".5", "+1", "1e", "1e+", "1-2", "--1", "1.2.3", "NaN", "Infinity",
            "1 ", "0x1f",
        ] {
            assert!(!is_json_number(text.as_bytes()), "{text}");
        }
    }

    #[test]
    fn conversions_round_toward_zero_and_saturate() {
        assert_eq!(f64_to_i64(2.9), 2);
        assert_eq!(f64_to_i64(-2.9), -2);
        assert_eq!(f64_to_i64(1e300), i64::MAX);
        assert_eq!(f64_to_i64(-1e300), i64::MIN);
        assert_eq!(f64_to_i64(f64::NAN), 0);
        assert_eq!(f64_to_u64(-5.0), 0);
        assert_eq!(f64_to_u64(f64::INFINITY), u64::MAX);
        assert_eq!(f64_to_usize(3.5), 3);
        assert_eq!(f64_to_i32(1e10), i32::MAX);
        assert_eq!(f64_to_u32(-1.0), 0);
        assert_eq!(f64_to_i128(-1.5), -1);
        assert!(f64_to_f32(1e300).is_infinite());
        assert!((f64_to_f32(0.1) - 0.1_f32).abs() < f32::EPSILON);
    }

    #[test]
    fn hex_is_two_lowercase_digits_a_byte() {
        assert_eq!(hex(&[]), "");
        assert_eq!(hex(&[0x00, 0x0f, 0xab, 0xff]), "000fabff");
        let all: Vec<u8> = (0..=255).collect();
        let expected: String = all.iter().fold(String::new(), |mut out, b| {
            use std::fmt::Write as _;
            let _ = write!(out, "{b:02x}");
            out
        });
        assert_eq!(hex(&all), expected);
    }
}
