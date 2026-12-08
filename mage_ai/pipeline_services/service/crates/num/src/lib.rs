//! Float to integer conversions, named for what they do: the value rounded toward zero,
//! saturating at the integer type's bounds, NaN as zero. That is Rust's `as` from a float;
//! these say it on purpose where clippy's cast lints ask whether a cast may truncate.
//!
//! Round first (`round`, `ceil`, `floor`) when the code wants another rounding.
//!
//! And [`hex`], the lowercase hex digits of bytes (digests, keys, ids), which every connector
//! that signs or names things writes.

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

#[cfg(test)]
mod tests {
    use super::*;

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
