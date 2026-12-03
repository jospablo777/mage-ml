//! CSV as the Python sources read it ([`mage_singer::polars_csv`]), and the text of a file
//! that is not UTF-8.
//!
//! Different on purpose: text that is not UTF-8 is decoded from the encoding it looks like
//! (Polars failed on it).

use std::borrow::Cow;

pub use mage_singer::polars_csv::*;

/// A file's text: UTF-8 without its byte order mark, else decoded from the encoding it
/// looks like.
pub fn decoded(bytes: &[u8]) -> Cow<'_, str> {
    let bytes = bytes.strip_prefix(b"\xef\xbb\xbf").unwrap_or(bytes);
    match std::str::from_utf8(bytes) {
        Ok(text) => Cow::Borrowed(text),
        Err(_) => {
            let mut detector = chardetng::EncodingDetector::new();
            detector.feed(bytes, true);
            let encoding = detector.guess(None, true);
            let (text, _, _) = encoding.decode(bytes);
            Cow::Owned(text.into_owned())
        }
    }
}
