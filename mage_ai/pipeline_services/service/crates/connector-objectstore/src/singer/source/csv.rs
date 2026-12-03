//! CSV as the Python sources read it: `pl.read_csv(content, infer_schema_length=None)`, every
//! row read to type the columns, then each value as that type.
//!
//! Polars' rules: the first line holds the names (a byte order mark dropped, a repeated name
//! becoming `<name>_duplicated_<n>`); a value is typed as written, its quotes taken off: a
//! boolean is `true` or `false` in any case, an integer `-?[0-9]+`, a float Polars' float
//! pattern (`1e3`, `.5`, `5.`, `inf`, `NaN`, signed or not); anything else, or `""`, is text.
//! An empty value without quotes is null. A column of integers and floats is float; any other
//! mix is text; a column of nulls is text. A blank line is a row of nulls, a short row ends
//! in nulls, and a row longer than the header fails.
//!
//! Different on purpose: integers past 64 bits are read exactly (Polars typed them as Int128,
//! which the Python source failed to convert), and text that is not UTF-8 is decoded from
//! the encoding it looks like (Polars failed on it).

use std::borrow::Cow;

use mage_singer::PyValue;

/// A column's type, from its values.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Kind {
    /// Every value null.
    Null,
    Boolean,
    Integer,
    Float,
    Text,
}

impl Kind {
    /// The column's JSON schema type, as the Python source wrote it.
    pub fn json_type(self) -> &'static str {
        match self {
            Kind::Boolean => "boolean",
            Kind::Integer => "integer",
            Kind::Float => "number",
            Kind::Null | Kind::Text => "string",
        }
    }

    fn merge(self, other: Kind) -> Kind {
        match (self, other) {
            (Kind::Null, kind) | (kind, Kind::Null) => kind,
            (a, b) if a == b => a,
            (Kind::Integer, Kind::Float) | (Kind::Float, Kind::Integer) => Kind::Float,
            _ => Kind::Text,
        }
    }
}

/// A value as read: its text without quotes, and whether it had them.
#[derive(Debug, Clone, PartialEq)]
pub struct Field<'a> {
    pub text: Cow<'a, str>,
    pub quoted: bool,
}

/// The rows of a CSV text, one at a time.
pub struct Rows<'a> {
    text: &'a str,
    at: usize,
}

impl<'a> Rows<'a> {
    pub fn new(text: &'a str) -> Rows<'a> {
        Rows { text, at: 0 }
    }

    /// The next row's fields into `fields` (cleared first); false at the end.
    pub fn next_into(&mut self, fields: &mut Vec<Field<'a>>) -> bool {
        fields.clear();
        let bytes = self.text.as_bytes();
        if self.at >= bytes.len() {
            return false;
        }
        loop {
            let start = self.at;
            if bytes.get(start) == Some(&b'"') {
                // Quoted: up to a quote not doubled; "" inside is one quote.
                let mut at = start + 1;
                let mut escaped = false;
                loop {
                    match bytes[at..].iter().position(|&b| b == b'"') {
                        Some(offset) => {
                            at += offset;
                            if bytes.get(at + 1) == Some(&b'"') {
                                escaped = true;
                                at += 2;
                            } else {
                                break;
                            }
                        }
                        None => {
                            at = bytes.len();
                            break;
                        }
                    }
                }
                let inner = &self.text[start + 1..at.min(bytes.len())];
                let mut text: Cow<'a, str> = if escaped {
                    Cow::Owned(inner.replace("\"\"", "\""))
                } else {
                    Cow::Borrowed(inner)
                };
                // Anything after the closing quote, up to the field's end, is kept.
                let after = (at + 1).min(bytes.len());
                let end = field_end(bytes, after);
                if end > after {
                    let rest = trim_cr(&self.text[after..end], bytes.get(end) == Some(&b'\n'));
                    text.to_mut().push_str(rest);
                }
                fields.push(Field { text, quoted: true });
                self.at = end;
            } else {
                let end = field_end(bytes, start);
                let at_line_end = end >= bytes.len() || bytes[end] == b'\n';
                let text = trim_cr(&self.text[start..end], at_line_end || end >= bytes.len());
                fields.push(Field {
                    text: Cow::Borrowed(text),
                    quoted: false,
                });
                self.at = end;
            }
            match bytes.get(self.at) {
                Some(b',') => self.at += 1,
                Some(b'\n') => {
                    self.at += 1;
                    return true;
                }
                _ => {
                    self.at = bytes.len();
                    return true;
                }
            }
        }
    }
}

/// Where an unquoted field ends: the next comma or line end.
fn field_end(bytes: &[u8], from: usize) -> usize {
    bytes[from..]
        .iter()
        .position(|&b| b == b',' || b == b'\n')
        .map_or(bytes.len(), |offset| from + offset)
}

/// A line's last field without the `\r` of a CRLF line end.
fn trim_cr(text: &str, last: bool) -> &str {
    if last {
        text.strip_suffix('\r').unwrap_or(text)
    } else {
        text
    }
}

/// A value's type.
pub fn kind_of(field: &Field<'_>) -> Kind {
    let text = field.text.as_ref();
    if text.is_empty() {
        return if field.quoted { Kind::Text } else { Kind::Null };
    }
    if text.eq_ignore_ascii_case("true") || text.eq_ignore_ascii_case("false") {
        Kind::Boolean
    } else if is_integer(text) {
        Kind::Integer
    } else if is_float(text) {
        Kind::Float
    } else {
        Kind::Text
    }
}

/// `^-?\d+$`
fn is_integer(text: &str) -> bool {
    let digits = text.strip_prefix('-').unwrap_or(text);
    !digits.is_empty() && digits.bytes().all(|b| b.is_ascii_digit())
}

/// Polars' float pattern:
/// `^[-+]?((\d*\.\d+)([eE][-+]?\d+)?|inf|NaN|(\d+)[eE][-+]?\d+|\d+\.)$`
fn is_float(text: &str) -> bool {
    let body = text
        .strip_prefix('-')
        .or_else(|| text.strip_prefix('+'))
        .unwrap_or(text);
    if body == "inf" || body == "NaN" {
        return true;
    }
    let bytes = body.as_bytes();
    let digits = |from: usize| {
        bytes[from..]
            .iter()
            .take_while(|b| b.is_ascii_digit())
            .count()
    };
    let exponent = |from: usize| -> bool {
        // [eE][-+]?\d+ to the end
        if !matches!(bytes.get(from), Some(b'e' | b'E')) {
            return false;
        }
        let mut at = from + 1;
        if matches!(bytes.get(at), Some(b'-' | b'+')) {
            at += 1;
        }
        let n = digits(at);
        n > 0 && at + n == bytes.len()
    };
    let whole = digits(0);
    if bytes.get(whole) == Some(&b'.') {
        let fraction = digits(whole + 1);
        let end = whole + 1 + fraction;
        if fraction > 0 {
            // \d*\.\d+ with an optional exponent
            return end == bytes.len() || exponent(end);
        }
        // \d+\.
        return whole > 0 && end == bytes.len();
    }
    // \d+[eE][-+]?\d+
    whole > 0 && exponent(whole)
}

/// An integer's digits as Python's int writes them.
fn integer_digits(text: &str) -> String {
    let (negative, digits) = match text.strip_prefix('-') {
        Some(rest) => (true, rest),
        None => (false, text),
    };
    let trimmed = digits.trim_start_matches('0');
    if trimmed.is_empty() {
        return "0".into();
    }
    if negative {
        format!("-{trimmed}")
    } else {
        trimmed.to_string()
    }
}

/// A value as the column's type gives it.
pub fn value(kind: Kind, field: &Field<'_>) -> PyValue {
    let text = field.text.as_ref();
    if text.is_empty() && !field.quoted {
        return PyValue::Null;
    }
    match kind {
        Kind::Boolean => PyValue::Bool(text.eq_ignore_ascii_case("true")),
        Kind::Integer => PyValue::Int(integer_digits(text)),
        // NaN and infinities are written as null, as the Python source did.
        Kind::Float => text
            .parse::<f64>()
            .map_or_else(|_| PyValue::Str(text.to_string()), PyValue::Float),
        Kind::Null | Kind::Text => PyValue::Str(field.text.clone().into_owned()),
    }
}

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

/// A CSV file's columns: names and types.
#[derive(Debug, Clone, PartialEq)]
pub struct Header {
    pub names: Vec<String>,
    pub kinds: Vec<Kind>,
}

/// The names of the first line, repeated ones renamed as Polars renames them.
fn names(fields: &[Field<'_>]) -> Vec<String> {
    let mut names: Vec<String> = Vec::with_capacity(fields.len());
    for field in fields {
        let name = field.text.as_ref();
        if names.iter().any(|n| n == name) {
            let mut n = 0;
            loop {
                let candidate = format!("{name}_duplicated_{n}");
                if !names.contains(&candidate) {
                    names.push(candidate);
                    break;
                }
                n += 1;
            }
        } else {
            names.push(name.to_string());
        }
    }
    names
}

/// The columns of `text`, typed by every row.
pub fn header(text: &str) -> Result<Header, String> {
    let mut rows = Rows::new(text);
    let mut fields = Vec::new();
    if text.is_empty() || !rows.next_into(&mut fields) {
        return Err("empty CSV".into());
    }
    let names = names(&fields);
    let mut kinds = vec![Kind::Null; names.len()];
    let mut row = 1u64;
    while rows.next_into(&mut fields) {
        row += 1;
        if fields.len() > names.len() {
            return Err(too_long(row, fields.len(), names.len()));
        }
        for (kind, field) in kinds.iter_mut().zip(&fields) {
            if *kind != Kind::Text {
                *kind = kind.merge(kind_of(field));
            }
        }
    }
    Ok(Header { names, kinds })
}

fn too_long(row: u64, fields: usize, columns: usize) -> String {
    format!("line {row} has {fields} fields, more than the header's {columns}")
}

/// Each row's values, in the header's column order (a short row's last ones null).
pub fn for_each_row(
    text: &str,
    header: &Header,
    mut each: impl FnMut(&[PyValue]) -> Result<(), String>,
) -> Result<(), String> {
    let mut rows = Rows::new(text);
    let mut fields = Vec::new();
    rows.next_into(&mut fields);
    let mut values = Vec::with_capacity(header.names.len());
    let mut row = 1u64;
    while rows.next_into(&mut fields) {
        row += 1;
        if fields.len() > header.names.len() {
            return Err(too_long(row, fields.len(), header.names.len()));
        }
        values.clear();
        for (index, kind) in header.kinds.iter().enumerate() {
            values.push(match fields.get(index) {
                Some(field) => value(*kind, field),
                None => PyValue::Null,
            });
        }
        each(&values)?;
    }
    Ok(())
}
