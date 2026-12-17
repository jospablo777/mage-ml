//! JSON values as Python's `json.loads` decodes them, and the two renderings the Python
//! Singer destinations write: `str(value)` inside `CAST('...' AS type)`, and
//! `json.dumps(value)` for objects. Integers keep every digit, floats print as Python's
//! `repr`, strings and keys keep their order; `NaN`, `Infinity` and `-Infinity` are read as
//! Python reads them.

use std::fmt::Write as _;

use crate::SingerError;

#[derive(Debug, Clone, PartialEq)]
pub enum PyValue {
    Null,
    Bool(bool),
    /// The integer's digits, with `-` for negatives and `-0` read as `0`, as Python's `int`.
    Int(String),
    Float(f64),
    /// A `decimal.Decimal` (PostgreSQL's numeric): its digits as PostgreSQL wrote them, which
    /// simplejson's `use_decimal` writes as they are.
    Decimal(String),
    Str(String),
    List(Vec<PyValue>),
    /// Keys in order; a repeated key keeps its first place and its last value, as a dict.
    Dict(Vec<(String, PyValue)>),
}

impl PyValue {
    /// Reads one JSON value (surrounding whitespace allowed).
    pub fn parse(text: &str) -> Result<PyValue, SingerError> {
        Self::parse_with(text, false)
    }

    /// [`PyValue::parse`], with a number a float cannot hold (more significant digits than
    /// a float keeps, as `1234567890123456.78`, or past its range) kept as a
    /// [`PyValue::Decimal`] of its text instead of rounded: for destinations that write the
    /// text, so a `numeric` column gets every digit.
    pub fn parse_exact(text: &str) -> Result<PyValue, SingerError> {
        Self::parse_with(text, true)
    }

    fn parse_with(text: &str, exact: bool) -> Result<PyValue, SingerError> {
        let mut parser = Parser {
            bytes: text.as_bytes(),
            at: 0,
            exact,
        };
        parser.skip_space();
        let value = parser.value(0)?;
        parser.skip_space();
        if parser.at != parser.bytes.len() {
            return Err(parser.error("text after the value"));
        }
        Ok(value)
    }

    pub fn is_null(&self) -> bool {
        matches!(self, PyValue::Null)
    }

    /// A dict's value at `key`.
    pub fn get(&self, key: &str) -> Option<&PyValue> {
        match self {
            PyValue::Dict(pairs) => pairs.iter().find(|(k, _)| k == key).map(|(_, v)| v),
            _ => None,
        }
    }

    /// Takes a dict's value at `key` out, leaving the rest.
    pub fn take(self, key: &str) -> Option<PyValue> {
        match self {
            PyValue::Dict(pairs) => pairs.into_iter().find(|(k, _)| k == key).map(|(_, v)| v),
            _ => None,
        }
    }

    /// Sets a dict's `key`, keeping its place when it is there.
    pub fn set(&mut self, key: &str, value: PyValue) {
        if let PyValue::Dict(pairs) = self {
            match pairs.iter_mut().find(|(k, _)| k == key) {
                Some(pair) => pair.1 = value,
                None => pairs.push((key.to_string(), value)),
            }
        }
    }

    pub fn as_str(&self) -> Option<&str> {
        match self {
            PyValue::Str(s) => Some(s),
            _ => None,
        }
    }

    pub fn as_list(&self) -> Option<&[PyValue]> {
        match self {
            PyValue::List(items) => Some(items),
            _ => None,
        }
    }

    pub fn as_dict(&self) -> Option<&[(String, PyValue)]> {
        match self {
            PyValue::Dict(pairs) => Some(pairs),
            _ => None,
        }
    }

    /// Python truthiness: None, False, 0, 0.0, empty text, list and dict are false.
    pub fn truthy(&self) -> bool {
        match self {
            PyValue::Null => false,
            PyValue::Bool(b) => *b,
            PyValue::Int(digits) => digits != "0",
            PyValue::Float(f) => *f != 0.0,
            PyValue::Decimal(text) => text.parse::<f64>().is_ok_and(|f| f != 0.0),
            PyValue::Str(s) => !s.is_empty(),
            PyValue::List(items) => !items.is_empty(),
            PyValue::Dict(pairs) => !pairs.is_empty(),
        }
    }

    /// Python's `str(value)` for a scalar; None for a list or dict, which destinations
    /// write as JSON.
    pub fn py_str(&self) -> Option<String> {
        Some(match self {
            PyValue::Null => "None".into(),
            PyValue::Bool(true) => "True".into(),
            PyValue::Bool(false) => "False".into(),
            PyValue::Int(digits) => digits.clone(),
            PyValue::Float(f) => float_str(*f),
            PyValue::Decimal(text) => text.clone(),
            PyValue::Str(s) => s.clone(),
            PyValue::List(_) | PyValue::Dict(_) => return None,
        })
    }

    /// Python's `str(value)` for any value: a list or dict as its `repr()`.
    pub fn py_str_any(&self) -> String {
        match self {
            PyValue::List(_) | PyValue::Dict(_) => self.py_repr(),
            scalar => scalar.py_str().expect("a scalar"),
        }
    }

    /// Python's `repr(value)`.
    pub fn py_repr(&self) -> String {
        let mut out = String::new();
        self.py_repr_into(&mut out);
        out
    }

    fn py_repr_into(&self, out: &mut String) {
        match self {
            PyValue::Str(s) => str_repr(s, out),
            PyValue::Decimal(text) => {
                out.push_str("Decimal('");
                out.push_str(text);
                out.push_str("')");
            }
            PyValue::List(items) => {
                out.push('[');
                for (i, item) in items.iter().enumerate() {
                    if i > 0 {
                        out.push_str(", ");
                    }
                    item.py_repr_into(out);
                }
                out.push(']');
            }
            PyValue::Dict(pairs) => {
                out.push('{');
                for (i, (key, value)) in pairs.iter().enumerate() {
                    if i > 0 {
                        out.push_str(", ");
                    }
                    str_repr(key, out);
                    out.push_str(": ");
                    value.py_repr_into(out);
                }
                out.push('}');
            }
            scalar => out.push_str(&scalar.py_str().expect("a scalar")),
        }
    }

    /// Python's `json.dumps(value)`: ASCII only, `", "` and `": "` separators.
    pub fn dumps(&self) -> String {
        let mut out = String::new();
        self.dumps_into(&mut out);
        out
    }

    pub fn dumps_into(&self, out: &mut String) {
        self.dumps_with(out, false);
    }

    /// As the Python sources write messages: simplejson with `ignore_nan` (NaN and
    /// infinities as null) and `use_decimal`.
    pub fn simplejson(&self) -> String {
        let mut out = String::new();
        self.dumps_with(&mut out, true);
        out
    }

    pub fn simplejson_into(&self, out: &mut String) {
        self.dumps_with(out, true);
    }

    fn dumps_with(&self, out: &mut String, ignore_nan: bool) {
        match self {
            PyValue::Null => out.push_str("null"),
            PyValue::Bool(true) => out.push_str("true"),
            PyValue::Bool(false) => out.push_str("false"),
            PyValue::Int(digits) => out.push_str(digits),
            PyValue::Float(f) if ignore_nan && !f.is_finite() => out.push_str("null"),
            PyValue::Float(f) => out.push_str(&float_json(*f)),
            PyValue::Decimal(text) => out.push_str(text),
            PyValue::Str(s) => dumps_str(s, out),
            PyValue::List(items) => {
                out.push('[');
                for (i, item) in items.iter().enumerate() {
                    if i > 0 {
                        out.push_str(", ");
                    }
                    item.dumps_with(out, ignore_nan);
                }
                out.push(']');
            }
            PyValue::Dict(pairs) => {
                out.push('{');
                for (i, (key, value)) in pairs.iter().enumerate() {
                    if i > 0 {
                        out.push_str(", ");
                    }
                    dumps_str(key, out);
                    out.push_str(": ");
                    value.dumps_with(out, ignore_nan);
                }
                out.push('}');
            }
        }
    }

    /// The key Python's `json.dumps(value, sort_keys=True)` gives, which destinations use to
    /// tell keys apart (`latest_by_key`).
    /// `json.dumps(value, sort_keys=True, separators=(',', ':'))`: keys sorted, no spaces,
    /// text in ASCII (`\u00f1`), floats as Python writes them.
    pub fn compact_sorted_dumps(&self) -> String {
        let mut out = String::new();
        self.compact_sorted_into(&mut out);
        out
    }

    fn compact_sorted_into(&self, out: &mut String) {
        match self {
            PyValue::List(items) => {
                out.push('[');
                for (i, item) in items.iter().enumerate() {
                    if i > 0 {
                        out.push(',');
                    }
                    item.compact_sorted_into(out);
                }
                out.push(']');
            }
            PyValue::Dict(pairs) => {
                let mut sorted: Vec<&(String, PyValue)> = pairs.iter().collect();
                sorted.sort_by(|a, b| a.0.cmp(&b.0));
                out.push('{');
                for (i, (key, value)) in sorted.into_iter().enumerate() {
                    if i > 0 {
                        out.push(',');
                    }
                    dumps_str(key, out);
                    out.push(':');
                    value.compact_sorted_into(out);
                }
                out.push('}');
            }
            other => other.dumps_into(out),
        }
    }

    pub fn sorted_dumps(&self) -> String {
        match self {
            PyValue::List(items) => {
                let inner: Vec<String> = items.iter().map(PyValue::sorted_dumps).collect();
                format!("[{}]", inner.join(", "))
            }
            PyValue::Dict(pairs) => {
                let mut sorted: Vec<&(String, PyValue)> = pairs.iter().collect();
                // Python sorts str keys by code point; Rust's str order is the same.
                sorted.sort_by(|a, b| a.0.cmp(&b.0));
                let inner: Vec<String> = sorted
                    .iter()
                    .map(|(k, v)| {
                        let mut key = String::new();
                        dumps_str(k, &mut key);
                        format!("{key}: {}", v.sorted_dumps())
                    })
                    .collect();
                format!("{{{}}}", inner.join(", "))
            }
            other => other.dumps(),
        }
    }
}

/// Python's `repr(float)`, which `str()` also gives.
/// `repr()` of a str (CPython's `unicode_repr`): single quotes unless the text has one and
/// no double quote; the quote, backslash, tab, newline and carriage return escaped; other
/// characters `isprintable()` is false for as `\xhh`, `\uhhhh` or `\Uhhhhhhhh`.
fn str_repr(text: &str, out: &mut String) {
    let quote = if text.contains('\'') && !text.contains('"') {
        '"'
    } else {
        '\''
    };
    out.push(quote);
    for c in text.chars() {
        match c {
            c if c == quote || c == '\\' => {
                out.push('\\');
                out.push(c);
            }
            '\t' => out.push_str("\\t"),
            '\n' => out.push_str("\\n"),
            '\r' => out.push_str("\\r"),
            c if (c as u32) < 0x20 || c as u32 == 0x7f => {
                let _ = write!(out, "\\x{:02x}", c as u32);
            }
            c if c.is_ascii() || crate::names::is_python_printable(c) => out.push(c),
            c if (c as u32) <= 0xff => {
                let _ = write!(out, "\\x{:02x}", c as u32);
            }
            c if (c as u32) <= 0xffff => {
                let _ = write!(out, "\\u{:04x}", c as u32);
            }
            c => {
                let _ = write!(out, "\\U{:08x}", c as u32);
            }
        }
    }
    out.push(quote);
}

/// Python's `str(Decimal)` (to-scientific-string) of `digits` × 10^`exponent`: positional when
/// the exponent is not positive and the adjusted exponent is -6 or more, scientific otherwise
/// (`1E-7`, `1.00E+3`, `0E-9`).
pub fn decimal_string(negative: bool, digits: &str, exponent: i64) -> String {
    let adjusted = exponent + i64::try_from(digits.len()).unwrap_or(i64::MAX) - 1;
    let body = if exponent <= 0 && adjusted >= -6 {
        if exponent == 0 {
            digits.to_string()
        } else {
            let point = i64::try_from(digits.len()).unwrap_or(i64::MAX) + exponent;
            if let Ok(point) = usize::try_from(point)
                && point > 0
            {
                format!("{}.{}", &digits[..point], &digits[point..])
            } else {
                format!(
                    "0.{}{digits}",
                    "0".repeat(usize::try_from(-point).unwrap_or(0))
                )
            }
        }
    } else {
        let mantissa = if digits.len() > 1 {
            format!("{}.{}", &digits[..1], &digits[1..])
        } else {
            digits.to_string()
        };
        let sign = if adjusted >= 0 { "+" } else { "-" };
        format!("{mantissa}E{sign}{}", adjusted.abs())
    };
    if negative { format!("-{body}") } else { body }
}

/// Whether `value`, the float a JSON number's `text` reads as, is that number: a text of 15
/// significant digits or fewer always is; a longer one is when the float's shortest digits
/// are its digits.
fn holds(text: &str, value: f64) -> bool {
    significant_digits(text) <= 15 || decimal_parts(text) == decimal_parts(&float_repr(value))
}

/// The mantissa of a decimal number's text (before any exponent), without its sign.
fn mantissa(text: &str) -> &str {
    let unsigned = text.strip_prefix('-').unwrap_or(text);
    unsigned
        .find(['e', 'E'])
        .map_or(unsigned, |at| &unsigned[..at])
}

/// How many significant digits a decimal number's text has: its digits from the first
/// that is not zero to the last that is not zero.
fn significant_digits(text: &str) -> usize {
    let digits = mantissa(text).bytes().filter(u8::is_ascii_digit);
    let mut count = 0;
    let mut since_last = 0;
    for digit in digits {
        if count == 0 && digit == b'0' {
            continue;
        }
        count += 1;
        since_last = if digit == b'0' { since_last + 1 } else { 0 };
    }
    count - since_last
}

/// A decimal number's text as its sign, its significant digits and where the decimal point
/// goes: the value is `0.digits` times ten to the `point`. Zero is `(false, "", 0)`.
fn decimal_parts(text: &str) -> (bool, String, i64) {
    let unsigned = text.strip_prefix('-').unwrap_or(text);
    let exponent = unsigned
        .find(['e', 'E'])
        .map_or(0, |at| unsigned[at + 1..].parse::<i64>().unwrap_or(0));
    let mantissa = mantissa(text);
    let whole = mantissa
        .split_once('.')
        .map_or(mantissa, |(whole, _)| whole);
    let all: String = mantissa.chars().filter(char::is_ascii_digit).collect();
    let leading = all.len() - all.trim_start_matches('0').len();
    let digits = all.trim_start_matches('0').trim_end_matches('0');
    if digits.is_empty() {
        return (false, String::new(), 0);
    }
    let point =
        i64::try_from(whole.len()).unwrap_or(i64::MAX) - i64::try_from(leading).unwrap_or(i64::MAX);
    (
        text.starts_with('-'),
        digits.to_string(),
        point.saturating_add(exponent),
    )
}

pub fn float_str(f: f64) -> String {
    if f.is_nan() {
        return "nan".into();
    }
    if f.is_infinite() {
        return if f > 0.0 { "inf".into() } else { "-inf".into() };
    }
    float_repr(f)
}

/// A float as `json.dumps` writes it.
pub fn float_json(f: f64) -> String {
    if f.is_nan() {
        return "NaN".into();
    }
    if f.is_infinite() {
        return if f > 0.0 {
            "Infinity".into()
        } else {
            "-Infinity".into()
        };
    }
    float_repr(f)
}

/// The shortest digits that read back as `f` (ryu and Python's dtoa agree on them), laid
/// out as Python's `float_repr_style = 'short'`: positional when the decimal point falls
/// within -4 < decpt <= 16, scientific with a signed exponent of two or more digits
/// otherwise, `.0` added to integral positional values.
fn float_repr(f: f64) -> String {
    let negative = f.is_sign_negative();
    let mut buffer = ryu::Buffer::new();
    let text = buffer.format_finite(f.abs());
    let (mantissa, exponent) = match text.split_once('e') {
        Some((m, e)) => (m, e.parse::<i32>().unwrap_or(0)),
        None => (text, 0),
    };
    let (int_part, frac_part) = mantissa.split_once('.').unwrap_or((mantissa, ""));
    let all: String = format!("{int_part}{frac_part}");
    let leading = all.bytes().take_while(|b| *b == b'0').count();
    let digits = all[leading..].trim_end_matches('0');
    let sign = if negative { "-" } else { "" };
    if digits.is_empty() {
        return format!("{sign}0.0");
    }
    let decpt = i32::try_from(int_part.len()).unwrap_or(i32::MAX)
        - i32::try_from(leading).unwrap_or(i32::MAX)
        + exponent;
    let n = i32::try_from(digits.len()).unwrap_or(i32::MAX);
    if -4 < decpt && decpt <= 16 {
        if decpt <= 0 {
            format!(
                "{sign}0.{}{digits}",
                "0".repeat(usize::try_from(-decpt).unwrap_or(0))
            )
        } else if decpt >= n {
            format!(
                "{sign}{digits}{}.0",
                "0".repeat(usize::try_from(decpt - n).unwrap_or(0))
            )
        } else {
            let (a, b) = digits.split_at(usize::try_from(decpt).unwrap_or(0));
            format!("{sign}{a}.{b}")
        }
    } else {
        let (first, rest) = digits.split_at(1);
        let exp = decpt - 1;
        let exp_sign = if exp < 0 { '-' } else { '+' };
        let dot = if rest.is_empty() {
            String::new()
        } else {
            format!(".{rest}")
        };
        format!("{sign}{first}{dot}e{exp_sign}{:02}", exp.abs())
    }
}

/// A string as `json.dumps` writes it with `ensure_ascii`: printable ASCII as it is, the
/// rest as `\uXXXX` (lowercase hex, surrogate pairs past U+FFFF).
fn dumps_str(s: &str, out: &mut String) {
    out.push('"');
    for c in s.chars() {
        match c {
            '"' => out.push_str("\\\""),
            '\\' => out.push_str("\\\\"),
            '\n' => out.push_str("\\n"),
            '\r' => out.push_str("\\r"),
            '\t' => out.push_str("\\t"),
            '\u{8}' => out.push_str("\\b"),
            '\u{c}' => out.push_str("\\f"),
            ' '..='~' => out.push(c),
            _ => {
                let mut units = [0u16; 2];
                for unit in c.encode_utf16(&mut units) {
                    let _ = write!(out, "\\u{unit:04x}");
                }
            }
        }
    }
    out.push('"');
}

/// Deeper than this, a value is refused rather than risk the stack.
const MAX_DEPTH: usize = 512;

struct Parser<'a> {
    bytes: &'a [u8],
    at: usize,
    /// Numbers a float cannot hold are read as their text ([`PyValue::parse_exact`]).
    exact: bool,
}

impl Parser<'_> {
    fn error(&self, what: &str) -> SingerError {
        SingerError::Json(format!("{what} at byte {}", self.at))
    }

    fn skip_space(&mut self) {
        while let Some(b' ' | b'\t' | b'\n' | b'\r') = self.bytes.get(self.at) {
            self.at += 1;
        }
    }

    fn literal(&mut self, word: &str, value: PyValue) -> Result<PyValue, SingerError> {
        if self.bytes[self.at..].starts_with(word.as_bytes()) {
            self.at += word.len();
            Ok(value)
        } else {
            Err(self.error("an unknown word"))
        }
    }

    fn value(&mut self, depth: usize) -> Result<PyValue, SingerError> {
        if depth > MAX_DEPTH {
            return Err(self.error("a value nested too deep"));
        }
        match self.bytes.get(self.at) {
            None => Err(self.error("the end of the text where a value was expected")),
            Some(b'n') => self.literal("null", PyValue::Null),
            Some(b't') => self.literal("true", PyValue::Bool(true)),
            Some(b'f') => self.literal("false", PyValue::Bool(false)),
            Some(b'N') => self.literal("NaN", PyValue::Float(f64::NAN)),
            Some(b'I') => self.literal("Infinity", PyValue::Float(f64::INFINITY)),
            Some(b'"') => Ok(PyValue::Str(self.string()?)),
            Some(b'[') => {
                self.at += 1;
                let mut items = Vec::new();
                self.skip_space();
                if self.bytes.get(self.at) == Some(&b']') {
                    self.at += 1;
                    return Ok(PyValue::List(items));
                }
                loop {
                    self.skip_space();
                    items.push(self.value(depth + 1)?);
                    self.skip_space();
                    match self.bytes.get(self.at) {
                        Some(b',') => self.at += 1,
                        Some(b']') => {
                            self.at += 1;
                            return Ok(PyValue::List(items));
                        }
                        _ => return Err(self.error("a list without , or ]")),
                    }
                }
            }
            Some(b'{') => {
                self.at += 1;
                let mut pairs: Vec<(String, PyValue)> = Vec::new();
                self.skip_space();
                if self.bytes.get(self.at) == Some(&b'}') {
                    self.at += 1;
                    return Ok(PyValue::Dict(pairs));
                }
                loop {
                    self.skip_space();
                    if self.bytes.get(self.at) != Some(&b'"') {
                        return Err(self.error("an object key that is not a string"));
                    }
                    let key = self.string()?;
                    self.skip_space();
                    if self.bytes.get(self.at) != Some(&b':') {
                        return Err(self.error("an object key without :"));
                    }
                    self.at += 1;
                    self.skip_space();
                    let value = self.value(depth + 1)?;
                    match pairs.iter_mut().find(|(k, _)| *k == key) {
                        Some(pair) => pair.1 = value,
                        None => pairs.push((key, value)),
                    }
                    self.skip_space();
                    match self.bytes.get(self.at) {
                        Some(b',') => self.at += 1,
                        Some(b'}') => {
                            self.at += 1;
                            return Ok(PyValue::Dict(pairs));
                        }
                        _ => return Err(self.error("an object without , or }")),
                    }
                }
            }
            Some(b'-') if self.bytes[self.at..].starts_with(b"-Infinity") => {
                self.at += "-Infinity".len();
                Ok(PyValue::Float(f64::NEG_INFINITY))
            }
            Some(b'-' | b'0'..=b'9') => self.number(),
            Some(_) => Err(self.error("an unexpected character")),
        }
    }

    fn digits(&mut self) -> usize {
        let start = self.at;
        while let Some(b'0'..=b'9') = self.bytes.get(self.at) {
            self.at += 1;
        }
        self.at - start
    }

    fn number(&mut self) -> Result<PyValue, SingerError> {
        let start = self.at;
        let negative = self.bytes[self.at] == b'-';
        if negative {
            self.at += 1;
        }
        let int_start = self.at;
        let int_len = self.digits();
        if int_len == 0 || (int_len > 1 && self.bytes[int_start] == b'0') {
            return Err(self.error("a number"));
        }
        let mut float = false;
        if self.bytes.get(self.at) == Some(&b'.') {
            self.at += 1;
            if self.digits() == 0 {
                return Err(self.error("a number without digits after ."));
            }
            float = true;
        }
        if let Some(b'e' | b'E') = self.bytes.get(self.at) {
            self.at += 1;
            if let Some(b'+' | b'-') = self.bytes.get(self.at) {
                self.at += 1;
            }
            if self.digits() == 0 {
                return Err(self.error("a number without an exponent"));
            }
            float = true;
        }
        let text = std::str::from_utf8(&self.bytes[start..self.at]).expect("ASCII");
        if float {
            let value = text.parse::<f64>().map_err(|_| self.error("a number"))?;
            if self.exact && !(value.is_finite() && holds(text, value)) {
                return Ok(PyValue::Decimal(text.to_string()));
            }
            Ok(PyValue::Float(value))
        } else {
            let digits = &text[usize::from(negative)..];
            Ok(PyValue::Int(if negative && digits != "0" {
                format!("-{digits}")
            } else {
                digits.to_string()
            }))
        }
    }

    fn hex4(&mut self) -> Result<u16, SingerError> {
        let Some(hex) = self.bytes.get(self.at..self.at + 4) else {
            return Err(self.error("a short \\u escape"));
        };
        let text = std::str::from_utf8(hex).map_err(|_| self.error("a \\u escape"))?;
        let unit = u16::from_str_radix(text, 16).map_err(|_| self.error("a \\u escape"))?;
        self.at += 4;
        Ok(unit)
    }

    fn string(&mut self) -> Result<String, SingerError> {
        self.at += 1;
        let mut out = String::new();
        loop {
            let start = self.at;
            while let Some(&b) = self.bytes.get(self.at) {
                if b == b'"' || b == b'\\' || b < 0x20 {
                    break;
                }
                self.at += 1;
            }
            out.push_str(
                std::str::from_utf8(&self.bytes[start..self.at])
                    .map_err(|_| self.error("text that is not UTF-8"))?,
            );
            match self.bytes.get(self.at) {
                Some(b'"') => {
                    self.at += 1;
                    return Ok(out);
                }
                Some(b'\\') => {
                    self.at += 1;
                    let Some(&escape) = self.bytes.get(self.at) else {
                        return Err(self.error("an escape at the end"));
                    };
                    self.at += 1;
                    match escape {
                        b'"' => out.push('"'),
                        b'\\' => out.push('\\'),
                        b'/' => out.push('/'),
                        b'b' => out.push('\u{8}'),
                        b'f' => out.push('\u{c}'),
                        b'n' => out.push('\n'),
                        b'r' => out.push('\r'),
                        b't' => out.push('\t'),
                        b'u' => {
                            let unit = self.hex4()?;
                            let c = if (0xD800..0xDC00).contains(&unit)
                                && self.bytes[self.at..].starts_with(b"\\u")
                            {
                                let save = self.at;
                                self.at += 2;
                                let low = self.hex4()?;
                                if (0xDC00..0xE000).contains(&low) {
                                    let code = 0x10000
                                        + ((u32::from(unit) - 0xD800) << 10)
                                        + (u32::from(low) - 0xDC00);
                                    char::from_u32(code)
                                } else {
                                    self.at = save;
                                    None
                                }
                            } else {
                                char::from_u32(u32::from(unit))
                            };
                            // A lone surrogate, which Python keeps and Rust cannot hold.
                            out.push(c.unwrap_or('\u{FFFD}'));
                        }
                        _ => return Err(self.error("an unknown escape")),
                    }
                }
                // Python's json.loads (strict) refuses raw control characters too.
                Some(_) => return Err(self.error("a control character in a string")),
                None => return Err(self.error("a string without its closing quote")),
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Numbers a float cannot hold keep their digits when read exactly; the others are
    /// floats, as Python's json reads them. A plain read is as before.
    #[test]
    fn exact_reads_keep_the_digits_a_float_cannot_hold() {
        let kept = [
            "1234567890123456.78",
            "9999999999999999.99",
            "12345678901234567890.1234567890",
            "-0.12345678901234567891",
            "1e400",
            "1.00000000000000000001",
        ];
        for text in kept {
            assert_eq!(
                PyValue::parse_exact(text).unwrap(),
                PyValue::Decimal(text.into()),
                "{text}"
            );
            assert!(
                matches!(PyValue::parse(text).unwrap(), PyValue::Float(_)),
                "{text}"
            );
        }
        let floats = [
            ("0.1", 0.1),
            ("2.50", 2.5),
            ("-0.07", -0.07),
            ("1e-30", 1e-30),
            ("1.7976931348623157e308", f64::MAX),
            ("0.30000000000000004", 0.300_000_000_000_000_04),
            ("12345678901234567000.0", 1.234_567_890_123_456_7e19),
            ("123456789012345.6", 123_456_789_012_345.6),
        ];
        for (text, value) in floats {
            assert_eq!(
                PyValue::parse_exact(text).unwrap(),
                PyValue::Float(value),
                "{text}"
            );
        }
        // Integers keep their digits in both reads.
        assert_eq!(
            PyValue::parse_exact("123456789012345678901234567890").unwrap(),
            PyValue::Int("123456789012345678901234567890".into())
        );
        let record = PyValue::parse_exact(r#"{"a": [1.5, 1234567890123456.78]}"#).unwrap();
        assert_eq!(
            record.get("a"),
            Some(&PyValue::List(vec![
                PyValue::Float(1.5),
                PyValue::Decimal("1234567890123456.78".into())
            ]))
        );
    }

    #[test]
    fn significant_digits_and_decimal_parts() {
        assert_eq!(significant_digits("0.000120"), 2);
        assert_eq!(significant_digits("100"), 1);
        assert_eq!(significant_digits("-1.0e5"), 1);
        assert_eq!(significant_digits("0"), 0);
        assert_eq!(decimal_parts("0.07"), (false, "7".into(), -1));
        assert_eq!(decimal_parts("-123.450"), (true, "12345".into(), 3));
        assert_eq!(decimal_parts("1e+16"), (false, "1".into(), 17));
        assert_eq!(decimal_parts("0.0"), (false, String::new(), 0));
        assert_eq!(
            decimal_parts("12345678901234567000.0"),
            decimal_parts("1.2345678901234567e+19")
        );
    }

    /// `str()` of every fixture value: lists and dicts as `repr()`.
    #[test]
    fn str_of_any_value_is_pythons() {
        let path = concat!(env!("CARGO_MANIFEST_DIR"), "/tests/golden/values.json");
        let cases: serde_json::Value =
            serde_json::from_str(&std::fs::read_to_string(path).unwrap()).unwrap();
        for case in cases.as_array().unwrap() {
            let raw = case["json"].as_str().unwrap();
            assert_eq!(
                PyValue::parse(raw).unwrap().py_str_any(),
                case["str"].as_str().unwrap(),
                "{raw}"
            );
        }
        let odd = PyValue::Str("a\u{0}\u{a0}\u{2028}🚀\u{e000}\\'\"".into());
        assert_eq!(odd.py_repr(), r#"'a\x00\xa0\u2028🚀\ue000\\\'"'"#);
        assert_eq!(PyValue::Str("it's".into()).py_repr(), r#""it's""#);
    }

    #[test]
    fn values_render_as_python_renders_them() {
        let cases: serde_json::Value =
            serde_json::from_str(include_str!("../tests/golden/values.json")).unwrap();
        for case in cases.as_array().unwrap() {
            let raw = case["json"].as_str().unwrap();
            let value = PyValue::parse(raw).unwrap();
            assert_eq!(
                value.dumps(),
                case["dumps"].as_str().unwrap(),
                "dumps of {raw}"
            );
            if let Some(text) = value.py_str() {
                assert_eq!(text, case["str"].as_str().unwrap(), "str of {raw}");
            }
        }
    }

    /// Parses Python's `float.hex()` form (`-0x1.8p+3`, `0x0.0p+0`).
    fn from_hex(text: &str) -> f64 {
        let (sign, rest) = match text.strip_prefix('-') {
            Some(rest) => (-1.0, rest),
            None => (1.0, text),
        };
        let rest = rest.strip_prefix("0x").unwrap();
        let (mantissa, exponent) = rest.split_once('p').unwrap();
        let (int, frac) = mantissa.split_once('.').unwrap_or((mantissa, ""));
        let mut bits = u64::from_str_radix(int, 16).unwrap() as f64;
        let mut scale = 1.0 / 16.0;
        for digit in frac.chars() {
            bits += f64::from(digit.to_digit(16).unwrap()) * scale;
            scale /= 16.0;
        }
        let exponent: i32 = exponent.parse().unwrap();
        // Two steps keep subnormals exact.
        sign * bits * 2f64.powi(exponent / 2) * 2f64.powi(exponent - exponent / 2)
    }

    #[test]
    fn three_thousand_floats_print_as_python_repr() {
        let cases: Vec<(String, String)> =
            serde_json::from_str(include_str!("../tests/golden/floats.json")).unwrap();
        assert!(cases.len() >= 3000);
        for (hex, expected) in cases {
            let value = from_hex(&hex);
            assert_eq!(float_str(value), expected, "{hex}");
            // And JSON text of the repr reads back as the same float.
            assert_eq!(
                PyValue::parse(&expected).unwrap().py_str().unwrap(),
                expected
            );
        }
    }

    #[test]
    fn python_only_tokens_and_bad_json() {
        assert_eq!(PyValue::parse("NaN").unwrap().dumps(), "NaN");
        assert_eq!(
            PyValue::parse("-Infinity").unwrap().py_str().unwrap(),
            "-inf"
        );
        assert_eq!(PyValue::parse("1e400").unwrap().dumps(), "Infinity");
        assert_eq!(
            PyValue::parse(r#"{"a": 1, "b": 2, "a": 3}"#)
                .unwrap()
                .dumps(),
            r#"{"a": 3, "b": 2}"#
        );
        for bad in [
            "01",
            "1.",
            "[1,",
            "{\"a\" 1}",
            "\"\u{1}\"",
            "tru",
            "1 2",
            "-",
            "",
        ] {
            assert!(PyValue::parse(bad).is_err(), "{bad:?}");
        }
        let deep = format!("{}{}", "[".repeat(600), "]".repeat(600));
        assert!(PyValue::parse(&deep).is_err());
    }

    #[test]
    fn floats_print_as_python_repr_across_magnitudes() {
        // Python: repr(float(x)) for these, checked by hand against CPython 3.12.
        for (value, expected) in [
            (1e22, "1e+22"),
            (1e-7, "1e-07"),
            (123.456, "123.456"),
            (-0.5, "-0.5"),
            (1e16 - 2.0, "9999999999999998.0"),
            (0.001, "0.001"),
            (2.0f64.powi(60), "1.152921504606847e+18"),
            (f64::MIN_POSITIVE, "2.2250738585072014e-308"),
        ] {
            assert_eq!(float_str(value), expected);
        }
    }
}
