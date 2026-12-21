//! Records as the Python destinations prepare and write them (`destinations/base.py`
//! `__prepare_record`, `sql/utils.py` `build_insert_command` and `latest_by_key`), and as
//! PostgreSQL's COPY text reads them.
//!
//! Kept as Python has them: an array column's string is parsed (JSON, else a Python
//! literal) only when the column's `type` is the string `array` or an `anyOf` names it
//! (a `type` list is skipped, as `prop_types.append(list)` does); at insert time a string in
//! an array column is read as a Python literal; a string, dict or other value where an
//! array goes is iterated as Python iterates it (characters, keys) or refused.

use crate::schema::{Column, types_of};
use crate::{PyValue, SingerError};

/// `__prepare_record` for one record of a stream: `only_schema` keeps the schema's
/// columns alone (a destination given the stream in its catalog).
pub fn prepare(
    record: &PyValue,
    schema: &PyValue,
    only_schema: bool,
) -> Result<PyValue, SingerError> {
    prepare_owned(record.clone(), schema, &array_columns(schema), only_schema)
}

/// The schema's columns whose arrays `__prepare_record` parses: those whose `type` is the
/// string `array` or whose `anyOf` names it. Worked out once per schema.
pub fn array_columns(schema: &PyValue) -> Vec<String> {
    schema
        .get("properties")
        .and_then(PyValue::as_dict)
        .unwrap_or_default()
        .iter()
        .filter(|(_, property)| mentions_array(property))
        .map(|(name, _)| name.clone())
        .collect()
}

/// [`prepare`] on a record it may change in place; `array_columns` from [`array_columns`].
pub fn prepare_owned(
    record: PyValue,
    schema: &PyValue,
    array_columns: &[String],
    only_schema: bool,
) -> Result<PyValue, SingerError> {
    let PyValue::Dict(mut pairs) = record else {
        return Err(SingerError::Invalid("A record is not an object.".into()));
    };
    let properties = schema.get("properties");
    if only_schema {
        pairs.retain(|(k, _)| properties.and_then(|p| p.get(k)).is_some());
    }
    if array_columns.is_empty() {
        return Ok(PyValue::Dict(pairs));
    }
    for (key, value) in &mut pairs {
        if !array_columns.iter().any(|c| c == key) || !value.truthy() {
            continue;
        }
        let property = properties
            .and_then(|p| p.get(key))
            .expect("a schema column");
        let new_value = match &*value {
            PyValue::List(items) => {
                let Some(item_schema) = property.get("items").filter(|i| i.truthy()) else {
                    continue;
                };
                if !item_types(item_schema)?.iter().any(|t| t == "object") {
                    continue;
                }
                let mut parsed = Vec::with_capacity(items.len());
                for item in items {
                    parsed.push(match item {
                        PyValue::Str(s) => PyValue::parse(s).map_err(|e| {
                            SingerError::Invalid(format!(
                                "Column {key}: an item {s:?} of a list of objects is not JSON ({e})."
                            ))
                        })?,
                        other => other.clone(),
                    });
                }
                PyValue::List(parsed)
            }
            PyValue::Str(s) => match PyValue::parse(s) {
                Ok(parsed) => parsed,
                Err(_) => literal_eval(s).map_err(|e| {
                    SingerError::Invalid(format!(
                        "Column {key}: {s:?} is neither JSON nor a Python literal ({e})."
                    ))
                })?,
            },
            _ => continue,
        };
        *value = new_value;
    }
    Ok(PyValue::Dict(pairs))
}

/// Python's `'array' in prop_types`, where `prop_types` holds `type` as it is (a list is
/// one element) and each `anyOf` type (a list's names spread).
fn mentions_array(property: &PyValue) -> bool {
    if property.get("type").and_then(PyValue::as_str) == Some("array") {
        return true;
    }
    property
        .get("anyOf")
        .and_then(PyValue::as_list)
        .unwrap_or_default()
        .iter()
        .any(|option| types_of(option.get("type")).iter().any(|t| t == "array"))
}

/// An items schema's types as `__prepare_record` gathers them: `type` as one element,
/// each `anyOf`'s `type` (which must be there, as Python indexes it).
fn item_types(items: &PyValue) -> Result<Vec<String>, SingerError> {
    let mut out = Vec::new();
    if let Some(PyValue::Str(s)) = items.get("type") {
        out.push(s.clone());
    }
    for option in items
        .get("anyOf")
        .and_then(PyValue::as_list)
        .unwrap_or_default()
    {
        match option.get("type") {
            Some(t) => out.extend(types_of(Some(t))),
            None => {
                return Err(SingerError::Invalid("An items anyOf has no type.".into()));
            }
        }
    }
    Ok(out)
}

/// What PostgreSQL gets for a column's value.
#[derive(Debug, Clone, PartialEq)]
pub enum Cell {
    Null,
    /// Text the column's type (the mapped one) reads, as `CAST('text' AS type)` did.
    Text(String),
    /// An array's text, which the target column reads as it is.
    Array(String),
}

/// `build_insert_command` for one column of a prepared record.
pub fn cell(column: &Column, value: Option<&PyValue>) -> Result<Cell, SingerError> {
    let Some(value) = value.filter(|v| !v.is_null()) else {
        return Ok(Cell::Null);
    };
    if column.is_array() {
        let evaluated;
        let value = match value {
            PyValue::Str(s) => {
                evaluated = literal_eval(s).map_err(|e| {
                    SingerError::Invalid(format!(
                        "Column {}: {s:?} is not a Python literal ({e}).",
                        column.name
                    ))
                })?;
                &evaluated
            }
            other => other,
        };
        let items: Vec<PyValue> = match value {
            PyValue::List(items) => items.clone(),
            PyValue::Str(s) => s.chars().map(|c| PyValue::Str(c.to_string())).collect(),
            PyValue::Dict(pairs) => pairs.iter().map(|(k, _)| PyValue::Str(k.clone())).collect(),
            other => {
                return Err(SingerError::Invalid(format!(
                    "Column {} is an array; {} is not.",
                    column.name,
                    other.dumps()
                )));
            }
        };
        return Ok(Cell::Array(crate::postgres::array_text(column, &items)));
    }
    let json =
        matches!(value, PyValue::Dict(_) | PyValue::List(_)) || column.singer_type == "object";
    Ok(Cell::Text(if json {
        value.dumps()
    } else {
        value.py_str().expect("a scalar")
    }))
}

/// Appends a column's value to a COPY text row: the text [`cell`] gives, escaped, with no
/// copy in between for the common values (numbers, booleans, text).
/// A float's shortest text with `scale` decimals, as the source's exact column had it: a
/// JSON reader makes 1.10 the float 1.1, and PostgreSQL's `numeric` keeps the scale of the
/// text it reads, so 1.10 was stored as 1.1. Only zeros are added; None for a text with
/// more decimals than the scale or with an exponent, which is written as it is.
fn at_scale(text: &str, scale: u8) -> Option<String> {
    if text.contains(['e', 'E']) {
        return None;
    }
    let (whole, fraction) = text.split_once('.')?;
    let fraction = fraction.trim_end_matches('0');
    let scale = usize::from(scale);
    if fraction.len() > scale {
        return None;
    }
    Some(if scale == 0 {
        whole.to_string()
    } else {
        format!("{whole}.{fraction:0<scale$}")
    })
}

pub fn write_cell(
    column: &Column,
    value: Option<&PyValue>,
    out: &mut Vec<u8>,
) -> Result<(), SingerError> {
    let value = match value {
        None | Some(PyValue::Null) => {
            out.extend_from_slice(b"\\N");
            return Ok(());
        }
        Some(value) => value,
    };
    if column.is_array() || column.singer_type == "object" {
        return match cell(column, Some(value))? {
            Cell::Null => {
                out.extend_from_slice(b"\\N");
                Ok(())
            }
            Cell::Text(text) | Cell::Array(text) => {
                copy_text(Some(&text), out);
                Ok(())
            }
        };
    }
    match value {
        PyValue::Int(digits) | PyValue::Decimal(digits) => out.extend_from_slice(digits.as_bytes()),
        PyValue::Bool(true) => out.extend_from_slice(b"True"),
        PyValue::Bool(false) => out.extend_from_slice(b"False"),
        PyValue::Float(f) => {
            let text = crate::pyvalue::float_str(*f);
            match column.scale.and_then(|scale| at_scale(&text, scale)) {
                Some(scaled) => out.extend_from_slice(scaled.as_bytes()),
                None => out.extend_from_slice(text.as_bytes()),
            }
        }
        PyValue::Str(s) => copy_text(Some(s), out),
        other => copy_text(Some(&other.dumps()), out),
    }
    Ok(())
}

/// `latest_by_key`: the last record of each key, in the order their last records came. A
/// record marked deleted takes the values it lacks from the earlier record of its key.
pub fn latest_by_key(
    records: Vec<PyValue>,
    keys: &[String],
    deleted_column: Option<&str>,
) -> Vec<PyValue> {
    if keys.is_empty() {
        return records;
    }
    let mut latest: std::collections::HashMap<Vec<String>, (usize, PyValue)> =
        std::collections::HashMap::with_capacity(records.len());
    for (seq, record) in records.into_iter().enumerate() {
        let key: Vec<String> = keys
            .iter()
            .map(|k| record.get(k).unwrap_or(&PyValue::Null).sorted_dumps())
            .collect();
        let previous = latest.remove(&key);
        let deleted = deleted_column.is_some_and(|c| record.get(c).is_some_and(PyValue::truthy));
        let record = match previous {
            Some((_, mut earlier)) if deleted => {
                for (k, v) in record.as_dict().unwrap_or_default() {
                    if !v.is_null() {
                        earlier.set(k, v.clone());
                    }
                }
                earlier
            }
            _ => record,
        };
        latest.insert(key, (seq, record));
    }
    let mut ordered: Vec<(usize, PyValue)> = latest.into_values().collect();
    ordered.sort_by_key(|(seq, _)| *seq);
    ordered.into_iter().map(|(_, r)| r).collect()
}

/// Appends a value to a COPY text row: `\N` for NULL, backslash, newline, carriage return
/// and tab escaped.
pub fn copy_text(value: Option<&str>, out: &mut Vec<u8>) {
    let Some(text) = value else {
        out.extend_from_slice(b"\\N");
        return;
    };
    for byte in text.bytes() {
        match byte {
            b'\\' => out.extend_from_slice(b"\\\\"),
            b'\n' => out.extend_from_slice(b"\\n"),
            b'\r' => out.extend_from_slice(b"\\r"),
            b'\t' => out.extend_from_slice(b"\\t"),
            _ => out.push(byte),
        }
    }
}

/// How Python compares dict keys: text by its characters, numbers by value whatever their
/// type (1 == 1.0 == True), None by itself.
#[derive(Debug, PartialEq)]
enum KeyIdentity {
    Text(String),
    Integer(i128),
    /// An integer past i128, by its digits.
    Digits(String),
    /// A float that is no integer, by its bits.
    Float(u64),
    None,
}

impl KeyIdentity {
    /// None for keys json.dumps refuses (tuples) or Python cannot hash (lists, dicts).
    fn of(key: &PyValue) -> Option<KeyIdentity> {
        Some(match key {
            PyValue::Str(text) => KeyIdentity::Text(text.clone()),
            PyValue::Int(digits) => match digits.parse::<i128>() {
                Ok(n) => KeyIdentity::Integer(n),
                Err(_) => KeyIdentity::Digits(digits.clone()),
            },
            PyValue::Bool(b) => KeyIdentity::Integer(i128::from(*b)),
            PyValue::Float(f) if f.is_finite() && f.fract() == 0.0 && f.abs() < 1e38 => {
                KeyIdentity::Integer(mage_num::f64_to_i128(*f))
            }
            PyValue::Float(f) => KeyIdentity::Float(f.to_bits()),
            // A number read with every digit is the same key as the float it was read as.
            PyValue::Decimal(text) => return KeyIdentity::of(&PyValue::Float(text.parse().ok()?)),
            PyValue::Null => KeyIdentity::None,
            _ => return None,
        })
    }
}

/// A key as json.dumps writes it.
fn key_text(key: &PyValue) -> String {
    match key {
        PyValue::Str(text) => text.clone(),
        PyValue::Bool(true) => "true".into(),
        PyValue::Bool(false) => "false".into(),
        PyValue::Null => "null".into(),
        other => other.py_str_any(),
    }
}

/// Python's `ast.literal_eval` for the literals array values use: strings (with escapes and
/// implicit concatenation), integers (with `_`, `0x`, `0o`, `0b`), floats, True, False, None,
/// lists, tuples (as lists), dicts (keys compared and written as Python and json.dumps do),
/// `\N{NAME}` escapes, and unary minus or plus. Sets, bytes and complex numbers are refused.
pub fn literal_eval(text: &str) -> Result<PyValue, SingerError> {
    let mut parser = Literal {
        chars: text.chars().collect(),
        at: 0,
    };
    parser.space();
    let value = parser.value(0)?;
    parser.space();
    if parser.at != parser.chars.len() {
        return Err(parser.error("text after the literal"));
    }
    Ok(value)
}

struct Literal {
    chars: Vec<char>,
    at: usize,
}

impl Literal {
    fn error(&self, what: &str) -> SingerError {
        SingerError::Invalid(format!("{what} at character {}", self.at))
    }

    fn peek(&self) -> Option<char> {
        self.chars.get(self.at).copied()
    }

    fn space(&mut self) {
        while let Some(c) = self.peek() {
            if c == ' ' || c == '\t' || c == '\n' || c == '\r' {
                self.at += 1;
            } else {
                break;
            }
        }
    }

    fn word(&mut self) -> String {
        let start = self.at;
        while let Some(c) = self.peek() {
            if c.is_alphanumeric() || c == '_' {
                self.at += 1;
            } else {
                break;
            }
        }
        self.chars[start..self.at].iter().collect()
    }

    fn value(&mut self, depth: usize) -> Result<PyValue, SingerError> {
        if depth > 512 {
            return Err(self.error("a literal nested too deep"));
        }
        self.space();
        match self.peek() {
            None => Err(self.error("the end where a literal was expected")),
            Some('\'' | '"') => {
                let mut text = self.string()?;
                // Adjacent strings concatenate.
                loop {
                    let save = self.at;
                    self.space();
                    if let Some('\'' | '"') = self.peek() {
                        text.push_str(&self.string()?);
                    } else {
                        self.at = save;
                        break;
                    }
                }
                Ok(PyValue::Str(text))
            }
            Some('[') => {
                self.at += 1;
                Ok(PyValue::List(self.sequence(']', depth)?))
            }
            Some('(') => {
                self.at += 1;
                let save = self.at;
                self.space();
                if self.peek() == Some(')') {
                    self.at += 1;
                    return Ok(PyValue::List(Vec::new()));
                }
                self.at = save;
                let first = self.value(depth + 1)?;
                self.space();
                match self.peek() {
                    // A parenthesized value, not a tuple.
                    Some(')') => {
                        self.at += 1;
                        Ok(first)
                    }
                    Some(',') => {
                        self.at += 1;
                        let mut items = vec![first];
                        items.extend(self.sequence(')', depth)?);
                        Ok(PyValue::List(items))
                    }
                    _ => Err(self.error("a tuple without , or )")),
                }
            }
            Some('{') => {
                self.at += 1;
                // Each key as Python compares it, its text as json.dumps writes it, its value.
                let mut pairs: Vec<(KeyIdentity, String, PyValue)> = Vec::new();
                loop {
                    self.space();
                    if self.peek() == Some('}') {
                        self.at += 1;
                        return Ok(PyValue::Dict(
                            pairs
                                .into_iter()
                                .map(|(_, text, value)| (text, value))
                                .collect(),
                        ));
                    }
                    let key = self.value(depth + 1)?;
                    self.space();
                    if self.peek() != Some(':') {
                        return Err(self.error("a set or a dict without : (sets are refused)"));
                    }
                    self.at += 1;
                    let value = self.value(depth + 1)?;
                    // Python's keys compare by value across types (1, 1.0 and True are one
                    // key, which keeps its first form); json.dumps writes them as text.
                    let identity = KeyIdentity::of(&key)
                        .ok_or_else(|| self.error("a dict key json.dumps cannot write"))?;
                    match pairs.iter_mut().find(|(k, _, _)| *k == identity) {
                        Some(pair) => pair.2 = value,
                        None => pairs.push((identity, key_text(&key), value)),
                    }
                    self.space();
                    match self.peek() {
                        Some(',') => self.at += 1,
                        Some('}') => {}
                        _ => return Err(self.error("a dict without , or }")),
                    }
                }
            }
            Some('-' | '+') => {
                let negative = self.peek() == Some('-');
                self.at += 1;
                // Python allows a sign before a number constant only (`-(1)` too, not `--1`).
                self.space();
                let mut parens = 0;
                while self.peek() == Some('(') {
                    self.at += 1;
                    parens += 1;
                    self.space();
                }
                let value = match self.peek() {
                    Some(c) if c.is_ascii_digit() || c == '.' => self.number()?,
                    _ => return Err(self.error("a sign before something not a number")),
                };
                for _ in 0..parens {
                    self.space();
                    if self.peek() != Some(')') {
                        return Err(self.error("a ( without its )"));
                    }
                    self.at += 1;
                }
                Ok(match value {
                    PyValue::Int(digits) if negative && digits != "0" => {
                        PyValue::Int(format!("-{digits}"))
                    }
                    PyValue::Float(f) if negative => PyValue::Float(-f),
                    other => other,
                })
            }
            Some(c) if c.is_ascii_digit() || c == '.' => self.number(),
            Some(c) if c.is_alphabetic() || c == '_' => {
                let start = self.at;
                let word = self.word();
                if let Some('\'' | '"') = self.peek() {
                    // String prefixes: u is plain, r keeps backslashes; bytes and f-strings
                    // are not text literals.
                    return match word.as_str() {
                        "u" | "U" => self.value(depth),
                        "r" | "R" => {
                            let text = self.raw_string()?;
                            Ok(PyValue::Str(text))
                        }
                        _ => Err(self.error("a bytes or formatted string")),
                    };
                }
                match word.as_str() {
                    "True" => Ok(PyValue::Bool(true)),
                    "False" => Ok(PyValue::Bool(false)),
                    "None" => Ok(PyValue::Null),
                    _ => {
                        self.at = start;
                        Err(self.error("a name, which is not a literal"))
                    }
                }
            }
            Some(_) => Err(self.error("an unexpected character")),
        }
    }

    fn sequence(&mut self, close: char, depth: usize) -> Result<Vec<PyValue>, SingerError> {
        let mut items = Vec::new();
        loop {
            self.space();
            if self.peek() == Some(close) {
                self.at += 1;
                return Ok(items);
            }
            items.push(self.value(depth + 1)?);
            self.space();
            match self.peek() {
                Some(',') => self.at += 1,
                Some(c) if c == close => {}
                _ => return Err(self.error("a list without , or its end")),
            }
        }
    }

    fn number(&mut self) -> Result<PyValue, SingerError> {
        let start = self.at;
        while let Some(c) = self.peek() {
            let part = c.is_ascii_alphanumeric() || c == '_' || c == '.';
            // An exponent's sign, not in a hexadecimal number (where e is a digit).
            let exponent_sign = (c == '+' || c == '-')
                && matches!(self.chars.get(self.at.wrapping_sub(1)), Some('e' | 'E'))
                && !self.chars[start..self.at]
                    .iter()
                    .any(|c| matches!(c, 'x' | 'X'));
            if !(part || exponent_sign) {
                break;
            }
            self.at += 1;
        }
        let raw: String = self.chars[start..self.at].iter().collect();
        let bytes = raw.as_bytes();
        let misplaced = bytes.iter().enumerate().any(|(i, b)| {
            *b == b'_'
                && !(i > 0
                    && bytes[i - 1].is_ascii_hexdigit()
                    && bytes.get(i + 1).is_some_and(u8::is_ascii_hexdigit))
        });
        if misplaced {
            return Err(self.error("a number with misplaced _"));
        }
        let text = raw.replace('_', "");
        let lower = text.to_ascii_lowercase();
        if lower.ends_with('j') {
            return Err(self.error("a complex number"));
        }
        for (prefix, radix) in [("0x", 16), ("0o", 8), ("0b", 2)] {
            if let Some(digits) = lower.strip_prefix(prefix) {
                return u128::from_str_radix(digits, radix)
                    .map(|n| PyValue::Int(n.to_string()))
                    .map_err(|_| self.error("an integer"));
            }
        }
        let is_float = lower.contains('.') || lower.contains('e');
        if is_float {
            return lower
                .parse::<f64>()
                .map(PyValue::Float)
                .map_err(|_| self.error("a float"));
        }
        if lower.is_empty() || !lower.bytes().all(|b| b.is_ascii_digit()) {
            return Err(self.error("an integer"));
        }
        // Python refuses leading zeros except 0 itself (00 is 0).
        if lower.len() > 1 && lower.starts_with('0') && lower.bytes().any(|b| b != b'0') {
            return Err(self.error("an integer with a leading zero"));
        }
        let trimmed = lower.trim_start_matches('0');
        Ok(PyValue::Int(if trimmed.is_empty() {
            "0".into()
        } else {
            trimmed.into()
        }))
    }

    fn hex(&mut self, count: usize) -> Result<char, SingerError> {
        let digits: String = self
            .chars
            .get(self.at..self.at + count)
            .ok_or_else(|| self.error("a short escape"))?
            .iter()
            .collect();
        self.at += count;
        u32::from_str_radix(&digits, 16)
            .ok()
            .and_then(char::from_u32)
            .ok_or_else(|| self.error("an escape"))
    }

    /// The closing quote of a string opened at `self.at`: one quote, or three.
    fn opening(&mut self) -> (char, bool) {
        let quote = self.peek().expect("a quote");
        let triple = self.chars.get(self.at..self.at + 3) == Some(&[quote, quote, quote]);
        self.at += if triple { 3 } else { 1 };
        (quote, triple)
    }

    fn closes(&self, quote: char, triple: bool) -> bool {
        if triple {
            self.chars.get(self.at..self.at + 3) == Some(&[quote, quote, quote])
        } else {
            self.peek() == Some(quote)
        }
    }

    fn raw_string(&mut self) -> Result<String, SingerError> {
        let (quote, triple) = self.opening();
        let mut out = String::new();
        loop {
            if self.closes(quote, triple) {
                self.at += if triple { 3 } else { 1 };
                return Ok(out);
            }
            match self.peek() {
                None => return Err(self.error("a string without its closing quote")),
                Some('\n') if !triple => {
                    return Err(self.error("a string without its closing quote"));
                }
                Some('\\') => {
                    // A raw string keeps the backslash and the character after it.
                    out.push('\\');
                    self.at += 1;
                    if let Some(c) = self.peek() {
                        out.push(c);
                        self.at += 1;
                    }
                }
                Some(c) => {
                    out.push(c);
                    self.at += 1;
                }
            }
        }
    }

    fn string(&mut self) -> Result<String, SingerError> {
        let (quote, triple) = self.opening();
        let mut out = String::new();
        loop {
            if self.closes(quote, triple) {
                self.at += if triple { 3 } else { 1 };
                return Ok(out);
            }
            match self.peek() {
                None => return Err(self.error("a string without its closing quote")),
                Some('\n') if !triple => {
                    return Err(self.error("a string without its closing quote"));
                }
                Some('\\') => {
                    self.at += 1;
                    let Some(escape) = self.peek() else {
                        return Err(self.error("an escape at the end"));
                    };
                    self.at += 1;
                    match escape {
                        '\\' => out.push('\\'),
                        '\'' => out.push('\''),
                        '"' => out.push('"'),
                        'n' => out.push('\n'),
                        'r' => out.push('\r'),
                        't' => out.push('\t'),
                        'a' => out.push('\u{7}'),
                        'b' => out.push('\u{8}'),
                        'f' => out.push('\u{c}'),
                        'v' => out.push('\u{b}'),
                        '0'..='7' => {
                            let mut code = escape.to_digit(8).unwrap();
                            for _ in 0..2 {
                                match self.peek().and_then(|c| c.to_digit(8)) {
                                    Some(d) => {
                                        code = code * 8 + d;
                                        self.at += 1;
                                    }
                                    None => break,
                                }
                            }
                            out.push(char::from_u32(code).ok_or_else(|| self.error("an escape"))?);
                        }
                        'x' => out.push(self.hex(2)?),
                        'u' => out.push(self.hex(4)?),
                        'U' => out.push(self.hex(8)?),
                        'N' => {
                            // A character by its Unicode name or alias, case ignored.
                            if self.peek() != Some('{') {
                                return Err(self.error("a named escape without {"));
                            }
                            self.at += 1;
                            let start = self.at;
                            while self.peek().is_some_and(|c| c != '}' && c != quote) {
                                self.at += 1;
                            }
                            if self.peek() != Some('}') {
                                return Err(self.error("a named escape without }"));
                            }
                            let name: String = self.chars[start..self.at].iter().collect();
                            self.at += 1;
                            let found = unicode_names2::character(&name).ok_or_else(|| {
                                self.error(&format!("an unknown character name {name:?}"))
                            })?;
                            out.push(found);
                        }
                        '\n' => {}
                        // Python keeps an unknown escape as it is.
                        other => {
                            out.push('\\');
                            out.push(other);
                        }
                    }
                }
                Some(c) => {
                    out.push(c);
                    self.at += 1;
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::postgres::Postgres;
    use crate::schema::columns;
    use crate::schema::tests::schema;

    /// An exact column with a declared scale gets its values with that scale: the float 1.1
    /// of a `numeric(18,2)` column read as 1.10 is written 1.10, which PostgreSQL's `numeric`
    /// keeps. Nothing is rounded: a value with more decimals is written as it is.
    #[test]
    fn exact_columns_keep_their_scale() {
        let stream_schema = PyValue::parse(
            r#"{"properties": {
                "amount": {"multipleOf": 0.01, "format": "decimal", "type": ["null", "number"]},
                "units": {"multipleOf": 1, "format": "decimal", "type": ["null", "number"]},
                "free": {"format": "decimal", "type": ["null", "number"]},
                "plain": {"type": ["null", "number"]}}}"#,
        )
        .unwrap();
        let columns = columns(&stream_schema, &Postgres).unwrap();
        let written = |name: &str, value: &str| {
            let column = columns.iter().find(|c| c.name == name).unwrap();
            let mut out = Vec::new();
            write_cell(
                column,
                Some(&PyValue::parse_exact(value).unwrap()),
                &mut out,
            )
            .unwrap();
            String::from_utf8(out).unwrap()
        };
        for (name, value, want) in [
            ("amount", "1.10", "1.10"),
            ("amount", "2.5", "2.50"),
            ("amount", "3.00", "3.00"),
            ("amount", "-0.5", "-0.50"),
            ("amount", "1.005", "1.005"),
            ("amount", "7", "7"),
            ("amount", "1234567890123456.78", "1234567890123456.78"),
            ("amount", "1e-05", "1e-05"),
            ("units", "3.0", "3"),
            ("free", "1.10", "1.1"),
            ("plain", "1.10", "1.1"),
        ] {
            assert_eq!(written(name, value), want, "{name} {value}");
        }
    }

    #[test]
    fn cells_match_what_python_writes() {
        let fixtures: serde_json::Value =
            serde_json::from_str(include_str!("../tests/golden/postgres_values.json")).unwrap();
        for (name, cases) in fixtures.as_object().unwrap() {
            let stream_schema = schema(name);
            let columns = columns(&stream_schema, &Postgres).unwrap();
            for case in cases.as_array().unwrap() {
                let raw = case["json"].as_str().unwrap();
                let record = PyValue::parse(raw).unwrap();
                let prepared = prepare(&record, &stream_schema, false);
                if let Some(error) = case.get("error") {
                    assert!(prepared.is_err(), "{raw}: Python failed with {error}");
                    continue;
                }
                let prepared = prepared.unwrap();
                for column in &columns {
                    let want = &case["cells"][&column.name];
                    let got = cell(column, prepared.get(&column.name)).unwrap();
                    let at = format!("{name} {raw} {}", column.name);
                    match want["kind"].as_str().unwrap() {
                        "null" => assert_eq!(got, Cell::Null, "{at}"),
                        "cast" => {
                            assert_eq!(
                                got,
                                Cell::Text(want["text"].as_str().unwrap().into()),
                                "{at}"
                            );
                            assert_eq!(column.type_converted, want["type"], "{at}");
                        }
                        "array" => assert_eq!(
                            got,
                            Cell::Array(want["text"].as_str().unwrap().into()),
                            "{at}"
                        ),
                        "jsonb" => {
                            let Cell::Array(text) = got else {
                                panic!("{at}")
                            };
                            let expression = want["expression"].as_str().unwrap();
                            assert_eq!(jsonb_expression(&text), expression, "{at}");
                        }
                        other => panic!("{other}"),
                    }
                }
            }
        }
    }

    /// Our JSONB array text as Python's ARRAY[...]`::JSONB`[] expression.
    fn jsonb_expression(text: &str) -> String {
        let inner = &text[1..text.len() - 1];
        let mut items = Vec::new();
        let mut chars = inner.chars().peekable();
        while let Some(c) = chars.next() {
            match c {
                '"' => {
                    let mut s = String::new();
                    loop {
                        match chars.next() {
                            Some('\\') => s.push(chars.next().unwrap()),
                            Some('"') => break,
                            Some(c) => s.push(c),
                            None => panic!(),
                        }
                    }
                    items.push(format!("'{}'", s.replace('\'', "''")));
                }
                'N' => {
                    chars.next();
                    chars.next();
                    chars.next();
                    items.push("NULL".into());
                }
                _ => {}
            }
        }
        format!("ARRAY[{}]::JSONB[]", items.join(", "))
    }

    #[test]
    fn latest_by_key_matches_python() {
        let cases: serde_json::Value =
            serde_json::from_str(include_str!("../tests/golden/latest_by_key.json")).unwrap();
        for case in cases.as_array().unwrap() {
            let records: Vec<PyValue> = case["records"]
                .as_array()
                .unwrap()
                .iter()
                .map(|r| PyValue::parse(&r.to_string()).unwrap())
                .collect();
            let keys: Vec<String> = case["keys"]
                .as_array()
                .unwrap()
                .iter()
                .map(|k| k.as_str().unwrap().to_string())
                .collect();
            let got = latest_by_key(records, &keys, case["deleted"].as_str());
            let want: Vec<PyValue> = case["latest"]
                .as_array()
                .unwrap()
                .iter()
                .map(|r| PyValue::parse(&r.to_string()).unwrap())
                .collect();
            // serde_json sorted the fixture's keys: compare as sorted JSON.
            let sorted = |v: &[PyValue]| v.iter().map(PyValue::sorted_dumps).collect::<Vec<_>>();
            assert_eq!(sorted(&got), sorted(&want), "{case}");
        }
    }

    #[test]
    fn python_literals() {
        let ok = |text: &str, json: &str| {
            assert_eq!(literal_eval(text).unwrap().dumps(), json, "{text}");
        };
        ok("['a', \"b\"]", "[\"a\", \"b\"]");
        ok("(1, 2)", "[1, 2]");
        ok("(1,)", "[1]");
        ok("(1)", "1");
        ok("()", "[]");
        ok(
            "[True, None, False, -1.5, +2, 1_000, 0x1F, 0o17, 0b101]",
            "[true, null, false, -1.5, 2, 1000, 31, 15, 5]",
        );
        ok(
            "{'k': [1, {'n': 'x'}], 'two': 2}",
            "{\"k\": [1, {\"n\": \"x\"}], \"two\": 2}",
        );
        ok(
            "['it\\'s', 'tab\\there', '\\x41\\u00e9\\U0001F680', 'a' 'b']",
            "[\"it's\", \"tab\\there\", \"A\\u00e9\\ud83d\\ude80\", \"ab\"]",
        );
        ok("[1e3, .5, 1., 1E-2]", "[1000.0, 0.5, 1.0, 0.01]");
        ok("  [ 1 , 2 , ]  ", "[1, 2]");
        // Keys compare by value (True is 1, which keeps its first form) and are written as
        // json.dumps writes them; named escapes by name or alias, case ignored (D3).
        ok(
            "{True: 'a', 1: 'b', 2.0: 'c', 2.5: 'd', None: 'e', 'True': 'f'}",
            "{\"true\": \"b\", \"2.0\": \"c\", \"2.5\": \"d\", \"null\": \"e\", \"True\": \"f\"}",
        );
        ok(
            "['\\N{BULLET}', '\\N{latin small letter e with acute}', '\\N{NBSP}']",
            "[\"\\u2022\", \"\\u00e9\", \"\\u00a0\"]",
        );
        ok(r"r'\N{BULLET}'", r#""\\N{BULLET}""#);
        for bad in [
            "{1, 2}",
            "b'x'",
            "1j",
            "[1, 2",
            "{[1]: 'x'}",
            "{(1, 2): 'x'}",
            "name",
            "01",
            "1__0",
            "[1 2]",
            "",
            "-'x'",
            "'\\N{NO SUCH NAME}'",
            "'\\N{BULLET'",
            "'\\NBULLET'",
        ] {
            assert!(literal_eval(bad).is_err(), "{bad:?}");
        }
    }

    #[test]
    fn python_literals_match_ast_literal_eval() {
        // Refused on purpose where Python reads them: none since D3.
        let refused: [&str; 0] = [];
        let cases: serde_json::Value =
            serde_json::from_str(include_str!("../tests/golden/literals.json")).unwrap();
        for case in cases.as_array().unwrap() {
            let text = case["text"].as_str().unwrap();
            let ours = literal_eval(text);
            if refused.contains(&text) {
                assert!(ours.is_err(), "{text:?}");
            } else if let Some(dumps) = case["dumps"].as_str() {
                assert_eq!(ours.map(|v| v.dumps()), Ok(dumps.to_string()), "{text:?}");
            } else {
                assert!(ours.is_err(), "{text:?} Python: {}", case["error"]);
            }
        }
    }

    #[test]
    fn writing_cells_directly_matches_the_cells() {
        let fixtures: serde_json::Value =
            serde_json::from_str(include_str!("../tests/golden/postgres_values.json")).unwrap();
        for (name, cases) in fixtures.as_object().unwrap() {
            let stream_schema = schema(name);
            let columns = columns(&stream_schema, &Postgres).unwrap();
            for case in cases.as_array().unwrap() {
                let Ok(record) = prepare(
                    &PyValue::parse(case["json"].as_str().unwrap()).unwrap(),
                    &stream_schema,
                    false,
                ) else {
                    continue;
                };
                for column in &columns {
                    let value = record.get(&column.name);
                    let mut via_cell = Vec::new();
                    match cell(column, value).unwrap() {
                        Cell::Null => copy_text(None, &mut via_cell),
                        Cell::Text(t) | Cell::Array(t) => copy_text(Some(&t), &mut via_cell),
                    }
                    let mut direct = Vec::new();
                    write_cell(column, value, &mut direct).unwrap();
                    assert_eq!(direct, via_cell, "{name} {}", column.name);
                }
            }
        }
    }

    #[test]
    fn copy_text_escapes() {
        let mut out = Vec::new();
        copy_text(Some("a\tb\nc\\d\re"), &mut out);
        out.push(b'\t');
        copy_text(None, &mut out);
        assert_eq!(out, b"a\\tb\\nc\\\\d\\re\t\\N");
    }
}
