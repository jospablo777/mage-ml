//! CSV as MageML's Python sources read it: `pl.read_csv(content, infer_schema_length=None)`,
//! every row read to type the columns, then each value as that type.
//!
//! Polars' rules: the first line holds the names (a byte order mark dropped, a repeated name
//! becoming `<name>_duplicated_<n>`); a value is typed as written, its quotes taken off: a
//! boolean is `true` or `false` in any case, an integer `-?[0-9]+`, a float Polars' float
//! pattern (`1e3`, `.5`, `5.`, `inf`, `NaN`, signed or not); anything else, or `""`, is text.
//! An empty value without quotes is null. A column of integers and floats is float; any other
//! mix is text; a column of nulls is text. A blank line is a row of nulls, a short row ends
//! in nulls, and a row longer than the header fails.
//!
//! [`Options`] give the separator, and whether the first line names the columns (without it,
//! they are `column_1`, `column_2`, ..., as the Python sources renamed Polars' `column_0`).
//!
//! Different on purpose: integers past 64 bits are read exactly (Polars typed them as Int128,
//! which the Python sources failed to convert).

use std::borrow::Cow;

use crate::PyValue;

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
    separator: u8,
}

impl<'a> Rows<'a> {
    pub fn new(text: &'a str) -> Rows<'a> {
        Rows::with_separator(text, b',')
    }

    pub fn with_separator(text: &'a str, separator: u8) -> Rows<'a> {
        Rows {
            text,
            at: 0,
            separator,
        }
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
                let end = field_end(bytes, after, self.separator);
                if end > after {
                    let at_line_end = end >= bytes.len() || bytes[end] == b'\n';
                    let rest = trim_cr(&self.text[after..end], at_line_end);
                    text.to_mut().push_str(rest);
                }
                fields.push(Field { text, quoted: true });
                self.at = end;
            } else {
                let end = field_end(bytes, start, self.separator);
                let at_line_end = end >= bytes.len() || bytes[end] == b'\n';
                let text = trim_cr(&self.text[start..end], at_line_end || end >= bytes.len());
                fields.push(Field {
                    text: Cow::Borrowed(text),
                    quoted: false,
                });
                self.at = end;
            }
            match bytes.get(self.at) {
                Some(&b) if b == self.separator => self.at += 1,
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

/// Where an unquoted field ends: the next separator or line end.
fn field_end(bytes: &[u8], from: usize, separator: u8) -> usize {
    bytes[from..]
        .iter()
        .position(|&b| b == separator || b == b'\n')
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

/// How a CSV text is read.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Options {
    pub separator: u8,
    /// Whether the first line names the columns.
    pub has_header: bool,
}

impl Default for Options {
    fn default() -> Options {
        Options {
            separator: b',',
            has_header: true,
        }
    }
}

/// Whether `reader`'s bytes are UTF-8, read a chunk at a time (a character cut by a
/// chunk's end is carried into the next).
pub fn is_utf8(mut reader: impl std::io::Read) -> Result<bool, String> {
    let mut buffer = vec![0u8; 1 << 18];
    // Bytes of a character the last chunk's end cut, at the buffer's start.
    let mut carried = 0;
    loop {
        let read = reader
            .read(&mut buffer[carried..])
            .map_err(|e| format!("reading the text: {e}"))?;
        if read == 0 {
            return Ok(carried == 0);
        }
        let filled = carried + read;
        match std::str::from_utf8(&buffer[..filled]) {
            Ok(_) => carried = 0,
            Err(e) if e.error_len().is_none() => {
                let valid = e.valid_up_to();
                buffer.copy_within(valid..filled, 0);
                carried = filled - valid;
            }
            Err(_) => return Ok(false),
        }
    }
}

/// The records of a CSV text read from `reader`, one at a time: a record is a line, or
/// several when a quoted value holds line ends. Memory holds one record.
pub struct RecordReader<R> {
    reader: R,
    record: String,
    separator: u8,
}

impl<R: std::io::BufRead> RecordReader<R> {
    pub fn new(reader: R, separator: u8) -> RecordReader<R> {
        RecordReader {
            reader,
            record: String::new(),
            separator,
        }
    }

    /// The next record's text without its line end, or None at the end.
    pub fn next_record(&mut self) -> Result<Option<&str>, String> {
        #[derive(Clone, Copy, PartialEq)]
        enum State {
            FieldStart,
            Unquoted,
            Quoted,
            QuoteInQuoted,
        }
        self.record.clear();
        let mut state = State::FieldStart;
        loop {
            let start = self.record.len();
            let read = self
                .reader
                .read_line(&mut self.record)
                .map_err(|e| format!("reading the CSV: {e}"))?;
            if read == 0 {
                return Ok((!self.record.is_empty()).then_some(self.record.as_str()));
            }
            let mut ended = false;
            for &byte in &self.record.as_bytes()[start..] {
                state = match (state, byte) {
                    (State::Quoted, b'"') => State::QuoteInQuoted,
                    (State::Quoted, _) => State::Quoted,
                    (State::QuoteInQuoted, b'"') => State::Quoted,
                    (_, b'\n') => {
                        ended = true;
                        break;
                    }
                    (_, b) if b == self.separator => State::FieldStart,
                    (State::FieldStart, b'"') => State::Quoted,
                    _ => State::Unquoted,
                };
            }
            if ended {
                self.record.pop();
                return Ok(Some(self.record.as_str()));
            }
        }
    }
}

/// A record's fields (a blank line is one empty field: a row of nulls).
fn fields_of<'a>(record: &'a str, separator: u8, out: &mut Vec<Field<'a>>) {
    out.clear();
    if record.is_empty() {
        out.push(Field {
            text: Cow::Borrowed(""),
            quoted: false,
        });
        return;
    }
    Rows::with_separator(record, separator).next_into(out);
}

/// The columns of `text`, typed by every row.
pub fn header(text: &str) -> Result<Header, String> {
    header_with(text, Options::default())
}

/// The columns of `text` read with `options`, typed by every row.
pub fn header_with(text: &str, options: Options) -> Result<Header, String> {
    header_from(std::io::Cursor::new(text.as_bytes()), options)
}

/// The columns of the CSV text `reader` gives, typed by every row, one row in memory.
pub fn header_from(reader: impl std::io::BufRead, options: Options) -> Result<Header, String> {
    let mut records = RecordReader::new(reader, options.separator);
    let names;
    let mut kinds;
    {
        let mut fields = Vec::new();
        let Some(first) = records.next_record()? else {
            return Err("empty CSV".into());
        };
        fields_of(first, options.separator, &mut fields);
        names = if options.has_header {
            self::names(&fields)
        } else {
            (1..=fields.len()).map(|i| format!("column_{i}")).collect()
        };
        kinds = vec![Kind::Null; names.len()];
        if !options.has_header {
            for (kind, field) in kinds.iter_mut().zip(&fields) {
                *kind = kind.merge(kind_of(field));
            }
        }
    }
    let mut row = 1u64;
    while let Some(record) = records.next_record()? {
        row += 1;
        let mut fields = Vec::with_capacity(names.len());
        fields_of(record, options.separator, &mut fields);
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
    each: impl FnMut(&[PyValue]) -> Result<(), String>,
) -> Result<(), String> {
    for_each_row_with(text, header, Options::default(), each)
}

/// Each row's values read with `options`, in the header's column order.
pub fn for_each_row_with(
    text: &str,
    header: &Header,
    options: Options,
    each: impl FnMut(&[PyValue]) -> Result<(), String>,
) -> Result<(), String> {
    for_each_row_from(std::io::Cursor::new(text.as_bytes()), header, options, each)
}

/// Each row's values of the CSV text `reader` gives, one row in memory.
pub fn for_each_row_from(
    reader: impl std::io::BufRead,
    header: &Header,
    options: Options,
    mut each: impl FnMut(&[PyValue]) -> Result<(), String>,
) -> Result<(), String> {
    let mut records = RecordReader::new(reader, options.separator);
    if options.has_header {
        records.next_record()?;
    }
    let mut values = Vec::with_capacity(header.names.len());
    let mut row = u64::from(options.has_header);
    while let Some(record) = records.next_record()? {
        row += 1;
        let mut fields = Vec::with_capacity(header.names.len());
        fields_of(record, options.separator, &mut fields);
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

#[cfg(test)]
mod tests {
    use super::*;

    fn rows(text: &str, options: Options) -> (Header, Vec<Vec<PyValue>>) {
        let header = header_with(text, options).unwrap();
        let mut out = Vec::new();
        for_each_row_with(text, &header, options, |row| {
            out.push(row.to_vec());
            Ok(())
        })
        .unwrap();
        (header, out)
    }

    #[test]
    fn a_text_without_a_header_names_its_columns_from_one() {
        let options = Options {
            separator: b',',
            has_header: false,
        };
        let (header, values) = rows("1,ann,1.5\n2,bob,2\n", options);
        assert_eq!(header.names, ["column_1", "column_2", "column_3"]);
        assert_eq!(header.kinds, [Kind::Integer, Kind::Text, Kind::Float]);
        assert_eq!(values.len(), 2);
        assert_eq!(values[0][0], PyValue::Int("1".into()));
        assert_eq!(values[1][2], PyValue::Float(2.0));
    }

    #[test]
    fn another_separator() {
        let options = Options {
            separator: b'\t',
            has_header: true,
        };
        let (header, values) = rows("id\tname\n1\t\"a\tb\"\n", options);
        assert_eq!(header.names, ["id", "name"]);
        assert_eq!(
            values,
            vec![vec![PyValue::Int("1".into()), PyValue::Str("a\tb".into())]]
        );
    }

    #[test]
    fn utf8_is_checked_a_chunk_at_a_time() {
        let mut text = "x".repeat((1 << 18) - 1).into_bytes();
        text.extend("é".as_bytes());
        assert!(is_utf8(&text[..]).unwrap());
        text.push(0xe9);
        assert!(!is_utf8(&text[..]).unwrap());
        assert!(!is_utf8(&b"caf\xc3"[..]).unwrap());
        assert!(is_utf8(&b""[..]).unwrap());
    }

    #[test]
    fn records_are_read_one_at_a_time() {
        let s = |text: &str| PyValue::Str(text.into());
        // CRLF line ends, a quoted value holding one, a blank line, no last line end.
        let text = "a,b\r\n1,\"y\r\nz\"\r\n\r\n2,\"q\"x\r\n3,w";
        let (header, values) = rows(text, Options::default());
        assert_eq!(header.kinds, [Kind::Integer, Kind::Text]);
        assert_eq!(
            values,
            vec![
                vec![PyValue::Int("1".into()), s("y\r\nz")],
                vec![PyValue::Null, PyValue::Null],
                vec![PyValue::Int("2".into()), s("qx")],
                vec![PyValue::Int("3".into()), s("w")],
            ]
        );
        // The same text read through a small buffer: records cut by its end stay whole.
        let reader = std::io::BufReader::with_capacity(4, text.as_bytes());
        let mut out = Vec::new();
        for_each_row_from(reader, &header, Options::default(), |row| {
            out.push(row.to_vec());
            Ok(())
        })
        .unwrap();
        assert_eq!(out, values);
    }
}
