//! The logical replication stream (pgoutput): relations, rows, and their values as JSON.

use super::*;

pub(crate) struct Column {
    pub(crate) name: String,
    /// `"name":`, written before each value.
    pub(crate) key: Vec<u8>,
    pub(crate) type_oid: u32,
    pub(crate) is_key: bool,
}

pub(crate) struct Relation {
    pub(crate) namespace: String,
    pub(crate) name: String,
    /// d (the primary key), n (nothing), f (every column), i (an index).
    pub(crate) identity: u8,
    pub(crate) columns: Vec<Column>,
    pub(crate) selected: bool,
    /// `,"_mage_schema":...,"_mage_table":...`
    pub(crate) suffix: Vec<u8>,
}

#[derive(Clone)]
pub(crate) enum Cell<'a> {
    Null,
    /// A large value the change did not modify, which is not in the log.
    Unchanged,
    Text(Cow<'a, [u8]>),
}

pub(crate) fn same(a: &Cell<'_>, b: &Cell<'_>) -> bool {
    match (a, b) {
        (Cell::Null, Cell::Null) => true,
        (Cell::Text(a), Cell::Text(b)) => a == b,
        // An unchanged value is the same.
        (Cell::Unchanged, _) | (_, Cell::Unchanged) => true,
        _ => false,
    }
}

pub(crate) fn qualified(table: &str) -> String {
    match table.split_once('.') {
        Some((schema, name)) => format!("{}.{}", identifier(schema), identifier(name)),
        None => identifier(table),
    }
}

pub(crate) fn commit_time(micros: i64) -> String {
    chrono::DateTime::from_timestamp_micros(micros + POSTGRES_EPOCH_MICROS)
        .map(|at| at.format("%Y-%m-%dT%H:%M:%S%.6f+00:00").to_string())
        .unwrap_or_default()
}

/// The element type of the array types whose elements become JSON values.
pub(crate) fn array_element(type_oid: u32) -> Option<u32> {
    Some(match type_oid {
        1000 => 16,
        1001 => 17,
        1005 => 21,
        1007 => 23,
        1016 => 20,
        1028 => 26,
        1021 => 700,
        1022 => 701,
        1231 => 1700,
        199 => 114,
        3807 => 3802,
        1115 => 1114,
        1185 => 1184,
        1009 | 1015 | 1014 | 2951 | 1182 | 1183 | 1270 | 1186 => 25,
        _ => return None,
    })
}

/// A JSON number, the whole text: `-? (0 | [1-9][0-9]*) (. [0-9]+)? ([eE] [+-]? [0-9]+)?`.
/// A first digit was enough before, so a text that only began like a number went into the
/// message as it was, and the message was no longer JSON (Linux campaign, stage 3).
pub(crate) fn is_number(text: &[u8]) -> bool {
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

pub(crate) fn write_string(out: &mut Vec<u8>, text: &[u8]) {
    let text = String::from_utf8_lossy(text);
    serde_json::to_writer(&mut *out, text.as_ref()).expect("writing to a vector");
}

/// A value as the blocks get it, by the column's type.
pub(crate) fn write_value(out: &mut Vec<u8>, type_oid: u32, text: &[u8]) {
    match type_oid {
        16 => out.extend_from_slice(if text == b"t" { b"true" } else { b"false" }),
        // Integers and numerics keep every digit; NaN and infinities are text.
        20 | 21 | 23 | 26 | 700 | 701 | 1700 if is_number(text) => out.extend_from_slice(text),
        114 | 3802 => out.extend_from_slice(text),
        17 => match text.strip_prefix(b"\\x").and_then(decode_hex) {
            Some(bytes) => {
                out.push(b'"');
                out.extend_from_slice(
                    base64::engine::general_purpose::STANDARD
                        .encode(bytes)
                        .as_bytes(),
                );
                out.push(b'"');
            }
            None => write_string(out, text),
        },
        1114 | 1184 if text.first().is_some_and(u8::is_ascii_digit) => {
            let mut iso = text.to_vec();
            if let Some(space) = iso.iter().position(|b| *b == b' ') {
                iso[space] = b'T';
            }
            if type_oid == 1184 && iso.ends_with(b"+00") {
                iso.extend_from_slice(b":00");
            }
            write_string(out, &iso);
        }
        _ => match array_element(type_oid) {
            Some(element) => {
                let mark = out.len();
                if !write_array(out, element, text) {
                    out.truncate(mark);
                    write_string(out, text);
                }
            }
            None => write_string(out, text),
        },
    }
}

pub(crate) fn decode_hex(text: &[u8]) -> Option<Vec<u8>> {
    if !text.len().is_multiple_of(2) {
        return None;
    }
    let digit = |c: u8| {
        (c as char)
            .to_digit(16)
            .map(|d| u8::try_from(d).unwrap_or(u8::MAX))
    };
    text.chunks(2)
        .map(|pair| Some(digit(pair[0])? << 4 | digit(pair[1])?))
        .collect()
}

/// An array as a JSON array, its elements by their type; false when the text is not an
/// array PostgreSQL writes.
pub(crate) fn write_array(out: &mut Vec<u8>, element: u32, text: &[u8]) -> bool {
    let mut text = text;
    // Bounds other than 1, such as [0:2]={1,2,3}.
    if text.first() == Some(&b'[') {
        match text.iter().position(|b| *b == b'=') {
            Some(i) => text = &text[i + 1..],
            None => return false,
        }
    }
    let mut at = 0;
    if !array_level(out, element, text, &mut at) {
        return false;
    }
    at == text.len()
}

pub(crate) fn array_level(out: &mut Vec<u8>, element: u32, text: &[u8], at: &mut usize) -> bool {
    if text.get(*at) != Some(&b'{') {
        return false;
    }
    *at += 1;
    out.push(b'[');
    if text.get(*at) == Some(&b'}') {
        *at += 1;
        out.push(b']');
        return true;
    }
    loop {
        match text.get(*at) {
            Some(b'{') => {
                if !array_level(out, element, text, at) {
                    return false;
                }
            }
            Some(b'"') => {
                *at += 1;
                let mut value = Vec::new();
                loop {
                    match text.get(*at) {
                        Some(b'\\') => {
                            let Some(c) = text.get(*at + 1) else {
                                return false;
                            };
                            value.push(*c);
                            *at += 2;
                        }
                        Some(b'"') => {
                            *at += 1;
                            break;
                        }
                        Some(c) => {
                            value.push(*c);
                            *at += 1;
                        }
                        None => return false,
                    }
                }
                write_value(out, element, &value);
            }
            Some(_) => {
                let begin = *at;
                while let Some(c) = text.get(*at) {
                    if *c == b',' || *c == b'}' {
                        break;
                    }
                    *at += 1;
                }
                let value = &text[begin..*at];
                if value.eq_ignore_ascii_case(b"NULL") {
                    out.extend_from_slice(b"null");
                } else {
                    write_value(out, element, value);
                }
            }
            None => return false,
        }
        match text.get(*at) {
            Some(b',') => {
                *at += 1;
                out.push(b',');
            }
            Some(b'}') => {
                *at += 1;
                out.push(b']');
                return true;
            }
            _ => return false,
        }
    }
}

/// Reads the fields of a pgoutput message.
pub(crate) struct Reader<'a> {
    data: &'a [u8],
    at: usize,
}

pub(crate) fn malformed() -> ConnectorError {
    ConnectorError::fatal("PostgreSQL sent a pgoutput message MageML cannot read")
}

impl<'a> Reader<'a> {
    pub(crate) fn new(data: &'a [u8]) -> Reader<'a> {
        Reader { data, at: 0 }
    }

    fn bytes(&mut self, n: usize) -> Result<&'a [u8], ConnectorError> {
        let end = self.at.checked_add(n).filter(|e| *e <= self.data.len());
        let end = end.ok_or_else(malformed)?;
        let out = &self.data[self.at..end];
        self.at = end;
        Ok(out)
    }

    pub(crate) fn u8(&mut self) -> Result<u8, ConnectorError> {
        Ok(self.bytes(1)?[0])
    }

    pub(crate) fn i16(&mut self) -> Result<i16, ConnectorError> {
        Ok(i16::from_be_bytes(self.bytes(2)?.try_into().expect("2")))
    }

    pub(crate) fn i32(&mut self) -> Result<i32, ConnectorError> {
        Ok(i32::from_be_bytes(self.bytes(4)?.try_into().expect("4")))
    }

    pub(crate) fn u32(&mut self) -> Result<u32, ConnectorError> {
        Ok(u32::from_be_bytes(self.bytes(4)?.try_into().expect("4")))
    }

    pub(crate) fn i64(&mut self) -> Result<i64, ConnectorError> {
        Ok(i64::from_be_bytes(self.bytes(8)?.try_into().expect("8")))
    }

    pub(crate) fn u64(&mut self) -> Result<u64, ConnectorError> {
        Ok(u64::from_be_bytes(self.bytes(8)?.try_into().expect("8")))
    }

    pub(crate) fn string(&mut self) -> Result<&'a str, ConnectorError> {
        let rest = &self.data[self.at..];
        let end = rest.iter().position(|b| *b == 0).ok_or_else(malformed)?;
        self.at += end + 1;
        std::str::from_utf8(&rest[..end]).map_err(|_| malformed())
    }

    pub(crate) fn tuple(&mut self) -> Result<Vec<Cell<'a>>, ConnectorError> {
        let count = usize::try_from(self.i16()?).unwrap_or(0);
        let mut cells = Vec::with_capacity(count);
        for _ in 0..count {
            cells.push(match self.u8()? {
                b'n' => Cell::Null,
                b'u' => Cell::Unchanged,
                b't' | b'b' => {
                    let length = usize::try_from(self.i32()?).unwrap_or(0);
                    Cell::Text(Cow::Borrowed(self.bytes(length)?))
                }
                _ => return Err(malformed()),
            });
        }
        Ok(cells)
    }
}
