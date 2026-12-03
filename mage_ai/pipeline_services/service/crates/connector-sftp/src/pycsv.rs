//! CSV as Python's `csv.DictReader` reads it from a text file opened with universal
//! newlines (the SFTP source's `get_row_iterator`): the excel dialect with the table's
//! delimiter, strict off.
//!
//! `\r\n` and `\r` are line ends, inside quotes too. A field starting with `"` is quoted
//! (`""` inside is one quote; text after the closing quote is kept); a quote elsewhere is
//! text. Empty lines are no row. The first row names the fields; a shorter row gets null
//! for the missing fields, and a longer one keeps the rest as a list under
//! `_sdc_extra`; a repeated name keeps its first place and its last value.

use mage_singer::PyValue;

/// Where `DictReader` keeps a longer row's extra values (its `restkey`).
pub const EXTRA: &str = "_sdc_extra";

/// Text with Python's universal newlines: `\r\n` and `\r` read as `\n`.
pub fn universal_newlines(text: &str) -> std::borrow::Cow<'_, str> {
    if !text.contains('\r') {
        return std::borrow::Cow::Borrowed(text);
    }
    std::borrow::Cow::Owned(text.replace("\r\n", "\n").replace('\r', "\n"))
}

/// `csv.reader`: the rows of a text, each a list of fields (an empty line is `[]`).
pub struct Reader<'a> {
    chars: std::iter::Peekable<std::str::Chars<'a>>,
    delimiter: char,
}

impl<'a> Reader<'a> {
    /// `text` must already have universal newlines ([`universal_newlines`]).
    pub fn new(text: &'a str, delimiter: char) -> Reader<'a> {
        Reader {
            chars: text.chars().peekable(),
            delimiter,
        }
    }

    pub fn next_row(&mut self) -> Option<Vec<String>> {
        self.chars.peek()?;
        let mut row = Vec::new();
        let mut field = String::new();
        // A line end at the start of a record is an empty row.
        if self.chars.peek() == Some(&'\n') {
            self.chars.next();
            return Some(row);
        }
        loop {
            // A field's start.
            match self.chars.next() {
                None => {
                    row.push(std::mem::take(&mut field));
                    return Some(row);
                }
                Some('\n') => {
                    row.push(std::mem::take(&mut field));
                    return Some(row);
                }
                Some(c) if c == self.delimiter => {
                    row.push(std::mem::take(&mut field));
                    continue;
                }
                Some('"') => {
                    // Quoted, up to a quote that is not doubled.
                    loop {
                        match self.chars.next() {
                            None => {
                                row.push(std::mem::take(&mut field));
                                return Some(row);
                            }
                            Some('"') => {
                                if self.chars.peek() == Some(&'"') {
                                    self.chars.next();
                                    field.push('"');
                                } else {
                                    break;
                                }
                            }
                            Some(c) => field.push(c),
                        }
                    }
                }
                Some(c) => field.push(c),
            }
            // The rest of the field, unquoted, up to a delimiter or a line end.
            loop {
                match self.chars.next() {
                    None => {
                        row.push(std::mem::take(&mut field));
                        return Some(row);
                    }
                    Some('\n') => {
                        row.push(std::mem::take(&mut field));
                        return Some(row);
                    }
                    Some(c) if c == self.delimiter => {
                        row.push(std::mem::take(&mut field));
                        break;
                    }
                    Some(c) => field.push(c),
                }
            }
        }
    }
}

/// `csv.DictReader`: the field names of the first row, then each non-empty row as
/// (name, value) pairs in the names' order.
pub struct DictReader<'a> {
    reader: Reader<'a>,
    pub fieldnames: Vec<String>,
}

impl<'a> DictReader<'a> {
    pub fn new(text: &'a str, delimiter: char) -> DictReader<'a> {
        let mut reader = Reader::new(text, delimiter);
        let fieldnames = reader.next_row().unwrap_or_default();
        DictReader { reader, fieldnames }
    }

    /// The next row; values are text, null for a missing field, a list for the extra ones.
    pub fn next_row(&mut self) -> Option<Vec<(String, PyValue)>> {
        let row = loop {
            let row = self.reader.next_row()?;
            if !row.is_empty() {
                break row;
            }
        };
        let mut pairs: Vec<(String, PyValue)> = Vec::with_capacity(self.fieldnames.len() + 1);
        let mut put = |key: &str, value: PyValue| match pairs.iter_mut().find(|(k, _)| k == key) {
            Some(pair) => pair.1 = value,
            None => pairs.push((key.to_string(), value)),
        };
        let mut values = row.into_iter();
        for name in &self.fieldnames {
            match values.next() {
                Some(value) => put(name, PyValue::Str(value)),
                None => put(name, PyValue::Null),
            }
        }
        let rest: Vec<PyValue> = values.map(PyValue::Str).collect();
        if !rest.is_empty() {
            put(EXTRA, PyValue::List(rest));
        }
        Some(pairs)
    }
}

/// `sanitize_colname`: runs of characters other than letters, digits and `_` become `_`,
/// a leading number gets `x_`, all in lower case.
pub fn sanitize(name: &str) -> String {
    let mut out = String::with_capacity(name.len());
    let mut in_run = false;
    for c in name.chars() {
        if c.is_ascii_alphanumeric() || c == '_' {
            out.push(c);
            in_run = false;
        } else if !in_run {
            out.push('_');
            in_run = true;
        }
    }
    if out.starts_with(|c: char| c.is_ascii_digit()) {
        out.insert_str(0, "x_");
    }
    out.to_lowercase()
}
