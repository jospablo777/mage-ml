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

/// Bytes decoded at a time.
const CHUNK: usize = 1 << 16;

/// The characters of a file's bytes decoded with Python's codec name (`utf-8` keeps a byte
/// order mark as text; `utf-8-sig` drops it), with universal newlines (`\r\n` and `\r`
/// read as `\n`), a chunk at a time: the file's size never sets the memory used.
///
/// Bytes the encoding has no character for end the characters, the error kept where
/// [`Decoded::error`] gives it.
pub struct Decoded<R> {
    reader: R,
    decoder: encoding_rs::Decoder,
    encoding: String,
    text: String,
    at: usize,
    after_cr: bool,
    done: bool,
    error: std::rc::Rc<std::cell::OnceCell<String>>,
}

impl<R: std::io::BufRead> Decoded<R> {
    pub fn new(reader: R, encoding: &str) -> Result<Decoded<R>, String> {
        let label = encoding.trim().to_lowercase().replace('_', "-");
        let decoder = if matches!(label.as_str(), "utf-8-sig" | "utf8-sig") {
            encoding_rs::UTF_8.new_decoder_with_bom_removal()
        } else {
            let label = match label.as_str() {
                "latin-1" | "latin1" | "l1" => "iso-8859-1",
                "utf8" => "utf-8",
                other => other,
            };
            encoding_rs::Encoding::for_label(label.as_bytes())
                .ok_or_else(|| format!("unknown encoding: {encoding}"))?
                .new_decoder_without_bom_handling()
        };
        Ok(Decoded {
            reader,
            decoder,
            encoding: encoding.to_string(),
            text: String::with_capacity(CHUNK * 3),
            at: 0,
            after_cr: false,
            done: false,
            error: std::rc::Rc::default(),
        })
    }

    /// Where the decoding error goes; it stays readable while a reader holds the text.
    pub fn error(&self) -> std::rc::Rc<std::cell::OnceCell<String>> {
        self.error.clone()
    }

    /// The next chunk's text; false at the end or on an error.
    fn fill(&mut self) -> bool {
        self.text.clear();
        self.at = 0;
        while self.text.is_empty() && !self.done {
            let input = match self.reader.fill_buf() {
                Ok(input) => input,
                Err(e) => {
                    let _ = self.error.set(format!("reading the file: {e}"));
                    self.done = true;
                    return false;
                }
            };
            let last = input.is_empty();
            let input = &input[..input.len().min(CHUNK)];
            let needed = self
                .decoder
                .max_utf8_buffer_length_without_replacement(input.len())
                .unwrap_or(input.len() * 3 + 16);
            self.text.reserve(needed);
            let (result, read) =
                self.decoder
                    .decode_to_string_without_replacement(input, &mut self.text, last);
            if let encoding_rs::DecoderResult::Malformed(..) = result {
                let _ = self
                    .error
                    .set(format!("'{}' codec can't decode the file", self.encoding));
                self.done = true;
                return false;
            }
            self.reader.consume(read);
            self.done = last;
        }
        !self.text.is_empty()
    }
}

impl<R: std::io::BufRead> Iterator for Decoded<R> {
    type Item = char;

    fn next(&mut self) -> Option<char> {
        loop {
            if self.at >= self.text.len() && !self.fill() {
                return None;
            }
            let c = self.text[self.at..].chars().next()?;
            self.at += c.len_utf8();
            match c {
                '\r' => {
                    self.after_cr = true;
                    return Some('\n');
                }
                '\n' if self.after_cr => self.after_cr = false,
                c => {
                    self.after_cr = false;
                    return Some(c);
                }
            }
        }
    }
}

/// `csv.reader`: the rows of a text, each a list of fields (an empty line is `[]`).
pub struct Reader<I: Iterator<Item = char>> {
    chars: std::iter::Peekable<I>,
    delimiter: char,
}

impl<I: Iterator<Item = char>> Reader<I> {
    /// `chars` must already have universal newlines ([`Decoded`]).
    pub fn new(chars: I, delimiter: char) -> Reader<I> {
        Reader {
            chars: chars.peekable(),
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
pub struct DictReader<I: Iterator<Item = char>> {
    reader: Reader<I>,
    pub fieldnames: Vec<String>,
}

impl<I: Iterator<Item = char>> DictReader<I> {
    pub fn new(chars: I, delimiter: char) -> DictReader<I> {
        let mut reader = Reader::new(chars, delimiter);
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
