//! The api Singer source (ADR-0050): what `sources/api` read, through the engine's source
//! driver ([`mage_singer::source`]).
//!
//! Settings: `url`, `method` (GET or POST), `query` (added to the URL's own), `payload` (a
//! form, or text), `headers`, and for the answer `response_parser` (a JSON path such as
//! `data.items` or `data.rows[0]`), `columns` (names for JSON lists of values), `separator`
//! and `has_header` (CSV and Excel).
//!
//! One stream, `api`, of the answer's rows. The answer is read as its content shows it, as
//! libmagic told the Python source: gzip (CSV inside), a JSON object or array, Excel (a zip
//! workbook), other text as CSV; Google Sheets links by their `output=` format. CSV is typed
//! as Polars typed it ([`mage_singer::polars_csv`]); Excel's first sheet as pandas'
//! `read_excel` read it; the columns as pandas' `infer_dtype` typed the rows.
//!
//! The answer is downloaded to a temporary file. CSV (gunzipped into another one) is read
//! from it in two passes, the columns' types then the rows, a row at a time in memory; a
//! JSON answer's text and an Excel workbook are read whole.
//!
//! Different on purpose: an answer other than 2xx fails with its status (Python read any
//! answer's body as data); a URL's own query is kept (Python wrote `a=1` as `a=['1']`); TLS
//! certificates are checked unless `verify_ssl` is false (Python never checked them); a JSON
//! object answer is one row (Python failed on it); a payload is sent as JSON when the
//! headers' Content-Type says JSON (Python sent a form under that header).

use std::fs::File;
use std::io::{BufReader, Read, Seek, SeekFrom, Write};
use std::time::Duration;

use mage_singer::polars_csv;
use mage_singer::source::{Counts, Log, RowLines, SourceSession, StreamPlan};
use mage_singer::{PyValue, SingerError};

/// The stream's name, as the Python source named it.
pub const STREAM: &str = "api";
/// The browser the Python source said it was.
const USER_AGENT: &str = "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko)              Chrome/86.0.4240.111 Safari/537.36";
/// Bytes read or written at a time.
const CHUNK: usize = 1 << 18;
/// requests' timeout of the Python source.
const TIMEOUT: Duration = Duration::from_secs(12);

fn invalid(message: impl Into<String>) -> SingerError {
    SingerError::Invalid(message.into())
}

fn text(config: &PyValue, key: &str) -> Option<String> {
    match config.get(key) {
        Some(PyValue::Str(s)) => Some(s.clone()),
        Some(v) if !v.is_null() => Some(v.py_str_any()),
        _ => None,
    }
}

/// What the answer was read as.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Kind {
    Csv,
    Gzip,
    Json,
    Excel,
    /// Text libmagic named otherwise (HTML, XML), or an empty or unknown answer.
    Unreadable(&'static str),
}

/// Bytes of an answer's start that tell its kind.
const HEAD: usize = 1 << 16;

/// `_check_response_type`: libmagic's reading of the answer's bytes, read from its file a
/// chunk at a time.
fn kind_of(file: &mut File) -> Result<Kind, String> {
    let fail = |e: std::io::Error| format!("reading the answer: {e}");
    file.seek(SeekFrom::Start(0)).map_err(fail)?;
    let mut head = Vec::with_capacity(HEAD);
    (&mut *file)
        .take(HEAD as u64)
        .read_to_end(&mut head)
        .map_err(fail)?;
    if head.is_empty() {
        return Ok(Kind::Unreadable("application/x-empty"));
    }
    if head.starts_with(&[0x1f, 0x8b]) {
        return Ok(Kind::Gzip);
    }
    if head.starts_with(b"PK\x03\x04") {
        return Ok(Kind::Excel);
    }
    file.seek(SeekFrom::Start(0)).map_err(fail)?;
    if !polars_csv::is_utf8(&mut *file)? {
        return Ok(Kind::Unreadable("application/octet-stream"));
    }
    // The head's whole characters.
    let text = match std::str::from_utf8(&head) {
        Ok(text) => text,
        Err(e) => std::str::from_utf8(&head[..e.valid_up_to()]).unwrap_or_default(),
    };
    let trimmed = text.trim_start();
    if trimmed.starts_with('{') || trimmed.starts_with('[') {
        file.seek(SeekFrom::Start(0)).map_err(fail)?;
        let reader = std::io::BufReader::with_capacity(CHUNK, &mut *file);
        if serde_json::from_reader::<_, serde::de::IgnoredAny>(reader).is_ok() {
            return Ok(Kind::Json);
        }
    }
    let head: String = trimmed
        .chars()
        .take(1024)
        .collect::<String>()
        .to_lowercase();
    if head.starts_with("<?xml") {
        return Ok(Kind::Unreadable("text/xml"));
    }
    if head.starts_with('<')
        && ["<!doctype html", "<html", "<head", "<body", "<title"]
            .iter()
            .any(|tag| head.contains(tag))
    {
        return Ok(Kind::Unreadable("text/html"));
    }
    Ok(Kind::Csv)
}

/// The column types of rows, as `infer_dtype` and `convert_data_type` typed the frame
/// `frame_from_records` made of them: in the order columns first appear.
pub fn column_types(rows: &[PyValue]) -> Vec<(String, &'static str)> {
    let mut types = Types::default();
    for row in rows {
        types.add(row);
    }
    types.finish()
}

/// Column types, taken a row at a time.
#[derive(Default)]
pub struct Types {
    columns: Vec<(String, Seen)>,
}

impl Types {
    pub fn add(&mut self, row: &PyValue) {
        for (key, value) in row.as_dict().unwrap_or_default() {
            let at = match self.columns.iter().position(|(k, _)| k == key) {
                Some(at) => at,
                None => {
                    self.columns.push((key.clone(), Seen::default()));
                    self.columns.len() - 1
                }
            };
            self.columns[at].1.add(value);
        }
    }

    pub fn is_empty(&self) -> bool {
        self.columns.is_empty()
    }

    pub fn finish(self) -> Vec<(String, &'static str)> {
        self.columns
            .into_iter()
            .map(|(name, seen)| (name, seen.kind()))
            .collect()
    }
}

/// A column's values, counted by kind.
#[derive(Default)]
struct Seen {
    present: usize,
    ints: usize,
    numbers: usize,
    bools: usize,
    texts: usize,
    /// Python types for 'mixed': list 0, dict 1, str 2, bool 3, others 4; in the order seen.
    counts: Vec<(u8, usize)>,
}

impl Seen {
    fn add(&mut self, value: &PyValue) {
        let kind = match value {
            PyValue::Null => return,
            PyValue::Int(_) => {
                self.ints += 1;
                self.numbers += 1;
                4
            }
            PyValue::Float(_) | PyValue::Decimal(_) => {
                self.numbers += 1;
                4
            }
            PyValue::Bool(_) => {
                self.bools += 1;
                3
            }
            PyValue::Str(_) => {
                self.texts += 1;
                2
            }
            PyValue::List(_) => 0,
            PyValue::Dict(_) => 1,
        };
        self.present += 1;
        match self.counts.iter_mut().find(|(k, _)| *k == kind) {
            Some(count) => count.1 += 1,
            None => self.counts.push((kind, 1)),
        }
    }

    fn kind(&self) -> &'static str {
        let all = |n: usize| self.present > 0 && n == self.present;
        if self.present == 0 {
            return "string";
        }
        if all(self.ints) {
            return "integer";
        }
        if all(self.numbers) {
            return "number";
        }
        if all(self.bools) {
            return "boolean";
        }
        if all(self.texts) {
            return "string";
        }
        // 'mixed-integer': integers among other things.
        if self.ints > 0 {
            return "string";
        }
        // 'mixed': the most common Python type (the first seen among equals).
        let most = self
            .counts
            .iter()
            .fold(None::<(u8, usize)>, |best, &(kind, n)| match best {
                Some((_, m)) if m >= n => best,
                _ => Some((kind, n)),
            })
            .map(|(kind, _)| kind);
        match most {
            Some(0) => "array",
            Some(1) => "object",
            _ => "string",
        }
    }
}

/// A Python datetime's `isoformat()`.
fn isoformat(at: &chrono::NaiveDateTime) -> String {
    use chrono::Timelike;
    let micros = at.nanosecond() / 1000;
    if micros > 0 {
        format!("{}.{micros:06}", at.format("%Y-%m-%dT%H:%M:%S"))
    } else {
        at.format("%Y-%m-%dT%H:%M:%S").to_string()
    }
}

/// A cell as openpyxl read it: integral numbers as integers, dates as date-times.
#[derive(Debug, Clone, PartialEq)]
enum Cell {
    Empty,
    Int(String),
    Float(f64),
    Bool(bool),
    DateTime(String),
    Text(String),
}

fn cell(data: &calamine::Data) -> Cell {
    use calamine::Data;
    match data {
        Data::Empty => Cell::Empty,
        Data::Int(i) => Cell::Int(i.to_string()),
        Data::Float(f) if f.fract() == 0.0 && f.abs() < 9.0e15 => {
            Cell::Int(format!("{}", *f as i64))
        }
        Data::Float(f) => Cell::Float(*f),
        Data::Bool(b) => Cell::Bool(*b),
        Data::DateTime(at) => match at.as_datetime() {
            Some(at) => Cell::DateTime(isoformat(&at)),
            None => Cell::Float(at.as_f64()),
        },
        Data::DateTimeIso(text) | Data::DurationIso(text) => Cell::Text(text.clone()),
        Data::String(text) => Cell::Text(text.clone()),
        Data::Error(e) => Cell::Text(format!("#{e:?}")),
    }
}

/// A column of cells as pandas' read_excel typed it, as the Python values of its records.
fn excel_column(cells: &[Cell]) -> Vec<PyValue> {
    let present: Vec<&Cell> = cells.iter().filter(|c| **c != Cell::Empty).collect();
    let missing = present.len() < cells.len();
    let only = |f: fn(&Cell) -> bool| !present.is_empty() && present.iter().all(|c| f(c));
    let to_float = |c: &Cell| match c {
        Cell::Int(i) => PyValue::Float(i.parse().unwrap_or(f64::NAN)),
        Cell::Float(f) => PyValue::Float(*f),
        Cell::Bool(b) => PyValue::Float(if *b { 1.0 } else { 0.0 }),
        _ => PyValue::Null,
    };
    let numeric_column = only(|c| matches!(c, Cell::Int(_) | Cell::Float(_)))
        && (missing || present.iter().any(|c| matches!(c, Cell::Float(_))));
    let bools_with_gaps = only(|c| matches!(c, Cell::Bool(_))) && missing;
    cells
        .iter()
        .map(|c| match c {
            Cell::Empty => PyValue::Null,
            // A column of numbers with gaps or fractions is float64; booleans with gaps too.
            _ if numeric_column || bools_with_gaps => to_float(c),
            Cell::Int(i) => PyValue::Int(i.clone()),
            Cell::Float(f) => PyValue::Float(*f),
            Cell::Bool(b) => PyValue::Bool(*b),
            Cell::DateTime(t) | Cell::Text(t) => PyValue::Str(t.clone()),
        })
        .collect()
}

/// pandas' `read_excel(header=0 or None)` of the first sheet, as records.
fn excel_rows(body: &[u8], has_header: bool) -> Result<Vec<PyValue>, SingerError> {
    use calamine::Reader;
    let mut book = calamine::open_workbook_auto_from_rs(std::io::Cursor::new(body.to_vec()))
        .map_err(|e| {
            invalid(format!(
                "Problems reading file: {e}. Check if extension is XLSX"
            ))
        })?;
    let range = book
        .worksheet_range_at(0)
        .ok_or_else(|| invalid("The workbook has no sheet."))?
        .map_err(|e| invalid(format!("The workbook's first sheet: {e}")))?;
    let mut rows: Vec<Vec<Cell>> = range.rows().map(|r| r.iter().map(cell).collect()).collect();
    let width = rows.iter().map(Vec::len).max().unwrap_or(0);
    for row in &mut rows {
        row.resize(width, Cell::Empty);
    }
    let names: Vec<String> = if has_header && !rows.is_empty() {
        let header = rows.remove(0);
        let mut names: Vec<String> = Vec::with_capacity(width);
        for (index, c) in header.iter().enumerate() {
            let base = match c {
                Cell::Empty => format!("Unnamed: {index}"),
                Cell::Int(i) => i.clone(),
                Cell::Float(f) => mage_singer::pyvalue::float_str(*f),
                Cell::Bool(b) => if *b { "True" } else { "False" }.to_string(),
                Cell::DateTime(t) | Cell::Text(t) => t.clone(),
            };
            // pandas' duplicate names: name, name.1, name.2, ...
            let mut name = base.clone();
            let mut n = 1;
            while names.contains(&name) {
                name = format!("{base}.{n}");
                n += 1;
            }
            names.push(name);
        }
        names
    } else {
        (0..width).map(|i| i.to_string()).collect()
    };
    let columns: Vec<Vec<PyValue>> = (0..width)
        .map(|index| {
            let cells: Vec<Cell> = rows.iter().map(|r| r[index].clone()).collect();
            excel_column(&cells)
        })
        .collect();
    Ok((0..rows.len())
        .map(|row| {
            PyValue::Dict(
                names
                    .iter()
                    .zip(&columns)
                    .map(|(name, column)| (name.clone(), column[row].clone()))
                    .collect(),
            )
        })
        .collect())
}

/// A CSV answer as Polars read it: its columns typed by a first pass over the file.
fn csv_answer(file: File, separator: u8, has_header: bool) -> Result<Answer, SingerError> {
    let options = polars_csv::Options {
        separator,
        has_header,
    };
    let header = polars_csv::header_from(reader_of(&file)?, options).map_err(invalid)?;
    Ok(Answer::Csv {
        file,
        header,
        options,
    })
}

/// A reader of a file from its start.
fn reader_of(file: &File) -> Result<BufReader<File>, SingerError> {
    let fail = |e: std::io::Error| invalid(format!("reading the answer: {e}"));
    let mut file = file.try_clone().map_err(fail)?;
    file.seek(SeekFrom::Start(0)).map_err(fail)?;
    Ok(BufReader::with_capacity(CHUNK, file))
}

/// requests' form encoding of a payload: scalars as `str()`, lists repeated, None left out.
fn form(payload: &PyValue) -> Option<String> {
    let pairs = payload.as_dict()?;
    let mut out = url::form_urlencoded::Serializer::new(String::new());
    for (key, value) in pairs {
        let values: Vec<&PyValue> = match value {
            PyValue::List(items) => items.iter().collect(),
            PyValue::Dict(items) => {
                for (inner, _) in items {
                    out.append_pair(key, inner);
                }
                continue;
            }
            other => vec![other],
        };
        for value in values {
            if !value.is_null() {
                out.append_pair(key, &value.py_str_any());
            }
        }
    }
    Some(out.finish())
}

/// An answer's rows.
pub enum Answer {
    Rows(Vec<PyValue>),
    /// CSV text in a temporary file, read a row at a time.
    Csv {
        file: File,
        header: polars_csv::Header,
        options: polars_csv::Options,
    },
    /// A JSON answer: its text, where each row is in it, and the names of rows that are
    /// not objects (lists or values).
    Json {
        text: String,
        spans: Vec<(usize, usize)>,
        columns: Option<Vec<String>>,
    },
}

impl Answer {
    /// Each row, in order, as an object.
    pub fn into_each(
        self,
        mut each: impl FnMut(PyValue) -> Result<(), SingerError>,
    ) -> Result<(), SingerError> {
        match self {
            Answer::Rows(rows) => rows.into_iter().try_for_each(each),
            Answer::Csv {
                file,
                header,
                options,
            } => {
                let mut failure = None;
                polars_csv::for_each_row_from(reader_of(&file)?, &header, options, |values| {
                    let row = PyValue::Dict(
                        header
                            .names
                            .iter()
                            .cloned()
                            .zip(values.iter().cloned())
                            .collect(),
                    );
                    each(row).map_err(|e| {
                        let message = e.to_string();
                        failure = Some(e);
                        message
                    })
                })
                .map_err(|e| failure.take().unwrap_or_else(|| invalid(e)))
            }
            Answer::Json {
                text,
                spans,
                columns,
            } => {
                for (start, end) in spans {
                    let item = PyValue::parse(&text[start..end])?;
                    each(match &columns {
                        None => item,
                        Some(columns) => {
                            let mut values = match item {
                                PyValue::List(values) => values,
                                other => vec![other],
                            }
                            .into_iter();
                            PyValue::Dict(
                                columns
                                    .iter()
                                    .map(|c| (c.clone(), values.next().unwrap_or(PyValue::Null)))
                                    .collect(),
                            )
                        }
                    })?;
                }
                Ok(())
            }
        }
    }
}

/// Where `dig(answer, path)` is in a JSON text, read without building the answer: None when
/// it is null or a key is missing.
fn dig_span(text: &str, path: &str) -> Result<Option<(usize, usize)>, SingerError> {
    use serde_json::value::RawValue;
    let mut current: &RawValue =
        serde_json::from_str(text).map_err(|e| invalid(format!("The JSON answer: {e}")))?;
    for part in path.split('.').map(str::trim) {
        let raw = current.get().trim_start();
        if let Some((key, index)) = part
            .strip_suffix(']')
            .and_then(|p| p.rfind('[').map(|at| (&p[..at], &p[at + 1..])))
        {
            let index: usize = index
                .parse()
                .map_err(|_| invalid(format!("response_parser {path}: {part} has no index")))?;
            if key.is_empty() {
                return Err(invalid(format!(
                    "response_parser {path}: {part} names no key before its index"
                )));
            }
            let pairs = object(current, path)?;
            let list = pairs
                .iter()
                .find(|(k, _)| k == key)
                .map(|(_, v)| *v)
                .ok_or_else(|| invalid(format!("response_parser {path}: no key {key}")))?;
            let items: Vec<&RawValue> = serde_json::from_str(list.get())
                .map_err(|_| invalid(format!("response_parser {path}: {key} is not a list")))?;
            current = items.get(index).copied().ok_or_else(|| {
                invalid(format!("response_parser {path}: {key} has no item {index}"))
            })?;
        } else if raw.starts_with('{') {
            match object(current, path)?.into_iter().find(|(k, _)| k == part) {
                Some((_, value)) => current = value,
                None => return Ok(None),
            }
        } else if !falsy(raw) {
            return Err(invalid(format!(
                "response_parser {path}: {part} is not a key of {}",
                short(raw)
            )));
        }
    }
    let found = current.get();
    if found.trim() == "null" {
        return Ok(None);
    }
    let at = found.as_ptr() as usize - text.as_ptr() as usize;
    Ok(Some((at, at + found.len())))
}

/// A JSON object's keys and values, the values borrowed from its text.
fn object<'a>(
    raw: &'a serde_json::value::RawValue,
    path: &str,
) -> Result<Vec<(String, &'a serde_json::value::RawValue)>, SingerError> {
    serde_json::from_str::<std::collections::BTreeMap<String, &'a serde_json::value::RawValue>>(
        raw.get(),
    )
    .map(|map| map.into_iter().collect())
    .map_err(|_| {
        invalid(format!(
            "response_parser {path}: {} is not an object",
            short(raw.get())
        ))
    })
}

/// Python's falsy JSON values: null, false, 0, "", [] and {}.
fn falsy(raw: &str) -> bool {
    let raw = raw.trim();
    matches!(raw, "null" | "false" | "\"\"" | "[]" | "{}")
        || raw.parse::<f64>().is_ok_and(|f| f == 0.0)
        || (raw.starts_with('[') && raw[1..raw.len() - 1].trim().is_empty())
        || (raw.starts_with('{') && raw[1..raw.len() - 1].trim().is_empty())
}

fn short(text: &str) -> String {
    let short: String = text.chars().take(80).collect();
    if short.len() < text.len() {
        format!("{short}...")
    } else {
        short
    }
}

pub struct ApiSource {
    config: PyValue,
}

impl ApiSource {
    pub fn new(config: &PyValue) -> Result<ApiSource, SingerError> {
        if text(config, "url").is_none_or(|u| u.is_empty()) {
            return Err(invalid("The api source needs url in its config."));
        }
        Ok(ApiSource {
            config: config.clone(),
        })
    }

    fn url(&self) -> Result<String, SingerError> {
        let raw = text(&self.config, "url").unwrap_or_default();
        let Some(query) = self.config.get("query").and_then(PyValue::as_dict) else {
            return Ok(raw);
        };
        if query.is_empty() {
            return Ok(raw);
        }
        let mut url = url::Url::parse(&raw).map_err(|e| invalid(format!("url {raw}: {e}")))?;
        // The URL's own parameters, then the config's (which win).
        let mut pairs: Vec<(String, String)> = url
            .query_pairs()
            .map(|(k, v)| (k.into_owned(), v.into_owned()))
            .filter(|(k, _)| !query.iter().any(|(q, _)| q == k))
            .collect();
        for (key, value) in query {
            pairs.push((key.clone(), value.py_str_any()));
        }
        url.query_pairs_mut().clear().extend_pairs(pairs);
        Ok(url.to_string())
    }

    /// The answer's status and body, in a temporary file.
    fn fetch(&self) -> Result<(u16, File), SingerError> {
        let url = self.url()?;
        let verify = self
            .config
            .get("verify_ssl")
            .is_none_or(|v| v.is_null() || v.truthy());
        let agent: ureq::Agent = ureq::Agent::config_builder()
            .timeout_global(Some(TIMEOUT))
            .http_status_as_error(false)
            .tls_config(
                ureq::tls::TlsConfig::builder()
                    .disable_verification(!verify)
                    .build(),
            )
            .build()
            .into();
        let mut headers: Vec<(String, String)> = vec![("user-agent".into(), USER_AGENT.into())];
        for (name, value) in self
            .config
            .get("headers")
            .and_then(PyValue::as_dict)
            .unwrap_or_default()
        {
            headers.retain(|(n, _)| !n.eq_ignore_ascii_case(name));
            headers.push((name.clone(), value.py_str_any()));
        }
        let post = text(&self.config, "method").is_some_and(|m| m.eq_ignore_ascii_case("POST"));
        let payload = self.config.get("payload").filter(|p| !p.is_null());
        // Headers that say JSON get the payload as JSON (Python sent a form under them).
        let json_body = headers.iter().any(|(name, value)| {
            name.eq_ignore_ascii_case("content-type") && value.to_lowercase().contains("json")
        });
        let body = payload.map(|p| match (json_body, form(p)) {
            (true, _) if !matches!(p, PyValue::Str(_)) => (p.dumps(), None),
            (false, Some(form)) => (form, Some("application/x-www-form-urlencoded")),
            _ => (p.py_str_any(), None),
        });
        let mut attempt = 0;
        loop {
            let answer = if post {
                let mut request = agent.post(&url);
                for (name, value) in &headers {
                    request = request.header(name, value);
                }
                match &body {
                    Some((text, kind)) => {
                        if let Some(kind) = kind {
                            request = request.header("Content-Type", *kind);
                        }
                        request.send(text.as_str())
                    }
                    None => request.send_empty(),
                }
            } else {
                let mut request = agent.get(&url);
                for (name, value) in &headers {
                    request = request.header(name, value);
                }
                match &body {
                    Some((text, kind)) => {
                        let mut request = request.force_send_body();
                        if let Some(kind) = kind {
                            request = request.header("Content-Type", *kind);
                        }
                        request.send(text.as_str())
                    }
                    None => request.call(),
                }
            };
            match answer {
                Ok(mut response) => {
                    let status = response.status().as_u16();
                    let fail = |e: std::io::Error| {
                        invalid(format!(
                            "Reading the answer of {url} into a temporary file: {e}"
                        ))
                    };
                    let mut out = std::io::BufWriter::with_capacity(
                        CHUNK,
                        tempfile::tempfile().map_err(fail)?,
                    );
                    let mut body = response.body_mut().with_config().limit(u64::MAX).reader();
                    std::io::copy(&mut body, &mut out)
                        .map_err(|e| invalid(format!("Reading the answer of {url}: {e}")))?;
                    out.flush().map_err(fail)?;
                    let file = out.into_inner().map_err(|e| fail(e.into_error()))?;
                    return Ok((status, file));
                }
                // A connection that failed is tried again, as requests' adapter retried it.
                Err(e)
                    if attempt < 3
                        && matches!(e, ureq::Error::Io(_) | ureq::Error::ConnectionFailed) =>
                {
                    attempt += 1;
                    std::thread::sleep(Duration::from_millis(500 * attempt));
                }
                Err(e) => return Err(invalid(format!("API request to {url} failed: {e}"))),
            }
        }
    }

    /// `--test_connection`: the API answers 200.
    pub fn check(&self) -> Result<(), SingerError> {
        let (status, _) = self.fetch()?;
        if status != 200 {
            return Err(invalid(format!(
                "API response status code is {status}, must be 200."
            )));
        }
        Ok(())
    }

    /// `load_data`: the answer's rows.
    pub fn answer(&self) -> Result<Answer, SingerError> {
        let (status, mut body) = self.fetch()?;
        let url = text(&self.config, "url").unwrap_or_default();
        let fail = |e: std::io::Error| invalid(format!("reading the answer of {url}: {e}"));
        if !(200..300).contains(&status) {
            let mut start = Vec::new();
            reader_of(&body)?
                .take(1200)
                .read_to_end(&mut start)
                .map_err(fail)?;
            return Err(invalid(format!(
                "The API answered {status} to {url}: {}",
                String::from_utf8_lossy(&start)
                    .chars()
                    .take(300)
                    .collect::<String>()
            )));
        }
        let separator = text(&self.config, "separator").unwrap_or_else(|| ",".into());
        let separator = match separator.as_bytes() {
            [one] => *one,
            _ => {
                return Err(invalid(format!(
                    "The separator must be one byte, not {separator:?}."
                )));
            }
        };
        let has_header = self.config.get("has_header").is_some_and(PyValue::truthy);
        let csv = |file: File, separator: u8| {
            if !polars_csv::is_utf8(reader_of(&file)?).map_err(invalid)? {
                return Err(invalid(format!("The answer of {url} is not UTF-8 text.")));
            }
            csv_answer(file, separator, has_header)
        };
        let bytes = |file: &File| -> Result<Vec<u8>, SingerError> {
            let mut bytes = Vec::new();
            reader_of(file)?.read_to_end(&mut bytes).map_err(fail)?;
            Ok(bytes)
        };
        if url.starts_with("https://docs.google") {
            return if url.ends_with("output=csv") {
                csv(body, separator)
            } else if url.ends_with("output=tsv") {
                csv(body, b'\t')
            } else if url.ends_with("output=xlsx") {
                excel_rows(&bytes(&body)?, has_header).map(Answer::Rows)
            } else {
                Err(invalid("Extension not allowed, please use CSV,TSV or XLSX"))
            };
        }
        match kind_of(&mut body).map_err(invalid)? {
            Kind::Csv => csv_answer(body, separator, has_header),
            Kind::Gzip => {
                // Gunzipped into another temporary file.
                let mut out =
                    std::io::BufWriter::with_capacity(CHUNK, tempfile::tempfile().map_err(fail)?);
                std::io::copy(
                    &mut flate2::bufread::MultiGzDecoder::new(reader_of(&body)?),
                    &mut out,
                )
                .map_err(|e| invalid(format!("The gzipped answer of {url}: {e}")))?;
                let text = out.into_inner().map_err(|e| fail(e.into_error()))?;
                csv(text, separator)
            }
            // A workbook is read whole, as pandas read it.
            Kind::Excel => excel_rows(&bytes(&body)?, has_header).map(Answer::Rows),
            Kind::Json => {
                let text = String::from_utf8(bytes(&body)?).map_err(|e| invalid(e.to_string()))?;
                self.json_answer(text)
            }
            Kind::Unreadable(kind) => Err(invalid(format!(
                "Problems reading file {kind}. Check if extension is XLSX"
            ))),
        }
    }

    /// A JSON answer: its text and where each row is in it, read a row at a time.
    fn json_answer(&self, text: String) -> Result<Answer, SingerError> {
        use serde_json::value::RawValue;
        let whole = {
            let trimmed = text.trim();
            let start = trimmed.as_ptr() as usize - text.as_ptr() as usize;
            (start, start + trimmed.len())
        };
        let (start, end) = match text_of_parser(&self.config) {
            Some(parser) => dig_span(&text, &parser)?
                .ok_or_else(|| invalid(format!("API response with parser {parser} is None.")))?,
            None => whole,
        };
        let target = &text[start..end];
        let span_of = |raw: &RawValue| {
            let inner = raw.get();
            let at = inner.as_ptr() as usize - text.as_ptr() as usize;
            (at, at + inner.len())
        };
        let spans: Vec<(usize, usize)> = if target.starts_with('[') {
            let items: Vec<&RawValue> =
                serde_json::from_str(target).map_err(|e| invalid(e.to_string()))?;
            items.into_iter().map(span_of).collect()
        } else if target == "null" {
            return Err(invalid("API response is None."));
        } else {
            // An object is one row.
            vec![(start, end)]
        };
        let needs_columns = spans
            .first()
            .is_some_and(|&(s, _)| !text[s..].starts_with('{'));
        let columns = if needs_columns {
            Some(
                match self
                    .config
                    .get("columns")
                    .and_then(PyValue::as_list)
                    .filter(|c| !c.is_empty())
                {
                    Some(columns) => columns.iter().map(PyValue::py_str_any).collect(),
                    None => {
                        let width = if text[spans[0].0..].starts_with('[') {
                            spans
                                .iter()
                                .filter_map(|&(s, e)| {
                                    serde_json::from_str::<Vec<&RawValue>>(&text[s..e])
                                        .ok()
                                        .map(|items| items.len())
                                })
                                .max()
                                .unwrap_or(0)
                        } else {
                            1
                        };
                        (0..width).map(|i| format!("col{i}")).collect()
                    }
                },
            )
        } else {
            None
        };
        Ok(Answer::Json {
            text,
            spans,
            columns,
        })
    }

    /// `--discover`: the `api` stream, typed by the answer's rows (none without rows).
    pub fn discover(&self) -> Result<PyValue, SingerError> {
        let mut types = Types::default();
        let mut any = false;
        self.answer()?.into_each(|row| {
            any = true;
            types.add(&row);
            Ok(())
        })?;
        let mut streams = Vec::new();
        if any {
            streams.push(catalog_entry(&types.finish()));
        }
        Ok(PyValue::Dict(vec![(
            "streams".into(),
            PyValue::List(streams),
        )]))
    }

    /// `--load_sample_data`: the answer's rows.
    pub fn sample(&self, streams: &[String]) -> Result<Vec<(String, Vec<PyValue>)>, SingerError> {
        let mut samples = Vec::new();
        let mut rows: Option<Vec<PyValue>> = None;
        for name in streams {
            if rows.is_none() {
                let mut all = Vec::new();
                self.answer()?.into_each(|row| {
                    all.push(row);
                    Ok(())
                })?;
                rows = Some(all);
            }
            samples.push((name.clone(), rows.clone().unwrap_or_default()));
        }
        Ok(samples)
    }

    /// Syncs the catalog's selected streams: each is the answer's rows.
    pub fn sync(
        &self,
        catalog: &PyValue,
        state: Option<&PyValue>,
        selected: Option<&[String]>,
        out: &mut dyn std::io::Write,
        log: Log<'_>,
    ) -> Result<Counts, SingerError> {
        let mut plans = mage_singer::source::plan(
            catalog,
            state,
            &PyValue::Dict(Vec::new()),
            selected,
            &mage_singer::source::SqlDialect::Postgres {
                schema: String::new(),
            },
            mage_singer::source::Batch::default(),
        )?;
        for plan in &mut plans {
            // Nothing is queried: the log names no query.
            plan.query.clear();
        }
        let mut session = Session {
            source: self,
            answer: None,
        };
        mage_singer::source::sync(
            &plans,
            &mut session,
            out,
            log,
            mage_singer::RetryPolicy::from_env(),
            &std::thread::sleep,
        )
    }
}

fn text_of_parser(config: &PyValue) -> Option<String> {
    text(config, "response_parser").filter(|p| !p.is_empty())
}

struct Session<'a> {
    source: &'a ApiSource,
    /// The answer, asked once.
    answer: Option<Answer>,
}

impl SourceSession for Session<'_> {
    fn open(&mut self) -> Result<(), SingerError> {
        Ok(())
    }

    fn read(&mut self, stream: &StreamPlan, rows: &mut RowLines<'_>) -> Result<(), SingerError> {
        let answer = match self.answer.take() {
            Some(answer) => answer,
            None => self.source.answer()?,
        };
        let names = stream.record_columns();
        // Each row's values are moved out as it is written; a JSON row is read just then.
        answer.into_each(|row| {
            let mut pairs = match row {
                PyValue::Dict(pairs) => pairs,
                _ => Vec::new(),
            };
            let values = names
                .iter()
                .map(|name| {
                    pairs
                        .iter_mut()
                        .find(|(k, _)| k == name)
                        .map_or(PyValue::Null, |(_, v)| std::mem::replace(v, PyValue::Null))
                })
                .collect();
            rows.row(values)
        })
    }
}

/// The catalog entry the Python source made: FULL_TABLE, no keys, every column available.
fn catalog_entry(columns: &[(String, &'static str)]) -> PyValue {
    let str_ = |s: &str| PyValue::Str(s.into());
    let mut metadata = vec![PyValue::Dict(vec![
        ("breadcrumb".into(), PyValue::List(Vec::new())),
        (
            "metadata".into(),
            PyValue::Dict(vec![
                ("table-key-properties".into(), PyValue::List(Vec::new())),
                ("forced-replication-method".into(), str_("FULL_TABLE")),
                ("inclusion".into(), str_("available")),
                ("schema-name".into(), str_(STREAM)),
            ]),
        ),
    ])];
    let mut properties = Vec::with_capacity(columns.len());
    for (name, kind) in columns {
        metadata.push(PyValue::Dict(vec![
            (
                "breadcrumb".into(),
                PyValue::List(vec![str_("properties"), str_(name)]),
            ),
            (
                "metadata".into(),
                PyValue::Dict(vec![("inclusion".into(), str_("available"))]),
            ),
        ]));
        properties.push((
            name.clone(),
            PyValue::Dict(vec![(
                "type".into(),
                PyValue::List(vec![str_("null"), str_(kind)]),
            )]),
        ));
    }
    PyValue::Dict(vec![
        ("tap_stream_id".into(), str_(STREAM)),
        ("replication_method".into(), str_("FULL_TABLE")),
        ("key_properties".into(), PyValue::List(Vec::new())),
        (
            "schema".into(),
            PyValue::Dict(vec![
                ("properties".into(), PyValue::Dict(properties)),
                ("type".into(), str_("object")),
            ]),
        ),
        ("stream".into(), str_(STREAM)),
        ("metadata".into(), PyValue::List(metadata)),
        ("auto_add_new_fields".into(), PyValue::Bool(false)),
        ("unique_conflict_method".into(), str_("UPDATE")),
    ])
}

#[cfg(test)]
mod tests {
    use super::*;

    fn rows(text: &str) -> Vec<PyValue> {
        PyValue::parse(text).unwrap().as_list().unwrap().to_vec()
    }

    #[test]
    fn columns_are_typed_as_pandas_typed_them() {
        let types = column_types(&rows(
            r#"[{"i": 1, "f": 1.5, "b": true, "s": "x", "l": [1], "d": {"a": 1}, "m": 1,
                 "n": null, "if": 1, "big": 1180591620717411303424},
                {"i": null, "f": null, "b": null, "s": null, "l": [], "d": null, "m": "x",
                 "n": null, "if": 2.5, "late": "x"}]"#,
        ));
        assert_eq!(
            types,
            [
                ("i", "integer"),
                ("f", "number"),
                ("b", "boolean"),
                ("s", "string"),
                ("l", "array"),
                ("d", "object"),
                ("m", "string"),
                ("n", "string"),
                ("if", "number"),
                ("big", "integer"),
                ("late", "string"),
            ]
            .map(|(n, t)| (n.to_string(), t))
        );
        // 'mixed': the most common type.
        assert_eq!(
            column_types(&rows(r#"[{"x": [1]}, {"x": {"a": 1}}, {"x": {"b": 2}}]"#))[0].1,
            "object"
        );
        assert_eq!(
            column_types(&rows(r#"[{"x": 1.5}, {"x": "a"}]"#))[0].1,
            "string"
        );
    }

    #[test]
    fn answers_are_told_apart_as_libmagic_told_them() {
        let kind_of = |bytes: &[u8]| {
            let mut file = tempfile::tempfile().unwrap();
            file.write_all(bytes).unwrap();
            super::kind_of(&mut file).unwrap()
        };
        assert_eq!(kind_of(b"a,b\n1,2\n"), Kind::Csv);
        assert_eq!(kind_of(b"[{\"a\": 1}]"), Kind::Json);
        assert_eq!(kind_of(b"  {\"a\": 1}"), Kind::Json);
        assert_eq!(kind_of(b"\"text\""), Kind::Csv);
        assert_eq!(kind_of(b"[1, 2"), Kind::Csv);
        assert_eq!(kind_of(b"\x1f\x8b\x08\x00"), Kind::Gzip);
        assert_eq!(kind_of(b"PK\x03\x04rest"), Kind::Excel);
        assert_eq!(
            kind_of(b"<!DOCTYPE html><html></html>"),
            Kind::Unreadable("text/html")
        );
        assert_eq!(kind_of(b""), Kind::Unreadable("application/x-empty"));
    }

    #[test]
    fn parsers_dig_as_the_python_source_dug() {
        let text = r#"{"data": {"items": [1], "meta": [{"rows": [2]}], "none": null}}"#;
        let at = |path: &str| dig_span(text, path).unwrap().map(|(s, e)| &text[s..e]);
        assert_eq!(at("data.items"), Some("[1]"));
        assert_eq!(at("data.meta[0].rows"), Some("[2]"));
        assert_eq!(at("data.missing"), None);
        assert_eq!(at("data.none"), None);
        assert_eq!(at("data.missing.deeper"), None);
        assert!(dig_span(text, "[0]").is_err());
        assert!(dig_span(text, "data.items.x").is_err());
    }

    #[test]
    fn payloads_are_forms_as_requests_sent_them() {
        let payload =
            PyValue::parse(r#"{"k": "v", "n": 1, "t": true, "l": [1, 2], "x": null, "s": "a b"}"#)
                .unwrap();
        assert_eq!(form(&payload).unwrap(), "k=v&n=1&t=True&l=1&l=2&s=a+b");
    }

    #[test]
    fn excel_columns_are_typed_as_read_excel_typed_them() {
        let ints = [Cell::Int("1".into()), Cell::Int("2".into())];
        assert_eq!(
            excel_column(&ints),
            vec![PyValue::Int("1".into()), PyValue::Int("2".into())]
        );
        let gaps = [Cell::Int("1".into()), Cell::Empty];
        assert_eq!(
            excel_column(&gaps),
            vec![PyValue::Float(1.0), PyValue::Null]
        );
        let flags = [Cell::Bool(true), Cell::Bool(false), Cell::Empty];
        assert_eq!(
            excel_column(&flags),
            vec![PyValue::Float(1.0), PyValue::Float(0.0), PyValue::Null]
        );
        let mixed = [
            Cell::Text("a".into()),
            Cell::Int("2".into()),
            Cell::Bool(true),
        ];
        assert_eq!(
            excel_column(&mixed),
            vec![
                PyValue::Str("a".into()),
                PyValue::Int("2".into()),
                PyValue::Bool(true)
            ]
        );
    }
}
