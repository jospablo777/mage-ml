//! The singer-sdk destinations' run (mage's `destinations/target.py`, `sink.py` and
//! `sqlsink.py`, which ClickHouse, OpenSearch, MongoDB, Elasticsearch and Salesforce use in
//! place of `destinations/base.py`).
//!
//! Lines are read as Python reads them: a line that is not JSON or holds an empty object
//! is logged and skipped, an unknown message type is ignored, a RECORD before its SCHEMA
//! fails. A SCHEMA that changes a stream's schema or key properties makes a new sink, its
//! table prepared at once; the old sink's records are written first. Each record loses
//! its `_sdc_*` fields (with `add_record_metadata`, gets them: see [`METADATA`]), has its
//! date-like fields parsed and its names conformed; a sink
//! writes its records when it holds `max_size` of them and at the end of the input. The
//! state, the last STATE message's value (`{}` without one), is written once all records
//! are, at the end.
//!
//! `ACTIVATE_VERSION` (singer's full table versions, sent by the MongoDB and Salesforce
//! sources): the stream's records read before it are written first, then the writer
//! removes the rows of older versions. Each record of a versioned stream (its RECORD has a
//! `version`) carries it in `_sdc_table_version`, a column added when the first one comes.
//!
//! Different on purpose: a write that fails because the connection or the server was
//! lost is tried again (Python failed); BATCH messages are read ([`crate::batch`]); Python ran
//! `ACTIVATE_VERSION` before writing the records it held, with `<=`, and wrote no versions
//! without record metadata, so it removed the rows of the run's earlier batches (a run of
//! more than one batch kept its last one only); the record metadata columns come in a fixed order (Python's came in a set's
//! order, which changes from run to run), and a SCHEMA sent again unchanged keeps its sink
//! with them too (Python compared it with the schema it had added them to, and made a new
//! sink).

use std::collections::HashMap;
use std::fmt::Write as _;
use std::sync::Arc;

use crate::clickhouse::conform_name;
use crate::coerce::coerce;
use crate::destination::{Output, utc_now_text};
use crate::validate::Draft7Validator;
use crate::{PyValue, RetryPolicy, SingerError};

/// singer-sdk's record metadata (`add_record_metadata`), in the order the columns are added:
/// the extraction time (the message's `time_extracted`), the time read, the batch's time
/// (the time read: mage's sinks have no batch start), the record's own deletion time, the
/// time read in milliseconds since 1970, and the message's `version`.
pub const METADATA: [(&str, &str); 6] = [
    ("_sdc_extracted_at", "date-time"),
    ("_sdc_received_at", "date-time"),
    ("_sdc_batched_at", "date-time"),
    ("_sdc_deleted_at", "date-time"),
    ("_sdc_sequence", "integer"),
    ("_sdc_table_version", "integer"),
];

fn metadata_schema(kind: &str) -> PyValue {
    let text = match kind {
        "date-time" => r#"{"type": ["null", "string"], "format": "date-time"}"#,
        _ => r#"{"type": ["null", "integer"]}"#,
    };
    PyValue::parse(text).expect("a metadata column's schema")
}

/// A record's metadata fields, as `_add_sdc_metadata_to_record` sets them; the other
/// `_sdc_*` fields it held are replaced.
fn add_metadata(fields: &mut Vec<(String, PyValue)>, time_extracted: PyValue, version: PyValue) {
    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default();
    let received = format!("{}+00:00", utc_now_text().replacen(' ', "T", 1));
    let deleted = fields
        .iter()
        .position(|(n, _)| n == "_sdc_deleted_at")
        .map_or(PyValue::Null, |i| fields.remove(i).1);
    fields.retain(|(n, _)| !METADATA.iter().any(|(m, _)| m == n));
    let values = [
        time_extracted,
        PyValue::Str(received.clone()),
        PyValue::Str(received),
        deleted,
        PyValue::Int(now.as_millis().to_string()),
        version,
    ];
    for ((name, _), value) in METADATA.iter().zip(values) {
        fields.push((name.to_string(), value));
    }
}

/// A message's version: an integer.
fn version_number(stream: &str, version: &PyValue) -> Result<i64, SingerError> {
    match version {
        PyValue::Int(digits) => digits.parse().ok(),
        _ => None,
    }
    .ok_or_else(|| {
        invalid(format!(
            "Stream {stream}: the version {} is not an integer.",
            version.dumps()
        ))
    })
}

/// Lines parsed at a time, on up to 8 threads.
const PARSE_CHUNK: usize = 8192;

/// Each line's JSON, in order, parsed on worker threads; with `exact`, numbers a float
/// cannot hold keep their digits ([`PyValue::parse_exact`]).
fn parse_lines(lines: &[String], exact: bool) -> Vec<Result<PyValue, SingerError>> {
    let parse = if exact {
        PyValue::parse_exact
    } else {
        PyValue::parse
    };
    let workers = std::thread::available_parallelism()
        .map_or(4, std::num::NonZero::get)
        .clamp(1, 8);
    let part = lines.len().div_ceil(workers).max(256);
    if lines.len() <= part {
        return lines.iter().map(|l| parse(l)).collect();
    }
    std::thread::scope(|scope| {
        let handles: Vec<_> = lines
            .chunks(part)
            .map(|chunk| scope.spawn(move || chunk.iter().map(|l| parse(l)).collect::<Vec<_>>()))
            .collect();
        handles
            .into_iter()
            .flat_map(|h| h.join().expect("a parser panicked"))
            .collect()
    })
}

/// One column of a sink: its name in the stream, its conformed name and its schema.
#[derive(Debug, Clone)]
pub struct SdkColumn {
    pub name: String,
    pub conformed: String,
    pub schema: PyValue,
    /// `date-time`, `date` or `time` when singer-sdk parses its values.
    pub datelike: Option<String>,
}

/// A stream's sink: its schema as sent, its conformed columns and keys, and its table.
#[derive(Debug, Clone)]
pub struct SdkSink {
    pub stream: String,
    pub schema: PyValue,
    pub key_properties: Option<Vec<String>>,
    pub columns: Vec<SdkColumn>,
    /// The key properties conformed.
    pub keys: Vec<String>,
    /// The table: the config's `table_name`, else the stream name's last `-` part, conformed
    /// (a document sink: the stream name URL quoted).
    pub table: String,
    /// Each column's position by its name in the stream.
    index: HashMap<String, usize>,
    /// Draft 7 validation of each record, for the sinks that validate.
    validator: Option<Arc<Draft7Validator>>,
}

/// How a sink names its table and columns.
#[derive(Debug, Clone, Copy, PartialEq)]
pub enum SdkNames {
    /// SQL sinks (ClickHouse): `conform_name`; the table is the stream name's last `-` part.
    Conformed,
    /// Document sinks (MongoDB): names as sent; the collection is the stream name URL quoted
    /// (`urllib.parse.quote`).
    AsSent,
}

impl SdkNames {
    fn name(self, name: &str) -> Result<String, SingerError> {
        match self {
            SdkNames::Conformed => conform_name(name),
            SdkNames::AsSent => Ok(name.to_string()),
        }
    }
}

/// `urllib.parse.quote(text)`: letters, digits, `_.-~` and `/` as they are, the other bytes
/// of the UTF-8 text as `%XX`.
pub fn url_quote(text: &str) -> String {
    let mut out = String::with_capacity(text.len());
    for byte in text.bytes() {
        if byte.is_ascii_alphanumeric() || b"_.-~/".contains(&byte) {
            out.push(byte as char);
        } else {
            let _ = write!(out, "%{byte:02X}");
        }
    }
    out
}

impl SdkSink {
    fn new(
        stream: &str,
        schema: PyValue,
        key_properties: Option<Vec<String>>,
        options: &SdkOptions,
    ) -> Result<SdkSink, SingerError> {
        let (table_name, record_metadata, names) = (
            options.table_name.as_deref(),
            options.record_metadata,
            options.names,
        );
        let properties = schema
            .get("properties")
            .and_then(PyValue::as_dict)
            .ok_or_else(|| invalid(format!("The SCHEMA of stream {stream} has no properties.")))?;
        let mut columns = Vec::with_capacity(properties.len() + METADATA.len());
        for (name, property) in properties {
            if name.starts_with("_sdc_") && METADATA.iter().any(|(m, _)| m == name) {
                // `_remove_sdc_metadata_from_schema`, or replaced below.
                if !record_metadata {
                    continue;
                }
            }
            columns.push(SdkColumn {
                name: name.clone(),
                conformed: names.name(name)?,
                schema: property.clone(),
                datelike: datelike(property),
            });
        }
        if record_metadata {
            // `_add_sdc_metadata_to_schema`: a column the schema has keeps its place.
            for (name, kind) in METADATA {
                let schema = metadata_schema(kind);
                let column = SdkColumn {
                    name: name.to_string(),
                    conformed: name.to_string(),
                    datelike: datelike(&schema),
                    schema,
                };
                match columns.iter_mut().find(|c| c.name == name) {
                    Some(have) => *have = column,
                    None => columns.push(column),
                }
            }
        }
        no_clashes(
            stream,
            columns
                .iter()
                .map(|c| (c.name.as_str(), c.conformed.as_str())),
        )?;
        let keys = key_properties
            .iter()
            .flatten()
            .map(|k| names.name(k))
            .collect::<Result<_, _>>()?;
        let last = stream.rsplit('-').next().unwrap_or(stream);
        let table = match (table_name, names) {
            (Some(table), _) => table.to_string(),
            (None, SdkNames::Conformed) => conform_name(last)?,
            (None, SdkNames::AsSent) => url_quote(stream),
        };
        let index = columns
            .iter()
            .enumerate()
            .map(|(i, c)| (c.name.clone(), i))
            .collect();
        // singer-sdk validates against the schema as the sink changed it: the record
        // metadata columns added, or taken out.
        let validator = if options.validate {
            let mut checked = schema.clone();
            checked.set(
                "properties",
                PyValue::Dict(
                    columns
                        .iter()
                        .map(|c| (c.name.clone(), c.schema.clone()))
                        .collect(),
                ),
            );
            Some(Arc::new(Draft7Validator::new(&checked).map_err(|e| {
                invalid(format!("Stream {stream}: the schema cannot be read: {e}"))
            })?))
        } else {
            None
        };
        Ok(SdkSink {
            stream: stream.to_string(),
            schema,
            key_properties,
            columns,
            keys,
            table,
            index,
            validator,
        })
    }
}

fn invalid(message: String) -> SingerError {
    SingerError::Invalid(message)
}

/// `get_datelike_property_type`: a string with a date-like format, or an `anyOf` option
/// that is one.
fn datelike(schema: &PyValue) -> Option<String> {
    let of = |s: &PyValue| -> Option<String> {
        let types = match s.get("type") {
            Some(PyValue::Str(t)) => vec![t.as_str()],
            Some(PyValue::List(items)) => items.iter().filter_map(PyValue::as_str).collect(),
            _ => Vec::new(),
        };
        let format = s.get("format").and_then(PyValue::as_str)?;
        (types.contains(&"string") && matches!(format, "date-time" | "date" | "time"))
            .then(|| format.to_string())
    };
    of(schema).or_else(|| {
        schema
            .get("anyOf")
            .and_then(PyValue::as_list)
            .and_then(|options| options.iter().find_map(of))
    })
}

/// `_check_conformed_names_not_duplicated`.
fn no_clashes<'a>(
    stream: &str,
    names: impl Iterator<Item = (&'a str, &'a str)>,
) -> Result<(), SingerError> {
    let mut seen: HashMap<&str, &str> = HashMap::new();
    for (name, conformed) in names {
        if let Some(other) = seen.insert(conformed, name) {
            return Err(invalid(format!(
                "Stream {stream}: {other:?} and {name:?} are both named {conformed:?} once \
                 conformed."
            )));
        }
    }
    Ok(())
}

/// A destination's side of the run.
pub trait SdkWriter {
    /// A new sink's table: made, or given the columns it lacks.
    fn setup(&mut self, sink: &SdkSink) -> Result<(), SingerError>;
    /// Writes records (prepared: conformed names, parsed dates); the rows written.
    fn write(&mut self, sink: &SdkSink, records: &[PyValue]) -> Result<u64, SingerError>;
    /// Opens a new connection before a failed write is tried again.
    fn reconnect(&mut self) -> Result<(), SingerError> {
        Ok(())
    }
    /// What the last write left out without failing (a document the cluster refused, with
    /// failures turned into warnings): logged as WARNING lines.
    fn notices(&mut self) -> Vec<String> {
        Vec::new()
    }
    /// Whether records are read with numbers a float cannot hold kept as their digits, as
    /// [`crate::destination::Writer::exact_numbers`]: for writers that send a number's text.
    fn exact_numbers(&self) -> bool {
        false
    }
    /// A date-like value's text as the destination writes it.
    fn datelike(&self, column: &SdkColumn, text: &str) -> Result<PyValue, SingerError>;
    /// `ACTIVATE_VERSION`: the table keeps the rows of this version (and later ones); the
    /// others, of an older version or none, are removed. Every record read before it is
    /// written.
    fn activate_version(&mut self, sink: &SdkSink, version: i64) -> Result<(), SingerError> {
        let _ = version;
        Err(invalid(format!(
            "Stream {}: this destination does not take ACTIVATE_VERSION messages.",
            sink.stream
        )))
    }
}

/// The column holding each record's version, in versioned streams.
pub const VERSION_COLUMN: &str = "_sdc_table_version";

/// singer-sdk settings the engine's sdk destinations do not read, with why: refused rather
/// than ignored, since the records would reach the destination unmapped.
pub fn refused_setting(config: &PyValue) -> Option<String> {
    config
        .get("stream_maps")
        .is_some_and(PyValue::truthy)
        .then(|| {
            "stream_maps (singer-sdk's inline mappings) are not read by the engine: transform \
             the records in a transformer block before the destination."
                .to_string()
        })
}

pub struct SdkOptions {
    pub table_name: Option<String>,
    /// `add_record_metadata`: each record gets the [`METADATA`] columns.
    pub record_metadata: bool,
    /// Records a sink holds before it writes them (singer-sdk: 10,000).
    pub max_size: usize,
    pub names: SdkNames,
    /// The MongoDB sink's `preprocess_record`: values converted to their column's type
    /// ([`crate::coerce`]), and a field outside the schema refused.
    pub coerce: bool,
    /// singer-sdk's validation of each record (Draft 7 with formats): ClickHouse's sink
    /// turned it off, MongoDB's kept it.
    pub validate: bool,
    /// Full table versions: each versioned record keeps its version, and `ACTIVATE_VERSION`
    /// removes older ones (ClickHouse, MongoDB). Without, `ACTIVATE_VERSION` is logged and
    /// ignored, as singer-sdk's sinks did (the search destinations).
    pub versions: bool,
    pub retry: RetryPolicy,
    pub sleep: Box<dyn Fn(std::time::Duration)>,
}

struct Pending {
    sink: SdkSink,
    records: Vec<PyValue>,
}

pub struct SdkRun<'a> {
    options: SdkOptions,
    writer: &'a mut dyn SdkWriter,
    output: &'a mut dyn Output,
    sinks: Vec<Pending>,
    retired: Vec<Pending>,
    state: PyValue,
    written: HashMap<String, u64>,
}

impl<'a> SdkRun<'a> {
    pub fn new(
        options: SdkOptions,
        writer: &'a mut dyn SdkWriter,
        output: &'a mut dyn Output,
    ) -> SdkRun<'a> {
        SdkRun {
            options,
            writer,
            output,
            sinks: Vec::new(),
            retired: Vec::new(),
            state: PyValue::Dict(Vec::new()),
            written: HashMap::new(),
        }
    }

    fn log(&mut self, message: &str) {
        self.output.log("INFO", message, PyValue::Dict(Vec::new()));
    }

    /// Reads every line, writes the records, then the state.
    pub fn run(mut self, input: impl std::io::BufRead) -> Result<(), SingerError> {
        let mut counts: HashMap<&'static str, u64> = HashMap::new();
        // BATCH messages become the RECORD lines of their files.
        let mut lines = crate::batch::with_batches(
            input
                .lines()
                .map(|l| l.map_err(|e| invalid(format!("reading the input: {e}")))),
        );
        loop {
            // Lines parsed on worker threads a chunk at a time, then handled in order.
            let mut chunk = Vec::with_capacity(PARSE_CHUNK);
            for line in lines.by_ref().take(PARSE_CHUNK) {
                chunk.push(line?);
            }
            if chunk.is_empty() {
                break;
            }
            let parsed = parse_lines(&chunk, self.writer.exact_numbers());
            for (line, parsed) in chunk.iter().zip(parsed) {
                if let Some(kind) = self.handle(line, parsed)? {
                    *counts.entry(kind).or_default() += 1;
                }
            }
        }
        let total: u64 = counts.values().sum();
        self.log(&format!(
            "Target completed reading {total} lines of input ({} records, {} state messages).",
            counts.get("RECORD").copied().unwrap_or(0),
            counts.get("STATE").copied().unwrap_or(0)
        ));
        self.drain_all()?;
        let state = self.state.clone();
        self.log(&format!(
            "Emitting completed target state {}",
            state.dumps()
        ));
        self.output.state(&state)
    }

    /// One parsed line: what kind of message it was, counted, or None.
    fn handle(
        &mut self,
        line: &str,
        parsed: Result<PyValue, SingerError>,
    ) -> Result<Option<&'static str>, SingerError> {
        let Ok(message) = parsed else {
            self.log(&format!("Unable to parse: {line}"));
            return Ok(None);
        };
        if !message.truthy() {
            self.log(&format!(
                "No valid row data {} for line: {line}",
                message.dumps()
            ));
            return Ok(None);
        }
        if !matches!(message, PyValue::Dict(_)) {
            return Err(invalid(format!("A line is not a message: {line}")));
        }
        let kind = message
            .get("type")
            .and_then(PyValue::as_str)
            .unwrap_or_default();
        let counted = match kind {
            "SCHEMA" => {
                self.schema(&message)?;
                "SCHEMA"
            }
            "RECORD" => {
                self.record(message)?;
                "RECORD"
            }
            "STATE" => {
                self.state = message
                    .get("value")
                    .cloned()
                    .ok_or_else(|| invalid(format!("A STATE line has no value: {line}")))?;
                "STATE"
            }
            "ACTIVATE_VERSION" => {
                self.activate(&message)?;
                "ACTIVATE_VERSION"
            }
            _ => return Ok(None),
        };
        Ok(Some(counted))
    }

    fn schema(&mut self, message: &PyValue) -> Result<(), SingerError> {
        let stream = message
            .get("stream")
            .and_then(PyValue::as_str)
            .ok_or_else(|| invalid("A SCHEMA line has no stream.".into()))?
            .to_string();
        let schema = message
            .get("schema")
            .cloned()
            .ok_or_else(|| invalid(format!("The SCHEMA of stream {stream} has no schema.")))?;
        let keys: Option<Vec<String>> = match message.get("key_properties") {
            None | Some(PyValue::Null) => None,
            Some(PyValue::List(items)) => Some(
                items
                    .iter()
                    .map(|k| k.as_str().map_or_else(|| k.dumps(), str::to_string))
                    .collect(),
            ),
            Some(other) => {
                return Err(invalid(format!(
                    "Stream {stream}: key_properties is not a list: {}",
                    other.dumps()
                )));
            }
        };
        if let Some(at) = self.sinks.iter().position(|p| p.sink.stream == stream) {
            let current = &self.sinks[at].sink;
            if current.schema.sorted_dumps() == schema.sorted_dumps()
                && current.key_properties == keys
            {
                self.log(&format!(
                    "No changes detected in SCHEMA message for stream '{stream}'. Ignoring."
                ));
                return Ok(());
            }
            self.log(&format!(
                "Schema or key properties for {stream} stream have changed. Initializing a \
                 new {stream} sink..."
            ));
            let old = self.sinks.remove(at);
            self.retired.push(old);
        }
        let sink = SdkSink::new(&stream, schema, keys, &self.options)?;
        self.log(&format!("Initializing target sink for stream {stream} ..."));
        self.retried(
            &format!("Preparing the table of stream {stream}"),
            |writer| writer.setup(&sink),
        )?;
        self.sinks.push(Pending {
            sink,
            records: Vec::new(),
        });
        Ok(())
    }

    fn record(&mut self, message: PyValue) -> Result<(), SingerError> {
        let stream = message
            .get("stream")
            .and_then(PyValue::as_str)
            .ok_or_else(|| invalid("A RECORD line has no stream.".into()))?
            .to_string();
        let Some(at) = self.sinks.iter().position(|p| p.sink.stream == stream) else {
            return Err(invalid(format!(
                "A record for stream {stream} was encountered before a corresponding schema."
            )));
        };
        let metadata = self.options.record_metadata.then(|| {
            let field = |key| message.get(key).cloned().unwrap_or(PyValue::Null);
            (field("time_extracted"), field("version"))
        });
        // A versioned stream's record keeps its version (with record metadata, it is one).
        let version = match message.get("version") {
            Some(version)
                if self.options.versions && !self.options.record_metadata && !version.is_null() =>
            {
                version_number(&stream, version)?;
                self.version_column(at)?;
                Some(version.clone())
            }
            _ => None,
        };
        let record = message
            .take("record")
            .ok_or_else(|| invalid(format!("A RECORD of stream {stream} has no record.")))?;
        let PyValue::Dict(mut fields) = record else {
            return Err(invalid(format!(
                "A RECORD of stream {stream} is not an object."
            )));
        };
        if let Some((time_extracted, version)) = metadata {
            add_metadata(&mut fields, time_extracted, version);
        } else {
            fields.retain(|(name, _)| {
                !(name.starts_with("_sdc_") && METADATA.iter().any(|(m, _)| m == name))
            });
        }
        let sink = &self.sinks[at].sink;
        // The MongoDB sink converts values before singer-sdk validates the record; both
        // read the text of dates, which are parsed after.
        if self.options.coerce {
            for (name, value) in &mut fields {
                let column = sink.index.get(name.as_str()).ok_or_else(|| {
                    invalid(format!(
                        "Stream {stream}: the record has {name}, which its schema does not."
                    ))
                })?;
                let taken = std::mem::replace(value, PyValue::Null);
                *value = coerce(name, &sink.columns[*column].schema, taken)
                    .map_err(|e| invalid(format!("Stream {stream}: {e}")))?;
            }
        }
        if let Some(validator) = &sink.validator {
            let record = PyValue::Dict(fields);
            validator
                .validate(&record)
                .map_err(|e| invalid(format!("Stream {stream}: a record is not valid: {e}")))?;
            let PyValue::Dict(checked) = record else {
                unreachable!("a record is a dict")
            };
            fields = checked;
        }
        let names = self.options.names;
        let mut prepared = Vec::with_capacity(fields.len());
        let mut extra = false;
        for (name, value) in fields {
            let column = sink.index.get(&name).map(|&i| &sink.columns[i]);
            extra |= column.is_none();
            let value = match (column, &value) {
                (Some(column), PyValue::Str(text)) if column.datelike.is_some() => {
                    self.writer.datelike(column, text)?
                }
                // dateutil reads strings only: Python failed on anything else.
                (Some(column), other) if column.datelike.is_some() && !other.is_null() => {
                    return Err(invalid(format!(
                        "Stream {stream}, column {name}: {} is not a date.",
                        other.dumps()
                    )));
                }
                _ => value,
            };
            let conformed = match column {
                Some(column) => column.conformed.clone(),
                None => names.name(&name)?,
            };
            prepared.push((name, conformed, value));
        }
        // The schema's own names were checked with the sink; only a field outside it can
        // clash with another.
        if extra {
            no_clashes(
                &stream,
                prepared.iter().map(|(n, c, _)| (n.as_str(), c.as_str())),
            )?;
        }
        if let Some(version) = version {
            prepared.push((VERSION_COLUMN.into(), VERSION_COLUMN.into(), version));
        }
        let record = PyValue::Dict(prepared.into_iter().map(|(_, c, v)| (c, v)).collect());
        self.sinks[at].records.push(record);
        if self.sinks[at].records.len() >= self.options.max_size {
            self.log(&format!("Target sink for '{stream}' is full. Draining..."));
            let mut pending = std::mem::take(&mut self.sinks[at].records);
            let sink = self.sinks[at].sink.clone();
            self.drain(&sink, &mut pending)?;
        }
        Ok(())
    }

    /// Gives the sink at `at` the version column, its table too, if it lacks it.
    fn version_column(&mut self, at: usize) -> Result<(), SingerError> {
        let sink = &mut self.sinks[at].sink;
        if sink.index.contains_key(VERSION_COLUMN) {
            return Ok(());
        }
        let schema = metadata_schema("integer");
        sink.index.insert(VERSION_COLUMN.into(), sink.columns.len());
        sink.columns.push(SdkColumn {
            name: VERSION_COLUMN.into(),
            conformed: VERSION_COLUMN.into(),
            datelike: None,
            schema,
        });
        let sink = sink.clone();
        self.retried(
            &format!(
                "Adding {VERSION_COLUMN} to the table of stream {}",
                sink.stream
            ),
            |writer| writer.setup(&sink),
        )
    }

    /// `ACTIVATE_VERSION`: the stream's records written, then its older versions removed.
    fn activate(&mut self, message: &PyValue) -> Result<(), SingerError> {
        let stream = message
            .get("stream")
            .and_then(PyValue::as_str)
            .ok_or_else(|| invalid("An ACTIVATE_VERSION line has no stream.".into()))?
            .to_string();
        let Some(at) = self.sinks.iter().position(|p| p.sink.stream == stream) else {
            return Err(invalid(format!(
                "An ACTIVATE_VERSION for stream {stream} came before its schema."
            )));
        };
        if !self.options.versions {
            self.log(
                "ACTIVATE_VERSION message received but not implemented by this target. \
                 Ignoring.",
            );
            return Ok(());
        }
        let version = message.get("version").unwrap_or(&PyValue::Null);
        let version = version_number(&stream, version)?;
        let mut retired = std::mem::take(&mut self.retired);
        for pending in retired.iter_mut().filter(|p| p.sink.stream == stream) {
            let sink = pending.sink.clone();
            self.drain(&sink, &mut pending.records)?;
        }
        self.retired = retired;
        let mut records = std::mem::take(&mut self.sinks[at].records);
        let sink = self.sinks[at].sink.clone();
        self.drain(&sink, &mut records)?;
        self.version_column(at)?;
        let sink = self.sinks[at].sink.clone();
        self.retried(
            &format!("Activating version {version} of stream {stream}"),
            |writer| writer.activate_version(&sink, version),
        )?;
        self.log(&format!(
            "Activated version {version} of stream {stream}: rows of older versions removed."
        ));
        Ok(())
    }

    /// A step on the destination, tried again after a lost connection or a busy server (a
    /// new connection first), as writes are.
    fn retried(
        &mut self,
        doing: &str,
        mut step: impl FnMut(&mut dyn SdkWriter) -> Result<(), SingerError>,
    ) -> Result<(), SingerError> {
        let policy = self.options.retry;
        let mut attempt = 0u32;
        loop {
            let result = if attempt > 0 {
                self.writer
                    .reconnect()
                    .and_then(|()| step(&mut *self.writer))
            } else {
                step(&mut *self.writer)
            };
            match result {
                Ok(()) => return Ok(()),
                Err(error) if error.is_retryable() && attempt < policy.retries => {
                    attempt += 1;
                    let wait = policy.wait(attempt);
                    self.output.log(
                        "WARNING",
                        &format!(
                            "{doing} failed and is tried again in {:.1} s (retry {attempt} of \
                             {}): {error}",
                            wait.as_secs_f64(),
                            policy.retries
                        ),
                        PyValue::Dict(Vec::new()),
                    );
                    (self.options.sleep)(wait);
                }
                Err(error) => return Err(error),
            }
        }
    }

    fn drain_all(&mut self) -> Result<(), SingerError> {
        let mut retired = std::mem::take(&mut self.retired);
        for pending in &mut retired {
            let sink = pending.sink.clone();
            self.drain(&sink, &mut pending.records)?;
        }
        let mut active = std::mem::take(&mut self.sinks);
        for pending in &mut active {
            let sink = pending.sink.clone();
            self.drain(&sink, &mut pending.records)?;
        }
        self.sinks = active;
        Ok(())
    }

    /// Writes a sink's records, trying again after a lost connection.
    fn drain(&mut self, sink: &SdkSink, records: &mut Vec<PyValue>) -> Result<(), SingerError> {
        if records.is_empty() {
            return Ok(());
        }
        let policy = self.options.retry;
        let mut attempt = 0u32;
        let started = std::time::Instant::now();
        loop {
            let result = if attempt > 0 {
                self.writer
                    .reconnect()
                    .and_then(|()| self.writer.write(sink, records))
            } else {
                self.writer.write(sink, records)
            };
            match result {
                Ok(rows) => {
                    for notice in self.writer.notices() {
                        self.output.log(
                            "WARNING",
                            &notice,
                            PyValue::Dict(vec![(
                                "stream".into(),
                                PyValue::Str(sink.stream.clone()),
                            )]),
                        );
                    }
                    *self.written.entry(sink.stream.clone()).or_default() += rows;
                    self.output.log(
                        "INFO",
                        "Export data completed.",
                        PyValue::Dict(vec![
                            ("records_inserted".into(), PyValue::Int(rows.to_string())),
                            ("stream".into(), PyValue::Str(sink.stream.clone())),
                            (
                                "write_ms".into(),
                                PyValue::Int(started.elapsed().as_millis().to_string()),
                            ),
                        ]),
                    );
                    records.clear();
                    return Ok(());
                }
                Err(error) if error.is_retryable() && attempt < policy.retries => {
                    attempt += 1;
                    let wait = policy.wait(attempt);
                    self.output.log(
                        "WARNING",
                        &format!(
                            "Writing {} records of stream {} failed and is tried again in \
                             {:.1} s (retry {attempt} of {}): {error}",
                            records.len(),
                            sink.stream,
                            wait.as_secs_f64(),
                            policy.retries
                        ),
                        PyValue::Dict(vec![
                            ("retry".into(), PyValue::Int(attempt.to_string())),
                            ("stream".into(), PyValue::Str(sink.stream.clone())),
                        ]),
                    );
                    (self.options.sleep)(wait);
                }
                Err(error) if error.is_retryable() && attempt > 0 => {
                    return Err(invalid(format!(
                        "{error} (still failing after {attempt} retries; MAGE_SINGER_RETRIES \
                         sets how many)"
                    )));
                }
                Err(error) => return Err(error),
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn collection_names_quote_as_urllib_quotes_them() {
        for (name, quoted) in [
            ("public-line items/ü", "public-line%20items/%C3%BC"),
            ("a.b_c-d~e", "a.b_c-d~e"),
            ("x?y&z=1#f", "x%3Fy%26z%3D1%23f"),
            ("100%", "100%25"),
            ("ñ 🚀", "%C3%B1%20%F0%9F%9A%80"),
            ("", ""),
        ] {
            assert_eq!(url_quote(name), quoted, "{name}");
        }
    }

    #[derive(Default)]
    struct Memory {
        setups: Vec<String>,
        columns: Vec<Vec<String>>,
        /// Each activation: the table, the version and the writes made before it.
        activations: Vec<(String, i64, usize)>,
        writes: Vec<(String, Vec<String>)>,
        fail_once: bool,
        fail_setup_once: bool,
    }

    impl SdkWriter for Memory {
        fn setup(&mut self, sink: &SdkSink) -> Result<(), SingerError> {
            if self.fail_setup_once {
                self.fail_setup_once = false;
                return Err(SingerError::Retryable("restarting".into()));
            }
            self.setups.push(sink.table.clone());
            self.columns
                .push(sink.columns.iter().map(|c| c.conformed.clone()).collect());
            Ok(())
        }
        fn write(&mut self, sink: &SdkSink, records: &[PyValue]) -> Result<u64, SingerError> {
            if self.fail_once {
                self.fail_once = false;
                return Err(SingerError::Retryable("lost".into()));
            }
            self.writes.push((
                sink.table.clone(),
                records.iter().map(PyValue::dumps).collect(),
            ));
            Ok(records.len() as u64)
        }
        fn datelike(&self, _: &SdkColumn, text: &str) -> Result<PyValue, SingerError> {
            Ok(PyValue::Str(format!("parsed {text}")))
        }
        fn activate_version(&mut self, sink: &SdkSink, version: i64) -> Result<(), SingerError> {
            self.activations
                .push((sink.table.clone(), version, self.writes.len()));
            Ok(())
        }
    }

    #[derive(Default)]
    struct Lines {
        logs: Vec<String>,
        state: Option<String>,
    }

    impl Output for Lines {
        fn log(&mut self, _: &str, message: &str, _: PyValue) {
            self.logs.push(message.to_string());
        }
        fn state(&mut self, state: &PyValue) -> Result<(), SingerError> {
            self.state = Some(state.dumps());
            Ok(())
        }
    }

    fn run(input: &str, writer: &mut Memory, max_size: usize) -> Result<Lines, SingerError> {
        run_with(input, writer, max_size, false)
    }

    fn run_with(
        input: &str,
        writer: &mut Memory,
        max_size: usize,
        record_metadata: bool,
    ) -> Result<Lines, SingerError> {
        let mut lines = Lines::default();
        let options = SdkOptions {
            table_name: None,
            record_metadata,
            max_size,
            names: SdkNames::Conformed,
            coerce: false,
            validate: false,
            versions: true,
            retry: RetryPolicy {
                retries: 2,
                first_wait: std::time::Duration::ZERO,
                max_wait: std::time::Duration::ZERO,
            },
            sleep: Box::new(|_| {}),
        };
        SdkRun::new(options, writer, &mut lines).run(input.as_bytes())?;
        Ok(lines)
    }

    const SCHEMA: &str = r#"{"type": "SCHEMA", "stream": "db-My Orders", "key_properties": ["ID"], "schema": {"properties": {"ID": {"type": ["integer"]}, "at": {"type": ["null", "string"], "format": "date-time"}}}}"#;

    #[test]
    fn records_are_conformed_parsed_and_batched() {
        let input = [
            SCHEMA,
            r#"{"type": "RECORD", "stream": "db-My Orders", "record": {"ID": 1, "at": "2024", "_sdc_sequence": 5, "Extra Field": true}}"#,
            r#"{"type": "RECORD", "stream": "db-My Orders", "record": {"ID": 2}}"#,
            r#"{"type": "STATE", "value": {"bookmarks": {"s": {"id": 2}}}}"#,
            "not json",
            "{}",
            r#"{"type": "WHAT"}"#,
            r#"{"type": "RECORD", "stream": "db-My Orders", "record": {"ID": 3}}"#,
        ]
        .join("\n");
        let mut writer = Memory::default();
        let lines = run(&input, &mut writer, 2).unwrap();
        assert_eq!(writer.setups, vec!["my_orders"]);
        assert_eq!(
            writer.writes,
            vec![
                (
                    "my_orders".to_string(),
                    vec![
                        r#"{"id": 1, "at": "parsed 2024", "extra_field": true}"#.to_string(),
                        r#"{"id": 2}"#.to_string()
                    ]
                ),
                ("my_orders".to_string(), vec![r#"{"id": 3}"#.to_string()]),
            ]
        );
        assert_eq!(
            lines.state.as_deref(),
            Some(r#"{"bookmarks": {"s": {"id": 2}}}"#)
        );
        assert!(lines.logs.iter().any(|l| l == "Unable to parse: not json"));
    }

    #[test]
    fn a_changed_schema_writes_the_old_sinks_records_first_and_retries_heal() {
        let changed = SCHEMA.replace(r#""key_properties": ["ID"]"#, r#""key_properties": []"#);
        let input = [
            SCHEMA,
            r#"{"type": "RECORD", "stream": "db-My Orders", "record": {"ID": 1}}"#,
            &changed,
            r#"{"type": "RECORD", "stream": "db-My Orders", "record": {"ID": 2}}"#,
        ]
        .join("\n");
        let mut writer = Memory {
            fail_once: true,
            ..Memory::default()
        };
        let lines = run(&input, &mut writer, 100).unwrap();
        assert_eq!(writer.setups.len(), 2);
        assert_eq!(writer.writes.len(), 2);
        assert_eq!(writer.writes[0].1, vec![r#"{"id": 1}"#]);
        assert_eq!(lines.state.as_deref(), Some("{}"));
        assert!(lines.logs.iter().any(|l| l.contains("tried again")));
    }

    #[test]
    fn what_python_refuses_fails() {
        let mut writer = Memory::default();
        assert!(
            run(
                r#"{"type": "RECORD", "stream": "s", "record": {}}"#,
                &mut writer,
                10
            )
            .is_err()
        );
        let clash = r#"{"type": "SCHEMA", "stream": "s", "schema": {"properties": {"a b": {}, "A_B": {}}}}"#;
        assert!(run(clash, &mut writer, 10).is_err());
        assert!(run("5", &mut writer, 10).is_err());
    }

    #[test]
    fn record_metadata_is_added_as_singer_sdk_adds_it() {
        let input = [
            r#"{"type": "SCHEMA", "stream": "s", "schema": {"properties": {"_sdc_deleted_at": {"type": "string"}, "id": {"type": "integer"}, "_sdc_sequence": {"type": "string"}}}}"#,
            r#"{"type": "RECORD", "stream": "s", "time_extracted": "2026-01-02T03:04:05Z", "version": 7, "record": {"id": 1, "_sdc_deleted_at": "2026-01-01T00:00:00Z", "_sdc_sequence": "x", "_sdc_received_at": "old"}}"#,
            r#"{"type": "RECORD", "stream": "s", "record": {"id": 2}}"#,
        ]
        .join("\n");
        let before = i64::try_from(
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_millis(),
        )
        .unwrap_or(i64::MAX);
        let mut writer = Memory::default();
        run_with(&input, &mut writer, 10, true).unwrap();
        // The schema's own metadata columns keep their places; the others follow, in order.
        assert_eq!(
            writer.columns,
            [[
                "_sdc_deleted_at",
                "id",
                "_sdc_sequence",
                "_sdc_extracted_at",
                "_sdc_received_at",
                "_sdc_batched_at",
                "_sdc_table_version",
            ]]
        );
        let rows: Vec<PyValue> = writer.writes[0]
            .1
            .iter()
            .map(|r| PyValue::parse(r).unwrap())
            .collect();
        let first = &rows[0];
        assert_eq!(
            first.get("_sdc_extracted_at").unwrap().dumps(),
            r#""parsed 2026-01-02T03:04:05Z""#
        );
        assert_eq!(
            first.get("_sdc_deleted_at").unwrap().dumps(),
            r#""parsed 2026-01-01T00:00:00Z""#
        );
        assert_eq!(
            first.get("_sdc_table_version"),
            Some(&PyValue::Int("7".into()))
        );
        let Some(PyValue::Int(sequence)) = first.get("_sdc_sequence") else {
            panic!("no sequence: {}", first.dumps());
        };
        let sequence: i64 = sequence.parse().unwrap();
        assert!(sequence >= before && sequence < before + 60_000);
        let received = first.get("_sdc_received_at").unwrap().as_str().unwrap();
        assert!(received.starts_with("parsed 20") && received.ends_with("+00:00"));
        assert_eq!(
            first.get("_sdc_batched_at").unwrap().as_str(),
            Some(received)
        );
        let second = &rows[1];
        for name in ["_sdc_extracted_at", "_sdc_deleted_at", "_sdc_table_version"] {
            assert_eq!(second.get(name), Some(&PyValue::Null), "{name}");
        }
    }

    #[test]
    fn without_record_metadata_its_columns_and_fields_are_dropped() {
        let input = [
            r#"{"type": "SCHEMA", "stream": "s", "schema": {"properties": {"_sdc_deleted_at": {"type": "string"}, "id": {"type": "integer"}, "_sdc_other": {"type": "string"}}}}"#,
            r#"{"type": "RECORD", "stream": "s", "record": {"id": 1, "_sdc_deleted_at": "x", "_sdc_other": "kept"}}"#,
        ]
        .join("\n");
        let mut writer = Memory::default();
        run(&input, &mut writer, 10).unwrap();
        assert_eq!(writer.columns, [["id", "_sdc_other"]]);
        assert_eq!(writer.writes[0].1, [r#"{"id": 1, "_sdc_other": "kept"}"#]);
    }

    #[test]
    fn activate_version_writes_the_stream_first_and_records_keep_their_version() {
        let schema = r#"{"type": "SCHEMA", "stream": "s", "schema": {"properties": {"id": {"type": "integer"}}}}"#;
        let record = |id: u32| {
            format!(
                r#"{{"type": "RECORD", "stream": "s", "version": 9, "record": {{"id": {id}, "_sdc_table_version": 1}}}}"#
            )
        };
        let activate = r#"{"type": "ACTIVATE_VERSION", "stream": "s", "version": 9}"#;
        let input = [
            schema.to_string(),
            activate.to_string(),
            record(1),
            record(2),
            record(3),
            activate.to_string(),
        ]
        .join("\n");
        let mut writer = Memory::default();
        let lines = run(&input, &mut writer, 2).unwrap();
        // The column comes with the first activation, before any record.
        assert_eq!(
            writer.columns,
            [vec!["id"], vec!["id", "_sdc_table_version"]]
        );
        // The second activation follows the write of the third record, held until then.
        assert_eq!(writer.activations, [("s".into(), 9, 0), ("s".into(), 9, 2)]);
        assert_eq!(
            writer.writes[1].1,
            [r#"{"id": 3, "_sdc_table_version": 9}"#]
        );
        assert_eq!(
            writer.writes[0].1[0],
            r#"{"id": 1, "_sdc_table_version": 9}"#
        );
        assert!(
            lines
                .logs
                .iter()
                .any(|l| l.contains("Activated version 9 of stream s"))
        );
    }

    #[test]
    fn a_batch_messages_files_are_its_records() {
        // singer-sdk's batch mode, as its taps write it (SINGER_GAPS A6, I-837).
        let file = std::env::temp_dir().join(format!("mage_sdk_{}.jsonl.gz", std::process::id()));
        let mut encoder = flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::fast());
        std::io::Write::write_all(&mut encoder, b"{\"id\":1}\n{\"id\":2}\n").unwrap();
        std::fs::write(&file, encoder.finish().unwrap()).unwrap();
        let input = format!(
            "{}\n{}\n",
            r#"{"type":"SCHEMA","stream":"s","schema":{"properties":{"id":{"type":"integer"}}},"key_properties":["id"]}"#,
            format_args!(
                r#"{{"type":"BATCH","stream":"s","encoding":{{"format":"jsonl","compression":"gzip"}},"manifest":["file://{}"]}}"#,
                file.display()
            )
        );
        let mut writer = Memory::default();
        let result = run(&input, &mut writer, 10);
        std::fs::remove_file(&file).unwrap();
        result.unwrap();
        let written: Vec<&String> = writer.writes.iter().flat_map(|(_, rows)| rows).collect();
        assert_eq!(written, [r#"{"id": 1}"#, r#"{"id": 2}"#]);
    }

    #[test]
    fn versions_must_be_integers_and_follow_a_schema() {
        let schema = r#"{"type": "SCHEMA", "stream": "s", "schema": {"properties": {"id": {"type": "integer"}}}}"#;
        for (input, message) in [
            (
                r#"{"type": "ACTIVATE_VERSION", "stream": "s", "version": 1}"#.to_string(),
                "came before its schema",
            ),
            (
                format!(
                    "{schema}\n{}",
                    r#"{"type": "ACTIVATE_VERSION", "stream": "s", "version": "x"}"#
                ),
                "is not an integer",
            ),
            (
                format!(
                    "{schema}\n{}",
                    r#"{"type": "RECORD", "stream": "s", "version": 1.5, "record": {"id": 1}}"#
                ),
                "is not an integer",
            ),
            (
                format!("{schema}\n{}", r#"{"type": "BATCH", "stream": "s"}"#),
                "The BATCH message of s has no encoding",
            ),
        ] {
            let Err(error) = run(&input, &mut Memory::default(), 10) else {
                panic!("{input} was written");
            };
            let error = error.to_string();
            assert!(error.contains(message), "{error}");
        }
    }

    #[test]
    fn a_table_prepared_while_the_server_restarts_is_prepared_again() {
        let input = [
            r#"{"type": "SCHEMA", "stream": "s", "schema": {"properties": {"id": {"type": "integer"}}}}"#,
            r#"{"type": "RECORD", "stream": "s", "record": {"id": 1}}"#,
        ]
        .join("\n");
        let mut writer = Memory {
            fail_setup_once: true,
            ..Memory::default()
        };
        let lines = run(&input, &mut writer, 10).unwrap();
        assert_eq!(writer.setups, ["s"]);
        assert_eq!(writer.writes.len(), 1);
        assert!(
            lines
                .logs
                .iter()
                .any(|l| l.contains("Preparing the table of stream s failed and is tried again")),
            "{:?}",
            lines.logs
        );
    }
}
