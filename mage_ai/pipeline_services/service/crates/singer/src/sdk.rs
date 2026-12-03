//! The singer-sdk destinations' run (mage's `destinations/target.py`, `sink.py` and
//! `sqlsink.py`, which ClickHouse, OpenSearch, MongoDB, Elasticsearch and Salesforce use in
//! place of `destinations/base.py`).
//!
//! Lines are read as Python reads them: a line that is not JSON or holds an empty object
//! is logged and skipped, an unknown message type is ignored, a RECORD before its SCHEMA
//! fails. A SCHEMA that changes a stream's schema or key properties makes a new sink, its
//! table prepared at once; the old sink's records are written first. Each record loses
//! its `_sdc_*` fields, has its date-like fields parsed and its names conformed; a sink
//! writes its records when it holds `max_size` of them and at the end of the input. The
//! state, the last STATE message's value (`{}` without one), is written once all records
//! are, at the end.
//!
//! Different on purpose: a write that fails because the connection or the server was
//! lost is tried again (Python failed); ACTIVATE_VERSION and BATCH messages are refused by
//! name (run them with MAGE_SINGER_RUNTIME=python).

use std::collections::HashMap;

use crate::clickhouse::conform_name;
use crate::destination::Output;
use crate::{PyValue, RetryPolicy, SingerError};

/// The `_sdc_*` fields singer-sdk removes from records without record metadata.
const SDC_FIELDS: [&str; 6] = [
    "_sdc_extracted_at",
    "_sdc_received_at",
    "_sdc_batched_at",
    "_sdc_deleted_at",
    "_sdc_sequence",
    "_sdc_table_version",
];

/// Lines parsed at a time, on up to 8 threads.
const PARSE_CHUNK: usize = 8192;

/// Each line's JSON, in order, parsed on worker threads.
fn parse_lines(lines: &[String]) -> Vec<Result<PyValue, SingerError>> {
    let workers = std::thread::available_parallelism()
        .map_or(4, |n| n.get())
        .clamp(1, 8);
    let part = lines.len().div_ceil(workers).max(256);
    if lines.len() <= part {
        return lines.iter().map(|l| PyValue::parse(l)).collect();
    }
    std::thread::scope(|scope| {
        let handles: Vec<_> = lines
            .chunks(part)
            .map(|chunk| {
                scope.spawn(move || chunk.iter().map(|l| PyValue::parse(l)).collect::<Vec<_>>())
            })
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
    /// The table: the config's `table_name`, else the stream name's last `-` part, conformed.
    pub table: String,
    /// Each column's position by its name in the stream.
    index: HashMap<String, usize>,
}

impl SdkSink {
    fn new(
        stream: &str,
        schema: PyValue,
        key_properties: Option<Vec<String>>,
        table_name: Option<&str>,
    ) -> Result<SdkSink, SingerError> {
        let properties = schema
            .get("properties")
            .and_then(PyValue::as_dict)
            .ok_or_else(|| invalid(format!("The SCHEMA of stream {stream} has no properties.")))?;
        let mut columns = Vec::with_capacity(properties.len());
        for (name, property) in properties {
            columns.push(SdkColumn {
                name: name.clone(),
                conformed: conform_name(name)?,
                schema: property.clone(),
                datelike: datelike(property),
            });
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
            .map(|k| conform_name(k))
            .collect::<Result<_, _>>()?;
        let last = stream.rsplit('-').next().unwrap_or(stream);
        let table = match table_name {
            Some(table) => table.to_string(),
            None => conform_name(last)?,
        };
        let index = columns
            .iter()
            .enumerate()
            .map(|(i, c)| (c.name.clone(), i))
            .collect();
        Ok(SdkSink {
            stream: stream.to_string(),
            schema,
            key_properties,
            columns,
            keys,
            table,
            index,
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
    /// A date-like value's text as the destination writes it.
    fn datelike(&self, column: &SdkColumn, text: &str) -> Result<PyValue, SingerError>;
}

pub struct SdkOptions {
    pub table_name: Option<String>,
    /// Records a sink holds before it writes them (singer-sdk: 10,000).
    pub max_size: usize,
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
        let mut lines = input.lines();
        loop {
            // Lines parsed on worker threads a chunk at a time, then handled in order.
            let mut chunk = Vec::with_capacity(PARSE_CHUNK);
            for line in lines.by_ref().take(PARSE_CHUNK) {
                chunk.push(line.map_err(|e| invalid(format!("reading the input: {e}")))?);
            }
            if chunk.is_empty() {
                break;
            }
            let parsed = parse_lines(&chunk);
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
        let message = match parsed {
            Ok(message) => message,
            Err(_) => {
                self.log(&format!("Unable to parse: {line}"));
                return Ok(None);
            }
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
            "ACTIVATE_VERSION" | "BATCH" => {
                return Err(invalid(format!(
                    "{kind} messages are read by the Python destination: run it with \
                         MAGE_SINGER_RUNTIME=python."
                )));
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
                    .map(|k| k.as_str().map(str::to_string).unwrap_or_else(|| k.dumps()))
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
        let sink = SdkSink::new(&stream, schema, keys, self.options.table_name.as_deref())?;
        self.log(&format!("Initializing target sink for stream {stream} ..."));
        self.writer.setup(&sink)?;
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
        let record = message
            .take("record")
            .ok_or_else(|| invalid(format!("A RECORD of stream {stream} has no record.")))?;
        let PyValue::Dict(fields) = record else {
            return Err(invalid(format!(
                "A RECORD of stream {stream} is not an object."
            )));
        };
        let sink = &self.sinks[at].sink;
        let mut prepared = Vec::with_capacity(fields.len());
        let mut extra = false;
        for (name, value) in fields {
            if name.starts_with("_sdc_") && SDC_FIELDS.contains(&name.as_str()) {
                continue;
            }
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
                None => conform_name(&name)?,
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

    #[derive(Default)]
    struct Memory {
        setups: Vec<String>,
        writes: Vec<(String, Vec<String>)>,
        fail_once: bool,
    }

    impl SdkWriter for Memory {
        fn setup(&mut self, sink: &SdkSink) -> Result<(), SingerError> {
            self.setups.push(sink.table.clone());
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
        let mut lines = Lines::default();
        let options = SdkOptions {
            table_name: None,
            max_size,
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
}
