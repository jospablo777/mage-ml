//! The destination's reading of Singer lines, as `destinations/base.py` `_process` reads
//! them with `batch_processing` (how the SQL destinations run): lines grouped into batch
//! sets of up to `maximum_batch_size_mb` of record lines; per set and stream, records
//! prepared, validated when the stream asks for it, written; the set's states merged and
//! written once its records are in; a stream's failure kept until the others' states are
//! saved, then raised.
//!
//! Kept from Python: unparsable lines skipped with a log, `{"level", "message"}` lines
//! logged through, falsy rows skipped, a STATE's stream from `current_stream`,
//! `currently_syncing` or its first bookmark, a stream's states saved with its records, the
//! catalog's schema before the lines'.
//!
//! Better than Python, on purpose: a stream's table is prepared on its own first batch and
//! again after its schema changes (Python did it on the first batch set only, so a stream
//! first seen later, or a column added mid-file, failed); `records` is tagged on one log
//! line per batch (Python's several lines made the run metric a multiple of the count).
//!
//! Singer taps' messages taken (`SINGER_GAPS` F1; Python failed on each): a STATE whose
//! bookmarks name no stream with records in the set (singer-io taps key them by
//! `tap_stream_id`, and name every stream) is saved once the set is written without an
//! error, under the states of the set's streams (Python raised `KeyError`, or dropped the
//! state of a set with no records, so the next run read from an older bookmark); a SCHEMA
//! without `replication_method`, which Mage's sources always send and taps never do, is
//! written by the SQL destinations (which need a method) as INCREMENTAL and, without
//! `unique_constraints`, upserted on its `key_properties`, with a column for each record
//! field it does not declare, as Singer targets do; a message of an unknown type is logged and
//! skipped as singer-python reads it (Python failed); BATCH messages become the RECORD lines of
//! their files ([`crate::batch`]).

use std::io::BufRead;
use std::sync::{Arc, OnceLock};

use crate::validate::RecordValidator;
use crate::{PyValue, RetryPolicy, SingerError, records};

pub const INTERNAL_CREATED_AT: &str = "_mage_created_at";
pub const INTERNAL_UPDATED_AT: &str = "_mage_updated_at";
pub const INTERNAL_DELETED_AT: &str = "_mage_deleted_at";
/// A Singer tap's record version (its RECORD's `version`), kept for `ACTIVATE_VERSION`.
pub const INTERNAL_TABLE_VERSION: &str = "_mage_table_version";
pub const DEFAULT_MAXIMUM_BATCH_SIZE_MB: f64 = 100.0;

/// A stream as its SCHEMA line (or catalog entry) set it up.
#[derive(Debug)]
pub struct StreamSchema {
    pub name: String,
    /// The schema with `_mage_created_at`, `_mage_updated_at` and override columns added.
    pub schema: PyValue,
    pub key_properties: Vec<String>,
    pub unique_constraints: Vec<String>,
    pub unique_conflict_method: Option<String>,
    pub replication_method: Option<String>,
    pub bookmark_properties: Vec<String>,
    pub partition_keys: Vec<String>,
    pub disable_column_type_check: bool,
    /// Counts the schema's changes, so a writer knows to look at its table again.
    pub generation: u64,
    validator: OnceLock<Result<RecordValidator, SingerError>>,
    array_columns: OnceLock<Vec<String>>,
}

impl StreamSchema {
    /// A stream that no SCHEMA line set up, such as a stream sink's batches typed from their
    /// values: `schema` as written, the key's columns unique.
    pub fn new(
        name: impl Into<String>,
        schema: PyValue,
        unique_constraints: Vec<String>,
        unique_conflict_method: Option<String>,
        generation: u64,
    ) -> StreamSchema {
        StreamSchema {
            name: name.into(),
            schema,
            key_properties: Vec::new(),
            unique_constraints,
            unique_conflict_method,
            replication_method: None,
            bookmark_properties: Vec::new(),
            partition_keys: Vec::new(),
            disable_column_type_check: true,
            generation,
            validator: OnceLock::new(),
            array_columns: OnceLock::new(),
        }
    }

    /// The columns whose array values preparation parses.
    pub fn array_columns(&self) -> &[String] {
        self.array_columns
            .get_or_init(|| records::array_columns(&self.schema))
    }

    fn validator(&self) -> Result<&RecordValidator, SingerError> {
        self.validator
            .get_or_init(|| RecordValidator::new(&self.schema))
            .as_ref()
            .map_err(Clone::clone)
    }
}

/// A batch's records for one stream, prepared (`__prepare_record`), validated when the
/// stream asks for it, with `_mage_created_at` and `_mage_updated_at` set. Each read parses
/// the batch's lines again, so a batch costs its text in memory, not its parsed records.
pub trait Records: Sync {
    fn len(&self) -> usize;
    fn is_empty(&self) -> bool {
        self.len() == 0
    }
    /// The record at `index`, read from its line: records may be read on several threads.
    fn record(&self, index: usize) -> Result<PyValue, SingerError>;
    fn iter(&self) -> Box<dyn Iterator<Item = Result<PyValue, SingerError>> + '_> {
        Box::new((0..self.len()).map(move |i| self.record(i)))
    }
}

/// What a destination does with a stream's records.
pub trait Writer {
    /// Writes one batch of a stream; the rows inserted or updated. `prepare` asks to create
    /// the schema and table, or add the columns the table lacks, first: on the stream's
    /// first batch and after its schema changed. A record that fails preparation or
    /// validation fails the batch with nothing of it written.
    fn write(
        &mut self,
        stream: &StreamSchema,
        records: &dyn Records,
        prepare: bool,
        batch: u64,
    ) -> Result<u64, SingerError>;

    /// Opens a new connection after a retryable failure, before the batch is written again.
    fn reconnect(&mut self) -> Result<(), SingerError> {
        Ok(())
    }

    /// Whether records are read with numbers a float cannot hold kept as their digits
    /// ([`PyValue::parse_exact`]): for writers that write a number's text, so a `numeric`
    /// column gets every digit. The others read numbers as floats, as Python's `json`.
    fn exact_numbers(&self) -> bool {
        false
    }

    /// Warnings the writer had for the batch it wrote, logged by the driver at WARNING, so
    /// a writer that falls back to another way of writing says why.
    fn take_warnings(&mut self) -> Vec<String> {
        Vec::new()
    }

    /// `ACTIVATE_VERSION`: removes the stream's rows of another version than `version` (rows
    /// with no version stay); the rows removed. None where the destination keeps them.
    fn activate_version(
        &mut self,
        _stream: &StreamSchema,
        _version: &PyValue,
    ) -> Result<Option<u64>, SingerError> {
        Ok(None)
    }

    /// Whether a stream needs `FULL_TABLE`, INCREMENTAL or `LOG_BASED`, as the SQL destinations
    /// (`sql/base.py`) refuse any other; the others take any.
    fn needs_replication_method(&self) -> bool {
        true
    }
}

/// Where logs and the state go.
pub trait Output {
    fn log(&mut self, level: &str, message: &str, tags: PyValue);
    /// The merged state, once a batch set's records are written (the `--state` file, or
    /// standard output).
    fn state(&mut self, state: &PyValue) -> Result<(), SingerError>;
}

pub struct Options {
    pub maximum_batch_bytes: u64,
    /// `--catalog_json`: streams whose schema and settings come from it.
    pub catalog: Option<PyValue>,
    /// The config's `_streams` (`columns` set on every record, `partition_keys`).
    pub stream_overrides: Option<PyValue>,
    /// The `_mage_created_at` and `_mage_updated_at` text: UTC `%Y-%m-%d %H:%M:%S.%f`.
    pub now: fn() -> String,
    /// How a batch that fails with a retryable error is written again.
    pub retry: RetryPolicy,
    pub sleep: fn(std::time::Duration),
}

impl Options {
    pub fn from_config(config: &PyValue, catalog: Option<PyValue>) -> Options {
        let megabytes = match config.get("maximum_batch_size_mb") {
            Some(PyValue::Int(digits)) => digits
                .parse::<f64>()
                .unwrap_or(DEFAULT_MAXIMUM_BATCH_SIZE_MB),
            Some(PyValue::Float(f)) => *f,
            _ => DEFAULT_MAXIMUM_BATCH_SIZE_MB,
        };
        Options {
            // Python compares whole bytes with the float (`>= mb * 1024 * 1024`): its
            // ceiling, not the truncation that cut batches a record early (I-692).
            maximum_batch_bytes: mage_num::f64_to_u64(
                (megabytes * 1024.0 * 1024.0).max(0.0).ceil(),
            ),
            catalog,
            stream_overrides: config.get("_streams").cloned(),
            now: utc_now_text,
            retry: RetryPolicy::from_env(),
            sleep: std::thread::sleep,
        }
    }

    fn catalog_stream(&self, stream: &str) -> Option<&PyValue> {
        self.catalog
            .as_ref()?
            .get("streams")?
            .as_list()?
            .iter()
            .find(|entry| {
                let id = entry
                    .get("tap_stream_id")
                    .filter(|v| v.truthy())
                    .or_else(|| entry.get("stream"));
                id.and_then(PyValue::as_str) == Some(stream)
            })
    }
}

/// The current UTC time as `%Y-%m-%d %H:%M:%S.%f`.
pub fn utc_now_text() -> String {
    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default();
    let seconds = now.as_secs().cast_signed();
    let (days, rest) = (seconds.div_euclid(86_400), seconds.rem_euclid(86_400));
    // Days to a civil date (Howard Hinnant's algorithm).
    let z = days + 719_468;
    let era = z.div_euclid(146_097);
    let doe = z - era * 146_097;
    let yoe = (doe - doe / 1460 + doe / 36_524 - doe / 146_096) / 365;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let day = doy - (153 * mp + 2) / 5 + 1;
    let month = if mp < 10 { mp + 3 } else { mp - 9 };
    let year = yoe + era * 400 + i64::from(month <= 2);
    format!(
        "{year:04}-{month:02}-{day:02} {:02}:{:02}:{:02}.{:06}",
        rest / 3600,
        (rest % 3600) / 60,
        rest % 60,
        now.subsec_micros()
    )
}

fn strings(value: Option<&PyValue>) -> Vec<String> {
    value
        .and_then(PyValue::as_list)
        .unwrap_or_default()
        .iter()
        .filter_map(|v| v.as_str().map(str::to_string))
        .collect()
}

fn dict(pairs: Vec<(&str, PyValue)>) -> PyValue {
    PyValue::Dict(pairs.into_iter().map(|(k, v)| (k.to_string(), v)).collect())
}

fn text(s: &str) -> PyValue {
    PyValue::Str(s.to_string())
}

fn int(n: u64) -> PyValue {
    PyValue::Int(n.to_string())
}

/// A line's type and stream, read without the rest.
#[derive(serde::Deserialize)]
struct Envelope {
    #[serde(rename = "type")]
    kind: Option<String>,
    stream: Option<String>,
}

/// What a STATE message is about.
enum StateOf {
    /// The stream it names (or no stream, when its bookmarks' line has no name).
    Stream(Option<String>),
    /// Nothing: the message is skipped.
    Nothing,
}

/// The stream a STATE message is about.
fn state_stream(row: &PyValue) -> Result<StateOf, SingerError> {
    let value = row
        .get("value")
        .ok_or_else(|| SingerError::Invalid("A STATE message has no value.".into()))?;
    if !matches!(value, PyValue::Dict(_)) {
        return Err(SingerError::Invalid(format!(
            "A STATE message's value is not an object: {}",
            value.dumps()
        )));
    }
    Ok(
        if let Some(current) = value.get("current_stream").filter(|v| v.truthy()) {
            StateOf::Stream(current.as_str().map(str::to_string))
        } else if let Some(bookmarks) = value.get("bookmarks").filter(|v| v.truthy()) {
            StateOf::Stream(match row.get("currently_syncing") {
                Some(current) => current.as_str().map(str::to_string),
                None => bookmarks
                    .as_dict()
                    .and_then(|b| b.first())
                    .map(|(k, _)| k.clone()),
            })
        } else {
            match value.as_dict().and_then(|v| v.first()) {
                Some((first, _)) => StateOf::Stream(Some(first.clone())),
                None => StateOf::Nothing,
            }
        },
    )
}

/// The batch set being filled: each stream's records and states, the STATE lines that name
/// a stream with no messages before them in the set, and the records' bytes.
#[derive(Default)]
struct BatchSet {
    pending: Vec<Pending>,
    loose: Vec<(u64, PyValue)>,
    bytes: u64,
    /// STATE lines so far, across sets: each state's place among the lines.
    state_lines: u64,
}

impl BatchSet {
    /// The stream's part of the set, made when it has none yet.
    fn slot(&mut self, stream: &str) -> &mut Pending {
        let index = self
            .pending
            .iter()
            .position(|p| p.stream == stream)
            .unwrap_or_else(|| {
                self.pending.push(Pending {
                    stream: stream.to_string(),
                    records: Vec::new(),
                    states: Vec::new(),
                    activate: None,
                });
                self.pending.len() - 1
            });
        &mut self.pending[index]
    }

    /// A RECORD line, kept whole with the stream's schema at it.
    fn record(&mut self, stream: &str, schema: Option<Arc<StreamSchema>>, line: String) {
        self.bytes += line.len() as u64 + 1;
        self.slot(stream).records.push((schema, line));
    }

    /// A STATE line, with each stream its bookmarks name; loose when one has no part yet.
    fn state(&mut self, row: &PyValue, stream: Option<&str>) -> Result<(), SingerError> {
        let names: Vec<String> = match row.get("value").and_then(|v| v.get("bookmarks")) {
            Some(PyValue::Dict(bookmarks)) => bookmarks.iter().map(|(k, _)| k.clone()).collect(),
            Some(other) => {
                return Err(SingerError::Invalid(format!(
                    "A STATE's bookmarks are not an object: {}",
                    other.dumps()
                )));
            }
            None => stream.map(str::to_string).into_iter().collect(),
        };
        self.state_lines += 1;
        let mut unplaced = false;
        for name in names {
            match self.pending.iter_mut().find(|p| p.stream == name) {
                Some(slot) => slot.states.push((self.state_lines, row.clone())),
                None => unplaced = true,
            }
        }
        if unplaced {
            self.loose.push((self.state_lines, row.clone()));
        }
        Ok(())
    }

    /// The set's parts and bytes, leaving it empty for the next set.
    fn take(&mut self) -> (Vec<Pending>, Vec<(u64, PyValue)>, u64) {
        (
            std::mem::take(&mut self.pending),
            std::mem::take(&mut self.loose),
            std::mem::take(&mut self.bytes),
        )
    }
}

struct Pending {
    stream: String,
    /// Each record with its stream's schema at its line (None before any schema: the
    /// stream fails when its records are written, as in Python).
    records: Vec<(Option<Arc<StreamSchema>>, String)>,
    /// The set's STATE lines that name this stream, with their place among the lines.
    states: Vec<(u64, PyValue)>,
    /// The set's last `ACTIVATE_VERSION` of this stream.
    activate: Option<PyValue>,
}

pub struct Destination<'a> {
    options: Options,
    writer: &'a mut dyn Writer,
    output: &'a mut dyn Output,
    schemas: Vec<Arc<StreamSchema>>,
    /// The generation each stream's table was last prepared for.
    prepared: Vec<(String, u64)>,
    generations: u64,
    pub versions: Vec<(String, PyValue)>,
    /// Singer taps' streams (a SCHEMA without `replication_method`) with their SCHEMA line.
    tap_schemas: Vec<(String, PyValue)>,
    /// The versions of each tap stream's rows written in this run.
    written_versions: Vec<(String, String)>,
}

impl<'a> Destination<'a> {
    pub fn new(options: Options, writer: &'a mut dyn Writer, output: &'a mut dyn Output) -> Self {
        Destination {
            options,
            writer,
            output,
            schemas: Vec::new(),
            prepared: Vec::new(),
            generations: 0,
            versions: Vec::new(),
            tap_schemas: Vec::new(),
            written_versions: Vec::new(),
        }
    }

    /// A stream the catalog has takes its schema from there before its first line.
    fn adopt_catalog_stream(&mut self, name: &str) {
        if self.schema_of(name).is_none()
            && let Some(entry) = self.options.catalog_stream(name).cloned()
        {
            let schema = entry.get("schema").cloned().unwrap_or(PyValue::Null);
            self.set_schema(name, &schema, &entry);
        }
    }

    fn schema_of(&self, stream: &str) -> Option<Arc<StreamSchema>> {
        self.schemas.iter().find(|s| s.name == stream).cloned()
    }

    /// `process_schema`: the stream's settings from its SCHEMA line or catalog entry, and its
    /// schema with the internal and override columns.
    fn set_schema(&mut self, stream: &str, schema: &PyValue, row: &PyValue) {
        let mut schema = schema.clone();
        let mut properties: Vec<(String, PyValue)> = schema
            .get("properties")
            .and_then(PyValue::as_dict)
            .unwrap_or_default()
            .to_vec();
        let datetime = dict(vec![
            ("format", text("date-time")),
            ("type", PyValue::List(vec![text("null"), text("string")])),
        ]);
        let mut add =
            |name: &str, value: PyValue| match properties.iter_mut().find(|(k, _)| k == name) {
                Some(slot) => slot.1 = value,
                None => properties.push((name.to_string(), value)),
            };
        add(INTERNAL_CREATED_AT, datetime.clone());
        add(INTERNAL_UPDATED_AT, datetime);
        let overrides = self.options.stream_overrides.clone();
        if let Some(columns) = overrides
            .as_ref()
            .and_then(|o| o.get("columns"))
            .and_then(PyValue::as_dict)
        {
            for (name, _) in columns {
                add(
                    name,
                    dict(vec![("type", PyValue::List(vec![text("string")]))]),
                );
            }
        }
        schema.set("properties", PyValue::Dict(properties));
        let mut partition_keys = strings(row.get("partition_keys"));
        partition_keys.extend(strings(
            overrides.as_ref().and_then(|o| o.get("partition_keys")),
        ));
        self.generations += 1;
        let key_properties = strings(row.get("key_properties"));
        let mut unique_constraints = strings(row.get("unique_constraints"));
        let mut unique_conflict_method = row
            .get("unique_conflict_method")
            .and_then(PyValue::as_str)
            .map(str::to_string);
        let replication_method = row
            .get("replication_method")
            .and_then(PyValue::as_str)
            .map(str::to_string);
        let tap_stream_seen = self.tap_schemas.iter().any(|(s, _)| s == stream);
        // A Singer tap's SCHEMA: Mage's sources always name the method. Taken as a tap's
        // where a method is needed (the SQL destinations, which refused it, as Python did);
        // the others took such a SCHEMA as Python did, and still do.
        let tap = replication_method.is_none() && self.writer.needs_replication_method();
        if tap {
            self.tap_schemas.retain(|(s, _)| s != stream);
            self.tap_schemas.push((stream.to_string(), row.clone()));
        }
        if tap {
            let upsert = unique_constraints.is_empty() && !key_properties.is_empty();
            if upsert {
                unique_constraints.clone_from(&key_properties);
                unique_conflict_method.get_or_insert_with(|| "UPDATE".to_string());
            }
            let how = if upsert {
                format!(
                    ", upserted on its key_properties ({})",
                    key_properties.join(", ")
                )
            } else {
                String::new()
            };
            if !tap_stream_seen {
                self.output.log(
                    "INFO",
                    &format!(
                        "Stream {stream} has no replication_method, as a Singer tap's SCHEMA: \
                         written as INCREMENTAL{how}."
                    ),
                    dict(vec![("stream", text(stream))]),
                );
            }
        }
        let entry = Arc::new(StreamSchema {
            name: stream.to_string(),
            schema,
            key_properties,
            unique_constraints,
            unique_conflict_method,
            replication_method,
            bookmark_properties: strings(row.get("bookmark_properties")),
            partition_keys,
            disable_column_type_check: match row.get("disable_column_type_check") {
                None | Some(PyValue::Null) => true,
                Some(value) => value.truthy(),
            },
            generation: self.generations,
            validator: OnceLock::new(),
            array_columns: OnceLock::new(),
        });
        self.schemas.retain(|s| s.name != stream);
        self.schemas.push(entry);
    }

    /// Reads every line, writing batch sets as they fill and the rest at the end.
    pub fn run(&mut self, input: impl BufRead) -> Result<(), SingerError> {
        let mut set = BatchSet::default();
        let mut batch_number: u64 = 0;
        for line in crate::batch::with_batches(lines(input)) {
            let line = line?;
            // Most lines are RECORDs: their type and stream are read without building the
            // record, which is parsed when it is written. Anything serde does not read as
            // a plain object (NaN, a repeated key, a non-object) takes the full path.
            let recorded = if let Ok(envelope) = serde_json::from_str::<Envelope>(&line)
                && envelope.kind.as_deref() == Some("RECORD")
                && let Some(name) = envelope.stream.filter(|s| !s.is_empty())
            {
                self.adopt_catalog_stream(&name);
                let schema = self.schema_of(&name);
                set.record(&name, schema, line);
                true
            } else {
                self.message(line, &mut set)?
            };
            if recorded && set.bytes >= self.options.maximum_batch_bytes {
                let (pending, loose, bytes) = set.take();
                self.write_set(pending, loose, batch_number, bytes)?;
                batch_number += 1;
            }
        }
        let (pending, loose, bytes) = set.take();
        self.write_set(pending, loose, batch_number, bytes)
    }

    /// A line read whole: its message placed in the set; whether it was a record.
    fn message(&mut self, line: String, set: &mut BatchSet) -> Result<bool, SingerError> {
        let Ok(row) = PyValue::parse(&line) else {
            self.output
                .log("INFO", &format!("Unable to parse: {line}"), dict(vec![]));
            return Ok(false);
        };
        if !row.truthy() {
            self.output.log(
                "INFO",
                &format!("No valid row data {} for line: {line}", row.dumps()),
                dict(vec![]),
            );
            return Ok(false);
        }
        if !matches!(row, PyValue::Dict(_)) {
            return Err(SingerError::Invalid(format!(
                "A line is not a message: {}",
                row.dumps()
            )));
        }
        let Some(row_type) = row
            .get("type")
            .filter(|t| t.truthy())
            .and_then(PyValue::as_str)
            .map(str::to_string)
        else {
            return self.log_line(&row).map(|()| false);
        };
        let stream = if row_type == "STATE" {
            match state_stream(&row)? {
                StateOf::Stream(stream) => stream,
                StateOf::Nothing => return Ok(false),
            }
        } else {
            row.get("stream")
                .and_then(PyValue::as_str)
                .map(str::to_string)
        };
        if let Some(name) = &stream {
            self.adopt_catalog_stream(name);
            set.slot(name);
        }
        let required = || {
            stream.clone().ok_or_else(|| {
                SingerError::Invalid("Required key stream is missing from row.".into())
            })
        };
        match row_type.as_str() {
            "ACTIVATE_VERSION" => {
                let name = stream.clone().unwrap_or_default();
                let version = row.get("version").cloned().unwrap_or(PyValue::Null);
                if let Some(slot) = set.pending.iter_mut().find(|p| p.stream == name) {
                    slot.activate = Some(version.clone());
                }
                self.versions.retain(|(s, _)| *s != name);
                self.versions.push((name, version));
            }
            "LOG" => {}
            "SCHEMA" => self.schema_message(&required()?, &row)?,
            "RECORD" => {
                let name = required()?;
                let schema = self.schema_of(&name);
                // The line, not its parsed record: parsed again when written.
                set.record(&name, schema, line);
                return Ok(true);
            }
            "STATE" => set.state(&row, stream.as_deref())?,
            // singer-python's parse_message reads other types as nothing, and Singer
            // targets go on (Python failed).
            other => self.output.log(
                "INFO",
                &format!("Unknown message type {other} skipped: {}", row.dumps()),
                dict(vec![]),
            ),
        }
        Ok(false)
    }

    /// A line without a type: a log line of the source (level and message) is logged;
    /// anything else is an error.
    fn log_line(&mut self, row: &PyValue) -> Result<(), SingerError> {
        if !(row.get("level").is_some_and(PyValue::truthy)
            && row.get("message").is_some_and(PyValue::truthy))
        {
            return Err(SingerError::Invalid(
                "Required key type is missing from row.".into(),
            ));
        }
        let level = row.get("level").and_then(PyValue::as_str).unwrap_or("INFO");
        let message = row
            .get("message")
            .and_then(PyValue::py_str)
            .unwrap_or_default();
        let tags = row
            .get("tags")
            .cloned()
            .unwrap_or(PyValue::Dict(Vec::new()));
        self.output.log(&level.to_uppercase(), &message, tags);
        Ok(())
    }

    /// A SCHEMA message: the stream's schema, unless the catalog gave it one.
    fn schema_message(&mut self, name: &str, row: &PyValue) -> Result<(), SingerError> {
        if self.options.catalog_stream(name).is_some() {
            self.output.log(
                "INFO",
                &format!("Schema for stream {name} already exists from catalog JSON."),
                dict(vec![("stream", text(name))]),
            );
            return Ok(());
        }
        let schema = row.get("schema").cloned().ok_or_else(|| {
            SingerError::Invalid(format!("The SCHEMA of stream {name} has no schema."))
        })?;
        self.set_schema(name, &schema, row);
        Ok(())
    }

    /// `__process_batch_set`.
    fn write_set(
        &mut self,
        pending: Vec<Pending>,
        mut loose: Vec<(u64, PyValue)>,
        batch: u64,
        bytes: u64,
    ) -> Result<(), SingerError> {
        let set_tags = || dict(vec![("batch", int(batch)), ("batch_byte_size", int(bytes))]);
        self.output
            .log("INFO", "Process batch set started.", set_tags());
        let mut errors: Vec<SingerError> = Vec::new();
        let mut merged_by_stream: Vec<PyValue> = Vec::new();
        let mut final_record: Option<PyValue> = None;
        for slot in pending {
            if slot.records.is_empty() {
                // A stream with no records in the set: its states are saved with the set's.
                loose.extend(slot.states);
                if let Some(version) = &slot.activate
                    && let Err(error) = self.activate_version(&slot.stream, version)
                {
                    errors.push(error);
                }
                continue;
            }
            match self.write_stream(&slot, batch) {
                Ok(last) => {
                    final_record = last.or(final_record);
                    if let Some(version) = &slot.activate
                        && let Err(error) = self.activate_version(&slot.stream, version)
                    {
                        errors.push(error);
                    }
                    match merge_states(&slot.states) {
                        Ok(Some(merged)) => merged_by_stream.push(merged),
                        Ok(None) => {}
                        Err(error) => errors.push(error),
                    }
                }
                Err(error) => {
                    // INFO: MageML stops reading at an ERROR line, and the other streams'
                    // states are still to come; the error is raised at the end.
                    self.output.log(
                        "INFO",
                        &format!("Stream {} failed: {error}", slot.stream),
                        dict(vec![
                            ("error", text(&error.to_string())),
                            ("stream", text(&slot.stream)),
                        ]),
                    );
                    errors.push(error);
                }
            }
        }
        // The states that name no stream with records, once every stream of the set is
        // written: such a state may cover a stream that failed. In line order, under the
        // states of the streams written.
        let mut loose_bookmarks = None;
        if errors.is_empty() && !loose.is_empty() {
            loose.sort_by_key(|(place, _)| *place);
            let (kept, other): (Vec<_>, Vec<_>) = loose.into_iter().partition(|(_, state)| {
                matches!(
                    state.get("value").and_then(|v| v.get("bookmarks")),
                    Some(PyValue::Dict(_))
                )
            });
            if !other.is_empty() {
                self.output.log(
                    "INFO",
                    &format!(
                        "{} STATE lines without bookmarks name no stream with records; not saved.",
                        other.len()
                    ),
                    set_tags(),
                );
            }
            loose_bookmarks = merge_states(&kept)?;
        }
        let mut final_state = None;
        if !merged_by_stream.is_empty() || loose_bookmarks.is_some() {
            let mut bookmarks = loose_bookmarks.unwrap_or(PyValue::Dict(Vec::new()));
            for merged in merged_by_stream {
                for (k, v) in merged.as_dict().unwrap_or_default() {
                    bookmarks.set(k, v.clone());
                }
            }
            let state = dict(vec![("bookmarks", bookmarks)]);
            self.output.state(&state)?;
            final_state = Some(state);
        }
        if let Some(state) = final_state {
            self.output.log(
                "INFO",
                "Final state for bookmark properties update completed.",
                dict(vec![("batch", int(batch)), ("state", state)]),
            );
        }
        if let Some(record) = final_record {
            self.output.log(
                "INFO",
                "Final record processing completed.",
                dict(vec![("batch", int(batch)), ("record", record)]),
            );
        }
        if let Some(error) = errors.into_iter().next() {
            return Err(error);
        }
        self.output
            .log("INFO", "Process batch set completed.", set_tags());
        Ok(())
    }

    /// A Singer tap's stream whose records hold fields its SCHEMA does not declare (tap-mongodb
    /// declares only the fields it types, and not its key): each becomes a nullable column
    /// typed from its values (boolean, integer, number, string, object for lists and dicts;
    /// string when they disagree), so no field is dropped. Mage's own streams are as their
    /// SCHEMA says.
    /// Returns the versions of the slot's records (their RECORD's `version`), which a
    /// `_mage_table_version` column keeps for `ACTIVATE_VERSION` (`SINGER_GAPS` F3).
    fn add_undeclared_columns(&mut self, slot: &Pending) -> Vec<String> {
        let mut versions: Vec<String> = Vec::new();
        let Some(row) = self
            .tap_schemas
            .iter()
            .find(|(s, _)| *s == slot.stream)
            .map(|(_, row)| row.clone())
        else {
            return versions;
        };
        if self.options.catalog_stream(&slot.stream).is_some() {
            return versions;
        }
        let Some(stream) = self.schema_of(&slot.stream) else {
            return versions;
        };
        let declared: Vec<String> = stream
            .schema
            .get("properties")
            .and_then(PyValue::as_dict)
            .unwrap_or_default()
            .iter()
            .map(|(k, _)| k.clone())
            .collect();
        let mut found: Vec<(String, Option<&'static str>)> = Vec::new();
        for (_, line) in &slot.records {
            let Ok(parsed) = PyValue::parse(line) else {
                continue;
            };
            if let Some(version) = parsed.get("version").filter(|v| !v.is_null()) {
                let version = version.dumps();
                if !versions.contains(&version) {
                    versions.push(version);
                }
            }
            let Some(PyValue::Dict(fields)) = parsed.get("record") else {
                continue;
            };
            for (name, value) in fields {
                if declared.contains(name) {
                    continue;
                }
                let kind = match value {
                    PyValue::Null => None,
                    PyValue::Bool(_) => Some("boolean"),
                    PyValue::Int(_) => Some("integer"),
                    PyValue::Float(_) | PyValue::Decimal(_) => Some("number"),
                    PyValue::Str(_) => Some("string"),
                    PyValue::List(_) | PyValue::Dict(_) => Some("object"),
                };
                match found.iter_mut().find(|(n, _)| n == name) {
                    None => found.push((name.clone(), kind)),
                    Some((_, seen)) => {
                        *seen = match (*seen, kind) {
                            (None, k) | (k, None) => k,
                            (Some(a), Some(b)) if a == b => Some(a),
                            (Some("integer" | "number"), Some("integer" | "number")) => {
                                Some("number")
                            }
                            _ => Some("string"),
                        };
                    }
                }
            }
        }
        if !versions.is_empty() && !declared.iter().any(|d| d == INTERNAL_TABLE_VERSION) {
            found.push((INTERNAL_TABLE_VERSION.to_string(), Some("integer")));
        }
        if found.is_empty() {
            return versions;
        }
        let mut schema = stream.schema.clone();
        let mut properties = schema
            .get("properties")
            .and_then(PyValue::as_dict)
            .unwrap_or_default()
            .to_vec();
        for (name, kind) in &found {
            let types = PyValue::List(vec![text("null"), text(kind.unwrap_or("string"))]);
            properties.push((name.clone(), dict(vec![("type", types)])));
        }
        schema.set("properties", PyValue::Dict(properties));
        self.set_schema(&slot.stream, &schema, &row);
        let names: Vec<&str> = found
            .iter()
            .map(|(n, _)| n.as_str())
            .filter(|n| *n != INTERNAL_TABLE_VERSION)
            .collect();
        if !names.is_empty() {
            self.output.log(
                "INFO",
                &format!(
                    "Stream {}: columns {} added from its records; its SCHEMA does not declare \
                     them.",
                    slot.stream,
                    names.join(", ")
                ),
                dict(vec![("stream", text(&slot.stream))]),
            );
        }
        versions
    }

    /// `ACTIVATE_VERSION` of a tap's stream once rows of that version were written in this run:
    /// the rows of other versions go, as Singer targets remove a `FULL_TABLE` sync's rows that
    /// the source no longer has. Before any row of the version (a tap's first sync announces
    /// it), or for a stream whose rows carry no version, nothing is removed.
    fn activate_version(&mut self, stream: &str, version: &PyValue) -> Result<(), SingerError> {
        let tags = || dict(vec![("stream", text(stream)), ("version", version.clone())]);
        let written = self
            .written_versions
            .iter()
            .any(|(s, v)| s == stream && *v == version.dumps());
        let Some(schema) = self.schema_of(stream) else {
            return Ok(());
        };
        let has_column = schema
            .schema
            .get("properties")
            .is_some_and(|p| p.get(INTERNAL_TABLE_VERSION).is_some());
        if !has_column || !written {
            let why = if has_column {
                "before any of its rows were written in this run"
            } else {
                "its rows carry no version"
            };
            self.output.log(
                "INFO",
                &format!(
                    "ACTIVATE_VERSION {} of stream {stream}: nothing removed, {why}.",
                    version.dumps()
                ),
                tags(),
            );
            return Ok(());
        }
        match self.writer.activate_version(&schema, version)? {
            Some(removed) => self.output.log(
                "INFO",
                &format!(
                    "Stream {stream}: version {} activated; {removed} rows of other versions \
                     removed.",
                    version.dumps()
                ),
                tags(),
            ),
            None => self.output.log(
                "INFO",
                &format!(
                    "ACTIVATE_VERSION {} of stream {stream}: this destination keeps the rows of \
                     other versions.",
                    version.dumps()
                ),
                tags(),
            ),
        }
        Ok(())
    }

    /// One stream's records of a batch set: prepared, validated, written. Returns the last
    /// record, prepared, for the log.
    fn write_stream(&mut self, slot: &Pending, batch: u64) -> Result<Option<PyValue>, SingerError> {
        let only_schema = self.options.catalog_stream(&slot.stream).is_some();
        let overrides: Vec<(String, PyValue)> = self
            .options
            .stream_overrides
            .as_ref()
            .and_then(|o| o.get("columns"))
            .and_then(PyValue::as_dict)
            .unwrap_or_default()
            .to_vec();
        let records = BatchRecords {
            stream: &slot.stream,
            lines: &slot.records,
            latest: None,
            only_schema,
            overrides: &overrides,
            now: None,
            exact_numbers: self.writer.exact_numbers(),
        };
        // A record before any schema fails the stream before anything else, as in Python.
        if slot.records.iter().any(|(schema, _)| schema.is_none()) {
            return Err(SingerError::Invalid(format!(
                "A record for stream {} was encountered before a corresponding schema.",
                slot.stream
            )));
        }
        let versions = self.add_undeclared_columns(slot);
        let stream = self.schema_of(&slot.stream).expect("a schema");
        match stream.replication_method.as_deref() {
            _ if !self.writer.needs_replication_method() => {}
            // None: a Singer tap's stream, written as INCREMENTAL (logged at its SCHEMA).
            None | Some("FULL_TABLE" | "INCREMENTAL" | "LOG_BASED") => {}
            Some(other) => {
                return Err(SingerError::Invalid(format!(
                    "Replication method {other} not supported."
                )));
            }
        }
        let count = slot.records.len() as u64;
        self.output.log(
            "INFO",
            &format!("Process record data for stream {} started.", slot.stream),
            dict(vec![
                ("batch", int(batch)),
                ("records", int(count)),
                ("stream", text(&slot.stream)),
            ]),
        );
        let records = BatchRecords {
            now: Some((self.options.now)()),
            latest: Some(&stream),
            ..records
        };
        let prepare = !self
            .prepared
            .iter()
            .any(|(name, generation)| *name == stream.name && *generation == stream.generation);
        let started = std::time::Instant::now();
        let written = self.write_with_retries(&stream, &records, prepare, batch)?;
        for version in versions {
            if !self
                .written_versions
                .iter()
                .any(|(s, v)| *s == stream.name && *v == version)
            {
                self.written_versions.push((stream.name.clone(), version));
            }
        }
        let write_ms = u64::try_from(started.elapsed().as_millis()).unwrap_or(u64::MAX);
        if prepare {
            self.prepared.retain(|(name, _)| *name != stream.name);
            self.prepared.push((stream.name.clone(), stream.generation));
        }
        self.output.log(
            "INFO",
            "Export data completed.",
            dict(vec![
                ("batch", int(batch)),
                ("records_affected", int(0)),
                ("records_inserted", int(written)),
                ("records_updated", int(0)),
                ("stream", text(&slot.stream)),
                ("write_ms", int(write_ms)),
            ]),
        );
        // Logged as Python logs it: prepared again from its line, without internal columns.
        let last = slot
            .records
            .last()
            .map(|(schema, line)| records.prepare_line(schema.as_ref().expect("checked"), line))
            .transpose()?;
        Ok(last)
    }
}

impl Destination<'_> {
    /// Writes a batch; a retryable failure (a lost connection, a restarting server, a
    /// deadlock) is logged and the batch written again on a new connection, after a pause
    /// that doubles. A batch is one transaction, so a retry writes nothing twice.
    fn write_with_retries(
        &mut self,
        stream: &StreamSchema,
        records: &BatchRecords<'_>,
        prepare: bool,
        batch: u64,
    ) -> Result<u64, SingerError> {
        let policy = self.options.retry;
        let mut attempt: u32 = 0;
        let mut reconnect = false;
        loop {
            let result = if reconnect {
                self.writer.reconnect().and_then(|()| {
                    reconnect = false;
                    self.writer.write(stream, records, prepare, batch)
                })
            } else {
                self.writer.write(stream, records, prepare, batch)
            };
            match result {
                Ok(written) => {
                    for warning in self.writer.take_warnings() {
                        self.output.log(
                            "WARNING",
                            &warning,
                            dict(vec![("batch", int(batch)), ("stream", text(&stream.name))]),
                        );
                    }
                    if attempt > 0 {
                        self.output.log(
                            "INFO",
                            &format!(
                                "Batch {batch} of stream {} was written after {attempt} \
                                 {}.",
                                stream.name,
                                if attempt == 1 { "retry" } else { "retries" }
                            ),
                            dict(vec![
                                ("batch", int(batch)),
                                ("retries", int(u64::from(attempt))),
                                ("stream", text(&stream.name)),
                            ]),
                        );
                    }
                    return Ok(written);
                }
                Err(error) if error.is_retryable() && attempt < policy.retries => {
                    attempt += 1;
                    reconnect = true;
                    let wait = policy.wait(attempt);
                    self.output.log(
                        "WARNING",
                        &format!(
                            "Batch {batch} of stream {} failed and is tried again in {:.1} s \
                             (retry {attempt} of {}): {error}",
                            stream.name,
                            wait.as_secs_f64(),
                            policy.retries
                        ),
                        dict(vec![
                            ("batch", int(batch)),
                            ("retry", int(u64::from(attempt))),
                            ("stream", text(&stream.name)),
                        ]),
                    );
                    (self.options.sleep)(wait);
                }
                Err(error) if error.is_retryable() && attempt > 0 => {
                    return Err(SingerError::Invalid(format!(
                        "{error} (still failing after {attempt} retries; MAGE_SINGER_RETRIES \
                         sets how many)"
                    )));
                }
                Err(error) => return Err(error),
            }
        }
    }
}

/// A batch's lines for one stream, read as prepared records.
struct BatchRecords<'a> {
    stream: &'a str,
    lines: &'a [(Option<Arc<StreamSchema>>, String)],
    /// The stream's schema as it is written, which may have columns its lines' schemas
    /// had not (a tap's undeclared fields and record versions).
    latest: Option<&'a StreamSchema>,
    only_schema: bool,
    overrides: &'a [(String, PyValue)],
    /// The internal columns' time; None leaves them out.
    now: Option<String>,
    /// Numbers read with every digit ([`Writer::exact_numbers`]).
    exact_numbers: bool,
}

impl BatchRecords<'_> {
    fn prepare_line(&self, schema: &StreamSchema, line: &str) -> Result<PyValue, SingerError> {
        let row = if self.exact_numbers {
            PyValue::parse_exact(line)?
        } else {
            PyValue::parse(line)?
        };
        // A tap's record version, where its stream keeps versions (ACTIVATE_VERSION).
        let version = row.get("version").filter(|v| !v.is_null()).cloned();
        let record = row.take("record").filter(|r| !r.is_null()).ok_or_else(|| {
            SingerError::Invalid(format!("A RECORD of stream {} has no record.", self.stream))
        })?;
        let mut record = records::prepare_owned(
            record,
            &schema.schema,
            schema.array_columns(),
            self.only_schema,
        )?;
        for (k, v) in self.overrides {
            record.set(k, v.clone());
        }
        if let Some(version) = version
            && let Some(latest) = self.latest
            && latest
                .schema
                .get("properties")
                .is_some_and(|p| p.get(INTERNAL_TABLE_VERSION).is_some())
        {
            record.set(INTERNAL_TABLE_VERSION, version);
        }
        if !schema.disable_column_type_check {
            schema
                .validator()?
                .validate(&record)
                .map_err(|e| SingerError::Invalid(format!("Stream {}: {e}", self.stream)))?;
        }
        Ok(record)
    }
}

impl Records for BatchRecords<'_> {
    fn len(&self) -> usize {
        self.lines.len()
    }

    fn record(&self, index: usize) -> Result<PyValue, SingerError> {
        let (schema, line) = &self.lines[index];
        let schema = schema.as_ref().ok_or_else(|| {
            SingerError::Invalid(format!(
                "A record for stream {} was encountered before a corresponding schema.",
                self.stream
            ))
        })?;
        let mut record = self.prepare_line(schema, line)?;
        if let Some(now) = &self.now {
            record.set(INTERNAL_CREATED_AT, text(now));
            record.set(INTERNAL_UPDATED_AT, text(now));
        }
        Ok(record)
    }
}

/// The bookmarks of a set's states for one stream, merged as `__process_batch_set` merges
/// them (a stream's dict merged key by key, other values replaced).
fn merge_states(states: &[(u64, PyValue)]) -> Result<Option<PyValue>, SingerError> {
    if states.is_empty() {
        return Ok(None);
    }
    let mut merged = PyValue::Dict(Vec::new());
    for (_, state) in states {
        let bookmarks = state
            .get("value")
            .and_then(|v| v.get("bookmarks"))
            .and_then(PyValue::as_dict)
            .ok_or_else(|| SingerError::Invalid("A STATE message has no bookmarks.".into()))?;
        for (key, value) in bookmarks {
            match (merged.get(key), value) {
                (Some(PyValue::Dict(_)), PyValue::Dict(new_pairs)) => {
                    let mut combined = merged.get(key).cloned().expect("present");
                    for (k, v) in new_pairs {
                        combined.set(k, v.clone());
                    }
                    merged.set(key, combined);
                }
                _ => merged.set(key, value.clone()),
            }
        }
    }
    Ok(Some(merged))
}

/// Lines as Python's text files give them: split at `\n`, `\r\n` and `\r` (universal
/// newlines), UTF-8 or an error.
fn lines(input: impl BufRead) -> impl Iterator<Item = Result<String, SingerError>> {
    let mut input = input;
    let mut queue: std::collections::VecDeque<String> = std::collections::VecDeque::new();
    std::iter::from_fn(move || {
        loop {
            if let Some(line) = queue.pop_front() {
                return Some(Ok(line));
            }
            let mut buffer = Vec::new();
            match input.read_until(b'\n', &mut buffer) {
                Ok(0) => return None,
                Ok(_) => {}
                Err(e) => {
                    return Some(Err(SingerError::Invalid(format!("reading the input: {e}"))));
                }
            }
            if buffer.last() == Some(&b'\n') {
                buffer.pop();
            }
            let text = match String::from_utf8(buffer) {
                Ok(text) => text,
                Err(e) => {
                    return Some(Err(SingerError::Invalid(format!(
                        "The input is not UTF-8: {e}"
                    ))));
                }
            };
            if !text.contains('\r') {
                return Some(Ok(text));
            }
            let text = text.strip_suffix('\r').unwrap_or(&text);
            queue.extend(text.split('\r').map(str::to_string));
        }
    })
}

#[cfg(test)]
mod tests;
