//! The Elasticsearch and OpenSearch Singer destinations (`mage-service singer destination
//! elasticsearch` and `opensearch`, ADR-0050): MageML's `target_elasticsearch` and
//! `target_opensearch` on singer-sdk's driver ([`mage_singer::sdk`]).
//!
//! Settings: `scheme` (http), `host` (localhost), `port` (9200), `username` and `password`,
//! `api_key_id` and `api_key`, or `bearer_token`; `ssl_ca_file` (https with that CA);
//! `verify_certs` (true); `index_format` (`{{ stream_name }}`); `index_schema_fields` and
//! `metadata_fields`, per stream: `{stream: {name: JSONPath}}`; `_op_type` (index);
//! `bulk_kwargs`: `chunk_size` (Elasticsearch 500, OpenSearch 1,000) and `raise_on_error`
//! (true); `table`, the stream's name, which MageML sets.
//!
//! Each record is a document, its values as the Python client sent them (dates as
//! `isoformat()` of what dateutil read). Its index is `index_format` rendered as a Jinja
//! template with `stream_name`, the record's `index_schema_fields`, the dates
//! `current_timestamp_daily`, `_monthly` and `_yearly`, and `to_daily()`, `to_monthly()`
//! and `to_yearly()`; then `_` becomes `-`. Each new index is created with the cluster's
//! defaults before the documents that go into it. `metadata_fields` name the bulk action's
//! metadata (`_id`, `routing`, `pipeline`, ...): a record's guid as its `_id` makes a
//! second run replace the documents.
//!
//! A record's top-level `_id` is not sent in the document (the cluster refuses one): it is
//! the document's id unless `metadata_fields` names another.
//!
//! Different on purpose: OpenSearch reads `index_schema_fields`, `metadata_fields` and
//! `bulk_kwargs` as Elasticsearch does (the Python program failed on any of them for a
//! stream); `raise_on_error: false` writes the other documents and logs the refused ones
//! as warnings (Python failed); the template's dates and helpers exist (Python documented
//! them but rendered nothing or failed); `update` sends the record as `doc` (Python sent
//! it as a whole document, which the cluster refused).

use std::collections::{HashMap, HashSet};
use std::time::Duration;

use base64::Engine as _;
use mage_singer::sdk::{SdkColumn, SdkSink, SdkWriter};
use mage_singer::{PyValue, SingerError};
use object_store::ClientOptions;
use object_store::client::{
    Certificate, HttpClient, HttpConnector, HttpRequestBody, ReqwestConnector,
};
use serde_json::Value;
use tokio::runtime::Handle;

/// Which cluster, as the Python program named it.
#[derive(Debug, Clone, Copy, PartialEq)]
pub enum Flavor {
    Elasticsearch,
    OpenSearch,
}

impl Flavor {
    fn label(self) -> &'static str {
        match self {
            Flavor::Elasticsearch => "Elasticsearch",
            Flavor::OpenSearch => "OpenSearch",
        }
    }

    /// The bulk helper's batch: `bulk_kwargs.chunk_size`, else the sink's own.
    fn default_chunk(self) -> usize {
        match self {
            Flavor::Elasticsearch => 500,
            Flavor::OpenSearch => 1_000,
        }
    }
}

/// The bulk action's metadata keys the Python helpers read from an action (`expand_action`),
/// and the name each takes in the request.
const META: &[(&str, &str)] = &[
    ("_id", "_id"),
    ("_index", "_index"),
    ("_if_seq_no", "if_seq_no"),
    ("_if_primary_term", "if_primary_term"),
    ("_parent", "parent"),
    ("_percolate", "_percolate"),
    ("_retry_on_conflict", "retry_on_conflict"),
    ("_routing", "routing"),
    ("_timestamp", "_timestamp"),
    ("_type", "_type"),
    ("_version", "version"),
    ("_version_type", "version_type"),
    ("if_seq_no", "if_seq_no"),
    ("if_primary_term", "if_primary_term"),
    ("parent", "parent"),
    ("pipeline", "pipeline"),
    ("retry_on_conflict", "retry_on_conflict"),
    ("routing", "routing"),
    ("version", "version"),
    ("version_type", "version_type"),
];

pub struct SingerSearch {
    flavor: Flavor,
    handle: Handle,
    url: String,
    authorization: Option<String>,
    http: HttpClient,
    table: String,
    /// `index_format`, parsed once, with the helpers.
    templates: minijinja::Environment<'static>,
    op_type: String,
    index_fields: HashMap<String, Vec<(String, Path)>>,
    metadata_fields: HashMap<String, Vec<(String, Path)>>,
    chunk_size: usize,
    raise_on_error: bool,
    created: HashSet<String>,
    notices: Vec<String>,
}

fn invalid(message: String) -> SingerError {
    SingerError::Invalid(message)
}

fn text(config: &PyValue, key: &str) -> Option<String> {
    match config.get(key)? {
        PyValue::Null => None,
        PyValue::Str(s) => Some(s.clone()),
        other => other.py_str(),
    }
}

/// `{stream: {name: path}}` settings.
fn per_stream(
    config: &PyValue,
    key: &str,
    label: &str,
) -> Result<HashMap<String, Vec<(String, Path)>>, SingerError> {
    let mut found = HashMap::new();
    let Some(streams) = config.get(key).filter(|v| !v.is_null()) else {
        return Ok(found);
    };
    let streams = streams
        .as_dict()
        .ok_or_else(|| invalid(format!("{label} {key} is not an object of streams.")))?;
    for (stream, fields) in streams {
        let fields = fields.as_dict().ok_or_else(|| {
            invalid(format!(
                "{label} {key}.{stream} is not an object of names and JSONPaths."
            ))
        })?;
        let mut paths = Vec::with_capacity(fields.len());
        for (name, path) in fields {
            let path = path.as_str().ok_or_else(|| {
                invalid(format!("{label} {key}.{stream}.{name} is not a JSONPath."))
            })?;
            paths.push((
                name.clone(),
                Path::parse(path)
                    .map_err(|e| invalid(format!("{label} {key}.{stream}.{name}: {e}")))?,
            ));
        }
        found.insert(stream.clone(), paths);
    }
    Ok(found)
}

impl SingerSearch {
    pub fn connect(
        handle: Handle,
        flavor: Flavor,
        config: &PyValue,
    ) -> Result<SingerSearch, SingerError> {
        let label = flavor.label();
        let ca = text(config, "ssl_ca_file");
        let scheme = if ca.is_some() {
            "https".to_string()
        } else {
            text(config, "scheme").unwrap_or_else(|| "http".into())
        };
        let host = text(config, "host").unwrap_or_else(|| "localhost".into());
        let port = text(config, "port").unwrap_or_else(|| "9200".into());
        let url = format!("{scheme}://{host}:{port}");
        let mut options = ClientOptions::new()
            .with_timeout(Duration::from_secs(60))
            .with_connect_timeout(Duration::from_secs(30))
            .with_allow_http(scheme == "http");
        // OpenSearch's program always checked certificates.
        if flavor == Flavor::Elasticsearch
            && matches!(config.get("verify_certs"), Some(PyValue::Bool(false)))
        {
            options = options.with_allow_invalid_certificates(true);
        }
        if let Some(ca) = &ca {
            let pem =
                std::fs::read(ca).map_err(|e| invalid(format!("{label} ssl_ca_file {ca}: {e}")))?;
            let certificate = Certificate::from_pem(&pem)
                .map_err(|e| invalid(format!("{label} ssl_ca_file {ca}: {e}")))?;
            options = options.with_root_certificate(certificate);
        }
        let b64 = |s: String| base64::engine::general_purpose::STANDARD.encode(s);
        let authorization = match (
            text(config, "username").zip(text(config, "password")),
            text(config, "api_key_id").zip(text(config, "api_key")),
            text(config, "bearer_token"),
        ) {
            (Some((user, password)), _, _) => {
                Some(format!("Basic {}", b64(format!("{user}:{password}"))))
            }
            (None, Some((id, key)), _) => Some(format!("ApiKey {}", b64(format!("{id}:{key}")))),
            (None, None, Some(token)) => Some(format!("Bearer {token}")),
            _ => None,
        };
        let http = ReqwestConnector::default()
            .connect(&options)
            .map_err(|e| invalid(format!("{label} client: {e}")))?;
        let bulk = config.get("bulk_kwargs").filter(|v| !v.is_null());
        let chunk_size = match bulk.and_then(|b| b.get("chunk_size")) {
            Some(PyValue::Int(n)) => {
                n.parse::<usize>().ok().filter(|n| *n > 0).ok_or_else(|| {
                    invalid(format!(
                        "{label} bulk_kwargs.chunk_size must be a positive integer."
                    ))
                })?
            }
            None | Some(PyValue::Null) => flavor.default_chunk(),
            Some(other) => {
                return Err(invalid(format!(
                    "{label} bulk_kwargs.chunk_size must be a positive integer, not {}.",
                    other.dumps()
                )));
            }
        };
        let raise_on_error = !matches!(
            bulk.and_then(|b| b.get("raise_on_error")),
            Some(PyValue::Bool(false))
        );
        let op_type = match flavor {
            Flavor::Elasticsearch => text(config, "_op_type").unwrap_or_else(|| "index".into()),
            Flavor::OpenSearch => "index".into(),
        };
        if !matches!(op_type.as_str(), "index" | "create" | "update") {
            return Err(invalid(format!(
                "{label} _op_type is index, create or update, not {op_type}."
            )));
        }
        Ok(SingerSearch {
            flavor,
            handle,
            url,
            authorization,
            http,
            table: text(config, "table").unwrap_or_default(),
            templates: templates(
                text(config, "index_format").unwrap_or_else(|| "{{ stream_name }}".into()),
                label,
            )?,
            op_type,
            index_fields: per_stream(config, "index_schema_fields", label)?,
            metadata_fields: per_stream(config, "metadata_fields", label)?,
            chunk_size,
            raise_on_error,
            created: HashSet::new(),
            notices: Vec::new(),
        })
    }

    /// Records a sink holds before they are written: the bulk helper's chunk.
    pub fn chunk_size(&self) -> usize {
        self.chunk_size
    }

    /// `--test_connection`: the cluster's health answers.
    pub fn check(&self) -> Result<(), SingerError> {
        self.request("GET", "/_cat/health", None, false).map(|_| ())
    }

    /// A request; its status and body. Lost connections and busy clusters are retryable;
    /// with `answered_400`, a 400 is returned for the caller to read.
    fn request(
        &self,
        method: &str,
        path: &str,
        body: Option<(Vec<u8>, &str)>,
        answered_400: bool,
    ) -> Result<(u16, Vec<u8>), SingerError> {
        let label = self.flavor.label();
        let mut request = http::Request::builder()
            .method(method)
            .uri(format!("{}{path}", self.url));
        if let Some(value) = &self.authorization {
            request = request.header("authorization", value);
        }
        let (bytes, kind) = body.unwrap_or_default();
        if !kind.is_empty() {
            request = request.header("content-type", kind);
        }
        let request = request
            .body(HttpRequestBody::from(bytes))
            .map_err(|e| invalid(format!("{label}: {e}")))?;
        self.handle.block_on(async {
            let response = self
                .http
                .execute(request)
                .await
                .map_err(|e| SingerError::Retryable(format!("{label} at {}: {e}", self.url)))?;
            let status = response.status().as_u16();
            let bytes = response
                .into_body()
                .bytes()
                .await
                .map_err(|e| SingerError::Retryable(format!("{label} at {}: {e}", self.url)))?;
            if !(200..300).contains(&status) && !(answered_400 && status == 400) {
                let text = String::from_utf8_lossy(&bytes[..bytes.len().min(2000)]).to_string();
                let message = format!("{label} answered {status} to {method} {path}: {text}");
                return Err(if status == 429 || status >= 500 {
                    SingerError::Retryable(message)
                } else {
                    invalid(message)
                });
            }
            Ok((status, bytes.to_vec()))
        })
    }

    /// The index made with the cluster's defaults, unless it is there.
    fn create_index(&mut self, index: &str) -> Result<(), SingerError> {
        if self.created.contains(index) {
            return Ok(());
        }
        let (status, body) =
            self.request("PUT", &format!("/{}", encode_index(index)), None, true)?;
        if status == 400 {
            let answer: Value = serde_json::from_slice(&body).unwrap_or(Value::Null);
            let kind = answer
                .pointer("/error/type")
                .and_then(Value::as_str)
                .unwrap_or_default();
            if kind != "resource_already_exists_exception" {
                return Err(invalid(format!(
                    "{} cannot create the index {index}: {}",
                    self.flavor.label(),
                    String::from_utf8_lossy(&body[..body.len().min(2000)])
                )));
            }
        }
        self.created.insert(index.to_string());
        Ok(())
    }

    /// The record's values at the stream's paths, by name.
    fn fields(
        &self,
        sink: &SdkSink,
        record: &PyValue,
        paths: Option<&Vec<(String, Path)>>,
        setting: &str,
    ) -> Result<Vec<(String, PyValue)>, SingerError> {
        let mut found = Vec::new();
        for (name, path) in paths.into_iter().flatten() {
            let matches = path.find(record);
            match matches.as_slice() {
                [one] => found.push((name.clone(), (*one).clone())),
                [] => {
                    return Err(invalid(format!(
                        "Stream {}: a record has nothing at {} ({setting}.{}.{name}).",
                        sink.stream, path.text, sink.stream
                    )));
                }
                many => {
                    return Err(invalid(format!(
                        "Stream {}: {} matches {} values of a record ({setting}.{}.{name}); \
                         it must name one.",
                        sink.stream,
                        path.text,
                        many.len(),
                        sink.stream
                    )));
                }
            }
        }
        Ok(found)
    }

    fn index_name(&self, sink: &SdkSink, record: &PyValue) -> Result<String, SingerError> {
        let fields = self.fields(
            sink,
            record,
            self.index_fields.get(&sink.stream),
            "index_schema_fields",
        )?;
        let datelike: HashSet<&str> = sink
            .columns
            .iter()
            .filter(|c| c.datelike.is_some())
            .map(|c| c.conformed.as_str())
            .collect();
        let template = self
            .templates
            .get_template("index")
            .map_err(|e| invalid(format!("{} index_format: {e}", self.flavor.label())))?;
        let today = today();
        let mut context: Vec<(String, minijinja::Value)> = vec![
            ("stream_name".into(), self.table.clone().into()),
            (
                "current_timestamp_daily".into(),
                format!("{:04}.{:02}.{:02}", today.0, today.1, today.2).into(),
            ),
            (
                "current_timestamp_monthly".into(),
                format!("{:04}.{:02}", today.0, today.1).into(),
            ),
            (
                "current_timestamp_yearly".into(),
                format!("{:04}", today.0).into(),
            ),
        ];
        let paths = self.index_fields.get(&sink.stream);
        for ((name, value), (_, path)) in fields.into_iter().zip(paths.into_iter().flatten()) {
            // A top-level date field held a datetime there, which Jinja printed with str().
            let value = match (&value, path.steps.as_slice()) {
                (PyValue::Str(s), [Step::Name(column)]) if datelike.contains(column.as_str()) => {
                    minijinja::Value::from(s.replacen('T', " ", 1))
                }
                _ => jinja_value(&value),
            };
            context.push((name, value));
        }
        let rendered = template
            .render(minijinja::Value::from_iter(context))
            .map_err(|e| invalid(format!("Stream {}: index_format: {e}", sink.stream)))?;
        Ok(rendered.replace('_', "-"))
    }
}

/// The index name's template, with the date helpers. The format lives for the run.
fn templates(format: String, label: &str) -> Result<minijinja::Environment<'static>, SingerError> {
    let mut environment = minijinja::Environment::new();
    environment.add_function("to_daily", |v: String| date_text(&v, "%Y.%m.%d"));
    environment.add_function("to_monthly", |v: String| date_text(&v, "%Y.%m"));
    environment.add_function("to_yearly", |v: String| date_text(&v, "%Y"));
    let format: &'static str = Box::leak(format.into_boxed_str());
    environment
        .add_template("index", format)
        .map_err(|e| invalid(format!("{label} index_format: {e}")))?;
    Ok(environment)
}

/// An index name in a URL path.
fn encode_index(index: &str) -> String {
    let mut out = String::with_capacity(index.len());
    for byte in index.bytes() {
        if byte.is_ascii_alphanumeric() || b"-_.+".contains(&byte) {
            out.push(byte as char);
        } else {
            out.push_str(&format!("%{byte:02X}"));
        }
    }
    out
}

/// A value as Jinja printed the Python value: scalars as themselves (booleans as True and
/// False), lists and dicts as Python's repr.
fn jinja_value(value: &PyValue) -> minijinja::Value {
    match value {
        PyValue::Str(s) => s.clone().into(),
        PyValue::Int(digits) => match digits.parse::<i64>() {
            Ok(n) => n.into(),
            Err(_) => digits.clone().into(),
        },
        PyValue::Float(f) => (*f).into(),
        other => other.py_str_any().into(),
    }
}

/// today's date (UTC): (year, month, day).
fn today() -> (i64, u32, u32) {
    let days = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_secs() as i64 / 86_400)
        .unwrap_or(0);
    // Howard Hinnant's civil_from_days.
    let z = days + 719_468;
    let era = z.div_euclid(146_097);
    let doe = z - era * 146_097;
    let yoe = (doe - doe / 1460 + doe / 36_524 - doe / 146_096) / 365;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let day = (doy - (153 * mp + 2) / 5 + 1) as u32;
    let month = if mp < 10 { mp + 3 } else { mp - 9 } as u32;
    let year = yoe + era * 400 + i64::from(month <= 2);
    (year, month, day)
}

/// `parse(value).date().strftime(format)` for the template's helpers.
fn date_text(value: &str, format: &str) -> Result<String, minijinja::Error> {
    let written = mage_singer::datelike::isoformat(value).map_err(|e| {
        minijinja::Error::new(
            minijinja::ErrorKind::InvalidOperation,
            format!("{value:?} is {e}"),
        )
    })?;
    let (year, month, day) = (&written[0..4], &written[5..7], &written[8..10]);
    Ok(format
        .replace("%Y", year)
        .replace("%m", month)
        .replace("%d", day))
}

impl SdkWriter for SingerSearch {
    /// Indices are made as their first documents come.
    fn setup(&mut self, _sink: &SdkSink) -> Result<(), SingerError> {
        Ok(())
    }

    fn write(&mut self, sink: &SdkSink, records: &[PyValue]) -> Result<u64, SingerError> {
        let label = self.flavor.label();
        let mut body = Vec::with_capacity(records.len() * 256);
        let mut indices = Vec::new();
        let mut identified = true;
        for record in records {
            let index = self.index_name(sink, record)?;
            if !indices.contains(&index) {
                indices.push(index.clone());
            }
            let meta = self.fields(
                sink,
                record,
                self.metadata_fields.get(&sink.stream),
                "metadata_fields",
            )?;
            let mut op_type = self.op_type.clone();
            let mut target = serde_json::Map::new();
            target.insert("_index".into(), Value::String(index));
            let mut source = record.clone();
            for (name, value) in meta {
                match name.as_str() {
                    "_op_type" => op_type = value.py_str_any(),
                    "_source" => source = value,
                    _ => {
                        if let Some((_, key)) = META.iter().find(|(m, _)| *m == name) {
                            let value: Value = serde_json::from_str(&value.dumps())
                                .map_err(|e| invalid(format!("{label} metadata {name}: {e}")))?;
                            target.insert((*key).into(), value);
                        }
                    }
                }
            }
            // A cluster keeps no _id in a document (it refuses one): a record's own _id, as
            // a MongoDB source sends it, is the document's id unless a metadata field names
            // one.
            if let PyValue::Dict(fields) = &mut source
                && let Some(at) = fields.iter().position(|(k, _)| k == "_id")
            {
                let (_, id) = fields.remove(at);
                if !target.contains_key("_id") && !id.is_null() {
                    let id = match id {
                        PyValue::Str(text) => text,
                        other => other.dumps(),
                    };
                    target.insert("_id".into(), Value::String(id));
                }
            }
            identified &= target.contains_key("_id");
            let action = serde_json::json!({ op_type.as_str(): Value::Object(target) });
            body.extend_from_slice(action.to_string().as_bytes());
            body.push(b'\n');
            let document = if op_type == "update" {
                format!("{{\"doc\": {}}}", source.dumps())
            } else {
                source.dumps()
            };
            body.extend_from_slice(document.as_bytes());
            body.push(b'\n');
        }
        for index in &indices {
            self.create_index(index)?;
        }
        let sent = self.request(
            "POST",
            "/_bulk",
            Some((body, "application/x-ndjson")),
            false,
        );
        let (_, answer) = match sent {
            Ok(done) => done,
            // Documents without ids would be written twice by a second try.
            Err(SingerError::Retryable(message)) if !identified => return Err(invalid(message)),
            Err(e) => return Err(e),
        };
        let answer: Value = serde_json::from_slice(&answer).map_err(|e| {
            SingerError::Retryable(format!("{label}: the bulk answer is not JSON: {e}"))
        })?;
        let mut refused = Vec::new();
        if answer.get("errors") == Some(&Value::Bool(true)) {
            for item in answer
                .get("items")
                .and_then(Value::as_array)
                .into_iter()
                .flatten()
            {
                let Some(result) = item.as_object().and_then(|o| o.values().next()) else {
                    continue;
                };
                let status = result.get("status").and_then(Value::as_u64).unwrap_or(0);
                if status >= 300 {
                    refused.push(format!(
                        "{} ({status}): {}",
                        result
                            .get("_index")
                            .and_then(Value::as_str)
                            .unwrap_or_default(),
                        result
                            .get("error")
                            .map(Value::to_string)
                            .unwrap_or_default()
                    ));
                }
            }
        }
        if refused.is_empty() {
            return Ok(records.len() as u64);
        }
        if self.raise_on_error {
            return Err(invalid(format!(
                "{} document(s) failed to index; the first: {}",
                refused.len(),
                refused[0]
            )));
        }
        let written = records.len() - refused.len();
        self.notices.extend(
            refused
                .iter()
                .map(|r| format!("{label} refused a document: {r}")),
        );
        Ok(written as u64)
    }

    fn notices(&mut self) -> Vec<String> {
        std::mem::take(&mut self.notices)
    }

    fn datelike(&self, column: &SdkColumn, text: &str) -> Result<PyValue, SingerError> {
        match column.datelike.as_deref() {
            Some("time") | None => Ok(PyValue::Str(text.to_string())),
            Some(_) => mage_singer::datelike::isoformat(text)
                .map(PyValue::Str)
                .map_err(|e| e.into_error(&column.name, text)),
        }
    }
}

/// The JSONPath forms `jsonpath_ng` reads that settings use: an optional `$`, names after
/// dots (`a.b`, `$.a.b`, `'a b'`), `[n]` and `[*]` and `*`. Recursive descent, filters and
/// slices are refused by name.
#[derive(Debug, Clone)]
pub struct Path {
    text: String,
    steps: Vec<Step>,
}

#[derive(Debug, Clone, PartialEq)]
enum Step {
    Name(String),
    Index(i64),
    All,
}

impl Path {
    pub fn parse(text: &str) -> Result<Path, String> {
        let refuse = |what: &str| {
            Err(format!(
                "{text:?}: {what} is not read; use names, [n] and [*]"
            ))
        };
        if text.contains("..") {
            return refuse("recursive descent (..)");
        }
        if text.contains("[?") || text.contains('(') {
            return refuse("a filter");
        }
        let chars: Vec<char> = text.trim().chars().collect();
        let mut at = 0;
        if chars.first() == Some(&'$') {
            at = 1;
        }
        let mut steps = Vec::new();
        while at < chars.len() {
            match chars[at] {
                '.' => at += 1,
                '[' => {
                    let end = chars[at..]
                        .iter()
                        .position(|&c| c == ']')
                        .map(|p| at + p)
                        .ok_or_else(|| format!("{text:?}: [ without ]"))?;
                    let inside: String = chars[at + 1..end].iter().collect();
                    let inside = inside.trim();
                    if inside == "*" {
                        steps.push(Step::All);
                    } else if let Ok(n) = inside.parse::<i64>() {
                        steps.push(Step::Index(n));
                    } else if (inside.starts_with('\'') && inside.ends_with('\''))
                        || (inside.starts_with('"') && inside.ends_with('"')) && inside.len() >= 2
                    {
                        steps.push(Step::Name(inside[1..inside.len() - 1].to_string()));
                    } else {
                        return refuse(&format!("[{inside}]"));
                    }
                    at = end + 1;
                }
                '\'' | '"' => {
                    let quote = chars[at];
                    let end = chars[at + 1..]
                        .iter()
                        .position(|&c| c == quote)
                        .map(|p| at + 1 + p)
                        .ok_or_else(|| format!("{text:?}: an unclosed quote"))?;
                    steps.push(Step::Name(chars[at + 1..end].iter().collect()));
                    at = end + 1;
                }
                '*' => {
                    steps.push(Step::All);
                    at += 1;
                }
                _ => {
                    let start = at;
                    while at < chars.len() && !matches!(chars[at], '.' | '[') {
                        at += 1;
                    }
                    let name: String = chars[start..at].iter().collect();
                    let name = name.trim();
                    if name.is_empty()
                        || !name
                            .chars()
                            .all(|c| c.is_alphanumeric() || "_@-".contains(c))
                    {
                        return refuse(&format!("the name {name:?}"));
                    }
                    steps.push(Step::Name(name.to_string()));
                }
            }
        }
        if steps.is_empty() {
            return Err(format!("{text:?} names nothing"));
        }
        Ok(Path {
            text: text.to_string(),
            steps,
        })
    }

    /// The values the path reaches in `value`.
    pub fn find<'a>(&self, value: &'a PyValue) -> Vec<&'a PyValue> {
        let mut current = vec![value];
        for step in &self.steps {
            let mut next = Vec::new();
            for value in current {
                match (step, value) {
                    (Step::Name(name), PyValue::Dict(_)) => next.extend(value.get(name)),
                    (Step::Index(i), PyValue::List(items)) => {
                        let at = if *i < 0 { items.len() as i64 + i } else { *i };
                        if let Some(item) = usize::try_from(at).ok().and_then(|at| items.get(at)) {
                            next.push(item);
                        }
                    }
                    (Step::All, PyValue::List(items)) => next.extend(items.iter()),
                    (Step::All, PyValue::Dict(pairs)) => next.extend(pairs.iter().map(|(_, v)| v)),
                    _ => {}
                }
            }
            current = next;
        }
        current
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn paths_read_what_jsonpath_ng_reads() {
        let record = PyValue::parse(
            r#"{"region": "eu", "meta": {"kind": "k1", "a b": 2}, "tags": ["t0", "x"], "n": 5}"#,
        )
        .unwrap();
        let one = |path: &str| {
            Path::parse(path)
                .unwrap()
                .find(&record)
                .into_iter()
                .map(PyValue::dumps)
                .collect::<Vec<_>>()
        };
        assert_eq!(one("region"), ["\"eu\""]);
        assert_eq!(one("$.meta.kind"), ["\"k1\""]);
        assert_eq!(one("meta.'a b'"), ["2"]);
        assert_eq!(one("$['meta']['kind']"), ["\"k1\""]);
        assert_eq!(one("tags[0]"), ["\"t0\""]);
        assert_eq!(one("tags[-1]"), ["\"x\""]);
        assert_eq!(one("tags[*]"), ["\"t0\"", "\"x\""]);
        assert!(one("missing").is_empty());
        for refused in ["$..kind", "tags[?(@ == 'x')]", "tags[0:1]", ""] {
            assert!(Path::parse(refused).is_err(), "{refused}");
        }
    }

    #[test]
    fn template_dates_come_from_dateutil_reads() {
        assert_eq!(
            date_text("2024-03-04T05:06:07+02:00", "%Y.%m.%d").unwrap(),
            "2024.03.04"
        );
        assert_eq!(date_text("2024-03-04", "%Y.%m").unwrap(), "2024.03");
        assert!(date_text("not a date", "%Y").is_err());
    }
}
