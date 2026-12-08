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
use std::fmt::Write as _;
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
    bulk: BulkSettings,
    created: HashSet<String>,
    notices: Vec<String>,
}

fn invalid(message: String) -> SingerError {
    SingerError::Invalid(message)
}

/// elasticsearch-py's bulk helpers' arguments in `bulk_kwargs`, as the Python program passed
/// them on: `streaming_bulk`'s `max_chunk_bytes`, `max_retries`, `initial_backoff` and
/// `max_backoff`, and `parallel_bulk`'s `use_parallel` with `thread_count` (`queue_size`
/// is taken: the chunks are in memory already).
#[derive(Debug, Clone, PartialEq)]
struct BulkSettings {
    /// A bulk request's largest body: 100 MiB.
    max_chunk_bytes: usize,
    /// Times documents the cluster refused with 429 (too many requests) are sent again: 0.
    max_retries: u32,
    /// Seconds before the first such retry, doubling each time up to `max_backoff`: 2, 600.
    initial_backoff: f64,
    max_backoff: f64,
    /// `use_parallel`: this many chunks in flight at once (`thread_count`, 4).
    parallel: Option<usize>,
}

impl Default for BulkSettings {
    fn default() -> BulkSettings {
        BulkSettings {
            max_chunk_bytes: 100 * 1024 * 1024,
            max_retries: 0,
            initial_backoff: 2.0,
            max_backoff: 600.0,
            parallel: None,
        }
    }
}

/// `bulk_kwargs` keys read elsewhere, or that change nothing the engine does.
const BULK_TAKEN: [&str; 7] = [
    "chunk_size",
    "raise_on_error",
    "queue_size",
    "request_timeout",
    "raise_on_exception",
    "yield_ok",
    "stats_only",
];

impl BulkSettings {
    fn read(
        bulk: Option<&PyValue>,
        label: &str,
    ) -> Result<(BulkSettings, Vec<String>), SingerError> {
        let mut settings = BulkSettings::default();
        let mut notices = Vec::new();
        let Some(PyValue::Dict(pairs)) = bulk else {
            return Ok((settings, notices));
        };
        let number = |key: &str, value: &PyValue| -> Result<f64, SingerError> {
            match value {
                PyValue::Int(digits) => digits.parse::<f64>().ok(),
                PyValue::Float(f) => Some(*f),
                PyValue::Str(text) => text.trim().parse::<f64>().ok(),
                _ => None,
            }
            .filter(|n| n.is_finite() && *n >= 0.0)
            .ok_or_else(|| {
                invalid(format!(
                    "{label} bulk_kwargs.{key} must be a number of zero or more, not {}.",
                    value.dumps()
                ))
            })
        };
        let mut threads = 4usize;
        let mut parallel = false;
        for (key, value) in pairs {
            match key.as_str() {
                "max_chunk_bytes" => {
                    settings.max_chunk_bytes = mage_num::f64_to_usize(number(key, value)?).max(1);
                }
                "max_retries" => settings.max_retries = mage_num::f64_to_u32(number(key, value)?),
                "initial_backoff" => settings.initial_backoff = number(key, value)?,
                "max_backoff" => settings.max_backoff = number(key, value)?,
                "thread_count" => threads = mage_num::f64_to_usize(number(key, value)?).max(1),
                "use_parallel" => parallel = value.truthy(),
                taken if BULK_TAKEN.contains(&taken) => {}
                other => notices.push(format!(
                    "{label} bulk_kwargs.{other} is not read by the engine; the bulk requests \
                     are sent without it."
                )),
            }
        }
        settings.parallel = parallel.then_some(threads);
        Ok((settings, notices))
    }

    /// `streaming_bulk`'s wait before retry `attempt` (from 1).
    fn backoff(&self, attempt: u32) -> Duration {
        let seconds = self.initial_backoff * 2f64.powi(attempt.saturating_sub(1).cast_signed());
        Duration::from_secs_f64(seconds.min(self.max_backoff))
    }
}

/// Requests of at most `chunk` documents and `max_bytes` bytes (one document over it goes
/// alone), as each document's lines sizes say, in order: the documents' indices.
fn requests(sizes: &[usize], chunk: usize, max_bytes: usize) -> Vec<Vec<usize>> {
    let mut out: Vec<Vec<usize>> = Vec::new();
    let mut bytes = 0usize;
    for (index, size) in sizes.iter().enumerate() {
        let full = out.last().is_none_or(|last| {
            last.len() >= chunk || (!last.is_empty() && bytes + size > max_bytes)
        });
        if full {
            out.push(Vec::new());
            bytes = 0;
        }
        out.last_mut().expect("pushed").push(index);
        bytes += size;
    }
    out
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
        let (bulk, notices) = BulkSettings::read(bulk, label)?;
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
            bulk,
            created: HashSet::new(),
            notices,
        })
    }

    /// Records a sink holds before they are written: the bulk helper's chunk.
    pub fn chunk_size(&self) -> usize {
        // parallel_bulk: a chunk for each request in flight.
        self.chunk_size * self.bulk.parallel.unwrap_or(1)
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
        self.handle
            .block_on(self.send(method, path, body, answered_400))
    }

    async fn send(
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
        {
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
            if !((200..300).contains(&status) || (answered_400 && status == 400)) {
                let text = String::from_utf8_lossy(&bytes[..bytes.len().min(2000)]).to_string();
                let message = format!("{label} answered {status} to {method} {path}: {text}");
                return Err(if status == 429 || status >= 500 {
                    SingerError::Retryable(message)
                } else {
                    invalid(message)
                });
            }
            Ok((status, bytes.to_vec()))
        }
    }

    /// One bulk request of these documents (each its action and source lines); the
    /// documents the cluster refused with 429 are sent again `max_retries` times. The
    /// documents refused for good, by their index in `pairs`.
    async fn bulk_request(
        &self,
        pairs: &[Vec<u8>],
        mut documents: Vec<usize>,
        identified: bool,
    ) -> Result<Vec<(usize, String)>, SingerError> {
        let label = self.flavor.label();
        let mut attempt = 0u32;
        let mut refused_for_good = Vec::new();
        loop {
            let mut body = Vec::with_capacity(documents.iter().map(|d| pairs[*d].len()).sum());
            for document in &documents {
                body.extend_from_slice(&pairs[*document]);
            }
            let sent = self
                .send(
                    "POST",
                    "/_bulk",
                    Some((body, "application/x-ndjson")),
                    false,
                )
                .await;
            let (_, answer) = match sent {
                Ok(done) => done,
                // Documents without ids would be written twice by a second try.
                Err(SingerError::Retryable(message)) if !identified => {
                    return Err(invalid(message));
                }
                Err(e) => return Err(e),
            };
            let answer: Value = serde_json::from_slice(&answer).map_err(|e| {
                SingerError::Retryable(format!("{label}: the bulk answer is not JSON: {e}"))
            })?;
            let mut refused = Vec::new();
            let mut again = Vec::new();
            if answer.get("errors") == Some(&Value::Bool(true)) {
                // An answer with errors names each document's result: one that does not
                // cannot say which documents were written, and none is taken as written.
                let items = answer.get("items").and_then(Value::as_array);
                if items.map_or(0, Vec::len) != documents.len() {
                    return Err(invalid(format!(
                        "{label}: the bulk answer reports errors but has results for {} of the \
                         {} documents sent",
                        items.map_or(0, Vec::len),
                        documents.len()
                    )));
                }
                for (position, item) in items.into_iter().flatten().enumerate() {
                    let document = documents[position];
                    let Some(result) = item.as_object().and_then(|o| o.values().next()) else {
                        refused.push((document, format!("an unreadable result: {item}")));
                        continue;
                    };
                    let status = result.get("status").and_then(Value::as_u64).unwrap_or(0);
                    // A result with an error and no status is refused, not written.
                    let failed = status >= 300 || (status == 0 && result.get("error").is_some());
                    if status == 429 && attempt < self.bulk.max_retries {
                        again.push(document);
                    } else if failed {
                        refused.push((
                            document,
                            format!(
                                "{} ({status}): {}",
                                result
                                    .get("_index")
                                    .and_then(Value::as_str)
                                    .unwrap_or_default(),
                                result
                                    .get("error")
                                    .map(Value::to_string)
                                    .unwrap_or_default()
                            ),
                        ));
                    }
                }
            }
            refused_for_good.extend(refused);
            if again.is_empty() {
                return Ok(refused_for_good);
            }
            // streaming_bulk: those refused with 429 go again after a pause that doubles.
            attempt += 1;
            tokio::time::sleep(self.bulk.backoff(attempt)).await;
            documents = again;
        }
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
            let _ = write!(out, "%{byte:02X}");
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
        .map_or(0, |d| d.as_secs().cast_signed() / 86_400);
    // Howard Hinnant's civil_from_days.
    let z = days + 719_468;
    let era = z.div_euclid(146_097);
    let doe = z - era * 146_097;
    let yoe = (doe - doe / 1460 + doe / 36_524 - doe / 146_096) / 365;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let day = u32::try_from((doy - (153 * mp + 2) / 5 + 1).max(0)).unwrap_or(u32::MAX);
    let month = u32::try_from((if mp < 10 { mp + 3 } else { mp - 9 }).max(0)).unwrap_or(u32::MAX);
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
        // Each document's action and source lines.
        let mut pairs: Vec<Vec<u8>> = Vec::with_capacity(records.len());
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
            let mut pair = action.to_string().into_bytes();
            pair.push(b'\n');
            let document = if op_type == "update" {
                format!("{{\"doc\": {}}}", source.dumps())
            } else {
                source.dumps()
            };
            pair.extend_from_slice(document.as_bytes());
            pair.push(b'\n');
            pairs.push(pair);
        }
        for index in &indices {
            self.create_index(index)?;
        }
        let sizes: Vec<usize> = pairs.iter().map(Vec::len).collect();
        let batches = requests(&sizes, self.chunk_size, self.bulk.max_chunk_bytes);
        // parallel_bulk: `thread_count` requests in flight; bulk: one at a time.
        let in_flight = self.bulk.parallel.unwrap_or(1);
        let pairs = &pairs;
        let this = &*self;
        let mut refused: Vec<(usize, String)> = Vec::new();
        self.handle.block_on(async {
            for window in batches.chunks(in_flight) {
                let sent = futures_util::future::join_all(
                    window
                        .iter()
                        .map(|documents| this.bulk_request(pairs, documents.clone(), identified)),
                )
                .await;
                for result in sent {
                    refused.extend(result?);
                }
            }
            Ok::<_, SingerError>(())
        })?;
        refused.sort_by_key(|(document, _)| *document);
        let refused: Vec<String> = refused.into_iter().map(|(_, text)| text).collect();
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

/// The `JSONPath` forms `jsonpath_ng.parse` reads (the Python programs' parser): an optional
/// `$`, names after dots (`a.b`, `$.a.b`, `'a b'`, `['a']`), `[n]`, slices (`[1:]`,
/// `[::2]`, `[*]`), `*` (a dict's values) and recursive descent (`$..id`, `a..b`). As
/// `jsonpath_ng`: a slice of a value that is not a list slices a list of the value (so `[*]`
/// of a dict is the dict, and of null nothing), and `..` applies the
/// next step at the value and at every value under it, in order. Filters (`[?(...)]`, which
/// `jsonpath_ng.parse` refused too) and `..` before a bracket (which it failed on) are
/// refused by name.
#[derive(Debug, Clone)]
pub struct Path {
    text: String,
    steps: Vec<Step>,
}

#[derive(Debug, Clone, PartialEq)]
enum Step {
    Name(String),
    Index(i64),
    /// `[start:end:step]`; `[*]` is the whole slice.
    Slice(Option<i64>, Option<i64>, Option<i64>),
    /// `*`: a dict's values.
    Values,
    /// `..` and a step.
    Descend(Box<Step>),
}

impl Path {
    pub fn parse(text: &str) -> Result<Path, String> {
        let refuse = |what: &str| {
            Err(format!(
                "{text:?}: {what} is not read; use names, [n], slices, * and .."
            ))
        };
        if text.contains("[?") || text.contains('(') {
            return refuse("a filter");
        }
        let chars: Vec<char> = text.trim().chars().collect();
        let mut at = 0;
        if chars.first() == Some(&'$') {
            at = 1;
        }
        let mut steps = Vec::new();
        let mut descend = false;
        let push = |steps: &mut Vec<Step>, descend: &mut bool, step: Step| {
            steps.push(if *descend {
                Step::Descend(Box::new(step))
            } else {
                step
            });
            *descend = false;
        };
        while at < chars.len() {
            match chars[at] {
                '.' if chars.get(at + 1) == Some(&'.') => {
                    if descend {
                        return refuse("...");
                    }
                    descend = true;
                    at += 2;
                }
                '.' => at += 1,
                '[' => {
                    if descend {
                        return refuse("a bracket after ..");
                    }
                    let end = chars[at..]
                        .iter()
                        .position(|&c| c == ']')
                        .map(|p| at + p)
                        .ok_or_else(|| format!("{text:?}: [ without ]"))?;
                    let inside: String = chars[at + 1..end].iter().collect();
                    let inside = inside.trim();
                    if inside == "*" {
                        steps.push(Step::Slice(None, None, None));
                    } else if let Ok(n) = inside.parse::<i64>() {
                        steps.push(Step::Index(n));
                    } else if inside.contains(':') {
                        let parts: Vec<&str> = inside.split(':').map(str::trim).collect();
                        if parts.len() > 3 {
                            return refuse(&format!("[{inside}]"));
                        }
                        let mut numbers = Vec::with_capacity(3);
                        for part in &parts {
                            numbers.push(if part.is_empty() {
                                None
                            } else {
                                match part.parse::<i64>() {
                                    Ok(n) => Some(n),
                                    Err(_) => return refuse(&format!("[{inside}]")),
                                }
                            });
                        }
                        numbers.resize(3, None);
                        if numbers[2] == Some(0) {
                            return refuse("a slice step of 0");
                        }
                        steps.push(Step::Slice(numbers[0], numbers[1], numbers[2]));
                    } else if inside.len() >= 2
                        && ((inside.starts_with('\'') && inside.ends_with('\''))
                            || (inside.starts_with('"') && inside.ends_with('"')))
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
                    let name: String = chars[at + 1..end].iter().collect();
                    push(&mut steps, &mut descend, Step::Name(name));
                    at = end + 1;
                }
                '*' => {
                    push(&mut steps, &mut descend, Step::Values);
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
                    push(&mut steps, &mut descend, Step::Name(name.to_string()));
                }
            }
        }
        if descend {
            return refuse(".. at the end");
        }
        if steps.is_empty() {
            return Err(format!("{text:?} names nothing"));
        }
        Ok(Path {
            text: text.to_string(),
            steps,
        })
    }

    /// The values the path reaches in `value`, in `jsonpath_ng`'s order.
    pub fn find<'a>(&self, value: &'a PyValue) -> Vec<&'a PyValue> {
        let mut current = vec![value];
        for step in &self.steps {
            let mut next = Vec::new();
            for value in current {
                apply(step, value, &mut next);
            }
            current = next;
        }
        current
    }
}

/// Python's `items[start:end:step]`.
fn sliced<'a>(
    items: &[&'a PyValue],
    start: Option<i64>,
    end: Option<i64>,
    step: Option<i64>,
) -> Vec<&'a PyValue> {
    let n = i64::try_from(items.len()).unwrap_or(i64::MAX);
    let step = step.unwrap_or(1);
    let bound = |x: i64, low: i64, high: i64| {
        let x = if x < 0 { x + n } else { x };
        x.clamp(low, high)
    };
    let mut out = Vec::new();
    if step > 0 {
        let mut i = start.map_or(0, |s| bound(s, 0, n));
        let stop = end.map_or(n, |e| bound(e, 0, n));
        while i < stop {
            out.push(items[usize::try_from(i).unwrap_or(0)]);
            i += step;
        }
    } else {
        let mut i = start.map_or(n - 1, |s| bound(s, -1, n - 1));
        let stop = end.map_or(-1, |e| bound(e, -1, n - 1));
        while i > stop {
            out.push(items[usize::try_from(i).unwrap_or(0)]);
            i += step;
        }
    }
    out
}

fn apply<'a>(step: &Step, value: &'a PyValue, out: &mut Vec<&'a PyValue>) {
    match step {
        Step::Name(name) => {
            if let PyValue::Dict(_) = value {
                out.extend(value.get(name));
            }
        }
        Step::Index(i) => {
            if let PyValue::List(items) = value {
                let at = if *i < 0 {
                    i64::try_from(items.len()).unwrap_or(i64::MAX) + i
                } else {
                    *i
                };
                if let Some(item) = usize::try_from(at).ok().and_then(|at| items.get(at)) {
                    out.push(item);
                }
            }
        }
        Step::Slice(start, end, every) => {
            let items: Vec<&PyValue> = match value {
                // jsonpath_ng: None slices to nothing, any other value that is not a list
                // as a list of itself.
                PyValue::Null => return,
                PyValue::List(items) => items.iter().collect(),
                other => vec![other],
            };
            out.extend(sliced(&items, *start, *end, *every));
        }
        Step::Values => {
            if let PyValue::Dict(pairs) = value {
                out.extend(pairs.iter().map(|(_, v)| v));
            }
        }
        Step::Descend(inner) => {
            apply(inner, value, out);
            match value {
                PyValue::List(items) => {
                    for item in items {
                        apply(step, item, out);
                    }
                }
                PyValue::Dict(pairs) => {
                    for (_, item) in pairs {
                        apply(step, item, out);
                    }
                }
                _ => {}
            }
        }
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
        for refused in ["tags[?(@ == 'x')]", "$..[0]", "a..", "tags[::0]", ""] {
            assert!(Path::parse(refused).is_err(), "{refused}");
        }
    }

    #[test]
    fn descent_and_slices_find_what_jsonpath_ng_finds() {
        // Each case's values as jsonpath_ng 1.9.1's parse(path).find(record) gave them
        // (SINGER_GAPS A7).
        let record = PyValue::parse(
            r#"{"region": "eu", "meta": {"kind": "k1", "a b": 2, "inner": {"kind": "k2"}},
                "tags": ["t0", "x", {"kind": "k3"}], "n": 5, "zero": 0, "empty": {}}"#,
        )
        .unwrap();
        let meta = r#"{"kind": "k1", "a b": 2, "inner": {"kind": "k2"}}"#;
        let tags = r#"["t0", "x", {"kind": "k3"}]"#;
        for (path, want) in [
            ("$..kind", r#"["k1", "k2", "k3"]"#.to_string()),
            ("meta..kind", r#"["k1", "k2"]"#.into()),
            ("$..inner.kind", r#"["k2"]"#.into()),
            ("tags[0:2]", r#"["t0", "x"]"#.into()),
            ("tags[1:]", r#"["x", {"kind": "k3"}]"#.into()),
            ("tags[:1]", r#"["t0"]"#.into()),
            ("tags[::2]", r#"["t0", {"kind": "k3"}]"#.into()),
            ("tags[-1:]", r#"[{"kind": "k3"}]"#.into()),
            ("tags[::-1]", r#"[{"kind": "k3"}, "x", "t0"]"#.into()),
            ("n[0:1]", "[5]".into()),
            ("region[*]", r#"["eu"]"#.into()),
            ("meta[*]", format!("[{meta}]")),
            ("meta.*", r#"["k1", 2, {"kind": "k2"}]"#.into()),
            ("$.*", format!(r#"["eu", {meta}, {tags}, 5, 0, {{}}]"#)),
            ("$..n", "[5]".into()),
            ("meta..'a b'", "[2]".into()),
            ("tags[5:]", "[]".into()),
            ("n[*]", "[5]".into()),
            ("zero[*]", "[0]".into()),
            ("empty[*]", "[{}]".into()),
            (
                "$..*",
                format!(
                    r#"["eu", {meta}, {tags}, 5, 0, {{}}, "k1", 2, {{"kind": "k2"}}, "k2", "k3"]"#
                ),
            ),
            ("tags[0:2].kind", "[]".into()),
        ] {
            let found: Vec<PyValue> = Path::parse(path)
                .unwrap()
                .find(&record)
                .into_iter()
                .cloned()
                .collect();
            assert_eq!(PyValue::List(found).dumps(), want, "{path}");
        }
    }

    #[test]
    fn bulk_kwargs_are_elasticsearch_pys_and_requests_split_as_it_splits() {
        let read = |text: &str| BulkSettings::read(Some(&PyValue::parse(text).unwrap()), "ES");
        let (settings, notices) = read(
            r#"{"max_chunk_bytes": 1000, "max_retries": 3, "initial_backoff": 0.5,
                "max_backoff": 1, "use_parallel": true, "thread_count": 8, "queue_size": 2,
                "chunk_size": 10, "refresh": "wait_for"}"#,
        )
        .unwrap();
        assert_eq!(
            settings,
            BulkSettings {
                max_chunk_bytes: 1000,
                max_retries: 3,
                initial_backoff: 0.5,
                max_backoff: 1.0,
                parallel: Some(8),
            }
        );
        assert_eq!(notices.len(), 1);
        assert!(notices[0].contains("bulk_kwargs.refresh is not read"));
        assert_eq!(read("{}").unwrap().0, BulkSettings::default());
        assert!(read(r#"{"max_retries": -1}"#).is_err());
        assert_eq!(settings.backoff(1), Duration::from_millis(500));
        assert_eq!(settings.backoff(5), Duration::from_secs(1));
        // At most `chunk` documents and `max_bytes` bytes; a larger document goes alone.
        assert_eq!(
            requests(&[4, 4, 4, 4, 4], 2, 100),
            [vec![0, 1], vec![2, 3], vec![4]]
        );
        assert_eq!(requests(&[4, 4, 4], 10, 8), [vec![0, 1], vec![2]]);
        assert_eq!(requests(&[20, 1, 1], 10, 8), [vec![0], vec![1, 2]]);
        assert!(requests(&[], 10, 8).is_empty());
    }

    /// A cluster on a local port: indices are made, and each bulk request's answer is the
    /// next of `answers` (a status per document). The bulk bodies it was sent.
    fn fake_cluster(
        answers: Vec<Vec<u16>>,
    ) -> (u16, std::sync::Arc<std::sync::Mutex<Vec<String>>>) {
        use std::io::{BufRead, BufReader, Read, Write};

        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let port = listener.local_addr().unwrap().port();
        let bodies = std::sync::Arc::new(std::sync::Mutex::new(Vec::new()));
        let seen = bodies.clone();
        let answers = std::sync::Arc::new(std::sync::Mutex::new(answers.into_iter()));
        std::thread::spawn(move || {
            for stream in listener.incoming() {
                let Ok(stream) = stream else { return };
                let (seen, answers) = (seen.clone(), answers.clone());
                std::thread::spawn(move || {
                    let mut reader = BufReader::new(stream.try_clone().unwrap());
                    let mut writer = stream;
                    loop {
                        let mut first = String::new();
                        if reader.read_line(&mut first).unwrap_or(0) == 0 {
                            return;
                        }
                        let mut length = 0usize;
                        loop {
                            let mut header = String::new();
                            reader.read_line(&mut header).unwrap();
                            if header.trim().is_empty() {
                                break;
                            }
                            if let Some((name, value)) = header.split_once(':')
                                && name.eq_ignore_ascii_case("content-length")
                            {
                                length = value.trim().parse().unwrap();
                            }
                        }
                        let mut body = vec![0; length];
                        reader.read_exact(&mut body).unwrap();
                        let answer = if first.starts_with("POST /_bulk") {
                            let body = String::from_utf8(body).unwrap();
                            seen.lock().unwrap().push(body);
                            let statuses = answers.lock().unwrap().next().unwrap();
                            let items: Vec<String> = statuses
                                .iter()
                                .map(|status| match status {
                                    // 0: a result with an error and no status.
                                    0 => r#"{"index": {"_index": "items", "error": {"type": "x"}}}"#
                                        .to_string(),
                                    _ => format!(
                                        r#"{{"index": {{"_index": "items", "status": {status}, "error": {}}}}}"#,
                                        if *status >= 300 { r#"{"type": "es_rejected_execution_exception"}"# } else { "null" }
                                    ),
                                })
                                .collect();
                            format!(
                                r#"{{"errors": {}, "items": [{}]}}"#,
                                statuses.iter().any(|s| *s >= 300 || *s == 0),
                                items.join(", ")
                            )
                        } else {
                            r#"{"acknowledged": true}"#.to_string()
                        };
                        write!(
                            writer,
                            "HTTP/1.1 200 OK\r\ncontent-type: application/json\r\ncontent-length: {}\r\n\r\n{answer}",
                            answer.len()
                        )
                        .unwrap();
                    }
                });
            }
        });
        (port, bodies)
    }

    struct Logs(Vec<String>);

    impl mage_singer::destination::Output for Logs {
        fn log(&mut self, _: &str, message: &str, _: PyValue) {
            self.0.push(message.to_string());
        }

        fn state(&mut self, _: &PyValue) -> Result<(), SingerError> {
            Ok(())
        }
    }

    /// Three records through the destination as the service runs it.
    fn write_three(port: u16, bulk: &str) -> (Result<(), SingerError>, Vec<String>) {
        // As the service's: Handle::block_on drives no I/O on a current-thread runtime.
        let runtime = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .enable_all()
            .build()
            .unwrap();
        let config = PyValue::parse(&format!(
            r#"{{"host": "127.0.0.1", "port": {port}, "table": "items", "bulk_kwargs": {bulk}}}"#
        ))
        .unwrap();
        let mut writer =
            SingerSearch::connect(runtime.handle().clone(), Flavor::Elasticsearch, &config)
                .unwrap();
        let options = mage_singer::sdk::SdkOptions {
            table_name: None,
            record_metadata: false,
            max_size: writer.chunk_size(),
            names: mage_singer::sdk::SdkNames::AsSent,
            coerce: false,
            validate: true,
            versions: false,
            retry: mage_singer::RetryPolicy::from_env(),
            sleep: Box::new(std::thread::sleep),
        };
        let input = [
            r#"{"type": "SCHEMA", "stream": "items", "schema": {"properties": {"id": {"type": "integer"}}}, "key_properties": ["id"]}"#,
            r#"{"type": "RECORD", "stream": "items", "record": {"id": 1}}"#,
            r#"{"type": "RECORD", "stream": "items", "record": {"id": 2}}"#,
            r#"{"type": "RECORD", "stream": "items", "record": {"id": 3}}"#,
        ]
        .join("\n");
        let mut logs = Logs(Vec::new());
        let result = mage_singer::sdk::SdkRun::new(options, &mut writer, &mut logs)
            .run(std::io::Cursor::new(input));
        (result, logs.0)
    }

    #[test]
    fn documents_refused_with_429_are_sent_again_after_a_pause() {
        // streaming_bulk's max_retries: the second document is refused, then taken.
        let (port, bodies) = fake_cluster(vec![vec![201, 429, 201], vec![201]]);
        let (result, _) = write_three(port, r#"{"max_retries": 2, "initial_backoff": 0.01}"#);
        result.unwrap();
        let bodies = bodies.lock().unwrap();
        assert_eq!(bodies.len(), 2);
        assert_eq!(bodies[1].lines().count(), 2);
        assert!(bodies[1].contains(r#"{"id": 2}"#), "{}", bodies[1]);
        // Without retries (elasticsearch-py's default) a 429 is a failed document.
        let (port, _) = fake_cluster(vec![vec![201, 429, 201]]);
        let (result, _) = write_three(port, "{}");
        let error = result.unwrap_err().to_string();
        assert!(error.contains("1 document(s) failed to index") && error.contains("(429)"));
    }

    #[test]
    fn an_answer_without_each_documents_result_is_not_taken_as_written() {
        // Errors, and results for two of the three documents: which were written is unknown.
        let (port, _) = fake_cluster(vec![vec![201, 500]]);
        let (result, _) = write_three(port, "{}");
        let error = result.unwrap_err().to_string();
        assert!(
            error.contains("results for 2 of the 3 documents"),
            "{error}"
        );
        // A result with an error and no status is a failed document.
        let (port, _) = fake_cluster(vec![vec![201, 0, 201]]);
        let (result, _) = write_three(port, "{}");
        let error = result.unwrap_err().to_string();
        assert!(error.contains("1 document(s) failed to index"), "{error}");
    }

    #[test]
    fn max_chunk_bytes_and_use_parallel_split_the_requests() {
        let (port, bodies) = fake_cluster(vec![vec![201]; 3]);
        let (result, _) = write_three(port, r#"{"max_chunk_bytes": 1}"#);
        result.unwrap();
        assert_eq!(bodies.lock().unwrap().len(), 3);
        // parallel_bulk: chunks of chunk_size, thread_count of them at once.
        let (port, bodies) = fake_cluster(vec![vec![201], vec![201], vec![201]]);
        let (result, logs) = write_three(
            port,
            r#"{"use_parallel": true, "thread_count": 3, "chunk_size": 1, "queue_size": 4}"#,
        );
        result.unwrap();
        let mut sent = bodies.lock().unwrap().clone();
        sent.sort();
        assert_eq!(sent.len(), 3);
        assert!(sent[0].contains(r#"{"id": 1}"#) && sent[2].contains(r#"{"id": 3}"#));
        assert!(!logs.iter().any(|l| l.contains("is not read")));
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
