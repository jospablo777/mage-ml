//! The Amazon DynamoDB Singer source (ADR-0050): what `sources/dynamodb` read, through the
//! engine's source driver ([`mage_singer::source`]).
//!
//! Settings: `aws_region` (us-west-2 by default), `aws_access_key_id` and
//! `aws_secret_access_key` (and `aws_session_token`), or `role_arn` (and
//! `role_session_name`) assumed with the environment's credentials, else the environment's
//! credentials; `aws_endpoint` (else `AWS_ENDPOINT_URL_DYNAMODB` or `AWS_ENDPOINT_URL`) for
//! DynamoDB Local or a VPC endpoint; `discover_sample_size` (1,000 items; 0 reads every
//! item).
//!
//! A stream per table, FULL_TABLE, keyed by the table's key. Discovery types the attributes
//! of the table's attribute definitions as the Python source did (the key's not null), then
//! the attributes of the first `discover_sample_size` items, each allowing null: text,
//! number, boolean, array (sets and lists), object (maps). A sync scans the table, the next
//! page asked for while one is written; a read cut short continues from the last page whose
//! rows were written. Values as [`crate::values`] reads them.
//!
//! Different on purpose: records hold the values, not DynamoDB's typed wire form (I-749);
//! the attributes outside the key are discovered and read (the Python source's schema held
//! the key only, so it dropped them, I-750); scans read 1 MB pages (Python asked for 100
//! items at a time); `aws_endpoint` and the environment's credentials work (Python had
//! neither); the connection test lists a table (Python's DescribeEndpoints fails on
//! DynamoDB Local and VPC endpoints); `--discover` without streams discovers every table
//! (Python's catalog was empty); a binary key is typed as text (its base64), where Python
//! wrote the type `binary`, which JSON schema has not.

use std::sync::{Arc, Mutex};
use std::time::Duration;

use mage_aws::{CallError, Credentials, JsonApi, Protocol};
use mage_singer::source::{Counts, Log, RowLines, SourceSession, StreamPlan};
use mage_singer::{PyValue, SingerError};
use tokio::runtime::Handle;
use tokio::task::JoinHandle;

use crate::values;

const PROTOCOL: Protocol = Protocol {
    name: "DynamoDB",
    signing_name: "dynamodb",
    target: "DynamoDB_20120810",
    json_version: "1.0",
    retryable: &[
        "ProvisionedThroughputExceededException",
        "ThrottlingException",
        "RequestLimitExceeded",
        "LimitExceededException",
        "TransactionInProgressException",
        "ExpiredTokenException",
        "InternalServerError",
        "InternalFailure",
        "ServiceUnavailable",
    ],
};
/// DynamoDB Streams: the changes of a table (LOG_BASED streams).
const STREAMS_PROTOCOL: Protocol = Protocol {
    name: "DynamoDB Streams",
    signing_name: "dynamodb",
    target: "DynamoDBStreams_20120810",
    json_version: "1.0",
    retryable: &[
        "LimitExceededException",
        "ThrottlingException",
        "ProvisionedThroughputExceededException",
        "ExpiredTokenException",
        "InternalServerError",
        "InternalFailure",
        "ServiceUnavailable",
    ],
};
/// Tries per call, as the Python source configured botocore (standard mode).
const ATTEMPTS: u32 = 10;
const TIMEOUT: Duration = Duration::from_secs(60);
/// Items discovery types the attributes from, by default.
const DISCOVER_SAMPLE: u64 = 1000;
/// Items of `--load_sample_data`, as the Python source's first page.
const SAMPLE_ROWS: u64 = 100;
const DEFAULT_REGION: &str = "us-west-2";
/// tap-dynamodb's `use_local_dynamo`: DynamoDB Local on its default port.
const LOCAL_DYNAMO: &str = "http://localhost:8000";

fn invalid(message: impl Into<String>) -> SingerError {
    SingerError::Invalid(message.into())
}

fn text(config: &PyValue, key: &str) -> Option<String> {
    config
        .get(key)
        .filter(|v| !v.is_null())
        .and_then(PyValue::py_str)
        .filter(|v| !v.trim().is_empty())
}

fn str_(text: &str) -> PyValue {
    PyValue::Str(text.into())
}

fn call_error(error: CallError) -> SingerError {
    if error.retryable {
        SingerError::Retryable(error.message)
    } else {
        SingerError::Invalid(error.message)
    }
}

/// Calls tried again since the log last told of them: a throttled scan waits without a
/// line otherwise, and a slow sync has no cause in its log.
#[derive(Default)]
struct Retried {
    calls: u64,
    waited: Duration,
    last: String,
}

/// One call, tried again on throttling and the service's failures with a growing wait;
/// the answer's text.
async fn call_text(
    api: Arc<JsonApi>,
    attempts: u32,
    retried: Arc<Mutex<Retried>>,
    action: &'static str,
    body: String,
) -> Result<String, SingerError> {
    let mut attempt = 1;
    loop {
        match api.call(action, body.clone().into_bytes()).await {
            Ok(bytes) => {
                return String::from_utf8(bytes.to_vec())
                    .map_err(|e| invalid(format!("DynamoDB {action}: the answer: {e}")));
            }
            Err(error) if error.retryable && attempt < attempts => {
                let wait = Duration::from_millis(50 << attempt.min(9)).min(Duration::from_secs(20));
                if let Ok(mut retried) = retried.lock() {
                    retried.calls += 1;
                    retried.waited += wait;
                    retried.last = format!("{action}: {}", error.message);
                }
                tokio::time::sleep(wait).await;
                attempt += 1;
            }
            Err(error) => return Err(call_error(error)),
        }
    }
}

/// A scanned page as its text: each item read when it is written, so memory holds the
/// page's text, not a tree of its values (a 1 MB page is about 3 MB of typed JSON).
#[derive(serde::Deserialize)]
struct Page<'a> {
    #[serde(borrow, rename = "Items", default)]
    items: Vec<&'a serde_json::value::RawValue>,
    #[serde(borrow, rename = "LastEvaluatedKey", default)]
    last: Option<&'a serde_json::value::RawValue>,
}

/// A Scan's request: from `start`, at most `limit` items, the `columns` only.
fn scan_body(
    table: &str,
    start: Option<&PyValue>,
    limit: Option<u64>,
    columns: Option<&[String]>,
) -> PyValue {
    let mut body = vec![("TableName".to_string(), str_(table))];
    if let Some(start) = start {
        body.push(("ExclusiveStartKey".into(), start.clone()));
    }
    if let Some(limit) = limit {
        body.push(("Limit".into(), PyValue::Int(limit.to_string())));
    }
    if let Some(columns) = columns.filter(|c| !c.is_empty()) {
        // Names by placeholder: any attribute name, reserved words too.
        let names: Vec<String> = (0..columns.len()).map(|i| format!("#c{i}")).collect();
        body.push(("ProjectionExpression".into(), str_(&names.join(", "))));
        body.push((
            "ExpressionAttributeNames".into(),
            PyValue::Dict(
                names
                    .into_iter()
                    .zip(columns)
                    .map(|(name, column)| (name, str_(column)))
                    .collect(),
            ),
        ));
    }
    PyValue::Dict(body)
}

/// A page's items and the key to read the next page from (none on the last page).
fn page_of(answer: &PyValue) -> (&[PyValue], Option<PyValue>) {
    let items = answer
        .get("Items")
        .and_then(PyValue::as_list)
        .unwrap_or_default();
    let next = answer
        .get("LastEvaluatedKey")
        .filter(|k| k.truthy())
        .cloned();
    (items, next)
}

pub struct DynamoSource {
    handle: Handle,
    api: Arc<JsonApi>,
    /// DynamoDB Streams, for LOG_BASED streams.
    streams: Arc<JsonApi>,
    sample_size: u64,
    /// Tries per call.
    attempts: u32,
    /// How a read cut short is tried again.
    retry: mage_singer::RetryPolicy,
    retried: Arc<Mutex<Retried>>,
}

impl DynamoSource {
    pub fn connect(handle: Handle, config: &PyValue) -> Result<DynamoSource, SingerError> {
        // singer-io tap-dynamodb's names (SINGER_GAPS E3).
        let mut config = mage_singer::aws_names::tap_aws_config(config);
        if text(&config, "aws_endpoint").is_none()
            && matches!(config.get("use_local_dynamo"), Some(PyValue::Bool(true)))
        {
            config.set("aws_endpoint", PyValue::Str(LOCAL_DYNAMO.into()));
        }
        let config = &config;
        let region = text(config, "aws_region").unwrap_or_else(|| DEFAULT_REGION.into());
        let endpoint = mage_aws::endpoint(text(config, "aws_endpoint"), "DYNAMODB");
        let credentials = match (
            text(config, "aws_access_key_id"),
            text(config, "aws_secret_access_key"),
            text(config, "role_arn"),
        ) {
            (Some(key_id), Some(secret_key), _) => Credentials::Keys {
                key_id,
                secret_key,
                token: text(config, "aws_session_token"),
            },
            (None, None, Some(arn)) => Credentials::Role {
                arn,
                session_name: text(config, "role_session_name")
                    .unwrap_or_else(|| "mage-data-integration".into()),
                external_id: mage_singer::aws_names::external_id(config),
            },
            (Some(_), None, _) | (None, Some(_), _) => {
                return Err(invalid(
                    "The DynamoDB source needs both aws_access_key_id and \
                     aws_secret_access_key, or neither.",
                ));
            }
            (None, None, None) => Credentials::Environment,
        };
        let provider = {
            let _entered = handle.enter();
            mage_aws::provider(credentials, &region).map_err(invalid)?
        };
        let timeout = mage_singer::aws_names::request_timeout(config).unwrap_or(TIMEOUT);
        // DynamoDB Local and most endpoints serve both APIs; AWS has a host for streams.
        let streams_endpoint = mage_aws::endpoint(text(config, "aws_endpoint"), "DYNAMODB_STREAMS")
            .or_else(|| endpoint.clone())
            .unwrap_or_else(|| format!("https://streams.dynamodb.{region}.amazonaws.com"));
        let streams = JsonApi::new(
            STREAMS_PROTOCOL,
            Some(streams_endpoint),
            &region,
            provider.clone(),
            timeout,
        )
        .map_err(invalid)?;
        let api = JsonApi::new(PROTOCOL, endpoint, &region, provider, timeout).map_err(invalid)?;
        let sample_size = text(config, "discover_sample_size")
            .and_then(|s| s.trim().parse::<u64>().ok())
            .unwrap_or(DISCOVER_SAMPLE);
        Ok(DynamoSource {
            handle,
            api: Arc::new(api),
            streams: Arc::new(streams),
            sample_size,
            attempts: ATTEMPTS,
            retry: mage_singer::RetryPolicy::from_env(),
            retried: Arc::default(),
        })
    }

    /// Other tries per call and retries of a read (tests).
    pub fn with_retries(mut self, attempts: u32, retry: mage_singer::RetryPolicy) -> DynamoSource {
        self.attempts = attempts.max(1);
        self.retry = retry;
        self
    }

    fn call(&self, action: &'static str, body: &PyValue) -> Result<PyValue, SingerError> {
        let text = self.handle.block_on(call_text(
            self.api.clone(),
            self.attempts,
            self.retried.clone(),
            action,
            body.dumps(),
        ))?;
        PyValue::parse(&text)
    }

    /// A DynamoDB Streams call.
    pub(crate) fn call_streams(
        &self,
        action: &'static str,
        body: &PyValue,
    ) -> Result<PyValue, SingerError> {
        let text = self.handle.block_on(call_text(
            self.streams.clone(),
            self.attempts,
            self.retried.clone(),
            action,
            body.dumps(),
        ))?;
        PyValue::parse(&text)
    }

    fn scan(&self, body: &PyValue) -> JoinHandle<Result<String, SingerError>> {
        self.handle.spawn(call_text(
            self.api.clone(),
            self.attempts,
            self.retried.clone(),
            "Scan",
            body.dumps(),
        ))
    }

    fn wait(&self, scan: JoinHandle<Result<String, SingerError>>) -> Result<String, SingerError> {
        self.handle
            .block_on(scan)
            .map_err(|e| invalid(format!("DynamoDB Scan: {e}")))?
    }

    /// The calls tried again since the last time, as a line for the log.
    pub(crate) fn take_retried(&self) -> Option<String> {
        let mut retried = self.retried.lock().ok()?;
        if retried.calls == 0 {
            return None;
        }
        let taken = std::mem::take(&mut *retried);
        Some(format!(
            "DynamoDB answered {} {} with a retryable error, tried again after {:.1} s of \
             waits in all; the last: {}",
            taken.calls,
            if taken.calls == 1 { "call" } else { "calls" },
            taken.waited.as_secs_f64(),
            taken.last
        ))
    }

    /// `--test_connection`: DynamoDB answers with these credentials.
    pub fn check(&self) -> Result<(), SingerError> {
        self.call(
            "ListTables",
            &PyValue::Dict(vec![("Limit".into(), PyValue::Int("1".into()))]),
        )
        .map(|_| ())
    }

    /// Every table's name, in DynamoDB's order.
    pub fn table_names(&self) -> Result<Vec<String>, SingerError> {
        let mut names = Vec::new();
        let mut after: Option<PyValue> = None;
        loop {
            let mut body = Vec::new();
            if let Some(after) = after.take() {
                body.push(("ExclusiveStartTableName".to_string(), after));
            }
            let answer = self.call("ListTables", &PyValue::Dict(body))?;
            names.extend(
                answer
                    .get("TableNames")
                    .and_then(PyValue::as_list)
                    .unwrap_or_default()
                    .iter()
                    .filter_map(PyValue::as_str)
                    .map(str::to_string),
            );
            match answer.get("LastEvaluatedTableName").filter(|v| v.truthy()) {
                Some(last) => after = Some(last.clone()),
                None => return Ok(names),
            }
        }
    }

    /// `--discover_streams`: each table as `{"stream", "tap_stream_id"}`.
    pub fn stream_names(&self) -> Result<PyValue, SingerError> {
        Ok(PyValue::List(
            self.table_names()?
                .into_iter()
                .map(|name| {
                    PyValue::Dict(vec![
                        ("stream".into(), str_(&name)),
                        ("tap_stream_id".into(), str_(&name)),
                    ])
                })
                .collect(),
        ))
    }

    /// `--discover`: the catalog of `streams` (every table when none is named), and the
    /// tables that could not be described, with why.
    pub fn discover(
        &self,
        streams: Option<&[String]>,
    ) -> Result<(PyValue, Vec<String>), SingerError> {
        let names = match streams.filter(|s| !s.is_empty()) {
            Some(streams) => streams.to_vec(),
            None => self.table_names()?,
        };
        let mut entries = Vec::new();
        let mut skipped = Vec::new();
        for name in names {
            let described = self.call(
                "DescribeTable",
                &PyValue::Dict(vec![("TableName".into(), str_(&name))]),
            );
            let table = match described {
                Ok(answer) => answer.take("Table").unwrap_or(PyValue::Dict(Vec::new())),
                // As the Python source: a table it cannot describe is left out, and said.
                Err(SingerError::Invalid(message)) => {
                    skipped.push(format!(
                        "Table {name} could not be described, skipping: {message}"
                    ));
                    continue;
                }
                Err(error) => return Err(error),
            };
            entries.push(self.catalog_entry(&name, &table)?);
        }
        Ok((
            PyValue::Dict(vec![("streams".into(), PyValue::List(entries))]),
            skipped,
        ))
    }

    fn catalog_entry(&self, name: &str, table: &PyValue) -> Result<PyValue, SingerError> {
        let keys: Vec<String> = table
            .get("KeySchema")
            .and_then(PyValue::as_list)
            .unwrap_or_default()
            .iter()
            .filter_map(|k| k.get("AttributeName").and_then(PyValue::as_str))
            .map(str::to_string)
            .collect();
        let mut columns: Vec<Column> = Vec::new();
        for definition in table
            .get("AttributeDefinitions")
            .and_then(PyValue::as_list)
            .unwrap_or_default()
        {
            let Some(column) = definition.get("AttributeName").and_then(PyValue::as_str) else {
                continue;
            };
            let kind = match definition.get("AttributeType").and_then(PyValue::as_str) {
                Some("N") => "number",
                _ => "string",
            };
            columns.push(Column {
                name: column.to_string(),
                kinds: vec![kind],
                // An index's key may be missing from an item; the table's never is.
                nullable: !keys.iter().any(|k| k == column),
                items: Items::Unseen,
            });
        }
        // The first items' attributes.
        let mut seen = 0u64;
        let mut start: Option<PyValue> = None;
        loop {
            let left = (self.sample_size > 0).then(|| self.sample_size - seen);
            let answer = self.call("Scan", &scan_body(name, start.as_ref(), left, None))?;
            let (items, next) = page_of(&answer);
            for item in items {
                seen += 1;
                for (column, attribute) in item.as_dict().unwrap_or_default() {
                    let at = match columns.iter().position(|c| &c.name == column) {
                        Some(at) => at,
                        None => {
                            columns.push(Column {
                                name: column.clone(),
                                kinds: Vec::new(),
                                nullable: true,
                                items: Items::Unseen,
                            });
                            columns.len() - 1
                        }
                    };
                    columns[at].add(attribute);
                }
            }
            match next {
                Some(key) if self.sample_size == 0 || seen < self.sample_size => start = Some(key),
                _ => break,
            }
        }
        let properties: Vec<(String, PyValue)> = columns
            .iter()
            .map(|c| (c.name.clone(), c.schema()))
            .collect();
        let key_list = PyValue::List(keys.iter().map(|k| str_(k)).collect());
        let mut metadata = vec![PyValue::Dict(vec![
            ("breadcrumb".into(), PyValue::List(Vec::new())),
            (
                "metadata".into(),
                PyValue::Dict(vec![
                    ("table-key-properties".into(), key_list.clone()),
                    ("forced-replication-method".into(), str_("FULL_TABLE")),
                    ("valid-replication-keys".into(), key_list.clone()),
                    ("inclusion".into(), str_("available")),
                    ("schema-name".into(), str_(name)),
                ]),
            ),
        ])];
        for Column { name: column, .. } in &columns {
            let inclusion = if keys.contains(column) {
                "automatic"
            } else {
                "available"
            };
            metadata.push(PyValue::Dict(vec![
                (
                    "breadcrumb".into(),
                    PyValue::List(vec![str_("properties"), str_(column)]),
                ),
                (
                    "metadata".into(),
                    PyValue::Dict(vec![("inclusion".into(), str_(inclusion))]),
                ),
            ]));
        }
        Ok(PyValue::Dict(vec![
            ("tap_stream_id".into(), str_(name)),
            ("database_name".into(), str_("dynamodb")),
            ("replication_method".into(), str_("FULL_TABLE")),
            ("key_properties".into(), key_list),
            (
                "schema".into(),
                PyValue::Dict(vec![
                    ("properties".into(), PyValue::Dict(properties)),
                    ("type".into(), str_("object")),
                ]),
            ),
            ("stream".into(), str_(name)),
            ("metadata".into(), PyValue::List(metadata)),
            ("auto_add_new_fields".into(), PyValue::Bool(false)),
        ]))
    }

    /// `--load_sample_data`: each stream's first items, every attribute of them.
    pub fn sample(&self, streams: &[String]) -> Result<Vec<(String, Vec<PyValue>)>, SingerError> {
        let mut samples = Vec::new();
        for stream in streams {
            let answer = self.call("Scan", &scan_body(stream, None, Some(SAMPLE_ROWS), None))?;
            let (items, _) = page_of(&answer);
            let records = items
                .iter()
                .map(|item| record(stream, item))
                .collect::<Result<Vec<_>, _>>()?;
            samples.push((stream.clone(), records));
        }
        Ok(samples)
    }

    /// Syncs the catalog's selected streams, in the catalog's order. A LOG_BASED stream
    /// scans its table the first time, then reads the table's DynamoDB stream
    /// ([`crate::log_based`]).
    pub fn sync(
        &self,
        catalog: &PyValue,
        state: Option<&PyValue>,
        selected: Option<&[String]>,
        out: &mut dyn std::io::Write,
        log: Log<'_>,
    ) -> Result<Counts, SingerError> {
        let empty = PyValue::Dict(Vec::new());
        let state_value = state.unwrap_or(&empty);
        let entries = catalog
            .get("streams")
            .and_then(PyValue::as_list)
            .unwrap_or_default();
        let mut counts = Counts::new();
        for entry in entries {
            // Calls outside a stream's read (DescribeTable, the stream's shards).
            if let Some(note) = self.take_retried() {
                log("WARNING", &note, PyValue::Dict(Vec::new()));
            }
            let log_based =
                entry.get("replication_method").and_then(PyValue::as_str) == Some("LOG_BASED");
            let mut entry = entry.clone();
            if log_based {
                // The table is read as a scan reads it; the SCHEMA says LOG_BASED.
                entry.set("replication_method", str_("FULL_TABLE"));
            }
            let one = PyValue::Dict(vec![("streams".into(), PyValue::List(vec![entry]))]);
            let mut plans = mage_singer::source::plan(
                &one,
                state,
                &PyValue::Dict(Vec::new()),
                selected,
                &mage_singer::source::SqlDialect::Postgres {
                    schema: String::new(),
                },
                mage_singer::source::Batch::default(),
            )?;
            let Some(plan) = plans.first_mut() else {
                continue;
            };
            // Nothing is queried: the log names no query.
            plan.query.clear();
            // A scan from a page's key reads the same items again: a read cut short
            // continues after its last row.
            plan.total_order = true;
            if !log_based {
                counts.extend(self.scan_streams(&plans, out, log)?);
                continue;
            }
            let id = plan.tap_stream_id.clone();
            let table = self
                .call(
                    "DescribeTable",
                    &PyValue::Dict(vec![("TableName".into(), str_(&id))]),
                )?
                .take("Table")
                .unwrap_or(PyValue::Dict(Vec::new()));
            if crate::log_based::reads_changes(state_value, &id, &table) {
                let written = self.changes(plan, &table, state_value, out, log)?;
                counts.push((id, written));
                continue;
            }
            // Refused before the scan when the table has no stream to read next time.
            self.scanned_check(&id, &table)?;
            plan.schema_line = crate::log_based::schema_line(plan)?;
            counts.extend(self.scan_streams(&plans, out, log)?);
            self.scanned(&id, &table, out)?;
        }
        if let Some(note) = self.take_retried() {
            log("WARNING", &note, PyValue::Dict(Vec::new()));
        }
        Ok(counts)
    }

    fn scan_streams(
        &self,
        plans: &[StreamPlan],
        out: &mut dyn std::io::Write,
        log: Log<'_>,
    ) -> Result<Counts, SingerError> {
        let mut session = Session {
            source: self,
            checkpoints: Vec::new(),
        };
        mage_singer::source::sync(
            plans,
            &mut session,
            out,
            log,
            self.retry,
            &std::thread::sleep,
        )
    }
}

/// The types of a list's or set's items seen in discovery.
#[derive(Debug, Clone, Copy, PartialEq)]
enum Items {
    Unseen,
    One(&'static str),
    Mixed,
}

impl Items {
    fn add(&mut self, kind: &'static str) {
        *self = match *self {
            Items::Unseen => Items::One(kind),
            Items::One(seen) if seen == kind => Items::One(kind),
            _ => Items::Mixed,
        };
    }
}

/// An attribute's schema as discovery builds it.
struct Column {
    name: String,
    /// Its types, in the order first seen.
    kinds: Vec<&'static str>,
    nullable: bool,
    items: Items,
}

impl Column {
    fn add(&mut self, attribute: &PyValue) {
        let kind = values::json_type(attribute);
        // A defined attribute keeps its own type (DynamoDB enforces it).
        if kind != "null" && !self.kinds.contains(&kind) && (self.nullable || self.kinds.is_empty())
        {
            self.kinds.push(kind);
        }
        if kind != "array" {
            return;
        }
        if let Some(item) = values::item_type(attribute) {
            self.items.add(item);
        } else if let Some(list) = attribute.get("L").and_then(PyValue::as_list) {
            for element in list {
                let element = values::json_type(element);
                if element != "null" {
                    self.items.add(element);
                }
            }
        }
    }

    /// Its JSON schema: an array of one item type says it (`JSONB[]` in PostgreSQL for a list
    /// of maps), else arrays are left untyped.
    fn schema(&self) -> PyValue {
        let mut types: Vec<PyValue> = Vec::new();
        if self.nullable {
            types.push(str_("null"));
        }
        if self.kinds.is_empty() {
            // Null in every item read: text, as the destinations take any value.
            types.push(str_("string"));
        }
        types.extend(self.kinds.iter().map(|k| str_(k)));
        let mut schema = vec![("type".to_string(), PyValue::List(types))];
        if let (Items::One(item), true) = (self.items, self.kinds == ["array"]) {
            schema.push((
                "items".into(),
                PyValue::Dict(vec![(
                    "type".into(),
                    PyValue::List(vec![str_("null"), str_(item)]),
                )]),
            ));
        }
        PyValue::Dict(schema)
    }
}

/// An item as a record: every attribute's value, in the item's order.
fn record(stream: &str, item: &PyValue) -> Result<PyValue, SingerError> {
    Ok(PyValue::Dict(
        item.as_dict()
            .unwrap_or_default()
            .iter()
            .map(|(column, attribute)| {
                values::value(attribute)
                    .map(|v| (column.clone(), v))
                    .map_err(|e| invalid(format!("Stream {stream}, attribute {column}: {e}")))
            })
            .collect::<Result<_, _>>()?,
    ))
}

struct Session<'a> {
    source: &'a DynamoSource,
    /// Where each page read began: (stream, rows before it, the key it was read from).
    checkpoints: Vec<(String, u64, Option<PyValue>)>,
}

impl SourceSession for Session<'_> {
    fn open(&mut self) -> Result<(), SingerError> {
        Ok(())
    }

    fn retried(&mut self) -> Option<String> {
        self.source.take_retried()
    }

    fn read(&mut self, stream: &StreamPlan, rows: &mut RowLines<'_>) -> Result<(), SingerError> {
        let source = self.source;
        let id = stream.tap_stream_id.as_str();
        let names = stream.record_columns();
        // A read cut short: from the last page begun before the rows written, past them.
        let done = rows.read();
        let (mut count, mut start) = self
            .checkpoints
            .iter()
            .filter(|(s, before, _)| s == id && *before <= done)
            .max_by_key(|(_, before, _)| *before)
            .map(|(_, before, key)| (*before, key.clone()))
            .unwrap_or((0, None));
        let mut skip = done - count;
        let body = |start: Option<&PyValue>| scan_body(id, start, None, Some(&names));
        let mut next = Some(source.scan(&body(start.as_ref())));
        loop {
            let answer = source.wait(next.take().expect("a page is asked for"))?;
            let page: Page<'_> = serde_json::from_str(&answer)
                .map_err(|e| invalid(format!("DynamoDB Scan of {id}: the answer: {e}")))?;
            let last = match page.last {
                Some(key) => Some(PyValue::parse(key.get())?).filter(PyValue::truthy),
                None => None,
            };
            // The next page is read while this one is written.
            if let Some(key) = &last {
                next = Some(source.scan(&body(Some(key))));
            }
            let items = page.items;
            self.checkpoints
                .push((id.to_string(), count, start.clone()));
            for raw in items {
                count += 1;
                if skip > 0 {
                    skip -= 1;
                    continue;
                }
                let item = PyValue::parse(raw.get())?;
                let mut values = Vec::with_capacity(names.len());
                for name in &names {
                    values.push(match item.get(name) {
                        Some(attribute) => values::value(attribute)
                            .map_err(|e| invalid(format!("Stream {id}, attribute {name}: {e}")))?,
                        None => PyValue::Null,
                    });
                }
                rows.row(values)?;
            }
            match last {
                Some(key) => start = Some(key),
                None => return Ok(()),
            }
        }
    }
}
