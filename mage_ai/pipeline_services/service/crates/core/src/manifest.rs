//! `service.json`: what `mage export service` captured from a Mage project.
//!
//! The manifest is the only input of a pipeline service besides the project files. It is
//! strict: an unknown field is an error, so a manifest from a newer exporter fails loudly
//! instead of losing a setting.

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::path::{Component, Path};

use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};

/// The version the exporter writes. Version 2 adds streams; the service reads 1 and 2, so
/// services exported before keep working (principle 8: read the previous shape).
pub const SCHEMA_VERSION: u32 = 2;
pub const OLDEST_SCHEMA_VERSION: u32 = 1;
pub const MANIFEST_FILE: &str = "service.json";

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
#[serde(deny_unknown_fields)]
pub struct Manifest {
    pub schema_version: u32,
    pub service: ServiceInfo,
    pub pipelines: Vec<Pipeline>,
    /// Environment variables the exported code reads; values are never exported.
    #[serde(default)]
    pub environment: Vec<EnvironmentVariable>,
    /// ML models embedded in the image, from `MLflow`.
    #[serde(default)]
    pub models: Vec<Model>,
    /// Where the service sends alerts, and for what.
    #[serde(default)]
    pub alerts: Option<Alerts>,
    /// Python workers besides the image's own Python, by alias: the interpreter of each
    /// (its virtual environment in the image). A block with `python_worker` runs in it.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub python_workers: BTreeMap<String, String>,
}

/// Alerts a service sends (service.yaml `alerts`). A channel names the environment
/// variable that holds its URL: a webhook URL is a credential, never in the export.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
#[serde(deny_unknown_fields)]
pub struct Alerts {
    #[serde(default = "default_alert_on")]
    pub on: Vec<AlertKind>,
    pub channels: Vec<AlertChannel>,
    /// The same alert (kind and pipeline) again within this time is counted and reported
    /// with the next one.
    #[serde(default)]
    pub cooldown_minutes: Option<u64>,
    /// A run still running after this many minutes is late.
    #[serde(default)]
    pub run_minutes: Option<f64>,
    /// Messages behind the end of a stream's source above which it alerts.
    #[serde(default)]
    pub stream_lag: Option<i64>,
}

fn default_alert_on() -> Vec<AlertKind> {
    vec![
        AlertKind::RunFailed,
        AlertKind::RunLate,
        AlertKind::StreamStopped,
        AlertKind::StreamLag,
        AlertKind::MonitorFailed,
    ]
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq, Hash, PartialOrd, Ord)]
#[serde(rename_all = "snake_case")]
pub enum AlertKind {
    RunFailed,
    RunLate,
    StreamStopped,
    StreamLag,
    MonitorFailed,
    /// A model rollout rolled back or finished (ROLLOUTS.md).
    ModelRollout,
}

impl AlertKind {
    pub fn as_str(self) -> &'static str {
        match self {
            AlertKind::RunFailed => "run_failed",
            AlertKind::RunLate => "run_late",
            AlertKind::StreamStopped => "stream_stopped",
            AlertKind::StreamLag => "stream_lag",
            AlertKind::MonitorFailed => "monitor_failed",
            AlertKind::ModelRollout => "model_rollout",
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
#[serde(deny_unknown_fields)]
pub struct AlertChannel {
    pub kind: ChannelKind,
    /// The environment variable that holds the channel's URL.
    pub url_env: String,
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum ChannelKind {
    Slack,
    Teams,
    GoogleChat,
    Discord,
    /// The alert as JSON, for anything else.
    Webhook,
    /// An email over SMTP: the variable holds smtps://user:password@host:port (or smtp://
    /// with tls=required) with from= and to= (addresses separated by commas) in its query.
    Email,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
#[serde(deny_unknown_fields)]
pub struct Model {
    pub name: String,
    pub uri: String,
    /// Relative to the service directory; holds artifacts/ and mage-model.json.
    pub path: String,
    pub sha256: String,
    #[serde(default)]
    pub version: Option<String>,
    #[serde(default)]
    pub run_id: Option<String>,
    #[serde(default)]
    pub flavors: Vec<String>,
    #[serde(default)]
    pub size_bytes: Option<u64>,
    /// Models scored in the shadow on a sample of the inputs (`shadow_sample`), compared
    /// with this one; under `<path>/challengers/<name>`.
    #[serde(default)]
    pub challengers: Vec<Challenger>,
    #[serde(default)]
    pub shadow_sample: Option<f64>,
    /// A challenger that answers a growing share of keyed rows (ROLLOUTS.md).
    #[serde(default)]
    pub rollout: Option<Rollout>,
    /// How its predictions are audited (models.audit), when they are.
    #[serde(default)]
    pub audit: Option<serde_json::Value>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
#[serde(deny_unknown_fields)]
pub struct Challenger {
    pub name: String,
    pub uri: String,
    #[serde(default)]
    pub version: Option<String>,
    pub sha256: String,
}

/// A model's rollout as the export wrote it: its defaults filled, the hold in seconds.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
#[serde(deny_unknown_fields)]
pub struct Rollout {
    pub challenger: String,
    /// Rising shares of keyed rows the challenger answers, each held while its gates pass.
    pub steps: Vec<f64>,
    pub hold_seconds: f64,
    /// Rows a step needs (served or fallen back) before its gates count.
    pub min_rows: u64,
    #[serde(default)]
    pub gates: RolloutGates,
    /// `auto`: the last step's end promotes; `manual`: it holds (an A/B test).
    pub promote: String,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq)]
#[serde(deny_unknown_fields)]
pub struct RolloutGates {
    #[serde(default)]
    pub max_error_rate: Option<f64>,
    #[serde(default)]
    pub max_latency_ratio: Option<f64>,
    #[serde(default)]
    pub min_agreement: Option<f64>,
    #[serde(default)]
    pub max_mean_diff: Option<f64>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
#[serde(deny_unknown_fields)]
pub struct EnvironmentVariable {
    pub name: String,
    /// Its value is redacted from logs and errors.
    #[serde(default)]
    pub secret: bool,
    /// The code fails without it (`os.environ["X"]`); others are read with a default.
    #[serde(default)]
    pub required: bool,
    /// Where it is read: `io_config.yaml` or block and module files. A variable read here
    /// reaches block processes.
    #[serde(default)]
    pub used_by: Vec<String>,
    /// The stream connectors whose settings read it. Only the engine reads those; a
    /// variable no block reads never reaches block processes.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub connectors: Vec<String>,
    /// Where the service fetches it at start-up when the environment does not set it, as
    /// `MAGE_SERVICE_SECRETS` writes a reference: `ibm:<secret id>#field` for `io_config.yaml`'s
    /// `ibm_secret_var`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub source: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
#[serde(deny_unknown_fields)]
pub struct ServiceInfo {
    pub name: String,
    /// The project directory name; blocks import shared code as `<project>.utils`.
    pub project: String,
    pub exported_at: String,
    pub mage_version: String,
    /// SHA-256 of every exported file, in path order, so a service can say what it runs.
    pub source_sha256: String,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
#[serde(deny_unknown_fields)]
pub struct Pipeline {
    pub uuid: String,
    pub name: String,
    #[serde(default)]
    pub description: Option<String>,
    pub max_concurrent_runs: u32,
    #[serde(default)]
    pub run_timeout_seconds: Option<u64>,
    /// Pipeline variables; secrets stay references such as `{{ env_var('TOKEN') }}`.
    #[serde(default)]
    pub variables: Map<String, Value>,
    /// The declared types of run variables (`variable_types` in metadata.yaml): each API run's
    /// variables are checked and typed with them (`run_variables::check`).
    #[serde(default, skip_serializing_if = "Map::is_empty")]
    pub variable_types: Map<String, Value>,
    pub blocks: Vec<Block>,
    #[serde(default)]
    pub triggers: Vec<Trigger>,
    /// Conditional blocks: Python files whose @condition functions decide whether the
    /// blocks they are attached to run.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub conditionals: Vec<Conditional>,
    /// A streaming pipeline: it reads its source without end and its blocks, transformers,
    /// run on each batch of messages. It has no triggers; the service runs it from start.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub stream: Option<Stream>,
    /// A data integration pipeline: its source's selected streams copied into its
    /// destination, one stream after another, each from the state its last run left.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub integration: Option<Integration>,
}

/// A data integration pipeline's Singer source and destination and the streams it copies.
/// Settings hold secrets as `$parts` environment references, as `io_config` profiles do.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
#[serde(deny_unknown_fields)]
pub struct Integration {
    pub source: SingerConnector,
    pub destination: SingerConnector,
    /// Each selected stream's catalog entry, as MageML's catalog has it (`tap_stream_id`,
    /// `schema`, `metadata`, `replication_method`, `destination_table`, ...).
    pub streams: Vec<Value>,
    /// Python transformer blocks between the source and the destination, in order: each
    /// runs on a stream's lines in the Python worker, as MageML's server runs it.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub transformers: Vec<IntegrationTransformer>,
}

/// A data integration pipeline's transformer block.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
#[serde(deny_unknown_fields)]
pub struct IntegrationTransformer {
    pub uuid: String,
    /// The block's file, from the project's folder.
    pub file: String,
    #[serde(default)]
    pub sha256: Option<String>,
    /// Records of a stream one call of the transformer gets (`records_per_call`).
    #[serde(default = "default_records_per_call")]
    pub per_call: u32,
    #[serde(default)]
    pub configuration: Value,
}

fn default_records_per_call() -> u32 {
    10_000
}

/// A Singer connector as MageML names it (`postgresql`) with its settings.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
#[serde(deny_unknown_fields)]
pub struct SingerConnector {
    pub name: String,
    /// Where the connector runs: the engine (the default) or its Python program.
    #[serde(default)]
    pub runtime: SingerRuntime,
    #[serde(default)]
    pub config: Map<String, Value>,
}

/// The engine's Rust connector, or MageML's earlier Python program (`singer_runtime:
/// python`), which the image then carries.
#[derive(Debug, Clone, Copy, Default, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "lowercase")]
pub enum SingerRuntime {
    #[default]
    Engine,
    Python,
}

impl Integration {
    /// A stream's id: its `tap_stream_id`, else its `stream`.
    pub fn stream_id(stream: &Value) -> Option<&str> {
        stream
            .get("tap_stream_id")
            .or_else(|| stream.get("stream"))
            .and_then(Value::as_str)
    }
}

/// The source, the sinks and the policies of a streaming pipeline. Connector settings
/// hold secrets as `$parts` environment references, as `io_config` profiles do.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
#[serde(deny_unknown_fields)]
pub struct Stream {
    pub source: Connector,
    pub sinks: Vec<Connector>,
    #[serde(default)]
    pub batch: BatchPolicy,
    #[serde(default)]
    pub errors: ErrorPolicy,
    /// Event time and late messages; without it, messages are taken as they come.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub time: Option<EventTime>,
    #[serde(default, skip_serializing_if = "Delivery::is_at_least_once")]
    pub delivery: Delivery,
}

/// What a crash can do to the outputs of a stream.
#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq, Default)]
#[serde(rename_all = "snake_case")]
pub enum Delivery {
    /// A restart writes again what was written after the last acknowledged position.
    #[default]
    AtLeastOnce,
    /// Kafka to Kafka: outputs and positions commit in one transaction, so
    /// `read_committed` consumers see each message's outputs once. Kafka to PostgreSQL: the
    /// rows and the source's positions commit in one PostgreSQL transaction.
    ExactlyOnce,
}

/// Where an exactly-once stream's outputs and positions commit together.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ExactlyOnceTarget {
    /// A Kafka transaction on the source's cluster (`EXACTLY_ONCE_KAFKA.md`).
    Kafka,
    /// A PostgreSQL transaction on the sinks' database (`EXACTLY_ONCE_POSTGRES.md`).
    Postgres,
    /// Commits to one Iceberg table that keep the source's positions (ADR-0042).
    Iceberg,
    /// Commits to one Delta table that keep the source's positions as application
    /// transactions.
    Delta,
}

impl Stream {
    /// What `delivery: exactly_once` commits in: a Kafka source whose sinks, dead letters
    /// included, are all Kafka or all PostgreSQL. Whether they share one cluster or one
    /// database is checked with their settings, when the stream starts.
    pub fn exactly_once_target(&self) -> Result<ExactlyOnceTarget, String> {
        let files = self.source.kind == ConnectorKind::ObjectStorage;
        if self.source.kind != ConnectorKind::Kafka && !files {
            return Err(format!(
                "delivery: exactly_once needs a Kafka or file source; {} is neither.",
                self.source.name
            ));
        }
        let outputs: Vec<&Connector> = self
            .sinks
            .iter()
            .chain(self.errors.dead_letter.iter())
            .collect();
        for (target, kind) in [
            (ExactlyOnceTarget::Kafka, ConnectorKind::Kafka),
            (ExactlyOnceTarget::Postgres, ConnectorKind::Postgres),
        ] {
            if outputs.iter().all(|c| c.kind == kind) {
                if files && target == ExactlyOnceTarget::Kafka {
                    // A Kafka transaction commits a consumer group's offsets, which files
                    // do not have.
                    return Err(
                        "delivery: exactly_once from files writes into PostgreSQL, Iceberg or \
                         Delta, which keep the files' positions with the rows; into Kafka it \
                         is at least once."
                            .into(),
                    );
                }
                return Ok(target);
            }
        }
        for (target, kind, label) in [
            (
                ExactlyOnceTarget::Iceberg,
                ConnectorKind::Iceberg,
                "Iceberg",
            ),
            (ExactlyOnceTarget::Delta, ConnectorKind::Delta, "Delta"),
        ] {
            if outputs.iter().all(|c| c.kind == kind) {
                if outputs.len() == 1 {
                    return Ok(target);
                }
                return Err(format!(
                    "delivery: exactly_once into {label} commits one table with the source's \
                     positions, so the stream has one {label} sink and no dead letters."
                ));
            }
        }
        let names: Vec<String> = outputs
            .iter()
            .map(|c| format!("{} ({})", c.name, c.kind.as_str()))
            .collect();
        Err(format!(
            "delivery: exactly_once needs every sink, dead letters included, to be Kafka (on \
             the source's cluster), every one to be PostgreSQL (on one database), or one \
             Iceberg or Delta sink: the \
             outputs commit in one transaction with the source's positions; this stream \
             writes to {}.",
            names.join(", ")
        ))
    }
}

impl Delivery {
    pub fn is_at_least_once(&self) -> bool {
        *self == Delivery::AtLeastOnce
    }
}

/// Where a message's event time is, how late it may arrive, and what happens to it after.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
#[serde(deny_unknown_fields)]
pub struct EventTime {
    /// The message's field holding the event time (`a.b` for a nested one); without it,
    /// the source's timestamp.
    #[serde(default)]
    pub field: Option<String>,
    #[serde(default)]
    pub format: TimeFormat,
    /// How far behind a partition's latest event time an event may arrive and be on time.
    #[serde(default)]
    pub lateness_ms: u64,
    #[serde(default)]
    pub on_late: LatePolicy,
    /// After how long without a message a partition's event time moves on with the clock,
    /// so its last windows, patterns and timers are not held until its next message.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub idle_ms: Option<u64>,
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq, Default)]
#[serde(rename_all = "snake_case")]
pub enum TimeFormat {
    #[default]
    EpochMs,
    EpochS,
    Rfc3339,
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq, Default)]
#[serde(rename_all = "snake_case")]
pub enum LatePolicy {
    /// Late messages, and messages without an event time, go to the dead-letter sink.
    #[default]
    DeadLetter,
    /// They stay in the stream and are counted.
    Pass,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
#[serde(deny_unknown_fields)]
pub struct Connector {
    /// The source or sink block's uuid in the Mage pipeline.
    pub name: String,
    pub kind: ConnectorKind,
    /// For a sink: the block whose output it writes. Mage streams branch, and sinks attach
    /// after different transformers. A stream without blocks writes the source's messages.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub after: Option<String>,
    #[serde(default)]
    pub config: Map<String, Value>,
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq, Hash)]
#[serde(rename_all = "snake_case")]
pub enum ConnectorKind {
    /// Source: `POST /v1/streams/{pipeline}/messages`. Sink: an HTTP endpoint.
    Http,
    /// Sink: one JSON line per message on the service's output, for development.
    Stdout,
    Kafka,
    /// Sink: a Feast feature server's push endpoint.
    Feast,
    /// Sink: an Amplitude project's Batch Event Upload API, as events or user properties.
    Amplitude,
    Rabbitmq,
    IbmMq,
    /// NATS JetStream: a durable pull consumer, and publishes JetStream acknowledges.
    Nats,
    /// MongoDB: a change stream with saved resume tokens, and a collection.
    Mongodb,
    /// Sink: one object per batch, Parquet or JSON lines, on S3, GCS, Azure Blob or disk.
    ObjectStorage,
    /// Source: changes by logical replication (pgoutput), confirmed in the slot. Sink: a
    /// PostgreSQL table, one transaction per batch.
    Postgres,
    /// Sink: a ClickHouse table, one deduplicated insert per batch.
    Clickhouse,
    /// Source: an Amazon SQS queue, messages deleted after the sinks.
    Sqs,
    /// Google Cloud Pub/Sub: a subscription, acknowledged after the sinks, and a topic.
    Pubsub,
    /// ActiveMQ over STOMP: a queue, acknowledged after the sinks, and persistent sends.
    Activemq,
    /// Sink: Elasticsearch or OpenSearch through the bulk API.
    Search,
    /// Source: InfluxDB 2 points of each time window, the window saved after the sinks.
    /// Sink: InfluxDB 2 as line protocol.
    Influxdb,
    /// Sink: an Apache Iceberg table through a REST catalog, data files appended in commits.
    Iceberg,
    /// Sink: a Delta Lake table (object storage or a folder), data files appended in commits.
    Delta,
    /// Source: changes read from the binary log, the position saved after the sinks. Sink: a
    /// MySQL table, one transaction per batch.
    Mysql,
    /// Source: an Amazon Kinesis data stream's shards, positions saved after the sinks. Sink:
    /// `PutRecords` with refused records sent again.
    Kinesis,
    /// Sink: a SQL Server table by bulk load, one transaction per batch, as the SQL Server
    /// destination writes it.
    Mssql,
    /// Source: a source block written in Python, run in a Python worker. Sink: MageML's own
    /// sink class, run in a Python worker, for targets the engine has no connector for.
    Python,
}

impl ConnectorKind {
    pub fn as_str(self) -> &'static str {
        match self {
            ConnectorKind::Http => "http",
            ConnectorKind::Stdout => "stdout",
            ConnectorKind::Kafka => "kafka",
            ConnectorKind::Feast => "feast",
            ConnectorKind::Amplitude => "amplitude",
            ConnectorKind::Rabbitmq => "rabbitmq",
            ConnectorKind::IbmMq => "ibm_mq",
            ConnectorKind::Nats => "nats",
            ConnectorKind::Mongodb => "mongodb",
            ConnectorKind::ObjectStorage => "object_storage",
            ConnectorKind::Postgres => "postgres",
            ConnectorKind::Clickhouse => "clickhouse",
            ConnectorKind::Sqs => "sqs",
            ConnectorKind::Pubsub => "pubsub",
            ConnectorKind::Activemq => "activemq",
            ConnectorKind::Search => "search",
            ConnectorKind::Influxdb => "influxdb",
            ConnectorKind::Iceberg => "iceberg",
            ConnectorKind::Delta => "delta",
            ConnectorKind::Mysql => "mysql",
            ConnectorKind::Kinesis => "kinesis",
            ConnectorKind::Mssql => "mssql",
            ConnectorKind::Python => "python",
        }
    }

    pub fn can_read(self) -> bool {
        matches!(
            self,
            ConnectorKind::Http
                | ConnectorKind::Kafka
                | ConnectorKind::Rabbitmq
                | ConnectorKind::IbmMq
                | ConnectorKind::Nats
                | ConnectorKind::Mongodb
                | ConnectorKind::Postgres
                | ConnectorKind::Mysql
                | ConnectorKind::Sqs
                | ConnectorKind::Pubsub
                | ConnectorKind::Activemq
                | ConnectorKind::ObjectStorage
                | ConnectorKind::Kinesis
                | ConnectorKind::Influxdb
                | ConnectorKind::Python
        )
    }

    pub fn can_write(self) -> bool {
        matches!(
            self,
            ConnectorKind::Http
                | ConnectorKind::Stdout
                | ConnectorKind::Kafka
                | ConnectorKind::Feast
                | ConnectorKind::Amplitude
                | ConnectorKind::Rabbitmq
                | ConnectorKind::IbmMq
                | ConnectorKind::Nats
                | ConnectorKind::Mongodb
                | ConnectorKind::ObjectStorage
                | ConnectorKind::Postgres
                | ConnectorKind::Clickhouse
                | ConnectorKind::Pubsub
                | ConnectorKind::Activemq
                | ConnectorKind::Search
                | ConnectorKind::Influxdb
                | ConnectorKind::Iceberg
                | ConnectorKind::Delta
                | ConnectorKind::Mysql
                | ConnectorKind::Kinesis
                | ConnectorKind::Mssql
                | ConnectorKind::Python
        )
    }
}

/// How many messages a batch holds before the blocks run on it.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
#[serde(deny_unknown_fields, default)]
pub struct BatchPolicy {
    pub max_records: usize,
    /// A batch with fewer records runs after this long, so a quiet stream has no delay
    /// beyond it.
    pub max_wait_ms: u64,
    /// The source waits when a batch reaches this size, whatever its record count.
    pub max_bytes: usize,
}

impl Default for BatchPolicy {
    fn default() -> Self {
        // Mage's streaming defaults: 100 messages, 500 ms.
        BatchPolicy {
            max_records: 100,
            max_wait_ms: 500,
            max_bytes: 8 * 1024 * 1024,
        }
    }
}

/// What happens to a batch whose blocks or sinks fail.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
#[serde(deny_unknown_fields, default)]
pub struct ErrorPolicy {
    pub retries: u32,
    pub delay_seconds: f64,
    pub max_delay_seconds: f64,
    /// Where the records of a batch go after its last retry. Without one the stream stops
    /// with the error, so no message is dropped quietly.
    pub dead_letter: Option<Connector>,
    /// With a dead-letter sink, the messages in a row the blocks may refuse before the stream
    /// stops: that is the code, or what it calls, and not the messages. 0 for no limit.
    pub stop_after_refused: u64,
}

impl Default for ErrorPolicy {
    fn default() -> Self {
        ErrorPolicy {
            retries: 3,
            delay_seconds: 1.0,
            max_delay_seconds: 30.0,
            dead_letter: None,
            stop_after_refused: 100,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
#[serde(deny_unknown_fields)]
pub struct Conditional {
    pub uuid: String,
    /// Relative to the project directory.
    pub file: String,
    pub sha256: String,
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq, Hash)]
#[serde(rename_all = "snake_case")]
pub enum BlockType {
    DataLoader,
    Transformer,
    DataExporter,
    Custom,
}

impl BlockType {
    pub fn as_str(self) -> &'static str {
        match self {
            BlockType::DataLoader => "data_loader",
            BlockType::Transformer => "transformer",
            BlockType::DataExporter => "data_exporter",
            BlockType::Custom => "custom",
        }
    }
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq, Hash)]
#[serde(rename_all = "snake_case")]
pub enum Language {
    Python,
    Rust,
    R,
    Sql,
    /// A stream's window block: aggregates over event time, computed by the engine.
    Window,
    /// A stream's lookup block: each message enriched with a table's matching row, looked
    /// up in batches and cached by the engine.
    Lookup,
    /// A stream's pattern block: a sequence of events per key within a time limit, matched
    /// by the engine over event time.
    Pattern,
}

impl Language {
    pub fn as_str(self) -> &'static str {
        match self {
            Language::Python => "python",
            Language::Rust => "rust",
            Language::R => "r",
            Language::Sql => "sql",
            Language::Window => "window",
            Language::Lookup => "lookup",
            Language::Pattern => "pattern",
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
#[serde(deny_unknown_fields)]
pub struct Block {
    pub uuid: String,
    #[serde(rename = "type")]
    pub block_type: BlockType,
    pub language: Language,
    /// Relative to the project directory.
    pub file: String,
    pub sha256: String,
    /// In the order of the function's arguments.
    #[serde(default)]
    pub upstream: Vec<String>,
    #[serde(default)]
    pub retry: Retry,
    #[serde(default)]
    pub timeout_seconds: Option<u64>,
    #[serde(default)]
    pub configuration: Map<String, Value>,
    /// A Rust block's prebuilt binary, relative to the service directory.
    #[serde(default)]
    pub binary: Option<String>,
    /// The block in a binary that holds several (`MAGE_BLOCK`); None for a block's own
    /// binary.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub entry: Option<String>,
    /// A SQL block's table name and its upstream blocks' language, type and
    /// configuration, which the SQL runner needs to name and reuse their tables.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub sql: Option<Value>,
    /// A Rust block's `io_config` profile; see `io_config`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub io_config: Option<Value>,
    /// The conditional blocks that decide whether this block runs: it runs when every
    /// one returns True.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub conditions: Vec<String>,
    /// The data contract the block's output must meet, checked after the block ran.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub contract: Option<ContractCheck>,
    /// The monitors that watch the block's output, checked after the block ran.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub monitors: Vec<MonitorCheck>,
    /// A window block's windows and aggregates (`mage_stream_core::window::WindowSpec`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub window: Option<Value>,
    /// A lookup block's connection, query and cache (`service/src/stream_lookup.rs`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub lookup: Option<Value>,
    /// A pattern block's steps and limit (`mage_stream_core::pattern::PatternSpec`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub pattern: Option<Value>,
    /// A stream SQL block's temporal joins (`service/src/stream_sql.rs`): `query`, the block's
    /// query as the export compiled it, and `tables`, each join's table and history lookup.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub joins: Option<Value>,
    /// The Python worker (an alias of the manifest's `python_workers`) a Python block runs
    /// in; None for the image's own Python.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub python_worker: Option<String>,
}

impl Block {
    /// The named R or Rust environment the block runs in (ADR-0040): the export writes the
    /// block's choice, or its pipeline's, into `r_environment` or `rust_environment` of its
    /// configuration. None for the default environment and for other languages.
    pub fn language_environment(&self) -> Option<String> {
        let key = match self.language {
            Language::R => "r_environment",
            Language::Rust => "rust_environment",
            _ => return None,
        };
        let name = self.configuration.get(key)?.as_str()?.trim().to_lowercase();
        (!name.is_empty() && name != "default").then_some(name)
    }
}

/// A monitor of the block's output, as MageML runs it: its settings (the monitor file as
/// MageML parsed it), the output it profiles, and the baseline a `run:<id>` baseline names,
/// taken from MageML's record of that run. A `previous` baseline is the service's own
/// earlier runs.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
#[serde(deny_unknown_fields)]
pub struct MonitorCheck {
    pub name: String,
    /// The index of the output profiled: 0 for `output_0`.
    #[serde(default)]
    pub output: usize,
    pub settings: Value,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub baseline: Option<Value>,
}

/// A block's data contract, as MageML checks it: the contract document (contracts/<name>
/// of the project), the output it applies to, and what a violation does.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
#[serde(deny_unknown_fields)]
pub struct ContractCheck {
    pub name: String,
    /// `fail` fails the block; `warn` logs the violations and keeps the output.
    pub enforcement: ContractEnforcement,
    /// The index of the output checked: 0 for `output_0`.
    #[serde(default)]
    pub output: usize,
    pub document: Value,
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum ContractEnforcement {
    Fail,
    Warn,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
#[serde(deny_unknown_fields)]
pub struct Retry {
    pub retries: u32,
    pub delay_seconds: f64,
    pub max_delay_seconds: f64,
    pub exponential_backoff: bool,
    /// Error types and texts that end the attempts (`never_retry` in `retry_config`).
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub never_retry: Vec<String>,
}

impl Default for Retry {
    fn default() -> Self {
        Retry {
            retries: 0,
            delay_seconds: 5.0,
            max_delay_seconds: 60.0,
            exponential_backoff: true,
            never_retry: Vec::new(),
        }
    }
}

/// Whether `text` has `entry` as whole words, in any case: "404" is in "404 Client Error"
/// and not in "row 1404".
fn has_words(text: &str, entry: &str) -> bool {
    let is_word = |c: char| c.is_alphanumeric() || c == '_';
    let (text, entry) = (text.to_lowercase(), entry.to_lowercase());
    text.match_indices(&entry).any(|(start, found)| {
        !text[..start].chars().next_back().is_some_and(is_word)
            && !text[start + found.len()..]
                .chars()
                .next()
                .is_some_and(is_word)
    })
}

impl Retry {
    /// The entry of `never_retry` that a failure matches: the name of one of its error's
    /// types, or a text in its message as whole words, as `MageML` matches them
    /// (`never_retry_match` in `mage_ai/shared/retry.py`).
    pub fn never_retries(&self, error_types: &[String], message: &str) -> Option<&str> {
        self.never_retry
            .iter()
            .find(|entry| error_types.contains(entry) || has_words(message, entry))
            .map(String::as_str)
    }

    /// The wait before attempt `attempt` (the first retry is attempt 2).
    pub fn delay(&self, attempt: u32) -> f64 {
        let retries_done = attempt.saturating_sub(2).cast_signed();
        let delay = if self.exponential_backoff {
            self.delay_seconds * 2f64.powi(retries_done)
        } else {
            self.delay_seconds
        };
        delay.min(self.max_delay_seconds).max(0.0)
    }
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum TriggerKind {
    Time,
    Api,
    /// Starts a run when a run of another pipeline of the service ends.
    AfterRun,
}

impl TriggerKind {
    pub fn as_str(self) -> &'static str {
        match self {
            TriggerKind::Time => "time",
            TriggerKind::Api => "api",
            TriggerKind::AfterRun => "after_run",
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
#[serde(deny_unknown_fields)]
pub struct Trigger {
    pub name: String,
    pub kind: TriggerKind,
    /// A cron expression or `@once`, `@hourly`, `@daily`, `@weekly`, `@monthly`.
    #[serde(default)]
    pub schedule: Option<String>,
    /// RFC 3339; no occurrence before it.
    #[serde(default)]
    pub start_time: Option<String>,
    #[serde(default)]
    pub timezone: Option<String>,
    pub active: bool,
    #[serde(default)]
    pub variables: Map<String, Value>,
    #[serde(default)]
    pub skip_if_previous_running: bool,
    /// After-run triggers: the pipeline whose runs start this one.
    #[serde(default)]
    pub after_pipeline: Option<String>,
    /// After-run triggers: which endings start a run: completed (the default), failed or any.
    #[serde(default)]
    pub after_status: Option<String>,
}

impl Trigger {
    /// Whether a run of `pipeline` that ended with `status` starts this after-run trigger.
    pub fn follows(&self, pipeline: &str, status: &str) -> bool {
        self.kind == TriggerKind::AfterRun
            && self.active
            && self.after_pipeline.as_deref() == Some(pipeline)
            && match self.after_status.as_deref().unwrap_or("completed") {
                "any" => matches!(status, "completed" | "failed"),
                wanted => wanted == status,
            }
    }

    /// How the trigger starts runs, for people: a schedule, or the run it follows.
    pub fn describe(&self) -> Option<String> {
        match self.kind {
            TriggerKind::AfterRun => self.after_pipeline.as_ref().map(|after| {
                let ending = match self.after_status.as_deref().unwrap_or("completed") {
                    "failed" => "fails",
                    "any" => "ends",
                    _ => "completes",
                };
                format!("after {after} {ending}")
            }),
            _ => self.schedule.clone(),
        }
    }
}

/// The cron expression of a Mage schedule interval; `@once` has none.
pub fn cron_expression(schedule: &str) -> Option<String> {
    let expression = match schedule.trim() {
        "@once" => return None,
        "@hourly" => "0 * * * *",
        "@daily" => "0 0 * * *",
        // MageML's week starts on Monday (PipelineSchedule.current_execution_date).
        "@weekly" => "0 0 * * 1",
        "@monthly" => "0 0 1 * *",
        other => other,
    };
    Some(expression.to_string())
}

#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error("{0}")]
pub struct ManifestError(pub String);

impl Manifest {
    pub fn parse(text: &str) -> Result<Manifest, ManifestError> {
        if let Some(message) = crate::json::check_integers(text, "service.json") {
            return Err(ManifestError(message));
        }
        let manifest: Manifest = serde_json::from_str(text)
            .map_err(|error| ManifestError(format!("service.json is invalid: {error}")))?;
        if manifest.schema_version > SCHEMA_VERSION {
            return Err(ManifestError(format!(
                "service.json has schema version {}, newer than this engine reads \
                 ({OLDEST_SCHEMA_VERSION} to {SCHEMA_VERSION}): update the engine to the \
                 MageML version that exported the service.",
                manifest.schema_version
            )));
        }
        if manifest.schema_version < OLDEST_SCHEMA_VERSION {
            return Err(ManifestError(format!(
                "service.json has schema version {}, older than this engine reads \
                 ({OLDEST_SCHEMA_VERSION} to {SCHEMA_VERSION}): export the pipelines again.",
                manifest.schema_version
            )));
        }
        if manifest.schema_version < 2
            && let Some(pipeline) = manifest.pipelines.iter().find(|p| p.stream.is_some())
        {
            return Err(ManifestError(format!(
                "service.json has schema version {} but pipeline {} is a stream, which needs \
                 version 2.",
                manifest.schema_version, pipeline.uuid
            )));
        }
        Ok(manifest)
    }

    pub fn pipeline(&self, uuid: &str) -> Option<&Pipeline> {
        self.pipelines.iter().find(|p| p.uuid == uuid)
    }

    /// Every problem at once, so an export is fixed in one pass.
    pub fn validate(&self, project_dir: Option<&Path>) -> Vec<String> {
        let mut problems = Vec::new();
        let mut pipeline_ids = BTreeSet::new();
        if !safe_relative(&self.service.project) || self.service.project.contains('/') {
            problems.push(format!(
                "The project name {:?} cannot be a directory name.",
                self.service.project
            ));
        }
        if self.pipelines.is_empty() {
            problems.push("The service has no pipelines.".into());
        }
        if let Some(alerts) = &self.alerts {
            if alerts.channels.is_empty() {
                problems.push("Alerts need at least one channel.".into());
            }
            for channel in &alerts.channels {
                let name = &channel.url_env;
                if name.is_empty()
                    || !name
                        .chars()
                        .all(|c| c.is_ascii_uppercase() || c.is_ascii_digit() || c == '_')
                {
                    problems.push(format!(
                        "Alert channel url_env {name:?} is not an environment variable name, \
                         such as SLACK_WEBHOOK_URL."
                    ));
                }
            }
        }
        for (alias, python) in &self.python_workers {
            if !valid_id(alias) {
                problems.push(format!(
                    "Python worker alias {alias:?} must use letters, digits, '_', '-' and '.'."
                ));
            }
            if python.is_empty() {
                problems.push(format!("Python worker {alias} has no interpreter."));
            }
        }
        for pipeline in &self.pipelines {
            for block in &pipeline.blocks {
                let Some(alias) = &block.python_worker else {
                    continue;
                };
                if block.language != Language::Python {
                    problems.push(format!(
                        "Block {} of {} is not a Python block and cannot select Python \
                         worker {alias}.",
                        block.uuid, pipeline.uuid
                    ));
                } else if !self.python_workers.contains_key(alias) {
                    problems.push(format!(
                        "Block {} of {} runs in Python worker {alias}, which the service \
                         does not have.",
                        block.uuid, pipeline.uuid
                    ));
                }
            }
        }
        let mut model_names = BTreeSet::new();
        for model in &self.models {
            if !model_names.insert(model.name.as_str()) {
                problems.push(format!("Model {} appears twice.", model.name));
            }
            if !safe_relative(&model.path) {
                problems.push(format!(
                    "Model {} has path {:?} outside the service.",
                    model.name, model.path
                ));
            } else if let Some(service_dir) = project_dir.and_then(Path::parent)
                && !service_dir.join(&model.path).join("artifacts").is_dir()
            {
                problems.push(format!(
                    "Model {} needs {}/artifacts, which is not in the service.",
                    model.name, model.path
                ));
            }
        }
        for pipeline in &self.pipelines {
            if !pipeline_ids.insert(pipeline.uuid.as_str()) {
                problems.push(format!("Pipeline {} appears twice.", pipeline.uuid));
            }
            if !valid_id(&pipeline.uuid) {
                problems.push(format!(
                    "Pipeline id {:?} must use letters, digits, '_', '-' and '.'.",
                    pipeline.uuid
                ));
            }
            if pipeline.max_concurrent_runs == 0 {
                problems.push(format!(
                    "Pipeline {}: max_concurrent_runs must be at least 1.",
                    pipeline.uuid
                ));
            }
            problems.extend(pipeline.validate(project_dir));
            for block in &pipeline.blocks {
                let (kind, settings) = match block.language {
                    Language::Window => ("window", block.window.is_some()),
                    Language::Lookup => ("lookup", block.lookup.is_some()),
                    Language::Pattern => ("pattern", block.pattern.is_some()),
                    _ => continue,
                };
                if pipeline.stream.is_none() {
                    problems.push(format!(
                        "Pipeline {}: block {} is a {kind}, which runs in a stream.",
                        pipeline.uuid, block.uuid
                    ));
                }
                if !settings {
                    problems.push(format!(
                        "Pipeline {}: {kind} block {} has no {kind} settings.",
                        pipeline.uuid, block.uuid
                    ));
                }
            }
            for trigger in &pipeline.triggers {
                if let Some(after) = &trigger.after_pipeline
                    && trigger.kind == TriggerKind::AfterRun
                    && self.pipeline(after).is_none()
                {
                    problems.push(format!(
                        "Pipeline {}: trigger {} follows pipeline {after}, which is not in \
                         the service.",
                        pipeline.uuid, trigger.name
                    ));
                }
            }
        }
        if let Some(cycle) = self.chain_cycle() {
            problems.push(format!(
                "Pipelines start each other after their runs in a loop: {}. A run would start \
                 the next without end; remove one of these after-run triggers.",
                cycle.join(" -> ")
            ));
        }
        problems
    }

    /// The pipelines each pipeline's runs start, from the after-run triggers.
    pub fn followers(&self, pipeline: &str) -> Vec<(&Pipeline, &Trigger)> {
        self.pipelines
            .iter()
            .flat_map(|p| p.triggers.iter().map(move |t| (p, t)))
            .filter(|(_, t)| {
                t.kind == TriggerKind::AfterRun && t.after_pipeline.as_deref() == Some(pipeline)
            })
            .collect()
    }

    /// A loop of after-run triggers, as the pipelines in it, first one repeated at the end.
    fn chain_cycle(&self) -> Option<Vec<String>> {
        fn visit<'a>(
            manifest: &'a Manifest,
            uuid: &'a str,
            path: &mut Vec<&'a str>,
            done: &mut BTreeSet<&'a str>,
        ) -> Option<Vec<String>> {
            if let Some(start) = path.iter().position(|p| *p == uuid) {
                let mut cycle: Vec<String> = path[start..]
                    .iter()
                    .map(std::string::ToString::to_string)
                    .collect();
                cycle.push(uuid.to_string());
                return Some(cycle);
            }
            if done.contains(uuid) {
                return None;
            }
            path.push(uuid);
            for (follower, _) in manifest.followers(uuid) {
                if let Some(cycle) = visit(manifest, &follower.uuid, path, done) {
                    return Some(cycle);
                }
            }
            path.pop();
            done.insert(uuid);
            None
        }
        let mut done = BTreeSet::new();
        for pipeline in &self.pipelines {
            if let Some(cycle) = visit(self, &pipeline.uuid, &mut Vec::new(), &mut done) {
                return Some(cycle);
            }
        }
        None
    }
}

fn valid_id(id: &str) -> bool {
    !id.is_empty()
        && id.len() <= 200
        && id
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || matches!(c, '_' | '-' | '.' | '/'))
        && !id.starts_with('/')
        && !id.contains("..")
}

fn safe_relative(path: &str) -> bool {
    let path = Path::new(path);
    !path.as_os_str().is_empty() && path.components().all(|c| matches!(c, Component::Normal(_)))
}

impl Pipeline {
    /// What a run records one by one: the blocks, or a data integration pipeline's streams.
    pub fn run_steps(&self) -> Vec<String> {
        match &self.integration {
            Some(integration) => integration
                .streams
                .iter()
                .filter_map(|s| Integration::stream_id(s).map(str::to_string))
                .collect(),
            None => self.blocks.iter().map(|b| b.uuid.clone()).collect(),
        }
    }

    /// Whether the service needs a Python worker for this pipeline: Python or R blocks, SQL
    /// blocks outside streams (streams run SQL in the engine), or a stream source or sink
    /// written in Python or run as MageML's own sink class.
    pub fn needs_python(&self) -> bool {
        let blocks = self.blocks.iter().any(|b| {
            matches!(b.language, Language::Python | Language::R)
                || (b.language == Language::Sql && self.stream.is_none())
        });
        let sinks = self.stream.as_ref().is_some_and(|stream| {
            stream
                .sinks
                .iter()
                .chain(stream.errors.dead_letter.iter())
                .chain(std::iter::once(&stream.source))
                .any(|connector| connector.kind == ConnectorKind::Python)
        });
        // A data integration connector run as its Python program, or a transformer.
        let integration = self.integration.as_ref().is_some_and(|i| {
            !i.transformers.is_empty()
                || [&i.source, &i.destination]
                    .iter()
                    .any(|c| c.runtime == SingerRuntime::Python)
        });
        blocks || sinks || integration
    }

    fn validate_stream(&self, stream: &Stream) -> Vec<String> {
        let name = &self.uuid;
        let mut problems = Vec::new();
        if !self.triggers.is_empty() {
            problems.push(format!(
                "Pipeline {name} is a stream, which runs from the service's start; it cannot \
                 have triggers."
            ));
        }
        if !stream.source.kind.can_read() {
            problems.push(format!(
                "Pipeline {name}: {} cannot be a stream source.",
                stream.source.kind.as_str()
            ));
        }
        if stream.sinks.is_empty() {
            problems.push(format!("Pipeline {name} is a stream with no sink."));
        }
        let mut names = BTreeSet::from([stream.source.name.as_str()]);
        let sinks = stream.sinks.iter().chain(stream.errors.dead_letter.iter());
        for sink in sinks {
            if !sink.kind.can_write() {
                problems.push(format!(
                    "Pipeline {name}: {} cannot be a stream sink.",
                    sink.kind.as_str()
                ));
            }
            if !names.insert(sink.name.as_str()) {
                problems.push(format!(
                    "Pipeline {name}: connector {} appears twice.",
                    sink.name
                ));
            }
        }
        // The blocks form a DAG whose roots read the source (ADR-0032); each sink names the
        // block it writes. The generic checks cover unknown upstreams and cycles.
        for block in &self.blocks {
            if block.block_type != BlockType::Transformer {
                problems.push(format!(
                    "Pipeline {name}: block {} is a {:?}; a stream's blocks are transformers.",
                    block.uuid, block.block_type
                ));
            }
            if !matches!(
                block.language,
                Language::Python
                    | Language::Rust
                    | Language::R
                    | Language::Sql
                    | Language::Window
                    | Language::Lookup
                    | Language::Pattern
            ) {
                problems.push(format!(
                    "Pipeline {name}: block {} is in {:?}; stream blocks run in Python, Rust, R or \
                     SQL, or are windows, lookups or patterns.",
                    block.uuid, block.language
                ));
            }
        }
        if stream.source.after.is_some() {
            problems.push(format!(
                "Pipeline {name}: the source {} cannot follow a block.",
                stream.source.name
            ));
        }
        for sink in &stream.sinks {
            match (&sink.after, self.blocks.is_empty()) {
                (Some(after), _) if self.block(after).is_none() => problems.push(format!(
                    "Pipeline {name}: sink {} follows {after}, which is not a block of the \
                     stream.",
                    sink.name
                )),
                (None, false) => problems.push(format!(
                    "Pipeline {name}: sink {} must name the block whose output it writes.",
                    sink.name
                )),
                _ => {}
            }
        }
        if let Some(dead_letter) = &stream.errors.dead_letter
            && dead_letter.after.is_some()
        {
            problems.push(format!(
                "Pipeline {name}: the dead-letter sink {} receives failed messages of any \
                 block; it cannot follow one.",
                dead_letter.name
            ));
        }
        if let Some(time) = &stream.time
            && time.on_late == LatePolicy::DeadLetter
            && stream.errors.dead_letter.is_none()
        {
            problems.push(format!(
                "Pipeline {name}: late messages go to the dead-letter sink (on_late: \
                 dead_letter), and the stream has none: add one, or set on_late: pass."
            ));
        }
        if stream.delivery == Delivery::ExactlyOnce
            && let Err(problem) = stream.exactly_once_target()
        {
            problems.push(format!("Pipeline {name}: {problem}"));
        }
        if stream.delivery == Delivery::ExactlyOnce
            && stream.time.as_ref().is_some_and(|t| t.idle_ms.is_some())
        {
            // A quiet partition's windows close by the clock, with no position to commit
            // them with: one transaction can commit them while the partition's state is not
            // saved, so a restart would emit them again.
            problems.push(format!(
                "Pipeline {name}: event_time idle_seconds closes a quiet partition's windows \
                 by the clock, which exactly-once delivery cannot commit with a position: \
                 remove idle_seconds, or use at-least-once delivery."
            ));
        }
        let batch = &stream.batch;
        if batch.max_records == 0 || batch.max_bytes < 1024 {
            problems.push(format!(
                "Pipeline {name}: a batch needs at least 1 record and 1024 bytes."
            ));
        }
        let errors = &stream.errors;
        let delays = [errors.delay_seconds, errors.max_delay_seconds];
        if delays.iter().any(|d| !d.is_finite() || *d < 0.0) {
            problems.push(format!(
                "Pipeline {name}: the stream's retry delays must be numbers of 0 or more."
            ));
        }
        problems
    }

    pub fn block(&self, uuid: &str) -> Option<&Block> {
        self.blocks.iter().find(|b| b.uuid == uuid)
    }

    pub fn downstream(&self) -> HashMap<&str, Vec<&str>> {
        let mut downstream: HashMap<&str, Vec<&str>> = HashMap::new();
        for block in &self.blocks {
            for upstream in &block.upstream {
                downstream
                    .entry(upstream.as_str())
                    .or_default()
                    .push(block.uuid.as_str());
            }
        }
        downstream
    }

    /// Blocks in an order where each comes after its upstream blocks; None with a cycle.
    pub fn topological_order(&self) -> Option<Vec<&Block>> {
        let index: BTreeMap<&str, &Block> =
            self.blocks.iter().map(|b| (b.uuid.as_str(), b)).collect();
        let mut remaining: BTreeMap<&str, usize> = self
            .blocks
            .iter()
            .map(|b| {
                let known = b
                    .upstream
                    .iter()
                    .filter(|u| index.contains_key(u.as_str()))
                    .count();
                (b.uuid.as_str(), known)
            })
            .collect();
        let downstream = self.downstream();
        // Keeps the manifest's block order among blocks that are ready together.
        let mut ready: Vec<&str> = self
            .blocks
            .iter()
            .filter(|b| remaining[b.uuid.as_str()] == 0)
            .map(|b| b.uuid.as_str())
            .collect();
        let mut order = Vec::with_capacity(self.blocks.len());
        let mut position = 0;
        while position < ready.len() {
            let uuid = ready[position];
            position += 1;
            order.push(index[uuid]);
            for child in downstream.get(uuid).into_iter().flatten() {
                let count = remaining.get_mut(child)?;
                *count -= 1;
                if *count == 0 {
                    ready.push(child);
                }
            }
        }
        (order.len() == self.blocks.len()).then_some(order)
    }

    fn validate(&self, project_dir: Option<&Path>) -> Vec<String> {
        let mut problems = Vec::new();
        let name = &self.uuid;
        // A stream may send its source's messages to its sinks with no block between.
        if self.blocks.is_empty() && self.stream.is_none() && self.integration.is_none() {
            problems.push(format!("Pipeline {name} has no blocks."));
        }
        if let Some(integration) = &self.integration {
            if !self.blocks.is_empty() || self.stream.is_some() {
                problems.push(format!(
                    "Pipeline {name} is a data integration pipeline and has blocks or a stream."
                ));
            }
            if integration.streams.is_empty() {
                problems.push(format!("Pipeline {name} copies no stream."));
            }
            let mut ids = BTreeSet::new();
            for stream in &integration.streams {
                match Integration::stream_id(stream) {
                    Some(id) if ids.insert(id.to_string()) => {}
                    Some(id) => {
                        problems.push(format!("Pipeline {name}: stream {id} appears twice."));
                    }
                    None => {
                        problems.push(format!("Pipeline {name}: a stream has no tap_stream_id."));
                    }
                }
            }
            for (role, connector) in [
                ("source", &integration.source),
                ("destination", &integration.destination),
            ] {
                if connector.name.is_empty() {
                    problems.push(format!("Pipeline {name}: the {role} has no name."));
                }
            }
            for transformer in &integration.transformers {
                if transformer.uuid.is_empty() || transformer.file.is_empty() {
                    problems.push(format!(
                        "Pipeline {name}: a transformer has no uuid or no file."
                    ));
                }
                if transformer.per_call == 0 {
                    problems.push(format!(
                        "Pipeline {name}: transformer {} takes 0 records per call.",
                        transformer.uuid
                    ));
                }
            }
        }
        if let Some(stream) = &self.stream {
            problems.extend(self.validate_stream(stream));
        }
        let mut seen = BTreeSet::new();
        for block in &self.blocks {
            if !seen.insert(block.uuid.as_str()) {
                problems.push(format!(
                    "Pipeline {name}: block {} appears twice.",
                    block.uuid
                ));
            }
            if !valid_id(&block.uuid) {
                problems.push(format!(
                    "Pipeline {name}: block id {:?} has characters a file name cannot hold.",
                    block.uuid
                ));
            }
            if !safe_relative(&block.file) {
                problems.push(format!(
                    "Pipeline {name}: block {} has file {:?}, which is not a path inside the \
                     project.",
                    block.uuid, block.file
                ));
            } else if let Some(dir) = project_dir
                && !dir.join(&block.file).is_file()
            {
                problems.push(format!(
                    "Pipeline {name}: block {} needs {}, which is not in the service.",
                    block.uuid, block.file
                ));
            }
            if block.language == Language::Rust && block.binary.is_none() {
                problems.push(format!(
                    "Pipeline {name}: Rust block {} has no binary; build the image with the \
                     generated Dockerfile.",
                    block.uuid
                ));
            }
            if !(block.retry.delay_seconds.is_finite() && block.retry.max_delay_seconds.is_finite())
            {
                problems.push(format!(
                    "Pipeline {name}: block {} has a retry delay that is not a number.",
                    block.uuid
                ));
            }
            for condition in &block.conditions {
                if !self.conditionals.iter().any(|c| &c.uuid == condition) {
                    problems.push(format!(
                        "Pipeline {name}: block {} has condition {condition}, which is not \
                         among the pipeline's conditional blocks.",
                        block.uuid
                    ));
                }
            }
            let mut upstream_seen = BTreeSet::new();
            for upstream in &block.upstream {
                if !upstream_seen.insert(upstream.as_str()) {
                    problems.push(format!(
                        "Pipeline {name}: block {} lists upstream {upstream} twice.",
                        block.uuid
                    ));
                }
                if self.block(upstream).is_none() {
                    problems.push(format!(
                        "Pipeline {name}: block {} depends on {upstream}, which is not in the \
                         pipeline.",
                        block.uuid
                    ));
                }
            }
        }
        for conditional in &self.conditionals {
            if !safe_relative(&conditional.file) {
                problems.push(format!(
                    "Pipeline {name}: conditional block {} has file {:?}, which is not a path \
                     inside the project.",
                    conditional.uuid, conditional.file
                ));
            } else if let Some(dir) = project_dir
                && !dir.join(&conditional.file).is_file()
            {
                problems.push(format!(
                    "Pipeline {name}: conditional block {} needs {}, which is not in the \
                     service.",
                    conditional.uuid, conditional.file
                ));
            }
        }
        if problems.is_empty() && self.topological_order().is_none() {
            problems.push(format!(
                "Pipeline {name}: its blocks depend on each other in a cycle."
            ));
        }
        let mut trigger_names = BTreeSet::new();
        for trigger in &self.triggers {
            if !trigger_names.insert(trigger.name.as_str()) {
                problems.push(format!(
                    "Pipeline {name}: trigger {} appears twice.",
                    trigger.name
                ));
            }
            if trigger.kind == TriggerKind::Time && trigger.schedule.is_none() {
                problems.push(format!(
                    "Pipeline {name}: time trigger {} has no schedule.",
                    trigger.name
                ));
            }
            if trigger.kind == TriggerKind::AfterRun {
                if trigger.after_pipeline.is_none() {
                    problems.push(format!(
                        "Pipeline {name}: after-run trigger {} names no pipeline to follow.",
                        trigger.name
                    ));
                }
                if !matches!(
                    trigger.after_status.as_deref().unwrap_or("completed"),
                    "completed" | "failed" | "any"
                ) {
                    problems.push(format!(
                        "Pipeline {name}: after-run trigger {} has after_status {:?}; use \
                         completed, failed or any.",
                        trigger.name,
                        trigger.after_status.as_deref().unwrap_or_default()
                    ));
                }
            }
        }
        problems
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    pub fn manifest(blocks: &Value) -> Manifest {
        serde_json::from_value(json!({
            "schema_version": 1,
            "service": {
                "name": "s", "project": "p", "exported_at": "2026-10-10T00:00:00Z",
                "mage_version": "0.9.79", "source_sha256": "00"
            },
            "pipelines": [{
                "uuid": "etl", "name": "etl", "max_concurrent_runs": 1,
                "blocks": blocks
            }]
        }))
        .unwrap()
    }

    fn block(uuid: &str, upstream: &[&str]) -> Value {
        json!({
            "uuid": uuid, "type": "transformer", "language": "python",
            "file": format!("transformers/{uuid}.py"), "sha256": "00", "upstream": upstream
        })
    }

    fn integration_manifest(integration: Value) -> Manifest {
        let mut m = manifest(&json!([]));
        m.pipelines[0].integration = Some(serde_json::from_value(integration).unwrap());
        m
    }

    #[test]
    fn an_integration_pipelines_runs_record_its_streams_and_bad_ones_are_named() {
        let connector = |name: &str| json!({"name": name, "config": {"host": "db"}});
        let m = integration_manifest(json!({
            "source": connector("mysql"),
            "destination": {"name": "postgresql", "runtime": "python"},
            "streams": [{"tap_stream_id": "shop-orders"}, {"tap_stream_id": "shop-notes"}]
        }));
        let pipeline = &m.pipelines[0];
        assert!(m.validate(None).is_empty(), "{:?}", m.validate(None));
        assert_eq!(pipeline.run_steps(), ["shop-orders", "shop-notes"]);
        let integration = pipeline.integration.as_ref().unwrap();
        assert_eq!(integration.source.runtime, SingerRuntime::Engine);
        assert_eq!(integration.destination.runtime, SingerRuntime::Python);
        assert!(pipeline.needs_python());

        let bad = integration_manifest(json!({
            "source": connector(""), "destination": connector("postgresql"),
            "streams": [{"tap_stream_id": "a"}, {"tap_stream_id": "a"}, {"schema": {}}]
        }));
        let problems = bad.validate(None).join("\n");
        for expected in [
            "stream a appears twice",
            "a stream has no tap_stream_id",
            "the source has no name",
        ] {
            assert!(problems.contains(expected), "{expected}: {problems}");
        }
        let empty = integration_manifest(json!({
            "source": connector("mysql"), "destination": connector("postgresql"),
            "streams": []
        }));
        assert!(empty.validate(None).join("\n").contains("copies no stream"));
        // Transformers run in the Python worker; each needs a file and a positive batch.
        let transformed = integration_manifest(json!({
            "source": connector("mysql"), "destination": connector("postgresql"),
            "streams": [{"tap_stream_id": "a"}],
            "transformers": [{"uuid": "clean", "file": "transformers/clean.py"},
                             {"uuid": "", "file": "x.py", "per_call": 0}]
        }));
        let pipeline = &transformed.pipelines[0];
        assert!(pipeline.needs_python());
        let transformers = &pipeline.integration.as_ref().unwrap().transformers;
        assert_eq!(transformers[0].per_call, 10_000);
        let problems = transformed.validate(None).join("\n");
        assert!(
            problems.contains("a transformer has no uuid or no file"),
            "{problems}"
        );
        assert!(problems.contains("takes 0 records per call"), "{problems}");
    }

    #[test]
    fn a_valid_manifest_has_no_problems_and_a_topological_order() {
        let m = manifest(&json!([
            block("c", &["a", "b"]),
            block("a", &[]),
            block("b", &["a"])
        ]));
        assert_eq!(m.validate(None), Vec::<String>::new());
        let order: Vec<_> = m.pipelines[0]
            .topological_order()
            .unwrap()
            .iter()
            .map(|b| b.uuid.clone())
            .collect();
        assert_eq!(order, ["a", "b", "c"]);
    }

    #[test]
    fn every_problem_is_reported() {
        let m = manifest(&json!([
            block("a", &["missing"]),
            block("a", &[]),
            {"uuid": "b", "type": "transformer", "language": "python",
             "file": "../outside.py", "sha256": "00"}
        ]));
        let problems = m.validate(None).join("\n");
        assert!(problems.contains("depends on missing"), "{problems}");
        assert!(problems.contains("block a appears twice"), "{problems}");
        assert!(
            problems.contains("not a path inside the project"),
            "{problems}"
        );
    }

    #[test]
    fn conditions_name_conditional_blocks_with_files_in_the_project() {
        let mut guarded = block("b", &["a"]);
        guarded["conditions"] = json!(["has_rows", "missing"]);
        let mut m = manifest(&json!([block("a", &[]), guarded]));
        m.pipelines[0].conditionals = vec![Conditional {
            uuid: "has_rows".into(),
            file: "../has_rows.py".into(),
            sha256: "00".into(),
        }];
        let problems = m.validate(None).join("\n");
        assert!(
            problems.contains(
                "block b has condition missing, which is not among the pipeline's \
                 conditional blocks"
            ),
            "{problems}"
        );
        assert!(
            problems.contains("conditional block has_rows has file \"../has_rows.py\""),
            "{problems}"
        );
    }

    #[test]
    fn a_cycle_is_rejected() {
        let m = manifest(&json!([block("a", &["b"]), block("b", &["a"])]));
        assert!(m.validate(None)[0].contains("cycle"));
        assert!(m.pipelines[0].topological_order().is_none());
    }

    #[test]
    fn unknown_fields_and_other_versions_fail() {
        let text = serde_json::to_string(&manifest(&json!([block("a", &[])]))).unwrap();
        assert!(Manifest::parse(&text).is_ok());
        let unknown = text.replacen("\"name\":\"s\"", "\"name\":\"s\",\"surprise\":1", 1);
        assert!(
            Manifest::parse(&unknown)
                .unwrap_err()
                .0
                .contains("surprise")
        );
        let newer = text.replacen("\"schema_version\":1", "\"schema_version\":3", 1);
        assert!(Manifest::parse(&newer).unwrap_err().0.contains("version 3"));
    }

    #[test]
    fn never_retry_matches_types_and_whole_words() {
        let never = |entries: &[&str], types: &[&str], message: &str| {
            let owned = |list: &[&str]| list.iter().map(ToString::to_string).collect::<Vec<_>>();
            let retry = Retry {
                never_retry: owned(entries),
                ..Retry::default()
            };
            retry
                .never_retries(&owned(types), message)
                .map(str::to_string)
        };
        let types = ["HTTPError", "requests.exceptions.HTTPError", "OSError"];
        let message = "HTTPError: 404 Client Error: Not Found for url: https://x.org/2031.csv";
        assert_eq!(never(&["404"], &types, message).as_deref(), Some("404"));
        assert_eq!(
            never(&["500", "OSError"], &types, message).as_deref(),
            Some("OSError")
        );
        assert!(never(&["not found"], &types, message).is_some());
        assert!(never(&["404"], &types, "The row 1404 is wrong").is_none());
        assert!(never(&["Error"], &["OSError"], "OSError: busy").is_none());
        assert!(never(&["año"], &[], "Sin datos del AÑO 2031").is_some());
        assert!(never(&[], &types, message).is_none());
    }

    #[test]
    fn retry_delays_grow_and_stop_at_the_maximum() {
        let retry = Retry {
            retries: 5,
            delay_seconds: 2.0,
            max_delay_seconds: 10.0,
            exponential_backoff: true,
            never_retry: Vec::new(),
        };
        assert_eq!([2, 3, 4, 5].map(|a| retry.delay(a)), [2.0, 4.0, 8.0, 10.0]);
    }

    #[test]
    fn named_intervals_become_cron_expressions() {
        assert_eq!(cron_expression("@daily").as_deref(), Some("0 0 * * *"));
        assert_eq!(cron_expression("@weekly").as_deref(), Some("0 0 * * 1"));
        assert_eq!(
            cron_expression("*/5 * * * *").as_deref(),
            Some("*/5 * * * *")
        );
        assert_eq!(cron_expression("@once"), None);
    }

    fn chained(triggers: &[(&str, Value)]) -> Manifest {
        let pipelines: Vec<Value> = ["a", "b", "c"]
            .iter()
            .map(|uuid| {
                let mine: Vec<Value> = triggers
                    .iter()
                    .filter(|(p, _)| p == uuid)
                    .map(|(_, t)| t.clone())
                    .collect();
                json!({"uuid": uuid, "name": uuid, "max_concurrent_runs": 1,
                       "blocks": [block("x", &[])], "triggers": mine})
            })
            .collect();
        serde_json::from_value(json!({
            "schema_version": 1,
            "service": {"name": "s", "project": "p", "exported_at": "2026-10-10T00:00:00Z",
                        "mage_version": "0.9.79", "source_sha256": "00"},
            "pipelines": pipelines,
        }))
        .unwrap()
    }

    fn after(name: &str, pipeline: &str, status: Option<&str>) -> Value {
        json!({"name": name, "kind": "after_run", "active": true,
               "after_pipeline": pipeline, "after_status": status})
    }

    #[test]
    fn after_run_triggers_follow_the_endings_they_name() {
        let m = chained(&[
            ("b", after("t", "a", None)),
            ("c", after("u", "b", Some("any"))),
        ]);
        assert!(m.validate(None).is_empty(), "{:?}", m.validate(None));
        let b = &m.pipeline("b").unwrap().triggers[0];
        assert!(b.follows("a", "completed"));
        assert!(!b.follows("a", "failed"));
        assert!(!b.follows("c", "completed"));
        let c = &m.pipeline("c").unwrap().triggers[0];
        assert!(c.follows("b", "failed") && c.follows("b", "completed"));
        assert!(!c.follows("b", "cancelled"));
        assert_eq!(b.describe().as_deref(), Some("after a completes"));
        assert_eq!(c.describe().as_deref(), Some("after b ends"));
        assert_eq!(m.followers("a").len(), 1);
    }

    #[test]
    fn chains_that_loop_or_follow_missing_pipelines_are_problems() {
        let looped = chained(&[
            ("a", after("t", "c", None)),
            ("b", after("t", "a", None)),
            ("c", after("t", "b", None)),
        ]);
        let problems = looped.validate(None).join("\n");
        assert!(problems.contains("in a loop"), "{problems}");

        let missing = chained(&[
            ("b", after("t", "nope", None)),
            ("c", after("u", "a", Some("sometimes"))),
            (
                "a",
                json!({"name": "v", "kind": "after_run", "active": true}),
            ),
        ]);
        let problems = missing.validate(None).join("\n");
        assert!(problems.contains("follows pipeline nope"), "{problems}");
        assert!(
            problems.contains("after_status \"sometimes\""),
            "{problems}"
        );
        assert!(
            problems.contains("names no pipeline to follow"),
            "{problems}"
        );
    }

    fn stream_manifest(blocks: &Value, stream: Value) -> Manifest {
        let mut manifest = manifest(blocks);
        manifest.pipelines[0].stream = Some(serde_json::from_value(stream).unwrap());
        manifest
    }

    fn kafka_to_http() -> Value {
        json!({
            "source": {"name": "orders", "kind": "kafka", "config": {
                "bootstrap_server": "kafka:9092", "topic": "orders",
                "sasl_password": {"$parts": [{"env": "KAFKA_PASSWORD"}]}
            }},
            "sinks": [{"name": "scores", "kind": "http", "after": "score",
                       "config": {"url": "http://x/y"}}]
        })
    }

    #[test]
    fn a_stream_parses_with_its_defaults_and_secret_references() {
        let blocks = json!([block("clean", &[]), block("score", &["clean"])]);
        let manifest = stream_manifest(&blocks, kafka_to_http());

        assert!(
            manifest.validate(None).is_empty(),
            "{:?}",
            manifest.validate(None)
        );
        let stream = manifest.pipelines[0].stream.as_ref().unwrap();
        assert_eq!(stream.batch, BatchPolicy::default());
        assert_eq!(stream.batch.max_records, 100);
        assert_eq!(stream.errors.retries, 3);
        assert!(stream.errors.dead_letter.is_none());
        let password = &stream.source.config["sasl_password"];
        assert_eq!(
            crate::io_config::variables(password),
            vec!["KAFKA_PASSWORD"]
        );
    }

    #[test]
    fn an_idle_limit_on_event_time_is_kept_and_refused_with_exactly_once() {
        let mut stream = kafka_to_http();
        stream["sinks"][0]["kind"] = json!("kafka");
        stream["time"] = json!({"field": "at", "on_late": "pass", "idle_ms": 60_000});
        let manifest = stream_manifest(&json!([block("score", &[])]), stream.clone());
        assert_eq!(manifest.validate(None), Vec::<String>::new());
        let time = manifest.pipelines[0].stream.as_ref().unwrap().time.clone();
        assert_eq!(time.unwrap().idle_ms, Some(60_000));

        stream["delivery"] = json!("exactly_once");
        let problems = stream_manifest(&json!([block("score", &[])]), stream)
            .validate(None)
            .join("\n");
        assert!(problems.contains("remove idle_seconds"), "{problems}");
    }

    #[test]
    fn exactly_once_needs_a_kafka_or_file_source_and_a_kafka_postgres_or_one_table_output() {
        let mut stream = kafka_to_http();
        stream["delivery"] = json!("exactly_once");
        let problems = stream_manifest(&json!([block("score", &[])]), stream.clone())
            .validate(None)
            .join("\n");
        assert!(
            problems.contains("this stream writes to scores (http)"),
            "{problems}"
        );

        // All PostgreSQL: rows and positions commit in one PostgreSQL transaction.
        let mut postgres = stream.clone();
        postgres["sinks"][0]["kind"] = json!("postgres");
        let parsed: Stream = serde_json::from_value(postgres.clone()).unwrap();
        assert_eq!(
            parsed.exactly_once_target(),
            Ok(ExactlyOnceTarget::Postgres)
        );
        // Kafka dead letters next to PostgreSQL rows cannot commit in one transaction.
        postgres["errors"] = json!({"dead_letter": {"name": "dl", "kind": "kafka"}});
        let mixed: Stream = serde_json::from_value(postgres).unwrap();
        let problem = mixed.exactly_once_target().unwrap_err();
        assert!(
            problem.contains("scores (postgres), dl (kafka)"),
            "{problem}"
        );
        // One Iceberg table keeps the rows and the positions; two outputs cannot commit
        // together.
        let mut iceberg = stream.clone();
        iceberg["sinks"][0]["kind"] = json!("iceberg");
        let parsed: Stream = serde_json::from_value(iceberg.clone()).unwrap();
        assert_eq!(parsed.exactly_once_target(), Ok(ExactlyOnceTarget::Iceberg));
        iceberg["errors"] = json!({"dead_letter": {"name": "dl", "kind": "iceberg"}});
        let two: Stream = serde_json::from_value(iceberg).unwrap();
        assert!(
            two.exactly_once_target()
                .unwrap_err()
                .contains("one Iceberg sink and no dead letters")
        );
        let mut delta = stream.clone();
        delta["sinks"][0]["kind"] = json!("delta");
        let parsed: Stream = serde_json::from_value(delta.clone()).unwrap();
        assert_eq!(parsed.exactly_once_target(), Ok(ExactlyOnceTarget::Delta));
        delta["errors"] = json!({"dead_letter": {"name": "dl", "kind": "delta"}});
        let two: Stream = serde_json::from_value(delta).unwrap();
        assert!(
            two.exactly_once_target()
                .unwrap_err()
                .contains("one Delta sink and no dead letters")
        );
        let mut from_http = stream.clone();
        from_http["source"]["kind"] = json!("http");
        let parsed: Stream = serde_json::from_value(from_http).unwrap();
        assert!(
            parsed
                .exactly_once_target()
                .unwrap_err()
                .contains("needs a Kafka or file source; orders is neither")
        );
        // Files into a table keep their positions with the rows; into Kafka they cannot.
        let mut from_files = stream.clone();
        from_files["source"]["kind"] = json!("object_storage");
        from_files["sinks"][0]["kind"] = json!("postgres");
        from_files["errors"] = json!({});
        let parsed: Stream = serde_json::from_value(from_files.clone()).unwrap();
        assert_eq!(
            parsed.exactly_once_target(),
            Ok(ExactlyOnceTarget::Postgres)
        );
        from_files["sinks"][0]["kind"] = json!("kafka");
        let parsed: Stream = serde_json::from_value(from_files).unwrap();
        assert!(
            parsed
                .exactly_once_target()
                .unwrap_err()
                .contains("from files writes into PostgreSQL, Iceberg or Delta")
        );

        stream["sinks"][0]["kind"] = json!("kafka");
        stream["sinks"][0]["config"] = json!({"bootstrap_server": "kafka:9092", "topic": "s"});
        let manifest = stream_manifest(&json!([block("score", &[])]), stream);
        assert!(
            manifest.validate(None).is_empty(),
            "{:?}",
            manifest.validate(None)
        );
        let written = serde_json::to_value(manifest.pipelines[0].stream.as_ref().unwrap()).unwrap();
        assert_eq!(written["delivery"], "exactly_once");

        let default = stream_manifest(&json!([block("score", &[])]), kafka_to_http());
        let written = serde_json::to_value(default.pipelines[0].stream.as_ref().unwrap()).unwrap();
        assert!(written.get("delivery").is_none());
    }

    #[test]
    fn a_stream_may_have_no_blocks_but_needs_a_sink() {
        let mut stream = kafka_to_http();
        stream["sinks"][0].as_object_mut().unwrap().remove("after");
        assert!(
            stream_manifest(&json!([]), stream.clone())
                .validate(None)
                .is_empty()
        );

        stream["sinks"] = json!([]);
        let problems = stream_manifest(&json!([]), stream)
            .validate(None)
            .join("\n");
        assert!(problems.contains("is a stream with no sink"), "{problems}");
    }

    #[test]
    fn a_stream_branches_and_sinks_follow_any_block() {
        let blocks = json!([
            block("clean", &[]),
            block("score", &["clean"]),
            block("audit", &["clean"])
        ]);
        let mut stream = kafka_to_http();
        stream["sinks"] = json!([
            {"name": "scores", "kind": "kafka", "after": "score"},
            {"name": "audit_log", "kind": "stdout", "after": "audit"}
        ]);

        let manifest = stream_manifest(&blocks, stream);

        assert!(
            manifest.validate(None).is_empty(),
            "{:?}",
            manifest.validate(None)
        );
    }

    #[test]
    fn stream_blocks_are_transformers_and_sinks_name_a_block() {
        let mut loader = block("load", &[]);
        loader["type"] = json!("data_loader");
        let mut stream = kafka_to_http();
        stream["sinks"] = json!([
            {"name": "a", "kind": "kafka", "after": "missing"},
            {"name": "b", "kind": "kafka"}
        ]);
        stream["errors"] = json!({"dead_letter": {"name": "dl", "kind": "kafka", "after": "load"}});

        let problems = stream_manifest(&json!([loader]), stream)
            .validate(None)
            .join("\n");

        assert!(
            problems.contains("a stream's blocks are transformers"),
            "{problems}"
        );
        assert!(problems.contains("sink a follows missing"), "{problems}");
        assert!(
            problems.contains("sink b must name the block"),
            "{problems}"
        );
        assert!(problems.contains("dead-letter sink dl"), "{problems}");
    }

    #[test]
    fn a_stream_has_no_triggers_and_connectors_in_their_roles() {
        let mut manifest = stream_manifest(
            &json!([]),
            json!({
                "source": {"name": "out", "kind": "stdout"},
                "sinks": [{"name": "out", "kind": "kafka"}],
                "batch": {"max_records": 0}
            }),
        );
        manifest.pipelines[0].triggers = serde_json::from_value(json!([
            {"name": "daily", "kind": "time", "schedule": "@daily", "active": true}
        ]))
        .unwrap();

        let problems = manifest.validate(None).join("\n");

        assert!(problems.contains("cannot have triggers"), "{problems}");
        assert!(
            problems.contains("stdout cannot be a stream source"),
            "{problems}"
        );
        assert!(
            problems.contains("connector out appears twice"),
            "{problems}"
        );
        assert!(problems.contains("at least 1 record"), "{problems}");
    }

    #[test]
    fn an_unknown_connector_kind_is_an_error() {
        let stream = json!({"source": {"name": "s", "kind": "carrier_pigeon"}, "sinks": []});
        assert!(serde_json::from_value::<Stream>(stream).is_err());
    }

    #[test]
    fn versions_1_and_2_are_read_and_streams_need_2() {
        let mut value = serde_json::to_value(manifest(&json!([block("a", &[])]))).unwrap();
        for version in [1, 2] {
            value["schema_version"] = json!(version);
            assert!(
                Manifest::parse(&value.to_string()).is_ok(),
                "version {version}"
            );
        }
        value["schema_version"] = json!(3);
        let error = Manifest::parse(&value.to_string()).unwrap_err().0;
        assert!(
            error.contains("newer than this engine reads (1 to 2)"),
            "{error}"
        );
        assert!(error.contains("update the engine"), "{error}");
        value["schema_version"] = json!(0);
        let error = Manifest::parse(&value.to_string()).unwrap_err().0;
        assert!(error.contains("export the pipelines again"), "{error}");

        let mut stream =
            serde_json::to_value(stream_manifest(&json!([]), kafka_to_http())).unwrap();
        stream["schema_version"] = json!(1);
        let error = Manifest::parse(&stream.to_string()).unwrap_err().0;
        assert!(
            error.contains("is a stream, which needs version 2"),
            "{error}"
        );
        stream["schema_version"] = json!(2);
        assert!(Manifest::parse(&stream.to_string()).is_ok());
    }
}
