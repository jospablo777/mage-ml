//! A stream's sources and sinks, built from their connector rendered (secrets filled in here,
//! in the engine), and the files CDC sources keep their progress in.
#![allow(
    clippy::wildcard_imports,
    reason = "which parent items exist depends on the features"
)]

use super::*;

/// The batch limits a stream's rendered give its source.
// Every source feature reads its batch limits through it; a build with none does not.
#[allow(dead_code)]
pub(crate) fn limits(batch: &BatchPolicy) -> BatchLimits {
    BatchLimits {
        max_records: batch.max_records,
        max_bytes: batch.max_bytes,
        max_wait: Duration::from_millis(batch.max_wait_ms),
    }
}

/// The environment variables connector rendered read. Blocks do not get them unless a block
/// reads them too (the manifest lists it).
pub fn connector_variables(manifest: &Manifest) -> BTreeSet<String> {
    let mut names = BTreeSet::new();
    for pipeline in &manifest.pipelines {
        let Some(stream) = &pipeline.stream else {
            continue;
        };
        let connectors = std::iter::once(&stream.source)
            .chain(stream.sinks.iter())
            .chain(stream.errors.dead_letter.iter());
        for connector in connectors {
            names.extend(io_config::variables(&Value::Object(
                connector.config.clone(),
            )));
        }
    }
    let read_by_blocks: BTreeSet<&str> = manifest
        .environment
        .iter()
        .filter(|v| !v.used_by.is_empty())
        .map(|v| v.name.as_str())
        .collect();
    names.retain(|n| !read_by_blocks.contains(n.as_str()));
    names
}

pub(crate) fn settings(service: &Service, connector: &Connector) -> Value {
    let lookup = |name: &str| {
        service
            .extra_env
            .iter()
            .find(|(k, _)| k == name)
            .map(|(_, v)| v.clone())
            .or_else(|| std::env::var(name).ok())
    };
    io_config::render(&Value::Object(connector.config.clone()), &lookup)
}

pub(crate) fn source(
    service: &Service,
    pipeline: &Pipeline,
    connector: &Connector,
) -> Result<Box<dyn Source>, ConnectorError> {
    let rendered = settings(service, connector);
    match connector.kind {
        #[cfg(feature = "kafka")]
        ConnectorKind::Kafka => {
            let starts = from_savepoint(service, pipeline)?;
            Ok(Box::new(kafka_source(pipeline, rendered, starts.as_ref())?))
        }
        #[cfg(feature = "object-store")]
        ConnectorKind::ObjectStorage => {
            Ok(Box::new(file_source(service, pipeline, &rendered, None)?))
        }
        #[cfg(feature = "rabbitmq")]
        ConnectorKind::Rabbitmq => {
            let stream = pipeline.stream.as_ref().expect("a stream");
            let batch = &stream.batch;
            Ok(Box::new(mage_connector_rabbitmq::RabbitSource::new(
                &rendered,
                limits(batch),
            )?))
        }
        #[cfg(feature = "mongodb")]
        ConnectorKind::Mongodb => {
            let stream = pipeline.stream.as_ref().expect("a stream");
            let batch = &stream.batch;
            Ok(Box::new(mage_connector_mongodb::MongoSource::new(
                &rendered,
                limits(batch),
                &pipeline.uuid,
            )?))
        }
        #[cfg(feature = "activemq")]
        ConnectorKind::Activemq => {
            let stream = pipeline.stream.as_ref().expect("a stream");
            let batch = &stream.batch;
            Ok(Box::new(mage_connector_activemq::ActiveMqSource::new(
                &rendered,
                limits(batch),
            )?))
        }
        #[cfg(feature = "pubsub")]
        ConnectorKind::Pubsub => {
            let stream = pipeline.stream.as_ref().expect("a stream");
            let batch = &stream.batch;
            Ok(Box::new(mage_connector_pubsub::PubSubSource::new(
                &rendered,
                limits(batch),
            )?))
        }
        #[cfg(feature = "sqs")]
        ConnectorKind::Sqs => {
            let stream = pipeline.stream.as_ref().expect("a stream");
            let batch = &stream.batch;
            Ok(Box::new(mage_connector_sqs::SqsSource::new(
                &rendered,
                limits(batch),
            )?))
        }
        #[cfg(feature = "postgres")]
        ConnectorKind::Postgres => {
            let stream = pipeline.stream.as_ref().expect("a stream");
            let batch = &stream.batch;
            Ok(Box::new(
                mage_connector_postgres::cdc::PgCdcSource::new(&rendered, limits(batch))?
                    .with_copy_record(Arc::new(CopyRecordFiles(
                        service.state_files(&pipeline.uuid),
                    ))),
            ))
        }
        #[cfg(feature = "mysql")]
        ConnectorKind::Mysql => {
            let stream = pipeline.stream.as_ref().expect("a stream");
            let batch = &stream.batch;
            Ok(Box::new(
                mage_connector_mysql::MySqlCdcSource::new(&rendered, limits(batch))?
                    .with_position_record(Arc::new(PositionFile(
                        service.state_files(&pipeline.uuid),
                    ))),
            ))
        }
        #[cfg(feature = "influxdb")]
        ConnectorKind::Influxdb => {
            let stream = pipeline.stream.as_ref().expect("a stream");
            let batch = &stream.batch;
            Ok(Box::new(
                mage_connector_influxdb::InfluxDbSource::new(&rendered, limits(batch))?
                    .with_window_record(Arc::new(InfluxDbWindow(
                        service.state_files(&pipeline.uuid),
                    ))),
            ))
        }
        #[cfg(feature = "kinesis")]
        ConnectorKind::Kinesis => {
            let stream = pipeline.stream.as_ref().expect("a stream");
            let batch = &stream.batch;
            Ok(Box::new(
                mage_connector_kinesis::KinesisSource::new(&rendered, limits(batch))?
                    .with_position_record(Arc::new(KinesisPositions(
                        service.state_files(&pipeline.uuid),
                    ))),
            ))
        }
        #[cfg(feature = "nats")]
        ConnectorKind::Nats => {
            let stream = pipeline.stream.as_ref().expect("a stream");
            let batch = &stream.batch;
            Ok(Box::new(mage_connector_nats::NatsSource::new(
                &rendered,
                limits(batch),
            )?))
        }
        #[cfg(feature = "ibm-mq")]
        ConnectorKind::IbmMq => {
            let stream = pipeline.stream.as_ref().expect("a stream");
            let batch = &stream.batch;
            Ok(Box::new(mage_connector_ibmmq::MqSource::new(
                &rendered,
                limits(batch),
            )?))
        }
        ConnectorKind::Http => {
            let stream = pipeline.stream.as_ref().expect("a stream");
            let seconds = |key: &str, default: u64| {
                rendered
                    .get(key)
                    .and_then(Value::as_u64)
                    .map_or(Duration::from_secs(default), Duration::from_secs)
            };
            let config = mage_connector_http::HttpSourceConfig {
                answer_within: seconds("answer_within_seconds", 30),
                dedupe_window: seconds("dedupe_window_seconds", 24 * 3600),
                ..mage_connector_http::HttpSourceConfig::default()
            };
            let signature = match rendered.get("signature") {
                None | Some(Value::Null) => None,
                Some(rendered) => {
                    let text = |key: &str| rendered.get(key).and_then(Value::as_str);
                    let secret = text("secret").filter(|s| !s.is_empty()).ok_or_else(|| {
                        ConnectorError::fatal(
                            "the webhook's signature needs a secret (an environment variable)",
                        )
                    })?;
                    Some(mage_connector_http::signature::SignatureCheck::new(
                        text("header").unwrap_or("X-Hub-Signature-256"),
                        text("prefix").unwrap_or("sha256="),
                        secret.as_bytes(),
                    ))
                }
            };
            let (source, handle) = mage_connector_http::HttpSource::new(config);
            service
                .ingest
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .insert(
                    pipeline.uuid.clone(),
                    Arc::new(HttpIngest {
                        handle,
                        signature,
                        max_bytes: stream.batch.max_bytes,
                        key_field: rendered
                            .get("idempotency_key_field")
                            .and_then(Value::as_str)
                            .map(str::trim)
                            .filter(|f| !f.is_empty())
                            .map(str::to_string),
                    }),
                );
            Ok(Box::new(source))
        }
        kind => Err(ConnectorError::fatal(format!(
            "this service cannot read a {} source: {}",
            kind.as_str(),
            unavailable(kind)
        ))),
    }
}

/// What the API needs to hand a webhook request to its stream.
pub struct HttpIngest {
    pub handle: mage_connector_http::IngestHandle,
    pub signature: Option<mage_connector_http::signature::SignatureCheck>,
    /// The largest request body accepted, the stream's batch size in bytes.
    pub max_bytes: usize,
    /// For requests without an `Idempotency-Key`: the message field that identifies them
    /// (`idempotency_key_field`, `uuid` for Amplitude).
    pub key_field: Option<String>,
}

/// The stream's Kafka source; with `starts`, each partition it is assigned starts where
/// they say (a savepoint, or a sink that keeps the positions).
#[cfg(feature = "kafka")]
pub(crate) fn kafka_source(
    pipeline: &Pipeline,
    config: Value,
    starts: Option<&Arc<dyn mage_stream_ports::StartPositions>>,
) -> Result<mage_connector_kafka::KafkaSource, ConnectorError> {
    let stream = pipeline.stream.as_ref().expect("a stream");
    let batch = &stream.batch;
    let limits = limits(batch);
    mage_connector_kafka::KafkaSource::with_start_positions(
        &static_membership(config, &pipeline.uuid),
        limits,
        in_flight_bytes(stream),
        starts,
    )
}

/// The stream's file source: the files it found and the position it read up to are kept
/// in the pipeline's state (`file-source/`), so a restart reads each file once. With
/// `starts`, it starts where they say (a sink that keeps the positions).
#[cfg(feature = "object-store")]
pub(crate) fn file_source(
    service: &Service,
    pipeline: &Pipeline,
    config: &Value,
    starts: Option<Arc<dyn mage_stream_ports::StartPositions>>,
) -> Result<mage_connector_objectstore::source::FileSource, ConnectorError> {
    let stream = pipeline.stream.as_ref().expect("a stream");
    let log = super::file_log::StateFileLog::new(
        service.state_files(&pipeline.uuid).child("file-source"),
    );
    mage_connector_objectstore::source::FileSource::new(
        config,
        limits(&stream.batch),
        Arc::new(log),
        starts,
    )
}

/// With `MAGE_SERVICE_START_FROM_SAVEPOINT`, the stream's state as the savepoint kept it, and
/// where its partitions start (savepoints.rs); None without it, or once it was restored.
#[cfg_attr(not(feature = "kafka"), allow(dead_code))]
pub(crate) fn from_savepoint(
    service: &Service,
    pipeline: &Pipeline,
) -> Result<Option<Arc<dyn mage_stream_ports::StartPositions>>, ConnectorError> {
    let Some(name) = std::env::var(crate::savepoints::START_FROM)
        .ok()
        .filter(|n| !n.trim().is_empty())
    else {
        return Ok(None);
    };
    crate::savepoints::restore(&service.state_files(&pipeline.uuid), name.trim())
        .map_err(|e| ConnectorError::fatal(format!("{}: {e}", crate::savepoints::START_FROM)))
}

/// With `MAGE_SERVICE_INSTANCE_ID` (a stable name per replica, such as a `StatefulSet` pod's),
/// the consumer is a static group member (I-39): a restart within the session timeout keeps
/// its partitions instead of moving every partition of the group twice.
#[cfg(feature = "kafka")]
fn static_membership(mut config: Value, pipeline: &str) -> Value {
    let Ok(instance) = std::env::var("MAGE_SERVICE_INSTANCE_ID") else {
        return config;
    };
    let instance = instance.trim();
    if instance.is_empty() {
        return config;
    }
    if let Some(rendered) = config.as_object_mut() {
        let extra = rendered
            .entry("librdkafka")
            .or_insert_with(|| Value::Object(serde_json::Map::default()));
        if let Some(extra) = extra.as_object_mut() {
            extra
                .entry("group.instance.id")
                .or_insert_with(|| Value::String(format!("{instance}-{pipeline}")));
        }
    }
    config
}

/// Where a change capture stream keeps that its initial copy is done (ADR-0045): a file in
/// the pipeline's state, so a restart copies again only when the copy did not finish.
#[cfg(feature = "postgres")]
struct CopyRecordFiles(crate::state_files::StateFiles);

#[cfg(feature = "postgres")]
impl CopyRecordFiles {
    fn name(slot: &str) -> String {
        format!("initial-copy-{}.done", crate::executor::sanitize(slot))
    }
}

#[cfg(feature = "postgres")]
impl mage_connector_postgres::cdc::CopyRecord for CopyRecordFiles {
    /// `done`, then a table named per line.
    fn done(&self, slot: &str) -> Result<Option<Vec<String>>, ConnectorError> {
        let found = self
            .0
            .read(&Self::name(slot))
            .map_err(ConnectorError::retryable)?;
        Ok(found.map(|text| {
            String::from_utf8_lossy(&text)
                .lines()
                .skip(1)
                .filter(|l| !l.is_empty())
                .map(str::to_string)
                .collect()
        }))
    }

    fn mark_done(&self, slot: &str, tables: &[String]) -> Result<(), ConnectorError> {
        let mut text = String::from("done\n");
        for table in tables {
            text.push_str(table);
            text.push('\n');
        }
        self.0
            .write(&Self::name(slot), text.as_bytes())
            .map_err(ConnectorError::retryable)
    }

    fn forget(&self, slot: &str) -> Result<(), ConnectorError> {
        self.0
            .remove(&Self::name(slot))
            .map_err(ConnectorError::retryable)
    }
}

/// Where a MySQL change capture stream keeps its binary log position (ADR-0048): a file in
/// the pipeline's state, written after the sinks took the changes before it.
#[cfg(feature = "mysql")]
struct PositionFile(crate::state_files::StateFiles);

#[cfg(feature = "mysql")]
impl PositionFile {
    const NAME: &'static str = "mysql-binlog-position.json";
}

#[cfg(feature = "mysql")]
impl mage_connector_mysql::PositionRecord for PositionFile {
    fn load(&self) -> Result<Option<String>, ConnectorError> {
        self.0
            .read(Self::NAME)
            .map(|found| found.map(|bytes| String::from_utf8_lossy(&bytes).into_owned()))
            .map_err(ConnectorError::retryable)
    }

    fn save(&self, position: &str) -> Result<(), ConnectorError> {
        self.0
            .write(Self::NAME, position.as_bytes())
            .map_err(ConnectorError::retryable)
    }
}

/// Where an InfluxDB stream keeps the end of the last window the sinks took: a file in the
/// pipeline's state.
#[cfg(feature = "influxdb")]
struct InfluxDbWindow(crate::state_files::StateFiles);

#[cfg(feature = "influxdb")]
impl mage_connector_influxdb::WindowRecord for InfluxDbWindow {
    fn load(&self) -> Result<Option<String>, ConnectorError> {
        self.0
            .read("influxdb-window.json")
            .map(|found| found.map(|bytes| String::from_utf8_lossy(&bytes).into_owned()))
            .map_err(ConnectorError::retryable)
    }

    fn save(&self, window: &str) -> Result<(), ConnectorError> {
        self.0
            .write("influxdb-window.json", window.as_bytes())
            .map_err(ConnectorError::retryable)
    }
}

/// Where a Kinesis stream keeps each shard's last sequence the sinks took: a file in the
/// pipeline's state.
#[cfg(feature = "kinesis")]
struct KinesisPositions(crate::state_files::StateFiles);

#[cfg(feature = "kinesis")]
impl mage_connector_kinesis::PositionRecord for KinesisPositions {
    fn load(&self) -> Result<Option<String>, ConnectorError> {
        self.0
            .read("kinesis-positions.json")
            .map(|found| found.map(|bytes| String::from_utf8_lossy(&bytes).into_owned()))
            .map_err(ConnectorError::retryable)
    }

    fn save(&self, positions: &str) -> Result<(), ConnectorError> {
        self.0
            .write("kinesis-positions.json", positions.as_bytes())
            .map_err(ConnectorError::retryable)
    }
}

/// `scope` names the stream for the sinks' object names and deduplication keys (see
/// [`sink_scope`]).
pub(crate) fn sink(
    service: &Service,
    scope: &str,
    connector: &Connector,
) -> Result<Arc<dyn Sink>, ConnectorError> {
    let rendered = settings(service, connector);
    match connector.kind {
        ConnectorKind::Stdout => Ok(Arc::new(StdoutSink)),
        ConnectorKind::Http => Ok(Arc::new(mage_connector_http::HttpSink::new(
            &rendered, scope,
        )?)),
        ConnectorKind::Feast => Ok(Arc::new(mage_connector_http::FeastSink::new(
            &rendered, scope,
        )?)),
        ConnectorKind::Amplitude => Ok(Arc::new(mage_connector_http::AmplitudeSink::new(
            &rendered, scope,
        )?)),
        #[cfg(feature = "kafka")]
        ConnectorKind::Kafka => Ok(Arc::new(mage_connector_kafka::KafkaSink::new(&rendered)?)),
        #[cfg(feature = "rabbitmq")]
        ConnectorKind::Rabbitmq => Ok(Arc::new(mage_connector_rabbitmq::RabbitSink::new(
            &rendered, scope,
        )?)),
        #[cfg(feature = "clickhouse")]
        ConnectorKind::Clickhouse => Ok(Arc::new(mage_connector_clickhouse::ClickHouseSink::new(
            &rendered, scope,
        )?)),
        #[cfg(feature = "postgres")]
        ConnectorKind::Postgres => Ok(Arc::new(mage_connector_postgres::PgSink::new(&rendered)?)),
        #[cfg(feature = "mysql")]
        ConnectorKind::Mysql => Ok(Arc::new(mage_connector_mysql::sink::MySqlSink::new(
            &rendered,
        )?)),
        #[cfg(feature = "mssql")]
        ConnectorKind::Mssql => Ok(Arc::new(mage_connector_mssql::sink::MsSqlSink::new(
            &rendered,
        )?)),
        #[cfg(feature = "kinesis")]
        ConnectorKind::Kinesis => Ok(Arc::new(mage_connector_kinesis::KinesisSink::new(
            &rendered,
        )?)),
        #[cfg(feature = "object-store")]
        ConnectorKind::ObjectStorage => Ok(Arc::new(mage_connector_objectstore::ObjectSink::new(
            &rendered, scope,
        )?)),
        #[cfg(feature = "mongodb")]
        ConnectorKind::Mongodb => Ok(Arc::new(mage_connector_mongodb::MongoSink::new(&rendered)?)),
        #[cfg(feature = "pubsub")]
        ConnectorKind::Pubsub => Ok(Arc::new(mage_connector_pubsub::PubSubSink::new(&rendered)?)),
        #[cfg(feature = "search")]
        ConnectorKind::Search => Ok(Arc::new(mage_connector_search::SearchSink::new(&rendered)?)),
        #[cfg(feature = "influxdb")]
        ConnectorKind::Influxdb => Ok(Arc::new(mage_connector_influxdb::InfluxDbSink::new(
            &rendered,
        )?)),
        #[cfg(feature = "iceberg")]
        ConnectorKind::Iceberg => Ok(Arc::new(mage_connector_iceberg::IcebergSink::new(
            &rendered, scope,
        )?)),
        #[cfg(feature = "delta")]
        ConnectorKind::Delta => Ok(Arc::new(mage_connector_delta::DeltaSink::new(
            &rendered, scope,
        )?)),
        #[cfg(feature = "activemq")]
        ConnectorKind::Activemq => Ok(Arc::new(mage_connector_activemq::ActiveMqSink::new(
            &rendered,
        )?)),
        #[cfg(feature = "nats")]
        ConnectorKind::Nats => Ok(Arc::new(mage_connector_nats::NatsSink::new(
            &rendered, scope,
        )?)),
        #[cfg(feature = "ibm-mq")]
        ConnectorKind::IbmMq => Ok(Arc::new(mage_connector_ibmmq::MqSink::new(
            &rendered, scope,
        )?)),
        // Kafka without the kafka feature; with it, every kind has its own arm.
        #[allow(unreachable_patterns)]
        kind => Err(ConnectorError::fatal(format!(
            "this service cannot write a {} sink: {}",
            kind.as_str(),
            unavailable(kind)
        ))),
    }
}

/// Whether this build has the connector: an engine without it can only refuse the stream.
pub(crate) fn compiled(kind: ConnectorKind) -> bool {
    match kind {
        ConnectorKind::Kafka => cfg!(feature = "kafka"),
        ConnectorKind::Rabbitmq => cfg!(feature = "rabbitmq"),
        ConnectorKind::IbmMq => cfg!(feature = "ibm-mq"),
        ConnectorKind::Nats => cfg!(feature = "nats"),
        ConnectorKind::Mongodb => cfg!(feature = "mongodb"),
        ConnectorKind::ObjectStorage => cfg!(feature = "object-store"),
        ConnectorKind::Postgres => cfg!(feature = "postgres"),
        ConnectorKind::Clickhouse => cfg!(feature = "clickhouse"),
        ConnectorKind::Sqs => cfg!(feature = "sqs"),
        ConnectorKind::Pubsub => cfg!(feature = "pubsub"),
        ConnectorKind::Activemq => cfg!(feature = "activemq"),
        ConnectorKind::Search => cfg!(feature = "search"),
        ConnectorKind::Influxdb => cfg!(feature = "influxdb"),
        ConnectorKind::Iceberg => cfg!(feature = "iceberg"),
        ConnectorKind::Delta => cfg!(feature = "delta"),
        ConnectorKind::Mysql => cfg!(feature = "mysql"),
        ConnectorKind::Kinesis => cfg!(feature = "kinesis"),
        ConnectorKind::Mssql => cfg!(feature = "mssql"),
        ConnectorKind::Http
        | ConnectorKind::Python
        | ConnectorKind::Stdout
        | ConnectorKind::Feast
        | ConnectorKind::Amplitude => true,
    }
}

pub(crate) fn unavailable(kind: ConnectorKind) -> &'static str {
    match kind {
        ConnectorKind::Kafka => "it was built without Kafka; build it with the kafka feature",
        ConnectorKind::Rabbitmq => {
            "it was built without RabbitMQ; build it with the rabbitmq feature"
        }
        ConnectorKind::IbmMq => "it was built without IBM MQ; build it with the ibm-mq feature",
        ConnectorKind::Nats => "it was built without NATS; build it with the nats feature",
        ConnectorKind::Mongodb => "it was built without MongoDB; build it with the mongodb feature",
        ConnectorKind::ObjectStorage => {
            "it was built without object storage; build it with the object-store feature"
        }
        ConnectorKind::Postgres => {
            "it was built without PostgreSQL; build it with the postgres feature"
        }
        ConnectorKind::Clickhouse => {
            "it was built without ClickHouse; build it with the clickhouse feature"
        }
        ConnectorKind::Sqs => "it was built without SQS; build it with the sqs feature",
        ConnectorKind::Pubsub => "it was built without Pub/Sub; build it with the pubsub feature",
        ConnectorKind::Activemq => {
            "it was built without ActiveMQ; build it with the activemq feature"
        }
        ConnectorKind::Search => {
            "it was built without Elasticsearch and OpenSearch; build it with the search feature"
        }
        ConnectorKind::Influxdb => {
            "it was built without InfluxDB; build it with the influxdb feature"
        }
        ConnectorKind::Iceberg => "it was built without Iceberg; build it with the iceberg feature",
        ConnectorKind::Delta => "it was built without Delta Lake; build it with the delta feature",
        ConnectorKind::Mysql => "it was built without MySQL; build it with the mysql feature",
        ConnectorKind::Kinesis => "it was built without Kinesis; build it with the kinesis feature",
        ConnectorKind::Mssql => "it was built without SQL Server; build it with the mssql feature",
        ConnectorKind::Http => "HTTP is built in",
        ConnectorKind::Python => "it runs in the stream's Python worker",
        ConnectorKind::Stdout | ConnectorKind::Feast | ConnectorKind::Amplitude => {
            "it is a sink only"
        }
    }
}
