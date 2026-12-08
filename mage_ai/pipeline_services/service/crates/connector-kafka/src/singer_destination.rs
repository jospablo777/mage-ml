//! The Kafka Singer destination (ADR-0050): what `destinations/kafka` sends, through the
//! engine's Singer driver ([`mage_singer::destination`]).
//!
//! Each record (with `_mage_created_at` and `_mage_updated_at`) is a message whose value is
//! its `json.dumps` and whose key is `str()` of the stream's first key property, as the
//! Python program sends it; keys go to partitions by murmur2, as kafka-python's partitioner
//! sends them. Different on purpose: each batch waits for every replica's acknowledgement
//! (kafka-python waited for the leader only), one request in flight keeps each partition's
//! order through librdkafka's retries, and the connection takes the engine's Kafka settings
//! (`security_protocol`, `sasl_config`, `ssl_config`, `librdkafka`), which the Python
//! program ignored. `api_version` as kafka-python takes it: brokers from 0.10 are asked
//! their version, older ones are told it.

use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use mage_singer::destination::{Records, StreamSchema, Writer};
use mage_singer::{PyValue, SingerError};
use rdkafka::error::{KafkaError, RDKafkaErrorCode};
use rdkafka::producer::{FutureProducer, FutureRecord, Producer};
use rdkafka::util::Timeout;
use tokio::runtime::Handle;

use crate::settings::{apply_librdkafka, client_config};

/// Records per encoding task.
const CHUNK: usize = 4096;
/// How long a message may wait for its acknowledgement, as the Python program waited.
const SEND_TIMEOUT: Duration = Duration::from_secs(60);

pub struct SingerKafka {
    handle: Handle,
    producer: FutureProducer,
    topic: String,
    config: serde_json::Value,
}

fn invalid(message: impl Into<String>) -> SingerError {
    SingerError::Invalid(message.into())
}

fn producer(config: &serde_json::Value) -> Result<FutureProducer, SingerError> {
    let mut client = client_config(config).map_err(|e| invalid(e.message))?;
    client
        .set("acks", "all")
        // One request in flight keeps a partition's order through retries. The idempotent
        // producer did as well, but waited 0.5 to 1 s for its producer id on every run:
        // slower than the Python program on small batches, and on 1M records (1.8 s
        // against 1.3 s).
        .set("enable.idempotence", "false")
        .set("max.in.flight.requests.per.connection", "1")
        .set("partitioner", "murmur2_random")
        .set("message.timeout.ms", SEND_TIMEOUT.as_millis().to_string())
        .set("linger.ms", "5");
    for (key, value) in api_version(config.get("api_version"))? {
        client.set(key, value);
    }
    // The config's own librdkafka properties win over these.
    apply_librdkafka(&mut client, config);
    client
        .create()
        .map_err(|e| invalid(format!("Kafka producer: {e}")))
}

/// kafka-python's `api_version`, the broker's protocol version: a tuple `(0, 10, 1)`, its
/// text, a list or dotted text `0.10.1`; unset, `None` or `auto` asks the broker. librdkafka
/// asks brokers from 0.10 on by itself; an older broker cannot be asked, so it gets the
/// version as `broker.version.fallback` with the request off.
fn api_version(
    value: Option<&serde_json::Value>,
) -> Result<Vec<(&'static str, String)>, SingerError> {
    use serde_json::Value;
    let bad = |text: String| {
        invalid(format!(
            "api_version {text} is not a Kafka version such as (0, 10, 1) or 0.10.1."
        ))
    };
    let parts: Vec<u64> = match value {
        None | Some(Value::Null) => return Ok(Vec::new()),
        Some(Value::Array(items)) => items
            .iter()
            .map(|i| i.as_u64().ok_or_else(|| bad(value.unwrap().to_string())))
            .collect::<Result<_, _>>()?,
        Some(Value::String(text)) => {
            let inner = text
                .trim()
                .trim_start_matches(['(', '['])
                .trim_end_matches([')', ']']);
            if inner.is_empty() || ["auto", "none"].contains(&inner.to_ascii_lowercase().as_str()) {
                return Ok(Vec::new());
            }
            inner
                .split([',', '.'])
                .map(str::trim)
                .filter(|p| !p.is_empty())
                .map(|p| p.parse().map_err(|_| bad(text.clone())))
                .collect::<Result<_, _>>()?
        }
        Some(other) => return Err(bad(other.to_string())),
    };
    if parts.is_empty() || parts.len() > 4 {
        return Err(bad(value
            .map(std::string::ToString::to_string)
            .unwrap_or_default()));
    }
    if parts.as_slice() >= [0, 10].as_slice() {
        return Ok(Vec::new());
    }
    let mut version: Vec<String> = parts.iter().map(u64::to_string).collect();
    while version.len() < 3 {
        version.push("0".into());
    }
    Ok(vec![
        ("api.version.request", "false".into()),
        ("broker.version.fallback", version.join(".")),
    ])
}

impl SingerKafka {
    pub fn connect(handle: Handle, config: &PyValue) -> Result<SingerKafka, SingerError> {
        let json: serde_json::Value = serde_json::from_str(&config.dumps())
            .map_err(|e| invalid(format!("The config: {e}")))?;
        let topic = json
            .get("topic")
            .and_then(serde_json::Value::as_str)
            .filter(|t| !t.trim().is_empty())
            .ok_or_else(|| invalid("The Kafka destination needs topic in its config."))?
            .to_string();
        Ok(SingerKafka {
            handle,
            producer: producer(&json)?,
            topic,
            config: json,
        })
    }

    /// `--test_connection`: the brokers answer and the topic is there.
    pub fn check(&self) -> Result<(), SingerError> {
        let metadata = self
            .producer
            .client()
            .fetch_metadata(Some(&self.topic), Duration::from_secs(30))
            .map_err(|e| SingerError::Retryable(format!("Kafka: {e}")))?;
        match metadata
            .topics()
            .first()
            .and_then(rdkafka::metadata::MetadataTopic::error)
        {
            None => Ok(()),
            Some(e) => Err(invalid(format!("Kafka topic {}: {e:?}", self.topic))),
        }
    }
}

/// A batch's messages for records `start..end`: (key, value).
type Encoded = Vec<(Option<String>, String)>;

fn encode(
    records: &dyn Records,
    start: usize,
    end: usize,
    key_property: Option<&str>,
) -> Result<Encoded, SingerError> {
    (start..end)
        .map(|index| {
            let record = records.record(index)?;
            let key = key_property
                .and_then(|k| record.get(k))
                .filter(|v| !v.is_null())
                .map(PyValue::py_str_any);
            Ok((key, record.dumps()))
        })
        .collect()
}

/// Every record of the batch encoded, in order, on up to 8 threads: a record that fails
/// (preparation, validation) fails the batch before anything is sent, as the SQL writers'
/// transactions leave nothing of it (a topic has no transaction to roll back).
fn encode_all(
    records: &dyn Records,
    key_property: Option<&str>,
) -> Result<Vec<Encoded>, SingerError> {
    let chunks = records.len().div_ceil(CHUNK);
    let workers = std::thread::available_parallelism()
        .map_or(4, std::num::NonZero::get)
        .clamp(1, 8)
        .min(chunks.max(1));
    let failed = AtomicBool::new(false);
    let mut done: Vec<(usize, Result<Encoded, SingerError>)> = std::thread::scope(|scope| {
        let handles: Vec<_> = (0..workers)
            .map(|worker| {
                let failed = &failed;
                scope.spawn(move || {
                    let mut out = Vec::new();
                    for chunk in (worker..chunks).step_by(workers) {
                        if failed.load(Ordering::Relaxed) {
                            break;
                        }
                        let start = chunk * CHUNK;
                        let end = (start + CHUNK).min(records.len());
                        let encoded = encode(records, start, end, key_property);
                        if encoded.is_err() {
                            failed.store(true, Ordering::Relaxed);
                        }
                        out.push((chunk, encoded));
                    }
                    out
                })
            })
            .collect();
        handles
            .into_iter()
            .flat_map(|h| h.join().expect("an encoder panicked"))
            .collect()
    });
    done.sort_by_key(|(chunk, _)| *chunk);
    // The first failure in the batch's order, as a sequential read would report it.
    done.into_iter().map(|(_, encoded)| encoded).collect()
}

/// A failed delivery: a missing topic or a refused message fails at once; the rest (the
/// broker gone, a timeout) is retried, which may send a batch's delivered messages again.
#[allow(
    clippy::needless_pass_by_value,
    reason = "used as map_err(delivery_error)"
)]
fn delivery_error(error: KafkaError) -> SingerError {
    let message = format!("Kafka delivery: {error}");
    match error.rdkafka_error_code() {
        Some(
            RDKafkaErrorCode::UnknownTopicOrPartition
            | RDKafkaErrorCode::UnknownTopic
            | RDKafkaErrorCode::TopicAuthorizationFailed
            | RDKafkaErrorCode::MessageSizeTooLarge
            | RDKafkaErrorCode::InvalidRecord,
        ) => SingerError::Invalid(message),
        _ => SingerError::Retryable(message),
    }
}

impl Writer for SingerKafka {
    fn reconnect(&mut self) -> Result<(), SingerError> {
        self.producer = producer(&self.config)?;
        Ok(())
    }

    fn needs_replication_method(&self) -> bool {
        false
    }

    fn write(
        &mut self,
        stream: &StreamSchema,
        records: &dyn Records,
        _prepare: bool,
        _batch: u64,
    ) -> Result<u64, SingerError> {
        let key_property = stream.key_properties.first().map(String::as_str);
        let (producer, topic, handle) = (&self.producer, self.topic.as_str(), &self.handle);
        let encoded = encode_all(records, key_property)?;
        handle.block_on(async {
            let mut pending = std::collections::VecDeque::new();
            let mut sent = 0u64;
            for (key, value) in encoded.iter().flatten() {
                loop {
                    let mut message = FutureRecord::to(topic).payload(value);
                    if let Some(key) = key {
                        message = message.key(key);
                    }
                    match producer.send_result(message) {
                        Ok(delivery) => {
                            pending.push_back(delivery);
                            break;
                        }
                        // librdkafka's queue is full: wait for the oldest message.
                        Err((KafkaError::MessageProduction(RDKafkaErrorCode::QueueFull), _)) => {
                            match pending.pop_front() {
                                Some(oldest) => {
                                    settle(oldest).await?;
                                    sent += 1;
                                }
                                None => tokio::time::sleep(Duration::from_millis(10)).await,
                            }
                        }
                        Err((e, _)) => return Err(delivery_error(e)),
                    }
                }
            }
            producer
                .flush(Timeout::After(SEND_TIMEOUT))
                .map_err(delivery_error)?;
            while let Some(delivery) = pending.pop_front() {
                settle(delivery).await?;
                sent += 1;
            }
            Ok::<_, SingerError>(sent)
        })
    }
}

async fn settle(delivery: rdkafka::producer::DeliveryFuture) -> Result<(), SingerError> {
    match delivery.await {
        Ok(Ok(_)) => Ok(()),
        Ok(Err((e, _))) => Err(delivery_error(e)),
        Err(_) => Err(SingerError::Retryable(
            "Kafka delivery: the producer stopped.".into(),
        )),
    }
}

#[cfg(test)]
mod tests {

    #[test]
    fn api_version_takes_kafka_python_forms_and_tells_old_brokers_their_version() {
        let versions = |text: &str| api_version(Some(&serde_json::from_str(text).unwrap()));
        for asked in [
            r#""(0, 10, 1)""#,
            r#""0.10.1""#,
            "[2, 8, 0]",
            r#""auto""#,
            "null",
            r#""""#,
        ] {
            assert_eq!(versions(asked).unwrap(), Vec::new(), "{asked}");
        }
        assert_eq!(api_version(None).unwrap(), Vec::new());
        assert_eq!(
            versions(r#""(0, 9)""#).unwrap(),
            vec![
                ("api.version.request", "false".to_string()),
                ("broker.version.fallback", "0.9.0".to_string())
            ]
        );
        assert_eq!(versions("[0, 8, 2, 1]").unwrap()[1].1, "0.8.2.1");
        for wrong in [r#""ten""#, "1.5", "[0, -1]", r#""(0,, x)""#] {
            let error = versions(wrong).unwrap_err().to_string();
            assert!(error.contains("not a Kafka version"), "{wrong}: {error}");
        }
    }
    use super::*;

    #[test]
    fn a_missing_topic_fails_at_once() {
        assert!(
            !delivery_error(KafkaError::MessageProduction(
                RDKafkaErrorCode::UnknownTopicOrPartition
            ))
            .is_retryable()
        );
        assert!(
            delivery_error(KafkaError::MessageProduction(
                RDKafkaErrorCode::MessageTimedOut
            ))
            .is_retryable()
        );
    }
}
