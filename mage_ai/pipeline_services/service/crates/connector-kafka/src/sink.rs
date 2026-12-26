//! The Kafka sink: batches produced with their keys and headers, delivery awaited.

use serde_json::value::RawValue;

use super::*;

pub struct KafkaSink {
    pub(crate) producer: Arc<FutureProducer<SinkContext>>,
    pub(crate) topic: String,
    pub(crate) timeout: Duration,
    /// Ends the broker watch.
    pub(crate) stop: Arc<AtomicBool>,
    pub(crate) writing: Writing,
}

/// How a sink takes its messages apart (`key` and `envelope` of its settings).
#[derive(Debug)]
pub(crate) struct Writing {
    /// The path of the field that is the message's key, when the settings name one.
    key: Vec<String>,
    /// `{"data": ..., "metadata": ...}` writes its `data`; false writes every message whole.
    envelope: bool,
    /// The source's messages have keys, and the warning about writing without is not out.
    warn_keyless: AtomicBool,
}

impl Writing {
    pub(crate) fn from_config(config: &Value) -> Result<Writing, ConnectorError> {
        let key = match config.get("key") {
            None | Some(Value::Null) => Vec::new(),
            Some(Value::String(path)) if path.split('.').all(|part| !part.is_empty()) => {
                path.split('.').map(String::from).collect()
            }
            Some(other) => {
                return Err(ConnectorError::fatal(format!(
                    "Kafka sink: key is the name of a field of the messages (a.b for a nested \
                     one), not {other}."
                )));
            }
        };
        Ok(Writing {
            key,
            envelope: config
                .get("envelope")
                .and_then(Value::as_bool)
                .unwrap_or(true),
            warn_keyless: AtomicBool::new(false),
        })
    }

    /// The key the settings' field gives a value; None without the setting, the field, or
    /// for a null.
    fn key_of(&self, value: &[u8]) -> Option<Vec<u8>> {
        if self.key.is_empty() {
            return None;
        }
        let mut at: &RawValue = serde_json::from_slice(value).ok()?;
        for name in &self.key {
            let fields: BTreeMap<String, &RawValue> = serde_json::from_str(at.get()).ok()?;
            at = fields.get(name).copied()?;
        }
        match at.get().as_bytes().first()? {
            b'n' => None,
            b'"' => serde_json::from_str::<String>(at.get())
                .ok()
                .map(String::into_bytes),
            _ => Some(at.get().as_bytes().to_vec()),
        }
    }
}

/// Producer settings a sink's `librdkafka` settings can change.
pub(crate) const SINK_DEFAULTS: &[(&str, &str)] =
    &[("linger.ms", "5"), ("compression.type", "lz4")];

impl KafkaSink {
    pub fn new(config: &Value) -> Result<KafkaSink, ConnectorError> {
        let topic = text(config, "topic")
            .ok_or_else(|| ConnectorError::fatal("Kafka sink settings need topic."))?;
        let writing = Writing::from_config(config)?;
        let mut client = client_config(config)?;
        let servers = client
            .get("bootstrap.servers")
            .unwrap_or_default()
            .to_string();
        client
            .set("enable.idempotence", "true")
            .set("acks", "all")
            .set_log_level(rdkafka::config::RDKafkaLogLevel::Debug);
        // Defaults a sink's librdkafka settings can change: they set compression.type to
        // zstd (smaller topics for more CPU) and were overwritten with lz4.
        for (key, value) in SINK_DEFAULTS {
            if client.get(key).is_none() {
                client.set(*key, *value);
            }
        }
        let oauth = OAuth::from_config(config)?;
        let producer: Arc<FutureProducer<SinkContext>> = Arc::new(
            client
                .create_with_context(SinkContext {
                    oauth: oauth.clone(),
                })
                .map_err(connector_error)?,
        );
        oauth::sign_in(producer.client(), oauth.as_deref())?;
        let stop = Arc::new(AtomicBool::new(false));
        watch_brokers(
            "sink",
            Arc::downgrade(&producer),
            topic.clone(),
            servers,
            stop.clone(),
            Watched {
                answers: |producer: &FutureProducer<SinkContext>, topic| {
                    broker_answers(producer.client(), topic)
                },
                add: |producer, servers| add_brokers(producer.client(), servers),
                // A write that cannot be sent fails by itself.
                lost: |_| false,
                report: |_| {},
            },
        )?;
        Ok(KafkaSink {
            producer,
            topic,
            timeout: Duration::from_secs(30),
            stop,
            writing,
        })
    }
}

impl KafkaSink {
    /// Puts every message of the batch in the producer's queue, in order, and returns their
    /// deliveries: queuing each message only after the last was confirmed sent one message
    /// per round trip.
    async fn enqueue(&self, batch: &RecordBatch) -> Result<Vec<DeliveryFuture>, ConnectorError> {
        let messages = read_envelope(batch).map_err(|e| ConnectorError::fatal(e.to_string()))?;
        let mut deliveries = Vec::with_capacity(messages.len());
        let started = std::time::Instant::now();
        for message in &messages {
            let mut headers = OwnedHeaders::new_with_capacity(message.headers.len());
            for h in &message.headers {
                headers = headers.insert(KafkaHeader {
                    key: &h.key,
                    value: Some(&h.value),
                });
            }
            let routed = if self.writing.envelope {
                Routed::of(&message.value)
            } else {
                None
            };
            let routed = routed.as_ref();
            let value = routed.map_or(message.value.as_slice(), |r| r.value);
            // The message's own key first, then the field the settings name, then the key it
            // was read with (a message no block changed).
            let named = self.writing.key_of(value);
            let key = routed
                .and_then(|r| r.key.as_deref())
                .map(str::as_bytes)
                .or(named.as_deref())
                .or(message.key.as_deref());
            if key.is_none() {
                self.warn_keyless();
            }
            let mut record = FutureRecord::to(
                routed
                    .and_then(|r| r.topic.as_deref())
                    .unwrap_or(&self.topic),
            )
            .payload(value)
            .headers(headers);
            if let Some(key) = key {
                record = record.key(key);
            }
            if let Some(time) = routed.and_then(|r| r.time) {
                record = record.timestamp(time);
            }
            loop {
                match self.producer.send_result(record) {
                    Ok(delivery) => {
                        deliveries.push(delivery);
                        break;
                    }
                    // The producer's queue is full: wait for deliveries to make room.
                    Err((KafkaError::MessageProduction(RDKafkaErrorCode::QueueFull), returned))
                        if started.elapsed() < self.timeout =>
                    {
                        record = returned;
                        tokio::time::sleep(Duration::from_millis(2)).await;
                    }
                    Err((error, _)) => return Err(connector_error(error)),
                }
            }
        }
        Ok(deliveries)
    }

    /// Says once that messages go out without a key though the source's have one: Kafka
    /// spreads them over the partitions, and their consumers lose the order per key.
    fn warn_keyless(&self) {
        if self.writing.warn_keyless.swap(false, Ordering::Relaxed) {
            write_log(
                "warn",
                "sink",
                &format!(
                    "messages go to topic {} without a key, though the source's have one: a \
                     block's messages carry none of their own. Name the field that is the key \
                     in the sink's settings (key: customer_id), or return it as metadata.key",
                    self.topic
                ),
            );
        }
    }
}

/// A message as MageML's Kafka sink takes it apart: `{"data": <value>, "metadata":
/// {"dest_topic", "key", "time"}}` writes `data` (the whole message when it has no `data`)
/// to `dest_topic` (the sink's topic otherwise), with `key` as its key and `time` (epoch
/// milliseconds) as its timestamp. Messages without either field are written as they are,
/// and only those that mention one are parsed, their top level alone.
pub(crate) struct Routed<'a> {
    value: &'a [u8],
    topic: Option<String>,
    key: Option<String>,
    time: Option<i64>,
}

impl<'a> Routed<'a> {
    pub(crate) fn of(message: &'a [u8]) -> Option<Routed<'a>> {
        let parsed = mage_stream_ports::message::MageMessage::parse(message)?;
        let metadata = parsed.metadata_object().unwrap_or_default();
        let text = |key: &str| {
            metadata
                .get(key)
                .and_then(Value::as_str)
                .filter(|t| !t.is_empty())
                .map(String::from)
        };
        Some(Routed {
            value: parsed.data_or_whole(),
            topic: text("dest_topic"),
            key: text("key"),
            time: metadata
                .get("time")
                .and_then(|t| t.as_i64().or_else(|| t.as_f64().map(mage_num::f64_to_i64))),
        })
    }
}

pub(crate) async fn delivered(deliveries: Vec<DeliveryFuture>) -> Result<(), ConnectorError> {
    for delivery in deliveries {
        match delivery.await {
            Ok(Ok(_)) => {}
            Ok(Err((error, _))) => return Err(connector_error(error)),
            Err(_) => {
                return Err(ConnectorError::retryable(
                    "Kafka: the producer stopped before confirming a message",
                ));
            }
        }
    }
    Ok(())
}

impl Drop for KafkaSink {
    fn drop(&mut self) {
        self.stop.store(true, Ordering::Relaxed);
    }
}

impl Sink for KafkaSink {
    fn write<'a>(
        &'a self,
        batch: &'a RecordBatch,
        _meta: &'a BatchMeta,
    ) -> BoxFuture<'a, Result<(), ConnectorError>> {
        Box::pin(async move { delivered(self.enqueue(batch).await?).await })
    }

    /// The producer keeps the order of what it was given (idempotence on), so the next
    /// batch is queued while this one's deliveries are confirmed: a batch waited for its
    /// last message's acknowledgement before the next was queued (I-85).
    fn queue<'a>(
        &'a self,
        batch: &'a RecordBatch,
        _meta: &'a BatchMeta,
    ) -> BoxFuture<'a, Result<Confirmation, ConnectorError>> {
        Box::pin(async move {
            let deliveries = self.enqueue(batch).await?;
            Ok(Box::pin(delivered(deliveries)) as Confirmation)
        })
    }

    fn flush(&self) -> BoxFuture<'_, ()> {
        Box::pin(async move {
            let _ = self.producer.flush(Duration::from_secs(10));
        })
    }

    fn source_has_keys(&self) {
        self.writing.warn_keyless.store(true, Ordering::Relaxed);
    }

    fn capabilities(&self) -> SinkCapabilities {
        SinkCapabilities {
            idempotent: true,
            transactional: false,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::{Routed, Writing};
    use serde_json::json;

    #[test]
    fn a_named_field_is_the_key_as_text() {
        let key = |settings: &str, message: &str| {
            Writing::from_config(&json!({"key": settings}))
                .unwrap()
                .key_of(message.as_bytes())
                .map(|k| String::from_utf8(k).unwrap())
        };
        let message = r#"{"id": 7, "customer": {"id": "c-\u00e9", "zone": null}, "ok": true}"#;
        assert_eq!(key("id", message).as_deref(), Some("7"));
        assert_eq!(key("customer.id", message).as_deref(), Some("c-é"));
        assert_eq!(key("ok", message).as_deref(), Some("true"));
        // Nothing to key by.
        assert_eq!(key("customer.zone", message), None);
        assert_eq!(key("customer.name", message), None);
        assert_eq!(key("id.more", message), None);
        assert_eq!(key("id", "plain text"), None);
        // A name with an escape is the same name.
        assert_eq!(key("id", r#"{"\u0069d": "x"}"#).as_deref(), Some("x"));

        assert!(Writing::from_config(&json!({"key": 3})).is_err());
        assert!(Writing::from_config(&json!({"key": "a..b"})).is_err());
        assert!(
            !Writing::from_config(&json!({"envelope": false}))
                .unwrap()
                .envelope
        );
    }

    #[test]
    fn messages_are_taken_apart_as_mageml_does() {
        let routed = Routed::of(
            br#"{"data": {"bees": 23}, "metadata": {"dest_topic": "census", "key": "k",
                 "time": 1693396630163, "partition": 1}}"#,
        )
        .unwrap();
        assert_eq!(routed.value, br#"{"bees": 23}"#);
        assert_eq!(routed.topic.as_deref(), Some("census"));
        assert_eq!(routed.key.as_deref(), Some("k"));
        assert_eq!(routed.time, Some(1_693_396_630_163));

        // data alone: its value, to the sink's topic.
        let routed = Routed::of(br#"{"data": "text"}"#).unwrap();
        assert_eq!(routed.value, br#""text""#);
        assert_eq!((routed.topic, routed.key, routed.time), (None, None, None));

        // metadata without data: the whole message, as MageML's message.get('data', message).
        let message = br#"{"n": 1, "metadata": {"key": "k"}}"#;
        let routed = Routed::of(message).unwrap();
        assert_eq!(routed.value, message);
        assert_eq!(routed.key.as_deref(), Some("k"));
    }

    #[test]
    fn other_messages_are_written_as_they_are() {
        for message in [
            &br#"{"n": 1}"#[..],
            br#"[{"data": 1}]"#,
            br#""data""#,
            b"plain text with \"data\" in it",
            br#"{"nested": {"data": 1}}"#,
        ] {
            assert!(
                Routed::of(message).is_none(),
                "{}",
                String::from_utf8_lossy(message)
            );
        }
    }
}
