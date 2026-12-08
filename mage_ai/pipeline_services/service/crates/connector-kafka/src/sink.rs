//! The Kafka sink: batches produced with their keys and headers, delivery awaited.

use super::*;

pub struct KafkaSink {
    pub(crate) producer: Arc<FutureProducer<SinkContext>>,
    pub(crate) topic: String,
    pub(crate) timeout: Duration,
    /// Ends the broker watch.
    pub(crate) stop: Arc<AtomicBool>,
}

/// Producer settings a sink's `librdkafka` settings can change.
pub(crate) const SINK_DEFAULTS: &[(&str, &str)] =
    &[("linger.ms", "5"), ("compression.type", "lz4")];

impl KafkaSink {
    pub fn new(config: &Value) -> Result<KafkaSink, ConnectorError> {
        let topic = text(config, "topic")
            .ok_or_else(|| ConnectorError::fatal("Kafka sink settings need topic."))?;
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
            |producer: &FutureProducer<SinkContext>, topic| {
                broker_answers(producer.client(), topic)
            },
            |producer: &FutureProducer<SinkContext>, servers| {
                add_brokers(producer.client(), servers);
            },
        )?;
        Ok(KafkaSink {
            producer,
            topic,
            timeout: Duration::from_secs(30),
            stop,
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
            let routed = Routed::of(&message.value);
            let routed = routed.as_ref();
            let mut record = FutureRecord::to(
                routed
                    .and_then(|r| r.topic.as_deref())
                    .unwrap_or(&self.topic),
            )
            .payload(routed.map_or(message.value.as_slice(), |r| r.value))
            .headers(headers);
            match (routed.and_then(|r| r.key.as_deref()), &message.key) {
                (Some(key), _) => record = record.key(key.as_bytes()),
                (None, Some(key)) => record = record.key(key),
                (None, None) => {}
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

    fn capabilities(&self) -> SinkCapabilities {
        SinkCapabilities {
            idempotent: true,
            transactional: false,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::Routed;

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
