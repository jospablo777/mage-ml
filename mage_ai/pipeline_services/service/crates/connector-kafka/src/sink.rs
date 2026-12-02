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
        let producer: Arc<FutureProducer<SinkContext>> = Arc::new(
            client
                .create_with_context(SinkContext)
                .map_err(connector_error)?,
        );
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
                add_brokers(producer.client(), servers)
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
            let mut record = FutureRecord::to(&self.topic)
                .payload(&message.value)
                .headers(headers);
            if let Some(key) = &message.key {
                record = record.key(key);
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
