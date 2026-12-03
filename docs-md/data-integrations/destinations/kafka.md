# Kafka

*How to configure Apache Kafka as a destination in MageML to publish JSON records to a Kafka topic using optional message keys.*

![Kafka logo](https://upload.wikimedia.org/wikipedia/commons/thumb/5/53/Apache_kafka_wordtype.svg/2560px-Apache_kafka_wordtype.svg.png)

---

## Overview

Use **Apache Kafka** as a destination in MageML to stream records from your pipeline into Kafka topics in real time. Each record is serialized as a JSON object and sent to the configured `bootstrap_server`.

If a `Key Property` is defined in the Source Schema, MageML uses the corresponding field value as the Kafka message key. This enables partitioned message routing for downstream systems that rely on message keys.

This is ideal for:
- Real-time data streaming
- Event-driven microservices
- Kafka-based data pipelines and messaging queues

---

## Configuration Parameters

| Key               | Description                                                                                           | Default | Required |
|--------------------|-------------------------------------------------------------------------------------------------------|---------|----------|
| `bootstrap_server` | Comma-separated list of Kafka brokers with ports (e.g., `kafka:9093`, `broker1:9092,broker2:9092`).   | None    | ✅        |
| `topic`            | Kafka topic to publish messages to.                                                                  | None    | ✅        |
| `api_version`      | *(Optional)* Kafka API version to use. If unspecified, the client detects the server version.        | None    | ❌        |

---

## Notes

- Records are serialized as **JSON** using the [Kafka Python client](https://kafka-python.readthedocs.io/en/master/).
- To set Kafka message keys, define a `Key Property` in your source schema.
- You can explicitly set the `api_version` to match your Kafka broker version if needed.
- Compatible with self-hosted Kafka, Confluent Cloud, Amazon MSK, and other Kafka-compatible platforms.

---

## The Rust destination

With the stream engine installed (`uv pip install "mage-ml[services]"`), MageML sends to
Kafka with the engine's Rust program instead of the Python one. Each message has the same
key, value and partition as before. Measured on 1M records into a topic of 3 partitions
(Kafka 4.1 in Docker, Apple silicon):

| | Python | Rust |
| --- | --- | --- |
| 1M records | 36.0 s, 3.5 GB | 2.6 s, 680 MB |
| 10 records | 0.30 s, 60 MB | 0.13 s, 19 MB |

- Each batch waits until every replica has acknowledged its messages; the Python program
  waited for the partition leader only. Messages keep their order in each partition
  through retries. A retry after a lost acknowledgement can deliver a message twice, as
  with any Kafka producer that is not transactional.
- A broker that is down or restarting is waited for, up to 60 seconds per message, where
  the Python program failed at once. A batch that still fails is sent again on a new
  producer after 1, 2, 4, 8 and 16 seconds (`MAGE_SINGER_RETRIES`,
  `MAGE_SINGER_RETRY_SECONDS`); messages the broker already took may then arrive twice.
- A missing topic or a message the broker refuses fails at once, with Kafka's reason.
- The connection also reads the stream engine's Kafka settings: `security_protocol`,
  `sasl_config` (`mechanism`, `username`, `password`), `ssl_config` (`cafile`,
  `certfile`, `keyfile`, `password`, `check_hostname`) and `librdkafka` (any librdkafka
  property). `api_version` is not needed: the client and the broker agree on one.

`MAGE_SINGER_RUNTIME` chooses: `auto` (the default), `rust` or `python`. The [Rust Kafka

---

## Example Configuration

```yaml
bootstrap_server: broker1.kafka.internal:9092,broker2.kafka.internal:9092
topic: mage_data_stream
api_version: (0, 10, 1)
```

---

## Related Resources

- [Apache Kafka Documentation](https://kafka.apache.org/documentation/)
- [Kafka Python Client (kafka-python)](https://kafka-python.readthedocs.io/en/master/)
- [Confluent Kafka Topic Design](https://developer.confluent.io/learn/kafka/topic-design/)
