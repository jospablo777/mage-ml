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

- Each record is a message whose value is its JSON.
- To set Kafka message keys, define a `Key Property` in your source schema.
- You can explicitly set the `api_version` to match your Kafka broker version if needed.
- Compatible with self-hosted Kafka, Confluent Cloud, Amazon MSK, and other Kafka-compatible platforms.

---

## The Rust destination

This destination runs on the engine (`mage-service`), which `uv pip install
"mage-ml[integrations]"` installs on Linux x86_64 and aarch64 and macOS on Apple silicon;
elsewhere run MageML in Docker. MageML's Python program was removed once the engine's
matched it: each message has the key, value and partition the
Python program gave it. Compared with it on 1M records into a topic of 3 partitions (Kafka
4.1 in Docker, Apple silicon):

| | Python program (removed) | Engine |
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
  property).
- `api_version` takes kafka-python's forms (`(0, 10, 1)`, `0.10.1`, a list). Brokers from
  0.10 on are asked their version, so it changes nothing there; an older broker cannot
  be asked and is told this version. `auto` or none asks the broker.

The [Kafka export tutorial](../../guides/kafka-rust-destination.md) exports a million rows to a
topic and checks the messages.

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
- [Confluent Kafka Topic Design](https://developer.confluent.io/learn/kafka/topic-design/)
