# Faster Kafka exports on the Rust engine

*Send a million-row MySQL table to a Kafka topic with a data integration pipeline, once with the Python destination and once with the engine's Rust one, and compare the messages.*

You build a data integration pipeline that sends a MySQL table of a million rows to a Kafka
topic, keyed by its primary key, run it with the Python destination and then with the Rust
one, and check that both topics hold the same messages in the same partitions. It takes
about fifteen minutes.

## Before you start

- MageML with the integrations and the stream engine:
  `uv pip install "mage-ml[integrations,mysql,services]"`. The `services` extra installs
  the engine (Linux x86_64 and aarch64, macOS on Apple silicon); without it MageML uses the
  Python programs.
- Docker, for MySQL and Kafka.

## 1. Start MySQL with a source table, and Kafka

```bash
docker run -d --name mysql -e MYSQL_ROOT_PASSWORD=mage -p 3306:3306 mysql:8.4
docker run -d --name kafka -p 9092:9092 apache/kafka:4.1.0
sleep 30
docker exec mysql mysql -uroot -pmage -e "
  CREATE DATABASE shop;
  CREATE TABLE shop.orders (id bigint PRIMARY KEY, customer varchar(20),
    amount decimal(12, 2), note varchar(64));
  SET SESSION cte_max_recursion_depth = 2000000;
  INSERT INTO shop.orders WITH RECURSIVE n (i) AS (
    SELECT 1 UNION ALL SELECT i + 1 FROM n WHERE i < 1000000)
  SELECT i, CONCAT('c', i % 5000), (i % 10000) / 100.0, MD5(i) FROM n;"
for topic in orders_python orders_rust; do
  docker exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 \
    --create --topic $topic --partitions 3
done
```

## 2. Build the pipeline

Start MageML (`mage start rust_demo`), then follow
[How to build a data integration pipeline](data-integration-pipeline.md):

1. **New pipeline** → **Data integration**.
2. Source **MySQL**, with this configuration, then select the stream `orders` with `id`
   as its key property:

```yaml
   database: shop
   host: 127.0.0.1
   port: 3306
   username: root
   password: "{{ env_var('MYSQL_PASSWORD') }}"
   ```

3. Destination **Kafka**, sending to `orders_python`:

```yaml
   bootstrap_server: localhost:9092
   topic: orders_python
   ```

## 3. Run it with the Python programs

Stop MageML and start it again with the Python source and destination:

```bash
MAGE_SINGER_RUNTIME=python MYSQL_PASSWORD=mage mage start rust_demo
```

Run the pipeline once (**Run@once** in its triggers). When it completes, open the block
runs: each block's run time is its duration.

## 4. Run it on the Rust engine

Change the destination's `topic` to `orders_rust`, and start MageML with the default
runtime:

```bash
MYSQL_PASSWORD=mage mage start rust_demo
```

Run the pipeline again. Each of the destination's `Export data completed.` lines has
`records_inserted` and `write_ms`. To be sure the Rust programs are the ones that run,
start MageML with `MAGE_SINGER_RUNTIME=rust`: a run that cannot use them fails and says why.

## 5. Compare the topics

```bash
for topic in orders_python orders_rust; do
  docker exec kafka /opt/kafka/bin/kafka-get-offsets.sh --bootstrap-server localhost:9092 \
    --topic $topic
done
```

Both topics have the same count in each partition, adding up to 1,000,000: a key goes to
the same partition from either program. To see a message and its key:

```bash
docker exec kafka /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server \
  localhost:9092 --topic orders_rust --from-beginning --max-messages 1 \
  --property print.key=true --property print.partition=true
```

## Clean up

```bash
docker rm -f mysql kafka
```

## Next

- [Kafka destination](../data-integrations/destinations/kafka.md#the-rust-destination): what the
  Rust destination does differently (every replica's acknowledgement, retries, the
  engine's Kafka security settings).
- [Faster MySQL syncs on the Rust engine](mysql-rust-sync.md).
