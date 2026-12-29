# Export a MySQL table to Kafka

*Send a million-row MySQL table to a Kafka topic with a data integration pipeline, on the engine, and check every message arrived, keyed by its primary key.*

You build a data integration pipeline that sends a MySQL table of a million rows to a Kafka
topic, keyed by its primary key, run it, and check that the topic holds one message per row,
each in the partition its key goes to. It takes about ten minutes.

## Before you start

- MageML with the integrations: `uv pip install "mage-ml[integrations,mysql]"`. It installs
  the engine (`mage-service`, Linux x86_64 and aarch64, macOS on Apple silicon), which runs
  the Kafka destination and the MySQL source.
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
docker exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 \
  --create --topic orders --partitions 3
```

## 2. Build the pipeline

Start MageML (`MYSQL_PASSWORD=mage mage start kafka_demo`), then follow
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

3. Destination **Kafka**, sending to `orders`:

   ```yaml
   bootstrap_server: localhost:9092
   topic: orders
   ```

## 3. Run it

Run the pipeline once (**Run@once** in its triggers). Each of the destination's
`Export data completed.` lines in the block runs' logs has `records_inserted` and
`write_ms`.

## 4. Check the topic

```bash
docker exec kafka /opt/kafka/bin/kafka-get-offsets.sh --bootstrap-server localhost:9092 \
  --topic orders
```

The three partitions' offsets add up to 1,000,000: one message per row. To see a message,
its key (the row's `id`) and its partition:

```bash
docker exec kafka /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server \
  localhost:9092 --topic orders --from-beginning --max-messages 1 \
  --property print.key=true --property print.partition=true
```

The value is the row as JSON, with `_mage_created_at` and `_mage_updated_at`. Run the
pipeline again and each partition's offset doubles: a sync sends every row again, with the
same key to the same partition.

## Clean up

```bash
docker rm -f mysql kafka
```

## Next

- [Kafka destination](../data-integrations/destinations/kafka.md#the-rust-destination): every
  replica's acknowledgement, retries, the engine's Kafka security settings.
- [Copy a MySQL table into another database](mysql-rust-sync.md).
