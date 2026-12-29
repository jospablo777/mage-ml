# Load a MySQL table into ClickHouse

*Load a million-row MySQL table into ClickHouse with a data integration pipeline, on the engine, and check the table against the source.*

You build a data integration pipeline that loads a MySQL table of a million rows into
ClickHouse, run it, and check the table's columns and rows against the source. It takes
about ten minutes.

## Before you start

- MageML with the integrations: `uv pip install "mage-ml[integrations,mysql]"`. It installs
  the engine (`mage-service`, Linux x86_64 and aarch64, macOS on Apple silicon), which runs
  the MySQL source and the ClickHouse destination.
- Docker, for MySQL and ClickHouse.

## 1. Start MySQL with a source table, and ClickHouse

```bash
docker run -d --name mysql -e MYSQL_ROOT_PASSWORD=mage -p 3306:3306 mysql:8.4
docker run -d --name clickhouse -p 8123:8123 -e CLICKHOUSE_USER=mage \
  -e CLICKHOUSE_PASSWORD=mage clickhouse/clickhouse-server:25.8
sleep 30
docker exec mysql mysql -uroot -pmage -e "
  CREATE DATABASE shop;
  CREATE TABLE shop.orders (id bigint PRIMARY KEY, customer varchar(20),
    amount decimal(12, 2), ordered_at datetime(6), note varchar(64));
  SET SESSION cte_max_recursion_depth = 2000000;
  INSERT INTO shop.orders WITH RECURSIVE n (i) AS (
    SELECT 1 UNION ALL SELECT i + 1 FROM n WHERE i < 1000000)
  SELECT i, CONCAT('c', i % 5000), (i % 10000) / 100.0,
    TIMESTAMP '2026-01-01 00:00:00' + INTERVAL i SECOND, MD5(i) FROM n;"
docker exec clickhouse clickhouse-client --user mage --password mage \
  --query "CREATE DATABASE analytics"
```

## 2. Build the pipeline

Start MageML (`MYSQL_PASSWORD=mage CLICKHOUSE_PASSWORD=mage mage start clickhouse_demo`),
then follow [How to build a data integration pipeline](data-integration-pipeline.md):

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

3. Destination **ClickHouse**, writing the table `orders`, with the record metadata:

   ```yaml
   sqlalchemy_url: "clickhouse+http://mage:{{ env_var('CLICKHOUSE_PASSWORD') }}@localhost:8123/analytics"
   table_name: orders
   add_record_metadata: true
   ```

## 3. Run it

Run the pipeline once (**Run@once** in its triggers). Each of the destination's
`Export data completed.` lines in the block runs' logs has `records_inserted` and
`write_ms`.

## 4. Check the table

```bash
docker exec clickhouse clickhouse-client --user mage --password mage --query "
  SELECT count(), uniqExact(id), sum(amount), min(ordered_at), max(ordered_at),
    countIf(_sdc_received_at IS NULL) FROM analytics.orders"
docker exec clickhouse clickhouse-client --user mage --password mage \
  --query "SHOW CREATE TABLE analytics.orders"
docker exec mysql mysql -uroot -pmage -N -e "
  SELECT count(*), sum(amount), min(ordered_at), max(ordered_at) FROM shop.orders"
```

ClickHouse has 1,000,000 rows of 1,000,000 ids, the sum of `amount` to the cent, and the
first and last `ordered_at` of MySQL; every row has its `_sdc_received_at`. `SHOW CREATE
TABLE` gives a `MergeTree` ordered by `id`: the source's columns by name (`amount` as
`Nullable(Float64)`, `id` as `Int64`, `ordered_at` as `Nullable(DateTime64(6, 'UTC'))`),
then the six `_sdc_` columns. Run the pipeline again and the table has 2,000,000 rows:
each sync appends.

## Clean up

```bash
docker rm -f mysql clickhouse
```

## Next

- [ClickHouse destination](../data-integrations/destinations/clickhouse.md): the URL options,
  types, the date forms read, record metadata, retries.
- [Copy a MySQL table into another database](mysql-rust-sync.md).
