# Faster ClickHouse loads on the Rust engine

*Load a million-row MySQL table into ClickHouse with a data integration pipeline, once with the Python destination and once with the engine's Rust one, and compare the tables.*

You build a data integration pipeline that loads a MySQL table of a million rows into
ClickHouse, run it with the Python programs and then with the Rust ones, and check that
both tables hold the same rows. It takes about fifteen minutes.

## Before you start

- MageML with the integrations and the stream engine:
  `uv pip install "mage-ml[integrations,mysql,services]"`. The `services` extra installs
  the engine (Linux x86_64 and aarch64, macOS on Apple silicon); without it MageML uses the
  Python programs.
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

3. Destination **ClickHouse**, writing the table `orders_python` over HTTP:

```yaml
   sqlalchemy_url: "clickhouse+http://mage:{{ env_var('CLICKHOUSE_PASSWORD') }}@localhost:8123/analytics"
   table_name: orders_python
   ```

## 3. Run it with the Python programs

Stop MageML and start it again with the Python source and destination:

```bash
MAGE_SINGER_RUNTIME=python MYSQL_PASSWORD=mage CLICKHOUSE_PASSWORD=mage mage start rust_demo
```

Run the pipeline once (**Run@once** in its triggers). When it completes, open the block
runs: each block's run time is its duration.

## 4. Run it on the Rust engine

Change the destination's `table_name` to `orders_rust`, and start MageML with the default
runtime:

```bash
MYSQL_PASSWORD=mage CLICKHOUSE_PASSWORD=mage mage start rust_demo
```

Run the pipeline again. Each of the destination's `Export data completed.` lines has
`records_inserted` and `write_ms`. To be sure the Rust programs are the ones that run,
start MageML with `MAGE_SINGER_RUNTIME=rust`: a run that cannot use them fails and says why.

## 5. Compare the tables

```bash
docker exec clickhouse clickhouse-client --user mage --password mage --query "
  SELECT
    (SELECT count() FROM analytics.orders_python) AS python,
    (SELECT count() FROM analytics.orders_rust) AS rust,
    (SELECT count() FROM (SELECT * FROM analytics.orders_python
                          EXCEPT SELECT * FROM analytics.orders_rust)) AS different"
docker exec clickhouse clickhouse-client --user mage --password mage \
  --query "SHOW CREATE TABLE analytics.orders_rust"
```

Both tables have 1,000,000 rows, and `different` is 0. `SHOW CREATE TABLE` gives the same
columns and keys for `orders_python`.

## Clean up

```bash
docker rm -f mysql clickhouse
```

## Next

- [ClickHouse destination](../data-integrations/destinations/clickhouse.md#the-rust-destination):
  what the Rust destination does differently (larger inserts, retries, the date forms it
  reads) and when the Python one runs instead.
- [Faster MySQL syncs on the Rust engine](mysql-rust-sync.md).
