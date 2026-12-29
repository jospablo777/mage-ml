# Copy a MySQL table into another database

*Copy a million-row MySQL table into another database with a data integration pipeline, on the engine, and check the copy against the source.*

You build a data integration pipeline that copies a MySQL table of a million rows into
another database on the same server, run it, and check the copy against the source. It
takes about ten minutes.

## Before you start

- MageML with the integrations: `uv pip install "mage-ml[integrations,mysql]"`. It installs
  the engine (`mage-service`, Linux x86_64 and aarch64, macOS on Apple silicon), which runs
  the MySQL source and destination.
- Docker, for MySQL.

## 1. Start MySQL with a source table

```bash
docker run -d --name mysql -e MYSQL_ROOT_PASSWORD=mage -p 3306:3306 mysql:8.4
sleep 30
docker exec mysql mysql -uroot -pmage -e "
  CREATE DATABASE shop;
  CREATE DATABASE copy;
  CREATE TABLE shop.orders (id bigint PRIMARY KEY, customer varchar(20),
    amount decimal(12, 2), units int, ordered_at datetime(6), paid tinyint(1),
    note varchar(64));
  SET SESSION cte_max_recursion_depth = 2000000;
  INSERT INTO shop.orders WITH RECURSIVE n (i) AS (
    SELECT 1 UNION ALL SELECT i + 1 FROM n WHERE i < 1000000)
  SELECT i, CONCAT('c', i % 5000), (i % 10000) / 100.0, i % 7,
    TIMESTAMP '2026-01-01 00:00:00' + INTERVAL i SECOND, i % 2, MD5(i) FROM n;"
```

## 2. Build the pipeline

Start MageML (`MYSQL_PASSWORD=mage mage start sync_demo`), then follow
[How to build a data integration pipeline](data-integration-pipeline.md):

1. **New pipeline** → **Data integration**.
2. Source **MySQL**, with this configuration, then select the stream `orders`:

   ```yaml
   database: shop
   host: 127.0.0.1
   port: 3306
   username: root
   password: "{{ env_var('MYSQL_PASSWORD') }}"
   ```

3. Destination **MySQL**, writing into the database `copy`:

   ```yaml
   database: copy
   host: 127.0.0.1
   port: 3306
   username: root
   password: "{{ env_var('MYSQL_PASSWORD') }}"
   table: orders
   ```

## 3. Run it

Run the pipeline once (**Run@once** in its triggers). The source's `Load data for stream
orders completed.` line in the block runs' logs has `records` and `rows_per_second`, and
each of the destination's `Export data completed.` lines has `records_inserted` and
`write_ms`.

## 4. Check the copy

```bash
docker exec mysql mysql -uroot -pmage -e "
  SELECT COUNT(*), COUNT(DISTINCT id), CAST(SUM(amount) AS DECIMAL(14, 2)), MIN(ordered_at),
    MAX(ordered_at) FROM shop.orders
  UNION ALL
  SELECT COUNT(*), COUNT(DISTINCT id), CAST(SUM(amount) AS DECIMAL(14, 2)), MIN(ordered_at),
    MAX(ordered_at) FROM copy.orders"
```

The two lines are the same: 1,000,000 rows of 1,000,000 ids, the same sum of `amount` and
first and last `ordered_at`. `SHOW CREATE TABLE copy.orders` shows `amount` as `double`
(Singer has one number type) and `ordered_at` as `datetime(6)`, then `_mage_created_at` and
`_mage_updated_at`.

## Clean up

```bash
docker rm -f mysql
```

## Next

- [MySQL source](../data-integrations/sources/mysql.md#how-the-source-reads) and
  [MySQL destination](../data-integrations/destinations/mysql.md#how-the-destination-writes):
  streamed reads, one transaction per batch, retries, and their settings.
- [Sync MySQL through an SSH bastion](mysql-ssh-tunnel.md).
