# Faster MySQL syncs on the Rust engine

*Copy a million-row MySQL table into another MySQL database with a data integration pipeline, once with the Python source and destination and once with the engine's Rust ones, and compare.*

You build a data integration pipeline that copies a MySQL table of a million rows into
another database on the same server, run it with the Python programs and then with the Rust
ones, and check that both wrote the same rows. It takes about fifteen minutes.

## Before you start

- MageML with the integrations and the stream engine:
  `uv pip install "mage-ml[integrations,mysql,services]"`. The `services` extra installs
  the engine (Linux x86_64 and aarch64, macOS on Apple silicon); without it MageML uses the
  Python programs.
- Docker, for MySQL.

## 1. Start MySQL with a source table

```bash
docker run -d --name mysql -e MYSQL_ROOT_PASSWORD=mage -p 3306:3306 mysql:8.4
sleep 30
docker exec mysql mysql -uroot -pmage -e "
  CREATE DATABASE shop;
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

Start MageML (`mage start rust_demo`), then follow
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

3. Destination **MySQL**, writing into the database `copy_python`:

```yaml
   database: copy_python
   host: 127.0.0.1
   port: 3306
   username: root
   password: "{{ env_var('MYSQL_PASSWORD') }}"
   table: orders
   ```

## 3. Run it with the Python programs

Stop MageML and start it again with the Python source and destination:

```bash
MAGE_SINGER_RUNTIME=python MYSQL_PASSWORD=mage mage start rust_demo
```

Run the pipeline once (**Run@once** in its triggers). When it completes, open the block
runs: each block's run time is its duration.

## 4. Run it on the Rust engine

Change the destination's `database` to `copy_rust`, and start MageML with the default
runtime:

```bash
MYSQL_PASSWORD=mage mage start rust_demo
```

Run the pipeline again. The source's `Load data for stream orders completed.` line has
`records` and `rows_per_second`, and each of the destination's `Export data completed.`
lines has `records_inserted` and `write_ms`, which the Python programs do not write. To be
sure the Rust programs are the ones that run, start MageML with `MAGE_SINGER_RUNTIME=rust`:
a run that cannot use them fails and says why (an SSH tunnel or `conn_kwargs` in a
configuration keep it on Python).

## 5. Compare the tables

```bash
docker exec mysql mysql -uroot -pmage -e "
  SELECT (SELECT COUNT(*) FROM copy_python.orders) AS python,
         (SELECT COUNT(*) FROM copy_rust.orders) AS rust,
         (SELECT COUNT(*) FROM (
            SELECT id, customer, amount, units, ordered_at, paid, note FROM copy_python.orders
            EXCEPT ALL
            SELECT id, customer, amount, units, ordered_at, paid, note FROM copy_rust.orders
         ) d) AS different;
  SHOW CREATE TABLE copy_rust.orders\G"
```

Both tables have 1,000,000 rows, and `different` is 0. `SHOW CREATE TABLE` gives the same
columns for `copy_python.orders`.

## Clean up

```bash
docker rm -f mysql
```

## Next

- [MySQL source](../data-integrations/sources/mysql.md#the-rust-source) and
  [MySQL destination](../data-integrations/destinations/mysql.md#the-rust-destination): what the
  Rust programs do differently (streamed reads, one transaction per batch, retries) and
  their settings.
- [Faster PostgreSQL syncs on the Rust engine](postgres-rust-destination.md).
