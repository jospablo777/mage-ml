# Faster MySQL syncs on the Rust engine

*Copy a million-row MySQL table into PostgreSQL with a data integration pipeline, once with the Python source and once with the engine's Rust one, and compare.*

You build a data integration pipeline that copies a MySQL table of a million rows into
PostgreSQL, run it with the Python programs and then with the Rust ones, and check that both
wrote the same rows. It takes about fifteen minutes.

## Before you start

- MageML with the integrations and the stream engine:
  `uv pip install "mage-ml[integrations,mysql,postgres,services]"`. The `services` extra
  installs the engine (Linux x86_64 and aarch64, macOS on Apple silicon); without it MageML
  uses the Python programs.
- Docker, for MySQL and PostgreSQL.

## 1. Start MySQL with a source table, and PostgreSQL

```bash
docker run -d --name mysql -e MYSQL_ROOT_PASSWORD=mage -p 3306:3306 mysql:8.4
docker run -d --name postgres -e POSTGRES_PASSWORD=mage -p 5432:5432 postgres:17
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

3. Destination **PostgreSQL**, writing into the schema `copy_python`:

```yaml
   database: postgres
   host: localhost
   port: 5432
   username: postgres
   password: "{{ env_var('PGPASSWORD') }}"
   schema: copy_python
   table: orders
   ```

## 3. Run it with the Python programs

Stop MageML and start it again with the Python source and destination:

```bash
MAGE_SINGER_RUNTIME=python MYSQL_PASSWORD=mage PGPASSWORD=mage mage start rust_demo
```

Run the pipeline once (**Run@once** in its triggers). When it completes, open the source
block's logs: the run time is in the block run's duration.

## 4. Run it on the Rust engine

Change the destination's `schema` to `copy_rust`, and start MageML with the default runtime:

```bash
MYSQL_PASSWORD=mage PGPASSWORD=mage mage start rust_demo
```

Run the pipeline again. The source's `Load data for stream orders completed.` line has
`records` and `rows_per_second`, which the Python source does not write. To be sure the Rust
programs are the ones that run, start MageML with `MAGE_SINGER_RUNTIME=rust`: a run that
cannot use them fails and says why (an SSH tunnel or `conn_kwargs` in the source's
configuration keep it on Python).

## 5. Compare the tables

```bash
docker exec postgres psql -U postgres -c "
  SELECT (SELECT count(*) FROM copy_python.orders) AS python,
         (SELECT count(*) FROM copy_rust.orders) AS rust,
         (SELECT count(*) FROM (
            SELECT id, customer, amount, units, ordered_at, paid, note FROM copy_python.orders
            EXCEPT ALL
            SELECT id, customer, amount, units, ordered_at, paid, note FROM copy_rust.orders
         ) d) AS different"
```

Both tables have 1,000,000 rows, and `different` is 0.

## Clean up

```bash
docker rm -f mysql postgres
```

## Next

- [MySQL source](../data-integrations/sources/mysql.md#the-rust-source): what the Rust source
  does differently (one query per batch, retries that continue after the last row) and
  its settings.
- [Faster PostgreSQL syncs on the Rust engine](postgres-rust-destination.md).
