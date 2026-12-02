# Faster PostgreSQL syncs on the Rust engine

*Sync a million rows from one PostgreSQL table into another with a data integration pipeline, once with the Python source and destination and once with the engine's Rust ones, and compare.*

You build a data integration pipeline that copies a table of a million rows from one
PostgreSQL database into another, run it with the Python source and destination and then with
the Rust ones, and check that both wrote the same rows. It takes about fifteen minutes.

## Before you start

- MageML with the integrations and the stream engine:
  `uv pip install "mage-ml[integrations,postgres,services]"`. The `services` extra installs
  the engine (Linux x86_64 and aarch64, macOS on Apple silicon); without it MageML uses the
  Python destination.
- Docker, for PostgreSQL.

## 1. Start PostgreSQL with a source table

```bash
docker run -d --name postgres -e POSTGRES_PASSWORD=mage -p 5432:5432 postgres:17
docker exec postgres psql -U postgres -c "
  CREATE SCHEMA shop;
  CREATE TABLE shop.orders (id bigint PRIMARY KEY, customer text, amount numeric(12, 2),
    units integer, ordered_at timestamptz, paid boolean, note text);
  INSERT INTO shop.orders SELECT n, 'c' || (n % 5000), (n % 10000) / 100.0, n % 7,
    timestamptz '2026-01-01' + n * interval '1 second', n % 2 = 0, md5(n::text)
    FROM generate_series(1, 1000000) n;"
```

## 2. Build the pipeline

Start MageML (`mage start rust_demo`), then follow
[How to build a data integration pipeline](data-integration-pipeline.md):

1. **New pipeline** → **Data integration**.
2. Source **PostgreSQL**, with this configuration, then select the stream `orders`:

```yaml
   database: postgres
   host: localhost
   port: 5432
   username: postgres
   password: "{{ env_var('PGPASSWORD') }}"
   schema: shop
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

Start MageML with `PGPASSWORD=mage` in its environment.

## 3. Run it with the Python programs

Stop MageML and start it again with the Python source and destination:

```bash
MAGE_SINGER_RUNTIME=python PGPASSWORD=mage mage start rust_demo
```

Run the pipeline once (**Run@once** in its triggers). When it completes, open the
destination block's logs: the run time is in the block run's duration.

## 4. Run it on the Rust engine

Change the destination's `schema` to `copy_rust`, and start MageML with the default runtime:

```bash
PGPASSWORD=mage mage start rust_demo
```

Run the pipeline again. The source and the destination run on the engine now: the
source's `Load data for stream orders completed.` line has `rows_per_second`, and each of
the destination's `Export data completed.` lines has `records_inserted` and `write_ms`, the
batch's write time in milliseconds. To be sure the Rust programs are the ones that run, start
MageML with `MAGE_SINGER_RUNTIME=rust`: a run that cannot use them fails and says why.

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

Both tables have 1,000,000 rows, and `different` is 0: the same columns, types and values.
`\d copy_rust.orders` and `\d copy_python.orders` show the same table.

## Clean up

```bash
docker rm -f postgres
```

## Next

- [PostgreSQL destination](../data-integrations/destinations/postgresql.md#the-rust-destination)
  and [PostgreSQL source](../data-integrations/sources/postgresql.md#the-rust-source): what the
  Rust programs do differently (one transaction per batch, COPY, retries) and their
  settings.
