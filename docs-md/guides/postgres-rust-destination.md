# Copy a PostgreSQL table into another

*Copy a million-row PostgreSQL table into another schema with a data integration pipeline, on the engine, and check the copy against the source.*

You build a data integration pipeline that copies a PostgreSQL table of a million rows into
another schema, run it, and check the copy against the source. It takes about ten minutes.

## Before you start

- MageML with the integrations: `uv pip install "mage-ml[integrations,postgres]"`. It
  installs the engine (`mage-service`, Linux x86_64 and aarch64, macOS on Apple silicon),
  which runs the PostgreSQL source and destination.
- Docker, for PostgreSQL.

## 1. Start PostgreSQL with a source table

```bash
docker run -d --name postgres -e POSTGRES_PASSWORD=mage -p 5432:5432 postgres:17
sleep 5
docker exec postgres psql -U postgres -c "
  CREATE SCHEMA shop;
  CREATE SCHEMA copy;
  CREATE TABLE shop.orders (id bigint PRIMARY KEY, customer text, amount numeric(12, 2),
    units integer, ordered_at timestamptz, paid boolean, note text);
  INSERT INTO shop.orders SELECT n, 'c' || (n % 5000), (n % 10000) / 100.0, n % 7,
    timestamptz '2026-01-01' + n * interval '1 second', n % 2 = 0, md5(n::text)
    FROM generate_series(1, 1000000) n;"
```

## 2. Build the pipeline

Start MageML (`PGPASSWORD=mage mage start sync_demo`), then follow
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

3. Destination **PostgreSQL**, writing into the schema `copy`:

   ```yaml
   database: postgres
   host: localhost
   port: 5432
   username: postgres
   password: "{{ env_var('PGPASSWORD') }}"
   schema: copy
   table: orders
   ```

## 3. Run it

Run the pipeline once (**Run@once** in its triggers). The source's `Load data for stream
orders completed.` line in the block runs' logs has `rows_per_second`, and each of the
destination's `Export data completed.` lines has `records_inserted` and `write_ms`, the
batch's write time in milliseconds.

## 4. Check the copy

```bash
docker exec postgres psql -U postgres -c "
  SELECT count(*), count(DISTINCT id), sum(amount)::numeric(14, 2), min(ordered_at),
    max(ordered_at) FROM shop.orders
  UNION ALL
  SELECT count(*), count(DISTINCT id), sum(amount)::numeric(14, 2), min(ordered_at),
    max(ordered_at) FROM copy.orders"
```

The two lines are the same: 1,000,000 rows of 1,000,000 ids, the same sum of `amount` and
first and last `ordered_at`. `\d copy.orders` shows `amount` as `numeric` (discovery marks
an exact column, and the destination keeps every digit of it; before 0.9.3 it was `double
precision`) and `ordered_at` as `timestamp with time zone`, then `_mage_created_at` and
`_mage_updated_at`.

## Clean up

```bash
docker rm -f postgres
```

## Next

- [PostgreSQL destination](../data-integrations/destinations/postgresql.md#how-the-destination-writes)
  and [PostgreSQL source](../data-integrations/sources/postgresql.md#how-the-source-reads): one
  transaction per batch, COPY, retries, and their settings.
- [Copy a PostgreSQL table, then its changes](postgres-log-based.md).
