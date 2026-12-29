# Load a PostgreSQL table into Trino

*Copy a PostgreSQL table into a Trino catalog with a data integration pipeline, then upsert changed rows.*

You copy a PostgreSQL table of orders into Trino's `memory` catalog with a data
integration pipeline, then query it in Trino. It takes about ten minutes.

## Before you start

- MageML with the integrations: `uv pip install "mage-ml[integrations]"`. It installs the
  engine (`mage-service`, Linux x86_64 and aarch64, macOS on Apple silicon), which runs the
  PostgreSQL source and the Trino destination.
- Docker, for PostgreSQL and Trino.

## 1. Start PostgreSQL with orders, and Trino

```bash
docker run -d --name postgres -p 5432:5432 -e POSTGRES_PASSWORD=postgres postgres:17
docker run -d --name trino -p 8080:8080 trinodb/trino:483
sleep 20
docker exec postgres psql -U postgres -c "
  CREATE TABLE orders (id bigint PRIMARY KEY, customer text, amount numeric(10, 2),
                       paid boolean, ordered_at timestamptz);
  INSERT INTO orders SELECT i, 'c' || i % 50, i * 1.25, i % 3 <> 0,
                            '2026-01-01'::timestamptz + i * interval '1 minute'
  FROM generate_series(1, 5000) i;"
```

## 2. Build the pipeline

Start MageML (`mage start trino_demo`), then follow
[How to build a data integration pipeline](data-integration-pipeline.md):

1. **New pipeline** → **Data integration**.
2. Source **PostgreSQL**, then select the stream `orders` with the replication method
   `FULL_TABLE`:

   ```yaml
   database: postgres
   host: 127.0.0.1
   port: 5432
   username: postgres
   password: postgres
   schema: public
   ```

3. Destination **Trino**, writing the table `orders` of the schema `shop` in the catalog
   `memory`:

   ```yaml
   host: 127.0.0.1
   port: 8080
   username: mage
   catalog: memory
   connector: memory
   schema: shop
   table: orders
   ```

## 3. Run it and query Trino

Run the pipeline once (**Run@once** in its triggers), then:

```bash
docker exec trino trino --execute "
  SELECT count(*), sum(amount), count_if(paid), min(ordered_at)
  FROM memory.shop.orders"
```

5,000 orders adding up to 15,628,125, 3,334 of them paid. The destination created the
schema and the table: `id` `bigint`, `customer` `varchar`, `amount` `double`, `paid`
`boolean`, `ordered_at` `varchar` (date-times keep their text), and the `_mage_created_at`
and `_mage_updated_at` columns.

With an Iceberg or Delta Lake catalog (`connector: iceberg` or `delta-lake`) and the
stream's unique constraint on `id` with the conflict method `UPDATE`, a later run merges
changed orders into their rows instead of adding them.

## Clean up

```bash
docker rm -f postgres trino
```

## Next

- [Trino destination](../data-integrations/destinations/trino.md): types, upserts, truncation.
