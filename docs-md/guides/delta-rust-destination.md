# Copy a PostgreSQL table into Delta Lake

*Copy a million-row PostgreSQL table into a Delta Lake table on S3 with a data integration pipeline, on the engine, and check the table.*

You build a data integration pipeline that copies a PostgreSQL table of a million rows into
a Delta Lake table on S3, run it, and check the table's columns and rows against the source.
It takes about ten minutes.

## Before you start

- MageML with the integrations: `uv pip install "mage-ml[integrations,postgres]" deltalake`.
  It installs the engine (`mage-service`, Linux x86_64 and aarch64, macOS on Apple silicon),
  which runs the Delta Lake destination. `deltalake` reads the table in step 4.
- Docker, for PostgreSQL.
- An S3 bucket you can write to, and an access key for it. Any S3-compatible store works:
  give its address as `aws_endpoint` in step 2.

## 1. Start PostgreSQL with a source table

```bash
docker run -d --name postgres -e POSTGRES_PASSWORD=mage -p 5432:5432 postgres:17
sleep 5
docker exec postgres psql -U postgres -c "
  CREATE SCHEMA shop;
  CREATE TABLE shop.orders (id bigint PRIMARY KEY, customer text, amount double precision,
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

3. Destination **Delta Lake (S3)**, writing the table `orders` (put your bucket and region;
   with another S3-compatible store, add its address as `aws_endpoint`):

```yaml
   bucket: my-lake
   object_key_path: shop
   table: orders
   aws_region: us-east-1
   aws_access_key_id: "{{ env_var('AWS_ACCESS_KEY_ID') }}"
   aws_secret_access_key: "{{ env_var('AWS_SECRET_ACCESS_KEY') }}"
   ```

## 3. Run it

Start MageML with the database password (`PGPASSWORD=mage mage start rust_demo`) and run
the pipeline once (**Run@once** in its triggers). Each of the destination's
`Export data completed.` lines in the block runs' logs has `records_inserted` and
`write_ms`.

## 4. Check the table

```python
import pyarrow as pa
from deltalake import DeltaTable

options = {'AWS_REGION': 'us-east-1'}  # and AWS_ENDPOINT_URL for another store
table = DeltaTable('s3://my-lake/shop/orders', storage_options=options)
data = pa.table(table.to_pyarrow_dataset().to_table())
print(data.num_rows, data.schema)
print(data.sort_by('id').slice(0, 1).to_pylist())
```

The table has 1,000,000 rows and the source's columns: `id` and `units` as long, `amount`
as double, `paid` as boolean, `customer`, `ordered_at` and `note` as text, then
`_mage_created_at` and `_mage_updated_at`. Run the pipeline again and it has 2,000,000:
the default `mode` appends; `mode: overwrite` replaces the table on each sync.

## Clean up

```bash
docker rm -f postgres
```

Remove `shop/orders` from the bucket.

## Next

- [Delta Lake (S3) destination](../data-integrations/destinations/delta_lake_s3.md#the-rust-destination):
  columns and types, `overwrite` with partitions, one commit per batch, no batch written
  twice after a lost reply.
- [Faster PostgreSQL syncs on the Rust engine](postgres-rust-destination.md).
