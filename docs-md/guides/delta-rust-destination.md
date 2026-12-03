# Faster Delta Lake exports on the Rust engine

*Copy a million-row PostgreSQL table into a Delta Lake table on S3 with a data integration pipeline, once with the Python destination and once with the engine's Rust one, and compare the tables.*

You build a data integration pipeline that copies a PostgreSQL table of a million rows into
a Delta Lake table on S3, run it with the Python destination and then with the Rust one, and
check that both tables have the same columns and rows. It takes about fifteen minutes.

## Before you start

- MageML with the integrations and the stream engine:
  `uv pip install "mage-ml[integrations,postgres,services]" deltalake`. The `services`
  extra installs the engine (Linux x86_64 and aarch64, macOS on Apple silicon); without it
  MageML uses the Python destination. `deltalake` reads the tables in step 5.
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

3. Destination **Delta Lake (S3)**, writing the table `orders_python` (put your bucket and
   region; with another S3-compatible store, add its address as `aws_endpoint`):

```yaml
   bucket: my-lake
   object_key_path: shop
   table: orders_python
   aws_region: us-east-1
   aws_access_key_id: "{{ env_var('AWS_ACCESS_KEY_ID') }}"
   aws_secret_access_key: "{{ env_var('AWS_SECRET_ACCESS_KEY') }}"
   ```

## 3. Run it with the Python destination

Stop MageML and start it again with the Python programs:

```bash
MAGE_SINGER_RUNTIME=python PGPASSWORD=mage mage start rust_demo
```

Run the pipeline once (**Run@once** in its triggers). When it completes, open the block
runs: each block's run time is its duration.

## 4. Run it on the Rust engine

Change the destination's `table` to `orders_rust`, and start MageML with the default
runtime:

```bash
PGPASSWORD=mage mage start rust_demo
```

Run the pipeline again. To be sure the Rust programs are the ones that run, start MageML
with `MAGE_SINGER_RUNTIME=rust`: a run that cannot use them fails and says why.

## 5. Compare the tables

```python
import pyarrow as pa
from deltalake import DeltaTable

options = {'AWS_REGION': 'us-east-1'}  # and AWS_ENDPOINT_URL for another store
tables = {}
for name in ('orders_python', 'orders_rust'):
    delta = DeltaTable(f's3://my-lake/shop/{name}', storage_options=options)
    data = pa.table(delta.to_pyarrow_dataset().to_table())
    tables[name] = data.drop_columns(['_mage_created_at', '_mage_updated_at']).sort_by('id')
    print(name, data.num_rows, data.schema)
print('equal:', tables['orders_python'].equals(tables['orders_rust']))
```

Both tables have 1,000,000 rows, the same columns with the same types, and `equal: True`.

## Clean up

```bash
docker rm -f postgres
```

Remove `shop/orders_python` and `shop/orders_rust` from the bucket.

## Next

- [Delta Lake (S3) destination](../data-integrations/destinations/delta_lake_s3.md#the-rust-destination):
  columns and types, `overwrite` with partitions, and what the Rust destination does
  differently (one commit per batch, no batch written twice after a lost reply).
- [Faster PostgreSQL syncs on the Rust engine](postgres-rust-destination.md).
