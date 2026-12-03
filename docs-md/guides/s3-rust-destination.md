# Faster S3 exports on the Rust engine

*Export a million-row PostgreSQL table to Parquet files on S3 with a data integration pipeline, once with the Python destination and once with the engine's Rust one, and compare the files.*

You build a data integration pipeline that exports a PostgreSQL table of a million rows to
Parquet files in an S3 bucket, run it with the Python destination and then with the Rust
one, and check that both wrote the same files. It takes about fifteen minutes.

## Before you start

- MageML with the integrations and the stream engine:
  `uv pip install "mage-ml[integrations,postgres,services]"`. The `services` extra installs
  the engine (Linux x86_64 and aarch64, macOS on Apple silicon); without it MageML uses the
  Python destination.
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
    units integer, ordered_at timestamptz, paid boolean, note text, details jsonb);
  INSERT INTO shop.orders SELECT n, 'c' || (n % 5000), (n % 10000) / 100.0, n % 7,
    timestamptz '2026-01-01' + n * interval '1 second', n % 2 = 0, md5(n::text),
    jsonb_build_object('channel', 'web', 'items', n % 4)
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

3. Destination **Amazon S3**, writing Parquet under `exports/python` (put your bucket and
   region; with another S3-compatible store, add its address as `aws_endpoint`):

```yaml
   bucket: my-lake
   object_key_path: exports/python
   file_type: parquet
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

Change the destination's `object_key_path` to `exports/rust`, and start MageML with the
default runtime:

```bash
PGPASSWORD=mage mage start rust_demo
```

Run the pipeline again. To be sure the Rust programs are the ones that run, start MageML
with `MAGE_SINGER_RUNTIME=rust`: a run that cannot use them fails and says why.

## 5. Compare the files

```python
import io

import boto3
import pyarrow.parquet as pq

s3 = boto3.client('s3')  # and endpoint_url=... for another store
tables = {}
for name in ('python', 'rust'):
    keys = sorted(o['Key'] for o in s3.list_objects_v2(
        Bucket='my-lake', Prefix=f'exports/{name}/')['Contents'])
    parts = [pq.read_table(io.BytesIO(s3.get_object(Bucket='my-lake', Key=k)['Body'].read()))
             for k in keys]
    tables[name] = [t.drop_columns(['_mage_created_at', '_mage_updated_at']) for t in parts]
    print(name, len(keys), 'files', sum(t.num_rows for t in parts), 'rows', parts[0].schema)
print('equal:', all(a.equals(b) for a, b in zip(tables['python'], tables['rust'])))
```

Both prefixes hold the same number of files with 1,000,000 rows, the same column types
(`ordered_at` a UTC timestamp, `details` its JSON text, as the source reads `jsonb`),
and `equal: True`.

## Clean up

```bash
docker rm -f postgres
```

Remove `exports/python` and `exports/rust` from the bucket.

## Next

- [Amazon S3 destination](../data-integrations/destinations/amazon_s3.md#columns): how columns
  are typed, and what runs on the Python program.
- [Faster Delta Lake exports on the Rust engine](delta-rust-destination.md).
