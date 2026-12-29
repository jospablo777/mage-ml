# Export a PostgreSQL table to Parquet on S3

*Export a million-row PostgreSQL table to Parquet files on S3 with a data integration pipeline, on the engine, and check the files.*

You build a data integration pipeline that exports a PostgreSQL table of a million rows to
Parquet files in an S3 bucket, run it, and check the files against the source. It takes
about ten minutes.

## Before you start

- MageML with the integrations: `uv pip install "mage-ml[integrations,postgres]"`. It
  installs the engine (`mage-service`, Linux x86_64 and aarch64, macOS on Apple silicon),
  which runs the S3 destination.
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

3. Destination **Amazon S3**, writing Parquet under `exports` (put your bucket and region;
   with another S3-compatible store, add its address as `aws_endpoint`):

   ```yaml
   bucket: my-lake
   object_key_path: exports
   file_type: parquet
   aws_region: us-east-1
   aws_access_key_id: "{{ env_var('AWS_ACCESS_KEY_ID') }}"
   aws_secret_access_key: "{{ env_var('AWS_SECRET_ACCESS_KEY') }}"
   ```

## 3. Run it

Start MageML with the database password (`PGPASSWORD=mage mage start rust_demo`) and run
the pipeline once (**Run@once** in its triggers). The destination writes one file per batch
under `exports/orders/`.

## 4. Check the files

```python
import io

import boto3
import pyarrow.parquet as pq

s3 = boto3.client('s3')  # and endpoint_url=... for another store
keys = sorted(o['Key'] for o in s3.list_objects_v2(
    Bucket='my-lake', Prefix='exports/orders/')['Contents'])
parts = [pq.read_table(io.BytesIO(s3.get_object(Bucket='my-lake', Key=k)['Body'].read()))
         for k in keys]
print(len(keys), 'files', sum(t.num_rows for t in parts), 'rows')
print(parts[0].schema)
```

The files hold 1,000,000 rows. `ordered_at` is a UTC timestamp (a `date-time` column),
`details` its JSON text (the source reads `jsonb` as text), and the schema carries pandas'
metadata, so `pandas.read_parquet` gives back the same dtypes.

## Clean up

```bash
docker rm -f postgres
```

Remove `exports/orders` from the bucket.

## Next

- [Amazon S3 destination](../data-integrations/destinations/amazon_s3.md#columns): how columns
  are typed.
- [Copy a PostgreSQL table into Delta Lake](delta-rust-destination.md).
