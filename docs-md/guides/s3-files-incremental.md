# Load new S3 files into PostgreSQL

*Load CSV files from an S3 bucket into PostgreSQL with a data integration pipeline, then load only the files added since.*

You load a folder of CSV files from an S3 bucket (MinIO here) into a PostgreSQL table with an
`INCREMENTAL` stream by `_s3_last_modified`. The first run loads every file; after you add
a file, the next run loads only that one. It takes about ten minutes.

## Before you start

- MageML with the integrations: `uv pip install "mage-ml[integrations]"`. It installs the
  engine (`mage-service`, Linux x86_64 and aarch64, macOS on Apple silicon), which runs the
  S3 source and the PostgreSQL destination.
- Docker, for MinIO and PostgreSQL.

## 1. Start MinIO and PostgreSQL

```bash
docker network create lake
docker run -d --name minio --network lake -p 9000:9000 \
  -e MINIO_ROOT_USER=mage -e MINIO_ROOT_PASSWORD=mage-secret \
  minio/minio server /data
docker run -d --name postgres -p 5432:5432 -e POSTGRES_PASSWORD=postgres postgres:17
```

## 2. Put two days of orders in the bucket

```bash
mkdir -p orders && cd orders
python - <<'EOF'
import csv
import datetime as dt

for day in (1, 2):
    with open(f'2026-01-0{day}.csv', 'w', newline='') as file:
        writer = csv.writer(file)
        writer.writerow(['id', 'customer', 'amount', 'ordered_at'])
        for i in range(5000):
            writer.writerow([day * 100_000 + i, f'c{i % 50}', f'{i % 1000}.25',
                             dt.datetime(2026, 1, day, 8) + dt.timedelta(seconds=i)])
EOF
docker run --rm --network lake -v "$PWD":/files --entrypoint sh minio/mc -c '
  mc alias set lake http://minio:9000 mage mage-secret &&
  mc mb -p lake/shop && mc cp /files/2026-01-01.csv /files/2026-01-02.csv lake/shop/orders/'
cd ..
```

## 3. Build the pipeline

Start MageML (`mage start s3_demo`), then follow
[How to build a data integration pipeline](data-integration-pipeline.md):

1. **New pipeline** → **Data integration**.
2. Source **Amazon S3**, with this configuration, then select the stream `orders` with the
   replication method `INCREMENTAL` and the replication key (bookmark) `_s3_last_modified`:

   ```yaml
   bucket: shop
   prefix: orders/
   aws_endpoint: http://127.0.0.1:9000
   aws_access_key_id: mage
   aws_secret_access_key: mage-secret
   aws_region: us-east-1
   ```

   The columns are typed from the first file: `id` integer, `customer` text, `amount`
   number, `ordered_at` text.

3. Destination **PostgreSQL**, writing the table `orders` of the schema `public`:

   ```yaml
   database: postgres
   host: 127.0.0.1
   port: 5432
   username: postgres
   password: postgres
   schema: public
   table: orders
   ```

## 4. Run it

Run the pipeline once (**Run@once** in its triggers). It loads both files, 10,000 rows, and
keeps the time of the last file it read in the pipeline's state.

## 5. Add a file and run again

```bash
cd orders
python - <<'EOF'
import csv
import datetime as dt

with open('2026-01-03.csv', 'w', newline='') as file:
    writer = csv.writer(file)
    writer.writerow(['id', 'customer', 'amount', 'ordered_at'])
    for i in range(5000):
        writer.writerow([300_000 + i, f'c{i % 50}', f'{i % 1000}.25',
                         dt.datetime(2026, 1, 3, 8) + dt.timedelta(seconds=i)])
EOF
docker run --rm --network lake -v "$PWD":/files --entrypoint sh minio/mc -c '
  mc alias set lake http://minio:9000 mage mage-secret &&
  mc cp /files/2026-01-03.csv lake/shop/orders/'
cd ..
```

Run the pipeline again: it reads only `2026-01-03.csv`, the file written after the kept
time.

## 6. Check the table

```bash
docker exec postgres psql -U postgres -c "
  SELECT COUNT(*), COUNT(DISTINCT id), SUM(amount), COUNT(DISTINCT _s3_last_modified)
  FROM public.orders"
```

15,000 rows, each id once, and three `_s3_last_modified` values, one per file. Run the
pipeline once more without new files and it loads nothing.

## Clean up

```bash
docker rm -f minio postgres && docker network rm lake && rm -r orders
```

## Next

- [Amazon S3 source](../data-integrations/sources/amazon_s3.md): how files are listed and typed.
- [PostgreSQL destination](../data-integrations/destinations/postgresql.md).
