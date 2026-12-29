# Load new SFTP files into PostgreSQL

*Load CSV exports from an SFTP server into PostgreSQL with a data integration pipeline, then load only the files added since.*

You load daily CSV exports from an SFTP server into a PostgreSQL table. The first run loads
every file; after a new export arrives, the next run loads only that one, from the time of
the last file it read. It takes about ten minutes.

## Before you start

- MageML with the integrations: `uv pip install "mage-ml[integrations]"`. It installs the
  engine (`mage-service`, Linux x86_64 and aarch64, macOS on Apple silicon), which runs the
  SFTP source and the PostgreSQL destination.
- Docker, for the SFTP server and PostgreSQL.

## 1. Write two days of exports and start the servers

The SFTP server serves the folder `exports` of your machine to the user `mage`.

```bash
mkdir -p exports
python - <<'EOF'
import csv
import datetime as dt

for day in (1, 2):
    with open(f'exports/orders_2026-01-0{day}.csv', 'w', newline='') as file:
        writer = csv.writer(file)
        writer.writerow(['id', 'customer', 'amount', 'ordered_at'])
        for i in range(2000):
            writer.writerow([day * 100_000 + i, f'c{i % 50}', f'{i % 1000}.25',
                             dt.datetime(2026, 1, day, 8) + dt.timedelta(seconds=i)])
EOF
docker run -d --name sftp -p 2222:22 -v "$PWD/exports:/home/mage/exports" \
  atmoz/sftp:alpine mage:mage-pass:1001
docker run -d --name postgres -p 5432:5432 -e POSTGRES_PASSWORD=postgres postgres:17
```

## 2. Build the pipeline

Start MageML (`mage start sftp_demo`), then follow
[How to build a data integration pipeline](data-integration-pipeline.md):

1. **New pipeline** → **Data integration**.
2. Source **SFTP**, with this configuration, then select the stream `orders`:

   ```yaml
   host: 127.0.0.1
   port: 2222
   username: mage
   password: mage-pass
   start_date: "2026-01-01T00:00:00Z"
   tables:
     - table_name: orders
       search_prefix: exports
       search_pattern: "orders_.*\\.csv$"
       delimiter: ","
       date_overrides: [ordered_at]
   ```

   The columns are typed from the newest file: `id` integer, `customer` text, `amount`
   number, `ordered_at` a date-time, and the file columns `_sdc_source_file`,
   `_sdc_source_lineno` and `_sdc_source_last_modified`.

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

## 3. Run it

Run the pipeline once (**Run@once** in its triggers). It loads both files, 4,000 rows, and
keeps the time of the newest file it read (`modified_since`) in the pipeline's state.

## 4. Add an export and run again

```bash
python - <<'EOF'
import csv
import datetime as dt

with open('exports/orders_2026-01-03.csv', 'w', newline='') as file:
    writer = csv.writer(file)
    writer.writerow(['id', 'customer', 'amount', 'ordered_at'])
    for i in range(2000):
        writer.writerow([300_000 + i, f'c{i % 50}', f'{i % 1000}.25',
                         dt.datetime(2026, 1, 3, 8) + dt.timedelta(seconds=i)])
EOF
```

Run the pipeline again: it reads only `orders_2026-01-03.csv`, the file modified after the
kept time.

## 5. Check the table

```bash
docker exec postgres psql -U postgres -c "
  SELECT COUNT(*), COUNT(DISTINCT id), COUNT(DISTINCT _sdc_source_file),
         MIN(ordered_at), MAX(ordered_at)
  FROM public.orders"
```

6,000 rows, each id once, from three files. Run the pipeline once more without new files
and it loads nothing.

## Clean up

```bash
docker rm -f sftp postgres && rm -r exports
```

## Next

- [SFTP source](../data-integrations/sources/sftp.md): typing, compressed and encrypted files.
- [PostgreSQL destination](../data-integrations/destinations/postgresql.md).
