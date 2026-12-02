# Files to PostgreSQL

*Read the CSV files that land in a folder or bucket, each once, and write their rows into PostgreSQL exactly once, through restarts and crashes.*

You build a stream that picks up CSV files of order lines as they land in a folder, adds
each line's total, and writes the lines into a PostgreSQL table. Rows and the files'
positions commit in one transaction, so a crash in the middle of a file writes no row twice
and loses none. It takes about fifteen minutes.

## Before you start

- MageML installed, and the stream engine: `uv pip install "mage-ml[services]"` (see
  [Run a service locally](../../../production/services-page.md#run-a-service-locally) for other
  platforms).
- Docker, for PostgreSQL.

## 1. Start PostgreSQL

```bash
docker run -d --name postgres -e POSTGRES_PASSWORD=mage -p 5432:5432 postgres:17
```

## 2. Write the pipeline and start MageML

```bash
mage init files_demo
cd files_demo
mage examples stream files .
mkdir landing
export LANDING_URL="file://$PWD/landing" PGHOST=localhost PGPORT=5432 \
  PGDATABASE=postgres PGUSER=postgres PGPASSWORD=mage
mage start .
```

`files_stream` has three blocks:

| Block | What it does |
| --- | --- |
| `files_stream_landing` | File source: the `*.csv` files under `LANDING_URL`, each read once; `delivery: exactly_once` |
| `files_stream_price_lines` | Python transformer: each line's `total`, units times price |
| `files_stream_order_lines` | PostgreSQL sink: table `public.order_lines` |

The source's settings:

```yaml
connector_type: object_storage
url: "{{ env_var('LANDING_URL') }}"
pattern: "*.csv"
format: csv
settle_seconds: 2
poll_seconds: 2
file_column: _file
delivery: exactly_once
```

`settle_seconds` keeps a file that changed in the last 2 seconds waiting, so a file still
being copied is not read half written. `file_column` adds the file's path to each row. For
S3, the url is `s3://bucket/prefix`; for Google Cloud Storage `gs://bucket/prefix`; for
Azure `az://container/prefix`. Nothing else changes.

## 3. Develop the block on a sample

Open `files_stream` in the editor. The **Samples** tab of the right panel has a sample named
`example`: 20 order lines, as the source gives them (one JSON object per CSV row, numbers
as numbers).

Press **Run on sample** on `files_stream_price_lines`: each line now has a `total`. Nothing
is read from the folder or written to PostgreSQL.

## 4. Land some files

In a second terminal, with the same variables:

```bash
mage examples generate files --count 2000 --rate 200
```

It writes 20 CSV files of 100 lines, one every half second. Each file is written under
another name and renamed when complete, which is how files should land in a folder the
stream reads; in a bucket, an object appears whole.

## 5. Run the stream on the engine

Open the **Run** tab and press **Start on the local engine**. MageML asks before the run
writes to the real sink, `public.order_lines`. The tab shows rows read per second and each
block's numbers. Check the table:

```bash
docker exec postgres psql -U postgres -c \
  "select count(*), count(distinct order_id), count(distinct _file) from public.order_lines"
```

2,000 lines from 20 files. Land more files while it runs and run the query again: the new
ones arrive within a few seconds.

The positions are in the same database:

```bash
docker exec postgres psql -U postgres -c "select * from public.mageml_stream_positions"
```

One row for the stream: `files` and the next position, the file's number and its row.

## 6. Stop it in the middle of a file

Land 500 files at once (`--rate 0`), and press **Stop** while they are being read:

```bash
mage examples generate files --count 50000 --rate 0
```

Press **Start on the local engine** again: the
stream starts where `mageml_stream_positions` says, in the middle of a file if it stopped
there. Once it is idle:

```bash
docker exec postgres psql -U postgres -c \
  "select count(*), count(distinct order_id) from public.order_lines"
```

Both counts are 52,000: every line once, though the stream stopped while rows were on their
way. The order ids repeat across the two `generate` runs, so `count(distinct order_id)` is
50,000; `count(*)` is the one that matters.

## 7. Run it as a service

```bash
mage service new landed-orders --pipelines files_stream
mage service test landed-orders
```

Add the settings to `services/landed-orders/environments/dev.yaml`:

```yaml
variables:
  LANDING_URL: file:///absolute/path/to/files_demo/landing
  PGHOST: localhost
  PGPORT: "5432"
  PGDATABASE: postgres
  PGUSER: postgres
```

and the password to `services/landed-orders/.env.dev`, which Git ignores:

```bash
echo PGPASSWORD=mage > services/landed-orders/.env.dev
mage service run landed-orders
```

The service keeps the file log (which files it found, in which order) in its state folder,
or in object storage with `MAGE_SERVICE_STATE_URL`, so a restart on another machine reads
the same files in the same order. Run one replica: the file log has one writer. To run it
in Docker or Kubernetes, point `LANDING_URL` at a bucket, and see
[Services](../../../production/services-page.md).

## Clean up

```bash
docker rm -f postgres
```

## Next

- [File source settings](../../../production/stream-services.md#files): JSON lines and Parquet,
  patterns over dated folders, `start: latest`, headerless CSV.
- [Kafka to PostgreSQL](kafka-to-postgres.md): the same sink from
  a topic.
