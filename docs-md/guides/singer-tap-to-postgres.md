# Load a Singer tap into PostgreSQL

*Pipe a Singer tap you already use into MageML's PostgreSQL destination, sync again from its state, and read a singer-sdk tap's batch files.*

You run singer-io's tap-mysql against a MySQL table and pipe its output into MageML's
PostgreSQL destination on the engine. A second run starts from the state the first saved
and updates rows by key instead of adding them twice. Then a singer-sdk tap sends its records
in files, which the destination reads too. It takes about twenty minutes. Any
Singer tap works the same way; what the destination takes from taps is listed in
[Output of Singer taps](../data-integrations/destinations/overview.md#output-of-singer-taps).

## Before you start

- MageML with the integrations: `uv pip install "mage-ml[integrations]"`, version 0.7.0 or
  later. It installs the engine, `mage-service` (Linux x86_64 and aarch64, macOS on Apple
  silicon).
- Docker.
- The tap in an environment of its own, since taps pin old libraries. tap-mysql needs
  Python 3.10:

  ```bash
  uv venv -p 3.10 ~/taps/tap-mysql
  uv pip install -p ~/taps/tap-mysql/bin/python tap-mysql==1.17.7 "cryptography<45"
  ```

## 1. Start the servers and fill a table

```bash
docker run -d --name mysql -p 3306:3306 -e MYSQL_ROOT_PASSWORD=mysql mysql:8.4
docker run -d --name postgres -p 5432:5432 -e POSTGRES_PASSWORD=postgres postgres:17
sleep 30
docker exec -i mysql mysql -uroot -pmysql <<'SQL'
CREATE DATABASE shop;
CREATE TABLE shop.items (
  id INT PRIMARY KEY, name VARCHAR(50), price DECIMAL(10,2), updated_at DATETIME NOT NULL);
INSERT INTO shop.items VALUES
  (1, 'Lamp', 19.90, '2026-01-01 00:00:00'),
  (2, 'Desk', 149.00, '2026-01-02 00:00:00'),
  (3, 'Chair', 59.50, '2026-01-03 00:00:00');
SQL
```

## 2. Choose what the tap reads

The tap's settings, in `tap.json`:

```json
{"host": "127.0.0.1", "port": 3306, "user": "root", "password": "mysql", "filter_dbs": "shop"}
```

The tap lists the tables it can read. Select `items`, read incrementally by `updated_at`:

```bash
~/taps/tap-mysql/bin/tap-mysql --config tap.json --discover > catalog.json
python - <<'PY'
import json

catalog = json.load(open('catalog.json'))
for stream in catalog['streams']:
    for entry in stream['metadata']:
        entry['metadata']['selected'] = True
        if entry['breadcrumb'] == []:
            entry['metadata']['replication-method'] = 'INCREMENTAL'
            entry['metadata']['replication-key'] = 'updated_at'
json.dump(catalog, open('catalog.json', 'w'))
PY
```

## 3. Pipe the tap into the destination

The destination's settings, in `postgres.json`. `table` names the table the stream goes
into; the destination writes one stream per run, as MageML runs it:

```json
{"host": "127.0.0.1", "port": 5432, "username": "postgres", "password": "postgres", "database": "postgres", "schema": "shop", "table": "items"}
```

Run the tap and read its output with `mage-service singer destination`, which saves the
state in `state.json` once the rows are in:

```bash
~/taps/tap-mysql/bin/tap-mysql --config tap.json --properties catalog.json \
  | mage-service singer destination postgresql --config postgres.json --state state.json
```

The log, one JSON object a line, says in a `message` how the destination took the tap's
stream:

```text
Stream items has no replication_method, as a Singer tap's SCHEMA: written as INCREMENTAL, upserted on its key_properties (id).
```

The table `shop.items` has the three rows, and `state.json` holds the tap's own bookmark,
keyed as the tap keys it (the version is the time of the tap's first run):

```json
{"bookmarks": {"shop-items": {"replication_key": "updated_at", "version": 1796511703769, "replication_key_value": "2026-01-03T00:00:00.000000Z"}}}
```

## 4. Sync again from the state

Change a row and add one, then run the tap from the saved state:

```bash
docker exec -i mysql mysql -uroot -pmysql -e "
  UPDATE shop.items SET price = 54.00, updated_at = '2026-01-04 00:00:00' WHERE id = 3;
  INSERT INTO shop.items VALUES (4, 'Shelf', 89.00, '2026-01-05 00:00:00');"
~/taps/tap-mysql/bin/tap-mysql --config tap.json --properties catalog.json --state state.json \
  | mage-service singer destination postgresql --config postgres.json --state state.json
```

The tap reads from its bookmark, the bookmark's own row included, and the destination
updates by `id`: the table has four rows, the chair at 54.00, and no row twice.

## 5. A singer-sdk tap in batch mode

Taps built on singer-sdk can write their records into files and send a `BATCH` message
naming them, instead of a RECORD line for each record. The destination reads those files.
MeltanoLabs' tap-postgres is one such tap; here it reads back the table you just filled:

```bash
uv venv -p 3.12 ~/taps/sdk-tap-postgres
uv pip install -p ~/taps/sdk-tap-postgres/bin/python meltanolabs-tap-postgres==0.10.0
mkdir -p /tmp/mage-batches
```

The tap's settings, with `batch_config`: JSON lines, gzip, in a folder on this machine:

```json
{"host": "127.0.0.1", "port": 5432, "user": "postgres", "password": "postgres", "database": "postgres", "filter_schemas": ["shop"], "batch_config": {"encoding": {"format": "jsonl", "compression": "gzip"}, "storage": {"root": "file:///tmp/mage-batches", "prefix": "batch-"}}}
```

The copy goes into another table:

```json
{"host": "127.0.0.1", "port": 5432, "username": "postgres", "password": "postgres", "database": "postgres", "schema": "shop", "table": "items_copy"}
```

```bash
~/taps/sdk-tap-postgres/bin/tap-postgres --config sdk.json --discover > sdk_catalog.json
python - <<'PY'
import json
catalog = json.load(open('sdk_catalog.json'))
for stream in catalog['streams']:
    for entry in stream['metadata']:
        entry['metadata']['selected'] = stream['tap_stream_id'] == 'shop-items'
json.dump(catalog, open('sdk_catalog.json', 'w'))
PY
~/taps/sdk-tap-postgres/bin/tap-postgres --config sdk.json --catalog sdk_catalog.json \
  | mage-service singer destination postgresql --config postgres_copy.json --state sdk_state.json
```

The tap sends one `BATCH` line for the stream, naming a `.json.gz` file in
`/tmp/mage-batches`. `shop.items_copy` has the same four rows as `shop.items`. Parquet
files and object storage roots (`s3://`) stop the run and say what to set instead.

## Clean up

```bash
docker rm -f mysql postgres
rm tap.json postgres.json catalog.json state.json sdk.json postgres_copy.json \
  sdk_catalog.json sdk_state.json
rm -r /tmp/mage-batches
```

## Next

- A tap that sends FULL_TABLE streams with versions, such as tap-postgres: the destination
  removes the rows the source deleted when the tap activates a new version.
- [Data integration pipelines](data-integration-pipeline.md) run MageML's own sources,
  with a schedule and the state kept for you.
