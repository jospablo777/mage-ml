# Copy a table in a service

*Export a data integration pipeline as a service and run it on the engine, then again for the new rows only.*

You export a data integration pipeline that copies a PostgreSQL table into another schema,
run it as a service, add rows, and run it again: the second run copies only the rows after
its bookmark. The service runs both connectors on the engine, with no Python. It takes about
ten minutes.

## Before you start

- MageML 0.7.0 or later with the integrations: `uv pip install "mage-ml[integrations]"`. It
  installs the engine, `mage-service` (Linux x86_64 and aarch64, macOS on Apple silicon).
- Docker, for PostgreSQL.

## 1. Start PostgreSQL and fill a table

```bash
docker run -d --name postgres -p 5432:5432 -e POSTGRES_PASSWORD=postgres postgres:17
sleep 5
docker exec -i postgres psql -U postgres <<'SQL'
CREATE SCHEMA shop;
CREATE TABLE shop.orders (id int PRIMARY KEY, item text, updated_at timestamptz NOT NULL);
INSERT INTO shop.orders SELECT g, 'item ' || g, timestamptz '2026-01-01' + g * interval '1 hour'
  FROM generate_series(1, 100) g;
SQL
```

## 2. Write the pipeline

A project with a data integration pipeline, `copy_orders`, whose source reads `shop` and
whose destination writes into `warehouse`. The password is read from the environment, so
it never enters the export:

```bash
mage init shop_project
mkdir -p shop_project/pipelines/copy_orders
```

```yaml
blocks:
- uuid: orders_source
  type: data_loader
  language: yaml
  upstream_blocks: []
  downstream_blocks: [orders_destination]
- uuid: orders_destination
  type: data_exporter
  language: yaml
  upstream_blocks: [orders_source]
  downstream_blocks: []
name: copy_orders
type: integration
uuid: copy_orders
```

```yaml
source: postgresql
config:
  host: 127.0.0.1
  port: 5432
  database: postgres
  username: postgres
  password: "{{ env_var('PG_PASSWORD') }}"
  schema: shop
```

```yaml
destination: postgresql
config:
  host: 127.0.0.1
  port: 5432
  database: postgres
  username: postgres
  password: "{{ env_var('PG_PASSWORD') }}"
  schema: warehouse
```

The catalog says which streams to copy and how: `orders` incrementally by `updated_at`,
into the table `orders`, updated by `id`. The source lists the streams; select `orders`.
The settings go in a file only you can read: `--config_json` would show the password to
every user of the machine (`ps`) while the program runs.

```bash
export PG_PASSWORD=postgres
umask 077
cat > source.json <<'JSON'
{"host": "127.0.0.1", "port": 5432, "database": "postgres", "username": "postgres",
 "password": "postgres", "schema": "shop"}
JSON
mage-service singer source postgresql --discover --config source.json > discovered.json
python - <<'PY'
import json

catalog = json.load(open('discovered.json'))
for stream in catalog['streams']:
    stream.update(replication_method='INCREMENTAL', bookmark_properties=['updated_at'],
                  destination_table='orders', unique_constraints=['id'],
                  unique_conflict_method='UPDATE')
    for entry in stream['metadata']:
        entry['metadata']['selected'] = True
path = 'shop_project/pipelines/copy_orders/data_integration_catalog.json'
json.dump(dict(catalog=catalog), open(path, 'w'))
PY
```

In the app, the pipeline's page does the same: choose the source, the destination and the
streams.

## 3. Export it

```bash
mage export service shop_project copy_orders --out ./orders-service
```

The export says which connector runs where, and what the service needs from its
environment:

```text
copy_orders: data integration, postgresql (engine) to postgresql (engine), 1 stream(s): orders
```

```text
Environment variables (1; give them to the container):
  PG_PASSWORD (required, secret)
```

## 4. Run it

Run the pipeline once, as a cron job or a Kubernetes Job would, with the engine you
installed (in an image, `docker run --rm -e PG_PASSWORD orders-service run copy_orders`):

```bash
mage-service --dir ./orders-service --data ./orders-data run copy_orders
```

```text
COMPLETED copy_orders  run 01a2488d-d321-732e-84d6-faca290195a2  140 ms
  ok    orders      139 ms
```

`warehouse.orders` has the 100 rows. Add rows and run again:

```bash
docker exec -i postgres psql -U postgres -c "INSERT INTO shop.orders SELECT g, 'item ' || g,
  timestamptz '2026-01-01' + g * interval '1 hour' FROM generate_series(101, 120) g;"
mage-service --dir ./orders-service --data ./orders-data run copy_orders
```

The second run reads from the bookmark the first saved in `./orders-data`: the last row
again, updated by `id`, and the 20 new rows. `warehouse.orders` has 120 rows, none twice.

## Transform the records on the way

A Python transformer between the source and the destination runs in the service's Python
worker, with the same code MageML's server runs it with: up to `records_per_call` records
(10,000 by default) a call, as a DataFrame. Add one that labels each order:

```python
@transformer
def label(df, *args, **kwargs):
    df['label'] = df['item'].str.upper()
    return df
```

Put it between the two blocks:

```yaml
blocks:
- uuid: orders_source
  type: data_loader
  language: yaml
  upstream_blocks: []
  downstream_blocks: [label_orders]
- uuid: label_orders
  type: transformer
  language: python
  upstream_blocks: [orders_source]
  downstream_blocks: [orders_destination]
- uuid: orders_destination
  type: data_exporter
  language: yaml
  upstream_blocks: [label_orders]
  downstream_blocks: []
name: copy_orders
type: integration
uuid: copy_orders
```

Export again over the same folder; the line names the transformer, and the image now
carries Python and pandas:

```bash
mage export service shop_project copy_orders --out ./orders-service --force
mage-service --dir ./orders-service --data ./orders-data run copy_orders
```

```text
copy_orders: data integration, postgresql (engine) to postgresql (engine) through label_orders, 1 stream(s): orders
```

The run reads from the bookmark, so the rows it reads carry the new `label` column: order
120 again, as `ITEM 120`, and every row added from now on.

## Run a connector as its Python program

Add `singer_runtime: python` to a source's or destination's `config` and export again: the
service runs MageML's earlier Python program for that connector, and the image carries
Python and the connector's libraries. The export's line says so:

```text
copy_orders: data integration, postgresql (engine) to postgresql (python) through label_orders, 1 stream(s): orders
```

## Clean up

```bash
docker rm -f postgres
rm -rf shop_project orders-service orders-data discovered.json
```

## Next

- [Export a service](../production/export-a-service.md#data-integration-pipelines): schedules,
  the API, and the image.
- [Load a Singer tap into PostgreSQL](singer-tap-to-postgres.md), for a tap of your own.
