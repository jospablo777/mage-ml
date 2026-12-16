---
name: mageml-data-integration
description: Builds MageML data integration pipelines that sync a source (databases, SaaS APIs, files, object storage) into a destination, as files (the YAML source and destination blocks and the stream catalog), with full-table, incremental or log-based (CDC) replication and upserts, then runs and schedules them. Use when copying tables or API data from one system to another, setting up a sync or change data capture, selecting streams and columns, or fixing a sync that fails or misses rows.
---

# Build a data integration pipeline

A data integration pipeline copies **streams** (tables, API objects) from a **source** into a
**destination**. Most connectors run on the Rust engine; install them with:

```bash
uv add "mage-ml[integrations]"
```

A connector with its own libraries has an extra of `mage-integrations`
(`mage-integrations[snowflake]`); a run without them stops and names the command. Each
source's and destination's keys: `docs/data-integrations/sources/<name>` and
`.../destinations/<name>`, or the database's skill (`mageml-postgres`, ...).

## The files

| File | Holds |
| --- | --- |
| `pipelines/<pipeline>/metadata.yaml` | `type: integration`, the source and destination blocks |
| `data_loaders/<source>.yaml` | `source: <connector>` and its `config:` |
| `data_exporters/<destination>.yaml` | `destination: <connector>` and its `config:` |
| `pipelines/<pipeline>/data_integration_catalog.json` | The streams, which are selected, how each replicates |

```yaml
# pipelines/copy_orders/metadata.yaml
uuid: copy_orders
type: integration
blocks:
- {uuid: shop_source, type: data_loader, language: yaml}
- {uuid: warehouse_destination, type: data_exporter, language: yaml, upstream_blocks: [shop_source]}
```

```yaml
# data_loaders/shop_source.yaml
source: postgresql
config:
  host: db.internal
  port: 5432
  database: shop
  username: loader
  password: "{{ mage_secret_var('shop_db_password') }}"
  schema: public
```

Configs take `{{ variables('name') }}`, `{{ env_var('NAME') }}` and
`{{ mage_secret_var('name') }}`; never a literal secret.

## Build the catalog

1. **Discover the source's streams**, through the pipeline (uses its source block):

   ```python
   import json
   from mage_ai.settings.repo import set_repo_path
   set_repo_path('<project>')
   from mage_ai.data_preparation.models.pipelines.integration_pipeline import IntegrationPipeline

   pipeline = IntegrationPipeline.get('copy_orders', repo_path='<project>')
   print(pipeline.discover_streams())                  # the stream names
   catalog = pipeline.discover(streams=['orders'])     # their schemas
   ```

   For an engine connector, `mage-service singer source <connector> --discover --config
   source.json` does the same from a config file (keep it readable by you only).

2. **Select and configure each stream** you want, then save:

   ```python
   for stream in catalog['streams']:
       stream.update(
           replication_method='INCREMENTAL',     # FULL_TABLE, INCREMENTAL or LOG_BASED
           bookmark_properties=['updated_at'],   # INCREMENTAL: the column that only grows
           destination_table='orders',
           unique_constraints=['id'],            # upsert by key
           unique_conflict_method='UPDATE',
       )
       for entry in stream['metadata']:         # the stream and every column
           entry['metadata']['selected'] = True
   json.dump({'catalog': catalog}, open('<project>/pipelines/copy_orders/data_integration_catalog.json', 'w'))
   ```

   The editor's pipeline page does the same when a person selects streams.

## Run it

`mage run` doesn't run integration pipelines: the server's scheduler runs them stream by
stream. With the server running (`mage start <project>`), run one through an API trigger and
wait for it:

```bash
mage triggers create <project> copy_orders --name manual --type api --status active
mage triggers run <project> manual --pipeline copy_orders
mage runs wait <project> <run_id>
```

Then check the destination: row count and a few keys against the source. Schedule it with a
time trigger (`mageml-triggers`).

## Choose the replication

| Method | Copies | Use when |
| --- | --- | --- |
| `FULL_TABLE` | Every row, every run | Small tables, or no column that marks changes |
| `INCREMENTAL` | Rows whose bookmark column passed the last run's value | A reliable `updated_at` or growing id; deletes are not seen |
| `LOG_BASED` | Every insert, update and delete from the database's log | CDC: PostgreSQL, MySQL, SQL Server, MongoDB, DynamoDB; needs setup on the database |

Upsert with `unique_constraints` and `unique_conflict_method: UPDATE` so reruns don't
duplicate rows. Log-based setup per database: its skill (`mageml-postgres`, ...). Continuous
CDC into a stream instead of scheduled syncs: `mageml-stream-pipeline`.

## Gotchas

- **Select every column**, not just the stream: a stream with unselected columns is written
  without them, and a key column left out fails the destination ("column id named in key
  does not exist").
- **The error of a failed sync is in the log's tail**, not at error level:
  `mage logs <project> <run_id> --tail 40`.
- **`INCREMENTAL` never sees deleted rows.** Use `LOG_BASED`, or a periodic `FULL_TABLE`
  reconcile.
- **Engine connectors keep their old Python programs as an opt-in fallback**
  (`singer_runtime: python` in a config, with `mage-ml[singer-python]`); a run never
  switches by itself.
- **The state (bookmarks, log positions) lives in the data folder**; a new data folder starts
  the sync over.
