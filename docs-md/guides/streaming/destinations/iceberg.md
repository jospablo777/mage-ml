# Apache Iceberg

A streaming pipeline can append its messages to an Apache Iceberg table through a catalog.
In the editor the sink writes with pyiceberg (the `streaming` extra); an exported service
writes with MageML's engine, through a REST catalog, and can keep each message exactly once
from Kafka. See [stream services](../../../production/stream-services.md#apache-iceberg) for how
services write and commit.

## Config

```yaml
connector_type: iceberg
catalog:
  type: rest
  uri: "http://localhost:8181"
  warehouse: "lake"
  token: "{{ env_var('ICEBERG_TOKEN') }}"
table: "analytics.events"
create_table: true
columns:
  event_time: timestamptz
partition_by:
  - day(event_time)
```

| Setting | Meaning |
| --- | --- |
| `catalog` | The catalog's properties as Iceberg names them: `type` (`rest`), `uri`, `warehouse`, `token` or `credential`, and storage properties such as `s3.endpoint` |
| `table` | The table with its namespace |
| `create_table` | Create the table from the first messages when it does not exist |
| `columns` | Types of columns when the table is created: `long`, `int`, `double`, `float`, `string`, `boolean`, `date`, `timestamp`, `timestamptz`, `decimal(10, 2)` |
| `partition_by` | The new table's partitions: columns, `year`, `month`, `day` or `hour` of a time column, `bucket(16, id)`, `truncate(4, name)` |
| `rescued_data_column` | A text column for the values the table refuses and the fields it does not have, as JSON; see [Rescued data](#rescued-data) |
| `timestamp_unit` | What a number in a time column counts: `s`, `ms`, `us` or `ns` since 1970. The Kafka source's `metadata.time` is in `ms`. Without it, a number in a time column is refused; ISO 8601 text always works |
| `schema_evolution` | `add_columns`: a field the table does not have becomes a column; see [New columns](#new-columns). `none` by default |
| `expire_snapshots` | `{older_than: 1d, keep: 100, every: 10m}`: after a commit, at most once per `every` (10 minutes by default), snapshots older than `older_than` leave the table's metadata, but for the newest `keep` (1 by default) |

A stream commits often, and every commit is a snapshot that stays in the table's metadata,
which each commit rewrites: `expire_snapshots` keeps it small. Time travel reaches back
`older_than`. Expired snapshots' files stay in storage until the catalog's or Spark's
`remove_orphan_files` deletes them. With `delivery: exactly_once`, expire with the
catalog's maintenance instead.

## Messages

Each message is a JSON object, or `{"data": {...}, "metadata": {...}}` with the object in
`data`. Fields the table does not have are left out and columns a message does not have
are null (unless `schema_evolution` or `rescued_data_column` keeps them). A list or an object in a text column
is written as its JSON text. Times are ISO 8601 text, or numbers with `timestamp_unit`.

## Rescued data

With `rescued_data_column: _rescued_data`, a value that does not fit its column (the text
`"12,5"` in a decimal column) and a field the table does not have go into that column as
a JSON object, `{"amount": "12,5", "note": "late"}`, and the row is written with the
value null, instead of the batch failing or the field being left out. Rows with nothing
rescued have null there. A table made by `create_table` gets the column as text; a table
made before needs a string column of that name. What fits is what the table's writer
takes: a batch is checked value by value only when the writer refuses it, so a clean
batch costs nothing more. Query the column to find the rows to fix:

```sql
SELECT * FROM events WHERE _rescued_data IS NOT NULL
```

Rescue runs on the engine (triggered runs, the editor and exported services); the older
Python executor refuses the setting.

## New columns

With `schema_evolution: add_columns`, a field the table does not have becomes a column,
added in a commit of its own before the batch's files, typed as a new table's columns are
(integers `long`, other numbers `double`, booleans, text; `columns` sets a type). Files
written before have the column null. A field whose values in a batch are all null waits
for a value. With both settings, new fields become columns and `rescued_data_column` keeps
the values the columns refuse. Types are not widened: a value that does not fit an existing
column is rescued, or fails the batch without `rescued_data_column`.

## Try it locally

```bash
uv pip install "mage-ml[streaming]"
docker run -p 8181:8181 apache/iceberg-rest-fixture:1.10.1
```

The fixture keeps its tables in the container; point `catalog.uri` at
`http://localhost:8181`.
