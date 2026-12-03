# ClickHouse

## Basic config

```yaml
connector_type: clickhouse
profile: default    # profile in the io_config.yaml
config:
  table_name: table_name
```
Enter the DB connection credentials in [`io_config.yaml`](../../../development/io_config.md) file and specify the profile in the config.

## Optional fields

These keys go under `config`.

```yaml
config:
  table_name: table_name
  database: database                # Override the database
  create_table_statement: CREATE TABLE ...  # SQL to run when the table does not exist
```

Without `create_table_statement`, the sink builds the `CREATE TABLE` statement from the data.

Column names keep the messages' keys, reserved words too (ClickHouse quotes every name):
characters other than letters, digits and `_` become `_`, and names are lower case unless
`case_sensitive: true`. `allow_reserved_words: false` writes a reserved word with `_` before
it (`text` as `_text`); `auto_clean_name: false` keeps the keys exactly.

## In an exported service

[Exported services](../../../production/stream-services.md#clickhouse) run this sink in the Rust engine, one deduplicated insert per batch.
