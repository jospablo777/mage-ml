# MySQL

## Basic config

```yaml
connector_type: mysql
profile: default    # profile in the io_config.yaml
config:
  table_name: table_name
```

Export settings in `config`, as `MySQL.export` takes them: `table_name`, `schema_name` (the
database; the profile's `MYSQL_DATABASE` otherwise), `unique_constraints` and
`unique_conflict_method: UPDATE` (rows with a key already in the table are updated),
`auto_clean_name`, `case_sensitive` and `allow_reserved_words`. A stream appends:
`if_exists` is `append`.

```yaml
connector_type: mysql
profile: default
config:
  table_name: orders
  unique_constraints: [order_id]
  unique_conflict_method: UPDATE
```

## On the engine

Triggered runs, the editor, and [exported services](../../../production/stream-services.md) run this
sink in the Rust engine. Each batch is one transaction: all its rows or none. The table is
made as MageML's Python sink makes it: column names cleaned the same way (a reserved word
such as `name` becomes `_name`), `BIGINT`, `DOUBLE`, `BOOLEAN`, `JSON` for objects and
arrays, `LONGTEXT` for text (`VARCHAR(255)` for a unique key's text column), and a `UNIQUE`
constraint on `unique_constraints`. Integers past 64 bits are `DECIMAL(65, 0)` and keep every
digit. A field the table does not have is added as a column; the Python sink stops on it.

On 1 million messages in batches of 10,000, the engine wrote the table in 6.6 s from the
webhook (JSON over HTTP included), the Python sink in 10.2 s.
