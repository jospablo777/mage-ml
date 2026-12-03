# Postgres

## Basic config

```yaml
connector_type: postgres
database: database
host: host
password: password
port: 5432
schema: schema
username: username
table: table
```

## Upsert record

To upsert records to Postgres, you can define `unique_conflict_method` and `unique_constraints` params
in the config.

```yaml
unique_conflict_method: UPDATE
unique_constraints:
- col1
- col2
allow_reserved_words: False
auto_clean_name: True
case_sensitive: False
```

## Rescued data

With `rescued_data_column: _rescued_data`, a value the table refuses (the text `"12,5"` in a
numeric column, `"not a date"` in a date column) goes into that column as JSON,
`{"amount": "12,5"}`, and the row is written with the value null, instead of the batch
failing again on every retry. The sink adds the column as `JSONB`; rows with nothing
rescued have null there. PostgreSQL decides what fits: when COPY refuses a value, its
error names the row and column, the value is moved and the COPY sent again inside a
savepoint, so a clean batch costs nothing more. A batch with more than 1,000 refused values
fails: that is a wrong table rather than bad values. Fields the table does not have are
added as columns, as before. Rescue works for plain and upsert tables, not `history` or
`mirror`, nor for tables with array columns (written from one JSON array, whose errors name
no row). It runs on the engine; the older Python executor refuses the setting.

```sql
SELECT * FROM orders WHERE _rescued_data IS NOT NULL
```

## In an exported service

[Exported services](../../../production/stream-services.md#postgresql) run this sink in the Rust engine: one transaction per batch, written with COPY, values exact.
