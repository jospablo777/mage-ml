# Microsoft SQL Server

## Basic config

```yaml
connector_type: mssql
profile: default    # profile in the io_config.yaml
config:
  table_name: table_name
```

Export settings in `config`: `table_name`, `schema_name` (the profile's `MSSQL_SCHEMA`
otherwise, then `dbo`), and `unique_constraints` with `unique_conflict_method`: `UPDATE`
(rows with a key already in the table are updated) or `IGNORE` (they are kept). A stream
appends: `if_exists` is `append`.

```yaml
connector_type: mssql
profile: default
config:
  table_name: orders
  unique_constraints: [order_id]
  unique_conflict_method: UPDATE
```

## On the engine

Triggered runs, the editor, and [exported services](../../../production/stream-services.md) run this
sink in the Rust engine, over SQL Server's protocol with no ODBC driver. It writes as the
[SQL Server destination](../../../data-integrations/destinations/mssql.md) of data integration
pipelines does:

- Each batch is one transaction: all its rows or none. Rows go by bulk load.
- The table is made from the messages' values: integers `BIGINT`, numbers `FLOAT`,
  booleans `BIT`, text, objects and arrays (as JSON) `NVARCHAR(MAX)`. A field whose values
  mix integers and numbers is a number; any other mix is text.
- Column names are cleaned: lower case, characters other than letters, digits and `_`
  made `_`, and `_` before a reserved word (`name` is `_name`).
- A field the table does not have is added as a column; MageML's Python sink stopped on it.
- Upserts stage the batch in a temporary table, then update or keep the rows whose key
  matches and insert the others; a key's last message in the batch wins.

The profile connects as the Python client does: encrypted, or, for a profile whose
`MSSQL_DRIVER` is `pymssql`, encrypted when the server offers TLS. Logins are SQL Server
logins.
