# DuckDB

## Basic config

```yaml
connector_type: duckdb
profile: default    # profile in the io_config.yaml
config:
  table_name: table_name
```

## Optional fields

These keys go under `config`.

```yaml
config:
  table_name: table_name
  schema_name: schema_name    # Override the schema name. Default schema is "main"
  if_exists: append           # Default for the streaming sink
```

## On the engine

Triggered runs, the editor, and [exported services](../../../production/stream-services.md#python-sources-and-sinks)
run this sink as MageML's own sink class, in a Python worker of its own, which keeps its
connection between batches. The engine hands it each batch and moves the stream's positions
on once the batch is written; a batch that fails is written again. An exported service gets
the sink's `io_config.yaml` profile in its settings (only that profile), with
`"{{ env_var('NAME') }}"` kept as references it fills in from its environment; a secret
written as a value stops the export. The service's Python needs the driver this sink uses.
