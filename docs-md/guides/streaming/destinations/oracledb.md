# Oracle Database

## Basic config

```yaml
connector_type: oracledb
user: your_user_name
password: your_user_password
host: host_name
port: port_number
table: exported_table_name
service_name: exported_service_name
```

* `user`: The user account in Oracle Database to export data with.
* `password`: password of the user account.
* `host`: Oracle Database host name.
* `port`: Oracle Database port number.
* `table`: Table name to export.
* `service_name`: Oracle Database service name.

## Optional fields

```yaml
mode: mode_to_export
```

* `mode`: Export mode. Available values: `thin`, `thick`.

## On the engine

Triggered runs, the editor, and [exported services](../../../production/stream-services.md#python-sources-and-sinks)
run this sink as MageML's own sink class, in a Python worker of its own, which keeps its
connection between batches. The engine hands it each batch and moves the stream's positions
on once the batch is written; a batch that fails is written again. Write secrets as
`"{{ env_var('NAME') }}"`; a secret written as a value stops the export. The service's
Python needs the driver this sink uses.
