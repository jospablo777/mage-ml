# Azure Data Lake

## Basic config

```yaml
connector_type: azure_data_lake
table_uri: abfs://container@storagename.dfs.core.windows.net/
account_name: account_name
access_key: access_key
mode: append
file_type: delta
```

* `table_uri`: Azure Data Lake container location, or local path, where the Delta Table will be written.
* `account_name`: Azure Storage Account name
* `access_key`: Azure Storage Access key
* `mode`: write mode. 'append' or 'overwrite' are accepted. default is 'append'
* `file_type`: File type to insert in Azure Data Lake. Only 'delta' is supported.

## On the engine

Triggered runs, the editor, and [exported services](../../../production/stream-services.md#delta-lake)
write the table with the engine's [Delta Lake sink](../../../production/stream-services.md#delta-lake):
`table_uri` is its `table`, and the account's name and key its Azure storage options. A
missing table is made from the first batch, as `write_deltalake` makes it. A stream appends:
`mode` is `append`, and `file_type` is `delta`. For numbers in time columns, set
[`timestamp_unit`](delta.md). Write `access_key` as
`"{{ env_var('NAME') }}"`; a key written in the file stops the export.
