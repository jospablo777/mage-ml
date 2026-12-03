# Delta Lake (Azure)

*How to configure Delta Lake on Azure as a destination in MageML to write data to a Delta table using ABFS.*

## Configuration Parameters

To use **Delta Lake on Azure** as a destination, provide the following parameters:

| Key           | Description                                                                                                                                                   | Example Value                           | Required |
|----------------|---------------------------------------------------------------------------------------------------------------------------------------------------------------|-----------------------------------------|----------|
| `account_name` | Your Azure Storage account name. This is the name of the account that hosts your Delta table.                                                                 | `myazurestorage`                        | ✅        |
| `access_key`   | The access key for your Azure Storage account. Used to authenticate writes to your Delta table.                                                              | `ABC123...XYZ`                          | ✅        |
| `table_uri`    | The table's location: `abfss://<container>@<account>.dfs.core.windows.net/<path>`, `abfs://<container>/<path>` or `az://<container>/<path>`. | `abfs://my-container/delta/my-table`    | ✅        |
| `mode`         | `append` (the default) adds the rows. `overwrite` replaces the table with the sync's rows: the stream's first batch replaces it and later batches of the same sync append, or with partition keys each partition the sync writes is replaced. | `append` or `overwrite`       |          |

---

## Columns and the Rust destination

Columns, types, later columns and partitions are as for [Delta Lake on
S3](delta_lake_s3.md#columns). With the stream engine installed
(`uv pip install "mage-ml[services]"`), MageML writes the table with the engine's Rust
program, as described [there](delta_lake_s3.md#the-rust-destination).
`MAGE_SINGER_RUNTIME` chooses: `auto` (the default), `rust` or `python`.

---

## Related Resources

- [Delta Lake Python API (`delta-rs`)](https://delta-io.github.io/delta-rs/python/usage.html)
- [Delta Lake Overview](https://delta.io/)
- [Azure Storage ABFS URI Format](https://learn.microsoft.com/en-us/azure/storage/blobs/data-lake-storage-introduction-abfs-uri)
