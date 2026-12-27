# DuckDB

*Execute SQL commands in DuckDB.*

![](https://miro.medium.com/v2/resize:fit:1400/format:webp/0*Qcgc4cmJk5lFGBwi.png)

## Credentials

Open the file named `io_config.yaml` at the root of your MageML project and enter DuckDB database name:

```yaml
version: 0.1.1
default:
  DUCKDB_DATABASE: database
  DUCKDB_SCHEMA: main
```

`DUCKDB_DATABASE` is a file relative to the project (here `database` in the project's
folder), an absolute path, `:memory:`, or `md:<name>` for MotherDuck. Python, SQL, R and
Rust blocks open the same file wherever `mage start` runs from. Before 0.7.0, Python and
SQL blocks opened a relative file from the server's working directory; a file found only
there is still used, with a message to move it into the project.

Relative paths in queries, such as `read_parquet('data/orders.parquet')`, start at the project
too: blocks run in the project folder.

The file holds data, so a new project's `.gitignore` leaves `database`, `database.wal` and
`*.duckdb` files out of git.

## How to use

1. Create a new pipeline or edit an existing pipeline.

1. Add a data loader or transformer SQL block.

1. In the block’s header, click the dropdown menu labeled <b>Connection</b> and select the option
labeled <b>DuckDB</b>.

1. In the block’s header, click the dropdown menu labeled <b>Profile</b> and select the option
labeled <b>default</b>.

> [!NOTE]
> If the name of your profile in the `io_config.yaml` file is different,
> then select the profile name that matches your settings.

1. You can optionally check the box labeled <b>Use raw SQL</b>.
If you do, read more about [how to use SQL blocks with raw SQL](../../guides/blocks/sql-blocks.md#using-raw-sql).

1. Write your SQL statements in the SQL block.

1. Once you’re finished writing your SQL statements,
click the play button in the top right corner of the block to execute the SQL block and preview
the results.

## DuckDB versions

MageML runs on DuckDB 1.5 and 2. Its lock installs 1.5, the version R blocks run too (the
`duckdb` package from rv); `uv pip install "mage-ml[duckdb]"` can install DuckDB 2. Rust
blocks build in DuckDB 2 (the `duckdb` crate).

DuckDB 2's own file format can't be opened by DuckDB 1.5 ("version number 69, but we can
only read versions between 64 and 68"). So that a file one block writes opens in every other
block, whatever its language, MageML opens database files on DuckDB 2 with
`storage_compatibility_version` set to `v1.5.0`. Once every language of the project runs
DuckDB 2, set `MAGE_DUCKDB_STORAGE_VERSION=latest` to write DuckDB 2's own format.

A connection you open yourself with `duckdb.connect()` in a Python block writes DuckDB 2's
format; pass `config={'storage_compatibility_version': 'v1.5.0'}` when R blocks read the
file. Rust blocks open both formats.
