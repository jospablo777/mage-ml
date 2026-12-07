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
