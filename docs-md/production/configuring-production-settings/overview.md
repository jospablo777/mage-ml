# Production Configuration

## Settings

### Read only access

You can configure MageML to not allow any edits to pipelines or blocks and/or not allow edit or execute
access for the notebook. Users will only be able to create triggers and view the existing pipelines.
They will have access to features such as syncing with GitHub and future remote repository integrations.

To enable this feature set the following environment variable:
`export DISABLE_NOTEBOOK_EDIT_ACCESS=<value>`

The available values are
* 0: this is the same as omitting the variable
* 1 (most restrictive): no edit/execute access to the notebook within MageML. Users will not be able to use the notebook to edit pipeline content, execute blocks,
  create secrets, or create variables.
* 2 (less restrictive): only disables edits for pipelines and blocks. Users will not be able to edit pipeline/block metadata or content.

### Databases

By default, MageML uses SQLite to store orchestration data (trigger, pipeline run, and block run). To use a different database, you can set the `MAGE_DATABASE_CONNECTION_URL` environment variable.

In production, you can set the environment variable in the corresponding Terraform script.

The database's driver comes with an extra: `uv pip install "mage-ml[postgres]"` for
PostgreSQL, `"mage-ml[mssql]"` for SQL Server. Without it, `mage start` stops with
"its driver ... is not installed" and names the extra.

MySQL cannot hold the metadata database: its schema migrations do not complete there.
`mage start`, every command that opens the database, and `mage db copy` refuse a MySQL
server at the first connection and name the databases that work: SQLite, PostgreSQL,
MariaDB, and SQL Server (not officially supported). MariaDB (10.4 and later; 11.8 tested)
completes the migrations through the same `mysql+...://` URLs, and keeps the microseconds of
MageML's times since 0.9.6 (times stored before 0.9.6 keep whole seconds).

#### PostgreSQL
`export MAGE_DATABASE_CONNECTION_URL=postgresql+psycopg2://user:password@host:port/dbname`

To use a specific `schema_name` in PostgreSQL:

`export MAGE_DATABASE_CONNECTION_URL="postgresql+psycopg2://user:password@host:port/dbname?options=-c%%20search_path%%3Dschema_name"`

#### MSSQL
`export MAGE_DATABASE_CONNECTION_URL="mssql+pymssql://user:password@host:1433/dbname"`

MageML makes its tables at the first start. On SQL Server the access token column has no
index (SQL Server indexes no `VARCHAR(max)` column, and a sign-in provider's token can be
longer than it indexes); sign-ins look tokens up without it. Migrations are tested on
SQLite, PostgreSQL and SQL Server, each one down and up again.

### ulimit

ulimit is a built-in Linux command that allows viewing or limiting system resource used in processes.

The server raises its own limit of open files at its start, and its kernels and workers
inherit it: to 4096 when the limit is lower (macOS starts programs at 256), or to
`ULIMIT_NO_FILE` when it is set, as in `ULIMIT_NO_FILE=16384 mage start project`. It never
goes above the system's hard limit (`ulimit -Hn`); raise that one where the system sets it
(`/etc/security/limits.conf`, a container's `--ulimit nofile=`) if you need more. If you
still get `OSError: [Errno 24] Too many open files`, set `ULIMIT_NO_FILE` higher and restart
the server.
