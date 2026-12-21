# Database

By default, MageML uses SQLite to store orchestration data (trigger, pipeline run, and block run). To use a different database, you can set the `MAGE_DATABASE_CONNECTION_URL` environment variable.

In production, you can set the environment variable in the corresponding Terraform script.

## PostgreSQL
`export MAGE_DATABASE_CONNECTION_URL=postgresql+psycopg2://user:password@host:port/dbname`

To use a specific `schema_name` in PostgreSQL:

`export MAGE_DATABASE_CONNECTION_URL="postgresql+psycopg2://user:password@host:port/dbname?options=-c%20search_path%3Dschema_name"`

`-csearch_path%3Dschema_name` works too. MageML makes the schema if it is missing and sets it
as the role's `search_path` in that database, so the role needs `CREATE` on the database (on
PostgreSQL 15 and later, a role that is not the database's owner may not write to `public`).
Other `options` of the URL, such as `-c statement_timeout=60000`, reach MageML's connections;
MageML adds `-c timezone=utc` after them.

Over TLS, add libpq's settings to the URL: `sslmode=verify-full` (or `verify-ca`) and
`sslrootcert=/path/to/ca.pem`. The `mage` command's Rust front end, the gateway and the
server read them the same way, as libpq does: with `sslrootcert` its certificates are the
only trusted roots, and `verify-ca` without it needs `~/.postgresql/root.crt`.

MageML's connections probe a server that stops answering: after 30 s without traffic, every
10 s, and give up after three missed probes, so a failover or a dropped network ends a waiting
query in about a minute instead of libpq's two hours. `keepalives`, `keepalives_idle`,
`keepalives_interval` and `keepalives_count` in the URL's query replace those values.

MageML runs behind PgBouncer in transaction pooling mode, and its tables work on PostgreSQL 13
to 18.

### Get credentials from AWS Secret Manager

You can also instruct MageML to fetch your Postgres DB credentials from AWS Secret Manager. You will need to
set the following environment variables:

| Variable | Value |
| --- | --- |
| `AWS_DB_SECRETS_NAME` | name of secret in AWS Secret Manager |
| `AWS_DEFAULT_REGION` | AWS region the secret is stored in |
| `AWS_ACCESS_KEY_ID` | AWS access key id (not needed if using IAM role to authenticate) |
| `AWS_SECRET_ACCESS_KEY` | AWS secret access key (not needed if using IAM role to authenticate) |

The expected format of the secret is JSON string with the following keys:
* username
* password
* engine (must be `postgres`)
* host
* port
* dbname

## MSSQL (not officially supported)
`export MAGE_DATABASE_CONNECTION_URL="mssql+pymssql://user:password@host:1433/dbname"`

pymssql needs no ODBC driver. An `mssql+pyodbc` URL works where pyodbc and an ODBC driver
are installed (not in MageML's image).

## Database migrations

When the server starts, it runs the Alembic migrations of the orchestration database up
to the latest revision, under a database lock so two processes do not migrate the same
database at once. MageML has no command to diagnose, roll back or stamp migrations. Back up
the database before you upgrade MageML: an older MageML stops on a database a newer one
upgraded (from 0.9.9), so going back to an older version means restoring that backup.
