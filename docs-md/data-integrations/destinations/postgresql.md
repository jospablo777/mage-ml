# PostgreSQL

*How to configure PostgreSQL as a destination in MageML to write pipeline data into a PostgreSQL table using direct database credentials and optional schema/table controls.*

![PostgreSQL logo](https://user-images.githubusercontent.com/78053898/198754309-2ef713a7-62c8-4ea8-9ebb-8c24ed038cb3.png)

---

## Overview

Use **PostgreSQL** as a destination in MageML to export structured data from your pipelines directly into a PostgreSQL table. MageML supports both self-hosted and cloud-hosted PostgreSQL instances such as **Supabase**, **Render**, and **AWS RDS**.

MageML creates the target table and insert pipeline output rows into it, with support for schema selection, lowercase column naming, and reserved keyword handling.

---

## Configuration Parameters

Provide the following credentials when setting up PostgreSQL as a destination:

| Key         | Description                                                                                             | Example Value                     | Required |
|--------------|---------------------------------------------------------------------------------------------------------|-----------------------------------|----------|
| `database`   | Name of the PostgreSQL database where data will be written.                                             | `demo`                            | ✅        |
| `host`       | Hostname or IP address of the PostgreSQL server.                                                       | `db.example.com`                  | ✅        |
| `port`       | Port used by the PostgreSQL service. Default is `5432`.                                                 | `5432`                            | ✅        |
| `username`   | Username with access to the target database and schema.                                                 | `guest`                           | ✅        |
| `password`   | Password for the PostgreSQL user.                                                                       | `abc123...`                       | ✅        |
| `schema`     | Name of the schema where the table will be created.                                                     | `public`                          | ✅        |
| `table`      | Name of the table MageML writes records into.                                                           | `dim_users_v1`                    | ✅        |

---

## Optional Parameters

| Key                    | Description                                                                                                                         | Example Value      |
|-------------------------|-------------------------------------------------------------------------------------------------------------------------------------|---------------------|
| `skip_schema_creation` | If `true`, MageML skips running `CREATE SCHEMA`. Use this if the schema already exists. [See issue](https://github.com/mage-ai/mage-ai/issues/3416) | `true`              |
| `lower_case`           | If `true`, MageML converts all column names to lowercase. Default is `true`.                                                     | `true`              |
| `allow_reserved_words` | If `true`, MageML allows column names that are PostgreSQL reserved words. Default is `false`.                                    | `true` or `false`   |

---

## The Rust destination

With the stream engine installed (`uv pip install "mage-ml[services]"`), MageML writes to
PostgreSQL with the engine's Rust program instead of the Python one. It writes the same
tables, columns, types and values, and the same state; only the speed and the memory change.
Measured on 1M rows of 8 columns (PostgreSQL 17 in Docker, Apple silicon):

| | Python | Rust |
| --- | --- | --- |
| Into a new table | 20.6 s | 2.5 s |
| Again, every row updated by key | 22.5 s | 4.2 s |
| Peak memory | 1.11 GB | 0.23 GB |

- Each batch (up to `maximum_batch_size_mb`, 100 MB of lines by default) is one
  transaction: it is written whole or not at all, and the state moves on only after it
  commits. A run stopped in the middle of a batch leaves none of its rows; the next run
  writes the batch again.
- Rows go by `COPY`. With unique constraints they pass through a temporary table and
  `INSERT ... ON CONFLICT`, as before; into an empty table they are copied straight in.
- Batches of one stream running at the same time wait for each other's `CREATE TABLE`.
- A column added to the stream's schema while a run is under way is added to the table
  before its rows are written.
- The connection reads `PGSSLMODE`, `PGSSLROOTCERT`, `PGTZ`, `PGDATESTYLE`, `PGOPTIONS`,
  `PGCONNECT_TIMEOUT` and `PGPASSWORD`, as the Python program's driver did; `sslmode` and
  `sslrootcert` in the config work too.
- Each batch's log line `Export data completed.` says its rows (`records_inserted`) and its
  time (`write_ms`).
- A batch that fails because the connection was lost, the server restarted, or a deadlock
  or serialization failure ended its transaction is written again on a new connection,
  after 1, 2, 4, 8 and 16 seconds; each retry is a WARNING line with its cause. A batch is
  one transaction, so a retry writes nothing twice. `MAGE_SINGER_RETRIES` (5) and
  `MAGE_SINGER_RETRY_SECONDS` (1) change how many and how soon.
- Errors carry PostgreSQL's own detail, hint and place (for a value it refuses, the line and
  column of the batch).

`MAGE_SINGER_RUNTIME` chooses: `auto` (the default: Rust when the installed engine has the
destination), `rust` (an error when it cannot be used, which says why) or `python`. A
project's own destination module always runs as it is. The [Rust destination
tutorial](../../guides/postgres-rust-destination.md) compares the two on your machine.

## Notes

- Ensure the user has `CREATE TABLE`, `INSERT`, and optionally `CREATE SCHEMA` privileges.
- MageML supports exporting data to **existing tables** or **creating new tables** based on the pipeline output schema.
- If your database is hosted on platforms like Heroku or AWS RDS, make sure the network settings allow inbound connections from MageML.

---

## Related Resources

- [PostgreSQL Documentation](https://www.postgresql.org/docs/)
- [PostgreSQL Reserved Keywords](https://www.postgresql.org/docs/current/sql-keywords-appendix.html)
- [SQLAlchemy PostgreSQL Dialect](https://docs.sqlalchemy.org/en/20/dialects/postgresql.html)
