# MSSQL (Microsoft SQL Server)

*Write MageML pipeline data into SQL Server tables, appended or upserted by key.*

## Configuration

| Key | Description | Example value | Required |
| --- | --- | --- | --- |
| `host` | Host name of the server. | `172.20.0.2` | ✅ |
| `port` | Port of the server. Defaults to `1433`. | `1433` | |
| `database` | Database to write to. | `msdb` | ✅ |
| `schema` | Schema of the table; made when missing. | `dbo` | ✅ |
| `table` | Table to write; made when missing. | `users` | ✅ |
| `username` | A SQL Server login. | `guest` | ✅ |
| `password` | Its password. | `abc123...` | ✅ |

## Optional configuration

| Key | Description | Example value |
| --- | --- | --- |
| `encrypt` | Connect with TLS. Defaults to `true`; `false` for a server without TLS, such as Babelfish for PostgreSQL. | `true` |
| `trust_server_certificate` | Accept the server's certificate without checking it. Defaults to `true`. | `false` |
| `skip_schema_creation` | Skip creating the schema. | `true` |
| `lower_case` | Column names in lower case. Defaults to `true`. | `true` |
| `keep_identity` | Write the stream's values into the table's identity column (`IDENTITY_INSERT`, bulk load's `KEEP_IDENTITY`). Defaults to `false`. | `true` |

The destination connects with SQL Server logins; Azure AD modes need Microsoft's ODBC
driver, which MageML does not use. On Azure SQL, a contained database user with a password works:

```sql
CREATE USER mageml WITH PASSWORD = '...';
ALTER ROLE db_datareader ADD MEMBER mageml;
ALTER ROLE db_datawriter ADD MEMBER mageml;
ALTER ROLE db_ddladmin ADD MEMBER mageml;
```

A server that allows Microsoft Entra sign-in only has to allow SQL authentication too.

A `driver` setting (the ODBC driver the Python program loaded, such as `ODBC Driver 18 for
SQL Server`) is not needed and not read: the engine speaks SQL Server's protocol itself, so
a config written for the Python program works as it is.

## How the destination writes

The destination runs on the engine (`mage-service`), installed with
`uv pip install "mage-ml[integrations]"`, speaking SQL Server's protocol itself (no ODBC
driver). It replaced MageML's Python program, which needed Microsoft's driver; its behavior
was ported from that program's code.

- The table gets `BIGINT`, `FLOAT`, `BIT`, `NVARCHAR(MAX)`, `DATETIMEOFFSET(6)` for
  date-times, and `NVARCHAR(MAX)` JSON for objects and arrays; key and unique columns of
  text are `NVARCHAR(450)`, which an index holds. Columns are `NOT NULL` where the schema
  allows no null, the key is the primary key. New columns of a stream are added.
- Column names are cleaned as the MySQL destination cleans them: lower case, characters
  other than letters, digits and `_` made `_`, and `_` before a reserved word (`name` is
  `_name`).
- Rows go by bulk load, each value in its column's type, so a table made before (with other
  types) keeps them. Identity and computed columns are the server's: a stream with a value
  for one stops before anything is written and names the column. With `keep_identity:
  true` the stream's values go into the identity column (an upsert keeps the existing
  rows' identity values), and the server numbers its own rows after them. A table with `money`, `datetime`, `text` or `xml` columns
  gets `INSERT` statements of up to 1,000 rows instead, as does one with `decimal` columns
  on Babelfish for PostgreSQL.
- A batch is one transaction: a run stopped in the middle leaves none of its rows.
- With unique constraints and a conflict method, the batch is staged in a temporary table,
  then rows whose key matches are updated (`UPDATE`) or kept (`IGNORE`) and the others
  inserted; a key's last record in the batch wins.
- 1M rows of six columns written in 20 s with 220 MB (Babelfish for PostgreSQL, release
  build; `INSERT` statements took 140 s and 742 MB).
- Tested on Microsoft's SQL Server and on Babelfish for PostgreSQL. SQL Server refused every
  bulk load into a `datetimeoffset` or `time` column of a scale under 7 (which every table
  the destination makes has) until MageML patched its SQL Server driver (I-800).
- Different from the Python program: its `DECIMAL` dropped every fraction, its `CHAR(255)`
  padded text, refused longer text and lost characters outside the database's code page,
  booleans and date-times were `CHAR(52)` text, a batch of more than 1,000 rows failed, and
  upserts used `MERGE`.

The [PostgreSQL to SQL Server tutorial](../../guides/postgres-to-sqlserver.md) copies a table and
updates its changed rows.
