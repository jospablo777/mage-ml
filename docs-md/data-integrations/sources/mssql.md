# MSSQL (Microsoft SQL Server)

*Read SQL Server tables into MageML pipelines: full copies or rows changed since the last run.*

## Configuration

| Key | Description | Sample value |
| --- | --- | --- |
| `host` | Host name of the server. | `172.20.0.2` |
| `port` | Port of the server. Defaults to `1433`. | `1433` |
| `database` | Database to read from. | `msdb` |
| `schema` | Schema of the tables to read. | `dbo` |
| `username` | A SQL Server login. | `guest` |
| `password` | Its password. | `abc123...` |

<br/>

### Optional configuration

| Key | Description | Sample value |
| --- | --- | --- |
| `encrypt` | Connect with TLS. Defaults to `true`; `false` for a server without TLS, such as Babelfish for PostgreSQL. | `true` |
| `trust_server_certificate` | Accept the server's certificate without checking it. Defaults to `true`. | `false` |

The source connects with SQL Server logins. Azure AD modes (`authentication`) need
Microsoft's ODBC driver, which MageML does not use; set up a SQL login for MageML instead.

A `driver` setting (the ODBC driver the Python program loaded, such as `ODBC Driver 18 for
SQL Server`) is not needed and not read: the engine speaks SQL Server's protocol itself, so
a config written for the Python program works as it is.

> [!NOTE]
> The MSSQL source connects directly. It does not support SSH tunnels.

## How the source reads

The source runs on the engine (`mage-service`), installed with
`uv pip install "mage-ml[integrations]"`. It speaks SQL Server's protocol itself (TDS), so no
ODBC driver is installed. It replaced MageML's Python program, which needed Microsoft's
driver; its behavior was ported from that program's code.

- Discovery lists the schema's tables and their columns in column order, the primary key as
  the stream's key. Integers, `bit` (boolean), numbers (`decimal`, `numeric`, `money`,
  `float`, `real`), dates and times (date-time), other types as text.
- `FULL_TABLE` and `INCREMENTAL` streams. A stream is one query; its rows stream in as the
  server sends them. A read cut short by a lost connection continues after its last row
  when the stream has a key.
- Values: integers and booleans as themselves, `decimal`, `numeric` and `money` exact with
  their scale's digits, `float` and `real` as numbers, text as it is (`char` padded), `text`
  and `ntext` whole, `uniqueidentifier` in capitals, dates and times in ISO 8601
  (`datetimeoffset` with its offset), bytes as `\x` and hex. A `datetime` (1/300 s ticks)
  is written to the millisecond as SQL Server shows it (`.003`, `.007`, `.997`). A `time` of
  24:00:00, which Babelfish stores for `TIME(7) '23:59:59.9999999'`, stays `24:00:00`.
- Compared with the Python program on SQL Server, on a table of every type: the same
  catalog and records, but for bytes (Python wrote raw characters when they decoded as
  UTF-8), and `bit` and `money` typed boolean and number (Python typed them string). Tested
  on Microsoft's SQL Server and on Babelfish for PostgreSQL.
- 1M rows of six columns read in 1.6 s with 21 MB (Babelfish for PostgreSQL, release build).
- `sql_variant` and CLR types (`geography`, `hierarchyid`) cannot be read: leave those
  columns out of the stream, or read a view that casts them.
- Different from the Python program: comparisons for bookmarks and filters cast to types
  SQL Server has (its `BOOL`, `TEXT`, `DECIMAL` and `VARCHAR` casts failed or cut values),
  date-times are ISO 8601 throughout (it wrote two formats and dropped a `datetimeoffset`'s
  offset), and pages use `OFFSET ... FETCH`.

The [SQL Server to PostgreSQL tutorial](../../guides/sqlserver-to-postgres.md) copies a table, then
only its changed rows.
