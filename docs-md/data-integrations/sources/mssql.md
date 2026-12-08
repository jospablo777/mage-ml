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
Microsoft's ODBC driver, which MageML does not use; set up a SQL login for MageML instead. On Azure SQL, a contained database user with a password works:

```sql
CREATE USER mageml WITH PASSWORD = '...';
ALTER ROLE db_datareader ADD MEMBER mageml;
```

A server that allows Microsoft Entra sign-in only has to allow SQL authentication too.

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
  `float`, `real`), dates and times (date-time), other types as text. A discovery chosen as
  a deadlock victim, or cut by a lost connection, is tried again after 1, 2, 4, 8 and 16
  seconds, each retry a WARNING line (`MAGE_SINGER_RETRIES`, `MAGE_SINGER_RETRY_SECONDS`).
- `FULL_TABLE`, `INCREMENTAL` and `LOG_BASED` ([below](#log-based-replication)) streams. A
  stream is one query; its rows stream in as the server sends them. A read cut short by a lost connection continues after its last row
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
- A `sql_variant` column takes any value (`{}` in the catalog, a JSON column in the
  destinations, `JSONB` in PostgreSQL): each value is read as a column of its base type
  reads it, a number as a number, a `decimal` with every digit, text as text, a date as
  ISO 8601. The Python program failed on it.
- CLR types (`geography`, `hierarchyid`) cannot be read: leave those columns out of the
  stream, or read a view that casts them.
- Different from the Python program: comparisons for bookmarks and filters cast to types
  SQL Server has (its `BOOL`, `TEXT`, `DECIMAL` and `VARCHAR` casts failed or cut values),
  date-times are ISO 8601 throughout (it wrote two formats and dropped a `datetimeoffset`'s
  offset), and pages use `OFFSET ... FETCH`.

The [SQL Server to PostgreSQL tutorial](../../guides/sqlserver-to-postgres.md) copies a table, then
only its changed rows.

## Log-based replication

A `LOG_BASED` stream reads the table's changes from SQL Server's change data capture
(CDC). The Python source refused it. The
[SQL Server changes tutorial](../../guides/sqlserver-log-based.md) runs one.

- **The first sync** reads where CDC's log ends, then the table, then bookmarks that
  position (`lsn`, as `0x` and 20 hex digits) and the table's capture instance.
- **Each later sync** reads the capture instance's changes after the bookmark, up to where
  the log ended when the sync began, in commit order. An insert or an update is the new
  row; an update of the key comes as a delete of the old key and an insert; a delete is
  the deleted row with `_mage_deleted_at` set to when it was read.
- **Changes made while the table was first read** come again. The stream's SCHEMA sets the
  table's key as its unique constraint (unless the catalog names one) with `UPDATE`, so the
  destination updates them in place.

Turn CDC on for the database and the table (a member of `sysadmin` for the first, of
`db_owner` for the second):

```sql
EXEC sys.sp_cdc_enable_db;
EXEC sys.sp_cdc_enable_table @source_schema = N'dbo', @source_name = N'orders',
  @role_name = NULL;
```

SQL Server Agent runs CDC's capture job, which writes the changes; without it the source
finds none and says so. The user reads the change tables (`db_owner`, or the gating role
`@role_name` names).

These stop the sync with the reason:

- A table renamed or dropped: take the stream out of the catalog, or discover the source
  again and select the table by its new name (a new stream, copied in full).
- A table without CDC.
- A selected column the capture instance does not capture: leave it out, or capture it
  in a new capture instance (`@captured_column_list`).
- A bookmark older than what CDC keeps (its cleanup job keeps three days by default).
  Delete the stream's state to read the table again.

100,000 changes of an 8-column table read in 0.65 s with 12 MB at most (release build,
Azure SQL Edge in Docker, Apple silicon). Discovery leaves out the tables SQL Server makes
for itself in the schema, such as the `dbo.systranschemas` CDC adds.
