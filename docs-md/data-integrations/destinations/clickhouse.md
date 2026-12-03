# ClickHouse

*How to configure ClickHouse as a destination in MageML to write data to a ClickHouse database.*

Configure **ClickHouse** as a MageML destination to write tabular data into a ClickHouse database using the SQLAlchemy driver.

---

## Configuration Parameters

Provide the following parameters to use ClickHouse as a destination:

| Key             | Description                                                                                  | Example Value                                | Required |
|------------------|----------------------------------------------------------------------------------------------|----------------------------------------------|----------|
| `sqlalchemy_url` | SQLAlchemy connection string used to connect to ClickHouse. Includes host, user, password, etc. | `clickhouse://default:@localhost/default`    | ✅        |
| `table_name`     | (Optional) Name of the destination table to write data into. If omitted, the stream name will be used. | `abc123`                                      | ❌        |

---

## SQLAlchemy URL Format

The `sqlalchemy_url` should follow this structure:

```
clickhouse://<username>:<password>@<host>:<port>/<database>
```

**Examples:**

- Without password (using default database):
  `clickhouse://default:@localhost/default`

- With credentials:
  `clickhouse://user:pass123@127.0.0.1:9000/analytics_db`

Ensure the database exists in ClickHouse before running the pipeline.

---

## The Rust destination

With the stream engine installed (`uv pip install "mage-ml[services]"`) and a
`clickhouse+http://` or `clickhouse+https://` URL, MageML writes to ClickHouse with the
engine's Rust program instead of the Python one. It makes the same tables (types, keys,
MergeTree) and writes the same values and state. Measured on 1M records of 8 columns
(ClickHouse 25.8 in Docker, Apple silicon):

| | Python | Rust |
| --- | --- | --- |
| 1M records | 33.8 s, 442 MB | 2.9 s, 172 MB |
| 10 records | 0.81 s, 108 MB | 0.02 s, 18 MB |

- Rows go over ClickHouse's HTTP interface as the same `VALUES` text the Python driver
  sends, so ClickHouse converts each value as before; up to 100,000 records an insert
  (Python: 10,000), so the table has fewer parts to merge.
- An insert that fails because the server restarted, was unreachable or was busy
  (TOO_MANY_PARTS, memory, timeouts) is sent again after 1, 2, 4, 8 and 16 seconds
  (`MAGE_SINGER_RETRIES`, `MAGE_SINGER_RETRY_SECONDS`); the Python program failed. A
  value ClickHouse refuses fails at once.
- Dates and date-times are read in the forms sources write as numbers: ISO 8601 with `T`
  or a space, offsets and `Z`, `YYYYMMDD`, `YYYY/MM/DD`, `MM/DD/YYYY` (day first when the
  first number passes 12), a year or year and month alone, a time alone. A date written
  in words (`Feb 29 2024`) fails with a message; the Python program reads those.
- Names are quoted, so a column or table named like a keyword works; a table another
  writer makes at the same time is taken as it is.
- `clickhouse://` and `clickhouse+native://` URLs, URL options other than `protocol`,
  `stream_maps`, `add_record_metadata` and `datetime_error_treatment` run on the Python
  program. `MAGE_SINGER_RUNTIME` chooses: `auto` (the default), `rust` or `python`. The
  [Rust ClickHouse load tutorial](../../guides/clickhouse-rust-destination.md) compares the two on
  your machine.

Fixed in both programs: a record that left a field out failed its batch; a stream named
`<schema>-<table>` wrote into a database that was not there; a key column that allows
null stopped the table from being made; a column typed by `anyOf` lost its nulls; a time
became today's date at that time.

---

## Requirements

- The ClickHouse database must be reachable from the MageML environment.
- MageML requires the [`clickhouse-connect`](https://pypi.org/project/clickhouse-connect/) Python package to be installed.
- The target table should match the schema or allow dynamic schema creation depending on your setup.

---

## FAQs

### Can I use a secure connection?

Yes. To use HTTPS or TLS-secured connections, ensure your SQLAlchemy URL includes the appropriate protocol and port, and that your ClickHouse server supports it.

### What happens if `table_name` is not provided?

MageML uses the stream name as the destination table name.

---

## Related Resources

- [ClickHouse SQLAlchemy Docs](https://clickhouse.com/docs/en/integrations/sqlalchemy)
- [ClickHouse Official Documentation](https://clickhouse.com/docs/en/)
- [clickhouse-connect PyPI Package](https://pypi.org/project/clickhouse-connect/)
