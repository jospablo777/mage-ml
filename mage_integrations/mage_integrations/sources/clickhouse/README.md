# ClickHouse

Reads the tables of a ClickHouse database, over ClickHouse's HTTP interface. The source runs on
MageML's engine (`mageml-engine` 0.2.10 or later).

## Config

| Key | Description | Sample value |
| --- | --- | --- |
| `host` | The server's host name. | `clickhouse.internal` |
| `port` | Its HTTP port: 8123, or 8443 with TLS. | `8123` |
| `username` | The user that reads the tables. | `pipelines` |
| `password` | Its password. | `{{ mage_secret_var('clickhouse_password') }}` |
| `database` | The database whose tables are the streams. | `analytics` |
| `secure` | (Optional) TLS (HTTPS). Default: `false`. | `true` |
| `sqlalchemy_url` | (Optional) In place of the keys above, a URL as the ClickHouse destination takes it. | `clickhouse+https://user:password@host:8443/analytics` |

### Optional configs

| Key | Description | Sample value |
| --- | --- | --- |
| `batch_fetch_limit` | Rows read per query (each query's rows stream in as they arrive). | `50000` |

## Streams

Each table of the database is a stream; its primary key's columns are the stream's key
properties.

- `FULL_TABLE` reads the whole table.
- `INCREMENTAL` reads the rows past the bookmark of its replication key, such as an
  `updated_at` or an increasing id.
- `LOG_BASED` is not offered: ClickHouse has no change log to read.

## Values

| ClickHouse | Record |
| --- | --- |
| `Int8` to `Int64`, `UInt8` to `UInt32` | Integers |
| `UInt64`, `Int128`, `UInt128`, `Int256`, `UInt256` | Exact whole numbers, every digit kept (`NUMERIC` in PostgreSQL, whose `BIGINT` stops at 2^63) |
| `Decimal(p, s)` | Exact numbers, with their scale |
| `Float32`, `Float64` | Numbers (`NaN` as null) |
| `DateTime`, `DateTime64` | Times in UTC, ISO 8601 (`2026-12-20T16:00:00.123456+00:00`) |
| `Date`, `Date32` | Dates |
| `Array`, `Map`, `Tuple`, `JSON` | JSON values (objects in the catalog) |
| `String`, `Enum`, `UUID`, `IPv4`, `IPv6` | Text |
