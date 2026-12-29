# ClickHouse

Reads the tables of a ClickHouse database into any destination, over ClickHouse's HTTP
interface. The source runs on MageML's engine (`mageml-engine` 0.2.10 or later) and reads each
table's rows as they arrive, so a table of any size syncs in bounded memory.

## Configuration

| Key | Description | Sample value |
| --- | --- | --- |
| `host` | The server's host name. | `clickhouse.internal` |
| `port` | Its HTTP port: `8123`, or `8443` with TLS. | `8123` |
| `username` | The user that reads the tables. | `pipelines` |
| `password` | Its password. | `{{ mage_secret_var('clickhouse_password') }}` |
| `database` | The database whose tables are the streams. | `analytics` |
| `secure` | (Optional) TLS (HTTPS). Default: `false`. | `true` |
| `sqlalchemy_url` | (Optional) In place of the keys above, a URL as the [ClickHouse destination](../destinations/clickhouse.md) takes it. | `clickhouse+https://user:password@host:8443/analytics` |
| `batch_fetch_limit` | (Optional) Rows read per query. | `50000` |

## Streams and replication

Each table of the database is a stream, and its primary key's columns are the stream's key
properties.

| Method | What it reads |
| --- | --- |
| `FULL_TABLE` | The whole table, each sync. |
| `INCREMENTAL` | The rows past the bookmark of its replication key, such as `updated_at` or an increasing `id`. |
| `LOG_BASED` | Not offered: ClickHouse has no change log to read. |

## Values

| ClickHouse | Record |
| --- | --- |
| `Int8` to `Int64`, `UInt8` to `UInt32` | Integers |
| `UInt64`, `Int128`, `UInt128`, `Int256`, `UInt256` | Exact whole numbers, every digit kept (`NUMERIC` in PostgreSQL, whose `BIGINT` stops at 2^63) |
| `Decimal(p, s)` | Exact numbers, with their scale (`1.10`) |
| `Float32`, `Float64` | Numbers (`NaN` as null) |
| `DateTime`, `DateTime64` | Times in UTC, ISO 8601: `2026-12-20T16:00:00.123456+00:00` |
| `Date`, `Date32` | Dates |
| `Array`, `Map`, `Tuple`, `JSON` | JSON values (objects in the catalog) |
| `String`, `Enum`, `UUID`, `IPv4`, `IPv6` | Text |

## Tutorial: ClickHouse into PostgreSQL, incrementally

1. Create a pipeline of type **Data integration** and choose **ClickHouse** as the source.
   Fill its settings, with the password as a secret:

   ```yaml
   host: clickhouse.internal
   port: 8123
   username: pipelines
   password: "{{ mage_secret_var('clickhouse_password') }}"
   database: analytics
   ```

2. Select the stream `orders`. Set its replication method to `INCREMENTAL` and its
   replication key to `updated_at`, a column that grows with each change of a row.
3. Choose **PostgreSQL** as the destination, with `orders.id` as the unique key and
   `UPDATE` as the conflict method, so a row read again replaces its copy.
4. Run the pipeline once. The first sync reads every row; its log ends with the bookmark of
   `updated_at`. Run it again: it reads only the rows changed since.

Check it: after one change in ClickHouse,

```sql
-- In ClickHouse
INSERT INTO analytics.orders VALUES (7, 'late', now64(6));
```

the next run writes one row, and `SELECT count(*) FROM orders` in PostgreSQL grows by one.
