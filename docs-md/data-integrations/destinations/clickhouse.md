# ClickHouse

*How to configure ClickHouse as a destination in MageML to write data to a ClickHouse database.*

Configure **ClickHouse** as a MageML destination to write tabular data into a ClickHouse
database. The destination runs on the engine (`mage-service`), installed with
`uv pip install "mage-ml[integrations]"`, and writes over ClickHouse's HTTP interface.

---

## Configuration Parameters

| Key | Description | Example Value | Required |
| --- | --- | --- | --- |
| `sqlalchemy_url` | The server, user, password and database, as a ClickHouse SQLAlchemy URL. | `clickhouse+http://mage:secret@localhost:8123/analytics` | ✅ |
| `table_name` | The table to write. Without it, the stream name's last `-` part, made a valid name. | `orders` | ❌ |
| `add_record_metadata` | Adds the `_sdc_` columns (below) to each row. | `true` | ❌ |
| `hard_delete` | On a new full table version, deletes the older rows (`true`, the default) or sets their `_sdc_deleted_at` (`false`). | `false` | ❌ |

---

## The URL

```
clickhouse+http://<username>:<password>@<host>:<port>/<database>?<options>
```

- `clickhouse://` and `clickhouse+http://` connect over HTTP, port 8123 unless the URL
  gives one. `clickhouse+https://` connects over HTTPS, port 8443.
- Without a user, the user is `default`; without a database, `default`. Percent-encode a
  password that holds `@`, `:` or `/` (`p@ss` is `p%40ss`).
- The database must exist. **Test connection** checks the server answers and has it.

Options, as the ClickHouse SQLAlchemy HTTP driver reads them:

| Option | What it does |
| --- | --- |
| `protocol=https` | HTTPS on the URL's port (8123 when it gives none). |
| `endpoint=<path>` | A path before the queries, for a server behind a proxy. |
| `verify=false` | Does not check the server's certificate. |
| `verify=<path>` | Checks the server's certificate against the CA certificates in this PEM file. |
| `cert=<path>` | Sends the client certificate and key in this PEM file. |
| `timeout=<seconds>` | Time to connect, and to wait for each answer (default: 300 s for a request). |
| `ddl_timeout=<seconds>` | ClickHouse's `distributed_ddl_task_timeout` for each query. |
| `header__<name>=<value>` | Sends this HTTP header with each request. |

`verify=true` checks certificates, as by default. Another option is logged and not used,
as the Python destination did not use it.

### Native protocol URLs

A `clickhouse+native://` URL (ClickHouse's TCP protocol, which the Python destination
used through clickhouse-driver) is written over the same server's HTTP interface: port
9000 becomes 8123, 9440 becomes 8443 with TLS, and no port means 8123 (8443 with
`secure=true`). A server whose HTTP interface is on another port takes
`http_port=<port>`. The driver's options map as follows:

| Option | Over HTTP |
| --- | --- |
| `secure=true` | HTTPS. |
| `verify=false` | Does not check the server's certificate. |
| `ca_certs=<path>` | Checks the server's certificate against these CA certificates. |
| `certfile=<path>`, `keyfile=<path>` | The client certificate and its key. |
| `connect_timeout=<seconds>` | Time to connect. |
| `send_receive_timeout`, `sync_request_timeout` | Time to wait for each answer (the longer). |
| `compression`, `client_name`, `alt_hosts`, `ciphers`, `ssl_version`, ... | Not used over HTTP; logged. |
| any other | A ClickHouse setting sent with each query, as clickhouse-driver sends it. |

---

## Tables, columns and values

The table is made on the first sync: a `MergeTree` with the stream's key properties as its
primary key (`allow_nullable_key`, so a key that allows null works), and one column a
property:

| JSON schema | ClickHouse |
| --- | --- |
| `integer` | `Int64` |
| `number` | `Float64` |
| `boolean` | `Bool` |
| `string`, `format: date-time` | `DateTime64(6, 'UTC')` |
| `string`, `format: date` | `Date32` |
| other (`string`, `object`, `array`, a time) | `String` |

A type that allows `null` is `Nullable(...)`, and so is a list of types, which takes the
first that is not `string` (`["string", "integer"]` is `Nullable(Int64)`). An existing
table gets the columns it lacks; a column of another type stops the sync with both types
named. Each sync appends.

A `number` property also goes into a `Decimal` column of a table made beforehand, of the
same nullability, with every digit it has in the stream: make the table first for exact
numbers, since a `Float64` column keeps 15 to 17 significant digits. ClickHouse keeps the
column's scale, cutting further digits (`0.075` is `0.07` in `Decimal(18, 2)`), and a value
with more integer digits than the column holds stops the sync. Before 0.9.3 such a column
stopped the sync with "Altering columns is not supported".

Column and table names are made valid as singer-sdk made them, so tables the earlier
Python program made keep their names: lower case, spaces and punctuation as `_`, other
characters left out (`Größe` is `gre`), a leading digit spelled as a letter (`1abc` is
`babc`). Two names that become the same, or a name with nothing left, stop the sync.

Dates and date-times are written as UTC. The destination reads ISO 8601 (`T` or a space,
an offset, `Z`), `YYYYMMDD`, `YYYY/MM/DD`, `MM/DD/YYYY` (day first when the first number
passes 12), a year or a year and month alone (the 1st), a time alone (1970-01-01), and
dates with a month name (`Feb 29 2024 3:04 PM`, `29-Feb-2024`, `Thu, 29 Feb 2024 12:34:56
GMT`), with `AM`/`PM`, `UTC` or `GMT`. These stop the sync with the column and the value,
since the date meant is not certain: a zone name other than UTC or GMT (`10:00 EST`), a
two-digit year (`Feb 3 24`), a month name without a year (`Feb 28`), a weekday alone.

---

## Record metadata

With `add_record_metadata: true`, each row gets six columns, added after the stream's own
(a column the stream already has keeps its place):

| Column | Value |
| --- | --- |
| `_sdc_extracted_at` | The record's `time_extracted` |
| `_sdc_received_at` | When the destination read the record |
| `_sdc_batched_at` | The same |
| `_sdc_deleted_at` | The record's own `_sdc_deleted_at` |
| `_sdc_sequence` | When the destination read it, in milliseconds since 1970 |
| `_sdc_table_version` | The record's `version` |

Without it, `_sdc_` fields are left out of the rows, except `_sdc_table_version` in
versioned streams (below).

---

## Full table versions

The MongoDB and Salesforce sources version their full table syncs: each record carries the
sync's version, and an `ACTIVATE_VERSION` message ends the sync. The destination writes
each record's version in `_sdc_table_version` (a column added when the first one comes)
and, on `ACTIVATE_VERSION`, writes the records it holds, then removes the rows of older
versions (or without one): the table holds the last full sync. With `hard_delete: false`
those rows stay, with `_sdc_deleted_at` set to the time (a ClickHouse mutation, waited
for). A table the earlier Python program versioned (`_sdc_table_version` as `Int32`) is
taken as it is.

---

## Writes and failures

- Up to 100,000 records an insert, so the table has fewer parts to merge.
- An insert that fails because the server restarted, was unreachable or was busy
  (TOO_MANY_PARTS, memory, timeouts) is sent again after 1, 2, 4, 8 and 16 seconds
  (`MAGE_SINGER_RETRIES`, `MAGE_SINGER_RETRY_SECONDS`). A value ClickHouse refuses stops
  the sync at once.
- A batch sent again is kept once, even when ClickHouse wrote it and only its answer was
  lost: each insert carries an `insert_deduplication_token` of its run and batch. Tables
  the destination makes have `non_replicated_deduplication_window = 100`, which ClickHouse
  needs to honor the token; a plain `MergeTree` table made before gets the setting at the
  next sync (an `ALTER TABLE ... MODIFY SETTING`; a user without the right to alter it keeps
  the table as it is). Replicated tables deduplicate already.
- Names are quoted, so a column or table named like a keyword works; a table another
  writer makes at the same time is taken as it is.
- `stream_maps` (singer-sdk's inline mappings) are not read: transform the records in a
  transformer block before the destination. `BATCH` messages (singer-sdk's batch mode)
  are read: the records of their JSON lines files, gzip or not, on this machine
  ([details](overview.md#output-of-singer-taps)).

Measured on 1M records of 8 columns (ClickHouse 25.8 in Docker, Apple silicon): 2.9 s and
172 MB, where the earlier Python program took 33.8 s and 442 MB. The
[ClickHouse load tutorial](../../guides/clickhouse-rust-destination.md) loads a million rows.

---

## FAQs

### Can I use a secure connection?

Yes: `clickhouse+https://host:8443/database`, or `?protocol=https` with the server's HTTPS
port. `verify` and `cert` set the certificates.

### What happens if `table_name` is not provided?

MageML uses the stream name's last `-` part as the table name, made a valid name
(`shop-My Orders` writes `my_orders`).

---

## Related Resources

- [ClickHouse HTTP interface](https://clickhouse.com/docs/en/interfaces/http)
- [ClickHouse Official Documentation](https://clickhouse.com/docs/en/)
