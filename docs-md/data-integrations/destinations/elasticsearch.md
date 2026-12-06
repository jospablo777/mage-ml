# Elasticsearch

*How to configure Elasticsearch as a destination in MageML to stream or batch index records into an Elasticsearch cluster using custom index metadata, authentication, and bulk operations.*

![Elasticsearch logo](https://static-www.elastic.co/v3/assets/bltefdd0b53724fa2ce/blt280217a63b82a734/6202d3378b1f312528798412/elastic-logo.svg)

---

## Configuration Parameters

By default, the stream's `table` name is the Elasticsearch **index** name.

| Key               | Description                                                                                                                                                 | Default     | Required     |
|--------------------|-------------------------------------------------------------------------------------------------------------------------------------------------------------|-------------|--------------|
| `scheme`           | HTTP scheme used to connect to Elasticsearch (`http` or `https`).                                                                                           | `http`      | ✅            |
| `host`             | Elasticsearch host. Can be a domain or IP address.                                                                                                           | `localhost` | ✅            |
| `port`             | Elasticsearch port.                                                                                                                                        | `9200`      | ✅            |
| `username`         | Username for basic authentication.                                                                                                                          | `None`      | ❌            |
| `password`         | Password for basic authentication.                                                                                                                          | `None`      | ❌            |
| `bearer_token`     | Bearer token for token-based authentication.                                                                                                                | `None`      | ❌            |
| `api_key_id`       | API key ID for key-based authentication.                                                                                                                    | `None`      | ❌            |
| `api_key`          | API key for key-based authentication.                                                                                                                       | `None`      | ❌            |
| `ssl_ca_file`      | Path to SSL certificate file used for TLS verification.                                                                                                     | `None`      | ❌            |
| `verify_certs`     | Whether to verify SSL certificates when using HTTPS.                                                                                                        | `True`      | ❌            |
| `index_format`     | The index name: a Jinja template (see below).                                                                                                               | `{{ stream_name }}` | ❌     |
| `index_schema_fields` | Per stream, names for record values (JSONPath) that `index_format` uses.                                                                               | `None`      | ❌            |
| `_op_type`         | The bulk action: `index`, `create` (data streams) or `update` (the record's fields update the document `_id` names).                                       | `index`     | ❌            |
| `metadata_fields`  | Per stream, the bulk action's metadata from record values (JSONPath): `_id`, `routing`, `pipeline`, `version`, ...                                          | `None`      | ❌            |
| `bulk_kwargs`      | *(Optional)* the bulk helpers' arguments: see [Bulk requests](#bulk-requests). | `None`      | ❌            |

---

## Index names

`index_format` is a Jinja template. It has `stream_name` (the stream's table), the names
`index_schema_fields` gives the stream, the dates `current_timestamp_daily` (`2026.12.03`),
`current_timestamp_monthly` and `current_timestamp_yearly`, and the helpers `to_daily()`,
`to_monthly()` and `to_yearly()`, which read a record's date. Each `_` of the result becomes
`-`. Each index is created with the cluster's defaults before its first documents.

```yaml
index_format: "{% raw %}{{ stream_name }}-{{ to_monthly(created_at) }}{% endraw %}"
index_schema_fields:
  orders:
    created_at: created_at
```

writes the stream `orders` into `orders-2026.12`, `orders-2027.01`, ... by each record's
`created_at`. In a block's YAML, put the template between `{% raw %}` and `{% endraw %}`:
MageML renders a block's settings with Jinja first, and would read it as its own. A JSONPath
is a field name (`region`), a path (`$.meta.kind`, `meta.kind`, `['a b']`), an item
(`tags[0]`), a slice (`tags[-1:]`), `*` for an object's values, or `..` for any depth
(`$..order_id`), read as the Python program's `jsonpath_ng.parse` read them; filters
(`[?(...)]`) are refused, as they were. It must find one value in every record, or the run
stops.

---

## Metadata Field Mapping

Use `metadata_fields` to extract values from incoming records and apply them to Elasticsearch document metadata (e.g., `_id`):

```yaml
metadata_fields:
  <stream_name>:
    <field>: <jsonpath>
```

**Example:**
```yaml
metadata_fields:
  orders:
    _id: order_id
```
> This sets the `_id` of each document to the record's `order_id`, so a second run replaces
> the documents instead of adding new ones.

---

## Example Configuration

```yaml
scheme: http
host: localhost
port: 9200
metadata_fields:
  orders:
    _id: order_id
bulk_kwargs:
  chunk_size: 1000
```

### Bulk requests

`bulk_kwargs` takes the arguments of elasticsearch-py's bulk helpers, which the Python
program passed on:

| Key | What it does | Default |
| --- | --- | --- |
| `chunk_size` | Documents per bulk request | 500 |
| `max_chunk_bytes` | A request's largest body in bytes; a larger chunk goes in several requests | 104857600 (100 MiB) |
| `max_retries` | Times the documents a busy cluster refuses (429) are sent again | 0 |
| `initial_backoff`, `max_backoff` | Seconds before the first retry, doubling each time up to `max_backoff` | 2, 600 |
| `use_parallel`, `thread_count` | Send `thread_count` chunks at once, as `parallel_bulk` | false, 4 |
| `raise_on_error` | A refused document fails the run; with `false` it is a warning and the others are written | true |

`queue_size`, `request_timeout` (the engine waits 60 seconds), `raise_on_exception`,
`yield_ok` and `stats_only` change nothing in what is written. Any other key is named in
the log as not read, and the run goes on.

---

## How the destination writes

The destination runs on the engine (`mage-service`), installed with
`uv pip install "mage-ml[integrations]"` (Linux x86_64 and aarch64, macOS on Apple
silicon). It writes the indices, documents and state that MageML's Python program wrote,
which it replaced. Measured with Elasticsearch 8.19 in Docker, Apple silicon:

| | Python program (removed) | Engine |
| --- | --- | --- |
| 50,000 records of 8 fields | 9.7 s, 143 MB | 2.2 s, 42 MB |

- Each record is checked against the stream's schema (formats included: `date-time`,
  `date`, `time`, `email`, `ipv4`, `ipv6`, `uuid`); a record that fails stops the run.
  `date-time` and `date` values are sent in ISO 8601 with their own offset
  (`2026-01-02T03:04:05+02:00`); fields the schema does not have are sent as they are.
- A record's `_id` field (a MongoDB source sends one) is the document's id, not a field of
  the document, which the cluster refuses; a `metadata_fields` `_id` comes first.
- A bulk request that the cluster answers with refused documents stops the run, naming the
  first. With `raise_on_error: false` the other documents are written and each refused one
  is a WARNING line. A request lost on the way, or answered 429 or 5xx, is sent again when
  every document has an `_id` (otherwise a second request could index them twice).
- Each batch's `Export data completed.` log line has `records_inserted` and `write_ms`.
- `stream_maps` (singer-sdk's inline mappings) stops the run with that reason: the engine
  does not read it, and records would reach the destination unmapped. Transform them in a
  transformer block before the destination.

---

## Related Resources

- [Elasticsearch Bulk API Docs](https://www.elastic.co/guide/en/elasticsearch/reference/current/docs-bulk.html)
- [Elasticsearch Index Lifecycle Management](https://www.elastic.co/guide/en/elasticsearch/reference/current/index-lifecycle-management.html)
