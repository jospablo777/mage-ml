# OpenSearch

*How to configure OpenSearch as a destination in MageML to stream pipeline data into OpenSearch indices using JSON records with support for authentication, ECS metadata, and SSL.*

## Overview

Use **OpenSearch** as a destination in MageML to publish JSON-formatted records into an OpenSearch index. This is ideal for search indexing, log aggregation, and real-time analytics.

By default, MageML uses the pipeline’s `table` name to set the OpenSearch **index name**. You can also define dynamic index patterns using JSONPath expressions.

---

## Configuration Parameters

| Key               | Description                                                                                                                                       | Default     | Required |
|--------------------|---------------------------------------------------------------------------------------------------------------------------------------------------|-------------|----------|
| `scheme`           | HTTP scheme used for connecting to OpenSearch. Use `http` or `https`.                                                                            | `http`      | ✅        |
| `host`             | Hostname or IP address of the OpenSearch node or cluster.                                                                                        | `localhost` | ✅        |
| `port`             | Port number for the OpenSearch HTTP endpoint.                                                                                                    | `9200`      | ✅        |
| `username`         | *(Optional)* Username for basic authentication.                                                                                                  | `None`      | ❌        |
| `password`         | *(Optional)* Password for basic authentication.                                                                                                  | `None`      | ❌        |
| `bearer_token`     | *(Optional)* Bearer token for token-based authentication.                                                                                        | `None`      | ❌        |
| `api_key_id`       | *(Optional)* API key ID for key-based authorization.                                                                                             | `None`      | ❌        |
| `api_key`          | *(Optional)* API key secret for key-based authorization.                                                                                         | `None`      | ❌        |
| `ssl_ca_file`      | *(Optional)* Path to the SSL CA certificate file for verifying HTTPS connections.                                                                | `None`      | ❌        |
| `index_format`     | *(Optional)* The index name: a Jinja template, as for [Elasticsearch](elasticsearch.md#index-names).                  | `{{ stream_name }}` | ❌ |
| `index_schema_fields` | *(Optional)* Per stream, names for record values (JSONPath) that `index_format` uses.                                                          | `None`      | ❌        |
| `metadata_fields`  | *(Optional)* Per stream, the bulk action's metadata from record values (JSONPath): `_id`, `routing`, `pipeline`, ...                               | `None`      | ❌        |
| `bulk_kwargs`      | *(Optional)* the bulk helpers' arguments: see [Bulk requests](#bulk-requests). | `None`      | ❌        |

---

## Notes

- Each record is a JSON document of the index `index_format` names for it.
- `index_schema_fields` and `metadata_fields` are set per stream:

  ```yaml
  index_format: "{% raw %}{{ stream_name }}-{{ region }}{% endraw %}"
  index_schema_fields:
    orders:
      region: region
  metadata_fields:
    orders:
      _id: order_id
  ```

- Authentication can be configured using **basic auth**, **bearer tokens**, or **API key pairs**.
- For production use, we recommend enabling `https` and providing a trusted `ssl_ca_file`.

### Bulk requests

`bulk_kwargs` takes the arguments of elasticsearch-py's bulk helpers, which the Python
program passed on:

| Key | What it does | Default |
| --- | --- | --- |
| `chunk_size` | Documents per bulk request | 1000 |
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
silicon). It writes the indices, documents and state that MageML's Python program wrote
(measured with OpenSearch 2.19 in Docker, Apple silicon:
50,000 records of 8 fields in 1.0 s and 43 MB, against 9.6 s and 117 MB), and it writes as
the [Elasticsearch destination](elasticsearch.md#how-the-destination-writes)
does: records checked against the schema, dates in ISO 8601 with their offsets, refused
documents stopping the run unless `raise_on_error: false`.

The Python program failed every run whose stream had `index_schema_fields` or
`metadata_fields`, and did not read `bulk_kwargs`; the engine reads all three.

- `stream_maps` (singer-sdk's inline mappings) stops the run with that reason: the engine
  does not read it, and records would reach the destination unmapped. Transform them in a
  transformer block before the destination.

---

## Related Resources

- [OpenSearch Documentation](https://opensearch.org/docs/)
- [ECS (Elastic Common Schema) Fields](https://www.elastic.co/guide/en/ecs/current/ecs-field-reference.html)
- [OpenSearch Security Configuration](https://opensearch.org/docs/latest/security-plugin/)
