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
| `bulk_kwargs`      | *(Optional)* `chunk_size` (records per bulk request, 1,000) and `raise_on_error` (true).                                                         | `None`      | ❌        |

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

---

## Related Resources

- [OpenSearch Documentation](https://opensearch.org/docs/)
- [ECS (Elastic Common Schema) Fields](https://www.elastic.co/guide/en/ecs/current/ecs-field-reference.html)
- [OpenSearch Security Configuration](https://opensearch.org/docs/latest/security-plugin/)
