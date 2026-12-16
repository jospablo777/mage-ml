# Message formats on Kafka

| Source setting | Blocks receive |
| --- | --- |
| (default) | Each message's JSON value |
| `include_metadata: true` | `{"data": <value>, "metadata": {"key", "partition", "offset", "time", "topic"}}`; a key that is not UTF-8 is its base64 text |
| `serde_config: {serialization_method: RAW_VALUE}` | The bytes (a Rust block takes `Vec<Vec<u8>>`) |
| `serialization_method: AVRO` | JSON decoded with the schema registry's schemas |
| `serialization_method: PROTOBUF` | JSON as protobuf's `MessageToDict` writes it |

## Avro with a schema registry

```yaml
serde_config:
  serialization_method: AVRO
  schema_registry_url: https://registry.example.com
  schema_registry_username: "{{ env_var('REGISTRY_USER') }}"
  schema_registry_password: "{{ env_var('REGISTRY_PASSWORD') }}"
```

Messages in Confluent's wire format; each schema is fetched once. Records become objects,
unions their value, decimals exact strings, dates and timestamps ISO 8601 text, bytes
base64. A message that is not Avro fails on its own (dead letter with the reason).

## Protobuf

```yaml
serde_config:
  serialization_method: PROTOBUF
  schema_classpath: my_project.schemas.orders_pb2.Order
```

The export takes the class's descriptors into the build, so a service needs neither the class
nor the `protobuf` package. Field names arrive in lowerCamelCase, 64-bit integers as strings,
enums by name, fields at their default value left out.

## Writing

The sink writes JSON: a message's `data` field when it has one (with `metadata.key`,
`metadata.time` and `metadata.dest_topic`), otherwise the whole message. A scalar is written
as the value with no key. Large integers keep every digit inside the engine; a Python block
reads a JSON number with a fraction as a float, so carry exact decimals as strings.
