# Connecting to Kafka and Kafka-compatible services

The same settings work on a source and a sink. Credentials come from
`{{ env_var('NAME') }}` (or `{{ mage_secret_var('name') }}` on the server); an exported
service reads the variables from its environment.

## Plain and TLS

```yaml
bootstrap_server: "broker1:9092,broker2:9092"   # PLAINTEXT, for a local or private cluster
```

```yaml
security_protocol: SSL
ssl_config:
  cafile: /etc/kafka/ca.pem        # the CA that signed the brokers' certificates
  certfile: /etc/kafka/client.pem  # client certificate (mutual TLS)
  keyfile: /etc/kafka/client.key
  password: "{{ env_var('KAFKA_KEY_PASSWORD') }}"
  check_hostname: true
```

## SASL

```yaml
security_protocol: SASL_SSL        # SASL_PLAINTEXT only on a private network
sasl_config:
  mechanism: PLAIN                 # or SCRAM-SHA-256, SCRAM-SHA-512
  username: "{{ env_var('KAFKA_USER') }}"
  password: "{{ env_var('KAFKA_PASSWORD') }}"
```

OAuth 2.0 client credentials (Keycloak, Okta, any token server):

```yaml
security_protocol: SASL_SSL
sasl_config:
  mechanism: OAUTHBEARER
  oauth_token_url: https://idp.example.com/realms/data/protocol/openid-connect/token
  oauth_client_id: mageml-orders
  oauth_client_secret: "{{ env_var('KAFKA_OAUTH_SECRET') }}"
  oauth_scope: kafka               # optional
```

Tokens are cached and renewed before they expire; a refused grant fails the connection
check and the start with the token server's answer.

## Services

| Service | Settings |
| --- | --- |
| Confluent Cloud | `security_protocol: SASL_SSL`, `mechanism: PLAIN`, the cluster API key and secret as username and password; the bootstrap from the cluster settings |
| Azure Event Hubs (Standard tier or above) | `connector_type: azure_event_hub` with `connection_str` (from an environment variable), `eventhub_name` and `consumer_group`; the engine reads it through the namespace's Kafka endpoint, and blocks get `{"data": <body as text>}` |
| IBM Event Streams | `event_streams_credentials: "{{ env_var('EVENT_STREAMS_CREDENTIALS') }}"`, the service key's JSON (`ibmcloud resource service-key <key> --output JSON`): brokers and SASL PLAIN sign-in come from it |
| Redpanda, Amazon MSK with SASL/SCRAM, Aiven, self-managed Kafka | As Kafka, with the SASL or TLS settings above |

## Any librdkafka setting

`librdkafka:` passes properties through as they are, on a source or a sink:

```yaml
librdkafka:
  compression.type: zstd           # sinks: lz4 by default
  linger.ms: 20                    # sinks: 5 by default
  debug: cgrp                      # consumer group logs, for a stream that gets no partitions
  client.dns.lookup: use_all_dns_ips
```

## Check before running

The source and sink blocks' **Check connection** (and the Run tab's **Check connections**)
connect without joining the group or writing: brokers reached, each topic's partitions,
retained messages and retention, the group's lag or, for a group with no offsets, what its
first run would read. `mage service check <service>` lists the environment variables a
service needs.
