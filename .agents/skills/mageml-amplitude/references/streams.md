# Amplitude streams

Streaming pipelines (`mageml-stream-pipeline`) receive Amplitude's events within seconds,
and send server-side events to Amplitude as they happen. They run on the engine:
`mage-ml[streaming,services]`.

## Events from the Webhook destination

Create a **Streaming** pipeline from the **Amplitude (webhook)** template. It holds:

| Block | Does |
| --- | --- |
| Source, `connector_type: amplitude` | The service's webhook for Amplitude |
| Transformer | One flat row per event: `uuid`, `event_type`, `event_time`, `user_id`, `device_id`, `user_plan`, each event property as `property_<name>`; user payloads (no `event_type`) skipped |
| Sink that prints | Replace it with yours |

```yaml
# the source block
connector_type: amplitude
answer_within_seconds: 30
dedupe_window_seconds: 86400   # how long an event's uuid is remembered
```

Develop on the template's sample (the **Samples** tab runs a block on it, nothing is sent),
then replace the sink, for example with PostgreSQL upserting by `uuid`:

```yaml
connector_type: postgres
host: db.internal
port: 5432
database: analytics
username: loader
password: "{{ env_var('PGPASSWORD') }}"
schema: amplitude
table: events_live
unique_constraints: [uuid]
unique_conflict_method: UPDATE
```

Run it on the local engine from the **Run** tab, and send events as Amplitude would:

```bash
mage examples amplitude-webhook --pipeline amplitude_events --project <project> --count 200
```

About one event in twenty is sent twice, as Amplitude retries; the table still gets one row
per event (`count(*)` equals `count(DISTINCT uuid)`).

As a service (`mageml-export-service`):

```bash
mage service new amplitude --pipelines amplitude_events
mage service run amplitude
```

The service reads `MAGE_SERVICE_INGEST_TOKEN` from its environment file; Amplitude sends it.
In Amplitude, Data, Destinations, **Webhook**: the URL
`https://<service>/v1/streams/amplitude_events/messages`, the header
`Authorization: Bearer <MAGE_SERVICE_INGEST_TOKEN>`, events on with the default payload. The
service answers 200 only after the sink took the event; anything else makes Amplitude retry
(for up to four hours), and the `uuid` keeps the retry from writing twice. Check the service
before Amplitude does:

```bash
mage examples amplitude-webhook --url https://<service>/v1/streams/amplitude_events/messages --token "$MAGE_SERVICE_INGEST_TOKEN" --count 10
```

The Webhook destination is in Amplitude's Plus, Growth and Enterprise plans.

## Events through Kafka

Amplitude's **Confluent Kafka REST** destination writes each event as JSON to a topic, keyed
by `user_id` (`device_id` for visitors). Read it with a Kafka source and the webhook
template's transformer, since each message is the same event:

```yaml
connector_type: kafka
bootstrap_server: "{{ env_var('KAFKA_BOOTSTRAP') }}"
topic: amplitude-events
consumer_group: amplitude-features
security_protocol: SASL_SSL
sasl_config:
  mechanism: PLAIN
  username: "{{ env_var('CONFLUENT_API_KEY') }}"
  password: "{{ env_var('CONFLUENT_API_SECRET') }}"
```

`mage examples amplitude-kafka --topic amplitude-events --count 500` writes events as the
destination does. Amplitude sends one request per event, under 100 a second per connection;
for more, use the Webhook destination with several service instances.

## Sending events from a stream

```yaml
# a sink block
connector_type: amplitude
api_key: "{{ env_var('AMPLITUDE_API_KEY') }}"
region: US
event_type: Order Completed      # unless rows have an event_type column
columns:
  user_id: customer_id
  time: ordered_at
key_columns: [order_id]          # what makes an event the same event
```

`user_properties: true` sets user properties instead. Each event's `insert_id` comes from
`key_columns`, so a batch replayed after a crash adds nothing. Requests carry up to 2,000
events and a `413` splits one; a row without an id or event type, a refused event, wrong keys
and users over the daily quota stop the stream and keep its position. Running the block in
the editor checks the API key without sending. For the local Amplitude, add
`url: http://127.0.0.1:18765` and `allow_private: true`.
