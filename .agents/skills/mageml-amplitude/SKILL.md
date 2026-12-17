---
name: mageml-amplitude
description: Reads Amplitude events, metrics and cohorts into MageML and sends events and user properties back. Use when a pipeline syncs, analyzes or streams Amplitude data, or sends orders or scores to Amplitude.
---

# Amplitude in MageML

MageML reads an Amplitude project four ways and sends to it three ways. Pick the path first;
each one keeps every event exactly once.

| You need | Path | Freshness | Details |
| --- | --- | --- | --- |
| Every event, daily metrics and the tracking plan in a database, kept current | Integration pipeline, Amplitude source | Hourly, about 2 hours behind | [references/sync.md](references/sync.md) |
| Events or metrics as a frame in a block (analysis, features, training) | Python block, `mage_ai.io.amplitude.Amplitude` | Same | [references/python-client.md](references/python-client.md) |
| Each event within seconds | Streaming pipeline fed by Amplitude's Webhook destination | Seconds | [references/streams.md](references/streams.md) |
| Events already in Kafka (Amplitude's Confluent destination) | Streaming pipeline with a Kafka source | Seconds | [references/streams.md](references/streams.md) |
| Rows of a database as events or user properties | Integration pipeline, Amplitude destination | On a schedule | [references/sync.md](references/sync.md) |
| A frame a block computed (scores, features) | Python block: `send_events`, `set_user_properties` | When the block runs | [references/python-client.md](references/python-client.md) |
| Each server-side event as it happens | Stream with an `amplitude` sink | Seconds | [references/streams.md](references/streams.md) |

Analysis recipes (funnels, retention, sessions, features) over synced events:
[references/recipes.md](references/recipes.md).

## Use another skill when

| The task | Skill |
| --- | --- |
| HTTP APIs in general: pages, retries, tokens | `mageml-apis` |
| The sync that copies events into a destination | `mageml-data-integration` |
| A stream of events | `mageml-stream-pipeline` |
| Where the API keys are stored | `mageml-connect-data` |
| Personal data in events | `mageml-sanitize-data` |

## Keys and region

Reading needs the project's **API key** and **secret key**; sending needs the API key only
(Amplitude: Settings, Projects, the project, General). The **region** is `US` or `EU`, where
the project stores its data; a key of one region is refused by the other.

```yaml
# io_config.yaml, for Python blocks
default:
  AMPLITUDE_API_KEY: "{{ env_var('AMPLITUDE_API_KEY') }}"
  AMPLITUDE_SECRET_KEY: "{{ env_var('AMPLITUDE_SECRET_KEY') }}"
  AMPLITUDE_REGION: US
  # AMPLITUDE_HOST: a proxy, or http://127.0.0.1:18765 for the local Amplitude below
```

Integration source and destination blocks and stream sinks take the same values in their own
`config` (`api_key`, `secret_key`, `region`, `host`). Keep keys in environment variables or
MageML secrets (`mageml-connect-data`), never in the files.

## Try everything without an account

```bash
mage examples amplitude-server
```

A local Amplitude on `http://127.0.0.1:18765` (keys `test-api-key`, `test-secret-key`) with a
music app's events of the last 7 days. It answers the Export, Dashboard REST (including event
segmentation), Taxonomy, Annotations and Cohorts APIs, takes uploads as the Batch Event Upload
API does, refuses wrong keys, and prints each upload it takes ("/batch took 3 Order
Completed."). `mage examples amplitude-webhook` posts events to a stream as the Webhook
destination does; `mage examples amplitude-kafka` writes them to a topic as the Confluent
destination does. Point `host` (or `url` for a sink, with `allow_private: true`) at it.

## How time works

- **Events are selected by the hour Amplitude received them** (`server_upload_time`), in UTC.
  Amplitude finishes an hour about two hours after it ends, so a read without an end stops at
  the newest finished hour. Late events land in later hours and are still read once.
- **Syncs keep their own position.** Each run continues from the last hour it exported,
  whatever the trigger's schedule; MageML's backfills and a trigger's dates are not used for
  events. To read a range again, set `backfill_start_date` and `backfill_end_date` in the
  source's config for one run, then remove them.
- **Today's metrics run ahead of today's events.** Amplitude's daily active users count
  hours not exported yet: compare finished days only.

## Each event once

- **Reading**: events are keyed by `uuid`; syncs upsert by it, streams drop a repeated `uuid`
  for `dedupe_window_seconds` (a day by default), so Amplitude's retries write once.
- **Sending**: every event gets an `insert_id` (the row's own, else a SHA-256 of its key
  columns, else of the event). Amplitude drops an `insert_id` it saw in the last 7 days, so a
  rerun, a full-table sync or a replay adds nothing. The Python client, the destination and
  the sink make the same `insert_id` for the same row.
- A changed row with the same key is the same event: Amplitude keeps the first version. Send
  a correction as its own event type (`Order Refunded`) from its own table or view.

## Check it

```bash
mage runs list <project> --pipeline <pipeline>     # the sync's runs
mage logs <project> <run_id> --tail 40             # a failed sync's error is in the tail
```

In the destination: `count(*)` equals `count(distinct uuid)` for events; metrics have one row
per date and segment. With the local Amplitude, its terminal shows what each upload took.

## Done when

| Claim | Evidence |
| --- | --- |
| The keys work in the right region | A run reads at least one hour of events without a 403 |
| It works without an account first | `mage examples amplitude-server` ran, and the pipeline passed against it |
| Each event is stored once | After two runs over the same hours, the destination's count of `uuid` equals its count of rows |
| The sync continues | A second run starts at the hour after the first run's last one (`mage logs <project> <run_id> --tail 40`) |
| Sends can be retried | Every event sent has an `insert_id`, so a retried batch adds nothing |
| Limits are respected | The schedule stays under the Export API's 360 requests an hour |

## Gotchas

- **`Amplitude refused the API key and secret key (403)`**: wrong keys, or the project is
  stored in the other region. The message names the region it used.
- **`... rendered as None`**: the environment variable a config reads is not set where
  MageML runs (the server, the service, CI).
- **`The postgresql destination runs on the engine, which is not installed`**: install
  `mage-ml[integrations]`; the message names the command.
- **`400` on upload**: Amplitude refused an event; the error names the field and the first
  event at fault. Ids under 5 characters are refused unless `min_id_length` is lower.
- **Rate limits**: the Export API allows 360 requests an hour and 4 at a time per project;
  429s are retried, waiting as Amplitude asks. A single hour over 4 GB can't be exported;
  use Amplitude's warehouse or S3 destination for such projects.
- **`$insert_id` and `$schema`** become `_insert_id` and `_schema` columns in a database.
- **Empty values don't erase user properties**: `None` is left out; send `{"$unset": ...}`
  operations in a `user_properties` column to remove one.
- Cohort member downloads count against Amplitude's 500 a month: sync `cohort_members` only
  for the cohorts in `cohort_ids`, and not more often than needed.
