# Amplitude syncs

Integration pipelines (`mageml-data-integration`) copy Amplitude into a database or warehouse,
and copy database rows into Amplitude. Both run on the engine: `mage-ml[integrations]`.

## Amplitude into a database

```yaml
# pipelines/amplitude_to_postgres/metadata.yaml
uuid: amplitude_to_postgres
type: integration
blocks:
- {uuid: amplitude_source, type: data_loader, language: yaml}
- {uuid: postgres_destination, type: data_exporter, language: yaml, upstream_blocks: [amplitude_source]}
```

```yaml
# data_loaders/amplitude_source.yaml
source: amplitude
config:
  api_key: "{{ env_var('AMPLITUDE_API_KEY') }}"
  secret_key: "{{ env_var('AMPLITUDE_SECRET_KEY') }}"
  region: US
  start_date: "2026-01-01"      # how far back the first run reads; empty means 30 days
```

Optional: `event_types` (only these events), `window_hours` (24, hours per request; the
position is saved after each), `metrics_lookback_days` (3, metric days read again because
late events change them), `availability_delay_hours` (2), `cohort_ids` and
`cohort_properties` (for `cohort_members`), `backfill_start_date` and `backfill_end_date`
(read a range again, one run), `host` (a proxy or the local Amplitude).

Discover the streams and select them as `mageml-data-integration` shows; they come set up:

| Stream | Holds | Replication | Key |
| --- | --- | --- | --- |
| `events` | Every event, properties as JSON (`jsonb` in PostgreSQL) | Incremental by `server_upload_time` | `uuid` |
| `active_users`, `new_users` | Users per day | Incremental by `date`, last 3 days again | `date`, `segment` |
| `average_session_length`, `sessions_per_user` | Sessions per day | Same | `date`, `segment` |
| `event_types`, `event_properties`, `user_properties` | The tracking plan | Full table | the name |
| `annotations`, `cohorts` | Chart annotations, behavioral cohorts | Full table | `id` |
| `cohort_members` | Users of the cohorts in `cohort_ids` | Full table | |

Run it through an API trigger, then on an hourly schedule (`mageml-triggers`):

```bash
mage triggers create <project> amplitude_to_postgres --name manual --type api --status active
mage triggers run <project> manual --pipeline amplitude_to_postgres
mage runs wait <project> <run_id>
```

A second run continues from the last exported hour and upserts by key, so nothing repeats:

```sql
SELECT count(*), count(DISTINCT uuid), max(server_upload_time) FROM amplitude.events;
```

## Database rows into Amplitude

```yaml
# data_exporters/amplitude_destination.yaml
destination: amplitude
config:
  api_key: "{{ env_var('AMPLITUDE_API_KEY') }}"
  region: US
  streams:
    orders:                     # a stream (table) of the source
      event_type: Order Completed
      time: ordered_at          # the column with the event's time
      user_id: customer_id      # the column with the user's id
    customer_scores:
      user_properties: true     # each row sets its user's properties
      user_id: customer_id
```

- `orders` rows become `Order Completed` events; the other columns (`order_id`, `amount`,
  `status`) become event properties.
- `customer_scores` rows set `churn_risk` and `segment` on each customer; an empty value leaves
  the property as it is.
- Keep each stream's **key properties** (its primary key, selected by discovery): the
  `insert_id` is made from them, so a run that sends every row again adds no event. A full
  table sync sends every row each run; Amplitude keeps the first version of each.
- For large tables, replicate incrementally by an `updated_at` bookmark.
- A stream not listed is sent as events if it has an `event_type` column; otherwise the sync
  stops and names the setting to add. `min_id_length` lowers Amplitude's 5-character minimum.

What a run sent, as the local Amplitude prints it, first run then a second one after an order
changed:

```text
/batch took 3 Order Completed.
/batch took 2 user property updates.
/batch took nothing new; 3 already taken (same insert_id).
/batch took 2 user property updates.
```

Limits: up to 2,000 events per request; a `429` waits 15 seconds or more; a user over 500,000
events in 24 hours stops the sync with its id; the bookmark of an incremental sync moves only
after Amplitude took the batch.
