# Event time, windows, patterns, lookups and state

These run on the engine (the Run tab, triggers, services). Full options:
https://github.com/jospablo777/mage-ml/blob/main/docs-md/guides/streaming/introduction.md

## Event time and late messages

```yaml
# on the source
event_time:
  field: at              # a.b for a nested field; without it, the source's timestamp
  format: epoch_s        # epoch_ms (default), epoch_s or rfc3339
  lateness_seconds: 30   # how far behind the latest event an event may still arrive
  on_late: dead_letter   # or pass
  idle_seconds: 60       # optional: a quiet partition's event time follows the clock
```

Each partition's watermark is its latest event time less `lateness_seconds`; an older
message is late. `on_late: dead_letter` (default) needs a dead-letter sink. An event time
more than a day ahead counts as none (a microsecond time read as milliseconds would otherwise
make everything after it late).

## Windows (a YAML transformer)

```yaml
window:
  key: card_id                  # optional: windows per value
  type: tumbling                # tumbling, hopping (slide_seconds) or session (gap_seconds)
  size_seconds: 60
  aggregate:
    payments: count
    total: {sum: amount}
    largest: {max: amount}
    shops: {distinct: shop_id}
```

One message per key and window when the watermark passes the window's end:
`{"key": "c-17", "window_start": ..., "window_end": ..., "payments": 3, "total": 61.5}`.
A window closes once; later messages for it are late.

## Event patterns (a YAML transformer)

```yaml
pattern:
  key: card_id
  within_seconds: 600
  steps:
    - name: small
      where: {amount: {lt: 1}}
    - name: large
      where: {amount: {gt: 500}}
```

One message per match, with each step's event. Steps take `times`, `more`, `at_most`,
`absent: true` (the last step not seen in time), and `without` (an event that cancels).

## SQL over each batch

A SQL transformer reads the batch as the table `messages` and the broadcast values as the
one-row table `broadcast`; it runs on Polars SQL in the engine, with no Python:

```sql
SELECT card, amount * 1.1 AS amount_usd
FROM messages CROSS JOIN broadcast
WHERE amount > fraud_threshold
```

`GROUP BY` a window of event time makes it a window; other tables are reached with a lookup
first.

## Lookups in PostgreSQL (a YAML transformer)

```yaml
lookup:
  connection:
    host: "{{ env_var('PG_HOST') }}"
    database: shop
    username: reader
    password: "{{ env_var('PG_PASSWORD') }}"
  query: SELECT id, name, price FROM products WHERE id = ANY($1::bigint[])
  key: product_id
  match: id
  into: product
  cache_seconds: 300
  missing: keep                 # keep, drop or dead_letter
```

One query per batch for the keys not cached. Cast `$1` (a text array) so PostgreSQL uses its
index.

## Keyed state

A Python, Rust or R block keeps a value per key between batches; name the key in the block's
configuration (`state_key: card` in `metadata.yaml`):

```python
@transformer
def velocity(messages, *args, **kwargs):
    # Payments per card so far, kept across batches and restarts.
    state = kwargs['state']
    out = []
    for m in messages:
        state[m['card']] = state.get(m['card'], 0) + 1
        out.append(dict(m, payments_so_far=state[m['card']]))
    return out
```

State is saved with the positions it reflects, so a restart resumes it without counting a
message twice; with several instances, `MAGE_SERVICE_STATE_URL` keeps it in an object store.
Blocks can set timers that fire on event time or the clock.

Messages without the key's field share the key `null` within their partition: leave them out
before this block, or raise an error for them. Keep values small; store a larger one as text
(`orjson.dumps(profile).decode()`), which costs less than an object.

Test such a block as a function, with dictionaries for what the engine passes:

```python
state = {}
out = velocity([dict(card='c-1'), dict(card='c-1')], state=state, timers={}, fired={})
assert [m['payments_so_far'] for m in out] == [1, 2]
```
