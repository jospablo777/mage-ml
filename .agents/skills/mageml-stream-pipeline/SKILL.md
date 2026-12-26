---
name: mageml-stream-pipeline
description: Builds and runs streaming pipelines that process each message within seconds, from a source to sinks. Use when data must flow continuously from Kafka, queues, webhooks or database changes into topics, tables or files.
---

# Build a streaming pipeline

A streaming pipeline reads messages from one **source** (a YAML data loader), passes each
batch through **transformers** (Python, Rust, R, SQL, or YAML windows, patterns and lookups),
and writes to one or more **sinks** (YAML data exporters). It runs on MageML's Rust engine:
the editor's Run tab, triggered runs and exported services run it the same way.

Use it when results must follow the data within seconds. A copy of a database or API kept
current on a schedule is a sync (`mageml-data-integration`); a scheduled job over data that
exists is a batch pipeline (`mageml-build-pipeline`). Kafka in depth: `mageml-kafka`.

## Use another skill when

| The task | Skill |
| --- | --- |
| A stream that already runs lags, repeats, drops or stopped | `mageml-operate-stream` |
| Kafka's settings, security, schemas and exactly once | `mageml-kafka` |
| Follow a database's changes | `mageml-cdc` |
| Copy data on a schedule, not within seconds | `mageml-data-integration` |
| Streams on a Spark cluster | `mageml-spark` |
| Run the stream as its own service | `mageml-export-service`, `mageml-operate-service` |
| Rust or R stream transformers | `mageml-rust-blocks`, `mageml-r-blocks` |

## Start from an example

```bash
mage examples streams                     # the examples and what each teaches
mage examples stream orders <project>     # Kafka orders to a clean topic and dead letters
export KAFKA_BOOTSTRAP=localhost:9092
mage examples generate orders --rate 50 --seconds 60
```

In the UI, **New**, **Streaming** starts from Kafka, RabbitMQ, NATS JetStream, a webhook or
PostgreSQL changes, with a sample to develop on.

## The files

```yaml
# pipelines/orders_stream/metadata.yaml (the keys that matter)
uuid: orders_stream
type: streaming
executor_count: 1                     # instances; Kafka spreads partitions over them
blocks:
- {uuid: orders_stream_orders, type: data_loader, language: yaml}
- {uuid: orders_stream_parse_orders, type: transformer, language: python,
   upstream_blocks: [orders_stream_orders]}
- {uuid: orders_stream_orders_clean, type: data_exporter, language: yaml,
   upstream_blocks: [orders_stream_parse_orders]}
- {uuid: orders_stream_orders_dead_letters, type: data_exporter, language: yaml,
   upstream_blocks: [orders_stream_parse_orders]}
```

```yaml
# data_loaders/orders_stream_orders.yaml: the source
connector_type: kafka
bootstrap_server: "{{ env_var('KAFKA_BOOTSTRAP') }}"
topic: orders
consumer_group: orders-clean
auto_offset_reset: earliest
batch_size: 500
```

```python
# transformers/orders_stream_parse_orders.py: gets a batch, returns a batch
from typing import Dict, List

if 'transformer' not in globals():
    from mage_ai.data_preparation.decorators import transformer


@transformer
def parse_orders(messages: List[Dict], *args, **kwargs) -> List[Dict]:
    # One clean fact per order. A bad order raises: with a dead-letter sink, that order
    # goes there with the error and the rest of the batch flows on.
    facts = []
    for order in messages:
        for item in order['items']:
            if item['quantity'] <= 0:
                raise ValueError(f"order {order['order_id']}: quantity {item['quantity']}")
        total = sum(i['quantity'] * i['unit_price'] for i in order['items'])
        facts.append(dict(order_id=order['order_id'], customer=order['customer'],
                          total_cents=round(total * 100), currency=order['currency']))
    return facts
```

```yaml
# data_exporters/orders_stream_orders_clean.yaml: a sink
connector_type: kafka
bootstrap_server: "{{ env_var('KAFKA_BOOTSTRAP') }}"
topic: orders_clean
```

```yaml
# data_exporters/orders_stream_orders_dead_letters.yaml: the dead-letter sink
connector_type: kafka
bootstrap_server: "{{ env_var('KAFKA_BOOTSTRAP') }}"
topic: orders_dead_letters
dead_letter: true
```

- A transformer takes the batch as a list of dicts, or as a table when its first parameter is
  annotated `pl.DataFrame` (one row per message; faster). Rust and R stream transformers:
  `mageml-rust-blocks`, `mageml-r-blocks`.
- Samples are JSON lines in `pipelines/<pipeline>/samples/<name>.jsonl`. A block's `@test`
  functions run on its output of each sample (**Run on sample**, `mage service test`), never
  on live messages.
- A block's results carry no Kafka key: set `key` on the Kafka sink (`mageml-kafka`).
- Settings read secrets with `{{ env_var('NAME') }}`; a service gets the same variables.

## Develop, then run

1. **On a sample**, nothing is read or written: in the editor, the **Samples** tab
   (capture from Kafka or NATS, or paste), then **Run on sample** (Cmd or Ctrl+Enter) in a
   transformer shows each block's input, output and changes.
2. **On the local engine**: the **Run** tab, **Check connections**, then **Start on the local
   engine**. It reads with development positions (Kafka group `<group>-dev-<user>`,
   PostgreSQL slot `<slot>_dev_<user>`), so production's position never moves; sinks are
   real, so it names them and asks first. Queues have no position to fork: use a
   development queue.
3. **In production**: a trigger runs it on the engine on the server (`mageml-triggers`), or
   export it as a service (`mageml-export-service`):

   ```bash
   mage service new orders-svc --pipelines orders_stream
   mage service check orders-svc       # what would stop it, the variables it needs
   mage service run orders-svc         # here, with development positions
   ```

Operating details (savepoints, bounded runs, scaling, the service API):
[references/running.md](references/running.md).

## Delivery and dead letters

- **At least once by default**: a position moves on only after every sink took the batch.
  A crash repeats the batches in flight and never loses one. Make sinks absorb repeats:
  upserts by key (`unique_constraints` with `unique_conflict_method: UPDATE`), Kafka keys,
  object names. Each connector's guarantee: [references/connectors.md](references/connectors.md).
- **Exactly once**: `delivery: exactly_once` on a Kafka source whose sinks are all Kafka, all
  PostgreSQL, or one Iceberg or Delta table (`mageml-kafka`).
- **Dead letters**: a sink with `dead_letter: true` takes each message a block fails on, with
  its error (`mage-error` header), while the rest of the batch flows on. A block that doesn't
  load stops the stream after the retries (3), and so do 100 messages refused in a row
  (`stop_after_refused` on the dead-letter sink; 0 never stops): that is a code problem, to
  fix rather than dead-letter. The **Dead letters** tab opens them as a sample to fix the block on, then **Replay to** the source topic.

## Stateful work

Event time and watermarks, tumbling, hopping and session windows, event patterns, lookups
in PostgreSQL, keyed state, timers and broadcast values, and SQL over each batch:
[references/windows-and-state.md](references/windows-and-state.md). They run on the engine,
not in MageML's older Python streaming.

## Done when

| Claim | Evidence |
| --- | --- |
| The blocks do what was asked | **Run on sample** shows the expected output for a good message and a dead letter for a bad one |
| The connections work | **Check connections** on the Run tab passes, or `mage service check <service>` reports nothing that would stop it |
| A bad message doesn't stop the stream | A dead-letter sink exists (`dead_letter: true`), and a bad sample message lands there with its error |
| A repeat doesn't duplicate | Every sink absorbs repeats (a key, `unique_constraints`), or the stream is `exactly_once` |
| It survives a restart | Stopped and started again, it continues from its position: no gap and no second copy in the sink |
| Someone will know when it stops | An alert on lag or on the stream stopping exists (`mageml-operate-stream`, `mageml-monitor-and-alert`) |

## Gotchas

- **`this engine cannot run its kafka source ...: it was built without Kafka`**: the engine
  comes with `mage-ml[streaming,services]` (the `mageml-engine` wheel has every connector);
  a source build needs `--features kafka`.
- **`Environment variables the pipeline's blocks need are not set: KAFKA_BOOTSTRAP`**: set
  them where the run happens (the server's environment, the shell of `mage run`, the
  service's environment file).
- **`mage run <project> <stream>` runs the stream on the engine until you stop it**, with the
  production consumer group, not a development one: use the Run tab or `mage service run`
  to try a stream without moving production's position.
- **A changed `consumer_group` with `auto_offset_reset: earliest` reads the whole topic
  again**; **Check connections** says how much before you start.
- **Python sinks** (BigQuery, Snowflake, Redshift, DuckDB, Trino, Oracle) run in a Python
  worker of their own and don't absorb repeats.
- **A block that keeps state in a global variable** loses it on restart and splits it across
  instances: use keyed state.
