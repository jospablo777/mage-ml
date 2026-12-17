# Data value patterns

Pattern names from *Data Engineering Design Patterns*, Bartosz Konieczny (O'Reilly, 2025),
chapter 5. Summaries in our words; MageML mappings are MageML's.

| Pattern | The problem | In MageML | Watch out for |
| --- | --- | --- | --- |
| Static Joiner | Enrich records with a dataset that changes rarely (a dimension) | A transformer joining with a loaded dimension (Polars, SQL `JOIN`); streams: a `lookup:` transformer against PostgreSQL with a cache, or broadcast values | The dimension can change while you read; keep versions (slowly changing dimensions, `mageml-data-modeling`) when results must be reproducible; temporal joins pick the version as of the event |
| Dynamic Joiner | Join two moving datasets, such as two streams | Batch: join two upstream blocks; streams: temporal joins between a change stream kept as versions and an event stream | Memory and exactness trade off; late records on either side |
| Wrapper | Keep the original record and add context beside it | Return the record inside an envelope (`{'payload': ..., 'loaded_at': ..., 'source': ...}`); CDC changes arrive with `_mage_*` fields | The entity's attributes split between payload and envelope; size grows |
| Metadata Decorator | Add technical context without touching the record | Message headers or table columns reserved for metadata (`_mage_operation`, `_mage_commit_time`); run ids from `kwargs` | The storage must support the metadata layer you choose |
| Distributed Aggregator | Aggregate more data than one machine holds | Push the aggregation to the warehouse (a SQL block) or Spark (`mageml-spark`) | Network shuffles cost; skewed keys make one worker slow |
| Local Aggregator | Aggregate without moving data across machines | A Polars or Rust transformer on a machine that holds the data; stream `window:` transformers aggregate per key in the engine | Scaling stops at one machine; the grouping must match how data is partitioned |
| Incremental Sessionizer | Build sessions from periodic batches | A partitioned pipeline (`partitions:` daily or hourly) carrying open sessions from the previous partition | Inactivity gaps across partitions; late data forces reruns in order |
| Stateful Sessionizer | Build sessions continuously | Stream `window:` with `type: session` and `gap_seconds`, or keyed state with timers | State size grows with keys; at-least-once by default |
| Bin Pack Orderer | Keep order when a store commits writes in parts | Order and batch records per key in the transformer before a sink that writes in bulk | Retries can reorder a batch; bins add logic |
| FIFO Orderer | Write records in the order they arrived | One partition per key on Kafka; a single-consumer stream; ordering per key in the sink | Writing one by one is slow; ordering is per key, not global |

## Decisions and traps

- **A join to something that changes is not repeatable by itself.** Rerunning last month's
  run against today's customer table gives last month's orders today's regions. If results
  must be the same on a rerun, keep the dimension's versions and join as of the event
  (`mageml-data-modeling`), or copy what you joined into your own storage with its date. An
  API you enrich from has no "as of" at all: store what it answered.
- **Wait for the other side.** In batch, a join before the dimension's load finished
  enriches with yesterday's values: make the load a dependency (a sensor, a partition with
  `upstream:`). In streams, each side arrives at its own pace: bound how long a record
  waits for its match, knowing a longer wait costs memory and a shorter one loses matches.
- **Keep the original beside what you compute**, in the first layers: raw fields untouched,
  computed fields and context (load time, source, version) separate. Readers of the final
  tables shouldn't need to know about the split.
- **Technical context goes in metadata; business facts never do.** Headers and `_mage_*`
  columns are for run ids, operations and times. A shipment address in a header is
  invisible to everyone who queries the data.
- **One hot key undoes a parallel aggregation.** When one customer or one null key holds
  most rows, one worker does most of the work. Aggregate in two steps (key plus a small
  bucket, then key), or handle the hot key apart. Check the key's distribution first.
- **Aggregating where the data already sits** avoids moving it, and ties the result to how
  the data is partitioned: every consumer must group by that key, and repartitioning means
  rewriting everything.
- **A session that isn't finished must say so.** Publishing open sessions gives readers
  numbers that will change: flag them (`is_completed: false`). The inactivity gap trades
  completeness against memory and delay, and it is a business decision.
- **Order survives only within one run and one key.** A retry sends again what was already
  sent; parallel writers interleave. Promise order per entity (all of a customer's records
  through one partition or worker), never globally, and make the consumer safe to repeats.
