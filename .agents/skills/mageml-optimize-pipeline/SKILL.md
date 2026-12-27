---
name: mageml-optimize-pipeline
description: Makes a slow or memory-heavy pipeline faster, measuring before and after. Use when a run is slow, runs out of memory, costs too much, or must reach high throughput or low latency.
---

# Optimize a pipeline

Measure, change one thing, measure again. Most of a MageML run's time is usually the run's
fixed cost and the boundaries between blocks, not the computation, so find where the time
goes before rewriting code.

## Use another skill when

| The task | Skill |
| --- | --- |
| The run fails, it isn't only slow | `mageml-debug-run` |
| The cost of each pipeline shape | `mageml-pipeline-topologies` |
| More CPU, memory or a GPU than the machine has | `mageml-heavy-compute` |
| Faster code in one library | `mageml-pandas`, `mageml-polars`, `mageml-rust-blocks`, `mageml-duckdb` |
| A database query is the slow part | The database's skill (`mageml-postgres`, ...) |
| A stream's throughput | `mageml-operate-stream` |
| The server's pages are slow | `mageml-troubleshoot` |

## 1. Measure

```bash
mage run-timeline <project> <run_id>       # each block: waited, queued, ran
mage runs list <project> --pipeline <pipeline>
```

```text
Run 13 of two_pandas: completed, 1.1 s; started 0.7 s after it was created; blocks waited
0.0 s, queued 0.3 s, ran 0.6 s; no block ran for 0.5 s.
block           status      waited    queued       ran
load_accounts   completed    0.0 s     0.3 s     0.3 s
```

- **Waited**: for upstream blocks or resources (`waiting for memory`, `waiting for
  warehouse`): see `mageml-configure-pipeline`.
- **Queued**: for a worker process; many short blocks queue more than they run.
- **Ran**: the block itself; the place for code and data changes.

The editor's **Compile** panel adds advice from the last 10 completed runs (each with the
medians it comes from): the block holding half the run's time, a language switch moving 100
MB or more, a block of 30 s or longer whose output never changed (skippable work), memory
near or far below what a block declares, and **Columns no block reads** (columns loaded and
passed that no downstream block uses).

Compare medians of several runs, not one run each: a run is sometimes slowed by the machine.

## 2. Fix the largest cost first

| Finding | Change | Measured effect |
| --- | --- | --- |
| Production runs block by block (`block_fusion: 'off'`, `keep_block_outputs: true`) | Remove them: chains fuse and compile | Fused runs took about a quarter of block by block |
| Many language switches | Group each language's blocks; switch where data is small | A switch costs 0.3 s into Rust, close to 1 s into R |
| One Rust block among pandas blocks | Move the whole heavy chain to Rust, or keep it in Python | One or two Rust blocks were slower than all pandas; all Rust 2.8 times faster |
| Columns no block reads | Select only the needed columns where the data is loaded | Less read, stored and passed |
| A loader that pulls a whole table to filter it | Filter and aggregate in the query, or in a SQL block | The work runs where the data is |
| Consecutive SQL blocks writing intermediate tables | Write policy `replace`: they chain as views | DuckDB, 30M rows: 20 s to 1 s |
| Branches (Broadcast, Merge) | Accept a stage per branch, or reshape (`mageml-pipeline-topologies`) | Width 2 adds about 1.2 s |
| A block whose output didn't change in 10 runs | Skip it: incremental loads, partitions (`mageml-backfills-and-partitions`) | Its whole time |
| R chains short and many | Fewer, longer runs of R blocks | Each R chain starts a session |
| Scheduled runs start slowly | Install the engine (`mage-ml[services]`): jobs run in warm workers | About a third of the time, for 450 MB held |
| Lowest latency and memory | Export a service (`mageml-export-service`) | 3M rows: 0.24 s (Rust, Polars) to 0.68 s (pandas) |

Per language and database: [references/by-layer.md](references/by-layer.md).
When the cost is a warehouse or cloud bill rather than time:
[references/cost.md](references/cost.md).

## 3. Memory

- A run's peak is every process of the run added together. Rust used about half of pandas'
  and Polars' memory as a service (412 MB against 844 MB on 3M rows).
- Declare `resources: memory` on heavy blocks so two don't start together, and set
  container limits for enforcement (`mageml-configure-pipeline`).
- A fused stage starts a new process when it holds more than half the machine's memory
  (`MAGE_STAGE_MAX_MEMORY_SHARE`).
- Stream large inputs in pieces (blocks that take and return a `LazyFrame`, in Python or
  Rust, `iter_events`-style iterators, SQL that aggregates) instead of loading everything
  into one frame.

## 4. Check the result

```bash
mage verify-fusion <project> <pipeline> --yes       # same outputs fused and block by block
mage golden compare <project> <pipeline> --run <run_id>   # same outputs as the golden run
```

A faster pipeline that computes something else is a bug: compare outputs before trusting a
change (`mageml-test-pipeline`). Record the medians before and after in the change's
description.

## Done when

| Claim | Evidence |
| --- | --- |
| The slow part was measured, not guessed | `mage run-timeline <project> <run_id>` of a triggered run names the block and whether it waited, queued or ran |
| The change helped | The same measurement after the change, on the same data, shows the lower time or memory; both numbers are stated |
| The results are the same | `mage golden compare <project> <pipeline>` exits 0, or `mage verify-fusion <project> <pipeline> --yes` passes |
| One thing changed | Each change was measured alone, so its effect is known |

## Gotchas

- **The editor is not production**: notebook runs don't fuse or wait for resources; measure
  triggered runs or `mage run`.
- **The first run after a change builds** (Rust programs, environments, workers): leave it
  out of the timings.
- **`keep_block_outputs: true`** makes every block of a compiled chain compute and store its
  output: debugging only.
- **Throughput of streams** is tuned on the source (`batch_size`, partitions, instances):
  `mageml-kafka`, `mageml-stream-pipeline`.
