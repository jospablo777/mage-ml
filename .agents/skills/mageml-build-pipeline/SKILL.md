---
name: mageml-build-pipeline
description: Creates or changes a MageML batch pipeline through its files (pipelines/<name>/metadata.yaml and one file per block), wires which block feeds which, then validates and runs it. Use when asked to build, create or restructure a MageML pipeline, add, remove, reorder or reconnect blocks, or turn a script into a pipeline.
---

# Build a MageML batch pipeline

A pipeline is a folder `pipelines/<pipeline>/` with a `metadata.yaml` that lists its blocks.
Each block's code is its own file. No command creates either: write the files, then check
them with `mage pipelines validate` and run them with `mage run`.

For streaming pipelines use `mageml-stream-pipeline`; for source-to-destination syncs use
`mageml-data-integration`. For the code inside a block, use the skill of its language
(`mageml-python-blocks`, `mageml-sql-blocks`, `mageml-r-blocks`, `mageml-rust-blocks`).

## Steps

1. **Find the project.** It is the folder with a `metadata.yaml` beside `pipelines/` and the
   block folders. List what exists:

   ```bash
   mage pipelines list <project>
   ```

2. **Plan the blocks.** One block per step, named in snake_case after what it does
   (`load_orders`, `daily_totals`, `save_totals`). Pick the type by the step's role:

   | Role | Type | Folder |
   | --- | --- | --- |
   | Read from a source | `data_loader` | `data_loaders/` |
   | Reshape, join, compute | `transformer` | `transformers/` |
   | Write to a destination | `data_exporter` | `data_exporters/` |
   | Anything else | `custom` | `custom/` |
   | Wait for something (a file, a partition) | `sensor` | `sensors/` |
   | Decide whether blocks run | `conditional` | `conditionals/` |
   | React to a block's success or failure | `callback` | `callbacks/` |

   Python is the default language. Use SQL to query a database where the data is, R for
   statistics and plots, Rust for heavy computation on large tables.

3. **Write `pipelines/<pipeline>/metadata.yaml`.** This is all a batch pipeline needs:

   ```yaml
   uuid: daily_sales
   type: python
   blocks:
   - uuid: load_orders
     type: data_loader
     language: python
   - uuid: daily_totals
     type: transformer
     language: python
     upstream_blocks: [load_orders]
   - uuid: save_totals
     type: data_exporter
     language: python
     upstream_blocks: [daily_totals]
   ```

   `type: python` means a batch pipeline, whatever its blocks' languages. MageML works out
   `downstream_blocks` from `upstream_blocks`; leave them out. When you edit a file the
   editor wrote, keep the keys you don't change.

4. **Write each block's file** at `<folder>/<block uuid>.<extension>`, with the extension of its
   language: `py`, `sql`, `r` (lowercase), `rs`. A uuid with a slash is a subfolder:
   `sales/load_orders` is `data_loaders/sales/load_orders.py`. A Python block:

   ```python
   if 'transformer' not in globals():
       from mage_ai.data_preparation.decorators import transformer
   if 'test' not in globals():
       from mage_ai.data_preparation.decorators import test


   @transformer
   def transform(orders, *args, **kwargs):
       return orders.groupby('day', as_index=False)['amount'].sum()


   @test
   def test_one_row_per_day(output, *args) -> None:
       repeated = output.loc[output['day'].duplicated(), 'day'].tolist()
       assert not repeated, f'{len(repeated)} days have more than one row: {repeated[:5]}'
   ```

5. **Validate**, and fix every problem it names:

   ```bash
   mage pipelines validate <project> <pipeline>
   ```

6. **Run it.** `mage run` runs the blocks in order, then their tests, and records the run:

   ```bash
   mage run <project> <pipeline>
   ```

   It exits with 0 when every block and test passed, 1 otherwise. On a failure, follow
   `mageml-debug-run`.

7. **Change one block at a time.** Run a single block on the outputs its upstream blocks
   stored in the last run, or preview what a code change does to the data:

   ```bash
   mage run <project> <pipeline> --block-uuid <block>
   mage preview <project> <pipeline>
   ```

   `mage preview` reruns the changed blocks and the ones after them on a past run's inputs
   and compares their outputs; exporters and SQL blocks don't run, so nothing is written.

8. **Draw it** to check the wiring: `mage pipelines graph <project> <pipeline>`.

Done when `mage pipelines validate` reports no problem and `mage run` exits with 0.

## Gotchas

- **A block's file shows what the block does.** Write the step's logic in the block: the
  query, the join, the computation. A block that only calls a function from `utils/` hides
  its meaning from whoever reads the pipeline. To share a step between pipelines, reuse the
  block itself (see `mageml-reuse-blocks`).
- **Arguments follow `upstream_blocks`.** A block with `upstream_blocks: [orders, customers]`
  gets the orders output as its first argument and the customers output as its second.
  Reordering the list swaps them.
- **`execution_date` in `mage run` is now.** Triggered runs get their schedule's date; `mage
  run` and the editor get the time the run starts, in UTC. To run a past period, pass it:
  `--var execution_date=2026-01-31T00:00:00+00:00` (text; parse it in the block), or better a
  variable of its own (`kwargs.get('day')`, `--var day=2026-01-31`).
- **A returned list is several outputs.** Return a DataFrame, or a dict such as
  `{'records': [...]}`, to pass a list on as one value. The run log warns when this happens.
- **A block file can belong to several pipelines.** Editing it changes all of them. Before
  editing, find who uses it: `grep -lw "uuid: <block>" <project>/pipelines/*/metadata.yaml`.
  To change it for one pipeline only, copy the file under a new uuid.
- **Outputs are stored outside the project**: `mage config <project>` shows the folder
  (`variables_dir`, `~/.mage_data/<project>` by default). Downstream blocks and `--block-uuid`
  runs read them from there.
- **Block uuids are unique in a pipeline** and are the file names. Renaming a block means
  renaming its file and every `upstream_blocks` entry that names it.
- **Pipeline variables** go under `variables:` in `metadata.yaml` and reach every block as
  keyword arguments. `--var key=value` overrides one for a run, typed as JSON (`2`, `true`).

## More

- Every key of `metadata.yaml`: [references/metadata-keys.md](references/metadata-keys.md).
  Read it when you need retries, timeouts, concurrency, executors, callbacks, conditionals or
  dynamic blocks.
- After building: schedule it with `mageml-schedule-pipeline`, check its data with
  `mageml-data-quality`, make it faster with `mageml-optimize-pipeline`.
