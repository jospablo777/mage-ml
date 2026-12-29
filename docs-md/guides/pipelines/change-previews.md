# Change previews

*See what a change to a pipeline does to its data before it ships.*

A change preview runs the pipeline's current code on the inputs of its last completed run
and compares the outputs with that run's: rows added, removed and changed, per block and
per column, before the change ships. Nothing reaches a destination.

Open a pipeline's **Change previews** page and choose **Preview the current code**, or run:

```bash
mage preview my_project orders_daily --key score_orders=order_id
```

```text
Preview of orders_daily against run 41: done
  load_orders     unchanged
  score_orders    previewed: its code changed (transformers/score_orders.py)
                    output_0: 0 added, 2 removed, 7 changed (score 7), 1 unchanged, by order_id
                      rows: 10 before, 8 now
  export_scores   not run: it reads score_orders, which changed; it writes to a destination; previews never run exporters
```

## What runs

| Block | In a preview |
| --- | --- |
| Its code or settings changed since the run | Runs again on the run's stored inputs |
| After a changed block | Runs again, on the changed block's new output |
| Neither | Not run; its stored output is the input of the blocks after it |
| Exporter, sensor | Never runs: it writes to or waits on the outside |
| [SQL block](#sql-blocks) on PostgreSQL or DuckDB | Runs in the warehouse into the preview schema, never into its own table |
| SQL block on another warehouse, or with raw SQL, CREATE or INSERT | Not run |
| Dynamic block | Never runs |
| After a changed block that did not run | Not run, as its input would be the old one; when its own code changed it runs, on the run's stored output of that block, and says so |

- The run to compare with is the pipeline's last completed run (`--run` names another).
  Its record says what code it ran (see [run records](run-records.md)); a
  changed shared file (project code or settings) makes every block run again.
- The blocks run in a partition of the preview's own; the run's outputs are linked, not
  copied, and stay as they were. A loader whose code changed reads its source now, not as
  the run did.
- A failing block shows its error line; the blocks after it do not run.

## How outputs compare

Stored DataFrames compare in Rust (Polars), about 100 ms for a million rows:

- **Schema:** columns added, removed, and columns whose type changed.
- **Rows by key:** added, removed, changed and unchanged, how many rows changed in each
  column, and sample keys of each. The key is the block's `preview_key` (a column or a
  list, in the block's configuration), `--key block=column,column`, or a column `id` in
  both outputs. A key that is not unique says so.
- **Without a key:** the rows only in one of the two, compared as sets of rows.
- Floats within a relative 1e-9 count as equal. Other outputs (numbers, lists, objects)
  compare as equal or different.

Under each output, **Explore** opens the run's output or the preview's in
[ColumnAtlas](../blocks/column-atlas.md), to look at the rows behind the counts.

## SQL blocks

A changed SQL block, and a SQL block after one, runs in the warehouse into the preview
schema, `mage_preview` unless the project's `metadata.yaml` names another:

```yaml
previews:
  sql: true              # false: SQL blocks never run in previews
  schema: mage_preview
```

- The block writes `mage_preview.<its table>_<preview id>`, replacing it, and the blocks
  after it read that table: a SQL block's `{{ df_1 }}` names it, and a Python block reads
  the block's stored output. A Python block that a SQL block reads is uploaded next to it.
  The block's own table, and every other table, stays as it is.
- The schema is created when it is missing. A profile that cannot create it fails the block
  with what to do: create the schema, grant `CREATE` on the database, or set
  `previews.schema` to a schema the profile can write.
- The preview table is compared with the block's own table (or view, for a block a compiled
  chain ran as one) as it is now, all rows of both, in Rust as above. The preview's line
  says which table it wrote:

  ```text
    clean_orders    previewed: its code changed (transformers/clean_orders.sql)
                      wrote mage_preview.orders_daily_clean_orders_v1_3f2a9c1e
                      table: 0 added, 1 removed, 3 changed (amount 3), 1 unchanged, by id
  ```
- A SQL block that runs raw SQL, or whose SQL creates or inserts into tables of its own, is
  not run: a preview cannot point those writes elsewhere. For now SQL blocks run on
  PostgreSQL and DuckDB; on other warehouses they are not run.

The last 10 previews of a pipeline are kept, with their outputs; a preview's tables are
dropped with it.
