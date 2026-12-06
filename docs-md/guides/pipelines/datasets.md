# Datasets

*Name the block outputs people rely on, and see if each is fresh, passing its checks, who owns it and what it reads.*

A dataset is a block output a project names: `daily_sales` is the output of
`aggregate_sales` in `sales_daily`. The **Datasets** page, in the left navigation, finds
datasets by name, owner or pipeline and shows each one's state:

| Shown | From |
| --- | --- |
| Published, and by which run | The latest completed run of the block |
| Data through | The largest value of the dataset's time column, from the stored output's statistics |
| Fresh or stale | Data through (or, without a time column, published) against `max_age` |
| Checks passing or failing | The block's latest run and its [monitors](monitoring.md) |
| Rows and columns | The stored output's Parquet footer |
| Where each column comes from | [Column lineage](#column-lineage): the block's query, or the run's data |
| Reads, read by | Registered datasets upstream and downstream, through the pipeline's blocks and the [pipeline dependencies](dependencies.md) |
| The output | ColumnAtlas on the published run's output |
| Partitions | For a [partitioned](../../orchestration/partitions.md) pipeline: how many partitions are done, the latest ones as a strip, and the others as ranges by state (`Missing: 2026-11-25 to 2026-11-27 (3)`) |

Freshness and checks are separate: data can be current and its checks failing, or a run
can publish today the data of last week. Reading the state scans no rows.

## Column lineage

Next to each column, the dataset says where it comes from and what shows it:

| Block | Shown | From |
| --- | --- | --- |
| SQL | `orders.amount as it is`, `from orders.amount, orders.fee`, or computed | The query, parsed (sqlglot): the columns each output column is made of, in the blocks it reads (`{{ df_1 }}`) or in database tables |
| Python, R, Rust | `load.id as it is`, `load.value, changed`, or new | The published run's stored outputs: a column equal, row for row, to the column of the same name in a block it reads was passed through; one that differs was changed (computed, filtered or reordered); one no input has is new |

Code that is not SQL is not read: what the data does not show is not claimed. A column
that a SQL block's query does not let sqlglot trace says so. A SQL block that ran as a
view of a [compiled chain](../../production/pipeline-performance.md) has no stored output, and
no column lineage.

## Register a dataset

From the page, or in `datasets.yaml` at the project's root, reviewed and versioned with
the code:

```yaml
datasets:
  - id: daily_sales
    name: Daily sales
    description: Revenue per store and day.
    owner: ana@example.com
    pipeline: sales_daily
    block: aggregate_sales
    output: output_0          # the default
    time_column: day          # optional: the data's own time
    max_age: 1d               # optional: 30m, 6h, 1d, 2w
```

- `id` is lowercase letters, digits and `_`. One output is one dataset.
- `columns` tags columns, such as `email: [pii]`: viewers then see their values masked.
  See [Column tags and masking](column-governance.md).
- To share a dataset with people outside the project, see
  [Delta Sharing](delta-sharing.md).
- Without `max_age`, freshness is unknown, and the page says so.
- The outputs of global data products are offered as drafts to register.

## In the editor

A block output that is a dataset says so above its table: **Published as dataset
daily_sales**, with its freshness, and the name opens it on the Datasets page.
`GET /api/datasets?pipeline_uuid=<pipeline>&block_uuid=<block>` returns the datasets a
block publishes, with their state.

## Stale alerts

The scheduler checks every dataset with a `max_age` every 5 minutes. When one goes stale
it sends the [notifications](../../observability/alerting/alerting-email.md) of the dataset's
pipeline (Slack, email, Teams and the rest) once:

```text
Dataset stale: daily_sales
daily_sales (owner ana@example.com) is stale: its data is 2 days old, 1d allowed.
```

and once more when it is fresh again. A dataset that stays stale sends nothing more, and a
pipeline that stopped running is caught as well as one whose runs publish old data. A
problem in `datasets.yaml` stops no pipeline: the check writes it to the scheduler's log.
