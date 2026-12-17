---
name: mageml-datasets
description: Names the outputs people rely on as datasets, with owners, freshness limits, lineage and stale alerts. Use when an output becomes something others read, someone asks how fresh data is, or where a column comes from.
---

# Datasets people rely on

A dataset is a block output the project names: who owns it, how old it may get, and where
its columns come from. The **Datasets** page shows each one's state; the scheduler alerts
when one goes stale. Guide:
[datasets](https://github.com/jospablo777/mage-ml/blob/main/docs-md/guides/pipelines/datasets.md).

## Use another skill when

| The task | Skill |
| --- | --- |
| Share a dataset with people outside MageML | `mageml-share-data` |
| Checks and monitors on the output | `mageml-data-quality` |
| Who is alerted and through which channel | `mageml-monitor-and-alert` |
| A report or an app that reads the dataset | `mageml-reports`, `mageml-data-apps` |
| Periods of a partitioned pipeline | `mageml-backfills-and-partitions` |
| Tag personal columns | `mageml-sanitize-data` |

## Register one

```yaml
# datasets.yaml, at the project's root
datasets:
  - id: daily_sales
    name: Daily sales
    description: Revenue per store and day.
    owner: data-platform@example.com
    pipeline: sales_daily
    block: aggregate_sales
    output: output_0          # the default
    time_column: day          # the data's own time, for "data through"
    max_age: 1d               # 30m, 6h, 1d, 2w
    columns:
      email: [pii]            # viewers see masked values
```

- One output is one dataset; `id` is lowercase letters, digits and `_`.
- Without `max_age`, freshness is unknown, and the page says so.
- **Data through** (the largest `time_column` value) and **published** (the last run) are
  different: a run today can publish last week's data. `max_age` checks the data's time when
  `time_column` is set.

## What the page shows

| Shown | From |
| --- | --- |
| Fresh or stale | Data through (or published) against `max_age` |
| Checks | The block's latest run and its monitors (`mageml-data-quality`) |
| Rows and columns | The stored output's Parquet footer, no scan |
| Column lineage | SQL blocks: the query, parsed; Python, R, Rust: columns equal row for row to an input's |
| Reads, read by | Registered datasets up and downstream, across pipelines |
| Partitions | Done, missing and failed ranges of a partitioned pipeline |

## Stale alerts

Every 5 minutes the scheduler checks datasets with a `max_age`; one that goes stale sends
the pipeline's notifications once, and once more when it is fresh again
(`mageml-monitor-and-alert`). It catches a pipeline that stopped running as well as one
that publishes old data.

## Done when

| Claim | Evidence |
| --- | --- |
| The dataset is registered | `datasets.yaml` names its pipeline and block, an owner and a `max_age`, and is committed |
| The page shows its state | The **Datasets** page lists it as fresh, with rows, columns and the last run |
| Staleness alerts | With the pipeline left to pass `max_age` once (or `max_age` set very short), the alert arrives |
| Freshness means the data's time | A `time_column` is set where "published" and "data through" can differ |
| Readers are known | The page's "read by" lists the pipelines, reports and apps that use it |

## Gotchas

- **A SQL block compiled into a view** (a compiled chain) stores no output, so it has no
  column lineage.
- **Lineage claims only what it can show**: code that is not SQL is traced through the data,
  not read.
- **A problem in `datasets.yaml` stops no pipeline**; it is written to the scheduler's log.
  Check the page after editing.
- **Share outside the project** with Delta Sharing (`mageml-share-data`).
