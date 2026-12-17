---
name: mageml-reports
description: Renders notebooks, Python or Quarto files to HTML on a schedule or after runs, read by role and emailed. Use when people need a recurring report, a document after each run, or results as a page.
---

# Scheduled reports

A report is a folder in `reports/` with a source and `report.yaml`. MageML renders it to
HTML on a cron schedule, after completed runs of pipelines, or on request, and keeps the
last 30 renders.

```text
reports/weekly_orders/
  report.yaml
  report.py        # or report.ipynb (kind: notebook), report.qmd (kind: quarto)
```

```yaml
# reports/weekly_orders/report.yaml
kind: python                   # notebook, python or quarto
title: Weekly orders
schedule: "0 7 * * 1"          # cron, UTC; optional
after: [orders_daily]          # optional: after each completed triggered run of these
recipients: [sales-leads@example.com]
role: viewer                   # the lowest role that reads it: viewer, editor, admin
```

## Use another skill when

| The task | Skill |
| --- | --- |
| An interactive page | `mageml-data-apps` |
| The dataset the report reads | `mageml-datasets` |
| A pipeline's own README | `mageml-document-pipeline` |
| Explore data before writing the report | `mageml-analyze-data` |
| Who may read it | `mageml-secure-project` |
| Email settings and alerts | `mageml-monitor-and-alert` |

## The source

A Python report uses `# %%` cells, so it diffs and reviews as code:

```python
# %% [markdown]
# # Weekly orders
# Completed orders per week.

# %%
import os
from pathlib import Path

import polars as pl

project = Path(os.environ['MAGE_REPO_PATH'])
orders = pl.read_parquet(project / 'data/shop/orders.parquet').unique()
(
    orders.filter(pl.col('status') == 'completed')
    .group_by(pl.col('ordered_at').dt.truncate('1w').alias('week'))
    .agg(orders=pl.len(), units=pl.col('units').sum())
    .sort('week')
    .tail(8)
)
```

- **Read datasets, not paths**: `from mage_ai.apps import dataset`, then
  `dataset('daily_sales')` gives the latest completed output of a registered dataset
  (`as_polars=True` for Polars), and stays right when the pipeline behind it changes
  (`mageml-datasets`). It raises `DatasetNotReady` before the first completed run.
- **Renders run in a copy of the report's folder**: a path relative to the project fails.
  Use `MAGE_REPO_PATH`, as above.
- A cell's last expression is shown under it, as in a notebook.
- Quarto needs `quarto` installed on the server; its Python cells run through Jupyter.

## Render and check

```bash
mage reports <project>                       # each report and its last render
mage reports <project> weekly_orders --render   # now; prints the HTML's path, exits 1 on failure
mage reports <project> weekly_orders         # its renders, with errors
```

Put `mage reports <project> <name> --render` in CI so a broken report fails the pull
request (`mageml-ci-cd`). The **Reports** page lists them; editors see errors and **Render
now**, readers see the HTML at `/reports/<name>/latest`.

## Email

After a successful render, `recipients` get the title, the time and the link, through the
project's `notification_config.email_config` (`mageml-monitor-and-alert`). Set
`MAGE_PUBLIC_HOST` to the address people open MageML at, or the link points at the server's
own name. Readers sign in first; the link carries no data.

## Done when

| Claim | Evidence |
| --- | --- |
| It renders | `mage reports <project> <report> --render` exits 0 and prints the HTML's path |
| It shows current data | The render reads `dataset('<id>')`, and its numbers match the latest run's output |
| It renders by itself | `mage reports <project>` shows a render made by the schedule or after a triggered run, not only by hand |
| Readers are the intended ones | Its `role` is set, and a user without it can't open it |
| A failed render is noticed | `mage reports <project> <report>` shows the error, and someone is told |

## Gotchas

- **`after:` follows triggered runs only**: `mage run` doesn't start a render.
- **One render at a time per report, two per server** (`MAGE_REPORTS_MAX_PARALLEL`); a tick
  during a render is skipped. A cell stops after 15 minutes: precompute heavy work in a
  pipeline and read its output.
- **Renders live in `.mage/reports/`**: keep it out of Git (new projects do).
- **The HTML runs scripts in its own sandboxed origin**, so it can't use the reader's
  session; a widget that calls MageML's API won't work there. For interactive pages, see
  `mageml-data-apps`.
- **A report reads what the server reads**: data it shows goes to everyone with `role`. Mask
  personal data before it reaches the report (`mageml-sanitize-data`).
