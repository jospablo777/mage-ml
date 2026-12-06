# Scheduled reports

*A notebook, Python file or Quarto document rendered to HTML on a schedule or after a pipeline run, kept with its history, read by role and emailed as a link.*

A report is a document in the project that MageML renders to HTML: a Jupyter notebook, a
Python file with `# %%` cells, or a Quarto document. It renders on a cron schedule, after a
completed run of a pipeline, or on request. Each render is kept, the last 30 of them, with
its error when it failed. The **Reports** page lists them; signed-in users whose role the
report allows open the HTML, and its recipients get the link by email.

## A report's folder

Each report is a folder in `reports/` at the project's root, with its settings in
`report.yaml` and its source next to it:

```
reports/
  daily_sales/
    report.yaml
    report.py
```

```yaml
kind: python                # notebook, python or quarto
title: Daily sales
schedule: "0 7 * * *"       # optional: cron, in UTC
after: [sales_daily]        # optional: after each completed run of these pipelines
recipients: [ana@example.com]
role: viewer                # viewer (the default), editor or admin
```

| Setting | Default | What it does |
| --- | --- | --- |
| `kind` | `notebook` | `notebook` runs `report.ipynb`; `python` runs `report.py` in percent format; `quarto` renders `report.qmd` |
| `source` | `report.ipynb`, `report.py` or `report.qmd` | The source file, in the report's folder |
| `title` | the folder's name | The title on the page, in the email subject and, for `python`, of the HTML |
| `schedule` | none | A cron expression in UTC. A render per tick: a server that was down renders a missed tick once when it is back, not each one missed. A new schedule starts at its next tick |
| `after` | none | Pipelines whose completed runs start a render: runs of a trigger, **Run@once** or the API, which the scheduler runs; `mage run` does not start one |
| `recipients` | none | Email addresses sent the link after each successful render |
| `role` | `viewer` | The lowest role that reads the report |

The folder's name is the report's name: lowercase letters, digits and `_`. A report whose
settings are wrong is listed with what is wrong, for editors to fix.

### Python files

A `python` report is a plain Python file. `# %%` starts a code cell and `# %% [markdown]` a
text cell, whose lines are comments, as in VS Code, Spyder and Jupytext:

```python
# %% [markdown]
# # Daily sales
# Revenue per store, from the latest run.

# %%
from mage_ai.apps import dataset

sales = dataset('daily_sales')
sales.groupby('store')['revenue'].sum()
```

It reads, diffs and reviews as code, and renders as a notebook does: each cell's output
under it.

### Quarto

`quarto` reports need [Quarto](https://quarto.org/docs/get-started/) installed on the
server. A Quarto document with Python cells also runs them through Jupyter.

## Data in a report

`mage_ai.apps.dataset('<id>')` returns the latest completed output of a
[registered dataset](datasets.md), as a pandas DataFrame
(`as_polars=True` for polars). It raises `DatasetNotReady` when the dataset's block has no
completed run yet. A report reads the project's datasets by name, not files or tables, so
it stays right when the pipeline behind a dataset changes.

## How a render runs

A render runs the report in its own process, in a copy of its folder, so files it writes
do not change the source. The process has `MAGE_REPO_PATH` set, the server's database and
its variables folder. A cell stops after 15 minutes; a minute later the render's processes
(the notebook's kernel, Quarto's tools) are stopped and the render fails.

A report renders once at a time: a schedule tick or a pipeline run that comes while one is
rendering does not start another. At most two reports render at once on a server
(`MAGE_REPORTS_MAX_PARALLEL`); the others wait their turn and show as rendering.

Renders are kept in `.mage/reports/<name>/<render id>/` in the project: `report.html` and
`render.json` (when, why, how long, the error). The oldest are deleted past 30. New
projects leave `.mage/reports/` out of git; in a project made before, add it to
`.gitignore`.

A render left running when the server stopped shows as failed, interrupted, after the
time limit.

## Who reads a report

A report is served at `/reports/<name>/latest` (the newest successful render) and
`/reports/<name>/<render id>`, to signed-in users with the report's `role` or a higher one
on the project. Others get "not found", as for a report that does not exist.

The HTML is served sandboxed: it runs the report's scripts (charts, widgets), but in an
origin of its own, so they cannot use the reader's session to call MageML or read its
pages.

Opening an emailed link signs in first when needed, then opens the report.

## Email

After each successful render the recipients get the report's title, the time and the
link. The email goes through the project's email settings, `notification_config.email_config`
in `metadata.yaml` (the same as [email alerts](../../observability/alerting/alerting-email.md));
the recipients replace its `to_emails`. Set `MAGE_PUBLIC_HOST` to the address people open
MageML at, so the link works outside the server.

A render without email settings, or whose email failed, says so in its history.

## The Reports page, CLI and API

**Reports**, in the left navigation, lists the reports the user may read, with how each one
renders, its last render and its error. Errors are for editors: the end of a notebook's
traceback can hold code, data or what its author printed, and viewers read that the render
failed. **Render now** (editors) starts a render; a row
opens the history, with a link to each render.

```bash
mage reports my_project                    # each report and its last render
mage reports my_project daily_sales        # its renders, with errors
mage reports my_project daily_sales --render
```

`--render` renders now, in the command's process, prints the HTML's path, and exits 1 when
the render fails.

The API resource is `data_reports`:

| Request | Who | Does |
| --- | --- | --- |
| `GET /api/data_reports` | viewer | The reports the user may read, each with `latest` and `rendering` |
| `GET /api/data_reports/<name>` | the report's role | The report with `renders`, newest first |
| `POST /api/data_reports` with `{"data_report": {"name": "<name>"}}` | editor | Starts a render; 409 when one is running |

See [Make a daily sales report](daily-sales-report.md) for a report built
from a pipeline, step by step.
