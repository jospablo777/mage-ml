# Make a daily sales report

*A pipeline's output registered as a dataset, a Python report that reads it, rendered from the command line, then every morning and after each run.*

You load sales in a pipeline, register its output as a dataset, and write a report that
reads it. The report renders to HTML from the command line, then on a schedule and after
each run of the pipeline. It takes about ten minutes.

## Before you start

MageML installed (`uv pip install mage-ml`). Make a project:

```bash
mage init shop
```

## 1. Load the sales

Start the project (`mage start shop`) and create a **Standard (batch)** pipeline named
`store_sales` with one Python data loader, `load_sales`:

```python
import pandas as pd

if 'data_loader' not in globals():
    from mage_ai.data_preparation.decorators import data_loader

@data_loader
def load_sales(*args, **kwargs):
    return pd.DataFrame({
        'store': ['north', 'north', 'south', 'south', 'east'],
        'revenue': [120.0, 80.0, 200.0, 50.0, 75.5],
    })
```

## 2. Register its output

A report reads datasets by name. In `shop`, next to `metadata.yaml`, create
`datasets.yaml`:

```yaml
datasets:
  - id: store_sales
    name: Store sales
    owner: ana@example.com
    pipeline: store_sales
    block: load_sales
```

Run the pipeline once, so the dataset has data:

```bash
mage run shop store_sales
```

## 3. Write the report

Create the folder `shop/reports/daily_sales/` with two files. The settings:

```yaml
kind: python
title: Daily sales
```

The report, a Python file whose `# %%` lines start cells:

```python
# %% [markdown]
# # Daily sales
# Revenue per store, from the latest run of store_sales.

# %%
from mage_ai.apps import dataset

sales = dataset('store_sales')
totals = sales.groupby('store')['revenue'].sum().sort_values(ascending=False)
print(f'Total revenue: {totals.sum():.2f}')
totals.to_frame()
```

## 4. Render it

```bash
mage reports shop daily_sales --render
```

It prints the render and the HTML's path:

```
Rendering daily_sales...
20261207T070000Z-3f2a  succeeded  mage reports  2.1 s
/path/to/shop/.mage/reports/daily_sales/20261207T070000Z-3f2a/report.html
```

Open the file: the title, `Total revenue: 525.50`, and the table of revenue per store,
south first. A cell that raises an error fails the render; `mage reports shop daily_sales`
shows the error.

## 5. Every morning, and after each run

Add a schedule and the pipeline to `report.yaml`:

```yaml
kind: python
title: Daily sales
schedule: "0 7 * * *"
after: [store_sales]
```

With the server running (`mage start shop`), the report renders at 07:00 UTC and after each
completed run of `store_sales` that a trigger starts. Open **Reports** in the left
navigation: the report, when it renders, its last render, **Open** and **Render now**.
Click the row for its history.

To email the link after each render, add `recipients: [ana@example.com]` and the project's
email settings; see [Scheduled reports](reports.md#email).

## Next

- [Scheduled reports](reports.md): every setting, who reads a report, and
  how a render runs.
- [Datasets](datasets.md): freshness and checks for the data a report reads.
