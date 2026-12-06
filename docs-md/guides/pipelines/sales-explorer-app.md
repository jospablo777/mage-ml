# Make a sales explorer app

*A Streamlit app on a registered dataset, tried on its own, then served by MageML to viewers.*

You write a Streamlit app that shows a project's sales by store, with a filter, try it on
its own, and open it from MageML as a viewer would. It takes about ten minutes.

## Before you start

The project and dataset of [Make a daily sales report](daily-sales-report.md),
steps 1 and 2: the project `shop`, its pipeline `store_sales` run once, and the dataset
`store_sales` in `datasets.yaml`. Then install the app frameworks:

```bash
uv pip install "mage-ml[apps]"
```

## 1. Write the app

Create the folder `shop/apps/sales_explorer/` with two files. The settings:

```yaml
framework: streamlit
title: Sales explorer
role: viewer
```

The app:

```python
import streamlit as st

from mage_ai.apps import dataset

st.title('Sales explorer')

sales = dataset('store_sales')
stores = st.multiselect('Stores', sorted(sales['store'].unique()),
                        default=sorted(sales['store'].unique()))
chosen = sales[sales['store'].isin(stores)]
totals = chosen.groupby('store')['revenue'].sum()

st.metric('Revenue', f'{totals.sum():.2f}')
st.bar_chart(totals)
```

`dataset('store_sales')` reads the latest output of the dataset's block. Streamlit runs
the script again on each change of the filter, so a new run of the pipeline shows at the
next change.

## 2. Try it on its own

```bash
mage apps shop sales_explorer
```

Open http://127.0.0.1:8600/: the title, `Revenue 525.50` and a bar per store. Remove
`east` from the filter: `Revenue 450.00`. Stop it with Ctrl+C.

## 3. Open it from MageML

Start the project (`mage start shop`) and open **Apps and reports** in the left
navigation. The app is listed as stopped; **Open** starts it, at `/apps/sales_explorer/`,
in a new tab. Back on the page, it shows as running, with one open session.

Anyone with the viewer role or higher opens it the same way; someone signed out goes
through sign-in first. To keep it to editors, set `role: editor` in `app.yaml`.

After 30 minutes unused it stops, and starts again when opened. **Stop** and **Restart**
(editors) do it now; clicking the app's row shows its output, where an error in the app
shows too.

## Next

- [Data apps](data-apps.md): Dash and Shiny apps, every setting, and how
  apps run.
- [Scheduled reports](reports.md): a report rendered every morning from the
  same dataset.
