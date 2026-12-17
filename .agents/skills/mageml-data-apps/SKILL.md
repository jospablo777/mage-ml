---
name: mageml-data-apps
description: Serves Streamlit, Dash and Shiny apps from a project to signed-in users by role, reading its datasets. Use when people need an interactive page over pipeline results, or an app must run beside MageML.
---

# Data apps

A data app is a folder in `apps/` with `app.yaml` and its code. MageML starts it on the
first request, serves it at `/apps/<name>/` to signed-in users with the app's role, and
stops it when idle. Install the frameworks with `uv pip install "mage-ml[apps]"`.

```yaml
# apps/orders_explorer/app.yaml
framework: streamlit        # streamlit, dash or shiny
title: Orders explorer
role: viewer                # the lowest role that uses it
idle_minutes: 30
datasets: [daily_sales]     # optional: restart on new data, for apps that load once
allow: []                   # other sites the page's scripts reach: [https://api.mapbox.com]
```

```python
# apps/orders_explorer/app.py
import polars as pl
import streamlit as st

from mage_ai.apps import dataset


@st.cache_data(ttl=600)
def load_sales() -> pl.DataFrame:
    return dataset('daily_sales', as_polars=True)


sales = load_sales()
region = st.selectbox('Region', sorted(sales['region'].unique()))
picked = sales.filter(pl.col('region') == region)
st.metric('Revenue', f"{picked['revenue'].sum():,.0f}")
st.line_chart(picked.sort('day'), x='day', y='revenue')
```

| Framework | The file must |
| --- | --- |
| Streamlit | Be a script, as for `streamlit run` |
| Dash | Make a Dash app named `app`; its `app.run()` under `__main__` doesn't run |
| Shiny | Make `app = App(...)`, as for `shiny run` |

## Use another skill when

| The task | Skill |
| --- | --- |
| A page that only shows results, on a schedule | `mageml-reports` |
| The dataset the app reads | `mageml-datasets` |
| Who may open it | `mageml-secure-project` |
| Personal data on the page | `mageml-sanitize-data` |
| Heavy computation | A pipeline (`mageml-build-pipeline`); the app reads its output |
| The app's Python packages | `mageml-python-environments` |

## Data

- **`dataset('<id>')`** reads the latest completed output of a registered dataset
  (`mageml-datasets`), pandas by default, `as_polars=True` for Polars. The app doesn't
  depend on a pipeline's file paths or tables.
- **Files and tables**: the app runs in its own folder, with `MAGE_REPO_PATH` set to the
  project: `Path(os.environ['MAGE_REPO_PATH']) / 'data/...'`.
- **Cache reads** (`st.cache_data(ttl=...)`, a module-level frame in Dash): Streamlit reruns
  the script on every widget change.
- Heavy work belongs in a pipeline; the app reads its output. An app that recomputes on
  each click is slow for everyone using it.

## Try and check

```bash
mage apps <project>                           # the project's apps
mage apps <project> orders_explorer --port 8600   # run it alone at http://127.0.0.1:8600/
```

Streamlit scripts can be tested without a browser:

```python
from streamlit.testing.v1 import AppTest

app = AppTest.from_file('apps/orders_explorer/app.py').run(timeout=60)
assert not app.exception, app.exception
```

Run it with `MAGE_REPO_PATH` set, in pytest (`mageml-test-pipeline`). On the server, the
**Apps and reports** page shows each app's state; editors see its output
(`.mage/apps/<name>/app.log`) and can restart or stop it.

## Done when

| Claim | Evidence |
| --- | --- |
| The app is found | `mage apps <project>` lists it with its framework and role |
| It runs alone | `mage apps <project> <app> --port 8600` serves it, and the page shows data |
| It runs in the server | Signed in with the app's role, `/apps/<app>/` opens; without the role it is refused |
| It reads datasets, not paths | The code calls `dataset('<id>')`, and the page shows the latest completed run |
| It stays fast | Reads are cached, and no request recomputes what a pipeline could store |

## Gotchas

- **Four apps at once per server** (`MAGE_APPS_MAX_RUNNING`): opening a fifth stops the one
  unused longest.
- **The page can't call MageML's API**, and reaches other sites only when listed in
  `allow` (origins, such as `https://tiles.example.com`). The browser console names what it
  blocked. Call APIs from the app's Python code instead.
- **An app's code runs with the project's access**: treat it as block code. Don't render
  HTML from data (`unsafe_allow_html=True`), and mask personal data before it reaches the
  app (`mageml-sanitize-data`).
- **`.mage/apps/` holds logs and state**: keep it out of Git (new projects do).
- For a page that only shows results, a report is simpler (`mageml-reports`).
