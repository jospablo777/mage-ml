# Data apps

*Serve Streamlit, Dash and Shiny apps from the project, reading its datasets, to signed-in users by role.*

A data app is a Streamlit, Dash or Shiny app in the project. MageML starts it on its first
request, serves it at `/apps/<name>/` to signed-in users whose role the app allows, and
stops it when nobody has used it for a while. In the app, `mage_ai.apps.dataset('<id>')`
reads a [registered dataset](datasets.md).

## Install the frameworks

```bash
uv pip install "mage-ml[apps]"
```

The extra installs Streamlit, Dash and Shiny. An app whose framework is missing is listed
with what to install.

## An app's folder

Each app is a folder in `apps/` at the project's root, with `app.yaml` and its code:

```
apps/
  sales_explorer/
    app.yaml
    app.py
```

```yaml
framework: streamlit        # streamlit, dash or shiny
title: Sales explorer
role: viewer                # viewer (the default), editor or admin
idle_minutes: 30            # stopped after this long unused
datasets: [store_sales]     # optional, see below
```

| Setting | Default | What it does |
| --- | --- | --- |
| `framework` | required | `streamlit`, `dash` or `shiny` |
| `source` | `app.py` | The app's file, in its folder |
| `title` | the folder's name | The title on the Apps and reports page |
| `role` | `viewer` | The lowest role that uses the app |
| `idle_minutes` | `30` | Minutes without a request or an open session before the app stops |
| `datasets` | none | Datasets the app loads when it starts. When one has newer data, the next page load with nobody connected starts the app again |
| `allow` | none | Other sites the app's pages connect to or frame, as origins: `[https://api.mapbox.com, wss://feed.example.com]`. See [What an app's page may reach](#what-an-apps-page-may-reach) |

The folder's name is the app's name: lowercase letters, digits and `_`.

### What each framework needs

- **Streamlit**: a script, as for `streamlit run`.
- **Dash**: a file that makes a Dash app named `app` (or one Dash app under any name). Its
  `if __name__ == '__main__': app.run()` does not run under MageML.
- **Shiny**: a file with an `app = App(...)`, as for `shiny run`.

Apps that read data in each run (Streamlit reruns its script, Dash and Shiny call their
callbacks) see new data at once. `datasets` is for apps that load data once, when they
start.

## How an app runs

MageML starts the app in its own process, in the app's folder, on a free port of
127.0.0.1, with the project and its database and variables folder set, so
`dataset()` works. The app's output goes to `.mage/apps/<name>/app.log`, which editors read
on the Apps and reports page. An app that fails to start shows its output instead.

At most four apps run at once (`MAGE_APPS_MAX_RUNNING`): opening another stops the one
unused the longest. When all of them have someone connected, the new one waits and says
so. Apps stop with the server; apps a server left running when it was killed are stopped
when it starts again.

New projects leave `.mage/apps/` out of git; in a project made before, add it to
`.gitignore`.

## Who uses an app

Signed-in users with the app's `role` or a higher one on the project. Others get "not
found", as for an app that does not exist. Opening an app's link signs in first when
needed.

MageML's proxy at `/apps/<name>/` passes the app the requests and websockets of
signed-in users, without MageML's session cookie, and refuses websockets from other
sites.

The app answers MageML's proxy only. Each start gives the app a random secret in its
environment, which MageML removes before the app's code runs, and the proxy sends it with
every request. A request to the app's port without it gets 403, and a websocket is
closed, so other users of the host cannot open the app on its port. `mage apps`, which
runs an app on your own machine without MageML's server, starts it without the check.

### What an app's page may reach

An app's page is served from MageML's address, and the browser sends the reader's
session with its requests. So that an app opened by an admin cannot act as that admin,
MageML adds to each of the app's answers:

| Header | What the page may do |
| --- | --- |
| `Content-Security-Policy` | Connect (fetch, XHR, websockets, server-sent events), frame, post forms and start workers only under `/apps/<name>/`, and with the sites in `allow`. No plugins. Images, styles, fonts and scripts from anywhere, as before |
| `Cross-Origin-Opener-Policy: same-origin` | A window the app opens on MageML's pages, or the MageML window that opened the app, is out of its scripts' reach |

It also drops the headers an app could send for the whole address
(`Service-Worker-Allowed`, `Clear-Site-Data`, `Strict-Transport-Security`, `Alt-Svc`,
`NEL`, `Report-To`, `Reporting-Endpoints`) and a cookie named as MageML's session. An
app's redirect to another MageML page passes only when the browser opens a page with it,
not for a request of the app's scripts.

Streamlit, Dash and Shiny apps work under these rules as they are. What changes:

- **Calls to other sites from the browser** (map tiles fetched by script, an external API
  called from a component) need the site in `allow`. The browser's console names what it
  blocked (`Refused to connect to ...`).
- **Calls to MageML's API from the page** are blocked. Call the API from the app's Python
  code with its own credentials, or read data with `dataset()`.
- `allow` takes origins only (`https://host` or `https://*.host`, with a port if needed),
  not paths or `*`. An entry naming MageML's own host is left out.

Two things these headers do not cover while apps share MageML's address: an app can open
another app's page in a window and read it, as a reader who may use both; and apps share
the address's browser storage (localStorage) with MageML's pages, which keep no session in
it. Treat an app's code as you treat a block's, written by people you trust with the
project, and do not show HTML from untrusted data in it (Streamlit's
`unsafe_allow_html=True`, for one).

## The Apps and reports page, CLI and API

**Apps and reports**, in the left navigation, lists the apps the user may use, whether each
runs and since when, with **Open**, and for editors **Restart** and **Stop**. Clicking an
app shows its output to editors.

To try an app while you write it, run it on its own, with the project's data:

```bash
mage apps my_project                    # the project's apps
mage apps my_project sales_explorer     # runs it at http://127.0.0.1:8600/ (--port)
```

The API resource is `data_apps`:

| Request | Who | Does |
| --- | --- | --- |
| `GET /api/data_apps` | viewer | The apps the user may use, each with `state`, `sessions` and `path` |
| `GET /api/data_apps/<name>` | the app's role | The app; for editors, `log`: the end of its output |
| `PUT /api/data_apps/<name>` with `{"data_app": {"action": "restart"}}` | editor | `stop` or `restart` the app |

See [Make a sales explorer app](sales-explorer-app.md) for an app built on a
dataset, step by step.
