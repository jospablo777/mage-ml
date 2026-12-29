# Export pipelines as a service

*Step by step: export one pipeline or a group of pipelines as a Docker service, run it, call its API and watch it from the terminal.*

This guide takes two pipelines from a MageML project and turns them into one Docker service
that runs without MageML. It uses a small project, `shop`, with two pipelines:

- `load_orders`: generates orders and drops the ones with no amount;
- `daily_summary`: sums the orders by region, every hour (a time trigger).

Every command and output below comes from a real run. For every option, see the
[pipeline services reference](pipeline-services.md).

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="../../docs/images/diagrams/pipeline-service.dark.svg">
  <img src="../../docs/images/diagrams/pipeline-service.light.svg" alt="Pipelines built in MageML are exported to a build context, built into a Docker image and run by the service" />
</picture>

## Before you start

- The pipelines run in MageML: `mage run shop load_orders` completes.
- Docker is installed. The machine that builds the image needs nothing else: Rust, R and
  Python packages are installed inside the image.

## Export from the app

The steps below use the CLI. The app does the same:

- **Export as service** in the pipelines list (right-click a pipeline) and in the editor's
  **File** menu opens a dialog: choose one or more pipelines and the dialog shows what the
  service will hold (blocks, schedules, packages, the environment variables to set) and
  anything that stops the export, before you export. The export shows its progress, then a
  download of the build context and the commands to build, run and call it.
- **Services**, in the left menu, saves services in the project's
  `services/<name>/service.yaml`, with the pipelines, the [after-run triggers](pipeline-services.md#after-run-triggers)
  that start one pipeline when another's run ends, and their settings. It checks the
  configuration as you change it, lists the secrets and variables the container needs, and
  shows how to keep run history, logs and metrics. The CLI exports a saved service with
  `mage export service . --service shop-live --out ./shop-live`.

## 1. Export

One pipeline:

```bash
mage export service shop load_orders --out ./orders-service
```

A group of pipelines in one service: list them and give the service a name.

```bash
mage export service shop load_orders daily_summary --out ./shop-service --name shop
```

The export prints what it found:

```text
Service shop, from project shop

load_orders: 2 blocks, at most 1 run(s) at once
  python data_loader   generate_orders
  python transformer   clean_orders

daily_summary: 2 blocks, at most 1 run(s) at once
  python data_loader   generate_orders
  python transformer   summarize_by_region
  trigger every_hour: time @hourly

Project files (6):
  __init__.py
  data_loaders/generate_orders.py
  io_config.yaml
  requirements.txt
  transformers/clean_orders.py
  transformers/summarize_by_region.py

Python packages (7):
  cloudpickle==3.1.2
  numpy==2.5.3
  pandas==3.0.6
  ...
```

Read it before you build:

- **Blocks:** every block of every pipeline, with its language. A block the service cannot
  run (a sensor, a dynamic block) stops the export and names the reason. The service checks
  data contracts and runs monitors as MageML does; the notes list each one.
- **Project files:** only the files the blocks need, found by following their imports.
  `generate_orders` is shared by both pipelines and copied once.
- **Environment variables:** the ones the code reads, marked secret when they look like
  one. This project reads none; when it does, they are listed here and in `.env.example`.
- **Python packages:** only those the blocks import, pinned to the versions of your MageML
  environment. The project's `requirements.txt` is folded in, each package pinned to the
  version you have installed. The export locks them all with uv (it reads the package
  index, so it needs the network), and the image installs exactly the lock.

The folder is a Docker build context:

| File | |
| --- | --- |
| `Dockerfile`, `compose.yaml` | Build and run the image |
| `service.json` | The pipelines, blocks, triggers, retries and timeouts |
| `shop/` | The project files the blocks need |
| `pyproject.toml`, `uv.lock` | The pinned Python packages, and every package with its hashes for Linux on amd64 and arm64; the image installs the lock with `uv sync --locked` |
| `requirements.txt` | The same packages, exported from the lock, for scanners |
| `manifest.json` | What the export holds: MageML's version and commit, Python and uv, the locks' digests, the models with their digests, the platforms, the build command and the SHA-256 of every file. `mage export compare OLD NEW` lists what changed between two exports |
| `.env.example` | The variables the code reads, without values |
| `deploy/`, `.tekton/` | Kubernetes, IBM Cloud Code Engine and Tekton files |
| `report.txt`, `README.md` | The report above and how to run this service |

### The same export from the same sources

Every file of an export follows from the project, its locks and MageML's version, except
the time it was made. Set `SOURCE_DATE_EPOCH` (seconds since 1970, as reproducible builds
do; a release job can use its commit's time) and the export takes that time: the same
sources then give the same export, and the same zip from the **Services** page, byte for
byte.

```bash
SOURCE_DATE_EPOCH=$(git log -1 --format=%ct) mage export service shop load_orders --out ./orders-service
```

### Private package indexes

Locking reads the index uv is set up with. For a private one, set it in the environment
when you export, never in a file: `UV_INDEX_URL` (or `UV_EXTRA_INDEX_URL`) with the
credentials in `UV_INDEX_<NAME>_USERNAME` and `UV_INDEX_<NAME>_PASSWORD`, or in the URL.
uv keeps credentials out of `uv.lock`, and the export writes them nowhere. The image build
downloads the locked files from the same index: put the same variables in a file and pass
it as a build secret, which no image layer keeps:

```bash
printf 'UV_INDEX_INTERNAL_USERNAME=%s\nUV_INDEX_INTERNAL_PASSWORD=%s\n' "$USER_NAME" "$TOKEN" > uv.env
docker build --secret id=uv-env,src=uv.env -t shop ./shop-service
```

## 2. Build the image

```bash
docker build -t shop ./shop-service
```

The first build compiles the service (Rust) and installs the Python packages, which takes a
few minutes; later builds reuse Docker's cache. This image is 460 MB. The build ends with
`mage-service validate`, which checks the exported files, so a broken export fails here and
not in production.

## 3. Run a pipeline once

For a cron job, a Kubernetes Job or a CI step, run one pipeline and exit:

```bash
docker run --rm shop run load_orders --var rows=500
```

```text
COMPLETED load_orders  run 01a12938-bd84-7076-8c99-b0a2a292aa72  756 ms
  ok    generate_orders     751 ms
  ok    clean_orders          4 ms
```

The two blocks ran as one chain in one Python process. The first block's time includes
starting that process.

The exit code is 0 when every block completes and 1 otherwise. `--var` sets the run's
variables, as runtime variables do in MageML (`kwargs['rows']` in the block).

## 4. Serve it

```bash
export TOKEN=$(openssl rand -hex 32)   # keep it: every API call needs it
docker run -d --name shop -p 127.0.0.1:8080:8080 \
  -e MAGE_SERVICE_TOKEN="$TOKEN" \
  -v shop-data:/var/lib/mage-service \
  shop
```

Or `docker compose up --build` in the folder, which does the same with `compose.yaml`.

- `MAGE_SERVICE_TOKEN` protects the API. The service does not start without it when other
  hosts can reach it; `compose.yaml` reads it from `.env` or the shell.
- The volume keeps the run history and logs across restarts.
- Time triggers do not run until you add `-e MAGE_SERVICE_SCHEDULES=on`, so a service built
  next to a running MageML does not run the same schedule twice.

## 5. Start runs through the API

```bash
curl -X POST -H "Authorization: Bearer $TOKEN" -H 'Content-Type: application/json' \
  "http://localhost:8080/v1/pipelines/load_orders/runs?wait=60" \
  -d '{"variables": {"rows": 50000}}'
```

With `?wait=60` the call returns when the run ends (or after 60 seconds) with the status of
the run and of each block. A failing run says which block failed and why:

```json
{
  "status": "failed",
  "blocks": [
    {"block": "generate_orders", "status": "failed", "error": "1 of 1 tests failed: test_output"},
    {"block": "clean_orders", "status": "upstream_failed", "error": "Upstream block generate_orders failed."}
  ]
}
```

Other calls: `GET /v1/runs` lists runs, `GET /v1/runs/{id}/logs` returns everything the
blocks printed, `POST /v1/runs/{id}/cancel` cancels. See the
[API reference](pipeline-services.md#3-call-it).

## 6. Watch it from the terminal

The image includes `mage-console`, a terminal dashboard. Open it inside the container:

```bash
docker exec -it shop mage-console
```

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="../../docs/images/services/console.dark.svg">
  <img src="../../docs/images/services/console.light.svg" alt="mage-console showing the shop service: two pipelines, run counters, run duration and throughput charts, recent runs and the last failure" />
</picture>

It is read-only unless you start it with `--allow-control`, which lets you pause a pipeline
or change how many of its runs go at once. See [Service console](service-console.md).

## One service or several

A group of pipelines in one service shares one image, one API, one run history and one
limit on runs at once (`MAGE_SERVICE_MAX_RUNS`, 8 by default); each pipeline keeps its own
concurrency setting from MageML. Put pipelines together when they share code, data and
release schedule. Export them as separate services when they need to scale apart, read
different secrets, or ship at different times.

## Streaming pipelines

A streaming pipeline exports the same way; the service runs it from its start, with no
trigger. [Stream services](stream-services.md) lists the sources and sinks a
service runs, what each one guarantees, the messages blocks get, throughput, and every
connector's settings.

## Data integration pipelines

From 0.7.0 a data integration pipeline exports too. The service copies each stream its
catalog selects into the destination, one stream after another, and records each stream as
a step of the run:

```text
COMPLETED pg_copy  run 01a2488d-d321-732e-84d6-faca290195a2  100 ms
  ok    orders      99 ms
```

- **The engine runs the connectors.** The service runs the source and the destination as
  the engine's own Rust connectors (`mage-service singer`), the same that MageML runs, so
  the image needs no Python for them.
- **Or their Python programs.** Write `singer_runtime: python` in a source's or
  destination's config to run MageML's earlier Python program instead. A connector the
  engine does not have, such as the Snowflake destination, runs as its Python program
  without the setting. Only then does the image carry Python and the connector's
  libraries; the export lists which connector runs where:

  ```text
  pg_copy: data integration, postgresql (engine) to postgresql (engine), 1 stream(s): orders
  ```

  `singer_runtime: engine` refuses the export when the engine has no such connector.
  `MAGE_SINGER_RUNTIME=python` on the server running MageML does not reach the export: a
  service runs what its blocks' files say, so write the setting in the block.
- **Secrets stay in the environment.** Settings read with `env_var()` or
  `mage_secret_var()` are filled in from the service's environment; a password written in
  the block's file is refused, as for stream connectors. The source and destination get
  their settings in a file of the run only the service's user can read, removed when the
  stream ends, never on their command line.
- **State.** Each stream keeps the destination's state in the service's data folder
  (`integration/<pipeline>/<stream>-<8 hex digits of the stream id's hash>`, so ids such
  as `a.b` and `a_b` keep apart), and an INCREMENTAL or LOG_BASED stream's next run reads
  from where the last one ended. Keep the data folder on a volume.
- **One run at a time**, so two runs never read the same bookmark. A FULL_TABLE stream's
  table is emptied first when the destination has `truncate_before_full_table_sync`.
- **Transformers.** Python transformer blocks between the source and the destination run
  in the service's Python worker, on each stream's records in turn, with the same code
  MageML's server runs them with: up to `records_per_call` records a call as a DataFrame
  (10,000 by default), the stream's schema following the columns they return. The image
  then carries Python, pandas and MageML's transformer runner. Transformers in other
  languages, and ones with conditions, are refused by name.

The tutorial [Copy a table in a service](../guides/integration-service.md) exports one and runs it.

## Update the service

After you change the pipelines in MageML, export again over the same folder and rebuild:

```bash
mage export service shop load_orders daily_summary --out ./shop-service --name shop
docker build -t shop ./shop-service
```

The new export replaces the exported files and keeps yours: `.env` and other `.env.*`
files (except `.env.example`, which is regenerated) and a `data/` folder. `--force` is
needed only to export into a folder that holds something other than an earlier export.

## Next steps

- [Deploy](pipeline-services.md#deploy) to Kubernetes, IBM Cloud Code Engine or
  any container platform with the files in `deploy/`.
- [Secrets](pipeline-services.md#configuration-and-secrets) from files, IBM Cloud
  Secrets Manager or AWS.
- [Models](pipeline-services.md#models) from MLflow, embedded in the image.
- [IBM Cloud](../integrations/ibm-cloud.md): Code Engine, Event Streams, COS and Secrets Manager.
