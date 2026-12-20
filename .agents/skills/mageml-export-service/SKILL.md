---
name: mageml-export-service
description: Exports pipelines as a service (HTTP API, schedules, streams, syncs) that runs without the MageML server. Use when a pipeline must answer over HTTP, run in a container or Kubernetes, or run with the least latency and memory.
---

# Export a pipeline as a service

A service runs one or more pipelines on MageML's Rust engine, without the server, its
database or the editor: an HTTP API to start runs, schedules and after-run triggers, streams,
data integration syncs, run history and metrics, in one container image. It is the fastest
way to run a pipeline (3 million rows: 0.24 s in Rust or Polars, 0.68 s in pandas).

## Use another skill when

| The task | Skill |
| --- | --- |
| Deploy, watch, scale and roll back the service | `mageml-operate-service` |
| The pipelines inside it | `mageml-build-pipeline`, `mageml-stream-pipeline`, `mageml-data-integration` |
| A model the service scores with | `mageml-model-inference`, `mageml-roll-out-model` |
| Start pipelines over HTTP on the server instead | `mageml-triggers` |
| Airflow calls the service | `mageml-airflow` |
| Checks of the service in CI | `mageml-ci-cd` |

## Create, check, try

```bash
mage service new reports-svc --pipelines sales_report   # services/reports-svc/service.yaml
mage service check reports-svc                          # what would stop it; variables; packages
mage service run reports-svc                            # here, on port 6790, development positions
mage service call reports-svc --var region=us --var day=2026-12-01 --var top=3
```

```yaml
# services/reports-svc/service.yaml (in Git; secrets never go in this folder)
name: reports-svc
pipelines:
- sales_report
```

`service check` lists the blocks, the project files and the pinned Python packages the
service will hold, the environment variables it needs (marked secret when they look like
one), and anything that stops the export. `service call` runs a pipeline of the running
service and prints its result; `--env <env>` calls a deployed one instead. The editor's
**Services** page does the same, with the run flow of after-run triggers.

## What exports, and what stops it

| Exports | Stops the export, with the reason |
| --- | --- |
| Python, Rust, R and SQL blocks, conditionals, data contracts and monitors | Sensors and dynamic blocks |
| Streaming pipelines (`mageml-stream-pipeline`) | A password written in a file, for an image |
| Data integration pipelines (engine connectors, or their Python programs) | Integration transformers in other languages than Python |
| Python workers and pipeline environments | Pipelines with different pipeline environments in one service |
| Models from MLflow, embedded in the image | |

Only the files the blocks import are copied; Python packages are those the blocks import,
pinned to MageML's environment and locked with uv.

## Build and run the image

```bash
mage export service <project> --service reports-svc --out ./reports-svc
docker build -t reports ./reports-svc
docker run --rm reports run sales_report --var region=us --var day=2026-12-01   # once, exit code
export TOKEN=$(openssl rand -hex 32)
docker run -d -p 127.0.0.1:8080:8080 -e MAGE_SERVICE_TOKEN="$TOKEN" \
  -v reports-data:/var/lib/mage-service reports                                 # serve
```

- The folder is a Docker build context with `service.json` (the pipelines), the project files,
  `uv.lock`, `deploy/` (Kubernetes, Code Engine) and `.env.example`. Export again over the same
  folder after changing pipelines: `.env` and `data/` are kept.
- `MAGE_SERVICE_TOKEN` protects the API; a service reachable from other hosts won't start
  without it.
- Schedules run only with `MAGE_SERVICE_SCHEDULES=on`, so a service next to a running MageML
  doesn't run the same schedule twice.
- Keep `/var/lib/mage-service` on a volume: run history, logs, stream positions and sync
  state live there.

## Call it

```bash
curl -X POST -H "Authorization: Bearer $TOKEN" -H 'Content-Type: application/json' \
  "http://localhost:8080/v1/pipelines/sales_report/runs?wait=60" \
  -d '{"variables": {"region": "us", "day": "2026-12-01", "top": 3}}'
```

With `?wait=60` the call returns when the run ends, with each block's status and error. A
pipeline's declared variable types are checked first: a wrong value answers `400` with every
problem (`Variable region (choice): 'asia' is not one of eu, us.`) and starts no run. Other
calls: `GET /v1/runs`, `GET /v1/runs/{id}/logs`, `POST /v1/runs/{id}/cancel`, `GET
/v1/streams`, `/metrics`, `/healthz`. `idempotency_key` in the body makes a retried request
return the first run, unless that run failed or was cancelled (an instance stopped while it
ran): then it runs again, naming the first in `retry_of`.

Deploying, watching, scaling and rolling back: `mageml-operate-service`. Streams in a
service: `mageml-stream-pipeline`.

## Done when

| Claim | Evidence |
| --- | --- |
| Nothing would stop it | `mage service check <service>` reports no blocker, and lists the variables and packages it needs |
| It runs here | `mage service run <service>` starts, and `mage service call <service> --var ...` returns the run's result |
| The image builds and answers | The exported folder builds with Docker, and the container's `/healthz` answers |
| The API is protected | `MAGE_SERVICE_TOKEN` is set from a secret; a call without it is refused |
| Its state survives a restart | `/var/lib/mage-service` is on a volume |
| Schedules run once | `MAGE_SERVICE_SCHEDULES=on` only where the MageML server doesn't also schedule the same pipelines |

## Gotchas

- **One service shares one image, API, run history and run limit**
  (`MAGE_SERVICE_MAX_RUNS`, 8): group pipelines that ship together; split those that scale or
  ship apart, or read different secrets.
- **An engine older than MageML refuses newer exports** (`cannot run this service`): install
  the `mageml-engine` that comes with the MageML you export from.
- **`env_var()` values are read from the container's environment**, not from your shell at
  export time: give the container every variable `service check` lists.
- **A trigger database that can't be read stops the export** (an older schema, a connection
  refused): start the MageML server once to bring it up to date, fix the connection, or move
  the app's triggers into `triggers.yaml`. A project whose server never started has none.
- **A block that reads a file by a path computed at run time** isn't found by the import scan:
  `mage export service ... --include <path>` adds it.
