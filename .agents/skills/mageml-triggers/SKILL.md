---
name: mageml-triggers
description: Schedules and starts pipelines with schedule, API and after-run triggers. Use when scheduling a pipeline, starting it from another system or pipeline, passing run variables, or finding why a trigger didn't run.
---

# Trigger MageML pipelines

A trigger starts runs of one pipeline. The server's scheduler (`mage start`) executes them;
without a running server, triggered runs stay `initial`.

| Type (`schedule_type`) | Starts a run | Use for |
| --- | --- | --- |
| `time` | On a schedule: `@hourly`, `@daily`, `@weekly`, `@monthly`, `@once`, `@always_on`, or cron (`0 6 * * *`) | Regular batch loads |
| `api` | On a `POST` to its URL, with variables in the body | Another system says when |
| `after_run` | When another pipeline's run ends (`completed`, `failed` or `any`) | Chaining pipelines |

`event` triggers are deprecated; don't create new ones.

## Use another skill when

| The task | Skill |
| --- | --- |
| Rerun past dates, or one period per run | `mageml-backfills-and-partitions` |
| Wait for a file or a table, branch, or fan out inside a pipeline | `mageml-control-flow` |
| Declare and type the variables a run takes | `mageml-variables` |
| Retries, timeouts and how many runs at once | `mageml-configure-pipeline` |
| Alert when a run fails or is late | `mageml-monitor-and-alert` |
| Start runs from Airflow | `mageml-airflow` |
| Run on a schedule without the server | `mageml-export-service` |
| The scheduler itself doesn't start runs | `mageml-troubleshoot` |

## Keep triggers in code

`pipelines/<pipeline>/triggers.yaml` is the source of truth; the scheduler syncs it into the
database:

```yaml
triggers:
- name: nightly
  schedule_type: time
  schedule_interval: "0 2 * * *"     # cron, in UTC
  start_time: 2026-01-01
  status: active
  sla: 3600                          # seconds; a run still going after it alerts
  variables:
    region: eu
  settings:
    skip_if_previous_running: true
  envs: [prod]                       # only instances with ENV=prod sync it
- name: on_request
  schedule_type: api
  status: active
- name: after_orders
  schedule_type: after_run
  status: active
  settings:
    after_pipeline: load_orders
    after_status: completed
```

Or from the command line (written to the database; `--status` is `inactive` by default):

```bash
mage triggers create <project> <pipeline> --name nightly --schedule "0 2 * * *" --status active
mage triggers list <project>
mage triggers show <project> nightly --pipeline <pipeline>
mage triggers on <project> nightly
```

## Type and check run variables

Declare the variables runs take, so a wrong or missing value is refused before any block
runs, with every problem named:

```yaml
# pipelines/<pipeline>/metadata.yaml
variables: {top: 10}            # defaults
variable_types:
  region: {type: choice, values: [eu, us], required: true}
  day: {type: date, required: true}
  top: {type: integer, min: 1, max: 50}
```

Types: `string` (with `pattern`), `integer`, `number`, `boolean`, `date`, `datetime`,
`choice`, `list`, `json`. A run's variables are the pipeline's defaults, then the trigger's,
then the run's own. A time trigger must carry every required variable. Always type the
variables an API trigger receives: they reach SQL blocks as text pasted into queries.

## API triggers

```bash
curl -X POST "http://<server>/api/pipeline_schedules/<trigger_id>/pipeline_runs/<token>" \
  -H 'Content-Type: application/json' -d '{"pipeline_run": {"variables": {"region": "eu"}}}'
```

The trigger's page shows its URL with the token; treat the token as a secret.
`mage openapi <project> <pipeline>` prints an OpenAPI description of the pipeline's API
triggers and their typed variables, for the calling team.

## Run one now and follow it

```bash
mage triggers run <project> <trigger> --pipeline <pipeline> --var day=2026-01-31
mage runs wait <project> <run_id>
```

## Done when

| Claim | Evidence |
| --- | --- |
| The trigger exists and is on | `mage triggers list <project>` shows it `active` with the next run's time, in UTC |
| It is in code | `pipelines/<pipeline>/triggers.yaml` holds it, and the file is committed |
| A triggered run works, not only `mage run` | `mage triggers run <project> <trigger> --pipeline <pipeline>` then `mage runs wait <project> <run_id>` exits 0 |
| Wrong variables are refused | A run started with a bad or missing required variable fails before any block runs, naming the variable |
| The scheduler will run it | `mage status <project>` shows the scheduler alive |

## Gotchas

- **Cron schedules run in UTC.** The project's local time zone setting only changes how
  dates show and how start dates are entered. Convert the wanted local time to UTC, and say
  so in the trigger's description.
- **Nothing runs without the server** (`mage start`), and `mage status <project>` shows
  whether its scheduler is alive and which host holds the project.
- **`mage triggers on` and `off` and the UI edit `triggers.yaml` in place**: the lines of
  that setting, with your comments and order kept. The scheduler only reads the file.
- **Removing a trigger from `triggers.yaml` doesn't delete it**: delete it in the UI (or turn
  it off with `mage triggers off`).
- **`create_initial_pipeline_run`** with a start time in the past starts a run at once; leave
  it off unless you want that.
- **Overlapping runs**: `skip_if_previous_running: true`, or `concurrency_config` on the
  pipeline (`mageml-configure-pipeline`).
- **Landing time** (`mage triggers create ... --landing-time`) finishes runs by the schedule's
  time instead of starting at it.
- Rerunning history is a backfill or partitions: `mageml-backfills-and-partitions`.
