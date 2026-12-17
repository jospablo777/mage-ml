---
name: mageml-airflow
description: Runs MageML pipelines from Apache Airflow with the mageml-airflow operators, on a service or a server. Use when Airflow orchestrates and MageML runs the pipelines, or when moving work between them.
---

# Airflow orchestrates, MageML runs

The `mageml-airflow` provider starts a pipeline through an API and waits for it. The
pipeline runs in a MageML service or server, with its own packages, never in Airflow's
Python, so Airflow and MageML upgrade apart. Install it in Airflow (3, or 2.10):

```bash
uv pip install mageml-airflow
```

| Operator | Runs the pipeline on | Connection type, default id |
| --- | --- | --- |
| `MageMLServiceRunOperator` | An exported service (`mageml-export-service`) | **MageML service**, `mageml_default`: the service URL, `MAGE_SERVICE_TOKEN` as password |
| `MageMLPipelineOperator` | A MageML server | **MageML server**, `mageml_server_default`: the server URL, an editor's email and password |

Prefer the service: it has no UI or scheduler to keep up, and it scales on its own.

## Use another skill when

| The task | Skill |
| --- | --- |
| Schedules inside MageML, without Airflow | `mageml-triggers` |
| Turn an Airflow DAG into a MageML pipeline | `mageml-convert-code` |
| The exported service an operator calls | `mageml-export-service`, `mageml-operate-service` |
| The server an operator calls | `mageml-run-server` |
| The run failed inside MageML | `mageml-debug-run` |
| Variables the DAG passes | `mageml-variables` |

## A DAG

```python
from airflow.sdk import DAG

from mageml_airflow.assets import mageml_asset
from mageml_airflow.operators import MageMLPipelineOperator, MageMLServiceRunOperator

with DAG('nightly_scores', schedule='@daily', catchup=False):
    load = MageMLPipelineOperator(
        task_id='load_orders',
        pipeline='orders_daily',
        variables={'day': '{{ ds }}'},
    )
    score = MageMLServiceRunOperator(
        task_id='score_orders',
        pipeline='score_orders',
        variables={'day': '{{ ds }}'},
        output_block='summary',            # this block's output becomes the task's XCom
        deferrable=True,                   # waits in the triggerer, holds no worker slot
        outlets=[mageml_asset('score_orders', 'summary')],
        retries=2,
    )
    load >> score
```

```bash
export AIRFLOW_CONN_MAGEML_DEFAULT='{"conn_type": "mageml_service", "host": "http://scores.internal:8080", "password": "..."}'
```

## What the operators guarantee

- **One run per task instance**: every try sends the same idempotency key, so a retry
  after a worker died finds the run still going; a retry after a failed run starts a new
  one. Blocks must still be safe to rerun (`mageml-robustness`).
- **Logs and errors**: the run's lines go to the task log; a failed run fails the task
  with the failing block and its error.
- **Cancel**: clearing or failing the task while it runs cancels the run.
- **Outputs**: `output_block` returns that block's output as JSON (a table as rows); past
  `output_max_bytes` (1 MB) the XCom holds a reference instead. Pass paths or ids, not
  tables, through XCom.
- **Server runs** go under the pipeline's API trigger named `Airflow`, made when missing,
  so they show apart from other runs on the server.
- **Assets**: `mageml_asset(pipeline, block)` in `outlets` records an asset event per
  successful run; DAGs scheduled on the asset run after it.

## Who schedules what

| Situation | Do |
| --- | --- |
| Airflow already schedules the company's jobs | Airflow DAGs call MageML; turn off MageML's own triggers for those pipelines (`mage triggers off`) |
| MageML pipelines depend on each other | MageML's after-run triggers (`mageml-triggers`); Airflow for the edges to other systems |
| Moving a DAG into MageML | `mageml-convert-code`: tasks become blocks, proved equal on the same input |

## Done when

| Claim | Evidence |
| --- | --- |
| A task runs the pipeline | The task succeeds, and `mage runs list <project> --pipeline <pipeline>` shows the run it started |
| A retry doesn't start a second run | A task retried while its run exists shows one run for that task instance |
| A failure fails the task | A pipeline made to fail turns the task red, with the run's log lines in the task log |
| One scheduler owns the pipeline | The pipeline has no active MageML schedule trigger when Airflow schedules it |
| The date is the intended one | The variable the DAG passes is the day the pipeline should process, checked on one run |

## Gotchas

- **Two schedulers, one pipeline**: a pipeline with an active MageML schedule and an
  Airflow DAG runs twice. Check with `mage triggers list <project>`.
- **`{{ ds }}` is Airflow's logical date**, not the run time: for a daily DAG it is the day
  before. Pass it as the variable the pipeline's partitions use (`mageml-variables`).
- **Don't install mage-ml into Airflow** to run pipelines inside its workers (the older
  `create_dags` way): the two share one Python and its package pins.
- **Timeouts on both sides**: Airflow's `execution_timeout` and the pipeline's own
  (`mageml-configure-pipeline`); keep Airflow's longer, or it cancels runs that would end.
