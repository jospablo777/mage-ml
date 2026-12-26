# MLflow tracking server

Checked against MLflow 3.19.0, the version MageML pins (`mage-ml[mlflow]`, `mlflow-skinny`).
Every endpoint of that server: [mlflow-endpoints.md](mlflow-endpoints.md).

## Which client

| Block language | Use |
| --- | --- |
| Python | The `mlflow` client. MageML tags each run a block starts with the MageML run (`mage.pipeline_uuid`, `mage.pipeline_run_id`, `mage.block_uuid`, `mage.block_run_id`, `mage.execution_partition`, `mage.code_digest`) and lists the runs on the block run |
| R, Rust, a service without MLflow | The REST API below |

Set `MLFLOW_TRACKING_URI` for every run (`http://mlflow:5000`); without it the Python client
writes to a local `mlruns` folder that nobody sees. Authentication:
`MLFLOW_TRACKING_USERNAME` and `MLFLOW_TRACKING_PASSWORD` (basic) or `MLFLOW_TRACKING_TOKEN`
(bearer), from secrets.

## Log a run over REST

```python
import json
import os
import time

import requests

ROOT = os.environ['MLFLOW_TRACKING_URI'].rstrip('/')
API = f'{ROOT}/api/2.0/mlflow'


def experiment_id(name):
    """The experiment's id, created on first use."""
    found = requests.get(f'{API}/experiments/get-by-name',
                         params={'experiment_name': name}, timeout=30)
    if found.status_code == 404:
        created = requests.post(f'{API}/experiments/create', json={'name': name}, timeout=30)
        created.raise_for_status()
        return created.json()['experiment_id']
    found.raise_for_status()
    return found.json()['experiment']['experiment_id']


@data_exporter
def log_scores(scores, **kwargs):
    """One MLflow run per pipeline run: its metrics, parameters and a JSON artifact."""
    now = int(time.time() * 1000)
    run = requests.post(f'{API}/runs/create', json={
        'experiment_id': experiment_id('churn-scoring'),
        'run_name': f"scoring-{kwargs['day']}",
        'start_time': now,
        'tags': [{'key': 'mage.pipeline_uuid', 'value': kwargs['pipeline_uuid']}],
    }, timeout=30)
    run.raise_for_status()
    info = run.json()['run']['info']

    requests.post(f'{API}/runs/log-batch', json={
        'run_id': info['run_id'],
        'params': [{'key': 'day', 'value': kwargs['day']}],
        'metrics': [
            {'key': 'rows', 'value': len(scores), 'timestamp': now, 'step': 0},
            {'key': 'mean_score', 'value': float(scores['score'].mean()),
             'timestamp': now, 'step': 0},
        ],
    }, timeout=30).raise_for_status()

    # artifact_uri is mlflow-artifacts:/<experiment>/<run>/artifacts with proxied artifacts.
    root = info['artifact_uri'].removeprefix('mlflow-artifacts:/')
    summary = json.dumps({'rows': len(scores)}).encode()
    requests.put(f'{ROOT}/api/2.0/mlflow-artifacts/artifacts/{root}/summary.json',
                 data=summary, timeout=60).raise_for_status()

    requests.post(f'{API}/runs/update', json={
        'run_id': info['run_id'], 'status': 'FINISHED', 'end_time': int(time.time() * 1000),
    }, timeout=30).raise_for_status()
```

- `log-batch` takes at most 100 params, 1,000 metrics and 100 tags per call; split bigger
  batches. A param can't change once logged (`INVALID_PARAMETER_VALUE`); metrics take a
  new value per `step`.
- A run left `RUNNING` (the block failed between create and update) stays running in the
  UI; update it to `FAILED` in the block's error path or a callback block.
- Artifacts over REST need the server started with `--serve-artifacts` (the default since
  MLflow 2); otherwise the client writes to the artifact store directly.

## Find runs and models

```python
best = requests.post(f'{API}/runs/search', json={
    'experiment_ids': [experiment_id('churn-training')],
    'filter': "metrics.auc > 0.8 and params.features = 'v3' and attributes.status = 'FINISHED'",
    'order_by': ['metrics.auc DESC'],
    'max_results': 1,
}, timeout=30).json()['runs'][0]
```

- Filters quote strings with single quotes; names with dots or dashes in backticks
  (`` metrics.`val-auc` ``). `next_page_token` pages through more than `max_results`.
- `GET metrics/get-history?run_id=...&metric_key=...` returns every step of a metric.

## Model registry

| Step | Call |
| --- | --- |
| Name a model once | `POST registered-models/create` `{"name": "churn"}`; 400 `RESOURCE_ALREADY_EXISTS` when it exists |
| Register a version | `POST model-versions/create` `{"name": "churn", "source": "runs:/<run>/model", "run_id": "<run>"}` |
| Point an alias at it | `POST registered-models/alias` `{"name": "churn", "alias": "champion", "version": "3"}` |
| Read the alias | `GET registered-models/alias?name=churn&alias=champion` |
| Where its files are | `GET model-versions/get-download-uri?name=churn&version=3` |

Score with the alias (`models:/churn@champion`), not a version number: promoting a model is
then one alias call, and the scoring pipeline doesn't change. Stages (`Staging`,
`Production`) are deprecated in favor of aliases.

## Start a MageML pipeline when a model is registered

MLflow webhooks call a URL on registry events; a MageML API trigger is such a URL. Checked
end to end: registering a version started the pipeline, and its block received MLflow's
event as keyword arguments.

```python
requests.post(f'{API}/webhooks', json={
    'name': 'score-new-churn-models',
    'url': f'https://mage.example.com/api/pipeline_schedules/{trigger_id}/pipeline_runs/{token}',
    'events': [{'entity': 'MODEL_VERSION', 'action': 'CREATED'}],
    'secret': get_secret_value('mlflow_webhook_secret'),
}, timeout=30).raise_for_status()
```

In the triggered pipeline's blocks: `kwargs['entity']` (`model_version`), `kwargs['action']`
(`created`) and `kwargs['data']` with `name`, `version`, `source`, `run_id`, `tags` and
`description`. Other events: `REGISTERED_MODEL` `CREATED`, `MODEL_VERSION_TAG` `SET` or `DELETED`,
`MODEL_VERSION_ALIAS` `CREATED` or `DELETED` (promoting a model by alias), and the same for
prompts.

- **Entities and actions are upper case** (`MODEL_VERSION`, `CREATED`); lower case makes
  MLflow 3.19 answer 500.
- **Only `https` URLs and public addresses by default.** For a MageML server on a private
  network or plain `http`, set `MLFLOW_WEBHOOK_ALLOW_PRIVATE_IPS=true` and
  `MLFLOW_WEBHOOK_ALLOWED_SCHEMES=http,https` on the MLflow server.
- **Set `MLFLOW_WEBHOOK_SECRET_ENCRYPTION_KEY` on the server** (a Fernet key:
  `python -c "from cryptography.fernet import Fernet; print(Fernet.generate_key().decode())"`,
  kept in a secret store), the same for every worker and every restart. Without it each
  server process makes its own key for webhook secrets: with two workers, listing webhooks
  answered 500 about every third call, and registered versions started no pipeline, with
  nothing in the log. With the key, every event arrived.
- **The trigger's token is in the URL**, which MLflow stores and repeats in error messages;
  anyone who can list webhooks can start the pipeline. Limit who can read webhooks.
- `POST webhooks/<id>/test` sends an example event and returns the answer: use it after
  creating the webhook.
- Delivery is retried 3 times (`MLFLOW_WEBHOOK_REQUEST_MAX_RETRIES`) with a 30 s timeout;
  an event lost after that is lost. A scheduled pipeline that compares the alias with the
  last scored version catches what a webhook missed.

## Quirks of MLflow 3.19.0

Found by calling every endpoint (`integration_tests/mlflow/test_mlflow_endpoints.py`):

| Call | Answer |
| --- | --- |
| `POST /api/2.0/mlflow/traces` with a missing field | 500 `invalid literal for int()`, not 400 |
| `GET` or `POST /graphql` without a query | 500 HTML page |
| `POST webhooks` with lower-case `entity` or `action` | 500 |
| `/get-artifact`, `/model-versions/get-artifact` without `path` | 400 HTML page, not JSON |
| `GET get-online-trace-details`, `GET unified-traces` | Empty 404 (Databricks only) |
| `POST /api/2.0mlflow/experiments/search-datasets` | Registered without the `/`, as a not-implemented stub; the UI's `/ajax-api/2.0/mlflow/experiments/search-datasets` works. Evaluation datasets: `POST /api/3.0/mlflow/datasets/search` |
| `workspaces` routes | 400 `FEATURE_DISABLED` unless the server enables workspaces (503 before 3.19) |
| `GET mlflow-artifacts/presigned/...` | 501 unless the artifact store is in a cloud |
