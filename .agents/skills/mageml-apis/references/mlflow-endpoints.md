# Every MLflow 3.19.0 server endpoint

From the server's own route tables (Flask and FastAPI) for the version MageML pins
(`mlflow-skinny` 3.19.0; the `mlflow` service of `integration_tests/compose.yaml`).
271 routes; each was called on that server by
`integration_tests/mlflow/test_mlflow_endpoints.py`. The UI's `/ajax-api/` copies of
the `/api/` routes are left out. Recipes for the ones pipelines use:
[mlflow.md](mlflow.md).

## Experiments (11)

| Method | Path |
| --- | --- |
| POST | `/api/2.0/mlflow/experiments/create` |
| POST | `/api/2.0/mlflow/experiments/delete` |
| POST | `/api/2.0/mlflow/experiments/delete-experiment-tag` |
| GET | `/api/2.0/mlflow/experiments/get` |
| GET | `/api/2.0/mlflow/experiments/get-by-name` |
| POST | `/api/2.0/mlflow/experiments/restore` |
| GET | `/api/2.0/mlflow/experiments/search` |
| POST | `/api/2.0/mlflow/experiments/search` |
| POST | `/api/2.0/mlflow/experiments/set-experiment-tag` |
| POST | `/api/2.0/mlflow/experiments/update` |
| POST | `/api/2.0mlflow/experiments/search-datasets` |

## Runs (16)

| Method | Path |
| --- | --- |
| GET | `/api/2.0/mlflow/metrics/get-history` |
| GET | `/api/2.0/mlflow/metrics/get-history-bulk-interval` |
| POST | `/api/2.0/mlflow/runs/create` |
| POST | `/api/2.0/mlflow/runs/delete` |
| POST | `/api/2.0/mlflow/runs/delete-tag` |
| GET | `/api/2.0/mlflow/runs/get` |
| POST | `/api/2.0/mlflow/runs/log-batch` |
| POST | `/api/2.0/mlflow/runs/log-inputs` |
| POST | `/api/2.0/mlflow/runs/log-metric` |
| POST | `/api/2.0/mlflow/runs/log-model` |
| POST | `/api/2.0/mlflow/runs/log-parameter` |
| POST | `/api/2.0/mlflow/runs/outputs` |
| POST | `/api/2.0/mlflow/runs/restore` |
| POST | `/api/2.0/mlflow/runs/search` |
| POST | `/api/2.0/mlflow/runs/set-tag` |
| POST | `/api/2.0/mlflow/runs/update` |

## Artifacts (proxied) (11)

| Method | Path |
| --- | --- |
| GET | `/api/2.0/mlflow-artifacts/artifacts` |
| DELETE | `/api/2.0/mlflow-artifacts/artifacts/{artifact_path}` |
| GET | `/api/2.0/mlflow-artifacts/artifacts/{artifact_path}` |
| PUT | `/api/2.0/mlflow-artifacts/artifacts/{artifact_path}` |
| POST | `/api/2.0/mlflow-artifacts/mpu/abort/{artifact_path}` |
| POST | `/api/2.0/mlflow-artifacts/mpu/complete/{artifact_path}` |
| POST | `/api/2.0/mlflow-artifacts/mpu/create/{artifact_path}` |
| GET | `/api/2.0/mlflow-artifacts/presigned/{artifact_path}` |
| GET | `/api/2.0/mlflow/artifacts/list` |
| POST | `/api/2.0/mlflow/artifacts/presigned-download-url` |
| POST | `/api/2.0/mlflow/artifacts/presigned-upload-url` |

## Model registry (22)

| Method | Path |
| --- | --- |
| POST | `/api/2.0/mlflow/model-versions/create` |
| DELETE | `/api/2.0/mlflow/model-versions/delete` |
| DELETE | `/api/2.0/mlflow/model-versions/delete-tag` |
| GET | `/api/2.0/mlflow/model-versions/get` |
| GET | `/api/2.0/mlflow/model-versions/get-download-uri` |
| GET | `/api/2.0/mlflow/model-versions/search` |
| POST | `/api/2.0/mlflow/model-versions/set-tag` |
| POST | `/api/2.0/mlflow/model-versions/transition-stage` |
| PATCH | `/api/2.0/mlflow/model-versions/update` |
| DELETE | `/api/2.0/mlflow/registered-models/alias` |
| GET | `/api/2.0/mlflow/registered-models/alias` |
| POST | `/api/2.0/mlflow/registered-models/alias` |
| POST | `/api/2.0/mlflow/registered-models/create` |
| DELETE | `/api/2.0/mlflow/registered-models/delete` |
| DELETE | `/api/2.0/mlflow/registered-models/delete-tag` |
| GET | `/api/2.0/mlflow/registered-models/get` |
| GET | `/api/2.0/mlflow/registered-models/get-latest-versions` |
| POST | `/api/2.0/mlflow/registered-models/get-latest-versions` |
| POST | `/api/2.0/mlflow/registered-models/rename` |
| GET | `/api/2.0/mlflow/registered-models/search` |
| POST | `/api/2.0/mlflow/registered-models/set-tag` |
| PATCH | `/api/2.0/mlflow/registered-models/update` |

## Logged models (9)

| Method | Path |
| --- | --- |
| POST | `/api/2.0/mlflow/logged-models` |
| POST | `/api/2.0/mlflow/logged-models/search` |
| DELETE | `/api/2.0/mlflow/logged-models/{model_id}` |
| GET | `/api/2.0/mlflow/logged-models/{model_id}` |
| PATCH | `/api/2.0/mlflow/logged-models/{model_id}` |
| GET | `/api/2.0/mlflow/logged-models/{model_id}/artifacts/directories` |
| POST | `/api/2.0/mlflow/logged-models/{model_id}/params` |
| PATCH | `/api/2.0/mlflow/logged-models/{model_id}/tags` |
| DELETE | `/api/2.0/mlflow/logged-models/{model_id}/tags/{tag_key}` |

## Webhooks (6)

| Method | Path |
| --- | --- |
| GET | `/api/2.0/mlflow/webhooks` |
| POST | `/api/2.0/mlflow/webhooks` |
| DELETE | `/api/2.0/mlflow/webhooks/{webhook_id}` |
| GET | `/api/2.0/mlflow/webhooks/{webhook_id}` |
| PATCH | `/api/2.0/mlflow/webhooks/{webhook_id}` |
| POST | `/api/2.0/mlflow/webhooks/{webhook_id}/test` |

## Datasets (14)

| Method | Path |
| --- | --- |
| POST | `/api/3.0/mlflow/datasets/create` |
| GET | `/api/3.0/mlflow/datasets/search` |
| POST | `/api/3.0/mlflow/datasets/search` |
| DELETE | `/api/3.0/mlflow/datasets/{dataset_id}` |
| GET | `/api/3.0/mlflow/datasets/{dataset_id}` |
| POST | `/api/3.0/mlflow/datasets/{dataset_id}/add-experiments` |
| GET | `/api/3.0/mlflow/datasets/{dataset_id}/experiment-ids` |
| DELETE | `/api/3.0/mlflow/datasets/{dataset_id}/records` |
| GET | `/api/3.0/mlflow/datasets/{dataset_id}/records` |
| POST | `/api/3.0/mlflow/datasets/{dataset_id}/records` |
| POST | `/api/3.0/mlflow/datasets/{dataset_id}/remove-experiments` |
| DELETE | `/api/3.0/mlflow/datasets/{dataset_id}/tags` |
| PATCH | `/api/3.0/mlflow/datasets/{dataset_id}/tags` |
| DELETE | `/api/3.0/mlflow/datasets/{dataset_id}/tags/{key}` |

## Traces (26)

| Method | Path |
| --- | --- |
| GET | `/api/2.0/mlflow/get-online-trace-details` |
| GET | `/api/2.0/mlflow/traces` |
| POST | `/api/2.0/mlflow/traces` |
| POST | `/api/2.0/mlflow/traces/delete-traces` |
| POST | `/api/2.0/mlflow/traces/link-prompts` |
| POST | `/api/2.0/mlflow/traces/link-to-run` |
| PATCH | `/api/2.0/mlflow/traces/{request_id}` |
| GET | `/api/2.0/mlflow/traces/{request_id}/info` |
| DELETE | `/api/2.0/mlflow/traces/{request_id}/tags` |
| PATCH | `/api/2.0/mlflow/traces/{request_id}/tags` |
| GET | `/api/2.0/mlflow/unified-traces` |
| POST | `/api/3.0/mlflow/traces` |
| GET | `/api/3.0/mlflow/traces/batchGet` |
| POST | `/api/3.0/mlflow/traces/batchGetInfos` |
| POST | `/api/3.0/mlflow/traces/calculate-filter-correlation` |
| POST | `/api/3.0/mlflow/traces/delete-traces` |
| GET | `/api/3.0/mlflow/traces/get` |
| POST | `/api/3.0/mlflow/traces/metrics` |
| POST | `/api/3.0/mlflow/traces/search` |
| GET | `/api/3.0/mlflow/traces/{trace_id}` |
| POST | `/api/3.0/mlflow/traces/{trace_id}/assessments` |
| DELETE | `/api/3.0/mlflow/traces/{trace_id}/assessments/{assessment_id}` |
| GET | `/api/3.0/mlflow/traces/{trace_id}/assessments/{assessment_id}` |
| PATCH | `/api/3.0/mlflow/traces/{trace_id}/assessments/{assessment_id}` |
| DELETE | `/api/3.0/mlflow/traces/{trace_id}/tags` |
| PATCH | `/api/3.0/mlflow/traces/{trace_id}/tags` |

## GenAI evaluation (39)

| Method | Path |
| --- | --- |
| POST | `/api/3.0/mlflow/issues` |
| POST | `/api/3.0/mlflow/issues/detect` |
| GET | `/api/3.0/mlflow/issues/detection-runs/{run_id}` |
| POST | `/api/3.0/mlflow/issues/detection-runs/{run_id}/cancel` |
| POST | `/api/3.0/mlflow/issues/merge-webhook` |
| POST | `/api/3.0/mlflow/issues/search` |
| GET | `/api/3.0/mlflow/issues/{issue_id}` |
| PATCH | `/api/3.0/mlflow/issues/{issue_id}` |
| POST | `/api/3.0/mlflow/label-schemas/create` |
| DELETE | `/api/3.0/mlflow/label-schemas/delete` |
| GET | `/api/3.0/mlflow/label-schemas/get` |
| GET | `/api/3.0/mlflow/label-schemas/get-by-name` |
| GET | `/api/3.0/mlflow/label-schemas/list` |
| PATCH | `/api/3.0/mlflow/label-schemas/update` |
| POST | `/api/3.0/mlflow/prompt-optimization/jobs` |
| GET | `/api/3.0/mlflow/prompt-optimization/jobs/search` |
| POST | `/api/3.0/mlflow/prompt-optimization/jobs/search` |
| DELETE | `/api/3.0/mlflow/prompt-optimization/jobs/{job_id}` |
| GET | `/api/3.0/mlflow/prompt-optimization/jobs/{job_id}` |
| POST | `/api/3.0/mlflow/prompt-optimization/jobs/{job_id}/cancel` |
| POST | `/api/3.0/mlflow/review-queues/create` |
| POST | `/api/3.0/mlflow/review-queues/delete` |
| GET | `/api/3.0/mlflow/review-queues/get` |
| GET | `/api/3.0/mlflow/review-queues/get-by-name` |
| POST | `/api/3.0/mlflow/review-queues/get-or-create-user` |
| POST | `/api/3.0/mlflow/review-queues/items/add` |
| GET | `/api/3.0/mlflow/review-queues/items/list` |
| POST | `/api/3.0/mlflow/review-queues/items/remove` |
| POST | `/api/3.0/mlflow/review-queues/items/set-status` |
| GET | `/api/3.0/mlflow/review-queues/list` |
| POST | `/api/3.0/mlflow/review-queues/update` |
| DELETE | `/api/3.0/mlflow/scorers/delete` |
| GET | `/api/3.0/mlflow/scorers/get` |
| GET | `/api/3.0/mlflow/scorers/list` |
| PUT | `/api/3.0/mlflow/scorers/online-config` |
| GET | `/api/3.0/mlflow/scorers/online-configs` |
| POST | `/api/3.0/mlflow/scorers/register` |
| POST | `/api/3.0/mlflow/scorers/update-tags` |
| GET | `/api/3.0/mlflow/scorers/versions` |

## MCP servers (23)

| Method | Path |
| --- | --- |
| GET | `/api/3.0/mlflow/mcp-servers` |
| POST | `/api/3.0/mlflow/mcp-servers` |
| GET | `/api/3.0/mlflow/mcp-servers/endpoints` |
| DELETE | `/api/3.0/mlflow/mcp-servers/{name}` |
| GET | `/api/3.0/mlflow/mcp-servers/{name}` |
| PATCH | `/api/3.0/mlflow/mcp-servers/{name}` |
| POST | `/api/3.0/mlflow/mcp-servers/{name}/aliases` |
| DELETE | `/api/3.0/mlflow/mcp-servers/{name}/aliases/{alias}` |
| GET | `/api/3.0/mlflow/mcp-servers/{name}/aliases/{alias}` |
| GET | `/api/3.0/mlflow/mcp-servers/{name}/endpoints` |
| POST | `/api/3.0/mlflow/mcp-servers/{name}/endpoints` |
| DELETE | `/api/3.0/mlflow/mcp-servers/{name}/endpoints/{endpoint_id}` |
| GET | `/api/3.0/mlflow/mcp-servers/{name}/endpoints/{endpoint_id}` |
| PATCH | `/api/3.0/mlflow/mcp-servers/{name}/endpoints/{endpoint_id}` |
| POST | `/api/3.0/mlflow/mcp-servers/{name}/tags` |
| DELETE | `/api/3.0/mlflow/mcp-servers/{name}/tags/{key}` |
| GET | `/api/3.0/mlflow/mcp-servers/{name}/versions` |
| POST | `/api/3.0/mlflow/mcp-servers/{name}/versions` |
| DELETE | `/api/3.0/mlflow/mcp-servers/{name}/versions/{version}` |
| GET | `/api/3.0/mlflow/mcp-servers/{name}/versions/{version}` |
| PATCH | `/api/3.0/mlflow/mcp-servers/{name}/versions/{version}` |
| POST | `/api/3.0/mlflow/mcp-servers/{name}/versions/{version}/tags` |
| DELETE | `/api/3.0/mlflow/mcp-servers/{name}/versions/{version}/tags/{key}` |

## Skills registry (33)

| Method | Path |
| --- | --- |
| GET | `/api/3.0/mlflow/skills` |
| POST | `/api/3.0/mlflow/skills` |
| DELETE | `/api/3.0/mlflow/skills/@{organization}/{name}` |
| GET | `/api/3.0/mlflow/skills/@{organization}/{name}` |
| PATCH | `/api/3.0/mlflow/skills/@{organization}/{name}` |
| POST | `/api/3.0/mlflow/skills/@{organization}/{name}/aliases` |
| DELETE | `/api/3.0/mlflow/skills/@{organization}/{name}/aliases/{alias}` |
| GET | `/api/3.0/mlflow/skills/@{organization}/{name}/aliases/{alias}` |
| POST | `/api/3.0/mlflow/skills/@{organization}/{name}/tags` |
| DELETE | `/api/3.0/mlflow/skills/@{organization}/{name}/tags/{key}` |
| GET | `/api/3.0/mlflow/skills/@{organization}/{name}/versions` |
| POST | `/api/3.0/mlflow/skills/@{organization}/{name}/versions` |
| DELETE | `/api/3.0/mlflow/skills/@{organization}/{name}/versions/{version}` |
| GET | `/api/3.0/mlflow/skills/@{organization}/{name}/versions/{version}` |
| PATCH | `/api/3.0/mlflow/skills/@{organization}/{name}/versions/{version}` |
| POST | `/api/3.0/mlflow/skills/@{organization}/{name}/versions/{version}/tags` |
| DELETE | `/api/3.0/mlflow/skills/@{organization}/{name}/versions/{version}/tags/{key}` |
| POST | `/api/3.0/mlflow/skills/bulk-register` |
| DELETE | `/api/3.0/mlflow/skills/{name}` |
| GET | `/api/3.0/mlflow/skills/{name}` |
| PATCH | `/api/3.0/mlflow/skills/{name}` |
| POST | `/api/3.0/mlflow/skills/{name}/aliases` |
| DELETE | `/api/3.0/mlflow/skills/{name}/aliases/{alias}` |
| GET | `/api/3.0/mlflow/skills/{name}/aliases/{alias}` |
| POST | `/api/3.0/mlflow/skills/{name}/tags` |
| DELETE | `/api/3.0/mlflow/skills/{name}/tags/{key}` |
| GET | `/api/3.0/mlflow/skills/{name}/versions` |
| POST | `/api/3.0/mlflow/skills/{name}/versions` |
| DELETE | `/api/3.0/mlflow/skills/{name}/versions/{version}` |
| GET | `/api/3.0/mlflow/skills/{name}/versions/{version}` |
| PATCH | `/api/3.0/mlflow/skills/{name}/versions/{version}` |
| POST | `/api/3.0/mlflow/skills/{name}/versions/{version}/tags` |
| DELETE | `/api/3.0/mlflow/skills/{name}/versions/{version}/tags/{key}` |

## Workspaces (5)

| Method | Path |
| --- | --- |
| GET | `/api/3.0/mlflow/workspaces` |
| POST | `/api/3.0/mlflow/workspaces` |
| DELETE | `/api/3.0/mlflow/workspaces/{workspace_name}` |
| GET | `/api/3.0/mlflow/workspaces/{workspace_name}` |
| PATCH | `/api/3.0/mlflow/workspaces/{workspace_name}` |

## LLM gateway (48)

Routes under `/gateway/` and `/api/{2.0,3.0}/mlflow/gateway/` that proxy chat,
completion and embedding calls to LLM providers through gateway endpoints.
Pipelines do not use them, so they are not listed one by one; the test calls
each of them, taken from the installed MLflow's route table.

## Server (8)

| Method | Path |
| --- | --- |
| GET | `/api/3.0/mlflow/server-info` |
| GET | `/get-artifact` |
| GET | `/graphql` |
| POST | `/graphql` |
| GET | `/health` |
| GET | `/model-versions/get-artifact` |
| POST | `/v1/traces` |
| GET | `/version` |
