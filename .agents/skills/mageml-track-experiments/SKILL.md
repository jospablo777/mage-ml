---
name: mageml-track-experiments
description: Tracks and compares training runs with MLflow, linked by MageML to the pipeline runs that made them. Use when comparing models or runs, finding what code or data trained a model, or a run's metrics changed.
---

# Track and compare experiments

Use MLflow in blocks as usual (`mageml-train-model`): MageML tags each MLflow run a block
starts with the MageML run, records the MLflow runs on the block run, and compares two
runs' metrics. The address goes in the project's
`metadata.yaml` (`mlflow: tracking_uri:`), read by blocks, workers, the CLI and the server;
`MLFLOW_TRACKING_URI` wins over it. Guide:
[experiments](https://github.com/jospablo777/mage-ml/blob/main/docs-md/guides/pipelines/experiments.md).

## Use another skill when

| The task | Skill |
| --- | --- |
| Write the training pipeline | `mageml-train-model` |
| Decide whether a version is good enough | `mageml-evaluate-model` |
| Promote or roll back a version | `mageml-release-model` |
| Every MLflow endpoint, from a block | `mageml-apis` (`references/mlflow.md`) |
| MLflow in a worker of its own | `mageml-python-workers` |

## What MageML adds to each MLflow run

| Tag | Value |
| --- | --- |
| `mage.project`, `mage.pipeline_uuid`, `mage.block_uuid` | Where it ran |
| `mage.pipeline_run_id`, `mage.block_run_id` | The triggered run (not under `mage run`) |
| `mage.cli_run_id` | A `mage run` invocation |
| `mage.execution_partition` | Where the run's outputs are stored |
| `mage.code_digest` | The code of the run's run record: every model from the same code shares it |

## Compare

| Question | Where |
| --- | --- |
| Which MLflow runs did this pipeline run make, with what metrics? | The run's page, **Run record**, **MLflow runs of** each block |
| What changed between two runs? | **Compare with run id** on the run page, or `mage run-diff <project> <pipeline> <run_a> <run_b>`: code, variables, data, and metrics that moved |
| Every model trained from this code | MLflow search: `tags."mage.code_digest" = '<digest>'` |
| The best run of an experiment | `runs/search` with a filter and `order_by` (`mageml-apis`, `references/mlflow.md`) |
| Reproduce a run | `mage reproduce` with the code it ran with (`mageml-debug-run`) |

## Log what makes runs comparable

- **Params**: the training window, feature set, seed, and every hyperparameter.
- **Metrics** on a fixed evaluation set, with their interval and row count
  (`mageml-evaluate-model`).
- **The data's identity**: `mlflow.log_input(mlflow.data.from_pandas(train, name=...,
  targets=...), context='training')` records the name, row count and a digest of the
  content with the run (`mlflow.data.from_polars` for Polars). The window and row counts as
  params too, so they show in comparisons.
- **One experiment per question** (`churn`, `churn-features-v3`), not one per run.

## Done when

| Claim | Evidence |
| --- | --- |
| Runs are linked | Each MLflow run has MageML's tags (`mage.pipeline_uuid`, `mage.block_uuid`, and `mage.pipeline_run_id` or `mage.cli_run_id`) |
| Runs can be compared | Every run logs the same parameter and metric names, the data's identity and the code version |
| The data is named | The run has a dataset input (`mlflow.log_input`), not only a path in a parameter |
| A result can be reproduced | From one MLflow run you can name the MageML run, its code and its variables (`mage reproduce`) |
| The tracking server is reachable where blocks run | A triggered run logs to it, not only a run from your shell |

## Gotchas

- **In MLflow 3 a model is not a run artifact**: `log_model(model, name='model')` stores it
  under the experiment's logged models, so `list_artifacts` on the run doesn't show it.
  Find it through the registered model or the run's logged models.

- **`mage run` runs aren't listed on run pages**: they carry `mage.cli_run_id`; find them in
  MLflow by tag.
- **Blocks in a pipeline environment** run in another process; their MLflow runs aren't
  tagged or recorded yet.
- **An unreachable tracking server** logs a warning and doesn't fail the block: check that
  runs arrive.
- **`MAGE_TRACK_EXPERIMENTS=0`** turns the linking off.
