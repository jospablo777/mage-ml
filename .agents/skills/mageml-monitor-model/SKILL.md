---
name: mageml-monitor-model
description: Watches a released model's inputs, scores and performance with drift checks, metrics and NannyML. Use when a model is in production, scores look off, or labels arrive later than predictions.
---

# Watch a model after release

A monitor on the scoring block's output compares each run with a baseline: how inputs and
scores drifted, and, when labels exist, how the model performs. Guide:
[monitoring](https://github.com/jospablo777/mage-ml/blob/main/docs-md/guides/pipelines/monitoring.md).

## Inputs and scores drift

```yaml
# monitors/churn_scores.yaml
pipeline: score_customers
block: score_customers
columns: [tenure_months, monthly_spend, support_tickets, churn_score]
baseline: previous           # or run:<pipeline run id>, the validation run
rolling: 7                   # the last 7 runs together as the baseline
drift:
  method: js                 # Jensen-Shannon (0 same, 0.69 disjoint); or psi
  warn: 0.1
  fail: 0.2
min_rows: 30                 # fewer rows hold the drift checks
segments:                    # the drift checks per segment too
  column: segment
  top: 10                    # its 10 most frequent values
```

- **Baseline from the evaluation run** (`run:<id>`) compares with what the model was
  checked on; `previous` or `rolling` catches sudden changes.
- **Watch the score itself**: a shifted score distribution is the earliest sign, before
  labels exist.
- PSI defaults are 0.1 warn and 0.25 fail.

## Performance, when labels arrive

```yaml
performance:
  task: classification
  target: churned
  prediction: predicted
  score: churn_score
  metrics: [roc_auc, f1]
  min: {roc_auc: 0.70}
  max_drop: {roc_auc: 0.03}  # at most 0.03 worse than the baseline
```

Labels usually come later than scores: watch a pipeline that joins scores with the labels
of their period, not the scoring pipeline itself. Metrics are computed over every labeled
row, as scikit-learn defines them.

## Without labels: NannyML; reports: Evidently

| Engine | What it adds | Settings |
| --- | --- | --- |
| NannyML | Performance estimated without labels (CBPE for classification, DLE for regression), feature drift, multivariate drift | `nannyml: {problem_type, timestamp, y_pred, y_pred_proba, y_true, metrics, features}` |
| Evidently | Presets (data drift, summaries, classification, regression) with HTML reports on the run page | `evidently: {presets, columns, target, prediction}`; failures warn unless `severity: fail` |

They run in an environment MageML builds with uv (`evidently==0.7.23`, `nannyml==0.13.1` by
default), never in MageML's own; an engine that fails records `hold` and doesn't fail the
monitor.

## Act on it

- Alerts: the monitor notifies with the pipeline's channels (`mageml-monitor-and-alert`).
- Retrain: `on_fail.run_pipeline` (`mageml-retrain-on-drift`).
- Roll back: `mage release-rollback` (`mageml-release-model`).
- Live services expose `/metrics` for request rates and errors (`mageml-operate-service`).

## Gotchas

- **Evidently's default tests fail on improvements too** (bands in both directions).
- **Small runs drift by chance**: set `min_rows` to what the metric needs.
- **Drift in one segment** hides in the average; use `segments`.
