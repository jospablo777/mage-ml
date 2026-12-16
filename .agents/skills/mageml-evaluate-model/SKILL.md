---
name: mageml-evaluate-model
description: Decides whether a model is good enough with metrics, intervals and release rules that gate its promotion. Use when choosing evaluation metrics, writing a release policy, comparing with the model in use, or a version was held.
---

# Decide if a model is good enough

A model is good enough when it beats a floor and doesn't fall behind the version in use,
on enough evaluation rows that the difference isn't noise. Write those as rules in a
release policy; MageML checks every new version against them.

## Log what the rules need

From the training run (`mageml-train-model`), with `mlflow.log_metrics`:

| Metric | Why |
| --- | --- |
| The main score (`auc`, `rmse`, `mape`) | The rule's subject |
| Its interval (`auc_lower`, `auc_upper`), by resampling the evaluation rows | A floor on the lower bound holds even on an unlucky sample |
| `eval_rows` | A score from 40 rows says little; set a minimum |
| A baseline's score (`baseline_auc`: last period's rate, a simple model) | A model that doesn't beat it isn't worth running |
| Scores per segment (`auc_new_customers`) | An average can hide a group the model fails |

## The release policy

```yaml
# releases/churn_model.yaml
alias: champion        # the alias consumers load: models:/churn_model@champion
approval: automatic    # manual (default): a person approves each passing version
rules:
  - metric: auc_lower
    min: 0.70          # the interval's lower bound clears the floor
  - metric: auc
    max_regression: 0.02   # at most 0.02 worse than the champion
  - metric: eval_rows
    min: 500
```

Every metric a rule names must be logged by the training run, or the version is held. For
a metric where lower is better (`log_loss`, `rmse`), add `higher_is_better: false` so
`max_regression` compares in the right direction.

Each version gets **pass** (every rule holds), **fail** (one doesn't) or **hold** (a metric
is missing, or the champion lacks it). The first version has no champion; its
`max_regression` rules pass.

```bash
mage release-status <project> churn_model --version 7    # the policy, the champion, the check
mage release-promote <project> churn_model 7             # check, then move the alias
mage release-rollback <project> churn_model              # the alias back to the previous champion
```

A triggered run checks each version it registers and logs the decision with each rule's
value; `approval: automatic` promotes a passing version at once. `mage run` doesn't check:
promote with `mage release-promote`. Guide:
[model releases](https://github.com/jospablo777/mage-ml/blob/main/docs-md/guides/pipelines/model-releases.md).

## Choose metrics

| Task | Main score | Also |
| --- | --- | --- |
| Ranking or binary decisions | AUC, average precision | Precision at the threshold you act on |
| Probabilities used as numbers | Log loss, Brier score | Calibration by decile |
| Regression | RMSE or MAE in the target's units | Error by segment |
| Forecasts | MAPE or sMAPE per series, MASE against a naive forecast | Error by horizon |

## Gotchas

- **Evaluate on rows after the training period**, never on a random sample of the same
  period (`mageml-train-model`).
- **`max_regression` compares with the champion's logged metric**, from its own evaluation
  window: compare versions on the same window when the data shifts a lot (log the window).
- **A held version is not a failed one**: it lacks a metric. Log every metric the rules
  name, every run.
- **Manual approval** waits on the run's page or `mage release-promote`; nothing promotes it
  by itself.
