---
name: mageml-evaluate-model
description: Decides whether a model is good enough with metrics, intervals and release rules that gate its promotion. Use when choosing evaluation metrics, writing a release policy, comparing with the model in use, or a version was held.
---

# Decide if a model is good enough

A model is good enough when it beats a floor and doesn't fall behind the version in use,
on enough evaluation rows that the difference isn't noise. Write those as rules in a
release policy; MageML checks every new version against them.

## Use another skill when

| The task | Skill |
| --- | --- |
| Train the model and log its metrics | `mageml-train-model` |
| Promote or roll back after the decision | `mageml-release-model` |
| Compare many runs side by side | `mageml-track-experiments` |
| Watch the model after release | `mageml-monitor-model` |
| Try a challenger on live traffic step by step | `mageml-roll-out-model` |
| Rules on the data, not the model | `mageml-data-quality` |

## Log what the rules need

From the training run (`mageml-train-model`), with `mlflow.log_metrics`:

| Metric | Why |
| --- | --- |
| The main score (`auc`, `rmse`, `mape`) | The rule's subject |
| Its interval (`auc_lower`, `auc_upper`), by resampling the evaluation rows | A floor on the lower bound holds even on an unlucky sample |
| `eval_rows` | A score from 40 rows says little; set a minimum |
| A baseline's score (`baseline_auc`: last period's rate, a simple model) | A model that doesn't beat it isn't worth running |
| Scores per segment (`auc_new_customers`) | An average can hide a group the model fails |

A baseline costs one line in the training block and makes every other number readable:

| Task | Baselines to log |
| --- | --- |
| Classification | The most common class; one obvious signal used alone as the score |
| Regression | The training period's mean or median |
| Forecast | The last value, or the same period a season ago |
| Any | The rule or model in use today |

```python
# In the training block: one obvious signal, used alone as the score.
baseline_auc = roc_auc_score(test['churned'], test['support_tickets'])
mlflow.log_metric('baseline_auc', baseline_auc)
```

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

A run, triggered or `mage run` (since 0.9.4), checks each version it registers and logs the
decision with each rule's value; `approval: automatic` promotes a passing version at once,
`manual` waits for `mage release-promote`. Guide:
[model releases](https://github.com/jospablo777/mage-ml/blob/main/docs-md/guides/pipelines/model-releases.md).

## Choose metrics

| Task | Main score | Also |
| --- | --- | --- |
| Ranking or binary decisions | AUC, average precision | Precision at the threshold you act on |
| Probabilities used as numbers | Log loss, Brier score | Calibration by decile |
| Regression | RMSE or MAE in the target's units | Error by segment |
| Forecasts | MAPE or sMAPE per series, MASE against a naive forecast | Error by horizon |

## Offline scores that lie

A score from the evaluation set says how the model does on data like that set. Each line
below makes it too good to be true:

| The trap | How it shows | Guard |
| --- | --- | --- |
| The evaluation rows aren't like production | A model judged on last year's customers, one region, or one device | Evaluate on the most recent period, from the sources scoring will read |
| One number hides the failures | 97% accuracy when 97% of rows are one class; a segment the model fails | A metric that fits the decision (table below); scores per segment as rules |
| Rows from evaluation reached training | A random split of rows that repeat per customer or follow each other in time; a scaler fitted before the split | Split by time or entity; fit preprocessing on training rows only (`mageml-train-model`) |
| A feature knows the answer | A column filled in after the outcome (a cancellation date, a status), or an id that encodes it | For each feature ask "is this known at scoring time?"; distrust a jump to near-perfect |
| The evaluation set was used to choose | Dozens of versions compared on the same rows: the best one is partly lucky | Keep a final set that only release checks read; refresh the window over time |
| Too few rows | A score that moves with every run | `eval_rows` with a minimum; rule on the interval's lower bound |

## Checks of behavior

A score doesn't say whether the model does the sensible thing. Add `@test` functions to
the training block for what must hold whatever the data, one check each:

```python
@test
def test_more_tickets_never_lower_the_score(output, *args) -> None:
    """Other things equal, a customer with one more support ticket is not a lower risk."""
    lowered = int((output['score_one_more_ticket'] < output['churn_score'] - 1e-9).sum())
    assert lowered == 0, f'{lowered} customers score lower with one more ticket'
```

Here the block returned, beside each score, the score of the same row with one more
ticket. The same shape tests that a column the model must ignore (a name, an id) doesn't
move the score, and that known easy cases get the obvious answer.

## Done when

| Claim | Evidence |
| --- | --- |
| The policy is written | `releases/<model>.yaml` names each metric, its threshold and the comparison with the champion |
| The metrics it needs are logged | The version's MLflow run has every metric the policy reads, with the test set's size |
| A baseline is beaten | The run logs the baseline's metric, and the model's is better by more than its interval |
| The decision is recorded | `mage release-status <project> <model> --version <version>` shows pass or fail per rule |
| Behavior was checked, not only a score | The `@test` checks of behavior pass (known cases, monotonic inputs, slices) |
| The test set is honest | It is later than the training data and was not used to choose the model |

## Gotchas

- **Evaluate on rows after the training period**, never on a random sample of the same
  period (`mageml-train-model`).
- **A model that beats nothing is not good**: without a baseline's score beside it, an AUC
  of 0.75 can't be read. Log the baseline every run.
- **`max_regression` compares with the champion's logged metric**, from its own evaluation
  window: compare versions on the same window when the data shifts a lot (log the window).
- **A held version is not a failed one**: it lacks a metric. Log every metric the rules
  name, every run.
- **Manual approval** waits on the run's page or `mage release-promote`; nothing promotes it
  by itself.
