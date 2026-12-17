---
name: mageml-retrain-on-drift
description: Starts a retraining pipeline when a monitor sees an output drift, with what failed passed as variables. Use when a model should retrain on drift instead of a fixed schedule, or retraining runs too often.
---

# Retrain when data drifts

A monitor watches a block's output across runs; when it fails, `on_fail` starts the
retraining pipeline with the monitor's context. The new model then goes through its
release checks (`mageml-evaluate-model`). Guide:
[retrain on drift](https://github.com/jospablo777/mage-ml/blob/main/docs-md/guides/pipelines/retrain-on-drift.md).

## Use another skill when

| The task | Skill |
| --- | --- |
| Set up the monitor itself | `mageml-monitor-model`, `mageml-data-quality` |
| The training pipeline that runs | `mageml-train-model` |
| Whether the retrained version is released | `mageml-evaluate-model`, `mageml-release-model` |
| After-run and API triggers in general | `mageml-triggers` |
| The drift came from broken data, not a changed world | `mageml-debug-run`, `mageml-repair-data` |

## The monitor

```yaml
# monitors/order_amounts.yaml
pipeline: score_orders
block: load_orders
columns: [amount]
drift:
  warn: 0.1
  fail: 0.2
notify: false
on_fail:
  run_pipeline: retrain_orders_model
  variables: {window_days: 90}
  when: on_change        # only when the result turns to failing
  cooldown: 1d           # at most once a day
```

- The first run of the watched pipeline is the baseline; the monitor holds until it has one.
- `when: on_change` starts retraining when the result changes to failing, not on every
  failing run; `when: each` starts it on each, within `cooldown` and not while one runs.

## The retraining pipeline

It receives the monitor's variables and context: `monitor`, `monitored_pipeline`,
`monitored_block`, `monitored_run_id`, `failed_checks`, plus `variables` from `on_fail`:

```python
@custom
def retrain(*args, **kwargs):
    print(f"retrain on {kwargs['window_days']} days: {kwargs['monitor']} failed "
          f"on run {kwargs['monitored_run_id']} ({', '.join(kwargs['failed_checks'])})")
```

In a real project this block is the training block of `mageml-train-model`; its registered
version is checked against the release policy before anything serves it.

## Done when

| Claim | Evidence |
| --- | --- |
| The trigger fires | A forced drift starts the retraining pipeline: `mage runs list <project> --pipeline <training pipeline>` shows the run |
| The run knows why | Its variables name the monitor and the checks that failed |
| Bad data doesn't retrain the model | A gate before training stops the run when the data itself is broken (contracts, volume) |
| A worse model isn't released | The retrained version goes through the release policy; it is not promoted by the trigger |
| It can't loop | A limit keeps a monitor that stays red from starting run after run (`pipeline_run_limit`, a silence) |

## Gotchas

- **Drift isn't always a reason to retrain**: a seasonal shift or a data bug drifts too.
  Check `failed_checks` and the data before trusting a retrained model.
- **Automatic retraining needs gates before and after.** Before: tests on the training
  data (fresh, complete, both classes present; `mageml-train-model`), so a broken source
  fails the run instead of training a model on it. After: the release policy. With
  `approval: automatic` and no tests, a data fault reaches production by itself.
- **A sudden jump is an incident**: fix or roll back first (`mageml-monitor-model`); use
  `when: on_change` and a `cooldown` so one fault doesn't start a retraining per run.
- **Retraining on bad data** gives a bad model; the release rules are the guard
  (`mageml-evaluate-model`), with a minimum of evaluation rows.
- **Monitor settings** (`drift`, `min_rows`, baselines): `mageml-data-quality`.
- **Silence during known work**: `mage monitor-silence <project> order_amounts --hours 24
  --reason "backfill"`.
