# Retrain when the data drifts

*A monitor watches a pipeline's output and starts the retraining pipeline when the data drifts, with what failed in its variables.*

You watch the orders a pipeline loads with a monitor. When their amounts drift, the monitor
starts a retraining pipeline and tells it which checks failed. It takes about ten minutes.

## Before you start

MageML installed (`uv pip install mage-ml`), started on a project: `mage init drift_demo`,
`mage start drift_demo`.

## 1. The pipeline to watch

Create a **Standard (batch)** pipeline named `score_orders` with one Python data loader,
`load_orders`. Its amounts move up with the pipeline variable `shift`:

```python
import numpy as np
import pandas as pd

if 'data_loader' not in globals():
    from mage_ai.data_preparation.decorators import data_loader

@data_loader
def load_orders(*args, **kwargs):
    rng = np.random.default_rng(int(kwargs.get('seed') or 1))
    shift = float(kwargs.get('shift') or 0)
    return pd.DataFrame({'amount': rng.normal(50 + 25 * shift, 10, 2000)})
```

## 2. The retraining pipeline

Create a second pipeline, `retrain_orders_model`, with one Python custom block,
`retrain`. Here it says what it would retrain on; in your project it trains and logs the
model:

```python
if 'custom' not in globals():
    from mage_ai.data_preparation.decorators import custom

@custom
def retrain(*args, **kwargs):
    print(
        f"Retraining for {kwargs['window_days']} days of data: monitor {kwargs['monitor']} "
        f"failed on run {kwargs['monitored_run_id']} ({', '.join(kwargs['failed_checks'])})"
    )
```

## 3. The monitor

Save `monitors/order_amounts.yaml` in the project:

```yaml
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
  when: on_change
  cooldown: 1d
```

## 4. Run, then drift

Run `score_orders` once from its **Triggers** page (**Run@once**): the first run is the
baseline, and the monitor holds. Run it again with the variable `shift` set to `2`. The
amounts moved by 50, so the drift check fails, and `load_orders`'s log has the monitor's
result and the run it started:

```text
Monitor order_amounts: fail (against run 1).
- drift amount: fail
Started retrain_orders_model: run 3.
```

Open `retrain_orders_model`'s runs: run 3 is there. Its log has:

```text
Retraining for 90 days of data: monitor order_amounts failed on run 2 (drift amount)
```

Run `score_orders` once more without `shift`: the amounts move back by 50, so the drift
fails again against run 2, but the monitor's result was already failing
(`when: on_change`), so nothing new starts. With `when: each`, the cooldown and a retraining still running would hold it.

## What happened

- The monitor compared run 2's amounts with run 1's and failed on drift.
- `on_fail` started `retrain_orders_model` with `window_days` and the monitor's context:
  `monitor`, `monitored_pipeline`, `monitored_block`, `monitored_run_id` and
  `failed_checks`.
- If the retraining logs a model with MLflow, its
  [release checks](model-releases.md) decide whether it is promoted.

[Monitoring](monitoring.md#retrain-when-a-monitor-fails) has every setting.
