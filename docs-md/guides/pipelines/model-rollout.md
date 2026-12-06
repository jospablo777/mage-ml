# Roll out a new model version

*A scoring service lets a new model version answer half of the customers, then all of them while its gates pass, and you roll it back by hand.*

A scoring service runs version 1 of a model. Version 2 answers half of the customers, by
customer, then all of them once its error and latency gates have held. You watch it move,
then roll it back. It takes about fifteen minutes.

## Before you start

- MageML with MLflow: `uv pip install "mage-ml[mlflow]" scikit-learn`, and a project:
  `mage init rollout_demo`.
- An MLflow server: `uvx mlflow server --port 5000` in another terminal, and in this one
  `export MLFLOW_TRACKING_URI=http://localhost:5000`.

## 1. Register two versions

Version 1 scores twice the amount; version 2 three times (stand-ins for two real models):

```python
import mlflow
import numpy as np
from sklearn.linear_model import LinearRegression

amounts = np.arange(10, dtype=float).reshape(-1, 1)
for slope in (2.0, 3.0):
    model = LinearRegression().fit(amounts, amounts[:, 0] * slope)
    with mlflow.start_run():
        mlflow.sklearn.log_model(model, name='model', registered_model_name='orders_model')
```

```bash
python register.py
```

## 2. The scoring pipeline

In `rollout_demo`, create a **Standard (batch)** pipeline named `score_orders` with one
Python data loader, `score`. It scores the customers in the variable `ids` with `predict`,
keyed by customer:

```python
import pandas as pd

from mage_ai.pipeline_services.models import predict

if 'data_loader' not in globals():
    from mage_ai.data_preparation.decorators import data_loader

@data_loader
def score(*args, **kwargs):
    ids = [int(i) for i in str(kwargs['ids']).split(',')]
    orders = pd.DataFrame({'customer_id': ids, 'amount': [float(i) for i in ids]})
    scores = predict('orders', orders, uri='models:/orders_model/1', key='customer_id',
                     flavor='native', features=['amount'])
    return pd.DataFrame({'customer_id': ids, 'score': scores.round(2)})
```

## 3. The service

```bash
mage service new scoring --pipelines score_orders
```

Replace `services/scoring/service.yaml` with:

```yaml
name: scoring
pipelines: [score_orders]
models:
  - name: orders
    uri: models:/orders_model/1
    challengers:
      - name: v2
        uri: models:/orders_model/2
    rollout:
      challenger: v2
      steps: [0.5, 1.0]
      hold: 20s
      min_rows: 10
```

Version 2 starts at half of the keyed rows. Each step needs 10 rows and 20 seconds with
its gates passing (the default gates: at most 1 % errors, at most 1.5 times version 1's
time per row).

## 4. Run it and call it

The engine checks rollouts every 30 seconds; every 2 here:

```bash
MAGE_SERVICE_ROLLOUT_TICK_SECONDS=2 mage service run scoring
```

In another terminal (with `MLFLOW_TRACKING_URI` set there too, for nothing: the service has
the models in its build):

```bash
mage service call scoring --var ids=1,2,3,4,5,6,7,8,9,10
```

```json
[
  {"customer_id": 1, "score": 2.0},
  {"customer_id": 2, "score": 6.0},
  {"customer_id": 3, "score": 9.0},
  {"customer_id": 4, "score": 12.0},
  {"customer_id": 5, "score": 15.0},
  {"customer_id": 6, "score": 18.0},
  {"customer_id": 7, "score": 21.0},
  {"customer_id": 8, "score": 16.0},
  {"customer_id": 9, "score": 27.0},
  {"customer_id": 10, "score": 20.0}
]
```

`call` prints the block's status, then this output (one row per line here). Customers 2
to 7 and 9 got version 2 (three times), 1, 8 and 10 version 1: the hash of the customer id
decides, so each gets the same version on every call.

```bash
mage service rollout scoring
```

```text
orders -> v2: canary, 50 % of keyed rows, step 1 (started)
  this step: 7 rows served, 0 fell back, error rate 0.00 %, agreement 0.0 %
```

The agreement is 0 % because the two versions give different scores on every row; the
default gates do not check it.

## 5. Watch it move on

Call it once more, wait half a minute, and look again:

```bash
mage service call scoring --var ids=1,2,3,4,5,6,7,8,9,10
mage service rollout scoring
```

```text
orders -> v2: canary, 100 % of keyed rows, step 2 (gates passed)
  this step: 0 rows served, 0 fell back, error rate none yet
```

Now every customer gets version 2. One more call (the step's 10 rows) and 20 seconds
later the status reads `promoted, 100 % of keyed rows, step 2 (every step passed)`.

`mage-console` shows the same under **Model rollouts**, two lines per model:

```text
orders        promoted
  v2 100% step 2/2
```

## 6. Roll it back

```bash
mage service rollout scoring rollback orders
```

```text
orders -> v2: rolled_back, 0 % of keyed rows, step 2 (rollback by you)
```

Every customer gets version 1 again, on the next call. Your user name replaces `you`. A
failing gate does the same on its own, with the gate's reason, and sends the
`model_rollout` alert.

## What happened

- `predict` sent each customer's row to the version the share gave it, by the hash of the
  customer id, and wrote what it served to the service's records.
- The engine read those records every 2 seconds, checked the gates over each step's rows,
  moved the share from 50 % to 100 %, and kept the history with each change.
- To make version 2 the champion, promote it in the definition and build again:
  `mage service promote scoring --model orders --challenger v2`.
- Deployed with several replicas on a PostgreSQL run history, one replica decides over
  every replica's rows and the others follow it; with SQLite each decides for itself.

[Pipeline services](../../production/pipeline-services.md#roll-a-challenger-out) has every setting.
