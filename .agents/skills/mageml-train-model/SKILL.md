---
name: mageml-train-model
description: Trains models in pipelines with leak-free splits, MLflow runs linked to MageML runs, and registered versions. Use when writing a training pipeline, logging a model to MLflow, or pinning a framework for training.
---

# Train a model in a pipeline

A training pipeline loads data, splits it so nothing from the evaluation period reaches
training, fits, evaluates, and registers the model in MLflow. MageML links each MLflow run
to the run that made it; a release policy then decides whether the new version replaces
the one in use (`mageml-evaluate-model`).

## Set up

- `MLFLOW_TRACKING_URI` in every environment that runs the pipeline (the server, workers,
  exported services). Without it, runs go to a local `mlruns` folder nobody sees.
- MLflow's client comes with `mage-ml[mlflow]`. Frameworks MageML's environment lacks, or
  needs at another version, go in a Python worker with its own lock
  (`mageml-python-workers`), assigned to the training block.
- Typed run variables for what changes between runs (the cutoff, the data window):
  `variable_types` in `metadata.yaml` (`mageml-variables`).

## The training block

```python
import mlflow
import numpy as np
import pandas as pd
from sklearn.linear_model import LogisticRegression
from sklearn.metrics import roc_auc_score

FEATURES = ['tenure_months', 'monthly_spend', 'support_tickets']


def auc_interval(labels, scores, resamples=500, seed=0):
    """The AUC's 95% interval, by resampling the evaluation rows."""
    rng = np.random.default_rng(seed)
    labels, scores = np.asarray(labels), np.asarray(scores)
    values = []
    for _ in range(resamples):
        rows = rng.integers(0, len(labels), len(labels))
        if labels[rows].min() != labels[rows].max():   # both classes drawn
            values.append(roc_auc_score(labels[rows], scores[rows]))
    return np.percentile(values, [2.5, 97.5])


@transformer
def train_churn_model(customers, **kwargs):
    """
    Trains on customers who signed up before the cutoff and evaluates on those after it,
    so nothing from the evaluation period reaches training. Logs the run to MLflow and
    registers the model; the release policy (releases/churn_model.yaml) decides on it.
    """
    cutoff = pd.Timestamp(str(kwargs['cutoff']), tz='UTC')
    train = customers[customers['signup_at'] < cutoff]
    test = customers[customers['signup_at'] >= cutoff]

    model = LogisticRegression(max_iter=1000).fit(train[FEATURES], train['churned'])
    scores = model.predict_proba(test[FEATURES])[:, 1]
    auc = roc_auc_score(test['churned'], scores)
    lower, upper = auc_interval(test['churned'], scores)

    mlflow.set_experiment('churn')
    with mlflow.start_run(run_name=f'churn-{cutoff.date()}'):
        mlflow.log_params({'cutoff': str(cutoff.date()), 'features': ','.join(FEATURES)})
        mlflow.log_metrics({
            'auc': auc, 'auc_lower': lower, 'auc_upper': upper,
            'eval_rows': len(test), 'train_rows': len(train),
        })
        mlflow.sklearn.log_model(
            model, name='model', registered_model_name='churn_model',
            serialization_format='skops', input_example=train[FEATURES].head(5),
        )
    return test.assign(churn_score=scores)
```

- **Split by time** when rows have one: train on the past, evaluate on what came after. A
  random split lets the model see the future of the period it is judged on.
- **Split by entity** when rows repeat per customer or device: all of one customer's rows
  on one side (`GroupShuffleSplit`), or the model memorizes them.
- **Fit preprocessing on the training rows only** (scalers, encoders, imputers): put them in
  a scikit-learn `Pipeline` with the model.
- Train, evaluate and register in **one MLflow run**: the release check reads the metrics of
  the run that registered the version.
- `serialization_format='skops'` stores scikit-learn models without pickle; consumers load
  them without running code from the file.
- MageML adds `mage.project`, `mage.pipeline_uuid`, `mage.block_uuid`, the run's id and
  `mage.code_digest` as tags to every MLflow run a block starts: you don't set them.

## Run it

```bash
mage run <project> train_churn --var cutoff=2025-10-01
mage release-status <project> churn_model --version <version>   # what the policy says
```

A run that a trigger starts (schedule, API, the UI's Run now) checks each version it
registers against `releases/<model>.yaml` and, with `approval: automatic`, promotes it.
`mage run` registers the version but does not check it: check and promote it with
`mage release-promote <project> churn_model <version>`.

## Gotchas

- **Features computed with future data** (a customer's lifetime total, a target-based
  encoding over all rows) leak as surely as a bad split. Compute features as of each row's
  time (`mageml-feature-store`, point-in-time training rows).
- **A model registered on every run fills the registry**; that's fine, the alias decides
  what is used. Don't delete versions consumers may roll back to.
- **Seeds**: set `random_state` on models and splits so a rerun of the same data gives the
  same model; log it as a param.
- **Training data drift**: log the training window and row counts (`train_rows`) so a
  version can be traced to the data it saw.
