---
name: mageml-model-inference
description: Scores data with trained models in Python, R or Rust blocks, in batch pipelines or behind HTTP. Use when loading a model in a block, choosing its file format or ONNX, scoring on a schedule, or serving predictions.
---

# Score data with a model

Load the released version by alias, in its framework's own format, once per process.
Score in batch on a schedule, or export the scoring pipeline as a service that answers HTTP
requests. Guide: [model inference](https://github.com/jospablo777/mage-ml/blob/main/docs-md/guides/pipelines/model-inference.md).

## Use another skill when

| The task | Skill |
| --- | --- |
| Train the model | `mageml-train-model` |
| Which version is released | `mageml-release-model` |
| Features read at scoring time | `mageml-feature-store` |
| Serve scores over HTTP | `mageml-export-service` |
| A model that needs a GPU or more memory | `mageml-heavy-compute` |
| Watch the scores after release | `mageml-monitor-model` |
| A library that needs another pandas or Python | `mageml-python-workers` |

## Load the released version

```python
from mage_ai.pipeline_services.models import load_model, model_metadata

FEATURES = ['tenure_months', 'monthly_spend', 'support_tickets']
CHAMPION = 'models:/churn_model@champion'


@transformer
def score_customers(customers, **kwargs):
    """One row per customer with its score and the model version that gave it."""
    model = load_model('churn_model', uri=CHAMPION, flavor='native')
    version = model_metadata('churn_model', uri=CHAMPION)['version']
    return customers.assign(
        churn_score=model.predict_proba(customers[FEATURES])[:, 1],
        model_version=version,
    )


@test
def test_every_customer_has_a_score(output, *args) -> None:
    missing = int(output['churn_score'].isna().sum())
    assert missing == 0, f'{missing} customers have no score'


@test
def test_scores_are_probabilities(output, *args) -> None:
    outside = int((~output['churn_score'].between(0, 1)).sum())
    assert outside == 0, f'{outside} scores are outside 0 to 1'
```

- **Write the version beside every score** (`model_metadata(...)['version']`): a bad week
  is then traced to a version, and scores of two versions are never mixed unnoticed.

- `uri='models:/<name>@<alias>'`: a promotion or rollback changes what the next run loads,
  with no code change (`mageml-evaluate-model`).
- `flavor='native'` gives the framework's object (`predict_proba`); without it, MLflow's
  pyfunc (`predict` only), which checks inputs against the model's signature: a missing
  column or a wrong type is refused there, and passes unchecked through `native`. Check
  inputs yourself with a contract on the scoring block's input (`mageml-data-quality`).
- It loads once per process and reuses the model; `MLFLOW_TRACKING_URI` must be set.

## Files instead of a registry

`load_artifact(path)` loads a model file by its suffix, once per process:

| Framework | Save | Load |
| --- | --- | --- |
| scikit-learn | `skops.io.dump(model, "models/m.skops")` | `load_artifact("models/m.skops", trusted=[...])` |
| CatBoost | `model.save_model("models/m.cbm")` | `load_artifact("models/m.cbm")` |
| Any, as ONNX | skl2onnx, onnxmltools, `torch.onnx.export` | `load_artifact("models/m.onnx")`: an ONNX Runtime session |

Pickle and joblib load too, but run code from the file: use them only for files you made.
Paths are relative to the project, in MageML and in an exported service.

## ONNX: when and how

ONNX runs the same model in Python, Rust (`mage::onnx`) and services without the training
framework, and loads in milliseconds. Convert scikit-learn models without the ZipMap, so
probabilities come as a table:

```python
from skl2onnx import to_onnx

onx = to_onnx(model, X_sample.to_numpy('float32'),
              options={id(model): {'zipmap': False}})
open('models/churn.onnx', 'wb').write(onx.SerializeToString())
```

Check that the ONNX model gives the original's predictions on a sample before using it
(checked here: equal to three decimals). Inputs are float32.

## R and Rust

| Language | Load and score |
| --- | --- |
| R | `model <- readRDS("models/churn_glm.rds")`; `predict(model, df_1, type = "response")` (`mageml-r-blocks`) |
| Rust | `mage::onnx::model("models/churn.onnx")?.predict(&frame, &FEATURES)?` with the `onnx` feature (`mageml-rust-blocks`) |

R and Rust blocks start a process per run, so the model loads each run; keep files small
when latency matters.

## Batch or HTTP

| Need | Do |
| --- | --- |
| Scores for every customer each night | A pipeline on a schedule: load, score, export (`mageml-triggers`, `mageml-export-data`) |
| A score per request, in milliseconds | `mage export service` of the scoring pipeline; the request passes rows as a variable (`mageml-export-service`) |
| New models scored as soon as they are released | An MLflow webhook on the alias that starts the batch pipeline (`mageml-apis`) |

## Before a version serves

Check the model as the scoring block will load it, not as training left it in memory: load
it by its URI and score rows whose scores training stored. Conversions (to ONNX, to
another precision) and a different environment change numbers without an error.

```python
loaded = load_model('churn_model', uri='models:/churn_model/7', flavor='native')
again = loaded.predict_proba(sample[FEATURES])[:, 1]
assert np.allclose(again, sample['churn_score'], atol=1e-6), 'the stored model scores differently'
```

## Done when

| Claim | Evidence |
| --- | --- |
| Every input row has a score | A `@test` compares the output's row count with the input's |
| Scores are in range | A `@test` checks probabilities are between 0 and 1 (or the model's own range) |
| The version is recorded | The output has a `model_version` column, equal to the released version |
| Scoring matches training | The same rows scored in the block and at training time agree (`np.allclose`), before the version serves |
| The model is loaded once | The load is outside the per-row path: once per block, or once per process in a stream |
| Inputs are checked | A contract or the model's signature refuses a missing or wrongly typed feature |

## Gotchas

- **Training and scoring features must match**: compute them with the same code, or read
  them from a feature store (`mageml-feature-store`).
- **Decide what scoring does with inputs training never saw**: a category that didn't
  exist, a value far outside the training range, a missing feature. Training can drop
  such rows; scoring has to answer. Clip, default or leave the score empty, in the block,
  and count how many rows took each path.
- **A block parameter named like a request variable collides** in services: Mage passes
  variables as keyword arguments.
- **Scores need watching**: a monitor on the score's distribution catches drift before
  the business does (`mageml-data-quality`).
