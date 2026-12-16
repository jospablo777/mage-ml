---
name: mageml-model-inference
description: Scores data with trained models in Python, R or Rust blocks, in batch pipelines or behind HTTP. Use when loading a model in a block, choosing its file format or ONNX, scoring on a schedule, or serving predictions.
---

# Score data with a model

Load the released version by alias, in its framework's own format, once per process.
Score in batch on a schedule, or export the scoring pipeline as a service that answers HTTP
requests. Guide: [model inference](https://github.com/jospablo777/mage-ml/blob/main/docs-md/guides/pipelines/model-inference.md).

## Load the released version

```python
from mage_ai.pipeline_services.models import load_model

FEATURES = ['tenure_months', 'monthly_spend', 'support_tickets']


@transformer
def score_customers(customers, **kwargs):
    """Scores with whichever version holds the champion alias now."""
    model = load_model('churn_model', uri='models:/churn_model@champion', flavor='native')
    return customers.assign(churn_score=model.predict_proba(customers[FEATURES])[:, 1])
```

- `uri='models:/<name>@<alias>'`: a promotion or rollback changes what the next run loads,
  with no code change (`mageml-evaluate-model`).
- `flavor='native'` gives the framework's object (`predict_proba`); without it, MLflow's
  pyfunc (`predict` only).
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

## Gotchas

- **Training and scoring features must match**: compute them with the same code, or read
  them from a feature store (`mageml-feature-store`).
- **A block parameter named like a request variable collides** in services: Mage passes
  variables as keyword arguments.
- **Scores need watching**: a monitor on the score's distribution catches drift before
  the business does (`mageml-data-quality`).
