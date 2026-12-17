---
name: mageml-design-ml-system
description: Plans an ML system before building it, with batch or online scoring, features, releases and retraining. Use when starting an ML project, choosing how predictions reach users, or reviewing an ML system's design.
---

# Design an ML system

Decide six things before writing a block: what the prediction does and what happens when
it is wrong, how predictions reach their users, where features come from, how a model is
judged and released, how it is watched, and when it retrains. Each decision maps to a
MageML feature and its skill.

## Use another skill when

| The task | Skill |
| --- | --- |
| The design exists and the task is the training pipeline | `mageml-train-model` |
| The question is whether one model version is good enough | `mageml-evaluate-model` |
| A released model misbehaves | `mageml-monitor-model`, then `mageml-release-model` to roll back |
| Score data with a model that exists | `mageml-model-inference` |
| Features shared by models, or read online | `mageml-feature-store` |
| A data pipeline with no model | `mageml-design-pipeline` |

## 1. What the prediction does, and what happens when it is wrong

A model is a component that is sometimes wrong. Decide what stands between a wrong
prediction and harm before deciding anything about the model.

| The prediction | Wrong predictions | Design in |
| --- | --- | --- |
| Informs a person (a score in a list, a ranking) | The person can ignore it | Show the score's age and version; watch how often it is overridden |
| Proposes an action a person confirms | Slow people down, or get rubber-stamped | An approval step for the action (`mageml-human-review`); sample decisions for review |
| Acts by itself (blocks a payment, sends an offer) | Reach the customer | Limits outside the model, a fallback, and a way to undo |

- **Start from a baseline that isn't a model**: the current rule, last period's value, the
  most common class. If the model doesn't beat it by a margin that pays for running it,
  ship the baseline (`mageml-evaluate-model`).
- **Limits outside the model**: allowed ranges and business rules applied to the score
  after the model, in their own block, so a retrained model can't remove them.
- **A fallback**: what the pipeline writes when the model can't be trusted (features
  missing, inputs outside what it was trained on, the registry unreachable): the baseline,
  or nothing, and a count of how often.
- **Keep the model apart from the decision**: one block scores, the next applies the
  threshold and the action. Thresholds change more often than models.

## 2. How predictions reach users

| Need | Design | Skills |
| --- | --- | --- |
| Scores for a known population, refreshed daily or hourly | Batch: a scheduled pipeline scores everyone and writes a table | `mageml-model-inference`, `mageml-export-data` |
| A score per request, in milliseconds | Online: an exported service scores the request's rows | `mageml-export-service`, `mageml-operate-service` |
| A score per event as it happens | Streaming: a stream transformer scores each batch | `mageml-stream-pipeline` |

Prefer batch when its freshness is enough: it is simpler to run, test and roll back, and
its inputs are known before scoring. Online scoring must answer inputs nobody has seen
and has a latency budget; judge it by its slow requests (the 95th and 99th percentile),
not the average.

## 3. Where features come from

| Situation | Design |
| --- | --- |
| Features from the same tables at training and scoring | One feature block both pipelines share (`mageml-reuse-blocks`) |
| Features several models reuse, or online features with low latency | A feature store (Feast) with point-in-time training sets (`mageml-feature-store`) |
| Online requests carrying raw fields | Compute features in the service's pipeline from the request |

Training and serving must compute features the same way, **from the same code and the
same fitted values**: a scaler's means, an encoder's categories, a vocabulary. Sharing the
code and refitting on each side still feeds the model different numbers, with no error.
Save what was fitted with the model (one scikit-learn `Pipeline`), and compare both paths
on the same rows (`mage feature-store skew`).

## 4. How a model is judged and released

- Split by time or entity so evaluation sees nothing training saw (`mageml-train-model`).
- A release policy with a floor on the interval's lower bound, a maximum regression against
  the champion and a minimum of evaluation rows (`mageml-evaluate-model`).
- Consumers load by alias; releasing moves the alias (`mageml-release-model`); services
  can move traffic gradually (`mageml-roll-out-model`).

## 5. How it is watched

Decide **how you will learn that a prediction was right**, and how long that takes:

| Labels come from | Delay | Then |
| --- | --- | --- |
| The outcome itself (did the customer churn, was the forecast right) | Days to months | Join scores with outcomes in a pipeline of its own and monitor performance there |
| People correcting or overriding the prediction | Hours to days | Store corrections; their rate is a quality signal |
| A sample reviewed by people | As budgeted | A labeling queue fed by a sample of scored rows |
| Nothing, yet (the model shadows a person or a rule) | None | Compare the model with what was done; no customer sees it |

- Until labels arrive, inputs and scores are the only signal: monitor their drift from day
  one (`mageml-monitor-model`). Performance on labels arrives late.
- Write the model's version beside every score, so a bad week can be traced to a version
  (`mageml-model-inference`).
- Run failures and stale outputs alert people (`mageml-monitor-and-alert`).

## 6. When it retrains

| Trigger | Use when |
| --- | --- |
| A schedule (weekly, monthly) | The data changes slowly and steadily |
| Drift or a performance drop | Changes come in shifts (`mageml-retrain-on-drift`) |
| By hand | Labels are scarce or each model needs review |

Retraining always ends in the release policy: a retrained model is a candidate, not a
replacement. Retraining answers slow change; a sudden drop is a broken feature, release
or upstream table, and needs a rollback and a fix, not a new model trained on it.

## Write it down

A one-page design: the six decisions, the pipelines (training, scoring, monitoring), their
triggers, the release policy and who owns each. Put it in the training pipeline's README
(`mageml-document-pipeline`).

## Done when

| Claim | Evidence |
| --- | --- |
| Each of the six decisions is made | The one-page design answers every numbered section, or names who will |
| The cost of a wrong prediction is stated | It says what happens on a false positive and a false negative, and which is worse |
| A baseline exists to beat | The design names the rule or simple model the first version must beat, and by how much |
| Labels have a date | It says when the true outcome of a prediction is known, so performance can be measured |
| Release and rollback are planned | It names the release rules and how the previous version comes back |
| The person agreed | They confirmed the design before any pipeline was built |

## Gotchas

- **Training can stop without anyone noticing.** A training pipeline that fails, or that
  trains every night on data that stopped arriving, leaves the old model serving. Alert on
  the failure, test that the training data's newest row is recent, and watch the
  champion's age.
- **Good offline numbers are a claim, not a result.** They hold for data like the
  evaluation set. Roll out to a share of traffic first when the model acts by itself
  (`mageml-roll-out-model`).
- **Defaults hide outages.** Filling a missing feature with a default keeps the pipeline
  green while an upstream source is down. Count filled values and alert on a rise.
- **A model is the smallest part.** Most of the work, and most failures, are in the data
  before it and the decision after it: design those blocks with the same care.

## Sources

The decisions follow ML systems design literature, ideas only, in our words: Kästner,
*Machine Learning in Production* (MIT Press, 2025; planning for mistakes, quality in
production); Reddi et al., *Machine Learning Systems* (MIT Press; operations and serving);
Huyen, *Designing Machine Learning Systems* (O'Reilly, 2022); Lakshmanan, Robinson and
Munn, *Machine Learning Design Patterns* (O'Reilly, 2020). The MageML mapping is ours.
