---
name: mageml-design-ml-system
description: Plans an ML system before building it, with batch or online scoring, features, releases and retraining. Use when starting an ML project, choosing how predictions reach users, or reviewing an ML system's design.
---

# Design an ML system

Decide five things before writing a block: how predictions reach their users, where
features come from, how a model is judged and released, how it is watched, and when it
retrains. Each decision maps to a MageML feature and its skill.

## 1. How predictions reach users

| Need | Design | Skills |
| --- | --- | --- |
| Scores for a known population, refreshed daily or hourly | Batch: a scheduled pipeline scores everyone and writes a table | `mageml-model-inference`, `mageml-export-data` |
| A score per request, in milliseconds | Online: an exported service scores the request's rows | `mageml-export-service`, `mageml-operate-service` |
| A score per event as it happens | Streaming: a stream transformer scores each batch | `mageml-stream-pipeline` |

Prefer batch when its freshness is enough: it is simpler to run, test and roll back.

## 2. Where features come from

| Situation | Design |
| --- | --- |
| Features from the same tables at training and scoring | One feature block both pipelines share (`mageml-reuse-blocks`) |
| Features several models reuse, or online features with low latency | A feature store (Feast) with point-in-time training sets (`mageml-feature-store`) |
| Online requests carrying raw fields | Compute features in the service's pipeline from the request |

Training and serving must compute features the same way; skew between them is the most
common silent failure (`mage feature-store skew`).

## 3. How a model is judged and released

- Split by time or entity so evaluation sees nothing training saw (`mageml-train-model`).
- A release policy with a floor on the interval's lower bound, a maximum regression against
  the champion and a minimum of evaluation rows (`mageml-evaluate-model`).
- Consumers load by alias; releasing moves the alias (`mageml-release-model`); services
  can move traffic gradually (`mageml-roll-out-model`).

## 4. How it is watched

- Drift on inputs and scores from day one; performance once labels arrive
  (`mageml-monitor-model`).
- Run failures and stale outputs alert people (`mageml-monitor-and-alert`).

## 5. When it retrains

| Trigger | Use when |
| --- | --- |
| A schedule (weekly, monthly) | The data changes slowly and steadily |
| Drift or a performance drop | Changes come in shifts (`mageml-retrain-on-drift`) |
| By hand | Labels are scarce or each model needs review |

Retraining always ends in the release policy: a retrained model is a candidate, not a
replacement.

## Write it down

A one-page design: the five decisions, the pipelines (training, scoring, monitoring), their
triggers, the release policy and who owns each. Put it in the training pipeline's README
(`mageml-document-pipeline`).

## Sources

The questions follow the structure common to ML systems design books: Chip Huyen,
*Designing Machine Learning Systems* (O'Reilly, 2022); Lakshmanan, Robinson and Munn,
*Machine Learning Design Patterns* (O'Reilly, 2020). Ideas only; the MageML mapping is ours.
