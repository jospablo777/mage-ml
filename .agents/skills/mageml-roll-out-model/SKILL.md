---
name: mageml-roll-out-model
description: Rolls a challenger model out in a scoring service step by step, behind error and latency gates, with rollback. Use when a new model version should take traffic gradually, or a rollout must be paused or undone.
---

# Roll a model out gradually

A scoring service (`mageml-export-service`) can serve a challenger version to a share of
keyed rows, raise the share step by step while its gates hold, and fall back or roll back
otherwise. Guide:
[model rollout](https://github.com/jospablo777/mage-ml/blob/main/docs-md/guides/pipelines/model-rollout.md).

## Declare it

```yaml
# services/scoring/service.yaml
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
      steps: [0.1, 0.5, 1.0]     # share of keyed rows at each step
      hold: 30m                  # each step's minimum time with gates passing
      min_rows: 1000             # and rows served
```

The scoring block calls `predict('orders', frame, key='customer_id', ...)` from
`mage_ai.pipeline_services.models`: the key's hash decides the version, so a customer gets
the same version on every call. The default gates: at most 1% errors and at most 1.5 times
the current version's time per row.

## Watch and decide

```bash
mage service rollout scoring --env prod                     # each model's step, rows, errors, agreement
mage service rollout scoring pause orders --env prod
mage service rollout scoring resume orders --env prod
mage service rollout scoring promote orders --env prod      # all traffic to the challenger now
mage service rollout scoring rollback orders --env prod     # all traffic back, on the next call
```

The engine checks rollouts every 30 seconds (`MAGE_SERVICE_ROLLOUT_TICK_SECONDS`).
`mage-console` shows the same under **Model rollouts**.

## Gotchas

- **Agreement isn't a gate by default**: two versions that score differently on every row
  still pass error and latency gates. Judge quality offline first
  (`mageml-evaluate-model`).
- **Unkeyed rows** don't take part in the split; pass a stable key.
- **A finished rollout** is the challenger serving all rows; make it permanent with
  `mage service promote` (`mageml-release-model`).
- **Without enough traffic** a step never reaches `min_rows`; size it to the service's volume.
