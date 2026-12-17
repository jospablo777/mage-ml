---
name: mageml-release-model
description: Promotes and rolls back model versions, in the MLflow registry and in services that embed them. Use when a version should replace the one in use, a release went wrong, or a service must serve another version.
---

# Release a model version

Consumers load a model by alias (`models:/churn_model@champion`); releasing a version moves
the alias, and rolling back moves it back. A release policy decides which versions may move
it (`mageml-evaluate-model`); exported services embed a version and promote it on their own.

## Use another skill when

| The task | Skill |
| --- | --- |
| Decide whether the version is good enough | `mageml-evaluate-model` |
| Move traffic to a challenger step by step | `mageml-roll-out-model` |
| Score with the released version | `mageml-model-inference` |
| The service that embeds the model | `mageml-export-service`, `mageml-operate-service` |
| Watch it after release | `mageml-monitor-model` |

## In the registry

```bash
mage release-status <project> churn_model                  # policy, champion, release log
mage release-status <project> churn_model --version 7      # check version 7 now
mage release-promote <project> churn_model 7               # check, then move the alias
mage release-promote <project> churn_model 7 --force       # move it anyway; recorded with who
mage release-rollback <project> churn_model                # back to the previous champion
```

- A triggered training run checks each version it registers; with `approval: automatic` a
  passing one becomes champion at once, with `manual` it waits for **Approve promotion to
  champion** on the run's page or `release-promote`. `mage run` checks the same way (since
  0.9.4) and prints each decision.
- A promotion first checks that the champion is still the one the candidate was compared
  with; otherwise it refuses, and the candidate must be checked again.
- Every promotion and rollback goes to the release log, `.releases/<model>.jsonl` with the
  project's variables: version, previous champion, who, when.

## In a service

An exported service embeds model files at build time (`models:` in `service.yaml`), so a
new registry version reaches it only through a new build:

```bash
mage service models scoring                 # the version built, the registry's now, challengers
mage service promote scoring --model orders --version 7 --reason "beats v6 on recall" --env prod
mage service promote scoring --model orders --challenger v2 --move-alias
```

`service promote` records who and why in `services/<name>/promotions.yaml`; with `--env` it
builds, tests and deploys with the deploy's checks and rollback (`mageml-operate-service`).
To move traffic step by step instead: `mageml-roll-out-model`.

## Done when

| Claim | Evidence |
| --- | --- |
| The check ran before the alias moved | `mage release-status <project> <model> --version <version>` shows every rule passing |
| The alias points at the version | `mage release-status <project> <model>` names it as champion, with who promoted it and when |
| Scoring uses it | A scoring run's output carries the new `model_version` |
| Rollback works | You know the previous champion's version, and `mage release-rollback <project> <model>` was tried once outside production |
| A forced promotion is explained | Every `--force` has its reason in the release log |

## Gotchas

- **Load by alias, not version**, or a release changes nothing for consumers.
- **Stages** (`Staging`, `Production`) are MLflow's older mechanism; use aliases.
- **`load_model` keeps a model for the life of its process**: a long-running process (a
  resident Python worker) serves the old version after a promotion or rollback until it
  restarts; a new run loads the alias again.
- **Don't delete old versions** a rollback may need.
