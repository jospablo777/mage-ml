---
name: mageml-concepts
description: Explains MageML's objects and the words with several meanings, and maps every feature to its skill. Use when new to MageML, unsure what a term means here, or looking for the skill or page of a feature.
---

# MageML concepts

MageML runs data and ML pipelines whose steps (blocks) are files in Python, SQL, R or Rust.
This skill defines its objects, the words that mean different things in different places, and
points to the skill for each feature ([references/features.md](references/features.md)).

## Use another skill when

| The task | Skill |
| --- | --- |
| How MageML works inside: server, scheduler, engine, stores | `mageml-architecture` |
| What each file and folder of a project is | `mageml-project-layout` |
| Which `mage` command does something | `mageml-cli` |
| Where something is in the web UI | `mageml-guide-ui` |
| Try a feature on sample data | `mageml-examples` |
| Install MageML and create a project | `mageml-setup-project` |
| Any feature by name | [references/features.md](references/features.md) gives its skill |

## Objects

| Object | What it is | Where it lives |
| --- | --- | --- |
| Project | A folder with `metadata.yaml`, `io_config.yaml` and one folder per block type | Created by `mage init <project>` |
| Pipeline | Blocks and the order they run in. Type `python` (batch, called standard in the UI), `streaming` or `integration` (a sync) | `pipelines/<name>/metadata.yaml` |
| Block | One step: a loader, transformer, exporter, sensor, custom, conditional, callback or markdown block, in one language | A file in the type's folder (`data_loaders/load_orders.py`) |
| Upstream blocks | The blocks whose outputs a block receives, as its arguments in that order | `upstream_blocks` in the pipeline's `metadata.yaml` |
| Output | What a block returns, stored so the next blocks and later runs can read it | The data folder, by pipeline, block and run |
| Run | One execution of a pipeline (pipeline run) and of each block (block run) | The metadata database |
| Trigger | What starts runs: a schedule, an API call, or another pipeline's run | `pipelines/<name>/triggers.yaml`, or made with `mage triggers create` |
| Variable | A value a run receives (`kwargs` in Python, `variable()` in R, `{{ variables("x") }}` in SQL) | Pipeline, trigger, run or `--var` (`mageml-triggers`) |
| Profile | A named set of connection settings | `io_config.yaml` (`mageml-connect-data`) |
| Secret | A credential stored encrypted, read by name | `mage secrets set`; `{{ mage_secret_var('name') }}` |
| Server | `mage start`: the UI, the API and the scheduler that starts triggered runs | Started for a project, on port 6789 by default |
| Engine | The Rust program that runs pipelines, streams and exported services | Installed with MageML |
| Service | Pipelines exported to run without the server: HTTP API, schedules, streams | `services/<name>/` (`mage service new`) |

Commands that change nothing (`mage pipelines list`, `mage runs list`, `mage triggers list`,
`mage pipelines show`) are the quickest way to see a project's state (`mageml-cli`).

## Words with several meanings

| Word | Meaning in each place |
| --- | --- |
| environment | (1) A **pipeline environment**: a Python environment of the pipeline's own (`environment` in its metadata.yaml). (2) An **R or Rust environment**: the packages or crates of `r/` or `rust/` (`mage r init`, `mage rust init`). (3) A **promotion environment**: dev, staging, prod in `environments.yaml` (`mage promote`). (4) A **service environment**: `services/<name>/environments/<env>.yaml` with that deployment's settings. (5) `ENV`: the server's environment name, which trigger filters use. Say which one. |
| partition | (1) An **execution partition**: the folder a run stores its outputs in (`--execution-partition`). (2) A **pipeline partition**: one period or key a partitioned pipeline processes per run (`mage partitions`, `mageml-backfills-and-partitions`). |
| worker | (1) A **Python worker**: an environment with its own packages, for blocks that need them (`mage workers new`, `python_workers/<name>/`). (2) An **engine worker**: a process the engine starts to run blocks. |
| profile | A section of `io_config.yaml` (`default`, `prod`), not a user profile. |
| test | A `@test` function in a block, run after it; not a pytest test, which tests the project's code outside a run (`mageml-test-pipeline`). |
| template | A block template (a starting file for a block) or a SQL or YAML file's Jinja template (`{{ ... }}`). |
| stream | (1) A **streaming pipeline**. (2) A **stream** of a sync: one table or API endpoint in an integration pipeline's catalog. |
| run | A pipeline run; `mage run` is one way to start one, in the terminal, without the scheduler. |

## Kinds of pipeline

| You need | Pipeline | Built with |
| --- | --- | --- |
| Steps over data that exists, on a schedule or on demand | `python` (batch) | `mageml-build-pipeline` |
| Each message or change within seconds | `streaming` | `mageml-stream-pipeline` |
| A copy of a database or API in another system, kept current | `integration` | `mageml-data-integration` |

## Where each feature is

Every feature, with the skill that teaches it and its documentation page:
[references/features.md](references/features.md). Most features can be used three ways: a
file you write, a `mage` command, and a page of the UI; the skill shows each one that exists.

## Done when

| Claim | Evidence |
| --- | --- |
| You used the right word | Your answer says which meaning you mean: which environment, which partition, which worker |
| You opened the task's skill | The feature map gave the skill, and you opened its SKILL.md before acting |
| You opened few skills | At most three: one for the work, one for the language or system, one for checking it |
| You read the project's state | A read-only command (`mage pipelines list`, `mage runs list`) showed what exists before you changed anything |

## Gotchas

- **"Environment" without saying which** has five meanings here. Ask, or say which one
  you mean, before changing anything.
- **A "test" is a `@test` function in a block**, run with the block. pytest tests are the
  project's own, outside runs.
- **The pipeline type `python` is called Standard in the UI**, and batch in the docs: one
  thing, three names.
- **A block file is not inside a pipeline's folder.** Several pipelines can list one
  file; changing it changes them all (`mageml-reuse-blocks`).
- **`mage run` is not a triggered run**: no scheduler, no timeouts, no approvals (it does
  retry as `retry_config` says). What
  each way of running does: `mageml-architecture`.
- **A profile is a section of `io_config.yaml`**, not a user's profile, and a secret is
  not a variable.
