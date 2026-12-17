---
name: mageml-ci-cd
description: Checks a MageML project in CI without a server, with commands whose exit codes gate a pull request. Use when setting up CI for a project, choosing what a pull request must pass, or deploying services from CI.
---

# Check a project in CI

Every check below runs from the command line with no MageML server, against a throwaway
metadata database, and exits non-zero when it finds a problem. A pull request passes when
they all exit 0.

## Use another skill when

| The task | Skill |
| --- | --- |
| What to test in a pipeline | `mageml-test-pipeline` |
| Branches, commits and what to ignore | `mageml-version-control` |
| Deploy after the checks pass | `mageml-promote-pipeline`, `mageml-operate-service` |
| Breaking changes to contracts | `mageml-data-quality` |
| Fix MageML's own CI | `mageml-dev-fix-ci` (in MageML's repository) |
| A review by a person | `mageml-review-pipeline` |

## The checks

| Command | Exit code | Catches |
| --- | --- | --- |
| `mage pipelines validate <project> <pipeline>` | 1 on a problem | Missing upstream blocks, cycles, missing files, syntax errors, missing decorators |
| `mage run <project> <pipeline> --var day=2026-01-31` | 1 when a block or `@test` fails, 2 when the run is refused (a missing or wrong variable) | Code that fails, checks that fail |
| `mage golden compare <project> <pipeline>` | 1 when an output differs from `golden/<pipeline>.yaml` | Changed results (record with `mage golden record`) |
| `mage verify-fusion <project> <pipeline> --yes` | 1 when fused and block-by-block outputs differ, 2 when it cannot run | Blocks whose outputs change when fused |
| `mage contract-compat <project> <contract> --base origin/main` | 1 on a breaking change without a major version, 2 when it cannot compare | Contract changes that break consumers |
| `mage rust build <project>` | 1 on a compile error | Rust blocks that don't build |
| `mage agents check <project>` | 1 when the skills or AGENTS.md section are not the installed MageML's | Stale agent skills |
| `mage doctor` | 1 when something must be fixed | Environment problems |
| `mage service check --affected --locked` | 1 when a changed service cannot build or its lock is stale | Services touched by the change |

## A GitHub Actions workflow

```yaml
name: pipelines
on: [pull_request]
jobs:
  check:
    runs-on: ubuntu-latest
    env:
      MAGE_DATABASE_CONNECTION_URL: sqlite:///${{ runner.temp }}/mage.db
      MAGE_DATA_DIR: ${{ runner.temp }}/mage_data
    steps:
      - uses: actions/checkout@v5
        with: {fetch-depth: 0}            # contract-compat compares with origin/main
      - uses: astral-sh/setup-uv@v6
      - run: uv venv && uv pip install "mage-ml==<the version the project runs>"
      - name: Validate and run every pipeline
        run: |
          for pipeline in $(uv run mage pipelines list shop --json | jq -r '.pipelines[].pipeline'); do
            uv run mage pipelines validate shop "$pipeline"
            uv run mage run shop "$pipeline" --var day=2026-01-31
            if [ -f "shop/golden/$pipeline.yaml" ]; then uv run mage golden compare shop "$pipeline"; fi
          done
      - run: for c in shop/contracts/*.yaml; do uv run mage contract-compat shop "$(basename "$c" .yaml)" --base origin/main; done
      - run: uv run mage agents check shop
```

- **A throwaway metadata database** (`MAGE_DATABASE_CONNECTION_URL` to a SQLite file in the
  runner's temp folder) and **data folder** (`MAGE_DATA_DIR`): CI never touches a real
  server's runs.
- **Point the runs at test data**: a CI profile in `io_config.yaml` (a service container,
  a DuckDB file, sampled data from `mage data sample`), chosen by an environment variable
  in `data_provider_profile`. Never production.
- Pin MageML to the version the servers run; install the project's extras the pipelines
  need (`mage-ml[postgres]`).

## Services

`mage service ci --project <project> --deploy prod=main` (or `prod=tag:v*`) writes a
workflow that checks the services a pull request touches and deploys them by rule
(`mageml-export-service`).

## Cache what is slow

| Slow part | Cache |
| --- | --- |
| Python packages | `astral-sh/setup-uv` with `enable-cache: true` |
| Rust block builds | `~/.cache/mage/rust/target`, keyed on `rust/Cargo.lock` |
| R packages | The R library folder, keyed on `r/rv.lock` |

## Done when

| Claim | Evidence |
| --- | --- |
| Every check runs without a server | The workflow sets a throwaway `MAGE_DATABASE_CONNECTION_URL` and starts no `mage start` |
| A broken pipeline fails the pull request | A branch with a failing `@test` turns the workflow red |
| Runs touch test data only | The CI profile points at a service container or test database, never production |
| Results are compared | `mage golden compare` runs for pipelines that have a golden file |
| The versions are the servers' | MageML is pinned to the servers' version, and the lock files are the committed ones |
| The slow parts are cached | Python packages, Rust builds and the R library are cached on their lock files |

## Gotchas

- **`verify-fusion` and `mage run` execute the pipeline**: their exports, model
  registrations and API calls happen, twice for `verify-fusion`. Run them against test
  targets.
- **A golden file records exact outputs**: record it from data the CI run reproduces
  exactly, or it fails on every run.
- **Without `fetch-depth: 0`** the checkout has no `origin/main`, and `contract-compat`
  cannot compare.
- **Secrets in CI** come from the CI's secret store as environment variables, read by
  `env_var()` in profiles.
