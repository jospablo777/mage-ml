---
name: mageml-dev-fix-ci
description: Finds why MageML's CI failed and fixes the cause with a test, reproducing the failing job locally. Use when a GitHub Actions run of build_and_test fails, a test passes locally and fails in CI, or a job hangs or times out.
---

# Fix a failing CI run

CI is `.github/workflows/build_and_test.yml`. Its rules and every failure it has had, with
the cause and the rule that prevents it, are in `docs/development/ci.md`: read its
"Failures and their causes" tables first. Most failures are there already.

## Use another skill when

| The task | Skill |
| --- | --- |
| The failure is a real bug in MageML | `mageml-dev-fix-bug` |
| CI of a project that uses MageML | `mageml-ci-cd` |
| A release workflow | `mageml-dev-release` |
| A command's generated files are stale | `mageml-dev-change-cli` |
| A skill test fails | `mageml-dev-write-skill` |

## 1. Find the first error

```bash
gh run list --branch <branch> --limit 3
gh run view <run_id> --json jobs --jq '.jobs[] | select(.conclusion=="failure") | .name'
gh run view <run_id> --log-failed | grep -E "FAILED|Error|E   " | head -40
```

- Read the first error of the failed job, not the last line: later errors often follow
  from it.
- `--log-failed` needs the run to have finished; for a running run, fetch one job's log:
  `gh api repos/<owner>/<repo>/actions/jobs/<job_id>/logs`.
- Integration jobs print each test (`-v`); a timeout ends with the test's stack.

## 2. Classify it

| Looks like | Usually |
| --- | --- |
| Fails in one Python version only, or only in the full suite | State left by an earlier test, ordering, a dependency's version |
| Passes locally, fails in CI | Timing on a loaded runner, a path (CI is Linux), a missing service or package |
| `skipped:` failing the run | A test skipped in CI: every service and package is there, so a skip is a failure (`integration_tests/check_no_skips.py`) |
| A job stopped at its time limit | A wait without a deadline, or a cold Rust build (`warm:` steps) |
| Lint, `uv lock --check`, clippy | A generated or locked file not updated: `scripts/dev/prepush.py` finds most |
| Packaging: a source changed under an unchanged version | Bump the package's version (`scripts/release/unchanged_sources.py` names it) |

## 3. Reproduce locally

```bash
uv run --no-sync python -m pytest <the failing test> -q                    # unit
make -C integration_tests test SERVICES="<services>" TESTS=<folder>        # integration
```

`scripts/dev/prepush.py` prints the `SERVICES` each integration folder needs. Run the same
Python version as the job when the failure is version specific. A test that fails only
under load can be run many times in CI with the hunt workflows (`stream_hunt.yml`).

## 4. Fix the cause, with a test

A CI failure is a bug like any other: the fix comes with a test that fails without it
(`mageml-dev-fix-bug`). Don't retry a flaky test until it passes, raise a timeout, or add a
skip: find what it waits for. A new kind of failure goes into `docs/development/ci.md`'s
tables with its cause and rule.

## Done when

| Claim | Evidence |
| --- | --- |
| The first error was found | The failing job, step and first error line are quoted |
| It was reproduced or explained | The failure happened locally under CI's conditions, or the log shows why it can't |
| The cause is fixed, with a test | A test fails without the fix; a retry or a longer timeout alone is not a fix |
| The run is green | A new run of the workflow passes every job, with no test skipped |
| It is recorded | `docs/development/ci.md` has the failure, its cause and the rule that prevents it |

## Gotchas

- **Pushing again cancels the running run** on branches (`cancel-in-progress`): batch fixes
  instead of pushing each one while a long integration group runs.
- **The cache is shared and limited**: a changed lock or Rust feature set means cold builds
  until the cache is saved again.
- **macOS-only failures** don't happen in CI (Linux runners); some tests assume GNU tools'
  messages.
