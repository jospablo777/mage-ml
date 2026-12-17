---
name: mageml-dev-fix-bug
description: Fixes a bug in MageML itself with a test that fails without the fix, and the checks per area. Use when changing MageML's code to fix wrong behavior, a crash or a misleading message.
---

# Fix a bug in MageML

## Use another skill when

| The task | Skill |
| --- | --- |
| The bug is in a project's pipeline, not in MageML | `mageml-debug-run` |
| MageML misbehaves and the cause is a setting | `mageml-troubleshoot` |
| CI is red | `mageml-dev-fix-ci` |
| The fix changes a `mage` command | `mageml-dev-change-cli` |
| The fix changes what a skill says | `mageml-dev-write-skill` |
| How MageML's parts fit together | `mageml-architecture` |

## 1. Reproduce it from the outside first

Run what the user ran: the `mage` command, the API call, the pipeline. Use a scratch
project so nothing touches real data:

```bash
export MAGE_DATA_DIR=$(mktemp -d) MAGE_DATABASE_CONNECTION_URL=sqlite:///$(mktemp -d)/mage.db
export DISABLE_AUTO_BROWSER_OPEN=1
uv run --no-sync mage init scratch && cd scratch
```

Note the exact output. A bug report that says "it fails" becomes a test only once you have
the input and the wrong output.

## 2. Write the test that fails

| The bug is in | Test with |
| --- | --- |
| A function | A unit test beside its module's tests in `mage_ai/tests/` |
| A `mage` command | `typer.testing.CliRunner`, or a subprocess when state matters (a fresh process has no database session, no imports) |
| A run of a pipeline | A pipeline made in the test (`Pipeline.create`, `Block.create`) run through `ExecutorFactory` or `trigger_pipeline` |
| A service, a database, a broker | `integration_tests/<area>`, with the service from `integration_tests/compose.yaml` |
| Rust (engine, CLI, block SDK) | `#[test]` in the crate |
| The UI | Playwright in `mage_ai/frontend/tests` |

- Name it by behavior (`test_a_wrong_password_says_so`) and comment what failed before.
- **Run it without the fix and see it fail**, for the reason the bug gives:
  `git stash push <fixed file>`, run, `git stash pop`.
- Tests write only under temporary folders, never wait without a deadline, and change no
  shared state (`docs/development/ci.md`, Writing tests).

## 3. Fix the cause

- Fix where the wrong value is made, not where it shows. A message that hides an error
  (a crash inside an error handler) is a bug of its own.
- Keep the fix small; note any other problem you find instead of widening the change.
- A comment says why the code is as it is when that isn't obvious: the case that failed.

## 4. Check the area

| Area | Before committing |
| --- | --- |
| Python | `.venv/bin/pre-commit run --files <files>` (ruff, isort); the tests of the area: `uv run --no-sync python -m pytest <tests> -q` |
| Rust | `cargo fmt`, `cargo clippy --all-targets -- -D warnings`, `cargo test` in the crate |
| Frontend | `yarn export_prod` and `yarn export_prod_base_path` in `mage_ai/frontend/`; commit both builds |
| A `mage` command | `mageml-dev-change-cli` |
| Docs | Edit `docs/`, then `uv run --no-sync python scripts/docs/export_markdown.py`; commit `docs-md/` |

Then the area's wider suite, and before pushing `uv run --no-sync python scripts/dev/prepush.py`,
which runs the generated-file checks and prints the integration folders the change touches.

## 5. Update what describes the behavior

A change to how MageML behaves updates, in the same commit, the docs page and every skill
that describes it (`mageml-dev-write-skill`), then
`uv run --no-sync python scripts/agents/write_agents_md.py`. Search for the old behavior:

```bash
grep -rn "<old flag or message>" docs .agents/skills mage_ai/cli
```

## 6. Commit

One fix per commit: what was wrong, how it showed, what changed. No attribution lines for
tools or assistants. CI must stay green: `mageml-dev-fix-ci` when it isn't.

## Done when

| Claim | Evidence |
| --- | --- |
| The bug was reproduced first | The steps and the wrong output are written down, from a scratch project |
| A test fails without the fix | The new test was run on the unfixed code and failed for the bug's reason |
| It passes with the fix | The test and the area's tests pass |
| The cause was fixed | The change is where the wrong value is made, and it is small |
| What describes the behavior is current | Docs, `docs-md/` and the skills that mention it are updated in the same commit |
| The area's checks pass | The table of step 4 for the area, then `scripts/dev/prepush.py` |

## Gotchas

- **A test that passes without the fix proves nothing.** Stash the fix
  (`git stash push <file>`), run the test, see it fail, then `git stash pop`.
- **Scratch runs from the repository root use the development database.** Set
  `MAGE_DATA_DIR` and `MAGE_DATABASE_CONNECTION_URL` to a temporary folder first.
- **`mage start` opens a browser.** Start scratch servers with
  `DISABLE_AUTO_BROWSER_OPEN=1`.
- **A fix in a package with an unchanged version doesn't ship**: bump the package's
  version when its sources change (`mageml-dev-release`).
- **A flaky test is a bug too**: find the race or the leftover state; don't retry it
  or skip it.
