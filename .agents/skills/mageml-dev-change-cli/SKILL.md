---
name: mageml-dev-change-cli
description: Adds or changes a mage command with its help, examples, Rust command list and generated docs. Use when adding a mage command or option, changing its output or exit codes, or a CLI reference test fails.
---

# Add or change a `mage` command

`mage` starts `mage_ai/cli/launch.py`: help and a few read commands go to the Rust front
end (`rust/mageml_cli`, the `NATIVE` list), everything else to the Python CLI (typer, in
`mage_ai/cli/`). Help, completions and the docs' CLI pages are generated from the commands,
so a change touches several files.

## Use another skill when

| The task | Skill |
| --- | --- |
| Use the `mage` command in a project | `mageml-cli` |
| A bug in a command | `mageml-dev-fix-bug` |
| CI fails after the change | `mageml-dev-fix-ci` |
| A skill that names the command | `mageml-dev-write-skill` |
| A release that ships the command | `mageml-dev-release` |

## 1. Write the command

- Put it in the module of its area (`mage_ai/cli/<area>.py`), registered on `app` or a
  sub-app (as `triggers` groups its commands), and imported by `mage_ai/cli/main.py`.
- **Set the project before importing MageML's models**: call the area's setup
  (`_project(...)`, `set_repo_path`) first, then import what opens the database, then open
  it (`database_manager.run_migrations(...)`, `db_connection.start_session()`) when the
  command reads runs or triggers. `mage_ai/tests/cli/test_database_binding.py` checks the
  import order; test the command in a fresh process too.
- **Output for people and scripts**: plain lines by default, `--json` with documented keys;
  errors on stderr through `mage_ai.cli.messages.error(...)` with what to do next.
- **Exit codes mean something**: 0 done, 1 the thing checked is wrong or failed, 2 bad
  usage or refused; say which in the help when scripts rely on them.
- Help text in the docstring and option help: what it does, in plain words, no internal
  names.

## 2. Add it to the reference

| File | What to do |
| --- | --- |
| `mage_ai/cli/reference.py` | Put the command in its page's list (`PAGES`) so it gets a docs page |
| `mage_ai/cli/examples.yaml` | One example with real output recorded in a fresh project (`mage init demo`); `runs: true` when the test can run it again |
| `rust/mageml_cli/src/main.rs` (`NATIVE_TOP`) and `launch.NATIVE` | Only for a command the Rust front end answers itself; a test keeps both lists equal |

## 3. Generate and check

```bash
uv run --no-sync python scripts/cli/write_commands_json.py   # rust/mageml_cli/commands.json
uv run --no-sync python scripts/docs/cli_reference.py        # docs/cli/*.mdx
uv run --no-sync python scripts/docs/export_markdown.py      # docs-md/
uv run --no-sync python -m pytest mage_ai/tests/cli -q
```

- A command that reads or changes API state: record the contracts
  (`.venv/bin/python scripts/contracts/record.py`) and run `mage_ai/tests/api/contracts`.
- Rust front end changes: `cargo fmt`, `cargo clippy --all-targets -- -D warnings`,
  `cargo test` in `rust/mageml_cli`.
- Skills that mention the command must still be right: `mage_ai/tests/agent_skills` fails on
  a `mage` command or option that doesn't exist (`mageml-dev-write-skill`).
- Then `uv run --no-sync python scripts/dev/prepush.py`.

## Done when

| Claim | Evidence |
| --- | --- |
| The command works from the outside | In a fresh project (`mage init demo`), the command prints what its help says, and exits with the documented code |
| It is in the reference | `mage help <command>` shows it with an example, and the generated docs page exists |
| The generated files are current | `scripts/cli/write_commands_json.py` and `scripts/docs/cli_reference.py` ran, and their output is committed |
| Scripts can read it | `--json` prints documented keys, covered by a test |
| Nothing that names it broke | `uv run --no-sync python -m pytest mage_ai/tests/agent_skills mage_ai/tests/cli -q` passes |
| The pre-push check passes | `uv run --no-sync python scripts/dev/prepush.py` exits 0 |

## Gotchas

- **`uv run --with <pkg> mage ...`** works because the launcher re-executes itself in the
  overlay's Python; a command that spawns Python should use `sys.executable`, not `python`.
- **Typer turns `_` into `-`** in command names: `clean_cached_variables` is
  `clean-cached-variables`.
- **Changing output breaks scripts and skills**: grep `.agents/skills`, `docs` and
  `mage_ai/cli/examples.yaml` for the old text, and change them in the same commit.
