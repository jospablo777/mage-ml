# AGENTS.md

MageML runs data and ML pipelines whose blocks are files in Python, SQL, R and Rust. This
repository is MageML itself: the Python package (`mage_ai/`), the Rust engine
(`mage_ai/pipeline_services/service/`), the `mage` command's Rust front end
(`rust/mageml_cli/`), ColumnAtlas (`rust/column_atlas/`), the frontend
(`mage_ai/frontend/`) and the docs (`docs/`).

## Skills for using MageML

Step-by-step guides for working with MageML are in `.agents/skills/`, one folder per skill in
the open Agent Skills format (agentskills.io). Before a task that uses MageML (building or
running a pipeline, a block, a connector, a service), open `.agents/skills/<skill>/SKILL.md`
for the skill that matches it and follow it. Read a skill's `references/` only when its
SKILL.md says to. The same skills ship with MageML: `mage agents install <project>` puts them
in a user's project.

| Skill | What it does |
| --- | --- |
| `mageml-build-pipeline` | Creates or changes a MageML batch pipeline through its files (pipelines/<name>/metadata.yaml and one file per block), wires which block feeds which, then validates and runs it. |
| `mageml-cli` | Uses the mage command to find the right subcommand and its options, read a project's state (pipelines, runs, logs, triggers, settings, health) as text or JSON, and script MageML with exit codes. |
| `mageml-debug-run` | Finds why a MageML pipeline run failed, was slow or gave wrong data, from the run's blocks, logs, run record and what changed since a good run, then fixes it and reruns only what is needed. |
| `mageml-python-blocks` | Writes the code of MageML Python blocks of every type (data loader, transformer, data exporter, custom, sensor, conditional, callback, dynamic) with MageML's decorators, inputs, outputs and tests, in pandas or Polars. |

## Changing MageML

Set up with `make dev_env` (uv, the versions in `uv.lock`), then run commands with
`uv run --no-sync`. Before a commit:

- Python: `.venv/bin/pre-commit run --files <changed files>` (ruff, isort), then the tests the
  change touches: `uv run --no-sync python -m pytest <tests> -q`.
- Rust (engine or CLI): `cargo fmt`, `cargo clippy --all-targets -- -D warnings` and
  `cargo test` in the crate's folder.
- Docs: after editing `docs/`, run `uv run --no-sync python scripts/docs/export_markdown.py`
  and commit `docs-md/` with it. After changing a `mage` command, run
  `scripts/cli/write_commands_json.py` and `scripts/docs/cli_reference.py`.
- Frontend: rebuild both `yarn export_prod` and `yarn export_prod_base_path` in
  `mage_ai/frontend/` and commit both builds.
- Before pushing: `uv run --no-sync python scripts/dev/prepush.py`.

## Rules

- A change to how MageML behaves updates the skills that describe it, in the same commit;
  `mage_ai/tests/agent_skills/` checks their format and that every `mage` command in them
  exists.
- Every fix comes with a test that fails without it.
- No attribution lines for tools or assistants in commits or pull requests.
- Docs and skills are plain and technical; no em dashes.
