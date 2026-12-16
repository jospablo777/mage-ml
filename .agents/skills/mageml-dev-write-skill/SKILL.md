---
name: mageml-dev-write-skill
description: Adds or changes a skill in MageML's .agents/skills, tested and shipped with the package. Use when writing a new mageml- skill, fixing one, or changing MageML behavior that a skill describes.
---

# Write or change a MageML skill

Skills teach coding agents to use MageML. They ship in the package (`mage agents install`
copies them into users' projects), so a wrong command in a skill becomes a wrong command in
every project. Everything in a skill ran here first.

## 1. Pick the name and scope

- The name states the task: mageml-optimize-pipeline rather than mageml-performance. Some
  agent tools list skills by name only. Lowercase, hyphens, at most 64 characters, prefix
  mageml- (mageml-dev- for skills about changing MageML itself; those are never installed).
- One task per skill. A fact lives in one skill; others name it in backticks
  (`` `mageml-duckdb` ``). A system (database, queue) gets a skill when MageML has three or more
  surfaces for it (profile, SQL blocks, Python, R, Rust, sync, stream); otherwise it is a file
  in a hub skill's `references/`.

## 2. Run it before writing it

Work in a scratch project, never the repository's projects or the dev database:

```bash
export MAGE_DATA_DIR=/tmp/skill/.data MAGE_DATABASE_CONNECTION_URL=sqlite:////tmp/skill/mage.db
mage init /tmp/skill/shop
```

Run every command, config key and code example the skill will show; copy error messages
exactly into its gotchas. A bug found on the way is fixed with a test that fails without the
fix, and registered (the next free I-number) before the skill is committed.

## 3. Write SKILL.md

```markdown
---
name: mageml-<task>
description: <What it does, at most 110 characters.> Use when <the words a user says>.
---
```

- Description: at most 250 characters; the first sentence is the line `AGENTS.md` shows; no
  `<`, no `": "` and no `" #"` (YAML and one tool's renderer break on them).
- Body under 500 lines: when to use it (and which skill instead), the steps with their commands
  and files, examples that run as written, how to check the result, gotchas with their error
  text. For a feature, each way to use it: the file and keys, the `mage` command, the UI path.
- Code examples keep their logic in the block (no block that only calls a helper), one check
  per `@test` with an assertion message that says what was expected and what came.
- Details go to `references/<topic>.md`, one level deep, each linked from SKILL.md.
- Plain technical prose: no em dashes, no agent product names (database cursors are fine).
- Outside sources: read the license, use ideas not text, cite them in a "Sources" line.

## 4. Test and register

```bash
uv run --no-sync python scripts/agents/write_agents_md.py
uv run --no-sync python -m pytest mage_ai/tests/agent_skills -q
MAGE_TEST_CLI_EXAMPLES=1 uv run --no-sync python -m pytest mage_ai/tests/agent_skills/test_agents_cli.py -q
```

- The format test checks the front matter, length, links, product names, em dashes, that
  every `mage` command and option exists, that Python examples compile, and that every skill
  named exists. Naming a planned skill means adding it to `NOT_YET_WRITTEN` in
  `mage_ai/tests/agent_skills/test_skills.py`; writing it means taking it out.
- A P1 skill gets a test in `test_agents_cli.py` that runs its examples as written, as
  `DuckdbExampleTest` does.
- `AGENTS.md`'s table is written by the script; never edit it by hand.

## 5. Keep skills true

A change to how MageML behaves updates the skills that describe it in the same commit:
`grep -rn "<old behavior or command>" .agents/skills` before committing. A renamed command
updates every skill (the command test fails otherwise). A renamed skill is retired from
installed projects by `mage agents install` on the next upgrade.

Done when: the scope holds, everything ran here, tests pass, `AGENTS.md` is regenerated, and
the plan's status table records it.
