---
name: mageml-dev-write-skill
description: Adds or changes a skill in MageML's .agents/skills, tested and shipped with the package. Use when writing a new mageml- skill, fixing one, or changing MageML behavior that a skill describes.
---

# Write or change a MageML skill

Skills teach coding agents to use MageML. They ship in the package (`mage agents install`
copies them into users' projects), so a wrong command in a skill becomes a wrong command in
every project. Everything in a skill ran here first.

## Use another skill when

| The task | Skill |
| --- | --- |
| Use a skill in a project, or install them | `mageml-concepts`, `mageml-cli` |
| The behavior a skill describes is wrong in MageML | `mageml-dev-fix-bug` |
| A skill names a command that changed | `mageml-dev-change-cli` |
| The skill tests fail in CI | `mageml-dev-fix-ci` |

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
- Three sections every skill has, under these headings, so an agent finds them in the same
  place in each one (a test checks them):

  | Section | Where | Holds |
  | --- | --- | --- |
  | `## Use another skill when` | After the introduction | A table of neighboring tasks and the skill for each, so an agent that opened the wrong skill leaves at once |
  | `## Done when` | Before the gotchas | A table of claims and the evidence for each: a command and what it prints, a count, a file. "It runs" is not a finish line; "the count is unchanged after a second run" is |
  | `## Gotchas` | Last | What goes wrong, each with its symptom (the error text when there is one), its cause and its fix |

- Write for an agent that follows the text literally: exact commands, what success prints,
  complete files it can copy, and no step that needs a guess.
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

- The format test checks the front matter, length, links, product names, em dashes, the
  three sections, that every `mage` command and option exists, that Python examples
  compile, and that every skill named exists. Naming a planned skill means adding it to `NOT_YET_WRITTEN` in
  `mage_ai/tests/agent_skills/test_skills.py`; writing it means taking it out.
- A P1 skill gets a test in `test_agents_cli.py` that runs its examples as written, as
  `DuckdbExampleTest` does.
- `AGENTS.md`'s table is written by the script; never edit it by hand.

## 5. Keep skills true

A change to how MageML behaves updates the skills that describe it in the same commit:
`grep -rn "<old behavior or command>" .agents/skills` before committing. A renamed command
updates every skill (the command test fails otherwise). A renamed skill is retired from
installed projects by `mage agents install` on the next upgrade.

## Done when

| Claim | Evidence |
| --- | --- |
| Everything in it ran here | Each command and example was run in a scratch project, and the output it quotes is the output it printed |
| The format holds | `uv run --no-sync python -m pytest mage_ai/tests/agent_skills -q` passes |
| It is registered | The skill is in one area of `mage_ai/agent_skills/areas.yaml` and in `mageml-concepts`' feature map, and `AGENTS.md` was regenerated |
| A claim that can go stale is pinned | Version-specific behavior (a library's defaults, a command's output) has a test that fails when it changes |
| A literal reader succeeds | Following only the skill's text, in order, reaches its finish line |

## Gotchas

- **A description over 110 characters in its first sentence** fails the format test: it
  is the line `AGENTS.md` shows.
- **A `mage` command that doesn't exist fails the command test**, also in prose: a
  phrase that puts another word after `mage` as if it were a command must name a real one.
- **A Python example that doesn't compile** fails the test, fragments included: show a
  whole function, or use a `text` block for a fragment.
- **An example that was never run is wrong sooner or later.** The pandas, Polars, Rust
  and ML skills' examples run in tests (`test_skill_examples.py`, `integration_tests`);
  add yours.
- **A fact in two skills goes stale in one.** Keep it in one skill and name that skill
  from the others.
- **Text from a book or a site** needs its license read first: ideas in your own words,
  with the source cited, never copied passages.
