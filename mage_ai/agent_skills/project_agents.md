## MageML

This repository has a MageML project in `{{project}}`: data and ML pipelines whose blocks are
files in Python, SQL, R or Rust. This section comes from MageML {{version}} (`mage agents
install`), which replaces it on update; write your own instructions outside it.

### How to work on a MageML task

1. **Find the skill.** Skills are step-by-step guides, one per task, in
   `{{skills_dir}}/<skill>/SKILL.md`. Pick one from "Start here" below or from the lists after
   it, and read it before you write or run anything.
2. **Check it is the right one.** Every skill starts with **Use another skill when**: if
   your task is in that table, open the skill it names instead.
3. **Follow its steps in order**, with the commands, file names and keys it gives. Never
   invent a `mage` command, a YAML key or a function: `mage help <command>` shows what exists.
4. **Read its Gotchas before you run anything that writes**: they are the mistakes others
   made, each with its symptom and fix.
5. **Prove the result.** Every skill has a **Done when** table of claims and the evidence
   for each. Produce that evidence: run it, then read what it produced (`mage outputs show
   {{project}} <pipeline> <block>`), not only the exit code.
6. **Report with evidence**: the files you changed, the commands you ran and what they
   printed, each **Done when** claim with its evidence, and what you did not check.

Open at most three skills for a task: one for the work (build, debug, optimize), one for the
language or system it touches, one for checking it (tests, data quality). Read a skill's
`references/` files only when its SKILL.md says to.

### Start here

| The task | Open first | Then |
| --- | --- | --- |
| Build or change a pipeline | `mageml-build-pipeline` | The block language's skill: `mageml-python-blocks`, `mageml-sql-blocks`, `mageml-r-blocks`, `mageml-rust-blocks` |
| A new pipeline from requirements | `mageml-design-pipeline` | `mageml-build-pipeline` |
| A run failed, hung or gave wrong data | `mageml-debug-run` | |
| MageML itself fails (install, server, scheduler, builds) | `mageml-troubleshoot` | |
| A pipeline is slow or runs out of memory | `mageml-optimize-pipeline` | |
| Read from or write to a database, warehouse, bucket or API | `mageml-connect-data` | `mageml-export-data`, then the system's own skill |
| Copy tables or an API into a destination | `mageml-data-integration` | |
| Process messages as they arrive | `mageml-stream-pipeline` | |
| Schedule a pipeline or start it from an API | `mageml-triggers` | |
| Add tests or data rules | `mageml-test-pipeline` | `mageml-data-quality` |
| Check a pipeline or a pull request before it ships | `mageml-review-pipeline` | |
| Train, release, serve or monitor a model | `mageml-design-ml-system` | |
| A word or feature you don't know, or which skill covers it | `mageml-concepts` | |
| Which `mage` command does something | `mageml-cli` | |

### All skills, by area

{{skills}}

### Rules

- **Pipelines and blocks are files.** `pipelines/<pipeline>/metadata.yaml` lists the blocks
  and their upstream blocks; each block's code is a file in a folder named after its type. No
  command creates them. After a change, run `mage pipelines validate {{project}} <pipeline>`.
- **A block shows its own logic**: the query, the join, the computation are in the block's
  file. Don't write a block that only calls a helper function.
- **Every block that produces data has tests**: `@test` functions, one check each, with a
  message that says what is wrong and how many rows. In a stream they run on samples, not on
  live messages: keep samples in `pipelines/<pipeline>/samples/` and run
  `mage service test <service>`.
- **A rerun must not duplicate data**: an exporter replaces what the run owns or upserts by a
  key. Never a plain append.
- **Run it and read the result.** `mage run {{project}} <pipeline>` runs a pipeline and its
  blocks' tests, and records the run; `mage outputs show` prints what a block stored. When a
  run fails, read it before changing code: `mage runs list {{project}}`, then
  `mage logs {{project}} <run_id>`.
- **`mage run` is not production.** Schedules and API triggers also apply retries, approval
  steps and executors; test those with a trigger (`mageml-triggers`).
- **No secrets in files.** Store a password, token or key with
  `mage secrets set {{project}} <name>`; YAML config reads it as
  `{{ mage_secret_var('<name>') }}`, Python blocks as `get_secret_value('<name>')`.
- **Ask first** before a command that writes to a shared destination, deletes data or can't
  be undone.
- After upgrading MageML, run `mage agents install {{project}}` so these skills match it.
