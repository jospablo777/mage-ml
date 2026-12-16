## MageML

This repository has a MageML project in `{{project}}`: data and ML pipelines whose blocks are
files in Python, SQL, R or Rust. This section comes from MageML {{version}} (`mage agents
install`), which replaces it on update; write your own instructions outside it.

### Skills

Step-by-step guides for MageML tasks are in `{{skills_dir}}/`, one folder per skill in the open
Agent Skills format. Before a MageML task, open `{{skills_dir}}/<skill>/SKILL.md` for the skill
that matches it and follow it. Read a skill's `references/` files only when its SKILL.md says
to. Open at most three skills for a task: one for the work (build, debug, optimize, ...), one
for the language or system it touches, and one for checking it (tests, data quality).

| Skill | What it does |
| --- | --- |
{{skills}}

### Rules

- Pipelines and blocks are files: `pipelines/<pipeline>/metadata.yaml` lists the blocks and
  their upstream blocks; each block's code is a file in a folder named after its type. No
  command creates them. After a change, run `mage pipelines validate {{project}} <pipeline>`.
- `mage run {{project}} <pipeline>` runs a pipeline and its blocks' tests, and records the run.
  When a run fails, read it before changing code: `mage runs list {{project}}`, then
  `mage logs {{project}} <run_id>`.
- Never write a password, token or key into a project file. Store it with
  `mage secrets set {{project}} <name>`; YAML config reads it as
  `{{ mage_secret_var('<name>') }}`, Python blocks as `get_secret_value('<name>')`.
- `mage help <command>` shows a command's options and examples; trust it over memory.
- After upgrading MageML, run `mage agents install {{project}}` so these skills match it.
