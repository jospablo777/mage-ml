# Agent skills

*Give coding agents MageML's skills: step-by-step guides for building, running, checking and operating pipelines, installed into your project and kept in step with your MageML.*

MageML ships skills for coding agents: one folder per task, in the open
[Agent Skills](https://agentskills.io) format, with a `SKILL.md` that an agent reads before
it works. They cover building pipelines in every block language, connecting data, tests and
data quality, debugging runs, performance, services, streams, ML, operations and the UI: 100
skills in all. Each command and example in them ran on MageML before it shipped.

`mage agents install` copies the skills of the MageML you have into your project, and adds a
section to `AGENTS.md` that tells agents where they are and what each is for.

## Install

```bash
mage agents install my_project
```

```text
✔ MageML 0.9.2 skills in .agents/skills: 100 added
  AGENTS.md created: AGENTS.md
```

The skills go to `.agents/skills/` at the root of the Git repository around the project (or
the project itself), and the section to `AGENTS.md` there. Commit both: everyone who clones
the repository, and every agent that works in it, gets the same skills.

The section is what an agent reads first. It holds, in this order:

| Part | What it tells the agent |
| --- | --- |
| How to work on a MageML task | Find the skill, check it is the right one, follow its steps, read its gotchas, prove the result with the evidence the skill asks for, report with that evidence |
| Start here | The skill to open first for the most common tasks: build, debug, optimize, connect, schedule, test, review |
| All skills, by area | Every skill under its area, in the order work goes: understand, design and build, write blocks, environments, data, systems, streams, tests, running, ML, operations, sharing |
| Rules | What makes a pipeline right: logic in the block, tests on every block, reruns that don't duplicate, no secrets in files |

### What every skill holds

Each skill is one `SKILL.md` an agent can follow literally. The steps differ by task; three
sections are in every skill, under the same headings, so an agent finds them without reading
the whole file:

| Section | Where | What it is for |
| --- | --- | --- |
| Use another skill when | First | A table of neighboring tasks and the skill for each. An agent that opened the wrong skill leaves at once |
| Done when | Before the gotchas | A table of claims and the evidence for each: a command and what it prints, a count, a file. The work is finished when the evidence exists, not when a command exits 0 |
| Gotchas | Last | What goes wrong, each with its symptom, cause and fix |

Between them are the steps, with exact commands, the output success prints, and files that
can be copied whole. Examples in the skills run in MageML's tests, and tables that state how
a library version behaves (pandas 3, Polars 2) are checked against the installed version, so
a skill that goes stale fails a test.

Some agent tools read another folder or instructions file. Repeat the options for each one;
the skills are copied to every folder:

```bash
mage agents install my_project \
  --skills-dir .agents/skills --skills-dir .claude/skills \
  --instructions-file AGENTS.md --instructions-file CLAUDE.md
```

| Option | Default | What it does |
| --- | --- | --- |
| `--root` | The Git repository's root, else the project | The folder that gets the skills and the instructions file |
| `--skills-dir` | `.agents/skills` | Where the skills go, from the root; repeatable |
| `--instructions-file` | `AGENTS.md` | The file that gets the section; repeatable |
| `--force` | off | Also replace skills you edited |

For agents in a web app without a project folder, `mage agents pack --out skills/` writes one
zip per skill to upload.

## Keep them current

Skills describe the MageML that installed them. After an upgrade, install again:

```bash
mage agents check my_project      # exit 1 when the skills are another version's
mage agents install my_project
```

A skill you edited stays as you left it unless you pass `--force`; the command says which.
A skill a newer MageML no longer ships is removed, unless you edited it. Put
`mage agents check` in CI so a stale copy fails the pull request.

## What is in them

```bash
mage agents list
```

lists each skill under its area with what it is for (`--json` for a script). A few to start
with:

| Skill | For |
| --- | --- |
| `mageml-concepts` | MageML's objects and words, and which skill covers each feature |
| `mageml-build-pipeline` | Creating or changing a batch pipeline from its files and running it |
| `mageml-debug-run` | Why a run failed, hung or gave wrong data |
| `mageml-review-pipeline` | A review checklist, each check with the command that proves it |
| `mageml-setup-machine` | A fresh machine, in order, with a check per step |

Agents read at most three skills for a task: one for the work, one for the language or
system, one for checking it. The `AGENTS.md` section says so.

## Your own skills

Skills of your own go in the same folder under another prefix (`shop-load-orders`). MageML
installs and removes only the skills it ships, named `mageml-*`.

Next: [let a coding agent build a pipeline](agent-skills-tutorial.md).
