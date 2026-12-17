---
name: mageml-document-pipeline
description: Writes a pipeline's README from facts the project already holds, in Markdown or Quarto, with images. Use when documenting a pipeline, onboarding someone to it, or a pipeline has no README.
---

# Document a pipeline

A pipeline's README lives in its folder (`pipelines/<pipeline>/README.md`), versions with
it in Git and travels with promotions. Write it from what the project holds, not from
memory, so it matches the pipeline. Guide:
[documentation](https://github.com/jospablo777/mage-ml/blob/main/docs-md/guides/pipelines/documentation.md).

## Use another skill when

| The task | Skill |
| --- | --- |
| A report rendered on a schedule for readers | `mageml-reports` |
| Describe a dataset, its owner and freshness | `mageml-datasets` |
| Docstrings, names and types in block code | `mageml-engineering-practices` |
| Review the pipeline, not describe it | `mageml-review-pipeline` |

## Gather the facts

```bash
mage pipelines show <project> <pipeline>     # blocks, settings in effect, variables, triggers
mage pipelines graph <project> <pipeline>    # the blocks in layers, for the README
mage health <project> <pipeline> --once      # how it runs: success rate, durations
```

Also read: `variable_types` in its `metadata.yaml`, its contracts and monitors, and the
loaders' and exporters' profiles and tables.

## The README

````markdown
# Daily revenue

Revenue per day and segment, for the finance dashboard. Owner: data platform team.

## Inputs and outputs

| | Where | Notes |
| --- | --- | --- |
| Reads | `shop.orders` (PostgreSQL, profile `default`) | One day per run |
| Writes | `analytics.daily_revenue` | The day is replaced on a rerun |

## How it runs

```text
(output of mage pipelines graph)
```

- Trigger `daily` at 06:00 UTC, run variable `day` (a date, required).
- Retries 3 times, 5 minutes apart; alerts the data channel on failure.

## Operate it

- Rerun a day: `mage run <project> daily_revenue --var day=2026-01-31`.
- Backfill: `mage backfills create ...` (one run per day).
- When it fails: check `mage logs`; the source has a lock window at 05:55.
````

- **Write what someone needs at 3 a.m.**: what breaks, how to rerun safely, who owns it.
- **Name tables, profiles and variables exactly**: someone will search for them.
- **Keep it short**: the code and the graph say the rest.

## Formats and images

| Format | File | When |
| --- | --- | --- |
| Markdown | `README.md` | Almost always |
| Quarto | `README.qmd` | Cross-references, callouts; rendered when the server has Quarto (code is shown, not run) |
| Your own HTML | `README.html` | A self-contained export from elsewhere (scripts don't run) |

Images go in the pipeline's folder (`pipelines/<pipeline>/images/flow.png`), linked with a
relative path; **Add image** in the editor puts them there. Charts: save them as PNG or SVG
first.

The UI shows the README under **Documentation** in the pipeline's navigation, with an
editor and a live preview (`mageml-guide-ui`).

## Done when

| Claim | Evidence |
| --- | --- |
| Every fact comes from the project | Each table, schedule and variable in the README matches `mage pipelines show <project> <pipeline>` |
| It answers the 3 a.m. questions | It says what the pipeline writes, how to rerun a period safely, what usually breaks and who owns it |
| The commands work | Each command in the README was run once as written |
| It shows in the UI | The pipeline's **Documentation** page renders it, images included |

## Gotchas

- **One README per pipeline**, up to 1 MB: with both `README.md` and `README.qmd`, the
  Markdown one shows.
- **Images only from inside the pipeline's folder**, up to 10 MB.
- **A README that repeats the code goes stale**: describe purpose, inputs, outputs and
  operations; link to the code for the rest.
