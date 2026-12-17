---
name: mageml-triage-project
description: Finds what is broken in a project right now and in what order to fix it, from the terminal. Use when asked what is failing, after an incident, on taking over a project, or before a release.
---

# Triage a project

Answer "what is broken now, and what first" with commands that read state and change nothing,
then hand each problem to the skill that fixes it.

## Use another skill when

| The task | Skill |
| --- | --- |
| One run failed and you know which | `mageml-debug-run` |
| MageML itself is broken | `mageml-troubleshoot` |
| Judge one pipeline's design and safety | `mageml-review-pipeline` |
| The disk is full | `mageml-free-disk-space` |
| Regular upkeep, not an incident | `mageml-maintain-project` |

## 1. Is MageML itself running?

```bash
mage status <project>       # server, scheduler and its heartbeat, runs, database, engine
mage doctor <project>       # what MageML needs is in place
```

A scheduler that is off, or whose heartbeat is old, means no scheduled run starts at all: fix
it first (`mageml-troubleshoot`, `mageml-run-server`).

## 2. Which pipelines fail?

```bash
mage pipelines list <project>                  # type, blocks, active triggers, last run
mage pipelines list <project> --json
mage runs list <project> --status failed       # failed runs, newest first
```

```text
PIPELINE               TYPE         BLOCKS  TRIGGERS    LAST RUN
amplitude_to_postgres  integration  2       1/1 active  completed (run 7)
orders_daily           python       5       1/1 active  failed (run 41)
```

For each pipeline with an active trigger:

```bash
mage health <project> <pipeline> --once        # exits 3 when failing or degraded
```

```text
two_pandas: HEALTHY
Runs (oldest to newest; + completed, x failed, > running, / cancelled):
  +++
Success: 100% over 7 days, 100% over 30 days
Duration: p50 1s, p95 2s
Failing blocks (30 days):
  none
```

`health` shows the 30-day strip, success rates, p50 and p95 durations, the blocks that failed
with their last error, and the triggers. In a loop over pipelines, its exit code (0 or 3) is
the verdict; `--json` gives documented keys.

## 3. Rank and hand over

| First | Why | Skill |
| --- | --- | --- |
| Scheduler down, database or disk problems | Everything else depends on them | `mageml-troubleshoot` |
| Failing pipelines with consumers downstream (datasets, after-run triggers) | Bad or missing data spreads | `mageml-debug-run` |
| Stale partitions or missed SLAs | Data late for its readers | `mageml-backfills-and-partitions`, `mageml-monitor-and-alert` |
| Data quality alerts, quarantined rows | Data wrong rather than late | `mageml-data-quality` |
| Degraded pipelines (slower, flaky) | Fix before they fail | `mageml-optimize-pipeline`, `mageml-robustness` |
| Pipelines that never ran or have no active trigger | Maybe dead code | Ask the owner before deleting |

Report each problem as: the pipeline, the symptom (with the command that shows it), the
likely cause, the skill or fix, and whether data needs repair after the fix
(`mageml-repair-data`).

## In the terminal, interactively

`mage tui` shows every pipeline at a glance with its state, last runs and 7-day success, and
refreshes; it needs a terminal, so agents use the commands above instead.

## Done when

| Claim | Evidence |
| --- | --- |
| MageML's own state is known | `mage status <project>` and `mage doctor <project>` were read: server, scheduler, database and disk |
| Every failing pipeline is listed | `mage runs list <project> --status failed` and `mage health <project> <pipeline> --once` for each |
| The order is argued | Each problem has its reason for its place: what depends on it, who reads its data |
| Each problem has an owner skill | The list names the skill that fixes each one |
| Nothing was changed | Only commands that read state were run |

## Gotchas

- **Health reads the database the command points at**: confirm with `mage config` that it is
  the production one.
- **Runs started with `mage run` show under the pipeline's "Command line" trigger**, not as
  scheduled runs.
