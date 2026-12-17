---
name: mageml-review-pipeline
description: Reviews or audits a pipeline or pull request with a checklist, each check with its evidence command. Use when reviewing a pipeline change, auditing a project before production, or listing a pipeline's risks.
---

# Review a pipeline

A review finds what will go wrong in production before it does. Each item below has the
evidence to look at; write down what the evidence showed, not what the code seems to do.

## Use another skill when

| The task | Skill |
| --- | --- |
| Design a pipeline that doesn't exist yet | `mageml-design-pipeline` |
| Fix what the review found: writes, tests, guards | `mageml-export-data`, `mageml-test-pipeline`, `mageml-robustness` |
| A run already failed | `mageml-debug-run` |
| The whole project's state, not one pipeline | `mageml-triage-project` |
| Access, secrets and exposure of the server | `mageml-secure-project` |
| Gate a pull request on these checks | `mageml-ci-cd` |
| Review a model's quality | `mageml-evaluate-model` |

## Before reading code

```bash
mage pipelines validate <project> <pipeline>    # upstreams exist, no cycle, decorators and syntax
mage pipelines show <project> <pipeline>        # blocks, settings, triggers, variables
mage health <project> <pipeline>                # 30 days of runs: failures, durations, retries
mage run <project> <pipeline> --var day=<day>   # it runs, and its @test checks pass
```

For a pull request, `mage preview <project> <pipeline>` shows what the changed code does
to the data against the last run, block by block.

## The checklist

| # | Check | Evidence | Fails when |
| --- | --- | --- | --- |
| 1 | Reruns change nothing | Run the same day twice, count the destination per day before and after | Counts grow: an `append` with no delete or key (`mageml-export-data`) |
| 2 | Write policies are chosen, not defaulted | `grep -rn -e if_exists -e export_write_policy -e WritePolicy data_exporters transformers pipelines/<pipeline>` | Python `export()` with no `if_exists` (replace) on a table that should keep history; SQL blocks with the default `append` |
| 3 | Loads are complete | `mage logs <project> <run> --grep "more than its limit"`; `MAGE_SQL_ROW_LIMIT_POLICY` in the deployment | A SQL `load()` over 10,000,000 rows is cut with a warning unless `limit=` is set; set the policy to `error` in production |
| 4 | Column names survive | The destination's columns after a run | `day`, `date`, `name`, `value`, `status` became `_day`, ... (`allow_reserved_words=True`) |
| 5 | Types are exact | `mage outputs show <project> <pipeline> <block>` | Money or ids as float64, integers with NULLs as float (`mageml-data-types`) |
| 6 | No credentials in code | `grep -rni -e password -e secret -e token -e api_key --include="*.py" --include="*.yaml" --include="*.sql" --include="*.R" --include="*.rs" .` | A literal value instead of `mage_secret_var()`, `env_var()` or `get_secret_value()` (`mageml-connect-data`) |
| 7 | Every block is tested | `grep -c "@test" <block files>`; the test lines in `mage run` | A block with no `@test`, or one `@test` checking several things (`mageml-test-pipeline`) |
| 8 | Logic lives in the block | Each block's body | A block that only calls a helper from `utils/`: the pipeline then hides what it does |
| 9 | Contracts guard what others read | `mage contract-check <project> <pipeline> <block>` | Exported tables with no contract, or a contract the last run fails (`mageml-data-quality`) |
| 10 | Failures retry and stop | The Settings section of `mage pipelines show`: retries in effect and where each is set, block timeouts | Network calls without retries; blocks without a timeout; retries on errors that repeat (`mageml-configure-pipeline`) |
| 11 | Calls to services are bounded | Each API or database call | No `timeout=`; retries on 4xx; no idempotency key on retried `POST` (`mageml-apis`) |
| 12 | Variables are typed | `variable_types` in `metadata.yaml` | An API-triggered pipeline whose blocks read untyped variables, or SQL that pastes them in |
| 13 | Resources fit | `mage run-timeline <project> <run>`; peak memory in the run | A block near the worker's memory, or one that holds a whole table where a scan would do (`mageml-optimize-pipeline`) |
| 14 | Results add up | Row counts source against destination for a day | Rows lost or doubled between blocks (`mageml-data-correctness`) |
| 15 | It runs where it will run | `mage doctor`; pinned packages (`uv.lock`, worker locks, `rv.lock`, `Cargo.lock`) | Unpinned requirements; a package only on the author's machine (`mageml-python-environments`) |
| 16 | Someone hears about failures | Callback blocks, monitors, the trigger's alerts | A failed scheduled run that no one is told about |

## Good practices

- One pipeline per output, one block per step, named for what it does (`load_orders`,
  `dedupe_orders`, `export_orders_daily`).
- Each run reads and writes one period; backfills rerun periods.
- Raw data landed before it is parsed; parsing reruns without calling the source again.
- SQL where the data lives; Python, R or Rust for what SQL does badly.
- `@test` checks and contracts on every output another team reads.

## Anti-patterns

| Pattern | Why it hurts |
| --- | --- |
| A block that only calls `utils.do_everything()` | The pipeline view, tests and lineage show nothing |
| `append` "because it is faster" | Every retry duplicates |
| `SELECT *` into pandas, then filter | Loads what it throws away; filter in SQL or a scan |
| A global variable for a date | Every run reads the same day; use a run variable or partition |
| Catching every exception and returning an empty frame | Failures look like quiet days |
| Secrets in `io_config.yaml` values | They are in git |

## Report

```markdown
| Severity | Check | Finding | Evidence | Fix |
| --- | --- | --- | --- | --- |
| High | 1 Reruns | export_orders appends; a rerun doubled 2026-01-31 (1,204 to 2,408) | counts before and after the second run | delete the day in the export's transaction |
```

High: wrong or lost data, or exposed secrets. Medium: a failure that will need a person
(no retry, no timeout, no alert). Low: harder to maintain (untested blocks, logic hidden
in helpers). Report what was checked and passed, too.

## Done when

| Claim | Evidence |
| --- | --- |
| Every check was made | The report has a line for each of the 16 checks: a finding, or "passed" with its evidence |
| Findings are facts | Each finding quotes a command's output, a count or a line of code, not an impression |
| The worst is first | Findings are ordered High, Medium, Low, and each has a fix |
| Nothing was changed | The review ran only reads and `mage run` on a day agreed with the owner; no exporter wrote to production unasked |

## Gotchas

- **Reading the code is not evidence.** A block that looks rerun-safe is proven by running
  the same day twice and counting; write down the counts.
- **`mage run` writes.** Check 1 runs the exporters: use a development profile, or ask
  before running against a shared destination.
- **A green run history hides silent failures**: a load cut at its row limit, an exception
  caught and logged, an empty day. Checks 3, 11 and 14 look for them.
- **Don't fix while reviewing.** Report first; fixes mixed into a review hide what was
  found.
