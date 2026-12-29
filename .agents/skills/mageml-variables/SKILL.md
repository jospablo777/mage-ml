---
name: mageml-variables
description: Parameterizes pipelines and runs with variables, typed and checked before any block runs. Use when a pipeline takes a date, region or limit, a run needs values from a trigger, API or --var, or a variable arrives with the wrong type.
---

# Pipeline and run variables

A variable is a value every block of a run receives: `kwargs['name']` in Python,
`variable("name")` in R, `{{ variables("name") }}` in SQL and YAML configs. Variables are not
for secrets (`mageml-connect-data`).

## Use another skill when

| The task | Skill |
| --- | --- |
| A password, token or key | `mageml-connect-data` (secrets, not variables) |
| A trigger that passes the values | `mageml-triggers` |
| The run's period (a day, an hour) for every run | `mageml-backfills-and-partitions` (partitions give it) |
| Branch on a variable | `mageml-control-flow` |
| Settings that are not per run (retries, limits) | `mageml-configure-pipeline` |

## Where a run's values come from

Later ones win:

| Level | Set with | Example |
| --- | --- | --- |
| Pipeline (global) | `variables:` in `metadata.yaml`, `mage variables set`, the editor's **Variables** tab | `top: 10` |
| Trigger | The trigger's `variables` (`triggers.yaml`, `mage triggers create --var`) | `region: eu` on a nightly schedule |
| Run | An API trigger's body, **Run@once**'s form, `mage run --var`, `--runtime-vars` | `--var day=2026-12-01` |

MageML adds its own to every run: `execution_date` (the schedule's time; the start of the
run in `mage run` and the editor, in UTC), `interval_start_datetime`,
`interval_end_datetime`, `env`, and in triggered runs `ds` and `hr`. A partitioned pipeline
gets its partition's key (`mageml-backfills-and-partitions`).

```bash
mage variables list <project> <pipeline>          # the pipeline's globals with their types
mage variables set <project> <pipeline> top 10
mage variables unset <project> <pipeline> top
mage run <project> <pipeline> --var region=us --var top=3   # JSON values keep their type: 3 is an int
```

`--var` values that read as JSON keep their type (`3`, `true`, `[1, 2]`); others are text
(`2026-12-01`).

## Declare types

```yaml
# pipelines/<pipeline>/metadata.yaml
variables:
  top: 10
variable_types:
  day: {type: date, required: true}
  region: {type: choice, values: [eu, us], required: true, description: Sales region.}
  top: {type: integer, min: 1, max: 50}
```

Types: `string` (`pattern`, `min_length`, `max_length`), `integer` and `number` (`min`,
`max`), `boolean`, `date` (`YYYY-MM-DD`), `datetime` (ISO 8601), `choice` (`values`), `list`
(`items`: a scalar type) and `json`; any takes `required` and `description`. In the UI: the
pipeline's **Settings**, **Run variables**.

Every way in checks the declaration before a block runs, names each wrong value, and turns
text into its type:

```text
$ mage run shop sales_report --var region=asia --var day=2026-12-01
Variable region (choice): 'asia' is not one of eu, us.
$ mage run shop sales_report --var region=us --var day=12/01/2026 --var top=0
Variable day (date): '12/01/2026' is not a date (YYYY-MM-DD). Variable top (integer): '0' is less than 1.
```

`mage run` exits with 2 and runs nothing; an API trigger answers with the message and starts
no run; **Run@once** keeps **Run now** off; a scheduled run with a wrong value fails before
its first block. Dates and datetimes reach blocks as ISO strings, so every language reads
them the same way: parse them in the block.

## In the block

```python
import pandas as pd

if 'data_loader' not in globals():
    from mage_ai.data_preparation.decorators import data_loader, test


@data_loader
def top_products(*args, **kwargs):
    # The run's typed variables: top is an int, day a YYYY-MM-DD string.
    top, region, day = kwargs['top'], kwargs['region'], kwargs['day']
    return pd.DataFrame({'rank': range(1, top + 1), 'region': region, 'day': day})


@test
def test_one_row_per_rank(output, *args) -> None:
    ranks = output['rank'].tolist()
    assert ranks == list(range(1, len(ranks) + 1)), f'ranks should count from 1, got {ranks}'
```

Read optional variables with `kwargs.get('name', default)`; a required, declared one is
always there.

## For API callers

```bash
mage openapi <project> <pipeline> --output sales_report.openapi.json
```

An OpenAPI 3.1 description of the pipeline's API triggers with the declared types, enums,
limits and defaults; client generators build a typed client from it
(`mageml-triggers` for API triggers).

## Done when

| Claim | Evidence |
| --- | --- |
| Every variable a run takes is declared | `mage variables list <project> <pipeline>` shows each with its type |
| A wrong value is refused before any block runs | `mage run <project> <pipeline> --var <name>=<bad value>` exits 2 and names the variable |
| A right value arrives typed | The block's output or log shows the value with its type (an int, not `'3'`) |
| No secret is a variable | No variable holds a password or token |
| Callers know the contract | For API triggers, `mage openapi <project> <pipeline>` lists the variables |

## Gotchas

- **SQL pastes variables as text**: `{{ variables("region") }}` from an API call can inject
  SQL. Declare a `choice` or a `pattern`, and quote values as SQL literals.
- **Without a declaration, `--var top=3` is an int but an API body's `"3"` is text**: declare
  the type and both become the integer 3.
- **A variable named like MageML's own** (`execution_date`, `env`) replaces it for the run.
- **A variable named like the parameter that receives an upstream output** (a variable `sales`
  and `def total(sales, **kwargs)`) fails the block. Compile finds it before the run; rename
  one of them.
- **Variables that can't be JSON** (an open client object) are left out of R, Rust and worker
  blocks.
