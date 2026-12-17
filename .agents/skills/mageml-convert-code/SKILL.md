---
name: mageml-convert-code
description: Turns a script, notebook or DAG into a MageML pipeline and proves it gives the same output. Use when moving existing data code into MageML, splitting a long script into blocks, or migrating jobs from another orchestrator.
---

# Convert code into a pipeline

Keep the original's output as the reference, split the code into blocks along its natural
steps, move parameters, paths and credentials out of the code, and compare the pipeline's
output with the reference before anything else changes.

## Use another skill when

| The task | Skill |
| --- | --- |
| A new pipeline, with no original to match | `mageml-design-pipeline`, `mageml-build-pipeline` |
| Move between MageML versions, library majors or languages | `mageml-migrate` |
| An Airflow DAG that should keep running MageML pipelines | `mageml-airflow` |
| A dbt project | `mageml-dbt` |
| The converted blocks' own rules | `mageml-python-blocks`, `mageml-sql-blocks`, `mageml-r-blocks` |

## 1. Keep the reference

Run the original once on a fixed input and save what it produces:

```python
orders_daily.to_parquet('reference/orders_daily.parquet')   # in the original script
```

Note its parameters (dates, paths, flags) and the input it read; the pipeline must read
the same input to be comparable. Don't fix bugs yet: a conversion that also changes
behavior can't be checked.

## 2. Find the blocks

| In the original | Becomes |
| --- | --- |
| A read from a database, file or API | A data loader (`mageml-connect-data`) |
| A step with a name (dedupe, join, aggregate) | A transformer, one per step (`mageml-transform-data`) |
| A query that runs in the warehouse | A SQL block (`mageml-sql-blocks`) |
| A write | A data exporter (`mageml-export-data`) |
| An `if` that skips part of the work | A conditional block (`mageml-control-flow`) |
| A loop over dates | One period per run, with backfills (`mageml-backfills-and-partitions`) |
| A loop over items that could run apart | A dynamic block (`mageml-control-flow`) |
| Helper functions | Functions in the block that uses them; `utils/` only for code several pipelines share |

Each block shows its own logic: a block whose body only calls `utils.step_3()` hides what
the pipeline does. A notebook's exploratory cells (plots, `head()`) don't become blocks.

## 3. Move what changes out of the code

| In the original | In MageML |
| --- | --- |
| `sys.argv`, `argparse`, a date at the top | A typed run variable: `kwargs['day']`, declared in `variable_types` (`mageml-variables`) |
| A hardcoded connection string or password | An `io_config.yaml` profile with `mage_secret_var()` (`mageml-connect-data`) |
| Absolute paths | Paths relative to the project, or object storage (`mageml-object-storage`) |
| `print` progress | Logs come free; print what helps a person debug a run |
| `try: ... except: pass` | Let it fail; retries and alerts are pipeline settings (`mageml-robustness`) |
| Cron or the old orchestrator's schedule | A trigger (`mageml-triggers`) |

## 4. Prove it gives the same output

During the conversion, the last transformer checks itself against the reference:

```python
import pandas as pd


@test
def test_matches_the_original(output, *args) -> None:
    reference = pd.read_parquet('reference/orders_daily.parquet')
    pd.testing.assert_frame_equal(
        output.sort_values('day').reset_index(drop=True),
        reference.sort_values('day').reset_index(drop=True),
        check_dtype=False,    # pandas versions may differ; compare values first
    )
```

```bash
mage run <project> <pipeline> --var day=<the reference's day>
mage golden record <project> <pipeline>    # once equal: later changes compare with this run
```

- Sort both sides on a key: row order differs between engines.
- Compare dtypes in a second pass (`check_dtype=True`), and fix the differences on purpose
  (`mageml-data-types`).
- When equal, record a golden run and delete the reference test; `mage golden compare`
  guards the pipeline from then on (`mageml-test-pipeline`).

## From another orchestrator

| From | Notes |
| --- | --- |
| Airflow | Each task becomes a block, `>>` becomes `upstream_blocks`, XComs become block outputs, `{{ ds }}` becomes the run's variable or partition. To keep Airflow as the scheduler of MageML pipelines: `mageml-airflow` |
| Cron and shell scripts | The schedule becomes a trigger; each command a block; exit codes become exceptions |
| dbt | Keep the dbt project; run it from dbt blocks (`mageml-dbt`) |
| Notebooks | Cells that load, transform and write become blocks; the rest stays a notebook |

## Done when

| Claim | Evidence |
| --- | --- |
| The pipeline gives the original's output | The comparison with the reference passes for the same inputs: same rows, values and types, sorted on the key |
| A second input agrees too | The comparison passes for another day or file than the first |
| Nothing is hardcoded | No date, path, connection string or password is left in block code |
| Side effects are accounted for | Each email, file move or API call of the original is a block, or was dropped on purpose and written down |
| Later changes are guarded | `mage golden record <project> <pipeline>` was run once equal |

## Gotchas

- **Defaults differ**: pandas 3 in MageML reads text as `str`, the original may run pandas
  2; SQL engines round and sort differently. The reference test finds these first.
- **Global state between cells or functions** (a module-level DataFrame) doesn't cross
  blocks: pass it as an output.
- **Side effects in the original** (an email, a file moved) become explicit blocks or go
  away; a pipeline that reruns must not repeat them.
