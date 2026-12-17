---
name: mageml-test-pipeline
description: Tests pipelines with one @test per check, golden runs, change previews and pytest. Use when adding or reviewing tests, checking a change didn't alter results, or running tests in CI.
---

# Test MageML pipelines

| Level | Checks | How |
| --- | --- | --- |
| Block | Its output holds what the next block relies on | `@test` functions (Python), `#* @test` (R), `test_` functions (Rust) |
| Data rules | Columns, ranges, keys, row counts | Data contracts (`mageml-data-quality`) |
| Whole run | The results didn't change unexpectedly | `mage golden record` / `compare` |
| A code change | What it does to the data, before it ships | `mage preview` |
| Fusion | Fused and block-by-block runs agree | `mage verify-fusion` |
| Pipeline code | Logic with I/O mocked | pytest in the project's `tests/` |

## Use another skill when

| The task | Skill |
| --- | --- |
| Rules on data that drop, quarantine or stop bad rows | `mageml-data-quality` |
| Prove a copy is exact and complete across retries and types | `mageml-data-correctness` |
| Force each failure and check its guard | `mageml-robustness` |
| Run the checks in a pull request without a server | `mageml-ci-cd` |
| Review a whole pipeline against a checklist | `mageml-review-pipeline` |
| Tests of R or Rust blocks | `mageml-r-blocks`, `mageml-rust-blocks` |
| A model's quality, not the data's | `mageml-evaluate-model` |

## Block tests

```python
@test
def test_one_row_per_order(output, *args) -> None:
    repeated = output.loc[output['order_id'].duplicated(), 'order_id'].tolist()
    assert not repeated, f'{len(repeated)} orders repeated: {repeated[:5]}'


@test
def test_amounts_in_range(output, *args) -> None:
    bad = output.loc[~output['amount'].between(0, 100_000), ['order_id', 'amount']]
    assert bad.empty, f'{len(bad)} amounts out of range: {bad.head(3).to_dict("records")}'
```

- **One check per test**, named after the rule. Several checks under one decorator stop at
  the first failure and hide the rest.
- **Informative messages**: what is wrong, how many rows, and a few offending values.
- Test the **interface between blocks**: what the next block assumes.
- Write a failing test **before fixing a data bug**, so it can't come back.

Common checks:

| Check | Catches |
| --- | --- |
| Key is unique | Joins that multiply rows, duplicated loads |
| No nulls where none may be | Failed lookups, broken parsing |
| Row count within bounds, or equal to the input's | Lost or extra rows |
| Values in range or in a set | Unit mistakes, bad codes |
| Expected columns present, with types | Upstream schema changes |
| Totals reconcile with the input (sums, counts) | Lost or doubled amounts |
| Dates within the run's period | A run reading the wrong day |

## Whole runs: golden fingerprints

```bash
mage run <project> <pipeline>
mage golden record <project> <pipeline>          # golden/<pipeline>.yaml from that run
mage golden compare <project> <pipeline>         # exits 1 when any block's output differs
```

Record from a run whose results were checked; compare after refactors and upgrades. Commit
`golden/<pipeline>.yaml`.

## Before shipping a change

```bash
mage preview <project> <pipeline>        # changed blocks on a past run's inputs; no writes
mage verify-fusion <project> <pipeline>  # block by block vs fused: every output equal
```

## Unit tests in CI

Put tests in the project's `tests/` folder and run them with pytest. Run pipelines with
`Pipeline.get('<pipeline>').execute_sync()`, and mock `mage_ai.io` classes so no database
is reached. Under `unittest`, MageML uses a temporary `test.db` for run metadata. With
`ENV=test`, blocks see `kwargs['env'] == 'test'`.

## Test on realistic data without production data

`mage data sample <name>` copies a sample of production tables to
`.mage/dev_data/<name>/`, defined in `data_samples/<name>.yaml`, with identifying columns
masked by keyed hashes so tables still join.

## Done when

| Claim | Evidence |
| --- | --- |
| Every data block is tested | `mage run <project> <pipeline>` prints a tests count for each block, and `all passed` |
| Each test checks one rule | One assertion per `@test`, named after the rule, with a message that gives counts and examples |
| A test can fail | Each new test was seen failing once, on bad input or before the fix |
| A refactor changed nothing | `mage golden compare <project> <pipeline>` exits 0 |
| A change's effect is known | `mage preview <project> <pipeline>` shows the rows and columns that change, and they are the intended ones |

## Gotchas

- **A test that never failed proves nothing.** Break the input once (a duplicate key, a
  null) and watch the test fail before trusting it.
- **SQL blocks have no tests**: test their output in the next Python block, or with a
  contract.
- **Don't loosen a test to make a run pass**; find out whether the data or the rule is wrong.
- **A test's failure is stored with the output**: the block's output exists and can be
  opened to find the bad rows.
