---
name: mageml-engineering-practices
description: Applies software engineering to pipeline code with clear blocks, types, errors, logs, linters and tests. Use when writing or cleaning up block code, setting a project's code standards, or making blocks easier to read and debug.
---

# Engineering practices for pipeline code

A pipeline is code that runs unattended on data nobody checked. Write it so that a failure
names its cause and a reader learns the step from the block alone.

## Use another skill when

| The task | Skill |
| --- | --- |
| One language's block rules | `mageml-python-blocks`, `mageml-r-blocks`, `mageml-rust-blocks`, `mageml-sql-blocks` |
| What to test and how | `mageml-test-pipeline` |
| Guards against failures | `mageml-robustness` |
| Check the code in a pull request | `mageml-ci-cd` |
| Branches, commits and reviews | `mageml-version-control` |
| Judge a finished pipeline | `mageml-review-pipeline` |

## Blocks

- **One step per block**, named as a verb and its object: `load_orders`, `drop_test_orders`,
  `export_daily_revenue`. A block that loads, cleans and writes is three blocks.
- **Not too small either**: production runs fuse blocks in a line into one process, but
  every branch, join and language switch stores or converts data, and a pipeline of 40
  one-line blocks is hard to read (`mageml-pipeline-topologies`).
- **The logic stays in the block**: the filter, the join, the computation. Helpers in
  `utils/` are for small generic functions (a date parser, a client builder); a block whose
  body only calls `utils.process_orders(df)` hides the step (`mageml-reuse-blocks`).
- **A docstring states the output**: its grain and units. "One row per order, amounts in
  USD."
- **Settings come in, not written in**: run values as variables (`mageml-variables`),
  connections as profiles (`mageml-connect-data`), credentials as secrets
  (`mage secrets set`). No hosts, paths outside the project, or passwords in block code.

## Types

| Language | Do |
| --- | --- |
| Python | Type hints on the block function and helpers; return one type (a DataFrame, not sometimes `None`) |
| SQL | Cast in the query (`CAST(amount AS NUMERIC(12, 2))`), not by the reader |
| R | Check inputs at the top with `stopifnot()`, name columns explicitly |
| Rust | Types are checked when the block builds; parse values once into typed structs or columns |
| Between blocks | A data contract states column types and keys (`mageml-data-quality`) |

Run variables are typed and checked before a run starts (`mageml-variables`); a block
should not re-parse `kwargs['day']` by hand in five places.

## Errors with context

```python
@transformer
def convert_to_usd(orders, *args, **kwargs):
    """One row per order, amount_usd added."""
    rates = {'USD': 1.0, 'EUR': 1.08, 'CRC': 0.0019}
    unknown = sorted(set(orders['currency']) - rates.keys())
    if unknown:
        raise ValueError(f'{len(unknown)} currencies have no rate: {unknown[:5]}')
    return orders.assign(amount_usd=orders['amount'] * orders['currency'].map(rates))
```

- **Raise with what is wrong, how much and a few values**. The run's log is often the only
  evidence (`mageml-debug-run`).
- **Don't catch and continue**: `except Exception: pass` turns a failure into wrong data.
  Catch only what you handle, and re-raise with context (`raise ... from error`).
- **Retries are for failures that pass** (timeouts, rate limits), set in the pipeline's
  configuration, not loops in code (`mageml-configure-pipeline`, `mageml-robustness`).
- Rust: `.context("reading orders")?` and `ensure!`; R: `stop()` with the values, or
  `rlang::abort()`.

## Logs

Blocks and `@test` functions get `kwargs['logger']`; in triggered runs it writes to the
block's log, in `mage run` it prints `LEVEL block: message`.

```python
logger = kwargs['logger']
logger.info('%d orders, %d after dropping tests', before, len(orders))
logger.warning('%d orders without a customer', missing)
```

Log counts at each filter and the values that decide a branch. Never log secrets or
personal data (`mageml-sanitize-data`).

## Linters and formatters

| Language | Check | Format |
| --- | --- | --- |
| Python | `uvx ruff check <project>` | `uvx ruff format <project>` |
| R | `lintr::lint()` (`mageml-r-blocks`) | `styler::style_file()` |
| Rust | After `mage rust build <project>`: `cargo clippy --release --workspace` in `<project>/rust` | `rustfmt --edition 2024 <block>.rs` |
| SQL | Review; SQL blocks have Jinja, which SQL linters misread | |

- **Keep the decorator import guards** at the top of Python blocks
  (`if 'transformer' not in globals(): ...`); without them linters report the decorators as
  undefined.
- **Clippy needs MageML's build folder**: set `CARGO_TARGET_DIR` to the same folder as
  `MAGE_RUST_TARGET_DIR` (default `~/.cache/mage/rust/target`), or clippy compiles Polars
  again into `rust/target`. Its messages point at `rust/.mage/blocks/.../main.rs`; the line
  numbers are the block file's. Fix the block file, never the generated copy.

## Tests at three levels

| Level | Tool | Checks |
| --- | --- | --- |
| A block's output | `@test` functions, one check each (`mageml-python-blocks`) | Keys, nulls, ranges, row counts |
| Helper code in `utils/` | pytest (`mageml-test-pipeline`) | Edge cases without data |
| A whole pipeline | Golden runs, `mage run` in CI (`mageml-ci-cd`) | Changed results |

## Repeatable runs

- Sort before returning when order matters; group-bys and joins don't keep it.
- Seed random numbers from a variable.
- Times in UTC with their zone (`mageml-data-correctness`).
- Pin packages: the pipeline's lock file (`mageml-python-environments`), `rv.lock`,
  `rust/Cargo.lock`.
- Commit the code and its locks; review changes with `mageml-review-pipeline`.

## Done when

| Claim | Evidence |
| --- | --- |
| The linters pass | `uvx ruff check <project>` reports nothing; R and Rust blocks pass `lintr` and `cargo clippy` |
| Each block reads alone | Its docstring states the output's grain and units, and the step's logic is in its file |
| Errors name their cause | Every `raise` and `assert` says what is wrong, how many rows and a few values |
| Nothing is swallowed | No bare `except`, no `except Exception: pass`, no empty frame returned on failure |
| A run repeats | The same variables give the same output twice: sorted, seeded, with pinned packages |

## Gotchas

- **`print()` of a whole DataFrame** fills logs and can leak personal data: log counts and
  a few ids.
- **Wide `try` blocks** around a whole function hide which line failed; keep them to the
  call that can fail.
