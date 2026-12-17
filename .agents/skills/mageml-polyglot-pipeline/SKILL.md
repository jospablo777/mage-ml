---
name: mageml-polyglot-pipeline
description: Mixes Python, R, Rust and SQL blocks in one pipeline, with exact types and few costly switches. Use when a step is better in another language, a value changes between languages, or a mixed pipeline is slow.
---

# Mix languages in one pipeline

Each language does what it is best at: SQL where the data lives, Rust for heavy row work,
R for its statistics and models, Python for everything around them. Outputs cross languages
as Arrow, values exact, at a measured cost per switch.

## Use another skill when

| The task | Skill |
| --- | --- |
| One language's block rules | `mageml-python-blocks`, `mageml-sql-blocks`, `mageml-r-blocks`, `mageml-rust-blocks` |
| A value that changes type at a crossing | `mageml-data-types` |
| The shape of the pipeline and what it costs | `mageml-pipeline-topologies` |
| A library needs another pandas or Python | `mageml-python-workers` |
| Set up R or Rust for the project | `mageml-r-environment`, `mageml-rust-environment` |
| Find which block is slow before changing its language | `mageml-optimize-pipeline` |

## Where each language pays off

| Language | Use for |
| --- | --- |
| SQL | Filters, joins and aggregates over tables already in a database (`mageml-sql-blocks`) |
| Python (pandas or Polars) | Glue, APIs, ML libraries, most transformations (`mageml-python-blocks`) |
| Rust | Heavy row-by-row work over many rows, a run of several steps compiled into one program (`mageml-rust-blocks`) |
| R | Statistical models and packages only R has (`mageml-r-blocks`) |

## What a switch costs and keeps

From MageML's shape study (`mageml-pipeline-topologies`):

| Switch | Cost |
| --- | --- |
| pandas to Polars, either way | Free: one Python process |
| Into Rust | About 0.3 s |
| From pandas into R | Close to 1 s |

| Crossing | Kept | Changed |
| --- | --- | --- |
| Python to and from Rust | Every value | Type names are Polars' (`Int64`, `Datetime(ns)`, `Decimal(38, 9)`) |
| Into R | Integers (as nullable Int64 on the way back), logicals, text | Unsigned 64-bit above 2^63 - 1 as text, nanoseconds rounded to microseconds, decimals to doubles; R logs a warning per changed column |
| pandas 3 to a pandas 2 worker | Values, nullable integers, zoned times | Text is `object` on pandas 2 |

Details per type: `mageml-data-types`.

## Arrange the blocks

- **Group blocks of one language**: Python, Python, Rust, Rust, Rust pays one switch;
  alternating pays one at every block.
- **Give Rust a whole run of steps**: consecutive Rust blocks compile into one program;
  one Rust step between Python blocks was slower than pandas in the study.
- **Keep heavy work in SQL** when the data is in a database: moving it out costs more than
  any language choice.
- **Check fusion keeps outputs**: `mage verify-fusion <project> <pipeline> --yes` runs
  block by block and fused, and names any block whose output differs.

## Done when

| Claim | Evidence |
| --- | --- |
| Each language is there for a reason | For each non-Python block you can say what it does that Python or SQL would do worse |
| Languages are grouped | `mage pipelines graph <project> <pipeline>` shows runs of one language, not alternation |
| Values cross exactly | A `@test` after each crossing checks one decimal, one large integer and one timestamp against the block before |
| Fusion keeps the outputs | `mage verify-fusion <project> <pipeline> --yes` passes |
| The mix pays | `mage run-timeline <project> <run_id>` shows the time gained is more than the switches cost |

## Gotchas

- **Money and identifiers through R** become doubles; keep exact columns in Python or Rust,
  or pass them as text.
- **Consecutive Rust blocks with different connection profiles** don't compile into one
  chain.
- **Each language has its own environment**: Python packages (`mageml-python-environments`),
  R packages (`mageml-r-packages`), Rust crates (`mageml-rust-environment`).
