---
name: mageml-r-blocks
description: Writes R blocks in tidyverse style with annotations, tests and database and S3 helpers. Use when writing, fixing or reviewing an R block, or moving R scripts into a pipeline.
---

# Write MageML R blocks

An R block is a `.r` file (lowercase) in its type's folder with one annotated function.
MageML runs it with `Rscript` in the project's R environment (`mageml-r-environment`), passes
it the upstream outputs as tibbles, and stores what it returns.

## Use another skill when

| The task | Skill |
| --- | --- |
| R itself or rv is missing, or the R environment is broken | `mageml-r-environment` |
| Add, pin or sync a package | `mageml-r-packages` |
| R blocks beside Python, Rust or SQL blocks | `mageml-polyglot-pipeline` |
| A value changes type between R and another language | `mageml-data-types` |
| Score with a model in R | `mageml-model-inference` |
| A report or a Shiny app, not a block | `mageml-reports`, `mageml-data-apps` |

## Annotations are R's decorators

R has no decorators, so MageML reads comments that start with `#*` above a function:

| Annotation | Marks |
| --- | --- |
| `#* @data_loader`, `#* @transformer`, `#* @data_exporter`, `#* @custom` | The block's function; must match the block's type |
| `#* @condition` | A conditional's function, returning `TRUE` or `FALSE` |
| `#* @test` | A test of the block's output; several per block |

Sensors and callbacks are Python only. Since annotations are comments, the file also runs in
any R session, where you can call its functions to try them.

## A block

```r
suppressPackageStartupMessages(library(tidyverse))

# Orders with their customer's region, one row per order, totals in euros.
#* @transformer
add_regions <- function(orders, customers, ...) {
  rate <- variable("eur_rate", default = 1)
  orders |>
    mutate(total_eur = quantity * unit_price * rate) |>
    left_join(
      customers |> select(customer_id, region),
      by = join_by(customer_id)
    )
}

#* @test
order_ids_are_unique <- function(output) {
  repeated <- output |> count(order_id) |> filter(n > 1)
  stopifnot("orders repeated after the join" = nrow(repeated) == 0)
}

#* @test
every_order_has_a_region <- function(output) {
  unknown <- output |> filter(is.na(region)) |> distinct(customer_id)
  stopifnot("customers without a region" = nrow(unknown) == 0)
}
```

- Arguments are the upstream outputs in the order of `upstream_blocks` (also as `df_1`,
  `df_2`, ...). End with `...`.
- `variable(name, default)` reads a pipeline or runtime variable; without a default a
  missing one is an error. Variables arrive as JSON: dates are text, so
  `as.Date(variable("execution_date"))`. `context()` gives the block and pipeline uuids.
- Write the step in the block, readable in place; small local functions are fine, a block
  that only calls a helper is not.

## Style (R for Data Science, 2e)

Follow the tidyverse style the book uses. Format with `styler`; check with `lintr`, without
`object_usage_linter`, which flags the column names dplyr evaluates and MageML's functions:

```text
Rscript -e 'lintr::lint("transformers/add_regions.r",
  linters = lintr::linters_with_defaults(object_usage_linter = NULL))'
```

- Names in `snake_case`, long and descriptive; related names share a prefix.
- Spaces around operators and `<-` (not around `^`), after commas, none inside `()`.
- `|>` ends each line of a pipe, the next steps indented two spaces; a call with named
  arguments (`mutate()`, `summarize()`) puts each on its own line, `)` on its own line.
- Break a pipe longer than 10 to 15 lines into named steps.
- Use `join_by()` for joins and `.by` for per-group summaries.

## Tests (R Packages, 2e)

- Test each behavior in one test, named after it, with a message: `stopifnot("message" =
  condition)` or a testthat expectation. A failed test fails the block after its output is
  stored.
- Test what the next block relies on: keys unique, no missing values where none may be, row
  counts in range.
- When a bug is found, first write the test that fails on it.

## Outputs

| Return | Stored as | Next Python block gets |
| --- | --- | --- |
| A data frame or tibble | A table (Arrow) | A pandas DataFrame |
| Any other value | JSON | A dict, list or number |
| `NULL` | Nothing | `{}` |

Types cross through Arrow: integers stay integers (`integer64` beyond R's range), dates and
time zones are kept, decimals become doubles, list columns become lists. Column names must be
unique.

## Databases, files, S3 and secrets

From MageML's `mageml` package, loaded in every block:

| Function | Does |
| --- | --- |
| `read_sql(query, database, profile, params)` | A query on `"postgres"`, `"mysql"`, `"duckdb"` or `"redshift"`, as a tibble |
| `write_table(df, table, database, profile, schema, if_exists)` | Writes a table; `"replace"`, `"append"` or `"fail"` |
| `read_file(path)`, `write_file(df, path)` | CSV, TSV, Parquet, Feather, JSON, NDJSON or RDS by extension, from the project folder |
| `read_s3(uri, profile)`, `write_s3(df, uri, profile)` | The same on S3 |
| `get_secret_value("name")` | A MageML secret |

Pass query values as `params` (`$1` placeholders in PostgreSQL), never pasted into the SQL.
Help: `?mageml::read_sql` in R.

## Check it

```bash
mage run <project> <pipeline> --block-uuid <block>
mage run <project> <pipeline>
```

## Done when

| Claim | Evidence |
| --- | --- |
| The block runs alone and in the pipeline | Both commands above exit 0 |
| Its tests ran | The run prints the block's `#* @test` functions as passed |
| Types survived | `mage outputs show <project> <pipeline> <block>` lists the columns with the types the next block expects (dates as dates, integers as integers) |
| The style holds | `lintr::lint("<file>")` reports nothing, with the linters the Style section names |
| Packages are locked | Every package the block loads is in `r/rproject.toml` and `rv.lock` (`mageml-r-packages`) |

## Gotchas

- **Write profile and secret names as string literals** in the block:
  `profile = "warehouse"`, `get_secret_value("api_token")`. MageML passes R only the profiles
  and secrets whose names it finds written in the code; a name built at run time gets
  nothing.
- **The file extension is lowercase `.r`.**
- **`stop()` is retried as `retry_config` says; `stop_retrying("...")` is not.** Use the second
  for an error that another attempt would meet again.
- **The R library must match `rv.lock`.** After a pull, R blocks stop with "not synced with
  rv.lock" until `mage r sync` (`mageml-r-packages`).
- **R's working directory is the project folder**; relative paths start there.
- Redshift from R uses the profile's temporary credentials; IAM credentials work in Python
  blocks only.
