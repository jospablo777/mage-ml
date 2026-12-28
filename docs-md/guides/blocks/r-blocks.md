# R blocks

*Write data loaders, transformers, data exporters and custom blocks in R, with packages locked by rv.*

An R block is an R script with one annotated function. Mage runs it in its own `Rscript`
process, passes it the upstream outputs (data frames as tibbles), and stores what it
returns like any other block's output. R blocks mix with Python, SQL, Polars and Rust blocks
in any order.

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="../../../docs/images/diagrams/r-block.dark.svg">
  <img src="../../../docs/images/diagrams/r-block.light.svg" alt="An R block runs with Rscript and the locked rv library; the mageml package calls its function, with inputs and outputs as Arrow" />
</picture>

## Requirements

R blocks need R (4.6 by default) and [rv](https://github.com/A2-ai/rv), the package manager of the
project's R environment.

- **Docker:** the Mage image has R 4.6, rv and the system libraries R packages build with.
- **Local install:** follow [R setup](r-setup.md) to install R (from CRAN or
  with [rig](https://github.com/r-lib/rig)) and rv. `mage r setup` checks for them and
  prints the install commands for your platform for whatever is missing.

Then create the project's R environment, in Docker or locally:

```bash
mage r setup path/to/project      # checks R, rv and rig
mage r init path/to/project       # creates <project>/r and installs its packages
mage r status path/to/project     # checks that R blocks can run
```

`mage r init --install-r` installs the R version with rig when it is missing.
`mage r init --r-version 4.5` creates an environment for another R version.

Without an R environment, R blocks run with the library of the `Rscript` on `PATH`, which
must have the `arrow`, `bit64`, `jsonlite` and `tibble` packages.

## Add an R block

1. Open a pipeline.
2. Add a data loader, transformer, data exporter or custom block.
3. Select **R**, then a template.

Conditionals can be written in R too (below), from a block's Conditionals panel. Sensors
and callbacks are written in Python.

| Block type | Templates |
| --- | --- |
| Data loader | Generic, local file, Amazon S3, API, PostgreSQL, MySQL, DuckDB, SQLite |
| Transformer | Generic, clean, deduplicate (latest row per key), data quality checks, date features, one-hot encoding, aggregate, join, reshape, train a model (tidymodels), model inference |
| Data exporter | Generic, local file, Amazon S3, API, PostgreSQL, MySQL, DuckDB, SQLite |
| Custom | Generic |

## Annotations

R has no decorators. Mage reads comments that start with `#*` above a function:

| Annotation | Marks |
| --- | --- |
| `#* @data_loader` | The function of a data loader |
| `#* @transformer` | The function of a transformer |
| `#* @data_exporter` | The function of a data exporter |
| `#* @custom` | The function of a custom block |
| `#* @condition` | The function of a conditional block: returns `TRUE` or `FALSE` |
| `#* @test` | A test of the block's output; a block can have several |

A block has one function, and its annotation must match the block type. The function's
name is up to you. Blocks that define `load_data()`, `transform()`, `export_data()` or
`custom()` without an annotation still run.

Annotations are comments, so a block file also runs in any R session, where you can call
and test its functions. From code, `data_loader(f)`, `transformer(f)`, `data_exporter(f)`,
`custom(f)` and `test(f)` register functions the same way.

## Examples

### Data loader

```r
suppressPackageStartupMessages(library(tidyverse))

#* @data_loader
load_data <- function(...) {
  # Return a data frame, such as a tibble, for the downstream blocks.
  # Pipeline variables: variable("execution_date"), or global_vars.
  # read_csv("data.csv", show_col_types = FALSE)
  tibble(id = 1:3, name = c("a", "b", "c"))
}

#* @test
output_has_rows <- function(output) {
  stopifnot("The output is empty" = nrow(output) > 0)
}
```

### Transformer

```r
suppressPackageStartupMessages(library(tidyverse))

# Joins the outputs of two upstream blocks: df_1 is the first, df_2 the
# second. Replace id with the columns that match their rows.
#* @transformer
transform <- function(df_1, df_2, ...) {
  df_1 |>
    left_join(df_2, by = join_by(id))
}
```

### Data exporter

```r
suppressPackageStartupMessages(library(tidyverse))

# Writes df_1 in the format the extension tells: CSV, TSV, Parquet,
# Feather/Arrow, JSON, NDJSON or RDS, creating the directory. Relative paths
# start at the MageML project.
#* @data_exporter
export_data <- function(df_1, ...) {
  write_file(df_1, "output/result.parquet")
}
```

A data exporter has no output: what its function returns is passed to its tests, but not
stored.

### Custom block

```r
#* @custom
custom <- function(...) {
  # A custom block takes the outputs of its upstream blocks, if any, in their
  # order, and returns anything: a data frame, a list, a value or nothing.
  # context() names the block and pipeline; variable("name") reads a pipeline
  # variable.
  inputs <- list(...)
  list(
    block = context()$block_uuid,
    inputs = length(inputs)
  )
}
```

### Conditional block

A conditional decides whether the block it is attached to runs. Its function, annotated
`#* @condition`, receives the same upstream outputs as that block and returns `TRUE` to run
it or `FALSE` to skip it (the block's run then shows `condition_failed`).

```r
#* @condition
enough_rows <- function(df_1, ...) {
  nrow(df_1) >= variable("minimum", 1)
}
```

Any other return value, such as `NA` or several values, fails the conditional with an
error.

### Test

```r
#* @test
output_has_rows <- function(output) {
  stopifnot("The output is empty" = nrow(output) > 0)
}
```

Mage calls each test with the block's output after the block's function returns, or with
no arguments when the test takes none. A test fails when it raises an error, as
`stopifnot()` and testthat's expectations do. The output is stored first, then a failed
test fails the block, as with Python's `@test`. Tests are reported with their function
names.

## Upstream inputs

The block's function receives the upstream outputs as arguments, in the order of the
upstream blocks. The same values are also in the variables `df_1`, `df_2` and so on.

- Data frames from pandas, Polars or other R blocks arrive as tibbles.
- Other values (dicts, lists, numbers, text) arrive decoded from JSON, as `jsonlite`
  reads them: objects become named lists.

Data frames cross between Python and R as Arrow IPC files, so column types are kept:
int64 becomes R's integer when every value fits and `bit64::integer64` otherwise, dates
and time zones are kept, list columns become lists, and struct, map and mixed columns
become lists decoded from JSON. Decimals become doubles. Column names must be unique.
The full type mapping and its limits are in [R blocks: types](../../development/r-blocks.md#types).

## Outputs

| The function returns | Stored output |
| --- | --- |
| A data frame or tibble | A table; Python blocks receive a pandas DataFrame |
| Any other value | JSON; Python blocks receive a dict, list or scalar |
| `NULL` | No output |

R's integers and `integer64` come back as `Int64`. Dates and date-times (naive or zoned)
keep their types, and date-times, `difftime` and `hms` columns keep microseconds. Downstream SQL blocks read the
output like any pandas output, and Rust blocks receive it as a Polars table. A Polars block
converts it with `pl.from_pandas()`:

```python
import polars as pl

@transformer
def transform(scores, *args, **kwargs):
    frame = pl.from_pandas(scores)
    return frame
```

## Variables and context

`variable(name, default)` returns a pipeline variable, such as `execution_date` or a
runtime variable. Without a default, a missing variable is an error. All variables are
also in the named list `global_vars`. Variables cross as JSON, so dates and date-times
arrive as text:

```r
day <- as.Date(variable("execution_date"))
limit <- variable("limit", default = 100)
```

`context()` returns a named list with `block_uuid`, `block_type`, `pipeline_uuid` and
`execution_partition`.

`checkpoint_save(key, value)` keeps a long block's progress for the next attempt of its
block run, and `checkpoint_load(key, default)` returns it, so a retried attempt resumes
where the last one saved ([checkpoints](../../orchestration/pipeline-runs/retrying-block-runs.md#resume-a-long-block-with-checkpoints)):

```r
start <- checkpoint_load("page", default = 0)
for (page in seq(start, pages - 1)) {
  write_page(fetch_page(page))
  checkpoint_save("page", page + 1)
}
```

`variable()`, `context()`, the registration functions and the I/O functions below come
from Mage's `mageml` package and are available in every block without `library()`. Their
help pages are in R, such as `?mageml::write_table`.

## Databases, files and S3

| Function | |
| --- | --- |
| `read_sql(query, database, profile, params)` | Runs a query on a database of `io_config.yaml` and returns a tibble |
| `write_table(df, table, database, profile, schema, if_exists)` | Writes a data frame to a table; `if_exists` is `"replace"`, `"append"` or `"fail"` |
| `db_connect(database, profile)` | A DBI connection; close it with `DBI::dbDisconnect()` |
| `io_config(profile)` | The database settings of a profile |
| `read_file(path, format)`, `write_file(df, path, format)` | A local CSV, TSV, Parquet, Feather/Arrow, JSON, NDJSON or RDS file, in the format its extension tells |
| `read_s3(uri, profile, format)`, `write_s3(df, uri, profile, format)` | The same on S3, such as `s3://bucket/orders.parquet` |
| `s3_filesystem(profile)` | An arrow S3 file system with a profile's AWS settings |

`database` is `"postgres"` (needs RPostgres), `"mysql"` (RMariaDB), `"duckdb"` (duckdb),
`"redshift"` (RPostgres) or `"clickhouse"` (ClickHouseHTTP, over the HTTP port). ClickHouse
has no transactions: `write_table` sends the rows as Arrow, creates a `MergeTree` with exact
types (`Date32`, `DateTime64(6)` with the column's zone, every column `Nullable`, since
ClickHouse stores a missing value in a column that is not as 0 or empty text),
and replaces a table's rows through a staging table it swaps in with `EXCHANGE TABLES`, so a
write that fails leaves the table as it was. Redshift connects with the profile's temporary credentials
(`REDSHIFT_TEMP_CRED_USER`, `REDSHIFT_TEMP_CRED_PASSWORD`) and uses `REDSHIFT_SCHEMA` as its
search path; IAM credentials (`REDSHIFT_CLUSTER_ID`) work in Python blocks only. Writing to
Redshift inserts rows in batches: for millions of rows, write a file to S3 and load it with
Redshift's `COPY`. Only direct connections are supported. Relative file paths start at the MageML project, which
is the working directory of R blocks.

DuckDB allows one writing process per database file. An R block that opens a DuckDB file
another process has open (another block, a run, a DuckDB shell) waits for it to close, up to
`MAGE_DUCKDB_LOCK_TIMEOUT` seconds (300), as Python and Rust blocks do.

```r
suppressPackageStartupMessages(library(tidyverse))

#* @data_loader
load_data <- function(...) {
  read_sql(
    "SELECT * FROM your_table WHERE updated_at >= $1",
    database = "postgres",
    profile = "default",
    params = list(as.Date(variable("execution_date")))
  )
}
```

Mage passes R the Postgres, MySQL, DuckDB and AWS settings of the
[`io_config.yaml`](../../development/io_config_setup.md) profiles whose names appear as text in the
block, and of `default`. Write the profile name as a string literal: a name built at run
time is not passed. The settings file is readable by its owner only and is removed after
the block runs.

### Secrets

`get_secret_value()` reads a secret saved in MageML's secrets, as in Python blocks:

```r
#* @data_loader
load <- function(...) {
  token <- get_secret_value("api_token")
  httr2::request("https://api.example.com/items") |>
    httr2::req_auth_bearer_token(token) |>
    httr2::req_perform() |>
    httr2::resp_body_json(simplifyVector = TRUE)
}
```

Mage passes only the secrets whose names the block's code writes as text in the call, in a
file readable by its owner only and removed after the block runs; a name built at run time
is not passed. In an exported service, read secrets from the service's environment with
`Sys.getenv()`.

Database settings keep their credentials in `io_config.yaml` with `env_var()`,
`mage_secret_var()` or `aws_secret_var()`; Mage resolves them before passing the settings
to R. See [Secrets](../../development/variables/secrets.md). The R process inherits Mage's
environment, so `Sys.getenv("API_TOKEN")` reads an environment variable.

## Packages

The project's R environment is an rv project in `<project>/r`. For every way to add
packages, see [R packages with rv](r-packages.md).

| File | |
| --- | --- |
| `r/rproject.toml` | The R version, the package repositories and the packages |
| `r/rv.lock` | The locked package versions |
| `r/rv/library` | The installed packages. Generated, do not commit |

Commit `rproject.toml` and `rv.lock`. To add packages, use rv in that directory, then load
them in the block with `library()`:

```bash
cd path/to/project/r
rv add pointblank janitor
rv add --git https://github.com/org/pkg.git pkg
```

On another machine, `mage r sync` installs the locked versions.

`mage r init` installs the tidyverse, the packages Mage exchanges data with (`arrow`,
`bit64`, `jsonlite`, `tibble`), and the packages the templates use: `DBI`, `RPostgres`,
`RMariaDB`, `duckdb`, `RSQLite` and `httr2`. `mage r init -p dplyr -p readr` installs the
listed packages plus the exchange packages instead. Packages come from Posit Package
Manager, then CRAN.

R blocks run with `Rscript --vanilla` and see only the rv library, R's base packages and
`mageml`. Site and user libraries are left out, so a pipeline runs with the locked packages
only. Before a block runs, Mage checks that the library matches `rv.lock` (see
`MAGE_R_SYNC`).

When the `Rscript` on `PATH` is not the R version in `rproject.toml`, Mage uses the matching
version that rig installed. On macOS, rig's R versions run only as the default one; switch
with `rig default 4.6`.

## Logs, errors, timeouts and cancellation

Printed output, messages and warnings show in the block's output as they come. An R error
fails the block with R's message and the block's calls, with their lines in `block.R`:

```
R block checker failed: expected 5 rows, got 1

R calls:
block.R#2: validate(df_1)
block.R#6: stop("expected 5 rows, got ", nrow(df))
```

A failed block is tried again as its `retry_config` says. For an error that another attempt
would meet again, call `stop_retrying("...")` instead of `stop()`: the block
[fails at once](../../orchestration/pipeline-runs/retrying-block-runs.md#errors-that-are-not-retried).

`MAGE_R_TIMEOUT` stops a block that runs longer, with the processes it started. Stopping a
run, in the notebook or by cancelling a pipeline run, also stops its R process.

In production runs, consecutive R blocks run in one R session: packages load once and data
frames pass in memory. A block with tests, an exporter, or the last block of the chain
computes its own output; the blocks before it store a plan that runs the chain when read.
See [compiled chains](../../design/data-pipeline-management.md#compiled-chains-of-rust-and-r-blocks).
Integer columns stored as 64-bit integers reach the next block as R integers when they fit,
as they would from storage. MageML checks R blocks for parse errors and prepares their
environment ahead of the run (the **Compile** button in the editor).

Each run starts a new `Rscript` process; nothing is kept between runs except stored
outputs. `mage export service` exports R blocks with the project's rv environment: the
[pipeline service](../../production/pipeline-services.md) image installs R and the packages
`rv.lock` pins, and runs the blocks the same way.

## Stream transformers

In a streaming pipeline, an R transformer runs on each batch of the stream's messages, as a
tibble with one row per JSON message. The stream's R blocks run in one R session that stays
up for the stream, so code at the top of the file, such as loading a model, runs once:

```r
model <- readRDS("models/churn.rds")

#* @transformer
transform <- function(messages, ...) {
  messages$score <- predict(model, newdata = messages, type = "response")
  messages[messages$score > variable("threshold", 0.5), ]
}
```

- The block returns its messages: a data frame (one JSON object per row), a list of
  messages, or `NULL` for none.
- Arrow reads the messages: integers that fit stay R integers, larger ones become
  `integer64` with every digit, as in batch R blocks; missing fields are `NA`, written back
  as `null`.
- Every message must be a JSON object. An error is the block's error: the batch is retried,
  then stops the stream, or with a dead-letter sink only the messages that fail go there.
  If R exits, the next batch starts it again.
- With `state_key` in its configuration, a block keeps a value per key between batches with
  `state_get()` and `state_set()` ([keyed state](../streaming/introduction.md#keyed-state)).
- R blocks mix with Python and Rust blocks in one chain (each block reading the one before).
- In the editor, sample runs and **Execute pipeline** run each R block the same way;
  [exported services](../../production/stream-services.md) run the stream's
  consecutive R blocks in one session.

## Settings

| Variable | Default | |
| --- | --- | --- |
| `MAGE_R_PROJECT_DIR` | `<project>/r`, then `<project>` | The directory with `rproject.toml`. Relative paths start at the project |
| `MAGE_RSCRIPT` | `Rscript` on `PATH`, else rig's matching version | The Rscript executable |
| `MAGE_RV` | `rv` on `PATH` | The rv executable |
| `MAGE_RIG` | `rig` on `PATH` | The rig executable |
| `MAGE_R_SYNC` | `check` | `check` fails a block when the library does not match `rv.lock`; `auto` runs `rv sync` first; `off` skips the check |
| `MAGE_R_PLAN_TIMEOUT` | `600` | Seconds `rv plan` may take to ask the package repository, when the files alone do not show the library matches `rv.lock` |
| `MAGE_R_TIMEOUT` | none | Seconds after which an R block is stopped |
| `MAGE_R_CACHE_DIR` | `~/.cache/mage-ml/r` | Where Mage installs the `mageml` package |
| `MAGE_R_TZ` | `UTC` | The time zone of R sessions |

## Troubleshooting

| Error | What to do |
| --- | --- |
| `Rscript (Rscript) was not found` or `rv (rv) was not found` | Install it (`mage r setup` prints how), or set `MAGE_RSCRIPT` or `MAGE_RV` |
| `The R environment in ... is for R 4.6, but ... runs R 4.5` | Install R 4.6 with `rig add 4.6`, run `rig default 4.6` on macOS, or set `MAGE_RSCRIPT` |
| `The R library in ... is not synced with rv.lock` | Run `mage r sync`, or set `MAGE_R_SYNC=auto` |
| `R blocks need the R packages arrow, ...` | Run `rv add` with the listed packages in `<project>/r` |
| `R packages ... are not installed in the R environment` | Run `rv add` with the listed packages, or `mage r init` if the project has no R environment |
| `MAGE_R_PROJECT_DIR is ..., which has no rproject.toml` | Point it at the rv project, or create one with `mage r init` |
| `The mageml R package, which runs R blocks, failed to install` | Install `arrow`, `bit64`, `jsonlite` and `tibble` in the R environment |
| `The block has no function` | Annotate the function with the block type, such as `#* @transformer` |
| `This is a transformer block; register its function with transformer()` | The annotation does not match the block type; change it |
| `The block registers more than one transformer function` | Keep one annotated function per block |
| `block.R line N has the unknown annotation @...` | Use `@data_loader`, `@transformer`, `@data_exporter`, `@custom` or `@test` |
| `block.R line N starts an annotation with #'` | Start annotations with `#*`, not `#'` |
| `The pipeline has no variable ...` | Pass the variable in the run or trigger, or give `variable()` a default |
| `io_config.yaml has no profile ... with database settings` | Write the profile name as text in the block, and check the profile exists |
| `db_connect() supports direct Postgres connections only` | Connect directly; SSH tunnels are not supported from R |
| `R blocks need unique column names` | Rename the duplicate columns in the upstream block |
| `The R block ran longer than N seconds` | Raise `MAGE_R_TIMEOUT`, or make the block faster |
| `Variables ... cannot be written as JSON and are not in global_vars` | A warning: those variables are not available in R |
