# Run records and reproducing runs

*See what a pipeline run ran with, compare two runs, and run an old run again with its own code.*

## Overview

Every pipeline run records what it ran with:

- **Code**: every source file the run could read, with its SHA-256. That covers the
  pipeline's folder, its block files, and the project's shared code and settings (Python,
  SQL, R and Rust files, YAML, TOML and lock files). Mage keeps one copy of each file's
  content and, per distinct set of files, which files it had, so the run's exact code can
  be restored later. Files that hold credentials are not kept: `io_config.yaml`, dbt's
  `profiles.yml` and `secrets.toml`, wherever they are in the project. A restored copy gets
  the project's own. Records made before 0.9.3 kept them; the first run recorded after the
  upgrade removes those copies in the background.
- **Environment**: Python, Mage, the platform, every installed package with its version,
  and the pipeline environment when the pipeline has one.
- **Variables**: the names of the run's variables. The values stay with the run in the
  database.
- **Git**: the commit, the branch, and whether the project had uncommitted changes.
- **Outputs**: the SHA-256 and size of each block's stored outputs.
  A block whose upstream block's recorded outputs were removed after that block completed
  fails and names them: a retry after `mage storage clean`, or an executor that writes the
  outputs to a disk the next block does not see. Before 0.9.3 it read no rows and could
  complete. Outputs in object storage are not recorded and not checked.

That answers the usual questions about a model or a report: what produced this number,
what changed since last week, and can I get the same result again.

Runs started with `mage run` are recorded too, when they end, as pipeline runs of the
pipeline's **Command line** trigger (inactive: it starts nothing). The code and
environment are those of the moment the run started. `mage run --no-record` leaves a run
unrecorded.

## See a run's record

Open a pipeline run. Below the block runs, **Run record** shows the code (number of
files and digest), the git commit, Python, Mage, the number of packages, and the
variables.

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="../../../docs/images/screenshots/run-record.dark.png">
  <img src="../../../docs/images/screenshots/run-record.light.png" alt="The Run record panel on a pipeline run: code, environment, variables, a failed monitor, Compare and Reproduce" />
</picture>

## A failed run

A failed or cancelled run's page opens on what failed, above its block runs:

| Shown | From |
| --- | --- |
| Each failed block and its error, such as `KeyError: 'amount'` | The block run's recorded error, the exception line of its traceback |
| How long it ran against its usual, as two bars on one scale | The median of the block's last 20 completed runs in the pipeline |
| Its upstream blocks' states in the run | The run's block runs |
| The end of its log, as time, level and message | The block run's log, over its rotated files |
| The blocks that did not complete, with their state | A failed run cancels the blocks it had not run |
| The monitors that failed or could not run, with their failed checks | The monitor records of the run's block runs |
| For a partition's run, the same partition of each upstream pipeline: its latest run's state and the last run that completed | The pipeline's `partitions.upstream` |
| **Retry from &lt;block&gt; and the blocks after it**, **Retry the blocks that did not complete** | The run's retry actions, the same as the buttons above the block runs |

**Incidents**, in the left navigation, lists the pipelines with a failed run in the last
day, week or month, still failing first: how many runs failed, what failed in the latest
one with its error line, and the run that recovered it. Each row opens the failed run.

Fix the block, then retry from the panel: the run goes on from the failed block with the
code as it is now, and the run record keeps both starts.

## Compare two runs

On a run's page, enter another run's id under **Compare with run id** and click
**Compare**. You get:

- which files changed, were added or were removed, with a diff of each changed file;
- which packages changed version, and changes to Python, Mage or the platform;
- which variables changed;
- for each block, whether its outputs are the same, differ, or weren't recorded.

A failed or cancelled run's page does this by itself with the last run of the pipeline that
completed before it (of the same partition, for a partition's run), under **What changed
since run N, the last that completed**: the code, packages and variables that changed
since it last worked are the first places to look.

From the command line:

```bash
mage run-diff <project path> <pipeline uuid> <earlier run id> <later run id> [--json]
```

## Reproduce a run

**Reproduce** on a run's page (or `mage reproduce`) restores the code the run ran with
into a temporary copy of the project, and runs the pipeline there with the run's
variables and execution date. It then compares every block's outputs with the original
run's. The project's own files don't change. The copy takes the project's credential files
as they are now, since runs don't keep them.

```bash
mage reproduce <project path> <pipeline uuid> <run id> [--yes] [--report result.json]
```

The result says, for each block, whether the outputs are the same, the same within float
rounding, or different (with the first rows that differ). It also lists packages that
differ from the original run's environment, since a different version of pandas or
scikit-learn can explain a difference. The command exits with 1 when the run didn't
reproduce.

Things to know:

- The pipeline runs in full, so **exporters write again**. Point them at a test
  destination first when that matters.
- The new run uses the project's database, secrets and variables folder, and stores its
  outputs in its own partition, under a trigger named **Reproduce run N**.
- Packages aren't restored; the reproduction runs with the packages installed now. The
  result lists the differences. A pipeline environment restores its own packages,
  because its requirements are part of the code.
- Data sources aren't restored. A block that reads a table which changed since the
  original run gives different outputs; that's what the comparison shows.
- Runs started before run records existed have no record and can't be reproduced.

## Golden runs

A golden file holds what a pipeline is expected to produce. Use it to check that a run made
another way still gives the same results: on a new MageML version, another engine, another
machine, or after a refactor.

```bash
mage run <project path> <pipeline uuid>
mage golden record <project path> <pipeline uuid>     # writes golden/<pipeline uuid>.yaml
# later, after a change
mage run <project path> <pipeline uuid>
mage golden compare <project path> <pipeline uuid>
```

```text
orders_daily: run 42 against the golden file (recorded from run 17).
  load_orders    equal
  clean_orders   different  (output_0: rows 1200 -> 1180)
  daily_totals   different  (output_0: values differ)
  effect orders_written: equal (expected 1200, counted 1200)
Different.
```

The file records each output's data, not its stored bytes:

| Field | |
| --- | --- |
| `rows` | Row count (items of a list, keys of a dict) |
| `columns` | Name and kind of each column: integer, float, string, boolean, date, datetime, datetime_tz, decimal, binary, list, struct, null |
| `content` | A hash of the rows in any order |
| `order` | A hash of the rows in their order; compared only with `--ordered` |
| `content_9`, `order_9` | The same hashes with floats rounded to 9 significant digits |

The same data from pandas, Polars or Arrow compares equal, and so do integer columns of
different widths. Floats compare to 12 significant digits, so a different summation order
doesn't count as a change. A sum whose last bit differs can still round to another 12-digit
value when it sits on a boundary, so an output also compares equal when its 9-digit hashes
match; a change of more than about one part in a billion still shows. Golden files recorded
before 0.9.3 have no 9-digit hashes: record them again to use them. A pandas index other than row numbers counts as columns. Outputs
that aren't tables or JSON, such as a model, compare by the SHA-256 of their stored files.

### Effect counts

Block outputs don't show what a run wrote to other systems. To check that, declare probes in
the golden file before recording. `record` fills in each probe's count, and `compare`
counts again:

```yaml
effects:
  orders_written:
    sql: select count(*) from analytics.orders
    data_provider: postgres   # bigquery, clickhouse, duckdb, mssql, mysql, redshift, snowflake, trino
    profile: default          # of io_config.yaml
  export_file:
    file: exports/orders.parquet   # rows of a Parquet or CSV file, lines of any other file
```

A probe counts the destination after the run. A run that wrote twice to an append-only
table shows a higher count.

Commit the `golden/` folder with the project, and record again when a change to the
results is intended.

## Storage and settings

Records are stored with the pipeline variables, in `.run_records/`. Each file's content
is stored once (`blobs/`), whichever pipelines and runs read it; each distinct set of files
is a list of the files with their SHA-256 (`code/`); environments are stored once per
distinct set of packages. A change to a shared file adds that file once, not a copy of the
project per pipeline. Records written by 0.7.0 and earlier, which kept a whole copy per
set, still compare and restore. A project with more than 5,000 source files, or a file over 1 MiB,
records the digests but keeps no copy; such runs compare but can't be reproduced.

Set `MAGE_RUN_RECORDS=0` to stop recording.

### How long records are kept

A run's record is kept for `MAGE_RUN_RECORDS_RETENTION_DAYS` days, 30 by default (`0` or
`off` keeps records forever). Once a day, after a run is recorded, MageML removes the
manifests of runs recorded longer ago than that, then the code sets, environments and file
contents that no remaining run uses. `mage storage show <project>` lists what the records
take and what can go; `mage storage clean <project> --area run_records` removes it now. Runs
older than the retention can no longer be compared or reproduced. Records in object storage
(`remote_variables_dir`) are not pruned by MageML: use the bucket's lifecycle rules.
