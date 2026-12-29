# Release notes

## MageML 0.9.14 (unreleased)

### Fixes

- The requirements file that pins MageML's packages to a release
  (`install/vX.Y.Z/base.txt` on the package index) went away with the next release, and a build
  that used it failed. The files of every release from 0.5.0 on are back, and they stay.

## MageML 0.9.13 (2026-12-29)

Compile no longer reports columns that are not missing, and an imported `@test` runs. No schema
migration.

### New

- MageML has a website, with this documentation and a search:
  https://jospablo777.github.io/mage-ml/.

### Fixes

- Compile reported columns that a Python block makes itself as missing from the block before
  it: `pl.col('total')` after `with_columns(total=...)`, or a column that came from a join.
  With a data contract that stopped the compilation. It now follows the block's code and
  reports only the reads it is sure of, also in blocks with several inputs. It finds reads it
  missed too, such as `df['email'] = df['email'].str.lower()`. See
  [Columns between blocks](/guides/pipelines/compilation#columns-between-blocks).
- A variable with the name of a parameter that receives an upstream block's output ended the
  block with "got multiple values for argument". The error says which name it is, and Compile
  finds it before the run.
- With `UV_PYTHON` set, as many images with uv have it, a Python worker that asks for another
  Python could not be locked or prepared, or was prepared on the wrong one. MageML runs uv
  without that variable.
- A block with `from mage_ai.data_preparation.decorators import test` and no
  `if 'test' not in globals()` before it never ran its tests, and nothing said so. The same
  import of the block's own decorator ended it with "does not have any decorated functions".
  The import works with and without that line, in Python workers and exported services too.
  Tests that did not run before can now fail their block.
- A block without a decorated function is not tried again: every attempt would run the same code.
- The numbers on the Workers page and of an exported service were black on the dark theme. In the
  light one, a failed run's button and the selected page of a list were dark on red and on
  purple. The spaces of one and a half steps in the Services and Workers pages were 1.5 pixels
  instead of 12.
- The security policy named the original Mage's address, so a report about MageML went to another
  project. It says how to report to this one.

## MageML 0.9.12 (2026-12-28)

Fixes from building a DuckDB pipeline over 34 million rows on 0.9.10: 6 findings (F-45 to F-50),
about retries, disk and what `mage run` says. No schema migration.

### New

- `never_retry` in a `retry_config` lists the errors that end a block's attempts at once: error
  types (`FileNotFoundError`) and words in the message (`404`). In a block's code,
  `raise StopRetrying(...)` from `mage_ai.retries`, `stop_retrying()` in R and in Rust do the
  same. In `mage run`, triggered runs, Python workers and exported services (F-47). See
  [errors that are not retried](/orchestration/pipeline-runs/retrying-block-runs#errors-that-are-not-retried).
- `clean_after_success: true` in a pipeline's `metadata.yaml` removes the outputs of each run
  that completes, in `mage run` and in triggered runs. A `mage run` that leaves 1 GB or more
  says how much and where (F-48).
- A block that needed several attempts says how many, and the seconds spent in the failed ones
  and in waits: at the end of `mage run`, in the block's log, and in `mage runs show` (F-50).

### Fixes

- `mage run --var` with a name the pipeline does not have ran with the default and said
  nothing. It prints a warning with the closest name (F-45).
- `mage run --block-uuid` printed its logs as JSON. It prints the lines of a whole run (F-46).
  It also follows the block's `retry_config`, and `--no-retry` applies to it.
- `mage run --block-uuid` with a block the pipeline does not have ended with a traceback. It
  lists the pipeline's blocks and exits with code 2.
- The first run after an installation counted the load of Polars, pandas or DuckDB in the time
  of every block. They load before the first block starts, and the run says when that takes
  more than a second (F-49).

## MageML 0.9.11 (2026-12-27)

Fixes from building a feature store and a forecasting model on 0.9.9 and 0.9.10: 13 findings
(F-32 to F-44). No schema migration.

### Check before you upgrade

- **A Python worker no longer sees the packages MageML is installed with.** They came before
  the worker's own: a worker locked to pandas 2 ran with MageML's pandas 3. A block that
  relied on a package its worker does not list now fails and names it; add it to the
  worker's `pyproject.toml` (F-32).
- **Two projects whose folders have the same name keep their data apart.** They shared
  `~/.mage_data/<name>`. The first project opened after the upgrade keeps that folder, and the
  other gets `<name>-<digest>`, with a line in the log that names both. Set
  `MAGE_PROJECT_DATA_DIR` to share one folder on purpose, or to pick which project has it
  (F-44).
- **The project's folder and the one that holds it come after the installed packages** on
  Python's path, so a folder `utils/` beside the project does not hide a package `utils`. A
  project that replaced an installed package with a folder of the same name now gets the
  package (F-33).
- **A run whose Python workers are not all prepared does not start.** It used to stop at the
  block that needed one. `mage run` offers to prepare them in a terminal (F-43).
- **Triggered runs use the project's folder for relative paths**, as the editor and `mage run`
  do. They used the folder the server was started from: the one above the project in the Docker
  image and after `mage start <project>`. If a triggered block wrote to a relative path, its
  files are there; move them into the project. The same holds for a relative DuckDB file in
  `io_config.yaml`.
- **The scheduler no longer writes `triggers.yaml`.** The file is edited only when someone
  changes a trigger, on the lines of that setting (F-38).

### New

- A block's type hint `pl.DataFrame` or `pl.LazyFrame` gets its input in Polars, also after a
  SQL block (F-35).
- `mlflow: tracking_uri:` in the project's `metadata.yaml`, for blocks, workers, the `mage`
  command and the server. `mage release-status` says which MLflow it read when the log has
  promotions of a model MLflow does not know (F-39).
- `declare_input` and `declare_output` in `mage_ai.lineage`: a Python block names the files it
  reads and writes in its OpenLineage event (F-41).
- The page Feature stores lists the on-demand views, their features and what they are computed
  from (F-42).

### Fixes

- `mage feature-store skew` failed on a service with an on-demand view, and training sets
  now say which on-demand features they leave out (F-34).
- The web interface was empty when uv installed MageML with symlinks (F-37).
- The database clients print each step as whole lines, so the output of blocks that run at the
  same time no longer mixes inside a line (F-36).
- The example pipeline of a new project reads a file that comes with it, and no longer needs
  the internet.
- In a narrow editor, a long block name is cut instead of pushing the run button out of the
  block.
- `mage-service --version` prints the version of the `mageml-engine` package.

## MageML 0.9.10 (2026-12-27)

Fixes from building a Polars, Rust and DuckDB pipeline over 35 million rows on 0.9.9: 31
findings (F-01 to F-31). No schema migration.

### Check before you upgrade

- **A block of a triggered run retries as many times as `retries` says.** `max_delay` was the
  limit of all the waits together, so `retries: 3` with `delay: 30` made one retry there and
  three in `mage run`. It is the longest single wait everywhere now, and a `delay` above it is
  kept, also in exported services (F-29).
- **Rust blocks use DuckDB 2** (`duckdb` 1.20001 instead of the 1.5 series). They open files of
  DuckDB 1.x and 2.x and write files DuckDB 1.5 reads; `MAGE_DUCKDB_STORAGE_VERSION` sets
  another storage version. The first build compiles DuckDB again: a few minutes on a laptop,
  over 20 on 4 cores. The limit of a build, `MAGE_RUST_BUILD_TIMEOUT_SECONDS`, is now two
  hours instead of 30 minutes, reaching it is a clear error that is not retried, and a build
  that prints nothing for a minute says what it still compiles (F-10).
- The editor follows the system's light or dark mode until a theme is chosen (F-27).
- `mage run` prints a line when a block starts and another when it ends (F-18).

### New

- `env` in the `metadata.yaml` of a project or a pipeline: environment variables for its
  Python, R and Rust blocks. The pipeline's replace the project's, and the process's own win
  over both. An exported image sets them, without the secrets (F-20).
- Every command takes the project as its first argument, with `--project`, or from the current
  folder. There were three ways, by command, and `mage storage show .` failed (F-31).
- `mage init .` completes a folder that has files, leaves them as they are and prints the lines
  its `.gitignore` lacks (F-02).
- `mage pipelines validate <project>` checks every pipeline, a line for each (F-09).
- `mage doctor` names pipelines with a `variables_dir`, which MageML ignores, and `--fix`
  removes it (F-04).
- `mage::progress(label, done, total)` draws a progress bar from a Rust block (F-23).
- Rust tests that take a `&LazyFrame` leave their chain compiled as one query, and don't hold
  the table in memory (F-08).

### Performance

- Storing a LazyFrame of 14.4 million rows (483 MB of Parquet) peaks at 1.1 GB instead of 2.4
  and takes 0.84 s instead of 1.34: Polars reads fewer row groups ahead
  (`POLARS_ROW_GROUP_PREFETCH_SIZE`, twice the threads and at least 16) (F-19).
- `DuckDB.export()` streams a LazyFrame into the table, in one transaction, unless it has unique
  constraints: 3.8 GB at the peak instead of 7.4 with DuckDB limited to 1 GB. A table in memory
  goes in batches: 6 million rows took 4.5 s on DuckDB 1.5 and take 0.55 s (F-03).
- A Rust block that returns a `DataFrame` writes it on every core: 5 million rows took 0.17 s
  and take 0.024 s. `DuckDb::write` does too.
- The table of a Rust block goes to storage as its file, not through Python's memory (F-24). A
  block that returns its LazyFrame unchanged links the stored file (F-05).

### Fixes

- Ctrl+C stops `mage run`, with the programs of the block, and exits with 130. The run went on,
  and a second Ctrl+C made it retry the block (F-17).
- The blocks of a compiled chain keep their `retry_config` (F-13), and each has its own time in
  the summary (F-22). A failed run doesn't end in "all passed" (F-14).
- Code that does not parse or compile is not retried (F-15).
- Output to a file or a pipe is written line by line (F-16).
- Removing a crate from `rust/Cargo.toml` broke every Rust build, since the generated crates
  still asked for it (F-11). The first run of a project with several Rust blocks failed when
  they copied the SDK at once (F-25).
- `mage init` on a project suggested `mage start ..`, the folder above (F-01).
- With sign-in on, a pipeline with `partitions` answered 403 to everyone but owners.
- An error in a command's input links that command's help again. The installed Typer has its
  own copy of click, so the launcher didn't recognize the commands of a group.
- Light theme: the name of a block, other gray links and the "Run now" button have enough
  contrast (F-26, F-30). The window that runs a trigger once shows long values, and the compile
  panel lists a chain's blocks one per line (F-28).
- The skills and docs import `get_repo_path` from `mage_ai.settings.repo` only (F-06), say what
  an exporter's return value is for (F-07) and how to use a crate named like a module of the
  Polars prelude (F-12).

## MageML 0.9.9 (2026-12-26)

Fixes for streams: building a streaming service on 0.9.8.1 turned up 21 problems. 19 are fixed,
each with a test; four of those lost good messages or stopped a stream for good. The other two
are documented: partitions that run hours apart in a backlog (L-314), and settings that lower
the engine's memory on a small machine (L-321). No schema migration.

### Check before you upgrade a stream

- **A stream stops after its blocks refuse 100 messages in a row.** Before, it sent them all
  to the dead letters. `stop_after_refused` on the dead-letter sink sets another number; `0`
  is the old behavior.
- **A number in a time column of a Delta or Iceberg sink is refused** unless
  `timestamp_unit` says what it counts. Before, it was read as microseconds. A stream that
  writes microseconds on purpose needs `timestamp_unit: us`.
- **`@test` functions of stream blocks run now**, on samples, so `mage service test` and
  `mage service deploy` can fail on a test that never ran before.
- **Dead letters are written as the source received them.** A message with a field `data`
  lost the fields around it.
- Connectors write their lines to the service's log on standard output, one line each. They
  went to standard error, and lines of several streams could mix.
- **`mageml_stream_positions` has one more row per partition of an exactly-once Kafka
  stream**: the topic's id, under a partition name that ends in `#topic`. Leave those rows out
  of a query that adds up or compares `next_offset`.

### New

- Kafka sink: `key: customer_id` names the field that is the message's key, and
  `envelope: false` writes a message whole when it has a field `data` of its own (L-305).
- Delta, Iceberg and Azure Data Lake sinks: `timestamp_unit` (`s`, `ms`, `us`, `ns`) for
  numbers in time columns (L-304).
- `GET /v1/streams` and the Run tab give the time of a stream's last error, `last_error_at`
  (L-315).
- The hint for a missing import of the project by its own name says that the folder above the
  project is not on the import path. It said to install a package of that name (L-318).
- R blocks write to ClickHouse: `write_table(df, "orders", database = "clickhouse")`. The
  rows go as Arrow; a table it creates is a `MergeTree` with exact types (`Date32`,
  `DateTime64(6)` with the column's zone, every column `Nullable` as in Python's export;
  ClickHouseHTTP made a `TinyLog` with times to the second), and a replace fills a staging table and swaps
  it in with `EXCHANGE TABLES`, so a write that fails leaves the table as it was (CH-G1).

### Fixes

Streams:

- A stop (`SIGTERM`, a deployment) finishes the batches in flight. It cancelled them, and with
  a dead-letter sink they went there as failed: 12,000 good messages of 100,000 in the
  reproduction (L-301).
- A block that does not load stops the stream and leaves the messages in the source. With a
  dead-letter sink, the whole topic went there while the stream read `running` (L-302).
- An exactly-once stream with a dead-letter sink no longer stands still after a bad message.
  The commit waited for a batch that waited for the commit (L-303).
- A Python block's results went out without a Kafka key and nothing said so. The log now
  does, and the sink's `key` gives them one (L-305).
- An exactly-once stream into PostgreSQL, Iceberg or Delta starts a topic that was deleted
  and created again as `auto_offset_reset` says. It went on from the old topic's offset and
  skipped the first messages (L-306).
- An upsert into PostgreSQL leaves a column the messages do not have to its default. A
  `NOT NULL` column with a default failed the batch (L-309).
- One bad message in a batch no longer copies the keyed state of the whole batch for each
  attempt to find it. With one bad message in 500 and 1 kB of state per key, a stream runs at
  about 20,000 messages a second instead of 6,500 (L-313).
- The state of a number's key and of a message without the key is found again in Python:
  `state[7]` and `state['7']` are the same key (L-316).
- A stream reads a backlog within a memory limit shared by its partitions, and reports its
  lag before the first message and with what waits in memory. It read the whole topic into
  memory and showed a lag of 0. On 1.5 million messages the engine now peaks under 600 MB
  instead of 1.1 GB, and finishes in 8 s instead of 10 (L-317).
- A stream no longer logs at its start that "the source failed: BrokerTransportFailure"
  when one address of the broker refuses it and the next one answers, as `localhost` does with
  `::1` and `127.0.0.1`. A lost connection is an error only when no broker answers (L-315).
- A stream reads again within a second after its Kafka broker is back, instead of 5 to 8
  (L-319).
- An exactly-once stream whose database is away at a restart starts again until it is back.
  It read nothing from then on, as `running` (L-320).
- **Check connections** asks again while Kafka chooses a consumer group's coordinator. For a
  moment after a broker starts, it called a healthy broker failed (L-322).

Exported services:

- The export includes modules imported as `from package import module`, and what they import
  (L-307).
- `load_artifact` works in a service without Jinja2, PyYAML and other packages of MageML's
  settings (L-308).
- A trigger's `start_time` can be a date or a date and time without a zone, as on the server.
  A date ended the export in a traceback, and the other never ran (L-310).
- `mage service` commands take a relative path in `--project`, and `check` and `test` no longer
  create a database in the home folder (L-311).

Other fixes:

- A scheduled run finds `from <project>.utils import ...` whatever folder the server was
  started in (L-318).
- Dependencies with published advisories are updated: axios, probe-image-size, parse5, zeep,
  sqlparse, transformers and mlflow-skinny. html-react-parser, which nothing used, is removed.
- MySQL into PostgreSQL: a `bigint unsigned` column holds values up to
  18446744073709551615, and the PostgreSQL destination made it `bigint`, so a sync with a
  value past 9223372036854775807 failed with "value ... is out of range for type bigint".
  Discovery now gives such a column its maximum, and the destination makes it
  `numeric(20,0)` in a new table. A table made before keeps `bigint`: change its column for
  larger values (L-296).
- PostgreSQL destination: an exact column's values keep their scale. 1.10 from a
  `numeric(18,2)` or ClickHouse `Decimal(18, 2)` column was stored as 1.1 in a `numeric`
  column, the same number with another text, as the engine read it as a float. Values now
  get the scale the stream's schema declares (`multipleOf`), with zeros only added (L-297).
  Both fixes are in the engine, `mageml-engine` 0.2.11.
- ClickHouse: a profile with the wrong port or interface says what to change. A refused
  port said "Max retries exceeded ... Connection refused", and HTTPS to a plain HTTP port
  "SSL: WRONG_VERSION_NUMBER". The error now names the HTTP ports (8123, 8443 with HTTPS;
  9000 is the native protocol's, which MageML does not use), `CLICKHOUSE_INTERFACE` or
  `CLICKHOUSE_HOST`, with the driver's message after it (CH-6).
- ClickHouse: `export()` creates `IPv4` and `IPv6` columns for addresses read from such
  columns, and `Tuple(...)` columns for tuples of one length, as read from `Tuple` columns.
  Addresses were `String` columns of their text, and tuples JSON text, or arrays when their
  elements shared a type (CH-2).
- An older MageML stops on a metadata database a newer one upgraded. 0.9.6 started on a
  database 0.9.7 had migrated: the start printed alembic's "Can't locate revision" traceback
  and went on, and `mage run` ran pipelines, on a schema the older code did not know. The
  server, the scheduler, the commands that migrate and `mage run` now stop with "The
  metadata database was upgraded by a newer MageML" and what to do: start the newer
  version, or restore the backup taken before the upgrade (L-298).
- A worker pool that exits with an error is started again after 2, 4, 8 seconds and so on,
  up to 5 minutes, and each exit is logged with its code. A pool that died before it took
  a job was started again at every scheduler check, every two seconds, for good, and the
  job never ran (L-299).

## MageML 0.9.8.1 (2026-12-21)

0.9.8 with one change. No schema migration.

### Changes

- A new owner gets the password `admin` again wherever the server listens, as before 0.9.8,
  unless `DEFAULT_OWNER_PASSWORD` names another. 0.9.8 gave the owner of a server others can
  reach (a container, `--host 0.0.0.0`) a random password, kept in
  `secrets/initial_owner_password`. An owner made then keeps its password. An owner still on
  `admin` is logged at every start, as an error on a server others can reach: change it in
  **Settings > Workspace > Users** before the server is on a network.

## MageML 0.9.8 (2026-12-20)

A security fix for 0.9.7 and ClickHouse work: a server in a container made its owner with
the password `admin`, which 0.9.7 said it no longer did. ClickHouse becomes a data
integration source on the engine, its loads and exports go through Arrow, exports replace
tables atomically and write rows by key, and R blocks connect to it. No schema migration.
Upgrading from 0.9.7: change an owner password a container left on `admin`.

### New

- ClickHouse is a data integration source: a database's tables sync into any destination,
  `FULL_TABLE` or `INCREMENTAL` on a replication key, over the HTTP interface, on the engine
  (`mageml-engine` 0.2.10). Rows stream in as ClickHouse sends them, so a table of any size
  reads in bounded memory (300,000 rows of 200 bytes stayed under 60 MB). Integers of any width
  keep every digit, decimals their scale, times are UTC ISO 8601, arrays and maps are JSON
  values. ClickHouse has no change log, so `LOG_BASED` is refused with the methods it takes
  (CH-G2). Its page has a tutorial, ClickHouse into PostgreSQL, incrementally.

### Fixes

- Security: a server in a container makes its owner with a random password, as 0.9.7's notes
  said (L-290). It did not: the server replaced the address it listens on ('', every
  interface) with `localhost` for the URL it prints, before it made the owner, so the owner
  got `admin` in every container. A server started with `--host 0.0.0.0` was not affected.
  An owner made by 0.9.7 in a container still has `admin`: change it (L-295).

- A secret that is stored but cannot be read says why. Restored without the data folder's
  `secrets/` folder, or with another one, every secret read as missing ("Could not find
  secret value") and the block failed later on a refused login or an empty value. The
  warning now says the secret is stored and that its key file is missing or is another key,
  and to restore the secrets folder from the same backup as the database (L-294).
- ClickHouse: `export(..., if_exists='replace')` writes to a staging table and swaps it in
  with `EXCHANGE TABLES`. It dropped the table first, so readers found none while it was
  filled and a failed insert left it empty; a failed replace now leaves the table as it was
  (CH-B4).
- ClickHouse: a table created from a frame keeps a time zone column's zone, such as
  `DateTime64(6, 'America/Chicago')`; it was created in UTC (CH-B2). Bytes are written as
  bytes: `FixedString` values read and exported came back as hex text (CH-B1).
- ClickHouse in R blocks: `db_connect("clickhouse")` and `read_sql(..., database =
  "clickhouse")` connect with the profile's `CLICKHOUSE_` settings over the HTTP port, through
  ClickHouseHTTP (`rv add ClickHouseHTTP`). Unsigned integers read as integers: the driver's
  default read a UInt8 of 5 as `TRUE` and a UInt16 of 70 as 1970-03-12 (CH-G1).
- ClickHouse: `export()` writes rows by key with `unique_constraints` and
  `unique_conflict_method` (`UPDATE` or `IGNORE`), as the PostgreSQL and MySQL exporters
  do: a rerun leaves the table as it was. A table it creates is a `ReplacingMergeTree`
  ordered by the key. It had no upsert, so a rerun wrote every row again (CH-G3).
- ClickHouse: columns of lists and dicts become `Array` and `Map` columns when none of their
  values is null, read back as lists and dicts; they were stored as JSON text. A column with
  a null stays text, since ClickHouse arrays and maps cannot be Nullable (CH-B3).

### Performance

- ClickHouse loads and exports go through Arrow when every column is a plain type
  (integers, floats, text, booleans, decimals, dates and times): a million rows load in
  0.28 s instead of 3.08 s and export in 0.24 s instead of 0.68 s, on ClickHouse 25.8. The
  frames are the ones before, column type for column type, except a Nullable `DateTime64`
  with a zone, now always datetime64 with NaT for nulls (it was an object column when a
  value was null). Other queries and frames go the way they went (CH-P1).

## MageML 0.9.7 (2026-12-20)

A fix release for 0.9.6, from the failure pass of the Linux test campaign and a security
review: viewers could run code and read files outside the project, a reachable server's
owner signed in with `admin`, a metadata database that went away ran blocks twice,
upgrades stopped partway left MariaDB and PostgreSQL unable to start, and a restore at
another path lost a project's triggers and secrets. One schema migration. Upgrading from
0.9.6: read the upgrade notes.

### Fixes

- A server whose shutdown does not end now exits with its threads' stacks. After SIGTERM a
  server once logged "Stop scheduler." and then kept one thread at 100% CPU for 16 minutes,
  answering nothing, until it was killed; its cause is still open (L-067). Python waits for
  every non-daemon thread at exit, so any thread that ignores the stop keeps the process
  alive. A server still running `MAGE_SHUTDOWN_TIMEOUT_SECONDS` (30 by default) after
  SIGTERM or Ctrl-C, or sent the signal a second time, now prints the names and stacks of
  its threads to stderr, kills the processes it started (the scheduler, kernels, workers) and
  exits with 1; faulthandler prints the stacks 5 s later for a thread that holds the
  interpreter. `0` turns it off. Docker kills a container 10 s after SIGTERM and Kubernetes
  a pod after 30 s: give them at least the timeout plus 10 s (`--stop-timeout`,
  `stop_grace_period`, `terminationGracePeriodSeconds`, systemd's `TimeoutStopSec`), as the
  architecture page shows. Workspaces MageML creates on Kubernetes now get the timeout plus
  10 s from their container's environment, where they had 10 s (L-277).
- A block no longer runs twice when the metadata database is away while it runs. With
  PostgreSQL stopped for 5 s or 2 minutes while blocks ran, each block's function finished,
  then the check before its output write failed on the database: the block counted as
  failed, that could not be recorded either, its block run stayed running, and once the
  database was back the scheduler ran the block again in full, repeating what it wrote.
  The check and the writes of a block run's completion or failure now try again while the
  database is unreachable, for up to `MAGE_DATABASE_OUTAGE_SECONDS` (600 by default), and
  the scheduler leaves a block run alone while its worker waits. The worker logs when it
  starts waiting and when the database answers. A worker that waits longer gives up: once
  the database is back the block run fails with a message naming the outage, without
  running again. A completion that reached the database before the connection dropped
  counts as recorded. Errors that waiting cannot fix, such as SQLite's "no such table" or
  MySQL's unknown column, are raised at once. Fused stages wait as long, up from 2 minutes,
  and through every kind of dropped connection (L-278).
- A Kubernetes workspace can be created from a server that does not run in a pod. Such a
  server takes the workspace image from `MAGE_CONTAINER_IMAGE`, but creating the workspace
  then read the labels of the server's own pod, which it does not have, and failed with
  `'NoneType' object has no attribute 'metadata'` (L-279).
- A block run on a full disk fails with the full disk, not "maximum recursion depth
  exceeded". Its log file could not be written; logging reported that on stderr, which a
  block run sends to its own log, so the report failed again, and the loop ended in a
  RecursionError that failed the block run. The server's output took 10,794 "No space
  left" tracebacks in 3 minutes. A log line a run cannot write is now reported on the
  server's stderr, with the log file and the error, once and then at most once a minute
  with the count of lines lost, and the run goes on (L-280).
- Closing a block run's log on a full disk no longer prints two tracebacks. The flush and
  then the close of the log file failed, and both were printed each time a log was closed,
  60 tracebacks in 3 minutes; they now go to the same report (L-282).
- The full disk message names the folder. A write that fails on a full disk carries no file
  name, so the note under such a block run's error said only that outputs are stored under
  `MAGE_DATA_DIR`. It now names the data folder of the project and the space left on its
  disk (L-281).
- `mage export service` keeps the triggers made in the app when the project's database is
  older than this version, as after an upgrade before the server first starts. It read them
  with every column MageML now has, the read failed on the newer columns, and the service
  was exported without those triggers, with only a note; their schedules did not run. It
  now reads only the columns it exports, and a trigger database it cannot read (a refused
  connection, a permission error) stops the export with what to do in place of a note
  (L-283).
- The pipeline services page and the export skill say what a retried request does after its
  first run failed. They said a request sent again with its `idempotency_key` returns the
  first run; when that run failed or was cancelled, as when the instance running it was
  killed, the request starts a new run naming the first in `retry_of`, and the pipeline's
  blocks run again (L-284).
- A server on a MySQL or MariaDB metadata database waits for it at its start. With
  `mage-ml[mysql]`'s driver, a database that does not answer yet (as in Docker Compose)
  raised a different kind of error than PostgreSQL's: the server printed it, skipped its
  migrations and started without its database. It now waits up to
  `MAGE_DATABASE_WAIT_SECONDS` as it does for PostgreSQL, and a refused login or an unknown
  database stops the start at once. Queries that meet a dropped connection on these
  databases are tried again as on the others (L-286).
- A run whose start lost a MySQL or MariaDB connection waits for a later pass instead of
  failing. With `mage-ml[mysql]`'s driver the error was of another kind than PostgreSQL's
  and SQLite's, and the run was failed without running, as on those databases before
  L-225 (L-291).
- A block run whose code ran again after an earlier attempt had finished it is named: its
  log says so, its metrics hold `ran_again_after_attempt`, and `mage runs show` prints it.
  When L-278 ran every block twice, every run still ended completed and nothing showed the
  repeats. The worker marks the end of a block's code in a small file beside its outputs,
  without the metadata database; a retry a person asks for clears the mark.
- An upgrade of a MariaDB metadata database stopped partway (Ctrl+C, the OOM killer, a
  container stop) resumes at the next start. MariaDB commits each schema change at once, so
  the changes made before the stop stayed under the old revision and every later start
  failed with "Duplicate column name". Upgrades on MariaDB now skip the changes already
  made; killed after each of its 83 schema changes in turn, the next start reached the same
  schema as a clean upgrade (L-292).
- On PostgreSQL, an upgrade stopped right after one of the migrations that add an enum value
  (they commit outside the upgrade's transaction) failed every later start with "enum label
  ... already exists". Those values are now added only when missing; killed after each of
  its 62 schema changes, the next start completed the upgrade (L-293).
- Security: a viewer can no longer run code. The editor's code socket asked whether the
  user may update the project, which viewers may (some of its settings), so a signed-in
  viewer could run any code on the server by sending a block's code without a pipeline.
  Running code, and starting or cancelling a pipeline run, now takes the editor role, as the
  terminal does (L-288).
- Security: the version control file view reads only files of the git repository. It
  compared path prefixes without resolving symlinks, took absolute paths, and with no
  repository set up used the server's working directory, so any signed-in user, viewers
  included, could read files outside the project, the server's session key among them. It
  now refuses files outside the repository once symlinks are resolved, files under `.git`,
  files git ignores, and any file when git is not set up. A branch name that starts with
  `-` is refused: git read `--output=PATH` as an option and wrote a file (L-287).
- Security: a path encoded twice (`..%252F`) no longer passes the API's check. The check
  decoded once and the resources decoded again, so pipeline interactions read a folder
  outside the project. The check now decodes until nothing is left to decode, and a
  pipeline name that leaves the project's `pipelines/` folder is not a pipeline (L-289).
- Security: a server other machines can reach (in a container, or started with `--host
  0.0.0.0`) creates its owner with a random password instead of `admin`, unless
  `DEFAULT_OWNER_PASSWORD` names one. The first start's log shows it, and
  `secrets/initial_owner_password` in the data folder keeps it, readable by the server's
  user only. Anyone who reached such a server signed in as owner with `admin` and could
  run code on it. On `localhost`, `admin` stays; an owner still on `admin` on a reachable
  server is logged as an error at every start (L-290).
- A project restored or moved to another path keeps its triggers, secrets and jobs. The
  metadata database keeps them under the project's path, so at a new path the project saw
  none of them: the triggers made in the app never ran, its secrets and run history were
  gone from the CLI and the API, its `triggers.yaml` was made again under new ids, which ran
  the schedules' last times again, and a run the backup held as running stayed so. The
  server now records where each `project_uuid` lives and, at start, before the scheduler's
  first pass, re-points those rows when the old path no longer holds the project, with a log
  line naming the old path, the new one and the counts. A database from before this version
  only gets a warning; `mage db repoint <project> --from <old path>` re-points them, and
  `mage doctor` names rows kept under a path that does not exist. Only an instance that
  runs the scheduler re-points, and not while another live scheduler holds the project's
  lease: instances that share a database must mount the project at the same path. One
  migration adds the `project_location` table (L-285).

## MageML 0.9.6 (2026-12-19)

A fix release for 0.9.5, mostly for triggers, from the trigger pass of the Linux test
campaign: one trigger the database or the scheduler could not take stopped the others,
triggers removed from or misspelled in `triggers.yaml` kept running, timeouts given as
text never fired, and times on SQLite and MySQL-family databases lost their UTC offset.
Two schema migrations. Upgrading from 0.9.5: read the upgrade notes.

### Fixes

- MariaDB keeps the microseconds of MageML's times. Its time columns were DATETIME, which
  keeps whole seconds: a block run started at 13:21:16.219427 was stored as 13:21:16, and a
  `mage db copy` into MariaDB and back changed 9 times in 19. A migration makes each time
  column DATETIME(6), in new databases and existing ones, and keeps each column's nullability
  and default. Times stored before the upgrade keep their whole seconds. The migration
  rewrites each MageML table once, so on a large metadata database the first start after the
  upgrade takes longer (L-238).
- A trigger in `triggers.yaml` that the database or the scheduler cannot take no longer stops
  the others. The scheduler syncs every pipeline's triggers in one batch, and one refused
  value (a cron such as `61 * * * *`, an `sla` of `10m`) failed it: no trigger change of any
  pipeline reached the database while that trigger stayed. Such a trigger is now left out
  and the scheduler log names it, its pipeline and the value; an `sla` given as text of
  digits is read as seconds; unknown settings and `variables` that are not a mapping are
  named too. Saving such a file in the editor is refused with the same message (L-249).
- A trigger sync that failed is tried again on the next pass. The scheduler took a
  `triggers.yaml` as synced when it read it, before the database write: after one failed
  write, such as the database away for a moment, its triggers did not reach the database
  until the file changed or the scheduler restarted (L-250).
- Triggers sync from a `triggers.yaml` the scheduler cannot write, such as a git-sync
  checkout, a ConfigMap or a file in an image. The sync writes each active trigger's
  `last_enabled_at` back into the file, and a refused write failed the sync of every
  pipeline's triggers. The time is now kept in the database and a warning names the file.
  A trigger already enabled keeps its `last_enabled_at` when the file has none, so a restart
  no longer skips a run that was due before it (L-251).
- A trigger whose `triggers.yaml` entry cannot be read is paused and named. Such an entry
  was skipped with a traceback on standard output, and the database kept the trigger as it
  last was: a trigger turned off with a typo (`status: disabled`) kept running. The
  scheduler log now names the trigger, its pipeline and the reason, and the trigger is
  paused until the entry is fixed (L-258).
- Two entries of one name in a `triggers.yaml`, for the same environment, are refused. Each
  became a trigger, both active, so the pipeline ran on both schedules, and later syncs
  updated only one of them. The scheduler log names the trigger, and the triggers of that
  name are paused until one entry is left; the editor refuses to save such a file (L-252).
- Writing a trigger into `triggers.yaml` changes its own entry only. The file was rebuilt
  from its entries by name, so two entries of one name became one: the scheduler's own
  write of `last_enabled_at` turned a duplicate it had refused into a trigger it then ran.
  Entries keep their order, and a name the file has twice is not written (L-273).
- A trigger's `timeout`, `timeout_status` and `pipeline_run_limit` are read and checked like
  its true/false settings. A `timeout` of `10m` failed where the scheduler checks it, the
  error was swallowed, and the run never timed out; a `timeout_status` that is not a run
  status (the docs listed `warning`) failed the run's update when it timed out, and the run
  went on. Text of digits now reads as the number, a `timeout_status` as `failed` or
  `cancelled` in any case, and an empty field as no value. Any other value is refused when
  the trigger is saved in the UI or the API, and in `triggers.yaml` it pauses the trigger
  as above; a timeout the scheduler still cannot read is logged with the run (L-257, L-259).
- Times keep their instant on SQLite and MySQL-family metadata databases, on any server time
  zone. A time with a UTC offset was stored as its local clock without the offset: a
  trigger's `start_time` of `08:00-06:00` was read as 08:00 UTC, six hours early, and an API
  call's `execution_date` with an offset gave the run's partition folder in the caller's
  local time. And MageML's comparisons read the times these databases return, which carry
  no zone, as the server's local time: on a server not set to UTC, an SLA alert came hours
  late or early. Times are now stored in UTC and read as UTC (L-253, L-261).
- Each record's `created_at` and `updated_at` come from MageML's clock in UTC. They were the
  database server's own time, which is local time on a MySQL, MariaDB or SQL Server not set
  to UTC: on a MariaDB in Chicago a run's `created_at` was six hours before its
  `started_at`, and landing-time estimates and SLA checks that count from it were off by as
  much. Values stored before the upgrade keep the server's time (L-272).
- One trigger's bad `sla` no longer stops the scheduler. An `sla` of `10m`, which the API
  saved, raised in the SLA check before any later run was checked, and the error ended the
  scheduler process after each pass: no SLA alert went out, and the dataset and report
  checks never ran. Each run's SLA is now checked on its own, each step of a scheduler pass
  runs even if one before it failed (the error is logged), and the API refuses an `sla` that
  is not a number of seconds (L-254).
- A monthly trigger with a landing time on day 29, 30 or 31 runs in every month. The landing
  date was the month's first day plus the start day, so in a shorter month it fell in the
  next one: with day 31, February had no run and March two. A month without that day now
  lands on its last day (L-256).
- A disabled API trigger no longer starts runs. Turning an API trigger off left its endpoint
  working for anyone with the token, though the docs say a disabled trigger does not run.
  A call to an API trigger that was enabled and then disabled now gets an error (code 403)
  and starts nothing. A new API trigger that was never enabled is still called as before,
  since the UI creates API triggers inactive (L-260).
- An API trigger call whose `execution_date` is not a date and time gets an error (code 400)
  that names the value. It failed when the run was made, and the caller got a server
  error (L-262).
- A trigger removed from `triggers.yaml` stops running. The sync only created and updated
  triggers: one removed from the file, renamed there, or left out of an instance by a new
  `envs` list stayed active and kept running. Such a trigger is now paused and the scheduler
  log names it; it is not deleted, and its runs are kept. Triggers made in the UI only are
  not touched: a migration adds `pipeline_schedule.in_code`, set by the sync on the triggers
  it reads from a file. A trigger removed from its file before the upgrade is not known as
  one and stays as it is. A `triggers.yaml` that cannot be read at all, such as one with a
  YAML syntax error or a merge marker, leaves the pipeline's triggers as they were last read:
  the scheduler log names the file and the error when it changes and every 10 minutes while
  it stays, instead of a traceback on every pass (L-255).
- One after-run trigger's error no longer stops the others. When a run ended, a follower
  whose pipeline was gone, or whose settings could not be read, raised out of the loop, and
  the followers after it started no run. Each follower is now started on its own and an
  error is logged with its name (L-264).
- An after-run trigger's `skip_if_previous_running` reads a quoted `"false"` as false. The
  after-run triggers read it from the raw settings, so the 0.9.5 fix for quoted true/false
  did not reach them: a quoted `"false"` skipped a run while one was going (L-263).
- A trigger's `landing_time_enabled` reads a quoted `"false"` as false. The scheduler read it
  from the raw settings, so a quoted `"false"` ran the trigger by landing time (L-265).
- One event trigger's error no longer stops the others. When an event matched several
  triggers, one whose pipeline was gone raised, and the triggers after it started no run;
  the event's sender got the error. Each matched trigger now starts its run on its own, and
  an error is logged with its name (L-266).
- An event trigger with "skip if the previous run is still running" skips while its run
  runs, as schedules and API triggers do. An event started a run beside the one still
  running; the skipped event is now a cancelled run, which shows it was not run (L-267).
- A pipeline's `concurrency_config` no longer stops the scheduler. Its limits were used as
  written: a run limit given as text (`"2"`) raised where the scheduler counts runs, and the
  pass stopped there, so the triggers of the pipelines after it started no run and no
  running run went on, on every pass. Limits now read as whole numbers (text of digits
  too) and `on_pipeline_run_limit_reached` as `wait` or `skip` in any case. A pipeline with
  any other value starts no new run and the scheduler log names it and the value once; its
  running runs go on under the default limits (L-268).
- A run whose trigger has settings saved before they were checked still goes on. Reading
  them failed each time the scheduler looked at the run, so the run never advanced and
  stayed running. The error is now logged with the run, which goes on with the default
  settings (L-269).
- An `@always_on` trigger whose pipeline keeps failing waits before it starts the next run.
  It started one on every scheduler pass, about every 2 seconds, each with a failure alert:
  some 43,000 a day. After runs that failed in a row, the next waits 10 seconds from the
  last one's end, doubled for each further failure, at most 10 minutes; a run that completes
  ends the wait (L-274).
- Deleting a pipeline turns off all of its triggers. Triggers saved without a project path
  (by older versions), or under the other form of a linked path, stayed active, and a new
  pipeline created with the same name ran them (L-270).
- `mage export service` names a `triggers.yaml` entry it cannot read. It was left out of the service
  without a note (L-271).
- `mage health` names an active trigger whose settings the scheduler cannot read, such as a
  timeout of `10m` saved by an older version, and the pipeline is degraded (exit 3), with
  no runs too. The scheduler fails such a trigger on every pass and said so only in its
  log, so health showed the pipeline as healthy, or as never run (L-275).
- The editor's compilation status no longer shows a compilation as completed without its
  result. The status read the saved result before the compilation's state, so one that
  ended between the two reads came back completed with no last result (L-276).

### Upgrade notes

- The first start runs two migrations. On MariaDB, 41bd447afeb3 rewrites each
  MageML table once to keep microseconds (2.2 s for a million block runs on MariaDB 11.8);
  6cfa697ff217 adds `pipeline_schedule.in_code` on every database.
- Check the scheduler log after the upgrade for triggers named as not synced. A
  `triggers.yaml` entry the scheduler cannot run is now refused instead of being skipped or
  breaking the sync: an invalid cron, an unknown `status`, `schedule_type` or setting, an
  `sla` or `timeout` that is not a number of seconds, a `timeout_status` other than `failed`
  or `cancelled`, or two entries of one name. If the database has that trigger, it is paused
  until the entry is fixed. The editor and `mage triggers create --file` refuse such files.
- A trigger removed from `triggers.yaml` after the upgrade (or renamed, or left out by its
  `envs`) is paused. One removed before the upgrade is not known to come from the file and
  keeps running as before: disable or delete it in the UI.
- An API trigger that was enabled and then disabled answers calls with an error (code 403)
  and starts no run. Enable it again where callers still use it.
- Event triggers with "skip if the previous run is still running" now skip, with a cancelled
  run, while their run runs.
- An `@always_on` trigger whose runs fail in a row now waits before the next one, up to 10
  minutes; it restarted on every scheduler pass.
- A pipeline whose `concurrency_config` has a value that is not a number (or `wait` or `skip`
  for `on_pipeline_run_limit_reached`) starts no new run until it is fixed; the scheduler log
  names it.
- A quoted `"false"` in `landing_time_enabled`, and in an after-run trigger's
  `skip_if_previous_running`, now reads as false.

## MageML 0.9.5 (2026-12-19)

A fix release for 0.9.4 from the fifth round of the Linux test campaign: one misspelled
trigger setting stopped a project's scheduler, quoted true/false settings meant the
opposite, MySQL local infile and Db2 TLS settings read as text, `mage db copy` shifted
times on PostgreSQL servers outside UTC, and long or merged column names broke exports.
No schema change. Upgrading from 0.9.4: read the upgrade notes.

### Fixes

- `mage db copy` keeps every time's instant when the PostgreSQL server's time zone is not
  UTC. The copy's connections took the server's zone while MageML's own take UTC, so on a
  server set to America/Chicago every copied time moved by six hours, including each run's
  execution date, which the scheduler matches against a trigger's occurrences. A copy made
  with 0.9.4 into such a server: copy again from the source into an empty database (L-235).
- A run record keeps its code and environment when the code has not changed for longer
  than the 30-day retention. A run reused the code set, its file contents and the
  environment saved back then, and a prune between the run's start and its manifest (another
  run's daily prune, or during a long `mage run`) removed them as old and unused: the run's
  record could not show its code. A run now marks what it reuses as used, no prune runs
  while a run saves its record, a prune keeps the contents of every code set it keeps, and
  a run that ends after a prune saves again what its record names (L-237).
- A MySQL server as the metadata database is refused at the first connection, with the
  databases that work: SQLite, PostgreSQL, MariaDB, and SQL Server (not officially
  supported). MageML's schema migrations stop on MySQL (error 1170 on the access token
  column) and have since April 2024; the server, each command and `mage db copy` ended in
  that traceback. MariaDB, reached through the same `mysql+...://` URLs, completes the
  migrations (11.8 tested) and keeps working (L-236).
- Quoted true/false in YAML settings read as booleans. bool() of a text is true unless it is
  empty, so a quoted `"false"` meant true. With `higher_is_better: "false"` on an error
  metric, a release policy judged a model with twice the champion's RMSE as no regression,
  and an automatic policy promoted it. The texts true, false, yes, no, on, off, 1 and 0 (any
  case) now read as their boolean, unquoted true and false as before, and any other value
  stops the file with an error naming the setting. A trigger with such a value is not
  scheduled, and the scheduler log names it while the other triggers run. Settings: a
  release policy's `higher_is_better` and `fail_block`, a monitor's `fail_block` (L-244); a
  trigger's `skip_if_previous_running` (a quoted `"false"` skipped runs while one was
  running), `allow_blocks_to_fail` (runs went on past failed blocks),
  `create_initial_pipeline_run` and `landing_time_enabled` (the first and the last also in
  exported services); a contract column's `nullable` (the engine refused the contract, and
  service builds read the column as nullable); a SQL block's `exact_numbers`; a Spark sink's
  `create_table`; a pipeline's `keep_block_outputs`; a run variable's `required` (L-245).
- One trigger whose settings do not load no longer stops the scheduler. A trigger's
  settings were read before the part of the pass that keeps one trigger's failure to
  itself, so a misspelled setting in `triggers.yaml` (`skip_if_previous_runing`) stopped
  every scheduler pass of the project: no trigger was scheduled and no running run went on,
  the error repeating every 10 seconds. The trigger now fails alone, named in the scheduler
  log, and the others are scheduled (L-246).
- A MySQL profile's `MYSQL_ALLOW_LOCAL_INFILE` reads as true or false. mysql-connector
  turns local infile on for any text, so a quoted `'false'`, or an `env_var()` of a variable
  set to false (env_var always gives text), let the server ask for any file the process can
  read. Any other value is refused (L-247).
- A Db2 profile's `DB2_SSL` reads as true or false: `on` or ` true` gave a plain connection
  without an error, and so did a typo, which is now refused (L-248).
- `DUCKDB_SETTINGS` refuses `azure_storage_connection_string` in Python, R and Rust blocks,
  as it refuses other credentials: its `AccountKey` is the storage account's key (L-243).
- PostgreSQL exports find a column whose name is longer than 63 bytes again. PostgreSQL
  keeps the first 63 bytes of a name, and the export looked for the full one, so a pipeline
  that made such a table worked once and failed on every later run with "Column ... is not
  in table". Names are cut as PostgreSQL cuts them, tables made before match, and the
  export prints the names it cut (L-239).
- PostgreSQL and Trino exports refuse frame columns whose names clean to one (`a b`,
  `a-b` and `a.b` all become `a_b`) before running anything. PostgreSQL ended in
  "AttributeError: 'DataFrame' object has no attribute 'dtype'", and Trino failed at the
  insert after a replace had deleted the table's rows (L-240, L-242).
- SQL Server exports on Babelfish write columns whose names are longer than 63 bytes.
  Babelfish keeps PostgreSQL's 63-byte names, and the first export into such a table
  failed with "Table ... has no column" (L-241).
- A damaged entry of the Rust block binary cache is built again. An entry that is not an
  executable program made its block fail with "Permission denied" on every run until the
  file was removed by hand (I-1115).

### Upgrade notes

- A true/false setting in YAML with any value other than true, false, yes, no, on, off, 1
  or 0 now stops with an error naming it: such a trigger is not scheduled (the scheduler
  log says why, the other triggers run), and such a pipeline, contract or release policy
  does not load. Quoted `"true"` and `"false"` keep working and now mean what they say, so a
  trigger with `skip_if_previous_running: "false"` starts overlapping runs from now on.
- `MYSQL_ALLOW_LOCAL_INFILE` given as a quoted `'false'` or through `env_var()` turns local
  infile off. Set it to true where `LOAD DATA LOCAL INFILE` is used.
- A MySQL server as the metadata database is refused at once. It could not finish MageML's
  migrations before; use PostgreSQL, MariaDB or SQLite, and `mage db copy` to move.

## MageML 0.9.4 (2026-12-19)

A patch release from the fourth round of the Linux test campaign and the 0.9.3 follow-ups:
exact decimals into object storage and SQL Server, times in named zones between workers,
replaces that keep the table in R, Rust and Snowflake, exports that create one table at once,
`mage db copy` to move the metadata database, and a 30-day limit on run records. Upgrading
from 0.9.3: read the upgrade notes, since replaces, reserved-word columns, `mage run` with a
release policy and object store decimals change what a pipeline writes.

### Fixes

- `mage db copy <project> --to <url>` copies MageML's metadata database (runs, triggers,
  users, roles, secrets) into an empty one, such as PostgreSQL when a project outgrows
  SQLite: every table with its ids, the sequences set past them, the row counts compared.
  A project moved by starting empty and setting its triggers and secrets again, and left its
  run history behind.
- `replace` keeps the table in every language: R's `write_table(if_exists = "replace")`,
  Rust's `WritePolicy::Replace` (PostgreSQL, MySQL, SQL Server, DuckDB) and Python's
  Snowflake export delete the rows and insert the new ones in one transaction, as Python's
  export already did. They dropped the table, losing its column types, grants and indexes,
  and a view on it made the drop fail; Snowflake ignored `drop_table_on_replace`. Dropping
  stays available: `drop_table = TRUE` in R, `WritePolicy::Recreate` in Rust,
  `drop_table_on_replace=True` in Python.
- DuckDB and PostgreSQL exports keep columns named like SQL reserved words (`day`, `date`,
  `name`, `value`, `status`) as they are: both quote every name, and `export()` renamed them
  to `_day` and so on, while SQL blocks' upstream tables kept `day`. Appending to a table
  made before still finds its `_day` column.
- A DuckDB profile's `DUCKDB_SETTINGS` (`memory_limit`, `threads`, `temp_directory`,
  `s3_endpoint`, `s3_url_style`, ...) is set on every MageML DuckDB connection: SQL, Python,
  R and Rust blocks. Such settings could be set only inside a raw SQL block, for that
  block's connection, so other blocks could not read MinIO or cap DuckDB's memory.
  Credentials are refused there; use environment variables or `CREATE SECRET`.
- `mage run` checks the model versions a block registers against `releases/<model>.yaml`,
  as triggered runs do: it prints each decision, promotes only by an automatic policy, and
  fails the block when the policy's `fail_block` says a failed check does. It registered
  them without a check before.
- Run records are kept 30 days (`MAGE_RUN_RECORDS_RETENTION_DAYS`, `0` keeps them forever):
  once a day the manifests past it go, with the code, environments and file contents only
  they used. `mage storage show` lists the records and `mage storage clean --area
  run_records` prunes them; they grew without bound before (a run a minute added 1,440
  manifests a day).
- A server whose `MAGE_DATABASE_CONNECTION_URL` names a database without its driver
  installed says which extra installs it: "MAGE_DATABASE_CONNECTION_URL is a postgresql
  URL, and its driver (psycopg2) is not installed: install mage-ml[postgres]." `mage start`
  ended with a 129-line traceback whose last line was "No module named 'psycopg2'" (L-232).
- The S3 and Google Cloud Storage destinations keep every digit of a decimal or numeric
  column. They wrote it as a double: 1234567890123456.78 became 1234567890123456.8.
  Parquet files now store a column with a declared scale as `decimal(38, scale)` and one
  without as text; CSV files get the digits. A table whose newest Parquet file has the
  column as a double keeps writing doubles, so its files keep one type (L-231).
- Discovery of MySQL, PostgreSQL and SQL Server tables on the engine declares the scale of a
  decimal or numeric column of up to 38 digits as `multipleOf`: 0.01 for `numeric(18, 2)`,
  1 for `decimal(10, 0)`, 0.0001 for SQL Server's `money`. The S3 and Google Cloud Storage
  destinations write such a column as a decimal of that scale (L-231). A catalog saved
  before keeps working; selecting its streams again adds the scale (L-230).
- The engine's destinations accept a number that is a multiple of the schema's
  `multipleOf`, as the Python destinations do. The check divided floats, and 0.07 / 0.01
  is 7.000000000000001 as floats, so a record with 0.07 or 19.01 under `multipleOf: 0.01`
  was refused. The check now divides the numbers' decimal digits, as fastjsonschema does
  (L-229).
- Times keep their named zones between workers. A column of times in several zones
  crossed as text with fixed offsets: `America/New_York` came back as `UTC-05:00`, so a
  day after 2026-03-07 12:00 there was 12:00-05:00 across the change to daylight saving
  time, not 12:00-04:00. A column of `datetime` objects in one zone came back as pandas
  Timestamps, whose day is 24 hours: 13:00 there. Each value now comes back in its zone,
  as the object it was (`datetime` or Timestamp, zoneinfo or pytz); a one-zone column is
  still a timestamp column for Rust and R blocks (L-228).
- A worker passes a column of dates and datetimes with each value as it is: Arrow made it a
  date column from its first value, so `2026-01-01T12:00:00+00:00` reached the next block
  as `2026-01-01`, its time and zone dropped without an error (L-227).
- The SQL Server destination writes numbers into a `DECIMAL` column of a table made
  beforehand with every digit: records were read as 64-bit floats, so
  `1234567890123456.78` was stored as `.80` and `9999999999999999.99` failed
  `DECIMAL(18, 2)` with "numeric field overflow". Checked on Babelfish; on SQL Server the
  same text goes through bulk load (L-226).
- A block run killed by a timeout or a cancel on the run engine is reported ended. A job
  worker that started while another worker's pipes were being made could keep a copy of
  them, so the killed worker's job never ended for the scheduler and the run waited.
  Pipes are now made close-on-exec at once (I-1112).
- A run whose start meets a locked database (SQLite) or a dropped connection starts on a
  later scheduler pass. It was failed for good, "The run did not start: OperationalError:
  database is locked", and its data was not loaded. After 10 passes in a row with such an
  error it fails with the reason, as other start errors do (L-225).
- A block in a fused stage whose completion meets a locked database (SQLite) or a dropped
  connection is recorded once the database answers, for up to 2 minutes. The record failed
  after SQLite's 5 s wait: the block run stayed running, the scheduler found its process
  gone, and the block ran again; an exporter wrote its rows twice, in 5 runs of 1,000
  under heavy SQLite contention. Each retry is logged, and a completion that still cannot
  be recorded says that a rerun of the block may repeat what it did (L-224).
- Exports that append to one Iceberg table through Trino at once all land. Iceberg commits
  optimistically, and an append that lost to another failed with `ICEBERG_COMMIT_ERROR`
  "Failed to update table due to concurrent updates", which failed its run. Such a commit
  wrote nothing, so the append is made again, up to 8 times with a short, growing wait. A
  commit whose outcome Iceberg does not know is not made again (L-223).
- MySQL, ClickHouse, SQL Server, Db2 and Trino exports that create the same table at once
  all write their rows. Each found no table and ran `CREATE TABLE`, and every one but the
  first failed with "Table ... already exists": eight MySQL exports at once failed seven
  times in every round of twenty, six of eight on ClickHouse, seven of eight on SQL Server
  (Babelfish), on Db2, where they failed on the new schema first, and on Trino's memory,
  Delta Lake and Iceberg catalogs. The export now creates
  the table (and Db2's schema) only if it is not there, and the others append to it; on
  SQL Server, exports that find no table wait for each other under an application lock
  until the first one commits (L-222). With `if_exists='fail'` the create stays plain, so
  of two such exports at once one writes and the other fails with "already exists"
  (I-1110). On MySQL, such creates can end with "1213:
  Deadlock found" (3 rounds in 300 of 16 at once); the export runs its create again. Rust
  blocks' `MySql::write` had the same race and now creates the table the same way.

### Upgrade notes

- A replace from R, Rust or Snowflake now keeps the table's column types: a frame whose
  types no longer fit the table (a new column, text into a number) fails instead of making
  a new table. Use `drop_table = TRUE` (R), `WritePolicy::Recreate` (Rust) or
  `drop_table_on_replace=True` (Snowflake) where the table should follow the frame.
- New DuckDB and PostgreSQL tables that `export()` creates name reserved-word columns as
  they are (`day`, not `_day`). Queries of such new tables select `day`; existing tables keep
  their names, and appends into them still match. `allow_reserved_words=False` gives the old
  names.
- `mage run` of a block that registers a model with a release policy now applies it: with
  `approval: automatic` a passing version becomes champion, and with `fail_block: true` a
  failing one fails the run. Run training with a `manual` policy to keep promotion a
  person's step.
- The first run recorded after the upgrade removes run records older than 30 days: runs
  that old can no longer be compared (`mage run-diff`) or reproduced. Set
  `MAGE_RUN_RECORDS_RETENTION_DAYS` higher, or to `0`, before upgrading to keep them.
- Parquet files from the S3 and Google Cloud Storage destinations hold a new table's decimal
  and numeric columns as `decimal(38, scale)`, or as text when the source declares no scale
  (L-231). pandas reads them as `Decimal` objects, and adding a `Decimal` to a float raises
  `TypeError`: convert with `astype(float)` where code needs floats. Tables that already
  have files keep doubles. `exact_numbers: false` in the destination's config writes
  doubles for every column.

## MageML 0.9.3 (2026-12-17)

A patch release from the third round of the Linux test campaign (Ubuntu 24.04, x86_64, the
system's Python 3.12 and uv's Python 3.14): data integration pipelines that lost or changed
rows, the API and the server's own handlers under odd input, zoned timestamps, and Python
3.14. Upgrading from 0.9.2: read the upgrade notes, since several change what a pipeline
returns or writes.

It also ships skills for coding agents, and the fixes that writing and testing them found.
mage-ml and mageml-engine 0.2.8 ship together: an exported service with typed run variables
needs the new engine.

### Agent skills

- 100 skills for coding agents, in the open Agent Skills format: building pipelines in
  Python, SQL, R and Rust, data connections and types, transformations, exports, data
  quality, debugging, performance, services and streams, ML training to monitoring,
  operations, security, and the UI. Every command and example ran before it shipped.
  [Agent skills](/guides/developer-ux/agent-skills).
- Every skill has the same three sections: **Use another skill when** (the neighboring
  tasks and their skills), **Done when** (claims and the evidence for each) and
  **Gotchas** (symptom, cause, fix). A test checks them in each skill.
- A project's `AGENTS.md` section groups the skills by area in the order work goes, says
  how to work on a task, and names the skill to open first for the common ones.
  `mage agents list` prints the same grouping, and `area` in its JSON.
- The pandas and Polars skills list what pandas 3 and Polars 2 changed, with what to write
  instead; tests check each row against the installed versions.
- `mage agents install` takes `--skills-dir` and `--instructions-file` more than once, for
  agent tools that read other folders or files; a later install cleans folders it no longer
  writes, keeping edited files. `mage agents check` covers every folder and finds stray
  copies. `mage agents pack` zips each skill for agents in web apps.

### Security

- The runs and block runs lists sort by a column only: `order_by[]=query delete` ran a bulk
  DELETE inside a GET (L-096; also in 0.9.2).
- A project folder a request names (`repo_path`, a product's `project`) must be inside the
  folder the server was started on: a viewer could list the files of any folder the server
  can read, and read pipelines and global data products outside the project (L-123). An
  editor could have a global data product's file written into any folder (L-124), a new
  project made in any folder (L-126), and a trigger moved to any folder, where the scheduler
  no longer ran it (L-146).
- Run records no longer keep files that hold credentials (`io_config.yaml`, dbt's
  `profiles.yml`, `secrets.toml`): their passwords went into the data folder with each run's
  code, and stayed after a rotation. Reproducing a run uses the project's own (L-170). The
  copies in records made before 0.9.3 are removed in the background (L-201).
- A viewer can no longer fetch fresh samples of a data integration source (the source runs
  with the project's credentials) or store them (L-141), or test a destination's connection
  to a host of its choosing (L-142); both take an editor, as the pipeline editor does.
- A server without `JWT_SECRET` signed session cookies with a fixed, public key, so anyone
  could sign a cookie's expiry (the token inside still had to be valid). It now makes a
  random key once and keeps it in `<MAGE_DATA_DIR>/secrets/jwt_secret` (also on data folders
  without hard links, such as SMB shares and FAT disks, L-218); every process and the Rust
  gateway use it, and sessions survive restarts. Upgrading signs every user out once.
  Servers on several hosts for one project set the same `JWT_SECRET` on each.
- The frontend's build tools: semver 7.8.6 (GHSA-rfgr-cjwv-66j6) and vite 8.4.4
  (GHSA-p4f5-76q4-ffq7).

### Data integration

- A PostgreSQL `LOG_BASED` sync waits for the changes committed before it started: a
  transaction that took PostgreSQL longer to decode than `logical_poll_total_seconds` was
  read by no sync, while the slot kept the server's log (L-204).
- The PostgreSQL and MySQL destinations write numbers into `numeric` and `DECIMAL` columns
  with every digit: they read each number as a 64-bit float, so `1234567890123456.78`
  became `.80` and `9999999999999999.99` failed a `numeric(18, 2)` column (L-205, L-207).
  The ClickHouse destination writes into a `Decimal` column made beforehand, which stopped
  the sync before (L-211). The Delta Lake destinations write into a `decimal` column of a
  table made beforehand with every digit: through a double, `1234567890123456.78` was
  stored as `.80` without an error (L-213). So does the Trino destination into a
  `DECIMAL` column (L-214).
  Discovery marks `numeric` and `decimal` columns exact, and the PostgreSQL destination makes
  such a column of a new table `numeric` (L-206).
- The batches of one run of a stream with key properties read each row once while the table
  changes: a row updated between two batches made the row at the next boundary miss both,
  and later runs too. Late batches also read faster: 14 ms instead of 158 ms for a batch
  near the end of 2,000,000 rows with an index on the key (L-208).
- A data integration pipeline runs one run at a time across its triggers: two runs at once
  shared the source's batch files, and two runs of 200,000 rows started together left 1,999
  rows in neither, both completed (L-209).
- `mage run` of a data integration pipeline says that a trigger runs it (`mage triggers
  run`); it failed at once with "UnboundLocalError: cannot access local variable
  'source_output_file_path'" (L-210).
- Python data integration connectors run on the Python MageML runs on. They ran as `python3`
  from PATH, another Python wherever MageML's virtual environment was not activated (`uv tool
  install`, a service): every Python connector failed with `ModuleNotFoundError` (L-188).
- The PostgreSQL and MySQL CDC sources write a value into a message as a number only when it
  is a JSON number; a MySQL FLOAT that is NaN or infinite is null (L-173, L-174).
- The guide says what a sync stopped by a crash writes again when it goes on: the batch it
  was writing, updated in place with unique columns and twice without them (L-184).

### Block outputs and timestamps

- A block whose upstream block's outputs were removed after that block completed in the run
  fails and names them; it read an empty input and could complete with wrong data (L-199).
- `mage storage clean --older-than 0` and `mage clean-cached-variables --older-than 0d`
  leave the outputs of runs that have not ended: during a `mage run` they removed its first
  block's outputs, and the block that read them got no rows and no error (L-187).
- Zoned timestamps come back in UTC from SQL blocks on DuckDB, Trino and ClickHouse, from
  `Postgres.load()` and from `ClickHouse.load()`, as from read_sql, the Arrow loads, R and
  Rust blocks: they came in the machine's zone, as mixed offsets in an object column, or
  without their zone (L-182, L-183, L-191, L-198).
- A worker passes pandas Timestamps in several zones with each zone and their nanoseconds;
  they came back in the first one's zone (I-1052).
- Golden files compare floats to 9 significant digits as well: a sum whose last bit
  differed on a 12-digit boundary read as "values differ" (L-203).
- Block outputs in object storage (`remote_variables_dir` s3:// or gs://) no longer leave
  empty `s3:/...` folders in the server's working directory for each block of each run
  (L-108).

### API

- Lists and records under a parent they are not made under, creates under a parent their
  resource does not read, and odd query values (paging, NUL characters, statuses, sort
  columns, filters, a value that is no number, an enum, a regular expression or a format)
  are a 400 or a 404 instead of a 500 with the server's traceback (L-089 to L-100, L-105,
  L-147, L-159 to L-166). `GET /api/users?_format=...` recursed without end.
- The server's own handlers (events, event matchers, API triggers, block analyses) refuse
  odd bodies and ids with a 400, 401 or 404; with sign-in on, a POST body that is JSON but
  not an object failed every API request it reached (L-101 to L-104).
- Writes with a field of the wrong kind (a relationship sent as JSON, role, permission or
  user ids that are not ids, a value outside an enum, a boolean given `'x'` or 1.5, a path
  that is not text or holds a NUL, text where a number goes, a block without a type, a
  custom template of another kind, null where a pipeline or block update needs a value, a
  widget's blocks that are not names, a pipeline saved with a block without a uuid) are a
  400 that names the field; each was a 500 (L-129 to L-137, L-140, L-144, L-148, L-150,
  L-155, L-157). A files list of a folder that is not there is a 404, and a log path
  outside the pipeline's logs a 400 (L-162, L-165).
- On PostgreSQL, a value the database refuses in a write (text where a number goes, a number
  out of range, a string too long, a NUL character, a missing required value) is a 400 with
  the reason; it was a 500 with the statement (L-127).
- `PUT /api/pipelines/:id/blocks/:id` writes the `content` it is sent, as its reference says
  (L-196), keeps the `executor_config` it is sent and refuses another `language` with 400
  (L-200). A block whose name is near the 255-byte limit can have its code saved (L-197).

### Python 3.14

- A streaming source that reads with `read_async` runs on 3.14: `asyncio.get_event_loop()`
  raises there when no loop is set, and the stream failed at once (L-106).

### Performance

- A scheduler pass on PostgreSQL makes about a third fewer round trips: 1,000 runs due
  together, 45,010 statements before, 31,010 after (27.4 s to 25.5 s with the database on
  the same machine; more with a database across a network) (L-109).
- The server and the scheduler give the memory they freed back to the system. A list of
  10,000 runs takes about 160 MB while the server builds it, and the server's memory stayed
  near that mark afterwards: in the 72-hour soak it rose 25 MB a day. Every minute the
  server checks its memory; after 16 MB of growth it runs a full garbage collection (about
  40 ms) and glibc's `malloc_trim`. Reading a run list that grew to 10,000 runs, the server
  ended at 266 MB, against 340 MB before. `MAGE_MEMORY_RELEASE_SECONDS` sets the interval;
  `off` turns it off (L-212).

### Fixes

- A SQL client's `load()` that returns exactly its row limit (10,000,000 by default) warns
  that the result may be cut and names `limit=`; a larger table came back cut without a
  word.
- Raw DuckDB SQL blocks no longer print pandas' "only supports SQLAlchemy connectable"
  warning, and keep integer columns with NULLs as integers, as other DuckDB blocks do.
- `mage run` sets `execution_date` (in UTC) and the interval variables, as the editor and
  scheduled runs do: blocks written for scheduled runs, such as the Amplitude loader template,
  failed under `mage run` with `KeyError: 'execution_date'`.
- `mage preview`'s help says PostgreSQL and DuckDB SQL blocks run into a preview schema; it
  said SQL blocks never run in previews.
- `mage run` of a pipeline with a block that declares resources (memory, cpu, uses) runs it
  as a stage and records the run; it ran on an older path that recorded nothing.
- A pipeline whose `metadata.yaml` does not load is named in a warning when a block it uses
  is renamed or deleted; it was skipped without a word and kept the old block.
- The Rust `mage` commands take a project's real folder, as the server and Python commands
  do since projects opened through a link use their real folder: `mage config` printed the
  path as given.
- Files named with a compression after their format (`out.csv.gz`, `.json.bz2`, `.xz`,
  `.zst`) load and export with FileIO, S3, GCS and Azure Blob Storage, for pandas and
  Polars frames: the format was taken from `gz` and failed, and S3, GCS and Polars frames
  were read or written uncompressed. Local files read or written by pandas still stream;
  a `.zst` file of several frames is read whole (L-220).
- A run started by the API is written with its block runs, in one transaction. The run was
  written first; a scheduler pass that read it in between made a second set of block runs,
  both ran, and in the 72-hour soak test one run's exporter wrote its 1,000 rows four times,
  then the run failed. Without Redis, the server and the scheduler took no lock against
  each other here. Creating a run also takes one commit less (L-215).
- A block whose process died while the disk that holds the project's data was full says
  so; the error said it "may run out of memory or crash in native code" (L-216).
- Two PostgreSQL exports that create the same table at once both write their rows. Both ran
  `CREATE TABLE`, and the second failed with "duplicate key value violates unique
  constraint pg_type_typname_nsp_index". An export that finds no table now takes a
  transaction lock on the table's name and looks again; an export into a table that exists
  takes no lock (L-217).
- The audit log's download has every event the filters match: it asked for 10,000 once and a
  longer log was cut without a word (L-110).
- A server whose metadata database refuses its login stops at the start with the reason; it
  said it was running and every request failed. A database not up yet is waited for, up to
  `MAGE_DATABASE_WAIT_SECONDS` (60) (L-171).
- An update of a global data product changes only the fields it sends: one that left out the
  uuid renamed the product to null, which broke every create after it (L-125).
- A trigger update that names a pipeline that is not there is refused before it is saved
  (L-128). An update does not change a record's id: a trigger's update could renumber it,
  and on SQLite its runs were left on the old number (L-138).
- `mage preview` runs against a run made with `mage run`: it failed every time with
  "join() argument must be str ... not 'NoneType'" (L-139).
- Updating a chart no longer breaks its pipeline: the chart was also saved among the
  pipeline's blocks, and the pipeline could no longer be opened or run ("Pipeline is invalid:
  duplicate blocks with uuid") (L-154). A block rename is checked before anything changes
  (L-153). A block cannot be renamed to the uuid of a widget, callback or conditional of its
  pipeline (L-152), and a widget with a block's uuid or a cycle is a 400 (L-149). Saving a
  trigger to a pipeline's triggers file takes one of that pipeline's triggers (L-151).
- Version control: a file whose path has a space (or a quote) can be diffed, staged and
  reverted, and branch and remote names are one argument to git (L-158).
- A tag needs a name: one saved without it made the tags list fail for everyone (L-143).
- Reading the sample of an output with more than 1,000 columns no longer prints a KeyError
  traceback for each column the sample leaves out (L-172).
- The dbt Cloud client sends the `git_branch` it is given when it triggers a job run; the
  run used the job's default branch (L-176).
- `mage golden`, `mage preview`, `mage run-diff` and `mage reproduce` work in a project
  whose server never started (L-192). `mage examples stream` and `mage workers assign` say
  when a folder is not a MageML project; the first wrote its pipeline into it (L-193).
- Redshift connections send TCP keepalives after 5 minutes without traffic; a load from a
  cluster gone without a reset waited about 2 hours (L-202).
- Writing a float column with `inf` to MySQL says which column MySQL cannot store (L-195).
- A block run's outputs after its block left the pipeline say so (L-090); an integration
  source of a block the pipeline lacks is a 404 (L-092). A block output's CSV download of a
  pipeline, block or run that is not there is a 404 (L-116).
- `with MySQL.with_config(...) as loader: loader.execute(...)` saves the statement when the
  block ends without an error, as Postgres now does: MySQL, SQL Server, Oracle, Redshift
  and Db2 open a transaction for it, and closing the client rolled it back without a word.
  An error still rolls it back, and a commit that fails (a deferred constraint) still closes
  the connection (L-221).
- `mage logs --level error` shows lines logged as EXCEPTION, with the traceback under each:
  a sync whose streams could not start had its only error there, and `--level error`
  printed nothing.
- A failed `mage run` keeps each failed block's error (its own frames and the exception)
  in the run's record: `mage runs show` prints it and has it in `--json` as `error`, after
  the terminal's output is gone. `mage health` shows that error for runs of `mage run` and
  points to `mage runs show`, not to `mage logs`, which has no lines for them.
- Blocks get a logger in `mage run` too (`kwargs['logger']` was None there), and loggers
  take logging's `%` arguments (`logger.info('%d rows', n)` raised TypeError in triggered
  runs).
- `uv run --with <package> mage ...` runs with the added packages: the `mage` script
  started the project's own Python, so `uv run --with "pyspark[connect]" mage spark-stream`
  could not find PySpark.
- `FileIO.export` and R's `write_file` write to a temporary file and rename it: a failed
  write left half a file where the last good one was. Rust blocks' local `sink` likewise.
- `FileIO.export` makes the folder of a first write, as R and Rust blocks do; it failed with
  "Cannot save file into a non-existent directory".
- Rust blocks: a failed local `sink_parquet` could leave its temporary file beside the
  target. Local writes are staged in a folder that is removed whole.
- `mage feature-store training-set` and the Feature stores page say how many entity rows
  Feast's own join leaves out (the file offline store drops a row whose latest value is
  older than the view's TTL); the training set keeps them, with NULLs.
- `with Postgres.with_config(...) as loader:` commits statements run with `execute` when
  the block ends without an error; a DELETE run that way changed nothing. Rust's
  `Postgres::write_after` runs statements and a write in one transaction.
- R and Rust blocks read an IBM Cloud Object Storage profile's `IBM_COS_ENDPOINT` and HMAC
  keys; they sent requests to AWS. A COS profile with only an IAM key says that R and Rust
  need HMAC keys.
- dbt: a model block written by hand runs (`file_source.path` is read when `file_path` is
  missing); a Python block feeding a dbt model declares its source before dbt compiles; dbt
  events print once in `mage run`; an error inside the error note no longer replaces the
  block's own error.
- `mage reproduce` judges a block by its recorded digests when a later `mage run` replaced
  the original's stored outputs; a faithful reproduction was reported as different.
- `mage shares` opens the project's database: it crashed once a share named a dataset.
- `mage outputs show` prints geometries as WKT instead of WKB bytes.
- `mage pipelines validate` checks block types, languages, decorators and Python syntax;
  it passed files with a syntax error or an unknown type.
- `mage pipelines show` shows each pipeline's retries, concurrency and executor, with where
  each value is set.
- A streaming run whose settings read an unset environment variable stops with the
  variable's name instead of falling back to Python and retrying.
- An exported service checks run variables against the pipeline's types (needs
  mageml-engine 0.2.8) and answers 400 with every problem.
- MySQL blocks in Python read `MYSQL_SSL_MODE` and `MYSQL_SSL_CA`; `VERIFY_CA` is refused,
  as in Rust.
- DuckDB 2 works: files are written in the 1.5 format older readers open
  (`MAGE_DUCKDB_STORAGE_VERSION` overrides). Raw DuckDB SQL blocks keep integer columns
  with nulls as integers. R blocks wait for a DuckDB file another process holds.
- Blocks run in the project folder in `mage run` and the editor, as in triggered runs, so
  relative paths mean the same everywhere; kernel restarts use the current project folder.
- New projects ignore the default DuckDB file in Git.
- A Rust block with `//` inside a string (a URL) is read correctly; it reported a missing
  function.
- MLflow runs of a block run are found by all of MageML's tags, not the block run's id
  alone, which repeats across databases sharing a tracking server.
- The local Amplitude server answers Event Segmentation, so the Amplitude tutorials run
  without an account.

### Release and packaging

- The Linux ARM64 engine is built for 64 KiB memory pages too: built for GitHub's 4 KiB
  runners, its allocator (jemalloc) would abort at start on ARM64 kernels with 64 KiB pages
  (RHEL's kernel-64k, NVIDIA Grace, some Ampere systems) (L-219).
- New versions of the engine (`mageml-engine` 0.2.8: the gateway's policy matrix, L-156; the
  CDC number check, L-173; the PostgreSQL CDC wait, L-204; exact numbers, L-205 to L-207,
  L-211, L-213 and L-214; batches after the last row, L-208) and ColumnAtlas
  (`column-atlas-native` 0.2.11, the shared number check, L-178). The engine's object
  storage connector no longer depends on `http` and `async-trait` (L-181).
  `mage-ml[integrations]` and `mage-ml[services]` need the engine 0.2.8. clickhouse-connect
  0.14.0 or later (L-198).

### Upgrade notes

- A project opened through a symbolic link is its real folder. Its data folder (the SQLite
  database, the runs, the block outputs) was named after the path as given, so a project
  opened as `shop_link` kept a history apart from the same project opened by its real path.
  On the first start through the link, the folder kept under the link's name moves to the
  real folder's name, with a link left in its place; if both folders have data, both stay
  and the server's log names them. Triggers stored with the link's path take the real path
  (L-048).
- API lists answer at most 10,000 records a page. A larger `_limit` gets 10,000, with
  `metadata.next` true when there are more: a script that asked for every record at once
  now reads the rest with `_offset` (API reference, "Pages"). A negative `_limit` reads as
  0; on PostgreSQL, -2 and less answered 500 (L-107).
- Two triggers of one pipeline cannot have the same name: creating or renaming a trigger to a
  name another trigger of the pipeline has answers 400. With two of one name, the trigger of
  the same name in the pipeline's triggers.yaml was not applied (L-169).
- Zoned timestamps come back in UTC from SQL blocks on DuckDB (`TIMESTAMP WITH TIME ZONE`;
  they were in the machine's zone), from `Postgres.load()` (a column whose rows span a
  daylight saving change was an object column of mixed offsets) and from Trino SQL blocks
  (rows in two zones made an object column) (L-182, L-183, L-191). The instants are the same;
  code that read the local wall time from them reads UTC.
- ClickHouse SQL blocks and `ClickHouse.load()` return a `DateTime64(p, 'UTC')` column zoned
  in UTC, as they already returned columns in other zones; it came back naive, so a frame
  written with UTC timestamps came back without its zone. Code that compares such a column
  with a naive timestamp raises `TypeError`: compare with a zoned one, or pass
  `tz_mode='naive_utc'` to `ClickHouse(...)` for the previous result. Golden files recorded
  from those blocks report the column as `datetime -> datetime_tz`: record them again.
  clickhouse-connect 0.14.0 or later is required (L-198).
- A block whose upstream block's outputs were removed after that block completed in the run
  fails and names them, with the block to run again. It read an empty input, as from a block
  that returned None, and could complete with wrong data: a retry after `mage storage
  clean`, or an executor whose outputs were on a disk the next block did not see. The check
  uses the output digests of run records: local outputs, `MAGE_RUN_RECORDS` on (L-199).
- Run records made before 0.9.3 kept a copy of `io_config.yaml`, `profiles.yml` and
  `secrets.toml` with each run's code, with their passwords in clear under `.run_records`.
  The first run recorded after the upgrade removes those copies in the background, once per
  records folder (`.run_records/credentials-removed.json` says when). Restoring an old run's
  code writes the project's current credential files, as it already did (L-201).
- Golden files hold a second pair of hashes with floats rounded to 9 significant digits, and
  an output compares equal when either pair matches: a sum whose last bit differed on a
  12-digit boundary read as "values differ". Files recorded before compare as they did;
  `mage golden record` adds the pair (L-203).
- A PostgreSQL `LOG_BASED` sync (PostgreSQL 14 and later) waits for the changes committed
  before it started, up to an hour without a change, instead of stopping after
  `logical_poll_total_seconds`. PostgreSQL decodes a transaction whole before sending any
  of it, again for each new connection, so a transaction whose decoding took longer than
  the window was never read: each sync stopped with no rows while the slot kept the
  server's log. Nothing was lost; the changes waited (L-204).
- The PostgreSQL destination writes numbers into `numeric` columns with every digit the stream
  gives. It read each number as a 64-bit float and staged upserts as `double precision`, so
  values with more than 15 significant digits changed (`1234567890123456.78` became `.80`)
  or failed a `numeric(18, 2)` column with an overflow (`9999999999999999.99`) (L-205).
- Discovery of PostgreSQL, MySQL and SQL Server sources marks `numeric` and `decimal` columns
  exact (`"format": "decimal"` on the number), and the PostgreSQL destination makes such a
  column of a new table `numeric`; it made `double precision`, which keeps 15 to 17
  significant digits. Catalogs discovered before keep their schemas, and existing tables
  their column types; a stream discovered again makes `numeric` columns in tables made from
  then on. Code that reads such a table with psycopg2 gets `Decimal` values (MageML's
  `Postgres.load()` returns floats unless `exact_numbers` is set) (L-206).
- The MySQL destination writes numbers into `DECIMAL` columns with every digit; it read them
  through a 64-bit float (`9999999999999999.99` was out of range for `DECIMAL(18, 2)`) (L-207).
- The ClickHouse destination writes numbers into a `Decimal` column of a table made
  beforehand, with every digit; such a column stopped the sync with "Altering columns is
  not supported" (L-211).
- The Delta Lake destinations (S3 and Azure) write numbers into a `decimal` column of a
  table made beforehand with every digit. They cast a double to the column's type:
  `1234567890123456.78` was stored as `1234567890123456.80` with no error, and
  `9999999999999999.99` failed `decimal(18, 2)`. Digits past the scale are rounded half
  away from zero, as before (L-213).
- The Trino destination writes numbers into a `DECIMAL` column of a table made beforehand
  with every digit. Each number was sent as a `DOUBLE`, which Trino converted to the
  column's type: `1234567890123456.78` was stored as `.80`, and `9999999999999999.99`
  failed `DECIMAL(18, 2)` (L-214).
- The batches of one run of a data integration stream with key properties (a primary or
  unique key) read each row once while the table changes (PostgreSQL, MySQL and SQL Server sources on the engine). Each
  batch after the first read its slice at an offset: a row updated between two batches
  moved to the end, the row at the next boundary was read by no batch, and the run's bookmark
  went past it, so no later run read it. A batch now continues after the last row of the one
  before; late batches also read faster (L-208).
- A data integration pipeline runs one run at a time, across its triggers: a run started while
  another is going waits for it (or is cancelled with `on_pipeline_run_limit_reached: skip`).
  Two runs at once shared the source's batch files and bookmarks: two runs of 200,000 rows
  started together left 1,999 rows in neither, both completed. A higher
  `pipeline_run_limit_all_triggers` does not apply to these pipelines (L-209).
- `mage run` retries a failed block as its `retry_config` says (the project's, the
  pipeline's and the block's), as triggered runs do; it made one attempt before. A block
  with retries set can take longer to fail; `mage run --no-retry` makes one attempt.
- The server and the scheduler give memory back to the system after 16 MB of growth,
  checked every 60 s (garbage collection, then malloc_trim on Linux).
  `MAGE_MEMORY_RELEASE_SECONDS` sets the interval; `0` or `off` turns it off. No action is
  needed.
- A server without `JWT_SECRET` now signs session cookies with a key it makes in
  `<MAGE_DATA_DIR>/secrets/jwt_secret`: every user is signed out once after the upgrade.
  Servers on several hosts for one project need the same `JWT_SECRET` on each.

### Known issues

- Numbers into the SQL Server and object store destinations still go through a 64-bit
  float: a value with more than 15 significant digits can change. New MySQL, ClickHouse,
  Delta Lake and Trino tables keep a double for numbers; make the table with decimal
  columns first to keep every digit.

## MageML 0.9.2 (2026-12-13)

A patch release from the second round of the Linux test campaign (Ubuntu 24.04, x86_64, the
system's Python 3.12 and uv's Python 3.14): PostgreSQL as the metadata database and as a
source, network faults, the mage command on PostgreSQL, security fixes for data apps and the
API, and Python 3.14. 0.9.1 was not published on its own: its changes, in the next section,
ship in 0.9.2. Upgrading from 0.9.0: read the upgrade notes of both sections.

### Security

- A data app answers MageML's proxy only. Its port on 127.0.0.1 answered any user of the
  host, whatever the app's role; each start now gives the app a secret the proxy sends, and a
  request or websocket without it gets 403 (Streamlit, Dash, Shiny). `mage apps`, which runs
  an app without the server, is unchanged (L-056).
- With sign-in on, a caller without a session gets the same refusal for a record that exists
  and one that does not. The answer was 403 for an existing pipeline, user, role, block or
  project file and 404 for a missing one, so the frontend's public API key was enough to list
  them (L-075).
- The runs and block runs lists sort by a column only. They looked the sort's name and
  direction up as attributes of the model and called the result, so anyone allowed to list
  runs could call its methods: `order_by[]=query delete` started a bulk delete of every run,
  rolled back only because the next step failed, and `order_by[]=metadata clear` cleared the
  server's table metadata (L-096). Since upstream Mage.
- `sslmode=verify-ca`, or `require` with a root file, trusts the certificates of `sslrootcert`
  alone, as libpq does: the engine, Rust blocks and the CLI also trusted the public certificate
  authorities while skipping the name check, so any publicly trusted certificate passed.
  Without `sslrootcert`, `verify-ca` reads `~/.postgresql/root.crt`; `sslrootcert=system`
  trusts the public authorities and checks the name. A MySQL stream source with `verify-ca`
  trusts its `sslrootcert` alone, and Rust blocks refuse `MYSQL_SSL_MODE` `VERIFY_CA`, since
  their MySQL client cannot leave the public authorities out (I-1051).

### PostgreSQL

- MageML's connections to its metadata database notice a server gone without a reset (a
  failover, a dropped network) in about a minute: the scheduler and the server's requests
  waited for libpq's default, about 2 h 11 min on Linux (L-077). Keepalive settings in the
  URL win.
- The `options` of `MAGE_DATABASE_CONNECTION_URL` reach MageML's connections (a
  `statement_timeout` in the URL was ignored), and a schema written `-csearch_path=x`, as
  SQLAlchemy's docs write it, is found: with a role that may not write to `public`
  (PostgreSQL 15 and later) the server started without tables (L-080). With
  `MAGE_GATEWAY=on`, a schema option with a space (`-c%20search_path%3D...`, as the docs write
  it) no longer breaks every gateway connection (L-088).
- Loads through the Rust PostgreSQL client (Polars loads, Rust blocks, binary COPY) keep the
  connection's keepalive settings, 300 s by default: they used the client's 2 hours (L-078).
- MySQL connections probe a server that stopped answering, after 300 s; a load waiting on a
  dead server never ended (L-079).
- Checked: the metadata database on PostgreSQL 13 to 18, through PgBouncer in transaction
  pooling, and through a restart; two MageML hosts on one database with one of them cut off.

### The mage command on PostgreSQL

- `mage runs list` and `mage doctor` panicked on a PostgreSQL metadata database, and `mage
  status` did while a run was running (L-084); `mage health` failed (L-086).
- The Rust front end reads libpq's `sslmode=verify-ca` and `verify-full` and `sslrootcert`,
  and checks the server's certificate as the engine does: such URLs were "invalid connection
  string" (L-083).
- `mage runs wait`, `mage logs -f` and `mage health` give up on a database that stopped
  answering after about a minute (L-085).
- Errors from PostgreSQL say what the server said instead of "db error"; `mage doctor` says
  when the database has no MageML tables (L-087).

### Python 3.14 and workers

- The editor's terminal starts on uv's Python builds for Linux, which lack
  `posix_spawn(setsid=True)` (L-076).
- Objects of a class defined in a block do not cross between MageML and a Python worker on
  another Python version: they carry the class's bytecode, and the process that read them
  crashed with a segmentation fault. The block now fails and says to define the class in a
  module both import, or to give the worker MageML's Python (L-081).

### Other

- A scheduler pass that starts many runs at once takes time in proportion to them: 1,000
  triggers due together took 27 to 51 s, now 15.5 s (L-073).
- The CLI reference's example of a mistyped command shows the link the CLI prints (L-074).
- The metadata database page covers the PostgreSQL URL's options and TLS settings, when
  MageML gives up on a silent server, PgBouncer and PostgreSQL 13 to 18.

### Release and packaging

- New versions of the engine (`mageml-engine` 0.2.7: the stream fixes of 0.9.1 and the
  certificate checks), ColumnAtlas (`column-atlas-native` 0.2.10, the Rust client's
  keepalives) and the CLI (`mageml-cli` 0.1.2, the mage command on PostgreSQL).

### Upgrade notes

- PostgreSQL `sslmode=verify-ca` without `sslrootcert` needs `~/.postgresql/root.crt`, as
  libpq does; `verify-full` trusts the public certificate authorities. A MySQL stream source
  with `verify-ca` needs `sslrootcert`. Rust blocks refuse `MYSQL_SSL_MODE` `VERIFY_CA`: use
  `VERIFY_IDENTITY` (with `MYSQL_SSL_CA` for a private CA).
- A data app is started through MageML's launchers (`mage_ai.apps.launch_streamlit`,
  `launch_shiny`); `mage apps` runs one as before.

### Known issues

- A project opened through a symbolic link keeps its runs under the link's name (L-048).
- A scheduler pass on PostgreSQL makes about 45 round trips a run: 1,000 runs due together
  start in about 30 s (15 s on SQLite).

## MageML 0.9.1 (not published: in 0.9.2)

The first round of a test campaign on Linux (Ubuntu 24.04, x86_64): fixes for security,
data safety, the CLI, the editor's kernel, streams and the UI at narrow widths. It ships in
0.9.2. Upgrading from 0.9.0: read the upgrade notes below on `mage start`'s address and on
orjson.

### Security

- `mage start` answers on this machine only (loopback) unless `--host` or
  `MAGE_LISTEN_ADDRESS` says otherwise: its default host bound every network interface while
  the owner account kept its default password (L-001). In a container it still answers every
  interface.
- Pages on other ports or subdomains of the same site can no longer use the sign-in cookie
  to run code in the editor, type into the terminal or write: the sockets and cookie-signed
  writes require the server's own origin or one in `MAGE_ALLOWED_ORIGINS` (L-006).
- The editor's kernel listens on Unix sockets in a folder only its user can open: over TCP on
  127.0.0.1, any local user could read every block's output from its IOPub socket (L-050).
  Windows keeps TCP.
- The file API neither reads nor deletes a file outside the project by its path (L-004); an
  imported pipeline zip cannot write outside the project (L-008).
- Failed queries no longer show their bound values (tokens, emails) in errors and logs
  (L-010); the SQLite metadata database is readable by its owner only (L-011).
- Under umask 077, `mage init` makes the project's files private: `io_config.yaml` was
  readable by every user of the host (L-045).
- The version control page runs git without a shell: a commit message's `$USD` was expanded
  and its backticks run as a command (L-065); a version control project must be a folder of
  the base path (L-066).
- Dependencies: orjson, which has unpatched critical advisories, is replaced by meteorjson
  through the extras that brought it (apps, chroma, dbt, trino, all) (L-042); the engine takes
  lettre 0.11.26, p521 0.14.1 and ecdsa 0.17.1 (L-038).

### Data and the metadata database

- An upgrade of the SQLite metadata database stopped partway (Ctrl+C, the OOM killer, a
  container stop) changes nothing: it left a column added under the old revision, and every
  later start failed with "duplicate column name" (L-051).
- Reads of the SQLite metadata database no longer fail with "database is locked" while a
  commit is slow (L-002).
- `mage triggers create`, `edit`, `on`, `off` and `run`, `mage secrets set` and `delete`,
  and `mage backfills create`, `run` and `cancel` write to the project's database: run beside
  the project, as the CLI reference shows, they wrote to a database named after the current
  folder, which the server never read (L-060).
- A global data product needs a uuid: one created without it broke every later create, and
  another spelling of a name replaced an existing product (L-062). Git branch, promotion and
  version control requests with odd input answer 400 or 404 instead of 500 (L-063, L-064).
- PostgreSQL CDC streams: a read dropped part way loses no change and leaves no half-made
  slot; a stream shows running once its source answered (L-023 to L-025).
- Block outputs: times of several zones in one column keep their offsets, and object ints and
  times cross to Python workers as they are (L-013, L-016).

### Running pipelines

- A Rust block is rebuilt when MageML's block SDK changes, whatever its files' times: after an
  upgrade, blocks could keep the old SDK (L-047); a build file cut short by a crash is rebuilt
  (L-007).
- Memory admission and crash messages see the container's memory limit (L-019).
- A scheduler that cannot renew its lease stops scheduling first (L-014).
- Python stream sources: a dropped read no longer kills the worker (L-032).
- Rust blocks find rustc where a linked cargo really is (`/usr/bin/cargo` pointing to
  rustup's proxy failed with "No such file or directory: '/usr/bin/rustc'") (L-070), and
  pipeline environments find uv in `~/.local/bin` when it is not on PATH, as in a systemd
  service (L-071).
- A project's resources count the CPUs its quota allows (docker `--cpus`, a Kubernetes CPU
  limit): blocks were admitted as if every CPU of the host were there (L-069).

### The CLI

- `mage --version` (L-057).
- A missing file, folder or pipeline is one line with the command's help, not a traceback;
  `DEBUG=1` shows the traceback (L-054). A failing block test shows the test, not MageML's
  internals (L-058). `mage reproduce` prints its report, not the run's log records (L-061).
- `mage approvals`, `approve` and `verify-fusion` work before the server's first start (L-055);
  `mage r add` and `mage rust add` before the environment exists say to create it (L-053).
- `mage init` opens no database and starts in 0.16 s instead of 0.27 s (L-046); `mage init`
  into an existing folder says so (L-020); `mage run` names a cycle and a missing block file
  (L-021).

### The server and editor

- The server starts when the system has no file watch to give (inotify instances used up)
  (L-049).
- The Terminal page shows the shell's own prompt. The terminal's bash took the server's
  environment, and a server started from zsh with an active virtualenv passed on its
  exported `PS1` in zsh syntax, which bash printed as "bad substitution" on every line
  (I-1050).
- Setting up logging no longer imports the Kubernetes client: an idle server uses 139 MB
  instead of 171 MB and its scheduler process 102 MB instead of 137 MB (L-072).
- Faster pages and runs: `/api/status` reads no kubeconfig outside Kubernetes (L-028), the
  kernel keeps no IPython history (L-029), a block output's type check loads SciPy only in use
  (L-030).

### The UI

- On a phone: the whole logo, the templates page, the compute page and a sync run's card fit
  (L-037, L-039 to L-041). The audit log and setting rows keep their text whole (L-035, L-036).
- A run's side panel tabs (block outputs, dependency tree) show again on wide screens: since
  0.9.0 a header covered them (L-043).

### Release and packaging

- The Docker image builds again: Node 25 and later images ship no yarn (L-044).
- CI's actions from outside GitHub run at a pinned commit (L-012).

### Docs

- The pipeline-to-production tutorial's contract step shows what a run prints (L-059).

### Upgrade notes

- Outside a container, `mage start` binds loopback by default. To serve other machines, pass
  `--host 0.0.0.0` (or set `MAGE_LISTEN_ADDRESS`) after changing the owner's password. A page
  served from another origin that calls MageML needs that origin in `MAGE_ALLOWED_ORIGINS`.
- `mage-ml[apps]`, `[chroma]`, `[dbt]`, `[trino]` and `[all]` install meteorjson, whose shim
  makes `import orjson` load it; `uv pip check` reports orjson missing for the packages that
  name it, which `scripts/pip_check.py` accepts.

## MageML 0.9.0 (2026-12-08)

### A `mage` command in Rust

- `mage` is a Rust program now, the `mageml-cli` package that MageML installs. Help and the
  commands that read state answer themselves: `mage runs list` takes 24 ms instead of
  402 ms, `mage help` 24 ms instead of 96. Commands that need Python start it, as before;
  `MAGE_CLI=python` runs every command in Python.
- New commands: `mage pipelines list, show, graph and validate`, `mage triggers list, show,
  create, edit, on, off and run`, `mage runs list, show, wait, retry and cancel`, `mage logs`,
  `mage backfills list, create, run and cancel`, `mage secrets list, set and delete`,
  `mage variables list, set and unset`, `mage health`, `mage status`, `mage doctor`,
  `mage config`, `mage upgrade-check`, `mage tui` (a terminal dashboard) and shell
  completions.
- An error says what went wrong and what to run next, and links the command's help and its
  section of the reference. A mistyped command or subcommand gets a suggestion.
- A reference written from the commands, with examples and their real output:
  [CLI reference](/cli/index). Tutorial:
  [Watch pipelines from the terminal](/guides/pipelines/watch-from-the-terminal).
- In a project whose server never started, `mage triggers create`, `on` and `run` create the
  database first, and `mage runs list` says there are no runs (I-1035). Output into a pipe
  or a log keeps whole lines instead of cutting them at 80 columns (I-1033).
- Setting and deleting a pipeline's variables work for a project other than the default
  one (I-1032); a secret set before key ids can be deleted (I-1021); a backfill that never
  started can be cancelled (I-1024).

### Data files open as tables

- CSV, TSV, Parquet, Arrow, JSON lines, JSON arrays and their gzip or zstd copies, and
  Excel or OpenDocument workbooks, open in Column Atlas from the file tree: the rows, each
  column's type, and a summary of each column over the whole file, instead of the raw
  text. A folder of Parquet files, partitioned or not, opens as one table (Open as table in
  its menu). Tutorial: [Explore data files](/guides/pipelines/explore-data-files).
- A file that fails to convert leaves nothing beside the cache (I-1036).

### Known issue, withdrawn

- The Kafka stream that "started and then read nothing" in CI was a test fault, not
  MageML's: the test sent messages stamped 2025-11-24, and Kafka's 7-day retention deleted
  them before the stream read them. Streams are not affected (I-1048).

### Block outputs that store, show and reach the next block as they were

- A sweep of 43 hard Python values, 23 R values and 23 DuckDB types through every path an
  output takes (the editor's run, its preview, CSV download, the next block in Python and
  R, a scheduled run) found these, now fixed: a pandas DataFrame with a column of your own
  objects, repeated column names, or names equal as text failed the block (it is stored
  with pickle now, with a warning); a dict nested 2,000 deep failed the block; an object of
  a class defined in the block's file reached the next block as a description; a set reached
  it as its first item; a generator was dropped without a word; an R complex column failed
  the R block, and repeated names failed the R block after them. A list of records still
  reaches the next block as separate outputs, as in Mage, and the log now says so. New
  page: [Block outputs](/guides/blocks/block-outputs) (I-974 to I-981).

### Python workers that run as one

- Pipeline runs use Python workers whose packages resolve at the same versions as one
  environment: one process and one cold start for their blocks instead of one per worker.
  MageML checks and builds it in the background, never while a run waits; until it is
  ready, and whenever it cannot be built, runs use each worker as before. The pipeline's
  settings (Size and speed) say which workers run as one and why others do not, with Check
  now and a switch; each block's log says where it ran. The notebook keeps each worker
  apart. Off with `worker_merge: false` per pipeline, `combine = false` per worker or
  `MAGE_WORKER_MERGE=off`. Tutorial: [Run Python workers as one](/guides/pipelines/workers-as-one).
- Workers whose packages break each other once installed together, even at the same
  versions (a plugin, an optional dependency a library looks for), stay apart: the merged
  environment imports all its packages after it is built, and a package that fails there
  but imports in its own worker keeps them apart, named in the settings and the block's
  log (I-992).

### A real terminal

- The Terminal page and the editor's terminal are a terminal emulator (xterm.js): Python
  3.13 and 3.14's REPL, `vim`, `less`, `top`, progress bars and the shell's line editing
  work, and the shell knows the pane's size. Ctrl+C stops the running command, also on a
  server started in the background, whose shells used to ignore it (I-985). Find
  (Cmd+F or Ctrl+Shift+F), zoom (Cmd or Ctrl with `=`, `-`, `0`), tabs you can rename,
  colors in light and dark themes, and project files in the output that open in the file
  editor. The page connects again after `exit` or a server restart (I-986); a closed tab
  ends its shell (I-990); the shell starts in the project's folder (I-996). Page:
  [Terminal](/guides/developer-ux/terminal).

### Smaller fixes

- `mage help` from the Python CLI failed on a fresh install, which resolves typer 0.29
  (I-1044).
- `MAGE_SERVICE_LOG_LEVEL=debug` stopped a stream's Python worker at start; the level is
  read in any case now (I-1040).
- Running a block in the editor clears its earlier output at once; it stayed until the run
  sent something (I-1042).
- **Data apps can no longer act as their reader.** An app's page ran on MageML's origin
  with the reader's session: its scripts could call the API as an admin who opened it.
  Each app answer now limits where its scripts connect, and the app's server can no longer
  set the session cookie or origin-wide headers (I-1007).
- Copies of personal data stay masked: a column derived from a `pii` column (an email in
  lower case, a phone formatted again) whose values look like emails, phones, card numbers
  or national ids is masked as `pii`. Pipelines run only by their schedule are checked too
  (I-1004).
- Rich output reads in the editor: rich writes for a terminal 100 columns wide in the
  output's colors, without broken boxes or escape codes; running a block no longer shows
  "Unsaved changes" (I-1008, I-1009).
- Charts redraw after their upstream block runs in the editor; they showed a NameError
  (I-1005). HTML outputs, such as a scikit-learn diagram, draw every update, and a script
  that does not parse no longer breaks the page (I-1006).
- In the editor's table, a pandas `Period` column shows as pandas shows it (2026-01), not
  as a count since 1970 (I-1000).
- On phone screens side panels start collapsed, the navigation is at the bottom, and a run's
  timeline fits.
- The editor's kernel no longer takes its 5-second usage check for the end of a block run
  (I-1030).
- SQL Server, MySQL and PostgreSQL sources retry discovery after a failure that may pass,
  such as SQL Server choosing the catalog query as a deadlock victim (I-1027).
- Kafka Avro timestamps outside the years 1677 to 2262 are an error naming the value, not a
  wrong time (I-1016). A short or corrupt PostgreSQL NUMERIC fails a Rust block with a
  message instead of a panic (I-1018).
- Messages continued over lines no longer keep the next line's indentation, among them the
  HTTP source's user agent (I-1031).
- Output previews show decimals and integers past 2**53 exactly: a Decimal(38, 9) showed as
  1.2345678901234567e+19, and Int128 or large Int64 IDs were rounded by the browser (I-993).
- Python stream blocks: messages go to the worker without being parsed again, 93 ns per
  message instead of about 210 (part of the 0.8.0 serde_json regression, I-970); a
  pretty-printed JSON message reaches a block that takes a DataFrame as one message (I-994).
- The first R block run after a start no longer asks the package repository when the
  library matches `rv.lock`: 87 s to under a second with a slow repository (I-995).
- Reading an HDF5 file prints a warning: PyTables runs code from crafted files and has no
  fixed release (GHSA-3r7g-mq96-7hhc).
- Linux browsers are no longer taken for macOS, which showed and expected Mac shortcuts
  (I-991).

## MageML 0.8.0 (2026-12-07)

### Renamed columns keep their tags

- A Python, R or Rust block that renamed a tagged column (`df.rename(columns={'email':
  'contact'})`) showed the new column unmasked to readers without the tag. When a block's
  output lacks a tagged column of the block before it, MageML now compares their stored
  values, and a column with exactly those values keeps the tags (I-959). A changed or
  filtered copy is still not matched: tag its dataset.

### A kernel stuck after an interrupt is replaced

- After an interrupt, a notebook kernel could send back the KeyboardInterrupt and then stay
  busy with the interrupted block, so the next block waited without end. MageML's guard for
  kernels that stop taking runs counted only idle kernels; it now also replaces a kernel
  that stays busy and silent for 30 seconds after an interrupt while another block waits
  (I-939, seen in CI's logs).
- The guard never fired while the editor was open: the kernel answers the editor's memory
  and CPU request every 5 seconds, and those answers counted as the kernel sending
  something, so 30 quiet seconds never came. Only messages about block runs count now
  (I-965, seen in CI: the run after an interrupt waited 90 seconds).

### A full disk no longer stops the server

- With the disk under `MAGE_DATA_DIR` full, the server did not start (a cache it builds at
  start could not be written), listing pipelines failed, and the scheduler stopped with a
  traceback. The server now starts and serves with its caches in memory, and the scheduler
  says the disk is full and starts once there is space (I-962).

### Dependencies and quieter worker exits

- serde_json 1.0.157 in every Rust lockfile, for RUSTSEC-2026-0649 (I-964). It validates
  raw JSON values twice as long as before, and Python stream blocks pass each message
  through that twice: they move about 9% fewer messages a second than in 0.7.0 (about
  530,000 against 580,000 for a block that returns its input, on the same laptop). Rust
  stream blocks are not affected. A later release removes that cost from the exchange with
  the Python worker (I-970).
- A run engine worker whose engine was killed exits with one line, "the run engine is gone",
  instead of a broken-pipe traceback (I-963).

### Pipelines deleted during a scheduler pass

- A pipeline deleted while the scheduler read it printed a traceback, and partitions of
  every pipeline were skipped for that pass. The deleted pipeline is now left out quietly,
  a broken one is named in a warning, and the others are queued (I-954). Found by a soak of
  two servers writing to one project on PostgreSQL.

### A missing library names the MageML extra that has it

- A block that needs a library of one of MageML's extras (DuckDB without `mage-ml[duckdb]`,
  psycopg2 without `[postgres]`, Snowflake's connector without `[snowflake]`) said to
  install the library alone, which skips MageML's version constraints. Its error now names
  the extra and the command that installs it at the same MageML version. Found running the
  end-to-end suite against MageML installed with pip in a plain Python image.

### A trigger's run starts at its time

- The scheduler ran every 10 seconds, so a time trigger's run started up to 10 seconds
  after its occurrence. It now also wakes when the next occurrence of an active time trigger
  is due, never sooner than a second after its last pass and never later than before.
  `MAGE_SCHEDULER_WAKEUPS=off` turns it off.

### A run starts with all its blocks

- A pipeline run's block runs were created one at a time, each committed on its own. A
  scheduler that died midway (out of memory, a kill, a deploy) left the run with some of
  them, and the next pass started it without the rest, so those blocks never ran. They are
  now created together in one transaction (I-953). A pass that starts 200 runs takes 2.9 s,
  from 8.8 s in 0.7.0 (with the run records change below).

### Run records keep each file once

- Run records stored a full copy of the project's source files for each pipeline's code
  set, so every pipeline kept its own copy of the shared files, and a change to one shared
  file made a new copy for every pipeline. Code is now stored once per file content, with
  each code set naming its files: on a project of 200 pipelines, one copy of 844 KB plus a
  small map per pipeline, and a scheduler pass that starts 200 runs takes 4.1 s instead
  of 8.8 s. Each run's record names its code set instead of listing every file again
  (800 KB instead of 20 MB for those 200 runs). Records written by earlier versions still
  compare and restore (I-952).

### One scheduler per project across machines without Redis

- Two schedulers on one database without `REDIS_URL` (two replicas of a deployment) each
  took the other's running blocks for lost ones and ran them again; the lock file only
  covered one machine. A scheduler now holds a lease in the database: a second one waits
  and says who runs, and takes over within 30 seconds when the first stops answering, or at
  once when it stops cleanly (I-961).

### Each trigger occurrence runs once

- A trigger's run was created after a read found none for its execution date, so two
  schedulers on one database (separate machines without `REDIS_URL`, or a lock lost on a
  shared file system) could both create it and run it twice. The run is now created with a
  claim of the occurrence in the same transaction, and the database's unique key on
  (trigger, execution date) refuses a second claim (I-950). A new table,
  `pipeline_schedule_occurrence`, comes with the upgrade's migration.

### Smaller fixes

- A block whose output had a column pandas cannot write as JSON (a `Period`, for example)
  could not be shown, the editor's request failed, and the block disappeared from the
  editor. Such columns now show as text, and an output that still cannot be shown says so
  in its place; the output is stored either way (I-973).
- MageML 0.7.0 said it was 0.6.0: in the header, in archives and exported services, and
  to the update check, which then offered 0.7.0 to people on it. The version now comes from
  the package itself.
- A run whose project file was deleted while the run started kept its run record; the
  deleted file is left out of the record instead of failing it (I-958).
- The Workers page inside a container that is not the MageML image named "the MageML image"
  and gave a uv command the image may lack; it now names the image MageML runs in, and pip
  when uv is absent.
- The Rust gateway's runs list gave runs of a deleted pipeline an error for their tags; they
  get none, as the server answers (I-955).

### Smaller scheduler and server

- The scheduler, the server and the CLI no longer import pandas, Polars, NumPy, pyarrow,
  SciPy or joblib at start, nor New Relic and Sentry when they are off: on one project, the
  scheduler process went from 213 to 132.5 MB and the server from 232 to 153 MB, and the
  scheduler starts in 0.5 s instead of 0.9 s. Blocks import them as before. Contributors:
  [imports](/development/imports) has the rules and the test that keeps it so.

## MageML 0.7.0 (2026-12-07)

### Data integration pipelines in services

- A data integration pipeline exports as a service, which copies each selected stream on
  the engine's connectors, keeps each stream's state for the next run, and records every
  stream as a step of the run. The export refused them, so services never ran the Rust
  connectors (I-832). `singer_runtime: python` on a source or destination runs MageML's
  Python program instead, and the image then carries Python and the connector's
  libraries; a connector the engine does not have runs as its Python program by itself.
  Secrets stay environment references. Python transformer blocks between the source and
  the destination run in the service's Python worker with the server's code
  (`mage_integrations.transformers.records`, shared by both), so a pipeline writes the same
  table in MageML and in its service.
  ([guide](/production/export-a-service#data-integration-pipelines),
  [tutorial](/guides/integration-service))
- `mage-service --dir ./folder`, a relative folder, failed every Python block: the worker
  started in the project's folder, where the relative paths of its script and the blocks
  named nothing. The service's folders are made absolute when it starts (I-845).

### Sources: changes from the database's log, and more values

- The MySQL source reads `LOG_BASED` streams: the first sync reads the table, each later
  one reads the table's changes from the binary log up to where it ended when the sync
  began, deletes marked with `_mage_deleted_at`. Every value is what a full read of the row
  gives. A purged or foreign bookmark, a missing `binlog_row_metadata=FULL` or replication
  privilege stops the sync with what to do. The Python source refused `LOG_BASED`, and
  the UI offered it for PostgreSQL only; it now offers it for MySQL, MongoDB, DynamoDB and
  SQL Server too
  (I-835). ([guide](/data-integrations/sources/mysql#log-based-replication),
  [tutorial](/guides/mysql-log-based))
- The SQL Server source reads `LOG_BASED` streams from change data capture: the first sync
  reads the table and bookmarks where CDC's log ended, the next ones read the capture
  instance's changes after it, deletes marked with `_mage_deleted_at`. The Python source
  refused LOG_BASED (I-842). ([guide](/data-integrations/sources/mssql#log-based-replication),
  [tutorial](/guides/sqlserver-log-based))
- SQL Server discovery leaves out the tables SQL Server makes for itself in the schema:
  `dbo.systranschemas`, which turning CDC on adds, was listed as a stream (I-849).
- The SQL Server source reads `sql_variant` columns: any value, each read as its base
  type reads it, a JSON column in the destinations. The engine failed on them, as pyodbc
  did (I-844).
- The DynamoDB source reads `LOG_BASED` streams from the table's DynamoDB stream, as
  tap-dynamodb does: the first sync scans the table, the next ones read each shard after
  its bookmark, deletes marked with `_mage_deleted_at`. The Python source read FULL_TABLE
  only (I-840). ([guide](/data-integrations/sources/dynamodb#log-based-replication),
  [tutorial](/guides/dynamodb-log-based))
- The MongoDB source takes a UUID or binary replication key for `INCREMENTAL` streams,
  bookmarked as singer-io's tap-mongodb did (`UUID`, `bytes`); the Python source failed on
  both (I-836).

### Output of Singer taps into the engine's destinations

- The PostgreSQL, MySQL, SQL Server and Trino destinations take what standard Singer taps
  write. singer-io's tap-postgres, tap-mysql and tap-mongodb failed in each of them, as in
  Python: their bookmarks name streams by `tap_stream_id` (I-821), their SCHEMA has no
  `replication_method` (I-822), and tap-mongodb's schemas use `{}` and leave out `_id` and
  most fields (I-824). A tap's stream is now written as INCREMENTAL and upserted on its
  `key_properties`, its undeclared fields become columns, and its STATE is saved once
  every stream of the batch is written. CI replays their recorded output into PostgreSQL
  and MySQL ([what is taken](/data-integrations/destinations/overview#output-of-singer-taps)).
- ACTIVATE_VERSION: a tap's rows keep their version, and PostgreSQL and MySQL delete the
  rows of other versions when a version is activated after its rows, so a FULL_TABLE
  re-sync drops the rows deleted at the source instead of keeping them (I-826).
- A message of an unknown type is logged and skipped, as singer-python reads it, instead of
  failing the sync (I-827).
- The Elasticsearch and OpenSearch destinations read the bulk helpers' arguments in
  `bulk_kwargs` that the Python program passed on: `max_chunk_bytes`, `max_retries` with
  `initial_backoff` and `max_backoff` (documents a busy cluster refuses are sent again),
  and `use_parallel` with `thread_count`. Other keys are named in the log (I-838). Their
  JSONPaths take `..` and slices, as the Python program's parser did (I-843).
- Array values that come as Python's text of a list (`"['a', 'b']"`) take `\N{NAME}`
  escapes and dict keys that are numbers, `True` or `None`, as Python read them; the
  engine refused both (I-839).
- `stream_maps` (singer-sdk's inline mappings) is refused by name in the MongoDB,
  Elasticsearch and OpenSearch destinations, as it was in ClickHouse's: they ignored it, so
  records reached the destination unmapped (I-847).
- BATCH messages (singer-sdk's batch mode) are read in every engine destination: the
  records of the JSON lines files they name, gzip or not, a line at a time. The engine
  refused them and the Python destinations skipped them, losing the rows. CI replays
  MeltanoLabs' tap-postgres in batch mode (I-837).
- The state of a stream with no records in a batch is saved; it was dropped, so the next
  run could read from an older bookmark (I-823).
- The PostgreSQL source and destination read a tap-postgres config: `dbname`, `user`, one
  schema in `filter_schemas`, and `ssl` (I-830).
- The DynamoDB, Amazon S3 and SFTP sources read singer-io's taps' names: `account_id` with
  `role_name`, `external_id`, `region_name`, `request_timeout`, `use_local_dynamo`, and
  tap-sftp's `encoding_format`. An assumed role sends its external id (I-831).
- The MySQL source reads a tap-mysql config: `user`, one database in `filter_dbs`,
  `session_sqls`, `ssl` with `check_hostname` and `verify_mode`, and `ssl_ca`, `ssl_cert`,
  `ssl_key` (I-828).
- A `singer.decimal` string (Google Ads, Google Sheets, singer-sdk taps) goes into an exact
  number column, `NUMERIC` in PostgreSQL and `DECIMAL(65,30)` in MySQL, instead of text
  (I-829).
- MySQL writes NaN and infinite numbers as NULL instead of failing the sync, and a column
  whose schema takes any value is nullable (I-825).

### The Python programs come back as an opt-in fallback

- The connectors the engine runs keep their earlier Python programs, restored unchanged
  (one fix below), as a fallback that is off by default. `uv pip install
  "mage-ml[singer-python]"` installs their libraries; `singer_runtime: python` in a source's
  or destination's config, or `MAGE_SINGER_RUNTIME=python` on the server, runs them. A run
  never switches by itself. When a sync, connection test, discovery or sample fails on the
  engine, the error ends with these two steps.
- Every restored program is checked against the output recorded from it before it was
  removed (`MAGE_CHECK_PYTHON_FALLBACK=1` runs each parity test's Python side too).
- Fixed in the OpenSearch Python program: a stream with index or metadata fields failed on
  a logger call (I-799).
- ClickHouse: `clickhouse+native://` URLs are written over the same server's HTTP
  interface, their options mapped; options the HTTP driver ignored are logged, not
  refused. Kafka takes `api_version`; Amplitude its README's `event_types` and
  `user_property_streams`; SFTP `decryption_config`.

### Streams on the engine without a Python fallback for local settings

- A triggered or editor stream whose settings write a secret (a password, a token, an API
  key, a connection string) in its YAML or io_config.yaml profile, name a credentials or
  certificate file, or set RabbitMQ's `auto_ack`, ran on the old Python executor: the
  engine's export refuses those for an image. A run on this machine now passes them to the
  engine through its environment (never into the build), and leaves `auto_ack` out with a
  note, since the engine acknowledges after its sinks. A service image still refuses them.
- A NATS nkey seed (`nkeys_seed_str`) or the password of `user_credentials: [user,
  password]` written in the file is passed the same way.
- Kafka sources with Protobuf messages (`serialization_method: PROTOBUF` and a
  `schema_classpath`) run on the engine, which decodes them in Rust with the descriptors the
  export takes from the class. Blocks get the same JSON as from `MessageToDict`. An image
  needs neither the class nor `protobuf`.
- Kafka sources and sinks that sign in with SASL OAUTHBEARER (`oauth_token_url`,
  `oauth_client_id`, `oauth_client_secret`, `oauth_scope`) run on the engine. It makes the
  same client credentials grant as MageML, keeps the token for every client of the stream,
  and refreshes it before it expires.
- Sinks on the engine take a `{"data": ..., "metadata": {...}}` message apart as MageML's
  do. Kafka writes `data` to `metadata.dest_topic` with that key and timestamp; RabbitMQ
  writes `data` with the metadata as headers; IBM MQ and object storage write `data`; the
  PostgreSQL, MySQL, SQL Server and ClickHouse sinks write `data`'s columns and a `metadata`
  column, and Delta Lake and Iceberg `data`'s columns. They wrote the whole message, so a stream that read with `include_metadata` or
  routed messages wrote other messages than on Python (I-780).
- Fixed: a `serde_config` or `consume_config` that was not a mapping crashed the export
  instead of saying what to write (I-779).
- A RabbitMQ stream whose Python transformer acknowledges or rejects messages itself with
  `kwargs['channel']` runs on MageML's Python executor, which hands that channel over; the
  engine acknowledges after its sinks and dropped those calls. Its export is refused with
  the reason (I-848).

### Spark

- Keyed state on Spark runs its timers on the stream's event time when it has one, as on the
  engine: a timer fires when the watermark passes it. Such pipelines were refused.
- A window block after blocks with keyed state runs on Spark: the state's output carries
  its event time and Spark's watermark on to the window.

### Tutorials

- [Train a model on a Ray cluster](/guides/pipelines/train-on-ray): a heavy block sent to Ray
  as a job, its lines back in the block's log; its test runs the page on a Ray head.
- [Run a heavy block as a Kubernetes Job](/guides/pipelines/heavy-block-on-kubernetes):
  a block sized with `resources` (and GPUs), run as its own Job; its test runs the page's
  settings on a kind cluster.

### Disk use

- `mage storage show` and `mage storage clean`, and **Server health > Disk use** in
  Settings: how much room Rust block builds, block environments, the project's run folders
  and block outputs take, and removing what can go (builds unused for 14 days, environments
  whose worker is gone, old run folders), never what a build, run or worker holds. The Rust
  build folder keeps within `MAGE_RUST_TARGET_MAX_GB` (30) by itself. On a developer's
  machine it found 8.2 GB of environments of deleted projects and a 70 GB build folder.
  [Disk use](/guides/developer-ux/disk-use), tutorial
  [Free the room old builds take](/guides/developer-ux/free-disk-space).

### Model rollouts in the console and across replicas

- `mage-console` lists a service's model rollouts beside its pipelines: each model's status,
  its challenger with the share and step, and why a rolled-back one stopped. The service
  snapshot carries them (`rollout` on each model).
- Replicas on a PostgreSQL run history share their model rollouts: one replica decides
  over every replica's rows, and each follows the shared state, so callers get the same
  share and a pause or rollback holds for all. The run history moves to version 4 at
  start (`rollout_states`, `rollout_tallies`).

### A sturdier engine

- An exactly-once stream that loses its database or broker connection (a failover, a
  restart) starts again by itself from its last commit, after 1 s, doubling up to 60 s
  while it keeps failing: nothing is lost or written twice, and runs nothing supervises
  (`mage start`, dev runs) carry on when the connection comes back. While it waits it reads
  as failed with the reason, so `/healthz` still tells an orchestrator; data a sink rejects
  still stops it. `restarts` in the stream's status and
  `mage_service_stream_restarts_total` count them (I-946).
- The engine's PostgreSQL connections take their `application_name` from `PGAPPNAME`, as
  libpq does, else `mage-stream` (I-948).

- An exported service's API closes connections that stall inside their headers (30 s) or
  body (30 s, answered 408), and refuses a body declared past its route's limit from its
  headers (413), so slow or stuck clients cannot hold its connections; it answered about
  150 malformed requests (odd ids, bodies, queries, tokens) without a 500 in CI (I-870).
- The ClickHouse destination kept a batch twice when ClickHouse wrote it but the answer was
  lost (a network cut): each insert now carries a deduplication token, and its tables a
  deduplication window (I-869). The MongoDB source continues a read after a dropped
  connection instead of failing the sync (I-868). CI cuts the network under the MongoDB,
  ClickHouse, SQL Server, Elasticsearch and OpenSearch connectors.

- The run page's "Trace of this run" link shows again: the API left `trace_url` out of a
  run's detail (I-795).

- A bug that panics in a stream's sink, source or block no longer leaves the stream waiting
  forever: a sink or source stops the stream with the panic as its error, a block's batch
  is retried and then goes to dead letters. The service's background work (runs, schedules,
  alerts, audit shipping, rollouts) starts again after a panic, every panic is in the
  service log with where it happened, and the API answers 500 instead of dropping the
  connection (I-781).
- PostgreSQL, MySQL and SQL Server connections notice a server or network that is gone in
  minutes (they waited up to two hours), a connect or sign-in that gets no answer gives up,
  and a PostgreSQL change stream whose connection passes nothing is reconnected (I-782).
- A sink write that does not finish (waiting on a lock, say) is reported in the stream's
  status and log every 5 minutes (I-785).
- A RabbitMQ name longer than AMQP's 255 bytes is refused with the limit named; it stopped
  the engine with a panic (I-793).
- A run that ends while its run history cannot be written (a full disk, a database that is
  down) is recorded once it can be, instead of showing as running (I-791).
- A service whose PostgreSQL run history loses its connection (a failover, a pooler's idle
  timeout) connects again without failing the next request (I-790).
- A stream that stops on an error makes `/healthz` answer 503 with the reason, so an
  orchestrator restarts the service, and a triggered streaming run fails with the stream's
  error instead of showing as running (I-789).
- Python block workers end, with what their blocks started, when the service that started
  them is killed (I-786). A panic no longer makes every later use of a lock panic (I-787),
  and a monitor's records are written whole, so a crash cannot change its baseline (I-788).
- A stream whose source keeps failing with an error that cannot pass (wrong credentials)
  stops and says so instead of retrying forever, and retries of passing errors wait longer
  each time, up to 30 s (I-784). The gateway no longer spins when it runs out of file
  descriptors (I-783).


### Teams and the people who use the data

- **Promotions** move a pipeline from one MageML project to another (development to
  staging to production, on another server or folder): a reviewed bundle with its diff,
  approved or rejected on the target, rolled back in one step. `mage promote`, `mage
  promotions`, the Promotions page. [Promotions](/guides/pipelines/promotions), tutorial
  [Promote a pipeline to production](/guides/pipelines/promote-to-prod).
- **Scheduled reports**: a notebook, a Python script or a Quarto document rendered on a
  schedule, after a pipeline's run or on request, kept with its history, served by role in
  a sandbox, and emailed as a link. `mage reports`. [Reports](/guides/pipelines/reports),
  tutorial [A daily sales report](/guides/pipelines/daily-sales-report).
- **Data apps**: Streamlit, Dash and Shiny apps in the project, started on first request,
  served at `/apps/<name>/` behind MageML's roles, stopped when idle.
  `uv pip install "mage-ml[apps]"`, `mage apps`. [Data apps](/guides/pipelines/data-apps),
  tutorial [A sales explorer](/guides/pipelines/sales-explorer-app).
- **Column governance**: tags on datasets' columns (`pii` built in), carried to the blocks
  after them by name and through SQL queries, and masked for roles a tag does not allow in
  ColumnAtlas, block and run outputs, analyses, CSV downloads and change previews; log
  lines redacted by pattern. [Column governance](/guides/pipelines/column-governance),
  tutorial [Mask personal data](/guides/pipelines/mask-personal-data).
- **Delta Sharing**: share a dataset with people outside MageML through the open Delta
  Sharing protocol, read with any Delta Sharing client; tokens as profile files, file links
  signed and short-lived, tagged columns left out unless included. `mage shares` and the
  Shares page (tokens made, shown once, and revoked there; admins and owners).
  [Delta Sharing](/guides/pipelines/delta-sharing), tutorial
  [Share a dataset](/guides/pipelines/share-a-dataset).

### A sturdier server and editor

Found by an audit of the whole server before this release: concurrent soaks (150,000 API
calls from 16 clients, writes from 8, block code saved while the scheduler ran it), a probe
of every API resource as each role, a full disk, and the end-to-end tests on a copy of the
test project.

- **Saves are whole or not at all.** Files were truncated, then written: a pipeline read
  while another request saved it was empty ("Invalid pipeline config", 95 of 27,824 calls
  in a write soak), and a run that read a block during a save failed. Every save now
  writes a new file and renames it into place (I-927, I-929, I-932, I-937).
- **Changes to one pipeline at once are kept.** Each request wrote the pipeline it had
  loaded: of 40 blocks 8 people added at once, 33 were lost while every answer said
  success, and description edits brought deleted blocks back. Changes to a project's
  pipelines (blocks, variables, settings) now take one lock and start from the pipeline as
  saved; a change that waits too long answers 409 (I-933, I-936). Two editors of one block
  or file no longer save over each other: the second save is refused with what to do
  (I-875, I-885).
- **The notebook gets you out of a stuck kernel.** A block that kills its kernel says why
  (`it was killed (signal 9)...`) and the next block runs (I-879, I-915); a block dropped
  after an interrupt says it did not run (I-880); a kernel that stops taking runs is
  reported and replaced after 30 s (`MAGE_KERNEL_UNANSWERED_SECONDS`), and runs sent while
  a kernel is replaced wait for the new one (I-939). 300,000 printed lines no longer blank
  the page (I-881).
- **A full disk is said plainly.** Saves answer 507 "The disk is full: nothing was saved",
  a run that cannot start shows why on its run page, and Server health leads with "The
  disk is almost full" under 1 GB or 5% free; the server carries on once space is freed
  (I-938).
- **The server keeps serving.** It ran out of database connections after a while of
  threaded work (I-919); every HTTP call it makes (notifications, callbacks) and SMTP now
  time out (I-910, I-925); malformed API requests answer 400 or 404 instead of 500 (probes
  had found 98, 330 and 210 such answers; I-871, I-891, I-900); every text file is read as UTF-8 under any locale
  (I-873); the open file limit applies to `mage start` too (I-904).
- **Roles and secrets.** Every user but the owner got a 500 from actions whose payload
  had a field named `action` (I-911); the sign-in page followed a redirect to any site
  (I-908); a report's render error was shown to viewers (I-926); Singer connectors' configs
  were on their command line, readable by every user of the host (I-874); MageML no
  longer writes your `~/.gitconfig` or `~/.ssh/config` (I-922, I-924).
- **Scheduling.** Two schedulers on one project without Redis each started the same runs
  (I-889); triggers matched a project by one form of its path (I-888); triggers with an
  unknown type or status broke every later scheduling pass on SQLite (I-894); two approval
  decisions at once both applied (I-905); a recorded `mage run` stored its outputs where
  the datasets page could not find them (I-909).
- **Editor and pages.** "Run now" clicked twice started the pipeline twice (I-886), and
  every form now sends a write once while the same one is still on its way (I-941); Run@once
  opened before the page loaded never got its variables (I-914); pipelines added on disk (a
  git pull) were on no page of the list (I-902); the block runtime chart never plotted
  (I-862); buttons failed with "updateAsync is not a function" (I-907); project settings
  edited in metadata.yaml are applied without a restart on macOS too, and after editors
  that save by renaming (I-931).
- **Git.** A pull, merge or rebase from the version control page that conflicts is undone
  and names the files in conflict (409), instead of leaving conflict markers in the
  project's files, where a pipeline's metadata.yaml no longer loaded (I-940).
  ([Version control](/guides/data-sync/version-control#when-a-pull-merge-or-rebase-conflicts))
- **Connectors.** PostgreSQL LOG_BASED after a table rename, names past 63 bytes, and type
  changes that would change values (I-882, I-883, I-887); MySQL names past 64 characters
  (I-901); SQL Server CDC of a renamed table (I-884); DynamoDB throttling logged (I-872).
- **DuckDB files are in the project.** A relative `DUCKDB_DATABASE` was opened by Python and
  SQL blocks from the server's working directory, and by R and Rust blocks from the
  project's folder: `mage start project` run from the project's parent gave them two
  databases. Every language now opens it in the project; a file found only in the working
  directory is still used, with a message to move it (I-949).

## MageML 0.6.0 (2026-12-05)

### Fixed in the release candidate

- A stream's state (keyed state of Python, Rust and R blocks, windows, patterns) whose save
  failed, on a full disk for instance, was lost at the next restart although its messages
  were acknowledged. The state is now written before the commit goes ahead (I-792).
- The SQL Server destination failed every bulk load on Microsoft's SQL Server (Babelfish,
  the only server tested, accepted them): its driver declared `datetimeoffset` and `time`
  columns without their scale, and every table it makes has `DATETIMEOFFSET(6)` columns.
  Rust blocks writing UTC date-times with `mage::mssql` failed the same way. MageML now
  carries a patched copy of the driver, and CI runs the SQL Server tests on SQL Server
  too (I-800).
- The SQL Server source read `money` past 2**53 ten-thousandths with digits lost (I-801),
  and `datetime` to its 1/300 s ticks (`.003333`); now exactly, and as SQL Server shows it
  (`.003`).
- A time of 24:00:00 was written as 00:00:00 by the PostgreSQL and SQL Server sources; it
  stays 24:00:00 (I-802).
- A SQL Server stream with values for an identity or computed column is refused before
  anything is written, naming the column; `keep_identity: true` writes identity values
  (I-803).

### Data integration connectors on the engine

- The PostgreSQL, MySQL, MongoDB, SQL Server, API, Amazon S3, Google Cloud Storage, Azure
  Blob Storage, DynamoDB and SFTP sources and the PostgreSQL, MySQL, SQL Server, Amplitude,
  ClickHouse, Amazon S3, Google Cloud Storage, Kafka, Delta Lake (S3, Azure), MongoDB,
  Elasticsearch, OpenSearch and Trino destinations run on the engine
  (`mage-service singer`), which `uv pip install "mage-ml[integrations]"` installs. Their
  Python programs are removed. They take the same settings and write the same tables,
  values, files and state; their tests compare each against output recorded from the
  Python programs, except SQL Server's, ported from the code (those programs needed
  Microsoft's ODBC driver, which MageML does not install).
- Measured on 1M rows: the PostgreSQL source 30.1 s to 1.2 s, the MySQL source 30.2 s to
  1.1 s, the PostgreSQL destination 20.6 s to 2.5 s into a new table, with a fifth of the
  memory or less. The MongoDB source reads 200,000 documents in 0.75 s (Python 6.5 s), with
  a quarter of the memory, its lines byte for byte the same. Its `LOG_BASED` streams, which
  failed in the Python source, read the collection's change stream: the first run copies
  the collection, the next ones only its inserts, updates and deletes.
- A destination batch is one transaction: a run stopped in the middle leaves none of its
  rows, and a batch that lost its connection is written again on a new one.
- PostgreSQL `LOG_BASED` streams and MySQL sources through an SSH bastion run on the engine.
- Amazon S3, Google Cloud Storage and Azure Blob Storage sources: a million rows in 20 CSV files in 0.45 s
  (Python 9.6 s), in Parquet 0.51 s (9.8 s), with a tenth of the memory or less and the same
  lines byte for byte. CSV is typed as before (Polars' rules, every row read); Parquet
  discovery reads only the footer. Fixed: CSV integers past 64 bits, CSV that is not UTF-8,
  Parquet date-times with a fixed-offset zone failed the run, and Parquet `time32` values in
  seconds came out null; with several streams selected, the GCS source wrote every stream's
  files into each, and it decoded Latin-1 as another encoding. The
  [S3 files tutorial](/guides/s3-files-incremental) loads new files into PostgreSQL.
- SFTP source: CSV files typed and converted as before (Python's `csv` module and int and
  float rules, singer's conversions), gzip and zip. Fixed: GPG files always failed (the
  extra installed a different GnuPG package than the code used); NaN numbers failed the
  sync; files were read in the server's listing order, so the bookmark could move back;
  samples failed. The [SFTP files tutorial](/guides/sftp-files) loads new exports into
  PostgreSQL.
- API source: CSV, JSON and Excel answers typed as before. Fixed: an error answer (a 500)
  was read as data; a URL's own query parameters were mangled; a JSON object answer failed;
  a payload under a JSON Content-Type was sent as a form; TLS certificates were never
  checked (`verify_ssl: false` keeps that); a headerless workbook's SCHEMA had no columns.
  The [API to PostgreSQL tutorial](/guides/api-json-to-postgres) loads a JSON API.
- DynamoDB source: 50,000 items in 0.6 s (Python 2.4 s) with a fifth of the memory. Fixed:
  records held DynamoDB's typed form (`{"N": "2"}`) instead of values; only the key's
  attributes were discovered and read; there was no endpoint setting (DynamoDB Local, VPC
  endpoints), and the connection test failed on them; keys were required unless `role_arn`
  was set. Sets and lists of one type say their items' type, so a list of maps is a `JSONB[]`
  column in PostgreSQL. The [DynamoDB to PostgreSQL tutorial](/guides/dynamodb-to-postgres)
  copies a table and updates its changed rows.
- SQL Server source and destination, over SQL Server's protocol with no ODBC driver (the
  Python programs needed Microsoft's): 1M rows read in 1.6 s with 21 MB, written by bulk
  load in 20 s (Babelfish for PostgreSQL). Fixed: numbers lost their fractions
  (`DECIMAL(18, 0)`), text was padded, cut at 255 characters and limited to the database's
  code page, booleans and date-times were text, batches past 1,000 rows failed, bookmark
  comparisons used casts SQL Server refuses, date-times came in two formats and lost
  `datetimeoffset` offsets; on Babelfish, decimal columns of tables made before are written
  by INSERT, since Babelfish misreads bulk-loaded decimals. Tables with an identity or
  computed column are bulk loaded too, by column name (they took INSERT statements, 7x
  slower). Tutorials: [SQL Server to PostgreSQL](/guides/sqlserver-to-postgres),
  [PostgreSQL to SQL Server](/guides/postgres-to-sqlserver).
- File sources read with bounded memory: S3, GCS, Azure and SFTP objects download to
  temporary files and are read a batch or a row at a time (a 128 MB CSV or Parquet object
  syncs in under 80 MB), as are CSV answers of the API source.
- Trino destination: the same tables, types and rows in the memory, Iceberg and Delta Lake
  catalogs, with upserts by MERGE. Fixed: a sync that added two or more columns failed (one
  ALTER TABLE for all); truncating a memory table failed (TRUNCATE TABLE where DELETE is
  not supported).
- MongoDB destination: 120,000 records inserted in 0.8 s (Python 6.8 s), with a third of
  the memory. Key fields get an index when none serves them (each update read the whole
  collection: Python took 22 minutes to upsert 120,000 records, the engine 2.7 s). A full table sync
  from MongoDB runs again (it failed on the duplicate `_id`s), and its `ACTIVATE_VERSION`
  removes the documents the source no longer has. A null in a field whose type leaves
  null out stops the run instead of being stored as the text `None`.
- Elasticsearch and OpenSearch destinations: 50,000 records in 2.2 s and 1.0 s (Python
  9.7 s and 9.6 s), with a third of the memory. Fixed: OpenSearch failed every run whose
  stream had `index_schema_fields` or `metadata_fields`, and ignored `bulk_kwargs`;
  `raise_on_error: false` failed the run instead of logging the refused documents; the
  documented `current_timestamp_daily` and `to_daily()` (monthly, yearly) of `index_format`
  did not exist; `_op_type: update` sent documents the cluster refused; a record's `_id`
  (from a MongoDB source) made the cluster refuse it, and is now the document's id.
- Each Python connector's libraries are an extra of `mage-integrations`
  (`uv pip install "mage-integrations[snowflake]"`), so an installation holds only what its
  connectors use; `mage-ml[integrations-all]` installs them all. A run whose connector's
  libraries are missing stops before it starts and names the command.

### A Feature stores page

- **Feature stores** shows the project's Feast registry: feature services, each compared
  with the newest training signature kept in the project (`feature_signatures/`), feature
  views, and forms to compare online values with the offline store and build a point in
  time training set. `mage feature-store signature --keep` keeps a signature where the page
  looks. See [Feast features](/guides/blocks/feast-features#on-the-feature-stores-page).

### Heavy blocks on Kubernetes and Ray

- A block's Kubernetes executor takes `resources: {cpu, memory, gpu}`; the project's
  `k8s_executor_config.gpu` says once where the GPU nodes are (node selector,
  tolerations, the GPU resource). What the block prints reaches its log in MageML as the
  pod prints it. A block whose output the next block could not read (a variables directory
  neither on object storage nor on a volume the Job shares) fails before its Job starts,
  saying why.
- `executor_type: ray` runs a block on a Ray cluster through its Jobs API: the project
  uploaded once per content, the block's lines back in its log, `resources` as the job's
  CPUs, GPUs and memory, the job stopped with the block run. A server on SQLite, or a
  block with blocks after it and no object storage for outputs, is refused before anything
  is sent. `database_url_env` gives the database as Ray's network reaches it. See
  [Ray executor](/production/executors/ray).
- Fixed: a fresh install resolved SQLAlchemy 2.1, whose `postgresql://` driver is psycopg 3,
  and a PostgreSQL `MAGE_DATABASE_CONNECTION_URL` failed with "No module named 'psycopg'"
  (I-778). SQLAlchemy stays below 2.1.
- Fixed: a server container without environment variables or volume mounts kept every
  block Job from starting (I-776).

### Model rollouts

- A service's model can roll a challenger out (`rollout` in `service.yaml`): it answers a
  share of keyed rows, sticky by key, that grows through `steps` while its gates pass
  (error rate, p95 time per row against the champion's, agreement, mean score difference)
  and drops to 0 when one fails, with the reason and a `model_rollout` alert. Rows it fails
  on are answered by the champion. `promote: manual` holds the last step for an A/B test
  and records each served key. `mage service rollout`, `mage-service rollout`,
  `/v1/rollouts` and `/metrics` show and steer it. Tutorial:
  [Roll out a new model version](/guides/pipelines/model-rollout).

### Run timelines and queue metrics

- A run's page has its timeline: each block's time waiting for the scheduler (with the
  reason: resources, concurrency, an approval), queued for a worker and running, with a
  title that says where the time went and a table of every value. `mage run-timeline` and
  `/api/pipeline_run_timelines/<run id>` give the same. The scheduler records when it
  queues a block run (`block_run.queued_at`, a database migration).
- Prometheus: runs and block runs waiting now and the age of the oldest
  (`mage_pipeline_runs_waiting`, `mage_block_run_oldest_queued_seconds`), and the median,
  95th percentile and longest queue and run time per block over the last hour
  (`mage_block_run_queue_seconds`, `mage_block_run_run_seconds`). Tutorial:
  [Find where a run's time goes](/guides/pipelines/run-timeline).
- Fixed: `mage approve`, `mage openapi` and `mage partitions` run from outside the
  project's folder opened the working folder's database, and failed with "no such table"
  or read another project's runs.

### Typed run variables

- A pipeline declares its run variables' types in **Settings** (`variable_types` in
  `metadata.yaml`): string, integer, number, boolean, date, datetime, choice, list and
  json, with required, limits and descriptions. Run@once, trigger and backfill forms
  show typed inputs and name each wrong value; API triggers, the run API,
  `trigger_pipeline` and `mage run` refuse a missing or wrong value before the run is
  created; scheduled runs fail before any block runs. Values sent as text reach blocks as
  their type.
- `mage openapi` and `/api/pipeline_openapis/<pipeline>` describe a pipeline's API
  triggers in OpenAPI 3.1, variables typed. Tutorial:
  [Check a report's run variables](/guides/pipelines/typed-run-variables).

### Approval steps

- A block with `configuration.approval` waits in triggered runs until someone approves it
  (the block runs) or rejects it (it fails, and the blocks after it do not run). The
  pipeline's notifications go out once with the message; `timeout` (24h) and
  `on_timeout` (reject or approve) decide when nobody does. Decide on the run page, with
  `mage approvals` and `mage approve`, or through `/api/block_run_approvals`; who decided,
  when and the comment stay in the block run's metrics. Block settings has the switch.
  Tutorial: [Approve a price load](/guides/pipelines/approve-price-load).

### Retrain on drift

- A monitor's `on_fail` starts a pipeline when it fails (`run_pipeline`, `variables`,
  `when: on_change` or `each`, `cooldown`), with the monitor's context in the run's
  variables: `failed_checks`, `monitored_run_id` and more. It does not start again within
  the cooldown or while the last run is still running; the record says why. The retrained
  model goes through the release checks.
- Monitors see a second move past the first run's range: when both runs are mostly in the
  outer bins, the column is counted again on bins of the current run's range (I-773).
  Bin edges keep every digit through Rust (I-774). Tutorial: [Retrain when the data drifts](/guides/pipelines/retrain-on-drift).

### Row expectations with quarantine

- Data contract rules take `on_violation`: `fail` (the default), `warn`, or `drop`. Dropped
  rows leave the block's output before downstream blocks read it, in fused chains too, and
  go to a quarantine Parquet file with a `_broken_rules` column; the rest of the contract
  is checked on the rows kept. Exported services do the same with `quarantine.parquet` next
  to the output. Tutorial: [Quarantine bad rows with a data contract](/guides/blocks/contracts-quarantine).

### Rescued data and new columns in table sinks

- `rescued_data_column` on the PostgreSQL sink: a value the table refuses goes into a
  `JSONB` column and the row is written; the value and column come from COPY's error, and
  the COPY is sent again in a savepoint.
- `rescued_data_column` on the Delta Lake and Iceberg stream sinks: a value the table
  refuses and a field it does not have go into that column as JSON, and the row is
  written, instead of the batch failing again on every retry or the field being dropped
  without a trace. A clean batch costs nothing more: values are checked one by one only
  when the writer refuses a batch.
- `schema_evolution: add_columns` on the Delta Lake and Iceberg sinks: a new field becomes
  a column, added in a commit of its own (they dropped it).
- Tutorial: [Files to Delta Lake, keeping bad values](/guides/streaming/tutorials/files-to-delta-rescued).

### SQL Server in Rust blocks and Polars, without ODBC

- `mage::mssql` for Rust blocks reads SQL Server and Azure SQL into typed columns (integers
  in their width, exact `decimal` and `money`, `datetimeoffset` in UTC) and writes frames
  by TDS bulk load, converting each value to its column's type. Loader and exporter
  templates come with it.
- `MSSQL.load(query, exact_types=True)` and `polars=True` read through the same client:
  pyarrow-backed or Polars columns with SQL Server's types, without pymssql or an ODBC
  driver.
- Tutorial: [SQL Server in Rust blocks and Polars](/guides/sqlserver-rust-blocks).
- `MSSQL.export` writes through the Rust client by bulk load, the table's DROP, CREATE and
  rows in one transaction: 100,000 rows in 0.9 s against 43 s by executemany, and it works
  on Babelfish, where SQLAlchemy cannot connect. Upserts by MERGE still go through
  SQLAlchemy.
- `MSSQL.export(..., fast_execute=False)` creates text columns as `NVARCHAR(MAX)`, numbers
  as `FLOAT` and booleans as `BIT`: it made `CHAR(255)` (padded, and failing past 255
  characters), `DECIMAL(18, 0)` (2.5 stored as 3) and `CHAR(52)`.
- The SQL Server stream sink runs in the engine with the SQL Server destination's writer:
  bulk load, a transaction per batch, new fields added as columns, `UPDATE` and `IGNORE`
  upserts. It ran in a Python worker through pandas and SQLAlchemy.
- Native loads (PostgreSQL by binary COPY, MySQL, SQL Server) hand their frames to Python
  through the Arrow C stream interface instead of Arrow IPC bytes: 1M rows of nine columns
  from SQL Server peak at 82 MB over the frame's 61 MB, down from 456 MB, at the same speed.
- The image no longer includes Microsoft's ODBC driver (msodbcsql18) or unixODBC, and
  pyodbc left `mage-ml[all]`. `MSSQL` connects with pymssql (FreeTDS) by default; a profile
  that names an ODBC driver that is not installed connects with pymssql and says so.
  `mage-ml[mssql-odbc]` installs pyodbc for machines with the driver; `dbt-sqlserver` and
  `dbt-synapse` need the driver in an image of your own. Mage's own database on SQL Server
  takes an `mssql+pymssql://` URL.

### Delta Lake for streams, and tables from Spark streams

- A `delta` sink appends a stream's messages to a Delta Lake table on S3, Google Cloud
  Storage, Azure, or a folder. Exported services write with the engine (delta-rs, the
  `delta` feature); the editor writes with deltalake. `create_table` makes the table from
  the first messages, with `columns` and `partition_by`.
- Exactly once from Kafka: each commit appends the batches' files and keeps the source's
  next offsets in the table's log as application transactions, and each partition starts
  there. Tested with the engine killed three times mid-stream: each message one row.
- A service with `engine: spark` runs one stream on Spark and deploys like any service
  (Docker, Kubernetes, Code Engine): the image is the Spark stream export, whose `/healthz`
  answers while the query runs. A Docker environment can join a network (`network:`).
- Streams on Spark run blocks with keyed state (`state_key`) and timers, through
  `transformWithState`: each key's state in Spark's state store, saved with the checkpoint.
- Streams on Spark write Iceberg and Delta tables too, with the same settings: a missing
  table is created from the first messages, and each batch lands once (its commit names the
  query and the batch), so with table sinks only `delivery: exactly_once` holds on Spark.
  The Spark test server is 4.1, the newest Spark both formats support.
- Fixed: the Delta Lake exporter template failed on deltalake 1.x (`overwrite_schema` was
  removed); it takes `schema_mode`. deltalake moves to 1.x in the `streaming` extra and
  in mage-integrations.

### SQL blocks in change previews

- A changed SQL block (PostgreSQL or DuckDB), and a SQL block after one, runs in the
  warehouse into the preview schema (`mage_preview`, created when missing; `previews` in
  metadata.yaml renames it or turns SQL previews off), never into its own table. The blocks
  after it read the preview's table, it is compared with the block's own table over all
  rows, and the tables are dropped with the preview.

### Training and serving parity with Feast

- `mage feature-store` reads a Feast registry with Feast's SDK in the project's Feast worker,
  whatever `feature_store.yaml` names: the registry and its digest, a feature service's
  signature to keep with a model (features in order with types, entity keys, each view's
  TTL and source, on demand transformations), what changed since one was saved, and the
  service's values online against the offline store, compared in Rust by entity keys.
  Tested on a file registry and on a Feast with its registry in PostgreSQL.
- `mage feature-store training-set` joins a training set on when each feature row happened
  and when it was written (the source's created timestamp), so corrections written later
  do not leak into earlier training rows, and counts the values Feast's own join leaks.

### Column lineage on datasets

- A dataset shows where each column comes from: for a SQL block, the columns it is made of
  in the blocks and tables it reads, from its query (sqlglot); for other blocks, whether
  the column is a column of a block it reads, verified row for row on the run's stored
  outputs, changed, or new.
- OpenLineage events carry it as the `columnLineage` facet of each block's output, so
  catalogs show column lineage between MageML's datasets.

## MageML 0.5.1 (2026-12-02)

- Fixed: `mage run` in a project no server had started warned that the run could not be
  recorded (its run history had no tables yet). The first record now creates them.
- Fixed: a DuckDB SQL block in a schema other than the default one could not be read by
  the blocks after it, nor read the DataFrames of the Python blocks before it: `{{ df_1 }}`
  named the table without its schema.

## MageML 0.5.0 (2026-12-02)

### Faster on large projects

Measured on 200 pipelines, 20,000 runs (development/gateway.md, The server at scale):

- The pipelines list reads a user's roles once per request instead of once per row: 222 to
  52 ms for 200 pipelines, 39 to 12 ms for the page of 30. The Pipelines page no longer
  reads every pipeline before its first page.
- The Workers page and the R and Rust block chips read each pipeline's settings once until
  they change: 1.4 s to 28 ms.
- Each resource's names and classes are looked up once: lists of many items are faster
  (1,433 files 179 to 106 ms).
- A run start records its code without reading the whole project again: a scheduler pass
  starting 200 runs on 1,000 block files 25 s to 7.8 s.
- Fixed: `mage start` on a Mac it could not open a browser on (over SSH, as a service)
  answered nothing for two minutes, the AppleEvent's timeout. The browser opens on a thread
  of its own now: the server answers in about 2 s.

### Quiet partitions

- `event_time` takes `idle_seconds`: a partition with no message for that long moves its
  event time on with the clock, so its last windows close, absent pattern steps are found
  and event-time timers fire without waiting for a next message. The Run tab's watermarks
  move with it. It needs at-least-once delivery, and runs on the engine only, not on Spark.

### Event patterns

- A YAML transformer with `pattern:` finds a sequence of events per key within a time
  limit: steps in order, a step taken several times (`times`), a `without` event that
  drops matches in progress, and an absent last step for what did not happen in time.
  The engine matches over event time and saves the matches with the positions they hold,
  so they come back after a restart, exactly-once delivery included.
- A pattern step takes `without`: an event that meets it after the step and before the
  next drops the match, such as a cancel between a payment's start and its completion.
- A pattern takes `measures`: the result's fields from the steps' events (first, last,
  sum, min, max, avg, count, the match's start and end) in place of the whole events.
- A SQL block's `MATCH_RECOGNIZE` query is a pattern: `PARTITION BY`, `ORDER BY` the event
  time, `PATTERN` with `{n}`, `{n,}`, `{n,m}`, `+`, `*` and `?`, `WITHIN`, `DEFINE` with
  `AND` tests and `MEASURES`. What the engine's steps do not do (alternatives, groups, `ALL
  ROWS PER MATCH`) is refused at export with the reason.
- A pattern step takes `more: true`: `times` is its least, and it takes every further
  event that meets it until the next step's (greedy, SQL's `S+` and `S{3,}`).
- `times: 0` makes a step optional: at most one event (SQL's `S?`), or any number with
  `more` (`S*`). A match may pass it. `at_most` bounds a step's events (SQL's `S{2,4}`).
- `mage-service validate` (and so an exported service's image build) checks window and
  pattern settings, which were read only when the stream started.

### Streams on Spark

- `mage spark-stream` runs a streaming pipeline on Spark Structured Streaming over Spark
  Connect: its Kafka source, Python stream blocks (by the stream engine's own worker code,
  in `mapInArrow`), Kafka sinks and a Kafka dead-letter sink. Positions live in Spark's
  checkpoint. What Spark does not run yet is refused with the list; `--check` says so
  without starting.
- `mage export spark-stream` writes a container that runs it without MageML.
- A window block runs on Spark as its own aggregation over event time, with the engine's
  aggregates and results; where Spark's single watermark differs, `--check` says so.

### Datasets

- The **Datasets** page names the block outputs people rely on (`datasets.yaml`): owner,
  description, when it was published and by which run, data through its time column,
  fresh or stale against `max_age`, checks, columns, the datasets it reads and feeds, and
  the output in ColumnAtlas.
- A dataset that goes stale sends its pipeline's notifications once, and once more when
  it is fresh again.
- A block output in the editor names the dataset it is published as, with its freshness,
  and opens it on the Datasets page.
- A dataset of a partitioned pipeline shows its coverage: partitions done, and the
  missing, failed and stale ones as ranges.

### Change previews

- See what a change does to the data before it ships: the blocks whose code changed since
  a completed run, and those after them, run again on that run's stored inputs, and their
  outputs are compared row by row (`mage preview`, the pipeline's **Previews** page).
  Exporters, sensors and SQL blocks never run. Each output opens in ColumnAtlas, the run's
  or the preview's.

### Guided ingestion

- The **Ingestion** page sets up a PostgreSQL to PostgreSQL sync: it checks both servers,
  shows a sample, says what the sync will do and creates a streaming pipeline that copies
  the tables, then follows every change. Passwords become project secrets. A table that
  would break the source once published (`REPLICA IDENTITY NOTHING`) cannot be chosen.
- While the first copy runs, the stream's lag is the rows left to copy.
- The sync starts from the Ingestion page once created, and the Run panel shows the first
  copy table by table: rows read against each table's estimate, and done once the
  destination has them all.
- MySQL change capture on the stream engine (`connector_type: mysql`): the binary log read as
  a replica, an initial copy without a global lock, the same messages as the PostgreSQL
  source (so a PostgreSQL mirror takes either), and the position saved after the sinks; with
  GTIDs on, a restart after a failover continues on the new primary.
- The Ingestion page takes a MySQL source: it checks the binary log's settings and the
  user's grants, and syncs the chosen tables into PostgreSQL.
- The ClickHouse sink mirrors change capture (`mirror:`): a ReplacingMergeTree per source
  table, versioned by commit time, deletes applied, decimals exact.
- The Ingestion page syncs into ClickHouse too: the destination's check, its database made
  when missing, a mirror table per source table.
- A table added to a sync's `tables` is copied at the next start, then followed; the
  tables synced already are not copied again. From PostgreSQL it is added to the
  publication first.
- The Ingestion page lists the syncs made there, and adds tables to one: the source's
  tables with those synced marked, the blocks updated, and the Run panel to restart it.
- The MySQL source says in the service log when a TRUNCATE, DROP or rename of a table it
  reads goes by, as these are not replicated.
- The PostgreSQL source says in the service log when a table it reads is renamed (its
  changes would come under a name it does not read), and a start naming a table that no
  longer exists stops and names it.
- Fixed: a MySQL source without `tables` (every table of the database) read a table made
  after it started only after a restart, without the rows before.
- Fixed: a table added to a PostgreSQL source's `tables` after its publication was made got
  no changes (the publication kept its first tables).
- The Ingestion page takes a table out of a sync (**Take out** under **Change tables**): its
  changes are no longer read, and its copy in the destination stays as it was.
- Fixed: a table taken out of a PostgreSQL source's `tables` and named again later was not
  copied again, so the changes made while it was out never reached the destination. It is
  copied again now.
- Fixed: without `tables`, a table added to a publication that lists its tables got its
  changes but never the rows it had; it is copied at the next start now.

### Streams

- Apache Iceberg sink (REST catalogs), with `create_table`, `partition_by` and exactly
  once from Kafka.
- Temporal joins: the PostgreSQL sink keeps a table's history of versions (`history`), and
  a lookup reads the version of each key valid at a message's time (`as_of`). A history fed
  by PostgreSQL changes stays current while its table is idle.
- A SQL block joins a history with `FOR SYSTEM_TIME AS OF o.ordered_at` (or
  `PROCTIME()` for the current version), `JOIN` or `LEFT JOIN`, through the block's
  io_config.yaml profile; the export compiles it to the history lookup. `AS OF PROCTIME()`
  on a plain table reads its current rows, Flink's lookup join. `ON` takes tests of the
  joined table's own columns next to the key (`AND p.region = 'EU'`). The block's sample
  run and MageML's own streaming run these joins too, with the engine's queries.
- Fixed: a stream started from the editor now has the project's secrets its settings read
  with `mage_secret_var()`; before, it stopped on the missing `MAGE_SECRET_*` variables.
- Fixed: a stream without blocks counts the messages it hands its sinks as out; it showed
  0 out while writing.

### Scheduling

- A block's `cpu` now waits for free CPUs, as memory and GPUs do; the project's `cpus`
  defaults to the CPUs the scheduler may run on.

### Incidents

- A failed run of a partition lists the same partition of its upstream pipelines, and the
  monitors that failed with their checks.

### R and Rust environments

- A new environment takes the packages or crates to add, the R version and a CRAN snapshot
  date (R), or the Rust toolchain, or starts from an `rproject.toml` or `Cargo.toml` you paste.
  Its page adds packages or crates the same way, keeping the file's comments; `mage r add`
  and `mage rust add` do from a terminal, and `mage rust init` takes `--crate` and
  `--toolchain`.
- A Python worker starts from a `pyproject.toml` you paste, keeping its packages, Python range
  and uv settings.

### SQL stream blocks

- A SQL stream block declares columns (`configuration: columns: {amount: float}`): there in
  every batch, of their type, null where a message has none or one that does not fit.
- A SQL query that groups by a window of event time (`GROUP BY card_id,
  TUMBLE(INTERVAL '1 minute')`, `HOP`, `SESSION`) runs as the engine's window, with
  `count`, `count(DISTINCT)`, `sum`, `min`, `max` and `avg`; YAML windows take `key_as`.
- A stream's SQL transformer runs a query on each batch: the batch is the table `messages`,
  the stream's broadcast values the table `broadcast`. Services run it in the engine on Polars
  SQL, without Python (about 0.4 ms for a 500-message batch); the editor runs the same query
  with Polars on stream runs and sample messages.

### Python 3.14

- MageML runs on Python 3.12 to 3.14; CI tests 3.12 and 3.14. pandas 3.1 deprecations in
  the data cleaner and the Oracle export are fixed, and the web terminal starts its shell
  with `posix_spawn` instead of forking the server, which crashed on macOS with 3.14.

### Broadcast values

- Streams read named values (thresholds, rules, flags, model versions) that change through
  `PUT /v1/streams/{pipeline}/broadcast/{name}` while they run. Python blocks read
  `kwargs['broadcast']`, Rust blocks take `Broadcast`, R blocks call `broadcast_get()`. Each
  batch runs with one version of the values in every block; every version is kept with who
  set it and why, and each batch's trace names the versions it ran with.

### Failed runs

- **Incidents** lists the pipelines failing lately, still failing first, with what failed
  and the run that recovered each (`GET /api/incidents?days=7`).
- A failed or cancelled run's page compares it with the last run that completed before it
  (of the same partition, for a partition's run): what changed since it last worked.
- It opens on what failed: each failed block's error line, the end of its log, its time
  against the median of its last 20 completed runs, its upstream blocks' states, the blocks
  that did not complete, and buttons to retry from the failed block or retry the rest.

### Savepoints

- `POST /v1/streams/{pipeline}/savepoints` takes a savepoint while the service runs: the
  stream pauses until its batches in flight are done and committed, the savepoint is taken,
  and it resumes.
- `mage service deploy` takes one of the running deployment's Kafka streams before it stops
  it (`deploy-<time>`), so the version before can start from its state; `--no-savepoint`
  skips it.
- `mage-service savepoint <name>` keeps a stopped service's stream state and the Kafka
  offsets it reflects; `MAGE_SERVICE_START_FROM_SAVEPOINT=<name>` starts a new version from
  it, once, so a stateful stream is deployed or rolled back without counting anything twice.

### Lookups in streams

- A YAML transformer with `lookup:` adds to each message the row of a PostgreSQL table that
  matches one of its fields: one query per batch for the keys not cached, rows cached for
  `cache_seconds`, values with every digit, and `missing: keep`, `drop` or `dead_letter`. A
  database that cannot be reached is retried as sinks are, so messages never go to dead
  letters for it.
- Stream blocks in R or Rust that choose different named environments run as separate
  programs, each in its environment.
- A server test that limited the owner user's creation to 3 seconds failed on loaded CI
  runners (I-546); it now checks that nothing sleeps.

### Bounded Kafka streams

- `stop_at: end` (or a time in milliseconds) on a Kafka source reads every partition up to
  where it was when the stream started, commits the group's offsets at that bound and
  finishes, in services and in MageML: the same pipeline backfills or scores history, then
  runs live.
- A Kafka source with `delivery: exactly_once` failed to run in MageML with a TypeError
  (I-545); MageML now runs it at least once and says so in the log.
- A bounded stream could end before it handed over the last messages it had fetched (I-548):
  a partition now ends on librdkafka's partition end event, which follows its messages.


### Exactly once from Kafka into PostgreSQL

- `delivery: exactly_once` on a Kafka source now also works when every sink, dead letters
  included, is PostgreSQL on one database: the rows and the source's next offsets commit in
  one PostgreSQL transaction, and each partition starts where `mageml_stream_positions` says.
  An instance that lost a partition to another commits nothing of it. A stream whose sinks
  mix Kafka and PostgreSQL, or are anything else, is refused with the sinks it has.

### Named R and Rust environments

- Besides each language's default environment (`r/`, `rust/`), a project can have named R
  environments (`r_environments/<name>/`, an rv project with its own packages and R version)
  and named Rust environments (`rust_environments/<name>/`, a Cargo workspace with its own
  crates and toolchain). A block chooses one with the chip in its header
  (`r_environment` or `rust_environment` in its configuration), or its pipeline does
  (`environment: {r: ..., rust: ...}`). The Workers page creates them from the default's
  packages or from what blocks need, shows the pipelines that use each, and removes one no
  block uses; `mage r` and `mage rust` commands take `--environment`. Chains of blocks stay
  in one environment, compiling prepares each one used, and exported services install each R
  environment and build one Rust binary per Rust environment.
- A Rust block that used a crate its workspace does not list got no hint with current Rust
  (I-541): the hint now says where to add it and which other environment lists it.

### Partitions

- A pipeline can declare partitions (hourly, daily, weekly or monthly from a start date in a
  time zone, or a list of values) in its metadata.yaml. Each partition runs as an ordinary
  pipeline run with the partition as a variable and its outputs in its own folder, and is
  missing, queued, running, failed, done, or stale when the code changed since it ran or a
  declared upstream pipeline's same partition ran after it. `mage partitions` and
  `/api/pipeline_partitions` show them, run the missing, stale or failed ones, and accept the
  current code for changes that do not change results; the pipeline's Partitions tab shows
  them as a calendar with the same actions. With `schedule: on_close` the scheduler queues
  each time partition when it closes, catching up after downtime (at most `catch_up` at once).
  A backfill of a pipeline with time partitions runs the partitions holding its dates, once
  each, as partition runs.
- With `schedule: on_upstream`, a partition runs once the same partition of every upstream
  pipeline is done, when it never ran or is stale only because an upstream one ran again: a
  chain of partitioned pipelines follows its first one, and repairing upstream partitions
  repairs the ones after them. Value partitions kept no `schedule` when parsed; they keep it
  now.

### Checkpoints inside long blocks

- `kwargs['checkpoint'].save(key, value)` and `.load(key, default)` keep a block's progress
  across the attempts of its block run, in MageML's runs and exported services, so a
  retried attempt (or a retried pipeline run) resumes where the last one saved. Values are
  JSON up to 1 MB, saved atomically, removed when the block run completes. R blocks have
  `checkpoint_load()` and `checkpoint_save()`, Rust blocks `context.checkpoint`, with the
  same files; Python workers without MageML installed get it too.

### Lineage

- Pipeline services send OpenLineage events when `OPENLINEAGE_URL` is set: each run is a
  job named by its pipeline, each block attempt a job `<pipeline>.<block>` under it, with
  the upstream blocks' outputs as inputs and the block's output (its columns, for frames)
  as output, so Marquez, DataHub or OpenMetadata show the service's lineage. The events
  validate against the OpenLineage 2-0-2 schemas.
- MageML's own pipeline runs and block runs send the same events, with run ids derived
  from the project and the run, and the columns of each block's stored output.
- SQL blocks' lineage names the database tables they read and write, in OpenLineage's
  naming (PostgreSQL, MySQL, ClickHouse, Snowflake, BigQuery, DuckDB), from the query
  (sqlglot) and the block's io_config profile, in MageML's runs and exported services.

### Traces

- Pipeline services send OpenTelemetry traces when `OTEL_EXPORTER_OTLP_ENDPOINT` is set:
  each API request, run and block attempt is a span, a caller's `traceparent` header makes
  them part of its trace, and block code gets its span as `TRACEPARENT` (Rust blocks also as
  `BlockContext::traceparent`). OTLP over HTTP as JSON, sent by a thread from a bounded queue:
  about 2 µs a span, and a slow collector drops spans (counted on `/metrics`) instead of
  delaying runs. The gateway traces `/api/` requests and passes its span to the server.
- Streams trace each batch from its read to its commit, with its transform and sink writes
  as child spans.
- MageML's own pipeline runs and block runs are traced too (OTLP/HTTP): a span per run and
  one per block attempt under it, sent from the attempt's process, with ids derived from
  the run so every process agrees; block code gets its span as `TRACEPARENT`.

### Stream services

- The engine allocates with jemalloc in the published wheels and exported images: a Kafka
  stream used about 30% less memory (115 to 123 MB against 159 to 175 MB) at the same
  throughput. Builds from a source checkout keep the system allocator (`--features
  jemalloc` turns it on; its build refuses paths with spaces).
- Kafka to Kafka streams can be exactly once: `delivery: exactly_once` on the source commits
  the sinks' messages and the source's offsets in one Kafka transaction, so
  `read_committed` consumers see each output once through crashes, restarts and
  rebalances. With the engine killed three times mid-stream, 100,000 messages came out once
  each (at least once wrote 2,520 of 20,000 twice), at the throughput of at least once. The
  source and every sink must be Kafka on one cluster. Keyed state counts each message once
  too: after a crash, a state saved for a transaction that did not commit gives way to the
  last committed one, and windows work the same way (each window output once through
  three crashes; 158 of 9,990 lost with the fallback off).

### Compiling

- Compiling checks the columns Python blocks read against what their upstream blocks give,
  with nothing to declare: a column missing from the upstream block's data contract fails
  the compilation, one missing from its last stored output is a warning. The Compile panel
  lists them under Columns between blocks, with the line.
- The Compile panel gives advice from the last 10 completed runs, each with the medians
  it comes from: a block holding half or more of the run's time, a language switch passing
  100 MB or more a run, a slow block whose output is the same, by SHA-256, in every run,
  and a block whose memory peak nears what it declares, or that declares four times its
  peak.
- The Compile panel also lists columns no downstream block reads, under Columns no block
  reads, when they are at least half of the upstream block's last stored output (1 MB or
  more), measured from the Parquet footer: the loader can select only the columns read.

### Workers page: R and Rust

- R and Rust environments are on the Workers page: tools and versions, what stops the
  language's blocks, packages or crates with their locked versions, and the blocks that
  use them. `rproject.toml` and `Cargo.toml` are edited there and saved once rv or cargo
  resolves them in a copy; the R library syncs from the page, and a Rust environment is
  set up from it.
- An R library out of sync names eight packages and counts the rest, instead of every
  package of a new environment.

### Scheduling

- Heavy blocks that declare no memory no longer start together and run the host out of
  memory: a block that used 512 MB or more in its last runs is reserved its peak plus
  25%, and waits with `waiting for memory: this block used 5.2 GiB in its last runs`.
  `learn_memory: false` in the project's resources turns it off.

### Python workers

- A block that closes `sys.stdout` or `sys.stderr` no longer fails after it returned: the
  worker wrote its end marker to the closed stream and exited.
- A block in a warm process that replaces `sys.stdout` or `sys.stderr` no longer takes the
  next block's output, which also made each block wait 5 s.
- A block that adds a log handler each time it runs logs each line once in a warm
  process, as in a new one, instead of once more per block.

### Orchestrators

- `mage_ai.run`, the Python API, gives blocks the pipeline's own variables under the ones
  passed to it, as `mage run` does; a block that read one failed when run from Airflow or
  Prefect.
- The Airflow helper (`create_dags`) gives each block Airflow's run date as
  `execution_date`, and no longer `analyze_outputs` and `update_status` as variables.
  Checked with Airflow 3.4.0, including a block in a Python worker with other packages
  than Airflow's.
- The Prefect guide uses Prefect 3: a task per pipeline, a process per pipeline or a task
  per block, each run with Prefect 3.9.5. Its install command failed: `uv add` took
  Prefect from MageML's index.

### Releases

- Each wheel a release builds, the package index archive and the SBOMs carry a signed
  build provenance attestation, and each wheel an attestation of its CycloneDX SBOM:
  `gh attestation verify <wheel> --repo jospablo777/mage-ml` checks a download.

### Tests

- Faults around warm worker processes run on each push: a process killed while idle, its
  supervisor killed, a run killed with SIGKILL or SIGTERM leaving no worker behind, and
  what a block leaves in its process.
- The Fault soak workflow runs each night: the scheduler soak for 30 minutes in Python,
  with block fusion and on the run engine, and a Kafka broker down for 330 s under a
  stream.

### Installing from PyPI

- MageML is on PyPI: `pip install mage-ml` (and `mageml-engine`, `column-atlas-native`,
  `mage-integrations`, `mageml-singer-python`), the same wheels as the release and the
  package index, published by trusted publishing. The Airflow operator (`mageml-airflow`)
  and the MLflow store for IBM Cloud Object Storage (`mageml-mlflow-ibm-cos`, imported as `mlflow_ibm_cos`) are on PyPI too.
- MageML's copy of singer-python is now `mageml-singer-python` 5.13.0.post3: PyPI's
  singer-python is the upstream project, and PyPI takes no local versions. The import is
  still `singer`.
- The MLflow store installs from its source distribution too; its wheel built from the
  sdist had none of its modules.

### Dependencies

- A plain install is lighter: dask (with locket, partd and toolz) and typing_extensions are
  no longer core dependencies, since MageML does not import them. sqlparse and Werkzeug,
  there only as minimum safe versions, moved to the `dbt` and `mlflow` extras that bring
  them.

### Fixed

- Exporting a stream with a window block to a folder failed with `KeyError: 'retry'` while
  writing `report.txt`; window blocks have no retries (I-531).
- A project in a hidden folder (such as `~/.cache/...`) exported its pipelines without their
  own files: the zip held the blocks but not each pipeline's settings, triggers or README
  (I-636).
- The import page kept Import off when a pipeline was to be created but all its files were
  already in the project (I-635).
- The Workers page could fail with an error while a worker was being added (I-634).
- A run right after a resident Rust program panicked could fail without running (I-637).
- Two SQL blocks that started together on a new DuckDB file could fail with "not a valid
  DuckDB database file" (I-638).
- With the Spark feature on, every editor polled AWS EMR every 5 s, about a second each,
  even without an AWS account. EMR is used only when `emr_config` says more than the
  template or AWS credentials are set, and its cluster list is reused for a minute (I-604).
- `mage run` in two projects sharing one database, with pipelines of the same name, recorded
  their runs under one trigger (I-630).
- Each fusion verification left the previous one's log folder behind (I-633).

## MageML 0.4.0 (2026-11-19)

Python workers become a part of MageML you manage in the app: a Workers page, warm
processes, held-back packages caught before they break, and workers built into exported
services. Services show their image size by part, and exports are reproducible.

### Security

- lettre 0.11.24 in the engine (email alerts of exported services): 0.11.23 had six
  advisories published on 2026-11-18.

### Stream services

- Kafka streams read at full speed again: 0.3.0 read at most a quarter of 0.2.0's speed
  (250,000 messages a second through one block, for Python and Rust alike). A partition
  waits for the broker to confirm its commits after 8 batches, and the confirmations
  reached the stream up to 100 ms late. Kafka to Kafka through one block now carries
  585,000 messages a second with a Python block and 890,000 with a Rust block, with re-reads
  after a lost assignment still bounded by 8 batches per partition.

### Server

- A finished pipeline run no longer shows as running: an API request that only read left
  its database transaction open, and the server's thread kept reading the database as it
  was then. Each request now ends its transaction; a failed one rolls back.

### R blocks

- R reads a block's input tables into its own memory, not memory-mapped and not as ALTREP
  vectors over Arrow's buffers: twice in CI a list column held garbage by the time the
  block's output was written (a crash in `as_arrow_table`, then a corrupted environment).

### Behavior changes to check before upgrading

- A Python worker is named by its folder, `python_workers/<name>/`, not by its project's
  name: a worker named feast can now depend on feast. Blocks that select a worker by its
  old project name still find it. New workers' projects are named `mageml-worker-<name>`.
- A worker without `.python-version` whose `requires-python` excludes MageML's Python runs
  on the closest Python it allows; before, it said MageML's version and ran on the newest
  one uv had.
- Consecutive Rust blocks with different connection profiles no longer compile into one
  chain in MageML runs; they compiled together while `mage compile` and exported services
  kept them apart, and one Rust process reads one profile. Each now runs with its own.
- Workers made from the Empty template have no display name and show their folder name;
  every one used to be called "Python worker".
- Saving a worker's packages that would lock one below its newest release, because the
  newest does not fit the others, asks first (the API answers with `confirm` and writes
  nothing until `accept_older`). A worker that lists pandas gets pyarrow.

### Pipelines

- **Workers**, in the left navigation, manages the project's Python workers: each one's
  state, Python, size, use and known vulnerabilities (a count on **Workers** says how
  many need attention); a new worker from a template with its packages, versions and
  Python; packages edited with a version picker from the package index, updated or fixed
  after a preview; its `pyproject.toml` edited as text; renamed or deleted. Every change
  is locked by uv in a copy first: one that does not resolve changes nothing and says why.
  See [Python workers](/guides/pipelines/python-workers).
- Blocks in a Python worker run in warm processes that stay up between blocks: 5 ms
  instead of 228 ms per block (Python's start and the pandas imports once), twenty small
  blocks in 1.6 s instead of 3.4 s. Preparing a worker imports its packages once, so the
  first run after it does not wait for the first load of native libraries (11.6 s for
  pandas and pyarrow on macOS). `MAGE_WARM_WORKERS=0` turns it off.
- Exports are reproducible: with `SOURCE_DATE_EPOCH` set, the same sources give the same
  export and the same zip, byte for byte (only the export time differed). The Services
  page lists two exports made in the same second newest first.
- A worker's package that uv locked below its newest release because the newest does not
  fit the other packages shows as **Held back**, with what the newest needs and the line
  that rules it out: `feast` with `pandas==3.1.1` locked Feast 0.20.0 from 2022 (its
  `pandas>=1` allows pandas 3), and the version picker called it Latest. The picker now
  says **Newest that fits** and the locked version. A new worker or a change that would
  lock such an old release asks first ("uv would lock feast 0.20.0 from April 2022, 4
  years old; the newest is 0.68.0...") and changes nothing until confirmed; versions that
  cannot go together are refused in one sentence naming the package and the line.
- Warm worker processes start each block as a new process would: a changed project file
  (a helper in `utils/`) is imported again instead of the copy the process kept, and a
  block's changes to `os.environ` and `sys.path` do not reach the next block; at most four
  processes stay idle per worker. A worker with pandas gets pyarrow (tables cross as
  Arrow), and the page now shows what a save added or changed.
- Feast, MLflow 2 next to MLflow 3, HTTP APIs, diamonds, a chain that changes worker at
  every block and blocks of several pipelines at once are tested end to end in workers
  (`integration_tests/workers`).
- One worker whose `pyproject.toml` cannot be read no longer stops every worker (the
  Workers page, and every block in any worker, failed with its error): it shows as
  **Broken** with the reason and opens on its file to fix it. A `uv.lock` that cannot be
  read is relocked on the next save, and uv locks or checks that take too long stop with
  a message instead of an error page.
- **MageML (default)** heads the Workers page: MageML's own Python, where every block
  without a worker runs, with its Python, main packages and the uv command that changes
  it for the way MageML is installed (a uv project, a uv tool, the Docker image). The app
  shows it and does not change it: it is the environment the server runs in.
- Built images are measured by part after a build (base image, Python packages, each
  worker, the MageML runtime, models, project code), with the change since the build
  before: the Services page shows it as one bar next to the build before, and `mage
  service build --image` and `mage export service --build` print it.
- uv's messages no longer show color escape codes when the server runs with
  `FORCE_COLOR`, and a `pyproject.toml` without a project name says so.
- A Python worker can have a memory limit (`memory = "4 GiB"`, or its settings): a block
  over it is stopped and says how much it used, instead of taking the server's memory.
  Workers no longer get MageML's own credentials (its database URL, signing keys, sign-in
  secrets). The worker protocol is written down, with a conformance suite any worker
  implementation can run.
- Every Python block's header says where it runs and changes it in one click; the dialog
  that adds a block asks too. Python comes first in the add-block menu.
- Python workers are tested across pandas and Python versions (pandas 2.2 next to MageML's
  pandas 3, Python 3.13 next to 3.12), block by block, fused and exported. What a block
  receives from another worker is what it would receive in MageML's Python: types,
  missing values, time zones, categories, indexes and columns of lists. A million rows
  cross three workers in about 4 seconds.
- A table reaches a worker as what it has: a Polars table as pandas in a worker without
  Polars, and the other way round. Columns of lists (tags, embeddings) cross as Arrow,
  so a worker with another pandas reads them.
- A worker's failures say what to do: which package a MageML connector needs, which
  signal stopped the worker (and that SIGKILL is how the system ends a process out of
  memory), each failed test's message, and that dynamic blocks run in MageML's Python. The
  compile check warns about the packages a worker block's MageML imports need.
- Exported services build a worker on its own Python, installed with uv in the image, and
  build workers whose packages resolve to the same versions as one environment: their
  packages once in the image, their blocks in one process and one chain.
- Preparing a worker removes its environments older than the last two, which a worker's
  lock changes left behind (a Feast worker's is about a gigabyte).
- Where each Python block runs is visible: its block in the editor shows its worker
  ("Feast worker", or "Feast worker · not prepared" while it would fail), the dependency
  graph names it, and the pipeline's settings list every Python block with where it runs,
  change it for any of them, and say whether that worker is ready. A block's settings put the choice first.
- Python workers can have a name and a description for people: `label = "Feast worker"`
  and `description` under `[tool.mageml.worker]` in the worker's `pyproject.toml`. The
  editor shows them in the worker lists and settings; changing them needs no new prepare.
- Add a Python worker from a template (Feast, MLflow, ML inference, Polars, or empty): `mage
  workers new <name> --template feast`, or **Add a Python worker** in the pipeline's
  settings. It is written, locked with uv and prepared, with uv's output on the page.
- A pipeline's settings say whether its Python workers can run as one, checked with uv:
  with the same versions (and how much less to install), if some packages change version
  (listed), or not (uv's reason); **Combine into one worker** writes the combined worker,
  moves the blocks and prepares it. `combine = false` keeps a worker apart.
- `mage workers assign feast <pipeline> --chain <block>` moves every block of a chain (or
  `--blocks a,b`) to a Python worker at once.
- Compiling checks each Python block's imports in the environment it runs in (its Python
  worker, or MageML's Python) and warns about a module that is not there, naming the
  workers that have it: "score imports onnxruntime, which Feast worker (feast) does not
  have; ML inference worker (inference) has it". Imports inside `try` are left alone.
- A block whose upstream block returned a Python object that does not read back in its
  environment (a pickle written with other packages) fails with the object's type and what
  to return instead: a table, JSON values or a file, or both blocks in one Python worker.
  An R block given a Python object says so before running.
- One planner decides which blocks run together for MageML's scheduler, `mage run`, the
  Compile panel and exported services; they used four sets of rules. Where a chain crosses
  from one Python worker to another, the Compile panel says so: the data moves between two
  processes there. The Compile panel
  lists **Where chains stop**: each place a block and the next could run together but do
  not, with the reason (a trigger rule, fusion off, tests, another worker or profile).

## MageML 0.3.0 (2026-11-16)

Changes since 0.2.0. The main additions are the run engine for triggered runs, compiled SQL
chains, an Airflow provider, Python workers, monitors and data contracts in services, and
a round of security fixes to the server's access checks.

### Behavior changes to check before upgrading

- A Python transformer in a data integration pipeline gets up to 10,000 records of a
  stream per call, not one: about 140 times faster, and the rows it adds are written (only
  the first row it returned was). Code written for one record at a time sets
  `records_per_call: 1` (**Records per call** in the block's settings); when such code
  fails, the error says so.
- `mage run` skips disabled blocks and blocks whose condition is false, with the blocks
  after them, as triggers do; it ran them.
- With `MAGE_RESTART_STREAMING_PIPELINES_ON_REQUIREMENTS_CHANGE`, streaming runs restart
  after MageML installs `requirements.txt` (a git pull or reset that installs
  requirements), not when the file changes: an edit that was not installed restarted runs
  onto the old packages.
- The container starts when the project's `requirements.txt` fails to install, with a
  warning in its log (as Mage 0.9.80 does): stopping left a restart loop, and the file is
  fixed in the editor. `MAGE_STRICT_REQUIREMENTS=1` keeps stopping.
- Exported services keep their Rust binary running between runs: a `static` a Rust block
  sets keeps its value for the next run. `MAGE_SERVICE_RUST_RESIDENT=off` starts the binary
  for each run.
- A PostgreSQL run history moves to schema version 3 (run logs and outputs kept for every
  instance).
  The first upgraded instance migrates it; an older engine then refuses to start on it, so
  upgrade every instance of a service together, or migrate with
  `mage-service ledger migrate` when the rollout is done.
- A block's `print('a', b)` in a triggered run is one log line, `a b`, and blank lines are
  logged: each write was a line of its own and blank lines were dropped.
- Airflow's `create_dags` passes the schedule as `schedule` to Airflow 2.4 and later
  (Airflow 3 refused `schedule_interval`).
- Sign-in sets the session token as an HttpOnly cookie (`SameSite=Strict`); the pages no
  longer read it, so a script injected into a page cannot take the session. Scripts and
  other clients keep sending `Authorization: Bearer <token>`. Signing out clears the cookie
  on the server. A session signed in before the upgrade keeps its readable cookie until it
  signs out or signs in again.

### Security

- Next.js 15.5.29: 15.5.27 had an unauthenticated remote code execution through the image
  optimization API with SVG files, and a denial of service. Also follow-redirects, fast-uri,
  glob and minimatch in the frontend; tornado, filelock, dnspython, gitpython, oauthlib,
  pyasn1, pymongo, soupsieve, nbconvert and others in Python; certifi 2026.10.23 (dbt-snowflake
  1.12.5 lifted its bound); zstd, tokio, arrow, ctutils and the bundled SQLite (rusqlite 0.43)
  in the Rust engine and SDK.
- The dependency audit runs every day, and a daily workflow updates the vulnerable
  dependencies it can (uv, Cargo and yarn locks) and opens a pull request with what it
  changed and what still needs a person (`scripts/fix_vulnerabilities.py`).

### Server

- Settings > Workspace > Server health shows the machine's load, memory and disk,
  MageML's processes with their memory, the size of its outputs and logs, and six hours of
  history (`GET /api/server_health/current`), for owners and admins.
- An audit log of every create, update and delete through the API, with its user, what it
  wrote (secrets hidden, code as its hash) and its outcome: Settings > User management >
  Audit log, and `GET /api/audit_events` for owners and admins. Kept 365 days
  (`MAGE_AUDIT_LOG_RETENTION_DAYS`); `MAGE_AUDIT_LOG=off` stops it.
- With `MAGE_GATEWAY_AUTHZ=enforce`, the gateway refuses the API requests the recorded
  policies refuse, without the server; the others still go to the server, which decides
  them.
- A block whose run ended while the editor's connection was down no longer shows running
  until the kernel is interrupted: on each reconnection the editor asks which blocks still
  run and shows their stored outputs. The editor keeps reconnecting (it gave up after 30
  seconds), and a client whose connection closed no longer stops the others from getting
  a message.
- With `MAGE_GATEWAY_AUTHZ_SHADOW=1`, the gateway decides every API request, writes and their
  payload attributes included, from the recorded policies and counts where it agrees with
  the server: the measure for moving authorization to Rust. Every recorded read and the
  writes tested, by every role, and the end-to-end suite's 877 requests agreed.
- The gateway reads `GET /api/monitor_stats` (the overview's and monitor pages' run counts
  and times) from the metadata database, compares it with the server's answer, and serves
  it with `MAGE_GATEWAY_SERVE=monitor_stats`.
- Security: only owners give, change or take away admin or owner access through roles,
  permissions, role permissions and user roles; an admin could make itself an Owner
  through any of them.
- Renaming a role, or changing a permission, without its lists keeps the role's users and
  permissions; a missing list counted as empty and removed them all.
- Security: an admin can no longer make itself or anyone an Owner, or another user an
  Admin, through a user's role_ids or roles; only the roles_new field was checked.
- Security: signing in with an unknown email takes as long to refuse as a wrong password,
  so the time no longer tells which emails have accounts; a user without a password (made
  by LDAP or OAuth sign-in) who tries one is refused instead of getting an error.
- Security: an API error's traceback goes only to signed-in users (and to everyone on a
  server without authentication); others get the error's message, and the traceback is in
  the server log. It went to anyone, before sign-in too.
- A session cookie that no longer decodes, as after `JWT_SECRET` changes, signs the user in
  again; every API request answered 500 until the cookie was cleared by hand.
- Security: in a list, each resource is checked for its own pipeline. The role checks of a
  response were cached under the check's name, so a pipeline a permission denied was
  shown with the others.
- A role keeps its own permissions when others are linked to it on the roles page: the
  linked ones replaced them, so an editor role lost its project access.
- `MAGE_GATEWAY=on` serves MageML's web server through a Rust gateway, the first step of
  moving the API to Rust: every request, stream and WebSocket passes through unchanged, in
  under 1 ms at p95. Off by default. See [Rust gateway](/development/gateway).
- With the gateway on, `GET /api/block_runs` and `GET /api/pipeline_runs/<id>` are also
  answered by the gateway from the metadata database and compared with the server's answer
  (shadow reads); the counts and differences are at `/__gateway/shadow` from the same
  machine.
- `MAGE_GATEWAY_SERVE=block_runs,logs,pipeline_run,pipeline_runs,pipeline_schedules` has
  the gateway answer those reads itself when its own decision allows them: the runs page's
  list in about a quarter of the server's time, the triggers list and the logs page
  included. The server answers the rest, refusals and the queries the gateway
  does not read yet included.
- Reading a run's logs no longer creates empty log files, and users who are not owners can
  search logs and load earlier lines, which were refused. Logs of runs created together
  keep their order between polls.
- Exported weekly triggers run on Monday, as in MageML; they ran on Sunday. The export
  report names triggers whose landing time the service does not keep.
- Paging through a trigger's runs shows every run once: a date's retries were cut at the
  end of a page and the rest of them left out of the next, and a page past the last run
  failed.
- `mage-ml[ibm]` installs IBM Cloud's native drivers, Db2 and IBM MQ, in one extra.
- `mage data sample` draws masked development samples from MySQL, DuckDB, ClickHouse,
  Snowflake and BigQuery as well as PostgreSQL (`source.kind`).
- The Services page promotes a model version: the version a moved alias names, or a
  challenger's, with a reason, recorded in `promotions.yaml` with the signed-in user.
- Rust blocks of exported services record their decisions too: `mage::models::audit`
  writes the records Python's `predict` writes, chained and hashed the same way, and
  `mage::models::dir` finds an embedded model's files, such as an ONNX model.
- `MAGE_SERVICE_AUDIT_KEY` reaches the blocks that write audit records: hashed columns were
  plain SHA-256 though the key was set, so a guessed value could be checked against them.
- Exported services copy their audit records to an object store or a PostgreSQL table
  (`MAGE_SERVICE_AUDIT_URL`) every 30 seconds and when they stop: the records were only on
  the instance's disk, lost when a container restarts. The copies keep the hash chain, and
  in PostgreSQL each record is a row queryable by model and input key.
- Exported services send alerts by email too: a channel `kind: email` whose variable holds
  the SMTP server's URL.
- R blocks read and write Amazon Redshift (`database = "redshift"` in `read_sql`,
  `write_table` and `db_connect`, with RPostgres), and the R block menus have Redshift
  loader and exporter templates.
- With the gateway on, it checks the scheduler: for each active trigger, the run the
  scheduler should start for the current execution date, counted as on time or missing at
  `/__gateway/shadow`.
- Before sign-in, the server status says only whether to sign in; it gave anyone the
  server's paths, process ids and scheduler state.
- Starting or stopping the scheduler needs an editor; a viewer could stop it.
- Global hooks need an admin, and Git, compute clusters and connections an editor, as their
  policies state: an override meant for the user permissions mode let any signed-in user,
  one with no role too, change them.
- The editor kernel's event stream (`/event-streams/<uuid>`) needs a signed-in editor; it
  answered anyone who could reach the server.
- Downloading a block's output, its statistics and a pipeline's documentation files need
  read access to the pipeline; any signed-in user could read them.
- `POST /api/runs/<token>` runs blocks of the token's trigger's pipeline only; any trigger's
  token ran any pipeline's blocks.
- Event triggers (`POST /api/events`) and event matcher changes need an editor; viewers could
  make them.
- Sign-in is refused for an account after 10 failed attempts within 15 minutes, until the
  oldest leaves the window (`MAGE_SIGN_IN_MAX_FAILURES`, `MAGE_SIGN_IN_WINDOW_SECONDS`).
  With LDAP, an unknown user and a wrong password give the same message.
- An API trigger call sets only the run's `variables` and `execution_date`; other keys of
  `pipeline_run` were written to the run (its id, status, backfill).
- A trigger's next run date is the one the scheduler keeps: a landing time still ahead
  today is the next one, a monthly landing time keeps its day, and a start time ahead is
  respected. The triggers list keeps its order across pages, sorts each trigger's tags, lets
  users who are not owners search, and answers `_format=with_runtime_average`.
- The block runs list breaks ties by id: block runs created together share their times,
  and pages of the list repeated or skipped rows between requests.
- Listing integration sources and destinations no longer imports every connector into the
  web server. After the integration lists loaded, each new terminal died as it started
  (SIGSEGV between fork and exec); terminals now start, and a shell that exits at start
  says so instead of dropping the connection.

### Pipelines

- Pipelines move between projects as one zip: Settings > Workspace > Import and export, or
  `mage project-export` and `mage project-import`. An import shows what each file would
  become first, keeps the project's pipelines or replaces them, and never writes
  `io_config.yaml`, secrets or files outside the project's folders.
- A Dependencies page draws the pipelines that start or feed other pipelines (after-run
  triggers, global data products, `trigger_pipeline` calls in blocks) with each pipeline's
  last run, and lists each link.
- Deleting a pipeline makes its triggers inactive; they stayed active for a pipeline that
  no longer existed.
- Exported services run SQL blocks on SQL Server, through pymssql (FreeTDS): the image needs
  no ODBC driver. MageML connects the same way with `MSSQL_DRIVER: pymssql`
  (`mage-ml[mssql]`).
- A raw SQL block with `SELECT ... INTO <table>` (SQL Server's and PostgreSQL's way to
  create a table from a query) reads the table it made; its rows were fetched from the
  statement, and the block failed.
- Trigger rules (upstream #4704): `none_failed_min_one_success` runs a join after the branch
  that ran, `all_done` runs cleanup and alerts after a failure. An upstream block that was
  skipped or failed gives the block `None`; a failed block still fails the run. Set in the
  block's settings; triggers and `mage run` apply them.
- A run the scheduler cancels, such as one a trigger skips while the previous run still
  runs, says why on the runs page; it looked like a run someone stopped.
- The Algolia exporter fails the block when the export fails; it logged the error and the
  block succeeded with nothing exported. A streaming sink's buffer keeps the messages
  after a line cut short by a stop; reading stopped at that line.
- Elasticsearch and OpenSearch destinations fail the sync when documents fail to index;
  they logged the error and went on, so the sync completed with those documents missing.
- Backfills: interval units of 0 or below are refused; they never reached the end date, and
  viewing such a backfill hung the server. A backfill of more than 100,000 runs is refused
  (`MAGE_BACKFILL_MAX_RUNS`). Monthly and yearly backfills count from the start date: one
  from January 31 ran on February 28, then March 28.
- Data integration destinations can empty their table before a `FULL_TABLE` sync:
  `truncate_before_full_table_sync: true` in the destination config (upstream #4708).
  Rows deleted at the source no longer stay in the destination. The table is emptied once
  per run, before the stream's first batch; in batch pipelines, whose batches run in any
  order, the stream's controller does it before it creates them. Supported on BigQuery,
  Doris, MySQL, Oracle, PostgreSQL, Redshift, Snowflake, SQL Server, Teradata and Trino.
- Data integration blocks in batch pipelines failed any sync longer than three scheduler
  passes with "The process died while this block ran, 3 times": the crash limit counted
  controllers, whose job ends while the block runs they created still run. A destination
  block with no stream settings of its own failed its controller.
- A block run stopped by a timeout or a cancel stops the ECS task, Kubernetes Job, Cloud
  Run execution or Azure container group it started. The scheduler stops the block's
  process with SIGTERM, which ended it without cleanup, and the task kept running; a retry
  ran the block twice.
- The Azure Container Instances executor waits for the block's container to finish. It
  deleted the container group once it was created, which stopped the block, and a block
  whose container failed counted as a success.
- Block timeouts apply to data integration pipelines: a stream's block that runs past its
  timeout fails and its stream stops. Integration streams ignored them (upstream #5133).
- `INCREMENTAL` streams of data integration pipelines read in more than one batch wrote
  the last row of each batch twice: the bookmark moved after each batch and is compared
  with `>=`. A run's batches now all start at the bookmark the previous run ended with,
  each reading its own slice.
- `INCREMENTAL` streams of data integration blocks in batch pipelines read in more than one
  batch lost rows and read others twice: every batch started at the same bookmark with no
  offset, and each took the bookmark its own batch number wrote in the previous run. All
  batches now start at the bookmark the previous run ended with and read their own slice,
  and the last batch reads to the end of the stream.
- `mage run` runs each block's tests by default, as triggered runs do; `--no-test` skips
  them. A block whose test failed passed on the command line and failed when scheduled.
- Exported services run Druid SQL blocks (raw SQL, as Mage runs them), with `pydruid` in
  the image; `mage-ml[druid]` installs the client. Opening a Druid connection no longer
  prints its settings, password included, into the block's log.
- Python transformer templates in Polars, as R and Rust had: Clean data, Deduplicate, Data
  quality checks, Aggregate, Join, Reshape, Date features, One-hot encoding and Train a
  model (a scikit-learn random forest that Model inference reads). Each takes a Polars or
  pandas frame. The Python Model inference template is now in the default block menu; it
  was listed only in the menu behind the add_new_block_v2 feature flag.
- Compiled DuckDB SQL chains: in a production run, consecutive DuckDB SQL blocks that
  replace their tables become views, and the block that needs the rows writes its table
  from one query DuckDB plans across them. A four-block chain over 30 million rows ran in
  1 s instead of 20 s and wrote 1 MB instead of 952 MB. The Compile panel lists the
  chains and the SQL blocks left out, with the reason.
- PostgreSQL SQL chains compile the same way. A four-block chain over 5 million rows ran in
  3 s instead of 17 s and stored 16 kB instead of 613 MB. Chain views carry a comment that
  marks them, so a block that replaces a table read by chain views drops them first (the
  run creates them again), and a view of the user's is never dropped.
- ClickHouse SQL chains compile too: the same chain ran in 1.3 s instead of 2.7 s and
  stored under 1 kB instead of 48 MB.

### Airflow

- `mageml-airflow`, an Airflow provider: `MageMLServiceRunOperator` runs a pipeline of a
  MageML service from a DAG, with one run per task instance across retries (the service's
  idempotency key), the run's log in the task log, the failing block's error, a block's
  output as XCom, deferral to the triggerer and cancel on kill. Tested against a real
  service and in Airflow 3.3. `GET /v1/runs/<id>/logs?after=` returns the lines after
  the ones a reader has, with `next`.
- `MageMLPipelineOperator` runs a pipeline on a MageML server for pipelines that are not
  exported: it signs in as a user, runs the pipeline under its API trigger named Airflow,
  finds its run again on retry, writes the blocks' log lines to the task log, names failed
  blocks, and cancels on kill. The Services page shows the DAG for a service's pipeline.
- `mageml_asset(pipeline, block=None)`: a pipeline's Airflow Asset; in an operator's
  `outlets`, each run records an asset event, so DAGs scheduled on it run after it.

### Block templates

- SQL templates: incremental load by execution date, files with DuckDB, deduplicate, a
  data quality report, a date spine and running totals, under **SQL** in the block menus.
  A SQL block made from a template used to start with only a docs note.
- R templates: deduplicate, data quality checks, date features, one-hot encoding and
  train a model (a tidymodels random forest, saved for the Model inference template).
- Rust templates for cloud storage (S3, Google Cloud Storage, Azure: lazy Parquet or CSV
  scans), DuckDB, MySQL, ClickHouse and MongoDB loaders and exporters, and deduplicate,
  data quality checks, unpivot and cast types transformers. A Rust block that uses
  `mage::storage`, `mage::duckdb` or another module that needs a feature of the `mage`
  crate turns the feature on itself: blocks made from these templates build as they are,
  with no edit to `rust/Cargo.toml`. `Storage::connect()` without an io_config profile uses
  the environment's credentials.
- The block menus come from one list of template records: every Python source template
  file has a menu item, by family (APIs, cloud storage, databases, data warehouses,
  vector databases and others), in both block menus. DuckDB, IBM Db2, IBM Cloud Object
  Storage, Chroma, Qdrant, Weaviate and Algolia loaders were in the code but in no menu of
  the older block buttons. A test renders every record and checks it has its block
  type's function; [Block templates](/guides/blocks/block-templates) shows the coverage
  by block type, family and language.

### Python workers

- Python workers: named environments in `python_workers/<name>/` (a uv project with its
  `uv.lock`) that blocks select one by one (`python_worker: feast`) or a pipeline selects
  for all its Python blocks. `mage workers prepare` builds them with `uv sync --locked`;
  runs never install packages, and a block whose worker is not prepared says what to run.
  Tables cross between workers as Arrow, so a block can use pandas 2 next to MageML's
  pandas 3. A service exports the worker its blocks share. The pipeline's and each
  block's settings choose the worker and prepare it, with uv's output.
- Blocks of a pipeline environment failed in triggered runs that ran on the engine's job
  worker: the environment's Python inherited the job worker's protocol descriptor
  variable and read a descriptor it did not have.

### Exported services

- A service exports a pipeline whose blocks run in different Python workers: each worker
  other than the image's own environment is a virtual environment in the image, built
  from its `uv.lock`, and the engine runs each block in its worker (a Feast block on
  pandas 2 next to pandas 3 blocks, for example). Such a pipeline was refused.

- Instances that share a PostgreSQL run history all serve a run's log: its lines are kept
  in the run history (in batches every quarter second, and before the run's status), also
  after the instance that ran it is gone. They answered 409 with the other host. Block
  outputs up to `MAGE_SERVICE_SHARED_OUTPUT_MB` (16) are kept too, so an Airflow task
  behind a load balancer gets its output from any instance; another instance's output
  answered 410 as if the retention period had removed it.

- A stream that keeps no state commits its positions as soon as the sinks confirm a batch.
  Since keyed state, every commit waited behind the next batch's transform, so a crash
  repeated up to a batch more per partition than before.
- `GET /v1/streams/<pipeline>/state/<block>?key=` serves a stream block's keyed state by
  key: its current value and timer, so other services read the features a stream computes
  online.
- Timers in stream blocks with keyed state, in Python, Rust and R: a block sets a time per
  key and runs once with the keys whose time came, before the batch that moved the
  watermark past them, such as an alert when a device goes silent. Event time when the
  stream has `time`, else the time batches arrive. Timers are saved with the state and
  fire after a restart.
- Keyed state in Rust and R stream blocks, as in Python ones: a Rust block takes `State`
  (`get`, `set`, `remove`, `key_of`), an R block calls `state_get()`, `state_set()`,
  `state_remove()` and `state_keys()`. The engine sends the values of each batch's keys
  and saves what changed with the positions it reflects. In the editor, sample runs start
  from empty state and **Execute pipeline** keeps it in memory for the run; before, a
  block with `state_key` failed there.
- A service names where it runs: `platforms` in `service.yaml` (`linux/amd64`,
  `linux/arm64` or both), used by Build and ship, `mage service build --image` and deploys
  whose environment names none. Build and ship no longer builds for the server's own chip
  by default, which made arm64 images on Apple silicon that amd64 servers cannot start:
  it starts from the service's platforms, else `linux/amd64`, shows the server's native
  platform and which ones build under emulation, saves the choice to the service and shows
  each platform's progress. A single native platform builds with `docker build`, without
  buildx.
- `mage data sample` copies a masked sample of production tables (PostgreSQL) for local
  development: keyed hashes that still join, fake names, emails and phones, shifted dates,
  sampling by key, stratum or time window; personal-looking columns without a rule stop the
  copy. Masking runs in Rust (ColumnAtlas).
- `mage service models` shows each model's built version and the registry's; `mage service
  promote` makes a challenger, a version or a moved alias the one a service embeds,
  records it in `promotions.yaml`, and with `--env` deploys it with the usual checks.
- Alerts from exported services: `alerts` in `service.yaml` sends failed runs (with the
  failing block and error), late runs, stopped or lagging streams and failed monitors to
  Slack, Teams, Google Chat, Discord or a webhook, with a cooldown. Channel URLs come from
  environment variables, never the export.
- The Services page kept only the fields it edits when saving: alerts, and a model's
  challengers, shadow sample and audit settings, written in `service.yaml` were removed.
- Audit records: with `audit` on a service's model, every input `predict` scores gets an
  append-only record (key, model version and digest, code and run, features as configured,
  output, reason codes from CatBoost, XGBoost or LightGBM), chained by hash per file.
  `GET /v1/audit/<model>?key=` finds an input's records and `/verify` checks the chains.
- Champion and challengers: a service's model can name challengers in `service.yaml`.
  `predict` returns the champion's output and scores a sample of the inputs, chosen by
  key, with each challenger in the background; `GET /v1/models` compares them (agreement,
  score differences and distributions, time per call). A failing or slow challenger never
  reaches the caller.
- Rust blocks in exported services run in a resident program: the service starts its Rust
  binary once and sends it each run's job, so a model loaded with `mage::onnx::model` stays
  loaded between runs. A program is replaced after 1,000 jobs, a panic or a timeout.
  `MAGE_SERVICE_RUST_RESIDENT=off` starts the binary for each run, as before.
- R blocks in exported services run in an R session each Python worker keeps: a one-row R
  block over HTTP went from 627 ms to 8 ms p50. `MAGE_SERVICE_R_RESIDENT=off` starts Rscript
  for each run.
- Keyed state in Python stream blocks: with `state_key` in a block's configuration, the
  block gets `state`, a value per key of the batch's messages, saved with the positions it
  reflects and restored after a restart; a message that fails on its own changes nothing.
- Window blocks: a YAML transformer with `window:` aggregates a stream over tumbling,
  hopping or session windows of event time, per key (count, sum, min, max, average,
  distinct count), computed in Rust. Windows are saved with the positions they hold before
  each commit, so a restart resumes both from the same point.
- Streams have event time: `event_time` on a source reads each message's time from a field
  or the source's timestamp, keeps a watermark per partition, and sends late messages (and
  messages without a time) to the dead-letter sink with the reason, or passes and counts
  them. The first step of stateful streams (windows and keyed state follow).
- **Check connections** in a stream's Run tab, and `mage-service check-connections`: the
  engine reports whether the source and each sink answer, read-only, with what the system
  says (Kafka partitions, retention and group lag; PostgreSQL tables, privileges, slots and
  publications; RabbitMQ queues; NATS streams and consumers) and what to fix.
- The run history can be PostgreSQL (`MAGE_SERVICE_LEDGER_URL`), for instances of a
  service on several machines: each run runs once, `max_concurrent_runs` counts every
  instance, and a cancel reaches the run from any instance. Every image can use it.
  `mage-service ledger migrate` migrates the schema; `mage-service ledger import` copies a
  service's `runs.db` into it.
- The run history's schema is versioned; an engine refuses one newer than it knows.
- Two instances on one run history no longer fail each other's runs: each holds a lease,
  renewed every 5 seconds, and a running run is failed only when its instance's lease ends
  or its process is gone from the machine. A stalled instance cannot overwrite a run
  another instance failed. Before, a second instance starting marked every running run
  failed, and leases compared each host's clock.
- A service listens on the `PORT` a platform sets (Code Engine, Cloud Run, Render) when
  `MAGE_SERVICE_PORT` is unset. It listened on 8080 whatever the platform routed to.

- An export locks its Python packages with uv: `pyproject.toml` pins what the blocks import
  to the versions that ran them, with the project's `requirements.txt` folded in and pinned,
  and `uv.lock` holds every package with its hashes for Linux on amd64 and arm64. The image
  installs exactly the lock (`uv sync --locked`); it ran `pip install` on the pins before,
  which resolved the rest at build time. `requirements.txt` is still written, from the
  lock, for scanners. Locking needs the package index.
- A conflict now stops the export, not the image build: a model logged with the full
  `mlflow`, whose bounds (`pyarrow<26`) clash with the blocks' packages, is installed as
  `mlflow-skinny`, which MageML runs with and which loads the same models.
- Private indexes: credentials stay in `UV_INDEX_*` variables when exporting and in a build
  secret (`--secret id=uv-env`) when building; no file of the export holds them, and a test
  checks every file.
- `manifest.json` records what an export holds: MageML's version and commit, Python and uv,
  the locks' and models' digests, the platforms, the build command and the SHA-256 of every
  file; `mage export compare OLD NEW` lists the packages, models and files that changed
  between two exports. The README's runbook gives one command per step (build, deploy,
  check, roll back) for compose, Kubernetes and Code Engine, and `compose.yaml` runs a given
  version with `IMAGE=...:tag`. See [Export a service](/production/export-a-service).
- The export's GitHub workflow builds arm64 on an arm64 runner instead of under emulation,
  where the Rust engine compiles many times slower, and merges both platforms into one
  image tagged with the commit. `ARM_RUNNER` names another runner where arm64 ones are not
  available.
- BigQuery SQL blocks run in services as in MageML: upstream outputs are written to tables
  of the block's dataset, an upstream BigQuery table on the same project and location is
  read as it is, and the result is created by the export write policy. The tests compare
  each request to BigQuery and the rows with MageML's, over a DuckDB stand-in for the
  client. The export's message for an unsupported database now lists Trino and BigQuery.
- Snowflake SQL blocks run in services too: names in capitals and quoted, the client opened
  on the block's database and schema, and an upstream table copied unless both profiles
  name the same account, warehouse and database. Tested the same way as BigQuery's.
- Redshift SQL blocks run in services too, tested the same way.
- Db2 SQL blocks run in services, tested against MageML on Db2 in CI and over a stand-in.
- An export stops when a SQL block's database client is not installed where it runs, and
  names the extra to install (`mage-ml[db2]` and so on). The image installs what that
  environment has, so it was left out, and the block failed on the service's first run.
- An export whose image needs IBM MQ's client or Db2's (`ibm_db`), which IBM publishes for
  `linux/amd64` only, now says so in its notes and names that platform alone in
  `manifest.json`, the README's build commands and the GitHub workflow, whose arm64 build
  failed. The Dockerfile stops an arm64 build of a Db2 image with the reason, as it did for
  IBM MQ.
- Monitors run in services. After a block, the engine profiles its output and compares it
  with the service's earlier runs (or with the MageML run a `run:<id>` baseline names),
  check by check, with the same code as MageML: the comparison and the performance metrics
  moved from Python (and scikit-learn) to the `mage-checks` crate, which MageML calls
  through ColumnAtlas, and a test checks that both give the same checks on the same data.
  Results are in the run log, `monitors.json` and `/metrics` (`mage_service_monitor_result`,
  `mage_service_monitor_check`); `fail_block` fails the block. Evidently and NannyML run in
  MageML only. The `mage-contracts` crate is now `mage-checks`, and the engine feature
  `checks`.
- A monitor's `lag` compares with the run that many runs back: `lag: 7` compares a daily
  pipeline's run with the same weekday a week earlier, alone or with `rolling` runs ending
  there. MageML and services pick the same runs.
- A monitor's `segments` (`column`, `top`) checks missing values and drift for each of a
  column's most frequent values, against the baseline's rows of that value: a drift in one
  country that the totals hide fails its own check. MageML and services compute them the
  same way; `/metrics` labels them with `segment`.
- A monitor can be silenced for a while (up to 30 days, with a reason): **Silence for a day**
  on its page, `mage monitor-silence`, or `PUT /api/monitors/<name>`. Its checks still run
  and `fail_block` still fails the block; only its notifications stop. The Monitors page
  also tells segment checks apart, which the API had dropped.
- `mage-console` shows a pipeline's monitors: how many fail, each one's recent results as a
  strip, and the first check that did not pass. `/v1/snapshot` carries them, and the
  results of earlier runs show after the service restarts.
- Data contracts are checked in services. The export puts each block's contract in
  `service.json`, and the engine checks the block's output after it runs, with the checker
  MageML uses (now the `mage-checks` crate, which ColumnAtlas wraps): `fail` fails the
  block without retries and stops what is downstream, `warn` logs the broken rules, and the
  report is kept as `contract.json`. A block pinned to another contract version stops the
  export. The engine builds with the checker only when a block has a contract. Exports
  noted before that the service did not check contracts.

### PostgreSQL

- Exports send rows in PostgreSQL's binary `COPY` format, encoded in Rust
  (`column-atlas-native` 0.2.0, from the Rust blocks' client), when every column encodes to
  its table column's type; COPY text otherwise. An export of 1 million rows of seven
  columns took about 1 second instead of 7, with the same values and types, in the same
  transaction. `MAGE_POSTGRES_BINARY_COPY=off` keeps COPY text. See
  [PostgreSQL](/integrations/databases/PostgreSQL#export-a-dataframe).
- `load(..., polars=True)` reads through binary `COPY` on a connection of the Rust client,
  kept for the next loads, with the column types and values of the psycopg2 load: 1 million
  rows in 0.9 seconds instead of 2.0. Queries with bound parameters, a transaction open on
  the client's connection, or connection settings the Rust client lacks go through psycopg2.
  `MAGE_POSTGRES_BINARY_LOAD=off` turns it off.

### Amplitude

- The Amplitude source of data integration pipelines was rewritten. A failed request (wrong
  keys, rate limits, server errors) ended the sync with no rows and no error; it now retries
  what can be retried and stops with what to do. Events synced the trigger's interval, which
  missed the last two hours of each interval (Amplitude finishes an hour about two hours
  later); syncs now continue from the last exported hour, save their position after each
  request, and stream the export instead of holding it in memory. Streams were added for
  daily users and sessions, the tracking plan, annotations, cohorts and cohort members, and
  rows are upserted by their keys out of the box. See
  [Amplitude](/data-integrations/sources/amplitude).
- Python blocks read Amplitude with `mage_ai.io.amplitude.Amplitude` (events, metrics, the
  tracking plan, cohorts) and the Amplitude data loader template.
- Streams receive events from Amplitude's Webhook destination with `connector_type:
  amplitude`, which writes an event Amplitude retries once, by its uuid; a webhook source can
  dedupe by any message field with `idempotency_key_field`.
- The editor shows each integration source's and destination's documentation next to its
  settings (the API had dropped it, for every source), creates the source and destination
  blocks without asking for a block name, and describes each stream in the stream picker.
- Kafka streams read topics compressed with Zstandard (the engine's librdkafka had no zstd),
  and a Kafka sink's `librdkafka: {compression.type: ...}` is no longer replaced by lz4.
- Data goes to Amplitude as well: an **Amplitude** destination for data integration
  pipelines, `send_events` and `set_user_properties` on the Python client, and an
  `amplitude` sink for streams, in the engine. Rows become events or user properties
  through the Batch Event Upload API, with the API key only; each event's `insert_id` comes
  from the stream's key, so a sync or a batch sent again adds nothing. The Amplitude data
  exporter template sends a block's output. See
  [Send data to Amplitude](/guides/amplitude/send).
- `mage examples amplitude-server` takes events and user properties as Amplitude does and
  shows each request it took.
- The editor lost an integration connector's settings template when its README was not
  named `README.md` (Airtable's is `Readme.md`) on case-sensitive file systems.
- Destinations show their documentation in the editor next to their settings, as sources
  do; they had a link to the upstream repository, missing for new destinations.

### Rust blocks

- `mage::redis` (feature `redis`) writes frames to Redis as one hash per row, replaced
  whole in transactions with an optional TTL, values as exact text, and reads them back by
  key with the types asked for. See [Rust blocks](/guides/blocks/rust-blocks#redis).
- `mage::duckdb` (feature `duckdb`) reads and writes DuckDB with DuckDB built into the
  block, frames moving through Parquet with their types; the same DuckDB version as the
  Python environment's, so both open the same files. See
  [Rust blocks](/guides/blocks/rust-blocks#duckdb).
- `mage::mongodb` (feature `mongodb`) reads collections into typed frames (structs, lists,
  exact decimals) and writes frames as documents, with atomic replaces that keep indexes
  and upserts by key. See [Rust blocks](/guides/blocks/rust-blocks#mongodb).
- `mage::mysql` (feature `mysql`) reads MySQL and MariaDB into typed columns (exact
  decimals, unsigned integers, TIMESTAMP in UTC) and writes frames with prepared
  multi-row inserts in one transaction. See
  [Rust blocks](/guides/blocks/rust-blocks#mysql).
- `mage::clickhouse` (feature `clickhouse`) reads and writes ClickHouse over HTTP with rows
  in Arrow, with the Python client's profile keys and table engine. Types Arrow cannot
  carry (UUID, IP addresses, enums, wide integers and decimals) read as exact text. See
  [Rust blocks](/guides/blocks/rust-blocks#clickhouse).
- `mage::storage` (feature `storage`) reads and writes Parquet and CSV on S3 and
  S3-compatible stores, Google Cloud Storage and Azure Blob Storage, with credentials
  from the block's io_config profile. Scans are lazy, so filters and column selections
  reach the files. See [Rust blocks](/guides/blocks/rust-blocks#object-storage).

### Stream services

- `MAGE_SERVICE_STATE_URL` keeps streams' keyed state and windows in an object store (S3
  and compatible, GCS, Azure, a shared folder), so a partition's state follows it when a
  rebalance moves it to another instance; it started empty there.

- Timers of keyed state fire on an idle stream: without `time`, a due timer fires within
  about a second while its partition receives nothing (each idle partition gets a timer
  batch, which the engine never acknowledges), so a device that goes silent is reported
  without another message; its state is saved so a restart does not fire it again. Timers
  fired only when a message arrived.

- While a source refused acknowledgements (a Kafka broker shutting down slowly), a stream
  read and wrote on, and a lost assignment then repeated everything since the last
  acknowledgement: 5,587 of 20,000 messages in one test. Batches written but not
  acknowledged now count against the in-flight limit (8 batches per partition), and the
  Kafka source reads at most 8 batches per partition past the offsets the broker confirmed
  committing; it took a commit handed to librdkafka as done before, and librdkafka reports
  an asynchronous commit's answer to no one unless asked on a queue. The same test now
  repeats 400 messages, from 2,115 in CI. Writes the broker took but answered too late are
  still written again (at least once).
- After a Kafka broker's controlled shutdown, librdkafka could hand a message over twice,
  and the stream wrote it twice. The source now skips an offset it already read under the
  same partition assignment, and logs it.

### Trino

- Trino SQL blocks run in [pipeline services](/production/pipeline-services), as in a
  Mage pipeline run.
- An empty upstream frame was skipped, and the SQL block read the rows of the table an
  earlier run left. It is now written as a table with no rows. BigQuery and Snowflake still
  skip it, and no longer fail on an empty Polars frame.
- Two Trino SQL blocks on the same profile copied the upstream block's table through pandas
  into a new table before each query; the query now reads the table itself.
- `unique_upstream_table_name` added its suffix to the tables of SQL upstream blocks too,
  which were never written under that name, and every run left its tables behind. Only the
  tables written for the run get the suffix, it now includes a random part (it was the time
  in seconds, which two runs started in the same second shared), and the tables are dropped
  when the block ends.

### Apache Pinot

- Loading from Pinot failed with a profile that left out `PINOT_PATH` or `PINOT_SCHEME` (most
  do), and outside a `with` block. Both work now.
- Columns take Pinot's types: pandas made a `LONG` column with nulls a float, which loses
  digits above 2^53; timestamps were text, `BIG_DECIMAL` quoted text and `BYTES` hex. They
  are nullable integers, UTC datetimes, exact decimals and bytes now.
- Queries run with `enableNullHandling`: a table that stores nulls returned
  `-9223372036854775808` and `'null'` instead.
- A query with `limit` anywhere in it, such as a `credit_limit` column, got no LIMIT, and
  Pinot's broker returned 10 rows.
- `PINOT_PASSWORD` in the verbose io_config format was never read.
- Integration tests run a pipeline against a Pinot server in CI. The Pinot client installs
  with `mage-ml[pinot]` (in `all`, as before).

### BigQuery

- A BigQuery SQL block read its SQL upstream block's table into pandas and wrote it back
  over the same table before each query, unless both profiles set the service account key
  and its file path, which profiles seldom do; the round trip could change column types.
  Blocks on the same profile, or on profiles of the same project and location, now read the
  upstream table as it is.

### SQL blocks

- A SQL block on DuckDB, Redshift, Db2, SQL Server, Snowflake or Druid read its SQL upstream
  block's table into pandas and wrote it back over the same table before each query when
  the profile left out an optional setting (`DUCKDB_SCHEMA`, `REDSHIFT_CLUSTER_ID`, a
  schema, a warehouse): the comparison of the two profiles needed every setting present. The
  round trip changed column types (a DuckDB `DECIMAL(10,2)` became `DOUBLE`), and on
  Redshift, whose blocks keep at most `limit_in_pipeline_run` rows, it could cut the table to
  those rows. One profile now always reads its own tables, and a setting unset in both
  profiles counts as the same.
- A Db2 SQL block whose schema was not the profile's wrote its upstream tables to its
  schema and its own table there, then read both from the profile's schema, and failed or
  read another table. Upstream tables now go to the profile's schema, named alone; an
  upstream Db2 SQL block's table is named with its schema; the block's own table is read
  back from its schema.
- An upstream SQL block on another database of the same kind (another PostgreSQL, Trino,
  Redshift, Snowflake, Db2 or BigQuery profile) is copied into the block's database with the
  block's schema, but `{{ df_1 }}` named it with the upstream's own database and schema, so
  the query read a table that was not there, or an old one. It now names the copy.
- SQL Server SQL blocks named their upstream tables and read their own table without a
  schema, which SQL Server reads from the login's default schema (usually `dbo`), not from
  `MSSQL_SCHEMA` or the block's schema, where they were written. A profile or block with
  another schema failed. They are now named with the schema they were written to.
- A block with its own schema named an upstream SQL table on the same database, which set
  no schema, as if it were in the block's schema; it is in the profile's default schema,
  and is now named there.

### Files

- The file browser lists one folder at a time and loads a folder when you open it, and the
  Files API scans in a worker thread instead of on the server's event loop: a large project
  no longer holds every request while its whole tree is read (from Mage 0.9.80, #6190).
  Folder paths stay under the project's path in a project reached through a symlink.

### Data contracts

- `mage contract-compat <project> <name> --base <revision>` compares a contract with its
  version at a git revision: each change, breaking when it weakens what readers rely on,
  and whether the version number fits (a breaking change needs a new major version). It
  exits with 1 otherwise, for CI.
- A contract on a dynamic block's children failed every child with "output_0 is dict": the
  check looked the child's output up by its uuid, while Mage stores it by the child's
  index. Each child is now checked with its own output.

### Command line runs

- `mage run` records its run when it ends: a pipeline run of the pipeline's "Command
  line" trigger, with its block runs (status, times, output digests) and its run record,
  so `mage run-diff` and `mage reproduce` work on command line runs. It is recorded with
  its final status, so a server's scheduler on the same database never runs it again.
  `--no-record` skips it.

### Logs

- A block run's log is rotated at 20 MB, and the logs page and API read only the newest
  segment: whatever a block printed before the last rotation was hidden (a block printing
  300,000 lines showed 57,408), and output past 220 MB was deleted. Logs now keep every
  segment; each log item carries its newest 5,000 lines with `first_line` and
  `total_lines`, the page shows the lines before them as a row that loads them, and search
  covers every segment. The page also stopped downloading every log whole every five
  seconds (22 MB each poll for that block).

### Scheduler

- A block run's worker that the scheduler gave up on (a reset, a timeout, a cancel or a
  manual retry, after which another worker claimed the block run) no longer writes the
  block's outputs over those of the newer attempt: each output write checks the attempt
  first, and the superseded worker stops without retrying or running failure callbacks.
- The per-run scheduler lock in Redis is renewed while a tick runs. It expired after 60
  seconds, so a longer tick let a second replica act on the same pipeline run.
- A scheduler pass read each pipeline's files about five times and the project's
  metadata.yaml four times for each running pipeline run; it now reads them once per pass.
  With 50 runs in flight a pass took 0.18 seconds instead of 0.22.
- Where the engine is installed (`uv pip install "mage-ml[services]"`, `mageml-engine`
  0.2.0, `mage-service jobs`), the scheduler's jobs run in its warm Python workers instead
  of a new process per block or stage; `MAGE_JOB_ENGINE=off` keeps a process per job. A job starts without starting Python or importing MageML: a fused run of a
  three-block pipeline took 0.12 seconds instead of 1.0, the same run block by block 0.3
  instead of 2.4, and the 1 million row pipelines of the benchmark (pandas, Polars, R,
  Rust) a third of their time. Runs keep everything they record (block runs, logs, outputs,
  run records, tests, retries); a worker drops the project's modules after each job and is
  replaced when a job leaves threads or memory behind. Without the engine, jobs run in
  processes as before. The Docker image includes the engine. See
  [run engine](/development/run-engine).
- Runs spend less time collecting garbage. A stage collects garbage after each block to free
  its inputs, and each collection also scanned all of MageML: 33 ms per block in a warm
  worker. Job workers and `mage run` now freeze what they imported before the first block
  (`gc.freeze`): a fused three-block run on the run engine went from 0.25 to 0.12 seconds,
  and `mage run` of the same pipeline from 0.95 to 0.77.
- A run read the project's `metadata.yaml` as a Jinja template about a dozen times and
  compiled it each time, about a sixth of a short run on the run engine. Templates are now
  compiled once per text and still rendered on each read, so environment variables are
  current.

## MageML 0.2.0 (2026-10-19)

Changes since 0.1.1. The main addition is stream services: streaming pipelines exported as
services that run in the Rust engine, with Python, Rust or R blocks
([Stream services](/production/stream-services)).

### Behavior changes to check before upgrading

- **Stream runs from the editor and `mage service run` no longer move production's
  position.** Kafka reads with `<group>-dev-<user>`, PostgreSQL change capture with
  `<slot>_dev_<user>`, NATS with `<name>-dev-<user>`; the editor asks before a run writes to
  real sinks. Triggers and deployed services are unchanged.
- **Services live in `services/<name>/service.yaml`.** `pipeline_services.yaml` is still
  read; a saved service moves to its folder, and `mage service migrate` moves them all. A
  build writes `services/<name>/service.lock`, which pins the manifest, files,
  requirements, model versions and engine.
- **Integers too large for 64 bits are refused** in run variables and manifest values: the
  run API answers 400 and the exporter stops, naming the value. They lost their last digits
  without an error.
- **Service blocks start from an empty environment.** The service's API tokens, secret
  references and IBM Cloud key no longer reach user code; a block that read one of them
  must get it as a pipeline variable or secret. Requests come on descriptor 4 and stdin is
  `/dev/null`.
- **No service token is printed.** On 127.0.0.1 a made token goes to a private file;
  elsewhere the service needs `MAGE_SERVICE_TOKEN`.
- **The Elasticsearch sink writes each message as the document**, with `_id` as the
  document id. It wrapped messages as `{"_doc": message, "id": ...}` and never set the id;
  `_source: _doc` keeps the old shape for an existing index.
- **Pipeline `metadata.yaml` no longer stores block statuses or `variables_dir`**; statuses
  are kept beside the pipeline's outputs on each machine.
- **A block downstream of several children of one dynamic block pairs their items**: with
  `B` and `C` both downstream of dynamic `A`, `D` runs once per item with `B:i` and `C:i`. It
  ran once per combination, n * n times (upstream #5980). Dynamic upstream blocks from
  different dynamic blocks still make every combination.
- **A callback block attached to no block is a pipeline callback**: it runs once when a run
  completes or fails. Such blocks ran nothing before.
- **SQL loaders mask string literals in the queries they log** (`'…'`), so values written in
  a query (emails, names, tokens) stay out of run logs; `MAGE_LOG_QUERY_VALUES=on` shows them.
- **Kafka `offset` in services** applies while the consumer group has committed nothing,
  then the committed position (MageML seeks at every start).
- **`mage service deploy` runs the service tests first** (each stream sample through the
  blocks a sink follows) and stops when one fails; `--skip-tests "<reason>"` deploys anyway
  and records the reason on the deployment.

### Stream services

- Sources: Kafka, Azure Event Hubs (Kafka endpoint), IBM Event Streams credentials, webhooks
  (answered once the sinks confirm, `Idempotency-Key`), RabbitMQ, NATS JetStream, IBM MQ,
  ActiveMQ, Amazon SQS, Google Cloud Pub/Sub, MongoDB change streams, and PostgreSQL changes
  by logical replication.
- Sinks: Kafka, NATS JetStream, RabbitMQ, IBM MQ, ActiveMQ, Google Cloud Pub/Sub, MongoDB,
  PostgreSQL (COPY, upserts), ClickHouse (deduplicated inserts), Elasticsearch and OpenSearch
  (bulk API, `_id` replaces documents, SigV4 for AWS), InfluxDB (line protocol), object storage (S3, GCS,
  Azure Blob, disk; Parquet or JSON lines), HTTP and Feast.
- At least once everywhere: a source's position moves only after every sink took the batch.
  Dead letters take the messages a block fails on, found by splitting the batch.
- Message formats: JSON values kept exact, Kafka `RAW_VALUE` as bytes, Avro through a schema
  registry, `include_metadata`, and MageML's message shapes for each source.
- Blocks: Python, Rust (a resident program) and R (a resident R session), mixed in one
  chain; a Python block annotated `pl.DataFrame` gets each batch as a table.
- Throughput on a laptop, Kafka to Kafka through one block: a Rust block about a million
  messages a second, a Python block 586,000, a Polars DataFrame block 651,000.
- Stream images hold only what their blocks import (a Kafka stream image: 485 MB to 185 MB);
  logs rotate by size; `mage-console` shows each stream's state, lag and rates, and pauses
  it; the Kubernetes deployment carries Prometheus scrape annotations.

### Stream development in the editor

- Stream examples: `mage examples stream orders|iot|payments|clickstream|cdc|webhooks|multilang` writes a runnable stream with a
  sample, and `mage examples generate` sends synthetic messages to its source.
- The Compile panel of a streaming pipeline shows how it runs on the engine (runs of one
  language, boundaries, sinks, batches, dead letters) and the problems that would stop it.
- The **Dead letters** tab reads a Kafka or NATS JetStream dead-letter sink with each
  message's error, opens the messages as a sample to reproduce the failure, and replays them
  to the source's topic or subject once fixed, after its name is typed.
- New streaming pipelines can start from a template per source (Kafka, RabbitMQ, NATS,
  webhook, PostgreSQL changes) with a transformer, a printing sink and a sample.
- While a stream runs on the local engine, the dependency graph shows each block's numbers.
- The Run tab's tap shows the last messages at the source or at any block of a running
  stream (development runs only: `MAGE_SERVICE_TAP=on`, `GET /v1/streams/<pipeline>/tap`).
- A stream service's `/v1/streams/<pipeline>` reports each block's messages in and out,
  batches, errors and median and 95th percentile time per batch; the Run tab shows them.
- The **Run** tab starts a streaming pipeline on the local engine with development positions
  and the sinks it writes named first; it shows state, rates, lag, totals and the engine's
  log, and pauses, resumes and stops the stream.
- Samples can be captured from NATS JetStream sources too, with an ephemeral consumer that
  acknowledges nothing.
- Captured samples redact secret fields: names such as `password`, `access_token` or
  `card_number`, and the fields a source lists in `secret_fields`.
- Run on sample works for Rust and R transformers too, and shows what the block changed:
  fields added, removed and changed, with how many messages each.
- Check connection on RabbitMQ and NATS JetStream sources reports the queue's or stream's
  messages and consumers, and where the NATS durable consumer stands.
- Check connection on a Kafka source reports partitions, retained messages, retention and the
  consumer group's lag, or what a group with no committed offsets would read first.
- A Samples tab captures the newest or first messages of a Kafka source without a consumer
  group (no position moves), or takes pasted ones, and Cmd+Enter runs a stream transformer and the blocks before it on a sample, showing input
  and output side by side, each block's time and output. Rust stream blocks run the same
  way, and in Execute pipeline.
- Tutorials: [Kafka to PostgreSQL](/guides/streaming/tutorials/kafka-to-postgres) and
  [PostgreSQL changes to Kafka](/guides/streaming/tutorials/postgres-changes-to-kafka), from
  the first sample to a service.
- The playground has three stream pipelines (`orders_stream`, `clickstream_stream`,
  `cdc_stream`): `make playground-streams` starts Kafka, builds the stream engine and sends
  synthetic traffic, so the Samples, Run and Dead letters tabs work on live data.

### Services

- `mage service deploy`, `status`, `diff` and `rollback` for IBM Cloud Code Engine through
  its API: content-named Secrets, a wait for the new revision with the app patched back on
  failure, and rollback from the previous deployment the app records.
- `mage service deploy`, `status`, `diff` and `rollback` for Kubernetes targets: images
  pushed by lock digest, Secrets named by content so a rollout undo restores the variables,
  rollout waits with automatic undo, and status from the pod template's annotations.
- `mage service deploy`, `status`, `diff` and `rollback` for Docker targets: labeled
  containers, health waits with automatic rollback, drift from the repository, and the
  previous deployment kept for rollback. A deploy with uncommitted changes to the service's
  inputs stops unless `--allow-uncommitted "<reason>"` records why.
- `mage service deploy --from staging` promotes the image another environment runs, without
  building; `mage service ci --promote prod=staging` does it in CI.
- `service.lock` records the columns each data contract of a service declares; a rebuild
  that would break their readers stops unless `--allow-breaking "<reason>"` records why.
- `mage service test` runs each stream sample of a service through the blocks a sink
  follows, as Run on sample does; `deploy` runs it first, and `check --tests` (in the
  pull request check of `mage service ci`) too.
- `mage service ci` writes a GitHub Actions workflow: pull requests check the services they
  change and their locks; rules deploy each environment on a branch or tag, building nothing
  when the deployment already runs the lock (`mage service deploy --if-changed`).
- A deploy keeps the running deployment's API token, so deploys from CI, which has no
  token file, no longer replace it.
- `mage service run --reload` starts the service again when a file it reads changes.
- `mage service call` runs a service's pipeline and prints each block's status and the result.
- `mage service runs` and `mage service logs` list a service's runs and print a run's log
  or the engine's own log, for a local run or a deployment.
- `mage service check --affected` checks the services that the changes since a Git ref touch
  (their pipelines, imported code, stream settings and `io_config.yaml`), for CI.
- `mage service run` runs a service on this machine's engine without Docker, with the
  environment's variables and `.env.<env>` secrets, a private API token and state kept across
  restarts. The engine ships as the `mageml-engine` platform wheel.
- `mage service new, list, check, build, export, migrate`; the pipeline settings page lists
  the services that run the pipeline.
- Secrets at start-up from AWS Secrets Manager and Parameter Store, Azure Key Vault, Google
  Secret Manager and IBM Cloud Secrets Manager; `aws_secret_var`, `azure_secret_var`,
  `gcp_secret_var` and `ibm_secret_var` in `io_config.yaml` export as those sources.

### IBM Cloud

- IBM Cloud Object Storage (IAM tokens or HMAC keys), MLflow artifacts on COS (`cos://`),
  and the standalone `mlflow-ibm-cos` package for MLflow servers.
- IBM Db2: io class, templates and SQL blocks (the `db2` extra), values exact.
- IBM MQ sources and sinks in streams; IBM Event Streams from its service credentials.

### Blocks

- `exclusive: true` in a block's configuration runs its stage alone in `mage run`, for blocks
  that change process-wide settings such as environment variables.
- Pipeline callbacks: a callback block attached to no block runs once when a run completes or
  fails, with its status and failed blocks (upstream #5438). `@callback('success', 'failure')`
  runs for both statuses; it ran for the first only, and stacked `@callback` decorators work.
- A block that returns a matplotlib figure, a PIL image or PNG or JPEG bytes shows the image
  in the editor (upstream #6073).
- A block can be disabled in its settings (`configuration.disabled`): runs skip it and its
  downstream blocks, as a false condition does (upstream #5470).
- R blocks read MageML secrets with `get_secret_value("name")`; only the secrets the code
  names are passed to R (upstream #4265).
- Block functions can be `async def`; they ran nothing and returned the coroutine
  (upstream #5164).

### Triggers

- The pipeline runs page deletes the selected runs that are not waiting or running
  (upstream #4516).
- The triggers page searches triggers by name or pipeline (upstream #5697).
- The pipeline runs page filters runs by time range (last hour, 24 hours, 7 or 30 days)
  (upstream #6062). `start_timestamp` and `end_timestamp` in the API are read as UTC; they
  were read as the server's local time.
- Cancelling a pipeline run cancels the runs its blocks started with `trigger_pipeline` that
  are still waiting or running; they ran on (upstream #5641).
- API triggers honor **Skip run if previous run still in progress**: a call while a run is
  queued or running answers with a cancelled run (upstream PR 5961).

### Observability

- `/metrics` (with `ENABLE_PROMETHEUS`) exposes pipeline and block runs by status, the last
  run's duration and the time of the last success, read from the database at each scrape
  (upstream #5196).

### Pipeline logs

- `logging_config.loggers` sends libraries' log records, such as urllib3 at DEBUG, to the log
  of the block that logs them (upstream #5766).
- A search box on the logs page, and `text` in the logs API, return only the log lines that
  contain the text, over up to 200 log files (upstream #6105).

### Security

- `column-atlas-native` 0.1.2 and the stream engine are built with rustls 0.23.46; 0.23.45
  had four advisories (RUSTSEC-2026-0346 to 0349). CI audits every Rust lock file with
  cargo-audit.

### Fixes

- Kafka streams: after a graceful restart of a one-broker cluster with a slow shutdown, a
  stream stood still for minutes or did not go on at all: the broker answered metadata
  with no brokers, librdkafka forgot the broker, and it does not bootstrap again without
  one. The source and the sink connect to `bootstrap_server` again after 30 seconds
  without an answer.
- The overview's run counts and charts refresh every minute, as its failed-run lists do;
  they changed only after a browser refresh or a change of period tab.
- `mage examples stream <name> <project>` failed, or wrote the block code into the
  current folder's project, for a project other than the current folder.
- A development run's files under `.mage/dev/` were not kept out of Git; the run adds the
  line to the project's `.gitignore`, as the service commands do.
- Kafka streams: a position committed while the broker was down was lost without a word,
  and a partition whose last batch it was kept its old committed offset while the stream
  ran (lag stayed up; a crash read the batch again). The engine commits the positions
  again every 5 seconds.
- Kafka streams: giving up partitions made a commit that librdkafka waits on without end,
  even for partitions the group had already taken away, so a coordinator that did not
  answer held the stream. Lost partitions are now given up at once, and a commit before
  giving partitions up, or at the stop, waits 10 seconds at most.
- Kafka streams: a partition paused when the group took it away came back paused and was
  never read again.
- Streams stood still after a broker outage long enough for the sink's writes to fail
  after the partitions went to another owner: the writer waited for a retry that never
  comes. Writes of dropped batches are now skipped.
- Stream errors (a source reconnecting, a block failing, a commit failing) go to the log,
  once and every 30 seconds while they repeat; only the status had them.
- Kafka streams: a paused partition's messages held back the other partitions' messages
  read after them.
- Kafka sources write librdkafka's warnings and errors to the service log; they went
  nowhere. `librdkafka: {debug: ...}` adds its debug lines.
- Restarted streams: sinks named objects and deduplication keys by position, and only
  Kafka keeps positions across a restart, so the object storage sink overwrote the last
  run's objects, and ClickHouse tokens or NATS message ids could drop new messages. Sinks
  now name the stream's run unless the source's positions survive restarts.
- Kafka backpressure stalled streams (48,000 to 412,000 messages a second after the fix);
  partitions are handed over only after their batches finish.
- The kernel restart, switch and interrupt no longer block the server: they run off its
  event loop with a time limit, and a replaced kernel client is closed.
- The first export on a fresh server is fast (secret clients made on first use).
- A page opened at `localhost` on a port other than 6789 talks to its own server. It sent
  every call to port 6789, so with two servers it edited the other project.
- Two sinks of one stream writing to the same place (a NATS stream, a ClickHouse table, a
  queue, a bucket) after different blocks made the same deduplication keys or object names,
  and the second sink's messages were dropped; each sink keys its messages by its own name.
- A NATS stream exports as a service with `connector_type: nats`, the name Mage runs; only
  `nats_js` was accepted.
- Exported services no longer require packages that a `.pth` file loads when Python starts
  (such as `ibm-db`, which has no Linux arm64 wheel and broke image builds there).
- `mage service check --affected` finds a new service whose folder is not yet in Git.
- Deploy API tokens in `.mage/deploy/` are kept out of Git.
- `mage service run` checks the box with the engine before serving, so a stale engine says
  to update itself, and in a source checkout it uses the newer of cargo's builds. It names a
  port in use before building anything.
- Building a service box takes half a second instead of 18 in a source checkout: copying
  MageML's Python no longer walks the Rust build folder and the frontend.
- SIGTERM or SIGHUP to `mage service run` stops the engine; it was left serving, holding the
  port and the run history.
- Object columns with missing values keep their values between blocks: ints came back as
  floats (integers past 2**53 lost digits, also in Rust blocks reading the file), and None
  as NaN or NaT, in a column of another dtype (upstream #5913).
- `FileIO.load(file_directories=...)` reads each file in its own format (it used the first
  file's), in name order, skips hidden and `_` files such as `_SUCCESS`, and concatenates
  Polars frames with Polars (upstream #6160).
- A dynamic block that returns no items creates no children. The scheduler waited 2 minutes
  for items, then ran one child without input, which failed the run (upstream #6045).
- API triggers accept a JSON list or scalar body, as webhooks such as HubSpot's send, as
  `kwargs['body']`; it failed with a 500 (upstream #5414). A body that is not JSON gets a 400
  with the reason, refused API requests no longer return the server's traceback, and the
  trigger token is compared in constant time.
- Single sign-on (OIDC, Active Directory, Google, GitHub Enterprise, GitLab, Bitbucket) and
  the update check use `HTTP_PROXY`, `HTTPS_PROXY` and `NO_PROXY`, and give up after 30
  seconds instead of 5 minutes (upstream #5748).
- The example pipeline writes `titanic_clean.csv` into the project instead of the folder the
  server started in (upstream #6137).
- Monitor statistics count only the project's runs (projects sharing a database saw each
  other's), block runs filtered by trigger are counted once instead of once per pipeline
  run, a block's runs in one pipeline are summed instead of showing 1, and the timing prints
  in the server log are gone (upstream #6036).
- A block output holding an object of the user's own class shows as the object's text; it
  raised "Circular reference detected" (upstream #5850). Storage still refuses values it
  cannot encode.
- MySQL and Snowflake SQL blocks with query preprocessing off run every statement of the
  block and return the last one's rows. MySQL failed with "Commands out of sync" and
  Snowflake with "Actual statement count did not match" (upstream #5695, #5696).
- An active schedule trigger saved with an empty cron stopped every scheduler pass, so no
  other trigger ran (upstream #5769). An empty cron is now no schedule, and a trigger that
  fails to schedule is logged while the others run.
- Callback blocks can be renamed in the editor; the new name was dropped (upstream #6110).
- A running block no longer holds a database transaction open: reads before the block
  left one open for the whole run, on PostgreSQL an idle-in-transaction connection holding
  locks (upstream #6030, #5408, #4167).
- With Redis, the job keys of a replica killed while jobs ran are deleted by the other
  schedulers within 5 minutes; they stayed in Redis for good (upstream #6102).
- Block timeouts apply to pipelines that run in one process: the block past its timeout
  fails and the run's process is stopped. They applied only to block-by-block runs
  (upstream #5133).
- ECS executor: a task that outlives the wait timeout is stopped instead of running on
  unseen (a retry ran the block twice), and a container that never started or a task ECS
  did not place reports ECS's reason (upstream #4655).
- Kubernetes executor: a block whose pod failed and was retried within the Job's
  `backoffLimit` no longer fails at the first failed pod, and a failed Job says why its pods
  stopped, such as `OOMKilled (exit code 137)` (upstream #6177, #6086).
- The InfluxDB stream sink writes each batch before the source acknowledges it: it batched
  in the background, so acknowledged messages could be lost and rejected writes were only
  logged. Messages without a time no longer overwrite each other, and the documented
  `metadata['time']` is read (only `timestamp` was).
- The server answers 5 seconds sooner after starting: it waited a fixed 5 seconds on its
  event loop for the scheduler process to make the database tables. It now migrates the
  database itself before starting the scheduler (0.01 s when already up to date).

## MageML 0.1.1 (2026-10-13)

A security release; the GitHub release text is in `releases/v0.1.1.md`.

### Security

- `/api/browser_items` read, wrote, moved and deleted any path the server could reach, for
  viewers too (reads) and editors (writes). Every path, move and rename targets included,
  must now be in the project, with symlinks resolved.
- `ensure_file_is_in_project` no longer skips the check when the project platform is on.
- The Kubernetes client's response logger stays at INFO, and `ApiException` prints its
  status, reason and the paths of rejected fields, never headers, bodies or values.
- An existing Git SSH private key is set to mode 600, and `add_host_to_known_hosts` returns
  False and adds nothing when `ssh-keyscan` fails.

### Fixes

- The play and pause button on the Pipelines page sends only the status; it wrote the
  defaults of block fusion, retries, environment, concurrency and other settings.
- The scheduler resets a crashed block run only while it still has the status it read; a
  block completed in between ran a second time.
- File browser renames: two debugging `raise` statements failed them, a rename by name
  moved the file into the working folder, and a file's saved versions now follow it.
- Integration CI groups start the services their tests use (Redis for the soak tests;
  MySQL, MinIO and the HTTP API for the R templates).

## MageML 0.1.0 (2026-10-13)

The first release under MageML's own versions, which start at 0.1.0. Earlier builds of this
fork were versioned after Mage (`0.9.79+ml.1` to `0.9.79+ml.4`); MageML is based on Mage
0.9.79. Changes since `0.9.79+ml.4`. MageML runs on Python 3.12 only (3.11 is no longer
supported; support for 3.14 is planned) with pandas 3.0, Polars 2.0,
pyarrow 26 and NumPy 2. Most changes fix values that Mage changed or lost without an
error; the per-service findings are in `docs/development/*-integration.md` and
`postgres-data-integrity.md`.

### Behavior changes to check before upgrading

Each item says what changed, which pipelines it affects, and what to do.

#### SQL blocks

- **Raw SQL statements are split by a lexer.** Semicolons inside dollar-quoted bodies
  (`DO $$ ... $$`, function definitions), `E''` strings, quoted names and comments no
  longer split a statement; such scripts failed with a syntax error.
- **Raw SQL that creates or fills a table passes all its rows downstream**, within
  `limit_in_pipeline_run`. It passed 1000 rows, so a downstream Python block silently
  worked on part of the table.
- **An empty upstream frame becomes an empty table.** It was skipped, and the SQL block
  read the rows an earlier run had left in the table.
- **Upstream frames keep their column names** in the tables SQL blocks read. They were
  cleaned (`MixedCase` became `mixedcase`, `with space` became `with_space`).
- **Append writes PostgreSQL columns by name.** `INSERT INTO table <query>` matched
  columns by position, so a query with another column order wrote values into the wrong
  columns. Values are cast to the column types (uuid and enum values read as text no
  longer fail).
- **PostgreSQL table names that need quotes work**, such as `with space`, and replacing a
  table configured as `MyTable` finds `mytable`.
- New `exact_numbers` setting for PostgreSQL SQL blocks (`numeric` values as `Decimal`)
  and DuckDB SQL blocks (exact decimals in pyarrow-backed columns).
- **Raw SQL recognizes `CREATE OR REPLACE TABLE`, `CREATE TEMP TABLE` and `CREATE TABLE
  ... AS` without parentheses** as creating a table, and passes that table on; it passed
  the statement's status.
- **MySQL and ClickHouse appends write columns by name** too, and an empty ClickHouse
  result keeps its columns (clickhouse-connect returned none).
- **DuckDB appends write columns by name** (`INSERT ... BY NAME`), and a DuckDB SQL block
  closes its connection when it fails, which kept the database file from other
  connections of the process.

#### Block outputs

- **Block runs have attempts.** Each claim of a block run by a worker increments
  `block_run.attempt` (a database migration adds the column), and the worker's COMPLETED
  and FAILED writes apply only while the block run is RUNNING in its attempt. A worker
  the scheduler gave up on (crash reset, timeout, cancel, retry) no longer overwrites the
  newer state; its result is discarded with a warning. Retrying blocks stops their
  running jobs first. See `docs/development/durable-execution.md`.
- **Scheduler restarts are not block crashes.** A block run interrupted when the
  scheduler running it stopped runs again and counts as an interruption
  (`MAGE_BLOCK_RUN_MAX_INTERRUPTIONS`, default 10). It counted as a crash, so three
  deploys during a long block failed it as running out of memory.
- **Set, frozenset and tuple columns keep their type.** A pandas output with such a
  column came back with numpy arrays in it; the values are now stored as tagged JSON and
  read back as sets, frozensets and tuples. The MySQL exporter writes sets as sorted JSON
  arrays, as it writes lists.
- **A missing upstream output raises.** When an upstream block's output file or
  directory is missing, the next block fails with `Failed to read ...`. It used to
  receive `{}` and run on it. Pipelines that relied on running after a deleted or
  partial output now fail at that block.
- **Outputs are written atomically.** On local storage, a block output is written to a
  hidden staging directory (`.output_0.<id>.staging`) and swapped in when complete. A
  killed process can leave such a directory behind; it is ignored and safe to delete.
  Two processes writing the same output no longer fail with `Directory not empty`; the
  last writer wins.
- **LazyFrame outputs are data.** A block that returns a Polars LazyFrame has the result
  streamed to Parquet; the next block receives `pl.scan_parquet` of it, on local storage
  and on S3. The query plan used to be pickled and run again by the next block, against
  whatever its sources held then.
- **The notebook preview of a Polars output holds a sample.** Every row was converted to
  JSON for it. A Duration column failed the preview, and so did bytes that are not UTF-8,
  in Polars and pandas outputs; durations show as ISO 8601 and bytes as hex.
- **Sparse matrices inside list and dict outputs read back.** They were stored as a dense
  table, and reading the output failed with `scipy.sparse does not support dtype
  object`. They are stored as npz; outputs written the old way read as before.
- **GeoDataFrames pass to the next block as GeoDataFrames.** Type inference took them for
  pandas frames, so they were stored as plain Parquet and came back without their
  geometry type and coordinate reference system. They are stored as GeoParquet, on local,
  S3 and GCS storage; the old shapefile writer, which cut column names to 10 characters,
  is gone. The notebook shows them as tables with WKT geometry; the output failed.
- **NumPy arrays and lists of objects pass to the next block.** They were stored as their
  description, and the next block received a dict such as `{'module': 'numpy', 'name':
  'ndarray', ...}`. They are pickled; generators and objects that cannot be pickled are
  stored as their description, with a warning.
- **A block's outputs reach the next block in order.** They were read in text order, so
  a block that returned 11 or more outputs passed `output_10` before `output_2`.
- **Pipelines that run in one process store the error of a failed block.** The error was
  left out because the exception is not JSON, so the run page and failure notifications
  had none.
- **`cache_block_output_in_memory` drops each output once its downstream blocks ran.**
  Every output stayed in memory until the run ended.
- **Outputs that are not stored leave no files.** With `cache_block_output_in_memory`,
  each block still wrote shape files into an `output_0` with no data.
- **Blocks without tests no longer read their output back** after writing it. The whole
  output was loaded again for tests that did not exist.
- **With `cache_block_output_in_memory`, an upstream output that is not in the cache is
  read from storage.** In a resumed run, the blocks that completed before were missing
  from the cache, and their downstream blocks received no input instead of an error.
- **Block tests run on the output with `cache_block_output_in_memory`.** They received the
  result dict's key, `'output'`, and every block with a `@test` function failed.
- The async write of list and dict outputs that hold objects, such as frames or models,
  raised `AttributeError`: it called a misspelled method.
- **pandas and Polars dtypes are kept** across blocks: nullable integers, categoricals,
  non-string column labels, MultiIndex columns, decimals, UUIDs, bytes and values inside
  dicts and lists. Outputs written by earlier versions read as before.

#### File exports (local, S3, GCS, Azure)

- **pandas CSV and Excel exports leave out the default index.** The default range index
  used to be written and came back as a column named `Unnamed: 0`. A named or other
  index is still written. Readers that expected the extra first column need updating.
- **Parquet exports of pandas frames:** frames with a nanosecond column are written in
  microseconds, and a value with nanoseconds raises `would lose data`. Pass
  `coerce_timestamps=None` to write nanoseconds. Other frames keep their timestamp units;
  the exporter used to coerce every frame to milliseconds.
- **JSON exports of pandas frames** write ISO dates with microseconds.

#### Data integration connectors

- **The API source reads `.xlsx` files again**: `openpyxl`, which it came with through a
  removed package, is declared by mage-integrations.
- **Records carry Python values.** Sources that read files (S3, GCS, Azure) and the API
  source read through Polars into pyarrow-backed pandas. Records hold Python `datetime`,
  `date` and `Decimal` values where they held pandas `Timestamp`, integers stay integers,
  and NaN becomes `None`.
- **Discovery types change:** integer columns with nulls are `integer` (they were
  `number`), and lists and structs are `array` and `object` (they were `string`).
  Re-run discovery to pick up the types; existing catalogs keep working.
- **S3 and GCS destinations name batch files** `YYYYMMDD-HHMMSS-ffffff-<id>.<ext>`.
  Names had one-second resolution, and batches written within the same second replaced
  each other. Consumers that parse the file name need the new pattern. CSV files hold
  nested values as JSON.
- **Delta Lake destinations work again.** They failed to import with deltalake 0.20.
  Column types come from the stream schema; arrays and objects are JSON text. In overwrite
  mode the first write of a sync replaces the table and later batches append; a
  partitioned table replaces only the partitions it writes. Tables written before keep
  their old column types; the first write merges new columns.
- **Singer destinations validate records against the whole schema:** a column missing
  from the schema raises a validation error.
- **Sources read the command line only when run as programs**, through `main()`. A source
  built in code read the arguments of the program that built it.

#### Databases

- **PostgreSQL profiles without `POSTGRES_SCHEMA` use the connection's current schema.**
  A SQL block reading `{{ df_1 }}` with such a profile failed from its second run on: the
  upstream table was not found to replace, then not found by its name.
- **MySQL new tables** get `DOUBLE`, sized `DECIMAL`, `BOOLEAN`, `DATETIME(6)`,
  `LONGTEXT`, `LONGBLOB`, `JSON` and `TIME(6)`. Floats used to be `DECIMAL(10,0)`, which
  rounded them to integers. Zoned timestamps are stored in UTC. Text values keep
  surrounding double quotes, which were removed. Table and column names are quoted.
  Tables created before keep their types.
- **PostgreSQL new tables** follow the frame's dtypes (interval, bytea, jsonb, numeric,
  arrays, integer widths). An unknown `unique_conflict_method` raises; it was treated as
  IGNORE. With UPDATE, duplicate keys in one export raise before anything is written.
- **DuckDB exports** create tables from the frame's types, insert by column name, and run
  in one transaction. With UPDATE, duplicate keys raise; DuckDB kept one silently.
- **Loads commit the transaction they start** (PostgreSQL, MySQL), so a client no longer
  blocks other sessions' `ALTER` or `DROP`, and a second load sees newly committed rows.
- **Existing tables match columns by name:** Mage's prefixed name for reserved words
  (`_name`), the plain name, or the cleaned name. Appends to tables created outside Mage
  used to fail.
- **Column names that clean to the same name** (`Total Sales`, `total_sales`) raise
  `ValueError`. One column used to overwrite the other.
- **Missing durations (NaT) are NULL** in every SQL client; they were written as
  `-9223372036854775808`.
- **Polars frames keep integers with nulls, dates and 128-bit integers** when exported
  through the pandas-based SQL clients (MSSQL, Trino, Redshift, BigQuery and others).

#### ClickHouse

- **Tables Mage creates use MergeTree.** They used the Memory engine, which keeps data in
  RAM only, so a restart of ClickHouse emptied every exported table and every SQL block's
  table. Tables created before keep their engine.
- **Column types hold the values.** Nullable Int64, int32 and uint64 columns became
  String, and uint64 values failed to insert; dates, decimals and UUIDs failed; datetimes
  became DateTime64(3), which dropped their microseconds. Columns get their integer width,
  Date32, Decimal(P, S), UUID, DateTime64 at the column's precision, in UTC for zoned
  columns, and Int128 for wider Python integers. Durations are stored in microseconds, and
  lists and dicts as JSON text.
- Column and table names are quoted, so names with spaces or keywords work.
- **The ClickHouse destination of mage_integrations writes data.** It failed on its first
  SCHEMA message: SQLAlchemy 2 removed `MetaData(bind=...)`. Its column types made
  integers Int32, which wrapped 2**53 + 1 around to 1, numbers Float32 and date-times
  DateTime without microseconds, and no column was Nullable, so NULL became 0, `''`,
  false or 1970-01-01. Columns are Int64, Float64, Bool, DateTime64(6, 'UTC'), Date32 or
  String, Nullable unless the schema rules out null, and date-times keep microseconds. A
  second sync into a table failed on its date-time columns.

#### Kafka

- **The Kafka source and sink work with Kafka 4.** `api_version` defaulted to 0.10.2, so
  every request timed out against Kafka 4, which removed the protocol versions older
  than 2.1. It defaults to the broker's version; a set `api_version` is kept.
- **The sink waits until Kafka has the messages.** `batch_write` returned with messages
  in the producer's buffer, and the source then committed their offsets, so a crash lost
  them; failed sends, such as a message over the size limit, went unnoticed. It flushes
  and raises for a failed send. Dates and decimals in messages are written as JSON.
- **The source commits offsets in single-message mode.** It never did, so a consumer
  group that restarted skipped or read again what came while it was down.

#### Streaming pipelines

- **Messages are copied only for blocks that share them.** Every transformer and sink got
  a deep copy of each batch, which cost about 4 ms per 1000 messages per block, more
  than most transformers. When a block has several downstream blocks, all but the last
  get a copy; the last one, and the only one in a chain, gets the messages in a list of
  its own. A block that changes its messages in place still changes no other block's.
- **Execute pipeline works on macOS.** The notebook runs a pipeline in a process started
  with spawn, macOS's default. That process imported the scheduler, which started a
  multiprocessing Manager while the process was starting, and it died. The scheduler
  creates its job manager on first use. This affected every pipeline type, and would
  affect Linux from Python 3.14, which no longer forks by default.
- **Streaming source and sink blocks check their connection when run alone.** Their YAML
  ran as Python and failed with a NameError; the notebook hid the Run button. The block
  renders its config, connects, and closes; the button reads "Check connection".
- **Database sinks keep integers.** The Postgres sink and the generic sink (MySQL,
  ClickHouse, DuckDB, MSSQL, BigQuery) made an integer field with a missing value
  float64, so 2**53 + 1 became 9007199254740992.0. The Postgres sink also wrote messages
  with the `{"data", "metadata"}` format as two columns.
- **ClickHouse exports write any value into a String column as text.** A column created
  from a first batch whose values were all missing is String, and later integers failed
  to insert.
- **The Kafka templates no longer set `api_version: 0.10.2`**, which fails against Kafka 4.
- **The RabbitMQ source acks messages.** It never acked them unless the transformer did,
  so a restarted pipeline read every message again. A message is acked when the
  transformer returns, unless the transformer acked, nacked or rejected it with
  `kwargs['channel']`; a failed transformer leaves it in the queue. Also:
  - `prefetch_count` (default 100): the broker sent the whole queue, which the source
    held in memory.
  - `batch_size` and `batch_timeout`: the transformer gets lists of messages, so sinks
    write in batches. The default is one message, as before.
  - Inactivity timeouts no longer reach the transformer as messages of None values.
  - The template set the consume options outside `consume_config`, where they were
    ignored.
- **The RabbitMQ sink waits for the broker's confirms**, so a message no queue takes
  raises; it was lost. Messages are persistent and JSON-encode dates, decimals and UUIDs,
  which failed.
- **RabbitMQ credentials are quoted and not printed.** A password with `@`, `/` or `:`
  failed to connect, and the source and sink printed the URL with the password.
- `encode_complex` writes UUIDs, bytes and `datetime.timedelta`, which simplejson
  reported as circular references; this affected the Kafka sink too.
- **The NATS JetStream source acks after the transformer.** It acked each message before
  the transformer ran, so a failed transformer lost its batch. A failed transformer's
  messages are nacked and delivered again. A message that is not JSON reaches the
  transformer as text; it failed every fetch and came back each time. The push consumer
  no longer stops the first time no message arrives within the timeout. A failed
  connection raises; it was printed and the source failed later with an AttributeError.
  The pull consumer connected twice. New setting: `ack_wait`.
- **A NATS JetStream sink**, which waits for JetStream to store each message.
- **A PostgreSQL streaming source** (`connector_type: postgres`), which reads the changes
  of tables with logical replication: typed rows with the operation, table, log position
  and commit time. It confirms a transaction to the server once the transformer has
  handled all of its changes and saves the position in the streaming checkpoint, so a
  restart loses nothing. It creates the slot and publication when missing, reads
  unchanged TOASTed values from the table, and turns a changed primary key into a delete
  and an update. Checking its block in the notebook creates no slot.
- **The ActiveMQ source acks after the transformer.** The transformer ran on the STOMP
  receiver thread, which swallowed its errors, and the subscription acked messages on
  delivery, so a failed transformer lost its messages while the pipeline seemed to run.
  A failed transformer stops the pipeline and its messages go back to the queue; a lost
  connection stops the pipeline too. New settings: `batch_size` and `batch_timeout`. The
  docs listed settings the source does not take.
- **The ActiveMQ sink sends persistent messages and waits for the broker's receipt.**
  Messages were not persistent, a rejected message was lost, and dates failed to encode.
- **The MongoDB change stream source resumes after a restart.** Each start watched from
  that moment, so changes made while the pipeline was stopped were lost. The resume
  token of the last handled change is saved in the streaming checkpoint, for its
  database and collection. Every error, from the transformer too, was printed and the
  pipeline stopped as if it had finished; errors raise. `operation_time` failed, since it
  was passed to watch under a name it does not take; it takes seconds since the epoch.
  Without a collection the source watched nothing; it watches the database.
- `encode_complex` writes ObjectIds and Decimal128 as text and BSON timestamps as
  `{"t", "i"}`, so change documents reach JSON sinks.

#### Trino

- **Exports keep their values.** Columns were BIGINT, DOUBLE, BOOLEAN, TIMESTAMP or
  VARCHAR. TIMESTAMP is `timestamp(3)` in Trino, so timestamps lost their microseconds;
  uint64 values failed, and dates, decimals, UUIDs and bytes failed, since their columns
  were VARCHAR. Columns get their integer width, DECIMAL(20, 0) for uint64,
  DECIMAL(P, S), DATE, TIMESTAMP(6), with time zone for zoned columns, TIME(6), UUID
  and VARBINARY. Durations are stored in microseconds, and lists and dicts as JSON
  text. In Delta Lake, which has no UUID or TIME type, these are text, and zoned
  timestamps keep milliseconds. `data_type_properties.timestamp_precision` still sets
  the precision.
- **Rows go in batched INSERT statements.** Each row was its own query, and in Iceberg
  its own commit; 20,000 rows exhausted a 1 GB Trino heap.
- **Appends match columns by name** and write values as the table's column types. Rows
  were inserted by position.
- **Replace works in the memory connector**, which cannot DELETE, by truncating the
  table. A replace from a query into a kept table ran CREATE TABLE AS and failed.
- **Failed queries raise.** `load` and `execute_queries` printed the error, ran the query
  twice more and returned None or an empty list.
- **Loads keep the query's order.** They ran `SELECT * FROM (query) LIMIT n`, and Trino
  drops an ORDER BY in a subquery, so rows came in any order.
- `table_exists` matches exact names; `SHOW TABLES LIKE` read `_` as any character.
- `load(exact_types=True)`, `load(polars=True)` and `load(nullable_integers=True)`, as for
  MySQL. Trino SQL blocks keep integer columns with NULLs as integers.
- **The Trino destination of mage_integrations keeps text.** Apostrophes were replaced
  with double quotes, so `it's` was stored as `it""s`; text was cut at 255 characters
  without an error; empty arrays became NULL. In the memory connector, objects were
  stored as JSON strings, arrays failed, and an apostrophe in an array failed the sync.
  Date-times stay text. Tables created before keep their column types.

#### PostgreSQL change data capture (LOG_BASED replication)

- **The first change after the initial sync is read.** The initial sync bookmarked the
  slot's confirmed LSN, where the next change can start, and the next run skips changes
  at or before the bookmark. On an idle server that change was lost. The bookmark is
  the byte before.
- **Changes reach the destination with their types.** Log values were text, so ids
  became strings and arrays failed the destination; they were matched to the columns of
  information_schema, in no set order. Values are matched by the names in the log and
  converted with PostgreSQL's type casters.
- **No change is lost or read twice.** The first sync bookmarked the server's position at
  its end, so changes made while the table was read were never read. Each change was
  confirmed to the server when read, so a failed destination lost it. The change at the
  bookmark was read again. A sync took its end at the WAL write position, before
  transactions committed with synchronous_commit off, and stopped before them.
- Only the table of the configured schema is read; a table of the same name in another
  schema leaked in.
- Unchanged large (TOASTed) values are read from the table; NULL was written over them.
- An update of the primary key marks the old key's row as deleted.
- From PostgreSQL 14, a sync stops once it has read the log; it waited
  `logical_poll_total_seconds`, 60 by default, after the last change.
- **The PostgreSQL destination keeps the last record of each key in a batch**, which
  failed with "ON CONFLICT DO UPDATE command cannot affect row a second time", and a
  delete only marks the row as deleted; its NULLs were written over the row's values.
  The Trino destination's MERGE keeps the last record of each key too.

#### PostgreSQL and MySQL sources and destinations of mage_integrations

- **The PostgreSQL source syncs bytea, timetz, interval and array columns.** It failed on
  bytea, timetz and interval values, which its JSON writer could not encode. It
  discovered arrays as their element type and interval as an integer, so the destination
  failed writing them. Arrays are discovered with their item type, interval as a string
  and json and jsonb as objects. Binary values are written as `\x` hex text.
- **The PostgreSQL destination writes arrays and JSON.** NULL in an array was written as
  `None`, text with commas or quotes broke array literals, JSON values were written
  unencoded, and an apostrophe in JSON ended the SQL string.
- **The MySQL source syncs SET and binary columns.** SET values failed to encode, and
  non-UTF-8 bytes failed the log writer. SET values are written comma-separated.
  Sessions use UTC, so TIMESTAMP values no longer shift with the server's time zone.
  Unsigned columns are discovered with `minimum: 0`, and incremental syncs on BIGINT
  UNSIGNED keys compare above 2**63.
- **The MySQL destination keeps values.** Integers were cast to UNSIGNED, so every
  negative value failed; strings were CHAR(255), which cut them at 255 characters and
  dropped trailing spaces; booleans and date-times were stored as CHAR(52); integers
  were INT, which failed above 2**31; backslashes in text were read as escapes. New
  columns are BIGINT, BIGINT UNSIGNED for unsigned source columns, BOOLEAN, DOUBLE, JSON,
  DATETIME(6) and LONGTEXT, or VARCHAR(255) for keys. Tables created before keep their
  types. The Doris destination, which used the same functions, keeps its previous types.
- Limits of the Singer format that remain: decimals become double precision, NaN and
  Infinity become NULL, dates become date-times at midnight UTC, and JSON null becomes
  NULL.

#### MongoDB

- **Exports store Decimal, date, timedelta, NumPy arrays, sets and UUIDs**, which raised.
  `unique_constraints` with `unique_conflict_method` upserts, and `if_exists='replace'`
  swaps the collection in one rename. `load(exact_types=True)` and `load(polars=True)`
  keep integers and decimals. Install the driver with `mage-ml[mongodb]`.
- **The MongoDB source emits dates in UTC.** It read BSON dates as local time, shifting
  them and datetime bookmarks by the host's offset. Discovered types change for embedded
  documents (`object`), arrays (`array`), Decimal128 (`number`) and mixed fields (a union);
  re-run discovery.
- **The MongoDB destination works again** and upserts on every key property; records
  whose `_id` is not an ObjectId are kept.

#### Privacy

- **Usage statistics are removed.** Mage sent events about projects, pipelines, blocks,
  runs and errors to the upstream Mage project (api.mage.ai) when `help_improve_mage` was
  on, the default for new projects. MageML has no such module: the setting, its toggle in
  Settings and its API field are gone, and a `help_improve_mage` key left in a project's
  metadata.yaml is ignored. The demo app's Google Analytics is removed too.
- **The docs no longer send visits to upstream Mage's Google Analytics**, and their
  header and footer link to MageML's repository instead of Mage's chat and social accounts.
- **No sign-in goes through Mage's servers.** GitHub sign-in in the Git settings and
  Active Directory sign-in used Mage's own OAuth applications, which sent the authorization
  code, and so the token, through api.mage.ai. Git sync works with a personal access token,
  an SSH key, or your own OAuth application (for GitHub, `GHE_HOSTNAME=https://github.com`,
  `GHE_CLIENT_ID` and `GHE_CLIENT_SECRET`); Active Directory needs your own Azure
  application (`ACTIVE_DIRECTORY_CLIENT_ID` and `ACTIVE_DIRECTORY_CLIENT_SECRET`). The
  sign-in screen with a MageML user and password was always local and is unchanged.
- **The update check reads MageML's GitHub releases** (`jospablo777/mage-ml`,
  `MAGE_UPDATE_CHECK_REPOSITORY`), not PyPI, where the name is not MageML's.
  `MAGE_UPDATE_CHECK_ENABLED=0` turns it off.

#### Security

- **Kernel outputs and terminals go only to signed-in WebSocket clients** when user
  authentication is on. Any connection got every user's block outputs, and any connection
  to the terminal socket started a shell.
- **The event, event matcher and block analysis routes need sign-in** when authentication
  is on.
- **Error messages no longer change after a failed sign-in.** The sign-in check edited
  Mage's shared "Record not found." error, so after one wrong password every later missing
  record in the process reported "Email/username and/or password invalid.". The shared
  errors are read-only now.

#### Production runs

- **`POST /api/runs/<token>` works.** It failed on every call under SQLAlchemy 2, and an
  unknown token answered with a database error instead of a 404.
- **A trigger's `envs` holds for after-run triggers**: a trigger set to `prod` no longer
  starts runs on a dev server.
- **In a fused, compiled chain of Rust or R blocks, the blocks after a failed block are
  cancelled**, as when blocks run one by one.
- **Production runs fuse chains of blocks by default.** Triggers, schedules, backfills, the
  API and `mage run` run each chain of blocks in one process; block by block is for the
  editor. Turn it off per pipeline with `block_fusion: 'off'` ("Run chains of blocks
  together" in the settings), or for the server with `MAGE_BLOCK_FUSION_DEFAULT=off`.
- **Consecutive Rust blocks compile into one program, and consecutive R blocks share one
  R session.** The blocks before the one whose output is needed store a plan instead of
  their output; reading it runs the chain. Pipelines that read an intermediate block's
  output from storage, outside Mage, should set `keep_block_outputs: true` ("Keep every
  block's output"). `MAGE_COMPILED_CHAINS=off` turns compiled chains off.

#### Runtime

- **The kernel cleanup no longer freezes the server** or stops kernels in use.
- **`.cbm` files load as the CatBoost class they were saved from**, so a classifier has
  `predict_proba`; the generic class returned raw scores.
- **`mage verify-fusion` runs again a block whose process died.**
- **pandas categoricals with missing values pass to Rust blocks.**
- **`HIDE_ENV_VAR_VALUES` can be turned off.**
- **Stopping the server stops the scheduler and every block run process.** SIGTERM, or
  killing the server, left the scheduler, its worker pool, block workers and
  multiprocessing managers running. A scheduler left behind kept running pipelines next
  to the scheduler of the next server, so block runs ran twice and one copy failed. The
  server now stops the scheduler on SIGTERM, the scheduler stops its block runs, and
  each of these processes exits when its parent is gone. Cancelling a block run kills
  the processes the block started, such as R, along with it.
- **Listing pipeline runs works after a pipeline is deleted.** With
  `include_pipeline_type`, the list failed with an error once any run's pipeline was
  gone; such runs have no type.
- **A block run whose process keeps dying fails after 3 crashes**
  (`MAGE_BLOCK_RUN_MAX_CRASHES`). Crashed block runs were run again with no limit, so a
  block that ran out of memory restarted forever. The crash count is in the block run's
  metrics.
- **Job keys in Redis are deleted when the job ends.** They were never deleted, so a block
  run that last ran on a replica that is still alive counted as running there, and
  running it again from another replica left it queued.
- **Block and pipeline timeouts fire on machines that are not on UTC.** SQLite returns the
  stored UTC times without a zone, which were read as local time, so a run west of UTC
  looked hours younger and never timed out.
- **Retried block runs start clean.** "Retry blocks" and "Retry incomplete block runs"
  reset only the status: the old `started_at` made a block with a timeout time out at
  once, and the earlier error and crash count carried over. "Retry blocks" also restarts
  the pipeline run's timeout.
- **Block run metrics changed in place are saved.** The error of a failed block run and
  the metrics merged when a block completes were set on the stored dict and SQLAlchemy
  saw no change, so they were lost.
- **API errors are returned.** The error handler called `asyncio.run` inside the server's
  event loop, which raised, so a failing request got an empty response.
- **Errors reported to Sentry leave out local variables**, which held the DataFrames of
  block code.
- **Each job starts one worker process.** The worker pool started workers while the queue
  was not empty, and a worker took its job only after it started, seconds later with
  spawn (macOS, Linux from Python 3.14). Every block run started up to 20 processes,
  the queue's concurrency, that each loaded Mage (about 370 MB) and exited. The pool
  takes each job from the queue and starts one worker for it.
- **Retry configs merge as documented: project, pipeline, then block.** The pipeline's
  `retry_config` was ignored for batch blocks, and a null field replaced the project's
  value; `retries: null` failed the block with a TypeError. Blank and null fields now
  inherit.
- **Pipelines that run in one process get the trigger's `allow_blocks_to_fail`.** The
  process stopped at the first failed block, and the scheduler started another one for
  the remaining branches.
- **Global hooks read the outputs of their pipeline's run.** They raised TypeError
  (`get_outputs` takes no `sample` argument).
- **Dashboard charts over the last runs of a block show each run's output.** Every run
  read the notebook's output.
- **Downstream block runs start when their upstream finishes.** They waited for the next
  scheduler run, up to `SCHEDULER_TRIGGER_INTERVAL` (10 seconds). The scheduler runs
  again when a job finishes, at most once a second. A trigger run of 5 blocks on 3
  million rows took 56 seconds and takes 33.
- **Block runs execute with spawn and forkserver.** With Redis configured, the job queue's
  worker pool failed to start on macOS and Windows, and would on Linux from Python 3.14,
  so block runs stayed queued. Races in the queue that dropped new jobs, or left them
  waiting with no worker pool, are fixed. See `scheduler-soak.md`.
- **A crashed scheduler's block runs run again within 30 seconds.** Another scheduler
  process treated them as running while the crashed one's liveness key lived, 300
  seconds. The key lives 30 seconds, set with `MAGE_QUEUE_LIVENESS_SECONDS`, and the
  worker pool renews it every second; a stopped scheduler deletes it.
- **Redis keys carry a namespace** from the metadata database URL, so deployments that
  share a Redis server keep their jobs and locks apart. Stop the old scheduler before the
  new one starts: during an upgrade the two versions do not see each other's locks.
- **A Rust panic in Polars or pyarrow fails the block run** and its retries apply. The run
  used to stay running.
- **Event, metric and cache timestamps** come from `time.time()`. On hosts outside UTC
  they were off by the UTC offset.
- **Passwords** are truncated to 72 bytes before hashing, as bcrypt 4 did, so existing
  hashes keep verifying with bcrypt 5.
- **Publishing** the image and the distributions runs on manual dispatch only.
- **The notebook warned that the kernel had restarted when it had not.** The warning
  compared the kernel's process id with the previous one, which is unset on the page's
  first usage response, so running a block right after opening the editor showed it and
  cleared the running-block indicators.
- **A server stopped with SIGTERM while Python ran a finalizer kept running.** The signal
  handler raised SystemExit, which Python ignores inside `__del__`; a zmq context collected
  at that moment left the server and its scheduler up. The event loop now handles SIGTERM.
- **The scheduler's memory check works outside containers on every platform.** It ran
  Linux's `free` command, which macOS lacks, so it printed an error on every heartbeat
  and never checked memory there; on Linux, `free -t` counted swap in the total. It reads
  the machine's memory with psutil.

#### R blocks

- **The R environment is checked once** until `rproject.toml`, `rv.lock`, the library or
  the executables change; a package from a URL or git no longer costs 10 to 40 seconds on
  every R block run.
- **Processes an R block starts see the project's packages** (`parallel`, `future`,
  `callr` workers): the runner exports the library paths.
- **An R block's log names the columns R changes**: uint64 above 2^63 - 1 becomes text,
  and timestamps lose their nanoseconds.
- **Without an R environment, R's own library is checked** for the packages MageML
  exchanges data with (arrow, bit64, jsonlite, tibble), and a missing one is named with
  the command that installs it. New R environments include tidymodels.
- **R blocks run without Docker, with R 4.6 and an rv environment** that `mage r init`
  creates in `<project>/r`. They used to run only in the Docker image, with whatever
  packages its R library held. See `r-blocks.md`.
- **Data frames cross as Arrow** and keep 64-bit integers, lists, dates, time zones,
  durations and times. They used to cross as CSV: integers above 2**53, lists, dates and
  time zones were lost, and every column came back as text or float.
- **Pipeline variables cross as JSON.** They used to be pasted into the R code, so a
  quote in a value broke the block. `global_vars` is now a list.
- **R errors fail the block with R's message and the block's lines**; the output used to
  be lost. Blocks mark their function with `#* @transformer` and the other annotations,
  and their tests with `#* @test`; blocks that define `load_data()`, `transform()` or
  `export_data()` still run.
- **R blocks run from the editor keep their annotations.** The notebook removed every
  line starting with `#` from the code it sent to the kernel, including the block's code,
  so a block whose function was not named `load_data`, `transform` or `export_data`
  failed with "The block has no function". Only Python comment lines are removed now;
  lines in strings stay, which also keeps Rust attributes such as `#[derive(...)]`.
- **An R block stops when its run is interrupted or the process running it is gone.**
  Interrupting an R block in the notebook, or killing the kernel or worker, left R
  computing. Rscript now runs under a small supervisor that stops it, with the processes
  it started, once its parent is gone; this adds about 15 ms to a block run.
- The Docker image installs R 4.6 from CRAN and rv 0.20, in place of Debian's R with
  pacman and renv.
- **R environments install on Linux arm64 and other platforms without binaries.** The
  Docker image lacked the libraries that source builds need, and the tidyverse's `fs`
  failed without libuv; arrow built without S3. On Debian and Ubuntu, `mage r setup`
  prints the `apt-get install` command for the missing libraries.
- **New R environments hold DBI, RPostgres, RMariaDB, duckdb, RSQLite and httr2** with
  the tidyverse, for the R block templates; the first `mage r init` installs more. On
  macOS, RMariaDB comes from CRAN, since Posit Package Manager has no binary for R 4.6.
- **The block menus list SQL and R first.** R is a submenu with the base block and the R
  templates; the "R block" item of the Python list is gone. Submenus that would cross the
  right edge of the editor open to the left.
- Block templates read from a file end with a newline.
- The SQLite exporter template creates the database's directory; SQLite does not, and
  the export failed with `unable to open database file`.

#### SQL blocks

- **SQL blocks keep integers** on PostgreSQL, MySQL and DuckDB, in standard and raw SQL
  blocks. pandas read_sql turned integer columns with NULLs into float64, so
  `9223372036854775807` became `9.223372036854776e18`. Integer columns are nullable Int64,
  or UInt64 for unsigned ones; the other columns keep read_sql's types, so numeric and
  DECIMAL are float and MySQL TIMESTAMP is naive in the session time zone, as before.
- **The tables Mage creates for `{{ df_1 }}` keep the frame's column names.** Names on the
  reserved word list, such as `date`, `name` and `text`, were prefixed with an underscore,
  so `SELECT date FROM {{ df_1 }}` failed. SQL blocks that used `_date` for a frame's
  `date` column need `date`.
- **Polars Int128 and UInt128 columns are written to PostgreSQL as numeric(39, 0)**. They
  were written as text.
- **Polars dates and date-times after the year 9999 export to PostgreSQL.** The export
  built Python datetimes, which end at 9999, and failed with a Rust panic. Polars renders
  them, and nanoseconds are rounded to microseconds as for pandas columns; they were
  truncated.

### New

- **Package management with uv and rv.** `pyproject.toml` is the single source of
  MageML's dependencies and `uv.lock` pins every package, so each install resolves the
  same versions; `setup.py`, `poetry.lock` and the hand-kept `requirements.txt` are gone
  (`make requirements` generates one from the lock when a tool needs it). Install with
  `uv pip install mage-ml`, develop with `uv sync`. Pipeline environments are virtual
  environments uv builds from a requirements file. R blocks use an rv project
  (`rproject.toml`, `rv.lock`) that `mage r init` creates, and rig installs the R version
  it names. See `docs/guides/blocks/r-setup.mdx` and
  `docs/guides/pipelines/pipeline-environments.mdx`.
- **Services in the app.** **Export as service** in the pipelines list and the editor's
  File menu exports one or more pipelines with a live preview and a progress bar. The
  **Services** page in the left menu keeps services in `pipeline_services.yaml`, checks
  each one as you edit (blocks, project files, packages, schedules, loops), lists the
  secrets and variables the container needs (every `io_config.yaml` variable is a secret;
  those of the profiles the blocks use are required), says how to keep run history, logs
  and metrics, and builds and pushes the image for `linux/amd64` and `linux/arm64` to
  Docker Hub, IBM Cloud Container Registry, GHCR, Amazon ECR, Google Artifact Registry,
  Azure Container Registry or a local registry. The export is a folder you can keep as a
  repository, with a GitHub Actions workflow that builds and pushes it. The CLI does the
  same: `mage export service . --service <name> --platform linux/amd64,linux/arm64 --push`.
- **After-run triggers.** A pipeline starts when a run of another pipeline completes,
  fails or ends either way, in MageML and in exported services. The run gets
  `upstream_pipeline`, `upstream_pipeline_run_id` and `upstream_status` as variables;
  loops are refused when the trigger is saved and at export.
- **Models in exported services.** A service names its models and the MLflow server they
  come from: a registered model by alias (`champion`) or version, or any URI MLflow can
  download. The Services page resolves each alias while you edit, with the version, its
  tags and its Feast feature service; the export embeds each model and reports the version
  it embedded or why it could not. `load_model(name, flavor='native')` returns the
  framework's own model (a CatBoost classifier with `predict_proba`), model files logged as
  they are, such as `.cbm`, load in their own format, and `feature_service(name)` reads the
  `feast.feature_service` tag of Feast's MLflow integration. Registry errors name what is
  wrong (a wrong name, a missing alias or version, refused credentials) and an unreachable
  registry is reported in seconds instead of minutes.
- **Conditional blocks in exported services.** A block whose Python conditions return
  False is marked `condition_failed`, so are the blocks after it, and the run completes,
  as in MageML. The Services page lists the blocks guarded by conditions.
- **Exports find more of what blocks read**: SQL files a helper reads
  (`read_sql('sql/orders.sql')`), `FEAST_URL` for `FeastClient`, packages MageML's modules
  import inside functions, and the package that reads an embedded model file (`catboost`
  for `.cbm`). MLflow goes into an image only when a model needs it, and the export's zip
  streams its files.
- **R and Rust setup is explained in the editor.** Creating an R or Rust block on a machine
  where that language is not set up shows what is missing, the commands that fix it and
  the setup guide; the block is still created. `GET /api/language_setups/<r|rust>` does the
  check. A `rust` extra joins the `r` extra; both name the setup and install no packages.
- **Docker build and push failures say why**: Docker not running, no disk space, a builder
  that builds one platform, a step for another processor without QEMU, a base image that
  cannot be pulled, a registry that refuses the push or cannot be reached.
- **Pipeline shapes.** A guide to the seven shapes of a pipeline (Line, Parallel lines,
  Diamond, Broadcast, Merge, Lattice, Thicket), what fuses in each, best practices and
  anti-patterns, with diagrams; the compilation study behind it
  (`docs/development/compilation-study.md`); and Diamond, Broadcast and Merge pipelines in
  the playground.
- **Clearer errors.** A 404 names what was not found ("Pipeline run 42 was not found.")
  instead of "Record not found.", requests in the app that showed nothing when they failed
  show the error, and invalid cron expressions, missing Google Sheets and blocks stopped by
  a monitor say what to do.
- **Faster Rust pipelines.** A cached Rust block's process starts in about 10 ms: Mage
  no longer hashes the SDK before every block, no longer makes macOS check each binary
  again, and adding a block no longer rebuilds the others. Every job process imports
  3.5 s less (dbt, scikit-learn and others load where used). The 5-block benchmark chain
  runs block by block in about 11 s instead of 20 s. `MAGE_RUST_TIMINGS=1` also prints
  the phases inside a block. See `docs/development/rust-pipeline-optimization.md`.
- **Exported services build their Rust blocks into one binary.** Each block's binary held
  its own copy of Polars (about 75 MB): five Rust blocks were 361 MB of the image, now
  73 MB, and a run loads the code once.
- **Rust blocks read and write PostgreSQL.** `mage::postgres` streams binary `COPY` both
  ways with typed columns, keeps `numeric` values exact, handles nested arrays, and
  connects with the block's io_config profile. TLS modes are libpq's (`prefer` by
  default, `require`, `verify-ca`, `verify-full`, with a root certificate file for
  private CAs). Appends cast by column name; a write
  is one transaction. New PostgreSQL loader and exporter templates. Exported services
  pass the profile to Rust blocks, with variables and secrets filled in at run time.
- **Monitoring block outputs.** A monitor (`monitors/<name>.yaml`) watches a block's
  output across pipeline runs against a baseline run. It checks drift of each column
  (Jensen–Shannon divergence over the baseline's bins or frequent values), missing
  values, row counts and the freshness of a timestamp column. The whole output is
  profiled in Rust. Results show on the run page and in `mage monitor-status`, and a
  failed monitor sends the pipeline's notifications or fails the block run. Monitors
  also check model performance when the output holds labels (accuracy, F1, ROC AUC,
  RMSE and others, against bounds and the baseline), offer the population stability
  index, per-column thresholds, rolling baselines and notifications on change only.
  Evidently and NannyML can run as engines of a monitor (presets with their tests;
  label-free performance estimation and multivariate drift), in an environment Mage
  builds for them, with their HTML reports on the run page. See
  `docs/guides/pipelines/monitoring.mdx`.
- **Resources and shared limits.** A block can declare the memory, CPUs, GPUs and shared
  limits it needs (block settings > Resources), and the project declares what exists
  (`resources` in its metadata.yaml: limits such as `warehouse: 4`, a memory budget and
  GPU devices). A triggered block run starts only when what it needs is free. A waiting
  run shows why on the pipeline run's page, a request that can never fit fails at once,
  and a run gets its own GPU devices and thread counts. See
  `docs/guides/pipelines/resources.mdx`.
- **Model release checks.** A policy in `releases/<model>.yaml` lists metric rules (min,
  max, at most this much worse than the champion). Each version a block registers in
  MLflow is checked against it and decided pass, hold or fail. A passing version is
  promoted by moving an MLflow alias (`champion`), at once or after **Approve promotion**
  on the run page. A stale approval is refused, and every promotion and rollback is
  logged. CLI: `mage release-status`, `release-promote`, `release-rollback`. See
  `docs/guides/pipelines/model-releases.mdx`.
- **MLflow runs linked to Mage runs.** MLflow runs that a block starts during a pipeline
  run are tagged with the project, pipeline, pipeline run, block, block run and code
  digest (`mage.*` tags), and the block run records them: experiment, status, latest
  metrics and registered model versions. The run page lists them with a link to MLflow,
  and comparing two runs shows which metrics changed. Blocks use MLflow as before;
  `MAGE_TRACK_EXPERIMENTS=0` turns it off. See `docs/guides/pipelines/experiments.mdx`.
- **Faster pandas outputs.** pandas block outputs whose columns are numbers, booleans,
  strings, timestamps, dates or decimals are written by the Polars Parquet writer, which
  encodes columns in parallel: a 2-million-row output writes in 0.03 s instead of 0.16 s,
  and the block run takes a third of the time. The files are zstd-compressed (30%
  smaller) and read back as the same types and values; frames with other column types
  (categoricals, lists) are written by pyarrow as before. See
  `docs/development/efficient-data-exchange.md`.
- **Run records and reproducing runs.** Every pipeline run records its code (each source
  file's SHA-256, with one copy kept per distinct set of files), Python, Mage and package
  versions, variable names and git commit; each block run records its outputs' SHA-256.
  A run's page shows the record, compares it with another run (changed files with diffs,
  package versions, variables, which outputs differ), and **Reproduce** runs the pipeline
  again with the run's own code, variables and execution date, then compares every
  block's outputs. CLI: `mage run-diff` and `mage reproduce`. `MAGE_RUN_RECORDS=0` turns
  recording off. See `docs/guides/pipelines/run-records.mdx`.
- **Data contracts.** A YAML file in the project's `contracts` folder declares what a
  block's output must look like: columns, types, missing values, ranges, allowed values,
  patterns, unique keys and row counts. Choose it in the block's settings, and every run
  checks the whole stored output with the block's tests, in a Rust engine (10 million rows
  in about 0.3 s). A broken contract fails the block (or only warns), so downstream
  blocks and exporters don't run, and the output lists each broken rule with exact counts,
  example rows and values. **Draft a contract from the output** in block settings, or
  `mage contract-draft`, writes one from a stored output; `mage contract-check` checks a
  stored output in CI. See `docs/guides/blocks/data-contracts.mdx`.
- **Pipeline environments.** A pipeline can give its Python blocks their own packages:
  name a requirements file in the pipeline's settings (or `environment:` in its
  metadata.yaml) and its data loaders, transformers, data exporters and custom blocks run
  in a virtual environment uv builds from it, in the notebook and in triggered runs. The
  environment is built once and reused; pandas, pyarrow, Polars and NumPy stay at Mage's
  versions unless the file pins them. `mage export service` installs the environment's
  packages in the image. See `docs/guides/pipelines/pipeline-environments.mdx`.
- **Pipeline services run R and SQL blocks.** `mage export service` exports R blocks with
  the project's rv environment (the image installs R 4.6 and the packages rv.lock pins)
  and SQL blocks on PostgreSQL, MySQL, DuckDB and ClickHouse, which run as in a Mage pipeline run. Rust blocks are
  compiled into the image, and secrets can come from AWS Secrets Manager and Parameter
  Store. See `docs/production/pipeline-services.mdx`.
- **Light theme.** Settings > Preferences > Light theme, or Light theme in the user menu,
  switches this browser to light colors; dark stays the default. The choice is a cookie,
  so the static export starts in it without a dark flash. The code editors use GitHub's
  light colors, code blocks Prism's One Light, and ColumnAtlas and the charts follow the
  theme. `mage-console --light` does the same for the terminal console.
- **ColumnAtlas**, the block output explorer, replaces the table of pandas and Polars
  outputs in the notebook and on block runs. It reads the whole stored output, not a
  sample: column profiles in the headers (distribution and missing share), sort and
  filter on the server, a full window with per-column summaries, keyboard navigation and
  a cell inspector. GeoDataFrame outputs open too, with geometry as WKT. The engine is a
  Rust extension on Polars (`rust/column_atlas`), run
  in worker processes with deadlines and memory limits; 128 rows of a 2-million-row
  output arrive in 4 to 20 ms. Other outputs and outputs on S3 or GCS show the plain
  table. Printed text and errors show in full, as before. `MAGE_COLUMN_ATLAS=0` turns it off. See `docs/guides/blocks/column-atlas.mdx` and
  `column-atlas.md`. Building Mage from source now needs Rust (`rustup`); the Docker
  image has it in the build stage only. Hovering a mini chart shows its numbers at once:
  a histogram bar its range, row count and share; a category its name, count and share;
  the completeness bar and missing marks their counts. All are computed over the whole
  output.
- **Block fusion** (on by default; "Run chains of blocks together" in the pipeline
  settings): blocks that form a chain run as one stage, in one process, and each
  block receives the previous block's output from memory. Every block keeps its block run,
  status, logs, retries, timeout and stored output; branches still run in parallel. A
  5-block chain on 3 million rows ran in 12 to 17 seconds instead of 29. See
  `docs/design/data-pipeline-management.mdx` and `block-fusion.md`.
- **R custom blocks and more R and Rust templates.** R blocks can be custom blocks
  (`#* @custom`, `custom()` or a function named `custom`), with a template, and the custom
  block menu offers R and Rust. New Rust templates: an API loader and exporter (JSON over
  HTTP, in batches), a Parquet or CSV file exporter, and model features per entity (lags,
  changes, running means, z-scores, ranks). New Rust projects get `ureq` for HTTP.
- **Pipeline services: `mage export service PROJECT PIPELINE...`** turns pipelines into a
  Docker image that runs them without Mage: an HTTP API to start runs (with
  `?wait=SECONDS` to get the outcome in the same call), schedules, a SQLite run history,
  logs per block, Prometheus metrics, retries, timeouts and cancellation. The runtime is
  Rust (`mage_ai/pipeline_services/service`); Python blocks run in long-lived worker
  processes, and tables pass between blocks as Arrow IPC files. The export pins only the
  packages the blocks' imports load (18 for a pandas and PostgreSQL pipeline), lists the
  environment variables the code reads, and takes secrets from the environment, `NAME_FILE`
  or a directory of secret files, redacting them from logs. `mage-service run PIPELINE`
  runs once and exits, for cron jobs and Kubernetes Jobs. `MAGE_SERVICE_SECRETS` fetches
  secrets at start-up from a provider, `[NAME=]provider:reference[#field]`; the first
  providers are IBM Cloud Secrets Manager (API key or Code Engine trusted profile) and files.
  Each export includes deployment files for IBM Cloud Code Engine, a Tekton pipeline for IBM
  Cloud Continuous Delivery and a Kubernetes manifest. Blocks that load a model with
  `load_model('churn', uri='models:/churn@champion')` run the same code in Mage, where the
  model comes from MLflow, and in the service, where the export has embedded the model with
  its version, run, params, metrics and requirements (`GET /v1/models`). Guide:
  `docs/production/pipeline-services.mdx`; design: `docs/design/pipeline-services.md`.
- **Faster block imports**: `mage_ai.io.postgres` no longer imports SciPy, paramiko and
  sshtunnel unless an SSH tunnel or a sparse matrix is used (1.1 s to 0.7 s), and
  `io_config.yaml` loads secrets support only when it reads a secret.
- **Pipeline compilation**: MageML checks Python and R blocks, prepares the R environment
  and builds the Rust chains and blocks ahead of a pipeline's runs: after a save, when a
  trigger is turned on, at server start for pipelines with active triggers, and from the
  **Compile** button in the editor and the pipelines list, with progress, each step's error
  and when the pipeline last compiled. The panel shows where a pipeline switches language,
  since single-language pipelines run faster. API: `/api/pipeline_compilations`.
- **Diagrams and a tutorial in the docs**: diagrams with the logos of the languages and
  tools (compiled chains, Rust and R blocks, pipeline services, Feast), drawn by
  `scripts/docs/diagrams.py` in light and dark, and the tutorial "A pipeline in Python,
  Rust and R" (`docs/getting-started/polyglot-pipeline.mdx`).
- **The documentation on GitHub**: `docs-md/` holds every page as Markdown GitHub renders,
  with images and light and dark diagrams, generated from `docs/` by
  `scripts/docs/export_markdown.py`; a test fails while the two differ.
- **Pipeline documentation**: each pipeline can have a README in Markdown (`README.md`)
  or Quarto (`README.qmd`) in its folder, with images beside it. Open it from the document
  button on each row of the pipelines list or from **Documentation** in the pipeline's
  navigation; edit it beside a live preview. Quarto documents render with the quarto
  command when installed, without running code. Guide:
  `docs/guides/pipelines/documentation.mdx`.
- **Feast client for blocks** (`mage_ai.feature_stores.feast.FeastClient`): reads online
  features into pandas, Polars or Arrow with integers exact, and pushes, writes and
  materializes through a stock Feast feature server's REST API. It sends large integers
  next to NULLs so Feast keeps them exact, writes rows in event-time order so the latest
  event wins, refuses timestamps Feast would misread, and retries only transient failures.
  Rust blocks have the same client in `mage::feast` (the SDK's `feast` feature).
  Guide: `docs/guides/blocks/feast-features.mdx`.
- **MageML branding**: the header, sign-in, 404 page and browser tab show MageML with
  its mark and favicon, and product copy says MageML. Routes, settings, identifiers and the
  `mage_ai` package keep their names. The header shows `MageML <version>`, linked to the
  releases, with the Mage version it is based on.
- **The Mage Pro promotion is removed**: Live help and Try Pro in the header, Deploy (Pro)
  in the side navigation, AI Code (Pro) in the add-block menu and the live chat links.
- **`mage verify-fusion`** runs a pipeline block by block and fused, compares every
  block's stored outputs and names the first block whose output differs. Floats that differ
  only by rounding are reported as close. See "Verify fusion before turning it on" in
  `docs/design/data-pipeline-management.mdx`.
- **Rust blocks**: data loaders, transformers, data exporters and custom blocks written in
  Rust. A block is one function named for its type; its parameters are the upstream
  tables (`LazyFrame` or `DataFrame`), pipeline variables or JSON values, and its return
  value is its output; `test_*` functions test it. Blocks build with Mage's `mage` crate
  (Polars, anyhow, serde) in a Cargo workspace in `<project>/rust`, where projects add
  crates. A block rebuilds in about a second after an edit and runs a cached binary when
  unchanged. Compile errors are marked in the editor as you type and shown in the output
  at the block's own lines; panics report their location. Upstream tables stored as
  Parquet reach the block by path, without passing through Python. Outputs are Mage
  outputs: ColumnAtlas, downstream Python and R blocks, retries and pipeline runs work as
  for any block. `mage rust init`, `mage rust build` and `mage rust status` manage the
  workspace. Measured through Mage's block execution: per-row logic that has no
  vectorized form ran in 0.12 s on 1 million rows, against 0.75 s with pandas and 0.68 s
  with Python Polars; a Polars aggregation of 5 million rows ran in 0.11 s, against
  0.08 s in Python Polars, which uses the same engine. Conditional Rust blocks are not
  supported yet. Rust blocks need Rust (`rustup`).
- **Playground** (`make playground`): Mage built from this repository, PostgreSQL 17 with
  a seeded shop (1.5 million order lines, a million web events, generated with Faker),
  and pipelines in pandas, Polars with block fusion, R (dplyr, tidyr, lubridate,
  tibble), Python with R, and geopandas, which export to the same database.
  `make playground-check` runs them all. See `playground/README.md`.
- R blocks with the `mageml` R package: annotations for block functions and tests,
  pipeline variables, and `read_sql`, `write_table` and `db_connect` for the databases of
  `io_config.yaml`. `mage r init`, `mage r sync` and `mage r status` manage the R
  environment.
- Extra: `pointblank`, for data validation in `@test` functions.
- R block templates in the block menus: loaders and exporters for local files, S3,
  APIs, PostgreSQL, MySQL, DuckDB and SQLite, and transformers that clean, aggregate,
  join and reshape.
- mageml `read_file`, `write_file`, `read_s3`, `write_s3` and `s3_filesystem`: CSV, TSV,
  Parquet, Feather, JSON, NDJSON and RDS files, locally and on S3 with the `AWS_*`
  settings of an `io_config.yaml` profile.
- R versions with rig: Mage runs the Rscript of the R version the rv environment names,
  from `PATH` or from the versions rig installed. `mage r setup` prints what is missing
  and how to install it; `mage r init --install-r` installs the R version with rig.
- `mage-ml[r]` extra. R and rv are not Python packages; it documents the setup that
  `mage r setup` checks.
- `load(exact_types=True)` and `load(polars=True)` on the PostgreSQL, MySQL and DuckDB
  clients and on the S3 and other file clients. They keep integers with nulls, decimals,
  unsigned and 128-bit integers, nested values and zoned timestamps. The default load is
  unchanged.
- S3 block output storage streams LazyFrames with Polars and pages through any number of
  keys.
- The S3 client and the Delta Lake S3 destination take an endpoint, for S3-compatible
  storage such as MinIO.
- Extras: `mlflow` (mlflow-skinny 3.17 and skops), `duckdb`, `trino` and `geo`
  (geopandas 1.2, for spatial and spatiotemporal data; in the Docker image).
- Integration tests against real services, run with `make -C integration_tests ci`:
  PostgreSQL, MySQL, MongoDB, ClickHouse, Kafka, RabbitMQ, NATS, ActiveMQ, Trino (memory,
  Iceberg and Delta Lake), Redis, a REST API service, Feast, MLflow, DuckDB, S3 (MinIO), streaming
  pipelines run from triggers and from the notebook, and R blocks with R 4.6 and rv.
  `make -C integration_tests test-soak` runs the scheduler with many concurrent
  pipelines.

### Removed

- **Python 3.11.** MageML runs on Python 3.12 only; support for 3.14 is planned.
- **Mage Pro promotion** in the app and the docs, and **74 docs pages** no page linked:
  Mage Pro, Mage Agent and Pro architecture pages, migrations to Mage Pro, the Pro API and
  Mage's community pages.
- **Unused code**: 17 Python modules nothing imported (among them an unused copy of the
  pipeline scheduler, a websockets package, the Spark SQL block module, a client that
  synced pipelines to backend.mage.ai) and 103 frontend modules no page reached, about
  14,600 lines; and legacy files: `example.ipynb`, the GitBook `SUMMARY.md`, the
  `mage_dev` sample project, the `sample_datasets` module and obsolete scripts.
- **AI assistant features**: the OpenAI and Hugging Face clients, pipelines and code
  generated with AI, AI documentation and comments for blocks, the project's OpenAI key
  and the `ai` extra. MageML has no AI integration; RAG pipelines stay. **Mage Pro docs**: 36 pages
  about features of Mage Pro.

### CI

- A Rust job runs `cargo fmt`, clippy and the engine tests; the frontend unit tests run
  with `yarn test:unit`. The publish workflow builds the extension's wheels for
  manylinux, macOS and Windows.
- The Docker image workflow builds the image and pushes it nowhere. It used to log in
  to the GitHub container registry and push when run by hand.

### Upstream issues and workarounds

- **pyarrow 25 and older cannot read a Parquet fixed-size list column that holds a null**
  ([apache/arrow#35692](https://github.com/apache/arrow/issues/35692)). MageML read such
  files through Polars; it now requires pyarrow 26, which fixed the reader.
- **pandas 3.0's CSV parser** reads `-2**63` as missing in a column with other missing
  values, and drops null rows of one-column files. Loads with `exact_types` or `polars`
  read CSV with Polars.
- **pandas 3** treats NaN and NA as one missing value in pyarrow-backed and nullable float
  columns unless `future.distinguish_nan_and_na` is set; the first arithmetic turns NaN
  into NA.
- **RPostgres** writes dates before the year 1000 without leading zeros, which PostgreSQL
  reads as years after 2000, and truncates the microseconds of date-times.
  `mageml::write_table` formats them itself. R's arrow package truncates the microseconds
  of date-times too; Mage rounds them.
- **Polars 2** wraps Python datetimes outside the years 1677 to 2262 when it builds a
  nanosecond Series from them: the year 1 becomes 1754. Build such columns in
  microseconds.
- **rv 0.20** parses `dev_dependencies` in `rproject.toml` but installs none, so the
  integration tests' R environment lists testthat, lintr and roxygen2 as dependencies.
- **Feast 0.66** rounds Int64 features above 2**53 in pushes with a NULL in the column,
  and keeps the last write over the latest event. See `feast-integration.md`.
