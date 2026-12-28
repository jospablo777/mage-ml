# Retrying block runs from a pipeline run

## Automatic retry
MageML supports configuring automatic retry for block runs in the following ways.
Automatic retry applies to standard block runs and data integration pipeline stream block runs.
When multiple retry configs are present, MageML merges them in this order:
project `metadata.yaml` `retry_config`, pipeline `metadata.yaml` `retry_config`, then block `retry_config`.
Later configs override earlier values for matching keys only when the later value is not blank or `null`.

> [!NOTE]
> A resolved retry config retries only when `retries` is greater than `0`. If `retries` is blank,
> `null`, or not set at the pipeline or block level, MageML inherits the lower-precedence value. To turn
> off inherited retries, set `retries: 0` on the pipeline or block. If `delay` or `max_delay` is blank
> or `null`, MageML also inherits the lower-precedence value; if the resolved config still does not set
> them, MageML uses `5` and `60` seconds.

### 1. Global retry config
The global `retry_config` is saved in the project's `metadata.yaml` and applies
to all block runs by default. Pipeline-level and block-level retry settings can
override the global values.

When retry settings are configured at multiple levels, MageML merges them from
least specific to most specific: global project defaults, then pipeline-level
settings, then block-level settings. For the same retry field, the most specific
configured value wins. Blank or `null` retry fields are ignored during this
merge, so a blank pipeline or block field inherits the next available value from
the less-specific config instead of clearing it.

Set it in the project's `metadata.yaml`. If `exponential_backoff` is omitted, it
defaults to `true`.

```yaml
retry_config:
  # Number of retry times
  retries: 3
  # Initial delay (in seconds) before retry. If exponential_backoff is true,
  # the delay time is multiplied by 2 for the next retry
  delay: 5
  # Longest wait between two attempts (in seconds); it doesn't reduce the number of retries
  max_delay: 60
  # Whether to use exponential backoff retry
  exponential_backoff: true
```

Code that another attempt can't fix isn't retried: Python or R code that doesn't parse, and
Rust code that doesn't compile (a build that failed to download a crate is). For the errors of
your own data and sources, see [errors that are not retried](#errors-that-are-not-retried).

In a [compiled chain](../../design/data-pipeline-management.md#compiled-chains-of-rust-and-r-blocks) of
Rust or R blocks, the retries are those of the block that failed: the chain runs again as many
times as that block's `retry_config` says.

### 2. Block level retry config
Add `retry_config` to the block config in pipeline's `metadata.yaml`. The block level `retry_config` will
override the global and pipeline-level `retry_config` for fields that have
configured values. Leave a block retry field blank or set it to `null` to inherit
that field from the pipeline or global config. Here is an example
```yaml
blocks:
- uuid: example_data_loader
  type: data_loader
  upstream_blocks: []
  downstream_blocks: []
  retry_config:
    retries: 2
    delay: 5
    max_delay: 10
    exponential_backoff: false
  ...
```

### 3. Pipeline level `retry_config`
Add `retry_config` to the pipeline config in pipeline's `metadata.yaml`. The pipeline level `retry_config` will
override the global `retry_config` for fields that have configured values unless
a block sets its own retry value. Leave a pipeline retry field blank or set it to
`null` to inherit that field from the global config. Here is an example
```yaml
blocks:
- ...
- ...
- ...
retry_config:
  retries: 2
  delay: 5
  max_delay: 10
  exponential_backoff: false
  ...
```
The retry logs show in the same block run log page.

### Errors that are not retried

A server that is down for a minute is worth another attempt. A file that does not exist is not:
with three retries and a delay of 30 seconds the block fails 90 seconds or more later, with the
same error. There are two ways to say so.

**In `retry_config`**, `never_retry` lists the errors that end the attempts at once:

```yaml
retry_config:
  retries: 3
  delay: 30
  never_retry:
  - FileNotFoundError   # the error's type, or a type it derives from
  - 404                 # a word or a text in the error's message
```

- An entry is compared with the names of the error's type and of the types it derives from
  (`OSError` matches a `FileNotFoundError`), and with the error's message, as whole words and
  without regard to case: `404` matches `404 Client Error: Not Found` and not `row 1404`.
- It works for Python blocks (also in a Python worker), SQL, R, where a type is a class of the
  condition, and Rust, where only the message is compared.
- It merges like the other keys: a block's list replaces the pipeline's, a blank one inherits
  it, and `never_retry: []` on a block clears it.

**In the block's code**, when only the code can tell:

```python
from mage_ai.retries import StopRetrying

if response.status_code == 404:
    raise StopRetrying(f'The file of {year} is not published yet')
response.raise_for_status()  # any other error is retried
```

```r
if (resp_status(response) == 404) {
  stop_retrying("The file of ", year, " is not published yet")
}
```

```rust
if response.status() == 404 {
    return Err(stop_retrying(format!("The file of {year} is not published yet")));
}
```

An exception class of your own does the same with an attribute `retryable = False`.

MageML does not decide it from the HTTP status, because waiting for a file to be published is a
common reason to retry a 404.

Both work in `mage run`, triggered runs and [exported services](../../production/pipeline-services.md).

### See what the retries cost

A block that completes after more than one attempt says so. `mage run` prints it with the times
of the run, and the block's log in a triggered run has the same line:

```
load_census needed 3 attempts: 12.0 s in failed ones and 90.0 s waiting between them.
```

`mage runs show <project> <run_id>` shows it for past runs, and with `--json` in the block's
`retries` (`attempts`, `failed_seconds`, `waited_seconds`).

## Resume a long block with checkpoints

A retried attempt runs the block again from its start. A long block (a paginated export, a
backfill of many files) can keep its progress with `kwargs['checkpoint']`, so the next
attempt resumes where the last one saved:

```python
@data_loader
def load(*args, **kwargs):
    checkpoint = kwargs['checkpoint']
    start = checkpoint.load('page', 0)
    for page in range(start, 100):
        write_page(fetch(page))
        checkpoint.save('page', page + 1)
```

- A checkpoint belongs to the block run: every attempt of it, and a retry of the failed
  pipeline run later (Retry incomplete blocks), loads what the last attempt saved.
- When the block run completes, its checkpoints are removed, so the next run starts fresh.
- Values are JSON (numbers, strings, lists, mappings), at most 1 MB each: progress such as
  an offset, a cursor or the files done, not data. A key is letters, digits, `-`, `_` and
  `.`.
- Each save is atomic: an attempt killed during a save leaves the value saved before it.
- R blocks have `checkpoint_load(key, default)` and `checkpoint_save(key, value)`, and Rust
  blocks `context.checkpoint` (`load`, `load_or`, `save`), reading and writing the same
  files, so a block keeps its checkpoints when it moves to another language.
- MageML keeps them under the pipeline's variables (`.checkpoints/<pipeline run>/<block>`);
  exported services under the run's folder. Outside a pipeline run, in the editor, a
  checkpoint lasts for the one execution.
- The checkpoint is the progress, not the effect: a page written but not yet saved as done
  is written again on the next attempt, so writes should be idempotent (keys, upserts).

## Retry incomplete blocks

- Supported pipeline types: Standard and Integration pipelines
- If a pipeline run fails, you can retry from the failed block
run instead of restarting the entire pipeline run, from the individual pipeline run page
(`/pipelines/[pipeline_uuid]/runs/[pipeline_run_id]`). The **Retry run** button in the
pipeline's **Runs** table restarts the entire pipeline run.
- At the top of the individual pipeline runs page, there should be a red
`Retry incomplete blocks` button. Click on it, and the block runs should
retry from the failed block.
- For Integration pipelines, this broad retry keeps the existing behavior and
retries every incomplete stream in the run.

## Retry from selected block

- Supported pipeline types: Standard and Integration pipelines
- If you want to retry block runs for a pipeline run starting from a specific
block (regardless of the block run's status), go to the same page for the individual
pipeline run.
- Select a block run row, and a blue `Retry from selected block` button should appear.
- Note that the `Retry from selected block` button will only appear if the pipeline
run is not currently running.
- If there is a failed block run and you try to retry from a selected block that is
downstream from that failed block, you may get `upstream_failed` block run errors.

### Accessing the individual pipeline runs page

1. Click on a pipeline from the main Pipelines Dashboard.
2. Click on the `Runs` section or on an individual trigger from the `Triggers` section.
3. Underneath the `Block runs` column of the pipeline runs table, there is a link that
shows the completed and total block runs (e.g. `3 / 4`). Click on that link to open the
individual pipeline runs page, which lists the block runs specific to a pipeline run.
