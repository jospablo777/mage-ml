# Watch a pipeline from the terminal

*Runs, logs, triggers and a health dashboard with mage runs, mage logs, mage triggers and mage health.*

You run a pipeline from the command line, read its runs and blocks, break it on purpose,
and watch `mage health` say so and how to find out why. It takes about five minutes and
needs no server.

`mage runs`, `mage logs`, `mage triggers` and `mage health` read the project's database
and log files directly, without starting Python, so they answer in a few milliseconds.
See [How `mage` runs](../../cli/index.md#how-mage-runs).

## 1. A project with two runs

```bash
mage init demo
mage run demo example_pipeline
mage run demo example_pipeline
```

`mage init` makes a project with `example_pipeline`, which loads, cleans and writes the
Titanic data. Each `mage run` is recorded as a run of the pipeline, under its "Command
line" trigger.

## 2. The runs and their blocks

```bash
mage runs list demo
```

```text
ID  PIPELINE          TRIGGER       STATUS     EXECUTION DATE       DURATION  BLOCKS
2   example_pipeline  Command line  completed  2026-12-08 05:08:17  1s        3/3 done
1   example_pipeline  Command line  completed  2026-12-08 05:08:15  1s        3/3 done
```

```bash
mage runs show demo 2
```

shows the run and each block run, with its status, start and duration. In a terminal the
statuses are in color; piped to a file or another program, the text is plain.
`--json` prints the same with documented keys, for scripts.

## 3. How the pipeline is doing

```bash
mage health demo example_pipeline
```

opens a dashboard that refreshes itself every 5 seconds: the last runs as a strip of
statuses, success over 7 and 30 days, p50 and p95 durations, each run's duration colored by
its status, the blocks that failed with their last error, and the triggers. `r` refreshes,
`q` quits.

For a script or a cron job, `--once` prints it as text and `--json` as JSON:

```bash
mage health demo example_pipeline --once
```

```text
example_pipeline: HEALTHY

Runs (oldest to newest; + completed, x failed, > running, / cancelled):
  ++
Last 30 days: 2 runs, 2 completed, 0 failed, 0 cancelled; 0 running now
Success: 100% over 7 days, 100% over 30 days
Duration: p50 1s, p95 1s
```

## 4. Break it

Make the loader fail. Add a line to the top of the function in
`demo/data_loaders/load_titanic.py`:

```python
    raise ValueError('the source is down')
```

and run the pipeline again:

```bash
mage run demo example_pipeline
```

The run fails, and so does health, now with exit code 3, so a cron job or a CI step sees it:

```bash
mage health demo example_pipeline --once
```

```text
example_pipeline: FAILING
  The newest finished run (3) failed.
```

followed by the failing block and the next steps. A run of `mage run` prints its errors to
the terminal; a run started by a trigger on the server writes them to log files, which
`mage logs` reads:

```bash
mage logs demo 3 --level error
```

`mage logs` merges the run's block logs and the scheduler's in time order, every line in
full, filters by `--block`, `--level` and `--grep`, keeps the last lines with `--tail`, and
follows a run going on with `-f` until it ends.

Remove the line, run it once more, and health is back to `HEALTHY`, or `DEGRADED` while
the failure is within the last 7 days: the states are explained in
[mage health](../../cli/projects-and-runs.md#mage-health).

## 5. Triggers

```bash
mage triggers list demo
mage triggers show demo 1
```

list a project's triggers with their next and last runs. `mage triggers on` and `off`
change them as the UI does (a trigger in `triggers.yaml` changes there too; several at once
ask first, `--yes` does not), and `mage triggers run` starts a run as Run now does, for the
server's scheduler to run.

In a script or a CI job, start a run and wait for it: `mage runs wait` shows a progress bar
of its blocks on a terminal, a line per change in a log, and ends with exit code 0 when the
run completed, 1 when it failed or was cancelled, and 124 after `--timeout` seconds:

```text
$ mage runs wait shop 52
⠹ run 52 ████████████████░░░░░░░░░░░░ 5/8 blocks · 00:00:42 · running load_sales
✔ Run 52 completed in 1m 05s (8/8 blocks).
```

When a command fails, it says why and where its reference is:

```text
✖ mage triggers show: No trigger nighty. Did you mean: nightly? mage triggers list shows them.
  → help: mage help triggers show
  → docs: https://github.com/jospablo777/mage-ml/blob/main/docs-md/cli/projects-and-runs.md#mage-triggers-show
```
