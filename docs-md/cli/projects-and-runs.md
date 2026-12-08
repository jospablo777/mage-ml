# Projects and runs

*Create a project, start the server, run pipelines and look into their runs.*

Create a project, start the server, run pipelines and look into their runs.

| Command | What it does |
| --- | --- |
| [`mage approvals`](#mage-approvals) | List the block runs that wait for an approval. |
| [`mage approve`](#mage-approve) | Approve a block run that waits for an approval, or reject it with --reject. |
| [`mage golden compare`](#mage-golden-compare) | Compare a run with `golden/<pipeline>.yaml:` each block equal or different (rows, columns, values), and each effect count. Exits with 1 when anything differs. |
| [`mage golden record`](#mage-golden-record) | Write `golden/<pipeline>.yaml` from a completed run: a fingerprint of each block's outputs and the counts of the effect probes the file declares. |
| [`mage init`](#mage-init) | Initialize MageML project. |
| [`mage openapi`](#mage-openapi) | Print an OpenAPI 3.1 description of a pipeline's API triggers and typed variables. |
| [`mage partitions`](#mage-partitions) | Show the state of a pipeline's partitions, and run or accept them (ADR-0039): a partition is missing, queued, running, failed, stale (its code, or a declared upstream pipeline's same partition, changed after it ran) or done. |
| [`mage preview`](#mage-preview) | Preview what the pipeline's current code does to its data: the blocks that changed since a completed run, and those after them, run again on that run's stored inputs, and their outputs are compared with the run's (rows added, removed and changed by key). Exporters, sensors and SQL blocks never run, so nothing reaches a destination. |
| [`mage reproduce`](#mage-reproduce) | Run a pipeline run again with the code it ran with (restored from its run record), its variables and its execution date, then compare every block's outputs with the original run's. The pipeline runs in full, so exporters write again. |
| [`mage reproduce-run`](#mage-reproduce-run) | The second half of `mage reproduce`, run in the restored copy of the project. |
| [`mage run`](#mage-run) | Run pipeline. |
| [`mage run-diff`](#mage-run-diff) | Compare what two runs of a pipeline ran with: code (with a diff of each changed file), Python, MageML and package versions, variables, and which blocks' outputs differ. |
| [`mage run-timeline`](#mage-run-timeline) | Show how long each block of a run waited, sat in the queue and ran. |
| [`mage start`](#mage-start) | Start the MageML server and UI. |
| [`mage verify-fusion`](#mage-verify-fusion) | Run a pipeline block by block, then with block fusion, and compare every block's stored outputs. Names the first block whose output differs. Both runs execute the whole pipeline, so exporters write twice. |

## mage approvals

List the block runs that wait for an approval.

```text
mage approvals [OPTIONS] PROJECT_PATH
```

| Argument or option | What it is |
| --- | --- |
| `PROJECT_PATH` | path of the MageML project. (required) |
| `--pipeline` | only this pipeline's runs. |

## mage approve

Approve a block run that waits for an approval, or reject it with --reject.

```text
mage approve [OPTIONS] PROJECT_PATH BLOCK_RUN_ID
```

| Argument or option | What it is |
| --- | --- |
| `PROJECT_PATH` | path of the MageML project. (required) |
| `BLOCK_RUN_ID` | the block run that waits (mage approvals). (required) |
| `--reject, --no-reject` | reject it instead: the block fails. |
| `--comment` | why, kept with the decision. |

## mage golden compare

Compare a run with `golden/<pipeline>.yaml:` each block equal or different (rows, columns, values), and each effect count. Exits with 1 when anything differs.

```text
mage golden compare [OPTIONS] PROJECT_PATH PIPELINE_UUID
```

| Argument or option | What it is |
| --- | --- |
| `PROJECT_PATH` | path of the MageML project. (required) |
| `PIPELINE_UUID` | uuid of the pipeline. (required) |
| `--run` | id of the pipeline run; the latest completed one by default. |
| `--ordered, --no-ordered` | count a different row order as different. |
| `--json` | print the comparison as JSON. |

**Compare the last run with them**

```bash
$ mage golden compare demo example_pipeline
example_pipeline: run 2 against the golden file (recorded from run 2).
  export_titanic_clean    equal
  fill_in_missing_values  equal
  load_titanic            equal
Equal.
```

## mage golden record

Write `golden/<pipeline>.yaml` from a completed run: a fingerprint of each block's outputs and the counts of the effect probes the file declares.

```text
mage golden record [OPTIONS] PROJECT_PATH PIPELINE_UUID
```

| Argument or option | What it is |
| --- | --- |
| `PROJECT_PATH` | path of the MageML project. (required) |
| `PIPELINE_UUID` | uuid of the pipeline. (required) |
| `--run` | id of the pipeline run; the latest completed one by default. |

**Record run 2 as the expected outputs**

```bash
$ mage golden record demo example_pipeline
golden/example_pipeline.yaml: run 2, 3 blocks, 2 outputs, 0 effects.
```

## mage init

Initialize MageML project.

```text
mage init [OPTIONS] PROJECT_PATH
```

| Argument or option | What it is |
| --- | --- |
| `PROJECT_PATH` | path of the MageML project to be created. (required) |
| `--project-type` | type of project to create, options are main, sub, or standalone (default `standalone`) |
| `--cluster-type` | type of instance to create for workspace management |
| `--project-uuid` | project uuid for the new project |

**Create a project**

```bash
$ mage init demo
Initialized MageML project at
/home/me/projects/demo
```

## mage openapi

Print an OpenAPI 3.1 description of a pipeline's API triggers and typed variables.

```text
mage openapi [OPTIONS] PROJECT_PATH PIPELINE_UUID
```

| Argument or option | What it is |
| --- | --- |
| `PROJECT_PATH` | path of the MageML project. (required) |
| `PIPELINE_UUID` | the pipeline whose API triggers it describes. (required) |
| `--output` | write it to this file, not stdout. |
| `--server-url` | the server's base URL in the document. (default `/`) |

## mage partitions

Show the state of a pipeline's partitions, and run or accept them (ADR-0039): a partition is missing, queued, running, failed, stale (its code, or a declared upstream pipeline's same partition, changed after it ran) or done.

```text
mage partitions [OPTIONS] PROJECT_PATH PIPELINE_UUID
```

| Argument or option | What it is |
| --- | --- |
| `PROJECT_PATH` | path of the MageML project. (required) |
| `PIPELINE_UUID` | uuid of the partitioned pipeline. (required) |
| `--state` | only partitions in this state: missing, queued, running, failed, stale, done. |
| `--run` | queue runs of the missing, stale or failed partitions, or of a list (comma-separated). |
| `--accept-code` | mark these stale partitions (stale, or a comma-separated list) done with the current code, without running them. |

## mage preview

Preview what the pipeline's current code does to its data: the blocks that changed since a completed run, and those after them, run again on that run's stored inputs, and their outputs are compared with the run's (rows added, removed and changed by key). Exporters, sensors and SQL blocks never run, so nothing reaches a destination.

```text
mage preview [OPTIONS] PROJECT_PATH PIPELINE_UUID
```

| Argument or option | What it is |
| --- | --- |
| `PROJECT_PATH` | path of the MageML project. (required) |
| `PIPELINE_UUID` | uuid of the pipeline. (required) |
| `--run` | the completed run to compare with; the latest by default. |
| `--key` | a block's key columns, as block=column,column; repeatable. (default `[]`) |
| `--json` | print the preview as JSON. |

## mage reproduce

Run a pipeline run again with the code it ran with (restored from its run record), its variables and its execution date, then compare every block's outputs with the original run's. The pipeline runs in full, so exporters write again.

```text
mage reproduce [OPTIONS] PROJECT_PATH PIPELINE_UUID RUN_ID
```

| Argument or option | What it is |
| --- | --- |
| `PROJECT_PATH` | path of the MageML project. (required) |
| `PIPELINE_UUID` | uuid of the pipeline. (required) |
| `RUN_ID` | id of the pipeline run to reproduce. (required) |
| `--yes, -y` | run without asking first. |
| `--report` | also write the result as JSON here. |
| `--keep, --no-keep` | keep the restored copy of the project. |

## mage reproduce-run

> [!NOTE]
> Used by MageML itself; not meant to be run by hand.

The second half of `mage reproduce`, run in the restored copy of the project.

```text
mage reproduce-run [OPTIONS] PROJECT_PATH PIPELINE_UUID RUN_ID
```

| Argument or option | What it is |
| --- | --- |
| `PROJECT_PATH` | path of the restored project. (required) |
| `PIPELINE_UUID` | uuid of the pipeline. (required) |
| `RUN_ID` | id of the original pipeline run. (required) |
| `--report` | where to write the new run id. (required) |

## mage run

Run pipeline.

```text
mage run [OPTIONS] PROJECT_PATH PIPELINE_UUID
```

| Argument or option | What it is |
| --- | --- |
| `PROJECT_PATH` | path of the MageML project that contains the pipeline. (required) |
| `PIPELINE_UUID` | uuid of the pipeline to be run. (required) |
| `--test, --no-test` | run each block's tests, as triggered runs do; --no-test skips them. (default `True`) |
| `--block-uuid` | uuid of the block to be run. |
| `--execution-partition` |   |
| `--executor-type` |   |
| `--callback-url` |   |
| `--block-run-id` |   |
| `--pipeline-run-id` |   |
| `--runtime-vars` | specify runtime variables. These will overwrite the pipeline global variables. |
| `--skip-sensors, --no-skip-sensors` | specify if the sensors should be skipped. |
| `--template-runtime-configuration` | runtime configuration of data integration block runs. |
| `--max-parallel` | most stages that run at once (default: the pipeline's block_run_limit, else no limit). |
| `--clean-after-success, --no-clean-after-success` | remove the outputs the run stored once it succeeds (a failed run keeps them for debugging). |
| `--var` | a runtime variable, key=value; repeat for more. Values that read as JSON keep their type (2, true, [1, 2]); others are text. Overrides --runtime-vars. |
| `--record, --no-record` | record the run as a pipeline run of the "Command line" trigger when it ends, with its run record, for mage run-diff and mage reproduce. (default `True`) |

**Run a pipeline, with its blocks' tests**

```bash
$ mage run demo example_pipeline
--------------------------------------------------------------
1/1 tests passed.
--------------------------------------------------------------
1/1 tests passed.
Block                    Seconds  Tests
load_titanic                1.01  1/1 passed
fill_in_missing_values      0.01  1/1 passed
export_titanic_clean        0.00  -
2 tests in 3 blocks, all passed.
Recorded as pipeline run 1 (mage run-diff, mage reproduce).
Pipeline run completed.
```

**Run it again**

```bash
$ mage run demo example_pipeline
--------------------------------------------------------------
1/1 tests passed.
--------------------------------------------------------------
1/1 tests passed.
Block                    Seconds  Tests
load_titanic                1.03  1/1 passed
fill_in_missing_values      0.01  1/1 passed
export_titanic_clean        0.00  -
2 tests in 3 blocks, all passed.
Recorded as pipeline run 2 (mage run-diff, mage reproduce).
Pipeline run completed.
```

## mage run-diff

Compare what two runs of a pipeline ran with: code (with a diff of each changed file), Python, MageML and package versions, variables, and which blocks' outputs differ.

```text
mage run-diff [OPTIONS] PROJECT_PATH PIPELINE_UUID FIRST_RUN_ID SECOND_RUN_ID
```

| Argument or option | What it is |
| --- | --- |
| `PROJECT_PATH` | path of the MageML project. (required) |
| `PIPELINE_UUID` | uuid of the pipeline. (required) |
| `FIRST_RUN_ID` | id of the earlier pipeline run. (required) |
| `SECOND_RUN_ID` | id of the later pipeline run. (required) |
| `--json` | print the comparison as JSON. |

**What changed between two runs**

```bash
$ mage run-diff demo example_pipeline 1 2
Pipeline runs 1 and 2:
- Code: the same.
- Environment: the same.
- Variables: the same.
- Output of export_titanic_clean: same
- Output of fill_in_missing_values: same
- Output of load_titanic: same
```

## mage run-timeline

Show how long each block of a run waited, sat in the queue and ran.

```text
mage run-timeline [OPTIONS] PROJECT_PATH PIPELINE_RUN_ID
```

| Argument or option | What it is |
| --- | --- |
| `PROJECT_PATH` | path of the MageML project. (required) |
| `PIPELINE_RUN_ID` | the pipeline run. (required) |
| `--json` | print the timeline as JSON. |

**How long each block of run 1 waited and ran**

```bash
$ mage run-timeline demo 1
Run 1 of example_pipeline: completed, 1.3 s; blocks waited 0.2 s, queued 0.0 s, ran 1.0 s; no block ran for 0.3 s.
block                   status              waited    queued       ran
load_titanic            completed            0.1 s               1.0 s
fill_in_missing_values  completed            0.0 s               0.0 s
export_titanic_clean    completed            0.0 s               0.0 s
```

## mage start

Start the MageML server and UI.

```text
mage start [OPTIONS] [project_path]
```

| Argument or option | What it is |
| --- | --- |
| `PROJECT_PATH` | path of the MageML project to be loaded. |
| `--host` | specify the host. (default `localhost`) |
| `--port` | specify the port. (default `6789`) |
| `--manage-instance` |   (default `0`) |
| `--dbt-docs-instance` |   (default `0`) |
| `--instance-type` | specify the instance type. (default `server_and_scheduler`) |
| `--project-type` | create project of this type if does not exist, options are main, sub, or standalone (default `standalone`) |
| `--cluster-type` | type of instance to create for workspace management |
| `--project-uuid` | set project uuid for the repo that is being started |

## mage verify-fusion

Run a pipeline block by block, then with block fusion, and compare every block's stored outputs. Names the first block whose output differs. Both runs execute the whole pipeline, so exporters write twice.

```text
mage verify-fusion [OPTIONS] PROJECT_PATH PIPELINE_UUID
```

| Argument or option | What it is |
| --- | --- |
| `PROJECT_PATH` | path of the MageML project. (required) |
| `PIPELINE_UUID` | uuid of the pipeline. (required) |
| `--runtime-vars` | specify runtime variables. These will overwrite the pipeline global variables. |
| `--yes, -y` | run without asking first. |
| `--report` | also write the result as JSON here. |
| `--exact, --no-exact` | count floats that differ only by rounding as a difference. |
