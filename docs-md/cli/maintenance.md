# Maintenance

*Clean stored outputs and logs, and cloud clusters.*

Clean stored outputs and logs, and cloud clusters.

| Command | What it does |
| --- | --- |
| [`mage clean-cached-variables`](#mage-clean-cached-variables) | Remove stored block outputs: scheduled runs' partitions, and outputs of editor and mage run runs, older than the retention period or --older-than. |
| [`mage clean-old-logs`](#mage-clean-old-logs) | Remove run logs older than the project's log retention period (retention_period under logging_config in metadata.yaml, such as 7d), for one pipeline or all of them. Without a retention period nothing is removed. |
| [`mage create-spark-cluster`](#mage-create-spark-cluster) | Create EMR cluster for MageML project. |
| [`mage help`](#mage-help) | Show a command's reference: what it does, its usage, arguments and options, and examples with their output. Without a command, every command by group with its purpose. |

## mage clean-cached-variables

Remove stored block outputs: scheduled runs' partitions, and outputs of editor and mage run runs, older than the retention period or --older-than.

```text
mage clean-cached-variables [OPTIONS] PROJECT_PATH
```

| Argument or option | What it is |
| --- | --- |
| `PROJECT_PATH` | path of the MageML project to clean variables. (required) |
| `--pipeline-uuid` | uuid of the pipeline to clean. |
| `--older-than` | remove stored outputs older than this, such as 12h or 7d (0d removes all); the project's variables_retention_period by default. |
| `--dry-run, --no-dry-run` | list what would be removed, with sizes, and remove nothing. |

## mage clean-old-logs

Remove run logs older than the project's log retention period (retention_period under logging_config in metadata.yaml, such as 7d), for one pipeline or all of them. Without a retention period nothing is removed.

```text
mage clean-old-logs [OPTIONS] PROJECT_PATH
```

| Argument or option | What it is |
| --- | --- |
| `PROJECT_PATH` | path of the MageML project to clean old logs. (required) |
| `--pipeline-uuid` | uuid of the pipeline to clean. |

## mage create-spark-cluster

Create EMR cluster for MageML project.

```text
mage create-spark-cluster [OPTIONS] PROJECT_PATH
```

| Argument or option | What it is |
| --- | --- |
| `PROJECT_PATH` | path of the MageML project that contains the EMR config. (required) |

## mage help

Show a command's reference: what it does, its usage, arguments and options, and examples with their output. Without a command, every command by group with its purpose.

```text
mage help [OPTIONS] [command]...
```

| Argument or option | What it is |
| --- | --- |
| `COMMAND` | The command, such as run or workers list; none lists every command. |

**A command's reference in the terminal**

```bash
$ mage help workers list
mage workers list
The project's Python workers and whether each is prepared for its lock.
Usage: mage workers list [OPTIONS]
Options:
  --project, -p  path of the MageML project. (default .)
```
