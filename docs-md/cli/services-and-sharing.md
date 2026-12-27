# Services, exports and sharing

*Run pipelines without MageML, move them between projects, and share apps, reports and tables.*

Run pipelines without MageML, move them between projects, and share apps, reports and tables.

| Command | What it does |
| --- | --- |
| [`mage apps`](#mage-apps) | List a project's data apps (`apps/<name>/app.yaml`), or run one at `http://127.0.0.1:<port>/` until Ctrl+C, with dataset() reading the project's data. |
| [`mage export compare`](#mage-export-compare) | What changed between two exports of a service: MageML, Python and uv, the packages of uv.lock, the models and the files, from their manifest.json. For a change review. |
| [`mage export service`](#mage-export-service) | Export pipelines as a standalone Docker service: an HTTP API, schedules, run history and logs, without MageML. Writes a build context with a Dockerfile, compose.yaml and a README that shows how to run and call it. |
| [`mage export spark-stream`](#mage-export-spark-stream) | Export a streaming pipeline to run on Spark Structured Streaming without MageML: its plan, the runner that starts and watches the query, the worker code and a Dockerfile. |
| [`mage project-export`](#mage-project-export) | Export pipelines as one zip: each pipeline's folder (metadata.yaml, triggers.yaml, README), its blocks' files and the data contracts they name, with a manifest. io_config.yaml and secrets are not included. |
| [`mage project-import`](#mage-project-import) | Import pipelines exported with mage project-export. Each file is new, the same as the project's, or different. With skip, the project's pipelines stay as they are and the import stops if it would change a block file the project has. |
| [`mage promote`](#mage-promote) | Propose a pipeline to another environment (environments.yaml); it waits there for an approval unless that project does not ask for one. |
| [`mage promotions`](#mage-promotions) | List the promotions a project received, show one with its diff, or decide one. |
| [`mage reports`](#mage-reports) | List a project's reports (`reports/<name>/report.yaml`), show one's renders, or render one now. |
| [`mage service build`](#mage-service-build) | Writes the build to `.mage/build/<name>/` and updates `services/<name>/service.lock`. |
| [`mage service call`](#mage-service-call) | Runs a pipeline of the service and prints each block's status and the result. |
| [`mage service check`](#mage-service-check) | What would stop the service from building, and what to know about it. |
| [`mage service ci`](#mage-service-ci) | Writes a GitHub Actions workflow that checks pull requests and deploys by rule. |
| [`mage service deploy`](#mage-service-deploy) | Builds, deploys to the environment's target, waits for health, rolls back on failure. |
| [`mage service diff`](#mage-service-diff) | The service's files the repository changed since the deployed commit. |
| [`mage service export`](#mage-service-export) | Writes the build context to a folder, for a team that builds elsewhere. |
| [`mage service list`](#mage-service-list) | The project's services, their pipelines and where each is saved. |
| [`mage service logs`](#mage-service-logs) | A run's log, or with --engine the deployed engine's own log. |
| [`mage service migrate`](#mage-service-migrate) | Moves the services of pipeline_services.yaml to their own folders. |
| [`mage service models`](#mage-service-models) | Each model of the service: the version built, the registry's now, its challengers. |
| [`mage service new`](#mage-service-new) | Creates `services/<name>/` with service.yaml and a dev environment. |
| [`mage service promote`](#mage-service-promote) | Makes a model version the one the service embeds, records who did it and when in `services/<name>/promotions.yaml`, and with --env deploys it (with the checks and the rollback of `mage service deploy`). |
| [`mage service rollback`](#mage-service-rollback) | Runs the previous deployment of the environment again. |
| [`mage service rollout`](#mage-service-rollout) | A model rollout's state, or pause, resume, promote or roll it back. |
| [`mage service run`](#mage-service-run) | Runs the service on this machine's engine, without Docker, until Ctrl+C. |
| [`mage service runs`](#mage-service-runs) | The service's latest runs: status, source, duration and error. |
| [`mage service status`](#mage-service-status) | Per environment: what runs, its health, and whether it is the repository version. |
| [`mage service test`](#mage-service-test) | Runs the service's stream samples through its blocks, as deploy does first. |
| [`mage shares`](#mage-shares) | List the shares (shares.yaml) with their tables and recipients; `token` makes a recipient's token and prints its profile file (shown once); `revoke` removes a recipient's tokens. |
| [`mage spark-stream`](#mage-spark-stream) | Run a streaming pipeline on Spark Structured Streaming over Spark Connect: its Kafka source, Python stream blocks (by the engine's own worker code) and Kafka sink. Positions live in the checkpoint. Prints the query's progress until it fails or Ctrl-C stops it. |

## mage apps

List a project's data apps (`apps/<name>/app.yaml`), or run one at `http://127.0.0.1:<port>/` until Ctrl+C, with dataset() reading the project's data.

```text
mage apps [OPTIONS] PROJECT_PATH [NAME]
```

| Argument or option | What it is |
| --- | --- |
| `PROJECT_PATH` | path of the MageML project; the current folder when it is left out. (required) |
| `NAME` | an app, to run it. |
| `--port` | the port to run the app on, at 127.0.0.1. (default `8600`) |

**The project's data apps**

```bash
$ mage apps demo
No apps: add apps/<name>/app.yaml and app.py.
```

## mage export compare

What changed between two exports of a service: MageML, Python and uv, the packages of uv.lock, the models and the files, from their manifest.json. For a change review.

```text
mage export compare [OPTIONS] OLD NEW
```

| Argument or option | What it is |
| --- | --- |
| `OLD` | the earlier export folder. (required) |
| `NEW` | the later export folder. (required) |

## mage export service

Export pipelines as a standalone Docker service: an HTTP API, schedules, run history and logs, without MageML. Writes a build context with a Dockerfile, compose.yaml and a README that shows how to run and call it.

```text
mage export service [OPTIONS] PROJECT_PATH [PIPELINES]...
```

| Argument or option | What it is |
| --- | --- |
| `PROJECT_PATH` | path of the MageML project; the current folder when it is left out. (required) |
| `PIPELINES` | uuids of the pipelines to export; optional with --service. |
| `--out, -o` | directory for the Docker build context. (required) |
| `--name` | service name; defaults to the pipeline. |
| `--max-runs` | runs of each pipeline at once; defaults to the pipeline setting or 1. |
| `--build, --no-build` | also build the Docker image. |
| `--tag` | image tag for --build; defaults to the name. |
| `--force, --no-force` | replace a non-empty output directory. |
| `--model, -m` | an MLflow model to embed, NAME=URI (models:/name/3, models:/name@alias, `runs:/<run id>/model`); repeat for more. Calls to load_model("name", uri="...") in the blocks are found without it. (default `[]`) |
| `--include, -i` | a project file or folder to put in the image, such as a model the blocks load by a computed path; repeat for more. Paths named in the blocks are found without it. (default `[]`) |
| `--service, -s` | a service saved in the project (`services/<name>/service.yaml`, the Services page): its pipelines, settings and included files. |
| `--platform` | platforms to build for with --build, such as linux/amd64,linux/arm64; uses docker buildx. Several platforms need --push. |
| `--push` | with --build, push the image to the registry its --tag names, such as icr.io/team/scoring:1.0 or docker.io/team/scoring:1.0; log in first. |

## mage export spark-stream

Export a streaming pipeline to run on Spark Structured Streaming without MageML: its plan, the runner that starts and watches the query, the worker code and a Dockerfile.

```text
mage export spark-stream [OPTIONS] PROJECT_PATH PIPELINE_UUID OUTPUT
```

| Argument or option | What it is |
| --- | --- |
| `PROJECT_PATH` | path of the MageML project; the current folder when it is left out. (required) |
| `PIPELINE_UUID` | uuid of the streaming pipeline. (required) |
| `OUTPUT` | the folder to write. (required) |

## mage project-export

Export pipelines as one zip: each pipeline's folder (metadata.yaml, triggers.yaml, README), its blocks' files and the data contracts they name, with a manifest. io_config.yaml and secrets are not included.

```text
mage project-export [OPTIONS] PROJECT_PATH OUTPUT
```

| Argument or option | What it is |
| --- | --- |
| `PROJECT_PATH` | path of the MageML project; the current folder when it is left out. (required) |
| `OUTPUT` | the zip to write. (required) |
| `--pipelines` | pipelines to export, comma separated; all if empty. |

**Export every pipeline as one zip**

```bash
$ mage project-export demo demo-pipelines.zip
Wrote demo-pipelines.zip (2,843 bytes).
```

## mage project-import

Import pipelines exported with mage project-export. Each file is new, the same as the project's, or different. With skip, the project's pipelines stay as they are and the import stops if it would change a block file the project has.

```text
mage project-import [OPTIONS] PROJECT_PATH ARCHIVE
```

| Argument or option | What it is |
| --- | --- |
| `PROJECT_PATH` | path of the MageML project; the current folder when it is left out. (required) |
| `ARCHIVE` | a zip made by mage project-export. (required) |
| `--mode` | skip: leave pipelines the project has; replace: overwrite them. (default `skip`) |
| `--dry-run, --no-dry-run` | print what would change, and write nothing. |

## mage promote

Propose a pipeline to another environment (environments.yaml); it waits there for an approval unless that project does not ask for one.

```text
mage promote [OPTIONS] PROJECT_PATH PIPELINE_UUID
```

| Argument or option | What it is |
| --- | --- |
| `PROJECT_PATH` | path of the MageML project to promote from. (required) |
| `PIPELINE_UUID` | the pipeline to promote. (required) |
| `--to` | the environment, as named in environments.yaml. (required) |
| `--note` | what the change is, for whoever approves it. |

## mage promotions

List the promotions a project received, show one with its diff, or decide one.

```text
mage promotions [OPTIONS] PROJECT_PATH [PROMOTION_ID]
```

| Argument or option | What it is |
| --- | --- |
| `PROJECT_PATH` | path of the MageML project promoted to. (required) |
| `PROMOTION_ID` | a promotion, to show or decide. |
| `--pipeline` | only this pipeline's promotions. |
| `--diff, --no-diff` | print each file's diff. |
| `--approve, --no-approve` | write the promoted files. |
| `--reject, --no-reject` | write nothing. |
| `--rollback, --no-rollback` | write back what an applied promotion replaced. |
| `--comment` | why, kept with the decision. |

## mage reports

List a project's reports (`reports/<name>/report.yaml`), show one's renders, or render one now.

```text
mage reports [OPTIONS] PROJECT_PATH [NAME]
```

| Argument or option | What it is |
| --- | --- |
| `PROJECT_PATH` | path of the MageML project; the current folder when it is left out. (required) |
| `NAME` | a report, to show its renders. |
| `--render, --no-render` | render the report now and wait for it. |

**The project's reports**

```bash
$ mage reports demo
No reports: add reports/<name>/report.yaml and a notebook or .qmd.
```

## mage service build

Writes the build to `.mage/build/<name>/` and updates `services/<name>/service.lock`.

```text
mage service build [OPTIONS] NAME
```

| Argument or option | What it is |
| --- | --- |
| `NAME` |   (required) |
| `--project, -p` | path of the MageML project; also the first argument. (default `.`) |
| `--image` | also build the Docker image. |
| `--tag` | image tag; defaults to the service name. |
| `--platform` | platforms to build for with --build, such as linux/amd64,linux/arm64; uses docker buildx. Several platforms need --push. |
| `--push` | with --build, push the image to the registry its --tag names, such as icr.io/team/scoring:1.0 or docker.io/team/scoring:1.0; log in first. |
| `--allow-breaking` | accept a change to a declared output that breaks its consumers; the reason is recorded in service.lock. |

## mage service call

Runs a pipeline of the service and prints each block's status and the result.

```text
mage service call [OPTIONS] NAME [PIPELINE]
```

| Argument or option | What it is |
| --- | --- |
| `NAME` |   (required) |
| `PIPELINE` | the pipeline; optional when the service has one. |
| `--env` | a deployed environment; without it, the local `mage service run`. |
| `--project, -p` | path of the MageML project; also the first argument. (default `.`) |
| `--var` | a run variable (JSON values allowed); repeatable. (default `[]`) |
| `--block` | the block whose output to print; the last one with an output by default. |
| `--wait` | seconds to wait for the run. (default `120`) |

## mage service check

What would stop the service from building, and what to know about it.

```text
mage service check [OPTIONS] [NAME]
```

| Argument or option | What it is |
| --- | --- |
| `NAME` |   |
| `--project, -p` | path of the MageML project; also the first argument. (default `.`) |
| `--affected` | check the services that changed files touch, for CI. |
| `--base` | with --affected, the Git ref the changes are against. (default `origin/main`) |
| `--locked` | also fail when service.lock is not the build's, for CI. |
| `--tests` | also run the service tests, as deploy does first. |

## mage service ci

Writes a GitHub Actions workflow that checks pull requests and deploys by rule.

```text
mage service ci [OPTIONS]
```

| Argument or option | What it is |
| --- | --- |
| `--project, -p` | path of the MageML project; also the first argument. (default `.`) |
| `--deploy` | deploy the services that define ENV on a push to BRANCH or a tag; repeatable. (default `[]`) |
| `--promote` | ENV's rule deploys the image SOURCE runs instead of building; repeatable. (default `[]`) |
| `--force, --no-force` | replace the workflow. |

## mage service deploy

Builds, deploys to the environment's target, waits for health, rolls back on failure.

```text
mage service deploy [OPTIONS] NAME
```

| Argument or option | What it is |
| --- | --- |
| `NAME` |   (required) |
| `--env` | the environment to deploy to. (required) |
| `--project, -p` | path of the MageML project; also the first argument. (default `.`) |
| `--timeout` | seconds to wait for the service to be healthy. (default `120`) |
| `--allow-uncommitted` | deploy uncommitted changes; the reason is recorded on the deployment. |
| `--if-changed` | do nothing when the environment already runs this lock with these values. |
| `--from` | promote: deploy the image ENV runs, tested there, without building. |
| `--allow-breaking` | accept a change to a declared output that breaks its consumers; the reason is recorded in service.lock. |
| `--skip-tests` | deploy without running the service tests; the reason is recorded. |
| `--savepoint, --no-savepoint` | take a savepoint of the running deployment's Kafka streams first. (default `True`) |

## mage service diff

The service's files the repository changed since the deployed commit.

```text
mage service diff [OPTIONS] NAME
```

| Argument or option | What it is |
| --- | --- |
| `NAME` |   (required) |
| `--env` | the environment to deploy to. (required) |
| `--project, -p` | path of the MageML project; also the first argument. (default `.`) |

## mage service export

Writes the build context to a folder, for a team that builds elsewhere.

```text
mage service export [OPTIONS] NAME
```

| Argument or option | What it is |
| --- | --- |
| `NAME` |   (required) |
| `--out, -o` | folder for the build context. (required) |
| `--force, --no-force` | replace a non-empty folder. |
| `--project, -p` | path of the MageML project; also the first argument. (default `.`) |

## mage service list

The project's services, their pipelines and where each is saved.

```text
mage service list [OPTIONS]
```

| Argument or option | What it is |
| --- | --- |
| `--project, -p` | path of the MageML project; also the first argument. (default `.`) |
| `--env` | only the services that define this environment. |
| `--json` | as JSON, for CI. |

**The services saved in the project**

```bash
$ mage service list -p demo
No services yet. Create one with: mage service new <name> --pipelines <uuid>
```

## mage service logs

A run's log, or with --engine the deployed engine's own log.

```text
mage service logs [OPTIONS] NAME
```

| Argument or option | What it is |
| --- | --- |
| `NAME` |   (required) |
| `--env` | a deployed environment; without it, the local `mage service run`. |
| `--project, -p` | path of the MageML project; also the first argument. (default `.`) |
| `--run` | the run; the latest by default. |
| `--block` | only this block's lines. |
| `--tail` | only the last lines. |
| `--engine` | the engine's own log (start-up, schedules, streams). |
| `--follow, -f` | with --engine, keep printing. |

## mage service migrate

Moves the services of pipeline_services.yaml to their own folders.

```text
mage service migrate [OPTIONS]
```

| Argument or option | What it is |
| --- | --- |
| `--project, -p` | path of the MageML project; also the first argument. (default `.`) |

## mage service models

Each model of the service: the version built, the registry's now, its challengers.

```text
mage service models [OPTIONS] NAME
```

| Argument or option | What it is |
| --- | --- |
| `NAME` |   (required) |
| `--project, -p` | path of the MageML project; also the first argument. (default `.`) |

## mage service new

Creates `services/<name>/` with service.yaml and a dev environment.

```text
mage service new [OPTIONS] NAME
```

| Argument or option | What it is |
| --- | --- |
| `NAME` | service name: lowercase letters, digits and -. (required) |
| `--pipelines` | pipeline uuids, separated by commas. (required) |
| `--description` | what the service does. |
| `--project, -p` | path of the MageML project; also the first argument. (default `.`) |

## mage service promote

Makes a model version the one the service embeds, records who did it and when in `services/<name>/promotions.yaml`, and with --env deploys it (with the checks and the rollback of `mage service deploy`).

```text
mage service promote [OPTIONS] NAME
```

| Argument or option | What it is |
| --- | --- |
| `NAME` |   (required) |
| `--model` | the model, by its name in service.yaml. (required) |
| `--challenger` | promote this challenger's version. |
| `--version` | promote this version. |
| `--move-alias` | move the uri's alias to the version in the registry. |
| `--reason` | recorded with it. |
| `--env` | then build, test and deploy to this environment. |
| `--project, -p` | path of the MageML project; also the first argument. (default `.`) |

## mage service rollback

Runs the previous deployment of the environment again.

```text
mage service rollback [OPTIONS] NAME
```

| Argument or option | What it is |
| --- | --- |
| `NAME` |   (required) |
| `--env` | the environment to deploy to. (required) |
| `--project, -p` | path of the MageML project; also the first argument. (default `.`) |

## mage service rollout

A model rollout's state, or pause, resume, promote or roll it back.

```text
mage service rollout [OPTIONS] NAME [ACTION] [MODEL]
```

| Argument or option | What it is |
| --- | --- |
| `NAME` |   (required) |
| `ACTION` | status, or pause, resume, promote or rollback. |
| `MODEL` | the model; every one for status. |
| `--env` | a deployed environment; without it, the local `mage service run`. |
| `--project, -p` | path of the MageML project; also the first argument. (default `.`) |

## mage service run

Runs the service on this machine's engine, without Docker, until Ctrl+C.

```text
mage service run [OPTIONS] NAME
```

| Argument or option | What it is |
| --- | --- |
| `NAME` |   (required) |
| `--project, -p` | path of the MageML project; also the first argument. (default `.`) |
| `--env` | the environment whose values to use. (default `dev`) |
| `--port` | the port of the service API. (default `6790`) |
| `--reload` | start it again, from a new build, when its files change. |

## mage service runs

The service's latest runs: status, source, duration and error.

```text
mage service runs [OPTIONS] NAME
```

| Argument or option | What it is |
| --- | --- |
| `NAME` |   (required) |
| `--env` | a deployed environment; without it, the local `mage service run`. |
| `--project, -p` | path of the MageML project; also the first argument. (default `.`) |
| `--pipeline` | only this pipeline's runs. |
| `--status` | queued, running, completed, failed or cancelled. |
| `--limit` | the most recent runs to show. (default `20`) |

## mage service status

Per environment: what runs, its health, and whether it is the repository version.

```text
mage service status [OPTIONS] [NAME]
```

| Argument or option | What it is |
| --- | --- |
| `NAME` |   |
| `--project, -p` | path of the MageML project; also the first argument. (default `.`) |

## mage service test

Runs the service's stream samples through its blocks, as deploy does first.

```text
mage service test [OPTIONS] NAME
```

| Argument or option | What it is |
| --- | --- |
| `NAME` |   (required) |
| `--project, -p` | path of the MageML project; also the first argument. (default `.`) |

## mage shares

List the shares (shares.yaml) with their tables and recipients; `token` makes a recipient's token and prints its profile file (shown once); `revoke` removes a recipient's tokens.

```text
mage shares [OPTIONS] PROJECT_PATH [ACTION] [SHARE] [RECIPIENT]
```

| Argument or option | What it is |
| --- | --- |
| `PROJECT_PATH` | path of the MageML project; the current folder when it is left out. (required) |
| `ACTION` | token or revoke. |
| `SHARE` | the share, as in shares.yaml. |
| `RECIPIENT` | a recipient of the share. |
| `--days` | how long a new token lasts. (default `365`) |
| `--endpoint` | the server address recipients reach, ending in /delta-sharing (default: MAGE_PUBLIC_HOST/delta-sharing). |
| `--output` | write the profile file here. |

**The tables shared from the project**

```bash
$ mage shares demo
No shares: add shares.yaml (see the Delta Sharing docs).
```

## mage spark-stream

Run a streaming pipeline on Spark Structured Streaming over Spark Connect: its Kafka source, Python stream blocks (by the engine's own worker code) and Kafka sink. Positions live in the checkpoint. Prints the query's progress until it fails or Ctrl-C stops it.

```text
mage spark-stream [OPTIONS] PROJECT_PATH PIPELINE_UUID
```

| Argument or option | What it is |
| --- | --- |
| `PROJECT_PATH` | path of the MageML project; the current folder when it is left out. (required) |
| `PIPELINE_UUID` | uuid of the streaming pipeline. (required) |
| `--remote` | the Spark Connect server, sc://host:15002. (required) |
| `--checkpoint` | where Spark keeps the positions: a durable path it writes. (required) |
| `--env` | a variable the settings read, as NAME=value; repeatable. (default `[]`) |
| `--check` | say what differs, then stop. |
| `--every` | seconds between progress lines. (default `10`) |
