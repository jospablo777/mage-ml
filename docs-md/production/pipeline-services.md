# Pipeline services: run pipelines without Mage

*Export pipelines as a standalone Docker service with an HTTP API, schedules, run history, logs, metrics, secrets and embedded ML models.*

A pipeline service is a Docker image that runs one pipeline, or several, without Mage: no
web server, no scheduler, no metadata database. It starts in under a second and gives you:

- an HTTP API to start runs and read their outcome, block by block;
- the pipelines' schedules;
- a run history that survives restarts, and every line the blocks print;
- Prometheus metrics and a health check;
- retries, timeouts and cancellation, as configured in Mage;
- secrets from the environment, files, IBM Cloud Secrets Manager, AWS Secrets Manager and
  Parameter Store;
- ML models from MLflow, embedded in the image.

You build pipelines in Mage as always, then ship them where they need to run: next to an
application, in a Kubernetes cluster, on IBM Cloud Code Engine or AWS ECS.

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="../../docs/images/diagrams/pipeline-service.dark.svg">
  <img src="../../docs/images/diagrams/pipeline-service.light.svg" alt="Pipelines built in MageML are exported to a build context, built into a Docker image and run by the service" />
</picture>

## 1. Export

From the app: right-click a pipeline in the pipelines list, or open **File** in the editor,
and choose **Export as service**; or open **Services** in the left menu to save a service
and check its configuration first (see [Services in the app](services-page.md)).
From a terminal:

```bash
mage export service path/to/project sales_pipeline --out ./sales-service
```

The command reads the project and writes a Docker build context to `./sales-service`. It
prints a report: the blocks, the triggers, the project files it copied, the Python packages
the image needs and the environment variables the code reads. Several pipelines go in one
service by listing them:

```bash
mage export service path/to/project load_orders score_orders --out ./orders-service --name orders
```

A service saved on the Services page or with `mage service new`, in
`services/<name>/service.yaml`, exports by name, with its after-run triggers and settings
([Services page](services-page.md)):

```bash
mage export service path/to/project --service shop-live --out ./shop-live
```

`--build` also builds the image. `--platform linux/amd64,linux/arm64` builds for other
chips with `docker buildx`, and `--push` pushes it to the registry its `--tag` names (log in
first; several platforms need `--push`). An image with IBM MQ's client or Db2's (`ibm_db`)
builds for `linux/amd64` only, since IBM publishes them for nothing else; the export's notes
say so, and its manifest, README and GitHub workflow name that platform alone:

```bash
mage export service path/to/project --service shop-live --out ./shop-live \
  --build --platform linux/amd64,linux/arm64 --push --tag icr.io/ml-team/shop-live:1.0
```

What the export takes:

| From the project | In the service |
| --- | --- |
| The blocks of the selected pipelines | Their files, unchanged |
| Modules the blocks import (`from my_project.utils.x import y`) | Those modules, found by following imports |
| `io_config.yaml`, `requirements.txt` | Copied; values are never resolved at export |
| Retries and timeouts of blocks, pipelines and the project | Applied the same way |
| Triggers in `triggers.yaml` and in Mage's database | Schedules and API triggers |
| Python packages | Only those the blocks' imports load, pinned to your Mage environment's versions |
| MLflow models the blocks load | Their files and metadata (see [Models](#models)) |

Python, [R](../guides/blocks/r-blocks.md), [Rust](../guides/blocks/rust-blocks.md) and
[SQL](../guides/blocks/sql-blocks.md) blocks are supported.

- **Rust** blocks are compiled when the image builds, into one binary for all of them
  (`bin/mage-blocks`), so the service runs native code and needs no Rust installation. One
  binary instead of one per block keeps the image small (Polars is linked once, about
  75 MB) and loads once per run. The export brings `rust/Cargo.lock` up to date for the
  exported blocks and keeps the locked versions, so the image builds the crates you ran.
  A Rust block that connects with its io_config profile (`mage::postgres`) gets it from
  the service, which fills in `env_var()` and `mage_secret_var()` from its environment
  for each run; set those variables as for Python blocks.
- **R** blocks run with Mage's R runner and the project's rv environment: the image
  installs R 4.6 and the packages `rv.lock` pins, so the export needs that lock file
  (`mage r init`, then `mage r sync`). Packages install from binaries where Posit has them,
  as on amd64; on arm64 some build from source, which makes the first build slow. An
  image with R blocks is based on Debian trixie and is larger.

- **SQL** blocks on PostgreSQL, MySQL, DuckDB, ClickHouse, Trino, BigQuery, Snowflake,
  Redshift, Db2, Druid and SQL Server run as in a Mage pipeline
  run: upstream outputs that the
  query reads as `{{ df_1 }}` are written to tables first (the table of an upstream SQL
  block on the same database is used directly), the query is rendered with the run's
  variables, `variables()`, `env_var()` and `mage_secret_var()`, and the result is created
  as the block's table by its export write policy, or the statements run as they are with
  raw SQL. The integration tests compare every table these pipelines leave, column by
  column, with Mage's. No BigQuery, Snowflake or Redshift runs in the tests: their blocks are
  compared with Mage's over stand-ins for the clients on DuckDB, request by request and row
  by row. Druid takes queries only, as in Mage, so its blocks run with raw SQL on; a Druid
  block that would write its table stops the export with that reason.
  SQL Server blocks connect with pymssql (install `mage-ml[mssql]` before exporting), whose
  wheels carry FreeTDS, so the image needs no ODBC driver; the profile's `MSSQL_DRIVER` is
  not used there. Their SQL runs on Babelfish for PostgreSQL in the tests, which speaks
  SQL Server's protocol; writing upstream frames goes through SQLAlchemy, whose connection
  Babelfish does not support, and is compared with Mage's over a stand-in.

Blocks the service cannot run stop the export with the block named and the reason, so
nothing silently disappears: sensors, dynamic blocks, callbacks, conditional blocks written
in R or Rust, SQL blocks on other databases (Pinot and others), SQL blocks that use `block_output()`, and blocks that read their upstream with
chunk or batch settings are not supported yet. Chart, markdown and scratchpad blocks are
notebook only and are left out.

A block's [data contract](../guides/blocks/data-contracts.md) goes into the service, and the
engine checks the block's output against it after every run, with the checker MageML uses:
`fail` fails the block without retries, `warn` logs the broken rules. The report is kept
next to the output as `contract.json`. A contract the block pins to another version stops
the export. A block's [monitors](../guides/pipelines/monitoring.md) run after it the same way,
compared with the service's earlier runs; their results are in the run log and `/metrics`
([details](../guides/pipelines/monitoring.md#in-exported-services)).

## 2. Build and run

```bash
cd sales-service
docker build -t sales-service .
docker run --rm -p 8080:8080 \
  -e MAGE_SERVICE_TOKEN=change-me \
  --env-file .env \
  -v sales-service-data:/var/lib/mage-service \
  sales-service
```

`.env.example` lists every variable the code reads; copy it to `.env` and fill it in.
`docker compose up --build` does the same with `compose.yaml`.

To run a pipeline once and exit, for a cron job, a Kubernetes Job or a CI step:

```bash
docker run --rm --env-file .env sales-service run sales_pipeline --var day=2026-10-09
```

The exit code is 0 when every block completes and 1 otherwise, and the run prints a table
of its blocks with their durations and errors on stdout, or the run as JSON with `--json`;
the logs go to stderr, so the output can be piped.

## 3. Call it

Every call needs the token: `Authorization: Bearer <token>`. A service that other hosts can
reach does not start without `MAGE_SERVICE_TOKEN`; one listening only on 127.0.0.1 makes a
token and writes it to `service-token` in its data directory, readable only by its user. The
token never appears in the log.

```bash
# The token you started the service with, such as one from: openssl rand -hex 32
export TOKEN=...
# Start a run and wait up to 10 minutes for its outcome:
curl -X POST -H "Authorization: Bearer $TOKEN" -H 'Content-Type: application/json' \
  "http://localhost:8080/v1/pipelines/sales_pipeline/runs?wait=600" \
  -d '{"variables": {"day": "2026-10-09"}, "idempotency_key": "sales-2026-10-09"}'
```

The response holds the run's status and each block's status, attempts, duration, error and
outputs. With an `idempotency_key`, sending the same request again returns the first run
instead of starting another, so a client can retry safely. When the first run failed or
was cancelled, the same request starts a new run, which names the first in `retry_of`:
retrying is how a failed run is run again. A run fails when the instance running it stops
or is killed, so a block can run again after it had written part of its output: make its
writes idempotent (replace a partition, upsert by key) when a client retries.

With `&output=<block>`, the response also carries that block's output once the run
completes: a list or dict as it is, and a DataFrame of up to 8 MB as JSON rows, whether a
Python, R or Rust block made it. A larger frame comes as `output_url`. This is how a
service answers [inference requests](../guides/pipelines/model-inference.md).

| Endpoint | |
| --- | --- |
| `POST /v1/pipelines/{id}/runs` | Start a run; `?wait=SECONDS` returns when it ends, `&output=BLOCK` with that block's output |
| `GET /v1/runs?pipeline=&status=&limit=` | Runs, newest first |
| `GET /v1/runs/{id}` | One run with its blocks |
| `GET /v1/runs/{id}/logs?block=&tail=&format=text` | Everything the blocks printed |
| `GET /v1/runs/{id}/output?block=&index=&format=json` | A block's output: JSON, an Arrow IPC file, Parquet or NumPy; `format=json` gives a frame as JSON rows |
| `POST /v1/runs/{id}/cancel` | Cancel a queued or running run |
| `GET /v1/pipelines` | The pipelines, their blocks and triggers |
| `GET /v1/models` | Embedded models and their MLflow metadata |
| `GET /v1/rollouts` | Each model rollout's settings, state and history, and its current step's statistics |
| `POST /v1/rollouts/{model}/{action}` | Pause, resume, promote or roll back a rollout |
| `GET /v1/snapshot` | Counts, durations, triggers and monitor results per pipeline |
| `POST /v1/control` | Pause, resume, change a pipeline's concurrency |
| `POST /v1/streams/{pipeline}/messages` | Messages for a stream with a webhook source; answered once its sinks took them ([webhooks](stream-services.md#webhooks)) |
| `GET /v1/streams` | Each stream's state, message counts, acknowledged positions, lag per partition and last error |
| `GET /v1/streams/{pipeline}` | One stream's status, with the last minute of rates and lag, each block's messages in and out, batches, errors and p50 and p95 time per batch, and a change capture source's initial copy table by table (`copy`) |
| `GET /metrics` | Prometheus metrics, including `mage_service_stream_lag_messages` per stream and partition (scale on it); no token needed |
| `GET /healthz` | Health; no token needed. 503 while the service stops, and when a stream stopped on an error (`stopped_streams` names each with its error), so an orchestrator restarts the service and the stream reads on from its last commit; `MAGE_SERVICE_HEALTH_STREAMS=off` keeps it 200. With `MAGE_SERVICE_EXIT_ON_STREAM_FAILURE=on` the service stops itself, exit code 1, when a stream stops (MageML sets it for triggered runs) |

`MAGE_SERVICE_READ_TOKEN` sets a second token that can read runs, logs and the snapshot but
cannot start, cancel or change anything; give it to dashboards and monitoring.

## Watch it from a terminal

`mage-console` is a terminal dashboard for a running service, included in every image:

```bash
docker exec -it sales-service mage-console
```

Per pipeline it shows succeeded, failed, running and queued runs, run durations with their
p95, throughput, the recent runs with their errors and the embedded models. It is
read-only unless started with `--allow-control`, which enables pause, resume and
concurrency changes checked against the pipeline's settings revision. See
[Service console](service-console.md) for the panels, keys and options.

## Schedules

The service carries the pipelines' time triggers, but it runs them only with
`MAGE_SERVICE_SCHEDULES=on`. That way a service built next to a running Mage does not run
the same schedule twice; turn it on when the service takes over. Its log says so at start,
and the snapshot shows each trigger's next run.

Each occurrence runs once, even across restarts, and one service owns the schedules at a
time when several share a data volume. Occurrences missed while the service was stopped
are not run; `skip_if_previous_running` is honored.

## After-run triggers

A pipeline can start when a run of another pipeline ends: features, then scoring; a load,
then its checks. These are MageML triggers of type `after_run`, made on the pipeline's
Triggers page (**After another pipeline**), on the Services page, or in `triggers.yaml`:

```yaml
triggers:
- name: after_live_traffic
  schedule_type: after_run
  status: active
  settings:
    after_pipeline: live_traffic
    after_status: completed   # completed (the default), failed or any
```

MageML runs them (see [Triggers](../orchestration/triggers/triggering-pipelines.md#after-run-triggers)),
and a service runs them for the pipelines it holds:

- The run starts as soon as the earlier run ends, with the trigger's variables. Its source
  is `after:<pipeline>`, so the run history shows what started it.
- Each earlier run starts one run, also when the service restarts while it runs.
- They work with `MAGE_SERVICE_SCHEDULES` off: they follow runs of the service, however
  those started.
- `skip_if_previous_running: true` in the settings skips the run while the pipeline still
  has one queued or running.
- A trigger that follows a pipeline left out of the service is left out, with a note.
  Triggers that start each other in a loop stop the export; MageML refuses them too.

## Configuration and secrets

The export lists the environment variables the code reads, in `io_config.yaml`
(`env_var('X')`) and in the blocks (`os.getenv`, `os.environ`, `mage_secret_var`). Every
variable of `io_config.yaml` is marked secret: hosts, users, databases and ports are
connection settings as much as passwords are. Those of a profile the exported code names,
such as `ConfigFileLoader(path, 'warehouse')` or a SQL block's profile, are required;
those of profiles no exported block uses are listed as optional, with a note. Elsewhere,
names that look secret (`PASSWORD`, `TOKEN`, `KEY`, `SECRET`) are marked secret, and
`os.environ['X']` is required.

`io_config.yaml` goes into the image as it is, with its `env_var` templates, and resolves
at run time from the container's environment, as in Mage. A CI/CD pipeline that injects
`POSTGRES_HOST_WAREHOUSE` into the container gives a block that loads the `warehouse` profile
its `POSTGRES_HOST`, with no change to the project. The generated `deploy/kubernetes.yaml`
lists the variables the container needs and sets `MAGE_SERVICE_STRICT_ENV=on`, so a pod
missing a required one stops at start with their names instead of failing on its first
connection. `mage-service env` shows which are set:

```bash
docker run --rm --env-file .env sales-service env
```

The service takes values from several places; a variable set directly always wins.

| Source | How |
| --- | --- |
| Environment | `-e NAME=value`, `--env-file`, Kubernetes `secretKeyRef`, ECS `secrets`, Code Engine `--env-from-secret` |
| A secret file | `NAME_FILE=/run/secrets/name` sets `NAME` from the file, for the variables the code reads, `MAGE_SECRET_*`, the service tokens and the cloud credentials; other `*_FILE` variables such as `SSL_CERT_FILE` are left to their tools. Files over 128 KiB are refused |
| A directory of secret files | `MAGE_SERVICE_SECRETS_DIR=/run/secrets`: one variable per file |
| A secrets provider | `MAGE_SERVICE_SECRETS`, read at start (below) |

`MAGE_SERVICE_SECRETS` lists secrets to fetch, one per comma or line:
`[NAME=]provider:reference[#field]`.

```bash
MAGE_SERVICE_SECRETS='PGPASSWORD=ibm:3f1c...e2, PGUSER=ibm:3f1c...e2#username, API_KEY=file:/run/keys/api'
MAGE_SERVICE_SECRETS='aws:prod/db, API_KEY=aws-ssm:/scoring/api-key'
```

| Provider | Reference | Settings |
| --- | --- | --- |
| `aws` | An AWS Secrets Manager secret name or ARN | `AWS_REGION` (or the ARN's region) and AWS credentials (below) |
| `aws-ssm` | An AWS Systems Manager parameter name, such as `/app/key` | The same; SecureString parameters are decrypted |
| `azure` | An Azure Key Vault secret name, or `https://<vault>.vault.azure.net/secrets/<name>[/<version>]` | `AZURE_KEY_VAULT_URL` and Azure credentials (below) |
| `gcp` | A Google Cloud Secret Manager secret, or `projects/<p>/secrets/<s>[/versions/<v>]` | `GOOGLE_CLOUD_PROJECT` (or the credentials' project) and Google credentials (below) |
| `ibm` | An IBM Cloud Secrets Manager secret id | `MAGE_SERVICE_IBM_SECRETS_MANAGER_URL`, and `IBM_CLOUD_API_KEY` or a Code Engine trusted profile (`MAGE_SERVICE_IBM_TRUSTED_PROFILE`) |
| `file` | A path | none |

The secret functions of `io_config.yaml`, `aws_secret_var`, `azure_secret_var`,
`gcp_secret_var` and `ibm_secret_var`, need no list: the export writes each secret they read
into the manifest, and the service fetches it at start-up with the provider's settings and
credentials. A variable set in the environment, or mapped in `MAGE_SERVICE_SECRETS`, wins.

An IBM arbitrary secret gives its payload, a username and password secret its password
(`#username` for the user), an IAM credentials secret its API key. A key-value secret
listed without a name sets one variable per key.

An AWS secret gives its string. `#key` picks one key of a JSON secret, such as the
`username` of an RDS secret, and a JSON secret listed without a name sets one variable per
key. The service finds AWS credentials as the AWS SDKs do, so on AWS no key is stored:

1. `AWS_ACCESS_KEY_ID`, `AWS_SECRET_ACCESS_KEY` and `AWS_SESSION_TOKEN`;
2. EKS IAM roles for service accounts (`AWS_ROLE_ARN`, `AWS_WEB_IDENTITY_TOKEN_FILE`);
3. ECS task roles and EKS Pod Identity (the container credentials endpoint);
4. the EC2 instance profile.

The role needs `secretsmanager:GetSecretValue` or `ssm:GetParameter` on the secrets it
reads, and `kms:Decrypt` when a customer managed key encrypts them.
`AWS_ENDPOINT_URL_SECRETS_MANAGER`, `AWS_ENDPOINT_URL_SSM` and `AWS_ENDPOINT_URL` point the
requests at a VPC endpoint.

An Azure secret gives its value; `#key` picks one key of a JSON value. Credentials come as
the Azure SDKs' `DefaultAzureCredential` finds them: a client secret (`AZURE_TENANT_ID`,
`AZURE_CLIENT_ID`, `AZURE_CLIENT_SECRET`), an AKS workload identity
(`AZURE_FEDERATED_TOKEN_FILE`), or a managed identity (App Service, Container Apps, VMs).
The identity needs the Key Vault Secrets User role.

A Google Cloud secret gives its latest version's payload; `#key` picks one key of a JSON
payload. Credentials come as Google's application default credentials: a service account key
or authorized user file in `GOOGLE_APPLICATION_CREDENTIALS`, or the metadata server on GKE,
Cloud Run and Compute Engine. The account needs the Secret Manager Secret Accessor role.

Platforms that inject secrets themselves need no provider: ECS task definition `secrets`,
Kubernetes `secretKeyRef` and the Secrets Store CSI driver (with `MAGE_SERVICE_SECRETS_DIR`)
set the variables before the service starts.

Secret values, and every value read from a file or a provider, are replaced by `***` in
logs and stored errors. Mage secrets read with `mage_secret_var('name')` come from
`MAGE_SECRET_<NAME>`. With `MAGE_SERVICE_STRICT_ENV=on`, the service refuses to start while
a variable the code requires is missing.

## Models

A service makes an ML service out of a pipeline. The pipeline can consume raw data, turn
it into features and pass them straight to the model for quick inference, or read the
features from a [feature store](#feature-stores-and-apis) you already run. You deploy it
like any other service and monitor it with its runs, logs and metrics.

A block that loads its model with Mage's helper runs the same code in Mage and in the
service:

```python
from mage_ai.pipeline_services.models import load_model

@transformer
def score(orders, *args, **kwargs):
    model = load_model('churn', uri='models:/churn@champion')
    return orders.assign(churn=model.predict(orders))
```

In Mage, `load_model` downloads the model from MLflow (`MLFLOW_TRACKING_URI`) once per
process. At export, Mage finds these calls, downloads each model with its metadata (registry
version, run, params, metrics, flavors, signature) and puts it in the image, with the
model's Python requirements. In the service the same call loads the embedded copy: the
service never calls MLflow and always runs the version it was built with. `model_path()`
returns the model's files, for frameworks you load yourself; `model_metadata()` returns its
metadata, which `GET /v1/models` also serves.

Models loaded another way can be embedded with `--model`:

```bash
mage export service project scoring --out ./scoring --model churn=models:/churn/7
```

### Choose the models of a saved service

A saved service names its models and the registry they come from, so every export embeds
the same ones. The Services page sets them under **Models in the image**; the file holds:

```yaml
services:
  churn-scoring:
    pipelines: [daily_features, churn_scoring]
    model_registry: http://mlflow.ml.svc:5000
    models:
      - name: churn                                   # the name blocks load it by
        uri: models:/churn-classifier@champion
```

- `uri` is a registered model with an alias (`models:/name@champion`) or a version
  (`models:/name/10`), or any URI MLflow can download: `runs:/<run id>/model`, `s3://`,
  `gs://`, `https://`.
- The check resolves each alias while you edit: the version it points to, its run, its
  tags (such as `validated`) and its Feast feature service. A model the registry lacks
  is named with the reason, and the export stays off.
- The export downloads each model into the image and reports it: "The model churn was
  embedded", with its version and size; or the reason it could not be downloaded.
- `model_registry` applies to the export only. Without it, the server's
  `MLFLOW_TRACKING_URI` is used. Credentials, such as `MLFLOW_TRACKING_TOKEN` or
  `MLFLOW_TRACKING_USERNAME` and `MLFLOW_TRACKING_PASSWORD`, come from the server's
  environment and never go in the image. From the CLI, `MLFLOW_TRACKING_URI` in the
  environment wins over the saved one, so CI can reach the registry its own way.

### Load a model in its own format

`load_model(name)` gives MLflow's pyfunc model, which has `predict`. `flavor='native'`
gives the framework's own object, such as a `CatBoostClassifier` with `predict_proba`:

```python
from mage_ai.pipeline_services.models import feature_service, load_model, model_metadata

URI = 'models:/churn-classifier@champion'

model = load_model('churn', uri=URI, flavor='native')
info = model_metadata('churn', uri=URI)   # version, aliases, run, tags, params, metrics
```

A model logged as a plain file, such as `churn.cbm` with `mlflow.log_artifact`, has no
MLflow flavor: `flavor='native'` reads the file by its suffix. A `.cbm` file loads as a
`CatBoostClassifier`, `CatBoostRegressor` or `CatBoostRanker`, from its loss function.
The same holds for `.onnx`, `.ubj`, `.skops`, `.joblib` and the other formats of
`load_artifact`. `flavor='catboost'` or `'sklearn'` names a flavor yourself.

Resolve the alias once per run and use the version for the model, the metadata and the
provenance you write. The embedded copy does this by itself: an image holds one version,
so a run cannot mix two.

### Champion and challengers

A model can have challengers: other versions the service scores in the shadow, on a sample
of the inputs, so you see how a candidate would do on live traffic before you promote it.
The callers only ever get the champion's output.

```yaml
    models:
      - name: churn
        uri: models:/churn-classifier@champion
        challengers:
          - name: v4
            uri: models:/churn-classifier/4
        shadow:
          sample: 0.25      # the share of inputs the challengers score; 0.1 by default
```

Score with `predict` instead of calling the model yourself:

```python
from mage_ai.pipeline_services.models import predict

scores = predict('churn', customers, uri='models:/churn-classifier@champion',
                 key='customer_id', features=FEATURES, flavor='native',
                 method='predict_proba')
```

- `predict` returns the champion's output as soon as it has it. The challengers score in
  a background thread of the worker, so they add no time to a request; when they fall
  behind by 100 calls, a call is dropped and counted rather than waited on.
- The sample is chosen by `key`: the same input is always in it or out of it, so a
  customer's scores line up across versions.
- A challenger that fails is recorded with its error and never reaches the caller.
- The records go to `<data>/shadow/<model>/<challenger>/<day>.jsonl`: each call with the
  rows, both versions and both times, and each row with its key and the two outputs.
- `GET /v1/models` (`?days=7`) compares each challenger with the champion over those
  records: the rows and calls compared, errors and dropped calls, how often the outputs
  agreed, for numeric scores the mean absolute difference, each model's mean and a shared
  histogram, and each model's p50 and p95 time per call.

In MageML, `predict` scores with the model alone.

### Roll a challenger out

A rollout lets a challenger answer a share of live calls, grows the share while it does as
well as the champion, and sends every row back to the champion when it does not. Nobody
has to watch it, and no new image is needed between steps.

```yaml
    models:
      - name: churn
        uri: models:/churn-classifier@champion
        challengers:
          - name: v4
            uri: models:/churn-classifier/4
        rollout:
          challenger: v4
          steps: [0.05, 0.25, 0.5, 1.0]   # shares of keyed rows; this is the default
          hold: 15m                       # how long each step runs with its gates passing
          min_rows: 500                   # rows a step needs before its gates count
          gates:
            max_error_rate: 0.01          # rows the challenger failed on (default)
            max_latency_ratio: 1.5        # p95 time per row against the champion's (default)
            min_agreement: 0.9            # outputs equal to the champion's (classes)
            max_mean_diff: 0.05           # mean absolute score difference (scores)
          promote: auto                   # or manual: hold the last step (an A/B test)
```

- Rows go to the challenger by the hash of their `key`: a customer gets the same model on
  every call, on every replica, and a larger share keeps the customers a smaller one sent.
  Rows scored without a `key` stay on the champion, counted in the step's statistics.
- Each row is scored once: the challenger scores its share, the champion the rest. The
  champion also scores a sample of the challenger's rows in the background (the shadow
  `sample`), for `min_agreement` and `max_mean_diff`.
- Rows the challenger fails on are answered by the champion; the caller never sees the
  error, and the error gate counts it.
- The engine checks the gates every 30 seconds (`MAGE_SERVICE_ROLLOUT_TICK_SECONDS`) over
  the records since the step began. Every gate passing for `hold`: the next step. One
  failing: the share drops to 0 (`rolled_back`) with the reason, and the `model_rollout`
  alert goes out. After the last step: `promoted` (the challenger answers every keyed row),
  or `holding` with `promote: manual`.
- The state is in `<data>/rollouts/<model>.json`; with a persistent data directory a
  restart continues where it was. A new export with another challenger starts over.
- With `promote: manual`, each call's record lists the keys the challenger answered, so
  outcomes can be joined to the arm later.

See and steer it from the project, for `mage service run` or a deployed environment
(`--env`):

```bash
mage service rollout scoring                    # each rollout's state and current step
mage service rollout scoring pause churn
mage service rollout scoring rollback churn
```

or inside the service's container:

```bash
mage-service rollout status
mage-service rollout pause churn      # hold the share where it is
mage-service rollout resume churn
mage-service rollout promote churn    # the challenger answers every keyed row
mage-service rollout rollback churn   # the champion answers every row
```

`GET /v1/rollouts` has each rollout's settings, state with its history, and the current
step's statistics; `POST /v1/rollouts/<model>/<pause|resume|promote|rollback>` acts on one
(the `X-Mage-Actor` header names who, in the history). A promoted challenger becomes the
champion with `mage service promote` (below) and a new build. `mage-console` lists each
rollout under the pipelines: the model and its status, then the challenger, its share and
step, or the reason it rolled back.
[Roll out a new model version](../guides/pipelines/model-rollout.md) walks through one.

With several replicas, how they agree depends on the run history:

| Run history | Who decides | Over which rows |
|---|---|---|
| SQLite (the default) | Each replica, for itself; shares can differ between replicas for a while | Its own |
| PostgreSQL (`MAGE_SERVICE_LEDGER_URL`) | One replica, the holder of the `rollouts` lease; another takes over within 30 seconds (three ticks when longer) after it stops | Every replica's: each records its tally of the step in the run history |

With PostgreSQL, every replica copies the shared state to its own `<data>/rollouts` and
its callers get the same share, a pause or rollback from any replica holds for all, and
`/v1/rollouts` shows the step over all replicas (`replicas` counts them). The 95th
percentile time per row is then within 0.5 % of the exact one: each replica sends counts
in fine time buckets, not every call's time. `/metrics` stays per replica, so a sum over
replicas counts each row once. A replica keeps its name for the tally in
`<data>/rollouts/replica`, so a restart on the same data directory does not count its
rows twice.

### Promote a model

`mage service models scoring` shows each model's version in the last build, the version its
uri points to in the registry now, and its challengers'. A model whose alias moved since the
build is marked `moved`.

```bash
mage service promote scoring --model churn --challenger v4 --reason "better recall"
mage service promote scoring --model churn                 # follow an alias that moved
mage service promote scoring --model churn --version 7 --env prod
```

- A uri with a version (`models:/churn/3`) is rewritten to the promoted version. A uri with
  an alias keeps it: the alias already points to the version, or `--move-alias` moves it in
  the registry (a registry write; a team that moves aliases elsewhere leaves it off).
- A promoted challenger leaves the challengers.
- `services/<name>/promotions.yaml` records each promotion: when, who (Git's user), the
  model, from and to which version, how, and the reason. Commit it with `service.yaml`.
- With `--env`, the service is built, tested and deployed as `mage service deploy` does,
  with its health check and rollback; the deployment records the promotion as its reason.

The Services page does the same for a saved service that embeds registry models: under
**Promote a model version** it shows each model's version in the image and in the registry
now, with **Promote** for a moved alias and for each challenger, and the last promotions. A
promotion from the page records the signed-in user. Build and ship the image afterwards to
put the version in the service.

### Audit records

With `audit` on a model, every input `predict` scores gets a record, written before
`predict` returns:

```yaml
    models:
      - name: churn
        uri: models:/churn-classifier@champion
        audit:
          features: values   # the features as the model saw them; hash: one keyed hash; none
          mask: [ssn]        # stored as ***
          hash: [email]      # stored as a keyed hash (MAGE_SERVICE_AUDIT_KEY)
          reasons: 3         # the three features that moved each score most
```

| In each record | |
| --- | --- |
| When, and the input `key` | |
| The model | Name, version and the digest of its files |
| The code | The service and its source digest, the pipeline, the block and the digest of its code |
| The run | `run_id` |
| The features | As configured above; secrets never belong in them, so mask or hash those columns |
| The output | The model's output for that input |
| Reason codes | The top features by SHAP contribution, computed by CatBoost, XGBoost or LightGBM themselves; other models have none |

- Records go to `<data>/audit/<model>/<day>-<process>.jsonl`. Each record holds the SHA-256
  of the record before it in its file, so a removed or changed record breaks the chain.
- `GET /v1/audit/<model>?key=<key>` (`&days=30&limit=100`) returns an input's records,
  newest first. `GET /v1/audit/<model>/verify` checks every file's chain and names the
  first broken line.
- Files older than `MAGE_SERVICE_AUDIT_RETENTION_DAYS` (365; 0 keeps them) are removed.
- A record that cannot be written fails the prediction: no decision goes unrecorded.
- Rust blocks write the same records with `mage::models::audit`, after scoring with their
  own code, for example an ONNX model of the service: `mage::models::dir("churn")` is
  the embedded model's folder, its files under `artifacts/`.

```rust
use mage::prelude::*;

fn transform(customers: DataFrame, context: BlockContext) -> Result<DataFrame> {
    let model = mage::onnx::model(mage::models::dir("churn")?.join("artifacts/model.onnx"))?;
    let features = ["tenure", "monthly_spend", "tickets"];
    let scores = model.predict(&customers, &features)?;
    let score = scores.get_columns()[0].as_materialized_series();
    mage::models::audit(&context, "churn", &customers, "customer_id", &features, score)?;
    Ok(customers.hstack(scores.get_columns())?)
}
```

  The records name the block's code digest and run as Python's do, and a column hashed in
  Rust gives the hash Python gives the same value.

A container's disk goes when it restarts or moves, and its audit records with it. With
`MAGE_SERVICE_AUDIT_URL` (`s3://bucket/prefix`, `gs://`, `az://`, `file://`), the service
copies them to an object store every `MAGE_SERVICE_AUDIT_SHIP_SECONDS` (30), and the last
ones when it stops:

```text
<prefix>/<service>/<instance>/<model>/<day>-<process>/000000000000.jsonl
                                                      000000001520.jsonl
```

Each object holds the complete lines a file gained since the copy before; its name is the
number of lines before it. Joined in name order, a file's objects are the file, so its
chain checks the same way. A failed copy is retried at the next pass, and retention keeps
a file until it is copied. Credentials come from the provider's usual variables
(`AWS_ACCESS_KEY_ID`, `GOOGLE_APPLICATION_CREDENTIALS`, `AZURE_STORAGE_ACCOUNT_NAME`), and
`AWS_ENDPOINT_URL` names an S3-compatible store such as MinIO or IBM Cloud Object Storage.
A service whose models keep audit records is built with object storage support.

With a PostgreSQL URL (`postgres://user:password@host/db?sslmode=require`), each record is
a row of `MAGE_SERVICE_AUDIT_TABLE` (`mage_audit_records`, created when missing):

| Column | |
| --- | --- |
| `service`, `instance`, `model`, `file`, `line` | Where the record was written; the primary key, so a repeated copy adds nothing |
| `key` | The input key, as text, indexed with `model` |
| `record` | The line as written: the chain checks on a file's rows in `line` order, and `record::jsonb` reads its fields |
| `copied_at` | When the row was added |

```sql
SELECT record::jsonb -> 'output' AS output, record::jsonb ->> 'version' AS version
FROM mage_audit_records
WHERE model = 'churn' AND key = '4'
ORDER BY copied_at DESC;
```
- With `MAGE_SERVICE_AUDIT_KEY` set, hashed columns use HMAC-SHA-256 with it, so a guessed
  value cannot be checked against a record without the key.

### Features that follow the model

Feast's [MLflow integration](https://docs.feast.dev/reference/mlflow) tags a model version
or its training run with `feast.feature_service`, the feature service it was trained on.
`feature_service(name)` reads that tag from the embedded metadata, so a block asks Feast
for the features the model expects:

```python
from mage_ai.feature_stores.feast import FeastClient
from mage_ai.pipeline_services.models import feature_service

features = FeastClient().get_online_features(
    entities=customers[['customer_id']],
    feature_service=feature_service('churn'),
)
```

When the alias moves to a version trained on another feature service, the next export
reads the new features with no code change. The Services page shows the feature service
of each model.

## Alerts

A service sends alerts to Slack, Microsoft Teams, Google Chat, Discord, any webhook, or by
email:

```yaml
    alerts:
      on: [run_failed, run_late, stream_stopped, stream_lag, monitor_failed, model_rollout]  # the default
      channels:
        - kind: slack
          url_env: SLACK_WEBHOOK_URL
        - kind: webhook             # the alert as JSON, for an incident tool
          url_env: ONCALL_WEBHOOK_URL
        - kind: email
          url_env: ALERT_SMTP_URL   # smtps://user:password@host:465?from=...&to=a@x,b@y
      cooldown_minutes: 10
      run_minutes: 60
      stream_lag: 100000
```

| Alert | When |
| --- | --- |
| `run_failed` | A run failed: the message names the block that failed and the error's first lines |
| `run_late` | A run is still running after `run_minutes` |
| `stream_stopped` | A stream stopped on an error that needs a person, with the error |
| `stream_lag` | A stream is more than `stream_lag` messages behind its source |
| `monitor_failed` | A monitor of a block's output failed, with the checks that failed |
| `model_rollout` | A model's rollout rolled back (with the gate that failed), was promoted, or waits for a decision |

- Each channel names the environment variable that holds its URL. A webhook URL is a
  credential: the export refuses a URL written in `service.yaml`, and the service reads the
  variable when it sends.
- An email channel's variable holds the SMTP server as a URL: `smtps://` for TLS from the
  start (port 465), or `smtp://...?tls=required` for STARTTLS (port 587), with the user and
  password in the URL (percent-encode `@` as `%40`), the sender in `from=` and the
  recipients, separated by commas, in `to=`. The subject is the alert's title.
- Each message says what happened, where (pipeline, block, run), the error's first lines,
  and what to do. With `MAGE_SERVICE_PUBLIC_URL` set, it links the run and its log.
- The same alert (kind and pipeline) again within `cooldown_minutes` is held; the next one
  sent says how many were held. Sending never slows a run, and is tried three times.

## Feature stores and APIs

Blocks that call HTTP APIs run unchanged: the export pins the client packages they import,
and URLs and credentials come from the environment like any other variable. The
integration tests export two pipelines that use the Feast feature server's REST API, one
reading online features (`/get-online-features`) and pushing derived features
(`/push`), the other streaming historical features into Polars, writing them with Mage's
PostgreSQL exporter and materializing them, and check that the service gives the same
results as Mage.

## Deploy

Every export includes ready-to-use deployment files:

| Target | Files |
| --- | --- |
| IBM Cloud Code Engine | `deploy/ibm/code-engine.sh`: builds and deploys the folder; `deploy/ibm/README.md` |
| IBM Cloud Continuous Delivery | `.tekton/`: clone, build with kaniko, push to IBM Cloud Container Registry, deploy to Code Engine by digest |
| Kubernetes (IKS, OpenShift, EKS, GKE, AKS) | `deploy/kubernetes.yaml`: Deployment with health probes, a read-only root filesystem and a volume for the run history |
| One machine | `compose.yaml` |

Any platform that runs containers works: the image needs its environment and, to keep the
run history, a volume at `/var/lib/mage-service`. A service is a long-running server: its
scheduler runs time triggers and its run history is on disk, so it needs at least one
instance that stays up.

| Platform | Cloud | How |
| --- | --- | --- |
| Kubernetes: EKS, GKE, AKS, IKS, OpenShift | AWS, Google Cloud, Azure, IBM Cloud | `deploy/kubernetes.yaml` |
| Code Engine | IBM Cloud | `deploy/ibm/code-engine.sh` (one instance, min and max scale 1) and `.tekton/` |
| Cloud Run | Google Cloud | The image as is; set minimum instances to 1 and instance-based billing (CPU always allocated) so schedules run |
| Container Apps | Azure | The image as is; set minimum replicas to 1 |
| ECS on Fargate | AWS | The image as is; an EFS volume keeps the run history |
| Lambda | AWS | Not a fit: Lambda freezes a container between events and stops it after 15 minutes, so schedules would not run and the run history would not last |

On serverless platforms without a volume, the run history lasts as long as the instance.

### Several instances

The run history is a SQLite file in the data directory by default. SQLite's write-ahead log
needs every instance that opens it on one machine, as during a rolling update on one node.
For instances on several machines, put the run history in PostgreSQL:

```bash
MAGE_SERVICE_LEDGER_URL='postgres://mage:secret@db.internal:5432/mage?sslmode=verify-full'
MAGE_SERVICE_LEDGER_SCHEMA=orders_service
```

Every instance of the service uses the same URL and schema. A schema holds one service's
runs: a second service on the same schema is refused at start, so give each its own.

| | Across instances |
| --- | --- |
| Runs | A run asked of any instance runs on whichever claims it first; each run once |
| `max_concurrent_runs` | Counts the pipeline's runs on every instance |
| Cancel | Sent to any instance; the instance running the run stops it within 2 seconds |
| A stopped instance | Its running runs are failed when its lease ends (30 seconds without a renewal), at once when it stopped cleanly or its process is gone from the same machine |
| A stalled instance | Finds its runs failed when it wakes, and cannot change them |
| Schedules | One instance owns them at a time |
| Logs | Every instance serves a run's log, also while the run runs and after the instance that ran it is gone: the run history keeps its lines, written every quarter second and before the run's status. Runs from before version 2 of the schema answer 409 with the host that has their file |
| Outputs | Every instance serves a block's output up to `MAGE_SERVICE_SHARED_OUTPUT_MB` (16): the run history keeps a copy. A larger one stays on the data volume of the instance that ran the run, and the others answer 409 naming it |

`sslmode` takes libpq's modes (`disable`, `prefer`, `require`, `verify-ca`, `verify-full`)
and `sslrootcert` a file; the `key=value` form works too. The service makes the schema and
its tables at first start, and migrates them when a newer engine starts. With
`MAGE_SERVICE_LEDGER_MIGRATE=off` it refuses an older schema instead, and an operator runs
the migration before the rollout:

```bash
mage-service ledger migrate
```

To move an existing service from its file to PostgreSQL, copy its history once with the
new settings; runs already copied are skipped, so it can run again:

```bash
mage-service ledger import /var/lib/mage-service/runs.db
```

An engine refuses a run history newer than it knows, file or schema, instead of writing
to it.

## Traces

With a collector's OTLP/HTTP endpoint set, the service sends OpenTelemetry traces:

```bash
OTEL_EXPORTER_OTLP_ENDPOINT=http://collector:4318
```

| Span | Parent | Attributes |
| --- | --- | --- |
| `POST /v1/pipelines/{pipeline}/runs` and the other API requests | the caller's `traceparent` header, if sent | `http.route`, `http.response.status_code` |
| `run <pipeline>` | the request that submitted it | `mage.pipeline`, `mage.run_id`, `mage.run.source`, `mage.run.status` |
| `block <uuid>`, `chain <first block>` | the run; one span per attempt | `mage.block`, `mage.attempt`, `mage.outputs`; the error when it fails |

`/healthz` and `/metrics` are not traced. Block code gets its block's span as `TRACEPARENT`
(Python, R and SQL blocks, Rust programs), and Rust blocks also as `BlockContext::traceparent`,
so spans made in the block join the run's trace:

```python
import os

from opentelemetry import trace
from opentelemetry.trace.propagation.tracecontext import TraceContextTextMapPropagator

parent = TraceContextTextMapPropagator().extract({'traceparent': os.environ['TRACEPARENT']})
with trace.get_tracer(__name__).start_as_current_span('score', context=parent):
    ...
```

| Variable | |
| --- | --- |
| `OTEL_EXPORTER_OTLP_ENDPOINT` | The collector; `/v1/traces` is added |
| `OTEL_EXPORTER_OTLP_TRACES_ENDPOINT` | The full URL instead |
| `OTEL_EXPORTER_OTLP_HEADERS` | `key=value,...`, such as `authorization=Bearer%20abc` |
| `OTEL_SERVICE_NAME` | Default: the service's name |
| `OTEL_RESOURCE_ATTRIBUTES` | `key=value,...` on every span |
| `OTEL_TRACES_SAMPLER`, `OTEL_TRACES_SAMPLER_ARG` | Default `parentbased_always_on`; `traceidratio` with a ratio keeps that share of traces |
| `OTEL_SDK_DISABLED` | `true` turns tracing off |

The service sends OTLP over HTTP as JSON, which collectors take on port 4318; with
`OTEL_EXPORTER_OTLP_PROTOCOL=grpc` it says so and stays off. A span costs about 2 µs; spans
wait in a queue of 8,192 that a thread sends in batches every second, and when the collector
is slow or down, spans are dropped, never runs delayed. `/metrics` counts them in
`mage_service_trace_spans_total{outcome="sent|failed|dropped"}`. Without an endpoint nothing
starts.

Streams trace each batch: a span `stream <pipeline> batch` from its read until its position is
committed (or it is cancelled), with `messaging.batch.message_count`, its partition and first
and last positions, and a child span for each transform attempt and each sink write (`write`,
with the sink's index and the block it writes). A busy stream makes several spans a batch; set
`OTEL_TRACES_SAMPLER=traceidratio` with `OTEL_TRACES_SAMPLER_ARG=0.01` to keep one batch in a
hundred.

## Lineage

With an OpenLineage backend's address set, the service sends OpenLineage events, so a
catalog (Marquez, DataHub, OpenMetadata) shows its pipelines and the data between their
blocks:

```bash
OPENLINEAGE_URL=http://marquez:5000
```

| Job | Events | Datasets |
| --- | --- | --- |
| `<pipeline>`, one run per pipeline run (its run id) | START; COMPLETE, FAIL or ABORT (cancelled) | |
| `<pipeline>.<block>`, one run per attempt, the pipeline run as its parent | START; COMPLETE, FAIL (with the error) or ABORT | Inputs: the upstream blocks' outputs. Output: the block's own, `<pipeline>.<block>`, with its columns when it is a frame |

A SQL block's COMPLETE also names the database tables it read and wrote, as OpenLineage's
naming spec does (`postgres://host:port` with `database.schema.table`, and likewise for
MySQL, ClickHouse, Snowflake, BigQuery and DuckDB), from its query and its io_config
profile, so a catalog joins the service's lineage with other tools' lineage of those tables.

| Variable | |
| --- | --- |
| `OPENLINEAGE_URL` | The backend; events are posted to `OPENLINEAGE_ENDPOINT` under it |
| `OPENLINEAGE_ENDPOINT` | Default `api/v1/lineage` (Marquez's) |
| `OPENLINEAGE_API_KEY` | Sent as `Authorization: Bearer <key>` |
| `OPENLINEAGE_NAMESPACE` | The namespace of the jobs and datasets; default: the service's name |
| `OPENLINEAGE_DISABLED` | `true` sends nothing |

Events go out in order from one thread, from a queue of 4,096; when the backend is slow or
down they are dropped, never runs delayed, and `/metrics` counts them in
`mage_service_lineage_events_total{outcome="sent|failed|dropped"}`. The events follow the
OpenLineage 2-0-2 schemas: `integration_tests/lineage` validates a run's events against
them.

## Settings

| Variable | Default | |
| --- | --- | --- |
| `MAGE_SERVICE_HOST` | `127.0.0.1`; `0.0.0.0` in the image | Address to listen on |
| `MAGE_SERVICE_PORT` | `PORT` when a platform sets it, else `8080` | Port to listen on |
| `MAGE_SERVICE_TOKEN` | required unless on 127.0.0.1 | Token for every API call (`_FILE` works); on 127.0.0.1 a made token goes to `service-token` in the data directory |
| `MAGE_SERVICE_READ_TOKEN` | none | Read-only token |
| `MAGE_SERVICE_SCHEDULES` | `off` | `on` runs the time triggers |
| `MAGE_SERVICE_MAX_RUNS` | `8` | Runs of all pipelines at once |
| `MAGE_SERVICE_PYTHON_WORKERS` | CPUs, at most 8 | Python blocks at once |
| `MAGE_SERVICE_PYTHON_MAX_BLOCKS` | `200` | Blocks a Python worker runs before a new process replaces it. The next block in the new process imports its packages and loads its models again: in the inference tutorial's service, one request in 100 took 2 s instead of 0.3 s. A scoring service whose memory stays flat can raise it |
| `MAGE_SERVICE_RETENTION_DAYS` | `30` | Days runs and their outputs are kept |
| `MAGE_SERVICE_SHUTDOWN_SECONDS` | `60` | Time running runs get to finish after SIGTERM |
| `MAGE_SERVICE_LOG_FORMAT` | `text` | `json` for log collectors |
| `MAGE_SERVICE_SECRETS` | none | Secrets to fetch at start |
| `MAGE_SERVICE_SECRETS_DIR` | none | Directory of secret files |
| `MAGE_SERVICE_STRICT_ENV` | `off` | Refuse to start without required variables |
| `MAGE_SERVICE_CHAINS` | `on` | `off` runs every block on its own |
| `MAGE_SERVICE_RUST_CHAINS` | `on` | `off` runs Rust blocks on their own |
| `MAGE_SERVICE_RUST_RESIDENT` | `on` | `off` starts the Rust binary for each run instead of keeping it running between runs |
| `MAGE_SERVICE_RUST_MAX_JOBS` | `1000` | Jobs a resident Rust program serves before it is replaced |
| `MAGE_SERVICE_PUBLIC_URL` | none | The service's address, for links in alerts |
| `MAGE_SERVICE_AUDIT_RETENTION_DAYS` | `365` | Days audit records are kept; 0 keeps them |
| `MAGE_SERVICE_AUDIT_KEY` | none | The key of hashed audit columns (HMAC-SHA-256) |
| `MAGE_SERVICE_AUDIT_URL` | none | An object store (`s3://`, `gs://`, `az://`, `file://`) or PostgreSQL database (`postgres://`) audit records are copied to |
| `MAGE_SERVICE_AUDIT_TABLE` | `mage_audit_records` | The table of audit records with a PostgreSQL `MAGE_SERVICE_AUDIT_URL` (`schema.table` works) |
| `MAGE_SERVICE_AUDIT_SHIP_SECONDS` | `30` | How often audit records are copied to `MAGE_SERVICE_AUDIT_URL` |
| `MAGE_SERVICE_R_RESIDENT` | `on` | `off` starts Rscript for each R block run instead of keeping an R session in each Python worker |
| `MAGE_SERVICE_KEEP_OUTPUTS` | `off` | `on` writes every block's output, not only the ones read |
| `MAGE_SERVICE_WORKER_ENV` | default | What block code sees; see below. `strict` passes only system variables, the variables the export lists, and `MAGE_SERVICE_PASS_ENV` |
| `MAGE_SERVICE_PASS_ENV` | none | In strict mode, more variables for blocks: names or `PREFIX_*` patterns, separated by commas |
| `MAGE_SERVICE_PYTHON_MAX_RSS_MB` | 0 | A Python worker serving streams is replaced when its memory passes this; 0 replaces it when its memory doubled since its first batch plus 256 MB. Stream batches do not count toward `MAGE_SERVICE_PYTHON_MAX_BLOCKS`, and the stream's blocks load into the next worker before its next batch |
| `MAGE_SERVICE_STREAM_LOG_MB` | 64 | A stream's log (`<data>/streams/<pipeline>/stream.log`) moves to `stream.log.1` past this size; every line also goes to the service's output |
| `MAGE_SERVICE_STREAM_LOG_FILES` | 4 | Rotated stream logs kept |
| `MAGE_SERVICE_INGEST_TOKEN` | none | A token that can only send messages to webhook streams, for webhook senders |
| `MAGE_SERVICE_LEDGER_URL` | none | A PostgreSQL run history, shared by instances on several machines; see [Several instances](#several-instances) |
| `MAGE_SERVICE_STATE_URL` | none | An object store (`s3://`, `gs://`, `az://`, `file://`) for streams' keyed state and windows, so a partition's state follows it to another instance; without it, state is in the data directory |
| `MAGE_SERVICE_SHARED_OUTPUT_MB` | `16` | With a PostgreSQL run history, the largest block output it keeps a copy of, so every instance serves it |
| `MAGE_SERVICE_LEDGER_SCHEMA` | `mage_service` | Its schema; one service per schema |
| `MAGE_SERVICE_LEDGER_MIGRATE` | `on` | `off` refuses an older run history instead of migrating it at start |
| `MAGE_SERVICE_INSTANCE_ID` | none | A stable name for this replica, such as a Kubernetes StatefulSet pod's name. Kafka streams then join their group as static members (`group.instance.id`), so a restart within the session timeout keeps the replica's partitions instead of moving the group's partitions twice |
| `MAGE_SERVICE_HEADER_READ_SECONDS` | `30` | How long a client has to send a request's headers; a connection that stalls inside them is closed |
| `MAGE_SERVICE_BODY_READ_SECONDS` | `30` | How long a client has to send a request's body; past it the request is answered 408. A body declared larger than the route's limit (1 MB; 64 MB for `/v1/streams/<pipeline>/messages`) is answered 413 from its headers, before it is read |
| `_RJEM_MALLOC_CONF`, `MALLOC_ARENA_MAX` | the allocators' defaults | Settings of the engine's two memory allocators; see [below](#less-memory-on-a-small-machine) |

### Less memory on a small machine

The engine's allocators keep one pool of memory for several threads each, and more pools with
more CPUs, so part of each stays unused. With few CPUs, fewer pools save memory at the same
speed:

```dockerfile
ENV _RJEM_MALLOC_CONF=narenas:2,tcache_max:4096 MALLOC_ARENA_MAX=2
```

Measured on a scoring stream with keyed state, on Linux (ARM64) with 6 CPUs, over a backlog of
1.95 million messages:

| Settings | Peak memory | After the backlog | Messages a second |
| --- | --- | --- | --- |
| Defaults | 1,118 MiB | 924 to 983 MiB | 24,379 |
| The two above | 654 MiB | 524 to 540 MiB | 24,713 |

They are not the default: on a machine with many CPUs, threads would wait for each other's
pool. Measure your own stream before and after.

### What block code can read

Blocks run in processes that start from an empty environment. They get every variable of the
service except the service's own: the API tokens, `MAGE_SERVICE_SECRETS`, the IBM Cloud key the
service reads secrets with, and the other `MAGE_SERVICE_` settings (`MAGE_SERVICE_ENV` and
`MAGE_SERVICE_LOG_LEVEL` pass). Values read from secret files and managers reach the blocks.
Libraries that read their own variables, such as `MLFLOW_TRACKING_URI` or cloud credentials,
keep working. `MAGE_SERVICE_WORKER_ENV=strict` narrows the rest to system variables, the
variables the export lists and `MAGE_SERVICE_PASS_ENV`.

## How it runs your blocks

```mermaid
sequenceDiagram
  participant C as Client
  participant S as Service (Rust)
  participant W as Python worker
  participant R as Rust blocks binary
  C->>S: start a run
  S->>W: chain of Python, R and SQL blocks (one request)
  W-->>S: outputs as Arrow IPC
  S->>R: chain of Rust blocks (MAGE_CHAIN=1)
  R-->>S: last block's output
  S-->>C: run status, block by block
```

The service is written in Rust. Python blocks run in long-lived Python worker processes, so
a block pays no interpreter or import start-up; each block runs in a fresh namespace with
Mage's decorators, gets its upstream outputs in argument order and the run's variables as
`kwargs`, and its `@test` functions run on its outputs. Tables pass between blocks as Arrow
IPC files and keep their types and index. Independent branches run at the same time.

Consecutive blocks of one language run as one chain, as in Mage's production runs. A chain
of Rust blocks runs in one process of the image's Rust binary, and Polars optimizes the
blocks' lazy queries as one plan. A chain of Python, R or SQL blocks runs in one worker
request, with the outputs between them in memory. Each block keeps its own entry in the run,
its log lines and its retry settings. Only the outputs that later blocks or the API read are
written; `MAGE_SERVICE_KEEP_OUTPUTS=on` writes every block's output, and
`MAGE_SERVICE_CHAINS=off` runs every block on its own (`MAGE_SERVICE_RUST_CHAINS=off` for
Rust blocks only).

Rust blocks run in resident programs: the service starts its Rust binary once and sends it
the jobs of later runs, so a model a block loads (`mage::onnx::model`) or anything it keeps in
a `static` stays loaded between runs, as Python's workers keep theirs. A program serves one
job at a time and is replaced after `MAGE_SERVICE_RUST_MAX_JOBS` jobs; a block that panics or
runs past its timeout takes its program with it, and the next run starts a new one. Code that
counts on a fresh process per run (a `static` counter, a global it never resets) sees the
earlier runs' values: `MAGE_SERVICE_RUST_RESIDENT=off` starts a program per run.

R blocks run the same way: each Python worker keeps an R session, so R and the packages
blocks load start once. Each block runs in a fresh environment, but a package a block
attaches with `library()` stays attached for the blocks after it in that session. One row through an
exported service took 627 ms per request with Rscript per run and 8 ms resident (Rust ONNX
scoring: 22 ms and 8 ms). `MAGE_SERVICE_R_RESIDENT=off` starts Rscript for each run.

Conditional blocks written in Python run as in MageML. Before a block with conditions runs,
the worker calls each `@condition` function with the block's inputs and the run's
variables. When one returns False, the block is marked `condition_failed` with the reason
("Condition has_rows returned False."), every block after it is marked `condition_failed`
too, and the run still completes. A condition that raises counts as False; its traceback
goes to the block's log. Use it for branches such as "score the new rows, or record that
there were none": attach `has_rows` to the scoring branch and `no_rows` to the no-op one.

```python
@condition
def evaluate_condition(orders, *args, **kwargs) -> bool:
    return len(orders) > 0
```

A block that fails is retried as configured; when it still fails, no new block starts, the
blocks after it are marked `upstream_failed`, and the run fails with the block's error. A
block that runs past its timeout, or a cancelled run, is stopped with its child processes.
On SIGTERM, the service stops accepting runs, lets running ones finish up to
`MAGE_SERVICE_SHUTDOWN_SECONDS`, then cancels them. A run interrupted by a crash is marked
failed when the service starts again.

## Check that it works like Mage

`mage-service check-connections` checks that each stream's source and sinks answer, with the
service's settings and secrets, read-only, and exits 1 when one fails; `--json` prints the
reports. Run it in the container before switching traffic to a new deployment.

`mage-service validate` checks the image's files at build time. To compare outputs, run the
pipeline in Mage and with `mage-service run` from the export directory, and compare the
block outputs: the tests in `mage_ai/tests/pipeline_services` do exactly that.
