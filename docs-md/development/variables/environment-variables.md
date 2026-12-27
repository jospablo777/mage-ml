# MageML environment variables

*Configure MageML settings through environment variables.*

## Setting environment variables

Environment variables may be set in your Docker container to configure MageML settings. If you’re running MageML without Docker (`uv run mage start` or `mage start`), your local machine’s environment variables
are accessible within the running app.

Environment variables are different from [runtime variables](../../getting-started/runtime-variable.md) or [secrets](secrets.md).

If you’re running MageML using Docker, you must add the following command line flags:

```bash
-e SOME_VARIABLE_NAME_1=secret_value_1 -e SOME_VARIABLE_NAME_2=secret_value_2
```

The command to run MageML using Docker, with an image built from the repository (`docker build -t mageml .`), could look like this:

```bash
docker run -it -p 6789:6789 -v $(pwd):/home/src \
    -e SOME_VARIABLE_NAME_1=secret_value_1 -e SOME_VARIABLE_NAME_2=secret_value_2 \
    mageml /app/run_app.sh mage start [project_name]
```

## Variables for your blocks

The `env` map of a `metadata.yaml` sets environment variables for the blocks: Python, R and
Rust code reads them as any other, and so do the programs a block starts. A pipeline of Rust
blocks runs no Python of the project that could set one.

```yaml
# metadata.yaml of the project, for every pipeline
env:
  LOG_LEVEL: debug
  RAYON_NUM_THREADS: 4
  API_TOKEN: "{{ mage_secret_var('api_token') }}"
```

```yaml
# pipelines/<pipeline>/metadata.yaml, for that pipeline
env:
  LOG_LEVEL: info
```

- The pipeline's value replaces the project's. A variable the MageML process already has
  (your shell, the container) replaces both, so a deployment can change it without editing
  the file.
- Values are texts, numbers or `true`/`false`; `null` leaves a variable out. Write a list or
  a map as JSON between quotes.
- Write a secret as `{{ mage_secret_var('...') }}` or `{{ env_var('...') }}`. It is filled in
  when a block runs, and saving the pipeline keeps the template.
- The variables are there while the pipeline's blocks run. A library that reads its settings
  when Python imports it, and that MageML imported before, doesn't see them: set
  `POLARS_MAX_THREADS` for Python blocks where you start MageML. R and Rust blocks and Python
  workers are programs of their own and see every variable.
- An [exported service](../../production/pipeline-services.md) gets them as `ENV` lines of its
  Dockerfile. Secrets stay out of the image: the export lists the ones to set when the
  service starts, and refuses a password written as plain text.

## Setting the prefix for the MageML URL

You may need to add a prefix to the MageML url. You can configure the MageML server to start
at a prefix to the url by setting the `MAGE_BASE_PATH` environment variable.

Make sure to set the base path without the leading slash. For example, if you want to start MageML at
`http://localhost:6789/base/url/path`, you would configure your environment
variable like this:

`export MAGE_BASE_PATH=base/url/path`

You can also configure the base path separately for client requests and backend routes by setting
the `MAGE_REQUESTS_BASE_PATH` and `MAGE_ROUTES_BASE_PATH` environment variables respectively.

|                           |                                                                                     |
| ------------------------- | ----------------------------------------------------------------------------------- |
| `MAGE_BASE_PATH`          | Set base path for the entire app.                                                   |
| `MAGE_PROJECT_DATA_DIR`          | The exact folder of the project's database, runs and outputs. Without it, MageML uses `<MAGE_DATA_DIR>/<project folder>`, or `<project folder>-<digest>` when another project of that name exists. Set it to share one folder between copies of a project. | `/data/sales` |
| `MLFLOW_TRACKING_URI`            | Where MLflow is, for blocks, the CLI and the server. It wins over `mlflow: tracking_uri:` in the project's `metadata.yaml`. [More information](../../guides/pipelines/experiments.md#where-mlflow-is) | `http://mlflow:5000` |
| `MAGE_REQUESTS_BASE_PATH` | Set base path for frontend requests and urls, defaults to value of `MAGE_BASE_PATH` |
| `MAGE_ROUTES_BASE_PATH`   | Set base path for backend routes, defaults to value of `MAGE_BASE_PATH`             |

## Default variables

These are the environment variables used in MageML.

| Variable name                    | Description                                                                                                                                                     | Example values                                                           |
| -------------------------------- | --------------------------------------------------------------------------------------------------------------------------------------------------------------- | ------------------------------------------------------------------------ |
| `ACTIVE_DIRECTORY_DIRECTORY_ID`  | Set this value to your organization's tenant id to enable signing in with Microsoft account.                                                                    | [More info](../../production/authentication/microsoft.md)                        |
| `AUTHENTICATION_MODE`            | Set the authentication mode in MageML. Omitting the variable will default to basic password authentication.                                                       | `ldap`                                                                   |
| `DATAFRAME_SAMPLE_COUNT_PREVIEW` | Number of lines to display in block sample output preview for dataframes. Not suggested to go over 10 lines (defaults to 10).                                   | 5                                                                        |
| `DEBUG`                          | Turn on "debug" mode. MageML will output more logs that could be useful for debugging issues.                                                                     | 1                                                                        |
| `DEFAULT_EXECUTOR_TYPE`          | The default executor type to run blocks                                                                                                                         | See enum types [here](../../production/configuring-production-settings/compute-resource.md#block-executor) |
| `DISABLE_NOTEBOOK_EDIT_ACCESS`   | Setting this variable will disable edit access based on the value. [More information](../../production/configuring-production-settings/overview.md#read-only-access)    | 1                                                                        |
| `DISABLE_TERMINAL`               | Setting this variable will disable access to the terminal.                                                                                                      | 1                                                                        |
| `MAGE_ALLOWED_ORIGINS`           | Origins, comma-separated, whose pages may write and open the editor's and the terminal's sockets with a user's sign-in, besides the server's own address. Needed only behind a proxy that changes the `Host` header. | `https://mage.example.com`                                               |
| `MAGE_LISTEN_ADDRESS`            | The address `mage start` answers on when `--host` is not given. Without it, MageML answers on `localhost` (this machine only), and on every interface in a container. | `0.0.0.0`                                                                |
| `MAGE_SHUTDOWN_TIMEOUT_SECONDS`  | Seconds a stopping server may take (SIGTERM or Ctrl-C). A server still running after them, or sent the signal a second time, prints the names and stacks of its threads to stderr, kills the processes it started and exits with 1; faulthandler prints the stacks 5 s later if a thread holds the interpreter. Without it, 30; `0` turns it off. Give the process manager at least this plus 10 s before it kills the server: Docker's `--stop-timeout` (10 s by default) or compose's `stop_grace_period`, the pod's `terminationGracePeriodSeconds` (30 s by default), systemd's `TimeoutStopSec`. [More information](../../production/deploying-to-cloud/architecture.md#stopping-the-server) | `60` |
| `MAGE_SQLITE_JOURNAL_MODE`       | The journal mode of a SQLite metadata database: `wal` or `delete`. Without it, MageML uses `wal` on a local file system and `delete` on a network one. | `delete`                                                                 |
| `ENV`                            | Set the environment of the MageML app. You can use different code or configurations in different environments.                                                    | `dev`, `staging`, `production`/`prod`, `test`                            |
| `GIT_REPO_LINK`                  | [More information](../../guides/data-sync/git-sync.md#git-sync-settings-as-environment-variables)                                                                   | See link                                                                 |
| `GIT_REPO_PATH`                  | [More information](../../guides/data-sync/git-sync.md#git-sync-settings-as-environment-variables)                                                                   | See link                                                                 |
| `GIT_USERNAME`                   | [More information](../../guides/data-sync/git-sync.md#git-sync-settings-as-environment-variables)                                                                   | See link                                                                 |
| `GIT_EMAIL`                      | [More information](../../guides/data-sync/git-sync.md#git-sync-settings-as-environment-variables)                                                                   | See link                                                                 |
| `GIT_AUTH_TYPE`                  | [More information](../../guides/data-sync/git-sync.md#git-sync-settings-as-environment-variables)                                                                   | See link                                                                 |
| `GIT_BRANCH`                     | [More information](../../guides/data-sync/git-sync.md#git-sync-settings-as-environment-variables)                                                                   | See link                                                                 |
| `GIT_SYNC_ON_PIPELINE_RUN`       | [More information](../../guides/data-sync/git-sync.md#git-sync-settings-as-environment-variables)                                                                   | See link                                                                 |
| `GIT_SYNC_ON_START`              | [More information](../../guides/data-sync/git-sync.md#git-sync-settings-as-environment-variables)                                                                   | See link                                                                 |
| `GIT_SSH_PUBLIC_KEY`             | [More information](../../guides/data-sync/git-sync.md#git-sync-settings-as-environment-variables)                                                                   | See link                                                                 |
| `GIT_SSH_PRIVATE_KEY`            | [More information](../../guides/data-sync/git-sync.md#git-sync-settings-as-environment-variables)                                                                   | See link                                                                 |
| `GIT_ACCESS_TOKEN`               | [More information](../../guides/data-sync/git-sync.md#git-sync-settings-as-environment-variables)                                                                   | See link                                                                 |
| `HIDE_API_TRIGGER_TOKEN`         | Keep API trigger tokens out of `triggers.yaml`. Without it, saving an API trigger in code writes its token into the file, and anyone who can read the repository can call the trigger. With it, each instance keeps its own token in its database. [More information](../../orchestration/triggers/trigger-pipeline-api.md#api-endpoint) | `true`                                                                   |
| `HIDE_ENV_VAR_VALUES`            | Filter out environment variables in notebook output.                                                                                                            | 1                                                                        |
| `JWT_SECRET`                     | The key session cookies are signed with. Without it, MageML makes a random key once and keeps it in `<MAGE_DATA_DIR>/secrets/jwt_secret`; set the same value on every host that serves one project. | `your_jwt_secret`                                                        |
| `JWT_DOWNLOAD_SECRET`            | Modify the json web token secret used for encoding and decoding download tokens. Defaults to randomly generated string value. Use an explicit value in horizontally scalable deployments, e.g.: kubernetes, cloud deployments | `your_jwt_secret`    |
| `LDAP_ADMIN_USERNAME`            | [More information](../../production/authentication/overview.md#ldap)                                                                                                    | See link                                                                 |
| `LDAP_SERVER`                    | [More information](../../production/authentication/overview.md#ldap)                                                                                                    | See link                                                                 |
| `LDAP_BIND_DN`                   | [More information](../../production/authentication/overview.md#ldap)                                                                                                    | See link                                                                 |
| `LDAP_BIND_PASSWORD`             | [More information](../../production/authentication/overview.md#ldap)                                                                                                    | See link                                                                 |
| `LDAP_BASE_DN`                   | [More information](../../production/authentication/overview.md#ldap)                                                                                                    | See link                                                                 |
| `LDAP_AUTHENTICATION_FILTER`     | [More information](../../production/authentication/overview.md#ldap)                                                                                                    | See link                                                                 |
| `LDAP_AUTHORIZATION_FILTER`      | [More information](../../production/authentication/overview.md#ldap)                                                                                                    | See link                                                                 |
| `LDAP_GROUP_FIELD`               | [More information](../../production/authentication/overview.md#ldap)                                                                                                    | See link                                                                 |
| `LDAP_ROLES_MAPPING`             | [More information](../../production/authentication/overview.md#ldap)                                                                                                    | See link                                                                 |
| `LDAP_DEFAULT_ACCESS`            | [More information](../../production/authentication/overview.md#ldap)                                                                                                    | See link                                                                 |
| `LOGS_DIR_PATH`                  | Override the logs directory path. Default path is the variables_dir path (e.g. `/home/src/mage_data/`)                                                          | `/home/src/logs_dir`                                                     |
| `MAGE_ACCESS_TOKEN_EXPIRY_TIME`  | [More information](../../production/authentication/overview.md#ldap)                                                                                                    | See link                                                                 |
| `MAGE_BASE_PATH`                 | The base path or prefix of the MageML server url. [More information](#setting-the-prefix-for-the-mageml-url)                                          | `base/path`                                                              |
| `MAGE_GATEWAY`                   | `on` serves the web server through the Rust gateway (`mage-service gateway`, from `mage-ml[services]`): the server listens on a loopback port and the gateway on the port users open. Responses are the same; it adds under 1 ms. [More information](../gateway.md) | `on`                                                                     |
| `MAGE_GATEWAY_SHADOW`            | With `MAGE_GATEWAY=on`: the routes the gateway also answers from the metadata database and compares with the server's answers (default `block_runs,logs,pipeline_run,pipeline_runs,pipeline_schedules`), or `off`. [More information](../gateway.md#shadow-reads) | `off`                                                                    |
| `MAGE_GATEWAY_SERVE`             | With `MAGE_GATEWAY=on`: shadowed routes the gateway answers itself when it allows the read (`block_runs`, `logs`, `pipeline_run`, `pipeline_runs`, `pipeline_schedules`); off by default. [More information](../gateway.md#serving) | `block_runs,pipeline_run`                                               |
| `MAGE_GATEWAY_SHADOW_CONCURRENCY` | With `MAGE_GATEWAY=on`: shadow comparisons running at once; one past the limit is skipped and counted. | `4` |
| `MAGE_GATEWAY_SCHEDULER_SHADOW`  | With `MAGE_GATEWAY=on`: `off` stops the gateway from checking that the scheduler starts the runs its triggers call for. [More information](../gateway.md#the-scheduler-in-shadow) | on |
| `MAGE_GATEWAY_SCHEDULER_GRACE_SECONDS` | Seconds after an execution date is due before its run counts as missing in the scheduler shadow. | `120` |
| `MAGE_LOG_QUERY_VALUES`          | SQL loaders log their queries with string literals masked as `'…'`, so values written in a query stay out of run logs. `on` logs the values, for local debugging. | `on`                                                                     |
| `MAGE_REQUESTS_BASE_PATH`        | [More information](#setting-the-prefix-for-the-mageml-url)                                                                                          | `base/path`                                                              |
| `MAGE_ROUTES_BASE_PATH`          | [More information](#setting-the-prefix-for-the-mageml-url)                                                                                          | `base/path`                                                              |
| `MAGE_CACHE_DIRECTORY`           | The directory MageML uses for storing and retrieving temporary data used in the UI.                                                                               | `/root/.mage_data/default_repo/.cache`                                   |
| `MAGE_DATABASE_CONNECTION_URL`   | Specify the database connection url for orchestration DB. Defaults to local sqlite db.                                                                          | [Example](../../production/configuring-production-settings/overview.md#postgres) |
| `MAGE_DATABASE_OUTAGE_SECONDS`   | Seconds a block run's worker waits for an unreachable metadata database before it records the block's result (the check before an output write, the completion or the failure). While it waits, the scheduler does not run the block again. A worker that waits longer gives up, and once the database is back the block run fails with a message naming the outage, without running again: its side effects may be done. Without it, 600; `0` does not wait. | `1800` |
| `MAGE_DATABASE_WAIT_SECONDS` | Seconds the server waits at its start for a metadata database that cannot be reached yet, such as one started next to MageML in Docker Compose, before it stops with the reason (60). A database that refuses the login, or a MySQL or MariaDB database that does not exist, stops the start at once. | |
| `MAGE_APPS_MAX_RUNNING` | How many [data apps](../../guides/pipelines/data-apps.md) run at once on the server; opening another stops the one unused the longest. | `4` |
| `MAGE_KERNEL_UNANSWERED_SECONDS` | Seconds a notebook kernel that had nothing to run (or stayed busy with a block you interrupted) may stay silent after another block is run, before MageML reports it and starts a new kernel ([kernels](../../getting-started/kernels.md#restart-kernel)). | `30` |
| `MAGE_MEMORY_RELEASE_SECONDS` | Seconds between the server's checks of its memory. After 16 MB of growth since the last release, the server runs a full garbage collection and gives freed memory back to the system; the scheduler does the same after its passes. `0` or `off` turns it off ([server health](../../production/server-health.md#memory-over-long-runs)). | `60` |
| `MAGE_SCHEDULER_LEASE` | `off` turns off the database lease that keeps one scheduler per project across machines without `REDIS_URL` ([architecture](../../production/deploying-to-cloud/architecture.md)). With `REDIS_URL` set, Redis locks are used and the lease is off. | `on` |
| `MAGE_SCHEDULER_LEASE_TTL_SECONDS` | Seconds a scheduler's lease lasts without renewal before another scheduler takes it over; it renews every sixth of this. | `30` |
| `MAGE_SCHEDULER_WAKEUPS` | `off` keeps the scheduler to its 10-second check instead of also waking when an active time trigger's next run is due ([pipeline performance](../../production/pipeline-performance.md)). | `on` |
| `MAGE_WORKER_MERGE` | `off` keeps every pipeline run's Python workers apart, even those whose packages resolve at the same versions ([workers that run as one](../../guides/pipelines/python-workers.md#workers-that-run-as-one)). | `on` |
| `MAGE_PUBLIC_HOST`               | The public host url that can be used to access the MageML app. This value will be used in emails or other notifications.                                          | `http://localhost:6789`                                                  |
| `MAGE_REPORTS_MAX_PARALLEL` | How many [scheduled reports](../../guides/pipelines/reports.md) render at once on the server; the others wait. | `2` |
| `MAGE_RESTART_STREAMING_PIPELINES_ON_REQUIREMENTS_CHANGE` | When true, running streaming pipelines restart after MageML installs the project's `requirements.txt` (a git pull or reset that installs requirements), so they load the new packages. An edit that is not installed, or an install that fails, restarts nothing. | 1                                                                        |
| `MAX_PRINT_OUTPUT_LINES`         | Caps the `stdout` lines, such as from `print` statements, of each output message from the websocket server. Not set by default: output is never cut.                         | `100`                                                                    |
| `REQUIRE_USER_AUTHENTICATION`    | Enable user authentication in MageML. [More information](../../production/authentication/overview.md)                                                                     | 1                                                                        |
| `MAGE_SIGN_IN_MAX_FAILURES`      | Failed sign-ins an account may have within `MAGE_SIGN_IN_WINDOW_SECONDS` before its sign-ins are refused until the oldest leaves the window. | `10` |
| `MAGE_SIGN_IN_WINDOW_SECONDS`    | The window of `MAGE_SIGN_IN_MAX_FAILURES`, in seconds. | `900` |
| `RUN_PIPELINE_IN_ONE_PROCESS`    | When True, pipelines will run in one process, unless otherwise specified in the settings for a given pipeline.                                                  | 1
| `SERVER_VERBOSITY`               | [More information](../../observability/logging.md#server-logging)                                                                                           | See link                                                                 |
| `SHELL_COMMAND`                  | Set shell command to use for the MageML terminal. Default command is `bash` for macOS/Unix and `cmd` for Windows.                                                 | `bash`, `cmd`, ...                                                       |
| `ULIMIT_NO_FILE`                 | The limit of open files the server sets for itself at its start (and its kernels and workers), up to the system's hard limit. Without it the server raises a lower limit to 4096. | 4096                                                                     |
| `USER_CODE_PATH`                 | Set this path to be `/home/src/{your_project_name}` so that MageML starts your project and installs the packages in requirements.txt when starting the container. | `/home/src/mage_project`                                                 |
