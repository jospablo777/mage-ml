# Architecture

<img src="https://mage-ai.github.io/assets/mage-architecture.png" alt="MageML architecture" />

*MageML architecture diagram*

## Server

The MageML server runs in an instance or container. It is responsible for the following:
- Handle all the API requests.
- Interact with the storage to read and write data.
- Run the websocket server to handle websocket requests.
- Execute the pipeline code in the kernel.
- Handle user authentication.

The MageML server creates the scheduler process once the server starts. The scheduler process is responsible for
scheduling pipeline runs for active pipeline triggers.

## Stopping the server

On SIGTERM or Ctrl-C the server stops its scheduler, which stops its block runs (up to 15 s),
then exits. Runs it interrupts stay running in the metadata database, and the next server
that starts on that database completes them.

A server still running `MAGE_SHUTDOWN_TIMEOUT_SECONDS` (30 by default) after the signal, or
sent the signal a second time, prints the names and stacks of its threads to stderr, kills
the processes it started and exits with 1. Give your process manager at least that time plus
10 s before it kills the server, so the stacks reach the logs:

| Where the server runs | Setting | Its default |
| --- | --- | --- |
| `docker run` | `--stop-timeout 40` | 10 s |
| Docker Compose | `stop_grace_period: 40s` | 10 s |
| Kubernetes | the pod's `terminationGracePeriodSeconds: 40` | 30 s |
| systemd | `TimeoutStopSec=40` in the unit | 90 s |

Workspaces that MageML creates on Kubernetes get this grace period from their container's
`MAGE_SHUTDOWN_TIMEOUT_SECONDS` (40 s without it), and the repository's `docker-compose.yml`
gives its server services 40 s.

## Storage

In the storage layer, MageML stores the following data:
- **Code files**: MageML stores code files on the local disk. You can use [git](../../guides/data-sync/git-integration.md) to sync the code between your local disk and the remote Git repository. If you deploy MageML in containers, you can mount a Network File System share in your container to persist the code and data on your disk.
- **Data and log files**: By default, MageML stores data and log files on the local disk. You can also configure it to store [logs](../../observability/logging.md#logging-to-external-destination) in an external storage.
- **Pipeline Trigger, Pipeline Run, User data, etc**.: Orchestration related objects and authentication related objects are stored in a database. By default, MageML uses a local SQLite database. In a production environment, you can configure MageML to use a [Postgres database](../configuring-production-settings/overview.md#databases).
- **Secrets**: MageML supports storing [secrets](../../development/variables/secrets.md) in the database. It's also recommended to use an external [Secret Manager](secrets/AWS.md) to store secrets.

## When the metadata database is away

The server and its scheduler keep running while the metadata database is unreachable and
pick up again when it answers.

- **Block runs in progress**: a block's worker that cannot record the block's result waits
  for the database, up to `MAGE_DATABASE_OUTAGE_SECONDS` (600 by default), and logs when it
  starts waiting and when the database answers. While it waits, the block does not run
  again. A worker that waits longer gives up; once the database is back the block run fails
  with a message naming the outage, without running again, because its side effects may be
  done. Retry it to run it again.
- **Schedules**: times that fall due while the database is away get no run. Each trigger
  gets one run for its latest due time when the database answers again, as after a stopped
  scheduler. To run the times in between, start a
  [backfill](../../orchestration/backfills/overview.md) for that period.

## Executors

MageML supports different types of executors to execute jobs:
* Local process executor
* ECS executor (AWS)
* GCP Cloud Run executor
* Azure Container Instance executor
* Kubernetes executor

Check out this [doc](../configuring-production-settings/compute-resource.md#block-executor) to learn about how to configure these executors.

## Scale web server and schedulers

By default, MageML runs the web server and scheduler in the same container. MageML supports horizontal scaling by separating the web server and scheduler,
and running multiple replicas of each.

To separate the web server and scheduler, you can override the container command with the commands below:
* Run scheduler only (The scheduler doesn't need dedicated IP and port)
    ```bash
    /app/run_app.sh mage start project_name --instance-type scheduler
    ```
* Run web server only
    ```bash
    /app/run_app.sh mage start project_name --instance-type web_server
    ```

To run multiple schedulers simultaneously, you will need to specify the `REDIS_URL` environment variable in your container. The Redis storage is used to coordinate the job scheduling between multiple containers to resolve race conditions. Here is an example Redis URL format: `redis://redis:6379/0`

While `REDIS_URL` is set and Redis does not respond, schedulers stop creating runs. They retry the connection every 10 seconds, which `REDIS_LOCK_RECONNECT_INTERVAL` overrides. Without `REDIS_URL` there is no coordination, so run a single scheduler. A second scheduler
started on the same project anyway (a second `mage start`, two containers on one data
volume) says so in its log and waits: it schedules nothing until the first one stops, then
takes over. Two schedulers that both ran without Redis each took the other's running block
for an interrupted one and ran it again, and it never finished. The wait goes by a lock file
in the project's data folder, so it covers schedulers that share that folder. Schedulers on
separate machines that share the database wait the same way, by a lease in the database
(`scheduler_lease`): the running scheduler renews it every 5 seconds; another one takes over
when it has not been renewed for 30 seconds (`MAGE_SCHEDULER_LEASE_TTL_SECONDS`), or at once
when the running one stops cleanly. A scheduler that finds its lease taken stops scheduling.
To run several schedulers at once, set `REDIS_URL`; `MAGE_SCHEDULER_LEASE=off` turns the
lease off.

Whatever the locks, a trigger's occurrence (its execution date) runs once: the scheduler that
creates its run claims it in the database, in the run's transaction, and a second scheduler's
claim of the same occurrence fails, so it skips it (the `pipeline_schedule_occurrence` table,
keyed by trigger and execution date). Retries, API and event triggers do not claim. The locks
are still needed: they keep two schedulers from running the same block runs.
