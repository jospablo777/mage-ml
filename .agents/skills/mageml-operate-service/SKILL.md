---
name: mageml-operate-service
description: Deploys, watches, scales and rolls back exported pipeline services on Docker or Kubernetes. Use when deploying a service, checking what runs where, reading a deployed service's runs and logs, or rolling one back.
---

# Operate a service

An exported service (`mageml-export-service`) is a container that runs pipelines without
MageML. Operating it is: deploy what the repository holds, see what runs, read its runs
and logs, and roll back when a deploy goes wrong.

## Use another skill when

| The task | Skill |
| --- | --- |
| Create and export the service | `mageml-export-service` |
| A stream inside the service lags or stopped | `mageml-operate-stream` |
| Roll a new model out step by step | `mageml-roll-out-model` |
| Alerts on the service | `mageml-monitor-and-alert` |
| A run inside the service failed | `mageml-debug-run` |
| Kubernetes Jobs for single heavy blocks | `mageml-heavy-compute` |

## Environments

```yaml
# services/shop-live/environments/prod.yaml
target: kubernetes             # or docker (this machine's Docker)
context: prod-cluster          # required: a deploy never goes to the current context
namespace: shop
image: registry.example.com/team/shop-live
platforms: [linux/amd64]
storage: 5Gi                   # the run history volume
resources:
  limits: {memory: 1Gi}
schedules: on                  # the service runs its time triggers
variables:
  REGION: eu
```

Secrets go in `services/shop-live/.env.prod` (git-ignored), passed to the container in a
private file or Secret, never on a command line.

## Deploy, watch, roll back

```bash
mage service diff shop-live --env prod        # what the repository changed since the deployed commit
mage service deploy shop-live --env prod      # build, test, deploy, wait for /healthz, undo on failure
mage service status                           # per environment: what runs, health, behind the repository?
mage service runs shop-live --env prod --status failed
mage service logs shop-live --env prod --run <run_id>
mage service logs shop-live --env prod --engine --follow   # the engine's own log
mage service rollback shop-live --env prod    # the previous deployment again
```

- **What runs must be a commit**: uncommitted inputs stop the deploy, unless
  `--allow-uncommitted "<reason>"`, which is recorded and shown by `status`.
- **The deploy checks before it ships**: service tests (`--skip-tests "<reason>"` records
  why), and a declared output change that breaks consumers (`--allow-breaking "<reason>"`).
- **A failed deploy undoes itself**: an unhealthy container is removed and the previous one
  runs again; on Kubernetes, `kubectl rollout undo`.
- `--from staging` deploys the image staging runs, tested there, without building.
- Streams: the deploy takes a savepoint of the running Kafka streams first (`--savepoint`,
  on by default; `mageml-operate-stream`).

## Run it reliably

| Concern | Setting |
| --- | --- |
| Who may call it | `MAGE_SERVICE_TOKEN` (required when reachable from other hosts); `MAGE_SERVICE_READ_TOKEN` for read-only clients |
| Run history on disk | A volume at `/var/lib/mage-service`; `MAGE_SERVICE_RETENTION_DAYS` lowers it for frequent runs |
| Several instances on several machines | `MAGE_SERVICE_LEDGER_URL` (PostgreSQL) and its own `MAGE_SERVICE_LEDGER_SCHEMA`; each run runs once, one instance owns schedules |
| Metrics | `/metrics` for Prometheus |
| Traces | `OTEL_EXPORTER_OTLP_ENDPOINT` (OTLP over HTTP, port 4318) |
| Schedules | At least one instance always up; serverless platforms need minimum instances 1 |

## Done when

| Claim | Evidence |
| --- | --- |
| What runs is a commit | `mage service status` shows the environment at the repository's commit, not behind it |
| The deploy checked itself | `mage service deploy <service> --env <env>` ran its tests and waited for `/healthz` |
| It is healthy now | `mage service runs <service> --env <env> --status failed` shows no new failures since the deploy |
| Rollback works | `mage service rollback <service> --env <env>` was tried once outside production |
| Logs are reachable | `mage service logs <service> --env <env> --run <run_id>` prints a run's lines |
| The platform fits | The image's architecture matches the hosts, and the platform keeps the container running between requests |

## Gotchas

- **The image's platform**: an image built on Apple silicon (arm64) doesn't start on most
  cloud servers; set `platforms: [linux/amd64]`.
- **Lambda-style platforms** freeze containers between events: schedules won't run there.
- **A second service on the same ledger schema is refused** at start; give each its own.
- **An engine older than the export refuses it**: upgrade `mageml-engine` in the image's
  environment.
