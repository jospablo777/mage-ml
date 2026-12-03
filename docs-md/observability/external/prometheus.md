# Monitoring with Prometheus

## Enable Prometheus

You will need to add `ENABLE_PROMETHEUS` environment variable as `true` in order to
enable Prometheus style metrics on the \<BASE_PATH\>/metrics route.
The OpenTelemetry and Prometheus packages it uses are part of the `all` extra, which the image
built from the repository's Dockerfile includes.

## Prometheus metrics

When enabled, MageML publishes metrics for the HTTP server (Tornado) as well as for
the Python runtime. The /metrics route will be updated on-demand to respond to scrape requests.

## Pipeline and block runs

Each scrape reads the project's runs from MageML's database, so runs that ran in the
scheduler, in workers or on other replicas count.

| Metric | Labels | Value |
| --- | --- | --- |
| `mage_pipeline_runs` | `pipeline`, `status` | Pipeline runs by status |
| `mage_block_runs` | `pipeline`, `block`, `status` | Block runs by status |
| `mage_pipeline_run_last_duration_seconds` | `pipeline` | Seconds the last completed run took |
| `mage_pipeline_run_last_success_timestamp_seconds` | `pipeline` | When the last completed run ended (Unix time) |

An alert on a pipeline that stopped succeeding:

```yaml
- alert: PipelineNotSucceeding
  expr: time() - mage_pipeline_run_last_success_timestamp_seconds{pipeline="orders"} > 2 * 3600
```

## Queues and wait times

How much waits now, and how long block runs waited and ran lately. A run's own timeline
is on its run page and in `mage run-timeline` ([Run timelines](../../guides/pipelines/run-timeline.md)).

| Metric | Labels | Value |
| --- | --- | --- |
| `mage_pipeline_runs_waiting` | `pipeline` | Pipeline runs created and not started yet |
| `mage_pipeline_run_oldest_waiting_seconds` | `pipeline` | How long the oldest of them has waited |
| `mage_block_runs_queued` | `pipeline` | Block runs handed to a worker and not started yet |
| `mage_block_run_oldest_queued_seconds` | `pipeline` | How long the oldest of them has waited for a worker |
| `mage_block_run_queue_seconds` | `pipeline`, `block`, `quantile` | Time block runs waited for a worker |
| `mage_block_run_run_seconds` | `pipeline`, `block`, `quantile` | Time block runs ran |
| `mage_block_runs_ended_in_window` | `pipeline`, `block` | Block runs those two count |

The last three cover the block runs that ended in the last hour
(`MAGE_RUN_METRICS_WINDOW_SECONDS`, 3600 by default); `quantile` is `0.5`, `0.95` or `1`
(the longest). Dynamic block runs count as their block.

Alerts on workers that fall behind, and on a block that got slower:

```yaml
- alert: BlockRunsWaitForWorkers
  expr: mage_block_run_oldest_queued_seconds > 600
- alert: BlockSlowerThanUsual
  expr: >
    mage_block_run_run_seconds{quantile="0.5"}
      > 2 * avg_over_time(mage_block_run_run_seconds{quantile="0.5"}[7d])
  for: 30m
```

Exported services publish their own metrics on their `/metrics` route.
