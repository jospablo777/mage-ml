---
name: mageml-monitor-and-alert
description: Alerts people when pipelines fail, run late or produce stale data, through Slack, email and other channels. Use when setting up alerts, a failure went unnoticed, adding SLAs, or wiring MageML into Prometheus or OpenTelemetry.
---

# Alerts and monitoring

Three kinds of signal, each with its place:

| Signal | Where | Skill |
| --- | --- | --- |
| A run failed, or ran past its SLA | `notification_config` and the trigger's `sla` | Below |
| An output looks wrong (volume, nulls, drift, staleness) | A monitor on the block's output | `mageml-data-quality` |
| The server or scheduler is unwell | `/api/status`, server health, `/metrics` | `mageml-run-server` |

## Use another skill when

| The task | Skill |
| --- | --- |
| Monitors on a block's output, contracts, quarantine | `mageml-data-quality` |
| Stale datasets and their owners | `mageml-datasets` |
| A model's drift and performance | `mageml-monitor-model` |
| A stream's lag and dead letters | `mageml-operate-stream` |
| An exported service's health | `mageml-operate-service` |
| The server's own health and metrics | `mageml-run-server` |
| An alert fired: find why | `mageml-debug-run`, `mageml-triage-project` |

## Alerts on runs

```yaml
# metadata.yaml (the project's; a pipeline's own metadata.yaml overrides it)
notification_config:
  alert_on:
    - trigger_failure        # a triggered run failed
    - trigger_passed_sla     # a run still going after its trigger's sla
  slack_config:
    webhook_url: "{{ env_var('MAGE_SLACK_WEBHOOK_URL') }}"
  message_templates:
    failure:
      details: >
        {pipeline_uuid} failed ({pipeline_schedule_name}): {error}
        {pipeline_run_url}
```

```yaml
# pipelines/<pipeline>/triggers.yaml
triggers:
- name: daily
  schedule_type: time
  schedule_interval: '@daily'
  sla: 3600                  # seconds
```

- Channels: `slack_config`, `email_config`, `opsgenie_config`, `discord_config`, `google_chat_config`,
  `telegram_config` and `teams_config`; each takes its credentials from `env_var()` or secrets,
  never literal (`metadata.yaml` is rendered as a template).
- `alert_on` defaults to `trigger_failure` and `trigger_passed_sla`; `trigger_success` adds
  success messages.
- Template variables: `{pipeline_uuid}`, `{pipeline_schedule_name}`, `{pipeline_run_url}`,
  `{execution_time}`, `{error}` and others; set `MAGE_PUBLIC_HOST` so the run URL works
  outside the server.
- Alerts go out for triggered runs, not for `mage run` or editor runs.

## Watch from outside

| Tool | How |
| --- | --- |
| Cron or CI | `mage health <project> <pipeline> --once` exits 3 when the pipeline is failing or degraded |
| Prometheus | `ENABLE_PROMETHEUS=1`: `/metrics` with pipeline and block run counts |
| OpenTelemetry | `OTEL_EXPORTER_OTLP_ENDPOINT` sends the server's traces to a collector |
| A monitor that fires during known work | `mage monitor-silence <project> <monitor> --hours 24 --reason "<why>"` |

## Test the alert path

Fail a run on purpose (a trigger on a pipeline whose block raises) and check the message
arrives, with a working link. An alert that was never seen is not known to work.

## Done when

| Claim | Evidence |
| --- | --- |
| A failure reaches a person | A run failed on purpose produced a message in the channel, with a link that opens the run |
| Late runs alert too | The trigger has an `sla`, and `trigger_passed_sla` is in `alert_on` |
| Stale data is caught | A monitor's `freshness` or a dataset's `max_age` covers each output people depend on |
| The alert names its owner | Each alerting pipeline has a channel someone reads, and the message says which pipeline and run |
| The channel's address is a secret | The webhook URL comes from a secret or an environment variable, not from the file |

## Gotchas

- **Too many alerts get ignored**: alert on failures and SLAs of what people depend on;
  watch the rest with `mage health` and the **Overview** page.
- **Retries delay the failure alert** until the last attempt fails; set retries and SLAs
  together (`mageml-configure-pipeline`).
- **A webhook URL is a secret**: anyone with it can post to the channel.
- **Stale data raises no run failure**: a pipeline that succeeded on yesterday's data needs a
  freshness monitor or a dataset's `max_age` (`mageml-data-quality`).
