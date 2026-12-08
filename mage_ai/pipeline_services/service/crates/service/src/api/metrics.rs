//! Prometheus metrics: counts and durations, never data.

use std::fmt::Write;
use std::sync::atomic::{AtomicU64, Ordering::Relaxed};

use super::{ApiResult, AppState, BUCKETS, IntoResponse, Response, RunStatus, State, header};
use crate::service::Service;
use crate::stream::StreamStatus;

pub(crate) async fn metrics(State(state): State<AppState>) -> ApiResult<Response> {
    let mut out = String::new();
    let service = &state.service;
    write_runs(&mut out, service)?;
    write_streams(&mut out, service);
    write_blocks(&mut out, service);
    write_monitors(&mut out, service);
    if let Some(tracer) = crate::traces::tracer() {
        write_outcomes(
            &mut out,
            "mage_service_trace_spans_total",
            "Spans by outcome: sent to the collector, failed (the collector did not take them) \
             or dropped (the queue was full).",
            [
                ("sent", &tracer.counts.sent),
                ("failed", &tracer.counts.failed),
                ("dropped", &tracer.counts.dropped),
            ],
        );
    }
    if let Some(lineage) = crate::lineage::lineage() {
        write_outcomes(
            &mut out,
            "mage_service_lineage_events_total",
            "OpenLineage events by outcome: sent, failed (the backend did not take them) or \
             dropped (the queue was full).",
            [
                ("sent", &lineage.counts.sent),
                ("failed", &lineage.counts.failed),
                ("dropped", &lineage.counts.dropped),
            ],
        );
    }
    write_rollouts(&mut out, service);
    let _ = writeln!(out, "# TYPE mage_service_up gauge");
    let _ = writeln!(out, "mage_service_up 1");
    let _ = writeln!(
        out,
        "mage_service_start_time_seconds {}",
        service.started_at.timestamp()
    );
    Ok(([(header::CONTENT_TYPE, "text/plain; version=0.0.4")], out).into_response())
}

/// A metric family's `# HELP` and `# TYPE` lines.
fn family(out: &mut String, name: &str, kind: &str, help: &str) {
    let _ = writeln!(out, "# HELP {name} {help}");
    let _ = writeln!(out, "# TYPE {name} {kind}");
}

fn write_runs(out: &mut String, service: &Service) -> ApiResult<()> {
    family(
        out,
        "mage_service_runs",
        "gauge",
        "Runs by pipeline and status, in the run history.",
    );
    for pipeline in &service.manifest.pipelines {
        for status in [
            RunStatus::Queued,
            RunStatus::Running,
            RunStatus::Completed,
            RunStatus::Failed,
            RunStatus::Cancelled,
        ] {
            let count = service.ledger.count(&pipeline.uuid, status)?;
            let _ = writeln!(
                out,
                "mage_service_runs{{pipeline=\"{}\",status=\"{}\"}} {count}",
                escape(&pipeline.uuid),
                status.as_str()
            );
        }
    }
    Ok(())
}

/// A stream counter: its name in `mage_service_stream_<name>_total`, its help text and its
/// value.
struct StreamCounter {
    name: &'static str,
    help: &'static str,
    value: fn(&StreamStatus) -> u64,
}

const STREAM_COUNTERS: [StreamCounter; 9] = [
    StreamCounter {
        name: "messages_in",
        help: "Messages a stream read since the service started.",
        value: |s| s.messages_in,
    },
    StreamCounter {
        name: "messages_out",
        help: "Messages a stream handed to its sinks since the service started.",
        value: |s| s.messages_out,
    },
    StreamCounter {
        name: "batches",
        help: "Batches a stream read since the service started.",
        value: |s| s.batches,
    },
    StreamCounter {
        name: "retries",
        help: "Retried transforms and writes since the service started.",
        value: |s| s.retries,
    },
    StreamCounter {
        name: "restarts",
        help: "Times a stream started again by itself after its exactly-once transaction was lost.",
        value: |s| s.restarts,
    },
    StreamCounter {
        name: "dead_lettered_batches",
        help: "Batches sent to the dead-letter sink.",
        value: |s| s.dead_lettered_batches,
    },
    StreamCounter {
        name: "late",
        help: "Messages behind their partition's watermark when they arrived.",
        value: |s| s.late,
    },
    StreamCounter {
        name: "untimed",
        help: "Messages without an event time, in a stream with event time.",
        value: |s| s.untimed,
    },
    StreamCounter {
        name: "alerts",
        help: "Alerts a stream raised, such as a sink failing repeatedly.",
        value: |s| s.alerts,
    },
];

fn write_streams(out: &mut String, service: &Service) {
    let streams: Vec<(String, StreamStatus)> = service
        .streams
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .iter()
        .map(|(k, v)| (k.clone(), v.lock().map(|s| s.clone()).unwrap_or_default()))
        .collect();
    if streams.is_empty() {
        return;
    }
    for StreamCounter { name, help, value } in STREAM_COUNTERS {
        family(
            out,
            &format!("mage_service_stream_{name}_total"),
            "counter",
            help,
        );
        for (pipeline, s) in &streams {
            let _ = writeln!(
                out,
                "mage_service_stream_{name}_total{{pipeline=\"{}\"}} {}",
                escape(pipeline),
                value(s)
            );
        }
    }
    family(
        out,
        "mage_service_stream_lag_messages",
        "gauge",
        "Messages behind the end of each partition this instance reads.",
    );
    for (pipeline, s) in &streams {
        for (partition, lag) in &s.lag {
            let _ = writeln!(
                out,
                "mage_service_stream_lag_messages{{pipeline=\"{}\",partition=\"{partition}\"}} {lag}",
                escape(pipeline)
            );
        }
    }
    family(
        out,
        "mage_service_stream_watermark_seconds",
        "gauge",
        "Each partition's watermark, as Unix time: no event before it is still expected.",
    );
    for (pipeline, s) in &streams {
        for (partition, watermark) in &s.watermarks {
            if let Ok(time) = chrono::DateTime::parse_from_rfc3339(watermark) {
                let _ = writeln!(
                    out,
                    "mage_service_stream_watermark_seconds{{pipeline=\"{}\",partition=\"{partition}\"}} {:.3}",
                    escape(pipeline),
                    time.timestamp_millis() as f64 / 1000.0
                );
            }
        }
    }
    family(
        out,
        "mage_service_stream_up",
        "gauge",
        "1 while a stream runs.",
    );
    for (pipeline, s) in &streams {
        let up = u8::from(matches!(s.state, crate::stream::StreamState::Running));
        let _ = writeln!(
            out,
            "mage_service_stream_up{{pipeline=\"{}\"}} {up}",
            escape(pipeline)
        );
    }
}

fn write_blocks(out: &mut String, service: &Service) {
    family(
        out,
        "mage_service_block_seconds",
        "histogram",
        "Block attempt durations since the service started.",
    );
    for ((pipeline, block), m) in service.block_metrics() {
        let labels = format!(
            "pipeline=\"{}\",block=\"{}\"",
            escape(&pipeline),
            escape(&block)
        );
        for (bound, count) in BUCKETS.iter().zip(m.buckets.iter()) {
            let _ = writeln!(
                out,
                "mage_service_block_seconds_bucket{{{labels},le=\"{bound}\"}} {count}"
            );
        }
        let total = m.succeeded + m.failed;
        let _ = writeln!(
            out,
            "mage_service_block_seconds_bucket{{{labels},le=\"+Inf\"}} {total}"
        );
        let _ = writeln!(
            out,
            "mage_service_block_seconds_sum{{{labels}}} {}",
            m.seconds_sum
        );
        let _ = writeln!(out, "mage_service_block_seconds_count{{{labels}}} {total}");
        let _ = writeln!(
            out,
            "mage_service_block_failures_total{{{labels}}} {}",
            m.failed
        );
    }
}

fn write_monitors(out: &mut String, service: &Service) {
    let monitors = service.monitor_metrics();
    if monitors.is_empty() {
        return;
    }
    family(
        out,
        "mage_service_monitor_result",
        "gauge",
        "The last result of each monitor: 0 pass, 1 hold, 2 warn, 3 fail, 4 error.",
    );
    for ((pipeline, block, monitor), m) in &monitors {
        let _ = writeln!(
            out,
            "mage_service_monitor_result{{pipeline=\"{}\",block=\"{}\",monitor=\"{}\"}} {}",
            escape(pipeline),
            escape(block),
            escape(monitor),
            m.result
        );
    }
    family(
        out,
        "mage_service_monitor_check",
        "gauge",
        "The value of each check of the last run of each monitor: drift, missing share, rows, \
         age, metrics.",
    );
    for ((pipeline, block, monitor), m) in &monitors {
        for (check, column, segment, value) in &m.checks {
            let _ = writeln!(
                out,
                "mage_service_monitor_check{{pipeline=\"{}\",block=\"{}\",monitor=\"{}\",\
                 check=\"{}\",column=\"{}\",segment=\"{}\"}} {value}",
                escape(pipeline),
                escape(block),
                escape(monitor),
                escape(check),
                escape(column),
                escape(segment)
            );
        }
    }
}

/// A counter of what happened to the items of an export queue (spans, lineage events).
fn write_outcomes(out: &mut String, name: &str, help: &str, counts: [(&str, &AtomicU64); 3]) {
    family(out, name, "counter", help);
    for (outcome, count) in counts {
        let _ = writeln!(
            out,
            "{name}{{outcome=\"{outcome}\"}} {}",
            count.load(Relaxed)
        );
    }
}

fn write_rollouts(out: &mut String, service: &Service) {
    let rollouts: Vec<_> = service
        .manifest
        .models
        .iter()
        .filter(|m| m.rollout.is_some())
        .filter_map(|m| crate::rollout::read_state(&service.data_dir, &m.name).map(|s| (m, s)))
        .collect();
    if rollouts.is_empty() {
        return;
    }
    family(
        out,
        "mage_service_rollout_share",
        "gauge",
        "The share of keyed rows a model's challenger answers.",
    );
    for (model, state) in &rollouts {
        let _ = writeln!(
            out,
            "mage_service_rollout_share{{model=\"{}\",challenger=\"{}\",status=\"{}\"}} {}",
            escape(&model.name),
            escape(&state.challenger),
            state.status.as_str(),
            state.share
        );
    }
    family(
        out,
        "mage_service_rollout_step_rows",
        "gauge",
        "Rows of the rollout's current step: served by the challenger, fallen back to the \
         champion, or without a key.",
    );
    let shadow = service.data_dir.join("shadow");
    for (model, state) in &rollouts {
        let stats = crate::rollout::step_stats(
            &shadow,
            &model.name,
            &state.challenger,
            state.step_started_at,
        );
        for (kind, rows) in [
            ("served", stats.served_rows),
            ("fallback", stats.fallback_rows),
            ("unkeyed", stats.unkeyed_rows),
        ] {
            let _ = writeln!(
                out,
                "mage_service_rollout_step_rows{{model=\"{}\",kind=\"{kind}\"}} {rows}",
                escape(&model.name)
            );
        }
    }
}

pub(crate) fn escape(value: &str) -> String {
    value
        .replace('\\', "\\\\")
        .replace('"', "\\\"")
        .replace('\n', "\\n")
}
