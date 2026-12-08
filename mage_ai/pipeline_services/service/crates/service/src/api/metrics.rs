//! Prometheus metrics: counts and durations, never data.

use super::{ApiResult, AppState, BUCKETS, IntoResponse, Response, RunStatus, State, header};

pub(crate) async fn metrics(State(state): State<AppState>) -> ApiResult<Response> {
    use std::fmt::Write;
    let mut out = String::new();
    let service = &state.service;
    let _ = writeln!(
        out,
        "# HELP mage_service_runs Runs by pipeline and status, in the run history."
    );
    let _ = writeln!(out, "# TYPE mage_service_runs gauge");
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
    let streams: Vec<(String, crate::stream::StreamStatus)> = service
        .streams
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .iter()
        .map(|(k, v)| (k.clone(), v.lock().map(|s| s.clone()).unwrap_or_default()))
        .collect();
    if !streams.is_empty() {
        for (name, help) in [
            (
                "messages_in",
                "Messages a stream read since the service started.",
            ),
            (
                "messages_out",
                "Messages a stream handed to its sinks since the service started.",
            ),
            (
                "batches",
                "Batches a stream read since the service started.",
            ),
            (
                "retries",
                "Retried transforms and writes since the service started.",
            ),
            (
                "restarts",
                "Times a stream started again by itself after its exactly-once transaction \
                 was lost.",
            ),
            (
                "dead_lettered_batches",
                "Batches sent to the dead-letter sink.",
            ),
            (
                "late",
                "Messages behind their partition's watermark when they arrived.",
            ),
            (
                "untimed",
                "Messages without an event time, in a stream with event time.",
            ),
            (
                "alerts",
                "Alerts a stream raised, such as a sink failing repeatedly.",
            ),
        ] {
            let _ = writeln!(out, "# HELP mage_service_stream_{name}_total {help}");
            let _ = writeln!(out, "# TYPE mage_service_stream_{name}_total counter");
            for (pipeline, s) in &streams {
                let value = match name {
                    "messages_in" => s.messages_in,
                    "messages_out" => s.messages_out,
                    "batches" => s.batches,
                    "retries" => s.retries,
                    "restarts" => s.restarts,
                    "dead_lettered_batches" => s.dead_lettered_batches,
                    "late" => s.late,
                    "untimed" => s.untimed,
                    _ => s.alerts,
                };
                let _ = writeln!(
                    out,
                    "mage_service_stream_{name}_total{{pipeline=\"{}\"}} {value}",
                    escape(pipeline)
                );
            }
        }
        let _ = writeln!(
            out,
            "# HELP mage_service_stream_lag_messages Messages behind the end of each partition \
             this instance reads."
        );
        let _ = writeln!(out, "# TYPE mage_service_stream_lag_messages gauge");
        for (pipeline, s) in &streams {
            for (partition, lag) in &s.lag {
                let _ = writeln!(
                    out,
                    "mage_service_stream_lag_messages{{pipeline=\"{}\",partition=\"{partition}\"}} {lag}",
                    escape(pipeline)
                );
            }
        }
        let _ = writeln!(
            out,
            "# HELP mage_service_stream_watermark_seconds Each partition's watermark, as Unix \
             time: no event before it is still expected."
        );
        let _ = writeln!(out, "# TYPE mage_service_stream_watermark_seconds gauge");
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
        let _ = writeln!(out, "# HELP mage_service_stream_up 1 while a stream runs.");
        let _ = writeln!(out, "# TYPE mage_service_stream_up gauge");
        for (pipeline, s) in &streams {
            let up = u8::from(matches!(s.state, crate::stream::StreamState::Running));
            let _ = writeln!(
                out,
                "mage_service_stream_up{{pipeline=\"{}\"}} {up}",
                escape(pipeline)
            );
        }
    }
    let _ = writeln!(
        out,
        "# HELP mage_service_block_seconds Block attempt durations since the service started."
    );
    let _ = writeln!(out, "# TYPE mage_service_block_seconds histogram");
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
    let monitors = service.monitor_metrics();
    if !monitors.is_empty() {
        let _ = writeln!(
            out,
            "# HELP mage_service_monitor_result The last result of each monitor: 0 pass, 1 hold, \
             2 warn, 3 fail, 4 error."
        );
        let _ = writeln!(out, "# TYPE mage_service_monitor_result gauge");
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
        let _ = writeln!(
            out,
            "# HELP mage_service_monitor_check The value of each check of the last run of each \
             monitor: drift, missing share, rows, age, metrics."
        );
        let _ = writeln!(out, "# TYPE mage_service_monitor_check gauge");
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
    if let Some(tracer) = crate::traces::tracer() {
        use std::sync::atomic::Ordering::Relaxed;
        let _ = writeln!(
            out,
            "# HELP mage_service_trace_spans_total Spans by outcome: sent to the collector, \
             failed (the collector did not take them) or dropped (the queue was full)."
        );
        let _ = writeln!(out, "# TYPE mage_service_trace_spans_total counter");
        for (outcome, count) in [
            ("sent", &tracer.counts.sent),
            ("failed", &tracer.counts.failed),
            ("dropped", &tracer.counts.dropped),
        ] {
            let _ = writeln!(
                out,
                "mage_service_trace_spans_total{{outcome=\"{outcome}\"}} {}",
                count.load(Relaxed)
            );
        }
    }
    if let Some(lineage) = crate::lineage::lineage() {
        use std::sync::atomic::Ordering::Relaxed;
        let _ = writeln!(
            out,
            "# HELP mage_service_lineage_events_total OpenLineage events by outcome: sent, \
             failed (the backend did not take them) or dropped (the queue was full)."
        );
        let _ = writeln!(out, "# TYPE mage_service_lineage_events_total counter");
        for (outcome, count) in [
            ("sent", &lineage.counts.sent),
            ("failed", &lineage.counts.failed),
            ("dropped", &lineage.counts.dropped),
        ] {
            let _ = writeln!(
                out,
                "mage_service_lineage_events_total{{outcome=\"{outcome}\"}} {}",
                count.load(Relaxed)
            );
        }
    }
    let rollouts: Vec<_> = service
        .manifest
        .models
        .iter()
        .filter(|m| m.rollout.is_some())
        .filter_map(|m| crate::rollout::read_state(&service.data_dir, &m.name).map(|s| (m, s)))
        .collect();
    if !rollouts.is_empty() {
        let _ = writeln!(
            out,
            "# HELP mage_service_rollout_share The share of keyed rows a model's challenger \
             answers."
        );
        let _ = writeln!(out, "# TYPE mage_service_rollout_share gauge");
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
        let _ = writeln!(
            out,
            "# HELP mage_service_rollout_step_rows Rows of the rollout's current step: served \
             by the challenger, fallen back to the champion, or without a key."
        );
        let _ = writeln!(out, "# TYPE mage_service_rollout_step_rows gauge");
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
    let _ = writeln!(out, "# TYPE mage_service_up gauge");
    let _ = writeln!(out, "mage_service_up 1");
    let _ = writeln!(
        out,
        "mage_service_start_time_seconds {}",
        service.started_at.timestamp()
    );
    Ok(([(header::CONTENT_TYPE, "text/plain; version=0.0.4")], out).into_response())
}

pub(crate) fn escape(value: &str) -> String {
    value
        .replace('\\', "\\\\")
        .replace('"', "\\\"")
        .replace('\n', "\\n")
}
