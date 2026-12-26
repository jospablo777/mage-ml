//! What a stream runs with: its runner settings, sink scopes and the parts (source, sinks,
//! transform session) of a stream without a transaction.
#![allow(
    clippy::wildcard_imports,
    reason = "which parent items exist depends on the features"
)]

use super::*;

pub(crate) fn in_flight_bytes(stream: &mage_service_core::manifest::Stream) -> u64 {
    (stream.batch.max_bytes as u64).saturating_mul(4)
}

fn runner_config(stream: &mage_service_core::manifest::Stream) -> RunnerConfig {
    let sinks: Vec<SinkId> = (0..stream.sinks.len())
        .map(|i| SinkId(u16::try_from(i).unwrap_or(u16::MAX)))
        .collect();
    let errors = &stream.errors;
    let delay = Duration::from_secs_f64(errors.delay_seconds);
    let max_delay = Duration::from_secs_f64(errors.max_delay_seconds);
    RunnerConfig {
        tracker: TrackerConfig {
            required_sinks: sinks.clone(),
            max_in_flight_bytes: in_flight_bytes(stream),
            max_in_flight_batches: 8,
        },
        sinks,
        transform_retry: RetryPolicy {
            retries: errors.retries,
            delay,
            max_delay,
        },
        sink_retry: RetryPolicy {
            retries: errors.retries,
            delay,
            max_delay,
        },
        poison: if errors.dead_letter.is_some() {
            PoisonPolicy::DeadLetter
        } else {
            PoisonPolicy::Stop
        },
        has_dead_letter: errors.dead_letter.is_some(),
        alert_after: 5,
        exactly_once: stream.delivery == mage_service_core::manifest::Delivery::ExactlyOnce,
        max_refused_in_a_row: errors.stop_after_refused,
    }
}

/// The name sinks give the stream in object names and deduplication keys, with positions:
/// the pipeline's when its source's positions survive a restart (Kafka), otherwise the
/// pipeline's and this run's. A source that numbers its messages from 1 again at each start
/// would otherwise make a sink overwrite the objects of the last run, or drop new messages
/// as ones it already wrote (NATS message ids, ClickHouse insert tokens); a batch retried
/// within a run keeps its keys.
pub(crate) fn sink_scope(pipeline: &str, durable_positions: bool) -> String {
    if durable_positions {
        pipeline.to_string()
    } else {
        let run = uuid::Uuid::new_v4().simple().to_string();
        format!("{pipeline}~{}", &run[..16])
    }
}

/// A sink's own scope: two sinks writing to one place (a NATS stream, a ClickHouse table, a
/// bucket) after different blocks share the source's positions, so keys made from the stream
/// alone collided and the second sink's messages were dropped as duplicates.
pub(crate) fn own_scope(scope: &str, connector: &Connector) -> String {
    format!("{scope}.{}", connector.name)
}

pub(crate) fn parts(
    service: &Arc<Service>,
    pipeline: &Pipeline,
    log: RunLog,
) -> Result<StreamParts, String> {
    let stream = pipeline.stream.as_ref().expect("a stream");
    if stream.delivery == mage_service_core::manifest::Delivery::ExactlyOnce {
        return exactly_once_parts(service, pipeline, log);
    }
    let source: Box<dyn Source> = if stream.source.kind == ConnectorKind::Python {
        Box::new(
            crate::stream_python_source::PythonSource::new(
                service,
                &super::connectors::settings(service, &stream.source),
                super::connectors::limits(&stream.batch),
                log.clone(),
            )
            .map_err(|e| e.message)?,
        )
    } else {
        source(service, pipeline, &stream.source).map_err(|e| e.message)?
    };
    let scope = sink_scope(&pipeline.uuid, source.capabilities().durable_positions);
    // A Python sink runs in the stream's Python worker and logs to the stream's log.
    let made = |connector: &Connector| -> Result<Arc<dyn Sink>, String> {
        if connector.kind == ConnectorKind::Python {
            let config = super::connectors::settings(service, connector);
            return crate::stream_python_sink::PythonSink::new(service, &config, log.clone())
                .map(|sink| Arc::new(sink) as Arc<dyn Sink>)
                .map_err(|e| e.message);
        }
        sink(service, &own_scope(&scope, connector), connector).map_err(|e| e.message)
    };
    let mut sinks = Vec::new();
    for connector in &stream.sinks {
        sinks.push((made(connector)?, connector.after.clone()));
    }
    let dead_letter = match &stream.errors.dead_letter {
        Some(connector) => Some(made(connector)?),
        None => None,
    };
    // Message data in memory, for the editor's tap: development runs only.
    let tap = tap_on();
    let cancel = CancellationToken::new();
    let transform = transform_session(service, pipeline, log, tap, &cancel)?;
    Ok(parts_of(
        pipeline,
        source,
        sinks,
        dead_letter,
        transform,
        tap,
        None,
        cancel,
    ))
}

/// Whether the stream keeps the last messages at each tap point for the editor's tap
/// (`MAGE_SERVICE_TAP=on`): development runs only.
pub(crate) fn tap_on() -> bool {
    std::env::var("MAGE_SERVICE_TAP").is_ok_and(|v| v == "on" || v == "1")
}

/// A stream's parts from what its delivery chose: its source, its sinks and dead letters,
/// and the transaction they write through, if any.
#[allow(clippy::too_many_arguments)]
pub(crate) fn parts_of(
    pipeline: &Pipeline,
    source: Box<dyn Source>,
    sinks: Vec<(Arc<dyn Sink>, Option<String>)>,
    dead_letter: Option<Arc<dyn Sink>>,
    transform: Option<Box<dyn TransformSession>>,
    tap: bool,
    transaction: Option<Arc<dyn mage_stream_ports::Transaction>>,
    cancel: CancellationToken,
) -> StreamParts {
    let stream = pipeline.stream.as_ref().expect("a stream");
    StreamParts {
        name: pipeline.uuid.clone(),
        source,
        sinks,
        dead_letter,
        transform,
        config: runner_config(stream),
        shutdown_deadline: Duration::from_secs(20),
        cancel,
        pause: None,
        tap,
        time: stream.time.clone().map(crate::stream_time::Lateness::new),
        transaction,
    }
}

/// The stream's sinks and its dead-letter sink, each made by `sink` from its settings: one
/// transaction's sinks, for exactly-once delivery.
#[cfg(any(feature = "kafka", feature = "object-store"))]
#[allow(clippy::type_complexity)]
pub(crate) fn sinks_through<S: Sink + 'static>(
    service: &Arc<Service>,
    stream: &mage_service_core::manifest::Stream,
    sink: impl Fn(&Value) -> Result<S, ConnectorError>,
) -> Result<(Vec<(Arc<dyn Sink>, Option<String>)>, Option<Arc<dyn Sink>>), String> {
    let mut sinks = Vec::new();
    for connector in &stream.sinks {
        let made = sink(&settings(service, connector)).map_err(|e| e.message)?;
        sinks.push((Arc::new(made) as Arc<dyn Sink>, connector.after.clone()));
    }
    let dead_letter = match &stream.errors.dead_letter {
        Some(connector) => Some(Arc::new(
            sink(&settings(service, connector)).map_err(|e| e.message)?,
        ) as Arc<dyn Sink>),
        None => None,
    };
    Ok((sinks, dead_letter))
}
