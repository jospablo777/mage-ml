//! Starts the manifest's streams: builds each one's source, sinks and transform session
//! from its settings and runs it until the service stops.
//!
//! Connector settings hold secrets as `$parts` environment references; they are filled in
//! here, in the engine, and never passed to block processes (see `environment`).
//!
//! By concern: `connectors` builds sources and sinks, `checks` tests their connections,
//! `parts` and `exactly_once` put together what a stream runs with, and `sessions` builds
//! its transform sessions.
#![allow(
    clippy::wildcard_imports,
    reason = "the parts modules' items, which depend on the features"
)]

use std::collections::BTreeSet;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use mage_connector_local::StdoutSink;
use mage_service_core::io_config;
use mage_service_core::manifest::{
    BatchPolicy, Block, Connector, ConnectorKind, Language, Manifest, Pipeline,
};
use mage_stream_core::{PoisonPolicy, RetryPolicy, RunnerConfig, SinkId, TrackerConfig};
use mage_stream_ports::{BatchLimits, ConnectorError, Sink, Source, TransformSession};
use serde_json::Value;
use tokio::task::JoinHandle;
use tokio_util::sync::CancellationToken;

use crate::log::{self, RunLog};
use crate::service::Service;
use crate::stream::{self, SharedStatus, StreamParts, StreamState, StreamStatus};
use crate::stream_python::{MessageShape, PythonStreamSession};

mod checks;
pub(crate) mod connectors;
mod exactly_once;
#[cfg(feature = "object-store")]
mod file_log;
mod parts;
mod sessions;

pub use checks::*;
pub use connectors::*;
use exactly_once::*;
use parts::*;
use sessions::*;

/// Starts every stream of the manifest; a stream that cannot start is reported as failed with
/// the reason, and the others run.
pub fn start(service: &Arc<Service>) -> Vec<JoinHandle<()>> {
    let mut handles = Vec::new();
    for pipeline in service
        .manifest
        .pipelines
        .iter()
        .filter(|p| p.stream.is_some())
    {
        let status: SharedStatus = Arc::new(Mutex::new(StreamStatus::default()));
        service
            .streams
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .insert(pipeline.uuid.clone(), status.clone());
        let log = match stream_log(service, &pipeline.uuid) {
            Ok(log) => log,
            Err(error) => {
                fail(
                    &status,
                    &pipeline.uuid,
                    &format!("cannot write its log: {error}"),
                );
                continue;
            }
        };
        match parts(service, pipeline, log) {
            Ok(mut parts) => {
                // A stream paused before the service stopped starts paused.
                let paused = service
                    .ledger
                    .settings(&pipeline.uuid, pipeline.max_concurrent_runs)
                    .is_ok_and(|s| s.paused);
                let (switch, receiver) = tokio::sync::watch::channel(paused);
                service
                    .stream_pause
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner)
                    .insert(pipeline.uuid.clone(), switch);
                parts.pause = Some(receiver);
                log::info(&format!("Stream {} starts.", pipeline.uuid));
                if let Ok(broadcast) = service.broadcast(&pipeline.uuid) {
                    handles.push(tokio::spawn(follow_broadcast(
                        pipeline.uuid.clone(),
                        broadcast,
                        service.stream_stop.clone(),
                    )));
                }
                handles.push(tokio::spawn(run_and_restart(
                    service.clone(),
                    pipeline.uuid.clone(),
                    parts,
                    status,
                )));
            }
            Err(reason) => fail(&status, &pipeline.uuid, &reason),
        }
    }
    handles
}

/// The log a stream writes, rotated by size.
fn stream_log(service: &Service, pipeline: &str) -> std::io::Result<RunLog> {
    let path = service
        .data_dir
        .join("streams")
        .join(crate::executor::sanitize(pipeline))
        .join("stream.log");
    let (max_bytes, keep) = crate::log::stream_log_limits();
    RunLog::rotating(&path, pipeline, max_bytes, keep)
}

/// A run that lasted this long made progress: the next lost transaction waits 1 s again.
const RESTART_RESET_AFTER: Duration = Duration::from_secs(60);

/// The longest wait before a restart: the database or broker may be back at any moment, and
/// one attempt to connect every 10 seconds costs neither side anything.
const RESTART_AT_MOST: Duration = Duration::from_secs(10);

/// What a stopped stream's error says while it waits to start again.
const RESTART_NOTE: &str = " (it starts again from its last commit";

/// Runs a stream until the service stops. An exactly-once stream whose transaction was lost
/// (a lost connection to its database or broker) starts again by itself from its last
/// commit, after 1 s, doubling up to 10 s while it keeps failing (I-946): the abort made
/// nothing past that commit visible, so nothing is lost or written twice, and a run without
/// an orchestrator (`mage start`, a dev run) carries on when the connection comes back. While
/// it waits the stream reads as failed, with the reason and when it starts again, so /healthz
/// still tells an orchestrator. Every other stop needs a person and stays stopped.
async fn run_and_restart(
    service: Arc<Service>,
    pipeline: String,
    mut parts: StreamParts,
    status: SharedStatus,
) {
    let stop = service.stream_stop.clone();
    let mut restarts = 0u32;
    loop {
        let started = std::time::Instant::now();
        let end = stream::run(parts, status.clone(), stop.clone()).await;
        if end != stream::RunEnd::TransactionLost || stop.is_cancelled() {
            return;
        }
        if started.elapsed() >= RESTART_RESET_AFTER {
            restarts = 0;
        }
        parts = loop {
            restarts += 1;
            let wait = crate::supervise::restart_wait(restarts).min(RESTART_AT_MOST);
            let reason = status
                .lock()
                .ok()
                .and_then(|s| s.last_error.clone())
                .unwrap_or_default();
            let note = format!(
                "{reason}{RESTART_NOTE} in {} s, restart {restarts})",
                wait.as_secs()
            );
            log::warn(&format!("Stream {pipeline}: {note}"));
            if let Ok(mut s) = status.lock() {
                s.set_error(note);
            }
            tokio::select! {
                () = stop.cancelled() => return,
                () = tokio::time::sleep(wait) => {}
            }
            match restart_parts(&service, &pipeline) {
                Ok(parts) => break parts,
                Err(reason) => {
                    log::error(&format!("Stream {pipeline} cannot start again: {reason}"));
                    if let Ok(mut s) = status.lock() {
                        s.set_error(format!("cannot start again: {reason}"));
                    }
                }
            }
        };
        if let Ok(mut s) = status.lock() {
            s.restarts += 1;
            // The note said when it starts again: it has.
            let reason = s
                .last_error
                .as_deref()
                .and_then(|note| note.split_once(RESTART_NOTE))
                .map(|(reason, _)| format!("{reason} (it started again, restart {restarts})"));
            if reason.is_some() {
                s.last_error = reason;
            }
        }
        log::info(&format!(
            "Stream {pipeline} starts again (restart {restarts})."
        ));
    }
}

/// A stream's parts built again for a restart, on the pause switch it had.
fn restart_parts(service: &Arc<Service>, uuid: &str) -> Result<StreamParts, String> {
    let pipeline = service
        .manifest
        .pipelines
        .iter()
        .find(|p| p.uuid == uuid)
        .ok_or_else(|| format!("{uuid} is not in the manifest"))?;
    let log = stream_log(service, uuid).map_err(|e| format!("cannot write its log: {e}"))?;
    let mut parts = parts(service, pipeline, log)?;
    parts.pause = service
        .stream_pause
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .get(uuid)
        .map(tokio::sync::watch::Sender::subscribe);
    Ok(parts)
}

/// Reads a stream's broadcast values again every second, so a value set through another
/// instance (on a shared state store) takes effect here; a value set through this one does
/// at once. A store that cannot be read is logged once, and the last values stay.
async fn follow_broadcast(
    pipeline: String,
    broadcast: Arc<crate::broadcast::Broadcast>,
    stop: tokio_util::sync::CancellationToken,
) {
    let mut failing = false;
    loop {
        tokio::select! {
            () = stop.cancelled() => return,
            () = tokio::time::sleep(std::time::Duration::from_secs(1)) => {}
        }
        let reading = broadcast.clone();
        match tokio::task::spawn_blocking(move || reading.refresh()).await {
            Ok(Ok(changed)) => {
                if failing {
                    log::info(&format!(
                        "Stream {pipeline}: its broadcast values read again."
                    ));
                    failing = false;
                }
                if let Some(snapshot) = changed {
                    log::info(&format!(
                        "Stream {pipeline}: broadcast values now {}.",
                        match snapshot.label() {
                            label if label.is_empty() => "none".to_string(),
                            label => label,
                        }
                    ));
                }
            }
            Ok(Err(error)) if !failing => {
                log::warn(&format!(
                    "Stream {pipeline}: cannot read its broadcast values, so it keeps the \
                     last ones: {error}"
                ));
                failing = true;
            }
            _ => {}
        }
    }
}

fn fail(status: &SharedStatus, pipeline: &str, reason: &str) {
    log::error(&format!("Stream {pipeline} cannot start: {reason}"));
    if let Ok(mut s) = status.lock() {
        s.state = StreamState::Failed;
        s.set_error(reason);
    }
}
#[cfg(test)]
mod tests {
    use super::*;

    fn connector(kind: ConnectorKind, config: &Value) -> Connector {
        Connector {
            name: "source".into(),
            kind,
            after: None,
            config: config.as_object().cloned().unwrap_or_default(),
        }
    }

    #[test]
    fn stream_blocks_split_into_sessions_by_language_worker_and_environment() {
        let block = |uuid: &str, language: &str, configuration: Value| -> Block {
            serde_json::from_value(serde_json::json!({
                "uuid": uuid, "type": "transformer", "language": language,
                "file": format!("{uuid}.x"), "sha256": "0", "configuration": configuration,
            }))
            .unwrap()
        };
        let order = vec![
            block("a", "r", serde_json::json!({})),
            block("b", "r", serde_json::json!({"r_environment": "default"})),
            block("c", "r", serde_json::json!({"r_environment": "models"})),
            block("d", "r", serde_json::json!({"r_environment": "models"})),
            block("e", "python", serde_json::json!({})),
        ];
        let uuids: Vec<Vec<String>> = regions(&order)
            .iter()
            .map(|r| r.iter().map(|b| b.uuid.clone()).collect())
            .collect();
        assert_eq!(uuids, vec![vec!["a", "b"], vec!["c", "d"], vec!["e"]]);
    }

    #[test]
    fn each_sink_keys_its_messages_by_its_own_name() {
        // Two sinks writing to one NATS stream after different blocks made the same message
        // ids, and JetStream dropped the second sink's messages (I-189).
        let (mut clean, mut alerts) = (
            connector(ConnectorKind::Stdout, &serde_json::json!({})),
            connector(ConnectorKind::Stdout, &serde_json::json!({})),
        );
        clean.name = "readings_clean".into();
        alerts.name = "readings_alerts".into();
        assert_eq!(own_scope("iot", &clean), "iot.readings_clean");
        assert_ne!(own_scope("iot", &clean), own_scope("iot", &alerts));
    }

    #[test]
    fn sinks_name_a_run_unless_positions_survive_a_restart() {
        // Positions numbered from 1 at each start made a sink overwrite the last run's
        // objects and drop new messages as duplicates (I-101).
        assert_eq!(sink_scope("orders", true), "orders");
        let (a, b) = (sink_scope("orders", false), sink_scope("orders", false));
        assert!(a.starts_with("orders~") && b.starts_with("orders~"));
        assert_ne!(a, b);
    }

    #[test]
    fn json_objects_keep_their_keys_sorted_whatever_the_features() {
        // A dependency that turns on serde_json's preserve_order changes every JSON object
        // of the engine, and only in builds with that dependency (bson 2 did, I-97).
        let value = serde_json::json!({"b": 1, "a": 2});
        assert_eq!(value.to_string(), r#"{"a":2,"b":1}"#);
    }

    #[test]
    fn a_source_without_serde_settings_hands_over_values() {
        // Indexing the settings map with a missing key panicked at start (I-89).
        let kafka = connector(ConnectorKind::Kafka, &serde_json::json!({"topic": "t"}));
        assert_eq!(source_shape(&kafka), MessageShape::Values);
        let raw = connector(
            ConnectorKind::Kafka,
            &serde_json::json!({"serde_config": {"serialization_method": "raw_value"}}),
        );
        assert_eq!(source_shape(&raw), MessageShape::RawBytes);
        let rabbit = connector(ConnectorKind::Rabbitmq, &serde_json::json!({}));
        assert_eq!(source_shape(&rabbit), MessageShape::RabbitmqPayload);
        let hubs = connector(
            ConnectorKind::Kafka,
            &serde_json::json!({"event_hubs_connection_string": {"$parts": ["x"]}}),
        );
        assert_eq!(source_shape(&hubs), MessageShape::EventHubsData);
        let sqs = connector(
            ConnectorKind::Sqs,
            &serde_json::json!({"serde_config": {"serialization_method": "RAW_VALUE"}}),
        );
        assert_eq!(source_shape(&sqs), MessageShape::RawText);
        let activemq = connector(ConnectorKind::Activemq, &serde_json::json!({}));
        assert_eq!(source_shape(&activemq), MessageShape::RawText);
    }

    #[cfg(feature = "kafka")]
    #[test]
    fn a_savepoint_is_refused_where_the_sink_keeps_the_positions() {
        assert!(without_savepoint(None, "Iceberg", "the table's properties say").is_ok());
        assert!(without_savepoint(Some("  "), "Iceberg", "the table's properties say").is_ok());
        let error = without_savepoint(
            Some("nightly"),
            "PostgreSQL",
            "mageml_stream_positions says",
        )
        .unwrap_err();
        assert_eq!(
            error,
            format!(
                "{} with exactly-once delivery into PostgreSQL: the partitions start where \
                 mageml_stream_positions says, so a savepoint's offsets would not apply; start \
                 without it.",
                crate::savepoints::START_FROM
            )
        );
    }
}
