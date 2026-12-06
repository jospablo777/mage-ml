//! A data integration pipeline's run, as MageML runs one (`block/integration`): each
//! selected stream in turn, its source writing the stream's Singer lines into a file in the
//! run's directory and its destination writing them into the stream's table, then the next.
//!
//! The source and the destination run on the engine (`mage-service singer`, this program),
//! or, with `runtime: python`, as MageML's Python programs (the package file of
//! `mage_integrations.sources.<name>` run as a script), which the image then carries. Each
//! stream keeps the destination's state in the service's data folder; an INCREMENTAL or
//! LOG_BASED stream's next run reads from it (`update_source_state_from_destination_state`).
//! A FULL_TABLE stream's table is emptied first when the destination's config has
//! `truncate_before_full_table_sync`. Transformer blocks run between the two, each on the
//! stream's lines in the Python worker, as MageML's server runs them (the same code,
//! `mage_integrations.transformers.records`). A stream that fails fails the run; the streams
//! after it do not start.

use std::path::Path;
use std::sync::Arc;

use mage_service_core::io_config;
use mage_service_core::manifest::{
    Integration, IntegrationTransformer, Pipeline, SingerConnector, SingerRuntime,
};
use mage_service_core::protocol::{BlockStatus, RunStatus};
use serde_json::{Map, Value, json};
use tokio::io::{AsyncBufReadExt, BufReader};
use tokio::process::Command;
use tokio_util::sync::CancellationToken;

use crate::log::RunLog;
use crate::service::Service;

/// A file or folder name from a stream id.
fn slug(id: &str) -> String {
    id.chars()
        .map(|c| {
            if c.is_ascii_alphanumeric() || c == '-' || c == '_' {
                c
            } else {
                '_'
            }
        })
        .collect()
}

/// A connector's settings with their `$parts` references filled in from the service's
/// environment, as stream connectors' are.
fn settings(service: &Service, connector: &SingerConnector) -> Value {
    let extra = &service.extra_env;
    let lookup = |name: &str| {
        extra
            .iter()
            .find(|(k, _)| k == name)
            .map(|(_, v)| v.clone())
            .or_else(|| std::env::var(name).ok())
    };
    io_config::render(&Value::Object(connector.config.clone()), &lookup)
}

/// The program that runs a connector: the engine's, or its Python program.
fn program(service: &Service, role: &str, connector: &SingerConnector) -> Result<Command, String> {
    match connector.runtime {
        SingerRuntime::Engine => {
            let engine =
                std::env::current_exe().map_err(|e| format!("The engine's own program: {e}"))?;
            let mut command = Command::new(engine);
            command.args(["singer", role, &connector.name]);
            Ok(command)
        }
        SingerRuntime::Python => {
            let python = service
                .python
                .as_ref()
                .map(|pool| pool.executable().to_string())
                .unwrap_or_else(|| "python3".into());
            // The connector's package file run as a script, as MageML runs it (`python
            // <module file>`): `-m` cannot run a package without a __main__ module.
            let mut command = Command::new(python);
            command.args([
                "-c",
                "import importlib.util, runpy, sys; \
                 runpy.run_path(importlib.util.find_spec(sys.argv.pop(1)).origin, \
                 run_name='__main__')",
                &format!("mage_integrations.{role}s.{}", connector.name),
            ]);
            Ok(command)
        }
    }
}

/// Runs a command to its end: its lines to the run's log under the stream, cancelled with
/// the run. Its standard output goes to `stdout` when given.
async fn run_command(
    mut command: Command,
    stdout: Option<&Path>,
    log: &RunLog,
    stream: &str,
    what: &str,
    cancel: &CancellationToken,
) -> Result<(), String> {
    command.stdin(std::process::Stdio::null());
    command.stderr(std::process::Stdio::piped());
    match stdout {
        Some(path) => {
            let file = std::fs::File::create(path)
                .map_err(|e| format!("{what}: creating {}: {e}", path.display()))?;
            command.stdout(file);
        }
        None => {
            command.stdout(std::process::Stdio::piped());
        }
    }
    command.kill_on_drop(true);
    let mut child = command
        .spawn()
        .map_err(|e| format!("{what}: starting: {e}"))?;
    let mut readers = tokio::task::JoinSet::new();
    let lines: Vec<Box<dyn tokio::io::AsyncRead + Unpin + Send>> = [
        child.stdout.take().map(|s| Box::new(s) as Box<_>),
        child.stderr.take().map(|s| Box::new(s) as Box<_>),
    ]
    .into_iter()
    .flatten()
    .collect();
    let (sender, mut receiver) = tokio::sync::mpsc::unbounded_channel::<String>();
    for reader in lines {
        let sender = sender.clone();
        readers.spawn(async move {
            let mut lines = BufReader::new(reader).lines();
            while let Ok(Some(line)) = lines.next_line().await {
                let _ = sender.send(line);
            }
        });
    }
    drop(sender);
    let mut last = Vec::new();
    let status = loop {
        tokio::select! {
            line = receiver.recv() => match line {
                Some(line) => {
                    log.info(Some(stream), &line);
                    last.push(line);
                    if last.len() > 20 {
                        last.remove(0);
                    }
                }
                None => break child.wait().await,
            },
            _ = cancel.cancelled() => {
                let _ = child.kill().await;
                return Err(format!("{what}: stopped with the run."));
            }
        }
    };
    while readers.join_next().await.is_some() {}
    match status {
        Ok(status) if status.success() => Ok(()),
        Ok(status) => {
            // The connector's own error, as it logged it, ends the message.
            let said = last
                .iter()
                .rev()
                .find_map(|l| {
                    serde_json::from_str::<Value>(l).ok().and_then(|v| {
                        (v.get("level").and_then(Value::as_str) == Some("EXCEPTION"))
                            .then(|| v.get("message").and_then(Value::as_str).map(str::to_string))
                            .flatten()
                    })
                })
                .or_else(|| last.last().cloned())
                .unwrap_or_default();
            Err(format!("{what} exited with {status}: {said}"))
        }
        Err(e) => Err(format!("{what}: {e}")),
    }
}

/// One stream of the run: source, then destination.
#[allow(clippy::too_many_arguments)]
/// One transformer on a stream's lines, in place, in the Python worker.
async fn transform(
    service: &Service,
    pipeline_uuid: &str,
    transformer: &IntegrationTransformer,
    stream: &Value,
    id: &str,
    lines: &Path,
    run: (&Map<String, Value>, &RunLog),
    cancel: &CancellationToken,
) -> Result<(), String> {
    let (kwargs, log) = run;
    let pool = service.python.as_ref().ok_or_else(|| {
        format!(
            "Transformer {} needs the image's Python, which this service has not.",
            transformer.uuid
        )
    })?;
    log.info(
        Some(id),
        &format!(
            "Transforming stream {id} with {} ({} records per call).",
            transformer.uuid, transformer.per_call
        ),
    );
    let request = json!({
        "op": "integration_transform",
        "path": lines,
        "stream": id,
        "per_call": transformer.per_call,
        "catalog_properties": stream
            .get("schema")
            .and_then(|s| s.get("properties"))
            .cloned()
            .unwrap_or_else(|| json!({})),
        "block": {
            "uuid": transformer.uuid,
            "type": "transformer",
            "file": service.project_dir().join(&transformer.file),
            "configuration": transformer.configuration,
            "pipeline_uuid": pipeline_uuid,
            "sha256": transformer.sha256,
        },
        "kwargs": kwargs,
    });
    let reply = pool
        .run(request, log.clone(), &transformer.uuid, None, cancel)
        .await
        .map_err(|e| format!("Transformer {}: {e}", transformer.uuid))?;
    if reply.get("ok").and_then(Value::as_bool) != Some(true) {
        let error = reply.get("error");
        let message = error
            .and_then(|e| e.get("message"))
            .and_then(Value::as_str)
            .unwrap_or("it failed");
        if let Some(details) = error
            .and_then(|e| e.get("details"))
            .and_then(Value::as_str)
            .filter(|d| !d.is_empty())
        {
            log.error(Some(id), details);
        }
        return Err(format!("Transformer {}: {message}", transformer.uuid));
    }
    let count = |key: &str| reply.get(key).and_then(Value::as_u64).unwrap_or(0);
    log.info(
        Some(id),
        &format!(
            "Transformer {} read {} records and wrote {}.",
            transformer.uuid,
            count("records_read"),
            count("records_written")
        ),
    );
    Ok(())
}

#[allow(clippy::too_many_arguments)]
async fn run_stream(
    service: &Service,
    pipeline_uuid: &str,
    integration: &Integration,
    stream: &Value,
    id: &str,
    state_dir: &Path,
    run_dir: &Path,
    kwargs: &Map<String, Value>,
    log: &RunLog,
    cancel: &CancellationToken,
) -> Result<(), String> {
    std::fs::create_dir_all(state_dir)
        .map_err(|e| format!("creating {}: {e}", state_dir.display()))?;
    let name = slug(id);
    let destination_state = state_dir.join("destination_state.jsonl");
    let source_state = run_dir.join(format!("{name}.source_state.json"));
    let catalog = run_dir.join(format!("{name}.catalog.json"));
    let lines = run_dir.join(format!("{name}.jsonl"));
    let method = stream
        .get("replication_method")
        .and_then(Value::as_str)
        .unwrap_or("FULL_TABLE");
    // The destination's last state is where an incremental stream goes on from.
    let state = match method {
        "INCREMENTAL" | "LOG_BASED" => std::fs::read_to_string(&destination_state)
            .ok()
            .and_then(|text| {
                text.lines()
                    .rev()
                    .find(|l| !l.trim().is_empty())
                    .map(str::to_string)
            })
            .unwrap_or_else(|| json!({"bookmarks": {}}).to_string()),
        _ => json!({"bookmarks": {}}).to_string(),
    };
    std::fs::write(&source_state, state)
        .map_err(|e| format!("writing {}: {e}", source_state.display()))?;
    std::fs::write(&catalog, json!({"streams": [stream]}).to_string())
        .map_err(|e| format!("writing {}: {e}", catalog.display()))?;

    let source_config = settings(service, &integration.source).to_string();
    let mut source = program(service, "source", &integration.source)?;
    source.args([
        "--config_json",
        &source_config,
        "--catalog",
        &catalog.display().to_string(),
        "--state",
        &source_state.display().to_string(),
        "--selected_streams_json",
        &json!([id]).to_string(),
    ]);
    let engine_source = integration.source.runtime == SingerRuntime::Engine;
    if engine_source {
        // The engine writes the lines itself; its logs come on standard output.
        source.args(["--output_file_path", &lines.display().to_string()]);
        source.args(["--log_to_stdout", "1"]);
    }
    log.info(
        Some(id),
        &format!(
            "Reading stream {id} ({method}) from {} on the {}.",
            integration.source.name,
            runtime_name(integration.source.runtime)
        ),
    );
    run_command(
        source,
        (!engine_source).then_some(lines.as_path()),
        log,
        id,
        &format!("The {} source", integration.source.name),
        cancel,
    )
    .await?;

    for transformer in &integration.transformers {
        if cancel.is_cancelled() {
            return Err("The run was cancelled.".into());
        }
        transform(
            service,
            pipeline_uuid,
            transformer,
            stream,
            id,
            &lines,
            (kwargs, log),
            cancel,
        )
        .await?;
    }

    let mut destination_settings = settings(service, &integration.destination);
    if let (Some(table), Value::Object(map)) = (
        stream.get("destination_table").and_then(Value::as_str),
        &mut destination_settings,
    ) {
        map.insert("table".into(), Value::String(table.to_string()));
    }
    let truncate = method == "FULL_TABLE"
        && destination_settings
            .get("truncate_before_full_table_sync")
            .is_some_and(|v| v.as_bool().unwrap_or(false) || v.as_str() == Some("true"));
    let destination_config = destination_settings.to_string();
    let destination_args = |command: &mut Command| {
        command.args([
            "--config_json",
            &destination_config,
            "--state",
            &destination_state.display().to_string(),
            "--log_to_stdout",
            "1",
        ]);
    };
    if truncate {
        let mut command = program(service, "destination", &integration.destination)?;
        destination_args(&mut command);
        command.arg("--truncate_table");
        run_command(
            command,
            None,
            log,
            id,
            &format!("Emptying the {} table", integration.destination.name),
            cancel,
        )
        .await?;
    }
    let mut destination = program(service, "destination", &integration.destination)?;
    destination_args(&mut destination);
    destination.args(["--input_file_path", &lines.display().to_string()]);
    log.info(
        Some(id),
        &format!(
            "Writing stream {id} into {} on the {}.",
            integration.destination.name,
            runtime_name(integration.destination.runtime)
        ),
    );
    run_command(
        destination,
        None,
        log,
        id,
        &format!("The {} destination", integration.destination.name),
        cancel,
    )
    .await?;
    // The lines were the stream's copy for this run only.
    let _ = std::fs::remove_file(&lines);
    Ok(())
}

fn runtime_name(runtime: SingerRuntime) -> &'static str {
    match runtime {
        SingerRuntime::Engine => "engine",
        SingerRuntime::Python => "Python program",
    }
}

/// The run's streams, one after another.
#[allow(clippy::too_many_arguments)]
pub(crate) async fn run_streams(
    service: &Arc<Service>,
    pipeline: &Pipeline,
    integration: &Integration,
    run_id: &str,
    run_dir: &Path,
    kwargs: &Map<String, Value>,
    log: &RunLog,
    cancel: &CancellationToken,
) -> Result<(), (RunStatus, String)> {
    let states = service
        .data_dir
        .join("integration")
        .join(slug(&pipeline.uuid));
    for stream in &integration.streams {
        let Some(id) = Integration::stream_id(stream) else {
            continue;
        };
        if cancel.is_cancelled() {
            return Err((RunStatus::Cancelled, "The run was cancelled.".into()));
        }
        let _ = service.ledger.start_block(run_id, id, 1);
        let result = run_stream(
            service,
            &pipeline.uuid,
            integration,
            stream,
            id,
            &states.join(slug(id)),
            run_dir,
            kwargs,
            log,
            cancel,
        )
        .await;
        match result {
            Ok(()) => {
                let _ = service
                    .ledger
                    .finish_block(run_id, id, BlockStatus::Completed, None, &[]);
                log.info(Some(id), &format!("Stream {id} copied."));
            }
            Err(message) => {
                let status = if cancel.is_cancelled() {
                    BlockStatus::Cancelled
                } else {
                    BlockStatus::Failed
                };
                let _ = service
                    .ledger
                    .finish_block(run_id, id, status, Some(&message), &[]);
                log.error(Some(id), &message);
                return Err((
                    if cancel.is_cancelled() {
                        RunStatus::Cancelled
                    } else {
                        RunStatus::Failed
                    },
                    format!("Stream {id}: {message}"),
                ));
            }
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn stream_names_are_safe_file_names() {
        assert_eq!(slug("public-orders"), "public-orders");
        assert_eq!(slug("db.sch/ema orders"), "db_sch_ema_orders");
    }
}
