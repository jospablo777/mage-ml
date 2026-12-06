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

/// A file or folder name from a stream id: its readable part, then 8 hex digits of its
/// hash, so ids that read the same (`a.b`, `a_b`) keep their states and files apart.
fn stream_name(id: &str) -> String {
    let hash = crate::audit::sha2_lite::sha256_hex(id.as_bytes());
    format!("{}-{}", slug(id), &hash[..8])
}

/// The readable part of a file or folder name.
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

/// A connector's config in a file of the run only its owner reads, removed when dropped:
/// on the command line (`--config_json`) its secrets showed in every process listing.
struct ConfigFile(std::path::PathBuf);

impl ConfigFile {
    fn write(path: std::path::PathBuf, config: &Value) -> Result<ConfigFile, String> {
        use std::io::Write;

        let _ = std::fs::remove_file(&path);
        let mut options = std::fs::OpenOptions::new();
        options.write(true).create_new(true);
        #[cfg(unix)]
        {
            use std::os::unix::fs::OpenOptionsExt;
            options.mode(0o600);
        }
        let file = ConfigFile(path);
        options
            .open(&file.0)
            .and_then(|mut handle| handle.write_all(config.to_string().as_bytes()))
            .map_err(|e| format!("writing {}: {e}", file.0.display()))?;
        Ok(file)
    }

    fn arg(&self) -> String {
        self.0.display().to_string()
    }
}

impl Drop for ConfigFile {
    fn drop(&mut self) {
        let _ = std::fs::remove_file(&self.0);
    }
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
            // The Python programs open files without an encoding: UTF-8 whatever the
            // service's locale (I-863), unless the environment says otherwise.
            if std::env::var_os("PYTHONUTF8").is_none() {
                command.env("PYTHONUTF8", "1");
            }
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
            // Bytes to the end of each line, decoded leniently: a line that is not UTF-8 (a
            // driver's message in Latin-1) ended `lines()`, whose closed pipe then failed the
            // connector at its next write.
            let mut reader = BufReader::new(reader);
            let mut line = Vec::new();
            loop {
                line.clear();
                match reader.read_until(b'\n', &mut line).await {
                    Ok(0) | Err(_) => break,
                    Ok(_) => {
                        let text = String::from_utf8_lossy(&line);
                        let _ = sender.send(text.trim_end_matches(['\n', '\r']).to_string());
                    }
                }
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

/// One transformer on a stream's lines, in place, in the Python worker.
#[allow(clippy::too_many_arguments)]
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

/// One stream of the run: source, then destination.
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
    let name = stream_name(id);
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

    let source_config = ConfigFile::write(
        run_dir.join(format!("{name}.source_config.json")),
        &settings(service, &integration.source),
    )?;
    let mut source = program(service, "source", &integration.source)?;
    source.args([
        "--config",
        &source_config.arg(),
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
    let destination_config = ConfigFile::write(
        run_dir.join(format!("{name}.destination_config.json")),
        &destination_settings,
    )?;
    let destination_args = |command: &mut Command| {
        command.args([
            "--config",
            &destination_config.arg(),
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
            &states.join(stream_name(id)),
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
        let name = stream_name("public-orders");
        assert!(name.starts_with("public-orders-") && name.len() == "public-orders-".len() + 8);
        // Ids that read the same keep their states apart.
        assert_ne!(stream_name("a.b"), stream_name("a_b"));
        assert_eq!(stream_name("a.b"), stream_name("a.b"));
    }

    #[test]
    fn configs_go_to_an_owner_only_file_that_is_removed() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("s.source_config.json");
        let config = json!({"password": "secret"});
        {
            let file = ConfigFile::write(path.clone(), &config).unwrap();
            assert_eq!(file.arg(), path.display().to_string());
            let read: Value =
                serde_json::from_str(&std::fs::read_to_string(&path).unwrap()).unwrap();
            assert_eq!(read, config);
            #[cfg(unix)]
            {
                use std::os::unix::fs::PermissionsExt;
                let mode = std::fs::metadata(&path).unwrap().permissions().mode();
                assert_eq!(mode & 0o777, 0o600);
            }
            // Written again over a file a failed run left behind.
            ConfigFile::write(path.clone(), &config)
                .map(std::mem::forget)
                .unwrap();
        }
        assert!(!path.exists());
    }

    #[tokio::test]
    async fn output_that_is_not_utf8_is_logged_and_the_command_ends() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("run.log");
        let log = crate::log::RunLog::create(&path, "r1").unwrap();
        let mut command = Command::new("sh");
        command.args([
            "-c",
            "printf 'caf\\351\\n'; for i in 1 2 3; do echo line $i; done",
        ]);
        let cancel = CancellationToken::new();
        run_command(command, None, &log, "s", "The test", &cancel)
            .await
            .unwrap();
        drop(log);
        let text = std::fs::read_to_string(&path).unwrap();
        assert!(
            text.contains("caf\u{fffd}") || text.contains("caf\\ufffd"),
            "{text}"
        );
        assert!(text.contains("line 3"), "{text}");
    }
}
