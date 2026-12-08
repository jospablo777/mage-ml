//! Rust blocks: their inputs, the compiled program run, and the `io_config` they read.

use super::{
    Arc, BLOCK_MARKER, Block, BlockFailure, CancellationToken, Duration, Path, RunLog, Service,
    Stdio, Value, io_config, rust_input,
};

/// A Rust block's inputs for its job.json: the upstream outputs' files.
pub(crate) fn rust_inputs(
    block: &Block,
    inputs: &[Vec<Value>],
) -> Result<Vec<Value>, BlockFailure> {
    let mut items = Vec::with_capacity(inputs.len());
    for (position, records) in inputs.iter().enumerate() {
        items.push(rust_input(records).map_err(|reason| {
            BlockFailure::fatal(format!(
                "upstream {} of this Rust block {reason}",
                block.upstream.get(position).map_or("?", String::as_str)
            ))
        })?);
    }
    Ok(items)
}

/// Runs a Rust binary on its job directory and returns its exit status. Its output goes
/// to the run's log under `tag`; a chain of blocks prints a marker before each block, and
/// the lines after it go under that block.
#[allow(clippy::too_many_arguments)]
pub(crate) async fn run_rust_binary(
    service: &Service,
    binary: &Path,
    job_dir: &Path,
    env: Vec<(String, String)>,
    io_config_profile: Option<&Value>,
    log: &RunLog,
    tag: &str,
    timeout: Option<Duration>,
    cancel: &CancellationToken,
) -> Result<std::process::ExitStatus, BlockFailure> {
    let mut command = tokio::process::Command::new(binary);
    command
        .arg(job_dir)
        .current_dir(service.project_dir())
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .process_group(0)
        .kill_on_drop(true)
        // Only the block environment: the service's own credentials are not inherited.
        .env_clear()
        .envs(service.extra_env.iter().cloned())
        .envs(service.model_env.iter().cloned())
        .envs(env);
    if let Some(profile) = rendered_io_config(service, io_config_profile) {
        command.env("MAGE_IO_CONFIG", profile);
    }
    let mut child = command
        .spawn()
        .map_err(|e| BlockFailure::fatal(format!("could not start {}: {e}", binary.display())))?;
    let pid = child.id().unwrap_or(0);
    let current = Arc::new(std::sync::Mutex::new(tag.to_string()));
    let mut readers = Vec::new();
    for (stream, name) in [
        (
            child
                .stdout
                .take()
                .map(|s| Box::new(s) as Box<dyn tokio::io::AsyncRead + Unpin + Send>),
            "stdout",
        ),
        (
            child
                .stderr
                .take()
                .map(|s| Box::new(s) as Box<dyn tokio::io::AsyncRead + Unpin + Send>),
            "stderr",
        ),
    ] {
        if let Some(stream) = stream {
            let log = log.clone();
            let current = current.clone();
            readers.push(tokio::spawn(async move {
                use tokio::io::AsyncBufReadExt;
                let mut lines = tokio::io::BufReader::new(stream).lines();
                while let Ok(Some(line)) = lines.next_line().await {
                    if let Some(block) = line.strip_prefix(BLOCK_MARKER) {
                        *current
                            .lock()
                            .unwrap_or_else(std::sync::PoisonError::into_inner) = block.to_string();
                        continue;
                    }
                    let block = current
                        .lock()
                        .unwrap_or_else(std::sync::PoisonError::into_inner)
                        .clone();
                    log.write("info", Some(&block), Some(name), &line);
                }
            }));
        }
    }
    let waited = async {
        match timeout {
            Some(limit) => tokio::time::timeout(limit, child.wait())
                .await
                .map_err(|_| limit),
            None => Ok(child.wait().await),
        }
    };
    let status = tokio::select! {
        status = waited => status,
        () = cancel.cancelled() => {
            crate::python::kill_group(pid);
            return Err(BlockFailure::fatal("the run was cancelled"));
        }
    };
    let status = match status {
        Ok(Ok(status)) => status,
        Ok(Err(error)) => {
            return Err(BlockFailure::retryable(format!(
                "waiting for the block failed: {error}"
            )));
        }
        Err(limit) => {
            crate::python::kill_group(pid);
            return Err(BlockFailure::retryable(format!(
                "the block ran longer than {} seconds and was stopped",
                limit.as_secs()
            )));
        }
    };
    for reader in readers {
        let _ = reader.await;
    }
    Ok(status)
}

/// A block's connection profile with its variables filled in, as `MAGE_IO_CONFIG` holds it.
pub(crate) fn rendered_io_config(service: &Service, profile: Option<&Value>) -> Option<String> {
    let extra = &service.extra_env;
    let lookup = |name: &str| {
        extra
            .iter()
            .find(|(k, _)| k == name)
            .map(|(_, v)| v.clone())
            .or_else(|| std::env::var(name).ok())
    };
    profile.map(|profile| io_config::render(profile, &lookup).to_string())
}
