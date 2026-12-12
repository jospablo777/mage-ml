//! Serving: the service started with its stores and loops, its token, signals and the health
//! check.

use super::{
    Arc, Common, Config, Duration, ExitCode, Ledger, Path, PythonConfig, PythonPool, ServeArgs,
    Service, SocketAddr, Switch, TriggerKind, Value, alerts, api, data_dir, environment, ledger,
    ledger_location, lineage, listen_port, load_manifest, load_secrets, log, scheduler, service,
    streams, traces,
};
use std::collections::BTreeMap;

/// When the Python worker starts: before the service accepts runs (serve, so a broken
/// Python fails at start-up), or alongside a one-shot run of a pipeline that needs it.
pub(crate) enum WarmPython {
    Now,
    WithRunOf(String),
}

pub(crate) async fn start_service(
    common: &Common,
    schedules_enabled: bool,
    retention_days: u32,
    warm: WarmPython,
) -> Result<Arc<Service>, String> {
    let manifest = load_manifest(common)?;
    let secrets = load_secrets(&manifest);
    if !secrets.problems.is_empty() {
        return Err(format!(
            "Secrets could not be read:\n  - {}",
            secrets.problems.join("\n  - ")
        ));
    }
    log::set_redactions(secrets.redacted_values());
    traces::init(&manifest.service.name, traces::Protocol::Http);
    lineage::init(&manifest.service.name);
    report_missing_variables(&manifest, &secrets)?;
    let extra_env = block_environment(&manifest, &secrets);
    let data = data_dir(common);
    // The LLM gateway of a project with llm.yaml, served here: blocks call it with these.
    let llm_env = crate::llm::start_bundled(&common.dir, &data).await?;
    let model_env = model_environment(common, &manifest, &data, llm_env);
    service::ensure_dir(&data.join("runs"))
        .map_err(|e| format!("Could not create {}: {e}", data.display()))?;
    let ledger = open_ledger(common, &manifest)?;
    let python = python_config(common, &manifest, &data, &model_env, &extra_env)?;
    // Each Python worker of the manifest is a pool of its own interpreter (its virtual
    // environment in the image), started when one of its blocks first runs.
    let python_workers = match &python {
        Some(config) => python_worker_pools(common, &manifest, config),
        None => BTreeMap::default(),
    };
    let python = python.map(PythonPool::new);
    let audit_shipper =
        crate::audit_ship::open(data.join("audit"), &manifest.service.name, &hostname())?
            .map(Arc::new);
    let service = Service::new(
        manifest,
        Config {
            state_store: crate::state_files::open_store()?,
            audit_shipper,
            model_env,
            service_dir: common.dir.clone(),
            data_dir: data,
            schedules_enabled,
            max_total_runs: common.max_runs,
            retention_days,
            environment: common.environment.clone(),
            extra_env,
        },
        ledger,
        python.clone(),
        python_workers,
    );
    if let Some(python) = python {
        warm_python(&service, &python, warm).await?;
    }
    Ok(service)
}

/// Says which variables the blocks need and are not set: an error with
/// `MAGE_SERVICE_STRICT_ENV=on`, a warning otherwise.
fn report_missing_variables(
    manifest: &mage_service_core::manifest::Manifest,
    secrets: &crate::secrets::Secrets,
) -> Result<(), String> {
    let (missing_required, missing_optional) = secrets.missing(manifest);
    if !missing_required.is_empty() {
        let message = format!(
            "Environment variables the blocks need are not set: {}. Set them with -e, an \
             env file, NAME_FILE or MAGE_SERVICE_SECRETS_DIR (see `mage-service env`).",
            missing_required.join(", ")
        );
        if std::env::var("MAGE_SERVICE_STRICT_ENV").is_ok_and(|v| v == "on") {
            return Err(message);
        }
        log::warn(&message);
    }
    if !missing_optional.is_empty() {
        log::info(&format!(
            "Not set, read with a default: {}.",
            missing_optional.join(", ")
        ));
    }
    Ok(())
}

/// Block processes start from an empty environment: the service's variables without its
/// own credentials, then the values read from secret files.
fn block_environment(
    manifest: &mage_service_core::manifest::Manifest,
    secrets: &crate::secrets::Secrets,
) -> Vec<(String, String)> {
    let declared: std::collections::BTreeSet<String> = manifest
        .environment
        .iter()
        .map(|v| v.name.clone())
        .collect();
    // Variables only stream connectors read stay with the service (ADR-0033).
    let connector_only = streams::connector_variables(manifest);
    environment::block_environment(
        std::env::vars(),
        &declared,
        &environment::pass_list(),
        environment::Mode::from_env(),
    )
    .into_iter()
    .filter(|(name, _)| !connector_only.contains(name))
    .filter(|(name, _)| !secrets.additions.contains_key(name))
    .chain(
        secrets
            .additions
            .iter()
            .map(|(k, v)| (k.clone(), v.clone())),
    )
    .collect()
}

/// What blocks need to score with the embedded models and record their decisions
/// (models.predict in Python, `mage::models` in Rust). Blocks inherit no `MAGE_SERVICE_`
/// variable, so the audit key goes on here: without it, hashed audit columns were plain
/// SHA-256 though `MAGE_SERVICE_AUDIT_KEY` was set.
fn model_environment(
    common: &Common,
    manifest: &mage_service_core::manifest::Manifest,
    data: &Path,
    llm_env: Vec<(String, String)>,
) -> Vec<(String, String)> {
    [
        (
            "MAGE_SERVICE_AUDIT_DIR",
            data.join("audit").display().to_string(),
        ),
        ("MAGE_SERVICE_NAME", manifest.service.name.clone()),
        (
            "MAGE_SERVICE_SOURCE_SHA256",
            manifest.service.source_sha256.clone(),
        ),
        (
            "MAGE_SERVICE_MODELS_DIR",
            common.dir.join("models").display().to_string(),
        ),
    ]
    .into_iter()
    .map(|(name, value)| (name.to_string(), value))
    .chain(
        std::env::var("MAGE_SERVICE_AUDIT_KEY")
            .ok()
            .filter(|key| !key.is_empty())
            .map(|key| ("MAGE_SERVICE_AUDIT_KEY".to_string(), key)),
    )
    .chain(llm_env)
    .collect()
}

/// The run history, with the runs a stopped service left running marked failed.
fn open_ledger(
    common: &Common,
    manifest: &mage_service_core::manifest::Manifest,
) -> Result<Ledger, String> {
    let location = ledger_location(common, &manifest.service.name)?;
    let ledger = Ledger::open_at(&location, common.ledger_migrate == Switch::On)
        .map_err(|e| e.to_string())?;
    log::info(&format!(
        "Run history: {}, instance {}.",
        match &location {
            ledger::Location::Sqlite(path) => path.display().to_string(),
            ledger::Location::Postgres { schema, .. } => format!("PostgreSQL schema {schema}"),
        },
        ledger.instance()
    ));
    let recovered = ledger.recover_interrupted().map_err(|e| e.to_string())?;
    if !recovered.is_empty() {
        log::warn(&format!(
            "{} run(s) were running when the service stopped; they are marked failed: {}",
            recovered.len(),
            recovered.join(", ")
        ));
    }
    Ok(ledger)
}

/// The Python worker's settings, when a pipeline needs Python. A stream's SQL blocks run in
/// the engine; other SQL blocks in the Python worker.
fn python_config(
    common: &Common,
    manifest: &mage_service_core::manifest::Manifest,
    data: &Path,
    model_env: &[(String, String)],
    extra_env: &[(String, String)],
) -> Result<Option<PythonConfig>, String> {
    let needs_python = manifest
        .pipelines
        .iter()
        .any(mage_service_core::manifest::Pipeline::needs_python);
    if !needs_python {
        return Ok(None);
    }
    let worker = common.worker.clone().unwrap_or_else(|| {
        common
            .dir
            .join("python/mage_ai/pipeline_services/runtime/worker.py")
    });
    if !worker.is_file() {
        return Err(format!(
            "The Python block worker {} is missing; set --worker or MAGE_SERVICE_WORKER.",
            worker.display()
        ));
    }
    let cpus = std::thread::available_parallelism().map_or(2, std::num::NonZero::get);
    Ok(Some(PythonConfig {
        executable: common.python.clone(),
        worker_script: worker,
        project_dir: common.dir.join(&manifest.service.project),
        max_workers: common.python_workers.unwrap_or(cpus.min(8)),
        max_blocks_per_worker: common.python_max_blocks.max(1),
        max_rss_bytes: common.python_max_rss_mb.saturating_mul(1_048_576),
        env: [
            ("MAGE_SERVICE".to_string(), "1".to_string()),
            ("MLFLOW_DISABLE_AGENT_HINT".to_string(), "1".to_string()),
            // Challengers' shadow records (models.predict), compared at /v1/models.
            (
                "MAGE_SERVICE_SHADOW_DIR".to_string(),
                data.join("shadow").display().to_string(),
            ),
            // Rollout shares the engine sets (rollout.rs), read by models.predict.
            (
                "MAGE_SERVICE_ROLLOUT_DIR".to_string(),
                data.join("rollouts").display().to_string(),
            ),
            // R blocks run in an R session kept between runs (runtime.run_r_job).
            (
                "MAGE_R_RESIDENT".to_string(),
                if std::env::var("MAGE_SERVICE_R_RESIDENT").is_ok_and(|v| v == "off") {
                    "0"
                } else {
                    "1"
                }
                .to_string(),
            ),
        ]
        .into_iter()
        .chain(model_env.iter().cloned())
        .chain(extra_env.iter().cloned())
        .collect(),
    }))
}

/// A pool for each named Python worker of the manifest, with its own interpreter.
fn python_worker_pools(
    common: &Common,
    manifest: &mage_service_core::manifest::Manifest,
    config: &PythonConfig,
) -> BTreeMap<String, Arc<PythonPool>> {
    manifest
        .python_workers
        .iter()
        .map(|(alias, executable)| {
            let executable = if std::path::Path::new(executable).is_absolute() {
                executable.clone()
            } else {
                common.dir.join(executable).display().to_string()
            };
            let pool = PythonPool::new(PythonConfig {
                executable,
                ..config.clone()
            });
            (alias.clone(), pool)
        })
        .collect()
}

/// Starts the Python worker now (serve: a broken Python fails at start-up), or alongside a
/// one-shot run of a pipeline that needs it.
async fn warm_python(
    service: &Service,
    python: &Arc<PythonPool>,
    warm: WarmPython,
) -> Result<(), String> {
    match warm {
        WarmPython::Now => python
            .warm()
            .await
            .map_err(|error| format!("Python blocks cannot run: {error}")),
        WarmPython::WithRunOf(pipeline) => {
            let needs_python = service
                .manifest
                .pipeline(&pipeline)
                .is_some_and(mage_service_core::manifest::Pipeline::needs_python);
            if needs_python {
                python.warm_in_background().await;
            }
            Ok(())
        }
    }
}

pub(crate) async fn serve(common: Common, args: ServeArgs) -> Result<ExitCode, String> {
    let terminate = terminate_signal();
    let schedules_enabled = args.schedules == Switch::On;
    let service = start_service(
        &common,
        schedules_enabled,
        args.retention_days,
        WarmPython::Now,
    )
    .await?;
    let from_files = load_secrets(&service.manifest);
    let token_value = args
        .token
        .filter(|t| !t.trim().is_empty())
        .or_else(|| from_files.get("MAGE_SERVICE_TOKEN").map(str::to_string));
    let read_token_value = args
        .read_token
        .filter(|t| !t.trim().is_empty())
        .or_else(|| {
            from_files
                .get("MAGE_SERVICE_READ_TOKEN")
                .map(str::to_string)
        });
    let ingest_token_value = args
        .ingest_token
        .filter(|t| !t.trim().is_empty())
        .or_else(|| {
            from_files
                .get("MAGE_SERVICE_INGEST_TOKEN")
                .map(str::to_string)
        });
    let token = match (args.auth, token_value) {
        (Switch::Off, _) => {
            log::warn(
                "Authentication is off (MAGE_SERVICE_AUTH=off): anyone who reaches the port can run pipelines.",
            );
            None
        }
        (Switch::On, Some(token)) => Some(token),
        (Switch::On, None) => Some(generated_token(&args.host, &service.data_dir)?),
    };
    let state = api::AppState {
        service: service.clone(),
        auth: api::Auth {
            token,
            read_token: read_token_value,
            ingest_token: ingest_token_value,
        },
    };
    let port = listen_port(args.port);
    let address: SocketAddr = format!("{}:{}", args.host, port)
        .parse()
        .map_err(|e| format!("Invalid address {}:{}: {e}", args.host, port))?;
    let listener = tokio::net::TcpListener::bind(address)
        .await
        .map_err(|e| format!("Could not listen on {address}: {e}"))?;
    // The bound address: port 0 picks a free port.
    let address = listener.local_addr().unwrap_or(address);

    let manifest = &service.manifest;
    log::info(&format!(
        "{} serves {} pipeline(s) on http://{address} ({})",
        manifest.service.name,
        manifest.pipelines.len(),
        manifest
            .pipelines
            .iter()
            .map(|p| p.uuid.as_str())
            .collect::<Vec<_>>()
            .join(", ")
    ));
    let active_triggers = manifest
        .pipelines
        .iter()
        .flat_map(|p| p.triggers.iter())
        .filter(|t| t.kind == TriggerKind::Time && t.active)
        .count();
    if active_triggers > 0 && !schedules_enabled {
        log::warn(&format!(
            "Schedules are off: {active_triggers} active time trigger(s) will not run. Set \
             MAGE_SERVICE_SCHEDULES=on when this service, and not Mage, should run them."
        ));
    }

    let dispatching = service.clone();
    let dispatcher =
        crate::supervise::keep_running("dispatcher", move || dispatching.clone().dispatch());
    let streams = streams::start(&service);
    alerts::watch(service.clone());
    if schedules_enabled {
        let owner = format!("{}-{}", hostname(), std::process::id());
        let scheduling = service.clone();
        crate::supervise::keep_running("scheduler", move || {
            scheduler::run(scheduling.clone(), owner.clone())
        });
    }
    let pruner = service.clone();
    crate::supervise::keep_running("pruner", move || {
        let pruner = pruner.clone();
        async move {
            loop {
                pruner.prune();
                tokio::time::sleep(Duration::from_secs(3600)).await;
            }
        }
    });
    if let Some(shipper) = service.audit_shipper.clone() {
        crate::supervise::keep_running("audit shipper", move || audit_ship_loop(shipper.clone()));
    }
    if service.manifest.models.iter().any(|m| m.rollout.is_some()) {
        let rolling = service.clone();
        crate::supervise::keep_running("rollout controller", move || rollout_loop(rolling.clone()));
    }

    let shutdown_service = service.clone();
    let deadline = Duration::from_secs(args.shutdown_seconds);
    let stopping = Arc::new(tokio::sync::Notify::new());
    let signalled = stopping.clone();
    let failed = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let failing = failed.clone();
    let watched = service.clone();
    // Not axum::serve: it set no header timeout (http_serve.rs).
    let server = crate::http_serve::serve(
        listener,
        api::router(state),
        crate::http_serve::header_timeout(),
        async move {
            tokio::select! {
                stop = shutdown_signal(terminate) => {
                    // The parent's end has its own line (parent_gone).
                    if stop != Stop::ParentGone {
                        log::info(&format!("Asked to stop by {stop}."));
                    }
                }
                (pipeline, error) = stream_stopped(watched) => {
                    log::error(&format!(
                        "Stopping: stream {pipeline} stopped ({error}), and \
                         MAGE_SERVICE_EXIT_ON_STREAM_FAILURE asks the service to stop with it."
                    ));
                    failing.store(true, std::sync::atomic::Ordering::SeqCst);
                }
            }
            signalled.notify_one();
            log::info("Stopping: no new runs are accepted.");
            // Streams stop reading and finish the batches in flight.
            shutdown_service.stream_stop.cancel();
            shutdown_service.shutdown(deadline).await;
        },
    );
    // Open connections hold a graceful shutdown; past the deadline the service stops anyway.
    let bounded = async {
        stopping.notified().await;
        tokio::time::sleep(deadline + Duration::from_secs(30)).await;
    };
    tokio::select! {
        result = server => {
            result.map_err(|e| format!("The server failed: {e}"))?;
        }
        () = bounded => log::warn("Stopping with connections still open, past the deadline."),
    }
    let _ = tokio::time::timeout(Duration::from_secs(15), dispatcher).await;
    for stream in streams {
        let _ = tokio::time::timeout(Duration::from_secs(25), stream).await;
    }
    // The records of the last seconds, before the instance and its disk go.
    if let Some(shipper) = service.audit_shipper.clone() {
        let last = tokio::task::spawn_blocking(move || shipper.ship());
        match tokio::time::timeout(Duration::from_secs(20), last).await {
            Ok(Ok(shipped)) => report_audit_shipped(&shipped, &mut false),
            _ => log::warn("The last audit records were not copied to the audit store in 20 s."),
        }
    }
    // A restart recovers what this instance left without waiting for its lease to expire.
    let _ = service.ledger.release();
    traces::flush(Duration::from_secs(5));
    lineage::flush(Duration::from_secs(5));
    log::info("Stopped.");
    // A connector call stuck in a blocking thread would keep the runtime, and so the process,
    // alive after its shutdown: everything that must finish has finished or timed out.
    std::process::exit(i32::from(failed.load(std::sync::atomic::Ordering::SeqCst)))
}

/// The streams that stopped on an error, with it.
pub(crate) fn stopped_streams(service: &Service) -> Vec<(String, String)> {
    service
        .streams
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .iter()
        .filter_map(|(name, status)| {
            let status = status.lock().ok()?;
            (status.state == crate::stream::StreamState::Failed).then(|| {
                (
                    name.clone(),
                    status
                        .last_error
                        .clone()
                        .unwrap_or_else(|| "see its log".into()),
                )
            })
        })
        .collect()
}

/// Resolves when a stream has stopped on an error, when `MAGE_SERVICE_EXIT_ON_STREAM_FAILURE`
/// is on: a service MageML started for a triggered run stops with it, so the run fails with
/// the stream's error (and its retries apply) instead of showing as running while nothing
/// moves (I-789).
async fn stream_stopped(service: Arc<Service>) -> (String, String) {
    let on = std::env::var("MAGE_SERVICE_EXIT_ON_STREAM_FAILURE")
        .is_ok_and(|v| matches!(v.trim().to_ascii_lowercase().as_str(), "on" | "1" | "true"));
    if !on {
        return std::future::pending().await;
    }
    loop {
        if let Some(stopped) = stopped_streams(&service).into_iter().next() {
            return stopped;
        }
        tokio::time::sleep(Duration::from_millis(500)).await;
    }
}

/// Without a configured token, a service that only listens on loopback makes one and keeps
/// it in a file only its user can read. The token used to be printed in the log, where
/// anyone with access to the logs could take it; a service other hosts can reach must be
/// given a token.
pub(crate) fn generated_token(host: &str, data_dir: &Path) -> Result<String, String> {
    if !is_loopback(host) {
        return Err(format!(
            "No MAGE_SERVICE_TOKEN is set and the service listens on {host}, which other hosts \
             can reach. Set MAGE_SERVICE_TOKEN (or MAGE_SERVICE_TOKEN_FILE), or \
             MAGE_SERVICE_AUTH=off for a service no one else can reach."
        ));
    }
    let token = format!(
        "{}{}",
        uuid::Uuid::new_v4().simple(),
        uuid::Uuid::new_v4().simple()
    );
    let path = data_dir.join(TOKEN_FILE);
    write_private(&path, &token).map_err(|e| {
        format!(
            "Could not write the service token to {}: {e}",
            path.display()
        )
    })?;
    log::info(&format!(
        "No MAGE_SERVICE_TOKEN is set; this run of the service made a token, in {}",
        path.display()
    ));
    Ok(token)
}

pub const TOKEN_FILE: &str = "service-token";

pub(crate) fn is_loopback(host: &str) -> bool {
    host == "localhost"
        || host
            .trim_matches(|c| c == '[' || c == ']')
            .parse::<std::net::IpAddr>()
            .is_ok_and(|ip| ip.is_loopback())
}

pub(crate) fn write_private(path: &Path, text: &str) -> std::io::Result<()> {
    use std::io::Write as _;
    use std::os::unix::fs::OpenOptionsExt as _;
    let mut file = std::fs::OpenOptions::new()
        .write(true)
        .create(true)
        .truncate(true)
        .mode(0o600)
        .open(path)?;
    // An existing file keeps its mode; make it private before writing.
    std::fs::set_permissions(path, std::os::unix::fs::PermissionsExt::from_mode(0o600))?;
    file.write_all(text.as_bytes())
}

/// SIGTERM, caught from the moment this is called: tokio installs the handler then, not
/// when the stream is first polled. The server's shutdown future runs in a task axum spawns,
/// so a handler made there was missing until that task ran, and a SIGTERM in between ended
/// the service with -15 instead of a graceful stop (I-618).
pub(crate) fn terminate_signal() -> Option<tokio::signal::unix::Signal> {
    use tokio::signal::unix::{SignalKind, signal};
    signal(SignalKind::terminate()).ok()
}

/// What asked the service to stop.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Stop {
    Terminate,
    Interrupt,
    ParentGone,
}

impl std::fmt::Display for Stop {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self {
            Self::Terminate => "SIGTERM",
            Self::Interrupt => "Ctrl+C (SIGINT)",
            Self::ParentGone => "the end of the process that started it",
        })
    }
}

/// Resolves when a stop is asked for, saying which. A SIGTERM stream that closes and a
/// Ctrl+C handler that cannot be installed leave their arm pending: both ended the service
/// at once with nothing in the log but "Stopping".
pub(crate) async fn shutdown_signal(terminate: Option<tokio::signal::unix::Signal>) -> Stop {
    let terminated = async move {
        if let Some(mut terminate) = terminate
            && terminate.recv().await.is_some()
        {
            return;
        }
        std::future::pending::<()>().await;
    };
    let interrupted = async {
        if let Err(error) = tokio::signal::ctrl_c().await {
            log::warn(&format!("Ctrl+C cannot stop this service: {error}."));
            std::future::pending::<()>().await;
        }
    };
    tokio::select! {
        () = terminated => Stop::Terminate,
        () = interrupted => Stop::Interrupt,
        () = parent_gone() => Stop::ParentGone,
    }
}

/// The process that started the service, when it asks to be followed
/// (`MAGE_SERVICE_PARENT_PID`, its pid): resolves once the service's parent is another process
/// (the starter died and the service was given to init), so a service a killed run started
/// stops as on SIGTERM instead of running on alone. The parent is compared, not probed by
/// pid, as a pid is reused.
async fn parent_gone() {
    let expected = std::env::var("MAGE_SERVICE_PARENT_PID")
        .ok()
        .and_then(|value| value.trim().parse::<libc::pid_t>().ok());
    let Some(expected) = expected else {
        return std::future::pending().await;
    };
    loop {
        // SAFETY: getppid has no preconditions and cannot fail.
        if unsafe { libc::getppid() } != expected {
            log::info("Stopping: the process that started the service has ended.");
            return;
        }
        tokio::time::sleep(Duration::from_millis(500)).await;
    }
}

pub(crate) fn health(port: u16) -> ExitCode {
    use std::io::{Read, Write};
    let address = SocketAddr::from(([127, 0, 0, 1], port));
    let Ok(mut stream) = std::net::TcpStream::connect_timeout(&address, Duration::from_secs(3))
    else {
        eprintln!("No service answers on port {port}.");
        return ExitCode::FAILURE;
    };
    let _ = stream.set_read_timeout(Some(Duration::from_secs(3)));
    let request =
        format!("GET /healthz HTTP/1.1\r\nHost: 127.0.0.1:{port}\r\nConnection: close\r\n\r\n");
    if stream.write_all(request.as_bytes()).is_err() {
        return ExitCode::FAILURE;
    }
    let mut response = String::new();
    let _ = stream.read_to_string(&mut response);
    if response.starts_with("HTTP/1.1 200") {
        ExitCode::SUCCESS
    } else {
        eprintln!("{}", response.lines().next().unwrap_or("No response."));
        ExitCode::FAILURE
    }
}

/// `mage-service rollout`: the local service's rollouts, or an action on one.
pub(crate) fn rollout_command(
    common: &Common,
    action: &str,
    model: Option<&str>,
    port: u16,
    token: Option<String>,
    json: bool,
) -> ExitCode {
    let token = token.or_else(|| {
        std::fs::read_to_string(crate::commands::data_dir(common).join(TOKEN_FILE))
            .ok()
            .map(|t| t.trim().to_string())
    });
    let agent: ureq::Agent = ureq::Agent::config_builder()
        .timeout_global(Some(Duration::from_secs(30)))
        .http_status_as_error(false)
        .build()
        .into();
    let base = format!("http://127.0.0.1:{port}/v1/rollouts");
    let actor = std::env::var("USER").unwrap_or_else(|_| "mage-service rollout".into());
    let response = match (action, model) {
        ("status", _) => {
            let mut request = agent.get(&base);
            if let Some(token) = &token {
                request = request.header("Authorization", &format!("Bearer {token}"));
            }
            request.call()
        }
        (_, Some(model)) => {
            let mut request = agent
                .post(&format!("{base}/{model}/{action}"))
                .header("X-Mage-Actor", &actor);
            if let Some(token) = &token {
                request = request.header("Authorization", &format!("Bearer {token}"));
            }
            request.send_empty()
        }
        (_, None) => {
            eprintln!("{action} needs a model: mage-service rollout {action} <model>.");
            return ExitCode::from(2);
        }
    };
    let mut response = match response {
        Ok(response) => response,
        Err(error) => {
            eprintln!("No service answers on port {port}: {error}");
            return ExitCode::FAILURE;
        }
    };
    let status = response.status();
    let body: Value = response.body_mut().read_json().unwrap_or(Value::Null);
    if !status.is_success() {
        eprintln!(
            "{}",
            body["error"]
                .as_str()
                .map_or_else(|| status.to_string(), str::to_string)
        );
        return ExitCode::FAILURE;
    }
    if json {
        println!(
            "{}",
            serde_json::to_string_pretty(&body).unwrap_or_default()
        );
        return ExitCode::SUCCESS;
    }
    let states: Vec<Value> = if action == "status" {
        body["rollouts"]
            .as_array()
            .cloned()
            .unwrap_or_default()
            .into_iter()
            .filter(|r| model.is_none_or(|m| r["model"] == m))
            .collect()
    } else {
        vec![serde_json::json!({ "model": model, "state": body["state"] })]
    };
    if states.is_empty() {
        println!(
            "No rollout{}.",
            model.map(|m| format!(" of model {m}")).unwrap_or_default()
        );
    }
    for rollout in states {
        let state = &rollout["state"];
        let share = state["share"].as_f64().unwrap_or(0.0) * 100.0;
        print!(
            "{} -> {}: {}, {share:.0} % of keyed rows, step {}",
            rollout["model"].as_str().unwrap_or("?"),
            state["challenger"].as_str().unwrap_or("?"),
            state["status"].as_str().unwrap_or("not started"),
            state["step"].as_u64().map_or(1, |s| s + 1),
        );
        if let Some(reason) = state["reason"].as_str() {
            print!(" ({reason})");
        }
        println!();
        let step = &rollout["step"];
        if step.is_object() {
            println!(
                "  this step: {} rows served, {} fell back, error rate {}, p95 ms per row {} \
                 against {}",
                step["served_rows"],
                step["fallback_rows"],
                step["error_rate"]
                    .as_f64()
                    .map_or_else(|| "none yet".into(), |r| format!("{:.2} %", r * 100.0)),
                step["challenger_ms_p95"],
                step["champion_ms_p95"],
            );
        }
    }
    ExitCode::SUCCESS
}

/// Moves the models' rollouts on every `MAGE_SERVICE_ROLLOUT_TICK_SECONDS` (rollout.rs). With
/// a PostgreSQL run history the replicas share them, and the holder of a lease decides.
pub(crate) async fn rollout_loop(service: Arc<Service>) {
    let every = crate::rollout::interval();
    // Another replica takes over after three missed ticks, and not sooner than 30 seconds.
    let lease_seconds = mage_num::f64_to_i64((every.as_secs_f64() * 3.0).ceil().max(30.0));
    let mut deciding = false;
    loop {
        let (data, models) = (service.data_dir.clone(), service.manifest.models.clone());
        let ledger = service.ledger.clone();
        let ticks = tokio::task::spawn_blocking(move || {
            if !ledger.is_shared() {
                return (
                    crate::rollout::tick(&data, &models, chrono::Utc::now()),
                    None,
                );
            }
            let owner = ledger.instance().to_string();
            let lease = ledger.acquire_lease(crate::rollout::LEASE, &owner, lease_seconds);
            let controller = matches!(lease, Ok(true));
            let ticks = crate::rollout::tick_shared(
                &ledger,
                &data,
                &models,
                chrono::Utc::now(),
                controller,
            );
            (ticks, Some(lease.map_err(|e| e.to_string())))
        })
        .await
        .unwrap_or_default();
        let (ticks, lease) = ticks;
        match lease {
            Some(Ok(true)) if !deciding => {
                log::info("This replica decides the model rollouts.");
                deciding = true;
            }
            Some(Ok(false)) if deciding => {
                log::warn("Another replica decides the model rollouts now.");
                deciding = false;
            }
            Some(Err(error)) => log::error(&format!("The rollout lease failed: {error}")),
            _ => {}
        }
        for tick in ticks {
            report_rollout(&service, &tick);
        }
        tokio::time::sleep(every).await;
    }
}

fn report_rollout(service: &Service, tick: &crate::rollout::Tick) {
    use crate::rollout::Status;

    let after = &tick.after;
    let changed = tick.before.as_ref().is_none_or(|b| {
        (b.status, b.step, b.challenger.as_str()) != (after.status, after.step, &after.challenger)
    });
    if !changed {
        return;
    }
    let reason = after.reason.clone().unwrap_or_default();
    log::info(&format!(
        "Model {} rollout of {}: {} at {} of keyed rows (step {}); {reason}.",
        tick.model,
        after.challenger,
        after.status.as_str(),
        after.share,
        after.step + 1
    ));
    let Some(alerts) = &service.alerts else {
        return;
    };
    match after.status {
        Status::RolledBack => alerts.model_rollout(
            &tick.model,
            &format!("the rollout of {} rolled back", after.challenger),
            &reason,
            "The champion answers every row again. Look at the challenger's records \
             (/v1/rollouts, <data>/shadow); export a fixed challenger to start over.",
        ),
        Status::Promoted => alerts.model_rollout(
            &tick.model,
            &format!("{} answers every keyed row", after.challenger),
            &reason,
            &format!(
                "Make it the champion: mage service promote {} --model {} --challenger {}, \
                 then build and deploy.",
                service.manifest.service.name, tick.model, after.challenger
            ),
        ),
        Status::Holding => alerts.model_rollout(
            &tick.model,
            &format!("the A/B test of {} reached its last step", after.challenger),
            &reason,
            "Decide with `mage-service rollout promote` or `rollback`.",
        ),
        _ => {}
    }
}

/// Copies the audit records every `MAGE_SERVICE_AUDIT_SHIP_SECONDS`.
pub(crate) async fn audit_ship_loop(shipper: Arc<crate::audit_ship::Shipper>) {
    let every = crate::audit_ship::interval();
    let mut failing = false;
    loop {
        tokio::time::sleep(every).await;
        let pass = shipper.clone();
        if let Ok(shipped) = tokio::task::spawn_blocking(move || pass.ship()).await {
            report_audit_shipped(&shipped, &mut failing);
        }
    }
}

/// Logs the first failure of a run of them and the recovery, not every pass.
pub(crate) fn report_audit_shipped(shipped: &crate::audit_ship::Shipped, failing: &mut bool) {
    if let Some(error) = shipped.errors.first() {
        if !*failing {
            log::error(&format!(
                "Copying audit records to the audit store failed; they stay on this instance \
                 and are copied when it works again: {error}"
            ));
        }
        *failing = true;
    } else if *failing {
        log::info("Copying audit records to the audit store works again.");
        *failing = false;
    }
}

pub(crate) fn hostname() -> String {
    std::fs::read_to_string("/etc/hostname")
        .map(|s| s.trim().to_string())
        .ok()
        .filter(|s| !s.is_empty())
        .or_else(|| std::env::var("HOSTNAME").ok())
        .unwrap_or_else(|| "local".into())
}
