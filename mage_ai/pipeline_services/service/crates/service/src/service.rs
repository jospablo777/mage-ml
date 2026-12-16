//! The state of a running service: its manifest, run history, workers and the dispatcher
//! that starts queued runs within each pipeline's concurrency.

use std::collections::{BTreeMap, HashMap};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use chrono::Utc;
use mage_service_core::manifest::{Manifest, Pipeline, TriggerKind};
use mage_service_core::protocol::{
    API_VERSION, ModelSnapshot, MonitorSnapshot, PipelineSnapshot, RolloutSnapshot, RunStatus,
    RunSummary, Snapshot, StreamSnapshot, TriggerSnapshot,
};
use mage_service_core::run_rules::{self, Admission};
use serde_json::{Map, Value, json};
use tokio::sync::Notify;
use tokio_util::sync::CancellationToken;

use crate::executor::{execute_run, sanitize};
use crate::ledger::{Ledger, LedgerError, NewRun, timestamp};
use crate::python::PythonPool;
use crate::scheduler::Schedule;

pub struct Config {
    pub service_dir: PathBuf,
    pub data_dir: PathBuf,
    pub schedules_enabled: bool,
    /// Runs of all pipelines at the same time, across the service.
    pub max_total_runs: usize,
    pub retention_days: u32,
    pub environment: String,
    pub extra_env: Vec<(String, String)>,
    /// Where streams save their state when it is not the data directory
    /// (`MAGE_SERVICE_STATE_URL`).
    pub state_store: Option<Arc<crate::state_files::StoreHandle>>,
    /// Copies audit records to an object store (`MAGE_SERVICE_AUDIT_URL`).
    pub audit_shipper: Option<Arc<crate::audit_ship::Shipper>>,
    /// The embedded models' and audit records' variables, for block processes.
    pub model_env: Vec<(String, String)>,
}

#[allow(
    clippy::struct_field_names,
    reason = "service_dir and data_dir: two folders, named apart"
)]
pub struct Service {
    pub manifest: Manifest,
    pub service_dir: PathBuf,
    pub data_dir: PathBuf,
    pub ledger: Ledger,
    pub python: Option<Arc<PythonPool>>,
    /// The manifest's Python workers' pools, by alias: blocks with `python_worker` run there.
    pub python_workers: BTreeMap<String, Arc<PythonPool>>,
    pub schedules_enabled: bool,
    pub environment: String,
    pub started_at: chrono::DateTime<Utc>,
    pub retention_days: u32,
    /// The whole environment of block processes: the service's variables without its own
    /// credentials (see `environment`), and the values read from secret files.
    pub extra_env: Vec<(String, String)>,
    /// Each stream's status, by pipeline; filled by `streams::start`.
    pub streams: Mutex<BTreeMap<String, crate::stream::SharedStatus>>,
    /// Each running stream's pause switch, set by the control API.
    pub stream_pause: Mutex<BTreeMap<String, tokio::sync::watch::Sender<bool>>>,
    /// Keyed state of stream blocks, by (pipeline, block): the field that keys it and what
    /// the API reads of it (`GET /v1/streams/{pipeline}/state/{block}`).
    pub stream_state: Mutex<BTreeMap<(String, String), (String, crate::keyed_state::StateView)>>,
    /// Each stream's broadcast values, by pipeline; filled by `streams::start`.
    pub broadcasts: Mutex<BTreeMap<String, Arc<crate::broadcast::Broadcast>>>,
    /// Streams with an HTTP source: where the API hands their requests.
    pub ingest: Mutex<BTreeMap<String, Arc<crate::streams::HttpIngest>>>,
    /// Cancelled at shutdown: streams stop reading and drain.
    pub stream_stop: CancellationToken,
    /// Resident Rust block programs for runs; None with `MAGE_SERVICE_RUST_RESIDENT=off`.
    pub residents: Option<crate::resident::Residents>,
    /// Where alerts go, when the manifest has some.
    pub alerts: Option<crate::alerts::Alerter>,
    /// The object store streams save their state in (`MAGE_SERVICE_STATE_URL`); None keeps it
    /// in the data directory.
    pub state_store: Option<Arc<crate::state_files::StoreHandle>>,
    /// Copies audit records to an object store (`MAGE_SERVICE_AUDIT_URL`); None keeps them on
    /// the instance only.
    pub audit_shipper: Option<Arc<crate::audit_ship::Shipper>>,
    /// The embedded models' and audit records' variables, which Rust block processes get
    /// as the Python workers do.
    pub model_env: Vec<(String, String)>,
    /// Run logs kept in a shared (PostgreSQL) run history too; None with SQLite.
    pub shared_logs: Option<Arc<crate::run_logs::SharedLogs>>,
    max_total_runs: usize,
    wake: Notify,
    shutting_down: AtomicBool,
    running: Mutex<HashMap<String, (String, CancellationToken)>>,
    /// The trace each run submitted with one continues (an API request's), until it starts.
    trace_parents: Mutex<HashMap<String, crate::traces::SpanContext>>,
    metrics: Mutex<Metrics>,
    idle: Notify,
}

#[derive(Default)]
pub struct Metrics {
    /// (pipeline, block) -> (successes, failures, seconds, histogram buckets).
    pub blocks: BTreeMap<(String, String), BlockMetrics>,
    /// (pipeline, block, monitor) -> the last run's result and check values.
    pub monitors: BTreeMap<(String, String, String), MonitorMetrics>,
}

#[derive(Default, Clone)]
pub struct MonitorMetrics {
    /// 0 pass, 1 hold, 2 warn, 3 fail, 4 error.
    pub result: u8,
    /// (check, column, segment) -> value.
    pub checks: Vec<(String, String, String, f64)>,
    pub checked_at: Option<String>,
    pub detail: Option<String>,
    /// Results of recent runs, oldest first, at most `MONITOR_HISTORY`.
    pub history: std::collections::VecDeque<String>,
}

/// (check, column, segment, value) of each check of a monitor's record that has a value.
fn monitor_check_values(record: &Value) -> Vec<(String, String, String, f64)> {
    record["checks"]
        .as_array()
        .into_iter()
        .flatten()
        .filter_map(|c| {
            Some((
                c["check"].as_str()?.to_string(),
                c["column"].as_str().unwrap_or("").to_string(),
                c["segment"].as_str().unwrap_or("").to_string(),
                c["value"].as_f64()?,
            ))
        })
        .collect()
}

/// Results of each monitor's recent runs kept for the console.
pub const MONITOR_HISTORY: usize = 20;

/// A monitor's record as the console shows it: result, time and the first check that did
/// not pass.
fn monitor_entry(record: &Value) -> (u8, String, Option<String>, Option<String>) {
    let name = record["result"].as_str().unwrap_or("error").to_string();
    let code = match name.as_str() {
        "pass" => 0,
        "hold" => 1,
        "warn" => 2,
        "fail" => 3,
        _ => 4,
    };
    let detail = record["error"].as_str().map(str::to_string).or_else(|| {
        record["checks"]
            .as_array()
            .into_iter()
            .flatten()
            .find(|c| c["result"] != "pass")
            .map(|c| {
                let column = c["column"]
                    .as_str()
                    .map(|c| format!(" {c}"))
                    .unwrap_or_default();
                format!(
                    "{}{column}: {}; {}",
                    c["check"].as_str().unwrap_or(""),
                    c["result"].as_str().unwrap_or(""),
                    c["detail"].as_str().unwrap_or("")
                )
            })
    });
    (
        code,
        name,
        record["checked_at"].as_str().map(str::to_string),
        detail,
    )
}

pub const BUCKETS: [f64; 12] = [
    0.05, 0.1, 0.25, 0.5, 1.0, 2.5, 5.0, 10.0, 30.0, 60.0, 300.0, 1800.0,
];

#[derive(Default, Clone)]
pub struct BlockMetrics {
    pub succeeded: u64,
    pub failed: u64,
    pub seconds_sum: f64,
    pub buckets: [u64; BUCKETS.len()],
}

#[derive(Debug, thiserror::Error)]
pub enum AdmissionError {
    #[error("the service has no pipeline {0}")]
    UnknownPipeline(String),
    #[error("the service is shutting down")]
    ShuttingDown,
    /// Run variables the pipeline's declared types refuse, each problem named (I-1077).
    #[error("{0}")]
    InvalidVariables(String),
    #[error(transparent)]
    Ledger(#[from] LedgerError),
}

/// A run's variables checked against the pipeline's declared types, as `MageML` checks
/// them before a run, with the declared ones given their types. Every way a run starts goes
/// through here: the API, `mage-service run`, after-run triggers and schedules (I-1077).
fn typed_variables(
    pipeline: &mage_service_core::manifest::Pipeline,
    variables: &Map<String, Value>,
) -> Result<Map<String, Value>, AdmissionError> {
    if pipeline.variable_types.is_empty() {
        return Ok(variables.clone());
    }
    let mut merged = pipeline.variables.clone();
    merged.extend(variables.clone());
    let typed = mage_service_core::run_variables::check(&pipeline.variable_types, &merged)
        .map_err(|problems| AdmissionError::InvalidVariables(problems.join(" ")))?;
    let mut out = variables.clone();
    for (name, value) in typed {
        if out.contains_key(&name) {
            out.insert(name, value);
        }
    }
    Ok(out)
}

impl Service {
    pub fn new(
        manifest: Manifest,
        config: Config,
        ledger: Ledger,
        python: Option<Arc<PythonPool>>,
        python_workers: BTreeMap<String, Arc<PythonPool>>,
    ) -> Arc<Service> {
        let alerts = manifest
            .alerts
            .clone()
            .map(|alerts| crate::alerts::Alerter::new(alerts, &manifest.service.name));
        let shared_logs = crate::run_logs::SharedLogs::start(ledger.clone());
        Arc::new(Service {
            manifest,
            service_dir: config.service_dir,
            data_dir: config.data_dir,
            ledger,
            python,
            python_workers,
            schedules_enabled: config.schedules_enabled,
            environment: config.environment,
            started_at: Utc::now(),
            retention_days: config.retention_days,
            extra_env: config.extra_env,
            streams: Mutex::new(BTreeMap::new()),
            stream_pause: Mutex::new(BTreeMap::new()),
            stream_state: Mutex::new(BTreeMap::new()),
            broadcasts: Mutex::new(BTreeMap::new()),
            ingest: Mutex::new(BTreeMap::new()),
            stream_stop: CancellationToken::new(),
            residents: crate::resident::Residents::from_env(config.max_total_runs.max(1)),
            alerts,
            state_store: config.state_store,
            audit_shipper: config.audit_shipper,
            model_env: config.model_env,
            shared_logs,
            max_total_runs: config.max_total_runs.max(1),
            wake: Notify::new(),
            shutting_down: AtomicBool::new(false),
            running: Mutex::new(HashMap::new()),
            trace_parents: Mutex::new(HashMap::new()),
            metrics: Mutex::new(Metrics::default()),
            idle: Notify::new(),
        })
    }

    /// The project keeps its name: blocks import shared code as `<project>.utils`.
    pub fn project_dir(&self) -> PathBuf {
        self.service_dir.join(&self.manifest.service.project)
    }

    pub fn run_dir(&self, run_id: &str) -> PathBuf {
        self.data_dir.join("runs").join(sanitize(run_id))
    }

    /// Copies a block's output files into a shared run history, each up to
    /// [`shared_output_bytes`], so every instance serves them; larger ones stay on this
    /// instance's data volume. Nothing happens with a SQLite run history.
    pub fn keep_outputs(&self, run_id: &str, block: &str, outputs: &[serde_json::Value]) {
        if !self.ledger.keeps_logs() {
            return;
        }
        let limit = shared_output_bytes();
        for (index, record) in outputs.iter().enumerate() {
            // JSON values live in the record itself, which the run history has.
            if record.get("value").is_some() {
                continue;
            }
            let Some(path) = record.get("path").and_then(serde_json::Value::as_str) else {
                continue;
            };
            match std::fs::metadata(path) {
                Ok(meta) if meta.is_file() && meta.len() <= limit => {}
                _ => continue,
            }
            let kept = std::fs::read(path)
                .map_err(|e| e.to_string())
                .and_then(|bytes| {
                    self.ledger
                        .put_output(run_id, block, index, bytes)
                        .map_err(|e| e.to_string())
                });
            if let Err(error) = kept {
                crate::log::warn(&format!(
                    "Run {run_id}: keeping output {index} of {block} in the run history \
                     failed; only this instance serves it: {error}"
                ));
            }
        }
    }

    /// The pool a block runs in: its Python worker's, or the image's own Python.
    pub fn python_for(
        &self,
        block: &mage_service_core::manifest::Block,
    ) -> Option<&Arc<PythonPool>> {
        match &block.python_worker {
            Some(alias) => self.python_workers.get(alias),
            None => self.python.as_ref(),
        }
    }

    /// Where a stream pipeline's state is saved.
    pub fn state_files(&self, pipeline: &str) -> crate::state_files::StateFiles {
        crate::state_files::StateFiles::for_pipeline(
            self.state_store.as_ref(),
            self.data_dir
                .join("state")
                .join(crate::executor::sanitize(pipeline)),
            &self.manifest.service.name,
            pipeline,
        )
    }

    /// A stream's broadcast values, opened on first use.
    pub fn broadcast(&self, pipeline: &str) -> Result<Arc<crate::broadcast::Broadcast>, String> {
        let mut broadcasts = self
            .broadcasts
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if let Some(broadcast) = broadcasts.get(pipeline) {
            return Ok(broadcast.clone());
        }
        let broadcast = Arc::new(crate::broadcast::Broadcast::open(
            &self.state_files(pipeline),
        )?);
        broadcasts.insert(pipeline.to_string(), broadcast.clone());
        Ok(broadcast)
    }

    pub fn shutting_down(&self) -> bool {
        self.shutting_down.load(Ordering::SeqCst)
    }

    pub fn wake(&self) {
        self.wake.notify_one();
    }

    /// Accepts a run: committed to the run history before this returns.
    pub fn submit(
        &self,
        pipeline_uuid: &str,
        source: &str,
        variables: &Map<String, Value>,
        idempotency_key: Option<&str>,
    ) -> Result<(String, bool), AdmissionError> {
        self.submit_traced(pipeline_uuid, source, variables, idempotency_key, None)
    }

    /// `submit`, with the trace the run's spans continue.
    pub fn submit_traced(
        &self,
        pipeline_uuid: &str,
        source: &str,
        variables: &Map<String, Value>,
        idempotency_key: Option<&str>,
        trace: Option<crate::traces::SpanContext>,
    ) -> Result<(String, bool), AdmissionError> {
        if self.shutting_down() {
            return Err(AdmissionError::ShuttingDown);
        }
        let pipeline = self
            .manifest
            .pipeline(pipeline_uuid)
            .ok_or_else(|| AdmissionError::UnknownPipeline(pipeline_uuid.to_string()))?;
        let typed = typed_variables(pipeline, variables)?;
        let blocks: Vec<String> = pipeline.run_steps();
        let result = self.ledger.create_run(&NewRun {
            pipeline: pipeline_uuid,
            source,
            variables: &typed,
            idempotency_key,
            blocks: &blocks,
        })?;
        if let (Some(trace), (id, true)) = (trace, &result) {
            let mut parents = self
                .trace_parents
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            // Runs cancelled while queued leave theirs: a bound, not a leak.
            if parents.len() >= 10_000 {
                parents.clear();
            }
            parents.insert(id.clone(), trace);
        }
        self.wake();
        Ok(result)
    }

    /// The trace a run continues, taken when it starts.
    pub fn take_trace_parent(&self, run_id: &str) -> Option<crate::traces::SpanContext> {
        self.trace_parents
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .remove(run_id)
    }

    /// Cancels a queued or running run; false when it already finished or does not exist.
    pub fn cancel(&self, run_id: &str) -> Result<bool, LedgerError> {
        if let Some((_, token)) = self
            .running
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .get(run_id)
        {
            token.cancel();
            return Ok(true);
        }
        match self.ledger.run(run_id)? {
            Some(detail) if detail.run.status == RunStatus::Queued => {
                if self.ledger.finish_run(
                    run_id,
                    RunStatus::Cancelled,
                    Some("Cancelled before it started."),
                )? {
                    return Ok(true);
                }
                // Claimed in the meantime, here or by another instance.
                self.cancel_running(run_id)
            }
            Some(detail) if detail.run.status == RunStatus::Running => self.cancel_running(run_id),
            _ => Ok(false),
        }
    }

    /// A running run: its token when it runs here, else a request its owner reads.
    fn cancel_running(&self, run_id: &str) -> Result<bool, LedgerError> {
        if let Some((_, token)) = self
            .running
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .get(run_id)
        {
            token.cancel();
            return Ok(true);
        }
        self.ledger.request_cancel(run_id)
    }

    /// Cancels the runs here that a cancel on another instance asked for.
    fn take_cancel_requests(&self) {
        let ids = match self.ledger.cancel_requests() {
            Ok(ids) => ids,
            Err(error) => {
                crate::log::warn(&format!("Reading cancel requests failed: {error}"));
                return;
            }
        };
        let running = self
            .running
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        for id in ids {
            if let Some((_, token)) = running.get(&id) {
                token.cancel();
            }
        }
    }

    /// Starts the runs of the pipelines that follow `pipeline` (after-run triggers), then
    /// looks for queued runs that can start.
    pub fn run_finished(&self, pipeline: &str, run_id: &str, status: RunStatus) {
        for (follower, trigger) in self.manifest.followers(pipeline) {
            if !trigger.follows(pipeline, status.as_str()) {
                continue;
            }
            if trigger.skip_if_previous_running && self.has_active_run(&follower.uuid) {
                crate::log::info(&format!(
                    "Run {run_id} of {pipeline} {}; {} was still running, so trigger {} \
                     started no run.",
                    status.as_str(),
                    follower.uuid,
                    trigger.name
                ));
                continue;
            }
            // One run per upstream run and trigger, also when a restart replays this.
            let key = format!("after:{run_id}:{}:{}", follower.uuid, trigger.name);
            let source = format!("after:{pipeline}");
            // As in MageML, the run gets the run that started it as variables.
            let mut variables = trigger.variables.clone();
            variables.insert("upstream_pipeline".into(), pipeline.into());
            variables.insert("upstream_pipeline_run_id".into(), run_id.into());
            variables.insert("upstream_status".into(), status.as_str().into());
            match self.submit(&follower.uuid, &source, &variables, Some(&key)) {
                Ok((started, _)) => crate::log::info(&format!(
                    "Run {run_id} of {pipeline} {}; trigger {} started run {started} of {}.",
                    status.as_str(),
                    trigger.name,
                    follower.uuid
                )),
                Err(error) => crate::log::error(&format!(
                    "Trigger {} of {} could not start a run after run {run_id}: {error}",
                    trigger.name, follower.uuid
                )),
            }
        }
        self.wake();
    }

    fn has_active_run(&self, pipeline: &str) -> bool {
        let running = self
            .running
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .values()
            .any(|(p, _)| p == pipeline);
        running || self.ledger.count(pipeline, RunStatus::Queued).unwrap_or(0) > 0
    }

    pub fn running_runs(&self) -> usize {
        self.running
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .len()
    }

    /// Starts queued runs while each pipeline and the service have capacity; returns when the
    /// service shuts down and its runs have finished.
    pub async fn dispatch(self: Arc<Self>) {
        loop {
            self.take_cancel_requests();
            if !self.shutting_down() {
                self.start_queued();
            }
            if self.shutting_down() && self.running_runs() == 0 {
                self.idle.notify_waiters();
                return;
            }
            tokio::select! {
                () = self.wake.notified() => {}
                () = tokio::time::sleep(Duration::from_secs(2)) => {}
            }
        }
    }

    fn start_queued(self: &Arc<Self>) {
        let running_for = |pipeline: &str| {
            u32::try_from(
                self.running
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner)
                    .values()
                    .filter(|(p, _)| p == pipeline)
                    .count(),
            )
            .unwrap_or(u32::MAX)
        };
        for pipeline in &self.manifest.pipelines {
            let settings = match self
                .ledger
                .settings(&pipeline.uuid, pipeline.max_concurrent_runs)
            {
                Ok(settings) => settings,
                Err(error) => {
                    crate::log::error(&error.to_string());
                    continue;
                }
            };
            loop {
                let hold = run_rules::admit(Admission {
                    shutting_down: self.shutting_down(),
                    paused: settings.paused,
                    pipeline_running: running_for(&pipeline.uuid),
                    pipeline_max: settings.max_concurrent_runs,
                    service_running: u32::try_from(self.running_runs()).unwrap_or(u32::MAX),
                    service_max: u32::try_from(self.max_total_runs).unwrap_or(u32::MAX),
                });
                if hold.is_some() {
                    break;
                }
                let run_id = match self
                    .ledger
                    .claim_next(&pipeline.uuid, settings.max_concurrent_runs)
                {
                    Ok(Some(id)) => id,
                    Ok(None) => break,
                    Err(error) => {
                        crate::log::error(&error.to_string());
                        break;
                    }
                };
                let token = CancellationToken::new();
                self.running
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner)
                    .insert(run_id.clone(), (pipeline.uuid.clone(), token.clone()));
                let service = self.clone();
                tokio::spawn(async move {
                    let id = run_id.clone();
                    execute_run(service.clone(), run_id, token).await;
                    service
                        .running
                        .lock()
                        .unwrap_or_else(std::sync::PoisonError::into_inner)
                        .remove(&id);
                    service.wake();
                });
            }
        }
    }

    /// Stops admission, waits for running runs up to the deadline, then cancels them.
    pub async fn shutdown(&self, deadline: Duration) {
        self.shutting_down.store(true, Ordering::SeqCst);
        self.wake();
        let waiting = self.running_runs();
        if waiting > 0 {
            crate::log::info(&format!(
                "Waiting up to {} s for {waiting} running run{} to finish.",
                deadline.as_secs(),
                if waiting == 1 { "" } else { "s" }
            ));
        }
        let start = Instant::now();
        while self.running_runs() > 0 && start.elapsed() < deadline {
            tokio::select! {
                () = self.idle.notified() => {}
                () = tokio::time::sleep(Duration::from_millis(200)) => {}
            }
        }
        let tokens: Vec<CancellationToken> = self
            .running
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .values()
            .map(|(_, token)| token.clone())
            .collect();
        if !tokens.is_empty() {
            crate::log::warn(&format!(
                "Cancelling {} run(s) still running.",
                tokens.len()
            ));
            for token in tokens {
                token.cancel();
            }
            let start = Instant::now();
            while self.running_runs() > 0 && start.elapsed() < Duration::from_secs(10) {
                tokio::time::sleep(Duration::from_millis(100)).await;
            }
        }
        if let Some(python) = &self.python {
            python.shutdown().await;
        }
    }

    /// The keyword arguments of the run's blocks, as Mage passes them.
    pub fn block_kwargs(
        &self,
        pipeline: &Pipeline,
        run: &RunSummary,
        run_variables: &Map<String, Value>,
    ) -> Map<String, Value> {
        let mut kwargs = pipeline.variables.clone();
        for (key, value) in run_variables {
            kwargs.insert(key.clone(), value.clone());
        }
        kwargs
            .entry("execution_date")
            .or_insert_with(|| json!(run.created_at));
        kwargs.entry("event").or_insert_with(|| json!({}));
        kwargs.insert("env".into(), json!(self.environment));
        kwargs.insert("pipeline_uuid".into(), json!(pipeline.uuid));
        kwargs.insert("pipeline_run_id".into(), json!(run.id));
        kwargs
    }

    pub fn observe_block(&self, pipeline: &str, block: &str, elapsed: Duration, success: bool) {
        let seconds = elapsed.as_secs_f64();
        let mut metrics = self
            .metrics
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let entry = metrics
            .blocks
            .entry((pipeline.to_string(), block.to_string()))
            .or_default();
        if success {
            entry.succeeded += 1;
        } else {
            entry.failed += 1;
        }
        entry.seconds_sum += seconds;
        for (index, bound) in BUCKETS.iter().enumerate() {
            if seconds <= *bound {
                entry.buckets[index] += 1;
            }
        }
    }

    /// Keeps a monitor's last result for `/metrics`.
    #[cfg_attr(not(feature = "checks"), allow(dead_code))]
    pub fn observe_monitor(&self, pipeline: &str, block: &str, monitor: &str, record: &Value) {
        let result = match record["result"].as_str() {
            Some("pass") => 0,
            Some("hold") => 1,
            Some("warn") => 2,
            Some("fail") => 3,
            _ => 4,
        };
        let checks = monitor_check_values(record);
        let (_, name, checked_at, detail) = monitor_entry(record);
        let mut metrics = self
            .metrics
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let entry = metrics
            .monitors
            .entry((pipeline.to_string(), block.to_string(), monitor.to_string()))
            .or_default();
        entry.result = result;
        entry.checks = checks;
        entry.checked_at = checked_at;
        entry.detail = detail;
        entry.history.push_back(name);
        while entry.history.len() > MONITOR_HISTORY {
            entry.history.pop_front();
        }
    }

    /// A monitor this process has not run yet gets its records on disk, read once, so the
    /// snapshot and `/metrics` show its last results after a restart.
    fn load_monitors(&self) {
        for pipeline in &self.manifest.pipelines {
            for block in &pipeline.blocks {
                for monitor in &block.monitors {
                    let key = (
                        pipeline.uuid.clone(),
                        block.uuid.clone(),
                        monitor.name.clone(),
                    );
                    let known = self
                        .metrics
                        .lock()
                        .unwrap_or_else(std::sync::PoisonError::into_inner)
                        .monitors
                        .contains_key(&key);
                    if !known {
                        let entry = self.monitor_history(&pipeline.uuid, &monitor.name);
                        self.metrics
                            .lock()
                            .unwrap_or_else(std::sync::PoisonError::into_inner)
                            .monitors
                            .entry(key)
                            .or_insert(entry);
                    }
                }
            }
        }
    }

    /// The pipeline's monitors for the snapshot.
    fn monitor_snapshots(&self, pipeline: &Pipeline) -> Vec<MonitorSnapshot> {
        self.load_monitors();
        let metrics = self
            .metrics
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let mut snapshots = Vec::new();
        for block in &pipeline.blocks {
            for monitor in &block.monitors {
                let key = (
                    pipeline.uuid.clone(),
                    block.uuid.clone(),
                    monitor.name.clone(),
                );
                let entry = metrics.monitors.get(&key).cloned().unwrap_or_default();
                snapshots.push(MonitorSnapshot {
                    name: monitor.name.clone(),
                    block: block.uuid.clone(),
                    result: entry
                        .history
                        .back()
                        .cloned()
                        .unwrap_or_else(|| "none".into()),
                    checked_at: entry.checked_at,
                    detail: entry.detail,
                    history: entry.history.into_iter().collect(),
                });
            }
        }
        snapshots
    }

    /// A monitor's recent records on disk, oldest first.
    fn monitor_history(&self, pipeline: &str, monitor: &str) -> MonitorMetrics {
        let directory = crate::monitor::records_dir(self, pipeline, monitor);
        let mut files: Vec<std::path::PathBuf> = std::fs::read_dir(&directory)
            .map(|entries| entries.filter_map(Result::ok).map(|e| e.path()).collect())
            .unwrap_or_default();
        files.retain(|p| p.extension().is_some_and(|e| e == "json"));
        files.sort();
        let start = files.len().saturating_sub(MONITOR_HISTORY);
        let mut entry = MonitorMetrics::default();
        for path in &files[start..] {
            let Some(record) = std::fs::read(path)
                .ok()
                .and_then(|bytes| serde_json::from_slice::<Value>(&bytes).ok())
            else {
                continue;
            };
            let (code, name, checked_at, detail) = monitor_entry(&record);
            entry.result = code;
            entry.checked_at = checked_at;
            entry.detail = detail;
            entry.checks = monitor_check_values(&record);
            entry.history.push_back(name);
        }
        entry
    }

    /// The monitors that have results, for `/metrics`.
    pub fn monitor_metrics(&self) -> BTreeMap<(String, String, String), MonitorMetrics> {
        self.load_monitors();
        let metrics = self
            .metrics
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        metrics
            .monitors
            .iter()
            .filter(|(_, m)| !m.history.is_empty())
            .map(|(k, m)| (k.clone(), m.clone()))
            .collect()
    }

    pub fn block_metrics(&self) -> BTreeMap<(String, String), BlockMetrics> {
        self.metrics
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .blocks
            .clone()
    }

    pub fn pipeline_snapshot(&self, pipeline: &Pipeline) -> Result<PipelineSnapshot, LedgerError> {
        let settings = self
            .ledger
            .settings(&pipeline.uuid, pipeline.max_concurrent_runs)?;
        let recent = self.ledger.recent_finished(&pipeline.uuid, 120)?;
        let in_flight = self.ledger.running_count(&pipeline.uuid)?;
        let queued = u32::try_from(self.ledger.count(&pipeline.uuid, RunStatus::Queued)?)
            .unwrap_or(u32::MAX);
        let window_seconds = 60;
        let throughput = throughput(&recent, window_seconds, 60);
        let status = if settings.paused {
            "paused"
        } else if in_flight > 0 {
            "running"
        } else {
            "idle"
        };
        let now = Utc::now();
        let triggers = pipeline
            .triggers
            .iter()
            .map(|trigger| {
                let next_run_at = if trigger.kind == TriggerKind::Time
                    && trigger.active
                    && self.schedules_enabled
                {
                    Schedule::new(pipeline, trigger)
                        .ok()
                        .and_then(|s| s.next_after(now))
                        .map(timestamp)
                } else {
                    None
                };
                TriggerSnapshot {
                    name: trigger.name.clone(),
                    kind: trigger.kind.as_str().into(),
                    schedule: trigger.describe(),
                    active: trigger.active,
                    next_run_at,
                }
            })
            .collect();
        let stream = self.stream_snapshot(pipeline);
        // A stream's status is the stream's state; a pause set from the API shows first.
        let status = match &stream {
            Some(stream) if !settings.paused => stream.state.clone(),
            _ => status.to_string(),
        };
        Ok(PipelineSnapshot {
            id: pipeline.uuid.clone(),
            status,
            runs_succeeded: self.ledger.count(&pipeline.uuid, RunStatus::Completed)?,
            runs_failed: self.ledger.count(&pipeline.uuid, RunStatus::Failed)?,
            in_flight,
            queued,
            latency_ms: recent.iter().map(|(_, ms)| *ms).collect(),
            throughput,
            last_error: self.ledger.last_error(&pipeline.uuid)?,
            config_revision: settings.revision,
            max_in_flight: settings.max_concurrent_runs,
            window_seconds: window_seconds.cast_unsigned(),
            recent_runs: self.ledger.list_runs(Some(&pipeline.uuid), None, 20)?,
            triggers,
            blocks: pipeline.run_steps(),
            stream,
            monitors: self.monitor_snapshots(pipeline),
        })
    }

    fn stream_snapshot(&self, pipeline: &Pipeline) -> Option<StreamSnapshot> {
        let stream = pipeline.stream.as_ref()?;
        let status = self
            .streams
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .get(&pipeline.uuid)
            .map(|s| s.lock().map(|s| s.clone()).unwrap_or_default())
            .unwrap_or_default();
        let describe = |c: &mage_service_core::manifest::Connector| {
            let topics = match (c.config.get("topics"), c.config.get("topic")) {
                (Some(serde_json::Value::Array(list)), _) => list
                    .iter()
                    .filter_map(|t| t.as_str())
                    .collect::<Vec<_>>()
                    .join(", "),
                (_, Some(serde_json::Value::String(topic))) => topic.clone(),
                _ => String::new(),
            };
            [c.kind.as_str().to_string(), topics]
                .into_iter()
                .filter(|p| !p.is_empty())
                .collect::<Vec<_>>()
                .join(" ")
        };
        Some(StreamSnapshot {
            state: serde_json::to_value(status.state)
                .ok()
                .and_then(|v| v.as_str().map(String::from))
                .unwrap_or_default(),
            batches: status.batches,
            messages_in: status.messages_in,
            messages_out: status.messages_out,
            retries: status.retries,
            restarts: status.restarts,
            dead_lettered_batches: status.dead_lettered_batches,
            alerts: status.alerts,
            last_error: status.last_error.clone(),
            lag: status.lag.clone(),
            assigned: status.assigned,
            source: describe(&stream.source),
            sinks: stream.sinks.iter().map(describe).collect(),
            rate_in: status.rate_in.iter().copied().collect(),
            rate_out: status.rate_out.iter().copied().collect(),
            lag_history: status.lag_history.iter().copied().collect(),
        })
    }

    pub fn snapshot(&self) -> Result<Snapshot, LedgerError> {
        let pipelines = self
            .manifest
            .pipelines
            .iter()
            .map(|p| self.pipeline_snapshot(p))
            .collect::<Result<Vec<_>, _>>()?;
        Ok(Snapshot {
            service_id: self.manifest.service.name.clone(),
            revision: self
                .manifest
                .service
                .source_sha256
                .chars()
                .take(12)
                .collect(),
            sampled_at_unix_ms: Utc::now().timestamp_millis().max(0).cast_unsigned(),
            pipelines,
            api_version: API_VERSION,
            schedules_enabled: self.schedules_enabled,
            started_at_unix_ms: self.started_at.timestamp_millis().max(0).cast_unsigned(),
            models: self
                .manifest
                .models
                .iter()
                .map(|m| ModelSnapshot {
                    name: m.name.clone(),
                    uri: m.uri.clone(),
                    version: m.version.clone(),
                    flavors: m.flavors.clone(),
                    rollout: m.rollout.as_ref().map(|rollout| {
                        // The controller's state file; before its first tick, starting.
                        match crate::rollout::read_state(&self.data_dir, &m.name) {
                            Some(state) => RolloutSnapshot {
                                challenger: state.challenger,
                                share: state.share,
                                status: state.status.as_str().to_string(),
                                step: state.step + 1,
                                steps: rollout.steps.len(),
                                reason: state.reason,
                            },
                            None => RolloutSnapshot {
                                challenger: rollout.challenger.clone(),
                                share: 0.0,
                                status: "starting".into(),
                                step: 0,
                                steps: rollout.steps.len(),
                                reason: None,
                            },
                        }
                    }),
                })
                .collect(),
        })
    }

    /// Deletes finished runs older than the retention period with their files, and audit
    /// records older than `MAGE_SERVICE_AUDIT_RETENTION_DAYS` (365; 0 keeps them) that are
    /// copied to the audit store when there is one.
    pub fn prune(&self) {
        let audit_days = std::env::var("MAGE_SERVICE_AUDIT_RETENTION_DAYS")
            .ok()
            .and_then(|v| v.parse().ok())
            .unwrap_or(365);
        let removed = crate::audit::prune(
            &self.data_dir.join("audit"),
            audit_days,
            self.audit_shipper.is_some(),
        );
        if removed > 0 {
            crate::log::info(&format!(
                "Removed {removed} audit file(s) older than {audit_days} days."
            ));
        }
        if self.retention_days == 0 {
            return;
        }
        let cutoff = Utc::now() - chrono::Duration::days(i64::from(self.retention_days));
        match self.ledger.prune(cutoff) {
            Ok(ids) => {
                for id in &ids {
                    let _ = std::fs::remove_dir_all(self.run_dir(id));
                }
                if !ids.is_empty() {
                    crate::log::info(&format!(
                        "Removed {} run(s) older than {} days.",
                        ids.len(),
                        self.retention_days
                    ));
                }
            }
            Err(error) => crate::log::error(&format!("Pruning old runs failed: {error}")),
        }
    }
}

/// Finished runs per window over the last `windows` windows, oldest first.
fn throughput(recent: &[(String, u64)], window_seconds: i64, windows: usize) -> Vec<u64> {
    let now = Utc::now().timestamp();
    let mut counts = vec![0u64; windows];
    for (finished, _) in recent {
        let Ok(at) = chrono::DateTime::parse_from_rfc3339(finished) else {
            continue;
        };
        let age = now - at.timestamp();
        if age < 0 {
            continue;
        }
        let index = usize::try_from(age / window_seconds).unwrap_or(usize::MAX);
        if index < windows {
            counts[windows - 1 - index] += 1;
        }
    }
    counts
}

pub fn ensure_dir(path: &Path) -> std::io::Result<()> {
    std::fs::create_dir_all(path)
}

/// The largest output file a shared run history keeps: `MAGE_SERVICE_SHARED_OUTPUT_MB`
/// (16).
pub fn shared_output_bytes() -> u64 {
    std::env::var("MAGE_SERVICE_SHARED_OUTPUT_MB")
        .ok()
        .and_then(|v| v.trim().parse::<u64>().ok())
        .unwrap_or(16)
        * 1024
        * 1024
}

#[cfg(test)]
mod tests {
    use super::*;

    fn pipeline(types: &Value) -> mage_service_core::manifest::Pipeline {
        serde_json::from_value(json!({
            "uuid": "report", "name": "report", "max_concurrent_runs": 1, "blocks": [],
            "variables": {"top": 10},
            "variable_types": types,
        }))
        .expect("a pipeline")
    }

    fn vars(value: Value) -> Map<String, Value> {
        match value {
            Value::Object(map) => map,
            other => panic!("expected an object, got {other}"),
        }
    }

    #[test]
    fn a_wrong_value_refuses_the_run_naming_it() {
        let report = pipeline(&json!({"region": {"type": "choice", "values": ["eu", "us"]}}));
        let refused = typed_variables(&report, &vars(json!({"region": "asia"})));
        assert!(
            matches!(&refused, Err(AdmissionError::InvalidVariables(m))
                if m == "Variable region (choice): 'asia' is not one of eu, us."),
            "{refused:?}"
        );
    }

    #[test]
    fn declared_values_get_their_types_and_others_pass() {
        let report = pipeline(&json!({"top": {"type": "integer", "max": 50}}));
        let typed =
            typed_variables(&report, &vars(json!({"top": "3", "note": "x"}))).expect("typed");
        assert_eq!(typed["top"], json!(3), "top should be the integer 3");
        assert_eq!(
            typed["note"],
            json!("x"),
            "undeclared variables pass as they are"
        );
        // The pipeline's own default is checked too, without being added to the run's.
        let typed = typed_variables(&report, &Map::new()).expect("the default fits");
        assert!(typed.is_empty(), "{typed:?}");
    }

    #[test]
    fn a_pipeline_without_types_takes_any_value() {
        let report = pipeline(&json!({}));
        let typed = typed_variables(&report, &vars(json!({"region": "asia"}))).expect("as is");
        assert_eq!(typed["region"], json!("asia"));
    }
}
