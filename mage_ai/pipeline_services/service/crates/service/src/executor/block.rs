//! One block with its retries and timeout, on a warm worker or in its own process.

use super::{
    Arc, Attempt, Block, BlockFailure, BlockOutcome, BlockStatus, CancellationToken, Duration,
    Kind, Language, Map, Outcome, PathBuf, PythonPool, Ran, RunLog, Service, Span, SpanContext,
    Value, WorkerError, json, output_records, python_input, read_result, rendered_io_config,
    run_rust_binary, rust_failure, rust_inputs, sanitize, test_failures, worker_block,
};

pub(crate) struct BlockTask {
    pub(crate) service: Arc<Service>,
    pub(crate) block: Block,
    pub(crate) pipeline_uuid: String,
    pub(crate) run_id: String,
    pub(crate) output_dir: PathBuf,
    pub(crate) log: RunLog,
    pub(crate) kwargs: Arc<Map<String, Value>>,
    pub(crate) inputs: Vec<Vec<Value>>,
    pub(crate) cancel: CancellationToken,
    /// The run's span: each attempt is a span under it.
    pub(crate) trace: Option<SpanContext>,
    /// The run's checkpoints folder: blocks keep progress there across their attempts.
    pub(crate) checkpoints: PathBuf,
    /// The tables a SQL block's last attempt read and wrote, from the worker, for lineage.
    pub(crate) tables: std::sync::Mutex<Option<Value>>,
}

/// An attempt's span, with the attributes every block attempt has.
pub(crate) fn attempt_span(
    trace: Option<SpanContext>,
    name: String,
    blocks: &[&Block],
    attempt: u32,
) -> Span {
    if trace.is_none() {
        return Span::default();
    }
    let mut span = Span::start(name, Kind::Internal, trace);
    span.set("mage.attempt", attempt);
    if let [block] = blocks {
        span.set("mage.block", block.uuid.clone());
        span.set("mage.block.language", block.language.as_str());
    } else {
        let uuids: Vec<&str> = blocks.iter().map(|b| b.uuid.as_str()).collect();
        span.set("mage.blocks", uuids.join(","));
    }
    span
}

impl BlockTask {
    pub(crate) async fn run(self) -> BlockOutcome {
        let attempts = self.block.retry.retries + 1;
        let mut last_error = String::new();
        for attempt in 1..=attempts {
            if self.cancel.is_cancelled() {
                break;
            }
            let (ran, started) = match self.attempt(attempt, attempts).await {
                Ok(ran) => ran,
                Err(message) => {
                    last_error = message;
                    break;
                }
            };
            match ran {
                Ok(Ran::Skipped(reason)) => return self.skipped(&reason),
                Ok(Ran::Outputs(records)) => match self.completed(records, started).await {
                    Ok(outcome) => return outcome,
                    // The same data breaks the same rules on every attempt.
                    Err(message) => {
                        last_error = message;
                        break;
                    }
                },
                Err(failure) => {
                    let retryable = failure.retryable;
                    last_error = self.failed_attempt(failure, started);
                    if !retryable || attempt == attempts || self.cancel.is_cancelled() {
                        break;
                    }
                    let delay = self.block.retry.delay(attempt + 1);
                    self.log.info(
                        Some(&self.block.uuid),
                        &format!("Retrying in {delay:.1} s."),
                    );
                    tokio::select! {
                        () = tokio::time::sleep(Duration::from_secs_f64(delay)) => {}
                        () = self.cancel.cancelled() => break,
                    }
                }
            }
        }
        self.ended(last_error)
    }

    /// One attempt, with its block run started, its span and its lineage, and when it
    /// started; Err when its output folder cannot be made.
    async fn attempt(
        &self,
        attempt: u32,
        attempts: u32,
    ) -> Result<(Result<Ran, BlockFailure>, std::time::Instant), String> {
        let _ = self
            .service
            .ledger
            .start_block(&self.run_id, &self.block.uuid, attempt);
        if attempt > 1 {
            self.log.info(
                Some(&self.block.uuid),
                &format!("Attempt {attempt} of {attempts}."),
            );
        }
        let _ = std::fs::remove_dir_all(&self.output_dir);
        std::fs::create_dir_all(&self.output_dir)
            .map_err(|error| format!("could not create {}: {error}", self.output_dir.display()))?;
        let started = std::time::Instant::now();
        let mut span = attempt_span(
            self.trace,
            format!("block {}", self.block.uuid),
            &[&self.block],
            attempt,
        );
        let lineage = Attempt::start(
            &self.pipeline_uuid,
            &self.run_id,
            &self.block.uuid,
            self.block.language.as_str(),
            &self.block.upstream,
        );
        let ran = self.run_once(span.traceparent()).await;
        match &ran {
            Ok(Ran::Skipped(reason)) => span.set("mage.block.skipped", reason.clone()),
            Ok(Ran::Outputs(records)) => span.set(
                "mage.outputs",
                i64::try_from(records.len()).unwrap_or(i64::MAX),
            ),
            Err(failure) => span.fail(&failure.message),
        }
        span.end();
        if let Some(lineage) = lineage {
            self.finish_lineage(lineage, &ran);
        }
        Ok((ran, started))
    }

    /// The attempt's lineage event: its outputs and the tables it read and wrote, FAIL or
    /// ABORT.
    fn finish_lineage(&self, lineage: Attempt, ran: &Result<Ran, BlockFailure>) {
        let tables = self
            .tables
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .take();
        let dir = &self.output_dir;
        match ran {
            Ok(Ran::Outputs(records)) => {
                lineage.finish(Outcome::Complete, None, records, dir, tables.as_ref());
            }
            Ok(Ran::Skipped(_)) => lineage.finish(Outcome::Complete, None, &[], dir, None),
            Err(_) if self.cancel.is_cancelled() => {
                lineage.finish(Outcome::Abort, None, &[], dir, None);
            }
            Err(failure) => {
                lineage.finish(Outcome::Fail, Some(&failure.message), &[], dir, None);
            }
        }
    }

    /// A conditional block whose condition did not hold.
    fn skipped(&self, reason: &str) -> BlockOutcome {
        let _ = self.service.ledger.finish_block(
            &self.run_id,
            &self.block.uuid,
            BlockStatus::ConditionFailed,
            Some(reason),
            &[],
        );
        self.log
            .info(Some(&self.block.uuid), &format!("Skipped: {reason}"));
        BlockOutcome {
            block: self.block.uuid.clone(),
            result: Ok(Vec::new()),
            cancelled: false,
            skipped: true,
        }
    }

    /// The block's outputs, checked against its contract and its blocking monitors, then
    /// kept; Err with what broke a rule.
    async fn completed(
        &self,
        records: Vec<Value>,
        started: std::time::Instant,
    ) -> Result<BlockOutcome, String> {
        let checked = match crate::contract::check_blocking(
            &self.block,
            &records,
            &self.output_dir,
            &self.log,
        )
        .await
        {
            Ok(()) => {
                crate::monitor::check_blocking(
                    self.service.clone(),
                    &self.pipeline_uuid,
                    &self.block,
                    &records,
                    &self.output_dir,
                    &self.log,
                    &self.run_id,
                )
                .await
            }
            failed => failed,
        };
        if let Err(message) = checked {
            self.service.observe_block(
                &self.pipeline_uuid,
                &self.block.uuid,
                started.elapsed(),
                false,
            );
            self.log.error(Some(&self.block.uuid), &message);
            return Err(message);
        }
        let _ = self.service.ledger.finish_block(
            &self.run_id,
            &self.block.uuid,
            BlockStatus::Completed,
            None,
            &records,
        );
        // Done: its progress is not resumed again.
        let _ = std::fs::remove_dir_all(self.checkpoints.join(sanitize(&self.block.uuid)));
        self.service
            .keep_outputs(&self.run_id, &self.block.uuid, &records);
        self.log.info(
            Some(&self.block.uuid),
            &format!(
                "Completed in {:.2} s with {} output{}.",
                started.elapsed().as_secs_f64(),
                records.len(),
                if records.len() == 1 { "" } else { "s" }
            ),
        );
        self.service.observe_block(
            &self.pipeline_uuid,
            &self.block.uuid,
            started.elapsed(),
            true,
        );
        Ok(BlockOutcome {
            block: self.block.uuid.clone(),
            result: Ok(records),
            cancelled: false,
            skipped: false,
        })
    }

    /// Logs a failed attempt with its details; its message.
    fn failed_attempt(&self, failure: BlockFailure, started: std::time::Instant) -> String {
        self.service.observe_block(
            &self.pipeline_uuid,
            &self.block.uuid,
            started.elapsed(),
            false,
        );
        let mut text = failure.message.clone();
        if !failure.details.is_empty() {
            text.push('\n');
            text.push_str(failure.details.trim_end());
        }
        self.log.error(Some(&self.block.uuid), &text);
        failure.message
    }

    /// The block run cancelled, or failed with the last attempt's error.
    fn ended(&self, last_error: String) -> BlockOutcome {
        let cancelled = self.cancel.is_cancelled();
        let (status, error) = if cancelled {
            (BlockStatus::Cancelled, "the run was cancelled".to_string())
        } else {
            (BlockStatus::Failed, last_error)
        };
        let _ = self.service.ledger.finish_block(
            &self.run_id,
            &self.block.uuid,
            status,
            Some(&error),
            &[],
        );
        BlockOutcome {
            block: self.block.uuid.clone(),
            result: Err(error),
            cancelled,
            skipped: false,
        }
    }

    async fn run_once(&self, traceparent: Option<String>) -> Result<Ran, BlockFailure> {
        let timeout = self.block.timeout_seconds.map(Duration::from_secs);
        let pool = || {
            self.service.python_for(&self.block).ok_or_else(|| {
                BlockFailure::fatal(match &self.block.python_worker {
                    Some(alias) => format!("this image has no Python worker {alias}"),
                    None => "this image has no Python runtime for Python, R and SQL blocks or \
                             for conditional blocks"
                        .to_string(),
                })
            })
        };
        match self.block.language {
            // The Python worker runs R and SQL blocks too, and checks their conditions in
            // the same request.
            Language::Python | Language::R | Language::Sql => {
                self.run_python(pool()?, timeout, false, traceparent.as_deref())
                    .await
            }
            Language::Window | Language::Lookup | Language::Pattern => {
                Err(BlockFailure::fatal(format!(
                    "a {} block runs in a stream, not in a pipeline run",
                    self.block.language.as_str()
                )))
            }
            Language::Rust => {
                if !self.block.conditions.is_empty()
                    && let Ran::Skipped(reason) = self
                        .run_python(pool()?, timeout, true, traceparent.as_deref())
                        .await?
                {
                    return Ok(Ran::Skipped(reason));
                }
                self.run_rust(timeout, traceparent.as_deref())
                    .await
                    .map(Ran::Outputs)
            }
        }
    }

    /// Runs the block in the Python worker, or with `conditions_only` only checks its
    /// conditions.
    async fn run_python(
        &self,
        pool: &Arc<PythonPool>,
        timeout: Option<Duration>,
        conditions_only: bool,
        traceparent: Option<&str>,
    ) -> Result<Ran, BlockFailure> {
        let inputs: Vec<Value> = self
            .inputs
            .iter()
            .map(|records| python_input(records))
            .collect();
        let mut request = json!({
            "block": worker_block(&self.service, &self.block, &self.pipeline_uuid),
            "inputs": inputs,
            "kwargs": *self.kwargs,
            "output_dir": self.output_dir,
            "run_tests": true,
            "conditions_only": conditions_only,
        });
        if let Some(traceparent) = traceparent {
            request["traceparent"] = json!(traceparent);
        }
        request["checkpoint_root"] = json!(self.checkpoints);
        let reply = pool
            .run(
                request,
                self.log.clone(),
                &self.block.uuid,
                timeout,
                &self.cancel,
            )
            .await
            .map_err(|error| match error {
                WorkerError::Cancelled => BlockFailure::fatal("the run was cancelled"),
                other => BlockFailure::retryable(other.to_string()),
            })?;
        if reply.get("ok").and_then(Value::as_bool) == Some(true) {
            if let Some(reason) = reply.get("skipped").and_then(Value::as_str) {
                return Ok(Ran::Skipped(reason.to_string()));
            }
            if let Some(tables) = reply.get("datasets") {
                *self
                    .tables
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner) = Some(tables.clone());
            }
            return Ok(Ran::Outputs(
                reply
                    .get("outputs")
                    .and_then(Value::as_array)
                    .cloned()
                    .unwrap_or_default(),
            ));
        }
        let error = reply.get("error").cloned().unwrap_or(Value::Null);
        let phase = error.get("phase").and_then(Value::as_str).unwrap_or("run");
        let message = error
            .get("message")
            .and_then(Value::as_str)
            .unwrap_or("the block failed");
        let details = error
            .get("details")
            .and_then(Value::as_str)
            .unwrap_or("")
            .to_string();
        // Code that does not load fails the same way on every attempt.
        let retryable = phase != "load";
        Err(BlockFailure {
            message: message.to_string(),
            details,
            retryable,
        })
    }

    async fn run_rust(
        &self,
        timeout: Option<Duration>,
        traceparent: Option<&str>,
    ) -> Result<Vec<Value>, BlockFailure> {
        let binary = self
            .block
            .binary
            .as_ref()
            .map(|b| self.service.service_dir.join(b))
            .ok_or_else(|| BlockFailure::fatal("this Rust block has no binary"))?;
        let inputs = rust_inputs(&self.block, &self.inputs)?;
        let job = json!({
            "api_version": 1,
            "block_uuid": self.block.uuid,
            "block_type": self.block.block_type.as_str(),
            "pipeline_uuid": self.pipeline_uuid,
            "inputs": inputs,
            "variables": *self.kwargs,
            "output_dir": ".",
            // Audit records of the block's scores name its code (mage::models::audit).
            "block_sha256": self.block.sha256,
            // A resident program started before this attempt: the job says it.
            "traceparent": traceparent,
            "checkpoint_dir": self.checkpoints.join(sanitize(&self.block.uuid)),
        });
        std::fs::write(self.output_dir.join("job.json"), job.to_string())
            .map_err(|e| BlockFailure::retryable(format!("could not write the job: {e}")))?;
        let mut env: Vec<(String, String)> = self
            .block
            .entry
            .iter()
            .map(|entry| ("MAGE_BLOCK".to_string(), entry.clone()))
            .collect();
        if let Some(traceparent) = traceparent {
            env.push(("TRACEPARENT".to_string(), traceparent.to_string()));
        }
        let status = match (&self.service.residents, &self.block.entry) {
            (Some(residents), Some(entry)) => {
                residents
                    .run(
                        &self.service,
                        &binary,
                        &self.output_dir,
                        Some(entry),
                        rendered_io_config(&self.service, self.block.io_config.as_ref()),
                        &self.log,
                        &self.block.uuid,
                        timeout,
                        &self.cancel,
                    )
                    .await?
            }
            _ => {
                run_rust_binary(
                    &self.service,
                    &binary,
                    &self.output_dir,
                    env,
                    self.block.io_config.as_ref(),
                    &self.log,
                    &self.block.uuid,
                    timeout,
                    &self.cancel,
                )
                .await?
            }
        };
        let result_path = self.output_dir.join("result.json");
        if status.success() && result_path.exists() {
            let result = read_result(&result_path)?;
            test_failures(&result)?;
            return Ok(output_records(&result, &self.output_dir));
        }
        Err(rust_failure(&self.output_dir, status).0)
    }
}
