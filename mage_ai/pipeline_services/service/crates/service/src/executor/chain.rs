//! A chain of blocks run as one task: one R session, one Rust program, or compiled SQL.

use super::{
    Arc, Attempt, Block, BlockFailure, BlockOutcome, BlockStatus, CancellationToken,
    ChainBlockResult, ChainKind, Duration, HashMap, Map, Outcome, PathBuf, RunLog, Service,
    SpanContext, Value, WorkerError, attempt_span, chain_block_message, json, keep_outputs,
    kept_outputs, output_records, python_input, read_result, rendered_io_config, run_rust_binary,
    rust_failure, rust_inputs, sanitize, test_failures, worker_block,
};

/// A chain of Rust blocks (`rust_chains`) run as one process. Every block keeps its block
/// run: the chain's attempts start them all, and each finishes with its own time.
/// A chain attempt: the last block's outputs and each block's part, or the failure and the
/// block it names.
pub(crate) type ChainOutcome =
    Result<(Vec<Value>, Vec<ChainBlockResult>), (BlockFailure, Option<String>)>;

/// A failed attempt, counted against its block: the block, its retry settings and how
/// often it failed.
struct FailedAttempt {
    block: String,
    settings: mage_service_core::manifest::Retry,
    failed_times: u32,
    message: String,
}

pub(crate) struct ChainTask {
    pub(crate) service: Arc<Service>,
    pub(crate) kind: ChainKind,
    pub(crate) blocks: Vec<Block>,
    pub(crate) pipeline_uuid: String,
    pub(crate) run_id: String,
    pub(crate) output_dir: PathBuf,
    pub(crate) log: RunLog,
    pub(crate) kwargs: Arc<Map<String, Value>>,
    pub(crate) inputs: Vec<Vec<Value>>,
    pub(crate) cancel: CancellationToken,
    pub(crate) trace: Option<SpanContext>,
    pub(crate) checkpoints: PathBuf,
}

impl ChainTask {
    pub(crate) async fn run(self) -> BlockOutcome {
        let head = &self.blocks[0];
        // A failed block retries with its own settings; the chain runs again from its
        // first block, since the outputs in between are not kept.
        let attempts: u32 = self.blocks.iter().map(|b| b.retry.retries + 1).sum();
        let mut failures: HashMap<String, u32> = HashMap::new();
        let timeout = self
            .blocks
            .iter()
            .map(|b| b.timeout_seconds)
            .sum::<Option<u64>>()
            .map(Duration::from_secs);
        self.announce();
        let mut failure: (String, Option<String>) = (String::new(), None);
        for attempt in 1..=attempts {
            if self.cancel.is_cancelled() {
                break;
            }
            if attempt > 1 {
                self.log.info(
                    Some(&head.uuid),
                    &format!("Attempt {attempt} of {attempts} of the chain."),
                );
            }
            let (ran, chain_started) = match self.attempt(attempt, timeout).await {
                Ok(ran) => ran,
                Err(message) => {
                    failure = (message, None);
                    break;
                }
            };
            match ran {
                Ok((records, seconds)) => {
                    return self.completed(records, &seconds, chain_started);
                }
                Err((block_failure, block)) => {
                    let retryable = block_failure.retryable;
                    let retry = self.failed_attempt(block_failure, block.as_deref(), &mut failures);
                    failure = (retry.message, block);
                    if !retryable
                        || retry.failed_times > retry.settings.retries
                        || attempt == attempts
                        || self.cancel.is_cancelled()
                    {
                        break;
                    }
                    let delay = retry.settings.delay(retry.failed_times + 1);
                    self.log.info(
                        Some(&retry.block),
                        &format!("Retrying the chain in {delay:.1} s."),
                    );
                    tokio::select! {
                        () = tokio::time::sleep(Duration::from_secs_f64(delay)) => {}
                        () = self.cancel.cancelled() => break,
                    }
                }
            }
        }
        if self.cancel.is_cancelled() {
            return self.cancelled();
        }
        self.failed(failure)
    }

    /// Says which blocks run together, and how.
    fn announce(&self) {
        self.log.info(
            Some(&self.blocks[0].uuid),
            &format!(
                "Runs with {} as one {} of {} blocks.",
                self.blocks[1..]
                    .iter()
                    .map(|b| b.uuid.as_str())
                    .collect::<Vec<_>>()
                    .join(", "),
                match self.kind {
                    ChainKind::Rust => "compiled Rust chain",
                    ChainKind::Worker => "chain in one process",
                },
                self.blocks.len()
            ),
        );
    }

    /// One attempt of the chain, with its block runs started, its span and its lineage, and
    /// when it started; Err when its output folder cannot be made.
    async fn attempt(
        &self,
        attempt: u32,
        timeout: Option<Duration>,
    ) -> Result<(ChainOutcome, chrono::DateTime<chrono::Utc>), String> {
        let head = &self.blocks[0];
        for block in &self.blocks {
            let _ = self
                .service
                .ledger
                .start_block(&self.run_id, &block.uuid, attempt);
        }
        let _ = std::fs::remove_dir_all(&self.output_dir);
        std::fs::create_dir_all(&self.output_dir)
            .map_err(|error| format!("could not create {}: {error}", self.output_dir.display()))?;
        let started = crate::ledger::now();
        let members: Vec<&Block> = self.blocks.iter().collect();
        let mut span = attempt_span(
            self.trace,
            format!("chain {}", head.uuid),
            &members,
            attempt,
        );
        let lineage: Vec<Option<Attempt>> = self
            .blocks
            .iter()
            .map(|b| {
                Attempt::start(
                    &self.pipeline_uuid,
                    &self.run_id,
                    &b.uuid,
                    b.language.as_str(),
                    &b.upstream,
                )
            })
            .collect();
        let ran = self.run_once(timeout, span.traceparent()).await;
        self.finish_lineage(lineage, &ran);
        match &ran {
            Ok((records, _)) => span.set(
                "mage.outputs",
                i64::try_from(records.len()).unwrap_or(i64::MAX),
            ),
            Err((failure, block)) => {
                if let Some(block) = block {
                    span.set("mage.block", block.clone());
                }
                span.fail(&failure.message);
            }
        }
        span.end();
        Ok((ran, started))
    }

    /// Finishes every block run of a chain that completed, each with its part of the
    /// chain's time and its outputs.
    fn completed(
        &self,
        records: Vec<Value>,
        seconds: &[ChainBlockResult],
        chain_started: chrono::DateTime<chrono::Utc>,
    ) -> BlockOutcome {
        let tail = &self.blocks[self.blocks.len() - 1];
        let chain_finished = crate::ledger::now();
        // The spans follow one another with the times the chain measured, laid back from
        // the chain's end; the first block starts with the chain, so it carries the
        // worker's start-up and the input reads, and the spans add up to the chain's time.
        let mut starts = vec![chain_started; self.blocks.len()];
        let mut boundary = chain_finished;
        for position in (1..self.blocks.len()).rev() {
            let part = seconds.get(position).map_or(0.0, |p| p.seconds);
            boundary = (boundary
                - chrono::Duration::microseconds(mage_num::f64_to_i64(part * 1e6)))
            .max(chain_started);
            starts[position] = boundary;
        }
        for (position, block) in self.blocks.iter().enumerate() {
            let last = position + 1 == self.blocks.len();
            let part = seconds.get(position).cloned().unwrap_or_default();
            let (elapsed, planned) = (part.seconds, part.planned);
            // The block whose computation ran this block's query too.
            let computed_in = self.blocks[position..]
                .iter()
                .zip(&seconds[position.min(seconds.len())..])
                .find(|(_, part)| !part.planned)
                .map_or(tail.uuid.as_str(), |(b, _)| b.uuid.as_str());
            let block_finished = if last {
                chain_finished
            } else {
                starts[position + 1]
            };
            let outputs = if last { &records } else { &part.outputs };
            let _ = self.service.ledger.finish_chained_block(
                &self.run_id,
                &block.uuid,
                starts[position],
                block_finished,
                outputs,
            );
            let _ = std::fs::remove_dir_all(self.checkpoints.join(sanitize(&block.uuid)));
            self.service
                .keep_outputs(&self.run_id, &block.uuid, outputs);
            let message = if planned {
                format!("Planned in the compiled chain; its work ran with {computed_in}.")
            } else {
                chain_block_message(
                    elapsed,
                    position,
                    (block_finished - starts[position]).num_microseconds(),
                )
            };
            self.log.info(Some(&block.uuid), &message);
            self.service.observe_block(
                &self.pipeline_uuid,
                &block.uuid,
                Duration::from_secs_f64(elapsed),
                true,
            );
        }
        BlockOutcome {
            block: tail.uuid.clone(),
            result: Ok(records),
            cancelled: false,
            skipped: false,
        }
    }

    /// Logs a failed attempt and counts it against the block that failed.
    fn failed_attempt(
        &self,
        failure: BlockFailure,
        block: Option<&str>,
        failures: &mut HashMap<String, u32>,
    ) -> FailedAttempt {
        let head = &self.blocks[0];
        let failed = block.unwrap_or(&head.uuid).to_string();
        self.service
            .observe_block(&self.pipeline_uuid, &failed, Duration::ZERO, false);
        let mut text = failure.message.clone();
        if !failure.details.is_empty() {
            text.push('\n');
            text.push_str(failure.details.trim_end());
        }
        self.log.error(Some(&failed), &text);
        let settings = self
            .blocks
            .iter()
            .find(|b| b.uuid == failed)
            .unwrap_or(head)
            .retry
            .clone();
        let failed_times = failures.entry(failed.clone()).or_insert(0);
        *failed_times += 1;
        FailedAttempt {
            failed_times: *failed_times,
            block: failed,
            settings,
            message: failure.message,
        }
    }

    /// Every block run cancelled.
    fn cancelled(&self) -> BlockOutcome {
        for block in &self.blocks {
            let _ = self.service.ledger.finish_block(
                &self.run_id,
                &block.uuid,
                BlockStatus::Cancelled,
                Some("the run was cancelled"),
                &[],
            );
        }
        BlockOutcome {
            block: self.blocks[0].uuid.clone(),
            result: Err("the run was cancelled".into()),
            cancelled: true,
            skipped: false,
        }
    }

    /// The blocks before the one that failed returned; the run marks the ones after it
    /// `upstream_failed`.
    fn failed(&self, (message, block): (String, Option<String>)) -> BlockOutcome {
        let failed = block.unwrap_or_else(|| self.blocks[0].uuid.clone());
        for block in &self.blocks {
            if block.uuid == failed {
                let _ = self.service.ledger.finish_block(
                    &self.run_id,
                    &block.uuid,
                    BlockStatus::Failed,
                    Some(&message),
                    &[],
                );
                break;
            }
            let _ = self.service.ledger.finish_block(
                &self.run_id,
                &block.uuid,
                BlockStatus::Completed,
                None,
                &[],
            );
        }
        BlockOutcome {
            block: failed,
            result: Err(message),
            cancelled: false,
            skipped: false,
        }
    }

    /// Each member's lineage events: its outputs when the chain completed, FAIL for the
    /// block that failed and ABORT for the others.
    fn finish_lineage(&self, lineage: Vec<Option<Attempt>>, ran: &ChainOutcome) {
        let last = self.blocks.len() - 1;
        for (position, attempt) in lineage.into_iter().enumerate() {
            let Some(attempt) = attempt else { continue };
            match ran {
                Ok((records, parts)) => {
                    let outputs = if position == last {
                        records.as_slice()
                    } else {
                        parts
                            .get(position)
                            .map_or(&[][..], |p| p.outputs.as_slice())
                    };
                    let tables = parts.get(position).and_then(|p| p.tables.as_ref());
                    attempt.finish(Outcome::Complete, None, outputs, &self.output_dir, tables);
                }
                Err((failure, block)) => {
                    let failed = block.as_deref() == Some(self.blocks[position].uuid.as_str())
                        || (block.is_none() && position == 0);
                    if failed && !self.cancel.is_cancelled() {
                        attempt.finish(
                            Outcome::Fail,
                            Some(&failure.message),
                            &[],
                            &self.output_dir,
                            None,
                        );
                    } else {
                        attempt.finish(Outcome::Abort, None, &[], &self.output_dir, None);
                    }
                }
            }
        }
    }

    async fn run_once(
        &self,
        timeout: Option<Duration>,
        traceparent: Option<String>,
    ) -> ChainOutcome {
        match self.kind {
            ChainKind::Rust => self.run_rust_chain(timeout, traceparent).await,
            ChainKind::Worker => self.run_worker_chain(timeout, traceparent).await,
        }
    }

    async fn run_worker_chain(
        &self,
        timeout: Option<Duration>,
        traceparent: Option<String>,
    ) -> ChainOutcome {
        let head = &self.blocks[0];
        // A chain's blocks share their worker: chains split where it changes.
        let pool = self.service.python_for(head).ok_or_else(|| {
            (
                BlockFailure::fatal(
                    "this image has no Python runtime for Python, R and SQL blocks",
                ),
                None,
            )
        })?;
        let chain: Vec<Value> = self
            .blocks
            .iter()
            .map(|b| worker_block(&self.service, b, &self.pipeline_uuid))
            .collect();
        let request = json!({
            "block": chain[0],
            "chain": chain,
            "keep_outputs": keep_outputs(),
            "inputs": self.inputs.iter().map(|r| python_input(r)).collect::<Vec<_>>(),
            "kwargs": *self.kwargs,
            "output_dir": self.output_dir,
            "run_tests": true,
            "traceparent": traceparent,
            "checkpoint_root": self.checkpoints,
        });
        let reply = pool
            .run(request, self.log.clone(), &head.uuid, timeout, &self.cancel)
            .await
            .map_err(|error| match error {
                WorkerError::Cancelled => (BlockFailure::fatal("the run was cancelled"), None),
                other => (BlockFailure::retryable(other.to_string()), None),
            })?;
        if reply.get("ok").and_then(Value::as_bool) == Some(true) {
            let seconds = reply
                .get("blocks")
                .and_then(Value::as_array)
                .map(|blocks| {
                    blocks
                        .iter()
                        .map(|b| ChainBlockResult {
                            seconds: b.get("seconds").and_then(Value::as_f64).unwrap_or(0.0),
                            planned: false,
                            outputs: b
                                .get("outputs")
                                .and_then(Value::as_array)
                                .cloned()
                                .unwrap_or_default(),
                            tables: b.get("datasets").cloned(),
                        })
                        .collect()
                })
                .unwrap_or_default();
            let outputs = reply
                .get("outputs")
                .and_then(Value::as_array)
                .cloned()
                .unwrap_or_default();
            return Ok((outputs, seconds));
        }
        let error = reply.get("error").cloned().unwrap_or(Value::Null);
        let phase = error.get("phase").and_then(Value::as_str).unwrap_or("run");
        let block = error
            .get("block_uuid")
            .and_then(Value::as_str)
            .map(str::to_string);
        Err((
            BlockFailure {
                message: error
                    .get("message")
                    .and_then(Value::as_str)
                    .unwrap_or("the block failed")
                    .to_string(),
                details: error
                    .get("details")
                    .and_then(Value::as_str)
                    .unwrap_or("")
                    .to_string(),
                retryable: phase != "load",
            },
            block,
        ))
    }

    async fn run_rust_chain(
        &self,
        timeout: Option<Duration>,
        traceparent: Option<String>,
    ) -> ChainOutcome {
        let head = &self.blocks[0];
        let binary = head
            .binary
            .as_ref()
            .map(|b| self.service.service_dir.join(b))
            .ok_or_else(|| (BlockFailure::fatal("this Rust block has no binary"), None))?;
        let inputs = rust_inputs(head, &self.inputs).map_err(|f| (f, None))?;
        let steps: Vec<Value> = self
            .blocks
            .iter()
            .map(|b| {
                json!({
                    "block_uuid": b.uuid,
                    "block_type": b.block_type.as_str(),
                    "entry": b.entry,
                    "keep_output": keep_outputs(),
                    "block_sha256": b.sha256,
                    "checkpoint_dir": self.checkpoints.join(sanitize(&b.uuid)),
                })
            })
            .collect();
        let job = json!({
            "api_version": 1,
            "block_uuid": head.uuid,
            "block_type": head.block_type.as_str(),
            "pipeline_uuid": self.pipeline_uuid,
            "inputs": inputs,
            "variables": *self.kwargs,
            "output_dir": ".",
            "chain": steps,
            "block_sha256": head.sha256,
            "traceparent": traceparent,
        });
        std::fs::write(self.output_dir.join("job.json"), job.to_string()).map_err(|e| {
            (
                BlockFailure::retryable(format!("could not write the job: {e}")),
                None,
            )
        })?;
        let profile = self.blocks.iter().find_map(|b| b.io_config.as_ref());
        let status = match &self.service.residents {
            Some(residents) => {
                residents
                    .run(
                        &self.service,
                        &binary,
                        &self.output_dir,
                        None,
                        rendered_io_config(&self.service, profile),
                        &self.log,
                        &head.uuid,
                        timeout,
                        &self.cancel,
                    )
                    .await
            }
            None => {
                run_rust_binary(
                    &self.service,
                    &binary,
                    &self.output_dir,
                    [("MAGE_CHAIN".to_string(), "1".to_string())]
                        .into_iter()
                        .chain(traceparent.map(|t| ("TRACEPARENT".to_string(), t)))
                        .collect(),
                    profile,
                    &self.log,
                    &head.uuid,
                    timeout,
                    &self.cancel,
                )
                .await
            }
        }
        .map_err(|f| (f, None))?;
        let result_path = self.output_dir.join("result.json");
        if status.success() && result_path.exists() {
            let result = read_result(&result_path).map_err(|f| (f, None))?;
            test_failures(&result).map_err(|f| (f, None))?;
            let kept = kept_outputs(&result, &self.output_dir);
            let seconds = result
                .get("blocks")
                .and_then(Value::as_array)
                .map(|blocks| {
                    blocks
                        .iter()
                        .zip(kept.into_iter().chain(std::iter::repeat(Vec::new())))
                        .map(|(b, outputs)| ChainBlockResult {
                            seconds: b.get("seconds").and_then(Value::as_f64).unwrap_or(0.0),
                            planned: b.get("planned").and_then(Value::as_bool).unwrap_or(false),
                            outputs,
                            // Rust blocks name no tables.
                            tables: None,
                        })
                        .collect()
                })
                .unwrap_or_default();
            return Ok((output_records(&result, &self.output_dir), seconds));
        }
        Err(rust_failure(&self.output_dir, status))
    }
}
