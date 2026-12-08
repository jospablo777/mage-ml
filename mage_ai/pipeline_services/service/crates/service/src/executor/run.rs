//! A pipeline run: its blocks in dependency order, independent branches at the same time,
//! and what a failed block does to the blocks after it.

use super::{
    Arc, Block, BlockStatus, BlockTask, CancellationToken, ChainTask, Duration, HashMap, HashSet,
    JoinSet, Kind, Map, Outcome, Path, Pipeline, RunLog, RunStatus, Service, Span, SpanContext,
    Value, block_chains, sanitize,
};
use std::sync::Mutex;

/// One block's outcome after all its attempts.
pub(crate) struct BlockOutcome {
    pub(crate) block: String,
    pub(crate) result: Result<Vec<Value>, String>,
    /// The block stopped because the run was cancelled, not because it failed.
    pub(crate) cancelled: bool,
    /// A condition returned False, so the block did not run; its result is empty.
    pub(crate) skipped: bool,
}

/// What a block attempt did: ran and gave outputs, or was skipped by a condition.
pub(crate) enum Ran {
    Outputs(Vec<Value>),
    Skipped(String),
}

pub async fn execute_run(service: Arc<Service>, run_id: String, cancel: CancellationToken) {
    let detail = match service.ledger.run(&run_id) {
        Ok(Some(detail)) => detail,
        Ok(None) => return,
        Err(error) => {
            crate::log::error(&format!("run {run_id}: {error}"));
            return;
        }
    };
    let Some(pipeline) = service.manifest.pipeline(&detail.run.pipeline).cloned() else {
        let _ = service.ledger.finish_run(
            &run_id,
            RunStatus::Failed,
            Some("The service has no pipeline with this id."),
        );
        return;
    };
    let run_dir = service.run_dir(&run_id);
    let log = match RunLog::create(&run_dir.join("run.log"), &run_id) {
        Ok(log) => match &service.shared_logs {
            Some(shared) => log.with_sink(shared.clone()),
            None => log,
        },
        Err(error) => {
            let message = format!(
                "Could not create the run directory {}: {error}",
                run_dir.display()
            );
            let _ = service
                .ledger
                .finish_run(&run_id, RunStatus::Failed, Some(&message));
            crate::log::error(&message);
            return;
        }
    };
    log.info(
        None,
        &format!(
            "Run {run_id} of {} started ({}).",
            pipeline.uuid, detail.run.source
        ),
    );
    let kwargs = Arc::new(service.block_kwargs(&pipeline, &detail.run, &detail.variables));
    let mut span = Span::start(
        format!("run {}", pipeline.uuid),
        Kind::Internal,
        service.take_trace_parent(&run_id),
    );
    span.set("mage.pipeline", pipeline.uuid.clone());
    span.set("mage.run_id", run_id.clone());
    span.set("mage.run.source", detail.run.source.clone());
    crate::lineage::pipeline_run(&pipeline.uuid, &run_id, None);

    let run_future = async {
        match &pipeline.integration {
            Some(integration) => {
                super::integration::run_streams(
                    &service,
                    &pipeline,
                    integration,
                    &run_id,
                    &run_dir,
                    &kwargs,
                    &log,
                    &cancel,
                )
                .await
            }
            None => {
                run_blocks(
                    &service,
                    &pipeline,
                    &run_id,
                    &run_dir,
                    &log,
                    kwargs,
                    &cancel,
                    span.context(),
                )
                .await
            }
        }
    };
    let outcome = match pipeline.run_timeout_seconds {
        Some(seconds) => {
            if let Ok(outcome) =
                tokio::time::timeout(Duration::from_secs(seconds), run_future).await
            {
                outcome
            } else {
                cancel.cancel();
                Err((
                    RunStatus::Failed,
                    format!("The run took longer than its {seconds} s timeout and was stopped."),
                ))
            }
        }
        None => run_future.await,
    };
    let (status, error) = match outcome {
        Ok(()) => (RunStatus::Completed, None),
        Err((status, message)) => (status, Some(message)),
    };
    span.set("mage.run.status", status.as_str());
    if let Some(message) = &error {
        span.fail(message);
    }
    span.end();
    crate::lineage::pipeline_run(
        &pipeline.uuid,
        &run_id,
        Some(match status {
            RunStatus::Completed => Outcome::Complete,
            RunStatus::Cancelled => Outcome::Abort,
            _ => Outcome::Fail,
        }),
    );
    // Blocks left pending when the run stopped did not run.
    if let Ok(Some(current)) = service.ledger.run(&run_id) {
        for block in current
            .blocks
            .iter()
            .filter(|b| matches!(b.status, BlockStatus::Pending | BlockStatus::Running))
        {
            let _ = service.ledger.finish_block(
                &run_id,
                &block.block,
                BlockStatus::Cancelled,
                None,
                &[],
            );
        }
    }
    // The lines are kept before the status says the run ended, so a reader on another
    // instance that sees it finished finds them.
    log.flush();
    match record_finish(&service, &run_id, status, error.as_deref()).await {
        Some(true) | None => {}
        // Another instance failed it after this one's lease expired; its record stands.
        Some(false) => log.warn(
            None,
            &format!(
                "Run {run_id} finished, but the run history no longer gives it to this \
                 instance (its lease expired); its recorded status stands."
            ),
        ),
    }
    match &error {
        None => log.info(None, &format!("Run {run_id} completed.")),
        Some(message) => log.error(
            None,
            &format!("Run {run_id} {}: {message}", status.as_str()),
        ),
    }
    log.flush();
    if status == RunStatus::Failed
        && let (Some(alerts), Some(message)) = (&service.alerts, &error)
    {
        let failed = service
            .ledger
            .run(&run_id)
            .ok()
            .flatten()
            .and_then(|detail| {
                detail
                    .blocks
                    .into_iter()
                    .find(|b| b.status == BlockStatus::Failed)
                    .map(|b| (b.block, b.error))
            });
        let (block, detail) = match failed {
            Some((block, Some(detail))) => (Some(block), detail),
            Some((block, None)) => (Some(block), message.clone()),
            None => (None, message.clone()),
        };
        alerts.run_failed(&pipeline.uuid, &run_id, block.as_deref(), &detail);
    }
    service.run_finished(&pipeline.uuid, &run_id, status);
}

#[allow(clippy::too_many_arguments)]
pub(crate) async fn run_blocks(
    service: &Arc<Service>,
    pipeline: &Pipeline,
    run_id: &str,
    run_dir: &Path,
    log: &RunLog,
    kwargs: Arc<Map<String, Value>>,
    cancel: &CancellationToken,
    trace: Option<SpanContext>,
) -> Result<(), (RunStatus, String)> {
    let order: Vec<Block> = pipeline
        .topological_order()
        .ok_or((
            RunStatus::Failed,
            "The pipeline's blocks form a cycle.".to_string(),
        ))?
        .into_iter()
        .cloned()
        .collect();
    let chains = block_chains(&order);
    let chained: HashSet<String> = chains
        .values()
        .flat_map(|(_, chain)| chain.iter().skip(1).map(|b| b.uuid.clone()))
        .collect();
    let mut outputs: HashMap<String, Vec<Value>> = HashMap::new();
    // Blocks a condition skipped; the blocks downstream of them are skipped too, as in Mage.
    let mut skipped: HashSet<String> = HashSet::new();
    let mut started: HashSet<String> = HashSet::new();
    let mut tasks: JoinSet<BlockOutcome> = JoinSet::new();
    let mut failure: Option<(String, String)> = None;

    loop {
        if failure.is_none() && !cancel.is_cancelled() {
            for block in &order {
                if started.contains(&block.uuid)
                    || chained.contains(&block.uuid)
                    || !block
                        .upstream
                        .iter()
                        .all(|u| outputs.contains_key(u) || skipped.contains(u))
                {
                    continue;
                }
                started.insert(block.uuid.clone());
                if let Some(upstream) = block.upstream.iter().find(|u| skipped.contains(*u)) {
                    let members = chains
                        .get(&block.uuid)
                        .map_or_else(|| vec![block.clone()], |(_, chain)| chain.clone());
                    // Each block names its own upstream block: a chain's later blocks follow
                    // the block before them.
                    let mut previous = upstream.clone();
                    for member in &members {
                        let reason =
                            format!("Upstream block {previous} was skipped by a condition.");
                        previous.clone_from(&member.uuid);
                        started.insert(member.uuid.clone());
                        skipped.insert(member.uuid.clone());
                        let _ = service.ledger.finish_block(
                            run_id,
                            &member.uuid,
                            BlockStatus::ConditionFailed,
                            Some(&reason),
                            &[],
                        );
                        log.info(Some(&member.uuid), &format!("Skipped: {reason}"));
                    }
                    continue;
                }
                let inputs: Vec<Vec<Value>> =
                    block.upstream.iter().map(|u| outputs[u].clone()).collect();
                if let Some((kind, chain)) = chains.get(&block.uuid) {
                    for member in chain {
                        started.insert(member.uuid.clone());
                    }
                    let task = ChainTask {
                        service: service.clone(),
                        kind: *kind,
                        blocks: chain.clone(),
                        pipeline_uuid: pipeline.uuid.clone(),
                        run_id: run_id.to_string(),
                        output_dir: run_dir
                            .join("blocks")
                            .join(format!("{}__chain", sanitize(&block.uuid))),
                        log: log.clone(),
                        kwargs: kwargs.clone(),
                        inputs,
                        cancel: cancel.clone(),
                        trace,
                        checkpoints: run_dir.join("checkpoints"),
                    };
                    tasks.spawn(task.run());
                    continue;
                }
                let task = BlockTask {
                    service: service.clone(),
                    block: block.clone(),
                    pipeline_uuid: pipeline.uuid.clone(),
                    run_id: run_id.to_string(),
                    output_dir: run_dir.join("blocks").join(sanitize(&block.uuid)),
                    log: log.clone(),
                    kwargs: kwargs.clone(),
                    inputs,
                    cancel: cancel.clone(),
                    trace,
                    checkpoints: run_dir.join("checkpoints"),
                    tables: Mutex::default(),
                };
                tasks.spawn(task.run());
            }
        }
        let Some(joined) = tasks.join_next().await else {
            break;
        };
        let outcome = match joined {
            Ok(outcome) => outcome,
            Err(error) => {
                failure
                    .get_or_insert(("(executor)".into(), format!("a block task failed: {error}")));
                continue;
            }
        };
        match outcome.result {
            Ok(_) if outcome.skipped => {
                skipped.insert(outcome.block);
            }
            Ok(records) => {
                outputs.insert(outcome.block, records);
            }
            Err(_) if outcome.cancelled => {}
            Err(message) => {
                if failure.is_none() {
                    failure = Some((outcome.block.clone(), message));
                    mark_downstream_failed(service, pipeline, run_id, &outcome.block);
                }
            }
        }
    }

    if let Some((block, message)) = failure {
        return Err((
            RunStatus::Failed,
            format!("Block {block} failed: {message}"),
        ));
    }
    if cancel.is_cancelled() {
        return Err((RunStatus::Cancelled, "The run was cancelled.".into()));
    }
    Ok(())
}

pub(crate) fn mark_downstream_failed(
    service: &Service,
    pipeline: &Pipeline,
    run_id: &str,
    failed: &str,
) {
    let downstream = pipeline.downstream();
    let mut stack = vec![failed.to_string()];
    let mut seen = HashSet::new();
    while let Some(uuid) = stack.pop() {
        for child in downstream.get(uuid.as_str()).into_iter().flatten() {
            if seen.insert(child.to_string()) {
                let _ = service.ledger.finish_block(
                    run_id,
                    child,
                    BlockStatus::UpstreamFailed,
                    Some(&format!("Upstream block {failed} failed.")),
                    &[],
                );
                stack.push(child.to_string());
            }
        }
    }
}

/// Records how a run ended, trying again while the run history cannot take it (a full disk,
/// a database that is down): the outcome was logged once and dropped, and the run showed
/// as running until the service restarted (I-791). Waits 1 s, doubling to 30 s, until it
/// is saved or the service stops; None when it stopped first.
async fn record_finish(
    service: &Service,
    run_id: &str,
    status: RunStatus,
    error: Option<&str>,
) -> Option<bool> {
    let mut wait = std::time::Duration::from_secs(1);
    let mut said = false;
    loop {
        match service.ledger.finish_run(run_id, status, error) {
            Ok(recorded) => {
                if said {
                    crate::log::info(&format!("Run {run_id}: its end is recorded now."));
                }
                return Some(recorded);
            }
            Err(e) => {
                if !said {
                    crate::log::error(&format!(
                        "Run {run_id} ended {}, but the run history could not record it \
                         ({e}); trying again until it can.",
                        status.as_str()
                    ));
                    said = true;
                }
                if service.shutting_down() {
                    return None;
                }
                tokio::time::sleep(wait).await;
                wait = (wait * 2).min(std::time::Duration::from_secs(30));
            }
        }
    }
}
