//! Stream sources written in Python (`@streaming_source` blocks): the block's class runs in a
//! Python worker of its own, as MageML's executor runs it (`batch_read`, `read` or
//! `read_async` with a handler), on a thread; the engine asks the worker for the messages
//! the handler was given (`op: stream_source` in `mage_ai/pipeline_services/runtime/worker.py`)
//! and batches them as any source's.
//!
//! Such a source keeps its own place (a consumer group, a cursor it saves): the engine has no
//! position to give back to it, so what the worker handed on counts as read, as in MageML.
//! A source that stops or fails is started again.
//!
//! Settings (`kind: python`): `block` (the source block) and `file` (its code, in the
//! project); `worker` names the service's Python worker, when it has several.

use std::sync::Arc;
use std::time::Duration;

use mage_stream_ports::{
    AckKind, AssignmentEpoch, BatchLimits, Batcher, BoxFuture, Commit, CommitOutcome,
    ConnectorError, Envelope, PartitionId, Source, SourceCapabilities, SourceEvent,
};
use serde::Deserialize;
use serde_json::Value;
use serde_json::value::RawValue;

use crate::log::RunLog;
use crate::python::{PythonPool, WorkerError};
use crate::service::Service;

const PARTITION: PartitionId = PartitionId(0);
const MAX_PER_REQUEST: usize = 10_000;

type Exchange = tokio::task::JoinHandle<Result<(String, bool), WorkerError>>;

#[derive(Debug, Deserialize)]
struct Settings {
    block: String,
    file: String,
    #[serde(default)]
    worker: Option<String>,
}

#[derive(Deserialize)]
struct Reply {
    ok: bool,
    #[serde(default)]
    error: Value,
    #[serde(default)]
    messages: Vec<Box<RawValue>>,
}

pub struct PythonSource {
    pool: Arc<PythonPool>,
    log: RunLog,
    block: String,
    file: String,
    batch: Batcher,
    max_wait: Duration,
    epoch: u64,
    started: bool,
    delivered: u64,
    cancel: tokio_util::sync::CancellationToken,
    /// The request to the worker in flight, in a task of its own. The engine drops a read
    /// when it needs the source at once (a commit); a request dropped with it killed the
    /// worker (`kill_on_drop`) and the source running in it, which lost the messages the
    /// source had handed on and started it over, every half second on a steady source.
    exchange: Option<Exchange>,
}

impl PythonSource {
    pub fn new(
        service: &Service,
        config: &Value,
        limits: BatchLimits,
        log: RunLog,
    ) -> Result<PythonSource, ConnectorError> {
        let settings: Settings = serde_json::from_value(config.clone())
            .map_err(|e| ConnectorError::fatal(format!("Python source settings: {e}")))?;
        // A worker of its own: the source's thread and connection live there.
        let pool = match &settings.worker {
            Some(alias) => service.python_workers.get(alias).map(|p| p.dedicated()),
            None => service.python.as_ref().map(|p| p.dedicated()),
        }
        .ok_or_else(|| {
            ConnectorError::fatal(format!(
                "Python source {}: the service has no Python worker to run it",
                settings.block
            ))
        })?;
        Ok(PythonSource {
            pool,
            log,
            file: service
                .project_dir()
                .join(&settings.file)
                .to_string_lossy()
                .into_owned(),
            block: settings.block,
            max_wait: limits.max_wait,
            batch: Batcher::offsets(limits, PARTITION),
            epoch: 0,
            started: false,
            delivered: 0,
            cancel: tokio_util::sync::CancellationToken::new(),
            exchange: None,
        })
    }

    async fn poll(&mut self) -> Result<(), ConnectorError> {
        let wait_ms = self.max_wait.as_millis().clamp(50, 1_000) as u64;
        let (pool, log, cancel) = (
            Arc::clone(&self.pool),
            self.log.clone(),
            self.cancel.clone(),
        );
        let (block, file) = (self.block.clone(), self.file.clone());
        let exchange = self.exchange.get_or_insert_with(|| {
            tokio::spawn(async move {
                let line = |id: &str| {
                    serde_json::to_string(&serde_json::json!({
                        "id": id, "op": "stream_source", "block": block, "file": file,
                        "max_messages": MAX_PER_REQUEST, "wait_ms": wait_ms,
                    }))
                };
                let limit = Duration::from_millis(wait_ms) + Duration::from_secs(60);
                pool.run_stream(line, log, Some(limit), &cancel).await
            })
        });
        let joined = exchange.await;
        self.exchange = None;
        let (reply, _) = joined
            .map_err(|error| {
                ConnectorError::fatal(format!(
                    "Python source {}: the request stopped: {error}",
                    self.block
                ))
            })?
            .map_err(|error| match error {
                WorkerError::Protocol(_) => {
                    ConnectorError::fatal(format!("Python source {}: {error}", self.block))
                }
                other => {
                    ConnectorError::retryable(format!("Python source {}: {other}", self.block))
                }
            })?;
        let reply: Reply = serde_json::from_str(&reply).map_err(|e| {
            ConnectorError::fatal(format!(
                "Python source {}: the worker's reply: {e}",
                self.block
            ))
        })?;
        if !reply.ok {
            let message = reply.error["message"]
                .as_str()
                .unwrap_or("the source failed")
                .to_string();
            return Err(if reply.error["phase"] == "load" {
                ConnectorError::fatal(message)
            } else {
                ConnectorError::retryable(message)
            });
        }
        for message in reply.messages {
            self.delivered += 1;
            let position = self.delivered;
            let envelope = Envelope {
                key: None,
                value: message.get().as_bytes().to_vec(),
                headers: Vec::new(),
                partition: PARTITION.0,
                position: Some(position.cast_signed()),
                timestamp: None,
            };
            self.batch.push(&envelope, position);
        }
        Ok(())
    }
}

impl Source for PythonSource {
    fn next_event(&mut self) -> BoxFuture<'_, Result<SourceEvent, ConnectorError>> {
        Box::pin(async move {
            if !self.started {
                self.started = true;
                self.epoch += 1;
                self.batch.restart();
                return Ok(SourceEvent::Assigned {
                    partition: PARTITION,
                    epoch: AssignmentEpoch(self.epoch),
                });
            }
            if !self.batch.full() {
                self.poll().await?;
            }
            self.batch.take_or_idle(AssignmentEpoch(self.epoch))
        })
    }

    fn commit<'a>(&'a mut self, commits: &'a [Commit]) -> BoxFuture<'a, CommitOutcome> {
        Box::pin(async move {
            if commits
                .iter()
                .any(|c| c.epoch != AssignmentEpoch(self.epoch))
            {
                return CommitOutcome::Stale;
            }
            // The source keeps its own place; nothing to give back.
            CommitOutcome::Committed
        })
    }

    fn pause(&mut self, _partition: PartitionId) {}

    fn resume(&mut self, _partition: PartitionId) {}

    fn capabilities(&self) -> SourceCapabilities {
        SourceCapabilities {
            replayable: false,
            ordered: true,
            ack_kind: AckKind::Offset,
            max_instances: Some(1),
            needs_keepalive: false,
            durable_positions: false,
        }
    }

    fn close(&mut self) -> BoxFuture<'_, ()> {
        Box::pin(async move {
            if let Some(exchange) = self.exchange.take() {
                exchange.abort();
            }
            self.started = false;
            self.batch.discard();
        })
    }
}

impl Drop for PythonSource {
    fn drop(&mut self) {
        if let Some(exchange) = self.exchange.take() {
            exchange.abort();
        }
    }
}
