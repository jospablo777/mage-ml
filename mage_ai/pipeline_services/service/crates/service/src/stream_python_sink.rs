//! Stream sinks the engine has no connector for (warehouses through MageML's `generic_io`,
//! Oracle, sinks written in Python): each batch goes to the sink's own Python worker, which
//! writes it with MageML's own sink class (`op: stream_sink` in
//! `mage_ai/pipeline_services/runtime/worker.py`), made once and kept with its connection. The stream's positions move on once the worker answers, as for
//! every sink; a failure is retried, the sink made again for the retry.
//!
//! Settings (`kind: python`): `block` (the sink block), and `sink` (MageML's settings of a
//! YAML sink, `connector_type` and the rest) or `file` (the code of a sink written in Python,
//! in the project); `worker` names the service's Python worker, when it has several.

use std::sync::Arc;
use std::time::Duration;

use mage_stream_ports::{
    BatchMeta, BoxFuture, ConnectorError, RecordBatch, Sink, SinkCapabilities, read_envelope,
};
use serde::Deserialize;
use serde_json::Value;
use serde_json::value::RawValue;

use crate::log::RunLog;
use crate::python::{PythonPool, WorkerError};
use crate::service::Service;

/// How long one batch may take in the sink's code.
const BATCH_TIMEOUT: Duration = Duration::from_secs(600);

#[derive(Debug, Deserialize)]
struct Settings {
    block: String,
    #[serde(default)]
    sink: Option<Value>,
    #[serde(default)]
    file: Option<String>,
    #[serde(default)]
    worker: Option<String>,
}

pub struct PythonSink {
    pool: Arc<PythonPool>,
    log: RunLog,
    block: String,
    sink: Option<Value>,
    file: Option<String>,
    cancel: tokio_util::sync::CancellationToken,
}

#[derive(Deserialize)]
struct Reply {
    ok: bool,
    #[serde(default)]
    error: Value,
}

impl PythonSink {
    /// `config`: the connector's settings with the environment's values in them.
    pub fn new(
        service: &Service,
        config: &Value,
        log: RunLog,
    ) -> Result<PythonSink, ConnectorError> {
        let settings: Settings = serde_json::from_value(config.clone())
            .map_err(|e| ConnectorError::fatal(format!("Python sink settings: {e}")))?;
        if settings.sink.is_none() == settings.file.is_none() {
            return Err(ConnectorError::fatal(format!(
                "Python sink {}: settings need sink (a YAML sink's settings) or file (a sink \
                 written in Python), one of them",
                settings.block
            )));
        }
        // A worker of its own: the sink keeps its connection between batches, as in MageML,
        // and batches never meet a second instance of it (a file a first one holds locked).
        let pool = match &settings.worker {
            Some(alias) => service.python_workers.get(alias).map(|p| p.dedicated()),
            None => service.python.as_ref().map(|p| p.dedicated()),
        }
        .ok_or_else(|| {
            ConnectorError::fatal(format!(
                "Python sink {}: the service has no Python worker to run it",
                settings.block
            ))
        })?;
        let file = settings.file.map(|file| {
            service
                .project_dir()
                .join(file)
                .to_string_lossy()
                .into_owned()
        });
        Ok(PythonSink {
            pool,
            log,
            block: settings.block,
            sink: settings.sink,
            file,
            cancel: tokio_util::sync::CancellationToken::new(),
        })
    }
}

#[derive(serde::Serialize)]
struct Request<'a> {
    id: &'a str,
    op: &'static str,
    block: &'a str,
    #[serde(skip_serializing_if = "Option::is_none")]
    sink: Option<&'a Value>,
    #[serde(skip_serializing_if = "Option::is_none")]
    file: Option<&'a str>,
    messages: &'a [Box<RawValue>],
}

impl Sink for PythonSink {
    fn write<'a>(
        &'a self,
        batch: &'a RecordBatch,
        _meta: &'a BatchMeta,
    ) -> BoxFuture<'a, Result<(), ConnectorError>> {
        Box::pin(async move {
            let envelopes =
                read_envelope(batch).map_err(|e| ConnectorError::fatal(e.to_string()))?;
            if envelopes.is_empty() {
                return Ok(());
            }
            // Messages as their JSON, passed through unparsed (integers past 64 bits stay).
            let mut messages = Vec::with_capacity(envelopes.len());
            for (index, envelope) in envelopes.into_iter().enumerate() {
                let text = String::from_utf8(envelope.value).map_err(|_| {
                    ConnectorError::fatal(format!(
                        "Python sink {}: message {index} is not UTF-8",
                        self.block
                    ))
                })?;
                let raw = RawValue::from_string(text.clone()).or_else(|_| {
                    // Text that is not JSON reaches the sink as a string.
                    RawValue::from_string(Value::String(text).to_string())
                });
                messages.push(raw.map_err(|e| ConnectorError::fatal(e.to_string()))?);
            }
            let line = |id: &str| {
                serde_json::to_string(&Request {
                    id,
                    op: "stream_sink",
                    block: &self.block,
                    sink: self.sink.as_ref(),
                    file: self.file.as_deref(),
                    messages: &messages,
                })
            };
            let (reply, _) = self
                .pool
                .run_stream(line, self.log.clone(), Some(BATCH_TIMEOUT), &self.cancel)
                .await
                .map_err(|error| match error {
                    WorkerError::Protocol(_) => {
                        ConnectorError::fatal(format!("Python sink {}: {error}", self.block))
                    }
                    other => {
                        ConnectorError::retryable(format!("Python sink {}: {other}", self.block))
                    }
                })?;
            let reply: Reply = serde_json::from_str(&reply).map_err(|e| {
                ConnectorError::fatal(format!(
                    "Python sink {}: the worker's reply: {e}",
                    self.block
                ))
            })?;
            if reply.ok {
                return Ok(());
            }
            let message = reply.error["message"]
                .as_str()
                .unwrap_or("the sink failed")
                .to_string();
            // A sink that could not start (bad settings, a missing package) needs a person.
            if reply.error["phase"] == "load" {
                Err(ConnectorError::fatal(message))
            } else {
                Err(ConnectorError::retryable(message))
            }
        })
    }

    fn flush(&self) -> BoxFuture<'_, ()> {
        Box::pin(async {})
    }

    /// The sink's own worker ends with the stream: it held the sink's connections (a DuckDB
    /// file's lock), which outlived the service when the worker was left running.
    fn close(&self) -> BoxFuture<'_, ()> {
        Box::pin(async move { self.pool.shutdown().await })
    }

    fn capabilities(&self) -> SinkCapabilities {
        SinkCapabilities {
            idempotent: false,
            transactional: false,
        }
    }
}
