//! A stream's Python blocks as a [`TransformSession`]: each batch goes to a pooled worker as
//! one `stream` request (the JSON protocol of ADR-0018; the worker keeps the blocks compiled),
//! and each block's messages come back as an envelope batch.
//!
//! A message's value goes to the worker as the JSON it is (the worker parses it, so numbers
//! keep every digit), or as a JSON string when it is text that is not JSON, as Mage's
//! streaming transformers receive it; a value that is neither is an error, never rewritten.
//! Output messages are written as the worker wrote them, byte for byte, in the input batch's
//! partition; output rows do not map one to one to input rows, so they have no position.

use std::borrow::Cow;
use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;

use mage_service_core::manifest::{Block, Pipeline};
use mage_stream_ports::{
    BoxFuture, Envelope, EnvelopeBuilder, RecordBatch, TransformError, TransformOutput,
    TransformSession, read_envelope,
};
use serde::{Deserialize, Serialize};
use serde_json::value::RawValue;
use serde_json::{Value, json};
use tokio_util::sync::CancellationToken;

use crate::keyed_state::Admitted;
use crate::log::RunLog;
use crate::python::{PythonPool, WorkerError};

pub struct PythonStreamSession {
    pool: Arc<PythonPool>,
    chain: Vec<Value>,
    outputs: Vec<String>,
    kwargs: Value,
    log: RunLog,
    timeout: Option<Duration>,
    cancel: CancellationToken,
    /// Ask the worker for the messages that fail on their own (row-level dead letters).
    isolate: bool,
    shape: MessageShape,
    /// Whether the first blocks take a `DataFrame`, as the worker says when the stream starts:
    /// then a batch goes as a JSON lines file Polars reads in one pass.
    frames: Option<bool>,
    file: std::path::PathBuf,
    /// Blocks with keyed state (configuration `state_key`).
    state: crate::keyed_state::BlockStates,
    /// The stream's broadcast values: each batch goes with the snapshot it runs with.
    broadcast: Arc<crate::broadcast::Broadcast>,
}

static FILES: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);

/// How a stream's Python session runs, besides its blocks.
pub struct SessionOptions {
    /// The blocks whose messages the sinks write.
    pub outputs: Vec<String>,
    pub log: RunLog,
    pub cancel: CancellationToken,
    /// Find the messages that fail on their own (the stream has a dead-letter sink).
    pub isolate: bool,
    /// How blocks receive messages: their values, or for a RabbitMQ source Mage's
    /// `Payload(method, properties, body)`, so its blocks run unchanged.
    pub shape: MessageShape,
    /// Where blocks with keyed state keep it (`<data>/state/<pipeline>`).
    pub state_dir: crate::state_files::StateFiles,
    pub stable_positions: bool,
    /// The stream's event time, which timers of keyed state follow.
    pub time: Option<mage_service_core::manifest::EventTime>,
    /// The stream's broadcast values (broadcast.rs).
    pub broadcast: Arc<crate::broadcast::Broadcast>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MessageShape {
    Values,
    RabbitmqPayload,
    /// Mage's `RAW_VALUE`: blocks get each message's bytes (sent as base64).
    RawBytes,
    /// Mage's Azure Event Hubs source: blocks get `{"data": <the body as text>}`.
    EventHubsData,
    /// Mage's SQS `RAW_VALUE`: blocks get each body as text.
    RawText,
}

/// Whether the pipeline's stream commits its outputs and positions in transactions.
pub(crate) fn exactly_once(pipeline: &Pipeline) -> bool {
    pipeline
        .stream
        .as_ref()
        .is_some_and(|stream| stream.delivery == mage_service_core::manifest::Delivery::ExactlyOnce)
}

impl PythonStreamSession {
    pub fn new(
        pool: Arc<PythonPool>,
        project_dir: &std::path::Path,
        pipeline: &Pipeline,
        order: &[Block],
        options: SessionOptions,
    ) -> PythonStreamSession {
        let SessionOptions {
            outputs,
            log,
            cancel,
            isolate,
            shape,
            state_dir,
            stable_positions,
            time,
            broadcast,
        } = options;
        let state = crate::keyed_state::BlockStates::new(order, &state_dir, stable_positions, time)
            .exactly_once(exactly_once(pipeline));
        let chain = order
            .iter()
            .map(|block| {
                json!({
                    "uuid": block.uuid,
                    "type": block.block_type.as_str(),
                    "language": "python",
                    "file": project_dir.join(&block.file),
                    "sha256": block.sha256,
                    "configuration": block.configuration,
                    "upstream": block.upstream,
                    "pipeline_uuid": pipeline.uuid,
                })
            })
            .collect();
        let timeout = order
            .iter()
            .filter_map(|b| b.timeout_seconds)
            .max()
            .map(Duration::from_secs);
        PythonStreamSession {
            pool,
            chain,
            outputs,
            kwargs: json!(pipeline.variables),
            log,
            timeout,
            cancel,
            isolate,
            shape,
            frames: None,
            state,
            broadcast,
            file: std::env::temp_dir().join(format!(
                "mage-stream-{}-{}.ndjson",
                std::process::id(),
                FILES.fetch_add(1, std::sync::atomic::Ordering::Relaxed)
            )),
        }
    }

    /// Asks the worker what the stream's blocks take (`stream_load`, which also loads them).
    async fn learn_frames(&mut self) -> bool {
        if self.shape != MessageShape::Values {
            return false;
        }
        let request = json!({"op": "stream_load", "chain": self.chain});
        let Ok(reply) = self
            .pool
            .run(
                request,
                self.log.clone(),
                "stream",
                self.timeout,
                &self.cancel,
            )
            .await
        else {
            return false;
        };
        let roots: Vec<&str> = self
            .chain
            .iter()
            .filter(|b| b["upstream"].as_array().is_none_or(std::vec::Vec::is_empty))
            .filter_map(|b| b["uuid"].as_str())
            .collect();
        !roots.is_empty()
            && roots
                .iter()
                .all(|uuid| matches!(reply["inputs"][uuid].as_str(), Some("polars" | "pandas")))
    }
}

/// A message for the worker: JSON text, valid and UTF-8 (`serde_json` checks both).
type Message<'a> = Cow<'a, [u8]>;

/// The message's value as JSON for the worker: a message that is JSON already is checked
/// once and sent as it is, without a copy. It used to be parsed as a `RawValue`, which
/// `serde_json` 1.0.157 made twice as slow as checking it (222 against 113 ns, I-970, P1).
fn message_value(envelope: &Envelope) -> Result<Message<'_>, TransformError> {
    let position = || {
        envelope
            .position
            .map_or_else(|| "?".to_string(), |p| p.to_string())
    };
    if serde_json::from_slice::<serde::de::IgnoredAny>(&envelope.value).is_ok() {
        // The value without the whitespace around it, as RawValue kept it.
        return Ok(Cow::Borrowed(envelope.value.trim_ascii()));
    }
    match std::str::from_utf8(&envelope.value) {
        Ok(text) => serde_json::to_vec(text)
            .map(Cow::Owned)
            .map_err(|e| TransformError::Protocol(e.to_string())),
        Err(_) => Err(TransformError::User(format!(
            "the message at position {} of partition {} is neither JSON nor UTF-8 text; \
             Python stream blocks get JSON or text messages, and binary data is not rewritten",
            position(),
            envelope.partition
        ))),
    }
}

/// A RabbitMQ delivery for the worker, which makes Mage's `Payload` of it: the body as text
/// (or base64 when it is not UTF-8), with its headers, routing key and delivery tag.
fn rabbitmq_message(envelope: &Envelope) -> Result<Message<'static>, TransformError> {
    use base64::Engine as _;

    let headers: serde_json::Map<String, Value> = envelope
        .headers
        .iter()
        .map(|h| {
            (
                h.key.clone(),
                Value::String(String::from_utf8_lossy(&h.value).into_owned()),
            )
        })
        .collect();
    let mut message = json!({
        "headers": headers,
        "routing_key": envelope.key.as_ref().map(|k| String::from_utf8_lossy(k).into_owned()),
        "delivery_tag": envelope.position,
    });
    match std::str::from_utf8(&envelope.value) {
        Ok(text) => message["body"] = Value::String(text.to_string()),
        Err(_) => {
            message["body_base64"] =
                Value::String(base64::engine::general_purpose::STANDARD.encode(&envelope.value));
        }
    }
    serde_json::to_vec(&message)
        .map(Cow::Owned)
        .map_err(|e| TransformError::Protocol(e.to_string()))
}

/// A message's body as text, unparsed (Mage's Event Hubs source hands blocks the text).
fn text_message(envelope: &Envelope) -> Result<Message<'static>, TransformError> {
    serde_json::to_vec(&String::from_utf8_lossy(&envelope.value))
        .map(Cow::Owned)
        .map_err(|e| TransformError::Protocol(e.to_string()))
}

/// A message's bytes as base64 text, which the worker turns back into bytes.
fn raw_message(envelope: &Envelope) -> Result<Message<'static>, TransformError> {
    use base64::Engine as _;

    serde_json::to_vec(&base64::engine::general_purpose::STANDARD.encode(&envelope.value))
        .map(Cow::Owned)
        .map_err(|e| TransformError::Protocol(e.to_string()))
}

/// A JSON message on one line, for the JSON lines file. A raw line break in valid JSON is
/// whitespace between tokens (in a string it must be escaped), so leaving it out keeps the
/// value. A pretty-printed message used to span several lines of the file, which then did
/// not read as one message per line.
fn one_line(message: &[u8]) -> Cow<'_, [u8]> {
    if message.iter().any(|b| *b == b'\n' || *b == b'\r') {
        Cow::Owned(
            message
                .iter()
                .copied()
                .filter(|b| *b != b'\n' && *b != b'\r')
                .collect(),
        )
    } else {
        Cow::Borrowed(message)
    }
}

/// The worker's request line: the request, then the messages spliced in as they are, since
/// they are JSON text already (no `RawValue` to build and check again).
fn request_line(
    request: &StreamRequest<'_>,
    messages: &[Message<'_>],
) -> serde_json::Result<String> {
    let mut line = serde_json::to_vec(request)?;
    // A struct serializes as an object, so the line ends with its closing brace.
    debug_assert_eq!(line.last(), Some(&b'}'));
    line.pop();
    line.reserve(messages.iter().map(|m| m.len() + 1).sum::<usize>() + 16);
    line.extend_from_slice(b",\"messages\":[");
    for (index, message) in messages.iter().enumerate() {
        if index > 0 {
            line.push(b',');
        }
        line.extend_from_slice(message);
    }
    line.extend_from_slice(b"]}");
    String::from_utf8(line)
        .map_err(|e| serde::ser::Error::custom(format!("a message is not UTF-8 text: {e}")))
}

/// A block's outputs as a batch, each message's JSON text copied once, from the reply.
fn to_batch(messages: &[&RawValue], partition: u32) -> Result<RecordBatch, TransformError> {
    let mut builder = EnvelopeBuilder::new();
    for message in messages {
        builder.push_value(message.get().as_bytes(), partition);
    }
    builder
        .finish()
        .map_err(|e| TransformError::Protocol(e.to_string()))
}

#[derive(Serialize)]
struct StreamRequest<'a> {
    id: &'a str,
    op: &'static str,
    chain: &'a [Value],
    // `messages` is spliced in by request_line.
    #[serde(skip_serializing_if = "Option::is_none")]
    messages_file: Option<&'a std::path::Path>,
    count: usize,
    outputs: &'a [String],
    kwargs: &'a Value,
    isolate: bool,
    /// Per block with keyed state: the values and timers of the batch's keys, the timers
    /// that fire, and the time they are judged by.
    #[serde(skip_serializing_if = "Option::is_none")]
    state: Option<&'a Value>,
    #[serde(skip_serializing_if = "Option::is_none")]
    timers: Option<&'a Value>,
    #[serde(skip_serializing_if = "Option::is_none")]
    fired: Option<&'a Value>,
    #[serde(skip_serializing_if = "Option::is_none")]
    watermark: Option<i64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    message_shape: Option<&'static str>,
    /// The broadcast values the batch runs with, by name, and their versions; left out
    /// when the stream has none.
    #[serde(skip_serializing_if = "Option::is_none")]
    broadcast: Option<&'a RawValue>,
    #[serde(skip_serializing_if = "Option::is_none")]
    broadcast_versions: Option<&'a BTreeMap<String, u64>>,
}

/// The worker's reply. Its outputs borrow their JSON text from the reply instead of a copy
/// per message (I-970: 0.9.0's Python stream blocks still moved 2.6% fewer messages than
/// 0.7.0's).
#[derive(Deserialize)]
struct StreamReply<'a> {
    #[serde(default)]
    ok: bool,
    #[serde(default)]
    error: Value,
    #[serde(default, borrow)]
    outputs: BTreeMap<String, Vec<&'a RawValue>>,
    /// Messages that failed on their own, by their row in the batch.
    #[serde(default)]
    failures: Vec<Failure>,
    /// Each block's time and messages in and out.
    #[serde(default)]
    blocks: Vec<ReplyBlock>,
    /// Per block: the keys whose state changed, null for a removed one.
    #[serde(default)]
    state_updates: BTreeMap<String, crate::keyed_state::Changes>,
    /// Per block: the keys whose timer changed, null for a removed one.
    #[serde(default)]
    timer_updates: BTreeMap<String, crate::keyed_state::TimerChanges>,
}

#[derive(Deserialize)]
struct ReplyBlock {
    block_uuid: String,
    #[serde(default)]
    seconds: f64,
    #[serde(default)]
    messages_in: u64,
    #[serde(default)]
    messages_out: u64,
}

#[derive(Deserialize)]
struct Failure {
    row: usize,
    #[serde(default)]
    block_uuid: Option<String>,
    #[serde(default)]
    message: String,
}

impl PythonStreamSession {
    /// Per block with keyed state, its field and what the service API reads of it.
    pub fn state_views(&self) -> Vec<(String, String, crate::keyed_state::StateView)> {
        self.state.views()
    }

    /// Loads the stream's blocks (their top-level code, such as a model) into a worker in the
    /// background, after the one serving the stream was replaced, so the next batch does not
    /// wait for it.
    fn preload(&self) {
        let pool = self.pool.clone();
        let chain = self.chain.clone();
        let log = self.log.clone();
        let cancel = self.cancel.clone();
        tokio::spawn(async move {
            let request = json!({"op": "stream_load", "chain": chain});
            let _ = pool.run(request, log, "stream", None, &cancel).await;
        });
    }
}

impl TransformSession for PythonStreamSession {
    fn transform(
        &mut self,
        batch: RecordBatch,
    ) -> BoxFuture<'_, Result<TransformOutput, TransformError>> {
        Box::pin(async move {
            let envelopes =
                read_envelope(&batch).map_err(|e| TransformError::Protocol(e.to_string()))?;
            // Messages the source could not decode fail on their own, before any block; the
            // others go to the worker, which counts its rows among them.
            let Some(Admitted {
                partition,
                rows,
                undecoded,
                keys: batch_keys,
                outgoing,
            }) = self
                .state
                .admit(&envelopes)
                .map_err(TransformError::NotReady)?
            else {
                // Every message was held already, or a timer batch has nothing due: the
                // worker is not asked.
                return Ok(TransformOutput::default());
            };
            let mut messages = Vec::with_capacity(rows.len());
            for &row in &rows {
                let envelope = &envelopes[row];
                messages.push(match self.shape {
                    MessageShape::Values => message_value(envelope)?,
                    MessageShape::RabbitmqPayload => rabbitmq_message(envelope)?,
                    MessageShape::RawBytes => raw_message(envelope)?,
                    MessageShape::EventHubsData | MessageShape::RawText => text_message(envelope)?,
                });
            }
            if self.frames.is_none() {
                self.frames = Some(self.learn_frames().await);
            }
            let file = if self.frames == Some(true) {
                let mut lines = Vec::with_capacity(messages.iter().map(|m| m.len() + 1).sum());
                for message in &messages {
                    lines.extend_from_slice(&one_line(message));
                    lines.push(b'\n');
                }
                std::fs::write(&self.file, lines).map_err(|e| {
                    TransformError::Crash(format!("could not write the batch's file: {e}"))
                })?;
                Some(self.file.as_path())
            } else {
                None
            };
            let count = messages.len();
            let sent: &[Message<'_>] = if file.is_some() { &[] } else { &messages };
            let shape = self.shape;
            let (chain, outputs, kwargs, isolate) =
                (&self.chain, &self.outputs, &self.kwargs, self.isolate);
            let state_sent = outgoing.as_ref();
            let snapshot = self.broadcast.current();
            let broadcast = (!snapshot.versions.is_empty()).then_some(&snapshot);
            let line = |id: &str| {
                request_line(
                    &StreamRequest {
                        id,
                        op: "stream",
                        chain,
                        messages_file: file,
                        count,
                        outputs,
                        kwargs,
                        isolate,
                        state: state_sent.map(|o| &o.state),
                        timers: state_sent.map(|o| &o.timers),
                        fired: state_sent.map(|o| &o.fired),
                        watermark: state_sent.and_then(|o| o.watermark),
                        message_shape: match shape {
                            MessageShape::Values => None,
                            MessageShape::RabbitmqPayload => Some("rabbitmq"),
                            MessageShape::RawBytes => Some("raw"),
                            MessageShape::EventHubsData => Some("event_hub"),
                            MessageShape::RawText => Some("text"),
                        },
                        broadcast: broadcast.map(|s| s.values.as_ref()),
                        broadcast_versions: broadcast.map(|s| &s.versions),
                    },
                    sent,
                )
            };
            let (reply, replaced) = self
                .pool
                .run_stream(line, self.log.clone(), self.timeout, &self.cancel)
                .await
                .map_err(|error| match error {
                    WorkerError::Timeout(_) => TransformError::Timeout(error.to_string()),
                    WorkerError::Start(_) => TransformError::NotReady(error.to_string()),
                    WorkerError::Crashed(_) | WorkerError::Cancelled => {
                        TransformError::Crash(error.to_string())
                    }
                    WorkerError::Protocol(_) => TransformError::Protocol(error.to_string()),
                })?;
            if replaced {
                self.preload();
            }
            let reply: StreamReply = serde_json::from_str(&reply)
                .map_err(|e| TransformError::Protocol(format!("the worker's reply: {e}")))?;
            if !reply.ok {
                let error = &reply.error;
                let block = error["block_uuid"].as_str().unwrap_or("a block");
                let message = error["message"].as_str().unwrap_or("failed");
                let details = error["details"].as_str().unwrap_or("");
                if !details.is_empty() {
                    self.log.error(Some(block), details);
                }
                let error = format!("{block}: {message}");
                return Err(if reply.error["phase"] == "load" {
                    TransformError::NotReady(error)
                } else {
                    TransformError::User(error)
                });
            }
            self.state
                .apply(
                    partition,
                    &batch_keys,
                    &reply.state_updates,
                    &reply.timer_updates,
                )
                .map_err(TransformError::NotReady)?;
            let mut outputs = BTreeMap::new();
            for (block, messages) in &reply.outputs {
                outputs.insert(block.clone(), to_batch(messages, partition)?);
            }
            let mut row_errors: Vec<_> = reply
                .failures
                .iter()
                .map(|failure| mage_stream_ports::RowError {
                    row: rows.get(failure.row).copied().unwrap_or(failure.row),
                    error: format!(
                        "{}: {}",
                        failure.block_uuid.as_deref().unwrap_or("a block"),
                        failure.message
                    ),
                })
                .collect();
            row_errors.extend(undecoded);
            row_errors.sort_by_key(|e| e.row);
            let blocks = reply
                .blocks
                .iter()
                .map(|b| mage_stream_ports::BlockStats {
                    block: b.block_uuid.clone(),
                    messages_in: b.messages_in,
                    messages_out: b.messages_out,
                    micros: mage_num::f64_to_u64((b.seconds * 1_000_000.0).round()),
                })
                .collect();
            Ok(TransformOutput {
                outputs,
                row_errors,
                blocks,
                broadcast: broadcast.map(|s| s.label()),
            })
        })
    }

    fn committed<'a>(
        &'a mut self,
        commits: &'a [mage_stream_ports::Commit],
    ) -> BoxFuture<'a, Result<(), String>> {
        Box::pin(async move { self.state.save(commits) })
    }

    fn transaction_committed(&mut self, commits: &[mage_stream_ports::Commit]) {
        self.state.transaction_committed(commits);
    }

    fn revoked(&mut self, partition: mage_stream_ports::PartitionId) {
        self.state.revoked(partition.0);
    }

    fn keeps_state(&self) -> bool {
        !self.state.is_empty()
    }

    fn close(&mut self) -> BoxFuture<'_, ()> {
        Box::pin(async move {
            let _ = std::fs::remove_file(&self.file);
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn envelope(value: &[u8]) -> Envelope {
        Envelope {
            value: value.to_vec(),
            position: Some(7),
            ..Envelope::default()
        }
    }

    fn request<'a>(
        chain: &'a [Value],
        outputs: &'a [String],
        kwargs: &'a Value,
    ) -> StreamRequest<'a> {
        StreamRequest {
            id: "r1",
            op: "stream",
            chain,
            messages_file: None,
            count: 3,
            outputs,
            kwargs,
            isolate: true,
            state: None,
            timers: None,
            fired: None,
            watermark: None,
            message_shape: None,
            broadcast: None,
            broadcast_versions: None,
        }
    }

    #[test]
    fn json_messages_go_as_they_are_and_text_as_a_json_string() {
        let json = envelope(b" {\"a\": 1, \"b\": [1.5e300, \"\\u00e9\"]}\n");
        assert_eq!(
            &*message_value(&json).unwrap(),
            b"{\"a\": 1, \"b\": [1.5e300, \"\\u00e9\"]}"
        );
        // Borrowed: no copy of a message that is JSON already.
        assert!(matches!(message_value(&json).unwrap(), Cow::Borrowed(_)));
        assert_eq!(
            &*message_value(&envelope(b"plain text")).unwrap(),
            b"\"plain text\""
        );
        assert_eq!(
            &*message_value(&envelope(b"{\"a\": ")).unwrap(),
            b"\"{\\\"a\\\": \""
        );
        let error = message_value(&envelope(&[0xff, 0xfe])).unwrap_err();
        assert!(error.to_string().contains("position 7"), "{error}");
    }

    #[test]
    fn the_request_is_the_one_the_raw_value_path_wrote() {
        #[derive(Serialize)]
        struct Before<'a> {
            #[serde(flatten)]
            request: &'a StreamRequest<'a>,
            messages: Vec<Box<RawValue>>,
        }

        let chain = vec![json!({"uuid": "b", "messages": []})];
        let outputs = vec!["default".to_string()];
        let kwargs = json!({"x": 1});
        let texts = ["{\"n\":1}", "\"text\"", "[1, 2.50, 18446744073709551616]"];
        let messages: Vec<Message<'_>> =
            texts.iter().map(|t| Cow::Borrowed(t.as_bytes())).collect();
        let line = request_line(&request(&chain, &outputs, &kwargs), &messages).unwrap();

        let raw: Vec<Box<RawValue>> = texts
            .iter()
            .map(|t| RawValue::from_string(t.to_string()).unwrap())
            .collect();
        let expected = serde_json::to_string(&Before {
            request: &request(&chain, &outputs, &kwargs),
            messages: raw,
        })
        .unwrap();
        assert_eq!(line, expected);
        let parsed: Value = serde_json::from_str(&line).unwrap();
        // Numbers stay as they were written (Value would round this one).
        assert!(line.contains("[1, 2.50, 18446744073709551616]"), "{line}");
        assert_eq!(parsed["chain"][0]["messages"], json!([]));

        let empty = request_line(&request(&chain, &outputs, &kwargs), &[]).unwrap();
        assert!(empty.ends_with(",\"messages\":[]}"), "{empty}");
    }

    /// cargo test --release -p mage-service --bins `request_speed` -- --ignored --nocapture
    #[test]
    #[ignore = "a measurement: run with --release -- --ignored --nocapture"]
    fn request_speed() {
        let chain = vec![json!({"uuid": "b"})];
        let outputs = vec!["default".to_string()];
        let kwargs = json!({});
        let envelopes: Vec<Envelope> = (0..500)
            .map(|i| {
                envelope(
                    format!(
                        r#"{{"id": {i}, "user": "u{i}", "amount": {}.25, "tags": ["a", "b"]}}"#,
                        i * 3
                    )
                    .as_bytes(),
                )
            })
            .collect();
        let rounds = 400;
        let started = std::time::Instant::now();
        for _ in 0..rounds {
            #[derive(Serialize)]
            struct Before<'a> {
                #[serde(flatten)]
                request: &'a StreamRequest<'a>,
                messages: &'a [Box<RawValue>],
            }

            let raw: Vec<Box<RawValue>> = envelopes
                .iter()
                .map(|e| {
                    serde_json::from_slice::<&RawValue>(&e.value)
                        .unwrap()
                        .to_owned()
                })
                .collect();
            std::hint::black_box(
                serde_json::to_string(&Before {
                    request: &request(&chain, &outputs, &kwargs),
                    messages: &raw,
                })
                .unwrap(),
            );
        }
        let before = started.elapsed().as_nanos() as f64 / f64::from(rounds * 500);
        let started = std::time::Instant::now();
        for _ in 0..rounds {
            let messages: Vec<Message<'_>> = envelopes
                .iter()
                .map(|e| message_value(e).unwrap())
                .collect();
            std::hint::black_box(
                request_line(&request(&chain, &outputs, &kwargs), &messages).unwrap(),
            );
        }
        let after = started.elapsed().as_nanos() as f64 / f64::from(rounds * 500);
        println!("per message: RawValue path {before:.0} ns, checked bytes {after:.0} ns");
    }

    #[test]
    fn a_pretty_printed_message_is_one_line_with_the_same_value() {
        let pretty = b"{\n  \"a\": \"x\\ny\",\r\n  \"b\": [1,\n 2]\n}";
        let line = one_line(pretty);
        assert!(!line.contains(&b'\n') && !line.contains(&b'\r'));
        assert_eq!(
            serde_json::from_slice::<Value>(&line).unwrap(),
            serde_json::from_slice::<Value>(pretty).unwrap()
        );
        assert!(matches!(one_line(b"{\"a\":1}"), Cow::Borrowed(_)));
    }
}
