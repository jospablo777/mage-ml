//! Runs a stream: the tokio driver around `mage_stream_core::RunnerMachine`.
//!
//! The driver reads from the source, sends batches to the transform session (one lane, so a
//! partition's batches are transformed in order), writes them to every sink through one
//! writer task per sink (so a sink receives batches in order, and a failed write holds its
//! queue until the retry the machine schedules), and acknowledges positions when the machine
//! says so. Every outcome goes back to the machine as an event; the driver only performs
//! effects.

use std::collections::{BTreeMap, BTreeSet, HashMap, VecDeque};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use mage_stream_core::{
    BatchId, BatchMeta, Effect, Event, FailureKind, Operation, RunnerConfig, RunnerMachine, SinkId,
    StopReason, Verdict,
};
use mage_stream_ports::unwind::{connector_call, unwinding};
use mage_stream_ports::{
    AckKind, CommitOutcome, ConnectorError, EnvelopeBuilder, Header, PartitionId, RecordBatch,
    RowError, Sink, Source, SourceEvent, TransformError, TransformOutput, TransformSession,
    read_envelope,
};
use serde::Serialize;
use tokio::sync::mpsc;
use tokio_util::sync::CancellationToken;

/// What a stream reports through `/v1/streams` and the metrics.
#[derive(Debug, Clone, Default, Serialize)]
pub struct StreamStatus {
    pub state: StreamState,
    pub batches: u64,
    pub messages_in: u64,
    pub messages_out: u64,
    pub retries: u64,
    /// Times the stream started again by itself after its exactly-once transaction was lost.
    pub restarts: u64,
    pub dead_lettered_batches: u64,
    /// Messages that failed on their own and went to the dead-letter sink.
    pub dead_lettered_messages: u64,
    /// Messages behind their partition's watermark, and messages without an event time.
    pub late: u64,
    pub untimed: u64,
    /// Per partition this instance reads: its watermark, when the stream has event time.
    pub watermarks: BTreeMap<u32, String>,
    pub alerts: u64,
    /// Paused with nothing in flight and every position done committed: its state files and
    /// committed positions agree, so a savepoint can be taken while it runs.
    pub settled: bool,
    pub last_error: Option<String>,
    /// When `last_error` came (UTC): one from before the stream recovered stays.
    pub last_error_at: Option<String>,
    /// Per partition: the last acknowledged position, as text.
    pub acknowledged: BTreeMap<u32, String>,
    /// Per partition this instance reads: messages behind the end, where the source knows.
    pub lag: BTreeMap<u32, i64>,
    /// Partitions this instance reads now.
    pub assigned: usize,
    /// The last minute, one value per second, oldest first: messages read, messages handed
    /// to the sinks (as `messages_out`), and the total lag.
    pub rate_in: VecDeque<u64>,
    pub rate_out: VecDeque<u64>,
    pub lag_history: VecDeque<i64>,
    /// The source's initial copy, table by table, when it makes one.
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub copy: Vec<TableCopyStatus>,
    /// Each block's numbers, in the order the blocks first ran.
    pub blocks: Vec<BlockStatus>,
    /// The last messages at each tap point (`source`, and each block whose output the stream
    /// sees), when `MAGE_SERVICE_TAP=on`: development runs only, since they hold message data.
    #[serde(skip)]
    pub taps: BTreeMap<String, VecDeque<TapMessage>>,
    #[serde(skip)]
    pub tap_enabled: bool,
    /// The last error written to the log, and when: a repeated error is written again only
    /// every [`ERROR_LOG_EVERY`].
    #[serde(skip)]
    pub error_logged: Option<(String, std::time::Instant)>,
}

/// A table of the source's initial copy: rows by the server's estimate (when it has one),
/// rows read, and whether every sink took them all.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct TableCopyStatus {
    pub table: String,
    pub estimate: Option<i64>,
    pub copied: i64,
    pub done: bool,
}

/// How often an error that keeps coming back is written to the log again.
const ERROR_LOG_EVERY: Duration = Duration::from_secs(30);

/// A message seen at a tap point.
#[derive(Debug, Clone, Serialize)]
pub struct TapMessage {
    pub partition: u32,
    pub position: Option<i64>,
    pub value: serde_json::Value,
}

/// Messages kept per tap point.
pub const TAP_SIZE: usize = 50;

/// Keeps the last messages of a batch at a tap point; only those are decoded.
fn tap(status: &SharedStatus, point: &str, batch: &RecordBatch) {
    let Ok(messages) = read_envelope(batch) else {
        return;
    };
    let start = messages.len().saturating_sub(TAP_SIZE);
    if let Ok(mut s) = status.lock() {
        let kept = s.taps.entry(point.to_string()).or_default();
        for message in &messages[start..] {
            let value = serde_json::from_slice(&message.value).unwrap_or_else(|_| {
                serde_json::Value::String(String::from_utf8_lossy(&message.value).into_owned())
            });
            if kept.len() == TAP_SIZE {
                kept.pop_front();
            }
            kept.push_back(TapMessage {
                partition: message.partition,
                position: message.position,
                value,
            });
        }
    }
}

/// What one block did since the stream started: messages in and out, batches, batch errors,
/// and the median and 95th percentile of its time on a batch over the last batches.
#[derive(Debug, Clone, Default, Serialize)]
pub struct BlockStatus {
    pub block: String,
    pub messages_in: u64,
    pub messages_out: u64,
    pub batches: u64,
    pub errors: u64,
    pub p50_ms: f64,
    pub p95_ms: f64,
    #[serde(skip)]
    recent_micros: VecDeque<u64>,
}

/// Batches each block's percentiles cover.
const BLOCK_WINDOW: usize = 200;

impl BlockStatus {
    fn record(&mut self, stats: &mage_stream_ports::BlockStats) {
        self.messages_in += stats.messages_in;
        self.messages_out += stats.messages_out;
        self.batches += 1;
        if self.recent_micros.len() == BLOCK_WINDOW {
            self.recent_micros.pop_front();
        }
        self.recent_micros.push_back(stats.micros);
        let mut sorted: Vec<u64> = self.recent_micros.iter().copied().collect();
        sorted.sort_unstable();
        let at = |q: f64| {
            let index = mage_num::f64_to_usize(((sorted.len() as f64 - 1.0) * q).round());
            sorted[index.min(sorted.len() - 1)] as f64 / 1000.0
        };
        self.p50_ms = at(0.5);
        self.p95_ms = at(0.95);
    }
}

fn block_status<'a>(status: &'a mut StreamStatus, block: &str) -> &'a mut BlockStatus {
    let index = if let Some(index) = status.blocks.iter().position(|b| b.block == block) {
        index
    } else {
        status.blocks.push(BlockStatus {
            block: block.to_string(),
            ..BlockStatus::default()
        });
        status.blocks.len() - 1
    };
    &mut status.blocks[index]
}

/// Seconds of history a stream's status keeps.
pub const HISTORY_SECONDS: usize = 60;

fn push_bounded<T>(series: &mut VecDeque<T>, value: T) {
    if series.len() == HISTORY_SECONDS {
        series.pop_front();
    }
    series.push_back(value);
}

#[derive(Debug, Clone, Copy, Default, Serialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum StreamState {
    #[default]
    Starting,
    Running,
    /// Paused from the API or the console: nothing new is read, work in flight finishes.
    Paused,
    Draining,
    /// Stopped by an error that needs a person: a poison batch or a rejecting sink.
    Failed,
    Finished,
}

impl StreamStatus {
    /// Keeps an error as the stream's last one, with its time.
    pub fn set_error(&mut self, message: impl Into<String>) {
        self.last_error = Some(message.into());
        self.last_error_at =
            Some(chrono::Utc::now().to_rfc3339_opts(chrono::SecondsFormat::Millis, true));
    }
}

pub type SharedStatus = Arc<Mutex<StreamStatus>>;

pub struct StreamParts {
    pub name: String,
    pub source: Box<dyn Source>,
    /// Each sink with the block whose output it writes; None writes the source's messages.
    pub sinks: Vec<(Arc<dyn Sink>, Option<String>)>,
    pub dead_letter: Option<Arc<dyn Sink>>,
    /// None sends the source's messages to the sinks unchanged.
    pub transform: Option<Box<dyn TransformSession>>,
    pub config: RunnerConfig,
    pub shutdown_deadline: Duration,
    /// Stops the blocks' work. The driver cancels it when the stream ends (every batch done,
    /// the shutdown deadline, an error), never when it is only asked to stop: the batches in
    /// flight finish first.
    pub cancel: CancellationToken,
    /// Paused from the API or the console: the source stops fetching while batches in flight
    /// finish and commit. None for a stream nobody pauses.
    pub pause: Option<tokio::sync::watch::Receiver<bool>>,
    /// Keep the last messages at each tap point (`MAGE_SERVICE_TAP=on`, development runs).
    pub tap: bool,
    /// Event time and late messages (manifest `time`).
    pub time: Option<crate::stream_time::Lateness>,
    /// Exactly-once delivery (manifest `delivery`): commits go through it, not the source.
    pub transaction: Option<Arc<dyn mage_stream_ports::Transaction>>,
}

/// Work for the transform lane, in order.
enum LaneJob {
    Transform(BatchId, RecordBatch),
    /// Save the state as of these positions before the source commits them.
    Committed(
        Vec<mage_stream_core::Commit>,
        tokio::sync::oneshot::Sender<Result<(), String>>,
    ),
    Revoked(PartitionId),
    /// Exactly-once: the transaction with these positions committed.
    TransactionCommitted(Vec<mage_stream_core::Commit>),
}

enum Internal {
    Event(Event),
    /// A transform finished: each block's output, or the error.
    Transformed(BatchId, Result<TransformOutput, TransformError>),
    RetryNow(Operation),
    /// A sink's write of a batch has not finished after this long ([`SLOW_WRITE_EVERY`]).
    SlowWrite(SinkId, BatchId, Duration),
}

/// How often a write that has not finished is reported: a sink waiting on a lock, or on a
/// server that takes requests and answers none, held the stream without a word.
const SLOW_WRITE_EVERY: Duration = Duration::from_secs(300);

/// Waits for a sink's work, reporting it every [`SLOW_WRITE_EVERY`] until it finishes. The
/// work is not cancelled: a write cut off part way leaves its connection in a state nobody
/// knows.
async fn watched<F: std::future::Future>(
    future: F,
    sink: SinkId,
    id: BatchId,
    events: &mpsc::UnboundedSender<Internal>,
) -> F::Output {
    let started = tokio::time::Instant::now();
    let mut future = std::pin::pin!(future);
    loop {
        tokio::select! {
            output = &mut future => return output,
            () = tokio::time::sleep(SLOW_WRITE_EVERY) => {
                let _ = events.send(Internal::SlowWrite(sink, id, started.elapsed()));
            }
        }
    }
}

struct WriteJob {
    id: BatchId,
    batch: RecordBatch,
    meta: BatchMeta,
    /// The batch's rejected messages for the dead-letter sink, confirmed as
    /// [`SinkId::REJECTED_ROWS`], not the whole batch.
    rows: bool,
}

/// Batches a writer has handed to its sink and awaits the confirmation of.
const WRITES_IN_FLIGHT: usize = 4;

/// What the stream tells a writer about its batches.
#[derive(Debug, Clone, Copy)]
enum WriterControl {
    /// Write the failed batch again.
    Retry(BatchId),
    /// The batch was dropped (its partition went to another owner): not written again.
    Cancel(BatchId),
}

/// A sink's writer: hands batches to the sink in order, up to [`WRITES_IN_FLIGHT`] awaiting
/// their confirmation (a sink that does not split the two confirms each at once), and
/// reports receipts in order. After a failure it hands over nothing new until the batches in
/// flight are confirmed, then waits for each failed batch's retry, in order, before going on;
/// a batch the stream dropped is skipped. It waited for the retry of a dropped batch, which
/// never comes, and every later batch waited behind it (I-202).
fn spawn_writer(
    sink: Arc<dyn Sink>,
    sink_id: SinkId,
    dead_letter: bool,
    events: mpsc::UnboundedSender<Internal>,
) -> (
    mpsc::UnboundedSender<WriteJob>,
    mpsc::UnboundedSender<WriterControl>,
) {
    let (jobs_tx, mut jobs) = mpsc::unbounded_channel::<WriteJob>();
    let (control_tx, mut control) = mpsc::unbounded_channel::<WriterControl>();
    tokio::spawn(async move {
        let report = |job: &WriteJob, result: &Result<(), ConnectorError>| {
            let sink = if job.rows {
                SinkId::REJECTED_ROWS
            } else {
                sink_id
            };
            let event = match (result, dead_letter && !job.rows) {
                (Ok(()), false) => Event::SinkReceipt { id: job.id, sink },
                (Ok(()), true) => Event::DeadLetterReceipt(job.id),
                (Err(error), false) => Event::SinkFailed {
                    id: job.id,
                    sink,
                    retryable: error.retryable,
                    error: error.message.clone(),
                },
                (Err(error), true) => Event::DeadLetterFailed {
                    id: job.id,
                    error: error.message.clone(),
                },
            };
            events.send(Internal::Event(event)).is_ok()
        };
        let mut in_flight: std::collections::VecDeque<(
            WriteJob,
            tokio::task::JoinHandle<Result<(), ConnectorError>>,
        )> = VecDeque::default();
        let mut failed: Vec<WriteJob> = Vec::new();
        let mut scheduled: std::collections::HashSet<BatchId> = std::collections::HashSet::new();
        let mut cancelled: std::collections::HashSet<BatchId> = std::collections::HashSet::new();
        let note =
            |message: WriterControl,
             scheduled: &mut std::collections::HashSet<BatchId>,
             cancelled: &mut std::collections::HashSet<BatchId>| match message {
                WriterControl::Retry(id) => {
                    scheduled.insert(id);
                }
                WriterControl::Cancel(id) => {
                    cancelled.insert(id);
                }
            };
        let mut open = true;
        loop {
            if failed.is_empty() && open && in_flight.len() < WRITES_IN_FLIGHT {
                let next = if in_flight.is_empty() {
                    jobs.recv().await
                } else {
                    tokio::select! {
                        biased;
                        done = &mut in_flight.front_mut().expect("in flight").1 => {
                            let (job, _) = in_flight.pop_front().expect("in flight");
                            let result = done.unwrap_or_else(|e| {
                                Err(ConnectorError::retryable(format!("the sink's write stopped: {e}")))
                            });
                            if !report(&job, &result) {
                                return;
                            }
                            if result.is_err() {
                                failed.push(job);
                            }
                            continue;
                        }
                        job = jobs.recv() => job,
                    }
                };
                let Some(job) = next else {
                    open = false;
                    continue;
                };
                while let Ok(message) = control.try_recv() {
                    note(message, &mut scheduled, &mut cancelled);
                }
                // A dropped batch is not written: its next owner reads it again.
                if cancelled.remove(&job.id) {
                    continue;
                }
                let queued = connector_call("the sink", async {
                    sink.queue(&job.batch, &job.meta).await
                });
                match watched(queued, sink_id, job.id, &events).await {
                    Ok(confirmation) => {
                        let handle = tokio::spawn(confirmation);
                        in_flight.push_back((job, handle));
                    }
                    Err(error) => {
                        if !report(&job, &Err(error)) {
                            return;
                        }
                        failed.push(job);
                    }
                }
                continue;
            }
            if let Some((job, handle)) = in_flight.pop_front() {
                let result = watched(handle, sink_id, job.id, &events)
                    .await
                    .unwrap_or_else(|e| {
                        Err(if e.is_panic() {
                            // A bug: trying again would only stop the same way.
                            ConnectorError::fatal(format!(
                                "the sink stopped on a bug (a panic): {}",
                                mage_stream_ports::unwind::panic_message(e.into_panic().as_ref())
                            ))
                        } else {
                            ConnectorError::retryable(format!("the sink's write stopped: {e}"))
                        })
                    });
                if !report(&job, &result) {
                    return;
                }
                if result.is_err() {
                    failed.push(job);
                }
                continue;
            }
            if failed.is_empty() {
                // Nothing in flight, nothing failed, and no more jobs.
                return;
            }
            // Each failed batch again, in order, once the machine schedules its retry; a
            // retry writes the batch whole, as before.
            'jobs: for job in std::mem::take(&mut failed) {
                loop {
                    // A later batch's retry can come first: it is kept for its turn.
                    while !scheduled.remove(&job.id) {
                        if cancelled.remove(&job.id) {
                            continue 'jobs;
                        }
                        match control.recv().await {
                            Some(message) => note(message, &mut scheduled, &mut cancelled),
                            None => return,
                        }
                    }
                    let written = connector_call("the sink", async {
                        sink.write(&job.batch, &job.meta).await
                    });
                    let result = watched(written, sink_id, job.id, &events).await;
                    if !report(&job, &result) {
                        return;
                    }
                    if result.is_ok() {
                        break;
                    }
                }
            }
        }
    });
    (jobs_tx, control_tx)
}

/// Fatal source errors in a row after which a stream stops (one alone may be a connector
/// calling a passing problem fatal).
const FATAL_SOURCE_FAILURES: u32 = 3;

/// The wait before reading again after `failures` source errors in a row: 0.5 s, doubling,
/// at most 30 s. A fixed 0.5 s asked an unreachable broker twice a second for as long as it
/// was down.
fn source_retry_wait(failures: u32) -> Duration {
    let millis = 500u64.saturating_mul(1u64 << failures.saturating_sub(1).min(16));
    Duration::from_millis(millis.min(30_000))
}

/// The dead-letter copy of a batch's rejected messages, each with its own error.
fn rejected_rows(
    batch: &RecordBatch,
    stream: &str,
    errors: &[RowError],
) -> Result<RecordBatch, ConnectorError> {
    let messages = read_envelope(batch).map_err(|e| ConnectorError::fatal(e.to_string()))?;
    let mut builder = EnvelopeBuilder::new();
    for error in errors {
        let Some(message) = messages.get(error.row) else {
            continue;
        };
        let mut message = message.clone();
        message.headers.push(Header {
            key: "mage-stream".into(),
            value: stream.as_bytes().to_vec(),
        });
        message.headers.push(Header {
            key: "mage-error".into(),
            value: error.error.as_bytes().to_vec(),
        });
        builder.push(&message);
    }
    builder
        .finish()
        .map_err(|e| ConnectorError::fatal(e.to_string()))
}

/// The dead-letter copy of a batch: its messages with the error in headers.
fn dead_letter_batch(
    batch: &RecordBatch,
    stream: &str,
    error: &str,
) -> Result<RecordBatch, ConnectorError> {
    let mut messages = read_envelope(batch).map_err(|e| ConnectorError::fatal(e.to_string()))?;
    let mut builder = EnvelopeBuilder::new();
    for message in &mut messages {
        message.headers.push(Header {
            key: "mage-stream".into(),
            value: stream.as_bytes().to_vec(),
        });
        message.headers.push(Header {
            key: "mage-error".into(),
            value: error.as_bytes().to_vec(),
        });
        builder.push(message);
    }
    builder
        .finish()
        .map_err(|e| ConnectorError::fatal(e.to_string()))
}

/// How long an instance may read no partition before it says so.
const IDLE_WARNING_AFTER: Duration = Duration::from_secs(60);

/// Shows each partition's watermark in the status.
fn show_watermarks(status: &SharedStatus, lateness: &crate::stream_time::Lateness) {
    let watermarks = lateness.watermarks();
    count(status, |s| {
        for (partition, watermark) in watermarks {
            s.watermarks.insert(
                partition,
                chrono::DateTime::from_timestamp_millis(watermark)
                    .map(|t| t.to_rfc3339_opts(chrono::SecondsFormat::Millis, true))
                    .unwrap_or_default(),
            );
        }
    });
}

/// How a stream's run ended.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RunEnd {
    /// Finished, stopped with the service, or stopped by an error that needs a person.
    Stopped,
    /// Its exactly-once transaction was aborted by a failure that may pass on its own (a lost
    /// connection to the database or the broker, a revoke), or the positions it starts from
    /// could not be read for such a reason: nothing past the last commit is visible, so
    /// starting again from there loses and repeats nothing (I-946).
    TransactionLost,
}

/// A writer task's inputs: the batches to write, and retries and cancellations.
type Writer = (
    mpsc::UnboundedSender<WriteJob>,
    mpsc::UnboundedSender<WriterControl>,
);

/// Runs the stream until it finishes (a finite source, a shutdown) or stops on an error.
pub async fn run(
    mut parts: StreamParts,
    status: SharedStatus,
    shutdown: CancellationToken,
) -> RunEnd {
    let (tx, mut rx) = mpsc::unbounded_channel::<Internal>();
    let transform = parts.transform.take();
    // Only a session that keeps state is asked before a commit: the question waits in the
    // lane behind the transform in progress, which delayed every commit by one.
    let keeps_state = transform.as_ref().is_some_and(|s| s.keeps_state());
    let (lane_tx, lane) = spawn_lane(transform, tx.clone(), parts.cancel.clone());
    let mut pause = parts.pause.take();
    let user_paused = pause.as_ref().is_some_and(|p| *p.borrow());
    let mut driver = Driver::new(parts, status, tx, lane_tx, keeps_state, user_paused);
    let mut ticker = tokio::time::interval(Duration::from_secs(1));
    ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);

    loop {
        driver.show_settled();
        let mut events: Vec<Event> = Vec::new();
        let source = &mut driver.source;
        tokio::select! {
            biased;
            () = shutdown.cancelled(), if driver.reading => {
                events.push(Event::Shutdown);
                driver.after(
                    driver.parts.shutdown_deadline,
                    Internal::Event(Event::DeadlinePassed),
                );
            }
            Some(message) = rx.recv() => driver.on_message(message, &mut events),
            // Before the source: a source that answers at once (Idle) must not starve the
            // pause switch or the ticker.
            changed = pause_changed(&mut pause) => match changed {
                Ok(paused) => driver.on_pause(paused),
                Err(_) => pause = None,
            },
            _ = ticker.tick() => driver.on_tick(&mut events),
            // The read stays in flight across turns (`stream_source.rs`).
            event = source.next(), if driver.reading => {
                driver.on_source(event, &mut events).await;
            }
        }
        for event in events {
            driver.step(event).await;
        }
        if driver.is_done() {
            break;
        }
    }
    driver.close(lane).await
}

/// The pause switch's next value; never, for a stream nobody pauses.
async fn pause_changed(
    pause: &mut Option<tokio::sync::watch::Receiver<bool>>,
) -> Result<bool, tokio::sync::watch::error::RecvError> {
    match pause.as_mut() {
        Some(receiver) => receiver.changed().await.map(|()| *receiver.borrow()),
        None => std::future::pending().await,
    }
}

/// The transform lane: one task that transforms batches in order and answers the stream's
/// questions about state between them. It ends when the stream drops its sender, closing
/// the session; batches still waiting when `cancel` fires are left.
fn spawn_lane(
    mut transform: Option<Box<dyn TransformSession>>,
    events: mpsc::UnboundedSender<Internal>,
    cancel: CancellationToken,
) -> (mpsc::UnboundedSender<LaneJob>, tokio::task::JoinHandle<()>) {
    let (lane_tx, mut lane_rx) = mpsc::unbounded_channel::<LaneJob>();
    let lane = tokio::spawn(async move {
        while let Some(job) = lane_rx.recv().await {
            let (id, batch) = match job {
                LaneJob::Transform(..) if cancel.is_cancelled() => continue,
                LaneJob::Transform(id, batch) => (id, batch),
                LaneJob::Committed(commits, reply) => {
                    let saved = match transform.as_mut() {
                        Some(session) => unwinding(async { session.committed(&commits).await })
                            .await
                            .unwrap_or_else(|panic| {
                                Err(format!("the blocks stopped on a bug (a panic): {panic}"))
                            }),
                        None => Ok(()),
                    };
                    let _ = reply.send(saved);
                    continue;
                }
                LaneJob::TransactionCommitted(commits) => {
                    if let Some(session) = transform.as_mut() {
                        session.transaction_committed(&commits);
                    }
                    continue;
                }
                LaneJob::Revoked(partition) => {
                    if let Some(session) = transform.as_mut() {
                        session.revoked(partition);
                    }
                    continue;
                }
            };
            let result = match transform.as_mut() {
                Some(session) => unwinding(async { session.transform(batch).await })
                    .await
                    .unwrap_or_else(|panic| {
                        Err(TransformError::Crash(format!(
                            "the blocks stopped on a bug (a panic): {panic}"
                        )))
                    }),
                None => Ok(TransformOutput {
                    outputs: BTreeMap::default(),
                    row_errors: Vec::new(),
                    blocks: Vec::new(),
                    broadcast: None,
                }),
            };
            if events.send(Internal::Transformed(id, result)).is_err() {
                break;
            }
        }
        if let Some(session) = transform.as_mut() {
            session.close().await;
        }
    });
    (lane_tx, lane)
}

/// A running stream between two events: what the driver keeps, with a method for each
/// kind of event and effect.
struct Driver {
    parts: StreamParts,
    status: SharedStatus,
    tx: mpsc::UnboundedSender<Internal>,
    machine: RunnerMachine,
    /// One writer per sink, in the order of `parts.sinks`, plus the dead-letter sink's.
    writers: Vec<Writer>,
    dead_letter_writer: Option<Writer>,
    /// The block each sink writes the output of; None writes the source's messages.
    sink_after: Vec<Option<String>>,
    /// The blocks a sink follows.
    sink_fed: BTreeSet<String>,
    /// A sink follows the source itself: its messages are written as read.
    source_fed: bool,
    /// Each batch's span and its transform and writes, when tracing is on (`stream_trace.rs`).
    batch_traces: crate::stream_trace::BatchTraces,
    lane_tx: mpsc::UnboundedSender<LaneJob>,
    keeps_state: bool,
    tapping: bool,
    inputs: HashMap<BatchId, (RecordBatch, BatchMeta)>,
    /// With event time: a batch's on-time messages, when some were late, with the row in
    /// the batch of each, and the late ones for the dead-letter sink.
    on_time: HashMap<BatchId, (RecordBatch, Vec<usize>, Vec<RowError>)>,
    time: Option<crate::stream_time::Lateness>,
    outputs: HashMap<BatchId, BTreeMap<String, RecordBatch>>,
    /// Messages of a batch that failed on their own, by their row in the batch.
    rejected: HashMap<BatchId, Vec<RowError>>,
    reading: bool,
    /// Source errors in a row: retried with a growing wait; fatal ones stop the stream.
    source_failures: u32,
    fatal_source_failures: u32,
    assigned: BTreeSet<PartitionId>,
    idle_warned: bool,
    /// The source's caught-up time last handed to the sinks, and whether a hand-over runs.
    told_through: i64,
    telling: Arc<std::sync::atomic::AtomicBool>,
    /// Each sink's last error handing it over, so a repeated one is written once.
    told_errors: Arc<Mutex<BTreeMap<usize, String>>>,
    /// The counters at the last tick, for the rates.
    last_in: u64,
    last_out: u64,
    started: std::time::Instant,
    /// Timer batches made so far: their seq, with `BatchId`'s timer bit.
    timer_batches: u64,
    user_paused: bool,
    /// The source; `parts.source` holds `Lent`.
    source: crate::stream_source::SourceSlot,
    /// The source has answered once: until then the stream shows Starting. A PostgreSQL
    /// source makes its slot on its first call, and a change committed before the slot is
    /// consistent is never read, so Running before that lost changes (I-360).
    connected: bool,
    end: RunEnd,
    dead_letters: DeadLetterLog,
    /// The sinks know that the source's messages have keys.
    keys_told: bool,
}

/// Whether a message of the batch has a key.
fn has_keys(batch: &RecordBatch) -> bool {
    batch
        .column_by_name("key")
        .is_some_and(|keys| keys.null_count() < keys.len())
}

/// The log lines of dead letters: the first at once, then at most one every
/// [`ERROR_LOG_EVERY`] with how many went since. They were only counted in the status, and a
/// topic went to its dead letters without a word in the log.
#[derive(Default)]
struct DeadLetterLog {
    written: Option<std::time::Instant>,
    waiting: u64,
}

impl DeadLetterLog {
    /// The messages to report now, those since the last line included; None while the last
    /// line is recent.
    fn due(&mut self, messages: u64, now: std::time::Instant) -> Option<u64> {
        self.waiting += messages;
        if self
            .written
            .is_some_and(|at| now.duration_since(at) < ERROR_LOG_EVERY)
        {
            return None;
        }
        self.written = Some(now);
        Some(std::mem::take(&mut self.waiting))
    }

    fn note(&mut self, stream: &str, messages: u64, error: &str, now: std::time::Instant) {
        if let Some(messages) = self.due(messages, now) {
            crate::log::warn(&format!(
                "Stream {stream}: {messages} message(s) to the dead-letter sink; the last \
                 error: {error}"
            ));
        }
    }
}

impl Driver {
    fn new(
        mut parts: StreamParts,
        status: SharedStatus,
        tx: mpsc::UnboundedSender<Internal>,
        lane_tx: mpsc::UnboundedSender<LaneJob>,
        keeps_state: bool,
        user_paused: bool,
    ) -> Driver {
        let tapping = parts.tap;
        count(&status, |s| s.tap_enabled = tapping);
        let source = crate::stream_source::SourceSlot::new(std::mem::replace(
            &mut parts.source,
            Box::new(crate::stream_source::Lent),
        ));
        let sink_after: Vec<Option<String>> = parts.sinks.iter().map(|(_, a)| a.clone()).collect();
        let writers = parts
            .sinks
            .iter()
            .enumerate()
            .map(|(index, (sink, _))| {
                spawn_writer(
                    sink.clone(),
                    SinkId(u16::try_from(index).unwrap_or(u16::MAX)),
                    false,
                    tx.clone(),
                )
            })
            .collect();
        let dead_letter_writer = parts
            .dead_letter
            .clone()
            .map(|sink| spawn_writer(sink, SinkId::DEAD_LETTER, true, tx.clone()));
        set_state(
            &status,
            if user_paused {
                StreamState::Paused
            } else {
                StreamState::Starting
            },
        );
        Driver {
            machine: RunnerMachine::new(parts.config.clone()),
            batch_traces: crate::stream_trace::BatchTraces::new(&parts.name, sink_after.clone()),
            sink_fed: sink_after.iter().flatten().cloned().collect(),
            source_fed: sink_after.iter().any(Option::is_none),
            sink_after,
            writers,
            dead_letter_writer,
            time: parts.time.take(),
            parts,
            status,
            tx,
            lane_tx,
            keeps_state,
            tapping,
            inputs: HashMap::new(),
            on_time: HashMap::new(),
            outputs: HashMap::new(),
            rejected: HashMap::new(),
            reading: true,
            source_failures: 0,
            fatal_source_failures: 0,
            assigned: BTreeSet::new(),
            idle_warned: false,
            told_through: i64::MIN,
            telling: Arc::new(std::sync::atomic::AtomicBool::new(false)),
            told_errors: Arc::default(),
            last_in: 0,
            last_out: 0,
            started: std::time::Instant::now(),
            timer_batches: 0,
            user_paused,
            source,
            connected: false,
            end: RunEnd::Stopped,
            dead_letters: DeadLetterLog::default(),
            keys_told: false,
        }
    }

    /// Sends `message` to the driver after `delay`.
    fn after(&self, delay: Duration, message: Internal) {
        let tx = self.tx.clone();
        tokio::spawn(async move {
            tokio::time::sleep(delay).await;
            let _ = tx.send(message);
        });
    }

    fn show_settled(&self) {
        let settled = self.user_paused && self.machine.tracker().is_settled();
        if let Ok(mut s) = self.status.lock()
            && s.settled != settled
        {
            s.settled = settled;
        }
    }

    fn is_done(&self) -> bool {
        let state = self.status.lock().map(|s| s.state).unwrap_or_default();
        self.machine.is_finished() || state == StreamState::Failed
    }

    /// A message from the writers, the lane or a timer.
    fn on_message(&mut self, message: Internal, events: &mut Vec<Event>) {
        match message {
            Internal::SlowWrite(sink, id, waited) => {
                record_error(
                    &self.status,
                    &self.parts.name,
                    &format!(
                        "sink {} has been writing {id} for {} min: it may wait on a lock, or \
                         on a server that takes requests and answers none",
                        sink.0,
                        waited.as_secs() / 60
                    ),
                );
            }
            Internal::Event(event) => {
                match &event {
                    Event::SinkReceipt { id, sink } => {
                        self.batch_traces.write_finished(*id, *sink, None);
                    }
                    Event::SinkFailed {
                        id, sink, error, ..
                    } => {
                        self.batch_traces.write_finished(*id, *sink, Some(error));
                    }
                    _ => {}
                }
                events.push(event);
            }
            Internal::Transformed(id, Ok(output)) => self.transformed(id, output, events),
            Internal::Transformed(id, Err(error)) => {
                self.batch_traces
                    .transform_finished(id, Some(&error.to_string()));
                let kind = match error {
                    TransformError::User(_) | TransformError::Protocol(_) => FailureKind::User,
                    TransformError::NotReady(_) => FailureKind::NotReady,
                    TransformError::Crash(_) => FailureKind::Crash,
                    TransformError::Timeout(_) => FailureKind::Timeout,
                };
                record_error(&self.status, &self.parts.name, &error.to_string());
                // A block's error reads "<block>: <message>".
                if let TransformError::User(message) | TransformError::NotReady(message) = &error
                    && let Some((block, _)) = message.split_once(": ")
                {
                    count(&self.status, |s| {
                        if s.blocks.iter().any(|b| b.block == block) {
                            block_status(s, block).errors += 1;
                        }
                    });
                }
                events.push(Event::TransformFailed {
                    id,
                    kind,
                    error: error.to_string(),
                });
            }
            Internal::RetryNow(operation) => self.retry(&operation),
        }
    }

    /// A batch's blocks finished: their outputs wait for the sinks, and messages that failed
    /// on their own for the dead-letter sink.
    fn transformed(&mut self, id: BatchId, output: TransformOutput, events: &mut Vec<Event>) {
        if let Some(versions) = &output.broadcast {
            self.batch_traces.broadcast(id, versions);
        }
        self.batch_traces.transform_finished(id, None);
        if self.tapping {
            for (block, batch) in &output.outputs {
                tap(&self.status, block, batch);
            }
        }
        // The messages handed to the sinks: those of the blocks sinks follow (a tapped run
        // returns every block's output, and counts the same as one that is not), and the
        // source's own when a sink follows the source.
        let direct = match self.inputs.get(&id) {
            Some((input, _)) if self.source_fed && !id.is_timer() => self
                .on_time
                .get(&id)
                .map_or(input, |(kept, _, _)| kept)
                .num_rows(),
            _ => 0,
        };
        let rows: usize = direct
            + output
                .outputs
                .iter()
                .filter(|(block, _)| self.sink_fed.contains(block.as_str()))
                .map(|(_, batch)| batch.num_rows())
                .sum::<usize>();
        count(&self.status, |s| {
            s.messages_out += rows as u64;
            for stats in &output.blocks {
                block_status(s, &stats.block).record(stats);
            }
        });
        self.outputs.insert(id, output.outputs);
        let mut row_errors = output.row_errors;
        if !id.is_timer() {
            // What the blocks were handed: late messages went past them.
            let handed = self.on_time.get(&id).map_or_else(
                || {
                    self.inputs
                        .get(&id)
                        .map_or(0, |(batch, _)| batch.num_rows())
                },
                |(kept, _, _)| kept.num_rows(),
            );
            if handed > 0 {
                let refused = row_errors.len() >= handed;
                events.push(Event::Judged {
                    id,
                    verdict: if refused {
                        Verdict::Refused(u32::try_from(handed).unwrap_or(u32::MAX))
                    } else {
                        Verdict::Taken
                    },
                    error: row_errors
                        .first()
                        .filter(|_| refused)
                        .map(|e| e.error.clone())
                        .unwrap_or_default(),
                });
            }
        }
        if let Some((_, kept, late)) = self.on_time.get(&id) {
            // The blocks saw the on-time messages: their rows, back to the batch's.
            for error in &mut row_errors {
                error.row = kept.get(error.row).copied().unwrap_or(error.row);
            }
            row_errors.extend(late.iter().cloned());
            row_errors.sort_by_key(|e| e.row);
        }
        if let Some(first) = row_errors.first() {
            events.push(Event::RowsRejected {
                id,
                count: row_errors.len(),
                error: first.error.clone(),
            });
            self.rejected.insert(id, row_errors);
        }
        events.push(Event::TransformDone(id));
    }

    /// The machine's retry is due.
    fn retry(&mut self, operation: &Operation) {
        count(&self.status, |s| s.retries += 1);
        match *operation {
            Operation::Transform(id) => {
                if let Some((batch, _)) = self.inputs.get(&id) {
                    let batch = self.on_time.get(&id).map_or(batch, |(kept, _, _)| kept);
                    self.batch_traces.transform_started(id);
                    let _ = self.lane_tx.send(LaneJob::Transform(id, batch.clone()));
                }
            }
            Operation::Write(id, SinkId::REJECTED_ROWS) | Operation::DeadLetter(id) => {
                if let Some((_, retry)) = &self.dead_letter_writer {
                    let _ = retry.send(WriterControl::Retry(id));
                }
            }
            Operation::Write(id, sink) => {
                if let Some((_, retry)) = self.writers.get(usize::from(sink.0)) {
                    self.batch_traces.write_started(id, sink);
                    let _ = retry.send(WriterControl::Retry(id));
                }
            }
        }
    }

    /// The pause switch moved.
    fn on_pause(&mut self, paused: bool) {
        if paused == self.user_paused || !self.reading {
            return;
        }
        self.user_paused = paused;
        for partition in &self.assigned {
            if paused {
                self.source.now().pause(*partition);
            } else if !self.machine.is_paused(*partition) {
                self.source.now().resume(*partition);
            }
        }
        set_state(
            &self.status,
            if paused {
                StreamState::Paused
            } else if self.connected {
                StreamState::Running
            } else {
                StreamState::Starting
            },
        );
        crate::log::info(&format!(
            "Stream {} {}.",
            self.parts.name,
            if paused {
                "paused: nothing new is read"
            } else {
                "resumed"
            }
        ));
    }

    /// Once a second: the clock moves watermarks and timers, the status gets its rates.
    fn on_tick(&mut self, events: &mut Vec<Event>) {
        events.push(Event::Tick);
        // Quiet partitions' watermarks move on with the clock (event_time idle_ms).
        if let Some(lateness) = self.time.as_mut() {
            lateness.idle();
            show_watermarks(&self.status, lateness);
        }
        // Keyed state's timers fire on idle partitions too: each partition with nothing in
        // flight gets a timer batch, which the session answers at once when no timer is due
        // (arrival-time timers; event time waits for events).
        if self.keeps_state && self.reading && !self.user_paused {
            self.timer_batches(events);
        }
        self.show_progress();
        self.tell_caught_up();
        self.warn_when_idle();
    }

    fn timer_batches(&mut self, events: &mut Vec<Event>) {
        for (partition, epoch) in self.machine.idle_partitions() {
            self.timer_batches += 1;
            let mut builder = EnvelopeBuilder::new();
            builder.push(&mage_stream_ports::timer_tick(partition.0));
            let Ok(batch) = builder.finish() else {
                continue;
            };
            let tag = self.timer_batches.to_be_bytes().to_vec();
            let meta = BatchMeta {
                id: BatchId {
                    partition,
                    epoch,
                    seq: mage_stream_core::TIMER_SEQ | self.timer_batches,
                },
                first: mage_stream_core::Position::Opaque(tag.clone()),
                last: mage_stream_core::Position::Opaque(tag),
                records: 0,
                bytes: 0,
            };
            self.inputs.insert(meta.id, (batch, meta.clone()));
            events.push(Event::TimerBatch(meta));
        }
    }

    fn show_progress(&mut self) {
        let lag = self.source.lag();
        let copy = self.source.copy_progress();
        let assigned = self.assigned.len();
        let (last_in, last_out) = (&mut self.last_in, &mut self.last_out);
        count(&self.status, |s| {
            let total_lag: i64 = lag.values().sum();
            push_bounded(&mut s.rate_in, s.messages_in.saturating_sub(*last_in));
            push_bounded(&mut s.rate_out, s.messages_out.saturating_sub(*last_out));
            push_bounded(&mut s.lag_history, total_lag);
            *last_in = s.messages_in;
            *last_out = s.messages_out;
            s.lag = lag;
            s.assigned = assigned;
            if !copy.is_empty() {
                s.copy = copy
                    .into_iter()
                    .map(|t| TableCopyStatus {
                        table: t.table,
                        estimate: t.estimate,
                        copied: t.copied,
                        done: t.done,
                    })
                    .collect();
            }
        });
    }

    /// Nothing more to read: sinks that keep how far they are move on (a history's progress,
    /// which lookups as of a later time wait for).
    fn tell_caught_up(&mut self) {
        let Some(through) = self.source.caught_up() else {
            return;
        };
        if through <= self.told_through
            || self.telling.swap(true, std::sync::atomic::Ordering::AcqRel)
        {
            return;
        }
        self.told_through = through;
        let sinks: Vec<Arc<dyn Sink>> = self
            .parts
            .sinks
            .iter()
            .map(|(sink, _)| sink.clone())
            .collect();
        let (telling, told_errors, name) = (
            self.telling.clone(),
            self.told_errors.clone(),
            self.parts.name.clone(),
        );
        tokio::spawn(async move {
            for (index, sink) in sinks.iter().enumerate() {
                let result =
                    connector_call("the sink", async { sink.caught_up(through).await }).await;
                let mut errors = told_errors
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner);
                match result {
                    Ok(()) => {
                        errors.remove(&index);
                    }
                    Err(error) => {
                        if errors.get(&index) != Some(&error.message) {
                            crate::log::warn(&format!(
                                "Stream {name}: sink {index} could not keep how far it is: {}",
                                error.message
                            ));
                            errors.insert(index, error.message);
                        }
                    }
                }
            }
            telling.store(false, std::sync::atomic::Ordering::Release);
        });
    }

    /// More instances than partitions leave some idle: say so once (I-38).
    fn warn_when_idle(&mut self) {
        if self.assigned.is_empty()
            && !self.idle_warned
            && self.reading
            && self.started.elapsed() >= IDLE_WARNING_AFTER
            && self.source.capabilities().ack_kind == AckKind::Offset
        {
            self.idle_warned = true;
            count(&self.status, |s| s.alerts += 1);
            crate::log::warn(&format!(
                "Stream {}: this instance has read no partition for {} seconds. When the \
                 stream runs more instances than its topic has partitions, the extra ones \
                 stay idle until a partition is free.",
                self.parts.name,
                IDLE_WARNING_AFTER.as_secs()
            ));
        }
    }

    /// What the source answered.
    async fn on_source(
        &mut self,
        event: Result<SourceEvent, ConnectorError>,
        events: &mut Vec<Event>,
    ) {
        let event = match event {
            Ok(event) => {
                self.source_failures = 0;
                self.fatal_source_failures = 0;
                if !self.connected {
                    self.connected = true;
                    // Paused, draining or failed meanwhile: that state stays.
                    count(&self.status, |s| {
                        if s.state == StreamState::Starting {
                            s.state = StreamState::Running;
                        }
                    });
                }
                event
            }
            Err(error) => return self.source_failed(&error).await,
        };
        match event {
            SourceEvent::Batch { batch, meta } => self.read(batch, meta, events),
            SourceEvent::Assigned { partition, epoch } => {
                self.assigned.insert(partition);
                if self.user_paused {
                    self.source.now().pause(partition);
                }
                events.push(Event::Assigned { partition, epoch });
            }
            SourceEvent::Revoking {
                partition,
                epoch,
                within,
            } => {
                self.assigned.remove(&partition);
                if let Some(lateness) = self.time.as_mut() {
                    lateness.forget(partition);
                }
                count(&self.status, |s| {
                    s.watermarks.remove(&partition.0);
                });
                events.push(Event::Revoking { partition, epoch });
                self.after(
                    within,
                    Internal::Event(Event::RevokeDeadline { partition, epoch }),
                );
            }
            SourceEvent::StartAgain(error) => {
                if error.retryable {
                    self.end = RunEnd::TransactionLost;
                }
                self.fail(&format!("stopped: {error}")).await;
            }
            SourceEvent::Idle => {
                events.push(Event::Tick);
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
            SourceEvent::End => events.push(Event::Shutdown),
        }
    }

    /// A batch read: kept until its positions commit, split by event time when the stream
    /// has it.
    fn read(&mut self, batch: RecordBatch, meta: BatchMeta, events: &mut Vec<Event>) {
        count(&self.status, |s| {
            s.batches += 1;
            s.messages_in += u64::from(meta.records);
        });
        if self.tapping {
            tap(&self.status, "source", &batch);
        }
        if let Some(lateness) = self.time.as_mut() {
            match lateness.split(&batch) {
                Ok(split) => {
                    count(&self.status, |s| {
                        s.late += split.late;
                        s.untimed += split.untimed;
                    });
                    show_watermarks(&self.status, lateness);
                    if let Some(kept) = split.on_time {
                        self.on_time
                            .insert(meta.id, (kept, split.kept, split.errors));
                    }
                }
                Err(error) => record_error(
                    &self.status,
                    &self.parts.name,
                    &format!("reading the event times: {error}"),
                ),
            }
        }
        if !self.keys_told && has_keys(&batch) {
            self.keys_told = true;
            for (sink, _) in &self.parts.sinks {
                sink.source_has_keys();
            }
        }
        self.inputs.insert(meta.id, (batch, meta.clone()));
        self.batch_traces.read(&meta);
        events.push(Event::BatchRead(meta));
    }

    async fn source_failed(&mut self, error: &ConnectorError) {
        let message = format!("the source failed: {error}");
        self.source_failures += 1;
        self.fatal_source_failures = if error.retryable {
            0
        } else {
            self.fatal_source_failures + 1
        };
        if self.fatal_source_failures >= FATAL_SOURCE_FAILURES {
            // Settings, permissions or a bug: reading again cannot succeed. The stream stops
            // and says why; nothing past the last commit is lost.
            let message = format!(
                "stopped: {message} ({} times in a row, and trying again cannot succeed)",
                self.fatal_source_failures
            );
            self.fail(&message).await;
        } else {
            record_error(&self.status, &self.parts.name, &message);
            if !(error.retryable && self.source.reconnects()) {
                tokio::time::sleep(source_retry_wait(self.source_failures)).await;
            }
        }
    }

    /// Stops the stream on an error that needs a person: an exactly-once transaction is
    /// aborted, so nothing past the last commit is visible.
    async fn fail(&mut self, message: &str) {
        if let Some(transaction) = &self.parts.transaction {
            transaction.abort().await;
        }
        crate::log::error(&format!("Stream {}: {message}", self.parts.name));
        keep_error(&self.status, message);
        set_state(&self.status, StreamState::Failed);
        self.source.now().failed(message);
    }

    /// Steps the machine with an event and performs its effects in order; applying one can
    /// step the machine again (a confirmed commit), and the effects of that step follow.
    async fn step(&mut self, event: Event) {
        let mut effects: VecDeque<Effect> = self.machine.step(event).into();
        while let Some(effect) = effects.pop_front() {
            self.apply(effect, &mut effects).await;
        }
    }

    async fn apply(&mut self, effect: Effect, effects: &mut VecDeque<Effect>) {
        match effect {
            Effect::Transform(id) => self.transform(id),
            Effect::Write { id, sink } => self.write(id, sink),
            Effect::Retry { operation, after } => self.after(after, Internal::RetryNow(operation)),
            Effect::DeadLetter { id, error } => self.dead_letter(id, &error),
            Effect::DeadLetterRows(id) => self.dead_letter_rows(id),
            Effect::Commit(commits) => self.commit(commits, effects).await,
            Effect::TimersDone { ids, saves } => self.timers_done(&ids, saves).await,
            Effect::Revoked { partition, epoch } => {
                let _ = self.lane_tx.send(LaneJob::Revoked(partition));
                self.source.now().revoked(partition, epoch);
            }
            Effect::Pause(partition) => self.source.now().pause(partition),
            // A paused stream stays paused when backpressure lifts.
            Effect::Resume(_) if self.user_paused => {}
            Effect::Resume(partition) => self.source.now().resume(partition),
            Effect::Cancel(ids) => self.cancel(&ids),
            Effect::StopReading => {
                self.reading = false;
                set_state(&self.status, StreamState::Draining);
            }
            Effect::Alert(message) => {
                count(&self.status, |s| s.alerts += 1);
                crate::log::warn(&format!("Stream {}: {message}", self.parts.name));
                // A sink retrying without end says why in the stream's status.
                keep_error(&self.status, &message);
            }
            Effect::Stop(reason) => self.stop(reason).await,
            Effect::Finished { unfinished } => self.finish(unfinished.len()).await,
        }
    }

    fn transform(&mut self, id: BatchId) {
        self.batch_traces.transform_started(id);
        let Some((batch, _)) = self.inputs.get(&id) else {
            return;
        };
        match self.on_time.get(&id) {
            // Every message was late: nothing for the blocks.
            Some((kept, _, _)) if kept.num_rows() == 0 => {
                let _ = self
                    .tx
                    .send(Internal::Transformed(id, Ok(TransformOutput::default())));
            }
            Some((kept, _, _)) => {
                let _ = self.lane_tx.send(LaneJob::Transform(id, kept.clone()));
            }
            None => {
                let _ = self.lane_tx.send(LaneJob::Transform(id, batch.clone()));
            }
        }
    }

    fn write(&mut self, id: BatchId, sink: SinkId) {
        self.batch_traces.write_started(id, sink);
        let index = usize::from(sink.0);
        let (Some((input, meta)), Some((jobs, _))) =
            (self.inputs.get(&id), self.writers.get(index))
        else {
            return;
        };
        // The output of the block the sink follows; a block that made nothing of this batch
        // writes an empty batch, which confirms it.
        let batch = match self.sink_after.get(index).cloned().flatten() {
            // A timer batch has no message of its own to pass through.
            None if id.is_timer() => RecordBatch::new_empty(mage_stream_ports::envelope_schema()),
            None => self
                .on_time
                .get(&id)
                .map_or(input, |(kept, _, _)| kept)
                .clone(),
            Some(block) => self
                .outputs
                .get(&id)
                .and_then(|o| o.get(&block))
                .cloned()
                .unwrap_or_else(|| RecordBatch::new_empty(mage_stream_ports::envelope_schema())),
        };
        let _ = jobs.send(WriteJob {
            id,
            batch,
            meta: meta.clone(),
            rows: false,
        });
    }

    fn dead_letter(&mut self, id: BatchId, error: &str) {
        let (Some((batch, meta)), Some((jobs, _))) =
            (self.inputs.get(&id), &self.dead_letter_writer)
        else {
            return;
        };
        let messages = batch.num_rows() as u64;
        count(&self.status, |s| {
            s.dead_lettered_batches += 1;
            s.dead_lettered_messages += messages;
        });
        self.dead_letters
            .note(&self.parts.name, messages, error, std::time::Instant::now());
        match dead_letter_batch(batch, &self.parts.name, error) {
            Ok(copy) => {
                let _ = jobs.send(WriteJob {
                    id,
                    batch: copy,
                    meta: meta.clone(),
                    rows: false,
                });
            }
            Err(e) => record_error(&self.status, &self.parts.name, &e.message),
        }
    }

    fn dead_letter_rows(&mut self, id: BatchId) {
        let (Some((batch, meta)), Some(errors), Some((jobs, _))) = (
            self.inputs.get(&id),
            self.rejected.get(&id),
            &self.dead_letter_writer,
        ) else {
            return;
        };
        let messages = errors.len() as u64;
        count(&self.status, |s| s.dead_lettered_messages += messages);
        let first = errors.first().map_or("", |e| e.error.as_str());
        self.dead_letters
            .note(&self.parts.name, messages, first, std::time::Instant::now());
        match rejected_rows(batch, &self.parts.name, errors) {
            Ok(copy) => {
                let _ = jobs.send(WriteJob {
                    id,
                    batch: copy,
                    meta: meta.clone(),
                    rows: true,
                });
            }
            Err(e) => record_error(&self.status, &self.parts.name, &e.message),
        }
    }

    /// Acknowledges positions: the blocks' state as of them is saved first, then the source
    /// (or the exactly-once transaction) commits them.
    async fn commit(
        &mut self,
        commits: Vec<mage_stream_core::Commit>,
        effects: &mut VecDeque<Effect>,
    ) {
        // State as of these positions is saved first: a restart then finds both at the same
        // point, never positions past their state.
        let (reply, saved) = tokio::sync::oneshot::channel();
        if self.keeps_state {
            let _ = self
                .lane_tx
                .send(LaneJob::Committed(commits.clone(), reply));
        } else {
            let _ = reply.send(Ok(()));
        }
        if let Ok(Err(error)) = saved.await {
            record_error(
                &self.status,
                &self.parts.name,
                &format!(
                    "saving the stream's state failed; the positions are not acknowledged: \
                     {error}"
                ),
            );
            return;
        }
        if self.keeps_state && self.parts.transaction.is_some() {
            crash_after_state_save();
        }
        // Exactly-once: the positions commit with the open transaction.
        let outcome = if let Some(transaction) = &self.parts.transaction {
            match connector_call("the transaction", async {
                transaction.commit(&commits).await
            })
            .await
            {
                Ok(()) => {
                    if self.keeps_state {
                        let _ = self
                            .lane_tx
                            .send(LaneJob::TransactionCommitted(commits.clone()));
                    }
                    CommitOutcome::Committed
                }
                Err(error) => {
                    // Nothing of it is visible: stop, and a restart reads from the last
                    // committed positions.
                    effects.extend(self.machine.step(Event::SinkFailed {
                        id: BatchId {
                            partition: commits[0].partition,
                            epoch: commits[0].epoch,
                            seq: 0,
                        },
                        sink: SinkId(0),
                        retryable: error.retryable,
                        error: format!("the commit failed: {}", error.message),
                    }));
                    return;
                }
            }
        } else {
            let mut source = self.source.now();
            unwinding(async { source.commit(&commits).await })
                .await
                .unwrap_or_else(|panic| {
                    CommitOutcome::Failed(ConnectorError::fatal(format!(
                        "the source's commit stopped on a bug (a panic): {panic}"
                    )))
                })
        };
        match outcome {
            CommitOutcome::Committed => {
                for commit in commits {
                    self.committed(&commit);
                    // A partition paused for unconfirmed batches resumes.
                    effects.extend(self.machine.step(Event::Committed(commit)));
                }
            }
            CommitOutcome::Stale => {}
            CommitOutcome::Failed(error) => {
                record_error(
                    &self.status,
                    &self.parts.name,
                    &format!("acknowledging failed: {error}"),
                );
            }
        }
    }

    /// Forgets the batches through a committed position.
    fn committed(&mut self, commit: &mage_stream_core::Commit) {
        self.batch_traces.committed(commit);
        self.inputs.retain(|id, (_, meta)| {
            !(id.partition == commit.partition
                && id.epoch == commit.epoch
                && meta.last <= commit.position)
        });
        let inputs = &self.inputs;
        self.outputs.retain(|id, _| inputs.contains_key(id));
        self.on_time.retain(|id, _| inputs.contains_key(id));
        self.rejected.retain(|id, _| inputs.contains_key(id));
        let (partition, position) = (commit.partition.0, commit.position.to_string());
        count(&self.status, |s| {
            s.acknowledged.insert(partition, position);
        });
    }

    async fn timers_done(&mut self, ids: &[BatchId], saves: Vec<mage_stream_core::Commit>) {
        for id in ids {
            self.inputs.remove(id);
            self.outputs.remove(id);
            self.rejected.remove(id);
        }
        // The state the timers changed is saved at the last acknowledged position, so a
        // restart does not fire them again.
        if self.keeps_state && !saves.is_empty() {
            let (reply, saved) = tokio::sync::oneshot::channel();
            let _ = self.lane_tx.send(LaneJob::Committed(saves, reply));
            if let Ok(Err(error)) = saved.await {
                record_error(
                    &self.status,
                    &self.parts.name,
                    &format!("saving the state of fired timers failed: {error}"),
                );
            }
        }
    }

    fn cancel(&mut self, ids: &[BatchId]) {
        self.batch_traces.cancelled(ids);
        for id in ids {
            self.inputs.remove(id);
            self.outputs.remove(id);
            self.rejected.remove(id);
            for (_, control) in self.writers.iter().chain(&self.dead_letter_writer) {
                let _ = control.send(WriterControl::Cancel(*id));
            }
        }
    }

    async fn stop(&mut self, reason: StopReason) {
        let message = match reason {
            StopReason::Poison { id, error } => format!(
                "stopped: {id} failed in every attempt and the stream has no dead-letter sink \
                 (or stops on poison messages): {error}"
            ),
            StopReason::NotReady { id, error } => format!(
                "stopped: the blocks could not run, so no message went to the dead-letter \
                 sink: {error} ({id})"
            ),
            StopReason::AllRefused { id, refused, error } => format!(
                "stopped: the blocks refused {refused} messages in a row, which is a problem \
                 of the code or of what it calls more often than of the messages; {id} and \
                 what follows it did not go to the dead-letter sink (stop_after_refused on that \
                 sink sets the limit, 0 for none): {error}"
            ),
            StopReason::SinkRejected { id, sink, error } => {
                format!("stopped: sink {} rejected {id}: {error}", sink.0)
            }
            StopReason::TransactionAborted { error, retryable } => {
                if retryable {
                    self.end = RunEnd::TransactionLost;
                }
                format!(
                    "stopped: the transaction was aborted, so nothing since the last commit is \
                     visible; a restart reads it again: {error}"
                )
            }
        };
        self.fail(&message).await;
    }

    async fn finish(&mut self, unfinished: usize) {
        self.reading = false;
        // Exactly-once: what is not committed stays invisible.
        if let Some(transaction) = &self.parts.transaction {
            transaction.abort().await;
        }
        if unfinished > 0 {
            crate::log::warn(&format!(
                "Stream {}: {unfinished} batch(es) were in flight at the shutdown deadline; \
                 they are read again at the next start.",
                self.parts.name,
            ));
        }
        if self.status.lock().map(|s| s.state).unwrap_or_default() != StreamState::Failed {
            set_state(&self.status, StreamState::Finished);
        }
    }

    /// Closes the lane, then the sinks and the source. A panic while closing is logged by
    /// the hook; the other parts still close.
    async fn close(self, lane: tokio::task::JoinHandle<()>) -> RunEnd {
        drop(self.lane_tx);
        self.parts.cancel.cancel();
        let _ = lane.await;
        for (sink, _) in &self.parts.sinks {
            let _ = unwinding(async { sink.flush().await }).await;
            let _ = unwinding(async { sink.close().await }).await;
        }
        let end = self.end;
        self.source.close().await;
        end
    }
}

/// Tests only (`MAGE_SERVICE_FAULT_STATE_SAVES=n`): the process ends at once after the n-th
/// state save of an exactly-once stream, before its transaction commits, the window a crash
/// rarely lands in from outside (`integration_tests/kafka/test_exactly_once.py`).
fn crash_after_state_save() {
    use std::sync::atomic::{AtomicU64, Ordering};
    static SAVES: AtomicU64 = AtomicU64::new(0);
    let Some(limit) = std::env::var("MAGE_SERVICE_FAULT_STATE_SAVES")
        .ok()
        .and_then(|v| v.trim().parse::<u64>().ok())
    else {
        return;
    };
    if SAVES.fetch_add(1, Ordering::SeqCst) + 1 == limit {
        eprintln!("MAGE_SERVICE_FAULT_STATE_SAVES: ending after state save {limit}");
        // Killed, as a crash from outside is: abort() hands the process to macOS's crash
        // reporter, which held it unfinished for good on a Mac without a session's window
        // server, and the test waited out its timeout (I-617).
        #[cfg(unix)]
        // SAFETY: getpid and kill have no preconditions.
        unsafe {
            libc::kill(libc::getpid(), libc::SIGKILL);
        }
        std::process::abort();
    }
}

fn set_state(status: &SharedStatus, state: StreamState) {
    if let Ok(mut s) = status.lock() {
        s.state = state;
    }
}

fn count(status: &SharedStatus, update: impl FnOnce(&mut StreamStatus)) {
    if let Ok(mut s) = status.lock() {
        update(&mut s);
    }
}

/// Keeps the error in the stream's status and writes it to the log: once when it changes,
/// then every [`ERROR_LOG_EVERY`] while it repeats. Only the status had it, so a source
/// reconnecting for minutes left nothing in the log (I-201).
fn record_error(status: &SharedStatus, name: &str, message: &str) {
    let write = match status.lock() {
        Ok(mut s) => {
            s.set_error(message);
            let due = match &s.error_logged {
                Some((last, at)) => last != message || at.elapsed() >= ERROR_LOG_EVERY,
                None => true,
            };
            if due {
                s.error_logged = Some((message.to_string(), std::time::Instant::now()));
            }
            due
        }
        Err(_) => false,
    };
    if write {
        crate::log::warn(&format!("Stream {name}: {message}"));
    }
}

/// Keeps the error in the stream's status only, for one the caller already logged.
fn keep_error(status: &SharedStatus, message: &str) {
    if let Ok(mut s) = status.lock() {
        s.set_error(message);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use mage_connector_local::{MemorySink, MemorySource};
    use mage_stream_core::{PoisonPolicy, RetryPolicy, TrackerConfig};
    use mage_stream_ports::{BoxFuture, Commit, Envelope, SourceCapabilities, TransformOutput};

    #[test]
    fn a_repeated_error_is_logged_once_per_interval_and_a_new_one_at_once() {
        let status: SharedStatus = Arc::default();
        let logged_at = |status: &SharedStatus| {
            status
                .lock()
                .unwrap()
                .error_logged
                .as_ref()
                .map(|(m, at)| (m.clone(), *at))
        };

        record_error(&status, "orders", "the source failed: broker down");
        let (first, at) = logged_at(&status).unwrap();
        record_error(&status, "orders", "the source failed: broker down");
        assert_eq!(
            logged_at(&status).unwrap(),
            (first.clone(), at),
            "logged again too soon"
        );

        record_error(&status, "orders", "acknowledging failed: no coordinator");
        let (second, _) = logged_at(&status).unwrap();
        assert_eq!(second, "acknowledging failed: no coordinator");
        assert_eq!(
            status.lock().unwrap().last_error.as_deref(),
            Some(second.as_str())
        );

        keep_error(&status, "stopped: sink 0 rejected the batch");
        assert_eq!(
            logged_at(&status).unwrap().0,
            second,
            "keep_error does not log"
        );
    }

    fn messages(count: usize) -> Vec<Envelope> {
        (0..count)
            .map(|n| Envelope {
                value: format!("{{\"n\": {n}}}").into_bytes(),
                ..Envelope::default()
            })
            .collect()
    }

    fn config(sinks: u16, has_dead_letter: bool, poison: PoisonPolicy) -> RunnerConfig {
        let all: Vec<SinkId> = (0..sinks).map(SinkId).collect();
        RunnerConfig {
            tracker: TrackerConfig {
                required_sinks: all.clone(),
                max_in_flight_bytes: 1 << 20,
                max_in_flight_batches: 8,
            },
            sinks: all,
            transform_retry: RetryPolicy {
                retries: 1,
                delay: Duration::from_millis(5),
                max_delay: Duration::from_millis(20),
            },
            sink_retry: RetryPolicy {
                retries: 3,
                delay: Duration::from_millis(5),
                max_delay: Duration::from_millis(20),
            },
            poison,
            has_dead_letter,
            alert_after: 3,
            exactly_once: false,
            max_refused_in_a_row: 100,
        }
    }

    async fn drive(parts: StreamParts) -> StreamStatus {
        let status = SharedStatus::default();
        tokio::time::timeout(
            Duration::from_secs(20),
            run(parts, status.clone(), CancellationToken::new()),
        )
        .await
        .expect("the stream finishes");
        status.lock().unwrap().clone()
    }

    fn values(sink: &MemorySink) -> Vec<String> {
        sink.received()
            .iter()
            .map(|m| String::from_utf8(m.value.clone()).unwrap())
            .collect()
    }

    #[tokio::test]
    async fn every_message_reaches_every_sink_in_order_and_is_acknowledged() {
        let source = MemorySource::new(vec![messages(25), messages(7)], 4, true);
        let handle = source.handle();
        let (a, b) = (MemorySink::new(), MemorySink::new());
        b.fail_next(3, true, "connection refused");

        let status = drive(StreamParts {
            name: "orders".into(),
            source: Box::new(source),
            sinks: vec![(Arc::new(a.clone()), None), (Arc::new(b.clone()), None)],
            dead_letter: None,
            transform: None,
            config: config(2, false, PoisonPolicy::Stop),
            shutdown_deadline: Duration::from_secs(5),
            cancel: CancellationToken::new(),
            pause: None,
            tap: false,
            time: None,
            transaction: None,
        })
        .await;

        assert_eq!(status.state, StreamState::Finished, "{status:?}");
        assert_eq!(handle.committed(), vec![25, 7]);
        for sink in [&a, &b] {
            let received = sink.received();
            assert_eq!(received.len(), 32);
            // In order per partition.
            for partition in [0, 1] {
                let positions: Vec<i64> = received
                    .iter()
                    .filter(|m| m.partition == partition)
                    .map(|m| m.position.unwrap())
                    .collect();
                assert!(positions.windows(2).all(|w| w[0] < w[1]), "{positions:?}");
            }
        }
        assert_eq!(status.messages_in, 32);
        assert!(status.retries >= 3);
    }

    #[tokio::test]
    async fn late_messages_go_to_dead_letters_and_the_sinks_get_the_rest() {
        let times = [
            r#"{"at": 100}"#,
            r#"{"at": 101}"#,
            r#"{"at": 98}"#,
            r#"{"at": 102}"#,
            r#"{"x": 1}"#,
        ];
        let partition: Vec<Envelope> = times
            .iter()
            .map(|v| Envelope {
                value: v.as_bytes().to_vec(),
                ..Envelope::default()
            })
            .collect();
        let source = MemorySource::new(vec![partition], 2, true);
        let handle = source.handle();
        let (sink, dead) = (MemorySink::new(), MemorySink::new());
        let status = drive(StreamParts {
            name: "events".into(),
            source: Box::new(source),
            sinks: vec![(Arc::new(sink.clone()), None)],
            dead_letter: Some(Arc::new(dead.clone())),
            transform: None,
            config: config(1, true, PoisonPolicy::DeadLetter),
            shutdown_deadline: Duration::from_secs(5),
            cancel: CancellationToken::new(),
            pause: None,
            tap: false,
            time: Some(crate::stream_time::Lateness::new(
                mage_service_core::manifest::EventTime {
                    field: Some("at".into()),
                    format: mage_service_core::manifest::TimeFormat::EpochS,
                    lateness_ms: 1_000,
                    on_late: mage_service_core::manifest::LatePolicy::DeadLetter,
                    idle_ms: None,
                },
            )),
            transaction: None,
        })
        .await;

        assert_eq!(status.state, StreamState::Finished, "{status:?}");
        assert_eq!(values(&sink), [times[0], times[1], times[3]]);
        let late = dead.received();
        let mut dead_values: Vec<String> = late
            .iter()
            .map(|m| String::from_utf8(m.value.clone()).unwrap())
            .collect();
        dead_values.sort();
        assert_eq!(dead_values, [times[2], times[4]]);
        let reasons: Vec<String> = late
            .iter()
            .flat_map(|m| m.headers.iter())
            .map(|h| String::from_utf8_lossy(&h.value).into_owned())
            .collect();
        assert!(
            reasons
                .iter()
                .any(|r| r.contains("before partition 0's watermark")),
            "{reasons:?}"
        );
        assert!(
            reasons.iter().any(|r| r.contains("no event time in at")),
            "{reasons:?}"
        );
        assert_eq!((status.late, status.untimed), (1, 1));
        assert_eq!(status.watermarks[&0], "1970-01-01T00:01:41.000Z");
        assert_eq!(handle.committed(), vec![5]);
    }

    /// A source whose first answer waits for the test, as PostgreSQL's waits for its slot.
    struct Connecting {
        inner: MemorySource,
        ready: Option<tokio::sync::oneshot::Receiver<()>>,
    }

    impl Source for Connecting {
        fn next_event(&mut self) -> BoxFuture<'_, Result<SourceEvent, ConnectorError>> {
            Box::pin(async move {
                if let Some(ready) = self.ready.take() {
                    let _ = ready.await;
                }
                self.inner.next_event().await
            })
        }
        fn commit<'a>(&'a mut self, commits: &'a [Commit]) -> BoxFuture<'a, CommitOutcome> {
            self.inner.commit(commits)
        }
        fn pause(&mut self, partition: PartitionId) {
            self.inner.pause(partition);
        }
        fn resume(&mut self, partition: PartitionId) {
            self.inner.resume(partition);
        }
        fn capabilities(&self) -> SourceCapabilities {
            self.inner.capabilities()
        }
        fn close(&mut self) -> BoxFuture<'_, ()> {
            self.inner.close()
        }
    }

    #[tokio::test]
    async fn a_stream_is_running_once_its_source_has_answered() {
        let (connected, ready) = tokio::sync::oneshot::channel();
        let source = Connecting {
            inner: MemorySource::new(vec![messages(4)], 4, true),
            ready: Some(ready),
        };
        let status = SharedStatus::default();
        let running = tokio::spawn(run(
            StreamParts {
                name: "orders".into(),
                source: Box::new(source),
                sinks: vec![(Arc::new(MemorySink::new()), None)],
                dead_letter: None,
                transform: None,
                config: config(1, false, PoisonPolicy::Stop),
                shutdown_deadline: Duration::from_secs(5),
                cancel: CancellationToken::new(),
                pause: None,
                tap: false,
                time: None,
                transaction: None,
            },
            status.clone(),
            CancellationToken::new(),
        ));

        tokio::time::sleep(Duration::from_millis(300)).await;
        assert_eq!(status.lock().unwrap().state, StreamState::Starting);

        connected.send(()).unwrap();
        tokio::time::timeout(Duration::from_secs(20), running)
            .await
            .expect("the stream finishes")
            .unwrap();
        assert_eq!(status.lock().unwrap().state, StreamState::Finished);
    }

    /// A source whose first call takes 2.5 seconds, as a connect to a far server does.
    struct SlowConnect {
        inner: MemorySource,
        connected: bool,
        starts: Arc<std::sync::atomic::AtomicUsize>,
    }

    impl Source for SlowConnect {
        fn next_event(&mut self) -> BoxFuture<'_, Result<SourceEvent, ConnectorError>> {
            Box::pin(async move {
                if !self.connected {
                    self.starts
                        .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                    tokio::time::sleep(Duration::from_millis(2500)).await;
                    self.connected = true;
                }
                self.inner.next_event().await
            })
        }
        fn commit<'a>(&'a mut self, commits: &'a [Commit]) -> BoxFuture<'a, CommitOutcome> {
            self.inner.commit(commits)
        }
        fn pause(&mut self, partition: PartitionId) {
            self.inner.pause(partition);
        }
        fn resume(&mut self, partition: PartitionId) {
            self.inner.resume(partition);
        }
        fn capabilities(&self) -> SourceCapabilities {
            self.inner.capabilities()
        }
        fn close(&mut self) -> BoxFuture<'_, ()> {
            self.inner.close()
        }
    }

    /// The loop's one-second ticker dropped the read in flight, so a source call longer than
    /// a second started over each second and never finished: a PostgreSQL stream at 200 ms
    /// round trips never started.
    #[tokio::test]
    async fn a_source_call_longer_than_the_ticker_finishes() {
        let starts = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let source = SlowConnect {
            inner: MemorySource::new(vec![messages(4)], 4, true),
            connected: false,
            starts: starts.clone(),
        };
        let sink = MemorySink::new();
        let status = SharedStatus::default();
        let running = tokio::spawn(run(
            StreamParts {
                name: "orders".into(),
                source: Box::new(source),
                sinks: vec![(Arc::new(sink.clone()), None)],
                dead_letter: None,
                transform: None,
                config: config(1, false, PoisonPolicy::Stop),
                shutdown_deadline: Duration::from_secs(5),
                cancel: CancellationToken::new(),
                pause: None,
                tap: false,
                time: None,
                transaction: None,
            },
            status.clone(),
            CancellationToken::new(),
        ));
        tokio::time::timeout(Duration::from_secs(20), running)
            .await
            .expect("the stream finishes")
            .unwrap();
        assert_eq!(starts.load(std::sync::atomic::Ordering::Relaxed), 1);
        assert_eq!(sink.received().len(), 4);
        assert_eq!(status.lock().unwrap().state, StreamState::Finished);
    }

    #[tokio::test]
    async fn a_paused_stream_reads_nothing_new_until_it_resumes() {
        let source = MemorySource::new(vec![messages(20)], 4, true);
        let handle = source.handle();
        let sink = MemorySink::new();
        let (switch, receiver) = tokio::sync::watch::channel(true);
        let status = SharedStatus::default();
        let running = tokio::spawn(run(
            StreamParts {
                name: "orders".into(),
                source: Box::new(source),
                sinks: vec![(Arc::new(sink.clone()), None)],
                dead_letter: None,
                transform: None,
                config: config(1, false, PoisonPolicy::Stop),
                shutdown_deadline: Duration::from_secs(5),
                cancel: CancellationToken::new(),
                pause: Some(receiver),
                tap: false,
                time: None,
                transaction: None,
            },
            status.clone(),
            CancellationToken::new(),
        ));

        tokio::time::sleep(Duration::from_millis(300)).await;
        assert_eq!(status.lock().unwrap().state, StreamState::Paused);
        assert!(sink.received().is_empty(), "a paused stream wrote messages");
        assert_eq!(handle.paused(), vec![0]);

        switch.send_replace(false);
        tokio::time::timeout(Duration::from_secs(20), running)
            .await
            .expect("the stream finishes")
            .unwrap();

        assert_eq!(sink.received().len(), 20);
        assert_eq!(handle.committed(), vec![20]);
        assert_eq!(status.lock().unwrap().state, StreamState::Finished);
    }

    #[tokio::test]
    async fn a_paused_stream_is_settled_once_its_positions_are_committed() {
        async fn until(what: &str, check: impl Fn() -> bool) {
            for _ in 0..500 {
                if check() {
                    return;
                }
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
            panic!("{what}");
        }

        // A savepoint of a running stream waits for this (savepoints::take_running).
        let source = MemorySource::new(vec![messages(20)], 4, false);
        let handle = source.handle();
        let sink = MemorySink::new();
        let (switch, receiver) = tokio::sync::watch::channel(false);
        let status = SharedStatus::default();
        let stop = CancellationToken::new();
        let running = tokio::spawn(run(
            StreamParts {
                name: "orders".into(),
                source: Box::new(source),
                sinks: vec![(Arc::new(sink.clone()), None)],
                dead_letter: None,
                transform: None,
                config: config(1, false, PoisonPolicy::Stop),
                shutdown_deadline: Duration::from_secs(5),
                cancel: CancellationToken::new(),
                pause: Some(receiver),
                tap: false,
                time: None,
                transaction: None,
            },
            status.clone(),
            stop.clone(),
        ));

        tokio::time::sleep(Duration::from_millis(300)).await;
        assert!(
            !status.lock().unwrap().settled,
            "a running stream is not settled"
        );
        switch.send_replace(true);
        until("the paused stream settles", || {
            status.lock().unwrap().settled
        })
        .await;
        // Settled: every message written and its position committed.
        assert_eq!(sink.received().len(), 20);
        assert_eq!(handle.committed(), vec![20]);

        switch.send_replace(false);
        until("a resumed stream is not settled", || {
            !status.lock().unwrap().settled
        })
        .await;
        stop.cancel();
        let _ = tokio::time::timeout(Duration::from_secs(10), running).await;
    }

    struct Failing(usize);

    impl TransformSession for Failing {
        fn transform(
            &mut self,
            batch: RecordBatch,
        ) -> BoxFuture<'_, Result<TransformOutput, TransformError>> {
            // Fails batches that hold message n == self.0.
            let poison = format!("{{\"n\": {}}}", self.0);
            let has = read_envelope(&batch)
                .unwrap()
                .iter()
                .any(|m| m.value == poison.as_bytes());
            Box::pin(async move {
                if has {
                    Err(TransformError::User("bad message".into()))
                } else {
                    Ok(TransformOutput {
                        outputs: [("t".to_string(), batch)].into(),
                        row_errors: vec![],
                        blocks: Vec::new(),
                        broadcast: None,
                    })
                }
            })
        }

        fn close(&mut self) -> BoxFuture<'_, ()> {
            Box::pin(async {})
        }
    }

    /// Two timed blocks: `parse` passes every message, `keep` drops the odd ones.
    struct Timed;

    impl TransformSession for Timed {
        fn transform(
            &mut self,
            batch: RecordBatch,
        ) -> BoxFuture<'_, Result<TransformOutput, TransformError>> {
            let messages = read_envelope(&batch).unwrap();
            let mut kept = EnvelopeBuilder::new();
            for message in &messages {
                let value: serde_json::Value = serde_json::from_slice(&message.value).unwrap();
                if value["n"].as_u64().unwrap().is_multiple_of(2) {
                    kept.push(message);
                }
            }
            let kept = kept.finish().unwrap();
            let count = messages.len() as u64;
            Box::pin(async move {
                let kept_rows = kept.num_rows() as u64;
                Ok(TransformOutput {
                    outputs: [("keep".to_string(), kept)].into(),
                    row_errors: vec![],
                    blocks: vec![
                        mage_stream_ports::BlockStats {
                            block: "parse".into(),
                            messages_in: count,
                            messages_out: count,
                            micros: 1_000,
                        },
                        mage_stream_ports::BlockStats {
                            block: "keep".into(),
                            messages_in: count,
                            messages_out: kept_rows,
                            micros: 3_000,
                        },
                    ],
                    broadcast: None,
                })
            })
        }

        fn close(&mut self) -> BoxFuture<'_, ()> {
            Box::pin(async {})
        }
    }

    /// Holds every batch after the first until the test lets it go.
    struct Gate {
        seen: usize,
        release: Arc<tokio::sync::Notify>,
    }

    impl TransformSession for Gate {
        fn transform(
            &mut self,
            batch: RecordBatch,
        ) -> BoxFuture<'_, Result<TransformOutput, TransformError>> {
            self.seen += 1;
            let wait = self.seen > 1;
            let release = self.release.clone();
            Box::pin(async move {
                if wait {
                    release.notified().await;
                }
                Ok(TransformOutput {
                    outputs: [("t".to_string(), batch)].into(),
                    row_errors: vec![],
                    blocks: Vec::new(),
                    broadcast: None,
                })
            })
        }

        fn close(&mut self) -> BoxFuture<'_, ()> {
            Box::pin(async {})
        }
    }

    #[tokio::test]
    async fn a_stream_without_state_commits_while_the_next_batch_transforms() {
        let source = MemorySource::new(vec![messages(8)], 4, true);
        let handle = source.handle();
        let sink = MemorySink::new();
        let release = Arc::new(tokio::sync::Notify::new());
        let status = SharedStatus::default();
        let stream = tokio::spawn(run(
            StreamParts {
                name: "orders".into(),
                source: Box::new(source),
                sinks: vec![(Arc::new(sink.clone()), Some("t".into()))],
                dead_letter: None,
                transform: Some(Box::new(Gate {
                    seen: 0,
                    release: release.clone(),
                })),
                config: config(1, false, PoisonPolicy::Stop),
                shutdown_deadline: Duration::from_secs(5),
                cancel: CancellationToken::new(),
                pause: None,
                tap: false,
                time: None,
                transaction: None,
            },
            status.clone(),
            CancellationToken::new(),
        ));
        // The first batch is committed while the second waits in its transform: before,
        // the commit waited in the lane behind it.
        let deadline = std::time::Instant::now() + Duration::from_secs(10);
        while handle.committed() != vec![4] && std::time::Instant::now() < deadline {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        assert_eq!(handle.committed(), vec![4]);
        release.notify_one();
        tokio::time::timeout(Duration::from_secs(20), stream)
            .await
            .expect("the stream finishes")
            .unwrap();
        assert_eq!(handle.committed(), vec![8]);
        assert_eq!(sink.received().len(), 8);
    }

    #[tokio::test]
    async fn each_block_reports_its_messages_and_times() {
        let source = MemorySource::new(vec![messages(20)], 4, true);
        let status = drive(StreamParts {
            name: "orders".into(),
            source: Box::new(source),
            sinks: vec![(Arc::new(MemorySink::new()), Some("keep".into()))],
            dead_letter: None,
            transform: Some(Box::new(Timed)),
            config: config(1, false, PoisonPolicy::Stop),
            shutdown_deadline: Duration::from_secs(5),
            cancel: CancellationToken::new(),
            pause: None,
            tap: false,
            time: None,
            transaction: None,
        })
        .await;

        let blocks: Vec<(&str, u64, u64)> = status
            .blocks
            .iter()
            .map(|b| (b.block.as_str(), b.messages_in, b.messages_out))
            .collect();
        assert_eq!(blocks, vec![("parse", 20, 20), ("keep", 20, 10)]);
        assert!(status.blocks.iter().all(|b| b.batches >= 1));
        assert_eq!(
            (status.blocks[0].p50_ms, status.blocks[1].p95_ms),
            (1.0, 3.0)
        );
    }

    #[tokio::test]
    async fn the_tap_keeps_the_last_messages_at_the_source_and_each_output() {
        let source = MemorySource::new(vec![messages(80)], 4, true);
        let status = drive(StreamParts {
            name: "orders".into(),
            source: Box::new(source),
            sinks: vec![(Arc::new(MemorySink::new()), Some("keep".into()))],
            dead_letter: None,
            transform: Some(Box::new(Timed)),
            config: config(1, false, PoisonPolicy::Stop),
            shutdown_deadline: Duration::from_secs(5),
            cancel: CancellationToken::new(),
            pause: None,
            tap: true,
            time: None,
            transaction: None,
        })
        .await;

        assert!(status.tap_enabled);
        let source = &status.taps["source"];
        assert_eq!(source.len(), TAP_SIZE);
        assert_eq!(source.back().unwrap().value["n"], 79);
        let kept = &status.taps["keep"];
        assert!(kept.iter().all(|m| m.value["n"].as_u64().unwrap() % 2 == 0));
    }

    #[tokio::test]
    async fn without_the_tap_no_message_is_kept() {
        let source = MemorySource::new(vec![messages(10)], 4, true);
        let status = drive(StreamParts {
            name: "orders".into(),
            source: Box::new(source),
            sinks: vec![(Arc::new(MemorySink::new()), None)],
            dead_letter: None,
            transform: None,
            config: config(1, false, PoisonPolicy::Stop),
            shutdown_deadline: Duration::from_secs(5),
            cancel: CancellationToken::new(),
            pause: None,
            tap: false,
            time: None,
            transaction: None,
        })
        .await;

        assert!(status.taps.is_empty());
    }

    /// Rejects messages whose n is a multiple of self.0, on their own; passes the others.
    struct RejectsSome(usize);

    impl TransformSession for RejectsSome {
        fn transform(
            &mut self,
            batch: RecordBatch,
        ) -> BoxFuture<'_, Result<TransformOutput, TransformError>> {
            let every = self.0;
            let messages = read_envelope(&batch).unwrap();
            let mut kept = EnvelopeBuilder::new();
            let mut row_errors = Vec::new();
            for (row, message) in messages.iter().enumerate() {
                let value: serde_json::Value = serde_json::from_slice(&message.value).unwrap();
                let n = usize::try_from(value["n"].as_u64().unwrap()).unwrap();
                if n.is_multiple_of(every) {
                    row_errors.push(RowError {
                        row,
                        error: format!("n {n} is not allowed"),
                    });
                } else {
                    kept.push(message);
                }
            }
            let kept = kept.finish().unwrap();
            Box::pin(async move {
                Ok(TransformOutput {
                    outputs: [("t".to_string(), kept)].into(),
                    row_errors,
                    blocks: Vec::new(),
                    broadcast: None,
                })
            })
        }

        fn close(&mut self) -> BoxFuture<'_, ()> {
            Box::pin(async {})
        }
    }

    #[tokio::test]
    async fn messages_that_fail_on_their_own_go_to_dead_letters_and_their_batch_flows() {
        let source = MemorySource::new(vec![messages(12)], 4, true);
        let handle = source.handle();
        let (sink, dead) = (MemorySink::new(), MemorySink::new());
        // The dead-letter sink fails twice: the batch waits for it, nothing is dropped.
        dead.fail_next(2, true, "dead letters unavailable");

        let status = drive(StreamParts {
            name: "orders".into(),
            source: Box::new(source),
            sinks: vec![(Arc::new(sink.clone()), Some("t".to_string()))],
            dead_letter: Some(Arc::new(dead.clone())),
            transform: Some(Box::new(RejectsSome(5))),
            config: config(1, true, PoisonPolicy::DeadLetter),
            shutdown_deadline: Duration::from_secs(5),
            cancel: CancellationToken::new(),
            pause: None,
            tap: false,
            time: None,
            transaction: None,
        })
        .await;

        assert_eq!(status.state, StreamState::Finished, "{status:?}");
        assert_eq!(handle.committed(), vec![12]);
        assert_eq!(values(&dead), ["{\"n\": 0}", "{\"n\": 5}", "{\"n\": 10}"]);
        let error = dead.received()[1]
            .headers
            .iter()
            .find(|h| h.key == "mage-error")
            .map(|h| String::from_utf8_lossy(&h.value).into_owned());
        assert_eq!(error.as_deref(), Some("n 5 is not allowed"));
        assert_eq!(sink.received().len(), 9);
        assert_eq!(status.dead_lettered_messages, 3);
        assert_eq!(status.dead_lettered_batches, 0);
    }

    /// Takes `takes` for each batch, and fails at once when its token is cancelled, as the
    /// Python and Rust workers do.
    struct Worker {
        takes: Duration,
        cancel: CancellationToken,
    }

    impl TransformSession for Worker {
        fn transform(
            &mut self,
            batch: RecordBatch,
        ) -> BoxFuture<'_, Result<TransformOutput, TransformError>> {
            Box::pin(async move {
                tokio::select! {
                    () = self.cancel.cancelled() => Err(TransformError::User(
                        "the worker was stopped".into(),
                    )),
                    () = tokio::time::sleep(self.takes) => Ok(TransformOutput {
                        outputs: [("t".to_string(), batch)].into(),
                        row_errors: vec![],
                        blocks: Vec::new(),
                        broadcast: None,
                    }),
                }
            })
        }

        fn close(&mut self) -> BoxFuture<'_, ()> {
            Box::pin(async {})
        }
    }

    /// Stops a stream while its worker has the first of several batches, and returns what
    /// was committed, written and dead lettered, with the status.
    async fn stopped_in_flight(
        takes: Duration,
        deadline: Duration,
    ) -> (Vec<usize>, usize, usize, StreamStatus) {
        let source = MemorySource::new(vec![messages(40)], 4, false);
        let handle = source.handle();
        let (sink, dead) = (MemorySink::new(), MemorySink::new());
        let (cancel, shutdown) = (CancellationToken::new(), CancellationToken::new());
        let status = SharedStatus::default();
        let stream = tokio::spawn(run(
            StreamParts {
                name: "orders".into(),
                source: Box::new(source),
                sinks: vec![(Arc::new(sink.clone()), Some("t".into()))],
                dead_letter: Some(Arc::new(dead.clone())),
                transform: Some(Box::new(Worker {
                    takes,
                    cancel: cancel.clone(),
                })),
                config: config(1, true, PoisonPolicy::DeadLetter),
                shutdown_deadline: deadline,
                cancel,
                pause: None,
                tap: false,
                time: None,
                transaction: None,
            },
            status.clone(),
            shutdown.clone(),
        ));
        tokio::time::sleep(Duration::from_millis(100)).await;
        shutdown.cancel();
        tokio::time::timeout(Duration::from_secs(5), stream)
            .await
            .expect("the stream ends at its deadline")
            .unwrap();
        let status = status.lock().unwrap().clone();
        (
            handle.committed(),
            sink.received().len(),
            dead.received().len(),
            status,
        )
    }

    #[tokio::test]
    async fn a_stop_finishes_the_batches_in_flight_and_dead_letters_none() {
        let (committed, written, dead, status) =
            stopped_in_flight(Duration::from_millis(150), Duration::from_secs(4)).await;
        assert_eq!(dead, 0, "{status:?}");
        assert!(written >= 4, "{written}");
        assert_eq!(committed, vec![written]);
    }

    #[tokio::test]
    async fn a_block_longer_than_the_deadline_leaves_its_batch_for_the_next_start() {
        let (committed, written, dead, status) =
            stopped_in_flight(Duration::from_mins(10), Duration::from_millis(200)).await;
        assert_eq!((written, dead), (0, 0), "{status:?}");
        assert!(committed.iter().all(|c| *c == 0), "{committed:?}");
    }

    #[tokio::test]
    async fn a_block_that_refuses_every_message_stops_the_stream() {
        let source = MemorySource::new(vec![messages(2_000)], 50, true);
        let (sink, dead) = (MemorySink::new(), MemorySink::new());
        let status = drive(StreamParts {
            name: "orders".into(),
            source: Box::new(source),
            sinks: vec![(Arc::new(sink.clone()), Some("t".to_string()))],
            dead_letter: Some(Arc::new(dead.clone())),
            transform: Some(Box::new(RejectsSome(1))),
            config: config(1, true, PoisonPolicy::DeadLetter),
            shutdown_deadline: Duration::from_secs(5),
            cancel: CancellationToken::new(),
            pause: None,
            tap: false,
            time: None,
            transaction: None,
        })
        .await;
        assert_eq!(status.state, StreamState::Failed, "{status:?}");
        let error = status.last_error.unwrap_or_default();
        assert!(error.contains("stop_after_refused"), "{error}");
        assert!(status.last_error_at.is_some());
        assert!(dead.received().len() < 300, "{}", dead.received().len());
    }

    #[tokio::test]
    async fn a_writer_skips_a_failed_batch_the_stream_dropped() {
        async fn next(events: &mut mpsc::UnboundedReceiver<Internal>) -> Event {
            match tokio::time::timeout(Duration::from_secs(5), events.recv()).await {
                Ok(Some(Internal::Event(event))) => event,
                _ => panic!("the writer reported nothing within 5 seconds"),
            }
        }

        use mage_stream_core::{AssignmentEpoch, BatchId, PartitionId, Position};

        let sink: Arc<dyn Sink> = Arc::new(FlakySink {
            failures: std::sync::atomic::AtomicUsize::new(1),
        });
        let (events_tx, mut events) = mpsc::unbounded_channel();
        let (jobs, control) = spawn_writer(sink, SinkId(0), false, events_tx);
        let job = |seq| {
            let id = BatchId {
                partition: PartitionId(0),
                epoch: AssignmentEpoch(1),
                seq,
            };
            WriteJob {
                id,
                batch: RecordBatch::new_empty(mage_stream_ports::envelope_schema()),
                meta: BatchMeta {
                    id,
                    first: Position::Offset(0),
                    last: Position::Offset(0),
                    records: 0,
                    bytes: 0,
                },
                rows: false,
            }
        };
        let (first, second) = (job(0), job(1));
        let (first_id, second_id) = (first.id, second.id);
        jobs.send(first).unwrap();
        assert!(matches!(next(&mut events).await, Event::SinkFailed { id, .. } if id == first_id));
        jobs.send(second).unwrap();

        // The partition went to another owner: the failed batch is dropped, not retried.
        control.send(WriterControl::Cancel(first_id)).unwrap();
        assert!(
            matches!(next(&mut events).await, Event::SinkReceipt { id, .. } if id == second_id)
        );
    }

    /// A memory source that is caught up through `through` once all it has is acknowledged,
    /// and reports it as the initial copy of one table.
    struct CaughtUpSource {
        inner: MemorySource,
        handle: mage_connector_local::MemorySourceHandle,
        total: usize,
        through: i64,
    }

    impl Source for CaughtUpSource {
        fn next_event(&mut self) -> BoxFuture<'_, Result<SourceEvent, ConnectorError>> {
            self.inner.next_event()
        }
        fn commit<'a>(
            &'a mut self,
            commits: &'a [mage_stream_ports::Commit],
        ) -> BoxFuture<'a, CommitOutcome> {
            self.inner.commit(commits)
        }
        fn pause(&mut self, partition: PartitionId) {
            self.inner.pause(partition);
        }
        fn resume(&mut self, partition: PartitionId) {
            self.inner.resume(partition);
        }
        fn caught_up(&self) -> Option<i64> {
            (self.handle.committed() == vec![self.total]).then_some(self.through)
        }
        fn copy_progress(&self) -> Vec<mage_stream_ports::TableCopy> {
            let committed = self.handle.committed().first().copied().unwrap_or(0);
            vec![mage_stream_ports::TableCopy {
                table: "public.dimension".into(),
                estimate: Some(i64::try_from(self.total).unwrap_or(i64::MAX)),
                copied: i64::try_from(committed).unwrap_or(i64::MAX),
                done: committed == self.total,
            }]
        }
        fn capabilities(&self) -> mage_stream_ports::SourceCapabilities {
            self.inner.capabilities()
        }
        fn close(&mut self) -> BoxFuture<'_, ()> {
            self.inner.close()
        }
    }

    /// Records what it was written and each caught-up time, with the messages it had then.
    #[derive(Default)]
    struct ToldSink {
        written: std::sync::atomic::AtomicUsize,
        told: std::sync::Mutex<Vec<(i64, usize)>>,
    }

    impl Sink for ToldSink {
        fn write<'a>(
            &'a self,
            batch: &'a RecordBatch,
            _meta: &'a BatchMeta,
        ) -> BoxFuture<'a, Result<(), ConnectorError>> {
            Box::pin(async move {
                self.written
                    .fetch_add(batch.num_rows(), std::sync::atomic::Ordering::SeqCst);
                Ok(())
            })
        }

        fn flush(&self) -> BoxFuture<'_, ()> {
            Box::pin(async {})
        }

        fn caught_up(&self, through: i64) -> BoxFuture<'_, Result<(), ConnectorError>> {
            Box::pin(async move {
                let written = self.written.load(std::sync::atomic::Ordering::SeqCst);
                self.told.lock().unwrap().push((through, written));
                Ok(())
            })
        }
    }

    #[tokio::test]
    async fn sinks_hear_once_when_the_source_is_caught_up_after_everything_was_written() {
        let source = MemorySource::new(vec![messages(10)], 4, false);
        let handle = source.handle();
        let sink = Arc::new(ToldSink::default());
        let shutdown = CancellationToken::new();
        let status = SharedStatus::default();
        let stream = tokio::spawn(run(
            StreamParts {
                name: "dimension".into(),
                source: Box::new(CaughtUpSource {
                    inner: source,
                    handle,
                    total: 10,
                    through: 1_764_000_000_000_000,
                }),
                sinks: vec![(sink.clone(), None)],
                dead_letter: None,
                transform: None,
                config: config(1, false, PoisonPolicy::Stop),
                shutdown_deadline: Duration::from_secs(5),
                cancel: CancellationToken::new(),
                pause: None,
                tap: false,
                time: None,
                transaction: None,
            },
            status.clone(),
            shutdown.clone(),
        ));
        // Three ticks: told once, as the time does not move.
        tokio::time::sleep(Duration::from_millis(3500)).await;
        shutdown.cancel();
        stream.await.unwrap();
        assert_eq!(
            *sink.told.lock().unwrap(),
            vec![(1_764_000_000_000_000, 10)]
        );
        // The status says how far the source's copy is, table by table, and a stream without
        // blocks counts what it handed its sink as out.
        let reported = serde_json::to_value(&*status.lock().unwrap()).unwrap();
        assert_eq!(
            (&reported["messages_in"], &reported["messages_out"]),
            (&serde_json::json!(10), &serde_json::json!(10))
        );
        assert_eq!(
            reported["copy"],
            serde_json::json!([
                {"table": "public.dimension", "estimate": 10, "copied": 10, "done": true}
            ])
        );
    }

    /// Fails with a retryable error a number of times, then writes.
    struct FlakySink {
        failures: std::sync::atomic::AtomicUsize,
    }

    impl Sink for FlakySink {
        fn write<'a>(
            &'a self,
            _batch: &'a RecordBatch,
            _meta: &'a BatchMeta,
        ) -> BoxFuture<'a, Result<(), ConnectorError>> {
            Box::pin(async move {
                let left = self.failures.load(std::sync::atomic::Ordering::SeqCst);
                if left > 0 {
                    self.failures
                        .store(left - 1, std::sync::atomic::Ordering::SeqCst);
                    return Err(ConnectorError::retryable("the database is unreachable"));
                }
                Ok(())
            })
        }

        fn flush(&self) -> BoxFuture<'_, ()> {
            Box::pin(async {})
        }
    }

    /// Takes batches at once and confirms each later, as a Kafka producer does; the batch at
    /// `fail_at` (counting from 0) is refused once when confirmed.
    struct PipelinedSink {
        queued: std::sync::Mutex<Vec<String>>,
        in_flight: Arc<std::sync::atomic::AtomicUsize>,
        most_in_flight: Arc<std::sync::atomic::AtomicUsize>,
        batches: std::sync::atomic::AtomicUsize,
        fail_at: Option<usize>,
    }

    impl PipelinedSink {
        fn new(fail_at: Option<usize>) -> PipelinedSink {
            PipelinedSink {
                queued: Mutex::default(),
                in_flight: Arc::default(),
                most_in_flight: Arc::default(),
                batches: std::sync::atomic::AtomicUsize::default(),
                fail_at,
            }
        }

        fn take(&self, batch: &RecordBatch) {
            let mut queued = self.queued.lock().unwrap();
            for message in read_envelope(batch).unwrap() {
                queued.push(String::from_utf8(message.value).unwrap());
            }
        }
    }

    impl Sink for PipelinedSink {
        fn write<'a>(
            &'a self,
            batch: &'a RecordBatch,
            _meta: &'a BatchMeta,
        ) -> BoxFuture<'a, Result<(), ConnectorError>> {
            Box::pin(async move {
                self.take(batch);
                Ok(())
            })
        }

        fn queue<'a>(
            &'a self,
            batch: &'a RecordBatch,
            _meta: &'a BatchMeta,
        ) -> BoxFuture<'a, Result<mage_stream_ports::Confirmation, ConnectorError>> {
            use std::sync::atomic::Ordering::SeqCst;
            Box::pin(async move {
                self.take(batch);
                let number = self.batches.fetch_add(1, SeqCst);
                let now = self.in_flight.fetch_add(1, SeqCst) + 1;
                self.most_in_flight.fetch_max(now, SeqCst);
                let in_flight = self.in_flight.clone();
                let refuse = self.fail_at == Some(number);
                Ok(Box::pin(async move {
                    tokio::time::sleep(Duration::from_millis(30)).await;
                    in_flight.fetch_sub(1, SeqCst);
                    if refuse {
                        return Err(ConnectorError::retryable("the broker refused the batch"));
                    }
                    Ok(())
                }) as mage_stream_ports::Confirmation)
            })
        }

        fn flush(&self) -> BoxFuture<'_, ()> {
            Box::pin(async {})
        }
    }

    #[tokio::test]
    async fn a_sink_that_confirms_later_takes_the_next_batches_meanwhile() {
        let source = MemorySource::new(vec![messages(24)], 4, true);
        let handle = source.handle();
        let sink = Arc::new(PipelinedSink::new(None));

        let started = std::time::Instant::now();
        let status = drive(StreamParts {
            name: "orders".into(),
            source: Box::new(source),
            sinks: vec![(sink.clone(), None)],
            dead_letter: None,
            transform: None,
            config: config(1, false, PoisonPolicy::Stop),
            shutdown_deadline: Duration::from_secs(5),
            cancel: CancellationToken::new(),
            pause: None,
            tap: false,
            time: None,
            transaction: None,
        })
        .await;

        assert_eq!(status.state, StreamState::Finished, "{status:?}");
        assert_eq!(handle.committed(), vec![24]);
        let expected: Vec<String> = (0..24).map(|n| format!("{{\"n\": {n}}}")).collect();
        assert_eq!(*sink.queued.lock().unwrap(), expected);
        // Six batches confirmed in 30 ms each, overlapping: well under 180 ms.
        assert!(
            sink.most_in_flight
                .load(std::sync::atomic::Ordering::SeqCst)
                > 1
        );
        assert!(
            started.elapsed() < Duration::from_millis(170),
            "{:?}",
            started.elapsed()
        );
    }

    #[tokio::test]
    async fn a_refused_confirmation_is_retried_and_nothing_is_lost() {
        let source = MemorySource::new(vec![messages(24)], 4, true);
        let handle = source.handle();
        let sink = Arc::new(PipelinedSink::new(Some(1)));

        let status = drive(StreamParts {
            name: "orders".into(),
            source: Box::new(source),
            sinks: vec![(sink.clone(), None)],
            dead_letter: None,
            transform: None,
            config: config(1, false, PoisonPolicy::Stop),
            shutdown_deadline: Duration::from_secs(5),
            cancel: CancellationToken::new(),
            pause: None,
            tap: false,
            time: None,
            transaction: None,
        })
        .await;

        assert_eq!(status.state, StreamState::Finished, "{status:?}");
        assert_eq!(handle.committed(), vec![24]);
        assert!(status.retries >= 1, "{status:?}");
        let queued = sink.queued.lock().unwrap().clone();
        for n in 0..24 {
            assert!(
                queued.contains(&format!("{{\"n\": {n}}}")),
                "message {n} lost: {queued:?}"
            );
        }
        // The refused batch (messages 4 to 7) was written again, after the others in flight.
        assert_eq!(queued.len(), 28, "{queued:?}");
    }

    /// A connector bug: write panics.
    struct PanickingSink;

    impl Sink for PanickingSink {
        fn write<'a>(
            &'a self,
            _batch: &'a RecordBatch,
            _meta: &'a BatchMeta,
        ) -> BoxFuture<'a, Result<(), ConnectorError>> {
            Box::pin(async move { panic!("index out of bounds in the sink") })
        }

        fn flush(&self) -> BoxFuture<'_, ()> {
            Box::pin(async {})
        }
    }

    #[tokio::test]
    async fn a_sink_that_panics_stops_the_stream_with_the_panic_as_its_error() {
        let source = MemorySource::new(vec![messages(3)], 4, true);
        let status = drive(StreamParts {
            name: "orders".into(),
            source: Box::new(source),
            sinks: vec![(Arc::new(PanickingSink), None)],
            dead_letter: None,
            transform: None,
            config: config(1, false, PoisonPolicy::DeadLetter),
            shutdown_deadline: Duration::from_millis(200),
            cancel: CancellationToken::new(),
            pause: None,
            tap: false,
            time: None,
            transaction: None,
        })
        .await;
        let error = status.last_error.clone().unwrap_or_default();
        assert!(
            error.contains("index out of bounds in the sink"),
            "{status:?}"
        );
    }

    /// A write that takes eleven minutes, as one waiting on a lock.
    struct SlowSink;

    impl Sink for SlowSink {
        fn write<'a>(
            &'a self,
            _batch: &'a RecordBatch,
            _meta: &'a BatchMeta,
        ) -> BoxFuture<'a, Result<(), ConnectorError>> {
            Box::pin(async move {
                tokio::time::sleep(Duration::from_mins(11)).await;
                Ok(())
            })
        }

        fn flush(&self) -> BoxFuture<'_, ()> {
            Box::pin(async {})
        }
    }

    #[tokio::test(start_paused = true)]
    async fn a_write_that_does_not_finish_is_reported_until_it_does() {
        let source = MemorySource::new(vec![messages(3)], 4, true);
        let handle = source.handle();
        let status = SharedStatus::default();
        run(
            StreamParts {
                name: "orders".into(),
                source: Box::new(source),
                sinks: vec![(Arc::new(SlowSink), None)],
                dead_letter: None,
                transform: None,
                config: config(1, false, PoisonPolicy::DeadLetter),
                shutdown_deadline: Duration::from_secs(3600),
                cancel: CancellationToken::new(),
                pause: None,
                tap: false,
                time: None,
                transaction: None,
            },
            status.clone(),
            CancellationToken::new(),
        )
        .await;
        let status = status.lock().unwrap().clone();
        let error = status.last_error.clone().unwrap_or_default();
        assert!(
            error.contains("has been writing") && error.contains("for 10 min"),
            "{status:?}"
        );
        // Slow is not failed: the batch was written and acknowledged.
        assert_eq!(handle.committed(), vec![3]);
    }

    #[tokio::test]
    async fn a_sink_that_keeps_failing_says_why_in_the_status() {
        let source = MemorySource::new(vec![messages(3)], 4, true);
        let sink = Arc::new(FlakySink {
            failures: std::sync::atomic::AtomicUsize::new(4),
        });

        let status = drive(StreamParts {
            name: "orders".into(),
            source: Box::new(source),
            sinks: vec![(sink, None)],
            dead_letter: None,
            transform: None,
            config: config(1, false, PoisonPolicy::DeadLetter),
            shutdown_deadline: Duration::from_millis(200),
            cancel: CancellationToken::new(),
            pause: None,
            tap: false,
            time: None,
            transaction: None,
        })
        .await;

        assert_eq!(status.alerts, 1, "{status:?}");
        let error = status.last_error.unwrap_or_default();
        assert!(error.contains("the database is unreachable"), "{error}");
    }

    #[tokio::test]
    async fn messages_that_fail_without_a_dead_letter_sink_stop_the_stream() {
        let source = MemorySource::new(vec![messages(12)], 4, true);
        let handle = source.handle();
        let sink = MemorySink::new();

        let status = drive(StreamParts {
            name: "orders".into(),
            source: Box::new(source),
            sinks: vec![(Arc::new(sink.clone()), Some("t".to_string()))],
            dead_letter: None,
            transform: Some(Box::new(RejectsSome(5))),
            config: config(1, false, PoisonPolicy::DeadLetter),
            shutdown_deadline: Duration::from_millis(200),
            cancel: CancellationToken::new(),
            pause: None,
            tap: false,
            time: None,
            transaction: None,
        })
        .await;

        assert_eq!(status.state, StreamState::Failed, "{status:?}");
        assert!(status.last_error.unwrap().contains("not allowed"));
        assert!(handle.committed().iter().sum::<usize>() < 12);
    }

    /// A block whose code panics on batches that hold message n == self.0.
    struct PanicsOn(u64);

    impl TransformSession for PanicsOn {
        fn transform(
            &mut self,
            batch: RecordBatch,
        ) -> BoxFuture<'_, Result<TransformOutput, TransformError>> {
            let poison = format!("{{\"n\": {}}}", self.0);
            let has = read_envelope(&batch)
                .unwrap()
                .iter()
                .any(|m| m.value == poison.as_bytes());
            Box::pin(async move {
                assert!(!has, "called `Option::unwrap()` on a `None` value");
                Ok(TransformOutput {
                    outputs: [("t".to_string(), batch)].into(),
                    row_errors: vec![],
                    blocks: Vec::new(),
                    broadcast: None,
                })
            })
        }

        fn close(&mut self) -> BoxFuture<'_, ()> {
            Box::pin(async {})
        }
    }

    #[tokio::test]
    async fn a_block_that_panics_on_a_batch_sends_it_to_dead_letters_and_the_rest_flows() {
        let source = MemorySource::new(vec![messages(12)], 3, true);
        let handle = source.handle();
        let (sink, dead) = (MemorySink::new(), MemorySink::new());
        let status = drive(StreamParts {
            name: "orders".into(),
            source: Box::new(source),
            sinks: vec![(Arc::new(sink.clone()), Some("t".to_string()))],
            dead_letter: Some(Arc::new(dead.clone())),
            transform: Some(Box::new(PanicsOn(4))),
            config: config(1, true, PoisonPolicy::DeadLetter),
            shutdown_deadline: Duration::from_secs(5),
            cancel: CancellationToken::new(),
            pause: None,
            tap: false,
            time: None,
            transaction: None,
        })
        .await;
        assert_eq!(status.state, StreamState::Finished, "{status:?}");
        assert_eq!(handle.committed(), vec![12]);
        assert_eq!(sink.received().len(), 9);
        assert_eq!(values(&dead), ["{\"n\": 3}", "{\"n\": 4}", "{\"n\": 5}"]);
        assert!(dead.received()[0].headers.iter().any(
            |h| h.key == "mage-error" && String::from_utf8_lossy(&h.value).contains("a panic")
        ));
    }

    /// A source whose polls panic from the second on.
    struct PanicsOnSecondPoll(MemorySource, usize);

    impl Source for PanicsOnSecondPoll {
        fn next_event(&mut self) -> BoxFuture<'_, Result<SourceEvent, ConnectorError>> {
            self.1 += 1;
            assert!(
                self.1 < 2,
                "the broker answered something the client did not expect"
            );
            self.0.next_event()
        }
        fn commit<'a>(
            &'a mut self,
            commits: &'a [mage_stream_ports::Commit],
        ) -> BoxFuture<'a, CommitOutcome> {
            self.0.commit(commits)
        }
        fn pause(&mut self, partition: PartitionId) {
            self.0.pause(partition);
        }
        fn resume(&mut self, partition: PartitionId) {
            self.0.resume(partition);
        }
        fn capabilities(&self) -> mage_stream_ports::SourceCapabilities {
            self.0.capabilities()
        }
        fn close(&mut self) -> BoxFuture<'_, ()> {
            self.0.close()
        }
    }

    #[test]
    fn a_failing_source_is_asked_again_later_and_later() {
        let waits: Vec<u64> = (1..=9)
            .map(|n| u64::try_from(source_retry_wait(n).as_millis()).unwrap_or(u64::MAX))
            .collect();
        assert_eq!(
            waits,
            [500, 1000, 2000, 4000, 8000, 16000, 30000, 30000, 30000]
        );
        assert_eq!(source_retry_wait(u32::MAX), Duration::from_secs(30));
    }

    /// Reports errors that wait in its queue before the messages, as librdkafka does after
    /// the broker is back.
    struct ReportsErrorsFirst(MemorySource, u32, bool);

    impl Source for ReportsErrorsFirst {
        fn next_event(&mut self) -> BoxFuture<'_, Result<SourceEvent, ConnectorError>> {
            if self.1 > 0 {
                self.1 -= 1;
                return Box::pin(async { Err(ConnectorError::retryable("disconnected")) });
            }
            self.0.next_event()
        }
        fn commit<'a>(
            &'a mut self,
            commits: &'a [mage_stream_ports::Commit],
        ) -> BoxFuture<'a, CommitOutcome> {
            self.0.commit(commits)
        }
        fn pause(&mut self, partition: PartitionId) {
            self.0.pause(partition);
        }
        fn resume(&mut self, partition: PartitionId) {
            self.0.resume(partition);
        }
        fn reconnects(&self) -> bool {
            self.2
        }
        fn capabilities(&self) -> mage_stream_ports::SourceCapabilities {
            self.0.capabilities()
        }
        fn close(&mut self) -> BoxFuture<'_, ()> {
            self.0.close()
        }
    }

    #[tokio::test(start_paused = true)]
    async fn errors_of_a_source_that_reconnects_do_not_hold_back_its_messages() {
        for (reconnects, wait) in [(true, 0), (false, 7500)] {
            let source = MemorySource::new(vec![messages(3)], 3, true);
            let began = tokio::time::Instant::now();
            let status = drive(StreamParts {
                name: "orders".into(),
                source: Box::new(ReportsErrorsFirst(source, 4, reconnects)),
                sinks: vec![(Arc::new(MemorySink::new()), None)],
                dead_letter: None,
                transform: None,
                config: config(1, false, PoisonPolicy::DeadLetter),
                shutdown_deadline: Duration::from_millis(200),
                cancel: CancellationToken::new(),
                pause: None,
                tap: false,
                time: None,
                transaction: None,
            })
            .await;
            assert_eq!(status.state, StreamState::Finished, "{status:?}");
            let waited = u64::try_from(began.elapsed().as_millis()).unwrap_or(u64::MAX);
            assert!((wait..wait + 400).contains(&waited), "{waited} ms");
        }
    }

    /// Could not read its kept positions, so it started no partition and stays quiet.
    struct StartsNothing(Option<ConnectorError>);

    impl Source for StartsNothing {
        fn next_event(&mut self) -> BoxFuture<'_, Result<SourceEvent, ConnectorError>> {
            let event = self
                .0
                .take()
                .map_or(SourceEvent::Idle, SourceEvent::StartAgain);
            Box::pin(async { Ok(event) })
        }
        fn commit<'a>(
            &'a mut self,
            _: &'a [mage_stream_ports::Commit],
        ) -> BoxFuture<'a, CommitOutcome> {
            Box::pin(async { CommitOutcome::Committed })
        }
        fn pause(&mut self, _: PartitionId) {}
        fn resume(&mut self, _: PartitionId) {}
        fn capabilities(&self) -> mage_stream_ports::SourceCapabilities {
            MemorySource::new(vec![], 1, true).capabilities()
        }
        fn close(&mut self) -> BoxFuture<'_, ()> {
            Box::pin(async {})
        }
    }

    #[tokio::test]
    async fn a_stream_that_could_not_read_its_positions_ends_its_run() {
        for (error, end) in [
            (
                ConnectorError::retryable("connection refused"),
                RunEnd::TransactionLost,
            ),
            (ConnectorError::fatal("permission denied"), RunEnd::Stopped),
        ] {
            let status = SharedStatus::default();
            let parts = StreamParts {
                name: "orders".into(),
                source: Box::new(StartsNothing(Some(error.clone()))),
                sinks: vec![(Arc::new(MemorySink::new()), None)],
                dead_letter: None,
                transform: None,
                config: config(1, false, PoisonPolicy::DeadLetter),
                shutdown_deadline: Duration::from_millis(200),
                cancel: CancellationToken::new(),
                pause: None,
                tap: false,
                time: None,
                transaction: None,
            };
            let ended = tokio::time::timeout(
                Duration::from_secs(5),
                run(parts, status.clone(), CancellationToken::new()),
            )
            .await
            .expect("the run ends");

            assert_eq!(ended, end);
            let status = status.lock().unwrap().clone();
            assert_eq!(status.state, StreamState::Failed);
            let reason = status.last_error.unwrap_or_default();
            assert!(reason.contains(&error.message), "{reason}");
        }
    }

    #[tokio::test]
    async fn a_source_that_panics_stops_the_stream_saying_why() {
        let source = MemorySource::new(vec![messages(3), messages(3)], 3, true);
        let status = drive(StreamParts {
            name: "orders".into(),
            source: Box::new(PanicsOnSecondPoll(source, 0)),
            sinks: vec![(Arc::new(MemorySink::new()), None)],
            dead_letter: None,
            transform: None,
            config: config(1, false, PoisonPolicy::DeadLetter),
            shutdown_deadline: Duration::from_millis(200),
            cancel: CancellationToken::new(),
            pause: None,
            tap: false,
            time: None,
            transaction: None,
        })
        .await;
        let error = status.last_error.clone().unwrap_or_default();
        assert!(
            error.contains("the broker answered something"),
            "{status:?}"
        );
        assert_eq!(status.state, StreamState::Failed, "{status:?}");
    }

    #[tokio::test]
    async fn a_poison_batch_goes_to_dead_letters_with_its_error_and_the_rest_flows() {
        let source = MemorySource::new(vec![messages(12)], 3, true);
        let handle = source.handle();
        let (sink, dead) = (MemorySink::new(), MemorySink::new());

        let status = drive(StreamParts {
            name: "orders".into(),
            source: Box::new(source),
            sinks: vec![(Arc::new(sink.clone()), Some("t".to_string()))],
            dead_letter: Some(Arc::new(dead.clone())),
            transform: Some(Box::new(Failing(4))),
            config: config(1, true, PoisonPolicy::DeadLetter),
            shutdown_deadline: Duration::from_secs(5),
            cancel: CancellationToken::new(),
            pause: None,
            tap: false,
            time: None,
            transaction: None,
        })
        .await;

        assert_eq!(status.state, StreamState::Finished, "{status:?}");
        assert_eq!(handle.committed(), vec![12]);
        assert_eq!(sink.received().len(), 9);
        assert_eq!(values(&dead), ["{\"n\": 3}", "{\"n\": 4}", "{\"n\": 5}"]);
        let headers = &dead.received()[0].headers;
        assert!(
            headers.iter().any(|h| h.key == "mage-error"
                && String::from_utf8_lossy(&h.value).contains("bad message"))
        );
        assert_eq!(status.dead_lettered_batches, 1);
    }

    #[tokio::test]
    async fn without_dead_letters_a_poison_batch_stops_the_stream_before_it() {
        let source = MemorySource::new(vec![messages(12)], 3, true);
        let handle = source.handle();
        let sink = MemorySink::new();

        let status = drive(StreamParts {
            name: "orders".into(),
            source: Box::new(source),
            sinks: vec![(Arc::new(sink.clone()), Some("t".to_string()))],
            dead_letter: None,
            transform: Some(Box::new(Failing(4))),
            config: config(1, false, PoisonPolicy::Stop),
            shutdown_deadline: Duration::from_secs(5),
            cancel: CancellationToken::new(),
            pause: None,
            tap: false,
            time: None,
            transaction: None,
        })
        .await;

        assert_eq!(status.state, StreamState::Failed);
        assert!(status.last_error.unwrap().contains("bad message"));
        // Nothing at or after the poison batch is acknowledged.
        assert!(handle.committed()[0] <= 3, "{:?}", handle.committed());
    }

    #[tokio::test]
    async fn a_rejecting_sink_stops_the_stream_with_its_error() {
        let source = MemorySource::new(vec![messages(6)], 3, true);
        let sink = MemorySink::new();
        sink.fail_next(1, false, "column score is missing");

        let status = drive(StreamParts {
            name: "orders".into(),
            source: Box::new(source),
            sinks: vec![(Arc::new(sink.clone()), None)],
            dead_letter: None,
            transform: None,
            config: config(1, false, PoisonPolicy::Stop),
            shutdown_deadline: Duration::from_secs(5),
            cancel: CancellationToken::new(),
            pause: None,
            tap: false,
            time: None,
            transaction: None,
        })
        .await;

        assert_eq!(status.state, StreamState::Failed);
        assert!(
            status
                .last_error
                .unwrap()
                .contains("column score is missing")
        );
    }

    #[tokio::test]
    async fn after_a_crash_the_stream_reads_again_from_the_last_acknowledged_position() {
        let source = MemorySource::new(vec![messages(10)], 2, false);
        let handle = source.handle();
        let sink = MemorySink::new();
        // Two batches get through, then the sink is down: later batches stay in flight.
        sink.outage_after(2);
        let shutdown = CancellationToken::new();
        let status = SharedStatus::default();
        let running = tokio::spawn(run(
            StreamParts {
                name: "orders".into(),
                source: Box::new(source),
                sinks: vec![(Arc::new(sink.clone()), None)],
                dead_letter: None,
                transform: None,
                config: config(1, false, PoisonPolicy::Stop),
                shutdown_deadline: Duration::from_millis(50),
                cancel: CancellationToken::new(),
                pause: None,
                tap: false,
                time: None,
                transaction: None,
            },
            status.clone(),
            shutdown.clone(),
        ));
        // Let some batches through, then drop the stream as a crash would.
        tokio::time::sleep(Duration::from_millis(200)).await;
        running.abort();
        let acknowledged = handle.committed()[0];
        assert_eq!(acknowledged, 4, "two batches of two were acknowledged");

        let restarted = handle.restart();
        let again = MemorySink::new();
        let shutdown = CancellationToken::new();
        let stopper = shutdown.clone();
        tokio::spawn(async move {
            tokio::time::sleep(Duration::from_millis(300)).await;
            stopper.cancel();
        });
        run(
            StreamParts {
                name: "orders".into(),
                source: Box::new(restarted),
                sinks: vec![(Arc::new(again.clone()), None)],
                dead_letter: None,
                transform: None,
                config: config(1, false, PoisonPolicy::Stop),
                shutdown_deadline: Duration::from_secs(5),
                cancel: CancellationToken::new(),
                pause: None,
                tap: false,
                time: None,
                transaction: None,
            },
            SharedStatus::default(),
            shutdown,
        )
        .await;

        // Nothing is lost: the second run starts at the first unacknowledged message, and
        // the two runs together hold every message.
        let first: Vec<i64> = again
            .received()
            .iter()
            .map(|m| m.position.unwrap())
            .collect();
        assert_eq!(
            first.first().copied(),
            Some(i64::try_from(acknowledged).unwrap_or(i64::MAX))
        );
        let mut all: Vec<i64> = sink
            .received()
            .iter()
            .map(|m| m.position.unwrap())
            .collect();
        all.extend(first);
        all.sort_unstable();
        all.dedup();
        assert_eq!(all, (0..10).collect::<Vec<_>>());
    }
}
