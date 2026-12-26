//! What a stream does next, as a pure function of events.
//!
//! The driver (a tokio task in the engine) reads batches, runs transforms, writes to sinks
//! and talks to the source; it reports each outcome as an [`Event`] and performs the
//! [`Effect`]s the machine returns. Failure rules (ADR-0030):
//!
//! - A transform failure (user code, a crashed or stuck worker) is retried with backoff;
//!   after the last retry the batch goes to the dead-letter sink, or the stream stops when
//!   there is none or the poison policy says so. A message is never dropped.
//! - A sink outage is retried with backoff for as long as it lasts, with an alert; valid data
//!   never goes to dead letters because a sink is down. A sink that rejects a batch as invalid
//!   (not retryable) stops the stream with that sink's error.
//! - A retry goes only to the sinks that have not confirmed the batch.
//!
//! With `exactly_once` (Kafka to Kafka, `EXACTLY_ONCE_KAFKA.md`), every write goes into one
//! open transaction, and a commit is that transaction's: it must hold exactly the writes of
//! the batches whose positions it commits. So positions are committed only at a barrier
//! (each tick with writes, a revoke, a full partition, shutdown): new batches' writes are
//! held, the batches written in the transaction finish, then [`Effect::Commit`] carries
//! their positions and the held writes go into the next transaction. Within a partition a
//! batch earlier than one already written still writes, or the barrier would wait on it.
//! A failed write cannot be retried inside a transaction: the stream stops, the driver
//! aborts the transaction, and a restart reads from the committed positions.

use std::collections::{BTreeMap, BTreeSet};
use std::ops::ControlFlow;
use std::time::Duration;

use crate::ids::{AssignmentEpoch, BatchId, BatchMeta, PartitionId, SinkId};
use crate::tracker::{AckTracker, Admission, Commit, ReceiptOutcome, TrackerConfig};

#[derive(Debug, Clone)]
pub struct RetryPolicy {
    pub retries: u32,
    pub delay: Duration,
    pub max_delay: Duration,
}

impl RetryPolicy {
    /// The wait before attempt `attempt + 1`, doubling from `delay` up to `max_delay`.
    pub fn delay(&self, attempt: u32) -> Duration {
        let factor = 2u32.saturating_pow(attempt.saturating_sub(1).min(16));
        self.delay.saturating_mul(factor).min(self.max_delay)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PoisonPolicy {
    /// After the last retry, the batch's rows go to the dead-letter sink.
    DeadLetter,
    /// After the last retry, the stream stops: the default for CDC and keyed streams, where
    /// skipping a message breaks per-key order.
    Stop,
}

#[derive(Debug, Clone)]
pub struct RunnerConfig {
    pub tracker: TrackerConfig,
    /// Every sink, required and best effort.
    pub sinks: Vec<SinkId>,
    pub transform_retry: RetryPolicy,
    /// Delays for sink retries. Retryable failures of required sinks retry without limit;
    /// best-effort sinks give up after `retries`.
    pub sink_retry: RetryPolicy,
    pub poison: PoisonPolicy,
    pub has_dead_letter: bool,
    /// Consecutive failures of one write before an alert.
    pub alert_after: u32,
    /// Commits are transactions over every write since the last one (module docs).
    pub exactly_once: bool,
    /// The stream stops, and dead-letters nothing of the batch it is at, once its blocks
    /// refused this many messages in a row: that is a problem of the code or of what it
    /// calls, and the whole topic would go to the dead-letter sink. 0 never stops.
    pub max_refused_in_a_row: u64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FailureKind {
    /// The block raised an error.
    User,
    /// The blocks could not run (one did not load, its worker did not start, the stream's
    /// state could not be kept): never a problem of a message.
    NotReady,
    /// The worker process died.
    Crash,
    /// The transform ran past its deadline.
    Timeout,
}

/// What the blocks made of a batch.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Verdict {
    /// They took one message or more.
    Taken,
    /// They refused every message, this many.
    Refused(u32),
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Operation {
    Transform(BatchId),
    Write(BatchId, SinkId),
    DeadLetter(BatchId),
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Event {
    Assigned {
        partition: PartitionId,
        epoch: AssignmentEpoch,
    },
    /// The source is giving the partition up: finish its batches in flight, acknowledge
    /// them, then report [`Effect::Revoked`], so the next owner does not repeat them.
    Revoking {
        partition: PartitionId,
        epoch: AssignmentEpoch,
    },
    /// The time the source allows for a revoke passed: what is not done is dropped.
    RevokeDeadline {
        partition: PartitionId,
        epoch: AssignmentEpoch,
    },
    BatchRead(BatchMeta),
    /// The driver made a timer batch (no message, no position; `BatchId::is_timer`) for an
    /// idle partition, so its due timers fire without waiting for a message.
    TimerBatch(BatchMeta),
    /// What the blocks made of the messages they were handed, before anything of the batch
    /// is written (a batch that fails as a whole counts as refused by itself).
    Judged {
        id: BatchId,
        verdict: Verdict,
        error: String,
    },
    /// Some messages of the batch failed on their own; the others' output is coming
    /// (`TransformDone` follows). They go to the dead-letter sink, or the stream stops.
    RowsRejected {
        id: BatchId,
        count: usize,
        error: String,
    },
    TransformDone(BatchId),
    TransformFailed {
        id: BatchId,
        kind: FailureKind,
        error: String,
    },
    SinkReceipt {
        id: BatchId,
        sink: SinkId,
    },
    SinkFailed {
        id: BatchId,
        sink: SinkId,
        retryable: bool,
        error: String,
    },
    DeadLetterReceipt(BatchId),
    DeadLetterFailed {
        id: BatchId,
        error: String,
    },
    Committed(Commit),
    /// Periodic: re-emits commits the source has not confirmed.
    Tick,
    /// Stop reading; finish the batches in flight.
    Shutdown,
    /// The shutdown deadline passed.
    DeadlinePassed,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum StopReason {
    /// A batch failed its transform after every retry and the policy is to stop.
    Poison { id: BatchId, error: String },
    /// The blocks could not run after every retry.
    NotReady { id: BatchId, error: String },
    /// The blocks refused `refused` messages in a row, this batch's included.
    AllRefused {
        id: BatchId,
        refused: u64,
        error: String,
    },
    /// A required sink rejected a batch as invalid.
    SinkRejected {
        id: BatchId,
        sink: SinkId,
        error: String,
    },
    /// Exactly-once: a write failed, or a revoke dropped a written batch, so the open
    /// transaction cannot commit; the driver aborts it and a restart reads from the last
    /// committed positions. `retryable` when the failure may pass on its own (a lost
    /// connection, a revoke): the service then starts the stream again by itself.
    TransactionAborted { error: String, retryable: bool },
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Effect {
    Transform(BatchId),
    Write {
        id: BatchId,
        sink: SinkId,
    },
    Retry {
        operation: Operation,
        after: Duration,
    },
    DeadLetter {
        id: BatchId,
        error: String,
    },
    /// Write the batch's rejected messages to the dead-letter sink; its receipt comes as a
    /// `SinkReceipt` from [`SinkId::REJECTED_ROWS`].
    DeadLetterRows(BatchId),
    /// Acknowledge these positions to the source, then report [`Event::Committed`].
    Commit(Vec<Commit>),
    /// These timer batches are done: forget them, and save the state of the sessions at
    /// these positions (each partition's last done one), which the source has already.
    TimersDone {
        ids: Vec<BatchId>,
        saves: Vec<Commit>,
    },
    Pause(PartitionId),
    Resume(PartitionId),
    /// Work for these batches is stale (their partition was revoked or reassigned): stop it.
    Cancel(Vec<BatchId>),
    /// The partition's revoke is complete: what was done is acknowledged (the commit comes
    /// before this effect); the source may hand the partition over.
    Revoked {
        partition: PartitionId,
        epoch: AssignmentEpoch,
    },
    StopReading,
    Alert(String),
    Stop(StopReason),
    /// Shutdown is complete. `unfinished` were in flight at the deadline and are not
    /// acknowledged; a restart reads them again.
    Finished {
        unfinished: Vec<BatchId>,
    },
}

#[derive(Debug)]
pub struct RunnerMachine {
    config: RunnerConfig,
    tracker: AckTracker,
    transform_attempts: BTreeMap<BatchId, u32>,
    write_attempts: BTreeMap<(BatchId, SinkId), u32>,
    dead_letter_attempts: BTreeMap<BatchId, u32>,
    best_effort_pending: BTreeSet<(BatchId, SinkId)>,
    paused: BTreeSet<PartitionId>,
    /// Partitions being revoked, waiting for their batches in flight.
    draining: BTreeMap<PartitionId, AssignmentEpoch>,
    stopping: bool,
    finished: bool,
    stopped: bool,
    /// Exactly-once: batches with a write in the open transaction.
    transaction: BTreeSet<BatchId>,
    /// Exactly-once: writes held until the barrier's commit, in order.
    held: Vec<(BatchId, Effect)>,
    /// Exactly-once: the open transaction is to be committed as soon as its batches finish.
    barrier: bool,
    /// Exactly-once: the commit sent and not yet confirmed.
    committing: Vec<Commit>,
    /// Messages the blocks refused since they last took one.
    refused_in_a_row: u64,
}

impl RunnerMachine {
    pub fn new(config: RunnerConfig) -> RunnerMachine {
        RunnerMachine {
            tracker: AckTracker::new(config.tracker.clone()),
            config,
            transform_attempts: BTreeMap::new(),
            write_attempts: BTreeMap::new(),
            dead_letter_attempts: BTreeMap::new(),
            best_effort_pending: BTreeSet::new(),
            paused: BTreeSet::new(),
            draining: BTreeMap::new(),
            stopping: false,
            finished: false,
            stopped: false,
            transaction: BTreeSet::new(),
            held: Vec::new(),
            barrier: false,
            committing: Vec::new(),
            refused_in_a_row: 0,
        }
    }

    pub fn tracker(&self) -> &AckTracker {
        &self.tracker
    }

    /// Whether the runner paused the partition for backpressure.
    pub fn is_paused(&self, partition: PartitionId) -> bool {
        self.paused.contains(&partition)
    }

    pub fn is_finished(&self) -> bool {
        self.finished
    }

    pub fn step(&mut self, event: Event) -> Vec<Effect> {
        if self.finished || (self.stopped && event != Event::DeadlinePassed) {
            return Vec::new();
        }
        let mut effects = Vec::new();
        if self.apply(event, &mut effects).is_continue() {
            self.settle(&mut effects);
        }
        effects
    }

    /// The event's own effects; Break when the step ends with them.
    fn apply(&mut self, event: Event, effects: &mut Vec<Effect>) -> ControlFlow<()> {
        match event {
            Event::Assigned { partition, epoch } => self.assigned(partition, epoch, effects),
            Event::Revoking { partition, epoch } => {
                if self.tracker.epoch(partition) == Some(epoch) {
                    // Finished below once nothing of the partition is in flight.
                    self.draining.insert(partition, epoch);
                    self.barrier |= self.config.exactly_once;
                } else {
                    effects.push(Effect::Revoked { partition, epoch });
                }
            }
            Event::RevokeDeadline { partition, epoch } => {
                if self.draining.get(&partition) == Some(&epoch) {
                    self.release(partition, epoch, effects);
                }
            }
            Event::BatchRead(meta) => return self.batch_read(meta, effects),
            Event::TimerBatch(meta) => return self.timer_batch(meta, effects),
            Event::RowsRejected { id, count, error } => {
                self.rows_rejected(id, count, &error, effects);
            }
            Event::Judged { id, verdict, error } => self.judged(id, verdict, &error, effects),
            Event::TransformDone(id) => self.transform_done(id, effects),
            Event::TransformFailed { id, kind, error } => {
                self.transform_failed(id, kind, &error, effects);
            }
            Event::SinkReceipt { id, sink } => {
                self.write_attempts.remove(&(id, sink));
                self.best_effort_pending.remove(&(id, sink));
                if self.tracker.on_receipt(id, sink) == ReceiptOutcome::Recorded {
                    self.commits(effects);
                }
            }
            Event::SinkFailed {
                id,
                sink,
                retryable,
                error,
            } if self.config.exactly_once => {
                if self.tracker.epoch(id.partition) == Some(id.epoch) {
                    self.abort(
                        format!("sink {} failed on {id}: {error}", sink.0),
                        retryable,
                        effects,
                    );
                }
            }
            Event::SinkFailed {
                id,
                sink,
                retryable,
                error,
            } => self.sink_failed(id, sink, retryable, error, effects),
            Event::DeadLetterReceipt(id) => {
                self.dead_letter_attempts.remove(&id);
                if self.tracker.on_dead_lettered(id) == ReceiptOutcome::Recorded {
                    self.commits(effects);
                }
            }
            Event::DeadLetterFailed { id, error } if self.config.exactly_once => {
                if self.tracker.epoch(id.partition) == Some(id.epoch) {
                    self.abort(
                        format!("the dead-letter sink failed on {id}: {error}"),
                        // The dead-letter sink takes any message: a failure is its connection.
                        true,
                        effects,
                    );
                }
            }
            Event::DeadLetterFailed { id, error } => self.dead_letter_failed(id, &error, effects),
            Event::Committed(commit) => self.committed(&commit, effects),
            Event::Tick => {
                self.barrier |= self.config.exactly_once && !self.transaction.is_empty();
                self.commits(effects);
            }
            Event::Shutdown => {
                if !self.stopping {
                    self.stopping = true;
                    self.barrier |= self.config.exactly_once;
                    effects.push(Effect::StopReading);
                }
            }
            Event::DeadlinePassed => {
                self.finished = true;
                effects.push(Effect::Finished {
                    unfinished: self.tracker.in_flight(),
                });
                return ControlFlow::Break(());
            }
        }
        ControlFlow::Continue(())
    }

    fn assigned(
        &mut self,
        partition: PartitionId,
        epoch: AssignmentEpoch,
        effects: &mut Vec<Effect>,
    ) {
        match self.tracker.assign(partition, epoch) {
            Ok(dropped) => {
                // Assigned again before the revoke finished: that revoke is over.
                if let Some(old) = self.draining.remove(&partition) {
                    effects.push(Effect::Revoked {
                        partition,
                        epoch: old,
                    });
                }
                self.paused.remove(&partition);
                self.forget(&dropped);
                if !dropped.is_empty() {
                    effects.push(Effect::Cancel(dropped));
                }
            }
            Err(stale) => effects.push(Effect::Alert(format!(
                "the source assigned partition {} in epoch {}, not above epoch {}; the \
                 assignment is ignored",
                stale.partition.0, stale.epoch.0, stale.highest.0
            ))),
        }
    }

    fn batch_read(&mut self, meta: BatchMeta, effects: &mut Vec<Effect>) -> ControlFlow<()> {
        let id = meta.id;
        if self.draining.get(&id.partition) == Some(&id.epoch) {
            effects.push(Effect::Cancel(vec![id]));
            return ControlFlow::Break(());
        }
        match self.tracker.admit(meta) {
            Admission::Stale => effects.push(Effect::Cancel(vec![id])),
            Admission::Admitted { pause } => {
                effects.push(Effect::Transform(id));
                if pause && self.paused.insert(id.partition) {
                    effects.push(Effect::Pause(id.partition));
                }
            }
        }
        ControlFlow::Continue(())
    }

    fn timer_batch(&mut self, meta: BatchMeta, effects: &mut Vec<Effect>) -> ControlFlow<()> {
        let id = meta.id;
        if self.stopping || self.draining.contains_key(&id.partition) {
            effects.push(Effect::Cancel(vec![id]));
            return ControlFlow::Break(());
        }
        match self.tracker.admit_timer(meta) {
            Admission::Stale => effects.push(Effect::Cancel(vec![id])),
            Admission::Admitted { .. } => effects.push(Effect::Transform(id)),
        }
        ControlFlow::Continue(())
    }

    /// Messages of a batch failed on their own: to the dead-letter sink, or the stream stops.
    fn rows_rejected(&mut self, id: BatchId, count: usize, error: &str, effects: &mut Vec<Effect>) {
        if self.tracker.epoch(id.partition) != Some(id.epoch) {
            return;
        }
        if self.config.poison == PoisonPolicy::DeadLetter && self.config.has_dead_letter {
            if self.tracker.require(id, SinkId::REJECTED_ROWS) {
                self.write(id, Effect::DeadLetterRows(id), effects);
            }
        } else {
            self.stop(
                StopReason::Poison {
                    id,
                    error: format!("{count} message(s) of {id} failed: {error}"),
                },
                effects,
            );
        }
    }

    /// The blocks took some of the messages they were handed, or refused them all.
    fn judged(&mut self, id: BatchId, verdict: Verdict, error: &str, effects: &mut Vec<Effect>) {
        match verdict {
            Verdict::Taken => self.refused_in_a_row = 0,
            Verdict::Refused(messages) => {
                if self.config.poison == PoisonPolicy::DeadLetter {
                    self.refused(id, messages, error, effects);
                }
            }
        }
    }

    /// Counts messages the blocks refused; true when they were too many in a row, and the
    /// stream stops with nothing of this batch written.
    fn refused(
        &mut self,
        id: BatchId,
        messages: u32,
        error: &str,
        effects: &mut Vec<Effect>,
    ) -> bool {
        self.refused_in_a_row += u64::from(messages);
        let limit = self.config.max_refused_in_a_row;
        if limit == 0 || self.refused_in_a_row < limit {
            return false;
        }
        let refused = self.refused_in_a_row;
        let error = error.to_string();
        self.stop(StopReason::AllRefused { id, refused, error }, effects);
        true
    }

    /// Stops reading, and the stream, for a reason a person must look at.
    fn stop(&mut self, reason: StopReason, effects: &mut Vec<Effect>) {
        self.stopped = true;
        effects.push(Effect::StopReading);
        effects.push(Effect::Stop(reason));
    }

    fn transform_done(&mut self, id: BatchId, effects: &mut Vec<Effect>) {
        if self.tracker.epoch(id.partition) != Some(id.epoch) {
            return;
        }
        self.transform_attempts.remove(&id);
        for sink in &self.config.sinks.clone() {
            if !self.config.tracker.required_sinks.contains(sink) {
                self.best_effort_pending.insert((id, *sink));
            }
            let sink = *sink;
            self.write(id, Effect::Write { id, sink }, effects);
        }
    }

    fn transform_failed(
        &mut self,
        id: BatchId,
        kind: FailureKind,
        error: &str,
        effects: &mut Vec<Effect>,
    ) {
        if self.tracker.epoch(id.partition) != Some(id.epoch) {
            return;
        }
        let attempts = self.transform_attempts.entry(id).or_insert(0);
        *attempts += 1;
        let attempts = *attempts;
        if attempts <= self.config.transform_retry.retries {
            effects.push(Effect::Retry {
                operation: Operation::Transform(id),
                after: self.config.transform_retry.delay(attempts),
            });
            return;
        }
        let error = format!("{id} ({kind:?}, {attempts} attempts): {error}");
        if kind == FailureKind::NotReady {
            // Dead letters are for messages that a block refuses. Without the block, the
            // whole topic would go there.
            self.stop(StopReason::NotReady { id, error }, effects);
        } else if self.config.poison == PoisonPolicy::DeadLetter && self.config.has_dead_letter {
            let records = self.tracker.records(id).unwrap_or(0);
            if !self.refused(id, records, &error, effects) {
                self.write(id, Effect::DeadLetter { id, error }, effects);
            }
        } else {
            self.stop(StopReason::Poison { id, error }, effects);
        }
    }

    /// A sink's write failed (at least once): retried, given up on for a best-effort sink,
    /// or, for a required sink that refuses the batch, the stream stops.
    fn sink_failed(
        &mut self,
        id: BatchId,
        sink: SinkId,
        retryable: bool,
        error: String,
        effects: &mut Vec<Effect>,
    ) {
        if self.tracker.epoch(id.partition) != Some(id.epoch) {
            return;
        }
        let attempts = self.write_attempts.entry((id, sink)).or_insert(0);
        *attempts += 1;
        let attempts = *attempts;
        if sink == SinkId::REJECTED_ROWS {
            // Rejected messages are never dropped: retry for as long as it takes.
            if attempts == self.config.alert_after {
                effects.push(Effect::Alert(format!(
                    "the dead-letter sink failed {attempts} times on {id}'s rejected \
                     messages: {error}"
                )));
            }
            effects.push(Effect::Retry {
                operation: Operation::Write(id, sink),
                after: self.config.sink_retry.delay(attempts),
            });
            return;
        }
        let required = self.config.tracker.required_sinks.contains(&sink);
        if attempts == self.config.alert_after {
            effects.push(Effect::Alert(format!(
                "sink {} failed {attempts} times on {id}: {error}",
                sink.0
            )));
        }
        if required && !retryable {
            self.stop(StopReason::SinkRejected { id, sink, error }, effects);
        } else if !required && attempts > self.config.sink_retry.retries {
            // A best-effort sink gives up on this batch.
            self.write_attempts.remove(&(id, sink));
            self.best_effort_pending.remove(&(id, sink));
            effects.push(Effect::Alert(format!(
                "best-effort sink {} skipped {id}: {error}",
                sink.0
            )));
        } else {
            effects.push(Effect::Retry {
                operation: Operation::Write(id, sink),
                after: self.config.sink_retry.delay(attempts),
            });
        }
    }

    fn dead_letter_failed(&mut self, id: BatchId, error: &str, effects: &mut Vec<Effect>) {
        if self.tracker.epoch(id.partition) != Some(id.epoch) {
            return;
        }
        let attempts = self.dead_letter_attempts.entry(id).or_insert(0);
        *attempts += 1;
        if *attempts == self.config.alert_after {
            effects.push(Effect::Alert(format!(
                "the dead-letter sink failed {attempts} times on {id}: {error}"
            )));
        }
        // Rejected rows are never dropped: retry for as long as it takes.
        effects.push(Effect::Retry {
            operation: Operation::DeadLetter(id),
            after: self.config.sink_retry.delay(*attempts),
        });
    }

    fn committed(&mut self, commit: &Commit, effects: &mut Vec<Effect>) {
        self.tracker.confirm(commit);
        if self.config.exactly_once && !self.committing.is_empty() {
            self.committing.retain(|c| c != commit);
            if self.committing.is_empty() {
                // The transaction is committed: the held writes open the next one.
                self.transaction.clear();
                self.barrier = false;
                self.release_held(effects);
            }
        }
        // Unconfirmed batches hold partitions paused; confirmed, they can read on.
        self.resumes(effects);
    }

    /// What every step ends with: an exactly-once transaction committed at its barrier,
    /// revoked partitions released once drained, and a stopping stream finished once
    /// settled.
    fn settle(&mut self, effects: &mut Vec<Effect>) {
        if self.config.exactly_once && !self.stopped {
            // A partition half way to its in-flight limit commits now, while it reads the
            // other half (waiting until it was full serialized reading and committing, at
            // 57% of at-least-once's throughput); so do a full one and a stopping stream.
            let half = (self.config.tracker.max_in_flight_batches / 2).max(1);
            let filling = self.transaction.iter().fold(
                BTreeMap::<PartitionId, usize>::new(),
                |mut counts, id| {
                    *counts.entry(id.partition).or_default() += 1;
                    counts
                },
            );
            self.barrier |=
                (!self.paused.is_empty() || self.stopping || filling.values().any(|n| *n >= half))
                    && !self.transaction.is_empty();
            self.commit_transaction(effects);
        }
        let drained: Vec<(PartitionId, AssignmentEpoch)> = self
            .draining
            .iter()
            .filter(|(p, _)| {
                !self.tracker.has_unfinished(**p)
                    // Exactly-once: its writes are committed with their positions first.
                    && (!self.config.exactly_once
                        || (self.committing.is_empty()
                            && !self.transaction.iter().any(|b| b.partition == **p)))
            })
            .map(|(p, e)| (*p, *e))
            .collect();
        for (partition, epoch) in drained {
            self.release(partition, epoch, effects);
        }
        if self.stopping && !self.stopped && self.tracker.is_settled() {
            self.finished = true;
            effects.push(Effect::Finished {
                unfinished: Vec::new(),
            });
        }
    }

    fn commits(&mut self, effects: &mut Vec<Effect>) {
        // Exactly-once commits only at a barrier (commit_transaction).
        if !self.config.exactly_once {
            let commits = self.tracker.committable();
            if !commits.is_empty() {
                effects.push(Effect::Commit(commits));
            }
        }
        self.timers_done(effects);
        self.resumes(effects);
    }

    fn timers_done(&mut self, effects: &mut Vec<Effect>) {
        let (ids, saves) = self.tracker.take_timers_done();
        if !ids.is_empty() {
            effects.push(Effect::TimersDone { ids, saves });
        }
    }

    /// Partitions read now with nothing in flight, which can take a timer batch.
    pub fn idle_partitions(&self) -> Vec<(PartitionId, AssignmentEpoch)> {
        if self.stopping || self.stopped {
            return Vec::new();
        }
        self.tracker
            .assigned()
            .into_iter()
            .filter(|(partition, _)| {
                !self.draining.contains_key(partition) && !self.tracker.has_unfinished(*partition)
            })
            .collect()
    }

    fn resumes(&mut self, effects: &mut Vec<Effect>) {
        let resumable: Vec<PartitionId> = self
            .paused
            .iter()
            .copied()
            .filter(|p| self.tracker.can_resume(*p))
            .collect();
        for partition in resumable {
            self.paused.remove(&partition);
            effects.push(Effect::Resume(partition));
        }
    }

    /// Ends a revoke: acknowledges what is done, drops the rest, and reports it.
    fn release(
        &mut self,
        partition: PartitionId,
        epoch: AssignmentEpoch,
        effects: &mut Vec<Effect>,
    ) {
        self.draining.remove(&partition);
        if self.config.exactly_once {
            // A batch of the partition written in the open transaction (a revoke past its
            // deadline) would be committed without its position.
            if self.transaction.iter().any(|b| b.partition == partition) {
                self.abort(
                    format!(
                        "partition {} was revoked before the batches written for it were \
                         committed",
                        partition.0
                    ),
                    true,
                    effects,
                );
            }
            self.held.retain(|(b, _)| b.partition != partition);
        } else {
            let commits: Vec<Commit> = self
                .tracker
                .committable()
                .into_iter()
                .filter(|c| c.partition == partition && c.epoch == epoch)
                .collect();
            if !commits.is_empty() {
                effects.push(Effect::Commit(commits));
            }
        }
        self.timers_done(effects);
        let dropped = self.tracker.revoke(partition, epoch);
        self.paused.remove(&partition);
        self.forget(&dropped);
        if !dropped.is_empty() {
            effects.push(Effect::Cancel(dropped));
        }
        effects.push(Effect::Revoked { partition, epoch });
    }

    /// A write: straight out, or into the open transaction, or held for the next one while
    /// a barrier waits (exactly-once).
    fn write(&mut self, id: BatchId, effect: Effect, effects: &mut Vec<Effect>) {
        if self.config.exactly_once {
            // This batch has a write in the transaction (its dead letters), or a later batch of
            // the partition has: this write must be in it too, or the commit waits for the
            // batch and the batch for the commit.
            let fills_gap = self
                .transaction
                .range(id..)
                .any(|b| b.partition == id.partition);
            if (self.barrier || !self.committing.is_empty()) && !fills_gap {
                self.held.push((id, effect));
                return;
            }
            self.transaction.insert(id);
        }
        effects.push(effect);
    }

    fn release_held(&mut self, effects: &mut Vec<Effect>) {
        for (id, effect) in std::mem::take(&mut self.held) {
            if self.tracker.epoch(id.partition) == Some(id.epoch) {
                self.write(id, effect, effects);
            }
        }
    }

    /// Exactly-once: commits the open transaction once every batch written in it is done,
    /// and no earlier batch of their partitions is not.
    fn commit_transaction(&mut self, effects: &mut Vec<Effect>) {
        if !self.barrier || !self.committing.is_empty() {
            return;
        }
        if self.transaction.is_empty() {
            self.barrier = false;
            self.release_held(effects);
            return;
        }
        let mut last: BTreeMap<PartitionId, BatchId> = BTreeMap::new();
        for id in &self.transaction {
            last.insert(id.partition, *id);
        }
        for (partition, written) in &last {
            if self
                .tracker
                .first_unfinished(*partition)
                .is_some_and(|first| first <= *written)
            {
                return;
            }
        }
        let commits = self.tracker.committable();
        if commits.is_empty() {
            // Its batches left with their partitions; nothing of them is visible.
            self.transaction.clear();
            self.barrier = false;
            self.release_held(effects);
            return;
        }
        self.committing.clone_from(&commits);
        effects.push(Effect::Commit(commits));
    }

    fn abort(&mut self, error: String, retryable: bool, effects: &mut Vec<Effect>) {
        if !self.stopped {
            self.stopped = true;
            effects.push(Effect::StopReading);
            effects.push(Effect::Stop(StopReason::TransactionAborted {
                error,
                retryable,
            }));
        }
    }

    fn forget(&mut self, ids: &[BatchId]) {
        for id in ids {
            self.transform_attempts.remove(id);
            self.dead_letter_attempts.remove(id);
            self.write_attempts.retain(|(b, _), _| b != id);
            self.best_effort_pending.retain(|(b, _)| b != id);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::ids::Position;
    use proptest::prelude::*;

    const P: PartitionId = PartitionId(0);
    const E: AssignmentEpoch = AssignmentEpoch(1);
    const REQUIRED: SinkId = SinkId(0);
    const BEST_EFFORT: SinkId = SinkId(1);

    fn config(poison: PoisonPolicy, has_dead_letter: bool) -> RunnerConfig {
        RunnerConfig {
            tracker: TrackerConfig {
                required_sinks: vec![REQUIRED],
                max_in_flight_bytes: 10_000,
                max_in_flight_batches: 8,
            },
            sinks: vec![REQUIRED, BEST_EFFORT],
            transform_retry: RetryPolicy {
                retries: 2,
                delay: Duration::from_millis(100),
                max_delay: Duration::from_secs(1),
            },
            sink_retry: RetryPolicy {
                retries: 2,
                delay: Duration::from_millis(100),
                max_delay: Duration::from_secs(30),
            },
            poison,
            has_dead_letter,
            alert_after: 3,
            exactly_once: false,
            max_refused_in_a_row: 100,
        }
    }

    fn meta(seq: u64) -> BatchMeta {
        BatchMeta {
            id: BatchId {
                partition: P,
                epoch: E,
                seq,
            },
            first: Position::Offset(seq.cast_signed() * 10),
            last: Position::Offset(seq.cast_signed() * 10 + 9),
            records: 10,
            bytes: 100,
        }
    }

    fn started(poison: PoisonPolicy, dead_letter: bool) -> RunnerMachine {
        let mut m = RunnerMachine::new(config(poison, dead_letter));
        m.step(Event::Assigned {
            partition: P,
            epoch: E,
        });
        m
    }

    fn timer_meta(n: u64) -> BatchMeta {
        BatchMeta {
            id: BatchId {
                partition: P,
                epoch: E,
                seq: crate::ids::TIMER_SEQ | n,
            },
            first: Position::Opaque(n.to_be_bytes().to_vec()),
            last: Position::Opaque(n.to_be_bytes().to_vec()),
            records: 0,
            bytes: 0,
        }
    }

    fn finish(m: &mut RunnerMachine, id: BatchId) -> Vec<Effect> {
        let mut effects = m.step(Event::TransformDone(id));
        effects.extend(m.step(Event::SinkReceipt { id, sink: REQUIRED }));
        effects
    }

    #[test]
    fn a_timer_batch_runs_and_is_never_committed() {
        let mut m = started(PoisonPolicy::Stop, false);
        assert_eq!(m.idle_partitions(), [(P, E)]);
        let timer = timer_meta(1);
        assert_eq!(
            m.step(Event::TimerBatch(timer.clone())),
            [Effect::Transform(timer.id)]
        );
        assert!(m.idle_partitions().is_empty());
        let effects = finish(&mut m, timer.id);
        assert!(
            !effects.iter().any(|e| matches!(e, Effect::Commit(_))),
            "{effects:?}"
        );
        // No batch was ever done: nothing to save the state at yet.
        assert!(
            effects.contains(&Effect::TimersDone {
                ids: vec![timer.id],
                saves: vec![]
            }),
            "{effects:?}"
        );
        assert_eq!(m.idle_partitions(), [(P, E)]);

        // A source batch after it keeps its own numbering, and commits as usual.
        assert_eq!(
            m.step(Event::BatchRead(meta(0))),
            [Effect::Transform(meta(0).id)]
        );
        let effects = finish(&mut m, meta(0).id);
        let commit = Commit {
            partition: P,
            epoch: E,
            position: Position::Offset(9),
        };
        assert!(
            effects.contains(&Effect::Commit(vec![commit.clone()])),
            "{effects:?}"
        );
        m.step(Event::Committed(commit.clone()));

        // The next timer batch saves the state at the last done position, commits nothing.
        let effects = {
            m.step(Event::TimerBatch(timer_meta(2)));
            finish(&mut m, timer_meta(2).id)
        };
        assert!(
            effects.contains(&Effect::TimersDone {
                ids: vec![timer_meta(2).id],
                saves: vec![commit]
            }),
            "{effects:?}"
        );
        assert!(
            !effects.iter().any(|e| matches!(e, Effect::Commit(_))),
            "{effects:?}"
        );
    }

    #[test]
    fn a_timer_batch_of_an_old_epoch_or_without_the_timer_bit_is_cancelled() {
        let mut m = started(PoisonPolicy::Stop, false);
        let mut old = timer_meta(1);
        old.id.epoch = AssignmentEpoch(0);
        assert_eq!(
            m.step(Event::TimerBatch(old.clone())),
            [Effect::Cancel(vec![old.id])]
        );
        assert_eq!(
            m.step(Event::TimerBatch(meta(5))),
            [Effect::Cancel(vec![meta(5).id])]
        );
    }

    #[test]
    fn rejected_messages_go_to_the_dead_letter_sink_and_the_batch_waits_for_both() {
        let mut m = started(PoisonPolicy::DeadLetter, true);
        let id = meta(0).id;
        m.step(Event::BatchRead(meta(0)));

        assert_eq!(
            m.step(Event::RowsRejected {
                id,
                count: 2,
                error: "bad".into()
            }),
            [Effect::DeadLetterRows(id)]
        );
        m.step(Event::TransformDone(id));
        // The sinks took the other messages; the rejected ones are not confirmed yet.
        let effects = m.step(Event::SinkReceipt { id, sink: REQUIRED });
        assert!(
            !effects.iter().any(|e| matches!(e, Effect::Commit(_))),
            "{effects:?}"
        );
        // A failing dead-letter sink is retried past every sink retry limit.
        for _ in 0..5 {
            let effects = m.step(Event::SinkFailed {
                id,
                sink: SinkId::REJECTED_ROWS,
                retryable: false,
                error: "down".into(),
            });
            assert!(effects.iter().any(|e| matches!(e,
                Effect::Retry { operation: Operation::Write(_, s), .. } if *s == SinkId::REJECTED_ROWS)),
                "{effects:?}");
        }
        let effects = m.step(Event::SinkReceipt {
            id,
            sink: SinkId::REJECTED_ROWS,
        });
        assert!(matches!(&effects[0], Effect::Commit(c) if c[0].position == Position::Offset(9)));
    }

    #[test]
    fn rejected_messages_without_a_dead_letter_sink_stop_the_stream() {
        let mut m = started(PoisonPolicy::DeadLetter, false);
        let id = meta(0).id;
        m.step(Event::BatchRead(meta(0)));

        let effects = m.step(Event::RowsRejected {
            id,
            count: 1,
            error: "ValueError: x".into(),
        });

        assert_eq!(effects[0], Effect::StopReading);
        assert!(
            matches!(&effects[1], Effect::Stop(StopReason::Poison { error, .. })
            if error.contains("1 message(s)") && error.contains("ValueError"))
        );
    }

    #[test]
    fn a_batch_is_transformed_written_and_committed() {
        let mut m = started(PoisonPolicy::Stop, false);
        let id = meta(0).id;
        assert_eq!(m.step(Event::BatchRead(meta(0))), [Effect::Transform(id)]);
        assert_eq!(
            m.step(Event::TransformDone(id)),
            [
                Effect::Write { id, sink: REQUIRED },
                Effect::Write {
                    id,
                    sink: BEST_EFFORT
                }
            ]
        );
        // The best-effort sink is not awaited.
        let effects = m.step(Event::SinkReceipt { id, sink: REQUIRED });
        assert!(
            matches!(&effects[..], [Effect::Commit(c)] if c[0].position == Position::Offset(9))
        );
    }

    #[test]
    fn a_block_that_does_not_load_stops_the_stream_and_rejects_nothing() {
        let mut m = started(PoisonPolicy::DeadLetter, true);
        m.step(Event::BatchRead(meta(0)));
        let fail = || Event::TransformFailed {
            id: meta(0).id,
            kind: FailureKind::NotReady,
            error: "No module named 'x'".into(),
        };
        for _ in 0..2 {
            assert!(matches!(m.step(fail())[..], [Effect::Retry { .. }]));
        }
        assert!(matches!(
            &m.step(fail())[..],
            [
                Effect::StopReading,
                Effect::Stop(StopReason::NotReady { .. })
            ]
        ));
    }

    #[test]
    fn transform_failures_retry_then_dead_letter_or_stop() {
        let mut m = started(PoisonPolicy::DeadLetter, true);
        let id = meta(0).id;
        m.step(Event::BatchRead(meta(0)));
        let fail = || Event::TransformFailed {
            id,
            kind: FailureKind::User,
            error: "bad row".into(),
        };
        assert!(
            matches!(m.step(fail())[..], [Effect::Retry { after, .. }] if after == Duration::from_millis(100))
        );
        assert!(
            matches!(m.step(fail())[..], [Effect::Retry { after, .. }] if after == Duration::from_millis(200))
        );
        assert!(
            matches!(&m.step(fail())[..], [Effect::DeadLetter { error, .. }] if error.contains("bad row"))
        );
        // Not committed until the dead letter is confirmed.
        assert!(m.step(Event::Tick).is_empty());
        assert!(matches!(
            m.step(Event::DeadLetterReceipt(id))[..],
            [Effect::Commit(_)]
        ));

        let mut m = started(PoisonPolicy::Stop, true);
        m.step(Event::BatchRead(meta(0)));
        m.step(fail());
        m.step(fail());
        let effects = m.step(fail());
        assert!(matches!(
            &effects[..],
            [Effect::StopReading, Effect::Stop(StopReason::Poison { .. })]
        ));
        // A stopped stream does nothing more.
        assert!(m.step(Event::SinkReceipt { id, sink: REQUIRED }).is_empty());
    }

    /// A batch that fails in every attempt, for `config`'s two retries.
    fn refuse(m: &mut RunnerMachine, seq: u64) -> Vec<Effect> {
        m.step(Event::BatchRead(meta(seq)));
        let mut effects = Vec::new();
        for _ in 0..3 {
            effects = m.step(Event::TransformFailed {
                id: meta(seq).id,
                kind: FailureKind::User,
                error: "KeyError: 'amount'".into(),
            });
        }
        effects
    }

    #[test]
    fn a_block_that_refuses_everything_stops_before_the_topic_is_in_the_dead_letters() {
        // Ten messages a batch and a limit of 100: nine batches go to the dead letters.
        let mut m = started(PoisonPolicy::DeadLetter, true);
        for seq in 0..9 {
            let effects = refuse(&mut m, seq);
            assert!(
                matches!(effects[..], [Effect::DeadLetter { .. }]),
                "{effects:?}"
            );
            m.step(Event::DeadLetterReceipt(meta(seq).id));
        }
        let effects = refuse(&mut m, 9);
        assert!(
            matches!(
                &effects[..],
                [Effect::StopReading, Effect::Stop(StopReason::AllRefused { refused: 100, error, .. })]
                    if error.contains("amount")
            ),
            "{effects:?}"
        );
    }

    #[test]
    fn a_message_taken_starts_the_count_of_refused_ones_again() {
        let mut m = started(PoisonPolicy::DeadLetter, true);
        let judged = |seq, verdict| Event::Judged {
            id: meta(seq).id,
            verdict,
            error: "bad".into(),
        };
        for seq in 0..9 {
            m.step(Event::BatchRead(meta(seq)));
            assert!(m.step(judged(seq, Verdict::Refused(10))).is_empty());
        }
        m.step(Event::BatchRead(meta(9)));
        assert!(m.step(judged(9, Verdict::Taken)).is_empty());
        m.step(Event::BatchRead(meta(10)));
        assert!(m.step(judged(10, Verdict::Refused(99))).is_empty());
        m.step(Event::BatchRead(meta(11)));
        assert!(matches!(
            m.step(judged(11, Verdict::Refused(1)))[..],
            [
                Effect::StopReading,
                Effect::Stop(StopReason::AllRefused { refused: 100, .. })
            ]
        ));

        // 0 never stops.
        let mut never = config(PoisonPolicy::DeadLetter, true);
        never.max_refused_in_a_row = 0;
        let mut m = RunnerMachine::new(never);
        m.step(Event::Assigned {
            partition: P,
            epoch: E,
        });
        m.step(Event::BatchRead(meta(0)));
        assert!(m.step(judged(0, Verdict::Refused(5_000))).is_empty());
    }

    #[test]
    fn a_sink_outage_retries_without_dead_letters_and_alerts() {
        let mut m = started(PoisonPolicy::DeadLetter, true);
        let id = meta(0).id;
        m.step(Event::BatchRead(meta(0)));
        m.step(Event::TransformDone(id));
        let mut alerts = 0;
        for _ in 0..10 {
            for effect in m.step(Event::SinkFailed {
                id,
                sink: REQUIRED,
                retryable: true,
                error: "connection refused".into(),
            }) {
                match effect {
                    Effect::Retry {
                        operation: Operation::Write(_, REQUIRED),
                        ..
                    } => {}
                    Effect::Alert(_) => alerts += 1,
                    other => panic!("unexpected {other:?}"),
                }
            }
        }
        assert_eq!(alerts, 1);
        assert!(matches!(
            m.step(Event::SinkReceipt { id, sink: REQUIRED })[..],
            [Effect::Commit(_)]
        ));
    }

    #[test]
    fn a_rejecting_required_sink_stops_and_a_best_effort_sink_gives_up() {
        let mut m = started(PoisonPolicy::DeadLetter, true);
        let id = meta(0).id;
        m.step(Event::BatchRead(meta(0)));
        m.step(Event::TransformDone(id));
        for attempt in 1..=3 {
            let effects = m.step(Event::SinkFailed {
                id,
                sink: BEST_EFFORT,
                retryable: true,
                error: "timeout".into(),
            });
            if attempt < 3 {
                assert!(matches!(effects[..], [Effect::Retry { .. }]));
            } else {
                assert!(
                    effects
                        .iter()
                        .any(|e| matches!(e, Effect::Alert(a) if a.contains("skipped")))
                );
            }
        }
        let effects = m.step(Event::SinkFailed {
            id,
            sink: REQUIRED,
            retryable: false,
            error: "column score is missing".into(),
        });
        assert!(matches!(
            &effects[..],
            [
                Effect::StopReading,
                Effect::Stop(StopReason::SinkRejected { .. })
            ]
        ));
    }

    #[test]
    fn a_revoke_waits_for_work_in_flight_then_commits_and_hands_over() {
        let mut m = started(PoisonPolicy::Stop, false);
        m.step(Event::BatchRead(meta(0)));
        m.step(Event::BatchRead(meta(1)));
        m.step(Event::TransformDone(meta(0).id));
        m.step(Event::SinkReceipt {
            id: meta(0).id,
            sink: REQUIRED,
        });

        // Batch 1 is still in flight: the partition stays until it is done.
        assert!(
            m.step(Event::Revoking {
                partition: P,
                epoch: E
            })
            .is_empty()
        );
        // The source read more before it stopped; that is not started.
        assert_eq!(
            m.step(Event::BatchRead(meta(2))),
            [Effect::Cancel(vec![meta(2).id])]
        );
        m.step(Event::TransformDone(meta(1).id));
        let effects = m.step(Event::SinkReceipt {
            id: meta(1).id,
            sink: REQUIRED,
        });

        assert!(matches!(&effects[0], Effect::Commit(c) if c[0].position == Position::Offset(19)));
        assert_eq!(
            effects.last(),
            Some(&Effect::Revoked {
                partition: P,
                epoch: E
            })
        );
        // Late work of the revoked epoch changes nothing.
        assert!(m.step(Event::TransformDone(meta(2).id)).is_empty());
    }

    #[test]
    fn a_revoke_deadline_commits_what_is_done_and_drops_the_rest() {
        let mut m = started(PoisonPolicy::Stop, false);
        m.step(Event::BatchRead(meta(0)));
        m.step(Event::BatchRead(meta(1)));
        m.step(Event::TransformDone(meta(0).id));
        m.step(Event::SinkReceipt {
            id: meta(0).id,
            sink: REQUIRED,
        });
        m.step(Event::Revoking {
            partition: P,
            epoch: E,
        });

        let effects = m.step(Event::RevokeDeadline {
            partition: P,
            epoch: E,
        });

        assert!(matches!(&effects[0], Effect::Commit(c) if c[0].position == Position::Offset(9)));
        assert_eq!(effects[1], Effect::Cancel(vec![meta(1).id]));
        assert_eq!(
            effects[2],
            Effect::Revoked {
                partition: P,
                epoch: E
            }
        );
        // A deadline after the revoke finished changes nothing.
        assert!(
            m.step(Event::RevokeDeadline {
                partition: P,
                epoch: E
            })
            .is_empty()
        );
    }

    #[test]
    fn a_revoke_with_nothing_in_flight_or_of_an_old_epoch_hands_over_at_once() {
        let mut m = started(PoisonPolicy::Stop, false);
        assert_eq!(
            m.step(Event::Revoking {
                partition: P,
                epoch: E
            }),
            [Effect::Revoked {
                partition: P,
                epoch: E
            }]
        );
        // The partition is gone now: a second revoke of the same epoch is stale.
        assert_eq!(
            m.step(Event::Revoking {
                partition: P,
                epoch: E
            }),
            [Effect::Revoked {
                partition: P,
                epoch: E
            }]
        );
    }

    #[test]
    fn shutdown_finishes_after_in_flight_work_or_at_the_deadline() {
        let mut m = started(PoisonPolicy::Stop, false);
        let id = meta(0).id;
        m.step(Event::BatchRead(meta(0)));
        assert_eq!(m.step(Event::Shutdown), [Effect::StopReading]);
        m.step(Event::TransformDone(id));
        let effects = m.step(Event::SinkReceipt { id, sink: REQUIRED });
        let Effect::Commit(commits) = &effects[0] else {
            panic!("{effects:?}")
        };
        let effects = m.step(Event::Committed(commits[0].clone()));
        assert_eq!(effects, [Effect::Finished { unfinished: vec![] }]);

        let mut m = started(PoisonPolicy::Stop, false);
        m.step(Event::BatchRead(meta(0)));
        m.step(Event::Shutdown);
        assert_eq!(
            m.step(Event::DeadlinePassed),
            [Effect::Finished {
                unfinished: vec![id]
            }]
        );
    }

    #[test]
    fn backpressure_pauses_and_resumes_the_partition() {
        let mut cfg = config(PoisonPolicy::Stop, false);
        cfg.tracker.max_in_flight_batches = 2;
        let mut m = RunnerMachine::new(cfg);
        m.step(Event::Assigned {
            partition: P,
            epoch: E,
        });
        let mut paused = false;
        for seq in 0..3 {
            paused |= m
                .step(Event::BatchRead(meta(seq)))
                .contains(&Effect::Pause(P));
        }
        assert!(paused);
        for seq in 0..3 {
            m.step(Event::TransformDone(meta(seq).id));
        }
        let mut commits = Vec::new();
        for seq in 0..3 {
            for effect in m.step(Event::SinkReceipt {
                id: meta(seq).id,
                sink: REQUIRED,
            }) {
                assert_ne!(effect, Effect::Resume(P), "resumed before the commit");
                if let Effect::Commit(c) = effect {
                    commits = c;
                }
            }
        }
        // The partition reads on once the source confirms the acknowledgement.
        assert!(
            m.step(Event::Committed(commits[0].clone()))
                .contains(&Effect::Resume(P))
        );
    }

    // Simulation: a driver performs effects with random outcomes and order; random
    // rebalances interleave. Invariants: a commit is never stale, never passes a batch of its
    // epoch that lacks its required receipt or a confirmed dead letter, and is monotonic per
    // epoch.

    #[derive(Debug, Clone)]
    struct Choice {
        pick: usize,
        outcome: u8,
    }

    fn choice() -> impl Strategy<Value = Choice> {
        (0usize..64, 0u8..100).prop_map(|(pick, outcome)| Choice { pick, outcome })
    }

    proptest! {
        #![proptest_config(ProptestConfig::with_cases(500))]

        #[test]
        fn simulated_streams_keep_the_delivery_invariants(
            choices in proptest::collection::vec(choice(), 50..400),
            dead_letter in proptest::bool::ANY,
        ) {
            let poison = if dead_letter { PoisonPolicy::DeadLetter } else { PoisonPolicy::Stop };
            let mut settings = config(poison, dead_letter);
            settings.max_refused_in_a_row = 0;
            let mut m = RunnerMachine::new(settings);
            let mut epoch = 1u64;
            m.step(Event::Assigned { partition: P, epoch: AssignmentEpoch(epoch) });
            let mut seq = 0u64;
            let mut queue: Vec<Effect> = Vec::new();
            let mut read: BTreeSet<BatchId> = BTreeSet::new();
            let mut done: BTreeSet<BatchId> = BTreeSet::new();
            let mut last_commit: BTreeMap<u64, i64> = BTreeMap::new();
            let mut stopped = false;
            let mut revoking: Option<u64> = None;
            let mut rejected: BTreeSet<BatchId> = BTreeSet::new();
            let mut rows_done: BTreeSet<BatchId> = BTreeSet::new();
            let mut revoked: BTreeSet<u64> = BTreeSet::new();
            for c in &choices {
                let mut events = Vec::new();
                if c.outcome < 15 && !stopped && revoking.is_none() {
                    let id = BatchId { partition: P, epoch: AssignmentEpoch(epoch), seq };
                    read.insert(id);
                    events.push(Event::BatchRead(BatchMeta {
                        id, first: Position::Offset(seq.cast_signed() * 10),
                        last: Position::Offset(seq.cast_signed() * 10 + 9), records: 10, bytes: 100,
                    }));
                    seq += 1;
                } else if c.outcome < 17 && revoking.is_none() {
                    // A revoke stays open while work completes, until a deadline or a new
                    // assignment.
                    revoking = Some(epoch);
                    events.push(Event::Revoking { partition: P, epoch: AssignmentEpoch(epoch) });
                } else if c.outcome < 20 && revoking.is_some() {
                    let old = revoking.take().unwrap();
                    if c.outcome % 2 == 0 {
                        events.push(Event::RevokeDeadline { partition: P, epoch: AssignmentEpoch(old) });
                    }
                    events.push(Event::Assigned { partition: P, epoch: AssignmentEpoch(epoch + 1) });
                } else if !queue.is_empty() {
                    let effect = queue.remove(c.pick % queue.len());
                    let fail = c.outcome % 7 == 0;
                    match effect {
                        Effect::Transform(id) | Effect::Retry { operation: Operation::Transform(id), .. } => {
                            if fail {
                                events.push(Event::TransformFailed { id, kind: FailureKind::Crash, error: "x".into() });
                            } else {
                                if c.outcome % 5 == 0 {
                                    // Some messages fail on their own.
                                    rejected.insert(id);
                                    events.push(Event::RowsRejected { id, count: 1, error: "row".into() });
                                }
                                events.push(Event::TransformDone(id));
                            }
                        }
                        Effect::DeadLetterRows(id) | Effect::Retry { operation: Operation::Write(id, SinkId::REJECTED_ROWS), .. } => {
                            if fail {
                                events.push(Event::SinkFailed { id, sink: SinkId::REJECTED_ROWS, retryable: true, error: "down".into() });
                            } else {
                                rows_done.insert(id);
                                events.push(Event::SinkReceipt { id, sink: SinkId::REJECTED_ROWS });
                            }
                        }
                        Effect::Write { id, sink } | Effect::Retry { operation: Operation::Write(id, sink), .. } => {
                            if fail {
                                events.push(Event::SinkFailed { id, sink, retryable: true, error: "down".into() });
                            } else {
                                if sink == REQUIRED { done.insert(id); }
                                events.push(Event::SinkReceipt { id, sink });
                            }
                        }
                        Effect::DeadLetter { id, .. } | Effect::Retry { operation: Operation::DeadLetter(id), .. } => {
                            if fail {
                                events.push(Event::DeadLetterFailed { id, error: "down".into() });
                            } else {
                                done.insert(id);
                                events.push(Event::DeadLetterReceipt(id));
                            }
                        }
                        Effect::Commit(commits) if !fail => {
                            events.extend(commits.into_iter().map(Event::Committed));
                        }
                        _ => {}
                    }
                } else {
                    events.push(Event::Tick);
                }
                for event in events {
                    if let Event::Assigned { epoch: e, .. } = &event {
                        epoch = e.0;
                    }
                    for effect in m.step(event) {
                        if let Effect::Commit(commits) = &effect {
                            for commit in commits {
                                prop_assert_eq!(commit.epoch.0, epoch, "stale commit");
                                prop_assert!(!revoked.contains(&commit.epoch.0),
                                    "commit of epoch {} after it was handed over", commit.epoch.0);
                                let Position::Offset(offset) = commit.position else { unreachable!() };
                                let through = (offset.cast_unsigned() - 9) / 10;
                                for id in read.iter().filter(|id| id.epoch == commit.epoch && id.seq <= through) {
                                    prop_assert!(done.contains(id),
                                        "commit through batch {} passes batch {} without a receipt", through, id.seq);
                                    prop_assert!(!rejected.contains(id) || rows_done.contains(id),
                                        "commit through batch {} passes batch {} before its rejected messages were written", through, id.seq);
                                }
                                if let Some(previous) = last_commit.get(&commit.epoch.0) {
                                    prop_assert!(offset >= *previous, "commit moved back");
                                }
                                last_commit.insert(commit.epoch.0, offset);
                            }
                        }
                        if matches!(effect, Effect::Stop(_)) { stopped = true; }
                        if let Effect::Revoked { epoch: e, .. } = &effect {
                            revoked.insert(e.0);
                        }
                        queue.push(effect);
                    }
                }
            }
        }
    }

    // Exactly-once (EXACTLY_ONCE_KAFKA.md): a commit carries exactly the positions of the
    // batches written in its transaction.
    mod exactly_once {
        use super::*;

        const Q: PartitionId = PartitionId(1);

        fn eos() -> RunnerMachine {
            let mut config = config(PoisonPolicy::DeadLetter, true);
            config.exactly_once = true;
            config.sinks = vec![REQUIRED];
            let mut m = RunnerMachine::new(config);
            for partition in [P, Q] {
                m.step(Event::Assigned {
                    partition,
                    epoch: E,
                });
            }
            m
        }

        fn on(partition: PartitionId, seq: u64) -> BatchMeta {
            let mut meta = meta(seq);
            meta.id.partition = partition;
            meta
        }

        fn writes(effects: &[Effect]) -> Vec<BatchId> {
            effects
                .iter()
                .filter_map(|e| match e {
                    Effect::Write { id, .. } => Some(*id),
                    _ => None,
                })
                .collect()
        }

        fn commits(effects: &[Effect]) -> Vec<Commit> {
            effects
                .iter()
                .filter_map(|e| match e {
                    Effect::Commit(c) => Some(c.clone()),
                    _ => None,
                })
                .flatten()
                .collect()
        }

        fn done(m: &mut RunnerMachine, id: BatchId) -> Vec<Effect> {
            let mut effects = m.step(Event::TransformDone(id));
            effects.extend(m.step(Event::SinkReceipt { id, sink: REQUIRED }));
            effects
        }

        #[test]
        fn positions_commit_at_a_barrier_and_writes_wait_for_the_next_transaction() {
            let mut m = eos();
            let first = on(P, 0);
            m.step(Event::BatchRead(first.clone()));
            let effects = done(&mut m, first.id);
            assert_eq!(writes(&effects), vec![first.id]);
            // Confirmed, but committed only with the transaction.
            assert!(commits(&effects).is_empty());

            let effects = m.step(Event::Tick);
            let committed = commits(&effects);
            assert_eq!(committed.len(), 1);
            assert_eq!(committed[0].position, Position::Offset(9));

            // While the commit is out, a new batch's writes wait.
            let second = on(Q, 0);
            m.step(Event::BatchRead(second.clone()));
            assert!(writes(&m.step(Event::TransformDone(second.id))).is_empty());
            let effects = m.step(Event::Committed(committed[0].clone()));
            assert_eq!(writes(&effects), vec![second.id]);
        }

        #[test]
        fn an_earlier_batch_writes_into_the_transaction_of_a_later_one() {
            let mut m = eos();
            let (zero, one) = (on(P, 0), on(P, 1));
            m.step(Event::BatchRead(zero.clone()));
            m.step(Event::BatchRead(one.clone()));
            // Batch 1 finishes its transform first (batch 0 retries).
            m.step(Event::TransformDone(one.id));
            m.step(Event::SinkReceipt {
                id: one.id,
                sink: REQUIRED,
            });
            m.step(Event::Tick);
            // The barrier waits for batch 0, which writes now rather than wait for it.
            let effects = m.step(Event::TransformDone(zero.id));
            assert_eq!(writes(&effects), vec![zero.id]);
            let effects = m.step(Event::SinkReceipt {
                id: zero.id,
                sink: REQUIRED,
            });
            let committed = commits(&effects);
            assert_eq!(committed.len(), 1);
            assert_eq!(committed[0].position, Position::Offset(19));
        }

        #[test]
        fn a_batch_with_a_dead_letter_finishes_in_the_transaction_that_holds_it() {
            let mut m = eos();
            let half = config(PoisonPolicy::DeadLetter, true)
                .tracker
                .max_in_flight_batches
                / 2;
            for seq in 0..half as u64 - 1 {
                let meta = on(P, seq);
                m.step(Event::BatchRead(meta.clone()));
                done(&mut m, meta.id);
            }
            // The dead letter of the next batch fills half of the partition's limit, which
            // raises the barrier before the batch's other write is asked for.
            let last = on(P, half as u64 - 1);
            m.step(Event::BatchRead(last.clone()));
            let effects = m.step(Event::RowsRejected {
                id: last.id,
                count: 1,
                error: "bad amount".into(),
            });
            assert!(effects.contains(&Effect::DeadLetterRows(last.id)));
            let effects = m.step(Event::TransformDone(last.id));
            assert_eq!(
                writes(&effects),
                vec![last.id],
                "held for a transaction that waits for it"
            );
            m.step(Event::SinkReceipt {
                id: last.id,
                sink: SinkId::REJECTED_ROWS,
            });
            let effects = m.step(Event::SinkReceipt {
                id: last.id,
                sink: REQUIRED,
            });
            assert_eq!(commits(&effects).len(), 1);
        }

        #[test]
        fn a_failed_write_aborts_the_transaction() {
            let mut m = eos();
            let first = on(P, 0);
            m.step(Event::BatchRead(first.clone()));
            m.step(Event::TransformDone(first.id));
            let effects = m.step(Event::SinkFailed {
                id: first.id,
                sink: REQUIRED,
                retryable: true,
                error: "broker down".into(),
            });
            assert!(effects.iter().any(|e| matches!(
                e,
                Effect::Stop(StopReason::TransactionAborted { error, retryable: true }) if error.contains("broker down")
            )));
            assert!(commits(&effects).is_empty());
        }

        #[test]
        fn an_invalid_write_aborts_without_a_restart() {
            // A sink that rejects the data fails the same way at every restart: it needs a
            // person, so the abort says the failure does not pass on its own (I-946).
            let mut m = eos();
            let first = on(P, 0);
            m.step(Event::BatchRead(first.clone()));
            m.step(Event::TransformDone(first.id));
            let effects = m.step(Event::SinkFailed {
                id: first.id,
                sink: REQUIRED,
                retryable: false,
                error: "value too long".into(),
            });
            assert!(effects.iter().any(|e| matches!(
                e,
                Effect::Stop(StopReason::TransactionAborted {
                    retryable: false,
                    ..
                })
            )));
        }

        #[test]
        fn a_revoke_commits_its_partition_first_or_aborts_past_the_deadline() {
            let mut m = eos();
            let first = on(P, 0);
            m.step(Event::BatchRead(first.clone()));
            done(&mut m, first.id);
            let effects = m.step(Event::Revoking {
                partition: P,
                epoch: E,
            });
            let committed = commits(&effects);
            assert_eq!(committed.len(), 1);
            assert!(!effects.iter().any(|e| matches!(e, Effect::Revoked { .. })));
            let effects = m.step(Event::Committed(committed[0].clone()));
            assert!(effects.contains(&Effect::Revoked {
                partition: P,
                epoch: E
            }));

            // Written but unfinished when the deadline passes: the transaction cannot commit.
            let mut m = eos();
            let late = on(Q, 0);
            m.step(Event::BatchRead(late.clone()));
            m.step(Event::TransformDone(late.id));
            m.step(Event::Revoking {
                partition: Q,
                epoch: E,
            });
            let effects = m.step(Event::RevokeDeadline {
                partition: Q,
                epoch: E,
            });
            assert!(
                effects
                    .iter()
                    .any(|e| matches!(e, Effect::Stop(StopReason::TransactionAborted { .. })))
            );
        }

        #[test]
        fn a_partition_half_way_to_its_limit_commits_while_it_reads_on() {
            let mut m = eos();
            let mut all = Vec::new();
            for seq in 0..3 {
                let meta = on(P, seq);
                all.extend(m.step(Event::BatchRead(meta.clone())));
                all.extend(done(&mut m, meta.id));
            }
            assert!(commits(&all).is_empty(), "{all:?}");
            // The fourth is half the limit of eight: the transaction commits.
            let fourth = on(P, 3);
            m.step(Event::BatchRead(fourth.clone()));
            let effects = done(&mut m, fourth.id);
            let committed = commits(&effects);
            assert_eq!(committed.len(), 1, "{effects:?}");
            assert_eq!(committed[0].position, Position::Offset(39));
            // Reading goes on meanwhile; the fifth's writes wait for the commit.
            let fifth = on(P, 4);
            let effects = m.step(Event::BatchRead(fifth.clone()));
            assert!(
                effects.contains(&Effect::Transform(fifth.id)),
                "{effects:?}"
            );
            assert!(writes(&m.step(Event::TransformDone(fifth.id))).is_empty());
            let effects = m.step(Event::Committed(committed[0].clone()));
            assert_eq!(writes(&effects), vec![fifth.id]);
            m.step(Event::SinkReceipt {
                id: fifth.id,
                sink: REQUIRED,
            });
            assert_eq!(commits(&m.step(Event::Tick)).len(), 1);
        }

        #[test]
        fn a_shutdown_commits_what_was_written() {
            let mut m = eos();
            let first = on(P, 0);
            m.step(Event::BatchRead(first.clone()));
            done(&mut m, first.id);
            let effects = m.step(Event::Shutdown);
            let committed = commits(&effects);
            assert_eq!(committed.len(), 1);
            let effects = m.step(Event::Committed(committed[0].clone()));
            assert!(effects.contains(&Effect::Finished {
                unfinished: Vec::new()
            }));
        }

        proptest! {
            #![proptest_config(ProptestConfig::with_cases(400))]

            /// Two partitions, transforms finishing in any order, some with a refused row:
            /// every commit holds every batch written since the last one, and no batch it does
            /// not commit. Whatever happened, all that was read is committed in the end: a
            /// refused row could leave the stream waiting for itself.
            #[test]
            fn a_transaction_commits_exactly_the_batches_written_in_it(
                choices in proptest::collection::vec((0u8..7, 0usize..64), 50..300),
            ) {
                let mut m = eos();
                let mut next = [0u64, 0u64];
                let mut transforming: Vec<BatchId> = Vec::new();
                let mut written: Vec<BatchId> = Vec::new();
                let mut unconfirmed: Vec<(BatchId, SinkId)> = Vec::new();
                let mut pending_commit: Vec<Commit> = Vec::new();
                let mut committed: BTreeMap<PartitionId, i64> = BTreeMap::new();
                // Then finish what is open, in a fixed order, with no new batch.
                let drain = [2, 3, 3, 4, 5].into_iter().cycle().take(5 * (choices.len() + 8));
                for (action, pick) in choices.into_iter().chain(drain.map(|a| (a, 0))) {
                    let mut events = Vec::new();
                    match action {
                        0 | 1 => {
                            let partition = if action == 0 { P } else { Q };
                            let index = partition.0 as usize;
                            let meta = on(partition, next[index]);
                            next[index] += 1;
                            transforming.push(meta.id);
                            events.push(Event::BatchRead(meta));
                        }
                        2 if !transforming.is_empty() => {
                            let id = transforming.remove(pick % transforming.len());
                            events.push(Event::TransformDone(id));
                        }
                        3 if !unconfirmed.is_empty() => {
                            let (id, sink) = unconfirmed.remove(pick % unconfirmed.len());
                            events.push(Event::SinkReceipt { id, sink });
                        }
                        4 => events.push(Event::Tick),
                        5 if !pending_commit.is_empty() => {
                            for commit in std::mem::take(&mut pending_commit) {
                                events.push(Event::Committed(commit));
                            }
                        }
                        6 if !transforming.is_empty() => {
                            let id = transforming.remove(pick % transforming.len());
                            events.push(Event::RowsRejected { id, count: 1, error: "bad".into() });
                            events.push(Event::TransformDone(id));
                        }
                        _ => {}
                    }
                    for event in events {
                        for effect in m.step(event) {
                            match effect {
                                Effect::Write { id, .. } => {
                                    written.push(id);
                                    unconfirmed.push((id, REQUIRED));
                                }
                                Effect::DeadLetterRows(id) => {
                                    written.push(id);
                                    unconfirmed.push((id, SinkId::REJECTED_ROWS));
                                }
                                Effect::Commit(commits) => {
                                    prop_assert!(pending_commit.is_empty());
                                    prop_assert!(unconfirmed.is_empty());
                                    // Every batch written since the last commit is in it.
                                    for id in &written {
                                        let last = id.seq.cast_signed() * 10 + 9;
                                        let to = commits
                                            .iter()
                                            .find(|c| c.partition == id.partition)
                                            .map(|c| match c.position {
                                                Position::Offset(o) => o,
                                                _ => -1,
                                            });
                                        prop_assert!(
                                            to.is_some_and(|to| to >= last),
                                            "{id} written but not committed"
                                        );
                                    }
                                    // Nothing committed that was not written.
                                    for commit in &commits {
                                        let Position::Offset(to) = commit.position else {
                                            unreachable!()
                                        };
                                        let from = committed.get(&commit.partition).copied();
                                        let mut covered: Vec<i64> = written
                                            .iter()
                                            .filter(|b| b.partition == commit.partition)
                                            .map(|b| b.seq.cast_signed() * 10 + 9)
                                            .collect();
                                        covered.sort_unstable();
                                        prop_assert_eq!(covered.last().copied(), Some(to));
                                        prop_assert!(from.is_none_or(|f| f < to));
                                        committed.insert(commit.partition, to);
                                    }
                                    written.clear();
                                    pending_commit = commits;
                                }
                                Effect::Stop(reason) => prop_assert!(false, "stopped: {reason:?}"),
                                _ => {}
                            }
                        }
                    }
                }
                for partition in [P, Q] {
                    let read = next[partition.0 as usize].cast_signed();
                    let last = (read > 0).then_some(read * 10 - 1);
                    prop_assert_eq!(committed.get(&partition).copied(), last, "read, not committed");
                }
            }
        }
    }
}
