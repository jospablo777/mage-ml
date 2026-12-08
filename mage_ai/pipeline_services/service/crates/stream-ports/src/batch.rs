//! How a source with one partition groups its messages into batches: the limits that close
//! a batch and the batch being gathered. Queue and change-capture sources (ActiveMQ, NATS,
//! RabbitMQ, SQS, Pub/Sub, MongoDB, PostgreSQL and MySQL CDC) share it.

use std::time::{Duration, Instant};

use mage_stream_core::BatchId;

use crate::{
    AssignmentEpoch, BatchMeta, ConnectorError, Envelope, EnvelopeBuilder, PartitionId, Position,
    SourceEvent,
};

/// How a source groups messages into batches.
#[derive(Debug, Clone, Copy)]
pub struct BatchLimits {
    pub max_records: usize,
    pub max_bytes: usize,
    pub max_wait: Duration,
}

/// The shortest wait a source is told to poll for, so a batch at its limit does not spin.
const LEAST_WAIT: Duration = Duration::from_millis(10);

struct Pending {
    builder: EnvelopeBuilder,
    first: u64,
    last: u64,
    started: Instant,
}

/// The batch a source is gathering and the number of the next one in the assignment. A
/// message's position is a number the source counts or the broker gives (an offset, a
/// delivery tag, an LSN), turned into the batch's [`Position`] by `position`.
pub struct Batcher {
    limits: BatchLimits,
    partition: PartitionId,
    position: fn(u64) -> Position,
    least_wait: Duration,
    pending: Option<Pending>,
    seq: u64,
}

impl Batcher {
    pub fn new(limits: BatchLimits, partition: PartitionId, position: fn(u64) -> Position) -> Self {
        Batcher {
            limits,
            partition,
            position,
            least_wait: LEAST_WAIT,
            pending: None,
            seq: 0,
        }
    }

    /// Positions that are offsets, as most sources count them.
    pub fn offsets(limits: BatchLimits, partition: PartitionId) -> Self {
        Batcher::new(limits, partition, |n| Position::Offset(n.cast_signed()))
    }

    /// A shorter least wait than the default 10 ms.
    #[must_use]
    pub fn with_least_wait(mut self, least_wait: Duration) -> Self {
        self.least_wait = least_wait;
        self
    }

    pub fn limits(&self) -> &BatchLimits {
        &self.limits
    }

    /// Adds a message at `position` to the batch, starting one if none is open.
    pub fn push(&mut self, envelope: &Envelope, position: u64) {
        let pending = self.pending.get_or_insert_with(|| Pending {
            builder: EnvelopeBuilder::new(),
            first: position,
            last: position,
            started: Instant::now(),
        });
        pending.builder.push(envelope);
        pending.last = position;
    }

    /// Whether no batch is open.
    pub fn is_empty(&self) -> bool {
        self.pending.is_none()
    }

    /// Whether the open batch reached its record or byte limit.
    pub fn full(&self) -> bool {
        self.pending.as_ref().is_some_and(|p| {
            p.builder.len() >= self.limits.max_records || p.builder.bytes() >= self.limits.max_bytes
        })
    }

    /// Whether the open batch has waited its longest.
    pub fn due(&self) -> bool {
        self.pending
            .as_ref()
            .is_some_and(|p| p.started.elapsed() >= self.limits.max_wait)
    }

    /// How long to wait for more messages: what is left of the open batch's wait, or the
    /// whole wait without one, never less than the least wait.
    pub fn wait(&self) -> Duration {
        self.pending
            .as_ref()
            .map_or(self.limits.max_wait, |p| {
                (p.started + self.limits.max_wait).saturating_duration_since(Instant::now())
            })
            .max(self.least_wait)
    }

    /// The open batch as an event of assignment `epoch`, numbered next; None without one.
    pub fn take(&mut self, epoch: AssignmentEpoch) -> Result<Option<SourceEvent>, ConnectorError> {
        let Some(mut pending) = self.pending.take() else {
            return Ok(None);
        };
        let records = u32::try_from(pending.builder.len()).unwrap_or(u32::MAX);
        let bytes = pending.builder.bytes() as u64;
        let batch = pending
            .builder
            .finish()
            .map_err(|e| ConnectorError::fatal(e.to_string()))?;
        let meta = BatchMeta {
            id: BatchId {
                partition: self.partition,
                epoch,
                seq: self.seq,
            },
            first: (self.position)(pending.first),
            last: (self.position)(pending.last),
            records,
            bytes,
        };
        self.seq += 1;
        Ok(Some(SourceEvent::Batch { batch, meta }))
    }

    /// The open batch as an event (see `take`), or `Idle` without one: what a source
    /// returns when its wait ends or its batch is full.
    pub fn take_or_idle(&mut self, epoch: AssignmentEpoch) -> Result<SourceEvent, ConnectorError> {
        Ok(self.take(epoch)?.unwrap_or(SourceEvent::Idle))
    }

    /// Drops the open batch (its messages will be delivered again).
    pub fn discard(&mut self) {
        self.pending = None;
    }

    /// Numbers batches from 0 again, for a new assignment.
    pub fn restart(&mut self) {
        self.seq = 0;
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn message(value: &str) -> Envelope {
        Envelope {
            key: None,
            value: value.as_bytes().to_vec(),
            headers: Vec::new(),
            partition: 0,
            position: None,
            timestamp: None,
        }
    }

    fn limits(max_records: usize, max_wait: Duration) -> BatchLimits {
        BatchLimits {
            max_records,
            max_bytes: usize::MAX,
            max_wait,
        }
    }

    fn batch_meta(event: Option<SourceEvent>) -> BatchMeta {
        match event {
            Some(SourceEvent::Batch { meta, .. }) => meta,
            _ => panic!("a batch"),
        }
    }

    #[test]
    fn a_batch_closes_at_its_record_limit_with_its_first_and_last_positions() {
        let mut batcher = Batcher::offsets(limits(2, Duration::from_secs(60)), PartitionId(0));
        assert!(batcher.take(AssignmentEpoch(1)).unwrap().is_none());
        assert!(batcher.is_empty());
        batcher.push(&message("a"), 7);
        assert!(!batcher.is_empty());
        assert!(!batcher.full());
        batcher.push(&message("b"), 8);
        assert!(batcher.full());
        let meta = batch_meta(batcher.take(AssignmentEpoch(1)).unwrap());
        assert_eq!(
            (meta.first, meta.last),
            (Position::Offset(7), Position::Offset(8))
        );
        assert_eq!(
            (meta.records, meta.id.seq, meta.id.epoch),
            (2, 0, AssignmentEpoch(1))
        );
        assert!(!batcher.full());
        batcher.push(&message("c"), 9);
        assert_eq!(
            batch_meta(batcher.take(AssignmentEpoch(1)).unwrap()).id.seq,
            1
        );
    }

    #[test]
    fn take_or_idle_is_idle_without_a_batch_and_the_batch_with_one() {
        let mut batcher = Batcher::offsets(limits(5, Duration::from_secs(60)), PartitionId(0));
        assert!(matches!(
            batcher.take_or_idle(AssignmentEpoch(1)).unwrap(),
            SourceEvent::Idle
        ));
        batcher.push(&message("a"), 3);
        let meta = batch_meta(Some(batcher.take_or_idle(AssignmentEpoch(1)).unwrap()));
        assert_eq!((meta.records, meta.first), (1, Position::Offset(3)));
        assert!(batcher.is_empty());
    }

    #[test]
    fn positions_map_as_the_source_says_and_a_restart_numbers_from_zero() {
        let mut batcher = Batcher::new(limits(10, Duration::from_secs(60)), PartitionId(3), |n| {
            Position::Tag(n)
        });
        batcher.push(&message("a"), 4);
        let first = batch_meta(batcher.take(AssignmentEpoch(1)).unwrap());
        assert_eq!(
            (first.first, first.id.partition),
            (Position::Tag(4), PartitionId(3))
        );
        batcher.push(&message("b"), 5);
        batcher.discard();
        assert!(batcher.take(AssignmentEpoch(2)).unwrap().is_none());
        batcher.restart();
        batcher.push(&message("c"), 1);
        assert_eq!(
            batch_meta(batcher.take(AssignmentEpoch(2)).unwrap()).id.seq,
            0
        );
    }

    #[test]
    fn the_wait_is_what_is_left_of_the_open_batch_and_never_below_the_least() {
        let mut batcher = Batcher::offsets(limits(10, Duration::from_millis(200)), PartitionId(0));
        assert_eq!(batcher.wait(), Duration::from_millis(200));
        assert!(!batcher.due());
        batcher.push(&message("a"), 1);
        assert!(batcher.wait() <= Duration::from_millis(200));
        let quick = Batcher::offsets(limits(10, Duration::ZERO), PartitionId(0));
        assert_eq!(quick.wait(), LEAST_WAIT);
        let quicker = Batcher::offsets(limits(10, Duration::ZERO), PartitionId(0))
            .with_least_wait(Duration::from_millis(1));
        assert_eq!(quicker.wait(), Duration::from_millis(1));
        let mut due = Batcher::offsets(limits(10, Duration::ZERO), PartitionId(0));
        due.push(&message("a"), 1);
        assert!(due.due());
    }
}
