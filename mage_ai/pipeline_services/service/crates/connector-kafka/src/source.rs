//! The Kafka source: the poll thread, the table of partitions it reads, and the Source
//! the engine drives.

use super::*;

/// How long a revoke waits for the stream to finish the partition's batches in flight and
/// acknowledge them, before the partition goes to its next owner anyway. Well under the
/// group's `max.poll.interval.ms` (5 minutes), which the wait counts against.
pub(crate) const REVOKE_WITHIN: Duration = Duration::from_secs(20);

/// How often the poll thread updates the lag.
pub(crate) const LAG_EVERY: Duration = Duration::from_secs(5);

/// How long a commit made before giving partitions up waits for the coordinator's answer.
pub(crate) const COMMIT_WITHIN: Duration = Duration::from_secs(10);

/// How often the poll thread commits the positions again, as the Java client's auto commit
/// does: a commit lost while the coordinator was down stayed lost, and a partition whose
/// last batch it was kept its old committed offset as long as the stream ran (I-195).
pub(crate) const RECOMMIT_EVERY: Duration = Duration::from_secs(5);

/// Batches of a partition read past the last offset the broker confirmed committing, at
/// most: the stream's in-flight batches. Past it, the partition waits for its commits, so a
/// lost assignment reads at most this much again. Asynchronous commits count as done when
/// handed to librdkafka, and a broker refusing them for a while (a slow shutdown) let the
/// stream read on: 5,587 of 20,000 messages were read again in a CI restart test.
pub(crate) const UNCONFIRMED_BATCHES: usize = 8;

/// Chunks of messages between the poll thread and the stream; librdkafka's own queue, sized
/// from the stream's byte budget, holds the rest.
pub(crate) const CHANNEL: usize = 16;

/// Messages per chunk at most: the poll thread takes what librdkafka already holds.
pub(crate) const CHUNK: usize = 1024;

/// How long a pause only holds a partition's batches back before it becomes librdkafka's
/// pause (see [`KafkaSource::pause`]).
pub(crate) const HOLD: Duration = Duration::from_secs(5);

/// How often a full source looks whether there is room again.
const ROOM_EVERY: Duration = Duration::from_millis(5);

/// (topic, partition) to the stream's partition ids, and each one's current epoch.
#[derive(Debug, Default)]
pub(crate) struct Table {
    pub(crate) ids: HashMap<(String, i32), u32>,
    pub(crate) names: Vec<(String, i32)>,
    pub(crate) epochs: BTreeMap<u32, AssignmentEpoch>,
    pub(crate) next_epoch: u64,
    /// Revokes waiting for the stream: partition to the waiting rebalance callback.
    pub(crate) waiters: HashMap<u32, std::sync::mpsc::Sender<u32>>,
    /// Messages behind the end of each assigned partition.
    pub(crate) lag: BTreeMap<u32, i64>,
    /// The next offset to read, as last committed (asynchronously) per partition: committed
    /// again every [`RECOMMIT_EVERY`], and waited for (up to [`COMMIT_WITHIN`]) before a
    /// partition is given up and when the source closes.
    pub(crate) committed: BTreeMap<u32, i64>,
    /// The next offset to read, as the broker confirmed committing it, per partition: from
    /// the answers to the commits, or the first offset read in the assignment.
    pub(crate) confirmed: BTreeMap<u32, i64>,
    /// The next offset after the last one read, per partition.
    pub(crate) read_next: BTreeMap<u32, i64>,
    /// The next offset after the last one the poll thread took from librdkafka, per
    /// partition: up to there, messages wait in the channel or in `carry`.
    pub(crate) polled_next: BTreeMap<u32, i64>,
    /// The offset each partition was started at, where it is known before a message came:
    /// what the lag counts from until then.
    pub(crate) starts: BTreeMap<u32, i64>,
    /// The topics' ids, kept with the positions where a sink keeps those.
    pub(crate) topic_ids: BTreeMap<String, i64>,
}

impl Table {
    /// The broker confirmed committing `next` as the partition's next offset to read.
    /// Partitions not assigned here are left out.
    /// Returns whether it moved the confirmed offset.
    pub(crate) fn confirm(&mut self, topic: &str, partition: i32, next: i64) -> bool {
        let id = self.id(topic, partition);
        if !self.epochs.contains_key(&id) {
            return false;
        }
        let confirmed = self.confirmed.entry(id).or_insert(i64::MIN);
        let moved = next > *confirmed;
        *confirmed = (*confirmed).max(next);
        moved
    }

    /// Whether a partition read past what the broker confirmed committing.
    fn waiting_for_commits(&self) -> bool {
        self.read_next.keys().any(|id| self.unconfirmed(*id) > 0)
    }

    /// Messages of the partition read past what the broker confirmed committing.
    pub(crate) fn unconfirmed(&self, id: u32) -> i64 {
        match (self.read_next.get(&id), self.confirmed.get(&id)) {
            (Some(read), Some(confirmed)) => (read - confirmed).max(0),
            _ => 0,
        }
    }

    /// Messages of the partition that are not done, given its end and the consumer's
    /// position. The position alone counts what waits here in memory as done: a stream
    /// that had read its whole backlog and processed a third of it reported a lag of 0.
    pub(crate) fn behind(&self, id: u32, end: i64, position: i64) -> i64 {
        let all_read = match (self.polled_next.get(&id), self.read_next.get(&id)) {
            (Some(polled), read) => read == Some(polled),
            (None, _) => true,
        };
        let from = match self.confirmed.get(&id) {
            Some(confirmed) if !all_read || self.unconfirmed(id) > 0 => *confirmed,
            // The position moved past transaction markers, which carry no message.
            _ => position,
        };
        (end - from).max(0)
    }

    /// Records how far the poll thread is with these messages' partitions.
    fn note_polled(&mut self, chunk: &[Fetched]) {
        let mut rest = chunk;
        while let Some(first) = rest.first() {
            // Messages come in runs of one partition.
            let same = |f: &&Fetched| {
                f.message.partition() == first.message.partition()
                    && f.message.topic() == first.message.topic()
            };
            let run = rest.iter().take_while(same).count();
            let next = rest[run - 1].message.offset() + 1;
            let id = self.id(first.message.topic(), first.message.partition());
            self.polled_next.insert(id, next);
            rest = &rest[run..];
        }
    }

    /// The committed offsets of the partitions, to commit synchronously.
    pub(crate) fn committed_list(&self, ids: impl Iterator<Item = u32>) -> TopicPartitionList {
        let mut list = TopicPartitionList::new();
        for id in ids {
            if let (Some(offset), Some((topic, partition))) =
                (self.committed.get(&id), self.names.get(id as usize))
            {
                let _ = list.add_partition_offset(topic, *partition, Offset::Offset(*offset));
            }
        }
        list
    }
}

impl Table {
    pub(crate) fn id(&mut self, topic: &str, partition: i32) -> u32 {
        let key = (topic.to_string(), partition);
        if let Some(id) = self.ids.get(&key) {
            return *id;
        }
        let id = u32::try_from(self.names.len()).unwrap_or(u32::MAX);
        self.ids.insert(key.clone(), id);
        self.names.push(key);
        id
    }

    pub(crate) fn assign(&mut self, id: u32) -> AssignmentEpoch {
        self.next_epoch += 1;
        let epoch = AssignmentEpoch(self.next_epoch);
        self.epochs.insert(id, epoch);
        epoch
    }
}

/// What the poll thread hands to the stream, in the order librdkafka delivered it: an
/// assignment change is never reordered with the messages around it.
pub(crate) enum Polled {
    /// Messages polled together: one handoff per chunk, not per message (I-84).
    Messages(Vec<Fetched>),
    /// The broker confirmed commits: a partition held at its unconfirmed limit may read on.
    Confirmed,
    Event(SourceEvent),
    Error(KafkaError),
    /// A bounded stream's partition (by number) was read to the end it had when fetched:
    /// sent after that partition's messages, in the same channel.
    PartitionEnd(i32),
}

/// A polled message and its value decoded for the blocks (Avro and Protobuf as JSON), or why it could
/// not be: then the message keeps its bytes and says why in a mage-decode-error header.
pub(crate) struct Fetched {
    message: rdkafka::message::OwnedMessage,
    value: Option<Vec<u8>>,
    error: Option<String>,
}

/// How the poll thread turns a message into the value blocks get.
pub(crate) struct Reading {
    decoder: Option<MessageDecoder>,
    /// Mage's `include_metadata`: `{"data": <value>, "metadata": {key, partition, offset,
    /// time, topic}}`.
    include_metadata: bool,
}

impl Fetched {
    fn new(message: rdkafka::message::OwnedMessage, reading: &mut Reading) -> Fetched {
        let (mut value, error) = match (reading.decoder.as_mut(), message.payload()) {
            (Some(decoder), Some(payload)) => match decoder.decode(payload) {
                Ok(json) => (Some(json), None),
                Err(error) => (None, Some(error)),
            },
            _ => (None, None),
        };
        if reading.include_metadata && error.is_none() {
            let data = value
                .take()
                .unwrap_or_else(|| message.payload().unwrap_or_default().to_vec());
            value = Some(with_metadata(&message, &data));
        }
        Fetched {
            message,
            value,
            error,
        }
    }

    #[cfg(test)]
    pub(crate) fn plain(message: rdkafka::message::OwnedMessage) -> Fetched {
        Fetched {
            message,
            value: None,
            error: None,
        }
    }

    /// What the message holds in memory, about: its bytes and this struct.
    fn size(&self) -> usize {
        size_of::<Fetched>()
            + self.message.payload().map_or(0, <[u8]>::len)
            + self.message.key().map_or(0, <[u8]>::len)
            + self.value.as_ref().map_or(0, Vec::len)
    }
}

/// The message as Mage's `include_metadata` hands it over: its value (JSON as it is, text as
/// a string) under `data`, and where it comes from under `metadata`. A key that is not
/// UTF-8 is its base64 text.
pub(crate) fn with_metadata(message: &rdkafka::message::OwnedMessage, data: &[u8]) -> Vec<u8> {
    use base64::Engine as _;

    let data: String = if serde_json::from_slice::<&serde_json::value::RawValue>(data).is_ok() {
        String::from_utf8_lossy(data).into_owned()
    } else {
        Value::String(String::from_utf8_lossy(data).into_owned()).to_string()
    };
    let key = match message.key() {
        None | Some([]) => Value::Null,
        Some(bytes) => match std::str::from_utf8(bytes) {
            Ok(text) => Value::String(text.to_string()),
            Err(_) => Value::String(base64::engine::general_purpose::STANDARD.encode(bytes)),
        },
    };
    format!(
        r#"{{"data":{data},"metadata":{{"key":{key},"partition":{},"offset":{},"time":{},"topic":{}}}}}"#,
        message.partition(),
        message.offset(),
        message.timestamp().to_millis().unwrap_or(0),
        Value::String(message.topic().to_string()),
    )
    .into_bytes()
}

pub(crate) fn source_topics(config: &Value) -> Result<Vec<String>, ConnectorError> {
    match (config.get("topics"), text(config, "topic")) {
        (Some(Value::Array(list)), _) if !list.is_empty() => Ok(list
            .iter()
            .filter_map(|t| t.as_str().map(String::from))
            .collect()),
        (_, Some(topic)) => Ok(vec![topic]),
        _ => Err(ConnectorError::fatal(
            "Kafka source settings need topic or topics.",
        )),
    }
}

/// The source's consumer group's committed next offset of each partition of its topics,
/// named as [`partition_name`]; a partition the group has none for is left out. For a
/// savepoint of a stopped service, whose state agrees with these offsets.
pub fn committed_positions(config: &Value) -> Result<Vec<(String, i64)>, ConnectorError> {
    let topics = source_topics(config)?;
    let group = text(config, "consumer_group")
        .ok_or_else(|| ConnectorError::fatal("Kafka source settings need consumer_group."))?;
    let mut client = client_config(config)?;
    client
        .set("group.id", group)
        .set("enable.auto.commit", "false");
    let consumer: BaseConsumer = client.create().map_err(connector_error)?;
    oauth::sign_in(consumer.client(), OAuth::from_config(config)?.as_deref())?;
    let within = Duration::from_secs(30);
    let mut list = TopicPartitionList::new();
    for topic in &topics {
        let metadata = consumer
            .fetch_metadata(Some(topic), within)
            .map_err(connector_error)?;
        for found in metadata.topics().iter().filter(|t| t.name() == topic) {
            for partition in found.partitions() {
                list.add_partition(topic, partition.id());
            }
        }
    }
    let committed = committed_offsets(&consumer, &list)?;
    Ok(committed
        .elements()
        .iter()
        .filter_map(|e| match e.offset() {
            Offset::Offset(next) if next >= 0 => {
                Some((partition_name(e.topic(), e.partition()), next))
            }
            _ => None,
        })
        .collect())
}

/// A partition's name where a database keeps its position (exactly-once into PostgreSQL):
/// topic names have no `/`.
pub fn partition_name(topic: &str, partition: i32) -> String {
    format!("{topic}/{partition}")
}

/// What the stream hears of an error: nothing yet of a lost connection, which the broker
/// watch looks into.
fn failure(consumer: &KafkaConsumer, error: KafkaError) -> Option<Polled> {
    if connection_lost(&error) {
        let lost = &consumer.context().disconnected;
        lost.store(true, Ordering::Relaxed);
        return None;
    }
    Some(Polled::Error(error))
}

/// Polls the consumer until stopped. Rebalance callbacks run here, so a revoke can wait for
/// the stream without holding up the stream's own task.
pub(crate) fn poll_loop(
    consumer: &Arc<KafkaConsumer>,
    committer: &Arc<Committer>,
    table: &Arc<Mutex<Table>>,
    stop: &Arc<AtomicBool>,
    mut reading: Reading,
) {
    let polled = consumer.context().polled.clone();
    let log = LogQueue::new(consumer);
    let mut lag_at = Instant::now();
    let mut recommit_at = Instant::now();
    while !stop.load(Ordering::Relaxed) {
        log.drain();
        // One message woke the stream's task and parked it again each time: the two
        // threads mostly waited on each other (I-84). The messages librdkafka already
        // holds go together.
        let mut items = Vec::with_capacity(3);
        // A partition at its unconfirmed limit waits for these answers: the stream hears
        // of them at once, not with the next messages (I-460).
        if committer.drain(table) {
            items.push(Polled::Confirmed);
        }
        // While commits are unanswered, answers are looked for every few milliseconds:
        // with nothing left to fetch, a 100 ms poll held them back, and the stream read at
        // a quarter of its speed.
        let waiting = table
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .waiting_for_commits();
        let timeout = Duration::from_millis(if waiting { 2 } else { 100 });
        match consumer.poll(timeout) {
            Some(Ok(message)) => {
                // Decoded here, on the poll thread: a new schema's first read from the
                // registry waits here, not in the stream's loop.
                let mut chunk = Vec::with_capacity(CHUNK);
                chunk.push(Fetched::new(message.detach(), &mut reading));
                while chunk.len() < CHUNK {
                    match consumer.poll(Duration::ZERO) {
                        Some(Ok(message)) => {
                            chunk.push(Fetched::new(message.detach(), &mut reading));
                        }
                        Some(Err(KafkaError::PartitionEOF(partition))) => {
                            items.push(Polled::PartitionEnd(partition));
                        }
                        Some(Err(error)) => {
                            items.extend(failure(consumer, error));
                            break;
                        }
                        None => break,
                    }
                }
                table
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner)
                    .note_polled(&chunk);
                items.insert(0, Polled::Messages(chunk));
            }
            // Only bounded streams turn these on (enable.partition.eof).
            Some(Err(KafkaError::PartitionEOF(partition))) => {
                items.push(Polled::PartitionEnd(partition));
            }
            Some(Err(error)) => items.extend(failure(consumer, error)),
            None => {}
        }
        if items
            .into_iter()
            .any(|item| polled.blocking_send(item).is_err())
        {
            break;
        }
        if lag_at.elapsed() >= LAG_EVERY {
            lag_at = Instant::now();
            update_lag(consumer, table);
        }
        // On this thread, which also runs the revokes: a partition given up is out of the
        // table before its positions could be committed again.
        if recommit_at.elapsed() >= RECOMMIT_EVERY {
            recommit_at = Instant::now();
            let list = {
                let table = table
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner);
                table.committed_list(table.epochs.keys().copied())
            };
            if list.count() > 0 {
                let _ = committer.commit(&list);
            }
        }
    }
}

/// Lag per partition from the high watermarks librdkafka keeps from its fetches (no request
/// to the broker) and what the stream has done (see [`Table::behind`]).
pub(crate) fn update_lag(consumer: &KafkaConsumer, table: &Mutex<Table>) {
    let Ok(positions) = consumer.position() else {
        return;
    };
    let mut lag = BTreeMap::new();
    let mut table = table
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    for element in positions.elements() {
        let id = table.id(element.topic(), element.partition());
        if !table.epochs.contains_key(&id) {
            continue;
        }
        let position = match element.offset() {
            Offset::Offset(position) => Some(position),
            // Nothing read yet: where the partition was started.
            _ => table.starts.get(&id).copied(),
        };
        let high = cached_high_watermark(consumer, element.topic(), element.partition())
            .filter(|high| *high >= 0);
        if let (Some(position), Some(high)) = (position, high) {
            lag.insert(id, table.behind(id, high, position));
        } else if let Some(known) = table.lag.get(&id) {
            lag.insert(id, *known);
        }
    }
    table.lag = lag;
}

/// The partition's high watermark as librdkafka last saw it in a fetch. rdkafka has no
/// wrapper for it; `fetch_watermarks` asks the broker, which the poll thread must not wait on.
pub(crate) fn cached_high_watermark(
    consumer: &KafkaConsumer,
    topic: &str,
    partition: i32,
) -> Option<i64> {
    use rdkafka::bindings::{rd_kafka_get_watermark_offsets, rd_kafka_resp_err_t};

    let topic = std::ffi::CString::new(topic).ok()?;
    let (mut low, mut high) = (0i64, 0i64);
    // SAFETY: the client handle lives as long as `consumer`, the topic is a valid C string
    // for the call, and the function only reads librdkafka's cached offsets (thread safe).
    let code = unsafe {
        rd_kafka_get_watermark_offsets(
            consumer.client().native_ptr(),
            topic.as_ptr(),
            partition,
            &raw mut low,
            &raw mut high,
        )
    };
    (code == rd_kafka_resp_err_t::RD_KAFKA_RESP_ERR_NO_ERROR).then_some(high)
}

pub(crate) struct Pending {
    builder: EnvelopeBuilder,
    epoch: AssignmentEpoch,
    first: i64,
    last: i64,
    started: Instant,
}

pub struct KafkaSource {
    pub(crate) consumer: Arc<KafkaConsumer>,
    pub(crate) committer: Arc<Committer>,
    pub(crate) table: Arc<Mutex<Table>>,
    pub(crate) polled: mpsc::Receiver<Polled>,
    pub(crate) stop: Arc<AtomicBool>,
    pub(crate) thread: Option<std::thread::JoinHandle<()>>,
    /// Partitions being revoked: their messages still in the channel are not delivered.
    pub(crate) revoking: BTreeSet<u32>,
    pub(crate) pending: BTreeMap<u32, Pending>,
    /// Assignments made at start (Mage's offset assigns partitions itself).
    pub(crate) initial: std::collections::VecDeque<SourceEvent>,
    pub(crate) seq: BTreeMap<u32, u64>,
    pub(crate) paused: BTreeSet<u32>,
    /// Messages polled but not yet in a batch, per partition: a paused partition's wait
    /// here without holding back the other partitions' (I-197).
    pub(crate) carry: BTreeMap<u32, std::collections::VecDeque<Fetched>>,
    /// Bytes in `carry` per partition, and how many all of them may hold (see
    /// [`KafkaSource::wait_for_room`]). Without a limit, a partition at its unconfirmed limit (which is not a
    /// pause) let the loop read on, and a stream started on a backlog of 1.95 million
    /// messages read them all into 2.6 GB.
    pub(crate) carried: BTreeMap<u32, usize>,
    pub(crate) carry_limit: usize,
    /// Partitions with more than their share of the limit, paused in librdkafka until half
    /// of the share is left.
    pub(crate) overfull: BTreeSet<u32>,
    /// Since when `carry` holds more than the limit.
    pub(crate) full_since: Option<Instant>,
    /// Paused partitions only held back, since when; the others are paused in librdkafka.
    pub(crate) held: BTreeMap<u32, Instant>,
    pub(crate) stopped: BTreeSet<u32>,
    pub(crate) limits: BatchLimits,
    pub(crate) read: ReadPositions,
    /// A bounded stream (`stop_at`): it ends once every partition has been read to its bound.
    pub(crate) bounded: bool,
    pub(crate) bounds: BTreeMap<u32, Bound>,
    /// Bounded partitions read to their end, paused in librdkafka.
    pub(crate) ended: BTreeSet<u32>,
}

/// The last offset read from each partition under its assignment. librdkafka can hand a
/// message over twice after a broker's controlled shutdown (it fetched the partition again
/// from an earlier position), and the stream wrote it twice. Within one assignment the
/// source never seeks back, so an offset at or below the last one read is such a repeat;
/// after a new assignment, reading uncommitted messages again is at-least-once delivery.
#[derive(Debug, Default)]
pub(crate) struct ReadPositions(BTreeMap<u32, (AssignmentEpoch, i64)>);

impl ReadPositions {
    /// Records the offset; false when the partition's assignment read it already.
    pub(crate) fn first_read(&mut self, id: u32, epoch: AssignmentEpoch, offset: i64) -> bool {
        match self.0.get(&id) {
            Some((read_in, last)) if *read_in == epoch && offset <= *last => false,
            _ => {
                self.0.insert(id, (epoch, offset));
                true
            }
        }
    }
}

impl KafkaSource {
    /// `byte_budget`: the stream's in-flight byte budget; librdkafka's own queue is sized
    /// from it so the client cannot buffer past what the stream allows.
    pub fn new(
        config: &Value,
        limits: BatchLimits,
        byte_budget: u64,
    ) -> Result<KafkaSource, ConnectorError> {
        Self::with_start_positions(config, limits, byte_budget, None)
    }

    /// A source whose partitions start where `starts` says (exactly-once into a database,
    /// which keeps the positions): each assigned partition is claimed there first.
    pub fn with_start_positions(
        config: &Value,
        limits: BatchLimits,
        byte_budget: u64,
        starts: Option<&Arc<dyn StartPositions>>,
    ) -> Result<KafkaSource, ConnectorError> {
        let topics = source_topics(config)?;
        let group = text(config, "consumer_group")
            .ok_or_else(|| ConnectorError::fatal("Kafka source settings need consumer_group."))?;
        let stop_reading = stop_at(config)?;
        let mut client = client_config(config)?;
        let servers = client
            .get("bootstrap.servers")
            .unwrap_or_default()
            .to_string();
        let queue_kb = (byte_budget / 1024).clamp(1024, 65536);
        client
            .set("group.id", group)
            .set("enable.auto.commit", "false")
            .set("enable.auto.offset.store", "false")
            // A bounded stream learns that a partition was read to its end from these, in
            // order after the partition's messages.
            .set(
                "enable.partition.eof",
                if stop_reading.is_some() {
                    "true"
                } else {
                    "false"
                },
            )
            .set("partition.assignment.strategy", "cooperative-sticky")
            // librdkafka writes debug lines only for the contexts `librdkafka: {debug: ...}`
            // names; without a level set, rdkafka took it from a logger the engine does not
            // have, and librdkafka dropped even its errors.
            .set_log_level(rdkafka::config::RDKafkaLogLevel::Debug)
            .set("queued.max.messages.kbytes", queue_kb.to_string())
            // The queue is kept small (the stream's byte budget), so it is often full; after
            // that librdkafka waits fetch.queue.backoff.ms (1 second by default) before it
            // fetches again, and a stream sat idle most of the time (I-78).
            .set("fetch.queue.backoff.ms", "20")
            .set(
                "auto.offset.reset",
                text(config, "auto_offset_reset").unwrap_or_else(|| "latest".into()),
            );
        let table = Arc::new(Mutex::new(Table::default()));
        let (tx, polled) = mpsc::channel(CHANNEL);
        let stop = Arc::new(AtomicBool::new(false));
        let oauth = OAuth::from_config(config)?;
        let consumer: KafkaConsumer = client
            .create_with_context(RebalanceContext {
                table: table.clone(),
                polled: tx,
                disconnected: AtomicBool::new(false),
                stopped: stop.clone(),
                starts: starts.cloned(),
                oauth: oauth.clone(),
            })
            .map_err(connector_error)?;
        oauth::sign_in(consumer.client(), oauth.as_deref())?;
        let reading = Reading {
            decoder: message_decoder(config)?,
            include_metadata: config
                .get("include_metadata")
                .and_then(Value::as_bool)
                .unwrap_or(false),
        };
        let mut initial = std::collections::VecDeque::new();
        let offset = match config.get("offset").filter(|o| !o.is_null()) {
            Some(offset) => Some(offset.clone()),
            None if stop_reading.is_some() => Some(all_partitions(
                &consumer,
                &topics,
                &text(config, "auto_offset_reset").unwrap_or_else(|| "latest".into()),
            )?),
            None => None,
        };
        let mut bounds = BTreeMap::new();
        if let Some(offset) = offset {
            // Mage's offset: the listed partitions, assigned without the group's rebalancing.
            let (assigned, started) =
                assign_from(&consumer, &table, &offset, starts.map(AsRef::as_ref))?;
            for (id, epoch) in assigned {
                initial.push_back(SourceEvent::Assigned {
                    partition: PartitionId(id),
                    epoch,
                });
            }
            if let Some(at) = stop_reading {
                bounds = bounds_of(&consumer, &table, &started, at)?;
            }
        } else {
            let names: Vec<&str> = topics.iter().map(String::as_str).collect();
            consumer.subscribe(&names).map_err(connector_error)?;
        }
        let consumer = Arc::new(consumer);
        watch_brokers(
            "source",
            Arc::downgrade(&consumer),
            topics[0].clone(),
            servers,
            stop.clone(),
            Watched {
                answers: |consumer: &KafkaConsumer, topic| broker_answers(consumer.client(), topic),
                add: |consumer, servers| add_brokers(consumer.client(), servers),
                lost: |consumer| {
                    let lost = &consumer.context().disconnected;
                    lost.swap(false, Ordering::Relaxed)
                },
                // A full channel has messages for the stream, which it can go on with.
                report: |consumer| {
                    let code = RDKafkaErrorCode::BrokerTransportFailure;
                    let error = Polled::Error(KafkaError::MessageConsumption(code));
                    let _ = consumer.context().polled.try_send(error);
                },
            },
        )?;
        watch_partitions(
            Arc::downgrade(&consumer),
            table.clone(),
            text(config, "auto_offset_reset").unwrap_or_else(|| "latest".into()),
            stop.clone(),
        )?;
        let committer = Arc::new(Committer::new(consumer.clone()));
        let thread = std::thread::Builder::new()
            .name("kafka-source".into())
            .spawn({
                let (consumer, committer) = (consumer.clone(), committer.clone());
                let (table, stop) = (table.clone(), stop.clone());
                move || poll_loop(&consumer, &committer, &table, &stop, reading)
            })
            .map_err(|e| ConnectorError::fatal(format!("Kafka: {e}")))?;
        Ok(KafkaSource {
            consumer,
            committer,
            table,
            polled,
            stop,
            thread: Some(thread),
            revoking: BTreeSet::new(),
            pending: BTreeMap::new(),
            initial,
            seq: BTreeMap::new(),
            paused: BTreeSet::new(),
            carry: BTreeMap::new(),
            carried: BTreeMap::new(),
            carry_limit: usize::try_from(byte_budget).unwrap_or(usize::MAX),
            overfull: BTreeSet::new(),
            full_since: None,
            read: ReadPositions::default(),
            held: BTreeMap::new(),
            stopped: BTreeSet::new(),
            limits,
            bounded: stop_reading.is_some(),
            bounds,
            ended: BTreeSet::new(),
        })
    }

    fn handle(&mut self, event: SourceEvent) -> SourceEvent {
        match &event {
            SourceEvent::Revoking { partition, .. } => {
                // Messages read but not yet in a batch stay with the partition: the next
                // owner reads them.
                self.pending.remove(&partition.0);
                self.drop_carry(partition.0);
                self.paused.remove(&partition.0);
                self.held.remove(&partition.0);
                self.stopped.remove(&partition.0);
                self.revoking.insert(partition.0);
            }
            SourceEvent::Assigned { partition, .. } => {
                // Messages polled before the assignment belong to an earlier one.
                self.drop_carry(partition.0);
                self.revoking.remove(&partition.0);
                self.seq.insert(partition.0, 0);
                // librdkafka keeps a partition's pause across a revoke: one paused when the
                // group took it away came back paused, and was never read again (I-198). A
                // new assignment fetches; a pause holds it again.
                if let Some(list) = self.tpl(partition.0) {
                    let _ = self.consumer.resume(&list);
                }
                self.stopped.remove(&partition.0);
                if self.paused.contains(&partition.0) {
                    self.held.insert(partition.0, Instant::now());
                }
            }
            _ => {}
        }
        event
    }

    fn take(&mut self, id: u32) -> Result<Option<SourceEvent>, ConnectorError> {
        let Some(mut pending) = self.pending.remove(&id) else {
            return Ok(None);
        };
        let bytes = pending.builder.bytes() as u64;
        let records = u32::try_from(pending.builder.len()).unwrap_or(u32::MAX);
        let batch = pending
            .builder
            .finish()
            .map_err(|e| ConnectorError::fatal(e.to_string()))?;
        let seq = self.seq.entry(id).or_insert(0);
        let meta = BatchMeta {
            id: BatchId {
                partition: PartitionId(id),
                epoch: pending.epoch,
                seq: *seq,
            },
            first: Position::Offset(pending.first),
            last: Position::Offset(pending.last),
            records,
            bytes,
        };
        *seq += 1;
        Ok(Some(SourceEvent::Batch { batch, meta }))
    }

    fn full(&self, pending: &Pending) -> bool {
        pending.builder.len() >= self.limits.max_records
            || pending.builder.bytes() >= self.limits.max_bytes
    }

    /// A batch of a partition not paused that is full, or (when `due`) the oldest one past
    /// its wait.
    fn ready(&mut self, due: bool) -> Result<Option<SourceEvent>, ConnectorError> {
        let full = self
            .pending
            .iter()
            .find(|(id, p)| !self.paused.contains(id) && self.full(p));
        if let Some((id, _)) = full {
            let id = *id;
            return self.take(id);
        }
        let now = Instant::now();
        let oldest = self
            .pending
            .iter()
            .filter(|(id, _)| !self.paused.contains(id))
            .min_by_key(|(_, p)| p.started)
            .filter(|(_, p)| due || now.duration_since(p.started) >= self.limits.max_wait)
            .map(|(id, _)| *id);
        match oldest {
            Some(id) => self.take(id),
            None => Ok(None),
        }
    }

    fn wait(&self) -> Duration {
        let now = Instant::now();
        self.pending
            .iter()
            .filter(|(id, _)| !self.paused.contains(id))
            .map(|(_, p)| (p.started + self.limits.max_wait).saturating_duration_since(now))
            .min()
            .unwrap_or(self.limits.max_wait)
            .max(Duration::from_millis(1))
    }

    fn unconfirmed(&self, id: u32) -> i64 {
        let table = self
            .table
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        table.unconfirmed(id)
    }

    fn tpl(&self, id: u32) -> Option<TopicPartitionList> {
        let table = self
            .table
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let (topic, partition) = table.names.get(id as usize)?.clone();
        let mut list = TopicPartitionList::new();
        list.add_partition(&topic, partition);
        Some(list)
    }

    /// A bounded partition read to its end: librdkafka fetches no more of it.
    fn end_partition(&mut self, id: u32) {
        if self.ended.insert(id)
            && let Some(list) = self.tpl(id)
        {
            let _ = self.consumer.pause(&list);
        }
    }

    /// A bounded partition number reached the end librdkafka knew when it fetched it: every
    /// message before that end came through the channel already. The consumer's position
    /// says which topic's partition it was (it moved past transaction markers and compacted
    /// gaps, which carry no message).
    fn partition_end(&mut self, partition: i32) {
        let ids: Vec<u32> = {
            let table = self
                .table
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            self.bounds
                .keys()
                .filter(|id| {
                    table
                        .names
                        .get(**id as usize)
                        .is_some_and(|(_, p)| *p == partition)
                })
                .copied()
                .collect()
        };
        for id in ids {
            let Some(list) = self.tpl(id) else { continue };
            let Ok(positions) = self.consumer.position() else {
                continue;
            };
            let (topic, number) = {
                let element = &list.elements()[0];
                (element.topic().to_string(), element.partition())
            };
            let at = positions
                .elements()
                .iter()
                .find(|e| e.topic() == topic && e.partition() == number)
                .and_then(|e| match e.offset() {
                    Offset::Offset(n) => Some(n),
                    _ => None,
                });
            if let (Some(at), Some(bound)) = (at, self.bounds.get_mut(&id))
                && at >= bound.end
            {
                bound.next = bound.next.max(bound.end);
                self.end_partition(id);
            }
        }
    }

    /// A bounded stream: Some(true) once every partition was read to its end and nothing is
    /// left to hand over, Some(false) while batches still wait; None while a partition reads.
    fn bounded_progress(&mut self) -> Option<bool> {
        if !self.bounded || self.bounds.values().any(|b| !b.done()) {
            return None;
        }
        let done: Vec<u32> = self
            .bounds
            .keys()
            .filter(|id| !self.ended.contains(id))
            .copied()
            .collect();
        for id in done {
            self.end_partition(id);
        }
        Some(
            self.pending.is_empty()
                && self
                    .carry
                    .values()
                    .all(std::collections::VecDeque::is_empty),
        )
    }

    /// Adds the message to its partition's batch; true when that batch is now full.
    fn add(&mut self, fetched: Fetched) -> bool {
        let Fetched {
            message,
            value,
            error,
        } = fetched;
        let (id, epoch) = {
            let mut table = self
                .table
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            let id = table.id(message.topic(), message.partition());
            (id, table.epochs.get(&id).copied())
        };
        // A message of a partition no longer assigned, or being revoked, is not delivered;
        // the next owner reads it.
        let Some(epoch) = epoch else { return false };
        if self.revoking.contains(&id) {
            return false;
        }
        let offset = message.offset();
        if let Some(bound) = self.bounds.get_mut(&id) {
            if offset >= bound.end {
                // Past the stream's end: left for a later stream to read. Messages come in
                // offset order, so every one before the end came through already: on a topic
                // still written to, this is how the partition ends.
                bound.next = bound.next.max(bound.end);
                self.end_partition(id);
                return false;
            }
            bound.next = bound.next.max(offset + 1);
        }
        {
            let mut table = self
                .table
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            // Until the broker confirms a commit, the assignment's first offset is the one a
            // restart would read from.
            table.confirmed.entry(id).or_insert(offset);
            let next = table.read_next.entry(id).or_insert(offset + 1);
            *next = (*next).max(offset + 1);
        }
        if !self.read.first_read(id, epoch, offset) {
            write_log(
                "warn",
                "source",
                &format!(
                    "skipped offset {offset} of {} [{}]: librdkafka handed it over again",
                    message.topic(),
                    message.partition()
                ),
            );
            return false;
        }
        let mut headers: Vec<Header> = message
            .headers()
            .map(|h| {
                h.iter()
                    .map(|header| Header {
                        key: header.key.to_string(),
                        value: header.value.map(<[u8]>::to_vec).unwrap_or_default(),
                    })
                    .collect()
            })
            .unwrap_or_default();
        if let Some(error) = error {
            headers.push(Header {
                key: mage_stream_ports::DECODE_ERROR_HEADER.into(),
                value: error.into_bytes(),
            });
        }
        let envelope = Envelope {
            key: message.key().map(<[u8]>::to_vec),
            value: value
                .unwrap_or_else(|| message.payload().map(<[u8]>::to_vec).unwrap_or_default()),
            headers,
            partition: id,
            position: Some(offset),
            timestamp: message.timestamp().to_millis(),
        };
        let pending = self.pending.entry(id).or_insert_with(|| Pending {
            builder: EnvelopeBuilder::new(),
            epoch,
            first: offset,
            last: offset,
            started: Instant::now(),
        });
        pending.builder.push(&envelope);
        pending.last = offset;
        pending.builder.len() >= self.limits.max_records
            || pending.builder.bytes() >= self.limits.max_bytes
    }
}

impl KafkaSource {
    /// Pauses in librdkafka the held partitions that need it: held for [`HOLD`] (the poll
    /// thread must go on polling, for rebalances and max.poll.interval.ms), or with a full
    /// batch waiting while other partitions are read.
    fn stop_held(&mut self) {
        let now = Instant::now();
        let due: Vec<u32> = self
            .held
            .iter()
            .filter(|(id, since)| {
                now.duration_since(**since) >= HOLD
                    || self.pending.get(id).is_some_and(|p| self.full(p))
            })
            .map(|(id, _)| *id)
            .collect();
        for id in due {
            self.held.remove(&id);
            if self.stopped.insert(id)
                && let Some(list) = self.tpl(id)
            {
                let _ = self.consumer.pause(&list);
            }
        }
    }

    /// When every assigned partition is paused and one is only held: until when to stop
    /// reading the channel, so the poll thread and librdkafka's queue stop the fetching.
    fn holding_until(&self) -> Option<Instant> {
        let since = self.held.values().min()?;
        let table = self
            .table
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        table
            .epochs
            .keys()
            .all(|id| self.paused.contains(id))
            .then(|| *since + HOLD)
    }
}

impl KafkaSource {
    /// Adds the polled messages to their partitions' batches, each up to full: a full batch
    /// of a paused partition waits, and its other messages with it, while the other
    /// partitions go on. One queue for all held a paused partition's messages in front of
    /// the others', and its batch grew past full one message per wait (I-197).
    pub(crate) fn take_carry(&mut self) -> Result<Option<SourceEvent>, ConnectorError> {
        let ids: Vec<u32> = self.carry.keys().copied().collect();
        let limit =
            i64::try_from(UNCONFIRMED_BATCHES * self.limits.max_records).unwrap_or(i64::MAX);
        for id in ids {
            while !self.pending.get(&id).is_some_and(|p| self.full(p))
                && self.unconfirmed(id) < limit
            {
                let Some(message) = self
                    .carry
                    .get_mut(&id)
                    .and_then(std::collections::VecDeque::pop_front)
                else {
                    break;
                };
                if let Some(bytes) = self.carried.get_mut(&id) {
                    *bytes = bytes.saturating_sub(message.size());
                }
                self.add(message);
            }
            self.fetch_again(id);
            if self
                .carry
                .get(&id)
                .is_some_and(std::collections::VecDeque::is_empty)
            {
                self.carry.remove(&id);
            }
        }
        self.ready(false)
    }

    /// Puts a polled chunk's messages in their partitions' queues.
    pub(crate) fn carry_chunk(&mut self, chunk: Vec<Fetched>) {
        let mut table = self
            .table
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        for fetched in chunk {
            let id = table.id(fetched.message.topic(), fetched.message.partition());
            *self.carried.entry(id).or_default() += fetched.size();
            self.carry.entry(id).or_default().push_back(fetched);
        }
    }

    /// Until when to leave the polled messages in the channel, as `carry` is full; None to
    /// read on. While every partition has messages here, leaving them is enough: the channel
    /// fills, then librdkafka's queue, and the fetching stops. A pause in librdkafka drops
    /// what it fetched ahead, to be fetched again, which cost a third of the speed on a
    /// backlog. So the partitions over their share are paused only when another one waits
    /// for messages that may be behind theirs, or after [`HOLD`], when the poll thread has to
    /// poll again.
    pub(crate) fn wait_for_room(&mut self, now: Instant) -> Option<Instant> {
        if self.carried.values().sum::<usize>() <= self.carry_limit {
            self.full_since = None;
            return None;
        }
        let until = *self.full_since.get_or_insert(now) + HOLD;
        if now < until && !self.one_waits_for_messages() {
            // The poll thread, which reads the answers to the commits, waits on the full
            // channel: a partition at its unconfirmed limit waited for one until HOLD.
            let confirmed = self.committer.drain(&self.table);
            return Some(if confirmed {
                now
            } else {
                until.min(now + ROOM_EVERY)
            });
        }
        self.pause_overfull();
        None
    }

    /// Whether an assigned partition has nothing here while the broker has messages of it.
    fn one_waits_for_messages(&self) -> bool {
        let table = self
            .table
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        table.epochs.keys().any(|id| {
            self.carry
                .get(id)
                .is_none_or(std::collections::VecDeque::is_empty)
                && table.lag.get(id).is_none_or(|lag| *lag > 0)
        })
    }

    fn pause_overfull(&mut self) {
        let share = self.carry_share();
        let over: Vec<u32> = self
            .carried
            .iter()
            .filter(|(_, bytes)| **bytes > share)
            .map(|(id, _)| *id)
            .collect();
        for id in over {
            if self.overfull.insert(id)
                && !self.stopped.contains(&id)
                && let Some(list) = self.tpl(id)
            {
                let _ = self.consumer.pause(&list);
            }
        }
    }

    /// What one partition may hold of the limit when all of them have messages waiting.
    fn carry_share(&self) -> usize {
        let assigned = self
            .table
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .epochs
            .len();
        self.carry_limit / assigned.max(1)
    }

    /// Lets librdkafka fetch an overfull partition again once half its share is left, which
    /// covers the time the next fetch takes (see [`KafkaSource::pause`]).
    fn fetch_again(&mut self, id: u32) {
        if !self.overfull.contains(&id)
            || self.carried.get(&id).copied().unwrap_or(0) > self.carry_share() / 2
            || !self.overfull.remove(&id)
            || self.stopped.contains(&id)
            || self.ended.contains(&id)
        {
            return;
        }
        if let Some(list) = self.tpl(id) {
            let _ = self.consumer.resume(&list);
        }
    }

    fn drop_carry(&mut self, id: u32) {
        self.carry.remove(&id);
        self.carried.remove(&id);
        self.overfull.remove(&id);
    }
}

impl Source for KafkaSource {
    fn next_event(&mut self) -> BoxFuture<'_, Result<SourceEvent, ConnectorError>> {
        Box::pin(async move {
            if let Some(event) = self.initial.pop_front() {
                return Ok(event);
            }
            loop {
                if let Some(batch) = self.ready(false)? {
                    return Ok(batch);
                }
                // A chunk's messages before anything newer, so events keep their order.
                if let Some(batch) = self.take_carry()? {
                    return Ok(batch);
                }
                // A bounded stream read to its end hands over what it holds, then ends.
                match self.bounded_progress() {
                    Some(true) => return Ok(SourceEvent::End),
                    Some(false) => {
                        if let Some(batch) = self.ready(true)? {
                            return Ok(batch);
                        }
                    }
                    None => {}
                }
                self.stop_held();
                if let Some(until) = self.holding_until() {
                    tokio::time::sleep_until(until.into()).await;
                    continue;
                }
                if let Some(until) = self.wait_for_room(Instant::now()) {
                    tokio::time::sleep_until(until.into()).await;
                    continue;
                }
                let wait = self.wait();
                match tokio::time::timeout(wait, self.polled.recv()).await {
                    Ok(Some(Polled::Messages(chunk))) => self.carry_chunk(chunk),
                    Ok(Some(Polled::Confirmed)) => {}
                    Ok(Some(Polled::Event(event))) => return Ok(self.handle(event)),
                    Ok(Some(Polled::Error(error))) => return Err(connector_error(error)),
                    Ok(Some(Polled::PartitionEnd(partition))) => self.partition_end(partition),
                    Ok(None) => return Ok(SourceEvent::End),
                    Err(_) => {
                        return Ok(self.ready(true)?.unwrap_or(SourceEvent::Idle));
                    }
                }
            }
        })
    }

    fn commit<'a>(&'a mut self, commits: &'a [Commit]) -> BoxFuture<'a, CommitOutcome> {
        Box::pin(async move {
            let mut list = TopicPartitionList::new();
            {
                let mut table = self
                    .table
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner);
                let mut next = Vec::with_capacity(commits.len());
                for commit in commits {
                    let current = table.epochs.get(&commit.partition.0).copied();
                    let Position::Offset(last) = commit.position else {
                        return CommitOutcome::Failed(ConnectorError::fatal(
                            "Kafka acknowledges offsets",
                        ));
                    };
                    if current != Some(commit.epoch) {
                        return CommitOutcome::Stale;
                    }
                    let Some((topic, partition)) = table.names.get(commit.partition.0 as usize)
                    else {
                        return CommitOutcome::Stale;
                    };
                    // Kafka commits the next offset to read.
                    if let Err(error) =
                        list.add_partition_offset(topic, *partition, Offset::Offset(last + 1))
                    {
                        return CommitOutcome::Failed(connector_error(error));
                    }
                    next.push((commit.partition.0, last + 1));
                }
                table.committed.extend(next);
            }
            // Asynchronous, in order: a synchronous commit held the stream's loop for a
            // round trip to the coordinator on every batch (I-85). A commit that fails is
            // not tried again by librdkafka, so the poll thread commits the positions again
            // every RECOMMIT_EVERY, and synchronously before a partition is given up and at
            // close. Committed here means handed to librdkafka: after a crash, a batch can be
            // read again, as at-least-once allows, and reading stops UNCONFIRMED_BATCHES
            // past the broker's answers.
            match self.committer.commit(&list) {
                Ok(()) => CommitOutcome::Committed,
                Err(error) => match error.rdkafka_error_code() {
                    Some(
                        RDKafkaErrorCode::IllegalGeneration
                        | RDKafkaErrorCode::RebalanceInProgress
                        | RDKafkaErrorCode::UnknownMemberId,
                    ) => CommitOutcome::Stale,
                    _ => CommitOutcome::Failed(connector_error(error)),
                },
            }
        })
    }

    /// Holds the partition's batches back. librdkafka's pause drops what it fetched, and
    /// it fetched again about 0.8 seconds after a resume: a stream under backpressure,
    /// paused and resumed every few batches, stood still most of the time (I-78). Held, the
    /// partition is not read while every partition is paused, so the bounded channel and
    /// librdkafka's queue stop the fetching; [`KafkaSource::stop_held`] pauses it in
    /// librdkafka when that cannot last.
    fn pause(&mut self, partition: PartitionId) {
        if self.paused.insert(partition.0) && !self.stopped.contains(&partition.0) {
            self.held.insert(partition.0, Instant::now());
        }
    }

    fn resume(&mut self, partition: PartitionId) {
        self.paused.remove(&partition.0);
        self.held.remove(&partition.0);
        if self.stopped.remove(&partition.0)
            && !self.overfull.contains(&partition.0)
            && let Some(list) = self.tpl(partition.0)
        {
            let _ = self.consumer.resume(&list);
        }
    }

    fn revoked(&mut self, partition: PartitionId, _epoch: AssignmentEpoch) {
        let waiter = {
            let mut table = self
                .table
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            table.waiters.remove(&partition.0)
        };
        if let Some(waiter) = waiter {
            let _ = waiter.send(partition.0);
        }
    }

    fn lag(&self) -> BTreeMap<u32, i64> {
        self.table
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .lag
            .clone()
    }

    /// librdkafka does, and reports one lost broker as several errors, one per connection.
    fn reconnects(&self) -> bool {
        true
    }

    fn capabilities(&self) -> SourceCapabilities {
        SourceCapabilities {
            replayable: true,
            ordered: true,
            ack_kind: AckKind::Offset,
            max_instances: None,
            needs_keepalive: false,
            durable_positions: true,
        }
    }

    fn close(&mut self) -> BoxFuture<'_, ()> {
        Box::pin(async move {
            self.stop.store(true, Ordering::Relaxed);
            // A blocked send in the poll thread or a rebalance callback fails now.
            self.polled.close();
            // Unblock waiting revokes: the stream will not finish them.
            let waiters: Vec<_> = {
                let mut table = self
                    .table
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner);
                table.waiters.drain().collect()
            };
            for (id, waiter) in waiters {
                let _ = waiter.send(id);
            }
            if let Some(thread) = self.thread.take() {
                let _ = tokio::task::spawn_blocking(move || thread.join()).await;
            }
            // The last asynchronous commits, made sure of before the consumer leaves.
            let list = {
                let table = self
                    .table
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner);
                table.committed_list(table.epochs.keys().copied())
            };
            let consumer = self.consumer.clone();
            let _ = tokio::task::spawn_blocking(move || {
                if list.count() > 0 {
                    let _ = commit_within(&consumer, &list, COMMIT_WITHIN);
                }
                consumer.unsubscribe();
            })
            .await;
        })
    }
}

impl KafkaSource {
    /// Exactly-once delivery (I-36): a transactional producer for the stream's Kafka sinks
    /// (built with [`KafkaTransaction::sink`]) that commits this source's offsets in each
    /// transaction, so a `read_committed` consumer sees each message's outputs once. Its
    /// settings (`config`, a sink's: brokers and credentials) must reach the source's
    /// cluster: the offsets are committed there.
    pub fn transaction(
        &self,
        config: &Value,
        transactional_id: &str,
    ) -> Result<KafkaTransaction, ConnectorError> {
        let mut client = client_config(config)?;
        client
            .set("enable.idempotence", "true")
            .set("acks", "all")
            .set("transactional.id", transactional_id)
            .set_log_level(rdkafka::config::RDKafkaLogLevel::Debug);
        for (key, value) in SINK_DEFAULTS {
            if client.get(key).is_none() {
                client.set(*key, *value);
            }
        }
        let oauth = OAuth::from_config(config)?;
        let producer: Arc<FutureProducer<SinkContext>> = Arc::new(
            client
                .create_with_context(SinkContext {
                    oauth: oauth.clone(),
                })
                .map_err(connector_error)?,
        );
        oauth::sign_in(producer.client(), oauth.as_deref())?;
        // Fences an earlier producer with this id and aborts its open transaction.
        producer
            .init_transactions(TRANSACTION_TIMEOUT)
            .map_err(connector_error)?;
        producer.begin_transaction().map_err(connector_error)?;
        Ok(KafkaTransaction {
            producer,
            consumer: self.consumer.clone(),
            table: self.table.clone(),
        })
    }
}

impl Drop for KafkaSource {
    fn drop(&mut self) {
        // Also when the stream ends without close: the poll thread must not outlive it.
        self.stop.store(true, Ordering::Relaxed);
        self.polled.close();
    }
}
