//! Where a read starts and ends: start positions handed over, committed offsets, and the
//! bounds of a bounded read (`stop_at`).

use super::{
    AssignmentEpoch, BTreeMap, BaseConsumer, ConnectorError, Consumer, ConsumerContext, Duration,
    Instant, KafkaConsumer, KafkaError, Mutex, Offset, RDKafkaErrorCode, StartPositions, Table,
    TopicPartitionList, Value, claim_starts, connector_error,
};

/// Assigns Mage's `offset.partitions` to the consumer. Each starts where the consumer group
/// committed, or where `offset` says when the group has nothing for it: Mage seeks at every
/// start, which in a service read everything again after each restart.
pub(crate) fn assign_from(
    consumer: &KafkaConsumer,
    table: &Mutex<Table>,
    offset: &Value,
    starts: Option<&dyn StartPositions>,
) -> Result<(Vec<(u32, AssignmentEpoch)>, TopicPartitionList), ConnectorError> {
    let fatal = |message: &str| ConnectorError::fatal(format!("Kafka source offset: {message}"));
    let partitions: Vec<(String, i32)> = offset["partitions"]
        .as_array()
        .ok_or_else(|| fatal("it needs partitions, a list of {topic, partition}"))?
        .iter()
        .map(|p| {
            Ok((
                p["topic"]
                    .as_str()
                    .ok_or_else(|| fatal("a partition has no topic"))?
                    .to_string(),
                i32::try_from(
                    p["partition"]
                        .as_i64()
                        .ok_or_else(|| fatal("a partition has no number"))?,
                )
                .unwrap_or(
                    if (p["partition"]
                        .as_i64()
                        .ok_or_else(|| fatal("a partition has no number"))?)
                        < 0
                    {
                        i32::MIN
                    } else {
                        i32::MAX
                    },
                ),
            ))
        })
        .collect::<Result<_, ConnectorError>>()?;
    let mut list = TopicPartitionList::new();
    for (topic, partition) in &partitions {
        list.add_partition(topic, *partition);
    }
    let committed = committed_offsets(consumer, &list)?;
    let kind = offset["type"].as_str().unwrap_or("beginning");
    let wanted = match kind {
        "beginning" => Offset::Beginning,
        "end" => Offset::End,
        "int" => Offset::Offset(
            offset["value"]
                .as_i64()
                .ok_or_else(|| fatal("type int needs value, the offset"))?,
        ),
        "timestamp" => Offset::Invalid,
        other => {
            return Err(fatal(&format!(
                "type {other} is not beginning, end, int or timestamp"
            )));
        }
    };
    let starts_kept = starts;
    let mut starts = TopicPartitionList::new();
    let mut by_time = TopicPartitionList::new();
    for element in committed.elements() {
        let offset = match element.offset() {
            Offset::Offset(n) if n >= 0 => Offset::Offset(n),
            _ if kind == "timestamp" => {
                let at = offset_value_ms(offset).ok_or_else(|| {
                    fatal("type timestamp needs value, milliseconds since the epoch")
                })?;
                let _ = by_time.add_partition_offset(
                    element.topic(),
                    element.partition(),
                    Offset::Offset(at),
                );
                continue;
            }
            _ => wanted,
        };
        starts
            .add_partition_offset(element.topic(), element.partition(), offset)
            .map_err(connector_error)?;
    }
    if by_time.count() > 0 {
        let found = consumer
            .offsets_for_times(by_time, Duration::from_secs(30))
            .map_err(connector_error)?;
        for element in found.elements() {
            let offset = match element.offset() {
                Offset::Offset(n) if n >= 0 => Offset::Offset(n),
                // No message at or after the time: from the end.
                _ => Offset::End,
            };
            starts
                .add_partition_offset(element.topic(), element.partition(), offset)
                .map_err(connector_error)?;
        }
    }
    if let Some(kept) = starts_kept {
        claim_starts(kept, &mut starts)?;
    }
    consumer.assign(&starts).map_err(connector_error)?;
    let mut table = table
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    let assigned = partitions
        .iter()
        .map(|(topic, partition)| {
            let id = table.id(topic, *partition);
            (id, table.assign(id))
        })
        .collect();
    Ok((assigned, starts))
}

/// How long a start waits for the group's coordinator before it fails.
pub(crate) const COORDINATOR_WITHIN: Duration = Duration::from_secs(60);

/// Whether an error is the group's coordinator not ready yet: a new group, or one whose
/// coordinator moved or is loading, answers so for a few seconds.
pub(crate) fn coordinator_not_ready(error: &KafkaError) -> bool {
    matches!(
        error.rdkafka_error_code(),
        Some(
            RDKafkaErrorCode::NotCoordinator
                | RDKafkaErrorCode::CoordinatorLoadInProgress
                | RDKafkaErrorCode::CoordinatorNotAvailable
                | RDKafkaErrorCode::RequestTimedOut
                | RDKafkaErrorCode::OperationTimedOut
        )
    )
}

/// The group's committed offsets of the partitions, retried while its coordinator is not
/// ready (up to [`COORDINATOR_WITHIN`]): a stream started with a new group failed at once
/// with `NotCoordinator` and never started.
pub(crate) fn committed_offsets<C: ConsumerContext>(
    consumer: &BaseConsumer<C>,
    list: &TopicPartitionList,
) -> Result<TopicPartitionList, ConnectorError> {
    let deadline = Instant::now() + COORDINATOR_WITHIN;
    let mut wait = Duration::from_millis(200);
    loop {
        match consumer.committed_offsets(list.clone(), Duration::from_secs(30)) {
            Ok(committed) => return Ok(committed),
            Err(error) if coordinator_not_ready(&error) && Instant::now() < deadline => {
                std::thread::sleep(wait);
                wait = (wait * 2).min(Duration::from_secs(5));
            }
            Err(error) => return Err(connector_error(error)),
        }
    }
}

/// Where a bounded stream stops reading (`stop_at`), so it ends once it has read up to it:
/// at the end each partition had when the stream started, or before the first message at or
/// after a time.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum StopAt {
    End,
    /// Milliseconds since the epoch.
    Time(i64),
}

pub(crate) fn stop_at(config: &Value) -> Result<Option<StopAt>, ConnectorError> {
    match config.get("stop_at") {
        None | Some(Value::Null) => Ok(None),
        Some(Value::String(text)) if text == "end" || text == "latest" => Ok(Some(StopAt::End)),
        Some(Value::Number(n)) if n.as_i64().is_some() => Ok(n.as_i64().map(StopAt::Time)),
        Some(other) => Err(ConnectorError::fatal(format!(
            "Kafka source stop_at is end (the topic's end when the stream starts) or a time in \
             milliseconds since the epoch, not {other}."
        ))),
    }
}

/// Every partition of the topics, as Mage's `offset` lists them, for a bounded stream: it
/// reads all of them itself, so a rebalance cannot hand part of the range to another member.
/// A partition the group has no offset for starts as `auto_offset_reset` says.
pub(crate) fn all_partitions(
    consumer: &KafkaConsumer,
    topics: &[String],
    auto_offset_reset: &str,
) -> Result<Value, ConnectorError> {
    let mut partitions = Vec::new();
    for topic in topics {
        let metadata = consumer
            .fetch_metadata(Some(topic), Duration::from_secs(30))
            .map_err(connector_error)?;
        let Some(found) = metadata.topics().iter().find(|t| t.name() == topic) else {
            return Err(ConnectorError::fatal(format!(
                "Kafka: topic {topic} does not exist"
            )));
        };
        if found.partitions().is_empty() {
            return Err(ConnectorError::fatal(format!(
                "Kafka: topic {topic} does not exist or has no partitions"
            )));
        }
        for partition in found.partitions() {
            partitions.push(serde_json::json!({"topic": topic, "partition": partition.id()}));
        }
    }
    let kind = if auto_offset_reset == "earliest" {
        "beginning"
    } else {
        "end"
    };
    Ok(serde_json::json!({"type": kind, "partitions": partitions}))
}

/// A bounded partition: the first offset past the stream's end, and the next offset to read.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct Bound {
    pub(crate) end: i64,
    pub(crate) next: i64,
}

impl Bound {
    pub(crate) fn done(&self) -> bool {
        self.next >= self.end
    }
}

/// Each started partition's bound: its start resolved to an offset, and where it stops.
pub(crate) fn bounds_of(
    consumer: &KafkaConsumer,
    table: &Mutex<Table>,
    starts: &TopicPartitionList,
    stop: StopAt,
) -> Result<BTreeMap<u32, Bound>, ConnectorError> {
    let within = Duration::from_secs(30);
    let mut bounds = BTreeMap::new();
    for element in starts.elements() {
        let (topic, partition) = (element.topic(), element.partition());
        let (low, high) = consumer
            .fetch_watermarks(topic, partition, within)
            .map_err(connector_error)?;
        let next = match element.offset() {
            Offset::Offset(n) => n.clamp(low, high),
            Offset::End => high,
            _ => low,
        };
        let end = match stop {
            StopAt::End => high,
            StopAt::Time(at) => {
                let mut asked = TopicPartitionList::new();
                asked
                    .add_partition_offset(topic, partition, Offset::Offset(at))
                    .map_err(connector_error)?;
                let found = consumer
                    .offsets_for_times(asked, within)
                    .map_err(connector_error)?;
                match found
                    .elements()
                    .first()
                    .map(rdkafka::topic_partition_list::TopicPartitionListElem::offset)
                {
                    Some(Offset::Offset(n)) if n >= 0 => n,
                    // No message at or after the time: everything up to now.
                    _ => high,
                }
            }
        };
        let id = table
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .id(topic, partition);
        bounds.insert(id, Bound { end, next });
    }
    Ok(bounds)
}

pub(crate) fn offset_value_ms(offset: &Value) -> Option<i64> {
    offset["value"].as_i64()
}
