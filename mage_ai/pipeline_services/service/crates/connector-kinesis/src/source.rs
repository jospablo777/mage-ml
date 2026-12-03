//! The Kinesis source: MageML's Kinesis source settings (`stream_name`, `batch_size`), each
//! record's data a message, at least once.
//!
//! Positions: each shard's last sequence number whose record every sink took, saved in the
//! stream's state after the sinks (the source's [`PositionRecord`]). A restart reads each
//! shard after its saved sequence. Shards of the stream at the first start begin at LATEST,
//! as MageML's Python source begins; shards found later (a reshard's children) begin at
//! TRIM_HORIZON, so nothing between the split and the time they are found is lost. A child
//! shard is read once its parents are read to their end, so records of a key stay in order.
//! The shard list is read again every 30 seconds. The Python source read the shards of its
//! start only and stopped when they closed.
//!
//! Reading: GetRecords per shard, at most 5 calls a second a shard (Kinesis' limit), a shard
//! with nothing new asked again after a second; a throttled shard backs off; an expired
//! iterator is made again after the last record delivered.

use std::collections::{BTreeMap, VecDeque};
use std::sync::Arc;
use std::time::{Duration, Instant};

use base64::Engine as _;
use mage_stream_ports::settings::trimmed as text;
use mage_stream_ports::{
    AckKind, AssignmentEpoch, BatchLimits, Batcher, BoxFuture, Commit, CommitOutcome,
    ConnectorError, Envelope, PartitionId, Position, Source, SourceCapabilities, SourceEvent,
};
use serde_json::{Value, json};

use crate::api::{Api, region_and_endpoint};

const PARTITION: PartitionId = PartitionId(0);
const LIST_EVERY: Duration = Duration::from_secs(30);
const IDLE_SHARD_WAIT: Duration = Duration::from_secs(1);
const MIN_CALL_GAP: Duration = Duration::from_millis(200);

/// Where the source keeps its positions: the stream's state.
pub trait PositionRecord: Send + Sync {
    fn load(&self) -> Result<Option<String>, ConnectorError>;
    fn save(&self, positions: &str) -> Result<(), ConnectorError>;
}

#[derive(Debug, Clone)]
struct Shard {
    parents: Vec<String>,
    iterator: Option<String>,
    /// The last sequence delivered in this run, for a new iterator.
    delivered: Option<String>,
    /// Read to its end (no next iterator).
    finished: bool,
    next_call: Instant,
    throttled: Duration,
}

pub struct KinesisSource {
    api: Api,
    stream: String,
    record: Option<Arc<dyn PositionRecord>>,
    batch: Batcher,
    per_call: usize,
    epoch: u64,
    started: bool,
    shards: BTreeMap<String, Shard>,
    /// Saved: shard -> last sequence every sink took.
    saved: BTreeMap<String, String>,
    /// Shards known at the first start (LATEST when nothing is saved).
    first_shards: Option<Vec<String>>,
    listed_at: Option<Instant>,
    delivered: u64,
    /// Delivered position -> (shard, sequence), until committed.
    pending: BTreeMap<u64, (String, String)>,
    ready: VecDeque<String>,
}

fn sequence_order(sequence: &str) -> (usize, &str) {
    // Sequence numbers are decimal strings of growing length: compare by length, then text.
    (sequence.len(), sequence)
}

impl KinesisSource {
    pub fn new(config: &Value, limits: BatchLimits) -> Result<KinesisSource, ConnectorError> {
        let stream = text(config, "stream_name")
            .ok_or_else(|| ConnectorError::fatal("Kinesis source settings need stream_name."))?;
        let per_call = match text(config, "batch_size") {
            None => 10_000,
            Some(value) => value
                .parse::<usize>()
                .ok()
                .filter(|n| *n > 0)
                .map(|n| n.min(10_000))
                .ok_or_else(|| ConnectorError::fatal("Kinesis batch_size is a number."))?,
        };
        let (region, endpoint) =
            region_and_endpoint(text(config, "region"), text(config, "endpoint_url"))?;
        Ok(KinesisSource {
            api: Api::new(endpoint.as_deref(), &region, Duration::from_secs(30))?,
            stream,
            record: None,
            batch: Batcher::offsets(limits, PARTITION),
            per_call,
            epoch: 0,
            started: false,
            shards: BTreeMap::new(),
            saved: BTreeMap::new(),
            first_shards: None,
            listed_at: None,
            delivered: 0,
            pending: BTreeMap::new(),
            ready: VecDeque::new(),
        })
    }

    pub fn with_position_record(mut self, record: Arc<dyn PositionRecord>) -> KinesisSource {
        self.record = Some(record);
        self
    }

    fn load_positions(&mut self) -> Result<(), ConnectorError> {
        let Some(record) = &self.record else {
            return Ok(());
        };
        if let Some(text) = record.load()? {
            let value: Value = serde_json::from_str(&text).map_err(|e| {
                ConnectorError::fatal(format!("Kinesis positions are not JSON: {e}"))
            })?;
            if let Some(shards) = value.get("shards").and_then(Value::as_object) {
                for (shard, sequence) in shards {
                    if let Some(sequence) = sequence.as_str() {
                        self.saved.insert(shard.clone(), sequence.to_string());
                    }
                }
            }
            self.first_shards = value
                .get("first_shards")
                .and_then(Value::as_array)
                .map(|a| {
                    a.iter()
                        .filter_map(Value::as_str)
                        .map(str::to_string)
                        .collect()
                });
        }
        Ok(())
    }

    fn save_positions(&self) -> Result<(), ConnectorError> {
        let Some(record) = &self.record else {
            return Ok(());
        };
        let text = json!({"shards": self.saved, "first_shards": self.first_shards}).to_string();
        record.save(&text)
    }

    /// The stream's shards, new ones added.
    async fn list(&mut self) -> Result<(), ConnectorError> {
        let mut token: Option<String> = None;
        let mut found: Vec<(String, Vec<String>)> = Vec::new();
        loop {
            let body = match &token {
                Some(token) => json!({"NextToken": token}),
                None => json!({"StreamName": self.stream}),
            };
            let answer = self.api.call("ListShards", &body).await?;
            for shard in answer
                .get("Shards")
                .and_then(Value::as_array)
                .cloned()
                .unwrap_or_default()
            {
                let Some(id) = shard.get("ShardId").and_then(Value::as_str) else {
                    continue;
                };
                let parents = ["ParentShardId", "AdjacentParentShardId"]
                    .iter()
                    .filter_map(|k| shard.get(*k).and_then(Value::as_str))
                    .map(str::to_string)
                    .collect();
                found.push((id.to_string(), parents));
            }
            token = answer
                .get("NextToken")
                .and_then(Value::as_str)
                .map(str::to_string);
            if token.is_none() {
                break;
            }
        }
        if self.first_shards.is_none() {
            self.first_shards = Some(found.iter().map(|(id, _)| id.clone()).collect());
            self.save_positions()?;
        }
        let now = Instant::now();
        for (id, parents) in found {
            self.shards.entry(id).or_insert(Shard {
                parents,
                iterator: None,
                delivered: None,
                finished: false,
                next_call: now,
                throttled: Duration::ZERO,
            });
        }
        self.listed_at = Some(Instant::now());
        Ok(())
    }

    /// A shard is read once its parents (those still listed) are read to their end.
    fn readable(&self, id: &str) -> bool {
        let shard = &self.shards[id];
        !shard.finished
            && shard
                .parents
                .iter()
                .all(|parent| self.shards.get(parent).is_none_or(|p| p.finished))
    }

    async fn iterator(&mut self, id: &str) -> Result<Option<String>, ConnectorError> {
        let shard = &self.shards[id];
        let after = shard
            .delivered
            .clone()
            .or_else(|| self.saved.get(id).cloned());
        let body = match after {
            Some(sequence) => json!({
                "StreamName": self.stream, "ShardId": id,
                "ShardIteratorType": "AFTER_SEQUENCE_NUMBER",
                "StartingSequenceNumber": sequence,
            }),
            None => {
                let first = self
                    .first_shards
                    .as_ref()
                    .is_some_and(|f| f.iter().any(|s| s == id));
                json!({
                    "StreamName": self.stream, "ShardId": id,
                    "ShardIteratorType": if first { "LATEST" } else { "TRIM_HORIZON" },
                })
            }
        };
        match self.api.call("GetShardIterator", &body).await {
            Ok(answer) => Ok(answer
                .get("ShardIterator")
                .and_then(Value::as_str)
                .map(str::to_string)),
            // A shard trimmed away after it closed: nothing left to read.
            Err(error) if error.message.contains("ResourceNotFoundException") => Ok(None),
            Err(error) => Err(error),
        }
    }

    /// One GetRecords call on a shard that is due; false when no shard was due.
    async fn read_one(&mut self) -> Result<bool, ConnectorError> {
        let now = Instant::now();
        if self.ready.is_empty() {
            let due: Vec<String> = self
                .shards
                .iter()
                .filter(|(id, shard)| shard.next_call <= now && self.readable(id))
                .map(|(id, _)| id.clone())
                .collect();
            self.ready.extend(due);
        }
        let Some(id) = self.ready.pop_front() else {
            return Ok(false);
        };
        if self.shards[&id].iterator.is_none() {
            match self.iterator(&id).await? {
                Some(iterator) => self.shards.get_mut(&id).unwrap().iterator = Some(iterator),
                None => {
                    self.shards.get_mut(&id).unwrap().finished = true;
                    return Ok(true);
                }
            }
        }
        let iterator = self.shards[&id].iterator.clone().unwrap();
        let limit = self.per_call;
        let answer = match self
            .api
            .call(
                "GetRecords",
                &json!({"ShardIterator": iterator, "Limit": limit}),
            )
            .await
        {
            Ok(answer) => answer,
            Err(error) if error.message.contains("ExpiredIteratorException") => {
                self.shards.get_mut(&id).unwrap().iterator = None;
                return Ok(true);
            }
            Err(error) if error.retryable => {
                let shard = self.shards.get_mut(&id).unwrap();
                shard.throttled = (shard.throttled * 2).clamp(MIN_CALL_GAP, Duration::from_secs(5));
                shard.next_call = Instant::now() + shard.throttled;
                return Ok(true);
            }
            Err(error) => return Err(error),
        };
        let records = answer
            .get("Records")
            .and_then(Value::as_array)
            .cloned()
            .unwrap_or_default();
        for record in &records {
            let (Some(data), Some(sequence)) = (
                record.get("Data").and_then(Value::as_str),
                record.get("SequenceNumber").and_then(Value::as_str),
            ) else {
                continue;
            };
            let value = base64::engine::general_purpose::STANDARD
                .decode(data)
                .map_err(|e| ConnectorError::fatal(format!("Kinesis: record data: {e}")))?;
            self.delivered += 1;
            let position = self.delivered;
            self.pending
                .insert(position, (id.clone(), sequence.to_string()));
            let timestamp = record
                .get("ApproximateArrivalTimestamp")
                .and_then(Value::as_f64)
                .map(|seconds| (seconds * 1000.0) as i64);
            let envelope = Envelope {
                key: record
                    .get("PartitionKey")
                    .and_then(Value::as_str)
                    .map(|k| k.as_bytes().to_vec()),
                value,
                headers: Vec::new(),
                partition: PARTITION.0,
                position: Some(position as i64),
                timestamp,
            };
            self.batch.push(&envelope, position);
        }
        let shard = self.shards.get_mut(&id).unwrap();
        shard.throttled = Duration::ZERO;
        if let Some(last) = records
            .last()
            .and_then(|r| r.get("SequenceNumber"))
            .and_then(Value::as_str)
        {
            shard.delivered = Some(last.to_string());
        }
        match answer.get("NextShardIterator").and_then(Value::as_str) {
            Some(next) => shard.iterator = Some(next.to_string()),
            None => {
                shard.iterator = None;
                shard.finished = true;
            }
        }
        let behind = answer
            .get("MillisBehindLatest")
            .and_then(Value::as_i64)
            .unwrap_or(0);
        shard.next_call = Instant::now()
            + if records.is_empty() && behind == 0 {
                IDLE_SHARD_WAIT
            } else {
                MIN_CALL_GAP
            };
        Ok(true)
    }
}

impl Source for KinesisSource {
    fn next_event(&mut self) -> BoxFuture<'_, Result<SourceEvent, ConnectorError>> {
        Box::pin(async move {
            if !self.started {
                self.load_positions()?;
                self.list().await?;
                self.started = true;
                self.epoch += 1;
                self.batch.restart();
                return Ok(SourceEvent::Assigned {
                    partition: PARTITION,
                    epoch: AssignmentEpoch(self.epoch),
                });
            }
            let started = Instant::now();
            loop {
                if self.batch.full() {
                    return self.batch.take_or_idle(AssignmentEpoch(self.epoch));
                }
                if self.listed_at.is_none_or(|at| at.elapsed() >= LIST_EVERY) {
                    self.list().await?;
                }
                let read = self.read_one().await?;
                let wait = self.batch.wait();
                if started.elapsed() >= wait {
                    return self.batch.take_or_idle(AssignmentEpoch(self.epoch));
                }
                if !read {
                    tokio::time::sleep(MIN_CALL_GAP.min(wait.saturating_sub(started.elapsed())))
                        .await;
                }
            }
        })
    }

    fn commit<'a>(&'a mut self, commits: &'a [Commit]) -> BoxFuture<'a, CommitOutcome> {
        Box::pin(async move {
            for commit in commits {
                if commit.epoch != AssignmentEpoch(self.epoch) {
                    return CommitOutcome::Stale;
                }
                let Position::Offset(last) = commit.position else {
                    return CommitOutcome::Failed(ConnectorError::fatal(
                        "Kinesis acknowledges record positions",
                    ));
                };
                let later = self.pending.split_off(&(last as u64 + 1));
                let done = std::mem::replace(&mut self.pending, later);
                for (shard, sequence) in done.into_values() {
                    let newer = self
                        .saved
                        .get(&shard)
                        .is_none_or(|saved| sequence_order(&sequence) > sequence_order(saved));
                    if newer {
                        self.saved.insert(shard, sequence);
                    }
                }
            }
            match self.save_positions() {
                Ok(()) => CommitOutcome::Committed,
                Err(error) => CommitOutcome::Failed(error),
            }
        })
    }

    fn pause(&mut self, _partition: PartitionId) {}

    fn resume(&mut self, _partition: PartitionId) {}

    fn capabilities(&self) -> SourceCapabilities {
        SourceCapabilities {
            replayable: true,
            ordered: true,
            ack_kind: AckKind::Offset,
            // One reader per stream: positions are this instance's.
            max_instances: Some(1),
            needs_keepalive: false,
            // Delivered records are numbered from 1 at each start.
            durable_positions: false,
        }
    }

    fn close(&mut self) -> BoxFuture<'_, ()> {
        Box::pin(async move {
            self.started = false;
            self.shards.clear();
            self.pending.clear();
            self.ready.clear();
            self.batch.discard();
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn sequences_compare_as_numbers() {
        assert!(sequence_order("100") > sequence_order("99"));
        assert!(
            sequence_order("49590338271490256608559692538361571095921575989136588898")
                > sequence_order("49590338271490256608559692538361571095921575989136588897")
        );
    }

    #[test]
    fn settings_need_a_stream() {
        let limits = BatchLimits {
            max_records: 100,
            max_bytes: 1 << 20,
            max_wait: Duration::from_millis(100),
        };
        assert!(KinesisSource::new(&json!({"region": "r"}), limits).is_err());
        assert!(
            KinesisSource::new(
                &json!({"stream_name": "s", "region": "r", "batch_size": "x"}),
                limits
            )
            .is_err()
        );
    }
}
