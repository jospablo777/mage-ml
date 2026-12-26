//! Kafka transactions for exactly-once runs: positions stored with the output.

use super::topic_id::id_name;
use super::*;

pub(crate) const TRANSACTION_TIMEOUT: Duration = Duration::from_secs(30);

impl KafkaSource {
    /// Names the stream's commits for a database that keeps the positions (exactly-once
    /// into PostgreSQL), and lets the source read on once they are committed.
    pub fn position_names(&self) -> Arc<dyn PositionNames> {
        Arc::new(KafkaPositions {
            table: self.table.clone(),
        })
    }
}

impl Table {
    /// Each commit's topic, partition and next offset to read, for a transaction: an error
    /// for a partition reassigned since the commit's batch was read.
    pub(crate) fn next_offsets(
        &self,
        commits: &[Commit],
    ) -> Result<Vec<(&str, i32, i64)>, ConnectorError> {
        commits
            .iter()
            .map(|commit| {
                let Position::Offset(last) = commit.position else {
                    return Err(ConnectorError::fatal("Kafka commits offsets"));
                };
                if self.epochs.get(&commit.partition.0) != Some(&commit.epoch) {
                    return Err(ConnectorError::fatal(format!(
                        "partition {} was reassigned before its transaction committed",
                        commit.partition.0
                    )));
                }
                let (topic, partition) = self
                    .names
                    .get(commit.partition.0 as usize)
                    .ok_or_else(|| ConnectorError::fatal("Kafka: a partition without a name"))?;
                Ok((topic.as_str(), *partition, last + 1))
            })
            .collect()
    }
}

pub(crate) struct KafkaPositions {
    table: Arc<Mutex<Table>>,
}

impl PositionNames for KafkaPositions {
    fn named(&self, commits: &[Commit]) -> Result<Vec<(String, i64)>, ConnectorError> {
        let table = self
            .table
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let mut named = Vec::with_capacity(commits.len() * 2);
        for (topic, partition, next) in table.next_offsets(commits)? {
            let name = partition_name(topic, partition);
            if let Some(id) = table.topic_ids.get(topic) {
                named.push((id_name(&name), *id));
            }
            named.push((name, next));
        }
        Ok(named)
    }

    fn committed(&self, named: &[(String, i64)]) {
        let mut table = self
            .table
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        for (name, next) in named {
            if let Some((topic, partition)) = name.rsplit_once('/')
                && let Ok(partition) = partition.parse::<i32>()
            {
                table.confirm(topic, partition, *next);
            }
        }
    }
}

/// The brokers settings reach, sorted: two connectors on one cluster have the same.
pub fn cluster(config: &Value) -> Result<String, ConnectorError> {
    let client = client_config(config)?;
    let mut servers: Vec<String> = client
        .get("bootstrap.servers")
        .unwrap_or_default()
        .split(',')
        .map(|s| s.trim().to_lowercase())
        .filter(|s| !s.is_empty())
        .collect();
    servers.sort();
    Ok(servers.join(","))
}

/// One stream's open Kafka transaction ([`KafkaSource::transaction`]).
pub struct KafkaTransaction {
    pub(crate) producer: Arc<FutureProducer<SinkContext>>,
    pub(crate) consumer: Arc<KafkaConsumer>,
    pub(crate) table: Arc<Mutex<Table>>,
}

impl KafkaTransaction {
    /// A sink that writes to `config`'s topic inside the transaction.
    pub fn sink(&self, config: &Value) -> Result<KafkaSink, ConnectorError> {
        let topic = text(config, "topic")
            .ok_or_else(|| ConnectorError::fatal("Kafka sink settings need topic."))?;
        Ok(KafkaSink {
            producer: self.producer.clone(),
            topic,
            timeout: Duration::from_secs(30),
            stop: Arc::new(AtomicBool::new(false)),
            writing: Writing::from_config(config)?,
        })
    }

    /// The offsets to commit: the next offset to read after each position.
    fn offsets(&self, commits: &[Commit]) -> Result<TopicPartitionList, ConnectorError> {
        let table = self
            .table
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let mut list = TopicPartitionList::new();
        for (topic, partition, next) in table.next_offsets(commits)? {
            list.add_partition_offset(topic, partition, Offset::Offset(next))
                .map_err(connector_error)?;
        }
        Ok(list)
    }
}

impl Transaction for KafkaTransaction {
    fn commit<'a>(&'a self, commits: &'a [Commit]) -> BoxFuture<'a, Result<(), ConnectorError>> {
        Box::pin(async move {
            let list = self.offsets(commits)?;
            let committed = list.clone();
            let (producer, consumer) = (self.producer.clone(), self.consumer.clone());
            let result = tokio::task::spawn_blocking(move || {
                // The group's generation fences an instance that lost these partitions.
                let group = consumer.group_metadata().ok_or_else(|| {
                    ConnectorError::fatal("Kafka: the source's consumer has no group metadata")
                })?;
                producer
                    .send_offsets_to_transaction(&list, &group, TRANSACTION_TIMEOUT)
                    .map_err(connector_error)?;
                producer
                    .commit_transaction(TRANSACTION_TIMEOUT)
                    .map_err(connector_error)?;
                producer.begin_transaction().map_err(connector_error)
            })
            .await
            .map_err(|e| ConnectorError::fatal(format!("Kafka: {e}")))?;
            if result.is_ok() {
                // The broker has the offsets: the source reads on past them, as after its
                // own confirmed commits. Not `committed`, which the source would commit
                // again outside the transaction.
                let mut table = self
                    .table
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner);
                for entry in committed.elements() {
                    if let Offset::Offset(next) = entry.offset() {
                        table.confirm(entry.topic(), entry.partition(), next);
                    }
                }
            }
            result
        })
    }

    fn abort(&self) -> BoxFuture<'_, ()> {
        Box::pin(async move {
            let producer = self.producer.clone();
            let _ = tokio::task::spawn_blocking(move || {
                if producer.abort_transaction(TRANSACTION_TIMEOUT).is_ok() {
                    let _ = producer.begin_transaction();
                }
            })
            .await;
        })
    }
}
