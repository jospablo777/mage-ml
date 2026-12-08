//! Partition assignment: claims on assignment and revocation with a deadline.

use super::*;

/// Starts each listed partition at the position `kept` has for it; one it has none for
/// starts as it would without (the group's committed offset, or `offset`).
pub(crate) fn claim_starts(
    kept: &dyn StartPositions,
    list: &mut TopicPartitionList,
) -> Result<(), ConnectorError> {
    let partitions: Vec<(String, i32)> = list
        .elements()
        .iter()
        .map(|e| (e.topic().to_string(), e.partition()))
        .collect();
    if partitions.is_empty() {
        return Ok(());
    }
    let names: Vec<String> = partitions
        .iter()
        .map(|(topic, partition)| partition_name(topic, *partition))
        .collect();
    let found = kept.claim(&names)?;
    if found.len() != names.len() {
        return Err(ConnectorError::fatal(
            "Kafka: the kept positions do not match the partitions claimed",
        ));
    }
    for ((topic, partition), next) in partitions.iter().zip(found) {
        if let Some(next) = next {
            list.set_partition_offset(topic, *partition, Offset::Offset(next))
                .map_err(connector_error)?;
        }
    }
    Ok(())
}

pub(crate) struct RebalanceContext {
    pub(crate) table: Arc<Mutex<Table>>,
    pub(crate) polled: mpsc::Sender<Polled>,
    pub(crate) stopped: Arc<AtomicBool>,
    /// Exactly-once into a database: where assigned partitions start.
    pub(crate) starts: Option<Arc<dyn StartPositions>>,
    /// OAUTHBEARER settings: the context answers librdkafka's token refreshes.
    pub(crate) oauth: Option<Arc<crate::oauth::OAuth>>,
}

impl ClientContext for RebalanceContext {
    const ENABLE_REFRESH_OAUTH_TOKEN: bool = true;

    fn generate_oauth_token(
        &self,
        _config: Option<&str>,
    ) -> Result<rdkafka::client::OAuthToken, Box<dyn std::error::Error>> {
        crate::oauth::refresh(self.oauth.as_deref())
    }
}

impl RebalanceContext {
    /// Whether a callback may wait: only on the poll thread while the source runs. librdkafka
    /// also calls the callbacks when the consumer closes, on whatever thread drops it, which
    /// can be one of the runtime's.
    fn may_wait(&self) -> bool {
        !self.stopped.load(Ordering::Relaxed) && tokio::runtime::Handle::try_current().is_err()
    }

    /// Hands an item to the stream; false when the stream no longer reads.
    fn send(&self, item: Polled) -> bool {
        if self.may_wait() {
            self.polled.blocking_send(item).is_ok()
        } else {
            self.polled.try_send(item).is_ok()
        }
    }
}

impl ConsumerContext for RebalanceContext {
    /// As rdkafka's own, besides one step: with kept positions (exactly-once into a
    /// database), each assigned partition is claimed and starts where the database says,
    /// before librdkafka starts fetching it. A claim that fails assigns nothing and stops the
    /// stream: reading from the group's offsets would write those messages again.
    fn rebalance(
        &self,
        consumer: &BaseConsumer<Self>,
        err: rdkafka::types::RDKafkaRespErr,
        tpl: &mut TopicPartitionList,
    ) {
        use rdkafka::types::RDKafkaRespErr;

        let assign = err == RDKafkaRespErr::RD_KAFKA_RESP_ERR__ASSIGN_PARTITIONS;
        let rebalance = match err {
            RDKafkaRespErr::RD_KAFKA_RESP_ERR__ASSIGN_PARTITIONS => Rebalance::Assign(tpl),
            RDKafkaRespErr::RD_KAFKA_RESP_ERR__REVOKE_PARTITIONS => Rebalance::Revoke(tpl),
            _ => Rebalance::Error(KafkaError::Rebalance(err.into())),
        };
        self.pre_rebalance(consumer, &rebalance);
        if assign
            && let Some(kept) = &self.starts
            && let Err(error) = claim_starts(kept.as_ref(), tpl)
        {
            let _ = self.send(Polled::Fatal(format!(
                "the stream's kept positions could not be read, so its partitions were not \
                 started: {}",
                error.message
            )));
            return;
        }
        let cooperative = matches!(
            consumer.rebalance_protocol(),
            RebalanceProtocol::Cooperative
        );
        let native = consumer.client().native_ptr();
        // SAFETY: as rdkafka's default rebalance: the client and the list outlive the calls.
        unsafe {
            match (assign, cooperative) {
                (true, true) => {
                    rdkafka::bindings::rd_kafka_incremental_assign(native, tpl.ptr());
                }
                (true, false) => {
                    rdkafka::bindings::rd_kafka_assign(native, tpl.ptr());
                }
                (false, true) => {
                    rdkafka::bindings::rd_kafka_incremental_unassign(native, tpl.ptr());
                }
                (false, false) => {
                    rdkafka::bindings::rd_kafka_assign(native, std::ptr::null());
                }
            }
        }
        let rebalance = if assign {
            Rebalance::Assign(tpl)
        } else if err == RDKafkaRespErr::RD_KAFKA_RESP_ERR__REVOKE_PARTITIONS {
            Rebalance::Revoke(tpl)
        } else {
            Rebalance::Error(KafkaError::Rebalance(err.into()))
        };
        self.post_rebalance(consumer, &rebalance);
    }

    /// Runs on the poll thread before partitions go. The partitions keep their epochs while
    /// the stream finishes their batches in flight and commits them (I-34), so the next owner
    /// starts after them; after `REVOKE_WITHIN` they go anyway, and what was not done is read
    /// again by the next owner.
    fn pre_rebalance(&self, consumer: &BaseConsumer<Self>, rebalance: &Rebalance<'_>) {
        let Rebalance::Revoke(list) = rebalance else {
            return;
        };
        // A lost assignment (the group moved on without this member, as after a broker
        // restart) is someone else's already: nothing to finish or commit for it.
        let lost = consumer.assignment_lost();
        let (done_tx, done_rx) = std::sync::mpsc::channel();
        let mut waiting = BTreeSet::new();
        let mut revoked = Vec::new();
        {
            let mut table = self
                .table
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            for element in list.elements() {
                let id = table.id(element.topic(), element.partition());
                if let Some(epoch) = table.epochs.get(&id).copied() {
                    table.waiters.insert(id, done_tx.clone());
                    waiting.insert(id);
                    revoked.push((id, epoch));
                }
            }
        }
        for (id, epoch) in &revoked {
            let event = SourceEvent::Revoking {
                partition: PartitionId(*id),
                epoch: *epoch,
                within: if lost { Duration::ZERO } else { REVOKE_WITHIN },
            };
            // The stream has stopped reading: nothing to wait for.
            if !self.send(Polled::Event(event)) {
                waiting.clear();
            }
        }
        if lost || !self.may_wait() {
            waiting.clear();
        }
        let deadline = Instant::now() + REVOKE_WITHIN;
        while !waiting.is_empty() {
            let left = deadline.saturating_duration_since(Instant::now());
            match done_rx.recv_timeout(left) {
                Ok(id) => {
                    waiting.remove(&id);
                }
                Err(_) => break,
            }
        }
        // The stream's commits are asynchronous: the last ones go out before the partitions
        // do, so their next owner does not read them again.
        let list = {
            let table = self
                .table
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            table.committed_list(revoked.iter().map(|(id, _)| *id))
        };
        if !lost && list.count() > 0 {
            let _ = commit_within(consumer, &list, COMMIT_WITHIN);
        }
        let mut table = self
            .table
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        for (id, _) in revoked {
            table.waiters.remove(&id);
            table.epochs.remove(&id);
            table.lag.remove(&id);
            table.committed.remove(&id);
            table.confirmed.remove(&id);
            table.read_next.remove(&id);
        }
    }

    fn post_rebalance(&self, _consumer: &BaseConsumer<Self>, rebalance: &Rebalance<'_>) {
        if let Rebalance::Assign(list) = rebalance {
            let mut assigned = Vec::new();
            {
                let mut table = self
                    .table
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner);
                for element in list.elements() {
                    let id = table.id(element.topic(), element.partition());
                    assigned.push((id, table.assign(id)));
                }
            }
            for (id, epoch) in assigned {
                let _ = self.send(Polled::Event(SourceEvent::Assigned {
                    partition: PartitionId(id),
                    epoch,
                }));
            }
        }
    }
}

pub(crate) type KafkaConsumer = BaseConsumer<RebalanceContext>;
