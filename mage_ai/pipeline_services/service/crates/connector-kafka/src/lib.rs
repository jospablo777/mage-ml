//! Kafka source and sink for streams, through librdkafka (ADR-0021).
//!
//! Source: a consumer group member with auto commit and auto offset store off, cooperative
//! sticky assignment, and offsets committed only for positions the runner acknowledged
//! (ADR-0029). Each assignment of a (topic, partition) gets a new epoch; a commit of an older
//! epoch is refused. Messages are grouped per partition into batches by count, bytes and
//! wait time.
//!
//! Sink: an idempotent producer with `acks=all`; a batch is confirmed when every message's
//! delivery report is.
//!
//! Settings follow Mage's Kafka source and sink YAML: `bootstrap_server`, `topic` or
//! `topics`, `consumer_group`, `auto_offset_reset`, `security_protocol`, `sasl_config`
//! (`mechanism`, `username`, `password`), `ssl_config` (`cafile`, `certfile`, `keyfile`,
//! `password`, `check_hostname`), and `librdkafka` for any other client property.
//!
//! Modules: `settings` (client settings and security), `start` (start positions and bounds),
//! `brokers` (broker health), `rebalance` (assignment), `committer` (offset commits), `logs`
//! (librdkafka logs), `source`, `transaction` (exactly-once), `sink`.

pub mod avro;
pub mod check;
pub mod protobuf;

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use mage_stream_core::BatchId;
use mage_stream_ports::{
    AckKind, AssignmentEpoch, BatchMeta, BoxFuture, Commit, CommitOutcome, Confirmation,
    ConnectorError, Envelope, EnvelopeBuilder, Header, PartitionId, Position, PositionNames,
    RecordBatch, Sink, SinkCapabilities, Source, SourceCapabilities, SourceEvent, StartPositions,
    Transaction, read_envelope,
};
use rdkafka::client::ClientContext;
use rdkafka::config::ClientConfig;
use rdkafka::consumer::{BaseConsumer, Consumer, ConsumerContext, Rebalance, RebalanceProtocol};
use rdkafka::error::{KafkaError, KafkaResult, RDKafkaErrorCode};
use rdkafka::message::{Header as KafkaHeader, Headers, Message, OwnedHeaders};
use rdkafka::producer::{DeliveryFuture, FutureProducer, FutureRecord, Producer as _};
use rdkafka::{Offset, TopicPartitionList};
use serde_json::Value;
use tokio::sync::mpsc;

use oauth::OAuth;

pub use mage_stream_ports::BatchLimits;

mod brokers;
mod committer;
mod logs;
mod oauth;
mod rebalance;
mod settings;
pub mod singer_destination;
mod sink;
mod source;
mod start;
mod topic_id;
mod transaction;

use brokers::{Watched, add_brokers, broker_answers, connection_lost, watch_brokers};
use committer::{Committer, commit_within};
pub use logs::*;
use rebalance::{KafkaConsumer, RebalanceContext, claim};
use settings::{MessageDecoder, client_config, connector_error, message_decoder, text};
pub use sink::*;
pub use source::*;
use start::{
    Bound, all_partitions, assign_from, bounds_of, committed_offsets, stop_at, watch_partitions,
};
pub use transaction::*;

#[cfg(test)]
mod tests {
    use super::*;
    use crate::brokers::BrokerChecks;
    use crate::settings::{REBOOTSTRAP_AFTER, RECONNECT_WITHIN};
    use crate::start::{StopAt, coordinator_not_ready};

    #[test]
    fn reading_runs_ahead_of_the_broker_confirmed_offsets_of_assigned_partitions_only() {
        let mut table = Table::default();
        let id = table.id("orders", 0);
        table.assign(id);
        table.confirmed.insert(id, 100);
        table.read_next.insert(id, 900);
        assert_eq!(table.unconfirmed(id), 800);

        table.confirm("orders", 0, 600);
        assert_eq!(table.unconfirmed(id), 300);
        // An offset of a partition not assigned here is not recorded.
        table.confirm("other", 3, 5);
        assert!(
            !table
                .confirmed
                .contains_key(&table.ids[&("other".to_string(), 3)])
        );
        // An older answer does not move the confirmed offset back.
        table.confirm("orders", 0, 200);
        assert_eq!(table.unconfirmed(id), 300);
        table.confirm("orders", 0, 950);
        assert_eq!(table.unconfirmed(id), 0);
    }

    #[test]
    fn messages_read_but_not_done_count_as_lag() {
        let mut table = Table::default();
        let id = table.id("orders", 0);
        table.assign(id);
        // Nothing polled yet: all the broker holds after the position.
        assert_eq!(table.behind(id, 1000, 0), 1000);
        // All polled, 400 in batches, 100 of them confirmed.
        table.polled_next.insert(id, 1000);
        table.confirmed.insert(id, 100);
        table.read_next.insert(id, 400);
        assert_eq!(table.behind(id, 1000, 1000), 900);
        // All in batches, not all confirmed.
        table.read_next.insert(id, 1000);
        table.confirm("orders", 0, 700);
        assert_eq!(table.behind(id, 1000, 1000), 300);
        // All done; the end counts a transaction marker, which the position is past.
        table.confirm("orders", 0, 1000);
        assert_eq!(table.behind(id, 1001, 1001), 0);
    }

    /// No broker needed: librdkafka connects in the background.
    #[tokio::test]
    async fn a_partition_with_a_full_queue_is_not_fetched_until_half_is_taken() {
        let config = serde_json::json!({
            "bootstrap_server": "127.0.0.1:1",
            "topic": "orders",
            "consumer_group": "billing",
        });
        let limits = BatchLimits {
            max_records: 10,
            max_wait: Duration::from_millis(1),
            max_bytes: 1 << 20,
        };
        let budget = 100_000;
        let mut source = KafkaSource::new(&config, limits, budget).unwrap();
        let id = source.table.lock().unwrap().id("orders", 0);
        source.table.lock().unwrap().assign(id);
        let message = |offset| {
            Fetched::plain(rdkafka::message::OwnedMessage::new(
                Some(vec![b'x'; 1000]),
                None,
                "orders".into(),
                rdkafka::Timestamp::NotAvailable,
                0,
                offset,
                None,
            ))
        };
        let now = std::time::Instant::now();
        source.carry_chunk((0..50).map(message).collect());
        assert!(source.wait_for_room(now).is_none());
        source.carry_chunk((50..150).map(message).collect());
        // Every partition has messages: they wait in the channel, and nothing fetched ahead
        // is dropped.
        assert!(source.wait_for_room(now).is_some());
        assert!(source.overfull.is_empty());
        // Another partition's messages may be behind them.
        {
            let mut table = source.table.lock().unwrap();
            let other = table.id("orders", 1);
            table.assign(other);
            table.lag.insert(other, 0);
        }
        assert!(
            source.wait_for_room(now).is_some(),
            "it has none to wait for"
        );
        source.table.lock().unwrap().lag.insert(1, 7);
        assert!(source.wait_for_room(now).is_none());
        assert!(source.overfull.contains(&id));
        source.table.lock().unwrap().epochs.remove(&1);
        source.overfull.clear();
        // The poll thread has to poll for the group, however slow the blocks are.
        assert!(source.wait_for_room(now).is_some());
        assert!(source.wait_for_room(now + HOLD).is_none());
        assert!(source.overfull.contains(&id));

        let mut taken = 0;
        while source.overfull.contains(&id) {
            assert!(source.take_carry().unwrap().is_some());
            taken += 10;
            // The broker's answer, without which reading stops at eight batches.
            source.table.lock().unwrap().confirm("orders", 0, taken);
        }
        let left = source.carried[&id];
        assert!(left <= 50_000 && left > 30_000, "{left} bytes left");
        assert_eq!(
            source.carry[&id].len(),
            150 - usize::try_from(taken).unwrap()
        );
    }

    #[test]
    fn a_transaction_commits_the_next_offset_of_partitions_still_assigned() {
        let mut table = Table::default();
        let id = table.id("orders", 2);
        table.assign(id);
        let epoch = table.epochs[&id];
        let commit = |position, epoch| Commit {
            partition: PartitionId(id),
            epoch,
            position,
        };
        assert_eq!(
            table
                .next_offsets(&[commit(Position::Offset(41), epoch)])
                .unwrap(),
            vec![("orders", 2, 42)]
        );
        // Reassigned since the batch was read: the transaction must not commit it.
        let later = AssignmentEpoch(epoch.0 + 1);
        assert!(
            table
                .next_offsets(&[commit(Position::Offset(41), later)])
                .is_err()
        );
        assert!(
            table
                .next_offsets(&[commit(Position::Tag(41), epoch)])
                .is_err()
        );
    }

    #[test]
    fn a_coordinator_not_ready_yet_is_waited_for_and_other_errors_are_not() {
        for code in [
            RDKafkaErrorCode::NotCoordinator,
            RDKafkaErrorCode::CoordinatorLoadInProgress,
            RDKafkaErrorCode::CoordinatorNotAvailable,
        ] {
            assert!(coordinator_not_ready(&KafkaError::MetadataFetch(code)));
        }
        assert!(!coordinator_not_ready(&KafkaError::MetadataFetch(
            RDKafkaErrorCode::GroupAuthorizationFailed
        )));
        assert!(!coordinator_not_ready(&KafkaError::MetadataFetch(
            RDKafkaErrorCode::UnknownTopicOrPartition
        )));
    }

    #[test]
    fn stop_at_is_the_end_or_a_time() {
        use serde_json::json;
        assert_eq!(stop_at(&json!({})).unwrap(), None);
        assert_eq!(
            stop_at(&json!({"stop_at": "end"})).unwrap(),
            Some(StopAt::End)
        );
        assert_eq!(
            stop_at(&json!({"stop_at": 1_700_000_000_000_i64})).unwrap(),
            Some(StopAt::Time(1_700_000_000_000))
        );
        let error = stop_at(&json!({"stop_at": "tomorrow"})).unwrap_err();
        assert!(error.message.contains("stop_at is end"), "{error:?}");
        assert!(Bound { end: 5, next: 5 }.done());
        assert!(!Bound { end: 5, next: 4 }.done());
    }

    #[test]
    fn kept_positions_start_their_partitions_and_others_start_as_before() {
        struct Short;

        impl StartPositions for Short {
            fn claim(&self, _: &[String]) -> Result<Vec<Option<i64>>, ConnectorError> {
                Ok(vec![])
            }
        }

        struct Kept(std::sync::Mutex<Vec<String>>);
        impl StartPositions for Kept {
            fn claim(&self, partitions: &[String]) -> Result<Vec<Option<i64>>, ConnectorError> {
                self.0.lock().unwrap().extend_from_slice(partitions);
                Ok(partitions
                    .iter()
                    .map(|p| (p == "orders/1").then_some(42))
                    .collect())
            }
        }
        let kept = Kept(std::sync::Mutex::new(Vec::new()));
        let mut list = TopicPartitionList::new();
        list.add_partition("orders", 0);
        list.add_partition("orders", 1);

        crate::rebalance::claim_starts(&kept, &mut list, &BTreeMap::new()).unwrap();

        assert_eq!(
            *kept.0.lock().unwrap(),
            vec!["orders/0", "orders/1", "orders/0#topic", "orders/1#topic"]
        );
        let offsets: Vec<Offset> = list
            .elements()
            .iter()
            .map(rdkafka::topic_partition_list::TopicPartitionListElem::offset)
            .collect();
        assert_eq!(offsets, vec![Offset::Invalid, Offset::Offset(42)]);

        assert!(crate::rebalance::claim_starts(&Short, &mut list, &BTreeMap::new()).is_err());
    }

    #[test]
    fn the_positions_of_a_topic_created_again_are_left() {
        struct Kept(Option<i64>);
        impl StartPositions for Kept {
            fn claim(&self, names: &[String]) -> Result<Vec<Option<i64>>, ConnectorError> {
                Ok(names
                    .iter()
                    .map(|n| {
                        if n.ends_with("#topic") {
                            self.0
                        } else {
                            Some(1600)
                        }
                    })
                    .collect())
            }
        }
        let start = |kept: Option<i64>, now: Option<i64>| {
            let mut list = TopicPartitionList::new();
            list.add_partition("orders", 0);
            let ids = now
                .map(|id| ("orders".to_string(), id))
                .into_iter()
                .collect();
            crate::rebalance::claim_starts(&Kept(kept), &mut list, &ids).unwrap();
            list.elements()[0].offset()
        };
        assert_eq!(start(Some(7), Some(7)), Offset::Offset(1600));
        assert_eq!(start(Some(7), Some(8)), Offset::Invalid, "another topic");
        // Kept before MageML kept ids, or a broker without them: the position stands.
        assert_eq!(start(None, Some(8)), Offset::Offset(1600));
        assert_eq!(start(Some(7), None), Offset::Offset(1600));
    }

    #[test]
    fn a_message_read_twice_in_one_assignment_is_skipped() {
        let mut read = ReadPositions::default();
        let first = AssignmentEpoch(1);
        assert!(read.first_read(0, first, 10));
        assert!(read.first_read(0, first, 11));
        assert!(!read.first_read(0, first, 11), "the same offset again");
        assert!(!read.first_read(0, first, 9), "an earlier offset");
        // Gaps (compaction, transaction markers) are fine.
        assert!(read.first_read(0, first, 20));
        // Each partition has its own position.
        assert!(read.first_read(1, first, 5));
        // A new assignment reads from the committed offset again: at-least-once.
        assert!(read.first_read(0, AssignmentEpoch(2), 12));
        assert!(!read.first_read(0, AssignmentEpoch(2), 12));
    }

    #[test]
    fn include_metadata_wraps_values_as_mage_does() {
        let mut message = rdkafka::message::OwnedMessage::new(
            Some(br#"{"n": 1}"#.to_vec()),
            Some(b"k-1".to_vec()),
            "orders".into(),
            rdkafka::Timestamp::CreateTime(1_792_000_000_123),
            3,
            42,
            None,
        );
        let wrapped: Value =
            serde_json::from_slice(&with_metadata(&message, br#"{"n": 1}"#)).unwrap();
        assert_eq!(
            wrapped,
            serde_json::json!({"data": {"n": 1}, "metadata": {"key": "k-1", "partition": 3,
                "offset": 42, "time": 1_792_000_000_123_i64, "topic": "orders"}})
        );
        message = rdkafka::message::OwnedMessage::new(
            Some(b"plain text".to_vec()),
            None,
            "orders".into(),
            rdkafka::Timestamp::NotAvailable,
            0,
            1,
            None,
        );
        let wrapped: Value =
            serde_json::from_slice(&with_metadata(&message, b"plain text")).unwrap();
        assert_eq!(wrapped["data"], "plain text");
        assert_eq!(wrapped["metadata"]["key"], Value::Null);
    }

    #[test]
    fn the_bootstrap_servers_come_back_after_three_failed_checks_in_a_row() {
        let mut checks = BrokerChecks::default();
        assert!(!checks.checked(false));
        assert!(!checks.checked(false));
        assert!(!checks.checked(true), "an answer starts the count again");
        assert!(!checks.checked(false));
        assert!(!checks.checked(false));
        assert!(checks.checked(false));
        assert!(!checks.checked(false), "and again three checks later");
        assert!(!checks.checked(false));
        assert!(checks.checked(false));
    }

    #[test]
    fn a_client_without_brokers_bootstraps_again_within_30_seconds() {
        let client = client_config(&serde_json::json!({"bootstrap_server": "kafka:9092"})).unwrap();
        assert_eq!(
            client.get("metadata.recovery.rebootstrap.trigger.ms"),
            Some(REBOOTSTRAP_AFTER)
        );
        let tuned = client_config(&serde_json::json!({
            "bootstrap_server": "kafka:9092",
            "librdkafka": {"metadata.recovery.rebootstrap.trigger.ms": 60000},
        }))
        .unwrap();
        assert_eq!(
            tuned.get("metadata.recovery.rebootstrap.trigger.ms"),
            Some("60000")
        );
    }

    #[test]
    fn a_client_looks_for_its_broker_every_second_unless_the_settings_say_otherwise() {
        let longest_wait = |librdkafka: Value| {
            client_config(&serde_json::json!({
                "bootstrap_server": "kafka:9092",
                "librdkafka": librdkafka,
            }))
            .unwrap()
            .get("reconnect.backoff.max.ms")
            .map(str::to_string)
        };
        assert_eq!(
            longest_wait(serde_json::json!({})).as_deref(),
            Some(RECONNECT_WITHIN)
        );
        assert_eq!(
            longest_wait(serde_json::json!({"reconnect.backoff.max.ms": 5000})).as_deref(),
            Some("5000")
        );
        // The first wait alone, longer than ours: librdkafka's own longest wait stays.
        assert_eq!(
            longest_wait(serde_json::json!({"reconnect.backoff.ms": 2000})),
            None
        );
    }

    #[test]
    fn event_streams_credentials_become_brokers_and_sign_in() {
        let credentials = r#"{"api_key": "k3y", "kafka_brokers_sasl":
            ["broker-0.eventstreams.cloud.ibm.com:9093", "broker-1.eventstreams.cloud.ibm.com:9093"],
            "user": "token"}"#;
        let client = client_config(&serde_json::json!({
            "event_streams_credentials": credentials,
        }))
        .unwrap();
        assert_eq!(
            client.get("bootstrap.servers"),
            Some(
                "broker-0.eventstreams.cloud.ibm.com:9093,broker-1.eventstreams.cloud.ibm.com:9093"
            )
        );
        assert_eq!(client.get("sasl.username"), Some("token"));
        assert_eq!(client.get("sasl.password"), Some("k3y"));
        assert_eq!(client.get("sasl.mechanism"), Some("PLAIN"));
        assert!(client_config(&serde_json::json!({"event_streams_credentials": "{}"})).is_err());
    }

    #[test]
    fn event_hubs_connection_strings_become_the_kafka_endpoint() {
        let connection = "Endpoint=sb://shop.servicebus.windows.net/;SharedAccessKeyName=read;\
                          SharedAccessKey=abc=;EntityPath=orders";
        let client = client_config(&serde_json::json!({
            "event_hubs_connection_string": connection,
        }))
        .unwrap();
        assert_eq!(
            client.get("bootstrap.servers"),
            Some("shop.servicebus.windows.net:9093")
        );
        assert_eq!(client.get("sasl.username"), Some("$ConnectionString"));
        assert_eq!(client.get("sasl.password"), Some(connection));
        assert_eq!(client.get("security.protocol"), Some("SASL_SSL"));
        let error = client_config(&serde_json::json!({
            "event_hubs_connection_string": "SharedAccessKey=abc",
        }))
        .err()
        .unwrap();
        assert!(error.message.contains("Endpoint"), "{}", error.message);
    }
}
