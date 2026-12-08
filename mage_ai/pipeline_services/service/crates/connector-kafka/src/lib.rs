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
mod transaction;

use brokers::{add_brokers, broker_answers, watch_brokers};
use committer::{Committer, commit_within};
pub use logs::*;
use rebalance::{KafkaConsumer, RebalanceContext, claim_starts};
use settings::{MessageDecoder, client_config, connector_error, message_decoder, text};
pub use sink::*;
pub use source::*;
use start::{Bound, all_partitions, assign_from, bounds_of, committed_offsets, stop_at};
pub use transaction::*;

#[cfg(test)]
mod tests {
    use super::*;
    use crate::brokers::BrokerChecks;
    use crate::settings::REBOOTSTRAP_AFTER;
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

        claim_starts(&kept, &mut list).unwrap();

        assert_eq!(*kept.0.lock().unwrap(), vec!["orders/0", "orders/1"]);
        let offsets: Vec<Offset> = list
            .elements()
            .iter()
            .map(rdkafka::topic_partition_list::TopicPartitionListElem::offset)
            .collect();
        assert_eq!(offsets, vec![Offset::Invalid, Offset::Offset(42)]);

        assert!(claim_starts(&Short, &mut list).is_err());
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
