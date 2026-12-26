//! Watching the brokers: a client whose brokers stop answering is told to bootstrap again.

use super::{
    Arc, AtomicBool, ClientContext, ConnectorError, Duration, Instant, KafkaError, Ordering,
    RDKafkaErrorCode, write_log,
};

/// How often a client's broker watch checks that a broker answers.
pub(crate) const BROKER_CHECK_EVERY: Duration = Duration::from_secs(10);

/// How long a check waits for the broker's answer.
pub(crate) const BROKER_CHECK_WITHIN: Duration = Duration::from_secs(3);

/// Failed checks in a row after which the watch connects to `bootstrap.servers` again.
pub(crate) const BROKER_CHECKS_FAILED: u32 = 3;

/// The broker checks that failed in a row.
#[derive(Default)]
pub(crate) struct BrokerChecks {
    failed: u32,
}

impl BrokerChecks {
    /// Records a check; true when it is time to connect to `bootstrap.servers` again.
    pub(crate) fn checked(&mut self, answered: bool) -> bool {
        if answered {
            self.failed = 0;
            return false;
        }
        self.failed += 1;
        if self.failed < BROKER_CHECKS_FAILED {
            return false;
        }
        self.failed = 0;
        true
    }
}

/// What the watch does with a client: the source's and the sink's are different types.
pub(crate) struct Watched<T> {
    /// Whether a broker answers a metadata request for the topic.
    pub(crate) answers: fn(&T, &str) -> bool,
    /// Connects to `bootstrap.servers` again.
    pub(crate) add: fn(&T, &std::ffi::CStr),
    /// Whether a connection was lost since the last call.
    pub(crate) lost: fn(&T) -> bool,
    /// Tells the stream that no broker answers.
    pub(crate) report: fn(&T),
}

/// Whether an error is one lost connection. librdkafka reports each one, also where nothing
/// is wrong: `localhost` is `::1` first, and a broker that listens on 127.0.0.1 alone refuses
/// it a moment before the next address connects. Every start of a stream then said that its
/// source had failed. librdkafka's own line in the log names the address.
pub(crate) fn connection_lost(error: &KafkaError) -> bool {
    matches!(
        error.rdkafka_error_code(),
        Some(RDKafkaErrorCode::BrokerTransportFailure | RDKafkaErrorCode::AllBrokersDown)
    )
}

/// Keeps a client able to reach the cluster. A one-broker cluster in a controlled shutdown
/// can answer metadata with no brokers, and librdkafka then drops the brokers it knew; its
/// own re-bootstrap needs a metadata request to time out, which a client with no broker
/// never sends. The producer held its messages until `message.timeout.ms` and the stream
/// stood still with them (I-217). Every `BROKER_CHECK_EVERY` this asks for the topic's
/// metadata, and after `BROKER_CHECKS_FAILED` failures in a row adds `bootstrap.servers`
/// again: librdkafka skips a broker it already knows by that address, so while the broker
/// is only down this changes nothing. After a lost connection it asks at once, and tells the
/// stream only when no broker answers. The thread holds the client weakly and ends with it.
pub(crate) fn watch_brokers<T: Send + Sync + 'static>(
    side: &'static str,
    client: std::sync::Weak<T>,
    topic: String,
    servers: String,
    stop: Arc<AtomicBool>,
    Watched {
        answers,
        add,
        lost,
        report,
    }: Watched<T>,
) -> Result<(), ConnectorError> {
    let Ok(servers) = std::ffi::CString::new(servers) else {
        return Ok(());
    };
    std::thread::Builder::new()
        .name(format!("kafka-{side}-brokers"))
        .spawn(move || {
            let mut checks = BrokerChecks::default();
            loop {
                let next = Instant::now() + BROKER_CHECK_EVERY;
                while Instant::now() < next {
                    if stop.load(Ordering::Relaxed) {
                        return;
                    }
                    std::thread::sleep(Duration::from_millis(250));
                    let Some(client) = client.upgrade() else {
                        return;
                    };
                    if lost(&client) && !answers(&client, &topic) {
                        report(&client);
                    }
                }
                let Some(client) = client.upgrade() else {
                    return;
                };
                if checks.checked(answers(&client, &topic)) {
                    write_log(
                        "warn",
                        side,
                        &format!(
                            "no broker answered for {} seconds; connecting to the bootstrap \
                             servers again",
                            (BROKER_CHECK_EVERY * BROKER_CHECKS_FAILED).as_secs()
                        ),
                    );
                    add(&client, &servers);
                }
            }
        })
        .map(|_| ())
        .map_err(|e| ConnectorError::fatal(format!("Kafka: {e}")))
}

/// Whether a broker answers a metadata request for the topic.
pub(crate) fn broker_answers<C: ClientContext>(
    client: &rdkafka::client::Client<C>,
    topic: &str,
) -> bool {
    client
        .fetch_metadata(Some(topic), BROKER_CHECK_WITHIN)
        .is_ok()
}

/// Adds the brokers of a `bootstrap.servers` list to the client.
pub(crate) fn add_brokers<C: ClientContext>(
    client: &rdkafka::client::Client<C>,
    servers: &std::ffi::CStr,
) {
    // SAFETY: the client handle is alive (borrowed), and librdkafka copies the list.
    unsafe {
        rdkafka::bindings::rd_kafka_brokers_add(client.native_ptr(), servers.as_ptr());
    }
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::AtomicU32;

    use super::*;

    /// A client that lost a connection: whether a broker answers still, and what the stream
    /// was told.
    struct Client {
        lost: AtomicBool,
        answers: bool,
        told: AtomicU32,
    }

    /// How often the stream hears of one lost connection.
    fn told(answers: bool) -> u32 {
        let client = Arc::new(Client {
            lost: AtomicBool::new(true),
            answers,
            told: AtomicU32::new(0),
        });
        let stop = Arc::new(AtomicBool::new(false));
        watch_brokers(
            "test",
            Arc::downgrade(&client),
            "orders".into(),
            "localhost:9092".into(),
            stop.clone(),
            Watched {
                answers: |client: &Client, _| client.answers,
                add: |_, _| {},
                lost: |client| client.lost.swap(false, Ordering::Relaxed),
                report: |client| {
                    client.told.fetch_add(1, Ordering::Relaxed);
                },
            },
        )
        .unwrap();
        let until = Instant::now() + Duration::from_secs(5);
        while client.lost.load(Ordering::Relaxed) && Instant::now() < until {
            std::thread::sleep(Duration::from_millis(20));
        }
        std::thread::sleep(Duration::from_millis(600));
        stop.store(true, Ordering::Relaxed);
        client.told.load(Ordering::Relaxed)
    }

    #[test]
    fn a_lost_connection_is_an_error_only_when_no_broker_answers() {
        assert_eq!(told(true), 0, "another address or broker answers");
        assert_eq!(told(false), 1);
        let lost = |code| connection_lost(&KafkaError::MessageConsumption(code));
        assert!(lost(RDKafkaErrorCode::BrokerTransportFailure));
        assert!(!lost(RDKafkaErrorCode::TopicAuthorizationFailed));
    }
}
