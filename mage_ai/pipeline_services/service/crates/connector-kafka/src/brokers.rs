//! Watching the brokers: a client whose brokers stop answering is told to bootstrap again.

use super::{
    Arc, AtomicBool, ClientContext, ConnectorError, Duration, Instant, Ordering, write_log,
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

/// Keeps a client able to reach the cluster. A one-broker cluster in a controlled shutdown
/// can answer metadata with no brokers, and librdkafka then drops the brokers it knew; its
/// own re-bootstrap needs a metadata request to time out, which a client with no broker
/// never sends. The producer held its messages until `message.timeout.ms` and the stream
/// stood still with them (I-217). Every `BROKER_CHECK_EVERY` this asks for the topic's
/// metadata, and after `BROKER_CHECKS_FAILED` failures in a row adds `bootstrap.servers`
/// again: librdkafka skips a broker it already knows by that address, so while the broker
/// is only down this changes nothing. The thread holds the client weakly and ends with it.
pub(crate) fn watch_brokers<T: Send + Sync + 'static>(
    side: &'static str,
    client: std::sync::Weak<T>,
    topic: String,
    servers: String,
    stop: Arc<AtomicBool>,
    answers: fn(&T, &str) -> bool,
    add: fn(&T, &std::ffi::CStr),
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
