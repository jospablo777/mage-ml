//! librdkafka logs into the run log, from a queue drained off the poll thread.

use super::*;

/// Writes a line of librdkafka's log as the service log writes its lines. `level` is
/// syslog's, as librdkafka gives it.
pub(crate) fn write_librdkafka_log(side: &str, level: i32, facility: &str, message: &str) {
    let name = match level {
        0..=3 => "error",
        4 => "warn",
        5 | 6 => "info",
        _ => "debug",
    };
    write_log(name, side, &format!("librdkafka {facility}: {message}"));
}

/// Writes a line of the connector's own, as the service log writes its lines.
pub(crate) fn write_log(level: &str, side: &str, message: &str) {
    let time = chrono::DateTime::<chrono::Utc>::from(std::time::SystemTime::now())
        .to_rfc3339_opts(chrono::SecondsFormat::Millis, true);
    eprintln!("{time} {level:<5} Kafka {side}, {message}");
}

/// The sink's producer context: rdkafka serves the producer's log through it, and without
/// it librdkafka's warnings and errors went nowhere. With OAUTHBEARER settings it answers
/// librdkafka's token refreshes.
pub struct SinkContext {
    pub(crate) oauth: Option<Arc<crate::oauth::OAuth>>,
}

impl ClientContext for SinkContext {
    const ENABLE_REFRESH_OAUTH_TOKEN: bool = true;

    fn log(&self, level: rdkafka::config::RDKafkaLogLevel, facility: &str, message: &str) {
        write_librdkafka_log("sink", level as i32, facility, message);
    }

    fn generate_oauth_token(
        &self,
        _config: Option<&str>,
    ) -> Result<rdkafka::client::OAuthToken, Box<dyn std::error::Error>> {
        crate::oauth::refresh(self.oauth.as_deref())
    }
}

/// librdkafka's own log, for the service log. rdkafka sends it to the consumer's queue,
/// whose poll ignores it, so librdkafka's warnings and errors went nowhere: the consumer's
/// log goes to a queue of its own, which the poll thread drains.
pub(crate) struct LogQueue {
    client: *mut rdkafka::bindings::rd_kafka_t,
    queue: *mut rdkafka::bindings::rd_kafka_queue_t,
}

// SAFETY: a librdkafka queue is thread safe; only the poll thread uses this handle.
unsafe impl Send for LogQueue {}

impl LogQueue {
    pub(crate) fn new(consumer: &KafkaConsumer) -> LogQueue {
        // SAFETY: the client handle lives as long as `consumer`, which outlives the queue.
        unsafe {
            let client = consumer.client().native_ptr();
            let queue = rdkafka::bindings::rd_kafka_queue_new(client);
            rdkafka::bindings::rd_kafka_set_log_queue(client, queue);
            LogQueue { client, queue }
        }
    }

    /// Writes what librdkafka logged since the last call.
    pub(crate) fn drain(&self) {
        use std::ffi::CStr;
        use std::os::raw::{c_char, c_int};

        // SAFETY: each event comes from this queue and is destroyed once read; the strings
        // it hands out live as long as the event.
        unsafe {
            loop {
                let event = rdkafka::bindings::rd_kafka_queue_poll(self.queue, 0);
                if event.is_null() {
                    return;
                }
                let (mut facility, mut message): (*const c_char, *const c_char) =
                    (std::ptr::null(), std::ptr::null());
                let mut level: c_int = 0;
                if rdkafka::bindings::rd_kafka_event_log(
                    event,
                    &raw mut facility,
                    &raw mut message,
                    &raw mut level,
                ) == 0
                {
                    write_librdkafka_log(
                        "source",
                        level,
                        &CStr::from_ptr(facility).to_string_lossy(),
                        &CStr::from_ptr(message).to_string_lossy(),
                    );
                }
                rdkafka::bindings::rd_kafka_event_destroy(event);
            }
        }
    }
}

impl Drop for LogQueue {
    fn drop(&mut self) {
        // SAFETY: the poll thread drops this before its consumer; the log goes back to the
        // main queue before the queue made by rd_kafka_queue_new is destroyed, once.
        unsafe {
            rdkafka::bindings::rd_kafka_set_log_queue(self.client, std::ptr::null_mut());
            rdkafka::bindings::rd_kafka_queue_destroy(self.queue);
        }
    }
}
