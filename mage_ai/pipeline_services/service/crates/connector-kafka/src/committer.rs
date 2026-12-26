//! Offset commits for confirmed batches, retried until they hold or the partition goes.

use super::*;

/// Asynchronous commits whose answers come back. librdkafka posts the answer to a manual
/// asynchronous commit only to a commit callback set in its configuration, which rdkafka's
/// event API leaves unset, so the answers went nowhere. The commits go through a queue of
/// their own, which the poll thread drains into the table's confirmed offsets.
pub(crate) struct Committer {
    queue: *mut rdkafka::bindings::rd_kafka_queue_t,
    // Dropped after the queue is destroyed (Drop runs first).
    consumer: Arc<KafkaConsumer>,
}

// SAFETY: a librdkafka queue is thread safe: the stream's task commits through it, and
// the poll thread drains it, or the stream's task while that thread waits.
unsafe impl Send for Committer {}

// SAFETY: as for Send: librdkafka locks the queue itself, and the Rust side only reads the
// pointer.
unsafe impl Sync for Committer {}

impl Committer {
    pub(crate) fn new(consumer: Arc<KafkaConsumer>) -> Committer {
        // SAFETY: the client handle lives as long as `consumer`, which outlives the queue.
        let queue =
            unsafe { rdkafka::bindings::rd_kafka_queue_new(consumer.client().native_ptr()) };
        Committer { queue, consumer }
    }

    /// Hands the positions to librdkafka; the broker's answer comes to [`Committer::drain`].
    pub(crate) fn commit(&self, list: &TopicPartitionList) -> KafkaResult<()> {
        use rdkafka::bindings::rd_kafka_resp_err_t::RD_KAFKA_RESP_ERR_NO_ERROR as NO_ERROR;

        // SAFETY: librdkafka copies the list; the queue lives as long as self.
        let error = unsafe {
            rdkafka::bindings::rd_kafka_commit_queue(
                self.consumer.client().native_ptr(),
                list.ptr(),
                self.queue,
                None,
                std::ptr::null_mut(),
            )
        };
        match error {
            NO_ERROR => Ok(()),
            error => Err(KafkaError::ConsumerCommit(error.into())),
        }
    }

    /// Records the offsets the broker confirmed committing since the last call; returns
    /// whether one moved.
    pub(crate) fn drain(&self, table: &Mutex<Table>) -> bool {
        use rdkafka::bindings as rd;
        use rdkafka::bindings::rd_kafka_resp_err_t::RD_KAFKA_RESP_ERR_NO_ERROR as NO_ERROR;
        use std::ffi::CStr;

        let mut moved = false;
        // SAFETY: each event is ours until destroyed, and its list and topic names live as
        // long as the event.
        unsafe {
            loop {
                let event = rd::rd_kafka_queue_poll(self.queue, 0);
                if event.is_null() {
                    return moved;
                }
                let list = rd::rd_kafka_event_topic_partition_list(event);
                if rd::rd_kafka_event_error(event) == NO_ERROR && !list.is_null() {
                    let elements = std::slice::from_raw_parts(
                        (*list).elems,
                        usize::try_from((*list).cnt).unwrap_or(0),
                    );
                    let mut table = table
                        .lock()
                        .unwrap_or_else(std::sync::PoisonError::into_inner);
                    for element in elements {
                        if element.err == NO_ERROR && element.offset >= 0 {
                            let topic = CStr::from_ptr(element.topic).to_string_lossy();
                            moved |= table.confirm(&topic, element.partition, element.offset);
                        }
                    }
                }
                rd::rd_kafka_event_destroy(event);
            }
        }
    }
}

impl Drop for Committer {
    fn drop(&mut self) {
        // SAFETY: created by rd_kafka_queue_new and destroyed once, before the consumer; an
        // answer still to come holds its own reference to the queue.
        unsafe { rdkafka::bindings::rd_kafka_queue_destroy(self.queue) };
    }
}

/// Commits the positions and waits up to `within` for the coordinator's answer. librdkafka's
/// synchronous commit waits without end: in a revoke, a coordinator that did not answer
/// held the poll thread, and the stream with it (I-196).
pub(crate) fn commit_within(
    consumer: &KafkaConsumer,
    list: &TopicPartitionList,
    within: Duration,
) -> Result<(), String> {
    use rdkafka::bindings as rd;
    use rdkafka::bindings::rd_kafka_resp_err_t::RD_KAFKA_RESP_ERR_NO_ERROR as NO_ERROR;

    // SAFETY: the client handle lives as long as `consumer` and the list as long as the
    // call (librdkafka copies it). The queue is ours: the commit's reply holds its own
    // reference, so destroying the queue before an answer comes is safe.
    unsafe {
        let rk = consumer.client().native_ptr();
        let queue = rd::rd_kafka_queue_new(rk);
        let result =
            match rd::rd_kafka_commit_queue(rk, list.ptr(), queue, None, std::ptr::null_mut()) {
                NO_ERROR => {
                    let millis =
                        i32::try_from(within.as_millis().min(i32::MAX as u128)).unwrap_or(i32::MAX);
                    let event = rd::rd_kafka_queue_poll(queue, millis);
                    if event.is_null() {
                        Err(format!("no answer within {} seconds", within.as_secs()))
                    } else {
                        let error = rd::rd_kafka_event_error(event);
                        rd::rd_kafka_event_destroy(event);
                        if error == NO_ERROR {
                            Ok(())
                        } else {
                            Err(format!("{error:?}"))
                        }
                    }
                }
                error => Err(format!("{error:?}")),
            };
        rd::rd_kafka_queue_destroy(queue);
        result
    }
}
