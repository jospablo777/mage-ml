//! A topic's id (KIP-516), which a topic deleted and created again under its name does not
//! keep. A sink that keeps the stream's positions keeps it with them: the positions of the
//! deleted topic say nothing about the new one, and the stream skipped its first messages.

use std::ffi::CString;

use rdkafka::bindings as rd;

use super::{BaseConsumer, ConnectorError, Consumer, ConsumerContext, Duration};

/// How long the brokers have to answer.
const WITHIN: Duration = Duration::from_secs(10);

/// What a partition's name ends with where the sink keeps its topic's id.
const SUFFIX: &str = "#topic";

/// The name a sink keeps the topic id under, next to the partition's position.
pub(crate) fn id_name(partition_name: &str) -> String {
    format!("{partition_name}{SUFFIX}")
}

/// The id as the positive number a position is.
fn folded(most: i64, least: i64) -> Option<i64> {
    let folded = (most ^ least.rotate_left(1)) & i64::MAX;
    // Brokers without topic ids answer with zeros.
    (most != 0 || least != 0).then_some(folded.max(1))
}

/// Frees a librdkafka object when it goes out of scope.
struct Owned<T>(*mut T, unsafe extern "C" fn(*mut T));

impl<T> Drop for Owned<T> {
    fn drop(&mut self) {
        // SAFETY: made by librdkafka, freed once with its own function; null was refused.
        unsafe { (self.1)(self.0) }
    }
}

/// Each topic's id, in the order of `topics`; None for one the brokers have no id for
/// (before Kafka 2.8, or a service that speaks its protocol without ids).
pub(crate) fn topic_ids<C: ConsumerContext>(
    consumer: &BaseConsumer<C>,
    topics: &[String],
) -> Result<Vec<Option<i64>>, ConnectorError> {
    let failed = |what: &str| ConnectorError::retryable(format!("Kafka: topic ids: {what}"));
    let names: Vec<CString> = topics
        .iter()
        .map(|t| CString::new(t.as_str()).map_err(|e| failed(&e.to_string())))
        .collect::<Result<_, _>>()?;
    let mut pointers: Vec<_> = names.iter().map(|n| n.as_ptr()).collect();
    let millis = i32::try_from(WITHIN.as_millis()).unwrap_or(i32::MAX);
    // SAFETY: the client outlives the call. Every object made here is freed by its `Owned`,
    // the event after everything read from it.
    unsafe {
        let client = consumer.client().native_ptr();
        let queue = Owned(rd::rd_kafka_queue_new(client), rd::rd_kafka_queue_destroy);
        let collection = Owned(
            rd::rd_kafka_TopicCollection_of_topic_names(pointers.as_mut_ptr(), pointers.len()),
            rd::rd_kafka_TopicCollection_destroy,
        );
        let options = Owned(
            rd::rd_kafka_AdminOptions_new(
                client,
                rd::rd_kafka_admin_op_t::RD_KAFKA_ADMIN_OP_DESCRIBETOPICS,
            ),
            rd::rd_kafka_AdminOptions_destroy,
        );
        rd::rd_kafka_AdminOptions_set_request_timeout(options.0, millis, std::ptr::null_mut(), 0);
        rd::rd_kafka_DescribeTopics(client, collection.0, options.0, queue.0);
        let event = rd::rd_kafka_queue_poll(queue.0, millis + 1_000);
        if event.is_null() {
            return Err(failed("no broker answered"));
        }
        let event = Owned(event, rd::rd_kafka_event_destroy);
        let code = rd::rd_kafka_event_error(event.0);
        match code {
            rd::rd_kafka_resp_err_t::RD_KAFKA_RESP_ERR_NO_ERROR => {}
            // Such a broker has no ids to compare.
            rd::rd_kafka_resp_err_t::RD_KAFKA_RESP_ERR__UNSUPPORTED_FEATURE
            | rd::rd_kafka_resp_err_t::RD_KAFKA_RESP_ERR_UNSUPPORTED_VERSION => {
                return Ok(vec![None; topics.len()]);
            }
            code => {
                let text = std::ffi::CStr::from_ptr(rd::rd_kafka_err2str(code));
                return Err(failed(&text.to_string_lossy()));
            }
        }
        let result = rd::rd_kafka_event_DescribeTopics_result(event.0);
        if result.is_null() {
            return Err(failed("the answer is not a description of topics"));
        }
        let mut count = 0usize;
        let described = rd::rd_kafka_DescribeTopics_result_topics(result, &raw mut count);
        let mut ids = vec![None; topics.len()];
        for index in 0..count {
            let topic = *described.add(index);
            let error = rd::rd_kafka_TopicDescription_error(topic);
            if !error.is_null()
                && rd::rd_kafka_error_code(error)
                    != rd::rd_kafka_resp_err_t::RD_KAFKA_RESP_ERR_NO_ERROR
            {
                continue;
            }
            let id = rd::rd_kafka_TopicDescription_topic_id(topic);
            let name = std::ffi::CStr::from_ptr(rd::rd_kafka_TopicDescription_name(topic));
            if let Some(at) = names.iter().position(|n| n.as_c_str() == name)
                && !id.is_null()
            {
                ids[at] = folded(
                    rd::rd_kafka_Uuid_most_significant_bits(id),
                    rd::rd_kafka_Uuid_least_significant_bits(id),
                );
            }
        }
        Ok(ids)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn an_id_is_a_positive_number_and_no_id_is_none() {
        assert_eq!(folded(0, 0), None);
        let one = folded(-7_081_234, 99).unwrap();
        let other = folded(-7_081_234, 100).unwrap();
        assert!(one > 0 && other > 0);
        assert_ne!(one, other);
        assert_eq!(id_name("orders/3"), "orders/3#topic");
    }
}
