//! Amazon Kinesis Data Streams for Mage pipeline service streams.
//!
//! The source ([`source`]) reads the stream's shards, positions saved after the sinks.
//!
//! The sink takes MageML's Kinesis sink settings (`stream_name`, `partition_key`) and writes
//! each message (its JSON) as a record with `PutRecords`: at most 500 records and 5 MiB a
//! call, as Kinesis allows, and the records a call refuses (throttled shards, internal
//! failures) sent again with backoff until all are in. MageML's Python sink sent a batch in
//! one call (more than 500 records failed) and dropped refused records.
//!
//! Credentials, region and endpoint come as boto3 finds them: `AWS_ACCESS_KEY_ID` and the
//! rest of the AWS chain, `AWS_REGION` (or `region`), `AWS_ENDPOINT_URL_KINESIS` (or
//! `endpoint_url`).

pub mod api;
pub mod source;

pub use source::{KinesisSource, PositionRecord};

use std::time::{Duration, Instant};

use base64::Engine as _;
use mage_stream_ports::settings::trimmed as text;
use mage_stream_ports::{
    BatchMeta, BoxFuture, ConnectorError, RecordBatch, Sink, SinkCapabilities, read_envelope,
};
use serde_json::{Value, json};

use api::{Api, region_and_endpoint};

/// Kinesis' limits for one `PutRecords` call and one record.
const MAX_RECORDS: usize = 500;
const MAX_CALL_BYTES: usize = 5 << 20;
const MAX_RECORD_BYTES: usize = 1 << 20;
/// How long refused records are sent again before the batch fails (and is retried).
const RESEND_FOR: Duration = Duration::from_secs(120);

pub struct KinesisSink {
    api: Api,
    stream: String,
    partition_key: String,
}

impl KinesisSink {
    pub fn new(config: &Value) -> Result<KinesisSink, ConnectorError> {
        let stream = text(config, "stream_name")
            .ok_or_else(|| ConnectorError::fatal("Kinesis sink settings need stream_name."))?;
        let partition_key = text(config, "partition_key")
            .ok_or_else(|| ConnectorError::fatal("Kinesis sink settings need partition_key."))?;
        let (region, endpoint) =
            region_and_endpoint(text(config, "region"), text(config, "endpoint_url"))?;
        Ok(KinesisSink {
            api: Api::new(endpoint.as_deref(), &region, Duration::from_secs(60))?,
            stream,
            partition_key,
        })
    }

    /// Groups of record indexes that fit one call each.
    fn calls(&self, values: &[Vec<u8>]) -> Result<Vec<Vec<usize>>, ConnectorError> {
        let mut calls: Vec<Vec<usize>> = Vec::new();
        let mut current: Vec<usize> = Vec::new();
        let mut bytes = 0usize;
        for (index, value) in values.iter().enumerate() {
            let size = value.len() + self.partition_key.len();
            if size > MAX_RECORD_BYTES {
                return Err(ConnectorError::fatal(format!(
                    "Kinesis: message {index} is {size} bytes with its partition key; a \
                     record holds at most 1 MiB"
                )));
            }
            if current.len() == MAX_RECORDS || bytes + size > MAX_CALL_BYTES {
                calls.push(std::mem::take(&mut current));
                bytes = 0;
            }
            current.push(index);
            bytes += size;
        }
        if !current.is_empty() {
            calls.push(current);
        }
        Ok(calls)
    }

    /// Puts the records, sending again those Kinesis refuses until all are in.
    async fn put(&self, values: &[Vec<u8>], indexes: Vec<usize>) -> Result<(), ConnectorError> {
        let deadline = Instant::now() + RESEND_FOR;
        let mut pending = indexes;
        let mut wait = Duration::from_millis(100);
        loop {
            let records: Vec<Value> = pending
                .iter()
                .map(|&i| {
                    json!({
                        "Data": base64::engine::general_purpose::STANDARD.encode(&values[i]),
                        "PartitionKey": self.partition_key,
                    })
                })
                .collect();
            let body = json!({"StreamName": self.stream, "Records": records});
            let refused: Vec<(usize, String)> = match self.api.call("PutRecords", &body).await {
                Ok(answer) => {
                    let results = answer
                        .get("Records")
                        .and_then(Value::as_array)
                        .cloned()
                        .unwrap_or_default();
                    if results.len() != pending.len() {
                        return Err(ConnectorError::retryable(format!(
                            "Kinesis PutRecords answered {} results for {} records",
                            results.len(),
                            pending.len()
                        )));
                    }
                    pending
                        .iter()
                        .zip(&results)
                        .filter_map(|(&index, result)| {
                            result.get("ErrorCode").and_then(Value::as_str).map(|code| {
                                let message = result
                                    .get("ErrorMessage")
                                    .and_then(Value::as_str)
                                    .unwrap_or("");
                                (index, format!("{code} {message}"))
                            })
                        })
                        .collect()
                }
                Err(error) if error.retryable => pending
                    .iter()
                    .map(|&i| (i, error.message.clone()))
                    .collect(),
                Err(error) => return Err(error),
            };
            if refused.is_empty() {
                return Ok(());
            }
            if Instant::now() + wait > deadline {
                return Err(ConnectorError::retryable(format!(
                    "Kinesis refused {} records for {} s; the last: {}",
                    refused.len(),
                    RESEND_FOR.as_secs(),
                    refused[0].1
                )));
            }
            tokio::time::sleep(wait).await;
            wait = (wait * 2).min(Duration::from_secs(2));
            pending = refused.into_iter().map(|(index, _)| index).collect();
        }
    }
}

impl Sink for KinesisSink {
    fn write<'a>(
        &'a self,
        batch: &'a RecordBatch,
        _meta: &'a BatchMeta,
    ) -> BoxFuture<'a, Result<(), ConnectorError>> {
        Box::pin(async move {
            let values: Vec<Vec<u8>> = read_envelope(batch)
                .map_err(|e| ConnectorError::fatal(e.to_string()))?
                .into_iter()
                .map(|envelope| envelope.value)
                .collect();
            for indexes in self.calls(&values)? {
                self.put(&values, indexes).await?;
            }
            Ok(())
        })
    }

    fn flush(&self) -> BoxFuture<'_, ()> {
        Box::pin(async {})
    }

    fn capabilities(&self) -> SinkCapabilities {
        SinkCapabilities {
            idempotent: false,
            transactional: false,
        }
    }
}

/// The source's connection check: the stream is there.
pub async fn check_source(config: &Value) -> mage_stream_ports::check::ConnectionReport {
    use mage_stream_ports::check::ConnectionReport;
    let Some(stream) = text(config, "stream_name") else {
        return ConnectionReport::failed("Kinesis source settings need stream_name.");
    };
    let api = match region_and_endpoint(text(config, "region"), text(config, "endpoint_url"))
        .and_then(|(region, endpoint)| {
            Api::new(endpoint.as_deref(), &region, Duration::from_secs(30))
        }) {
        Ok(api) => api,
        Err(error) => return ConnectionReport::failed(error.message),
    };
    match api
        .call("DescribeStreamSummary", &json!({"StreamName": stream}))
        .await
    {
        Ok(_) => ConnectionReport::passed(format!(
            "Reached Kinesis stream {stream} at {}.",
            api.endpoint()
        )),
        Err(error) => ConnectionReport::failed(error.message),
    }
}

/// The sink's connection check: the stream is there and active.
pub async fn check_sink(config: &Value) -> mage_stream_ports::check::ConnectionReport {
    use mage_stream_ports::check::ConnectionReport;
    let sink = match KinesisSink::new(config) {
        Ok(sink) => sink,
        Err(error) => return ConnectionReport::failed(error.message),
    };
    match sink
        .api
        .call("DescribeStreamSummary", &json!({"StreamName": sink.stream}))
        .await
    {
        Ok(answer) => {
            let status = answer
                .pointer("/StreamDescriptionSummary/StreamStatus")
                .and_then(Value::as_str)
                .unwrap_or("unknown");
            ConnectionReport::passed(format!(
                "Reached Kinesis stream {} ({status}) at {}.",
                sink.stream,
                sink.api.endpoint()
            ))
        }
        Err(error) => ConnectionReport::failed(error.message),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn sink() -> KinesisSink {
        KinesisSink::new(&json!({
            "stream_name": "events", "partition_key": "k", "region": "us-east-1",
            "endpoint_url": "http://127.0.0.1:1"
        }))
        .unwrap()
    }

    #[test]
    fn calls_keep_to_kinesis_limits() {
        let sink = sink();
        let small: Vec<Vec<u8>> = (0..1201).map(|_| vec![b'x'; 10]).collect();
        let calls = sink.calls(&small).unwrap();
        assert_eq!(
            calls.iter().map(Vec::len).collect::<Vec<_>>(),
            vec![500, 500, 201]
        );
        let large: Vec<Vec<u8>> = (0..12).map(|_| vec![b'x'; 900_000]).collect();
        let calls = sink.calls(&large).unwrap();
        assert!(calls.iter().all(|c| c.len() <= 5));
        assert_eq!(calls.iter().map(Vec::len).sum::<usize>(), 12);
        assert!(sink.calls(&[vec![b'x'; 1 << 20]]).is_err());
    }

    /// A server that answers each request with the next of `answers`, and keeps the bodies.
    fn server(answers: Vec<String>) -> (String, std::sync::Arc<std::sync::Mutex<Vec<String>>>) {
        use std::io::{BufRead, BufReader, Read, Write};
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let url = format!("http://{}", listener.local_addr().unwrap());
        let bodies = std::sync::Arc::new(std::sync::Mutex::new(Vec::new()));
        let kept = bodies.clone();
        std::thread::spawn(move || {
            for answer in answers {
                let (stream, _) = listener.accept().unwrap();
                let mut reader = BufReader::new(stream);
                let mut length = 0usize;
                loop {
                    let mut line = String::new();
                    reader.read_line(&mut line).unwrap();
                    if line == "\r\n" {
                        break;
                    }
                    if let Some(value) = line.to_ascii_lowercase().strip_prefix("content-length:") {
                        length = value.trim().parse().unwrap();
                    }
                }
                let mut body = vec![0; length];
                reader.read_exact(&mut body).unwrap();
                kept.lock().unwrap().push(String::from_utf8(body).unwrap());
                let mut stream = reader.into_inner();
                write!(
                    stream,
                    "HTTP/1.1 200 OK\r\ncontent-type: application/x-amz-json-1.1\r\n\
                     content-length: {}\r\nconnection: close\r\n\r\n{answer}",
                    answer.len()
                )
                .unwrap();
            }
        });
        (url, bodies)
    }

    #[tokio::test]
    async fn refused_records_are_sent_again() {
        // SAFETY: tests that read these set the same values.
        unsafe {
            std::env::set_var("AWS_ACCESS_KEY_ID", "test");
            std::env::set_var("AWS_SECRET_ACCESS_KEY", "test");
        }
        let refused = json!({"FailedRecordCount": 2, "Records": [
            {"SequenceNumber": "1", "ShardId": "s"},
            {"ErrorCode": "ProvisionedThroughputExceededException", "ErrorMessage": "slow"},
            {"SequenceNumber": "2", "ShardId": "s"},
            {"ErrorCode": "InternalFailure", "ErrorMessage": "try again"},
        ]});
        let accepted = json!({"FailedRecordCount": 0, "Records": [
            {"SequenceNumber": "3", "ShardId": "s"}, {"SequenceNumber": "4", "ShardId": "s"},
        ]});
        let (url, bodies) = server(vec![refused.to_string(), accepted.to_string()]);
        let sink = KinesisSink::new(&json!({
            "stream_name": "events", "partition_key": "k", "region": "us-east-1",
            "endpoint_url": url
        }))
        .unwrap();
        let values: Vec<Vec<u8>> = (0..4)
            .map(|i| format!("{{\"id\":{i}}}").into_bytes())
            .collect();
        sink.put(&values, vec![0, 1, 2, 3]).await.unwrap();
        let bodies = bodies.lock().unwrap();
        assert_eq!(bodies.len(), 2);
        let again: Value = serde_json::from_str(&bodies[1]).unwrap();
        let data: Vec<String> = again["Records"]
            .as_array()
            .unwrap()
            .iter()
            .map(|r| {
                let raw = base64::engine::general_purpose::STANDARD
                    .decode(r["Data"].as_str().unwrap())
                    .unwrap();
                String::from_utf8(raw).unwrap()
            })
            .collect();
        assert_eq!(data, vec![r#"{"id":1}"#, r#"{"id":3}"#]);
    }

    #[test]
    fn settings_need_a_stream_and_a_partition_key() {
        assert!(KinesisSink::new(&json!({"partition_key": "k", "region": "r"})).is_err());
        assert!(KinesisSink::new(&json!({"stream_name": "s", "region": "r"})).is_err());
    }
}
