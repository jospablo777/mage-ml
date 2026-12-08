use std::fmt::Write as _;
use std::sync::{Arc, Mutex};

use mage_singer::PyValue;

use crate::singer_source::DynamoSource;
use crate::values::{number, value};

fn parse(text: &str) -> PyValue {
    PyValue::parse(text).unwrap()
}

#[test]
fn attribute_values_become_the_values_they_hold() {
    let item = parse(
        r#"{"M": {"s": {"S": "text"}, "n": {"N": "12.50"}, "i": {"N": "-007"},
            "big": {"N": "123456789012345678901234567890"}, "b": {"B": "AP9hYg=="},
            "t": {"BOOL": true}, "z": {"NULL": true}, "ss": {"SS": ["b", "a"]},
            "ns": {"NS": ["1", "2.5"]}, "bs": {"BS": ["eA=="]},
            "l": {"L": [{"S": "x"}, {"N": "3"}, {"M": {"k": {"S": "v"}}}]}}}"#,
    );
    assert_eq!(
        value(&item).unwrap().simplejson(),
        r#"{"s": "text", "n": 12.50, "i": -7, "big": 123456789012345678901234567890, "b": "AP9hYg==", "t": true, "z": null, "ss": ["b", "a"], "ns": [1, 2.5], "bs": ["eA=="], "l": ["x", 3, {"k": "v"}]}"#
    );
    assert!(
        value(&parse(r#"{"X": "?"}"#))
            .unwrap_err()
            .contains("unknown type X")
    );
    assert!(value(&parse(r#"{"S": "a", "N": "1"}"#)).is_err());
}

#[test]
fn numbers_keep_every_digit() {
    assert_eq!(number("0").unwrap(), PyValue::Int("0".into()));
    assert_eq!(number("-0").unwrap(), PyValue::Int("0".into()));
    assert_eq!(number("0042").unwrap(), PyValue::Int("42".into()));
    assert_eq!(number("1.5E+3").unwrap(), PyValue::Decimal("1.5E+3".into()));
    assert_eq!(number("-.5").unwrap(), PyValue::Decimal("-.5".into()));
    assert!(number("").is_err());
    assert!(number("1,5").is_err());
    assert!(number("nan").is_err());
}

/// A fake DynamoDB: one table of `items`, scanned `page` items at a time; the first Scan
/// from `fail_from` (an item index) answers 500. Records the scans' bodies.
struct Fake {
    url: String,
    scans: Arc<Mutex<Vec<String>>>,
}

fn fake(items: Vec<String>, page: usize, fail_from: Option<usize>) -> Fake {
    use std::io::{Read, Write};
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    let scans = Arc::new(Mutex::new(Vec::new()));
    let seen = scans.clone();
    std::thread::spawn(move || {
        let mut failed = false;
        for stream in listener.incoming() {
            let mut stream = stream.unwrap();
            let mut request = Vec::new();
            let mut buffer = vec![0u8; 65536];
            // Headers, then the body by its length.
            let (head, length) = loop {
                let n = stream.read(&mut buffer).unwrap();
                if n == 0 {
                    break (String::new(), 0);
                }
                request.extend_from_slice(&buffer[..n]);
                let text = String::from_utf8_lossy(&request).to_string();
                if let Some(end) = text.find("\r\n\r\n") {
                    let length = text[..end]
                        .lines()
                        .find_map(|l| {
                            l.to_lowercase()
                                .strip_prefix("content-length:")
                                .map(|v| v.trim().parse::<usize>().unwrap())
                        })
                        .unwrap_or(0);
                    break (text[..end].to_string(), length);
                }
            };
            let start = request
                .windows(4)
                .position(|w| w == b"\r\n\r\n")
                .map_or(request.len(), |p| p + 4);
            while request.len() < start + length {
                let n = stream.read(&mut buffer).unwrap();
                request.extend_from_slice(&buffer[..n]);
            }
            let body = String::from_utf8_lossy(&request[start..start + length]).to_string();
            let target = head
                .lines()
                .find_map(|l| {
                    l.to_lowercase()
                        .strip_prefix("x-amz-target:")
                        .map(|v| v.trim().to_string())
                })
                .unwrap_or_default();
            let (status, answer) = match target.as_str() {
                "dynamodb_20120810.listtables" => {
                    ("200 OK", r#"{"TableNames": ["orders"]}"#.to_string())
                }
                "dynamodb_20120810.describetable" => (
                    "200 OK",
                    r#"{"Table": {"KeySchema": [{"AttributeName": "id", "KeyType": "HASH"}],
                        "AttributeDefinitions": [{"AttributeName": "id", "AttributeType": "N"}]}}"#
                        .to_string(),
                ),
                "dynamodb_20120810.scan" => {
                    seen.lock().unwrap().push(body.clone());
                    let parsed = PyValue::parse(&body).unwrap();
                    let from = parsed
                        .get("ExclusiveStartKey")
                        .and_then(|k| k.get("id"))
                        .and_then(|k| k.get("N"))
                        .and_then(PyValue::as_str)
                        .map_or(0, |n| n.parse::<usize>().unwrap() + 1);
                    let limit = parsed
                        .get("Limit")
                        .and_then(PyValue::py_str)
                        .map_or(page, |l| l.parse::<usize>().unwrap().min(page));
                    if fail_from == Some(from) && !failed {
                        failed = true;
                        (
                            "500 Internal Server Error",
                            r#"{"__type": "InternalFailure", "message": "busy"}"#.to_string(),
                        )
                    } else {
                        let end = (from + limit).min(items.len());
                        let mut answer = format!(r#"{{"Items": [{}]"#, items[from..end].join(", "));
                        if end < items.len() {
                            let _ = write!(
                                answer,
                                r#", "LastEvaluatedKey": {{"id": {{"N": "{}"}}}}"#,
                                end - 1
                            );
                        }
                        answer.push('}');
                        ("200 OK", answer)
                    }
                }
                _ => (
                    "400 Bad Request",
                    r#"{"__type": "UnknownOperationException"}"#.to_string(),
                ),
            };
            let response = format!(
                "HTTP/1.1 {status}\r\ncontent-type: application/x-amz-json-1.0\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{answer}",
                answer.len()
            );
            stream.write_all(response.as_bytes()).unwrap();
        }
    });
    Fake { url, scans }
}

fn items(n: usize) -> Vec<String> {
    padded(n, 0)
}

/// Items with a text attribute `pad` bytes long on the even ones.
fn padded(n: usize, pad: usize) -> Vec<String> {
    let padding = "p".repeat(pad);
    (0..n)
        .map(|i| {
            if i % 2 == 0 {
                format!(r#"{{"id": {{"N": "{i}"}}, "name": {{"S": "item {i}{padding}"}}}}"#)
            } else {
                format!(r#"{{"id": {{"N": "{i}"}}, "price": {{"N": "{i}.5"}}, "tags": {{"SS": ["a"]}}}}"#)
            }
        })
        .collect()
}

fn source(url: &str, runtime: &tokio::runtime::Runtime, extra: &str) -> DynamoSource {
    let config = parse(&format!(
        r#"{{"aws_access_key_id": "k", "aws_secret_access_key": "s", "aws_region": "us-east-1",
            "aws_endpoint": "{url}"{extra}}}"#
    ));
    DynamoSource::connect(runtime.handle().clone(), &config)
        .unwrap()
        .with_retries(
            1,
            mage_singer::RetryPolicy {
                retries: 3,
                first_wait: std::time::Duration::ZERO,
                max_wait: std::time::Duration::ZERO,
            },
        )
}

fn runtime() -> tokio::runtime::Runtime {
    tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .unwrap()
}

#[test]
fn discovery_types_the_key_and_the_sampled_attributes() {
    let runtime = runtime();
    let fake = fake(items(10), 4, None);
    let source = source(&fake.url, &runtime, r#", "discover_sample_size": 6"#);
    let (catalog, skipped) = source.discover(None).unwrap();
    assert!(skipped.is_empty());
    let entry = &catalog.get("streams").unwrap().as_list().unwrap()[0];
    assert_eq!(
        entry.get("schema").unwrap().simplejson(),
        r#"{"properties": {"id": {"type": ["number"]}, "name": {"type": ["null", "string"]}, "price": {"type": ["null", "number"]}, "tags": {"type": ["null", "array"], "items": {"type": ["null", "string"]}}}, "type": "object"}"#
    );
    assert_eq!(
        entry.get("key_properties").unwrap().simplejson(),
        r#"["id"]"#
    );
    // Six items read: a page of four, then two.
    let scans = fake.scans.lock().unwrap().clone();
    assert_eq!(scans.len(), 2);
    assert!(scans[1].contains(r#""Limit": 2"#), "{}", scans[1]);
}

/// The catalog of the fake's table, every attribute selected.
fn selected_orders(source: &DynamoSource) -> PyValue {
    let (mut catalog, _) = source.discover(Some(&["orders".to_string()])).unwrap();
    if let Some(PyValue::List(streams)) = catalog.get("streams").cloned() {
        let selected: Vec<PyValue> = streams
            .into_iter()
            .map(|mut s| {
                if let Some(PyValue::List(metadata)) = s.get("metadata").cloned() {
                    let marked = metadata
                        .into_iter()
                        .map(|mut m| {
                            if let Some(mut inner) = m.get("metadata").cloned() {
                                inner.set("selected", PyValue::Bool(true));
                                m.set("metadata", inner);
                            }
                            m
                        })
                        .collect();
                    s.set("metadata", PyValue::List(marked));
                }
                s
            })
            .collect();
        catalog.set("streams", PyValue::List(selected));
    }
    catalog
}

#[test]
fn calls_tried_again_inside_a_read_are_logged() {
    let runtime = runtime();
    // Pages of three items; the page from item 3 answers 500 once, and the call is tried
    // again inside the read, where the sync's own retries do not see it.
    let fake = fake(items(9), 3, Some(3));
    let source = source(&fake.url, &runtime, r#", "discover_sample_size": 3"#).with_retries(
        3,
        mage_singer::RetryPolicy {
            retries: 0,
            first_wait: std::time::Duration::ZERO,
            max_wait: std::time::Duration::ZERO,
        },
    );
    let catalog = selected_orders(&source);
    let mut warnings = Vec::new();
    let mut log = |level: &str, message: &str, _: PyValue| {
        if level == "WARNING" {
            warnings.push(message.to_string());
        }
    };
    let counts = source
        .sync(&catalog, None, None, &mut Vec::new(), &mut log)
        .unwrap();
    assert_eq!(counts, vec![("orders".to_string(), 9)]);
    assert_eq!(warnings.len(), 1, "{warnings:?}");
    assert!(
        warnings[0].starts_with(
            "Reading stream orders: DynamoDB answered 1 call with a retryable error, tried again \
             after 0.1 s of waits in all; the last: Scan: "
        ),
        "{warnings:?}"
    );
    assert!(warnings[0].contains("busy"), "{warnings:?}");
    // Told once: the next sync starts with nothing to tell.
    assert!(source.take_retried().is_none());
}

#[test]
fn a_scan_cut_short_continues_after_its_last_row() {
    let runtime = runtime();
    // Pages of three items; the page from item 6 fails once.
    // Items big enough that the lines of the first pages are written before the failure.
    let fake = fake(padded(10, 400_000), 3, Some(6));
    // Discovery reads the first page only, so the failure falls in the sync.
    let source = source(&fake.url, &runtime, r#", "discover_sample_size": 3"#);
    let catalog = selected_orders(&source);
    fake.scans.lock().unwrap().clear();
    let mut out = Vec::new();
    let mut warnings = Vec::new();
    let mut log = |level: &str, message: &str, _: PyValue| {
        if level == "WARNING" {
            warnings.push(message.to_string());
        }
    };
    let counts = source
        .sync(&catalog, None, None, &mut out, &mut log)
        .unwrap();
    assert_eq!(counts, vec![("orders".to_string(), 10)]);
    let text = String::from_utf8(out).unwrap();
    let ids: Vec<String> = text
        .lines()
        .filter(|l| l.contains(r#""type": "RECORD""#))
        .map(|l| {
            PyValue::parse(l)
                .unwrap()
                .get("record")
                .unwrap()
                .get("id")
                .unwrap()
                .simplejson()
        })
        .collect();
    assert_eq!(ids, (0..10).map(|i| i.to_string()).collect::<Vec<_>>());
    assert_eq!(warnings.len(), 1, "{warnings:?}");
    assert!(text.contains(r#""price": 1.5"#), "{text}");
    assert!(text.contains(r#""tags": ["a"]"#), "{text}");
    // Every scan asks for the selected attributes only.
    let scans = fake.scans.lock().unwrap().clone();
    assert!(scans.iter().all(|s| s.contains("ProjectionExpression")));
    // The read continued from a page's key, never from the table's start again.
    assert_eq!(
        scans
            .iter()
            .filter(|s| !s.contains("ExclusiveStartKey"))
            .count(),
        1
    );
    assert!(scans.len() <= 6, "{}", scans.len());
}

/// A server that answers each call with `answer(target, body)`, one connection a call.
fn scripted(answer: impl Fn(&str, &PyValue) -> (&'static str, String) + Send + 'static) -> String {
    use std::io::{Read, Write};
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    std::thread::spawn(move || {
        for stream in listener.incoming() {
            let mut stream = stream.unwrap();
            let mut request = Vec::new();
            let mut buffer = vec![0u8; 65536];
            let (head, length) = loop {
                let n = stream.read(&mut buffer).unwrap();
                request.extend_from_slice(&buffer[..n]);
                let text = String::from_utf8_lossy(&request).to_string();
                if let Some(end) = text.find("\r\n\r\n") {
                    let length = text[..end]
                        .lines()
                        .find_map(|l| {
                            l.to_lowercase()
                                .strip_prefix("content-length:")
                                .map(|v| v.trim().parse::<usize>().unwrap())
                        })
                        .unwrap_or(0);
                    break (text[..end].to_string(), length);
                }
            };
            let start = request.windows(4).position(|w| w == b"\r\n\r\n").unwrap() + 4;
            while request.len() < start + length {
                let n = stream.read(&mut buffer).unwrap();
                request.extend_from_slice(&buffer[..n]);
            }
            let body = PyValue::parse(&String::from_utf8_lossy(&request[start..])).unwrap();
            let target = head
                .lines()
                .find_map(|l| {
                    l.to_lowercase()
                        .strip_prefix("x-amz-target:")
                        .map(|v| v.trim().to_string())
                })
                .unwrap_or_default();
            let (status, text) = answer(&target, &body);
            let response = format!(
                "HTTP/1.1 {status}\r\ncontent-type: application/x-amz-json-1.0\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{text}",
                text.len()
            );
            stream.write_all(response.as_bytes()).unwrap();
        }
    });
    url
}

const STREAMED_TABLE: &str = r#"{"Table": {"KeySchema": [{"AttributeName": "id", "KeyType": "HASH"}],
    "AttributeDefinitions": [{"AttributeName": "id", "AttributeType": "N"}],
    "StreamSpecification": {"StreamEnabled": true, "StreamViewType": "NEW_AND_OLD_IMAGES"},
    "LatestStreamArn": "arn:s"}}"#;

fn change(kind: &str, sequence: &str, image: &str) -> String {
    let images = match kind {
        "REMOVE" => format!(r#""OldImage": {image}"#),
        _ => format!(r#""NewImage": {image}"#),
    };
    format!(
        r#"{{"eventName": "{kind}", "dynamodb": {{"Keys": {{"id": {{"N": "1"}}}}, {images}, "SequenceNumber": "{sequence}", "ApproximateCreationDateTime": 1.0}}}}"#
    )
}

fn log_based_catalog() -> PyValue {
    parse(
        r#"{"streams": [{"tap_stream_id": "orders", "stream": "orders",
            "replication_method": "LOG_BASED", "key_properties": ["id"],
            "schema": {"properties": {"id": {"type": ["number"]},
                                      "v": {"type": ["null", "string"]}}},
            "metadata": [{"breadcrumb": [], "metadata": {"selected": true}},
                         {"breadcrumb": ["properties", "id"], "metadata": {"selected": true}},
                         {"breadcrumb": ["properties", "v"], "metadata": {"selected": true}}]}]}"#,
    )
}

fn lines(out: Vec<u8>) -> Vec<PyValue> {
    String::from_utf8(out)
        .unwrap()
        .lines()
        .map(|l| PyValue::parse(l).unwrap())
        .collect()
}

#[test]
fn a_parent_shard_then_its_child_and_an_expired_iterator_made_again() {
    // Shard p closed with two changes, its child c open with one; p's second page answers
    // that its iterator expired, once.
    let calls = Arc::new(Mutex::new(Vec::<String>::new()));
    let seen = calls.clone();
    let expired = Arc::new(Mutex::new(false));
    let url = scripted(move |target, body| {
        let text = |key: &str| {
            body.get(key)
                .and_then(PyValue::as_str)
                .unwrap_or("")
                .to_string()
        };
        seen.lock().unwrap().push(format!(
            "{target} {} {} {}",
            text("ShardId"),
            text("ShardIteratorType"),
            text("ShardIterator")
        ));
        match target {
            "dynamodb_20120810.describetable" => ("200 OK", STREAMED_TABLE.into()),
            "dynamodbstreams_20120810.describestream" => (
                "200 OK",
                // The child is listed first: the parent is read before it all the same.
                r#"{"StreamDescription": {"Shards": [
                    {"ShardId": "c", "ParentShardId": "p",
                     "SequenceNumberRange": {"StartingSequenceNumber": "3"}},
                    {"ShardId": "p", "SequenceNumberRange":
                        {"StartingSequenceNumber": "1", "EndingSequenceNumber": "2"}}]}}"#
                    .into(),
            ),
            "dynamodbstreams_20120810.getsharditerator" => {
                let iterator = match (text("ShardId").as_str(), text("SequenceNumber").as_str()) {
                    ("p", "") => "p-1",
                    ("p", "1") => "p-3",
                    ("c", _) => "c-1",
                    other => panic!("{other:?}"),
                };
                ("200 OK", format!(r#"{{"ShardIterator": "{iterator}"}}"#))
            }
            "dynamodbstreams_20120810.getrecords" => match text("ShardIterator").as_str() {
                "p-1" => (
                    "200 OK",
                    format!(
                        r#"{{"Records": [{}], "NextShardIterator": "p-2"}}"#,
                        change("INSERT", "1", r#"{"id": {"N": "1"}, "v": {"S": "a"}}"#)
                    ),
                ),
                "p-2" if !*expired.lock().unwrap() => {
                    *expired.lock().unwrap() = true;
                    (
                        "400 Bad Request",
                        r#"{"__type": "com.amazonaws.dynamodb.v20120810#ExpiredIteratorException", "message": "expired"}"#.into(),
                    )
                }
                "p-3" => (
                    "200 OK",
                    // The closed shard's last page: no next iterator.
                    format!(
                        r#"{{"Records": [{}]}}"#,
                        change("MODIFY", "2", r#"{"id": {"N": "1"}, "v": {"S": "b"}}"#)
                    ),
                ),
                "c-1" => (
                    "200 OK",
                    format!(
                        r#"{{"Records": [{}], "NextShardIterator": "c-2"}}"#,
                        change("REMOVE", "3", r#"{"id": {"N": "1"}, "v": {"S": "b"}}"#)
                    ),
                ),
                _ => (
                    "200 OK",
                    r#"{"Records": [], "NextShardIterator": "c-2"}"#.into(),
                ),
            },
            other => panic!("{other}"),
        }
    });
    let runtime = runtime();
    let source = source(&url, &runtime, "");
    let state = parse(
        r#"{"bookmarks": {"orders": {"initial_full_table_complete": true, "stream_arn": "arn:s"}}}"#,
    );
    let mut out = Vec::new();
    let mut log = |_: &str, _: &str, _: PyValue| {};
    let counts = source
        .sync(&log_based_catalog(), Some(&state), None, &mut out, &mut log)
        .unwrap();
    assert_eq!(counts, vec![("orders".to_string(), 3)]);
    let messages = lines(out);
    let records: Vec<String> = messages
        .iter()
        .filter(|m| m.get("type").and_then(PyValue::as_str) == Some("RECORD"))
        .map(|m| {
            let record = m.get("record").unwrap();
            format!(
                "{} {}",
                record.get("v").unwrap().simplejson(),
                !record.get("_mage_deleted_at").unwrap().is_null()
            )
        })
        .collect();
    assert_eq!(records, ["\"a\" false", "\"b\" false", "\"b\" true"]);
    let last = messages
        .iter()
        .rev()
        .find(|m| m.get("type").and_then(PyValue::as_str) == Some("STATE"))
        .unwrap();
    let bookmark = last
        .get("value")
        .unwrap()
        .get("bookmarks")
        .unwrap()
        .get("orders")
        .unwrap();
    // The parent read to its end is finished; the open child goes on from its last change.
    assert_eq!(
        bookmark.get("finished_shards").unwrap().simplejson(),
        r#"["p"]"#
    );
    assert_eq!(
        bookmark.get("shard_seq_numbers").unwrap().simplejson(),
        r#"{"c": "3"}"#
    );
    // The expired iterator was made again from the last change read.
    let calls = calls.lock().unwrap();
    assert!(
        calls
            .iter()
            .any(|c| c.contains("getsharditerator p AFTER_SEQUENCE_NUMBER"))
    );
}

#[test]
fn changes_older_than_the_stream_keeps_are_refused_by_name() {
    let url = scripted(|target, _| {
        match target {
        "dynamodb_20120810.describetable" => ("200 OK", STREAMED_TABLE.into()),
        "dynamodbstreams_20120810.describestream" => (
            "200 OK",
            r#"{"StreamDescription": {"Shards": [{"ShardId": "p",
                "SequenceNumberRange": {"StartingSequenceNumber": "9"}}]}}"#
                .into(),
        ),
        "dynamodbstreams_20120810.getsharditerator" => (
            "400 Bad Request",
            r#"{"__type": "com.amazonaws.dynamodb.v20120810#TrimmedDataAccessException", "message": "trimmed"}"#.into(),
        ),
        other => panic!("{other}"),
    }
    });
    let runtime = runtime();
    let source = source(&url, &runtime, "");
    let state = parse(
        r#"{"bookmarks": {"orders": {"initial_full_table_complete": true, "stream_arn": "arn:s",
            "shard_seq_numbers": {"p": "1"}}}}"#,
    );
    let mut out = Vec::new();
    let mut log = |_: &str, _: &str, _: PyValue| {};
    let error = source
        .sync(&log_based_catalog(), Some(&state), None, &mut out, &mut log)
        .unwrap_err()
        .to_string();
    assert!(
        error.contains("no longer has the changes after the bookmark"),
        "{error}"
    );
}
