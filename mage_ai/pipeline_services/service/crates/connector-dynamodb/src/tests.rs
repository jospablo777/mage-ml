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
            let mut buffer = [0u8; 65536];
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
                            answer.push_str(&format!(
                                r#", "LastEvaluatedKey": {{"id": {{"N": "{}"}}}}"#,
                                end - 1
                            ));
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

#[test]
fn a_scan_cut_short_continues_after_its_last_row() {
    let runtime = runtime();
    // Pages of three items; the page from item 6 fails once.
    // Items big enough that the lines of the first pages are written before the failure.
    let fake = fake(padded(10, 400_000), 3, Some(6));
    // Discovery reads the first page only, so the failure falls in the sync.
    let source = source(&fake.url, &runtime, r#", "discover_sample_size": 3"#);
    let (catalog, _) = source.discover(Some(&["orders".to_string()])).unwrap();
    let mut catalog = catalog;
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
