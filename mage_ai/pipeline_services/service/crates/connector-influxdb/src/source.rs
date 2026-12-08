//! The InfluxDB source: MageML's InfluxDB source settings (`url`, `token`, `org`, `bucket`,
//! `filter_fn`, `time_delay`, `timeout_ms`, `batch_size`), each field value a message as
//! MageML's Python source makes it:
//! `{"data": {field: value}, "metadata": {"time": ms, "measurement": m, "tags": {...}}}`.
//!
//! Every `timeout_ms` the source asks for the points of the window since the last one, with
//! the Python source's Flux query (the window moved back by `time_delay`, the points' late
//! arrival allowance). The end of a window is saved in the stream's state once the sinks
//! took its points, so a restart reads from there: no window is skipped or read twice
//! (MageML's Python source started from the time it started). A window longer than an hour
//! (after a stop) is read an hour at a time.

use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use mage_stream_ports::settings::text;
use mage_stream_ports::{
    AckKind, AssignmentEpoch, BatchLimits, Batcher, BoxFuture, Commit, CommitOutcome,
    ConnectorError, Envelope, PartitionId, Position, Source, SourceCapabilities, SourceEvent,
};
use object_store::ClientOptions;
use object_store::client::{HttpClient, HttpConnector, HttpRequestBody, ReqwestConnector};
use serde_json::{Map, Value, json};

const PARTITION: PartitionId = PartitionId(0);
const MAX_WINDOW_NS: i128 = 3_600 * 1_000_000_000;

/// Where the source keeps the end of the last window the sinks took: the stream's state.
pub trait WindowRecord: Send + Sync {
    fn load(&self) -> Result<Option<String>, ConnectorError>;
    fn save(&self, window: &str) -> Result<(), ConnectorError>;
}

fn now_ns() -> i128 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| d.as_nanos().cast_signed())
}

/// The Python source's query (`build_query`): the window moved back by `time_delay`.
pub fn flux_query(
    bucket: &str,
    start_ns: i128,
    stop_ns: i128,
    delay: &str,
    filter: &str,
) -> String {
    format!(
        "import \"experimental\" from(bucket:\"{bucket}\") |> range(start: \
         experimental.addDuration(d: -{delay}, to: time(v: {start_ns})), stop: \
         experimental.addDuration(d: -{delay}, to: time(v: {stop_ns})))|> filter(fn: (r) => \
         {filter})"
    )
}

/// The rows of an annotated CSV answer (`#datatype` and a header per table).
fn csv_rows(text: &str) -> Vec<Vec<String>> {
    let mut rows = Vec::new();
    let mut row: Vec<String> = Vec::new();
    let mut field = String::new();
    let mut quoted = false;
    let mut chars = text.chars().peekable();
    let mut any = false;
    while let Some(c) = chars.next() {
        if quoted {
            if c == '"' {
                if chars.peek() == Some(&'"') {
                    field.push('"');
                    chars.next();
                } else {
                    quoted = false;
                }
            } else {
                field.push(c);
            }
            continue;
        }
        match c {
            '"' => {
                quoted = true;
                any = true;
            }
            ',' => {
                row.push(std::mem::take(&mut field));
                any = true;
            }
            '\r' => {}
            '\n' => {
                if any || !field.is_empty() {
                    row.push(std::mem::take(&mut field));
                }
                rows.push(std::mem::take(&mut row));
                any = false;
            }
            c => {
                field.push(c);
                any = true;
            }
        }
    }
    if any || !field.is_empty() {
        row.push(field);
        rows.push(row);
    }
    rows
}

/// RFC 3339 time as nanoseconds since the epoch.
fn parse_time(text: &str) -> Option<i128> {
    let (date, rest) = text.split_once('T')?;
    let mut date = date.split('-');
    let year: i64 = date.next()?.parse().ok()?;
    let month: u32 = date.next()?.parse().ok()?;
    let day: u32 = date.next()?.parse().ok()?;
    let rest = rest.strip_suffix('Z')?;
    let (clock, fraction) = rest.split_once('.').unwrap_or((rest, ""));
    let mut clock = clock.split(':');
    let hour: i64 = clock.next()?.parse().ok()?;
    let minute: i64 = clock.next()?.parse().ok()?;
    let second: i64 = clock.next()?.parse().ok()?;
    let mut nanos: i128 = 0;
    for (i, digit) in fraction.chars().take(9).enumerate() {
        nanos +=
            i128::from(digit.to_digit(10)?) * 10i128.pow(8 - u32::try_from(i).unwrap_or(u32::MAX));
    }
    // Days from the civil date (Howard Hinnant's days_from_civil).
    let y = if month <= 2 { year - 1 } else { year };
    let era = if y >= 0 { y } else { y - 399 } / 400;
    let yoe = y - era * 400;
    let m = i64::from(month);
    let doy = (153 * (if m > 2 { m - 3 } else { m + 9 }) + 2) / 5 + i64::from(day) - 1;
    let doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
    let days = era * 146_097 + doe - 719_468;
    let seconds = days * 86_400 + hour * 3_600 + minute * 60 + second;
    Some(i128::from(seconds) * 1_000_000_000 + nanos)
}

/// The Python source's `int(1e3 * record.get_time().timestamp())`: the time to microseconds,
/// as seconds in a float, then milliseconds truncated.
pub fn python_millis(nanos: i128) -> i64 {
    let micros = nanos.div_euclid(1_000);
    let seconds = micros as f64 / 1e6;
    mage_num::f64_to_i64(seconds * 1e3)
}

/// A value of the CSV as the Python client types it.
fn typed(value: &str, datatype: &str) -> Value {
    match datatype {
        "long" | "unsignedLong" => value
            .parse::<i64>()
            .map(Value::from)
            .or_else(|_| value.parse::<u64>().map(Value::from))
            .unwrap_or_else(|_| Value::from(value)),
        "double" => value
            .parse::<f64>()
            .ok()
            .and_then(serde_json::Number::from_f64)
            .map_or(Value::Null, Value::Number),
        "boolean" => Value::from(value == "true"),
        _ => Value::from(value),
    }
}

/// The messages of an annotated CSV answer.
pub fn messages(csv: &str) -> Result<Vec<(i128, Value)>, ConnectorError> {
    let mut out = Vec::new();
    let mut datatypes: Vec<String> = Vec::new();
    let mut defaults: Vec<String> = Vec::new();
    let mut header: Option<Vec<String>> = None;
    for row in csv_rows(csv) {
        if row.is_empty() || row.iter().all(String::is_empty) {
            header = None;
            continue;
        }
        match row[0].as_str() {
            "#datatype" => {
                datatypes = row;
                header = None;
                continue;
            }
            "#default" => {
                defaults = row;
                continue;
            }
            name if name.starts_with('#') => continue,
            _ => {}
        }
        let Some(names) = &header else {
            header = Some(row);
            continue;
        };
        if row.first().is_some_and(|c| c == "error") {
            return Err(ConnectorError::fatal(format!(
                "InfluxDB query error: {}",
                row.get(1).cloned().unwrap_or_default()
            )));
        }
        let mut field = None;
        let mut value = Value::Null;
        let mut measurement = Value::Null;
        let mut time = None;
        let mut tags = Map::new();
        for (index, name) in names.iter().enumerate() {
            let mut raw = row.get(index).cloned().unwrap_or_default();
            if raw.is_empty() {
                raw = defaults.get(index).cloned().unwrap_or_default();
            }
            let datatype = datatypes.get(index).map_or("string", String::as_str);
            match name.as_str() {
                "" | "result" | "table" => {}
                "_field" => field = Some(raw),
                "_value" => {
                    value = if raw.is_empty() {
                        Value::Null
                    } else {
                        typed(&raw, datatype)
                    }
                }
                "_measurement" => measurement = Value::from(raw),
                "_time" => time = parse_time(&raw),
                other if other.starts_with('_') => {}
                other => {
                    tags.insert(other.to_string(), Value::from(raw));
                }
            }
        }
        let (Some(field), Some(time)) = (field, time) else {
            continue;
        };
        let mut data = Map::new();
        data.insert(field, value);
        out.push((
            time,
            json!({
                "data": data,
                "metadata": {
                    "time": python_millis(time),
                    "measurement": measurement,
                    "tags": tags,
                },
            }),
        ));
    }
    Ok(out)
}

/// A window whose points were delivered: its end, and the last position of its points.
struct Window {
    stop_ns: i128,
    last: u64,
}

pub struct InfluxDbSource {
    url: String,
    token: String,
    org: String,
    bucket: String,
    filter: String,
    delay: String,
    every: Duration,
    http: HttpClient,
    record: Option<Arc<dyn WindowRecord>>,
    batch: Batcher,
    epoch: u64,
    started: bool,
    /// The start of the next window.
    next_ns: i128,
    windows: Vec<Window>,
    delivered: u64,
    last_query: Option<std::time::Instant>,
}

impl InfluxDbSource {
    pub fn new(config: &Value, limits: BatchLimits) -> Result<InfluxDbSource, ConnectorError> {
        let need = |key: &str| {
            text(config, key).ok_or_else(|| {
                ConnectorError::fatal(format!("InfluxDB source settings need {key}."))
            })
        };
        let every_ms = match text(config, "timeout_ms") {
            None => 1_000,
            Some(ms) => ms
                .parse::<u64>()
                .ok()
                .map(|ms| if ms == 0 { 1_000 } else { ms })
                .ok_or_else(|| ConnectorError::fatal("InfluxDB timeout_ms is a number."))?,
        };
        let http = ReqwestConnector::default()
            .connect(
                &ClientOptions::new()
                    .with_timeout(Duration::from_secs(120))
                    .with_allow_http(true),
            )
            .map_err(|e| ConnectorError::fatal(format!("InfluxDB client: {e}")))?;
        Ok(InfluxDbSource {
            url: need("url")?.trim_end_matches('/').to_string(),
            token: need("token")?,
            org: need("org")?,
            bucket: text(config, "bucket").unwrap_or_else(|| "data".into()),
            filter: text(config, "filter_fn").unwrap_or_else(|| "true".into()),
            delay: text(config, "time_delay").unwrap_or_else(|| "5m".into()),
            every: Duration::from_millis(every_ms),
            http,
            record: None,
            batch: Batcher::offsets(limits, PARTITION),
            epoch: 0,
            started: false,
            next_ns: 0,
            windows: Vec::new(),
            delivered: 0,
            last_query: None,
        })
    }

    #[must_use]
    pub fn with_window_record(mut self, record: Arc<dyn WindowRecord>) -> InfluxDbSource {
        self.record = Some(record);
        self
    }

    async fn query(&self, flux: &str) -> Result<String, ConnectorError> {
        let body = json!({
            "query": flux,
            "dialect": {"annotations": ["datatype", "group", "default"], "header": true},
        });
        let request = http::Request::builder()
            .method("POST")
            .uri(format!(
                "{}/api/v2/query?org={}",
                self.url,
                url_escape(&self.org)
            ))
            .header("authorization", format!("Token {}", self.token))
            .header("accept", "application/csv")
            .header("content-type", "application/json")
            .body(HttpRequestBody::from(
                serde_json::to_vec(&body).expect("JSON"),
            ))
            .map_err(|e| ConnectorError::fatal(format!("InfluxDB query: {e}")))?;
        let response = self
            .http
            .execute(request)
            .await
            .map_err(|e| ConnectorError::retryable(format!("InfluxDB query: {e}")))?;
        let status = response.status();
        let bytes = response
            .into_body()
            .bytes()
            .await
            .map_err(|e| ConnectorError::retryable(format!("InfluxDB query: {e}")))?;
        let text = String::from_utf8_lossy(&bytes).into_owned();
        if status.is_success() {
            return Ok(text);
        }
        let message = format!("InfluxDB query answered {status}: {text}");
        if status.is_server_error() || status.as_u16() == 429 {
            Err(ConnectorError::retryable(message))
        } else {
            Err(ConnectorError::fatal(message))
        }
    }

    fn save(&self, stop_ns: i128) -> Result<(), ConnectorError> {
        match &self.record {
            Some(record) => record.save(&json!({"through_ns": stop_ns.to_string()}).to_string()),
            None => Ok(()),
        }
    }
}

fn url_escape(text: &str) -> String {
    text.bytes()
        .map(|b| match b {
            b'A'..=b'Z' | b'a'..=b'z' | b'0'..=b'9' | b'-' | b'_' | b'.' | b'~' => {
                (b as char).to_string()
            }
            other => format!("%{other:02X}"),
        })
        .collect()
}

impl Source for InfluxDbSource {
    fn next_event(&mut self) -> BoxFuture<'_, Result<SourceEvent, ConnectorError>> {
        Box::pin(async move {
            if !self.started {
                let saved = match &self.record {
                    Some(record) => record.load()?,
                    None => None,
                };
                self.next_ns = saved
                    .and_then(|text| serde_json::from_str::<Value>(&text).ok())
                    .and_then(|v| v.get("through_ns")?.as_str()?.parse::<i128>().ok())
                    .unwrap_or_else(now_ns);
                self.started = true;
                self.epoch += 1;
                self.batch.restart();
                return Ok(SourceEvent::Assigned {
                    partition: PARTITION,
                    epoch: AssignmentEpoch(self.epoch),
                });
            }
            if self.batch.full() {
                return self.batch.take_or_idle(AssignmentEpoch(self.epoch));
            }
            if let Some(at) = self.last_query {
                let due = at + self.every;
                let now = std::time::Instant::now();
                if due > now {
                    tokio::time::sleep((due - now).min(self.batch.wait())).await;
                    if std::time::Instant::now() < due {
                        return self.batch.take_or_idle(AssignmentEpoch(self.epoch));
                    }
                }
            }
            self.last_query = Some(std::time::Instant::now());
            let start = self.next_ns;
            let stop = now_ns().min(start + MAX_WINDOW_NS);
            if stop <= start {
                return self.batch.take_or_idle(AssignmentEpoch(self.epoch));
            }
            let answer = self
                .query(&flux_query(
                    &self.bucket,
                    start,
                    stop,
                    &self.delay,
                    &self.filter,
                ))
                .await?;
            // Table by table, as the Python source hands them on.
            let before = self.delivered;
            for (time, message) in messages(&answer)? {
                self.delivered += 1;
                let position = self.delivered;
                let envelope = Envelope {
                    key: None,
                    value: serde_json::to_vec(&message).expect("JSON"),
                    headers: Vec::new(),
                    partition: PARTITION.0,
                    position: Some(position.cast_signed()),
                    timestamp: Some(python_millis(time)),
                };
                self.batch.push(&envelope, position);
            }
            self.next_ns = stop;
            if self.delivered == before && self.windows.is_empty() {
                // No points, and no window waits for the sinks: this one is done now.
                self.save(stop)?;
            } else {
                self.windows.push(Window {
                    stop_ns: stop,
                    last: self.delivered,
                });
            }
            self.batch.take_or_idle(AssignmentEpoch(self.epoch))
        })
    }

    fn commit<'a>(&'a mut self, commits: &'a [Commit]) -> BoxFuture<'a, CommitOutcome> {
        Box::pin(async move {
            let mut through = None;
            for commit in commits {
                if commit.epoch != AssignmentEpoch(self.epoch) {
                    return CommitOutcome::Stale;
                }
                let Position::Offset(last) = commit.position else {
                    return CommitOutcome::Failed(ConnectorError::fatal(
                        "InfluxDB acknowledges point positions",
                    ));
                };
                while self
                    .windows
                    .first()
                    .is_some_and(|w| w.last <= last.cast_unsigned())
                {
                    through = Some(self.windows.remove(0).stop_ns);
                }
            }
            match through {
                Some(stop) => match self.save(stop) {
                    Ok(()) => CommitOutcome::Committed,
                    Err(error) => CommitOutcome::Failed(error),
                },
                None => CommitOutcome::Committed,
            }
        })
    }

    fn pause(&mut self, _partition: PartitionId) {}

    fn resume(&mut self, _partition: PartitionId) {}

    fn capabilities(&self) -> SourceCapabilities {
        SourceCapabilities {
            replayable: true,
            ordered: true,
            ack_kind: AckKind::Offset,
            max_instances: Some(1),
            needs_keepalive: false,
            durable_positions: false,
        }
    }

    fn close(&mut self) -> BoxFuture<'_, ()> {
        Box::pin(async move {
            self.started = false;
            self.windows.clear();
            self.batch.discard();
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const CSV: &str = "#datatype,string,long,dateTime:RFC3339,dateTime:RFC3339,dateTime:RFC3339,long,string,string,string,string\r\n\
#group,false,false,true,true,false,false,true,true,true,true\r\n\
#default,_result,,,,,,,,,\r\n\
,result,table,_start,_stop,_time,_value,_field,_measurement,host,region\r\n\
,,0,2026-12-03T04:45:53.10133504Z,2026-12-03T04:46:54.10133504Z,2026-12-03T04:46:52.101335Z,3,count,cpu,a,eu\r\n\
\r\n\
#datatype,string,long,dateTime:RFC3339,dateTime:RFC3339,dateTime:RFC3339,string,string,string,string\r\n\
#group,false,false,true,true,false,false,true,true,true\r\n\
#default,_result,,,,,,,,\r\n\
,result,table,_start,_stop,_time,_value,_field,_measurement,host\r\n\
,,2,2026-12-03T04:45:53.10133504Z,2026-12-03T04:46:54.10133504Z,2026-12-03T04:46:52.977878211Z,\"hi \"\"x\"\"\",note,cpu,b\r\n\r\n";

    #[test]
    fn answers_become_the_python_sources_messages() {
        let found = messages(CSV).unwrap();
        assert_eq!(
            found[0].1,
            json!({"data": {"count": 3}, "metadata": {"time": 1_796_273_212_101_i64,
                   "measurement": "cpu", "tags": {"host": "a", "region": "eu"}}})
        );
        assert_eq!(
            found[1].1,
            json!({"data": {"note": "hi \"x\""}, "metadata": {"time": 1_796_273_212_977_i64,
                   "measurement": "cpu", "tags": {"host": "b"}}})
        );
    }

    #[test]
    fn times_are_epoch_nanoseconds() {
        assert_eq!(parse_time("1970-01-01T00:00:00Z"), Some(0));
        assert_eq!(
            parse_time("2026-12-03T04:46:52.977878211Z"),
            Some(1_796_273_212_977_878_211)
        );
        assert_eq!(python_millis(1_796_273_212_977_878_211), 1_796_273_212_977);
    }
}
