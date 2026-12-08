//! The MySQL Singer source's `LOG_BASED` streams (I-835; the Python source refused them): the
//! changes of a table read from the binary log, as a replica, after the stream's `lsn`
//! bookmark and up to where the log ended when the read began. A bounded read, not a stream:
//! the server is asked not to wait for more (`BINLOG_DUMP_NON_BLOCK`).
//!
//! As the PostgreSQL source's `LOG_BASED` streams: the first sync reads the table, then saves
//! the log position read before it (changes made while the table was read come again, and
//! the destination's upserts on the key make that harmless); inserts and updates are the new
//! row; a delete is the old row with `_mage_deleted_at`; an update that changes the key is a
//! delete of the old key, then the new row; TRUNCATE, DROP and RENAME of the table are
//! reported, not copied.
//!
//! Values are what a full sync reads: each one becomes the text the server sends for it in a
//! query (in the session's time zone), then is cast as the table's rows are
//! ([`mage_singer::mysqltext`]), with the casters of the table's columns.
//!
//! The bookmark (`lsn`, an integer as PostgreSQL's) is a position in the binary log: the
//! file's number times 2^32, plus the offset. A change's `lsn` is where its transaction
//! starts, so a read cut short reads that transaction again; the read ends with a STATE of
//! where it stopped. It needs `binlog_format=ROW`, `binlog_row_image=FULL` and
//! `binlog_row_metadata=FULL`, and the REPLICATION SLAVE and REPLICATION CLIENT privileges.
//! A position the server no longer has (purged, or another server's) is refused by name.

use std::collections::HashMap;
use std::time::Duration;

use futures_util::StreamExt;
use mage_singer::destination::utc_now_text;
use mage_singer::mysqltext::{Caster, caster, decode};
use mage_singer::source::{Log, RowLines, StreamPlan};
use mage_singer::{PyValue, SingerError};
use mysql_async::consts::ColumnType;
use mysql_async::prelude::Queryable;
use mysql_async::{BinlogStreamRequest, Conn, Value};
use mysql_common::binlog::events::{EventData, OptionalMetadataField, RowsEventData};
use mysql_common::binlog::jsonb::{JsonContainer, JsonDom, JsonNumber, JsonScalar};
use mysql_common::binlog::row::BinlogRow;
use mysql_common::binlog::value::BinlogValue;

use crate::singer::{error, open};
use crate::{LogSettings, Settings, quote};

/// No event for this long: the read has failed.
const EVENT_TIMEOUT: Duration = Duration::from_secs(90);

fn invalid(message: impl Into<String>) -> SingerError {
    SingerError::Invalid(message.into())
}

fn connector(e: mage_stream_ports::ConnectorError) -> SingerError {
    if e.retryable {
        SingerError::Retryable(e.message)
    } else {
        SingerError::Invalid(e.message)
    }
}

/// A file's number: `binlog.000012` is 12.
fn file_number(file: &str) -> Result<u64, SingerError> {
    file.rsplit_once('.')
        .and_then(|(_, n)| n.parse::<u64>().ok())
        .filter(|n| *n < 1 << 31)
        .ok_or_else(|| {
            invalid(format!(
                "MySQL named a binary log file {file:?} with no number."
            ))
        })
}

/// A position as the bookmark keeps it.
pub(crate) fn position(file: &str, offset: u64) -> Result<u64, SingerError> {
    if offset >= 1 << 32 {
        return Err(invalid(format!("A binary log offset {offset} past 4 GiB.")));
    }
    Ok((file_number(file)? << 32) | offset)
}

/// A bookmark's file number and offset.
fn parts(lsn: u64) -> (u64, u64) {
    (lsn >> 32, lsn & 0xFFFF_FFFF)
}

/// Each setting the read cannot run with, as what to set.
pub(crate) async fn check(conn: &mut Conn, stream: &str) -> Result<(), SingerError> {
    let found = LogSettings::read(conn)
        .await
        .map_err(|e| error("reading the binary log settings", &e))?;
    let problems: Vec<String> = found
        .problems()
        .into_iter()
        // Compressed transactions are read: their events come decompressed.
        .filter(|p| !p.starts_with("binlog_transaction_compression"))
        .collect();
    if problems.is_empty() {
        return Ok(());
    }
    Err(invalid(format!(
        "Stream {stream}: LOG_BASED reads MySQL's binary log, which needs: {}",
        problems.join(" ")
    )))
}

/// Where the binary log ends now.
pub(crate) async fn log_end(conn: &mut Conn) -> Result<u64, SingerError> {
    let (file, offset) = crate::log_position(conn).await.map_err(connector)?;
    position(&file, offset)
}

/// The file of a bookmark, if the server still has it, and its size.
async fn log_file(conn: &mut Conn, lsn: u64) -> Result<(String, u64), SingerError> {
    let rows: Vec<mysql_async::Row> = conn
        .query("SHOW BINARY LOGS")
        .await
        .map_err(|e| error("listing the binary log files", &e))?;
    let (number, offset) = parts(lsn);
    let mut first: Option<String> = None;
    for row in rows {
        let name: Option<String> = row.get(0);
        let size: Option<u64> = row.get(1);
        let Some(name) = name else { continue };
        first.get_or_insert_with(|| name.clone());
        if file_number(&name)? == number {
            let size = size.unwrap_or(0);
            if offset > size {
                break;
            }
            return Ok((name, size));
        }
    }
    Err(invalid(format!(
        "The stream's bookmark is binary log file {number}, offset {offset}, which the server \
         no longer has{}: it keeps binlog_expire_logs_seconds of the log, and another server's \
         log has other files. Delete the stream's state to read the table again.",
        first
            .map(|f| format!(" (its first file is {f})"))
            .unwrap_or_default()
    )))
}

/// A column the stream reads, as the server describes it.
struct Selected {
    name: String,
    caster: Caster,
    /// Bytes of a BINARY(n) column: the log leaves out its trailing zero bytes, a query
    /// sends them.
    binary_length: Option<usize>,
    /// latin1 text (cp1252, as MySQL has it): the log has its bytes, a query sends UTF-8.
    latin1: bool,
    timestamp: bool,
}

/// The stream's columns: their casters (from the stream's own query, as a full read gets
/// them), and their character sets.
async fn selected(
    conn: &mut Conn,
    database: &str,
    stream: &StreamPlan,
) -> Result<Vec<Selected>, SingerError> {
    let table = &stream.tap_stream_id;
    let query = format!(
        "SELECT {} FROM {}.{} LIMIT 0",
        stream
            .columns
            .iter()
            .map(|c| quote(c))
            .collect::<Vec<_>>()
            .join(", "),
        quote(database),
        quote(table)
    );
    let result = conn
        .query_iter(query)
        .await
        .map_err(|e| error(&format!("reading the columns of {table}"), &e))?;
    let casters: Vec<Caster> = result
        .columns_ref()
        .iter()
        .map(|c| caster(c.column_type() as u8, c.flags().bits(), c.character_set()))
        .collect();
    result
        .drop_result()
        .await
        .map_err(|e| error(&format!("reading the columns of {table}"), &e))?;
    let rows: Vec<(String, String, Option<String>, Option<u64>)> = conn
        .exec(
            "SELECT column_name, data_type, character_set_name, character_octet_length \
             FROM information_schema.columns WHERE table_schema = ? AND table_name = ?",
            (database, table),
        )
        .await
        .map_err(|e| error(&format!("reading the columns of {table}"), &e))?;
    let described: HashMap<String, (String, Option<String>, Option<u64>)> = rows
        .into_iter()
        .map(|(name, kind, charset, length)| (name, (kind.to_lowercase(), charset, length)))
        .collect();
    let mut out = Vec::with_capacity(stream.columns.len());
    for (name, caster) in stream.columns.iter().zip(casters) {
        let (kind, charset, length) = described.get(name).cloned().unwrap_or_default();
        let charset = charset.unwrap_or_default().to_lowercase();
        if ![
            "", "utf8mb4", "utf8mb3", "utf8", "ascii", "latin1", "binary",
        ]
        .contains(&charset.as_str())
        {
            return Err(invalid(format!(
                "Stream {table}: column {name} is {charset} text; LOG_BASED reads utf8mb4, \
                 utf8mb3, ascii, latin1 and binary columns."
            )));
        }
        out.push(Selected {
            name: name.clone(),
            caster,
            binary_length: (kind == "binary")
                .then_some(usize::try_from(length.unwrap_or(0)).unwrap_or(usize::MAX)),
            latin1: charset == "latin1",
            timestamp: kind == "timestamp",
        });
    }
    Ok(out)
}

/// The session's time zone as an offset in seconds, for TIMESTAMP values (the log has them
/// in UTC, a query in the session's zone).
fn zone_offset(zone: &str) -> Option<i64> {
    let zone = zone.trim();
    if ["utc", "+00:00", "-00:00", "z"].contains(&zone.to_ascii_lowercase().as_str()) {
        return Some(0);
    }
    let (sign, rest) = match zone.as_bytes().first()? {
        b'+' => (1, &zone[1..]),
        b'-' => (-1, &zone[1..]),
        _ => return None,
    };
    let (h, m) = rest.split_once(':')?;
    Some(sign * (h.parse::<i64>().ok()? * 3600 + m.parse::<i64>().ok()? * 60))
}

/// A table of the log: its name, and its ENUM and SET columns' members, in column order.
struct Table {
    db: String,
    name: String,
    enums: Vec<Vec<String>>,
    sets: Vec<Vec<String>>,
}

/// The type of each column of a change, with an ENUM's or SET's members.
enum Kind {
    Enum(Vec<String>),
    Set(Vec<String>),
    Other(ColumnType),
}

fn kinds(row: &BinlogRow, table: &Table) -> Vec<Kind> {
    let (mut enums, mut sets) = (table.enums.iter(), table.sets.iter());
    row.columns_ref()
        .iter()
        .map(|column| match column.column_type() {
            ColumnType::MYSQL_TYPE_ENUM => Kind::Enum(enums.next().cloned().unwrap_or_default()),
            ColumnType::MYSQL_TYPE_SET => Kind::Set(sets.next().cloned().unwrap_or_default()),
            other => Kind::Other(other),
        })
        .collect()
}

fn fraction(micros: u32) -> String {
    if micros == 0 {
        String::new()
    } else {
        format!(".{micros:06}")
    }
}

/// A date and time as a query sends it.
fn datetime_text(seconds: i64, micros: u32) -> Option<String> {
    let at = chrono::DateTime::from_timestamp(seconds, micros * 1000)?;
    Some(format!(
        "{}{}",
        at.format("%Y-%m-%d %H:%M:%S"),
        fraction(micros)
    ))
}

/// cp1252 bytes 0x80 to 0x9F (MySQL's latin1); the rest are Latin-1.
const CP1252: [u32; 32] = [
    0x20AC, 0x81, 0x201A, 0x0192, 0x201E, 0x2026, 0x2020, 0x2021, 0x02C6, 0x2030, 0x0160, 0x2039,
    0x0152, 0x8D, 0x017D, 0x8F, 0x90, 0x2018, 0x2019, 0x201C, 0x201D, 0x2022, 0x2013, 0x2014,
    0x02DC, 0x2122, 0x0161, 0x203A, 0x0153, 0x9D, 0x017E, 0x0178,
];

fn latin1_text(bytes: &[u8]) -> Vec<u8> {
    bytes
        .iter()
        .map(|b| match b {
            0x80..=0x9F => char::from_u32(CP1252[usize::from(b - 0x80)]).unwrap_or('\u{FFFD}'),
            _ => char::from(*b),
        })
        .collect::<String>()
        .into_bytes()
}

/// A double as MySQL writes it in JSON text.
fn json_double(x: f64) -> String {
    if !x.is_finite() {
        return "0".into();
    }
    let magnitude = x.abs();
    if magnitude != 0.0 && !(1e-4..1e15).contains(&magnitude) {
        format!("{x:e}")
    } else if x.fract() == 0.0 {
        format!("{x:.1}")
    } else {
        format!("{x}")
    }
}

/// JSON as MySQL writes it in a query's result: `{"a": 1, "bb": [1, 2]}`, an object's keys
/// shortest first, then in byte order (the order MySQL keeps them in).
fn json_text(value: &JsonDom, out: &mut String) {
    match value {
        JsonDom::Container(JsonContainer::Array(items)) => {
            out.push('[');
            for (i, item) in items.iter().enumerate() {
                if i > 0 {
                    out.push_str(", ");
                }
                json_text(item, out);
            }
            out.push(']');
        }
        JsonDom::Container(JsonContainer::Object(map)) => {
            let mut keys: Vec<&String> = map.keys().collect();
            keys.sort_by(|a, b| a.len().cmp(&b.len()).then_with(|| a.cmp(b)));
            out.push('{');
            for (i, key) in keys.into_iter().enumerate() {
                if i > 0 {
                    out.push_str(", ");
                }
                out.push_str(&serde_json::to_string(key).unwrap_or_default());
                out.push_str(": ");
                json_text(&map[key], out);
            }
            out.push('}');
        }
        JsonDom::Scalar(scalar) => match scalar {
            JsonScalar::Null => out.push_str("null"),
            JsonScalar::Boolean(b) => out.push_str(if *b { "true" } else { "false" }),
            JsonScalar::Number(JsonNumber::Int(n)) => out.push_str(&n.to_string()),
            JsonScalar::Number(JsonNumber::Uint(n)) => out.push_str(&n.to_string()),
            JsonScalar::Number(JsonNumber::Double(x)) => out.push_str(&json_double(*x)),
            JsonScalar::Number(JsonNumber::Decimal(d)) => out.push_str(&d.to_string()),
            JsonScalar::String(text) => {
                out.push_str(&serde_json::to_string(text).unwrap_or_default());
            }
            other => {
                // Dates, times and opaque values: strings, as MySQL writes them.
                let value: serde_json::Value = other.clone().into();
                out.push_str(&value.to_string());
            }
        },
    }
}

/// The text a query sends for a value of the log (None: NULL).
#[allow(
    clippy::many_single_char_names,
    reason = "a date and time's fields: y, m, d, h, s"
)]
fn text_of(
    value: Option<&BinlogValue<'_>>,
    kind: &Kind,
    column: &Selected,
    zone: Option<i64>,
) -> Result<Option<Vec<u8>>, String> {
    let value = match value {
        None | Some(BinlogValue::Value(Value::NULL)) => return Ok(None),
        Some(BinlogValue::Jsonb(jsonb)) => {
            let dom = jsonb
                .clone()
                .parse()
                .map_err(|e| format!("a JSON value could not be read: {e}"))?;
            let mut text = String::new();
            json_text(&dom, &mut text);
            return Ok(Some(text.into_bytes()));
        }
        Some(BinlogValue::JsonDiff(_)) => {
            return Err(
                "a partial JSON update (binlog_row_value_options=PARTIAL_JSON) holds \
                        only the change; set binlog_row_value_options to ''"
                    .into(),
            );
        }
        Some(BinlogValue::Value(value)) => value,
    };
    let timestamp = |seconds: i64, micros: u32| -> Result<Vec<u8>, String> {
        if seconds == 0 && micros == 0 {
            return Ok(b"0000-00-00 00:00:00".to_vec());
        }
        let offset = zone.ok_or("a TIMESTAMP in a session time zone that is not an offset")?;
        datetime_text(seconds + offset, micros)
            .map(String::into_bytes)
            .ok_or_else(|| format!("a TIMESTAMP {seconds}"))
    };
    let text = match (kind, value) {
        (Kind::Enum(names), Value::Int(index)) => match usize::try_from(*index) {
            Ok(0) | Err(_) => Vec::new(),
            Ok(index) => names
                .get(index - 1)
                .cloned()
                .unwrap_or_else(|| index.to_string())
                .into_bytes(),
        },
        (Kind::Set(names), Value::Bytes(bits)) => names
            .iter()
            .enumerate()
            .filter(|(i, _)| bits.get(i / 8).is_some_and(|b| b & (1 << (i % 8)) != 0))
            .map(|(_, name)| name.as_str())
            .collect::<Vec<_>>()
            .join(",")
            .into_bytes(),
        (Kind::Other(ColumnType::MYSQL_TYPE_TIMESTAMP), Value::Int(seconds)) => {
            timestamp(*seconds, 0)?
        }
        (Kind::Other(ColumnType::MYSQL_TYPE_TIMESTAMP2), Value::Bytes(bytes)) => {
            let text = String::from_utf8_lossy(bytes);
            let (seconds, micros) = text.split_once('.').unwrap_or((&text, "0"));
            timestamp(
                seconds.parse().map_err(|_| format!("TIMESTAMP {text}"))?,
                micros.parse().map_err(|_| format!("TIMESTAMP {text}"))?,
            )?
        }
        (Kind::Other(ColumnType::MYSQL_TYPE_YEAR), Value::Bytes(bytes)) => {
            // YEAR 0000 is the byte 0, which the log reader makes 1900 (not a YEAR).
            if bytes.as_slice() == b"1900" {
                b"0000".to_vec()
            } else {
                bytes.clone()
            }
        }
        (_, Value::Int(n)) => n.to_string().into_bytes(),
        (_, Value::UInt(n)) => n.to_string().into_bytes(),
        (_, Value::Float(f)) => f.to_string().into_bytes(),
        (_, Value::Double(f)) => f.to_string().into_bytes(),
        (Kind::Other(ColumnType::MYSQL_TYPE_DATE | ColumnType::MYSQL_TYPE_NEWDATE), d) => {
            let Value::Date(y, m, day, ..) = d else {
                return Err(format!("a DATE {d:?}"));
            };
            format!("{y:04}-{m:02}-{day:02}").into_bytes()
        }
        (_, Value::Date(y, m, d, h, mi, s, us)) => format!(
            "{y:04}-{m:02}-{d:02} {h:02}:{mi:02}:{s:02}{}",
            fraction(*us)
        )
        .into_bytes(),
        (_, Value::Time(negative, days, h, m, s, us)) => format!(
            "{}{:02}:{m:02}:{s:02}{}",
            if *negative { "-" } else { "" },
            u64::from(*days) * 24 + u64::from(*h),
            fraction(*us)
        )
        .into_bytes(),
        (_, Value::Bytes(bytes)) => match column.binary_length {
            Some(length) if bytes.len() < length => {
                let mut padded = bytes.clone();
                padded.resize(length, 0);
                padded
            }
            _ if column.latin1 => latin1_text(bytes),
            _ => bytes.clone(),
        },
        (_, Value::NULL) => return Ok(None),
    };
    Ok(Some(text))
}

/// A change's values for the stream's columns (by name; a column the change lacks is
/// null), cast as a full read casts them.
/// Where each selected column is in a change's row (by name; None: the row lacks it),
/// worked out once per event: a table's rows in one event share their columns.
fn positions(row: &BinlogRow, columns: &[Selected]) -> Vec<Option<usize>> {
    let names: Vec<String> = row
        .columns_ref()
        .iter()
        .map(|c| c.name_str().into_owned())
        .collect();
    columns
        .iter()
        .map(|column| names.iter().position(|n| *n == column.name))
        .collect()
}

fn values(
    row: &BinlogRow,
    kinds: &[Kind],
    positions: &[Option<usize>],
    columns: &[Selected],
    zone: Option<i64>,
) -> Result<Vec<PyValue>, SingerError> {
    columns
        .iter()
        .zip(positions)
        .map(|(column, position)| {
            let Some(index) = *position else {
                return Ok(PyValue::Null);
            };
            let failed = |why: String| invalid(format!("column {}: {why}", column.name));
            match text_of(row.as_ref(index), &kinds[index], column, zone).map_err(failed)? {
                None => Ok(PyValue::Null),
                Some(bytes) => decode(column.caster, &bytes)
                    .map_err(|e| invalid(format!("column {}: {e}", column.name))),
            }
        })
        .collect()
}

/// Writes a row for each change of the stream's table after `after`, up to where the log
/// ended when the read began, then a STATE of where the read stopped.
pub(crate) async fn read_changes(
    conn: &mut Conn,
    settings: &Settings,
    stream: &StreamPlan,
    after: u64,
    rows: &mut RowLines<'_>,
    log: Log<'_>,
) -> Result<(), SingerError> {
    let table = stream.tap_stream_id.as_str();
    let database = settings.database.as_str();
    check(conn, table).await?;
    let end = log_end(conn).await?;
    if after == end {
        return Ok(());
    }
    // A bookmark past the log's end is another server's, or of a log since reset: refused
    // with a purged one.
    let (file, offset) = (log_file(conn, after).await?.0, parts(after).1);
    if after > end {
        return Err(invalid(format!(
            "The stream's bookmark ({file}:{offset}) is past the end of the server's binary \
             log: the server no longer has that position (its log was reset, or the bookmark \
             is another server's). Delete the stream's state to read the table again."
        )));
    }
    let columns = selected(conn, database, stream).await?;
    let zone = zone_offset(&settings.time_zone);
    if zone.is_none()
        && let Some(column) = columns.iter().find(|c| c.timestamp)
    {
        return Err(invalid(format!(
            "Stream {table}: column {} is a TIMESTAMP, which LOG_BASED reads with a time_zone \
             of UTC or an offset such as +02:00, not {}.",
            column.name, settings.time_zone
        )));
    }
    let key_indexes: Vec<usize> = stream
        .key_columns
        .iter()
        .filter_map(|k| columns.iter().position(|c| c.name == *k))
        .collect();
    let binlog = open(settings).await?;
    let request = BinlogStreamRequest::new(crate::cdc::random_server_id())
        .with_filename(file.as_bytes())
        .with_pos(offset)
        .with_non_blocking();
    let mut events = binlog
        .get_binlog_stream(request)
        .await
        .map_err(|e| error(&format!("reading the binary log from {file}:{offset}"), &e))?;
    log(
        "INFO",
        &format!("Reading the binary log of {table} from {file}:{offset}."),
        PyValue::Dict(vec![("stream".into(), PyValue::Str(table.into()))]),
    );
    let mut current = file;
    // Where the transaction being read starts: a read from there reads it whole.
    let mut start = after;
    let mut known: HashMap<u64, Table> = HashMap::new();
    // Where the last transaction read ends: the read stops at the log's end it read first.
    let mut read_to = after;
    // A compressed transaction (binlog_transaction_compression) comes as a payload event
    // that ends where the transaction ends, then the transaction's events, whose own ends
    // are not positions of the log (I-850).
    let mut payload_end: Option<u64> = None;
    while read_to < end {
        let event = match tokio::time::timeout(EVENT_TIMEOUT, events.next()).await {
            Err(_) => {
                return Err(SingerError::Retryable(format!(
                    "MySQL sent no binary log event for {} seconds.",
                    EVENT_TIMEOUT.as_secs()
                )));
            }
            // The log's end (BINLOG_DUMP_NON_BLOCK).
            Ok(None) => break,
            Ok(Some(event)) => event.map_err(|e| error("reading the binary log", &e))?,
        };
        let header_end = u64::from(event.header().log_pos());
        let data = event
            .read_data()
            .map_err(|e| invalid(format!("MySQL: a binary log event: {e}")))?;
        // Where the transaction this event ends would end: a compressed one's payload end.
        let transaction_end = |payload_end: &mut Option<u64>| -> Result<Option<u64>, SingerError> {
            match payload_end.take() {
                Some(end) => Ok(Some(end)),
                None if header_end > 0 => position(&current, header_end).map(Some),
                None => Ok(None),
            }
        };
        match data {
            Some(EventData::RotateEvent(rotate)) => {
                current = rotate.name().into_owned();
            }
            Some(EventData::TransactionPayloadEvent(_)) => {
                if header_end > 0 {
                    payload_end = Some(position(&current, header_end)?);
                }
            }
            Some(EventData::QueryEvent(query)) => {
                warn_ddl(&query.query(), &query.schema(), database, table, &mut *log);
                if !query.query_raw().eq_ignore_ascii_case(b"BEGIN")
                    && let Some(ended) = transaction_end(&mut payload_end)?
                {
                    start = ended;
                    read_to = read_to.max(ended);
                }
            }
            Some(EventData::XidEvent(_)) => {
                if let Some(ended) = transaction_end(&mut payload_end)? {
                    start = ended;
                    read_to = read_to.max(ended);
                }
            }
            Some(EventData::TableMapEvent(map)) => {
                known.insert(map.table_id(), Table::of(&map, database, table));
            }
            Some(EventData::RowsEvent(changed)) => {
                let Some(known_table) = known
                    .get(&changed.table_id())
                    .filter(|t| t.db == database && t.name == table)
                else {
                    continue;
                };
                if matches!(changed, RowsEventData::PartialUpdateRowsEvent(_)) {
                    return Err(invalid(
                        "MySQL wrote a partial JSON update (binlog_row_value_options=\
                         PARTIAL_JSON): set binlog_row_value_options to ''",
                    ));
                }
                let Some(map) = events.get_tme(changed.table_id()) else {
                    return Err(invalid(format!(
                        "MySQL: a change of {table} came without its table map."
                    )));
                };
                let event = ChangedRows {
                    table: known_table,
                    columns: &columns,
                    key_indexes: &key_indexes,
                    zone,
                    start,
                    at: format!("{current}:{header_end}"),
                };
                event.write(&changed, map, rows)?;
            }
            _ => {}
        }
    }
    // Transactions end where the log ended when the read began; the next read starts there.
    let stopped = start.max(after);
    if stopped > after {
        rows.bookmark(stopped);
    }
    drop(events);
    Ok(())
}

/// The warnings a DDL statement of the binary log gives about the stream's table:
/// `LOG_BASED` copies rows, not a TRUNCATE, a DROP or a RENAME.
fn warn_ddl(query: &str, schema: &str, database: &str, table: &str, log: Log<'_>) {
    for change in crate::ddl::read(query, schema) {
        let named = |(db, name): &crate::ddl::Name| db == database && name == table;
        let warning = match &change {
            crate::ddl::Ddl::Truncate(t) if named(t) => Some(
                "was truncated; LOG_BASED does not copy a TRUNCATE: truncate the destination too",
            ),
            crate::ddl::Ddl::Drop(t) if named(t) => {
                Some("was dropped; the destination keeps its rows")
            }
            crate::ddl::Ddl::Rename(from, _) if named(from) => {
                Some("was renamed; its changes from then on are another table's")
            }
            _ => None,
        };
        if let Some(warning) = warning {
            log(
                "WARNING",
                &format!("Table {table} {warning}."),
                PyValue::Dict(vec![("stream".into(), PyValue::Str(table.into()))]),
            );
        }
    }
}

impl Table {
    /// A table map event's table, with its ENUM and SET values when it is the stream's.
    fn of(
        map: &mysql_common::binlog::events::TableMapEvent<'_>,
        database: &str,
        table: &str,
    ) -> Table {
        let db = map.database_name().into_owned();
        let name = map.table_name().into_owned();
        let (mut enums, mut sets) = (Vec::new(), Vec::new());
        if db == database && name == table {
            for field in map.iter_optional_meta() {
                match field {
                    Ok(OptionalMetadataField::EnumStrValue(values)) => {
                        for column in values.iter_values().flatten() {
                            enums.push(
                                column
                                    .values()
                                    .iter()
                                    .map(|v| v.value().into_owned())
                                    .collect(),
                            );
                        }
                    }
                    Ok(OptionalMetadataField::SetStrValue(values)) => {
                        for column in values.iter_values().flatten() {
                            sets.push(
                                column
                                    .values()
                                    .iter()
                                    .map(|v| v.value().into_owned())
                                    .collect(),
                            );
                        }
                    }
                    _ => {}
                }
            }
        }
        Table {
            db,
            name,
            enums,
            sets,
        }
    }
}

/// A rows event of the stream's table, and what its rows are read with.
struct ChangedRows<'a> {
    table: &'a Table,
    columns: &'a [Selected],
    /// The key columns' places among the columns: an update that changes the key deletes
    /// the old row.
    key_indexes: &'a [usize],
    zone: Option<i64>,
    /// Where the transaction starts: each row's bookmark.
    start: u64,
    /// The event's place in the log, for errors.
    at: String,
}

impl ChangedRows<'_> {
    /// Writes each changed row: inserts and updates as rows, deletes as deleted rows.
    fn write(
        &self,
        changed: &RowsEventData<'_>,
        map: &mysql_common::binlog::events::TableMapEvent<'_>,
        rows: &mut RowLines<'_>,
    ) -> Result<(), SingerError> {
        let mut row_kinds: Option<Vec<Kind>> = None;
        let mut row_positions: Option<Vec<Option<usize>>> = None;
        for row in changed.rows(map) {
            let (before, after_image) =
                row.map_err(|e| invalid(format!("MySQL: a changed row: {e}")))?;
            let Some(image) = before.as_ref().or(after_image.as_ref()) else {
                continue;
            };
            let row_kinds = row_kinds.get_or_insert_with(|| kinds(image, self.table));
            let row_positions = row_positions.get_or_insert_with(|| positions(image, self.columns));
            let read = |row: &BinlogRow| {
                values(row, row_kinds, row_positions, self.columns, self.zone).map_err(|e| {
                    invalid(format!(
                        "Stream {}, a change at {} in the log: {e}",
                        self.table.name, self.at
                    ))
                })
            };
            match (changed, before, after_image) {
                (
                    RowsEventData::WriteRowsEvent(_) | RowsEventData::WriteRowsEventV1(_),
                    _,
                    Some(new),
                ) => rows.row(self.record(read(&new)?, false))?,
                (
                    RowsEventData::DeleteRowsEvent(_) | RowsEventData::DeleteRowsEventV1(_),
                    Some(old),
                    _,
                ) => rows.row(self.record(read(&old)?, true))?,
                (_, Some(old), Some(new)) => {
                    let (old, new) = (read(&old)?, read(&new)?);
                    if self.key_indexes.iter().any(|i| old[*i] != new[*i]) {
                        rows.row(self.record(old, true))?;
                    }
                    rows.row(self.record(new, false))?;
                }
                _ => {}
            }
        }
        Ok(())
    }

    /// A row's values with the deleted-at and log position columns.
    fn record(&self, mut values: Vec<PyValue>, deleted: bool) -> Vec<PyValue> {
        values.push(if deleted {
            PyValue::Str(utc_now_text())
        } else {
            PyValue::Null
        });
        values.push(PyValue::Int(self.start.to_string()));
        values
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_position_keeps_the_files_order() {
        let a = position("binlog.000012", 4).unwrap();
        let b = position("binlog.000012", 9_000).unwrap();
        let c = position("binlog.000013", 4).unwrap();
        assert!(a < b && b < c);
        assert_eq!(a, (12 << 32) + 4);
        assert_eq!(parts(b), (12, 9_000));
        assert!(position("binlog", 4).is_err());
        assert!(position("binlog.000001", 1 << 32).is_err());
    }

    #[test]
    fn a_session_zone_is_an_offset() {
        assert_eq!(zone_offset("+00:00"), Some(0));
        assert_eq!(zone_offset("UTC"), Some(0));
        assert_eq!(zone_offset("+02:00"), Some(7200));
        assert_eq!(zone_offset("-05:30"), Some(-19800));
        assert_eq!(zone_offset("Europe/Madrid"), None);
    }

    #[test]
    fn json_is_written_as_mysql_writes_it() {
        let dom: JsonDom = JsonDom::Container(JsonContainer::Object(
            [
                (
                    "bb".to_string(),
                    JsonDom::Container(JsonContainer::Array(vec![
                        JsonDom::Scalar(JsonScalar::Number(JsonNumber::Int(1))),
                        JsonDom::Scalar(JsonScalar::Number(JsonNumber::Double(2.5))),
                        JsonDom::Scalar(JsonScalar::Number(JsonNumber::Double(3.0))),
                    ])),
                ),
                (
                    "a".to_string(),
                    JsonDom::Scalar(JsonScalar::String("x\"y".into())),
                ),
                ("c".to_string(), JsonDom::Scalar(JsonScalar::Null)),
            ]
            .into_iter()
            .collect(),
        ));
        let mut text = String::new();
        json_text(&dom, &mut text);
        assert_eq!(text, r#"{"a": "x\"y", "c": null, "bb": [1, 2.5, 3.0]}"#);
        assert_eq!(json_double(1e20), "1e20");
        assert_eq!(json_double(0.1), "0.1");
    }

    #[test]
    fn latin1_is_mysqls_cp1252() {
        assert_eq!(
            String::from_utf8(latin1_text(b"caf\xe9 \x80")).unwrap(),
            "café €"
        );
    }
}
