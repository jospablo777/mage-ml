//! The ClickHouse Singer source (CH-G2): `FULL_TABLE` and `INCREMENTAL` streams of a
//! database's tables, over ClickHouse's HTTP interface.
//!
//! The query and the lines come from [`mage_singer::source`] with
//! [`SqlDialect::ClickHouse`]; each batch is one query whose rows arrive as
//! `JSONCompactEachRow` lines and become records as they come, so a table of any size is read
//! in bounded memory. Values keep their digits: integers of any width as JSON numbers, which
//! [`PyValue::parse_exact`] holds as text, decimals as quoted text, times in UTC ISO 8601
//! (`+00:00`), as the PostgreSQL source writes them. Arrays, maps, tuples and JSON columns are
//! objects in the catalog and their records.
//!
//! ClickHouse has no change log to read: `LOG_BASED` is refused with the methods it takes.
//!
//! Settings: `sqlalchemy_url` as the ClickHouse destination takes it, or `host`, `port`
//! (8123, 8443 with `secure: true`), `username`, `password`, `database`.

use std::collections::HashMap;
use std::fmt::Write as _;
use std::io::{BufRead, BufReader, Write};

use mage_singer::discovery::ColumnRow;
use mage_singer::source::{
    Batch, Counts, Log, RowLines, SourceSession, SqlDialect, StreamPlan, plan,
};
use mage_singer::{PyValue, RetryPolicy, SingerError};

use crate::singer_destination::{Url, answer_error, send, source_client};

/// What a sync reads.
pub struct SourceRequest<'a> {
    pub config: &'a PyValue,
    pub catalog: &'a PyValue,
    pub state: Option<&'a PyValue>,
    pub query: &'a PyValue,
    pub selected_streams: Option<&'a [String]>,
}

/// Settings of each read: numbers as numbers (their digits kept), decimals as text, times
/// in UTC ISO 8601, NaN and infinities as text, named tuples as objects.
const READ_SETTINGS: &[(&str, &str)] = &[
    ("output_format_json_quote_64bit_integers", "0"),
    ("output_format_json_quote_decimals", "1"),
    // 1.10 kept as 1.10: ClickHouse writes decimals without trailing zeros otherwise.
    ("output_format_decimal_trailing_zeros", "1"),
    ("output_format_json_quote_denormals", "1"),
    ("output_format_json_named_tuples_as_objects", "1"),
    ("date_time_output_format", "iso"),
    ("session_timezone", "UTC"),
];

fn invalid(message: impl Into<String>) -> SingerError {
    SingerError::Invalid(message.into())
}

/// How a column's JSON value becomes a record's value.
#[derive(Debug, Clone, Copy, PartialEq)]
enum Kind {
    Plain,
    Decimal,
    Float,
    Time,
}

/// Integers past `Int64`'s range, as exact whole numbers of their digits: a destination's
/// integer column (PostgreSQL's BIGINT) could not hold a `UInt64` of 18446744073709551615.
fn wide_integer_digits(inner: &str) -> Option<u32> {
    match inner {
        "UInt64" => Some(20),
        "Int128" | "UInt128" => Some(39),
        "Int256" | "UInt256" => Some(78),
        _ => None,
    }
}

/// The kind of a ClickHouse type, its `Nullable` and `LowCardinality` taken off.
fn kind(clickhouse_type: &str) -> Kind {
    let inner = unwrap_type(clickhouse_type);
    if inner.starts_with("Decimal") || wide_integer_digits(inner).is_some() {
        Kind::Decimal
    } else if inner.starts_with("Float") {
        Kind::Float
    } else if inner.starts_with("DateTime") {
        Kind::Time
    } else {
        Kind::Plain
    }
}

fn unwrap_type(clickhouse_type: &str) -> &str {
    let mut text = clickhouse_type.trim();
    for wrapper in ["LowCardinality(", "Nullable("] {
        if let Some(inner) = text.strip_prefix(wrapper).and_then(|t| t.strip_suffix(')')) {
            text = inner.trim();
        }
    }
    if let Some(inner) = text
        .strip_prefix("Nullable(")
        .and_then(|t| t.strip_suffix(')'))
    {
        text = inner.trim();
    }
    text
}

/// A ClickHouse type as the discovery's column types name it: lower case, and `json` for
/// the nested types (an `Array(Int32)` would read as an integer column by its name).
pub fn discovery_type(clickhouse_type: &str) -> String {
    let inner = unwrap_type(clickhouse_type);
    let nested = [
        "Array(", "Map(", "Tuple(", "Nested(", "JSON", "Object(", "Variant(", "Dynamic",
    ];
    if nested.iter().any(|prefix| inner.starts_with(prefix)) {
        return "json".into();
    }
    if inner.starts_with("Enum") || inner.starts_with("IPv") || inner.starts_with("FixedString") {
        return "varchar".into();
    }
    if inner.starts_with("Bool") {
        return "bool".into();
    }
    if let Some(digits) = wide_integer_digits(inner) {
        return format!("decimal({digits}, 0)");
    }
    if inner.starts_with("Date") && !inner.starts_with("DateTime") {
        return "date".into();
    }
    inner.to_ascii_lowercase()
}

/// A record's value from the JSON value ClickHouse wrote for a column of this kind.
fn value(kind: Kind, value: PyValue) -> PyValue {
    match (kind, value) {
        (Kind::Decimal, PyValue::Str(text) | PyValue::Int(text)) => PyValue::Decimal(text),
        (Kind::Float, PyValue::Str(text)) => match text.as_str() {
            "nan" | "-nan" => PyValue::Float(f64::NAN),
            "inf" | "+inf" => PyValue::Float(f64::INFINITY),
            "-inf" => PyValue::Float(f64::NEG_INFINITY),
            _ => text.parse().map_or(PyValue::Str(text), PyValue::Float),
        },
        (Kind::Time, PyValue::Str(text)) => match text.strip_suffix('Z') {
            Some(utc) => PyValue::Str(format!("{utc}+00:00")),
            None => PyValue::Str(text),
        },
        (_, other) => other,
    }
}

/// A row's values from its `JSONCompactEachRow` line, or the index of the column a value
/// failed in.
fn decode_line(line: &str, kinds: &[Kind]) -> Result<Vec<PyValue>, (usize, SingerError)> {
    let parsed = PyValue::parse_exact(line).map_err(|e| (0, e))?;
    let PyValue::List(values) = parsed else {
        // An error ClickHouse writes after rows it has sent.
        return Err((0, answer_error(500, line)));
    };
    if values.len() != kinds.len() {
        return Err((
            0,
            invalid(format!(
                "A row has {} values for {} columns.",
                values.len(),
                kinds.len()
            )),
        ));
    }
    Ok(values
        .into_iter()
        .zip(kinds)
        .map(|(v, k)| value(*k, v))
        .collect())
}

struct Client {
    agent: ureq::Agent,
    url: Url,
}

impl Client {
    fn connect(config: &PyValue) -> Result<Client, SingerError> {
        let (agent, url) = source_client(config)?;
        Ok(Client { agent, url })
    }

    /// A query's whole answer: for small ones (types, counts).
    fn text(&self, query: &str) -> Result<String, SingerError> {
        let response = send(&self.agent, &self.url, query, None, READ_SETTINGS)?;
        let status = response.status().as_u16();
        let text = response.into_body().read_to_string().unwrap_or_default();
        if status == 200 {
            Ok(text)
        } else {
            Err(answer_error(status, &text))
        }
    }

    /// Each line of a query's answer as it arrives.
    fn each_line(
        &self,
        query: &str,
        mut line: impl FnMut(&str) -> Result<(), SingerError>,
    ) -> Result<(), SingerError> {
        let response = send(&self.agent, &self.url, query, None, READ_SETTINGS)?;
        let status = response.status().as_u16();
        if status != 200 {
            let text = response.into_body().read_to_string().unwrap_or_default();
            return Err(answer_error(status, &text));
        }
        let reader = BufReader::new(response.into_body().into_reader());
        for read in reader.lines() {
            let text = read
                .map_err(|e| SingerError::Retryable(format!("Reading ClickHouse's answer: {e}")))?;
            if !text.is_empty() {
                line(&text)?;
            }
        }
        Ok(())
    }

    /// Each column's type in a table.
    fn column_types(&self, table: &str) -> Result<HashMap<String, String>, SingerError> {
        let query = format!(
            "SELECT name, type FROM system.columns WHERE database = currentDatabase() \
             AND table = '{}' FORMAT JSONCompactEachRow",
            table.replace('\\', "\\\\").replace('\'', "\\'")
        );
        let mut types = HashMap::new();
        for line in self.text(&query)?.lines().filter(|l| !l.is_empty()) {
            if let PyValue::List(pair) = PyValue::parse(line)?
                && let [PyValue::Str(name), PyValue::Str(kind)] = pair.as_slice()
            {
                types.insert(name.clone(), kind.clone());
            }
        }
        Ok(types)
    }
}

struct Session {
    config: PyValue,
    client: Option<Client>,
    /// Each stream's column kinds, read once.
    kinds: HashMap<String, Vec<Kind>>,
}

impl Session {
    fn kinds(&mut self, stream: &StreamPlan) -> Result<Vec<Kind>, SingerError> {
        if let Some(kinds) = self.kinds.get(&stream.tap_stream_id) {
            return Ok(kinds.clone());
        }
        let client = self
            .client
            .as_ref()
            .ok_or_else(|| SingerError::Retryable("No connection.".into()))?;
        let types = client.column_types(&stream.tap_stream_id)?;
        let kinds: Vec<Kind> = stream
            .columns
            .iter()
            .map(|c| types.get(c).map_or(Kind::Plain, |t| kind(t)))
            .collect();
        self.kinds
            .insert(stream.tap_stream_id.clone(), kinds.clone());
        Ok(kinds)
    }
}

impl SourceSession for Session {
    fn open(&mut self) -> Result<(), SingerError> {
        self.client = Some(Client::connect(&self.config)?);
        Ok(())
    }

    fn read(&mut self, stream: &StreamPlan, rows: &mut RowLines<'_>) -> Result<(), SingerError> {
        let kinds = self.kinds(stream)?;
        let client = self
            .client
            .as_ref()
            .ok_or_else(|| SingerError::Retryable("No connection.".into()))?;
        let query = format!(
            "{}\nFORMAT JSONCompactEachRow",
            stream.batch_query_after(rows.read())
        );
        client.each_line(&query, |line| {
            if line.starts_with("Code: ") || line.contains("DB::Exception") {
                // An error ClickHouse wrote after the rows it had sent: the read stops.
                return Err(answer_error(500, line));
            }
            rows.row_or_column(decode_line(line, &kinds))
        })
    }
}

fn dialect(config: &PyValue) -> Result<SqlDialect, SingerError> {
    let (_, url) = source_client(config)?;
    Ok(SqlDialect::ClickHouse {
        database: url.database().to_string(),
    })
}

/// Syncs the selected streams: their SCHEMA, RECORD and STATE lines into `out`, through
/// [`mage_singer::source::sync`] (retries, and reads that continue after their last row).
pub fn sync(
    request: &SourceRequest<'_>,
    out: &mut dyn Write,
    log: Log<'_>,
) -> Result<Counts, SingerError> {
    let plans = plan(
        request.catalog,
        request.state,
        request.query,
        request.selected_streams,
        &dialect(request.config)?,
        Batch::from_query(request.query),
    )?;
    let mut session = Session {
        config: request.config.clone(),
        client: None,
        kinds: HashMap::new(),
    };
    mage_singer::source::sync(
        &plans,
        &mut session,
        out,
        log,
        RetryPolicy::from_env(),
        &std::thread::sleep,
    )
}

/// `--discover` and `--discover_streams`: each column of the database's tables (or the
/// named ones), its type as the discovery names types, and the primary key's columns as
/// key properties ([`mage_singer::discovery`] builds the catalog).
pub fn discover_rows(
    config: &PyValue,
    streams: Option<&[String]>,
) -> Result<Vec<ColumnRow>, SingerError> {
    let client = Client::connect(config)?;
    let mut query = "SELECT table, default_expression, if(is_in_primary_key, 'PRI', ''), \
                     name, type, if(startsWith(type, 'Nullable('), 'YES', 'NO') \
                     FROM system.columns WHERE database = currentDatabase()"
        .to_string();
    if let Some(names) = streams.filter(|s| !s.is_empty()) {
        let quoted: Vec<String> = names
            .iter()
            .map(|n| format!("'{}'", n.replace('\\', "\\\\").replace('\'', "\\'")))
            .collect();
        let _ = write!(query, " AND table IN ({})", quoted.join(", "));
    }
    query.push_str(" ORDER BY table, position FORMAT JSONCompactEachRow");
    let text = |value: &PyValue| match value {
        PyValue::Str(s) if !s.is_empty() => Some(s.clone()),
        _ => None,
    };
    let mut rows = Vec::new();
    for line in client.text(&query)?.lines().filter(|l| !l.is_empty()) {
        let PyValue::List(values) = PyValue::parse(line)? else {
            continue;
        };
        if values.len() != 6 {
            continue;
        }
        rows.push(ColumnRow {
            table: text(&values[0]).unwrap_or_default(),
            default: text(&values[1]),
            key: text(&values[2]),
            name: text(&values[3]).unwrap_or_default(),
            data_type: discovery_type(&text(&values[4]).unwrap_or_default()),
            nullable: text(&values[5]),
        });
    }
    Ok(rows)
}

/// `--test_connection`: the server answers and the database is there.
pub fn test_connection(config: &PyValue) -> Result<(), SingerError> {
    let client = Client::connect(config)?;
    match client.text("SELECT 1")?.trim() {
        "1" => Ok(()),
        other => Err(invalid(format!("ClickHouse answered {other} to SELECT 1."))),
    }
}

/// `--count_records`: each selected stream's rows, as its sync would read them.
pub fn count_records(request: &SourceRequest<'_>) -> Result<Vec<(String, u64)>, SingerError> {
    let plans = plan(
        request.catalog,
        request.state,
        request.query,
        request.selected_streams,
        &dialect(request.config)?,
        Batch::from_query(request.query),
    )?;
    let client = Client::connect(request.config)?;
    plans
        .iter()
        .map(|stream| {
            let count = client
                .text(&stream.count_query)?
                .trim()
                .parse::<u64>()
                .unwrap_or(0);
            Ok((stream.tap_stream_id.clone(), count))
        })
        .collect()
}

/// `--load_sample_data`: the first page of each named stream's rows, as records.
pub fn sample(
    config: &PyValue,
    catalog: &PyValue,
    streams: &[String],
    log: Log<'_>,
) -> Result<Vec<(String, Vec<PyValue>)>, SingerError> {
    let plans = mage_singer::source::sample_plans(
        catalog,
        streams,
        &dialect(config)?,
        mage_singer::source::fetch_limit(config),
    )?;
    let mut session = Session {
        config: config.clone(),
        client: None,
        kinds: HashMap::new(),
    };
    mage_singer::source::sample(
        &plans,
        &mut session,
        log,
        RetryPolicy::from_env(),
        &std::thread::sleep,
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn nested_and_enum_types_are_not_read_by_their_names() {
        assert_eq!(discovery_type("Array(Int32)"), "json");
        assert_eq!(discovery_type("Map(String, UInt64)"), "json");
        assert_eq!(discovery_type("Nullable(Int64)"), "int64");
        assert_eq!(discovery_type("LowCardinality(Nullable(String))"), "string");
        assert_eq!(discovery_type("Enum8('point' = 1, 'int' = 2)"), "varchar");
        assert_eq!(discovery_type("Date32"), "date");
        assert_eq!(
            discovery_type("DateTime64(6, 'UTC')"),
            "datetime64(6, 'utc')"
        );
        assert_eq!(discovery_type("Decimal(38, 10)"), "decimal(38, 10)");
        assert_eq!(discovery_type("Bool"), "bool");
        // Past Int64's range: exact whole numbers, which a destination holds.
        assert_eq!(discovery_type("UInt64"), "decimal(20, 0)");
        assert_eq!(discovery_type("Nullable(Int128)"), "decimal(39, 0)");
        assert_eq!(discovery_type("UInt32"), "uint32");
    }

    #[test]
    fn values_keep_their_digits_and_times_their_zone() {
        // A UInt64 is an exact whole number (wide_integer_digits).
        let kinds = [
            Kind::Decimal,
            Kind::Decimal,
            Kind::Time,
            Kind::Float,
            Kind::Plain,
        ];
        let line = r#"[18446744073709551615, "12345678901234567890.0123456789", "2026-12-20T10:00:00.123456Z", "nan", null]"#;
        assert_eq!(
            decode_line(line, &kinds).unwrap()[..3],
            [
                PyValue::Decimal("18446744073709551615".into()),
                PyValue::Decimal("12345678901234567890.0123456789".into()),
                PyValue::Str("2026-12-20T10:00:00.123456+00:00".into()),
            ]
        );
        assert!(matches!(decode_line(line, &kinds).unwrap()[3], PyValue::Float(f) if f.is_nan()));
    }

    #[test]
    fn an_error_after_rows_is_an_error() {
        let error = decode_line(
            "Code: 241. DB::Exception: Memory limit exceeded. (MEMORY_LIMIT_EXCEEDED)",
            &[Kind::Plain],
        )
        .unwrap_err();
        assert_eq!(error.0, 0);
    }
}
