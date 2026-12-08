//! SQL Server sink for streams: each batch's JSON objects as rows of one table, written by
//! the SQL Server destination's writer ([`crate::singer_destination`]), so a stream and a
//! data integration pipeline make the same tables: bulk load, one transaction per batch, new
//! columns added, upserts staged in a temporary table. The columns' types come from the
//! values (integers BIGINT, numbers FLOAT, booleans BIT, text, objects and arrays
//! NVARCHAR(MAX)); a column's values that mix integers and numbers are numbers, any other
//! mix text.
//!
//! Settings: the destination's connection settings (`host`, `port`, `database`,
//! `username`, `password`, `schema`, `table`, `encrypt`, `trust_server_certificate`) and
//! `unique_constraints` with `unique_conflict_method` (UPDATE or IGNORE).
//!
//! Different on purpose from MageML's Python sink (pandas `to_sql` through
//! `mage_ai.io.mssql`'s export): a field the table does not have is added as a column (the
//! Python sink failed the batch), text is NVARCHAR(MAX) (VARCHAR(MAX) there, which held the
//! database's code page only), and the conflict methods are the destination's (no MERGE,
//! which Babelfish lacks).

use std::collections::BTreeMap;
use std::sync::Arc;

use mage_singer::destination::{Records, StreamSchema, Writer};
use mage_singer::{PyValue, SingerError};
use mage_stream_ports::{
    BatchMeta, BoxFuture, ConnectorError, RecordBatch, Sink, SinkCapabilities, read_envelope,
};
use serde_json::Value;
use tokio::runtime::Handle;
use tokio::sync::Mutex;

use crate::singer_destination::SingerMssql;
use crate::{Settings, open};

/// A column's type as the values so far have it, from narrowest to widest.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
enum Kind {
    Boolean,
    Integer,
    Number,
    Object,
    Array,
    Text,
}

impl Kind {
    fn of(value: &PyValue) -> Option<Kind> {
        Some(match value {
            PyValue::Null => return None,
            PyValue::Bool(_) => Kind::Boolean,
            PyValue::Int(_) => Kind::Integer,
            PyValue::Float(_) | PyValue::Decimal(_) => Kind::Number,
            PyValue::Dict(_) => Kind::Object,
            PyValue::List(_) => Kind::Array,
            PyValue::Str(_) => Kind::Text,
        })
    }

    /// The kind that holds both: integers and numbers are numbers, any other mix text.
    fn with(self, other: Kind) -> Kind {
        match (self, other) {
            (a, b) if a == b => a,
            (Kind::Integer, Kind::Number) | (Kind::Number, Kind::Integer) => Kind::Number,
            _ => Kind::Text,
        }
    }

    fn json_type(self) -> &'static str {
        match self {
            Kind::Boolean => "boolean",
            Kind::Integer => "integer",
            Kind::Number => "number",
            Kind::Object => "object",
            Kind::Array => "array",
            Kind::Text => "string",
        }
    }
}

/// The JSON schema of columns of these kinds (a column of nulls only is text).
fn schema_of(columns: &BTreeMap<String, Option<Kind>>) -> PyValue {
    let properties = columns
        .iter()
        .map(|(name, kind)| {
            let kind = kind.unwrap_or(Kind::Text).json_type();
            (
                name.clone(),
                PyValue::Dict(vec![(
                    "type".into(),
                    PyValue::List(vec![PyValue::Str("null".into()), PyValue::Str(kind.into())]),
                )]),
            )
        })
        .collect();
    PyValue::Dict(vec![("properties".into(), PyValue::Dict(properties))])
}

/// A batch's records, as the writer reads them.
struct Batch(Vec<PyValue>);

impl Records for Batch {
    fn len(&self) -> usize {
        self.0.len()
    }

    fn record(&self, index: usize) -> Result<PyValue, SingerError> {
        Ok(self.0[index].clone())
    }
}

/// The sink's settings besides the connection.
#[derive(Debug, Clone)]
struct SinkSettings {
    table: String,
    unique: Vec<String>,
    method: Option<String>,
}

fn sink_settings(config: &Value) -> Result<SinkSettings, ConnectorError> {
    let table = config
        .get("table")
        .or_else(|| config.get("table_name"))
        .and_then(Value::as_str)
        .filter(|t| !t.is_empty())
        .ok_or_else(|| ConnectorError::fatal("SQL Server sink settings need table."))?
        .to_string();
    let unique: Vec<String> = match config.get("unique_constraints") {
        None | Some(Value::Null) => Vec::new(),
        Some(Value::Array(items)) => items
            .iter()
            .map(|i| {
                i.as_str().map(str::to_string).ok_or_else(|| {
                    ConnectorError::fatal("SQL Server sink unique_constraints are column names.")
                })
            })
            .collect::<Result<_, _>>()?,
        Some(other) => {
            return Err(ConnectorError::fatal(format!(
                "SQL Server sink unique_constraints is a list of columns, not {other}."
            )));
        }
    };
    let method = match config.get("unique_conflict_method") {
        None | Some(Value::Null) => None,
        Some(Value::String(m)) if m.eq_ignore_ascii_case("UPDATE") => Some("UPDATE".to_string()),
        Some(Value::String(m)) if m.eq_ignore_ascii_case("IGNORE") => Some("IGNORE".to_string()),
        Some(other) => {
            return Err(ConnectorError::fatal(format!(
                "SQL Server sink unique_conflict_method is UPDATE or IGNORE, not {other}."
            )));
        }
    };
    if method.is_some() && unique.is_empty() {
        return Err(ConnectorError::fatal(
            "SQL Server sink unique_conflict_method needs unique_constraints.",
        ));
    }
    Ok(SinkSettings {
        table,
        unique,
        method,
    })
}

/// The destination's config: the connection settings, `user` read as `username`, the table.
fn destination_config(config: &Value, table: &str) -> Result<PyValue, ConnectorError> {
    let mut object = config.as_object().cloned().ok_or_else(|| {
        ConnectorError::fatal("SQL Server sink settings are an object of settings.")
    })?;
    if !object.contains_key("username")
        && let Some(user) = object.get("user").cloned()
    {
        object.insert("username".into(), user);
    }
    object.insert("table".into(), Value::String(table.to_string()));
    for key in [
        "unique_constraints",
        "unique_conflict_method",
        "user",
        "table_name",
    ] {
        object.remove(key);
    }
    PyValue::parse(&Value::Object(object).to_string())
        .map_err(|e| ConnectorError::fatal(format!("SQL Server sink settings: {e}")))
}

fn connector_error(error: SingerError) -> ConnectorError {
    match error {
        SingerError::Retryable(message) => ConnectorError::retryable(message),
        other => ConnectorError::fatal(other.to_string()),
    }
}

struct State {
    writer: Option<SingerMssql>,
    columns: BTreeMap<String, Option<Kind>>,
    generation: u64,
    /// The table must be looked at again: the first batch, a new column, a reconnection.
    prepare: bool,
    /// The last write failed and may be retried: connect again first.
    reconnect: bool,
}

pub struct MsSqlSink {
    config: PyValue,
    sink: SinkSettings,
    handle: Handle,
    state: Arc<Mutex<State>>,
}

impl MsSqlSink {
    /// The sink; it connects at its first batch. Made on the engine's runtime.
    pub fn new(config: &Value) -> Result<MsSqlSink, ConnectorError> {
        let sink = sink_settings(config)?;
        let config = destination_config(config, &sink.table)?;
        Settings::new(&config, "sink").map_err(connector_error)?;
        let handle = Handle::try_current().map_err(|_| {
            ConnectorError::fatal("The SQL Server sink needs the engine's runtime.")
        })?;
        Ok(MsSqlSink {
            config,
            sink,
            handle,
            state: Arc::new(Mutex::new(State {
                writer: None,
                columns: BTreeMap::new(),
                generation: 0,
                prepare: true,
                reconnect: false,
            })),
        })
    }
}

/// The batch's messages as records, each a JSON object.
fn records(batch: &RecordBatch) -> Result<Vec<PyValue>, ConnectorError> {
    let envelopes = read_envelope(batch).map_err(|e| ConnectorError::fatal(e.to_string()))?;
    envelopes
        .iter()
        .enumerate()
        .map(|(index, envelope)| {
            // MageML's table sinks: a {"data", "metadata"} message is data's columns and a
            // metadata column.
            let value = mage_stream_ports::message::table_row(&envelope.value);
            let text = std::str::from_utf8(&value).map_err(|_| {
                ConnectorError::fatal(format!("SQL Server: row {index} is not UTF-8"))
            })?;
            match PyValue::parse(text) {
                Ok(record @ PyValue::Dict(_)) => Ok(record),
                _ => Err(ConnectorError::fatal(format!(
                    "SQL Server: row {index} is not a JSON object; the sink writes objects"
                ))),
            }
        })
        .collect()
}

impl Sink for MsSqlSink {
    fn write<'a>(
        &'a self,
        batch: &'a RecordBatch,
        _meta: &'a BatchMeta,
    ) -> BoxFuture<'a, Result<(), ConnectorError>> {
        Box::pin(async move {
            let rows = records(batch)?;
            if rows.is_empty() {
                return Ok(());
            }
            let state = self.state.clone();
            let config = self.config.clone();
            let sink = self.sink.clone();
            let handle = self.handle.clone();
            // The writer blocks on the runtime: it runs on a blocking thread.
            tokio::task::spawn_blocking(move || {
                let mut guard = state.blocking_lock();
                let state = &mut *guard;
                // The columns, widened by this batch's values.
                let mut columns = state.columns.clone();
                for row in &rows {
                    if let PyValue::Dict(fields) = row {
                        for (name, value) in fields {
                            let kind = Kind::of(value);
                            let entry = columns.entry(name.clone()).or_insert(kind);
                            *entry = match (*entry, kind) {
                                (Some(a), Some(b)) => Some(a.with(b)),
                                (a, b) => a.or(b),
                            };
                        }
                    }
                }
                if columns != state.columns {
                    state.columns = columns;
                    state.generation += 1;
                    state.prepare = true;
                }
                if state.writer.is_none() {
                    state.writer = Some(
                        SingerMssql::connect(handle.clone(), &config).map_err(connector_error)?,
                    );
                    state.reconnect = false;
                }
                let writer = state.writer.as_mut().expect("connected above");
                if state.reconnect {
                    writer.reconnect().map_err(connector_error)?;
                }
                let stream = StreamSchema::new(
                    sink.table.clone(),
                    schema_of(&state.columns),
                    sink.unique.clone(),
                    sink.method.clone(),
                    state.generation,
                );
                match writer.write(&stream, &Batch(rows), state.prepare, state.generation) {
                    Ok(_) => {
                        state.prepare = false;
                        state.reconnect = false;
                        Ok(())
                    }
                    Err(error) => {
                        // A retry connects again and looks at the table again.
                        state.reconnect = matches!(error, SingerError::Retryable(_));
                        state.prepare = true;
                        Err(connector_error(error))
                    }
                }
            })
            .await
            .map_err(|e| ConnectorError::fatal(format!("SQL Server sink: {e}")))?
        })
    }

    fn flush(&self) -> BoxFuture<'_, ()> {
        Box::pin(async {})
    }

    fn capabilities(&self) -> SinkCapabilities {
        SinkCapabilities {
            // An upsert on the unique key writes a repeated batch once.
            idempotent: self.sink.method.is_some(),
            transactional: true,
        }
    }
}

/// The sink's connection check: the server answers with these settings.
pub async fn check_sink(config: &Value) -> mage_stream_ports::check::ConnectionReport {
    use mage_stream_ports::check::ConnectionReport;
    let checked = async {
        let sink = sink_settings(config)?;
        let settings = Settings::new(&destination_config(config, &sink.table)?, "sink")
            .map_err(connector_error)?;
        let mut conn = Box::pin(open(&settings)).await.map_err(connector_error)?;
        conn.simple_query("SELECT 1")
            .await
            .map_err(|e| ConnectorError::retryable(e.to_string()))?
            .into_results()
            .await
            .map_err(|e| ConnectorError::retryable(e.to_string()))?;
        Ok::<String, ConnectorError>(format!(
            "Reached {} as {}.",
            settings.host, settings.username
        ))
    };
    match Box::pin(checked).await {
        Ok(found) => ConnectionReport::passed(found),
        Err(error) => ConnectionReport::failed(error.message),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn kinds_widen_as_values_differ() {
        assert_eq!(Kind::Integer.with(Kind::Number), Kind::Number);
        assert_eq!(Kind::Boolean.with(Kind::Integer), Kind::Text);
        assert_eq!(Kind::Object.with(Kind::Object), Kind::Object);
        assert_eq!(
            Kind::of(&PyValue::parse("1.5").unwrap()),
            Some(Kind::Number)
        );
        assert_eq!(Kind::of(&PyValue::Null), None);
    }

    #[test]
    fn settings_are_the_destinations() {
        let config: Value = serde_json::json!({
            "host": "db", "database": "d", "user": "u", "password": "p", "schema": "dbo",
            "table_name": "events", "unique_constraints": ["id"],
            "unique_conflict_method": "update"
        });
        let sink = sink_settings(&config).unwrap();
        assert_eq!(sink.table, "events");
        assert_eq!(sink.method.as_deref(), Some("UPDATE"));
        let destination = destination_config(&config, &sink.table).unwrap();
        assert_eq!(destination.get("username"), Some(&PyValue::Str("u".into())));
        assert_eq!(
            destination.get("table"),
            Some(&PyValue::Str("events".into()))
        );
        assert!(destination.get("unique_constraints").is_none());
        let missing = serde_json::json!({"host": "db", "unique_conflict_method": "UPDATE",
                                         "table": "t"});
        assert!(
            sink_settings(&missing)
                .unwrap_err()
                .message
                .contains("needs unique_constraints")
        );
    }

    #[test]
    fn schemas_type_columns_by_their_values() {
        let columns: BTreeMap<String, Option<Kind>> = [
            ("n".to_string(), Some(Kind::Integer)),
            ("empty".to_string(), None),
        ]
        .into_iter()
        .collect();
        let schema = schema_of(&columns);
        assert_eq!(
            schema.dumps(),
            r#"{"properties": {"empty": {"type": ["null", "string"]}, "n": {"type": ["null", "integer"]}}}"#
        );
    }
}
