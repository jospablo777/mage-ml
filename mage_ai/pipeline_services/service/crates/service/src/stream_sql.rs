//! A stream's SQL block as a [`TransformSession`] (F11): each batch's messages are the table
//! `messages`, one row per JSON object and one column per field, and the block's query makes
//! the messages it sends on, one per row:
//!
//! ```sql
//! SELECT card, amount * 1.1 AS amount_usd, upper(country) AS country
//! FROM messages CROSS JOIN broadcast
//! WHERE amount > fraud_threshold
//! ```
//!
//! The query runs on Polars SQL in the engine, without Python. The stream's broadcast values
//! are the one-row table `broadcast`, a column per value, when the stream has any; a cross
//! join gives every message them (Polars SQL has no scalar subqueries in comparisons).
//! Mage's `{{ df_1 }}` names `messages` too. The query is stateless: each batch on its own.
//!
//! Columns follow the batch: a field no message of a batch has is not a column of it, and
//! numbers are read as 64-bit integers or floats. The block's configuration `columns`
//! declares some (`{amount: float, card: text}`): they are always there, of that type, null
//! where a message has none or one that does not fit. A message that is not a JSON object fails
//! on its own (to dead letters when the stream has a sink for them); a query that fails, such
//! as one naming a column the batch does not have, fails the batch.
//!
//! A temporal join (`JOIN products_history FOR SYSTEM_TIME AS OF o.ordered_at AS p ON
//! o.product_id = p.id`) reads a history table (the PostgreSQL sink's `history` mode). The
//! export compiles it (streaming/sql/joins.py `temporal_of`): the query joins a table this block
//! makes each batch, the version of each message's key valid at its time, found by a history
//! lookup (`stream_lookup.rs`, which waits for the history to reach the batch's times), and
//! linked to its message by the column `__mage_row`. The table has every column of the
//! history, typed by PostgreSQL's types, so a batch without versions has them too, null.
//! `AS OF PROCTIME()` on a table that is not a history reads its current rows (a lookup join).

use std::sync::Arc;

use mage_stream_ports::{
    BoxFuture, Envelope, EnvelopeBuilder, RecordBatch, RowError, TransformError, TransformOutput,
    TransformSession, read_envelope,
};
use polars::prelude::*;
use polars::sql::SQLContext;
use serde_json::Value;

use crate::broadcast::{Broadcast, Snapshot};
use crate::stream_lookup::LookupSession;

/// The column that links a temporal join's rows to their messages, dropped from the output.
const ROW: &str = "__mage_row";

pub struct SqlSession {
    block: String,
    query: Arc<str>,
    broadcast: Arc<Broadcast>,
    columns: Arc<Vec<(String, Kind)>>,
    joins: Vec<Join>,
}

/// A temporal join's table, as the export names it in the query, and the history lookup
/// that finds its rows.
pub struct Join {
    table: String,
    lookup: LookupSession,
    /// The history's columns, asked once.
    columns: Option<Vec<(String, Kind)>>,
}

impl Join {
    pub fn new(table: &str, lookup: LookupSession) -> Join {
        Join {
            table: table.to_string(),
            lookup,
            columns: None,
        }
    }
}

/// A batch's table of a temporal join: its rows as JSON lines and its columns.
pub struct Table {
    name: String,
    lines: Vec<u8>,
    columns: Vec<(String, Kind)>,
}

/// A history column's type, from its PostgreSQL type as `row_to_json` writes its values.
fn kind_of_type(data_type: &str) -> Kind {
    match data_type {
        "smallint" | "integer" | "bigint" => Kind::Int,
        "real" | "double precision" | "numeric" => Kind::Float,
        "boolean" => Kind::Bool,
        "json" | "jsonb" | "ARRAY" => Kind::Json,
        _ => Kind::Text,
    }
}

/// The columns a SQL block declares (configuration `columns`, name to type), in order.
pub fn columns_of(
    configuration: &serde_json::Map<String, Value>,
) -> Result<Vec<(String, Kind)>, String> {
    let Some(columns) = configuration.get("columns") else {
        return Ok(Vec::new());
    };
    let Value::Object(columns) = columns else {
        return Err("columns maps each column to its type, such as {amount: float}".into());
    };
    columns
        .iter()
        .map(|(name, kind)| {
            let kind = match kind.as_str().unwrap_or("") {
                "text" => Kind::Text,
                "integer" => Kind::Int,
                "float" => Kind::Float,
                "boolean" => Kind::Bool,
                "json" => Kind::Json,
                other => {
                    return Err(format!(
                        "column {name} is {other:?}: a type is text, integer, float, boolean or \
                         json"
                    ));
                }
            };
            Ok((name.clone(), kind))
        })
        .collect()
}

/// The query of a SQL block: Mage's `{{ df_1 }}`, its one upstream, is `messages`.
pub fn query_of(text: &str) -> Result<String, String> {
    let mut query = String::with_capacity(text.len());
    let mut rest = text;
    while let Some(start) = rest.find("{{") {
        let Some(length) = rest[start..].find("}}") else {
            break;
        };
        let inner = rest[start + 2..start + length].trim();
        query.push_str(&rest[..start]);
        match inner {
            "df_1" => query.push_str("messages"),
            other => {
                return Err(format!(
                    "{{{{ {other} }}}} is not available in a stream: a stream's SQL block reads \
                     the table messages (its upstream block's messages, also {{{{ df_1 }}}}) and \
                     broadcast"
                ));
            }
        }
        rest = &rest[start + length + 2..];
    }
    query.push_str(rest);
    let query = query.trim().trim_end_matches(';').trim().to_string();
    if query.is_empty() {
        return Err("the SQL block has no query".into());
    }
    Ok(query)
}

impl SqlSession {
    pub fn new(
        block: &str,
        text: &str,
        broadcast: Arc<Broadcast>,
        columns: Vec<(String, Kind)>,
    ) -> Result<SqlSession, String> {
        Ok(SqlSession {
            block: block.to_string(),
            query: query_of(text)?.into(),
            broadcast,
            columns: Arc::new(columns),
            joins: Vec::new(),
        })
    }

    /// The block with its temporal joins and the query the export compiled for them.
    pub fn with_joins(mut self, query: &str, joins: Vec<Join>) -> Result<SqlSession, String> {
        let query = query.trim().trim_end_matches(';').trim();
        if query.is_empty() {
            return Err("the SQL block's joins have no query".into());
        }
        self.query = query.into();
        self.joins = joins;
        Ok(self)
    }

    /// For a query that names a column a joined table lacks: each history's columns (a sink
    /// may have renamed one, such as a reserved word).
    fn named(&self, error: &str) -> String {
        if !error.contains("no column named") {
            return String::new();
        }
        self.joins
            .iter()
            .filter_map(|join| {
                let columns = join.columns.as_ref()?;
                let names: Vec<&str> = columns
                    .iter()
                    .map(|(name, _)| name.as_str())
                    .filter(|name| *name != ROW)
                    .collect();
                Some(format!(
                    "; {} has the columns {}",
                    join.lookup.history().unwrap_or(&join.table),
                    names.join(", ")
                ))
            })
            .collect()
    }

    /// Each join's table for the batch's messages.
    async fn tables(&mut self, messages: &[&[u8]]) -> Result<Vec<Table>, TransformError> {
        let mut tables = Vec::with_capacity(self.joins.len());
        for join in &mut self.joins {
            if join.columns.is_none() {
                let mut columns = vec![(ROW.to_string(), Kind::Int)];
                for (name, data_type) in join.lookup.columns().await? {
                    columns.push((name, kind_of_type(&data_type)));
                }
                join.columns = Some(columns);
            }
            let mut lines = Vec::new();
            for (index, row) in join.lookup.rows_of(messages).await?.iter().enumerate() {
                let Some(row) = row else {
                    continue;
                };
                // {"__mage_row": index, ...the row's columns}
                let text = row.get().trim();
                lines.extend_from_slice(format!("{{\"{ROW}\":{index}").as_bytes());
                match text.strip_prefix('{') {
                    Some(rest) if rest.trim_start() != "}" => {
                        lines.push(b',');
                        lines.extend_from_slice(rest.as_bytes());
                    }
                    _ => lines.push(b'}'),
                }
                lines.push(b'\n');
            }
            tables.push(Table {
                name: join.table.clone(),
                lines,
                columns: join.columns.clone().unwrap_or_default(),
            });
        }
        Ok(tables)
    }
}

/// A JSON object's fields in their order.
struct Fields(Vec<(String, Value)>);

impl<'de> serde::Deserialize<'de> for Fields {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Fields, D::Error> {
        struct Visitor;
        impl<'de> serde::de::Visitor<'de> for Visitor {
            type Value = Fields;
            fn expecting(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result {
                f.write_str("a JSON object")
            }
            fn visit_map<A: serde::de::MapAccess<'de>>(
                self,
                mut map: A,
            ) -> Result<Fields, A::Error> {
                let mut fields = Vec::new();
                while let Some(entry) = map.next_entry::<String, Value>()? {
                    fields.push(entry);
                }
                Ok(Fields(fields))
            }
        }
        deserializer.deserialize_map(Visitor)
    }
}

/// A column's type, from its values in the batch or declared.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum Kind {
    Null,
    Bool,
    Int,
    Float,
    Text,
    /// Mixed types, objects or arrays: each value's JSON text (a string as it is).
    Json,
}

fn kind_of(value: &Value) -> Kind {
    match value {
        Value::Null => Kind::Null,
        Value::Bool(_) => Kind::Bool,
        Value::Number(n) if n.is_i64() => Kind::Int,
        Value::Number(_) => Kind::Float,
        Value::String(_) => Kind::Text,
        Value::Array(_) | Value::Object(_) => Kind::Json,
    }
}

fn merge(a: Kind, b: Kind) -> Kind {
    match (a, b) {
        (Kind::Null, other) | (other, Kind::Null) => other,
        (a, b) if a == b => a,
        (Kind::Int, Kind::Float) | (Kind::Float, Kind::Int) => Kind::Float,
        _ => Kind::Json,
    }
}

fn column(name: &str, cells: &[Option<&Value>], declared: Option<Kind>) -> Column {
    let kind = declared.unwrap_or_else(|| {
        cells
            .iter()
            .flatten()
            .fold(Kind::Null, |kind, value| merge(kind, kind_of(value)))
    });
    let name = PlSmallStr::from(name);
    let series = match kind {
        Kind::Null => Series::full_null(name, cells.len(), &DataType::Null),
        Kind::Bool => Series::new(
            name,
            cells
                .iter()
                .map(|c| c.and_then(Value::as_bool))
                .collect::<Vec<_>>(),
        ),
        Kind::Int => Series::new(
            name,
            cells
                .iter()
                .map(|c| c.and_then(Value::as_i64))
                .collect::<Vec<_>>(),
        ),
        Kind::Float => Series::new(
            name,
            cells
                .iter()
                .map(|c| c.and_then(Value::as_f64))
                .collect::<Vec<_>>(),
        ),
        Kind::Text | Kind::Json => Series::new(
            name,
            cells
                .iter()
                .map(|c| match c {
                    None | Some(Value::Null) => None,
                    Some(Value::String(text)) => Some(text.clone()),
                    Some(other) => Some(other.to_string()),
                })
                .collect::<Vec<_>>(),
        ),
    };
    series.into_column()
}

/// JSON objects as a frame: a column per field, in the order fields first appear, typed by
/// its values (Boolean, Int64, Float64 or String; mixed types and nested values as their
/// JSON text). streaming/sql/ builds the editor's frames by the same rules.
fn frame(objects: &[Fields], declared: &[(String, Kind)]) -> PolarsResult<DataFrame> {
    let mut names: Vec<&str> = Vec::new();
    let mut index: std::collections::HashMap<&str, usize> = std::collections::HashMap::new();
    for object in objects {
        for (name, _) in &object.0 {
            if !index.contains_key(name.as_str()) {
                index.insert(name, names.len());
                names.push(name);
            }
        }
    }
    // Declared columns no message has: there, all null.
    for (name, _) in declared {
        if !index.contains_key(name.as_str()) {
            index.insert(name, names.len());
            names.push(name);
        }
    }
    let mut cells: Vec<Vec<Option<&Value>>> = vec![vec![None; objects.len()]; names.len()];
    for (row, object) in objects.iter().enumerate() {
        for (name, value) in &object.0 {
            cells[index[name.as_str()]][row] = Some(value);
        }
    }
    let columns: Vec<Column> = names
        .iter()
        .zip(&cells)
        .map(|(name, cells)| {
            let kind = declared.iter().find(|(d, _)| d == name).map(|(_, k)| *k);
            column(name, cells, kind)
        })
        .collect();
    DataFrame::new(objects.len(), columns)
}

fn objects(lines: &[u8]) -> Result<Vec<Fields>, String> {
    lines
        .split(|b| *b == b'\n')
        .filter(|line| !line.trim_ascii().is_empty())
        .map(|line| serde_json::from_slice::<Fields>(line).map_err(|e| e.to_string()))
        .collect()
}

/// A value as JSON text: numbers and booleans as they are, text quoted, a float that is
/// not finite as null, and other types (dates, lists) as their text.
fn write_value(out: &mut Vec<u8>, value: AnyValue) {
    let text = match value {
        AnyValue::Null => "null".to_string(),
        AnyValue::Boolean(b) => b.to_string(),
        AnyValue::Int8(n) => n.to_string(),
        AnyValue::Int16(n) => n.to_string(),
        AnyValue::Int32(n) => n.to_string(),
        AnyValue::Int64(n) => n.to_string(),
        AnyValue::UInt8(n) => n.to_string(),
        AnyValue::UInt16(n) => n.to_string(),
        AnyValue::UInt32(n) => n.to_string(),
        AnyValue::UInt64(n) => n.to_string(),
        AnyValue::Float32(f) => json_float(f64::from(f)),
        AnyValue::Float64(f) => json_float(f),
        AnyValue::String(text) => Value::from(text).to_string(),
        AnyValue::StringOwned(text) => Value::from(text.as_str()).to_string(),
        other => Value::from(other.to_string()).to_string(),
    };
    out.extend_from_slice(text.as_bytes());
}

fn json_float(f: f64) -> String {
    serde_json::Number::from_f64(f).map_or_else(|| "null".to_string(), |n| n.to_string())
}

/// A frame's rows as JSON objects, their fields in the frame's column order.
fn rows(frame: &DataFrame) -> Result<Vec<Vec<u8>>, String> {
    let names: Vec<String> = frame
        .get_column_names()
        .iter()
        .map(|name| Value::from(name.as_str()).to_string())
        .collect();
    let columns = frame.columns();
    let mut out = Vec::with_capacity(frame.height());
    for row in 0..frame.height() {
        let mut text = vec![b'{'];
        for (i, column) in columns.iter().enumerate() {
            if i > 0 {
                text.push(b',');
            }
            text.extend_from_slice(names[i].as_bytes());
            text.push(b':');
            write_value(&mut text, column.get(row).map_err(|e| e.to_string())?);
        }
        text.push(b'}');
        out.push(text);
    }
    Ok(out)
}

/// Runs the query on the batch's messages (JSON objects, one per line) and the broadcast
/// values; returns the rows as JSON objects.
#[cfg(test)]
pub fn run(
    query: &str,
    lines: &[u8],
    broadcast: Option<&Snapshot>,
    columns: &[(String, Kind)],
) -> Result<Vec<Vec<u8>>, String> {
    run_with(query, lines, broadcast, columns, &[])
}

/// [`run`] with the batch's temporal join tables: the messages get `__mage_row`, their
/// index, and the output loses it.
pub fn run_with(
    query: &str,
    lines: &[u8],
    broadcast: Option<&Snapshot>,
    columns: &[(String, Kind)],
    tables: &[Table],
) -> Result<Vec<Vec<u8>>, String> {
    let mut context = SQLContext::new();
    let messages = objects(lines).map_err(|e| format!("reading the messages: {e}"))?;
    let mut frame_of_messages =
        frame(&messages, columns).map_err(|e| format!("reading the messages: {e}"))?;
    if !tables.is_empty() {
        let index: Vec<i64> = (0..i64::try_from(messages.len()).unwrap_or(i64::MAX)).collect();
        frame_of_messages
            .with_column(Column::new(ROW.into(), index))
            .map_err(|e| format!("reading the messages: {e}"))?;
    }
    context.register("messages", frame_of_messages.lazy());
    for table in tables {
        let rows = objects(&table.lines).map_err(|e| format!("reading {}: {e}", table.name))?;
        context.register(
            &table.name,
            frame(&rows, &table.columns)
                .map_err(|e| format!("reading {}: {e}", table.name))?
                .lazy(),
        );
    }
    if let Some(snapshot) = broadcast {
        let values = objects(snapshot.values.get().as_bytes())
            .map_err(|e| format!("reading the broadcast values: {e}"))?;
        context.register(
            "broadcast",
            frame(&values, &[])
                .map_err(|e| format!("reading the broadcast values: {e}"))?
                .lazy(),
        );
    }
    let mut out = context
        .execute(query)
        .and_then(LazyFrame::collect)
        .map_err(|e| e.to_string())?;
    if !tables.is_empty() {
        // The link, and its copies a SELECT * of several tables names `__mage_row:p`.
        let links: Vec<PlSmallStr> = out
            .get_column_names()
            .into_iter()
            .filter(|name| name.starts_with(ROW))
            .cloned()
            .collect();
        out = out.drop_many(links);
    }
    rows(&out)
}

impl TransformSession for SqlSession {
    fn transform(
        &mut self,
        batch: RecordBatch,
    ) -> BoxFuture<'_, Result<TransformOutput, TransformError>> {
        Box::pin(async move {
            let envelopes =
                read_envelope(&batch).map_err(|e| TransformError::Protocol(e.to_string()))?;
            let partition = envelopes.first().map_or(0, |e| e.partition);
            let mut lines = Vec::new();
            let mut kept: Vec<&[u8]> = Vec::new();
            let mut row_errors = Vec::new();
            let mut count = 0;
            for (row, envelope) in envelopes.iter().enumerate() {
                if mage_stream_ports::is_timer_tick(envelope) {
                    continue;
                }
                if let Some(error) = mage_stream_ports::decode_error(envelope) {
                    row_errors.push(RowError { row, error });
                    continue;
                }
                let value = envelope.value.trim_ascii();
                if value.first() != Some(&b'{')
                    || serde_json::from_slice::<serde::de::IgnoredAny>(value).is_err()
                {
                    row_errors.push(RowError {
                        row,
                        error: format!(
                            "{}: a SQL block reads JSON objects, a row each; this message is not one",
                            self.block
                        ),
                    });
                    continue;
                }
                lines.extend_from_slice(value);
                lines.push(b'\n');
                if !self.joins.is_empty() {
                    kept.push(value);
                }
                count += 1;
            }
            let snapshot = self.broadcast.current();
            let with_values = !snapshot.versions.is_empty();
            let mut outputs = std::collections::BTreeMap::new();
            let mut messages_out = 0;
            let started = std::time::Instant::now();
            if count > 0 {
                let tables = self.tables(&kept).await?;
                let query = self.query.clone();
                let values = snapshot.clone();
                let columns = self.columns.clone();
                let rows = tokio::task::spawn_blocking(move || {
                    run_with(
                        &query,
                        &lines,
                        with_values.then_some(values.as_ref()),
                        &columns,
                        &tables,
                    )
                })
                .await
                .map_err(|e| TransformError::Crash(e.to_string()))?
                .map_err(|e| {
                    TransformError::User(format!("{}: {e}{}", self.block, self.named(&e)))
                })?;
                messages_out = rows.len() as u64;
                let mut builder = EnvelopeBuilder::new();
                for row in rows {
                    builder.push(&Envelope {
                        value: row,
                        partition,
                        ..Envelope::default()
                    });
                }
                outputs.insert(
                    self.block.clone(),
                    builder
                        .finish()
                        .map_err(|e| TransformError::Protocol(e.to_string()))?,
                );
            }
            Ok(TransformOutput {
                outputs,
                row_errors,
                blocks: vec![mage_stream_ports::BlockStats {
                    block: self.block.clone(),
                    messages_in: u64::try_from(count).unwrap_or(0),
                    messages_out,
                    micros: u64::try_from(started.elapsed().as_micros()).unwrap_or(u64::MAX),
                }],
                broadcast: with_values.then(|| snapshot.label()),
            })
        })
    }

    fn close(&mut self) -> BoxFuture<'_, ()> {
        Box::pin(async {})
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::state_files::StateFiles;

    fn rows(out: &[Vec<u8>]) -> Vec<serde_json::Value> {
        out.iter()
            .map(|row| serde_json::from_slice(row).unwrap())
            .collect()
    }

    #[test]
    fn a_query_filters_and_computes_over_the_batch() {
        let lines = b"{\"card\": \"a\", \"amount\": 50, \"country\": \"cr\"}\n\
                      {\"card\": \"b\", \"amount\": 150, \"country\": \"us\"}\n\
                      {\"card\": \"c\", \"amount\": 250.5}\n";
        let out = run(
            "SELECT card, amount * 2 AS doubled, upper(country) AS country FROM messages \
             WHERE amount > 100 ORDER BY card",
            lines,
            None,
            &[],
        )
        .unwrap();
        assert_eq!(
            rows(&out),
            vec![
                serde_json::json!({"card": "b", "doubled": 300.0, "country": "US"}),
                serde_json::json!({"card": "c", "doubled": 501.0, "country": null}),
            ]
        );
    }

    #[test]
    fn broadcast_values_are_a_table_and_aggregates_work() {
        let dir = tempfile::tempdir().unwrap();
        let broadcast = Broadcast::open(&StateFiles::Local(dir.path().to_path_buf())).unwrap();
        let value = serde_json::value::RawValue::from_string("100".into()).unwrap();
        broadcast.put("threshold", value, None, None).unwrap();
        let lines = b"{\"card\": \"a\", \"amount\": 50}\n{\"card\": \"a\", \"amount\": 150}\n\
                      {\"card\": \"b\", \"amount\": 120}\n";
        let out = run(
            "SELECT card, count(*) AS high FROM messages CROSS JOIN broadcast \
             WHERE amount > threshold GROUP BY card ORDER BY card",
            lines,
            Some(&broadcast.current()),
            &[],
        )
        .unwrap();
        assert_eq!(
            rows(&out),
            vec![
                serde_json::json!({"card": "a", "high": 1}),
                serde_json::json!({"card": "b", "high": 1}),
            ]
        );
    }

    #[test]
    fn case_union_and_subqueries_in_from_run_as_the_docs_say() {
        let lines = b"{\"card\": \"a\", \"amount\": 50}\n{\"card\": \"b\", \"amount\": 150}\n";
        let out = run(
            "SELECT card, CASE WHEN amount > 100 THEN 'high' ELSE 'low' END AS level \
             FROM (SELECT * FROM messages WHERE amount > 0) \
             UNION ALL SELECT 'z' AS card, 'none' AS level FROM messages WHERE amount > 1000",
            lines,
            None,
            &[],
        )
        .unwrap();
        assert_eq!(
            rows(&out),
            vec![
                serde_json::json!({"card": "a", "level": "low"}),
                serde_json::json!({"card": "b", "level": "high"}),
            ]
        );
        // What the editor and exports refuse (streaming/sql/): the engine cannot run it.
        let error = run(
            "SELECT * FROM messages WHERE amount > (SELECT 1 AS t FROM messages)",
            lines,
            None,
            &[],
        )
        .unwrap_err();
        assert!(error.contains("subquery"), "{error}");
    }

    /// The same case is in `mage_ai/tests/streaming/test_sql.py`: the editor builds the same
    /// frame and writes the same text.
    #[test]
    fn columns_keep_field_order_and_types_follow_the_values() {
        let lines = br#"{"id": 1, "ok": true, "score": 1.5, "tags": ["a"], "mixed": 1}
{"id": 2, "ok": null, "score": 2, "user": {"b": 1, "a": "x"}, "mixed": "two", "big": 18446744073709551615}
"#;
        let out = run("SELECT * FROM messages", lines, None, &[]).unwrap();
        let text: Vec<String> = out
            .into_iter()
            .map(|row| String::from_utf8(row).unwrap())
            .collect();
        assert_eq!(
            text,
            vec![
                r#"{"id":1,"ok":true,"score":1.5,"tags":"[\"a\"]","mixed":"1","user":null,"big":null}"#,
                r#"{"id":2,"ok":null,"score":2.0,"tags":null,"mixed":"two","user":"{\"a\":\"x\",\"b\":1}","big":1.8446744073709552e+19}"#,
            ]
        );
    }

    /// The same case is in `mage_ai/tests/streaming/test_sql.py`.
    #[test]
    fn declared_columns_are_there_of_their_type_whatever_the_batch_holds() {
        let configuration = serde_json::json!({"columns": {
            "amount": "float", "card": "text", "flag": "boolean", "n": "integer"
        }});
        let columns = columns_of(configuration.as_object().unwrap()).unwrap();
        let lines = br#"{"card": 7, "amount": 3, "n": 2.5}
{"card": "b", "amount": "x"}
"#;
        let out = run(
            "SELECT card, amount, flag, n FROM messages",
            lines,
            None,
            &columns,
        )
        .unwrap();
        let text: Vec<String> = out
            .into_iter()
            .map(|row| String::from_utf8(row).unwrap())
            .collect();
        assert_eq!(
            text,
            vec![
                r#"{"card":"7","amount":3.0,"flag":null,"n":null}"#,
                r#"{"card":"b","amount":null,"flag":null,"n":null}"#,
            ]
        );
        let bad = serde_json::json!({"columns": {"a": "number"}});
        assert!(
            columns_of(bad.as_object().unwrap())
                .unwrap_err()
                .contains("integer, float")
        );
    }

    #[test]
    fn mages_upstream_reference_reads_messages_and_others_are_explained() {
        assert_eq!(
            query_of("SELECT * FROM {{ df_1 }};\n").unwrap(),
            "SELECT * FROM messages"
        );
        let error = query_of("SELECT * FROM {{ df_2 }}").unwrap_err();
        assert!(error.contains("df_2"), "{error}");
        assert!(query_of("  ;  ").is_err());
        let error = run("SELECT nope FROM messages", b"{\"a\": 1}\n", None, &[]).unwrap_err();
        assert!(error.contains("nope"), "{error}");
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_message_that_is_not_an_object_fails_on_its_own() {
        let dir = tempfile::tempdir().unwrap();
        let broadcast =
            Arc::new(Broadcast::open(&StateFiles::Local(dir.path().to_path_buf())).unwrap());
        let mut session =
            SqlSession::new("pick", "SELECT a + 1 AS b FROM messages", broadcast, vec![]).unwrap();
        let mut builder = EnvelopeBuilder::new();
        for value in [&b"{\"a\": 1}"[..], b"[1, 2]", b"{\"a\": 2}", b"not json"] {
            builder.push(&Envelope {
                value: value.to_vec(),
                ..Envelope::default()
            });
        }
        let output = session.transform(builder.finish().unwrap()).await.unwrap();
        let errors: Vec<usize> = output.row_errors.iter().map(|e| e.row).collect();
        assert_eq!(errors, vec![1, 3]);
        let out = read_envelope(&output.outputs["pick"]).unwrap();
        let values: Vec<String> = out
            .iter()
            .map(|e| String::from_utf8(e.value.clone()).unwrap())
            .collect();
        assert_eq!(values, vec!["{\"b\":2}", "{\"b\":3}"]);
        assert_eq!(output.blocks[0].messages_in, 2);
        assert_eq!(output.broadcast, None);
    }

    /// Prices of product 1: 10 from 11-01, 12 from 11-03; product 2 has no version.
    struct Prices;

    impl crate::stream_lookup::Fetch for Prices {
        fn rows<'a>(
            &'a self,
            keys: &'a [String],
        ) -> BoxFuture<
            'a,
            Result<
                std::collections::HashMap<String, Box<serde_json::value::RawValue>>,
                mage_stream_ports::ConnectorError,
            >,
        > {
            Box::pin(async move {
                Ok(keys
                    .iter()
                    .filter(|k| *k == "1")
                    .map(|k| {
                        let row = r#"{"id":1,"price":12,"name":"tea","valid_from":"2026-11-03"}"#;
                        (
                            k.clone(),
                            serde_json::value::RawValue::from_string(row.into()).unwrap(),
                        )
                    })
                    .collect())
            })
        }

        fn rows_as_of<'a>(
            &'a self,
            keys: &'a [String],
            times: &'a [String],
        ) -> BoxFuture<
            'a,
            Result<
                Vec<Option<Box<serde_json::value::RawValue>>>,
                mage_stream_ports::ConnectorError,
            >,
        > {
            Box::pin(async move {
                Ok(keys
                    .iter()
                    .zip(times)
                    .map(|(key, time)| {
                        let (price, from) = match (key.as_str(), time.as_str()) {
                            ("1", t) if t >= "2026-11-03" => (12, "2026-11-03"),
                            ("1", t) if t >= "2026-11-01" => (10, "2026-11-01"),
                            _ => return None,
                        };
                        let row = format!(
                            r#"{{"id":1,"price":{price},"name":"tea","valid_from":"{from}"}}"#
                        );
                        Some(serde_json::value::RawValue::from_string(row).unwrap())
                    })
                    .collect())
            })
        }

        fn columns(
            &self,
        ) -> BoxFuture<'_, Result<Vec<(String, String)>, mage_stream_ports::ConnectorError>>
        {
            Box::pin(async {
                Ok([
                    ("id", "integer"),
                    ("price", "numeric"),
                    ("name", "text"),
                    ("valid_from", "timestamp with time zone"),
                ]
                .map(|(n, t)| (n.to_string(), t.to_string()))
                .to_vec())
            })
        }
    }

    fn joined(query: &str, as_of: Option<&str>) -> SqlSession {
        let dir = tempfile::tempdir().unwrap();
        let broadcast =
            Arc::new(Broadcast::open(&StateFiles::Local(dir.path().to_path_buf())).unwrap());
        let mut spec = serde_json::json!({"connection": {}, "history": "products_history",
                                          "key": "product_id", "match": "id"});
        if let Some(field) = as_of {
            spec["as_of"] = field.into();
        }
        let lookup = LookupSession::new(
            "orders",
            serde_json::from_value(spec).unwrap(),
            Box::new(Prices),
            None,
        )
        .unwrap();
        SqlSession::new("orders", "SELECT 1", broadcast, vec![])
            .unwrap()
            .with_joins(query, vec![Join::new("__mage_join_0", lookup)])
            .unwrap()
    }

    async fn through(session: &mut SqlSession, values: &[serde_json::Value]) -> Vec<String> {
        let mut builder = EnvelopeBuilder::new();
        for value in values {
            builder.push(&Envelope {
                value: serde_json::to_vec(value).unwrap(),
                ..Envelope::default()
            });
        }
        let output = session.transform(builder.finish().unwrap()).await.unwrap();
        match output.outputs.get("orders") {
            Some(out) => read_envelope(out)
                .unwrap()
                .into_iter()
                .map(|e| String::from_utf8(e.value).unwrap())
                .collect(),
            None => Vec::new(),
        }
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_temporal_join_gives_each_message_its_keys_version_at_its_time() {
        let orders = [
            serde_json::json!({"order": 1, "product_id": 1, "at": "2026-11-02T10:00:00Z"}),
            serde_json::json!({"order": 2, "product_id": 1, "at": "2026-11-04T00:00:00Z"}),
            serde_json::json!({"order": 3, "product_id": 1, "at": "2026-10-01T00:00:00Z"}),
            serde_json::json!({"order": 4, "product_id": 2, "at": "2026-11-04T00:00:00Z"}),
        ];
        // LEFT JOIN: every order, with null where its key had no version then.
        let mut left = joined(
            "SELECT o.order, p.price, p.name FROM messages AS o LEFT JOIN __mage_join_0 AS p \
             ON o.__mage_row = p.__mage_row ORDER BY o.order",
            Some("at"),
        );
        assert_eq!(
            through(&mut left, &orders).await,
            [
                r#"{"order":1,"price":10.0,"name":"tea"}"#,
                r#"{"order":2,"price":12.0,"name":"tea"}"#,
                r#"{"order":3,"price":null,"name":null}"#,
                r#"{"order":4,"price":null,"name":null}"#,
            ]
        );
        // A batch with no version at all still has the history's columns, typed.
        assert_eq!(
            through(&mut left, &orders[2..3]).await,
            [r#"{"order":3,"price":null,"name":null}"#]
        );
        // JOIN: orders without a version are not sent on; SELECT * has both tables' columns
        // and not the link.
        let mut inner = joined(
            "SELECT * FROM messages AS o JOIN __mage_join_0 AS p ON o.__mage_row = p.__mage_row \
             ORDER BY o.order",
            Some("at"),
        );
        let out = through(&mut inner, &orders).await;
        assert_eq!(out.len(), 2, "{out:?}");
        let first: serde_json::Value = serde_json::from_str(&out[0]).unwrap();
        assert_eq!(first["order"], 1);
        assert_eq!(first["price"], 10.0);
        assert_eq!(first["valid_from"], "2026-11-01");
        assert!(!out[0].contains("__mage_row"), "{}", out[0]);
        // Without as_of (AS OF PROCTIME()): each key's current version.
        let mut current = joined(
            "SELECT o.order, p.price FROM messages AS o LEFT JOIN __mage_join_0 AS p \
             ON o.__mage_row = p.__mage_row ORDER BY o.order",
            None,
        );
        assert_eq!(
            through(&mut current, &orders[2..]).await,
            [r#"{"order":3,"price":12.0}"#, r#"{"order":4,"price":null}"#]
        );
        // A column the history does not have: the error lists the ones it has.
        let mut wrong = joined(
            "SELECT o.order, p.title FROM messages AS o LEFT JOIN __mage_join_0 AS p \
             ON o.__mage_row = p.__mage_row",
            Some("at"),
        );
        let mut builder = EnvelopeBuilder::new();
        builder.push(&Envelope {
            value: serde_json::to_vec(&orders[0]).unwrap(),
            ..Envelope::default()
        });
        let error = match wrong.transform(builder.finish().unwrap()).await {
            Err(TransformError::User(error)) => error,
            other => panic!("{:?}", other.map(|o| o.outputs.len())),
        };
        assert!(
            error.contains("products_history has the columns id, price, name, valid_from"),
            "{error}"
        );
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_joins_own_tests_filter_its_rows_before_the_join() {
        // ON o.product_id = p.id AND p.price > 11 AND p.name = 'tea', compiled to a derived
        // table: LEFT JOIN keeps the order with nulls when its version fails them.
        let mut left = joined(
            "SELECT o.order, p.price FROM messages AS o LEFT JOIN (SELECT * FROM \
             __mage_join_0 AS p WHERE p.price > 11 AND p.name = 'tea') AS p \
             ON o.__mage_row = p.__mage_row ORDER BY o.order",
            Some("at"),
        );
        let orders = [
            serde_json::json!({"order": 1, "product_id": 1, "at": "2026-11-02T10:00:00Z"}),
            serde_json::json!({"order": 2, "product_id": 1, "at": "2026-11-04T00:00:00Z"}),
        ];
        assert_eq!(
            through(&mut left, &orders).await,
            [r#"{"order":1,"price":null}"#, r#"{"order":2,"price":12.0}"#]
        );
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn two_temporal_joins_and_broadcast_values_in_one_query() {
        let lookup = |as_of: Option<&str>| {
            let mut spec = serde_json::json!({"connection": {}, "history": "products_history",
                                              "key": "product_id", "match": "id"});
            if let Some(field) = as_of {
                spec["as_of"] = field.into();
            }
            LookupSession::new(
                "orders",
                serde_json::from_value(spec).unwrap(),
                Box::new(Prices),
                None,
            )
            .unwrap()
        };
        let dir = tempfile::tempdir().unwrap();
        let broadcast =
            Arc::new(Broadcast::open(&StateFiles::Local(dir.path().to_path_buf())).unwrap());
        let value = serde_json::value::RawValue::from_string("11".into()).unwrap();
        broadcast.put("threshold", value, None, None).unwrap();
        let mut session = SqlSession::new("orders", "SELECT 1", broadcast, vec![])
            .unwrap()
            .with_joins(
                "SELECT o.order, then.price AS then, now.price AS now, then.price > threshold \
                 AS high FROM messages AS o JOIN __mage_join_0 AS then \
                 ON o.__mage_row = then.__mage_row LEFT JOIN __mage_join_1 AS now \
                 ON o.__mage_row = now.__mage_row CROSS JOIN broadcast ORDER BY o.order",
                vec![
                    Join::new("__mage_join_0", lookup(Some("at"))),
                    Join::new("__mage_join_1", lookup(None)),
                ],
            )
            .unwrap();
        let orders = [
            serde_json::json!({"order": 1, "product_id": 1, "at": "2026-11-02T10:00:00Z"}),
            serde_json::json!({"order": 2, "product_id": 2, "at": "2026-11-04T00:00:00Z"}),
            serde_json::json!({"order": 3, "product_id": 1, "at": "2026-11-05T00:00:00Z"}),
        ];
        assert_eq!(
            through(&mut session, &orders).await,
            [
                r#"{"order":1,"then":10.0,"now":12.0,"high":false}"#,
                r#"{"order":3,"then":12.0,"now":12.0,"high":true}"#,
            ]
        );
    }

    #[test]
    fn joins_name_their_tables_in_the_query_and_read_histories() {
        let spec = |value: serde_json::Value| {
            serde_json::from_value::<crate::stream_lookup::JoinsSpec>(value)
                .unwrap()
                .check()
        };
        let lookup =
            serde_json::json!({"connection": {}, "history": "h", "key": "k", "match": "id"});
        assert!(
            spec(
                serde_json::json!({"query": "SELECT * FROM messages JOIN t ON 1",
                                    "tables": [{"name": "t", "lookup": lookup}]})
            )
            .is_ok()
        );
        let error = spec(serde_json::json!({"query": "SELECT * FROM messages",
                                            "tables": [{"name": "t", "lookup": lookup}]}))
        .unwrap_err();
        assert!(error.contains("not in the query"), "{error}");
        let mut query = lookup.clone();
        query.as_object_mut().unwrap().remove("history");
        query["query"] = "SELECT * FROM t WHERE id::text = ANY($1)".into();
        let error = spec(serde_json::json!({"query": "SELECT * FROM t",
                                            "tables": [{"name": "t", "lookup": query}]}))
        .unwrap_err();
        assert!(error.contains("history"), "{error}");
        let mut into = lookup.clone();
        into["into"] = "p".into();
        let error = spec(serde_json::json!({"query": "SELECT * FROM t",
                                            "tables": [{"name": "t", "lookup": into}]}))
        .unwrap_err();
        assert!(error.contains("no into"), "{error}");
    }
}
