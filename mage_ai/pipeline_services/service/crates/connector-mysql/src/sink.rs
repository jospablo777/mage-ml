//! MySQL sink for streams: each batch's JSON objects as rows of one table, in one
//! transaction, as MageML's Python sink (`connector_type: mysql`, mage_ai.io.mysql's export)
//! writes them: column names cleaned as Python cleans them (reserved words get a `_`),
//! types from the values (BOOLEAN, BIGINT, DOUBLE, DECIMAL(65, 0) for integers past 64
//! bits, JSON for objects and arrays, LONGTEXT for text; a unique key's text column
//! VARCHAR(255)), a table made with a UNIQUE constraint on `unique_constraints`, and
//! `unique_conflict_method: UPDATE` as `ON DUPLICATE KEY UPDATE`.
//!
//! An existing table's columns are matched as Python matches them (the cleaned name, the
//! plain name, the name cleaned without the reserved-word prefix). A field the table does
//! not have is added as a column, where Python fails the batch.

use std::collections::BTreeMap;

use mage_stream_ports::sql::{Kind, clean_column};
use mage_stream_ports::{
    BatchMeta, BoxFuture, ConnectorError, RecordBatch, Sink, SinkCapabilities, read_envelope,
};
use mysql_async::Conn;
use mysql_async::prelude::Queryable;
use serde_json::Value;
use serde_json::value::RawValue;
use tokio::sync::Mutex;

use crate::{Settings, classify, connect, text};

/// A unique key's text column: MySQL indexes a prefix of TEXT only (mage_ai.io.mysql).
const KEY_VARCHAR_LENGTH: usize = 255;
/// One INSERT statement's size, well under MySQL's default max_allowed_packet (64 MB).
const STATEMENT_BYTES: usize = 4 << 20;

fn quote(name: &str) -> String {
    format!("`{}`", name.replace('`', "``"))
}

fn flag(config: &Value, key: &str, default: bool) -> Result<bool, ConnectorError> {
    match config.get(key) {
        None | Some(Value::Null) => Ok(default),
        Some(Value::Bool(b)) => Ok(*b),
        Some(Value::String(s)) => match s.trim().to_ascii_lowercase().as_str() {
            "true" | "yes" | "1" => Ok(true),
            "false" | "no" | "0" => Ok(false),
            _ => Err(ConnectorError::fatal(format!(
                "MySQL sink {key} is true or false, not {s}."
            ))),
        },
        Some(other) => Err(ConnectorError::fatal(format!(
            "MySQL sink {key} is true or false, not {other}."
        ))),
    }
}

/// The sink's settings besides the connection.
#[derive(Debug, Clone)]
pub struct SinkSettings {
    pub table: String,
    pub unique: Vec<String>,
    pub update: bool,
    pub auto_clean_name: bool,
    pub case_sensitive: bool,
    pub allow_reserved_words: bool,
}

impl SinkSettings {
    pub fn new(config: &Value) -> Result<SinkSettings, ConnectorError> {
        let table = text(config, "table")
            .or_else(|| text(config, "table_name"))
            .ok_or_else(|| ConnectorError::fatal("MySQL sink settings need table."))?;
        let unique: Vec<String> = match config.get("unique_constraints") {
            None | Some(Value::Null) => Vec::new(),
            Some(Value::Array(items)) => items
                .iter()
                .map(|item| {
                    item.as_str().map(str::to_string).ok_or_else(|| {
                        ConnectorError::fatal("MySQL unique_constraints are column names.")
                    })
                })
                .collect::<Result<_, _>>()?,
            Some(Value::String(list)) => list
                .split(',')
                .map(|c| c.trim().to_string())
                .filter(|c| !c.is_empty())
                .collect(),
            Some(_) => {
                return Err(ConnectorError::fatal(
                    "MySQL unique_constraints are column names.",
                ));
            }
        };
        let update = match text(config, "unique_conflict_method").as_deref() {
            None => false,
            Some(method) if method.eq_ignore_ascii_case("UPDATE") => true,
            Some(other) => {
                return Err(ConnectorError::fatal(format!(
                    "MySQL unique_conflict_method is UPDATE, not {other}."
                )));
            }
        };
        Ok(SinkSettings {
            table,
            unique,
            update,
            auto_clean_name: flag(config, "auto_clean_name", true)?,
            case_sensitive: flag(config, "case_sensitive", false)?,
            allow_reserved_words: flag(config, "allow_reserved_words", false)?,
        })
    }

    /// The column a field becomes in a new table.
    pub fn column(&self, field: &str) -> String {
        if self.auto_clean_name {
            clean_column(field, self.case_sensitive, self.allow_reserved_words)
        } else {
            field.to_string()
        }
    }

    /// The names an existing table's column may have for a field, in Python's order.
    fn candidates(&self, field: &str) -> Vec<String> {
        let mut names = vec![self.column(field), field.to_string()];
        names.push(clean_column(field, self.case_sensitive, true));
        names.dedup();
        names
    }
}

/// The MySQL type of a column made from values of a kind.
pub fn mysql_type(kind: Option<Kind>, key: bool) -> String {
    match kind {
        Some(Kind::Boolean) => "BOOLEAN".into(),
        Some(Kind::BigInt) => "BIGINT".into(),
        Some(Kind::Double) => "DOUBLE".into(),
        Some(Kind::Numeric) => "DECIMAL(65, 0)".into(),
        Some(Kind::Json) => "JSON".into(),
        Some(Kind::Text) | None if key => format!("VARCHAR({KEY_VARCHAR_LENGTH})"),
        Some(Kind::Text) | None => "LONGTEXT".into(),
    }
}

/// A JSON value as a MySQL literal for a column of `column_type`: text as a quoted string
/// (a number or a boolean in a text column as its JSON text), numbers as they are, objects
/// and arrays as their JSON text.
pub fn literal(raw: &str, column_type: &str, backslash_escapes: bool, out: &mut String) {
    let raw = raw.trim();
    let numeric = matches!(
        column_type,
        "tinyint" | "smallint" | "mediumint" | "int" | "bigint" | "decimal" | "double" | "float"
    );
    match raw.as_bytes().first() {
        None | Some(b'n') => out.push_str("NULL"),
        Some(b'"') => {
            let text: String = serde_json::from_str(raw).unwrap_or_else(|_| raw.to_string());
            mage_singer::mysql::string_literal(&text, backslash_escapes, out);
        }
        Some(b't') | Some(b'f') if numeric => {
            out.push_str(if raw == "true" { "TRUE" } else { "FALSE" })
        }
        Some(b'{') | Some(b'[') | Some(b't') | Some(b'f') => {
            mage_singer::mysql::string_literal(raw, backslash_escapes, out)
        }
        _ if numeric => out.push_str(raw),
        _ => mage_singer::mysql::string_literal(raw, backslash_escapes, out),
    }
}

struct Connection {
    conn: Conn,
    backslash_escapes: bool,
}

pub struct MySqlSink {
    settings: Settings,
    sink: SinkSettings,
    connection: Mutex<Option<Connection>>,
}

impl MySqlSink {
    pub fn new(config: &Value) -> Result<MySqlSink, ConnectorError> {
        Ok(MySqlSink {
            settings: connection_settings(config)?,
            sink: SinkSettings::new(config)?,
            connection: Mutex::new(None),
        })
    }

    fn table(&self) -> String {
        format!(
            "{}.{}",
            quote(&self.settings.database),
            quote(&self.sink.table)
        )
    }

    /// The table's columns and their data types, none when there is no table.
    async fn columns(&self, conn: &mut Conn) -> Result<BTreeMap<String, String>, ConnectorError> {
        let rows: Vec<(String, String)> = conn
            .exec(
                "SELECT column_name, data_type FROM information_schema.columns \
                 WHERE table_schema = ? AND table_name = ?",
                (&self.settings.database, &self.sink.table),
            )
            .await
            .map_err(|e| classify("reading the table's columns", e))?;
        Ok(rows
            .into_iter()
            .map(|(name, kind)| (name, kind.to_ascii_lowercase()))
            .collect())
    }

    async fn write_rows(
        &self,
        connection: &mut Connection,
        rows: &[BTreeMap<String, Box<RawValue>>],
    ) -> Result<(), ConnectorError> {
        let sink = &self.sink;
        // Field -> column, kinds by field.
        let mut kinds: BTreeMap<String, Option<Kind>> = BTreeMap::new();
        let mut by_column: BTreeMap<String, String> = BTreeMap::new();
        for fields in rows {
            for (field, raw) in fields {
                let column = sink.column(field);
                match by_column.get(&column) {
                    Some(other) if other != field => {
                        return Err(ConnectorError::fatal(format!(
                            "MySQL: fields {other:?} and {field:?} both become column \
                             {column}; rename one, or set auto_clean_name: false"
                        )));
                    }
                    _ => {
                        by_column.insert(column, field.clone());
                    }
                }
                let kind = Kind::of(raw.get());
                let entry = kinds.entry(field.clone()).or_insert(None);
                *entry = match (*entry, kind) {
                    (Some(a), Some(b)) => Some(a.merge(b)),
                    (a, b) => a.or(b),
                };
            }
        }
        for unique in &sink.unique {
            if !kinds.contains_key(unique) {
                return Err(ConnectorError::fatal(format!(
                    "MySQL: the unique constraint column {unique} is not in the messages"
                )));
            }
        }
        let conn = &mut connection.conn;
        let mut columns = self.columns(conn).await?;
        if columns.is_empty() {
            let unique: Vec<String> = sink.unique.iter().map(|u| sink.column(u)).collect();
            let mut definitions: Vec<String> = kinds
                .iter()
                .map(|(field, kind)| {
                    let column = sink.column(field);
                    let key = unique.contains(&column);
                    format!("{} {} NULL", quote(&column), mysql_type(*kind, key))
                })
                .collect();
            if !unique.is_empty() {
                let mut name = format!(
                    "unique{}",
                    std::iter::once(clean_column(&sink.table, sink.case_sensitive, true))
                        .chain(unique.iter().cloned())
                        .collect::<Vec<_>>()
                        .join("_")
                );
                name = name.chars().take(64).collect();
                definitions.push(format!(
                    "CONSTRAINT {} UNIQUE ({})",
                    quote(&name),
                    unique
                        .iter()
                        .map(|c| quote(c))
                        .collect::<Vec<_>>()
                        .join(", ")
                ));
            }
            conn.query_drop(format!(
                "CREATE TABLE IF NOT EXISTS {} ({})",
                self.table(),
                definitions.join(", ")
            ))
            .await
            .map_err(|e| classify(&format!("creating {}", self.table()), e))?;
            columns = self.columns(conn).await?;
        }
        // Each field's column in the table, as Python matches them; new fields added.
        let mut target: BTreeMap<String, String> = BTreeMap::new();
        let mut missing: Vec<String> = Vec::new();
        for (field, kind) in &kinds {
            match sink
                .candidates(field)
                .into_iter()
                .find(|name| columns.contains_key(name))
            {
                Some(name) => {
                    target.insert(field.clone(), name);
                }
                None => {
                    let column = sink.column(field);
                    missing.push(format!(
                        "ADD COLUMN {} {} NULL",
                        quote(&column),
                        mysql_type(*kind, false)
                    ));
                    target.insert(field.clone(), column);
                }
            }
        }
        if !missing.is_empty() {
            conn.query_drop(format!(
                "ALTER TABLE {} {}",
                self.table(),
                missing.join(", ")
            ))
            .await
            .map_err(|e| classify("adding columns", e))?;
            columns = self.columns(conn).await?;
        }

        let fields: Vec<&String> = kinds.keys().collect();
        let names: Vec<String> = fields.iter().map(|f| quote(&target[*f])).collect();
        let types: Vec<&str> = fields
            .iter()
            .map(|f| columns.get(&target[*f]).map_or("longtext", String::as_str))
            .collect();
        let head = format!(
            "INSERT INTO {} ({}) VALUES ",
            self.table(),
            names.join(", ")
        );
        let tail = if sink.update && !sink.unique.is_empty() {
            format!(
                " AS new ON DUPLICATE KEY UPDATE {}",
                names
                    .iter()
                    .map(|n| format!("{n} = new.{n}"))
                    .collect::<Vec<_>>()
                    .join(", ")
            )
        } else {
            String::new()
        };
        let mut statements: Vec<String> = Vec::new();
        let mut sql = head.clone();
        let mut in_statement = 0usize;
        for fields_of_row in rows {
            let mut row = String::from("(");
            for (index, field) in fields.iter().enumerate() {
                if index > 0 {
                    row.push_str(", ");
                }
                match fields_of_row.get(*field) {
                    Some(raw) => literal(
                        raw.get(),
                        types[index],
                        connection.backslash_escapes,
                        &mut row,
                    ),
                    None => row.push_str("NULL"),
                }
            }
            row.push(')');
            if in_statement > 0 && sql.len() + row.len() > STATEMENT_BYTES {
                sql.push_str(&tail);
                statements.push(std::mem::replace(&mut sql, head.clone()));
                in_statement = 0;
            }
            if in_statement > 0 {
                sql.push_str(", ");
            }
            sql.push_str(&row);
            in_statement += 1;
        }
        if in_statement > 0 {
            sql.push_str(&tail);
            statements.push(sql);
        }
        // The batch in one transaction: all its rows or none.
        conn.query_drop("START TRANSACTION")
            .await
            .map_err(|e| classify("starting a transaction", e))?;
        for statement in &statements {
            if let Err(error) = conn.query_drop(statement).await {
                let _ = conn.query_drop("ROLLBACK").await;
                return Err(classify(&format!("writing {}", self.table()), error));
            }
        }
        conn.query_drop("COMMIT")
            .await
            .map_err(|e| classify("committing", e))
    }
}

impl Sink for MySqlSink {
    fn write<'a>(
        &'a self,
        batch: &'a RecordBatch,
        _meta: &'a BatchMeta,
    ) -> BoxFuture<'a, Result<(), ConnectorError>> {
        Box::pin(async move {
            let envelopes =
                read_envelope(batch).map_err(|e| ConnectorError::fatal(e.to_string()))?;
            if envelopes.is_empty() {
                return Ok(());
            }
            let mut rows = Vec::with_capacity(envelopes.len());
            for (index, envelope) in envelopes.iter().enumerate() {
                // MageML's table sinks: a {"data", "metadata"} message is data's columns and
                // a metadata column.
                let value = mage_stream_ports::message::table_row(&envelope.value);
                let text = std::str::from_utf8(&value).map_err(|_| {
                    ConnectorError::fatal(format!("MySQL: row {index} is not UTF-8"))
                })?;
                let fields: BTreeMap<String, Box<RawValue>> =
                    serde_json::from_str(text).map_err(|_| {
                        ConnectorError::fatal(format!(
                            "MySQL: row {index} is not a JSON object; the sink writes objects"
                        ))
                    })?;
                rows.push(fields);
            }
            let mut guard = self.connection.lock().await;
            if guard.is_none() {
                let mut conn = connect(&self.settings).await?;
                let mode: Option<String> = conn
                    .query_first("SELECT @@SESSION.sql_mode")
                    .await
                    .map_err(|e| classify("reading sql_mode", e))?;
                let backslash_escapes = !mode
                    .unwrap_or_default()
                    .to_ascii_uppercase()
                    .contains("NO_BACKSLASH_ESCAPES");
                *guard = Some(Connection {
                    conn,
                    backslash_escapes,
                });
            }
            let connection = guard.as_mut().expect("connected above");
            let result = self.write_rows(connection, &rows).await;
            if result.as_ref().is_err_and(|e| e.retryable) {
                // A lost or broken connection is made again for the retry.
                *guard = None;
            }
            result
        })
    }

    fn flush(&self) -> BoxFuture<'_, ()> {
        Box::pin(async {})
    }

    fn capabilities(&self) -> SinkCapabilities {
        SinkCapabilities {
            // An upsert on the unique key writes a repeated batch once.
            idempotent: self.sink.update && !self.sink.unique.is_empty(),
            transactional: true,
        }
    }
}

/// The connection settings, with the sink's wording.
fn connection_settings(config: &Value) -> Result<Settings, ConnectorError> {
    Settings::new(config).map_err(|mut error| {
        error.message = error
            .message
            .replace("MySQL source settings need", "MySQL sink settings need");
        error
    })
}

/// The sink's connection check: the server answers and the database is there.
pub async fn check_sink(config: &Value) -> mage_stream_ports::check::ConnectionReport {
    use mage_stream_ports::check::ConnectionReport;
    let settings = match connection_settings(config) {
        Ok(settings) => settings,
        Err(error) => return ConnectionReport::failed(error.message),
    };
    if let Err(error) = SinkSettings::new(config) {
        return ConnectionReport::failed(error.message);
    }
    match connect(&settings).await {
        Ok(mut conn) => {
            let _ = conn.query_drop("SELECT 1").await;
            ConnectionReport::passed(format!("Reached MySQL {}.", settings.label()))
        }
        Err(error) => ConnectionReport::failed(error.message),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn settings_take_python_names() {
        let sink = SinkSettings::new(&json!({
            "table_name": "orders", "unique_constraints": ["id"],
            "unique_conflict_method": "UPDATE"
        }))
        .unwrap();
        assert_eq!(sink.table, "orders");
        assert!(sink.update);
        assert_eq!(sink.column("Order Date"), "order_date");
        assert_eq!(sink.column("order"), "_order");
        assert_eq!(sink.candidates("order"), vec!["_order", "order"]);
        assert!(SinkSettings::new(&json!({})).is_err());
        assert!(SinkSettings::new(&json!({"table": "t", "unique_conflict_method": "x"})).is_err());
    }

    #[test]
    fn types_are_python_exports() {
        assert_eq!(mysql_type(Some(Kind::BigInt), false), "BIGINT");
        assert_eq!(mysql_type(Some(Kind::Text), true), "VARCHAR(255)");
        assert_eq!(mysql_type(None, false), "LONGTEXT");
        assert_eq!(mysql_type(Some(Kind::Json), false), "JSON");
    }

    #[test]
    fn literals_keep_values() {
        let mut out = String::new();
        literal(r#""it's \\ ok""#, "longtext", true, &mut out);
        assert_eq!(out, r"'it''s \\ ok'");
        out.clear();
        literal("12.50", "double", true, &mut out);
        assert_eq!(out, "12.50");
        out.clear();
        literal("12.50", "longtext", true, &mut out);
        assert_eq!(out, "'12.50'");
        out.clear();
        literal(r#"{"a": [1]}"#, "json", true, &mut out);
        assert_eq!(out, r#"'{"a": [1]}'"#);
        out.clear();
        literal("true", "tinyint", true, &mut out);
        assert_eq!(out, "TRUE");
        out.clear();
        literal("null", "bigint", true, &mut out);
        assert_eq!(out, "NULL");
    }
}
