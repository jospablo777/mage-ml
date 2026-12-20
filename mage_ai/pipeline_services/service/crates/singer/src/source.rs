//! A SQL source's sync as MageML's Python sources run it (`sources/base.py` `process`,
//! `sync`, `process_stream`, `sync_stream`, `write_records`; `sources/sql/base.py`
//! `__fetch_rows`), for PostgreSQL: which streams, in which order, their SCHEMA lines, the
//! query of each, and the RECORD and STATE lines of each row.
//!
//! Python's paging (`LIMIT fetch_limit OFFSET n` pages, a second between them) becomes one
//! query over the batch (`_offset`, `_limit`), which reads the same rows when the order is
//! total and each row once when it is not.
//!
//! `LOG_BASED` streams (PostgreSQL's `sources/postgresql`): without an `lsn` bookmark, the
//! first sync reads the table (INCREMENTAL with a replication key, else `FULL_TABLE`) and,
//! when its batch is the last (no `_limit`), ends with a STATE of the log position to read
//! from ([`SourceSession::log_position`]); with one, the changes after it are read from the
//! log ([`SourceSession::read_changes`]). Both write the `_mage_deleted_at` and `lsn`
//! columns. MySQL's `LOG_BASED` streams read its binary log the same way; their `lsn` is a
//! position in it (the file's number times 2^32, plus the offset).

use crate::{PyValue, SingerError};
use std::fmt::Write as _;

/// Keys Singer's `Schema` keeps, in its order (`singer/schema.py` `STANDARD_KEYS`).
const STANDARD_KEYS: [&str; 15] = [
    "selected",
    "inclusion",
    "description",
    "minimum",
    "maximum",
    "exclusiveMinimum",
    "exclusiveMaximum",
    "multipleOf",
    "maxLength",
    "minLength",
    "format",
    "type",
    "additionalProperties",
    "anyOf",
    "patternProperties",
];

fn invalid(message: impl Into<String>) -> SingerError {
    SingerError::Invalid(message.into())
}

/// A `LOG_BASED` change's log position (the bookmark of the stream).
pub const LSN_COLUMN: &str = "lsn";
/// A `LOG_BASED` change that deleted its row: when it was read.
pub const DELETED_COLUMN: &str = "_mage_deleted_at";

/// How a `LOG_BASED` stream is read.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum LogMode {
    /// No log position yet: the table, then the position to read the log from.
    Initial,
    /// The changes after this log position.
    Changes { after: u64 },
}

/// `Schema.from_dict(schema).to_dict()`: properties and items normalized, the standard keys
/// in Singer's order, every other key (required, definitions, enum, ...) left out.
pub fn normalize_schema(schema: &PyValue) -> Result<PyValue, SingerError> {
    let PyValue::Dict(_) = schema else {
        return Err(invalid(format!(
            "A schema is not an object: {}",
            schema.dumps()
        )));
    };
    let mut out: Vec<(String, PyValue)> = Vec::new();
    if let Some(properties) = schema.get("properties").filter(|p| !p.is_null()) {
        let pairs = properties
            .as_dict()
            .ok_or_else(|| invalid("A schema's properties are not an object."))?;
        let mut normalized = Vec::with_capacity(pairs.len());
        for (name, property) in pairs {
            normalized.push((name.clone(), normalize_schema(property)?));
        }
        out.push(("properties".into(), PyValue::Dict(normalized)));
    }
    if let Some(items) = schema.get("items").filter(|i| !i.is_null()) {
        out.push(("items".into(), normalize_schema(items)?));
    }
    for key in STANDARD_KEYS {
        if let Some(value) = schema.get(key).filter(|v| !v.is_null()) {
            out.push((key.into(), value.clone()));
        }
    }
    Ok(PyValue::Dict(out))
}

fn strings(value: Option<&PyValue>) -> Option<Vec<String>> {
    value.and_then(PyValue::as_list).map(|items| {
        items
            .iter()
            .filter_map(|v| v.as_str().map(str::to_string))
            .collect()
    })
}

fn text_of(value: Option<&PyValue>) -> Option<String> {
    value.and_then(PyValue::as_str).map(str::to_string)
}

/// One stream to sync.
#[derive(Debug, Clone)]
pub struct StreamPlan {
    pub tap_stream_id: String,
    pub replication_method: String,
    /// The SCHEMA line.
    pub schema_line: String,
    /// The selected columns, in the catalog's metadata order.
    pub columns: Vec<String>,
    /// Columns whose type names `object`: text values are parsed as JSON.
    pub object_columns: Vec<String>,
    /// Bookmark columns of an INCREMENTAL stream: a STATE line follows each record.
    pub bookmark_properties: Vec<String>,
    /// The query, without LIMIT and OFFSET.
    pub query: String,
    /// `--count_records`' query: the rows the sync would read, counted.
    pub count_query: String,
    pub limit: Option<u64>,
    pub offset: u64,
    /// Whether the rows' order is total (key or unique columns in the ORDER BY): a read cut
    /// short can then continue after its last row.
    pub total_order: bool,
    /// Whether an OFFSET needs a LIMIT before it (MySQL's grammar).
    pub offset_needs_limit: bool,
    /// SQL Server's paging: `OFFSET n ROWS FETCH NEXT m ROWS ONLY`, after an ORDER BY.
    pub offset_fetch: bool,
    /// `LOG_BASED`: how the stream is read. Its records end with [`DELETED_COLUMN`] and
    /// [`LSN_COLUMN`] (null in the initial read).
    pub log: Option<LogMode>,
    /// The stream's key properties.
    pub key_columns: Vec<String>,
    /// What every row's lines repeat, rendered on the first row.
    render: std::sync::OnceLock<Render>,
}

/// The parts of a stream's RECORD and STATE lines that are the same on every row.
#[derive(Debug, Clone)]
struct Render {
    /// `{"type": "RECORD", "stream": "<id>", "record": {`
    record: String,
    /// Each column's `"<name>": `, with `, ` before all but the first.
    keys: Vec<String>,
    objects: Vec<bool>,
    /// `{"type": "STATE", "value": {"bookmarks": {"<id>": {`
    state: String,
    /// Each bookmark's key as `keys`, and its column's index (None: not selected).
    bookmarks: Vec<(String, Option<usize>)>,
}

impl Render {
    fn new(plan: &StreamPlan) -> Render {
        let quoted = |text: &str| {
            let mut out = String::new();
            PyValue::Str(text.to_string()).simplejson_into(&mut out);
            out
        };
        let key = |index: usize, name: &str| {
            format!("{}{}: ", if index == 0 { "" } else { ", " }, quoted(name))
        };
        let stream = quoted(&plan.tap_stream_id);
        let names = plan.record_columns();
        Render {
            record: format!(r#"{{"type": "RECORD", "stream": {stream}, "record": {{"#),
            keys: names.iter().enumerate().map(|(i, c)| key(i, c)).collect(),
            objects: names
                .iter()
                .map(|c| plan.object_columns.contains(c))
                .collect(),
            state: format!(r#"{{"type": "STATE", "value": {{"bookmarks": {{{stream}: {{"#),
            bookmarks: plan
                .bookmark_properties
                .iter()
                .enumerate()
                .map(|(i, b)| (key(i, b), names.iter().position(|c| c == b)))
                .collect(),
        }
    }
}

impl StreamPlan {
    /// The columns of a record: the selected ones, then a `LOG_BASED` stream's own.
    pub fn record_columns(&self) -> Vec<String> {
        let mut names = self.columns.clone();
        if self.log.is_some() {
            names.extend([DELETED_COLUMN.to_string(), LSN_COLUMN.to_string()]);
        }
        names
    }

    /// The query of the batch: one LIMIT for all its rows.
    pub fn batch_query(&self) -> String {
        self.batch_query_after(0)
    }

    /// The batch's query past its first `read` rows, to continue a read cut short.
    pub fn batch_query_after(&self, read: u64) -> String {
        let mut query = self.query.clone();
        let offset = self.offset + read;
        if self.offset_fetch {
            if offset > 0 || self.limit.is_some() {
                // SQL Server pages only ordered rows.
                if !query.contains("\nORDER BY ") {
                    query.push_str("\nORDER BY (SELECT NULL)");
                }
                let _ = write!(query, "\nOFFSET {offset} ROWS");
                if let Some(limit) = self.limit {
                    let _ = write!(
                        query,
                        " FETCH NEXT {} ROWS ONLY",
                        limit.saturating_sub(read)
                    );
                }
            }
            return query;
        }
        if let Some(limit) = self.limit {
            let _ = write!(query, "\nLIMIT {}", limit.saturating_sub(read));
        } else if offset > 0 && self.offset_needs_limit {
            // MySQL's own words for no limit.
            query.push_str("\nLIMIT 18446744073709551615");
        }
        if offset > 0 || self.limit.is_some() {
            let _ = write!(query, " OFFSET {offset}");
        }
        query
    }

    /// A RECORD line for a row's values (in `record_columns` order; a `LOG_BASED` stream's
    /// own columns are null when left out), and its STATE line when the stream keeps
    /// bookmarks.
    pub fn row_lines(&self, values: Vec<PyValue>, out: &mut String) {
        let render = self.render.get_or_init(|| Render::new(self));
        let mut values = values;
        values.resize(render.keys.len().max(values.len()), PyValue::Null);
        out.push_str(&render.record);
        for (index, value) in values.iter_mut().enumerate().take(render.keys.len()) {
            if render.objects[index]
                && let PyValue::Str(text) = value
                && let Ok(parsed) = PyValue::parse(text)
            {
                // As the Python source: JSON text in an object column is its value.
                *value = parsed;
            }
            out.push_str(&render.keys[index]);
            value.simplejson_into(out);
        }
        out.push_str("}}\n");
        if !render.bookmarks.is_empty() {
            out.push_str(&render.state);
            for (key, index) in &render.bookmarks {
                out.push_str(key);
                match index.and_then(|i| values.get(i)) {
                    Some(value) => value.simplejson_into(out),
                    None => out.push_str("null"),
                }
            }
            out.push_str("}}}}\n");
        }
    }
}

/// The database a source reads: how it names tables and columns, casts compared values
/// and writes literals.
#[derive(Debug, Clone, PartialEq)]
pub enum SqlDialect {
    /// The tables of a schema.
    Postgres { schema: String },
    /// The tables of the connection's database.
    MySql,
    /// SQL Server: the tables of a schema. Names in brackets and N'...' literals, typed
    /// comparisons SQL Server accepts, `OFFSET ... FETCH` paging (the Python source's casts
    /// to BOOL, TEXT, DECIMAL and VARCHAR failed or cut values there).
    MsSql { schema: String },
    /// ClickHouse: the tables of a database. Names in backticks (backslash escapes), typed
    /// comparisons ClickHouse accepts, times parsed with `parseDateTime64BestEffort` (CAST
    /// refuses an ISO time with an offset), nulls ordered last as PostgreSQL orders them.
    ClickHouse { database: String },
}

/// A ClickHouse name in backticks, its backslashes and backticks escaped.
fn backticked(name: &str) -> String {
    format!("`{}`", name.replace('\\', "\\\\").replace('`', "\\`"))
}

/// A SQL Server name in brackets, its closing brackets doubled.
fn bracketed(name: &str) -> String {
    format!("[{}]", name.replace(']', "]]"))
}

impl SqlDialect {
    /// A table: `"schema"."table"`, or `` `table` `` in MySQL (Python wrote it bare, which
    /// failed on names that need quotes).
    fn table(&self, table: &str) -> String {
        match self {
            SqlDialect::Postgres { schema } => format!("\"{schema}\".\"{table}\""),
            SqlDialect::MySql => format!("`{}`", table.replace('`', "``")),
            SqlDialect::MsSql { schema } => format!("{}.{}", bracketed(schema), bracketed(table)),
            SqlDialect::ClickHouse { database } => {
                format!("{}.{}", backticked(database), backticked(table))
            }
        }
    }

    /// A column in the select list and ORDER BY (`update_column_names`).
    fn column(&self, column: &str) -> String {
        match self {
            SqlDialect::Postgres { .. } => format!("\"{column}\""),
            SqlDialect::MySql => self.compared_column(column),
            SqlDialect::MsSql { .. } => bracketed(column),
            SqlDialect::ClickHouse { .. } => backticked(column),
        }
    }

    /// A column in a comparison (`wrap_column_in_quotes`): PostgreSQL leaves a name with a
    /// quote as it is; MySQL wraps it in backticks unless it has one.
    fn compared_column(&self, column: &str) -> String {
        match self {
            SqlDialect::Postgres { .. } if column.contains('\'') || column.contains('"') => {
                column.to_string()
            }
            SqlDialect::Postgres { .. } => format!("\"{column}\""),
            SqlDialect::MySql if column.contains('`') => column.to_string(),
            SqlDialect::MySql => format!("`{column}`"),
            SqlDialect::MsSql { .. } => bracketed(column),
            SqlDialect::ClickHouse { .. } => backticked(column),
        }
    }

    /// `column_type_mapping` for comparisons; None writes an untyped literal.
    fn cast(&self, property: &PyValue) -> Option<&'static str> {
        let format = property.get("format").and_then(PyValue::as_str);
        let first = crate::schema::types_of(property.get("type"))
            .into_iter()
            .find(|t| t != "null");
        match self {
            SqlDialect::Postgres { .. } => {
                if format == Some("date-time") {
                    return None;
                }
                if format == Some("uuid") {
                    return Some("UUID");
                }
                Some(match first.as_deref() {
                    Some("boolean") => "BOOL",
                    Some("integer") => "BIGINT",
                    Some("number") => "DECIMAL",
                    Some("object") => "TEXT",
                    _ => "VARCHAR",
                })
            }
            SqlDialect::MySql => {
                if format == Some("date-time") {
                    return Some("DATETIME");
                }
                Some(match first.as_deref() {
                    Some("integer") => "DECIMAL(20, 0)",
                    Some("number") => "DECIMAL(65, 30)",
                    Some("boolean") => "SIGNED",
                    _ => "CHAR",
                })
            }
            SqlDialect::MsSql { .. } => {
                if format == Some("date-time") {
                    // Seven fractional digits and an offset: naive bookmarks read as UTC.
                    return Some("DATETIMEOFFSET(7)");
                }
                Some(match first.as_deref() {
                    Some("boolean") => "BIT",
                    Some("integer") => "BIGINT",
                    Some("number") => "FLOAT",
                    _ => "NVARCHAR(MAX)",
                })
            }
            SqlDialect::ClickHouse { .. } => {
                if format == Some("date-time") {
                    // Compared through parseDateTime64BestEffort (comparison()).
                    return None;
                }
                if format == Some("uuid") {
                    return Some("UUID");
                }
                Some(match first.as_deref() {
                    Some("boolean") => "Bool",
                    // UInt64 and Int128 keys compare exactly.
                    Some("integer") => "Int256",
                    Some("number") => "Decimal(76, 30)",
                    _ => "String",
                })
            }
        }
    }

    /// A value's text inside a literal: Python's `str()`, quotes doubled; MySQL's backslashes
    /// doubled and booleans as 1 and 0.
    fn literal(&self, value: &PyValue) -> Option<String> {
        let text = match (self, value) {
            (SqlDialect::MySql | SqlDialect::MsSql { .. }, PyValue::Bool(b)) => {
                i32::from(*b).to_string()
            }
            (SqlDialect::ClickHouse { .. }, PyValue::Bool(b)) => i32::from(*b).to_string(),
            (SqlDialect::MySql | SqlDialect::ClickHouse { .. }, PyValue::Str(s)) => {
                s.replace('\\', "\\\\")
            }
            _ => value.py_str()?,
        };
        Some(text.replace('\'', "''"))
    }
}

/// `build_comparison_statement`: `col op CAST('value' AS type)`.
fn comparison(
    dialect: &SqlDialect,
    column: &str,
    value: &PyValue,
    properties: &PyValue,
    operator: &str,
) -> Result<String, SingerError> {
    let property = properties.get(column).ok_or_else(|| {
        invalid(format!(
            "There are no properties in the schema for column {column}."
        ))
    })?;
    // Python formats the value with str(): a list or dict as its repr, which we refuse.
    let text = dialect
        .literal(value)
        .ok_or_else(|| invalid(format!("A bookmark or filter of {column} is not a scalar.")))?;
    let column = dialect.compared_column(column);
    // SQL Server's Unicode literal.
    let quote = if matches!(dialect, SqlDialect::MsSql { .. }) {
        "N'"
    } else {
        "'"
    };
    if matches!(dialect, SqlDialect::ClickHouse { .. })
        && property.get("format").and_then(PyValue::as_str) == Some("date-time")
    {
        return Ok(format!(
            "{column} {operator} parseDateTime64BestEffort('{text}', 6, 'UTC')"
        ));
    }
    Ok(match dialect.cast(property) {
        Some(kind) => format!("{column} {operator} CAST({quote}{text}' AS {kind})"),
        None => format!("{column} {operator} {quote}{text}'"),
    })
}

fn predicate(name: &str) -> Result<&'static str, SingerError> {
    Ok(match name {
        "EQUALS" => "=",
        "GREATER_THAN" => ">",
        "GREATER_THAN_OR_EQUALS" => ">=",
        "LESS_THAN" => "<",
        "LESS_THAN_OR_EQUALS" => "<=",
        "NOT_EQUALS" => "!=",
        other => {
            return Err(invalid(format!(
                "'{other}' is not a valid PredicateOperator."
            )));
        }
    })
}

/// The streams to sync and how, as `process` and `sync` choose them.
pub fn plan(
    catalog: &PyValue,
    state: Option<&PyValue>,
    query: &PyValue,
    selected_streams: Option<&[String]>,
    dialect: &SqlDialect,
    fetch: Batch,
) -> Result<Vec<StreamPlan>, SingerError> {
    let mut streams: Vec<&PyValue> = catalog
        .get("streams")
        .and_then(PyValue::as_list)
        .ok_or_else(|| invalid("The catalog has no streams."))?
        .iter()
        .collect();
    if let Some(selected) = selected_streams.filter(|s| !s.is_empty()) {
        streams
            .retain(|s| text_of(s.get("tap_stream_id")).is_some_and(|id| selected.contains(&id)));
    }
    // _shuffle_streams: from the one currently syncing, then the rest in order.
    if let Some(current) = state.and_then(|s| text_of(s.get("currently_syncing"))) {
        let at = streams
            .iter()
            .position(|s| text_of(s.get("tap_stream_id")).as_deref() == Some(&current))
            .unwrap_or(0);
        streams.rotate_left(at);
    }
    let mut plans = Vec::new();
    for entry in streams {
        let metadata = entry
            .get("metadata")
            .and_then(PyValue::as_list)
            .unwrap_or_default();
        let schema_selected = entry
            .get("schema")
            .and_then(|s| s.get("selected"))
            .is_some_and(PyValue::truthy);
        let stream_selected = metadata.iter().any(|m| {
            m.get("breadcrumb")
                .and_then(PyValue::as_list)
                .is_some_and(<[PyValue]>::is_empty)
                && m.get("metadata")
                    .and_then(|d| d.get("selected"))
                    .is_some_and(PyValue::truthy)
        });
        if !(schema_selected || stream_selected) {
            continue;
        }
        plans.push(plan_stream(entry, metadata, state, query, dialect, fetch)?);
    }
    Ok(plans)
}

/// `--load_sample_data`: the first page of each named stream (whether selected or not),
/// as `load_data(stream, sample_data=True)` reads it: no bookmarks, no filters, `LIMIT` of
/// the source's fetch limit.
pub fn sample_plans(
    catalog: &PyValue,
    streams: &[String],
    dialect: &SqlDialect,
    fetch_limit: u64,
) -> Result<Vec<StreamPlan>, SingerError> {
    let entries = catalog
        .get("streams")
        .and_then(PyValue::as_list)
        .ok_or_else(|| invalid("The catalog has no streams."))?;
    let empty = PyValue::Dict(Vec::new());
    let mut plans = Vec::new();
    for id in streams {
        let entry = entries
            .iter()
            .find(|s| text_of(s.get("tap_stream_id")).as_deref() == Some(id.as_str()))
            .ok_or_else(|| invalid(format!("Stream {id} is not in the catalog.")))?;
        // A LOG_BASED stream's sample is its table's first rows, as its initial read's.
        let initial;
        let entry = if text_of(entry.get("replication_method")).as_deref() == Some("LOG_BASED") {
            let mut copy = entry.clone();
            let method = if replication_key(entry).is_empty() {
                "FULL_TABLE"
            } else {
                "INCREMENTAL"
            };
            copy.set("replication_method", PyValue::Str(method.into()));
            initial = copy;
            &initial
        } else {
            entry
        };
        let metadata = entry
            .get("metadata")
            .and_then(PyValue::as_list)
            .unwrap_or_default();
        let page = Batch {
            offset: 0,
            limit: Some(fetch_limit),
        };
        plans.push(plan_stream(entry, metadata, None, &empty, dialect, page)?);
    }
    Ok(plans)
}

/// The SQL sources' `fetch_limit`: `subbatch_fetch_limit`, else `batch_fetch_limit`, else 50,000.
pub fn fetch_limit(config: &PyValue) -> u64 {
    ["subbatch_fetch_limit", "batch_fetch_limit"]
        .iter()
        .find_map(|key| match config.get(key) {
            Some(PyValue::Int(digits)) => digits.parse::<u64>().ok().filter(|n| *n > 0),
            Some(PyValue::Float(f)) if *f >= 1.0 => Some(mage_num::f64_to_u64(*f)),
            _ => None,
        })
        .unwrap_or(50_000)
}

/// A batch's rows: `_offset` and `_limit` of the query.
#[derive(Debug, Clone, Copy, Default)]
pub struct Batch {
    pub offset: u64,
    pub limit: Option<u64>,
}

impl Batch {
    pub fn from_query(query: &PyValue) -> Batch {
        let number = |key: &str| match query.get(key) {
            Some(PyValue::Int(digits)) => digits.parse::<u64>().ok(),
            Some(PyValue::Float(f)) if *f >= 0.0 => Some(mage_num::f64_to_u64(*f)),
            _ => None,
        };
        Batch {
            offset: number("_offset").unwrap_or(0),
            limit: number("_limit"),
        }
    }
}

fn plan_stream(
    entry: &PyValue,
    metadata: &[PyValue],
    state: Option<&PyValue>,
    query: &PyValue,
    dialect: &SqlDialect,
    fetch: Batch,
) -> Result<StreamPlan, SingerError> {
    let tap_stream_id = text_of(entry.get("tap_stream_id"))
        .or_else(|| text_of(entry.get("stream")))
        .ok_or_else(|| invalid("A catalog stream has no tap_stream_id."))?;
    let method = text_of(entry.get("replication_method")).unwrap_or_default();
    if !["FULL_TABLE", "INCREMENTAL", "LOG_BASED"].contains(&method.as_str()) {
        return Err(invalid(format!("Invalid replication_method {method}")));
    }
    let stream_bookmarks = state
        .and_then(|s| s.get("bookmarks"))
        .and_then(|b| b.get(&tap_stream_id));
    let log = log_mode(&tap_stream_id, &method, stream_bookmarks, dialect)?;
    // The table is read as INCREMENTAL or FULL_TABLE in the initial read.
    let read_method = match log {
        Some(LogMode::Initial) if !replication_key(entry).is_empty() => "INCREMENTAL",
        Some(LogMode::Initial) => "FULL_TABLE",
        _ => method.as_str(),
    };
    let normalized = normalize_schema(entry.get("schema").unwrap_or(&PyValue::Null))?;
    let properties = normalized
        .get("properties")
        .cloned()
        .unwrap_or(PyValue::Dict(Vec::new()));
    let columns = selected_columns(metadata);
    let bookmark_properties: Vec<String> = match (read_method, log) {
        (_, Some(LogMode::Changes { .. })) => vec![LSN_COLUMN.into()],
        ("INCREMENTAL", _) => replication_key(entry),
        _ => Vec::new(),
    };
    let key_properties = match entry.get("key_properties") {
        Some(PyValue::List(items)) => PyValue::List(items.clone()),
        Some(PyValue::Str(s)) => PyValue::List(vec![PyValue::Str(s.clone())]),
        _ => {
            return Err(invalid(
                "key_properties must be a string or list of strings",
            ));
        }
    };
    let schema_line = SchemaLine {
        entry,
        tap_stream_id: &tap_stream_id,
        method: &method,
        normalized,
        properties: &properties,
        columns: &columns,
        logged: log.is_some(),
        bookmark_properties: &bookmark_properties,
        key_properties: &key_properties,
    }
    .dumps()?;

    let key_columns = strings(Some(&key_properties)).unwrap_or_default();
    let unique: Option<Vec<String>> = strings(entry.get("unique_constraints"));
    let order_by = order_columns(
        &bookmark_properties,
        &key_columns,
        unique.as_deref(),
        &columns,
        &properties,
    )?;
    // The bookmarks the table's read starts from (a LOG_BASED stream's initial read, as
    // INCREMENTAL, continues from its replication key's).
    let bookmarks = if read_method == "INCREMENTAL" {
        stream_bookmarks
    } else {
        None
    };
    let mut conditions = bookmark_conditions(
        entry,
        bookmarks,
        &bookmark_properties,
        unique.as_deref(),
        dialect,
        &properties,
    )?;
    for (column, value) in query.as_dict().unwrap_or_default() {
        if columns.contains(column) {
            conditions.push(comparison(dialect, column, value, &properties, "=")?);
        }
    }
    let after = keyset_after(
        query,
        &tap_stream_id,
        &bookmark_properties,
        &key_columns,
        dialect,
        &properties,
    )?;
    let mut sql = format!(
        "SELECT\n{}\nFROM {}",
        columns
            .iter()
            .map(|c| dialect.column(c))
            .collect::<Vec<_>>()
            .join("\n, "),
        dialect.table(&tap_stream_id)
    );
    let mut count_query = format!(
        "SELECT\nCOUNT(*) AS number_of_records\nFROM {}",
        dialect.table(&tap_stream_id)
    );
    // The batch's own condition is the read's alone: the count sizes the run's batches.
    let read_conditions: Vec<&String> = conditions.iter().chain(after.as_ref()).collect();
    if !read_conditions.is_empty() {
        let joined: Vec<&str> = read_conditions.iter().map(|c| c.as_str()).collect();
        let _ = write!(sql, "\nWHERE {}", joined.join(" AND "));
    }
    if !conditions.is_empty() {
        let _ = write!(count_query, "\nWHERE {}", conditions.join(" AND "));
    }
    // Python joins the query with an empty ORDER BY line.
    count_query.push('\n');
    if !order_by.is_empty() {
        let quoted: Vec<String> = order_by.iter().map(|c| dialect.column(c)).collect();
        let _ = write!(sql, "\nORDER BY {}", quoted.join(", "));
    }
    let object_columns: Vec<String> = properties
        .as_dict()
        .unwrap_or_default()
        .iter()
        .filter(|(_, p)| {
            crate::schema::types_of(p.get("type"))
                .iter()
                .any(|t| t == "object")
        })
        .map(|(name, _)| name.clone())
        .collect();
    Ok(StreamPlan {
        tap_stream_id,
        replication_method: method,
        schema_line,
        columns,
        object_columns,
        bookmark_properties,
        query: sql,
        count_query,
        limit: fetch.limit,
        // A batch that continues after a row starts there, not at an offset.
        offset: if after.is_some() { 0 } else { fetch.offset },
        total_order: !key_columns.is_empty() || unique.as_ref().is_some_and(|u| !u.is_empty()),
        offset_needs_limit: matches!(dialect, SqlDialect::MySql | SqlDialect::ClickHouse { .. }),
        offset_fetch: matches!(dialect, SqlDialect::MsSql { .. }),
        log,
        key_columns,
        render: std::sync::OnceLock::new(),
    })
}

/// `_after_line`: the last RECORD line of the batch before, from which a batch after the
/// first continues: past that row in the read's order (the replication key, then the key
/// properties), where it read at `_offset` before. A row a change moved after the batch before
/// was read then shifts no row out of this one: with the OFFSET, a row updated between two
/// batches moved to the end, the rows after it moved up one, and the row at the next boundary
/// was read by no batch, while the run's bookmark went past it. None (the batch reads at its
/// offset) for a stream without key properties, with more than one replication key column, or
/// when the row has a null in those columns.
fn keyset_after(
    query: &PyValue,
    tap_stream_id: &str,
    bookmark_properties: &[String],
    key_columns: &[String],
    dialect: &SqlDialect,
    properties: &PyValue,
) -> Result<Option<String>, SingerError> {
    let Some(line) = query.get("_after_line").and_then(PyValue::as_str) else {
        return Ok(None);
    };
    if key_columns.is_empty() || bookmark_properties.len() > 1 {
        return Ok(None);
    }
    // Every digit of a number key, as the batch before wrote it.
    let message = PyValue::parse_exact(line)?;
    if text_of(message.get("stream")).as_deref() != Some(tap_stream_id) {
        return Ok(None);
    }
    let Some(record) = message.get("record") else {
        return Ok(None);
    };
    let mut columns: Vec<&String> = Vec::new();
    for column in bookmark_properties.iter().chain(key_columns) {
        if !columns.contains(&column) {
            columns.push(column);
        }
    }
    let mut values = Vec::with_capacity(columns.len());
    for column in &columns {
        match record.get(column) {
            Some(value) if !value.is_null() => values.push(value),
            _ => return Ok(None),
        }
    }
    // (a, b, c) after (x, y, z): a > x, or a = x and b > y, or a = x and b = y and c > z.
    let mut alternatives = Vec::with_capacity(columns.len() + 1);
    for (at, column) in columns.iter().enumerate() {
        let mut terms = Vec::with_capacity(at + 1);
        for (before, value) in columns.iter().zip(&values).take(at) {
            terms.push(comparison(dialect, before, value, properties, "=")?);
        }
        terms.push(comparison(dialect, column, values[at], properties, ">")?);
        alternatives.push(format!("({})", terms.join(" AND ")));
    }
    // PostgreSQL and ClickHouse order nulls last: rows without a replication key value come
    // after the row, whose value is not null. MySQL and SQL Server order them first.
    if let (SqlDialect::Postgres { .. } | SqlDialect::ClickHouse { .. }, Some(first)) =
        (dialect, bookmark_properties.first())
        && !key_columns.contains(first)
    {
        alternatives.push(format!("{} IS NULL", dialect.compared_column(first)));
    }
    Ok(Some(format!("({})", alternatives.join(" OR "))))
}

/// `_replication_method`: how a `LOG_BASED` stream reads, from its log position; None for the
/// other methods. Without a log position it reads its table.
fn log_mode(
    tap_stream_id: &str,
    method: &str,
    stream_bookmarks: Option<&PyValue>,
    dialect: &SqlDialect,
) -> Result<Option<LogMode>, SingerError> {
    if method != "LOG_BASED" {
        return Ok(None);
    }
    if matches!(dialect, SqlDialect::ClickHouse { .. }) {
        return Err(invalid(format!(
            "Stream {tap_stream_id}: ClickHouse has no change log to read; use INCREMENTAL \
             with a replication key, or FULL_TABLE."
        )));
    }
    if matches!(dialect, SqlDialect::MsSql { .. }) {
        // The SQL Server source reads LOG_BASED streams from change data capture itself
        // and plans them as FULL_TABLE (connector-mssql singer_log).
        return Err(invalid(format!(
            "Stream {tap_stream_id}: a SQL Server LOG_BASED stream is read from change \
             data capture by the SQL Server source, not planned here."
        )));
    }
    Ok(Some(
        match stream_bookmarks.and_then(|b| b.get(LSN_COLUMN)) {
            Some(PyValue::Int(digits)) if digits.parse::<u64>().is_ok_and(|n| n > 0) => {
                LogMode::Changes {
                    after: digits.parse().expect("checked"),
                }
            }
            None | Some(PyValue::Null | PyValue::Int(_)) => LogMode::Initial,
            Some(other) => {
                return Err(invalid(format!(
                    "Stream {tap_stream_id}: the lsn bookmark {} is not a log position.",
                    other.dumps()
                )));
            }
        },
    ))
}

/// `extract_selected_columns`: the selected columns, in the metadata's order.
fn selected_columns(metadata: &[PyValue]) -> Vec<String> {
    metadata
        .iter()
        .filter_map(|m| {
            let breadcrumb = m.get("breadcrumb")?.as_list()?;
            if breadcrumb.len() != 2 || breadcrumb[0].as_str() != Some("properties") {
                return None;
            }
            let selected = m
                .get("metadata")?
                .get("selected")
                .is_some_and(PyValue::truthy);
            selected
                .then(|| breadcrumb[1].as_str().map(str::to_string))
                .flatten()
        })
        .collect()
}

/// What a stream's SCHEMA message says.
struct SchemaLine<'a> {
    entry: &'a PyValue,
    tap_stream_id: &'a str,
    method: &'a str,
    normalized: PyValue,
    properties: &'a PyValue,
    columns: &'a [String],
    /// `LOG_BASED`: the deleted-at and log position columns are added.
    logged: bool,
    bookmark_properties: &'a [String],
    key_properties: &'a PyValue,
}

impl SchemaLine<'_> {
    /// The message as the Python source writes it.
    fn dumps(self) -> Result<String, SingerError> {
        let mut selected_properties: Vec<(String, PyValue)> = self
            .columns
            .iter()
            .filter_map(|c| self.properties.get(c).map(|p| (c.clone(), p.clone())))
            .collect();
        if self.logged {
            // internal_column_schema
            selected_properties.push((
                DELETED_COLUMN.into(),
                PyValue::parse(r#"{"format": "date-time", "type": ["null", "string"]}"#)?,
            ));
            selected_properties.push((
                LSN_COLUMN.into(),
                PyValue::parse(r#"{"type": ["null", "integer"]}"#)?,
            ));
        }
        let mut schema = self.normalized;
        schema.set("properties", PyValue::Dict(selected_properties));
        let mut line: Vec<(String, PyValue)> = vec![
            ("type".into(), PyValue::Str("SCHEMA".into())),
            (
                "stream".into(),
                PyValue::Str(self.tap_stream_id.to_string()),
            ),
            ("schema".into(), schema),
            ("key_properties".into(), self.key_properties.clone()),
        ];
        if !self.bookmark_properties.is_empty() {
            line.push((
                "bookmark_properties".into(),
                PyValue::List(
                    self.bookmark_properties
                        .iter()
                        .cloned()
                        .map(PyValue::Str)
                        .collect(),
                ),
            ));
        }
        if let Some(value) = self
            .entry
            .get("disable_column_type_check")
            .filter(|v| !v.is_null())
        {
            line.push(("disable_column_type_check".into(), value.clone()));
        }
        if let Some(value) = self.entry.get("partition_keys").filter(|v| v.truthy()) {
            line.push(("partition_keys".into(), value.clone()));
        }
        line.push((
            "replication_method".into(),
            PyValue::Str(self.method.to_string()),
        ));
        for key in ["unique_conflict_method", "unique_constraints"] {
            if let Some(value) = self.entry.get(key).filter(|v| v.truthy()) {
                line.push((key.into(), value.clone()));
            }
        }
        Ok(PyValue::Dict(line).simplejson())
    }
}

/// The columns the rows are read in the order of: the bookmarks, the key, the unique
/// columns; without any, every selected column of a type that sorts.
fn order_columns(
    bookmark_properties: &[String],
    key_columns: &[String],
    unique: Option<&[String]>,
    columns: &[String],
    properties: &PyValue,
) -> Result<Vec<String>, SingerError> {
    let mut order_by: Vec<String> = Vec::new();
    for column in bookmark_properties
        .iter()
        .chain(key_columns)
        .chain(unique.into_iter().flatten())
    {
        if !order_by.contains(column) {
            order_by.push(column.clone());
        }
    }
    if !order_by.is_empty() {
        return Ok(order_by);
    }
    for column in columns {
        let Some(property) = properties.get(column) else {
            continue;
        };
        let types = property
            .get("type")
            .ok_or_else(|| invalid(format!("Column {column} has no type to order the rows by.")))?;
        if crate::schema::types_of(Some(types))
            .iter()
            .any(|t| ["boolean", "integer", "number", "string"].contains(&t.as_str()))
        {
            order_by.push(column.clone());
        }
    }
    Ok(order_by)
}

/// The conditions an incremental read starts from: each bookmark column past its value,
/// with the stream's `bookmark_property_operators`, `>` for a unique column, `>=` else.
fn bookmark_conditions(
    entry: &PyValue,
    bookmarks: Option<&PyValue>,
    bookmark_properties: &[String],
    unique: Option<&[String]>,
    dialect: &SqlDialect,
    properties: &PyValue,
) -> Result<Vec<String>, SingerError> {
    let operators = entry.get("bookmark_property_operators");
    let mut conditions = Vec::new();
    for (column, value) in bookmarks.and_then(PyValue::as_dict).unwrap_or_default() {
        if !bookmark_properties.contains(column) || value.is_null() {
            continue;
        }
        let operator = match operators.and_then(|o| o.get(column)).filter(|v| v.truthy()) {
            Some(name) => predicate(name.as_str().unwrap_or_default())?,
            None if unique.is_some_and(|u| u.contains(column)) => ">",
            None => ">=",
        };
        conditions.push(comparison(dialect, column, value, properties, operator)?);
    }
    Ok(conditions)
}

/// `_get_replication_key`: the stream's `replication_key`, else its `bookmark_properties`.
fn replication_key(entry: &PyValue) -> Vec<String> {
    match text_of(entry.get("replication_key")) {
        Some(key) => vec![key],
        None => strings(entry.get("bookmark_properties")).unwrap_or_default(),
    }
}

/// How many rows each stream wrote.
pub type Counts = Vec<(String, u64)>;

/// A log line: its level, message and tags.
pub type Log<'a> = &'a mut dyn FnMut(&str, &str, PyValue);

/// Lines buffered before a write.
const FLUSH_BYTES: usize = 1 << 20;

/// A database's side of a sync: sessions, and the rows of a batch.
pub trait SourceSession {
    /// Opens a session, or a new one after a lost one.
    fn open(&mut self) -> Result<(), SingerError>;
    /// Writes the lines of the stream's batch past its first `rows.read()` rows.
    fn read(&mut self, stream: &StreamPlan, rows: &mut RowLines<'_>) -> Result<(), SingerError>;
    /// Calls the source tried again inside its last read (throttling, a lost answer), as a
    /// line the sync logs after the read; none by default.
    fn retried(&mut self) -> Option<String> {
        None
    }
    /// `LOG_BASED`, after the initial read: the position the next sync reads the log after.
    fn log_position(&mut self, stream: &StreamPlan) -> Result<u64, SingerError> {
        Err(invalid(format!(
            "Stream {}: this source does not read a log.",
            stream.tap_stream_id
        )))
    }
    /// `LOG_BASED`: writes a row for each change of the stream after `after`, up to where
    /// the log ended when the read began.
    fn read_changes(
        &mut self,
        stream: &StreamPlan,
        after: u64,
        rows: &mut RowLines<'_>,
        log: Log<'_>,
    ) -> Result<(), SingerError> {
        let _ = (after, rows, log);
        Err(invalid(format!(
            "Stream {}: this source does not read a log.",
            stream.tap_stream_id
        )))
    }
}

/// The lines of a batch's rows, written in blocks: `read` counts the rows whose lines are
/// written, so a read cut short continues after them.
pub struct RowLines<'a> {
    stream: &'a StreamPlan,
    out: &'a mut dyn std::io::Write,
    read: u64,
    buffered: u64,
    lines: String,
    /// The log position of the last change whose lines are written, and of the last one
    /// buffered (`LOG_BASED` changes).
    written_lsn: Option<u64>,
    buffered_lsn: Option<u64>,
}

impl RowLines<'_> {
    /// Rows whose lines are written.
    pub fn read(&self) -> u64 {
        self.read
    }

    /// The number of the next row in the batch, from 1.
    pub fn next_row(&self) -> u64 {
        self.read + self.buffered + 1
    }

    /// The log position of the last change whose lines are written.
    pub fn written_lsn(&self) -> Option<u64> {
        self.written_lsn
    }

    /// A row's values, in the stream's column order.
    pub fn row(&mut self, values: Vec<PyValue>) -> Result<(), SingerError> {
        if matches!(self.stream.log, Some(LogMode::Changes { .. }))
            && let Some(PyValue::Int(lsn)) = values.last()
        {
            self.buffered_lsn = lsn.parse().ok();
        }
        self.stream.row_lines(values, &mut self.lines);
        self.buffered += 1;
        if self.lines.len() >= FLUSH_BYTES {
            self.write()?;
        }
        Ok(())
    }

    /// A row's values, or the index of the column a value failed in.
    pub fn row_or_column(
        &mut self,
        values: Result<Vec<PyValue>, (usize, SingerError)>,
    ) -> Result<(), SingerError> {
        match values {
            Ok(values) => self.row(values),
            Err((index, e)) => {
                let column = self.stream.columns.get(index).map_or("?", String::as_str);
                Err(invalid(format!(
                    "Stream {}, row {}: column {column}: {e}",
                    self.stream.tap_stream_id,
                    self.next_row()
                )))
            }
        }
    }

    /// `LOG_BASED`: a STATE line of the stream's log position, after the lines buffered. A
    /// read that found no change of the stream still moves its bookmark past the log it
    /// read, so the next sync does not read that log again.
    pub fn bookmark(&mut self, position: u64) {
        let render = self.stream.render.get_or_init(|| Render::new(self.stream));
        self.lines.push_str(&render.state);
        let _ = writeln!(self.lines, "\"{LSN_COLUMN}\": {position}}}}}}}}}");
        self.buffered_lsn = Some(position);
    }

    /// Writes the buffered lines.
    pub fn write(&mut self) -> Result<(), SingerError> {
        self.out
            .write_all(self.lines.as_bytes())
            .and_then(|()| self.out.flush())
            .map_err(|e| invalid(format!("writing the lines: {e}")))?;
        self.lines.clear();
        self.read += self.buffered;
        self.buffered = 0;
        if self.buffered_lsn.is_some() {
            self.written_lsn = self.buffered_lsn;
        }
        Ok(())
    }
}

/// Opens a session, retrying a lost connection or a server that is not up yet.
fn open(
    session: &mut dyn SourceSession,
    policy: crate::RetryPolicy,
    log: Log<'_>,
    sleep: &dyn Fn(std::time::Duration),
) -> Result<(), SingerError> {
    let mut attempt = 0u32;
    loop {
        match session.open() {
            Ok(()) => return Ok(()),
            Err(error) if error.is_retryable() && attempt < policy.retries => {
                attempt += 1;
                let wait = policy.wait(attempt);
                log(
                    "WARNING",
                    &format!(
                        "Connecting failed and is tried again in {:.1} s (retry {attempt} of \
                         {}): {error}",
                        wait.as_secs_f64(),
                        policy.retries
                    ),
                    PyValue::Dict(vec![("retry".into(), PyValue::Int(attempt.to_string()))]),
                );
                sleep(wait);
            }
            Err(error) => return Err(error),
        }
    }
}

/// Syncs the planned streams: their SCHEMA, RECORD and STATE lines into `out`, with the
/// Python source's log lines. A lost connection (or a server restarting) is retried after a
/// pause that doubles; a read cut short continues after its last written row when the rows'
/// order is total, and fails when it is not.
/// `--load_sample_data`: each plan's rows as the records a sync writes (read through the
/// same lines), by stream, in the plans' order.
pub fn sample(
    plans: &[StreamPlan],
    session: &mut dyn SourceSession,
    log: Log<'_>,
    policy: crate::RetryPolicy,
    sleep: &dyn Fn(std::time::Duration),
) -> Result<Vec<(String, Vec<PyValue>)>, SingerError> {
    let mut out: Vec<u8> = Vec::new();
    sync(plans, session, &mut out, log, policy, sleep)?;
    let mut samples: Vec<(String, Vec<PyValue>)> = plans
        .iter()
        .map(|p| (p.tap_stream_id.clone(), Vec::new()))
        .collect();
    let text = String::from_utf8(out).map_err(|e| invalid(format!("the rows: {e}")))?;
    for line in text.lines() {
        if !line.starts_with(r#"{"type": "RECORD""#) {
            continue;
        }
        let message = PyValue::parse(line)?;
        let stream = text_of(message.get("stream")).unwrap_or_default();
        if let Some((_, records)) = samples.iter_mut().find(|(id, _)| *id == stream)
            && let Some(record) = message.take("record")
        {
            records.push(record);
        }
    }
    Ok(samples)
}

pub fn sync(
    plans: &[StreamPlan],
    session: &mut dyn SourceSession,
    out: &mut dyn std::io::Write,
    log: Log<'_>,
    policy: crate::RetryPolicy,
    sleep: &dyn Fn(std::time::Duration),
) -> Result<Counts, SingerError> {
    open(session, policy, log, sleep)?;
    let mut counts = Vec::new();
    for stream in plans {
        out.write_all(format!("{}\n", stream.schema_line).as_bytes())
            .map_err(|e| invalid(format!("writing the lines: {e}")))?;
        log(
            "INFO",
            &format!("Load data for stream {} started.", stream.tap_stream_id),
            PyValue::Dict(vec![
                ("query".into(), PyValue::Str(stream.batch_query())),
                ("stream".into(), PyValue::Str(stream.tap_stream_id.clone())),
            ]),
        );
        let started = std::time::Instant::now();
        let mut read = 0u64;
        let mut attempt = 0u32;
        // LOG_BASED changes: a read cut short continues after the last change written.
        let mut after = match stream.log {
            Some(LogMode::Changes { after }) => Some(after),
            _ => None,
        };
        loop {
            let mut rows = RowLines {
                stream,
                out: &mut *out,
                read,
                buffered: 0,
                lines: String::with_capacity(FLUSH_BYTES + 64 * 1024),
                written_lsn: None,
                buffered_lsn: None,
            };
            let result = match after {
                Some(position) => session.read_changes(stream, position, &mut rows, log),
                None => session.read(stream, &mut rows),
            }
            .and_then(|()| rows.write());
            read = rows.read;
            if let Some(note) = session.retried() {
                log(
                    "WARNING",
                    &format!("Reading stream {}: {note}", stream.tap_stream_id),
                    PyValue::Dict(vec![(
                        "stream".into(),
                        PyValue::Str(stream.tap_stream_id.clone()),
                    )]),
                );
            }
            if let (Some(position), Some(written)) = (after, rows.written_lsn) {
                after = Some(position.max(written));
            }
            match result {
                Ok(()) => break,
                Err(error) if error.is_retryable() && attempt < policy.retries => {
                    if read > 0 && !stream.total_order && after.is_none() {
                        return Err(invalid(format!(
                            "{error} (after {read} rows of {}, whose rows have no key to \
                             continue from: run the batch again)",
                            stream.tap_stream_id
                        )));
                    }
                    attempt += 1;
                    let wait = policy.wait(attempt);
                    log(
                        "WARNING",
                        &format!(
                            "Reading stream {} failed after {read} rows and continues in \
                             {:.1} s (retry {attempt} of {}): {error}",
                            stream.tap_stream_id,
                            wait.as_secs_f64(),
                            policy.retries
                        ),
                        PyValue::Dict(vec![
                            ("retry".into(), PyValue::Int(attempt.to_string())),
                            ("stream".into(), PyValue::Str(stream.tap_stream_id.clone())),
                        ]),
                    );
                    sleep(wait);
                    open(session, policy, log, sleep)?;
                }
                Err(error) if error.is_retryable() && attempt > 0 => {
                    return Err(invalid(format!(
                        "{error} (still failing after {attempt} retries; MAGE_SINGER_RETRIES \
                         sets how many)"
                    )));
                }
                Err(error) => return Err(error),
            }
        }
        if stream.log == Some(LogMode::Initial) && stream.limit.is_none() {
            // `_after_load_data`: the table is read; the next sync reads the log after
            // this position (a batch with _limit leaves it to the next sync, as Python).
            let position = session.log_position(stream)?;
            let mut line = String::from(r#"{"type": "STATE", "value": {"bookmarks": {"#);
            PyValue::Str(stream.tap_stream_id.clone()).simplejson_into(&mut line);
            let _ = write!(line, r#": {{"{LSN_COLUMN}": {position}}}}}}}}}"#);
            line.push('\n');
            out.write_all(line.as_bytes())
                .map_err(|e| invalid(format!("writing the lines: {e}")))?;
        }
        let seconds = started.elapsed().as_secs_f64();
        log(
            "INFO",
            &format!("Load data for stream {} completed.", stream.tap_stream_id),
            PyValue::Dict(vec![
                ("records".into(), PyValue::Int(read.to_string())),
                (
                    "rows_per_second".into(),
                    PyValue::Int(((read as f64) / seconds.max(1e-6)).round().to_string()),
                ),
                ("stream".into(), PyValue::Str(stream.tap_stream_id.clone())),
            ]),
        );
        counts.push((stream.tap_stream_id.clone(), read));
    }
    Ok(counts)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn plans_match_the_python_source() {
        check_plans(
            include_str!("../tests/golden/source_plans.json"),
            &SqlDialect::Postgres {
                schema: "shop".into(),
            },
        );
    }

    #[test]
    fn mysql_plans_match_the_python_source() {
        check_plans(
            include_str!("../tests/golden/source_plans_mysql.json"),
            &SqlDialect::MySql,
        );
    }

    fn check_plans(fixture: &str, dialect: &SqlDialect) {
        // Read with PyValue: key order matters in the lines, and serde_json sorts keys.
        let scenarios = PyValue::parse(fixture).unwrap();
        for (name, scenario) in scenarios.as_dict().unwrap() {
            let catalog = scenario.get("catalog").unwrap().clone();
            let state = scenario.get("state").filter(|s| !s.is_null()).cloned();
            let query = scenario.get("query").unwrap().clone();
            let selected: Option<Vec<String>> = scenario.get("selected").and_then(|s| {
                s.as_list()
                    .map(|a| a.iter().map(|v| v.as_str().unwrap().to_string()).collect())
            });
            let result = plan(
                &catalog,
                state.as_ref(),
                &query,
                selected.as_deref(),
                dialect,
                Batch::from_query(&query),
            );
            if let Some(error) = scenario.get("error").and_then(PyValue::as_str) {
                assert!(result.is_err(), "{name}: Python failed with {error}");
                continue;
            }
            let plans = result.unwrap_or_else(|e| panic!("{name}: {e}"));
            let lines: Vec<&str> = scenario
                .get("lines")
                .and_then(PyValue::as_list)
                .unwrap()
                .iter()
                .map(|l| l.as_str().unwrap())
                .filter(|l| l.starts_with(r#"{"type": "SCHEMA""#))
                .collect();
            let ours: Vec<&str> = plans.iter().map(|p| p.schema_line.as_str()).collect();
            assert_eq!(ours, lines, "{name}: SCHEMA lines");
            let queries: Vec<&str> = scenario
                .get("queries")
                .and_then(PyValue::as_list)
                .unwrap()
                .iter()
                .map(|q| q.as_str().unwrap())
                .collect();
            assert_eq!(plans.len(), queries.len(), "{name}");
            for (plan, python) in plans.iter().zip(queries) {
                // MySQL: Python named the table bare, which failed on names that need
                // quotes; ours is in backticks.
                let python = match dialect {
                    SqlDialect::MySql => {
                        let table = &plan.tap_stream_id;
                        python.replacen(&format!("FROM {table}\n"), &format!("FROM `{table}`\n"), 1)
                    }
                    SqlDialect::Postgres { .. }
                    | SqlDialect::MsSql { .. }
                    | SqlDialect::ClickHouse { .. } => python.to_string(),
                };
                // Python's first page: the query, then its LIMIT line.
                let (body, limit) = python.rsplit_once('\n').unwrap();
                assert_eq!(plan.query, body.trim_end_matches('\n'), "{name}: query");
                assert!(limit.starts_with("LIMIT "), "{name}");
                let python_offset: u64 = limit.rsplit(' ').next().unwrap().parse().unwrap();
                assert_eq!(plan.offset, python_offset, "{name}: offset");
                if let Some(our_limit) = plan.limit {
                    assert_eq!(
                        format!("LIMIT {our_limit} OFFSET {}", plan.offset),
                        limit,
                        "{name}: limit"
                    );
                }
            }
        }
    }

    #[test]
    fn rows_become_records_and_states() {
        let plan = StreamPlan {
            tap_stream_id: "orders".into(),
            replication_method: "INCREMENTAL".into(),
            schema_line: String::new(),
            columns: vec!["id".into(), "doc".into(), "at".into()],
            object_columns: vec!["doc".into()],
            bookmark_properties: vec!["at".into()],
            query: String::new(),
            count_query: String::new(),
            limit: None,
            offset: 0,
            total_order: true,
            offset_needs_limit: false,
            offset_fetch: false,
            log: None,
            key_columns: Vec::new(),
            render: std::sync::OnceLock::new(),
        };
        let mut out = String::new();
        plan.row_lines(
            vec![
                PyValue::Int("1".into()),
                PyValue::Str("{\"a\": 1}".into()),
                PyValue::Str("2026-01-02T03:04:05".into()),
            ],
            &mut out,
        );
        assert_eq!(
            out,
            "{\"type\": \"RECORD\", \"stream\": \"orders\", \"record\": {\"id\": 1, \"doc\": {\"a\": 1}, \"at\": \"2026-01-02T03:04:05\"}}\n\
             {\"type\": \"STATE\", \"value\": {\"bookmarks\": {\"orders\": {\"at\": \"2026-01-02T03:04:05\"}}}}\n"
        );
    }

    #[test]
    fn a_batch_continues_after_the_last_row_of_the_one_before() {
        let catalog = PyValue::parse(
            r#"{"streams": [{"tap_stream_id": "orders", "replication_method": "INCREMENTAL",
            "replication_key": "at", "key_properties": ["id"], "schema": {"properties": {"id": {"type": ["integer"]},
            "at": {"type": ["null", "string"], "format": "date-time"}}},
            "metadata": [{"breadcrumb": [], "metadata": {"selected": true}},
            {"breadcrumb": ["properties", "id"], "metadata": {"selected": true}},
            {"breadcrumb": ["properties", "at"], "metadata": {"selected": true}}]}]}"#,
        )
        .unwrap();
        let state =
            PyValue::parse(r#"{"bookmarks": {"orders": {"at": "2024-01-01T00:00:00+00:00"}}}"#)
                .unwrap();
        let batch = Batch {
            limit: Some(3),
            offset: 3,
        };
        let planned = |dialect: &SqlDialect, line: &str| {
            let query = PyValue::Dict(vec![("_after_line".into(), PyValue::Str(line.into()))]);
            plan(&catalog, Some(&state), &query, None, dialect, batch)
                .unwrap()
                .remove(0)
        };
        let after = r#"{"type": "RECORD", "stream": "orders", "record": {"id": 7, "at": "2024-01-02T00:00:00+00:00"}}"#;
        let postgres = SqlDialect::Postgres { schema: "s".into() };
        let stream = planned(&postgres, after);
        assert!(
            stream.query.ends_with(
                "AND ((\"at\" > '2024-01-02T00:00:00+00:00') OR (\"at\" = '2024-01-02T00:00:00+00:00' \
                 AND \"id\" > CAST('7' AS BIGINT)) OR \"at\" IS NULL)\nORDER BY \"at\", \"id\""
            ),
            "{}",
            stream.query
        );
        assert_eq!(stream.offset, 0);
        assert!(stream.batch_query().ends_with("\nLIMIT 3 OFFSET 0"));
        // The count is the run's: without the batch's condition.
        assert!(!stream.count_query.contains("IS NULL"));
        // MySQL orders nulls first: they were read before the row.
        let mysql = planned(&SqlDialect::MySql, after);
        assert!(!mysql.query.contains("IS NULL"), "{}", mysql.query);
        assert!(mysql.query.contains("(`at` = "), "{}", mysql.query);
        // A null in the row, another stream's row, or no line: the batch's offset.
        for line in [
            r#"{"type": "RECORD", "stream": "orders", "record": {"id": 7, "at": null}}"#,
            r#"{"type": "RECORD", "stream": "other", "record": {"id": 7, "at": "2024-01-02"}}"#,
        ] {
            let stream = planned(&postgres, line);
            assert_eq!(stream.offset, 3, "{line}");
            assert!(!stream.query.contains("\"id\" >"), "{line}");
        }
    }

    #[test]
    fn clickhouse_queries_quote_compare_and_page_as_it_accepts() {
        let catalog = PyValue::parse(
            r#"{"streams": [{"tap_stream_id": "or`ders", "replication_method": "INCREMENTAL",
            "replication_key": "at", "key_properties": ["id"], "schema": {"properties": {"id": {"type": ["integer"]},
            "at": {"type": ["null", "string"], "format": "date-time"},
            "name": {"type": ["null", "string"]}, "paid": {"type": ["null", "boolean"]}}},
            "metadata": [{"breadcrumb": [], "metadata": {"selected": true}},
            {"breadcrumb": ["properties", "id"], "metadata": {"selected": true}},
            {"breadcrumb": ["properties", "at"], "metadata": {"selected": true}},
            {"breadcrumb": ["properties", "name"], "metadata": {"selected": true}},
            {"breadcrumb": ["properties", "paid"], "metadata": {"selected": true}}]}]}"#,
        )
        .unwrap();
        let state =
            PyValue::parse(r#"{"bookmarks": {"or`ders": {"at": "2026-01-02T03:04:05.5+00:00"}}}"#)
                .unwrap();
        let dialect = SqlDialect::ClickHouse {
            database: "sales".into(),
        };
        let query = PyValue::parse(r#"{"name": "it's \\ ñ", "paid": true}"#).unwrap();
        let plans = plan(
            &catalog,
            Some(&state),
            &query,
            None,
            &dialect,
            Batch {
                limit: Some(10),
                offset: 0,
            },
        )
        .unwrap();
        let stream = &plans[0];
        // CAST refuses an ISO time with an offset; parseDateTime64BestEffort reads it.
        assert_eq!(
            stream.query,
            "SELECT\n`id`\n, `at`\n, `name`\n, `paid`\nFROM `sales`.`or\\`ders`\nWHERE \
             `at` >= parseDateTime64BestEffort('2026-01-02T03:04:05.5+00:00', 6, 'UTC') AND \
             `name` = CAST('it''s \\\\ ñ' AS String) AND `paid` = CAST('1' AS Bool)\nORDER BY \
             `at`, `id`"
        );
        assert!(stream.batch_query_after(4).ends_with("\nLIMIT 6 OFFSET 4"));
        let mut all = stream.clone();
        all.limit = None;
        assert!(
            all.batch_query_after(4)
                .ends_with("\nLIMIT 18446744073709551615 OFFSET 4")
        );
    }

    #[test]
    fn sql_server_queries_quote_cast_and_page_as_it_accepts() {
        let catalog = PyValue::parse(
            r#"{"streams": [{"tap_stream_id": "or]ders", "replication_method": "INCREMENTAL",
            "replication_key": "at", "key_properties": ["id"], "schema": {"properties": {"id": {"type": ["integer"]},
            "at": {"type": ["null", "string"], "format": "date-time"},
            "name": {"type": ["null", "string"]}, "paid": {"type": ["null", "boolean"]}}},
            "metadata": [{"breadcrumb": [], "metadata": {"selected": true}},
            {"breadcrumb": ["properties", "id"], "metadata": {"selected": true}},
            {"breadcrumb": ["properties", "at"], "metadata": {"selected": true}},
            {"breadcrumb": ["properties", "name"], "metadata": {"selected": true}},
            {"breadcrumb": ["properties", "paid"], "metadata": {"selected": true}}]}]}"#,
        )
        .unwrap();
        let state =
            PyValue::parse(r#"{"bookmarks": {"or]ders": {"at": "2026-01-02T03:04:05.5"}}}"#)
                .unwrap();
        let dialect = SqlDialect::MsSql {
            schema: "dbo".into(),
        };
        let query = PyValue::parse(r#"{"name": "it's ñ", "paid": true}"#).unwrap();
        let plans = plan(
            &catalog,
            Some(&state),
            &query,
            None,
            &dialect,
            Batch {
                limit: Some(10),
                offset: 0,
            },
        )
        .unwrap();
        let stream = &plans[0];
        assert_eq!(
            stream.query,
            "SELECT\n[id]\n, [at]\n, [name]\n, [paid]\nFROM [dbo].[or]]ders]\nWHERE \
             [at] >= CAST(N'2026-01-02T03:04:05.5' AS DATETIMEOFFSET(7)) AND [name] = \
             CAST(N'it''s ñ' AS NVARCHAR(MAX)) AND [paid] = CAST(N'1' AS BIT)\nORDER BY [at], [id]"
        );
        assert!(
            stream
                .batch_query_after(4)
                .ends_with("\nOFFSET 4 ROWS FETCH NEXT 6 ROWS ONLY")
        );
        // Rows without an order are paged with one SQL Server accepts.
        let mut unordered = stream.clone();
        unordered.query = "SELECT\n[id]\nFROM [dbo].[t]".into();
        unordered.limit = None;
        assert_eq!(
            unordered.batch_query_after(0),
            "SELECT\n[id]\nFROM [dbo].[t]"
        );
        assert_eq!(
            unordered.batch_query_after(3),
            "SELECT\n[id]\nFROM [dbo].[t]\nORDER BY (SELECT NULL)\nOFFSET 3 ROWS"
        );
        let log_based = PyValue::parse(
            &catalog
                .dumps()
                .replace(r#""INCREMENTAL""#, r#""LOG_BASED""#),
        )
        .unwrap();
        let refused = plan(
            &log_based,
            None,
            &PyValue::Dict(Vec::new()),
            None,
            &dialect,
            Batch::default(),
        );
        assert!(
            refused
                .unwrap_err()
                .to_string()
                .contains("SQL Server source")
        );
    }

    #[test]
    fn log_based_streams_read_their_table_then_the_log() {
        let catalog = |key: &str| {
            PyValue::parse(&format!(
                r#"{{"streams": [{{"tap_stream_id": "t", "replication_method": "LOG_BASED", {key}
                "key_properties": ["id"], "schema": {{"properties": {{"id": {{"type": ["integer"]}},
                "at": {{"type": ["null", "string"], "format": "date-time"}}}}}},
                "metadata": [{{"breadcrumb": [], "metadata": {{"selected": true}}}},
                {{"breadcrumb": ["properties", "id"], "metadata": {{"selected": true}}}},
                {{"breadcrumb": ["properties", "at"], "metadata": {{"selected": true}}}}]}}]}}"#
            ))
            .unwrap()
        };
        let postgres = SqlDialect::Postgres { schema: "s".into() };
        let empty = PyValue::Dict(Vec::new());
        let one = |catalog: &PyValue, state: Option<&str>, dialect: &SqlDialect| {
            let state = state.map(|s| PyValue::parse(s).unwrap());
            plan(
                catalog,
                state.as_ref(),
                &empty,
                None,
                dialect,
                Batch::default(),
            )
            .map(|mut plans| plans.remove(0))
        };
        let initial = one(&catalog(""), None, &postgres).unwrap();
        assert_eq!(initial.log, Some(LogMode::Initial));
        assert!(initial.bookmark_properties.is_empty());
        assert!(initial.schema_line.contains(
            r#""_mage_deleted_at": {"format": "date-time", "type": ["null", "string"]}, "lsn": {"type": ["null", "integer"]}}"#
        ));
        assert_eq!(
            initial.record_columns(),
            ["id", "at", "_mage_deleted_at", "lsn"]
        );
        let mut line = String::new();
        initial.row_lines(vec![PyValue::Int("1".into()), PyValue::Null], &mut line);
        assert_eq!(
            line,
            r#"{"type": "RECORD", "stream": "t", "record": {"id": 1, "at": null, "_mage_deleted_at": null, "lsn": null}}"#.to_string() + "\n"
        );
        // A replication key: the initial read is INCREMENTAL, from its bookmark.
        let keyed = one(
            &catalog(r#""replication_key": "at","#),
            Some(r#"{"bookmarks": {"t": {"at": "2026-01-01"}}}"#),
            &postgres,
        )
        .unwrap();
        assert_eq!(keyed.log, Some(LogMode::Initial));
        assert_eq!(keyed.bookmark_properties, ["at"]);
        assert!(
            keyed.query.contains("WHERE \"at\" >= '2026-01-01'"),
            "{}",
            keyed.query
        );
        let changes = one(
            &catalog(""),
            Some(r#"{"bookmarks": {"t": {"lsn": 4096, "at": "x"}}}"#),
            &postgres,
        )
        .unwrap();
        assert_eq!(changes.log, Some(LogMode::Changes { after: 4096 }));
        assert_eq!(changes.bookmark_properties, ["lsn"]);
        assert!(
            changes
                .schema_line
                .contains(r#""bookmark_properties": ["lsn"]"#)
        );
        let zero = one(
            &catalog(""),
            Some(r#"{"bookmarks": {"t": {"lsn": 0}}}"#),
            &postgres,
        );
        assert_eq!(zero.unwrap().log, Some(LogMode::Initial));
        let text = one(
            &catalog(""),
            Some(r#"{"bookmarks": {"t": {"lsn": "0/16"}}}"#),
            &postgres,
        );
        assert!(text.unwrap_err().to_string().contains("not a log position"));
        // MySQL reads its binary log the same way (I-835); SQL Server's change data capture
        // is read by its source, outside the planner (I-842).
        let mysql = one(
            &catalog(""),
            Some(r#"{"bookmarks": {"t": {"lsn": 51539607556}}}"#),
            &SqlDialect::MySql,
        )
        .unwrap();
        assert_eq!(
            mysql.log,
            Some(LogMode::Changes {
                after: (12 << 32) + 4
            })
        );
        let mssql = one(
            &catalog(""),
            None,
            &SqlDialect::MsSql {
                schema: "dbo".into(),
            },
        );
        assert!(
            mssql
                .unwrap_err()
                .to_string()
                .contains("read from change data capture by the SQL Server source")
        );
        // A bookmark line moves the stream past the log read, with no change written.
        let plan = changes;
        let mut out: Vec<u8> = Vec::new();
        let mut rows = RowLines {
            stream: &plan,
            out: &mut out,
            read: 0,
            buffered: 0,
            lines: String::new(),
            written_lsn: None,
            buffered_lsn: None,
        };
        rows.bookmark(8192);
        rows.write().unwrap();
        assert_eq!(rows.written_lsn(), Some(8192));
        assert_eq!(rows.read(), 0);
        let line = String::from_utf8(out).unwrap();
        assert_eq!(
            line,
            "{\"type\": \"STATE\", \"value\": {\"bookmarks\": {\"t\": {\"lsn\": 8192}}}}\n"
        );
        PyValue::parse(line.trim()).unwrap();
    }
}
