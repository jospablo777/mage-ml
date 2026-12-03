//! A SQL source's sync as MageML's Python sources run it (`sources/base.py` `process`,
//! `sync`, `process_stream`, `sync_stream`, `write_records`; `sources/sql/base.py`
//! `__fetch_rows`), for PostgreSQL: which streams, in which order, their SCHEMA lines, the
//! query of each, and the RECORD and STATE lines of each row.
//!
//! Python's paging (`LIMIT fetch_limit OFFSET n` pages, a second between them) becomes one
//! query over the batch (`_offset`, `_limit`), which reads the same rows when the order is
//! total and each row once when it is not.

use crate::{PyValue, SingerError};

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
        Render {
            record: format!(r#"{{"type": "RECORD", "stream": {stream}, "record": {{"#),
            keys: plan
                .columns
                .iter()
                .enumerate()
                .map(|(i, c)| key(i, c))
                .collect(),
            objects: plan
                .columns
                .iter()
                .map(|c| plan.object_columns.contains(c))
                .collect(),
            state: format!(r#"{{"type": "STATE", "value": {{"bookmarks": {{{stream}: {{"#),
            bookmarks: plan
                .bookmark_properties
                .iter()
                .enumerate()
                .map(|(i, b)| (key(i, b), plan.columns.iter().position(|c| c == b)))
                .collect(),
        }
    }
}

impl StreamPlan {
    /// The query of the batch: one LIMIT for all its rows.
    pub fn batch_query(&self) -> String {
        self.batch_query_after(0)
    }

    /// The batch's query past its first `read` rows, to continue a read cut short.
    pub fn batch_query_after(&self, read: u64) -> String {
        let mut query = self.query.clone();
        let offset = self.offset + read;
        if let Some(limit) = self.limit {
            query.push_str(&format!("\nLIMIT {}", limit.saturating_sub(read)));
        } else if offset > 0 && self.offset_needs_limit {
            // MySQL's own words for no limit.
            query.push_str("\nLIMIT 18446744073709551615");
        }
        if offset > 0 || self.limit.is_some() {
            query.push_str(&format!(" OFFSET {offset}"));
        }
        query
    }

    /// A RECORD line for a row's values (in `columns` order), and its STATE line when the
    /// stream keeps bookmarks.
    pub fn row_lines(&self, values: Vec<PyValue>, out: &mut String) {
        let render = self.render.get_or_init(|| Render::new(self));
        let mut values = values;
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
}

impl SqlDialect {
    /// A table: `"schema"."table"`, or `` `table` `` in MySQL (Python wrote it bare, which
    /// failed on names that need quotes).
    fn table(&self, table: &str) -> String {
        match self {
            SqlDialect::Postgres { schema } => format!("\"{schema}\".\"{table}\""),
            SqlDialect::MySql => format!("`{}`", table.replace('`', "``")),
        }
    }

    /// A column in the select list and ORDER BY (`update_column_names`).
    fn column(&self, column: &str) -> String {
        match self {
            SqlDialect::Postgres { .. } => format!("\"{column}\""),
            SqlDialect::MySql => self.compared_column(column),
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
        }
    }

    /// A value's text inside a literal: Python's str(), quotes doubled; MySQL's backslashes
    /// doubled and booleans as 1 and 0.
    fn literal(&self, value: &PyValue) -> Option<String> {
        let text = match (self, value) {
            (SqlDialect::MySql, PyValue::Bool(b)) => i32::from(*b).to_string(),
            (SqlDialect::MySql, PyValue::Str(s)) => s.replace('\\', "\\\\"),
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
    Ok(match dialect.cast(property) {
        Some(kind) => format!("{column} {operator} CAST('{text}' AS {kind})"),
        None => format!("{column} {operator} '{text}'"),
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

/// Why a stream must run on the Python source; None when the Rust one runs it.
pub fn needs_python(entry: &PyValue) -> Option<&'static str> {
    if entry.get("replication_method").and_then(PyValue::as_str) == Some("LOG_BASED") {
        return Some("LOG_BASED streams read the write-ahead log");
    }
    None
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
        if let Some(why) = needs_python(entry) {
            return Err(invalid(format!(
                "Run this stream with the Python source: {why}."
            )));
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
        if let Some(why) = needs_python(entry) {
            return Err(invalid(format!(
                "Run this stream with the Python source: {why}."
            )));
        }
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

/// The SQL sources' `fetch_limit`: subbatch_fetch_limit, else batch_fetch_limit, else 50,000.
pub fn fetch_limit(config: &PyValue) -> u64 {
    ["subbatch_fetch_limit", "batch_fetch_limit"]
        .iter()
        .filter_map(|key| match config.get(key) {
            Some(PyValue::Int(digits)) => digits.parse::<u64>().ok().filter(|n| *n > 0),
            Some(PyValue::Float(f)) if *f >= 1.0 => Some(*f as u64),
            _ => None,
        })
        .next()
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
            Some(PyValue::Float(f)) if *f >= 0.0 => Some(*f as u64),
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
    let normalized = normalize_schema(entry.get("schema").unwrap_or(&PyValue::Null))?;
    let properties = normalized
        .get("properties")
        .cloned()
        .unwrap_or(PyValue::Dict(Vec::new()));
    // extract_selected_columns: in the metadata's order.
    let columns: Vec<String> = metadata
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
        .collect();
    let selected_properties: Vec<(String, PyValue)> = columns
        .iter()
        .filter_map(|c| properties.get(c).map(|p| (c.clone(), p.clone())))
        .collect();
    let mut schema = normalized.clone();
    schema.set("properties", PyValue::Dict(selected_properties));
    let bookmark_properties: Vec<String> = if method == "INCREMENTAL" {
        match text_of(entry.get("replication_key")) {
            Some(key) => vec![key],
            None => strings(entry.get("bookmark_properties")).unwrap_or_default(),
        }
    } else {
        Vec::new()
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
    let mut line: Vec<(String, PyValue)> = vec![
        ("type".into(), PyValue::Str("SCHEMA".into())),
        ("stream".into(), PyValue::Str(tap_stream_id.clone())),
        ("schema".into(), schema),
        ("key_properties".into(), key_properties.clone()),
    ];
    if !bookmark_properties.is_empty() {
        line.push((
            "bookmark_properties".into(),
            PyValue::List(
                bookmark_properties
                    .iter()
                    .cloned()
                    .map(PyValue::Str)
                    .collect(),
            ),
        ));
    }
    if let Some(value) = entry
        .get("disable_column_type_check")
        .filter(|v| !v.is_null())
    {
        line.push(("disable_column_type_check".into(), value.clone()));
    }
    for key in ["partition_keys"] {
        if let Some(value) = entry.get(key).filter(|v| v.truthy()) {
            line.push((key.into(), value.clone()));
        }
    }
    line.push(("replication_method".into(), PyValue::Str(method.clone())));
    for key in ["unique_conflict_method", "unique_constraints"] {
        if let Some(value) = entry.get(key).filter(|v| v.truthy()) {
            line.push((key.into(), value.clone()));
        }
    }
    let schema_line = PyValue::Dict(line).simplejson();

    let key_columns = strings(Some(&key_properties)).unwrap_or_default();
    let unique: Option<Vec<String>> = strings(entry.get("unique_constraints"));
    let mut order_by: Vec<String> = Vec::new();
    for column in bookmark_properties
        .iter()
        .chain(&key_columns)
        .chain(unique.iter().flatten())
    {
        if !order_by.contains(column) {
            order_by.push(column.clone());
        }
    }
    let full_properties = normalize_schema(entry.get("schema").unwrap_or(&PyValue::Null))?
        .get("properties")
        .cloned()
        .unwrap_or(PyValue::Dict(Vec::new()));
    if order_by.is_empty() {
        for column in &columns {
            let Some(property) = full_properties.get(column) else {
                continue;
            };
            let types = property.get("type").ok_or_else(|| {
                invalid(format!("Column {column} has no type to order the rows by."))
            })?;
            if crate::schema::types_of(Some(types))
                .iter()
                .any(|t| ["boolean", "integer", "number", "string"].contains(&t.as_str()))
            {
                order_by.push(column.clone());
            }
        }
    }
    let mut sql = format!(
        "SELECT\n{}\nFROM {}",
        columns
            .iter()
            .map(|c| dialect.column(c))
            .collect::<Vec<_>>()
            .join("\n, "),
        dialect.table(&tap_stream_id)
    );
    let mut conditions: Vec<String> = Vec::new();
    let bookmarks = if method == "INCREMENTAL" || method == "LOG_BASED" {
        state
            .and_then(|s| s.get("bookmarks"))
            .and_then(|b| b.get(&tap_stream_id))
    } else {
        None
    };
    let operators = entry.get("bookmark_property_operators");
    for (column, value) in bookmarks.and_then(PyValue::as_dict).unwrap_or_default() {
        if !bookmark_properties.contains(column) || value.is_null() {
            continue;
        }
        let operator = match operators.and_then(|o| o.get(column)).filter(|v| v.truthy()) {
            Some(name) => predicate(name.as_str().unwrap_or_default())?,
            None if unique.as_ref().is_some_and(|u| u.contains(column)) => ">",
            None => ">=",
        };
        conditions.push(comparison(
            dialect,
            column,
            value,
            &full_properties,
            operator,
        )?);
    }
    for (column, value) in query.as_dict().unwrap_or_default() {
        if columns.contains(column) {
            conditions.push(comparison(dialect, column, value, &full_properties, "=")?);
        }
    }
    let mut count_query = format!(
        "SELECT\nCOUNT(*) AS number_of_records\nFROM {}",
        dialect.table(&tap_stream_id)
    );
    if !conditions.is_empty() {
        sql.push_str(&format!("\nWHERE {}", conditions.join(" AND ")));
        count_query.push_str(&format!("\nWHERE {}", conditions.join(" AND ")));
    }
    // Python joins the query with an empty ORDER BY line.
    count_query.push('\n');
    if !order_by.is_empty() {
        let quoted: Vec<String> = order_by.iter().map(|c| dialect.column(c)).collect();
        sql.push_str(&format!("\nORDER BY {}", quoted.join(", ")));
    }
    let object_columns: Vec<String> = full_properties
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
        offset: fetch.offset,
        total_order: !key_columns.is_empty() || unique.as_ref().is_some_and(|u| !u.is_empty()),
        offset_needs_limit: matches!(dialect, SqlDialect::MySql),
        render: std::sync::OnceLock::new(),
    })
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
}

/// The lines of a batch's rows, written in blocks: `read` counts the rows whose lines are
/// written, so a read cut short continues after them.
pub struct RowLines<'a> {
    stream: &'a StreamPlan,
    out: &'a mut dyn std::io::Write,
    read: u64,
    buffered: u64,
    lines: String,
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

    /// A row's values, in the stream's column order.
    pub fn row(&mut self, values: Vec<PyValue>) -> Result<(), SingerError> {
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

    /// Writes the buffered lines.
    pub fn write(&mut self) -> Result<(), SingerError> {
        self.out
            .write_all(self.lines.as_bytes())
            .and_then(|()| self.out.flush())
            .map_err(|e| invalid(format!("writing the lines: {e}")))?;
        self.lines.clear();
        self.read += self.buffered;
        self.buffered = 0;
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
        loop {
            let mut rows = RowLines {
                stream,
                out: &mut *out,
                read,
                buffered: 0,
                lines: String::with_capacity(FLUSH_BYTES + 64 * 1024),
            };
            let result = session.read(stream, &mut rows).and_then(|()| rows.write());
            read = rows.read;
            match result {
                Ok(()) => break,
                Err(error) if error.is_retryable() && attempt < policy.retries => {
                    if read > 0 && !stream.total_order {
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
                    SqlDialect::Postgres { .. } => python.to_string(),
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
}
