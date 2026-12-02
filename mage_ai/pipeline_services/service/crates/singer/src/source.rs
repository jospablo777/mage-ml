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
    pub limit: Option<u64>,
    pub offset: u64,
    /// Whether the rows' order is total (key or unique columns in the ORDER BY): a read cut
    /// short can then continue after its last row.
    pub total_order: bool,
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
        }
        if offset > 0 || self.limit.is_some() {
            query.push_str(&format!(" OFFSET {offset}"));
        }
        query
    }

    /// A RECORD line for a row's values (in `columns` order), and its STATE line when the
    /// stream keeps bookmarks.
    pub fn row_lines(&self, values: Vec<PyValue>, out: &mut String) {
        let mut record: Vec<(String, PyValue)> = Vec::with_capacity(self.columns.len());
        for (column, value) in self.columns.iter().zip(values) {
            let value = match value {
                PyValue::Str(text) if self.object_columns.iter().any(|c| c == column) => {
                    // As the Python source: JSON text in an object column is its value.
                    PyValue::parse(&text).unwrap_or(PyValue::Str(text))
                }
                other => other,
            };
            record.push((column.clone(), value));
        }
        out.push_str(r#"{"type": "RECORD", "stream": "#);
        PyValue::Str(self.tap_stream_id.clone()).simplejson_into(out);
        out.push_str(r#", "record": "#);
        let record = PyValue::Dict(record);
        record.simplejson_into(out);
        out.push_str("}\n");
        if !self.bookmark_properties.is_empty() {
            let bookmarks: Vec<(String, PyValue)> = self
                .bookmark_properties
                .iter()
                .map(|c| (c.clone(), record.get(c).cloned().unwrap_or(PyValue::Null)))
                .collect();
            let state = PyValue::Dict(vec![(
                "bookmarks".into(),
                PyValue::Dict(vec![(self.tap_stream_id.clone(), PyValue::Dict(bookmarks))]),
            )]);
            out.push_str(r#"{"type": "STATE", "value": "#);
            state.simplejson_into(out);
            out.push_str("}\n");
        }
    }
}

/// `wrap_column_in_quotes`: in double quotes unless the name has a quote of its own.
fn quote_column(column: &str) -> String {
    if column.contains('\'') || column.contains('"') {
        column.to_string()
    } else {
        format!("\"{column}\"")
    }
}

/// The PostgreSQL source's `column_type_mapping` for comparisons: date-times as untyped
/// literals (read as the column's type), UUID, BOOL, BIGINT, DECIMAL, TEXT, else VARCHAR.
fn comparison_type(property: &PyValue) -> Option<&'static str> {
    let format = property.get("format").and_then(PyValue::as_str);
    if format == Some("date-time") {
        return None;
    }
    if format == Some("uuid") {
        return Some("UUID");
    }
    let first = crate::schema::types_of(property.get("type"))
        .into_iter()
        .find(|t| t != "null");
    Some(match first.as_deref() {
        Some("boolean") => "BOOL",
        Some("integer") => "BIGINT",
        Some("number") => "DECIMAL",
        Some("object") => "TEXT",
        _ => "VARCHAR",
    })
}

/// `build_comparison_statement`: `"col" op CAST('value' AS type)`, quotes doubled.
fn comparison(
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
    let text = value
        .py_str()
        .ok_or_else(|| invalid(format!("A bookmark or filter of {column} is not a scalar.")))?
        .replace('\'', "''");
    Ok(match comparison_type(property) {
        Some(kind) => format!(
            "{} {operator} CAST('{text}' AS {kind})",
            quote_column(column)
        ),
        None => format!("{} {operator} '{text}'", quote_column(column)),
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
    if entry
        .get("auto_add_new_fields")
        .is_some_and(PyValue::truthy)
    {
        return Some("auto_add_new_fields discovers the table again");
    }
    None
}

/// The streams to sync and how, as `process` and `sync` choose them.
pub fn plan(
    catalog: &PyValue,
    state: Option<&PyValue>,
    query: &PyValue,
    selected_streams: Option<&[String]>,
    db_schema: &str,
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
        plans.push(plan_stream(
            entry, metadata, state, query, db_schema, fetch,
        )?);
    }
    Ok(plans)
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
    db_schema: &str,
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
        "SELECT\n{}\nFROM \"{db_schema}\".\"{tap_stream_id}\"",
        columns
            .iter()
            .map(|c| format!("\"{c}\""))
            .collect::<Vec<_>>()
            .join("\n, ")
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
        conditions.push(comparison(column, value, &full_properties, operator)?);
    }
    for (column, value) in query.as_dict().unwrap_or_default() {
        if columns.contains(column) {
            conditions.push(comparison(column, value, &full_properties, "=")?);
        }
    }
    if !conditions.is_empty() {
        sql.push_str(&format!("\nWHERE {}", conditions.join(" AND ")));
    }
    if !order_by.is_empty() {
        let quoted: Vec<String> = order_by.iter().map(|c| format!("\"{c}\"")).collect();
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
        limit: fetch.limit,
        offset: fetch.offset,
        total_order: !key_columns.is_empty() || unique.as_ref().is_some_and(|u| !u.is_empty()),
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn plans_match_the_python_source() {
        // Read with PyValue: key order matters in the lines, and serde_json sorts keys.
        let scenarios = PyValue::parse(include_str!("../tests/golden/source_plans.json")).unwrap();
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
                "shop",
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
            limit: None,
            offset: 0,
            total_order: true,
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
