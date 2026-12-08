//! Columns as the API writes them: each field kind, its raw value and its JSON.

use super::{Map, Metadata, Value, postgres_time, sqlite_time};

/// How a column's value reads in an answer.
#[derive(Debug, Clone, Copy, PartialEq)]
pub(crate) enum Kind {
    Int,
    Text,
    /// A datetime as `str(datetime)` writes it (`BaseModel.to_dict`).
    Time,
    Json,
    /// An Enum stored by member name and shown by value, the name in lower case.
    Enum,
    Bool,
}

/// `PipelineRunPresenter`'s default attributes, the detail's fields besides `block_runs`.
pub(crate) const RUN_FIELDS: &[(&str, Kind)] = &[
    ("backfill_id", Kind::Int),
    ("completed_at", Kind::Time),
    ("created_at", Kind::Time),
    ("event_variables", Kind::Json),
    ("execution_date", Kind::Time),
    ("executor_type", Kind::Enum),
    ("id", Kind::Int),
    ("metrics", Kind::Json),
    ("passed_sla", Kind::Bool),
    ("pipeline_schedule_id", Kind::Int),
    ("pipeline_uuid", Kind::Text),
    ("started_at", Kind::Time),
    ("status", Kind::Enum),
    ("updated_at", Kind::Time),
    ("variables", Kind::Json),
];

/// Where `pipeline_schedule_id` is in `RUN_FIELDS`.
pub(crate) const RUN_SCHEDULE: usize = 9;

pub(crate) const RUN_EXECUTION_DATE: usize = 4;

pub(crate) const RUN_ID: usize = 6;

/// Two values read from the database, equal as Python compares them.
pub(crate) fn same_raw(a: &Raw, b: &Raw) -> bool {
    match (a, b) {
        (Raw::Null, Raw::Null) => true,
        (Raw::Int(a), Raw::Int(b)) => a == b,
        (Raw::Text(a), Raw::Text(b)) => a == b,
        (Raw::Bool(a), Raw::Bool(b)) => a == b,
        (Raw::Time(a), Raw::Time(b)) => a == b,
        _ => false,
    }
}

/// Every column of `block_run`, as `BaseModel.to_dict` gives them.
pub(crate) const BLOCK_RUN_FIELDS: &[(&str, Kind)] = &[
    ("id", Kind::Int),
    ("created_at", Kind::Time),
    ("updated_at", Kind::Time),
    ("pipeline_run_id", Kind::Int),
    ("block_uuid", Kind::Text),
    ("status", Kind::Enum),
    ("completed_at", Kind::Time),
    ("started_at", Kind::Time),
    ("metrics", Kind::Json),
    ("attempt", Kind::Int),
    // When the scheduler queued it (run_timeline.py); added in 0.6.0.
    ("queued_at", Kind::Time),
];

pub(crate) fn select_list(metadata: &Metadata, fields: &[(&str, Kind)]) -> String {
    fields
        .iter()
        .map(|(name, kind)| match (metadata, kind) {
            // PostgreSQL keeps Enums as types of their own and JSON as json; both read as text.
            (Metadata::Postgres(_), Kind::Enum | Kind::Json) => format!("{name}::text"),
            _ => name.to_string(),
        })
        .collect::<Vec<_>>()
        .join(", ")
}

/// A value read from either database, before it takes its field's kind.
#[derive(Debug, Clone)]
pub(crate) enum Raw {
    Null,
    Int(i64),
    Text(String),
    Bool(bool),
    Time(chrono::DateTime<chrono::Utc>),
}

pub(crate) fn field_value(kind: Kind, raw: Raw) -> Result<Value, String> {
    Ok(match (kind, raw) {
        (_, Raw::Null) => Value::Null,
        (Kind::Int, Raw::Int(v)) => Value::from(v),
        (Kind::Bool, Raw::Bool(v)) => Value::Bool(v),
        (Kind::Bool, Raw::Int(v)) => Value::Bool(v != 0),
        (Kind::Text, Raw::Text(v)) => Value::String(v),
        (Kind::Enum, Raw::Text(v)) => Value::String(v.to_lowercase()),
        (Kind::Json, Raw::Text(v)) => {
            serde_json::from_str(&v).map_err(|e| format!("JSON {v}: {e}"))?
        }
        (Kind::Time, Raw::Text(v)) => str_time_sqlite(&v),
        (Kind::Time, Raw::Time(at)) => str_time_utc(at),
        (kind, _) => return Err(format!("A {kind:?} column held another type")),
    })
}

/// `str(datetime)` of the naive datetime SQLAlchemy reads from SQLite text: the date, a
/// space, the time, and the microseconds only when they are not zero.
pub(crate) fn str_time_sqlite(text: &str) -> Value {
    match sqlite_time(Some(text.to_string())) {
        Value::String(iso) => Value::String(iso.replacen('T', " ", 1)),
        other => other,
    }
}

/// `str(datetime)` of an aware datetime in UTC, as PostgreSQL gives it to SQLAlchemy.
pub(crate) fn str_time_utc(at: chrono::DateTime<chrono::Utc>) -> Value {
    match postgres_time(Some(at)) {
        Value::String(iso) => Value::String(iso.replacen('T', " ", 1)),
        other => other,
    }
}

pub(crate) fn object(
    fields: &[(&str, Kind)],
    raws: Vec<Raw>,
) -> Result<Map<String, Value>, String> {
    let mut row = Map::new();
    for ((name, kind), raw) in fields.iter().zip(raws) {
        row.insert(name.to_string(), field_value(*kind, raw)?);
    }
    Ok(row)
}
