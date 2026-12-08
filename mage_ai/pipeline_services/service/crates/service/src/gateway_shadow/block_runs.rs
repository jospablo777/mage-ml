//! GET `/api/block_runs` from the metadata database, as `BlockRunResource` answers it.

use super::{DEFAULT_LIMIT, Map, Metadata, Pg, Query, Value, json, pg_get, pooled};

/// The `BlockRun` columns `order_by` may name (`BlockRunResource` sorts by any attribute).
pub(crate) const BLOCK_RUN_COLUMNS: &[&str] = &[
    "attempt",
    "block_uuid",
    "completed_at",
    "created_at",
    "id",
    "metrics",
    "pipeline_run_id",
    "queued_at",
    "started_at",
    "status",
    "updated_at",
];

/// GET `/api/block_runs` as BlockRunResource.collection and `DatabaseResource` answer it.
pub(crate) async fn block_runs(metadata: &Metadata, query: &Query) -> Result<Value, String> {
    let limit = match query.get("_limit") {
        Some(text) => text
            .parse::<i64>()
            .map_err(|_| format!("_limit {text} is not a number"))?,
        None => DEFAULT_LIMIT,
    };
    let offset = match query.get("_offset") {
        Some(text) => text
            .parse::<i64>()
            .map_err(|_| format!("_offset {text} is not a number"))?,
        None => 0,
    };
    let mut filters = Vec::new();
    let mut params: Vec<Param> = Vec::new();
    if let Some(run) = query.get("pipeline_run_id")
        && let Ok(id) = run.parse::<i64>()
    {
        params.push(Param::Int(id));
        filters.push(format!(
            "a.pipeline_run_id = {}",
            placeholder(metadata, params.len())
        ));
    }
    if let Some(pipeline) = query.get("pipeline_uuid") {
        params.push(Param::Text(pipeline.to_string()));
        filters.push(format!(
            "c.pipeline_uuid = {}",
            placeholder(metadata, params.len())
        ));
    }
    let order = match query.get("order_by") {
        Some(order_by) => {
            let mut parts = order_by.split(' ');
            let column = parts.next().unwrap_or_default();
            let direction = parts.next().unwrap_or("asc").to_lowercase();
            if !BLOCK_RUN_COLUMNS.contains(&column) || !matches!(direction.as_str(), "asc" | "desc")
            {
                return Err(format!(
                    "order_by {order_by} is not a block run column and direction"
                ));
            }
            let direction = direction.to_uppercase();
            format!("a.{column} {direction}, a.id {direction}")
        }
        // The id last breaks ties, as BlockRunResource orders them.
        None => "a.started_at DESC, a.created_at DESC, a.completed_at DESC, a.id DESC".to_string(),
    };
    let from = format!(
        "FROM block_run AS a JOIN pipeline_run AS b ON a.pipeline_run_id = b.id \
         JOIN pipeline_schedule AS c ON b.pipeline_schedule_id = c.id{}",
        if filters.is_empty() {
            String::new()
        } else {
            format!(" WHERE {}", filters.join(" AND "))
        }
    );
    // PostgreSQL keeps the status as an enum type of its own; it reads as text.
    let status = match metadata {
        Metadata::Postgres(_) => "a.status::text",
        Metadata::Sqlite(_) => "a.status",
    };
    let rows_sql = format!(
        "SELECT a.block_uuid, a.completed_at, a.created_at, a.id, a.pipeline_run_id, \
         a.started_at, {status}, a.updated_at, c.id, c.name {from} ORDER BY {order} LIMIT {} OFFSET {}",
        limit + 1,
        offset
    );
    let count_sql = format!("SELECT count(*) {from}");
    let (count, rows) = match metadata {
        Metadata::Sqlite(path) => {
            let path = path.clone();
            tokio::task::spawn_blocking(move || {
                sqlite_block_runs(&path, &count_sql, &rows_sql, &params)
            })
            .await
            .map_err(|e| e.to_string())??
        }
        Metadata::Postgres(pg) => {
            let found = postgres_block_runs(pg, &count_sql, &rows_sql, &params).await;
            if found.is_err() {
                pg.forget().await;
            }
            found?
        }
    };
    let has_next = i64::try_from(rows.len()).unwrap_or(i64::MAX) > limit;
    let shown: Vec<Value> = rows
        .into_iter()
        .take(usize::try_from(limit.max(0)).unwrap_or(0))
        .collect();
    Ok(json!({"block_runs": shown, "metadata": {"count": count, "next": has_next}}))
}

#[derive(Debug, Clone)]
pub(crate) enum Param {
    Int(i64),
    Text(String),
}

pub(crate) fn placeholder(metadata: &Metadata, n: usize) -> String {
    match metadata {
        Metadata::Sqlite(_) => format!("?{n}"),
        Metadata::Postgres(_) => format!("${n}"),
    }
}

pub(crate) fn block_run(values: [Value; 10]) -> Value {
    let [
        block_uuid,
        completed_at,
        created_at,
        id,
        pipeline_run_id,
        started_at,
        status,
        updated_at,
        schedule_id,
        schedule_name,
    ] = values;
    let mut row = Map::new();
    row.insert("block_uuid".into(), block_uuid);
    row.insert("completed_at".into(), completed_at);
    row.insert("created_at".into(), created_at);
    row.insert("id".into(), id);
    row.insert("pipeline_run_id".into(), pipeline_run_id);
    row.insert("started_at".into(), started_at);
    // SQLAlchemy stores an Enum's member name; the API shows its value, the name in lower case.
    row.insert(
        "status".into(),
        status
            .as_str()
            .map_or(Value::Null, |s| Value::String(s.to_lowercase())),
    );
    row.insert("updated_at".into(), updated_at);
    row.insert("pipeline_schedule_id".into(), schedule_id);
    row.insert("pipeline_schedule_name".into(), schedule_name);
    Value::Object(row)
}

/// A SQLite DATETIME as Python's isoformat of the datetime SQLAlchemy reads from it:
/// `2026-10-22 02:15:09.069058` is `2026-10-22T02:15:09.069058`, and a zero fraction
/// disappears.
pub(crate) fn sqlite_time(text: Option<String>) -> Value {
    let Some(text) = text else {
        return Value::Null;
    };
    let (seconds, fraction) = match text.split_once('.') {
        Some((seconds, fraction)) => (seconds, fraction),
        None => (text.as_str(), ""),
    };
    let iso = seconds.replacen(' ', "T", 1);
    let digits: String = fraction.chars().take_while(char::is_ascii_digit).collect();
    if digits.is_empty() || digits.chars().all(|c| c == '0') {
        Value::String(iso)
    } else {
        Value::String(format!("{iso}.{digits:0<6}"))
    }
}

pub(crate) fn sqlite_block_runs(
    path: &std::path::Path,
    count_sql: &str,
    rows_sql: &str,
    params: &[Param],
) -> Result<(i64, Vec<Value>), String> {
    use rusqlite::{ToSql, types::ToSqlOutput};
    let connection = pooled(path)?;
    let values: Vec<ToSqlOutput> = params
        .iter()
        .map(|p| match p {
            Param::Int(v) => v.to_sql().unwrap(),
            Param::Text(v) => ToSqlOutput::from(v.clone()),
        })
        .collect();
    let refs: Vec<&dyn ToSql> = values.iter().map(|v| v as &dyn ToSql).collect();
    let count: i64 = connection
        .query_row(count_sql, refs.as_slice(), |row| row.get(0))
        .map_err(|e| e.to_string())?;
    let mut statement = connection.prepare(rows_sql).map_err(|e| e.to_string())?;
    let rows = statement
        .query_map(refs.as_slice(), |row| {
            let text = |i| row.get::<_, Option<String>>(i);
            let int = |i| row.get::<_, Option<i64>>(i);
            Ok(block_run([
                text(0)?.map_or(Value::Null, Value::String),
                sqlite_time(text(1)?),
                sqlite_time(text(2)?),
                int(3)?.map_or(Value::Null, Value::from),
                int(4)?.map_or(Value::Null, Value::from),
                sqlite_time(text(5)?),
                text(6)?.map_or(Value::Null, Value::String),
                sqlite_time(text(7)?),
                int(8)?.map_or(Value::Null, Value::from),
                text(9)?.map_or(Value::Null, Value::String),
            ]))
        })
        .map_err(|e| e.to_string())?
        .collect::<Result<Vec<_>, _>>()
        .map_err(|e| e.to_string())?;
    Ok((count, rows))
}

/// A PostgreSQL timestamptz as Python's isoformat in the session's UTC: a `+00:00`
/// offset, and no fraction when it is zero.
pub(crate) fn postgres_time(at: Option<chrono::DateTime<chrono::Utc>>) -> Value {
    match at {
        None => Value::Null,
        Some(at) => {
            let micros = at.timestamp_subsec_micros();
            let base = at.format("%Y-%m-%dT%H:%M:%S");
            Value::String(if micros == 0 {
                format!("{base}+00:00")
            } else {
                format!("{base}.{micros:06}+00:00")
            })
        }
    }
}

pub(crate) async fn postgres_block_runs(
    pg: &Pg,
    count_sql: &str,
    rows_sql: &str,
    params: &[Param],
) -> Result<(i64, Vec<Value>), String> {
    use tokio_postgres::types::ToSql;
    let client = pg.client().await?;
    let owned: Vec<Box<dyn ToSql + Sync + Send>> = params
        .iter()
        .map(|p| -> Box<dyn ToSql + Sync + Send> {
            match p {
                Param::Int(v) => Box::new(i32::try_from(*v).unwrap_or(if (*v) < 0 {
                    i32::MIN
                } else {
                    i32::MAX
                })),
                Param::Text(v) => Box::new(v.clone()),
            }
        })
        .collect();
    let refs: Vec<&(dyn ToSql + Sync)> = owned
        .iter()
        .map(|b| b.as_ref() as &(dyn ToSql + Sync))
        .collect();
    let count: i64 = client
        .query_one(count_sql, &refs)
        .await
        .map_err(|e| e.to_string())?
        .try_get(0)
        .map_err(|e| e.to_string())?;
    let rows = client
        .query(rows_sql, &refs)
        .await
        .map_err(|e| e.to_string())?
        .iter()
        .map(|row| -> Result<Value, String> {
            let time =
                |i| pg_get::<Option<chrono::DateTime<chrono::Utc>>>(row, i).map(postgres_time);
            let text =
                |i| pg_get::<Option<String>>(row, i).map(|v| v.map_or(Value::Null, Value::String));
            let int = |i| pg_get::<Option<i32>>(row, i).map(|v| v.map_or(Value::Null, Value::from));
            Ok(block_run([
                text(0)?,
                time(1)?,
                time(2)?,
                int(3)?,
                int(4)?,
                time(5)?,
                text(6)?,
                time(7)?,
                int(8)?,
                text(9)?,
            ]))
        })
        .collect::<Result<Vec<_>, String>>()?;
    Ok((count, rows))
}
