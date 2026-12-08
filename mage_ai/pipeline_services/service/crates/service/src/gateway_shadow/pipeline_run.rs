//! GET `/api/pipeline_runs`/<id>: the run page detail with its block runs.

use super::{
    BLOCK_RUN_FIELDS, Kind, Metadata, Pg, RUN_FIELDS, RUN_SCHEDULE, Raw, Value, json, object,
    placeholder, pooled, select_list,
};

/// GET `/api/pipeline_runs`/<id>: the run's presenter attributes, and its block runs with
/// the trigger's id and name, ordered by `created_at` as the presenter sorts them.
pub(crate) async fn pipeline_run(metadata: &Metadata, id: i64) -> Result<Value, String> {
    let run_sql = format!(
        "SELECT {} FROM pipeline_run WHERE id = {}",
        select_list(metadata, RUN_FIELDS),
        placeholder(metadata, 1)
    );
    let blocks_sql = format!(
        "SELECT {} FROM block_run WHERE pipeline_run_id = {} ORDER BY id",
        select_list(metadata, BLOCK_RUN_FIELDS),
        placeholder(metadata, 1)
    );
    let schedule_sql = format!(
        "SELECT id, name FROM pipeline_schedule WHERE id = {}",
        placeholder(metadata, 1)
    );
    let (run, blocks, schedule) = match metadata {
        Metadata::Sqlite(path) => {
            let path = path.clone();
            tokio::task::spawn_blocking(move || {
                sqlite_run(&path, id, &run_sql, &blocks_sql, &schedule_sql)
            })
            .await
            .map_err(|e| e.to_string())??
        }
        Metadata::Postgres(pg) => {
            let found = postgres_run(pg, id, &run_sql, &blocks_sql, &schedule_sql).await;
            if found.is_err() {
                pg.forget().await;
            }
            found?
        }
    };
    let mut run = object(RUN_FIELDS, run)?;
    let (schedule_id, schedule_name) = schedule.ok_or("The run's trigger is gone")?;
    let schedule_name = schedule_name.map_or(Value::Null, Value::String);
    let mut block_runs = blocks
        .into_iter()
        .map(|raws| {
            let mut block = object(BLOCK_RUN_FIELDS, raws)?;
            block.insert("pipeline_schedule_id".into(), Value::from(schedule_id));
            block.insert("pipeline_schedule_name".into(), schedule_name.clone());
            Ok(Value::Object(block))
        })
        .collect::<Result<Vec<_>, String>>()?;
    // Python's sorted() by created_at, stable on equal times.
    block_runs.sort_by(|a, b| {
        let at = |v: &Value| v["created_at"].as_str().unwrap_or_default().to_string();
        at(a).cmp(&at(b))
    });
    run.insert("block_runs".into(), Value::Array(block_runs));
    // Null as the server's are when no trace link is made and the project has no LLM
    // records; otherwise the route is the server's (routes::run_detail_unsupported).
    run.insert("llm_usage".into(), Value::Null);
    run.insert("trace_url".into(), Value::Null);
    // The detail's envelope carries metadata, null.
    Ok(json!({ "pipeline_run": run, "metadata": null }))
}

pub(crate) type RunRows = (Vec<Raw>, Vec<Vec<Raw>>, Option<(i64, Option<String>)>);

pub(crate) fn sqlite_raw(value: rusqlite::types::ValueRef<'_>) -> Raw {
    use rusqlite::types::ValueRef;
    match value {
        ValueRef::Null => Raw::Null,
        ValueRef::Integer(v) => Raw::Int(v),
        ValueRef::Real(v) => Raw::Text(v.to_string()),
        ValueRef::Text(v) | ValueRef::Blob(v) => Raw::Text(String::from_utf8_lossy(v).into_owned()),
    }
}

pub(crate) fn sqlite_run(
    path: &std::path::Path,
    id: i64,
    run_sql: &str,
    blocks_sql: &str,
    schedule_sql: &str,
) -> Result<RunRows, String> {
    let connection = pooled(path)?;
    let read = |row: &rusqlite::Row<'_>, n: usize| -> rusqlite::Result<Vec<Raw>> {
        (0..n).map(|i| row.get_ref(i).map(sqlite_raw)).collect()
    };
    let run = connection
        .query_row(run_sql, [id], |row| read(row, RUN_FIELDS.len()))
        .map_err(|e| e.to_string())?;
    let schedule_id = match &run[RUN_SCHEDULE] {
        Raw::Int(v) => Some(*v),
        _ => None,
    };
    let mut statement = connection.prepare(blocks_sql).map_err(|e| e.to_string())?;
    let blocks = statement
        .query_map([id], |row| read(row, BLOCK_RUN_FIELDS.len()))
        .map_err(|e| e.to_string())?
        .collect::<Result<Vec<_>, _>>()
        .map_err(|e| e.to_string())?;
    let schedule = match schedule_id {
        Some(schedule_id) => connection
            .query_row(schedule_sql, [schedule_id], |row| {
                Ok((row.get(0)?, row.get(1)?))
            })
            .ok(),
        None => None,
    };
    Ok((run, blocks, schedule))
}

/// A column's value, or an error that names it: a type the gateway does not expect counts
/// as a failed shadow read, where `Row::get` panicked.
pub(crate) fn pg_get<'a, T: tokio_postgres::types::FromSql<'a>>(
    row: &'a tokio_postgres::Row,
    i: usize,
) -> Result<T, String> {
    row.try_get(i).map_err(|e| {
        let name = row
            .columns()
            .get(i)
            .map_or("?", tokio_postgres::Column::name);
        format!("column {name}: {e}")
    })
}

pub(crate) fn postgres_raw(row: &tokio_postgres::Row, i: usize, kind: Kind) -> Result<Raw, String> {
    let raw = match kind {
        Kind::Int => pg_get::<Option<i32>>(row, i)?.map(|v| Raw::Int(v.into())),
        Kind::Bool => pg_get::<Option<bool>>(row, i)?.map(Raw::Bool),
        Kind::Time => pg_get::<Option<chrono::DateTime<chrono::Utc>>>(row, i)?.map(Raw::Time),
        Kind::Text | Kind::Json | Kind::Enum => pg_get::<Option<String>>(row, i)?.map(Raw::Text),
    };
    Ok(raw.unwrap_or(Raw::Null))
}

pub(crate) async fn postgres_run(
    pg: &Pg,
    id: i64,
    run_sql: &str,
    blocks_sql: &str,
    schedule_sql: &str,
) -> Result<RunRows, String> {
    let client = pg.client().await?;
    let id = i32::try_from(id).map_err(|_| format!("run {id} is out of range"))?;
    let row = client
        .query_one(run_sql, &[&id])
        .await
        .map_err(|e| e.to_string())?;
    let run: Vec<Raw> = RUN_FIELDS
        .iter()
        .enumerate()
        .map(|(i, (_, kind))| postgres_raw(&row, i, *kind))
        .collect::<Result<_, _>>()?;
    let schedule_id: Option<i32> = pg_get(&row, RUN_SCHEDULE)?;
    let blocks = client
        .query(blocks_sql, &[&id])
        .await
        .map_err(|e| e.to_string())?
        .iter()
        .map(|row| {
            BLOCK_RUN_FIELDS
                .iter()
                .enumerate()
                .map(|(i, (_, kind))| postgres_raw(row, i, *kind))
                .collect::<Result<Vec<_>, _>>()
        })
        .collect::<Result<Vec<_>, _>>()?;
    let schedule = match schedule_id {
        Some(schedule_id) => client
            .query_opt(schedule_sql, &[&schedule_id])
            .await
            .map_err(|e| e.to_string())?
            .map(|row| -> Result<_, String> {
                Ok((
                    i64::from(pg_get::<i32>(&row, 0)?),
                    pg_get::<Option<String>>(&row, 1)?,
                ))
            })
            .transpose()?,
        None => None,
    };
    Ok((run, blocks, schedule))
}
