//! Rows from the metadata database, with a small pool of SQLite connections.

use super::{BTreeMap, Metadata, Mutex, PathBuf, Raw, pg_get, placeholder, sqlite_raw};

/// Read-only SQLite connections kept per database: each read opened one, and a runs list
/// made seven reads.
pub(crate) static SQLITE_POOL: std::sync::LazyLock<
    Mutex<BTreeMap<PathBuf, Vec<rusqlite::Connection>>>,
> = std::sync::LazyLock::new(|| Mutex::new(BTreeMap::new()));

pub(crate) const SQLITE_POOL_SIZE: usize = 8;

pub(crate) struct Pooled {
    path: PathBuf,
    connection: Option<rusqlite::Connection>,
}

impl std::ops::Deref for Pooled {
    type Target = rusqlite::Connection;

    fn deref(&self) -> &rusqlite::Connection {
        self.connection.as_ref().expect("a pooled connection")
    }
}

impl Pooled {
    fn discard(&mut self) {
        self.connection = None;
    }
}

impl Drop for Pooled {
    fn drop(&mut self) {
        if let Some(connection) = self.connection.take() {
            let mut pool = SQLITE_POOL
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            let kept = pool.entry(self.path.clone()).or_default();
            if kept.len() < SQLITE_POOL_SIZE {
                kept.push(connection);
            }
        }
    }
}

pub(crate) fn pooled(path: &std::path::Path) -> Result<Pooled, String> {
    let kept = SQLITE_POOL
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .get_mut(path)
        .and_then(Vec::pop);
    let connection = match kept {
        Some(connection) => connection,
        None => rusqlite::Connection::open_with_flags(
            path,
            rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY | rusqlite::OpenFlags::SQLITE_OPEN_NO_MUTEX,
        )
        .map_err(|e| format!("{}: {e}", path.display()))?,
    };
    Ok(Pooled {
        path: path.to_path_buf(),
        connection: Some(connection),
    })
}

/// Rows of a query whose parameters are written `{1}`, `{2}`: `?1` on SQLite, `$1` on
/// PostgreSQL. Values read by their column's type (`gateway_auth.rs`).
pub(crate) async fn read_rows(
    metadata: &Metadata,
    template: &str,
    params: &[Raw],
) -> Result<Vec<Vec<Raw>>, String> {
    let mut sql = template.to_string();
    for n in (1..=params.len()).rev() {
        sql = sql.replace(&format!("{{{n}}}"), &placeholder(metadata, n));
    }
    match metadata {
        Metadata::Sqlite(path) => {
            let (path, params) = (path.clone(), params.to_vec());
            tokio::task::spawn_blocking(move || -> Result<Vec<Vec<Raw>>, String> {
                use rusqlite::{ToSql, types::ToSqlOutput};
                let mut connection = pooled(&path)?;
                let values: Vec<ToSqlOutput> = params
                    .iter()
                    .map(|p| match p {
                        Raw::Int(v) => ToSqlOutput::from(*v),
                        Raw::Text(v) => ToSqlOutput::from(v.clone()),
                        Raw::Bool(v) => ToSqlOutput::from(*v),
                        _ => ToSqlOutput::from(rusqlite::types::Null),
                    })
                    .collect();
                let refs: Vec<&dyn ToSql> = values.iter().map(|v| v as &dyn ToSql).collect();
                let rows = (|| -> Result<Vec<Vec<Raw>>, String> {
                    let mut statement = connection.prepare(&sql).map_err(|e| e.to_string())?;
                    let width = statement.column_count();
                    statement
                        .query_map(refs.as_slice(), |row| {
                            (0..width).map(|i| row.get_ref(i).map(sqlite_raw)).collect()
                        })
                        .map_err(|e| e.to_string())?
                        .collect::<Result<Vec<_>, _>>()
                        .map_err(|e| e.to_string())
                })();
                if rows.is_err() {
                    // A connection that failed (a database file replaced, a lock) is not
                    // handed to the next read.
                    connection.discard();
                }
                rows
            })
            .await
            .map_err(|e| e.to_string())?
        }
        Metadata::Postgres(pg) => {
            use tokio_postgres::types::{ToSql, Type};
            let client = pg.client().await?;
            let owned: Vec<Box<dyn ToSql + Sync + Send>> = params
                .iter()
                .map(|p| -> Box<dyn ToSql + Sync + Send> {
                    match p {
                        // MageML's ids and integers are int4.
                        Raw::Int(v) => Box::new(i32::try_from(*v).unwrap_or(if (*v) < 0 {
                            i32::MIN
                        } else {
                            i32::MAX
                        })),
                        Raw::Text(v) => Box::new(v.clone()),
                        Raw::Bool(v) => Box::new(*v),
                        Raw::Time(v) => Box::new(*v),
                        Raw::Null => Box::new(Option::<String>::None),
                    }
                })
                .collect();
            let refs: Vec<&(dyn ToSql + Sync)> = owned
                .iter()
                .map(|b| b.as_ref() as &(dyn ToSql + Sync))
                .collect();
            let rows = match client.query(sql.as_str(), &refs).await {
                Ok(rows) => rows,
                Err(error) => {
                    pg.forget().await;
                    return Err(error.to_string());
                }
            };
            rows.iter()
                .map(|row| {
                    row.columns()
                        .iter()
                        .enumerate()
                        .map(|(i, column)| {
                            let raw = match *column.type_() {
                                Type::INT2 => {
                                    pg_get::<Option<i16>>(row, i)?.map(|v| Raw::Int(v.into()))
                                }
                                Type::INT4 => {
                                    pg_get::<Option<i32>>(row, i)?.map(|v| Raw::Int(v.into()))
                                }
                                Type::INT8 => pg_get::<Option<i64>>(row, i)?.map(Raw::Int),
                                Type::BOOL => pg_get::<Option<bool>>(row, i)?.map(Raw::Bool),
                                Type::TIMESTAMPTZ => {
                                    pg_get::<Option<chrono::DateTime<chrono::Utc>>>(row, i)?
                                        .map(Raw::Time)
                                }
                                Type::TIMESTAMP => pg_get::<Option<chrono::NaiveDateTime>>(row, i)?
                                    .map(|at| Raw::Time(at.and_utc())),
                                _ => pg_get::<Option<String>>(row, i)?.map(Raw::Text),
                            };
                            Ok(raw.unwrap_or(Raw::Null))
                        })
                        .collect::<Result<Vec<_>, String>>()
                })
                .collect()
        }
    }
}
