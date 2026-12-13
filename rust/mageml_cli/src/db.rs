//! Read-only access to `MageML`'s metadata database (SQLite or PostgreSQL). Every value is
//! read as text, one form for both: times as `YYYY-MM-DD HH:MM:SS[.ffffff]` in UTC, enums
//! as stored (`SQLAlchemy` stores their names, upper case).

use std::fmt::Write as _;
use std::time::Duration;

use crate::pg_tls;
use crate::project::Database;

pub type Row = Vec<Option<String>>;

pub enum Connection {
    Sqlite(rusqlite::Connection),
    Postgres(Box<postgres::Client>),
}

#[derive(Debug)]
pub struct DbError(pub String);

impl std::fmt::Display for DbError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.0)
    }
}

impl From<rusqlite::Error> for DbError {
    fn from(error: rusqlite::Error) -> Self {
        DbError(format!("the metadata database (SQLite): {error}"))
    }
}

impl From<postgres::Error> for DbError {
    fn from(error: postgres::Error) -> Self {
        // The message, without the URL (it can hold a password). The crate's own text of a
        // server error is "db error": the server's message says what it was.
        match error.as_db_error() {
            Some(server) => DbError(format!(
                "the metadata database (PostgreSQL): {} ({})",
                server.message(),
                server.code().code()
            )),
            None => DbError(format!("the metadata database (PostgreSQL): {error}")),
        }
    }
}

/// A query on a table the database does not have: a project whose server never started
/// (its tables are made by the server's migrations, or by `mage run`).
fn missing_table_sqlite(error: &rusqlite::Error) -> bool {
    matches!(error, rusqlite::Error::SqliteFailure(_, Some(message))
        if message.starts_with("no such table"))
}

fn missing_table_postgres(error: &postgres::Error) -> bool {
    error.code() == Some(&postgres::error::SqlState::UNDEFINED_TABLE)
}

pub fn connect(database: &Database) -> Result<Connection, DbError> {
    match database {
        Database::Sqlite(path) => {
            if !path.is_file() {
                return Err(DbError(format!(
                    "no metadata database at {} (has the server run in this project?)",
                    path.display()
                )));
            }
            let flags = rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY
                | rusqlite::OpenFlags::SQLITE_OPEN_NO_MUTEX;
            let connection = rusqlite::Connection::open_with_flags(path, flags)?;
            connection.busy_timeout(Duration::from_secs(5))?;
            Ok(Connection::Sqlite(connection))
        }
        Database::Postgres(url) => {
            let (config, check, root) = postgres_config(url)?;
            let client = if config.get_ssl_mode() == postgres::config::SslMode::Disable {
                config.connect(postgres::NoTls)
            } else {
                let tls = pg_tls::client_config(check, root.as_deref())
                    .map_err(|e| DbError(format!("TLS to the metadata database: {e}")))?;
                config.connect(tokio_postgres_rustls::MakeRustlsConnect::new(tls))
            }?;
            Ok(Connection::Postgres(Box::new(client)))
        }
    }
}

/// The connection settings of a PostgreSQL URL, the check of the server's certificate and
/// the root certificate file. libpq's sslmode and sslrootcert, which the postgres crate does
/// not read, come out of the URL. Keepalives as the engine's (`crates/pg` `dead_peer_checks`):
/// `mage runs wait`, `mage logs -f` and `mage health` keep a connection open, and with the
/// crate's default (the first probe after 2 hours) a server gone without a reset left
/// `mage runs wait` waiting: still waiting 180 s after the database was cut off. Linux
/// also bounds unacknowledged data (`tcp_user_timeout`).
fn postgres_config(
    url: &str,
) -> Result<(postgres::Config, pg_tls::Check, Option<String>), DbError> {
    let (rest, sslmode, sslrootcert) = pg_tls::split_tls(url);
    let (mode, check) = pg_tls::tls_mode(sslmode.as_deref(), sslrootcert.as_deref())
        .map_err(|e| DbError(format!("the PostgreSQL URL: {e}")))?;
    let mut config: postgres::Config = rest
        .parse()
        .map_err(|e| DbError(format!("the PostgreSQL URL: {e}")))?;
    config
        .connect_timeout(Duration::from_secs(10))
        .ssl_mode(mode)
        .keepalives(true)
        .keepalives_idle(Duration::from_secs(30))
        .keepalives_interval(Duration::from_secs(10))
        .keepalives_retries(3)
        // A query sent to a server that no longer answers waits on retransmissions, which
        // keepalives do not end (about 15 minutes on Linux): mage runs wait polls.
        .tcp_user_timeout(Duration::from_secs(60));
    Ok((config, check, sslrootcert))
}

/// A column as text in PostgreSQL: times in UTC in SQLite's form, the rest cast.
pub fn text_column(connection: &Connection, column: &str, is_time: bool) -> String {
    match connection {
        Connection::Sqlite(_) => column.to_string(),
        Connection::Postgres(_) if is_time => {
            format!("to_char({column} AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI:SS.US')")
        }
        Connection::Postgres(_) => format!("{column}::text"),
    }
}

impl Connection {
    /// Whether the database has the table, where its queries look (`search_path` on
    /// PostgreSQL). `query` reads a missing table as no rows, so it cannot tell.
    pub fn has_table(&mut self, table: &str) -> Result<bool, DbError> {
        match self {
            Connection::Sqlite(connection) => Ok(connection
                .prepare("SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = ?1")?
                .exists([table])?),
            Connection::Postgres(client) => Ok(client
                .query_one("SELECT to_regclass($1)::text", &[&table])?
                .get::<_, Option<String>>(0)
                .is_some()),
        }
    }

    /// Rows of text. Parameters are text too; `?` marks them in either database. A table the
    /// database does not have yet holds no rows: the commands that read a project whose
    /// server never started say it has nothing, instead of failing (I-1035).
    pub fn query(&mut self, sql: &str, params: &[String]) -> Result<Vec<Row>, DbError> {
        match self {
            Connection::Sqlite(connection) => {
                let mut statement = match connection.prepare(sql) {
                    Ok(statement) => statement,
                    Err(error) if missing_table_sqlite(&error) => return Ok(Vec::new()),
                    Err(error) => return Err(error.into()),
                };
                let columns = statement.column_count();
                let rows =
                    statement.query_map(rusqlite::params_from_iter(params.iter()), |row| {
                        (0..columns)
                            .map(|i| {
                                let value: rusqlite::types::Value = row.get(i)?;
                                Ok(match value {
                                    rusqlite::types::Value::Null => None,
                                    rusqlite::types::Value::Integer(v) => Some(v.to_string()),
                                    rusqlite::types::Value::Real(v) => Some(v.to_string()),
                                    rusqlite::types::Value::Text(v) => Some(v),
                                    rusqlite::types::Value::Blob(v) => {
                                        Some(String::from_utf8_lossy(&v).to_string())
                                    }
                                })
                            })
                            .collect::<Result<Row, rusqlite::Error>>()
                    })?;
                rows.collect::<Result<Vec<Row>, _>>().map_err(DbError::from)
            }
            Connection::Postgres(client) => {
                let mut numbered = String::new();
                let mut index = 0;
                for ch in sql.chars() {
                    if ch == '?' {
                        index += 1;
                        let _ = write!(numbered, "${index}::text");
                    } else {
                        numbered.push(ch);
                    }
                }
                let values: Vec<&(dyn postgres::types::ToSql + Sync)> = params
                    .iter()
                    .map(|p| p as &(dyn postgres::types::ToSql + Sync))
                    .collect();
                let rows = match client.query(&numbered, &values) {
                    Ok(rows) => rows,
                    Err(error) if missing_table_postgres(&error) => return Ok(Vec::new()),
                    Err(error) => return Err(error.into()),
                };
                // Every value is read as text (text_column): a column of another type is an
                // error of the query, not a panic.
                rows.iter()
                    .map(|row| {
                        (0..row.len())
                            .map(|i| {
                                row.try_get::<_, Option<String>>(i).map_err(|_| {
                                    DbError(format!(
                                        "column {} of a query is {}, not text",
                                        row.columns()[i].name(),
                                        row.columns()[i].type_()
                                    ))
                                })
                            })
                            .collect()
                    })
                    .collect()
            }
        }
    }
}

/// A stored time (naive UTC, or with an offset) as UTC.
pub fn parse_time(text: &str) -> Option<chrono::DateTime<chrono::Utc>> {
    use chrono::{NaiveDateTime, TimeZone, Utc};
    let text = text.trim();
    for format in [
        "%Y-%m-%d %H:%M:%S%.f",
        "%Y-%m-%dT%H:%M:%S%.f",
        "%Y-%m-%d %H:%M:%S",
    ] {
        if let Ok(naive) = NaiveDateTime::parse_from_str(text, format) {
            return Some(Utc.from_utc_datetime(&naive));
        }
    }
    chrono::DateTime::parse_from_str(text, "%Y-%m-%d %H:%M:%S%.f%#z")
        .or_else(|_| chrono::DateTime::parse_from_rfc3339(text))
        .ok()
        .map(|t| t.with_timezone(&Utc))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn postgres_connections_notice_a_dead_server_in_about_a_minute() {
        let (config, check, root) =
            postgres_config("postgresql://u@h/d?sslmode=verify-ca&sslrootcert=%2Fca.pem").unwrap();
        assert!(config.get_keepalives());
        let probes = config.get_keepalives_idle()
            + config.get_keepalives_interval().unwrap() * config.get_keepalives_retries().unwrap();
        assert_eq!(probes, Duration::from_secs(60));
        assert_eq!(
            config.get_tcp_user_timeout(),
            Some(&Duration::from_secs(60))
        );
        assert_eq!(check, pg_tls::Check::Chain);
        assert_eq!(root.as_deref(), Some("/ca.pem"));
    }

    #[test]
    fn a_table_the_database_does_not_have_holds_no_rows() {
        let mut connection = Connection::Sqlite(rusqlite::Connection::open_in_memory().unwrap());
        let rows = connection
            .query(
                "SELECT id FROM pipeline_run WHERE status = ?",
                &["failed".into()],
            )
            .unwrap();
        assert!(rows.is_empty());
        let wrong = connection.query("SELEC nothing", &[]);
        assert!(wrong.is_err(), "other errors still fail");
    }

    #[test]
    fn times_in_every_stored_form() {
        let expected = "2026-12-08T00:02:56Z";
        for text in [
            "2026-12-08 00:02:56.000000",
            "2026-12-08 00:02:56",
            "2026-12-08T00:02:56",
            "2026-12-08 01:02:56+01:00",
        ] {
            let parsed = parse_time(text).unwrap();
            assert_eq!(
                parsed.format("%Y-%m-%dT%H:%M:%SZ").to_string(),
                expected,
                "{text}"
            );
        }
        assert!(parse_time("yesterday").is_none());
    }
}
