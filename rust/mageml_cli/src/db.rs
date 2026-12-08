//! Read-only access to `MageML`'s metadata database (SQLite or PostgreSQL). Every value is
//! read as text, one form for both: times as `YYYY-MM-DD HH:MM:SS[.ffffff]` in UTC, enums
//! as stored (`SQLAlchemy` stores their names, upper case).

use std::fmt::Write as _;
use std::sync::Arc;
use std::time::Duration;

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
        // The message, without the URL (it can hold a password).
        DbError(format!("the metadata database (PostgreSQL): {error}"))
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
            let mut config: postgres::Config = url
                .parse()
                .map_err(|e| DbError(format!("the PostgreSQL URL: {e}")))?;
            config.connect_timeout(Duration::from_secs(10));
            let mode = config.get_ssl_mode();
            let client = if mode == postgres::config::SslMode::Disable {
                config.connect(postgres::NoTls)
            } else {
                config.connect(tls(url))
            }?;
            Ok(Connection::Postgres(Box::new(client)))
        }
    }
}

/// sslmode as libpq reads it: require and prefer encrypt without checking the server's
/// certificate; verify-ca and verify-full check it against the system's roots.
fn tls(url: &str) -> tokio_postgres_rustls::MakeRustlsConnect {
    let verify = url.contains("sslmode=verify-ca") || url.contains("sslmode=verify-full");
    // ring, as the engine's PostgreSQL client (crates/pg/src/tls.rs): no C toolchain
    // beyond cc to build. It lacks the post-quantum key exchange that aws-lc-rs adds.
    #[allow(deprecated)]
    let provider = Arc::new(rustls::crypto::ring::default_provider());
    let builder = rustls::ClientConfig::builder_with_provider(provider.clone())
        .with_safe_default_protocol_versions()
        .expect("the ring provider supports the default protocol versions");
    let config = if verify {
        let mut roots = rustls::RootCertStore::empty();
        roots.extend(webpki_roots::TLS_SERVER_ROOTS.iter().cloned());
        builder.with_root_certificates(roots).with_no_client_auth()
    } else {
        builder
            .dangerous()
            .with_custom_certificate_verifier(Arc::new(NoVerification(provider)))
            .with_no_client_auth()
    };
    tokio_postgres_rustls::MakeRustlsConnect::new(config)
}

#[derive(Debug)]
struct NoVerification(Arc<rustls::crypto::CryptoProvider>);

impl rustls::client::danger::ServerCertVerifier for NoVerification {
    fn verify_server_cert(
        &self,
        _end_entity: &rustls::pki_types::CertificateDer<'_>,
        _intermediates: &[rustls::pki_types::CertificateDer<'_>],
        _server_name: &rustls::pki_types::ServerName<'_>,
        _ocsp: &[u8],
        _now: rustls::pki_types::UnixTime,
    ) -> Result<rustls::client::danger::ServerCertVerified, rustls::Error> {
        Ok(rustls::client::danger::ServerCertVerified::assertion())
    }

    fn verify_tls12_signature(
        &self,
        message: &[u8],
        cert: &rustls::pki_types::CertificateDer<'_>,
        dss: &rustls::DigitallySignedStruct,
    ) -> Result<rustls::client::danger::HandshakeSignatureValid, rustls::Error> {
        rustls::crypto::verify_tls12_signature(
            message,
            cert,
            dss,
            &self.0.signature_verification_algorithms,
        )
    }

    fn verify_tls13_signature(
        &self,
        message: &[u8],
        cert: &rustls::pki_types::CertificateDer<'_>,
        dss: &rustls::DigitallySignedStruct,
    ) -> Result<rustls::client::danger::HandshakeSignatureValid, rustls::Error> {
        rustls::crypto::verify_tls13_signature(
            message,
            cert,
            dss,
            &self.0.signature_verification_algorithms,
        )
    }

    fn supported_verify_schemes(&self) -> Vec<rustls::SignatureScheme> {
        self.0.signature_verification_algorithms.supported_schemes()
    }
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
                Ok(rows
                    .iter()
                    .map(|row| {
                        (0..row.len())
                            .map(|i| row.get::<_, Option<String>>(i))
                            .collect()
                    })
                    .collect())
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
