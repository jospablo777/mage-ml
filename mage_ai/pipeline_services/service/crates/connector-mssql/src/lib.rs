//! SQL Server for Mage's data integration pipelines, over TDS with tiberius (no ODBC
//! driver): the SQL Server Singer source ([`singer_source`]) and destination
//! ([`singer_destination`]), values read as [`values`] converts them.
//!
//! Settings: `host`, `port` (1433), `database`, `username`, `password`, `schema`;
//! `encrypt` (true: TLS, as the Python programs' `ENCRYPT=yes`; `optional`: TLS when the
//! server offers it, as `FreeTDS`; false for a server without TLS),
//! `trust_server_certificate` (true, as their
//! `TrustServerCertificate=yes`). SQL Server logins only: `authentication` other than
//! `SqlPassword` is refused (the ODBC driver's Azure AD modes need it).

pub mod bulk;
pub mod singer_destination;
mod singer_log;
pub mod singer_source;
pub mod sink;
pub mod values;

#[cfg(test)]
mod tests;

use std::time::Duration;

use mage_singer::{PyValue, SingerError};
use tiberius::{AuthMethod, Client, Config, EncryptionLevel};
use tokio::net::TcpStream;
use tokio_util::compat::{Compat, TokioAsyncWriteCompatExt};

pub type Connection = Client<Compat<TcpStream>>;

const CONNECT_TIMEOUT: Duration = Duration::from_secs(30);

fn invalid(message: impl Into<String>) -> SingerError {
    SingerError::Invalid(message.into())
}

pub(crate) fn text(config: &PyValue, key: &str) -> Option<String> {
    match config.get(key) {
        Some(PyValue::Str(s)) => Some(s.clone()),
        Some(v) if !v.is_null() => Some(v.py_str_any()),
        _ => None,
    }
}

fn flag(config: &PyValue, key: &str, default: bool) -> bool {
    match config.get(key) {
        None | Some(PyValue::Null) => default,
        Some(PyValue::Str(s)) => {
            !matches!(s.trim().to_lowercase().as_str(), "false" | "no" | "0" | "")
        }
        Some(v) => v.truthy(),
    }
}

/// Where and how to connect.
#[derive(Clone)]
pub struct Settings {
    pub host: String,
    pub port: u16,
    pub database: String,
    pub username: String,
    pub password: String,
    pub encrypt: EncryptionLevel,
    pub trust_server_certificate: bool,
}

impl Settings {
    pub fn new(config: &PyValue, role: &str) -> Result<Settings, SingerError> {
        let needs = |key: &str| {
            text(config, key)
                .filter(|v| !v.is_empty())
                .ok_or_else(|| invalid(format!("The SQL Server {role} needs {key} in its config.")))
        };
        if let Some(mode) = text(config, "authentication").filter(|m| !m.trim().is_empty())
            && !mode.trim().eq_ignore_ascii_case("SqlPassword")
        {
            return Err(invalid(format!(
                "SQL Server authentication {mode} is not supported: the engine connects with a \
                 SQL Server login (username and password). On Azure SQL, create a contained \
                 database user with a password (CREATE USER ... WITH PASSWORD = ...) for it; \
                 a server that allows Microsoft Entra sign-in only has to allow SQL \
                 authentication too."
            )));
        }
        Ok(Settings {
            host: needs("host")?,
            port: text(config, "port")
                .and_then(|p| p.trim().parse().ok())
                .unwrap_or(1433),
            database: needs("database")?,
            username: needs("username")?,
            password: text(config, "password").unwrap_or_default(),
            encrypt: match text(config, "encrypt")
                .map(|e| e.trim().to_lowercase())
                .as_deref()
            {
                Some("optional" | "request") => EncryptionLevel::On,
                _ if flag(config, "encrypt", true) => EncryptionLevel::Required,
                _ => EncryptionLevel::NotSupported,
            },
            trust_server_certificate: flag(config, "trust_server_certificate", true),
        })
    }

    fn config(&self) -> Config {
        let mut config = Config::new();
        config.host(&self.host);
        config.port(self.port);
        config.database(&self.database);
        config.authentication(AuthMethod::sql_server(&self.username, &self.password));
        config.application_name("mage-service");
        config.encryption(self.encrypt);
        if self.trust_server_certificate {
            config.trust_cert();
        }
        config
    }
}

/// Whether an error can pass by trying again: a lost connection, a deadlock victim (1205),
/// a server or database starting or failing over (Azure SQL's transient errors).
pub(crate) fn retryable(e: &tiberius::error::Error) -> bool {
    match e {
        tiberius::error::Error::Io { .. } => true,
        tiberius::error::Error::Server(token) => matches!(
            token.code(),
            1205 | 4060 | 40197 | 40501 | 40613 | 49918 | 49919 | 49920 | 10928 | 10929 | 233
        ),
        _ => false,
    }
}

/// An error of `doing`, retryable when trying again can succeed.
pub(crate) fn error(doing: &str, e: &tiberius::error::Error) -> SingerError {
    let message = format!("SQL Server, {doing}: {e}");
    if retryable(e) {
        SingerError::Retryable(message)
    } else {
        SingerError::Invalid(message)
    }
}

/// A connection, following Azure SQL's redirection to another host.
pub async fn open(settings: &Settings) -> Result<Connection, SingerError> {
    let mut config = settings.config();
    for _ in 0..3 {
        let address = config.get_addr();
        let tcp = tokio::time::timeout(CONNECT_TIMEOUT, TcpStream::connect(&address))
            .await
            .map_err(|_| {
                SingerError::Retryable(format!("SQL Server at {address}: no answer in 30 s"))
            })?
            .map_err(|e| SingerError::Retryable(format!("SQL Server at {address}: {e}")))?;
        let _ = tcp.set_nodelay(true);
        // A server that is gone is noticed in about a minute (I-782).
        let keepalive = socket2::TcpKeepalive::new()
            .with_time(std::time::Duration::from_secs(30))
            .with_interval(std::time::Duration::from_secs(10));
        #[cfg(not(windows))]
        let keepalive = keepalive.with_retries(3);
        let _ = socket2::SockRef::from(&tcp).set_tcp_keepalive(&keepalive);
        // The sign-in too has a deadline: a server that took the connection and answered
        // nothing held it without end.
        let signing_in = Box::pin(tokio::time::timeout(
            CONNECT_TIMEOUT,
            Client::connect(config.clone(), tcp.compat_write()),
        ))
        .await
        .map_err(|_| {
            SingerError::Retryable(format!(
                "SQL Server at {address}: no answer to the sign-in in 30 s"
            ))
        })?;
        match signing_in {
            Ok(client) => return Ok(client),
            Err(tiberius::error::Error::Routing { host, port }) => {
                config.host(&host);
                config.port(port);
            }
            Err(e) => return Err(error(&format!("connecting to {address}"), &e)),
        }
    }
    Err(invalid(
        "SQL Server redirected the connection more than twice.",
    ))
}
