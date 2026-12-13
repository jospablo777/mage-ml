//! MySQL change capture source for streams (ADR-0048): the binary log in ROW format, read as
//! a replica reads it, with the PostgreSQL source's messages, so the same sinks (a mirror, a
//! history, a plain table) take either.
//!
//! Each changed row reaches the blocks as a JSON object of its columns and `_mage_operation`
//! (insert, update, delete, or snapshot for the initial copy), `_mage_schema` (the database),
//! `_mage_table`, `_mage_binlog` (`file:offset` of the change) and `_mage_commit_time`, and,
//! for deletes, `_mage_deleted_at`. Values are written by [`values`]. An update that changes a
//! primary key is a delete of the old key and then the update, as with PostgreSQL.
//!
//! Settings: `host`, `port` (3306), `database`, `user`, `password`, `tables` (`db.table`, or
//! `table` in `database`; none: every table of `database`), `server_id` (a replica id unique
//! on the server; a random one when unset), `snapshot` (`initial` copies the tables first;
//! `never`), `sslmode` (`disable`, `prefer`, `require`, `verify-ca`, `verify-full`),
//! `sslrootcert`, `connect_timeout`; through a bastion host, `connection_method:
//! ssh_tunnel` with `ssh_host`, `ssh_port` (22), `ssh_username`, `ssh_password` or `ssh_pkey`
//! (a key file or its text) and `ssh_pkey_passphrase`, and the bastion's host key as
//! `ssh_host_key` (a `SHA256:` fingerprint or a public key line) or `ssh_known_hosts` (a
//! file) ([`mage_ssh_tunnel`]).
//!
//! The server needs `log_bin`, `binlog_format=ROW`, `binlog_row_image=FULL`,
//! `binlog_row_metadata=FULL` and `binlog_transaction_compression=OFF`; the user REPLICATION
//! SLAVE, REPLICATION CLIENT and SELECT. [`check_source`] says what is missing.

use std::sync::Arc;
use std::time::Duration;

use mage_ssh_tunnel::{Auth, HostKey, Tunnel, TunnelSettings};
use mage_stream_ports::ConnectorError;
use mage_stream_ports::check::ConnectionReport;
use mysql_async::prelude::Queryable;
use mysql_async::{Conn, OptsBuilder, SslOpts};
use serde_json::Value;

pub mod cdc;
mod ddl;
mod gtid;
pub mod singer;
pub mod singer_destination;
mod singer_log;
pub mod singer_source;
pub mod sink;
mod values;

pub use cdc::{BatchLimits, MySqlCdcSource, PositionRecord};
/// What the SSH tunnels opened so far have to say, for the program's log.
pub use mage_ssh_tunnel::take_notices as tunnel_notices;

// Settings here are read trimmed of the spaces around them (host, database and table
// names), as `text` throughout this crate.
use mage_stream_ports::settings::trimmed as text;

/// A name as written in SQL: always quoted, so any name and case is exact.
pub(crate) fn quote(name: &str) -> String {
    format!("`{}`", name.replace('`', "``"))
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum SslMode {
    Disable,
    /// TLS when the server offers it, without checking its certificate.
    Prefer,
    Require,
    VerifyCa,
    VerifyFull,
}

#[derive(Debug, Clone)]
pub(crate) struct Settings {
    pub host: String,
    pub port: u16,
    pub database: String,
    pub user: String,
    pub password: Option<String>,
    /// (database, table)
    pub tables: Vec<(String, String)>,
    pub server_id: Option<u32>,
    pub snapshot: bool,
    pub sslmode: SslMode,
    pub sslrootcert: Option<String>,
    /// A client certificate and its key (PEM files), for servers that ask for one.
    pub sslcert: Option<String>,
    pub sslkey: Option<String>,
    /// The session's time zone: times are read and written in it (UTC by default).
    pub time_zone: String,
    pub connect_timeout: Duration,
    /// Statements run on each new connection after MageML's own (`sql_mode`,
    /// `init_command`, a collation).
    pub init_commands: Vec<String>,
    /// A Unix socket to connect through instead of TCP.
    pub unix_socket: Option<String>,
    /// `mysql_clear_password` allowed (`auth_plugin`).
    pub cleartext: bool,
    /// A statement that leaves warnings fails (`raise_on_warnings`).
    pub raise_on_warnings: bool,
    /// Other servers, tried in order when one does not answer (`failover`).
    pub failover: Vec<(String, u16)>,
    /// `connection_method: ssh_tunnel`: connections go through the bastion, one tunnel for
    /// every clone of these settings.
    pub tunnel: Option<Arc<TunnelSlot>>,
}

/// A tunnel's settings, and the tunnel once the first connection opened it.
pub(crate) struct TunnelSlot {
    settings: TunnelSettings,
    open: tokio::sync::OnceCell<Tunnel>,
}

impl std::fmt::Debug for TunnelSlot {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "TunnelSlot({}@{}:{})",
            self.settings.user, self.settings.host, self.settings.port
        )
    }
}

/// `connection_method`: the SSH tunnel's settings, or None for a direct connection.
fn tunnel_settings(
    config: &Value,
    connect_timeout: Duration,
) -> Result<Option<TunnelSettings>, ConnectorError> {
    match text(config, "connection_method").as_deref() {
        None | Some("direct") => return Ok(None),
        Some("ssh_tunnel") => {}
        Some(other) => {
            return Err(ConnectorError::fatal(format!(
                "MySQL connection_method is direct or ssh_tunnel, not {other}."
            )));
        }
    }
    let need = |key: &str| {
        text(config, key).ok_or_else(|| {
            ConnectorError::fatal(format!("connection_method ssh_tunnel needs {key}."))
        })
    };
    // A password or a key is taken as written: spaces may belong to it.
    let raw = |key: &str| {
        config
            .get(key)
            .and_then(Value::as_str)
            .filter(|v| !v.trim().is_empty())
            .map(str::to_string)
    };
    // Checked in the order a person fills them: the bastion, the user, then how it signs in.
    let host = need("ssh_host")?;
    let user = need("ssh_username")?;
    let auth = match (raw("ssh_pkey"), raw("ssh_password")) {
        (Some(key), _) => Auth::Key {
            key: key.trim().to_string(),
            passphrase: raw("ssh_pkey_passphrase"),
        },
        (None, Some(password)) => Auth::Password(password),
        (None, None) => {
            return Err(ConnectorError::fatal(
                "connection_method ssh_tunnel needs ssh_password or ssh_pkey.",
            ));
        }
    };
    let host_key = match (
        text(config, "ssh_host_key"),
        text(config, "ssh_known_hosts"),
    ) {
        (Some(key), _) => HostKey::Pinned(key),
        (None, Some(path)) => HostKey::KnownHosts(path.into()),
        (None, None) => HostKey::Any,
    };
    Ok(Some(TunnelSettings {
        host,
        port: text(config, "ssh_port")
            .unwrap_or_else(|| "22".into())
            .parse()
            .map_err(|_| ConnectorError::fatal("ssh_port is a port number."))?,
        user,
        auth,
        host_key,
        connect_timeout,
    }))
}

impl Settings {
    pub fn new(config: &Value) -> Result<Settings, ConnectorError> {
        let need = |key: &str| {
            text(config, key)
                .ok_or_else(|| ConnectorError::fatal(format!("MySQL source settings need {key}.")))
        };
        let database = need("database")?;
        let port = text(config, "port")
            .unwrap_or_else(|| "3306".into())
            .parse::<u16>()
            .map_err(|_| ConnectorError::fatal("MySQL port is a number."))?;
        let names: Vec<String> = match config.get("tables") {
            Some(Value::Array(items)) => items
                .iter()
                .filter_map(Value::as_str)
                .map(str::to_string)
                .collect(),
            Some(Value::String(list)) => list.split(',').map(str::to_string).collect(),
            _ => Vec::new(),
        };
        let tables = names
            .iter()
            .map(|t| t.trim())
            .filter(|t| !t.is_empty())
            .map(|t| match t.split_once('.') {
                Some((db, table)) => (db.to_string(), table.to_string()),
                None => (database.clone(), t.to_string()),
            })
            .collect();
        let server_id = match text(config, "server_id") {
            Some(id) => Some(id.parse::<u32>().ok().filter(|id| *id > 0).ok_or_else(|| {
                ConnectorError::fatal(format!(
                    "MySQL server_id {id} is a replica id from 1 to 4294967295."
                ))
            })?),
            None => None,
        };
        let sslmode = match text(config, "sslmode").as_deref() {
            None | Some("prefer") => SslMode::Prefer,
            Some("disable") => SslMode::Disable,
            Some("require") => SslMode::Require,
            Some("verify-ca" | "verify_ca") => SslMode::VerifyCa,
            Some("verify-full" | "verify_identity") => SslMode::VerifyFull,
            Some(other) => {
                return Err(ConnectorError::fatal(format!(
                    "MySQL sslmode is disable, prefer, require, verify-ca or verify-full, not \
                     {other}."
                )));
            }
        };
        if sslmode == SslMode::VerifyCa && text(config, "sslrootcert").is_none() {
            // The chain is checked and the name is not, so the public authorities would pass
            // any publicly trusted certificate (I-1051); MySQL's own client needs ssl-ca too.
            return Err(ConnectorError::fatal(
                "MySQL sslmode verify-ca checks the server's certificate against sslrootcert, \
                 which is not given: add sslrootcert (the CA's PEM file), or use verify-full \
                 to trust the public certificate authorities.",
            ));
        }
        let connect_timeout = Duration::from_secs(
            text(config, "connect_timeout")
                .and_then(|t| t.parse().ok())
                .unwrap_or(10),
        );
        Ok(Settings {
            host: need("host")?,
            port,
            user: text(config, "user")
                .or_else(|| text(config, "username"))
                .ok_or_else(|| ConnectorError::fatal("MySQL source settings need user."))?,
            password: text(config, "password"),
            database,
            tables,
            server_id,
            snapshot: match text(config, "snapshot").as_deref() {
                None | Some("never") => false,
                Some("initial") => true,
                Some(other) => {
                    return Err(ConnectorError::fatal(format!(
                        "MySQL snapshot is initial or never, not {other}."
                    )));
                }
            },
            sslmode,
            sslrootcert: text(config, "sslrootcert"),
            sslcert: text(config, "sslcert"),
            sslkey: text(config, "sslkey"),
            time_zone: match text(config, "time_zone") {
                None => "+00:00".to_string(),
                Some(zone)
                    if !zone.is_empty()
                        && zone
                            .chars()
                            .all(|c| c.is_ascii_alphanumeric() || "+-:/_".contains(c)) =>
                {
                    zone
                }
                Some(zone) => {
                    return Err(ConnectorError::fatal(format!(
                        "MySQL time_zone {zone:?} is an offset (+02:00) or a zone name."
                    )));
                }
            },
            connect_timeout,
            init_commands: config
                .get("init_commands")
                .and_then(Value::as_array)
                .map(|commands| {
                    commands
                        .iter()
                        .filter_map(Value::as_str)
                        .map(str::to_string)
                        .collect()
                })
                .unwrap_or_default(),
            unix_socket: text(config, "unix_socket").filter(|s| !s.is_empty()),
            cleartext: config.get("enable_cleartext_plugin") == Some(&Value::Bool(true)),
            raise_on_warnings: config.get("raise_on_warnings") == Some(&Value::Bool(true)),
            failover: match config.get("failover").and_then(Value::as_array) {
                None => Vec::new(),
                Some(servers) => servers
                    .iter()
                    .map(|server| {
                        let host = server.get("host").and_then(Value::as_str).unwrap_or("");
                        let port = server
                            .get("port")
                            .and_then(|p| {
                                p.as_u64()
                                    .or_else(|| p.as_str().and_then(|t| t.trim().parse().ok()))
                            })
                            .and_then(|p| u16::try_from(p).ok())
                            .ok_or_else(|| {
                                ConnectorError::fatal(format!(
                                    "MySQL failover server {host}: its port is not a port."
                                ))
                            })?;
                        Ok((host.to_string(), port))
                    })
                    .collect::<Result<Vec<_>, ConnectorError>>()?,
            },
            tunnel: tunnel_settings(config, connect_timeout)?.map(|settings| {
                Arc::new(TunnelSlot {
                    settings,
                    open: tokio::sync::OnceCell::new(),
                })
            }),
        })
    }

    pub fn label(&self) -> String {
        format!("{}:{}/{}", self.host, self.port, self.database)
    }

    /// The address to connect to: the server, or the tunnel's local end.
    async fn address(&self) -> Result<(String, u16), ConnectorError> {
        let Some(slot) = &self.tunnel else {
            return Ok((self.host.clone(), self.port));
        };
        let tunnel = slot
            .open
            .get_or_try_init(|| async {
                let tunnel = Tunnel::open(slot.settings.clone(), &self.host, self.port)
                    .await
                    .map_err(|e| {
                        if e.retryable {
                            ConnectorError::retryable(e.message)
                        } else {
                            ConnectorError::fatal(e.message)
                        }
                    })?;
                Ok::<_, ConnectorError>(tunnel)
            })
            .await?;
        let local = tunnel.local_addr();
        Ok((local.ip().to_string(), local.port()))
    }

    fn options(&self, address: &(String, u16), ssl: Option<SslOpts>) -> OptsBuilder {
        let mut init = vec![
            format!("SET time_zone = '{}'", self.time_zone),
            "SET NAMES utf8mb4".to_string(),
        ];
        init.extend(self.init_commands.iter().cloned());
        OptsBuilder::default()
            .ip_or_hostname(address.0.clone())
            .tcp_port(address.1)
            .user(Some(self.user.clone()))
            .pass(self.password.clone())
            .db_name(Some(self.database.clone()))
            .socket(self.unix_socket.clone())
            .prefer_socket(false)
            .enable_cleartext_plugin(self.cleartext)
            // A server that is gone is noticed in minutes, not after the OS's two hours
            // (I-782); mysql_async sets the time, the OS the probes.
            .tcp_keepalive(Some(std::time::Duration::from_secs(30)))
            // Times as UTC text in the copy (or the session zone asked for); names and text
            // as UTF-8.
            .init(init)
            .ssl_opts(ssl)
    }

    fn ssl(&self) -> Option<SslOpts> {
        let roots = || {
            self.sslrootcert
                .as_ref()
                .map(|path| vec![std::path::PathBuf::from(path).into()])
                .unwrap_or_default()
        };
        let identity = match (&self.sslcert, &self.sslkey) {
            (Some(cert), Some(key)) => Some(mysql_async::ClientIdentity::new(
                std::path::PathBuf::from(cert).into(),
                std::path::PathBuf::from(key).into(),
            )),
            _ => None,
        };
        let mut opts = match self.sslmode {
            SslMode::Disable => return None,
            SslMode::Prefer | SslMode::Require => {
                SslOpts::default().with_danger_accept_invalid_certs(true)
            }
            // sslrootcert's CA alone: with the name unchecked, the public authorities would
            // pass any publicly trusted certificate (I-1051).
            SslMode::VerifyCa => SslOpts::default()
                .with_root_certs(roots())
                .with_disable_built_in_roots(true)
                .with_danger_skip_domain_validation(true),
            SslMode::VerifyFull => SslOpts::default().with_root_certs(roots()),
        };
        if self.tunnel.is_some() {
            // Through the tunnel the client connects to 127.0.0.1: the certificate is
            // checked against the server's own name.
            opts = opts.with_danger_tls_hostname_override(Some(self.host.clone()));
        }
        Some(opts.with_client_identity(identity))
    }
}

/// A connection, with TLS as `sslmode` says; `prefer` falls back to plain when the server has
/// no TLS.
pub(crate) async fn connect(s: &Settings) -> Result<Conn, ConnectorError> {
    // mysql_async takes rustls's process default, which is unset when more than one
    // provider is linked (the engine's full build has two): set it, if no one has.
    let _ = rustls::crypto::ring::default_provider().install_default();
    let address = s.address().await?;
    let attempt = |ssl| {
        let options = s.options(&address, ssl);
        async move {
            tokio::time::timeout(s.connect_timeout, Conn::new(options))
                .await
                .map_err(|_| {
                    ConnectorError::retryable(format!(
                        "MySQL {}: no answer within {} seconds",
                        s.label(),
                        s.connect_timeout.as_secs()
                    ))
                })?
                .map_err(|e| classify(&format!("connecting to {}", s.label()), &e))
        }
    };
    let mut result = match attempt(s.ssl()).await {
        Err(error) if s.sslmode == SslMode::Prefer && error.message.contains("SSL") => {
            attempt(None).await
        }
        found => found,
    };
    // `failover`: the next server, while the last one did not answer.
    if s.tunnel.is_none() {
        for server in &s.failover {
            match &result {
                Err(error) if error.retryable => {}
                _ => break,
            }
            let other = Settings {
                host: server.0.clone(),
                port: server.1,
                failover: Vec::new(),
                ..s.clone()
            };
            let ssl = other.ssl();
            result = tokio::time::timeout(
                other.connect_timeout,
                Conn::new(other.options(&(server.0.clone(), server.1), ssl)),
            )
            .await
            .map_err(|_| {
                ConnectorError::retryable(format!(
                    "MySQL {}: no answer within {} seconds",
                    other.label(),
                    other.connect_timeout.as_secs()
                ))
            })
            .and_then(|r| r.map_err(|e| classify(&format!("connecting to {}", other.label()), &e)));
        }
    }
    // Through a tunnel, a closed connection may stand for a channel the bastion refused.
    result.map_err(|error| {
        match s
            .tunnel
            .as_ref()
            .and_then(|slot| slot.open.get())
            .and_then(Tunnel::take_failure)
        {
            Some(failure) if failure.retryable => ConnectorError::retryable(failure.message),
            Some(failure) => ConnectorError::fatal(failure.message),
            None => error,
        }
    })
}

/// A server error that retrying cannot fix (access, a missing table, bad settings) is fatal;
/// the rest (I/O, a lost connection) are retried.
pub(crate) fn classify(doing: &str, error: &mysql_async::Error) -> ConnectorError {
    let message = format!("MySQL {doing}: {error}");
    match &error {
        mysql_async::Error::Server(server) => {
            // Access denied, unknown database or table, bad syntax, missing privilege.
            if matches!(
                server.code,
                1044 | 1045 | 1049 | 1064 | 1142 | 1146 | 1227 | 1236
            ) {
                ConnectorError::fatal(message)
            } else {
                ConnectorError::retryable(message)
            }
        }
        mysql_async::Error::Driver(driver) => {
            if matches!(driver, mysql_async::DriverError::NoClientSslFlagFromServer) {
                ConnectorError::fatal(format!("{message} (the server has no SSL)"))
            } else {
                ConnectorError::retryable(message)
            }
        }
        _ => ConnectorError::retryable(message),
    }
}

/// The server's binary log settings, and what change capture needs of them.
#[derive(Debug, Clone, Default)]
pub(crate) struct LogSettings {
    pub log_bin: bool,
    pub format: String,
    pub row_image: String,
    pub row_metadata: String,
    pub compression: bool,
    pub value_options: String,
    pub version: String,
}

impl LogSettings {
    pub async fn read(conn: &mut Conn) -> Result<LogSettings, mysql_async::Error> {
        let row: Option<(i64, String, String, String, i64, String, String)> = conn
            .query_first(
                "SELECT @@log_bin, @@binlog_format, @@binlog_row_image, @@binlog_row_metadata, \
                 @@binlog_transaction_compression, @@binlog_row_value_options, @@version",
            )
            .await?;
        let Some((log_bin, format, image, metadata, compression, options, version)) = row else {
            return Ok(LogSettings::default());
        };
        Ok(LogSettings {
            log_bin: log_bin == 1,
            format,
            row_image: image,
            row_metadata: metadata,
            compression: compression == 1,
            value_options: options,
            version,
        })
    }

    /// Each setting change capture cannot run with, as what to set.
    pub fn problems(&self) -> Vec<String> {
        let mut found = Vec::new();
        if !self.log_bin {
            found.push("log_bin is off: start the server with the binary log on.".to_string());
        }
        let need = [
            ("binlog_format", &self.format, "ROW"),
            ("binlog_row_image", &self.row_image, "FULL"),
            ("binlog_row_metadata", &self.row_metadata, "FULL"),
        ];
        for (name, value, wanted) in need {
            if !value.eq_ignore_ascii_case(wanted) {
                found.push(format!("{name} is {value}; set it to {wanted}."));
            }
        }
        if self.compression {
            found.push(
                "binlog_transaction_compression is ON: compressed transactions hide where each \
                 change is in the log; set it to OFF."
                    .to_string(),
            );
        }
        if !self.value_options.is_empty() {
            found.push(format!(
                "binlog_row_value_options is {}: partial JSON updates hold only the change; set \
                 it to ''.",
                self.value_options
            ));
        }
        found
    }
}

/// Where the server's binary log is now: its file and offset, and with `gtid_mode=ON` the
/// GTIDs it holds, read together (`SHOW BINARY LOG STATUS`, or `SHOW MASTER STATUS` before
/// 8.2).
pub(crate) struct LogStatus {
    pub file: String,
    pub offset: u64,
    pub gtids: Option<gtid::GtidSet>,
}

pub(crate) async fn log_status(conn: &mut Conn) -> Result<LogStatus, ConnectorError> {
    let gtid_mode: Option<String> = conn
        .query_first("SELECT @@gtid_mode")
        .await
        .map_err(|e| classify("reading gtid_mode", &e))?;
    let (file, offset, executed) = log_position_and_gtids(conn).await?;
    let gtids = if gtid_mode.as_deref() == Some("ON") {
        Some(
            gtid::GtidSet::parse(&executed)
                .map_err(|e| ConnectorError::fatal(format!("MySQL Executed_Gtid_Set: {e}")))?,
        )
    } else {
        None
    };
    Ok(LogStatus {
        file,
        offset,
        gtids,
    })
}

/// The server's current binary log file and offset.
pub(crate) async fn log_position(conn: &mut Conn) -> Result<(String, u64), ConnectorError> {
    let (file, offset, _) = log_position_and_gtids(conn).await?;
    Ok((file, offset))
}

async fn log_position_and_gtids(conn: &mut Conn) -> Result<(String, u64, String), ConnectorError> {
    let row: Option<mysql_async::Row> = match conn.query_first("SHOW BINARY LOG STATUS").await {
        Ok(row) => row,
        Err(mysql_async::Error::Server(server)) if server.code == 1064 => conn
            .query_first("SHOW MASTER STATUS")
            .await
            .map_err(|e| classify("reading the binary log position", &e))?,
        Err(error) => return Err(classify("reading the binary log position", &error)),
    };
    let row = row
        .ok_or_else(|| ConnectorError::fatal("MySQL has no binary log position: is log_bin on?"))?;
    let file: Option<String> = row.get(0);
    let position: Option<u64> = row.get(1);
    let executed: String = row
        .get::<Option<String>, _>(4)
        .flatten()
        .unwrap_or_default();
    match (file, position) {
        (Some(file), Some(position)) => Ok((file, position, executed)),
        _ => Err(ConnectorError::fatal(
            "MySQL answered SHOW BINARY LOG STATUS without a file and position.",
        )),
    }
}

/// The tables the stream reads: the named ones, or every table of the database.
pub(crate) async fn tables(
    conn: &mut Conn,
    s: &Settings,
) -> Result<Vec<(String, String)>, ConnectorError> {
    if !s.tables.is_empty() {
        return Ok(s.tables.clone());
    }
    conn.exec(
        "SELECT table_schema, table_name FROM information_schema.tables \
         WHERE table_schema = ? AND table_type = 'BASE TABLE' ORDER BY table_name",
        (s.database.clone(),),
    )
    .await
    .map_err(|e| classify("listing the tables", &e))
}

/// What the stream would find: the server's binary log settings, the user's privileges, the
/// tables and their keys. Only reads.
pub async fn check_source(config: &Value) -> ConnectionReport {
    let settings = match Settings::new(config) {
        Ok(settings) => settings,
        Err(error) => return ConnectionReport::failed(error.message),
    };
    let label = settings.label();
    let mut conn = match connect(&settings).await {
        Ok(conn) => conn,
        Err(error) => return ConnectionReport::failed(format!("Could not connect: {error}")),
    };
    let mut report =
        ConnectionReport::passed(format!("Connected to {label} as {}.", settings.user));
    match LogSettings::read(&mut conn).await {
        Ok(log) => {
            report = report
                .fact("version", &log.version)
                .fact("binlog_format", &log.format)
                .fact("binlog_row_image", &log.row_image)
                .fact("binlog_row_metadata", &log.row_metadata);
            for problem in log.problems() {
                report = report.fail(problem);
            }
        }
        Err(error) => {
            return report.fail(format!("Could not read the binary log settings: {error}"));
        }
    }
    match log_position(&mut conn).await {
        Ok((file, position)) => report = report.fact("binary log", &format!("{file}:{position}")),
        Err(error) => {
            report = report.fail(format!(
                "{} The user needs REPLICATION CLIENT.",
                error.message
            ));
        }
    }
    let grants: Vec<String> = conn
        .query("SHOW GRANTS FOR CURRENT_USER()")
        .await
        .unwrap_or_default();
    let granted = grants.join(" ").to_ascii_uppercase();
    if !(granted.contains("REPLICATION SLAVE") || granted.contains("ALL PRIVILEGES")) {
        report = report.warn(
            "No REPLICATION SLAVE grant was found (it may come from a role): reading the binary \
             log needs it.",
        );
    }
    match tables(&mut conn, &settings).await {
        Ok(found) => {
            report = report.fact("tables", &found.len());
            if found.is_empty() {
                report = report.fail(format!("{} has no tables to read.", settings.database));
            }
        }
        Err(error) => report = report.fail(error.message),
    }
    let _ = conn.disconnect().await;
    report
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;

    /// The test server's settings from `MAGE_TEST_MYSQL_URL` (mysql://user:password@host:port/db).
    pub fn server() -> Option<Value> {
        let url = std::env::var("MAGE_TEST_MYSQL_URL").ok()?;
        let rest = url.strip_prefix("mysql://")?;
        let (credentials, rest) = rest.split_once('@')?;
        let (user, password) = credentials.split_once(':').unwrap_or((credentials, ""));
        let (address, database) = rest.split_once('/')?;
        let (host, port) = address.split_once(':').unwrap_or((address, "3306"));
        Some(serde_json::json!({
            "host": host, "port": port, "user": user, "password": password,
            "database": database, "sslmode": "disable",
        }))
    }

    #[test]
    fn settings_name_tables_in_the_database_and_refuse_bad_values() {
        let settings = Settings::new(&serde_json::json!({
            "host": "db", "database": "shop", "user": "reader",
            "tables": ["orders", "audit.events"], "server_id": 77, "snapshot": "initial",
        }))
        .unwrap();
        assert_eq!(
            settings.tables,
            [
                ("shop".into(), "orders".into()),
                ("audit".into(), "events".into())
            ]
        );
        assert_eq!(
            (settings.port, settings.server_id, settings.snapshot),
            (3306, Some(77), true)
        );
        assert_eq!(settings.sslmode, SslMode::Prefer);
        for (key, value, said) in [
            ("server_id", "0", "server_id 0"),
            ("snapshot", "always", "snapshot is initial or never"),
            ("sslmode", "maybe", "sslmode is disable"),
        ] {
            let mut config = serde_json::json!({"host": "db", "database": "shop", "user": "r"});
            config[key] = value.into();
            let error = Settings::new(&config).unwrap_err();
            assert!(error.message.contains(said), "{}", error.message);
            assert!(!error.retryable);
        }
    }

    #[test]
    fn verify_ca_trusts_its_root_file_alone() {
        let config = serde_json::json!({
            "host": "db", "database": "shop", "user": "r", "sslmode": "verify-ca",
        });
        let error = Settings::new(&config).unwrap_err();
        assert!(error.message.contains("sslrootcert"), "{}", error.message);
        let mut config = config;
        config["sslrootcert"] = "/ca.pem".into();
        let ssl = Settings::new(&config).unwrap().ssl().unwrap();
        assert!(ssl.disable_built_in_roots());
        assert!(ssl.skip_domain_validation());
        config["sslmode"] = "verify-full".into();
        let ssl = Settings::new(&config).unwrap().ssl().unwrap();
        assert!(!ssl.disable_built_in_roots() && !ssl.skip_domain_validation());
    }

    #[test]
    fn each_binary_log_setting_says_what_to_set() {
        let log = LogSettings {
            log_bin: true,
            format: "MIXED".into(),
            row_image: "MINIMAL".into(),
            row_metadata: "MINIMAL".into(),
            compression: true,
            value_options: "PARTIAL_JSON".into(),
            version: "8.4.0".into(),
        };
        let found = log.problems().join("\n");
        for expected in [
            "binlog_format is MIXED; set it to ROW",
            "binlog_row_image is MINIMAL; set it to FULL",
            "binlog_row_metadata is MINIMAL; set it to FULL",
            "binlog_transaction_compression is ON",
            "binlog_row_value_options is PARTIAL_JSON",
        ] {
            assert!(found.contains(expected), "{found}");
        }
        let ready = LogSettings {
            log_bin: true,
            format: "ROW".into(),
            row_image: "FULL".into(),
            row_metadata: "FULL".into(),
            ..Default::default()
        };
        assert!(ready.problems().is_empty());
    }

    #[tokio::test]
    async fn the_check_names_the_settings_change_capture_needs() {
        let Some(config) = server() else {
            eprintln!("MAGE_TEST_MYSQL_URL is not set: skipped");
            return;
        };
        let report = check_source(&config).await;
        let facts: std::collections::BTreeMap<_, _> = report.facts.iter().cloned().collect();
        assert_eq!(facts.get("binlog_format").map(String::as_str), Some("ROW"));
        assert!(facts.contains_key("binary log"), "{report:?}");
    }
}
