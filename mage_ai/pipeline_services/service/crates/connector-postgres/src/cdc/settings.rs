//! The source settings: connection, slot, publication, tables and snapshot.

use super::{ConnectorError, Duration, Target, Value, flag, parse_lsn, text, tls_mode};

#[derive(Debug, Clone)]
pub(crate) struct Settings {
    pub(crate) host: String,
    pub(crate) port: u16,
    pub(crate) database: String,
    pub(crate) user: String,
    pub(crate) password: Option<String>,
    pub(crate) slot: String,
    pub(crate) publication: String,
    /// schema.table
    pub(crate) tables: Vec<String>,
    pub(crate) create_slot: bool,
    pub(crate) start_lsn: u64,
    /// `snapshot: initial`: copy the tables' rows before the changes (ADR-0045).
    pub(crate) snapshot: bool,
    pub(crate) sslmode: Option<String>,
    pub(crate) sslrootcert: Option<String>,
    pub(crate) connect_timeout: Duration,
}

impl Settings {
    pub(crate) fn new(config: &Value) -> Result<Settings, ConnectorError> {
        let need = |key: &str| {
            text(config, key).ok_or_else(|| {
                ConnectorError::fatal(format!("PostgreSQL source settings need {key}."))
            })
        };
        let port = text(config, "port")
            .unwrap_or_else(|| "5432".into())
            .parse::<u16>()
            .map_err(|_| ConnectorError::fatal("PostgreSQL port is a number."))?;
        let tables: Vec<String> = match config.get("tables") {
            Some(Value::Array(items)) => items
                .iter()
                .filter_map(Value::as_str)
                .map(str::to_string)
                .collect(),
            Some(Value::String(list)) => list.split(',').map(str::to_string).collect(),
            _ => Vec::new(),
        };
        let tables = tables
            .iter()
            .map(|t| t.trim())
            .filter(|t| !t.is_empty())
            .map(|t| {
                if t.contains('.') {
                    t.to_string()
                } else {
                    format!("public.{t}")
                }
            })
            .collect();
        let start_lsn = match text(config, "start_lsn") {
            Some(lsn) => parse_lsn(&lsn).ok_or_else(|| {
                ConnectorError::fatal(format!(
                    "PostgreSQL start_lsn {lsn} is not a log position such as 0/16B3748."
                ))
            })?,
            None => 0,
        };
        let settings = Settings {
            host: need("host")?,
            port,
            database: need("database")?,
            user: text(config, "user")
                .or_else(|| text(config, "username"))
                .ok_or_else(|| ConnectorError::fatal("PostgreSQL source settings need user."))?,
            password: text(config, "password"),
            slot: text(config, "replication_slot").unwrap_or_else(|| "mage_slot".into()),
            publication: text(config, "publication_name").unwrap_or_else(|| "mage_pub".into()),
            tables,
            create_slot: flag(config, "create_slot", true),
            start_lsn,
            snapshot: match text(config, "snapshot").as_deref() {
                None | Some("never") => false,
                Some("initial") => true,
                Some(other) => {
                    return Err(ConnectorError::fatal(format!(
                        "PostgreSQL snapshot is initial or never, not {other}."
                    )));
                }
            },
            sslmode: text(config, "sslmode"),
            sslrootcert: text(config, "sslrootcert"),
            connect_timeout: Duration::from_secs(
                text(config, "connect_timeout")
                    .and_then(|t| t.parse().ok())
                    .unwrap_or(10),
            ),
        };
        // Checked now, so a bad mode or certificate stops the service at start-up.
        tls_mode(settings.sslmode.as_deref(), settings.sslrootcert.as_deref())?;
        Ok(settings)
    }

    pub(crate) fn target(&self) -> Target<'_> {
        Target {
            host: &self.host,
            port: self.port,
            database: &self.database,
            user: &self.user,
            password: self.password.as_deref(),
            sslmode: self.sslmode.as_deref(),
            sslrootcert: self.sslrootcert.as_deref(),
            connect_timeout: self.connect_timeout,
        }
    }
}
