//! What the MySQL Singer source and destination share (ADR-0050): their config as the
//! Python programs take it, the connection, and which failures a retry can mend.

use mage_singer::{PyValue, SingerError};
use mysql_async::Conn;

use crate::{Settings, connect};

/// Why a config runs on the Python program, if it does.
pub fn needs_python(config: &PyValue) -> Option<&'static str> {
    if config.get("connection_method").and_then(PyValue::as_str) == Some("ssh_tunnel") {
        return Some("connection_method ssh_tunnel is the Python program's");
    }
    if config.get("conn_kwargs").is_some_and(PyValue::truthy) {
        return Some("conn_kwargs are mysql-connector's arguments, which the Python program takes");
    }
    None
}

/// The connection settings of a Python program's config (`host`, `port`, `database`,
/// `username`, `password`), refusing what only the Python program does.
pub(crate) fn settings(config: &PyValue) -> Result<Settings, SingerError> {
    if let Some(reason) = needs_python(config) {
        return Err(SingerError::Invalid(format!(
            "{reason}: run it with MAGE_SINGER_RUNTIME=python."
        )));
    }
    let json: serde_json::Value = serde_json::from_str(&config.dumps())
        .map_err(|e| SingerError::Invalid(format!("The config: {e}")))?;
    // The stream source's wording ("MySQL source settings need host") is the config's here,
    // a destination's as well as a source's.
    Settings::new(&json).map_err(|e| {
        SingerError::Invalid(
            e.message
                .replace("MySQL source settings need", "The config needs"),
        )
    })
}

pub(crate) async fn open(settings: &Settings) -> Result<Conn, SingerError> {
    connect(settings).await.map_err(|e| {
        if e.retryable {
            SingerError::Retryable(e.message)
        } else {
            SingerError::Invalid(e.message)
        }
    })
}

/// Server errors a new attempt can get past: the connection or server going away, a
/// deadlock, a lock wait, too many connections, a killed query.
const TRANSIENT: [u16; 15] = [
    1040, 1053, 1152, 1158, 1159, 1160, 1161, 1205, 1213, 1317, 1927, 2006, 2013, 3032, 4031,
];

/// A failure, retryable when the connection or the server's state caused it; a value,
/// a missing table or a refused statement fails at once.
pub(crate) fn error(doing: &str, e: mysql_async::Error) -> SingerError {
    let message = format!("MySQL {doing}: {e}");
    match &e {
        mysql_async::Error::Server(server) if TRANSIENT.contains(&server.code) => {
            SingerError::Retryable(message)
        }
        mysql_async::Error::Server(_) | mysql_async::Error::Url(_) => SingerError::Invalid(message),
        mysql_async::Error::Driver(mysql_async::DriverError::NoClientSslFlagFromServer) => {
            SingerError::Invalid(format!("{message} (the server has no SSL)"))
        }
        _ => SingerError::Retryable(message),
    }
}

/// Ends a connection on the runtime (a connection dropped outside one is not told).
pub(crate) fn close(handle: &tokio::runtime::Handle, conn: Option<Conn>) {
    if let Some(conn) = conn {
        handle.block_on(async {
            let _ =
                tokio::time::timeout(std::time::Duration::from_secs(2), conn.disconnect()).await;
        });
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn configs_the_python_programs_keep() {
        let config = |text: &str| PyValue::parse(text).unwrap();
        assert!(needs_python(&config(r#"{"connection_method": "ssh_tunnel"}"#)).is_some());
        assert!(needs_python(&config(r#"{"conn_kwargs": {"ssl_ca": "x"}}"#)).is_some());
        assert!(
            needs_python(&config(
                r#"{"conn_kwargs": {}, "connection_method": "direct"}"#
            ))
            .is_none()
        );
    }

    #[test]
    fn a_missing_setting_is_named_for_the_config() {
        let error = settings(&PyValue::parse(r#"{"database": "d", "username": "u"}"#).unwrap())
            .err()
            .unwrap();
        assert_eq!(
            error.to_string(),
            "The config need host.".replace("need", "needs")
        );
    }

    #[test]
    fn only_transient_failures_retry() {
        let server = |code| {
            mysql_async::Error::Server(mysql_async::ServerError {
                code,
                message: "m".into(),
                state: "HY000".into(),
            })
        };
        assert!(error("x", server(1213)).is_retryable());
        assert!(error("x", server(1205)).is_retryable());
        assert!(!error("x", server(1062)).is_retryable());
        assert!(!error("x", server(1366)).is_retryable());
        assert!(!error("x", server(1146)).is_retryable());
    }
}
