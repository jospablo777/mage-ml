//! What the MySQL Singer source and destination share (ADR-0050): their config as the
//! Python programs take it, the connection, and which failures a retry can mend.

use mage_singer::{PyValue, SingerError};
use mysql_async::Conn;

use crate::{Settings, connect};

/// `conn_kwargs`, mysql-connector's arguments, as the engine's settings: TLS (`ssl_ca`,
/// `ssl_cert`, `ssl_key`, `ssl_disabled`, `ssl_verify_cert`, `ssl_verify_identity`),
/// `connection_timeout`, `time_zone`, and the ones that change nothing here (`charset` for
/// UTF-8, `use_pure`, `buffered`, `compress`, `autocommit`). Any other is refused by name,
/// rather than ignored.
fn connection_arguments(
    arguments: &PyValue,
    json: &mut serde_json::Map<String, serde_json::Value>,
) -> Result<(), SingerError> {
    let refuse = |message: String| SingerError::Invalid(format!("conn_kwargs: {message}"));
    let Some(fields) = arguments.as_dict() else {
        return Err(refuse("a map of mysql-connector arguments".into()));
    };
    let flag = |key: &str| fields.iter().any(|(k, v)| k == key && v.truthy());
    let text = |key: &str| {
        fields
            .iter()
            .find(|(k, _)| k == key)
            .and_then(|(_, v)| v.py_str())
            .filter(|v| v != "None")
    };
    for (key, value) in fields {
        match key.as_str() {
            "ssl_ca"
            | "ssl_cert"
            | "ssl_key"
            | "ssl_disabled"
            | "ssl_verify_cert"
            | "ssl_verify_identity"
            | "connection_timeout"
            | "connect_timeout"
            | "time_zone"
            | "use_pure"
            | "buffered"
            | "compress"
            | "autocommit" => {}
            "charset" => {
                let charset = value.py_str().unwrap_or_default().to_lowercase();
                if !["utf8mb4", "utf8", "utf8mb3"].contains(&charset.as_str()) {
                    return Err(refuse(format!(
                        "charset {charset}: the engine reads and writes UTF-8 (utf8mb4)"
                    )));
                }
            }
            other => {
                return Err(refuse(format!(
                    "{other} is not one the engine takes (ssl_ca, ssl_cert, ssl_key, \
                     ssl_disabled, ssl_verify_cert, ssl_verify_identity, connection_timeout, \
                     time_zone, charset)"
                )));
            }
        }
    }
    let mode = if flag("ssl_disabled") {
        "disable"
    } else if flag("ssl_verify_identity") {
        "verify-full"
    } else if flag("ssl_verify_cert") {
        "verify-ca"
    } else if text("ssl_ca").is_some() || text("ssl_cert").is_some() {
        // mysql-connector with certificates and no verification: TLS, not verified.
        "require"
    } else {
        "prefer"
    };
    json.insert("sslmode".into(), mode.into());
    for (from, to) in [
        ("ssl_ca", "sslrootcert"),
        ("ssl_cert", "sslcert"),
        ("ssl_key", "sslkey"),
    ] {
        if let Some(path) = text(from) {
            json.insert(to.into(), path.into());
        }
    }
    if text("ssl_cert").is_some() != text("ssl_key").is_some() {
        return Err(refuse("ssl_cert and ssl_key go together".into()));
    }
    if let Some(seconds) = text("connection_timeout").or_else(|| text("connect_timeout")) {
        json.insert("connect_timeout".into(), seconds.into());
    }
    if let Some(zone) = text("time_zone") {
        json.insert("time_zone".into(), zone.into());
    }
    Ok(())
}

/// The connection settings of a Python program's config (`host`, `port`, `database`,
/// `username`, `password`, `conn_kwargs`, and the SSH tunnel's `connection_method` and
/// `ssh_*` keys).
pub(crate) fn settings(config: &PyValue) -> Result<Settings, SingerError> {
    let mut json: serde_json::Value = serde_json::from_str(&config.dumps())
        .map_err(|e| SingerError::Invalid(format!("The config: {e}")))?;
    if let Some(arguments) = config.get("conn_kwargs").filter(|a| a.truthy())
        && let Some(object) = json.as_object_mut()
    {
        connection_arguments(arguments, object)?;
    }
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
    fn ssh_tunnel_settings_are_read_as_the_python_programs_read_them() {
        use mage_ssh_tunnel::{Auth, HostKey};

        let read = |extra: &str| {
            settings(
                &PyValue::parse(&format!(
                    r#"{{"host": "db", "database": "d", "username": "u", {extra}}}"#
                ))
                .unwrap(),
            )
        };
        // The template's empty keys are absent (Python read an empty ssh_pkey as a key).
        let template = read(
            r#""connection_method": "ssh_tunnel", "ssh_host": "bastion", "ssh_port": 2222,
               "ssh_username": "me", "ssh_password": " pass word ", "ssh_pkey": """#,
        )
        .unwrap();
        let tunnel = &template.tunnel.as_ref().unwrap().settings;
        assert_eq!((tunnel.host.as_str(), tunnel.port), ("bastion", 2222));
        assert_eq!(tunnel.user, "me");
        assert_eq!(tunnel.auth, Auth::Password(" pass word ".into()));
        assert_eq!(tunnel.host_key, HostKey::Any);
        let keyed = read(
            r#""connection_method": "ssh_tunnel", "ssh_host": "b", "ssh_username": "me",
               "ssh_pkey": "/keys/id", "ssh_pkey_passphrase": "p", "ssh_password": "x",
               "ssh_host_key": "SHA256:abc""#,
        )
        .unwrap();
        let tunnel = &keyed.tunnel.as_ref().unwrap().settings;
        assert_eq!(tunnel.port, 22);
        assert_eq!(
            tunnel.auth,
            Auth::Key {
                key: "/keys/id".into(),
                passphrase: Some("p".into())
            }
        );
        assert_eq!(tunnel.host_key, HostKey::Pinned("SHA256:abc".into()));
        let known = read(
            r#""connection_method": "ssh_tunnel", "ssh_host": "b", "ssh_username": "me",
               "ssh_password": "x", "ssh_known_hosts": "/home/me/.ssh/known_hosts""#,
        )
        .unwrap();
        assert_eq!(
            known.tunnel.as_ref().unwrap().settings.host_key,
            HostKey::KnownHosts("/home/me/.ssh/known_hosts".into())
        );
        assert!(
            read(r#""connection_method": "direct""#)
                .unwrap()
                .tunnel
                .is_none()
        );
        for (extra, says) in [
            (
                r#""connection_method": "ssh_tunnel", "ssh_username": "me", "ssh_password": "x""#,
                "needs ssh_host",
            ),
            (
                r#""connection_method": "ssh_tunnel", "ssh_host": "b", "ssh_password": "x""#,
                "needs ssh_username",
            ),
            (
                r#""connection_method": "ssh_tunnel", "ssh_host": "b", "ssh_username": "me""#,
                "ssh_password or ssh_pkey",
            ),
            (
                r#""connection_method": "ssh_tunnel", "ssh_host": "b", "ssh_username": "me", "ssh_password": "x", "ssh_port": "ssh""#,
                "ssh_port",
            ),
            (r#""connection_method": "vpn""#, "direct or ssh_tunnel"),
        ] {
            let error = read(extra).unwrap_err().to_string();
            assert!(error.contains(says), "{error}");
        }
    }

    fn with(arguments: &str) -> Result<Settings, SingerError> {
        settings(
            &PyValue::parse(&format!(
                r#"{{"host": "h", "database": "d", "username": "u", "conn_kwargs": {arguments}}}"#
            ))
            .unwrap(),
        )
    }

    #[test]
    fn mysql_connector_arguments_become_the_engines_settings() {
        let plain = with("{}").unwrap();
        assert_eq!(plain.sslmode, crate::SslMode::Prefer);
        assert_eq!(plain.time_zone, "+00:00");
        let tls = with(
            r#"{"ssl_ca": "/ca.pem", "ssl_cert": "/c.pem", "ssl_key": "/k.pem",
                "connection_timeout": 30, "time_zone": "+02:00", "charset": "utf8mb4",
                "use_pure": true}"#,
        )
        .unwrap();
        // Certificates without verification: TLS, as mysql-connector makes it.
        assert_eq!(tls.sslmode, crate::SslMode::Require);
        assert_eq!(tls.sslrootcert.as_deref(), Some("/ca.pem"));
        assert_eq!(tls.sslcert.as_deref(), Some("/c.pem"));
        assert_eq!(tls.sslkey.as_deref(), Some("/k.pem"));
        assert_eq!(tls.connect_timeout, std::time::Duration::from_secs(30));
        assert_eq!(tls.time_zone, "+02:00");
        let verify = |a| with(a).unwrap().sslmode;
        assert_eq!(
            verify(r#"{"ssl_ca": "/ca.pem", "ssl_verify_cert": true}"#),
            crate::SslMode::VerifyCa
        );
        assert_eq!(
            verify(r#"{"ssl_verify_identity": true}"#),
            crate::SslMode::VerifyFull
        );
        assert_eq!(verify(r#"{"ssl_disabled": true}"#), crate::SslMode::Disable);
        let refused = |a: &str| with(a).err().unwrap().to_string();
        assert!(refused(r#"{"raw": true}"#).contains("raw is not one the engine takes"));
        assert!(refused(r#"{"charset": "latin1"}"#).contains("charset latin1"));
        assert!(refused(r#"{"ssl_cert": "/c.pem"}"#).contains("ssl_cert and ssl_key"));
        assert!(refused(r#"{"time_zone": "x'; DROP"}"#).contains("time_zone"));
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
