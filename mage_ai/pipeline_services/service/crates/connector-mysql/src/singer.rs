//! What the MySQL Singer source and destination share (ADR-0050): their config as the
//! Python programs take it, the connection, and which failures a retry can mend.

use mage_singer::{PyValue, SingerError};
use mysql_async::Conn;

use crate::{Settings, connect};

/// mysql-connector's arguments the engine takes as they are written and that change
/// nothing in what it reads and writes: it pools, buffers and commits itself, decodes text
/// itself, and notices a dead server by TCP keepalive within a minute (the purpose of the
/// client timeouts).
const NO_EFFECT: &[&str] = &[
    "use_pure",
    "buffered",
    "compress",
    "autocommit",
    "use_unicode",
    "consume_results",
    "get_warnings",
    "pool_name",
    "pool_size",
    "pool_reset_session",
    "client_flags",
    "allow_local_infile",
    "allow_local_infile_in_path",
    "converter_str_fallback",
    "read_timeout",
    "write_timeout",
    "tls_versions",
    "tls_ciphersuites",
    "force_ipv6",
    "connection_attributes",
];

/// mysql-connector's arguments the engine cannot honour, and why.
fn not_taken(key: &str) -> Option<&'static str> {
    Some(match key {
        "raw" => "it returns undecoded bytes, which MageML's records never held",
        "converter_class" => "it names a Python class",
        "dsn" => "mysql-connector does not take it either",
        "kerberos_auth_mode" | "krb_service_principal" => {
            "Kerberos sign-in is not available in the engine; use a MySQL password"
        }
        "oci_config_file" | "oci_config_profile" => {
            "OCI IAM sign-in is not available in the engine; use a MySQL password"
        }
        "webauthn_callback" | "fido_callback" => "it asks a person for a security key",
        "openid_token_file" => "OpenID Connect sign-in is not available in the engine",
        "password1" | "password2" | "password3" => {
            "multi-factor passwords are not available in the engine"
        }
        _ => return None,
    })
}

/// mysql-connector's auth plugins: the ones the engine signs in with.
fn auth_plugin(plugin: &str) -> Result<bool, String> {
    match plugin {
        "" | "mysql_native_password" | "caching_sha2_password" | "sha256_password" => Ok(false),
        // Sent as it is: TLS (sslmode) keeps it from the network.
        "mysql_clear_password" => Ok(true),
        other => Err(format!(
            "auth_plugin {other}: the engine signs in with mysql_native_password, \
             caching_sha2_password, sha256_password or mysql_clear_password"
        )),
    }
}

/// A MySQL string literal of `text`.
fn sql_text(text: &str) -> String {
    format!("'{}'", text.replace('\\', "\\\\").replace('\'', "''"))
}

/// The groups of option files (`option_files`, `option_groups`), as mysql-connector reads
/// them: `[client]` and `[connector_python]` unless groups are named, `!include` followed,
/// later values winning. Keys with `-` and `_` alike.
fn option_file_values(
    files: &[String],
    groups: &[String],
) -> Result<std::collections::BTreeMap<String, String>, String> {
    let groups: Vec<String> = if groups.is_empty() {
        vec!["client".into(), "connector_python".into()]
    } else {
        groups.to_vec()
    };
    let mut values = std::collections::BTreeMap::new();
    let mut pending: Vec<std::path::PathBuf> = files.iter().map(Into::into).collect();
    let mut seen = std::collections::HashSet::new();
    pending.reverse();
    while let Some(path) = pending.pop() {
        if !seen.insert(path.clone()) {
            continue;
        }
        let text = std::fs::read_to_string(&path)
            .map_err(|e| format!("option file {}: {e}", path.display()))?;
        let mut group: Option<String> = None;
        let mut includes = Vec::new();
        for line in text.lines() {
            let line = line.trim();
            if line.is_empty() || line.starts_with('#') || line.starts_with(';') {
                continue;
            }
            if let Some(included) = line.strip_prefix("!include ") {
                includes.push(std::path::PathBuf::from(included.trim()));
                continue;
            }
            if line.starts_with('!') {
                continue;
            }
            if let Some(name) = line.strip_prefix('[').and_then(|l| l.strip_suffix(']')) {
                group = Some(name.trim().to_string());
                continue;
            }
            if !group.as_ref().is_some_and(|g| groups.contains(g)) {
                continue;
            }
            let (key, value) = line.split_once('=').unwrap_or((line, ""));
            let value = value.trim();
            let value = value
                .strip_prefix('"')
                .and_then(|v| v.strip_suffix('"'))
                .or_else(|| value.strip_prefix('\'').and_then(|v| v.strip_suffix('\'')))
                .unwrap_or(value);
            values.insert(key.trim().replace('-', "_"), value.to_string());
        }
        for included in includes.into_iter().rev() {
            pending.push(included);
        }
    }
    Ok(values)
}

/// `conn_kwargs`, mysql-connector's arguments, as the engine's settings: TLS (`ssl_ca`,
/// `ssl_cert`, `ssl_key`, `ssl_disabled`, `ssl_verify_cert`, `ssl_verify_identity`),
/// `connection_timeout`, `time_zone`, `sql_mode`, `init_command`, a utf8mb4 `collation`,
/// `charset`, `unix_socket`, `auth_plugin`, `raise_on_warnings`, `failover` (other servers'
/// `host` and `port`, tried in order when one does not answer), `option_files` and
/// `option_groups` (values the config does not set); the arguments in [`NO_EFFECT`] change
/// nothing here. The others are refused by name, with the reason.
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
    let mut init: Vec<serde_json::Value> = Vec::new();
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
            | "unix_socket"
            | "raise_on_warnings"
            | "option_files"
            | "option_groups"
            | "init_command"
            | "sql_mode"
            | "failover" => {}
            "charset" => {}
            "collation" => {
                let collation = value.py_str().unwrap_or_default();
                if !collation
                    .chars()
                    .all(|c| c.is_ascii_alphanumeric() || c == '_')
                {
                    return Err(refuse(format!("collation {collation:?} is not a name")));
                }
                // The connection is utf8mb4; a collation of another character set leaves it
                // as it is (the server converts the text either way).
                if collation.starts_with("utf8mb4_") {
                    init.push(format!("SET NAMES utf8mb4 COLLATE {collation}").into());
                }
            }
            "auth_plugin" => {
                let plugin = value.py_str().unwrap_or_default();
                if auth_plugin(&plugin).map_err(refuse)? {
                    json.insert("enable_cleartext_plugin".into(), true.into());
                }
            }
            other if NO_EFFECT.contains(&other) => {}
            other => {
                return Err(refuse(match not_taken(other) {
                    Some(why) => format!("{other} is not taken: {why}"),
                    None => format!(
                        "{other} is not one of mysql-connector's arguments the engine knows"
                    ),
                }));
            }
        }
    }
    // Option files first: the config and conn_kwargs win over them.
    let list = |key: &str| -> Vec<String> {
        match fields.iter().find(|(k, _)| k == key).map(|(_, v)| v) {
            Some(PyValue::List(items)) => items.iter().filter_map(PyValue::py_str).collect(),
            Some(v) => v.py_str().map(|s| vec![s]).unwrap_or_default(),
            None => Vec::new(),
        }
    };
    let files = list("option_files");
    if !files.is_empty() {
        let found = option_file_values(&files, &list("option_groups")).map_err(refuse)?;
        for (from, to) in [
            ("host", "host"),
            ("port", "port"),
            ("user", "username"),
            ("password", "password"),
            ("database", "database"),
            ("socket", "unix_socket"),
            ("ssl_ca", "sslrootcert"),
            ("ssl_cert", "sslcert"),
            ("ssl_key", "sslkey"),
            ("connect_timeout", "connect_timeout"),
        ] {
            if let Some(value) = found.get(from)
                && json.get(to).is_none_or(|v| v.is_null() || v == "")
            {
                json.insert(to.into(), value.clone().into());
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
    if json.get("sslcert").is_some() != json.get("sslkey").is_some() {
        return Err(refuse("ssl_cert and ssl_key go together".into()));
    }
    if let Some(seconds) = text("connection_timeout").or_else(|| text("connect_timeout")) {
        json.insert("connect_timeout".into(), seconds.into());
    }
    if let Some(zone) = text("time_zone") {
        json.insert("time_zone".into(), zone.into());
    }
    if let Some(mode) = text("sql_mode") {
        init.push(format!("SET SESSION sql_mode = {}", sql_text(&mode)).into());
    }
    if let Some(command) = text("init_command") {
        init.push(command.into());
    }
    if !init.is_empty() {
        json.insert("init_commands".into(), init.into());
    }
    if let Some(socket) = text("unix_socket") {
        json.insert("unix_socket".into(), socket.into());
    }
    if flag("raise_on_warnings") {
        json.insert("raise_on_warnings".into(), true.into());
    }
    if let Some(PyValue::List(servers)) =
        fields.iter().find(|(k, _)| k == "failover").map(|(_, v)| v)
    {
        let mut out = Vec::new();
        for server in servers {
            let Some(entries) = server.as_dict() else {
                return Err(refuse("failover is a list of {host, port}".into()));
            };
            for (key, _) in entries {
                if !["host", "port"].contains(&key.as_str()) {
                    return Err(refuse(format!(
                        "failover {key}: the engine takes each server's host and port, with the \
                         config's user and password"
                    )));
                }
            }
            let host = server
                .get("host")
                .and_then(PyValue::py_str)
                .ok_or_else(|| refuse("each failover server needs host".into()))?;
            let port = server
                .get("port")
                .and_then(PyValue::py_str)
                .unwrap_or_else(|| "3306".into());
            out.push(serde_json::json!({"host": host, "port": port}));
        }
        json.insert("failover".into(), out.into());
    }
    Ok(())
}

/// The connection settings of a Python program's config (`host`, `port`, `database`,
/// `username`, `password`, `conn_kwargs`, and the SSH tunnel's `connection_method` and
/// `ssh_*` keys), and of singer-io's tap-mysql (`SINGER_GAPS` E1).
pub(crate) fn settings(config: &PyValue) -> Result<Settings, SingerError> {
    let mut json: serde_json::Value = serde_json::from_str(&config.dumps())
        .map_err(|e| SingerError::Invalid(format!("The config: {e}")))?;
    if let Some(arguments) = config.get("conn_kwargs").filter(|a| a.truthy())
        && let Some(object) = json.as_object_mut()
    {
        connection_arguments(arguments, object)?;
    }
    if let Some(object) = json.as_object_mut() {
        tap_mysql_settings(object)?;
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

/// singer-io tap-mysql's names for settings MageML has under its own: `session_sqls` run
/// after connecting (`init_commands`); `ssl` with `check_hostname` and `verify_mode` (both
/// on by default, as the tap has them) as an `sslmode`; `ssl_ca`, `ssl_cert`, `ssl_key` as
/// the certificate files; one database in `filter_dbs` as `database` (MageML's source reads
/// one database, so several are refused by name). A MageML name given too wins.
fn tap_mysql_settings(
    json: &mut serde_json::Map<String, serde_json::Value>,
) -> Result<(), SingerError> {
    use serde_json::Value;
    let truthy = |value: Option<&Value>, default: bool| match value {
        None | Some(Value::Null) => default,
        Some(Value::Bool(b)) => *b,
        Some(Value::String(s)) => matches!(s.to_lowercase().as_str(), "true" | "1" | "yes"),
        Some(Value::Number(n)) => n.as_i64() != Some(0),
        Some(_) => true,
    };
    if let Some(Value::Array(sqls)) = json.get("session_sqls").cloned() {
        let commands = json
            .entry("init_commands")
            .or_insert_with(|| Value::Array(Vec::new()));
        if let Value::Array(commands) = commands {
            commands.extend(sqls.into_iter().filter(Value::is_string));
        }
    }
    if json.get("sslmode").is_none() && json.contains_key("ssl") {
        let mode = if !truthy(json.get("ssl"), false) {
            "disable"
        } else if !truthy(json.get("verify_mode"), true) {
            "require"
        } else if !truthy(json.get("check_hostname"), true) {
            "verify-ca"
        } else {
            "verify-full"
        };
        json.insert("sslmode".into(), mode.into());
    }
    for (tap, ours) in [
        ("ssl_ca", "sslrootcert"),
        ("ssl_cert", "sslcert"),
        ("ssl_key", "sslkey"),
    ] {
        if json.get(ours).is_none()
            && let Some(value) = json.get(tap).cloned()
        {
            json.insert(ours.into(), value);
        }
    }
    let missing = |key: &str| match json.get(key) {
        None | Some(Value::Null) => true,
        Some(Value::String(s)) => s.is_empty(),
        Some(_) => false,
    };
    if missing("database")
        && let Some(Value::String(filter)) = json.get("filter_dbs").cloned()
    {
        let databases: Vec<&str> = filter
            .split(',')
            .map(str::trim)
            .filter(|d| !d.is_empty())
            .collect();
        match databases.as_slice() {
            [one] => {
                json.insert("database".into(), (*one).into());
            }
            [] => {}
            _ => {
                return Err(SingerError::Invalid(format!(
                    "filter_dbs names {} databases; MageML's MySQL source reads one: set \
                     database, and a source for each database.",
                    databases.len()
                )));
            }
        }
    }
    Ok(())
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
pub(crate) fn error(doing: &str, e: &mysql_async::Error) -> SingerError {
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
    fn tap_mysql_settings_take_their_place() {
        let read = |extra: &str| {
            settings(
                &PyValue::parse(&format!(r#"{{"host": "db", "user": "u", {extra}}}"#)).unwrap(),
            )
        };
        let tap = read(
            r#""filter_dbs": "shop", "ssl": "true", "check_hostname": "false",
               "ssl_ca": "/ca.pem", "session_sqls": ["SET @@session.wait_timeout=2700"]"#,
        )
        .unwrap();
        assert_eq!(tap.database, "shop");
        assert_eq!(tap.user, "u");
        assert_eq!(tap.sslmode, crate::SslMode::VerifyCa);
        assert_eq!(tap.sslrootcert.as_deref(), Some("/ca.pem"));
        assert_eq!(tap.init_commands, ["SET @@session.wait_timeout=2700"]);
        let modes = [
            (r#""ssl": false"#, crate::SslMode::Disable),
            (r#""ssl": true"#, crate::SslMode::VerifyFull),
            (
                r#""ssl": true, "verify_mode": false"#,
                crate::SslMode::Require,
            ),
            // MageML's own name wins.
            (
                r#""ssl": true, "sslmode": "require""#,
                crate::SslMode::Require,
            ),
        ];
        for (extra, mode) in modes {
            let found = read(&format!(r#""database": "d", {extra}"#)).unwrap();
            assert_eq!(found.sslmode, mode, "{extra}");
        }
        let several = read(r#""filter_dbs": "a, b""#).unwrap_err().to_string();
        assert!(
            several.contains("filter_dbs names 2 databases"),
            "{several}"
        );
        // database given: filter_dbs is the tap's discovery filter, not read.
        assert_eq!(
            read(r#""database": "d", "filter_dbs": "a,b""#)
                .unwrap()
                .database,
            "d"
        );
    }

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
        assert!(refused(r#"{"raw": true}"#).contains("raw is not taken: it returns undecoded"));
        assert!(refused(r#"{"kerberos_auth_mode": "SSPI"}"#).contains("Kerberos"));
        assert!(refused(r#"{"password2": "x"}"#).contains("multi-factor"));
        assert!(refused(r#"{"nonsense": 1}"#).contains("nonsense is not one of"));
        assert!(
            refused(r#"{"auth_plugin": "authentication_ldap_sasl_client"}"#)
                .contains("auth_plugin authentication_ldap_sasl_client")
        );
        assert!(refused(r#"{"collation": "x; DROP"}"#).contains("collation"));
        assert!(refused(r#"{"ssl_cert": "/c.pem"}"#).contains("ssl_cert and ssl_key"));
        assert!(refused(r#"{"time_zone": "x'; DROP"}"#).contains("time_zone"));
        assert!(refused(r#"{"failover": [{"host": "b", "user": "x"}]}"#).contains("failover user"));
    }

    #[test]
    fn mysql_connector_session_and_connection_arguments_are_honoured() {
        let session = with(
            r#"{"sql_mode": "STRICT_ALL_TABLES,NO_ZERO_DATE", "init_command": "SET @a = 1",
                "collation": "utf8mb4_bin", "charset": "latin1", "pool_size": 5,
                "read_timeout": 10, "raise_on_warnings": true, "unix_socket": "/tmp/m.sock",
                "auth_plugin": "mysql_clear_password",
                "failover": [{"host": "b", "port": 3307}, {"host": "c"}]}"#,
        )
        .unwrap();
        assert_eq!(
            session.init_commands,
            vec![
                "SET NAMES utf8mb4 COLLATE utf8mb4_bin".to_string(),
                "SET SESSION sql_mode = 'STRICT_ALL_TABLES,NO_ZERO_DATE'".into(),
                "SET @a = 1".into(),
            ]
        );
        assert!(session.raise_on_warnings && session.cleartext);
        assert_eq!(session.unix_socket.as_deref(), Some("/tmp/m.sock"));
        assert_eq!(
            session.failover,
            vec![("b".to_string(), 3307), ("c".to_string(), 3306)]
        );
        // A collation of another character set leaves the utf8mb4 connection as it is.
        assert!(
            with(r#"{"collation": "latin1_swedish_ci"}"#)
                .unwrap()
                .init_commands
                .is_empty()
        );
        assert_eq!(
            with(r#"{"sql_mode": "it's"}"#).unwrap().init_commands,
            vec!["SET SESSION sql_mode = 'it''s'".to_string()]
        );
    }

    #[test]
    fn option_files_fill_what_the_config_leaves_out() {
        let dir = tempfile::tempdir().unwrap();
        let included = dir.path().join("tls.cnf");
        std::fs::write(&included, "[client]\nssl-ca = /ca.pem\n").unwrap();
        let main = dir.path().join("my.cnf");
        std::fs::write(
            &main,
            format!(
                "# MageML\n[client]\nport = 3310\npassword = \"p w\"\nsocket=/s.sock\n\
                 [mysqld]\nport = 1\n!include {}\n[mage]\nuser = other\n",
                included.display()
            ),
        )
        .unwrap();
        let files = format!(r#"{{"option_files": ["{}"]}}"#, main.display());
        let read = with(&files).unwrap();
        assert_eq!(read.port, 3310);
        assert_eq!(read.password.as_deref(), Some("p w"));
        assert_eq!(read.unix_socket.as_deref(), Some("/s.sock"));
        assert_eq!(read.sslrootcert.as_deref(), Some("/ca.pem"));
        // The config's own values win; another group is read when named.
        assert_eq!(read.user, "u");
        let grouped = format!(
            r#"{{"option_files": "{}", "option_groups": ["mage"]}}"#,
            main.display()
        );
        assert_eq!(with(&grouped).unwrap().port, 3306);
        let missing = with(r#"{"option_files": ["/no/such.cnf"]}"#).err().unwrap();
        assert!(
            missing.to_string().contains("option file /no/such.cnf"),
            "{missing}"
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
        assert!(error("x", &server(1213)).is_retryable());
        assert!(error("x", &server(1205)).is_retryable());
        assert!(!error("x", &server(1062)).is_retryable());
        assert!(!error("x", &server(1366)).is_retryable());
        assert!(!error("x", &server(1146)).is_retryable());
    }
}
