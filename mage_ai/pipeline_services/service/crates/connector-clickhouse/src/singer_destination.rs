//! The ClickHouse Singer destination (ADR-0050): what `destinations/clickhouse` wrote,
//! through the engine's singer-sdk driver ([`mage_singer::sdk`]).
//!
//! The table is made as the Python destination made it (the same column types, MergeTree
//! with the key properties as its primary key, `allow_nullable_key`), or given the columns
//! it lacks; a column of another type is refused. Rows go over ClickHouse's HTTP interface
//! as the Values text clickhouse-sqlalchemy's driver sent ([`mage_singer::clickhouse::
//! write_value`]), so ClickHouse converts each value as it did for Python.
//!
//! The `sqlalchemy_url` is read as clickhouse-sqlalchemy's HTTP driver read it: the
//! `clickhouse://` and `clickhouse+http://` schemes, port 8123 by default, and the options
//! `protocol`, `endpoint`, `verify`, `timeout`, `cert`, `ddl_timeout` and `header__<name>`.
//!
//! Different on purpose: one insert per drained batch of up to `max_size` records, tried
//! again after a lost connection or a busy server (Python failed); names quoted, so a table
//! or column named like a keyword works; a table another writer makes meanwhile is taken
//! as it is (CREATE TABLE IF NOT EXISTS). `clickhouse+https://` is taken too (port 8443).
//! Refused with the reason, where Python went on or failed later: a URL option the driver
//! ignored (a mistyped option would change nothing), the native protocol
//! (`clickhouse+native://`, port 9000: ClickHouse serves HTTP on 8123 too), `verify=true`
//! (Python read it as the path of a CA file named "true"), and `stream_maps`.

use std::time::Duration;

use mage_singer::clickhouse::{column_type, write_value};
use mage_singer::datelike::written;
use mage_singer::sdk::{SdkColumn, SdkSink, SdkWriter, VERSION_COLUMN};
use mage_singer::{PyValue, SingerError};

pub struct SingerClickHouse {
    agent: ureq::Agent,
    url: Url,
    /// `hard_delete` (default true): ACTIVATE_VERSION deletes older versions' rows; false
    /// sets their `_sdc_deleted_at`.
    hard_delete: bool,
}

fn invalid(message: impl Into<String>) -> SingerError {
    SingerError::Invalid(message.into())
}

/// Settings the engine refuses: why, or None.
pub fn refused(config: &PyValue) -> Option<String> {
    if config.get("stream_maps").is_some_and(PyValue::truthy) {
        return Some(
            "stream_maps (singer-sdk's inline mappings) are not supported: transform the \
             records in a transformer block before the destination."
                .into(),
        );
    }
    let url = config.get("sqlalchemy_url").and_then(PyValue::as_str)?;
    parse_url(url).err().map(|e| e.to_string())
}

fn percent_decode(text: &str) -> String {
    let hex = |b: u8| (b as char).to_digit(16);
    let bytes = text.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] == b'%'
            && i + 2 < bytes.len()
            && let (Some(high), Some(low)) = (hex(bytes[i + 1]), hex(bytes[i + 2]))
        {
            out.push((high * 16 + low) as u8);
            i += 3;
            continue;
        }
        out.push(bytes[i]);
        i += 1;
    }
    String::from_utf8_lossy(&out).into_owned()
}

/// How the server's certificate is checked.
#[derive(Debug, Clone, PartialEq, Eq)]
enum Verify {
    /// Against the built-in root certificates.
    Roots,
    /// Not checked (`verify=false`).
    Off,
    /// Against the CA certificates in this PEM file (`verify=<path>`).
    File(String),
}

/// What a `clickhouse+http://user:password@host:port/database?options` URL names.
#[derive(Debug, Clone, PartialEq)]
struct Url {
    base: String,
    user: String,
    password: Option<String>,
    database: String,
    verify: Verify,
    /// `timeout`: seconds to connect, and to wait for each answer.
    timeout: Option<Duration>,
    /// `cert`: a PEM file with the client certificate and its private key.
    cert: Option<String>,
    /// `header__<name>=<value>`: sent with each request.
    headers: Vec<(String, String)>,
    /// ClickHouse settings sent with each query (`ddl_timeout`).
    settings: Vec<(String, String)>,
}

/// The options clickhouse-sqlalchemy's HTTP driver reads.
const OPTIONS: &str = "protocol, endpoint, verify, timeout, cert, ddl_timeout, \
                       header__<name>, engine_reflection, unicode_errors";

fn parse_url(url: &str) -> Result<Url, SingerError> {
    let bad = |why: String| invalid(format!("The sqlalchemy_url {why}."));
    let (scheme, rest) = url
        .split_once("://")
        .ok_or_else(|| bad("is not a URL".into()))?;
    let (mut https, default_port) = match scheme {
        "clickhouse" | "clickhouse+http" => (false, 8123),
        "clickhouse+https" => (true, 8443),
        "clickhouse+native" | "clickhouse+asynch" => {
            return Err(bad(format!(
                "uses {scheme}, ClickHouse's native protocol: the destination writes over \
                 HTTP. Use clickhouse+http://user:password@host:8123/database (the server's \
                 HTTP port, 8123 by default, or 8443 with ?protocol=https)"
            )));
        }
        _ => {
            return Err(bad(format!(
                "uses {scheme}: it takes clickhouse://, clickhouse+http:// or \
                 clickhouse+https://"
            )));
        }
    };
    let (rest, query) = rest.split_once('?').unwrap_or((rest, ""));
    let mut endpoint = String::new();
    let mut verify = Verify::Roots;
    let mut timeout = None;
    let mut cert = None;
    let mut headers = Vec::new();
    let mut settings = Vec::new();
    for option in query.split('&').filter(|o| !o.is_empty()) {
        let (key, value) = option.split_once('=').unwrap_or((option, ""));
        // As parse_qsl reads a query: `+` is a space.
        let decode = |text: &str| percent_decode(&text.replace('+', " "));
        let (key, value) = (decode(key), decode(value));
        match key.as_str() {
            "protocol" => match value.as_str() {
                "https" => https = true,
                "http" => https = false,
                _ => return Err(bad(format!("has protocol={value}: it takes http or https"))),
            },
            "endpoint" => endpoint = value.trim_start_matches('/').to_string(),
            "verify" => {
                verify = match value.as_str() {
                    "false" | "False" => Verify::Off,
                    "true" | "True" | "" => {
                        return Err(bad(format!(
                            "has verify={value}: certificates are checked by default; \
                             verify takes false, or the path of a CA certificates file"
                        )));
                    }
                    path => Verify::File(path.to_string()),
                }
            }
            "timeout" => {
                let seconds: f64 = value
                    .parse()
                    .ok()
                    .filter(|s: &f64| s.is_finite() && *s > 0.0)
                    .ok_or_else(|| bad(format!("has timeout={value}: it takes seconds")))?;
                timeout = Some(Duration::from_secs_f64(seconds));
            }
            "cert" => cert = Some(value),
            "ddl_timeout" => {
                let seconds: u64 = value
                    .parse()
                    .map_err(|_| bad(format!("has ddl_timeout={value}: it takes seconds")))?;
                settings.push(("distributed_ddl_task_timeout".into(), seconds.to_string()));
            }
            // Read by the driver for its reflection and its answers' text: nothing written
            // depends on them.
            "engine_reflection" | "unicode_errors" => {}
            _ => match key.strip_prefix("header__") {
                Some(name) if !name.is_empty() => headers.push((name.to_string(), value)),
                _ => {
                    return Err(bad(format!(
                        "has the option {key}, which the ClickHouse driver does not read \
                         (it reads {OPTIONS})"
                    )));
                }
            },
        }
    }
    let (authority, database) = rest.split_once('/').unwrap_or((rest, ""));
    let (credentials, host) = match authority.rsplit_once('@') {
        Some((credentials, host)) => (Some(credentials), host),
        None => (None, authority),
    };
    let (user, password) = match credentials {
        Some(c) => match c.split_once(':') {
            Some((u, p)) => (percent_decode(u), Some(percent_decode(p))),
            None => (percent_decode(c), None),
        },
        None => ("default".to_string(), None),
    };
    if host.is_empty() {
        return Err(bad("has no host".into()));
    }
    let has_port = match host.rsplit_once(']') {
        Some((_, after)) => after.starts_with(':'),
        None => host.contains(':'),
    };
    let host = if has_port {
        host.to_string()
    } else {
        format!("{host}:{default_port}")
    };
    let database = percent_decode(database.trim_end_matches('/'));
    Ok(Url {
        base: format!(
            "{}://{host}/{endpoint}",
            if https { "https" } else { "http" }
        ),
        user: if user.is_empty() {
            "default".into()
        } else {
            user
        },
        password,
        database: if database.is_empty() {
            "default".into()
        } else {
            database
        },
        verify,
        timeout,
        cert,
        headers,
        settings,
    })
}

fn quote(name: &str) -> String {
    format!("`{}`", name.replace('\\', "\\\\").replace('`', "\\`"))
}

fn read_pem(path: &str, what: &str) -> Result<Vec<u8>, SingerError> {
    std::fs::read(path).map_err(|e| invalid(format!("Reading the {what} file {path}: {e}")))
}

/// The HTTP client the URL asks for: its certificate checks, client certificate and
/// timeouts.
fn agent(url: &Url) -> Result<ureq::Agent, SingerError> {
    use ureq::tls::{Certificate, ClientCert, PemItem, RootCerts, TlsConfig, parse_pem};

    let mut tls = TlsConfig::builder();
    match &url.verify {
        Verify::Roots => {}
        Verify::Off => tls = tls.disable_verification(true),
        Verify::File(path) => {
            let pem = read_pem(path, "CA certificates")?;
            let certs: Vec<Certificate<'static>> = parse_pem(&pem)
                .filter_map(|item| match item {
                    Ok(PemItem::Certificate(c)) => Some(Ok(c)),
                    Ok(_) => None,
                    Err(e) => Some(Err(e)),
                })
                .collect::<Result<_, _>>()
                .map_err(|e| invalid(format!("The CA certificates file {path}: {e}")))?;
            if certs.is_empty() {
                return Err(invalid(format!(
                    "The CA certificates file {path} holds no certificate."
                )));
            }
            tls = tls.root_certs(RootCerts::new_with_certs(&certs));
        }
    }
    if let Some(path) = &url.cert {
        let pem = read_pem(path, "client certificate")?;
        let mut chain = Vec::new();
        let mut key = None;
        for item in parse_pem(&pem) {
            match item.map_err(|e| invalid(format!("The client certificate file {path}: {e}")))? {
                PemItem::Certificate(c) => chain.push(c),
                PemItem::PrivateKey(k) => key = Some(k),
                _ => {}
            }
        }
        let key = key.ok_or_else(|| {
            invalid(format!(
                "The client certificate file {path} holds no private key: cert takes one PEM \
                 file with the certificate and its key."
            ))
        })?;
        if chain.is_empty() {
            return Err(invalid(format!(
                "The client certificate file {path} holds no certificate."
            )));
        }
        tls = tls.client_cert(Some(ClientCert::new_with_certs(&chain, key)));
    }
    let config = ureq::Agent::config_builder()
        .tls_config(tls.build())
        .http_status_as_error(false);
    let config = match url.timeout {
        // As requests' timeout: to connect, and for each answer.
        Some(timeout) => config
            .timeout_connect(Some(timeout))
            .timeout_recv_response(Some(timeout))
            .timeout_recv_body(Some(timeout)),
        None => config.timeout_global(Some(Duration::from_secs(300))),
    };
    Ok(config.build().into())
}

impl SingerClickHouse {
    pub fn connect(config: &PyValue) -> Result<SingerClickHouse, SingerError> {
        if let Some(reason) = refused(config) {
            return Err(invalid(reason));
        }
        let url = config
            .get("sqlalchemy_url")
            .and_then(PyValue::as_str)
            .ok_or_else(|| invalid("The ClickHouse destination needs sqlalchemy_url."))?;
        let url = parse_url(url)?;
        let hard_delete = match config.get("hard_delete") {
            None | Some(PyValue::Null) => true,
            Some(PyValue::Bool(value)) => *value,
            Some(other) => {
                return Err(invalid(format!(
                    "hard_delete is true or false, not {}.",
                    other.dumps()
                )));
            }
        };
        Ok(SingerClickHouse {
            agent: agent(&url)?,
            url,
            hard_delete,
        })
    }

    /// `--test_connection`: the server answers and the database is there.
    pub fn check(&self) -> Result<(), SingerError> {
        self.run(
            &format!("EXISTS DATABASE {}", quote(&self.url.database)),
            None,
        )
        .and_then(|answer| match answer.trim() {
            "1" => Ok(()),
            _ => Err(invalid(format!(
                "ClickHouse has no database {}.",
                self.url.database
            ))),
        })
    }

    fn run(&self, query: &str, body: Option<&[u8]>) -> Result<String, SingerError> {
        let url = &self.url;
        let mut request = self
            .agent
            .post(&url.base)
            .header("X-ClickHouse-User", &url.user)
            .header("X-ClickHouse-Database", &url.database)
            .query("query", query);
        if let Some(password) = &url.password {
            request = request.header("X-ClickHouse-Key", password);
        }
        for (name, value) in &url.headers {
            request = request.header(name, value);
        }
        for (name, value) in &url.settings {
            request = request.query(name, value);
        }
        let response = match body {
            Some(body) => request.send(body),
            None => request.send_empty(),
        }
        .map_err(|e| SingerError::Retryable(format!("ClickHouse at {}: {e}", url.base)))?;
        let status = response.status().as_u16();
        let text = response.into_body().read_to_string().unwrap_or_default();
        match status {
            200 => Ok(text),
            500..=599 if !text.contains("Code: ") => Err(SingerError::Retryable(format!(
                "ClickHouse answered {status}: {}",
                text.trim()
            ))),
            _ => {
                let busy = crate::retryable_answer(&text);
                let message = format!("ClickHouse: {}", text.trim());
                Err(if busy {
                    SingerError::Retryable(message)
                } else {
                    SingerError::Invalid(message)
                })
            }
        }
    }

    fn full_name(&self, table: &str) -> String {
        format!("{}.{}", quote(&self.url.database), quote(table))
    }

    /// The table's columns and their types, in order; none when there is no table.
    fn columns(&self, table: &str) -> Result<Vec<(String, String)>, SingerError> {
        let escape = |s: &str| s.replace('\\', "\\\\").replace('\'', "\\'");
        let text = self.run(
            &format!(
                "SELECT name, type FROM system.columns WHERE database = '{}' AND table = '{}' \
                 ORDER BY position FORMAT TabSeparated",
                escape(&self.url.database),
                escape(table)
            ),
            None,
        )?;
        Ok(text
            .lines()
            .filter_map(|line| line.split_once('\t'))
            .map(|(name, kind)| (name.to_string(), kind.replace("\\'", "'")))
            .collect())
    }
}

impl SdkWriter for SingerClickHouse {
    fn setup(&mut self, sink: &SdkSink) -> Result<(), SingerError> {
        let wanted: Vec<(&str, String)> = sink
            .columns
            .iter()
            .map(|c| (c.conformed.as_str(), column_type(&c.schema)))
            .collect();
        let full = self.full_name(&sink.table);
        if self.columns(&sink.table)?.is_empty() {
            let columns: Vec<String> = wanted
                .iter()
                .map(|(name, kind)| format!("{} {kind}", quote(name)))
                .collect();
            let keys = match sink.keys.as_slice() {
                [] => "tuple()".to_string(),
                keys => format!(
                    "({})",
                    keys.iter().map(|k| quote(k)).collect::<Vec<_>>().join(", ")
                ),
            };
            self.run(
                &format!(
                    "CREATE TABLE IF NOT EXISTS {full} ({}) ENGINE = MergeTree ORDER BY {keys} \
                     PRIMARY KEY {keys} SETTINGS allow_nullable_key = 1",
                    columns.join(", ")
                ),
                None,
            )?;
        }
        // Made now or before (by this program, Python or a person): add what it lacks,
        // refuse a column of another type, as Python's prepare_column does.
        let current = self.columns(&sink.table)?;
        for (name, kind) in &wanted {
            match current.iter().find(|(n, _)| n == name) {
                None => {
                    self.run(
                        &format!("ALTER TABLE {full} ADD COLUMN {} {kind}", quote(name)),
                        None,
                    )?;
                }
                // The Python program added the version column as Int32 at the first
                // ACTIVATE_VERSION: an integer column holds the versions.
                Some((_, have))
                    if *name == VERSION_COLUMN
                        && have.trim_start_matches("Nullable(").starts_with("Int") => {}
                Some((_, have)) if have != kind => {
                    return Err(invalid(format!(
                        "Altering columns is not supported. Column '{}.{name}' is {have}, \
                         and the stream's schema needs {kind}.",
                        sink.table
                    )));
                }
                Some(_) => {}
            }
        }
        Ok(())
    }

    fn write(&mut self, sink: &SdkSink, records: &[PyValue]) -> Result<u64, SingerError> {
        let names: Vec<String> = sink.columns.iter().map(|c| quote(&c.conformed)).collect();
        let mut body = String::with_capacity(records.len() * 64 * names.len().max(1));
        for (i, record) in records.iter().enumerate() {
            body.push_str(if i == 0 { "(" } else { ", (" });
            for (j, column) in sink.columns.iter().enumerate() {
                if j > 0 {
                    body.push_str(", ");
                }
                write_value(
                    record.get(&column.conformed).unwrap_or(&PyValue::Null),
                    &mut body,
                );
            }
            body.push(')');
        }
        self.run(
            &format!(
                "INSERT INTO {} ({}) FORMAT Values",
                self.full_name(&sink.table),
                names.join(", ")
            ),
            Some(body.as_bytes()),
        )?;
        Ok(records.len() as u64)
    }

    fn activate_version(&mut self, sink: &SdkSink, version: i64) -> Result<(), SingerError> {
        let full = self.full_name(&sink.table);
        let current = self.columns(&sink.table)?;
        if current.is_empty() {
            return Ok(());
        }
        let column = quote(VERSION_COLUMN);
        let older = format!("({column} < {version} OR {column} IS NULL)");
        if self.hard_delete {
            self.run(&format!("DELETE FROM {full} WHERE {older}"), None)?;
            return Ok(());
        }
        let deleted = quote("_sdc_deleted_at");
        if !current.iter().any(|(n, _)| n == "_sdc_deleted_at") {
            self.run(
                &format!(
                    "ALTER TABLE {full} ADD COLUMN IF NOT EXISTS {deleted} \
                     Nullable(DateTime64(6, 'UTC'))"
                ),
                None,
            )?;
        }
        // A mutation, waited for: ClickHouse's lightweight UPDATE needs a table setting
        // (Python's UPDATE failed on it).
        self.run(
            &format!(
                "ALTER TABLE {full} UPDATE {deleted} = now64(6, 'UTC') WHERE {older} AND \
                 {deleted} IS NULL SETTINGS mutations_sync = 2"
            ),
            None,
        )?;
        Ok(())
    }

    fn reconnect(&mut self) -> Result<(), SingerError> {
        self.agent = agent(&self.url)?;
        Ok(())
    }

    fn datelike(&self, column: &SdkColumn, text: &str) -> Result<PyValue, SingerError> {
        match column.datelike.as_deref() {
            // A time stays the text it is (I-671).
            Some("time") | None => Ok(PyValue::Str(text.to_string())),
            Some(_) => written(text)
                .map(PyValue::Str)
                .map_err(|e| e.into_error(&column.name, text)),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn urls_read_as_sqlalchemy_reads_them() {
        assert_eq!(
            parse_url("clickhouse+http://me:p%40s+s@db.example:9000/sales").unwrap(),
            Url {
                base: "http://db.example:9000/".into(),
                user: "me".into(),
                password: Some("p@s+s".into()),
                database: "sales".into(),
                verify: Verify::Roots,
                timeout: None,
                cert: None,
                headers: Vec::new(),
                settings: Vec::new(),
            }
        );
        // The driver's port is 8123 whatever the protocol.
        let https = parse_url("clickhouse://h/d?protocol=https").unwrap();
        assert_eq!(https.base, "https://h:8123/");
        assert_eq!(
            parse_url("clickhouse+https://h/d").unwrap().base,
            "https://h:8443/"
        );
        assert_eq!(
            parse_url("clickhouse+http://[::1]/d").unwrap().base,
            "http://[::1]:8123/"
        );
        assert_eq!(
            parse_url("clickhouse+http://[::1]:9/d").unwrap().base,
            "http://[::1]:9/"
        );
        assert_eq!(
            parse_url("clickhouse+http://h").unwrap().database,
            "default"
        );
        let options = parse_url(
            "clickhouse://h/d?endpoint=/proxy/ch&verify=False&timeout=2.5&ddl_timeout=30\
             &header__X-Team=data+eng&engine_reflection=false&cert=/c.pem",
        )
        .unwrap();
        assert_eq!(options.base, "http://h:8123/proxy/ch");
        assert_eq!(options.verify, Verify::Off);
        assert_eq!(options.timeout, Some(Duration::from_millis(2500)));
        assert_eq!(options.cert.as_deref(), Some("/c.pem"));
        assert_eq!(
            options.headers,
            [("X-Team".to_string(), "data eng".to_string())]
        );
        assert_eq!(
            options.settings,
            [("distributed_ddl_task_timeout".to_string(), "30".to_string())]
        );
        assert_eq!(
            parse_url("clickhouse://h/d?verify=/ca.pem").unwrap().verify,
            Verify::File("/ca.pem".into())
        );
    }

    #[test]
    fn urls_the_destination_refuses_say_why() {
        let error = |url: &str| parse_url(url).unwrap_err().to_string();
        assert!(
            error("clickhouse+native://h/d").contains("clickhouse+http://user:password@host:8123")
        );
        assert!(error("postgresql://h/d").contains("takes clickhouse://"));
        assert!(error("clickhouse://h/d?secure=true").contains("the option secure"));
        assert!(error("clickhouse://h/d?verify=true").contains("checked by default"));
        assert!(error("clickhouse://h/d?timeout=soon").contains("timeout=soon"));
        assert!(error("clickhouse://h/d?protocol=tcp").contains("protocol=tcp"));
        assert!(error("clickhouse://:p@/d").contains("no host"));
    }

    #[test]
    fn certificate_files_are_read_up_front() {
        let url = |query: &str| parse_url(&format!("clickhouse://h/d?{query}")).unwrap();
        let error = |query: &str| agent(&url(query)).err().unwrap().to_string();
        assert!(error("verify=/no/such/ca.pem").contains("Reading the CA certificates file"));
        assert!(error("cert=/no/such/client.pem").contains("Reading the client certificate"));
        let empty = std::env::temp_dir().join(format!("mage-ch-{}.pem", std::process::id()));
        std::fs::write(&empty, "not a certificate").unwrap();
        let path = empty.display();
        assert!(error(&format!("verify={path}")).contains("holds no certificate"));
        assert!(error(&format!("cert={path}")).contains("holds no private key"));
        std::fs::remove_file(&empty).unwrap();
        assert!(agent(&url("verify=false&timeout=3")).is_ok());
    }

    #[test]
    fn configs_the_engine_refuses() {
        let config = |text: &str| PyValue::parse(text).unwrap();
        assert!(
            refused(&config(r#"{"stream_maps": {"a": null}}"#))
                .unwrap()
                .contains("transformer block")
        );
        assert!(refused(&config(r#"{"sqlalchemy_url": "clickhouse+native://h/d"}"#)).is_some());
        for fine in [
            r#"{"sqlalchemy_url": "clickhouse://h/d", "add_record_metadata": true}"#,
            r#"{"sqlalchemy_url": "clickhouse+http://h/d", "datetime_error_treatment": "NULL"}"#,
            r#"{"stream_maps": {}}"#,
        ] {
            assert!(refused(&config(fine)).is_none(), "{fine}");
        }
    }
}
