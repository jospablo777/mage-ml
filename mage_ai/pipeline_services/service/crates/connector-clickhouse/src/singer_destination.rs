//! The ClickHouse Singer destination (ADR-0050): what `destinations/clickhouse` wrote,
//! through the engine's singer-sdk driver ([`mage_singer::sdk`]).
//!
//! The table is made as the Python destination made it (the same column types, `MergeTree`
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
//! A native URL (`clickhouse+native://`, clickhouse-driver's TCP protocol) is written over
//! the same server's HTTP interface: port 9000 is 8123, 9440 is 8443 with TLS, another port
//! takes `http_port`; its options map to the HTTP client (`secure`, `verify`, `ca_certs`,
//! `certfile`, `keyfile`, `connect_timeout`, `send_receive_timeout`) and the others are
//! ClickHouse settings, as clickhouse-driver sends them. An HTTP URL's options the driver
//! does not read are logged and left out, as the Python program left them out; `verify=true`
//! checks certificates (Python read it as the path of a CA file named "true").

use std::time::Duration;

use mage_singer::clickhouse::{column_type, write_value};
use mage_singer::datelike::written;
use mage_singer::sdk::{SdkColumn, SdkSink, SdkWriter, VERSION_COLUMN};
use std::fmt::Write as _;

use mage_singer::{PyValue, SingerError};

pub struct SingerClickHouse {
    agent: ureq::Agent,
    url: Url,
    /// `hard_delete` (default true): `ACTIVATE_VERSION` deletes older versions' rows; false
    /// sets their `_sdc_deleted_at`.
    hard_delete: bool,
    /// This run's id and the batches it wrote: each insert's deduplication token, the same
    /// when a batch is sent again after its answer was lost, so ClickHouse keeps it once.
    run_id: String,
    batches: u64,
}

/// The deduplication window a table needs for insert tokens: blocks remembered per table.
const DEDUPLICATION_WINDOW: u32 = 100;

fn invalid(message: impl Into<String>) -> SingerError {
    SingerError::Invalid(message.into())
}

/// Settings the engine refuses: why, or None.
pub fn refused(config: &PyValue) -> Option<String> {
    if let Some(reason) = mage_singer::sdk::refused_setting(config) {
        return Some(reason);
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
            out.push(u8::try_from(high * 16 + low).unwrap_or(u8::MAX));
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
pub(crate) struct Url {
    base: String,
    user: String,
    password: Option<String>,
    database: String,
    verify: Verify,
    /// `timeout`: seconds to connect, and to wait for each answer.
    timeout: Option<Duration>,
    /// `connect_timeout` of a native URL: seconds to connect (else `timeout`'s).
    connect_timeout: Option<Duration>,
    /// `cert`: a PEM file with the client certificate and its private key; a native URL's
    /// `certfile` and `keyfile`, read together.
    cert: Vec<String>,
    /// `header__<name>=<value>`: sent with each request.
    headers: Vec<(String, String)>,
    /// ClickHouse settings sent with each query (`ddl_timeout`; a native URL's other
    /// options, as clickhouse-driver sends them).
    settings: Vec<(String, String)>,
    /// Options read and left out, logged once: what the Python driver ignored.
    notes: Vec<String>,
}

/// clickhouse-driver's options of a native URL that mean nothing over HTTP.
const NATIVE_ONLY: &[&str] = &[
    "compression",
    "client_name",
    "tcp_keepalive",
    "round_robin",
    "settings_is_important",
    "client_revision",
    "use_numpy",
    "quota_key",
    "ssl_version",
    "ciphers",
    "server_hostname",
    "alt_hosts",
    "opentelemetry_traceparent",
    "opentelemetry_tracestate",
];

/// A native URL's yes or no, as clickhouse-driver's `asbool` reads it.
fn native_bool(value: &str) -> Option<bool> {
    match value.trim().to_ascii_lowercase().as_str() {
        "true" | "yes" | "on" | "y" | "t" | "1" => Some(true),
        "false" | "no" | "off" | "n" | "f" | "0" => Some(false),
        _ => None,
    }
}

fn bad_url(why: &str) -> SingerError {
    invalid(format!("The sqlalchemy_url {why}."))
}

fn seconds(key: &str, value: &str) -> Result<Duration, SingerError> {
    value
        .parse()
        .ok()
        .filter(|s: &f64| s.is_finite() && *s > 0.0)
        .map(Duration::from_secs_f64)
        .ok_or_else(|| bad_url(&format!("has {key}={value}: it takes seconds")))
}

/// What a URL's query says, read option by option.
struct Options {
    https: bool,
    endpoint: String,
    verify: Verify,
    timeout: Option<Duration>,
    connect_timeout: Option<Duration>,
    cert: Vec<String>,
    certfile: Option<String>,
    keyfile: Option<String>,
    http_port: Option<u16>,
    headers: Vec<(String, String)>,
    settings: Vec<(String, String)>,
    notes: Vec<String>,
}

impl Options {
    fn new(https: bool) -> Options {
        Options {
            https,
            endpoint: String::new(),
            verify: Verify::Roots,
            timeout: None,
            connect_timeout: None,
            cert: Vec::new(),
            certfile: None,
            keyfile: None,
            http_port: None,
            headers: Vec::new(),
            settings: Vec::new(),
            notes: Vec::new(),
        }
    }

    /// An option of a native URL: clickhouse-driver's, mapped to the HTTP client, or a
    /// ClickHouse setting, as clickhouse-driver sends any other.
    fn native(&mut self, key: String, value: String) -> Result<(), SingerError> {
        match key.as_str() {
            "secure" => {
                self.https = native_bool(&value).ok_or_else(|| {
                    bad_url(&format!("has secure={value}: it takes true or false"))
                })?;
            }
            "verify" => {
                if !native_bool(&value).ok_or_else(|| {
                    bad_url(&format!("has verify={value}: it takes true or false"))
                })? {
                    self.verify = Verify::Off;
                }
            }
            "ca_certs" => {
                if self.verify != Verify::Off {
                    self.verify = Verify::File(value);
                }
            }
            "certfile" => self.certfile = Some(value),
            "keyfile" => self.keyfile = Some(value),
            "connect_timeout" => self.connect_timeout = Some(seconds(&key, &value)?),
            "send_receive_timeout" | "sync_request_timeout" => {
                let wait = seconds(&key, &value)?;
                self.timeout = Some(self.timeout.map_or(wait, |t| t.max(wait)));
            }
            "database" => {}
            other if NATIVE_ONLY.contains(&other) => self.notes.push(format!(
                "The sqlalchemy_url option {other} is clickhouse-driver's for the native \
                 protocol; over HTTP it is not used."
            )),
            _ => self.settings.push((key, value)),
        }
        Ok(())
    }

    /// An option of an HTTP URL, as clickhouse-sqlalchemy's HTTP driver reads it.
    fn http(&mut self, key: &str, value: String) -> Result<(), SingerError> {
        match key {
            "protocol" => match value.as_str() {
                "https" => self.https = true,
                "http" => self.https = false,
                _ => {
                    return Err(bad_url(&format!(
                        "has protocol={value}: it takes http or https"
                    )));
                }
            },
            "endpoint" => self.endpoint = value.trim_start_matches('/').to_string(),
            "verify" => {
                self.verify = match value.as_str() {
                    "false" | "False" => Verify::Off,
                    // requests' verify=True: the default, certificates checked. The
                    // Python program read the text as a CA file named "true" and failed.
                    "true" | "True" | "" => Verify::Roots,
                    path => Verify::File(path.to_string()),
                }
            }
            "timeout" => self.timeout = Some(seconds(key, &value)?),
            "cert" => self.cert = vec![value],
            "ddl_timeout" => {
                let seconds: u64 = value
                    .parse()
                    .map_err(|_| bad_url(&format!("has ddl_timeout={value}: it takes seconds")))?;
                self.settings
                    .push(("distributed_ddl_task_timeout".into(), seconds.to_string()));
            }
            // Read by the driver for its reflection and its answers' text: nothing written
            // depends on them.
            "engine_reflection" | "unicode_errors" => {}
            _ => match key.strip_prefix("header__") {
                Some(name) if !name.is_empty() => self.headers.push((name.to_string(), value)),
                // The HTTP driver passed the rest to its transport, which ignored them.
                _ => self.notes.push(format!(
                    "The sqlalchemy_url option {key} is not one clickhouse-sqlalchemy's HTTP \
                     driver reads (protocol, endpoint, verify, timeout, cert, ddl_timeout, \
                     header__<name>); it is not used, as the Python destination did not use it."
                )),
            },
        }
        Ok(())
    }
}

/// The URL's user and password: `default` and none without them.
fn credentials(authority: &str) -> (String, Option<String>, &str) {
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
    (user, password, host)
}

/// The port of the server's HTTP interface. A native URL's 9000 is its 8123, 9440 its
/// 8443 (and HTTPS); another native port needs `http_port`.
fn http_port(
    options: &mut Options,
    scheme: &str,
    native: bool,
    port: Option<u16>,
) -> Result<u16, SingerError> {
    Ok(match (options.http_port, native, port) {
        (Some(p), _, _) | (None, false, Some(p)) => p,
        // The HTTP driver's port is 8123 whatever `protocol` says; clickhouse+https://
        // defaults to 8443.
        (None, false, None) => {
            if scheme == "clickhouse+https" {
                8443
            } else {
                8123
            }
        }
        (None, true, None) => {
            if options.https {
                8443
            } else {
                8123
            }
        }
        (None, true, Some(9000)) => 8123,
        (None, true, Some(9440)) => {
            options.https = true;
            8443
        }
        (None, true, Some(p)) => {
            return Err(bad_url(&format!(
                "uses the native port {p}: the destination writes over the server's HTTP \
                 interface; name its port with ?http_port= (8123, or 8443 with secure=true)"
            )));
        }
    })
}

fn parse_url(url: &str) -> Result<Url, SingerError> {
    let (scheme, rest) = url
        .split_once("://")
        .ok_or_else(|| bad_url("is not a URL"))?;
    // A native URL (clickhouse-driver's TCP protocol, port 9000, 9440 secure) is written
    // over the same server's HTTP interface (8123, 8443): the destination's requests are
    // HTTP. Its options map to the HTTP client; the others are ClickHouse settings, as
    // clickhouse-driver sends them.
    let (https, native) = match scheme {
        "clickhouse" | "clickhouse+http" => (false, false),
        "clickhouse+https" => (true, false),
        "clickhouse+native" | "clickhouse+asynch" => (false, true),
        _ => {
            return Err(bad_url(&format!(
                "uses {scheme}: it takes clickhouse://, clickhouse+http://, \
                 clickhouse+https:// or clickhouse+native://"
            )));
        }
    };
    let (rest, query) = rest.split_once('?').unwrap_or((rest, ""));
    let mut options = Options::new(https);
    for option in query.split('&').filter(|o| !o.is_empty()) {
        let (key, value) = option.split_once('=').unwrap_or((option, ""));
        // As parse_qsl reads a query: `+` is a space.
        let decode = |text: &str| percent_decode(&text.replace('+', " "));
        let (key, value) = (decode(key), decode(value));
        if key == "http_port" {
            options.http_port = Some(
                value
                    .parse()
                    .map_err(|_| bad_url(&format!("has http_port={value}: it takes a port")))?,
            );
        } else if native {
            options.native(key, value)?;
        } else {
            options.http(&key, value)?;
        }
    }
    let (authority, database) = rest.split_once('/').unwrap_or((rest, ""));
    let (user, password, host) = credentials(authority);
    if host.is_empty() {
        return Err(bad_url("has no host"));
    }
    match (options.certfile.take(), options.keyfile.take()) {
        (Some(c), Some(k)) => options.cert = vec![c, k],
        (Some(c), None) => options.cert = vec![c],
        (None, Some(_)) => return Err(bad_url("has keyfile without certfile")),
        (None, None) => {}
    }
    let (name, port) = match host.rsplit_once(']') {
        Some((name, after)) => (
            format!("{name}]"),
            after.strip_prefix(':').map(str::to_string),
        ),
        None => match host.rsplit_once(':') {
            Some((name, port)) => (name.to_string(), Some(port.to_string())),
            None => (host.to_string(), None),
        },
    };
    let port: Option<u16> = match port {
        Some(p) => Some(
            p.parse()
                .map_err(|_| bad_url(&format!("has the port {p:?}")))?,
        ),
        None => None,
    };
    let port = http_port(&mut options, scheme, native, port)?;
    if native {
        options.notes.push(format!(
            "The sqlalchemy_url is ClickHouse's native protocol; the destination writes over \
             the same server's HTTP interface, port {port}."
        ));
    }
    let host = format!("{name}:{port}");
    let database = percent_decode(database.trim_end_matches('/'));
    Ok(Url {
        base: format!(
            "{}://{host}/{}",
            if options.https { "https" } else { "http" },
            options.endpoint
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
        verify: options.verify,
        timeout: options.timeout,
        connect_timeout: options.connect_timeout,
        cert: options.cert,
        headers: options.headers,
        settings: options.settings,
        notes: options.notes,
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
    if !url.cert.is_empty() {
        // `cert`: one PEM file with the certificate and its key; a native URL's certfile
        // and keyfile: two, read as one.
        let path = url.cert.join(" and ");
        let mut pem = Vec::new();
        for file in &url.cert {
            pem.extend(read_pem(file, "client certificate")?);
            pem.push(b'\n');
        }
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
                 file with the certificate and its key (a native URL: certfile and keyfile)."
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
            .timeout_connect(Some(url.connect_timeout.unwrap_or(timeout)))
            .timeout_recv_response(Some(timeout))
            .timeout_recv_body(Some(timeout)),
        None => match url.connect_timeout {
            Some(connect) => config
                .timeout_connect(Some(connect))
                .timeout_global(Some(Duration::from_secs(300))),
            None => config.timeout_global(Some(Duration::from_secs(300))),
        },
    };
    Ok(config.build().into())
}

/// A request to the URL's server: its user, database, headers and settings, and `extra`
/// settings of this query. The answer is the server's, whatever its status.
pub(crate) fn send(
    agent: &ureq::Agent,
    url: &Url,
    query: &str,
    body: Option<&[u8]>,
    extra: &[(&str, &str)],
) -> Result<ureq::http::Response<ureq::Body>, SingerError> {
    let mut request = agent
        .post(&url.base)
        .header("X-ClickHouse-User", &url.user)
        .header("X-ClickHouse-Database", &url.database)
        .query("query", query);
    for (name, value) in extra {
        request = request.query(*name, *value);
    }
    if let Some(password) = &url.password {
        request = request.header("X-ClickHouse-Key", password);
    }
    for (name, value) in &url.headers {
        request = request.header(name, value);
    }
    for (name, value) in &url.settings {
        request = request.query(name, value);
    }
    match body {
        Some(body) => request.send(body),
        None => request.send_empty(),
    }
    .map_err(|e| SingerError::Retryable(format!("ClickHouse at {}: {e}", url.base)))
}

/// The error of an answer other than 200: retryable when the server was busy or away.
pub(crate) fn answer_error(status: u16, text: &str) -> SingerError {
    if (500..=599).contains(&status) && !text.contains("Code: ") {
        return SingerError::Retryable(format!("ClickHouse answered {status}: {}", text.trim()));
    }
    let message = format!("ClickHouse: {}", text.trim());
    if crate::retryable_answer(text) {
        SingerError::Retryable(message)
    } else {
        SingerError::Invalid(message)
    }
}

/// A source's connection settings as the destination's: `sqlalchemy_url`, or `host`,
/// `port` (8123), `username`, `password`, `database` and `secure` built into one.
pub(crate) fn source_client(config: &PyValue) -> Result<(ureq::Agent, Url), SingerError> {
    let text = |key: &str| {
        config.get(key).and_then(|v| match v {
            PyValue::Str(s) if !s.is_empty() => Some(s.clone()),
            PyValue::Int(n) => Some(n.clone()),
            _ => None,
        })
    };
    let url = if let Some(url) = text("sqlalchemy_url") {
        url
    } else {
        let host = text("host")
            .ok_or_else(|| invalid("The ClickHouse source needs host, or sqlalchemy_url."))?;
        let secure = matches!(config.get("secure"), Some(PyValue::Bool(true)))
            || text("interface").is_some_and(|i| i.eq_ignore_ascii_case("https"));
        let scheme = if secure {
            "clickhouse+https"
        } else {
            "clickhouse+http"
        };
        let port = text("port").unwrap_or_else(|| (if secure { "8443" } else { "8123" }).into());
        let user = text("username")
            .or_else(|| text("user"))
            .unwrap_or_else(|| "default".into());
        let password = text("password")
            .map(|p| format!(":{}", percent_encode(&p)))
            .unwrap_or_default();
        let database = text("database").unwrap_or_else(|| "default".into());
        format!(
            "{scheme}://{}{password}@{host}:{port}/{}",
            percent_encode(&user),
            percent_encode(&database)
        )
    };
    let url = parse_url(&url)?;
    Ok((agent(&url)?, url))
}

/// Text in a URL: unreserved characters as they are, others as `%XX`.
fn percent_encode(text: &str) -> String {
    let mut out = String::new();
    for byte in text.bytes() {
        if byte.is_ascii_alphanumeric() || b"-._~".contains(&byte) {
            out.push(byte as char);
        } else {
            let _ = write!(out, "%{byte:02X}");
        }
    }
    out
}

impl Url {
    pub(crate) fn database(&self) -> &str {
        &self.database
    }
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
        let started = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map_or(0, |d| d.as_nanos());
        Ok(SingerClickHouse {
            agent: agent(&url)?,
            url,
            hard_delete,
            run_id: format!("mage-{:x}-{started:x}", std::process::id()),
            batches: 0,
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
        self.run_with(query, body, &[])
    }

    /// A query with ClickHouse settings of its own besides the URL's.
    fn run_with(
        &self,
        query: &str,
        body: Option<&[u8]>,
        extra: &[(&str, &str)],
    ) -> Result<String, SingerError> {
        let response = send(&self.agent, &self.url, query, body, extra)?;
        let status = response.status().as_u16();
        let text = response.into_body().read_to_string().unwrap_or_default();
        match status {
            200 => Ok(text),
            _ => Err(answer_error(status, &text)),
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

    /// A plain `MergeTree` table made before (by an earlier version, or Python) remembers no
    /// inserts, so a batch sent again after a lost answer was kept twice (I-869): it gets a
    /// deduplication window. Replicated tables have one; one the user cannot alter is left.
    fn deduplicating(&self, table: &str, full: &str) {
        let escape = |s: &str| s.replace('\\', "\\\\").replace('\'', "\\'");
        let engine = self.run(
            &format!(
                "SELECT engine, engine_full FROM system.tables WHERE database = '{}' \
                 AND name = '{}' FORMAT TabSeparated",
                escape(&self.url.database),
                escape(table)
            ),
            None,
        );
        let Ok(engine) = engine else { return };
        let (name, full_engine) = engine.trim().split_once('\t').unwrap_or(("", ""));
        if name == "MergeTree" && !full_engine.contains("non_replicated_deduplication_window") {
            let _ = self.run(
                &format!(
                    "ALTER TABLE {full} MODIFY SETTING \
                     non_replicated_deduplication_window = {DEDUPLICATION_WINDOW}"
                ),
                None,
            );
        }
    }
}

/// A column type without its `Nullable(...)`, and whether it had one.
fn without_nullable(kind: &str) -> (&str, bool) {
    kind.strip_prefix("Nullable(")
        .and_then(|inner| inner.strip_suffix(')'))
        .map_or((kind, false), |inner| (inner, true))
}

/// Whether a number column of the stream (`Float64`) writes into a `Decimal` column made
/// beforehand, of the same nullability: the numbers are sent with every digit
/// ([`SdkWriter::exact_numbers`]), which ClickHouse reads into the column's scale.
fn decimal_takes_numbers(have: &str, wanted: &str) -> bool {
    let (have, have_null) = without_nullable(have);
    let (wanted, wanted_null) = without_nullable(wanted);
    have_null == wanted_null && wanted == "Float64" && have.starts_with("Decimal(")
}

impl SdkWriter for SingerClickHouse {
    /// Values are sent as text (`write_value`): a number a float cannot hold keeps its
    /// digits, for a `Decimal` column made beforehand.
    fn exact_numbers(&self) -> bool {
        true
    }

    /// The URL's options left out, once (as the Python driver ignored them).
    fn notices(&mut self) -> Vec<String> {
        std::mem::take(&mut self.url.notes)
    }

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
                     PRIMARY KEY {keys} SETTINGS allow_nullable_key = 1, \
                     non_replicated_deduplication_window = {DEDUPLICATION_WINDOW}",
                    columns.join(", ")
                ),
                None,
            )?;
        } else {
            self.deduplicating(&sink.table, &full);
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
                Some((_, have)) if decimal_takes_numbers(have, kind) => {}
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
        // The same token when the driver sends this batch again (it calls write again with
        // the same records after a retryable failure); the next batch gets the next number.
        let token = {
            use std::hash::{Hash, Hasher};
            let mut hasher = std::collections::hash_map::DefaultHasher::new();
            body.hash(&mut hasher);
            format!("{}-{}-{:x}", self.run_id, self.batches, hasher.finish())
        };
        self.run_with(
            &format!(
                "INSERT INTO {} ({}) FORMAT Values",
                self.full_name(&sink.table),
                names.join(", ")
            ),
            Some(body.as_bytes()),
            &[("insert_deduplication_token", token.as_str())],
        )?;
        self.batches += 1;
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
    fn a_decimal_column_takes_a_number_column_of_the_same_nullability() {
        assert!(decimal_takes_numbers("Decimal(18, 2)", "Float64"));
        assert!(decimal_takes_numbers(
            "Nullable(Decimal(76, 30))",
            "Nullable(Float64)"
        ));
        assert!(!decimal_takes_numbers(
            "Decimal(18, 2)",
            "Nullable(Float64)"
        ));
        assert!(!decimal_takes_numbers(
            "Nullable(Decimal(18, 2))",
            "Float64"
        ));
        assert!(!decimal_takes_numbers("Decimal(18, 2)", "Int64"));
        assert!(!decimal_takes_numbers(
            "Nullable(Decimal(18, 2))",
            "Nullable(String)"
        ));
        assert!(!decimal_takes_numbers("Float32", "Float64"));
    }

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
                connect_timeout: None,
                cert: Vec::new(),
                headers: Vec::new(),
                settings: Vec::new(),
                notes: Vec::new(),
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
        assert_eq!(options.cert, vec!["/c.pem".to_string()]);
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
        assert!(error("postgresql://h/d").contains("takes clickhouse://"));
        assert!(error("clickhouse://h/d?timeout=soon").contains("timeout=soon"));
        assert!(error("clickhouse://h/d?protocol=tcp").contains("protocol=tcp"));
        assert!(error("clickhouse://:p@/d").contains("no host"));
        assert!(error("clickhouse+native://h:9001/d").contains("?http_port="));
        assert!(error("clickhouse+native://h/d?secure=maybe").contains("secure=maybe"));
        assert!(error("clickhouse+native://h/d?keyfile=k.pem").contains("keyfile without"));
        assert!(error("clickhouse://h:port/d").contains("the port"));
    }

    #[test]
    fn native_urls_are_written_over_the_servers_http_interface() {
        let url = parse_url("clickhouse+native://u:p@h:9000/shop").unwrap();
        assert_eq!(url.base, "http://h:8123/");
        assert_eq!((url.user.as_str(), url.database.as_str()), ("u", "shop"));
        assert!(
            url.notes[0].contains("HTTP interface, port 8123"),
            "{:?}",
            url.notes
        );
        let url = parse_url("clickhouse+native://h:9440/d").unwrap();
        assert_eq!(url.base, "https://h:8443/");
        let url = parse_url(
            "clickhouse+native://h/d?secure=True&verify=false&compression=lz4\
             &connect_timeout=3&send_receive_timeout=20&max_threads=2&certfile=c&keyfile=k",
        )
        .unwrap();
        assert_eq!(url.base, "https://h:8443/");
        assert_eq!(url.verify, Verify::Off);
        assert_eq!(url.connect_timeout, Some(Duration::from_secs(3)));
        assert_eq!(url.timeout, Some(Duration::from_secs(20)));
        assert_eq!(url.cert, vec!["c".to_string(), "k".to_string()]);
        // clickhouse-driver sends other options as settings.
        assert_eq!(
            url.settings,
            vec![("max_threads".to_string(), "2".to_string())]
        );
        assert!(
            url.notes.iter().any(|n| n.contains("compression")),
            "{:?}",
            url.notes
        );
        let url =
            parse_url("clickhouse+native://h:9000/d?ca_certs=/ca.pem&http_port=18123").unwrap();
        assert_eq!(url.base, "http://h:18123/");
        assert_eq!(url.verify, Verify::File("/ca.pem".into()));
        let url = parse_url("clickhouse+native://[::1]:9000/d").unwrap();
        assert_eq!(url.base, "http://[::1]:8123/");
    }

    #[test]
    fn http_options_the_driver_ignored_are_logged_and_left_out() {
        let url = parse_url("clickhouse://h/d?secure=true&verify=true&header__X-A=1").unwrap();
        assert_eq!(url.verify, Verify::Roots);
        assert_eq!(url.base, "http://h:8123/");
        assert_eq!(url.headers, vec![("X-A".to_string(), "1".to_string())]);
        assert_eq!(url.notes.len(), 1);
        assert!(url.notes[0].contains("option secure"), "{:?}", url.notes);
        let url = parse_url("clickhouse+https://h/d").unwrap();
        assert_eq!(url.base, "https://h:8443/");
        let url = parse_url("clickhouse://h:18123/d?protocol=https").unwrap();
        assert_eq!(url.base, "https://h:18123/");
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
        assert!(refused(&config(r#"{"sqlalchemy_url": "clickhouse+native://h/d"}"#)).is_none());
        assert!(refused(&config(r#"{"sqlalchemy_url": "mysql://h/d"}"#)).is_some());
        for fine in [
            r#"{"sqlalchemy_url": "clickhouse://h/d", "add_record_metadata": true}"#,
            r#"{"sqlalchemy_url": "clickhouse+http://h/d", "datetime_error_treatment": "NULL"}"#,
            r#"{"stream_maps": {}}"#,
        ] {
            assert!(refused(&config(fine)).is_none(), "{fine}");
        }
    }
}
