//! The ClickHouse Singer destination (ADR-0050): what `destinations/clickhouse` writes,
//! through the engine's singer-sdk driver ([`mage_singer::sdk`]).
//!
//! The table is made as the Python destination makes it (the same column types, MergeTree
//! with the key properties as its primary key, `allow_nullable_key`), or given the columns
//! it lacks; a column of another type is refused. Rows go over ClickHouse's HTTP interface
//! as the Values text clickhouse-sqlalchemy's driver sends ([`mage_singer::clickhouse::
//! write_value`]), so ClickHouse converts each value as it did for Python.
//!
//! Different on purpose: one insert per drained batch of up to `max_size` records, tried
//! again after a lost connection or a busy server (Python failed); names quoted, so a table
//! or column named like a keyword works; a table another writer makes meanwhile is taken
//! as it is (CREATE TABLE IF NOT EXISTS). A `sqlalchemy_url` for the native protocol, with
//! options the HTTP client does not take, or a config with `stream_maps`,
//! `add_record_metadata` or `datetime_error_treatment` runs on the Python program.

use std::time::Duration;

use mage_singer::clickhouse::{column_type, write_value};
use mage_singer::datelike::written;
use mage_singer::sdk::{SdkColumn, SdkSink, SdkWriter};
use mage_singer::{PyValue, SingerError};

pub struct SingerClickHouse {
    agent: ureq::Agent,
    url: String,
    user: String,
    password: Option<String>,
    database: String,
}

fn invalid(message: impl Into<String>) -> SingerError {
    SingerError::Invalid(message.into())
}

/// Why a config runs on the Python program, if it does.
pub fn needs_python(config: &PyValue) -> Option<String> {
    for key in [
        "stream_maps",
        "add_record_metadata",
        "datetime_error_treatment",
    ] {
        if config.get(key).is_some_and(PyValue::truthy) {
            return Some(format!("{key} is the Python destination's"));
        }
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

/// What a `clickhouse+http(s)://user:password@host:port/database?protocol=https` URL names.
#[derive(Debug, PartialEq, Eq)]
struct Url {
    base: String,
    user: String,
    password: Option<String>,
    database: String,
}

fn parse_url(url: &str) -> Result<Url, SingerError> {
    let python = |why: &str| {
        invalid(format!(
            "The sqlalchemy_url {why}: run it with MAGE_SINGER_RUNTIME=python."
        ))
    };
    let (scheme, rest) = url
        .split_once("://")
        .ok_or_else(|| python("is not a URL"))?;
    let mut https = match scheme {
        "clickhouse+http" => false,
        "clickhouse+https" => true,
        _ => {
            return Err(python(&format!(
                "uses {scheme}, which the engine does not speak"
            )));
        }
    };
    let (rest, query) = rest.split_once('?').unwrap_or((rest, ""));
    for option in query.split('&').filter(|o| !o.is_empty()) {
        match option.split_once('=') {
            Some(("protocol", "https")) => https = true,
            Some(("protocol", "http")) => https = false,
            _ => return Err(python(&format!("has the option {option}"))),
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
        return Err(invalid("The sqlalchemy_url has no host."));
    }
    let host = if host.contains(':') && !host.starts_with('[') {
        host.to_string()
    } else {
        format!("{host}:{}", if https { 8443 } else { 8123 })
    };
    let database = percent_decode(database.trim_end_matches('/'));
    Ok(Url {
        base: format!("{}://{host}/", if https { "https" } else { "http" }),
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
    })
}

fn quote(name: &str) -> String {
    format!("`{}`", name.replace('\\', "\\\\").replace('`', "\\`"))
}

fn agent() -> ureq::Agent {
    ureq::Agent::config_builder()
        .timeout_global(Some(Duration::from_secs(300)))
        .http_status_as_error(false)
        .build()
        .into()
}

impl SingerClickHouse {
    pub fn connect(config: &PyValue) -> Result<SingerClickHouse, SingerError> {
        if let Some(reason) = needs_python(config) {
            return Err(invalid(if reason.contains("MAGE_SINGER_RUNTIME") {
                reason
            } else {
                format!("{reason}: run it with MAGE_SINGER_RUNTIME=python.")
            }));
        }
        let url = config
            .get("sqlalchemy_url")
            .and_then(PyValue::as_str)
            .ok_or_else(|| invalid("The ClickHouse destination needs sqlalchemy_url."))?;
        let url = parse_url(url)?;
        Ok(SingerClickHouse {
            agent: agent(),
            url: url.base,
            user: url.user,
            password: url.password,
            database: url.database,
        })
    }

    /// `--test_connection`: the server answers and the database is there.
    pub fn check(&self) -> Result<(), SingerError> {
        self.run(&format!("EXISTS DATABASE {}", quote(&self.database)), None)
            .and_then(|answer| match answer.trim() {
                "1" => Ok(()),
                _ => Err(invalid(format!(
                    "ClickHouse has no database {}.",
                    self.database
                ))),
            })
    }

    fn run(&self, query: &str, body: Option<&[u8]>) -> Result<String, SingerError> {
        let mut request = self
            .agent
            .post(&self.url)
            .header("X-ClickHouse-User", &self.user)
            .header("X-ClickHouse-Database", &self.database)
            .query("query", query);
        if let Some(password) = &self.password {
            request = request.header("X-ClickHouse-Key", password);
        }
        let response = match body {
            Some(body) => request.send(body),
            None => request.send_empty(),
        }
        .map_err(|e| SingerError::Retryable(format!("ClickHouse at {}: {e}", self.url)))?;
        let status = response.status().as_u16();
        let text = response.into_body().read_to_string().unwrap_or_default();
        match status {
            200 => Ok(text),
            500..=599 if !text.contains("Code: ") => Err(SingerError::Retryable(format!(
                "ClickHouse answered {status}: {}",
                text.trim()
            ))),
            _ => {
                // TOO_MANY_PARTS, memory, timeouts and the network are worth another try.
                let busy = [
                    "Code: 252.",
                    "Code: 241.",
                    "Code: 159.",
                    "Code: 209.",
                    "Code: 210.",
                ]
                .iter()
                .any(|c| text.contains(c));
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
        format!("{}.{}", quote(&self.database), quote(table))
    }

    /// The table's columns and their types, in order; none when there is no table.
    fn columns(&self, table: &str) -> Result<Vec<(String, String)>, SingerError> {
        let escape = |s: &str| s.replace('\\', "\\\\").replace('\'', "\\'");
        let text = self.run(
            &format!(
                "SELECT name, type FROM system.columns WHERE database = '{}' AND table = '{}' \
                 ORDER BY position FORMAT TabSeparated",
                escape(&self.database),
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

    fn reconnect(&mut self) -> Result<(), SingerError> {
        self.agent = agent();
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
            parse_url("clickhouse+http://me:p%40ss@db.example:9000/sales").unwrap(),
            Url {
                base: "http://db.example:9000/".into(),
                user: "me".into(),
                password: Some("p@ss".into()),
                database: "sales".into(),
            }
        );
        let https = parse_url("clickhouse+http://h/d?protocol=https").unwrap();
        assert_eq!(https.base, "https://h:8443/");
        assert_eq!(
            parse_url("clickhouse+http://h").unwrap().database,
            "default"
        );
        assert!(parse_url("clickhouse+native://h/d").is_err());
        assert!(parse_url("clickhouse://h/d").is_err());
        assert!(parse_url("clickhouse+http://h/d?verify=false").is_err());
    }

    #[test]
    fn configs_the_python_destination_keeps() {
        let config = |text: &str| PyValue::parse(text).unwrap();
        assert!(needs_python(&config(r#"{"sqlalchemy_url": "clickhouse://h/d"}"#)).is_some());
        assert!(needs_python(&config(r#"{"stream_maps": {"a": null}}"#)).is_some());
        assert!(needs_python(&config(r#"{"sqlalchemy_url": "clickhouse+http://h/d"}"#)).is_none());
    }
}
