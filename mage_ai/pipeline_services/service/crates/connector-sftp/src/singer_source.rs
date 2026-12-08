//! The SFTP Singer source (ADR-0050): what `sources/sftp` (tap-sftp) read, through the
//! engine's Singer program.
//!
//! Settings: `host`, `port`, `username`, `password` and/or `private_key_file`, `start_date`,
//! `tables` (each `table_name`, `search_prefix`, `search_pattern`, `delimiter`, and
//! optionally `encoding`, `sanitize_header`, `skip_rows`, `key_properties`,
//! `date_overrides`), `decryption_configs` (`SSM_key_name`, `gnupghome`, `passphrase`).
//!
//! A table's files are the non-empty ones under `search_prefix` (folders read recursively)
//! whose path contains a match of `search_pattern`. Discovery types the columns from the
//! first 1,000 rows of the newest file as tap-sftp did: integer when Python's `int()` reads
//! every value, number when `float()` does, a date-time for `date_overrides`, text
//! otherwise; each typed column also allows text and null. `_sdc_source_file`,
//! `_sdc_source_lineno`, `_sdc_source_last_modified` and `_sdc_extra` (a row's values past
//! its header) are added.
//!
//! A sync reads the files modified after the stream's `modified_since` bookmark (else
//! `start_date`), oldest first, and writes a STATE after each file. Values are converted as
//! singer's `Transformer` converted them: each of the column's types in order, null last,
//! commas taken out of numbers, date-times written `%Y-%m-%dT%H:%M:%S.%fZ` in UTC.
//!
//! Files ending `.gz` are gunzipped, `.zip` files read member by member; with
//! `decryption_configs`, files are decrypted by `gpg` with the private key kept in AWS SSM
//! (`SSM_key_name`), imported into `gnupghome`.
//!
//! Each file is downloaded to a temporary file (decrypted into another), then read a chunk
//! at a time, a row at a time in memory: a file's size never sets the memory used.
//!
//! Different on purpose: files are read oldest first, so the bookmark only moves forward
//! (Python followed the server's listing order and could keep an older file's time); NaN and
//! infinite numbers are written as null (Python failed the sync); a decrypted file's
//! `_sdc_source_file` is its path on the server without `.gpg` (Python wrote a local
//! temporary path); `--load_sample_data` gives the newest file's first rows (Python failed);
//! `date_overrides` values dateutil would guess (a two-digit year, a zone name) stay text.

use mage_singer::{PyValue, SingerError};
use russh_sftp::client::SftpSession;
use tokio::runtime::Handle;

use crate::pycsv::{self, DictReader};

pub const SOURCE_FILE: &str = "_sdc_source_file";
pub const SOURCE_LINENO: &str = "_sdc_source_lineno";
pub const SOURCE_LAST_MODIFIED: &str = "_sdc_source_last_modified";
const META_COLUMNS: [&str; 3] = [SOURCE_FILE, SOURCE_LINENO, SOURCE_LAST_MODIFIED];
const BOOKMARK: &str = "modified_since";
/// Rows of the newest file that type a table's columns.
const SAMPLE_ROWS: usize = 1000;
/// Bytes read or written at a time.
const CHUNK: usize = 1 << 18;

fn invalid(message: impl Into<String>) -> SingerError {
    SingerError::Invalid(message.into())
}

fn text(config: &PyValue, key: &str) -> Option<String> {
    match config.get(key) {
        Some(PyValue::Str(s)) => Some(s.clone()),
        Some(v) if !v.is_null() => Some(v.py_str_any()),
        _ => None,
    }
}

fn strings(value: Option<&PyValue>) -> Option<Vec<String>> {
    value.and_then(PyValue::as_list).map(|items| {
        items
            .iter()
            .filter_map(|v| v.as_str().map(str::to_string))
            .collect()
    })
}

/// A `tables` entry.
#[derive(Debug, Clone)]
pub struct TableSpec {
    pub table_name: String,
    pub search_prefix: String,
    pub search_pattern: regex::Regex,
    pub delimiter: char,
    pub encoding: String,
    pub sanitize_header: bool,
    pub skip_rows: usize,
    pub key_properties: Vec<String>,
    pub date_overrides: Vec<String>,
}

impl TableSpec {
    fn new(spec: &PyValue) -> Result<TableSpec, SingerError> {
        let needs = |key: &str| {
            text(spec, key)
                .ok_or_else(|| invalid(format!("An SFTP table needs {key} in its settings.")))
        };
        let table_name = needs("table_name")?;
        let pattern = needs("search_pattern")?;
        let search_pattern = regex::Regex::new(&pattern).map_err(|e| {
            invalid(format!(
                "Table {table_name}: search_pattern {pattern} is not valid: {e}"
            ))
        })?;
        let delimiter = text(spec, "delimiter").unwrap_or_else(|| ",".into());
        let mut chars = delimiter.chars();
        let (Some(delimiter), None) = (chars.next(), chars.next()) else {
            return Err(invalid(format!(
                "Table {table_name}: the delimiter must be one character, not {delimiter:?}."
            )));
        };
        Ok(TableSpec {
            search_prefix: text(spec, "search_prefix").unwrap_or_default(),
            search_pattern,
            delimiter,
            encoding: text(spec, "encoding").unwrap_or_else(|| "utf-8".into()),
            sanitize_header: spec.get("sanitize_header").is_some_and(PyValue::truthy),
            skip_rows: match spec.get("skip_rows") {
                Some(PyValue::Int(n)) => n.parse().unwrap_or(0),
                Some(PyValue::Str(n)) => n.trim().parse().unwrap_or(0),
                _ => 0,
            },
            key_properties: strings(spec.get("key_properties")).unwrap_or_else(|| {
                META_COLUMNS
                    .iter()
                    .map(std::string::ToString::to_string)
                    .collect()
            }),
            date_overrides: strings(spec.get("date_overrides")).unwrap_or_default(),
            table_name,
        })
    }
}

/// `decryption_configs` (the README wrote `decryption_config`; either is taken): gpg's key
/// in AWS SSM, its home folder and passphrase. A value that is set and not a mapping is
/// refused rather than read as no decryption, which would hand encrypted bytes on as text.
fn decryption(config: &PyValue) -> Result<Option<Decryption>, SingerError> {
    let (key, value) = match (
        config.get("decryption_configs"),
        config.get("decryption_config"),
    ) {
        (Some(v), _) if v.truthy() => ("decryption_configs", v),
        (_, Some(v)) if v.truthy() => ("decryption_config", v),
        _ => return Ok(None),
    };
    if !matches!(value, PyValue::Dict(_)) {
        return Err(invalid(format!(
            "{key} is a mapping of SSM_key_name, gnupghome and passphrase, not {}.",
            value.dumps()
        )));
    }
    let needs =
        |field: &str| text(value, field).ok_or_else(|| invalid(format!("{key} needs {field}.")));
    Ok(Some(Decryption {
        ssm_key_name: needs("SSM_key_name")?,
        gnupghome: needs("gnupghome")?,
        passphrase: needs("passphrase")?,
    }))
}

/// `decryption_configs`.
#[derive(Debug, Clone)]
pub struct Decryption {
    pub ssm_key_name: String,
    pub gnupghome: String,
    pub passphrase: String,
}

/// A file to read: its path as the source names it, and its modification time.
#[derive(Debug, Clone, PartialEq)]
pub struct RemoteFile {
    pub path: String,
    pub modified: i64,
}

impl RemoteFile {
    /// `datetime.utcfromtimestamp(mtime).replace(tzinfo=UTC).isoformat()`.
    pub fn isoformat(&self) -> String {
        chrono::DateTime::from_timestamp(self.modified, 0)
            .map(|t| t.format("%Y-%m-%dT%H:%M:%S+00:00").to_string())
            .unwrap_or_default()
    }
}

pub struct SftpSource {
    handle: Handle,
    sftp: SftpSession,
    // The SSH connection the SFTP channel runs on, kept open with it.
    _ssh: russh::client::Handle<mage_ssh_tunnel::Checker>,
    tables: Vec<TableSpec>,
    start_date: Option<String>,
    decryption: Option<Decryption>,
    /// The private key from SSM, imported once.
    key_imported: std::sync::OnceLock<()>,
}

/// The server's words for SSH failures, for an SFTP server.
#[allow(clippy::needless_pass_by_value, reason = "used as map_err(ssh_error)")]
fn ssh_error(e: mage_ssh_tunnel::TunnelError) -> SingerError {
    let message = e.message.replace("SSH bastion", "SFTP server");
    if e.retryable {
        SingerError::Retryable(message)
    } else {
        SingerError::Invalid(message)
    }
}

impl SftpSource {
    pub fn connect(handle: Handle, config: &PyValue) -> Result<SftpSource, SingerError> {
        let host = text(config, "host")
            .ok_or_else(|| invalid("The SFTP source needs host in its config."))?;
        let username = text(config, "username")
            .ok_or_else(|| invalid("The SFTP source needs username in its config."))?;
        let port = text(config, "port")
            .and_then(|p| p.trim().parse::<u16>().ok())
            .unwrap_or(22);
        let password = text(config, "password").filter(|p| !p.is_empty());
        let key_file = text(config, "private_key_file").filter(|p| !p.is_empty());
        // tap-sftp's `encoding_format`: the files' encoding for every table that names none
        // (SINGER_GAPS E5). Its `user_dir` is read and not used by the tap, nor here.
        let encoding_format = text(config, "encoding_format").filter(|e| !e.is_empty());
        let tables = config
            .get("tables")
            .and_then(PyValue::as_list)
            .unwrap_or_default()
            .iter()
            .map(|spec| match &encoding_format {
                Some(encoding) if text(spec, "encoding").is_none() => {
                    let mut spec = spec.clone();
                    spec.set("encoding", PyValue::Str(encoding.clone()));
                    TableSpec::new(&spec)
                }
                _ => TableSpec::new(spec),
            })
            .collect::<Result<Vec<_>, _>>()?;
        // tap-sftp's `request_timeout` (seconds): here the time a connection may take.
        let connect_timeout = text(config, "request_timeout")
            .and_then(|t| t.trim().parse::<f64>().ok())
            .filter(|t| *t > 0.0 && t.is_finite())
            .map_or(
                std::time::Duration::from_secs(30),
                std::time::Duration::from_secs_f64,
            );
        let decryption = decryption(config)?;
        // A private key when one is given; then, as paramiko retried, the password.
        let mut attempts = Vec::new();
        if let Some(key) = &key_file {
            let path = shellexpand_home(key);
            attempts.push(mage_ssh_tunnel::Auth::Key {
                key: path,
                passphrase: None,
            });
        }
        if let Some(password) = &password {
            attempts.push(mage_ssh_tunnel::Auth::Password(password.clone()));
        }
        if attempts.is_empty() {
            return Err(invalid(
                "The SFTP source needs a password or a private_key_file in its config.",
            ));
        }
        let (ssh, sftp) = handle.block_on(async {
            let mut last = None;
            for auth in attempts {
                let settings = mage_ssh_tunnel::TunnelSettings {
                    host: host.clone(),
                    port,
                    user: username.clone(),
                    auth,
                    host_key: mage_ssh_tunnel::HostKey::Any,
                    connect_timeout,
                };
                match mage_ssh_tunnel::session(&settings).await {
                    Ok((ssh, _)) => {
                        let channel = ssh
                            .channel_open_session()
                            .await
                            .map_err(|e| invalid(format!("SFTP server {host}:{port}: {e}")))?;
                        channel
                            .request_subsystem(true, "sftp")
                            .await
                            .map_err(|e| invalid(format!("SFTP server {host}:{port}: {e}")))?;
                        let sftp = SftpSession::new(channel.into_stream())
                            .await
                            .map_err(|e| invalid(format!("SFTP server {host}:{port}: {e}")))?;
                        return Ok((ssh, sftp));
                    }
                    Err(e) => last = Some(ssh_error(e)),
                }
            }
            Err(last.expect("an attempt was made"))
        })?;
        Ok(SftpSource {
            handle,
            sftp,
            _ssh: ssh,
            tables,
            start_date: text(config, "start_date"),
            decryption,
            key_imported: std::sync::OnceLock::new(),
        })
    }

    /// The table configured for a stream; none when none is or several are (as
    /// `sync_stream`, which skipped the stream then).
    fn table(&self, name: &str) -> Option<&TableSpec> {
        let mut named = self.tables.iter().filter(|t| t.table_name == name);
        match (named.next(), named.next()) {
            (Some(table), None) => Some(table),
            _ => None,
        }
    }

    /// `get_files_by_prefix`: the non-empty files under a folder, recursively, named
    /// `<folder>/<name>` (`.` for an empty prefix).
    fn files_under(&self, prefix: &str) -> Result<Vec<RemoteFile>, SingerError> {
        let prefix = if prefix.is_empty() { "." } else { prefix };
        let mut found = Vec::new();
        let mut folders = vec![prefix.to_string()];
        while let Some(folder) = folders.pop() {
            let entries = self
                .handle
                .block_on(self.sftp.read_dir(folder.as_str()))
                .map_err(|e| invalid(format!("Directory '{folder}' cannot be read: {e}")))?;
            for entry in entries {
                let name = entry.file_name();
                if name == "." || name == ".." {
                    continue;
                }
                let path = format!("{folder}/{name}");
                let metadata = entry.metadata();
                if metadata.is_dir() {
                    folders.push(path);
                } else if metadata.size.unwrap_or(0) > 0 {
                    found.push(RemoteFile {
                        path,
                        modified: metadata
                            .mtime
                            .map_or_else(|| chrono::Utc::now().timestamp(), i64::from),
                    });
                }
            }
        }
        Ok(found)
    }

    /// A table's files whose path matches its pattern, oldest first.
    fn files(&self, table: &TableSpec) -> Result<Vec<RemoteFile>, SingerError> {
        let mut files: Vec<RemoteFile> = self
            .files_under(&table.search_prefix)?
            .into_iter()
            .filter(|f| table.search_pattern.is_match(&f.path))
            .collect();
        files.sort_by(|a, b| a.modified.cmp(&b.modified).then(a.path.cmp(&b.path)));
        Ok(files)
    }

    /// A file downloaded to a temporary file, decrypted when the source decrypts, with the
    /// name it is read as.
    fn download(&self, file: &RemoteFile) -> Result<(String, std::fs::File), SingerError> {
        let fail = |e: String| invalid(format!("{}: {e}", file.path));
        let local = self
            .handle
            .block_on(async {
                use tokio::io::AsyncWriteExt;
                let mut remote = self
                    .sftp
                    .open(file.path.as_str())
                    .await
                    .map_err(|e| e.to_string())?;
                let local = tempfile::tempfile().map_err(|e| format!("a temporary file: {e}"))?;
                let mut local =
                    tokio::io::BufWriter::with_capacity(CHUNK, tokio::fs::File::from_std(local));
                tokio::io::copy(&mut remote, &mut local)
                    .await
                    .map_err(|e| e.to_string())?;
                local.flush().await.map_err(|e| e.to_string())?;
                remote.close().await.map_err(|e| e.to_string())?;
                Ok(local.into_inner().into_std().await)
            })
            .map_err(fail)?;
        let mut name = file.path.clone();
        let Some(decryption) = &self.decryption else {
            return Ok((name, local));
        };
        let local = self.decrypt(decryption, &file.path, local)?;
        // os.path.splitext: the name without its last extension.
        if let Some((stem, _)) = name.rsplit_once('.')
            && !stem.ends_with('/')
            && !stem.is_empty()
        {
            name = stem.to_string();
        }
        Ok((name, local))
    }

    fn decrypt(
        &self,
        decryption: &Decryption,
        path: &str,
        file: std::fs::File,
    ) -> Result<std::fs::File, SingerError> {
        if self.key_imported.get().is_none() {
            let key = self
                .handle
                .block_on(ssm_parameter(&decryption.ssm_key_name))?;
            gpg_import(&decryption.gnupghome, &key)?;
            let _ = self.key_imported.set(());
        }
        gpg_decrypt(&decryption.gnupghome, &decryption.passphrase, file)
            .map_err(|e| invalid(format!("Decryption of file failed: {path}: {e}")))
    }

    /// The rows of a file's parts, as `DictReader` read them, with the header checks of
    /// `get_row_iterator`; `each` gets the row's (name, value) pairs and says whether to go
    /// on. A row at a time is in memory.
    fn rows(
        &self,
        table: &TableSpec,
        name: &str,
        file: std::fs::File,
        mut each: impl FnMut(Vec<(String, PyValue)>) -> Result<bool, SingerError>,
    ) -> Result<Vec<String>, SingerError> {
        let fail = |e: String| invalid(format!("{name}: {e}"));
        let mut fieldnames = Vec::new();
        each_part(name, file, &mut |part| {
            skip_lines(part, table.skip_rows).map_err(fail)?;
            let mut chars = pycsv::Decoded::new(part, &table.encoding).map_err(fail)?;
            let error = chars.error();
            let failed = || error.get().map(|e| fail(e.clone()));
            let mut reader = DictReader::new(&mut chars, table.delimiter);
            if let Some(e) = failed() {
                return Err(e);
            }
            if table.sanitize_header {
                reader.fieldnames = reader
                    .fieldnames
                    .iter()
                    .map(|n| pycsv::sanitize(n))
                    .collect();
            }
            let headers: Vec<&str> = reader
                .fieldnames
                .iter()
                .map(String::as_str)
                .chain(META_COLUMNS)
                .collect();
            let missing: Vec<&String> = table
                .key_properties
                .iter()
                .filter(|k| !headers.contains(&k.as_str()))
                .collect();
            if !missing.is_empty() {
                return Err(fail(format!(
                    "CSV file missing required headers: {missing:?}"
                )));
            }
            let missing: Vec<&String> = table
                .date_overrides
                .iter()
                .filter(|k| !headers.contains(&k.as_str()))
                .collect();
            if !missing.is_empty() {
                return Err(fail(format!(
                    "CSV file missing date_overrides headers: {missing:?}"
                )));
            }
            fieldnames.clone_from(&reader.fieldnames);
            while let Some(row) = reader.next_row() {
                // A row the decoding error cut is not a row.
                if let Some(e) = failed() {
                    return Err(e);
                }
                if !each(row)? {
                    return Ok(false);
                }
            }
            match failed() {
                Some(e) => Err(e),
                None => Ok(true),
            }
        })?;
        Ok(fieldnames)
    }

    /// `get_schema_for_table`: the columns typed from the newest file's first rows.
    fn schema(&self, table: &TableSpec) -> Result<PyValue, SingerError> {
        let files = self.files(table)?;
        // The newest; among files of the same time, the first in path order.
        let Some(newest) = files
            .iter()
            .max_by(|a, b| a.modified.cmp(&b.modified).then(b.path.cmp(&a.path)))
        else {
            return Ok(PyValue::Dict(Vec::new()));
        };
        let (name, local) = self.download(newest)?;
        let mut samples: Vec<Vec<(String, PyValue)>> = Vec::new();
        let fieldnames = self.rows(table, &name, local, |mut row| {
            row.retain(|(k, _)| k != pycsv::EXTRA);
            samples.push(row);
            Ok(samples.len() < SAMPLE_ROWS)
        })?;
        if samples.is_empty() {
            samples.push(
                fieldnames
                    .iter()
                    .map(|n| (n.clone(), PyValue::Null))
                    .collect(),
            );
        }
        // count_sample: each column's kinds, in the order columns first appear.
        let mut summary: Vec<(String, Vec<(&'static str, u64)>)> = Vec::new();
        for sample in &samples {
            for (key, value) in sample {
                let at = if let Some(at) = summary.iter().position(|(k, _)| k == key) {
                    at
                } else {
                    summary.push((key.clone(), Vec::new()));
                    summary.len() - 1
                };
                let kind = if table.date_overrides.contains(key) {
                    Some("date-time")
                } else {
                    infer(value)
                };
                if let Some(kind) = kind {
                    let counts = &mut summary[at].1;
                    match counts.iter_mut().find(|(k, _)| *k == kind) {
                        Some(count) => count.1 += 1,
                        None => counts.push((kind, 1)),
                    }
                }
            }
        }
        let str_ = |s: &str| PyValue::Str(s.into());
        let types = |names: &[&str]| PyValue::List(names.iter().map(|n| str_(n)).collect());
        let mut properties: Vec<(String, PyValue)> = Vec::new();
        for (key, counts) in summary {
            let property = match pick_datatype(&counts) {
                "date-time" => PyValue::Dict(vec![(
                    "anyOf".into(),
                    PyValue::List(vec![
                        PyValue::Dict(vec![
                            ("type".into(), types(&["null", "string"])),
                            ("format".into(), str_("date-time")),
                        ]),
                        PyValue::Dict(vec![("type".into(), types(&["null", "string"]))]),
                    ]),
                )]),
                "string" => PyValue::Dict(vec![("type".into(), types(&["null", "string"]))]),
                kind => PyValue::Dict(vec![("type".into(), types(&["null", kind, "string"]))]),
            };
            properties.push((key, property));
        }
        properties.push((
            SOURCE_FILE.into(),
            PyValue::Dict(vec![("type".into(), types(&["string"]))]),
        ));
        properties.push((
            SOURCE_LINENO.into(),
            PyValue::Dict(vec![("type".into(), types(&["integer"]))]),
        ));
        properties.push((
            SOURCE_LAST_MODIFIED.into(),
            PyValue::Dict(vec![
                ("type".into(), types(&["string"])),
                ("format".into(), str_("date-time")),
            ]),
        ));
        properties.push((
            pycsv::EXTRA.into(),
            PyValue::Dict(vec![
                ("type".into(), types(&["array"])),
                (
                    "items".into(),
                    PyValue::Dict(vec![("type".into(), str_("string"))]),
                ),
            ]),
        ));
        Ok(PyValue::Dict(vec![
            ("type".into(), str_("object")),
            ("properties".into(), PyValue::Dict(properties)),
        ]))
    }

    /// `--discover`: a stream per table (or per named one), as the Python source's
    /// `build_catalog_entry` wrote it.
    pub fn discover(&self, streams: Option<&[String]>) -> Result<PyValue, SingerError> {
        let mut entries = Vec::new();
        for table in &self.tables {
            if streams.is_some_and(|s| !s.is_empty() && !s.contains(&table.table_name)) {
                continue;
            }
            let schema = mage_singer::source::normalize_schema(&self.schema(table)?)?;
            entries.push(catalog_entry(&table.table_name, schema));
        }
        Ok(PyValue::Dict(vec![(
            "streams".into(),
            PyValue::List(entries),
        )]))
    }

    /// `--load_sample_data`: each stream's newest file's first rows, converted.
    pub fn sample(
        &self,
        catalog: &PyValue,
        streams: &[String],
    ) -> Result<Vec<(String, Vec<PyValue>)>, SingerError> {
        let mut samples = Vec::new();
        for name in streams {
            let entry = catalog_streams(catalog)
                .into_iter()
                .find(|s| s.get("tap_stream_id").and_then(PyValue::as_str) == Some(name));
            let (Some(entry), Some(table)) = (entry, self.table(name)) else {
                samples.push((name.clone(), Vec::new()));
                continue;
            };
            let converter = Converter::new(entry)?;
            let files = self.files(table)?;
            let mut records = Vec::new();
            if let Some(newest) = files.last() {
                let (file_name, local) = self.download(newest)?;
                let mut lineno = 2u64;
                self.rows(table, &file_name, local, |row| {
                    records.push(converter.record(row, &file_name, lineno, newest)?);
                    lineno += 1;
                    Ok(records.len() < SAMPLE_ROWS)
                })?;
            }
            samples.push((name.clone(), records));
        }
        Ok(samples)
    }

    /// `do_sync`: each selected stream's SCHEMA, the state, its records and a STATE per
    /// file. Returns the records of each stream.
    pub fn sync(
        &self,
        catalog: &PyValue,
        state: Option<&PyValue>,
        out: &mut dyn std::io::Write,
        log: mage_singer::source::Log<'_>,
    ) -> Result<mage_singer::source::Counts, SingerError> {
        let write = |out: &mut dyn std::io::Write, line: &str| {
            out.write_all(line.as_bytes())
                .and_then(|()| out.write_all(b"\n"))
                .map_err(|e| invalid(format!("writing the lines: {e}")))
        };
        let mut state = state.cloned().unwrap_or(PyValue::Dict(Vec::new()));
        let mut counts = Vec::new();
        for entry in catalog_streams(catalog) {
            if !stream_selected(entry) {
                continue;
            }
            let name = entry
                .get("tap_stream_id")
                .and_then(PyValue::as_str)
                .unwrap_or_default()
                .to_string();
            write(out, &state_line(&state))?;
            write(out, &schema_line(entry)?)?;
            log(
                "INFO",
                &format!("{name}: Starting sync"),
                PyValue::Dict(Vec::new()),
            );
            let Some(table) = self.table(&name) else {
                log(
                    "INFO",
                    &format!("No table configuration found for \"{name}\""),
                    PyValue::Dict(Vec::new()),
                );
                counts.push((name, 0));
                continue;
            };
            let since = match state
                .get("bookmarks")
                .and_then(|b| b.get(&name))
                .and_then(|b| b.get(BOOKMARK))
                .and_then(PyValue::as_str)
            {
                Some(bookmark) => bookmark.to_string(),
                None => self
                    .start_date
                    .clone()
                    .ok_or_else(|| invalid("The SFTP source needs start_date in its config."))?,
            };
            let since = utc_seconds(&since)
                .ok_or_else(|| invalid(format!("Stream {name}: {since:?} is not a date-time.")))?;
            let converter = Converter::new(entry)?;
            let files: Vec<RemoteFile> = self
                .files(table)?
                .into_iter()
                .filter(|f| f.modified as f64 > since)
                .collect();
            log(
                "INFO",
                &format!("Found {} files to be synced.", files.len()),
                PyValue::Dict(vec![("stream".into(), PyValue::Str(name.clone()))]),
            );
            let mut synced = 0u64;
            let mut lines = String::with_capacity(1 << 20);
            for file in &files {
                let (file_name, local) = self.download(file)?;
                let started = synced;
                self.rows(table, &file_name, local, |row| {
                    // sync_file's count of the file's records, from 2 (the header's line).
                    let lineno = synced - started + 2;
                    let record = converter.record(row, &file_name, lineno, file)?;
                    let message = PyValue::Dict(vec![
                        ("type".into(), PyValue::Str("RECORD".into())),
                        ("stream".into(), PyValue::Str(name.clone())),
                        ("record".into(), record),
                    ]);
                    message.simplejson_into(&mut lines);
                    lines.push('\n');
                    synced += 1;
                    if lines.len() >= 1 << 20 {
                        out.write_all(lines.as_bytes())
                            .map_err(|e| invalid(format!("writing the lines: {e}")))?;
                        lines.clear();
                    }
                    Ok(true)
                })?;
                out.write_all(lines.as_bytes())
                    .map_err(|e| invalid(format!("writing the lines: {e}")))?;
                lines.clear();
                set_bookmark(&mut state, &name, PyValue::Str(file.isoformat()));
                write(out, &state_line(&state))?;
                log(
                    "INFO",
                    &format!("Synced file \"{}\".", file.path),
                    PyValue::Dict(vec![
                        (
                            "records".into(),
                            PyValue::Int((synced - started).to_string()),
                        ),
                        ("stream".into(), PyValue::Str(name.clone())),
                    ]),
                );
            }
            out.flush()
                .map_err(|e| invalid(format!("writing the lines: {e}")))?;
            counts.push((name, synced));
        }
        Ok(counts)
    }
}

fn shellexpand_home(path: &str) -> String {
    match (path.strip_prefix("~/"), std::env::var("HOME")) {
        (Some(rest), Ok(home)) => format!("{home}/{rest}"),
        _ => path.to_string(),
    }
}

/// The first `n` lines (by `\n`) left out, as `iterable.__next__()` skipped them.
fn skip_lines(reader: &mut dyn std::io::BufRead, n: usize) -> Result<(), String> {
    let mut line = Vec::new();
    for _ in 0..n {
        line.clear();
        if reader
            .read_until(b'\n', &mut line)
            .map_err(|e| e.to_string())?
            == 0
        {
            break;
        }
    }
    Ok(())
}

/// `compression.infer`: `each` reads a `.gz` file gunzipped, each member of a `.zip` file,
/// else the file, a chunk at a time, and says whether to go on.
#[allow(
    clippy::case_sensitive_file_extension_comparisons,
    reason = "as the Python tap (singer_encodings/compression.py), case-sensitive"
)]
pub fn each_part(
    name: &str,
    file: std::fs::File,
    each: &mut dyn FnMut(&mut dyn std::io::BufRead) -> Result<bool, SingerError>,
) -> Result<(), SingerError> {
    use std::io::{BufReader, Seek};
    let fail = |e: String| invalid(format!("{name}: {e}"));
    let mut file = file;
    file.seek(std::io::SeekFrom::Start(0))
        .map_err(|e| fail(e.to_string()))?;
    if name.ends_with(".tar.gz") {
        return Err(fail("tar.gz not supported".into()));
    }
    if name.ends_with(".gz") {
        let gz = flate2::bufread::MultiGzDecoder::new(BufReader::with_capacity(CHUNK, file));
        each(&mut BufReader::with_capacity(CHUNK, gz))?;
        return Ok(());
    }
    if name.ends_with(".zip") {
        let mut archive = zip::ZipArchive::new(file).map_err(|e| fail(e.to_string()))?;
        for index in 0..archive.len() {
            let member = archive.by_index(index).map_err(|e| fail(e.to_string()))?;
            if member.is_dir() {
                continue;
            }
            if !each(&mut BufReader::with_capacity(CHUNK, member))? {
                break;
            }
        }
        return Ok(());
    }
    each(&mut BufReader::with_capacity(CHUNK, file))?;
    Ok(())
}

/// `infer`: the kind of a sampled value, as Python's `int()` and `float()` read it.
fn infer(value: &PyValue) -> Option<&'static str> {
    let PyValue::Str(text) = value else {
        return None;
    };
    if text.is_empty() {
        return None;
    }
    if mage_singer::coerce::python_int(text).is_some() {
        Some("integer")
    } else if mage_singer::coerce::python_float(text).is_some() {
        Some("number")
    } else {
        Some("string")
    }
}

/// `pick_datatype`.
fn pick_datatype(counts: &[(&'static str, u64)]) -> &'static str {
    let has = |kind: &str| counts.iter().any(|(k, n)| *k == kind && *n > 0);
    if has("date-time") {
        return "date-time";
    }
    match counts.len() {
        1 if has("integer") => "integer",
        1 if has("number") => "number",
        2 if has("integer") && has("number") => "number",
        _ => "string",
    }
}

/// The catalog entry `build_catalog_entry` makes: `FULL_TABLE`, no keys, each column
/// available.
fn catalog_entry(name: &str, schema: PyValue) -> PyValue {
    let str_ = |s: &str| PyValue::Str(s.into());
    let mut root = vec![
        ("table-key-properties".into(), PyValue::List(Vec::new())),
        ("forced-replication-method".into(), str_("FULL_TABLE")),
        ("valid-replication-keys".into(), PyValue::List(Vec::new())),
    ];
    let properties: Vec<String> = schema
        .get("properties")
        .and_then(PyValue::as_dict)
        .unwrap_or_default()
        .iter()
        .map(|(k, _)| k.clone())
        .collect();
    let has_schema = schema.as_dict().is_some_and(|d| !d.is_empty());
    if has_schema {
        root.push(("inclusion".into(), str_("available")));
        root.push(("schema-name".into(), str_(name)));
    }
    root.push(("selected".into(), PyValue::Bool(false)));
    let mut metadata = vec![PyValue::Dict(vec![
        ("breadcrumb".into(), PyValue::List(Vec::new())),
        ("metadata".into(), PyValue::Dict(root)),
    ])];
    if has_schema {
        for property in properties {
            metadata.push(PyValue::Dict(vec![
                (
                    "breadcrumb".into(),
                    PyValue::List(vec![str_("properties"), str_(&property)]),
                ),
                (
                    "metadata".into(),
                    PyValue::Dict(vec![("inclusion".into(), str_("available"))]),
                ),
            ]));
        }
    }
    PyValue::Dict(vec![
        ("tap_stream_id".into(), str_(name)),
        ("replication_key".into(), str_("")),
        ("replication_method".into(), str_("FULL_TABLE")),
        ("key_properties".into(), PyValue::List(Vec::new())),
        ("schema".into(), schema),
        ("stream".into(), str_(name)),
        ("metadata".into(), PyValue::List(metadata)),
        ("auto_add_new_fields".into(), PyValue::Bool(false)),
    ])
}

fn catalog_streams(catalog: &PyValue) -> Vec<&PyValue> {
    catalog
        .get("streams")
        .and_then(PyValue::as_list)
        .unwrap_or_default()
        .iter()
        .collect()
}

/// `stream_is_selected`: the stream's own metadata says selected.
fn stream_selected(entry: &PyValue) -> bool {
    entry
        .get("metadata")
        .and_then(PyValue::as_list)
        .unwrap_or_default()
        .iter()
        .any(|m| {
            m.get("breadcrumb")
                .and_then(PyValue::as_list)
                .is_some_and(<[PyValue]>::is_empty)
                && m.get("metadata")
                    .and_then(|d| d.get("selected"))
                    .is_some_and(PyValue::truthy)
        })
}

fn state_line(state: &PyValue) -> String {
    PyValue::Dict(vec![
        ("type".into(), PyValue::Str("STATE".into())),
        ("value".into(), state.clone()),
    ])
    .simplejson()
}

/// `write_schema(stream, schema, table-key-properties, replication_method=...)`.
fn schema_line(entry: &PyValue) -> Result<String, SingerError> {
    let name = entry.get("tap_stream_id").cloned().unwrap_or(PyValue::Null);
    let schema =
        mage_singer::source::normalize_schema(entry.get("schema").unwrap_or(&PyValue::Null))?;
    let keys = entry
        .get("metadata")
        .and_then(PyValue::as_list)
        .unwrap_or_default()
        .iter()
        .find(|m| {
            m.get("breadcrumb")
                .and_then(PyValue::as_list)
                .is_some_and(<[PyValue]>::is_empty)
        })
        .and_then(|m| m.get("metadata"))
        .and_then(|m| m.get("table-key-properties"))
        .cloned()
        .unwrap_or(PyValue::Null);
    let mut line = vec![
        ("type".into(), PyValue::Str("SCHEMA".into())),
        ("stream".into(), name),
        ("schema".into(), schema),
        ("key_properties".into(), keys),
    ];
    if let Some(method) = entry.get("replication_method").filter(|m| m.truthy()) {
        line.push(("replication_method".into(), method.clone()));
    }
    Ok(PyValue::Dict(line).simplejson())
}

/// `singer.write_bookmark(state, stream, 'modified_since', value)`.
fn set_bookmark(state: &mut PyValue, stream: &str, value: PyValue) {
    if !matches!(state, PyValue::Dict(_)) {
        *state = PyValue::Dict(Vec::new());
    }
    let mut bookmarks = match state.get("bookmarks") {
        Some(b @ PyValue::Dict(_)) => b.clone(),
        _ => PyValue::Dict(Vec::new()),
    };
    let mut entry = match bookmarks.get(stream) {
        Some(e @ PyValue::Dict(_)) => e.clone(),
        _ => PyValue::Dict(Vec::new()),
    };
    entry.set(BOOKMARK, value);
    bookmarks.set(stream, entry);
    state.set("bookmarks", bookmarks);
}

/// A date-time as seconds since 1970 in UTC (`strptime_to_utc`; no zone is UTC).
fn utc_seconds(text: &str) -> Option<f64> {
    let written = mage_singer::datelike::written(text).ok()?;
    let at = chrono::NaiveDateTime::parse_from_str(&written, "%Y-%m-%d %H:%M:%S%.f").ok()?;
    let utc = at.and_utc();
    Some(utc.timestamp() as f64 + f64::from(utc.timestamp_subsec_micros()) / 1e6)
}

/// singer's `strftime(strptime_to_utc(value))`: `%Y-%m-%dT%H:%M:%S.%fZ`.
fn singer_datetime(text: &str) -> Option<String> {
    let written = mage_singer::datelike::written(text).ok()?;
    Some(format!("{}Z", written.replacen(' ', "T", 1)))
}

/// singer's `Transformer` for a stream: its schema's properties and deselected columns.
struct Converter {
    /// None: a schema without a type, whose records are written as read.
    properties: Option<Vec<(String, PyValue)>>,
    deselected: Vec<String>,
}

impl Converter {
    fn new(entry: &PyValue) -> Result<Converter, SingerError> {
        let schema =
            mage_singer::source::normalize_schema(entry.get("schema").unwrap_or(&PyValue::Null))?;
        let properties = if schema.get("type").is_some() || schema.get("anyOf").is_some() {
            Some(
                schema
                    .get("properties")
                    .and_then(PyValue::as_dict)
                    .unwrap_or_default()
                    .to_vec(),
            )
        } else {
            None
        };
        // filter_data_by_metadata: columns deselected (not automatic) or unsupported.
        let deselected = entry
            .get("metadata")
            .and_then(PyValue::as_list)
            .unwrap_or_default()
            .iter()
            .filter_map(|m| {
                let breadcrumb = m.get("breadcrumb")?.as_list()?;
                if breadcrumb.len() != 2 {
                    return None;
                }
                let data = m.get("metadata")?;
                let inclusion = data.get("inclusion").and_then(PyValue::as_str);
                if inclusion == Some("automatic") {
                    return None;
                }
                let dropped = data.get("selected") == Some(&PyValue::Bool(false))
                    || inclusion == Some("unsupported");
                dropped.then(|| breadcrumb[1].as_str().map(str::to_string))?
            })
            .collect();
        Ok(Converter {
            properties,
            deselected,
        })
    }

    /// A row as the record written: its columns, then `_sdc_extra` and the file's columns,
    /// converted by the schema.
    fn record(
        &self,
        row: Vec<(String, PyValue)>,
        file_name: &str,
        lineno: u64,
        file: &RemoteFile,
    ) -> Result<PyValue, SingerError> {
        let mut fields = row;
        let mut put = |key: &str, value: PyValue| match fields.iter_mut().find(|(k, _)| k == key) {
            Some(pair) => pair.1 = value,
            None => fields.push((key.to_string(), value)),
        };
        put(SOURCE_FILE, PyValue::Str(file_name.to_string()));
        put(SOURCE_LINENO, PyValue::Int(lineno.to_string()));
        put(SOURCE_LAST_MODIFIED, PyValue::Str(file.isoformat()));
        fields.retain(|(k, _)| !self.deselected.contains(k));
        let Some(properties) = &self.properties else {
            return Ok(PyValue::Dict(fields));
        };
        if properties.is_empty() {
            return Ok(PyValue::Dict(fields));
        }
        let mut record = Vec::with_capacity(fields.len());
        for (key, value) in fields {
            let Some((_, schema)) = properties.iter().find(|(k, _)| *k == key) else {
                continue;
            };
            match transform(&value, schema) {
                Some(converted) => record.push((key, converted)),
                None => {
                    return Err(invalid(format!(
                        "{file_name}, line {lineno}: column {key}: {} does not match the \
                         schema {}",
                        value.dumps(),
                        schema.dumps()
                    )));
                }
            }
        }
        Ok(PyValue::Dict(record))
    }
}

/// `Transformer.transform_recur`: the value as the first of the schema's types that takes
/// it (null last), or None.
fn transform(value: &PyValue, schema: &PyValue) -> Option<PyValue> {
    if let Some(options) = schema.get("anyOf").and_then(PyValue::as_list) {
        return options.iter().find_map(|option| transform(value, option));
    }
    let Some(types) = schema.get("type") else {
        return Some(value.clone());
    };
    let mut types: Vec<&str> = match types {
        PyValue::List(items) => items.iter().filter_map(PyValue::as_str).collect(),
        PyValue::Str(one) => vec![one.as_str()],
        _ => Vec::new(),
    };
    if let Some(at) = types.iter().position(|t| *t == "null") {
        types.remove(at);
        types.push("null");
    }
    types
        .into_iter()
        .find_map(|kind| transform_one(value, kind, schema))
}

fn transform_one(value: &PyValue, kind: &str, schema: &PyValue) -> Option<PyValue> {
    if kind == "null" {
        return match value {
            PyValue::Null => Some(PyValue::Null),
            PyValue::Str(s) if s.is_empty() => Some(PyValue::Null),
            _ => None,
        };
    }
    if schema.get("format").and_then(PyValue::as_str) == Some("date-time") {
        return match value {
            PyValue::Str(s) if !s.is_empty() => singer_datetime(s).map(PyValue::Str),
            _ => None,
        };
    }
    match kind {
        "array" => match value {
            PyValue::List(items) => {
                let item_schema = schema
                    .get("items")
                    .cloned()
                    .unwrap_or(PyValue::Dict(Vec::new()));
                items
                    .iter()
                    .map(|item| transform(item, &item_schema))
                    .collect::<Option<Vec<_>>>()
                    .map(PyValue::List)
            }
            _ => None,
        },
        "object" => match value {
            PyValue::Dict(_) => Some(value.clone()),
            _ => None,
        },
        "string" => match value {
            PyValue::Null => None,
            PyValue::Str(_) => Some(value.clone()),
            other => Some(PyValue::Str(other.py_str_any())),
        },
        "integer" => match value {
            PyValue::Str(s) => {
                mage_singer::coerce::python_int(&s.replace(',', "")).map(PyValue::Int)
            }
            PyValue::Int(_) => Some(value.clone()),
            _ => None,
        },
        "number" => match value {
            PyValue::Str(s) => {
                mage_singer::coerce::python_float(&s.replace(',', "")).map(PyValue::Float)
            }
            PyValue::Int(digits) => digits.parse::<f64>().ok().map(PyValue::Float),
            PyValue::Float(_) => Some(value.clone()),
            _ => None,
        },
        "boolean" => Some(PyValue::Bool(match value {
            PyValue::Str(s) => !s.is_empty() && !s.eq_ignore_ascii_case("false"),
            PyValue::Null => false,
            PyValue::List(items) => !items.is_empty(),
            other => other.truthy(),
        })),
        _ => None,
    }
}

/// An SSM parameter's value, decrypted (`get_parameter(Name, WithDecryption=True`)), with
/// the environment's AWS credentials and region (`AWS_ENDPOINT_URL_SSM` for another
/// endpoint).
async fn ssm_parameter(name: &str) -> Result<String, SingerError> {
    let config = aws_config::defaults(aws_config::BehaviorVersion::latest())
        .load()
        .await;
    let client = aws_sdk_ssm::Client::new(&config);
    let answer = client
        .get_parameter()
        .name(name)
        .with_decryption(true)
        .send()
        .await
        .map_err(|e| {
            invalid(format!(
                "Reading the decryption key {name} from AWS SSM: {}",
                aws_sdk_ssm::error::DisplayErrorContext(&e)
            ))
        })?;
    answer
        .parameter()
        .and_then(|p| p.value())
        .map(str::to_string)
        .ok_or_else(|| invalid(format!("The SSM parameter {name} has no value.")))
}

fn gpg(gnupghome: &str) -> std::process::Command {
    let mut command =
        std::process::Command::new(std::env::var("MAGE_GPG").unwrap_or_else(|_| "gpg".into()));
    command.args(["--homedir", gnupghome, "--batch", "--no-tty", "--yes"]);
    command
}

/// Runs gpg with `input` on its standard input; its standard output in a temporary file.
fn run_gpg(
    mut command: std::process::Command,
    input: std::process::Stdio,
    what: &str,
) -> Result<std::fs::File, String> {
    use std::io::{Read, Seek};
    use std::process::Stdio;
    let output = tempfile::tempfile().map_err(|e| format!("{what}: a temporary file: {e}"))?;
    let mut child = command
        .stdin(input)
        .stdout(output.try_clone().map_err(|e| format!("{what}: {e}"))?)
        .stderr(Stdio::piped())
        .spawn()
        .map_err(|e| format!("{what}: gpg could not be run ({e}); install GnuPG"))?;
    let mut stderr = String::new();
    if let Some(mut pipe) = child.stderr.take() {
        let _ = pipe.read_to_string(&mut stderr);
    }
    let status = child.wait().map_err(|e| format!("{what}: {e}"))?;
    if !status.success() {
        return Err(format!("{what}: {}", stderr.trim()));
    }
    let mut output = output;
    output
        .seek(std::io::SeekFrom::Start(0))
        .map_err(|e| format!("{what}: {e}"))?;
    Ok(output)
}

/// `gpg.import_keys(key)` into `gnupghome`.
fn gpg_import(gnupghome: &str, key: &str) -> Result<(), SingerError> {
    use std::io::{Seek, Write};
    std::fs::create_dir_all(gnupghome)
        .map_err(|e| invalid(format!("gnupghome {gnupghome}: {e}")))?;
    let mut input = tempfile::tempfile().map_err(|e| invalid(e.to_string()))?;
    input
        .write_all(key.as_bytes())
        .and_then(|()| input.seek(std::io::SeekFrom::Start(0)))
        .map_err(|e| invalid(e.to_string()))?;
    let mut command = gpg(gnupghome);
    command.arg("--import");
    run_gpg(command, input.into(), "Importing the decryption key").map_err(invalid)?;
    Ok(())
}

/// `gpg.decrypt_file(..., passphrase=...)`: the file decrypted, into a temporary file.
fn gpg_decrypt(
    gnupghome: &str,
    passphrase: &str,
    file: std::fs::File,
) -> Result<std::fs::File, String> {
    use std::io::Seek;
    // The passphrase by a file descriptor of its own: the file goes on standard input.
    let folder = tempfile::tempdir().map_err(|e| e.to_string())?;
    let secret = folder.path().join("passphrase");
    std::fs::write(&secret, passphrase).map_err(|e| e.to_string())?;
    let mut file = file;
    file.seek(std::io::SeekFrom::Start(0))
        .map_err(|e| e.to_string())?;
    let mut command = gpg(gnupghome);
    command.args(["--pinentry-mode", "loopback", "--passphrase-file"]);
    command.arg(&secret);
    command.args(["--decrypt"]);
    run_gpg(command, file.into(), "Decrypting")
}

#[cfg(test)]
mod conversion_tests {
    use super::*;

    #[test]
    fn decryption_takes_either_name_and_refuses_what_is_not_a_mapping() {
        let config = |text: &str| PyValue::parse(text).unwrap();
        let full = r#"{"SSM_key_name": "k", "gnupghome": "/g", "passphrase": "p"}"#;
        for key in ["decryption_configs", "decryption_config"] {
            let found = decryption(&config(&format!(r#"{{"{key}": {full}}}"#)))
                .unwrap()
                .unwrap();
            assert_eq!(
                (found.ssm_key_name.as_str(), found.gnupghome.as_str()),
                ("k", "/g")
            );
            let error = decryption(&config(&format!(r#"{{"{key}": {{"gnupghome": "/g"}}}}"#)))
                .err()
                .unwrap()
                .to_string();
            assert!(
                error.contains(&format!("{key} needs SSM_key_name")),
                "{error}"
            );
            let error = decryption(&config(&format!(r#"{{"{key}": ["k"]}}"#)))
                .err()
                .unwrap()
                .to_string();
            assert!(error.contains("is a mapping"), "{error}");
        }
        assert!(decryption(&config("{}")).unwrap().is_none());
        assert!(
            decryption(&config(r#"{"decryption_configs": {}}"#))
                .unwrap()
                .is_none()
        );
    }

    fn s(text: &str) -> PyValue {
        PyValue::Str(text.into())
    }

    fn schema(text: &str) -> PyValue {
        PyValue::parse(text).unwrap()
    }

    #[test]
    fn values_are_typed_as_tap_sftp_typed_them() {
        assert_eq!(infer(&s("7")), Some("integer"));
        assert_eq!(infer(&s(" 7 ")), Some("integer"));
        assert_eq!(infer(&s("1_000")), Some("integer"));
        assert_eq!(infer(&s("1,000")), Some("string"));
        assert_eq!(infer(&s("1e3")), Some("number"));
        assert_eq!(infer(&s("nan")), Some("number"));
        assert_eq!(infer(&s("")), None);
        assert_eq!(infer(&PyValue::Null), None);
        assert_eq!(pick_datatype(&[("integer", 3)]), "integer");
        assert_eq!(pick_datatype(&[("integer", 3), ("number", 1)]), "number");
        assert_eq!(pick_datatype(&[("integer", 3), ("string", 1)]), "string");
        assert_eq!(
            pick_datatype(&[("string", 1), ("date-time", 1)]),
            "date-time"
        );
        assert_eq!(pick_datatype(&[]), "string");
    }

    #[test]
    fn values_are_converted_as_singers_transformer_converted_them() {
        let typed = schema(r#"{"type": ["null", "integer", "string"]}"#);
        // Null is tried last: an empty value is empty text where text is allowed.
        assert_eq!(transform(&s(""), &typed), Some(s("")));
        assert_eq!(transform(&PyValue::Null, &typed), Some(PyValue::Null));
        assert_eq!(
            transform(&s("1,000"), &typed),
            Some(PyValue::Int("1000".into()))
        );
        assert_eq!(transform(&s("x"), &typed), Some(s("x")));
        let number = schema(r#"{"type": ["null", "number", "string"]}"#);
        assert_eq!(transform(&s("1,5"), &number), Some(PyValue::Float(15.0)));
        assert_eq!(transform(&s("nan"), &number).unwrap().simplejson(), "null");
        let date = schema(
            r#"{"anyOf": [{"type": ["null", "string"], "format": "date-time"}, {"type": ["null", "string"]}]}"#,
        );
        assert_eq!(
            transform(&s("2024-02-29T23:59:59+02:00"), &date),
            Some(s("2024-02-29T21:59:59.000000Z"))
        );
        assert_eq!(
            transform(&s("03/04/2024"), &date),
            Some(s("2024-03-04T00:00:00.000000Z"))
        );
        assert_eq!(transform(&s(""), &date), Some(PyValue::Null));
        assert_eq!(transform(&s("not a date"), &date), Some(s("not a date")));
        let only_integer = schema(r#"{"type": ["integer"]}"#);
        assert_eq!(transform(&s("x"), &only_integer), None);
        let flags = schema(r#"{"type": ["boolean"]}"#);
        assert_eq!(transform(&s("False"), &flags), Some(PyValue::Bool(false)));
        assert_eq!(transform(&s("no"), &flags), Some(PyValue::Bool(true)));
        let extra = schema(r#"{"type": ["array"], "items": {"type": "string"}}"#);
        assert_eq!(
            transform(&PyValue::List(vec![s("a")]), &extra),
            Some(PyValue::List(vec![s("a")]))
        );
    }

    #[test]
    fn files_are_named_and_timed_as_the_python_source_did() {
        let file = RemoteFile {
            path: "./a.csv".into(),
            modified: 1_704_067_200,
        };
        assert_eq!(file.isoformat(), "2024-01-01T00:00:00+00:00");
        assert_eq!(utc_seconds("2024-01-01T12:00:00Z"), Some(1_704_110_400.0));
        assert_eq!(utc_seconds("2024-01-01"), Some(1_704_067_200.0));
        let skipped = |text: &[u8], n| {
            let mut reader = text;
            skip_lines(&mut reader, n).unwrap();
            reader.to_vec()
        };
        assert_eq!(skipped(b"a\nb\nc\n", 2), b"c\n");
        assert_eq!(skipped(b"a\n", 5), b"");
    }

    #[test]
    fn bookmarks_keep_the_rest_of_the_state() {
        let mut state = PyValue::parse(
            r#"{"bookmarks": {"other": {"modified_since": "x"}}, "currently_syncing": null}"#,
        )
        .unwrap();
        set_bookmark(&mut state, "t", s("2024-01-01T00:00:00+00:00"));
        assert_eq!(
            state.dumps(),
            r#"{"bookmarks": {"other": {"modified_since": "x"}, "t": {"modified_since": "2024-01-01T00:00:00+00:00"}}, "currently_syncing": null}"#
        );
    }
}
