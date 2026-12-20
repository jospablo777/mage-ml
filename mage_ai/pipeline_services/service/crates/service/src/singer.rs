//! `mage-service singer <role> <name>`: the Rust Singer programs (ADR-0050), drop-in for
//! MageML's Python ones. They take the Python programs' flags (`--config_json`,
//! `--input_file_path`, `--state`, ...), read and write the same lines and files, and log
//! the same JSON lines (`{"caller", "level", "message", "tags", "timestamp", "uuid",
//! "type": "LOG"}`) on standard output with `--log_to_stdout`, standard error without.

use std::fmt::Write as _;
use std::io::{BufRead, BufReader, Write};
use std::path::PathBuf;
use std::process::ExitCode;

use clap::{Args, ValueEnum};
use mage_singer::destination::{Destination, Options, Output};
use mage_singer::{PyValue, SingerError};

#[derive(Clone, Copy, ValueEnum, PartialEq, Debug)]
pub(crate) enum Role {
    Source,
    Destination,
}

/// The connectors the engine has, by role: the names MageML's integrations use.
pub(crate) const DESTINATIONS: &[&str] = &[
    #[cfg(feature = "object-store")]
    "amazon_s3",
    "amplitude",
    #[cfg(feature = "clickhouse")]
    "clickhouse",
    #[cfg(feature = "delta")]
    "delta_lake_azure",
    #[cfg(feature = "delta")]
    "delta_lake_s3",
    #[cfg(feature = "search")]
    "elasticsearch",
    #[cfg(feature = "object-store")]
    "google_cloud_storage",
    #[cfg(feature = "kafka")]
    "kafka",
    #[cfg(feature = "mongodb")]
    "mongodb",
    #[cfg(feature = "mssql")]
    "mssql",
    #[cfg(feature = "mysql")]
    "mysql",
    #[cfg(feature = "search")]
    "opensearch",
    "postgresql",
    #[cfg(feature = "trino")]
    "trino",
];
pub(crate) const SOURCES: &[&str] = &[
    #[cfg(feature = "object-store")]
    "amazon_s3",
    "api",
    #[cfg(feature = "object-store")]
    "azure_blob_storage",
    #[cfg(feature = "clickhouse")]
    "clickhouse",
    #[cfg(feature = "dynamodb")]
    "dynamodb",
    #[cfg(feature = "object-store")]
    "google_cloud_storage",
    #[cfg(feature = "mongodb")]
    "mongodb",
    #[cfg(feature = "mssql")]
    "mssql",
    #[cfg(feature = "mysql")]
    "mysql",
    "postgresql",
    #[cfg(feature = "sftp")]
    "sftp",
];

#[derive(Args, Debug)]
pub(crate) struct SingerArgs {
    /// source or destination.
    #[arg(value_enum)]
    pub(crate) role: Role,
    /// The connector, as MageML names it (postgresql); `list` prints the ones the engine has.
    pub(crate) name: String,
    /// A JSON file with the connector's settings.
    #[arg(long = "config")]
    config_path: Option<PathBuf>,
    /// The connector's settings as JSON.
    #[arg(long = "config_json")]
    config_json: Option<String>,
    /// A YAML file whose `config` holds the settings (MageML's integration pipelines).
    #[arg(long = "settings")]
    settings: Option<PathBuf>,
    /// The streams as a JSON catalog.
    #[arg(long = "catalog_json")]
    catalog_json: Option<String>,
    /// A JSON file with the catalog.
    #[arg(long = "catalog")]
    catalog_path: Option<PathBuf>,
    /// Destination: the Singer lines to write; standard input without it.
    #[arg(long = "input_file_path")]
    input_file_path: Option<PathBuf>,
    /// Destination: where the state goes after each batch; standard output without it.
    #[arg(long = "state")]
    state: Option<PathBuf>,
    /// Logs on standard output (any value, as the Python programs take it).
    #[arg(long = "log_to_stdout")]
    log_to_stdout: Option<String>,
    #[arg(long)]
    debug: bool,
    /// Check the connection and exit.
    #[arg(long = "test_connection")]
    test_connection: bool,
    /// Destination: empty the table before a `FULL_TABLE` sync, and exit.
    #[arg(long = "truncate_table")]
    truncate_table: bool,
    /// Print the connector's config templates: refused, MageML reads them from the
    /// connector's templates folder.
    #[arg(long = "show_templates")]
    show_templates: bool,
    /// Source: the state (bookmarks) as JSON.
    #[arg(long = "state_json")]
    state_json: Option<String>,
    /// Source: the batch (`_offset`, `_limit`) and column filters as JSON.
    #[arg(long = "query_json")]
    query_json: Option<String>,
    /// Source: the streams to sync, as a JSON list.
    #[arg(long = "selected_streams_json")]
    selected_streams_json: Option<String>,
    /// Source: write the SCHEMA, RECORD and STATE lines into this file instead of standard
    /// output, where only the logs go.
    #[arg(long = "output_file_path")]
    output_file_path: Option<PathBuf>,
    /// Source modes besides a sync.
    #[arg(long)]
    discover: bool,
    #[arg(long = "discover_streams")]
    discover_streams: bool,
    #[arg(long = "count_records")]
    count_records: bool,
    #[arg(long = "load_sample_data")]
    load_sample_data: bool,
}

/// The log lines' writer: JSON lines as MageML's Python Logger writes them.
struct Lines {
    caller: String,
    to_stdout: bool,
    state_path: Option<PathBuf>,
    counter: u64,
}

impl Lines {
    fn uuid(&mut self) -> String {
        // Unique per line; MageML only tells lines apart by it.
        self.counter += 1;
        let now = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap_or_default();
        #[allow(
            clippy::cast_possible_truncation,
            reason = "the low 64 bits of the time seed the generator"
        )]
        let mut x = (now.as_nanos() as u64) ^ (u64::from(std::process::id()) << 32) ^ self.counter;
        let mut out = String::with_capacity(32);
        for _ in 0..2 {
            x ^= x << 13;
            x ^= x >> 7;
            x ^= x << 17;
            let _ = write!(out, "{x:016x}");
        }
        out
    }

    fn write_line(&self, line: &str) {
        if self.to_stdout {
            let mut out = std::io::stdout().lock();
            let _ = writeln!(out, "{line}");
            let _ = out.flush();
        } else {
            eprintln!("{line}");
        }
    }
}

impl Output for Lines {
    fn log(&mut self, level: &str, message: &str, tags: PyValue) {
        let timestamp = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap_or_default()
            .as_secs();
        let line = PyValue::Dict(vec![
            ("caller".into(), PyValue::Str(self.caller.clone())),
            ("level".into(), PyValue::Str(level.into())),
            ("message".into(), PyValue::Str(message.into())),
            ("tags".into(), tags),
            ("timestamp".into(), PyValue::Int(timestamp.to_string())),
            ("uuid".into(), PyValue::Str(self.uuid())),
            ("type".into(), PyValue::Str("LOG".into())),
        ]);
        self.write_line(&line.dumps());
    }

    fn state(&mut self, state: &PyValue) -> Result<(), SingerError> {
        let text = format!("{}\n", state.dumps());
        if let Some(path) = &self.state_path {
            // Written whole and synced before the rename: a reader, or a restart after a
            // power loss, finds the old state or the new one, never an empty file.
            let temporary = path.with_extension("singer.tmp");
            std::fs::File::create(&temporary)
                .and_then(|mut file| {
                    file.write_all(text.as_bytes())?;
                    file.sync_all()
                })
                .and_then(|()| std::fs::rename(&temporary, path))
                .map_err(|e| {
                    SingerError::Invalid(format!("writing the state {}: {e}", path.display()))
                })
        } else {
            let mut out = std::io::stdout().lock();
            out.write_all(text.as_bytes())
                .and_then(|()| out.flush())
                .map_err(|e| SingerError::Invalid(format!("writing the state: {e}")))
        }
    }
}

fn read_json_file(path: &PathBuf, what: &str) -> Result<PyValue, SingerError> {
    let text = std::fs::read_to_string(path)
        .map_err(|e| SingerError::Invalid(format!("reading the {what} {}: {e}", path.display())))?;
    PyValue::parse(&text).map_err(|e| {
        SingerError::Invalid(format!("the {what} {} is not JSON: {e}", path.display()))
    })
}

/// A YAML value as `PyYAML`'s `safe_load` reads the settings: YAML 1.1's yes/no/on/off are
/// booleans there.
fn from_yaml(value: &yaml_rust2::Yaml) -> PyValue {
    use yaml_rust2::Yaml;
    match value {
        Yaml::Null | Yaml::BadValue | Yaml::Alias(_) => PyValue::Null,
        Yaml::Boolean(b) => PyValue::Bool(*b),
        Yaml::Integer(i) => PyValue::Int(i.to_string()),
        Yaml::Real(text) => text
            .parse::<f64>()
            .map_or_else(|_| PyValue::Str(text.clone()), PyValue::Float),
        Yaml::String(s) => match s.as_str() {
            "yes" | "Yes" | "YES" | "on" | "On" | "ON" => PyValue::Bool(true),
            "no" | "No" | "NO" | "off" | "Off" | "OFF" => PyValue::Bool(false),
            _ => PyValue::Str(s.clone()),
        },
        Yaml::Array(items) => PyValue::List(items.iter().map(from_yaml).collect()),
        Yaml::Hash(pairs) => PyValue::Dict(
            pairs
                .iter()
                .map(|(k, v)| {
                    let key = match k {
                        Yaml::String(s) => s.clone(),
                        other => from_yaml(other).py_str().unwrap_or_default(),
                    };
                    (key, from_yaml(v))
                })
                .collect(),
        ),
    }
}

impl SingerArgs {
    /// The settings file (YAML, or JSON by its extension), read as the Python programs read
    /// it.
    fn settings_file(&self) -> Result<Option<PyValue>, SingerError> {
        let Some(path) = &self.settings else {
            return Ok(None);
        };
        let text = std::fs::read_to_string(path).map_err(|e| {
            SingerError::Invalid(format!("reading the settings {}: {e}", path.display()))
        })?;
        if path.extension().is_some_and(|e| e == "json") {
            return PyValue::parse(&text).map(Some).map_err(|e| {
                SingerError::Invalid(format!("the settings {} are not JSON: {e}", path.display()))
            });
        }
        let documents = yaml_rust2::YamlLoader::load_from_str(&text).map_err(|e| {
            SingerError::Invalid(format!("the settings {} are not YAML: {e}", path.display()))
        })?;
        Ok(documents.first().map(from_yaml))
    }

    /// The config as the Python programs find it. A destination: `--config_json`, else
    /// `--config`, else the settings' `config`. A source (`sources/utils.py` `parse_args`):
    /// the settings' `config` (without `--config`), then `--config`, then `--config_json`
    /// merged over it.
    fn config(&self) -> Result<PyValue, SingerError> {
        let settings = self.settings_file()?;
        let from_settings = settings
            .as_ref()
            .and_then(|s| s.get("config"))
            .filter(|c| c.truthy())
            .cloned();
        let json = self
            .config_json
            .as_ref()
            .map(|text| {
                PyValue::parse(text)
                    .map_err(|e| SingerError::Invalid(format!("--config_json is not JSON: {e}")))
            })
            .transpose()?;
        let file = self
            .config_path
            .as_ref()
            .map(|path| read_json_file(path, "config"))
            .transpose()?;
        let config = if self.role == Role::Source {
            let mut merged = PyValue::Dict(Vec::new());
            let parts = [from_settings.filter(|_| file.is_none()), file, json];
            for part in parts.into_iter().flatten() {
                for (key, value) in part.as_dict().unwrap_or_default() {
                    merged.set(key, value.clone());
                }
            }
            merged
        } else {
            json.or(file).or(from_settings).ok_or_else(|| {
                SingerError::Invalid("Config and config file path is missing.".into())
            })?
        };
        if self.name == "postgresql" {
            return mage_connector_postgres::singer::tap_postgres_config(config);
        }
        Ok(config)
    }

    /// The catalog: `--catalog_json`, else `--catalog`, else (a source) the settings'
    /// `data_integration.catalog` or `catalog`.
    fn catalog(&self) -> Result<Option<PyValue>, SingerError> {
        if let Some(text) = &self.catalog_json {
            return PyValue::parse(text)
                .map(Some)
                .map_err(|e| SingerError::Invalid(format!("--catalog_json is not JSON: {e}")));
        }
        if let Some(path) = &self.catalog_path {
            return read_json_file(path, "catalog").map(Some);
        }
        if self.role == Role::Source
            && let Some(settings) = self.settings_file()?
        {
            let nested = settings
                .get("data_integration")
                .and_then(|d| d.get("catalog"))
                .filter(|c| c.truthy());
            return Ok(nested
                .or_else(|| settings.get("catalog").filter(|c| c.truthy()))
                .cloned());
        }
        Ok(None)
    }
}

/// Runs the program; blocks, so call it off the runtime's worker threads.
pub(crate) fn run(args: &SingerArgs, handle: tokio::runtime::Handle) -> ExitCode {
    if args.name == "list" {
        let names = match args.role {
            Role::Source => SOURCES,
            Role::Destination => DESTINATIONS,
        };
        println!("{}", names.join("\n"));
        return ExitCode::SUCCESS;
    }
    let caller = match (args.role, args.name.as_str()) {
        (Role::Destination | Role::Source, "postgresql") => "PostgreSQL",
        (Role::Destination, "amplitude") => "Amplitude",
        (Role::Destination, "trino") if DESTINATIONS.contains(&"trino") => "Trino",
        (Role::Source, "api") => "Api",
        (Role::Source, "mysql") if SOURCES.contains(&"mysql") => "MySQL",
        (Role::Source, "mongodb") if SOURCES.contains(&"mongodb") => "MongoDB",
        (Role::Destination, "mysql") if DESTINATIONS.contains(&"mysql") => "MySQL",
        (Role::Destination, "kafka") if DESTINATIONS.contains(&"kafka") => "Kafka",
        (Role::Destination, "clickhouse") if DESTINATIONS.contains(&"clickhouse") => "Clickhouse",
        (Role::Source, "clickhouse") if SOURCES.contains(&"clickhouse") => "Clickhouse",
        (Role::Destination, "mongodb") if DESTINATIONS.contains(&"mongodb") => "MongoDb",
        (Role::Destination, "elasticsearch") if DESTINATIONS.contains(&"elasticsearch") => {
            "Elasticsearch"
        }
        (Role::Destination, "opensearch") if DESTINATIONS.contains(&"opensearch") => "Opensearch",
        (_, "amazon_s3") if DESTINATIONS.contains(&"amazon_s3") => "AmazonS3",
        (_, "google_cloud_storage") if DESTINATIONS.contains(&"google_cloud_storage") => {
            "GoogleCloudStorage"
        }
        (Role::Source, "azure_blob_storage") if SOURCES.contains(&"azure_blob_storage") => {
            "AzureBlobStorage"
        }
        (Role::Source, "sftp") if SOURCES.contains(&"sftp") => "SFTP",
        (Role::Source, "dynamodb") if SOURCES.contains(&"dynamodb") => "DynamoDb",
        (_, "mssql") if SOURCES.contains(&"mssql") => "MSSQL",
        (Role::Destination, "delta_lake_s3") if DESTINATIONS.contains(&"delta_lake_s3") => {
            "DeltaLakeS3"
        }
        (Role::Destination, "delta_lake_azure") if DESTINATIONS.contains(&"delta_lake_azure") => {
            "DeltaLakeAzure"
        }
        (role, name) => {
            eprintln!(
                "The engine has no Singer {} named {name}; it has: {}.",
                match role {
                    Role::Source => "source",
                    Role::Destination => "destination",
                },
                match role {
                    Role::Source if SOURCES.is_empty() => "none yet".to_string(),
                    Role::Source => SOURCES.join(", "),
                    Role::Destination => DESTINATIONS.join(", "),
                }
            );
            return ExitCode::from(2);
        }
    };
    let mut lines = Lines {
        caller: caller.to_string(),
        to_stdout: args.log_to_stdout.is_some(),
        // A source reads its --state; only a destination writes one.
        state_path: (args.role == Role::Destination)
            .then(|| args.state.clone())
            .flatten(),
        counter: 0,
    };
    let empty = PyValue::Dict(Vec::new());
    lines.log("INFO", &format!("{caller} process started."), empty.clone());
    let result = match args.role {
        Role::Destination => destination(args, &mut lines, handle),
        Role::Source => source(args, &mut lines, handle),
    };
    // An SSH tunnel's unchecked host key, to be pinned.
    #[cfg(feature = "mysql")]
    for notice in mage_connector_mysql::tunnel_notices() {
        lines.log("WARNING", &notice, empty.clone());
    }
    match result {
        Ok(()) => {
            lines.log("INFO", &format!("{caller} process completed."), empty);
            ExitCode::SUCCESS
        }
        Err(error) => {
            // As Python wrote it, without a second period after a sentence.
            let text = error.to_string();
            let end = if text.ends_with(['.', '!', '?']) {
                ""
            } else {
                "."
            };
            let message = format!("{caller} process failed with error {text}{end}");
            lines.log(
                "EXCEPTION",
                &message,
                PyValue::Dict(vec![
                    ("error".into(), PyValue::Str(error.to_string())),
                    ("errors".into(), PyValue::List(Vec::new())),
                    ("message".into(), PyValue::Str(message.clone())),
                ]),
            );
            eprintln!("{message}");
            ExitCode::FAILURE
        }
    }
}

fn parse_json(text: Option<&String>, flag: &str) -> Result<Option<PyValue>, SingerError> {
    text.as_ref()
        .map(|t| {
            PyValue::parse(t).map_err(|e| SingerError::Invalid(format!("{flag} is not JSON: {e}")))
        })
        .transpose()
}

#[cfg_attr(
    not(any(
        feature = "mongodb",
        feature = "sftp",
        feature = "dynamodb",
        feature = "object-store"
    )),
    allow(
        clippy::needless_pass_by_value,
        reason = "the sources' builds move the handle"
    )
)]
fn source(
    args: &SingerArgs,
    lines: &mut Lines,
    handle: tokio::runtime::Handle,
) -> Result<(), SingerError> {
    if args.show_templates {
        return Err(SingerError::Invalid(
            "--show_templates: the templates are the connector folder's templates/*.json.".into(),
        ));
    }
    let config = args.config()?;
    let selected: Option<Vec<String>> = parse_json(
        args.selected_streams_json.as_ref(),
        "--selected_streams_json",
    )?
    .and_then(|s| {
        s.as_list().map(|items| {
            items
                .iter()
                .filter_map(|v| v.as_str().map(str::to_string))
                .collect()
        })
    });
    let name = args.name.as_str();
    #[cfg(feature = "mongodb")]
    if name == "mongodb" {
        return mongodb_source(args, lines, &config, selected.as_deref(), handle);
    }
    #[cfg(feature = "sftp")]
    if name == "sftp" {
        return sftp_source(args, lines, &config, selected.as_deref(), handle);
    }
    #[cfg(feature = "dynamodb")]
    if name == "dynamodb" {
        return dynamodb_source(args, lines, &config, selected.as_deref(), handle);
    }
    if name == "api" {
        return api_source(args, lines, &config, selected.as_deref());
    }
    #[cfg(feature = "object-store")]
    if ["amazon_s3", "azure_blob_storage", "google_cloud_storage"].contains(&name) {
        return file_source(args, lines, &config, selected.as_deref(), handle);
    }
    if args.test_connection {
        return source_mode(name, &handle, &config, &Mode::TestConnection, lines);
    }
    if args.discover {
        let mode = if args.discover_streams {
            Mode::Streams
        } else {
            Mode::Catalog(selected.as_deref())
        };
        return source_mode(name, &handle, &config, &mode, lines);
    }
    let mut catalog = args.catalog()?.ok_or_else(|| {
        SingerError::Invalid("The source needs a catalog (--catalog or --catalog_json).".into())
    })?;
    // auto_add_new_fields: the streams that ask are discovered again and gain new columns.
    let adding = mage_singer::discovery::streams_adding_fields(&catalog);
    if !adding.is_empty() {
        let rows = discovered(name, &handle, &config, Some(&adding), lines)?;
        mage_singer::discovery::add_new_fields(
            &mut catalog,
            &mage_singer::discovery::catalog(&rows),
        );
    }
    // As parse_args: the --state file first, else --state_json.
    let state = match &args.state {
        Some(path) => Some(read_json_file(path, "state")?),
        None => parse_json(args.state_json.as_ref(), "--state_json")?,
    };
    let query =
        parse_json(args.query_json.as_ref(), "--query_json")?.unwrap_or(PyValue::Dict(Vec::new()));
    let request = Request {
        config: &config,
        catalog: &catalog,
        state: state.as_ref(),
        query: &query,
        selected_streams: selected.as_deref(),
    };
    if args.load_sample_data {
        let streams = selected.clone().unwrap_or_default();
        let mut log = |level: &str, message: &str, tags: PyValue| lines.log(level, message, tags);
        let samples = sample_source(name, &handle, &config, &catalog, &streams, &mut log)?;
        return write_samples(&catalog, samples);
    }
    if args.count_records {
        // As Python prints them: [{"count", "id", "stream"}, ...].
        let counts = count_source(name, &handle, &request)?;
        let list = PyValue::List(
            counts
                .into_iter()
                .map(|(stream, count)| {
                    PyValue::Dict(vec![
                        ("count".into(), PyValue::Int(count.to_string())),
                        ("id".into(), PyValue::Str(stream.clone())),
                        ("stream".into(), PyValue::Str(stream)),
                    ])
                })
                .collect(),
        );
        let mut stdout = std::io::stdout().lock();
        // A line of its own: log lines may follow it on standard output.
        return stdout
            .write_all(format!("{}\n", list.dumps()).as_bytes())
            .and_then(|()| stdout.flush())
            .map_err(|e| SingerError::Invalid(format!("writing the output: {e}")));
    }
    let mut log = |level: &str, message: &str, tags: PyValue| lines.log(level, message, tags);
    let counts = if let Some(path) = &args.output_file_path {
        let file = std::fs::File::create(path)
            .map_err(|e| SingerError::Invalid(format!("writing {}: {e}", path.display())))?;
        let mut out = std::io::BufWriter::with_capacity(1 << 20, file);
        let counts = sync_source(name, &handle, &request, &mut out, &mut log)?;
        out.flush()
            .map_err(|e| SingerError::Invalid(format!("writing {}: {e}", path.display())))?;
        counts
    } else {
        let stdout = std::io::stdout();
        let mut out = std::io::BufWriter::with_capacity(1 << 20, stdout.lock());
        sync_source(name, &handle, &request, &mut out, &mut log)?
    };
    for (stream, count) in counts {
        lines.log(
            "INFO",
            &format!("Sync for stream {stream} completed."),
            PyValue::Dict(vec![
                ("records".into(), PyValue::Int(count.to_string())),
                ("stream".into(), PyValue::Str(stream)),
            ]),
        );
    }
    Ok(())
}

/// The sample lines: each stream's records as the frame Python made of them
/// (`frame_from_records(rows, properties).to_json(...`)).
fn write_samples(
    catalog: &PyValue,
    samples: Vec<(String, Vec<PyValue>)>,
) -> Result<(), SingerError> {
    let mut stdout = std::io::stdout().lock();
    for (stream, records) in samples {
        let properties = catalog
            .get("streams")
            .and_then(PyValue::as_list)
            .and_then(|all| {
                all.iter()
                    .find(|s| s.get("tap_stream_id").and_then(PyValue::as_str) == Some(&stream))
            })
            .and_then(|s| s.get("schema"))
            .and_then(|s| s.get("properties"))
            .cloned();
        let rows = records.len();
        let columns = mage_singer::pandas::columns(records, properties.as_ref());
        let line = PyValue::Dict(vec![
            ("stream_id".into(), PyValue::Str(stream)),
            (
                "sample_data".into(),
                PyValue::Str(mage_singer::pandas::to_json(&columns, rows)),
            ),
            ("type".into(), PyValue::Str("SAMPLE_DATA".into())),
        ]);
        stdout
            .write_all(format!("{}\n", line.simplejson()).as_bytes())
            .map_err(|e| SingerError::Invalid(format!("writing the output: {e}")))?;
    }
    stdout
        .flush()
        .map_err(|e| SingerError::Invalid(format!("writing the output: {e}")))
}

/// `--count_records` of a source whose Python program counted nothing (base.py's
/// `count_records`): 0 for each selected stream named.
fn zero_counts(catalog: &PyValue, selected: Option<&[String]>) -> PyValue {
    let counts = catalog
        .get("streams")
        .and_then(PyValue::as_list)
        .unwrap_or_default()
        .iter()
        .filter(|s| {
            let root_selected = s
                .get("metadata")
                .and_then(PyValue::as_list)
                .is_some_and(|items| {
                    items.iter().any(|m| {
                        m.get("breadcrumb")
                            .and_then(PyValue::as_list)
                            .is_some_and(<[PyValue]>::is_empty)
                            && m.get("metadata")
                                .and_then(|m| m.get("selected"))
                                .is_some_and(PyValue::truthy)
                    })
                });
            let id = s.get("tap_stream_id").and_then(PyValue::as_str);
            (root_selected
                || s.get("schema")
                    .and_then(|x| x.get("selected"))
                    .is_some_and(PyValue::truthy))
                && selected.is_none_or(|names| names.iter().any(|n| Some(n.as_str()) == id))
        })
        .map(|s| {
            let id = s.get("tap_stream_id").cloned().unwrap_or(PyValue::Null);
            PyValue::Dict(vec![
                ("count".into(), PyValue::Int("0".into())),
                ("id".into(), id.clone()),
                ("stream".into(), id),
            ])
        })
        .collect();
    PyValue::List(counts)
}

/// The api source, every mode.
fn api_source(
    args: &SingerArgs,
    lines: &mut Lines,
    config: &PyValue,
    selected: Option<&[String]>,
) -> Result<(), SingerError> {
    use mage_connector_http::singer_api_source::ApiSource;

    let print = |text: String| -> Result<(), SingerError> {
        let mut stdout = std::io::stdout().lock();
        stdout
            .write_all(format!("{text}\n").as_bytes())
            .and_then(|()| stdout.flush())
            .map_err(|e| SingerError::Invalid(format!("writing the output: {e}")))
    };
    let source = ApiSource::new(config)?;
    if args.test_connection {
        return source.check();
    }
    if args.discover {
        let catalog = source.discover()?;
        if args.discover_streams {
            let names = catalog
                .get("streams")
                .and_then(PyValue::as_list)
                .unwrap_or_default()
                .iter()
                .map(|s| {
                    PyValue::Dict(vec![
                        (
                            "stream".into(),
                            s.get("stream").cloned().unwrap_or(PyValue::Null),
                        ),
                        (
                            "tap_stream_id".into(),
                            s.get("tap_stream_id").cloned().unwrap_or(PyValue::Null),
                        ),
                    ])
                })
                .collect();
            return print(PyValue::List(names).dumps());
        }
        return print(mage_singer::discovery::dumps_indented(&catalog));
    }
    let mut catalog = args.catalog()?.ok_or_else(|| {
        SingerError::Invalid("The source needs a catalog (--catalog or --catalog_json).".into())
    })?;
    if !mage_singer::discovery::streams_adding_fields(&catalog).is_empty() {
        mage_singer::discovery::add_new_fields(&mut catalog, &source.discover()?);
    }
    let state = match &args.state {
        Some(path) => Some(read_json_file(path, "state")?),
        None => parse_json(args.state_json.as_ref(), "--state_json")?,
    };
    if args.load_sample_data {
        let streams = selected.map(<[String]>::to_vec).unwrap_or_default();
        return write_samples(&catalog, source.sample(&streams)?);
    }
    if args.count_records {
        return print(zero_counts(&catalog, selected).dumps());
    }
    let mut log = |level: &str, message: &str, tags: PyValue| lines.log(level, message, tags);
    let counts = if let Some(path) = &args.output_file_path {
        let file = std::fs::File::create(path)
            .map_err(|e| SingerError::Invalid(format!("writing {}: {e}", path.display())))?;
        let mut out = std::io::BufWriter::with_capacity(1 << 20, file);
        let counts = source.sync(&catalog, state.as_ref(), selected, &mut out, &mut log)?;
        out.flush()
            .map_err(|e| SingerError::Invalid(format!("writing {}: {e}", path.display())))?;
        counts
    } else {
        let stdout = std::io::stdout();
        let mut out = std::io::BufWriter::with_capacity(1 << 20, stdout.lock());
        source.sync(&catalog, state.as_ref(), selected, &mut out, &mut log)?
    };
    for (stream, count) in counts {
        lines.log(
            "INFO",
            &format!("Sync for stream {stream} completed."),
            PyValue::Dict(vec![
                ("records".into(), PyValue::Int(count.to_string())),
                ("stream".into(), PyValue::Str(stream)),
            ]),
        );
    }
    Ok(())
}

/// The SFTP source, every mode.
/// The DynamoDB source, every mode.
#[cfg(feature = "dynamodb")]
fn dynamodb_source(
    args: &SingerArgs,
    lines: &mut Lines,
    config: &PyValue,
    selected: Option<&[String]>,
    handle: tokio::runtime::Handle,
) -> Result<(), SingerError> {
    use mage_connector_dynamodb::singer_source::DynamoSource;

    let print = |text: String| -> Result<(), SingerError> {
        let mut stdout = std::io::stdout().lock();
        stdout
            .write_all(format!("{text}\n").as_bytes())
            .and_then(|()| stdout.flush())
            .map_err(|e| SingerError::Invalid(format!("writing the output: {e}")))
    };
    let source = DynamoSource::connect(handle, config)?;
    if args.test_connection {
        return source.check();
    }
    let discover = |lines: &mut Lines, streams: Option<&[String]>| {
        let (catalog, skipped) = source.discover(streams)?;
        for message in skipped {
            lines.log("ERROR", &message, PyValue::Dict(Vec::new()));
        }
        Ok::<PyValue, SingerError>(catalog)
    };
    if args.discover {
        if args.discover_streams {
            return print(source.stream_names()?.dumps());
        }
        let catalog = discover(lines, selected)?;
        return print(mage_singer::discovery::dumps_indented(&catalog));
    }
    let mut catalog = args.catalog()?.ok_or_else(|| {
        SingerError::Invalid("The source needs a catalog (--catalog or --catalog_json).".into())
    })?;
    let adding = mage_singer::discovery::streams_adding_fields(&catalog);
    if !adding.is_empty() {
        let discovered = discover(lines, Some(&adding))?;
        mage_singer::discovery::add_new_fields(&mut catalog, &discovered);
    }
    let state = match &args.state {
        Some(path) => Some(read_json_file(path, "state")?),
        None => parse_json(args.state_json.as_ref(), "--state_json")?,
    };
    if args.load_sample_data {
        let streams = selected.map(<[String]>::to_vec).unwrap_or_default();
        return write_samples(&catalog, source.sample(&streams)?);
    }
    if args.count_records {
        // The Python source counted nothing: 0 for each selected stream named.
        return print(zero_counts(&catalog, selected).dumps());
    }
    let mut log = |level: &str, message: &str, tags: PyValue| lines.log(level, message, tags);
    let counts = if let Some(path) = &args.output_file_path {
        let file = std::fs::File::create(path)
            .map_err(|e| SingerError::Invalid(format!("writing {}: {e}", path.display())))?;
        let mut out = std::io::BufWriter::with_capacity(1 << 20, file);
        let counts = source.sync(&catalog, state.as_ref(), selected, &mut out, &mut log)?;
        out.flush()
            .map_err(|e| SingerError::Invalid(format!("writing {}: {e}", path.display())))?;
        counts
    } else {
        let stdout = std::io::stdout();
        let mut out = std::io::BufWriter::with_capacity(1 << 20, stdout.lock());
        source.sync(&catalog, state.as_ref(), selected, &mut out, &mut log)?
    };
    for (stream, count) in counts {
        lines.log(
            "INFO",
            &format!("Sync for stream {stream} completed."),
            PyValue::Dict(vec![
                ("records".into(), PyValue::Int(count.to_string())),
                ("stream".into(), PyValue::Str(stream)),
            ]),
        );
    }
    Ok(())
}

#[cfg(feature = "sftp")]
fn sftp_source(
    args: &SingerArgs,
    lines: &mut Lines,
    config: &PyValue,
    selected: Option<&[String]>,
    handle: tokio::runtime::Handle,
) -> Result<(), SingerError> {
    use mage_connector_sftp::singer_source::SftpSource;

    let print = |text: String| -> Result<(), SingerError> {
        let mut stdout = std::io::stdout().lock();
        stdout
            .write_all(format!("{text}\n").as_bytes())
            .and_then(|()| stdout.flush())
            .map_err(|e| SingerError::Invalid(format!("writing the output: {e}")))
    };
    let source = SftpSource::connect(handle, config)?;
    if args.test_connection {
        return Ok(());
    }
    if args.discover {
        let catalog = source.discover(selected)?;
        if args.discover_streams {
            let names = catalog
                .get("streams")
                .and_then(PyValue::as_list)
                .unwrap_or_default()
                .iter()
                .map(|s| {
                    PyValue::Dict(vec![
                        (
                            "stream".into(),
                            s.get("stream").cloned().unwrap_or(PyValue::Null),
                        ),
                        (
                            "tap_stream_id".into(),
                            s.get("tap_stream_id").cloned().unwrap_or(PyValue::Null),
                        ),
                    ])
                })
                .collect();
            return print(PyValue::List(names).dumps());
        }
        return print(mage_singer::discovery::dumps_indented(&catalog));
    }
    let mut catalog = args.catalog()?.ok_or_else(|| {
        SingerError::Invalid("The source needs a catalog (--catalog or --catalog_json).".into())
    })?;
    let adding = mage_singer::discovery::streams_adding_fields(&catalog);
    if !adding.is_empty() {
        mage_singer::discovery::add_new_fields(&mut catalog, &source.discover(Some(&adding))?);
    }
    let state = match &args.state {
        Some(path) => Some(read_json_file(path, "state")?),
        None => parse_json(args.state_json.as_ref(), "--state_json")?,
    };
    if args.load_sample_data {
        let streams = selected.map(<[String]>::to_vec).unwrap_or_default();
        return write_samples(&catalog, source.sample(&catalog, &streams)?);
    }
    if args.count_records {
        return print(zero_counts(&catalog, selected).dumps());
    }
    // As process(): the streams named by --selected_streams_json only.
    if let Some(names) = selected.filter(|n| !n.is_empty()) {
        let kept: Vec<PyValue> = catalog
            .get("streams")
            .and_then(PyValue::as_list)
            .unwrap_or_default()
            .iter()
            .filter(|s| {
                s.get("tap_stream_id")
                    .and_then(PyValue::as_str)
                    .is_some_and(|id| names.iter().any(|n| n == id))
            })
            .cloned()
            .collect();
        catalog.set("streams", PyValue::List(kept));
    }
    let mut log = |level: &str, message: &str, tags: PyValue| lines.log(level, message, tags);
    let counts = if let Some(path) = &args.output_file_path {
        let file = std::fs::File::create(path)
            .map_err(|e| SingerError::Invalid(format!("writing {}: {e}", path.display())))?;
        let mut out = std::io::BufWriter::with_capacity(1 << 20, file);
        let counts = source.sync(&catalog, state.as_ref(), &mut out, &mut log)?;
        out.flush()
            .map_err(|e| SingerError::Invalid(format!("writing {}: {e}", path.display())))?;
        counts
    } else {
        let stdout = std::io::stdout();
        let mut out = std::io::BufWriter::with_capacity(1 << 20, stdout.lock());
        source.sync(&catalog, state.as_ref(), &mut out, &mut log)?
    };
    for (stream, count) in counts {
        lines.log(
            "INFO",
            &format!("Sync for stream {stream} completed."),
            PyValue::Dict(vec![
                ("records".into(), PyValue::Int(count.to_string())),
                ("stream".into(), PyValue::Str(stream)),
            ]),
        );
    }
    Ok(())
}

/// The Amazon S3, Azure Blob Storage and Google Cloud Storage sources, every mode.
#[cfg(feature = "object-store")]
fn file_source(
    args: &SingerArgs,
    lines: &mut Lines,
    config: &PyValue,
    selected: Option<&[String]>,
    handle: tokio::runtime::Handle,
) -> Result<(), SingerError> {
    use mage_connector_objectstore::singer::Program;
    use mage_connector_objectstore::singer::source::FileSource;

    let program = match args.name.as_str() {
        "amazon_s3" => Program::AmazonS3,
        "azure_blob_storage" => Program::AzureBlobStorage,
        _ => Program::GoogleCloudStorage,
    };
    let source = FileSource::connect(handle, program, config)?;
    let print = |text: String| -> Result<(), SingerError> {
        let mut stdout = std::io::stdout().lock();
        stdout
            .write_all(format!("{text}\n").as_bytes())
            .and_then(|()| stdout.flush())
            .map_err(|e| SingerError::Invalid(format!("writing the output: {e}")))
    };
    if args.test_connection {
        return source.check();
    }
    if args.discover {
        let catalog = source.discover()?;
        if args.discover_streams {
            // discover_streams: each stream's name, as {"stream", "tap_stream_id"}.
            let names = catalog
                .get("streams")
                .and_then(PyValue::as_list)
                .unwrap_or_default()
                .iter()
                .map(|s| {
                    let id = s.get("tap_stream_id").cloned().unwrap_or(PyValue::Null);
                    PyValue::Dict(vec![
                        (
                            "stream".into(),
                            s.get("stream").cloned().unwrap_or(PyValue::Null),
                        ),
                        ("tap_stream_id".into(), id),
                    ])
                })
                .collect();
            return print(PyValue::List(names).dumps());
        }
        return print(mage_singer::discovery::dumps_indented(&catalog));
    }
    let mut catalog = args.catalog()?.ok_or_else(|| {
        SingerError::Invalid("The source needs a catalog (--catalog or --catalog_json).".into())
    })?;
    if !mage_singer::discovery::streams_adding_fields(&catalog).is_empty() {
        mage_singer::discovery::add_new_fields(&mut catalog, &source.discover()?);
    }
    let state = match &args.state {
        Some(path) => Some(read_json_file(path, "state")?),
        None => parse_json(args.state_json.as_ref(), "--state_json")?,
    };
    if args.load_sample_data {
        let streams = selected.map(<[String]>::to_vec).unwrap_or_default();
        return write_samples(&catalog, source.sample(&streams)?);
    }
    if args.count_records {
        // The Python sources counted nothing: 0 for each selected stream named.
        return print(zero_counts(&catalog, selected).dumps());
    }
    let mut log = |level: &str, message: &str, tags: PyValue| lines.log(level, message, tags);
    let counts = if let Some(path) = &args.output_file_path {
        let file = std::fs::File::create(path)
            .map_err(|e| SingerError::Invalid(format!("writing {}: {e}", path.display())))?;
        let mut out = std::io::BufWriter::with_capacity(1 << 20, file);
        let counts = source.sync(&catalog, state.as_ref(), selected, &mut out, &mut log)?;
        out.flush()
            .map_err(|e| SingerError::Invalid(format!("writing {}: {e}", path.display())))?;
        counts
    } else {
        let stdout = std::io::stdout();
        let mut out = std::io::BufWriter::with_capacity(1 << 20, stdout.lock());
        source.sync(&catalog, state.as_ref(), selected, &mut out, &mut log)?
    };
    for (stream, count) in counts {
        lines.log(
            "INFO",
            &format!("Sync for stream {stream} completed."),
            PyValue::Dict(vec![
                ("records".into(), PyValue::Int(count.to_string())),
                ("stream".into(), PyValue::Str(stream)),
            ]),
        );
    }
    Ok(())
}

/// The MongoDB source, every mode (its discovery, counts and samples are its own).
#[cfg(feature = "mongodb")]
fn mongodb_source(
    args: &SingerArgs,
    lines: &mut Lines,
    config: &PyValue,
    selected: Option<&[String]>,
    handle: tokio::runtime::Handle,
) -> Result<(), SingerError> {
    use mage_connector_mongodb::singer_source::MongoSource;

    let source = MongoSource::connect(handle, config)?;
    let print = |text: String| -> Result<(), SingerError> {
        let mut stdout = std::io::stdout().lock();
        stdout
            .write_all(format!("{text}\n").as_bytes())
            .and_then(|()| stdout.flush())
            .map_err(|e| SingerError::Invalid(format!("writing the output: {e}")))
    };
    if args.test_connection {
        return source.check();
    }
    if args.discover {
        if args.discover_streams {
            return print(source.stream_names()?.dumps());
        }
        let sample_size = config
            .get("discover_sample_size")
            .and_then(PyValue::py_str)
            .and_then(|s| s.parse::<u64>().ok())
            .unwrap_or(0);
        return print(mage_singer::discovery::dumps_indented(
            &source.discover(selected, sample_size)?,
        ));
    }
    let catalog = args.catalog()?.ok_or_else(|| {
        SingerError::Invalid("The source needs a catalog (--catalog or --catalog_json).".into())
    })?;
    let state = match &args.state {
        Some(path) => Some(read_json_file(path, "state")?),
        None => parse_json(args.state_json.as_ref(), "--state_json")?,
    };
    let query = parse_json(args.query_json.as_ref(), "--query_json")?;
    let empty = PyValue::Dict(Vec::new());
    let streams: Vec<&PyValue> = catalog
        .get("streams")
        .and_then(PyValue::as_list)
        .unwrap_or_default()
        .iter()
        .collect();
    let named = |s: &PyValue| {
        let id = s
            .get("tap_stream_id")
            .and_then(PyValue::as_str)
            .unwrap_or_default();
        selected.is_none_or(|names| names.iter().any(|n| n == id))
    };
    if args.load_sample_data {
        let mut samples = Vec::new();
        for name in selected.unwrap_or_default() {
            let Some(stream) = streams
                .iter()
                .find(|s| s.get("tap_stream_id").and_then(PyValue::as_str) == Some(name))
            else {
                continue;
            };
            samples.push((name.clone(), source.sample(stream, &empty)?));
        }
        return write_samples(&catalog, samples);
    }
    if args.count_records {
        // As the Python source counted: from the query when there is one, else the state.
        let from = match &query {
            Some(q) if q.truthy() => q.clone(),
            _ => state.clone().unwrap_or_else(|| empty.clone()),
        };
        let selected_root = |s: &PyValue| {
            s.get("metadata")
                .and_then(PyValue::as_list)
                .is_some_and(|items| {
                    items.iter().any(|m| {
                        m.get("breadcrumb")
                            .and_then(PyValue::as_list)
                            .is_some_and(<[PyValue]>::is_empty)
                            && m.get("metadata").and_then(|m| m.get("selected"))
                                == Some(&PyValue::Bool(true))
                    })
                })
        };
        let mut counts = Vec::new();
        for stream in streams
            .iter()
            .copied()
            .filter(|s| selected_root(s) && named(s))
        {
            let id = stream
                .get("tap_stream_id")
                .and_then(PyValue::as_str)
                .unwrap_or_default();
            counts.push(PyValue::Dict(vec![
                (
                    "count".into(),
                    PyValue::Int(source.count(stream, &from)?.to_string()),
                ),
                ("id".into(), PyValue::Str(id.into())),
                ("stream".into(), PyValue::Str(id.into())),
            ]));
        }
        return print(PyValue::List(counts).dumps());
    }
    let mut chosen = catalog.clone();
    chosen.set(
        "streams",
        PyValue::List(
            streams
                .iter()
                .copied()
                .filter(|s| named(s))
                .cloned()
                .collect(),
        ),
    );
    let mut log = |level: &str, message: &str, tags: PyValue| lines.log(level, message, tags);
    let counts = if let Some(path) = &args.output_file_path {
        let file = std::fs::File::create(path)
            .map_err(|e| SingerError::Invalid(format!("writing {}: {e}", path.display())))?;
        let mut out = std::io::BufWriter::with_capacity(1 << 20, file);
        let counts = source.sync(&chosen, state.as_ref(), &mut out, &mut log)?;
        out.flush()
            .map_err(|e| SingerError::Invalid(format!("writing {}: {e}", path.display())))?;
        counts
    } else {
        let stdout = std::io::stdout();
        let mut out = std::io::BufWriter::with_capacity(1 << 20, stdout.lock());
        source.sync(&chosen, state.as_ref(), &mut out, &mut log)?
    };
    for (stream, count) in counts {
        lines.log(
            "INFO",
            &format!("Sync for stream {stream} completed."),
            PyValue::Dict(vec![
                ("records".into(), PyValue::Int(count.to_string())),
                ("stream".into(), PyValue::Str(stream)),
            ]),
        );
    }
    Ok(())
}

/// A source mode other than a sync.
enum Mode<'a> {
    TestConnection,
    /// `--discover`: the catalog of these streams, or of all.
    Catalog(Option<&'a [String]>),
    /// `--discover --discover_streams`: every stream's name.
    Streams,
}

type Discover = fn(
    &tokio::runtime::Handle,
    &PyValue,
    Option<&[String]>,
) -> Result<Vec<mage_singer::discovery::ColumnRow>, SingerError>;
type TestConnection = fn(&tokio::runtime::Handle, &PyValue) -> Result<(), SingerError>;

/// A source's discovery and connection test.
fn source_programs(name: &str) -> (Discover, TestConnection) {
    match name {
        #[cfg(feature = "clickhouse")]
        "clickhouse" => (
            |_, config, streams| {
                mage_connector_clickhouse::singer_source::discover_rows(config, streams)
            },
            |_, config| mage_connector_clickhouse::singer_source::test_connection(config),
        ),
        #[cfg(feature = "mysql")]
        "mysql" => (
            mage_connector_mysql::singer_source::discover_rows,
            mage_connector_mysql::singer_source::test_connection,
        ),
        #[cfg(feature = "mssql")]
        "mssql" => (
            mage_connector_mssql::singer_source::discover_rows,
            mage_connector_mssql::singer_source::test_connection,
        ),
        _ => (
            mage_connector_postgres::singer_source::discover_rows,
            mage_connector_postgres::singer_source::test_connection,
        ),
    }
}

/// Runs `work` with the source's retries: a failure that may pass (a deadlock victim, a
/// lost connection, a database failing over) is tried again after a pause, and said.
fn with_retries<T>(
    doing: &str,
    lines: &mut Lines,
    work: impl FnMut() -> Result<T, SingerError>,
) -> Result<T, SingerError> {
    let policy = mage_singer::RetryPolicy::from_env();
    policy.run(work, |error, attempt, wait| {
        lines.log(
            "WARNING",
            &format!(
                "{doing} failed and is tried again in {:.1} s (retry {attempt} of {}): {error}",
                wait.as_secs_f64(),
                policy.retries
            ),
            PyValue::Dict(Vec::new()),
        );
    })
}

/// The discovery query's rows, for the named streams or all, with the source's retries:
/// SQL Server chose it as a deadlock victim while other sessions changed tables (I-1027).
fn discovered(
    name: &str,
    handle: &tokio::runtime::Handle,
    config: &PyValue,
    streams: Option<&[String]>,
    lines: &mut Lines,
) -> Result<Vec<mage_singer::discovery::ColumnRow>, SingerError> {
    let (discover, _) = source_programs(name);
    with_retries("Discovering the tables", lines, || {
        discover(handle, config, streams)
    })
}

/// Runs `mode`, printing what the Python source prints on standard output.
fn source_mode(
    name: &str,
    handle: &tokio::runtime::Handle,
    config: &PyValue,
    mode: &Mode<'_>,
    lines: &mut Lines,
) -> Result<(), SingerError> {
    use mage_singer::discovery::{catalog, dumps_indented, stream_list};
    let text = match mode {
        // Not retried: a connection test answers at once, a host that does not answer too.
        Mode::TestConnection => return source_programs(name).1(handle, config),
        Mode::Catalog(streams) => dumps_indented(&catalog(&discovered(
            name, handle, config, *streams, lines,
        )?)),
        Mode::Streams => stream_list(&discovered(name, handle, config, None, lines)?).dumps(),
    };
    let mut stdout = std::io::stdout().lock();
    // Ended by a newline: log lines may follow it on standard output (--log_to_stdout).
    stdout
        .write_all(format!("{text}\n").as_bytes())
        .and_then(|()| stdout.flush())
        .map_err(|e| SingerError::Invalid(format!("writing the output: {e}")))
}

/// What a source sync reads.
struct Request<'a> {
    config: &'a PyValue,
    catalog: &'a PyValue,
    state: Option<&'a PyValue>,
    query: &'a PyValue,
    selected_streams: Option<&'a [String]>,
}

fn sample_source(
    name: &str,
    handle: &tokio::runtime::Handle,
    config: &PyValue,
    catalog: &PyValue,
    streams: &[String],
    log: mage_singer::source::Log<'_>,
) -> Result<Vec<(String, Vec<PyValue>)>, SingerError> {
    match name {
        #[cfg(feature = "clickhouse")]
        "clickhouse" => {
            mage_connector_clickhouse::singer_source::sample(config, catalog, streams, log)
        }
        #[cfg(feature = "mysql")]
        "mysql" => {
            mage_connector_mysql::singer_source::sample(handle, config, catalog, streams, log)
        }
        #[cfg(feature = "mssql")]
        "mssql" => {
            mage_connector_mssql::singer_source::sample(handle, config, catalog, streams, log)
        }
        _ => mage_connector_postgres::singer_source::sample(handle, config, catalog, streams, log),
    }
}

fn count_source(
    name: &str,
    handle: &tokio::runtime::Handle,
    r: &Request<'_>,
) -> Result<Vec<(String, u64)>, SingerError> {
    match name {
        #[cfg(feature = "clickhouse")]
        "clickhouse" => {
            use mage_connector_clickhouse::singer_source::{SourceRequest, count_records};
            count_records(&SourceRequest {
                config: r.config,
                catalog: r.catalog,
                state: r.state,
                query: r.query,
                selected_streams: r.selected_streams,
            })
        }
        #[cfg(feature = "mysql")]
        "mysql" => {
            use mage_connector_mysql::singer_source::{SourceRequest, count_records};
            count_records(
                handle,
                &SourceRequest {
                    config: r.config,
                    catalog: r.catalog,
                    state: r.state,
                    query: r.query,
                    selected_streams: r.selected_streams,
                },
            )
        }
        #[cfg(feature = "mssql")]
        "mssql" => {
            use mage_connector_mssql::singer_source::{SourceRequest, count_records};
            count_records(
                handle,
                &SourceRequest {
                    config: r.config,
                    catalog: r.catalog,
                    state: r.state,
                    query: r.query,
                    selected_streams: r.selected_streams,
                },
            )
        }
        _ => {
            use mage_connector_postgres::singer_source::{SourceRequest, count_records};
            count_records(
                handle,
                &SourceRequest {
                    config: r.config,
                    catalog: r.catalog,
                    state: r.state,
                    query: r.query,
                    selected_streams: r.selected_streams,
                },
            )
        }
    }
}

fn sync_source(
    name: &str,
    handle: &tokio::runtime::Handle,
    r: &Request<'_>,
    out: &mut dyn Write,
    log: mage_singer::source::Log<'_>,
) -> Result<mage_singer::source::Counts, SingerError> {
    match name {
        #[cfg(feature = "clickhouse")]
        "clickhouse" => {
            use mage_connector_clickhouse::singer_source::{SourceRequest, sync};
            let request = SourceRequest {
                config: r.config,
                catalog: r.catalog,
                state: r.state,
                query: r.query,
                selected_streams: r.selected_streams,
            };
            sync(&request, out, log)
        }
        #[cfg(feature = "mysql")]
        "mysql" => {
            use mage_connector_mysql::singer_source::{SourceRequest, sync};
            let request = SourceRequest {
                config: r.config,
                catalog: r.catalog,
                state: r.state,
                query: r.query,
                selected_streams: r.selected_streams,
            };
            sync(handle, &request, out, log)
        }
        #[cfg(feature = "mssql")]
        "mssql" => {
            use mage_connector_mssql::singer_source::{SourceRequest, sync};
            let request = SourceRequest {
                config: r.config,
                catalog: r.catalog,
                state: r.state,
                query: r.query,
                selected_streams: r.selected_streams,
            };
            sync(handle, &request, out, log)
        }
        _ => {
            use mage_connector_postgres::singer_source::{SourceRequest, sync};
            let request = SourceRequest {
                config: r.config,
                catalog: r.catalog,
                state: r.state,
                query: r.query,
                selected_streams: r.selected_streams,
            };
            sync(handle, &request, out, log)
        }
    }
}

fn destination(
    args: &SingerArgs,
    lines: &mut Lines,
    handle: tokio::runtime::Handle,
) -> Result<(), SingerError> {
    if args.show_templates {
        return Err(SingerError::Invalid(
            "--show_templates: the engine has no templates; MageML reads them from the \
             connector's templates folder in mage_integrations."
                .into(),
        ));
    }
    let config = args.config()?;
    match args.name.as_str() {
        "amplitude" => {
            use mage_connector_http::singer_destination::SingerAmplitude;
            let mut writer = SingerAmplitude::connect(handle, &config)?;
            if args.test_connection {
                lines.log("INFO", "Testing connection...", PyValue::Dict(Vec::new()));
                return writer.check();
            }
            write_destination(args, lines, &config, &mut writer, |_| {
                Ok("Amplitude has no table to truncate.".into())
            })
        }
        #[cfg(feature = "trino")]
        "trino" => {
            use mage_connector_trino::singer_destination::SingerTrino;
            let mut writer = SingerTrino::connect(&config)?;
            if args.test_connection {
                lines.log("INFO", "Testing connection...", PyValue::Dict(Vec::new()));
                return writer.check();
            }
            write_destination(args, lines, &config, &mut writer, SingerTrino::truncate)
        }
        #[cfg(feature = "mssql")]
        "mssql" => {
            use mage_connector_mssql::singer_destination::SingerMssql;
            let mut writer = SingerMssql::connect(handle.clone(), &config)?;
            if args.test_connection {
                lines.log("INFO", "Testing connection...", PyValue::Dict(Vec::new()));
                return writer.check();
            }
            write_destination(args, lines, &config, &mut writer, SingerMssql::truncate)
        }
        #[cfg(feature = "clickhouse")]
        "clickhouse" => clickhouse_destination(args, lines, &config),
        #[cfg(feature = "mongodb")]
        "mongodb" => mongodb_destination(args, lines, &config, handle),
        #[cfg(feature = "search")]
        "elasticsearch" | "opensearch" => search_destination(args, lines, &config, handle),
        #[cfg(feature = "object-store")]
        "amazon_s3" | "google_cloud_storage" => {
            use mage_connector_objectstore::singer::{Program, SingerObjects};
            let (program, caller) = if args.name == "amazon_s3" {
                (Program::AmazonS3, "AmazonS3")
            } else {
                (Program::GoogleCloudStorage, "GoogleCloudStorage")
            };
            let mut writer = SingerObjects::connect(handle, program, &config)?;
            if args.test_connection {
                lines.log("INFO", "Testing connection...", PyValue::Dict(Vec::new()));
                return writer.check();
            }
            if args.truncate_table {
                return Err(SingerError::Invalid(format!(
                    "{caller} cannot truncate its table before a FULL_TABLE sync."
                )));
            }
            write_destination(args, lines, &config, &mut writer, |_| Ok(String::new()))
        }
        #[cfg(feature = "delta")]
        "delta_lake_s3" | "delta_lake_azure" => {
            use mage_connector_delta::singer_destination::SingerDelta;
            let (mut writer, caller) = if args.name == "delta_lake_s3" {
                (SingerDelta::s3(handle, &config)?, "DeltaLakeS3")
            } else {
                (SingerDelta::azure(handle, &config)?, "DeltaLakeAzure")
            };
            if args.test_connection {
                lines.log("INFO", "Testing connection...", PyValue::Dict(Vec::new()));
                return writer.check();
            }
            if args.truncate_table {
                return Err(SingerError::Invalid(format!(
                    "{caller} cannot truncate its table before a FULL_TABLE sync."
                )));
            }
            write_destination(args, lines, &config, &mut writer, |_| Ok(String::new()))
        }
        #[cfg(feature = "kafka")]
        "kafka" => {
            use mage_connector_kafka::singer_destination::SingerKafka;
            let mut writer = SingerKafka::connect(handle, &config)?;
            if args.test_connection {
                writer.check()?;
            }
            write_destination(args, lines, &config, &mut writer, |_| {
                Ok("A Kafka topic has nothing to truncate.".into())
            })
        }
        #[cfg(feature = "mysql")]
        "mysql" => {
            use mage_connector_mysql::singer_destination::SingerMySql;
            let mut writer = SingerMySql::connect(handle, &config)?;
            write_destination(args, lines, &config, &mut writer, SingerMySql::truncate)
        }
        _ => {
            use mage_connector_postgres::singer::SingerPostgres;
            let mut writer = SingerPostgres::connect(handle, &config)?;
            write_destination(args, lines, &config, &mut writer, SingerPostgres::truncate)
        }
    }
}

/// The ClickHouse destination: singer-sdk's run (`mage_singer::sdk`), not base.py's.
#[cfg(feature = "clickhouse")]
fn clickhouse_destination(
    args: &SingerArgs,
    lines: &mut Lines,
    config: &PyValue,
) -> Result<(), SingerError> {
    use mage_connector_clickhouse::singer_destination::SingerClickHouse;
    use mage_singer::sdk::{SdkOptions, SdkRun};

    if args.show_templates {
        return Err(SingerError::Invalid(
            "--show_templates: the engine has no templates; MageML reads them from the \
             connector's templates folder in mage_integrations."
                .into(),
        ));
    }
    let mut writer = SingerClickHouse::connect(config)?;
    if args.test_connection {
        lines.log("INFO", "Testing connection...", PyValue::Dict(Vec::new()));
        return writer.check();
    }
    if args.truncate_table {
        return Err(SingerError::Invalid(
            "Clickhouse cannot truncate its table before a FULL_TABLE sync.".into(),
        ));
    }
    let table_name = config
        .get("table_name")
        .and_then(PyValue::as_str)
        .filter(|t| !t.trim().is_empty())
        .map(str::to_string);
    let options = SdkOptions {
        table_name,
        // datetime_error_treatment is not read: singer-sdk's sinks always failed on a
        // date they could not parse.
        record_metadata: config
            .get("add_record_metadata")
            .is_some_and(PyValue::truthy),
        // Python writes every 10,000 records; ClickHouse prefers fewer, larger inserts.
        max_size: 100_000,
        names: mage_singer::sdk::SdkNames::Conformed,
        // The ClickHouse sink turned singer-sdk's validation off.
        coerce: false,
        validate: false,
        versions: true,
        retry: mage_singer::RetryPolicy::from_env(),
        sleep: Box::new(std::thread::sleep),
    };
    SdkRun::new(options, &mut writer, lines).run(input(args)?)
}

/// The MongoDB destination: singer-sdk's run, with the MongoDB sink's conversions and
/// singer-sdk's validation.
#[cfg(feature = "mongodb")]
fn mongodb_destination(
    args: &SingerArgs,
    lines: &mut Lines,
    config: &PyValue,
    handle: tokio::runtime::Handle,
) -> Result<(), SingerError> {
    use mage_connector_mongodb::singer_destination::SingerMongo;
    use mage_singer::sdk::{SdkNames, SdkOptions, SdkRun};

    if let Some(reason) = mage_singer::sdk::refused_setting(config) {
        return Err(SingerError::Invalid(reason));
    }
    let mut writer = SingerMongo::connect(handle, config)?;
    if args.test_connection {
        lines.log("INFO", "Testing connection...", PyValue::Dict(Vec::new()));
        return writer.check();
    }
    if args.truncate_table {
        return Err(SingerError::Invalid(
            "MongoDb cannot truncate its table before a FULL_TABLE sync.".into(),
        ));
    }
    let options = SdkOptions {
        table_name: config
            .get("table_name")
            .and_then(PyValue::as_str)
            .filter(|t| !t.is_empty())
            .map(str::to_string),
        record_metadata: config
            .get("add_record_metadata")
            .is_some_and(PyValue::truthy),
        // The Python sink held 100,000; what a batch holds changes neither the documents nor
        // their order, and 10,000 keeps the peak below the Python program's (measured:
        // 120,000 records, 422 MB at 100,000).
        max_size: 10_000,
        names: SdkNames::AsSent,
        coerce: true,
        validate: true,
        versions: true,
        retry: mage_singer::RetryPolicy::from_env(),
        sleep: Box::new(std::thread::sleep),
    };
    SdkRun::new(options, &mut writer, lines).run(input(args)?)
}

/// The Elasticsearch and OpenSearch destinations: singer-sdk's run with its validation,
/// names as sent, a batch of the bulk helper's chunk.
#[cfg(feature = "search")]
fn search_destination(
    args: &SingerArgs,
    lines: &mut Lines,
    config: &PyValue,
    handle: tokio::runtime::Handle,
) -> Result<(), SingerError> {
    use mage_connector_search::singer_destination::{Flavor, SingerSearch};
    use mage_singer::sdk::{SdkNames, SdkOptions, SdkRun};

    let (flavor, caller) = if args.name == "opensearch" {
        (Flavor::OpenSearch, "Opensearch")
    } else {
        (Flavor::Elasticsearch, "Elasticsearch")
    };
    if let Some(reason) = mage_singer::sdk::refused_setting(config) {
        return Err(SingerError::Invalid(reason));
    }
    let mut writer = SingerSearch::connect(handle, flavor, config)?;
    if args.test_connection {
        lines.log("INFO", "Testing connection...", PyValue::Dict(Vec::new()));
        return writer.check();
    }
    if args.truncate_table {
        return Err(SingerError::Invalid(format!(
            "{caller} cannot truncate its table before a FULL_TABLE sync."
        )));
    }
    let options = SdkOptions {
        table_name: None,
        record_metadata: config
            .get("add_record_metadata")
            .is_some_and(PyValue::truthy),
        max_size: writer.chunk_size(),
        names: SdkNames::AsSent,
        coerce: false,
        validate: true,
        versions: false,
        retry: mage_singer::RetryPolicy::from_env(),
        sleep: Box::new(std::thread::sleep),
    };
    SdkRun::new(options, &mut writer, lines).run(input(args)?)
}

/// The Singer lines: the input file, else standard input (the singer-sdk destinations).
#[cfg(any(feature = "clickhouse", feature = "mongodb", feature = "search"))]
fn input(args: &SingerArgs) -> Result<Box<dyn BufRead>, SingerError> {
    Ok(match &args.input_file_path {
        Some(path) => Box::new(BufReader::with_capacity(
            1 << 20,
            std::fs::File::open(path).map_err(|e| {
                SingerError::Invalid(format!("reading the input {}: {e}", path.display()))
            })?,
        )),
        None => Box::new(BufReader::with_capacity(1 << 20, std::io::stdin())),
    })
}

/// Runs a destination's writer: a connection test, a truncation, or the input's lines.
fn write_destination<W: mage_singer::destination::Writer>(
    args: &SingerArgs,
    lines: &mut Lines,
    config: &PyValue,
    writer: &mut W,
    truncate: fn(&mut W) -> Result<String, SingerError>,
) -> Result<(), SingerError> {
    if args.test_connection {
        lines.log("INFO", "Testing connection...", PyValue::Dict(Vec::new()));
        return Ok(());
    }
    if args.truncate_table {
        let message = truncate(writer)?;
        lines.log("INFO", &message, PyValue::Dict(Vec::new()));
        return Ok(());
    }
    let catalog = args.catalog()?;
    let options = Options::from_config(config, catalog);
    let input: Box<dyn BufRead> = match &args.input_file_path {
        Some(path) => {
            let file = std::fs::File::open(path).map_err(|e| {
                SingerError::Invalid(format!("reading the input {}: {e}", path.display()))
            })?;
            let size = file.metadata().map_or(0, |m| m.len());
            lines.log(
                "INFO",
                &format!(
                    "Reading {size} bytes from input file path {}.",
                    path.display()
                ),
                PyValue::Dict(Vec::new()),
            );
            Box::new(BufReader::with_capacity(1 << 20, file))
        }
        None => Box::new(BufReader::with_capacity(1 << 20, std::io::stdin())),
    };
    Destination::new(options, writer, lines).run(input)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn settings_yaml_reads_as_pyyaml_reads_it() {
        let docs = yaml_rust2::YamlLoader::load_from_str(
            "config:\n  host: db\n  port: 5432\n  lower_case: no\n  ratio: 1.5\n  tags: [a, b]\n",
        )
        .unwrap();
        let config = from_yaml(&docs[0]).get("config").cloned().unwrap();
        assert_eq!(
            config.dumps(),
            r#"{"host": "db", "port": 5432, "lower_case": false, "ratio": 1.5, "tags": ["a", "b"]}"#
        );
    }
}
