//! `mage status`, `mage doctor` and `mage config` (CLI4): what runs now, what is wrong with
//! the setup and how to fix it, and where each setting comes from. Natively: they answer
//! when `MageML`'s Python does not start, which is when they are needed most.

use std::fmt::Write as _;
use std::io::{Read, Write};
use std::net::{TcpStream, ToSocketAddrs};
use std::path::{Path, PathBuf};
use std::process::Command;
use std::time::Duration;

use chrono::Utc;
use serde::Serialize;

use crate::args::Args;
use crate::db::{self, Connection, parse_time, text_column};
use crate::project::{self, Database, Project, ProjectError};
use crate::style;
use crate::{Outcome, fail};

// ------------------------------------------------------------------------------ config

#[derive(Debug, Serialize, Clone)]
pub struct Setting {
    pub name: String,
    pub value: Option<String>,
    pub source: String,
}

fn env(name: &str) -> Option<String> {
    std::env::var(name).ok().filter(|v| !v.is_empty())
}

/// A database URL without its password.
pub fn masked(database: &Database) -> String {
    match database {
        Database::Sqlite(path) => format!("sqlite:///{}", path.display()),
        Database::Postgres(url) => {
            let Some((scheme, rest)) = url.split_once("://") else {
                return url.clone();
            };
            match rest.rsplit_once('@') {
                Some((credentials, host)) => {
                    let user = credentials.split(':').next().unwrap_or_default();
                    format!("{scheme}://{user}:***@{host}")
                }
                None => url.clone(),
            }
        }
    }
}

pub fn settings(project: &Project) -> Vec<Setting> {
    let mut out = vec![Setting {
        name: "project".into(),
        value: Some(project.path.display().to_string()),
        source: "argument".into(),
    }];
    let variables_source = if env("MAGE_PROJECT_DATA_DIR").is_some() {
        "MAGE_PROJECT_DATA_DIR"
    } else if env("MAGE_DATA_DIR").is_some() {
        "MAGE_DATA_DIR"
    } else if std::fs::read_to_string(project.path.join("metadata.yaml")).is_ok_and(|t| {
        t.lines()
            .any(|l| l.trim_start().starts_with("variables_dir:"))
    }) {
        "metadata.yaml variables_dir"
    } else {
        "default (~/.mage_data)"
    };
    out.push(Setting {
        name: "variables_dir".into(),
        value: project::variables_dir(&project.path)
            .ok()
            .map(|p| p.display().to_string()),
        source: variables_source.into(),
    });
    let database_source = if env("MAGE_DATABASE_CONNECTION_URL").is_some() {
        "MAGE_DATABASE_CONNECTION_URL"
    } else if env("DB_USER").is_some() {
        "DB_USER, DB_PASS, DB_HOST, DB_PORT, DB_NAME"
    } else if std::env::current_dir().is_ok_and(|d| d.join("mage_ai/orchestration/db").is_dir()) {
        "MageML's source checkout (the working folder)"
    } else {
        "default (variables_dir/mage-ai.db)"
    };
    out.push(Setting {
        name: "database".into(),
        value: Some(masked(&project.database)),
        source: database_source.into(),
    });
    out.push(Setting {
        name: "logs_dir".into(),
        value: env("LOGS_DIR_PATH").or_else(|| {
            project::variables_dir(&project.path)
                .ok()
                .map(|p| p.display().to_string())
        }),
        source: if env("LOGS_DIR_PATH").is_some() {
            "LOGS_DIR_PATH".into()
        } else {
            "variables_dir".into()
        },
    });
    let python = crate::python::interpreter();
    out.push(Setting {
        name: "python".into(),
        value: Some(python.display().to_string()),
        source: if env("MAGE_CLI_PYTHON").is_some() {
            "MAGE_CLI_PYTHON, set by mage".into()
        } else {
            "beside mage-cli, else python3 on PATH".into()
        },
    });
    for name in [
        "MAGE_CLI",
        "REQUIRE_USER_AUTHENTICATION",
        "MAGE_SCHEDULER_LEASE",
        "REDIS_URL",
        "MAGE_COLUMN_ATLAS",
        "ENV",
    ] {
        if let Some(value) = env(name) {
            out.push(Setting {
                name: name.to_lowercase(),
                value: Some(if name == "REDIS_URL" {
                    "(set)".into()
                } else {
                    value
                }),
                source: name.into(),
            });
        }
    }
    out
}

pub fn config(args: &Args) -> Result<String, Outcome> {
    let given = if args.positional_count() == 0 {
        ".".to_string()
    } else {
        args.positional(0).to_string()
    };
    let project = crate::open_project(&given)?;
    let found = settings(&project);
    if args.flag("--json") {
        let map: serde_json::Map<String, serde_json::Value> = found
            .iter()
            .map(|s| {
                (
                    s.name.clone(),
                    serde_json::json!({"value": s.value, "source": s.source}),
                )
            })
            .collect();
        return Ok(serde_json::to_string_pretty(&map).expect("config serializes") + "\n");
    }
    let width = found.iter().map(|s| s.name.len()).max().unwrap_or(0);
    let mut out = String::new();
    for setting in &found {
        let _ = writeln!(
            out,
            "{}  {}  {}",
            style::bold(&format!("{:<width$}", setting.name)),
            setting.value.clone().unwrap_or_else(|| "-".into()),
            style::dim(&format!("({})", setting.source))
        );
    }
    Ok(out)
}

// ------------------------------------------------------------------------------ status

#[derive(Debug, Serialize)]
pub struct Item {
    pub name: String,
    /// ok, warning, error or off.
    pub state: String,
    pub detail: String,
}

fn dot(state: &str) -> String {
    let word = match state {
        "ok" => "completed",
        "warning" => "running",
        "error" => "failed",
        _ => "inactive",
    };
    style::status_as("●", word)
}

/// The server's API answers on the port: a GET of /api/status within a second.
fn server_answers(port: u16) -> bool {
    let Ok(mut addresses) = ("127.0.0.1", port).to_socket_addrs() else {
        return false;
    };
    let Some(address) = addresses.next() else {
        return false;
    };
    let Ok(mut stream) = TcpStream::connect_timeout(&address, Duration::from_secs(1)) else {
        return false;
    };
    let _ = stream.set_read_timeout(Some(Duration::from_secs(2)));
    let request =
        format!("GET /api/status HTTP/1.0\r\nHost: 127.0.0.1:{port}\r\nConnection: close\r\n\r\n");
    if stream.write_all(request.as_bytes()).is_err() {
        return false;
    }
    let mut head = [0u8; 64];
    let read = stream.read(&mut head).unwrap_or(0);
    let text = String::from_utf8_lossy(&head[..read]);
    text.starts_with("HTTP/") && (text.contains(" 200") || text.contains(" 401"))
}

fn project_key(project: &Project) -> String {
    let uuid = std::fs::read_to_string(project.path.join("metadata.yaml"))
        .ok()
        .and_then(|text| yaml_rust2::YamlLoader::load_from_str(&text).ok())
        .and_then(|docs| docs.first().cloned())
        .and_then(|doc| doc["project_uuid"].as_str().map(str::to_string));
    uuid.unwrap_or_else(|| project.path.display().to_string())
}

fn scheduler(connection: &mut Connection, project: &Project) -> Item {
    let updated = text_column(connection, "updated_at", true);
    let rows = connection.query(
        &format!("SELECT holder, {updated} FROM scheduler_lease WHERE project = ?"),
        &[project_key(project)],
    );
    match rows {
        Err(_) => Item {
            name: "Scheduler".into(),
            state: "off".into(),
            detail: "unknown: the database has no scheduler lease (an older schema)".into(),
        },
        Ok(rows) if rows.is_empty() => Item {
            name: "Scheduler".into(),
            state: "off".into(),
            detail: "not running: no server schedules this project (mage start runs one)".into(),
        },
        Ok(rows) => {
            let holder = rows[0].first().cloned().flatten().unwrap_or_default();
            let age = rows[0]
                .get(1)
                .cloned()
                .flatten()
                .as_deref()
                .and_then(parse_time)
                .map(|t| (Utc::now() - t).num_seconds());
            let mut parts = holder.splitn(3, ':');
            let host = parts.next().unwrap_or_default();
            let pid = parts.next().unwrap_or_default();
            match age {
                Some(age) if age <= 60 => Item {
                    name: "Scheduler".into(),
                    state: "ok".into(),
                    detail: format!("running on {host}, pid {pid}; heartbeat {age}s ago"),
                },
                Some(age) => Item {
                    name: "Scheduler".into(),
                    state: "warning".into(),
                    detail: format!(
                        "{host}, pid {pid} held it, last heartbeat {age}s ago: stopped without \
                         a clean exit? Another scheduler takes over after 30 s"
                    ),
                },
                None => Item {
                    name: "Scheduler".into(),
                    state: "warning".into(),
                    detail: format!("held by {host}, pid {pid}"),
                },
            }
        }
    }
}

fn run_counts(connection: &mut Connection, project: &Project) -> Item {
    let status = text_column(connection, "r.status", false);
    let count = text_column(connection, "COUNT(*)", false);
    let sql = format!(
        "SELECT {status}, {count} FROM pipeline_run r LEFT JOIN pipeline_schedule s ON \
         s.id = r.pipeline_schedule_id WHERE {status} IN ('RUNNING', 'INITIAL', 'running', \
         'initial') AND (s.repo_path IN (?, ?) OR s.repo_path IS NULL) GROUP BY {status}"
    );
    let forms = project.path_forms();
    let params = vec![
        forms[0].clone(),
        forms.get(1).cloned().unwrap_or_else(|| forms[0].clone()),
    ];
    let (mut running, mut waiting) = (0, 0);
    if let Ok(rows) = connection.query(&sql, &params) {
        for row in rows {
            let count: i64 = row
                .get(1)
                .cloned()
                .flatten()
                .and_then(|v| v.parse().ok())
                .unwrap_or(0);
            match row
                .first()
                .cloned()
                .flatten()
                .unwrap_or_default()
                .to_lowercase()
                .as_str()
            {
                "running" => running += count,
                _ => waiting += count,
            }
        }
    }
    Item {
        name: "Runs".into(),
        state: if running + waiting > 0 { "ok" } else { "off" }.into(),
        detail: format!(
            "{running} running, {waiting} waiting to start{}",
            if running > 0 {
                " (mage runs list --status running)"
            } else {
                ""
            }
        ),
    }
}

fn engine_item() -> Item {
    let python = crate::python::interpreter();
    let beside = python
        .parent()
        .map(|p| p.join("mage-service"))
        .filter(|p| p.is_file());
    match beside {
        Some(path) => Item {
            name: "Engine".into(),
            state: "ok".into(),
            detail: format!("mage-service at {}", path.display()),
        },
        None => Item {
            name: "Engine".into(),
            state: "off".into(),
            detail: "not installed (streams and services in Rust: uv pip install \
                     \"mage-ml[services]\")"
                .into(),
        },
    }
}

fn database_item(project: &Project, connection: Result<&mut Connection, String>) -> Item {
    match connection {
        Ok(_) => {
            let size = match &project.database {
                Database::Sqlite(path) => std::fs::metadata(path)
                    .map(|m| format!(" ({})", human_bytes(m.len())))
                    .unwrap_or_default(),
                Database::Postgres(_) => String::new(),
            };
            Item {
                name: "Database".into(),
                state: "ok".into(),
                detail: format!("{}{size}", masked(&project.database)),
            }
        }
        Err(error) => Item {
            name: "Database".into(),
            state: "error".into(),
            detail: error,
        },
    }
}

pub fn human_bytes(bytes: u64) -> String {
    let units = ["B", "KB", "MB", "GB", "TB"];
    let mut value = bytes as f64;
    let mut unit = 0;
    while value >= 1024.0 && unit < units.len() - 1 {
        value /= 1024.0;
        unit += 1;
    }
    if unit == 0 {
        format!("{bytes} B")
    } else {
        format!("{value:.1} {}", units[unit])
    }
}

fn panel(title: &str, path: &Path, items: &[Item]) -> String {
    let width = items.iter().map(|i| i.name.len()).max().unwrap_or(0);
    let mut out = format!(
        "{}  {}\n",
        style::bold(title),
        style::dim(&path.display().to_string())
    );
    for item in items {
        let _ = writeln!(
            out,
            "  {} {}  {}",
            if style::color() {
                dot(&item.state)
            } else {
                format!("{:<9}", format!("[{}]", item.state))
            },
            style::bold(&format!("{:<width$}", item.name)),
            item.detail
        );
    }
    out
}

pub fn status(args: &Args) -> Result<String, Outcome> {
    let given = if args.positional_count() == 0 {
        "."
    } else {
        args.positional(0)
    };
    let port: u16 = match args.value("--port") {
        None => 6789,
        Some(text) => text
            .parse()
            .map_err(|_| fail(2, &format!("--port is a port number, not {text}.")))?,
    };
    let project = crate::open_project(given)?;
    let mut items = Vec::new();
    items.push(if server_answers(port) {
        Item {
            name: "Server".into(),
            state: "ok".into(),
            detail: format!("answering on http://127.0.0.1:{port}"),
        }
    } else {
        Item {
            name: "Server".into(),
            state: "off".into(),
            detail: format!(
                "nothing answers on port {port} (mage start {given}; --port for another)"
            ),
        }
    });
    match db::connect(&project.database) {
        Ok(mut connection) => {
            items.push(scheduler(&mut connection, &project));
            items.push(run_counts(&mut connection, &project));
            items.push(database_item(&project, Ok(&mut connection)));
        }
        Err(error) => items.push(database_item(&project, Err(error.0))),
    }
    items.push(engine_item());
    if args.flag("--json") {
        return Ok(serde_json::to_string_pretty(&items).expect("status serializes") + "\n");
    }
    Ok(panel(
        &format!(
            "{} status",
            project
                .path
                .file_name()
                .unwrap_or_default()
                .to_string_lossy()
        ),
        &project.path,
        &items,
    ))
}

// ------------------------------------------------------------------------------ doctor

#[derive(Debug, Serialize)]
pub struct Check {
    pub name: String,
    /// ok, warning or error.
    pub state: String,
    pub detail: String,
    /// What to do, when it is not ok.
    pub fix: Option<String>,
}

fn check(name: &str, state: &str, detail: String, fix: Option<String>) -> Check {
    Check {
        name: name.into(),
        state: state.into(),
        detail,
        fix,
    }
}

fn on_path(program: &str) -> Option<PathBuf> {
    let paths = std::env::var_os("PATH")?;
    std::env::split_paths(&paths)
        .map(|dir| dir.join(program))
        .find(|candidate| candidate.is_file())
}

/// Free bytes on the filesystem that holds `path` (or its nearest existing parent).
fn free_bytes(path: &Path) -> Option<u64> {
    let mut existing = path.to_path_buf();
    while !existing.exists() {
        existing = existing.parent()?.to_path_buf();
    }
    let output = Command::new("df").arg("-Pk").arg(&existing).output().ok()?;
    let text = String::from_utf8_lossy(&output.stdout);
    let line = text.lines().nth(1)?;
    let available: u64 = line.split_whitespace().nth(3)?.parse().ok()?;
    Some(available * 1024)
}

fn python_checks(checks: &mut Vec<Check>) {
    let python = crate::python::interpreter();
    let probe = "import sys, importlib.metadata as m\n\
                 def v(n):\n    try:\n        return m.version(n)\n    except Exception:\n        return ''\n\
                 print(sys.version.split()[0]); print(v('mage-ml')); print(v('mageml-cli'))\n\
                 import mage_ai\n";
    match Command::new(&python).arg("-c").arg(probe).output() {
        Err(error) => checks.push(check(
            "Python",
            "error",
            format!("{} does not start: {error}", python.display()),
            Some("Set MAGE_CLI_PYTHON to the interpreter MageML is installed in.".into()),
        )),
        Ok(output) => {
            let text = String::from_utf8_lossy(&output.stdout).to_string();
            let mut lines = text.lines();
            let version = lines.next().unwrap_or_default().to_string();
            let mage = lines.next().unwrap_or_default().to_string();
            let cli = lines.next().unwrap_or_default().to_string();
            let supported = version
                .split('.')
                .take(2)
                .map(|p| p.parse::<u32>().unwrap_or(0))
                .collect::<Vec<_>>()
                >= vec![3, 12];
            checks.push(check(
                "Python",
                if supported { "ok" } else { "error" },
                format!("{} {version}", python.display()),
                (!supported)
                    .then(|| "MageML needs Python 3.12 or later: uv python install 3.12.".into()),
            ));
            if output.status.success() {
                checks.push(check(
                    "MageML",
                    "ok",
                    format!("mage-ml {mage} imports"),
                    None,
                ));
            } else {
                let error = String::from_utf8_lossy(&output.stderr)
                    .lines()
                    .last()
                    .unwrap_or_default()
                    .to_string();
                checks.push(check(
                    "MageML",
                    "error",
                    format!("import mage_ai fails: {error}"),
                    Some("Install it in this interpreter: uv pip install mage-ml.".into()),
                ));
            }
            let own = env!("CARGO_PKG_VERSION");
            if !cli.is_empty() && cli != own {
                checks.push(check(
                    "CLI",
                    "warning",
                    format!("this mage-cli is {own}, the environment has mageml-cli {cli}"),
                    Some("Run the mage command of the environment, or reinstall mage-ml.".into()),
                ));
            } else {
                checks.push(check("CLI", "ok", format!("mage-cli {own}"), None));
            }
        }
    }
}

pub fn doctor(args: &Args) -> Result<String, Outcome> {
    let given = if args.positional_count() == 0 {
        "."
    } else {
        args.positional(0)
    };
    let mut checks = Vec::new();
    if let Some(project) = open_checked(given, &mut checks) {
        metadata_check(&project, given, &mut checks);
        stale_folders_check(&project, given, args.flag("--fix"), &mut checks);
        database_check(&project, given, &mut checks);
        moved_rows_check(&project, given, &mut checks);
        disk_check(&project, &mut checks);
    }
    python_checks(&mut checks);
    tool_checks(&mut checks);
    let failed = checks.iter().any(|c| c.state == "error");
    let out = if args.flag("--json") {
        serde_json::to_string_pretty(&checks).expect("checks serialize") + "\n"
    } else {
        doctor_text(&checks)
    };
    crate::print(&out);
    Err(Outcome::Exit(i32::from(failed)))
}

/// The project of `given`, or an error or warning check when the CLI cannot read it.
fn open_checked(given: &str, checks: &mut Vec<Check>) -> Option<Project> {
    match Project::open(given) {
        Ok(project) => Some(project),
        Err(ProjectError::NotFound(path)) => {
            checks.push(check(
                "Project",
                "error",
                format!("no folder {}", path.display()),
                Some(format!("Create one: mage init {given}")),
            ));
            None
        }
        Err(ProjectError::NeedsPython(why) | ProjectError::Unsupported(why)) => {
            checks.push(check(
                "Project",
                "warning",
                format!("the CLI checks less here: {why}"),
                Some("mage config shows the settings Python resolves.".into()),
            ));
            None
        }
    }
}

/// metadata.yaml is there and is YAML, and the folder is writable.
fn metadata_check(project: &Project, given: &str, checks: &mut Vec<Check>) {
    let metadata = project.path.join("metadata.yaml");
    match std::fs::read_to_string(&metadata) {
        Err(_) => checks.push(check(
            "Project",
            "error",
            format!("{} has no metadata.yaml", project.path.display()),
            Some(format!(
                "Is it a MageML project? mage init {given} makes one."
            )),
        )),
        Ok(text) => {
            if let Err(error) = yaml_rust2::YamlLoader::load_from_str(&text) {
                checks.push(check(
                    "Project",
                    "error",
                    format!("metadata.yaml is not YAML: {error}"),
                    Some("Fix the line it names.".into()),
                ));
            } else {
                let writable = tempfile_in(&project.path);
                checks.push(check(
                    "Project",
                    if writable { "ok" } else { "error" },
                    project.path.display().to_string(),
                    (!writable).then(|| "The project folder is not writable by this user.".into()),
                ));
            }
        }
    }
}

/// `variables_dir: <path>` lines a pipeline's metadata.yaml keeps from mage-ai: `MageML`
/// reads the project's, and drops the line the next time the pipeline is saved. The path is
/// often of another machine, and read as if it were in use (F-04).
fn stale_folders_check(project: &Project, given: &str, fix: bool, checks: &mut Vec<Check>) {
    let mut stale = Vec::new();
    for uuid in crate::pipelines::uuids(&project.path) {
        let path = project
            .path
            .join("pipelines")
            .join(&uuid)
            .join("metadata.yaml");
        let Ok(text) = std::fs::read_to_string(&path) else {
            continue;
        };
        let Some(kept) = without_variables_dir(&text) else {
            continue;
        };
        if fix && std::fs::write(&path, kept).is_ok() {
            checks.push(check(
                "Pipeline",
                "ok",
                format!("removed the unused variables_dir of {uuid}"),
                None,
            ));
        } else {
            stale.push(uuid);
        }
    }
    if !stale.is_empty() {
        checks.push(check(
            "Pipeline",
            "warning",
            format!(
                "{} set variables_dir, which MageML ignores there (it uses the project's)",
                stale.join(", ")
            ),
            Some(format!("Remove the line: mage doctor {given} --fix")),
        ));
    }
}

/// The text without its top-level `variables_dir`; None when it has none. Only a value on
/// the key's own line is removed: anything else is left to a person.
fn without_variables_dir(text: &str) -> Option<String> {
    let stale = |line: &str| {
        line.strip_prefix("variables_dir:").is_some_and(|value| {
            let value = value.trim();
            !value.starts_with(['|', '>', '&', '{', '['])
        })
    };
    text.lines().any(stale).then(|| {
        text.split_inclusive('\n')
            .filter(|line| !stale(line))
            .collect()
    })
}

/// The database opens and its tables are there (`mage start` makes them).
fn database_check(project: &Project, given: &str, checks: &mut Vec<Check>) {
    match db::connect(&project.database) {
        Ok(mut connection) => match connection.has_table("pipeline_schedule") {
            Ok(true) => checks.push(check("Database", "ok", masked(&project.database), None)),
            Ok(false) => checks.push(check(
                "Database",
                "error",
                format!("{} has no MageML tables", masked(&project.database)),
                Some(format!("mage start {given} creates them.")),
            )),
            Err(error) => checks.push(check(
                "Database",
                "error",
                format!(
                    "{} has no MageML tables: {error}",
                    masked(&project.database)
                ),
                Some(format!("mage start {given} creates them.")),
            )),
        },
        Err(error) => checks.push(check(
            "Database",
            if matches!(project.database, Database::Sqlite(_)) {
                "warning"
            } else {
                "error"
            },
            error.0,
            Some(match &project.database {
                Database::Sqlite(_) => format!("mage start {given} creates it."),
                Database::Postgres(_) => {
                    "Check the host, port and credentials, and that the server accepts \
                 this machine."
                        .into()
                }
            }),
        )),
    }
}

/// Triggers, secrets and jobs the metadata database keeps under a path that does not exist:
/// a project restored or moved from there sees none of them (L-285). A warning per path,
/// with the command that re-points them.
fn moved_rows_check(project: &Project, given: &str, checks: &mut Vec<Check>) {
    let Ok(mut connection) = db::connect(&project.database) else {
        return;
    };
    if !matches!(connection.has_table("pipeline_schedule"), Ok(true)) {
        return;
    }
    let forms = project.path_forms();
    let mut by_path: std::collections::BTreeMap<String, [i64; 3]> =
        std::collections::BTreeMap::new();
    let tables = [
        ("pipeline_schedule", "repo_path"),
        ("secret", "repo_name"),
        ("generic_job", "repo_path"),
    ];
    for (index, (table, column)) in tables.iter().enumerate() {
        let path = text_column(&connection, column, false);
        let count = text_column(&connection, "COUNT(*)", false);
        let sql = format!(
            "SELECT {path}, {count} FROM {table} WHERE {column} IS NOT NULL GROUP BY {column}"
        );
        let Ok(rows) = connection.query(&sql, &[]) else {
            continue;
        };
        for row in rows {
            let Some(path) = row.first().cloned().flatten() else {
                continue;
            };
            if forms.contains(&path) || Path::new(&path).exists() {
                continue;
            }
            let number: i64 = row
                .get(1)
                .cloned()
                .flatten()
                .and_then(|v| v.parse().ok())
                .unwrap_or(0);
            by_path.entry(path).or_insert([0; 3])[index] += number;
        }
    }
    for (path, [triggers, secrets, jobs]) in by_path {
        checks.push(check(
            "Moved project",
            "warning",
            format!(
                "{triggers} trigger(s), {secrets} secret(s), {jobs} job(s) are kept under \
                 {path}, which does not exist"
            ),
            Some(format!(
                "If the project moved from there, stop the server and run: mage db repoint \
                 {given} --from {path}"
            )),
        ));
    }
}

/// Free space where block outputs go: an error under 200 MB, a warning under 2 GB.
fn disk_check(project: &Project, checks: &mut Vec<Check>) {
    if let Ok(dir) = project::variables_dir(&project.path) {
        match free_bytes(&dir) {
            Some(free) if free < 200 * 1024 * 1024 => checks.push(check(
                "Disk",
                "error",
                format!(
                    "{} free where outputs go ({})",
                    human_bytes(free),
                    dir.display()
                ),
                Some("mage clean-cached-variables and mage storage free space.".into()),
            )),
            Some(free) if free < 2 * 1024 * 1024 * 1024 => checks.push(check(
                "Disk",
                "warning",
                format!(
                    "{} free where outputs go ({})",
                    human_bytes(free),
                    dir.display()
                ),
                Some("mage storage shows what outputs take.".into()),
            )),
            Some(free) => checks.push(check(
                "Disk",
                "ok",
                format!("{} free where outputs go", human_bytes(free)),
                None,
            )),
            None => {}
        }
    }
}

/// The tools blocks and exports run with, and the server's port.
fn tool_checks(checks: &mut Vec<Check>) {
    for (program, name, purpose, install) in [
        (
            "uv",
            "uv",
            "Python workers and environments",
            "https://docs.astral.sh/uv/",
        ),
        ("cargo", "Rust", "Rust blocks", "uv run mage rust setup"),
        ("Rscript", "R", "R blocks", "mage r setup"),
        (
            "docker",
            "Docker",
            "exports as images",
            "your platform's Docker",
        ),
    ] {
        match on_path(program) {
            Some(path) => checks.push(check(name, "ok", path.display().to_string(), None)),
            None => checks.push(check(
                name,
                if program == "uv" { "warning" } else { "off" },
                format!("not on PATH; needed for {purpose}"),
                Some(format!("Install: {install}")),
            )),
        }
    }
    let port_free = std::net::TcpListener::bind(("127.0.0.1", 6789)).is_ok();
    checks.push(check(
        "Port 6789",
        "ok",
        if port_free {
            "free for mage start".into()
        } else {
            "in use (a server running already? mage status)".into()
        },
        None,
    ));
}

fn tempfile_in(folder: &Path) -> bool {
    let probe = folder.join(format!(".mage-doctor-{}", std::process::id()));
    let written = std::fs::write(&probe, b"").is_ok();
    let _ = std::fs::remove_file(&probe);
    written
}

fn doctor_text(checks: &[Check]) -> String {
    let width = checks.iter().map(|c| c.name.len()).max().unwrap_or(0);
    let mut out = String::new();
    for c in checks {
        let (mark, word) = match c.state.as_str() {
            "ok" => ("✔", "completed"),
            "warning" => ("▲", "running"),
            "error" => ("✖", "failed"),
            _ => ("·", "inactive"),
        };
        let _ = writeln!(
            out,
            "{} {}  {}",
            style::status_as(mark, word),
            style::bold(&format!("{:<width$}", c.name)),
            c.detail
        );
        if let Some(fix) = &c.fix
            && c.state != "ok"
        {
            let _ = writeln!(
                out,
                "  {} {}",
                " ".repeat(width),
                style::dim(&format!("→ {fix}"))
            );
        }
    }
    let errors = checks.iter().filter(|c| c.state == "error").count();
    let warnings = checks.iter().filter(|c| c.state == "warning").count();
    out.push('\n');
    if errors == 0 && warnings == 0 {
        out.push_str(&style::status_as(
            "Everything MageML needs is in place.",
            "completed",
        ));
    } else {
        let _ = write!(
            out,
            "{} to fix, {} to look at.",
            style::status_as(
                &format!("{errors} problem{}", if errors == 1 { "" } else { "s" }),
                if errors > 0 { "failed" } else { "inactive" }
            ),
            style::status_as(
                &format!("{warnings} warning{}", if warnings == 1 { "" } else { "s" }),
                if warnings > 0 { "running" } else { "inactive" }
            )
        );
    }
    out.push('\n');
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn passwords_are_masked() {
        assert_eq!(
            masked(&Database::Postgres(
                "postgresql://mage:s3cr:et@db:5432/mage".into()
            )),
            "postgresql://mage:***@db:5432/mage"
        );
        assert_eq!(
            masked(&Database::Sqlite(PathBuf::from("/x/mage-ai.db"))),
            "sqlite:////x/mage-ai.db"
        );
    }

    #[test]
    fn a_stale_variables_dir_is_removed_and_nothing_else() {
        let text = "blocks: []\n# from the old server\nvariables_dir: /home/a/.mage_data/x\n\
                    name: sales\nvariables:\n  variables_dir: kept\n";
        assert_eq!(
            without_variables_dir(text).unwrap(),
            "blocks: []\n# from the old server\nname: sales\nvariables:\n  variables_dir: kept\n"
        );
        assert!(without_variables_dir("name: sales\n").is_none());
        assert!(without_variables_dir("variables_dir: |\n  /home\n").is_none());
    }

    #[test]
    fn sizes() {
        assert_eq!(human_bytes(512), "512 B");
        assert_eq!(human_bytes(5 * 1024 * 1024), "5.0 MB");
    }

    #[test]
    fn nothing_answers_on_a_closed_port() {
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let port = listener.local_addr().unwrap().port();
        drop(listener);
        assert!(!server_answers(port));
    }
}
