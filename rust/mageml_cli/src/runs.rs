//! `mage runs list`, `mage runs show` and `mage logs`, natively: the same output as
//! `mage_ai/cli/runs.py` (`mage_ai/tests/cli/test_rust_cli_runs.py` compares them). cancel and
//! retry change runs through the API's code, in the Python CLI.

use std::collections::{BTreeMap, HashSet};
use std::fmt::Write as _;
use std::io::Write;
use std::path::{Path, PathBuf};

use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};

use crate::args::Args;
use crate::db::{self, Connection, parse_time, text_column};
use crate::project::{Project, ProjectError, variables_dir};
use crate::triggers::check_choice;
use crate::{Outcome, fail};

const RUN_STATUSES: &[&str] = &["initial", "running", "completed", "failed", "cancelled"];
const FINISHED: &[&str] = &["completed", "failed", "cancelled"];
const LEVELS: &[&str] = &["debug", "info", "warning", "error", "critical"];
const PAGE: usize = 500;

#[derive(Debug, Serialize, Clone)]
pub struct TriggerRef {
    pub id: i64,
    pub name: Option<String>,
}

#[derive(Debug, Serialize)]
pub struct Run {
    pub id: i64,
    pub pipeline: Option<String>,
    pub trigger: Option<TriggerRef>,
    pub status: String,
    pub execution_date: Option<String>,
    pub started_at: Option<String>,
    pub completed_at: Option<String>,
    pub duration_seconds: Option<i64>,
    pub blocks: BTreeMap<String, i64>,
}

/// A block's attempts in one run (`add_retry` in `mage_ai/data_preparation/shared/retry.py`).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Retries {
    pub attempts: i64,
    pub failed_seconds: f64,
    pub waited_seconds: f64,
}

impl Retries {
    /// The line about it, as `retries_text` in Python.
    fn text(&self, block: &str) -> String {
        format!(
            "{block} needed {} attempts: {:.1} s in failed ones and {:.1} s waiting between them.",
            self.attempts, self.failed_seconds, self.waited_seconds
        )
    }
}

#[derive(Debug, Serialize)]
pub struct BlockRun {
    pub id: i64,
    pub block: Option<String>,
    pub status: String,
    pub started_at: Option<String>,
    pub completed_at: Option<String>,
    pub duration_seconds: Option<i64>,
    pub attempt: i64,
    /// What a failed block raised, kept for runs of `mage run` (I-1055).
    pub error: Option<String>,
    /// The attempts the block needed inside this run, by its `retry_config`.
    pub retries: Option<Retries>,
    /// The earlier attempt that had finished the block's code before it ran again
    /// (`mage_ai/orchestration/repeats.py`).
    pub ran_again_after_attempt: Option<i64>,
}

fn iso(time: Option<DateTime<Utc>>) -> Option<String> {
    time.map(|t| t.format("%Y-%m-%dT%H:%M:%SZ").to_string())
}

fn seconds(start: Option<DateTime<Utc>>, end: Option<DateTime<Utc>>) -> Option<i64> {
    let (start, end) = (start?, end?);
    let micros = (end - start).num_microseconds()?;
    // int() of a float in Python: toward zero.
    Some(micros / 1_000_000)
}

/// 12s, 1m 05s, 2h 03m, as `duration()` in `mage_ai/cli/runs.py`.
pub fn duration(seconds: Option<i64>) -> String {
    match seconds {
        None => String::new(),
        Some(s) if s < 0 => String::new(),
        Some(s) if s < 60 => format!("{s}s"),
        Some(s) if s < 3600 => format!("{}m {:02}s", s / 60, s % 60),
        Some(s) => format!("{}h {:02}m", s / 3600, s % 3600 / 60),
    }
}

fn lower(value: Option<String>) -> String {
    value.unwrap_or_default().to_lowercase()
}

fn table(headers: &[&str], lines: Vec<Vec<String>>, status_column: usize) -> String {
    let widths: Vec<usize> = headers
        .iter()
        .enumerate()
        .map(|(i, h)| {
            lines
                .iter()
                .map(|l| l[i].chars().count())
                .chain([h.chars().count()])
                .max()
                .unwrap_or(0)
        })
        .collect();
    crate::triggers::out_table(headers, lines, &widths, &[status_column])
}

fn short_time(text: Option<&String>) -> String {
    text.map(String::as_str)
        .unwrap_or_default()
        .replace('T', " ")
        .replace('Z', "")
}

fn blocks_text(blocks: &BTreeMap<String, i64>) -> String {
    let total: i64 = blocks.values().sum();
    if total == 0 {
        return String::new();
    }
    let mut parts = vec![format!(
        "{}/{total} done",
        blocks.get("completed").copied().unwrap_or(0)
    )];
    for status in [
        "failed",
        "running",
        "queued",
        "upstream_failed",
        "cancelled",
    ] {
        if let Some(count) = blocks.get(status).filter(|c| **c > 0) {
            parts.push(format!("{count} {}", status.replace('_', " ")));
        }
    }
    parts.join(", ")
}

pub fn runs_table(rows: &[Run], filtered: bool) -> String {
    if rows.is_empty() {
        return if filtered {
            "No runs match the filters.\n".into()
        } else {
            "No runs in this project yet: mage run <project> <pipeline> runs one, and active \
             triggers start them on the server.\n"
                .into()
        };
    }
    let lines = rows
        .iter()
        .map(|row| {
            vec![
                row.id.to_string(),
                row.pipeline.clone().unwrap_or_default(),
                row.trigger
                    .as_ref()
                    .and_then(|t| t.name.clone())
                    .unwrap_or_default(),
                row.status.clone(),
                short_time(row.execution_date.as_ref()),
                duration(row.duration_seconds),
                blocks_text(&row.blocks),
            ]
        })
        .collect();
    table(
        &[
            "ID",
            "PIPELINE",
            "TRIGGER",
            "STATUS",
            "EXECUTION DATE",
            "DURATION",
            "BLOCKS",
        ],
        lines,
        3,
    )
}

/// A run row as `select()` reads it, before its block counts.
struct RunRow {
    run: Run,
    schedule_id: Option<i64>,
    execution: Option<DateTime<Utc>>,
    variables: Option<String>,
    metrics: Option<String>,
}

fn in_project(
    project: &Project,
    schedule_found: bool,
    repo_path: Option<&String>,
    pipeline: Option<&String>,
) -> bool {
    if schedule_found {
        return match repo_path {
            None => true,
            Some(path) => project.path_forms().contains(path),
        };
    }
    project
        .path
        .join("pipelines")
        .join(pipeline.map(String::as_str).unwrap_or_default())
        .is_dir()
}

fn run_rows(
    connection: &mut Connection,
    project: &Project,
    filters: &[(&str, String)],
    limit: usize,
) -> Result<Vec<RunRow>, Outcome> {
    let t = |column: &str| text_column(connection, column, true);
    let c = |column: &str| text_column(connection, column, false);
    let mut conditions = Vec::new();
    let mut params = Vec::new();
    for (column, value) in filters {
        conditions.push(format!("{} = ?", c(column)));
        params.push(value.clone());
    }
    let condition = if conditions.is_empty() {
        String::new()
    } else {
        format!("WHERE {}", conditions.join(" AND "))
    };
    let base = format!(
        "SELECT {id}, r.pipeline_uuid, {schedule_id}, {status}, {execution}, {started}, \
         {completed}, {sid}, s.name, s.repo_path, {variables}, {metrics} \
         FROM pipeline_run r LEFT JOIN pipeline_schedule s ON s.id = r.pipeline_schedule_id \
         {condition} ORDER BY r.id DESC",
        id = c("r.id"),
        schedule_id = c("r.pipeline_schedule_id"),
        status = c("r.status"),
        execution = t("r.execution_date"),
        started = t("r.started_at"),
        completed = t("r.completed_at"),
        sid = c("s.id"),
        variables = c("r.variables"),
        metrics = c("r.metrics"),
    );
    let mut found = Vec::new();
    let mut offset = 0;
    loop {
        let sql = format!("{base} LIMIT {PAGE} OFFSET {offset}");
        let rows = connection
            .query(&sql, &params)
            .map_err(|e| fail(1, &format!("mage runs: {e}")))?;
        let count = rows.len();
        for row in rows {
            let get = |i: usize| row.get(i).cloned().flatten();
            let pipeline = get(1);
            let schedule_found = get(7).is_some();
            if !in_project(project, schedule_found, get(9).as_ref(), pipeline.as_ref()) {
                continue;
            }
            let started = get(5).as_deref().and_then(parse_time);
            let completed = get(6).as_deref().and_then(parse_time);
            let execution = get(4).as_deref().and_then(parse_time);
            found.push(RunRow {
                run: Run {
                    id: get(0).and_then(|v| v.parse().ok()).unwrap_or_default(),
                    pipeline,
                    trigger: if schedule_found {
                        Some(TriggerRef {
                            id: get(7).and_then(|v| v.parse().ok()).unwrap_or_default(),
                            name: get(8),
                        })
                    } else {
                        None
                    },
                    status: lower(get(3)),
                    execution_date: iso(execution),
                    started_at: iso(started),
                    completed_at: iso(completed),
                    duration_seconds: seconds(started, completed),
                    blocks: BTreeMap::new(),
                },
                schedule_id: get(2).and_then(|v| v.parse().ok()),
                execution,
                variables: get(10),
                metrics: get(11),
            });
            if found.len() >= limit {
                return Ok(found);
            }
        }
        if count < PAGE {
            return Ok(found);
        }
        offset += PAGE;
    }
}

/// A pipeline's newest runs, with their block runs counted by status.
pub(crate) fn recent(
    connection: &mut Connection,
    project: &Project,
    pipeline: &str,
    limit: usize,
) -> Result<Vec<Run>, Outcome> {
    let rows = run_rows(
        connection,
        project,
        &[("r.pipeline_uuid", pipeline.to_string())],
        limit,
    )?;
    rows.into_iter()
        .map(|row| {
            let mut run = row.run;
            run.blocks = block_counts(connection, run.id)?;
            Ok(run)
        })
        .collect()
}

fn block_counts(
    connection: &mut Connection,
    run_id: i64,
) -> Result<BTreeMap<String, i64>, Outcome> {
    let c = text_column(connection, "pipeline_run_id", false);
    let status = text_column(connection, "status", false);
    let count = text_column(connection, "COUNT(*)", false);
    let rows = connection
        .query(
            &format!("SELECT {status}, {count} FROM block_run WHERE {c} = ? GROUP BY {status}"),
            &[run_id.to_string()],
        )
        .map_err(|e| fail(1, &format!("mage runs: {e}")))?;
    let mut counts = BTreeMap::new();
    for row in rows {
        let status = lower(row.first().cloned().flatten());
        let count: i64 = row
            .get(1)
            .cloned()
            .flatten()
            .and_then(|v| v.parse().ok())
            .unwrap_or(0);
        *counts.entry(status).or_insert(0) += count;
    }
    Ok(counts)
}

fn block_runs(connection: &mut Connection, run_id: i64) -> Result<Vec<BlockRun>, Outcome> {
    let t = |column: &str| text_column(connection, column, true);
    let c = |column: &str| text_column(connection, column, false);
    let sql = format!(
        "SELECT {id}, block_uuid, {status}, {started}, {completed}, {attempt}, {metrics} \
         FROM block_run WHERE {run} = ? ORDER BY id",
        id = c("id"),
        metrics = c("metrics"),
        status = c("status"),
        started = t("started_at"),
        completed = t("completed_at"),
        attempt = c("attempt"),
        run = c("pipeline_run_id"),
    );
    let rows = connection
        .query(&sql, &[run_id.to_string()])
        .map_err(|e| fail(1, &format!("mage runs: {e}")))?;
    Ok(rows
        .into_iter()
        .map(|row| {
            let get = |i: usize| row.get(i).cloned().flatten();
            let started = get(3).as_deref().and_then(parse_time);
            let completed = get(4).as_deref().and_then(parse_time);
            let metrics = get(6).and_then(|m| serde_json::from_str::<serde_json::Value>(&m).ok());
            BlockRun {
                id: get(0).and_then(|v| v.parse().ok()).unwrap_or_default(),
                block: get(1),
                status: lower(get(2)),
                started_at: iso(started),
                completed_at: iso(completed),
                duration_seconds: seconds(started, completed),
                attempt: get(5).and_then(|v| v.parse().ok()).unwrap_or(0),
                error: metrics
                    .as_ref()
                    .and_then(|m| m.get("error")?.as_str().map(str::to_string)),
                retries: metrics
                    .as_ref()
                    .and_then(|m| Retries::deserialize(m.get("retries")?).ok()),
                ran_again_after_attempt: metrics
                    .as_ref()
                    .and_then(|m| m.get("ran_again_after_attempt")?.as_i64()),
            }
        })
        .collect())
}

fn json<T: Serialize>(value: &T) -> String {
    serde_json::to_string_pretty(value).expect("runs serialize") + "\n"
}

fn open(args: &Args) -> Result<(Project, Connection), Outcome> {
    let project = crate::open_project(args.positional(0))?;
    let connection =
        db::connect(&project.database).map_err(|e| fail(1, &format!("mage runs: {e}")))?;
    Ok((project, connection))
}

#[derive(Serialize)]
struct Listing<'a> {
    runs: &'a [Run],
}

pub fn list(args: &Args) -> Result<String, Outcome> {
    if args.positional_count() != 1 {
        return Err(Outcome::Python("the arguments".into()));
    }
    let status = args.value("--status");
    check_choice(status.as_ref(), RUN_STATUSES, "--status")?;
    let limit = match args.value("--limit") {
        None => 20,
        Some(text) => text
            .parse::<i64>()
            .map_err(|_| Outcome::Python("--limit".into()))?,
    };
    if limit < 1 {
        return Err(fail(2, "--limit is 1 or more."));
    }
    let trigger = match args.value("--trigger") {
        None => None,
        Some(text) => Some(
            text.parse::<i64>()
                .map_err(|_| Outcome::Python("--trigger".into()))?,
        ),
    };
    let (project, mut connection) = open(args)?;
    let mut filters: Vec<(&str, String)> = Vec::new();
    if let Some(pipeline) = args.value("--pipeline") {
        filters.push(("r.pipeline_uuid", pipeline));
    }
    if let Some(trigger) = trigger {
        filters.push(("r.pipeline_schedule_id", trigger.to_string()));
    }
    if let Some(status) = &status {
        filters.push(("r.status", status.to_uppercase()));
    }
    let rows = run_rows(
        &mut connection,
        &project,
        &filters,
        usize::try_from(limit).unwrap_or(0),
    )?;
    let mut runs = Vec::new();
    for mut row in rows {
        row.run.blocks = block_counts(&mut connection, row.run.id)?;
        runs.push(row.run);
    }
    Ok(if args.flag("--json") {
        json(&Listing { runs: &runs })
    } else {
        let out = runs_table(&runs, !filters.is_empty());
        if let Some(first) = runs.first() {
            crate::style::hint(&format!(
                "mage runs show {project} {id} for its blocks; mage logs {project} {id} for its \
                 logs.",
                project = args.positional(0),
                id = first.id
            ));
        }
        out
    })
}

fn find_run(connection: &mut Connection, project: &Project, key: &str) -> Result<RunRow, Outcome> {
    let id: i64 = key
        .parse()
        .map_err(|_| Outcome::Python("the run id".into()))?;
    let mut rows = run_rows(connection, project, &[("r.id", id.to_string())], 1)?;
    if rows.is_empty() {
        return Err(fail(
            4,
            &format!("No run {id} in this project. mage runs list shows them."),
        ));
    }
    Ok(rows.remove(0))
}

pub fn show_text(row: &Run, blocks: &[BlockRun]) -> String {
    let trigger = match &row.trigger {
        Some(t) => format!("{} (id {})", t.name.clone().unwrap_or_default(), t.id),
        None => "none (mage run)".into(),
    };
    let pairs = [
        ("Run", row.id.to_string()),
        ("Pipeline", row.pipeline.clone().unwrap_or_default()),
        ("Trigger", trigger),
        ("Status", crate::style::status(&row.status)),
        ("Execution", row.execution_date.clone().unwrap_or_default()),
        ("Started", row.started_at.clone().unwrap_or_default()),
        ("Completed", row.completed_at.clone().unwrap_or_default()),
        ("Duration", duration(row.duration_seconds)),
    ];
    let mut out = crate::style::key_values(&pairs, 11);
    if blocks.is_empty() {
        out.push_str("\nNo block runs.\n");
        return out;
    }
    // On a terminal, a timeline: when each block ran within the run.
    let graphic = crate::style::color();
    let at = |text: &Option<String>| text.as_deref().and_then(parse_time);
    let starts: Vec<DateTime<Utc>> = blocks.iter().filter_map(|b| at(&b.started_at)).collect();
    let ends: Vec<DateTime<Utc>> = blocks
        .iter()
        .filter_map(|b| at(&b.completed_at).or(at(&b.started_at)))
        .collect();
    let origin = at(&row.started_at).or(starts.iter().min().copied());
    let finish = at(&row.completed_at).or(ends.iter().max().copied());
    let total = match (origin, finish) {
        (Some(o), Some(f)) => (f - o).num_milliseconds() as f64 / 1000.0,
        _ => 0.0,
    };
    let lines = blocks
        .iter()
        .map(|b| {
            let mut cells = vec![
                b.block.clone().unwrap_or_default(),
                b.status.clone(),
                short_time(b.started_at.as_ref()),
                duration(b.duration_seconds),
                b.attempt.to_string(),
            ];
            if graphic {
                let bar = match (origin, at(&b.started_at)) {
                    (Some(o), Some(started)) => {
                        let start = (started - o).num_milliseconds() as f64 / 1000.0;
                        let length = b.duration_seconds.unwrap_or(0).max(0) as f64;
                        crate::style::timeline(start, length, total.max(start + length), 24)
                    }
                    _ => "·".repeat(24),
                };
                cells.push(crate::style::status_as(&bar, &b.status));
            }
            cells
        })
        .collect();
    let mut headers = vec!["BLOCK", "STATUS", "STARTED", "DURATION", "ATTEMPT"];
    if graphic {
        headers.push("TIMELINE");
    }
    out.push('\n');
    out.push_str(&table(&headers, lines, 1));
    for block in blocks {
        let name = block.block.as_deref().unwrap_or_default();
        if let Some(retries) = &block.retries {
            let _ = writeln!(out, "\n{}", retries.text(name));
        }
        if let Some(earlier) = block.ran_again_after_attempt {
            let _ = writeln!(
                out,
                "\n{name} ran again after attempt {earlier} had finished its code: what it \
                 writes or sends outside MageML may be repeated."
            );
        }
        if let Some(error) = &block.error {
            let _ = write!(out, "\nError of {name}:\n");
            for line in error.lines() {
                let _ = writeln!(out, "  {line}");
            }
        }
    }
    out
}

#[derive(Serialize)]
struct Shown<'a> {
    #[serde(flatten)]
    run: &'a Run,
    block_runs: &'a [BlockRun],
}

pub fn show(args: &Args) -> Result<String, Outcome> {
    if args.positional_count() != 2 {
        return Err(Outcome::Python("the arguments".into()));
    }
    let (project, mut connection) = open(args)?;
    let mut row = find_run(&mut connection, &project, args.positional(1))?;
    let blocks = block_runs(&mut connection, row.run.id)?;
    let mut counts = BTreeMap::new();
    for block in &blocks {
        *counts.entry(block.status.clone()).or_insert(0) += 1;
    }
    row.run.blocks = counts;
    Ok(if args.flag("--json") {
        json(&Shown {
            run: &row.run,
            block_runs: &blocks,
        })
    } else {
        if row.run.status == "failed" {
            // A run of mage run has no log lines; its error is printed below (I-1055).
            let kept = blocks.iter().any(|b| b.error.is_some());
            crate::style::hint(&match (command_line(&row), kept) {
                (true, true) => format!(
                    "Its error is below. After a fix: mage run {project} {pipeline}.",
                    project = args.positional(0),
                    pipeline = row.run.pipeline.as_deref().unwrap_or_default(),
                ),
                _ => format!(
                    "Its errors: mage logs {project} {id} --level error. After a fix: mage \
                     runs retry {project} {id}.",
                    project = args.positional(0),
                    id = row.run.id
                ),
            });
        }
        show_text(&row.run, &blocks)
    })
}

// ------------------------------------------------------------------------------ logs

/// The run's execution partition, as `PipelineRun.execution_partition` names it.
fn partition(row: &RunRow) -> String {
    let parse = |text: &Option<String>| {
        text.as_deref()
            .and_then(|t| serde_json::from_str::<serde_json::Value>(t).ok())
    };
    if let Some(metrics) = parse(&row.metrics).filter(|m| m.get("command_line").is_some()) {
        return metrics
            .get("execution_partition")
            .and_then(|v| v.as_str())
            .unwrap_or_default()
            .to_string();
    }
    if let Some(value) = parse(&row.variables)
        .and_then(|v| v.get("execution_partition").cloned())
        .and_then(|v| v.as_str().map(str::to_string))
        .filter(|v| !v.is_empty())
    {
        return value;
    }
    let schedule = row
        .schedule_id
        .map_or_else(|| "None".into(), |id| id.to_string());
    match row.execution {
        None => schedule,
        Some(date) => format!("{schedule}/{}", date.format("%Y%m%dT%H%M%S")),
    }
}

/// The `logging_config` type of metadata.yaml (s3, gcs), when set.
fn remote_logs(project: &Path) -> Result<bool, Outcome> {
    let Ok(text) = std::fs::read_to_string(project.join("metadata.yaml")) else {
        return Ok(false);
    };
    let documents = yaml_rust2::YamlLoader::load_from_str(&text)
        .map_err(|_| Outcome::Python("metadata.yaml".into()))?;
    Ok(documents
        .first()
        .is_some_and(|d| matches!(d["logging_config"]["type"].as_str(), Some("s3" | "gcs"))))
}

fn log_folder(project: &Project, row: &RunRow) -> Result<PathBuf, Outcome> {
    if remote_logs(&project.path)? {
        return Err(Outcome::Python("logs in S3 or GCS".into()));
    }
    let base = match std::env::var("LOGS_DIR_PATH")
        .ok()
        .filter(|v| !v.is_empty())
    {
        Some(dir) => PathBuf::from(dir),
        None => variables_dir(&project.path).map_err(|error| match error {
            ProjectError::NotFound(_) => Outcome::Python("the variables folder".into()),
            ProjectError::NeedsPython(why) | ProjectError::Unsupported(why) => Outcome::Python(why),
        })?,
    };
    let mut folder = base
        .join("pipelines")
        .join(row.run.pipeline.clone().unwrap_or_default())
        .join(".logs");
    let part = partition(row);
    if !part.is_empty() {
        folder = folder.join(part);
    }
    Ok(folder)
}

#[derive(Debug, Clone, Serialize)]
pub struct Entry {
    pub time: Option<String>,
    pub level: String,
    pub block: Option<String>,
    pub message: String,
    #[serde(skip)]
    timestamp: Option<f64>,
    #[serde(skip)]
    key: (String, usize),
}

#[allow(
    clippy::cast_possible_truncation,
    reason = "a finite stamp, rounded; `as` saturates outside the i64 range"
)]
fn utc_seconds(stamp: f64) -> Option<String> {
    if !stamp.is_finite() {
        return None;
    }
    // datetime.fromtimestamp rounds to microseconds first.
    let micros = (stamp * 1_000_000.0).round() as i64;
    let nanos = u32::try_from(micros.rem_euclid(1_000_000) * 1000).ok()?;
    DateTime::from_timestamp(micros.div_euclid(1_000_000), nanos)
        .map(|t| t.format("%Y-%m-%d %H:%M:%S").to_string())
}

pub fn parse_line(line: &str, file_block: &str) -> Entry {
    let plain = || Entry {
        time: None,
        level: String::new(),
        block: Some(file_block.to_string()),
        message: line.to_string(),
        timestamp: None,
        key: (String::new(), 0),
    };
    let Some((_, rest)) = line.split_once(' ') else {
        return plain();
    };
    let Ok(serde_json::Value::Object(data)) = serde_json::from_str::<serde_json::Value>(rest)
    else {
        return plain();
    };
    let stamp = data
        .get("timestamp")
        .and_then(|v| if v.is_number() { v.as_f64() } else { None })
        .filter(|v| v.is_finite());
    let message = match data.get("message") {
        None | Some(serde_json::Value::Null) => String::new(),
        Some(serde_json::Value::String(text)) => text.clone(),
        Some(other) => other.to_string(),
    };
    let level = match data.get("level") {
        Some(serde_json::Value::String(text)) => text.to_uppercase(),
        None | Some(serde_json::Value::Null | serde_json::Value::Bool(false)) => String::new(),
        Some(other) => other.to_string().to_uppercase(),
    };
    let block = match data.get("block_uuid") {
        Some(serde_json::Value::String(text)) if !text.is_empty() => text.clone(),
        _ => file_block.to_string(),
    };
    Entry {
        time: stamp.and_then(utc_seconds),
        level,
        block: Some(block),
        message,
        timestamp: stamp,
        key: (String::new(), 0),
    }
}

/// Each log of the folder with its rotated segments, oldest first, logs by name.
#[allow(
    clippy::case_sensitive_file_extension_comparisons,
    reason = "the Python CLI globs `*.log`, which is case-sensitive"
)]
fn segments(folder: &Path) -> Vec<(String, Vec<PathBuf>)> {
    let Ok(read) = std::fs::read_dir(folder) else {
        return Vec::new();
    };
    let names: Vec<String> = read
        .filter_map(std::result::Result::ok)
        .map(|e| e.file_name().to_string_lossy().to_string())
        .collect();
    let mut logs: Vec<&String> = names.iter().filter(|n| n.ends_with(".log")).collect();
    logs.sort();
    logs.into_iter()
        .filter(|name| folder.join(name).is_file())
        .map(|name| {
            let mut numbered: Vec<(u64, PathBuf)> = names
                .iter()
                .filter_map(|other| {
                    let suffix = other.strip_prefix(&format!("{name}."))?;
                    if !suffix.is_empty() && suffix.chars().all(|c| c.is_ascii_digit()) {
                        Some((suffix.parse().ok()?, folder.join(other)))
                    } else {
                        None
                    }
                })
                .collect();
            numbered.sort_by_key(|item| std::cmp::Reverse(item.0));
            let mut paths: Vec<PathBuf> = numbered.into_iter().map(|(_, p)| p).collect();
            paths.push(folder.join(name));
            (name.trim_end_matches(".log").to_string(), paths)
        })
        .collect()
}

fn lines_of(bytes: &[u8]) -> Vec<String> {
    String::from_utf8_lossy(bytes)
        .split('\n')
        .map(|l| l.strip_suffix('\r').unwrap_or(l).to_string())
        .collect()
}

/// Every line of the run's logs in time order, as `read_logs()` in `mage_ai/cli/runs.py`.
pub fn read_logs(folder: &Path) -> Vec<Entry> {
    let mut entries: Vec<(f64, usize, usize, Entry)> = Vec::new();
    for (file_index, (name, paths)) in segments(folder).into_iter().enumerate() {
        let mut last = 0.0;
        let mut position = 0;
        for path in paths {
            let Ok(bytes) = std::fs::read(&path) else {
                continue;
            };
            for line in lines_of(&bytes) {
                if line.trim().is_empty() {
                    continue;
                }
                let mut entry = parse_line(&line, &name);
                if let Some(stamp) = entry.timestamp {
                    last = stamp;
                }
                entry.key = (name.clone(), position);
                entries.push((last, file_index, position, entry));
                position += 1;
            }
        }
    }
    entries.sort_by(|a, b| {
        a.0.partial_cmp(&b.0)
            .unwrap_or(std::cmp::Ordering::Equal)
            .then(a.1.cmp(&b.1))
            .then(a.2.cmp(&b.2))
    });
    entries.into_iter().map(|(_, _, _, e)| e).collect()
}

pub struct LogFilters {
    pub block: Option<String>,
    pub level: Option<String>,
    pub grep: Option<String>,
    pub tail: Option<i64>,
}

/// A line's level among LEVELS; `logger.exception` writes EXCEPTION, an error (I-1059).
fn rank(level: &str) -> Option<usize> {
    let level = level.to_lowercase();
    let level = if level == "exception" {
        "error"
    } else {
        level.as_str()
    };
    LEVELS.iter().position(|x| *x == level)
}

/// Lines at the level or above, each with the plain lines that follow it in its file (a
/// traceback written under its message), as `_at_level` in `mage_ai/cli/runs.py`.
fn at_level(entries: Vec<Entry>, floor: usize) -> Vec<Entry> {
    let mut last: std::collections::HashMap<String, usize> = std::collections::HashMap::new();
    entries
        .into_iter()
        .filter(|e| {
            let (name, position) = &e.key;
            let keep = rank(&e.level).is_some_and(|r| r >= floor)
                || (e.level.is_empty()
                    && position
                        .checked_sub(1)
                        .is_some_and(|p| last.get(name) == Some(&p)));
            if keep {
                last.insert(name.clone(), *position);
            }
            keep
        })
        .collect()
}

pub fn filter_logs(entries: Vec<Entry>, filters: &LogFilters, with_tail: bool) -> Vec<Entry> {
    let floor = filters
        .level
        .as_ref()
        .and_then(|l| LEVELS.iter().position(|x| x == l));
    let needle = filters.grep.as_ref().map(|g| g.to_lowercase());
    let in_block: Vec<Entry> = entries
        .into_iter()
        .filter(|e| filters.block.is_none() || e.block == filters.block)
        .collect();
    let at_level = match floor {
        None => in_block,
        Some(floor) => at_level(in_block, floor),
    };
    let mut kept: Vec<Entry> = at_level
        .into_iter()
        .filter(|e| {
            needle
                .as_ref()
                .is_none_or(|n| e.message.to_lowercase().contains(n))
        })
        .collect();
    if with_tail && let Some(tail) = filters.tail {
        let tail = usize::try_from(tail).unwrap_or(0);
        let skip = kept.len().saturating_sub(tail);
        kept = kept.split_off(skip);
    }
    kept
}

pub fn log_text(entry: &Entry) -> String {
    format!(
        "{} {} {}: {}",
        crate::style::dim(&crate::style::pad(entry.time.as_deref().unwrap_or("-"), 19)),
        crate::style::status(&crate::style::pad(
            if entry.level.is_empty() {
                "-"
            } else {
                &entry.level
            },
            8
        )),
        entry
            .block
            .as_deref()
            .filter(|b| !b.is_empty())
            .unwrap_or("-"),
        entry.message
    )
}

fn emit(entries: &[Entry], as_json: bool) -> bool {
    let mut out = std::io::stdout().lock();
    for entry in entries {
        let line = if as_json {
            serde_json::to_string(entry).unwrap_or_default()
        } else {
            log_text(entry)
        };
        if writeln!(out, "{line}").is_err() {
            return false;
        }
    }
    out.flush().is_ok()
}

fn run_status(connection: &mut Connection, id: i64) -> Option<String> {
    let status = text_column(connection, "status", false);
    let c = text_column(connection, "id", false);
    connection
        .query(
            &format!("SELECT {status} FROM pipeline_run WHERE {c} = ?"),
            &[id.to_string()],
        )
        .ok()?
        .first()
        .and_then(|row| row.first().cloned().flatten())
        .map(|s| s.to_lowercase())
}

/// How a block's failure in a run reads for `mage health`.
pub struct Failure {
    /// Whether `mage run` recorded the run: its error is in the block run, not in logs.
    pub command_line: bool,
    /// The error's line: for `mage run`, the exception line of the error its block run
    /// keeps (I-1054); otherwise the first line of the last ERROR (or CRITICAL) message in
    /// the block's log. None when there is none or the logs are not local.
    pub error: Option<String>,
}

pub fn last_failure(
    connection: &mut Connection,
    project: &Project,
    run_id: i64,
    block: &str,
) -> Failure {
    let Some(row) = find_run_quiet(connection, project, run_id) else {
        return Failure {
            command_line: false,
            error: None,
        };
    };
    if command_line(&row) {
        let error = block_runs(connection, run_id)
            .ok()
            .into_iter()
            .flatten()
            .find(|b| b.block.as_deref() == Some(block))
            .and_then(|b| b.error)
            .and_then(|e| {
                e.lines()
                    .find(|l| {
                        !l.is_empty() && !l.starts_with([' ', '\t']) && !l.starts_with("Traceback")
                    })
                    .map(|l| l.chars().take(300).collect())
            });
        return Failure {
            command_line: true,
            error,
        };
    }
    let error = log_folder(project, &row).ok().and_then(|folder| {
        let entries = read_logs(&folder);
        let entry = entries.iter().rev().find(|e| {
            e.block.as_deref() == Some(block) && matches!(e.level.as_str(), "ERROR" | "CRITICAL")
        })?;
        Some(
            entry
                .message
                .lines()
                .find(|l| !l.trim().is_empty())
                .unwrap_or_default()
                .chars()
                .take(300)
                .collect(),
        )
    });
    Failure {
        command_line: false,
        error,
    }
}

fn find_run_quiet(connection: &mut Connection, project: &Project, id: i64) -> Option<RunRow> {
    run_rows(connection, project, &[("r.id", id.to_string())], 1)
        .ok()?
        .into_iter()
        .next()
}

/// Whether `mage run` recorded the run (its metrics name the command line).
fn command_line(row: &RunRow) -> bool {
    row.metrics
        .as_deref()
        .and_then(|m| serde_json::from_str::<serde_json::Value>(m).ok())
        .is_some_and(|m| m.get("command_line").is_some())
}

/// What a run without log lines says, as `no_lines()` in `mage_ai/cli/runs.py`.
fn no_lines(run_id: i64, metrics: Option<&String>) -> String {
    let command_line = metrics
        .and_then(|m| serde_json::from_str::<serde_json::Value>(m).ok())
        .is_some_and(|m| m.get("command_line").is_some());
    if command_line {
        format!(
            "Run {run_id} has no log lines: it ran with mage run, which prints to the terminal."
        )
    } else {
        format!("Run {run_id} has no log lines yet.")
    }
}

/// `mage logs`: prints as it goes (follow), so it writes stdout itself.
pub fn logs(args: &Args) -> Result<String, Outcome> {
    if args.positional_count() != 2 {
        return Err(Outcome::Python("the arguments".into()));
    }
    let filters = LogFilters {
        block: args.value("--block"),
        level: args.value("--level"),
        grep: args.value("--grep"),
        tail: match args.value("--tail") {
            None => None,
            Some(text) => Some(
                text.parse::<i64>()
                    .map_err(|_| Outcome::Python("--tail".into()))?,
            ),
        },
    };
    check_choice(filters.level.as_ref(), LEVELS, "--level")?;
    let as_json = args.flag("--json");
    let follow = args.flag("--follow") || args.flag("-f");
    let (project, mut connection) = open(args)?;
    let row = find_run(&mut connection, &project, args.positional(1))?;
    let folder = log_folder(&project, &row)?;
    let entries = read_logs(&folder);
    if !emit(&filter_logs(entries.clone(), &filters, true), as_json) {
        return Ok(String::new());
    }
    if entries.is_empty() && !follow {
        eprintln!("{}", no_lines(row.run.id, row.metrics.as_ref()));
    }
    if !follow {
        return Ok(String::new());
    }
    let mut seen: HashSet<(String, usize)> = entries.iter().map(|e| e.key.clone()).collect();
    // On a terminal, a spinner under the lines says the run is followed and how it stands.
    let spinner = if std::io::IsTerminal::is_terminal(&std::io::stderr()) {
        let spinner = indicatif::ProgressBar::new_spinner();
        spinner.set_style(
            indicatif::ProgressStyle::with_template("{spinner:.magenta} {msg} · {elapsed}")
                .unwrap_or_else(|_| indicatif::ProgressStyle::default_spinner())
                .tick_chars("⠋⠙⠹⠸⠼⠴⠦⠧⠇⠏ "),
        );
        spinner.enable_steady_tick(std::time::Duration::from_millis(100));
        spinner
    } else {
        indicatif::ProgressBar::hidden()
    };
    loop {
        let status = run_status(&mut connection, row.run.id).unwrap_or_default();
        spinner.set_message(format!(
            "following run {} ({status}) · Ctrl-C stops",
            row.run.id
        ));
        std::thread::sleep(std::time::Duration::from_secs(1));
        let entries = read_logs(&folder);
        let new: Vec<Entry> = entries
            .into_iter()
            .filter(|e| !seen.contains(&e.key))
            .collect();
        seen.extend(new.iter().map(|e| e.key.clone()));
        let printed = spinner.suspend(|| emit(&filter_logs(new, &filters, false), as_json));
        if !printed || FINISHED.contains(&status.as_str()) {
            spinner.finish_and_clear();
            if FINISHED.contains(&status.as_str()) {
                crate::style::hint(&format!("Run {} {status}.", row.run.id));
                crate::style::flush_hints();
            }
            return Ok(String::new());
        }
    }
}

// ------------------------------------------------------------------------------ wait

fn running_blocks(connection: &mut Connection, run_id: i64) -> Vec<String> {
    let run = text_column(connection, "pipeline_run_id", false);
    let status = text_column(connection, "status", false);
    connection
        .query(
            &format!(
                "SELECT block_uuid FROM block_run WHERE {run} = ? AND {status} IN \
                 ('RUNNING', 'running') ORDER BY id"
            ),
            &[run_id.to_string()],
        )
        .map(|rows| {
            rows.into_iter()
                .filter_map(|row| row.first().cloned().flatten())
                .collect()
        })
        .unwrap_or_default()
}

/// The line `mage runs wait` ends with, as `wait_summary()` in `mage_ai/cli/runs.py`.
pub fn wait_summary(run: &Run) -> (String, i32) {
    let total: i64 = run.blocks.values().sum();
    let done = run.blocks.get("completed").copied().unwrap_or(0);
    let took = duration(run.duration_seconds);
    let took = if took.is_empty() {
        String::new()
    } else {
        format!(" in {took}")
    };
    match run.status.as_str() {
        "completed" => (
            format!("Run {} completed{took} ({done}/{total} blocks).", run.id),
            0,
        ),
        "failed" => (
            format!(
                "Run {} failed{took} ({done}/{total} blocks completed, {} failed).",
                run.id,
                run.blocks.get("failed").copied().unwrap_or(0)
            ),
            1,
        ),
        _ => (format!("Run {} was {}.", run.id, run.status), 1),
    }
}

/// The progress bar of `mage runs wait` on a terminal, hidden otherwise.
fn wait_bar(id: i64, terminal: bool) -> indicatif::ProgressBar {
    use indicatif::{ProgressBar, ProgressStyle};

    if !terminal {
        return ProgressBar::hidden();
    }
    let bar = ProgressBar::new(0);
    bar.set_style(
        ProgressStyle::with_template(
            "{spinner:.magenta} run {prefix} {bar:28.green/black} {pos}/{len} blocks \
         · {elapsed} · {msg}",
        )
        .unwrap_or_else(|_| ProgressStyle::default_bar())
        .progress_chars("█▉▊▋▌▍▎▏ ")
        .tick_chars("⠋⠙⠹⠸⠼⠴⠦⠧⠇⠏✓"),
    );
    bar.set_prefix(id.to_string());
    bar.enable_steady_tick(std::time::Duration::from_millis(100));
    bar
}

/// Block runs that ended, whatever their status.
fn finished_blocks(blocks: &BTreeMap<String, i64>) -> i64 {
    blocks
        .iter()
        .filter(|(status, _)| {
            matches!(
                status.as_str(),
                "completed" | "failed" | "cancelled" | "upstream_failed" | "condition_failed"
            )
        })
        .map(|(_, count)| count)
        .sum()
}

/// Print how a finished run ended, with the command for its errors; the exit code.
fn report_finished(run: &Run, id: i64, project: &str) -> i32 {
    let (summary, code) = wait_summary(run);
    let shown = match code {
        0 => crate::style::status_as(&format!("✔ {summary}"), "completed"),
        _ => crate::style::status_as(&format!("✖ {summary}"), "failed"),
    };
    crate::print(&format!(
        "{}\n",
        if crate::style::color() {
            shown
        } else {
            summary
        }
    ));
    if code != 0 {
        crate::style::hint(&format!(
            "Its errors: mage logs {project} {id} --level error",
        ));
        crate::style::flush_hints();
    }
    code
}

/// `mage runs wait`: a progress bar of the run's blocks until it ends; the exit code says
/// how it ended (0 completed, 1 failed or cancelled, 124 past --timeout).
pub fn wait(args: &Args) -> Result<String, Outcome> {
    if args.positional_count() != 2 {
        return Err(Outcome::Python("the arguments".into()));
    }
    let timeout = match args.value("--timeout") {
        None => None,
        Some(text) => Some(
            text.parse::<u64>()
                .map_err(|_| Outcome::Python("--timeout".into()))?,
        ),
    };
    let (project, mut connection) = open(args)?;
    let id = find_run(&mut connection, &project, args.positional(1))?
        .run
        .id;
    let started = std::time::Instant::now();
    let terminal = std::io::IsTerminal::is_terminal(&std::io::stderr());
    let bar = wait_bar(id, terminal);
    let mut last_line = String::new();
    loop {
        let mut row = find_run(&mut connection, &project, &id.to_string())?;
        row.run.blocks = block_counts(&mut connection, id)?;
        let total: i64 = row.run.blocks.values().sum();
        let finished = finished_blocks(&row.run.blocks);
        let running = running_blocks(&mut connection, id);
        let message = if running.is_empty() {
            row.run.status.clone()
        } else {
            format!("running {}", running.join(", "))
        };
        bar.set_length(u64::try_from(total).unwrap_or(0));
        bar.set_position(u64::try_from(finished).unwrap_or(0));
        bar.set_message(message.clone());
        if !terminal {
            // In CI logs: a line when something changed.
            let line = format!("run {id}: {finished}/{total} blocks, {message}");
            if line != last_line {
                eprintln!("{line}");
                last_line = line;
            }
        }
        if FINISHED.contains(&row.run.status.as_str()) {
            bar.finish_and_clear();
            return Err(Outcome::Exit(report_finished(
                &row.run,
                id,
                args.positional(0),
            )));
        }
        if timeout.is_some_and(|t| started.elapsed().as_secs() >= t) {
            bar.abandon();
            return Err(fail(
                124,
                &format!(
                    "Run {id} is still {} after {} s (--timeout).",
                    row.run.status,
                    timeout.unwrap_or(0)
                ),
            ));
        }
        std::thread::sleep(std::time::Duration::from_secs(1));
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn durations() {
        assert_eq!(duration(Some(12)), "12s");
        assert_eq!(duration(Some(65)), "1m 05s");
        assert_eq!(duration(Some(7380)), "2h 03m");
        assert_eq!(duration(Some(-1)), "");
        assert_eq!(duration(None), "");
    }

    #[test]
    fn log_lines() {
        let line = r#"2026-12-07T22:07:00 {"block_uuid": "load", "level": "info", "message": "hi", "timestamp": 1796702820.250096}"#;
        let entry = parse_line(line, "scheduler");
        assert_eq!(entry.block.as_deref(), Some("load"));
        assert_eq!(entry.level, "INFO");
        assert_eq!(entry.time.as_deref(), Some("2026-12-08 04:07:00"));
        let plain = parse_line("Traceback (most recent call last):", "load");
        assert_eq!(
            (plain.level.as_str(), plain.message.as_str()),
            ("", "Traceback (most recent call last):")
        );
    }
}
