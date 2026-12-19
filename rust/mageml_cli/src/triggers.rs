//! `mage triggers list` and `mage triggers show`, natively: the same output as
//! `mage_ai/cli/triggers.py` (`mage_ai/tests/cli/test_rust_cli_triggers.py` compares them).
//! on, off and run change state through the API's code, in the Python CLI.

use std::collections::HashMap;
use std::fmt::Write as _;
use std::path::Path;

use chrono::{DateTime, Utc};
use serde::Serialize;

use crate::args::Args;
use crate::db::{self, Connection, parse_time, text_column};
use crate::project::Project;
use crate::schedule::Schedule;
use crate::{Outcome, fail};

#[derive(Debug, Serialize)]
pub struct LastRun {
    pub id: i64,
    pub status: String,
    pub execution_date: Option<String>,
    pub completed_at: Option<String>,
}

#[derive(Debug, Serialize)]
pub struct Trigger {
    pub id: i64,
    pub name: Option<String>,
    pub pipeline: Option<String>,
    #[serde(rename = "type")]
    pub kind: String,
    pub schedule: Option<String>,
    pub status: String,
    pub start_time: Option<String>,
    pub next_run: Option<String>,
    pub last_run: Option<LastRun>,
    pub in_code: bool,
    pub description: Option<String>,
}

fn iso(time: Option<DateTime<Utc>>) -> Option<String> {
    time.map(|t| t.format("%Y-%m-%dT%H:%M:%SZ").to_string())
}

fn lower(value: Option<String>) -> String {
    value.unwrap_or_default().to_lowercase()
}

/// Names of the triggers in a pipeline's triggers.yaml.
pub fn in_code(project: &Path, pipeline: &str) -> Vec<String> {
    let path = project
        .join("pipelines")
        .join(pipeline)
        .join("triggers.yaml");
    let Ok(text) = std::fs::read_to_string(path) else {
        return Vec::new();
    };
    let Ok(documents) = yaml_rust2::YamlLoader::load_from_str(&text) else {
        return Vec::new();
    };
    let Some(document) = documents.first() else {
        return Vec::new();
    };
    document["triggers"]
        .as_vec()
        .map(|items| {
            items
                .iter()
                .filter_map(|item| match &item["name"] {
                    yaml_rust2::Yaml::String(name) => Some(name.clone()),
                    yaml_rust2::Yaml::Integer(value) => Some(value.to_string()),
                    _ => None,
                })
                .collect()
        })
        .unwrap_or_default()
}

/// The `landing_time_enabled` flag of a trigger's settings (JSON text), read as
/// `mage_ai.shared.flags.flag` reads it: true and false, the texts true, yes, on and 1 (any
/// case, trimmed), and 1. A quoted "true" was false here (L-265).
fn landing_time(settings: Option<&str>) -> bool {
    settings
        .and_then(|text| serde_json::from_str::<serde_json::Value>(text).ok())
        .and_then(|value| value.get("landing_time_enabled").cloned())
        .is_some_and(|flag| match flag {
            serde_json::Value::Bool(value) => value,
            serde_json::Value::Number(number) => number.as_i64() == Some(1),
            serde_json::Value::String(text) => {
                matches!(
                    text.trim().to_lowercase().as_str(),
                    "true" | "yes" | "on" | "1"
                )
            }
            _ => false,
        })
}

pub struct Filters {
    pub pipeline: Option<String>,
    pub status: Option<String>,
    pub kind: Option<String>,
    /// An id (digits) or a name.
    pub key: Option<String>,
}

/// The project's triggers, as `PipelineSchedule.repo_query` finds them, with their last runs.
pub fn select(
    connection: &mut Connection,
    project: &Project,
    filters: &Filters,
    now: DateTime<Utc>,
) -> Result<Vec<Trigger>, Outcome> {
    let t = |column: &str| text_column(connection, column, true);
    let c = |column: &str| text_column(connection, column, false);
    let forms = project.path_forms();
    let placeholders = vec!["?"; forms.len()].join(", ");
    let mut sql = format!(
        "SELECT {id}, s.name, s.pipeline_uuid, {kind}, s.schedule_interval, {status}, {start}, \
         {settings}, s.description, {run_id}, {run_status}, {execution}, {completed} \
         FROM pipeline_schedule s LEFT JOIN pipeline_run r ON r.id = \
         (SELECT MAX(p.id) FROM pipeline_run p WHERE p.pipeline_schedule_id = s.id) \
         WHERE (s.repo_path IN ({placeholders}) OR s.repo_path IS NULL)",
        id = c("s.id"),
        kind = c("s.schedule_type"),
        status = c("s.status"),
        start = t("s.start_time"),
        settings = c("s.settings"),
        run_id = c("r.id"),
        run_status = c("r.status"),
        execution = t("r.execution_date"),
        completed = t("r.completed_at"),
    );
    let mut params = forms;
    if let Some(pipeline) = &filters.pipeline {
        sql.push_str(" AND s.pipeline_uuid = ?");
        params.push(pipeline.clone());
    }
    if let Some(key) = &filters.key {
        if !key.is_empty() && key.chars().all(|ch| ch.is_ascii_digit()) {
            let _ = write!(sql, " AND {} = ?", c("s.id"));
            // int(key) in Python: 007 is trigger 7.
            match key.parse::<i64>() {
                Ok(id) => params.push(id.to_string()),
                Err(_) => return Ok(Vec::new()),
            }
        } else {
            sql.push_str(" AND s.name = ?");
            params.push(key.clone());
        }
    }
    sql.push_str(" ORDER BY s.pipeline_uuid, s.name, s.id");
    let rows = connection
        .query(&sql, &params)
        .map_err(|e| fail(1, &format!("mage triggers: {e}")))?;
    let mut code: HashMap<String, Vec<String>> = HashMap::new();
    let mut found = Vec::new();
    for row in rows {
        let get = |i: usize| row.get(i).cloned().flatten();
        let pipeline = get(2);
        let kind = lower(get(3));
        let status = lower(get(5));
        if filters.status.as_ref().is_some_and(|s| *s != status)
            || filters.kind.as_ref().is_some_and(|k| *k != kind)
        {
            continue;
        }
        let interval = get(4);
        let start = get(6).as_deref().and_then(parse_time);
        let mut next_run = None;
        if status == "active"
            && kind == "time"
            && let Some(interval) = interval.as_ref().filter(|i| !i.is_empty())
        {
            let schedule = Schedule {
                interval: interval.clone(),
                start_time: start,
                landing_time: landing_time(get(7).as_deref()),
                is_time: true,
            };
            next_run = schedule
                .next_execution_date(now)
                .map_err(|why| Outcome::Python(why.0))?;
        }
        let names = code
            .entry(pipeline.clone().unwrap_or_default())
            .or_insert_with(|| in_code(&project.path, pipeline.as_deref().unwrap_or_default()));
        let name = get(1);
        found.push(Trigger {
            id: get(0).and_then(|v| v.parse().ok()).unwrap_or_default(),
            in_code: name.as_ref().is_some_and(|n| names.contains(n)),
            name,
            pipeline,
            kind,
            schedule: interval,
            status,
            start_time: iso(start),
            next_run: iso(next_run),
            last_run: get(9).and_then(|id| id.parse().ok()).map(|id| LastRun {
                id,
                status: lower(get(10)),
                execution_date: iso(get(11).as_deref().and_then(parse_time)),
                completed_at: iso(get(12).as_deref().and_then(parse_time)),
            }),
            description: get(8),
        });
    }
    Ok(found)
}

/// The list as a table, as `mage_ai/cli/triggers.py` `table()` writes it.
pub fn table(rows: &[Trigger], filtered: bool) -> String {
    if rows.is_empty() {
        return if filtered {
            "No triggers match the filters.\n".to_string()
        } else {
            "No triggers in this project. Make one on a pipeline's Triggers page, or in \
             pipelines/<pipeline>/triggers.yaml.\n"
                .to_string()
        };
    }
    let headers = [
        "ID", "PIPELINE", "NAME", "TYPE", "SCHEDULE", "STATUS", "NEXT RUN", "LAST RUN",
    ];
    let lines: Vec<Vec<String>> = rows
        .iter()
        .map(|row| {
            vec![
                row.id.to_string(),
                row.pipeline.clone().unwrap_or_default(),
                row.name.clone().unwrap_or_default(),
                row.kind.clone(),
                row.schedule.clone().unwrap_or_default(),
                row.status.clone(),
                row.next_run
                    .clone()
                    .unwrap_or_default()
                    .replace('T', " ")
                    .replace('Z', ""),
                row.last_run
                    .as_ref()
                    .map(|l| format!("{} (run {})", l.status, l.id))
                    .unwrap_or_default(),
            ]
        })
        .collect();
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
    out_table(&headers, lines, &widths, &[5, 7])
}

/// Rows padded to the widths, then styled: the header bold, the status columns in their
/// colors (on a terminal only, so the padding counts what is seen).
pub fn out_table(
    headers: &[&str],
    lines: Vec<Vec<String>>,
    widths: &[usize],
    status_columns: &[usize],
) -> String {
    let last = headers.len() - 1;
    let join = |cells: Vec<String>, header: bool| {
        let line = cells
            .iter()
            .enumerate()
            .zip(widths)
            .map(|((i, c), w)| {
                let padded = if i == last {
                    c.clone()
                } else {
                    crate::style::pad(c, *w)
                };
                if header {
                    crate::style::bold(&padded)
                } else if status_columns.contains(&i) {
                    crate::style::status(&padded)
                } else {
                    padded
                }
            })
            .collect::<Vec<_>>()
            .join("  ");
        if crate::style::color() {
            line
        } else {
            line.trim_end().to_string()
        }
    };
    let mut out = vec![join(
        headers
            .iter()
            .map(std::string::ToString::to_string)
            .collect(),
        true,
    )];
    out.extend(lines.into_iter().map(|l| join(l, false)));
    out.join("\n") + "\n"
}

/// One trigger, as `show_text()` in `mage_ai/cli/triggers.py` writes it.
pub fn show_text(row: &Trigger) -> String {
    let last = match &row.last_run {
        Some(l) => format!(
            "{} (run {}, execution date {})",
            l.status,
            l.id,
            l.execution_date.clone().unwrap_or_else(|| "None".into())
        ),
        None => "none".into(),
    };
    let mut pairs = vec![
        (
            "Trigger",
            format!("{} (id {})", row.name.clone().unwrap_or_default(), row.id),
        ),
        ("Pipeline", row.pipeline.clone().unwrap_or_default()),
        ("Type", row.kind.clone()),
        ("Schedule", row.schedule.clone().unwrap_or_default()),
        ("Status", row.status.clone()),
        ("Start time", row.start_time.clone().unwrap_or_default()),
        ("Next run", row.next_run.clone().unwrap_or_default()),
        ("Last run", last),
        (
            "Defined in",
            if row.in_code {
                "triggers.yaml and the database".into()
            } else {
                "the database".into()
            },
        ),
    ];
    if let Some(description) = row.description.as_ref().filter(|d| !d.is_empty()) {
        pairs.push(("Description", description.clone()));
    }
    crate::style::key_values(&pairs, 12)
}

fn json<T: Serialize>(value: &T) -> String {
    serde_json::to_string_pretty(value).expect("triggers serialize") + "\n"
}

#[derive(Serialize)]
struct Listing<'a> {
    triggers: &'a [Trigger],
}

fn open(args: &Args) -> Result<(Project, Connection), Outcome> {
    let project = crate::open_project(args.positional(0))?;
    let connection = db::connect(&project.database).map_err(|e| {
        // No database yet: nothing has run; Python says the same in its own words.
        fail(1, &format!("mage triggers: {e}"))
    })?;
    Ok((project, connection))
}

/// Exit 2 when a filter value is not one of `choices`.
pub(crate) fn check_choice(
    value: Option<&String>,
    choices: &[&str],
    name: &str,
) -> Result<(), Outcome> {
    if let Some(value) = value
        && !choices.contains(&value.as_str())
    {
        return Err(fail(
            2,
            &format!("{name} is one of {}, not {value}.", choices.join(", ")),
        ));
    }
    Ok(())
}

pub fn list(args: &Args) -> Result<String, Outcome> {
    if args.positional_count() != 1 {
        return Err(Outcome::Python("the arguments".into()));
    }
    let filters = Filters {
        pipeline: args.value("--pipeline"),
        status: args.value("--status"),
        kind: args.value("--type"),
        key: None,
    };
    check_choice(filters.status.as_ref(), &["active", "inactive"], "--status")?;
    check_choice(
        filters.kind.as_ref(),
        &["time", "api", "event", "after_run"],
        "--type",
    )?;
    let (project, mut connection) = open(args)?;
    let rows = select(&mut connection, &project, &filters, Utc::now())?;
    Ok(if args.flag("--json") {
        json(&Listing { triggers: &rows })
    } else {
        let filtered =
            filters.pipeline.is_some() || filters.status.is_some() || filters.kind.is_some();
        let out = table(&rows, filtered);
        if !rows.is_empty() {
            crate::style::hint(&format!(
                "mage triggers show {project} <id> for one; on, off and run change them.",
                project = args.positional(0)
            ));
        }
        out
    })
}

pub fn show(args: &Args) -> Result<String, Outcome> {
    if args.positional_count() != 2 {
        return Err(Outcome::Python("the arguments".into()));
    }
    let key = args.positional(1).to_string();
    let pipeline = args.value("--pipeline");
    let (project, mut connection) = open(args)?;
    let filters = Filters {
        pipeline: pipeline.clone(),
        status: None,
        kind: None,
        key: Some(key.clone()),
    };
    let mut rows = select(&mut connection, &project, &filters, Utc::now())?;
    if rows.is_empty() {
        let within = pipeline
            .map(|p| format!(" in pipeline {p}"))
            .unwrap_or_default();
        let all = select(
            &mut connection,
            &project,
            &Filters {
                pipeline: None,
                status: None,
                kind: None,
                key: None,
            },
            Utc::now(),
        )
        .unwrap_or_default();
        let names: Vec<String> = all.iter().filter_map(|t| t.name.clone()).collect();
        let close = crate::style::close_names(&key, &names);
        let suggestion = if close.is_empty() {
            String::new()
        } else {
            format!(" Did you mean: {}?", close.join(", "))
        };
        return Err(fail(
            4,
            &format!("No trigger {key}{within}.{suggestion} mage triggers list shows them."),
        ));
    }
    if rows.len() > 1 {
        let mut pipelines: Vec<String> = rows
            .iter()
            .map(|r| r.pipeline.clone().unwrap_or_default())
            .collect();
        pipelines.sort();
        pipelines.dedup();
        return Err(fail(
            2,
            &format!(
                "{} triggers are named {key} (pipelines {}): give --pipeline or the id.",
                rows.len(),
                pipelines.join(", ")
            ),
        ));
    }
    let row = rows.remove(0);
    Ok(if args.flag("--json") {
        json(&row)
    } else {
        show_text(&row)
    })
}

#[cfg(test)]
mod tests {
    use super::landing_time;

    #[test]
    fn landing_time_reads_quoted_text_as_its_boolean() {
        for (settings, expected) in [
            (r#"{"landing_time_enabled": true}"#, true),
            (r#"{"landing_time_enabled": " True "}"#, true),
            (r#"{"landing_time_enabled": "1"}"#, true),
            (r#"{"landing_time_enabled": 1}"#, true),
            (r#"{"landing_time_enabled": "false"}"#, false),
            (r#"{"landing_time_enabled": "maybe"}"#, false),
            (r"{}", false),
        ] {
            assert_eq!(landing_time(Some(settings)), expected, "{settings}");
        }
        assert!(!landing_time(None));
    }
}
