//! `mage health <project> <pipeline>`: how a pipeline is doing, from the metadata database
//! and the run logs (CLI2). A dashboard in the terminal (ratatui) that refreshes itself;
//! `--once` prints it as text and `--json` as JSON, for scripts; both end with 3 when the
//! pipeline is failing or degraded, for cron and CI.
//!
//! The rules, as the docs state them:
//! - failing: the newest finished run failed;
//! - degraded: a run failed in the last 7 days, an active trigger's last successful run
//!   is older than twice its interval (hourly, daily, weekly, monthly), or an active
//!   trigger has settings the scheduler cannot read (with no runs too);
//! - healthy otherwise; `no_runs` when the pipeline never ran.

use std::collections::BTreeMap;
use std::fmt::Write as _;
use std::io::{self, IsTerminal};
use std::time::{Duration as StdDuration, Instant};

use chrono::{DateTime, Duration, Utc};
use serde::Serialize;

use crate::args::Args;
use crate::db::{self, Connection, parse_time, text_column};
use crate::project::Project;
use crate::runs::{self, duration};
use crate::triggers::{self, Filters, Trigger};
use crate::{Outcome, fail};

const WINDOW_DAYS: i64 = 30;
const STRIP_RUNS: usize = 60;
const REFRESH: StdDuration = StdDuration::from_secs(5);

#[derive(Debug, Serialize, Clone)]
pub struct RecentRun {
    pub id: i64,
    pub status: String,
    pub execution_date: Option<String>,
    pub duration_seconds: Option<i64>,
}

#[derive(Debug, Serialize, Default)]
pub struct RunStats {
    pub total_30d: usize,
    pub completed_30d: usize,
    pub failed_30d: usize,
    pub cancelled_30d: usize,
    pub running: usize,
    pub success_rate_7d: Option<f64>,
    pub success_rate_30d: Option<f64>,
    pub p50_seconds: Option<i64>,
    pub p95_seconds: Option<i64>,
    pub last_success: Option<String>,
    /// Newest first, up to 60.
    pub last: Vec<RecentRun>,
}

#[derive(Debug, Serialize, Clone)]
pub struct FailingBlock {
    pub block: String,
    pub failures_30d: i64,
    pub last_failed_at: Option<String>,
    pub run_id: i64,
    pub last_error: Option<String>,
    /// Whether `mage run` recorded the run (no log lines; `mage runs show` has its error).
    #[serde(skip)]
    pub command_line: bool,
}

#[derive(Debug, Serialize)]
pub struct Health {
    pub pipeline: String,
    pub state: String,
    pub reasons: Vec<String>,
    pub generated_at: String,
    pub runs: RunStats,
    pub failing_blocks: Vec<FailingBlock>,
    pub triggers: Vec<Trigger>,
}

fn iso(time: DateTime<Utc>) -> String {
    time.format("%Y-%m-%dT%H:%M:%SZ").to_string()
}

/// Nearest-rank percentile of sorted values, `percent` from 1 to 100.
pub fn percentile(sorted: &[i64], percent: usize) -> Option<i64> {
    let rank = (percent * sorted.len())
        .div_ceil(100)
        .clamp(1, sorted.len().max(1));
    sorted.get(rank - 1).copied()
}

fn rate(completed: usize, failed: usize) -> Option<f64> {
    let finished = completed + failed;
    if finished == 0 {
        None
    } else {
        Some((completed as f64 / finished as f64 * 1000.0).round() / 1000.0)
    }
}

fn interval_length(interval: &str) -> Option<Duration> {
    match interval {
        "@hourly" => Some(Duration::hours(1)),
        "@daily" => Some(Duration::days(1)),
        "@weekly" => Some(Duration::weeks(1)),
        "@monthly" => Some(Duration::days(31)),
        _ => None,
    }
}

#[derive(Clone)]
struct RunRow {
    id: i64,
    status: String,
    created: Option<DateTime<Utc>>,
    execution: Option<DateTime<Utc>>,
    seconds: Option<i64>,
    completed: Option<DateTime<Utc>>,
    schedule_id: Option<i64>,
}

fn query_runs(
    connection: &mut Connection,
    project: &Project,
    pipeline: &str,
    since: DateTime<Utc>,
) -> Result<Vec<RunRow>, Outcome> {
    let t = |column: &str| text_column(connection, column, true);
    let c = |column: &str| text_column(connection, column, false);
    let sql = format!(
        "SELECT {id}, {status}, {created}, {execution}, {started}, {completed}, {sid}, \
         s.repo_path, {schedule} \
         FROM pipeline_run r LEFT JOIN pipeline_schedule s ON s.id = r.pipeline_schedule_id \
         WHERE r.pipeline_uuid = ? AND ({created} >= ? OR {status} IN ('RUNNING', 'running')) \
         ORDER BY r.id DESC",
        id = c("r.id"),
        status = c("r.status"),
        created = t("r.created_at"),
        execution = t("r.execution_date"),
        started = t("r.started_at"),
        completed = t("r.completed_at"),
        sid = c("s.id"),
        schedule = c("r.pipeline_schedule_id"),
    );
    // Compared as text, created_at in UTC as text_column writes it: the parameter is text, and
    // PostgreSQL has no timestamp >= text ("operator does not exist"), so mage health failed
    // on it.
    let since_text = since.format("%Y-%m-%d %H:%M:%S").to_string();
    let rows = connection
        .query(&sql, &[pipeline.to_string(), since_text])
        .map_err(|e| fail(1, &format!("mage health: {e}")))?;
    let forms = project.path_forms();
    let pipeline_here = project.path.join("pipelines").join(pipeline).is_dir();
    Ok(rows
        .into_iter()
        .filter(|row| {
            let has_schedule = row.get(6).cloned().flatten().is_some();
            if has_schedule {
                match row.get(7).cloned().flatten() {
                    None => true,
                    Some(path) => forms.contains(&path),
                }
            } else {
                pipeline_here
            }
        })
        .map(|row| {
            let get = |i: usize| row.get(i).cloned().flatten();
            let started = get(4).as_deref().and_then(parse_time);
            let completed = get(5).as_deref().and_then(parse_time);
            RunRow {
                id: get(0).and_then(|v| v.parse().ok()).unwrap_or_default(),
                status: get(1).unwrap_or_default().to_lowercase(),
                created: get(2).as_deref().and_then(parse_time),
                execution: get(3).as_deref().and_then(parse_time),
                seconds: match (started, completed) {
                    (Some(s), Some(e)) => (e - s).num_microseconds().map(|m| m / 1_000_000),
                    _ => None,
                },
                completed,
                schedule_id: get(8).and_then(|v| v.parse().ok()),
            }
        })
        .collect())
}

fn stats(rows: &[RunRow], now: DateTime<Utc>) -> RunStats {
    let week = now - Duration::days(7);
    let mut stats = RunStats::default();
    let (mut completed_7d, mut failed_7d) = (0, 0);
    let mut durations = Vec::new();
    for row in rows {
        if row.status == "running" {
            stats.running += 1;
        }
        let in_window = row
            .created
            .is_some_and(|c| c >= now - Duration::days(WINDOW_DAYS));
        if !in_window {
            continue;
        }
        stats.total_30d += 1;
        let recent = row.created.is_some_and(|c| c >= week);
        match row.status.as_str() {
            "completed" => {
                stats.completed_30d += 1;
                completed_7d += usize::from(recent);
                if let Some(seconds) = row.seconds.filter(|s| *s >= 0) {
                    durations.push(seconds);
                }
                if stats.last_success.is_none() {
                    stats.last_success = row.completed.map(iso);
                }
            }
            "failed" => {
                stats.failed_30d += 1;
                failed_7d += usize::from(recent);
            }
            "cancelled" => stats.cancelled_30d += 1,
            _ => {}
        }
    }
    durations.sort_unstable();
    stats.success_rate_7d = rate(completed_7d, failed_7d);
    stats.success_rate_30d = rate(stats.completed_30d, stats.failed_30d);
    stats.p50_seconds = percentile(&durations, 50);
    stats.p95_seconds = percentile(&durations, 95);
    stats.last = rows
        .iter()
        .take(STRIP_RUNS)
        .map(|row| RecentRun {
            id: row.id,
            status: row.status.clone(),
            execution_date: row.execution.map(iso),
            duration_seconds: row.seconds,
        })
        .collect();
    stats
}

fn failing_blocks(
    connection: &mut Connection,
    project: &Project,
    rows: &[RunRow],
    now: DateTime<Utc>,
) -> Result<Vec<FailingBlock>, Outcome> {
    let failed_runs: Vec<&RunRow> = rows
        .iter()
        .filter(|r| {
            r.created
                .is_some_and(|c| c >= now - Duration::days(WINDOW_DAYS))
        })
        .collect();
    if failed_runs.is_empty() {
        return Ok(Vec::new());
    }
    let ids: Vec<String> = failed_runs.iter().map(|r| r.id.to_string()).collect();
    let mut found: BTreeMap<String, FailingBlock> = BTreeMap::new();
    let run_column = text_column(connection, "pipeline_run_id", false);
    let completed_column = text_column(connection, "completed_at", true);
    let updated_column = text_column(connection, "updated_at", true);
    let status_column = text_column(connection, "status", false);
    // In pages, so the statement stays small for pipelines with many runs.
    for chunk in ids.chunks(400) {
        let sql = format!(
            "SELECT block_uuid, {run_column}, {completed_column}, {updated_column} FROM \
             block_run WHERE {status_column} IN ('FAILED', 'failed') AND {run_column} IN ({}) \
             ORDER BY id DESC",
            vec!["?"; chunk.len()].join(", "),
        );
        let rows = connection
            .query(&sql, chunk)
            .map_err(|e| fail(1, &format!("mage health: {e}")))?;
        for row in rows {
            let get = |i: usize| row.get(i).cloned().flatten();
            let block = get(0).unwrap_or_default();
            let run_id: i64 = get(1).and_then(|v| v.parse().ok()).unwrap_or_default();
            let when = get(2).or(get(3)).as_deref().and_then(parse_time);
            let entry = found.entry(block.clone()).or_insert(FailingBlock {
                block,
                failures_30d: 0,
                last_failed_at: when.map(iso),
                run_id,
                last_error: None,
                command_line: false,
            });
            entry.failures_30d += 1;
            if run_id > entry.run_id {
                entry.run_id = run_id;
                entry.last_failed_at = when.map(iso);
            }
        }
    }
    let mut blocks: Vec<FailingBlock> = found.into_values().collect();
    for block in &mut blocks {
        let failure = runs::last_failure(connection, project, block.run_id, &block.block);
        block.last_error = failure.error;
        block.command_line = failure.command_line;
    }
    blocks.sort_by(|a, b| {
        b.failures_30d
            .cmp(&a.failures_30d)
            .then(a.block.cmp(&b.block))
    });
    Ok(blocks)
}

/// The active triggers whose settings the scheduler cannot read: it fails them on every
/// pass and says so only in its log, so they start no runs.
fn unreadable_settings(triggers: &[Trigger]) -> Vec<String> {
    triggers
        .iter()
        .filter(|t| t.status == "active")
        .filter_map(|t| {
            triggers::settings_problem(t.settings.as_deref()).map(|problem| {
                format!(
                    "Trigger {} (id {}) has settings the scheduler cannot read: {problem}",
                    t.name.clone().unwrap_or_default(),
                    t.id
                )
            })
        })
        .collect()
}

fn judge(rows: &[RunRow], triggers: &[Trigger], now: DateTime<Utc>) -> (String, Vec<String>) {
    let unreadable = unreadable_settings(triggers);
    if rows.is_empty() {
        let mut reasons = vec!["The pipeline has no runs in the last 30 days.".to_string()];
        if unreadable.is_empty() {
            return ("no_runs".into(), reasons);
        }
        // An active trigger that cannot start runs may be why there are none.
        reasons.extend(unreadable);
        return ("degraded".into(), reasons);
    }
    let newest_finished = rows
        .iter()
        .find(|r| matches!(r.status.as_str(), "completed" | "failed"));
    if let Some(run) = newest_finished.filter(|r| r.status == "failed") {
        let mut reasons = vec![format!("The newest finished run ({}) failed.", run.id)];
        reasons.extend(unreadable);
        return ("failing".into(), reasons);
    }
    let mut reasons = unreadable;
    let failed_7d = rows.iter().filter(|r| {
        r.status == "failed" && r.created.is_some_and(|c| c >= now - Duration::days(7))
    });
    let count = failed_7d.count();
    if count > 0 {
        reasons.push(format!(
            "{count} run{} failed in the last 7 days.",
            if count == 1 { "" } else { "s" }
        ));
    }
    for trigger in triggers
        .iter()
        .filter(|t| t.status == "active" && t.kind == "time")
        // Late because of its settings: said above.
        .filter(|t| triggers::settings_problem(t.settings.as_deref()).is_none())
    {
        let Some(length) = trigger.schedule.as_deref().and_then(interval_length) else {
            continue;
        };
        let last_success = rows
            .iter()
            .filter(|r| r.schedule_id == Some(trigger.id) && r.status == "completed")
            .filter_map(|r| r.completed)
            .max();
        let started = trigger
            .start_time
            .as_deref()
            .and_then(parse_time)
            .unwrap_or(now - length * 3);
        // A trigger that started less than two intervals ago is not late yet.
        if now - started < length * 2 {
            continue;
        }
        if last_success.is_none_or(|t| now - t > length * 2) {
            reasons.push(format!(
                "Trigger {} ({}) has no successful run in two intervals.",
                trigger.name.clone().unwrap_or_default(),
                trigger.schedule.clone().unwrap_or_default()
            ));
        }
    }
    if reasons.is_empty() {
        ("healthy".into(), reasons)
    } else {
        ("degraded".into(), reasons)
    }
}

pub fn collect(
    connection: &mut Connection,
    project: &Project,
    pipeline: &str,
    now: DateTime<Utc>,
) -> Result<Health, Outcome> {
    let rows = query_runs(
        connection,
        project,
        pipeline,
        now - Duration::days(WINDOW_DAYS),
    )?;
    let run_stats = stats(&rows, now);
    let failed: Vec<RunRow> = rows
        .iter()
        .filter(|r| r.status == "failed")
        .cloned()
        .collect();
    let failing_blocks = failing_blocks(connection, project, &failed, now)?;
    let triggers = triggers::select(
        connection,
        project,
        &Filters {
            pipeline: Some(pipeline.to_string()),
            status: None,
            kind: None,
            key: None,
        },
        now,
    )?;
    let (state, reasons) = judge(&rows, &triggers, now);
    Ok(Health {
        pipeline: pipeline.to_string(),
        state,
        reasons,
        generated_at: iso(now),
        runs: run_stats,
        failing_blocks,
        triggers,
    })
}

fn percent(value: Option<f64>) -> String {
    value.map_or("-".into(), |v| format!("{:.0}%", v * 100.0))
}

fn strip_char(status: &str) -> char {
    match status {
        "completed" => '+',
        "failed" => 'x',
        "running" => '>',
        "cancelled" => '/',
        _ => '.',
    }
}

/// `--once`: the dashboard as plain text.
pub fn text(health: &Health) -> String {
    let runs = &health.runs;
    let mut out = String::new();
    let _ = writeln!(
        out,
        "{}: {}",
        crate::style::bold(&health.pipeline),
        crate::style::status(&health.state.replace('_', " ").to_uppercase())
    );
    for reason in &health.reasons {
        let _ = writeln!(out, "  {reason}");
    }
    out.push('\n');
    let graphic = crate::style::color();
    let strip: String = runs
        .last
        .iter()
        .rev()
        .map(|r| {
            if graphic {
                crate::style::status_as("■", &r.status)
            } else {
                strip_char(&r.status).to_string()
            }
        })
        .collect();
    let _ = write!(
        out,
        "Runs (oldest to newest; + completed, x failed, > running, / cancelled):\n  {}\n",
        if strip.is_empty() { "none" } else { &strip }
    );
    let _ = writeln!(
        out,
        "Last 30 days: {} runs, {} completed, {} failed, {} cancelled; {} running now",
        runs.total_30d, runs.completed_30d, runs.failed_30d, runs.cancelled_30d, runs.running
    );
    success(&mut out, runs, graphic);
    let _ = writeln!(
        out,
        "Duration: p50 {}, p95 {}",
        or_dash(duration(runs.p50_seconds)),
        or_dash(duration(runs.p95_seconds))
    );
    let _ = writeln!(
        out,
        "Last success: {}",
        runs.last_success.clone().unwrap_or_else(|| "none".into())
    );
    failing_and_triggers(&mut out, health);
    out
}

/// The success-rate lines: bars when colored, percentages otherwise.
fn success(out: &mut String, runs: &RunStats, graphic: bool) {
    if graphic {
        for (label, rate) in [
            ("7 days ", runs.success_rate_7d),
            ("30 days", runs.success_rate_30d),
        ] {
            let bar = rate.map_or("░".repeat(20), |r| crate::style::share_bar(r, 20));
            let word = match rate {
                Some(r) if r >= 0.999 => "completed",
                Some(r) if r >= 0.9 => "running",
                Some(_) => "failed",
                None => "",
            };
            let _ = writeln!(
                out,
                "Success {label} {} {}",
                crate::style::status_as(&bar, word),
                percent(rate)
            );
        }
    } else {
        let _ = writeln!(
            out,
            "Success: {} over 7 days, {} over 30 days",
            percent(runs.success_rate_7d),
            percent(runs.success_rate_30d)
        );
    }
}

/// The failing blocks of 30 days and the triggers, a line each.
fn failing_and_triggers(out: &mut String, health: &Health) {
    out.push_str("\nFailing blocks (30 days):\n");
    if health.failing_blocks.is_empty() {
        out.push_str("  none\n");
    }
    for block in &health.failing_blocks {
        let _ = writeln!(
            out,
            "  {} failed {} time{}, last in run {} ({})",
            block.block,
            block.failures_30d,
            if block.failures_30d == 1 { "" } else { "s" },
            block.run_id,
            block.last_failed_at.clone().unwrap_or_default()
        );
        if let Some(error) = &block.last_error {
            let _ = writeln!(out, "    {error}");
        }
    }
    out.push_str("\nTriggers:\n");
    if health.triggers.is_empty() {
        out.push_str("  none\n");
    }
    for trigger in &health.triggers {
        let _ = writeln!(
            out,
            "  {} ({}, {}, {}){}",
            trigger.name.clone().unwrap_or_default(),
            trigger.kind,
            trigger.schedule.clone().unwrap_or_else(|| "-".into()),
            trigger.status,
            trigger
                .next_run
                .as_ref()
                .map(|n| format!(", next {n}"))
                .unwrap_or_default()
        );
    }
}

/// What to do next, by state: the commands that answer the next question.
pub fn next_steps(health: &Health, project: &str) -> Vec<String> {
    let pipeline = &health.pipeline;
    let mut steps = Vec::new();
    match health.state.as_str() {
        "failing" | "degraded" => {
            if let Some(block) = health.failing_blocks.first().filter(|b| b.command_line) {
                // mage run printed its logs to a terminal; the record keeps the error.
                steps.push(format!(
                    "See the error of run {run}: mage runs show {project} {run}",
                    run = block.run_id
                ));
                steps.push(format!(
                    "After a fix, run it again: mage run {project} {pipeline}"
                ));
            } else if let Some(block) = health.failing_blocks.first() {
                steps.push(format!(
                    "See the errors of run {run}: mage logs {project} {run} --level error",
                    run = block.run_id
                ));
                steps.push(format!(
                    "After a fix, run its failed blocks again: mage runs retry {project} {}",
                    block.run_id
                ));
            }
            for trigger in health.triggers.iter().filter(|t| {
                t.status == "active" && triggers::settings_problem(t.settings.as_deref()).is_some()
            }) {
                let name = trigger.name.clone().unwrap_or_default();
                let id = trigger.id;
                steps.push(if trigger.in_code {
                    format!(
                        "Fix the settings of trigger {name} (id {id}) in \
                         {project}/pipelines/{pipeline}/triggers.yaml"
                    )
                } else {
                    format!(
                        "Fix the settings of trigger {name} (id {id}) on its page in the \
                         editor, or with PUT /api/pipeline_schedules/{id}"
                    )
                });
            }
            if health.reasons.iter().any(|r| r.contains("two intervals")) {
                steps.push(
                    "A trigger is late: is the server's scheduler running? Triggers start runs \
                     only while it runs."
                        .into(),
                );
            }
            steps.push(format!(
                "The runs: mage runs list {project} --pipeline {pipeline}"
            ));
        }
        "no_runs" => {
            steps.push(format!("Run it: mage run {project} {pipeline}"));
            steps.push(format!(
                "Or turn a trigger on: mage triggers list {project} --pipeline {pipeline}"
            ));
        }
        _ => {}
    }
    steps
}

fn or_dash(text: String) -> String {
    if text.is_empty() { "-".into() } else { text }
}

fn exit_code(health: &Health) -> i32 {
    if matches!(health.state.as_str(), "failing" | "degraded") {
        3
    } else {
        0
    }
}

pub fn health(args: &Args) -> Result<String, Outcome> {
    if args.positional_count() != 2 {
        return Err(Outcome::Python("the arguments".into()));
    }
    let project = crate::open_project(args.positional(0))?;
    let pipeline = args.positional(1).to_string();
    if !project.path.join("pipelines").join(&pipeline).is_dir() {
        let names: Vec<String> = std::fs::read_dir(project.path.join("pipelines"))
            .map(|entries| {
                entries
                    .filter_map(std::result::Result::ok)
                    .filter(|e| e.path().is_dir())
                    .map(|e| e.file_name().to_string_lossy().to_string())
                    .collect()
            })
            .unwrap_or_default();
        let close = crate::style::close_names(&pipeline, &names);
        let suggestion = if close.is_empty() {
            format!(" The project has {} pipelines in pipelines/.", names.len())
        } else {
            format!(" Did you mean: {}?", close.join(", "))
        };
        return Err(fail(
            4,
            &format!(
                "No pipeline {pipeline} in {}.{suggestion}",
                project.path.display()
            ),
        ));
    }
    let mut connection =
        db::connect(&project.database).map_err(|e| fail(1, &format!("mage health: {e}")))?;
    let once = args.flag("--once") || !io::stdout().is_terminal();
    if args.flag("--json") || once {
        let health = collect(&mut connection, &project, &pipeline, Utc::now())?;
        let out = if args.flag("--json") {
            serde_json::to_string_pretty(&health).expect("health serializes") + "\n"
        } else {
            let mut out = text(&health);
            let steps = next_steps(&health, args.positional(0));
            if !steps.is_empty() {
                out.push_str("\nNext:\n");
                for step in steps {
                    let _ = writeln!(out, "  {step}");
                }
            }
            out
        };
        crate::print(&out);
        return Err(Outcome::Exit(exit_code(&health)));
    }
    crate::tui::run(&mut connection, &project, &pipeline, args.flag("--light"))
        .map_err(|e| fail(1, &format!("mage health: {e}")))?;
    Ok(String::new())
}

pub fn refresh_every() -> StdDuration {
    REFRESH
}

pub fn elapsed_text(since: Instant) -> String {
    format!("{}s ago", since.elapsed().as_secs())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn row(id: i64, status: &str, days_ago: i64, seconds: Option<i64>) -> RunRow {
        let now = Utc::now();
        RunRow {
            id,
            status: status.into(),
            created: Some(now - Duration::days(days_ago)),
            execution: Some(now - Duration::days(days_ago)),
            seconds,
            completed: Some(now - Duration::days(days_ago)),
            schedule_id: None,
        }
    }

    #[test]
    fn percentiles_by_nearest_rank() {
        assert_eq!(percentile(&[], 50), None);
        assert_eq!(percentile(&[5], 95), Some(5));
        let values: Vec<i64> = (1..=100).collect();
        assert_eq!(percentile(&values, 50), Some(50));
        assert_eq!(percentile(&values, 95), Some(95));
    }

    #[test]
    fn the_rules() {
        let now = Utc::now();
        assert_eq!(judge(&[], &[], now).0, "no_runs");
        let failing = [row(3, "failed", 0, None), row(2, "completed", 1, Some(10))];
        assert_eq!(judge(&failing, &[], now).0, "failing");
        // A running run does not hide that the newest finished one failed.
        let running = [row(4, "running", 0, None), row(3, "failed", 0, None)];
        assert_eq!(judge(&running, &[], now).0, "failing");
        let recovered = [row(5, "completed", 0, Some(9)), row(4, "failed", 2, None)];
        let (state, reasons) = judge(&recovered, &[], now);
        assert_eq!(state, "degraded");
        assert_eq!(reasons, ["1 run failed in the last 7 days."]);
        let fine = [row(6, "completed", 0, Some(9)), row(5, "failed", 9, None)];
        assert_eq!(judge(&fine, &[], now).0, "healthy");
    }

    #[test]
    fn stats_count_the_window() {
        let now = Utc::now();
        let rows = [
            row(4, "completed", 0, Some(10)),
            row(3, "failed", 3, None),
            row(2, "completed", 10, Some(30)),
            row(1, "cancelled", 40, None),
        ];
        let stats = stats(&rows, now);
        assert_eq!(
            (stats.total_30d, stats.completed_30d, stats.failed_30d),
            (3, 2, 1)
        );
        assert_eq!(stats.success_rate_7d, Some(0.5));
        assert_eq!(stats.success_rate_30d, Some(0.667));
        assert_eq!((stats.p50_seconds, stats.p95_seconds), (Some(10), Some(30)));
        assert_eq!(stats.last.len(), 4);
    }
}
