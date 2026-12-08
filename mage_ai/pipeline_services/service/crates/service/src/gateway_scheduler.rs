//! The scheduler's decisions in shadow (ROADMAP P3, scheduler ownership): every few seconds
//! the gateway works out, for each active trigger of the project, the execution date the
//! scheduler should have a run for (`PipelineSchedule.should_schedule`'s clock rules), and
//! checks that the run appears. A run that has not appeared after the grace period counts as
//! missing; a trigger with a landing time has until the landing time, before which the
//! scheduler starts its run. The scheduler keeps its authority; this only counts and reports, at
//! /__gateway/shadow under `scheduler`.

use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::path::Path;
use std::sync::Mutex;

use chrono::{DateTime, Utc};
use serde_json::{Value, json};

use crate::gateway_schedules::{clock_execution_date, landing_execution_date, truthy};
use crate::gateway_shadow::{Metadata, Raw, read_rows};

const RECENT: usize = 20;

#[derive(Debug, Default, Clone, Copy, serde::Serialize)]
pub(crate) struct Counts {
    /// Execution dates whose run appeared.
    pub on_time: u64,
    /// Execution dates whose run had not appeared after the grace period.
    pub missing: u64,
    /// Execution dates with more than one run: the scheduler started one twice.
    pub duplicates: u64,
    /// Ticks that could not read the database.
    pub failed: u64,
}

struct Pending {
    schedule: i64,
    pipeline: String,
    execution: DateTime<Utc>,
    /// When the run must exist, before the grace period: when the execution date was seen,
    /// or a landing time, before which the scheduler starts its run.
    due: DateTime<Utc>,
    /// An @once trigger: any run of it counts, whatever its execution date (the time the
    /// scheduler started it).
    once: bool,
}

#[derive(Default)]
struct State {
    /// The last execution date taken in, per trigger: each is checked once.
    last: BTreeMap<i64, DateTime<Utc>>,
    pending: Vec<Pending>,
    counts: Counts,
    /// Triggers whose schedule the gateway does not evaluate (landing times, cron forms
    /// it does not read).
    unsupported: BTreeSet<i64>,
    recent: VecDeque<Value>,
    duplicates: VecDeque<Value>,
}

pub(crate) struct SchedulerShadow {
    grace: chrono::Duration,
    state: Mutex<State>,
}

/// A trigger as the scheduler reads it.
#[derive(Debug, Clone)]
pub(crate) struct Trigger {
    pub id: i64,
    pub pipeline_uuid: String,
    /// Stored by member name: TIME, API, EVENT, `AFTER_RUN`.
    pub schedule_type: String,
    pub interval: Option<String>,
    pub start_time: Option<DateTime<Utc>>,
    pub settings: Value,
    pub last_enabled_at: Option<DateTime<Utc>>,
}

/// An execution date and when its run must exist by.
pub(crate) type Due = (DateTime<Utc>, DateTime<Utc>);

/// The execution date the scheduler should have a run for at `now` and when the run must
/// exist by, None when it starts none (`should_schedule` without the pipeline's state); an
/// error for a trigger the gateway does not evaluate.
pub(crate) fn due(trigger: &Trigger, now: DateTime<Utc>) -> Result<Option<Due>, String> {
    // After-run triggers start runs when another pipeline's run ends.
    if trigger.schedule_type == "AFTER_RUN" {
        return Ok(None);
    }
    let interval = trigger.interval.as_deref().unwrap_or_default();
    let presets = ["@hourly", "@daily", "@weekly", "@monthly"];
    let landing = trigger.schedule_type == "TIME"
        && presets.contains(&interval)
        && truthy(
            trigger
                .settings
                .get("landing_time_enabled")
                .unwrap_or(&Value::Null),
        );
    // A landing time is the time the run must finish by: the scheduler starts it ahead by
    // the runs' average duration (or at once without one), so it exists by the landing time.
    let (execution, deadline) = if let (true, Some(start)) = (landing, trigger.start_time) {
        let Some(execution) = landing_execution_date(interval, start, now)? else {
            return Ok(None);
        };
        (execution, Some(execution))
    } else {
        if let Some(start) = trigger.start_time
            && now < start
        {
            return Ok(None);
        }
        let Some(execution) = clock_execution_date(trigger.interval.as_deref(), now)? else {
            return Ok(None);
        };
        (execution, None)
    };
    if let Some(start) = trigger.start_time
        && execution < start
    {
        return Ok(None);
    }
    // A trigger enabled after the execution date starts no run for it, unless its settings
    // ask for an initial run.
    let initial = truthy(
        trigger
            .settings
            .get("create_initial_pipeline_run")
            .unwrap_or(&Value::Null),
    );
    if let Some(enabled) = trigger.last_enabled_at
        && !initial
        && execution < enabled
    {
        return Ok(None);
    }
    Ok(Some((execution, deadline.map_or(now, |d| d.max(now)))))
}

/// Whether the scheduler should start the one run of an @once trigger now
/// (`should_schedule`'s ONCE branch without its run count).
pub(crate) fn once_due(trigger: &Trigger, now: DateTime<Utc>) -> bool {
    trigger.interval.as_deref() == Some("@once")
        && trigger.schedule_type != "AFTER_RUN"
        && trigger.start_time.is_none_or(|start| start <= now)
}

/// The runs of a trigger, of one execution date or all.
async fn run_count(
    metadata: &Metadata,
    schedule: i64,
    execution: Option<DateTime<Utc>>,
) -> Result<i64, String> {
    let rows = match execution {
        Some(at) => {
            read_rows(
                metadata,
                "SELECT count(*) FROM pipeline_run WHERE pipeline_schedule_id = {1} \
                 AND execution_date = {2}",
                &[Raw::Int(schedule), execution_param(metadata, at)],
            )
            .await?
        }
        None => {
            read_rows(
                metadata,
                "SELECT count(*) FROM pipeline_run WHERE pipeline_schedule_id = {1}",
                &[Raw::Int(schedule)],
            )
            .await?
        }
    };
    Ok(match rows.first().and_then(|r| r.first()) {
        Some(Raw::Int(n)) => *n,
        _ => 0,
    })
}

fn time(raw: &Raw) -> Option<DateTime<Utc>> {
    match raw {
        Raw::Time(at) => Some(*at),
        Raw::Text(text) => crate::gateway_auth::naive_utc(text),
        _ => None,
    }
}

/// An execution date as a query parameter, as SQLAlchemy stores it.
fn execution_param(metadata: &Metadata, at: DateTime<Utc>) -> Raw {
    match metadata {
        Metadata::Sqlite(_) => Raw::Text(at.format("%Y-%m-%d %H:%M:%S%.6f").to_string()),
        Metadata::Postgres(_) => Raw::Time(at),
    }
}

/// The project's active triggers, and the ones with a backfill, which the scheduler's loop
/// leaves out.
async fn read_triggers(
    metadata: &Metadata,
    repo_path: &Path,
) -> Result<(Vec<Trigger>, BTreeSet<i64>), String> {
    let (status, kind, settings) = match metadata {
        Metadata::Postgres(_) => (
            "CAST(status AS TEXT)",
            "CAST(schedule_type AS TEXT)",
            "CAST(settings AS TEXT)",
        ),
        Metadata::Sqlite(_) => ("status", "schedule_type", "settings"),
    };
    let rows = read_rows(
        metadata,
        &format!(
            "SELECT id, pipeline_uuid, {kind}, schedule_interval, start_time, {settings}, \
             last_enabled_at FROM pipeline_schedule WHERE {status} = 'ACTIVE' \
             AND (repo_path = {{1}} OR repo_path IS NULL)"
        ),
        &[Raw::Text(repo_path.display().to_string())],
    )
    .await?;
    let backfilled: BTreeSet<i64> = read_rows(
        metadata,
        "SELECT DISTINCT pipeline_schedule_id FROM backfill \
         WHERE pipeline_schedule_id IS NOT NULL",
        &[],
    )
    .await?
    .iter()
    .filter_map(|r| match r.first() {
        Some(Raw::Int(id)) => Some(*id),
        _ => None,
    })
    .collect();
    let triggers = rows
        .into_iter()
        .filter_map(|r| {
            let Raw::Int(id) = r[0] else { return None };
            let text = |raw: &Raw| match raw {
                Raw::Text(v) => Some(v.clone()),
                _ => None,
            };
            Some(Trigger {
                id,
                pipeline_uuid: text(&r[1]).unwrap_or_default(),
                schedule_type: text(&r[2]).unwrap_or_default().to_uppercase(),
                interval: text(&r[3]),
                start_time: time(&r[4]),
                settings: text(&r[5])
                    .and_then(|t| serde_json::from_str(&t).ok())
                    .unwrap_or(Value::Null),
                last_enabled_at: time(&r[6]),
            })
        })
        .collect();
    Ok((triggers, backfilled))
}

impl SchedulerShadow {
    pub(crate) fn new(grace: chrono::Duration) -> SchedulerShadow {
        SchedulerShadow {
            grace,
            state: Mutex::new(State::default()),
        }
    }

    fn state(&self) -> std::sync::MutexGuard<'_, State> {
        self.state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    /// One look at the triggers and their runs.
    pub(crate) async fn tick(
        &self,
        metadata: &Metadata,
        repo_path: &Path,
        now: DateTime<Utc>,
    ) -> Result<(), String> {
        let (triggers, backfilled) = read_triggers(metadata, repo_path).await?;
        let once = self.expect_runs(&triggers, &backfilled, repo_path, now);
        for trigger in once {
            self.expect_once(metadata, repo_path, &trigger, now).await?;
        }
        self.check_pending(metadata, now).await
    }

    /// Notes the run each trigger of the project's pipelines is due to start; the @once
    /// triggers not yet taken in, to check apart.
    fn expect_runs(
        &self,
        triggers: &[Trigger],
        backfilled: &BTreeSet<i64>,
        repo_path: &Path,
        now: DateTime<Utc>,
    ) -> Vec<Trigger> {
        let mut once = Vec::new();
        let mut state = self.state();
        for trigger in triggers {
            // The scheduler runs the project's pipelines only.
            let defined = repo_path
                .join("pipelines")
                .join(&trigger.pipeline_uuid)
                .join("metadata.yaml")
                .is_file();
            if !defined || backfilled.contains(&trigger.id) {
                continue;
            }
            if once_due(trigger, now) {
                once.push(trigger.clone());
                continue;
            }
            match due(trigger, now) {
                Err(_) => {
                    state.unsupported.insert(trigger.id);
                }
                Ok(None) => {}
                Ok(Some((execution, due))) => {
                    state.unsupported.remove(&trigger.id);
                    if state.last.get(&trigger.id) != Some(&execution) {
                        state.last.insert(trigger.id, execution);
                        state.pending.push(Pending {
                            schedule: trigger.id,
                            pipeline: trigger.pipeline_uuid.clone(),
                            execution,
                            due,
                            once: false,
                        });
                    }
                }
            }
        }
        once
    }

    /// An @once trigger, checked once: a run is expected when it had none.
    async fn expect_once(
        &self,
        metadata: &Metadata,
        repo_path: &Path,
        trigger: &Trigger,
        now: DateTime<Utc>,
    ) -> Result<(), String> {
        if self.state().last.contains_key(&trigger.id) {
            return Ok(());
        }
        // A streaming pipeline starts one run per executor.
        let streaming = crate::gateway_shadow::pipeline_config(repo_path, &trigger.pipeline_uuid)
            .is_some_and(|c| c.kind == "streaming");
        let runs = run_count(metadata, trigger.id, None).await?;
        let mut state = self.state();
        state.last.insert(trigger.id, DateTime::<Utc>::UNIX_EPOCH);
        if runs == 0 && !streaming {
            state.pending.push(Pending {
                schedule: trigger.id,
                pipeline: trigger.pipeline_uuid.clone(),
                execution: DateTime::<Utc>::UNIX_EPOCH,
                due: now,
                once: true,
            });
        }
        Ok(())
    }

    /// Looks for the runs expected: found ones count as on time, ones past the grace as
    /// missing, and more than one run for an execution date as duplicates.
    async fn check_pending(&self, metadata: &Metadata, now: DateTime<Utc>) -> Result<(), String> {
        let pending: Vec<(i64, DateTime<Utc>, bool)> = self
            .state()
            .pending
            .iter()
            .map(|p| (p.schedule, p.execution, p.once))
            .collect();
        let mut found = BTreeSet::new();
        let mut doubled = Vec::new();
        for (schedule, execution, once) in pending {
            let runs = run_count(metadata, schedule, (!once).then_some(execution)).await?;
            if runs >= 1 {
                found.insert((schedule, execution));
            }
            if runs > 1 && !once {
                doubled.push(json!({
                    "pipeline_schedule_id": schedule,
                    "execution_date": execution.to_rfc3339(),
                    "runs": runs,
                }));
            }
        }
        let mut state = self.state();
        let grace = self.grace;
        let mut missing = Vec::new();
        let mut on_time = 0;
        state.pending.retain(|p| {
            if found.contains(&(p.schedule, p.execution)) {
                on_time += 1;
                false
            } else if now - p.due > grace {
                missing.push(json!({
                    "pipeline_schedule_id": p.schedule,
                    "pipeline_uuid": p.pipeline,
                    "execution_date": (!p.once).then(|| p.execution.to_rfc3339()),
                    "once": p.once,
                }));
                false
            } else {
                true
            }
        });
        state.counts.on_time += on_time;
        state.counts.duplicates += doubled.len() as u64;
        for difference in doubled {
            crate::log::warn(&format!(
                "Gateway scheduler shadow: more than one run for {difference}"
            ));
            if state.duplicates.len() == RECENT {
                state.duplicates.pop_front();
            }
            state.duplicates.push_back(difference);
        }
        state.counts.missing += missing.len() as u64;
        for difference in missing {
            crate::log::warn(&format!(
                "Gateway scheduler shadow: no run for {difference} after {} s",
                grace.num_seconds()
            ));
            if state.recent.len() == RECENT {
                state.recent.pop_front();
            }
            state.recent.push_back(difference);
        }
        Ok(())
    }

    pub(crate) fn failed(&self) {
        self.state().counts.failed += 1;
    }

    pub(crate) fn report(&self) -> Value {
        let state = self.state();
        json!({
            "counts": state.counts,
            "pending": state.pending.len(),
            "unsupported_triggers": state.unsupported.len(),
            "grace_seconds": self.grace.num_seconds(),
            "recent_missing": state.recent.iter().cloned().collect::<Vec<_>>(),
            "recent_duplicates": state.duplicates.iter().cloned().collect::<Vec<_>>(),
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn utc(text: &str) -> DateTime<Utc> {
        DateTime::parse_from_rfc3339(text).unwrap().to_utc()
    }

    fn trigger(interval: &str) -> Trigger {
        Trigger {
            id: 1,
            pipeline_uuid: "p".into(),
            schedule_type: "TIME".into(),
            interval: Some(interval.into()),
            start_time: None,
            settings: Value::Null,
            last_enabled_at: None,
        }
    }

    #[test]
    fn the_execution_date_due_follows_should_schedule() {
        let now = utc("2026-10-22T06:10:15Z");
        assert_eq!(
            due(&trigger("@hourly"), now),
            Ok(Some((utc("2026-10-22T06:00:00Z"), now)))
        );
        assert_eq!(
            due(&trigger("*/15 * * * *"), now),
            Ok(Some((utc("2026-10-22T06:00:00Z"), now)))
        );
        assert_eq!(due(&trigger("@once"), now), Ok(None));
        assert_eq!(due(&trigger(""), now), Ok(None));
        // API triggers with an interval are scheduled too; after-run ones never.
        let api = Trigger {
            schedule_type: "API".into(),
            ..trigger("@daily")
        };
        assert_eq!(due(&api, now), Ok(Some((utc("2026-10-22T00:00:00Z"), now))));
        let after = Trigger {
            schedule_type: "AFTER_RUN".into(),
            ..trigger("@daily")
        };
        assert_eq!(due(&after, now), Ok(None));
        // Not before the start time, nor an execution date before it.
        let ahead = Trigger {
            start_time: Some(utc("2026-10-22T07:00:00Z")),
            ..trigger("@hourly")
        };
        assert_eq!(due(&ahead, now), Ok(None));
        let mid = Trigger {
            start_time: Some(utc("2026-10-22T06:05:00Z")),
            ..trigger("@hourly")
        };
        assert_eq!(due(&mid, now), Ok(None));
        // Enabled after the execution date: no initial run unless asked for.
        let enabled = Trigger {
            last_enabled_at: Some(utc("2026-10-22T06:01:00Z")),
            ..trigger("@hourly")
        };
        assert_eq!(due(&enabled, now), Ok(None));
        let initial = Trigger {
            settings: json!({"create_initial_pipeline_run": true}),
            ..enabled
        };
        assert_eq!(
            due(&initial, now),
            Ok(Some((utc("2026-10-22T06:00:00Z"), now)))
        );
        // A landing time: today's, which the run must exist by; one passed, by now.
        let landing = Trigger {
            settings: json!({"landing_time_enabled": true}),
            start_time: Some(utc("2026-01-01T22:25:00Z")),
            ..trigger("@daily")
        };
        let at = utc("2026-10-22T22:25:00Z");
        assert_eq!(due(&landing, now), Ok(Some((at, at))));
        let later = utc("2026-10-22T23:00:00Z");
        assert_eq!(due(&landing, later), Ok(Some((at, later))));
        // Without a start time a landing time changes nothing.
        let unanchored = Trigger {
            start_time: None,
            ..landing
        };
        assert_eq!(
            due(&unanchored, now),
            Ok(Some((utc("2026-10-22T00:00:00Z"), now)))
        );
        // Cron forms the gateway does not read.
        assert!(due(&trigger("0 0 L * *"), now).is_err());
    }

    #[tokio::test]
    async fn an_once_trigger_without_runs_gets_one() {
        let dir = tempfile::tempdir().unwrap();
        let db = dir.path().join("mage.db");
        let repo = dir.path().join("repo");
        std::fs::create_dir_all(repo.join("pipelines/p")).unwrap();
        std::fs::write(repo.join("pipelines/p/metadata.yaml"), "blocks: []\n").unwrap();
        let connection = rusqlite::Connection::open(&db).unwrap();
        connection
            .execute_batch(
                "CREATE TABLE pipeline_schedule (id INTEGER, pipeline_uuid TEXT, schedule_type TEXT, \
                 schedule_interval TEXT, start_time TEXT, settings TEXT, last_enabled_at TEXT, \
                 status TEXT, repo_path TEXT);
                 CREATE TABLE backfill (pipeline_schedule_id INTEGER);
                 CREATE TABLE pipeline_run (id INTEGER, pipeline_schedule_id INTEGER, execution_date TEXT);
                 INSERT INTO pipeline_schedule VALUES (1, 'p', 'TIME', '@once', NULL, '{}', NULL, 'ACTIVE', NULL);
                 INSERT INTO pipeline_schedule VALUES (2, 'p', 'TIME', '@once', NULL, '{}', NULL, 'ACTIVE', NULL);
                 INSERT INTO pipeline_schedule VALUES (3, 'p', 'TIME', '@once', NULL, '{}', NULL, 'ACTIVE', NULL);
                 INSERT INTO pipeline_run VALUES (1, 3, '2026-01-01 00:00:00.000000');",
            )
            .unwrap();
        let metadata = Metadata::Sqlite(db.clone());
        let shadow = SchedulerShadow::new(chrono::Duration::seconds(120));
        let now = utc("2026-10-22T06:10:15Z");
        shadow.tick(&metadata, &repo, now).await.unwrap();
        // Triggers 1 and 2 have no run; 3 ran before and is not checked.
        assert_eq!(shadow.report()["pending"], 2);
        connection
            .execute(
                "INSERT INTO pipeline_run VALUES (2, 1, '2026-10-22 06:10:20.000000')",
                [],
            )
            .unwrap();
        shadow
            .tick(&metadata, &repo, now + chrono::Duration::seconds(150))
            .await
            .unwrap();
        let report = shadow.report();
        assert_eq!(report["counts"]["on_time"], 1);
        assert_eq!(report["counts"]["missing"], 1);
        assert_eq!(report["recent_missing"][0]["pipeline_schedule_id"], 2);
        assert_eq!(report["recent_missing"][0]["once"], true);
        // Each is checked once.
        shadow
            .tick(&metadata, &repo, now + chrono::Duration::seconds(300))
            .await
            .unwrap();
        assert_eq!(shadow.report()["pending"], 0);
    }

    #[tokio::test]
    async fn runs_are_on_time_or_missing_after_the_grace_period() {
        let dir = tempfile::tempdir().unwrap();
        let db = dir.path().join("mage.db");
        let repo = dir.path().join("repo");
        for p in ["on_time", "forgotten"] {
            std::fs::create_dir_all(repo.join("pipelines").join(p)).unwrap();
            std::fs::write(
                repo.join("pipelines").join(p).join("metadata.yaml"),
                "blocks: []\n",
            )
            .unwrap();
        }
        let connection = rusqlite::Connection::open(&db).unwrap();
        connection
            .execute_batch(&format!(
                "CREATE TABLE pipeline_schedule (id INTEGER, pipeline_uuid TEXT, schedule_type TEXT, \
                 schedule_interval TEXT, start_time TEXT, settings TEXT, last_enabled_at TEXT, \
                 status TEXT, repo_path TEXT);
                 CREATE TABLE backfill (pipeline_schedule_id INTEGER);
                 CREATE TABLE pipeline_run (id INTEGER, pipeline_schedule_id INTEGER, execution_date TEXT);
                 INSERT INTO pipeline_schedule VALUES (1, 'on_time', 'TIME', '@hourly', NULL, '{{}}', NULL, 'ACTIVE', '{repo}');
                 INSERT INTO pipeline_schedule VALUES (2, 'forgotten', 'TIME', '@hourly', NULL, '{{}}', NULL, 'ACTIVE', NULL);
                 INSERT INTO pipeline_schedule VALUES (3, 'on_time', 'TIME', '@hourly', NULL, '{{}}', NULL, 'INACTIVE', NULL);
                 INSERT INTO pipeline_schedule VALUES (4, 'gone', 'TIME', '@hourly', NULL, '{{}}', NULL, 'ACTIVE', NULL);
                 INSERT INTO pipeline_run VALUES (1, 1, '2026-10-22 06:00:00.000000');
                 INSERT INTO pipeline_schedule VALUES (5, 'on_time', 'API', '@hourly', NULL, '{{}}', NULL, 'ACTIVE', NULL);
                 INSERT INTO pipeline_run VALUES (2, 5, '2026-10-22 06:00:00.000000');
                 INSERT INTO pipeline_run VALUES (3, 5, '2026-10-22 06:00:00.000000');",
                repo = repo.display()
            ))
            .unwrap();
        let metadata = Metadata::Sqlite(db.clone());
        let shadow = SchedulerShadow::new(chrono::Duration::seconds(120));
        let now = utc("2026-10-22T06:10:15Z");
        shadow.tick(&metadata, &repo, now).await.unwrap();
        let report = shadow.report();
        assert_eq!(report["counts"]["on_time"], 2);
        assert_eq!(report["counts"]["duplicates"], 1);
        assert_eq!(report["recent_duplicates"][0]["pipeline_schedule_id"], 5);
        assert_eq!(report["pending"], 1);
        // Within the grace period nothing is missing; after it, the forgotten trigger is.
        shadow
            .tick(&metadata, &repo, now + chrono::Duration::seconds(60))
            .await
            .unwrap();
        assert_eq!(shadow.report()["counts"]["missing"], 0);
        shadow
            .tick(&metadata, &repo, now + chrono::Duration::seconds(150))
            .await
            .unwrap();
        let report = shadow.report();
        assert_eq!(report["counts"]["missing"], 1);
        assert_eq!(report["recent_missing"][0]["pipeline_uuid"], "forgotten");
        // The same execution date is not checked twice; the next hour's is.
        shadow
            .tick(&metadata, &repo, utc("2026-10-22T07:00:30Z"))
            .await
            .unwrap();
        assert_eq!(shadow.report()["pending"], 3);
    }
}
