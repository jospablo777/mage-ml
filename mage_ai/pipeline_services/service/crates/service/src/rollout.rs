//! Rollouts (ROLLOUTS.md): a model's challenger answers a growing share of keyed rows while
//! its gates pass, and none when one fails. The Python workers split the rows
//! (models.predict) by the share in `<data>/rollouts/<model>.json`; this module owns that
//! file. Every tick it reads the serve and row records the workers wrote since the step
//! began (`<data>/shadow/<model>/<challenger>/<day>.jsonl`), checks the gates, and moves the
//! rollout on, back to zero, or to its end.
//!
//! The decision is a pure function of the settings, the state and the step's statistics,
//! so each gate and transition is tested without a service.

use std::io::BufRead;
use std::path::{Path, PathBuf};
use std::sync::Mutex;

use chrono::{DateTime, Utc};
use mage_service_core::manifest::{Model, Rollout};
use serde::{Deserialize, Serialize};
use serde_json::Value;

/// Changes to the state files, from the loop and the API, one at a time.
static WRITING: Mutex<()> = Mutex::new(());
/// Changes a state file keeps, newest last.
const HISTORY: usize = 50;

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum Status {
    /// Moving through its steps.
    Canary,
    /// At its last step with `promote: manual` (an A/B test): held until someone decides.
    Holding,
    /// The challenger answers every keyed row.
    Promoted,
    /// A gate failed or someone rolled it back: the champion answers every row.
    RolledBack,
    /// Held at its share; the gates are not checked.
    Paused,
}

impl Status {
    pub fn as_str(self) -> &'static str {
        match self {
            Status::Canary => "canary",
            Status::Holding => "holding",
            Status::Promoted => "promoted",
            Status::RolledBack => "rolled_back",
            Status::Paused => "paused",
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct Change {
    pub at: DateTime<Utc>,
    pub status: Status,
    pub step: usize,
    pub share: f64,
    #[serde(default)]
    pub reason: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct State {
    pub challenger: String,
    pub share: f64,
    pub status: Status,
    pub step: usize,
    pub step_started_at: DateTime<Utc>,
    #[serde(default)]
    pub reason: Option<String>,
    #[serde(default)]
    pub history: Vec<Change>,
}

impl State {
    fn change(
        mut self,
        status: Status,
        step: usize,
        share: f64,
        reason: Option<String>,
        now: DateTime<Utc>,
    ) -> State {
        self.status = status;
        self.step = step;
        self.share = share;
        // A step that starts or resumes counts its records from now; a rollout that stops
        // keeps the step's records, the ones that decided it.
        if status == Status::Canary {
            self.step_started_at = now;
        }
        self.reason.clone_from(&reason);
        self.history.push(Change {
            at: now,
            status,
            step,
            share,
            reason,
        });
        if self.history.len() > HISTORY {
            let extra = self.history.len() - HISTORY;
            self.history.drain(..extra);
        }
        self
    }
}

/// The step's statistics, from the records written since it began.
#[derive(Debug, Default, Clone, Serialize, PartialEq)]
pub struct StepStats {
    pub calls: u64,
    /// Rows the challenger answered.
    pub served_rows: u64,
    /// Rows the challenger failed on, answered by the champion.
    pub fallback_rows: u64,
    /// Rows without a key, always the champion's.
    pub unkeyed_rows: u64,
    pub error_rate: Option<f64>,
    /// Milliseconds per row, 95th percentile over calls.
    pub challenger_ms_p95: Option<f64>,
    pub champion_ms_p95: Option<f64>,
    /// Rows both models scored (the shadow sample), and how they compared.
    pub compared_rows: u64,
    pub agreement: Option<f64>,
    pub mean_abs_diff: Option<f64>,
    pub last_error: Option<String>,
    /// Replicas whose records these are: 1, or each one's when they share the rollout.
    pub replicas: u64,
}

impl StepStats {
    /// Rows the step has seen for its gates: served, or failed and fallen back.
    pub fn seen(&self) -> u64 {
        self.served_rows + self.fallback_rows
    }
}

#[derive(Debug, Clone, PartialEq)]
pub enum Decision {
    /// Nothing to do yet, and why.
    Wait(String),
    /// The next step.
    Advance,
    /// The last step held: promote, or hold for a person (`promote: manual`).
    Finish,
    /// A gate failed.
    Rollback(String),
}

/// The state a rollout starts from, or keeps: a new export's challenger starts over.
pub fn initial(rollout: &Rollout, existing: Option<State>, now: DateTime<Utc>) -> State {
    if let Some(state) = existing
        && state.challenger == rollout.challenger
        && state.step < rollout.steps.len()
    {
        return state;
    }
    let share = rollout.steps.first().copied().unwrap_or(0.0);
    State {
        challenger: rollout.challenger.clone(),
        share: 0.0,
        status: Status::Canary,
        step: 0,
        step_started_at: now,
        reason: None,
        history: Vec::new(),
    }
    .change(Status::Canary, 0, share, Some("started".into()), now)
}

fn percent(value: f64) -> String {
    let value = value * 100.0;
    #[allow(clippy::float_cmp, reason = "whether the value is whole")]
    if value >= 10.0 || value == value.round() {
        format!("{value:.0} %")
    } else {
        format!("{value:.1} %")
    }
}

/// The first gate the step fails, or why it cannot tell yet.
fn gates(rollout: &Rollout, stats: &StepStats) -> Result<(), Result<String, String>> {
    let gates = &rollout.gates;
    if let (Some(limit), Some(rate)) = (gates.max_error_rate, stats.error_rate)
        && rate > limit
    {
        return Err(Ok(format!(
            "the challenger failed on {} of rows (at most {}){}",
            percent(rate),
            percent(limit),
            stats
                .last_error
                .as_deref()
                .map(|e| format!(": {e}"))
                .unwrap_or_default()
        )));
    }
    if let Some(ratio) = gates.max_latency_ratio
        && let (Some(theirs), Some(ours)) = (stats.challenger_ms_p95, stats.champion_ms_p95)
        && ours > 0.0
        && theirs > ratio * ours
    {
        return Err(Ok(format!(
            "p95 time per row {theirs:.3} ms, {:.1} times the champion's {ours:.3} ms (at \
             most {ratio})",
            theirs / ours
        )));
    }
    if let Some(limit) = gates.min_agreement {
        match stats.agreement {
            None => return Err(Err("no rows compared yet for min_agreement".into())),
            Some(agreement) if agreement < limit => {
                return Err(Ok(format!(
                    "it agreed with the champion on {} of rows (at least {})",
                    percent(agreement),
                    percent(limit)
                )));
            }
            _ => {}
        }
    }
    if let Some(limit) = gates.max_mean_diff {
        match stats.mean_abs_diff {
            None => return Err(Err("no rows compared yet for max_mean_diff".into())),
            Some(diff) if diff > limit => {
                return Err(Ok(format!(
                    "its scores differ from the champion's by {diff:.4} on average (at most \
                     {limit})"
                )));
            }
            _ => {}
        }
    }
    Ok(())
}

/// What the rollout does now (see the module's docstring).
pub fn decide(rollout: &Rollout, state: &State, stats: &StepStats, now: DateTime<Utc>) -> Decision {
    if state.status != Status::Canary {
        return Decision::Wait(state.status.as_str().to_string());
    }
    if stats.seen() < rollout.min_rows {
        return Decision::Wait(format!(
            "{} of the {} rows the step needs",
            stats.seen(),
            rollout.min_rows
        ));
    }
    match gates(rollout, stats) {
        Err(Ok(failure)) => return Decision::Rollback(failure),
        Err(Err(waiting)) => return Decision::Wait(waiting),
        Ok(()) => {}
    }
    let held = (now - state.step_started_at).num_milliseconds() as f64 / 1000.0;
    if held < rollout.hold_seconds {
        return Decision::Wait(format!(
            "gates pass; held {held:.0} s of {:.0} s",
            rollout.hold_seconds
        ));
    }
    if state.step + 1 < rollout.steps.len() {
        Decision::Advance
    } else {
        Decision::Finish
    }
}

/// The state after a decision; None when nothing changes.
pub fn apply(
    rollout: &Rollout,
    state: &State,
    decision: &Decision,
    now: DateTime<Utc>,
) -> Option<State> {
    let state = state.clone();
    match decision {
        Decision::Wait(_) => None,
        Decision::Advance => {
            let step = state.step + 1;
            let share = rollout.steps[step];
            Some(state.change(
                Status::Canary,
                step,
                share,
                Some("gates passed".into()),
                now,
            ))
        }
        Decision::Finish => {
            let (step, share) = (state.step, state.share);
            Some(if rollout.promote == "manual" {
                state.change(
                    Status::Holding,
                    step,
                    share,
                    Some("last step held; waiting for a decision".into()),
                    now,
                )
            } else {
                state.change(
                    Status::Promoted,
                    step,
                    share,
                    Some("every step passed".into()),
                    now,
                )
            })
        }
        Decision::Rollback(reason) => {
            let step = state.step;
            Some(state.change(Status::RolledBack, step, 0.0, Some(reason.clone()), now))
        }
    }
}

/// A person's action from the API: pause, resume, promote or rollback.
pub fn act(state: &State, action: &str, who: &str, now: DateTime<Utc>) -> Result<State, String> {
    let state = state.clone();
    let reason = Some(format!("{action} by {who}"));
    let (step, share) = (state.step, state.share);
    match (action, state.status) {
        ("pause", Status::Canary | Status::Holding) => {
            Ok(state.change(Status::Paused, step, share, reason, now))
        }
        ("resume", Status::Paused) => Ok(state.change(Status::Canary, step, share, reason, now)),
        ("promote", Status::Canary | Status::Holding | Status::Paused) => {
            Ok(state.change(Status::Promoted, step, 1.0, reason, now))
        }
        ("rollback", Status::RolledBack) => Err("the rollout is already rolled back".into()),
        ("rollback", _) => Ok(state.change(Status::RolledBack, step, 0.0, reason, now)),
        ("pause" | "resume" | "promote", status) => {
            Err(format!("a {} rollout can't {action}", status.as_str()))
        }
        _ => Err(format!(
            "{action} is not a rollout action: pause, resume, promote or rollback"
        )),
    }
}

fn record_time(record: &Value) -> Option<DateTime<Utc>> {
    record["at"]
        .as_str()
        .and_then(|at| DateTime::parse_from_rfc3339(at).ok())
        .map(|at| at.with_timezone(&Utc))
}

fn p95(mut values: Vec<f64>) -> Option<f64> {
    if values.is_empty() {
        return None;
    }
    values.sort_by(f64::total_cmp);
    let rank = mage_num::f64_to_usize((0.95 * values.len() as f64).ceil()).clamp(1, values.len());
    Some(values[rank - 1])
}

/// Relative accuracy of the latency sketch: a quantile from it is within 0.5 % of the true
/// one.
const SKETCH_ACCURACY: f64 = 0.005;
/// Below this many milliseconds a row counts as zero.
const SKETCH_FLOOR: f64 = 1e-6;

fn sketch_gamma() -> f64 {
    (1.0 + SKETCH_ACCURACY) / (1.0 - SKETCH_ACCURACY)
}

/// Milliseconds per row of a step's calls. Exact within a replica; across replicas, merged
/// as counts in logarithmic buckets (a 95th percentile can't be merged from each replica's
/// own), within `SKETCH_ACCURACY`.
#[derive(Debug, Default, Clone, Serialize, Deserialize, PartialEq)]
pub struct Latencies {
    #[serde(skip)]
    values: Vec<f64>,
    buckets: std::collections::BTreeMap<i32, u64>,
}

impl Latencies {
    fn add(&mut self, ms: f64) {
        self.values.push(ms);
        let bucket = if ms < SKETCH_FLOOR {
            i32::MIN
        } else {
            mage_num::f64_to_i32((ms.ln() / sketch_gamma().ln()).ceil())
        };
        *self.buckets.entry(bucket).or_default() += 1;
    }

    /// Adds another replica's; the result is the sketch's.
    fn merge(&mut self, other: &Latencies) {
        self.values.clear();
        for (bucket, count) in &other.buckets {
            *self.buckets.entry(*bucket).or_default() += count;
        }
    }

    fn p95(&self) -> Option<f64> {
        if !self.values.is_empty() {
            return p95(self.values.clone());
        }
        let total: u64 = self.buckets.values().sum();
        if total == 0 {
            return None;
        }
        let rank = mage_num::f64_to_u64((0.95 * total as f64).ceil()).clamp(1, total);
        let mut seen = 0;
        for (bucket, count) in &self.buckets {
            seen += count;
            if seen >= rank {
                if *bucket == i32::MIN {
                    return Some(0.0);
                }
                // The middle of (gamma^(k-1), gamma^k], in relative terms.
                let gamma = sketch_gamma();
                return Some(2.0 * gamma.powi(*bucket) / (gamma + 1.0));
            }
        }
        None
    }
}

/// A step's counts, from one replica's records or merged from several (shared rollouts).
#[derive(Debug, Default, Clone, Serialize, Deserialize, PartialEq)]
pub struct Tally {
    pub calls: u64,
    pub served_rows: u64,
    pub fallback_rows: u64,
    pub unkeyed_rows: u64,
    pub last_error: Option<String>,
    pub challenger_ms: Latencies,
    pub champion_ms: Latencies,
    pub compared_rows: u64,
    pub agreed_rows: u64,
    pub diff_sum: f64,
    pub diff_count: u64,
    /// A compared pair was not two numbers: no mean difference.
    pub non_numeric: bool,
    /// Replicas merged into it; 1 for one's own.
    #[serde(default)]
    pub replicas: u64,
}

impl Tally {
    pub fn merge(&mut self, other: &Tally) {
        self.calls += other.calls;
        self.served_rows += other.served_rows;
        self.fallback_rows += other.fallback_rows;
        self.unkeyed_rows += other.unkeyed_rows;
        if other.last_error.is_some() {
            self.last_error.clone_from(&other.last_error);
        }
        self.challenger_ms.merge(&other.challenger_ms);
        self.champion_ms.merge(&other.champion_ms);
        self.compared_rows += other.compared_rows;
        self.agreed_rows += other.agreed_rows;
        self.diff_sum += other.diff_sum;
        self.diff_count += other.diff_count;
        self.non_numeric |= other.non_numeric;
        self.replicas += other.replicas;
    }

    pub fn stats(&self) -> StepStats {
        let mut stats = StepStats {
            calls: self.calls,
            served_rows: self.served_rows,
            fallback_rows: self.fallback_rows,
            unkeyed_rows: self.unkeyed_rows,
            challenger_ms_p95: self.challenger_ms.p95(),
            champion_ms_p95: self.champion_ms.p95(),
            compared_rows: self.compared_rows,
            last_error: self.last_error.clone(),
            replicas: self.replicas,
            ..StepStats::default()
        };
        if stats.seen() > 0 {
            stats.error_rate = Some(stats.fallback_rows as f64 / stats.seen() as f64);
        }
        if self.compared_rows > 0 {
            stats.agreement = Some(self.agreed_rows as f64 / self.compared_rows as f64);
            if !self.non_numeric && self.diff_count > 0 {
                stats.mean_abs_diff = Some(self.diff_sum / self.diff_count as f64);
            }
        }
        stats
    }
}

/// The step's statistics: the challenger's records written since `since`.
pub fn step_stats(
    shadow_dir: &Path,
    model: &str,
    challenger: &str,
    since: DateTime<Utc>,
) -> StepStats {
    step_tally(shadow_dir, model, challenger, since).stats()
}

/// The counts of the challenger's records written since `since`, on this replica.
pub fn step_tally(shadow_dir: &Path, model: &str, challenger: &str, since: DateTime<Utc>) -> Tally {
    let folder = shadow_dir.join(model).join(challenger);
    let first_day = since.date_naive();
    let mut files: Vec<PathBuf> = std::fs::read_dir(&folder)
        .into_iter()
        .flatten()
        .filter_map(Result::ok)
        .map(|e| e.path())
        .filter(|p| {
            p.file_stem()
                .and_then(|s| s.to_str())
                .and_then(|s| chrono::NaiveDate::parse_from_str(s, "%Y-%m-%d").ok())
                .is_some_and(|day| day >= first_day)
        })
        .collect();
    files.sort();
    let mut tally = Tally {
        replicas: 1,
        ..Tally::default()
    };
    for path in files {
        let Ok(file) = std::fs::File::open(&path) else {
            continue;
        };
        for line in std::io::BufReader::new(file).lines() {
            let Ok(line) = line else { break };
            let Ok(record) = serde_json::from_str::<Value>(&line) else {
                continue;
            };
            if record_time(&record).is_none_or(|at| at < since) {
                continue;
            }
            match record["kind"].as_str() {
                Some("serve") => {
                    tally.calls += 1;
                    let count = |key: &str| record[key].as_u64().unwrap_or(0);
                    tally.served_rows += count("challenger_rows");
                    tally.fallback_rows += count("fallback_rows");
                    tally.unkeyed_rows += count("unkeyed_rows");
                    if let Some(error) = record["error"].as_str() {
                        tally.last_error = Some(error.to_string());
                    }
                    if let (Some(ms), rows) =
                        (record["challenger_ms"].as_f64(), count("challenger_rows"))
                        && rows > 0
                    {
                        tally.challenger_ms.add(ms / rows as f64);
                    }
                    // The champion's own rows only: a call with a fallback timed both.
                    if let (Some(ms), rows) =
                        (record["champion_ms"].as_f64(), count("champion_rows"))
                        && rows > 0
                        && count("fallback_rows") == 0
                    {
                        tally.champion_ms.add(ms / rows as f64);
                    }
                }
                Some("row") => {
                    tally.compared_rows += 1;
                    let (mine, other) = (&record["champion"], &record["challenger"]);
                    if mine == other {
                        tally.agreed_rows += 1;
                    }
                    match (mine.as_f64(), other.as_f64()) {
                        (Some(a), Some(b)) if !tally.non_numeric => {
                            tally.diff_sum += (a - b).abs();
                            tally.diff_count += 1;
                        }
                        _ => tally.non_numeric = true,
                    }
                }
                _ => {}
            }
        }
    }
    tally
}

pub fn state_path(data_dir: &Path, model: &str) -> PathBuf {
    data_dir.join("rollouts").join(format!("{model}.json"))
}

pub fn read_state(data_dir: &Path, model: &str) -> Option<State> {
    let text = std::fs::read_to_string(state_path(data_dir, model)).ok()?;
    serde_json::from_str(&text).ok()
}

/// Replaces the state file whole, so a worker never reads half of it.
pub fn write_state(data_dir: &Path, model: &str, state: &State) -> Result<(), String> {
    let path = state_path(data_dir, model);
    let folder = path.parent().expect("a rollouts folder");
    std::fs::create_dir_all(folder).map_err(|e| format!("{}: {e}", folder.display()))?;
    let temporary = folder.join(format!(".{model}.json.tmp"));
    let text = serde_json::to_string_pretty(state).map_err(|e| e.to_string())?;
    // Synced before the rename, so a power loss leaves the old state or the new one.
    std::fs::File::create(&temporary)
        .and_then(|mut file| {
            use std::io::Write;
            file.write_all((text + "\n").as_bytes())?;
            file.sync_all()
        })
        .and_then(|()| std::fs::rename(&temporary, &path))
        .map_err(|e| format!("{}: {e}", path.display()))
}

/// What happened in one tick, for logs and alerts.
#[derive(Debug, Clone, PartialEq)]
pub struct Tick {
    pub model: String,
    pub before: Option<State>,
    pub after: State,
    pub decision: Decision,
}

/// One pass over the models with a rollout: starts new ones, checks the running ones.
pub fn tick(data_dir: &Path, models: &[Model], now: DateTime<Utc>) -> Vec<Tick> {
    let _writing = WRITING
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    let mut ticks = Vec::new();
    for model in models {
        let Some(rollout) = &model.rollout else {
            continue;
        };
        let before = read_state(data_dir, &model.name);
        let state = initial(rollout, before.clone(), now);
        let stats = step_stats(
            &data_dir.join("shadow"),
            &model.name,
            &state.challenger,
            state.step_started_at,
        );
        let decision = decide(rollout, &state, &stats, now);
        let after = apply(rollout, &state, &decision, now).unwrap_or(state);
        if before.as_ref() != Some(&after)
            && let Err(error) = write_state(data_dir, &model.name, &after)
        {
            crate::log::error(&format!(
                "The rollout of model {} could not be saved: {error}",
                model.name
            ));
            continue;
        }
        ticks.push(Tick {
            model: model.name.clone(),
            before,
            after,
            decision,
        });
    }
    ticks
}

fn settings<'a>(models: &'a [Model], model: &str) -> Result<&'a Rollout, String> {
    models
        .iter()
        .find(|m| m.name == model)
        .and_then(|m| m.rollout.as_ref())
        .ok_or_else(|| format!("model {model} has no rollout"))
}

/// A person's action on a model's rollout; the state after it.
pub fn act_on(
    data_dir: &Path,
    models: &[Model],
    model: &str,
    action: &str,
    who: &str,
) -> Result<State, String> {
    let _writing = WRITING
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    let rollout = settings(models, model)?;
    let now = Utc::now();
    let state = initial(rollout, read_state(data_dir, model), now);
    let after = act(&state, action, who, now)?;
    write_state(data_dir, model, &after)?;
    Ok(after)
}

// Replicas that share a PostgreSQL run history share their rollouts (ROLLOUTS.md stage 4):
// the state is in the ledger, one replica (the lease holder) decides it, and each replica
// copies it to its state file, which its workers read. Each replica records its tally of
// the step in the ledger; the decision is over all of them.

/// The lease of the replica that decides shared rollouts.
pub const LEASE: &str = "rollouts";

/// This replica's name for its tally. Kept in the data directory, so a restart on the same
/// directory replaces its tally instead of counting its records twice.
pub fn replica_id(data_dir: &Path) -> String {
    use std::io::Write;

    let path = data_dir.join("rollouts").join("replica");
    let read = || {
        std::fs::read_to_string(&path)
            .ok()
            .map(|text| text.trim().to_string())
            .filter(|text| !text.is_empty())
    };
    if let Some(id) = read() {
        return id;
    }
    let id = uuid::Uuid::now_v7().to_string();
    let _ = std::fs::create_dir_all(data_dir.join("rollouts"));
    // create_new: two processes on one directory keep the first one's.
    match std::fs::OpenOptions::new()
        .write(true)
        .create_new(true)
        .open(&path)
    {
        Ok(mut file) => {
            let _ = file.write_all(id.as_bytes());
            id
        }
        Err(_) => read().unwrap_or(id),
    }
}

fn step_key(state: &State) -> String {
    format!(
        "{}@{}",
        state.challenger,
        state.step_started_at.to_rfc3339()
    )
}

/// The shared state and its revision. One that can't be read is replaced at its revision.
fn shared_state(
    ledger: &crate::ledger::Ledger,
    model: &str,
) -> Result<(Option<State>, Option<i64>), String> {
    Ok(
        match ledger.rollout_state(model).map_err(|e| e.to_string())? {
            None => (None, None),
            Some((text, revision)) => (serde_json::from_str(&text).ok(), Some(revision)),
        },
    )
}

/// Records this replica's tally of the state's step; returns every replica's, merged.
fn shared_tally(
    ledger: &crate::ledger::Ledger,
    data_dir: &Path,
    model: &str,
    state: &State,
    prune: bool,
) -> Result<Tally, String> {
    let key = step_key(state);
    let own = step_tally(
        &data_dir.join("shadow"),
        model,
        &state.challenger,
        state.step_started_at,
    );
    let text = serde_json::to_string(&own).map_err(|e| e.to_string())?;
    ledger
        .put_rollout_tally(model, &replica_id(data_dir), &key, &text)
        .map_err(|e| e.to_string())?;
    let mut total = Tally::default();
    for text in ledger
        .rollout_tallies(model, &key, prune)
        .map_err(|e| e.to_string())?
    {
        if let Ok(tally) = serde_json::from_str::<Tally>(&text) {
            total.merge(&tally);
        }
    }
    Ok(total)
}

/// The step's statistics over every replica that shares the rollout.
pub fn shared_step_stats(
    ledger: &crate::ledger::Ledger,
    data_dir: &Path,
    model: &str,
    state: &State,
) -> Result<StepStats, String> {
    shared_tally(ledger, data_dir, model, state, false).map(|tally| tally.stats())
}

/// Copies the shared state to this replica's file when it differs.
fn follow(data_dir: &Path, model: &str, state: &State) -> Result<(), String> {
    if read_state(data_dir, model).as_ref() != Some(state) {
        write_state(data_dir, model, state)?;
    }
    Ok(())
}

/// One pass when replicas share the rollouts: each records its tally and follows the shared
/// state; the `controller` (the lease holder) also decides. The ticks are the controller's
/// only, so a change is logged and alerted once.
pub fn tick_shared(
    ledger: &crate::ledger::Ledger,
    data_dir: &Path,
    models: &[Model],
    now: DateTime<Utc>,
    controller: bool,
) -> Vec<Tick> {
    let _writing = WRITING
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    let mut ticks = Vec::new();
    for model in models {
        let Some(rollout) = &model.rollout else {
            continue;
        };
        match tick_shared_model(ledger, data_dir, &model.name, rollout, now, controller) {
            Ok(Some(tick)) => ticks.push(tick),
            Ok(None) => {}
            Err(error) => crate::log::error(&format!(
                "The shared rollout of model {} could not be checked; this replica keeps \
                 its last state: {error}",
                model.name
            )),
        }
    }
    ticks
}

fn tick_shared_model(
    ledger: &crate::ledger::Ledger,
    data_dir: &Path,
    model: &str,
    rollout: &Rollout,
    now: DateTime<Utc>,
    controller: bool,
) -> Result<Option<Tick>, String> {
    let (shared, revision) = shared_state(ledger, model)?;
    if !controller {
        if let Some(state) = shared {
            shared_tally(ledger, data_dir, model, &state, false)?;
            follow(data_dir, model, &state)?;
        }
        return Ok(None);
    }
    // The first controller starts from its own file, from before the rollout was shared.
    let before = shared.clone().or_else(|| read_state(data_dir, model));
    let state = initial(rollout, before.clone(), now);
    let stats = shared_tally(ledger, data_dir, model, &state, true)?.stats();
    let decision = decide(rollout, &state, &stats, now);
    let after = apply(rollout, &state, &decision, now).unwrap_or(state);
    if shared.as_ref() != Some(&after) {
        let text = serde_json::to_string(&after).map_err(|e| e.to_string())?;
        if !ledger
            .put_rollout_state(model, &text, revision)
            .map_err(|e| e.to_string())?
        {
            // Someone acted on another replica meanwhile; the next tick starts from theirs.
            return Ok(None);
        }
    }
    follow(data_dir, model, &after)?;
    Ok(Some(Tick {
        model: model.to_string(),
        before,
        after,
        decision,
    }))
}

/// A person's action on a shared rollout, from any replica.
pub fn act_on_shared(
    ledger: &crate::ledger::Ledger,
    data_dir: &Path,
    models: &[Model],
    model: &str,
    action: &str,
    who: &str,
) -> Result<State, String> {
    let _writing = WRITING
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    let rollout = settings(models, model)?;
    for _ in 0..5 {
        let (shared, revision) = shared_state(ledger, model)?;
        let now = Utc::now();
        let state = initial(rollout, shared.or_else(|| read_state(data_dir, model)), now);
        let after = act(&state, action, who, now)?;
        let text = serde_json::to_string(&after).map_err(|e| e.to_string())?;
        if ledger
            .put_rollout_state(model, &text, revision)
            .map_err(|e| e.to_string())?
        {
            follow(data_dir, model, &after)?;
            return Ok(after);
        }
    }
    Err(format!(
        "the rollout of model {model} kept changing on other replicas; try again"
    ))
}

/// Seconds between ticks: `MAGE_SERVICE_ROLLOUT_TICK_SECONDS`, 30 by default.
pub fn interval() -> std::time::Duration {
    std::time::Duration::from_secs_f64(
        std::env::var("MAGE_SERVICE_ROLLOUT_TICK_SECONDS")
            .ok()
            .and_then(|v| v.parse::<f64>().ok())
            .filter(|v| *v > 0.0)
            .unwrap_or(30.0),
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use mage_service_core::manifest::RolloutGates;

    fn rollout() -> Rollout {
        Rollout {
            challenger: "v4".into(),
            steps: vec![0.1, 0.5, 1.0],
            hold_seconds: 60.0,
            min_rows: 100,
            gates: RolloutGates {
                max_error_rate: Some(0.01),
                max_latency_ratio: Some(1.5),
                ..RolloutGates::default()
            },
            promote: "auto".into(),
        }
    }

    fn at(seconds: i64) -> DateTime<Utc> {
        DateTime::parse_from_rfc3339("2026-12-03T10:00:00Z")
            .unwrap()
            .with_timezone(&Utc)
            + chrono::Duration::seconds(seconds)
    }

    fn good() -> StepStats {
        StepStats {
            served_rows: 200,
            error_rate: Some(0.0),
            challenger_ms_p95: Some(1.2),
            champion_ms_p95: Some(1.0),
            ..StepStats::default()
        }
    }

    #[test]
    fn a_rollout_starts_at_its_first_step_and_a_new_challenger_starts_over() {
        let state = initial(&rollout(), None, at(0));
        assert_eq!(
            (state.status, state.step, state.share),
            (Status::Canary, 0, 0.1)
        );
        assert_eq!(state.history.len(), 1);
        let moved = State {
            step: 2,
            share: 1.0,
            ..state.clone()
        };
        assert_eq!(initial(&rollout(), Some(moved.clone()), at(5)), moved);
        let other = State {
            challenger: "v3".into(),
            ..moved
        };
        assert_eq!(initial(&rollout(), Some(other), at(5)).step, 0);
    }

    #[test]
    fn steps_wait_for_rows_then_the_hold_then_advance_and_promote() {
        let rollout = rollout();
        let state = initial(&rollout, None, at(0));
        let few = StepStats {
            served_rows: 40,
            ..good()
        };
        assert_eq!(
            decide(&rollout, &state, &few, at(600)),
            Decision::Wait("40 of the 100 rows the step needs".into())
        );
        assert!(
            matches!(decide(&rollout, &state, &good(), at(30)), Decision::Wait(w)
                         if w.contains("held 30 s of 60 s"))
        );
        assert_eq!(decide(&rollout, &state, &good(), at(60)), Decision::Advance);
        let second = apply(&rollout, &state, &Decision::Advance, at(60)).unwrap();
        assert_eq!(
            (second.step, second.share, second.step_started_at),
            (1, 0.5, at(60))
        );
        let last = State {
            step: 2,
            share: 1.0,
            ..second
        };
        assert_eq!(decide(&rollout, &last, &good(), at(200)), Decision::Finish);
        let promoted = apply(&rollout, &last, &Decision::Finish, at(200)).unwrap();
        assert_eq!((promoted.status, promoted.share), (Status::Promoted, 1.0));
        let manual = Rollout {
            promote: "manual".into(),
            ..rollout.clone()
        };
        assert_eq!(
            apply(&manual, &last, &Decision::Finish, at(200))
                .unwrap()
                .status,
            Status::Holding
        );
        assert!(matches!(
            decide(&rollout, &promoted, &good(), at(400)),
            Decision::Wait(_)
        ));
    }

    #[test]
    fn each_gate_rolls_back_with_its_reason() {
        let mut rollout = rollout();
        rollout.gates.min_agreement = Some(0.9);
        rollout.gates.max_mean_diff = Some(0.5);
        let state = initial(&rollout, None, at(0));
        let passing = StepStats {
            agreement: Some(0.95),
            mean_abs_diff: Some(0.1),
            ..good()
        };
        assert_eq!(
            decide(&rollout, &state, &passing, at(60)),
            Decision::Advance
        );
        let cases = [
            (
                StepStats {
                    fallback_rows: 5,
                    error_rate: Some(0.024),
                    last_error: Some("ValueError: bad".into()),
                    ..passing.clone()
                },
                "the challenger failed on 2.4 % of rows (at most 1 %): ValueError: bad",
            ),
            (
                StepStats {
                    challenger_ms_p95: Some(3.0),
                    ..passing.clone()
                },
                "p95 time per row 3.000 ms, 3.0 times the champion's 1.000 ms (at most 1.5)",
            ),
            (
                StepStats {
                    agreement: Some(0.8),
                    ..passing.clone()
                },
                "it agreed with the champion on 80 % of rows (at least 90 %)",
            ),
            (
                StepStats {
                    mean_abs_diff: Some(0.75),
                    ..passing.clone()
                },
                "its scores differ from the champion's by 0.7500 on average (at most 0.5)",
            ),
        ];
        for (stats, reason) in cases {
            assert_eq!(
                decide(&rollout, &state, &stats, at(1)),
                Decision::Rollback(reason.into())
            );
            let after = apply(&rollout, &state, &Decision::Rollback(reason.into()), at(1)).unwrap();
            assert_eq!((after.status, after.share), (Status::RolledBack, 0.0));
            assert_eq!(after.reason.as_deref(), Some(reason));
        }
        let uncompared = StepStats {
            agreement: None,
            ..passing
        };
        assert_eq!(
            decide(&rollout, &state, &uncompared, at(60)),
            Decision::Wait("no rows compared yet for min_agreement".into())
        );
    }

    #[test]
    fn failing_rows_count_toward_the_rows_a_step_needs() {
        let rollout = rollout();
        let state = initial(&rollout, None, at(0));
        let broken = StepStats {
            fallback_rows: 150,
            error_rate: Some(1.0),
            ..StepStats::default()
        };
        assert!(matches!(
            decide(&rollout, &state, &broken, at(1)),
            Decision::Rollback(_)
        ));
    }

    #[test]
    fn people_pause_resume_promote_and_roll_back() {
        let state = initial(&rollout(), None, at(0));
        let paused = act(&state, "pause", "ana", at(1)).unwrap();
        assert_eq!((paused.status, paused.share), (Status::Paused, 0.1));
        assert_eq!(
            act(&paused, "pause", "ana", at(2)).unwrap_err(),
            "a paused rollout can't pause"
        );
        let resumed = act(&paused, "resume", "ana", at(3)).unwrap();
        assert_eq!(
            (resumed.status, resumed.step_started_at),
            (Status::Canary, at(3))
        );
        let promoted = act(&resumed, "promote", "ana", at(4)).unwrap();
        assert_eq!((promoted.status, promoted.share), (Status::Promoted, 1.0));
        assert_eq!(promoted.step_started_at, at(3));
        let back = act(&promoted, "rollback", "ana", at(5)).unwrap();
        assert_eq!(
            (back.status, back.share, back.reason.as_deref()),
            (Status::RolledBack, 0.0, Some("rollback by ana"))
        );
        assert!(act(&back, "rollback", "ana", at(6)).is_err());
        assert!(
            act(&back, "skip", "ana", at(6))
                .unwrap_err()
                .contains("not a rollout action")
        );
        assert_eq!(back.history.len(), 5);
    }

    #[test]
    fn step_stats_read_the_records_since_the_step_began() {
        let dir = tempfile::tempdir().unwrap();
        let folder = dir.path().join("shadow").join("churn").join("v4");
        std::fs::create_dir_all(&folder).unwrap();
        let lines = [
            // Before the step: left out.
            r#"{"kind":"serve","at":"2026-12-03T09:59:59.000+00:00","challenger_rows":50,"fallback_rows":0,"champion_rows":50,"challenger_ms":5.0,"champion_ms":5.0}"#,
            r#"{"kind":"serve","at":"2026-12-03T10:00:01.000+00:00","challenger_rows":10,"fallback_rows":0,"champion_rows":90,"challenger_ms":2.0,"champion_ms":9.0,"unkeyed_rows":0}"#,
            r#"{"kind":"serve","at":"2026-12-03T10:00:02.000+00:00","challenger_rows":0,"fallback_rows":10,"champion_rows":100,"challenger_ms":null,"champion_ms":20.0,"error":"RuntimeError: boom"}"#,
            r#"{"kind":"serve","at":"2026-12-03T10:00:03.000+00:00","challenger_rows":0,"fallback_rows":0,"champion_rows":5,"champion_ms":0.5,"unkeyed_rows":5}"#,
            r#"{"kind":"row","at":"2026-12-03T10:00:04.000+00:00","key":1,"champion":1.0,"challenger":1.0}"#,
            r#"{"kind":"row","at":"2026-12-03T10:00:04.000+00:00","key":2,"champion":1.0,"challenger":2.0,"served":true}"#,
            r#"{"kind":"call","at":"2026-12-03T10:00:04.000+00:00","rows":2}"#,
            "not json",
        ];
        std::fs::write(folder.join("2026-12-03.jsonl"), lines.join("\n")).unwrap();
        std::fs::write(
            folder.join("2026-12-02.jsonl"),
            r#"{"kind":"serve","at":"2026-12-02T10:00:00.000+00:00","challenger_rows":999}"#,
        )
        .unwrap();
        let stats = step_stats(&dir.path().join("shadow"), "churn", "v4", at(0));
        assert_eq!(
            (
                stats.calls,
                stats.served_rows,
                stats.fallback_rows,
                stats.unkeyed_rows
            ),
            (3, 10, 10, 5)
        );
        assert_eq!(stats.error_rate, Some(0.5));
        assert_eq!(stats.challenger_ms_p95, Some(0.2));
        assert_eq!(stats.champion_ms_p95, Some(0.1));
        assert_eq!(
            (stats.compared_rows, stats.agreement, stats.mean_abs_diff),
            (2, Some(0.5), Some(0.5))
        );
        assert_eq!(stats.last_error.as_deref(), Some("RuntimeError: boom"));
    }

    #[test]
    fn the_state_file_is_replaced_whole_and_ticks_move_the_rollout() {
        let dir = tempfile::tempdir().unwrap();
        let model: Model = serde_json::from_value(serde_json::json!({
            "name": "churn", "uri": "models:/churn/3", "path": "models/churn",
            "sha256": "x", "rollout": rollout(),
        }))
        .unwrap();
        let ticks = tick(dir.path(), std::slice::from_ref(&model), at(0));
        assert_eq!(ticks[0].after.share, 0.1);
        assert!(ticks[0].before.is_none());
        assert_eq!(read_state(dir.path(), "churn").unwrap().share, 0.1);
        assert!(!dir.path().join("rollouts").join(".churn.json.tmp").exists());

        let folder = dir.path().join("shadow").join("churn").join("v4");
        std::fs::create_dir_all(&folder).unwrap();
        std::fs::write(folder.join("2026-12-03.jsonl"), format!(
            "{}\n",
            r#"{"kind":"serve","at":"2026-12-03T10:00:10.000+00:00","challenger_rows":0,"fallback_rows":200,"champion_rows":200,"champion_ms":2.0,"error":"KeyError: 'x'"}"#
        ))
        .unwrap();
        let ticks = tick(dir.path(), std::slice::from_ref(&model), at(20));
        assert!(matches!(&ticks[0].decision, Decision::Rollback(r) if r.contains("KeyError")));
        let state = read_state(dir.path(), "churn").unwrap();
        assert_eq!((state.status, state.share), (Status::RolledBack, 0.0));
        // Rolled back stays rolled back.
        let ticks = tick(dir.path(), std::slice::from_ref(&model), at(400));
        assert_eq!(ticks[0].after.status, Status::RolledBack);
        assert_eq!(
            act_on(
                dir.path(),
                std::slice::from_ref(&model),
                "churn",
                "promote",
                "ana"
            )
            .unwrap_err(),
            "a rolled_back rollout can't promote"
        );
        assert!(act_on(dir.path(), &[], "churn", "pause", "ana").is_err());
    }

    #[test]
    fn merged_latencies_keep_the_95th_percentile_within_half_a_percent() {
        let (mut first, mut second, mut whole) =
            (Tally::default(), Tally::default(), Tally::default());
        for i in 1..=2000u32 {
            let ms = f64::from(i) * 0.37 + f64::from(i % 7) * 11.0;
            whole.challenger_ms.add(ms);
            if i % 3 == 0 { &mut first } else { &mut second }
                .challenger_ms
                .add(ms);
        }
        let exact = whole.challenger_ms.p95().unwrap();
        // Through the ledger: the values stay with their replica, the buckets travel.
        let mut merged = Tally::default();
        for tally in [&first, &second] {
            let text = serde_json::to_string(tally).unwrap();
            merged.merge(&serde_json::from_str(&text).unwrap());
        }
        let sketched = merged.challenger_ms.p95().unwrap();
        assert!(
            ((sketched - exact) / exact).abs() <= SKETCH_ACCURACY,
            "{sketched} against {exact}"
        );
        // Zeros count, as zero.
        let mut zeros = Latencies::default();
        zeros.add(0.0);
        let mut far = Latencies::default();
        far.merge(&zeros);
        assert_eq!(far.p95(), Some(0.0));
        assert_eq!(Latencies::default().p95(), None);
    }

    #[test]
    fn a_replica_keeps_its_name_across_restarts() {
        let dir = tempfile::tempdir().unwrap();
        let name = replica_id(dir.path());
        assert_eq!(replica_id(dir.path()), name);
        assert_ne!(replica_id(tempfile::tempdir().unwrap().path()), name);
    }

    /// Two replicas sharing a run history on PostgreSQL (`MAGE_TEST_POSTGRES_URL`).
    #[test]
    fn replicas_share_a_rollout_decided_over_all_their_rows() {
        use crate::ledger::{Ledger, Location};

        let Ok(url) = std::env::var("MAGE_TEST_POSTGRES_URL") else {
            eprintln!("MAGE_TEST_POSTGRES_URL is not set: skipped");
            return;
        };
        let schema = format!("rollout_test_{}", uuid::Uuid::new_v4().simple());
        let location = Location::Postgres {
            url: url.clone(),
            schema: schema.clone(),
            service: "scoring".into(),
        };
        let (first, second) = (
            Ledger::open_at(&location, true).unwrap(),
            Ledger::open_at(&location, true).unwrap(),
        );
        let (here, there) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
        let model: Model = serde_json::from_value(serde_json::json!({
            "name": "churn", "uri": "models:/churn/3", "path": "models/churn",
            "sha256": "x", "rollout": rollout(),
        }))
        .unwrap();
        let models = std::slice::from_ref(&model);
        let serve = |dir: &Path, rows: u64| {
            let folder = dir.join("shadow").join("churn").join("v4");
            std::fs::create_dir_all(&folder).unwrap();
            let record = serde_json::json!({
                "kind": "serve", "at": "2026-12-03T10:00:10.000+00:00",
                "challenger_rows": rows, "fallback_rows": 0, "champion_rows": rows,
                "challenger_ms": 0.2 * rows as f64, "champion_ms": 0.2 * rows as f64,
            });
            std::fs::write(folder.join("2026-12-03.jsonl"), format!("{record}\n")).unwrap();
        };

        // A replica that doesn't decide waits for a shared state.
        assert!(tick_shared(&second, there.path(), models, at(0), false).is_empty());
        assert!(read_state(there.path(), "churn").is_none());
        let ticks = tick_shared(&first, here.path(), models, at(0), true);
        assert_eq!(ticks[0].after.share, 0.1);
        assert!(tick_shared(&second, there.path(), models, at(1), false).is_empty());
        assert_eq!(read_state(there.path(), "churn").unwrap().share, 0.1);

        // 60 rows on each replica: the step's 100 are reached only together.
        serve(here.path(), 60);
        serve(there.path(), 60);
        let ticks = tick_shared(&first, here.path(), models, at(66), true);
        assert!(matches!(ticks[0].decision, Decision::Wait(_)));
        tick_shared(&second, there.path(), models, at(67), false);
        let ticks = tick_shared(&first, here.path(), models, at(70), true);
        assert_eq!((ticks[0].after.step, ticks[0].after.share), (1, 0.5));
        tick_shared(&second, there.path(), models, at(71), false);
        assert_eq!(read_state(there.path(), "churn").unwrap().share, 0.5);
        // Each replica's tally of the new step counts once it has ticked in it.
        tick_shared(&first, here.path(), models, at(72), true);
        let stats = shared_step_stats(
            &second,
            there.path(),
            "churn",
            &read_state(there.path(), "churn").unwrap(),
        )
        .unwrap();
        assert_eq!(stats.replicas, 2);

        // A person acts on the replica that doesn't decide; the deciding one follows.
        let paused = act_on_shared(&second, there.path(), models, "churn", "pause", "ana").unwrap();
        assert_eq!(paused.status, Status::Paused);
        assert_eq!(
            read_state(there.path(), "churn").unwrap().status,
            Status::Paused
        );
        tick_shared(&first, here.path(), models, at(90), true);
        assert_eq!(
            read_state(here.path(), "churn").unwrap().status,
            Status::Paused
        );
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        runtime.block_on(async {
            let (client, connection) = tokio_postgres::connect(&url, tokio_postgres::NoTls)
                .await
                .unwrap();
            tokio::spawn(connection);
            client
                .batch_execute(&format!("DROP SCHEMA {schema} CASCADE"))
                .await
                .unwrap();
        });
    }
}
