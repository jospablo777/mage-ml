//! Event patterns over event time (Flink's CEP): per key, a sequence of steps that must
//! happen within a time limit, such as "three failed logins then a success within five
//! minutes", "a small payment then a large one within ten minutes, without a card reset in
//! between", or "a payment started and not completed within ten minutes". No I/O: the engine
//! feeds events and watermarks and keeps snapshots.
//!
//! The rules:
//!
//! - Events are matched in event-time order: they wait until the partition's watermark
//!   passes them, and an event older than the watermark matching has reached is late.
//! - Other events may come between two steps. A step with `times: n` takes n events; with
//!   `more` too, n or more (SQL's `B+`, `B{3,}`): once it has n, an event that meets it is
//!   taken by it (greedy) and the next step's event moves the match on. `times: 0` makes a
//!   step optional: at most one event (SQL's `B?`), or any number with `more` (`B*`); a
//!   match may pass it, and one may start at it or past it. `at_most: m` bounds a step's
//!   events (SQL's `{n,m}`). Only a step before another, or
//!   before an absent last step, is optional or repeats: a last one would never end.
//! - Every event that meets the first step starts a match of its own; a match ends when its
//!   last step is met no later than `within` after its first event.
//! - An event that meets `without` drops the key's matches in progress. A step's own
//!   `without` drops a match that met the step and waits for the next (Flink's
//!   notFollowedBy): "started, then completed, without a cancel in between".
//! - A last step with `absent` is met when no event meets it until `within` after the first
//!   event: the match ends when the watermark passes that deadline.
//! - A match found drops the key's other matches in progress (Flink's skip past last
//!   event), so one occurrence gives one result.
//! - A result holds each step's events, or with `measures` the fields taken from them
//!   (SQL's MEASURES: first, last, sum, min, max, avg, count). A `MATCH_RECOGNIZE` query
//!   compiles to this spec at export (`mage_ai/streaming/sql/patterns.py` `pattern_of`).
//!
//! Times are milliseconds since the Unix epoch.

use std::collections::{BTreeMap, BTreeSet};

use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};

use crate::window::{lookup, number};

/// Matches in progress for one key past this many drop the oldest: a first step that most
/// events meet would otherwise hold every event of `within`.
pub const MAX_RUNS_PER_KEY: usize = 1_000;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Op {
    Eq,
    Ne,
    Lt,
    Le,
    Gt,
    Ge,
    In,
    /// The field is there and not null; with `value: false`, it is not.
    Exists,
}

/// One test of an event's field.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Test {
    /// `a.b` for a nested field.
    pub field: String,
    pub op: Op,
    #[serde(default)]
    pub value: Value,
}

/// Tests an event meets when it meets all of them; none is met by every event.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
#[serde(transparent)]
pub struct Condition(pub Vec<Test>);

/// Equal as JSON, with numbers equal by value (1 and 1.0).
fn same(a: &Value, b: &Value) -> bool {
    match (a, b) {
        (Value::Number(x), Value::Number(y)) => x.as_f64() == y.as_f64(),
        _ => a == b,
    }
}

/// Numbers (and numeric text) by value, other text by its characters.
fn order(a: &Value, b: &Value) -> Option<std::cmp::Ordering> {
    if let (Some(x), Some(y)) = (number(a), number(b)) {
        return x.partial_cmp(&y);
    }
    match (a, b) {
        (Value::String(x), Value::String(y)) => Some(x.cmp(y)),
        _ => None,
    }
}

impl Test {
    pub fn matches(&self, event: &Value) -> bool {
        let found = lookup(event, &self.field).filter(|v| !v.is_null());
        match self.op {
            Op::Exists => found.is_some() == self.value.as_bool().unwrap_or(true),
            Op::Eq => found.is_some_and(|v| same(v, &self.value)),
            Op::Ne => !found.is_some_and(|v| same(v, &self.value)),
            Op::In => found.is_some_and(|v| {
                self.value
                    .as_array()
                    .is_some_and(|choices| choices.iter().any(|c| same(v, c)))
            }),
            Op::Lt | Op::Le | Op::Gt | Op::Ge => {
                let Some(ordering) = found.and_then(|v| order(v, &self.value)) else {
                    return false;
                };
                match self.op {
                    Op::Lt => ordering.is_lt(),
                    Op::Le => ordering.is_le(),
                    Op::Gt => ordering.is_gt(),
                    _ => ordering.is_ge(),
                }
            }
        }
    }

    fn check(&self) -> Result<(), String> {
        if self.field.is_empty() {
            return Err("a test names its field".into());
        }
        match self.op {
            Op::In if !self.value.is_array() => {
                Err(format!("in on {} takes a list of values", self.field))
            }
            Op::Exists if !(self.value.is_null() || self.value.is_boolean()) => {
                Err(format!("exists on {} is true or false", self.field))
            }
            Op::Lt | Op::Le | Op::Gt | Op::Ge
                if !(self.value.is_number() || self.value.is_string()) =>
            {
                Err(format!(
                    "a comparison on {} takes a number or a text",
                    self.field
                ))
            }
            _ => Ok(()),
        }
    }
}

impl Condition {
    pub fn matches(&self, event: &Value) -> bool {
        self.0.iter().all(|test| test.matches(event))
    }
}

fn one() -> u32 {
    1
}

/// The events a match took in its current step, `step`.
fn taken(run: &Run, step: usize) -> u32 {
    u32::try_from(run.steps.iter().rev().take_while(|&&s| s == step).count()).unwrap_or(u32::MAX)
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Step {
    /// The result's field for the step's event (a list of them with `times` above 1).
    pub name: String,
    #[serde(default)]
    pub when: Condition,
    #[serde(default = "one")]
    pub times: u32,
    /// `times` is the least: every further event that meets the step is taken too.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub more: bool,
    /// With `times` its least, the most events the step takes (SQL's `{n,m}`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub at_most: Option<u32>,
    /// The last step only: met when no event meets it within the limit.
    #[serde(default)]
    pub absent: bool,
    /// An event that meets it after this step, before the next, drops the match.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub without: Option<Condition>,
}

/// What a measure takes from a match.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum How {
    First,
    Last,
    Sum,
    Min,
    Max,
    Avg,
    Count,
    /// The match's first event's time, written by the engine as a time.
    Start,
    /// The match's end (`pattern_end`), written by the engine as a time.
    End,
}

/// A field of a match's result taken from a step's events (SQL's MEASURES): the first or
/// last event's field, or sum, min, max, avg or count of the field over the step's events.
/// Numbers are read as a window's aggregates read them.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Measure {
    pub name: String,
    pub how: How,
    /// The step whose events it reads; none for start and end.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub step: Option<String>,
    /// The events' field; count without one counts the step's events.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub field: Option<String>,
}

impl Measure {
    fn value(&self, events: &[Value]) -> Value {
        let found = |event: &&Value| {
            self.field
                .as_deref()
                .and_then(|field| lookup(event, field))
                .filter(|v| !v.is_null())
                .cloned()
        };
        let numbers = || {
            events
                .iter()
                .filter_map(|event| found(&event))
                .filter_map(|v| number(&v))
        };
        match self.how {
            How::First => events
                .first()
                .and_then(|e| found(&e))
                .unwrap_or(Value::Null),
            How::Last => events.last().and_then(|e| found(&e)).unwrap_or(Value::Null),
            How::Count if self.field.is_none() => Value::from(events.len()),
            How::Count => Value::from(events.iter().filter_map(|e| found(&e)).count()),
            How::Sum => Value::from(numbers().sum::<f64>()),
            How::Min => numbers().reduce(f64::min).map_or(Value::Null, Value::from),
            How::Max => numbers().reduce(f64::max).map_or(Value::Null, Value::from),
            How::Avg => {
                let (sum, seen) = numbers().fold((0.0, 0usize), |(s, n), x| (s + x, n + 1));
                if seen == 0 {
                    Value::Null
                } else {
                    Value::from(sum / seen as f64)
                }
            }
            How::Start | How::End => Value::Null,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct PatternSpec {
    /// The field that keys the matches (`a.b` for a nested one); none matches over all
    /// events.
    #[serde(default)]
    pub key: Option<String>,
    /// The result's field for the key: `key` unless named.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub key_as: Option<String>,
    /// From a match's first event to its last step.
    pub within_ms: i64,
    pub steps: Vec<Step>,
    /// An event that meets it drops the key's matches in progress.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub without: Option<Condition>,
    /// With measures, a result has the key and these fields instead of the start, the end
    /// and each step's events.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub measures: Vec<Measure>,
}

impl PatternSpec {
    /// The result's field that holds the key.
    pub fn key_field(&self) -> &str {
        self.key_as.as_deref().unwrap_or("key")
    }

    pub fn check(&self) -> Result<(), String> {
        if self.within_ms <= 0 {
            return Err("a pattern's within is above 0".into());
        }
        if self.steps.is_empty() {
            return Err("a pattern has at least one step".into());
        }
        let mut names = BTreeSet::new();
        for (index, step) in self.steps.iter().enumerate() {
            if step.name.is_empty() {
                return Err(format!("step {} has no name", index + 1));
            }
            if !names.insert(step.name.as_str()) {
                return Err(format!("two steps are named {}", step.name));
            }
            if [self.key_field(), "pattern_start", "pattern_end"].contains(&step.name.as_str()) {
                return Err(format!(
                    "{} is a field of every pattern's result",
                    step.name
                ));
            }
            if step.times == 0 && step.absent {
                return Err(format!("absent step {} takes no times", step.name));
            }
            if step.absent && index + 1 != self.steps.len() {
                return Err(format!(
                    "step {} is absent; only the last step can be",
                    step.name
                ));
            }
            if step.absent && (step.times != 1 || step.more) {
                return Err(format!("absent step {} takes no times", step.name));
            }
            if let Some(most) = step.at_most
                && (step.more || step.absent || most == 0 || most < step.times)
            {
                return Err(format!(
                    "step {} takes at most {most}: at least times ({}), above 0, and not with \
                     more",
                    step.name, step.times
                ));
            }
            let varies =
                step.more || step.times == 0 || step.at_most.is_some_and(|m| m > step.times);
            if varies && index + 1 == self.steps.len() {
                return Err(format!(
                    "step {} is the last: an optional step or one that takes more would never \
                     end a match; follow it with a step, or end with an absent one",
                    step.name
                ));
            }
            for test in &step.when.0 {
                test.check()?;
            }
            if let Some(without) = &step.without {
                if index + 1 == self.steps.len() {
                    return Err(format!(
                        "step {} is the last: its without has no step after it",
                        step.name
                    ));
                }
                for test in &without.0 {
                    test.check()?;
                }
            }
        }
        if self.steps.iter().all(|s| s.absent) {
            return Err("a pattern has a step that happens before an absent one".into());
        }
        if self.steps.iter().all(|s| s.absent || s.times == 0) {
            return Err("a pattern has a step that is not optional (times above 0)".into());
        }
        for test in self.without.iter().flat_map(|c| &c.0) {
            test.check()?;
        }
        let mut measured = BTreeSet::new();
        for measure in &self.measures {
            if measure.name.is_empty() || measure.name == self.key_field() {
                return Err(format!(
                    "a measure is named, other than the key's field {}",
                    self.key_field()
                ));
            }
            if !measured.insert(measure.name.as_str()) {
                return Err(format!("two measures are named {}", measure.name));
            }
            if matches!(measure.how, How::Start | How::End) {
                if measure.step.is_some() || measure.field.is_some() {
                    return Err(format!(
                        "measure {} is the match's start or end: it takes no step or field",
                        measure.name
                    ));
                }
                continue;
            }
            let Some(step) = measure
                .step
                .as_deref()
                .and_then(|name| self.steps.iter().find(|s| s.name == name))
            else {
                return Err(format!("measure {} names one of the steps", measure.name));
            };
            if step.absent {
                return Err(format!(
                    "measure {} reads step {}, which is absent: it has no event",
                    measure.name, step.name
                ));
            }
            if measure.field.as_deref().is_none_or(str::is_empty) && measure.how != How::Count {
                return Err(format!("measure {} names a field", measure.name));
            }
        }
        Ok(())
    }

    /// The step each event of a match meets, in order, when no step takes more; the absent
    /// step is not among them. Fills in the steps of matches a snapshot kept without them.
    fn slots(&self) -> Vec<usize> {
        self.steps
            .iter()
            .enumerate()
            .filter(|(_, s)| !s.absent)
            .flat_map(|(index, s)| std::iter::repeat_n(index, s.times as usize))
            .collect()
    }

    /// The index of the last step an event meets (the one before an absent last step).
    fn last_met(&self) -> usize {
        self.steps.len() - 1 - usize::from(self.absent().is_some())
    }

    /// The most events a step takes: `times`, any number with `more`, and one for an
    /// optional step (`times: 0`, SQL's `S?`).
    fn most(&self, step: usize) -> u32 {
        let step = &self.steps[step];
        match step.at_most {
            Some(most) => most,
            None if step.more => u32::MAX,
            None => step.times.max(1),
        }
    }

    /// The steps from `from` on that an event may meet next: `from`, and past it while the
    /// step passed is optional (`times: 0`), up to the last step an event meets.
    fn reachable(&self, from: usize, into: &mut Vec<usize>) {
        let mut step = from;
        while step <= self.last_met() {
            into.push(step);
            if self.steps[step].times > 0 {
                break;
            }
            step += 1;
        }
    }

    /// The steps a match's next event may meet, in the order tried: its current step while
    /// it must or may take more (greedy), then the next ones.
    fn next_steps(&self, run: &Run) -> Vec<usize> {
        let mut steps = Vec::with_capacity(2);
        let Some(&current) = run.steps.last() else {
            self.reachable(0, &mut steps);
            return steps;
        };
        let count = taken(run, current);
        if count < self.most(current) {
            steps.push(current);
        }
        if count >= self.steps[current].times && current < self.last_met() {
            self.reachable(current + 1, &mut steps);
        }
        steps
    }

    /// Whether a match met every step it must: its current step its least number of times,
    /// and only optional steps after it.
    fn complete(&self, run: &Run) -> bool {
        let Some(&current) = run.steps.last() else {
            return false;
        };
        taken(run, current) >= self.steps[current].times
            && self.steps[current + 1..=self.last_met()]
                .iter()
                .all(|s| s.times == 0)
    }

    fn absent(&self) -> Option<&Step> {
        self.steps.last().filter(|s| s.absent)
    }
}

/// A match found.
#[derive(Debug, Clone, PartialEq)]
pub struct Matched {
    pub key: String,
    /// The first event's time.
    pub start: i64,
    /// The last event's time, or the deadline of an absent last step.
    pub end: i64,
    /// Each step's event, or list of events, by the step's name; null for an absent step.
    /// With measures, the measures instead (start and end are the engine's to write).
    pub fields: Map<String, Value>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
struct Waiting {
    time: i64,
    seq: u64,
    key: String,
    event: Value,
}

/// A match in progress: the events it met, in order, and the step each met.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
struct Run {
    start: i64,
    events: Vec<Value>,
    /// Empty in a snapshot from before steps took more: read from the spec's slots.
    #[serde(default)]
    steps: Vec<usize>,
}

/// The matching of one partition.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct Patterns {
    /// Events the watermark has not passed yet.
    waiting: Vec<Waiting>,
    seq: u64,
    /// The watermark matching has reached; an event before it is late.
    done: Option<i64>,
    /// key -> matches in progress, oldest first.
    runs: BTreeMap<String, Vec<Run>>,
    /// Matches in progress dropped for `MAX_RUNS_PER_KEY`.
    #[serde(default)]
    pub dropped: u64,
    /// (earliest start of its matches, key) per key: ending the matches whose limit the
    /// watermark passed looks at those keys only (it looked at every key, on every batch).
    /// Built at the first advance after a load, with `first`, each key's entry.
    #[serde(skip)]
    expiring: BTreeSet<(i64, String)>,
    #[serde(skip)]
    first: BTreeMap<String, i64>,
    #[serde(skip)]
    indexed: bool,
    /// With `track_changes`: the keys whose matches changed since the last `take_changes`.
    #[serde(skip)]
    changed: Option<BTreeSet<String>>,
}

impl PartialEq for Patterns {
    fn eq(&self, other: &Patterns) -> bool {
        let by_seq = |waiting: &[Waiting]| {
            let mut sorted: Vec<&Waiting> = waiting.iter().collect();
            sorted.sort_by_key(|w| w.seq);
            sorted.into_iter().cloned().collect::<Vec<_>>()
        };
        by_seq(&self.waiting) == by_seq(&other.waiting)
            && self.seq == other.seq
            && self.done == other.done
            && self.runs == other.runs
            && self.dropped == other.dropped
    }
}

/// What changed in a partition's matching: the matches of each changed key (None when it
/// has none left), and the small parts whole. The events still waiting are whole too: they
/// are those within the lateness allowed.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PatternChanges {
    runs: Vec<(String, Option<Vec<Run>>)>,
    waiting: Vec<Waiting>,
    seq: u64,
    done: Option<i64>,
    dropped: u64,
}

impl Patterns {
    /// Records which keys' matches change from now on, for `take_changes`.
    pub fn track_changes(&mut self) {
        self.changed.get_or_insert_with(BTreeSet::new);
    }

    /// What changed since the last call.
    pub fn take_changes(&mut self) -> PatternChanges {
        let keys = self
            .changed
            .as_mut()
            .map(std::mem::take)
            .unwrap_or_default();
        PatternChanges {
            runs: keys
                .into_iter()
                .map(|key| {
                    let runs = self.runs.get(&key).cloned();
                    (key, runs)
                })
                .collect(),
            waiting: self.waiting.clone(),
            seq: self.seq,
            done: self.done,
            dropped: self.dropped,
        }
    }

    /// Applies changes taken from another copy; not recorded as changes.
    pub fn apply_changes(&mut self, changes: PatternChanges) {
        for (key, runs) in changes.runs {
            match runs {
                Some(runs) if !runs.is_empty() => {
                    self.runs.insert(key.clone(), runs);
                }
                _ => {
                    self.runs.remove(&key);
                }
            }
            if self.indexed {
                self.reindex(&key);
            }
        }
        self.waiting = changes.waiting;
        self.seq = changes.seq;
        self.done = changes.done;
        self.dropped = changes.dropped;
    }

    /// Fills the steps of matches saved before steps took more, and builds the index; once.
    fn prepare(&mut self, spec: &PatternSpec) {
        if self.indexed {
            return;
        }
        let slots = spec.slots();
        for run in self.runs.values_mut().flatten() {
            if run.steps.len() < run.events.len() {
                run.steps = slots[..run.events.len().min(slots.len())].to_vec();
            }
        }
        self.indexed = true;
        let keys: Vec<String> = self.runs.keys().cloned().collect();
        for key in keys {
            self.reindex(&key);
        }
    }

    /// The key's entry in the index, after its matches changed.
    fn reindex(&mut self, key: &str) {
        if let Some(old) = self.first.remove(key) {
            self.expiring.remove(&(old, key.to_string()));
        }
        if let Some(earliest) = self
            .runs
            .get(key)
            .and_then(|runs| runs.iter().map(|run| run.start).min())
        {
            self.first.insert(key.to_string(), earliest);
            self.expiring.insert((earliest, key.to_string()));
        }
    }

    fn changed(&mut self, key: &str) {
        if let Some(changed) = self.changed.as_mut() {
            changed.insert(key.to_string());
        }
    }

    /// Matches in progress, over the keys.
    pub fn in_progress(&self) -> usize {
        self.runs.values().map(Vec::len).sum()
    }

    /// Takes an event at `time`; one before the watermark matching reached is late: false.
    pub fn add(&mut self, key: &str, time: i64, event: &Value) -> bool {
        if self.done.is_some_and(|done| time < done) {
            return false;
        }
        self.seq += 1;
        self.waiting.push(Waiting {
            time,
            seq: self.seq,
            key: key.to_string(),
            event: event.clone(),
        });
        true
    }

    /// Matches the events at or before the watermark, in time order (in arrival order at
    /// the same time), and ends the matches whose limit it passed. Results in end order.
    pub fn advance(&mut self, spec: &PatternSpec, watermark: i64) -> Vec<Matched> {
        let watermark = self.done.map_or(watermark, |done| done.max(watermark));
        self.prepare(spec);
        let (mut ready, waiting): (Vec<Waiting>, Vec<Waiting>) = std::mem::take(&mut self.waiting)
            .into_iter()
            .partition(|w| w.time <= watermark);
        self.waiting = waiting;
        ready.sort_by_key(|w| (w.time, w.seq));
        let mut out = Vec::new();
        for event in ready {
            self.step(spec, event, &mut out);
        }
        self.done = Some(watermark);
        // Keys with a match whose limit the watermark passed (expire keeps one at the limit).
        while let Some((earliest, _)) = self.expiring.first()
            && earliest.saturating_add(spec.within_ms) < watermark
        {
            let (_, key) = self.expiring.pop_first().expect("first");
            self.first.remove(&key);
            let runs = self.runs.get_mut(&key).expect("indexed key");
            expire(spec, &key, runs, watermark, &mut out);
            if runs.is_empty() {
                self.runs.remove(&key);
            }
            self.reindex(&key);
            self.changed(&key);
        }
        out.sort_by(|a, b| (a.end, &a.key, a.start).cmp(&(b.end, &b.key, b.start)));
        out
    }

    fn step(&mut self, spec: &PatternSpec, waiting: Waiting, out: &mut Vec<Matched>) {
        let Waiting {
            time, key, event, ..
        } = waiting;
        let runs = self.runs.entry(key.clone()).or_default();
        expire(spec, &key, runs, time, out);
        if spec.without.as_ref().is_some_and(|c| c.matches(&event)) {
            runs.clear();
        }
        // A match that met a step with `without` and waits for the next one ends here.
        runs.retain(|run| {
            let Some(&last) = run.steps.last() else {
                return true;
            };
            // Past the step's least number of events: after it, before the next.
            let waits_for_next = taken(run, last) >= spec.steps[last].times.max(1);
            !(waits_for_next
                && spec.steps[last]
                    .without
                    .as_ref()
                    .is_some_and(|c| c.matches(&event)))
        });
        let absent = spec.absent();
        if absent.is_some_and(|step| step.when.matches(&event)) {
            runs.retain(|run| !spec.complete(run));
        }
        let mut found = None;
        for (index, run) in runs.iter_mut().enumerate() {
            let met = spec
                .next_steps(run)
                .into_iter()
                .find(|&s| spec.steps[s].when.matches(&event));
            if let Some(met) = met {
                run.events.push(event.clone());
                run.steps.push(met);
                if absent.is_none() && spec.complete(run) && !spec.steps[met].more {
                    found = Some(index);
                    break;
                }
            }
        }
        if let Some(index) = found {
            let run = runs.swap_remove(index);
            out.push(result(spec, &key, run, time));
            runs.clear();
        } else if let Some(first) = spec
            .next_steps(&Run::default())
            .into_iter()
            .find(|&s| spec.steps[s].when.matches(&event))
        {
            let run = Run {
                start: time,
                events: vec![event],
                steps: vec![first],
            };
            if absent.is_none() && spec.complete(&run) && !spec.steps[first].more {
                out.push(result(spec, &key, run, time));
                runs.clear();
            } else {
                runs.push(run);
                if runs.len() > MAX_RUNS_PER_KEY {
                    runs.remove(0);
                    self.dropped += 1;
                }
            }
        }
        if runs.is_empty() {
            self.runs.remove(&key);
        }
        if self.indexed {
            self.reindex(&key);
        }
        self.changed(&key);
    }
}

/// Ends the key's matches whose limit is before `now`: one waiting on an absent last step is
/// found (and drops the others), the rest are dropped.
fn expire(spec: &PatternSpec, key: &str, runs: &mut Vec<Run>, now: i64, out: &mut Vec<Matched>) {
    let absent = spec.absent().is_some();
    let mut index = 0;
    while index < runs.len() {
        let deadline = runs[index].start + spec.within_ms;
        if deadline >= now {
            index += 1;
            continue;
        }
        let run = runs.remove(index);
        if absent && spec.complete(&run) {
            out.push(result(spec, key, run, deadline));
            runs.clear();
            return;
        }
    }
}

fn result(spec: &PatternSpec, key: &str, run: Run, end: i64) -> Matched {
    let mut by_step: Vec<Vec<Value>> = vec![Vec::new(); spec.steps.len()];
    for (step, event) in run.steps.iter().zip(run.events) {
        by_step[*step].push(event);
    }
    let mut fields = Map::new();
    if spec.measures.is_empty() {
        for (index, (step, mut events)) in spec.steps.iter().zip(by_step).enumerate() {
            let value = if step.absent {
                Value::Null
            } else if spec.most(index) == 1 {
                events.pop().unwrap_or(Value::Null)
            } else {
                Value::Array(events)
            };
            fields.insert(step.name.clone(), value);
        }
    } else {
        for measure in &spec.measures {
            let events = measure
                .step
                .as_deref()
                .and_then(|name| spec.steps.iter().position(|s| s.name == name))
                .map_or(&[][..], |index| &by_step[index][..]);
            if !matches!(measure.how, How::Start | How::End) {
                fields.insert(measure.name.clone(), measure.value(events));
            }
        }
    }
    Matched {
        key: key.to_string(),
        start: run.start,
        end,
        fields,
    }
}

#[cfg(test)]
mod tests {
    use proptest::prelude::*;
    use serde_json::json;

    use super::*;

    fn test(field: &str, op: Op, value: Value) -> Test {
        Test {
            field: field.into(),
            op,
            value,
        }
    }

    fn step(name: &str, when: Vec<Test>) -> Step {
        Step {
            name: name.into(),
            when: Condition(when),
            times: 1,
            more: false,
            at_most: None,
            absent: false,
            without: None,
        }
    }

    fn small_then_large() -> PatternSpec {
        PatternSpec {
            key: Some("card".into()),
            key_as: None,
            within_ms: 600_000,
            measures: Vec::new(),
            steps: vec![
                step("small", vec![test("amount", Op::Lt, json!(1))]),
                step("large", vec![test("amount", Op::Gt, json!(500))]),
            ],
            without: Some(Condition(vec![test("type", Op::Eq, json!("reset"))])),
        }
    }

    /// Feeds (time, card, event) in order, advancing to each event's time; the matches.
    fn run(spec: &PatternSpec, events: &[(i64, &str, Value)]) -> Vec<Matched> {
        let mut patterns = Patterns::default();
        let mut out = Vec::new();
        for (time, card, event) in events {
            assert!(patterns.add(card, *time, event));
            out.extend(patterns.advance(spec, *time));
        }
        out
    }

    #[test]
    fn a_small_payment_then_a_large_one_within_the_limit_is_found_once() {
        let spec = small_then_large();
        let small = json!({"card": "c1", "amount": 0.5});
        let other = json!({"card": "c1", "amount": 20});
        let large = json!({"card": "c1", "amount": 900});
        let found = run(
            &spec,
            &[
                (0, "c1", small.clone()),
                (1_000, "c1", other),
                (2_000, "c2", json!({"card": "c2", "amount": 900})),
                (300_000, "c1", large.clone()),
                (301_000, "c1", json!({"card": "c1", "amount": 950})),
            ],
        );
        let [matched] = &found[..] else {
            panic!("{found:?}")
        };
        assert_eq!(
            (matched.key.as_str(), matched.start, matched.end),
            ("c1", 0, 300_000)
        );
        assert_eq!(
            Value::Object(matched.fields.clone()),
            json!({"small": small, "large": large})
        );
    }

    #[test]
    fn a_large_payment_after_the_limit_or_a_reset_is_not_a_match() {
        let spec = small_then_large();
        let small = || json!({"amount": 0.5});
        let large = || json!({"amount": 900});
        assert!(run(&spec, &[(0, "c1", small()), (600_001, "c1", large())]).is_empty());
        assert_eq!(
            run(&spec, &[(0, "c1", small()), (600_000, "c1", large())]).len(),
            1,
            "the limit is inclusive"
        );
        assert!(
            run(
                &spec,
                &[
                    (0, "c1", small()),
                    (10, "c1", json!({"type": "reset"})),
                    (20, "c1", large()),
                ]
            )
            .is_empty()
        );
        // A small payment after the reset starts again.
        assert_eq!(
            run(
                &spec,
                &[
                    (0, "c1", small()),
                    (10, "c1", json!({"type": "reset"})),
                    (20, "c1", small()),
                    (30, "c1", large()),
                ]
            )[0]
            .start,
            20
        );
    }

    #[test]
    fn three_failures_then_a_success_takes_the_three_in_a_list() {
        let spec = PatternSpec {
            key: Some("user".into()),
            key_as: Some("user".into()),
            within_ms: 300_000,
            measures: Vec::new(),
            steps: vec![
                Step {
                    times: 3,
                    ..step("failures", vec![test("ok", Op::Eq, json!(false))])
                },
                step("success", vec![test("ok", Op::Eq, json!(true))]),
            ],
            without: None,
        };
        let fail = |n: i64| json!({"ok": false, "n": n});
        let found = run(
            &spec,
            &[
                (0, "u", fail(1)),
                (10, "u", fail(2)),
                (20, "u", json!({"ok": true})),
                (30, "u", fail(3)),
                (40, "u", fail(4)),
                (50, "u", fail(5)),
                (60, "u", fail(6)),
                (70, "u", json!({"ok": true, "n": 7})),
            ],
        );
        let [matched] = &found[..] else {
            panic!("{found:?}")
        };
        // Other events may come between steps: the success at 20 leaves the match from
        // fail 1 waiting for its third failure. The earliest match in progress ends first
        // and drops the others.
        assert_eq!((matched.start, matched.end), (0, 70));
        assert_eq!(
            matched.fields["failures"],
            json!([fail(1), fail(2), fail(3)])
        );
        assert_eq!(matched.fields["success"], json!({"ok": true, "n": 7}));
    }

    fn measure(name: &str, how: How, step: Option<&str>, field: Option<&str>) -> Measure {
        Measure {
            name: name.into(),
            how,
            step: step.map(Into::into),
            field: field.map(Into::into),
        }
    }

    #[test]
    fn measures_take_a_steps_first_last_and_aggregates_in_place_of_its_events() {
        let mut spec = small_then_large();
        spec.steps[0].times = 3;
        spec.measures = vec![
            measure("first_small", How::First, Some("small"), Some("amount")),
            measure("last_small", How::Last, Some("small"), Some("amount")),
            measure("smalls", How::Count, Some("small"), None),
            measure("with_shop", How::Count, Some("small"), Some("shop")),
            measure("total", How::Sum, Some("small"), Some("amount")),
            measure("least", How::Min, Some("small"), Some("amount")),
            measure("most", How::Max, Some("small"), Some("amount")),
            measure("mean", How::Avg, Some("small"), Some("amount")),
            measure("shop", How::Last, Some("large"), Some("shop.id")),
            measure("missing", How::Avg, Some("large"), Some("nothing")),
            measure("started", How::Start, None, None),
        ];
        assert_eq!(spec.check(), Ok(()));
        let found = run(
            &spec,
            &[
                (0, "c1", json!({"amount": 0.25, "shop": "a"})),
                (10, "c1", json!({"amount": "0.5"})),
                (20, "c1", json!({"amount": 0.75, "shop": null})),
                (30, "c1", json!({"amount": 900, "shop": {"id": "s9"}})),
            ],
        );
        let [matched] = &found[..] else {
            panic!("{found:?}")
        };
        // Numbers in text count as numbers, as in windows; start is the engine's to write.
        assert_eq!(
            Value::Object(matched.fields.clone()),
            json!({
                "first_small": 0.25, "last_small": 0.75, "smalls": 3, "with_shop": 1,
                "total": 1.5, "least": 0.25, "most": 0.75, "mean": 0.5, "shop": "s9",
                "missing": null,
            })
        );
    }

    #[test]
    fn measures_that_read_nothing_are_refused() {
        let refused = |measures: Vec<Measure>, absent: bool| {
            let mut spec = small_then_large();
            spec.steps[1].absent = absent;
            spec.measures = measures;
            spec.check().unwrap_err()
        };
        let first = |step, field| measure("m", How::First, step, field);
        assert!(refused(vec![first(Some("other"), Some("a"))], false).contains("names one"));
        assert!(refused(vec![first(Some("small"), None)], false).contains("names a field"));
        assert!(refused(vec![first(Some("large"), Some("a"))], true).contains("absent"));
        assert!(refused(vec![first(Some("small"), Some("a")); 2], false).contains("two"));
        assert!(
            refused(vec![measure("key", How::Count, Some("small"), None)], false).contains("key")
        );
        assert!(
            refused(vec![measure("m", How::End, Some("small"), None)], false).contains("no step")
        );
    }

    #[test]
    fn a_steps_without_drops_a_match_only_between_that_step_and_the_next() {
        let status = |s: &str| json!({"status": s});
        let mut started = step("started", vec![test("status", Op::Eq, json!("started"))]);
        started.without = Some(Condition(vec![test("status", Op::Eq, json!("cancel"))]));
        let spec = PatternSpec {
            key: None,
            key_as: None,
            within_ms: 1_000,
            measures: Vec::new(),
            steps: vec![
                started,
                step("paid", vec![test("status", Op::Eq, json!("paid"))]),
                step("shipped", vec![test("status", Op::Eq, json!("shipped"))]),
            ],
            without: None,
        };
        // A cancel between started and paid ends the match.
        let found = run(
            &spec,
            &[
                (0, "o", status("started")),
                (10, "o", status("cancel")),
                (20, "o", status("paid")),
                (30, "o", status("shipped")),
            ],
        );
        assert!(found.is_empty(), "{found:?}");
        // After paid, the started step's without no longer applies.
        let found = run(
            &spec,
            &[
                (0, "o", status("started")),
                (10, "o", status("paid")),
                (20, "o", status("cancel")),
                (30, "o", status("shipped")),
            ],
        );
        assert_eq!(found.len(), 1);
        // A cancel before the start drops nothing: the match starts after it.
        let found = run(
            &spec,
            &[
                (0, "o", status("cancel")),
                (10, "o", status("started")),
                (20, "o", status("paid")),
                (30, "o", status("shipped")),
            ],
        );
        assert_eq!((found.len(), found[0].start), (1, 10));
    }

    #[test]
    fn a_without_before_an_absent_step_keeps_a_cancelled_start_from_being_found() {
        let mut started = step("started", vec![test("status", Op::Eq, json!("started"))]);
        started.without = Some(Condition(vec![test("status", Op::Eq, json!("cancel"))]));
        let spec = PatternSpec {
            key: Some("payment".into()),
            key_as: None,
            within_ms: 1_000,
            measures: Vec::new(),
            steps: vec![
                started,
                Step {
                    absent: true,
                    ..step(
                        "completed",
                        vec![test("status", Op::Eq, json!("completed"))],
                    )
                },
            ],
            without: None,
        };
        let mut patterns = Patterns::default();
        patterns.add("p1", 0, &json!({"status": "started"}));
        patterns.add("p2", 0, &json!({"status": "started"}));
        patterns.add("p2", 500, &json!({"status": "cancel"}));
        let found = patterns.advance(&spec, 2_000);
        let keys: Vec<&str> = found.iter().map(|m| m.key.as_str()).collect();
        assert_eq!(keys, ["p1"]);
    }

    #[test]
    fn a_start_without_its_end_is_found_when_the_watermark_passes_the_deadline() {
        let spec = PatternSpec {
            key: Some("payment".into()),
            key_as: None,
            within_ms: 1_000,
            measures: Vec::new(),
            steps: vec![
                step("started", vec![test("status", Op::Eq, json!("started"))]),
                Step {
                    absent: true,
                    ..step(
                        "completed",
                        vec![test("status", Op::Eq, json!("completed"))],
                    )
                },
            ],
            without: None,
        };
        let mut patterns = Patterns::default();
        let started = json!({"status": "started"});
        patterns.add("p1", 0, &started);
        patterns.add("p2", 100, &started);
        patterns.add("p2", 900, &json!({"status": "completed"}));
        assert!(patterns.advance(&spec, 900).is_empty());
        assert!(
            patterns.advance(&spec, 1_000).is_empty(),
            "an event at the deadline may still come"
        );
        let found = patterns.advance(&spec, 1_001);
        let [matched] = &found[..] else {
            panic!("{found:?}")
        };
        assert_eq!(
            (matched.key.as_str(), matched.start, matched.end),
            ("p1", 0, 1_000)
        );
        assert_eq!(
            Value::Object(matched.fields.clone()),
            json!({"started": started, "completed": null})
        );
        assert_eq!(patterns.in_progress(), 0);

        // A completion after the deadline does not undo it.
        let mut patterns = Patterns::default();
        patterns.add("p1", 0, &started);
        patterns.add("p1", 2_000, &json!({"status": "completed"}));
        assert_eq!(patterns.advance(&spec, 2_000).len(), 1);
    }

    #[test]
    fn events_wait_for_the_watermark_and_older_ones_are_late() {
        let spec = small_then_large();
        let mut patterns = Patterns::default();
        // The large payment comes first but happened after the small one.
        patterns.add("c1", 500, &json!({"amount": 900}));
        patterns.add("c1", 100, &json!({"amount": 0.5}));
        assert!(patterns.advance(&spec, 400).is_empty());
        assert_eq!(patterns.advance(&spec, 500).len(), 1);
        assert!(!patterns.add("c1", 499, &json!({"amount": 0.5})), "late");
        assert!(
            patterns.add("c1", 500, &json!({"amount": 0.5})),
            "at the watermark"
        );
    }

    #[test]
    fn conditions_compare_numbers_by_value_and_text_by_characters() {
        let event = json!({"a": {"b": "12.5"}, "n": 3, "s": "2026-10-21", "nil": null});
        let meets = |field: &str, op: Op, value: Value| test(field, op, value).matches(&event);
        assert!(meets("a.b", Op::Gt, json!(9)));
        assert!(meets("n", Op::Eq, json!(3.0)));
        assert!(meets("n", Op::In, json!([1, 3])));
        assert!(meets("s", Op::Ge, json!("2026-01-01")));
        assert!(meets("missing", Op::Ne, json!(1)));
        assert!(meets("nil", Op::Exists, json!(false)));
        assert!(meets("n", Op::Exists, Value::Null));
        assert!(!meets("missing", Op::Lt, json!(1)));
        assert!(!meets("s", Op::Lt, json!(5)), "text against a number");
        assert!(Condition::default().matches(&event));
    }

    #[test]
    fn specs_that_cannot_match_are_refused() {
        let mut spec = small_then_large();
        spec.steps[0].absent = true;
        assert!(spec.check().unwrap_err().contains("only the last"));
        let mut spec = small_then_large();
        spec.steps[1].name = "small".into();
        assert!(spec.check().unwrap_err().contains("two steps"));
        let mut spec = small_then_large();
        spec.steps[0].name = "pattern_end".into();
        assert!(spec.check().is_err());
        let mut spec = small_then_large();
        spec.within_ms = 0;
        assert!(spec.check().is_err());
        let mut spec = small_then_large();
        spec.steps[1].without = Some(Condition(vec![]));
        assert!(spec.check().unwrap_err().contains("no step after it"));
        let mut spec = small_then_large();
        spec.steps[0].without = Some(Condition(vec![test("x", Op::In, json!(1))]));
        assert!(spec.check().unwrap_err().contains("list"));
        let mut spec = small_then_large();
        spec.steps[0].when.0[0].op = Op::In;
        assert!(spec.check().unwrap_err().contains("list"));
        let mut spec = small_then_large();
        spec.steps = vec![Step {
            absent: true,
            ..step("only", vec![])
        }];
        assert!(spec.check().is_err());
        assert!(small_then_large().check().is_ok());
    }

    #[test]
    fn a_first_step_every_event_meets_keeps_a_bounded_number_of_matches() {
        let spec = PatternSpec {
            key: None,
            key_as: None,
            within_ms: i64::MAX / 2,
            measures: Vec::new(),
            steps: vec![
                step("any", vec![]),
                step("never", vec![test("x", Op::Exists, Value::Null)]),
            ],
            without: None,
        };
        let mut patterns = Patterns::default();
        for time in 0..(i64::try_from(MAX_RUNS_PER_KEY).unwrap_or(i64::MAX) + 5) {
            patterns.add("", time, &json!({}));
        }
        assert!(patterns.advance(&spec, i64::MAX / 4).is_empty());
        assert_eq!(patterns.in_progress(), MAX_RUNS_PER_KEY);
        assert_eq!(patterns.dropped, 5);
    }

    #[test]
    fn a_snapshot_resumes_where_it_was() {
        let spec = small_then_large();
        let mut patterns = Patterns::default();
        patterns.add("c1", 0, &json!({"amount": 0.5}));
        patterns.add("c1", 50, &json!({"amount": 900}));
        assert!(patterns.advance(&spec, 10).is_empty());
        let saved = serde_json::to_vec(&patterns).unwrap();
        let mut restored: Patterns = serde_json::from_slice(&saved).unwrap();
        assert_eq!(restored, patterns);
        assert_eq!(restored.advance(&spec, 50).len(), 1);
    }

    fn amounts(found: &Matched, step: &str) -> Vec<f64> {
        found.fields[step]
            .as_array()
            .unwrap()
            .iter()
            .map(|e| e["amount"].as_f64().unwrap())
            .collect()
    }

    #[test]
    fn a_step_that_takes_more_takes_every_event_that_meets_it_until_the_next_step() {
        // S+ L: small payments, then a large one.
        let mut spec = small_then_large();
        spec.steps[0].more = true;
        let pay = |amount: f64| json!({"card": "c1", "amount": amount});
        let found = run(
            &spec,
            &[
                (0, "c1", pay(0.5)),
                (10, "c1", pay(20.0)),
                (20, "c1", pay(0.25)),
                (30, "c1", pay(0.75)),
                (40, "c1", pay(900.0)),
                (50, "c1", pay(0.1)),
            ],
        );
        // The oldest match took every small payment; the others were dropped with it.
        assert_eq!(found.len(), 1);
        assert_eq!(amounts(&found[0], "small"), [0.5, 0.25, 0.75]);
        assert_eq!(found[0].fields["large"]["amount"], 900.0);
        assert_eq!((found[0].start, found[0].end), (0, 40));

        // F{3,} S: three or more failures, then a success; two are not enough.
        let mut spec = small_then_large();
        spec.steps[0].times = 3;
        spec.steps[0].more = true;
        let found = run(
            &spec,
            &[
                (0, "c1", pay(0.5)),
                (10, "c1", pay(0.5)),
                (20, "c1", pay(900.0)),
            ],
        );
        assert!(found.is_empty());
        let found = run(
            &spec,
            &[
                (0, "c1", pay(0.5)),
                (10, "c1", pay(0.5)),
                (20, "c1", pay(0.5)),
                (30, "c1", pay(0.5)),
                (40, "c1", pay(900.0)),
            ],
        );
        assert_eq!(amounts(&found[0], "small"), [0.5, 0.5, 0.5, 0.5]);

        // Measures over the repeated step: count and sum of all its events.
        let mut spec = small_then_large();
        spec.steps[0].more = true;
        spec.measures = vec![
            measure("smalls", How::Count, Some("small"), None),
            measure("total", How::Sum, Some("small"), Some("amount")),
        ];
        let found = run(
            &spec,
            &[
                (0, "c1", pay(0.5)),
                (10, "c1", pay(0.25)),
                (20, "c1", pay(900.0)),
            ],
        );
        assert_eq!(found[0].fields["smalls"], 2);
        assert_eq!(found[0].fields["total"], 0.75);
    }

    #[test]
    fn a_step_that_takes_more_before_an_absent_one_ends_at_the_limit() {
        // Started, then one or more progress events, then no completion within the limit.
        let spec = PatternSpec {
            key: None,
            key_as: None,
            within_ms: 100,
            measures: Vec::new(),
            without: None,
            steps: vec![
                step("started", vec![test("type", Op::Eq, json!("start"))]),
                Step {
                    more: true,
                    at_most: None,
                    without: Some(Condition(vec![test("type", Op::Eq, json!("cancel"))])),
                    ..step("progress", vec![test("type", Op::Eq, json!("progress"))])
                },
                Step {
                    absent: true,
                    ..step("completed", vec![test("type", Op::Eq, json!("done"))])
                },
            ],
        };
        let event = |kind: &str| json!({"type": kind});
        let found = run(
            &spec,
            &[
                (0, "k", event("start")),
                (10, "k", event("progress")),
                (20, "k", event("progress")),
                (200, "k", event("other")),
            ],
        );
        assert_eq!(found.len(), 1);
        assert_eq!(found[0].fields["progress"].as_array().unwrap().len(), 2);
        assert_eq!(found[0].end, 100);
        // A completion, or the step's without while it takes more, ends the match.
        for last in ["done", "cancel"] {
            let found = run(
                &spec,
                &[
                    (0, "k", event("start")),
                    (10, "k", event("progress")),
                    (20, "k", event(last)),
                    (200, "k", event("other")),
                ],
            );
            assert!(found.is_empty(), "{last}: {found:?}");
        }
    }

    fn letters(found: &Matched, step: &str) -> Value {
        match &found.fields[step] {
            Value::Array(events) => Value::from(
                events
                    .iter()
                    .map(|e| e["l"].as_str().unwrap().to_string())
                    .collect::<Vec<_>>(),
            ),
            Value::Null => Value::Null,
            event => event["l"].clone(),
        }
    }

    fn abc(middle: Step, first_optional: bool) -> PatternSpec {
        let letter = |l: &str| vec![test("l", Op::Eq, json!(l))];
        let mut first = step("a", letter("a"));
        if first_optional {
            first.times = 0;
        }
        PatternSpec {
            key: None,
            key_as: None,
            within_ms: 1_000,
            measures: Vec::new(),
            without: None,
            steps: vec![
                first,
                Step {
                    when: Condition(letter("b")),
                    ..middle
                },
                step("c", letter("c")),
            ],
        }
    }

    fn feed(spec: &PatternSpec, letters: &str) -> Vec<Matched> {
        let events: Vec<(i64, &str, Value)> = letters
            .chars()
            .enumerate()
            .map(|(i, l)| {
                (
                    i64::try_from(i).unwrap_or(i64::MAX),
                    "k",
                    json!({"l": l.to_string()}),
                )
            })
            .collect();
        run(spec, &events)
    }

    #[test]
    fn optional_steps_may_be_passed_and_take_at_most_one_or_any_number() {
        // A B* C
        let star = abc(
            Step {
                times: 0,
                more: true,
                at_most: None,
                ..step("b", vec![])
            },
            false,
        );
        star.check().unwrap();
        let found = feed(&star, "ac");
        assert_eq!(letters(&found[0], "b"), json!([]));
        let found = feed(&star, "abxbc");
        assert_eq!(letters(&found[0], "b"), json!(["b", "b"]));
        assert_eq!(letters(&found[0], "c"), "c");

        // A B? C: one B at most; a second is another event between the steps.
        let optional = abc(
            Step {
                times: 0,
                ..step("b", vec![])
            },
            false,
        );
        let found = feed(&optional, "ac");
        assert_eq!(letters(&found[0], "b"), Value::Null);
        let found = feed(&optional, "abbc");
        assert_eq!(letters(&found[0], "b"), "b");
        assert_eq!((found[0].start, found[0].end), (0, 3));

        // A? B C: a match may start past the optional first step.
        let leading = abc(step("b", vec![]), true);
        let found = feed(&leading, "xbc");
        assert_eq!(letters(&found[0], "a"), Value::Null);
        assert_eq!(found[0].start, 1);
        let found = feed(&leading, "abc");
        assert_eq!(letters(&found[0], "a"), "a");
        assert_eq!(found[0].start, 0);
    }

    #[test]
    fn a_step_takes_at_most_its_bound() {
        // A B{1,2} C: two Bs at most, in a list; a third is another event between the steps.
        let bounded = abc(
            Step {
                at_most: Some(2),
                ..step("b", vec![])
            },
            false,
        );
        bounded.check().unwrap();
        let found = feed(&bounded, "abbbc");
        assert_eq!(letters(&found[0], "b"), json!(["b", "b"]));
        let found = feed(&bounded, "abc");
        assert_eq!(letters(&found[0], "b"), json!(["b"]));
        assert!(feed(&bounded, "ac").is_empty());
        // B{0,3}: none to three.
        let none_to_three = abc(
            Step {
                times: 0,
                at_most: Some(3),
                ..step("b", vec![])
            },
            false,
        );
        assert_eq!(letters(&feed(&none_to_three, "ac")[0], "b"), json!([]));

        let refused = |step: Step| abc(step, false).check().unwrap_err();
        for wrong in [
            Step {
                at_most: Some(0),
                ..step("b", vec![])
            },
            Step {
                times: 3,
                at_most: Some(2),
                ..step("b", vec![])
            },
            Step {
                more: true,
                at_most: Some(2),
                ..step("b", vec![])
            },
        ] {
            assert!(refused(wrong).contains("takes at most"));
        }
        let mut last = small_then_large();
        last.steps[1].at_most = Some(2);
        assert!(
            last.check()
                .unwrap_err()
                .contains("would never end a match")
        );
    }

    #[test]
    fn a_pattern_ends_with_a_step_it_must_meet() {
        let mut spec = small_then_large();
        spec.steps[1].times = 0;
        assert!(spec.check().unwrap_err().contains("an optional step"));
        let mut spec = small_then_large();
        spec.steps[0].times = 0;
        spec.steps[1].times = 0;
        spec.steps[1].absent = true;
        let error = spec.check().unwrap_err();
        assert!(error.contains("takes no times"), "{error}");
        let mut spec = small_then_large();
        spec.steps[0].times = 0;
        spec.steps[1].absent = true;
        assert!(spec.check().unwrap_err().contains("not optional"));
    }

    #[test]
    fn a_last_step_cannot_take_more() {
        let mut spec = small_then_large();
        spec.steps[1].more = true;
        let error = spec.check().unwrap_err();
        assert!(error.contains("would never end a match"), "{error}");
        let mut spec = small_then_large();
        spec.steps[1].absent = true;
        spec.steps[1].more = true;
        assert!(
            spec.check()
                .unwrap_err()
                .contains("absent step large takes no times")
        );
    }

    #[test]
    fn a_snapshot_from_before_steps_took_more_resumes() {
        // Matches in progress were kept as their events alone.
        let spec = small_then_large();
        let saved = json!({
            "waiting": [], "seq": 1, "done": 10,
            "runs": {"c1": [{"start": 0, "events": [{"amount": 0.5}]}]},
        });
        let mut patterns: Patterns = serde_json::from_value(saved).unwrap();
        patterns.add("c1", 50, &json!({"amount": 900}));
        let found = patterns.advance(&spec, 50);
        assert_eq!(found.len(), 1);
        assert_eq!(found[0].fields["small"]["amount"], 0.5);
    }

    proptest! {
        /// Matches whose limit the watermark passed are ended for every key (as looking at
        /// every key did), and a copy kept in step by the recorded changes stays equal.
        #[test]
        fn changes_keep_a_copy_equal_and_expiry_misses_no_key(
            batches in proptest::collection::vec(
                proptest::collection::vec((0usize..5, 0i64..40_000, 0usize..3), 0..15),
                1..12,
            ),
        ) {
            let mut spec = small_then_large();
            spec.within_ms = 5_000;
            let mut patterns = Patterns::default();
            patterns.track_changes();
            let mut copy = Patterns::default();
            let mut latest = 0i64;
            for batch in batches {
                for (card, time, kind) in batch {
                    let amount = [0.5, 20.0, 900.0][kind];
                    let event = json!({"card": format!("c{card}"), "amount": amount});
                    patterns.add(&format!("c{card}"), time, &event);
                    latest = latest.max(time);
                }
                let watermark = latest - 2_000;
                patterns.advance(&spec, watermark);
                let done = patterns.done.unwrap();
                for (key, runs) in &patterns.runs {
                    for run in runs {
                        prop_assert!(run.start + spec.within_ms >= done, "{key} kept a match past its limit");
                    }
                }
                copy.apply_changes(patterns.take_changes());
                prop_assert_eq!(&copy, &patterns);
            }
        }
    }

    proptest! {
        /// Events out of order by no more than the lateness give the same matches as the
        /// same events in order, however the watermark moves.
        #[test]
        fn disorder_within_the_lateness_changes_nothing(
            events in prop::collection::vec((0i64..2_000, 0u8..3, 0u8..4, 0i64..500), 1..60),
            shape in 0u8..4,
        ) {
            let mut spec = PatternSpec {
                within_ms: 300 * 64,
                measures: Vec::new(),
                ..small_then_large()
            };
            // The first step once, one or more, any number, or at most once.
            spec.steps[0].more = shape == 1 || shape == 2;
            spec.steps[0].times = u32::from(shape < 2);
            let lateness = 500 * 64;
            let value = |kind: u8| match kind {
                0 => json!({"amount": 0.5}),
                1 => json!({"amount": 900}),
                2 => json!({"type": "reset"}),
                _ => json!({"amount": 20}),
            };
            // Distinct times, so the order of events is their time order.
            let events: Vec<(i64, String, Value, i64)> = events
                .iter()
                .enumerate()
                .map(|(i, (t, card, kind, jitter))| {
                    (t * 64 + i64::try_from(i).unwrap_or(i64::MAX), card.to_string(), value(*kind), jitter * 64)
                })
                .collect();
            let mut expected = Patterns::default();
            for (time, card, event, _) in &events {
                expected.add(card, *time, event);
            }
            let expected = expected.advance(&spec, i64::MAX / 2);

            // Each event arrives up to the lateness after its time.
            let mut arrival: Vec<&(i64, String, Value, i64)> = events.iter().collect();
            arrival.sort_by_key(|(time, _, _, jitter)| (time + jitter, *time));
            let mut patterns = Patterns::default();
            let mut found = Vec::new();
            let mut latest = i64::MIN;
            for (time, card, event, _) in arrival {
                prop_assert!(patterns.add(card, *time, event));
                latest = latest.max(*time);
                found.extend(patterns.advance(&spec, latest - lateness));
            }
            found.extend(patterns.advance(&spec, i64::MAX / 2));
            found.sort_by(|a, b| (a.end, &a.key, a.start).cmp(&(b.end, &b.key, b.start)));
            prop_assert_eq!(found, expected);
        }
    }
}
