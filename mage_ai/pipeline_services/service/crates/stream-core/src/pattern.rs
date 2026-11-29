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
//! - Other events may come between two steps. A step with `times: n` takes n events.
//! - Every event that meets the first step starts a match of its own; a match ends when its
//!   last step is met no later than `within` after its first event.
//! - An event that meets `without` drops the key's matches in progress. A step's own
//!   `without` drops a match that met the step and waits for the next (Flink's
//!   notFollowedBy): "started, then completed, without a cancel in between".
//! - A last step with `absent` is met when no event meets it until `within` after the first
//!   event: the match ends when the watermark passes that deadline.
//! - A match found drops the key's other matches in progress (Flink's skip past last
//!   event), so one occurrence gives one result.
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

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Step {
    /// The result's field for the step's event (a list of them with `times` above 1).
    pub name: String,
    #[serde(default)]
    pub when: Condition,
    #[serde(default = "one")]
    pub times: u32,
    /// The last step only: met when no event meets it within the limit.
    #[serde(default)]
    pub absent: bool,
    /// An event that meets it after this step, before the next, drops the match.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub without: Option<Condition>,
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
            if step.times == 0 {
                return Err(format!("step {} has times above 0", step.name));
            }
            if step.absent && index + 1 != self.steps.len() {
                return Err(format!(
                    "step {} is absent; only the last step can be",
                    step.name
                ));
            }
            if step.absent && step.times != 1 {
                return Err(format!("absent step {} takes no times", step.name));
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
        for test in self.without.iter().flat_map(|c| &c.0) {
            test.check()?;
        }
        Ok(())
    }

    /// The step each event of a match meets, in order; the absent step is not among them.
    fn slots(&self) -> Vec<usize> {
        self.steps
            .iter()
            .enumerate()
            .filter(|(_, s)| !s.absent)
            .flat_map(|(index, s)| std::iter::repeat_n(index, s.times as usize))
            .collect()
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
    pub fields: Map<String, Value>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
struct Waiting {
    time: i64,
    seq: u64,
    key: String,
    event: Value,
}

/// A match in progress: the events it met, in order.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
struct Run {
    start: i64,
    events: Vec<Value>,
}

/// The matching of one partition.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct Patterns {
    /// Events the watermark has not passed yet.
    waiting: Vec<Waiting>,
    seq: u64,
    /// The watermark matching has reached; an event before it is late.
    done: Option<i64>,
    /// key -> matches in progress, oldest first.
    runs: BTreeMap<String, Vec<Run>>,
    /// Matches in progress dropped for MAX_RUNS_PER_KEY.
    #[serde(default)]
    pub dropped: u64,
}

impl Patterns {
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
        let (mut ready, waiting): (Vec<Waiting>, Vec<Waiting>) = std::mem::take(&mut self.waiting)
            .into_iter()
            .partition(|w| w.time <= watermark);
        self.waiting = waiting;
        ready.sort_by_key(|w| (w.time, w.seq));
        let slots = spec.slots();
        let mut out = Vec::new();
        for event in ready {
            self.step(spec, &slots, event, &mut out);
        }
        self.done = Some(watermark);
        let keys: Vec<String> = self.runs.keys().cloned().collect();
        for key in keys {
            let runs = self.runs.get_mut(&key).expect("present");
            expire(spec, &slots, &key, runs, watermark, &mut out);
            if runs.is_empty() {
                self.runs.remove(&key);
            }
        }
        out.sort_by(|a, b| (a.end, &a.key, a.start).cmp(&(b.end, &b.key, b.start)));
        out
    }

    fn step(
        &mut self,
        spec: &PatternSpec,
        slots: &[usize],
        waiting: Waiting,
        out: &mut Vec<Matched>,
    ) {
        let Waiting {
            time, key, event, ..
        } = waiting;
        let runs = self.runs.entry(key.clone()).or_default();
        expire(spec, slots, &key, runs, time, out);
        if spec.without.as_ref().is_some_and(|c| c.matches(&event)) {
            runs.clear();
        }
        // A match that met a step with `without` and waits for the next one ends here.
        runs.retain(|run| {
            let met = run.events.len();
            let Some(&last) = met.checked_sub(1).and_then(|i| slots.get(i)) else {
                return true;
            };
            let waits_for_next = slots.get(met).is_none_or(|next| *next != last);
            !(waits_for_next
                && spec.steps[last]
                    .without
                    .as_ref()
                    .is_some_and(|c| c.matches(&event)))
        });
        let absent = spec.absent();
        if absent.is_some_and(|step| step.when.matches(&event)) {
            runs.retain(|run| run.events.len() < slots.len());
        }
        let mut found = None;
        for (index, run) in runs.iter_mut().enumerate() {
            let next = run.events.len();
            if next < slots.len() && spec.steps[slots[next]].when.matches(&event) {
                run.events.push(event.clone());
                if run.events.len() == slots.len() && absent.is_none() {
                    found = Some(index);
                    break;
                }
            }
        }
        if let Some(index) = found {
            let run = runs.swap_remove(index);
            out.push(result(spec, slots, &key, run, time));
            runs.clear();
        } else if spec.steps[slots[0]].when.matches(&event) {
            let run = Run {
                start: time,
                events: vec![event],
            };
            if slots.len() == 1 && absent.is_none() {
                out.push(result(spec, slots, &key, run, time));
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
    }
}

/// Ends the key's matches whose limit is before `now`: one waiting on an absent last step is
/// found (and drops the others), the rest are dropped.
fn expire(
    spec: &PatternSpec,
    slots: &[usize],
    key: &str,
    runs: &mut Vec<Run>,
    now: i64,
    out: &mut Vec<Matched>,
) {
    let absent = spec.absent().is_some();
    let mut index = 0;
    while index < runs.len() {
        let deadline = runs[index].start + spec.within_ms;
        if deadline >= now {
            index += 1;
            continue;
        }
        let run = runs.remove(index);
        if absent && run.events.len() == slots.len() {
            out.push(result(spec, slots, key, run, deadline));
            runs.clear();
            return;
        }
    }
}

fn result(spec: &PatternSpec, slots: &[usize], key: &str, run: Run, end: i64) -> Matched {
    let mut fields = Map::new();
    let mut events = run.events.into_iter();
    for (index, step) in spec.steps.iter().enumerate() {
        let value = if step.absent {
            Value::Null
        } else if step.times == 1 {
            events.next().unwrap_or(Value::Null)
        } else {
            Value::Array(
                events
                    .by_ref()
                    .take(slots.iter().filter(|s| **s == index).count())
                    .collect(),
            )
        };
        fields.insert(step.name.clone(), value);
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
            absent: false,
            without: None,
        }
    }

    fn small_then_large() -> PatternSpec {
        PatternSpec {
            key: Some("card".into()),
            key_as: None,
            within_ms: 600_000,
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

    #[test]
    fn a_steps_without_drops_a_match_only_between_that_step_and_the_next() {
        let status = |s: &str| json!({"status": s});
        let mut started = step("started", vec![test("status", Op::Eq, json!("started"))]);
        started.without = Some(Condition(vec![test("status", Op::Eq, json!("cancel"))]));
        let spec = PatternSpec {
            key: None,
            key_as: None,
            within_ms: 1_000,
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
            steps: vec![
                step("any", vec![]),
                step("never", vec![test("x", Op::Exists, Value::Null)]),
            ],
            without: None,
        };
        let mut patterns = Patterns::default();
        for time in 0..(MAX_RUNS_PER_KEY as i64 + 5) {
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

    proptest! {
        /// Events out of order by no more than the lateness give the same matches as the
        /// same events in order, however the watermark moves.
        #[test]
        fn disorder_within_the_lateness_changes_nothing(
            events in prop::collection::vec((0i64..2_000, 0u8..3, 0u8..4, 0i64..500), 1..60),
        ) {
            let spec = PatternSpec {
                within_ms: 300 * 64,
                ..small_then_large()
            };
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
                    (t * 64 + i as i64, card.to_string(), value(*kind), jitter * 64)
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
