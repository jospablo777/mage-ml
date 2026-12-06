//! Windows over event time: tumbling, hopping and session windows per key, each holding
//! the aggregates a stream asks for (count, sum, min, max, average, distinct count). A window
//! closes when its partition's watermark passes its end; closing it gives its result once.
//! No I/O: the engine feeds events and watermarks and keeps snapshots.
//!
//! Times are milliseconds since the Unix epoch; a window covers [start, end).

use std::collections::{BTreeMap, BTreeSet};

use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case", tag = "type")]
pub enum WindowKind {
    Tumbling {
        size_ms: i64,
    },
    /// Windows of `size_ms` starting every `slide_ms`; an event is in each that covers it.
    Hopping {
        size_ms: i64,
        slide_ms: i64,
    },
    /// A key's events no more than `gap_ms` apart, in one window that ends `gap_ms` after
    /// its last event.
    Session {
        gap_ms: i64,
    },
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Aggregate {
    Count,
    Sum(String),
    Min(String),
    Max(String),
    Avg(String),
    Distinct(String),
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct WindowSpec {
    /// The field that keys the windows (`a.b` for a nested one); none keeps one set of
    /// windows for all events.
    #[serde(default)]
    pub key: Option<String>,
    /// The result's field for the key: `key` unless named (a SQL window's group column).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub key_as: Option<String>,
    pub kind: WindowKind,
    /// Output field and its aggregate, in order.
    pub aggregates: Vec<(String, Aggregate)>,
}

impl WindowSpec {
    /// The result's field that holds the key.
    pub fn key_field(&self) -> &str {
        self.key_as.as_deref().unwrap_or("key")
    }

    pub fn check(&self) -> Result<(), String> {
        match self.kind {
            WindowKind::Tumbling { size_ms } if size_ms <= 0 => {
                return Err("a tumbling window's size is above 0".into());
            }
            WindowKind::Hopping { size_ms, slide_ms } if size_ms <= 0 || slide_ms <= 0 => {
                return Err("a hopping window's size and slide are above 0".into());
            }
            WindowKind::Hopping { size_ms, slide_ms } if size_ms % slide_ms != 0 => {
                return Err("a hopping window's size is a whole number of slides".into());
            }
            WindowKind::Session { gap_ms } if gap_ms <= 0 => {
                return Err("a session window's gap is above 0".into());
            }
            _ => {}
        }
        if self.aggregates.is_empty() {
            return Err("a window has at least one aggregate".into());
        }
        let names: BTreeSet<&str> = self.aggregates.iter().map(|(n, _)| n.as_str()).collect();
        if names.len() != self.aggregates.len() {
            return Err("two aggregates have the same name".into());
        }
        for reserved in [self.key_field(), "window_start", "window_end"] {
            if names.contains(reserved) {
                return Err(format!("{reserved} is a field of every window's result"));
            }
        }
        Ok(())
    }
}

/// One window's running aggregates; one slot per aggregate of the spec.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct Accumulator {
    pub count: u64,
    /// Per aggregate: values seen, their sum, min and max.
    pub seen: Vec<u64>,
    pub sum: Vec<f64>,
    pub min: Vec<Option<f64>>,
    pub max: Vec<Option<f64>>,
    pub distinct: Vec<BTreeSet<String>>,
}

impl Accumulator {
    fn new(slots: usize) -> Accumulator {
        Accumulator {
            count: 0,
            seen: vec![0; slots],
            sum: vec![0.0; slots],
            min: vec![None; slots],
            max: vec![None; slots],
            distinct: vec![BTreeSet::new(); slots],
        }
    }

    fn add(&mut self, spec: &WindowSpec, event: &Value) {
        self.count += 1;
        for (slot, (_, aggregate)) in spec.aggregates.iter().enumerate() {
            match aggregate {
                Aggregate::Count => {}
                Aggregate::Distinct(field) => {
                    if let Some(value) = lookup(event, field).filter(|v| !v.is_null()) {
                        self.distinct[slot].insert(value.to_string());
                    }
                }
                Aggregate::Sum(field)
                | Aggregate::Min(field)
                | Aggregate::Max(field)
                | Aggregate::Avg(field) => {
                    if let Some(number) = lookup(event, field).and_then(number) {
                        self.seen[slot] += 1;
                        self.sum[slot] += number;
                        self.min[slot] = Some(self.min[slot].map_or(number, |m| m.min(number)));
                        self.max[slot] = Some(self.max[slot].map_or(number, |m| m.max(number)));
                    }
                }
            }
        }
    }

    fn merge(&mut self, other: &Accumulator) {
        self.count += other.count;
        for slot in 0..self.seen.len() {
            self.seen[slot] += other.seen[slot];
            self.sum[slot] += other.sum[slot];
            self.min[slot] = match (self.min[slot], other.min[slot]) {
                (Some(a), Some(b)) => Some(a.min(b)),
                (a, b) => a.or(b),
            };
            self.max[slot] = match (self.max[slot], other.max[slot]) {
                (Some(a), Some(b)) => Some(a.max(b)),
                (a, b) => a.or(b),
            };
            let theirs = other.distinct[slot].clone();
            self.distinct[slot].extend(theirs);
        }
    }

    fn result(&self, spec: &WindowSpec) -> Map<String, Value> {
        let mut out = Map::new();
        for (slot, (name, aggregate)) in spec.aggregates.iter().enumerate() {
            let value = match aggregate {
                Aggregate::Count => Value::from(self.count),
                Aggregate::Distinct(_) => Value::from(self.distinct[slot].len()),
                Aggregate::Sum(_) => Value::from(self.sum[slot]),
                Aggregate::Min(_) => self.min[slot].map_or(Value::Null, Value::from),
                Aggregate::Max(_) => self.max[slot].map_or(Value::Null, Value::from),
                Aggregate::Avg(_) if self.seen[slot] > 0 => {
                    Value::from(self.sum[slot] / self.seen[slot] as f64)
                }
                Aggregate::Avg(_) => Value::Null,
            };
            out.insert(name.clone(), value);
        }
        out
    }
}

/// A field of a JSON object, by a dotted path.
pub fn lookup<'a>(event: &'a Value, path: &str) -> Option<&'a Value> {
    path.split('.')
        .try_fold(event, |value, part| value.get(part))
}

pub(crate) fn number(value: &Value) -> Option<f64> {
    match value {
        Value::Number(n) => n.as_f64(),
        Value::String(text) => text.trim().parse().ok(),
        _ => None,
    }
}

/// A key as text: a string as it is, anything else as its JSON; missing is null.
pub fn key_of(event: &Value, field: Option<&str>) -> String {
    match field.and_then(|f| lookup(event, f)) {
        None => {
            if field.is_some() {
                "null".into()
            } else {
                String::new()
            }
        }
        Some(Value::String(text)) => text.clone(),
        Some(other) => other.to_string(),
    }
}

/// A closed window's result.
#[derive(Debug, Clone, PartialEq)]
pub struct Closed {
    pub key: String,
    pub start: i64,
    pub end: i64,
    pub fields: Map<String, Value>,
}

/// One window as a change: its key and start, and its end and aggregates, or None when it
/// closed.
pub type WindowChange = (String, i64, Option<(i64, Accumulator)>);

/// The open windows of one partition.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct Windows {
    /// key -> start -> (end, aggregates).
    open: BTreeMap<String, BTreeMap<i64, (i64, Accumulator)>>,
    /// (end, key, start) of each open window: closing takes the windows a watermark passed
    /// without looking at every open one (it did, on every batch: 800 ms a batch with a
    /// million open windows). Built at the first change after a load.
    #[serde(skip)]
    ends: BTreeSet<(i64, String, i64)>,
    #[serde(skip)]
    indexed: bool,
    /// With `track_changes`: (key, start) of the windows changed or closed since the last
    /// `take_changes`.
    #[serde(skip)]
    changed: Option<BTreeSet<(String, i64)>>,
}

impl PartialEq for Windows {
    fn eq(&self, other: &Windows) -> bool {
        self.open == other.open
    }
}

impl Windows {
    pub fn len(&self) -> usize {
        self.open.values().map(BTreeMap::len).sum()
    }

    pub fn is_empty(&self) -> bool {
        self.open.is_empty()
    }

    /// Records which windows change from now on, for `take_changes`.
    pub fn track_changes(&mut self) {
        self.changed.get_or_insert_with(BTreeSet::new);
    }

    /// The windows changed or closed since the last call, as they are now.
    pub fn take_changes(&mut self) -> Vec<WindowChange> {
        let Some(changed) = self.changed.as_mut() else {
            return Vec::new();
        };
        std::mem::take(changed)
            .into_iter()
            .map(|(key, start)| {
                let now = self
                    .open
                    .get(&key)
                    .and_then(|windows| windows.get(&start))
                    .cloned();
                (key, start, now)
            })
            .collect()
    }

    /// Applies changes taken from another copy of these windows; not recorded as changes.
    pub fn apply_changes(&mut self, changes: Vec<WindowChange>) {
        self.index();
        for (key, start, window) in changes {
            self.remove_window(&key, start);
            if let Some((end, accumulator)) = window {
                self.ends.insert((end, key.clone(), start));
                self.open
                    .entry(key)
                    .or_default()
                    .insert(start, (end, accumulator));
            }
        }
    }

    fn index(&mut self) {
        if self.indexed {
            return;
        }
        self.ends = self
            .open
            .iter()
            .flat_map(|(key, windows)| {
                windows
                    .iter()
                    .map(move |(start, (end, _))| (*end, key.clone(), *start))
            })
            .collect();
        self.indexed = true;
    }

    fn changed(&mut self, key: &str, start: i64) {
        if let Some(changed) = self.changed.as_mut() {
            changed.insert((key.to_string(), start));
        }
    }

    /// Removes a window from the windows and the index.
    fn remove_window(&mut self, key: &str, start: i64) -> Option<(i64, Accumulator)> {
        let windows = self.open.get_mut(key)?;
        let removed = windows.remove(&start)?;
        if windows.is_empty() {
            self.open.remove(key);
        }
        self.ends.remove(&(removed.0, key.to_string(), start));
        Some(removed)
    }

    fn add_to(&mut self, spec: &WindowSpec, key: &str, start: i64, end: i64, event: &Value) {
        self.index();
        let slots = spec.aggregates.len();
        let windows = self.open.entry(key.to_string()).or_default();
        let (_, accumulator) = windows.entry(start).or_insert_with(|| {
            self.ends.insert((end, key.to_string(), start));
            (end, Accumulator::new(slots))
        });
        accumulator.add(spec, event);
        self.changed(key, start);
    }

    /// Adds an event at `time` to the windows that cover it. A window that already closed
    /// (its end at or before `watermark`) takes nothing: returns false.
    pub fn add(
        &mut self,
        spec: &WindowSpec,
        key: &str,
        time: i64,
        event: &Value,
        watermark: Option<i64>,
    ) -> bool {
        let closed = |end: i64| watermark.is_some_and(|w| end <= w);
        match spec.kind {
            WindowKind::Tumbling { size_ms } => {
                let start = time.div_euclid(size_ms) * size_ms;
                if closed(start + size_ms) {
                    return false;
                }
                self.add_to(spec, key, start, start + size_ms, event);
                true
            }
            WindowKind::Hopping { size_ms, slide_ms } => {
                let mut added = false;
                let mut start = time.div_euclid(slide_ms) * slide_ms;
                while start > time - size_ms {
                    if !closed(start + size_ms) {
                        self.add_to(spec, key, start, start + size_ms, event);
                        added = true;
                    }
                    start -= slide_ms;
                }
                added
            }
            WindowKind::Session { gap_ms } => {
                if closed(time + gap_ms) {
                    return false;
                }
                self.index();
                let mut accumulator = Accumulator::new(spec.aggregates.len());
                accumulator.add(spec, event);
                let (mut start, mut end) = (time, time + gap_ms);
                // Sessions the event's [time, time + gap) overlaps: within the gap of their
                // events. They merge into one.
                let touching: Vec<i64> = self
                    .open
                    .get(key)
                    .map(|sessions| {
                        sessions
                            .iter()
                            .filter(|(s, (e, _))| time < *e && **s < time + gap_ms)
                            .map(|(s, _)| *s)
                            .collect()
                    })
                    .unwrap_or_default();
                for found in touching {
                    let (other_end, other) = self.remove_window(key, found).expect("present");
                    self.changed(key, found);
                    start = start.min(found);
                    end = end.max(other_end);
                    accumulator.merge(&other);
                }
                self.ends.insert((end, key.to_string(), start));
                self.open
                    .entry(key.to_string())
                    .or_default()
                    .insert(start, (end, accumulator));
                self.changed(key, start);
                true
            }
        }
    }

    /// Closes the windows that end at or before the watermark, in end order.
    pub fn close(&mut self, spec: &WindowSpec, watermark: i64) -> Vec<Closed> {
        self.index();
        let mut closed = Vec::new();
        while let Some((end, _, _)) = self.ends.first()
            && *end <= watermark
        {
            let (end, key, start) = self.ends.pop_first().expect("first");
            let windows = self.open.get_mut(&key).expect("indexed window");
            let (_, accumulator) = windows.remove(&start).expect("indexed window");
            if windows.is_empty() {
                self.open.remove(&key);
            }
            self.changed(&key, start);
            closed.push(Closed {
                fields: accumulator.result(spec),
                key,
                start,
                end,
            });
        }
        closed
    }
}

#[cfg(test)]
mod tests {
    use proptest::prelude::*;
    use serde_json::json;

    use super::*;

    fn spec(kind: WindowKind) -> WindowSpec {
        WindowSpec {
            key: Some("card".into()),
            key_as: None,
            kind,
            aggregates: vec![
                ("n".into(), Aggregate::Count),
                ("total".into(), Aggregate::Sum("amount".into())),
                ("low".into(), Aggregate::Min("amount".into())),
                ("high".into(), Aggregate::Max("amount".into())),
                ("mean".into(), Aggregate::Avg("amount".into())),
                ("shops".into(), Aggregate::Distinct("shop".into())),
            ],
        }
    }

    #[test]
    fn a_tumbling_window_closes_once_with_its_aggregates() {
        let spec = spec(WindowKind::Tumbling { size_ms: 1_000 });
        let mut windows = Windows::default();
        for (time, amount, shop) in [
            (100, 10.0, "a"),
            (900, 30.0, "b"),
            (999, 20.0, "a"),
            (1_000, 5.0, "a"),
        ] {
            let event = json!({"card": "c1", "amount": amount, "shop": shop});
            assert!(windows.add(&spec, &key_of(&event, Some("card")), time, &event, None));
        }
        assert!(windows.close(&spec, 999).is_empty());
        let [first] = &windows.close(&spec, 1_000)[..] else {
            panic!()
        };
        assert_eq!(
            (first.key.as_str(), first.start, first.end),
            ("c1", 0, 1_000)
        );
        assert_eq!(
            Value::Object(first.fields.clone()),
            json!({"n": 3, "total": 60.0, "low": 10.0, "high": 30.0, "mean": 20.0, "shops": 2})
        );
        assert!(
            windows.close(&spec, 1_000).is_empty(),
            "a window closes once"
        );
        // An event for a closed window is refused.
        let late = json!({"card": "c1", "amount": 1});
        assert!(!windows.add(&spec, "c1", 500, &late, Some(1_000)));
        assert_eq!(windows.len(), 1);
    }

    #[test]
    fn hopping_windows_each_take_the_events_they_cover() {
        let spec = spec(WindowKind::Hopping {
            size_ms: 1_000,
            slide_ms: 500,
        });
        let mut windows = Windows::default();
        let event = json!({"card": "c", "amount": 1});
        windows.add(&spec, "c", 700, &event, None);
        // 700 is in [0, 1000) and [500, 1500).
        let closed = windows.close(&spec, 10_000);
        assert_eq!(
            closed.iter().map(|c| (c.start, c.end)).collect::<Vec<_>>(),
            [(0, 1_000), (500, 1_500)]
        );
    }

    #[test]
    fn sessions_merge_events_within_the_gap_and_split_after_it() {
        let spec = spec(WindowKind::Session { gap_ms: 100 });
        let mut windows = Windows::default();
        let event = json!({"card": "c", "amount": 1});
        for time in [0, 50, 140, 400] {
            windows.add(&spec, "c", time, &event, None);
        }
        // 0, 50 and 140 are one session (each within 100 of the last); 400 is another.
        let closed = windows.close(&spec, 1_000);
        assert_eq!(
            closed
                .iter()
                .map(|c| (c.start, c.end, c.fields["n"].clone()))
                .collect::<Vec<_>>(),
            [(0, 240, json!(3)), (400, 500, json!(1))]
        );
        // An event between two sessions joins them.
        let mut windows = Windows::default();
        for time in [0, 180, 90] {
            windows.add(&spec, "c", time, &event, None);
        }
        let closed = windows.close(&spec, 1_000);
        assert_eq!(
            closed.iter().map(|c| (c.start, c.end)).collect::<Vec<_>>(),
            [(0, 280)]
        );
    }

    #[test]
    fn a_spec_says_what_is_wrong() {
        let mut bad = spec(WindowKind::Hopping {
            size_ms: 1_000,
            slide_ms: 300,
        });
        assert!(bad.check().unwrap_err().contains("whole number of slides"));
        bad.kind = WindowKind::Tumbling { size_ms: 10 };
        bad.aggregates.push(("key".into(), Aggregate::Count));
        assert!(bad.check().unwrap_err().contains("key is a field"));
    }

    proptest! {
        /// A copy kept in step only by the changes the windows record (as a saved state is)
        /// equals them after every batch, whatever opens, merges and closes; and closing by
        /// the end index gives what looking at every window gave.
        #[test]
        fn changes_keep_a_copy_equal(
            kind in 0usize..3,
            batches in proptest::collection::vec(
                proptest::collection::vec((0usize..4, 0i64..20_000), 0..20),
                1..12,
            ),
        ) {
            let spec = WindowSpec {
                key: Some("k".into()),
                key_as: None,
                kind: match kind {
                    0 => WindowKind::Tumbling { size_ms: 1_000 },
                    1 => WindowKind::Hopping { size_ms: 2_000, slide_ms: 500 },
                    _ => WindowKind::Session { gap_ms: 700 },
                },
                aggregates: vec![("n".into(), Aggregate::Count)],
            };
            let mut windows = Windows::default();
            windows.track_changes();
            let mut copy = Windows::default();
            let mut latest = 0i64;
            for batch in batches {
                for (key, time) in batch {
                    windows.add(&spec, &format!("k{key}"), time, &json!({}), Some(latest - 3_000));
                    latest = latest.max(time);
                }
                let before = windows.clone();
                let closed = windows.close(&spec, latest - 3_000);
                // What a scan of every window would close, in (end, key, start) order.
                let mut expected: Vec<(i64, String, i64)> = before
                    .open
                    .iter()
                    .flat_map(|(key, ws)| ws.iter().map(move |(start, (end, _))| (*end, key.clone(), *start)))
                    .filter(|(end, _, _)| *end <= latest - 3_000)
                    .collect();
                expected.sort();
                let got: Vec<(i64, String, i64)> =
                    closed.iter().map(|c| (c.end, c.key.clone(), c.start)).collect();
                prop_assert_eq!(got, expected);
                copy.apply_changes(windows.take_changes());
                prop_assert_eq!(&copy, &windows);
                prop_assert_eq!(copy.len(), windows.len());
            }
        }

        /// Tumbling windows count every event once, in the window of its time.
        #[test]
        fn tumbling_counts_add_up(times in proptest::collection::vec(0i64..100_000, 0..300)) {
            let spec = WindowSpec {
                key: None,
                key_as: None,
                kind: WindowKind::Tumbling { size_ms: 1_000 },
                aggregates: vec![("n".into(), Aggregate::Count)],
            };
            let mut windows = Windows::default();
            for time in &times {
                windows.add(&spec, "", *time, &json!({}), None);
            }
            let closed = windows.close(&spec, i64::MAX);
            let total: u64 = closed.iter().map(|c| c.fields["n"].as_u64().unwrap()).sum();
            prop_assert_eq!(total, times.len() as u64);
            for window in &closed {
                let expected = times.iter().filter(|t| **t >= window.start && **t < window.end).count();
                prop_assert_eq!(window.fields["n"].as_u64().unwrap(), expected as u64);
            }
        }

        /// Sessions: every event is in exactly one, and sessions of a key are more than
        /// the gap apart.
        #[test]
        fn sessions_partition_the_events(times in proptest::collection::vec(0i64..10_000, 1..100)) {
            let gap = 100;
            let spec = WindowSpec {
                key: None,
                key_as: None,
                kind: WindowKind::Session { gap_ms: gap },
                aggregates: vec![("n".into(), Aggregate::Count)],
            };
            let mut windows = Windows::default();
            for time in &times {
                windows.add(&spec, "", *time, &json!({}), None);
            }
            let closed = windows.close(&spec, i64::MAX);
            let total: u64 = closed.iter().map(|c| c.fields["n"].as_u64().unwrap()).sum();
            prop_assert_eq!(total, times.len() as u64);
            let mut sorted = times.clone();
            sorted.sort_unstable();
            let mut expected = 1;
            for pair in sorted.windows(2) {
                if pair[1] - pair[0] >= gap {
                    expected += 1;
                }
            }
            prop_assert_eq!(closed.len(), expected);
        }
    }
}
