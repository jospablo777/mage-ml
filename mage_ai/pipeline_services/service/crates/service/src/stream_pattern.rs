//! A stream's pattern block as a [`TransformSession`]: the engine matches each partition's
//! events against the pattern (`mage_stream_core::pattern`) and emits a message for each match,
//! with the key, the match's start and end and each step's event, or the key and the
//! pattern's measures. Its state is saved and restored as a window block's is
//! (`stream_window.rs`), exactly-once included.

use mage_service_core::manifest::EventTime;
use mage_stream_core::pattern::{How, PatternSpec, Patterns};
use mage_stream_core::window::key_of;
use serde_json::{Map, Value};

use crate::stream_window::{Emitted, EventSession, Logic, iso};

pub struct PatternLogic(PatternSpec);

pub type PatternSession = EventSession<PatternLogic>;

impl Logic for PatternLogic {
    type State = Patterns;
    const WHAT: &'static str = "patterns";

    fn add(&self, state: &mut Patterns, event: &Value, time: i64, _: Option<i64>) -> bool {
        state.add(&key_of(event, self.0.key.as_deref()), time, event)
    }

    fn advance(&self, state: &mut Patterns, watermark: i64) -> Vec<Emitted> {
        let spec = &self.0;
        state
            .advance(spec, watermark)
            .into_iter()
            .map(|matched| {
                let mut value = Map::new();
                if spec.key.is_some() {
                    value.insert(spec.key_field().into(), Value::String(matched.key.clone()));
                }
                if spec.measures.is_empty() {
                    value.insert("pattern_start".into(), Value::String(iso(matched.start)));
                    value.insert("pattern_end".into(), Value::String(iso(matched.end)));
                }
                for measure in &spec.measures {
                    let time = match measure.how {
                        How::Start => matched.start,
                        How::End => matched.end,
                        _ => continue,
                    };
                    value.insert(measure.name.clone(), Value::String(iso(time)));
                }
                value.extend(matched.fields);
                Emitted {
                    key: spec.key.as_ref().map(|_| matched.key),
                    value,
                    timestamp: matched.end,
                }
            })
            .collect()
    }

    #[cfg(test)]
    fn open(&self, state: &Patterns) -> usize {
        state.in_progress()
    }

    fn track_changes(&self, state: &mut Patterns) -> bool {
        state.track_changes();
        true
    }

    fn take_changes(&self, state: &mut Patterns) -> Value {
        serde_json::to_value(state.take_changes()).unwrap_or(Value::Null)
    }

    fn apply_changes(&self, state: &mut Patterns, changes: Value) -> Result<(), String> {
        state.apply_changes(serde_json::from_value(changes).map_err(|e| e.to_string())?);
        Ok(())
    }
}

impl PatternSession {
    pub fn new(
        block: &str,
        spec: PatternSpec,
        time: Option<EventTime>,
        files: impl Into<crate::state_files::StateFiles>,
        stable_positions: bool,
    ) -> Result<PatternSession, String> {
        spec.check()?;
        Ok(EventSession::with_logic(
            block,
            PatternLogic(spec),
            time,
            files,
            stable_positions,
        ))
    }
}

#[cfg(test)]
mod tests {
    use mage_service_core::manifest::{LatePolicy, TimeFormat};
    use mage_stream_core::pattern::{Condition, Op, Step, Test};
    use mage_stream_ports::{
        AssignmentEpoch, Commit, Envelope, EnvelopeBuilder, PartitionId, Position, RecordBatch,
        TransformOutput, TransformSession, read_envelope,
    };
    use serde_json::json;

    use super::*;

    fn spec() -> PatternSpec {
        let test = |op, value| Test {
            field: "amount".into(),
            op,
            value,
        };
        PatternSpec {
            key: Some("card".into()),
            key_as: None,
            within_ms: 600_000,
            measures: Vec::new(),
            steps: vec![
                Step {
                    name: "small".into(),
                    when: Condition(vec![test(Op::Lt, json!(1))]),
                    times: 1,
                    more: false,
                    at_most: None,
                    absent: false,
                    without: None,
                },
                Step {
                    name: "large".into(),
                    when: Condition(vec![test(Op::Gt, json!(500))]),
                    times: 1,
                    more: false,
                    at_most: None,
                    absent: false,
                    without: None,
                },
            ],
            without: None,
        }
    }

    fn session(dir: &std::path::Path, lateness_ms: u64) -> PatternSession {
        PatternSession::new(
            "small_then_large",
            spec(),
            Some(EventTime {
                field: Some("at".into()),
                format: TimeFormat::EpochS,
                lateness_ms,
                on_late: LatePolicy::Pass,
                idle_ms: None,
            }),
            dir.to_path_buf(),
            true,
        )
        .unwrap()
    }

    fn batch(events: &[(i64, i64, &str, f64)]) -> RecordBatch {
        let mut builder = EnvelopeBuilder::new();
        for (position, at, card, amount) in events {
            builder.push(&Envelope {
                key: None,
                value: serde_json::to_vec(&json!({"at": at, "card": card, "amount": amount}))
                    .unwrap(),
                headers: vec![],
                partition: 0,
                position: Some(*position),
                timestamp: None,
            });
        }
        builder.finish().unwrap()
    }

    fn results(output: &TransformOutput) -> Vec<Value> {
        read_envelope(&output.outputs["small_then_large"])
            .unwrap()
            .iter()
            .map(|m| serde_json::from_slice(&m.value).unwrap())
            .collect()
    }

    fn commit(position: i64) -> Commit {
        Commit {
            partition: PartitionId(0),
            epoch: AssignmentEpoch(1),
            position: Position::Offset(position),
        }
    }

    #[tokio::test]
    async fn a_match_spans_batches_and_a_restart() {
        let dir = tempfile::tempdir().unwrap();
        let mut patterns = session(dir.path(), 0);
        let first = patterns
            .transform(batch(&[(0, 0, "c1", 0.5), (1, 10, "c2", 0.2)]))
            .await
            .unwrap();
        assert!(results(&first).is_empty());
        patterns.committed(&[commit(1)]).await.unwrap();

        // Restarted: position 1 read again is skipped, and c1's match goes on.
        let mut restarted = session(dir.path(), 0);
        let output = restarted
            .transform(batch(&[(1, 10, "c2", 0.2), (2, 60, "c1", 900.0)]))
            .await
            .unwrap();
        assert_eq!(
            results(&output),
            [json!({
                "key": "c1",
                "pattern_start": "1970-01-01T00:00:00.000Z",
                "pattern_end": "1970-01-01T00:01:00.000Z",
                "small": {"at": 0, "card": "c1", "amount": 0.5},
                "large": {"at": 60, "card": "c1", "amount": 900.0},
            })]
        );
        let emitted = read_envelope(&output.outputs["small_then_large"]).unwrap();
        assert_eq!(emitted[0].key.as_deref(), Some(&b"c1"[..]));
        assert_eq!(emitted[0].timestamp, Some(60_000));
        assert_eq!(restarted.open(), 1, "c2's match is still in progress");
    }

    #[tokio::test]
    async fn matches_saved_in_the_change_log_come_back_after_a_restart() {
        let dir = tempfile::tempdir().unwrap();
        let mut patterns = session(dir.path(), 0);
        patterns
            .transform(batch(&[(0, 0, "c0", 0.1)]))
            .await
            .unwrap();
        patterns.committed(&[commit(0)]).await.unwrap();
        let whole = std::fs::read(dir.path().join("partition-0.json")).unwrap();
        // Started after the first save: only in change files.
        patterns
            .transform(batch(&[(1, 5, "c1", 0.5)]))
            .await
            .unwrap();
        patterns.committed(&[commit(1)]).await.unwrap();
        // c0's match ends at its limit (600 s) with this one; c2's starts.
        patterns
            .transform(batch(&[(2, 700, "c2", 0.3)]))
            .await
            .unwrap();
        patterns.committed(&[commit(2)]).await.unwrap();
        assert_eq!(
            std::fs::read(dir.path().join("partition-0.json")).unwrap(),
            whole
        );
        assert_eq!(
            std::fs::read_dir(dir.path().join("partition-0.changes"))
                .unwrap()
                .count(),
            2
        );

        let mut restarted = session(dir.path(), 0);
        let output = restarted
            .transform(batch(&[(3, 710, "c2", 900.0), (4, 711, "c1", 900.0)]))
            .await
            .unwrap();
        // c1 started at 5 and its limit passed at 700; c2's match completes.
        let found = results(&output);
        assert_eq!(found.len(), 1, "{found:?}");
        assert_eq!(found[0]["key"], json!("c2"));
        assert_eq!(restarted.open(), 0);
    }

    #[tokio::test]
    async fn with_measures_a_result_has_the_key_and_the_measures_with_times_as_times() {
        use mage_stream_core::pattern::Measure;
        let dir = tempfile::tempdir().unwrap();
        let measure = |name: &str, how, step: Option<&str>| Measure {
            name: name.into(),
            how,
            step: step.map(Into::into),
            field: step.map(|_| "amount".into()),
        };
        let mut spec = spec();
        spec.key_as = Some("card".into());
        spec.measures = vec![
            measure("small_amount", How::First, Some("small")),
            measure("large_amount", How::Last, Some("large")),
            measure("started", How::Start, None),
            measure("ended", How::End, None),
        ];
        let mut patterns = PatternSession::new(
            "small_then_large",
            spec,
            Some(EventTime {
                field: Some("at".into()),
                format: TimeFormat::EpochS,
                lateness_ms: 0,
                on_late: LatePolicy::Pass,
                idle_ms: None,
            }),
            dir.path().to_path_buf(),
            true,
        )
        .unwrap();
        let output = patterns
            .transform(batch(&[(0, 0, "c1", 0.5), (1, 60, "c1", 900.0)]))
            .await
            .unwrap();
        assert_eq!(
            results(&output),
            [json!({
                "card": "c1",
                "small_amount": 0.5,
                "large_amount": 900.0,
                "started": "1970-01-01T00:00:00.000Z",
                "ended": "1970-01-01T00:01:00.000Z",
            })]
        );
    }

    #[tokio::test]
    async fn events_out_of_order_within_the_lateness_match_and_older_ones_are_late() {
        let dir = tempfile::tempdir().unwrap();
        let mut patterns = session(dir.path(), 30_000);
        // The large payment arrives first; the small one 20 s earlier comes after it.
        let output = patterns
            .transform(batch(&[(0, 100, "c1", 900.0), (1, 80, "c1", 0.5)]))
            .await
            .unwrap();
        assert!(results(&output).is_empty(), "waiting for the watermark");
        let output = patterns
            .transform(batch(&[(2, 140, "c9", 20.0), (3, 50, "c1", 0.5)]))
            .await
            .unwrap();
        assert_eq!(results(&output).len(), 1);
        assert_eq!(
            patterns.late, 1,
            "the event at 50 s is before the 70 s matching reached"
        );
    }

    #[tokio::test]
    async fn an_absent_last_step_is_found_on_a_quiet_partition_after_the_idle_limit() {
        use std::sync::atomic::{AtomicI64, Ordering::SeqCst};
        let dir = tempfile::tempdir().unwrap();
        let mut spec = spec();
        spec.steps[1].absent = true;
        let patterns = PatternSession::new(
            "small_then_large",
            spec,
            Some(EventTime {
                field: Some("at".into()),
                format: TimeFormat::EpochS,
                lateness_ms: 0,
                on_late: LatePolicy::Pass,
                idle_ms: Some(60_000),
            }),
            dir.path().to_path_buf(),
            true,
        )
        .unwrap();
        let clock = std::sync::Arc::new(AtomicI64::new(5_000_000));
        let now = clock.clone();
        let mut patterns = patterns.with_clock(move || now.load(SeqCst));
        let tick = || {
            let mut builder = EnvelopeBuilder::new();
            builder.push(&mage_stream_ports::timer_tick(0));
            builder.finish().unwrap()
        };
        patterns
            .transform(batch(&[(0, 0, "c1", 0.5)]))
            .await
            .unwrap();
        // The limit is 600 s: the clock must pass it, not only the idle limit.
        clock.store(5_300_000, SeqCst);
        assert!(results(&patterns.transform(tick()).await.unwrap()).is_empty());
        clock.store(5_600_001, SeqCst);
        let found = results(&patterns.transform(tick()).await.unwrap());
        assert_eq!(found.len(), 1);
        assert_eq!(found[0]["key"], "c1");
        assert_eq!(
            found[0]["small"],
            json!({"at": 0, "card": "c1", "amount": 0.5})
        );
    }

    #[tokio::test]
    async fn exactly_once_a_match_of_a_transaction_that_did_not_commit_is_found_again() {
        let dir = tempfile::tempdir().unwrap();
        let mut patterns = session(dir.path(), 0).exactly_once(true);
        patterns
            .transform(batch(&[(0, 0, "c1", 0.5)]))
            .await
            .unwrap();
        patterns.committed(&[commit(0)]).await.unwrap();
        TransformSession::transaction_committed(&mut patterns, &[commit(0)]);
        let found = patterns
            .transform(batch(&[(1, 60, "c1", 900.0)]))
            .await
            .unwrap();
        assert_eq!(results(&found).len(), 1);
        // Saved for a transaction that never commits.
        patterns.committed(&[commit(1)]).await.unwrap();

        let mut restarted = session(dir.path(), 0).exactly_once(true);
        let again = restarted
            .transform(batch(&[(1, 60, "c1", 900.0)]))
            .await
            .unwrap();
        assert_eq!(results(&again).len(), 1, "the match is not lost");
    }

    /// The cost of a batch and its commit by the number of keys with a match in progress
    /// (`cargo test --release -- --ignored pattern_save_cost --nocapture`). Measured
    /// 2026-12-06 on a laptop SSD, a 100-event batch at 10k / 100k / 1M keys: before, 3 / 25 /
    /// 250 ms a batch and 15 / 100 / 1,000 ms its commit; with the expiry index and the change
    /// log, 1 to 2 ms a batch and 5 ms a commit at each.
    #[tokio::test]
    #[ignore = "a measurement: run with --release -- --ignored --nocapture"]
    async fn pattern_save_cost() {
        for open in [10_000i64, 100_000, 1_000_000] {
            let dir = tempfile::tempdir().unwrap();
            let mut patterns = session(dir.path(), 0);
            let mut builder = EnvelopeBuilder::new();
            for i in 0..open {
                builder.push(&Envelope {
                    key: None,
                    value: serde_json::to_vec(
                        &json!({"at": 10, "card": format!("c{i:08}"), "amount": 0.5}),
                    )
                    .unwrap(),
                    headers: vec![],
                    partition: 0,
                    position: Some(i),
                    timestamp: None,
                });
            }
            patterns.transform(builder.finish().unwrap()).await.unwrap();
            patterns.committed(&[commit(open - 1)]).await.unwrap();
            let (mut batches, mut commits) = (Vec::new(), Vec::new());
            let mut at = open;
            for _ in 0..5 {
                let events: Vec<(i64, i64, &str, f64)> =
                    (0..100).map(|i| (at + i, 11, "zz", 0.5)).collect();
                let t = std::time::Instant::now();
                patterns.transform(batch(&events)).await.unwrap();
                batches.push((t.elapsed().as_secs_f64() * 1000.0).round());
                at += 100;
                let t = std::time::Instant::now();
                patterns.committed(&[commit(at - 1)]).await.unwrap();
                commits.push((t.elapsed().as_secs_f64() * 1000.0).round());
            }
            println!(
                "keys matching {open}: 100-event batch {batches:?} ms, its commit {commits:?} ms"
            );
        }
    }
}
