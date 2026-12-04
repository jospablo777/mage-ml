//! A stream's window block as a [`TransformSession`]: the engine keeps each partition's open
//! windows (mage_stream_core::window) and emits a message for each window its partition's
//! watermark closes, with the key, the window's start and end and the aggregates. Pattern
//! blocks (stream_pattern.rs) run in the same session over their own matching.
//!
//! State is saved with the positions it reflects. After each batch the session keeps a
//! snapshot of the partition's windows as of the batch's last position; before the source
//! commits a position, the snapshot for it is written to
//! `<data>/state/<pipeline>/<block>/partition-<n>.json`, so a restart resumes windows and
//! positions from the same point. With offsets (Kafka, change capture) a restarted stream
//! skips the messages its saved windows already hold, which the source may read again when
//! it stopped between saving and committing; queues redeliver only what they did not
//! acknowledge. A partition that moves to another reader drops its windows here; the state
//! files are on this instance's volume.
//!
//! With exactly-once delivery, windows the file holds may be of a transaction that did not
//! commit; skipping their messages would lose the outputs the transaction discarded. The file
//! then also keeps the windows of the last committed transaction, and the first message read
//! in a partition after a load picks which stand, as keyed state does (keyed_state.rs).
//!
//! With `idle_ms` on the event time, a partition quiet that long moves its event time on with
//! the clock at the engine's timer batches (mage_stream_core::idle_latest), so its last
//! windows close and absent pattern steps are found without a next message. The clock counts
//! from the last message, or from the load after a restart.

use std::collections::BTreeMap;

use mage_service_core::manifest::EventTime;
use mage_stream_core::window::{WindowSpec, Windows, key_of};
use mage_stream_ports::{
    BoxFuture, Commit, Envelope, EnvelopeBuilder, PartitionId, Position, RecordBatch,
    TransformError, TransformOutput, TransformSession, read_envelope,
};
use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};

/// What a block keeps per partition over event time and emits as the watermark moves:
/// windows, or patterns.
pub trait Logic: Send + 'static {
    type State: Clone + Default + Serialize + DeserializeOwned + Send;
    /// The state's field in the saved file, and its name in messages: "windows".
    const WHAT: &'static str;
    /// Takes an event at `time`; false when it is late. `watermark` is the partition's
    /// before the event.
    fn add(
        &self,
        state: &mut Self::State,
        event: &Value,
        time: i64,
        watermark: Option<i64>,
    ) -> bool;
    /// What the watermark's move gives, in order.
    fn advance(&self, state: &mut Self::State, watermark: i64) -> Vec<Emitted>;
    /// The parts of the state still open (windows, matches in progress).
    #[cfg(test)]
    fn open(&self, state: &Self::State) -> usize;
}

/// A partition's states saved since its last committed one, each with its position.
type Saves<S> = Vec<(Option<i64>, PartitionState<S>)>;

/// A message the block emits: its key, its value and its event time.
pub struct Emitted {
    pub key: Option<String>,
    pub value: Map<String, Value>,
    pub timestamp: i64,
}

#[derive(Debug, Clone, Default)]
struct PartitionState<S> {
    /// The last position whose message the state holds.
    applied: Option<i64>,
    /// The latest event time seen.
    latest: Option<i64>,
    /// With an idle limit: the clock time of the last message, and `latest` then. Not saved.
    arrived: Option<(i64, i64)>,
    state: S,
    /// Exactly-once: the state as of the last committed transaction.
    committed: Option<Box<PartitionState<S>>>,
    /// Exactly-once: the states saved after `committed` and before this one, oldest first,
    /// not known to have committed (I-766).
    unconfirmed: Vec<PartitionState<S>>,
}

/// A partition's saved file: the state under its logic's field (`windows`, `patterns`).
#[derive(Serialize, Deserialize)]
struct Saved {
    applied: Option<i64>,
    latest: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    committed: Option<Box<Saved>>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    unconfirmed: Vec<Saved>,
    #[serde(flatten)]
    state: Map<String, Value>,
}

impl<S: Clone + Default + Serialize + DeserializeOwned> PartitionState<S> {
    fn alone(&self) -> PartitionState<S> {
        PartitionState {
            applied: self.applied,
            latest: self.latest,
            arrived: self.arrived,
            state: self.state.clone(),
            committed: None,
            unconfirmed: Vec::new(),
        }
    }

    fn saved(&self, field: &str) -> Result<Saved, String> {
        let state = serde_json::to_value(&self.state).map_err(|e| e.to_string())?;
        Ok(Saved {
            applied: self.applied,
            latest: self.latest,
            committed: match &self.committed {
                Some(committed) => Some(Box::new(committed.saved(field)?)),
                None => None,
            },
            unconfirmed: self
                .unconfirmed
                .iter()
                .map(|s| s.saved(field))
                .collect::<Result<_, _>>()?,
            state: Map::from_iter([(field.to_string(), state)]),
        })
    }

    fn from_saved(mut saved: Saved, field: &str) -> Result<PartitionState<S>, String> {
        let state = match saved.state.remove(field) {
            Some(value) => serde_json::from_value(value).map_err(|e| e.to_string())?,
            None => S::default(),
        };
        Ok(PartitionState {
            applied: saved.applied,
            latest: saved.latest,
            arrived: None,
            state,
            committed: match saved.committed {
                Some(committed) => Some(Box::new(Self::from_saved(*committed, field)?)),
                None => None,
            },
            unconfirmed: saved
                .unconfirmed
                .into_iter()
                .map(|s| Self::from_saved(s, field))
                .collect::<Result<_, _>>()?,
        })
    }
}

/// The windows of a window block.
pub struct WindowLogic(WindowSpec);

impl Logic for WindowLogic {
    type State = Windows;
    const WHAT: &'static str = "windows";

    fn add(&self, windows: &mut Windows, event: &Value, time: i64, watermark: Option<i64>) -> bool {
        let key = key_of(event, self.0.key.as_deref());
        windows.add(&self.0, &key, time, event, watermark)
    }

    fn advance(&self, windows: &mut Windows, watermark: i64) -> Vec<Emitted> {
        let spec = &self.0;
        windows
            .close(spec, watermark)
            .into_iter()
            .map(|closed| {
                let mut value = Map::new();
                if spec.key.is_some() {
                    value.insert(spec.key_field().into(), Value::String(closed.key.clone()));
                }
                value.insert("window_start".into(), Value::String(iso(closed.start)));
                value.insert("window_end".into(), Value::String(iso(closed.end)));
                value.extend(closed.fields);
                Emitted {
                    key: spec.key.as_ref().map(|_| closed.key),
                    value,
                    timestamp: closed.end,
                }
            })
            .collect()
    }

    #[cfg(test)]
    fn open(&self, windows: &Windows) -> usize {
        windows.len()
    }
}

/// A partition's state as of a position.
type Snapshot<S> = (i64, PartitionState<S>);

pub struct EventSession<L: Logic> {
    block: String,
    logic: L,
    time: EventTime,
    files: crate::state_files::StateFiles,
    /// Whether positions stay the same across restarts (offsets), so seen ones can be skipped.
    stable_positions: bool,
    partitions: BTreeMap<u32, PartitionState<L::State>>,
    /// Per partition: snapshots as of batch ends, oldest first, until a commit saves one.
    pending: BTreeMap<u32, Vec<Snapshot<L::State>>>,
    /// Late events (for windows: of windows already closed), and events without a time.
    pub late: u64,
    pub untimed: u64,
    exactly_once: bool,
    /// Exactly-once, per partition: the state of the last committed transaction, each state
    /// saved since with the position it was saved for (oldest first), and whether the first
    /// message since the load was looked at. A transaction's commit takes the state saved
    /// for its positions: a later save may already be there, for a transaction that has not
    /// committed (I-766).
    committed: BTreeMap<u32, PartitionState<L::State>>,
    saved_since: BTreeMap<u32, Saves<L::State>>,
    reconciled: std::collections::BTreeSet<u32>,
    /// The clock, in milliseconds since the Unix epoch.
    now: Box<dyn Fn() -> i64 + Send>,
}

pub type WindowSession = EventSession<WindowLogic>;

fn position_number(position: &Position) -> Option<i64> {
    match position {
        Position::Offset(offset) => Some(*offset),
        Position::Lsn(lsn) => i64::try_from(*lsn).ok(),
        Position::Tag(tag) => i64::try_from(*tag).ok(),
        Position::Opaque(_) => None,
    }
}

pub(crate) fn iso(millis: i64) -> String {
    chrono::DateTime::from_timestamp_millis(millis)
        .map(|t| t.to_rfc3339_opts(chrono::SecondsFormat::Millis, true))
        .unwrap_or_else(|| millis.to_string())
}

impl WindowSession {
    pub fn new(
        block: &str,
        spec: WindowSpec,
        time: Option<EventTime>,
        files: impl Into<crate::state_files::StateFiles>,
        stable_positions: bool,
    ) -> Result<WindowSession, String> {
        spec.check()?;
        Ok(EventSession::with_logic(
            block,
            WindowLogic(spec),
            time,
            files,
            stable_positions,
        ))
    }

    /// Open windows, over the partitions.
    #[cfg(test)]
    pub fn open_windows(&self) -> usize {
        self.open()
    }
}

impl<L: Logic> EventSession<L> {
    pub fn with_logic(
        block: &str,
        logic: L,
        time: Option<EventTime>,
        files: impl Into<crate::state_files::StateFiles>,
        stable_positions: bool,
    ) -> EventSession<L> {
        EventSession {
            block: block.to_string(),
            logic,
            time: time.unwrap_or(EventTime {
                field: None,
                format: Default::default(),
                lateness_ms: 0,
                on_late: mage_service_core::manifest::LatePolicy::Pass,
                idle_ms: None,
            }),
            files: files.into(),
            stable_positions,
            partitions: BTreeMap::new(),
            pending: BTreeMap::new(),
            late: 0,
            untimed: 0,
            exactly_once: false,
            committed: BTreeMap::new(),
            saved_since: BTreeMap::new(),
            reconciled: Default::default(),
            now: Box::new(crate::stream_time::now_ms),
        }
    }

    #[cfg(test)]
    pub fn with_clock(mut self, now: impl Fn() -> i64 + Send + 'static) -> EventSession<L> {
        self.now = Box::new(now);
        self
    }

    /// Exactly-once delivery: saved state falls back to the last committed one (module
    /// docs).
    pub fn exactly_once(mut self, on: bool) -> EventSession<L> {
        self.exactly_once = on;
        self
    }

    /// What is open, over the partitions.
    #[cfg(test)]
    pub fn open(&self) -> usize {
        self.partitions
            .values()
            .map(|s| self.logic.open(&s.state))
            .sum()
    }

    /// Exactly-once, at the partition's first message since the load: state that already
    /// holds it was saved for a transaction that did not commit, so the committed one stands.
    fn reconcile(&mut self, partition: u32, first: i64) -> Result<(), String> {
        if !self.exactly_once || !self.reconciled.insert(partition) {
            return Ok(());
        }
        let state = self.state(partition)?;
        let committed = state.committed.take();
        let unconfirmed = std::mem::take(&mut state.unconfirmed);
        if state.applied.is_some_and(|applied| first <= applied) {
            // The newest state saved before the first message read: the state of the last
            // transaction that committed.
            *state = unconfirmed
                .into_iter()
                .rev()
                .find(|s| s.applied.is_none_or(|applied| applied < first))
                .or_else(|| committed.map(|c| *c))
                .map(|s| s.alone())
                .unwrap_or_default();
        }
        let base = state.alone();
        self.pending.remove(&partition);
        self.saved_since.remove(&partition);
        self.committed.insert(partition, base);
        Ok(())
    }

    /// Exactly-once: the transaction with these positions committed; the state saved for
    /// them is the committed one now.
    fn transaction_committed(&mut self, commits: &[Commit]) {
        for commit in commits {
            let Some(saves) = self.saved_since.get_mut(&commit.partition.0) else {
                continue;
            };
            let position = position_number(&commit.position);
            // The newest save at or before the committed position.
            let chosen = match position {
                Some(position) => saves
                    .iter()
                    .rposition(|(at, _)| at.is_none_or(|at| at <= position)),
                None => saves.len().checked_sub(1),
            };
            if let Some(index) = chosen {
                let (_, saved) = saves.drain(..=index).next_back().expect("chosen");
                self.committed.insert(commit.partition.0, saved);
            }
        }
    }

    fn file(partition: u32) -> String {
        format!("partition-{partition}.json")
    }

    /// The partition's state: in memory, else as saved, else empty.
    fn state(&mut self, partition: u32) -> Result<&mut PartitionState<L::State>, String> {
        if !self.partitions.contains_key(&partition) {
            let file = Self::file(partition);
            let state = match self.files.read(&file)? {
                Some(bytes) => serde_json::from_slice(&bytes)
                    .map_err(|e| e.to_string())
                    .and_then(|saved| PartitionState::from_saved(saved, L::WHAT))
                    .map_err(|e| {
                        format!(
                            "the saved {} in {} are unreadable: {e}",
                            L::WHAT,
                            self.files.describe(&file)
                        )
                    })?,
                None => PartitionState::default(),
            };
            self.partitions.insert(partition, state);
        }
        Ok(self.partitions.get_mut(&partition).expect("inserted"))
    }

    fn apply(&mut self, batch: &RecordBatch) -> Result<RecordBatch, String> {
        let messages = read_envelope(batch).map_err(|e| e.to_string())?;
        let mut out = EnvelopeBuilder::new();
        let lateness = self.time.lateness_ms as i64;
        let time_settings = self.time.clone();
        let idle = time_settings.idle_ms.map(|i| i.min(i64::MAX as u64) as i64);
        let now = (self.now)();
        let stable = self.stable_positions;
        let mut touched = Vec::new();
        // Partitions of timer batches: an engine tick, never a message.
        let mut ticked = Vec::new();
        if let Some(first) = messages
            .iter()
            .filter(|m| !mage_stream_ports::is_timer_tick(m))
            .find_map(|m| m.position)
        {
            let partition = messages[0].partition;
            self.reconcile(partition, first)?;
        }
        for message in &messages {
            if mage_stream_ports::is_timer_tick(message) {
                if !ticked.contains(&message.partition) {
                    ticked.push(message.partition);
                }
                continue;
            }
            let state = self.state(message.partition)?;
            if !touched.contains(&message.partition) {
                // A partition quiet past the idle limit moves on first, so its messages are
                // judged against the time it moved to.
                move_on(state, idle, now);
                touched.push(message.partition);
            }
            if stable
                && let (Some(position), Some(applied)) = (message.position, state.applied)
                && position <= applied
            {
                // Already in the saved state: read again after a restart.
                continue;
            }
            let event: Value = serde_json::from_slice(&message.value).unwrap_or(Value::Null);
            let Some(time) = crate::stream_time::event_time_of(
                &time_settings,
                &message.value,
                message.timestamp,
            ) else {
                self.untimed += 1;
                continue;
            };
            let partition = self.partitions.get_mut(&message.partition).expect("read");
            let watermark = partition.latest.map(|l| l - lateness);
            let added = self
                .logic
                .add(&mut partition.state, &event, time, watermark);
            partition.latest = Some(partition.latest.map_or(time, |l| l.max(time)));
            if let Some(position) = message.position {
                partition.applied = Some(partition.applied.map_or(position, |a| a.max(position)));
            }
            if !added {
                self.late += 1;
            }
        }
        for partition in touched {
            let state = self.partitions.get_mut(&partition).expect("touched");
            let Some(latest) = state.latest else { continue };
            if idle.is_some() {
                state.arrived = Some((now, latest));
            }
            emit(
                &mut out,
                partition,
                self.logic.advance(&mut state.state, latest - lateness),
            );
            let snapshot = state.clone();
            if let Some(applied) = snapshot.applied {
                self.pending
                    .entry(partition)
                    .or_default()
                    .push((applied, snapshot));
            }
        }
        if idle.is_some() {
            for partition in ticked {
                self.state(partition)?;
                let state = self.partitions.get_mut(&partition).expect("read");
                if !move_on(state, idle, now) {
                    continue;
                }
                let latest = state.latest.expect("moved on");
                let emitted = self.logic.advance(&mut state.state, latest - lateness);
                if emitted.is_empty() {
                    // Saved with the next change; a restart counts the quiet time again.
                    continue;
                }
                emit(&mut out, partition, emitted);
                let snapshot = state.clone();
                if let Some(applied) = snapshot.applied {
                    self.pending
                        .entry(partition)
                        .or_default()
                        .push((applied, snapshot));
                }
            }
        }
        out.finish().map_err(|e| e.to_string())
    }

    /// Saves each committed partition's state as of its committed position.
    fn save(&mut self, commits: &[Commit]) -> Result<(), String> {
        for commit in commits {
            let partition = commit.partition.0;
            let Some(pending) = self.pending.get_mut(&partition) else {
                continue;
            };
            let committed = position_number(&commit.position);
            // The newest snapshot at or before the committed position.
            let chosen = match committed {
                Some(position) => pending.iter().rposition(|(at, _)| *at <= position),
                None => pending.len().checked_sub(1),
            };
            let Some(index) = chosen else { continue };
            let (_, mut snapshot) = pending[index].clone();
            let mut saved_since = None;
            if self.exactly_once {
                snapshot = snapshot.alone();
                saved_since = Some((committed, snapshot.clone()));
                // Written with the new state, the committed one and those between: the
                // transactions of the last ones may not commit.
                snapshot.committed = self.committed.get(&partition).cloned().map(Box::new);
                snapshot.unconfirmed = self
                    .saved_since
                    .get(&partition)
                    .map(|saves| saves.iter().map(|(_, s)| s.clone()).collect())
                    .unwrap_or_default();
            }
            let bytes = serde_json::to_vec(&snapshot.saved(L::WHAT)?).map_err(|e| e.to_string())?;
            // The snapshots leave the pending ones only once written: a write that failed (a
            // full disk) dropped them, the next save found nothing to write, and the commit
            // went ahead; a restart lost the windows (I-792).
            self.files.write(&Self::file(partition), &bytes)?;
            pending.drain(..=index);
            if let Some(entry) = saved_since {
                self.saved_since.entry(partition).or_default().push(entry);
            }
        }
        Ok(())
    }
}

/// Moves a partition's latest event time on with the clock when it has been quiet for the
/// idle limit; true when it moved. The clock counts from the load when no message came since.
fn move_on<S>(state: &mut PartitionState<S>, idle_ms: Option<i64>, now: i64) -> bool {
    let (Some(idle_ms), Some(latest)) = (idle_ms, state.latest) else {
        return false;
    };
    let arrived = *state.arrived.get_or_insert((now, latest));
    let moved = mage_stream_core::idle_latest(latest, arrived, now, idle_ms);
    state.latest = Some(moved);
    moved != latest
}

fn emit(out: &mut EnvelopeBuilder, partition: u32, emitted: Vec<Emitted>) {
    for emitted in emitted {
        out.push(&Envelope {
            key: emitted.key.map(String::into_bytes),
            value: serde_json::to_vec(&Value::Object(emitted.value)).unwrap_or_default(),
            headers: vec![],
            partition,
            position: None,
            timestamp: Some(emitted.timestamp),
        });
    }
}

impl<L: Logic> TransformSession for EventSession<L> {
    fn transform(
        &mut self,
        batch: RecordBatch,
    ) -> BoxFuture<'_, Result<TransformOutput, TransformError>> {
        Box::pin(async move {
            let started = std::time::Instant::now();
            let rows_in = batch.num_rows() as u64;
            let emitted = self.apply(&batch).map_err(TransformError::Crash)?;
            let mut output = TransformOutput::default();
            output.blocks.push(mage_stream_ports::BlockStats {
                block: self.block.clone(),
                messages_in: rows_in,
                messages_out: emitted.num_rows() as u64,
                micros: started.elapsed().as_micros() as u64,
            });
            output.outputs.insert(self.block.clone(), emitted);
            Ok(output)
        })
    }

    fn close(&mut self) -> BoxFuture<'_, ()> {
        Box::pin(async {})
    }

    fn committed<'a>(&'a mut self, commits: &'a [Commit]) -> BoxFuture<'a, Result<(), String>> {
        Box::pin(async move { self.save(commits) })
    }

    fn transaction_committed(&mut self, commits: &[Commit]) {
        EventSession::transaction_committed(self, commits);
    }

    fn revoked(&mut self, partition: PartitionId) {
        self.partitions.remove(&partition.0);
        self.pending.remove(&partition.0);
        self.committed.remove(&partition.0);
        self.saved_since.remove(&partition.0);
        self.reconciled.remove(&partition.0);
    }

    fn keeps_state(&self) -> bool {
        true
    }
}

#[cfg(test)]
mod tests {
    use mage_service_core::manifest::{LatePolicy, TimeFormat};
    use mage_stream_core::window::{Aggregate, WindowKind};
    use mage_stream_ports::AssignmentEpoch;
    use serde_json::json;

    use super::*;

    fn session(dir: &std::path::Path) -> WindowSession {
        WindowSession::new(
            "per_card",
            WindowSpec {
                key: Some("card".into()),
                key_as: None,
                kind: WindowKind::Tumbling { size_ms: 60_000 },
                aggregates: vec![
                    ("n".into(), Aggregate::Count),
                    ("total".into(), Aggregate::Sum("amount".into())),
                ],
            },
            Some(EventTime {
                field: Some("at".into()),
                format: TimeFormat::EpochS,
                lateness_ms: 0,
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
        read_envelope(&output.outputs["per_card"])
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
    async fn a_window_closes_when_the_watermark_passes_it_and_survives_a_restart() {
        let dir = tempfile::tempdir().unwrap();
        let mut windows = session(dir.path());
        let first = windows
            .transform(batch(&[
                (0, 0, "a", 1.0),
                (1, 30, "a", 2.0),
                (2, 59, "b", 5.0),
            ]))
            .await
            .unwrap();
        assert!(results(&first).is_empty(), "nothing closed yet");
        windows.committed(&[commit(2)]).await.unwrap();

        // A restart: the saved windows come back, and positions 0 to 2 read again are skipped.
        let mut restarted = session(dir.path());
        let output = restarted
            .transform(batch(&[
                (1, 30, "a", 2.0),
                (2, 59, "b", 5.0),
                (3, 61, "a", 4.0),
            ]))
            .await
            .unwrap();
        let closed = results(&output);
        assert_eq!(
            closed,
            [
                json!({"key": "a", "window_start": "1970-01-01T00:00:00.000Z",
                       "window_end": "1970-01-01T00:01:00.000Z", "n": 2, "total": 3.0}),
                json!({"key": "b", "window_start": "1970-01-01T00:00:00.000Z",
                       "window_end": "1970-01-01T00:01:00.000Z", "n": 1, "total": 5.0}),
            ]
        );
        assert_eq!(restarted.open_windows(), 1);
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn windows_whose_save_failed_are_written_by_the_next_one() {
        use std::os::unix::fs::PermissionsExt;

        let dir = tempfile::tempdir().unwrap();
        let mut windows = session(dir.path());
        windows
            .transform(batch(&[(0, 0, "a", 1.0), (1, 30, "a", 2.0)]))
            .await
            .unwrap();
        // The disk refuses the write (full): the save fails and the commit waits.
        std::fs::set_permissions(dir.path(), std::fs::Permissions::from_mode(0o555)).unwrap();
        let refused = windows.committed(&[commit(1)]).await;
        std::fs::set_permissions(dir.path(), std::fs::Permissions::from_mode(0o755)).unwrap();
        assert!(refused.is_err());
        // Tried again: the windows are written, and a restart has them.
        windows.committed(&[commit(1)]).await.unwrap();
        let mut restarted = session(dir.path());
        let closed = restarted
            .transform(batch(&[(2, 61, "a", 4.0)]))
            .await
            .unwrap();
        assert_eq!(
            results(&closed),
            [
                json!({"key": "a", "window_start": "1970-01-01T00:00:00.000Z",
                    "window_end": "1970-01-01T00:01:00.000Z", "n": 2, "total": 3.0})
            ]
        );
    }

    fn tick() -> RecordBatch {
        let mut builder = EnvelopeBuilder::new();
        builder.push(&mage_stream_ports::timer_tick(0));
        builder.finish().unwrap()
    }

    /// A session whose partitions move on after `idle_ms` of quiet, on a clock the test sets.
    fn idle_session(
        dir: &std::path::Path,
        idle_ms: u64,
        clock: &std::sync::Arc<std::sync::atomic::AtomicI64>,
    ) -> WindowSession {
        let mut windows = session(dir);
        windows.time.idle_ms = Some(idle_ms);
        let clock = clock.clone();
        windows.with_clock(move || clock.load(std::sync::atomic::Ordering::SeqCst))
    }

    #[tokio::test]
    async fn a_quiet_partition_closes_its_last_window_by_the_clock_after_the_idle_limit() {
        use std::sync::atomic::Ordering::SeqCst;
        let dir = tempfile::tempdir().unwrap();
        let clock = std::sync::Arc::new(std::sync::atomic::AtomicI64::new(1_000_000));
        let mut windows = idle_session(dir.path(), 60_000, &clock);
        let first = windows
            .transform(batch(&[(0, 0, "a", 1.0), (1, 59, "a", 2.0)]))
            .await
            .unwrap();
        assert!(results(&first).is_empty());
        clock.store(1_059_999, SeqCst);
        assert!(results(&windows.transform(tick()).await.unwrap()).is_empty());
        // Quiet for 60 s: event time is 59 s plus 60 s, past the window's end.
        clock.store(1_060_000, SeqCst);
        let closed = windows.transform(tick()).await.unwrap();
        assert_eq!(
            results(&closed),
            [
                json!({"key": "a", "window_start": "1970-01-01T00:00:00.000Z",
                    "window_end": "1970-01-01T00:01:00.000Z", "n": 2, "total": 3.0})
            ]
        );
        assert_eq!(windows.untimed, 0, "a tick is not a message");
        // The engine saves the state the ticks changed at the last position.
        windows.committed(&[commit(1)]).await.unwrap();

        // Restarted: the window stays closed, and the time it moved to stands.
        clock.store(2_000_000, SeqCst);
        let mut restarted = idle_session(dir.path(), 60_000, &clock);
        let output = restarted
            .transform(batch(&[
                (1, 59, "a", 2.0),
                (2, 100, "a", 4.0),
                (3, 30, "a", 8.0),
            ]))
            .await
            .unwrap();
        assert!(results(&output).is_empty());
        assert_eq!(restarted.late, 1, "30 s is in the window the clock closed");
        assert_eq!(restarted.open_windows(), 1);
        // After a restart the quiet time counts from the load.
        clock.store(2_059_999, SeqCst);
        assert!(results(&restarted.transform(tick()).await.unwrap()).is_empty());
        clock.store(2_060_000, SeqCst);
        assert_eq!(
            results(&restarted.transform(tick()).await.unwrap()).len(),
            1
        );
    }

    #[tokio::test]
    async fn without_an_idle_limit_a_tick_moves_nothing_and_is_not_counted() {
        let dir = tempfile::tempdir().unwrap();
        let mut windows = session(dir.path());
        windows.transform(batch(&[(0, 0, "a", 1.0)])).await.unwrap();
        let output = windows.transform(tick()).await.unwrap();
        assert!(results(&output).is_empty());
        assert_eq!((windows.untimed, windows.open_windows()), (0, 1));
    }

    #[tokio::test]
    async fn the_key_field_takes_the_name_a_sql_window_gives_it() {
        let dir = tempfile::tempdir().unwrap();
        let mut spec = WindowSpec {
            key: Some("card".into()),
            key_as: Some("card_id".into()),
            kind: WindowKind::Tumbling { size_ms: 60_000 },
            aggregates: vec![("n".into(), Aggregate::Count)],
        };
        let mut windows = WindowSession::new(
            "per_card",
            spec.clone(),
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
        let output = windows
            .transform(batch(&[(0, 0, "a", 1.0), (1, 61, "a", 2.0)]))
            .await
            .unwrap();
        assert_eq!(
            results(&output),
            [
                json!({"card_id": "a", "window_start": "1970-01-01T00:00:00.000Z",
                    "window_end": "1970-01-01T00:01:00.000Z", "n": 1})
            ]
        );
        // The key's field cannot also be an aggregate's.
        spec.aggregates = vec![("card_id".into(), Aggregate::Count)];
        assert!(spec.check().unwrap_err().contains("card_id"));
    }

    #[tokio::test]
    async fn the_saved_windows_are_the_committed_ones_not_the_newest() {
        let dir = tempfile::tempdir().unwrap();
        let mut windows = session(dir.path());
        windows.transform(batch(&[(0, 0, "a", 1.0)])).await.unwrap();
        windows
            .transform(batch(&[(1, 10, "a", 1.0)]))
            .await
            .unwrap();
        // Only position 0 is committed: the save holds one event, and position 1 is read
        // again after a restart and counted then.
        windows.committed(&[commit(0)]).await.unwrap();
        let mut restarted = session(dir.path());
        restarted
            .transform(batch(&[(1, 10, "a", 1.0), (2, 70, "a", 1.0)]))
            .await
            .map(|output| {
                let closed = results(&output);
                assert_eq!(closed[0]["n"], 2, "{closed:?}");
            })
            .unwrap();
    }

    #[tokio::test]
    async fn exactly_once_restarts_from_the_save_of_the_last_committed_transaction() {
        // Saves and commits overlap: transaction 1 commits only after position 2's save,
        // whose transaction never commits (I-766, 4 of 9,990 windows lost in CI).
        let dir = tempfile::tempdir().unwrap();
        let mut windows = session(dir.path()).exactly_once(true);
        windows.transform(batch(&[(0, 0, "a", 1.0)])).await.unwrap();
        windows.committed(&[commit(0)]).await.unwrap();
        TransformSession::transaction_committed(&mut windows, &[commit(0)]);
        // Position 1 closes [0, 60) and opens [60, 120); position 2 closes that one.
        windows
            .transform(batch(&[(1, 70, "a", 1.0)]))
            .await
            .unwrap();
        windows.committed(&[commit(1)]).await.unwrap();
        let second = windows
            .transform(batch(&[(2, 130, "a", 1.0)]))
            .await
            .unwrap();
        assert_eq!(results(&second).len(), 1);
        windows.committed(&[commit(2)]).await.unwrap();
        TransformSession::transaction_committed(&mut windows, &[commit(1)]);

        // The source committed through 1: read again from 2. [0, 60) was output and
        // committed; [60, 120) closes again, with its message of position 1.
        let mut restarted = session(dir.path()).exactly_once(true);
        let again = restarted
            .transform(batch(&[(2, 130, "a", 1.0)]))
            .await
            .unwrap();
        let closed = results(&again);
        assert_eq!(closed.len(), 1, "{closed:?}");
        assert_eq!(closed[0]["n"], 1);
        assert_eq!(
            closed[0]["window_start"],
            results(&second)[0]["window_start"]
        );
    }

    #[tokio::test]
    async fn exactly_once_windows_of_a_transaction_that_did_not_commit_are_dropped() {
        let dir = tempfile::tempdir().unwrap();
        let mut windows = session(dir.path()).exactly_once(true);
        windows.transform(batch(&[(0, 0, "a", 1.0)])).await.unwrap();
        windows.committed(&[commit(0)]).await.unwrap();
        TransformSession::transaction_committed(&mut windows, &[commit(0)]);
        // Position 1 closes the window, and its output is in a transaction that is saved
        // for but never commits: a crash.
        let closing = windows
            .transform(batch(&[(1, 70, "a", 1.0)]))
            .await
            .unwrap();
        assert_eq!(results(&closing).len(), 1);
        windows.committed(&[commit(1)]).await.unwrap();

        // Read again from position 1: the committed windows stand, and the window closes
        // again, so its output is not lost with the aborted transaction.
        let mut restarted = session(dir.path()).exactly_once(true);
        let again = restarted
            .transform(batch(&[(1, 70, "a", 1.0)]))
            .await
            .unwrap();
        let closed = results(&again);
        assert_eq!(closed.len(), 1, "{closed:?}");
        assert_eq!(closed[0]["n"], 1);
    }

    #[tokio::test]
    async fn exactly_once_windows_of_a_committed_transaction_stand() {
        let dir = tempfile::tempdir().unwrap();
        let mut windows = session(dir.path()).exactly_once(true);
        windows.transform(batch(&[(0, 0, "a", 1.0)])).await.unwrap();
        windows.committed(&[commit(0)]).await.unwrap();
        TransformSession::transaction_committed(&mut windows, &[commit(0)]);
        windows
            .transform(batch(&[(1, 70, "a", 1.0)]))
            .await
            .unwrap();
        windows.committed(&[commit(1)]).await.unwrap();
        TransformSession::transaction_committed(&mut windows, &[commit(1)]);

        // The source resumes after position 1: the closed window is not output twice.
        let mut restarted = session(dir.path()).exactly_once(true);
        let next = restarted
            .transform(batch(&[(2, 80, "a", 1.0)]))
            .await
            .unwrap();
        assert!(results(&next).is_empty());
        assert_eq!(restarted.open_windows(), 1);
    }

    #[tokio::test]
    async fn a_file_saved_before_patterns_existed_still_loads() {
        // As 0.4 wrote it: the windows under `windows`, starts as text keys.
        let dir = tempfile::tempdir().unwrap();
        std::fs::write(
            dir.path().join("partition-0.json"),
            r#"{"applied":0,"latest":0,"windows":{"open":{"a":{"0":[60000,{"count":1,
            "seen":[0,1],"sum":[0.0,1.0],"min":[null,1.0],"max":[null,1.0],
            "distinct":[[],[]]}]}}}}"#,
        )
        .unwrap();
        let mut windows = session(dir.path());
        let output = windows
            .transform(batch(&[(1, 70, "a", 2.0)]))
            .await
            .unwrap();
        assert_eq!(results(&output)[0]["total"], 1.0, "the saved window closes");
    }

    #[tokio::test]
    async fn an_event_for_a_closed_window_is_counted_late() {
        let dir = tempfile::tempdir().unwrap();
        let mut windows = session(dir.path());
        windows
            .transform(batch(&[(0, 120, "a", 1.0), (1, 5, "a", 1.0)]))
            .await
            .unwrap();
        assert_eq!(windows.late, 1);
    }
}
