//! A stream's window block as a [`TransformSession`]: the engine keeps each partition's open
//! windows (`mage_stream_core::window`) and emits a message for each window its partition's
//! watermark closes, with the key, the window's start and end and the aggregates. Pattern
//! blocks (`stream_pattern.rs`) run in the same session over their own matching.
//!
//! State is saved with the positions it reflects. After each batch the session keeps the
//! windows the batch changed or closed, as of its last position; before the source commits
//! a position, the changes through it are applied to the saved windows and written to
//! `<data>/state/<pipeline>/<block>/partition-<n>.json`, as a change log beside it
//! (`partition-<n>.changes/`) folded into the whole file as keyed state's is
//! (`keyed_state.rs`), so a restart resumes windows and positions from the same point. A
//! snapshot of every window after each batch, and the whole file at each commit, cost 800 ms
//! a batch and 2.7 s a commit with a million open windows; patterns (`stream_pattern.rs`)
//! are kept the same way, and so are exactly-once streams: each save is a change file kept
//! as unconfirmed until its transaction commits, and recovery drops the change files of
//! transactions that did not commit (as keyed state does, `keyed_state.rs`). With offsets
//! (Kafka, change capture) a restarted stream
//! skips the messages its saved windows already hold, which the source may read again when
//! it stopped between saving and committing; queues redeliver only what they did not
//! acknowledge. A partition that moves to another reader drops its windows here; the state
//! files are on this instance's volume.
//!
//! With exactly-once delivery, windows the file holds may be of a transaction that did not
//! commit; skipping their messages would lose the outputs the transaction discarded. The file
//! then also keeps the windows of the last committed transaction, and the first message read
//! in a partition after a load picks which stand, as keyed state does (`keyed_state.rs`).
//!
//! With `idle_ms` on the event time, a partition quiet that long moves its event time on with
//! the clock at the engine's timer batches (`mage_stream_core::idle_latest`), so its last
//! windows close and absent pattern steps are found without a next message. The clock counts
//! from the last message, or from the load after a restart.

use std::collections::BTreeMap;
use std::collections::BTreeSet;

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
    /// Starts recording what changes in `state`, for saves of the changes only; false when
    /// this logic cannot, and its state is kept whole after each batch.
    fn track_changes(&self, _state: &mut Self::State) -> bool {
        false
    }
    /// What changed since the last call.
    fn take_changes(&self, _state: &mut Self::State) -> Value {
        Value::Null
    }
    /// Applies changes taken from another copy of the state.
    fn apply_changes(&self, _state: &mut Self::State, _changes: Value) -> Result<(), String> {
        Err(format!("the saved {} have no change log", Self::WHAT))
    }
}

/// Change files at most before the whole file is written again, as for keyed state.
const MAX_CHANGE_FILES: usize = 256;
const MIN_CHANGE_LOG_BYTES: usize = 1 << 20;

/// A partition's change log and, when the logic records changes, its state as of the last
/// save, which commits apply the changes to.
#[derive(Default)]
struct Log<S> {
    saved: Option<PartitionState<S>>,
    /// The last change file number given out, the files since the whole file, their bytes.
    seq: u64,
    files: Vec<u64>,
    bytes: usize,
    /// The size of the whole file when last written or read; 0 before it is.
    whole_bytes: usize,
    /// A write failed: its changes are applied to `saved` and in no file.
    failed: bool,
    /// Exactly-once: `saved` is the state of the last committed transaction; these are the
    /// saves written since, not known to have committed, oldest first. A transaction's
    /// commit applies its saves to `saved`.
    unconfirmed: Vec<Unconfirmed>,
    /// Exactly-once: the last change file `saved` holds.
    confirmed: u64,
    /// The `through` of the whole file as read at the load.
    whole_through: u64,
    /// Exactly-once: batches taken for a save whose write failed, written with the next.
    unwritten: Vec<(i64, Option<i64>, Value)>,
    /// Exactly-once, from a load to the partition's first message: the whole file's state and
    /// the change files after it, to rebuild from without the saves of transactions that did
    /// not commit.
    loaded: Option<Loaded<S>>,
}

/// A whole file's state and the change files read after it, by number.
type Loaded<S> = (PartitionState<S>, Vec<(u64, ChangeFile)>);

/// Exactly-once: a save written and not yet known to have committed.
struct Unconfirmed {
    seq: u64,
    size: usize,
    applied: Option<i64>,
    latest: Option<i64>,
    changes: Vec<Value>,
}

/// One save's changes: each batch's, in order.
#[derive(Serialize, Deserialize)]
struct ChangeFile {
    applied: Option<i64>,
    latest: Option<i64>,
    changes: Vec<Value>,
}

/// What a batch left for the next save: the partition's whole state, or its changes.
enum Kept<S> {
    Whole(PartitionState<S>),
    Changes { latest: Option<i64>, changes: Value },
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
    /// The last change file the state holds; later ones are applied at a load.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    through: Option<u64>,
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
            through: None,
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

    fn track_changes(&self, windows: &mut Windows) -> bool {
        windows.track_changes();
        true
    }

    fn take_changes(&self, windows: &mut Windows) -> Value {
        serde_json::to_value(windows.take_changes()).unwrap_or(Value::Null)
    }

    fn apply_changes(&self, windows: &mut Windows, changes: Value) -> Result<(), String> {
        windows.apply_changes(serde_json::from_value(changes).map_err(|e| e.to_string())?);
        Ok(())
    }
}

/// What a batch left, as of its last position.
type Snapshot<S> = (i64, Kept<S>);

pub struct EventSession<L: Logic> {
    block: String,
    logic: L,
    time: EventTime,
    files: crate::state_files::StateFiles,
    /// Whether positions stay the same across restarts (offsets), so seen ones can be skipped.
    stable_positions: bool,
    partitions: BTreeMap<u32, PartitionState<L::State>>,
    /// Per partition: what each batch left (a snapshot, or its changes), oldest first,
    /// until a commit saves it.
    pending: BTreeMap<u32, Vec<Snapshot<L::State>>>,
    /// Per partition: the change log, and the saved state changes apply to.
    logs: BTreeMap<u32, Log<L::State>>,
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
    chrono::DateTime::from_timestamp_millis(millis).map_or_else(
        || millis.to_string(),
        |t| t.to_rfc3339_opts(chrono::SecondsFormat::Millis, true),
    )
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
                format: mage_service_core::manifest::TimeFormat::default(),
                lateness_ms: 0,
                on_late: mage_service_core::manifest::LatePolicy::Pass,
                idle_ms: None,
            }),
            files: files.into(),
            stable_positions,
            partitions: BTreeMap::new(),
            pending: BTreeMap::new(),
            logs: BTreeMap::new(),
            late: 0,
            untimed: 0,
            exactly_once: false,
            committed: BTreeMap::new(),
            saved_since: BTreeMap::new(),
            reconciled: BTreeSet::default(),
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
        self.state(partition)?;
        if let Some((base, read)) = self
            .logs
            .get_mut(&partition)
            .and_then(|log| log.loaded.take())
        {
            return self.reconcile_log(partition, first, base, read);
        }
        let by_changes = self
            .logs
            .get(&partition)
            .is_some_and(|log| log.saved.is_some());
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
        if by_changes {
            // A file of the old form: the state it settled on is written whole in the new
            // one, the committed state changes go on from.
            let state = self.partitions.get_mut(&partition).expect("loaded");
            self.logic.track_changes(&mut state.state);
            self.logic.take_changes(&mut state.state);
            let snapshot = state.alone();
            let log = self.logs.get_mut(&partition).expect("loaded");
            log.saved = Some(snapshot);
            log.unconfirmed.clear();
            self.fold(partition)?;
        }
        Ok(())
    }

    /// Exactly-once over the change log: the whole file's state and the change files before
    /// the first message read; later ones were saved for transactions that did not commit.
    fn reconcile_log(
        &mut self,
        partition: u32,
        first: i64,
        mut base: PartitionState<L::State>,
        read: Vec<(u64, ChangeFile)>,
    ) -> Result<(), String> {
        let holds_first = |change: &ChangeFile| change.applied.is_some_and(|a| first <= a);
        if !read.iter().any(|(_, change)| holds_first(change)) {
            return Ok(());
        }
        let changes = self.change_log(partition);
        let mut dropped = Vec::new();
        for (seq, change) in read {
            if holds_first(&change) || !dropped.is_empty() {
                dropped.push(seq);
                continue;
            }
            for batch in change.changes {
                self.logic.apply_changes(&mut base.state, batch)?;
            }
            base.applied = change.applied.or(base.applied);
            base.latest = change.latest.or(base.latest);
        }
        for seq in &dropped {
            changes.remove(&Self::change_file(*seq))?;
        }
        self.logic.track_changes(&mut base.state);
        let log = self.logs.get_mut(&partition).expect("loaded");
        log.files.retain(|seq| !dropped.contains(seq));
        // The whole file's through, or the last change file kept after it.
        log.confirmed = log
            .files
            .iter()
            .copied()
            .max()
            .unwrap_or(0)
            .max(log.whole_through);
        log.saved = Some(base.alone());
        log.unconfirmed.clear();
        log.unwritten.clear();
        self.pending.remove(&partition);
        self.partitions.insert(partition, base);
        Ok(())
    }

    /// Exactly-once: writes the committed state whole and removes the change files it holds.
    fn fold(&mut self, partition: u32) -> Result<(), String> {
        let changes = self.change_log(partition);
        let log = self.logs.get_mut(&partition).expect("loaded");
        let Some(saved) = log.saved.as_ref() else {
            return Ok(());
        };
        let mut whole = saved.saved(L::WHAT)?;
        whole.through = (log.confirmed > 0).then_some(log.confirmed);
        let bytes = serde_json::to_vec(&whole).map_err(|e| e.to_string())?;
        self.files.write(&Self::file(partition), &bytes)?;
        let through = log.confirmed;
        log.whole_bytes = bytes.len();
        log.files
            .retain(|seq| *seq > through || changes.remove(&Self::change_file(*seq)).is_err());
        log.bytes = log.unconfirmed.iter().map(|u| u.size).sum();
        Ok(())
    }

    /// Exactly-once: the transaction with these positions committed; the state saved for
    /// them is the committed one now.
    fn transaction_committed(&mut self, commits: &[Commit]) {
        for commit in commits {
            let partition = commit.partition.0;
            if let Some(log) = self.logs.get_mut(&partition)
                && log.saved.is_some()
            {
                let position = position_number(&commit.position);
                let count = log
                    .unconfirmed
                    .iter()
                    .take_while(|u| match (u.applied, position) {
                        (Some(applied), Some(position)) => applied <= position,
                        _ => true,
                    })
                    .count();
                let saved = log.saved.as_mut().expect("by changes");
                let mut applied = Ok(());
                for done in log.unconfirmed.drain(..count) {
                    for batch in done.changes {
                        if applied.is_ok() {
                            applied = self.logic.apply_changes(&mut saved.state, batch);
                        }
                    }
                    saved.applied = done.applied.or(saved.applied);
                    saved.latest = done.latest.or(saved.latest);
                    log.confirmed = done.seq;
                }
                let long = log.whole_bytes == 0
                    || log.files.len() >= MAX_CHANGE_FILES
                    || log.bytes > MIN_CHANGE_LOG_BYTES.max(log.whole_bytes / 2);
                // A fold that fails is tried again at the next commit; the log holds it all.
                let folded =
                    applied.and_then(|()| if long { self.fold(partition) } else { Ok(()) });
                if let Err(error) = folded {
                    crate::log::warn(&format!(
                        "{}: folding the saved {} failed, tried again at the next commit: {error}",
                        self.block,
                        L::WHAT
                    ));
                }
                continue;
            }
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

    fn change_log(&self, partition: u32) -> crate::state_files::StateFiles {
        self.files.child(&format!("partition-{partition}.changes"))
    }

    fn change_file(seq: u64) -> String {
        format!("{seq:020}.json")
    }

    /// The partition's state: in memory, else as saved (the whole file, then the change
    /// files after it), else empty.
    fn state(&mut self, partition: u32) -> Result<&mut PartitionState<L::State>, String> {
        if !self.partitions.contains_key(&partition) {
            let file = Self::file(partition);
            let unreadable = |what: String, e: String| {
                format!("the saved {} in {what} are unreadable: {e}", L::WHAT)
            };
            let mut log = Log::default();
            let (mut state, through) = match self.files.read(&file)? {
                Some(bytes) => {
                    log.whole_bytes = bytes.len();
                    let saved: Saved = serde_json::from_slice(&bytes)
                        .map_err(|e| unreadable(self.files.describe(&file), e.to_string()))?;
                    let through = saved.through;
                    let state = PartitionState::from_saved(saved, L::WHAT)
                        .map_err(|e| unreadable(self.files.describe(&file), e))?;
                    (state, through)
                }
                None => (PartitionState::default(), None),
            };
            let changes = self.change_log(partition);
            log.seq = through.unwrap_or(0);
            log.whole_through = log.seq;
            let base = self.exactly_once.then(|| state.alone());
            let mut read = Vec::new();
            for name in changes.list()? {
                let Some(seq) = name
                    .strip_suffix(".json")
                    .and_then(|n| n.parse::<u64>().ok())
                else {
                    continue;
                };
                log.files.push(seq);
                log.seq = log.seq.max(seq);
                // At or before `through`: in the whole file already (a fold that stopped
                // before removing it).
                if through.is_some_and(|through| seq <= through) {
                    continue;
                }
                let Some(bytes) = changes.read(&name)? else {
                    continue;
                };
                log.bytes += bytes.len();
                let change: ChangeFile = serde_json::from_slice(&bytes)
                    .map_err(|e| unreadable(changes.describe(&name), e.to_string()))?;
                for batch in &change.changes {
                    self.logic
                        .apply_changes(&mut state.state, batch.clone())
                        .map_err(|e| unreadable(changes.describe(&name), e))?;
                }
                state.applied = change.applied.or(state.applied);
                state.latest = change.latest.or(state.latest);
                if self.exactly_once {
                    read.push((seq, change));
                }
            }
            log.confirmed = log.seq;
            if self.logic.track_changes(&mut state.state) {
                log.saved = Some(state.alone());
                // A file of the old exactly-once form (committed states inside) is
                // reconciled as it was written.
                let legacy = state.committed.is_some() || !state.unconfirmed.is_empty();
                if let Some(base) = base
                    && !legacy
                {
                    log.loaded = Some((base, read));
                }
            }
            self.logs.insert(partition, log);
            self.partitions.insert(partition, state);
        }
        Ok(self.partitions.get_mut(&partition).expect("inserted"))
    }

    /// Keeps what a batch left in the partition for the next save: its changes when the
    /// logic records them, else a snapshot.
    fn keep(&mut self, partition: u32) {
        let Some(state) = self.partitions.get_mut(&partition) else {
            return;
        };
        let by_changes = self
            .logs
            .get(&partition)
            .is_some_and(|log| log.saved.is_some());
        let kept = if by_changes {
            Kept::Changes {
                latest: state.latest,
                changes: self.logic.take_changes(&mut state.state),
            }
        } else {
            Kept::Whole(state.clone())
        };
        // Without a position nothing is saved (as before): a source that has none.
        if let Some(applied) = state.applied {
            self.pending
                .entry(partition)
                .or_default()
                .push((applied, kept));
        }
    }

    fn apply(&mut self, batch: &RecordBatch) -> Result<RecordBatch, String> {
        let messages = read_envelope(batch).map_err(|e| e.to_string())?;
        let mut out = EnvelopeBuilder::new();
        let lateness = self.time.lateness_ms.cast_signed();
        let time_settings = self.time.clone();
        let idle = time_settings
            .idle_ms
            .map(|i| (i.min(i64::MAX as u64)).cast_signed());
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
            self.keep(partition);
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
                self.keep(partition);
            }
        }
        out.finish().map_err(|e| e.to_string())
    }

    /// Saves each committed partition's state as of its committed position.
    fn save(&mut self, commits: &[Commit]) -> Result<(), String> {
        for commit in commits {
            let partition = commit.partition.0;
            let committed = position_number(&commit.position);
            let by_changes = self
                .logs
                .get(&partition)
                .is_some_and(|log| log.saved.is_some());
            if by_changes {
                self.save_changes(partition, committed)?;
            } else {
                self.save_whole(partition, committed)?;
            }
        }
        Ok(())
    }

    /// The batches through the committed position, applied to the saved state and written
    /// as a change file, or with the whole state when the log is long.
    fn save_changes(&mut self, partition: u32, committed: Option<i64>) -> Result<(), String> {
        let pending = self.pending.entry(partition).or_default();
        let through = pending
            .iter()
            .take_while(|(at, _)| committed.is_none_or(|committed| *at <= committed))
            .count();
        if self.exactly_once {
            return self.save_unconfirmed(partition, through);
        }
        let log = self.logs.get_mut(&partition).expect("by changes");
        if through == 0 && !log.failed {
            return Ok(());
        }
        let failed_before = log.failed;
        log.failed = true;
        let saved = log.saved.as_mut().expect("by changes");
        let mut batches = Vec::with_capacity(through);
        for (at, kept) in pending.drain(..through) {
            let Kept::Changes { latest, changes } = kept else {
                continue;
            };
            self.logic
                .apply_changes(&mut saved.state, changes.clone())?;
            saved.applied = Some(saved.applied.map_or(at, |a| a.max(at)));
            saved.latest = latest.or(saved.latest);
            batches.push(changes);
        }
        let change = serde_json::to_vec(&ChangeFile {
            applied: saved.applied,
            latest: saved.latest,
            changes: batches,
        })
        .map_err(|e| e.to_string())?;
        let changes = self.change_log(partition);
        let log = self.logs.get_mut(&partition).expect("by changes");
        if !failed_before
            && log.whole_bytes > 0
            && log.files.len() < MAX_CHANGE_FILES
            && log.bytes + change.len() <= MIN_CHANGE_LOG_BYTES.max(log.whole_bytes / 2)
        {
            log.seq += 1;
            changes.write(&Self::change_file(log.seq), &change)?;
            log.files.push(log.seq);
            log.bytes += change.len();
            log.failed = false;
            return Ok(());
        }
        let mut whole = log.saved.as_ref().expect("by changes").saved(L::WHAT)?;
        whole.through = Some(log.seq);
        let bytes = serde_json::to_vec(&whole).map_err(|e| e.to_string())?;
        self.files.write(&Self::file(partition), &bytes)?;
        let log = self.logs.get_mut(&partition).expect("by changes");
        log.whole_bytes = bytes.len();
        log.bytes = 0;
        // In the whole file now (`through`): one not removed is skipped at a load.
        log.files
            .retain(|seq| changes.remove(&Self::change_file(*seq)).is_err());
        log.failed = false;
        Ok(())
    }

    /// Exactly-once: the batches through the committed position as a change file, kept as
    /// unconfirmed until their transaction commits (`transaction_committed`).
    fn save_unconfirmed(&mut self, partition: u32, through: usize) -> Result<(), String> {
        let changes = self.change_log(partition);
        let pending = self.pending.entry(partition).or_default();
        let log = self.logs.get_mut(&partition).expect("by changes");
        for (at, kept) in pending.drain(..through) {
            if let Kept::Changes { latest, changes } = kept {
                log.unwritten.push((at, latest, changes));
            }
        }
        if log.unwritten.is_empty() {
            return Ok(());
        }
        let applied = log.unwritten.iter().map(|(at, _, _)| *at).max();
        let latest = log
            .unwritten
            .iter()
            .rev()
            .find_map(|(_, latest, _)| *latest);
        let batches: Vec<Value> = log.unwritten.iter().map(|(_, _, c)| c.clone()).collect();
        let bytes = serde_json::to_vec(&ChangeFile {
            applied,
            latest,
            changes: batches.clone(),
        })
        .map_err(|e| e.to_string())?;
        let seq = log.seq + 1;
        changes.write(&Self::change_file(seq), &bytes)?;
        log.seq = seq;
        log.unwritten.clear();
        log.files.push(seq);
        log.bytes += bytes.len();
        log.unconfirmed.push(Unconfirmed {
            seq,
            size: bytes.len(),
            applied,
            latest,
            changes: batches,
        });
        Ok(())
    }

    /// The newest snapshot through the committed position, written whole.
    fn save_whole(&mut self, partition: u32, committed: Option<i64>) -> Result<(), String> {
        let Some(pending) = self.pending.get_mut(&partition) else {
            return Ok(());
        };
        // The newest snapshot at or before the committed position.
        let chosen = match committed {
            Some(position) => pending.iter().rposition(|(at, _)| *at <= position),
            None => pending.len().checked_sub(1),
        };
        let Some(index) = chosen else { return Ok(()) };
        let Kept::Whole(snapshot) = pending[index].1.clone_whole() else {
            return Ok(());
        };
        // The snapshots leave the pending ones only once written: a write that failed (a
        // full disk) dropped them, the next save found nothing to write, and the commit
        // went ahead; a restart lost the windows (I-792).
        self.write_whole(partition, committed, snapshot)?;
        if let Some(pending) = self.pending.get_mut(&partition) {
            pending.drain(..=index);
        }
        Ok(())
    }

    /// Writes a partition's whole state as of the committed position (with exactly-once,
    /// the committed state and those since next to it) and empties its change log.
    fn write_whole(
        &mut self,
        partition: u32,
        committed: Option<i64>,
        mut snapshot: PartitionState<L::State>,
    ) -> Result<(), String> {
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
        let mut whole = snapshot.saved(L::WHAT)?;
        let log = self.logs.entry(partition).or_default();
        whole.through = (log.seq > 0).then_some(log.seq);
        let bytes = serde_json::to_vec(&whole).map_err(|e| e.to_string())?;
        self.files.write(&Self::file(partition), &bytes)?;
        let changes = self.change_log(partition);
        let log = self.logs.get_mut(&partition).expect("entry");
        log.whole_bytes = bytes.len();
        log.bytes = 0;
        log.files
            .retain(|seq| changes.remove(&Self::change_file(*seq)).is_err());
        if let Some(entry) = saved_since {
            self.saved_since.entry(partition).or_default().push(entry);
        }
        Ok(())
    }
}

impl<S: Clone> Kept<S> {
    fn clone_whole(&self) -> Kept<S> {
        match self {
            Kept::Whole(state) => Kept::Whole(state.clone()),
            Kept::Changes { latest, changes } => Kept::Changes {
                latest: *latest,
                changes: changes.clone(),
            },
        }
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
            let emitted = self.apply(&batch).map_err(TransformError::NotReady)?;
            let mut output = TransformOutput::default();
            output.blocks.push(mage_stream_ports::BlockStats {
                block: self.block.clone(),
                messages_in: rows_in,
                messages_out: emitted.num_rows() as u64,
                micros: u64::try_from(started.elapsed().as_micros()).unwrap_or(u64::MAX),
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
        self.logs.remove(&partition.0);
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

    fn change_files(dir: &std::path::Path) -> Vec<String> {
        let mut names: Vec<String> = std::fs::read_dir(dir.join("partition-0.changes"))
            .map(|entries| {
                entries
                    .map(|e| e.unwrap().file_name().to_string_lossy().to_string())
                    .collect()
            })
            .unwrap_or_default();
        names.sort();
        names
    }

    #[tokio::test]
    async fn a_commit_writes_the_changed_windows_and_a_restart_reads_them() {
        let dir = tempfile::tempdir().unwrap();
        let mut windows = session(dir.path());
        windows
            .transform(batch(&[(0, 0, "a", 1.0), (1, 10, "b", 2.0)]))
            .await
            .unwrap();
        windows.committed(&[commit(1)]).await.unwrap();
        let whole = std::fs::read(dir.path().join("partition-0.json")).unwrap();
        windows
            .transform(batch(&[(2, 20, "a", 3.0)]))
            .await
            .unwrap();
        windows.committed(&[commit(2)]).await.unwrap();
        // Closes a and b, opens c.
        let closed = windows
            .transform(batch(&[(3, 70, "c", 1.0)]))
            .await
            .unwrap();
        assert_eq!(results(&closed).len(), 2);
        windows.committed(&[commit(3)]).await.unwrap();
        // The whole file is as the first save wrote it; two change files followed.
        assert_eq!(
            std::fs::read(dir.path().join("partition-0.json")).unwrap(),
            whole
        );
        assert_eq!(change_files(dir.path()).len(), 2);

        // A restart has c open only, and skips positions it holds.
        let mut restarted = session(dir.path());
        let output = restarted
            .transform(batch(&[
                (2, 20, "a", 3.0),
                (3, 70, "c", 1.0),
                (4, 80, "c", 2.0),
            ]))
            .await
            .unwrap();
        assert!(results(&output).is_empty());
        assert_eq!(restarted.open_windows(), 1);
        let output = restarted
            .transform(batch(&[(5, 130, "d", 1.0)]))
            .await
            .unwrap();
        assert_eq!(
            results(&output),
            [
                json!({"key": "c", "window_start": "1970-01-01T00:01:00.000Z",
                    "window_end": "1970-01-01T00:02:00.000Z", "n": 2, "total": 3.0})
            ]
        );
    }

    #[tokio::test]
    async fn merged_sessions_come_back_merged_from_the_change_log() {
        let dir = tempfile::tempdir().unwrap();
        let sessions = |dir: &std::path::Path| {
            WindowSession::new(
                "per_card",
                WindowSpec {
                    key: Some("card".into()),
                    key_as: None,
                    kind: WindowKind::Session { gap_ms: 10_000 },
                    aggregates: vec![("n".into(), Aggregate::Count)],
                },
                Some(EventTime {
                    field: Some("at".into()),
                    format: TimeFormat::EpochS,
                    lateness_ms: 60_000,
                    on_late: LatePolicy::Pass,
                    idle_ms: None,
                }),
                dir.to_path_buf(),
                true,
            )
            .unwrap()
        };
        let mut windows = sessions(dir.path());
        windows
            .transform(batch(&[(0, 0, "a", 1.0), (1, 18, "a", 1.0)]))
            .await
            .unwrap();
        windows.committed(&[commit(1)]).await.unwrap();
        assert_eq!(windows.open_windows(), 2);
        // 9 is within the gap of both sessions of a: the three become one.
        windows.transform(batch(&[(2, 9, "a", 1.0)])).await.unwrap();
        windows.committed(&[commit(2)]).await.unwrap();
        assert_eq!(change_files(dir.path()).len(), 1);
        assert_eq!(windows.open_windows(), 1);

        let mut restarted = sessions(dir.path());
        let output = restarted
            .transform(batch(&[(3, 200, "b", 1.0)]))
            .await
            .unwrap();
        let closed = results(&output);
        assert_eq!(closed.len(), 1, "{closed:?}");
        assert_eq!(closed[0]["n"], json!(3));
        assert_eq!(closed[0]["window_start"], json!("1970-01-01T00:00:00.000Z"));
        assert_eq!(closed[0]["window_end"], json!("1970-01-01T00:00:28.000Z"));
    }

    #[tokio::test]
    async fn the_window_change_log_is_folded_into_the_whole_file() {
        let dir = tempfile::tempdir().unwrap();
        let mut windows = session(dir.path());
        let rounds = i64::try_from(MAX_CHANGE_FILES).unwrap_or(i64::MAX) + 5;
        for position in 0..=rounds {
            windows
                .transform(batch(&[(position, 1, "a", 1.0)]))
                .await
                .unwrap();
            windows.committed(&[commit(position)]).await.unwrap();
        }
        assert!(change_files(dir.path()).len() < 10);
        let saved: Value =
            serde_json::from_slice(&std::fs::read(dir.path().join("partition-0.json")).unwrap())
                .unwrap();
        assert!(saved["through"].as_u64().unwrap() >= MAX_CHANGE_FILES as u64);

        let mut restarted = session(dir.path());
        let output = restarted
            .transform(batch(&[(rounds + 1, 61, "b", 1.0)]))
            .await
            .unwrap();
        let closed = results(&output);
        assert_eq!(closed.len(), 1);
        assert_eq!(closed[0]["n"], json!(rounds + 1));
    }

    #[tokio::test]
    async fn a_stream_switched_to_exactly_once_goes_on_from_the_change_log() {
        let dir = tempfile::tempdir().unwrap();
        let mut windows = session(dir.path());
        for position in 0..3 {
            windows
                .transform(batch(&[(position, 1, "a", 1.0)]))
                .await
                .unwrap();
            windows.committed(&[commit(position)]).await.unwrap();
        }
        assert_eq!(change_files(dir.path()).len(), 2);
        // The same stream with exactly-once: the log is read, and its saves go on from it.
        let mut once = session(dir.path()).exactly_once(true);
        once.transform(batch(&[(3, 2, "a", 1.0)])).await.unwrap();
        once.committed(&[commit(3)]).await.unwrap();
        TransformSession::transaction_committed(&mut once, &[commit(3)]);
        let mut restarted = session(dir.path()).exactly_once(true);
        let output = restarted
            .transform(batch(&[(4, 61, "b", 1.0)]))
            .await
            .unwrap();
        assert_eq!(results(&output)[0]["n"], json!(4));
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
    async fn exactly_once_saves_write_change_files_and_commits_fold_them() {
        let dir = tempfile::tempdir().unwrap();
        let mut windows = session(dir.path()).exactly_once(true);
        windows.transform(batch(&[(0, 0, "a", 1.0)])).await.unwrap();
        windows.committed(&[commit(0)]).await.unwrap();
        assert!(
            !dir.path().join("partition-0.json").exists(),
            "not committed yet"
        );
        TransformSession::transaction_committed(&mut windows, &[commit(0)]);
        // The first commit writes the whole state.
        let whole = std::fs::read(dir.path().join("partition-0.json")).unwrap();
        assert!(change_files(dir.path()).is_empty());
        for position in 1..4 {
            windows
                .transform(batch(&[(position, 1, "a", 1.0)]))
                .await
                .unwrap();
            windows.committed(&[commit(position)]).await.unwrap();
            TransformSession::transaction_committed(&mut windows, &[commit(position)]);
        }
        assert_eq!(
            std::fs::read(dir.path().join("partition-0.json")).unwrap(),
            whole
        );
        assert_eq!(change_files(dir.path()).len(), 3);
        let mut restarted = session(dir.path()).exactly_once(true);
        let output = restarted
            .transform(batch(&[(4, 61, "b", 1.0)]))
            .await
            .unwrap();
        assert_eq!(results(&output)[0]["n"], json!(4));
    }

    #[tokio::test]
    async fn exactly_once_counts_each_message_once_through_folds_with_commits_behind() {
        // Each transaction commits after the next save (I-766), across more saves than a log
        // holds before it is folded; the restart reads again from the save not committed.
        let dir = tempfile::tempdir().unwrap();
        let mut windows = session(dir.path()).exactly_once(true);
        let last = i64::try_from(MAX_CHANGE_FILES).unwrap_or(i64::MAX) + 40;
        for position in 0..=last {
            windows
                .transform(batch(&[(position, 1, "a", 1.0)]))
                .await
                .unwrap();
            windows.committed(&[commit(position)]).await.unwrap();
            if position > 0 {
                TransformSession::transaction_committed(&mut windows, &[commit(position - 1)]);
            }
        }
        assert!(change_files(dir.path()).len() < MAX_CHANGE_FILES);
        let mut restarted = session(dir.path()).exactly_once(true);
        let output = restarted
            .transform(batch(&[(last, 1, "a", 1.0), (last + 1, 61, "b", 1.0)]))
            .await
            .unwrap();
        let closed = results(&output);
        assert_eq!(closed.len(), 1, "{closed:?}");
        assert_eq!(
            closed[0]["n"],
            json!(last + 1),
            "each position counted once"
        );
    }

    #[tokio::test]
    async fn an_exactly_once_file_of_the_old_form_is_reconciled_as_written() {
        // As exactly-once wrote it before the change log: the newest state (positions 0 and
        // 1) with the committed one (position 0) inside.
        let window = |n: u64| {
            format!(
                r#"{{"open":{{"a":{{"0":[60000,{{"count":{n},"seen":[0,{n}],"sum":[0.0,{n}.0],
                "min":[null,1.0],"max":[null,1.0],"distinct":[[],[]]}}]}}}}}}"#
            )
        };
        let dir = tempfile::tempdir().unwrap();
        std::fs::write(
            dir.path().join("partition-0.json"),
            format!(
                r#"{{"applied":1,"latest":1000,"windows":{},
                "committed":{{"applied":0,"latest":0,"windows":{}}}}}"#,
                window(2),
                window(1)
            ),
        )
        .unwrap();
        // Read again from 1: its transaction did not commit.
        let mut restarted = session(dir.path()).exactly_once(true);
        let output = restarted
            .transform(batch(&[(1, 1, "a", 1.0), (2, 61, "b", 1.0)]))
            .await
            .unwrap();
        assert_eq!(results(&output)[0]["n"], json!(2));
        // Written again in the new form, without the committed state inside.
        let saved: Value =
            serde_json::from_slice(&std::fs::read(dir.path().join("partition-0.json")).unwrap())
                .unwrap();
        assert!(saved.get("committed").is_none(), "{saved}");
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

/// The cost of a batch and its commit by the number of open windows (`cargo test --release
/// -- --ignored window_save_cost --nocapture`). Measured 2026-12-06 on a laptop SSD, a
/// 100-event batch at 10k / 100k / 1M open windows: before, 2 / 20 / 800 ms a batch and
/// 17 / 140 / 2,700 ms its commit; with the end index and the change log, under 1 ms a batch
/// and 5 ms a commit at each. With exactly-once, before: 800 ms a batch and 6.5 s a commit at
/// a million (whole states); now under 1 ms and about 6 ms, as without it.
#[cfg(test)]
mod window_save_cost {
    use mage_service_core::manifest::{LatePolicy, TimeFormat};
    use mage_stream_core::window::{Aggregate, WindowKind};
    use mage_stream_ports::AssignmentEpoch;
    use serde_json::json;

    use super::*;

    fn batch(start: i64, cards: impl Iterator<Item = usize>) -> RecordBatch {
        let mut builder = EnvelopeBuilder::new();
        for (i, card) in cards.enumerate() {
            builder.push(&Envelope {
                key: None,
                value: serde_json::to_vec(
                    &json!({"at": 10, "card": format!("c{card:08}"), "amount": 1.0}),
                )
                .unwrap(),
                headers: vec![],
                partition: 0,
                position: Some(start + i64::try_from(i).unwrap_or(i64::MAX)),
                timestamp: None,
            });
        }
        builder.finish().unwrap()
    }

    #[tokio::test]
    #[ignore = "a measurement: run with --release -- --ignored --nocapture"]
    async fn a_batch_costs_the_same_with_more_open_windows() {
        for (open, exactly_once) in [
            (10_000usize, false),
            (100_000, false),
            (1_000_000, false),
            (100_000, true),
            (1_000_000, true),
        ] {
            let dir = tempfile::tempdir().unwrap();
            let mut windows = WindowSession::new(
                "per_card",
                WindowSpec {
                    key: Some("card".into()),
                    key_as: None,
                    kind: WindowKind::Tumbling { size_ms: 3_600_000 },
                    aggregates: vec![("n".into(), Aggregate::Count)],
                },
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
            .unwrap()
            .exactly_once(exactly_once);
            let c = |p| Commit {
                partition: PartitionId(0),
                epoch: AssignmentEpoch(1),
                position: Position::Offset(p),
            };
            windows.transform(batch(0, 0..open)).await.unwrap();
            windows
                .committed(&[c(i64::try_from(open).unwrap_or(i64::MAX) - 1)])
                .await
                .unwrap();
            TransformSession::transaction_committed(
                &mut windows,
                &[c(i64::try_from(open).unwrap_or(i64::MAX) - 1)],
            );
            let mut at = i64::try_from(open).unwrap_or(i64::MAX);
            let (mut transforms, mut saves) = (Vec::new(), Vec::new());
            for _ in 0..5 {
                let t = std::time::Instant::now();
                windows.transform(batch(at, 0..100)).await.unwrap();
                transforms.push((t.elapsed().as_secs_f64() * 1000.0).round());
                at += 100;
                let t = std::time::Instant::now();
                windows.committed(&[c(at - 1)]).await.unwrap();
                saves.push((t.elapsed().as_secs_f64() * 1000.0).round());
                // The transaction committed, as the engine reports it.
                TransformSession::transaction_committed(&mut windows, &[c(at - 1)]);
            }
            println!(
                "open windows {open}: 100-event batch {transforms:?} ms, its commit {saves:?} ms"
            );
        }
    }
}
