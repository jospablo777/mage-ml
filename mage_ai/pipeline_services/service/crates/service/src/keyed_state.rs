//! Keyed state of a stream block: a JSON value and a timer per key, per partition. The
//! block gets the values and timers of each batch's keys, and the keys whose timers fired,
//! and sends back what it changed (`stream_python.rs`, `stream_rust.rs`).
//!
//! A timer is a time in milliseconds: event time when the stream has `time`, else the time
//! batches arrive. It fires when a batch of its partition moves the watermark (or the
//! arrival time) to it or past it: the engine sends the key with that batch, with its state,
//! and removes the timer unless the block sets it again. Timers fire with batches, so their
//! outputs and changes commit with the batch's positions.
//!
//! Saved with the positions it reflects, as windows are (`stream_window.rs`): each batch's
//! changes are kept with the batch's last position, and before the source commits a position
//! the changes through it are applied to the saved state, written to
//! `<data>/state/<pipeline>/<block>/partition-<n>.json`, or in the object store of
//! `MAGE_SERVICE_STATE_URL` (`state_files.rs`). A restart loads it and, with offsets, skips the
//! messages it already holds.
//!
//! After a partition's first save, a save writes only what the committed batches changed,
//! as one file of a change log
//! (`partition-<n>.changes/<seq>.json`); the whole state is written again (and the log
//! emptied) once the log is half the state's size or [`MAX_CHANGE_FILES`] files. Rewriting
//! the whole state at every commit made a commit's cost grow with the number of keys: with
//! a million keys, 46 MB and 105 ms per batch. A load reads the state, then the log after
//! the state's `through`.
//!
//! With exactly-once delivery (Kafka transactions) a message the saved state holds is not
//! done: the transaction that wrote its outputs may not have committed, and skipped, its
//! outputs would be lost. So each save is a change file kept as unconfirmed until its
//! transaction commits; the commit applies it to the committed state, which alone is folded
//! into the whole file. After a load, the first message read in a partition tells which
//! change files stand: those that already hold it were saved for transactions that did not
//! commit, and are dropped (`reconcile`). Files of the old form, with the committed state
//! inside, are reconciled as they were written and rewritten in the new form. A save costs
//! 5 ms with a million keys (it wrote whole states: 0.9 to 4 s).

use std::collections::{BTreeMap, BTreeSet};
use std::sync::{Arc, RwLock};

use mage_service_core::manifest::EventTime;
use mage_stream_core::{EventClock, PartitionId};
use mage_stream_ports::{Commit, Envelope, Position, RowError, decode_error, is_timer_tick};
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};

/// Change files at most before the whole state is written again: each is a read at a load.
const MAX_CHANGE_FILES: usize = 256;
/// The change log is folded into the state once it is half the state's size, and not before
/// it is this large.
const MIN_CHANGE_LOG_BYTES: usize = 1 << 20;

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
struct Saved {
    /// The last position whose message the values hold.
    applied: Option<i64>,
    /// The last change file the values hold; later ones are applied at a load.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    through: Option<u64>,
    values: BTreeMap<String, Value>,
    /// Per key, when its timer fires.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    timers: BTreeMap<String, i64>,
    /// Exactly-once: the state as of the last committed transaction.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    committed: Option<Box<Saved>>,
    /// Exactly-once: the states saved after `committed` and before this one, oldest first,
    /// whose transactions were not known to have committed: after a crash the source's
    /// committed position may be any of theirs (I-766).
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    unconfirmed: Vec<Saved>,
}

/// One save's changes, a file of the change log: a value or timer, or null when removed.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
struct Change {
    applied: Option<i64>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    values: Changes,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    timers: TimerChanges,
}

impl Saved {
    /// This state without its committed and unconfirmed ones (which are never nested).
    fn alone(&self) -> Saved {
        Saved {
            committed: None,
            unconfirmed: Vec::new(),
            ..self.clone()
        }
    }
}

/// A batch's changes: a key's new value, or None when the key was removed.
pub type Changes = BTreeMap<String, Option<Value>>;
/// A batch's timer changes: a key's new time, or None when its timer was removed.
pub type TimerChanges = BTreeMap<String, Option<i64>>;

/// What a batch changed in a block's state.
#[derive(Debug, Clone, Default)]
pub struct Update {
    pub values: Changes,
    pub timers: TimerChanges,
}

#[derive(Default)]
pub struct Partition {
    saved: Saved,
    /// The saved values with the changes not yet committed.
    current: BTreeMap<String, Value>,
    /// The saved timers with the changes not yet committed.
    timers: BTreeMap<String, i64>,
    applied: Option<i64>,
    /// Each batch's changes, by its last position, oldest first.
    pending: Vec<(Option<i64>, Update)>,
    /// Exactly-once: `saved` is the state of the last committed transaction, and these are
    /// the saves written since, not known to have committed, oldest first (file number,
    /// size, changes); a transaction's commit applies its saves to `saved` (I-766).
    unconfirmed: Vec<(u64, usize, Change)>,
    /// Exactly-once: the last change file `saved` holds, and the whole file's `through` as
    /// read at the load.
    confirmed: u64,
    whole_through: u64,
    /// Exactly-once: changes taken for a save whose write failed, written with the next.
    unwritten_change: Option<Change>,
    /// Exactly-once, from a load to the partition's first message: the whole file's state and
    /// the change files after it, to rebuild from without the saves of transactions that did
    /// not commit.
    loaded: Option<Loaded>,
    /// Exactly-once: the partition's first message since the load was looked at.
    reconciled: bool,
    /// Committed changes merged into `saved` but not yet in its file: a write that failed
    /// (a full disk) left them merged, the next save found nothing pending and wrote
    /// nothing, and the commit went ahead; a restart lost them (I-792).
    unwritten: bool,
    /// The last change file number given out.
    seq: u64,
    /// Change files written since the whole state (or left from before it), and their bytes.
    change_files: Vec<u64>,
    change_bytes: usize,
    /// The size of the whole state when it was last written or read; 0 before it is.
    state_bytes: usize,
}

/// A whole file's state and the change files read after it, by number.
type Loaded = (Saved, Vec<(u64, Change)>);

/// What a save writes: a change file, or the whole state and the change files it folds in.
enum Write {
    Change(u64, Vec<u8>),
    Whole(Vec<u8>, Vec<u64>),
    /// Exactly-once: a change file not yet known committed.
    Unconfirmed(u64, Vec<u8>, Change),
}

/// What a save wrote: a change file and its size, or the whole state's size and the change
/// files it could not remove.
enum Written {
    Change(u64, usize),
    Whole(usize, Vec<u64>),
    Unconfirmed(u64, usize, Change),
}

pub struct KeyedState {
    files: crate::state_files::StateFiles,
    /// Shared with the service API, which reads keys (`view`).
    partitions: StateView,
    exactly_once: bool,
}

/// A block's keyed state as the service API reads it: the partitions this instance holds.
pub type StateView = Arc<RwLock<BTreeMap<u32, Partition>>>;

/// What a key holds in a view: its partition, value and timer.
#[derive(Debug, Clone, PartialEq)]
pub struct Found {
    pub partition: u32,
    pub value: Option<Value>,
    pub timer: Option<i64>,
}

/// A key's current value and timer, from the partitions the view holds; changes of batches
/// not yet committed included.
pub fn lookup(view: &StateView, key: &str) -> Option<Found> {
    let partitions = view
        .read()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    partitions.iter().find_map(|(partition, state)| {
        let value = state.current.get(key).cloned();
        let timer = state.timers.get(key).copied();
        (value.is_some() || timer.is_some()).then_some(Found {
            partition: *partition,
            value,
            timer,
        })
    })
}

/// Per partition the view holds: its keys with a value and its timers.
pub fn counts(view: &StateView) -> Vec<(u32, usize, usize)> {
    let partitions = view
        .read()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    partitions
        .iter()
        .map(|(partition, state)| (*partition, state.current.len(), state.timers.len()))
        .collect()
}

fn position_number(position: &Position) -> Option<i64> {
    match position {
        Position::Offset(offset) => Some(*offset),
        Position::Lsn(lsn) => i64::try_from(*lsn).ok(),
        Position::Tag(tag) => i64::try_from(*tag).ok(),
        Position::Opaque(_) => None,
    }
}

fn merge<T>(
    into: &mut BTreeMap<String, T>,
    changes: impl IntoIterator<Item = (String, Option<T>)>,
) {
    for (key, value) in changes {
        match value {
            Some(value) => {
                into.insert(key, value);
            }
            None => {
                into.remove(&key);
            }
        }
    }
}

impl KeyedState {
    pub fn new(files: impl Into<crate::state_files::StateFiles>) -> KeyedState {
        KeyedState {
            files: files.into(),
            partitions: StateView::default(),
            exactly_once: false,
        }
    }

    /// Exactly-once delivery: the saved state falls back to the last committed one (module
    /// docs).
    pub fn exactly_once(mut self, on: bool) -> KeyedState {
        self.exactly_once = on;
        self
    }

    pub fn view(&self) -> StateView {
        self.partitions.clone()
    }

    fn file(partition: u32) -> String {
        format!("partition-{partition}.json")
    }

    fn change_folder(partition: u32) -> String {
        format!("partition-{partition}.changes")
    }

    fn change_file(seq: u64) -> String {
        format!("{seq:020}.json")
    }

    /// Runs `f` on the partition's state, loaded from its file the first time.
    fn with<T>(&self, partition: u32, f: impl FnOnce(&mut Partition) -> T) -> Result<T, String> {
        let file = Self::file(partition);
        let mut partitions = self
            .partitions
            .write()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let state = match partitions.entry(partition) {
            std::collections::btree_map::Entry::Occupied(entry) => entry.into_mut(),
            std::collections::btree_map::Entry::Vacant(entry) => {
                let (mut saved, state_bytes): (Saved, usize) = match self.files.read(&file)? {
                    Some(bytes) => (
                        serde_json::from_slice(&bytes).map_err(|e| {
                            format!(
                                "the saved state in {} is unreadable: {e}",
                                self.files.describe(&file)
                            )
                        })?,
                        bytes.len(),
                    ),
                    None => (Saved::default(), 0),
                };
                let log = self.files.child(&Self::change_folder(partition));
                let mut seq = saved.through.unwrap_or(0);
                let whole_through = seq;
                let mut change_files = Vec::new();
                let mut change_bytes = 0;
                // A file of the old exactly-once form (committed states inside) is reconciled
                // as it was written.
                let legacy = saved.committed.is_some() || !saved.unconfirmed.is_empty();
                let base = (self.exactly_once && !legacy).then(|| saved.alone());
                let mut read = Vec::new();
                for name in log.list()? {
                    let Some(number) = name
                        .strip_suffix(".json")
                        .and_then(|n| n.parse::<u64>().ok())
                    else {
                        continue;
                    };
                    change_files.push(number);
                    seq = seq.max(number);
                    // At or before `through`: folded in already (a compaction that stopped
                    // before removing it).
                    if saved.through.is_some_and(|through| number <= through) {
                        continue;
                    }
                    let Some(bytes) = log.read(&name)? else {
                        continue;
                    };
                    let change: Change = serde_json::from_slice(&bytes).map_err(|e| {
                        format!(
                            "the saved state change {} is unreadable: {e}",
                            log.describe(&name)
                        )
                    })?;
                    change_bytes += bytes.len();
                    if base.is_some() {
                        read.push((number, change.clone()));
                    }
                    merge(&mut saved.values, change.values);
                    merge(&mut saved.timers, change.timers);
                    if let Some(at) = change.applied {
                        saved.applied = Some(saved.applied.map_or(at, |a| a.max(at)));
                    }
                }
                entry.insert(Partition {
                    current: saved.values.clone(),
                    timers: saved.timers.clone(),
                    applied: saved.applied,
                    saved,
                    pending: Vec::new(),
                    unconfirmed: Vec::new(),
                    confirmed: seq,
                    whole_through,
                    unwritten_change: None,
                    loaded: base.map(|base| (base, read)),
                    reconciled: false,
                    unwritten: false,
                    seq,
                    change_files,
                    change_bytes,
                    state_bytes,
                })
            }
        };
        Ok(f(state))
    }

    /// The last position the state holds in the partition.
    pub fn applied(&mut self, partition: u32) -> Result<Option<i64>, String> {
        self.with(partition, |state| state.applied)
    }

    /// Exactly-once, at the partition's first message since the state was loaded (`first`,
    /// the first offset its assignment reads): the change files saved for transactions that
    /// did not commit hold it, and the state is rebuilt without them (they are removed); a
    /// file of the old form falls back to the committed state inside it. Returns whether it
    /// fell back.
    pub fn reconcile(&mut self, partition: u32, first: i64) -> Result<bool, String> {
        let exactly_once = self.exactly_once;
        let (fell_back, dropped, refold) = self.with(partition, |state| {
            if !exactly_once || state.reconciled {
                return (false, Vec::new(), false);
            }
            state.reconciled = true;
            let holds = |change: &Change| change.applied.is_some_and(|a| first <= a);
            if let Some((mut base, read)) = state.loaded.take() {
                if !read.iter().any(|(_, change)| holds(change)) {
                    return (false, Vec::new(), false);
                }
                let mut dropped = Vec::new();
                for (seq, change) in read {
                    if holds(&change) || !dropped.is_empty() {
                        dropped.push(seq);
                        continue;
                    }
                    merge(&mut base.values, change.values);
                    merge(&mut base.timers, change.timers);
                    if let Some(at) = change.applied {
                        base.applied = Some(base.applied.map_or(at, |a| a.max(at)));
                    }
                }
                state.change_files.retain(|seq| !dropped.contains(seq));
                // The whole file's through, or the last change file kept after it.
                state.confirmed = state
                    .change_files
                    .iter()
                    .copied()
                    .max()
                    .unwrap_or(0)
                    .max(state.whole_through);
                state.current = base.values.clone();
                state.timers = base.timers.clone();
                state.applied = base.applied;
                state.saved = base;
                state.pending.clear();
                state.unconfirmed.clear();
                state.unwritten_change = None;
                return (true, dropped, false);
            }
            let committed = state.saved.committed.take();
            let unconfirmed = std::mem::take(&mut state.saved.unconfirmed);
            let legacy = committed.is_some() || !unconfirmed.is_empty();
            if legacy && state.saved.applied.is_some_and(|applied| first <= applied) {
                // The newest state saved before the first message read: the state of the
                // last transaction that committed.
                let base = unconfirmed
                    .into_iter()
                    .rev()
                    .find(|s| s.applied.is_none_or(|applied| applied < first))
                    .or_else(|| committed.map(|c| *c))
                    .map(|s| s.alone())
                    .unwrap_or_default();
                state.current = base.values.clone();
                state.timers = base.timers.clone();
                state.applied = base.applied;
                state.pending.clear();
                state.saved = base;
                return (true, Vec::new(), true);
            }
            (false, Vec::new(), legacy)
        })?;
        let log = self.files.child(&Self::change_folder(partition));
        for seq in dropped {
            log.remove(&Self::change_file(seq))?;
        }
        if refold {
            // Written again in the new form, without the committed states inside.
            self.fold(partition)?;
        }
        Ok(fell_back)
    }

    /// Exactly-once: writes the committed state whole (`saved`, through its last change file)
    /// and removes the change files it holds.
    fn fold(&mut self, partition: u32) -> Result<(), String> {
        let prepared = {
            let mut partitions = self
                .partitions
                .write()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            let Some(state) = partitions.get_mut(&partition) else {
                return Ok(());
            };
            let mut whole = state.saved.alone();
            whole.through = (state.confirmed > 0).then_some(state.confirmed);
            let folded: Vec<u64> = state
                .change_files
                .iter()
                .copied()
                .filter(|seq| *seq <= state.confirmed)
                .collect();
            (
                serde_json::to_vec(&whole).map_err(|e| e.to_string())?,
                folded,
            )
        };
        let (bytes, folded) = prepared;
        self.files.write(&Self::file(partition), &bytes)?;
        let log = self.files.child(&Self::change_folder(partition));
        let removed: Vec<u64> = folded
            .into_iter()
            .filter(|seq| log.remove(&Self::change_file(*seq)).is_ok())
            .collect();
        let mut partitions = self
            .partitions
            .write()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if let Some(state) = partitions.get_mut(&partition) {
            state.state_bytes = bytes.len();
            state.change_files.retain(|seq| !removed.contains(seq));
            state.change_bytes = state.unconfirmed.iter().map(|(_, size, _)| size).sum();
        }
        Ok(())
    }

    /// Exactly-once: the transaction with these positions committed, so its saves are the
    /// committed state now; the log is folded into the whole file when it is long.
    pub fn transaction_committed(&mut self, commits: &[Commit]) {
        if !self.exactly_once {
            return;
        }
        let mut long = Vec::new();
        {
            let mut partitions = self
                .partitions
                .write()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            for commit in commits {
                let Some(state) = partitions.get_mut(&commit.partition.0) else {
                    continue;
                };
                let position = position_number(&commit.position);
                let count = state
                    .unconfirmed
                    .iter()
                    .take_while(|(_, _, change)| match (change.applied, position) {
                        (Some(applied), Some(position)) => applied <= position,
                        _ => true,
                    })
                    .count();
                for (seq, _, change) in state.unconfirmed.drain(..count) {
                    merge(&mut state.saved.values, change.values);
                    merge(&mut state.saved.timers, change.timers);
                    if let Some(at) = change.applied {
                        state.saved.applied = Some(state.saved.applied.map_or(at, |a| a.max(at)));
                    }
                    state.confirmed = seq;
                }
                if state.state_bytes == 0
                    || state.change_files.len() >= MAX_CHANGE_FILES
                    || state.change_bytes > MIN_CHANGE_LOG_BYTES.max(state.state_bytes / 2)
                {
                    long.push(commit.partition.0);
                }
            }
        }
        for partition in long {
            // A fold that fails is tried again at the next commit; the log holds it all.
            if let Err(error) = self.fold(partition) {
                crate::log::warn(&format!(
                    "Folding the keyed state of partition {partition} failed, tried again at \
                     the next commit: {error}"
                ));
            }
        }
    }

    /// The values of these keys, for a batch.
    pub fn slice(&mut self, partition: u32, keys: &[String]) -> Result<Map<String, Value>, String> {
        self.with(partition, |state| {
            keys.iter()
                .filter_map(|key| Some((key.clone(), state.current.get(key)?.clone())))
                .collect()
        })
    }

    /// The timers of these keys, for a batch.
    pub fn timers(
        &mut self,
        partition: u32,
        keys: &[String],
    ) -> Result<Map<String, Value>, String> {
        self.with(partition, |state| {
            keys.iter()
                .filter_map(|key| Some((key.clone(), Value::from(*state.timers.get(key)?))))
                .collect()
        })
    }

    /// The timers due at `time`: at it or before it.
    pub fn due(&mut self, partition: u32, time: i64) -> Result<BTreeMap<String, i64>, String> {
        self.with(partition, |state| {
            state
                .timers
                .iter()
                .filter(|(_, at)| **at <= time)
                .map(|(key, at)| (key.clone(), *at))
                .collect()
        })
    }

    /// A batch's changes (null removes a key or a timer), as of the batch's last position.
    pub fn apply(
        &mut self,
        partition: u32,
        last: Option<i64>,
        update: Update,
    ) -> Result<(), String> {
        self.with(partition, |state| {
            merge(&mut state.current, update.values.clone());
            merge(&mut state.timers, update.timers.clone());
            if let Some(last) = last {
                state.applied = Some(state.applied.map_or(last, |a| a.max(last)));
            }
            state.pending.push((last, update));
        })
    }

    /// Saves each committed partition's state as of its committed position.
    pub fn save(&mut self, commits: &[Commit]) -> Result<(), String> {
        for commit in commits {
            let partition = commit.partition.0;
            // The file is written outside the lock; the API keeps reading meanwhile.
            let write = {
                let mut partitions = self
                    .partitions
                    .write()
                    .unwrap_or_else(std::sync::PoisonError::into_inner);
                let Some(state) = partitions.get_mut(&partition) else {
                    continue;
                };
                let committed = position_number(&commit.position);
                let through = state
                    .pending
                    .iter()
                    .take_while(|(at, _)| match (at, committed) {
                        (Some(at), Some(committed)) => *at <= committed,
                        // Without comparable positions, everything read so far is committed.
                        _ => true,
                    })
                    .count();
                if self.exactly_once {
                    // The batches' changes as a change file, unconfirmed until their
                    // transaction commits (`transaction_committed`); `saved` stays the
                    // committed state.
                    if through == 0 && state.unwritten_change.is_none() {
                        continue;
                    }
                    let mut change = state.unwritten_change.take().unwrap_or_default();
                    for (at, update) in state.pending.drain(..through) {
                        change.values.extend(update.values);
                        change.timers.extend(update.timers);
                        if let Some(at) = at {
                            change.applied = Some(change.applied.map_or(at, |a| a.max(at)));
                        }
                    }
                    let bytes = serde_json::to_vec(&change).map_err(|e| e.to_string())?;
                    state.seq += 1;
                    state.unwritten_change = Some(change.clone());
                    Write::Unconfirmed(state.seq, bytes, change)
                } else {
                    if through == 0 && !state.unwritten {
                        continue;
                    }
                    // A write that failed left its changes merged and in no file: the whole
                    // state is written next.
                    let failed_before = state.unwritten;
                    state.unwritten = true;
                    let mut change = Change::default();
                    for (at, update) in state.pending.drain(..through) {
                        change.values.extend(update.values);
                        change.timers.extend(update.timers);
                        if let Some(at) = at {
                            state.saved.applied =
                                Some(state.saved.applied.map_or(at, |a| a.max(at)));
                        }
                    }
                    merge(&mut state.saved.values, change.values.clone());
                    merge(&mut state.saved.timers, change.timers.clone());
                    change.applied = state.saved.applied;

                    let mut logged = None;
                    // A partition's first save writes the whole state (small then), so its
                    // `partition-<n>.json` is there from the start.
                    if !failed_before && state.state_bytes > 0 {
                        let bytes = serde_json::to_vec(&change).map_err(|e| e.to_string())?;
                        if state.change_files.len() < MAX_CHANGE_FILES
                            && state.change_bytes + bytes.len()
                                <= MIN_CHANGE_LOG_BYTES.max(state.state_bytes / 2)
                        {
                            state.seq += 1;
                            logged = Some(Write::Change(state.seq, bytes));
                        }
                    }
                    if let Some(write) = logged {
                        write
                    } else {
                        state.saved.through = Some(state.seq);
                        let bytes = serde_json::to_vec(&state.saved).map_err(|e| e.to_string())?;
                        Write::Whole(bytes, state.change_files.clone())
                    }
                }
            };
            let log = self.files.child(&Self::change_folder(partition));
            let written = match write {
                Write::Change(seq, bytes) => {
                    log.write(&Self::change_file(seq), &bytes)?;
                    Written::Change(seq, bytes.len())
                }
                Write::Unconfirmed(seq, bytes, change) => {
                    log.write(&Self::change_file(seq), &bytes)?;
                    Written::Unconfirmed(seq, bytes.len(), change)
                }
                Write::Whole(bytes, folded) => {
                    self.files.write(&Self::file(partition), &bytes)?;
                    // The state holds them now (`through`): one not removed is skipped at a
                    // load, and removed after the next whole write.
                    let kept = folded
                        .into_iter()
                        .filter(|seq| log.remove(&Self::change_file(*seq)).is_err())
                        .collect();
                    Written::Whole(bytes.len(), kept)
                }
            };
            // Saves run one at a time: nothing changed these fields meanwhile.
            if let Some(state) = self
                .partitions
                .write()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .get_mut(&partition)
            {
                state.unwritten = false;
                match written {
                    Written::Change(seq, bytes) => {
                        state.change_files.push(seq);
                        state.change_bytes += bytes;
                    }
                    Written::Whole(bytes, kept) => {
                        state.state_bytes = bytes;
                        state.change_bytes = 0;
                        state.change_files = kept;
                    }
                    Written::Unconfirmed(seq, bytes, change) => {
                        state.unwritten_change = None;
                        state.change_files.push(seq);
                        state.change_bytes += bytes;
                        state.unconfirmed.push((seq, bytes, change));
                    }
                }
            }
        }
        Ok(())
    }

    pub fn revoked(&mut self, partition: u32) {
        self.partitions
            .write()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .remove(&partition);
    }
}

/// The keyed state of a stream's blocks, for a session that runs them: which blocks keep
/// state and by what field, the messages each batch skips, what it sends and the changes it
/// gets back.
pub struct BlockStates {
    /// Per block with keyed state: its uuid, the source messages' field that keys it, the
    /// store.
    blocks: Vec<(String, String, KeyedState)>,
    /// Whether positions stay the same across restarts (offsets), so held ones are skipped.
    stable: bool,
    /// The stream's event time, and per partition its watermark for timers; without it,
    /// timers are in the time batches arrive.
    time: Option<(EventTime, EventClock)>,
}

/// A batch's messages as keyed state sees them.
#[derive(Default)]
pub struct BatchKeys {
    /// The last position of the messages that run.
    pub last: Option<i64>,
    /// Per block, the keys of the messages that run and of the timers that fire.
    keys: Vec<BTreeSet<String>>,
    /// Per block, the timers that fire with the batch.
    fired: Vec<BTreeMap<String, i64>>,
    /// The time timers are judged by: the partition's watermark after the batch, or the
    /// batch's arrival.
    pub watermark: Option<i64>,
}

impl BatchKeys {
    /// Whether any timer fires with the batch.
    pub fn fires_any(&self) -> bool {
        self.fired.iter().any(|fired| !fired.is_empty())
    }
}

/// What a batch sends to the blocks with keyed state, per block.
pub struct Outgoing {
    pub state: Value,
    pub timers: Value,
    pub fired: Value,
    pub watermark: Option<i64>,
}

/// A batch's messages sorted for a block runner (`stream_python.rs`, `stream_rust.rs`).
pub struct Admitted {
    pub partition: u32,
    /// The rows of the batch that run, in order.
    pub rows: Vec<usize>,
    /// The messages the source could not decode: they fail on their own, before any block.
    pub undecoded: Vec<RowError>,
    /// The keys the batch runs and the timers it fires, for `apply`.
    pub keys: BatchKeys,
    /// What the blocks with keyed state get; None without keyed state.
    pub outgoing: Option<Outgoing>,
}

fn now_ms() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |d| i64::try_from(d.as_millis()).unwrap_or(i64::MAX))
}

impl BlockStates {
    /// The blocks with `state_key` in their configuration, keeping state in `state`.
    pub fn new(
        order: &[mage_service_core::manifest::Block],
        state: &crate::state_files::StateFiles,
        stable: bool,
        time: Option<EventTime>,
    ) -> BlockStates {
        let blocks = order
            .iter()
            .filter_map(|block| {
                let key = block.configuration.get("state_key")?.as_str()?.to_string();
                Some((
                    block.uuid.clone(),
                    key,
                    KeyedState::new(state.child(&crate::executor::sanitize(&block.uuid))),
                ))
            })
            .collect();
        let time = time.map(|settings| {
            let clock = crate::stream_time::clock_of(&settings);
            (settings, clock)
        });
        BlockStates {
            blocks,
            stable,
            time,
        }
    }

    pub fn is_empty(&self) -> bool {
        self.blocks.is_empty()
    }

    /// Per block, its field and what the service API reads of its state.
    pub fn views(&self) -> Vec<(String, String, StateView)> {
        self.blocks
            .iter()
            .map(|(block, field, store)| (block.clone(), field.clone(), store.view()))
            .collect()
    }

    /// The field that keys a block's state.
    pub fn key_field(&self, block: &str) -> Option<&str> {
        self.blocks
            .iter()
            .find(|(uuid, _, _)| uuid == block)
            .map(|(_, field, _)| field.as_str())
    }

    /// Exactly-once delivery for every block's state (`KeyedState::exactly_once`).
    pub fn exactly_once(mut self, on: bool) -> BlockStates {
        self.blocks = self
            .blocks
            .into_iter()
            .map(|(block, field, store)| (block, field, store.exactly_once(on)))
            .collect();
        self
    }

    /// The last position the state holds in the partition, when positions are stable: a
    /// message at or before it was run before a restart and is not run again. `first` is
    /// the batch's first message position: with exactly-once, the state of a transaction
    /// that did not commit gives way to the committed one first (`KeyedState::reconcile`).
    pub fn held(&mut self, partition: u32, first: Option<i64>) -> Result<Option<i64>, String> {
        if let Some(first) = first {
            for (_, _, store) in &mut self.blocks {
                store.reconcile(partition, first)?;
            }
        }
        match self.blocks.first_mut() {
            Some((_, _, store)) if self.stable => store.applied(partition),
            _ => Ok(None),
        }
    }

    /// Sorts a batch's envelopes for a block runner. A timer batch's envelope is not a
    /// message: its partition's due timers fire (a chain passes it on with the messages of
    /// the run before). With keyed state and stable positions, messages the saved state
    /// holds already (read again after a restart) are done and do not run again. None when
    /// nothing runs: every message was held already, or a timer batch has nothing due.
    pub fn admit(&mut self, envelopes: &[Envelope]) -> Result<Option<Admitted>, String> {
        let partition = envelopes.first().map_or(0, |e| e.partition);
        let first = envelopes
            .iter()
            .filter(|e| !is_timer_tick(e))
            .find_map(|e| e.position);
        let held = self.held(partition, first)?;
        let mut keys = self.batch();
        let ticks = envelopes.iter().any(is_timer_tick);
        let mut rows = Vec::with_capacity(envelopes.len());
        let mut undecoded = Vec::new();
        for (row, envelope) in envelopes.iter().enumerate() {
            if is_timer_tick(envelope) {
                continue;
            }
            if let (Some(held), Some(position)) = (held, envelope.position)
                && position <= held
            {
                continue;
            }
            self.note(&mut keys, envelope);
            match decode_error(envelope) {
                Some(error) => undecoded.push(RowError { row, error }),
                None => rows.push(row),
            }
        }
        if rows.is_empty() && !ticks && !self.is_empty() && undecoded.is_empty() {
            return Ok(None);
        }
        self.fire(partition, &mut keys)?;
        if ticks && rows.is_empty() && undecoded.is_empty() && !keys.fires_any() {
            return Ok(None);
        }
        let outgoing = self.outgoing(partition, &keys)?;
        Ok(Some(Admitted {
            partition,
            rows,
            undecoded,
            keys,
            outgoing,
        }))
    }

    pub fn batch(&self) -> BatchKeys {
        BatchKeys {
            last: None,
            keys: vec![BTreeSet::default(); self.blocks.len()],
            fired: vec![BTreeMap::default(); self.blocks.len()],
            watermark: None,
        }
    }

    /// Notes a message that runs: its position, its key for each block, and its event time.
    pub fn note(&mut self, batch: &mut BatchKeys, envelope: &mage_stream_ports::Envelope) {
        if self.blocks.is_empty() {
            return;
        }
        batch.last = envelope.position.or(batch.last);
        let value: Value = serde_json::from_slice(&envelope.value).unwrap_or(Value::Null);
        for (index, (_, field, _)) in self.blocks.iter().enumerate() {
            batch.keys[index].insert(mage_stream_core::window::key_of(&value, Some(field)));
        }
        if let Some((settings, clock)) = &mut self.time {
            let now = now_ms();
            let time = crate::stream_time::within_reach(
                crate::stream_time::event_time_of(settings, &envelope.value, envelope.timestamp),
                now,
            );
            clock.observe_at(PartitionId(envelope.partition), &[time], now);
        }
    }

    /// The timers the batch fires: due at the partition's watermark after its messages, or
    /// at the time it arrived.
    pub fn fire(&mut self, partition: u32, batch: &mut BatchKeys) -> Result<(), String> {
        if self.blocks.is_empty() {
            return Ok(());
        }
        batch.watermark = match &mut self.time {
            Some((_, clock)) => {
                clock.idle(PartitionId(partition), now_ms());
                clock.watermark(PartitionId(partition))
            }
            None => Some(now_ms()),
        };
        let Some(watermark) = batch.watermark else {
            return Ok(());
        };
        for (index, (_, _, store)) in self.blocks.iter_mut().enumerate() {
            let due = store.due(partition, watermark)?;
            batch.keys[index].extend(due.keys().cloned());
            batch.fired[index] = due;
        }
        Ok(())
    }

    /// Per block, the values and timers of the batch's keys and the timers that fire; None
    /// without keyed state.
    pub fn outgoing(
        &mut self,
        partition: u32,
        batch: &BatchKeys,
    ) -> Result<Option<Outgoing>, String> {
        if self.blocks.is_empty() {
            return Ok(None);
        }
        let (mut state, mut timers, mut fired) = (Map::new(), Map::new(), Map::new());
        for (index, (block, _, store)) in self.blocks.iter_mut().enumerate() {
            let wanted: Vec<String> = batch.keys[index].iter().cloned().collect();
            state.insert(
                block.clone(),
                Value::Object(store.slice(partition, &wanted)?),
            );
            timers.insert(
                block.clone(),
                Value::Object(store.timers(partition, &wanted)?),
            );
            fired.insert(
                block.clone(),
                Value::Object(
                    batch.fired[index]
                        .iter()
                        .map(|(key, at)| (key.clone(), Value::from(*at)))
                        .collect(),
                ),
            );
        }
        Ok(Some(Outgoing {
            state: Value::Object(state),
            timers: Value::Object(timers),
            fired: Value::Object(fired),
            watermark: batch.watermark,
        }))
    }

    /// The changes a batch made, per block, as of the batch's last position. Timers that
    /// fired are removed unless the block set them again.
    pub fn apply(
        &mut self,
        partition: u32,
        batch: &BatchKeys,
        values: &BTreeMap<String, Changes>,
        timers: &BTreeMap<String, TimerChanges>,
    ) -> Result<(), String> {
        for (index, (block, _, store)) in self.blocks.iter_mut().enumerate() {
            let mut update = Update {
                values: values.get(block.as_str()).cloned().unwrap_or_default(),
                timers: batch.fired[index]
                    .keys()
                    .map(|k| (k.clone(), None))
                    .collect(),
            };
            if let Some(changes) = timers.get(block.as_str()) {
                update.timers.extend(changes.clone());
            }
            store.apply(partition, batch.last, update)?;
        }
        Ok(())
    }

    pub fn save(&mut self, commits: &[Commit]) -> Result<(), String> {
        for (_, _, store) in &mut self.blocks {
            store.save(commits)?;
        }
        Ok(())
    }

    pub fn transaction_committed(&mut self, commits: &[Commit]) {
        for (_, _, store) in &mut self.blocks {
            store.transaction_committed(commits);
        }
    }

    pub fn revoked(&mut self, partition: u32) {
        for (_, _, store) in &mut self.blocks {
            store.revoked(partition);
        }
        if let Some((_, clock)) = &mut self.time {
            clock.forget(PartitionId(partition));
        }
    }
}

#[cfg(test)]
mod tests {
    use mage_stream_ports::{AssignmentEpoch, PartitionId};
    use serde_json::json;

    use super::*;

    fn commit(position: i64) -> Commit {
        Commit {
            partition: PartitionId(0),
            epoch: AssignmentEpoch(1),
            position: Position::Offset(position),
        }
    }

    fn values(pairs: &[(&str, Option<Value>)]) -> Update {
        Update {
            values: pairs
                .iter()
                .map(|(k, v)| (k.to_string(), v.clone()))
                .collect(),
            timers: TimerChanges::new(),
        }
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

    #[test]
    fn a_save_writes_only_what_changed_and_a_restart_reads_it() {
        let dir = tempfile::tempdir().unwrap();
        let mut state = KeyedState::new(dir.path().to_path_buf());
        let many: Changes = (0..1000)
            .map(|i| (format!("k{i}"), Some(json!(i))))
            .collect();
        state
            .apply(
                0,
                Some(1),
                Update {
                    values: many,
                    timers: TimerChanges::new(),
                },
            )
            .unwrap();
        state.save(&[commit(1)]).unwrap();
        let whole = std::fs::read(dir.path().join("partition-0.json"));
        state
            .apply(
                0,
                Some(2),
                values(&[("k1", Some(json!("one"))), ("k2", None)]),
            )
            .unwrap();
        state
            .apply(
                0,
                Some(3),
                Update {
                    values: Changes::new(),
                    timers: [("k3".to_string(), Some(99))].into_iter().collect(),
                },
            )
            .unwrap();
        state.save(&[commit(2)]).unwrap();
        state.save(&[commit(3)]).unwrap();
        // The first save wrote the whole state; the next two only their small changes.
        assert_eq!(
            std::fs::read(dir.path().join("partition-0.json")).ok(),
            whole.ok()
        );
        let logged = change_files(dir.path());
        assert_eq!(logged.len(), 2, "{logged:?}");
        for name in &logged {
            let bytes = std::fs::read(dir.path().join("partition-0.changes").join(name));
            assert!(bytes.unwrap().len() < 100);
        }

        let mut restarted = KeyedState::new(dir.path().to_path_buf());
        assert_eq!(restarted.applied(0).unwrap(), Some(3));
        let keys: Vec<String> = ["k0", "k1", "k2", "k999"].map(String::from).to_vec();
        assert_eq!(
            Value::Object(restarted.slice(0, &keys).unwrap()),
            json!({"k0": 0, "k1": "one", "k999": 999})
        );
        assert_eq!(
            Value::Object(restarted.timers(0, &["k3".to_string()]).unwrap()),
            json!({"k3": 99})
        );
    }

    #[test]
    fn the_change_log_is_folded_into_the_whole_state() {
        let dir = tempfile::tempdir().unwrap();
        let mut state = KeyedState::new(dir.path().to_path_buf());
        for at in 1..=(i64::try_from(MAX_CHANGE_FILES).unwrap_or(i64::MAX) + 5) {
            state
                .apply(0, Some(at), values(&[("n", Some(json!(at)))]))
                .unwrap();
            state.save(&[commit(at)]).unwrap();
        }
        // Folded at the limit: the log starts again.
        let logged = change_files(dir.path());
        assert!(logged.len() < 10, "{} change files", logged.len());
        let saved: Value =
            serde_json::from_slice(&std::fs::read(dir.path().join("partition-0.json")).unwrap())
                .unwrap();
        assert!(saved["through"].as_u64().unwrap() >= MAX_CHANGE_FILES as u64);

        let mut restarted = KeyedState::new(dir.path().to_path_buf());
        let last = i64::try_from(MAX_CHANGE_FILES).unwrap_or(i64::MAX) + 5;
        assert_eq!(restarted.applied(0).unwrap(), Some(last));
        assert_eq!(
            Value::Object(restarted.slice(0, &["n".to_string()]).unwrap()),
            json!({ "n": last })
        );
        // Going on from the restart: the numbers continue past the ones on disk.
        restarted
            .apply(0, Some(last + 1), values(&[("n", Some(json!("after")))]))
            .unwrap();
        restarted.save(&[commit(last + 1)]).unwrap();
        let mut again = KeyedState::new(dir.path().to_path_buf());
        assert_eq!(
            Value::Object(again.slice(0, &["n".to_string()]).unwrap()),
            json!({"n": "after"})
        );
    }

    #[test]
    fn a_change_file_the_whole_state_holds_already_is_skipped() {
        // A fold that wrote the whole state and stopped before removing the change files.
        let dir = tempfile::tempdir().unwrap();
        std::fs::write(
            dir.path().join("partition-0.json"),
            br#"{"applied": 7, "through": 2, "values": {"a": "new"}}"#,
        )
        .unwrap();
        let log = dir.path().join("partition-0.changes");
        std::fs::create_dir_all(&log).unwrap();
        std::fs::write(
            log.join(KeyedState::change_file(1)),
            br#"{"applied": 3, "values": {"a": "old", "b": 1}}"#,
        )
        .unwrap();
        std::fs::write(
            log.join(KeyedState::change_file(2)),
            br#"{"applied": 7, "values": {"b": null}}"#,
        )
        .unwrap();
        std::fs::write(
            log.join(KeyedState::change_file(3)),
            br#"{"applied": 9, "values": {"c": 3}}"#,
        )
        .unwrap();
        let mut state = KeyedState::new(dir.path().to_path_buf());
        assert_eq!(state.applied(0).unwrap(), Some(9));
        let keys: Vec<String> = ["a", "b", "c"].map(String::from).to_vec();
        assert_eq!(
            Value::Object(state.slice(0, &keys).unwrap()),
            json!({"a": "new", "c": 3})
        );
        // The next save numbers after the files there.
        state
            .apply(0, Some(10), values(&[("d", Some(json!(4)))]))
            .unwrap();
        state.save(&[commit(10)]).unwrap();
        assert!(log.join(KeyedState::change_file(4)).exists());
    }

    #[test]
    fn exactly_once_saves_write_change_files_and_commits_fold_them() {
        let dir = tempfile::tempdir().unwrap();
        let mut state = KeyedState::new(dir.path().to_path_buf()).exactly_once(true);
        state
            .apply(0, Some(0), values(&[("a", Some(json!(1)))]))
            .unwrap();
        state.save(&[commit(0)]).unwrap();
        assert!(
            !dir.path().join("partition-0.json").exists(),
            "not committed yet"
        );
        state.transaction_committed(&[commit(0)]);
        let whole = std::fs::read(dir.path().join("partition-0.json")).unwrap();
        assert!(change_files(dir.path()).is_empty());
        for at in 1..4 {
            state
                .apply(0, Some(at), values(&[("a", Some(json!(at + 1)))]))
                .unwrap();
            state.save(&[commit(at)]).unwrap();
            state.transaction_committed(&[commit(at)]);
        }
        assert_eq!(
            std::fs::read(dir.path().join("partition-0.json")).unwrap(),
            whole
        );
        assert_eq!(change_files(dir.path()).len(), 3);
        let mut restarted = KeyedState::new(dir.path().to_path_buf()).exactly_once(true);
        assert!(!restarted.reconcile(0, 4).unwrap());
        assert_eq!(
            Value::Object(restarted.slice(0, &["a".to_string()]).unwrap()),
            json!({"a": 4})
        );
    }

    #[test]
    fn exactly_once_counts_each_message_once_through_folds_with_commits_behind() {
        // Each transaction commits after the next save (I-766), across more saves than a log
        // holds before it is folded; the restart reads again from the save not committed.
        let dir = tempfile::tempdir().unwrap();
        let mut state = KeyedState::new(dir.path().to_path_buf()).exactly_once(true);
        let last = i64::try_from(MAX_CHANGE_FILES).unwrap_or(i64::MAX) + 40;
        for at in 0..=last {
            state
                .apply(0, Some(at), values(&[("n", Some(json!(at + 1)))]))
                .unwrap();
            state.save(&[commit(at)]).unwrap();
            if at > 0 {
                state.transaction_committed(&[commit(at - 1)]);
            }
        }
        assert!(change_files(dir.path()).len() < MAX_CHANGE_FILES);
        let mut restarted = KeyedState::new(dir.path().to_path_buf()).exactly_once(true);
        assert!(
            restarted.reconcile(0, last).unwrap(),
            "the last save is dropped"
        );
        assert_eq!(restarted.applied(0).unwrap(), Some(last - 1));
        assert_eq!(
            Value::Object(restarted.slice(0, &["n".to_string()]).unwrap()),
            json!({ "n": last })
        );
        assert_eq!(change_files(dir.path()).len(), {
            let saved: Value = serde_json::from_slice(
                &std::fs::read(dir.path().join("partition-0.json")).unwrap(),
            )
            .unwrap();
            let through = saved["through"].as_u64().unwrap().cast_signed();
            // The files after the whole one, without the dropped save.
            usize::try_from(last - through).unwrap_or(0)
        });
    }

    #[test]
    fn an_exactly_once_file_of_the_old_form_is_reconciled_as_written() {
        let dir = tempfile::tempdir().unwrap();
        std::fs::write(
            dir.path().join("partition-0.json"),
            br#"{"applied": 1, "values": {"a": 2},
                "committed": {"applied": 0, "values": {"a": 1}}}"#,
        )
        .unwrap();
        let mut restarted = KeyedState::new(dir.path().to_path_buf()).exactly_once(true);
        assert!(restarted.reconcile(0, 1).unwrap());
        assert_eq!(
            Value::Object(restarted.slice(0, &["a".to_string()]).unwrap()),
            json!({"a": 1})
        );
        let saved: Value =
            serde_json::from_slice(&std::fs::read(dir.path().join("partition-0.json")).unwrap())
                .unwrap();
        assert!(saved.get("committed").is_none(), "{saved}");
        assert_eq!(saved["values"], json!({"a": 1}));
    }

    #[test]
    fn the_saved_state_is_the_committed_one() {
        let dir = tempfile::tempdir().unwrap();
        let mut state = KeyedState::new(dir.path().to_path_buf());
        state
            .apply(
                0,
                Some(4),
                values(&[("a", Some(json!(1))), ("b", Some(json!(2)))]),
            )
            .unwrap();
        state
            .apply(0, Some(9), values(&[("a", Some(json!(5))), ("b", None)]))
            .unwrap();
        assert_eq!(
            state.slice(0, &["a".into(), "b".into()]).unwrap(),
            json!({"a": 5}).as_object().unwrap().clone()
        );
        state.save(&[commit(4)]).unwrap();

        let mut restarted = KeyedState::new(dir.path().to_path_buf());
        assert_eq!(restarted.applied(0).unwrap(), Some(4));
        assert_eq!(
            restarted.slice(0, &["a".into(), "b".into()]).unwrap(),
            json!({"a": 1, "b": 2}).as_object().unwrap().clone()
        );
        // The rest of the first instance's changes save with the next commit.
        state.save(&[commit(9)]).unwrap();
        let mut again = KeyedState::new(dir.path().to_path_buf());
        assert_eq!(again.applied(0).unwrap(), Some(9));
        assert_eq!(again.slice(0, &["b".into()]).unwrap(), Map::new());
    }

    #[cfg(unix)]
    #[test]
    fn a_save_that_failed_is_written_by_the_next_one() {
        use std::os::unix::fs::PermissionsExt;

        let dir = tempfile::tempdir().unwrap();
        let mut state = KeyedState::new(dir.path().to_path_buf());
        state
            .apply(0, Some(1), values(&[("a", Some(json!(1)))]))
            .unwrap();
        state.save(&[commit(1)]).unwrap();
        state
            .apply(0, Some(2), values(&[("a", Some(json!(2)))]))
            .unwrap();
        // The disk refuses the write (full): the save fails and the commit waits.
        let log = dir.path().join("partition-0.changes");
        let folders: Vec<&std::path::Path> = [dir.path(), log.as_path()]
            .into_iter()
            .filter(|folder| folder.exists())
            .collect();
        for folder in &folders {
            std::fs::set_permissions(folder, std::fs::Permissions::from_mode(0o555)).unwrap();
        }
        let refused = state.save(&[commit(2)]);
        for folder in &folders {
            std::fs::set_permissions(folder, std::fs::Permissions::from_mode(0o755)).unwrap();
        }
        assert!(refused.is_err());
        // Tried again with nothing new: the change is written all the same.
        state.save(&[commit(2)]).unwrap();
        let mut restarted = KeyedState::new(dir.path().to_path_buf());
        assert_eq!(
            restarted.slice(0, &["a".into()]).unwrap(),
            json!({"a": 2}).as_object().unwrap().clone()
        );
    }

    #[test]
    fn timers_fire_once_when_due_and_are_saved_with_the_committed_state() {
        let dir = tempfile::tempdir().unwrap();
        let mut state = KeyedState::new(dir.path().to_path_buf());
        let timers = |pairs: &[(&str, Option<i64>)]| Update {
            values: Changes::new(),
            timers: pairs.iter().map(|(k, v)| (k.to_string(), *v)).collect(),
        };
        state
            .apply(0, Some(1), timers(&[("a", Some(100)), ("b", Some(200))]))
            .unwrap();
        assert_eq!(
            state.due(0, 150).unwrap(),
            BTreeMap::from_iter([("a".to_string(), 100)])
        );
        assert_eq!(
            state.timers(0, &["b".into(), "c".into()]).unwrap(),
            json!({"b": 200}).as_object().unwrap().clone()
        );
        // "a" fired and was removed; "b" moved later.
        state
            .apply(0, Some(2), timers(&[("a", None), ("b", Some(300))]))
            .unwrap();
        assert!(state.due(0, 250).unwrap().is_empty());
        state.save(&[commit(1)]).unwrap();
        let mut restarted = KeyedState::new(dir.path().to_path_buf());
        // Saved through position 1: both timers as they were then.
        assert_eq!(restarted.due(0, 1_000).unwrap().len(), 2);
        state.save(&[commit(2)]).unwrap();
        let mut again = KeyedState::new(dir.path().to_path_buf());
        assert_eq!(
            again.due(0, 1_000).unwrap(),
            BTreeMap::from_iter([("b".to_string(), 300)])
        );
    }

    fn value_of(state: &mut KeyedState, key: &str) -> Option<Value> {
        state
            .slice(0, &[key.to_string()])
            .unwrap()
            .get(key)
            .cloned()
    }

    #[test]
    fn exactly_once_falls_back_to_the_last_committed_state_after_a_crash() {
        let dir = tempfile::tempdir().unwrap();
        let mut state = KeyedState::new(dir.path().to_path_buf()).exactly_once(true);
        state.reconcile(0, 0).unwrap();
        state
            .apply(0, Some(10), values(&[("a", Some(json!(1)))]))
            .unwrap();
        state.save(&[commit(10)]).unwrap();
        state.transaction_committed(&[commit(10)]);
        // A timer batch saves between commits; then the next commit's save, and a crash
        // before its transaction commits.
        state
            .apply(0, Some(15), values(&[("a", Some(json!(2)))]))
            .unwrap();
        state.save(&[commit(15)]).unwrap();
        state
            .apply(0, Some(20), values(&[("a", Some(json!(3)))]))
            .unwrap();
        state.save(&[commit(20)]).unwrap();

        // The source reads from 11 again: the state of 15 and 20 never committed.
        let mut restarted = KeyedState::new(dir.path().to_path_buf()).exactly_once(true);
        assert!(restarted.reconcile(0, 11).unwrap());
        assert_eq!(value_of(&mut restarted, "a"), Some(json!(1)));
        assert_eq!(restarted.applied(0).unwrap(), Some(10));
        // Asked again (each batch asks), it does not fall back twice.
        restarted
            .apply(0, Some(12), values(&[("a", Some(json!(9)))]))
            .unwrap();
        assert!(!restarted.reconcile(0, 13).unwrap());
        assert_eq!(value_of(&mut restarted, "a"), Some(json!(9)));
    }

    #[test]
    fn exactly_once_restarts_from_the_save_of_the_last_committed_transaction() {
        // Transaction 20 commits only after the save for 30, whose transaction never
        // commits (I-766): the state of 20 stands, not that of 10 or 30.
        let dir = tempfile::tempdir().unwrap();
        let mut state = KeyedState::new(dir.path().to_path_buf()).exactly_once(true);
        state.reconcile(0, 0).unwrap();
        for (at, value) in [(10, 1), (20, 2), (30, 3)] {
            state
                .apply(0, Some(at), values(&[("a", Some(json!(value)))]))
                .unwrap();
            state.save(&[commit(at)]).unwrap();
            if at == 10 {
                state.transaction_committed(&[commit(10)]);
            }
        }
        state.transaction_committed(&[commit(20)]);

        let mut restarted = KeyedState::new(dir.path().to_path_buf()).exactly_once(true);
        assert!(restarted.reconcile(0, 21).unwrap());
        assert_eq!(value_of(&mut restarted, "a"), Some(json!(2)));
        assert_eq!(restarted.applied(0).unwrap(), Some(20));
    }

    #[test]
    fn exactly_once_keeps_the_state_of_a_committed_transaction() {
        let dir = tempfile::tempdir().unwrap();
        let mut state = KeyedState::new(dir.path().to_path_buf()).exactly_once(true);
        state.reconcile(0, 0).unwrap();
        state
            .apply(0, Some(10), values(&[("a", Some(json!(1)))]))
            .unwrap();
        state.save(&[commit(10)]).unwrap();
        state.transaction_committed(&[commit(10)]);
        state
            .apply(0, Some(20), values(&[("a", Some(json!(2)))]))
            .unwrap();
        state.save(&[commit(20)]).unwrap();
        state.transaction_committed(&[commit(20)]);

        // Committed through 20: the source reads from 21.
        let mut restarted = KeyedState::new(dir.path().to_path_buf()).exactly_once(true);
        assert!(!restarted.reconcile(0, 21).unwrap());
        assert_eq!(value_of(&mut restarted, "a"), Some(json!(2)));
    }

    #[test]
    fn at_least_once_holds_what_it_saved_and_skips_it() {
        let dir = tempfile::tempdir().unwrap();
        let mut state = KeyedState::new(dir.path().to_path_buf());
        state
            .apply(0, Some(20), values(&[("a", Some(json!(3)))]))
            .unwrap();
        state.save(&[commit(20)]).unwrap();
        let mut restarted = KeyedState::new(dir.path().to_path_buf());
        assert!(!restarted.reconcile(0, 11).unwrap());
        assert_eq!(restarted.applied(0).unwrap(), Some(20));
        assert_eq!(value_of(&mut restarted, "a"), Some(json!(3)));
    }

    #[test]
    fn the_view_reads_current_values_and_timers_by_key() {
        let dir = tempfile::tempdir().unwrap();
        let mut state = KeyedState::new(dir.path().to_path_buf());
        let view = state.view();
        assert_eq!(lookup(&view, "a"), None);
        state
            .apply(3, Some(1), values(&[("a", Some(json!({"n": 1})))]))
            .unwrap();
        state
            .apply(
                3,
                Some(2),
                Update {
                    values: Changes::new(),
                    timers: TimerChanges::from_iter([("b".to_string(), Some(50))]),
                },
            )
            .unwrap();
        // Not committed yet, and read anyway.
        assert_eq!(
            lookup(&view, "a"),
            Some(Found {
                partition: 3,
                value: Some(json!({"n": 1})),
                timer: None
            })
        );
        assert_eq!(lookup(&view, "b").unwrap().timer, Some(50));
        assert_eq!(counts(&view), [(3, 1, 1)]);
        state.revoked(3);
        assert_eq!(lookup(&view, "a"), None);
    }

    fn message(position: i64, value: &str, decode_error: Option<&str>) -> Envelope {
        Envelope {
            key: None,
            value: value.as_bytes().to_vec(),
            headers: decode_error
                .map(|reason| mage_stream_ports::Header {
                    key: mage_stream_ports::DECODE_ERROR_HEADER.into(),
                    value: reason.as_bytes().to_vec(),
                })
                .into_iter()
                .collect(),
            partition: 0,
            position: Some(position),
            timestamp: None,
        }
    }

    fn keyed_states(dir: &std::path::Path, keyed: bool) -> BlockStates {
        let configuration = if keyed {
            json!({"state_key": "id"})
        } else {
            json!({})
        };
        let block: mage_service_core::manifest::Block = serde_json::from_value(json!({
            "uuid": "count", "type": "transformer", "language": "python",
            "file": "count.py", "sha256": "0", "configuration": configuration,
        }))
        .unwrap();
        BlockStates::new(&[block], &dir.to_path_buf().into(), true, None)
    }

    #[test]
    fn admit_skips_ticks_and_sets_undecoded_messages_apart() {
        let dir = tempfile::tempdir().unwrap();
        let mut states = keyed_states(dir.path(), false);
        let batch = [
            message(1, r#"{"id": "a"}"#, None),
            mage_stream_ports::timer_tick(0),
            message(2, "?", Some("not Avro")),
            message(3, r#"{"id": "b"}"#, None),
        ];
        let admitted = states.admit(&batch).unwrap().expect("messages run");
        assert_eq!(admitted.rows, vec![0, 3]);
        assert_eq!(admitted.undecoded.len(), 1);
        assert_eq!(admitted.undecoded[0].row, 2);
        assert_eq!(
            admitted.undecoded[0].error,
            "the message could not be read: not Avro"
        );
        assert!(admitted.outgoing.is_none());
        // A timer batch without keyed state has nothing due.
        assert!(
            states
                .admit(&[mage_stream_ports::timer_tick(0)])
                .unwrap()
                .is_none()
        );
    }

    #[test]
    fn admit_skips_what_the_state_holds_and_sends_the_keys_state() {
        let dir = tempfile::tempdir().unwrap();
        let mut states = keyed_states(dir.path(), true);
        let first = [message(4, r#"{"id": "a"}"#, None)];
        let admitted = states.admit(&first).unwrap().expect("runs");
        let changes = BTreeMap::from([(
            "count".to_string(),
            Changes::from([("a".to_string(), Some(json!(1)))]),
        )]);
        states
            .apply(0, &admitted.keys, &changes, &BTreeMap::new())
            .unwrap();
        // Read again after a restart: the held message is done, nothing runs.
        assert!(states.admit(&first).unwrap().is_none());
        let next = [
            message(4, r#"{"id": "a"}"#, None),
            message(5, r#"{"id": "a"}"#, None),
        ];
        let admitted = states.admit(&next).unwrap().expect("runs");
        assert_eq!(admitted.rows, vec![1]);
        let outgoing = admitted.outgoing.expect("keyed state");
        assert_eq!(outgoing.state, json!({"count": {"a": 1}}));
    }
}

/// The cost of a commit by the number of keys (`cargo test --release -- --ignored
/// save_cost --nocapture`). Measured 2026-12-06 on a laptop SSD, a 100-key batch: whole
/// state at every save, 6 / 15 / 105 ms at 10k / 100k / 1M keys; with the change log, 5 ms
/// at each (the file's flush).
#[cfg(test)]
mod save_cost {
    use super::*;
    use mage_stream_ports::{AssignmentEpoch, PartitionId};
    use serde_json::json;

    #[test]
    #[ignore = "a measurement: run with --release -- --ignored --nocapture"]
    fn a_commit_costs_the_same_with_more_keys() {
        for (keys, exactly_once) in [
            (10_000usize, false),
            (100_000, false),
            (1_000_000, false),
            (100_000, true),
            (1_000_000, true),
        ] {
            let dir = tempfile::tempdir().unwrap();
            let mut state = KeyedState::new(dir.path().to_path_buf()).exactly_once(exactly_once);
            let all: Changes = (0..keys)
                .map(|i| {
                    (
                        format!("user-{i:08}"),
                        Some(json!({"count": i, "sum": i * 2})),
                    )
                })
                .collect();
            state
                .apply(
                    0,
                    Some(1),
                    Update {
                        values: all,
                        timers: TimerChanges::new(),
                    },
                )
                .unwrap();
            let c = |p| Commit {
                partition: PartitionId(0),
                epoch: AssignmentEpoch(1),
                position: Position::Offset(p),
            };
            state.save(&[c(1)]).unwrap();
            state.transaction_committed(&[c(1)]);
            let mut times = Vec::new();
            for b in 2..7i64 {
                let few: Changes = (0..100)
                    .map(|i| (format!("user-{i:08}"), Some(json!({"count": b, "sum": b}))))
                    .collect();
                state
                    .apply(
                        0,
                        Some(b),
                        Update {
                            values: few,
                            timers: TimerChanges::new(),
                        },
                    )
                    .unwrap();
                let t = std::time::Instant::now();
                state.save(&[c(b)]).unwrap();
                times.push(t.elapsed().as_secs_f64() * 1000.0);
                state.transaction_committed(&[c(b)]);
            }
            let size =
                std::fs::metadata(dir.path().join("partition-0.json")).map_or(0, |m| m.len());
            let t = std::time::Instant::now();
            let mut again = KeyedState::new(dir.path().to_path_buf());
            again.applied(0).unwrap();
            println!(
                "keys {keys}, exactly-once {exactly_once}: file {} MB, save of a 100-key batch {:?} ms, load {:.0} ms",
                size / 1_000_000,
                times.iter().map(|t| t.round()).collect::<Vec<_>>(),
                t.elapsed().as_secs_f64() * 1000.0
            );
        }
    }
}
