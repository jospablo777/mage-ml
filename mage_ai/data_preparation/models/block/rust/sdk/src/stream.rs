//! Stream blocks: a stream's Rust transformers run in one resident program, on each batch
//! of messages the service engine sends, with no Python and no JSON written again.
//!
//! A stream transformer takes the batch's messages and returns messages:
//!
//! ```ignore
//! use mage::prelude::*;
//!
//! fn transform(messages: Vec<Value>, vars: Vars) -> Result<Vec<Value>> {
//!     let rate: f64 = vars.get_or("rate", 1.0)?;
//!     Ok(messages
//!         .into_iter()
//!         .map(|mut m| {
//!             m["total"] = json!(m["price"].as_f64().unwrap_or(0.0) * rate);
//!             m
//!         })
//!         .collect())
//! }
//! ```
//!
//! Messages come as `Vec<Value>` (JSON; text that is not JSON becomes a string, as Mage's
//! Python stream blocks get it), `DataFrame` or `LazyFrame` (one row per JSON object),
//! `Vec<String>` (each message's text) or `Vec<Vec<u8>>` (its bytes), followed by `Vars` or
//! `BlockContext` if the block needs them. The block returns `Vec<Value>`, one `Value` (an
//! array is its messages, null is none), a `DataFrame` or `LazyFrame` (one JSON object per
//! row), `Vec<String>` or `Vec<Vec<u8>>` (each written as it is), `()`, or an `Option` or
//! `Result` of these. Code at the top of the file, such as a model in a `LazyLock`, loads
//! once: the program stays up for the stream.
//!
//! A block with `state_key` in its configuration keeps a JSON value per key between batches
//! and takes [`State`] after its messages:
//!
//! ```ignore
//! fn velocity(messages: Vec<Value>, state: State) -> Result<Vec<Value>> {
//!     messages
//!         .into_iter()
//!         .map(|mut m| {
//!             let key = state.key_of(&m);
//!             let count = state.get::<u64>(&key)?.unwrap_or(0) + 1;
//!             state.set(&key, count)?;
//!             m["payments_today"] = json!(count);
//!             Ok(m)
//!         })
//!         .collect()
//! }
//! ```
//!
//! [`Timers`] set a time per key; when the stream's watermark (or, without event time, the
//! time batches arrive) reaches it, the block runs once with the key in `fired()` and no
//! messages, before the batch that moved the time:
//!
//! ```ignore
//! fn watch(messages: Vec<Value>, state: State, timers: Timers) -> Result<Vec<Value>> {
//!     let mut out = Vec::new();
//!     for (key, _) in timers.fired() {
//!         out.push(json!({"device": key, "silent_since": state.value(&key)}));
//!     }
//!     for m in messages {
//!         let key = state.key_of(&m);
//!         let at = m["at"].as_i64().context("no time")?;
//!         state.set(&key, at)?;
//!         timers.set(&key, at + 60_000)?;
//!         out.push(m);
//!     }
//!     Ok(out)
//! }
//! ```
//!
//! [`Broadcast`] holds the stream's broadcast values, set through the service API while the
//! stream runs (thresholds, rules, the model version to score with); a block reads the
//! values its batch started with:
//!
//! ```ignore
//! fn flag(messages: Vec<Value>, broadcast: Broadcast) -> Result<Vec<Value>> {
//!     let threshold: f64 = broadcast.get_or("threshold", 0.9)?;
//!     Ok(messages
//!         .into_iter()
//!         .filter(|m| m["score"].as_f64().unwrap_or(0.0) > threshold)
//!         .collect())
//! }
//! ```
//!
//! The program connects to the Unix socket `stream.json` names and says it is ready. For each
//! batch the engine sends a header frame and one frame per message; the program answers
//! with a header frame, then the messages of each block the engine asked for, in order. A
//! frame is a little-endian u32 length and its bytes.

use std::cell::{Cell, RefCell};
use std::collections::BTreeMap;
use std::io::{BufReader, BufWriter, Read, Write};
use std::panic::{self, AssertUnwindSafe};
use std::path::PathBuf;
use std::rc::Rc;
use std::time::Instant;

use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};
use serde_json::Map;

use crate::context::{BlockContext, Vars};
use crate::prelude::*;
use crate::protocol::{STREAM_PROTOCOL, StreamJob};
use crate::runtime::{
    BLOCK_MARKER, describe, exit_with_parent, install_panic_hook, set_current_block,
    take_panic_message,
};

/// A batch's messages as they travel: each message's bytes.
pub type Raw = Vec<Vec<u8>>;

/// What a stream block takes as its messages.
pub trait FromMessages: Sized {
    fn from_messages(messages: &[Vec<u8>]) -> anyhow::Result<Self>;
}

impl FromMessages for Vec<Value> {
    fn from_messages(messages: &[Vec<u8>]) -> anyhow::Result<Self> {
        messages
            .iter()
            .enumerate()
            .map(|(index, bytes)| match serde_json::from_slice(bytes) {
                Ok(value) => Ok(value),
                Err(_) => match std::str::from_utf8(bytes) {
                    Ok(text) => Ok(Value::String(text.to_string())),
                    Err(_) => Err(anyhow!(
                        "Message {index} is neither JSON nor UTF-8 text; a block that takes \
                         Vec<Vec<u8>> gets binary messages"
                    )),
                },
            })
            .collect()
    }
}

impl FromMessages for Vec<String> {
    fn from_messages(messages: &[Vec<u8>]) -> anyhow::Result<Self> {
        messages
            .iter()
            .enumerate()
            .map(|(index, bytes)| {
                String::from_utf8(bytes.clone()).map_err(|_| {
                    anyhow!(
                        "Message {index} is not UTF-8 text; a block that takes Vec<Vec<u8>> \
                         gets binary messages"
                    )
                })
            })
            .collect()
    }
}

impl FromMessages for Vec<Vec<u8>> {
    fn from_messages(messages: &[Vec<u8>]) -> anyhow::Result<Self> {
        Ok(messages.to_vec())
    }
}

impl FromMessages for DataFrame {
    fn from_messages(messages: &[Vec<u8>]) -> anyhow::Result<Self> {
        if messages.is_empty() {
            return Ok(DataFrame::empty());
        }
        let mut lines = Vec::with_capacity(messages.iter().map(|m| m.len() + 1).sum());
        for (index, bytes) in messages.iter().enumerate() {
            if bytes.iter().find(|b| !b.is_ascii_whitespace()) != Some(&b'{') {
                bail!(
                    "Message {index} is not a JSON object; a block that takes a DataFrame gets \
                     one row per object (take Vec<Value> for other messages)"
                );
            }
            lines.extend_from_slice(bytes);
            lines.push(b'\n');
        }
        JsonReader::new(std::io::Cursor::new(lines))
            .with_json_format(JsonFormat::JsonLines)
            .infer_schema_len(None)
            .finish()
            .context("Reading the messages as a table")
    }
}

impl FromMessages for LazyFrame {
    fn from_messages(messages: &[Vec<u8>]) -> anyhow::Result<Self> {
        Ok(DataFrame::from_messages(messages)?.lazy())
    }
}

/// A stream block's keyed state: a JSON value per key, kept between batches. A block has it
/// when its configuration names `state_key`, the field of the source's messages that keys
/// it. It holds the values of the keys of the batch's messages; the engine saves what
/// changed with the positions the state reflects. A message that fails on its own leaves
/// the state as it was. A clone is the same state.
#[derive(Debug, Clone, Default)]
pub struct State {
    values: Rc<RefCell<Map<String, Value>>>,
    key: Option<String>,
    block: String,
}

impl State {
    /// The key's value converted to `T`; None when the key has none.
    pub fn get<T: DeserializeOwned>(&self, key: &str) -> anyhow::Result<Option<T>> {
        match self.values.borrow().get(key) {
            None => Ok(None),
            Some(value) => serde_json::from_value(value.clone())
                .map(Some)
                .with_context(|| format!("The state of {key} is {value}, of another type")),
        }
    }

    /// The key's value as JSON.
    pub fn value(&self, key: &str) -> Option<Value> {
        self.values.borrow().get(key).cloned()
    }

    /// Sets the key's value, which must be JSON.
    pub fn set(&self, key: impl Into<String>, value: impl Serialize) -> anyhow::Result<()> {
        let Some(_) = &self.key else {
            bail!(
                "Block {} has no state_key in its configuration: name the field of the \
                 messages that keys its state",
                self.block
            );
        };
        let value = serde_json::to_value(value).context("The state's value is not JSON")?;
        self.values.borrow_mut().insert(key.into(), value);
        Ok(())
    }

    /// Removes the key's value, returning it.
    pub fn remove(&self, key: &str) -> Option<Value> {
        self.values.borrow_mut().remove(key)
    }

    /// The keys with a value in this batch.
    pub fn keys(&self) -> Vec<String> {
        self.values.borrow().keys().cloned().collect()
    }

    /// A message's key, as the engine reads it: the `state_key` field (a dotted path reaches
    /// into objects), a string as it is and other JSON as its text; "null" when missing.
    pub fn key_of(&self, message: &Value) -> String {
        let Some(field) = &self.key else {
            return String::new();
        };
        match field
            .split('.')
            .try_fold(message, |value, part| value.get(part))
        {
            None => "null".into(),
            Some(Value::String(text)) => text.clone(),
            Some(other) => other.to_string(),
        }
    }

    fn snapshot(&self) -> Map<String, Value> {
        self.values.borrow().clone()
    }

    fn restore(&self, values: Map<String, Value>) {
        *self.values.borrow_mut() = values;
    }
}

/// A stream block's timers: a time per key, in milliseconds, of the keys of its keyed
/// state (see [`State`]). Event time when the stream has `time`, else the time batches
/// arrive. A timer fires once, when a batch of its partition moves the watermark to it or
/// past it: the block runs with the key in [`Timers::fired`] and no messages, and the timer
/// is removed unless the block sets it again. A clone is the same timers.
#[derive(Debug, Clone, Default)]
pub struct Timers {
    times: Rc<RefCell<BTreeMap<String, i64>>>,
    fired: Rc<RefCell<BTreeMap<String, i64>>>,
    watermark: Rc<Cell<Option<i64>>>,
    key: Option<String>,
    block: String,
}

impl Timers {
    /// When the key's timer fires; None without a timer.
    pub fn get(&self, key: &str) -> Option<i64> {
        self.times.borrow().get(key).copied()
    }

    /// Sets the key's timer to `at`, in milliseconds; it replaces the key's timer.
    pub fn set(&self, key: impl Into<String>, at: i64) -> anyhow::Result<()> {
        let Some(_) = &self.key else {
            bail!(
                "Block {} has no state_key in its configuration: name the field of the \
                 messages that keys its state and timers",
                self.block
            );
        };
        self.times.borrow_mut().insert(key.into(), at);
        Ok(())
    }

    /// Removes the key's timer, returning its time.
    pub fn remove(&self, key: &str) -> Option<i64> {
        self.times.borrow_mut().remove(key)
    }

    /// The keys whose timers fired, with their times; empty when the block runs on messages.
    pub fn fired(&self) -> Vec<(String, i64)> {
        self.fired
            .borrow()
            .iter()
            .map(|(key, at)| (key.clone(), *at))
            .collect()
    }

    /// The time timers follow: the partition's watermark, or the batch's arrival.
    pub fn watermark(&self) -> Option<i64> {
        self.watermark.get()
    }

    fn snapshot(&self) -> BTreeMap<String, i64> {
        self.times.borrow().clone()
    }

    fn restore(&self, times: BTreeMap<String, i64>) {
        *self.times.borrow_mut() = times;
    }
}

/// The stream's broadcast values, set through the service API while the stream runs
/// (`PUT /v1/streams/{pipeline}/broadcast/{name}`): every block of a batch reads the same
/// values, those the batch started with. A value set during a batch applies from the next.
#[derive(Debug, Clone, Default)]
pub struct Broadcast(Rc<BroadcastValues>);

#[derive(Debug, Default, Deserialize)]
struct BroadcastValues {
    #[serde(default)]
    values: Map<String, Value>,
    #[serde(default)]
    versions: BTreeMap<String, u64>,
}

impl Broadcast {
    /// The value converted to `T`; None when the stream has no value of that name.
    pub fn get<T: DeserializeOwned>(&self, name: &str) -> anyhow::Result<Option<T>> {
        match self.0.values.get(name) {
            None => Ok(None),
            Some(value) => serde_json::from_value(value.clone())
                .map(Some)
                .with_context(|| format!("Broadcast {name} is {value}, of another type")),
        }
    }

    /// The value converted to `T`, or `default` when the stream has none of that name.
    pub fn get_or<T: DeserializeOwned>(&self, name: &str, default: T) -> anyhow::Result<T> {
        Ok(self.get(name)?.unwrap_or(default))
    }

    /// The value as JSON.
    pub fn value(&self, name: &str) -> Option<&Value> {
        self.0.values.get(name)
    }

    /// The value's version: 1 for the first, one more for each change.
    pub fn version(&self, name: &str) -> Option<u64> {
        self.0.versions.get(name).copied()
    }

    /// The names of the values.
    pub fn names(&self) -> Vec<&str> {
        self.0.values.keys().map(String::as_str).collect()
    }
}

/// What a step's block holds between calls: its state and its timers, and the stream's
/// broadcast values (one for every step).
#[derive(Debug, Clone, Default)]
pub struct Held {
    state: State,
    timers: Timers,
    broadcast: Rc<RefCell<Broadcast>>,
}

/// What a stream block takes after its messages.
pub trait FromContext: Sized {
    fn from_context(context: &BlockContext, held: &Held) -> Self;
}

impl FromContext for Vars {
    fn from_context(context: &BlockContext, _held: &Held) -> Self {
        context.variables.clone()
    }
}

impl FromContext for BlockContext {
    fn from_context(context: &BlockContext, _held: &Held) -> Self {
        context.clone()
    }
}

impl FromContext for State {
    fn from_context(_context: &BlockContext, held: &Held) -> Self {
        held.state.clone()
    }
}

impl FromContext for Timers {
    fn from_context(_context: &BlockContext, held: &Held) -> Self {
        held.timers.clone()
    }
}

impl FromContext for Broadcast {
    fn from_context(_context: &BlockContext, held: &Held) -> Self {
        held.broadcast.borrow().clone()
    }
}

/// What a stream block returns.
pub trait IntoMessages {
    fn into_messages(self) -> anyhow::Result<Raw>;
}

impl IntoMessages for Vec<Value> {
    fn into_messages(self) -> anyhow::Result<Raw> {
        self.iter()
            .map(|value| serde_json::to_vec(value).map_err(Into::into))
            .collect()
    }
}

impl IntoMessages for Value {
    fn into_messages(self) -> anyhow::Result<Raw> {
        match self {
            Value::Null => Ok(Vec::new()),
            Value::Array(values) => values.into_messages(),
            value => Ok(vec![serde_json::to_vec(&value)?]),
        }
    }
}

impl IntoMessages for DataFrame {
    fn into_messages(mut self) -> anyhow::Result<Raw> {
        let mut buffer = Vec::new();
        JsonWriter::new(&mut buffer)
            .with_json_format(JsonFormat::JsonLines)
            .finish(&mut self)
            .context("Writing the table's rows as messages")?;
        Ok(buffer
            .split(|b| *b == b'\n')
            .filter(|line| !line.is_empty())
            .map(<[u8]>::to_vec)
            .collect())
    }
}

impl IntoMessages for LazyFrame {
    fn into_messages(self) -> anyhow::Result<Raw> {
        self.collect()
            .context("Computing the block's table")?
            .into_messages()
    }
}

impl IntoMessages for Vec<String> {
    fn into_messages(self) -> anyhow::Result<Raw> {
        Ok(self.into_iter().map(String::into_bytes).collect())
    }
}

impl IntoMessages for Vec<Vec<u8>> {
    fn into_messages(self) -> anyhow::Result<Raw> {
        Ok(self)
    }
}

impl IntoMessages for () {
    fn into_messages(self) -> anyhow::Result<Raw> {
        Ok(Vec::new())
    }
}

impl<T: IntoMessages> IntoMessages for Option<T> {
    fn into_messages(self) -> anyhow::Result<Raw> {
        self.map_or_else(|| Ok(Vec::new()), IntoMessages::into_messages)
    }
}

impl<T: IntoMessages, E: Into<anyhow::Error>> IntoMessages for Result<T, E> {
    fn into_messages(self) -> anyhow::Result<Raw> {
        self.map_err(Into::into)?.into_messages()
    }
}

/// A stream block function: its messages, then up to three of `Vars`, `BlockContext`,
/// `State`, `Timers` and `Broadcast`.
#[diagnostic::on_unimplemented(
    message = "this function cannot be a Mage stream block function",
    label = "check its parameters and return type",
    note = "it takes Vec<Value>, DataFrame, LazyFrame, Vec<String> or Vec<Vec<u8>>, then up to three of Vars, BlockContext, State, Timers and Broadcast",
    note = "it returns Vec<Value>, Value, DataFrame, LazyFrame, Vec<String>, Vec<Vec<u8>>, (), or an Option or Result of these"
)]
pub trait StreamFn<Args> {
    fn call(
        &mut self,
        messages: &[Vec<u8>],
        context: &BlockContext,
        held: &Held,
    ) -> anyhow::Result<Raw>;
}

impl<F, R, M> StreamFn<(M,)> for F
where
    F: FnMut(M) -> R,
    M: FromMessages,
    R: IntoMessages,
{
    fn call(
        &mut self,
        messages: &[Vec<u8>],
        _context: &BlockContext,
        _held: &Held,
    ) -> anyhow::Result<Raw> {
        (self)(M::from_messages(messages)?).into_messages()
    }
}

impl<F, R, M, C1> StreamFn<(M, C1)> for F
where
    F: FnMut(M, C1) -> R,
    M: FromMessages,
    C1: FromContext,
    R: IntoMessages,
{
    fn call(
        &mut self,
        messages: &[Vec<u8>],
        context: &BlockContext,
        held: &Held,
    ) -> anyhow::Result<Raw> {
        (self)(M::from_messages(messages)?, C1::from_context(context, held)).into_messages()
    }
}

impl<F, R, M, C1, C2> StreamFn<(M, C1, C2)> for F
where
    F: FnMut(M, C1, C2) -> R,
    M: FromMessages,
    C1: FromContext,
    C2: FromContext,
    R: IntoMessages,
{
    fn call(
        &mut self,
        messages: &[Vec<u8>],
        context: &BlockContext,
        held: &Held,
    ) -> anyhow::Result<Raw> {
        (self)(
            M::from_messages(messages)?,
            C1::from_context(context, held),
            C2::from_context(context, held),
        )
        .into_messages()
    }
}

impl<F, R, M, C1, C2, C3> StreamFn<(M, C1, C2, C3)> for F
where
    F: FnMut(M, C1, C2, C3) -> R,
    M: FromMessages,
    C1: FromContext,
    C2: FromContext,
    C3: FromContext,
    R: IntoMessages,
{
    fn call(
        &mut self,
        messages: &[Vec<u8>],
        context: &BlockContext,
        held: &Held,
    ) -> anyhow::Result<Raw> {
        (self)(
            M::from_messages(messages)?,
            C1::from_context(context, held),
            C2::from_context(context, held),
            C3::from_context(context, held),
        )
        .into_messages()
    }
}

type StreamCall = Box<dyn FnMut(&[Vec<u8>], &BlockContext, &Held) -> anyhow::Result<Raw>>;

/// A stream block's function, for [`serve_stream`]: what a block's generated library
/// returns from `mage_stream_block`.
pub struct StreamBlock {
    call: StreamCall,
}

/// Wraps a stream block function for [`serve_stream`].
pub fn stream_block<Args, F>(mut function: F) -> StreamBlock
where
    F: StreamFn<Args> + 'static,
{
    StreamBlock {
        call: Box::new(move |messages, context, held| function.call(messages, context, held)),
    }
}

/// The stream blocks a program holds: each block's name and the function that returns it.
pub type StreamEntries = Vec<(&'static str, fn() -> StreamBlock)>;

struct Step {
    block: StreamBlock,
    context: BlockContext,
    send: bool,
    held: Held,
}

#[derive(Serialize)]
struct Ready<'a> {
    r#type: &'static str,
    protocol: u32,
    sdk: &'static str,
    pid: u32,
    blocks: Vec<&'a str>,
}

#[derive(Deserialize)]
struct Request {
    id: u64,
    count: usize,
    /// Per block with keyed state: the values and timers of the batch's keys, the timers
    /// that fired, and the time timers follow.
    #[serde(default)]
    state: BTreeMap<String, Map<String, Value>>,
    #[serde(default)]
    timers: BTreeMap<String, BTreeMap<String, i64>>,
    #[serde(default)]
    fired: BTreeMap<String, BTreeMap<String, i64>>,
    #[serde(default)]
    watermark: Option<i64>,
    /// The stream's broadcast values, when they changed since the last batch.
    #[serde(default)]
    broadcast: Option<BroadcastValues>,
}

/// Per block, the keys whose state changed: the new value, or null for a removed key.
type StateUpdates = BTreeMap<String, BTreeMap<String, Option<Value>>>;
/// Per block, the keys whose timer changed: the new time, or null for a removed timer.
type TimerUpdates = BTreeMap<String, BTreeMap<String, Option<i64>>>;

#[derive(Serialize)]
struct Reply {
    id: u64,
    ok: bool,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    outputs: Vec<OutputCount>,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    blocks: Vec<Timing>,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    failures: Vec<Failure>,
    #[serde(skip_serializing_if = "Option::is_none")]
    error: Option<Failure>,
    #[serde(skip_serializing_if = "BTreeMap::is_empty")]
    state_updates: StateUpdates,
    #[serde(skip_serializing_if = "BTreeMap::is_empty")]
    timer_updates: TimerUpdates,
}

#[derive(Serialize)]
struct OutputCount {
    block_uuid: String,
    count: usize,
}

#[derive(Serialize)]
struct Timing {
    block_uuid: String,
    seconds: f64,
}

#[derive(Serialize, Clone)]
struct Failure {
    /// The message's row in the batch, for a message that failed on its own.
    #[serde(skip_serializing_if = "Option::is_none")]
    row: Option<usize>,
    block_uuid: String,
    message: String,
}

/// The entry point of a program that serves a stream's Rust blocks: `binary <directory>`,
/// with `stream.json` in the directory. It runs until the engine closes the connection.
pub fn serve_stream(entries: StreamEntries) -> ! {
    let Some(directory) = std::env::args_os().nth(1).map(PathBuf::from) else {
        eprintln!("This runs Mage stream blocks; the service runs it with a directory.");
        std::process::exit(2);
    };
    install_panic_hook();
    exit_with_parent();
    match serve(&entries, &directory) {
        Ok(()) => std::process::exit(0),
        Err(error) => {
            eprintln!("The stream's Rust blocks stopped: {}", describe(&error));
            std::process::exit(1);
        }
    }
}

fn serve(entries: &StreamEntries, directory: &std::path::Path) -> anyhow::Result<()> {
    let job = StreamJob::read(directory).context("Reading stream.json")?;
    let scratch_dir = directory.join("scratch");
    std::fs::create_dir_all(&scratch_dir)?;
    let mut steps = Vec::with_capacity(job.chain.len());
    let broadcast = Rc::new(RefCell::new(Broadcast::default()));
    for step in &job.chain {
        // A block's own program holds one block, named `block`.
        let make = entries
            .iter()
            .find(|(name, _)| *name == step.entry)
            .or_else(|| match entries.as_slice() {
                [only] if only.0 == "block" && job.chain.len() == 1 => Some(only),
                _ => None,
            })
            .map(|(_, make)| *make)
            .ok_or_else(|| anyhow!("This program has no stream block {}", step.entry))?;
        steps.push(Step {
            block: make(),
            context: BlockContext {
                block_uuid: step.block_uuid.clone(),
                block_type: step.block_type.clone(),
                pipeline_uuid: job.pipeline_uuid.clone(),
                execution_partition: None,
                variables: Vars(job.variables.clone()),
                scratch_dir: scratch_dir.clone(),
                block_sha256: None,
                traceparent: None,
                checkpoint: crate::checkpoint::Checkpoint::default(),
            },
            send: step.send,
            held: Held {
                state: State {
                    values: Rc::default(),
                    key: step.state_key.clone(),
                    block: step.block_uuid.clone(),
                },
                timers: Timers {
                    key: step.state_key.clone(),
                    block: step.block_uuid.clone(),
                    ..Timers::default()
                },
                broadcast: broadcast.clone(),
            },
        });
    }
    let socket = std::os::unix::net::UnixStream::connect(&job.socket)
        .with_context(|| format!("Connecting to the service at {}", job.socket.display()))?;
    let mut reader = BufReader::with_capacity(1 << 20, socket.try_clone()?);
    let mut writer = BufWriter::with_capacity(1 << 20, socket);
    let ready = Ready {
        r#type: "ready",
        protocol: STREAM_PROTOCOL,
        sdk: env!("CARGO_PKG_VERSION"),
        pid: std::process::id(),
        blocks: job.chain.iter().map(|s| s.block_uuid.as_str()).collect(),
    };
    write_frame(&mut writer, &serde_json::to_vec(&ready)?)?;
    writer.flush()?;

    loop {
        let Some(header) = read_frame(&mut reader)? else {
            return Ok(());
        };
        let request: Request = serde_json::from_slice(&header).context("A batch's header")?;
        if let Some(values) = request.broadcast {
            *broadcast.borrow_mut() = Broadcast(Rc::new(values));
        }
        let mut messages = Vec::with_capacity(request.count);
        for _ in 0..request.count {
            messages.push(read_frame(&mut reader)?.ok_or_else(|| anyhow!("A batch ended early"))?);
        }
        for step in &steps {
            let uuid = &step.context.block_uuid;
            let held = &step.held;
            held.state
                .restore(request.state.get(uuid).cloned().unwrap_or_default());
            held.timers
                .restore(request.timers.get(uuid).cloned().unwrap_or_default());
            *held.timers.fired.borrow_mut() = request.fired.get(uuid).cloned().unwrap_or_default();
            held.timers.watermark.set(request.watermark);
        }
        let (reply, outputs) = run_batch(&mut steps, request.id, messages, job.isolate);
        std::io::stdout().flush().ok();
        write_frame(&mut writer, &serde_json::to_vec(&reply)?)?;
        for output in &outputs {
            for message in output {
                write_frame(&mut writer, message)?;
            }
        }
        writer.flush()?;
    }
}

fn run_batch(steps: &mut [Step], id: u64, messages: Raw, isolate: bool) -> (Reply, Vec<Raw>) {
    let before = snapshot(steps);
    // Timers that fired run first, on their own, so each fires once even when a failing
    // batch is split to find the messages that fail.
    let mut fired = None;
    if steps
        .iter()
        .any(|s| !s.held.timers.fired.borrow().is_empty())
    {
        match run_chain(steps, &Vec::new(), true) {
            Ok(done) => fired = Some(done),
            Err(error) => {
                restore(steps, before);
                return (failed(id, error), Vec::new());
            }
        }
        for step in steps.iter() {
            step.held.timers.fired.borrow_mut().clear();
        }
    }
    let (mut reply, mut outputs) = run_messages(steps, id, messages, isolate);
    if !reply.ok {
        restore(steps, before);
        return (reply, outputs);
    }
    if let Some((fired_outputs, fired_blocks)) = fired {
        for ((output, count), mut first) in outputs
            .iter_mut()
            .zip(reply.outputs.iter_mut())
            .zip(fired_outputs)
        {
            first.append(output);
            *output = first;
            count.count = output.len();
        }
        let mut blocks = fired_blocks;
        blocks.append(&mut reply.blocks);
        reply.blocks = blocks;
    }
    (reply.state_updates, reply.timer_updates) = held_updates(steps, &before);
    (reply, outputs)
}

type Snapshot = Vec<(Map<String, Value>, BTreeMap<String, i64>)>;

fn snapshot(steps: &[Step]) -> Snapshot {
    steps
        .iter()
        .map(|s| (s.held.state.snapshot(), s.held.timers.snapshot()))
        .collect()
}

fn restore(steps: &[Step], snapshot: Snapshot) {
    for (step, (values, times)) in steps.iter().zip(snapshot) {
        step.held.state.restore(values);
        step.held.timers.restore(times);
    }
}

/// The keys that changed since `before` in a map: the new value, or None when removed.
fn changes<T: Clone + PartialEq>(
    before: &BTreeMap<String, T>,
    after: &BTreeMap<String, T>,
) -> BTreeMap<String, Option<T>> {
    let mut changed: BTreeMap<String, Option<T>> = after
        .iter()
        .filter(|(key, value)| before.get(*key) != Some(*value))
        .map(|(key, value)| (key.clone(), Some(value.clone())))
        .collect();
    changed.extend(
        before
            .keys()
            .filter(|key| !after.contains_key(*key))
            .map(|key| (key.clone(), None)),
    );
    changed
}

/// Per block with keyed state, the keys and timers that changed since `before`.
fn held_updates(steps: &[Step], before: &Snapshot) -> (StateUpdates, TimerUpdates) {
    let mut values = StateUpdates::new();
    let mut timers = TimerUpdates::new();
    for (step, (values_before, times_before)) in steps.iter().zip(before) {
        if step.held.state.key.is_none() {
            continue;
        }
        let uuid = &step.context.block_uuid;
        let before: BTreeMap<String, Value> = values_before.clone().into_iter().collect();
        let after: BTreeMap<String, Value> = step.held.state.snapshot().into_iter().collect();
        let changed = changes(&before, &after);
        if !changed.is_empty() {
            values.insert(uuid.clone(), changed);
        }
        let changed = changes(times_before, &step.held.timers.snapshot());
        if !changed.is_empty() {
            timers.insert(uuid.clone(), changed);
        }
    }
    (values, timers)
}

fn run_messages(steps: &mut [Step], id: u64, messages: Raw, isolate: bool) -> (Reply, Vec<Raw>) {
    let sent: Vec<String> = steps
        .iter()
        .filter(|s| s.send)
        .map(|s| s.context.block_uuid.clone())
        .collect();
    let before_attempt = snapshot(steps);
    let (outputs, blocks, failures) = match run_chain(steps, &messages, false) {
        Ok((outputs, blocks)) => (outputs, blocks, Vec::new()),
        Err(error) if !isolate || messages.len() <= 1 => {
            return (failed(id, error), Vec::new());
        }
        Err(error) => {
            // The failed attempt's changes are undone; each message's run keeps its own.
            restore(steps, before_attempt);
            let (outputs, failures) = isolated(steps, &messages, 0);
            if failures.len() == messages.len() {
                // Every message failing is a problem of the code, not of the messages.
                return (failed(id, error), Vec::new());
            }
            (outputs, Vec::new(), failures)
        }
    };
    let reply = Reply {
        id,
        ok: true,
        outputs: sent
            .into_iter()
            .zip(&outputs)
            .map(|(block_uuid, output)| OutputCount {
                block_uuid,
                count: output.len(),
            })
            .collect(),
        blocks,
        failures,
        error: None,
        state_updates: StateUpdates::new(),
        timer_updates: TimerUpdates::new(),
    };
    (reply, outputs)
}

fn failed(id: u64, error: Failure) -> Reply {
    Reply {
        id,
        ok: false,
        outputs: Vec::new(),
        blocks: Vec::new(),
        failures: Vec::new(),
        error: Some(error),
        state_updates: StateUpdates::new(),
        timer_updates: TimerUpdates::new(),
    }
}

/// Runs the blocks in order on the messages: the messages of each block the engine wants,
/// and each block's time; or the failing block's error. In the timers pass, a block runs
/// when its timers fired or the block before it sent messages.
fn run_chain(
    steps: &mut [Step],
    messages: &Raw,
    timers_pass: bool,
) -> Result<(Vec<Raw>, Vec<Timing>), Failure> {
    let mut outputs = Vec::new();
    let mut timings = Vec::with_capacity(steps.len());
    let mut current: Option<Raw> = None;
    for step in steps.iter_mut() {
        let input = current.as_deref().unwrap_or(messages);
        let fired = timers_pass && !step.held.timers.fired.borrow().is_empty();
        let output = if input.is_empty() && (current.is_some() || timers_pass) && !fired {
            // The block before kept nothing of this batch.
            Vec::new()
        } else {
            let uuid = &step.context.block_uuid;
            set_current_block(uuid);
            println!("{BLOCK_MARKER}{uuid}");
            let started = Instant::now();
            let outcome = panic::catch_unwind(AssertUnwindSafe(|| {
                (step.block.call)(input, &step.context, &step.held)
            }));
            let output = match outcome {
                Ok(Ok(output)) => output,
                Ok(Err(error)) => {
                    return Err(Failure {
                        row: None,
                        block_uuid: uuid.clone(),
                        message: describe(&error),
                    });
                }
                Err(_) => {
                    return Err(Failure {
                        row: None,
                        block_uuid: uuid.clone(),
                        message: format!("The block panicked: {}", take_panic_message()),
                    });
                }
            };
            timings.push(Timing {
                block_uuid: uuid.clone(),
                seconds: started.elapsed().as_secs_f64(),
            });
            output
        };
        if step.send {
            outputs.push(output.clone());
        }
        current = Some(output);
    }
    Ok((outputs, timings))
}

/// The outputs of the messages that run, and the rows of those that fail on their own:
/// a failing batch is split in halves until each failure is one message.
fn isolated(steps: &mut [Step], messages: &[Vec<u8>], offset: usize) -> (Vec<Raw>, Vec<Failure>) {
    let batch = messages.to_vec();
    let before = snapshot(steps);
    let mut failure = match run_chain(steps, &batch, false) {
        Ok((outputs, _)) => return (outputs, Vec::new()),
        Err(failure) => failure,
    };
    // A failed run leaves the state as it was.
    restore(steps, before);
    if messages.len() == 1 {
        failure.row = Some(offset);
        return (
            vec![Vec::new(); steps.iter().filter(|s| s.send).count()],
            vec![failure],
        );
    }
    let middle = messages.len() / 2;
    let (mut left, mut failures) = isolated(steps, &messages[..middle], offset);
    let (right, right_failures) = isolated(steps, &messages[middle..], offset + middle);
    for (into, more) in left.iter_mut().zip(right) {
        into.extend(more);
    }
    failures.extend(right_failures);
    (left, failures)
}

fn write_frame(writer: &mut impl Write, bytes: &[u8]) -> std::io::Result<()> {
    let length = u32::try_from(bytes.len())
        .map_err(|_| std::io::Error::other("a message is larger than 4 GiB"))?;
    writer.write_all(&length.to_le_bytes())?;
    writer.write_all(bytes)
}

/// The next frame, or None when the engine closed the connection between frames.
fn read_frame(reader: &mut impl Read) -> std::io::Result<Option<Vec<u8>>> {
    let mut length = [0u8; 4];
    match reader.read_exact(&mut length) {
        Ok(()) => {}
        Err(error) if error.kind() == std::io::ErrorKind::UnexpectedEof => return Ok(None),
        Err(error) => return Err(error),
    }
    let mut bytes = vec![0u8; u32::from_le_bytes(length) as usize];
    reader.read_exact(&mut bytes)?;
    Ok(Some(bytes))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn raw(values: &[&str]) -> Raw {
        values.iter().map(|v| v.as_bytes().to_vec()).collect()
    }

    fn step(block: StreamBlock, uuid: &str, send: bool) -> Step {
        Step {
            block,
            context: BlockContext {
                block_uuid: uuid.into(),
                block_type: "transformer".into(),
                pipeline_uuid: None,
                execution_partition: None,
                variables: Vars(serde_json::Map::from_iter([("rate".into(), json!(2.0))])),
                scratch_dir: std::env::temp_dir(),
                block_sha256: None,
                traceparent: None,
                checkpoint: crate::checkpoint::Checkpoint::default(),
            },
            send,
            held: Held {
                state: State {
                    values: Rc::default(),
                    key: None,
                    block: uuid.into(),
                },
                timers: Timers {
                    block: uuid.into(),
                    ..Timers::default()
                },
                broadcast: Rc::default(),
            },
        }
    }

    fn double(messages: Vec<Value>, vars: Vars) -> Result<Vec<Value>> {
        let rate: f64 = vars.get("rate")?;
        messages
            .into_iter()
            .map(|m| {
                let n = m["n"].as_f64().ok_or_else(|| anyhow!("n is missing"))?;
                Ok(json!({"n": n * rate}))
            })
            .collect()
    }

    #[test]
    fn values_text_frames_and_raw_bytes_cross_as_they_are() {
        let values = Vec::<Value>::from_messages(&raw(&[r#"{"n":1}"#, "plain text"])).unwrap();
        assert_eq!(values, vec![json!({"n": 1}), json!("plain text")]);
        let frame = DataFrame::from_messages(&raw(&[r#"{"a":1,"b":"x"}"#, r#"{"a":2}"#])).unwrap();
        assert_eq!(frame.shape(), (2, 2));
        let rows = frame.into_messages().unwrap();
        assert_eq!(rows, raw(&[r#"{"a":1,"b":"x"}"#, r#"{"a":2,"b":null}"#]));
        assert!(DataFrame::from_messages(&raw(&["[1]"])).is_err());
        let bytes = vec![vec![0xff, 0x00]];
        assert_eq!(Vec::<Vec<u8>>::from_messages(&bytes).unwrap(), bytes);
        assert!(Vec::<Value>::from_messages(&bytes).is_err());
        assert_eq!(json!([1, 2]).into_messages().unwrap(), raw(&["1", "2"]));
        assert!(Value::Null.into_messages().unwrap().is_empty());
    }

    #[test]
    fn a_chain_sends_the_blocks_the_engine_wants() {
        let keep_big = |messages: Vec<Value>| -> Vec<Value> {
            messages
                .into_iter()
                .filter(|m| m["n"].as_f64() > Some(2.0))
                .collect()
        };
        let mut steps = vec![
            step(stream_block(double), "double", true),
            step(stream_block(keep_big), "keep_big", true),
        ];
        let (reply, outputs) = run_batch(&mut steps, 7, raw(&[r#"{"n":1}"#, r#"{"n":3}"#]), false);
        assert!(reply.ok);
        assert_eq!(outputs[0], raw(&[r#"{"n":2.0}"#, r#"{"n":6.0}"#]));
        assert_eq!(outputs[1], raw(&[r#"{"n":6.0}"#]));
        assert_eq!(reply.outputs[1].count, 1);
    }

    #[test]
    fn every_block_of_a_batch_reads_the_broadcast_values_the_header_brought() {
        let flag = |messages: Vec<Value>, broadcast: Broadcast| -> Result<Vec<Value>> {
            let threshold: f64 = broadcast.get_or("threshold", 0.0)?;
            Ok(messages
                .into_iter()
                .map(|m| json!({"n": m["n"], "high": m["n"].as_f64() > Some(threshold)}))
                .collect())
        };
        let version = |messages: Vec<Value>, broadcast: Broadcast| -> Vec<Value> {
            let v = broadcast.version("threshold");
            messages
                .into_iter()
                .map(|mut m| {
                    m["version"] = json!(v);
                    m
                })
                .collect()
        };
        let mut steps = vec![
            step(stream_block(flag), "flag", false),
            step(stream_block(version), "version", true),
        ];
        let shared = Rc::new(RefCell::new(Broadcast::default()));
        for s in &mut steps {
            s.held.broadcast = shared.clone();
        }
        let batch = || raw(&[r#"{"n":5}"#]);
        let (_, outputs) = run_batch(&mut steps, 1, batch(), false);
        assert_eq!(outputs[0], raw(&[r#"{"high":true,"n":5,"version":null}"#]));
        // A header with values, as serve reads it.
        let header: Request = serde_json::from_str(
            r#"{"id": 2, "count": 1,
                "broadcast": {"values": {"threshold": 10}, "versions": {"threshold": 3}}}"#,
        )
        .unwrap();
        *shared.borrow_mut() = Broadcast(Rc::new(header.broadcast.unwrap()));
        let (_, outputs) = run_batch(&mut steps, 2, batch(), false);
        assert_eq!(outputs[0], raw(&[r#"{"high":false,"n":5,"version":3}"#]));
        let wrong = Broadcast(Rc::new(BroadcastValues {
            values: Map::from_iter([("threshold".into(), json!("high"))]),
            versions: BTreeMap::new(),
        }));
        let error = wrong.get::<f64>("threshold").unwrap_err().to_string();
        assert!(error.contains("of another type"), "{error}");
    }

    #[test]
    fn failing_messages_are_isolated_and_a_failing_batch_names_its_block() {
        let mut steps = vec![step(stream_block(double), "double", true)];
        let batch = raw(&[r#"{"n":1}"#, r#"{"x":0}"#, r#"{"n":3}"#]);
        let (reply, outputs) = run_batch(&mut steps, 1, batch.clone(), true);
        assert!(reply.ok);
        assert_eq!(outputs[0], raw(&[r#"{"n":2.0}"#, r#"{"n":6.0}"#]));
        assert_eq!(reply.failures.len(), 1);
        assert_eq!(reply.failures[0].row, Some(1));

        let (reply, _) = run_batch(&mut steps, 2, batch, false);
        let error = reply.error.unwrap();
        assert_eq!(error.block_uuid, "double");
        assert!(error.message.contains("n is missing"), "{}", error.message);

        // Every message failing is the code's problem: the batch fails.
        let (reply, _) = run_batch(&mut steps, 3, raw(&[r#"{"x":0}"#, r#"{"y":0}"#]), true);
        assert!(!reply.ok);
    }

    #[test]
    fn a_panic_is_the_blocks_error_and_the_program_goes_on() {
        install_panic_hook();
        let panics = |_: Vec<Value>| -> Vec<Value> { panic!("bad model") };
        let mut steps = vec![step(stream_block(panics), "panics", true)];
        let (reply, _) = run_batch(&mut steps, 1, raw(&["{}"]), false);
        assert!(reply.error.unwrap().message.contains("bad model"));
        let mut steps = vec![step(stream_block(double), "double", true)];
        assert!(run_batch(&mut steps, 2, raw(&[r#"{"n":1}"#]), false).0.ok);
    }

    fn counted(messages: Vec<Value>, state: State) -> Result<Vec<Value>> {
        messages
            .into_iter()
            .map(|mut m| {
                ensure!(m["fail"].is_null(), "this message fails");
                let key = state.key_of(&m);
                let count = state.get::<u64>(&key)?.unwrap_or(0) + 1;
                state.set(&key, count)?;
                if m["forget"].as_bool() == Some(true) {
                    state.remove(&key);
                }
                m["count"] = json!(count);
                Ok(m)
            })
            .collect()
    }

    fn stateful(key: &str) -> Vec<Step> {
        let mut counting = step(stream_block(counted), "counted", true);
        counting.held.state.key = Some(key.into());
        counting.held.timers.key = Some(key.into());
        vec![counting]
    }

    #[test]
    fn a_block_keeps_state_per_key_and_sends_back_what_changed() {
        let mut steps = stateful("card.id");
        steps[0].held.state.restore(Map::from_iter([
            ("a".to_string(), json!(4)),
            ("b".to_string(), json!(1)),
            ("c".to_string(), json!(9)),
        ]));
        let batch = raw(&[
            r#"{"card":{"id":"a"}}"#,
            r#"{"card":{"id":"a"}}"#,
            r#"{"card":{"id":7}}"#,
            r#"{"card":{"id":"c"},"forget":true}"#,
        ]);
        let (reply, outputs) = run_batch(&mut steps, 1, batch, false);
        assert!(reply.ok);
        assert_eq!(outputs[0][1], br#"{"card":{"id":"a"},"count":6}"#.to_vec());
        assert_eq!(
            reply.state_updates["counted"],
            BTreeMap::from_iter([
                ("7".to_string(), Some(json!(1))),
                ("a".to_string(), Some(json!(6))),
                ("c".to_string(), None),
            ])
        );
        // "b" did not change and is not sent.
        assert!(!reply.state_updates["counted"].contains_key("b"));
    }

    #[test]
    fn a_failing_message_leaves_the_state_as_it_was() {
        let mut steps = stateful("k");
        let batch = raw(&[r#"{"k":"a"}"#, r#"{"k":"a","fail":true}"#, r#"{"k":"b"}"#]);
        let (reply, _) = run_batch(&mut steps, 1, batch.clone(), true);
        assert!(reply.ok);
        assert_eq!(reply.failures[0].row, Some(1));
        assert_eq!(
            reply.state_updates["counted"],
            BTreeMap::from_iter([
                ("a".to_string(), Some(json!(1))),
                ("b".to_string(), Some(json!(1))),
            ])
        );
        // Without isolation the batch fails and keeps nothing.
        steps[0].held.state.restore(Map::new());
        let (reply, _) = run_batch(&mut steps, 2, batch, false);
        assert!(!reply.ok && reply.state_updates.is_empty());
        assert!(steps[0].held.state.keys().is_empty());
    }

    #[test]
    fn a_block_without_a_state_key_cannot_keep_state() {
        let mut steps = vec![step(stream_block(counted), "counted", true)];
        let (reply, _) = run_batch(&mut steps, 1, raw(&[r#"{"k":"a"}"#]), false);
        let error = reply.error.unwrap();
        assert!(
            error.message.contains("has no state_key"),
            "{}",
            error.message
        );
    }

    fn watch(messages: Vec<Value>, state: State, timers: Timers) -> Result<Vec<Value>> {
        let mut out: Vec<Value> = timers
            .fired()
            .into_iter()
            .map(|(key, at)| json!({"device": key, "silent_since": state.value(&key), "at": at}))
            .collect();
        for m in messages {
            ensure!(m["fail"].is_null(), "a bad reading");
            let key = state.key_of(&m);
            let at = m["at"].as_i64().context("no time")?;
            state.set(&key, at)?;
            timers.set(&key, at + 60_000)?;
            out.push(m);
        }
        ensure!(timers.watermark().is_some(), "no watermark");
        Ok(out)
    }

    fn watching(fired: &[(&str, i64)]) -> Vec<Step> {
        let mut watching = step(stream_block(watch), "watch", true);
        watching.held.state.key = Some("device".into());
        watching.held.timers.key = Some("device".into());
        watching
            .held
            .state
            .restore(Map::from_iter([("d3".to_string(), json!(30))]));
        *watching.held.timers.fired.borrow_mut() =
            fired.iter().map(|(k, at)| (k.to_string(), *at)).collect();
        watching.held.timers.watermark.set(Some(100_000));
        vec![watching]
    }

    #[test]
    fn a_fired_timer_runs_once_before_the_messages_and_timers_go_back() {
        let mut steps = watching(&[("d3", 90_000)]);
        let batch = raw(&[r#"{"device":"d1","at":90000}"#]);
        let (reply, outputs) = run_batch(&mut steps, 1, batch, false);
        assert!(reply.ok, "{:?}", reply.error.map(|e| e.message));
        assert_eq!(
            outputs[0],
            raw(&[
                r#"{"at":90000,"device":"d3","silent_since":30}"#,
                r#"{"at":90000,"device":"d1"}"#
            ])
        );
        assert_eq!(reply.outputs[0].count, 2);
        assert_eq!(
            reply.timer_updates["watch"],
            BTreeMap::from_iter([("d1".to_string(), Some(150_000))])
        );
    }

    #[test]
    fn a_fired_timer_runs_once_when_a_failing_batch_is_split() {
        let mut steps = watching(&[("d3", 90_000)]);
        let batch = raw(&[
            r#"{"device":"d1","at":1}"#,
            r#"{"device":"d2","fail":true}"#,
            r#"{"device":"d4","at":2}"#,
        ]);
        let (reply, outputs) = run_batch(&mut steps, 1, batch, true);
        assert!(reply.ok);
        let alerts = outputs[0]
            .iter()
            .filter(|m| String::from_utf8_lossy(m).contains("silent_since"))
            .count();
        assert_eq!(alerts, 1);
        assert_eq!(reply.failures[0].row, Some(1));
        assert_eq!(
            reply.timer_updates["watch"].keys().collect::<Vec<_>>(),
            ["d1", "d4"]
        );
    }

    #[test]
    fn frames_round_trip_and_end_cleanly() {
        let mut buffer = Vec::new();
        write_frame(&mut buffer, b"hello").unwrap();
        write_frame(&mut buffer, b"").unwrap();
        let mut reader = std::io::Cursor::new(buffer);
        assert_eq!(read_frame(&mut reader).unwrap(), Some(b"hello".to_vec()));
        assert_eq!(read_frame(&mut reader).unwrap(), Some(Vec::new()));
        assert_eq!(read_frame(&mut reader).unwrap(), None);
    }
}
