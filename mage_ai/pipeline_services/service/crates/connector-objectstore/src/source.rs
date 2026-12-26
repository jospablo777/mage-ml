//! Files landing in object storage (S3 and S3-compatible stores, Google Cloud Storage, Azure
//! Blob Storage, or a folder) as a stream source: each file is read once, its rows become
//! the stream's messages (JSON objects), and new files are found by listing the location
//! every `poll_seconds`.
//!
//! Each file the source finds gets the next number in its file log ([`FileLog`]), which the
//! service keeps with the pipeline's state, so a restart, or another instance after it,
//! reads the same files in the same order. A row's position is `file number << 32 | row`:
//! positions stay the same across restarts, a stream resumes in the middle of a file, and
//! sinks that keep positions (exactly once into Iceberg, Delta or PostgreSQL) keep the
//! files' place. At least once, the log keeps the next position every sink took.
//!
//! Formats: CSV (header, delimiter; column types inferred from the whole file, or text),
//! JSON lines (each line as it is) and Parquet; `format: auto` goes by the file's extension.
//! `pattern` picks the files (`*.csv`, `orders_*.json`, `2026/*/*.parquet`; `*` stops at
//! `/`, `**` does not), and files changed in the last `settle_seconds` wait, so a file still
//! being written is not read. `start: latest` leaves the files there at the first start.
//!
//! One instance reads a location: the file log has one writer.

use std::collections::{BTreeMap, HashSet, VecDeque};
use std::io::Cursor;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use bytes::Bytes;
use futures_util::StreamExt;
use mage_stream_ports::{
    AckKind, AssignmentEpoch, BatchLimits, Batcher, BoxFuture, Commit, CommitOutcome,
    ConnectorError, Envelope, Header, PartitionId, Position, PositionNames, Source,
    SourceCapabilities, SourceEvent, StartPositions,
};
use object_store::path::Path;
use object_store::{ObjectStore, ObjectStoreExt};
use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::text;

const PARTITION: PartitionId = PartitionId(0);
/// The partition's name where positions are kept by name (exactly once).
pub const PARTITION_NAME: &str = "files";
const ROWS_PER_CHUNK: usize = 8192;
/// The header that names a message's file.
pub const FILE_HEADER: &str = "mage-file";

/// A file the source found, numbered by its place in the log.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct FileEntry {
    pub path: String,
    pub size: u64,
    pub modified_ms: i64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub e_tag: Option<String>,
}

/// Where the source keeps the files it found and, at least once, the next position every
/// sink took: the pipeline's state, which outlives the process.
pub trait FileLog: Send + Sync {
    /// Every file found so far, in the order found.
    fn load(&self) -> Result<Vec<FileEntry>, ConnectorError>;
    /// Files found now, after those already in the log.
    fn append(&self, files: &[FileEntry]) -> Result<(), ConnectorError>;
    /// The next position to read, at least once; None at the first start.
    fn committed(&self) -> Result<Option<i64>, ConnectorError>;
    fn commit(&self, next: i64) -> Result<(), ConnectorError>;
}

/// A log in memory, for tests and editor runs.
#[derive(Default)]
pub struct MemoryFileLog {
    files: Mutex<Vec<FileEntry>>,
    committed: Mutex<Option<i64>>,
}

impl FileLog for MemoryFileLog {
    fn load(&self) -> Result<Vec<FileEntry>, ConnectorError> {
        Ok(self
            .files
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .clone())
    }
    fn append(&self, files: &[FileEntry]) -> Result<(), ConnectorError> {
        self.files
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .extend_from_slice(files);
        Ok(())
    }
    fn committed(&self) -> Result<Option<i64>, ConnectorError> {
        Ok(*self
            .committed
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner))
    }
    fn commit(&self, next: i64) -> Result<(), ConnectorError> {
        *self
            .committed
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner) = Some(next);
        Ok(())
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum FileFormat {
    Auto,
    Csv,
    JsonLines,
    Parquet,
}

#[derive(Debug, Clone)]
pub struct FileSettings {
    label: String,
    format: FileFormat,
    pattern: Vec<String>,
    delimiter: u8,
    header: bool,
    infer_types: bool,
    from_latest: bool,
    poll: Duration,
    settle: Duration,
    file_column: Option<String>,
}

impl FileSettings {
    pub fn new(config: &Value) -> Result<FileSettings, ConnectorError> {
        let fail = |m: String| ConnectorError::fatal(m);
        let label = text(config, "url").ok_or_else(|| {
            fail(
                "File source settings need url: s3://bucket/prefix, gs://bucket/prefix, \
                  az://container/prefix or file:///path."
                    .into(),
            )
        })?;
        let format = match text(config, "format").as_deref().unwrap_or("auto") {
            "auto" => FileFormat::Auto,
            "csv" => FileFormat::Csv,
            "jsonl" | "json" | "ndjson" => FileFormat::JsonLines,
            "parquet" => FileFormat::Parquet,
            other => {
                return Err(fail(format!(
                    "File source format {other:?}: use csv, jsonl, parquet or auto (by the \
                     file's extension)."
                )));
            }
        };
        let pattern = text(config, "pattern").unwrap_or_else(|| "**".into());
        let delimiter = match text(config, "delimiter").as_deref() {
            None => b',',
            Some("\\t" | "tab") => b'\t',
            Some(d) if d.len() == 1 => d.as_bytes()[0],
            Some(d) => {
                return Err(fail(format!(
                    "File source delimiter {d:?}: one character, such as , or ; or tab."
                )));
            }
        };
        let seconds = |key: &str, default: f64| -> Result<Duration, ConnectorError> {
            match config.get(key) {
                None | Some(Value::Null) => Ok(Duration::from_secs_f64(default)),
                Some(v) => v
                    .as_f64()
                    .filter(|s| *s >= 0.0)
                    .map(Duration::from_secs_f64)
                    .ok_or_else(|| fail(format!("File source {key}: a number of seconds."))),
            }
        };
        let start = text(config, "start").unwrap_or_else(|| "earliest".into());
        if start != "earliest" && start != "latest" {
            return Err(fail(format!(
                "File source start {start:?}: earliest (read the files there) or latest (only \
                 files that arrive later)."
            )));
        }
        Ok(FileSettings {
            label,
            format,
            pattern: pattern.split('/').map(str::to_string).collect(),
            delimiter,
            header: config
                .get("header")
                .and_then(Value::as_bool)
                .unwrap_or(true),
            infer_types: config
                .get("infer_types")
                .and_then(Value::as_bool)
                .unwrap_or(true),
            from_latest: start == "latest",
            poll: seconds("poll_seconds", 10.0)?.max(Duration::from_millis(100)),
            settle: seconds("settle_seconds", 5.0)?,
            file_column: text(config, "file_column"),
        })
    }

    pub fn label(&self) -> &str {
        &self.label
    }

    fn format_of(&self, path: &str) -> Result<FileFormat, ConnectorError> {
        if self.format != FileFormat::Auto {
            return Ok(self.format);
        }
        let extension = std::path::Path::new(path)
            .extension()
            .and_then(std::ffi::OsStr::to_str)
            .map(str::to_ascii_lowercase);
        match extension.as_deref() {
            Some("csv" | "tsv") => Ok(FileFormat::Csv),
            Some("jsonl" | "ndjson" | "json") => Ok(FileFormat::JsonLines),
            Some("parquet") => Ok(FileFormat::Parquet),
            _ => Err(ConnectorError::fatal(format!(
                "File source: {path} has no extension the source reads (csv, tsv, jsonl, \
                 ndjson, json, parquet); set format, or a pattern that leaves it out."
            ))),
        }
    }

    /// Whether the path (relative to the location) matches the pattern.
    fn matches(&self, relative: &str) -> bool {
        let parts: Vec<&str> = relative.split('/').collect();
        glob(&self.pattern, &parts)
    }
}

/// `**` matches any number of path parts; in a part, `*` any characters and `?` one.
fn glob(pattern: &[String], parts: &[&str]) -> bool {
    match pattern.split_first() {
        None => parts.is_empty(),
        Some((first, rest)) if first == "**" => {
            (0..=parts.len()).any(|skip| glob(rest, &parts[skip..]))
        }
        Some((first, rest)) => match parts.split_first() {
            Some((part, others)) => {
                wildcard(first.as_bytes(), part.as_bytes()) && glob(rest, others)
            }
            None => false,
        },
    }
}

fn wildcard(pattern: &[u8], text: &[u8]) -> bool {
    match (pattern.split_first(), text.split_first()) {
        (None, None) => true,
        (Some((b'*', rest)), _) => {
            wildcard(rest, text) || (!text.is_empty() && wildcard(pattern, &text[1..]))
        }
        (Some((b'?', rest)), Some((_, others))) => wildcard(rest, others),
        (Some((p, rest)), Some((t, others))) => p == t && wildcard(rest, others),
        _ => false,
    }
}

fn position_of(file: u64, row: u64) -> u64 {
    (file << 32) | row
}

fn split_position(position: u64) -> (u64, u64) {
    (position >> 32, position & 0xffff_ffff)
}

/// The rows of one file, decoded a chunk at a time into JSON objects.
struct FileRows {
    file: u64,
    path: String,
    next_row: u64,
    chunks: Chunks,
    buffer: VecDeque<Vec<u8>>,
}

impl FileRows {
    fn next(&mut self) -> Result<Option<(u64, Vec<u8>)>, ConnectorError> {
        loop {
            if let Some(row) = self.buffer.pop_front() {
                let at = self.next_row;
                self.next_row += 1;
                return Ok(Some((at, row)));
            }
            match self.chunks.next() {
                Some(chunk) => self.buffer.extend(chunk?),
                None => return Ok(None),
            }
        }
    }

    /// Skips the first `rows` rows (read before a restart).
    fn skip(&mut self, rows: u64) -> Result<(), ConnectorError> {
        while self.next_row < rows {
            if self.next()?.is_none() {
                break;
            }
        }
        Ok(())
    }
}

fn decode_failure(path: &str, error: impl std::fmt::Display) -> ConnectorError {
    ConnectorError::fatal(format!("File source: {path} cannot be read: {error}"))
}

/// Arrow batches as JSON objects, one per row.
fn json_rows(batch: &arrow_array::RecordBatch) -> Result<Vec<Vec<u8>>, String> {
    let mut out = Vec::new();
    {
        let mut writer = arrow_json::LineDelimitedWriter::new(&mut out);
        writer.write(batch).map_err(|e| e.to_string())?;
        writer.finish().map_err(|e| e.to_string())?;
    }
    Ok(out
        .split(|b| *b == b'\n')
        .filter(|line| !line.is_empty())
        .map(<[u8]>::to_vec)
        .collect())
}

/// A file's rows as JSON, in chunks decoded as they are read.
type Chunks = Box<dyn Iterator<Item = Result<Vec<Vec<u8>>, ConnectorError>> + Send>;

fn decode(
    settings: &FileSettings,
    format: FileFormat,
    path: &str,
    bytes: Bytes,
) -> Result<Chunks, ConnectorError> {
    let owned = path.to_string();
    match format {
        FileFormat::JsonLines => {
            let lines: Vec<Vec<u8>> = bytes
                .split(|b| *b == b'\n')
                .map(|l| l.strip_suffix(b"\r").unwrap_or(l))
                .filter(|l| !l.iter().all(u8::is_ascii_whitespace))
                .map(<[u8]>::to_vec)
                .collect();
            let chunks: Vec<Vec<Vec<u8>>> = lines
                .chunks(ROWS_PER_CHUNK)
                .map(<[Vec<u8>]>::to_vec)
                .collect();
            Ok(Box::new(chunks.into_iter().map(Ok)))
        }
        FileFormat::Csv => {
            let mut csv_format = arrow_csv::reader::Format::default()
                .with_header(settings.header)
                .with_delimiter(settings.delimiter);
            if !settings.header {
                csv_format = csv_format.with_header(false);
            }
            let (inferred, _) = csv_format
                .infer_schema(Cursor::new(bytes.clone()), None)
                .map_err(|e| decode_failure(path, e))?;
            let schema = if settings.infer_types {
                inferred
            } else {
                arrow_schema::Schema::new(
                    inferred
                        .fields()
                        .iter()
                        .map(|f| {
                            arrow_schema::Field::new(f.name(), arrow_schema::DataType::Utf8, true)
                        })
                        .collect::<Vec<_>>(),
                )
            };
            let reader = arrow_csv::ReaderBuilder::new(Arc::new(schema))
                .with_format(csv_format)
                .with_batch_size(ROWS_PER_CHUNK)
                .build(Cursor::new(bytes))
                .map_err(|e| decode_failure(path, e))?;
            Ok(Box::new(reader.map(move |batch| {
                let batch = batch.map_err(|e| decode_failure(&owned, e))?;
                json_rows(&batch).map_err(|e| decode_failure(&owned, e))
            })))
        }
        FileFormat::Parquet => {
            let reader =
                parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder::try_new(bytes)
                    .map_err(|e| decode_failure(path, e))?
                    .with_batch_size(ROWS_PER_CHUNK)
                    .build()
                    .map_err(|e| decode_failure(path, e))?;
            Ok(Box::new(reader.map(move |batch| {
                let batch = batch.map_err(|e| decode_failure(&owned, e))?;
                json_rows(&batch).map_err(|e| decode_failure(&owned, e))
            })))
        }
        FileFormat::Auto => unreachable!("resolved by format_of"),
    }
}

/// With `file_column`: the row with the file's path under that key.
fn with_file(row: Vec<u8>, column: Option<&str>, path: &str) -> Vec<u8> {
    let Some(column) = column else {
        return row;
    };
    match serde_json::from_slice::<serde_json::Map<String, Value>>(&row) {
        Ok(mut object) => {
            object.insert(column.to_string(), Value::String(path.to_string()));
            serde_json::to_vec(&object).unwrap_or(row)
        }
        Err(_) => row,
    }
}

/// The file source ([module docs](self)).
pub struct FileSource {
    settings: Arc<FileSettings>,
    store: Arc<dyn ObjectStore>,
    base: Path,
    log: Arc<dyn FileLog>,
    starts: Option<Arc<dyn StartPositions>>,
    names: Arc<FileNames>,
    files: Vec<FileEntry>,
    known: HashSet<String>,
    epoch: u64,
    started: bool,
    paused: bool,
    /// The next file to open.
    next_file: u64,
    /// Rows to skip in the next file opened (a restart in the middle of it).
    skip_rows: u64,
    reading: Option<FileRows>,
    batch: Batcher,
    polled: Option<Instant>,
}

/// How the file source names its positions for sinks that keep them (exactly once): one
/// partition, `files`.
#[derive(Default)]
pub struct FileNames;

impl PositionNames for FileNames {
    fn named(&self, commits: &[Commit]) -> Result<Vec<(String, i64)>, ConnectorError> {
        commits
            .iter()
            .map(|c| match c.position {
                Position::Offset(last) => Ok((PARTITION_NAME.to_string(), last + 1)),
                _ => Err(ConnectorError::fatal(
                    "the file source commits row positions",
                )),
            })
            .collect()
    }

    fn committed(&self, _named: &[(String, i64)]) {}
}

impl FileSource {
    /// `starts`: where a sink that keeps positions says to start (exactly once); without
    /// it, the file log's committed position.
    pub fn new(
        config: &Value,
        limits: BatchLimits,
        log: Arc<dyn FileLog>,
        starts: Option<Arc<dyn StartPositions>>,
    ) -> Result<FileSource, ConnectorError> {
        let settings = FileSettings::new(config)?;
        let url = url::Url::parse(&settings.label).map_err(|e| {
            ConnectorError::fatal(format!("File source url {}: {e}", settings.label))
        })?;
        let (store, base) = crate::open(&url, config)?;
        Ok(FileSource {
            settings: Arc::new(settings),
            store,
            base,
            log,
            starts,
            names: Arc::new(FileNames),
            files: Vec::new(),
            known: HashSet::new(),
            epoch: 0,
            started: false,
            paused: false,
            next_file: 0,
            skip_rows: 0,
            reading: None,
            batch: Batcher::offsets(limits, PARTITION),
            polled: None,
        })
    }

    pub fn position_names(&self) -> Arc<dyn PositionNames> {
        self.names.clone()
    }

    pub fn label(&self) -> &str {
        self.settings.label()
    }

    /// Files found but not read yet.
    pub fn waiting(&self) -> u64 {
        (self.files.len() as u64).saturating_sub(self.next_file)
    }

    async fn start(&mut self) -> Result<SourceEvent, ConnectorError> {
        self.files = self.log.load()?;
        self.known = self.files.iter().map(|f| f.path.clone()).collect();
        let kept = match &self.starts {
            Some(starts) => {
                let starts = starts.clone();
                starts
                    .claim(&[PARTITION_NAME.to_string()])?
                    .into_iter()
                    .next()
                    .flatten()
            }
            None => self.log.committed()?,
        };
        let next = match kept {
            Some(next) => next.max(0).cast_unsigned(),
            None if self.settings.from_latest => {
                // The files there now are left: found, and counted as read.
                self.discover().await?;
                let next = position_of(self.files.len() as u64, 0);
                if self.starts.is_none() {
                    self.log.commit(next.cast_signed())?;
                }
                next
            }
            None => 0,
        };
        let (file, row) = split_position(next);
        self.next_file = file;
        self.skip_rows = row;
        self.reading = None;
        self.batch.discard();
        self.batch.restart();
        self.epoch += 1;
        self.started = true;
        Ok(SourceEvent::Assigned {
            partition: PARTITION,
            epoch: AssignmentEpoch(self.epoch),
        })
    }

    /// Lists the location for files the log does not have; adds them, oldest first.
    async fn discover(&mut self) -> Result<usize, ConnectorError> {
        self.polled = Some(Instant::now());
        let now_ms = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map_or(0, |d| i64::try_from(d.as_millis()).unwrap_or(i64::MAX));
        let settle_ms = i64::try_from(self.settings.settle.as_millis()).unwrap_or(i64::MAX);
        let prefix = (!self.base.as_ref().is_empty()).then_some(&self.base);
        let mut listing = self.store.list(prefix);
        let mut found = Vec::new();
        while let Some(item) = listing.next().await {
            let meta = item.map_err(|e| {
                ConnectorError::retryable(format!(
                    "File source: listing {}: {e}",
                    self.settings.label
                ))
            })?;
            let path = meta.location.to_string();
            if self.known.contains(&path) {
                continue;
            }
            let relative = path
                .strip_prefix(self.base.as_ref())
                .unwrap_or(&path)
                .trim_start_matches('/');
            if !self.settings.matches(relative) {
                continue;
            }
            let modified_ms = meta.last_modified.timestamp_millis();
            if now_ms - modified_ms < settle_ms {
                // Still being written, perhaps: read at a later listing.
                continue;
            }
            found.push(FileEntry {
                path,
                size: meta.size,
                modified_ms,
                e_tag: meta.e_tag,
            });
        }
        found.sort_by(|a, b| (a.modified_ms, &a.path).cmp(&(b.modified_ms, &b.path)));
        if !found.is_empty() {
            self.log.append(&found)?;
            for file in &found {
                self.known.insert(file.path.clone());
            }
            self.files.extend(found.iter().cloned());
        }
        Ok(found.len())
    }

    async fn open(&mut self) -> Result<(), ConnectorError> {
        let entry = self.files[usize::try_from(self.next_file).unwrap_or(usize::MAX)].clone();
        let format = self.settings.format_of(&entry.path)?;
        let bytes = self
            .store
            .get(&Path::from(entry.path.as_str()))
            .await
            .map_err(|e| match e {
                object_store::Error::NotFound { .. } => ConnectorError::fatal(format!(
                    "File source: {} was found and is gone before it was read; restore it, \
                     or the stream cannot read on past it.",
                    entry.path
                )),
                other => ConnectorError::retryable(format!(
                    "File source: reading {}: {other}",
                    entry.path
                )),
            })?
            .bytes()
            .await
            .map_err(|e| {
                ConnectorError::retryable(format!("File source: reading {}: {e}", entry.path))
            })?;
        let chunks = decode(&self.settings, format, &entry.path, bytes)?;
        let mut rows = FileRows {
            file: self.next_file,
            path: entry.path,
            next_row: 0,
            chunks,
            buffer: VecDeque::new(),
        };
        rows.skip(std::mem::take(&mut self.skip_rows))?;
        self.reading = Some(rows);
        Ok(())
    }

    fn envelope(&self, path: &str, row: Vec<u8>) -> Envelope {
        Envelope {
            value: with_file(row, self.settings.file_column.as_deref(), path),
            headers: vec![Header {
                key: FILE_HEADER.to_string(),
                value: path.as_bytes().to_vec(),
            }],
            ..Default::default()
        }
    }

    async fn step(&mut self) -> Result<SourceEvent, ConnectorError> {
        let epoch = AssignmentEpoch(self.epoch);
        loop {
            if self.batch.full() || self.batch.due() {
                return self.batch.take_or_idle(epoch);
            }
            if self.paused {
                tokio::time::sleep(self.batch.wait()).await;
                return self.batch.take_or_idle(epoch);
            }
            if let Some(reading) = self.reading.as_mut() {
                if let Some((row, value)) = reading.next()? {
                    let path = reading.path.clone();
                    let position = position_of(reading.file, row);
                    let envelope = self.envelope(&path, value);
                    self.batch.push(&envelope, position);
                } else {
                    self.reading = None;
                    self.next_file += 1;
                }
                continue;
            }
            if usize::try_from(self.next_file).is_ok_and(|next| next < self.files.len()) {
                self.open().await?;
                continue;
            }
            let due = self
                .polled
                .is_none_or(|at| at.elapsed() >= self.settings.poll);
            if due && self.discover().await? > 0 {
                continue;
            }
            // Nothing to read: wait for the batch to be due, or for the next listing.
            let until_poll = self.polled.map_or(Duration::ZERO, |at| {
                self.settings.poll.saturating_sub(at.elapsed())
            });
            tokio::time::sleep(
                self.batch
                    .wait()
                    .min(until_poll.max(Duration::from_millis(10))),
            )
            .await;
            return self.batch.take_or_idle(epoch);
        }
    }
}

impl Source for FileSource {
    fn next_event(&mut self) -> BoxFuture<'_, Result<SourceEvent, ConnectorError>> {
        Box::pin(async move {
            if !self.started {
                return self.start().await;
            }
            match self.step().await {
                Err(error) if error.retryable => {
                    mage_log::warn(&format!("File source on {}: {error}", self.settings.label));
                    // Read again from what every sink took.
                    self.started = false;
                    self.reading = None;
                    self.batch.discard();
                    Ok(SourceEvent::Revoking {
                        partition: PARTITION,
                        epoch: AssignmentEpoch(self.epoch),
                        within: Duration::from_secs(5),
                    })
                }
                other => other,
            }
        })
    }

    fn commit<'a>(&'a mut self, commits: &'a [Commit]) -> BoxFuture<'a, CommitOutcome> {
        Box::pin(async move {
            let mut next = None;
            for commit in commits {
                if commit.epoch != AssignmentEpoch(self.epoch) {
                    return CommitOutcome::Stale;
                }
                let Position::Offset(last) = commit.position else {
                    return CommitOutcome::Failed(ConnectorError::fatal(
                        "the file source commits row positions",
                    ));
                };
                next = next.max(Some(last + 1));
            }
            // Exactly once, the sink keeps the position with the rows.
            if self.starts.is_none()
                && let Some(next) = next
                && let Err(error) = self.log.commit(next)
            {
                return CommitOutcome::Failed(error);
            }
            CommitOutcome::Committed
        })
    }

    fn pause(&mut self, _partition: PartitionId) {
        self.paused = true;
    }

    fn resume(&mut self, _partition: PartitionId) {
        self.paused = false;
    }

    /// Files found and not read yet.
    fn lag(&self) -> BTreeMap<u32, i64> {
        BTreeMap::from([(PARTITION.0, self.waiting().cast_signed())])
    }

    fn capabilities(&self) -> SourceCapabilities {
        SourceCapabilities {
            replayable: true,
            ordered: true,
            ack_kind: AckKind::Offset,
            // The file log has one writer.
            max_instances: Some(1),
            needs_keepalive: false,
            durable_positions: true,
        }
    }

    fn close(&mut self) -> BoxFuture<'_, ()> {
        Box::pin(async move {
            self.reading = None;
            self.batch.discard();
        })
    }
}

#[cfg(test)]
mod tests;
