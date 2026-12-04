//! Delta Lake sink for streams, on delta-rs: tables on S3, Google Cloud Storage, Azure, or a
//! folder.
//!
//! Each batch's messages (JSON objects) are decoded into the table's columns and written as
//! Parquet data files, one per partition the batch has rows in. A committer appends the files
//! of every batch ready since its last commit in one Delta commit, and a batch is confirmed
//! when that commit lands, so the source's positions never pass rows the table does not
//! have. A failed commit fails its batches, which are written again; files of a failed commit
//! are never part of the table.
//!
//! Exactly-once from Kafka: [`transaction::DeltaTransaction`].
//!
//! Settings: `table` (`s3://lake/events`, `gs://...`, `abfss://...`, or a folder),
//! `storage_options` (credentials and endpoints, as delta-rs takes them), and to create a
//! missing table from the first messages `create_table: true`, `columns` (types that
//! override the inferred ones) and `partition_by` (column names).

pub mod singer_destination;
mod table;
pub mod transaction;

use std::sync::Arc;

use deltalake::DeltaTable;
use deltalake::kernel::Add;
use mage_stream_core::Position;
use mage_stream_ports::{
    BatchMeta, BoxFuture, Confirmation, ConnectorError, RecordBatch, Sink, SinkCapabilities,
    read_envelope,
};
use serde_json::Value;
use tokio::sync::{Mutex, OnceCell, mpsc, oneshot};

use table::Settings;

/// Commit info keys: the stream that committed and the batches in the commit.
pub const COMMIT_STREAM: &str = "mageml.stream";
pub const COMMIT_BATCHES: &str = "mageml.batches";

fn position_text(position: &Position) -> String {
    match position {
        Position::Offset(o) => o.to_string(),
        Position::Lsn(l) => format!("{l:016X}"),
        Position::Tag(t) => t.to_string(),
        Position::Opaque(b) => b.iter().map(|x| format!("{x:02x}")).collect(),
    }
}

/// A batch's name in commit info.
fn batch_name(meta: &BatchMeta) -> String {
    format!(
        "p{}-{}-{}",
        meta.id.partition.0,
        position_text(&meta.first),
        position_text(&meta.last)
    )
}

/// The batch's messages, the JSON objects to write: a `{"data", "metadata"}` message's data,
/// as MageML's table sinks take it.
fn values(batch: &RecordBatch) -> Result<Vec<Vec<u8>>, ConnectorError> {
    Ok(read_envelope(batch)
        .map_err(|e| ConnectorError::fatal(e.to_string()))?
        .into_iter()
        .map(|m| mage_stream_ports::message::into_lake_row(m.value))
        .collect())
}

/// The table at its latest version, shared by the writes and the commits.
pub(crate) struct Shared {
    table: Mutex<DeltaTable>,
    settings: Settings,
}

impl Shared {
    async fn open(settings: &Settings, first: &[Vec<u8>]) -> Result<Shared, ConnectorError> {
        Ok(Shared {
            table: Mutex::new(table::open(settings, first).await?),
            settings: settings.clone(),
        })
    }

    /// The messages as data files of the table, not yet part of it. With `schema_evolution:
    /// add_columns`, the fields the table lacks are added as columns first, in a commit of
    /// their own.
    async fn write(&self, values: &[Vec<u8>]) -> Result<Vec<Add>, ConnectorError> {
        let writer = {
            let mut table = self.table.lock().await;
            if self.settings.add_columns {
                let schema = table::writer(&table)?.arrow_schema();
                let added = table::new_columns(&self.settings, &schema, values)?;
                if !added.is_empty() {
                    let changed = table
                        .clone()
                        .add_columns()
                        .with_fields(added)
                        .await
                        .map_err(|e| table::classify("adding columns", e))?;
                    *table = changed;
                }
            }
            table::writer(&table)?
        };
        table::write(writer, values, self.settings.rescue.as_deref()).await
    }
}

enum Job {
    Files {
        adds: Vec<Add>,
        name: String,
        reply: oneshot::Sender<Result<(), ConnectorError>>,
    },
    Flush(oneshot::Sender<()>),
}

struct Running {
    shared: Arc<Shared>,
    jobs: mpsc::UnboundedSender<Job>,
}

pub struct DeltaSink {
    settings: Settings,
    scope: String,
    running: OnceCell<Running>,
}

impl DeltaSink {
    /// `scope`: the stream (and sink) the commits name in their commit info.
    pub fn new(config: &Value, scope: &str) -> Result<DeltaSink, ConnectorError> {
        Ok(DeltaSink {
            settings: Settings::new(config)?,
            scope: scope.to_string(),
            running: OnceCell::new(),
        })
    }

    pub fn label(&self) -> String {
        self.settings.label()
    }

    /// Opens the table (making it from `first` when allowed) and starts the committer.
    async fn running(&self, first: &[Vec<u8>]) -> Result<&Running, ConnectorError> {
        self.running
            .get_or_try_init(|| async {
                let shared = Arc::new(Shared::open(&self.settings, first).await?);
                let (jobs, rx) = mpsc::unbounded_channel();
                tokio::spawn(commit_loop(shared.clone(), self.scope.clone(), rx));
                Ok(Running { shared, jobs })
            })
            .await
    }
}

/// Commits the files of every batch waiting, in one commit, and answers each batch.
async fn commit_loop(shared: Arc<Shared>, scope: String, mut jobs: mpsc::UnboundedReceiver<Job>) {
    while let Some(first) = jobs.recv().await {
        let mut waiting = vec![first];
        while let Ok(job) = jobs.try_recv() {
            waiting.push(job);
        }
        let mut adds = Vec::new();
        let mut names = Vec::new();
        let mut replies = Vec::new();
        let mut flushes = Vec::new();
        for job in waiting {
            match job {
                Job::Files {
                    adds: a,
                    name,
                    reply,
                } => {
                    adds.extend(a);
                    names.push(name);
                    replies.push(reply);
                }
                Job::Flush(reply) => flushes.push(reply),
            }
        }
        if !replies.is_empty() {
            let outcome = commit(&shared, &scope, adds, &names).await;
            for reply in replies {
                let _ = reply.send(outcome.clone());
            }
        }
        for reply in flushes {
            let _ = reply.send(());
        }
    }
}

async fn commit(
    shared: &Shared,
    scope: &str,
    adds: Vec<Add>,
    names: &[String],
) -> Result<(), ConnectorError> {
    if adds.is_empty() {
        return Ok(());
    }
    let metadata = vec![
        (COMMIT_STREAM.to_string(), Value::String(scope.to_string())),
        (COMMIT_BATCHES.to_string(), Value::String(names.join(","))),
    ];
    let mut table = shared.table.lock().await;
    match table::commit(&mut table, adds, Vec::new(), metadata).await {
        Ok(()) => Ok(()),
        Err(error) => {
            // The batches are written again against the table as it is now (another writer
            // may have changed it).
            let _ = table.update_state().await;
            Err(table::classify("committing", error))
        }
    }
}

impl Sink for DeltaSink {
    fn write<'a>(
        &'a self,
        batch: &'a RecordBatch,
        meta: &'a BatchMeta,
    ) -> BoxFuture<'a, Result<(), ConnectorError>> {
        Box::pin(async move { self.queue(batch, meta).await?.await })
    }

    /// Writes the batch's data files now; the confirmation is the commit that holds them.
    fn queue<'a>(
        &'a self,
        batch: &'a RecordBatch,
        meta: &'a BatchMeta,
    ) -> BoxFuture<'a, Result<Confirmation, ConnectorError>> {
        Box::pin(async move {
            let values = values(batch)?;
            if values.is_empty() {
                return Ok(Box::pin(async { Ok(()) }) as Confirmation);
            }
            let running = self.running(&values).await?;
            let adds = running.shared.write(&values).await?;
            let (reply, answer) = oneshot::channel();
            running
                .jobs
                .send(Job::Files {
                    adds,
                    name: batch_name(meta),
                    reply,
                })
                .map_err(|_| ConnectorError::fatal("Delta: the committer stopped"))?;
            Ok(Box::pin(async move {
                answer.await.unwrap_or_else(|_| {
                    Err(ConnectorError::retryable("Delta: the committer stopped"))
                })
            }) as Confirmation)
        })
    }

    fn flush(&self) -> BoxFuture<'_, ()> {
        Box::pin(async move {
            if let Some(running) = self.running.get() {
                let (reply, done) = oneshot::channel();
                if running.jobs.send(Job::Flush(reply)).is_ok() {
                    let _ = done.await;
                }
            }
        })
    }

    fn capabilities(&self) -> SinkCapabilities {
        SinkCapabilities::default()
    }
}

/// Checks the table's location: `mage-service check-connections`.
pub async fn check(config: &Value) -> Result<String, ConnectorError> {
    let settings = Settings::new(config)?;
    let table = settings.load().await?;
    match table.version() {
        Some(version) => {
            let columns = table
                .snapshot()
                .map(|s| s.schema().fields().count())
                .unwrap_or(0);
            Ok(format!(
                "table {} at version {version} with {columns} columns",
                settings.label()
            ))
        }
        None if settings.create => Ok(format!(
            "{} reached; the table will be created from the first messages",
            settings.label()
        )),
        None => Err(ConnectorError::fatal(format!(
            "Delta table {} does not exist; create it, or set create_table: true.",
            settings.label()
        ))),
    }
}

#[cfg(test)]
mod tests;
