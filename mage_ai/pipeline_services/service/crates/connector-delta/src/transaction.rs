//! Exactly-once from Kafka into a Delta table: the stream's batches become data files as they
//! are written, and a commit appends them together with the source's next position of each
//! partition, kept in the table's log as an application transaction (`txn`, app id
//! `mageml-<stream>-<partition>`, version the next offset). Rows and positions are kept or
//! lost together, and the source starts each partition it is assigned at the position kept
//! there ([`StartPositions`]).
//!
//! An instance remembers the position it found or last committed for each of its partitions.
//! A commit first reads the table's latest version and refuses when a partition's position
//! moved since (another instance committed it), and commits on that version: when another
//! commit sets the same partition's position in between, Delta refuses this one
//! (`ConcurrentTransaction`). So two instances never both commit a partition's rows.

use std::collections::HashMap;
use std::sync::{Arc, OnceLock};

use deltalake::kernel::{Add, Transaction as DeltaTxn};
use mage_stream_ports::{
    BatchMeta, BoxFuture, Commit, ConnectorError, PositionNames, RecordBatch, Sink,
    SinkCapabilities, StartPositions, Transaction,
};
use serde_json::Value;
use tokio::sync::{Mutex, OnceCell};

use crate::table::{self, Settings};
use crate::{COMMIT_BATCHES, COMMIT_STREAM, Shared, batch_name, values};

/// One stream's open Delta transaction ([`DeltaTransaction::new`]).
pub struct DeltaTransaction {
    settings: Settings,
    stream: String,
    names: OnceLock<Arc<dyn PositionNames>>,
    shared: OnceCell<Arc<Shared>>,
    /// Data files written since the last commit, with their batches' names.
    pending: Mutex<Vec<(Vec<Add>, String)>>,
    /// Each partition this instance reads: the position it found or last committed.
    expected: std::sync::Mutex<HashMap<String, Option<i64>>>,
}

impl DeltaTransaction {
    /// The transaction of stream `stream` (stable across restarts: the pipeline's uuid) into
    /// the table of `config`, a Delta sink's settings.
    pub fn new(config: &Value, stream: &str) -> Result<Arc<DeltaTransaction>, ConnectorError> {
        Ok(Arc::new(DeltaTransaction {
            settings: Settings::new(config)?,
            stream: stream.to_string(),
            names: OnceLock::new(),
            shared: OnceCell::new(),
            pending: Mutex::new(Vec::new()),
            expected: std::sync::Mutex::new(HashMap::new()),
        }))
    }

    /// How the source names its commits; set once, after the source is made with this
    /// transaction as its start positions.
    pub fn name_positions_with(&self, names: Arc<dyn PositionNames>) {
        let _ = self.names.set(names);
    }

    /// The sink that writes into this transaction.
    pub fn sink(self: &Arc<Self>) -> DeltaTransactionSink {
        DeltaTransactionSink {
            transaction: self.clone(),
        }
    }

    pub fn label(&self) -> String {
        self.settings.label()
    }

    fn app_id(&self, partition: &str) -> String {
        format!("mageml-{}-{partition}", self.stream)
    }

    async fn shared(&self, first: &[Vec<u8>]) -> Result<&Arc<Shared>, ConnectorError> {
        self.shared
            .get_or_try_init(|| async { Ok(Arc::new(Shared::open(&self.settings, first).await?)) })
            .await
    }

    async fn claim_now(&self, partitions: &[String]) -> Result<Vec<Option<i64>>, ConnectorError> {
        let table = self.settings.load().await?;
        let mut found = Vec::with_capacity(partitions.len());
        for name in partitions {
            found.push(table::transaction_version(&table, &self.app_id(name)).await?);
        }
        let mut expected = self
            .expected
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        for (name, position) in partitions.iter().zip(&found) {
            expected.insert(name.clone(), *position);
        }
        Ok(found)
    }
}

impl StartPositions for DeltaTransaction {
    /// Runs on the source's poll thread, or where the source is made: on a thread of its own
    /// with a runtime of its own, as either may be inside the stream's runtime.
    fn claim(&self, partitions: &[String]) -> Result<Vec<Option<i64>>, ConnectorError> {
        std::thread::scope(|scope| {
            scope
                .spawn(|| {
                    tokio::runtime::Builder::new_current_thread()
                        .enable_all()
                        .build()
                        .map_err(|e| ConnectorError::fatal(format!("Delta: {e}")))?
                        .block_on(self.claim_now(partitions))
                })
                .join()
                .unwrap_or_else(|_| {
                    Err(ConnectorError::fatal(
                        "Delta: reading the stream's positions panicked",
                    ))
                })
        })
    }
}

impl Transaction for DeltaTransaction {
    fn commit<'a>(&'a self, commits: &'a [Commit]) -> BoxFuture<'a, Result<(), ConnectorError>> {
        Box::pin(async move {
            let names = self.names.get().ok_or_else(|| {
                ConnectorError::fatal("Delta: the stream's source names no positions")
            })?;
            let named = names.named(commits)?;
            let written = std::mem::take(&mut *self.pending.lock().await);
            let Some(shared) = self.shared.get() else {
                // Nothing written yet, so no table to keep positions in: the messages up to
                // here made no rows, and reading them again makes none either.
                names.committed(&named);
                return Ok(());
            };
            let mut table = shared.table.lock().await;
            table
                .update_state()
                .await
                .map_err(|e| table::classify("reading the table", &e))?;
            let expected = self
                .expected
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .clone();
            let mut transactions = Vec::with_capacity(named.len());
            for (name, next) in &named {
                let Some(mine) = expected.get(name) else {
                    return Err(ConnectorError::fatal(format!(
                        "Delta: partition {name} was never assigned to this instance"
                    )));
                };
                let kept = table::transaction_version(&table, &self.app_id(name)).await?;
                if kept != *mine {
                    return Err(ConnectorError::fatal(format!(
                        "Delta: partition {name} is now written by another instance of the \
                         stream, so this instance's rows since its last commit were not \
                         committed"
                    )));
                }
                transactions.push(DeltaTxn::new(self.app_id(name), *next));
            }
            let mut adds = Vec::new();
            let mut batches = Vec::new();
            for (a, name) in written {
                adds.extend(a);
                batches.push(name);
            }
            let metadata = vec![
                (
                    COMMIT_STREAM.to_string(),
                    Value::String(self.stream.clone()),
                ),
                (COMMIT_BATCHES.to_string(), Value::String(batches.join(","))),
            ];
            if let Err(error) = table::commit(&mut table, adds, transactions, metadata).await {
                let _ = table.update_state().await;
                if table::lost_partitions(&error) {
                    return Err(ConnectorError::fatal(
                        "Delta: another instance of the stream committed one of this \
                         instance's partitions at the same time; this instance's rows since \
                         its last commit were not committed",
                    ));
                }
                return Err(table::classify("committing", &error));
            }
            {
                let mut expected = self
                    .expected
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner);
                for (name, next) in &named {
                    expected.insert(name.clone(), Some(*next));
                }
            }
            names.committed(&named);
            Ok(())
        })
    }

    fn abort(&self) -> BoxFuture<'_, ()> {
        Box::pin(async move {
            // Files written for the aborted commit are never part of the table.
            self.pending.lock().await.clear();
        })
    }
}

/// A sink that writes into its stream's [`DeltaTransaction`].
pub struct DeltaTransactionSink {
    transaction: Arc<DeltaTransaction>,
}

impl Sink for DeltaTransactionSink {
    fn write<'a>(
        &'a self,
        batch: &'a RecordBatch,
        meta: &'a BatchMeta,
    ) -> BoxFuture<'a, Result<(), ConnectorError>> {
        Box::pin(async move {
            let values = values(batch)?;
            if values.is_empty() {
                return Ok(());
            }
            let shared = self.transaction.shared(&values).await?;
            let adds = shared.write(&values).await?;
            self.transaction
                .pending
                .lock()
                .await
                .push((adds, batch_name(meta)));
            Ok(())
        })
    }

    fn flush(&self) -> BoxFuture<'_, ()> {
        Box::pin(async {})
    }

    fn capabilities(&self) -> SinkCapabilities {
        SinkCapabilities {
            idempotent: false,
            transactional: true,
        }
    }
}
