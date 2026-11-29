//! PostgreSQL change data capture source: logical replication with pgoutput, as MageML's
//! Python source reads it, with its settings and its messages.
//!
//! Each changed row reaches the blocks as a JSON object of its columns and `_mage_operation`
//! (insert, update or delete), `_mage_schema`, `_mage_table`, `_mage_lsn`, `_mage_commit_time`
//! and, for deletes, `_mage_deleted_at`. Values keep their types: integers and numerics as
//! JSON numbers with every digit, booleans, json and jsonb as JSON, arrays as JSON arrays,
//! timestamps as ISO 8601 text in UTC, bytea as base64, the rest as PostgreSQL writes it. A
//! delete has the key columns only, unless the table has REPLICA IDENTITY FULL; a primary key
//! that changes is a delete of the old key and then the update. A large value an update did
//! not change is not in the log; it is read from the table by key.
//!
//! The replication slot holds the position: once every sink took a batch, the end of the last
//! transaction whose changes are all in it is confirmed to the server, so a restarted service
//! continues after it, on any machine. Changes of a transaction that was partly handled come
//! again. While the stream reads nothing of interest, the slot follows the server's log, so it
//! does not keep the log of other tables' changes.
//!
//! Settings: `host`, `port`, `database`, `user`, `password`, `replication_slot`
//! (`mage_slot`), `publication_name` (`mage_pub`), `tables` (schema.table; without them every
//! table of the publication), `create_slot` (the slot and the publication when missing;
//! `true`), `start_lsn` (where a new slot starts), `connect_timeout`, `sslmode`,
//! `sslrootcert`.

use std::borrow::Cow;
use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;
use std::time::{Duration, Instant};

use base64::Engine as _;
use bytes::Bytes;
use mage_stream_core::BatchId;
use mage_stream_ports::check::ConnectionReport;
use mage_stream_ports::{
    AckKind, AssignmentEpoch, BatchMeta, BoxFuture, Commit, CommitOutcome, ConnectorError,
    Envelope, EnvelopeBuilder, PartitionId, Position, Source, SourceCapabilities, SourceEvent,
    TableCopy,
};
use serde_json::Value;
use tokio_postgres::{Client, Config, SimpleQueryMessage};

use crate::replication::{
    POSTGRES_EPOCH_MICROS, Replicated, Replication, Target, identifier, parse_lsn,
};
use crate::{classify, flag, text, tls, tls_mode};

const PARTITION: PartitionId = PartitionId(0);
/// How often the server hears where the stream is, also while it is paused. The server drops
/// a connection it has not heard from in `wal_sender_timeout` (60 seconds by default).
const STATUS_EVERY: Duration = Duration::from_secs(10);
/// How often a source that keeps losing its connection says so.
const LOST_LOG_EVERY: Duration = Duration::from_secs(30);
/// How often an idle source asks whether it is caught up ([`Source::caught_up`]).
const PROBE_EVERY: Duration = Duration::from_secs(1);
/// A commit takes its time before its record is flushed: a caught-up time is moved back by
/// this much, so a transaction committing at the probe is never counted as read.
const CAUGHT_UP_MARGIN_MICROS: i64 = 1_000_000;

/// How a source groups messages into batches.
#[derive(Debug, Clone, Copy)]
pub struct BatchLimits {
    pub max_records: usize,
    pub max_bytes: usize,
    pub max_wait: Duration,
}

#[derive(Debug, Clone)]
struct Settings {
    host: String,
    port: u16,
    database: String,
    user: String,
    password: Option<String>,
    slot: String,
    publication: String,
    /// schema.table
    tables: Vec<String>,
    create_slot: bool,
    start_lsn: u64,
    /// `snapshot: initial`: copy the tables' rows before the changes (ADR-0045).
    snapshot: bool,
    sslmode: Option<String>,
    sslrootcert: Option<String>,
    connect_timeout: Duration,
}

impl Settings {
    fn new(config: &Value) -> Result<Settings, ConnectorError> {
        let need = |key: &str| {
            text(config, key).ok_or_else(|| {
                ConnectorError::fatal(format!("PostgreSQL source settings need {key}."))
            })
        };
        let port = text(config, "port")
            .unwrap_or_else(|| "5432".into())
            .parse::<u16>()
            .map_err(|_| ConnectorError::fatal("PostgreSQL port is a number."))?;
        let tables: Vec<String> = match config.get("tables") {
            Some(Value::Array(items)) => items
                .iter()
                .filter_map(Value::as_str)
                .map(str::to_string)
                .collect(),
            Some(Value::String(list)) => list.split(',').map(str::to_string).collect(),
            _ => Vec::new(),
        };
        let tables = tables
            .iter()
            .map(|t| t.trim())
            .filter(|t| !t.is_empty())
            .map(|t| {
                if t.contains('.') {
                    t.to_string()
                } else {
                    format!("public.{t}")
                }
            })
            .collect();
        let start_lsn = match text(config, "start_lsn") {
            Some(lsn) => parse_lsn(&lsn).ok_or_else(|| {
                ConnectorError::fatal(format!(
                    "PostgreSQL start_lsn {lsn} is not a log position such as 0/16B3748."
                ))
            })?,
            None => 0,
        };
        let settings = Settings {
            host: need("host")?,
            port,
            database: need("database")?,
            user: text(config, "user")
                .or_else(|| text(config, "username"))
                .ok_or_else(|| ConnectorError::fatal("PostgreSQL source settings need user."))?,
            password: text(config, "password"),
            slot: text(config, "replication_slot").unwrap_or_else(|| "mage_slot".into()),
            publication: text(config, "publication_name").unwrap_or_else(|| "mage_pub".into()),
            tables,
            create_slot: flag(config, "create_slot", true),
            start_lsn,
            snapshot: match text(config, "snapshot").as_deref() {
                None | Some("never") => false,
                Some("initial") => true,
                Some(other) => {
                    return Err(ConnectorError::fatal(format!(
                        "PostgreSQL snapshot is initial or never, not {other}."
                    )));
                }
            },
            sslmode: text(config, "sslmode"),
            sslrootcert: text(config, "sslrootcert"),
            connect_timeout: Duration::from_secs(
                text(config, "connect_timeout")
                    .and_then(|t| t.parse().ok())
                    .unwrap_or(10),
            ),
        };
        // Checked now, so a bad mode or certificate stops the service at start-up.
        tls_mode(settings.sslmode.as_deref(), settings.sslrootcert.as_deref())?;
        Ok(settings)
    }

    fn target(&self) -> Target<'_> {
        Target {
            host: &self.host,
            port: self.port,
            database: &self.database,
            user: &self.user,
            password: self.password.as_deref(),
            sslmode: self.sslmode.as_deref(),
            sslrootcert: self.sslrootcert.as_deref(),
            connect_timeout: self.connect_timeout,
        }
    }
}

struct Column {
    name: String,
    /// `"name":`, written before each value.
    key: Vec<u8>,
    type_oid: u32,
    is_key: bool,
}

struct Relation {
    namespace: String,
    name: String,
    /// d (the primary key), n (nothing), f (every column), i (an index).
    identity: u8,
    columns: Vec<Column>,
    selected: bool,
    /// `,"_mage_schema":...,"_mage_table":...`
    suffix: Vec<u8>,
}

#[derive(Clone)]
enum Cell<'a> {
    Null,
    /// A large value the change did not modify, which is not in the log.
    Unchanged,
    Text(Cow<'a, [u8]>),
}

/// Where a stream keeps that its initial copy is done, with the tables named then: the
/// service's state files.
pub trait CopyRecord: Send + Sync {
    /// None until the copy is done; then the tables named (none for every table of the
    /// publication, or a copy done before the tables were kept).
    fn done(&self, slot: &str) -> Result<Option<Vec<String>>, ConnectorError>;
    fn mark_done(&self, slot: &str, tables: &[String]) -> Result<(), ConnectorError>;
    /// Back to no copy done: the next start copies every table named.
    fn forget(&self, slot: &str) -> Result<(), ConnectorError>;
}

/// The initial copy under way: a task on a connection of its own reads the tables in one
/// snapshot and sends each row's message here. Receiving is safe to cancel (the stream
/// drops a pending read on its ticks), and the bound keeps the copy from reading ahead.
struct Copy {
    /// Each row's message with the index of its table.
    rows: tokio::sync::mpsc::Receiver<Result<(usize, Vec<u8>), ConnectorError>>,
    task: tokio::task::JoinHandle<()>,
}

/// A table of the initial copy, in the order the copy reads them.
struct CopyTable {
    table: String,
    /// Rows by the server's estimate (pg_class.reltuples), none when the table was never
    /// analyzed: what is left of them is the source's lag while it copies.
    estimate: Option<i64>,
    copied: i64,
    /// Once every row was read: the position of its last row, done when the sinks took it.
    last: Option<u64>,
}

impl Drop for Copy {
    fn drop(&mut self) {
        self.task.abort();
    }
}

/// Rows fetched from the copy's cursor at a time, and rows waiting in the channel.
const COPY_FETCH: usize = 5000;

struct Pending {
    builder: EnvelopeBuilder,
    first: u64,
    last: u64,
    started: Instant,
}

pub struct PgCdcSource {
    settings: Settings,
    limits: BatchLimits,
    connection: Option<Replication>,
    client: Option<Client>,
    relations: HashMap<u32, Relation>,
    epoch: u64,
    seq: u64,
    /// Messages handed over, which numbers their positions.
    delivered: u64,
    /// The last position every sink took.
    committed: u64,
    /// The end of each transaction whose last change is at the position.
    ends: BTreeMap<u64, u64>,
    /// The log through which everything was handled.
    confirmed: u64,
    reported: u64,
    last_status: Instant,
    /// When a lost connection was last logged.
    lost_logged: Option<Instant>,
    in_transaction: bool,
    commit_micros: i64,
    /// `,"_mage_commit_time":"..."` of the transaction being read.
    commit_time: Vec<u8>,
    pending: Option<Pending>,
    paused: bool,
    broken: bool,
    warned_truncate: bool,
    /// The named tables by their ids, read at the start: a table renamed since stays in the
    /// publication, and its changes come under its new name.
    named_ids: HashMap<u32, String>,
    /// Named tables found renamed, by id, with their new names; each is warned of once.
    renamed: HashMap<u32, String>,
    copy: Option<Copy>,
    /// The initial copy's tables, from its start until the stream restarts.
    copy_tables: Vec<CopyTable>,
    /// The tables the last start read (those named, or the publication's).
    reading: Vec<String>,
    /// The last copied row's position, until the sinks took it.
    copy_last: Option<u64>,
    record: Option<Arc<dyn CopyRecord>>,
    /// The server's flushed log position and clock (Unix microseconds) when it was asked
    /// for a keepalive; a keepalive at or past it, with nothing left for the sinks, makes
    /// the clock the caught-up time.
    probe: Option<(u64, i64)>,
    probed_at: Instant,
    caught_up: Option<i64>,
}

impl PgCdcSource {
    pub fn new(config: &Value, limits: BatchLimits) -> Result<PgCdcSource, ConnectorError> {
        Ok(PgCdcSource {
            settings: Settings::new(config)?,
            limits,
            connection: None,
            client: None,
            relations: HashMap::new(),
            epoch: 0,
            seq: 0,
            delivered: 0,
            committed: 0,
            ends: BTreeMap::new(),
            confirmed: 0,
            reported: 0,
            last_status: Instant::now(),
            lost_logged: None,
            in_transaction: false,
            commit_micros: 0,
            commit_time: Vec::new(),
            pending: None,
            paused: false,
            broken: false,
            warned_truncate: false,
            named_ids: HashMap::new(),
            renamed: HashMap::new(),
            copy: None,
            copy_tables: Vec::new(),
            reading: Vec::new(),
            copy_last: None,
            record: None,
            probe: None,
            probed_at: Instant::now(),
            caught_up: None,
        })
    }

    /// Where the initial copy's completion is kept; without one, `snapshot: initial` copies
    /// at every start.
    pub fn with_copy_record(mut self, record: Arc<dyn CopyRecord>) -> PgCdcSource {
        self.record = Some(record);
        self
    }

    fn label(&self) -> String {
        let s = &self.settings;
        format!("{}:{}/{}", s.host, s.port, s.database)
    }

    async fn client(&self) -> Result<Client, ConnectorError> {
        plain_client(&self.settings, &self.label()).await
    }

    /// Creates the publication and the slot when they do not exist. A publication without
    /// tables is FOR ALL TABLES, which needs a superuser.
    async fn prepare(&self, client: &Client) -> Result<(), ConnectorError> {
        let s = &self.settings;
        let found = client
            .query_opt(
                "SELECT 1 FROM pg_publication WHERE pubname = $1",
                &[&s.publication],
            )
            .await
            .map_err(|e| classify("reading publications", e))?;
        if found.is_none() {
            let target = if s.tables.is_empty() {
                "FOR ALL TABLES".to_string()
            } else {
                let names: Vec<String> = s.tables.iter().map(|t| qualified(t)).collect();
                format!("FOR TABLE {}", names.join(", "))
            };
            let created = client
                .batch_execute(&format!(
                    "CREATE PUBLICATION {} {target}",
                    identifier(&s.publication)
                ))
                .await;
            if let Err(error) = created {
                // Another instance made it first.
                if error.code().map(|c| c.code()) != Some("42710") {
                    return Err(classify(
                        &format!("creating publication {}", s.publication),
                        error,
                    ));
                }
            }
        }
        let found = client
            .query_opt(
                "SELECT 1 FROM pg_replication_slots WHERE slot_name = $1",
                &[&s.slot],
            )
            .await
            .map_err(|e| classify("reading replication slots", e))?;
        if found.is_none() {
            let created = client
                .query(
                    "SELECT pg_create_logical_replication_slot($1, 'pgoutput')",
                    &[&s.slot],
                )
                .await;
            if let Err(error) = created
                && error.code().map(|c| c.code()) != Some("42710")
            {
                return Err(classify(
                    &format!("creating replication slot {}", s.slot),
                    error,
                ));
            }
        }
        Ok(())
    }

    /// Named tables the publication lacks (named after it was made) get no changes: they are
    /// added to it when the stream makes its publication (`create_slot`), else the stream
    /// stops with the statement to run.
    async fn publish_named(&self, client: &Client) -> Result<(), ConnectorError> {
        let s = &self.settings;
        if s.tables.is_empty() {
            return Ok(());
        }
        let exists = client
            .query_opt(
                "SELECT 1 FROM pg_publication WHERE pubname = $1",
                &[&s.publication],
            )
            .await
            .map_err(|e| classify("reading publications", e))?;
        if exists.is_none() {
            return Ok(());
        }
        let published: Vec<String> = client
            .query(
                "SELECT schemaname || '.' || tablename FROM pg_publication_tables \
                 WHERE pubname = $1",
                &[&s.publication],
            )
            .await
            .map_err(|e| classify("reading the publication's tables", e))?
            .iter()
            .map(|r| r.get(0))
            .collect();
        let missing: Vec<&String> = s.tables.iter().filter(|t| !published.contains(t)).collect();
        if missing.is_empty() {
            return Ok(());
        }
        let names: Vec<String> = missing.iter().map(|t| qualified(t)).collect();
        let gone: Vec<String> = client
            .query(
                "SELECT n FROM unnest($1::text[]) AS t(n) WHERE to_regclass(n) IS NULL",
                &[&names],
            )
            .await
            .map_err(|e| classify("reading the tables", e))?
            .iter()
            .map(|r| r.get(0))
            .collect();
        if !gone.is_empty() {
            return Err(ConnectorError::fatal(format!(
                "PostgreSQL: {}, named in tables, {} not exist in {} (renamed or dropped?). \
                 Name the tables as they are now.",
                gone.join(", "),
                if gone.len() == 1 { "does" } else { "do" },
                s.database
            )));
        }
        let statement = format!(
            "ALTER PUBLICATION {} ADD TABLE {}",
            identifier(&s.publication),
            names.join(", ")
        );
        if !s.create_slot {
            return Err(ConnectorError::fatal(format!(
                "PostgreSQL publication {} does not have {}, so their changes would not come; \
                 run {statement}",
                s.publication,
                names.join(", ")
            )));
        }
        client.batch_execute(&statement).await.map_err(|e| {
            ConnectorError::fatal(format!(
                "PostgreSQL: adding {} to publication {}: {e}. The publication's owner can run \
                 {statement}",
                names.join(", "),
                s.publication
            ))
        })?;
        eprintln!(
            "PostgreSQL stream source on {}: added {} to publication {}",
            self.label(),
            names.join(", "),
            s.publication
        );
        Ok(())
    }

    async fn read_named_ids(
        &self,
        client: &Client,
    ) -> Result<HashMap<u32, String>, ConnectorError> {
        let names: Vec<String> = self.settings.tables.iter().map(|t| qualified(t)).collect();
        if names.is_empty() {
            return Ok(HashMap::new());
        }
        let rows = client
            .query(
                "SELECT n, to_regclass(n)::oid::int8 FROM unnest($1::text[]) WITH ORDINALITY \
                 AS t(n, i) ORDER BY i",
                &[&names],
            )
            .await
            .map_err(|e| classify("reading the tables' ids", e))?;
        Ok(rows
            .iter()
            .zip(&self.settings.tables)
            .filter_map(|(row, table)| {
                let id: Option<i64> = row.get(1);
                id.map(|id| (id as u32, table.clone()))
            })
            .collect())
    }

    /// The tables this start reads: those named, or the publication's, and whether the
    /// publication is FOR ALL TABLES (a table made later comes whole through the log).
    async fn reading(&self, client: &Client) -> Result<(Vec<String>, bool), ConnectorError> {
        let s = &self.settings;
        if !s.tables.is_empty() {
            let mut named = Vec::new();
            for table in &s.tables {
                if !named.contains(table) {
                    named.push(table.clone());
                }
            }
            return Ok((named, false));
        }
        let tables = client
            .query(
                "SELECT schemaname || '.' || tablename FROM pg_publication_tables \
                 WHERE pubname = $1 ORDER BY 1",
                &[&s.publication],
            )
            .await
            .map_err(|e| classify("reading the publication's tables", e))?
            .iter()
            .map(|r| r.get(0))
            .collect();
        let all: bool = client
            .query_opt(
                "SELECT puballtables FROM pg_publication WHERE pubname = $1",
                &[&s.publication],
            )
            .await
            .map_err(|e| classify("reading the publication", e))?
            .is_some_and(|row| row.get(0));
        Ok((tables, all))
    }

    /// What the copy reads at this start: every table until a copy was done, then the tables
    /// read since (named since, or added to a publication that lists its tables); their
    /// changes since the slot's position follow the copy, as the first copy's do.
    fn to_copy(&self, reading: &[String], all_tables: bool) -> Result<Vec<String>, ConnectorError> {
        if !self.settings.snapshot {
            return Ok(Vec::new());
        }
        let done = match &self.record {
            Some(record) => record.done(&self.settings.slot)?,
            None => None,
        };
        Ok(match done {
            None => reading.to_vec(),
            // A copy recorded before its tables were kept, or of a publication FOR ALL
            // TABLES, whose tables made later came through the log from their start.
            Some(before) if before.is_empty() || all_tables => Vec::new(),
            Some(before) => reading
                .iter()
                .filter(|t| !before.contains(t))
                .cloned()
                .collect(),
        })
    }

    /// What a finished copy records: the tables this start reads, each copied now or
    /// before, so a list read later knows which of them were.
    fn recorded(&self) -> Vec<String> {
        let mut names = self.reading.clone();
        names.sort();
        names.dedup();
        names
    }

    /// A table no longer read (taken out of `tables`, or out of a publication that lists
    /// its tables) gets no changes from then on, so its copy no longer holds: the record
    /// keeps the tables still read, and one read again is copied again. Before, it counted
    /// as copied, and the changes made while it was out were never in the destination
    /// (I-611).
    fn forget_unread(&self, reading: &[String], all_tables: bool) -> Result<(), ConnectorError> {
        let Some(record) = &self.record else {
            return Ok(());
        };
        if all_tables {
            return Ok(());
        }
        let Some(before) = record.done(&self.settings.slot)? else {
            return Ok(());
        };
        if before.is_empty() {
            return Ok(());
        }
        let (kept, dropped): (Vec<String>, Vec<String>) =
            before.into_iter().partition(|t| reading.contains(t));
        if dropped.is_empty() {
            return Ok(());
        }
        eprintln!(
            "PostgreSQL stream source on {}: {} no longer read; copied again if read again",
            self.label(),
            dropped.join(", ")
        );
        if kept.is_empty() {
            record.forget(&self.settings.slot)
        } else {
            record.mark_done(&self.settings.slot, &kept)
        }
    }

    async fn connect(&mut self) -> Result<SourceEvent, ConnectorError> {
        let client = self.client().await?;
        if self.settings.create_slot {
            self.prepare(&client).await?;
        }
        self.publish_named(&client).await?;
        self.named_ids = self.read_named_ids(&client).await?;
        let (reading, all_tables) = self.reading(&client).await?;
        self.forget_unread(&reading, all_tables)?;
        let tables = self.to_copy(&reading, all_tables)?;
        self.reading = reading;
        let copy = !tables.is_empty();
        if copy {
            let first = match &self.record {
                Some(record) => record.done(&self.settings.slot)?.is_none(),
                None => true,
            };
            if !first {
                eprintln!(
                    "PostgreSQL stream source on {}: {} named since the copy",
                    self.label(),
                    tables.join(", ")
                );
            }
            let (copy, tables) = self.begin_copy(&client, tables).await?;
            self.copy = Some(copy);
            self.copy_tables = tables;
        }
        self.client = Some(client);
        if !copy {
            self.start_replication().await?;
        }
        self.relations.clear();
        self.in_transaction = false;
        self.committed = self.delivered;
        self.last_status = Instant::now();
        self.broken = false;
        self.epoch += 1;
        self.seq = 0;
        Ok(SourceEvent::Assigned {
            partition: PARTITION,
            epoch: AssignmentEpoch(self.epoch),
        })
    }

    async fn start_replication(&mut self) -> Result<(), ConnectorError> {
        let mut connection = Replication::connect(&self.settings.target()).await?;
        connection
            .start(
                &self.settings.slot,
                &self.settings.publication,
                self.settings.start_lsn.max(self.confirmed),
            )
            .await?;
        self.connection = Some(connection);
        Ok(())
    }

    /// Starts the initial copy: the tables (the publication's when none are named) are read
    /// in one read-only snapshot, after the slot was made, so changes made while they are
    /// copied come after them and a mirror ends as the source is.
    async fn begin_copy(
        &self,
        client: &Client,
        tables: Vec<String>,
    ) -> Result<(Copy, Vec<CopyTable>), ConnectorError> {
        let s = &self.settings;
        let lsn: Option<String> = client
            .query_opt(
                "SELECT confirmed_flush_lsn::text FROM pg_replication_slots WHERE slot_name = $1",
                &[&s.slot],
            )
            .await
            .map_err(|e| classify("reading the replication slot", e))?
            .and_then(|r| r.get(0));
        let lsn = lsn.and_then(|l| parse_lsn(&l)).ok_or_else(|| {
            ConnectorError::fatal(format!(
                "PostgreSQL snapshot: replication slot {} does not exist; the copy starts at \
                 the slot's position",
                s.slot
            ))
        })?;
        let names: Vec<String> = tables.iter().map(|t| qualified(t)).collect();
        // Estimates only: a table never analyzed has none, and none fails the copy.
        let estimates: Vec<Option<i64>> = client
            .query(
                "SELECT CASE WHEN c.reltuples >= 0 THEN c.reltuples::bigint END \
                 FROM unnest($1::text[]) WITH ORDINALITY AS t(name, n) \
                 LEFT JOIN pg_class c ON c.oid = to_regclass(t.name) ORDER BY t.n",
                &[&names],
            )
            .await
            .map(|rows| rows.iter().map(|r| r.get(0)).collect())
            .unwrap_or_default();
        let progress: Vec<CopyTable> = tables
            .iter()
            .enumerate()
            .map(|(index, table)| CopyTable {
                table: table.clone(),
                estimate: estimates.get(index).copied().flatten(),
                copied: 0,
                last: None,
            })
            .collect();
        let estimate: i64 = progress.iter().filter_map(|t| t.estimate).sum();
        eprintln!(
            "PostgreSQL stream source on {}: copying {} table(s), about {estimate} rows, then \
             following their changes",
            self.label(),
            tables.len()
        );
        let reader = self.client().await?;
        let (send, rows) = tokio::sync::mpsc::channel(COPY_FETCH * 2);
        let task = tokio::spawn(async move {
            if let Err(error) = copy_tables(&reader, &tables, lsn, &send).await {
                let _ = send.send(Err(error)).await;
            }
        });
        Ok((Copy { rows, task }, progress))
    }

    /// The copy reads the table at `index` now: the tables before it were read through the
    /// last position handed over.
    fn copy_reached(&mut self, index: usize) {
        let delivered = self.delivered;
        for table in self.copy_tables.iter_mut().take(index) {
            table.last.get_or_insert(delivered);
        }
    }

    /// The next rows of the initial copy, as a batch when one is full or waited long
    /// enough; when the copy is done, the changes start.
    async fn copy_step(&mut self) -> Result<SourceEvent, ConnectorError> {
        loop {
            if self.full() {
                return Ok(self.take()?.expect("full"));
            }
            let wait = self.wait();
            let copy = self.copy.as_mut().expect("copying");
            match tokio::time::timeout(wait, copy.rows.recv()).await {
                Ok(Some(Ok((index, value)))) => {
                    self.copy_reached(index);
                    if let Some(table) = self.copy_tables.get_mut(index) {
                        table.copied += 1;
                    }
                    self.push(value)
                }
                Ok(Some(Err(error))) => {
                    self.copy = None;
                    return Err(error);
                }
                Ok(None) => {
                    self.copy_reached(self.copy_tables.len());
                    let copied: i64 = self.copy_tables.iter().map(|t| t.copied).sum();
                    self.copy = None;
                    eprintln!(
                        "PostgreSQL stream source on {}: copied {copied} rows; following changes",
                        self.label()
                    );
                    if self.committed < self.delivered {
                        self.copy_last = Some(self.delivered);
                    } else if let Some(record) = &self.record {
                        record.mark_done(&self.settings.slot, &self.recorded())?;
                    }
                    return Ok(self.take()?.unwrap_or(SourceEvent::Idle));
                }
                Err(_) => return Ok(self.take()?.unwrap_or(SourceEvent::Idle)),
            }
        }
    }

    /// Drops the connections; the next call connects again. Says why, at most every
    /// [`LOST_LOG_EVERY`], so a stream that reconnects is not silent.
    fn lose(&mut self, why: &str) -> SourceEvent {
        if self
            .lost_logged
            .is_none_or(|at| at.elapsed() >= LOST_LOG_EVERY)
        {
            eprintln!(
                "PostgreSQL stream source on {}: {why}; connecting again",
                self.label()
            );
            self.lost_logged = Some(Instant::now());
        }
        self.probe = None;
        self.connection = None;
        self.copy = None;
        self.copy_last = None;
        self.client = None;
        self.pending = None;
        self.ends.clear();
        SourceEvent::Revoking {
            partition: PARTITION,
            epoch: AssignmentEpoch(self.epoch),
            within: Duration::from_millis(0),
        }
    }

    fn take(&mut self) -> Result<Option<SourceEvent>, ConnectorError> {
        let Some(mut pending) = self.pending.take() else {
            return Ok(None);
        };
        let records = pending.builder.len() as u32;
        let bytes = pending.builder.bytes() as u64;
        let batch = pending
            .builder
            .finish()
            .map_err(|e| ConnectorError::fatal(e.to_string()))?;
        let meta = BatchMeta {
            id: BatchId {
                partition: PARTITION,
                epoch: AssignmentEpoch(self.epoch),
                seq: self.seq,
            },
            first: Position::Offset(pending.first as i64),
            last: Position::Offset(pending.last as i64),
            records,
            bytes,
        };
        self.seq += 1;
        Ok(Some(SourceEvent::Batch { batch, meta }))
    }

    fn full(&self) -> bool {
        self.pending.as_ref().is_some_and(|p| {
            p.builder.len() >= self.limits.max_records || p.builder.bytes() >= self.limits.max_bytes
        })
    }

    fn wait(&self) -> Duration {
        self.pending
            .as_ref()
            .map_or(self.limits.max_wait, |p| {
                (p.started + self.limits.max_wait).saturating_duration_since(Instant::now())
            })
            .max(Duration::from_millis(10))
    }

    /// Tells the server where the stream is when it is time to, or when it moved on.
    /// Nothing read is waiting for the sinks.
    fn settled(&self) -> bool {
        self.pending.is_none() && self.committed == self.delivered && !self.in_transaction
    }

    /// With nothing left for the sinks: reads the server's flushed log position and clock
    /// and asks for a keepalive, whose log end says when the stream has read through them.
    /// A failed probe is tried again later; it never stops the stream.
    async fn probe(&mut self) {
        if self.probe.is_some() || !self.settled() || self.probed_at.elapsed() < PROBE_EVERY {
            return;
        }
        self.probed_at = Instant::now();
        let Some(client) = &self.client else {
            return;
        };
        let Ok(row) = client
            .query_one(
                "SELECT pg_current_wal_flush_lsn()::text, \
                 (extract(epoch FROM clock_timestamp()) * 1000000)::bigint",
                &[],
            )
            .await
        else {
            return;
        };
        let (Some(lsn), clock) = (parse_lsn(row.get::<_, &str>(0)), row.get::<_, i64>(1)) else {
            return;
        };
        if let Some(connection) = self.connection.as_mut()
            && connection.status_reply(self.confirmed).await.is_ok()
        {
            self.probe = Some((lsn, clock));
        }
    }

    async fn report(&mut self, now: bool) -> Result<(), ConnectorError> {
        if !now && self.confirmed == self.reported && self.last_status.elapsed() < STATUS_EVERY {
            return Ok(());
        }
        if let Some(connection) = self.connection.as_mut() {
            connection.status(self.confirmed).await?;
            self.reported = self.confirmed;
            self.last_status = Instant::now();
        }
        Ok(())
    }

    fn push(&mut self, value: Vec<u8>) {
        self.delivered += 1;
        let position = self.delivered;
        let envelope = Envelope {
            key: None,
            value,
            headers: Vec::new(),
            partition: PARTITION.0,
            position: Some(position as i64),
            timestamp: Some((self.commit_micros + POSTGRES_EPOCH_MICROS) / 1000),
        };
        let pending = self.pending.get_or_insert_with(|| Pending {
            builder: EnvelopeBuilder::new(),
            first: position,
            last: position,
            started: Instant::now(),
        });
        pending.builder.push(&envelope);
        pending.last = position;
    }

    async fn handle(&mut self, start: u64, payload: Bytes) -> Result<(), ConnectorError> {
        let mut reader = Reader::new(&payload);
        match reader.u8()? {
            b'B' => {
                reader.u64()?;
                self.commit_micros = reader.i64()?;
                self.in_transaction = true;
                self.commit_time.clear();
                self.commit_time
                    .extend_from_slice(b",\"_mage_commit_time\":\"");
                self.commit_time
                    .extend_from_slice(commit_time(self.commit_micros).as_bytes());
                self.commit_time.push(b'"');
            }
            b'C' => {
                reader.u8()?;
                reader.u64()?;
                let end = reader.u64()?;
                self.in_transaction = false;
                if self.committed == self.delivered {
                    // Every change of the transaction, if any, was taken already.
                    self.confirmed = self.confirmed.max(end);
                } else {
                    self.ends.insert(self.delivered, end);
                }
            }
            b'R' => {
                let id = reader.u32()?;
                let namespace = reader.string()?.to_string();
                let name = reader.string()?.to_string();
                let identity = reader.u8()?;
                let count = reader.i16()?.max(0) as usize;
                let mut columns = Vec::with_capacity(count);
                for _ in 0..count {
                    let flags = reader.u8()?;
                    let column = reader.string()?.to_string();
                    let type_oid = reader.u32()?;
                    reader.i32()?;
                    let mut key = serde_json::to_vec(&column).unwrap_or_default();
                    key.push(b':');
                    columns.push(Column {
                        name: column,
                        key,
                        type_oid,
                        is_key: flags & 1 == 1,
                    });
                }
                let full = format!("{namespace}.{name}");
                let selected =
                    self.settings.tables.is_empty() || self.settings.tables.contains(&full);
                if !selected
                    && let Some(named) = self.named_ids.get(&id)
                    && !self.renamed.contains_key(&id)
                {
                    eprintln!(
                        "warning: PostgreSQL stream source on {}: {named} was renamed to \
                         {full}; its changes are not read under the new name. Name {full} in \
                         tables: the next start copies it, then follows it.",
                        self.label()
                    );
                    self.renamed.insert(id, full.clone());
                }
                let mut suffix = b",\"_mage_schema\":".to_vec();
                suffix.extend(serde_json::to_vec(&namespace).unwrap_or_default());
                suffix.extend_from_slice(b",\"_mage_table\":");
                suffix.extend(serde_json::to_vec(&name).unwrap_or_default());
                self.relations.insert(
                    id,
                    Relation {
                        namespace,
                        name,
                        identity,
                        columns,
                        selected,
                        suffix,
                    },
                );
            }
            kind @ (b'I' | b'U' | b'D') => {
                let id = reader.u32()?;
                match self.relations.get(&id) {
                    Some(relation) if relation.selected => {}
                    Some(_) => return Ok(()),
                    None => {
                        return Err(ConnectorError::fatal(format!(
                            "PostgreSQL sent a change of relation {id} before describing it"
                        )));
                    }
                }
                for row in self.change(kind, id, start, &mut reader).await? {
                    self.push(row);
                }
            }
            b'T' if !self.warned_truncate => {
                self.warned_truncate = true;
                eprintln!(
                    "warning: PostgreSQL stream source on {}: TRUNCATE is not replicated; \
                         truncate the destination too.",
                    self.label()
                );
            }
            // Types, origins and logical messages.
            _ => {}
        }
        Ok(())
    }

    async fn change(
        &mut self,
        kind: u8,
        id: u32,
        start: u64,
        reader: &mut Reader<'_>,
    ) -> Result<Vec<Vec<u8>>, ConnectorError> {
        let relation = &self.relations[&id];
        let mut rows = Vec::with_capacity(1);
        let mut marker = reader.u8()?;
        let mut old = None;
        if kind != b'I' && (marker == b'K' || marker == b'O') {
            old = Some(reader.tuple()?);
            if kind == b'U' {
                marker = reader.u8()?;
            }
        }
        if kind == b'D' {
            let Some(old) = old else {
                return Ok(rows);
            };
            let keys_only = relation.identity != b'f';
            rows.push(self.row(relation, &old, keys_only, b"delete", start, true));
            return Ok(rows);
        }
        if marker != b'N' {
            return Err(ConnectorError::fatal(
                "PostgreSQL sent a change without its new row",
            ));
        }
        let mut new = reader.tuple()?;
        if new.iter().any(|c| matches!(c, Cell::Unchanged)) {
            if let Some(old) = &old {
                for (cell, before) in new.iter_mut().zip(old) {
                    if matches!(cell, Cell::Unchanged) && !matches!(before, Cell::Unchanged) {
                        *cell = before.clone();
                    }
                }
            }
            if new.iter().any(|c| matches!(c, Cell::Unchanged)) {
                let read = self.read_unchanged(relation, &new).await?;
                for (cell, value) in new.iter_mut().zip(read) {
                    if let Some(value) = value {
                        *cell = value;
                    }
                }
            }
        }
        if kind == b'U'
            && let Some(old) = &old
        {
            let key_changed = relation
                .columns
                .iter()
                .zip(old.iter().zip(&new))
                .any(|(c, (a, b))| c.is_key && !same(a, b));
            if key_changed {
                rows.push(self.row(relation, old, true, b"delete", start, true));
            }
        }
        let operation: &[u8] = if kind == b'I' { b"insert" } else { b"update" };
        rows.push(self.row(relation, &new, false, operation, start, false));
        Ok(rows)
    }

    /// Large values the change did not modify, read from the table by the row's key.
    async fn read_unchanged(
        &self,
        relation: &Relation,
        row: &[Cell<'_>],
    ) -> Result<Vec<Option<Cell<'static>>>, ConnectorError> {
        let mut out = vec![None; row.len()];
        let keys: Vec<(&Column, &Cell)> = relation
            .columns
            .iter()
            .zip(row)
            .filter(|(c, _)| c.is_key)
            .collect();
        let missing: Vec<usize> = row
            .iter()
            .enumerate()
            .filter(|(_, c)| matches!(c, Cell::Unchanged))
            .map(|(i, _)| i)
            .collect();
        let client = self.client.as_ref().expect("connected");
        if keys.is_empty() || keys.iter().any(|(_, c)| !matches!(c, Cell::Text(_))) {
            eprintln!(
                "warning: unchanged large values of {}.{} are not in the log, and the table \
                 has no key to read them by; set REPLICA IDENTITY FULL.",
                relation.namespace, relation.name
            );
            return Ok(out);
        }
        let selected: Vec<String> = missing
            .iter()
            .map(|i| format!("{}::text", identifier(&relation.columns[*i].name)))
            .collect();
        let condition: Vec<String> = keys
            .iter()
            .map(|(column, cell)| {
                let Cell::Text(value) = cell else {
                    unreachable!("checked")
                };
                format!(
                    "{} = '{}'",
                    identifier(&column.name),
                    String::from_utf8_lossy(value).replace('\'', "''")
                )
            })
            .collect();
        let query = format!(
            "SELECT {} FROM {}.{} WHERE {}",
            selected.join(", "),
            identifier(&relation.namespace),
            identifier(&relation.name),
            condition.join(" AND ")
        );
        let messages = client
            .simple_query(&query)
            .await
            .map_err(|e| classify("reading unchanged values", e))?;
        for message in messages {
            if let SimpleQueryMessage::Row(found) = message {
                for (n, i) in missing.iter().enumerate() {
                    out[*i] = Some(match found.get(n) {
                        Some(value) => Cell::Text(Cow::Owned(value.as_bytes().to_vec())),
                        None => Cell::Null,
                    });
                }
                break;
            }
        }
        Ok(out)
    }

    fn row(
        &self,
        relation: &Relation,
        cells: &[Cell<'_>],
        keys_only: bool,
        operation: &[u8],
        start: u64,
        deleted: bool,
    ) -> Vec<u8> {
        let mut out = Vec::with_capacity(256);
        out.push(b'{');
        let mut first = true;
        for (column, cell) in relation.columns.iter().zip(cells) {
            if keys_only && !column.is_key {
                continue;
            }
            let value = match cell {
                Cell::Unchanged => continue,
                Cell::Null => None,
                Cell::Text(text) => Some(text),
            };
            if !first {
                out.push(b',');
            }
            first = false;
            out.extend_from_slice(&column.key);
            match value {
                None => out.extend_from_slice(b"null"),
                Some(text) => write_value(&mut out, column.type_oid, text),
            }
        }
        if !first {
            out.push(b',');
        }
        out.extend_from_slice(b"\"_mage_operation\":\"");
        out.extend_from_slice(operation);
        out.push(b'"');
        out.extend_from_slice(&relation.suffix);
        out.extend_from_slice(format!(",\"_mage_lsn\":{start}").as_bytes());
        out.extend_from_slice(&self.commit_time);
        if deleted {
            out.extend_from_slice(b",\"_mage_deleted_at\":\"");
            out.extend_from_slice(
                chrono::Utc::now()
                    .format("%Y-%m-%d %H:%M:%S%.6f")
                    .to_string()
                    .as_bytes(),
            );
            out.push(b'"');
        }
        out.push(b'}');
        out
    }
}

/// Each table's rows as change messages (`_mage_operation: snapshot`, at the slot's
/// position `lsn`), in one read-only snapshot, values written as changes write them.
async fn copy_tables(
    client: &Client,
    tables: &[String],
    lsn: u64,
    send: &tokio::sync::mpsc::Sender<Result<(usize, Vec<u8>), ConnectorError>>,
) -> Result<(), ConnectorError> {
    client
        .batch_execute("BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY; SET LOCAL TIME ZONE 'UTC'")
        .await
        .map_err(|e| classify("starting the initial copy", e))?;
    for (index, table) in tables.iter().enumerate() {
        let statement = client
            .prepare(&format!("SELECT * FROM {}", qualified(table)))
            .await
            .map_err(|e| classify(&format!("reading {table} to copy it"), e))?;
        let columns: Vec<(Vec<u8>, u32)> = statement
            .columns()
            .iter()
            .map(|c| {
                let mut key = serde_json::to_vec(c.name()).unwrap_or_default();
                key.push(b':');
                (key, c.type_().oid())
            })
            .collect();
        let (namespace, name) = table.split_once('.').unwrap_or(("public", table));
        let mut suffix = b",\"_mage_operation\":\"snapshot\",\"_mage_schema\":".to_vec();
        suffix.extend(serde_json::to_vec(namespace).unwrap_or_default());
        suffix.extend_from_slice(b",\"_mage_table\":");
        suffix.extend(serde_json::to_vec(name).unwrap_or_default());
        suffix.extend_from_slice(format!(",\"_mage_lsn\":{lsn}}}").as_bytes());
        client
            .batch_execute(&format!(
                "DECLARE mage_copy NO SCROLL CURSOR FOR SELECT * FROM {}",
                qualified(table)
            ))
            .await
            .map_err(|e| classify(&format!("copying {table}"), e))?;
        loop {
            let messages = client
                .simple_query(&format!("FETCH {COPY_FETCH} FROM mage_copy"))
                .await
                .map_err(|e| classify(&format!("copying {table}"), e))?;
            let mut fetched = 0;
            for message in &messages {
                let SimpleQueryMessage::Row(row) = message else {
                    continue;
                };
                fetched += 1;
                let mut out = Vec::with_capacity(256);
                out.push(b'{');
                for (index, (key, type_oid)) in columns.iter().enumerate() {
                    if index > 0 {
                        out.push(b',');
                    }
                    out.extend_from_slice(key);
                    match row.get(index) {
                        None => out.extend_from_slice(b"null"),
                        Some(text) => write_value(&mut out, *type_oid, text.as_bytes()),
                    }
                }
                out.extend_from_slice(&suffix);
                if send.send(Ok((index, out))).await.is_err() {
                    // The stream stopped reading.
                    return Ok(());
                }
            }
            if fetched < COPY_FETCH {
                break;
            }
        }
        client
            .batch_execute("CLOSE mage_copy")
            .await
            .map_err(|e| classify("copying", e))?;
    }
    client
        .batch_execute("COMMIT")
        .await
        .map_err(|e| classify("ending the initial copy", e))
}

fn same(a: &Cell<'_>, b: &Cell<'_>) -> bool {
    match (a, b) {
        (Cell::Null, Cell::Null) => true,
        (Cell::Text(a), Cell::Text(b)) => a == b,
        // An unchanged value is the same.
        (Cell::Unchanged, _) | (_, Cell::Unchanged) => true,
        _ => false,
    }
}

fn qualified(table: &str) -> String {
    match table.split_once('.') {
        Some((schema, name)) => format!("{}.{}", identifier(schema), identifier(name)),
        None => identifier(table),
    }
}

fn commit_time(micros: i64) -> String {
    chrono::DateTime::from_timestamp_micros(micros + POSTGRES_EPOCH_MICROS)
        .map(|at| at.format("%Y-%m-%dT%H:%M:%S%.6f+00:00").to_string())
        .unwrap_or_default()
}

/// The element type of the array types whose elements become JSON values.
fn array_element(type_oid: u32) -> Option<u32> {
    Some(match type_oid {
        1000 => 16,
        1001 => 17,
        1005 => 21,
        1007 => 23,
        1016 => 20,
        1028 => 26,
        1021 => 700,
        1022 => 701,
        1231 => 1700,
        199 => 114,
        3807 => 3802,
        1115 => 1114,
        1185 => 1184,
        1009 | 1015 | 1014 | 2951 | 1182 | 1183 | 1270 | 1186 => 25,
        _ => return None,
    })
}

fn is_number(text: &[u8]) -> bool {
    match text {
        [b'-', rest @ ..] => rest.first().is_some_and(u8::is_ascii_digit),
        _ => text.first().is_some_and(u8::is_ascii_digit),
    }
}

fn write_string(out: &mut Vec<u8>, text: &[u8]) {
    let text = String::from_utf8_lossy(text);
    serde_json::to_writer(&mut *out, text.as_ref()).expect("writing to a vector");
}

/// A value as the blocks get it, by the column's type.
fn write_value(out: &mut Vec<u8>, type_oid: u32, text: &[u8]) {
    match type_oid {
        16 => out.extend_from_slice(if text == b"t" { b"true" } else { b"false" }),
        // Integers and numerics keep every digit; NaN and infinities are text.
        20 | 21 | 23 | 26 | 700 | 701 | 1700 if is_number(text) => out.extend_from_slice(text),
        114 | 3802 => out.extend_from_slice(text),
        17 => match text.strip_prefix(b"\\x").and_then(decode_hex) {
            Some(bytes) => {
                out.push(b'"');
                out.extend_from_slice(
                    base64::engine::general_purpose::STANDARD
                        .encode(bytes)
                        .as_bytes(),
                );
                out.push(b'"');
            }
            None => write_string(out, text),
        },
        1114 | 1184 if text.first().is_some_and(u8::is_ascii_digit) => {
            let mut iso = text.to_vec();
            if let Some(space) = iso.iter().position(|b| *b == b' ') {
                iso[space] = b'T';
            }
            if type_oid == 1184 && iso.ends_with(b"+00") {
                iso.extend_from_slice(b":00");
            }
            write_string(out, &iso);
        }
        _ => match array_element(type_oid) {
            Some(element) => {
                let mark = out.len();
                if !write_array(out, element, text) {
                    out.truncate(mark);
                    write_string(out, text);
                }
            }
            None => write_string(out, text),
        },
    }
}

fn decode_hex(text: &[u8]) -> Option<Vec<u8>> {
    if !text.len().is_multiple_of(2) {
        return None;
    }
    let digit = |c: u8| (c as char).to_digit(16).map(|d| d as u8);
    text.chunks(2)
        .map(|pair| Some(digit(pair[0])? << 4 | digit(pair[1])?))
        .collect()
}

/// An array as a JSON array, its elements by their type; false when the text is not an
/// array PostgreSQL writes.
fn write_array(out: &mut Vec<u8>, element: u32, text: &[u8]) -> bool {
    let mut text = text;
    // Bounds other than 1, such as [0:2]={1,2,3}.
    if text.first() == Some(&b'[') {
        match text.iter().position(|b| *b == b'=') {
            Some(i) => text = &text[i + 1..],
            None => return false,
        }
    }
    let mut at = 0;
    if !array_level(out, element, text, &mut at) {
        return false;
    }
    at == text.len()
}

fn array_level(out: &mut Vec<u8>, element: u32, text: &[u8], at: &mut usize) -> bool {
    if text.get(*at) != Some(&b'{') {
        return false;
    }
    *at += 1;
    out.push(b'[');
    if text.get(*at) == Some(&b'}') {
        *at += 1;
        out.push(b']');
        return true;
    }
    loop {
        match text.get(*at) {
            Some(b'{') => {
                if !array_level(out, element, text, at) {
                    return false;
                }
            }
            Some(b'"') => {
                *at += 1;
                let mut value = Vec::new();
                loop {
                    match text.get(*at) {
                        Some(b'\\') => {
                            let Some(c) = text.get(*at + 1) else {
                                return false;
                            };
                            value.push(*c);
                            *at += 2;
                        }
                        Some(b'"') => {
                            *at += 1;
                            break;
                        }
                        Some(c) => {
                            value.push(*c);
                            *at += 1;
                        }
                        None => return false,
                    }
                }
                write_value(out, element, &value);
            }
            Some(_) => {
                let begin = *at;
                while let Some(c) = text.get(*at) {
                    if *c == b',' || *c == b'}' {
                        break;
                    }
                    *at += 1;
                }
                let value = &text[begin..*at];
                if value.eq_ignore_ascii_case(b"NULL") {
                    out.extend_from_slice(b"null");
                } else {
                    write_value(out, element, value);
                }
            }
            None => return false,
        }
        match text.get(*at) {
            Some(b',') => {
                *at += 1;
                out.push(b',');
            }
            Some(b'}') => {
                *at += 1;
                out.push(b']');
                return true;
            }
            _ => return false,
        }
    }
}

/// Reads the fields of a pgoutput message.
struct Reader<'a> {
    data: &'a [u8],
    at: usize,
}

fn malformed() -> ConnectorError {
    ConnectorError::fatal("PostgreSQL sent a pgoutput message MageML cannot read")
}

impl<'a> Reader<'a> {
    fn new(data: &'a [u8]) -> Reader<'a> {
        Reader { data, at: 0 }
    }

    fn bytes(&mut self, n: usize) -> Result<&'a [u8], ConnectorError> {
        let end = self.at.checked_add(n).filter(|e| *e <= self.data.len());
        let end = end.ok_or_else(malformed)?;
        let out = &self.data[self.at..end];
        self.at = end;
        Ok(out)
    }

    fn u8(&mut self) -> Result<u8, ConnectorError> {
        Ok(self.bytes(1)?[0])
    }

    fn i16(&mut self) -> Result<i16, ConnectorError> {
        Ok(i16::from_be_bytes(self.bytes(2)?.try_into().expect("2")))
    }

    fn i32(&mut self) -> Result<i32, ConnectorError> {
        Ok(i32::from_be_bytes(self.bytes(4)?.try_into().expect("4")))
    }

    fn u32(&mut self) -> Result<u32, ConnectorError> {
        Ok(u32::from_be_bytes(self.bytes(4)?.try_into().expect("4")))
    }

    fn i64(&mut self) -> Result<i64, ConnectorError> {
        Ok(i64::from_be_bytes(self.bytes(8)?.try_into().expect("8")))
    }

    fn u64(&mut self) -> Result<u64, ConnectorError> {
        Ok(u64::from_be_bytes(self.bytes(8)?.try_into().expect("8")))
    }

    fn string(&mut self) -> Result<&'a str, ConnectorError> {
        let rest = &self.data[self.at..];
        let end = rest.iter().position(|b| *b == 0).ok_or_else(malformed)?;
        self.at += end + 1;
        std::str::from_utf8(&rest[..end]).map_err(|_| malformed())
    }

    fn tuple(&mut self) -> Result<Vec<Cell<'a>>, ConnectorError> {
        let count = self.i16()?.max(0) as usize;
        let mut cells = Vec::with_capacity(count);
        for _ in 0..count {
            cells.push(match self.u8()? {
                b'n' => Cell::Null,
                b'u' => Cell::Unchanged,
                b't' | b'b' => {
                    let length = self.i32()?.max(0) as usize;
                    Cell::Text(Cow::Borrowed(self.bytes(length)?))
                }
                _ => return Err(malformed()),
            });
        }
        Ok(cells)
    }
}

impl Source for PgCdcSource {
    fn next_event(&mut self) -> BoxFuture<'_, Result<SourceEvent, ConnectorError>> {
        Box::pin(async move {
            if self.client.is_none() {
                return self.connect().await;
            }
            if self.copy.is_some() {
                return match self.copy_step().await {
                    Ok(event) => Ok(event),
                    Err(error) if error.retryable => {
                        Ok(self.lose(&format!("the copy failed: {}", error.message)))
                    }
                    Err(error) => Err(error),
                };
            }
            if self.connection.is_none()
                && let Err(error) = self.start_replication().await
            {
                if error.retryable {
                    return Ok(
                        self.lose(&format!("starting replication failed: {}", error.message))
                    );
                }
                return Err(error);
            }
            loop {
                if self.broken {
                    return Ok(self.lose("reporting a commit to the server failed"));
                }
                if self.full() {
                    return Ok(self.take()?.expect("full"));
                }
                if let Err(error) = self.report(false).await {
                    return Ok(
                        self.lose(&format!("reporting the position failed: {}", error.message))
                    );
                }
                if self.paused {
                    tokio::time::sleep(Duration::from_millis(50)).await;
                    return Ok(self.take()?.unwrap_or(SourceEvent::Idle));
                }
                self.probe().await;
                let wait = self.wait();
                let connection = self.connection.as_mut().expect("connected");
                match tokio::time::timeout(wait, connection.next()).await {
                    Ok(Ok(Replicated::Data { start, payload })) => {
                        if let Err(error) = self.handle(start, payload).await {
                            if error.retryable {
                                return Ok(self
                                    .lose(&format!("reading a change failed: {}", error.message)));
                            }
                            return Err(error);
                        }
                    }
                    Ok(Ok(Replicated::Keepalive { wal_end, reply })) => {
                        // Nothing is waiting for the sinks: the slot may follow the log, so
                        // the server frees the log of changes the stream does not read.
                        if self.committed == self.delivered && !self.in_transaction {
                            self.confirmed = self.confirmed.max(wal_end);
                        }
                        if let Some((lsn, clock)) = self.probe
                            && wal_end >= lsn
                        {
                            self.probe = None;
                            if self.settled() {
                                let through = clock - CAUGHT_UP_MARGIN_MICROS;
                                self.caught_up =
                                    Some(self.caught_up.map_or(through, |t| t.max(through)));
                            }
                        }
                        if let Err(error) = self.report(reply).await {
                            return Ok(self
                                .lose(&format!("answering the server failed: {}", error.message)));
                        }
                    }
                    Ok(Err(error)) if error.retryable => {
                        return Ok(self.lose(&format!(
                            "the replication connection failed: {}",
                            error.message
                        )));
                    }
                    Ok(Err(error)) => return Err(error),
                    Err(_) => return Ok(self.take()?.unwrap_or(SourceEvent::Idle)),
                }
            }
        })
    }

    fn commit<'a>(&'a mut self, commits: &'a [Commit]) -> BoxFuture<'a, CommitOutcome> {
        Box::pin(async move {
            for commit in commits {
                if commit.epoch != AssignmentEpoch(self.epoch) || self.client.is_none() {
                    return CommitOutcome::Stale;
                }
                let Position::Offset(last) = commit.position else {
                    return CommitOutcome::Failed(ConnectorError::fatal(
                        "PostgreSQL acknowledges change positions",
                    ));
                };
                let last = last as u64;
                let later = self.ends.split_off(&(last + 1));
                let done = std::mem::replace(&mut self.ends, later);
                if let Some((_, end)) = done.into_iter().next_back() {
                    self.confirmed = self.confirmed.max(end);
                }
                self.committed = self.committed.max(last);
            }
            // Every copied row is in the sinks: the copy is done for good.
            if let Some(last) = self.copy_last
                && self.copy.is_none()
                && self.committed >= last
            {
                if let Some(record) = &self.record
                    && let Err(error) = record.mark_done(&self.settings.slot, &self.recorded())
                {
                    return CommitOutcome::Failed(error);
                }
                self.copy_last = None;
            }
            match self.report(false).await {
                Ok(()) => CommitOutcome::Committed,
                Err(error) => {
                    self.broken = true;
                    CommitOutcome::Failed(error)
                }
            }
        })
    }

    fn pause(&mut self, _partition: PartitionId) {
        self.paused = true;
    }

    fn caught_up(&self) -> Option<i64> {
        self.caught_up
    }

    /// While the initial copy runs: the rows left by the tables' estimates.
    fn lag(&self) -> BTreeMap<u32, i64> {
        if self.copy.is_none() {
            return BTreeMap::new();
        }
        let left = self
            .copy_tables
            .iter()
            .map(|t| (t.estimate.unwrap_or(0) - t.copied).max(0))
            .sum();
        BTreeMap::from([(PARTITION.0, left)])
    }

    fn copy_progress(&self) -> Vec<TableCopy> {
        self.copy_tables
            .iter()
            .map(|t| TableCopy {
                table: t.table.clone(),
                estimate: t.estimate,
                copied: t.copied,
                done: t.last.is_some_and(|last| self.committed >= last),
            })
            .collect()
    }

    fn resume(&mut self, _partition: PartitionId) {
        self.paused = false;
    }

    fn capabilities(&self) -> SourceCapabilities {
        SourceCapabilities {
            replayable: true,
            ordered: true,
            ack_kind: AckKind::Lsn,
            // One slot: the server lets one connection read it.
            max_instances: Some(1),
            needs_keepalive: true,
            durable_positions: false,
        }
    }

    fn close(&mut self) -> BoxFuture<'_, ()> {
        Box::pin(async move {
            let _ = self.report(true).await;
            if let Some(connection) = self.connection.take() {
                connection.close().await;
            }
            self.client = None;
        })
    }
}

/// A normal (not replication) connection with the source's settings.
async fn plain_client(s: &Settings, label: &str) -> Result<Client, ConnectorError> {
    let mut config = Config::new();
    config
        .host(&s.host)
        .port(s.port)
        .dbname(&s.database)
        .user(&s.user)
        .application_name("mage-stream")
        .connect_timeout(s.connect_timeout);
    if let Some(password) = &s.password {
        config.password(password);
    }
    let (mode, check, root) = tls_mode(s.sslmode.as_deref(), s.sslrootcert.as_deref())?;
    let connector = tls::connector(check, root.as_deref())
        .map_err(|e| ConnectorError::fatal(format!("PostgreSQL TLS: {e}")))?;
    config.ssl_mode(mode);
    let (client, connection) = config
        .connect(connector)
        .await
        .map_err(|e| classify(&format!("connecting to {label}"), e))?;
    tokio::spawn(async move {
        let _ = connection.await;
    });
    Ok(client)
}

/// The connection check of a change capture source: the server's `wal_level`, the user's
/// right to replicate, the slot (its plugin, whether another connection holds it, how far
/// behind the server it is) and the publication's tables. Reads only: the slot and the
/// publication are made by the stream's first start, not by the check.
pub async fn check_source(config: &Value) -> ConnectionReport {
    let settings = match Settings::new(config) {
        Ok(settings) => settings,
        Err(error) => return ConnectionReport::failed(error.to_string()),
    };
    let label = format!("{}:{}/{}", settings.host, settings.port, settings.database);
    let client = match plain_client(&settings, &label).await {
        Ok(client) => client,
        Err(error) => return ConnectionReport::failed(format!("Could not connect: {error}")),
    };
    match check_source_on(&client, &settings, &label).await {
        Ok(report) => report,
        Err(error) => ConnectionReport::failed(format!("Connected to {label}, but: {error}")),
    }
}

async fn check_source_on(
    client: &Client,
    s: &Settings,
    label: &str,
) -> Result<ConnectionReport, tokio_postgres::Error> {
    let mut report = ConnectionReport::passed(format!("Connected to {label} as {}.", s.user));
    let level: String = client.query_one("SHOW wal_level", &[]).await?.get(0);
    report = report.fact("wal_level", &level);
    if level != "logical" {
        report = report.fail(format!(
            "wal_level is {level}; change capture needs logical (set it and restart the server)."
        ));
    }
    let can_replicate: bool = client
        .query_one(
            "SELECT rolreplication OR rolsuper FROM pg_roles WHERE rolname = current_user",
            &[],
        )
        .await?
        .get(0);
    if !can_replicate {
        report = report.fail(format!(
            "User {} cannot replicate: it needs the REPLICATION attribute.",
            s.user
        ));
    }
    let slot = client
        .query_opt(
            "SELECT plugin, active, \
             pg_wal_lsn_diff(pg_current_wal_lsn(), confirmed_flush_lsn)::bigint \
             FROM pg_replication_slots WHERE slot_name = $1",
            &[&s.slot],
        )
        .await?;
    match slot {
        Some(row) => {
            let plugin: String = row.get(0);
            let active: bool = row.get(1);
            let behind: Option<i64> = row.get(2);
            report = report.fact("replication slot", &s.slot);
            if let Some(bytes) = behind {
                report = report.fact("slot behind the server (bytes)", bytes);
            }
            if plugin != "pgoutput" {
                report = report.fail(format!(
                    "Slot {} uses {plugin}; the stream reads pgoutput.",
                    s.slot
                ));
            }
            if active {
                report = report.warn(format!(
                    "Slot {} is in use by another connection: a second reader waits for it.",
                    s.slot
                ));
            }
        }
        None => {
            let free: i64 = client
                .query_one(
                    "SELECT current_setting('max_replication_slots')::bigint - count(*) \
                     FROM pg_replication_slots",
                    &[],
                )
                .await?
                .get(0);
            report = if free <= 0 {
                report.fail(format!(
                    "Slot {} does not exist and the server has no free slot \
                     (max_replication_slots).",
                    s.slot
                ))
            } else if s.create_slot {
                report.warn(format!(
                    "Slot {} does not exist; the stream's first start makes it.",
                    s.slot
                ))
            } else {
                report.fail(format!(
                    "Slot {} does not exist and create_slot is off.",
                    s.slot
                ))
            };
        }
    }
    let publication = client
        .query_opt(
            "SELECT puballtables FROM pg_publication WHERE pubname = $1",
            &[&s.publication],
        )
        .await?;
    match publication {
        Some(row) => {
            let all: bool = row.get(0);
            let published: Vec<String> = client
                .query(
                    "SELECT schemaname || '.' || tablename FROM pg_publication_tables \
                     WHERE pubname = $1 ORDER BY 1",
                    &[&s.publication],
                )
                .await?
                .iter()
                .map(|row| row.get(0))
                .collect();
            report = report.fact(
                "publication",
                format!(
                    "{} ({})",
                    s.publication,
                    if all {
                        "all tables".to_string()
                    } else {
                        format!("{} tables", published.len())
                    }
                ),
            );
            for table in &s.tables {
                if !all && !published.contains(table) {
                    report = report.fail(format!(
                        "Table {table} is not in publication {}.",
                        s.publication
                    ));
                }
            }
        }
        None if s.create_slot => {
            report = report.warn(format!(
                "Publication {} does not exist; the stream's first start makes it.",
                s.publication
            ));
        }
        None => {
            report = report.fail(format!(
                "Publication {} does not exist and create_slot is off.",
                s.publication
            ));
        }
    }
    Ok(report)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn value(type_oid: u32, text: &str) -> String {
        let mut out = Vec::new();
        write_value(&mut out, type_oid, text.as_bytes());
        String::from_utf8(out).unwrap()
    }

    #[test]
    fn values_keep_their_types_and_digits() {
        assert_eq!(value(16, "t"), "true");
        assert_eq!(value(20, "9223372036854775807"), "9223372036854775807");
        assert_eq!(
            value(1700, "12345678901234567890.123456789"),
            "12345678901234567890.123456789"
        );
        assert_eq!(value(1700, "NaN"), "\"NaN\"");
        assert_eq!(value(701, "-Infinity"), "\"-Infinity\"");
        assert_eq!(value(701, "1e+20"), "1e+20");
        assert_eq!(value(3802, "{\"k\": [1, null]}"), "{\"k\": [1, null]}");
        assert_eq!(value(17, "\\x00ff"), "\"AP8=\"");
        assert_eq!(value(25, "it's \"one\"\n"), "\"it's \\\"one\\\"\\n\"");
        assert_eq!(
            value(1184, "2024-01-01 12:00:00.123456+00"),
            "\"2024-01-01T12:00:00.123456+00:00\""
        );
        assert_eq!(
            value(1114, "2024-01-01 12:00:00"),
            "\"2024-01-01T12:00:00\""
        );
        assert_eq!(value(1184, "infinity"), "\"infinity\"");
        assert_eq!(value(2950, "0000-0009"), "\"0000-0009\"");
    }

    #[test]
    fn arrays_become_json_arrays() {
        assert_eq!(
            value(1009, "{a,\"b c\",NULL,\"NULL\"}"),
            "[\"a\",\"b c\",null,\"NULL\"]"
        );
        assert_eq!(value(1007, "{{1,2},{3,NULL}}"), "[[1,2],[3,null]]");
        assert_eq!(value(1007, "[0:1]={1,2}"), "[1,2]");
        assert_eq!(value(1007, "{}"), "[]");
        assert_eq!(
            value(1009, "{\"a\\\"b\",\"c\\\\d\"}"),
            "[\"a\\\"b\",\"c\\\\d\"]"
        );
        assert_eq!(value(3807, "{\"{\\\"a\\\": 1}\"}"), "[{\"a\": 1}]");
        assert_eq!(value(1000, "{t,f}"), "[true,false]");
        // Not an array PostgreSQL writes: kept as text.
        assert_eq!(value(1007, "{1,2"), "\"{1,2\"");
    }

    #[test]
    fn commit_times_are_iso_in_utc() {
        assert_eq!(commit_time(0), "2000-01-01T00:00:00.000000+00:00");
        assert_eq!(commit_time(1_500_000), "2000-01-01T00:00:01.500000+00:00");
    }

    #[test]
    fn settings_follow_the_python_source() {
        let settings = Settings::new(&serde_json::json!({
            "host": "db", "database": "app", "user": "me",
            "tables": "orders, sales.items", "start_lsn": "0/16B3748",
        }))
        .unwrap();
        assert_eq!(settings.tables, ["public.orders", "sales.items"]);
        assert_eq!(
            (settings.slot.as_str(), settings.publication.as_str()),
            ("mage_slot", "mage_pub")
        );
        assert_eq!(settings.start_lsn, 0x16B3748);
        assert!(settings.create_slot);
        assert!(Settings::new(&serde_json::json!({"host": "db", "database": "app"})).is_err());
        assert!(
            Settings::new(&serde_json::json!({
                "host": "db", "database": "app", "user": "me", "start_lsn": "nope",
            }))
            .is_err()
        );
    }

    #[test]
    fn tuples_read_nulls_unchanged_values_and_text() {
        let mut payload = vec![0, 3, b'n', b'u', b't', 0, 0, 0, 2];
        payload.extend_from_slice(b"hi");
        let cells = Reader::new(&payload).tuple().unwrap();
        assert!(matches!(cells[0], Cell::Null));
        assert!(matches!(cells[1], Cell::Unchanged));
        assert!(matches!(&cells[2], Cell::Text(t) if t.as_ref() == b"hi"));
        assert!(Reader::new(&[0, 1, b't', 0, 0, 0, 9]).tuple().is_err());
    }

    /// Every sink took the batch.
    async fn acknowledge(source: &mut PgCdcSource, meta: &BatchMeta) {
        let commits = [Commit {
            partition: PARTITION,
            epoch: meta.id.epoch,
            position: meta.last.clone(),
        }];
        assert_eq!(source.commit(&commits).await, CommitOutcome::Committed);
    }

    /// Drops a test's slot once its walsender has let it go: a closed source's walsender ends
    /// a moment after, and dropping an active slot fails.
    async fn drop_slot(admin: &tokio_postgres::Client, slot: &str) {
        let until = Instant::now() + Duration::from_secs(15);
        loop {
            let active: Option<bool> = admin
                .query_opt(
                    "SELECT active FROM pg_replication_slots WHERE slot_name = $1",
                    &[&slot],
                )
                .await
                .unwrap()
                .map(|row| row.get(0));
            if active != Some(true) || Instant::now() > until {
                break;
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        admin
            .execute("SELECT pg_drop_replication_slot($1)", &[&slot])
            .await
            .unwrap();
    }

    #[derive(Default)]
    struct Copied(std::sync::Mutex<Option<Vec<String>>>);

    impl CopyRecord for Copied {
        fn done(&self, _slot: &str) -> Result<Option<Vec<String>>, ConnectorError> {
            Ok(self.0.lock().unwrap().clone())
        }

        fn mark_done(&self, _slot: &str, tables: &[String]) -> Result<(), ConnectorError> {
            *self.0.lock().unwrap() = Some(tables.to_vec());
            Ok(())
        }

        fn forget(&self, _slot: &str) -> Result<(), ConnectorError> {
            *self.0.lock().unwrap() = None;
            Ok(())
        }
    }

    /// Messages as (operation, table, id, v), acknowledged, until `until` holds of them or 30
    /// seconds went by.
    async fn read_until(
        source: &mut PgCdcSource,
        until: impl Fn(&[(String, String, i64, String)]) -> bool,
    ) -> Vec<(String, String, i64, String)> {
        let mut found = Vec::new();
        let deadline = Instant::now() + Duration::from_secs(30);
        while !until(&found) && Instant::now() < deadline {
            if let SourceEvent::Batch { batch, meta } = source.next_event().await.unwrap() {
                for envelope in mage_stream_ports::read_envelope(&batch).unwrap() {
                    let m: Value = serde_json::from_slice(&envelope.value).unwrap();
                    found.push((
                        m["_mage_operation"].as_str().unwrap().to_string(),
                        m["_mage_table"].as_str().unwrap().to_string(),
                        m["id"].as_i64().unwrap(),
                        m["v"].as_str().unwrap_or_default().to_string(),
                    ));
                }
                acknowledge(source, &meta).await;
            }
        }
        found
    }

    /// I-596: a table added to `tables` after the publication was made got no changes. It is
    /// added to the publication, copied, then followed; the tables copied before are not.
    #[tokio::test]
    async fn a_table_named_later_is_published_copied_then_followed() {
        let Some(mut config) = crate::history::tests::server() else {
            eprintln!("MAGE_TEST_POSTGRES_URL is not set: skipped");
            return;
        };
        let id = std::process::id();
        let (first, added) = (format!("cdc_first_{id}"), format!("cdc_added_{id}"));
        let slot = format!("cdc_added_{id}");
        config["tables"] = serde_json::json!([format!("public.{first}")]);
        config["replication_slot"] = slot.clone().into();
        config["publication_name"] = slot.clone().into();
        config["snapshot"] = "initial".into();
        let admin = plain_client(&Settings::new(&config).unwrap(), "test")
            .await
            .unwrap();
        let wal_level: String = admin.query_one("SHOW wal_level", &[]).await.unwrap().get(0);
        if wal_level != "logical" {
            eprintln!("the test server's wal_level is {wal_level}, not logical: skipped");
            return;
        }
        admin
            .batch_execute(&format!(
                "DROP TABLE IF EXISTS {first}, {added}; \
                 CREATE TABLE {first} (id integer PRIMARY KEY, v text); \
                 CREATE TABLE {added} (id integer PRIMARY KEY, v text); \
                 INSERT INTO {first} VALUES (1, 'tea'), (2, 'cake'); \
                 INSERT INTO {added} VALUES (10, 'old'), (11, 'kept')"
            ))
            .await
            .unwrap();
        let limits = BatchLimits {
            max_records: 100,
            max_bytes: 1 << 20,
            max_wait: Duration::from_millis(200),
        };
        let record = Arc::new(Copied::default());
        let start = |config: &Value| {
            PgCdcSource::new(config, limits)
                .unwrap()
                .with_copy_record(record.clone())
        };
        let row = |op: &str, table: &str, id: i64, v: &str| {
            (op.to_string(), table.to_string(), id, v.to_string())
        };
        let mut source = start(&config);
        source.next_event().await.unwrap();
        let copied = read_until(&mut source, |f| f.len() >= 2).await;
        assert_eq!(copied.len(), 2, "{copied:?}");
        admin
            .batch_execute(&format!("INSERT INTO {first} VALUES (3, 'pie')"))
            .await
            .unwrap();
        let changed = read_until(&mut source, |f| !f.is_empty()).await;
        assert_eq!(changed, [row("insert", &first, 3, "pie")]);
        source.close().await;
        assert_eq!(
            record.0.lock().unwrap().clone(),
            Some(vec![format!("public.{first}")])
        );

        // While it is stopped, both tables change; then the added table is named.
        admin
            .batch_execute(&format!(
                "UPDATE {added} SET v = 'changed' WHERE id = 10; \
                 INSERT INTO {added} VALUES (12, 'new'); \
                 UPDATE {first} SET v = 'green tea' WHERE id = 1"
            ))
            .await
            .unwrap();
        config["tables"] =
            serde_json::json!([format!("public.{first}"), format!("public.{added}")]);
        let mut restarted = start(&config);
        restarted.next_event().await.unwrap();
        let copying: Vec<String> = restarted
            .copy_tables
            .iter()
            .map(|t| t.table.clone())
            .collect();
        assert_eq!(copying, [format!("public.{added}")]);
        let found = read_until(&mut restarted, |f| {
            f.contains(&row("update", &first, 1, "green tea"))
        })
        .await;
        // The added table as it is now (in the heap's order), then the changes since the
        // slot's position.
        let mut copied = found[..3].to_vec();
        copied.sort_by_key(|r| r.2);
        assert_eq!(
            copied,
            [
                row("snapshot", &added, 10, "changed"),
                row("snapshot", &added, 11, "kept"),
                row("snapshot", &added, 12, "new"),
            ],
            "{found:?}"
        );
        assert!(
            found.contains(&row("update", &first, 1, "green tea")),
            "{found:?}"
        );
        // Its changes come now.
        admin
            .batch_execute(&format!("UPDATE {added} SET v = 'later' WHERE id = 11"))
            .await
            .unwrap();
        let later = read_until(&mut restarted, |f| !f.is_empty()).await;
        assert_eq!(later, [row("update", &added, 11, "later")]);
        restarted.close().await;
        assert_eq!(
            record.0.lock().unwrap().clone(),
            Some(vec![format!("public.{added}"), format!("public.{first}")])
        );

        // The next start copies nothing.
        let mut again = start(&config);
        again.next_event().await.unwrap();
        assert!(again.copy.is_none());
        again.close().await;

        // A publication the stream does not make is not changed: the stream says what to run.
        let other = format!("cdc_other_{id}");
        admin
            .batch_execute(&format!("CREATE TABLE {other} (id integer PRIMARY KEY)"))
            .await
            .unwrap();
        config["tables"] =
            serde_json::json!([format!("public.{first}"), format!("public.{other}")]);
        config["create_slot"] = false.into();
        let mut refused = start(&config);
        let error = refused.next_event().await.unwrap_err();
        assert!(
            error.message.contains(&format!(
                r#"run ALTER PUBLICATION "{slot}" ADD TABLE "public"."{other}""#
            )),
            "{}",
            error.message
        );
        drop_slot(&admin, &slot).await;
        admin
            .batch_execute(&format!(
                "DROP PUBLICATION {slot}; DROP TABLE {first}, {added}, {other}"
            ))
            .await
            .unwrap();
    }

    /// I-611: a table taken out of `tables` gets no changes, yet still counted as copied, so
    /// naming it again never copied it and the changes made while it was out were lost.
    #[tokio::test]
    async fn a_table_taken_out_and_named_again_is_copied_again() {
        let Some(mut config) = crate::history::tests::server() else {
            eprintln!("MAGE_TEST_POSTGRES_URL is not set: skipped");
            return;
        };
        let id = std::process::id();
        let (kept, out) = (format!("cdc_kept_{id}"), format!("cdc_out_{id}"));
        let slot = format!("cdc_out_{id}");
        let both = serde_json::json!([format!("public.{kept}"), format!("public.{out}")]);
        config["tables"] = both.clone();
        config["replication_slot"] = slot.clone().into();
        config["publication_name"] = slot.clone().into();
        config["snapshot"] = "initial".into();
        let admin = plain_client(&Settings::new(&config).unwrap(), "test")
            .await
            .unwrap();
        let wal_level: String = admin.query_one("SHOW wal_level", &[]).await.unwrap().get(0);
        if wal_level != "logical" {
            eprintln!("the test server's wal_level is {wal_level}, not logical: skipped");
            return;
        }
        admin
            .batch_execute(&format!(
                "DROP TABLE IF EXISTS {kept}, {out}; \
                 CREATE TABLE {kept} (id integer PRIMARY KEY, v text); \
                 CREATE TABLE {out} (id integer PRIMARY KEY, v text); \
                 INSERT INTO {kept} VALUES (1, 'a'); INSERT INTO {out} VALUES (10, 'b')"
            ))
            .await
            .unwrap();
        let limits = BatchLimits {
            max_records: 100,
            max_bytes: 1 << 20,
            max_wait: Duration::from_millis(200),
        };
        let record = Arc::new(Copied::default());
        let start = |config: &Value| {
            PgCdcSource::new(config, limits)
                .unwrap()
                .with_copy_record(record.clone())
        };
        let row = |op: &str, table: &str, id: i64, v: &str| {
            (op.to_string(), table.to_string(), id, v.to_string())
        };
        let mut source = start(&config);
        source.next_event().await.unwrap();
        assert_eq!(read_until(&mut source, |f| f.len() >= 2).await.len(), 2);
        admin
            .batch_execute(&format!("INSERT INTO {kept} VALUES (2, 'c')"))
            .await
            .unwrap();
        read_until(&mut source, |f| !f.is_empty()).await;
        source.close().await;

        // Taken out: the record keeps the other table, and its changes are not read.
        config["tables"] = serde_json::json!([format!("public.{kept}")]);
        let mut without = start(&config);
        without.next_event().await.unwrap();
        assert!(without.copy.is_none());
        assert_eq!(
            record.0.lock().unwrap().clone(),
            Some(vec![format!("public.{kept}")])
        );
        admin
            .batch_execute(&format!(
                "UPDATE {out} SET v = 'while out' WHERE id = 10; INSERT INTO {kept} VALUES (3, 'd')"
            ))
            .await
            .unwrap();
        let found = read_until(&mut without, |f| !f.is_empty()).await;
        assert_eq!(found, [row("insert", &kept, 3, "d")]);
        without.close().await;

        // Named again: copied again, as it is now.
        config["tables"] = both;
        let mut again = start(&config);
        again.next_event().await.unwrap();
        let copying: Vec<String> = again.copy_tables.iter().map(|t| t.table.clone()).collect();
        assert_eq!(copying, [format!("public.{out}")]);
        let copied = read_until(&mut again, |f| !f.is_empty()).await;
        assert_eq!(copied, [row("snapshot", &out, 10, "while out")]);
        again.close().await;

        // Every table recorded taken out: the record goes, and the next start copies what
        // is named.
        config["tables"] = serde_json::json!([format!("public.{out}")]);
        let only_out = start(&config);
        *record.0.lock().unwrap() = Some(vec![format!("public.{kept}")]);
        only_out
            .forget_unread(&[format!("public.{out}")], false)
            .unwrap();
        assert_eq!(record.0.lock().unwrap().clone(), None);
        drop(only_out);
        drop_slot(&admin, &slot).await;
        admin
            .batch_execute(&format!(
                "DROP PUBLICATION {slot}; DROP TABLE {kept}, {out}"
            ))
            .await
            .unwrap();
    }

    /// A publication the user keeps, listing its tables: a table added to it is copied at
    /// the next start (its rows before were never in the log the stream reads), one taken out
    /// and added again is copied again. FOR ALL TABLES copies nothing new: a table made later
    /// comes through the log from its start.
    #[tokio::test]
    async fn a_listing_publication_copies_the_tables_added_to_it() {
        let Some(mut config) = crate::history::tests::server() else {
            eprintln!("MAGE_TEST_POSTGRES_URL is not set: skipped");
            return;
        };
        let id = std::process::id();
        let (first, later) = (format!("cdc_pub_first_{id}"), format!("cdc_pub_later_{id}"));
        let slot = format!("cdc_pub_{id}");
        config["replication_slot"] = slot.clone().into();
        config["publication_name"] = slot.clone().into();
        config["snapshot"] = "initial".into();
        config["create_slot"] = false.into();
        let admin = plain_client(&Settings::new(&config).unwrap(), "test")
            .await
            .unwrap();
        let wal_level: String = admin.query_one("SHOW wal_level", &[]).await.unwrap().get(0);
        if wal_level != "logical" {
            eprintln!("the test server's wal_level is {wal_level}, not logical: skipped");
            return;
        }
        admin
            .batch_execute(&format!(
                "DROP TABLE IF EXISTS {first}, {later}; \
                 CREATE TABLE {first} (id integer PRIMARY KEY, v text); \
                 CREATE TABLE {later} (id integer PRIMARY KEY, v text); \
                 INSERT INTO {first} VALUES (1, 'a'); INSERT INTO {later} VALUES (20, 'old'); \
                 CREATE PUBLICATION {slot} FOR TABLE {first}"
            ))
            .await
            .unwrap();
        admin
            .query(
                "SELECT pg_create_logical_replication_slot($1, 'pgoutput')",
                &[&slot],
            )
            .await
            .unwrap();
        let limits = BatchLimits {
            max_records: 100,
            max_bytes: 1 << 20,
            max_wait: Duration::from_millis(200),
        };
        let record = Arc::new(Copied::default());
        let start = || {
            PgCdcSource::new(&config, limits)
                .unwrap()
                .with_copy_record(record.clone())
        };
        let row = |op: &str, table: &str, id: i64, v: &str| {
            (op.to_string(), table.to_string(), id, v.to_string())
        };
        let mut source = start();
        source.next_event().await.unwrap();
        assert_eq!(
            read_until(&mut source, |f| !f.is_empty()).await,
            [row("snapshot", &first, 1, "a")]
        );
        source.close().await;
        assert_eq!(
            record.0.lock().unwrap().clone(),
            Some(vec![format!("public.{first}")])
        );

        // Added to the publication with a row it had before: copied at the next start.
        admin
            .batch_execute(&format!("ALTER PUBLICATION {slot} ADD TABLE {later}"))
            .await
            .unwrap();
        let mut added = start();
        added.next_event().await.unwrap();
        let copying: Vec<String> = added.copy_tables.iter().map(|t| t.table.clone()).collect();
        assert_eq!(copying, [format!("public.{later}")]);
        assert_eq!(
            read_until(&mut added, |f| !f.is_empty()).await,
            [row("snapshot", &later, 20, "old")]
        );
        added.close().await;

        // Out of the publication, changed, added again: copied again as it is.
        admin
            .batch_execute(&format!("ALTER PUBLICATION {slot} DROP TABLE {later}"))
            .await
            .unwrap();
        let mut without = start();
        without.next_event().await.unwrap();
        assert!(without.copy.is_none());
        without.close().await;
        assert_eq!(
            record.0.lock().unwrap().clone(),
            Some(vec![format!("public.{first}")])
        );
        admin
            .batch_execute(&format!(
                "UPDATE {later} SET v = 'while out' WHERE id = 20; \
                 ALTER PUBLICATION {slot} ADD TABLE {later}"
            ))
            .await
            .unwrap();
        let mut again = start();
        again.next_event().await.unwrap();
        assert_eq!(
            read_until(&mut again, |f| !f.is_empty()).await,
            [row("snapshot", &later, 20, "while out")]
        );
        again.close().await;

        // FOR ALL TABLES: nothing new is copied, and nothing is forgotten.
        let all = start();
        let tables = [format!("public.{first}"), format!("public.{later}")];
        assert!(all.to_copy(&tables, true).unwrap().is_empty());
        *record.0.lock().unwrap() = Some(vec![format!("public.{first}")]);
        all.forget_unread(&tables[1..], true).unwrap();
        assert_eq!(
            record.0.lock().unwrap().clone(),
            Some(vec![format!("public.{first}")])
        );
        drop(all);
        drop_slot(&admin, &slot).await;
        admin
            .batch_execute(&format!(
                "DROP PUBLICATION {slot}; DROP TABLE {first}, {later}"
            ))
            .await
            .unwrap();
    }

    /// A named table renamed while the stream runs stays in the publication; its changes come
    /// under the new name, which the stream does not read: it says so, once.
    #[tokio::test]
    async fn a_renamed_table_is_named_in_a_warning() {
        let Some(mut config) = crate::history::tests::server() else {
            eprintln!("MAGE_TEST_POSTGRES_URL is not set: skipped");
            return;
        };
        let id = std::process::id();
        let (table, moved) = (format!("cdc_renamed_{id}"), format!("cdc_moved_{id}"));
        let slot = format!("cdc_renamed_{id}");
        config["tables"] = serde_json::json!([format!("public.{table}")]);
        config["replication_slot"] = slot.clone().into();
        config["publication_name"] = slot.clone().into();
        let admin = plain_client(&Settings::new(&config).unwrap(), "test")
            .await
            .unwrap();
        let wal_level: String = admin.query_one("SHOW wal_level", &[]).await.unwrap().get(0);
        if wal_level != "logical" {
            eprintln!("the test server's wal_level is {wal_level}, not logical: skipped");
            return;
        }
        admin
            .batch_execute(&format!(
                "DROP TABLE IF EXISTS {table}, {moved}; \
                 CREATE TABLE {table} (id integer PRIMARY KEY, v text); \
                 INSERT INTO {table} VALUES (1, 'a')"
            ))
            .await
            .unwrap();
        let limits = BatchLimits {
            max_records: 100,
            max_bytes: 1 << 20,
            max_wait: Duration::from_millis(200),
        };
        let mut source = PgCdcSource::new(&config, limits).unwrap();
        source.next_event().await.unwrap();
        admin
            .batch_execute(&format!(
                "ALTER TABLE {table} RENAME TO {moved}; UPDATE {moved} SET v = 'b' WHERE id = 1"
            ))
            .await
            .unwrap();
        let until = Instant::now() + Duration::from_secs(15);
        while source.renamed.is_empty() && Instant::now() < until {
            if let SourceEvent::Batch { meta, .. } = source.next_event().await.unwrap() {
                acknowledge(&mut source, &meta).await;
            }
        }
        assert_eq!(
            source.renamed.values().cloned().collect::<Vec<_>>(),
            [format!("public.{moved}")]
        );
        source.close().await;
        // Started again with the old name: the stream stops and says so.
        let error = PgCdcSource::new(&config, limits)
            .unwrap()
            .next_event()
            .await
            .unwrap_err();
        assert!(
            error.message.contains("(renamed or dropped?)"),
            "{}",
            error.message
        );
        drop_slot(&admin, &slot).await;
        admin
            .batch_execute(&format!("DROP PUBLICATION {slot}; DROP TABLE {moved}"))
            .await
            .unwrap();
    }

    #[tokio::test]
    async fn the_initial_copy_lags_by_the_rows_left_then_the_source_is_caught_up() {
        let Some(mut config) = crate::history::tests::server() else {
            eprintln!("MAGE_TEST_POSTGRES_URL is not set: skipped");
            return;
        };
        let id = std::process::id();
        let table = format!("cdc_copy_lag_{id}");
        let second = format!("cdc_copy_lag_second_{id}");
        config["tables"] =
            serde_json::json!([format!("public.{table}"), format!("public.{second}")]);
        config["replication_slot"] = format!("cdc_copy_lag_{id}").into();
        config["publication_name"] = format!("cdc_copy_lag_{id}").into();
        config["snapshot"] = "initial".into();
        let admin = plain_client(&Settings::new(&config).unwrap(), "test")
            .await
            .unwrap();
        let wal_level: String = admin.query_one("SHOW wal_level", &[]).await.unwrap().get(0);
        if wal_level != "logical" {
            eprintln!("the test server's wal_level is {wal_level}, not logical: skipped");
            return;
        }
        admin
            .batch_execute(&format!(
                "DROP TABLE IF EXISTS {table}; \
                 CREATE TABLE {table} (id integer PRIMARY KEY, v text); \
                 INSERT INTO {table} SELECT n, 'row ' || n FROM generate_series(1, 1200) n; \
                 DROP TABLE IF EXISTS {second}; \
                 CREATE TABLE {second} (id integer PRIMARY KEY); \
                 INSERT INTO {second} SELECT n FROM generate_series(1, 300) n; \
                 ANALYZE {table}; ANALYZE {second}"
            ))
            .await
            .unwrap();
        // Batches end at the first table's last row: it is done while the second's rows wait
        // for the sinks.
        let limits = BatchLimits {
            max_records: 400,
            max_bytes: 1 << 20,
            max_wait: Duration::from_millis(200),
        };
        let mut source = PgCdcSource::new(&config, limits).unwrap();

        source.next_event().await.unwrap();
        assert_eq!(source.lag(), BTreeMap::from([(0, 1500)]));
        let progress = source.copy_progress();
        assert_eq!(
            progress
                .iter()
                .map(|t| (t.table.as_str(), t.estimate))
                .collect::<Vec<_>>(),
            [
                (format!("public.{table}").as_str(), Some(1200)),
                (format!("public.{second}").as_str(), Some(300)),
            ]
        );
        let mut copied = 0;
        let mut lags = Vec::new();
        let mut done = Vec::new();
        for _ in 0..100 {
            if source.copy.is_none() {
                break;
            }
            if let SourceEvent::Batch { meta, .. } = source.next_event().await.unwrap() {
                copied += meta.records;
                lags.push(source.lag().get(&0).copied().unwrap_or(0));
                for acknowledged in [false, true] {
                    if acknowledged {
                        acknowledge(&mut source, &meta).await;
                    }
                    let progress = source.copy_progress();
                    done.push((progress[0].done, progress[1].done));
                }
            }
        }
        assert_eq!(copied, 1500);
        // It falls as rows are copied, and the changes that follow have no estimate.
        assert!(lags.windows(2).all(|w| w[0] >= w[1]), "{lags:?}");
        assert!(lags[0] < 1500, "{lags:?}");
        assert!(source.lag().is_empty());
        // A table is done once its rows are all read and acknowledged, in order.
        assert!(done.contains(&(true, false)), "{done:?}");
        assert!(!done.contains(&(false, true)), "{done:?}");
        let progress = source.copy_progress();
        assert_eq!(
            progress
                .iter()
                .map(|t| (t.copied, t.done))
                .collect::<Vec<_>>(),
            [(1200, true), (300, true)]
        );

        // Nothing more to read and everything acknowledged: caught up through about now.
        let until = Instant::now() + Duration::from_secs(15);
        while source.caught_up().is_none() && Instant::now() < until {
            if let SourceEvent::Batch { meta, .. } = source.next_event().await.unwrap() {
                acknowledge(&mut source, &meta).await;
            }
        }
        let now = chrono::Utc::now().timestamp_micros();
        let through = source.caught_up().expect("caught up within 15 s");
        assert!(
            through <= now && through > now - 20_000_000,
            "{through} {now}"
        );

        source.close().await;
        drop_slot(&admin, &format!("cdc_copy_lag_{id}")).await;
        admin
            .batch_execute(&format!(
                "DROP PUBLICATION cdc_copy_lag_{id}; DROP TABLE {table}, {second}"
            ))
            .await
            .unwrap();
    }
}
