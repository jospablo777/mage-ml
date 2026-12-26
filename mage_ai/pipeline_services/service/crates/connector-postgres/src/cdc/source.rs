//! The PostgreSQL CDC source: replication, positions, the initial copy, and the Source the
//! engine drives.

use super::{
    AckKind, Arc, AssignmentEpoch, BTreeMap, BatchLimits, Batcher, BoxFuture, Bytes,
    CAUGHT_UP_MARGIN_MICROS, COPY_FETCH, Cell, Client, Column, Commit, CommitOutcome,
    ConnectorError, Copy, CopyProgress, CopyRecord, Cow, Duration, Envelope, HashMap, Instant,
    LOST_LOG_EVERY, PARTITION, POSTGRES_EPOCH_MICROS, PROBE_EVERY, PROBE_TIMEOUT, PartitionId,
    Position, Reader, Relation, Replicated, Replication, STATUS_EVERY, Settings,
    SimpleQueryMessage, Source, SourceCapabilities, SourceEvent, TableCopy, Value, classify,
    commit_time, copy_tables, identifier, parse_lsn, plain_client, qualified, replication_silence,
    same, write_value,
};

pub struct PgCdcSource {
    pub(crate) settings: Settings,
    pub(crate) connection: Option<Replication>,
    pub(crate) client: Option<Client>,
    pub(crate) relations: HashMap<u32, Relation>,
    pub(crate) epoch: u64,
    /// Messages handed over, which numbers their positions.
    pub(crate) delivered: u64,
    /// The last position every sink took.
    pub(crate) committed: u64,
    /// The end of each transaction whose last change is at the position.
    pub(crate) ends: BTreeMap<u64, u64>,
    /// The log through which everything was handled.
    pub(crate) confirmed: u64,
    pub(crate) reported: u64,
    pub(crate) last_status: Instant,
    /// When a lost connection was last logged.
    pub(crate) lost_logged: Option<Instant>,
    pub(crate) in_transaction: bool,
    pub(crate) commit_micros: i64,
    /// `,"_mage_commit_time":"..."` of the transaction being read.
    pub(crate) commit_time: Vec<u8>,
    pub(crate) batch: Batcher,
    pub(crate) paused: bool,
    pub(crate) broken: bool,
    pub(crate) warned_truncate: bool,
    /// The named tables by their ids, read at the start: a table renamed since stays in the
    /// publication, and its changes come under its new name.
    pub(crate) named_ids: HashMap<u32, String>,
    /// Named tables found renamed, by id, with their new names; each is warned of once.
    pub(crate) renamed: HashMap<u32, String>,
    pub(crate) copy: Option<Copy>,
    /// The initial copy's tables, from its start until the stream restarts.
    pub(crate) copy_tables: CopyProgress,
    /// The tables the last start read (those named, or the publication's).
    pub(crate) reading: Vec<String>,
    /// The last copied row's position, until the sinks took it.
    pub(crate) copy_last: Option<u64>,
    pub(crate) record: Option<Arc<dyn CopyRecord>>,
    /// The server's flushed log position and clock (Unix microseconds) when it was asked
    /// for a keepalive; a keepalive at or past it, with nothing left for the sinks, makes
    /// the clock the caught-up time.
    pub(crate) probe: Option<(u64, i64)>,
    pub(crate) probed_at: Instant,
    pub(crate) caught_up: Option<i64>,
    /// When the replication connection last sent anything, and whether a keepalive was
    /// asked for since ([`replication_silence`]).
    pub(crate) heard_at: Instant,
    pub(crate) asked_at: Option<Instant>,
    /// The publication and slot being made, in a task of their own. The engine drops a
    /// read when something else needs it first, and PostgreSQL finishes a slot only when
    /// the transactions running at the time end: a connect dropped meanwhile left the
    /// server making the slot, and the next connect read from it before it was consistent,
    /// so its first changes were lost (I-360). The next connect waits for the same task.
    pub(crate) preparing: Option<tokio::task::JoinHandle<Result<(), ConnectorError>>>,
    /// A change taken from the connection and not handled yet. Handling an update can wait
    /// for a query (values PostgreSQL left out); a read dropped there handles it at the
    /// next call instead of losing it.
    pub(crate) unhandled: Option<(u64, Bytes)>,
}

impl PgCdcSource {
    pub fn new(config: &Value, limits: BatchLimits) -> Result<PgCdcSource, ConnectorError> {
        Ok(PgCdcSource {
            settings: Settings::new(config)?,
            connection: None,
            client: None,
            relations: HashMap::new(),
            epoch: 0,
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
            batch: Batcher::offsets(limits, PARTITION),
            paused: false,
            broken: false,
            warned_truncate: false,
            named_ids: HashMap::new(),
            renamed: HashMap::new(),
            copy: None,
            copy_tables: CopyProgress::default(),
            reading: Vec::new(),
            copy_last: None,
            record: None,
            probe: None,
            probed_at: Instant::now(),
            caught_up: None,
            heard_at: Instant::now(),
            asked_at: None,
            preparing: None,
            unhandled: None,
        })
    }

    /// Where the initial copy's completion is kept; without one, `snapshot: initial` copies
    /// at every start.
    #[must_use]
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

    /// Creates the publication and the slot when they do not exist, on a connection of its
    /// own. A publication without tables is FOR ALL TABLES, which needs a superuser.
    async fn prepare(settings: Settings, label: String) -> Result<(), ConnectorError> {
        let client = plain_client(&settings, &label).await?;
        let s = &settings;
        let found = client
            .query_opt(
                "SELECT 1 FROM pg_publication WHERE pubname = $1",
                &[&s.publication],
            )
            .await
            .map_err(|e| classify("reading publications", &e))?;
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
                if error.code().map(tokio_postgres::error::SqlState::code) != Some("42710") {
                    return Err(classify(
                        &format!("creating publication {}", s.publication),
                        &error,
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
            .map_err(|e| classify("reading replication slots", &e))?;
        if found.is_none() {
            let created = client
                .query(
                    "SELECT pg_create_logical_replication_slot($1, 'pgoutput')",
                    &[&s.slot],
                )
                .await;
            if let Err(error) = created
                && error.code().map(tokio_postgres::error::SqlState::code) != Some("42710")
            {
                return Err(classify(
                    &format!("creating replication slot {}", s.slot),
                    &error,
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
            .map_err(|e| classify("reading publications", &e))?;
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
            .map_err(|e| classify("reading the publication's tables", &e))?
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
            .map_err(|e| classify("reading the tables", &e))?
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
        mage_log::info(&format!(
            "PostgreSQL stream source on {}: added {} to publication {}",
            self.label(),
            names.join(", "),
            s.publication
        ));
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
            .map_err(|e| classify("reading the tables' ids", &e))?;
        Ok(rows
            .iter()
            .zip(&self.settings.tables)
            .filter_map(|(row, table)| {
                let id: Option<i64> = row.get(1);
                id.map(|id| (u32::try_from(id.max(0)).unwrap_or(u32::MAX), table.clone()))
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
            .map_err(|e| classify("reading the publication's tables", &e))?
            .iter()
            .map(|r| r.get(0))
            .collect();
        let all: bool = client
            .query_opt(
                "SELECT puballtables FROM pg_publication WHERE pubname = $1",
                &[&s.publication],
            )
            .await
            .map_err(|e| classify("reading the publication", &e))?
            .is_some_and(|row| row.get(0));
        Ok((tables, all))
    }

    /// What the copy reads at this start: every table until a copy was done, then the tables
    /// read since (named since, or added to a publication that lists its tables); their
    /// changes since the slot's position follow the copy, as the first copy's do.
    pub(crate) fn to_copy(
        &self,
        reading: &[String],
        all_tables: bool,
    ) -> Result<Vec<String>, ConnectorError> {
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
    pub(crate) fn forget_unread(
        &self,
        reading: &[String],
        all_tables: bool,
    ) -> Result<(), ConnectorError> {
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
        mage_log::info(&format!(
            "PostgreSQL stream source on {}: {} no longer read; copied again if read again",
            self.label(),
            dropped.join(", ")
        ));
        if kept.is_empty() {
            record.forget(&self.settings.slot)
        } else {
            record.mark_done(&self.settings.slot, &kept)
        }
    }

    async fn connect(&mut self) -> Result<SourceEvent, ConnectorError> {
        if self.settings.create_slot {
            let (settings, label) = (self.settings.clone(), self.label());
            let preparing = self
                .preparing
                .get_or_insert_with(|| tokio::spawn(Self::prepare(settings, label)));
            let prepared = preparing.await;
            self.preparing = None;
            prepared.map_err(|error| {
                ConnectorError::fatal(format!(
                    "PostgreSQL: making the publication and slot stopped: {error}"
                ))
            })??;
        }
        let client = self.client().await?;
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
                mage_log::info(&format!(
                    "PostgreSQL stream source on {}: {} named since the copy",
                    self.label(),
                    tables.join(", ")
                ));
            }
            let (copy, tables) = self.begin_copy(&client, tables).await?;
            self.copy = Some(copy);
            self.copy_tables = tables;
        }
        // The client last: a connect dropped before it is set starts over at the next call.
        if !copy {
            self.start_replication().await?;
        }
        self.client = Some(client);
        self.relations.clear();
        self.in_transaction = false;
        self.committed = self.delivered;
        self.last_status = Instant::now();
        self.heard_at = Instant::now();
        self.asked_at = None;
        self.broken = false;
        self.epoch += 1;
        self.batch.restart();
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
                false,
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
    ) -> Result<(Copy, CopyProgress), ConnectorError> {
        let s = &self.settings;
        let lsn: Option<String> = client
            .query_opt(
                "SELECT confirmed_flush_lsn::text FROM pg_replication_slots WHERE slot_name = $1",
                &[&s.slot],
            )
            .await
            .map_err(|e| classify("reading the replication slot", &e))?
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
        let progress = CopyProgress::new(
            tables
                .iter()
                .enumerate()
                .map(|(index, table)| (table.clone(), estimates.get(index).copied().flatten())),
        );
        let estimate = progress.estimate();
        mage_log::info(&format!(
            "PostgreSQL stream source on {}: copying {} table(s), about {estimate} rows, then \
             following their changes",
            self.label(),
            tables.len()
        ));
        let reader = self.client().await?;
        let (send, rows) = tokio::sync::mpsc::channel(COPY_FETCH * 2);
        let task = tokio::spawn(async move {
            if let Err(error) = copy_tables(&reader, &tables, lsn, &send).await {
                let _ = send.send(Err(error)).await;
            }
        });
        Ok((Copy { rows, task }, progress))
    }

    /// The next rows of the initial copy, as a batch when one is full or waited long
    /// enough; when the copy is done, the changes start.
    async fn copy_step(&mut self) -> Result<SourceEvent, ConnectorError> {
        loop {
            if self.batch.full() {
                return self.batch.take_or_idle(AssignmentEpoch(self.epoch));
            }
            let wait = self.batch.wait();
            let copy = self.copy.as_mut().expect("copying");
            match tokio::time::timeout(wait, copy.rows.recv()).await {
                Ok(Some(Ok((index, value)))) => {
                    self.copy_tables.row(index, self.delivered);
                    self.push(value);
                }
                Ok(Some(Err(error))) => {
                    self.copy = None;
                    return Err(error);
                }
                Ok(None) => {
                    let copied = self.copy_tables.finished(self.delivered);
                    self.copy = None;
                    mage_log::info(&format!(
                        "PostgreSQL stream source on {}: copied {copied} rows; following changes",
                        self.label()
                    ));
                    if self.committed < self.delivered {
                        self.copy_last = Some(self.delivered);
                    } else if let Some(record) = &self.record {
                        record.mark_done(&self.settings.slot, &self.recorded())?;
                    }
                    return self.batch.take_or_idle(AssignmentEpoch(self.epoch));
                }
                Err(_) => {
                    return self.batch.take_or_idle(AssignmentEpoch(self.epoch));
                }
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
            mage_log::warn(&format!(
                "PostgreSQL stream source on {}: {why}; connecting again",
                self.label()
            ));
            self.lost_logged = Some(Instant::now());
        }
        self.probe = None;
        self.unhandled = None;
        self.connection = None;
        self.copy = None;
        self.copy_last = None;
        self.client = None;
        self.batch.discard();
        self.ends.clear();
        SourceEvent::Revoking {
            partition: PARTITION,
            epoch: AssignmentEpoch(self.epoch),
            within: Duration::from_millis(0),
        }
    }

    /// Tells the server where the stream is when it is time to, or when it moved on.
    /// Nothing read is waiting for the sinks.
    fn settled(&self) -> bool {
        self.batch.is_empty() && self.committed == self.delivered && !self.in_transaction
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
        let Ok(Ok(row)) = tokio::time::timeout(
            PROBE_TIMEOUT,
            client.query_one(
                "SELECT pg_current_wal_flush_lsn()::text, \
                 (extract(epoch FROM clock_timestamp()) * 1000000)::bigint",
                &[],
            ),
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
            position: Some(position.cast_signed()),
            timestamp: Some((self.commit_micros + POSTGRES_EPOCH_MICROS) / 1000),
        };
        self.batch.push(&envelope, position);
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
                let count = usize::try_from(reader.i16()?).unwrap_or(0);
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
                    mage_log::warn(&format!(
                        "PostgreSQL stream source on {}: {named} was renamed to \
                         {full}; its changes are not read under the new name. Name {full} in \
                         tables: the next start copies it, then follows it.",
                        self.label()
                    ));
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
                mage_log::warn(&format!(
                    "PostgreSQL stream source on {}: TRUNCATE is not replicated; \
                         truncate the destination too.",
                    self.label()
                ));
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
            mage_log::warn(&format!(
                "unchanged large values of {}.{} are not in the log, and the table \
                 has no key to read them by; set REPLICA IDENTITY FULL.",
                relation.namespace, relation.name
            ));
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
            .map_err(|e| classify("reading unchanged values", &e))?;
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
                if let Some((start, payload)) = self.unhandled.clone() {
                    if let Err(error) = self.handle(start, payload).await {
                        if error.retryable {
                            return Ok(
                                self.lose(&format!("reading a change failed: {}", error.message))
                            );
                        }
                        return Err(error);
                    }
                    self.unhandled = None;
                    continue;
                }
                if self.batch.full() {
                    return self.batch.take_or_idle(AssignmentEpoch(self.epoch));
                }
                if let Err(error) = self.report(false).await {
                    return Ok(
                        self.lose(&format!("reporting the position failed: {}", error.message))
                    );
                }
                if self.paused {
                    tokio::time::sleep(Duration::from_millis(50)).await;
                    return self.batch.take_or_idle(AssignmentEpoch(self.epoch));
                }
                self.probe().await;
                let wait = self.batch.wait();
                let connection = self.connection.as_mut().expect("connected");
                let next = tokio::time::timeout(wait, connection.next()).await;
                if matches!(next, Ok(Ok(_))) {
                    self.heard_at = Instant::now();
                    self.asked_at = None;
                }
                match next {
                    Ok(Ok(Replicated::Data { start, payload })) => {
                        self.unhandled = Some((start, payload));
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
                    Err(_) => {
                        let silence = replication_silence();
                        let quiet = self.heard_at.elapsed();
                        if quiet >= silence {
                            return Ok(self.lose(&format!(
                                "the server sent nothing for {} s, not even the keepalive it \
                                 was asked for, so the connection is taken as lost",
                                quiet.as_secs()
                            )));
                        }
                        if quiet >= silence / 2 && self.asked_at.is_none() {
                            self.asked_at = Some(Instant::now());
                            if let Some(connection) = self.connection.as_mut()
                                && let Err(error) = connection.status_reply(self.confirmed).await
                            {
                                return Ok(self.lose(&format!(
                                    "asking the server for a keepalive failed: {}",
                                    error.message
                                )));
                            }
                        }
                        return self.batch.take_or_idle(AssignmentEpoch(self.epoch));
                    }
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
                let last = last.cast_unsigned();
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
        let left = self.copy_tables.left();
        BTreeMap::from([(PARTITION.0, left)])
    }

    fn copy_progress(&self) -> Vec<TableCopy> {
        self.copy_tables.progress(self.committed)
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
