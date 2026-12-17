//! The PostgreSQL Singer source's `LOG_BASED` streams (`sources/postgresql`
//! `load_data_from_logs` and `_after_load_data`): the changes of a table read from the
//! write-ahead log through the logical replication slot (`replication_slot`, `mage_slot`)
//! and publication (`publication_name`, `mage_pub`) with pgoutput, after the stream's `lsn`
//! bookmark.
//!
//! As the Python source: values cast as a full sync casts them ([`mage_singer::pgtext`]);
//! a delete is the old row (its key, or every column with REPLICA IDENTITY FULL) with
//! `_mage_deleted_at`; an update that changes the key is a delete of the old key, then the
//! new row; a large value an update left unchanged is taken from the old row or read from
//! the table by key; only the stream's table in the config's schema is read; the run
//! confirms only the bookmark's position to the server, so a failed destination loses
//! nothing; from PostgreSQL 14 a logical decoding message written when the run starts marks
//! where it stops (waiting up to an hour without a change while the server decodes what comes
//! before it), before that the run stops past the log's end or after
//! `logical_poll_total_seconds` (60) without a change.
//!
//! Different on purpose: the key is the stream's key properties (the replica identity's
//! columns when it has none): with REPLICA IDENTITY FULL every column is the identity, and
//! Python wrote every update as a delete and an insert; with REPLICA IDENTITY DEFAULT, an
//! update that changed the key took an unchanged large value from the old key's row, which
//! holds only the key, and wrote null over it: the value is read from the table; a TRUNCATE
//! is reported for the stream's table only; a lost connection continues after the last
//! change written.

use std::collections::HashMap;
use std::time::{Duration, Instant};

use mage_singer::destination::utc_now_text;
use mage_singer::pgtext::{caster, decode};
use mage_singer::source::{Log, RowLines, StreamPlan};
use mage_singer::{PyValue, SingerError};
use tokio_postgres::Client;
use tokio_postgres::types::Type;

use crate::replication::{Replicated, Replication, Target, identifier, parse_lsn};
use crate::singer::db_error;

/// The prefix of the message that marks where a run stops.
const MARKER_PREFIX: &str = "mage_cdc";
/// How long a run waits for its marker without a change: the server is decoding the changes
/// before it (`logical_poll_total_seconds`, when longer).
const MARKER_WAIT: Duration = Duration::from_secs(3600);

fn setting(config: &PyValue, key: &str) -> Option<String> {
    match config.get(key)? {
        PyValue::Null => None,
        PyValue::Str(s) if s.is_empty() => None,
        PyValue::Str(s) => Some(s.clone()),
        other => other.py_str(),
    }
}

fn env(key: &str) -> Option<String> {
    std::env::var(key).ok().filter(|v| !v.is_empty())
}

fn slot(config: &PyValue) -> String {
    setting(config, "replication_slot").unwrap_or_else(|| "mage_slot".into())
}

fn lost(error: mage_stream_ports::ConnectorError) -> SingerError {
    if error.retryable {
        SingerError::Retryable(error.message)
    } else {
        SingerError::Invalid(error.message)
    }
}

/// `_after_load_data`: the position the first read of the log starts after: the slot's
/// confirmed position (before every change it still holds), else the log's insert position,
/// less one (a change can start at either; WAL records are 8-byte aligned, so none starts
/// at the byte before).
pub(crate) async fn log_position(client: &Client, config: &PyValue) -> Result<u64, SingerError> {
    let slot = slot(config);
    let confirmed: Option<String> = client
        .query_opt(
            "SELECT confirmed_flush_lsn::text FROM pg_replication_slots WHERE slot_name = $1",
            &[&slot],
        )
        .await
        .map_err(|e| db_error("reading the replication slot", &e))?
        .and_then(|row| row.get(0));
    let position = match confirmed.as_deref().and_then(parse_lsn) {
        Some(lsn) => lsn,
        None => current_position(client).await?,
    };
    Ok(position.saturating_sub(1))
}

/// The log's insert position (`pg_current_wal_lsn` is the write position, which can be
/// before transactions committed with `synchronous_commit` off).
async fn current_position(client: &Client) -> Result<u64, SingerError> {
    let text: String = client
        .query_one("SELECT pg_current_wal_insert_lsn()::text", &[])
        .await
        .map_err(|e| db_error("reading the log position", &e))?
        .get(0);
    parse_lsn(&text).ok_or_else(|| SingerError::Invalid(format!("A log position {text}?")))
}

struct Column {
    name: String,
    type_oid: u32,
    is_key: bool,
}

struct Relation {
    namespace: String,
    name: String,
    columns: Vec<Column>,
}

/// A row of the log: the values of its columns, by name; a value the log left out (a
/// large value the change did not modify) is missing.
type Row = HashMap<String, PyValue>;

#[derive(Clone, Copy, PartialEq)]
enum Old {
    /// The old row's key only (REPLICA IDENTITY DEFAULT or an index); the other columns
    /// are nulls that stand for nothing.
    Key,
    /// The whole old row (REPLICA IDENTITY FULL).
    Full,
}

struct Reader<'a> {
    data: &'a [u8],
    at: usize,
}

fn malformed() -> SingerError {
    SingerError::Invalid("PostgreSQL sent a pgoutput message MageML cannot read.".into())
}

impl<'a> Reader<'a> {
    fn bytes(&mut self, n: usize) -> Result<&'a [u8], SingerError> {
        let end = self
            .at
            .checked_add(n)
            .filter(|e| *e <= self.data.len())
            .ok_or_else(malformed)?;
        let out = &self.data[self.at..end];
        self.at = end;
        Ok(out)
    }

    fn u8(&mut self) -> Result<u8, SingerError> {
        Ok(self.bytes(1)?[0])
    }

    fn u32(&mut self) -> Result<u32, SingerError> {
        Ok(u32::from_be_bytes(self.bytes(4)?.try_into().expect("4")))
    }

    fn i16(&mut self) -> Result<i16, SingerError> {
        Ok(i16::from_be_bytes(self.bytes(2)?.try_into().expect("2")))
    }

    fn string(&mut self) -> Result<String, SingerError> {
        let rest = &self.data[self.at..];
        let end = rest.iter().position(|b| *b == 0).ok_or_else(malformed)?;
        self.at += end + 1;
        String::from_utf8(rest[..end].to_vec()).map_err(|_| malformed())
    }

    /// A tuple's cells, as pgoutput sends them.
    fn tuple(&mut self) -> Result<Vec<Cell>, SingerError> {
        let count = usize::try_from(self.i16()?).unwrap_or(0);
        let mut cells = Vec::with_capacity(count);
        for _ in 0..count {
            cells.push(match self.u8()? {
                b'n' => Cell::Null,
                b'u' => Cell::Unchanged,
                b't' => {
                    let length = u32::from_be_bytes(self.bytes(4)?.try_into().expect("4"));
                    let text = self.bytes(length as usize)?;
                    Cell::Text(String::from_utf8(text.to_vec()).map_err(|_| malformed())?)
                }
                _ => return Err(malformed()),
            });
        }
        Ok(cells)
    }
}

/// A cell of a pgoutput tuple.
enum Cell {
    /// A large value (stored out of line) the change did not touch: it is not sent.
    Unchanged,
    Null,
    Text(String),
}

fn relation(body: &[u8]) -> Result<(u32, Relation), SingerError> {
    let mut reader = Reader { data: body, at: 0 };
    let id = reader.u32()?;
    let namespace = reader.string()?;
    let name = reader.string()?;
    let _identity = reader.u8()?;
    let count = usize::try_from(reader.i16()?).unwrap_or(0);
    let mut columns = Vec::with_capacity(count);
    for _ in 0..count {
        let flags = reader.u8()?;
        let name = reader.string()?;
        let type_oid = reader.u32()?;
        let _modifier = reader.bytes(4)?;
        columns.push(Column {
            name,
            type_oid,
            is_key: flags & 1 == 1,
        });
    }
    Ok((
        id,
        Relation {
            namespace,
            name,
            columns,
        },
    ))
}

/// `__values`: a tuple's values by column name, cast as a full sync casts them.
fn values(relation: &Relation, cells: Vec<Cell>, stream: &str) -> Result<Row, SingerError> {
    let mut row = Row::new();
    for (column, cell) in relation.columns.iter().zip(cells) {
        match cell {
            Cell::Unchanged => {}
            Cell::Null => {
                row.insert(column.name.clone(), PyValue::Null);
            }
            Cell::Text(text) => {
                let value = decode(caster(column.type_oid), &text).map_err(|e| {
                    SingerError::Invalid(format!(
                        "Stream {stream}, a change: column {}: {e}",
                        column.name
                    ))
                })?;
                row.insert(column.name.clone(), value);
            }
        }
    }
    Ok(row)
}

/// A change of the stream's table, decoded.
enum Change {
    Insert(Row),
    Update { old: Option<(Old, Row)>, new: Row },
    Delete(Option<(Old, Row)>),
}

/// The type names of key columns, for reading a row back by its key.
struct Types {
    names: HashMap<u32, String>,
}

impl Types {
    async fn name(&mut self, client: &Client, oid: u32) -> Result<String, SingerError> {
        if let Some(name) = self.names.get(&oid) {
            return Ok(name.clone());
        }
        let name: String = client
            .query_one("SELECT format_type($1::oid, NULL)", &[&oid])
            .await
            .map_err(|e| db_error("reading a column's type", &e))?
            .get(0);
        self.names.insert(oid, name.clone());
        Ok(name)
    }
}

/// `__read_values`: the values the log left out, unchanged, read from the table by key.
async fn read_back(
    client: &Client,
    types: &mut Types,
    relation: &Relation,
    keys: &[&Column],
    row: &Row,
    missing: &[&Column],
    log: Log<'_>,
) -> Result<Row, SingerError> {
    if keys.is_empty() {
        log(
            "WARNING",
            &format!(
                "Unchanged large values of {} are not in the log and the table has no primary \
                 key to read them by. Set REPLICA IDENTITY FULL.",
                relation.name
            ),
            PyValue::Dict(Vec::new()),
        );
        return Ok(Row::new());
    }
    let mut conditions = Vec::with_capacity(keys.len());
    let mut parameters: Vec<String> = Vec::with_capacity(keys.len());
    for (index, key) in keys.iter().enumerate() {
        let text = match row.get(&key.name) {
            Some(PyValue::Null) | None => return Ok(Row::new()),
            Some(PyValue::Str(text)) => text.clone(),
            Some(other) => other.py_str().unwrap_or_else(|| other.dumps()),
        };
        conditions.push(format!(
            "{} = CAST(${} AS {})",
            identifier(&key.name),
            index + 1,
            types.name(client, key.type_oid).await?
        ));
        parameters.push(text);
    }
    let query = format!(
        "SELECT {} FROM {}.{} WHERE {}",
        missing
            .iter()
            .map(|c| format!("{}::text", identifier(&c.name)))
            .collect::<Vec<_>>()
            .join(", "),
        identifier(&relation.namespace),
        identifier(&relation.name),
        conditions.join(" AND ")
    );
    let statement = client
        .prepare_typed(&query, &vec![Type::TEXT; parameters.len()])
        .await
        .map_err(|e| db_error("reading unchanged values", &e))?;
    let arguments: Vec<&(dyn tokio_postgres::types::ToSql + Sync)> = parameters
        .iter()
        .map(|p| p as &(dyn tokio_postgres::types::ToSql + Sync))
        .collect();
    let Some(found) = client
        .query_opt(&statement, &arguments)
        .await
        .map_err(|e| db_error("reading unchanged values", &e))?
    else {
        return Ok(Row::new());
    };
    let mut out = Row::new();
    for (index, column) in missing.iter().enumerate() {
        let text: Option<String> = found.get(index);
        let value = match text {
            None => PyValue::Null,
            Some(text) => decode(caster(column.type_oid), &text)
                .map_err(|e| SingerError::Invalid(format!("Column {}: {e}", column.name)))?,
        };
        out.insert(column.name.clone(), value);
    }
    Ok(out)
}

/// The settings of the replication connection: the config's, as the source's connection.
struct Connection {
    host: String,
    port: u16,
    database: String,
    user: String,
    password: Option<String>,
    sslmode: Option<String>,
    sslrootcert: Option<String>,
}

impl Connection {
    fn new(config: &PyValue) -> Result<Connection, SingerError> {
        let port = match setting(config, "port") {
            Some(p) => p
                .parse()
                .map_err(|_| SingerError::Invalid(format!("PostgreSQL port {p} is not a port.")))?,
            None => env("PGPORT").and_then(|p| p.parse().ok()).unwrap_or(5432),
        };
        Ok(Connection {
            host: setting(config, "host")
                .or_else(|| env("PGHOST"))
                .unwrap_or_else(|| "localhost".into()),
            port,
            database: setting(config, "database").unwrap_or_else(|| "postgres".into()),
            user: setting(config, "username")
                .or_else(|| env("PGUSER"))
                .unwrap_or_else(|| "postgres".into()),
            password: setting(config, "password").or_else(|| env("PGPASSWORD")),
            sslmode: setting(config, "sslmode").or_else(|| env("PGSSLMODE")),
            sslrootcert: setting(config, "sslrootcert").or_else(|| env("PGSSLROOTCERT")),
        })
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
            connect_timeout: Duration::from_secs(30),
        }
    }
}

/// `load_data_from_logs`: a row for each change of the stream's table after `after`.
pub(crate) async fn read_changes(
    client: &Client,
    config: &PyValue,
    stream: &StreamPlan,
    after: u64,
    rows: &mut RowLines<'_>,
    log: Log<'_>,
) -> Result<(), SingerError> {
    let schema = setting(config, "schema").unwrap_or_default();
    let slot = slot(config);
    let publication = setting(config, "publication_name").unwrap_or_else(|| "mage_pub".into());
    let poll = poll_total(config);
    let marker = mark_the_end(client).await?;
    let end = current_position(client).await?;
    // The stream's table, by its id: changes are matched by name, so after a rename the
    // stream read nothing, without a word, and its slot kept the server's log from then on.
    let mut table_id = table_oid(client, &schema, &stream.tap_stream_id).await?;
    let missing = table_id.is_none();
    log(
        "INFO",
        &format!(
            "Starting Logical Replication for {}({slot}): {after} -> {end}. poll_total_seconds: \
             {}",
            stream.tap_stream_id,
            poll.as_secs()
        ),
        PyValue::Dict(Vec::new()),
    );
    let connection = Connection::new(config)?;
    let mut replication = Replication::connect(&connection.target())
        .await
        .map_err(lost)?;
    replication
        .start(&slot, &publication, after, marker.is_some())
        .await
        .map_err(|e| {
            SingerError::Invalid(format!(
                "Unable to start replication with logical replication slot {slot}: {}",
                e.message
            ))
        })?;
    if after > 0 {
        replication.status(after).await.map_err(lost)?;
    }
    let mut relations: HashMap<u32, Relation> = HashMap::new();
    let mut types = Types {
        names: HashMap::new(),
    };
    let mut last_change = Instant::now();
    let mut said_waiting = Instant::now();
    let result = async {
        loop {
            let waited = last_change.elapsed();
            if waited > poll {
                // Before the marker the server still has changes to send: it decodes a
                // transaction whole before sending any of it, again for each connection. The
                // window stopped such a run with none read, and a transaction whose decoding
                // took longer than the window was never read by any run.
                if marker.is_some() && waited < MARKER_WAIT.max(poll) {
                    if said_waiting.elapsed() >= poll {
                        log(
                            "INFO",
                            &format!(
                                "Waiting {:.0} s for the server to send the changes up to \
                                 {end}: it decodes them first.",
                                waited.as_secs_f64()
                            ),
                            PyValue::Dict(Vec::new()),
                        );
                        said_waiting = Instant::now();
                    }
                } else {
                    let note = if marker.is_some() {
                        format!(
                            " before the server sent the changes up to {end}; the slot keeps \
                             them for the next run"
                        )
                    } else {
                        String::new()
                    };
                    log(
                        if marker.is_some() { "WARNING" } else { "INFO" },
                        &format!(
                            "Breaking after {:.1} seconds of polling with no data{note}",
                            waited.as_secs_f64()
                        ),
                        PyValue::Dict(Vec::new()),
                    );
                    return Ok(());
                }
            }
            let message =
                match tokio::time::timeout(Duration::from_secs(1), replication.next()).await {
                    Err(_) => continue,
                    Ok(message) => message.map_err(lost)?,
                };
            let (start, payload) = match message {
                Replicated::Keepalive { reply, .. } => {
                    if reply {
                        replication.status(after).await.map_err(lost)?;
                    }
                    continue;
                }
                Replicated::Data { start, payload } => (start, payload),
            };
            last_change = Instant::now();
            let Some((&kind, body)) = payload.split_first() else {
                continue;
            };
            if kind == b'M' {
                if let Some(marker) = &marker
                    && payload
                        .windows(marker.len())
                        .any(|w| w == marker.as_bytes())
                {
                    log(
                        "INFO",
                        &format!("Read the log up to {end}."),
                        PyValue::Dict(Vec::new()),
                    );
                    return Ok(());
                }
                continue;
            }
            if marker.is_none() && end > 0 && start > end {
                return Ok(());
            }
            let change = match kind {
                b'R' => {
                    let (id, relation) = relation(body)?;
                    let named =
                        relation.namespace == schema && relation.name == stream.tap_stream_id;
                    if named {
                        table_id = Some(id);
                    } else if table_id == Some(id) {
                        // Written up to the rename; the next run meets it again.
                        rows.write()?;
                        return Err(SingerError::Invalid(format!(
                            "Table {schema}.{} was renamed to {}.{} while its changes were \
                             read; the changes before the rename are written, none after it. \
                             Discover the source again and select the table by its new name \
                             (a new stream, copied in full), or rename it back. Until then the \
                             replication slot {slot} keeps the server's log.",
                            stream.tap_stream_id, relation.namespace, relation.name
                        )));
                    }
                    relations.insert(id, relation);
                    continue;
                }
                b'T' => {
                    warn_truncate(body, &relations, &schema, &stream.tap_stream_id, &mut *log)?;
                    continue;
                }
                b'I' | b'U' | b'D' if start > after => {
                    match change_of(kind, body, &relations, &schema, &stream.tap_stream_id)? {
                        Some(change) => change,
                        None => continue,
                    }
                }
                _ => continue,
            };
            let relation = relations
                .get(&u32::from_be_bytes(body[..4].try_into().expect("4")))
                .expect("read above");
            let changed = payloads(
                client,
                &mut types,
                relation,
                &stream.key_columns,
                change,
                &mut *log,
            )
            .await?;
            for (row, deleted) in changed {
                let mut record: Vec<PyValue> = stream
                    .columns
                    .iter()
                    .map(|c| row.get(c).cloned().unwrap_or(PyValue::Null))
                    .collect();
                record.push(if deleted {
                    PyValue::Str(utc_now_text())
                } else {
                    PyValue::Null
                });
                record.push(PyValue::Int(start.to_string()));
                rows.row(record)?;
            }
        }
    }
    .await;
    replication.close().await;
    result?;
    if missing {
        rows.write()?;
        return Err(SingerError::Invalid(format!(
            "Table {} is not in schema {schema}: it was renamed or dropped. Its changes up to \
             then are written. Take the stream out of the catalog, or discover the source again \
             and select the table by its new name; until then the replication slot {slot} keeps \
             the server's log.",
            stream.tap_stream_id
        )));
    }
    Ok(())
}

/// `logical_poll_total_seconds`: how long a run waits with nothing new before it stops.
fn poll_total(config: &PyValue) -> Duration {
    match config.get("logical_poll_total_seconds") {
        Some(PyValue::Int(n)) => n.parse::<u64>().ok().filter(|n| *n > 0),
        Some(PyValue::Float(f)) if *f > 0.0 => Some(mage_num::f64_to_u64(*f)),
        _ => None,
    }
    .map_or(Duration::from_secs(60), Duration::from_secs)
}

/// The marker the run stops at when it reads it: a logical message written now
/// (pgoutput sends messages from PostgreSQL 14; older servers get none).
async fn mark_the_end(client: &Client) -> Result<Option<String>, SingerError> {
    let version: i32 = client
        .query_one("SELECT current_setting('server_version_num')::int", &[])
        .await
        .map_err(|e| db_error("reading the server version", &e))?
        .get(0);
    if version < 140_000 {
        return Ok(None);
    }
    let marker = format!("mage-cdc-{}", marker_id());
    client
        .execute(
            "SELECT pg_logical_emit_message(false, $1, $2)",
            &[&MARKER_PREFIX, &marker],
        )
        .await
        .map_err(|e| db_error("marking where the run stops", &e))?;
    Ok(Some(marker))
}

/// The table's id (oid), when the schema has a table of that name.
async fn table_oid(client: &Client, schema: &str, table: &str) -> Result<Option<u32>, SingerError> {
    Ok(client
        .query_opt(
            "SELECT c.oid::bigint FROM pg_class c JOIN pg_namespace n ON n.oid = \
             c.relnamespace WHERE n.nspname = $1 AND c.relname = $2",
            &[&schema, &table],
        )
        .await
        .map_err(|e| db_error("looking up the stream's table", &e))?
        .map(|row| u32::try_from((row.get::<_, i64>(0)).max(0)).unwrap_or(u32::MAX)))
}

/// A TRUNCATE of the stream's table: said, since it is not replicated.
fn warn_truncate(
    body: &[u8],
    relations: &HashMap<u32, Relation>,
    schema: &str,
    table: &str,
    log: Log<'_>,
) -> Result<(), SingerError> {
    let mut reader = Reader { data: body, at: 0 };
    let count = reader.u32()?;
    let _options = reader.u8()?;
    for _ in 0..count {
        let id = reader.u32()?;
        if relations
            .get(&id)
            .is_some_and(|r| r.namespace == schema && r.name == table)
        {
            log(
                "WARNING",
                "TRUNCATE is not replicated; truncate the destination table too.",
                PyValue::Dict(Vec::new()),
            );
        }
    }
    Ok(())
}

/// An insert, update or delete of the stream's table, decoded; None for other tables.
fn change_of(
    kind: u8,
    body: &[u8],
    relations: &HashMap<u32, Relation>,
    schema: &str,
    table: &str,
) -> Result<Option<Change>, SingerError> {
    let mut reader = Reader { data: body, at: 0 };
    let id = reader.u32()?;
    let Some(relation) = relations.get(&id) else {
        return Ok(None);
    };
    if relation.namespace != schema || relation.name != table {
        return Ok(None);
    }
    let mut old = None;
    let mut tag = reader.u8()?;
    if kind != b'I' && (tag == b'K' || tag == b'O') {
        let which = if tag == b'K' { Old::Key } else { Old::Full };
        old = Some((which, values(relation, reader.tuple()?, table)?));
        if kind == b'U' {
            tag = reader.u8()?;
        }
    }
    Ok(Some(match kind {
        b'I' | b'U' if tag != b'N' => return Err(malformed()),
        b'I' => Change::Insert(values(relation, reader.tuple()?, table)?),
        b'U' => Change::Update {
            old,
            new: values(relation, reader.tuple()?, table)?,
        },
        _ => Change::Delete(old),
    }))
}

/// `__payloads`: the rows a change writes, and whether each is a deletion.
async fn payloads(
    client: &Client,
    types: &mut Types,
    relation: &Relation,
    key_properties: &[String],
    change: Change,
    log: Log<'_>,
) -> Result<Vec<(Row, bool)>, SingerError> {
    // The stream's key; without one, the replica identity's columns.
    let keys: Vec<&Column> = if key_properties.is_empty() {
        relation.columns.iter().filter(|c| c.is_key).collect()
    } else {
        relation
            .columns
            .iter()
            .filter(|c| key_properties.contains(&c.name))
            .collect()
    };
    let (old, mut new) = match change {
        Change::Delete(old) => return Ok(vec![(old.map(|(_, r)| r).unwrap_or_default(), true)]),
        Change::Insert(new) => (None, new),
        Change::Update { old, new } => (old, new),
    };
    let missing: Vec<&Column> = relation
        .columns
        .iter()
        .filter(|c| !new.contains_key(&c.name))
        .collect();
    let mut unread = Vec::new();
    for column in missing {
        // The old row holds the value only when it is whole: a key's row has nulls.
        match &old {
            Some((Old::Full, row)) if row.contains_key(&column.name) => {
                new.insert(column.name.clone(), row[&column.name].clone());
            }
            _ => unread.push(column),
        }
    }
    if !unread.is_empty() {
        let found = read_back(client, types, relation, &keys, &new, &unread, log).await?;
        new.extend(found);
    }
    let mut out = Vec::with_capacity(2);
    if let Some((_, old)) = old
        && !keys.is_empty()
        && keys.iter().any(|k| old.get(&k.name) != new.get(&k.name))
    {
        out.push((old, true));
    }
    out.push((new, false));
    Ok(out)
}

/// A marker no other run writes: the process and the time, in nanoseconds.
fn marker_id() -> String {
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default()
        .as_nanos();
    format!("{:08x}{nanos:024x}", std::process::id())
}
