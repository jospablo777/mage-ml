//! The MySQL Singer destination (ADR-0050): what `destinations/mysql` writes, through the
//! engine's Singer driver ([`mage_singer::destination`]).
//!
//! The table is created or given its new columns as Python does it (same types, names and
//! keys), under a named lock so a stream's batches running at once wait instead of racing
//! on CREATE TABLE. Each batch is one transaction of multi-row INSERT statements, built on
//! worker threads while the server runs the previous one, each value the same SQL
//! expression Python builds ([`mage_singer::mysql::write_value`]): a failed batch writes
//! none of its rows (Python committed every 10 MB of statements).

use std::collections::hash_map::DefaultHasher;
use std::hash::{Hash, Hasher};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::mpsc::{Receiver, sync_channel};

use mage_singer::destination::{INTERNAL_CREATED_AT, Records, StreamSchema, Writer};
use mage_singer::mysql::{
    MySql, alter_table, clean_column_name, full_table_name, quote, write_value,
};
use mage_singer::schema::{Column, columns};
use mage_singer::{PyValue, SingerError};
use mysql_async::Conn;
use mysql_async::prelude::Queryable;
use tokio::runtime::Handle;

use crate::Settings;
use crate::singer::{close, error, open, settings};

/// Records per encoding task, and the size a statement stops growing at.
const CHUNK: usize = 2048;
const STATEMENT_BYTES: usize = 4 << 20;

pub struct SingerMySql {
    handle: Handle,
    settings: Settings,
    conn: Option<Conn>,
    database: String,
    table: String,
    lower_case: bool,
    skip_schema_creation: bool,
    /// Whether the session reads a backslash in a string as an escape (no
    /// NO_BACKSLASH_ESCAPES in its sql_mode).
    backslash_escapes: bool,
    /// The longest statement the server takes, less room for its header.
    max_statement: usize,
    columns: Option<(String, u64, Vec<Column>)>,
}

fn text_setting(config: &PyValue, key: &str) -> Option<String> {
    match config.get(key)? {
        PyValue::Str(s) if !s.trim().is_empty() => Some(s.clone()),
        PyValue::Int(digits) => Some(digits.clone()),
        _ => None,
    }
}

impl SingerMySql {
    /// Connects; `handle` runs the client while the caller blocks.
    pub fn connect(handle: Handle, config: &PyValue) -> Result<SingerMySql, SingerError> {
        let database = text_setting(config, "database").ok_or_else(|| {
            SingerError::Invalid("The MySQL destination needs database in its config.".into())
        })?;
        let table = text_setting(config, "table").ok_or_else(|| {
            SingerError::Invalid("The MySQL destination needs table in its config.".into())
        })?;
        let lower_case = config
            .get("lower_case")
            .or_else(|| config.get("use_lowercase"))
            .map(PyValue::truthy)
            .unwrap_or(true);
        let skip_schema_creation = matches!(
            config.get("skip_schema_creation"),
            Some(PyValue::Bool(true))
        );
        let mut writer = SingerMySql {
            handle,
            settings: settings(config)?,
            conn: None,
            database,
            table,
            lower_case,
            skip_schema_creation,
            backslash_escapes: true,
            max_statement: STATEMENT_BYTES,
            columns: None,
        };
        writer.reconnect()?;
        Ok(writer)
    }

    fn friendly_name(&self) -> String {
        format!("{}.{}", self.database, self.table)
    }

    fn conn(&mut self) -> Result<&mut Conn, SingerError> {
        self.conn
            .as_mut()
            .ok_or_else(|| SingerError::Retryable("No connection.".into()))
    }

    /// `--truncate_table`: empties the table before a FULL_TABLE sync; nothing when there
    /// is no table yet. The message to log.
    pub fn truncate(&mut self) -> Result<String, SingerError> {
        let friendly = self.friendly_name();
        let (database, table) = (self.database.clone(), self.table.clone());
        let handle = self.handle.clone();
        let conn = self.conn()?;
        handle.block_on(async move {
            if !table_exists(conn, &database, &table).await? {
                return Ok(format!(
                    "Table {friendly} does not exist yet, nothing to truncate."
                ));
            }
            conn.query_drop(format!(
                "TRUNCATE TABLE {}",
                full_table_name(&database, &table)
            ))
            .await
            .map_err(|e| error("truncating the table", e))?;
            Ok(format!(
                "Truncated table {friendly} before the FULL_TABLE sync."
            ))
        })
    }

    fn stream_columns(&mut self, stream: &StreamSchema) -> Result<Vec<Column>, SingerError> {
        if let Some((name, generation, columns)) = &self.columns
            && *name == stream.name
            && *generation == stream.generation
        {
            return Ok(columns.clone());
        }
        let found = columns(&stream.schema, &MySql)?;
        self.columns = Some((stream.name.clone(), stream.generation, found.clone()));
        Ok(found)
    }
}

impl Drop for SingerMySql {
    fn drop(&mut self) {
        close(&self.handle, self.conn.take());
    }
}

async fn table_exists(conn: &mut Conn, database: &str, table: &str) -> Result<bool, SingerError> {
    let found: Option<u8> = conn
        .exec_first(
            "SELECT 1 FROM information_schema.tables WHERE table_schema = ? AND table_name = ? \
             LIMIT 1",
            (database, table),
        )
        .await
        .map_err(|e| error("checking the table", e))?;
    Ok(found.is_some())
}

/// A lock name for a table, within MySQL's 64 characters.
fn lock_name(database: &str, table: &str) -> String {
    let mut hasher = DefaultHasher::new();
    (database, table).hash(&mut hasher);
    format!("mageml-singer-{:016x}", hasher.finish())
}

/// Creates the database and table, or adds the columns the table lacks, holding a named
/// lock on the table: writers of one table at once wait for each other.
#[allow(clippy::too_many_arguments)]
async fn prepare_table(
    conn: &mut Conn,
    database: &str,
    table: &str,
    lower_case: bool,
    skip_schema_creation: bool,
    stream: &StreamSchema,
    columns: &[Column],
) -> Result<(), SingerError> {
    let lock = lock_name(database, table);
    let got: Option<Option<i64>> = conn
        .exec_first("SELECT GET_LOCK(?, 300)", (&lock,))
        .await
        .map_err(|e| error("locking the table's name", e))?;
    if got.flatten() != Some(1) {
        return Err(SingerError::Retryable(format!(
            "Another writer held the lock on {database}.{table} for 300 seconds."
        )));
    }
    let result = async {
        if !skip_schema_creation {
            conn.query_drop(format!("CREATE SCHEMA IF NOT EXISTS {}", quote(database)))
                .await
                .map_err(|e| error("creating the database", e))?;
        }
        if table_exists(conn, database, table).await? {
            let current: Vec<String> = conn
                .exec(
                    "SELECT column_name FROM information_schema.columns \
                     WHERE table_name = ? AND table_schema = ?",
                    (table, database),
                )
                .await
                .map_err(|e| error("reading the table's columns", e))?;
            let current: Vec<String> = current
                .into_iter()
                .map(|c| if lower_case { c.to_lowercase() } else { c })
                .collect();
            let new_columns: Vec<&Column> = columns
                .iter()
                .filter(|c| !current.contains(&clean_column_name(&c.name, lower_case)))
                .collect();
            if let Some(alter) = alter_table(database, table, &new_columns, lower_case) {
                conn.query_drop(alter)
                    .await
                    .map_err(|e| error("adding columns", e))?;
            }
        } else {
            let ddl = mage_singer::mysql::create_table(
                database,
                table,
                columns,
                &stream.unique_constraints,
                &stream.key_properties,
                lower_case,
            );
            conn.query_drop(ddl)
                .await
                .map_err(|e| error("creating the table", e))?;
        }
        Ok::<_, SingerError>(())
    }
    .await;
    let released = conn
        .exec_drop("SELECT RELEASE_LOCK(?)", (&lock,))
        .await
        .map_err(|e| error("releasing the table's lock", e));
    result.and(released)
}

/// Statements and the rows each inserts.
type Built = Vec<(String, u64)>;

/// How a batch's statements are built.
struct Statements<'a> {
    columns: &'a [Column],
    /// `INSERT [IGNORE] INTO table (columns) VALUES `
    head: String,
    /// ` AS new ON DUPLICATE KEY UPDATE ...`, or nothing.
    tail: String,
    backslash_escapes: bool,
    max_bytes: usize,
}

impl Statements<'_> {
    /// The statements of records `start..end` with their rows, each under `max_bytes`
    /// when a row fits.
    fn build(&self, records: &dyn Records, start: usize, end: usize) -> Result<Built, SingerError> {
        let mut statements = Vec::new();
        let mut statement = String::new();
        let mut rows = 0u64;
        let mut row = String::new();
        for index in start..end {
            let record = records.record(index)?;
            row.clear();
            row.push('(');
            for (i, column) in self.columns.iter().enumerate() {
                if i > 0 {
                    row.push_str(", ");
                }
                write_value(
                    column,
                    record.get(&column.name),
                    self.backslash_escapes,
                    &mut row,
                )?;
            }
            row.push(')');
            let fits = statement.len() + row.len() + self.tail.len() + 2 < self.max_bytes;
            if !statement.is_empty() && !fits {
                statement.push_str(&self.tail);
                statements.push((std::mem::take(&mut statement), rows));
                rows = 0;
            }
            if statement.is_empty() {
                statement.push_str(&self.head);
            } else {
                statement.push_str(", ");
            }
            statement.push_str(&row);
            rows += 1;
        }
        if !statement.is_empty() {
            statement.push_str(&self.tail);
            statements.push((statement, rows));
        }
        Ok(statements)
    }
}

/// Encodes the batch's chunks on up to 8 threads; the receivers give them back in order
/// (chunk `i` from receiver `i % workers`), each worker at most two chunks ahead.
fn spawn_encoders<'scope>(
    scope: &'scope std::thread::Scope<'scope, '_>,
    statements: &'scope Statements<'scope>,
    records: &'scope dyn Records,
    stop: &'scope AtomicBool,
) -> Vec<Receiver<Result<Built, SingerError>>> {
    let chunks = records.len().div_ceil(CHUNK);
    let workers = std::thread::available_parallelism()
        .map_or(4, |n| n.get())
        .clamp(1, 8)
        .min(chunks.max(1));
    (0..workers)
        .map(|worker| {
            let (sender, receiver) = sync_channel(2);
            scope.spawn(move || {
                for chunk in (worker..chunks).step_by(workers) {
                    if stop.load(Ordering::Acquire) {
                        return;
                    }
                    let start = chunk * CHUNK;
                    let end = (start + CHUNK).min(records.len());
                    let built = statements.build(records, start, end);
                    let failed = built.is_err();
                    if sender.send(built).is_err() || failed {
                        return;
                    }
                }
            });
            receiver
        })
        .collect()
}

/// One transaction: the encoders' statements in order, then COMMIT. The rows written.
async fn write_batch(
    conn: &mut Conn,
    receivers: &[Receiver<Result<Built, SingerError>>],
    records: usize,
    ignore: bool,
) -> Result<u64, SingerError> {
    conn.query_drop("START TRANSACTION")
        .await
        .map_err(|e| error("starting the transaction", e))?;
    let mut written = 0u64;
    for chunk in 0..records.div_ceil(CHUNK) {
        let built = receivers[chunk % receivers.len()]
            .recv()
            .map_err(|_| SingerError::Invalid("An encoder stopped.".into()))??;
        for (statement, rows) in built {
            conn.query_drop(statement)
                .await
                .map_err(|e| error("inserting the rows", e))?;
            // IGNORE counts the rows it inserted; the others write each row.
            written += if ignore { conn.affected_rows() } else { rows };
        }
    }
    conn.query_drop("COMMIT")
        .await
        .map_err(|e| error("committing the batch", e))?;
    Ok(written)
}

impl Writer for SingerMySql {
    fn reconnect(&mut self) -> Result<(), SingerError> {
        close(&self.handle, self.conn.take());
        let settings = self.settings.clone();
        let (conn, sql_mode, packet) = self.handle.block_on(async {
            let mut conn = open(&settings).await?;
            let row: Option<(String, u64)> = conn
                .query_first("SELECT @@SESSION.sql_mode, @@SESSION.max_allowed_packet")
                .await
                .map_err(|e| error("reading the session", e))?;
            let (mode, packet) = row.unwrap_or_default();
            Ok::<_, SingerError>((conn, mode, packet))
        })?;
        self.backslash_escapes = !sql_mode.contains("NO_BACKSLASH_ESCAPES");
        let packet = usize::try_from(packet).unwrap_or(usize::MAX);
        self.max_statement = STATEMENT_BYTES.min(packet.saturating_sub(64 * 1024).max(64 * 1024));
        self.conn = Some(conn);
        Ok(())
    }

    fn write(
        &mut self,
        stream: &StreamSchema,
        records: &dyn Records,
        prepare: bool,
        _batch: u64,
    ) -> Result<u64, SingerError> {
        let columns = self.stream_columns(stream)?;
        let lower_case = self.lower_case;
        let (database, table) = (self.database.clone(), self.table.clone());
        let handle = self.handle.clone();
        if prepare {
            let skip = self.skip_schema_creation;
            let conn = self.conn()?;
            handle.block_on(prepare_table(
                conn, &database, &table, lower_case, skip, stream, &columns,
            ))?;
        }
        if records.is_empty() {
            return Ok(0);
        }
        let names: Vec<String> = columns
            .iter()
            .map(|c| quote(&clean_column_name(&c.name, lower_case)))
            .collect();
        let method = stream
            .unique_conflict_method
            .as_deref()
            .filter(|m| !m.is_empty());
        let upserting = !stream.unique_constraints.is_empty() && method.is_some();
        let update = upserting && method == Some("UPDATE");
        let ignore = upserting && !update;
        let head = format!(
            "INSERT {}INTO {} ({}) VALUES ",
            if ignore { "IGNORE " } else { "" },
            full_table_name(&database, &table),
            names.join(", ")
        );
        let tail = if update {
            let sets: Vec<String> = columns
                .iter()
                .zip(&names)
                .filter(|(c, _)| c.name != INTERNAL_CREATED_AT)
                .map(|(_, n)| format!("{n} = new.{n}"))
                .collect();
            format!(" AS new ON DUPLICATE KEY UPDATE {}", sets.join(", "))
        } else {
            String::new()
        };
        let statements = Statements {
            columns: &columns,
            head,
            tail,
            backslash_escapes: self.backslash_escapes,
            max_bytes: self.max_statement,
        };
        let stop = AtomicBool::new(false);
        let conn = self
            .conn
            .as_mut()
            .ok_or_else(|| SingerError::Retryable("No connection.".into()))?;
        std::thread::scope(|scope| {
            let receivers = spawn_encoders(scope, &statements, records, &stop);
            let result = handle.block_on(async {
                let written = write_batch(conn, &receivers, records.len(), ignore).await;
                if written.is_err() {
                    // Left open, the batch's first statements would be committed by the
                    // next batch's START TRANSACTION (MySQL commits an open one).
                    let _ = conn.query_drop("ROLLBACK").await;
                }
                written
            });
            stop.store(true, Ordering::Release);
            // Unblock encoders waiting to send.
            drop(receivers);
            result
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn lock_names_fit_mysql() {
        let name = lock_name("a database with a long name", &"t".repeat(200));
        assert!(name.len() <= 64, "{name}");
        assert_eq!(
            name,
            lock_name("a database with a long name", &"t".repeat(200))
        );
    }
}
