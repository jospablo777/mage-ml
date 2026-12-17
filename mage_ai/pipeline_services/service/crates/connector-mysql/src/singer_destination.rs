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

use bytes::Bytes;
use mage_singer::destination::{
    INTERNAL_CREATED_AT, INTERNAL_TABLE_VERSION, Records, StreamSchema, Writer,
};
use mage_singer::mysql::{
    MySql, alter_table, clean_column_name, full_table_name, load_assignment, load_field, load_text,
    quote, write_value,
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
    /// `NO_BACKSLASH_ESCAPES` in its `sql_mode`).
    backslash_escapes: bool,
    /// The longest statement the server takes, less room for its header.
    max_statement: usize,
    /// Whether batches go by LOAD DATA LOCAL INFILE first.
    load_data: bool,
    /// `MAGE_SINGER_MYSQL_LOAD_DATA`: auto (when the server's `local_infile` is on), on (try it
    /// whatever the server says, as a session may be allowed what the global setting is
    /// not), off.
    load_data_mode: LoadDataMode,
    columns: Option<(String, u64, Vec<Column>)>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum LoadDataMode {
    Auto,
    On,
    Off,
}

impl LoadDataMode {
    fn from_env() -> Result<LoadDataMode, SingerError> {
        match std::env::var("MAGE_SINGER_MYSQL_LOAD_DATA")
            .unwrap_or_default()
            .trim()
            .to_lowercase()
            .as_str()
        {
            "" | "auto" => Ok(LoadDataMode::Auto),
            "on" | "1" | "true" => Ok(LoadDataMode::On),
            "off" | "0" | "false" => Ok(LoadDataMode::Off),
            other => Err(SingerError::Invalid(format!(
                "MAGE_SINGER_MYSQL_LOAD_DATA is {other:?}; use auto, on or off."
            ))),
        }
    }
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
            .is_none_or(PyValue::truthy);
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
            load_data: false,
            load_data_mode: LoadDataMode::from_env()?,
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

    /// `--truncate_table`: empties the table before a `FULL_TABLE` sync; nothing when there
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
            .map_err(|e| error("truncating the table", &e))?;
            Ok(format!(
                "Truncated table {friendly} before the FULL_TABLE sync."
            ))
        })
    }

    /// An upsert into a table with rows, by a staging table: each key's last record loaded
    /// into a TEMPORARY copy of the table's columns, then moved with one INSERT ... SELECT
    /// ... ON DUPLICATE KEY UPDATE. None when it does not apply (a unique index on other
    /// columns, where rows could conflict on either; a staging table MySQL refuses) or was
    /// not clean: the batch then goes by INSERT.
    #[allow(clippy::too_many_arguments)]
    fn upsert_staged(
        &mut self,
        handle: &Handle,
        stream: &StreamSchema,
        records: &dyn Records,
        columns: &[Column],
        names: &[String],
        tail: &str,
        unique: &[String],
    ) -> Result<Option<u64>, SingerError> {
        let (database, table) = (self.database.clone(), self.table.clone());
        let full = full_table_name(&database, &table);
        let conn = self.conn()?;
        let sets: Vec<String> = handle
            .block_on(conn.exec(
                "SELECT GROUP_CONCAT(LOWER(column_name) ORDER BY LOWER(column_name)) \
                 FROM information_schema.statistics WHERE table_schema = ? \
                 AND table_name = ? AND non_unique = 0 GROUP BY index_name",
                (&database, &table),
            ))
            .map_err(|e| error("reading the table's unique indexes", &e))?;
        let mut wanted: Vec<String> = unique.iter().map(|c| c.to_lowercase()).collect();
        wanted.sort();
        let wanted = wanted.join(",");
        if sets.is_empty() || sets.iter().any(|set| *set != wanted) {
            return Ok(None);
        }
        let staged = handle.block_on(async {
            conn.query_drop(format!("DROP TEMPORARY TABLE IF EXISTS {STAGE}"))
                .await?;
            conn.query_drop(format!(
                "CREATE TEMPORARY TABLE {STAGE} AS SELECT {} FROM {full} LIMIT 0",
                names.join(", ")
            ))
            .await
        });
        match staged {
            Ok(()) => {}
            Err(e @ mysql_async::Error::Server(_)) => {
                let _ = e;
                return Ok(None);
            }
            Err(e) => return Err(error("creating the staging table", &e)),
        }
        let positions = last_positions(records, &stream.unique_constraints)?;
        let picked = Picked {
            records,
            positions: &positions,
        };
        let encoder = Encoder {
            columns,
            head: String::new(),
            tail: String::new(),
            backslash_escapes: self.backslash_escapes,
            max_bytes: self.max_statement,
            load: true,
        };
        let not_null: Vec<String> = unique
            .iter()
            .map(|c| format!("{} IS NOT NULL", quote(c)))
            .collect();
        let check = format!(
            "SELECT COUNT(*) = COUNT(DISTINCT {}) FROM {STAGE} WHERE {}",
            unique
                .iter()
                .map(|c| quote(c))
                .collect::<Vec<_>>()
                .join(", "),
            not_null.join(" AND ")
        );
        let upsert = format!(
            "INSERT INTO {full} ({cols}) SELECT * FROM (SELECT {cols} FROM {STAGE}) AS new{}",
            tail.trim_start_matches(" AS new"),
            cols = names.join(", ")
        );
        let statement = load_statement(STAGE, columns, names);
        let slice = self.max_statement.min(1 << 20);
        let conn = self.conn()?;
        let loaded = load_batch(
            handle,
            conn,
            &encoder,
            &picked,
            &statement,
            slice,
            &Finish::Upsert {
                check: &check,
                upsert: &upsert,
            },
        )?;
        let dropped =
            handle.block_on(conn.query_drop(format!("DROP TEMPORARY TABLE IF EXISTS {STAGE}")));
        match loaded {
            Loaded::Written(_) => {
                dropped.map_err(|e| error("dropping the staging table", &e))?;
                // Every record of the batch was written, as the INSERT path counts them.
                Ok(Some(records.len() as u64))
            }
            Loaded::Refused => {
                self.load_data = false;
                Ok(None)
            }
            Loaded::Unclean => Ok(None),
            Loaded::Aborted => {
                self.reconnect()?;
                Ok(None)
            }
        }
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
        .map_err(|e| error("checking the table", &e))?;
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
    if let Some(problem) = mage_singer::mysql::name_problems(
        table,
        columns.iter().map(|c| c.name.as_str()),
        lower_case,
    ) {
        return Err(SingerError::Invalid(problem));
    }
    let lock = lock_name(database, table);
    let got: Option<Option<i64>> = conn
        .exec_first("SELECT GET_LOCK(?, 300)", (&lock,))
        .await
        .map_err(|e| error("locking the table's name", &e))?;
    if got.flatten() != Some(1) {
        return Err(SingerError::Retryable(format!(
            "Another writer held the lock on {database}.{table} for 300 seconds."
        )));
    }
    let result = async {
        if !skip_schema_creation {
            conn.query_drop(format!("CREATE SCHEMA IF NOT EXISTS {}", quote(database)))
                .await
                .map_err(|e| error("creating the database", &e))?;
        }
        if table_exists(conn, database, table).await? {
            add_missing_columns(conn, database, table, lower_case, columns).await?;
        } else {
            let ddl = mage_singer::mysql::create_table(
                database,
                table,
                columns,
                &stream.unique_constraints,
                &stream.key_properties,
                lower_case,
            );
            match conn.query_drop(ddl).await {
                Ok(()) => {}
                // Created meanwhile by a writer that does not take this lock (the Python
                // program, a person): its columns are checked as an existing table's.
                Err(mysql_async::Error::Server(e)) if e.code == 1050 => {
                    add_missing_columns(conn, database, table, lower_case, columns).await?;
                }
                Err(e) => return Err(error("creating the table", &e)),
            }
        }
        Ok::<_, SingerError>(())
    }
    .await;
    let released = conn
        .exec_drop("SELECT RELEASE_LOCK(?)", (&lock,))
        .await
        .map_err(|e| error("releasing the table's lock", &e));
    result.and(released)
}

/// Adds the stream's columns the table lacks (`build_alter_table_commands`).
async fn add_missing_columns(
    conn: &mut Conn,
    database: &str,
    table: &str,
    lower_case: bool,
    columns: &[Column],
) -> Result<(), SingerError> {
    // Numbers into a whole-number column were rounded without a word (9.5 written as 10).
    // Checked before any row is written (I-887).
    const WHOLE: [&str; 5] = ["tinyint", "smallint", "mediumint", "int", "bigint"];

    let described: Vec<(String, String)> = conn
        .exec(
            "SELECT column_name, data_type FROM information_schema.columns \
             WHERE table_name = ? AND table_schema = ?",
            (table, database),
        )
        .await
        .map_err(|e| error("reading the table's columns", &e))?;
    let current: Vec<String> = described
        .iter()
        .map(|(c, _)| {
            if lower_case {
                c.to_lowercase()
            } else {
                c.clone()
            }
        })
        .collect();
    for column in columns.iter().filter(|c| !c.is_array()) {
        let name = clean_column_name(&column.name, lower_case);
        let sent = column.type_converted.to_uppercase();
        let held = described
            .iter()
            .find(|(c, _)| {
                (if lower_case {
                    c.to_lowercase()
                } else {
                    c.clone()
                }) == name
            })
            .map(|(_, kind)| kind.to_lowercase());
        if let Some(held) = held
            && WHOLE.contains(&held.as_str())
            && (sent.starts_with("DOUBLE") || sent.starts_with("DECIMAL"))
        {
            return Err(SingerError::Invalid(format!(
                "Column {name:?} of {database}.{table} is {held}, and the stream now sends it \
                 as {sent}: its values would be rounded to whole numbers. Nothing was written. \
                 Change the column first (ALTER TABLE `{database}`.`{table}` MODIFY `{name}` \
                 {sent}), or keep the source's type."
            )));
        }
    }
    let new_columns: Vec<&Column> = columns
        .iter()
        .filter(|c| !current.contains(&clean_column_name(&c.name, lower_case)))
        .collect();
    if let Some(alter) = alter_table(database, table, &new_columns, lower_case) {
        conn.query_drop(alter)
            .await
            .map_err(|e| error("adding columns", &e))?;
    }
    Ok(())
}

/// A chunk of a batch, encoded.
enum Built {
    /// INSERT statements and the rows each inserts.
    Statements(Vec<(String, u64)>),
    /// LOAD DATA rows (tab-separated lines) and how many.
    Rows(Vec<u8>, u64),
    /// A value only the INSERT expression writes as Python does: the batch goes by INSERT.
    NeedsInsert,
}

/// How a batch's chunks are encoded.
struct Encoder<'a> {
    columns: &'a [Column],
    /// `INSERT [IGNORE] INTO table (columns) VALUES `
    head: String,
    /// ` AS new ON DUPLICATE KEY UPDATE ...`, or nothing.
    tail: String,
    backslash_escapes: bool,
    max_bytes: usize,
    /// LOAD DATA rows instead of INSERT statements.
    load: bool,
}

impl Encoder<'_> {
    fn build(&self, records: &dyn Records, start: usize, end: usize) -> Result<Built, SingerError> {
        if self.load {
            self.rows(records, start, end)
        } else {
            self.statements(records, start, end).map(Built::Statements)
        }
    }

    fn rows(&self, records: &dyn Records, start: usize, end: usize) -> Result<Built, SingerError> {
        let mut out = Vec::with_capacity((end - start) * 64 * self.columns.len().max(1));
        for index in start..end {
            let record = records.record(index)?;
            for (i, column) in self.columns.iter().enumerate() {
                if i > 0 {
                    out.push(b'\t');
                }
                match load_text(column, record.get(&column.name))? {
                    Ok(text) => load_field(text.as_deref(), &mut out),
                    Err(()) => return Ok(Built::NeedsInsert),
                }
            }
            out.push(b'\n');
        }
        Ok(Built::Rows(out, (end - start) as u64))
    }

    /// The statements of records `start..end` with their rows, each under `max_bytes`
    /// when a row fits.
    fn statements(
        &self,
        records: &dyn Records,
        start: usize,
        end: usize,
    ) -> Result<Vec<(String, u64)>, SingerError> {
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
    encoder: &'scope Encoder<'scope>,
    records: &'scope dyn Records,
    stop: &'scope AtomicBool,
) -> Vec<Receiver<Result<Built, SingerError>>> {
    let chunks = records.len().div_ceil(CHUNK);
    let workers = std::thread::available_parallelism()
        .map_or(4, std::num::NonZero::get)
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
                    let built = encoder.build(records, start, end);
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
    raise_on_warnings: bool,
) -> Result<u64, SingerError> {
    conn.query_drop("START TRANSACTION")
        .await
        .map_err(|e| error("starting the transaction", &e))?;
    let mut written = 0u64;
    for chunk in 0..records.div_ceil(CHUNK) {
        let Built::Statements(built) = receivers[chunk % receivers.len()]
            .recv()
            .map_err(|_| SingerError::Invalid("An encoder stopped.".into()))??
        else {
            return Err(SingerError::Invalid(
                "A LOAD DATA chunk in an INSERT batch.".into(),
            ));
        };
        for (statement, rows) in built {
            conn.query_drop(statement)
                .await
                .map_err(|e| error("inserting the rows", &e))?;
            // `raise_on_warnings`: a value MySQL changed (cut text, a date out of range)
            // fails the batch, as mysql-connector raised; the transaction is rolled back.
            if raise_on_warnings && conn.get_warnings() > 0 {
                let warnings: Vec<(String, u32, String)> = conn
                    .query("SHOW WARNINGS LIMIT 5")
                    .await
                    .map_err(|e| error("reading the warnings", &e))?;
                let _ = conn.query_drop("ROLLBACK").await;
                let listed = warnings
                    .iter()
                    .map(|(level, code, message)| format!("{level} {code}: {message}"))
                    .collect::<Vec<_>>()
                    .join("; ");
                return Err(SingerError::Invalid(format!(
                    "MySQL warned while inserting the rows (raise_on_warnings): {listed}"
                )));
            }
            // IGNORE counts the rows it inserted; the others write each row.
            written += if ignore { conn.affected_rows() } else { rows };
        }
    }
    conn.query_drop("COMMIT")
        .await
        .map_err(|e| error("committing the batch", &e))?;
    Ok(written)
}

impl Writer for SingerMySql {
    /// Values go to MySQL as text (`load_text`, `write_value`), and staged rows take the
    /// table's own column types: a DECIMAL column gets every digit of a number, which a float
    /// cut (1234567890123456.78 was written as .80, and 9999999999999999.99 was out of range
    /// for DECIMAL(18, 2)).
    fn exact_numbers(&self) -> bool {
        true
    }

    fn reconnect(&mut self) -> Result<(), SingerError> {
        close(&self.handle, self.conn.take());
        let settings = self.settings.clone();
        let (conn, sql_mode, packet, local_infile) = self.handle.block_on(async {
            let mut conn = open(&settings).await?;
            let row: Option<(String, u64, i64)> = conn
                .query_first(
                    "SELECT @@SESSION.sql_mode, @@SESSION.max_allowed_packet, \
                     @@GLOBAL.local_infile",
                )
                .await
                .map_err(|e| error("reading the session", &e))?;
            let (mode, packet, local_infile) = row.unwrap_or_default();
            Ok::<_, SingerError>((conn, mode, packet, local_infile == 1))
        })?;
        self.load_data = match self.load_data_mode {
            LoadDataMode::Auto => local_infile,
            LoadDataMode::On => true,
            LoadDataMode::Off => false,
        };
        self.backslash_escapes = !sql_mode.contains("NO_BACKSLASH_ESCAPES");
        let packet = usize::try_from(packet).unwrap_or(usize::MAX);
        self.max_statement = STATEMENT_BYTES.min(packet.saturating_sub(64 * 1024).max(64 * 1024));
        self.conn = Some(conn);
        Ok(())
    }

    /// `ACTIVATE_VERSION`: deletes the rows of other versions; rows without one stay.
    fn activate_version(
        &mut self,
        _stream: &StreamSchema,
        version: &PyValue,
    ) -> Result<Option<u64>, SingerError> {
        let version: i64 = version.dumps().parse().map_err(|_| {
            SingerError::Invalid(format!(
                "ACTIVATE_VERSION {} is not an integer.",
                version.dumps()
            ))
        })?;
        let (database, table) = (self.database.clone(), self.table.clone());
        let column = quote(&clean_column_name(INTERNAL_TABLE_VERSION, self.lower_case));
        let handle = self.handle.clone();
        let conn = self.conn()?;
        handle.block_on(async move {
            if !table_exists(conn, &database, &table).await? {
                return Ok(Some(0));
            }
            conn.exec_drop(
                format!(
                    "DELETE FROM {} WHERE {column} IS NOT NULL AND {column} <> ?",
                    full_table_name(&database, &table)
                ),
                (version,),
            )
            .await
            .map_err(|e| error("removing the rows of other versions", &e))?;
            Ok(Some(conn.affected_rows()))
        })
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
        // LOAD DATA for inserts, and for upserts into an empty table: committed only when
        // MySQL skipped nothing and warned of nothing (LOCAL turns errors into warnings),
        // else the batch goes again by INSERT, which fails or writes as Python does.
        let mut load = self.load_data && !ignore;
        if load && upserting {
            let full = full_table_name(&database, &table);
            let conn = self.conn()?;
            let any: Option<u8> = handle
                .block_on(conn.query_first(format!("SELECT 1 FROM {full} LIMIT 1")))
                .map_err(|e| error("checking the table", &e))?;
            load = any.is_none();
            // Into a table with rows: staged by LOAD DATA, then one INSERT ... SELECT ...
            // ON DUPLICATE KEY UPDATE.
            if !load && update {
                let unique: Vec<String> = stream
                    .unique_constraints
                    .iter()
                    .map(|c| clean_column_name(c, lower_case))
                    .collect();
                if let Some(written) =
                    self.upsert_staged(&handle, stream, records, &columns, &names, &tail, &unique)?
                {
                    return Ok(written);
                }
            }
        }
        let mut encoder = Encoder {
            columns: &columns,
            head,
            tail,
            backslash_escapes: self.backslash_escapes,
            max_bytes: self.max_statement,
            load,
        };
        if load {
            let statement = load_statement(&full_table_name(&database, &table), &columns, &names);
            let conn = self
                .conn
                .as_mut()
                .ok_or_else(|| SingerError::Retryable("No connection.".into()))?;
            let slice = self.max_statement.min(1 << 20);
            match load_batch(
                &handle,
                conn,
                &encoder,
                records,
                &statement,
                slice,
                &Finish::Commit,
            )? {
                Loaded::Written(rows) => return Ok(rows),
                Loaded::Refused => {
                    // The server or client turned it down: INSERT from now on.
                    self.load_data = false;
                }
                Loaded::Unclean => {}
                Loaded::Aborted => self.reconnect()?,
            }
            encoder.load = false;
        }
        let stop = AtomicBool::new(false);
        let raise_on_warnings = self.settings.raise_on_warnings;
        let conn = self
            .conn
            .as_mut()
            .ok_or_else(|| SingerError::Retryable("No connection.".into()))?;
        std::thread::scope(|scope| {
            let receivers = spawn_encoders(scope, &encoder, records, &stop);
            let result = handle.block_on(async {
                let written =
                    write_batch(conn, &receivers, records.len(), ignore, raise_on_warnings).await;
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

/// `LOAD DATA LOCAL INFILE` into the table: each field into a user variable, each column
/// assigned as the INSERT expression would convert it. Separators in hex, which read the
/// same with or without `NO_BACKSLASH_ESCAPES`.
fn load_statement(into: &str, columns: &[Column], names: &[String]) -> String {
    let variables: Vec<String> = (0..columns.len()).map(|i| format!("@c{i}")).collect();
    let sets: Vec<String> = columns
        .iter()
        .zip(names)
        .zip(&variables)
        .map(|((column, name), var)| format!("{name} = {}", load_assignment(column, var)))
        .collect();
    format!(
        "LOAD DATA LOCAL INFILE 'mageml-batch' INTO TABLE {} CHARACTER SET utf8mb4 \
         FIELDS TERMINATED BY X'09' ESCAPED BY X'5C' LINES TERMINATED BY X'0A' ({}) SET {}",
        into,
        variables.join(", "),
        sets.join(", ")
    )
}

/// What a LOAD DATA attempt does with the loaded rows before it commits.
enum Finish<'a> {
    Commit,
    /// The rows were staged: `check` says (1) that no two share a key, `upsert` moves them.
    Upsert {
        check: &'a str,
        upsert: &'a str,
    },
}

/// The name of a connection's staging table (a TEMPORARY table: its own).
const STAGE: &str = "`_mageml_stage`";

/// The batch's records at `positions`.
struct Picked<'a> {
    records: &'a dyn Records,
    positions: &'a [usize],
}

impl Records for Picked<'_> {
    fn len(&self) -> usize {
        self.positions.len()
    }

    fn record(&self, index: usize) -> Result<PyValue, SingerError> {
        self.records.record(self.positions[index])
    }
}

/// A chunk's index and each record's key (None: a null in it).
type KeyedChunk = (usize, Result<Vec<Option<String>>, SingerError>);

/// The position of each key's last record, in order: what an upsert that goes row by row
/// leaves. A record with a null in its key conflicts with none and is kept.
fn last_positions(records: &dyn Records, keys: &[String]) -> Result<Vec<usize>, SingerError> {
    let chunks = records.len().div_ceil(CHUNK);
    let workers = std::thread::available_parallelism()
        .map_or(4, std::num::NonZero::get)
        .clamp(1, 8)
        .min(chunks.max(1));
    let mut found: Vec<KeyedChunk> = std::thread::scope(|scope| {
        let handles: Vec<_> = (0..workers)
            .map(|worker| {
                scope.spawn(move || {
                    (worker..chunks)
                        .step_by(workers)
                        .map(|chunk| {
                            let start = chunk * CHUNK;
                            let end = (start + CHUNK).min(records.len());
                            let keyed = (start..end)
                                .map(|index| {
                                    let record = records.record(index)?;
                                    let mut key = String::new();
                                    for column in keys {
                                        match record.get(column) {
                                            None | Some(PyValue::Null) => return Ok(None),
                                            Some(value) => {
                                                key.push_str(&value.sorted_dumps());
                                                key.push('\u{1}');
                                            }
                                        }
                                    }
                                    Ok(Some(key))
                                })
                                .collect();
                            (chunk, keyed)
                        })
                        .collect::<Vec<_>>()
                })
            })
            .collect();
        handles
            .into_iter()
            .flat_map(|h| h.join().expect("a key reader panicked"))
            .collect()
    });
    found.sort_by_key(|(chunk, _)| *chunk);
    let mut keyed = Vec::with_capacity(records.len());
    for (_, chunk) in found {
        keyed.extend(chunk?);
    }
    let mut last: std::collections::HashMap<&str, usize> =
        std::collections::HashMap::with_capacity(keyed.len());
    for (position, key) in keyed.iter().enumerate() {
        if let Some(key) = key {
            last.insert(key, position);
        }
    }
    Ok(keyed
        .iter()
        .enumerate()
        .filter(|(position, key)| key.as_deref().is_none_or(|k| last[k] == *position))
        .map(|(position, _)| position)
        .collect())
}

/// How a LOAD DATA attempt ended.
enum Loaded {
    /// Committed: the rows written.
    Written(u64),
    /// Rolled back: rows skipped or warned of, or a value only INSERT writes right.
    Unclean,
    /// The server or the client refused LOAD DATA itself.
    Refused,
    /// The rows stopped on their way; the connection is not to be trusted.
    Aborted,
}

/// One transaction: the batch's rows streamed into LOAD DATA as the encoders make them.
fn load_batch(
    handle: &Handle,
    conn: &mut Conn,
    encoder: &Encoder<'_>,
    records: &dyn Records,
    statement: &str,
    slice: usize,
    finish: &Finish<'_>,
) -> Result<Loaded, SingerError> {
    let stop = AtomicBool::new(false);
    let needs_insert = AtomicBool::new(false);
    let failure: std::sync::Mutex<Option<SingerError>> = std::sync::Mutex::new(None);
    let rows = std::sync::atomic::AtomicU64::new(0);
    let (sender, receiver) = tokio::sync::mpsc::channel::<std::io::Result<Bytes>>(4);
    std::thread::scope(|scope| {
        let receivers = spawn_encoders(scope, encoder, records, &stop);
        let chunks = records.len().div_ceil(CHUNK);
        let (needs_insert, failure, rows) = (&needs_insert, &failure, &rows);
        scope.spawn(move || {
            for chunk in 0..chunks {
                let abort = match receivers[chunk % receivers.len()].recv() {
                    Ok(Ok(Built::Rows(data, n))) => {
                        rows.fetch_add(n, Ordering::Relaxed);
                        // Each piece is one packet, which must fit max_allowed_packet.
                        let mut data = Bytes::from(data);
                        while !data.is_empty() {
                            let piece = data.split_to(slice.min(data.len()));
                            if sender.blocking_send(Ok(piece)).is_err() {
                                return;
                            }
                        }
                        continue;
                    }
                    Ok(Ok(Built::NeedsInsert)) => {
                        needs_insert.store(true, Ordering::Release);
                        "a value goes by INSERT"
                    }
                    Ok(Ok(Built::Statements(_))) | Err(_) => "an encoder stopped",
                    Ok(Err(e)) => {
                        *failure
                            .lock()
                            .unwrap_or_else(std::sync::PoisonError::into_inner) = Some(e);
                        "a record failed"
                    }
                };
                let _ = sender.blocking_send(Err(std::io::Error::other(abort)));
                return;
            }
        });
        let result = handle.block_on(async {
            conn.query_drop("START TRANSACTION")
                .await
                .map_err(|e| error("starting the transaction", &e))?;
            let stream = futures_util::stream::unfold(receiver, |mut receiver| async move {
                receiver.recv().await.map(|item| (item, receiver))
            });
            conn.set_infile_handler(async move { Ok(Box::pin(stream) as mysql_async::InfileData) });
            let loaded = conn.query_drop(statement).await;
            // A server that refuses the statement before asking for the rows leaves the
            // handler, and with it the rows' channel, on the connection: replaced, ours is
            // dropped and the threads sending into it stop.
            conn.set_infile_handler(async {
                Ok(Box::pin(futures_util::stream::empty()) as mysql_async::InfileData)
            });
            let clean = loaded.is_ok() && conn.get_warnings() == 0 && skipped(&conn.info()) == 0;
            if !clean {
                let _ = conn.query_drop("ROLLBACK").await;
                return Ok(match loaded {
                    Ok(()) => Loaded::Unclean,
                    Err(mysql_async::Error::Server(e)) if [1148, 2068, 3948].contains(&e.code) => {
                        Loaded::Refused
                    }
                    Err(mysql_async::Error::Server(_)) => Loaded::Unclean,
                    Err(e) if needs_insert.load(Ordering::Acquire) => {
                        let _ = e;
                        Loaded::Aborted
                    }
                    Err(e)
                        if failure
                            .lock()
                            .unwrap_or_else(std::sync::PoisonError::into_inner)
                            .is_some() =>
                    {
                        let _ = e;
                        Loaded::Aborted
                    }
                    Err(e) => return Err(error("loading the rows", &e)),
                });
            }
            if let Finish::Upsert { check, upsert } = finish {
                // Two staged rows of one key (by MySQL's collation, which the batch's own
                // keys cannot know) would be written in no set order: the batch goes by
                // INSERT, whose rows go in theirs.
                let distinct: Option<i64> = match conn.query_first(*check).await {
                    Ok(found) => found,
                    Err(e @ mysql_async::Error::Server(_)) => {
                        let _ = e;
                        None
                    }
                    Err(e) => return Err(error("checking the staged keys", &e)),
                };
                if distinct != Some(1) {
                    let _ = conn.query_drop("ROLLBACK").await;
                    return Ok(Loaded::Unclean);
                }
                match conn.query_drop(*upsert).await {
                    Ok(()) => {}
                    Err(mysql_async::Error::Server(_)) => {
                        let _ = conn.query_drop("ROLLBACK").await;
                        return Ok(Loaded::Unclean);
                    }
                    Err(e) => return Err(error("upserting the staged rows", &e)),
                }
            }
            conn.query_drop("COMMIT")
                .await
                .map_err(|e| error("committing the batch", &e))?;
            Ok(Loaded::Written(rows.load(Ordering::Relaxed)))
        });
        stop.store(true, Ordering::Release);
        result
    })
    .and_then(|loaded| match failure.into_inner().expect("not poisoned") {
        Some(e) => Err(e),
        None => Ok(loaded),
    })
}

/// `Skipped: N` of LOAD DATA's info line.
fn skipped(info: &str) -> u64 {
    info.split("Skipped:")
        .nth(1)
        .and_then(|rest| rest.split_whitespace().next())
        .and_then(|n| n.parse().ok())
        .unwrap_or(0)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn load_info_lines() {
        assert_eq!(
            skipped("Records: 3  Deleted: 0  Skipped: 2  Warnings: 2"),
            2
        );
        assert_eq!(skipped(""), 0);
    }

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
