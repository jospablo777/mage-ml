//! The PostgreSQL Singer destination (ADR-0050): what `destinations/postgresql` writes,
//! written by COPY.
//!
//! Each batch is one transaction: its records COPY into a temporary table typed as the
//! Python destination's CASTs typed them, then `INSERT ... SELECT` into the table, with
//! `ON CONFLICT` for unique constraints (the last record of a key, marked deletes as an
//! update of `_mage_deleted_at`). PostgreSQL reads every value from the same text the
//! Python destination put in its `CAST('...' AS type)`, and the same assignment casts take
//! it into the table's own column types.
//!
//! The connection is libpq's as psycopg2 made it: host, port, database, user and password
//! from the config; `PGHOST` when the host is empty, `PGPASSWORD` when the password is,
//! `PGSSLMODE` and `PGSSLROOTCERT` for TLS, `PGTZ`, `PGDATESTYLE` and `PGOPTIONS` for the
//! session (they decide how timestamps and dates are read).

use std::collections::HashMap;
use std::fmt::Write as _;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::time::Duration;

use futures_util::SinkExt;
use mage_singer::destination::{
    INTERNAL_CREATED_AT, INTERNAL_DELETED_AT, INTERNAL_TABLE_VERSION, Records, StreamSchema, Writer,
};
use mage_singer::postgres::{Naming, Postgres, alter_table, create_table, full_table_name, quote};
use mage_singer::records::write_cell;
use mage_singer::schema::{Column, columns};
use mage_singer::{PyValue, SingerError};
use tokio::runtime::Handle;
use tokio_postgres::{Client, Config};

/// Rows sent to the server per COPY message.
const COPY_CHUNK_BYTES: usize = 4 << 20;

fn error(context: &str, e: impl std::fmt::Display) -> SingerError {
    SingerError::Invalid(format!("{context}: {e}"))
}

/// A database error with PostgreSQL's own message and detail, as psycopg2 shows them.
/// PostgreSQL's error codes for failures that pass: connection exceptions (08), the server
/// shutting down or starting (57P01 to 57P03), too many connections and out of memory
/// (53300, 53200), serialization failures and deadlocks (40001, 40P01).
fn transient_code(code: &str) -> bool {
    code.starts_with("08")
        || matches!(
            code,
            "57P01" | "57P02" | "57P03" | "53300" | "53200" | "40001" | "40P01"
        )
}

/// Whether a client error may pass on its own: a lost or refused connection, a timeout,
/// or one of [`transient_code`]'s codes.
pub(crate) fn is_transient(e: &tokio_postgres::Error) -> bool {
    if let Some(db) = e.as_db_error() {
        return transient_code(db.code().code());
    }
    if e.is_closed() {
        return true;
    }
    let mut source = std::error::Error::source(e);
    while let Some(cause) = source {
        if cause.downcast_ref::<std::io::Error>().is_some() {
            return true;
        }
        source = cause.source();
    }
    // A timeout, or the connection ending mid-message.
    let text = e.to_string();
    text.contains("timed out")
        || text.contains("connection closed")
        || text.contains("unexpected EOF")
}

/// An error with what PostgreSQL said: its message, detail, hint and where (for COPY, the
/// line and column). Retryable when it may pass on its own.
pub(crate) fn db_error(context: &str, e: &tokio_postgres::Error) -> SingerError {
    let transient = is_transient(e);
    let message = if let Some(db) = e.as_db_error() {
        let mut message = format!("{context}: {}", db.message());
        if let Some(detail) = db.detail() {
            let _ = write!(message, " Detail: {detail}");
        }
        if let Some(hint) = db.hint() {
            let _ = write!(message, " Hint: {hint}");
        }
        if let Some(place) = db.where_() {
            let _ = write!(message, " Where: {place}");
        }
        message
    } else {
        let mut message = format!("{context}: {e}");
        let mut source = std::error::Error::source(&e);
        while let Some(cause) = source {
            let _ = write!(message, ": {cause}");
            source = cause.source();
        }
        message
    };
    if transient {
        SingerError::Retryable(message)
    } else {
        SingerError::Invalid(message)
    }
}

fn text_setting(config: &PyValue, key: &str) -> Option<String> {
    match config.get(key)? {
        PyValue::Null => None,
        PyValue::Str(s) => Some(s.clone()),
        other => other.py_str(),
    }
}

fn env(key: &str) -> Option<String> {
    std::env::var(key).ok().filter(|v| !v.is_empty())
}

/// singer-io tap-postgres's names for settings MageML has under its own (`SINGER_GAPS` E2):
/// `dbname` as `database`, `user` as `username`, one schema in `filter_schemas` as `schema`
/// (MageML's source reads one schema, so several are refused by name), `ssl` on as
/// `sslmode` require, as the tap connects. A MageML name given too wins.
/// `logical_poll_total_seconds` is read under the same name (`singer_log.rs`); the tap's other
/// tuning of its own reads (`itersize`, `max_run_seconds`, `break_at_end_lsn`) is not needed
/// and not read.
pub fn tap_postgres_config(mut config: PyValue) -> Result<PyValue, SingerError> {
    let missing = |config: &PyValue, key: &str| match config.get(key) {
        None | Some(PyValue::Null) => true,
        Some(PyValue::Str(s)) => s.is_empty(),
        Some(_) => false,
    };
    for (tap, ours) in [("dbname", "database"), ("user", "username")] {
        if missing(&config, ours)
            && let Some(value) = config.get(tap).filter(|v| !v.is_null()).cloned()
        {
            config.set(ours, value);
        }
    }
    if missing(&config, "schema")
        && let Some(PyValue::Str(filter)) = config.get("filter_schemas").cloned()
    {
        let schemas: Vec<&str> = filter
            .split(',')
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .collect();
        match schemas.as_slice() {
            [] => {}
            [one] => config.set("schema", PyValue::Str((*one).to_string())),
            _ => {
                return Err(SingerError::Invalid(format!(
                    "filter_schemas names {} schemas; MageML's PostgreSQL source reads one: \
                     set schema, and a source for each schema.",
                    schemas.len()
                )));
            }
        }
    }
    let ssl_on = match config.get("ssl") {
        Some(PyValue::Bool(on)) => *on,
        Some(PyValue::Str(s)) => matches!(s.to_lowercase().as_str(), "true" | "1" | "yes"),
        _ => false,
    };
    if ssl_on && missing(&config, "sslmode") {
        config.set("sslmode", PyValue::Str("require".into()));
    }
    Ok(config)
}

/// Connects as the Python destination's psycopg2 connection did.
pub async fn connect(config: &PyValue) -> Result<Client, SingerError> {
    let mut pg = Config::new();
    let host = text_setting(config, "host")
        .filter(|h| !h.is_empty())
        .or_else(|| env("PGHOST"))
        .unwrap_or_else(|| "localhost".into());
    pg.host(&host);
    let port = match text_setting(config, "port") {
        Some(p) if !p.is_empty() => p
            .parse::<u16>()
            .map_err(|_| SingerError::Invalid(format!("PostgreSQL port {p} is not a port.")))?,
        _ => env("PGPORT").and_then(|p| p.parse().ok()).unwrap_or(5432),
    };
    pg.port(port);
    if let Some(database) = text_setting(config, "database").filter(|d| !d.is_empty()) {
        pg.dbname(&database);
    }
    if let Some(user) = text_setting(config, "username").filter(|u| !u.is_empty()) {
        pg.user(&user);
    }
    if let Some(password) = text_setting(config, "password")
        .filter(|p| !p.is_empty())
        .or_else(|| env("PGPASSWORD"))
    {
        pg.password(password);
    }
    pg.application_name(env("PGAPPNAME").unwrap_or_else(|| "mageml-singer".into()));
    let mut options: Vec<String> = Vec::new();
    if let Some(timezone) = env("PGTZ") {
        options.push(format!("-c TimeZone={}", timezone.replace(' ', "\\ ")));
    }
    if let Some(datestyle) = env("PGDATESTYLE") {
        options.push(format!("-c DateStyle={}", datestyle.replace(' ', "\\ ")));
    }
    if let Some(extra) = env("PGOPTIONS") {
        options.push(extra);
    }
    if !options.is_empty() {
        pg.options(options.join(" "));
    }
    let timeout = env("PGCONNECT_TIMEOUT")
        .and_then(|t| t.parse::<u64>().ok())
        .filter(|t| *t > 0)
        .unwrap_or(30);
    pg.connect_timeout(Duration::from_secs(timeout));
    let sslmode = text_setting(config, "sslmode").or_else(|| env("PGSSLMODE"));
    let sslrootcert = text_setting(config, "sslrootcert").or_else(|| env("PGSSLROOTCERT"));
    let (mode, check, root) = mage_pg::tls_mode(sslmode.as_deref(), sslrootcert.as_deref())
        .map_err(|e| SingerError::Invalid(e.message))?;
    let connector = mage_pg::tls::connector(check, root.as_deref()).map_err(|e| error("TLS", e))?;
    pg.ssl_mode(mode);
    mage_pg::dead_peer_checks(&mut pg);
    let within = mage_pg::handshake_timeout(&pg);
    let (client, connection) = tokio::time::timeout(within, pg.connect(connector))
        .await
        .map_err(|_| {
            SingerError::Retryable(format!(
                "connecting to PostgreSQL at {host}:{port}: no answer within {} s",
                within.as_secs()
            ))
        })?
        .map_err(|e| db_error(&format!("connecting to PostgreSQL at {host}:{port}"), &e))?;
    tokio::spawn(async move {
        let _ = connection.await;
    });
    Ok(client)
}

/// The destination's table, as its config names it.
pub struct SingerPostgres {
    handle: Handle,
    client: Client,
    /// Kept to connect again after a lost connection.
    config: PyValue,
    schema: String,
    table: String,
    naming: Naming,
    skip_schema_creation: bool,
    /// The stream's columns, for the schema generation they were typed from.
    columns: Option<(String, u64, Vec<Column>)>,
    /// What the last look at the table found.
    table_shape: Option<TableShape>,
}

/// The table as PostgreSQL has it: each column's type, and whether COPY may write into it
/// as INSERT would.
#[derive(Debug, Clone, Default)]
struct TableShape {
    types: HashMap<String, String>,
    /// A rule on the table would see INSERT but not COPY.
    has_rules: bool,
    /// The mapped types as PostgreSQL names them (`TIMESTAMPTZ` is `timestamp with time
    /// zone`); None for a type it does not know.
    canonical: HashMap<String, Option<String>>,
    /// The column sets of the table's unique indexes, sorted: ON CONFLICT needs one.
    unique_sets: Vec<Vec<String>>,
}

impl SingerPostgres {
    /// Connects; `handle` runs the client while the caller blocks.
    pub fn connect(handle: Handle, config: &PyValue) -> Result<SingerPostgres, SingerError> {
        let schema = text_setting(config, "schema").ok_or_else(|| {
            SingerError::Invalid("The PostgreSQL destination needs schema in its config.".into())
        })?;
        let table = text_setting(config, "table").ok_or_else(|| {
            SingerError::Invalid("The PostgreSQL destination needs table in its config.".into())
        })?;
        let lower_case = config
            .get("lower_case")
            .or_else(|| config.get("use_lowercase"))
            .is_none_or(PyValue::truthy);
        let allow_reserved_words = config
            .get("allow_reserved_words")
            .is_some_and(PyValue::truthy);
        let skip_schema_creation = matches!(
            config.get("skip_schema_creation"),
            Some(PyValue::Bool(true))
        );
        let client = handle.block_on(connect(config))?;
        Ok(SingerPostgres {
            handle,
            client,
            config: config.clone(),
            schema,
            table,
            naming: Naming {
                lower_case,
                allow_reserved_words,
            },
            skip_schema_creation,
            columns: None,
            table_shape: None,
        })
    }

    pub fn full_table_name(&self) -> String {
        full_table_name(&self.schema, &self.table)
    }

    fn friendly_name(&self) -> String {
        format!("{}.{}", self.schema, self.table)
    }

    /// `--truncate_table`: empties the table before a `FULL_TABLE` sync; nothing when there
    /// is no table yet. The message to log.
    pub fn truncate(&mut self) -> Result<String, SingerError> {
        let full = self.full_table_name();
        let friendly = self.friendly_name();
        let (schema, table) = (self.schema.clone(), self.table.clone());
        let client = &self.client;
        self.handle.block_on(async move {
            if !table_exists(client, &schema, &table).await? {
                return Ok(format!(
                    "Table {friendly} does not exist yet, nothing to truncate."
                ));
            }
            client
                .batch_execute(&format!("TRUNCATE TABLE {full}"))
                .await
                .map_err(|e| db_error("truncating the table", &e))?;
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
        let found = columns(&stream.schema, &Postgres)?;
        self.columns = Some((stream.name.clone(), stream.generation, found.clone()));
        Ok(found)
    }
}

async fn table_exists(client: &Client, schema: &str, table: &str) -> Result<bool, SingerError> {
    let row = client
        .query_opt(
            "SELECT 1 FROM pg_tables WHERE schemaname = $1 AND tablename = $2",
            &[&schema, &table],
        )
        .await
        .map_err(|e| db_error("checking the table", &e))?;
    Ok(row.is_some())
}

/// Creates the schema and table, or adds the columns the table lacks, in one transaction
/// that holds a lock on the table's name: destinations writing one table at once (a
/// stream's batches in parallel) wait for each other instead of racing on CREATE TABLE.
async fn prepare_table(
    client: &mut Client,
    schema: &str,
    table: &str,
    naming: Naming,
    skip_schema_creation: bool,
    stream: &StreamSchema,
    columns: &[Column],
) -> Result<(), SingerError> {
    let full = full_table_name(schema, table);
    let transaction = client
        .transaction()
        .await
        .map_err(|e| db_error("starting the table's transaction", &e))?;
    transaction
        .execute(
            "SELECT pg_advisory_xact_lock(hashtextextended($1, 0))",
            &[&format!("mageml-singer:{full}")],
        )
        .await
        .map_err(|e| db_error("locking the table's name", &e))?;
    if !skip_schema_creation {
        transaction
            .batch_execute(&format!("CREATE SCHEMA IF NOT EXISTS {}", quote(schema)))
            .await
            .map_err(|e| db_error("creating the schema", &e))?;
    }
    if let Some(message) = naming.duplicate_columns(columns.iter().map(|c| c.name.as_str())) {
        return Err(SingerError::Invalid(message));
    }
    let exists = transaction
        .query_opt(
            "SELECT 1 FROM pg_tables WHERE schemaname = $1 AND tablename = $2",
            &[&schema, &table],
        )
        .await
        .map_err(|e| db_error("checking the table", &e))?
        .is_some();
    if exists {
        let rows = transaction
            .query(
                "SELECT a.attname::text, format_type(a.atttypid, a.atttypmod) \
                 FROM pg_attribute a JOIN pg_class c ON a.attrelid = c.oid \
                 JOIN pg_namespace n ON c.relnamespace = n.oid \
                 WHERE n.nspname = $2 AND c.relname = $1 AND a.attnum > 0 \
                 AND NOT a.attisdropped",
                &[&table, &schema],
            )
            .await
            .map_err(|e| db_error("reading the table's columns", &e))?;
        let current: Vec<String> = rows
            .iter()
            .map(|r| naming.clean(&r.get::<_, String>(0)))
            .collect();
        let table_types: HashMap<String, String> = rows
            .iter()
            .map(|r| (naming.clean(&r.get::<_, String>(0)), r.get::<_, String>(1)))
            .collect();
        if let Some(message) = type_clash(&full, columns, &table_types, naming) {
            return Err(SingerError::Invalid(message));
        }
        let new_columns: Vec<&Column> = columns
            .iter()
            .filter(|c| !current.contains(&naming.clean(&c.name)))
            .collect();
        if let Some(alter) = alter_table(&full, &new_columns, naming) {
            transaction
                .batch_execute(&alter)
                .await
                .map_err(|e| db_error("adding columns", &e))?;
        }
    } else {
        let ddl = create_table(
            &full,
            columns,
            &stream.unique_constraints,
            &stream.key_properties,
            naming,
        );
        transaction
            .batch_execute(&ddl)
            .await
            .map_err(|e| db_error("creating the table", &e))?;
    }
    transaction
        .commit()
        .await
        .map_err(|e| db_error("committing the table's changes", &e))
}

/// The table's column types, whether it has rules, and the mapped types' own names.
/// A stream column the table holds in a type that would change its values: numbers into a
/// whole-number column were rounded without a word (9.5 written as 10), and text into a
/// numeric column failed with PostgreSQL's cast error. Checked before any row is written.
fn type_clash(
    full_name: &str,
    columns: &[Column],
    table_types: &HashMap<String, String>,
    naming: Naming,
) -> Option<String> {
    const WHOLE: [&str; 3] = ["smallint", "integer", "bigint"];
    for column in columns.iter().filter(|c| !c.is_array()) {
        let name = naming.clean(&column.name);
        let Some(held) = table_types.get(&name) else {
            continue;
        };
        let sent = column.type_converted.to_lowercase();
        let numeric = WHOLE.contains(&held.as_str())
            || held == "double precision"
            || held == "real"
            || held.starts_with("numeric");
        let problem = if WHOLE.contains(&held.as_str())
            && (sent == "double precision" || sent == "numeric")
        {
            "its values would be rounded to whole numbers"
        } else if numeric && sent == "text" {
            "PostgreSQL does not write text into it"
        } else {
            continue;
        };
        return Some(format!(
            "Column {name:?} of {full_name} is {held}, and the stream now sends it as {sent}: \
             {problem}. Nothing was written. Change the column first (ALTER TABLE {full_name} \
             ALTER COLUMN \"{name}\" TYPE {sent} USING \"{name}\"::{sent}; it rewrites the \
             table), or keep the source's type."
        ));
    }
    None
}

async fn table_shape(
    client: &Client,
    schema: &str,
    table: &str,
    columns: &[Column],
) -> Result<TableShape, SingerError> {
    let rows = client
        .query(
            "SELECT a.attname::text, format_type(a.atttypid, a.atttypmod), c.relhasrules \
             FROM pg_attribute a JOIN pg_class c ON a.attrelid = c.oid \
             JOIN pg_namespace n ON c.relnamespace = n.oid \
             WHERE n.nspname = $1 AND c.relname = $2 AND a.attnum > 0 \
             AND NOT a.attisdropped",
            &[&schema, &table],
        )
        .await
        .map_err(|e| db_error("reading the table's columns", &e))?;
    let mut shape = TableShape {
        has_rules: rows.iter().any(|r| r.get::<_, bool>(2)),
        types: rows
            .iter()
            .map(|r| (r.get::<_, String>(0), r.get::<_, String>(1)))
            .collect(),
        canonical: HashMap::new(),
        unique_sets: Vec::new(),
    };
    let rows = client
        .query(
            "SELECT array_agg(a.attname::text ORDER BY a.attname) FROM pg_index i \
             JOIN pg_class c ON i.indrelid = c.oid \
             JOIN pg_namespace n ON c.relnamespace = n.oid \
             JOIN pg_attribute a ON a.attrelid = c.oid AND a.attnum = ANY(i.indkey) \
             WHERE n.nspname = $1 AND c.relname = $2 AND i.indisunique \
             AND i.indpred IS NULL GROUP BY i.indexrelid",
            &[&schema, &table],
        )
        .await
        .map_err(|e| db_error("reading the table's unique indexes", &e))?;
    shape.unique_sets = rows.iter().map(|r| r.get::<_, Vec<String>>(0)).collect();
    let mut mapped: Vec<String> = columns.iter().map(|c| c.type_converted.clone()).collect();
    mapped.sort();
    mapped.dedup();
    let rows = client
        .query(
            "SELECT t, format_type(to_regtype(t), NULL) FROM unnest($1::text[]) t",
            &[&mapped],
        )
        .await
        .map_err(|e| db_error("naming the column types", &e))?;
    shape.canonical = rows
        .iter()
        .map(|r| (r.get::<_, String>(0), r.get::<_, Option<String>>(1)))
        .collect();
    Ok(shape)
}

/// What a batch's COPY needs of the destination while its transaction holds the client.
struct Target<'a> {
    naming: Naming,
    shape: &'a TableShape,
    full_name: String,
}

impl Target<'_> {
    /// A column's staging type: the type Python CAST its text to, or, for an array, the
    /// table's own type (Python wrote array text the column read as it is).
    fn staging_type(&self, column: &Column) -> String {
        let clean = self.naming.clean(&column.name);
        let table_type = self.shape.types.get(&clean);
        if column.is_array() {
            table_type
                .cloned()
                .unwrap_or_else(|| column.type_converted.clone())
        } else if let Some(numeric) = table_type.filter(|t| {
            t.starts_with("numeric") && matches!(column.singer_type.as_str(), "number" | "integer")
        }) {
            // A number into a numeric column keeps every digit: staged as double precision,
            // as Python's CAST was, 1234567890123456.78 was written as .80 and
            // 9999999999999999.99 overflowed numeric(18, 2).
            numeric.clone()
        } else {
            column.type_converted.clone()
        }
    }

    /// Whether COPY into the table reads every value as the INSERT of the staged rows would:
    /// each column has its staging type, and no rule watches INSERTs.
    fn copies_directly(&self, columns: &[Column]) -> bool {
        !self.shape.has_rules
            && columns.iter().all(|column| {
                let Some(table_type) = self.shape.types.get(&self.naming.clean(&column.name))
                else {
                    return false;
                };
                if column.is_array() {
                    return true;
                }
                let canonical = self
                    .shape
                    .canonical
                    .get(&column.type_converted)
                    .and_then(Option::as_ref);
                // A number's text reads into a float or numeric column as it would through a
                // numeric staging column: a stream whose exact numbers (NUMERIC) go into a
                // table made with double precision before is copied straight in too.
                canonical == Some(table_type)
                    || (canonical.is_some_and(|c| c == "numeric")
                        && (table_type == "double precision"
                            || table_type == "real"
                            || table_type.starts_with("numeric")))
            })
    }
}

/// The rows one COPY writes: a batch's records (all, or those at some positions, some
/// replaced by merged records), or records held in memory.
#[derive(Clone, Copy)]
enum Rows<'a> {
    Batch {
        records: &'a dyn Records,
        positions: Option<&'a [usize]>,
        replaced: Option<&'a HashMap<usize, PyValue>>,
    },
    Held(&'a [PyValue]),
}

impl Rows<'_> {
    fn len(&self) -> usize {
        match self {
            Rows::Batch {
                records, positions, ..
            } => positions.map_or(records.len(), <[usize]>::len),
            Rows::Held(values) => values.len(),
        }
    }

    /// Appends the rows at `range` (of this list) as COPY text.
    fn encode(
        &self,
        columns: &[Column],
        range: std::ops::Range<usize>,
        out: &mut Vec<u8>,
    ) -> Result<(), SingerError> {
        let write_row = |record: &PyValue, out: &mut Vec<u8>| -> Result<(), SingerError> {
            for (i, column) in columns.iter().enumerate() {
                if i > 0 {
                    out.push(b'\t');
                }
                write_cell(column, record.get(&column.name), out)?;
            }
            out.push(b'\n');
            Ok(())
        };
        for at in range {
            match self {
                Rows::Held(values) => write_row(&values[at], out)?,
                Rows::Batch {
                    records,
                    positions,
                    replaced,
                } => {
                    let index = positions.map_or(at, |p| p[at]);
                    match replaced.and_then(|r| r.get(&index)) {
                        Some(value) => write_row(value, out)?,
                        None => write_row(&records.record(index)?, out)?,
                    }
                }
            }
        }
        Ok(())
    }
}

/// Encoded chunks by number, as the encoders send them.
type ChunkReceiver = tokio::sync::mpsc::Receiver<(usize, Result<Vec<u8>, SingerError>)>;

/// A chunk of keys, or the error that stopped reading it.
type KeyChunk = Result<Vec<Vec<String>>, SingerError>;

/// Records encoded per chunk: about 1 MB of COPY text for common rows.
const CHUNK_RECORDS: usize = 4096;

/// Encodes `rows` into COPY text on several threads, chunk by chunk; the chunks arrive in
/// order on the receiver. A worker stays at most a window of chunks ahead of the last one
/// sent, so memory holds a few chunks per worker whatever the batch's size. Workers stop
/// when `stop` is set or the receiver is gone.
fn spawn_encoders<'scope, 'env: 'scope>(
    scope: &'scope std::thread::Scope<'scope, 'env>,
    rows: Rows<'env>,
    columns: &'env [Column],
    sent: &'env AtomicUsize,
    stop: &'env AtomicBool,
) -> (usize, ChunkReceiver) {
    let total = rows.len();
    let chunks = total.div_ceil(CHUNK_RECORDS);
    let workers = std::thread::available_parallelism()
        .map_or(4, std::num::NonZero::get)
        .clamp(1, 8)
        .min(chunks.max(1));
    let window = workers * 2;
    let (sender, receiver) = tokio::sync::mpsc::channel(window);
    let next = std::sync::Arc::new(AtomicUsize::new(0));
    for _ in 0..workers {
        let sender = sender.clone();
        let next = next.clone();
        scope.spawn(move || {
            loop {
                let id = next.fetch_add(1, Ordering::Relaxed);
                if id >= chunks {
                    return;
                }
                while id >= sent.load(Ordering::Acquire) + window {
                    if stop.load(Ordering::Acquire) {
                        return;
                    }
                    std::thread::sleep(Duration::from_micros(100));
                }
                if stop.load(Ordering::Acquire) {
                    return;
                }
                let start = id * CHUNK_RECORDS;
                let end = (start + CHUNK_RECORDS).min(total);
                let mut buffer = Vec::with_capacity((end - start) * 256);
                let result = rows
                    .encode(columns, start..end, &mut buffer)
                    .map(|()| buffer);
                if sender.blocking_send((id, result)).is_err() {
                    return;
                }
            }
        });
    }
    (chunks, receiver)
}

/// COPYs the encoders' chunks into `into`, in order; the rows written.
async fn copy_chunks(
    transaction: &tokio_postgres::Transaction<'_>,
    into: &str,
    names: &[String],
    chunks: usize,
    receiver: &mut ChunkReceiver,
    sent: &AtomicUsize,
    total: usize,
) -> Result<u64, SingerError> {
    let sink = transaction
        .copy_in::<_, bytes::Bytes>(&format!("COPY {into} ({}) FROM STDIN", names.join(", ")))
        .await
        .map_err(|e| db_error("starting COPY", &e))?;
    futures_util::pin_mut!(sink);
    let mut waiting: std::collections::BTreeMap<usize, Vec<u8>> =
        std::collections::BTreeMap::default();
    let mut expected = 0;
    let mut pending_bytes: Vec<u8> = Vec::new();
    while expected < chunks {
        let Some((id, result)) = receiver.recv().await else {
            return Err(SingerError::Invalid(
                "the record encoders stopped early".into(),
            ));
        };
        waiting.insert(id, result?);
        while let Some(bytes) = waiting.remove(&expected) {
            pending_bytes.extend_from_slice(&bytes);
            expected += 1;
            sent.store(expected, Ordering::Release);
            if pending_bytes.len() >= COPY_CHUNK_BYTES || expected == chunks {
                sink.send(bytes::Bytes::from(std::mem::take(&mut pending_bytes)))
                    .await
                    .map_err(|e| db_error("sending rows", &e))?;
            }
        }
    }
    sink.finish()
        .await
        .map_err(|e| db_error("writing rows", &e))?;
    Ok(total as u64)
}

/// COPYs rows held in memory (marked deletes), on this thread.
async fn copy_held(
    transaction: &tokio_postgres::Transaction<'_>,
    into: &str,
    names: &[String],
    columns: &[Column],
    values: &[PyValue],
) -> Result<u64, SingerError> {
    let mut buffer = Vec::new();
    Rows::Held(values).encode(columns, 0..values.len(), &mut buffer)?;
    let sink = transaction
        .copy_in::<_, bytes::Bytes>(&format!("COPY {into} ({}) FROM STDIN", names.join(", ")))
        .await
        .map_err(|e| db_error("starting COPY", &e))?;
    futures_util::pin_mut!(sink);
    sink.send(bytes::Bytes::from(buffer))
        .await
        .map_err(|e| db_error("sending rows", &e))?;
    sink.finish()
        .await
        .map_err(|e| db_error("writing rows", &e))?;
    Ok(values.len() as u64)
}

/// A staging table for one INSERT, typed as Python's CASTs were.
async fn create_stage(
    target: &Target<'_>,
    transaction: &tokio_postgres::Transaction<'_>,
    stage: &str,
    columns: &[Column],
    names: &[String],
) -> Result<(), SingerError> {
    let definitions: Vec<String> = columns
        .iter()
        .zip(names)
        .map(|(column, name)| format!("{name} {}", target.staging_type(column)))
        .collect();
    transaction
        .batch_execute(&format!(
            "CREATE TEMP TABLE {stage} ({}) ON COMMIT DROP",
            definitions.join(", ")
        ))
        .await
        .map_err(|e| db_error("creating the staging table", &e))
}

/// The staged rows into the table: the rows inserted or updated.
async fn insert_staged(
    target: &Target<'_>,
    transaction: &tokio_postgres::Transaction<'_>,
    stage: &str,
    names: &[String],
    conflict: Option<(&[String], Option<&[String]>)>,
) -> Result<u64, SingerError> {
    let mut statement = format!(
        "INSERT INTO {} ({}) SELECT {} FROM {stage}",
        target.full_name,
        names.join(", "),
        names.join(", ")
    );
    if let Some((unique, update)) = conflict {
        let keys: Vec<String> = unique.iter().map(|c| target.naming.column(c)).collect();
        let _ = write!(statement, " ON CONFLICT ({})", keys.join(", "));
        match update {
            Some(update_columns) => {
                let sets: Vec<String> = update_columns
                    .iter()
                    .map(|c| {
                        let name = target.naming.column(c);
                        format!("{name} = EXCLUDED.{name}")
                    })
                    .collect();
                let _ = write!(statement, " DO UPDATE SET {}", sets.join(", "));
            }
            None => statement.push_str(" DO NOTHING"),
        }
    }
    transaction
        .execute(&statement, &[])
        .await
        .map_err(|e| db_error("inserting the rows", &e))
}

/// `latest_by_key` over a batch: the positions of the last record of each key that are not
/// marked deletes, the records that replace their line's own (merged), and the marked
/// deletes, merged with the earlier record of their key. Keys compare as Python compares
/// them (`json.dumps(value, sort_keys=True`)). Every record is read, so one that fails
/// fails the batch before anything is written.
struct Latest {
    positions: Vec<usize>,
    replaced: HashMap<usize, PyValue>,
    deletes: Vec<PyValue>,
}

/// Each record's key, read on several threads (the records are parsed for it).
fn keys_in_parallel(
    records: &dyn Records,
    unique: &[String],
) -> Result<Vec<Vec<String>>, SingerError> {
    let total = records.len();
    let chunks = total.div_ceil(CHUNK_RECORDS);
    let workers = std::thread::available_parallelism()
        .map_or(4, std::num::NonZero::get)
        .clamp(1, 8)
        .min(chunks.max(1));
    let next = AtomicUsize::new(0);
    let slots: Vec<std::sync::Mutex<Option<KeyChunk>>> =
        (0..chunks).map(|_| std::sync::Mutex::new(None)).collect();
    std::thread::scope(|scope| {
        for _ in 0..workers {
            scope.spawn(|| {
                loop {
                    let id = next.fetch_add(1, Ordering::Relaxed);
                    if id >= chunks {
                        return;
                    }
                    let start = id * CHUNK_RECORDS;
                    let end = (start + CHUNK_RECORDS).min(total);
                    let result = (start..end)
                        .map(|index| {
                            let record = records.record(index)?;
                            Ok(unique
                                .iter()
                                .map(|k| record.get(k).unwrap_or(&PyValue::Null).sorted_dumps())
                                .collect())
                        })
                        .collect();
                    *slots[id]
                        .lock()
                        .unwrap_or_else(std::sync::PoisonError::into_inner) = Some(result);
                }
            });
        }
    });
    let results: Vec<Option<KeyChunk>> = slots
        .into_iter()
        .map(|slot| slot.into_inner().expect("a slot"))
        .collect();
    let mut keys = Vec::with_capacity(total);
    for result in results {
        keys.extend(result.expect("every chunk read")?);
    }
    Ok(keys)
}

fn latest(
    records: &dyn Records,
    unique: &[String],
    deleted_column: Option<&str>,
) -> Result<Latest, SingerError> {
    if deleted_column.is_none() {
        // Without delete marks only positions matter: keys read in parallel, the last
        // position of each kept.
        let keys = keys_in_parallel(records, unique)?;
        let mut last: HashMap<&[String], usize> = HashMap::with_capacity(keys.len());
        for (index, key) in keys.iter().enumerate() {
            last.insert(key.as_slice(), index);
        }
        let mut positions: Vec<usize> = last.into_values().collect();
        positions.sort_unstable();
        return Ok(Latest {
            positions,
            replaced: HashMap::new(),
            deletes: Vec::new(),
        });
    }
    let mut last: HashMap<Vec<String>, (usize, Option<PyValue>)> = HashMap::new();
    for index in 0..records.len() {
        let record = records.record(index)?;
        let key: Vec<String> = unique
            .iter()
            .map(|k| record.get(k).unwrap_or(&PyValue::Null).sorted_dumps())
            .collect();
        let previous = last.remove(&key);
        let value = match deleted_column {
            None => None,
            Some(column) => {
                let deleted = record.get(column).is_some_and(PyValue::truthy);
                Some(match previous {
                    Some((_, Some(mut earlier))) if deleted => {
                        for (k, v) in record.as_dict().unwrap_or_default() {
                            if !v.is_null() {
                                earlier.set(k, v.clone());
                            }
                        }
                        earlier
                    }
                    _ => record,
                })
            }
        };
        last.insert(key, (index, value));
    }
    let mut positions = Vec::with_capacity(last.len());
    let mut replaced = HashMap::new();
    let mut deletes = Vec::new();
    for (index, value) in last.into_values() {
        match value {
            Some(value)
                if deleted_column.is_some_and(|c| value.get(c).is_some_and(PyValue::truthy)) =>
            {
                deletes.push(value);
            }
            Some(value) => {
                positions.push(index);
                replaced.insert(index, value);
            }
            None => positions.push(index),
        }
    }
    positions.sort_unstable();
    Ok(Latest {
        positions,
        replaced,
        deletes,
    })
}

async fn table_is_empty(
    transaction: &tokio_postgres::Transaction<'_>,
    full_name: &str,
) -> Result<bool, SingerError> {
    let row = transaction
        .query_opt(&format!("SELECT 1 FROM {full_name} LIMIT 1"), &[])
        .await
        .map_err(|e| db_error("looking into the table", &e))?;
    Ok(row.is_none())
}

/// Sets the flag when dropped, so encoders stop whichever way the COPY ends.
struct StopOnDrop<'a>(&'a AtomicBool);

impl Drop for StopOnDrop<'_> {
    fn drop(&mut self) {
        self.0.store(true, Ordering::Release);
    }
}

impl Writer for SingerPostgres {
    /// Values go to PostgreSQL as text ([`mage_singer::records::write_cell`]): a numeric
    /// column gets every digit of a number, which a float cut (1234567890123456.78 was
    /// written as .80, and 9999999999999999.99 overflowed a numeric(18, 2) column).
    fn exact_numbers(&self) -> bool {
        true
    }

    fn reconnect(&mut self) -> Result<(), SingerError> {
        self.client = self.handle.block_on(connect(&self.config))?;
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
        let full = self.full_table_name();
        let column = quote(&self.naming.clean(INTERNAL_TABLE_VERSION));
        let (schema, table) = (self.schema.clone(), self.table.clone());
        let client = &self.client;
        self.handle.block_on(async move {
            if !table_exists(client, &schema, &table).await? {
                return Ok(Some(0));
            }
            let removed = client
                .execute(
                    &format!("DELETE FROM {full} WHERE {column} IS NOT NULL AND {column} <> $1"),
                    &[&version],
                )
                .await
                .map_err(|e| db_error("removing the rows of other versions", &e))?;
            Ok(Some(removed))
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
        let unique = stream.unique_constraints.clone();
        let method = stream
            .unique_conflict_method
            .clone()
            .filter(|m| !m.is_empty());
        let update = method.as_deref() == Some("UPDATE");
        let upserting = !unique.is_empty() && method.is_some();
        let update_columns: Vec<String> = columns
            .iter()
            .map(|c| c.name.clone())
            .filter(|c| c != INTERNAL_CREATED_AT)
            .collect();
        let deleted_column = columns
            .iter()
            .any(|c| c.name == INTERNAL_DELETED_AT)
            .then_some(INTERNAL_DELETED_AT);
        // Upserts that update keep the last record of each key; read before any change.
        let chosen = if upserting && update {
            Some(latest(records, &unique, deleted_column)?)
        } else {
            None
        };
        let (schema, table) = (self.schema.clone(), self.table.clone());
        let naming = self.naming;
        let handle = self.handle.clone();
        if prepare || self.table_shape.is_none() {
            let skip_schema_creation = self.skip_schema_creation;
            let client = &mut self.client;
            let shape = handle.block_on(async {
                if prepare {
                    prepare_table(
                        client,
                        &schema,
                        &table,
                        naming,
                        skip_schema_creation,
                        stream,
                        &columns,
                    )
                    .await?;
                }
                table_shape(client, &schema, &table, &columns).await
            })?;
            self.table_shape = Some(shape);
        }
        let shape = self.table_shape.as_ref().expect("looked at");
        let target = Target {
            naming,
            shape,
            full_name: full_table_name(&schema, &table),
        };
        let names: Vec<String> = columns.iter().map(|c| naming.column(&c.name)).collect();
        let copies = target.copies_directly(&columns);
        let direct = !upserting && copies;
        // Upserts that update, into an empty table, insert every (deduplicated) row: they
        // may COPY straight in, when a unique index on the keys is there as ON CONFLICT
        // needs (without one Python's INSERT failed, and so does this path's).
        let mut unique_sorted: Vec<String> = unique.iter().map(|c| naming.clean(c)).collect();
        unique_sorted.sort();
        let may_fill_empty =
            upserting && update && copies && shape.unique_sets.contains(&unique_sorted);
        let rows = match &chosen {
            None => Rows::Batch {
                records,
                positions: None,
                replaced: None,
            },
            Some(latest) => Rows::Batch {
                records,
                positions: Some(&latest.positions),
                replaced: Some(&latest.replaced),
            },
        };
        let main_conflict: Option<(&[String], Option<&[String]>)> = upserting.then_some((
            unique.as_slice(),
            update.then_some(update_columns.as_slice()),
        ));
        let only_deleted = [INTERNAL_DELETED_AT.to_string()];
        let client = &mut self.client;
        let sent = AtomicUsize::new(0);
        let stop = AtomicBool::new(false);
        let columns = &columns;
        std::thread::scope(|scope| {
            let _stop = StopOnDrop(&stop);
            let (chunks, mut receiver) = spawn_encoders(scope, rows, columns, &sent, &stop);
            handle.block_on(async {
                let transaction = client
                    .transaction()
                    .await
                    .map_err(|e| db_error("starting the transaction", &e))?;
                let mut written = 0;
                let mut direct = direct;
                if may_fill_empty
                    && rows.len() > 0
                    && table_is_empty(&transaction, &target.full_name).await?
                {
                    // Writers of this table wait for this one; still empty under the lock,
                    // nothing can conflict.
                    transaction
                        .batch_execute(&format!(
                            "LOCK TABLE {} IN SHARE ROW EXCLUSIVE MODE",
                            target.full_name
                        ))
                        .await
                        .map_err(|e| db_error("locking the table", &e))?;
                    direct = table_is_empty(&transaction, &target.full_name).await?;
                }
                if direct {
                    written += copy_chunks(
                        &transaction,
                        &target.full_name,
                        &names,
                        chunks,
                        &mut receiver,
                        &sent,
                        rows.len(),
                    )
                    .await?;
                } else if rows.len() > 0 {
                    create_stage(&target, &transaction, "mage_singer_rows", columns, &names)
                        .await?;
                    copy_chunks(
                        &transaction,
                        "mage_singer_rows",
                        &names,
                        chunks,
                        &mut receiver,
                        &sent,
                        rows.len(),
                    )
                    .await?;
                    written += insert_staged(
                        &target,
                        &transaction,
                        "mage_singer_rows",
                        &names,
                        main_conflict,
                    )
                    .await?;
                }
                if let Some(latest) = &chosen
                    && !latest.deletes.is_empty()
                {
                    create_stage(
                        &target,
                        &transaction,
                        "mage_singer_deletes",
                        columns,
                        &names,
                    )
                    .await?;
                    copy_held(
                        &transaction,
                        "mage_singer_deletes",
                        &names,
                        columns,
                        &latest.deletes,
                    )
                    .await?;
                    written += insert_staged(
                        &target,
                        &transaction,
                        "mage_singer_deletes",
                        &names,
                        Some((unique.as_slice(), Some(only_deleted.as_slice()))),
                    )
                    .await?;
                }
                transaction
                    .commit()
                    .await
                    .map_err(|e| db_error("committing", &e))?;
                Ok(written)
            })
        })
    }
}

#[cfg(test)]
mod tap_config_tests {
    use super::*;

    fn read(text: &str) -> Result<PyValue, SingerError> {
        tap_postgres_config(PyValue::parse(text).unwrap())
    }

    #[test]
    fn tap_postgres_settings_take_their_place() {
        let config = read(
            r#"{"host": "db", "dbname": "shop", "user": "me", "filter_schemas": "sales", "ssl": "true", "itersize": 20000}"#,
        )
        .unwrap();
        for (key, want) in [
            ("database", "shop"),
            ("username", "me"),
            ("schema", "sales"),
            ("sslmode", "require"),
        ] {
            assert_eq!(
                config.get(key).and_then(PyValue::as_str),
                Some(want),
                "{key}"
            );
        }
        // MageML's own names win; ssl off adds nothing.
        let ours = read(
            r#"{"database": "d", "dbname": "x", "schema": "s", "filter_schemas": "a,b", "ssl": false}"#,
        )
        .unwrap();
        assert_eq!(ours.get("database").and_then(PyValue::as_str), Some("d"));
        assert_eq!(ours.get("schema").and_then(PyValue::as_str), Some("s"));
        assert!(ours.get("sslmode").is_none());
        let several = read(r#"{"filter_schemas": "a, b, c"}"#)
            .unwrap_err()
            .to_string();
        assert!(
            several.contains("filter_schemas names 3 schemas"),
            "{several}"
        );
    }
}
