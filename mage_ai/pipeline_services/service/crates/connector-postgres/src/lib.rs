//! PostgreSQL sink for streams; the change capture source is in [`cdc`].
//!
//! A batch is one transaction, committed before the batch is confirmed. Its messages, JSON
//! objects, go to PostgreSQL with COPY, each value as its text (numbers as the blocks wrote
//! their digits, strings unquoted, objects and arrays as JSON), and PostgreSQL reads each into
//! its column: numbers keep every digit, and a value that does not fit its column stops the
//! write with PostgreSQL's reason instead of being cut. Upserts COPY into a temporary table
//! first. A table with array columns gets the batch as one JSON array instead, read with
//! `jsonb_array_elements`.
//!
//! The table is made from the first batch when it does not exist, and a field the table does
//! not have adds a column, as streams change. Column names follow MageML's Python sink
//! (cleaned, lower case, reserved words prefixed with `_`), so the same stream writes the
//! same table from MageML and from a service. With `unique_constraints`, rows are upserts
//! (`unique_conflict_method`: `IGNORE`, the default, or `UPDATE`), so a replayed batch writes
//! nothing twice. With `history`, the table keeps every version of each key, for temporal
//! joins ([`history`]).
//!
//! Settings follow MageML's PostgreSQL sink: `host`, `port`, `database`, `username`,
//! `password`, `schema`, `table`, `unique_constraints`, `unique_conflict_method`,
//! `auto_clean_name`, `case_sensitive`, `allow_reserved_words`; and `sslmode`, `sslrootcert`
//! (a file, PEM, or base64 PEM), `connect_timeout`.

use std::fmt::Write as _;
pub mod cdc;
pub mod history;
pub mod lookup;
pub mod mirror;
mod replication;
pub mod singer;
mod singer_log;
pub mod singer_source;
pub mod transaction;

pub use mage_pg::connect_url;
use mage_pg::{tls, tls_mode};

use std::collections::BTreeMap;
use std::time::Duration;

use mage_stream_ports::sql::{Kind, clean_column};
use mage_stream_ports::{
    BatchMeta, BoxFuture, ConnectorError, RecordBatch, Sink, SinkCapabilities, read_envelope,
};
use serde_json::Value;
use serde_json::value::RawValue;
use tokio::sync::Mutex;
use tokio_postgres::types::Type;
use tokio_postgres::{Client, Config};

/// Change capture writes numbers with every digit (DECIMAL and NUMERIC): in a mirror or a
/// history, a number with a fraction and no exponent makes a NUMERIC column, which keeps them;
/// a DOUBLE PRECISION one keeps about 15 digits. Other sinks make doubles, as MageML's do.
fn exact(kind: Option<Kind>, raw: &str, change_capture: bool) -> Option<Kind> {
    match kind {
        Some(Kind::Double) if change_capture && !raw.contains(['e', 'E']) => Some(Kind::Numeric),
        other => other,
    }
}

// Settings here are read trimmed of the spaces around them (host, database and table
// names), as `text` throughout this crate.
use mage_stream_ports::settings::trimmed as text;

fn flag(config: &Value, key: &str, default: bool) -> bool {
    match config.get(key) {
        Some(Value::Bool(b)) => *b,
        Some(Value::String(s)) => matches!(s.to_ascii_lowercase().as_str(), "true" | "yes" | "1"),
        _ => default,
    }
}

/// A name as written in SQL: always quoted, so any name and case is exact.
fn quote(name: &str) -> String {
    format!("\"{}\"", name.replace('"', "\"\""))
}

/// A text literal.
fn literal(text: &str) -> String {
    format!("'{}'", text.replace('\'', "''"))
}

/// The PostgreSQL type of a column made from values of a kind.
fn pg_type(kind: Kind) -> &'static str {
    match kind {
        Kind::Boolean => "BOOLEAN",
        Kind::BigInt => "BIGINT",
        Kind::Double => "DOUBLE PRECISION",
        Kind::Numeric => "NUMERIC",
        Kind::Json => "JSONB",
        Kind::Text => "TEXT",
    }
}

/// How a column's value is read from a message `e`, by the column's type in the table.
fn read_expression(key: &str, column_type: &str) -> String {
    let key = literal(key);
    match column_type {
        "jsonb" | "json" => format!("(e->{key})::{column_type}"),
        "text" => format!("(e->>{key})"),
        t if t.ends_with("[]") => format!(
            "(SELECT array_agg(x::{elem}) FROM jsonb_array_elements_text(e->{key}) x)",
            elem = t.trim_end_matches("[]")
        ),
        t => format!("(e->>{key})::{t}"),
    }
}

#[derive(Debug, Clone)]
pub struct Settings {
    host: String,
    port: u16,
    database: String,
    user: String,
    password: Option<String>,
    schema: String,
    table: String,
    unique: Vec<String>,
    update: bool,
    case_sensitive: bool,
    auto_clean: bool,
    allow_reserved: bool,
    sslmode: Option<String>,
    sslrootcert: Option<String>,
    connect_timeout: Option<u64>,
    /// History mode: versions of each key (history.rs).
    history: Option<history::History>,
    /// Mirror mode: the table kept as its source is (mirror.rs).
    mirror: Option<mirror::Mirror>,
    /// The source table of a routed batch (`{_mage_table}`), which names its mirror key.
    source_table: Option<String>,
    /// `rescued_data_column`: values the table refuses go there, as JSONB.
    rescue: Option<String>,
}

impl Settings {
    pub fn new(config: &Value) -> Result<Settings, ConnectorError> {
        let need = |key: &str| {
            text(config, key)
                .ok_or_else(|| ConnectorError::fatal(format!("PostgreSQL settings need {key}.")))
        };
        let unique = match config.get("unique_constraints") {
            Some(Value::Array(items)) => items
                .iter()
                .filter_map(|v| v.as_str().map(str::to_string))
                .collect(),
            _ => Vec::new(),
        };
        let method = text(config, "unique_conflict_method")
            .unwrap_or_else(|| "IGNORE".into())
            .to_ascii_uppercase();
        if method != "IGNORE" && method != "UPDATE" {
            return Err(ConnectorError::fatal(
                "PostgreSQL unique_conflict_method is IGNORE or UPDATE.",
            ));
        }
        let port = text(config, "port")
            .unwrap_or_else(|| "5432".into())
            .parse::<u16>()
            .map_err(|_| ConnectorError::fatal("PostgreSQL port is a number."))?;
        let history = history::History::from_config(config)?;
        if history.is_some() && !unique.is_empty() {
            return Err(ConnectorError::fatal(
                "PostgreSQL history keeps every version of a key; it takes no \
                 unique_constraints.",
            ));
        }
        let rescue = mage_stream_ports::rescue::setting(config, "PostgreSQL")?;
        let mirror = mirror::Mirror::from_config(config)?;
        if rescue.is_some() && (history.is_some() || mirror.is_some()) {
            return Err(ConnectorError::fatal(
                "PostgreSQL rescued_data_column works with plain and upsert tables, not with \
                 history or mirror.",
            ));
        }
        if mirror.is_some() && (history.is_some() || !unique.is_empty()) {
            return Err(ConnectorError::fatal(
                "PostgreSQL mirror upserts by its own key; it takes no history or \
                 unique_constraints.",
            ));
        }
        Ok(Settings {
            host: need("host")?,
            port,
            database: need("database")?,
            user: text(config, "username")
                .or_else(|| text(config, "user"))
                .ok_or_else(|| ConnectorError::fatal("PostgreSQL settings need username."))?,
            password: text(config, "password"),
            schema: text(config, "schema").unwrap_or_else(|| "public".into()),
            table: need("table")?,
            unique,
            update: method == "UPDATE",
            case_sensitive: flag(config, "case_sensitive", false),
            auto_clean: flag(config, "auto_clean_name", true),
            allow_reserved: flag(config, "allow_reserved_words", false),
            sslmode: text(config, "sslmode"),
            sslrootcert: text(config, "sslrootcert"),
            connect_timeout: text(config, "connect_timeout").and_then(|t| t.parse().ok()),
            history,
            mirror,
            source_table: None,
            rescue,
        })
    }

    fn column(&self, key: &str) -> String {
        if self.auto_clean {
            clean_column(key, self.case_sensitive, self.allow_reserved)
        } else {
            key.to_string()
        }
    }

    fn label(&self) -> String {
        format!(
            "{}.{} on {}:{}/{}",
            self.schema, self.table, self.host, self.port, self.database
        )
    }

    fn full_table(&self) -> String {
        format!("{}.{}", quote(&self.schema), quote(&self.table))
    }
}

fn classify(context: &str, error: &tokio_postgres::Error) -> ConnectorError {
    let message = format!("PostgreSQL {context}: {}", describe(error));
    let retryable = match error.code() {
        Some(code) => {
            let code = code.code();
            code.starts_with("08")
                || code.starts_with("53")
                || code.starts_with("57P")
                || code == "40001"
                || code == "40P01"
        }
        // No SQL state: the connection failed or closed.
        None => true,
    };
    if retryable {
        ConnectorError::retryable(message)
    } else {
        ConnectorError::fatal(message)
    }
}

fn describe(error: &tokio_postgres::Error) -> String {
    if let Some(db) = error.as_db_error() {
        let mut text = db.message().to_string();
        if let Some(detail) = db.detail() {
            let _ = write!(text, " ({detail})");
        }
        text
    } else {
        let mut text = error.to_string();
        let mut source = std::error::Error::source(error);
        while let Some(inner) = source {
            let _ = write!(text, ": {inner}");
            source = inner.source();
        }
        text
    }
}

pub struct PgSink {
    settings: Settings,
    client: Mutex<Option<Client>>,
    /// Exactly-once: the stream's transaction, which the sink writes in.
    shared: Option<std::sync::Arc<transaction::PgTransaction>>,
}

impl PgSink {
    pub fn new(config: &Value) -> Result<PgSink, ConnectorError> {
        let settings = Settings::new(config)?;
        // Checked now, so a bad mode or certificate stops the service at start-up.
        tls_for(&settings)?;
        Ok(PgSink {
            settings,
            client: Mutex::new(None),
            shared: None,
        })
    }

    async fn connect(&self) -> Result<Client, ConnectorError> {
        connect(&self.settings).await
    }
}

/// The name the engine's connections show in `pg_stat_activity`: `PGAPPNAME`, as libpq
/// reads it, else `mage-stream`.
pub(crate) fn application_name() -> String {
    std::env::var("PGAPPNAME")
        .ok()
        .filter(|name| !name.trim().is_empty())
        .unwrap_or_else(|| "mage-stream".to_string())
}

/// A connection with the settings' database and credentials.
async fn connect(settings: &Settings) -> Result<Client, ConnectorError> {
    let mut config = Config::new();
    config
        .host(&settings.host)
        .port(settings.port)
        .dbname(&settings.database)
        .user(&settings.user)
        .application_name(application_name());
    if let Some(password) = &settings.password {
        config.password(password);
    }
    if let Some(seconds) = settings.connect_timeout {
        config.connect_timeout(Duration::from_secs(seconds));
    }
    let (mode, connector) = tls_for(settings)?;
    config.ssl_mode(mode);
    mage_pg::dead_peer_checks(&mut config);
    let within = mage_pg::handshake_timeout(&config);
    let (client, connection) = tokio::time::timeout(within, config.connect(connector))
        .await
        .map_err(|_| {
            ConnectorError::retryable(format!(
                "PostgreSQL: connecting to {} had no answer within {} s",
                settings.label(),
                within.as_secs()
            ))
        })?
        .map_err(|e| classify(&format!("connecting to {}", settings.label()), &e))?;
    tokio::spawn(async move {
        let _ = connection.await;
    });
    Ok(client)
}

impl PgSink {
    /// The table's columns and their types, empty when it does not exist.
    async fn columns(
        client: &impl tokio_postgres::GenericClient,
        settings: &Settings,
    ) -> Result<BTreeMap<String, String>, ConnectorError> {
        let rows = client
            .query(
                "SELECT a.attname, format_type(a.atttypid, a.atttypmod) FROM pg_attribute a \
                 JOIN pg_class c ON c.oid = a.attrelid JOIN pg_namespace n ON n.oid = \
                 c.relnamespace WHERE n.nspname = $1 AND c.relname = $2 AND a.attnum > 0 AND \
                 NOT a.attisdropped",
                &[&settings.schema, &settings.table],
            )
            .await
            .map_err(|e| classify("reading the table's columns", &e))?;
        Ok(rows.iter().map(|r| (r.get(0), r.get(1))).collect())
    }

    /// A batch in its own transaction.
    async fn write_batch(&self, client: &Client, values: &[Vec<u8>]) -> Result<(), ConnectorError> {
        client
            .batch_execute("BEGIN")
            .await
            .map_err(|e| classify("starting a transaction", &e))?;
        let written = self.write_rows(client, values).await;
        let done = match written {
            Ok(()) => client
                .batch_execute("COMMIT")
                .await
                .map_err(|e| classify("committing", &e)),
            Err(error) => Err(error),
        };
        if done.is_err() {
            // Nothing of the batch stays; a closed connection is replaced by the caller.
            let _ = client.batch_execute("ROLLBACK").await;
        }
        done
    }

    /// A batch's rows, in the transaction open on `client` (the batch's own, or the stream's
    /// with exactly-once delivery).
    async fn write_rows(&self, client: &Client, values: &[Vec<u8>]) -> Result<(), ConnectorError> {
        let settings = &self.settings;
        if settings.table.contains('{') {
            return self.write_routed(client, values).await;
        }
        let BatchFields {
            ops,
            keys,
            kinds,
            mut rows,
        } = BatchFields::read(settings, values)?;
        for unique in &settings.unique {
            if !keys.contains_key(&settings.column(unique)) && !keys.contains_key(unique) {
                return Err(ConnectorError::fatal(format!(
                    "PostgreSQL: the unique constraint column {unique} is not in the messages"
                )));
            }
        }
        let unique: Vec<String> = match &settings.mirror {
            Some(mirror) => mirror
                .key_of(settings.source_table.as_deref().unwrap_or(&settings.table))?
                .to_vec(),
            None => settings.unique.clone(),
        };
        let columns = Self::table_with(client, settings, &kinds, &unique).await?;
        if let Some(history) = &settings.history {
            return self
                .write_history(client, history, columns, &keys, &rows, values)
                .await;
        }
        if let Some(mirror) = &settings.mirror {
            return self
                .write_mirror(client, mirror, &columns, &keys, &rows, values, &ops)
                .await;
        }
        let names: Vec<&String> = keys.keys().collect();
        let types: Vec<&str> = names
            .iter()
            .map(|column| columns.get(*column).map_or("text", String::as_str))
            .collect();
        if !types.iter().any(|t| t.ends_with("[]")) {
            return self
                .copy_rows(client, &names, &types, &keys, &mut rows)
                .await;
        }
        // Array columns: the rows as one JSON array, read by an INSERT ... SELECT.
        let sql = insert_from_json(settings, &names, &columns, &keys);
        let statement = client
            .prepare_typed(&sql, &[Type::TEXT])
            .await
            .map_err(|e| classify(&format!("preparing the write to {}", settings.label()), &e))?;
        client
            .execute(&statement, &[&json_array(values)])
            .await
            .map_err(|e| classify(&format!("writing to {}", settings.label()), &e))?;
        Ok(())
    }

    /// The table's columns, after it is created for the batch's columns (with its unique
    /// key) or given the columns it lacks.
    async fn table_with(
        client: &Client,
        settings: &Settings,
        kinds: &BTreeMap<String, Option<Kind>>,
        unique: &[String],
    ) -> Result<BTreeMap<String, String>, ConnectorError> {
        let columns = Self::columns(client, settings).await?;
        if columns.is_empty() {
            let definitions: Vec<String> = kinds
                .iter()
                .map(|(column, kind)| {
                    let not_null = if unique.iter().any(|u| &settings.column(u) == column) {
                        " NOT NULL"
                    } else {
                        ""
                    };
                    format!(
                        "{} {}{not_null}",
                        quote(column),
                        pg_type(kind.unwrap_or(Kind::Text))
                    )
                })
                .chain((!unique.is_empty()).then(|| {
                    format!(
                        "UNIQUE ({})",
                        unique
                            .iter()
                            .map(|u| quote(&settings.column(u)))
                            .collect::<Vec<_>>()
                            .join(", ")
                    )
                }))
                .collect();
            client
                .batch_execute(&format!(
                    "CREATE SCHEMA IF NOT EXISTS {}; CREATE TABLE IF NOT EXISTS {} ({})",
                    quote(&settings.schema),
                    settings.full_table(),
                    definitions.join(", ")
                ))
                .await
                .map_err(|e| classify(&format!("creating {}", settings.label()), &e))?;
            return Self::columns(client, settings).await;
        }
        let missing: Vec<String> = kinds
            .iter()
            .filter(|(column, _)| !columns.contains_key(*column))
            .map(|(column, kind)| {
                format!(
                    "ADD COLUMN IF NOT EXISTS {} {}",
                    quote(column),
                    pg_type(kind.unwrap_or(Kind::Text))
                )
            })
            .collect();
        if missing.is_empty() {
            return Ok(columns);
        }
        client
            .batch_execute(&format!(
                "ALTER TABLE {} {}",
                settings.full_table(),
                missing.join(", ")
            ))
            .await
            .map_err(|e| classify("adding columns", &e))?;
        Self::columns(client, settings).await
    }
}

/// A batch's messages read as objects: their fields, the column each becomes, the type
/// the values ask for, and in mirror mode each row's change operation.
struct BatchFields {
    ops: Vec<String>,
    /// Column to field.
    keys: BTreeMap<String, String>,
    kinds: BTreeMap<String, Option<Kind>>,
    rows: Vec<BTreeMap<String, Box<RawValue>>>,
}

impl BatchFields {
    fn read(settings: &Settings, values: &[Vec<u8>]) -> Result<BatchFields, ConnectorError> {
        let mut batch = BatchFields {
            ops: Vec::new(),
            keys: BTreeMap::new(),
            kinds: BTreeMap::new(),
            rows: Vec::with_capacity(values.len()),
        };
        if let Some(rescue) = &settings.rescue {
            // The column is there for every batch; rows get a value only when rescued.
            batch.keys.insert(settings.column(rescue), rescue.clone());
            batch
                .kinds
                .insert(settings.column(rescue), Some(Kind::Json));
        }
        for (row, value) in values.iter().enumerate() {
            let text = std::str::from_utf8(value).map_err(|_| {
                ConnectorError::fatal(format!("PostgreSQL: row {row} is not UTF-8"))
            })?;
            let mut fields: BTreeMap<String, Box<RawValue>> =
                serde_json::from_str(text).map_err(|_| {
                    ConnectorError::fatal(format!(
                        "PostgreSQL: row {row} is not a JSON object; the sink writes objects"
                    ))
                })?;
            if settings.mirror.is_some() {
                batch.ops.push(
                    fields
                        .get(mirror::OPERATION)
                        .and_then(|v| serde_json::from_str::<String>(v.get()).ok())
                        .unwrap_or_default(),
                );
                for name in mirror::NOT_COLUMNS {
                    fields.remove(name);
                }
            }
            for (key, raw) in &fields {
                batch.field(settings, key, raw)?;
            }
            batch.rows.push(fields);
        }
        Ok(batch)
    }

    /// A field of a message: its column, which no other field may take, and its type,
    /// widened over the batch.
    fn field(
        &mut self,
        settings: &Settings,
        key: &str,
        raw: &RawValue,
    ) -> Result<(), ConnectorError> {
        let column = settings.column(key);
        match self.keys.get(&column) {
            Some(other) if other != key => {
                return Err(ConnectorError::fatal(format!(
                    "PostgreSQL: fields {other:?} and {key:?} both become column {column}; \
                     rename one, or set auto_clean_name: false"
                )));
            }
            _ => {
                self.keys.insert(column.clone(), key.to_string());
            }
        }
        let kind = exact(
            Kind::of(raw.get()),
            raw.get(),
            settings.mirror.is_some() || settings.history.is_some(),
        );
        let entry = self.kinds.entry(column).or_insert(None);
        *entry = match (*entry, kind) {
            (Some(a), Some(b)) => Some(a.merge(b)),
            (a, b) => a.or(b),
        };
        Ok(())
    }
}

/// The INSERT of rows given as one JSON array (`$1`), each column read as its type; with a
/// unique key, the last message of a key in the batch wins, and conflicts update or skip.
fn insert_from_json(
    settings: &Settings,
    names: &[&String],
    columns: &BTreeMap<String, String>,
    keys: &BTreeMap<String, String>,
) -> String {
    let expressions: Vec<String> = names
        .iter()
        .map(|column| {
            let column_type = columns.get(*column).map_or("text", String::as_str);
            format!(
                "{} AS {}",
                read_expression(&keys[*column], column_type),
                quote(column)
            )
        })
        .collect();
    let target: Vec<String> = names.iter().map(|c| quote(c)).collect();
    let unique: Vec<String> = settings
        .unique
        .iter()
        .map(|u| quote(&settings.column(u)))
        .collect();
    if unique.is_empty() {
        return format!(
            "INSERT INTO {} ({}) SELECT {} FROM jsonb_array_elements($1::jsonb) AS e",
            settings.full_table(),
            target.join(", "),
            expressions.join(", ")
        );
    }
    // A key twice in one batch: the last message wins, as it would one by one.
    let mut sql = format!(
        "INSERT INTO {table} ({cols}) SELECT {cols} FROM (SELECT DISTINCT ON ({keys}) * \
         FROM (SELECT {exprs}, n FROM jsonb_array_elements($1::jsonb) WITH ORDINALITY \
         AS m(e, n)) AS r ORDER BY {keys}, n DESC) AS d",
        table = settings.full_table(),
        cols = target.join(", "),
        keys = unique.join(", "),
        exprs = expressions.join(", ")
    );
    let updates: Vec<String> = target
        .iter()
        .filter(|c| !unique.contains(c))
        .map(|c| format!("{c} = EXCLUDED.{c}"))
        .collect();
    if settings.update && !updates.is_empty() {
        let _ = write!(
            sql,
            " ON CONFLICT ({}) DO UPDATE SET {}",
            unique.join(", "),
            updates.join(", ")
        );
    } else {
        let _ = write!(sql, " ON CONFLICT ({}) DO NOTHING", unique.join(", "));
    }
    sql
}

/// The messages as one JSON array, the bytes as the blocks made them (checked UTF-8).
fn json_array(values: &[Vec<u8>]) -> String {
    let mut array = Vec::with_capacity(values.iter().map(|v| v.len() + 1).sum::<usize>() + 2);
    array.push(b'[');
    for (index, value) in values.iter().enumerate() {
        if index > 0 {
            array.push(b',');
        }
        array.extend_from_slice(value);
    }
    array.push(b']');
    String::from_utf8(array).expect("checked UTF-8 rows")
}

impl PgSink {
    /// A batch whose table names `{_mage_table}`: each source table's changes into its own
    /// table, in the same transaction.
    async fn write_routed(
        &self,
        client: &Client,
        values: &[Vec<u8>],
    ) -> Result<(), ConnectorError> {
        // By table: the destination table and the source table it mirrors.
        let mut groups: BTreeMap<(String, String), Vec<Vec<u8>>> = BTreeMap::new();
        for (row, value) in values.iter().enumerate() {
            let fields: BTreeMap<String, Box<RawValue>> =
                serde_json::from_slice(value).map_err(|_| {
                    ConnectorError::fatal(format!(
                        "PostgreSQL: row {row} is not a JSON object; the sink writes objects"
                    ))
                })?;
            let table = mirror::routed(&self.settings.table, &fields).unwrap_or_default();
            if table.is_empty() || table.contains('{') {
                return Err(ConnectorError::fatal(format!(
                    "PostgreSQL: row {row} has no _mage_table to name its table {} with",
                    self.settings.table
                )));
            }
            let source = fields
                .get("_mage_table")
                .and_then(|v| serde_json::from_str::<String>(v.get()).ok())
                .unwrap_or_default();
            groups
                .entry((table, source))
                .or_default()
                .push(value.clone());
        }
        for ((table, source), rows) in groups {
            let mut settings = self.settings.clone();
            settings.table = table;
            settings.source_table = Some(source);
            let sink = PgSink {
                settings,
                client: Mutex::new(None),
                shared: None,
            };
            Box::pin(sink.write_rows(client, &rows)).await?;
        }
        Ok(())
    }

    /// The rows by COPY: into the table, or for upserts into a temporary table, then into the
    /// table with the last message of each key, as one by one.
    async fn copy_rows(
        &self,
        client: &Client,
        names: &[&String],
        types: &[&str],
        keys: &BTreeMap<String, String>,
        rows: &mut [BTreeMap<String, Box<RawValue>>],
    ) -> Result<(), ConnectorError> {
        let settings = &self.settings;
        let target: Vec<String> = names.iter().map(|c| quote(c)).collect();
        let unique: Vec<String> = settings
            .unique
            .iter()
            .map(|u| quote(&settings.column(u)))
            .collect();
        let copy = if unique.is_empty() {
            format!(
                "COPY {} ({}) FROM STDIN",
                settings.full_table(),
                target.join(", ")
            )
        } else {
            // The columns the messages have, without their constraints: LIKE took NOT NULL
            // and left the defaults, and a column the messages leave to its default was
            // refused here though the table takes the row.
            client
                .batch_execute(&format!(
                    "CREATE TEMP TABLE mage_stage ON COMMIT DROP AS \
                     SELECT {}, NULL::bigint AS \"__mage_row\" FROM {} WITH NO DATA",
                    target.join(", "),
                    settings.full_table()
                ))
                .await
                .map_err(|e| classify("staging the batch", &e))?;
            format!(
                "COPY mage_stage ({}, \"__mage_row\") FROM STDIN",
                target.join(", ")
            )
        };
        let mut rescued = 0usize;
        loop {
            let data = copy_data(names, types, keys, rows, !unique.is_empty());
            let Some(rescue) = &settings.rescue else {
                send_copy(client, &copy, data)
                    .await
                    .map_err(|e| classify(&format!("writing to {}", settings.label()), &e))?;
                break;
            };
            // The COPY in a savepoint: a value it refuses is rescued and the COPY sent again.
            client
                .batch_execute("SAVEPOINT mage_rescue")
                .await
                .map_err(|e| classify("writing", &e))?;
            match send_copy(client, &copy, data).await {
                Ok(()) => {
                    client
                        .batch_execute("RELEASE SAVEPOINT mage_rescue")
                        .await
                        .map_err(|e| classify("writing", &e))?;
                    break;
                }
                Err(error) => {
                    let refused = refused_value(&error);
                    let Some((line, column)) = refused.filter(|_| rescued < MAX_RESCUED) else {
                        return Err(classify(
                            &format!("writing to {}", settings.label()),
                            &error,
                        ));
                    };
                    client
                        .batch_execute("ROLLBACK TO SAVEPOINT mage_rescue")
                        .await
                        .map_err(|e| classify("writing", &e))?;
                    let (Some(row), Some(key)) = (rows.get_mut(line - 1), keys.get(&column)) else {
                        return Err(classify(
                            &format!("writing to {}", settings.label()),
                            &error,
                        ));
                    };
                    if key == rescue || !rescue_field(row, key, rescue) {
                        return Err(classify(
                            &format!("writing to {}", settings.label()),
                            &error,
                        ));
                    }
                    rescued += 1;
                }
            }
        }
        if unique.is_empty() {
            return Ok(());
        }
        let updates: Vec<String> = target
            .iter()
            .filter(|c| !unique.contains(c))
            .map(|c| format!("{c} = EXCLUDED.{c}"))
            .collect();
        let conflict = if settings.update && !updates.is_empty() {
            format!(
                "ON CONFLICT ({}) DO UPDATE SET {}",
                unique.join(", "),
                updates.join(", ")
            )
        } else {
            format!("ON CONFLICT ({}) DO NOTHING", unique.join(", "))
        };
        // A key twice in one batch: the last message wins, as it would one by one.
        client
            .batch_execute(&format!(
                "INSERT INTO {table} ({cols}) SELECT {cols} FROM (SELECT DISTINCT ON ({keys}) * \
                 FROM mage_stage ORDER BY {keys}, \"__mage_row\" DESC) AS d {conflict}; \
                 DROP TABLE mage_stage",
                table = settings.full_table(),
                cols = target.join(", "),
                keys = unique.join(", "),
            ))
            .await
            .map_err(|e| classify(&format!("writing to {}", settings.label()), &e))
    }
}

/// Values a batch may rescue before it fails: more is a wrong table, not bad values.
const MAX_RESCUED: usize = 1000;

/// The batch's rows in COPY's text format, with the row's index for upserts.
fn copy_data(
    names: &[&String],
    types: &[&str],
    keys: &BTreeMap<String, String>,
    rows: &[BTreeMap<String, Box<RawValue>>],
    numbered: bool,
) -> Vec<u8> {
    let mut data = Vec::with_capacity(rows.len() * 64);
    for (index, row) in rows.iter().enumerate() {
        for (position, (column, column_type)) in names.iter().zip(types).enumerate() {
            if position > 0 {
                data.push(b'\t');
            }
            copy_field(
                &mut data,
                row.get(&keys[*column]).map(AsRef::as_ref),
                column_type,
            );
        }
        if numbered {
            data.extend_from_slice(format!("\t{index}").as_bytes());
        }
        data.push(b'\n');
    }
    data
}

async fn send_copy(
    client: &Client,
    copy: &str,
    data: Vec<u8>,
) -> Result<(), tokio_postgres::Error> {
    use futures_util::SinkExt;

    let sink = client.copy_in::<_, bytes::Bytes>(copy).await?;
    futures_util::pin_mut!(sink);
    sink.send(bytes::Bytes::from(data)).await?;
    sink.finish().await?;
    Ok(())
}

/// The line (from 1) and column of a value COPY refused (a data exception, SQLSTATE 22),
/// read from the error's context: `COPY t, line 3, column amount: "12,5"`.
fn refused_value(error: &tokio_postgres::Error) -> Option<(usize, String)> {
    let db = error.as_db_error()?;
    if !db.code().code().starts_with("22") {
        return None;
    }
    let context = db.where_()?;
    let rest = &context[context.find(", line ")? + ", line ".len()..];
    let (line, rest) = rest.split_once(", column ")?;
    let column = rest.split_once(':').map_or(rest, |(c, _)| c).trim();
    Some((line.trim().parse().ok()?, column.to_string()))
}

/// Moves the row's field `key` into its rescue object (`rescue`, JSON); false when the row
/// has no such field.
fn rescue_field(row: &mut BTreeMap<String, Box<RawValue>>, key: &str, rescue: &str) -> bool {
    let Some(value) = row.remove(key) else {
        return false;
    };
    let mut object: serde_json::Map<String, Value> = row
        .get(rescue)
        .and_then(|raw| serde_json::from_str(raw.get()).ok())
        .unwrap_or_default();
    object.insert(
        key.to_string(),
        serde_json::from_str(value.get()).unwrap_or(Value::Null),
    );
    let text = Value::Object(object).to_string();
    match RawValue::from_string(text) {
        Ok(raw) => {
            row.insert(rescue.to_string(), raw);
            true
        }
        Err(_) => false,
    }
}

/// A value in COPY's text format, read as `(e->>key)::type` would read it: null and a
/// missing field are NULL, a string is its text (for a JSON column, the JSON string), and
/// numbers, booleans, objects and arrays are their JSON text.
fn copy_field(out: &mut Vec<u8>, raw: Option<&RawValue>, column_type: &str) {
    let Some(text) = raw.map(RawValue::get) else {
        out.extend_from_slice(b"\\N");
        return;
    };
    if text == "null" {
        out.extend_from_slice(b"\\N");
        return;
    }
    let json_column = matches!(column_type, "jsonb" | "json");
    if !json_column
        && text.starts_with('"')
        && let Ok(string) = serde_json::from_str::<String>(text)
    {
        copy_escape(out, string.as_bytes());
        return;
    }
    copy_escape(out, text.as_bytes());
}

pub(crate) fn copy_escape(out: &mut Vec<u8>, bytes: &[u8]) {
    for &byte in bytes {
        match byte {
            b'\\' => out.extend_from_slice(b"\\\\"),
            b'\n' => out.extend_from_slice(b"\\n"),
            b'\r' => out.extend_from_slice(b"\\r"),
            b'\t' => out.extend_from_slice(b"\\t"),
            _ => out.push(byte),
        }
    }
}

/// The connection check of a sink: the server, the table and the user's right to write it,
/// or to make it when it does not exist. Writes nothing.
pub async fn check_sink(config: &Value) -> mage_stream_ports::check::ConnectionReport {
    use mage_stream_ports::check::ConnectionReport;

    let sink = match PgSink::new(config) {
        Ok(sink) => sink,
        Err(error) => return ConnectionReport::failed(error.to_string()),
    };
    let s = &sink.settings;
    let client = match sink.connect().await {
        Ok(client) => client,
        Err(error) => return ConnectionReport::failed(format!("Could not connect: {error}")),
    };
    let label = format!("{}:{}/{}", s.host, s.port, s.database);
    let mut report = ConnectionReport::passed(format!("Connected to {label} as {}.", s.user));
    let table = format!("{}.{}", quote(&s.schema), quote(&s.table));
    let checked: Result<ConnectionReport, String> = async {
        let columns = PgSink::columns(&client, s)
            .await
            .map_err(|e| e.to_string())?;
        if columns.is_empty() {
            let can_create: bool = client
                .query_one(
                    "SELECT EXISTS (SELECT 1 FROM pg_namespace WHERE nspname = $1) \
                     AND has_schema_privilege($1, 'CREATE')",
                    &[&s.schema],
                )
                .await
                .map_err(|e| e.to_string())?
                .get(0);
            report = if can_create {
                report.warn(format!(
                    "Table {} does not exist; the first batch makes it.",
                    s.label()
                ))
            } else {
                report.fail(format!(
                    "Table {} does not exist, and user {} cannot make tables in schema {}.",
                    s.label(),
                    s.user,
                    s.schema
                ))
            };
            return Ok(report);
        }
        report = report
            .fact("table", &s.label())
            .fact("columns", &columns.len());
        let mut needed = vec!["INSERT"];
        if !s.unique.is_empty() && s.update {
            needed.push("UPDATE");
        }
        for privilege in needed {
            let allowed: bool = client
                .query_one("SELECT has_table_privilege($1, $2)", &[&table, &privilege])
                .await
                .map_err(|e| e.to_string())?
                .get(0);
            if !allowed {
                report = report.fail(format!(
                    "User {} has no {privilege} privilege on {}.",
                    s.user,
                    s.label()
                ));
            }
        }
        Ok(report)
    }
    .await;
    checked.unwrap_or_else(|error| {
        ConnectionReport::failed(format!("Connected to {label}, but: {error}"))
    })
}

fn tls_for(
    settings: &Settings,
) -> Result<
    (
        tokio_postgres::config::SslMode,
        tokio_postgres_rustls::MakeRustlsConnect,
    ),
    ConnectorError,
> {
    let (mode, check, root) =
        tls_mode(settings.sslmode.as_deref(), settings.sslrootcert.as_deref())?;
    let connector = tls::connector(check, root.as_deref())
        .map_err(|e| ConnectorError::fatal(format!("PostgreSQL TLS: {e}")))?;
    Ok((mode, connector))
}

impl Sink for PgSink {
    fn write<'a>(
        &'a self,
        batch: &'a RecordBatch,
        _meta: &'a BatchMeta,
    ) -> BoxFuture<'a, Result<(), ConnectorError>> {
        Box::pin(async move {
            let rows = read_envelope(batch).map_err(|e| ConnectorError::fatal(e.to_string()))?;
            if rows.is_empty() {
                return Ok(());
            }
            // MageML's table sinks: a {"data", "metadata"} message is data's columns and a
            // metadata column.
            let values: Vec<Vec<u8>> = rows
                .into_iter()
                .map(|r| mage_stream_ports::message::into_table_row(r.value))
                .collect();
            if let Some(shared) = &self.shared {
                return shared.write(self, &values).await;
            }
            let mut guard = self.client.lock().await;
            if guard.as_ref().is_none_or(tokio_postgres::Client::is_closed) {
                *guard = Some(self.connect().await?);
            }
            let client = guard.as_ref().expect("connected");
            let result = self.write_batch(client, &values).await;
            if let Err(error) = &result
                && error.retryable
            {
                // The next attempt connects again.
                *guard = None;
            }
            result
        })
    }

    fn flush(&self) -> BoxFuture<'_, ()> {
        Box::pin(async {})
    }

    fn capabilities(&self) -> SinkCapabilities {
        SinkCapabilities {
            idempotent: !self.settings.unique.is_empty() || self.settings.history.is_some(),
            transactional: true,
        }
    }

    fn caught_up(&self, through: i64) -> BoxFuture<'_, Result<(), ConnectorError>> {
        Box::pin(async move {
            if self.settings.history.is_none() {
                return Ok(());
            }
            let mut guard = self.client.lock().await;
            if guard.as_ref().is_none_or(tokio_postgres::Client::is_closed) {
                *guard = Some(self.connect().await?);
            }
            let result = self
                .history_caught_up(guard.as_ref().expect("connected"), through)
                .await;
            if result.as_ref().is_err_and(|e| e.retryable) {
                *guard = None;
            }
            result
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn columns_are_named_as_mage_names_them() {
        assert_eq!(clean_column("Order ID", false, false), "order_id");
        assert_eq!(clean_column("2nd try", false, false), "letter_2nd_try");
        assert_eq!(clean_column("select", false, false), "_select");
        assert_eq!(clean_column("select", false, true), "select");
        assert_eq!(clean_column("Größe", false, false), "größe");
        assert_eq!(clean_column("Price $", true, false), "Price_");
        assert!(
            mage_stream_ports::sql::RESERVED_WORDS
                .windows(2)
                .all(|w| w[0] < w[1]),
            "sorted"
        );
    }

    #[test]
    fn value_kinds_widen_without_losing_values() {
        assert_eq!(Kind::of("12"), Some(Kind::BigInt));
        assert_eq!(
            Kind::of("123456789012345678901234567890"),
            Some(Kind::Numeric)
        );
        assert_eq!(Kind::of("1.5e3"), Some(Kind::Double));
        assert_eq!(Kind::of("\"x\""), Some(Kind::Text));
        assert_eq!(Kind::of("{\"a\": 1}"), Some(Kind::Json));
        assert_eq!(Kind::of("null"), None);
        assert_eq!(Kind::BigInt.merge(Kind::Numeric), Kind::Numeric);
        assert_eq!(Kind::BigInt.merge(Kind::Text), Kind::Text);
        assert_eq!(Kind::Json.merge(Kind::BigInt), Kind::Json);
    }

    #[test]
    fn change_capture_keeps_every_digit_of_a_decimal() {
        let digits = "12345678901234.5678";
        assert_eq!(exact(Kind::of(digits), digits, true), Some(Kind::Numeric));
        assert_eq!(exact(Kind::of("2.50"), "2.50", true), Some(Kind::Numeric));
        // An exponent is a float's; other sinks make doubles.
        assert_eq!(exact(Kind::of("1e21"), "1e21", true), Some(Kind::Double));
        assert_eq!(exact(Kind::of("2.50"), "2.50", false), Some(Kind::Double));
        assert_eq!(exact(Kind::of("7"), "7", true), Some(Kind::BigInt));
    }

    #[test]
    fn copy_fields_read_as_the_json_path_did() {
        let field = |json: &str, column_type: &str| {
            let raw: Box<RawValue> = serde_json::from_str(json).unwrap();
            let mut out = Vec::new();
            copy_field(&mut out, Some(&raw), column_type);
            String::from_utf8(out).unwrap()
        };
        assert_eq!(
            field("1180591620717411303425", "numeric"),
            "1180591620717411303425"
        );
        assert_eq!(
            field(r#""Zürich\ttab\nline\\""#, "text"),
            "Zürich\\ttab\\nline\\\\"
        );
        assert_eq!(field(r#""x""#, "jsonb"), r#""x""#);
        assert_eq!(field(r#"{"n":[1,2]}"#, "text"), r#"{"n":[1,2]}"#);
        assert_eq!(field("null", "bigint"), "\\N");
        assert_eq!(field("true", "boolean"), "true");
        let mut out = Vec::new();
        copy_field(&mut out, None, "text");
        assert_eq!(out, b"\\N");
    }

    #[test]
    fn values_are_read_by_the_column_type() {
        assert_eq!(read_expression("a'b", "bigint"), "(e->>'a''b')::bigint");
        assert_eq!(read_expression("x", "jsonb"), "(e->'x')::jsonb");
        assert_eq!(read_expression("x", "text"), "(e->>'x')");
        assert!(read_expression("tags", "integer[]").contains("jsonb_array_elements_text"));
    }

    #[test]
    fn settings_need_a_table_and_a_known_method() {
        let ok = json!({"host": "db", "database": "shop", "username": "u", "table": "orders"});
        let settings = Settings::new(&ok).unwrap();
        assert_eq!((settings.schema.as_str(), settings.port), ("public", 5432));
        assert!(!settings.label().contains("password"));
        let mut bad = ok.clone();
        bad["unique_conflict_method"] = json!("MERGE");
        assert!(Settings::new(&bad).is_err());
        assert!(Settings::new(&json!({"host": "db"})).is_err());
    }

    /// Settings for the server of `MAGE_TEST_POSTGRES_URL`, with `extra` on top.
    fn server_settings(extra: &Value) -> Option<Value> {
        let url = std::env::var("MAGE_TEST_POSTGRES_URL").ok()?;
        let (rest, _, _) = mage_pg::split_tls(&url);
        let config: Config = rest.parse().unwrap();
        let host = match &config.get_hosts()[0] {
            tokio_postgres::config::Host::Tcp(host) => host.clone(),
            #[cfg(unix)]
            tokio_postgres::config::Host::Unix(path) => path.display().to_string(),
        };
        let mut settings = serde_json::json!({
            "host": host,
            "port": config.get_ports().first().copied().unwrap_or(5432),
            "database": config.get_dbname().unwrap_or("postgres"),
            "username": config.get_user().unwrap_or("postgres"),
            "user": config.get_user().unwrap_or("postgres"),
            "password": String::from_utf8_lossy(config.get_password().unwrap_or_default()),
            "sslmode": "disable",
        });
        for (key, value) in extra.as_object().unwrap() {
            settings[key] = value.clone();
        }
        Some(settings)
    }

    fn envelopes(messages: &[&str]) -> (RecordBatch, BatchMeta) {
        use mage_stream_core::{AssignmentEpoch, BatchId, PartitionId, Position};
        use mage_stream_ports::{Envelope, EnvelopeBuilder};
        let mut builder = EnvelopeBuilder::new();
        for m in messages {
            builder.push(&Envelope {
                value: m.as_bytes().to_vec(),
                ..Default::default()
            });
        }
        let meta = BatchMeta {
            id: BatchId {
                partition: PartitionId(0),
                epoch: AssignmentEpoch(1),
                seq: 0,
            },
            first: Position::Offset(0),
            last: Position::Offset(i64::try_from(messages.len()).unwrap_or(i64::MAX) - 1),
            records: u32::try_from(messages.len()).unwrap_or(u32::MAX),
            bytes: 0,
        };
        (builder.finish().unwrap(), meta)
    }

    #[tokio::test]
    async fn an_upsert_leaves_a_not_null_column_to_its_default() {
        // The staging table took NOT NULL without the default, and refused rows that the
        // table takes.
        let table = format!("defaults_{}", std::process::id());
        let Some(config) = server_settings(&json!({
            "schema": "public", "table": table,
            "unique_constraints": ["id"], "unique_conflict_method": "UPDATE"
        })) else {
            eprintln!("MAGE_TEST_POSTGRES_URL is not set: skipped");
            return;
        };
        let client = connect(&Settings::new(&config).unwrap()).await.unwrap();
        client
            .batch_execute(&format!(
                "DROP TABLE IF EXISTS public.{table}; CREATE TABLE public.{table} \
                 (id BIGINT PRIMARY KEY, note VARCHAR(5), added INT NOT NULL DEFAULT 7, \
                  twice BIGINT GENERATED ALWAYS AS (id * 2) STORED)"
            ))
            .await
            .unwrap();
        let sink = PgSink::new(&config).unwrap();
        for note in ["a", "b"] {
            let (batch, meta) = envelopes(&[&format!(r#"{{"id": 1, "note": "{note}"}}"#)]);
            sink.write(&batch, &meta).await.unwrap();
        }
        let row = client
            .query_one(
                &format!("SELECT note, added, twice FROM public.{table}"),
                &[],
            )
            .await
            .unwrap();
        assert_eq!(
            (
                row.get::<_, String>(0),
                row.get::<_, i32>(1),
                row.get::<_, i64>(2)
            ),
            ("b".into(), 7, 2)
        );
        client
            .batch_execute(&format!("DROP TABLE public.{table}"))
            .await
            .unwrap();
    }

    #[tokio::test]
    async fn refused_values_are_rescued_and_the_rest_written() {
        type Row = (i64, Option<String>, Option<String>, Option<String>);

        let table = format!("rescued_{}", std::process::id());
        let Some(config) = server_settings(&json!({
            "schema": "public", "table": table, "rescued_data_column": "_rescued_data",
            "unique_constraints": ["id"], "unique_conflict_method": "UPDATE"
        })) else {
            eprintln!("MAGE_TEST_POSTGRES_URL is not set: skipped");
            return;
        };
        let settings = Settings::new(&config).unwrap();
        let client = connect(&settings).await.unwrap();
        client
            .batch_execute(&format!(
                "DROP TABLE IF EXISTS public.{table}; CREATE TABLE public.{table} \
                 (id BIGINT PRIMARY KEY, amount NUMERIC(10, 2), ordered_on DATE)"
            ))
            .await
            .unwrap();
        let sink = PgSink::new(&config).unwrap();
        let (batch, meta) = envelopes(&[
            r#"{"id": 1, "amount": "12,5", "ordered_on": "2026-01-02"}"#,
            r#"{"id": 2, "amount": 3, "ordered_on": "not a date"}"#,
            r#"{"id": 3, "amount": 1.5, "ordered_on": "2026-01-03"}"#,
        ]);
        sink.write(&batch, &meta).await.unwrap();
        let rows = client
            .query(
                &format!(
                    "SELECT id, amount::text, ordered_on::text, _rescued_data::text FROM public.{table} \
                     ORDER BY id"
                ),
                &[],
            )
            .await
            .unwrap();
        let found: Vec<Row> = rows
            .iter()
            .map(|r| (r.get(0), r.get(1), r.get(2), r.get(3)))
            .collect();
        assert_eq!(
            found,
            [
                (
                    1,
                    None,
                    Some("2026-01-02".into()),
                    Some(r#"{"amount": "12,5"}"#.into())
                ),
                (
                    2,
                    Some("3.00".into()),
                    None,
                    Some(r#"{"ordered_on": "not a date"}"#.into())
                ),
                (3, Some("1.50".into()), Some("2026-01-03".into()), None),
            ]
        );
        // Without the setting, the same batch fails with PostgreSQL's reason.
        let mut plain = config.clone();
        plain.as_object_mut().unwrap().remove("rescued_data_column");
        let error = PgSink::new(&plain)
            .unwrap()
            .write(&batch, &meta)
            .await
            .unwrap_err();
        assert!(error.message.contains("numeric"), "{}", error.message);
        client
            .batch_execute(&format!("DROP TABLE public.{table}"))
            .await
            .unwrap();
    }

    #[tokio::test]
    async fn a_sink_check_reports_the_table_or_that_the_first_batch_makes_it() {
        use mage_stream_ports::check::CheckResult;
        let table = format!("check_sink_{}", std::process::id());
        let Some(missing) =
            server_settings(&serde_json::json!({"schema": "public", "table": table}))
        else {
            eprintln!("MAGE_TEST_POSTGRES_URL is not set: skipped");
            return;
        };
        let report = check_sink(&missing).await;
        assert_eq!(report.result, CheckResult::Warning, "{report:?}");
        assert!(
            report.problems[0].contains("the first batch makes it"),
            "{report:?}"
        );

        let sink = PgSink::new(&missing).unwrap();
        let client = sink.connect().await.unwrap();
        client
            .batch_execute(&format!(
                "CREATE TABLE public.{table} (id bigint, name text)"
            ))
            .await
            .unwrap();
        let report = check_sink(&missing).await;
        assert_eq!(report.result, CheckResult::Passed, "{report:?}");
        assert!(
            report
                .facts
                .contains(&("columns".to_string(), "2".to_string())),
            "{report:?}"
        );
        client
            .batch_execute(&format!("DROP TABLE public.{table}"))
            .await
            .unwrap();

        let wrong = server_settings(&serde_json::json!({"schema": "public", "table": "t",
                                                        "password": "wrong"}))
        .unwrap();
        let report = check_sink(&wrong).await;
        assert_eq!(report.result, CheckResult::Failed, "{report:?}");
        assert!(
            report.summary.starts_with("Could not connect"),
            "{report:?}"
        );
    }

    #[tokio::test]
    async fn a_change_capture_check_reports_the_slot_and_the_publication() {
        use mage_stream_ports::check::CheckResult;
        let slot = format!("check_slot_{}", std::process::id());
        let Some(settings) = server_settings(&serde_json::json!({
            "replication_slot": slot, "publication_name": format!("{slot}_pub"),
        })) else {
            eprintln!("MAGE_TEST_POSTGRES_URL is not set: skipped");
            return;
        };
        let report = cdc::check_source(&settings).await;
        // A slot and publication the first start makes; wal_level may be replica on a
        // server set up only for the run history (CI's), which the check names.
        let level = report
            .facts
            .iter()
            .find(|(l, _)| l == "wal_level")
            .unwrap()
            .1
            .clone();
        if level == "logical" {
            assert_eq!(report.result, CheckResult::Warning, "{report:?}");
            assert!(
                report
                    .problems
                    .iter()
                    .any(|p| p.contains("first start makes it"))
            );
        } else {
            assert_eq!(report.result, CheckResult::Failed, "{report:?}");
            assert!(report.problems[0].contains("needs logical"), "{report:?}");
        }
        let mut off = settings.clone();
        off["create_slot"] = Value::Bool(false);
        let report = cdc::check_source(&off).await;
        assert_eq!(report.result, CheckResult::Failed, "{report:?}");
        assert!(
            report
                .problems
                .iter()
                .any(|p| p.contains("create_slot is off")),
            "{report:?}"
        );
    }
}
