//! The SQL Server Singer source (ADR-0050): what `sources/mssql` read for `FULL_TABLE` and
//! INCREMENTAL streams, with one query per stream whose rows stream in as the server sends
//! them; `LOG_BASED` streams read change data capture ([`crate::singer_log`]). The query and the lines come from [`mage_singer::source`] ([`SqlDialect::MsSql`]);
//! values as [`crate::values`] reads them.
//!
//! Discovery runs the Python source's query (columns of `schema`, their keys from the
//! table constraints) in column order, typed as the SQL sources type columns; `bit` is a
//! boolean and `money` a number (the Python source typed both as text).
//!
//! Different on purpose (no Python output to compare: its ODBC driver is Microsoft's, which
//! MageML does not install): comparisons cast to types SQL Server has (Python's BOOL, TEXT,
//! DECIMAL and VARCHAR casts failed or cut values), pages by `OFFSET ... FETCH`, names in
//! brackets, date-times as `isoformat()`, `text` and `ntext` read whole (`SET TEXTSIZE`).
//! A `sql_variant` or CLR column fails its stream with the column's name (tiberius cannot
//! read them; pyodbc failed on `sql_variant` too).

use std::fmt::Write as _;
use std::io::Write;
use std::panic::AssertUnwindSafe;

use futures_util::TryStreamExt;
use mage_singer::source::{Batch, Log, RowLines, SourceSession, SqlDialect, StreamPlan, plan};
use mage_singer::{PyValue, RetryPolicy, SingerError};
use tokio::runtime::Handle;

use crate::{Connection, Settings, error, open, text};

pub use mage_singer::source::Counts;

/// What a sync reads.
pub struct SourceRequest<'a> {
    pub config: &'a PyValue,
    pub catalog: &'a PyValue,
    pub state: Option<&'a PyValue>,
    pub query: &'a PyValue,
    pub selected_streams: Option<&'a [String]>,
}

fn schema_of(config: &PyValue) -> Result<String, SingerError> {
    text(config, "schema")
        .filter(|s| !s.is_empty())
        .ok_or_else(|| {
            SingerError::Invalid("The SQL Server source needs schema in its config.".into())
        })
}

fn dialect(config: &PyValue) -> Result<SqlDialect, SingerError> {
    Ok(SqlDialect::MsSql {
        schema: schema_of(config)?,
    })
}

/// A connection with the session the reads need: `text`, `ntext` and `image` values whole
/// (a TDS session's default cuts them at 4 KB).
async fn session(settings: &Settings) -> Result<Connection, SingerError> {
    let mut conn = Box::pin(open(settings)).await?;
    if let Ok(stream) = conn.simple_query("SET TEXTSIZE 2147483647").await {
        let _ = stream.into_results().await;
    }
    Ok(conn)
}

/// The catalog with its `LOG_BASED` streams as `FULL_TABLE` (the shared planner reads no SQL
/// Server log), and the `LOG_BASED` streams' ids.
fn as_full_table(catalog: &PyValue) -> (PyValue, std::collections::HashSet<String>) {
    let mut catalog = catalog.clone();
    let mut log_based = std::collections::HashSet::new();
    if let Some(PyValue::List(entries)) = catalog.get("streams").cloned() {
        let entries = entries
            .into_iter()
            .map(|mut entry| {
                if entry.get("replication_method").and_then(PyValue::as_str) == Some("LOG_BASED") {
                    if let Some(id) = entry
                        .get("tap_stream_id")
                        .or_else(|| entry.get("stream"))
                        .and_then(PyValue::as_str)
                    {
                        log_based.insert(id.to_string());
                    }
                    entry.set("replication_method", PyValue::Str("FULL_TABLE".into()));
                }
                entry
            })
            .collect();
        catalog.set("streams", PyValue::List(entries));
    }
    (catalog, log_based)
}

/// Syncs the selected streams: their SCHEMA, RECORD and STATE lines into `out`, through
/// [`mage_singer::source::sync`] (retries, and reads that continue after their last row).
/// A `LOG_BASED` stream reads its table the first time, then its change data capture table
/// ([`crate::singer_log`]).
pub fn sync(
    handle: &Handle,
    request: &SourceRequest<'_>,
    out: &mut dyn Write,
    log: Log<'_>,
) -> Result<Counts, SingerError> {
    let settings = Settings::new(request.config, "source")?;
    let schema = schema_of(request.config)?;
    let (catalog, log_based) = as_full_table(request.catalog);
    let plans = plan(
        &catalog,
        request.state,
        request.query,
        request.selected_streams,
        &dialect(request.config)?,
        Batch::from_query(request.query),
    )?;
    let mut session = Session {
        handle,
        settings: settings.clone(),
        conn: None,
        money: std::collections::HashMap::default(),
    };
    let mut counts = Counts::new();
    for mut plan in plans {
        let id = plan.tap_stream_id.clone();
        if !log_based.contains(&id) {
            counts.extend(mage_singer::source::sync(
                std::slice::from_ref(&plan),
                &mut session,
                out,
                &mut *log,
                RetryPolicy::from_env(),
                &std::thread::sleep,
            )?);
            continue;
        }
        let table = format!("{}.{}", bracketed(&schema), bracketed(&id));
        if crate::singer_log::reads_changes(request.state, &id) {
            let written = handle.block_on(async {
                let mut conn = Box::pin(self::session(&settings)).await?;
                let money = money_columns(&mut conn, &table).await?;
                let variants = typed_columns(&mut conn, &table, &["sql_variant"]).await?;
                crate::singer_log::changes(
                    &mut conn,
                    &schema,
                    &plan,
                    request.state,
                    (&money, &variants),
                    out,
                    &mut *log,
                )
                .await
            })?;
            counts.push((id, written));
            continue;
        }
        // Where the log ends, before the table: changes made while it is read come again.
        let (instance, end) = handle.block_on(async {
            let mut conn = Box::pin(self::session(&settings)).await?;
            crate::singer_log::before_table(&mut conn, &schema, &plan).await
        })?;
        plan.schema_line = crate::singer_log::schema_line(&plan)?;
        counts.extend(mage_singer::source::sync(
            std::slice::from_ref(&plan),
            &mut session,
            out,
            &mut *log,
            RetryPolicy::from_env(),
            &std::thread::sleep,
        )?);
        crate::singer_log::after_table(&id, &instance, end.as_deref(), out)?;
    }
    Ok(counts)
}

struct Session<'a> {
    handle: &'a Handle,
    settings: Settings,
    conn: Option<Connection>,
    /// Each table's money and smallmoney columns, and its `sql_variant` columns, read once.
    money: std::collections::HashMap<String, (Vec<String>, Vec<String>)>,
}

/// A `sql_variant` column's families of base types, each read as a type tiberius reads
/// (tiberius cannot read `sql_variant`, nor could pyodbc): a decimal as its text, with every
/// digit; money as DECIMAL(19, 4); dates and times as the widest of their kind.
const VARIANT_FAMILIES: [(&[&str], &str); 12] = [
    (
        &["tinyint", "smallint", "int", "bigint"],
        "CAST({} AS BIGINT)",
    ),
    (&["bit"], "CAST({} AS BIT)"),
    (&["float", "real"], "CAST({} AS FLOAT)"),
    (&["decimal", "numeric"], "CONVERT(NVARCHAR(100), {})"),
    (&["money", "smallmoney"], "CAST({} AS DECIMAL(19, 4))"),
    (&["date"], "CAST({} AS DATE)"),
    (
        &["datetime", "datetime2", "smalldatetime"],
        "CAST({} AS DATETIME2(7))",
    ),
    (&["datetimeoffset"], "CAST({} AS DATETIMEOFFSET(7))"),
    (&["time"], "CAST({} AS TIME(7))"),
    (
        &["char", "varchar", "nchar", "nvarchar"],
        "CAST({} AS NVARCHAR(4000))",
    ),
    (&["binary", "varbinary"], "CAST({} AS VARBINARY(8000))"),
    (&["uniqueidentifier"], "CAST({} AS UNIQUEIDENTIFIER)"),
];

/// The cells a `sql_variant` column takes in a row: its base type, then a family each.
const VARIANT_CELLS: usize = 1 + VARIANT_FAMILIES.len();

/// The query with each `sql_variant` column of its select list as its base type and one
/// cast per family.
pub(crate) fn variant_columns(query: &str, variants: &[String]) -> String {
    if variants.is_empty() {
        return query.to_string();
    }
    let (Some(head), Some(from)) = (query.strip_prefix("SELECT\n"), query.find("\nFROM ")) else {
        return query.to_string();
    };
    let list = &head[..from - "SELECT\n".len()];
    let rewritten: Vec<String> = list
        .split("\n, ")
        .map(|item| {
            if variants.iter().any(|v| bracketed(v) == item) {
                variant_select(item)
            } else {
                item.to_string()
            }
        })
        .collect();
    format!("SELECT\n{}{}", rewritten.join("\n, "), &query[from..])
}

/// A `sql_variant` column (`item`, as a select list names it) as its base type and one cast
/// per family.
pub(crate) fn variant_select(item: &str) -> String {
    let base = format!("CAST(SQL_VARIANT_PROPERTY({item}, 'BaseType') AS NVARCHAR(128))");
    let mut parts = vec![base.clone()];
    for (names, cast) in VARIANT_FAMILIES {
        let listed: Vec<String> = names.iter().map(|n| format!("'{n}'")).collect();
        parts.push(format!(
            "CASE WHEN {base} IN ({}) THEN {} END",
            listed.join(", "),
            cast.replace("{}", item)
        ));
    }
    parts.join(", ")
}

/// A row's values for `columns` from its cells, a `sql_variant` column's taking
/// [`VARIANT_CELLS`]; or the index of the column a value failed in.
pub(crate) fn decode_row(
    cells: &[(&tiberius::Column, &tiberius::ColumnData<'_>)],
    columns: &[String],
    variants: &[String],
) -> Result<Vec<PyValue>, (usize, SingerError)> {
    let mut at = 0;
    let mut values = Vec::with_capacity(columns.len());
    for (index, name) in columns.iter().enumerate() {
        let width = if variants.contains(name) {
            VARIANT_CELLS
        } else {
            1
        };
        let Some(group) = cells.get(at..at + width) else {
            break;
        };
        at += width;
        let value = if width == 1 {
            crate::values::value(group[0].0.column_type(), group[0].1)
        } else {
            variant_value(group)
        };
        values
            .push(value.map_err(|e| (index, SingerError::Invalid(format!("column {name}: {e}"))))?);
    }
    Ok(values)
}

/// A `sql_variant` value from its base type and its family's cell.
fn variant_value(
    cells: &[(&tiberius::Column, &tiberius::ColumnData<'_>)],
) -> Result<PyValue, String> {
    let base = match cells.first().map(|(_, data)| *data) {
        Some(tiberius::ColumnData::String(Some(text))) => text.to_lowercase(),
        _ => return Ok(PyValue::Null),
    };
    let Some(at) = VARIANT_FAMILIES
        .iter()
        .position(|(names, _)| names.contains(&base.as_str()))
    else {
        return Err(format!(
            "a sql_variant of type {base}, which the engine cannot read"
        ));
    };
    let (column, data) = cells[1 + at];
    if at == 3 {
        // A decimal's text, every digit kept.
        return match data {
            tiberius::ColumnData::String(Some(text))
                if !text.is_empty()
                    && text
                        .trim_start_matches('-')
                        .chars()
                        .all(|c| c.is_ascii_digit() || c == '.') =>
            {
                Ok(PyValue::Decimal(text.to_string()))
            }
            other => Err(format!("a sql_variant decimal {other:?}")),
        };
    }
    crate::values::value(column.column_type(), data)
}

/// A SQL Server name in brackets, its closing brackets doubled (as the query writes it).
fn bracketed(name: &str) -> String {
    format!("[{}]", name.replace(']', "]]"))
}

/// The query's table (`[schema].[table]`), from its FROM line.
fn from_table(query: &str) -> Option<&str> {
    let at = query.find("\nFROM ")? + "\nFROM ".len();
    Some(query[at..].split('\n').next().unwrap_or_default().trim())
}

/// The query with each `money` column of its select list read as DECIMAL(19, 4): tiberius
/// reads money as a float, which lost digits past fifteen (922337203685477.5807 was
/// 922337203685477.6). The ORDER BY and WHERE keep the column.
pub(crate) fn exact_money(query: &str, money: &[String]) -> String {
    let (Some(head), Some(from)) = (query.strip_prefix("SELECT\n"), query.find("\nFROM ")) else {
        return query.to_string();
    };
    let list = &head[..from - "SELECT\n".len()];
    let rewritten: Vec<String> = list
        .split("\n, ")
        .map(|item| {
            if money.iter().any(|m| bracketed(m) == item) {
                format!("CAST({item} AS DECIMAL(19, 4)) AS {item}")
            } else {
                item.to_string()
            }
        })
        .collect();
    format!("SELECT\n{}{}", rewritten.join("\n, "), &query[from..])
}

impl SourceSession for Session<'_> {
    fn open(&mut self) -> Result<(), SingerError> {
        self.conn = None;
        self.conn = Some(self.handle.block_on(session(&self.settings))?);
        Ok(())
    }

    fn read(&mut self, stream: &StreamPlan, rows: &mut RowLines<'_>) -> Result<(), SingerError> {
        let Some(conn) = self.conn.as_mut() else {
            return Err(SingerError::Retryable("No connection.".into()));
        };
        let handle = self.handle;
        let table = from_table(&stream.query).unwrap_or_default().to_string();
        if !self.money.contains_key(&table) {
            let found = handle.block_on(async {
                Ok::<_, SingerError>((
                    money_columns(conn, &table).await?,
                    typed_columns(conn, &table, &["sql_variant"]).await?,
                ))
            })?;
            self.money.insert(table.clone(), found);
        }
        let (money, variants) = &self.money[&table];
        // tiberius panics on types it cannot read: the stream fails, saying so.
        let result = std::panic::catch_unwind(AssertUnwindSafe(|| {
            handle.block_on(read_rows(conn, stream, rows, money, variants))
        }));
        if let Ok(result) = result {
            result
        } else {
            self.conn = None;
            Err(SingerError::Invalid(format!(
                "Stream {}: a column of a type the engine cannot read (a CLR type such as \
                 geography or hierarchyid): leave it out of the stream, or select a CAST \
                 of it in a view.",
                stream.tap_stream_id
            )))
        }
    }
}

/// The table's money and smallmoney columns.
async fn money_columns(conn: &mut Connection, table: &str) -> Result<Vec<String>, SingerError> {
    typed_columns(conn, table, &["money", "smallmoney"]).await
}

/// The table's columns of these types.
async fn typed_columns(
    conn: &mut Connection,
    table: &str,
    types: &[&str],
) -> Result<Vec<String>, SingerError> {
    if table.is_empty() {
        return Ok(Vec::new());
    }
    let listed: Vec<String> = types.iter().map(|t| format!("'{t}'")).collect();
    let query = format!(
        "SELECT c.name FROM sys.columns AS c JOIN sys.types AS t \
         ON c.user_type_id = t.user_type_id \
         WHERE c.object_id = OBJECT_ID(N'{}') AND t.name IN ({})",
        table.replace('\'', "''"),
        listed.join(", ")
    );
    let rows = conn
        .simple_query(query)
        .await
        .map_err(|e| error("reading the table's money columns", &e))?
        .into_first_result()
        .await
        .map_err(|e| error("reading the table's money columns", &e))?;
    Ok(rows
        .iter()
        .filter_map(|row| {
            row.try_get::<&str, usize>(0)
                .ok()
                .flatten()
                .map(str::to_string)
        })
        .collect())
}

/// Reads the batch's rows past those `rows` has written.
async fn read_rows(
    conn: &mut Connection,
    stream: &StreamPlan,
    rows: &mut RowLines<'_>,
    money: &[String],
    variants: &[String],
) -> Result<(), SingerError> {
    let query = variant_columns(
        &exact_money(&stream.batch_query_after(rows.read()), money),
        variants,
    );

    let mut results = conn
        .simple_query(query)
        .await
        .map_err(|e| error("reading the rows", &e))?
        .into_row_stream();
    while let Some(row) = results
        .try_next()
        .await
        .map_err(|e| error("reading the rows", &e))?
    {
        let cells: Vec<_> = row.cells().collect();
        let values = decode_row(&cells, &stream.columns, variants);
        if let Ok(values) = &values
            && values.len() != stream.columns.len()
        {
            return Err(SingerError::Invalid(format!(
                "The query of {} gives {} columns for {} selected.",
                stream.tap_stream_id,
                values.len(),
                stream.columns.len()
            )));
        }
        rows.row_or_column(values)?;
    }
    Ok(())
}

/// The Python source's discovery query, with its columns in table order.
pub fn discovery_query(schema: &str, streams: Option<&[String]>) -> String {
    let literal = |s: &str| format!("N'{}'", s.replace('\'', "''"));
    let mut query = format!(
        "SELECT
    c.table_name
    , c.column_default
    , tc.constraint_type AS column_key
    , c.column_name
    , CASE WHEN c.data_type IN ('decimal', 'numeric')
        THEN c.data_type + '(' + CAST(c.numeric_precision AS varchar(3)) + ','
            + CAST(c.numeric_scale AS varchar(3)) + ')'
        ELSE c.data_type END AS data_type
    , c.is_nullable
FROM information_schema.columns c
LEFT JOIN information_schema.constraint_column_usage AS ccu
ON c.column_name = ccu.column_name
    AND c.table_name = ccu.table_name
    AND c.table_schema = ccu.table_schema
LEFT JOIN information_schema.table_constraints AS tc
ON tc.constraint_schema = ccu.constraint_schema
    AND tc.constraint_name = ccu.constraint_name
WHERE c.table_schema = {}
-- Tables SQL Server makes for itself in the schema (change data capture's
-- dbo.systranschemas): not the user's.
AND NOT EXISTS (
    SELECT 1 FROM sys.tables AS st
    WHERE st.is_ms_shipped = 1 AND st.name = c.table_name
        AND SCHEMA_NAME(st.schema_id) = c.table_schema
)",
        literal(schema)
    );
    if let Some(streams) = streams.filter(|s| !s.is_empty()) {
        let names: Vec<String> = streams.iter().map(|s| literal(s)).collect();
        let _ = write!(query, "\nAND c.table_name IN ({})", names.join(", "));
    }
    query.push_str("\nORDER BY c.table_name, c.ordinal_position");
    query
}

/// SQL Server's type names as the SQL sources' typing reads them: `bit` a boolean, `money`
/// a number.
pub fn discovered_type(data_type: &str) -> String {
    match data_type.to_lowercase().as_str() {
        "bit" => "boolean".into(),
        // Their precision and scale, so the destinations know the column's scale.
        "money" => "decimal(19,4)".into(),
        "smallmoney" => "decimal(10,4)".into(),
        other => other.to_string(),
    }
}

/// `--discover` and `--discover_streams`: the rows of the discovery query, for the named
/// tables or all of the schema's ([`mage_singer::discovery`] builds the catalog).
pub fn discover_rows(
    handle: &Handle,
    config: &PyValue,
    streams: Option<&[String]>,
) -> Result<Vec<mage_singer::discovery::ColumnRow>, SingerError> {
    let settings = Settings::new(config, "source")?;
    let query = discovery_query(&schema_of(config)?, streams);
    handle.block_on(async {
        let mut conn = Box::pin(open(&settings)).await?;
        let rows = conn
            .simple_query(query)
            .await
            .map_err(|e| error("discovering the tables", &e))?
            .into_first_result()
            .await
            .map_err(|e| error("discovering the tables", &e))?;
        Ok(rows
            .into_iter()
            .map(|row| {
                let text = |i: usize| -> Option<String> {
                    row.try_get::<&str, usize>(i)
                        .ok()
                        .flatten()
                        .map(str::to_string)
                };
                mage_singer::discovery::ColumnRow {
                    table: text(0).unwrap_or_default(),
                    default: text(1),
                    key: text(2),
                    name: text(3).unwrap_or_default(),
                    data_type: discovered_type(&text(4).unwrap_or_default()),
                    nullable: text(5),
                }
            })
            .collect())
    })
}

/// `--test_connection`: a connection opens with these settings.
pub fn test_connection(handle: &Handle, config: &PyValue) -> Result<(), SingerError> {
    let settings = Settings::new(config, "source")?;
    handle.block_on(async {
        let mut conn = Box::pin(open(&settings)).await?;
        conn.simple_query("SELECT 1")
            .await
            .map_err(|e| error("testing the connection", &e))?
            .into_results()
            .await
            .map_err(|e| error("testing the connection", &e))?;
        Ok(())
    })
}

/// `--count_records`: each selected stream's rows, as its sync would read them.
pub fn count_records(
    handle: &Handle,
    request: &SourceRequest<'_>,
) -> Result<Vec<(String, u64)>, SingerError> {
    let settings = Settings::new(request.config, "source")?;
    let (catalog, log_based) = as_full_table(request.catalog);
    let plans = plan(
        &catalog,
        request.state,
        request.query,
        request.selected_streams,
        &dialect(request.config)?,
        Batch::from_query(request.query),
    )?;
    handle.block_on(async {
        let mut conn = Box::pin(open(&settings)).await?;
        let mut counts = Vec::new();
        for stream in &plans {
            // As the other sources: a LOG_BASED stream counts 1.
            if log_based.contains(&stream.tap_stream_id) {
                counts.push((stream.tap_stream_id.clone(), 1));
                continue;
            }
            let row = conn
                .simple_query(stream.count_query.as_str())
                .await
                .map_err(|e| error("counting the rows", &e))?
                .into_row()
                .await
                .map_err(|e| error("counting the rows", &e))?;
            let count = row
                .and_then(|r| r.try_get::<i32, usize>(0).ok().flatten())
                .map_or(0, |n| u64::try_from(n).unwrap_or(0));
            counts.push((stream.tap_stream_id.clone(), count));
        }
        Ok(counts)
    })
}

/// `--load_sample_data`: the first page of each named stream's rows, as records.
pub fn sample(
    handle: &Handle,
    config: &PyValue,
    catalog: &PyValue,
    streams: &[String],
    log: Log<'_>,
) -> Result<Vec<(String, Vec<PyValue>)>, SingerError> {
    let settings = Settings::new(config, "source")?;
    let plans = mage_singer::source::sample_plans(
        catalog,
        streams,
        &dialect(config)?,
        mage_singer::source::fetch_limit(config),
    )?;
    let mut session = Session {
        handle,
        settings,
        conn: None,
        money: std::collections::HashMap::default(),
    };
    mage_singer::source::sample(
        &plans,
        &mut session,
        log,
        RetryPolicy::from_env(),
        &std::thread::sleep,
    )
}
