//! SQL Server and Azure SQL for Rust blocks (feature `mssql`), over TDS: no ODBC driver.
//!
//! ```ignore
//! use mage::mssql::{MsSql, WritePolicy};
//! use mage::prelude::*;
//!
//! fn load_data() -> Result<DataFrame> {
//!     MsSql::connect()?.query("SELECT * FROM dbo.orders WHERE created_at >= '2026-01-01'")
//! }
//!
//! fn export_data(totals: DataFrame) -> Result<()> {
//!     MsSql::connect()?.write(&totals, "dbo.daily_totals", WritePolicy::Replace)?;
//!     Ok(())
//! }
//! ```
//!
//! Reading: rows stream into typed columns. Integers keep their width (`tinyint` `UInt8`,
//! `smallint` Int16, `int` Int32, `bigint` Int64), `bit` is Boolean, `real` Float32,
//! `float` Float64, `decimal` and `numeric` exact (`Decimal(38, scale`)), `money` and
//! `smallmoney` `Decimal(38, 4)`, text String, `uniqueidentifier` its text in capitals
//! (as SQL Server prints it), binary types bytes, `date` Date, `time` Time, `datetime`,
//! `smalldatetime` and `datetime2` naive datetimes in microseconds, and `datetimeoffset` a
//! datetime in UTC. `sql_variant` and CLR types (`geography`, `hierarchyid`) cannot be read:
//! select a CAST of them.
//!
//! Writing: tables are created from the frame's types (BIGINT, FLOAT, NVARCHAR(MAX),
//! DATETIME2(6), ...), and rows go by TDS bulk load, each value converted to its column's
//! type as the table has it, by column name.

use std::borrow::Cow;
use std::collections::HashMap;
use std::fmt::Write as _;
use std::panic::AssertUnwindSafe;

use futures_util::TryStreamExt;
use tiberius::numeric::Numeric;
use tiberius::time::{
    Date, DateTime as TdsDateTime, DateTime2, DateTimeOffset, SmallDateTime, Time,
};
use tiberius::{
    AuthMethod, Client, ColumnData, ColumnFlag, ColumnType, Config, EncryptionLevel, FixedLenType,
    QueryItem, TokenRow, TypeInfo, Uuid, VarLenType,
};
use tokio::net::TcpStream;
use tokio::runtime::Runtime;
use tokio_util::compat::{Compat, TokioAsyncWriteCompatExt};

use crate::prelude::*;

/// Days from 0001-01-01 to 1970-01-01, as TDS counts dates.
const EPOCH_DAYS_FROM_YEAR_1: i64 = 719_162;
/// Days from 1900-01-01 to 1970-01-01, as `datetime` counts them.
const EPOCH_DAYS_FROM_1900: i64 = 25_567;
const MICROS_PER_DAY: i64 = 86_400_000_000;

/// What `write` does when the table exists.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WritePolicy {
    /// Replace the table's rows with the frame's, by column name, in one transaction: the
    /// table stays, with its column types, grants and indexes (as Python's export, I-1081).
    /// A missing table is created from the frame.
    Replace,
    /// Drop the table and create it again with the frame's types.
    Recreate,
    /// Insert the rows into the existing table, by column name; create it if missing.
    Append,
    /// Fail if the table exists.
    Fail,
}

type Connection = Client<Compat<TcpStream>>;

pub struct MsSql {
    runtime: Runtime,
    client: Connection,
    /// The profile's `MSSQL_SCHEMA`: the schema of table names given without one.
    schema: Option<String>,
    /// Babelfish for PostgreSQL, whose bulk load differs ([`Target::bulk`]).
    babelfish: Option<bool>,
}

/// A SQL Server identifier.
pub fn quote(name: &str) -> String {
    format!("[{}]", name.replace(']', "]]"))
}

/// A SQL Server text literal.
fn literal(text: &str) -> String {
    format!("N'{}'", text.replace('\'', "''"))
}

/// The settings' connection: where, who, and how it is encrypted.
fn config(settings: &HashMap<String, String>) -> Result<Config> {
    let get = |key: &str| {
        settings
            .get(key)
            .map(|v| v.trim().to_string())
            .filter(|v| !v.is_empty())
    };
    if let Some(mode) = get("MSSQL_AUTHENTICATION")
        && !mode.eq_ignore_ascii_case("SqlPassword")
    {
        bail!(
            "MSSQL_AUTHENTICATION {mode} is not supported: MsSql connects with a SQL Server \
             login (MSSQL_USER and MSSQL_PASSWORD)"
        );
    }
    let host = get("MSSQL_HOST").ok_or_else(|| anyhow!("MSSQL_HOST is not set"))?;
    // host,port names the port as ODBC does; a named instance (host\SQLEXPRESS) needs
    // SQL Server Browser, which is not used here.
    let (host, port) = match host.split_once(',') {
        Some((host, port)) => (
            host.trim().to_string(),
            Some(
                port.trim()
                    .parse::<u16>()
                    .context("the port in MSSQL_HOST")?,
            ),
        ),
        None => (host, None),
    };
    if host.contains('\\') {
        bail!(
            "MSSQL_HOST {host} names an instance: give the instance's port in MSSQL_PORT \
             instead"
        );
    }
    let port = match (port, get("MSSQL_PORT")) {
        (Some(port), _) => port,
        (None, Some(port)) => port.parse().context("MSSQL_PORT")?,
        (None, None) => 1433,
    };
    let mut config = Config::new();
    config.host(&host);
    config.port(port);
    if let Some(database) = get("MSSQL_DATABASE") {
        config.database(database);
    }
    config.authentication(AuthMethod::sql_server(
        get("MSSQL_USER").unwrap_or_default(),
        settings.get("MSSQL_PASSWORD").cloned().unwrap_or_default(),
    ));
    config.application_name("mageml");
    // ENCRYPT=yes, as MageML's Python client connects; `optional` encrypts when the server
    // offers it (FreeTDS' default), `no` for servers without TLS.
    // pymssql (FreeTDS) profiles encrypt when the server offers TLS, as FreeTDS does.
    let freetds = get("MSSQL_DRIVER")
        .is_some_and(|d| matches!(d.to_ascii_lowercase().as_str(), "pymssql" | "freetds"));
    config.encryption(
        match get("MSSQL_ENCRYPT")
            .map(|m| m.to_ascii_lowercase())
            .as_deref()
        {
            None if freetds => EncryptionLevel::On,
            None | Some("yes" | "true" | "1" | "mandatory" | "required") => {
                EncryptionLevel::Required
            }
            Some("optional" | "request") => EncryptionLevel::On,
            Some("no" | "false" | "0" | "off") => EncryptionLevel::NotSupported,
            Some("strict") => EncryptionLevel::Strict,
            Some(other) => bail!("MSSQL_ENCRYPT {other} is not one of yes, optional, no, strict"),
        },
    );
    let trust = get("MSSQL_TRUST_SERVER_CERTIFICATE")
        .is_none_or(|v| !matches!(v.to_ascii_lowercase().as_str(), "no" | "false" | "0"));
    if trust {
        config.trust_cert();
    }
    Ok(config)
}

async fn open(mut config: Config) -> Result<Connection> {
    // Azure SQL may redirect the connection to another host.
    for _ in 0..3 {
        let address = config.get_addr();
        let tcp = tokio::time::timeout(
            std::time::Duration::from_secs(30),
            TcpStream::connect(&address),
        )
        .await
        .map_err(|_| anyhow!("SQL Server at {address} did not answer in 30 s"))?
        .with_context(|| format!("Could not connect to SQL Server at {address}"))?;
        let _ = tcp.set_nodelay(true);
        match Box::pin(Client::connect(config.clone(), tcp.compat_write())).await {
            Ok(client) => return Ok(client),
            Err(tiberius::error::Error::Routing { host, port }) => {
                config.host(&host);
                config.port(port);
            }
            Err(error) => bail!("Could not connect to SQL Server at {address}: {error}"),
        }
    }
    bail!("SQL Server redirected the connection more than twice")
}

impl MsSql {
    /// Connects with the block's `io_config` profile.
    pub fn connect() -> Result<Self> {
        Self::connect_settings(&crate::profile::settings()?)
    }

    /// Connects with `MSSQL_HOST`, `MSSQL_PORT`, `MSSQL_DATABASE`, `MSSQL_USER`, `MSSQL_PASSWORD`
    /// and `MSSQL_SCHEMA`, as MageML's Python client does, encrypted and trusting the server's
    /// certificate as it does (`ENCRYPT=yes`, `TrustServerCertificate=yes`). `MSSQL_ENCRYPT`
    /// `optional` encrypts only when the server offers TLS, `no` never;
    /// `MSSQL_TRUST_SERVER_CERTIFICATE` `false` checks the certificate.
    pub fn connect_settings(settings: &HashMap<String, String>) -> Result<Self> {
        let config = config(settings)?;
        // ring is the SDK's crypto provider (tiberius would take aws-lc-rs otherwise).
        let _ = rustls::crypto::ring::default_provider().install_default();
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_io()
            .enable_time()
            .build()?;
        let client = runtime.block_on(open(config))?;
        let schema = settings
            .get("MSSQL_SCHEMA")
            .map(|s| s.trim().to_string())
            .filter(|s| !s.is_empty());
        Ok(Self {
            runtime,
            client,
            schema,
            babelfish: None,
        })
    }

    /// The table's name as statements write it: `schema.table`, `table` in `MSSQL_SCHEMA`.
    fn full_name(&self, table: &str) -> String {
        match table.split_once('.') {
            Some((schema, name)) => format!("{}.{}", quote(schema), quote(name)),
            None => match &self.schema {
                Some(schema) => format!("{}.{}", quote(schema), quote(table)),
                None => quote(table),
            },
        }
    }

    /// Runs statements and returns the rows they changed.
    pub fn execute(&mut self, sql: &str) -> Result<u64> {
        let client = &mut self.client;
        let result = self
            .runtime
            .block_on(async { client.execute(sql, &[]).await })
            .map_err(|error| anyhow!("SQL Server could not run {sql}: {error}"))?;
        Ok(result.total())
    }

    /// The rows of a query (its last result set), in typed columns.
    pub fn query(&mut self, sql: &str) -> Result<DataFrame> {
        let client = &mut self.client;
        let runtime = &self.runtime;
        // tiberius panics on the types it cannot read (sql_variant, CLR types).
        std::panic::catch_unwind(AssertUnwindSafe(|| runtime.block_on(read(client, sql))))
            .unwrap_or_else(|_| {
                bail!(
                    "A column of the query has a type MsSql cannot read (sql_variant, or a CLR \
                     type such as geography): select a CAST of it"
                )
            })
    }

    /// Whether the server is Babelfish for PostgreSQL (SERVERPROPERTY('Babelfish') is 1).
    fn is_babelfish(&mut self) -> Result<bool> {
        if let Some(known) = self.babelfish {
            return Ok(known);
        }
        let frame = self.query(
            "SELECT CAST(CASE WHEN CAST(SERVERPROPERTY('Babelfish') AS NVARCHAR(10)) = N'1' \
             THEN 1 ELSE 0 END AS BIT) AS babelfish",
        )?;
        let known = frame.column("babelfish")?.bool()?.get(0).unwrap_or(false);
        self.babelfish = Some(known);
        Ok(known)
    }

    /// Whether the table (`table` or `schema.table`) exists.
    pub fn table_exists(&mut self, table: &str) -> Result<bool> {
        let frame = self.query(&format!(
            "SELECT CAST(CASE WHEN OBJECT_ID({}, N'U') IS NULL THEN 0 ELSE 1 END AS BIT) AS found",
            literal(&self.full_name(table))
        ))?;
        Ok(frame.column("found")?.bool()?.get(0).unwrap_or(false))
    }

    /// Writes the frame to the table by bulk load and returns the rows written, in one
    /// transaction with the table's DROP and CREATE: a failure leaves the table as it was.
    pub fn write(&mut self, frame: &DataFrame, table: &str, policy: WritePolicy) -> Result<u64> {
        let name = self.full_name(table);
        let exists = self.table_exists(table)?;
        let mut statements = Vec::new();
        match (exists, policy) {
            (true, WritePolicy::Fail) => bail!("Table {table} already exists"),
            (true, WritePolicy::Recreate) => {
                statements.push(format!("DROP TABLE {name}"));
                statements.push(create_table(frame, &name)?);
            }
            (true, WritePolicy::Replace) => statements.push(format!("DELETE FROM {name}")),
            (false, _) => statements.push(create_table(frame, &name)?),
            (true, WritePolicy::Append) => {}
        }
        self.write_after(&statements, frame, table)
    }

    /// Runs the statements (a CREATE TABLE, a DELETE), then writes the frame's rows into the
    /// table by name, all in one transaction: a failure leaves the database as it was.
    pub fn write_after(
        &mut self,
        statements: &[String],
        frame: &DataFrame,
        table: &str,
    ) -> Result<u64> {
        let name = self.full_name(table);
        let babelfish = self.is_babelfish()?;
        let client = &mut self.client;
        self.runtime.block_on(async {
            run(client, "BEGIN TRANSACTION")
                .await
                .map_err(|error| anyhow!("SQL Server could not begin a transaction: {error}"))?;
            let written = async {
                for statement in statements {
                    run(client, statement).await.map_err(|error| {
                        anyhow!("SQL Server could not run {statement}: {error}")
                    })?;
                }
                if frame.height() == 0 || frame.width() == 0 {
                    return Ok(0);
                }
                write_rows(client, frame, table, &name, babelfish).await
            }
            .await;
            match written {
                Ok(rows) => {
                    run(client, "IF @@TRANCOUNT > 0 COMMIT")
                        .await
                        .map_err(|error| anyhow!("SQL Server could not commit: {error}"))?;
                    Ok(rows)
                }
                Err(error) => {
                    let _ = run(client, "IF @@TRANCOUNT > 0 ROLLBACK").await;
                    Err(error)
                }
            }
        })
    }
}

/// The CREATE TABLE of a frame's columns.
fn create_table(frame: &DataFrame, name: &str) -> Result<String> {
    let fields: Vec<String> = frame
        .columns()
        .iter()
        .map(|c| {
            let series = c.as_materialized_series();
            Ok(format!(
                "{} {}",
                quote(series.name().as_str()),
                column_type(series.name().as_str(), series.dtype())?
            ))
        })
        .collect::<Result<_>>()?;
    Ok(format!("CREATE TABLE {name} ({})", fields.join(", ")))
}

/// The SQL Server type a frame column is created with.
pub fn column_type(name: &str, dtype: &DataType) -> Result<String> {
    Ok(match dtype {
        DataType::Boolean => "BIT".into(),
        DataType::UInt8 => "TINYINT".into(),
        DataType::Int8 | DataType::Int16 => "SMALLINT".into(),
        DataType::UInt16 | DataType::Int32 => "INT".into(),
        DataType::UInt32 | DataType::Int64 => "BIGINT".into(),
        DataType::UInt64 => "DECIMAL(20, 0)".into(),
        DataType::Float32 => "REAL".into(),
        DataType::Float64 => "FLOAT".into(),
        DataType::Decimal(precision, scale) => {
            format!("DECIMAL({}, {scale})", (*precision).clamp(1, 38))
        }
        DataType::String | DataType::Categorical(..) | DataType::Enum(..) | DataType::Null => {
            "NVARCHAR(MAX)".into()
        }
        DataType::Binary => "VARBINARY(MAX)".into(),
        DataType::Date => "DATE".into(),
        DataType::Time => "TIME(7)".into(),
        DataType::Datetime(unit, zone) => {
            let digits = match unit {
                TimeUnit::Milliseconds => 3,
                TimeUnit::Microseconds => 6,
                TimeUnit::Nanoseconds => 7,
            };
            if zone.is_some() {
                format!("DATETIMEOFFSET({digits})")
            } else {
                format!("DATETIME2({digits})")
            }
        }
        other => bail!(
            "Column {name} is {other}, which MsSql does not write: cast it to a String (JSON \
             text) first"
        ),
    })
}

// Reading.

/// A result column's values, typed by its first cell (TDS gives `intn` and `floatn`
/// columns their width with the values, nulls included), in Polars builders: each value is
/// copied once, into its column.
enum Values {
    /// No typed cell yet (a decimal's nulls carry no scale): this many nulls.
    Pending(usize),
    UInt8(PrimitiveChunkedBuilder<UInt8Type>),
    Int16(PrimitiveChunkedBuilder<Int16Type>),
    Int32(PrimitiveChunkedBuilder<Int32Type>),
    Int64(PrimitiveChunkedBuilder<Int64Type>),
    Float32(PrimitiveChunkedBuilder<Float32Type>),
    Float64(PrimitiveChunkedBuilder<Float64Type>),
    Boolean(BooleanChunkedBuilder),
    /// Exact numbers and their scale.
    Decimal(PrimitiveChunkedBuilder<Int128Type>, u8),
    Text(StringChunkedBuilder),
    Binary(BinaryChunkedBuilder),
    /// Days since 1970-01-01.
    Date(PrimitiveChunkedBuilder<Int32Type>),
    /// Nanoseconds since midnight.
    Time(PrimitiveChunkedBuilder<Int64Type>),
    /// Microseconds since 1970-01-01, naive.
    DateTime(PrimitiveChunkedBuilder<Int64Type>),
    /// Microseconds since 1970-01-01 UTC.
    DateTimeOffset(PrimitiveChunkedBuilder<Int64Type>),
}

/// Rows a builder starts with room for.
const CAPACITY: usize = 1024;

fn is_null(data: &ColumnData<'_>) -> bool {
    match data {
        ColumnData::U8(v) => v.is_none(),
        ColumnData::I16(v) => v.is_none(),
        ColumnData::I32(v) => v.is_none(),
        ColumnData::I64(v) => v.is_none(),
        ColumnData::F32(v) => v.is_none(),
        ColumnData::F64(v) => v.is_none(),
        ColumnData::Bit(v) => v.is_none(),
        ColumnData::String(v) => v.is_none(),
        ColumnData::Guid(v) => v.is_none(),
        ColumnData::Binary(v) => v.is_none(),
        ColumnData::Numeric(v) => v.is_none(),
        ColumnData::Xml(v) => v.is_none(),
        ColumnData::DateTime(v) => v.is_none(),
        ColumnData::SmallDateTime(v) => v.is_none(),
        ColumnData::Time(v) => v.is_none(),
        ColumnData::Date(v) => v.is_none(),
        ColumnData::DateTime2(v) => v.is_none(),
        ColumnData::DateTimeOffset(v) => v.is_none(),
    }
}

/// Days since 1970-01-01 of a TDS date (days since 0001-01-01).
fn epoch_days(date: Date) -> i64 {
    i64::from(date.days()) - EPOCH_DAYS_FROM_YEAR_1
}

/// Nanoseconds since midnight of a TDS time.
fn time_nanos(time: Time) -> i64 {
    time.increments().cast_signed() * 10i64.pow(9 - u32::from(time.scale()))
}

fn datetime2_micros(at: DateTime2) -> i64 {
    epoch_days(at.date()) * MICROS_PER_DAY + time_nanos(at.time()) / 1000
}

fn legacy_micros(days_since_1900: i64, micros_of_day: i64) -> i64 {
    (days_since_1900 - EPOCH_DAYS_FROM_1900) * MICROS_PER_DAY + micros_of_day
}

impl Values {
    /// Typed values for a column whose first typed cell is `data`, after `pending` nulls.
    fn typed(kind: ColumnType, data: &ColumnData<'_>, pending: usize) -> Values {
        fn primitive<T: PolarsNumericType>(pending: usize) -> PrimitiveChunkedBuilder<T> {
            let mut builder =
                PrimitiveChunkedBuilder::<T>::new(PlSmallStr::EMPTY, CAPACITY.max(pending));
            for _ in 0..pending {
                builder.append_null();
            }
            builder
        }
        match data {
            ColumnData::U8(_) => Values::UInt8(primitive(pending)),
            ColumnData::I16(_) => Values::Int16(primitive(pending)),
            ColumnData::I32(_) => Values::Int32(primitive(pending)),
            ColumnData::I64(_) => Values::Int64(primitive(pending)),
            ColumnData::F32(_) => Values::Float32(primitive(pending)),
            ColumnData::F64(_) if matches!(kind, ColumnType::Money | ColumnType::Money4) => {
                Values::Decimal(primitive(pending), 4)
            }
            ColumnData::F64(_) => Values::Float64(primitive(pending)),
            ColumnData::Bit(_) => {
                let mut builder = BooleanChunkedBuilder::new(PlSmallStr::EMPTY, CAPACITY);
                for _ in 0..pending {
                    builder.append_null();
                }
                Values::Boolean(builder)
            }
            ColumnData::Numeric(n) => Values::Decimal(
                primitive(pending),
                n.map_or(0, tiberius::numeric::Numeric::scale),
            ),
            ColumnData::String(_) | ColumnData::Guid(_) | ColumnData::Xml(_) => {
                let mut builder = StringChunkedBuilder::new(PlSmallStr::EMPTY, CAPACITY);
                for _ in 0..pending {
                    builder.append_null();
                }
                Values::Text(builder)
            }
            ColumnData::Binary(_) => {
                let mut builder = BinaryChunkedBuilder::new(PlSmallStr::EMPTY, CAPACITY);
                for _ in 0..pending {
                    builder.append_null();
                }
                Values::Binary(builder)
            }
            ColumnData::Date(_) => Values::Date(primitive(pending)),
            ColumnData::Time(_) => Values::Time(primitive(pending)),
            ColumnData::DateTime(_) | ColumnData::SmallDateTime(_) | ColumnData::DateTime2(_) => {
                Values::DateTime(primitive(pending))
            }
            ColumnData::DateTimeOffset(_) => Values::DateTimeOffset(primitive(pending)),
        }
    }

    fn push(&mut self, kind: ColumnType, data: ColumnData<'static>) -> Result<()> {
        if let Values::Pending(count) = self {
            // A null keeps the column's width, except a decimal's scale.
            if matches!(data, ColumnData::Numeric(None)) {
                *count += 1;
                return Ok(());
            }
            *self = Values::typed(kind, &data, *count);
        }
        match (self, data) {
            (Values::UInt8(b), ColumnData::U8(x)) => b.append_option(x),
            (Values::Int16(b), ColumnData::I16(x)) => b.append_option(x),
            (Values::Int32(b), ColumnData::I32(x)) => b.append_option(x),
            (Values::Int64(b), ColumnData::I64(x)) => b.append_option(x),
            (Values::Float32(b), ColumnData::F32(x)) => b.append_option(x),
            (Values::Float64(b), ColumnData::F64(x)) => b.append_option(x),
            // money: TDS sends ten-thousandths, which tiberius gives as a float.
            (Values::Decimal(b, _), ColumnData::F64(x)) => {
                #[allow(
                    clippy::cast_possible_truncation,
                    reason = "Rust's float conversion: nearest, saturating"
                )]
                b.append_option(x.map(|f| (f * 10_000.0).round() as i128));
            }
            (Values::Boolean(b), ColumnData::Bit(x)) => b.append_option(x),
            (Values::Decimal(b, scale), ColumnData::Numeric(x)) => b.append_option(x.map(|n| {
                // A column's values share its scale; rescale in case one does not.
                let (value, from) = (n.value(), n.scale());
                match from.cmp(scale) {
                    std::cmp::Ordering::Equal => value,
                    std::cmp::Ordering::Less => value * 10i128.pow(u32::from(*scale - from)),
                    std::cmp::Ordering::Greater => value / 10i128.pow(u32::from(from - *scale)),
                }
            })),
            (Values::Text(b), ColumnData::String(x)) => b.append_option(x.as_deref()),
            (Values::Text(b), ColumnData::Guid(x)) => {
                b.append_option(x.map(|g| g.to_string().to_uppercase()));
            }
            (Values::Text(b), ColumnData::Xml(x)) => b.append_option(x.map(|x| x.to_string())),
            (Values::Binary(b), ColumnData::Binary(x)) => b.append_option(x.as_deref()),
            (Values::Date(b), ColumnData::Date(x)) => {
                b.append_option(x.map(|d| {
                    i32::try_from(epoch_days(d)).unwrap_or(if epoch_days(d) < 0 {
                        i32::MIN
                    } else {
                        i32::MAX
                    })
                }));
            }
            (Values::Time(b), ColumnData::Time(x)) => b.append_option(x.map(time_nanos)),
            (Values::DateTime(b), ColumnData::DateTime2(x)) => {
                b.append_option(x.map(datetime2_micros));
            }
            (Values::DateTime(b), ColumnData::DateTime(x)) => b.append_option(x.map(|at| {
                // Days since 1900 and 1/300 seconds.
                let micros = (i64::from(at.seconds_fragments()) * 10_000 + 1) / 3;
                legacy_micros(i64::from(at.days()), micros)
            })),
            (Values::DateTime(b), ColumnData::SmallDateTime(x)) => b.append_option(x.map(|at| {
                legacy_micros(
                    i64::from(at.days()),
                    i64::from(at.seconds_fragments()) * 60_000_000,
                )
            })),
            (Values::DateTimeOffset(b), ColumnData::DateTimeOffset(x)) => {
                // The date and time are UTC; the offset is how they were written.
                b.append_option(x.map(|at| datetime2_micros(at.datetime2())));
            }
            (values, data) if is_null(&data) => values.push_null(),
            (_, data) => bail!("a value of type {data:?} in a column of other values"),
        }
        Ok(())
    }

    fn push_null(&mut self) {
        match self {
            Values::Pending(count) => *count += 1,
            Values::UInt8(b) => b.append_null(),
            Values::Int16(b) => b.append_null(),
            Values::Int32(b) => b.append_null(),
            Values::Int64(b)
            | Values::Time(b)
            | Values::DateTime(b)
            | Values::DateTimeOffset(b) => b.append_null(),
            Values::Float32(b) => b.append_null(),
            Values::Float64(b) => b.append_null(),
            Values::Boolean(b) => b.append_null(),
            Values::Decimal(b, _) => b.append_null(),
            Values::Text(b) => b.append_null(),
            Values::Binary(b) => b.append_null(),
            Values::Date(b) => b.append_null(),
        }
    }

    fn into_column(self, name: &str, kind: ColumnType) -> Result<Column> {
        let name = PlSmallStr::from(name);
        let series = match self {
            Values::Pending(count) => return Ok(empty_column(name, kind, count)),
            Values::UInt8(b) => b.finish().into_series(),
            Values::Int16(b) => b.finish().into_series(),
            Values::Int32(b) => b.finish().into_series(),
            Values::Int64(b) => b.finish().into_series(),
            Values::Float32(b) => b.finish().into_series(),
            Values::Float64(b) => b.finish().into_series(),
            Values::Boolean(b) => b.finish().into_series(),
            Values::Decimal(b, scale) => b
                .finish()
                .into_series()
                .into_decimal(38, usize::from(scale))?,
            Values::Text(b) => b.finish().into_series(),
            Values::Binary(b) => b.finish().into_series(),
            Values::Date(b) => b.finish().into_series().into_date(),
            Values::Time(b) => b.finish().into_series().into_time(),
            Values::DateTime(b) => b
                .finish()
                .into_series()
                .into_datetime(TimeUnit::Microseconds, None),
            Values::DateTimeOffset(b) => b
                .finish()
                .into_series()
                .into_datetime(TimeUnit::Microseconds, Some(TimeZone::UTC)),
        };
        Ok(series.with_name(name).into_column())
    }
}

/// The dtype a column of nulls has, from its TDS type.
fn null_dtype(kind: ColumnType) -> DataType {
    match kind {
        ColumnType::Bit | ColumnType::Bitn => DataType::Boolean,
        ColumnType::Int1 => DataType::UInt8,
        ColumnType::Int2 => DataType::Int16,
        ColumnType::Int4 => DataType::Int32,
        ColumnType::Int8 | ColumnType::Intn => DataType::Int64,
        ColumnType::Float4 => DataType::Float32,
        ColumnType::Float8 | ColumnType::Floatn => DataType::Float64,
        ColumnType::Money | ColumnType::Money4 => DataType::Decimal(38, 4),
        ColumnType::Decimaln | ColumnType::Numericn => DataType::Decimal(38, 0),
        ColumnType::Daten => DataType::Date,
        ColumnType::Timen => DataType::Time,
        ColumnType::Datetime4
        | ColumnType::Datetime
        | ColumnType::Datetimen
        | ColumnType::Datetime2 => DataType::Datetime(TimeUnit::Microseconds, None),
        ColumnType::DatetimeOffsetn => {
            DataType::Datetime(TimeUnit::Microseconds, Some(TimeZone::UTC))
        }
        ColumnType::BigVarBin | ColumnType::BigBinary | ColumnType::Image => DataType::Binary,
        ColumnType::Null => DataType::Null,
        _ => DataType::String,
    }
}

fn empty_column(name: PlSmallStr, kind: ColumnType, count: usize) -> Column {
    Column::full_null(name, count, &null_dtype(kind))
}

/// The last result set of a query.
async fn read(client: &mut Connection, sql: &str) -> Result<DataFrame> {
    let mut stream = client
        .simple_query(sql)
        .await
        .map_err(|error| anyhow!("SQL Server query failed: {error}"))?;
    let mut columns: Vec<(String, ColumnType)> = Vec::new();
    let mut values: Vec<Values> = Vec::new();
    let mut rows = 0usize;
    while let Some(item) = stream
        .try_next()
        .await
        .map_err(|error| anyhow!("SQL Server query failed: {error}"))?
    {
        match item {
            QueryItem::Metadata(meta) => {
                // A new result set: the statements before it gave theirs.
                columns = meta
                    .columns()
                    .iter()
                    .map(|c| (c.name().to_string(), c.column_type()))
                    .collect();
                values = columns.iter().map(|_| Values::Pending(0)).collect();
                rows = 0;
            }
            QueryItem::Row(row) => {
                for (index, data) in row.into_iter().enumerate() {
                    let Some(column) = values.get_mut(index) else {
                        bail!("a row of more values than the result's columns");
                    };
                    column
                        .push(columns[index].1, data)
                        .map_err(|error| anyhow!("column {}: {error}", columns[index].0))?;
                }
                rows += 1;
            }
        }
    }
    let built = values
        .into_iter()
        .zip(&columns)
        .map(|(v, (name, kind))| v.into_column(name, *kind))
        .collect::<Result<Vec<_>>>()?;
    Ok(DataFrame::new(rows, built)?)
}

// Writing.

/// How a table column takes its values.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Target {
    TinyInt,
    SmallInt,
    Int,
    BigInt,
    Bit,
    Real,
    Float,
    Decimal(u8, u8),
    Text,
    Binary,
    Guid,
    Date,
    /// Fractional digits.
    Time(u8),
    DateTime2(u8),
    DateTimeOffset(u8),
    DateTime,
    SmallDateTime,
    /// money and smallmoney: written by INSERT statements.
    Money,
    /// xml: written by INSERT statements.
    Xml,
}

impl Target {
    /// Whether bulk load sends the column's values: not money and xml, nor decimals to
    /// Babelfish, which reads a bulk decimal's magnitude as 16 bytes whatever its length
    /// (SQL Server reads the length the value gives).
    fn bulk(self, babelfish: bool) -> bool {
        match self {
            Target::Money | Target::Xml => false,
            Target::Decimal(..) => !babelfish,
            _ => true,
        }
    }
}

/// A table column's target, None for the types not written here (`sql_variant`, CLR
/// types).
fn target(ty: &TypeInfo) -> Option<Target> {
    Some(match ty {
        TypeInfo::FixedLen(fixed) => match fixed {
            FixedLenType::Int1 => Target::TinyInt,
            FixedLenType::Int2 => Target::SmallInt,
            FixedLenType::Int4 => Target::Int,
            FixedLenType::Int8 => Target::BigInt,
            FixedLenType::Bit => Target::Bit,
            FixedLenType::Float4 => Target::Real,
            FixedLenType::Float8 => Target::Float,
            FixedLenType::Datetime => Target::DateTime,
            FixedLenType::Datetime4 => Target::SmallDateTime,
            FixedLenType::Money | FixedLenType::Money4 => Target::Money,
            FixedLenType::Null => return None,
        },
        TypeInfo::VarLenSized(context) => {
            let len = context.len();
            match context.r#type() {
                VarLenType::Intn => match len {
                    1 => Target::TinyInt,
                    2 => Target::SmallInt,
                    4 => Target::Int,
                    _ => Target::BigInt,
                },
                VarLenType::Bitn => Target::Bit,
                VarLenType::Floatn => {
                    if len == 4 {
                        Target::Real
                    } else {
                        Target::Float
                    }
                }
                VarLenType::Datetimen => {
                    if len == 4 {
                        Target::SmallDateTime
                    } else {
                        Target::DateTime
                    }
                }
                VarLenType::Guid => Target::Guid,
                VarLenType::Money => Target::Money,
                VarLenType::Xml => Target::Xml,
                VarLenType::BigVarChar
                | VarLenType::BigChar
                | VarLenType::NVarchar
                | VarLenType::NChar
                | VarLenType::Text
                | VarLenType::NText => Target::Text,
                VarLenType::BigVarBin | VarLenType::BigBinary | VarLenType::Image => Target::Binary,
                VarLenType::Daten => Target::Date,
                // The time types carry their fractional digits as their length.
                VarLenType::Timen => Target::Time(u8::try_from(len.min(7)).unwrap_or(u8::MAX)),
                VarLenType::Datetime2 => {
                    Target::DateTime2(u8::try_from(len.min(7)).unwrap_or(u8::MAX))
                }
                VarLenType::DatetimeOffsetn => {
                    Target::DateTimeOffset(u8::try_from(len.min(7)).unwrap_or(u8::MAX))
                }
                _ => return None,
            }
        }
        TypeInfo::VarLenSizedPrecision {
            precision, scale, ..
        } => Target::Decimal(*precision, *scale),
        TypeInfo::Xml { .. } => Target::Xml,
        TypeInfo::Udt(_) => return None,
    })
}

/// A frame column cast for its table column, ready to give each row's value.
struct Prepared {
    name: String,
    target: Target,
    series: Series,
}

fn cast(series: &Series, dtype: &DataType) -> Result<Series> {
    Ok(series.strict_cast(dtype)?.rechunk())
}

impl Prepared {
    fn new(series: &Series, target: Target) -> Result<Prepared> {
        let name = series.name().to_string();
        let utc = |s: &Series| -> Result<Series> {
            // Aware datetimes as their UTC instants, naive as written.
            cast(s, &DataType::Datetime(TimeUnit::Microseconds, None))
        };
        let series = match target {
            Target::TinyInt | Target::SmallInt | Target::Int | Target::BigInt => {
                cast(series, &DataType::Int64)?
            }
            Target::Bit => cast(series, &DataType::Boolean)?,
            Target::Real | Target::Float => cast(series, &DataType::Float64)?,
            Target::Decimal(precision, scale) => cast(
                series,
                &DataType::Decimal(usize::from(precision), usize::from(scale)),
            )?,
            Target::Money => cast(series, &DataType::Decimal(38, 4))?,
            Target::Text | Target::Guid | Target::Xml => cast(series, &DataType::String)?,
            Target::Binary => cast(series, &DataType::Binary)?,
            Target::Date => cast(series, &DataType::Date)?,
            Target::Time(_) => cast(series, &DataType::Time)?,
            Target::DateTime2(_)
            | Target::DateTimeOffset(_)
            | Target::DateTime
            | Target::SmallDateTime => match series.dtype() {
                DataType::Datetime(..) | DataType::Date => utc(series)?,
                other => bail!("is {other}, not a datetime"),
            },
        }
        .with_name(PlSmallStr::from(name.as_str()));
        Ok(Prepared {
            name,
            target,
            series,
        })
    }

    /// The value of row `index` as the column's type.
    fn cell(&self, index: usize) -> Result<ColumnData<'static>> {
        let s = &self.series;
        let int = |low: i64, high: i64| -> Result<Option<i64>> {
            match s.i64()?.get(index) {
                Some(n) if !(low..=high).contains(&n) => {
                    bail!("{n} is out of the column's range")
                }
                other => Ok(other),
            }
        };
        let micros = || -> Result<Option<i64>> { Ok(s.datetime()?.physical().get(index)) };
        Ok(match self.target {
            Target::Money | Target::Xml => bail!("money and xml are written by INSERT"),
            Target::TinyInt => {
                ColumnData::U8(int(0, 255)?.map(|n| u8::try_from(n.max(0)).unwrap_or(u8::MAX)))
            }
            Target::SmallInt => ColumnData::I16(
                int(i16::MIN.into(), i16::MAX.into())?
                    .map(|n| i16::try_from(n).unwrap_or(if n < 0 { i16::MIN } else { i16::MAX })),
            ),
            Target::Int => ColumnData::I32(
                int(i32::MIN.into(), i32::MAX.into())?
                    .map(|n| i32::try_from(n).unwrap_or(if n < 0 { i32::MIN } else { i32::MAX })),
            ),
            Target::BigInt => ColumnData::I64(int(i64::MIN, i64::MAX)?),
            Target::Bit => ColumnData::Bit(s.bool()?.get(index)),
            #[allow(
                clippy::cast_possible_truncation,
                reason = "Rust's float conversion: nearest, saturating"
            )]
            Target::Real => ColumnData::F32(s.f64()?.get(index).map(|f| f as f32)),
            Target::Float => ColumnData::F64(s.f64()?.get(index)),
            Target::Decimal(_, scale) => ColumnData::Numeric(
                s.decimal()?
                    .physical()
                    .get(index)
                    .map(|n| Numeric::new_with_scale(n, scale)),
            ),
            Target::Text => {
                ColumnData::String(s.str()?.get(index).map(|t| Cow::Owned(t.to_string())))
            }
            Target::Binary => {
                ColumnData::Binary(s.binary()?.get(index).map(|b| Cow::Owned(b.to_vec())))
            }
            Target::Guid => ColumnData::Guid(match s.str()?.get(index) {
                Some(text) => Some(
                    Uuid::parse_str(text.trim())
                        .map_err(|_| anyhow!("{text} is not a uniqueidentifier"))?,
                ),
                None => None,
            }),
            Target::Date => ColumnData::Date(match s.date()?.physical().get(index) {
                Some(days) => Some(tds_date(i64::from(days))?),
                None => None,
            }),
            Target::Time(scale) => ColumnData::Time(
                s.time()?
                    .physical()
                    .get(index)
                    .map(|nanos| tds_time(nanos, scale)),
            ),
            Target::DateTime2(scale) => ColumnData::DateTime2(match micros()? {
                Some(us) => Some(tds_datetime2(us, scale)?),
                None => None,
            }),
            Target::DateTimeOffset(scale) => ColumnData::DateTimeOffset(match micros()? {
                Some(us) => Some(DateTimeOffset::new(tds_datetime2(us, scale)?, 0)),
                None => None,
            }),
            Target::DateTime => ColumnData::DateTime(match micros()? {
                Some(us) => {
                    let (days, of_day) =
                        (us.div_euclid(MICROS_PER_DAY), us.rem_euclid(MICROS_PER_DAY));
                    let days = days + EPOCH_DAYS_FROM_1900;
                    // 1/300 seconds, rounded; a day's last tick rounds into the next day.
                    let mut ticks = (of_day * 3 + 5_000) / 10_000;
                    let mut days = days;
                    if ticks >= 86_400 * 300 {
                        ticks -= 86_400 * 300;
                        days += 1;
                    }
                    Some(TdsDateTime::new(
                        i32::try_from(days)
                            .map_err(|_| anyhow!("a date out of datetime's range"))?,
                        u32::try_from(ticks.max(0)).unwrap_or(u32::MAX),
                    ))
                }
                None => None,
            }),
            Target::SmallDateTime => ColumnData::SmallDateTime(match micros()? {
                Some(us) => {
                    let minutes = (us + 30_000_000).div_euclid(60_000_000);
                    let (days, minute) = (minutes.div_euclid(1440), minutes.rem_euclid(1440));
                    Some(SmallDateTime::new(
                        u16::try_from(days + EPOCH_DAYS_FROM_1900)
                            .map_err(|_| anyhow!("a date out of smalldatetime's range"))?,
                        u16::try_from(minute.max(0)).unwrap_or(u16::MAX),
                    ))
                }
                None => None,
            }),
        })
    }

    /// The value of row `index` as a T-SQL literal of the column's type.
    fn literal(&self, index: usize) -> Result<String> {
        let s = &self.series;
        let null = || Ok("NULL".to_string());
        let int = |low: i64, high: i64| -> Result<String> {
            match s.i64()?.get(index) {
                Some(n) if !(low..=high).contains(&n) => {
                    bail!("{n} is out of the column's range")
                }
                Some(n) => Ok(n.to_string()),
                None => null(),
            }
        };
        let timed = |kind: &str, text: Option<String>| -> Result<String> {
            Ok(text.map_or_else(|| "NULL".to_string(), |t| format!("CAST(N'{t}' AS {kind})")))
        };
        let micros = || -> Result<Option<String>> {
            s.datetime()?
                .physical()
                .get(index)
                .map(|us| {
                    chrono::DateTime::from_timestamp_micros(us)
                        .map(|at| at.naive_utc().format("%Y-%m-%dT%H:%M:%S%.6f").to_string())
                        .ok_or_else(|| anyhow!("{us} microseconds is out of range"))
                })
                .transpose()
        };
        match self.target {
            Target::TinyInt => int(0, 255),
            Target::SmallInt => int(i16::MIN.into(), i16::MAX.into()),
            Target::Int => int(i32::MIN.into(), i32::MAX.into()),
            Target::BigInt => int(i64::MIN, i64::MAX),
            Target::Bit => Ok(s
                .bool()?
                .get(index)
                .map_or("NULL", |b| if b { "1" } else { "0" })
                .to_string()),
            Target::Real | Target::Float => match s.f64()?.get(index) {
                Some(f) if !f.is_finite() => bail!("{f} is not a number SQL Server holds"),
                Some(f) => Ok(format!("{f:e}")),
                None => null(),
            },
            Target::Decimal(..) | Target::Money => {
                let scale = match self.target {
                    Target::Decimal(_, scale) => scale,
                    _ => 4,
                };
                Ok(s.decimal()?
                    .physical()
                    .get(index)
                    .map_or_else(|| "NULL".to_string(), |n| scaled_text(n, scale)))
            }
            Target::Text | Target::Xml => Ok(s
                .str()?
                .get(index)
                .map_or_else(|| "NULL".to_string(), literal)),
            Target::Guid => match s.str()?.get(index) {
                Some(text) => {
                    let id = Uuid::parse_str(text.trim())
                        .map_err(|_| anyhow!("{text} is not a uniqueidentifier"))?;
                    Ok(literal(&id.to_string().to_uppercase()))
                }
                None => null(),
            },
            Target::Binary => Ok(s.binary()?.get(index).map_or_else(
                || "NULL".to_string(),
                |bytes| {
                    let mut text = String::with_capacity(2 + bytes.len() * 2);
                    text.push_str("0x");
                    for b in bytes {
                        let _ = write!(text, "{b:02X}");
                    }
                    text
                },
            )),
            Target::Date => timed(
                "DATE",
                match s.date()?.physical().get(index) {
                    Some(days) => Some(
                        chrono::NaiveDate::from_num_days_from_ce_opt(days + 719_163)
                            .ok_or_else(|| anyhow!("{days} days is out of range"))?
                            .format("%Y-%m-%d")
                            .to_string(),
                    ),
                    None => None,
                },
            ),
            Target::Time(scale) => timed(
                &format!("TIME({scale})"),
                s.time()?.physical().get(index).map(|nanos| {
                    let ticks = nanos / 100;
                    let seconds = ticks / 10_000_000;
                    format!(
                        "{:02}:{:02}:{:02}.{:07}",
                        seconds / 3600,
                        seconds % 3600 / 60,
                        seconds % 60,
                        ticks % 10_000_000
                    )
                }),
            ),
            Target::DateTime2(scale) => timed(&format!("DATETIME2({scale})"), micros()?),
            Target::DateTimeOffset(scale) => timed(
                &format!("DATETIMEOFFSET({scale})"),
                micros()?.map(|t| format!("{t}+00:00")),
            ),
            // datetime literals take three fractional digits: through datetime2.
            Target::DateTime | Target::SmallDateTime => {
                let kind = if self.target == Target::DateTime {
                    "DATETIME"
                } else {
                    "SMALLDATETIME"
                };
                Ok(micros()?.map_or_else(
                    || "NULL".to_string(),
                    |t| format!("CAST(CAST(N'{t}' AS DATETIME2(6)) AS {kind})"),
                ))
            }
        }
    }
}

/// A number's text with `scale` digits after the point.
fn scaled_text(value: i128, scale: u8) -> String {
    let digits = value.unsigned_abs().to_string();
    let scale = usize::from(scale);
    let text = if scale == 0 {
        digits
    } else if digits.len() > scale {
        format!(
            "{}.{}",
            &digits[..digits.len() - scale],
            &digits[digits.len() - scale..]
        )
    } else {
        format!("0.{}{digits}", "0".repeat(scale - digits.len()))
    };
    if value < 0 { format!("-{text}") } else { text }
}

/// A TDS date from days since 1970-01-01.
fn tds_date(days: i64) -> Result<Date> {
    u32::try_from(days + EPOCH_DAYS_FROM_YEAR_1)
        .map(Date::new)
        .map_err(|_| anyhow!("a date before year 1"))
}

/// A TDS time of `scale` fractional digits from nanoseconds since midnight.
fn tds_time(nanos: i64, scale: u8) -> Time {
    Time::new(
        nanos.cast_unsigned() / 10u64.pow(9 - u32::from(scale)),
        scale,
    )
}

/// A TDS datetime2 of `scale` digits from microseconds since 1970-01-01.
fn tds_datetime2(micros: i64, scale: u8) -> Result<DateTime2> {
    let days = micros.div_euclid(MICROS_PER_DAY);
    let of_day = micros.rem_euclid(MICROS_PER_DAY);
    Ok(DateTime2::new(
        tds_date(days)?,
        tds_time(of_day * 1000, scale),
    ))
}

/// Rows of one INSERT statement: SQL Server's limit for a VALUES list.
const INSERT_ROWS: usize = 1000;

/// Sends the frame's rows to the table, its columns matched by name: by bulk load, or by
/// INSERT statements of up to 1,000 rows in one transaction when a column's type is not
/// bulk loaded ([`Target::bulk`]).
async fn write_rows(
    client: &mut Connection,
    frame: &DataFrame,
    table: &str,
    name: &str,
    babelfish: bool,
) -> Result<u64> {
    let metadata = client
        .column_metadata(name, &["*"])
        .await
        .map_err(|error| anyhow!("SQL Server could not describe {table}: {error}"))?;
    let mut prepared = Vec::with_capacity(frame.width());
    for column in frame.columns() {
        let series = column.as_materialized_series();
        let column_name = series.name().as_str();
        let mut found = metadata
            .iter()
            .find(|m| m.col_name.eq_ignore_ascii_case(column_name));
        if found.is_none() && babelfish {
            // Babelfish keeps PostgreSQL's 63-byte names and describes a longer column by its
            // first 63 bytes, whole characters: matched by the full name, every write into
            // such a table failed (L-241). The rows still name it in full, which Babelfish
            // maps to the column; the cut name maps to none.
            let cut = babelfish_name(column_name);
            found = metadata
                .iter()
                .find(|m| m.col_name.eq_ignore_ascii_case(cut));
        }
        let found = found.ok_or_else(|| anyhow!("Table {table} has no column {column_name}"))?;
        if found.base.flags.contains(ColumnFlag::Identity)
            || found.base.flags.contains(ColumnFlag::Computed)
        {
            bail!(
                "Column {column_name} of {table} is filled by SQL Server: leave it out of the frame"
            );
        }
        let target = target(&found.base.ty).ok_or_else(|| {
            anyhow!(
                "Column {column_name} of {table} has a type MsSql does not write \
                 (sql_variant or a CLR type; {:?}): write it with execute",
                found.base.ty
            )
        })?;
        prepared.push(
            Prepared::new(series, target)
                .map_err(|error| anyhow!("Column {column_name}: {error}"))?,
        );
    }
    let names: Vec<String> = prepared.iter().map(|p| quote(&p.name)).collect();
    if !prepared.iter().all(|p| p.target.bulk(babelfish)) {
        return insert_rows(client, frame.height(), &prepared, &names, table, name).await;
    }
    let names: Vec<&str> = names.iter().map(String::as_str).collect();
    let mut request = client
        .bulk_insert_columns(name, &names)
        .await
        .map_err(|error| anyhow!("SQL Server could not start the bulk load of {table}: {error}"))?;
    for index in 0..frame.height() {
        let mut row = TokenRow::with_capacity(prepared.len());
        for column in &prepared {
            row.push(
                column
                    .cell(index)
                    .map_err(|error| anyhow!("Column {}, row {index}: {error}", column.name))?,
            );
        }
        request
            .send(row)
            .await
            .map_err(|error| anyhow!("SQL Server refused row {index} of {table}: {error}"))?;
    }
    let result = request
        .finalize()
        .await
        .map_err(|error| anyhow!("SQL Server could not end the bulk load of {table}: {error}"))?;
    Ok(result.total())
}

/// Babelfish's longest name, in bytes (PostgreSQL's NAMEDATALEN - 1).
const BABELFISH_NAME_BYTES: usize = 63;

/// How Babelfish describes a column named `name`: its first 63 bytes, whole characters.
fn babelfish_name(name: &str) -> &str {
    if name.len() <= BABELFISH_NAME_BYTES {
        return name;
    }
    let end = (0..=BABELFISH_NAME_BYTES)
        .rev()
        .find(|&end| name.is_char_boundary(end))
        .unwrap_or(0);
    &name[..end]
}

async fn run(client: &mut Connection, sql: &str) -> tiberius::Result<()> {
    client.simple_query(sql).await?.into_results().await?;
    Ok(())
}

/// The rows by INSERT statements of literals, in one transaction.
async fn insert_rows(
    client: &mut Connection,
    height: usize,
    prepared: &[Prepared],
    names: &[String],
    table: &str,
    name: &str,
) -> Result<u64> {
    let head = format!("INSERT INTO {name} ({}) VALUES ", names.join(", "));
    run(client, "BEGIN TRANSACTION")
        .await
        .map_err(|error| anyhow!("SQL Server could not begin a transaction: {error}"))?;
    let mut sent = async || -> Result<()> {
        let mut start = 0;
        while start < height {
            let end = (start + INSERT_ROWS).min(height);
            let mut statement = head.clone();
            for index in start..end {
                if index > start {
                    statement.push_str(", ");
                }
                statement.push('(');
                for (at, column) in prepared.iter().enumerate() {
                    if at > 0 {
                        statement.push_str(", ");
                    }
                    statement.push_str(&column.literal(index).map_err(|error| {
                        anyhow!("Column {}, row {index}: {error}", column.name)
                    })?);
                }
                statement.push(')');
            }
            run(client, &statement).await.map_err(|error| {
                anyhow!("SQL Server could not insert rows {start} to {end} into {table}: {error}")
            })?;
            start = end;
        }
        Ok(())
    };
    match sent().await {
        Ok(()) => {
            run(client, "COMMIT")
                .await
                .map_err(|error| anyhow!("SQL Server could not commit: {error}"))?;
            Ok(height as u64)
        }
        Err(error) => {
            let _ = run(client, "IF @@TRANCOUNT > 0 ROLLBACK").await;
            Err(error)
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn names_and_literals_are_quoted() {
        assert_eq!(quote("a]b"), "[a]]b]");
        assert_eq!(literal("it's"), "N'it''s'");
    }

    #[test]
    fn frames_create_their_columns_types() {
        let of = |dtype: DataType| column_type("c", &dtype).unwrap();
        assert_eq!(of(DataType::Int64), "BIGINT");
        assert_eq!(of(DataType::Int8), "SMALLINT");
        assert_eq!(of(DataType::UInt64), "DECIMAL(20, 0)");
        assert_eq!(of(DataType::Decimal(12, 3)), "DECIMAL(12, 3)");
        assert_eq!(
            of(DataType::Datetime(TimeUnit::Microseconds, None)),
            "DATETIME2(6)"
        );
        assert_eq!(
            of(DataType::Datetime(
                TimeUnit::Nanoseconds,
                Some(TimeZone::UTC)
            )),
            "DATETIMEOFFSET(7)"
        );
        assert!(
            column_type("c", &DataType::List(Box::new(DataType::Int64)))
                .unwrap_err()
                .to_string()
                .contains("cast it to a String")
        );
    }

    #[test]
    fn settings_choose_the_encryption() {
        let settings = |pairs: &[(&str, &str)]| -> HashMap<String, String> {
            pairs
                .iter()
                .map(|(k, v)| (k.to_string(), v.to_string()))
                .collect()
        };
        let base = [("MSSQL_HOST", "db.example.com,1444"), ("MSSQL_USER", "u")];
        let built = config(&settings(&base)).unwrap();
        assert_eq!(built.get_addr(), "db.example.com:1444");
        assert!(config(&settings(&[("MSSQL_HOST", "h\\SQLEXPRESS")])).is_err());
        assert!(
            config(&settings(&[
                ("MSSQL_HOST", "h"),
                ("MSSQL_ENCRYPT", "maybe")
            ]))
            .unwrap_err()
            .to_string()
            .contains("MSSQL_ENCRYPT")
        );
        assert!(
            config(&settings(&[
                ("MSSQL_HOST", "h"),
                ("MSSQL_AUTHENTICATION", "ActiveDirectoryPassword")
            ]))
            .is_err()
        );
    }

    #[test]
    fn values_are_typed_by_their_first_value() {
        let mut values = Values::Pending(0);
        values
            .push(ColumnType::Intn, ColumnData::I32(None))
            .unwrap();
        values
            .push(ColumnType::Intn, ColumnData::I32(Some(7)))
            .unwrap();
        let column = values.into_column("n", ColumnType::Intn).unwrap();
        assert_eq!(column.dtype(), &DataType::Int32);
        assert_eq!(column.i32().unwrap().get(0), None);
        assert_eq!(column.i32().unwrap().get(1), Some(7));

        let mut money = Values::Pending(0);
        money
            .push(ColumnType::Money, ColumnData::F64(Some(12.3456)))
            .unwrap();
        let column = money.into_column("m", ColumnType::Money).unwrap();
        assert_eq!(column.dtype(), &DataType::Decimal(38, 4));
        assert_eq!(column.decimal().unwrap().physical().get(0), Some(123_456));

        let empty = Values::Pending(2)
            .into_column("d", ColumnType::DatetimeOffsetn)
            .unwrap();
        assert_eq!(
            empty.dtype(),
            &DataType::Datetime(TimeUnit::Microseconds, Some(TimeZone::UTC))
        );
        assert_eq!(empty.null_count(), 2);
    }

    #[test]
    fn dates_and_times_convert_both_ways() {
        // 2024-01-02 03:04:05.5 UTC.
        let micros = 1_704_164_645_500_000i64;
        let at = tds_datetime2(micros, 7).unwrap();
        assert_eq!(datetime2_micros(at), micros);
        assert_eq!(at.time().increments(), 110_455_000_000);
        let at = tds_datetime2(micros, 3).unwrap();
        assert_eq!(at.time().increments(), 11_045_500);
        assert_eq!(epoch_days(tds_date(0).unwrap()), 0);
        assert!(tds_date(-EPOCH_DAYS_FROM_YEAR_1 - 1).is_err());
        assert_eq!(time_nanos(tds_time(1_250_000_000, 3)), 1_250_000_000);
    }

    #[test]
    fn frame_columns_are_cast_to_their_table_columns() {
        let ints = Series::new("n".into(), &[Some(1i64), None, Some(300)]);
        let tiny = Prepared::new(&ints, Target::TinyInt).unwrap();
        assert_eq!(tiny.cell(0).unwrap(), ColumnData::U8(Some(1)));
        assert_eq!(tiny.cell(1).unwrap(), ColumnData::U8(None));
        assert!(
            tiny.cell(2)
                .unwrap_err()
                .to_string()
                .contains("out of the column's range")
        );

        let amounts = Series::new("a".into(), &[1.25f64, -0.5]);
        let decimal = Prepared::new(&amounts, Target::Decimal(10, 2)).unwrap();
        assert_eq!(
            decimal.cell(0).unwrap(),
            ColumnData::Numeric(Some(Numeric::new_with_scale(125, 2)))
        );
        let ids = Series::new("g".into(), &["6F9619FF-8B86-D011-B42D-00C04FC964FF"]);
        assert!(matches!(
            Prepared::new(&ids, Target::Guid).unwrap().cell(0).unwrap(),
            ColumnData::Guid(Some(_))
        ));
        let money = Prepared::new(&amounts, Target::Money).unwrap();
        assert_eq!(money.literal(1).unwrap(), "-0.5000");
        assert!(!Target::Decimal(10, 2).bulk(true) && Target::Decimal(10, 2).bulk(false));
        let at = Series::new("at".into(), &[1_704_164_645_500_000i64])
            .cast(&DataType::Datetime(TimeUnit::Microseconds, None))
            .unwrap();
        assert_eq!(
            Prepared::new(&at, Target::DateTimeOffset(3))
                .unwrap()
                .literal(0)
                .unwrap(),
            "CAST(N'2024-01-02T03:04:05.500000+00:00' AS DATETIMEOFFSET(3))"
        );
        assert_eq!(
            Prepared::new(&at, Target::DateTime)
                .unwrap()
                .literal(0)
                .unwrap(),
            "CAST(CAST(N'2024-01-02T03:04:05.500000' AS DATETIME2(6)) AS DATETIME)"
        );
        let day = Prepared::new(&at, Target::Date).unwrap();
        assert_eq!(day.literal(0).unwrap(), "CAST(N'2024-01-02' AS DATE)");
        assert_eq!(scaled_text(-5, 2), "-0.05");
        let texts = Series::new("t".into(), &["x"]);
        assert!(
            Prepared::new(&texts, Target::DateTime2(6))
                .err()
                .unwrap()
                .to_string()
                .contains("not a datetime")
        );
    }
}
