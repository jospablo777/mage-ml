//! The SQL Server Singer destination (ADR-0050): what `destinations/mssql` wrote, through
//! the engine's Singer driver ([`mage_singer::destination`]).
//!
//! Settings: the connection's ([`crate::Settings`]), `schema`, `table`, `lower_case`
//! (`use_lowercase`), `skip_schema_creation`, `keep_identity` (write the stream's values
//! into the table's identity column, with `IDENTITY_INSERT` or bulk load's `KEEP_IDENTITY`;
//! without it such a stream is refused, naming the column, before anything is written).
//! A stream with a value for a computed column is refused the same way.
//!
//! As the Python program: the schema made when missing, the table with the stream's
//! columns (NOT NULL where the schema allows no null, the key as PRIMARY KEY, unique
//! constraints as UNIQUE), new columns added, names cleaned as the MySQL destination cleans
//! them (lower case, `_` before a reserved word), `--truncate_table` by TRUNCATE TABLE.
//!
//! Different on purpose (no Python output to compare: its ODBC driver is Microsoft's, which
//! MageML does not install):
//! - Types that keep the values: BIGINT, FLOAT, BIT, NVARCHAR(MAX) (NVARCHAR(450) for key
//!   and unique columns, which an index holds), DATETIMEOFFSET(6) for date-times,
//!   NVARCHAR(MAX) JSON for objects and arrays. Python's DECIMAL dropped every fraction
//!   (DECIMAL(18, 0)), CHAR(255) padded text with spaces, cut nothing longer and lost
//!   characters outside the database's code page, and booleans and date-times were
//!   CHAR(52) text.
//! - A batch is one transaction, its rows in statements of up to 1,000 (SQL Server's limit
//!   for VALUES; Python sent a batch's rows in one statement, which failed past 1,000).
//! - Upserts stage the batch in a temporary table, then UPDATE the rows whose key matches
//!   and INSERT the others (Python's MERGE: Babelfish has none, and SQL Server's has known
//!   concurrency faults); a key's last record in the batch wins.
//! - Names in brackets, so a table or schema name any SQL Server accepts works; new columns
//!   one ALTER TABLE each.
//! - Rows sent by TDS bulk load, each value in its column's type ([`crate::bulk`]), to the
//!   table's columns by name: identity and computed columns are left to the server. A
//!   table with a type bulk load is not used for (money, datetime, text, xml, ...) gets
//!   INSERT statements of up to 1,000 rows instead. So
//!   does a table with a decimal column on Babelfish, which reads a bulk-loaded decimal's
//!   magnitude as 16 bytes whatever the length the value gives.

use mage_singer::destination::{Records, StreamSchema, Writer};
use mage_singer::mysql::clean_column_name;
use mage_singer::pyvalue::float_str;
use mage_singer::records::literal_eval;
use mage_singer::schema::{Column, Dialect, FORMAT_DATETIME, columns};
use mage_singer::{PyValue, SingerError};
use tokio::runtime::Handle;

use crate::bulk::{self, TableColumn};
use crate::{Connection, Settings, error, open, text};

/// SQL Server's most rows in one VALUES list.
const ROWS_PER_STATEMENT: usize = 1000;
/// A statement's text kept under this many bytes.
const STATEMENT_BYTES: usize = 4 << 20;

fn invalid(message: impl Into<String>) -> SingerError {
    SingerError::Invalid(message.into())
}

fn bracketed(name: &str) -> String {
    format!("[{}]", name.replace(']', "]]"))
}

/// An N'...' literal.
fn literal(text: &str) -> String {
    format!("N'{}'", text.replace('\'', "''"))
}

/// SQL Server's types for the stream's columns.
struct MsSql;

impl Dialect for MsSql {
    fn string_type(&self) -> &'static str {
        "NVARCHAR(MAX)"
    }

    fn convert(&self, singer_type: &str, settings: &PyValue) -> Option<String> {
        let datetime = settings.get("format").and_then(PyValue::as_str) == Some(FORMAT_DATETIME);
        Some(
            match singer_type {
                "boolean" => "BIT",
                "integer" => "BIGINT",
                "number" => "FLOAT",
                "object" => "NVARCHAR(MAX)",
                "string" if datetime => "DATETIMEOFFSET(6)",
                "string" => "NVARCHAR(MAX)",
                _ => return None,
            }
            .to_string(),
        )
    }

    fn array_type(&self, _item_type_converted: &str) -> String {
        "NVARCHAR(MAX)".into()
    }
}

/// The SQL expression of a value in `column`.
fn value_sql(column: &Column, value: Option<&PyValue>) -> Result<String, SingerError> {
    let Some(value) = value.filter(|v| !v.is_null()) else {
        return Ok("NULL".into());
    };
    if column.is_array() || column.singer_type == "object" {
        let json = match value {
            PyValue::Str(text) if column.is_array() => literal_eval(text)?.dumps(),
            PyValue::Str(text) => text.clone(),
            other => other.dumps(),
        };
        return Ok(literal(&json));
    }
    Ok(match (column.singer_type.as_str(), value) {
        ("boolean", PyValue::Bool(b)) => if *b { "1" } else { "0" }.into(),
        ("integer" | "number", PyValue::Int(digits) | PyValue::Decimal(digits)) => digits.clone(),
        ("integer" | "number", PyValue::Float(f)) => {
            if !f.is_finite() {
                return Err(invalid(format!(
                    "Column {}: {} is not a number SQL Server holds.",
                    column.name,
                    float_str(*f)
                )));
            }
            float_str(*f)
        }
        ("integer" | "number", PyValue::Bool(b)) => if *b { "1" } else { "0" }.into(),
        (_, PyValue::Dict(_) | PyValue::List(_)) => literal(&value.dumps()),
        // Date-times converted by name (Babelfish converts no text implicitly in VALUES).
        ("string", other) if column.type_converted.starts_with("DATETIMEOFFSET") => format!(
            "CAST({} AS {})",
            literal(&other.py_str_any()),
            column.type_converted
        ),
        // Text, or a value SQL Server converts to the column's type.
        (_, other) => literal(&other.py_str_any()),
    })
}

pub struct SingerMssql {
    handle: Handle,
    settings: Settings,
    conn: Option<Connection>,
    schema: String,
    table: String,
    lower_case: bool,
    skip_schema_creation: bool,
    schema_created: bool,
    /// Babelfish for PostgreSQL, known after the first table's columns are read.
    babelfish: Option<bool>,
    /// `keep_identity`: the stream's values go into the table's identity column.
    keep_identity: bool,
}

impl SingerMssql {
    pub fn connect(handle: Handle, config: &PyValue) -> Result<SingerMssql, SingerError> {
        let settings = Settings::new(config, "destination")?;
        let needs = |key: &str| {
            text(config, key).filter(|v| !v.is_empty()).ok_or_else(|| {
                invalid(format!(
                    "The SQL Server destination needs {key} in its config."
                ))
            })
        };
        let lower_case = match config
            .get("lower_case")
            .or_else(|| config.get("use_lowercase"))
        {
            Some(v) if !v.is_null() => v.truthy(),
            _ => true,
        };
        Ok(SingerMssql {
            handle,
            settings,
            conn: None,
            schema: needs("schema")?,
            table: needs("table")?,
            lower_case,
            skip_schema_creation: config.get("skip_schema_creation") == Some(&PyValue::Bool(true)),
            schema_created: false,
            babelfish: None,
            keep_identity: match config.get("keep_identity") {
                None | Some(PyValue::Null) => false,
                Some(PyValue::Bool(value)) => *value,
                Some(other) => {
                    return Err(invalid(format!(
                        "keep_identity is true or false, not {}.",
                        other.dumps()
                    )));
                }
            },
        })
    }

    fn name(&self, column: &str) -> String {
        clean_column_name(column, self.lower_case)
    }

    fn full_table(&self) -> String {
        format!("{}.{}", bracketed(&self.schema), bracketed(&self.table))
    }

    /// Runs statements in order on the connection, opening one when there is none.
    fn run(&mut self, statements: &[String]) -> Result<(), SingerError> {
        if self.conn.is_none() {
            self.conn = Some(self.handle.block_on(open(&self.settings))?);
        }
        let conn = self.conn.as_mut().expect("opened");
        let result = self.handle.block_on(async {
            for statement in statements {
                conn.simple_query(statement.as_str())
                    .await
                    .map_err(|e| error("writing", &e))?
                    .into_results()
                    .await
                    .map_err(|e| error("writing", &e))?;
            }
            Ok::<(), SingerError>(())
        });
        if result.is_err() {
            // A failed statement may leave a transaction open: the next batch starts afresh.
            self.conn = None;
        }
        result
    }

    /// The first column of a query's rows, as text.
    fn texts(&mut self, query: &str) -> Result<Vec<String>, SingerError> {
        if self.conn.is_none() {
            self.conn = Some(self.handle.block_on(open(&self.settings))?);
        }
        let conn = self.conn.as_mut().expect("opened");
        let rows = self.handle.block_on(async {
            conn.simple_query(query)
                .await
                .map_err(|e| error("reading the table", &e))?
                .into_first_result()
                .await
                .map_err(|e| error("reading the table", &e))
        })?;
        Ok(rows
            .into_iter()
            .filter_map(|row| {
                row.try_get::<&str, usize>(0)
                    .ok()
                    .flatten()
                    .map(str::to_string)
            })
            .collect())
    }

    /// `--test_connection`: the server answers.
    pub fn check(&mut self) -> Result<(), SingerError> {
        self.run(&["SELECT 1".to_string()])
    }

    fn table_exists(&mut self) -> Result<bool, SingerError> {
        let query = format!(
            "SELECT table_name FROM information_schema.tables WHERE table_schema = {} AND \
             table_name = {}",
            literal(&self.schema),
            literal(&self.table)
        );
        Ok(!self.texts(&query)?.is_empty())
    }

    /// `--truncate_table`: TRUNCATE TABLE, when the table is there.
    pub fn truncate(&mut self) -> Result<String, SingerError> {
        let name = format!("{}.{}", self.schema, self.table);
        if !self.table_exists()? {
            return Ok(format!(
                "Table {name} does not exist yet, nothing to truncate."
            ));
        }
        self.run(&[format!("TRUNCATE TABLE {}", self.full_table())])?;
        Ok(format!(
            "Truncated table {name} before the FULL_TABLE sync."
        ))
    }

    /// A column's definition; key and unique text columns fit an index.
    fn definition(&self, column: &Column, stream: &StreamSchema) -> String {
        let keyed = stream.key_properties.contains(&column.name)
            || stream.unique_constraints.contains(&column.name);
        let kind = if keyed && column.type_converted == "NVARCHAR(MAX)" {
            "NVARCHAR(450)"
        } else {
            column.type_converted.as_str()
        };
        let nullable = column
            .settings
            .get("type")
            .map(|t| mage_singer::schema::types_of(Some(t)))
            .is_none_or(|types| types.iter().any(|t| t == "null"));
        format!(
            "{} {kind}{}",
            bracketed(&self.name(&column.name)),
            if nullable { "" } else { " NOT NULL" }
        )
    }

    /// The schema, and the table or its new columns.
    fn prepare(&mut self, stream: &StreamSchema, columns: &[Column]) -> Result<(), SingerError> {
        if !self.schema_created && !self.skip_schema_creation {
            self.run(&[format!(
                "IF NOT EXISTS (SELECT 1 FROM sys.schemas WHERE name = {}) EXEC({})",
                literal(&self.schema),
                literal(&format!("CREATE SCHEMA {}", bracketed(&self.schema)))
            )])?;
        }
        self.schema_created = true;
        if !self.table_exists()? {
            let mut parts: Vec<String> =
                columns.iter().map(|c| self.definition(c, stream)).collect();
            let names = |keys: &[String]| {
                keys.iter()
                    .map(|k| bracketed(&self.name(k)))
                    .collect::<Vec<_>>()
                    .join(", ")
            };
            if !stream.unique_constraints.is_empty()
                && stream.unique_constraints != stream.key_properties
            {
                parts.push(format!("UNIQUE ({})", names(&stream.unique_constraints)));
            }
            if !stream.key_properties.is_empty() {
                parts.push(format!("PRIMARY KEY ({})", names(&stream.key_properties)));
            }
            let create = format!("CREATE TABLE {} ({})", self.full_table(), parts.join(", "));
            return self.run(&[create]);
        }
        let present: Vec<String> = self
            .texts(&format!(
                "SELECT column_name FROM information_schema.columns WHERE table_schema = {} \
                 AND table_name = {}",
                literal(&self.schema),
                literal(&self.table)
            ))?
            .into_iter()
            .map(|c| c.to_lowercase())
            .collect();
        let new: Vec<String> = columns
            .iter()
            .filter(|c| !present.contains(&self.name(&c.name).to_lowercase()))
            .map(|c| {
                // A column added to rows already there takes nulls.
                let definition = self.definition(c, stream);
                definition.trim_end_matches(" NOT NULL").to_string()
            })
            .collect();
        // One column a statement: Babelfish takes no list.
        let target = self.full_table();
        let alters: Vec<String> = new
            .iter()
            .map(|definition| format!("ALTER TABLE {target} ADD {definition}"))
            .collect();
        if !alters.is_empty() {
            self.run(&alters)?;
        }
        Ok(())
    }

    /// The table's columns in its order, with how bulk load sends each.
    fn table_columns(&mut self, table: &str) -> Result<Vec<TableColumn>, SingerError> {
        if self.conn.is_none() {
            self.conn = Some(self.handle.block_on(open(&self.settings))?);
        }
        let conn = self.conn.as_mut().expect("opened");
        let babelfish = if let Some(known) = self.babelfish {
            known
        } else {
            let row = self.handle.block_on(async {
                conn.simple_query("SELECT CAST(SERVERPROPERTY('Babelfish') AS NVARCHAR(10))")
                    .await
                    .map_err(|e| error("reading the server's kind", &e))?
                    .into_row()
                    .await
                    .map_err(|e| error("reading the server's kind", &e))
            })?;
            let known = row
                .and_then(|r| {
                    r.try_get::<&str, usize>(0)
                        .ok()
                        .flatten()
                        .map(str::to_string)
                })
                .is_some_and(|v| v.trim() == "1");
            self.babelfish = Some(known);
            known
        };
        let query = format!(
            "SELECT c.name, t.name, c.precision, c.scale, \
             CAST(c.is_identity AS INT), CAST(c.is_computed AS INT) \
             FROM sys.columns AS c JOIN sys.types AS t ON c.user_type_id = t.user_type_id \
             WHERE c.object_id = OBJECT_ID({}) ORDER BY c.column_id",
            literal(table)
        );
        let rows = self.handle.block_on(async {
            conn.simple_query(query)
                .await
                .map_err(|e| error("reading the table's columns", &e))?
                .into_first_result()
                .await
                .map_err(|e| error("reading the table's columns", &e))
        })?;
        Ok(rows
            .into_iter()
            .map(|row| {
                let name: &str = row.try_get(0).ok().flatten().unwrap_or_default();
                let type_name: &str = row.try_get(1).ok().flatten().unwrap_or_default();
                let precision: u8 = row.try_get(2).ok().flatten().unwrap_or(0);
                let scale: u8 = row.try_get(3).ok().flatten().unwrap_or(0);
                let identity: i32 = row.try_get(4).ok().flatten().unwrap_or(0);
                let computed: i32 = row.try_get(5).ok().flatten().unwrap_or(0);
                TableColumn {
                    name: name.to_string(),
                    kind: bulk::kind_of(type_name, precision, scale)
                        .filter(|kind| !(babelfish && matches!(kind, bulk::Kind::Numeric(..)))),
                    filled_by_server: identity > 0 || computed > 0,
                    identity: identity > 0,
                }
            })
            .collect())
    }
}

/// The names of the table's identity columns.
fn table_columns_identity(columns: &[TableColumn]) -> Vec<String> {
    columns
        .iter()
        .filter(|c| c.identity)
        .map(|c| c.name.clone())
        .collect()
}

/// For an upsert, which records to write: the last of each key in the batch.
fn last_of_each_key(records: &dyn Records, keys: &[String]) -> Result<Vec<bool>, SingerError> {
    let mut last: std::collections::HashMap<String, usize> = std::collections::HashMap::new();
    for index in 0..records.len() {
        let record = records.record(index)?;
        let key = PyValue::List(
            keys.iter()
                .map(|k| record.get(k).cloned().unwrap_or(PyValue::Null))
                .collect(),
        )
        .dumps();
        last.insert(key, index);
    }
    let mut keep = vec![false; records.len()];
    for index in last.into_values() {
        keep[index] = true;
    }
    Ok(keep)
}

/// Runs a statement, its results read and dropped.
async fn execute(conn: &mut Connection, sql: &str) -> Result<(), SingerError> {
    conn.simple_query(sql)
        .await
        .map_err(|e| error("writing", &e))?
        .into_results()
        .await
        .map_err(|e| error("writing", &e))?;
    Ok(())
}

/// Where a batch's rows go, and how.
struct Load<'a> {
    /// The table rows are loaded into (the target, or the upsert's stage).
    table: String,
    /// The stream's columns, by their name in the table (lower case).
    columns: &'a [Column],
    names: Vec<String>,
    /// The loaded table's columns, when bulk load takes every one of them.
    bulk: Option<Vec<TableColumn>>,
    keep: Option<Vec<bool>>,
    /// The stream writes the table's identity column (`keep_identity`).
    identity: bool,
}

impl Load<'_> {
    /// Sends the rows: by bulk load, else INSERT statements of up to 1,000 rows, each run
    /// as it is made.
    async fn rows(&self, conn: &mut Connection, records: &dyn Records) -> Result<u64, SingerError> {
        let wanted = |index: usize| self.keep.as_ref().is_none_or(|k| k[index]);
        let mut written = 0u64;
        if let Some(table_columns) = &self.bulk {
            // Each table column's place among the stream's columns.
            let sources: Vec<(Option<usize>, bulk::Kind, &str)> = table_columns
                .iter()
                .filter(|c| !c.filled_by_server)
                .map(|c| {
                    let at = self
                        .names
                        .iter()
                        .position(|n| n.eq_ignore_ascii_case(&c.name));
                    (at, c.kind.expect("checked"), c.name.as_str())
                })
                .collect();
            // The columns by name: the server fills identity and computed ones.
            let listed: Vec<String> = sources.iter().map(|(_, _, name)| bracketed(name)).collect();
            let listed: Vec<&str> = listed.iter().map(String::as_str).collect();
            let options = if self.identity {
                tiberius::SqlBulkCopyOptions::from(tiberius::SqlBulkCopyOption::KeepIdentity)
            } else {
                tiberius::SqlBulkCopyOptions::empty()
            };
            let mut request = conn
                .bulk_insert_with_options(&self.table, &listed, options, &[])
                .await
                .map_err(|e| error("starting the bulk load", &e))?;
            for index in 0..records.len() {
                if !wanted(index) {
                    continue;
                }
                let record = records.record(index)?;
                let mut row = tiberius::TokenRow::new();
                for (at, kind, name) in &sources {
                    let value = at
                        .map(|i| &self.columns[i].name)
                        .and_then(|n| record.get(n));
                    row.push(
                        bulk::data(*kind, value)
                            .map_err(|e| invalid(format!("Column {name}: {e}.")))?,
                    );
                }
                request
                    .send(row)
                    .await
                    .map_err(|e| error("sending the rows", &e))?;
                written += 1;
            }
            request
                .finalize()
                .await
                .map_err(|e| error("ending the bulk load", &e))?;
            return Ok(written);
        }
        let head = format!(
            "INSERT INTO {} ({}) VALUES ",
            self.table,
            self.names
                .iter()
                .map(|n| bracketed(n))
                .collect::<Vec<_>>()
                .join(", ")
        );
        if self.identity {
            execute(conn, &format!("SET IDENTITY_INSERT {} ON", self.table)).await?;
        }
        let mut statement = head.clone();
        let mut count = 0;
        for index in 0..records.len() {
            if !wanted(index) {
                continue;
            }
            let record = records.record(index)?;
            let values = self
                .columns
                .iter()
                .map(|c| value_sql(c, record.get(&c.name)))
                .collect::<Result<Vec<_>, _>>()?;
            let row = format!("({})", values.join(", "));
            if count == ROWS_PER_STATEMENT
                || (count > 0 && statement.len() + row.len() > STATEMENT_BYTES)
            {
                execute(conn, &std::mem::replace(&mut statement, head.clone())).await?;
                count = 0;
            }
            if count > 0 {
                statement.push_str(", ");
            }
            statement.push_str(&row);
            count += 1;
            written += 1;
        }
        if count > 0 {
            execute(conn, &statement).await?;
        }
        if self.identity {
            execute(conn, &format!("SET IDENTITY_INSERT {} OFF", self.table)).await?;
        }
        Ok(written)
    }
}

impl Writer for SingerMssql {
    /// Numbers come with every digit, for the table's DECIMAL columns: read as floats,
    /// 1234567890123456.78 was stored as .80 and 9999999999999999.99 overflowed
    /// DECIMAL(18, 2) (L-226). Both the INSERT statements and bulk load write the text.
    fn exact_numbers(&self) -> bool {
        true
    }

    fn reconnect(&mut self) -> Result<(), SingerError> {
        self.conn = Some(self.handle.block_on(open(&self.settings))?);
        Ok(())
    }

    fn write(
        &mut self,
        stream: &StreamSchema,
        records: &dyn Records,
        prepare: bool,
        _batch: u64,
    ) -> Result<u64, SingerError> {
        let columns = columns(&stream.schema, &MsSql)?;
        if prepare {
            self.prepare(stream, &columns)?;
        }
        if records.is_empty() {
            return Ok(0);
        }
        let method = stream
            .unique_conflict_method
            .as_deref()
            .filter(|m| !m.is_empty());
        let upsert = !stream.unique_constraints.is_empty() && method.is_some();
        let keep = if upsert {
            Some(last_of_each_key(records, &stream.unique_constraints)?)
        } else {
            None
        };
        let target = self.full_table();
        let names: Vec<String> = columns.iter().map(|c| self.name(&c.name)).collect();
        let listed = names
            .iter()
            .map(|n| bracketed(n))
            .collect::<Vec<_>>()
            .join(", ");
        let mut table_columns = self.table_columns(&target)?;
        // A value for a column the server fills: refused before anything is written,
        // naming it (SQL Server's own error named no column), unless it is the identity
        // column and keep_identity asks to write it.
        let mut identity = false;
        for column in table_columns.iter_mut().filter(|c| c.filled_by_server) {
            if !names.iter().any(|n| n.eq_ignore_ascii_case(&column.name)) {
                continue;
            }
            if !column.identity {
                return Err(invalid(format!(
                    "Stream {}: column {} of {target} is computed by the server, and the \
                     stream has values for it. Leave the column out of the stream.",
                    stream.name, column.name
                )));
            }
            if !self.keep_identity {
                return Err(invalid(format!(
                    "Stream {}: column {} of {target} is its identity column, which SQL Server \
                     fills, and the stream has values for it. Set keep_identity: true to \
                     write the stream's values, or leave the column out of the stream.",
                    stream.name, column.name
                )));
            }
            column.filled_by_server = false;
            identity = true;
        }
        let identity_names = table_columns_identity(&table_columns);
        // Bulk load when it takes every column: a table with an identity or computed column
        // gets INSERT statements (servers differ on whether bulk load sends those columns).
        // Bulk load when it takes every column the rows fill. A stream with a value for an
        // identity or computed column gets INSERT statements, whose error says so.
        let bulk_ready = |cols: &[TableColumn]| {
            cols.iter().all(|c| {
                if c.filled_by_server {
                    !names.iter().any(|n| n.eq_ignore_ascii_case(&c.name))
                } else {
                    c.kind.is_some()
                }
            })
        };
        let stage = "[#mage_stage]";
        let load = if upsert {
            // The stage has the stream's columns, with the target's types.
            let staged: Vec<TableColumn> = names
                .iter()
                .filter_map(|n| {
                    table_columns
                        .iter()
                        .find(|c| c.name.eq_ignore_ascii_case(n))
                        .map(|c| TableColumn {
                            filled_by_server: false,
                            ..c.clone()
                        })
                })
                .collect();
            Load {
                table: stage.into(),
                columns: &columns,
                names: names.clone(),
                bulk: bulk_ready(&staged).then_some(staged),
                keep,
                // SELECT ... INTO copies the identity property onto the stage.
                identity,
            }
        } else {
            Load {
                table: target.clone(),
                columns: &columns,
                names: names.clone(),
                bulk: bulk_ready(&table_columns).then_some(table_columns),
                keep: None,
                identity,
            }
        };
        let keys: Vec<String> = stream
            .unique_constraints
            .iter()
            .map(|k| bracketed(&self.name(k)))
            .collect();
        let matched = keys
            .iter()
            .map(|k| format!("t.{k} = s.{k}"))
            .collect::<Vec<_>>()
            .join(" AND ");
        // An identity column is never updated (SQL Server refuses it).
        let set = names
            .iter()
            .filter(|n| !identity_names.iter().any(|i| i.eq_ignore_ascii_case(n)))
            .map(|n| bracketed(n))
            .filter(|n| !keys.contains(n))
            .map(|n| format!("{n} = s.{n}"))
            .collect::<Vec<_>>()
            .join(", ");
        let from_stage = names
            .iter()
            .map(|n| format!("s.{}", bracketed(n)))
            .collect::<Vec<_>>()
            .join(", ");
        if self.conn.is_none() {
            self.conn = Some(self.handle.block_on(open(&self.settings))?);
        }
        let conn = self.conn.as_mut().expect("opened");
        let result = self.handle.block_on(async {
            // One transaction: a failed batch leaves nothing of it.
            execute(conn, "SET XACT_ABORT ON; BEGIN TRANSACTION").await?;
            if upsert {
                execute(
                    conn,
                    &format!("SELECT {listed} INTO {stage} FROM {target} WHERE 1 = 0"),
                )
                .await?;
            }
            let written = load.rows(conn, records).await?;
            if upsert {
                if method == Some("UPDATE") && !set.is_empty() {
                    execute(
                        conn,
                        &format!(
                            "UPDATE t SET {set} FROM {target} AS t JOIN {stage} AS s ON {matched}"
                        ),
                    )
                    .await?;
                }
                let insert = format!(
                    "INSERT INTO {target} ({listed}) SELECT {from_stage} FROM {stage} AS s \
                     WHERE NOT EXISTS (SELECT 1 FROM {target} AS t WHERE {matched})"
                );
                if identity {
                    execute(
                        conn,
                        &format!(
                            "SET IDENTITY_INSERT {target} ON; {insert}; \
                             SET IDENTITY_INSERT {target} OFF"
                        ),
                    )
                    .await?;
                } else {
                    execute(conn, &insert).await?;
                }
                execute(conn, &format!("DROP TABLE {stage}")).await?;
            }
            execute(conn, "COMMIT").await?;
            Ok::<u64, SingerError>(written)
        });
        if result.is_err() {
            // The session may hold an open transaction: the next batch starts on a new one.
            self.conn = None;
        }
        result
    }
}

#[cfg(test)]
pub(crate) mod tests_support {
    use super::*;

    pub fn dialect() -> &'static dyn Dialect {
        &MsSql
    }

    pub fn value(column: &Column, value: Option<&PyValue>) -> Result<String, SingerError> {
        value_sql(column, value)
    }
}
