//! The Trino Singer destination (ADR-0050): what `destinations/trino` wrote, through the
//! engine's Singer driver ([`mage_singer::destination`]).
//!
//! Settings: `host`, `port`, `username`, `password` (then https), `ssl` (check the
//! certificate), `catalog`, `connector` (`iceberg` and `delta-lake` merge upserts), `schema`,
//! `table`, `location` (the table's, for the lake connectors), `query_max_length`
//! (1,000,000), `lower_case`, `allow_reserved_words`, `skip_schema_creation`.
//!
//! As the Python program: `CREATE SCHEMA IF NOT EXISTS`, the table with VARCHAR text, BIGINT,
//! DOUBLE, BOOLEAN and JSON (VARCHAR and `ARRAY<...>` for Iceberg and Delta Lake), each value
//! `CAST('text' AS type)` or `JSON '...'`, INSERT statements kept under 90% of
//! `query_max_length`; upserts by key through a temporary table and MERGE where the
//! connector merges (others append). Different on purpose: new columns are added one
//! ALTER TABLE each (Python's one statement for several failed); a connector that deletes
//! no rows (memory) is truncated by TRUNCATE TABLE (Python's DELETE FROM failed).

use std::collections::HashMap;

use mage_singer::destination::{Records, StreamSchema, Writer};
use mage_singer::names::clean_column_name;
use mage_singer::records::{latest_by_key, literal_eval};
use mage_singer::schema::{Column, Dialect, columns};
use mage_singer::{PyValue, SingerError};

use crate::Client;

/// The connectors that run MERGE.
const MERGEABLE: [&str; 3] = ["blackhole", "delta-lake", "iceberg"];
const DEFAULT_QUERY_MAX_LENGTH: usize = 1_000_000;

fn invalid(message: impl Into<String>) -> SingerError {
    SingerError::Invalid(message.into())
}

fn text(config: &PyValue, key: &str) -> Option<String> {
    match config.get(key) {
        Some(PyValue::Str(s)) => Some(s.clone()),
        Some(v) if !v.is_null() => Some(v.py_str_any()),
        _ => None,
    }
}

/// Trino's types (`destinations/trino/utils.py`).
struct Trino;

impl Dialect for Trino {
    fn string_type(&self) -> &'static str {
        "VARCHAR"
    }

    fn convert(&self, singer_type: &str, _settings: &PyValue) -> Option<String> {
        Some(
            match singer_type {
                "boolean" => "BOOLEAN",
                "integer" => "BIGINT",
                "number" => "DOUBLE PRECISION",
                "object" => "JSON",
                "string" => "VARCHAR",
                _ => return None,
            }
            .to_string(),
        )
    }

    fn array_type(&self, _item_type_converted: &str) -> String {
        "JSON".into()
    }
}

/// Iceberg's and Delta Lake's: no JSON type; arrays of their item type.
struct Lake;

impl Dialect for Lake {
    fn string_type(&self) -> &'static str {
        "VARCHAR"
    }

    fn convert(&self, singer_type: &str, settings: &PyValue) -> Option<String> {
        if singer_type == "object" {
            return Some("VARCHAR".into());
        }
        Trino.convert(singer_type, settings)
    }

    fn array_type(&self, item_type_converted: &str) -> String {
        format!("ARRAY<{item_type_converted}>")
    }

    fn array_default_item_type(&self) -> Option<&str> {
        Some("string")
    }
}

/// A SQL string literal's text: apostrophes doubled.
fn escaped(text: &str) -> String {
    text.replace('\'', "''")
}

/// A number's text without an exponent (`1.5e3` is `1500`, `1E-7` is `0.0000001`), for a
/// DECIMAL cast, which takes none. The text as it is without an exponent, or with one past
/// 1,000 (out of any DECIMAL's range: Trino refuses it).
fn plain_number(text: &str) -> String {
    let Some(at) = text.find(['e', 'E']) else {
        return text.to_string();
    };
    let Ok(exponent) = text[at + 1..].parse::<i64>() else {
        return text.to_string();
    };
    if exponent.abs() > 1000 {
        return text.to_string();
    }
    let mantissa = &text[..at];
    let (sign, mantissa) = match mantissa.strip_prefix('-') {
        Some(rest) => ("-", rest),
        None => ("", mantissa.strip_prefix('+').unwrap_or(mantissa)),
    };
    let (whole, fraction) = mantissa.split_once('.').unwrap_or((mantissa, ""));
    let digits = format!("{whole}{fraction}");
    // Where the point falls in the digits.
    let point = i64::try_from(whole.len()).unwrap_or(0) + exponent;
    let body = match usize::try_from(point) {
        Err(_) | Ok(0) => format!(
            "0.{}{digits}",
            "0".repeat(usize::try_from(-point).unwrap_or(0))
        ),
        Ok(point) if point >= digits.len() => {
            format!("{digits}{}", "0".repeat(point - digits.len()))
        }
        Ok(point) => format!("{}.{}", &digits[..point], &digits[point..]),
    };
    format!("{sign}{body}")
}

/// Whether a column's Trino type is a DECIMAL (the table's own type, L-214).
fn is_decimal(type_converted: &str) -> bool {
    type_converted
        .get(..8)
        .is_some_and(|head| head.eq_ignore_ascii_case("decimal("))
}

/// The SQL expression of a value, as `build_insert_command` built it for Trino.
fn value_sql(column: &Column, value: Option<&PyValue>, lake: bool) -> Result<String, SingerError> {
    let Some(value) = value.filter(|v| !v.is_null()) else {
        return Ok("NULL".into());
    };
    if column.is_array() {
        let items = match value {
            PyValue::Str(text) => literal_eval(text)?,
            other => other.clone(),
        };
        if !lake {
            return Ok(format!("JSON '{}'", escaped(&items.dumps())));
        }
        let item_type = column
            .item_type_converted
            .clone()
            .unwrap_or_else(|| "VARCHAR".into());
        let serialized = match &items {
            PyValue::List(list)
                if item_type == "VARCHAR"
                    && list
                        .first()
                        .is_some_and(|i| matches!(i, PyValue::Dict(_) | PyValue::List(_))) =>
            {
                PyValue::List(list.iter().map(|i| PyValue::Str(i.dumps())).collect()).dumps()
            }
            other => other.dumps(),
        };
        return Ok(format!(
            "CAST(JSON '{}' AS ARRAY<{item_type}>)",
            escaped(&serialized)
        ));
    }
    let is_json =
        matches!(value, PyValue::Dict(_) | PyValue::List(_)) || column.singer_type == "object";
    let text = if is_json {
        escaped(&value.dumps())
    } else if is_decimal(&column.type_converted) {
        // Every digit, as DECIMAL's cast reads it (L-214).
        match value {
            PyValue::Float(f) if f.is_finite() => format!("{f}"),
            PyValue::Decimal(digits) => plain_number(digits),
            other => escaped(&other.py_str_any()),
        }
    } else {
        escaped(&value.py_str_any())
    };
    if column.type_converted.eq_ignore_ascii_case("JSON") {
        Ok(format!("JSON '{text}'"))
    } else {
        Ok(format!("CAST('{text}' AS {})", column.type_converted))
    }
}

pub struct SingerTrino {
    client: Client,
    schema: String,
    table: String,
    connector: String,
    location: Option<String>,
    ignore_location_for_temp_tables: bool,
    query_max_length: usize,
    lower_case: bool,
    allow_reserved_words: bool,
    skip_schema_creation: bool,
    schema_created: bool,
    /// The table's DECIMAL columns (lower-case name, type), from DESCRIBE: a number goes
    /// into one with every digit (L-214).
    decimals: HashMap<String, String>,
}

impl SingerTrino {
    pub fn connect(config: &PyValue) -> Result<SingerTrino, SingerError> {
        let needs = |key: &str| {
            text(config, key)
                .filter(|v| !v.is_empty())
                .ok_or_else(|| invalid(format!("The Trino destination needs {key} in its config.")))
        };
        let catalog = needs("catalog")?;
        let schema = needs("schema")?;
        let lower_case = match config
            .get("lower_case")
            .or_else(|| config.get("use_lowercase"))
        {
            Some(v) if !v.is_null() => v.truthy(),
            _ => true,
        };
        let client = Client::new(
            &needs("host")?,
            text(config, "port")
                .and_then(|p| p.trim().parse().ok())
                .unwrap_or(8080),
            &needs("username")?,
            text(config, "password").filter(|p| !p.is_empty()),
            &catalog,
            &schema,
            config.get("ssl").is_some_and(PyValue::truthy),
        );
        Ok(SingerTrino {
            client,
            schema,
            table: needs("table")?,
            connector: text(config, "connector").unwrap_or_else(|| catalog.clone()),
            location: text(config, "location").filter(|l| !l.is_empty()),
            ignore_location_for_temp_tables: config
                .get("ignore_location_for_temp_tables")
                .is_some_and(PyValue::truthy),
            query_max_length: text(config, "query_max_length")
                .and_then(|l| l.trim().parse().ok())
                .unwrap_or(DEFAULT_QUERY_MAX_LENGTH),
            lower_case,
            allow_reserved_words: config
                .get("allow_reserved_words")
                .is_some_and(PyValue::truthy),
            skip_schema_creation: config.get("skip_schema_creation") == Some(&PyValue::Bool(true)),
            schema_created: false,
            decimals: HashMap::new(),
        })
    }

    fn lake(&self) -> bool {
        matches!(self.connector.as_str(), "iceberg" | "delta-lake")
    }

    fn mergeable(&self) -> bool {
        MERGEABLE.contains(&self.connector.as_str())
    }

    fn dialect(&self) -> &'static dyn Dialect {
        if self.lake() { &Lake } else { &Trino }
    }

    fn name(&self, column: &str) -> String {
        clean_column_name(column, self.lower_case, self.allow_reserved_words)
    }

    fn full_table(&self, table: &str) -> String {
        format!("{}.{table}", self.schema)
    }

    /// `--test_connection`: the server answers.
    pub fn check(&self) -> Result<(), SingerError> {
        self.client.execute("SELECT 1").map(|_| ())
    }

    fn table_exists(&self) -> Result<bool, SingerError> {
        let rows = self.client.execute(&format!(
            "SHOW TABLES FROM {} LIKE '{}'",
            self.schema,
            escaped(&self.table)
        ))?;
        Ok(!rows.is_empty())
    }

    /// `--truncate_table`: DELETE FROM the table, when it is there.
    pub fn truncate(&mut self) -> Result<String, SingerError> {
        let name = format!("{}.{}", self.schema, self.table);
        if !self.table_exists()? {
            return Ok(format!(
                "Table {name} does not exist yet, nothing to truncate."
            ));
        }
        let table = self.full_table(&self.table);
        match self.client.execute(&format!("DELETE FROM {table}")) {
            Ok(_) => {}
            // A connector that deletes no rows (memory): TRUNCATE TABLE (Python failed).
            Err(e) if e.to_string().contains("NOT_SUPPORTED") => {
                self.client.execute(&format!("TRUNCATE TABLE {table}"))?;
            }
            Err(e) => return Err(e),
        }
        Ok(format!(
            "Truncated table {name} before the FULL_TABLE sync."
        ))
    }

    fn location_of(&self, table: &str, temporary: bool) -> Option<String> {
        if temporary && self.ignore_location_for_temp_tables {
            return None;
        }
        self.location.as_ref().map(|location| {
            let mut location = location.clone();
            if !location.ends_with('/') {
                location.push('/');
            }
            location + table
        })
    }

    fn create_table(&self, table: &str, columns: &[Column], temporary: bool) -> String {
        let definitions: Vec<String> = columns
            .iter()
            .map(|c| format!("\"{}\" {}", self.name(&c.name), c.type_converted))
            .collect();
        let properties = self
            .location_of(table, temporary)
            .map(|l| format!("WITH (location = '{l}')"))
            .unwrap_or_default();
        format!(
            "CREATE TABLE IF NOT EXISTS {} ({}){properties}",
            self.full_table(table),
            definitions.join(", ")
        )
    }

    /// The schema, and the table or its new columns.
    fn prepare(&mut self, columns: &[Column]) -> Result<(), SingerError> {
        if !self.schema_created && !self.skip_schema_creation {
            self.client
                .execute(&format!("CREATE SCHEMA IF NOT EXISTS {}", self.schema))?;
        }
        self.schema_created = true;
        if !self.table_exists()? {
            self.client
                .execute(&self.create_table(&self.table, columns, false))?;
            return Ok(());
        }
        let described = self
            .client
            .execute(&format!("DESCRIBE {}", self.full_table(&self.table)))?;
        let present: Vec<String> = described
            .iter()
            .filter_map(|row| row.first().and_then(|v| v.as_str()).map(str::to_lowercase))
            .collect();
        self.decimals = described
            .iter()
            .filter_map(|row| {
                let name = row.first()?.as_str()?.to_lowercase();
                let kind = row.get(1)?.as_str()?;
                is_decimal(kind).then(|| (name, kind.to_string()))
            })
            .collect();
        for column in columns {
            let name = self.name(&column.name);
            if !present.contains(&name.to_lowercase()) {
                // One column a statement: Trino's ADD COLUMN takes one.
                self.client.execute(&format!(
                    "ALTER TABLE {} ADD COLUMN {name} {}",
                    self.full_table(&self.table),
                    column.type_converted
                ))?;
            }
        }
        Ok(())
    }
}

impl Writer for SingerTrino {
    /// Numbers come with every digit, for the table's DECIMAL columns (L-214).
    fn exact_numbers(&self) -> bool {
        true
    }

    fn write(
        &mut self,
        stream: &StreamSchema,
        records: &dyn Records,
        prepare: bool,
        _batch: u64,
    ) -> Result<u64, SingerError> {
        let mut columns = columns(&stream.schema, self.dialect())?;
        if prepare {
            self.prepare(&columns)?;
        }
        // A number column the table has as DECIMAL: values and the upsert's temporary table
        // take its type (L-214).
        for column in &mut columns {
            if column.singer_type == "number"
                && let Some(kind) = self.decimals.get(&self.name(&column.name).to_lowercase())
            {
                column.type_converted.clone_from(kind);
            }
        }
        if records.is_empty() {
            return Ok(0);
        }
        let method = stream
            .unique_conflict_method
            .as_deref()
            .filter(|m| !m.is_empty());
        let merging = self.mergeable() && !stream.unique_constraints.is_empty() && method.is_some();
        let mut rows: Vec<PyValue> = records.iter().collect::<Result<_, _>>()?;
        if merging {
            rows = latest_by_key(rows, &stream.unique_constraints, None);
        }
        let lake = self.lake();
        let values: Vec<String> = rows
            .iter()
            .map(|record| {
                let parts = columns
                    .iter()
                    .map(|c| value_sql(c, record.get(&c.name), lake))
                    .collect::<Result<Vec<_>, _>>()?;
                Ok(format!("({})", parts.join(", ")))
            })
            .collect::<Result<_, SingerError>>()?;
        let names: Vec<String> = columns.iter().map(|c| self.name(&c.name)).collect();
        let insert_columns = names.join(", ");
        let target = self.full_table(&self.table);
        let temp_name = format!("temp_{}", self.table);
        let temp = self.full_table(&temp_name);
        // The statements of each slice of values: `{values}` stands for the slice.
        let statements: Vec<String> = if merging {
            let keys: Vec<String> = stream
                .unique_constraints
                .iter()
                .map(|k| self.name(k))
                .collect();
            let mut merge = vec![
                format!("MERGE INTO {target} AS a"),
                format!("USING (SELECT * FROM {temp}) AS b"),
                format!(
                    "ON {}",
                    keys.iter()
                        .map(|k| format!("a.{k} = b.{k}"))
                        .collect::<Vec<_>>()
                        .join(" AND ")
                ),
            ];
            if method == Some("UPDATE") {
                merge.push(format!(
                    "WHEN MATCHED THEN UPDATE SET {}",
                    names
                        .iter()
                        .map(|n| format!("{n} = b.{n}"))
                        .collect::<Vec<_>>()
                        .join(", ")
                ));
            }
            merge.push(format!(
                "WHEN NOT MATCHED THEN INSERT ({insert_columns}) VALUES ({})",
                names
                    .iter()
                    .map(|n| format!("b.{n}"))
                    .collect::<Vec<_>>()
                    .join(", ")
            ));
            vec![
                format!("DROP TABLE IF EXISTS {temp}"),
                self.create_table(&temp_name, &columns, true),
                format!("INSERT INTO {temp} ({insert_columns})\nVALUES {{values}}"),
                merge.join("\n"),
                format!("DROP TABLE IF EXISTS {temp}"),
            ]
        } else {
            vec![format!(
                "INSERT INTO {target} ({insert_columns})\nVALUES {{values}}"
            )]
        };
        // Slices under 90% of query_max_length, as the Python program cut them.
        let fixed: usize = statements.iter().map(String::len).sum();
        let limit = self.query_max_length as f64 * 0.9;
        let mut slice: Vec<&str> = Vec::new();
        let mut size = 0usize;
        let mut written = 0u64;
        let run = |slice: &[&str]| -> Result<u64, SingerError> {
            let joined = slice.join(", ");
            for statement in &statements {
                self.client
                    .execute(&statement.replace("{values}", &joined))?;
            }
            Ok(slice.len() as u64)
        };
        for value in &values {
            slice.push(value);
            size += value.len() + 2;
            if (size + fixed) as f64 >= limit {
                written += run(&slice)?;
                slice.clear();
                size = 0;
            }
        }
        if !slice.is_empty() {
            written += run(&slice)?;
        }
        Ok(written)
    }
}

#[cfg(test)]
pub(crate) mod tests_support {
    use super::*;

    pub fn trino_dialect() -> &'static dyn Dialect {
        &Trino
    }

    pub fn lake_dialect() -> &'static dyn Dialect {
        &Lake
    }

    pub fn value(column: &Column, value: Option<&PyValue>, lake: bool) -> String {
        value_sql(column, value, lake).unwrap()
    }

    pub fn plain(text: &str) -> String {
        plain_number(text)
    }
}
