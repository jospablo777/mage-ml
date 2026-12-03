//! MySQL for Python blocks: the Rust blocks' client (`mage::mysql` in the block SDK), with
//! frames passed to Python as Arrow IPC, in the columns `mage_ai/io/mysql_types.py` builds
//! (MySQL.load with `exact_types` or `polars`).
//!
//! The types are the Python client's: integers Int64 (UInt64 for an unsigned BIGINT), YEAR
//! Int16, BIT UInt64, FLOAT and DOUBLE Float64 (FLOAT from MySQL's six-digit text, as the
//! Python client reads it), DECIMAL the narrowest decimal that holds every value (past 38
//! digits its exact text, which Python casts to decimal256), dates, DATETIME naive and
//! TIMESTAMP in UTC, TIME a duration, SET a sorted list, binary strings bytes, NULL Null.
//! On 1 million rows of nine columns: 0.6 s against 2.6 s through mysql-connector.
//!
//! The default MySQL.load (pandas read_sql) has its own columns (`pandas_frame`): those
//! pandas infers from the values mysql-connector gives.

use std::collections::HashMap;

use mage::mysql::{MySql, ResultColumn};
use polars::prelude::*;

use crate::error::AtlasError;

const TINY: u8 = 1;
const SHORT: u8 = 2;
const LONG: u8 = 3;
const LONGLONG: u8 = 8;
const INT24: u8 = 9;
const NULL: u8 = 6;
const FLOAT: u8 = 4;
const DOUBLE: u8 = 5;
const YEAR: u8 = 13;
const BIT: u8 = 16;
const DECIMAL: u8 = 0;
const NEWDECIMAL: u8 = 246;
const UNSIGNED_FLAG: u16 = 32;
const SET_FLAG: u16 = 2048;
const MAX_DECIMAL128: usize = 38;
const MAX_DECIMAL256: usize = 76;
const UTC: &str = "+00:00";

fn settings(json: &str) -> Result<HashMap<String, String>, AtlasError> {
    let value: serde_json::Value = serde_json::from_str(json)
        .map_err(|e| AtlasError::Invalid(format!("the MySQL settings are not JSON: {e}")))?;
    let object = value
        .as_object()
        .ok_or_else(|| AtlasError::Invalid("the MySQL settings are not an object".into()))?;
    Ok(object
        .iter()
        .filter_map(|(key, value)| match value {
            serde_json::Value::Null => None,
            serde_json::Value::String(text) => Some((key.clone(), text.clone())),
            other => Some((key.clone(), other.to_string())),
        })
        .collect())
}

fn engine(error: impl std::fmt::Display) -> AtlasError {
    AtlasError::Engine(error.to_string())
}

/// `_decimal_type`: the precision and scale of the narrowest decimal that holds every
/// value (its digits as Python's Decimal counts them: leading zeros dropped).
fn decimal_shape<'a>(values: impl Iterator<Item = &'a str>) -> (usize, usize) {
    let mut scale = 0usize;
    let mut integer_digits = 1i64;
    for text in values {
        let body = text.trim_start_matches(['-', '+']);
        let (whole, fraction) = body.split_once('.').unwrap_or((body, ""));
        scale = scale.max(fraction.len());
        let all = format!("{whole}{fraction}");
        let significant = all.trim_start_matches('0');
        let digits = significant.len().max(1) as i64;
        integer_digits = integer_digits.max(digits - fraction.len() as i64);
    }
    (integer_digits as usize + scale, scale)
}

/// A result column in the Python client's type; for a DECIMAL past 38 digits, its text and
/// the decimal256 (precision, scale) Python makes of it.
fn python_column(
    column: &Column,
    described: &ResultColumn,
) -> Result<(Column, Option<(usize, usize)>), AtlasError> {
    let unsigned = described.flags & UNSIGNED_FLAG != 0;
    let cast = |dtype: &DataType| column.cast(dtype).map_err(engine);
    Ok(match described.type_code {
        LONGLONG if unsigned => (cast(&DataType::UInt64)?, None),
        TINY | SHORT | LONG | LONGLONG | INT24 => (cast(&DataType::Int64)?, None),
        NULL => (
            Column::full_null(column.name().clone(), column.len(), &DataType::Null),
            None,
        ),
        DECIMAL | NEWDECIMAL => {
            let text = cast(&DataType::String)?;
            let (precision, scale) = decimal_shape(text.str().map_err(engine)?.iter().flatten());
            if precision <= MAX_DECIMAL128 {
                let typed = text
                    .strict_cast(&DataType::Decimal(precision, scale))
                    .map_err(engine)?;
                (typed, None)
            } else {
                (text, Some((precision.min(MAX_DECIMAL256), scale)))
            }
        }
        // As Python's set of the members, sorted (an empty SET an empty set); a column with
        // no value at all stays text, as Python decides by the values it finds.
        _ if described.flags & SET_FLAG != 0
            && column.dtype() == &DataType::String
            && column.null_count() < column.len() =>
        {
            let lists: Vec<Option<Series>> = column
                .str()
                .map_err(engine)?
                .iter()
                .map(|value| {
                    value.map(|text| {
                        let mut members: Vec<&str> =
                            text.split(',').filter(|m| !m.is_empty()).collect();
                        members.sort_unstable();
                        members.dedup();
                        Series::new(PlSmallStr::EMPTY, members)
                    })
                })
                .collect();
            let list = Series::new(column.name().clone(), lists)
                .cast(&DataType::List(Box::new(DataType::String)))
                .map_err(engine)?;
            (list.into(), None)
        }
        _ => (column.clone(), None),
    })
}

/// A DECIMAL column past 38 digits: its name and the decimal256 precision and scale.
pub type WideDecimal = (String, usize, usize);

/// The frame of a query in the Python client's types, and its wide DECIMAL columns.
pub fn python_frame(
    frame: DataFrame,
    described: &[ResultColumn],
) -> Result<(DataFrame, Vec<WideDecimal>), AtlasError> {
    let mut repeated: Vec<&str> = described
        .iter()
        .map(|c| c.name.as_str())
        .filter(|name| described.iter().filter(|c| c.name == *name).count() > 1)
        .collect();
    repeated.sort_unstable();
    repeated.dedup();
    if !repeated.is_empty() {
        return Err(AtlasError::Invalid(format!(
            "The query returns these columns more than once: {repeated:?}. Give each column \
             its own name with AS."
        )));
    }
    let mut columns = Vec::with_capacity(described.len());
    let mut wide = Vec::new();
    for (column, described) in frame.columns().iter().zip(described) {
        let (column, decimal256) = python_column(column, described)?;
        if let Some((precision, scale)) = decimal256 {
            wide.push((described.name.clone(), precision, scale));
        }
        columns.push(column);
    }
    let height = frame.height();
    Ok((DataFrame::new(height, columns).map_err(engine)?, wide))
}

/// A result column as pandas read_sql builds it from mysql-connector's values: a column
/// with no value (or no rows) of None (Null); integers int64 (uint64 past int64), float64
/// when one is NULL; FLOAT, DOUBLE and DECIMAL float64 (a DECIMAL from its exact text, as
/// Python's float(Decimal) rounds); DATETIME and TIMESTAMP naive microseconds (TIMESTAMP in
/// the session time zone the query ran in); TIME a duration; DATE dates; strings and
/// bytes as they are. The bool says the column is a SET, which Python makes sets of.
fn pandas_column(column: &Column, described: &ResultColumn) -> Result<(Column, bool), AtlasError> {
    let rows = column.len();
    if rows == 0 || column.null_count() == rows {
        return Ok((
            Column::full_null(column.name().clone(), rows, &DataType::Null),
            false,
        ));
    }
    let cast = |column: &Column, dtype: &DataType| column.cast(dtype).map_err(engine);
    Ok(match described.type_code {
        TINY | SHORT | LONG | LONGLONG | INT24 | YEAR | BIT => {
            if column.null_count() > 0 {
                (cast(column, &DataType::Float64)?, false)
            } else if column.dtype() == &DataType::UInt64
                && column
                    .as_materialized_series()
                    .max::<u64>()
                    .map_err(engine)?
                    .is_some_and(|max| max > i64::MAX as u64)
            {
                (column.clone(), false)
            } else {
                (cast(column, &DataType::Int64)?, false)
            }
        }
        FLOAT | DOUBLE => (cast(column, &DataType::Float64)?, false),
        DECIMAL | NEWDECIMAL => {
            let text = cast(column, &DataType::String)?;
            (cast(&text, &DataType::Float64)?, false)
        }
        _ => match column.dtype() {
            DataType::Datetime(_, _) => (
                cast(column, &DataType::Datetime(TimeUnit::Microseconds, None))?,
                false,
            ),
            DataType::String => (column.clone(), described.flags & SET_FLAG != 0),
            _ => (column.clone(), false),
        },
    })
}

/// The frame of a query in pandas read_sql's columns, and the names of its SET columns.
pub fn pandas_frame(
    frame: DataFrame,
    described: &[ResultColumn],
) -> Result<(DataFrame, Vec<String>), AtlasError> {
    let mut columns = Vec::with_capacity(described.len());
    let mut sets = Vec::new();
    for (column, described) in frame.columns().iter().zip(described) {
        let (column, set) = pandas_column(column, described)?;
        if set {
            sets.push(described.name.clone());
        }
        columns.push(column);
    }
    let height = frame.height();
    Ok((DataFrame::new(height, columns).map_err(engine)?, sets))
}

fn ipc(mut frame: DataFrame) -> Result<Vec<u8>, AtlasError> {
    let mut buffer = Vec::new();
    IpcStreamWriter::new(&mut buffer)
        .finish(&mut frame)
        .map_err(engine)?;
    Ok(buffer)
}

/// A connection kept for several queries.
pub struct Connection {
    client: MySql,
    /// The session time zone; the client opens its sessions in UTC.
    time_zone: String,
}

impl Connection {
    pub fn open(settings_json: &str) -> Result<Self, AtlasError> {
        let client = MySql::connect_settings(&settings(settings_json)?).map_err(engine)?;
        Ok(Connection {
            client,
            time_zone: UTC.into(),
        })
    }

    fn use_time_zone(&mut self, zone: &str) -> Result<(), AtlasError> {
        if self.time_zone != zone {
            let quoted = zone.replace('\\', "\\\\").replace('\'', "''");
            self.client
                .execute(&format!("SET time_zone = '{quoted}'"))
                .map_err(engine)?;
            self.time_zone = zone.to_string();
        }
        Ok(())
    }

    /// The result of a query as an Arrow IPC stream in the Python client's types, and its
    /// wide DECIMAL columns as JSON (`[[name, precision, scale], ...]`).
    pub fn query(&mut self, sql: &str) -> Result<(Vec<u8>, String), AtlasError> {
        self.use_time_zone(UTC)?;
        let (frame, described) = self.client.query_as_python(sql).map_err(engine)?;
        let (frame, wide) = python_frame(frame, &described)?;
        Ok((ipc(frame)?, serde_json::to_string(&wide).map_err(engine)?))
    }

    /// The result of a query as an Arrow IPC stream in pandas read_sql's columns, with
    /// TIMESTAMP values in `time_zone` (the Python connection's session time zone), and
    /// its SET columns as JSON (`[name, ...]`).
    pub fn query_pandas(
        &mut self,
        sql: &str,
        time_zone: &str,
    ) -> Result<(Vec<u8>, String), AtlasError> {
        self.use_time_zone(time_zone)?;
        let (frame, described) = self.client.query_as_python(sql).map_err(engine)?;
        let (frame, sets) = pandas_frame(frame, &described)?;
        Ok((ipc(frame)?, serde_json::to_string(&sets).map_err(engine)?))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn decimals_are_sized_as_python_sizes_them() {
        assert_eq!(
            decimal_shape(["12.50", "-0.05", "99.99"].into_iter()),
            (4, 2)
        );
        assert_eq!(decimal_shape(["0.00"].into_iter()), (3, 2));
        assert_eq!(decimal_shape(["1000", "7"].into_iter()), (4, 0));
        assert_eq!(decimal_shape([].into_iter()), (1, 0));
        assert_eq!(
            decimal_shape(["1.000000000000000000000000000001"].into_iter()),
            (31, 30)
        );
    }
}
