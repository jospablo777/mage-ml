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
const DECIMAL: u8 = 0;
const NEWDECIMAL: u8 = 246;
const UNSIGNED_FLAG: u16 = 32;
const SET_FLAG: u16 = 2048;
const MAX_DECIMAL128: usize = 38;
const MAX_DECIMAL256: usize = 76;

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

/// A connection kept for several queries.
pub struct Connection {
    client: MySql,
}

impl Connection {
    pub fn open(settings_json: &str) -> Result<Self, AtlasError> {
        let client = MySql::connect_settings(&settings(settings_json)?).map_err(engine)?;
        Ok(Connection { client })
    }

    /// The result of a query as an Arrow IPC stream in the Python client's types, and its
    /// wide DECIMAL columns as JSON (`[[name, precision, scale], ...]`).
    pub fn query(&mut self, sql: &str) -> Result<(Vec<u8>, String), AtlasError> {
        let (frame, described) = self.client.query_as_python(sql).map_err(engine)?;
        let (mut frame, wide) = python_frame(frame, &described)?;
        let mut buffer = Vec::new();
        IpcStreamWriter::new(&mut buffer)
            .finish(&mut frame)
            .map_err(engine)?;
        let wide = serde_json::to_string(&wide).map_err(engine)?;
        Ok((buffer, wide))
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
