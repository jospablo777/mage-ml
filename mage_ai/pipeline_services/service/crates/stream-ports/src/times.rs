//! Numbers in date and timestamp columns of the lake tables. The decoder takes a number for
//! the column's own unit (microseconds), while a Kafka message's time, `event_time` and the
//! windows' bounds are milliseconds: a time of today was written as January 1970, without an
//! error (L-304). A number is refused unless `timestamp_unit` says what it counts.

use std::collections::BTreeMap;

use serde_json::value::RawValue;
use serde_json::{Number, Value};

use crate::ConnectorError;

/// What a number in a time column counts since the epoch (`timestamp_unit`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Unit {
    Seconds,
    Milliseconds,
    Microseconds,
    Nanoseconds,
}

impl Unit {
    fn nanos(self) -> i128 {
        match self {
            Unit::Seconds => 1_000_000_000,
            Unit::Milliseconds => 1_000_000,
            Unit::Microseconds => 1_000,
            Unit::Nanoseconds => 1,
        }
    }
}

/// The sink's `timestamp_unit` setting; None when not set.
pub fn setting(config: &Value, sink: &str) -> Result<Option<Unit>, ConnectorError> {
    match config.get("timestamp_unit") {
        None | Some(Value::Null) => Ok(None),
        Some(value) => match value.as_str() {
            Some("s") => Ok(Some(Unit::Seconds)),
            Some("ms") => Ok(Some(Unit::Milliseconds)),
            Some("us") => Ok(Some(Unit::Microseconds)),
            Some("ns") => Ok(Some(Unit::Nanoseconds)),
            _ => Err(ConnectorError::fatal(format!(
                "{sink} timestamp_unit is s, ms, us or ns (what a number in a timestamp column \
                 counts since 1970), not {value}."
            ))),
        },
    }
}

/// A table's date or timestamp column.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TimeColumn {
    pub name: String,
    /// What one step of the column's own unit is: a day's nanoseconds for a date.
    pub step_nanos: i64,
}

/// A day, the step of a date column.
pub const DAY_NANOS: i64 = 86_400_000_000_000;

/// Whether the message has a field `name` with a number, at any depth: a byte scan, so that
/// messages without one are not parsed.
fn may_have_number(message: &[u8], name: &str) -> bool {
    let Ok(quoted) = serde_json::to_vec(name) else {
        return true;
    };
    memchr::memmem::find_iter(message, &quoted).any(|at| {
        let mut rest = message[at + quoted.len()..]
            .iter()
            .skip_while(|b| b.is_ascii_whitespace());
        rest.next() == Some(&b':')
            && rest
                .find(|b| !b.is_ascii_whitespace())
                .is_some_and(|b| b.is_ascii_digit() || *b == b'-')
    })
}

/// The message with the numbers of its time columns in each column's own unit; None when it
/// has none. Without a `unit` a number is refused.
pub fn in_column_units(
    message: &[u8],
    columns: &[TimeColumn],
    unit: Option<Unit>,
    sink: &str,
) -> Result<Option<Vec<u8>>, ConnectorError> {
    if !columns.iter().any(|c| may_have_number(message, &c.name)) {
        return Ok(None);
    }
    let Ok(mut fields) = serde_json::from_slice::<BTreeMap<String, &RawValue>>(message) else {
        // Not an object: the decoder says so.
        return Ok(None);
    };
    let mut converted: Vec<(&str, Box<RawValue>)> = Vec::new();
    for column in columns {
        let Some(number) = fields
            .get(&column.name)
            .and_then(|raw| serde_json::from_str::<Number>(raw.get()).ok())
        else {
            continue;
        };
        let Some(unit) = unit else {
            return Err(ConnectorError::fatal(format!(
                "{sink}: column {} is a time and a message has the number {number}, which does \
                 not say what it counts. Set timestamp_unit in the sink's settings (ms for a \
                 Kafka message's time), or send ISO 8601 text.",
                column.name
            )));
        };
        let nanos = if let Some(whole) = number.as_i64() {
            i128::from(whole) * unit.nanos()
        } else {
            // 1766700000.25 seconds: a double holds its microseconds.
            let micros = number.as_f64().unwrap_or_default() * (unit.nanos() as f64 / 1_000.0);
            i128::from(mage_num::f64_to_i64(micros.round())) * 1_000
        };
        let steps = nanos.div_euclid(i128::from(column.step_nanos));
        let steps = i64::try_from(steps).map_err(|_| {
            ConnectorError::fatal(format!(
                "{sink}: column {}: {number} is no time in the sink's timestamp_unit.",
                column.name
            ))
        })?;
        let raw = serde_json::value::to_raw_value(&steps)
            .map_err(|e| ConnectorError::fatal(format!("{sink}: {e}")))?;
        converted.push((&column.name, raw));
    }
    if converted.is_empty() {
        return Ok(None);
    }
    for (name, raw) in &converted {
        fields.insert((*name).to_string(), raw);
    }
    serde_json::to_vec(&fields)
        .map(Some)
        .map_err(|e| ConnectorError::fatal(format!("{sink}: {e}")))
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn columns() -> Vec<TimeColumn> {
        vec![
            TimeColumn {
                name: "published".into(),
                step_nanos: 1_000,
            },
            TimeColumn {
                name: "day".into(),
                step_nanos: DAY_NANOS,
            },
        ]
    }

    fn converted(message: &Value, unit: Option<Unit>) -> Result<Option<Value>, String> {
        in_column_units(message.to_string().as_bytes(), &columns(), unit, "Delta")
            .map(|m| m.map(|bytes| serde_json::from_slice(&bytes).unwrap()))
            .map_err(|e| e.message)
    }

    #[test]
    fn a_number_is_refused_without_a_unit_and_names_its_column() {
        let error = converted(&json!({"published": 1_766_700_000_123_i64}), None).unwrap_err();
        assert!(
            error.contains("column published") && error.contains("timestamp_unit"),
            "{error}"
        );
        assert!(converted(&json!({"day": 1_766_700_000_123_i64}), None).is_err());
    }

    #[test]
    fn a_number_goes_to_the_columns_unit() {
        let message =
            json!({"published": 1_766_700_000_123_i64, "day": 1_766_700_000_123_i64, "n": 1});
        assert_eq!(
            converted(&message, Some(Unit::Milliseconds)),
            Ok(Some(
                json!({"published": 1_766_700_000_123_000_i64, "day": 20_447, "n": 1})
            ))
        );
        assert_eq!(
            converted(&json!({"published": 1_766_700_000.25}), Some(Unit::Seconds)),
            Ok(Some(json!({"published": 1_766_700_000_250_000_i64})))
        );
        // Before 1970, a date is the day the time falls on.
        assert_eq!(
            converted(&json!({"day": -1}), Some(Unit::Seconds)),
            Ok(Some(json!({"day": -1})))
        );
        assert!(converted(&json!({"published": i64::MAX}), Some(Unit::Seconds)).is_err());
    }

    #[test]
    fn text_null_and_nested_fields_of_that_name_are_left() {
        for message in [
            json!({"published": "2026-12-26T10:00:00Z", "day": null}),
            json!({"inner": {"published": 5}, "published": "2026-12-26"}),
            json!({"other": 5}),
        ] {
            assert_eq!(converted(&message, None), Ok(None), "{message}");
        }
    }

    #[test]
    fn the_setting_is_one_of_four_units() {
        assert_eq!(setting(&json!({}), "Delta"), Ok(None));
        assert_eq!(
            setting(&json!({"timestamp_unit": "ms"}), "Delta"),
            Ok(Some(Unit::Milliseconds))
        );
        assert!(setting(&json!({"timestamp_unit": "minutes"}), "Delta").is_err());
    }
}
