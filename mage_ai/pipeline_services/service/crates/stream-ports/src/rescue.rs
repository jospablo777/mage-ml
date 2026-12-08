//! Rescued data for table sinks (`rescued_data_column`): the fields of a message that its
//! table does not have, and the values its writer refuses, kept in one text column as a
//! JSON object of those fields, instead of being left out or failing the batch.
//! `SCHEMA_EVOLUTION` design: the writer decides what fits; these helpers move fields.

use serde_json::{Map, Value};

use crate::ConnectorError;

/// The sink's `rescued_data_column` setting: a column name, or None when not set.
pub fn setting(config: &Value, sink: &str) -> Result<Option<String>, ConnectorError> {
    match config.get("rescued_data_column") {
        None | Some(Value::Null) => Ok(None),
        Some(Value::String(name)) if !name.trim().is_empty() => Ok(Some(name.trim().to_string())),
        Some(other) => Err(ConnectorError::fatal(format!(
            "{sink} rescued_data_column is a column name, such as _rescued_data, not {other}."
        ))),
    }
}

fn object(value: &[u8], sink: &str) -> Result<Map<String, Value>, ConnectorError> {
    serde_json::from_slice(value).map_err(|_| {
        ConnectorError::fatal(format!(
            "{sink}: a message is not a JSON object; tables take objects."
        ))
    })
}

/// The message with the fields `pick` chooses moved into `column`, as a JSON object's text
/// merged with what the column holds already; None when `pick` chooses none.
pub fn rescue(
    value: &[u8],
    column: &str,
    sink: &str,
    pick: impl Fn(&str, &Value) -> bool,
) -> Result<Option<Vec<u8>>, ConnectorError> {
    let mut fields = object(value, sink)?;
    let picked: Vec<String> = fields
        .iter()
        .filter(|(name, value)| name.as_str() != column && pick(name, value))
        .map(|(name, _)| name.clone())
        .collect();
    if picked.is_empty() {
        return Ok(None);
    }
    let mut rescued = match fields.remove(column) {
        Some(Value::String(text)) => serde_json::from_str::<Map<String, Value>>(&text)
            .unwrap_or_else(|_| Map::from_iter([(column.to_string(), Value::String(text))])),
        Some(Value::Object(object)) => object,
        Some(Value::Null) | None => Map::new(),
        Some(other) => Map::from_iter([(column.to_string(), other)]),
    };
    for name in picked {
        if let Some(value) = fields.remove(&name) {
            rescued.insert(name, value);
        }
    }
    let text = serde_json::to_string(&rescued).map_err(|e| ConnectorError::fatal(e.to_string()))?;
    fields.insert(column.to_string(), Value::String(text));
    serde_json::to_vec(&fields)
        .map(Some)
        .map_err(|e| ConnectorError::fatal(e.to_string()))
}

/// The message's fields, for a sink to test each against its writer.
pub fn fields(value: &[u8], sink: &str) -> Result<Map<String, Value>, ConnectorError> {
    object(value, sink)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn picked_fields_move_into_the_column() {
        let message = br#"{"id": 1, "amount": "12,5", "extra": [1]}"#;
        let moved = rescue(message, "_rescued", "Delta", |name, _| name != "id")
            .unwrap()
            .unwrap();
        let fields: Map<String, Value> = serde_json::from_slice(&moved).unwrap();
        assert_eq!(fields["id"], 1);
        assert!(fields.get("amount").is_none());
        let rescued: Value = serde_json::from_str(fields["_rescued"].as_str().unwrap()).unwrap();
        assert_eq!(rescued, serde_json::json!({"amount": "12,5", "extra": [1]}));
        assert!(
            rescue(message, "_rescued", "Delta", |_, _| false)
                .unwrap()
                .is_none()
        );
    }

    #[test]
    fn a_second_rescue_merges_with_the_first() {
        let first = rescue(br#"{"a": 1, "b": 2}"#, "_r", "Delta", |n, _| n == "a")
            .unwrap()
            .unwrap();
        let second = rescue(&first, "_r", "Delta", |n, _| n == "b")
            .unwrap()
            .unwrap();
        let fields: Map<String, Value> = serde_json::from_slice(&second).unwrap();
        let rescued: Value = serde_json::from_str(fields["_r"].as_str().unwrap()).unwrap();
        assert_eq!(rescued, serde_json::json!({"a": 1, "b": 2}));
    }

    #[test]
    fn the_setting_is_a_column_name() {
        assert_eq!(setting(&serde_json::json!({}), "Delta").unwrap(), None);
        assert_eq!(
            setting(&serde_json::json!({"rescued_data_column": "_r"}), "Delta").unwrap(),
            Some("_r".into())
        );
        assert!(setting(&serde_json::json!({"rescued_data_column": 1}), "Delta").is_err());
    }
}
