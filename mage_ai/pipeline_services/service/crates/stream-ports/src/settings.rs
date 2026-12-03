//! Reading a connector's settings (its YAML block as JSON), the same way in every connector.

use serde_json::Value;

/// A setting as text exactly as written (a password keeps its spaces), or a number or a
/// boolean as its text; None when missing or empty.
pub fn text(config: &Value, key: &str) -> Option<String> {
    match config.get(key)? {
        Value::String(s) if !s.is_empty() => Some(s.clone()),
        Value::Number(n) => Some(n.to_string()),
        Value::Bool(b) => Some(b.to_string()),
        _ => None,
    }
}

/// A setting as text without the spaces around it (host, database and table names), or a
/// number as its text; None when missing or blank.
pub fn trimmed(config: &Value, key: &str) -> Option<String> {
    match config.get(key)? {
        Value::String(s) if !s.trim().is_empty() => Some(s.trim().to_string()),
        Value::Number(n) => Some(n.to_string()),
        _ => None,
    }
}

/// A number setting, written as a number or as its text: a value a template made (`{{
/// variables('start_time') }}`) is text (I-765).
pub fn number<T: std::str::FromStr>(config: &Value, key: &str) -> Option<T> {
    trimmed(config, key)?.parse().ok()
}

/// A setting that names one thing or several (`key: id` or `key: [id, day]`); None when it
/// is missing, empty, or a list holds something other than names.
pub fn names(value: &Value) -> Option<Vec<String>> {
    match value {
        Value::String(one) if !one.is_empty() => Some(vec![one.clone()]),
        Value::Array(items) if !items.is_empty() => items
            .iter()
            .map(|v| v.as_str().filter(|s| !s.is_empty()).map(str::to_string))
            .collect(),
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    #[test]
    fn numbers_are_read_from_numbers_and_their_text() {
        let config = serde_json::json!({"a": 7, "b": " 1796321710 ", "c": "x", "d": -1});
        assert_eq!(super::number::<u64>(&config, "a"), Some(7));
        assert_eq!(super::number::<u32>(&config, "b"), Some(1_796_321_710));
        assert_eq!(super::number::<u64>(&config, "c"), None);
        assert_eq!(super::number::<u64>(&config, "d"), None);
        assert_eq!(super::number::<u64>(&config, "missing"), None);
    }

    use super::*;
    use serde_json::json;

    #[test]
    fn text_keeps_what_was_written_and_trimmed_drops_the_spaces_around_it() {
        let config = json!({"password": " p w ", "port": 5432, "tls": true, "blank": "  ",
                            "empty": "", "list": [1]});
        assert_eq!(text(&config, "password").as_deref(), Some(" p w "));
        assert_eq!(trimmed(&config, "password").as_deref(), Some("p w"));
        assert_eq!(text(&config, "port").as_deref(), Some("5432"));
        assert_eq!(trimmed(&config, "port").as_deref(), Some("5432"));
        assert_eq!(text(&config, "tls").as_deref(), Some("true"));
        assert_eq!(trimmed(&config, "tls"), None);
        assert_eq!(text(&config, "blank").as_deref(), Some("  "));
        assert_eq!(trimmed(&config, "blank"), None);
        assert_eq!(names(&json!("id")), Some(vec!["id".to_string()]));
        assert_eq!(
            names(&json!(["id", "day"])),
            Some(vec!["id".into(), "day".into()])
        );
        assert_eq!(names(&json!(["id", 1])), None);
        assert_eq!(names(&json!([])), None);
        for missing in ["empty", "list", "absent"] {
            assert_eq!(text(&config, missing), None);
            assert_eq!(trimmed(&config, missing), None);
        }
    }
}
