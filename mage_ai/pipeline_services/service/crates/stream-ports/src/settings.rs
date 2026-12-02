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

#[cfg(test)]
mod tests {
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
        for missing in ["empty", "list", "absent"] {
            assert_eq!(text(&config, missing), None);
            assert_eq!(trimmed(&config, missing), None);
        }
    }
}
