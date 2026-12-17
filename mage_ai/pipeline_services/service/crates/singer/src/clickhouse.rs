//! ClickHouse as the Python destination names and types it (`destinations/clickhouse`, on
//! mage's copy of singer-sdk's SQLSink): names conformed (`conform_name`), each JSON schema
//! type one ClickHouse type (`to_sql_type`), Nullable unless the schema allows one non-null
//! type alone.
//!
//! Different on purpose: a name `conform_name` strips to nothing (`数据`, `!!!`) is refused
//! by name; Python failed on it with an `IndexError`.

use crate::{PyValue, SingerError};

/// Python's `str.isspace()`: Unicode white space and the separators U+001C to U+001F.
pub fn is_python_space(c: char) -> bool {
    c.is_whitespace() || ('\u{1c}'..='\u{1f}').contains(&c)
}

/// singer-sdk's `conform_name`: characters other than ASCII letters, digits, `_`, `-`, `.`
/// and white space removed; lower case; white space around removed; `.`, `-` and spaces
/// as `_`; a leading digit as the letter of its value (0 is a, 1 is b, ...).
pub fn conform_name(name: &str) -> Result<String, SingerError> {
    let kept: String = name
        .chars()
        .filter(|c| {
            c.is_ascii_alphanumeric() || matches!(c, '_' | '-' | '.') || is_python_space(*c)
        })
        .collect::<String>()
        .to_lowercase();
    let mut conformed: String = kept
        .trim_matches(is_python_space)
        .chars()
        .map(|c| if matches!(c, '.' | '-' | ' ') { '_' } else { c })
        .collect();
    match conformed.chars().next() {
        None => Err(SingerError::Invalid(format!(
            "The name {name:?} has no letter, digit, '_', '-' or '.', which ClickHouse names \
             keep: rename it in the source or the stream's schema."
        ))),
        Some(first) if first.is_ascii_digit() => {
            let letter = (b'a' + (first as u8 - b'0')) as char;
            conformed.replace_range(..1, &letter.to_string());
            Ok(conformed)
        }
        Some(_) => Ok(conformed),
    }
}

fn type_names(value: Option<&PyValue>) -> Vec<String> {
    match value {
        Some(PyValue::Str(t)) => vec![t.clone()],
        Some(PyValue::List(items)) => items
            .iter()
            .filter_map(|t| t.as_str().map(str::to_string))
            .collect(),
        _ => Vec::new(),
    }
}

/// `to_sql_type`: the ClickHouse type of a column's JSON schema (with an `anyOf`'s types and
/// format, I-673).
pub fn column_type(schema: &PyValue) -> String {
    let mut types = type_names(schema.get("type"));
    let mut format = schema
        .get("format")
        .and_then(PyValue::as_str)
        .map(str::to_string);
    for option in schema
        .get("anyOf")
        .and_then(PyValue::as_list)
        .unwrap_or_default()
    {
        if !matches!(option, PyValue::Dict(_)) {
            continue;
        }
        types.extend(type_names(option.get("type")));
        if format.is_none() {
            format = option
                .get("format")
                .and_then(PyValue::as_str)
                .map(str::to_string);
        }
    }
    if types.is_empty() {
        types.push("string".into());
    }
    let has = |t: &str| types.iter().any(|x| x == t);
    let base = if has("integer") {
        "Int64".to_string()
    } else if has("number") {
        "Float64".to_string()
    } else if has("boolean") {
        "Bool".to_string()
    } else if has("string") && format.as_deref() == Some("date-time") {
        "DateTime64(6, 'UTC')".to_string()
    } else if has("string") && format.as_deref() == Some("date") {
        "Date32".to_string()
    } else {
        "String".to_string()
    };
    if has("null") || types.len() != 1 {
        format!("Nullable({base})")
    } else {
        base
    }
}

/// Appends a value as clickhouse-sqlalchemy's HTTP driver writes it into `INSERT ...
/// VALUES` (`Escaper.escape_item`): NULL, numbers and booleans as Python prints them
/// (`True`), text quoted with `\b \f \r \n \t \0 \\ \'` escaped; lists and dicts as
/// their JSON text, as the ClickHouse sink makes them first (`simplejson.dumps`).
pub fn write_value(value: &PyValue, out: &mut String) {
    match value {
        PyValue::Null => out.push_str("NULL"),
        PyValue::Bool(true) => out.push_str("True"),
        PyValue::Bool(false) => out.push_str("False"),
        PyValue::Int(digits) => out.push_str(digits),
        PyValue::Float(f) => out.push_str(&crate::pyvalue::float_str(*f)),
        // A number a float cannot hold, as the stream wrote it: a Decimal column reads
        // every digit, a Float64 column rounds it as before.
        PyValue::Decimal(text) => out.push_str(text),
        PyValue::Str(text) => escape_string(text, out),
        PyValue::List(_) | PyValue::Dict(_) => escape_string(&value.dumps(), out),
    }
}

fn escape_string(text: &str, out: &mut String) {
    out.push('\'');
    for c in text.chars() {
        match c {
            '\u{8}' => out.push_str("\\b"),
            '\u{c}' => out.push_str("\\f"),
            '\r' => out.push_str("\\r"),
            '\n' => out.push_str("\\n"),
            '\t' => out.push_str("\\t"),
            '\0' => out.push_str("\\0"),
            '\\' => out.push_str("\\\\"),
            '\'' => out.push_str("\\'"),
            c => out.push(c),
        }
    }
    out.push('\'');
}

#[cfg(test)]
mod tests {
    use super::*;

    fn fixture(name: &str) -> String {
        let path = format!("{}/tests/golden/{name}.json", env!("CARGO_MANIFEST_DIR"));
        std::fs::read_to_string(path).unwrap()
    }

    #[test]
    fn names_conform_as_singer_sdk_conforms_them() {
        let cases: serde_json::Value = serde_json::from_str(&fixture("sdk_names")).unwrap();
        for case in cases.as_array().unwrap() {
            let name = case["name"].as_str().unwrap();
            match case["conformed"].as_str() {
                Some(expected) => assert_eq!(conform_name(name).unwrap(), expected, "{name:?}"),
                None => assert!(conform_name(name).is_err(), "{name:?}"),
            }
        }
    }

    #[test]
    fn values_are_written_as_the_python_driver_writes_them() {
        let mut out = String::new();
        for value in [
            PyValue::Null,
            PyValue::Bool(true),
            PyValue::Int("-12".into()),
            PyValue::Float(1e16),
            PyValue::Float(f64::NAN),
            PyValue::Str("it's \\ \t\n\u{0}ü".into()),
            PyValue::parse(r#"{"a": [1, "é"]}"#).unwrap(),
        ] {
            write_value(&value, &mut out);
            out.push(',');
        }
        assert_eq!(
            out,
            r#"NULL,True,-12,1e+16,nan,'it\'s \\ \t\n\0ü','{"a": [1, "\\u00e9"]}',"#
        );
    }

    #[test]
    fn a_number_a_float_cannot_hold_is_written_with_every_digit() {
        let mut out = String::new();
        for text in ["1234567890123456.78", "-0.10000000000000000001", "1e400"] {
            write_value(&PyValue::parse_exact(text).unwrap(), &mut out);
            out.push(',');
        }
        assert_eq!(out, "1234567890123456.78,-0.10000000000000000001,1e400,");
    }

    #[test]
    fn types_match_the_python_destination() {
        let cases = PyValue::parse(&fixture("clickhouse_types")).unwrap();
        for case in cases.as_list().unwrap() {
            let schema = case.get("schema").unwrap();
            assert_eq!(
                column_type(schema),
                case.get("type").unwrap().as_str().unwrap(),
                "{}",
                schema.dumps()
            );
        }
    }
}
