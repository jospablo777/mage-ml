//! Typed run variables: a pipeline's `variable_types` (metadata.yaml) checked as `MageML`
//! checks them (`mage_ai/orchestration/run_variables.py`), so a service refuses the values
//! `MageML` refuses, with the same messages, and turns text into the declared type. A
//! service took any value before, so an API caller's `"asia"` reached a block that only
//! handles `eu` and `us`, and SQL that pastes variables as text (I-1077).

use chrono::{DateTime, NaiveDate, NaiveDateTime, Timelike};
use serde_json::{Map, Value};

const TRUE: &[&str] = &["true", "yes", "1", "on"];
const FALSE: &[&str] = &["false", "no", "0", "off"];
const SCALARS: &[&str] = &["string", "integer", "number", "boolean", "date", "datetime"];

/// The typed values of the declared variables `variables` holds, or every problem, each a
/// sentence as `MageML` writes it.
pub fn check(
    types: &Map<String, Value>,
    variables: &Map<String, Value>,
) -> Result<Map<String, Value>, Vec<String>> {
    let mut typed = Map::new();
    let mut problems = Vec::new();
    for (name, spec) in types {
        let (kind, required, options) = match declaration(name, spec) {
            Ok(found) => found,
            Err(problem) => {
                problems.push(problem);
                continue;
            }
        };
        let value = variables.get(name).unwrap_or(&Value::Null);
        if is_empty(value) {
            if required {
                problems.push(format!("Variable {name} is required."));
            }
            continue;
        }
        match coerce(&kind, &options, value) {
            Ok(coerced) => {
                typed.insert(name.clone(), coerced);
            }
            Err(reason) => problems.push(format!(
                "Variable {name} ({kind}): {} {reason}.",
                python_repr(&shown(value))
            )),
        }
    }
    if problems.is_empty() {
        Ok(typed)
    } else {
        Err(problems)
    }
}

/// A declaration's type, whether it is required, and its options: a type name, or a
/// mapping with `type`.
fn declaration(name: &str, spec: &Value) -> Result<(String, bool, Map<String, Value>), String> {
    let mut options = match spec {
        Value::String(kind) => {
            let mut map = Map::new();
            map.insert("type".into(), Value::String(kind.clone()));
            map
        }
        Value::Object(map) => map.clone(),
        _ => {
            return Err(format!(
                "The type of variable {name} is a type name or a mapping."
            ));
        }
    };
    let kind = options
        .remove("type")
        .and_then(|k| k.as_str().map(str::to_string))
        .unwrap_or_default();
    let known = [
        "string", "integer", "number", "boolean", "date", "datetime", "choice", "list", "json",
    ];
    if !known.contains(&kind.as_str()) {
        return Err(format!(
            "Variable {name} has type '{kind}'; types: {}.",
            known.join(", ")
        ));
    }
    let required = options
        .remove("required")
        .and_then(|r| r.as_bool())
        .unwrap_or(false);
    options.remove("description");
    Ok((kind, required, options))
}

fn is_empty(value: &Value) -> bool {
    match value {
        Value::Null => true,
        Value::String(text) => text.trim().is_empty(),
        _ => false,
    }
}

/// The value as Python's `str()` writes it: text as it is, JSON for the rest, `True` and
/// `False` for booleans.
fn python_str(value: &Value) -> String {
    match value {
        Value::String(text) => text.clone(),
        Value::Bool(true) => "True".into(),
        Value::Bool(false) => "False".into(),
        other => other.to_string(),
    }
}

/// What a message shows of a value: text as it is, JSON for the rest.
fn shown(value: &Value) -> String {
    match value {
        Value::String(text) => text.clone(),
        other => other.to_string(),
    }
}

/// Text quoted as Python's `repr()` quotes it.
fn python_repr(text: &str) -> String {
    if text.contains('\'') && !text.contains('"') {
        format!("\"{text}\"")
    } else {
        format!("'{}'", text.replace('\'', "\\'"))
    }
}

fn number_option(options: &Map<String, Value>, key: &str) -> Option<f64> {
    options.get(key).and_then(Value::as_f64)
}

/// The value as its declared type, or why it is not one.
fn coerce(kind: &str, options: &Map<String, Value>, value: &Value) -> Result<Value, String> {
    match kind {
        "list" => coerce_list(options, value),
        "json" => {
            let parsed = match value {
                Value::String(text) => {
                    serde_json::from_str(text).map_err(|_| "is not JSON".to_string())?
                }
                other => other.clone(),
            };
            if parsed.is_object() || parsed.is_array() {
                Ok(parsed)
            } else {
                Err("is not a JSON object or list".into())
            }
        }
        _ if value.is_object() || value.is_array() => Err(format!(
            "is not {} {kind}",
            if kind == "integer" { "an" } else { "a" }
        )),
        "string" => coerce_string(options, value),
        "boolean" => match value {
            Value::Bool(flag) => Ok(Value::Bool(*flag)),
            other => {
                let text = python_str(other).trim().to_lowercase();
                if TRUE.contains(&text.as_str()) {
                    Ok(Value::Bool(true))
                } else if FALSE.contains(&text.as_str()) {
                    Ok(Value::Bool(false))
                } else {
                    Err("is not true or false".into())
                }
            }
        },
        "integer" | "number" => coerce_number(kind, options, value),
        "date" => parse_date(&python_str(value))
            .map(|d| Value::String(d.format("%Y-%m-%d").to_string()))
            .ok_or_else(|| "is not a date (YYYY-MM-DD)".to_string()),
        "datetime" => parse_datetime(python_str(value).trim())
            .map(Value::String)
            .ok_or_else(|| "is not an ISO 8601 date-time".to_string()),
        "choice" => {
            let allowed = options
                .get("values")
                .and_then(Value::as_array)
                .cloned()
                .unwrap_or_default();
            allowed
                .iter()
                .find(|a| *a == value || python_str(a) == python_str(value))
                .cloned()
                .ok_or_else(|| {
                    let names: Vec<String> = allowed.iter().map(python_str).collect();
                    format!("is not one of {}", names.join(", "))
                })
        }
        other => Err(format!("has the unknown type {other}")),
    }
}

fn coerce_list(options: &Map<String, Value>, value: &Value) -> Result<Value, String> {
    let items: Vec<Value> = match value {
        Value::Array(items) => items.clone(),
        Value::String(text) => {
            let text = text.trim();
            if text.starts_with('[') {
                match serde_json::from_str::<Value>(text) {
                    Ok(Value::Array(items)) => items,
                    _ => return Err("is not a list".into()),
                }
            } else {
                text.split(',')
                    .map(str::trim)
                    .filter(|part| !part.is_empty())
                    .map(|part| Value::String(part.to_string()))
                    .collect()
            }
        }
        _ => return Err("is not a list".into()),
    };
    let item_kind = options
        .get("items")
        .and_then(Value::as_str)
        .unwrap_or("string");
    if !SCALARS.contains(&item_kind) {
        return Err(format!("has items of the unknown type {item_kind}"));
    }
    items
        .iter()
        .enumerate()
        .map(|(position, item)| {
            coerce(item_kind, &Map::new(), item).map_err(|e| format!("item {position} {e}"))
        })
        .collect::<Result<Vec<_>, _>>()
        .map(Value::Array)
}

fn coerce_string(options: &Map<String, Value>, value: &Value) -> Result<Value, String> {
    let text = python_str(value);
    let length = text.chars().count() as f64;
    if let Some(least) = number_option(options, "min_length")
        && length < least
    {
        return Err(format!(
            "is shorter than {} characters",
            options["min_length"]
        ));
    }
    if let Some(most) = number_option(options, "max_length")
        && length > most
    {
        return Err(format!(
            "is longer than {} characters",
            options["max_length"]
        ));
    }
    if let Some(pattern) = options.get("pattern").map(python_str) {
        let whole = regex::Regex::new(&format!("^(?:{pattern})$"))
            .map_err(|e| format!("cannot be checked against {pattern}: {e}"))?;
        if !whole.is_match(&text) {
            return Err(format!("does not match {pattern}"));
        }
    }
    Ok(Value::String(text))
}

fn coerce_number(kind: &str, options: &Map<String, Value>, value: &Value) -> Result<Value, String> {
    let not_one = || {
        if kind == "integer" {
            "is not an integer".to_string()
        } else {
            "is not a number".to_string()
        }
    };
    let number: Value = match value {
        Value::Number(n) => Value::Number(n.clone()),
        Value::String(text) => {
            let text = text.trim();
            let digits = text.strip_prefix(['+', '-']).unwrap_or(text);
            if !digits.is_empty() && digits.chars().all(|c| c.is_ascii_digit()) {
                text.trim_start_matches('+')
                    .parse::<i64>()
                    .map(Value::from)
                    .map_err(|_| not_one())?
            } else {
                match text.parse::<f64>() {
                    Ok(f) if f.is_finite() => Value::from(f),
                    _ => return Err(not_one()),
                }
            }
        }
        _ => return Err(not_one()),
    };
    let number = if kind == "integer" {
        if number.is_i64() || number.is_u64() {
            number
        } else {
            match number.as_f64() {
                #[allow(
                    clippy::cast_possible_truncation,
                    reason = "a whole float within i64, as Python's int()"
                )]
                Some(f) if f.fract() == 0.0 && f.abs() < 9.2e18 => Value::from(f as i64),
                _ => return Err(not_one()),
            }
        }
    } else {
        number
    };
    let as_float = number.as_f64().ok_or_else(not_one)?;
    if let Some(least) = number_option(options, "min")
        && as_float < least
    {
        return Err(format!("is less than {}", options["min"]));
    }
    if let Some(most) = number_option(options, "max")
        && as_float > most
    {
        return Err(format!("is more than {}", options["max"]));
    }
    Ok(number)
}

fn parse_date(text: &str) -> Option<NaiveDate> {
    let text = text.trim();
    NaiveDate::parse_from_str(text, "%Y-%m-%d")
        .or_else(|_| NaiveDate::parse_from_str(text, "%Y%m%d"))
        .ok()
}

/// An ISO 8601 date-time as Python's `isoformat()` writes it.
fn parse_datetime(text: &str) -> Option<String> {
    let micros = |nanos: u32| {
        let micro = nanos / 1000;
        if micro == 0 {
            String::new()
        } else {
            format!(".{micro:06}")
        }
    };
    if let Ok(zoned) = DateTime::parse_from_rfc3339(&text.replace(' ', "T")) {
        return Some(format!(
            "{}{}{}",
            zoned.format("%Y-%m-%dT%H:%M:%S"),
            micros(zoned.nanosecond()),
            zoned.format("%:z")
        ));
    }
    for format in [
        "%Y-%m-%dT%H:%M:%S%.f",
        "%Y-%m-%d %H:%M:%S%.f",
        "%Y-%m-%dT%H:%M",
        "%Y-%m-%d %H:%M",
    ] {
        if let Ok(naive) = NaiveDateTime::parse_from_str(text, format) {
            return Some(format!(
                "{}{}",
                naive.format("%Y-%m-%dT%H:%M:%S"),
                micros(naive.nanosecond())
            ));
        }
    }
    parse_date(text).map(|d| format!("{}T00:00:00", d.format("%Y-%m-%d")))
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn types() -> Map<String, Value> {
        json!({
            "day": {"type": "date", "required": true},
            "region": {"type": "choice", "values": ["eu", "us"], "required": true},
            "top": {"type": "integer", "min": 1, "max": 50},
        })
        .as_object()
        .unwrap()
        .clone()
    }

    fn vars(value: Value) -> Map<String, Value> {
        match value {
            Value::Object(map) => map,
            other => panic!("expected an object, got {other}"),
        }
    }

    #[test]
    fn wrong_values_are_named_as_mageml_names_them() {
        let problems = check(
            &types(),
            &vars(json!({"region": "asia", "day": "12/01/2026", "top": "0"})),
        )
        .unwrap_err();
        assert_eq!(
            problems,
            [
                "Variable day (date): '12/01/2026' is not a date (YYYY-MM-DD).",
                "Variable region (choice): 'asia' is not one of eu, us.",
                "Variable top (integer): '0' is less than 1.",
            ]
        );
    }

    #[test]
    fn text_becomes_its_type() {
        let typed = check(
            &types(),
            &vars(json!({"region": "us", "day": "2026-12-01", "top": "3"})),
        )
        .unwrap();
        assert_eq!(typed["top"], json!(3), "top should be the integer 3");
        assert_eq!(typed["day"], json!("2026-12-01"));
    }

    #[test]
    fn required_variables_must_be_there() {
        let problems = check(&types(), &Map::new()).unwrap_err();
        assert_eq!(
            problems,
            ["Variable day is required.", "Variable region is required."]
        );
    }

    #[test]
    fn strings_lists_booleans_and_datetimes() {
        let types = vars(json!({
            "code": {"type": "string", "pattern": "[A-Z]{3}"},
            "ids": {"type": "list", "items": "integer"},
            "dry": "boolean",
            "at": "datetime",
        }));
        let typed = check(
            &types,
            &vars(json!({"code": "ABC", "ids": "1, 2", "dry": "yes", "at": "2026-12-01 10:00"})),
        )
        .unwrap();
        assert_eq!(typed["ids"], json!([1, 2]));
        assert_eq!(typed["dry"], json!(true));
        assert_eq!(typed["at"], json!("2026-12-01T10:00:00"));
        let problems = check(&types, &vars(json!({"code": "abcd"}))).unwrap_err();
        assert_eq!(
            problems,
            ["Variable code (string): 'abcd' does not match [A-Z]{3}."]
        );
    }
}
