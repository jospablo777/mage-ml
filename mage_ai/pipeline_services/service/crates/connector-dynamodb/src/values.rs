//! DynamoDB's attribute values as records hold them, and the JSON schema types discovery
//! gives them.
//!
//! On the wire each value names its type: `{"S": "text"}`, `{"N": "12.5"}` (a number as
//! text), `{"B": "<base64>"}`, `{"BOOL": true}`, `{"NULL": true}`, the sets `SS`, `NS` and
//! `BS`, the list `L` and the map `M`. A record holds the value itself: text, an exact
//! number (an integer, or a decimal with every digit), base64 text for bytes, a boolean,
//! null, a list for a set or list, an object for a map. The Python source wrote the typed
//! wire form (`{"N": "2"}`) as the value (I-749).

use mage_singer::PyValue;

/// The value of an attribute's typed wire form.
pub fn value(attribute: &PyValue) -> Result<PyValue, String> {
    fn items<'v>(kind: &str, inner: &'v PyValue) -> Result<&'v [PyValue], String> {
        inner
            .as_list()
            .ok_or_else(|| format!("a {kind} value is not a list: {}", inner.dumps()))
    }

    let Some([(kind, inner)]) = attribute.as_dict() else {
        return Err(format!(
            "an attribute value is not one typed value: {}",
            attribute.dumps()
        ));
    };
    let text = |inner: &PyValue| -> Result<String, String> {
        inner
            .as_str()
            .map(str::to_string)
            .ok_or_else(|| format!("a {kind} value is not text: {}", inner.dumps()))
    };
    Ok(match kind.as_str() {
        "S" | "B" => PyValue::Str(text(inner)?),
        "N" => number(&text(inner)?)?,
        "BOOL" => match inner {
            PyValue::Bool(b) => PyValue::Bool(*b),
            other => return Err(format!("a BOOL value is not a boolean: {}", other.dumps())),
        },
        "NULL" => PyValue::Null,
        "SS" | "BS" => PyValue::List(
            items(kind, inner)?
                .iter()
                .map(|item| text(item).map(PyValue::Str))
                .collect::<Result<_, _>>()?,
        ),
        "NS" => PyValue::List(
            items(kind, inner)?
                .iter()
                .map(|item| number(&text(item)?))
                .collect::<Result<_, _>>()?,
        ),
        "L" => PyValue::List(
            items(kind, inner)?
                .iter()
                .map(value)
                .collect::<Result<_, _>>()?,
        ),
        "M" => PyValue::Dict(
            inner
                .as_dict()
                .ok_or_else(|| format!("an M value is not an object: {}", inner.dumps()))?
                .iter()
                .map(|(key, item)| value(item).map(|v| (key.clone(), v)))
                .collect::<Result<_, _>>()?,
        ),
        other => return Err(format!("an attribute value of unknown type {other}")),
    })
}

/// A DynamoDB number: an integer with every digit, else a decimal written as DynamoDB
/// wrote it (38 digits at most, exact).
pub fn number(text: &str) -> Result<PyValue, String> {
    let digits = text.strip_prefix('-').unwrap_or(text);
    if digits.is_empty() {
        return Err(format!("{text:?} is not a number"));
    }
    if digits.bytes().all(|b| b.is_ascii_digit()) {
        let trimmed = digits.trim_start_matches('0');
        let negative = text.starts_with('-') && !trimmed.is_empty();
        let magnitude = if trimmed.is_empty() { "0" } else { trimmed };
        return Ok(PyValue::Int(if negative {
            format!("-{magnitude}")
        } else {
            magnitude.to_string()
        }));
    }
    let valid = digits
        .bytes()
        .all(|b| b.is_ascii_digit() || matches!(b, b'.' | b'e' | b'E' | b'+' | b'-'))
        && digits
            .bytes()
            .next()
            .is_some_and(|b| b.is_ascii_digit() || b == b'.')
        && text.parse::<f64>().is_ok();
    if !valid {
        return Err(format!("{text:?} is not a number"));
    }
    Ok(PyValue::Decimal(text.to_string()))
}

/// The JSON schema type of an attribute's typed wire form, for discovery.
pub fn json_type(attribute: &PyValue) -> &'static str {
    match attribute.as_dict().and_then(|pairs| pairs.first()) {
        Some((kind, _)) => match kind.as_str() {
            "S" | "B" => "string",
            "N" => "number",
            "BOOL" => "boolean",
            "NULL" => "null",
            "SS" | "NS" | "BS" | "L" => "array",
            "M" => "object",
            _ => "string",
        },
        None => "string",
    }
}

/// The items type of a set attribute, for its schema.
pub fn item_type(attribute: &PyValue) -> Option<&'static str> {
    match attribute.as_dict().and_then(|pairs| pairs.first()) {
        Some((kind, _)) => match kind.as_str() {
            "SS" | "BS" => Some("string"),
            "NS" => Some("number"),
            _ => None,
        },
        None => None,
    }
}
