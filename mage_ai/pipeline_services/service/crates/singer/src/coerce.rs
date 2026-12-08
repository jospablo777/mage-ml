//! The MongoDB sink's `preprocess_record`: a value of a column with one type (besides null)
//! that is not of that type is converted to it, before the record is validated.
//!
//! | Column type | Conversion (Python) |
//! | --- | --- |
//! | integer | `int(value)`: text with spaces, a sign, `_` between digits, any decimal digits; a float truncated; True is 1 |
//! | number | `float(value)`: text as Python reads it (`nan`, `inf`, `_`); True is 1.0; integers stay |
//! | boolean | `strtobool(str(value))`: 1, on, t, true, y, yes and 0, off, f, false, n, no |
//! | object | `json.loads(text)` |
//! | array | `ast.literal_eval(text)` |
//! | string | `str(value)`: lists and dicts as Python prints them |
//!
//! A column with several types keeps a value of one of them and refuses the others. What
//! a conversion makes is then validated: `"[1]"` in an object column fails there.
//!
//! Different on purpose: null is never converted (Python stored the text `None` in a string
//! column whose type left null out; the record fails validation instead), a column without a
//! `type` (an `anyOf`) is left as it is (Python failed every record on it with a `KeyError`),
//! and a tuple's text in an array column becomes a list (Python made a tuple, which failed
//! validation).

use crate::records::literal_eval;
use crate::schema::types_of;
use crate::{PyValue, SingerError};

/// The value converted to the column's type, or why it cannot be.
pub fn coerce(column: &str, property: &PyValue, value: PyValue) -> Result<PyValue, SingerError> {
    if value.is_null() {
        return Ok(value);
    }
    let Some(declared) = property.get("type") else {
        return Ok(value);
    };
    let types: Vec<String> = types_of(Some(declared))
        .into_iter()
        .filter(|t| t != "null")
        .collect();
    match types.as_slice() {
        [] => Ok(value),
        [one] => convert(one, &value).ok_or_else(|| {
            SingerError::Invalid(format!(
                "Column {column}: {} cannot be read as {one}.",
                value.py_repr()
            ))
        }),
        several => {
            let kinds: &[&str] = match &value {
                PyValue::Bool(_) => &["boolean"],
                PyValue::Int(_) => &["integer", "number"],
                PyValue::Float(_) | PyValue::Decimal(_) => &["number"],
                PyValue::Str(_) => &["string"],
                PyValue::Dict(_) => &["object"],
                PyValue::List(_) => &["array"],
                PyValue::Null => &[],
            };
            if kinds.iter().any(|k| several.iter().any(|t| t == k)) {
                Ok(value)
            } else {
                Err(SingerError::Invalid(format!(
                    "Column {column}: {} is none of the types {several:?}.",
                    value.py_repr()
                )))
            }
        }
    }
}

fn convert(kind: &str, value: &PyValue) -> Option<PyValue> {
    match (kind, value) {
        ("integer", PyValue::Int(_))
        | ("number", PyValue::Int(_) | PyValue::Float(_))
        | ("boolean", PyValue::Bool(_))
        | ("object", PyValue::Dict(_))
        | ("array", PyValue::List(_))
        | ("string", PyValue::Str(_)) => Some(value.clone()),
        ("integer", PyValue::Bool(b)) => Some(PyValue::Int(u8::from(*b).to_string())),
        ("integer", PyValue::Float(f)) => float_to_int(*f),
        ("integer", PyValue::Str(s)) => python_int(s).map(PyValue::Int),
        ("number", PyValue::Bool(b)) => Some(PyValue::Float(f64::from(u8::from(*b)))),
        ("number", PyValue::Decimal(text)) => text.parse().ok().map(PyValue::Float),
        ("number", PyValue::Str(s)) => python_float(s).map(PyValue::Float),
        ("boolean", other) => strtobool(&other.py_str_any()).map(PyValue::Bool),
        ("object", PyValue::Str(s)) => PyValue::parse(s).ok(),
        ("array", PyValue::Str(s)) => literal_eval(s).ok(),
        ("string", other) => Some(PyValue::Str(other.py_str_any())),
        _ => None,
    }
}

/// `int(f)`: the float truncated, every digit kept.
fn float_to_int(f: f64) -> Option<PyValue> {
    f.is_finite().then(|| {
        let text = format!("{:.0}", f.trunc());
        PyValue::Int(if text == "-0" { "0".into() } else { text })
    })
}

/// A Unicode decimal digit's value (`\p{Nd}` digits come in runs of 0 to 9).
fn digit_value(c: char) -> Option<u32> {
    static ND: std::sync::OnceLock<regex::Regex> = std::sync::OnceLock::new();

    if let Some(d) = c.to_digit(10) {
        return Some(d);
    }
    let nd = ND.get_or_init(|| regex::Regex::new(r"^\p{Nd}$").expect("the digit class"));
    let is_digit = |c: char| nd.is_match(c.encode_utf8(&mut [0; 4]));
    if !is_digit(c) {
        return None;
    }
    let mut zero = c as u32;
    while let Some(before) = char::from_u32(zero - 1)
        && is_digit(before)
    {
        zero -= 1;
    }
    Some((c as u32 - zero) % 10)
}

/// Python's `str.strip()`: Unicode white space at both ends.
fn strip(text: &str) -> &str {
    text.trim_matches(char::is_whitespace)
}

/// Digits with single `_` between them, as Python's `int()` and `float()` take them; None when
/// an underscore is out of place.
fn without_underscores(text: &str) -> Option<String> {
    let chars: Vec<char> = text.chars().collect();
    let mut out = String::with_capacity(chars.len());
    for (i, &c) in chars.iter().enumerate() {
        if c == '_' {
            let digit = |j: Option<usize>| {
                j.and_then(|j| chars.get(j))
                    .is_some_and(|&d| digit_value(d).is_some())
            };
            if !digit(i.checked_sub(1)) || !digit(Some(i + 1)) {
                return None;
            }
            continue;
        }
        out.push(match digit_value(c) {
            Some(d) => char::from_digit(d, 10).expect("a digit"),
            None => c,
        });
    }
    Some(out)
}

/// Python's `int(text)`: its digits without leading zeros, `-` for a negative number.
pub fn python_int(text: &str) -> Option<String> {
    let text = strip(text);
    let (negative, digits) = match text.chars().next()? {
        '-' => (true, &text[1..]),
        '+' => (false, &text[1..]),
        _ => (false, text),
    };
    let digits = without_underscores(digits)?;
    if digits.is_empty() || !digits.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    let trimmed = digits.trim_start_matches('0');
    Some(match (trimmed.is_empty(), negative) {
        (true, _) => "0".into(),
        (false, true) => format!("-{trimmed}"),
        (false, false) => trimmed.into(),
    })
}

/// Python's `float(text)`.
pub fn python_float(text: &str) -> Option<f64> {
    let text = without_underscores(strip(text))?;
    let body = text.trim_start_matches(['+', '-']);
    if body.len() + 1 < text.len() {
        return None;
    }
    // Rust reads what Python reads (digits, a point, an exponent, inf, infinity, nan in any
    // case), and also nothing Python refuses.
    text.parse::<f64>().ok()
}

/// `strtobool(value)` as the MongoDB sink defines it.
fn strtobool(text: &str) -> Option<bool> {
    match strip(text).to_lowercase().as_str() {
        "1" | "on" | "t" | "true" | "y" | "yes" => Some(true),
        "0" | "off" | "f" | "false" | "n" | "no" => Some(false),
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn values_convert_as_the_python_sink_converted_them() {
        // Read as PyValues: integers keep every digit.
        let cases = PyValue::parse(include_str!("../tests/golden/mongodb_coerce.json")).unwrap();
        for case in cases.as_list().unwrap() {
            let types = case.get("types").unwrap().clone();
            let declared = types.as_list().unwrap().last().unwrap().as_str().unwrap();
            let number = declared == "number";
            let property = PyValue::Dict(vec![("type".into(), types.clone())]);
            let value = case.get("value").unwrap().clone();
            let shown = format!("{} {}", types.dumps(), value.dumps());
            let got = coerce("v", &property, value.clone());
            let Some(out) = case.get("out") else {
                // Python failed: so does the engine, here or when the record is validated.
                let kept = got.as_ref().is_ok_and(|v| is_kind(v, declared));
                assert!(!kept, "{shown}: Python failed, we made {got:?}");
                continue;
            };
            // On purpose (see the module): null stays null, where Python wrote "None".
            if value.is_null() {
                assert_eq!(got.unwrap(), PyValue::Null, "{shown}");
                continue;
            }
            // Python made a set, which failed validation; the engine refuses it here.
            if out.get("set").is_some() {
                assert!(got.is_err(), "{shown}: {got:?}");
                continue;
            }
            let got = got.unwrap_or_else(|e| panic!("{shown}: {e}"));
            let want = match out.as_str() {
                Some("NaN") if number => {
                    assert!(matches!(got, PyValue::Float(f) if f.is_nan()), "{shown}");
                    continue;
                }
                Some(s @ ("Infinity" | "-Infinity")) if number => {
                    let sign = if s.starts_with('-') { -1.0 } else { 1.0 };
                    assert_eq!(got, PyValue::Float(sign * f64::INFINITY), "{shown}");
                    continue;
                }
                _ => out.get("tuple").unwrap_or(out).clone(),
            };
            assert_eq!(got.dumps(), want.dumps(), "{shown}");
            // The same type too: 3 is not 3.0.
            assert_eq!(
                std::mem::discriminant(&got),
                std::mem::discriminant(&want),
                "{shown}"
            );
        }
    }

    fn is_kind(value: &PyValue, kind: &str) -> bool {
        matches!(
            (kind, value),
            ("integer", PyValue::Int(_))
                | ("number", PyValue::Int(_) | PyValue::Float(_))
                | ("boolean", PyValue::Bool(_))
                | ("object", PyValue::Dict(_))
                | ("array", PyValue::List(_))
                | ("string", PyValue::Str(_))
        )
    }
}
