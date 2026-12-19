//! Record validation as the Python destinations do it (`build_record_validator` with
//! fastjsonschema, draft 4, formats and defaults off), on [`PyValue`]s so Python's types
//! decide: `1.0` and `True` are not integers, `True` is not a number, `1 == 1.0 == True` in
//! `enum` and `uniqueItems`, integers compare with every digit.
//!
//! A column whose type names `object` passes any dict or list without looking inside; one
//! that names `array` passes any list; other values of those columns are checked against
//! the column's schema. Every column of a record must be in the schema.

use std::cmp::Ordering;

use crate::schema::types_of;
use crate::{PyValue, SingerError};

/// A compiled check of one stream's records.
#[derive(Debug)]
pub struct RecordValidator {
    columns: Vec<String>,
    root: PyValue,
    /// Columns that pass dicts and lists, or lists, without a look inside.
    containers: Vec<(String, Container)>,
    /// The schema with container columns open to anything.
    record_schema: PyValue,
}

#[derive(Debug, Clone, Copy, PartialEq)]
enum Container {
    DictOrList,
    List,
}

impl RecordValidator {
    pub fn new(schema: &PyValue) -> Result<RecordValidator, SingerError> {
        let properties = schema
            .get("properties")
            .and_then(PyValue::as_dict)
            .ok_or_else(|| SingerError::Invalid("A stream schema has no properties.".into()))?;
        let mut containers = Vec::new();
        let mut open = Vec::with_capacity(properties.len());
        for (column, settings) in properties {
            // Python's `'object' in column_types`: a list's names, or a string's substring.
            let named = |word: &str| match settings.get("type") {
                Some(PyValue::Str(s)) => s.contains(word),
                other => types_of(other).iter().any(|t| t == word),
            };
            let container = if named("object") {
                Some(Container::DictOrList)
            } else if named("array") {
                Some(Container::List)
            } else {
                None
            };
            match container {
                Some(kind) => {
                    containers.push((column.clone(), kind));
                    open.push((column.clone(), PyValue::Dict(Vec::new())));
                }
                None => open.push((column.clone(), settings.clone())),
            }
        }
        let mut record_schema = schema.clone();
        record_schema.set("properties", PyValue::Dict(open));
        let validator = RecordValidator {
            columns: properties.iter().map(|(k, _)| k.clone()).collect(),
            root: schema.clone(),
            containers,
            record_schema,
        };
        // Refuse a schema the checks cannot read now, not at the first record.
        Check::new(&validator.root).compile_check(&validator.record_schema)?;
        Ok(validator)
    }

    pub fn validate(&self, record: &PyValue) -> Result<(), SingerError> {
        let Some(pairs) = record.as_dict() else {
            return Err(SingerError::Invalid("data must be object".into()));
        };
        let mut unknown: Vec<&str> = pairs
            .iter()
            .map(|(k, _)| k.as_str())
            .filter(|k| !self.columns.iter().any(|c| c == k))
            .collect();
        if !unknown.is_empty() {
            unknown.sort_unstable();
            let listed: Vec<String> = unknown.iter().map(|k| format!("'{k}'")).collect();
            return Err(SingerError::Invalid(format!(
                "Columns [{}] are not in the stream schema.",
                listed.join(", ")
            )));
        }
        let check = Check::new(&self.root);
        for (column, kind) in &self.containers {
            let Some(value) = record.get(column) else {
                continue;
            };
            let passes = match kind {
                Container::DictOrList => matches!(value, PyValue::Dict(_) | PyValue::List(_)),
                Container::List => matches!(value, PyValue::List(_)),
            };
            if !passes {
                let settings = self
                    .root
                    .get("properties")
                    .and_then(|p| p.get(column))
                    .expect("a column of the schema");
                check.value(settings, value, &format!("data.{column}"))?;
            }
        }
        check.value(&self.record_schema, record, "data")
    }
}

/// A draft 7 bound: its keyword, whether a comparison passes it, and its words.
type Bound = (&'static str, fn(Ordering) -> bool, &'static str);

/// Which validator's rules: fastjsonschema's draft 4 (the base destinations) or jsonschema's
/// `Draft7Validator` with its `FormatChecker` (the singer-sdk sinks).
#[derive(Debug, Clone, Copy, PartialEq)]
enum Draft {
    Four,
    Seven,
}

struct Check<'a> {
    root: &'a PyValue,
    draft: Draft,
}

/// A record checked as the singer-sdk sinks check it: jsonschema's `Draft7Validator` with
/// `FormatChecker()`, over the whole schema (fields outside it pass unless the schema says
/// otherwise). Formats checked as an installation of MageML checks them (jupyter-events
/// brings `jsonschema[format-nongpl]`): `date-time`, `date`, `time`, `email`, `ipv4`,
/// `ipv6` and `uuid`. Other formats (`uri`, `hostname`, `duration`, ...) are not checked:
/// the same schema passed or failed by the packages a Python installation happened to hold.
#[derive(Debug)]
pub struct Draft7Validator {
    schema: PyValue,
}

impl Draft7Validator {
    pub fn new(schema: &PyValue) -> Result<Draft7Validator, SingerError> {
        let validator = Draft7Validator {
            schema: schema.clone(),
        };
        // Patterns and references that cannot be read fail now, not at the first record.
        Check::seven(&validator.schema).compile_check(&validator.schema)?;
        Ok(validator)
    }

    pub fn validate(&self, record: &PyValue) -> Result<(), SingerError> {
        Check::seven(&self.schema).value(&self.schema, record, "data")
    }
}

fn fail(path: &str, what: &str) -> SingerError {
    SingerError::Invalid(format!("{path} must be {what}"))
}

/// A number as Python compares it: integers exactly while they fit, floats as floats.
#[derive(Clone, Copy)]
enum Num {
    Int(i128),
    Float(f64),
}

fn num(value: &PyValue) -> Option<Num> {
    match value {
        PyValue::Bool(b) => Some(Num::Int(i128::from(*b))),
        PyValue::Int(digits) => Some(match digits.parse::<i128>() {
            Ok(n) => Num::Int(n),
            Err(_) => Num::Float(digits.parse::<f64>().unwrap_or(f64::NAN)),
        }),
        PyValue::Float(f) => Some(Num::Float(*f)),
        PyValue::Decimal(text) => Some(Num::Float(text.parse::<f64>().unwrap_or(f64::NAN))),
        _ => None,
    }
}

fn compare(a: Num, b: Num) -> Option<Ordering> {
    match (a, b) {
        (Num::Int(x), Num::Int(y)) => Some(x.cmp(&y)),
        (Num::Int(x), Num::Float(y)) => (x as f64).partial_cmp(&y),
        (Num::Float(x), Num::Int(y)) => x.partial_cmp(&(y as f64)),
        (Num::Float(x), Num::Float(y)) => x.partial_cmp(&y),
    }
}

/// Whether n is a multiple of step, as fastjsonschema decides: with a float step, by the
/// decimals of both values' Python reprs (`Decimal(repr(v)) / Decimal(repr(step))`), so
/// 19.01 is a multiple of 0.01; with an integer step, by a float quotient. As floats,
/// 19.01 / 0.01 is 1901.0000000000002, and such records were refused (L-229).
fn multiple_of(n: Num, step: Num, step_value: Option<&PyValue>) -> bool {
    let quotient = as_f64(n) / as_f64(step);
    if quotient.is_infinite() {
        return false;
    }
    if !matches!(step_value, Some(PyValue::Float(_))) {
        return quotient.is_finite() && quotient.fract() == 0.0;
    }
    let text = |value: Num| match value {
        Num::Int(i) => i.to_string(),
        Num::Float(f) => crate::pyvalue::float_str(f),
    };
    match (decimal_parts(&text(n)), decimal_parts(&text(step))) {
        (Some((value, value_exp)), Some((step, step_exp))) if step != 0 => {
            divides(value, value_exp, step, step_exp)
        }
        // inf, nan, or digits past u128: the float quotient, as before.
        _ => quotient.is_finite() && quotient.fract() == 0.0,
    }
}

/// A decimal text's digits and power of ten (`12.34` is 1234 and -2), sign dropped.
fn decimal_parts(text: &str) -> Option<(u128, i32)> {
    let text = text.trim_start_matches(['-', '+']);
    let (mantissa, exponent) = match text.split_once(['e', 'E']) {
        Some((m, e)) => (m, e.parse::<i32>().ok()?),
        None => (text, 0),
    };
    let (whole, fraction) = mantissa.split_once('.').unwrap_or((mantissa, ""));
    let digits = format!("{whole}{fraction}");
    if digits.is_empty() || !digits.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    let fraction_len = i32::try_from(fraction.len()).ok()?;
    Some((digits.parse::<u128>().ok()?, exponent - fraction_len))
}

/// Whether `value × 10^value_exp` divided by `step × 10^step_exp` is a whole number.
fn divides(value: u128, value_exp: i32, step: u128, step_exp: i32) -> bool {
    if value == 0 {
        return true;
    }
    let shift = value_exp - step_exp;
    if shift >= 0 {
        // value × 10^shift mod step, ten at a time to stay within u128.
        let mut rest = value % step;
        for _ in 0..shift {
            if rest == 0 {
                break;
            }
            rest = (rest * 10) % step;
        }
        rest == 0
    } else {
        let mut divisor = step;
        for _ in 0..(-shift) {
            match divisor.checked_mul(10) {
                Some(next) if next <= value => divisor = next,
                _ => return false,
            }
        }
        value.is_multiple_of(divisor)
    }
}

fn as_f64(n: Num) -> f64 {
    match n {
        Num::Int(i) => i as f64,
        Num::Float(f) => f,
    }
}

/// Equality as fastjsonschema checks `enum` and `uniqueItems`: integers and floats by value
/// (`1 == 1.0`), booleans only with booleans (`True` is not `1`), at any depth.
pub(crate) fn py_eq(a: &PyValue, b: &PyValue) -> bool {
    if matches!(a, PyValue::Bool(_)) != matches!(b, PyValue::Bool(_)) {
        return false;
    }
    if let (Some(x), Some(y)) = (num(a), num(b)) {
        return compare(x, y) == Some(Ordering::Equal);
    }
    match (a, b) {
        (PyValue::Null, PyValue::Null) => true,
        (PyValue::Str(x), PyValue::Str(y)) => x == y,
        (PyValue::List(x), PyValue::List(y)) => {
            x.len() == y.len() && x.iter().zip(y).all(|(p, q)| py_eq(p, q))
        }
        (PyValue::Dict(x), PyValue::Dict(y)) => {
            x.len() == y.len() && x.iter().all(|(k, v)| b.get(k).is_some_and(|w| py_eq(v, w)))
        }
        _ => false,
    }
}

fn is_type(value: &PyValue, name: &str, draft: Draft) -> Result<bool, SingerError> {
    Ok(match name {
        "null" => value.is_null(),
        "boolean" => matches!(value, PyValue::Bool(_)),
        // Draft 6 on: a float with no fraction is an integer.
        "integer" => match value {
            PyValue::Int(_) => true,
            PyValue::Float(f) => draft == Draft::Seven && f.is_finite() && f.fract() == 0.0,
            // A number read with every digit (PyValue::parse_exact) is what its float was.
            PyValue::Decimal(text) => {
                draft == Draft::Seven
                    && text
                        .parse::<f64>()
                        .is_ok_and(|f| f.is_finite() && f.fract() == 0.0)
            }
            _ => false,
        },
        "number" => matches!(
            value,
            PyValue::Int(_) | PyValue::Float(_) | PyValue::Decimal(_)
        ),
        "string" => matches!(value, PyValue::Str(_)),
        "array" => matches!(value, PyValue::List(_)),
        "object" => matches!(value, PyValue::Dict(_)),
        "any" if draft == Draft::Four => true,
        other => {
            return Err(SingerError::Invalid(format!(
                "Unknown type {other:?} in the stream schema."
            )));
        }
    })
}

/// A pattern compiled once: validation reads it for every value of every record.
fn regex(pattern: &str) -> Result<regex::Regex, SingerError> {
    static COMPILED: std::sync::OnceLock<
        std::sync::Mutex<std::collections::HashMap<String, regex::Regex>>,
    > = std::sync::OnceLock::new();
    let cache = COMPILED.get_or_init(Default::default);
    if let Some(found) = cache
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .get(pattern)
    {
        // A Regex clone shares its compiled program.
        return Ok(found.clone());
    }
    let compiled = regex::Regex::new(pattern)
        .map_err(|e| SingerError::Invalid(format!("pattern {pattern:?} cannot be read: {e}")))?;
    cache
        .lock()
        .expect("the pattern cache")
        .insert(pattern.to_string(), compiled.clone());
    Ok(compiled)
}

impl<'a> Check<'a> {
    fn new(root: &'a PyValue) -> Self {
        Check {
            root,
            draft: Draft::Four,
        }
    }

    fn seven(root: &'a PyValue) -> Self {
        Check {
            root,
            draft: Draft::Seven,
        }
    }

    /// Checks that a schema's own parts can be read (types, patterns, references).
    fn compile_check(&self, schema: &PyValue) -> Result<(), SingerError> {
        self.compile_check_at(schema, 0)
    }

    fn compile_check_at(&self, schema: &PyValue, depth: usize) -> Result<(), SingerError> {
        if depth > 64 {
            return Ok(());
        }
        let Some(pairs) = schema.as_dict() else {
            return Ok(());
        };
        for (key, value) in pairs {
            match key.as_str() {
                "type" => {
                    // jsonschema refuses an unknown type at the first value it checks.
                    if self.draft == Draft::Four {
                        for name in types_of(Some(value)) {
                            is_type(&PyValue::Null, &name, self.draft)?;
                        }
                    }
                }
                "pattern" => {
                    if let Some(p) = value.as_str() {
                        regex(p)?;
                    }
                }
                "$ref" => {
                    if let Some(r) = value.as_str() {
                        self.resolve(r)?;
                    }
                }
                "properties" | "patternProperties" | "definitions" | "dependencies" => {
                    for (name, sub) in value.as_dict().unwrap_or_default() {
                        if key == "patternProperties" {
                            regex(name)?;
                        }
                        self.compile_check_at(sub, depth + 1)?;
                    }
                }
                "items"
                | "additionalItems"
                | "additionalProperties"
                | "not"
                | "contains"
                | "propertyNames"
                | "if"
                | "then"
                | "else" => match value {
                    PyValue::List(items) => {
                        for item in items {
                            self.compile_check_at(item, depth + 1)?;
                        }
                    }
                    other => self.compile_check_at(other, depth + 1)?,
                },
                "allOf" | "anyOf" | "oneOf" => {
                    for sub in value.as_list().unwrap_or_default() {
                        self.compile_check_at(sub, depth + 1)?;
                    }
                }
                _ => {}
            }
        }
        Ok(())
    }

    fn resolve(&self, reference: &str) -> Result<&'a PyValue, SingerError> {
        let Some(pointer) = reference.strip_prefix('#') else {
            // Kept refused on purpose (SINGER_GAPS D4): Python's resolver fetched the URL, so
            // a SCHEMA message could make the destination reach any host it can reach
            // (internal services, cloud metadata), and the schema could change between runs.
            return Err(SingerError::Invalid(format!(
                "$ref {reference:?}: only references inside the schema (#/...) are read. Put \
                 the referenced schema in the stream's SCHEMA (under definitions): MageML does \
                 not fetch the documents a SCHEMA names."
            )));
        };
        let mut at = self.root;
        for part in pointer.split('/').filter(|p| !p.is_empty()) {
            let part = part.replace("~1", "/").replace("~0", "~");
            at = match at {
                PyValue::List(items) => part.parse::<usize>().ok().and_then(|i| items.get(i)),
                other => other.get(&part),
            }
            .ok_or_else(|| {
                SingerError::Invalid(format!("$ref {reference:?} is not in the schema."))
            })?;
        }
        Ok(at)
    }

    fn value(&self, schema: &PyValue, value: &PyValue, path: &str) -> Result<(), SingerError> {
        self.value_at(schema, value, path, 0)
    }

    fn value_at(
        &self,
        schema: &PyValue,
        value: &PyValue,
        path: &str,
        depth: usize,
    ) -> Result<(), SingerError> {
        if depth > 256 {
            return Err(fail(path, "checked within 256 levels"));
        }
        let PyValue::Dict(_) = schema else {
            // true/false schemas are draft 6; draft 4 treats them as no constraint.
            if self.draft == Draft::Seven && matches!(schema, PyValue::Bool(false)) {
                return Err(fail(path, "valid: the schema is false"));
            }
            return Ok(());
        };
        if let Some(reference) = schema.get("$ref").and_then(PyValue::as_str) {
            // Draft 4: $ref replaces the rest of the schema.
            let target = self.resolve(reference)?;
            return self.value_at(target, value, path, depth + 1);
        }
        if let Some(types) = schema.get("type") {
            let names = types_of(Some(types));
            let mut matched = false;
            for name in &names {
                if is_type(value, name, self.draft)? {
                    matched = true;
                    break;
                }
            }
            if !matched {
                return Err(fail(path, &names.join(" or ")));
            }
        }
        if let Some(options) = schema.get("enum").and_then(PyValue::as_list)
            && !options.iter().any(|o| py_eq(o, value))
        {
            let listed: Vec<String> = options.iter().map(PyValue::dumps).collect();
            return Err(fail(path, &format!("one of [{}]", listed.join(", "))));
        }
        for key in ["allOf", "anyOf", "oneOf"] {
            let Some(subs) = schema.get(key).and_then(PyValue::as_list) else {
                continue;
            };
            let passing = subs
                .iter()
                .filter(|s| self.value_at(s, value, path, depth + 1).is_ok())
                .count();
            let ok = match key {
                "allOf" => {
                    for sub in subs {
                        self.value_at(sub, value, path, depth + 1)?;
                    }
                    true
                }
                "anyOf" => passing >= 1,
                _ => passing == 1,
            };
            if !ok {
                return Err(fail(
                    path,
                    if key == "anyOf" {
                        "valid by any of the definitions"
                    } else {
                        "valid exactly by one definition"
                    },
                ));
            }
        }
        if let Some(not) = schema.get("not")
            && self.value_at(not, value, path, depth + 1).is_ok()
        {
            return Err(fail(path, "not valid by the not definition"));
        }
        if self.draft == Draft::Seven {
            if let Some(constant) = schema.get("const")
                && !py_eq(constant, value)
            {
                return Err(fail(path, &format!("{} (const)", constant.dumps())));
            }
            if let Some(condition) = schema.get("if") {
                let branch = if self.value_at(condition, value, path, depth + 1).is_ok() {
                    schema.get("then")
                } else {
                    schema.get("else")
                };
                if let Some(branch) = branch {
                    self.value_at(branch, value, path, depth + 1)?;
                }
            }
        }
        // jsonschema checks numbers' bounds on numbers only: True is not one there.
        if let Some(n) = num(value)
            && !(self.draft == Draft::Seven && matches!(value, PyValue::Bool(_)))
        {
            self.numbers(schema, n, path)?;
        }
        match value {
            PyValue::Str(s) => self.strings(schema, s, path)?,
            PyValue::List(items) => self.lists(schema, items, path, depth)?,
            PyValue::Dict(pairs) => self.dicts(schema, value, pairs, path, depth)?,
            _ => {}
        }
        Ok(())
    }

    fn numbers(&self, schema: &PyValue, n: Num, path: &str) -> Result<(), SingerError> {
        let bound = |key: &str| schema.get(key).and_then(num);
        let exclusive = |key: &str| schema.get(key).is_some_and(PyValue::truthy);
        if self.draft == Draft::Seven {
            return self.numbers7(schema, n, path);
        }
        if let Some(max) = bound("maximum") {
            let order = compare(n, max);
            let ok = if exclusive("exclusiveMaximum") {
                order == Some(Ordering::Less)
            } else {
                matches!(order, Some(Ordering::Less | Ordering::Equal))
            };
            if !ok {
                return Err(fail(
                    path,
                    &format!(
                        "smaller than{} {}",
                        if exclusive("exclusiveMaximum") {
                            ""
                        } else {
                            " or equal to"
                        },
                        schema.get("maximum").unwrap().dumps()
                    ),
                ));
            }
        }
        if let Some(min) = bound("minimum") {
            let order = compare(n, min);
            let ok = if exclusive("exclusiveMinimum") {
                order == Some(Ordering::Greater)
            } else {
                matches!(order, Some(Ordering::Greater | Ordering::Equal))
            };
            if !ok {
                return Err(fail(
                    path,
                    &format!(
                        "bigger than{} {}",
                        if exclusive("exclusiveMinimum") {
                            ""
                        } else {
                            " or equal to"
                        },
                        schema.get("minimum").unwrap().dumps()
                    ),
                ));
            }
        }
        if let Some(step) = bound("multipleOf")
            && !multiple_of(n, step, schema.get("multipleOf"))
        {
            return Err(fail(
                path,
                &format!("multiple of {}", schema.get("multipleOf").unwrap().dumps()),
            ));
        }
        Ok(())
    }

    /// Draft 7's bounds: `maximum` and `minimum` inclusive, `exclusiveMaximum` and
    /// `exclusiveMinimum` numbers of their own.
    fn numbers7(&self, schema: &PyValue, n: Num, path: &str) -> Result<(), SingerError> {
        let bound = |key: &str| {
            schema
                .get(key)
                .filter(|b| !matches!(b, PyValue::Bool(_)))
                .and_then(num)
        };
        let checks: [Bound; 4] = [
            (
                "maximum",
                |o| o != Ordering::Greater,
                "smaller than or equal to",
            ),
            ("exclusiveMaximum", |o| o == Ordering::Less, "smaller than"),
            (
                "minimum",
                |o| o != Ordering::Less,
                "bigger than or equal to",
            ),
            (
                "exclusiveMinimum",
                |o| o == Ordering::Greater,
                "bigger than",
            ),
        ];
        for (key, ok, words) in checks {
            if let Some(limit) = bound(key)
                && !compare(n, limit).is_some_and(ok)
            {
                return Err(fail(
                    path,
                    &format!("{words} {}", schema.get(key).unwrap().dumps()),
                ));
            }
        }
        if let Some(step) = bound("multipleOf")
            && !multiple_of(n, step, schema.get("multipleOf"))
        {
            return Err(fail(
                path,
                &format!("multiple of {}", schema.get("multipleOf").unwrap().dumps()),
            ));
        }
        Ok(())
    }

    fn strings(&self, schema: &PyValue, s: &str, path: &str) -> Result<(), SingerError> {
        if self.draft == Draft::Seven
            && let Some(format) = schema.get("format").and_then(PyValue::as_str)
            && !crate::formats::conforms(format, s)
        {
            return Err(fail(path, &format!("a valid {format}: {s:?} is not")));
        }
        let length = s.chars().count();
        let limit = |key: &str| schema.get(key).and_then(num).map(as_f64);
        if let Some(max) = limit("maxLength")
            && (length as f64) > max
        {
            return Err(fail(
                path,
                &format!("shorter than or equal to {max} characters"),
            ));
        }
        if let Some(min) = limit("minLength")
            && (length as f64) < min
        {
            return Err(fail(
                path,
                &format!("longer than or equal to {min} characters"),
            ));
        }
        if let Some(pattern) = schema.get("pattern").and_then(PyValue::as_str)
            && !regex(pattern)?.is_match(s)
        {
            return Err(fail(path, &format!("match pattern {pattern}")));
        }
        Ok(())
    }

    fn lists(
        &self,
        schema: &PyValue,
        items: &[PyValue],
        path: &str,
        depth: usize,
    ) -> Result<(), SingerError> {
        let limit = |key: &str| schema.get(key).and_then(num).map(as_f64);
        if let Some(max) = limit("maxItems")
            && (items.len() as f64) > max
        {
            return Err(fail(
                path,
                &format!("containing less than or equal to {max} items"),
            ));
        }
        if let Some(min) = limit("minItems")
            && (items.len() as f64) < min
        {
            return Err(fail(path, &format!("containing at least {min} items")));
        }
        if schema.get("uniqueItems").is_some_and(PyValue::truthy) {
            for (i, a) in items.iter().enumerate() {
                if items[i + 1..].iter().any(|b| py_eq(a, b)) {
                    return Err(fail(path, "unique"));
                }
            }
        }
        match schema.get("items") {
            Some(PyValue::List(positional)) => {
                for (i, (item, sub)) in items.iter().zip(positional).enumerate() {
                    self.value_at(sub, item, &format!("{path}[{i}]"), depth + 1)?;
                }
                if items.len() > positional.len() {
                    match schema.get("additionalItems") {
                        Some(PyValue::Bool(false)) => {
                            return Err(fail(
                                path,
                                &format!("containing only {} items", positional.len()),
                            ));
                        }
                        Some(extra @ PyValue::Dict(_)) => {
                            for (i, item) in items.iter().enumerate().skip(positional.len()) {
                                self.value_at(extra, item, &format!("{path}[{i}]"), depth + 1)?;
                            }
                        }
                        _ => {}
                    }
                }
            }
            Some(sub @ PyValue::Dict(_)) => {
                for (i, item) in items.iter().enumerate() {
                    self.value_at(sub, item, &format!("{path}[{i}]"), depth + 1)?;
                }
            }
            Some(PyValue::Bool(false)) if self.draft == Draft::Seven && !items.is_empty() => {
                return Err(fail(path, "empty: its items schema is false"));
            }
            _ => {}
        }
        if self.draft == Draft::Seven
            && let Some(wanted) = schema.get("contains")
            && !items
                .iter()
                .any(|item| self.value_at(wanted, item, path, depth + 1).is_ok())
        {
            return Err(fail(
                path,
                "containing an item valid by the contains definition",
            ));
        }
        Ok(())
    }

    fn dicts(
        &self,
        schema: &PyValue,
        value: &PyValue,
        pairs: &[(String, PyValue)],
        path: &str,
        depth: usize,
    ) -> Result<(), SingerError> {
        let limit = |key: &str| schema.get(key).and_then(num).map(as_f64);
        if let Some(max) = limit("maxProperties")
            && (pairs.len() as f64) > max
        {
            return Err(fail(
                path,
                &format!("containing less than or equal to {max} properties"),
            ));
        }
        if let Some(min) = limit("minProperties")
            && (pairs.len() as f64) < min
        {
            return Err(fail(path, &format!("containing at least {min} properties")));
        }
        if let Some(required) = schema.get("required").and_then(PyValue::as_list) {
            let missing: Vec<&str> = required
                .iter()
                .filter_map(PyValue::as_str)
                .filter(|k| value.get(k).is_none())
                .collect();
            if !missing.is_empty() {
                return Err(fail(path, &format!("contain {missing:?} properties")));
            }
        }
        if self.draft == Draft::Seven
            && let Some(names) = schema.get("propertyNames")
        {
            for (key, _) in pairs {
                self.value_at(
                    names,
                    &PyValue::Str(key.clone()),
                    &format!("{path}.{key}"),
                    depth + 1,
                )?;
            }
        }
        let properties = schema.get("properties");
        let patterns: Vec<(regex::Regex, &PyValue)> = schema
            .get("patternProperties")
            .and_then(PyValue::as_dict)
            .unwrap_or_default()
            .iter()
            .map(|(p, s)| regex(p).map(|r| (r, s)))
            .collect::<Result<_, _>>()?;
        for (key, item) in pairs {
            let at = format!("{path}.{key}");
            let mut named = false;
            if let Some(sub) = properties.and_then(|p| p.get(key)) {
                named = true;
                self.value_at(sub, item, &at, depth + 1)?;
            }
            for (pattern, sub) in &patterns {
                if pattern.is_match(key) {
                    named = true;
                    self.value_at(sub, item, &at, depth + 1)?;
                }
            }
            if !named {
                match schema.get("additionalProperties") {
                    Some(PyValue::Bool(false)) => {
                        return Err(fail(path, "without additional properties"));
                    }
                    Some(extra @ PyValue::Dict(_)) => {
                        self.value_at(extra, item, &at, depth + 1)?;
                    }
                    _ => {}
                }
            }
        }
        if let Some(dependencies) = schema.get("dependencies").and_then(PyValue::as_dict) {
            for (key, dependency) in dependencies {
                if value.get(key).is_none() {
                    continue;
                }
                match dependency {
                    PyValue::List(needed) => {
                        for need in needed.iter().filter_map(PyValue::as_str) {
                            if value.get(need).is_none() {
                                return Err(fail(
                                    path,
                                    &format!("contain {need} when {key} is there"),
                                ));
                            }
                        }
                    }
                    PyValue::Str(need) => {
                        if value.get(need).is_none() {
                            return Err(fail(path, &format!("contain {need} when {key} is there")));
                        }
                    }
                    sub => self.value_at(sub, value, path, depth + 1)?,
                }
            }
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_reference_to_another_document_is_refused_with_what_to_do() {
        // SINGER_GAPS D4: the document is not fetched.
        for reference in ["http://169.254.169.254/latest/meta-data/", "other.json#/a"] {
            let schema = PyValue::parse(&format!(
                r#"{{"properties": {{"id": {{"$ref": "{reference}"}}}}}}"#
            ))
            .unwrap();
            let error = RecordValidator::new(&schema).unwrap_err().to_string();
            assert!(
                error.contains("does not fetch the documents a SCHEMA names"),
                "{error}"
            );
        }
        // One inside the schema is read.
        let schema = PyValue::parse(
            r##"{"definitions": {"n": {"type": "integer"}}, "properties": {"id": {"$ref": "#/definitions/n"}}}"##,
        )
        .unwrap();
        let validator = RecordValidator::new(&schema).unwrap();
        assert!(
            validator
                .validate(&PyValue::parse(r#"{"id": 1}"#).unwrap())
                .is_ok()
        );
        assert!(
            validator
                .validate(&PyValue::parse(r#"{"id": "x"}"#).unwrap())
                .is_err()
        );
    }

    /// fastjsonschema divides a float multipleOf as decimals (`Decimal(repr(v)) /
    /// Decimal(repr(step))`): 19.01 is a multiple of 0.01. As floats, 19.01 / 0.01 is
    /// 1901.0000000000002, and every such record was refused (L-229). The verdicts below
    /// are fastjsonschema 2.22's.
    #[test]
    fn a_decimal_multiple_of_is_judged_as_python_judges_it() {
        let values = [
            "0.07",
            "1.1",
            "12.34",
            "19.01",
            "1234567890123456.78",
            "12.345",
            "0.075",
            "5",
            "5.5",
            "1e300",
            "0.0",
        ];
        for (step, verdicts) in [
            ("0.01", "yyyyyNNyyyy"),
            ("1", "NNNNNNNyNyy"),
            ("0.5", "NNNNNNNyyyy"),
        ] {
            let schema = PyValue::parse(&format!(
                r#"{{"properties": {{"p": {{"type": ["number"], "multipleOf": {step}}}}}}}"#
            ))
            .unwrap();
            let validator = RecordValidator::new(&schema).unwrap();
            for (value, verdict) in values.iter().zip(verdicts.chars()) {
                let record = PyValue::parse(&format!(r#"{{"p": {value}}}"#)).unwrap();
                assert_eq!(
                    validator.validate(&record).is_ok(),
                    verdict == 'y',
                    "{value} multiple of {step}"
                );
            }
        }
    }

    #[test]
    fn records_pass_and_fail_as_draft7_judges_them() {
        let cases: serde_json::Value =
            serde_json::from_str(include_str!("../tests/golden/validation7.json")).unwrap();
        let schemas =
            PyValue::parse(include_str!("../tests/golden/validation7_schemas.json")).unwrap();
        for case in cases.as_array().unwrap() {
            let name = case["schema"].as_str().unwrap();
            let validator = Draft7Validator::new(schemas.get(name).unwrap()).unwrap();
            let raw = case["record"].as_str().unwrap();
            let result = validator.validate(&PyValue::parse(raw).unwrap());
            assert_eq!(
                result.is_ok(),
                case["ok"].as_bool().unwrap(),
                "{name} {raw}: Python said {}, we said {result:?}",
                case["error"]
            );
        }
    }

    #[test]
    fn records_pass_and_fail_as_python_judges_them() {
        let cases: serde_json::Value =
            serde_json::from_str(include_str!("../tests/golden/validation.json")).unwrap();
        let schemas =
            PyValue::parse(include_str!("../tests/golden/validation_schemas.json")).unwrap();
        for case in cases.as_array().unwrap() {
            let name = case["schema"].as_str().unwrap();
            let schema = schemas.get(name).unwrap();
            let validator = RecordValidator::new(schema);
            if case["compile_error"].as_bool() == Some(true) {
                assert!(validator.is_err(), "{name}: Python refused the schema");
                continue;
            }
            let validator = validator.unwrap_or_else(|e| panic!("{name}: {e}"));
            let raw = case["record"].as_str().unwrap();
            let record = PyValue::parse(raw).unwrap();
            let result = validator.validate(&record);
            assert_eq!(
                result.is_ok(),
                case["ok"].as_bool().unwrap(),
                "{name} {raw}: Python said {}, we said {result:?}",
                case["error"]
            );
        }
    }
}
